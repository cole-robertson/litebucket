//! What goes into the `.lbp` boot pack, for every path that writes one (`push`, the WAL
//! replicator's bootstrap, compaction and bulk chunk commits).
//!
//! SQLite reads all of `sqlite_master` before it can run a first query. Any of its pages that is not
//! in the pack costs a cold open one more round trip, so the pack is filled in this order:
//!
//! 1. page 1, then every page of the `sqlite_master` b-tree, overflow pages included
//! 2. interior pages of the tables and indexes, from their roots down
//! 3. recently used ("hot") pages
//! 4. roots of tables and indexes that fit in a single page
//!
//! A pack over the size limit loses pages from the end of that list. It is never skipped quietly.

use super::*;

/// Most page bytes a compaction keeps in RAM as candidates for the pack.
const MAX_CAPTURE_BYTES: usize = 8 * 1024 * 1024;
/// Most schema bytes a compaction downloads for the pack. SQL text rarely compresses better than
/// 4:1, so more than this would be trimmed off again, and downloaded again by the next compaction.
const MAX_SCHEMA_FETCH_BYTES: usize = 4 * crate::ltx::BOOT_PACK_MAX_COMPRESSED_BYTES;

/// Longest a cold open waits for its boot pack. The pack is optional, so one that stalls must not
/// hold up the open: without it the first query reads its pages one by one.
const BOOT_PACK_DEADLINE: Duration = Duration::from_secs(1);

/// A boot pack GET that runs beside the other reads of a cold open.
pub(crate) enum BootPackFetch {
    Running(std::sync::mpsc::Receiver<Option<bytes::Bytes>>, Instant),
    Done(Option<bytes::Bytes>),
}

impl BootPackFetch {
    pub fn start(s3: &Arc<dyn BlockingObjectStore>, key: &str) -> Self {
        let parallel = s3.supports_parallel_io();
        let (s3, key) = (Arc::clone(s3), key.to_string());
        let get = move || s3.get_object(&key).ok().map(|o| o.body);
        // Single-threaded simulators read it here, with no clock involved.
        if !parallel {
            return Self::Done(get());
        }
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        std::thread::spawn(move || {
            let _ = tx.send(get());
        });
        Self::Running(rx, Instant::now())
    }

    /// The pack, or `None` if it failed or is not here within the deadline.
    pub fn finish(self) -> Option<bytes::Bytes> {
        match self {
            Self::Done(body) => body,
            Self::Running(rx, started) => rx
                .recv_timeout(BOOT_PACK_DEADLINE.saturating_sub(started.elapsed()))
                .unwrap_or_else(|_| {
                    warn!("boot pack did not arrive in time; opening without it");
                    None
                }),
        }
    }
}

/// How hard a page source should try.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Want {
    /// Part of `sqlite_master`: worth a request to the store.
    Schema,
    /// Only pages known to be interior b-tree pages, and only from sources already at hand.
    Interior,
    /// Any page, only from sources already at hand.
    Cheap,
}

fn be32(b: &[u8], at: usize) -> u32 {
    b.get(at..at + 4)
        .map_or(0, |s| u32::from_be_bytes([s[0], s[1], s[2], s[3]]))
}

fn be16(b: &[u8], at: usize) -> usize {
    b.get(at..at + 2)
        .map_or(0, |s| u16::from_be_bytes([s[0], s[1]]) as usize)
}

/// SQLite varint at `*at`; advances `*at`.
fn varint(b: &[u8], at: &mut usize) -> Option<u64> {
    let mut v = 0u64;
    for i in 0..9 {
        let c = *b.get(*at)?;
        *at += 1;
        if i == 8 {
            return Some((v << 8) | c as u64);
        }
        v = (v << 7) | (c & 0x7f) as u64;
        if c < 0x80 {
            break;
        }
    }
    Some(v)
}

fn header_offset(pgno: u32) -> usize {
    if pgno == 1 { 100 } else { 0 }
}

/// Bytes of a page SQLite uses, from the database header on page 1.
fn usable_size(page1: &[u8]) -> usize {
    page1.len() - (page1.get(20).copied().unwrap_or(0) as usize).min(page1.len())
}

/// Child pages of an interior b-tree page, in key order. Empty for any other page.
fn children(pgno: u32, page: &[u8]) -> Vec<u32> {
    let h = header_offset(pgno);
    if !matches!(page.get(h), Some(0x02 | 0x05)) {
        return Vec::new();
    }
    (0..be16(page, h + 3))
        .map(|i| be32(page, be16(page, h + 12 + 2 * i)))
        .chain([be32(page, h + 8)])
        .collect()
}

/// One row of a `sqlite_master` leaf page: `(type, rootpage, first overflow page)`.
fn schema_row(page: &[u8], cell: usize, usable: usize) -> Option<(&[u8], u32, u32)> {
    let mut at = cell;
    let len = varint(page, &mut at)? as usize;
    varint(page, &mut at)?; // rowid
    let start = at;
    let max_local = usable.checked_sub(35)?;
    let overflow = if len <= max_local {
        0
    } else {
        let min_local = (usable.checked_sub(12)? * 32 / 255).checked_sub(23)?;
        let k = min_local + (len - min_local) % (usable - 4);
        be32(page, start + if k <= max_local { k } else { min_local })
    };
    // Record header: its own size, then the serial types of type, name, tbl_name, rootpage, sql.
    let header_len = varint(page, &mut at)? as usize;
    let mut serial = [0u64; 5];
    for s in &mut serial {
        *s = varint(page, &mut at)?;
    }
    if at - start != header_len {
        return None;
    }
    let text_len = |s: u64| (s >= 13 && s % 2 == 1).then(|| ((s - 13) / 2) as usize);
    let kind = page.get(at..at.checked_add(text_len(serial[0])?)?)?;
    let names_len = text_len(serial[1])?.checked_add(text_len(serial[2])?)?;
    let root_at = (at + kind.len()).checked_add(names_len)?;
    let root = match serial[3] {
        9 => 1,
        n @ 1..=4 => page
            .get(root_at..root_at.checked_add(n as usize)?)?
            .iter()
            .fold(0u32, |v, &b| (v << 8) | b as u32),
        _ => 0, // views and triggers
    };
    Some((kind, root, overflow))
}

/// Offsets of the cells of a table leaf page. Empty for any other page.
fn leaf_cells(pgno: u32, page: &[u8]) -> impl Iterator<Item = usize> + '_ {
    let h = header_offset(pgno);
    let n = if page.get(h) == Some(&0x0d) { be16(page, h + 3) } else { 0 };
    (0..n).map(move |i| be16(page, h + 8 + 2 * i))
}

/// Whether a page looks like a leaf of `sqlite_master`. A false positive only costs a little RAM:
/// the pack takes pages that [`fill_boot_pack`] reaches from page 1.
fn looks_like_schema_leaf(page: &[u8]) -> bool {
    leaf_cells(0, page).next().is_some_and(|cell| {
        schema_row(page, cell, page.len())
            .is_some_and(|(kind, ..)| matches!(kind, b"table" | b"index" | b"view" | b"trigger"))
    })
}

/// Choose the pages of a boot pack, in the order given at the top of this file. `read` returns the
/// pages it could get. Returns nothing when page 1 is not among them.
pub(crate) fn fill_boot_pack(
    commit_pages: u32,
    hot: &[u32],
    mut read: impl FnMut(&[u32], Want) -> HashMap<u32, Vec<u8>>,
) -> Vec<(u32, Vec<u8>)> {
    let valid = |pg: u32| pg >= 1 && pg <= commit_pages;
    let mut pack: Vec<(u32, Vec<u8>)> = Vec::new();
    let mut queued: HashSet<u32> = HashSet::from([1]);

    // 1. `sqlite_master`, one level at a time so each level is one round of parallel reads.
    let mut usable = 0;
    let mut roots: Vec<u32> = Vec::new();
    let mut wave: Vec<(u32, bool)> = vec![(1, false)];
    while !wave.is_empty() && pack.len() < BOOT_PACK_MAX_PAGES {
        wave.truncate(BOOT_PACK_MAX_PAGES - pack.len());
        let wanted: Vec<u32> = wave.iter().map(|&(pg, _)| pg).collect();
        let mut got = read(&wanted, Want::Schema);
        let mut next: Vec<(u32, bool)> = Vec::new();
        for (pg, is_overflow) in wave {
            let Some(page) = got.remove(&pg) else {
                continue;
            };
            if pg == 1 {
                usable = usable_size(&page);
            }
            if is_overflow {
                next.push((be32(&page, 0), true));
            } else {
                next.extend(children(pg, &page).into_iter().map(|c| (c, false)));
                for cell in leaf_cells(pg, &page) {
                    if let Some((_, root, overflow)) = schema_row(&page, cell, usable) {
                        roots.push(root);
                        next.push((overflow, true));
                    }
                }
            }
            pack.push((pg, page));
        }
        next.retain(|&(pg, _)| valid(pg) && queued.insert(pg));
        wave = next;
    }
    if pack.first().is_none_or(|(pg, _)| *pg != 1) {
        return Vec::new();
    }

    // 2. Interior pages, level by level across all tables and indexes.
    let mut leaf_roots: Vec<(u32, Vec<u8>)> = Vec::new();
    let mut at_roots = true;
    let mut wave = roots;
    wave.retain(|&pg| valid(pg) && queued.insert(pg));
    while !wave.is_empty() && pack.len() < BOOT_PACK_MAX_PAGES {
        let mut next: Vec<u32> = Vec::new();
        for batch in wave.chunks(BOOT_PACK_MAX_PAGES) {
            if pack.len() >= BOOT_PACK_MAX_PAGES {
                break;
            }
            let mut got = read(batch, Want::Interior);
            for &pg in batch {
                let Some(page) = got.remove(&pg) else {
                    continue;
                };
                if is_sqlite_btree_structural_page(pg, &page, commit_pages) {
                    next.extend(children(pg, &page));
                    if pack.len() < BOOT_PACK_MAX_PAGES {
                        pack.push((pg, page));
                    }
                } else if at_roots && leaf_roots.len() < BOOT_PACK_MAX_PAGES {
                    leaf_roots.push((pg, page));
                }
            }
        }
        at_roots = false;
        next.retain(|&pg| valid(pg) && queued.insert(pg));
        wave = next;
    }

    // 3. Hot pages, hottest first. 4. Single-page tables and indexes.
    let mut taken: HashSet<u32> = pack.iter().map(|(pg, _)| *pg).collect();
    let room = BOOT_PACK_MAX_PAGES - pack.len();
    let hot: Vec<u32> = hot
        .iter()
        .copied()
        .filter(|&pg| valid(pg) && !taken.contains(&pg))
        .take(room)
        .collect();
    let mut got = if hot.is_empty() { HashMap::new() } else { read(&hot, Want::Cheap) };
    let hot = hot.into_iter().filter_map(|pg| Some((pg, got.remove(&pg)?)));
    for (pg, page) in hot.chain(leaf_roots) {
        if pack.len() < BOOT_PACK_MAX_PAGES && taken.insert(pg) {
            pack.push((pg, page));
        }
    }
    pack
}

/// Encode the longest prefix of `pages` that fits the pack's size limit.
fn encode_to_fit(
    page_size: u32,
    txid: u64,
    pages: &[(u32, Vec<u8>)],
    encryption_key: Option<&EncryptionKey>,
) -> Option<(Vec<u8>, usize)> {
    let encode = |n: usize| {
        encode_boot_pack(page_size, txid, &pages[..n], encryption_key)
            .ok()
            .flatten()
    };
    if let Some(bytes) = encode(pages.len()) {
        return Some((bytes, pages.len()));
    }
    let (mut fits, mut too_big) = (0, pages.len());
    let mut best = None;
    while too_big - fits > 1 {
        let mid = fits + (too_big - fits) / 2;
        match encode(mid) {
            Some(bytes) => {
                best = Some((bytes, mid));
                fits = mid;
            }
            None => too_big = mid,
        }
    }
    best
}

/// Encode and upload the pages chosen by [`fill_boot_pack`], trimmed until they fit. Returns
/// `(key, pages, bytes)`. The pack only saves round trips, so a failure is logged and the snapshot
/// goes on without one.
pub(crate) fn build_and_upload_boot_pack(
    store: &dyn BlockingObjectStore,
    prefix_slash: &str,
    txid: u64,
    page_size: u32,
    pages: &[(u32, Vec<u8>)],
    encryption_key: Option<&EncryptionKey>,
    force: bool,
) -> Option<(String, usize, usize)> {
    let Some((bytes, count)) = encode_to_fit(page_size, txid, pages, encryption_key) else {
        warn!(prefix = %prefix_slash, txid, pages = pages.len(), "no boot pack written: could not encode one");
        return None;
    };
    if count < pages.len() {
        debug!(prefix = %prefix_slash, txid, chosen = pages.len(), kept = count, "boot pack trimmed to its size limit");
    }
    let len = bytes.len();
    let uniq = &uuid::Uuid::new_v4().simple().to_string()[..12];
    let key = format!("{prefix_slash}snapshots/boot-{txid:016x}-{uniq}.lbp");
    let put = if force {
        store.put_object(&key, bytes)
    } else {
        store.put_if_none_match(&key, bytes)
    };
    match put {
        Ok(_) => Some((key, count, len)),
        Err(e) => {
            warn!(prefix = %prefix_slash, txid, error = %e, "no boot pack written: upload failed");
            None
        }
    }
}

/// Keep the pages of one rebuilt chunk that the pack may want, while the chunk is in RAM anyway.
/// `entries` are the chunk's pages in order, `structural` its interior pages.
pub(crate) fn capture_boot_pages(
    captured: &Mutex<BTreeMap<u32, Vec<u8>>>,
    entries: &[(u32, Vec<u8>)],
    structural: &[u32],
    hot: &HashSet<u32>,
) {
    let Some((first, first_page)) = entries.first() else {
        return;
    };
    let page = |pg: u32| {
        entries
            .get(pg.checked_sub(*first)? as usize)
            .map(|(_, b)| b.as_slice())
    };
    // Only page 1 says how much of a page is in use. A wrong guess in another chunk costs a request
    // for an overflow page later, never a wrong page in the pack.
    let usable = if *first == 1 { usable_size(first_page) } else { first_page.len() };
    let mut keep: BTreeSet<u32> = structural.iter().copied().collect();
    for (pg, bytes) in entries {
        let is_schema = *pg == 1 || looks_like_schema_leaf(bytes);
        if is_schema || hot.contains(pg) {
            keep.insert(*pg);
        }
        if is_schema {
            for cell in leaf_cells(*pg, bytes) {
                let mut next = schema_row(bytes, cell, usable).map_or(0, |(_, _, overflow)| overflow);
                while let Some(b) = page(next) {
                    if !keep.insert(next) {
                        break;
                    }
                    next = be32(b, 0);
                }
            }
        }
    }
    let mut captured = captured.lock();
    for pg in keep {
        if pg != 1 && (captured.len() + 1) * first_page.len() > MAX_CAPTURE_BYTES {
            break;
        }
        if let Some(b) = page(pg) {
            captured.insert(pg, b.to_vec());
        }
    }
}

/// Where a compaction gets the pages of its boot pack, cheapest first: chunks it just rebuilt (RAM),
/// the L2 disk cache, the previous boot pack (two GETs at most: manifest and pack), and range GETs
/// for schema pages none of those had.
pub(crate) struct CompactionPages<'a> {
    pub s3: &'a dyn BlockingObjectStore,
    pub s3_bucket: &'a str,
    pub prefix_slash: &'a str,
    pub page_size: usize,
    pub encryption_key: Option<&'a EncryptionKey>,
    pub object_tags: &'a HashMap<Arc<str>, u64>,
    pub disk_cache: Option<&'a Arc<Mutex<DiskPageCache>>>,
    /// Page locations in the snapshot being written.
    pub index: PageIndex,
    /// Chunks rebuilt by this compaction.
    pub rebuilt: &'a BTreeSet<u32>,
    /// Pages known to be interior b-tree pages.
    pub structural: &'a BTreeSet<u32>,
    pub captured: BTreeMap<u32, Vec<u8>>,
    pub previous: Option<HashMap<u32, Vec<u8>>>,
    pub fetched_bytes: usize,
}

impl CompactionPages<'_> {
    pub fn read(&mut self, wanted: &[u32], want: Want) -> HashMap<u32, Vec<u8>> {
        let mut out = HashMap::new();
        for &pg in wanted {
            if let Some(b) = self.captured.get(&pg) {
                out.insert(pg, b.clone());
            }
        }
        if let Some(l2) = self.disk_cache {
            let mut l2 = l2.lock();
            for &pg in wanted {
                if out.contains_key(&pg)
                    || (want == Want::Interior && !self.structural.contains(&pg))
                {
                    continue;
                }
                if let Some(loc) = self.index.get(pg) {
                    let key = l2_scoped_key(self.s3_bucket, &loc.key, self.object_tags);
                    if let Some(b) = l2.get_with_key(&key, loc.start, self.encryption_key) {
                        out.insert(pg, b);
                    }
                }
            }
        }
        // The previous pack can only help with chunks this compaction left alone.
        let chunk_pages = self.index.chunk_pages().max(1);
        let untouched = |pg: &u32| !self.rebuilt.contains(&((pg - 1) / chunk_pages));
        if wanted.iter().any(|pg| !out.contains_key(pg) && untouched(pg)) {
            if self.previous.is_none() {
                self.previous = Some(self.load_previous_pack().unwrap_or_default());
            }
            let previous = self.previous.as_ref().unwrap();
            for pg in wanted {
                if !out.contains_key(pg)
                    && let Some(b) = previous.get(pg)
                {
                    out.insert(*pg, b.clone());
                }
            }
        }
        if want == Want::Schema {
            let room = MAX_SCHEMA_FETCH_BYTES.saturating_sub(self.fetched_bytes) / self.page_size;
            let missing: Vec<u32> = wanted
                .iter()
                .copied()
                .filter(|pg| !out.contains_key(pg))
                .take(room)
                .collect();
            self.fetched_bytes += missing.len() * self.page_size;
            self.fetch(&missing, &mut out);
        }
        out
    }

    /// Pages of the live manifest's boot pack that are still current: the ones whose bytes sit in the
    /// same slot of the same immutable object in that snapshot and in the one being written.
    fn load_previous_pack(&self) -> Option<HashMap<u32, Vec<u8>>> {
        let raw = self
            .s3
            .get_object(&format!("{}manifest.json", self.prefix_slash))
            .ok()?;
        let prev: SnapshotManifest = serde_json::from_slice(&raw.body).ok()?;
        let encrypted = self.encryption_key.is_some();
        validate_snapshot_manifest(&prev, self.prefix_slash, encrypted).ok()?;
        if prev.page_size as usize != self.page_size {
            return None;
        }
        let pack = self.s3.get_object(prev.boot_pack_key.as_deref()?).ok()?;
        let pages = decode_boot_pack(
            &pack.body,
            prev.page_size,
            prev.snapshot_txid,
            self.encryption_key,
            encrypted,
        )
        .ok()?;
        let mut then = PageIndex::new(self.page_size);
        then.set_base_chunks_at(prev.chunk_pages, prev.chunks, prev.snapshot_txid);
        let same_bytes = |pg: u32| {
            then.get(pg)
                .zip(self.index.get(pg))
                .is_some_and(|(a, b)| a.key == b.key && a.start == b.start)
        };
        Some(pages.into_iter().filter(|(pg, _)| same_bytes(*pg)).collect())
    }

    /// Range GETs against the new snapshot's chunks, close pages joined, 8 at a time.
    fn fetch(&self, pages: &[u32], out: &mut HashMap<u32, Vec<u8>>) {
        let (spans, _) = plan_parallel_pull_spans(&self.index, pages.iter().copied());
        let get = |span: &PullSpan| -> Vec<(u32, Vec<u8>)> {
            let bytes = match self.s3.get_range(&span.key, span.fetch_start, span.fetch_end) {
                Ok(b) => b,
                Err(e) => {
                    warn!(key = %span.key, error = %e, "boot pack: schema pages left out, read failed");
                    return Vec::new();
                }
            };
            span.pages
                .iter()
                .filter_map(|(pg, loc)| {
                    let at = (loc.start - span.fetch_start) as usize;
                    let raw = bytes.get(at..at + (loc.end - loc.start + 1) as usize)?;
                    let page =
                        decode_stored_page(raw, self.page_size, loc, *pg, self.encryption_key, false);
                    Some((*pg, page.ok()?))
                })
                .collect()
        };
        if !self.s3.supports_parallel_io() || spans.len() < 2 {
            out.extend(spans.iter().flat_map(get));
            return;
        }
        let next = AtomicUsize::new(0);
        let found = Mutex::new(Vec::new());
        std::thread::scope(|scope| {
            for _ in 0..spans.len().min(8) {
                scope.spawn(|| {
                    while let Some(span) = spans.get(next.fetch_add(1, Ordering::Relaxed)) {
                        let pages = get(span);
                        found.lock().extend(pages);
                    }
                });
            }
        });
        out.extend(found.into_inner());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use litebucket_cas::{ListedObject, ObjectData};

    /// In-memory store that logs reads and can stall boot packs.
    #[derive(Default)]
    struct Store {
        objects: RwLock<BTreeMap<String, (Bytes, String)>>,
        reads: Mutex<Vec<String>>,
        seq: AtomicU64,
        pack_delay_ms: AtomicU64,
    }

    impl Store {
        fn put(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
            let etag = format!("\"{}\"", self.seq.fetch_add(1, Ordering::Relaxed));
            self.objects.write().insert(key.into(), (body.into(), etag.clone()));
            Ok(etag)
        }
        fn get(&self, key: &str) -> Result<(Bytes, String), S3Error> {
            self.reads.lock().push(key.into());
            if key.ends_with(".lbp") {
                std::thread::sleep(Duration::from_millis(self.pack_delay_ms.load(Ordering::Relaxed)));
            }
            let found = self.objects.read().get(key).cloned();
            found.ok_or_else(|| S3Error::NotFound(key.into()))
        }
        fn take_reads(&self) -> Vec<String> {
            std::mem::take(&mut *self.reads.lock())
        }
        fn manifest(&self, prefix: &str) -> SnapshotManifest {
            serde_json::from_slice(&self.get(&format!("{prefix}/manifest.json")).unwrap().0).unwrap()
        }
    }

    impl BlockingObjectStore for Store {
        fn ensure_bucket(&self) -> Result<(), S3Error> {
            Ok(())
        }
        fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
            self.get(key).map(|(body, etag)| ObjectData { body, etag })
        }
        fn get_object_if_none_match(&self, key: &str, etag: &str) -> Result<Option<ObjectData>, S3Error> {
            let got = self.get_object(key)?;
            Ok((got.etag != etag).then_some(got))
        }
        fn get_range(&self, key: &str, start: u64, end: u64) -> Result<Bytes, S3Error> {
            let (body, _) = self.get(key)?;
            Ok(body.slice(start as usize..(end as usize + 1).min(body.len())))
        }
        fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
            self.put(key, body)
        }
        fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
            if self.objects.read().contains_key(key) {
                return Err(S3Error::PreconditionFailed(key.into()));
            }
            self.put(key, body)
        }
        fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
            if self.objects.read().get(key).is_none_or(|(_, e)| e != etag) {
                return Err(S3Error::PreconditionFailed(key.into()));
            }
            self.put(key, body)
        }
        fn delete_object(&self, key: &str) -> Result<(), S3Error> {
            self.objects.write().remove(key);
            Ok(())
        }
        fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
            self.list_prefix_after(prefix, None)
        }
        fn list_prefix_after(&self, prefix: &str, after: Option<&str>) -> Result<Vec<ListedObject>, S3Error> {
            let objects = self.objects.read();
            let keys = objects.iter().filter(|(k, _)| k.starts_with(prefix));
            Ok(keys
                .filter(|(k, _)| after.is_none_or(|a| k.as_str() > a))
                .map(|(k, (b, e))| ListedObject { key: k.clone(), size: b.len() as u64, etag: e.clone() })
                .collect())
        }
        fn metrics_snapshot(&self) -> S3MetricsSnapshot {
            litebucket_cas::S3Metrics::default().snapshot()
        }
        fn reset_metrics(&self) {}
    }

    struct Dir(PathBuf);
    impl Dir {
        fn new() -> Self {
            let d = std::env::temp_dir().join(format!("lb-boot-pack-{}", uuid::Uuid::new_v4()));
            std::fs::create_dir_all(&d).unwrap();
            Self(d)
        }
        fn file(&self, name: &str) -> PathBuf {
            self.0.join(name)
        }
    }
    impl Drop for Dir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    /// `tables` tables with rows between them, so the schema's pages are spread through the file, and
    /// one `CREATE TABLE` too long for a page, a view and a trigger.
    fn migrated_db(path: &Path, tables: usize, pragmas: &str) -> Connection {
        let c = open_local_sqlite(path).unwrap();
        c.execute_batch(pragmas).unwrap();
        c.execute_batch("BEGIN;").unwrap();
        for t in 0..tables {
            let columns: String = (0..12).map(|i| format!(", field_{i}_of_{t} varchar DEFAULT ''")).collect();
            c.execute_batch(&format!(
                "CREATE TABLE t{t} (id INTEGER PRIMARY KEY, body TEXT{columns});
                 CREATE INDEX index_t{t}_on_body ON t{t}(body);"
            ))
            .unwrap();
            for i in 0..30 {
                c.execute(&format!("INSERT INTO t{t}(body) VALUES (?1)"), [format!("{i}-{}", "x".repeat(400))])
                    .unwrap();
            }
        }
        let wide: String = (0..400).map(|i| format!(", a_rather_long_column_name_{i} varchar")).collect();
        c.execute_batch(&format!(
            "CREATE TABLE wide (id INTEGER PRIMARY KEY{wide});
             CREATE VIEW v AS SELECT id, body FROM t0;
             CREATE TRIGGER tr AFTER INSERT ON t0 BEGIN UPDATE t1 SET body = 'z' WHERE id = 1; END;
             COMMIT;"
        ))
        .unwrap();
        c
    }

    /// Every page of `sqlite_master` according to SQLite itself.
    fn schema_pages(c: &Connection) -> BTreeSet<u32> {
        c.prepare("SELECT pageno FROM dbstat WHERE name IN ('sqlite_schema', 'sqlite_master')")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    }

    /// Decode the pack of the live manifest and check each page against the database itself.
    /// Returns `(pages in pack order, schema pages)`.
    fn checked_pack(store: &Arc<Store>, prefix: &str, key: Option<&EncryptionKey>) -> (Vec<u32>, BTreeSet<u32>) {
        let m = store.manifest(prefix);
        let raw = store.get(m.boot_pack_key.as_deref().expect("a boot pack")).unwrap().0;
        assert_eq!(&raw[..4], if key.is_some() { b"LBPE" } else { b"LBPC" });
        let pack = decode_boot_pack(&raw, m.page_size, m.snapshot_txid, key, key.is_some()).unwrap();
        let dir = Dir::new();
        let copy = dir.file("copy.sqlite3");
        pull_sqlite_file_with_store_opts(store.clone(), prefix, &copy, Some(m.snapshot_txid), key.cloned()).unwrap();
        let file = std::fs::read(&copy).unwrap();
        let ps = m.page_size as usize;
        for (pg, page) in &pack {
            let at = (*pg as usize - 1) * ps;
            assert!(page[..] == file[at..at + ps], "page {pg} in the pack is not the live page");
        }
        let schema = schema_pages(&open_local_sqlite_ro(&copy).unwrap());
        (pack.into_iter().map(|(pg, _)| pg).collect(), schema)
    }

    fn push(store: &Arc<Store>, prefix: &str, path: &Path, key: Option<&EncryptionKey>) {
        push_sqlite_file_with_store_chunk_pages(store.clone(), prefix, path, false, key.cloned(), 64).unwrap();
    }

    fn options(prefix: &str, key: Option<&EncryptionKey>) -> S3VfsOptions {
        let mut o = S3VfsOptions::new(prefix);
        o.encryption_key = key.cloned();
        o.snapshot_chunk_pages = 64;
        o
    }

    /// Without hot ranges nothing is warmed in the background: a cold open has the pack and no more.
    fn drop_hot_ranges(store: &Store, prefix: &str) {
        let mut m = store.manifest(prefix);
        m.hot_page_ranges.clear();
        store.put(&format!("{prefix}/manifest.json"), serde_json::to_vec(&m).unwrap()).unwrap();
    }

    #[test]
    fn walk_finds_every_schema_page_sqlite_reports() {
        for (page_size, tables, extra) in [
            (512, 6, ""),
            (1024, 20, "PRAGMA auto_vacuum = FULL;"),
            (4096, 50, ""),
            (4096, 50, "PRAGMA auto_vacuum = INCREMENTAL;"),
            (65536, 100, ""),
        ] {
            let dir = Dir::new();
            let path = dir.file("a.sqlite3");
            let c = migrated_db(&path, tables, &format!("PRAGMA page_size = {page_size}; {extra}"));
            let truth = schema_pages(&c);
            drop(c);
            let file = std::fs::read(&path).unwrap();
            let mut asked = BTreeSet::new();
            let pack = fill_boot_pack((file.len() / page_size) as u32, &[], |wanted, want| {
                if want != Want::Schema {
                    return HashMap::new();
                }
                asked.extend(wanted);
                let page = |pg: u32| file[(pg as usize - 1) * page_size..pg as usize * page_size].to_vec();
                wanted.iter().map(|&pg| (pg, page(pg))).collect()
            });
            assert!(truth.len() > 1 && truth.len() <= BOOT_PACK_MAX_PAGES, "{} pages", truth.len());
            assert_eq!(asked, truth, "page_size {page_size} {extra}");
            assert_eq!(pack.len(), truth.len());
            assert_eq!(pack[0].0, 1);
        }
    }

    #[test]
    fn garbage_pages_never_panic() {
        let mut x = 0x9e37_79b9_7f4a_7c15u64;
        for round in 0..400u32 {
            let mut page: Vec<u8> = (0..512)
                .map(|_| {
                    x ^= x << 13;
                    x ^= x >> 7;
                    x ^= x << 17;
                    x as u8
                })
                .collect();
            page[0] = [0x0d, 0x05, 0x02, 0x0a][round as usize % 4];
            page[100] = page[0];
            looks_like_schema_leaf(&page);
            let captured = Mutex::new(BTreeMap::new());
            capture_boot_pages(&captured, &[(1, page.clone()), (2, page.clone())], &[], &HashSet::new());
            fill_boot_pack(1000, &[3], |wanted, _| wanted.iter().map(|&pg| (pg, page.clone())).collect());
        }
    }

    #[test]
    fn push_and_compaction_put_the_whole_schema_in_the_pack() {
        let secret = EncryptionKey::from_bytes([7; 32]);
        for key in [None, Some(&secret)] {
            let dir = Dir::new();
            let path = dir.file("a.sqlite3");
            drop(migrated_db(&path, 60, ""));
            let store = Arc::new(Store::default());
            push(&store, "db", &path, key);
            let (pack, schema) = checked_pack(&store, "db", key);
            assert!(schema.len() > 10, "{} schema pages", schema.len());
            assert_eq!(pack[..schema.len()].iter().copied().collect::<BTreeSet<_>>(), schema);

            // A cold open and reading the whole schema needs the manifest and the pack, no chunk.
            drop_hot_ranges(&store, "db");
            store.take_reads();
            let mut o = options("db", key);
            o.warmup_mode = WarmupMode::Hotlist;
            let reader = S3SqliteDb::open_with_store(store.clone(), o).unwrap();
            let n: i64 = reader.conn().query_row("SELECT count(sql) FROM sqlite_master", [], |r| r.get(0)).unwrap();
            assert_eq!(n, 60 * 2 + 3);
            assert_eq!(store.take_reads().iter().filter(|k| k.contains("/snapshots/c")).count(), 0);
            drop(reader);
            let db = S3SqliteDb::open_with_store(store.clone(), options("db", key)).unwrap();

            // A small write rebuilds two chunks or so. The rest of the schema is in chunks it left
            // alone, and comes from the previous pack without a single read of those.
            let before = store.manifest("db");
            db.conn().execute_batch("UPDATE t7 SET body = 'changed' WHERE id = 3").unwrap();
            let after = db.compact_and_gc().unwrap().manifest;
            let kept: BTreeSet<&str> = before
                .chunks
                .iter()
                .zip(&after.chunks)
                .filter(|(a, b)| a.key == b.key)
                .map(|(a, _)| a.key.as_str())
                .collect();
            assert!(kept.len() >= 4 && kept.len() < after.chunks.len());
            let (pack, schema_after) = checked_pack(&store, "db", key);
            assert_eq!(schema_after, schema);
            assert_eq!(pack[..schema.len()].iter().copied().collect::<BTreeSet<_>>(), schema);

            // A migration: old schema pages change, new ones appear, and the pack follows.
            db.conn()
                .execute_batch(
                    "ALTER TABLE t30 RENAME TO renamed;
                     CREATE TABLE later (id INTEGER PRIMARY KEY, note TEXT DEFAULT 'a longer definition');
                     DROP TABLE t31;",
                )
                .unwrap();
            db.compact_and_gc().unwrap();
            let (pack, schema) = checked_pack(&store, "db", key);
            assert_eq!(pack[..schema.len()].iter().copied().collect::<BTreeSet<_>>(), schema);
        }
    }

    /// A database written by an older version, whose pack lacks the schema (or that has none), gets a
    /// full pack at its next compaction, and that compaction pays for it once.
    #[test]
    fn compaction_fetches_schema_pages_the_previous_pack_lacks_only_once() {
        let dir = Dir::new();
        let path = dir.file("a.sqlite3");
        drop(migrated_db(&path, 60, ""));
        let store = Arc::new(Store::default());
        push(&store, "db", &path, None);
        let mut m = store.manifest("db");
        m.boot_pack_key = None;
        store.put("db/manifest.json", serde_json::to_vec(&m).unwrap()).unwrap();
        store.objects.write().remove("db/ltx/0000000000000001.ltx");

        let db = S3SqliteDb::open_with_store(store.clone(), options("db", None)).unwrap();
        let mut reads_of_kept_chunks = Vec::new();
        for i in 0..2 {
            db.conn().execute_batch(&format!("UPDATE t7 SET body = 'c{i}' WHERE id = 3")).unwrap();
            while db.stats().warmup_in_progress {
                std::thread::sleep(Duration::from_millis(5));
            }
            store.take_reads();
            let after = db.compact_and_gc().unwrap().manifest;
            let reads = store.take_reads();
            let live: HashSet<&str> = after.chunks.iter().filter(|c| c.txid == 1).map(|c| c.key.as_str()).collect();
            reads_of_kept_chunks.push(reads.iter().filter(|k| live.contains(k.as_str())).count());
            let (pack, schema) = checked_pack(&store, "db", None);
            assert_eq!(pack[..schema.len()].iter().copied().collect::<BTreeSet<_>>(), schema);
        }
        assert!(reads_of_kept_chunks[0] > 0);
        assert_eq!(reads_of_kept_chunks[1], 0);

        // With nothing to compact there is no new manifest, so no pack is written for it.
        let packs = |store: &Store| store.objects.read().keys().filter(|k| k.ends_with(".lbp")).count();
        let before = packs(&store);
        let m = db.compact_and_gc().unwrap().manifest;
        assert!(m.boot_pack_key.is_some());
        assert_eq!(packs(&store), before);
    }

    /// The live manifest can be newer than the snapshot a slow node is writing. Pages of its pack that
    /// changed in between must not get into the older snapshot's pack.
    #[test]
    fn pages_of_a_newer_previous_pack_are_not_reused() {
        let dir = Dir::new();
        let path = dir.file("a.sqlite3");
        drop(migrated_db(&path, 60, ""));
        let store = Arc::new(Store::default());
        push(&store, "db", &path, None);
        let slow = S3SqliteDb::open_with_store(store.clone(), options("db", None)).unwrap();
        let fast = S3SqliteDb::open_with_store(store.clone(), options("db", None)).unwrap();
        fast.conn().execute_batch("ALTER TABLE t30 RENAME TO renamed; UPDATE t7 SET body = 'new' WHERE id < 9;").unwrap();
        fast.compact_and_gc().unwrap();
        assert!(store.manifest("db").snapshot_txid > 1);

        let m = slow.stream_snapshot_to_txid(2).unwrap();
        let raw = store.get(m.boot_pack_key.as_deref().unwrap()).unwrap().0;
        let pack = decode_boot_pack(&raw, m.page_size, m.snapshot_txid, None, false).unwrap();
        let file = std::fs::read(&path).unwrap();
        for (pg, page) in &pack {
            let at = (*pg as usize - 1) * 4096;
            assert!(page[..] == file[at..at + 4096], "page {pg} is from a later snapshot");
        }
        let schema = schema_pages(&open_local_sqlite_ro(&path).unwrap());
        assert_eq!(pack[..schema.len()].iter().map(|(pg, _)| *pg).collect::<BTreeSet<_>>(), schema);
    }

    #[test]
    fn wal_bootstrap_puts_the_whole_schema_in_the_pack() {
        let dir = Dir::new();
        let path = dir.file("live.sqlite3");
        // Never checkpointed, so most pages have to come from the WAL.
        let live = migrated_db(&path, 60, "PRAGMA journal_mode = WAL; PRAGMA wal_autocheckpoint = 0;");
        let store = Arc::new(Store::default());
        let config = crate::wal_replicator::WalReplicatorConfig {
            snapshot_chunk_pages: 64,
            ..Default::default()
        };
        let dyn_store: Arc<dyn BlockingObjectStore> = store.clone();
        crate::wal_replicator::WalReplicator::with_config(dyn_store, &path, "db", None, config)
            .sync_once()
            .unwrap();
        let (pack, schema) = checked_pack(&store, "db", None);
        assert_eq!(schema, schema_pages(&live));
        assert_eq!(pack[..schema.len()].iter().copied().collect::<BTreeSet<_>>(), schema);
    }

    /// Long random keys make interior pages that don't compress. Compaction used to write no pack.
    #[test]
    fn compaction_trims_a_pack_that_is_too_big() {
        let store = Arc::new(Store::default());
        let db = S3SqliteDb::open_with_store(store.clone(), options("db", None)).unwrap();
        db.conn()
            .execute_batch(
                "CREATE TABLE k (id INTEGER PRIMARY KEY, v BLOB);
                 CREATE INDEX kv ON k(v);
                 WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 2500)
                 INSERT INTO k(v) SELECT randomblob(900) FROM n;",
            )
            .unwrap();
        db.compact_and_gc().unwrap();
        let (pack, schema) = checked_pack(&store, "db", None);
        assert!(pack.len() > 50 && pack.len() < BOOT_PACK_MAX_PAGES, "{} pages", pack.len());
        assert_eq!(pack[..schema.len()].iter().copied().collect::<BTreeSet<_>>(), schema);
        // Nothing smaller was thrown away: one page more would not have fit.
        let raw = store.get(store.manifest("db").boot_pack_key.as_deref().unwrap()).unwrap().0;
        assert!(raw.len() + 4096 + 64 > crate::ltx::BOOT_PACK_MAX_COMPRESSED_BYTES);
    }

    #[test]
    fn a_stalled_pack_does_not_hold_up_the_open() {
        let dir = Dir::new();
        let path = dir.file("a.sqlite3");
        drop(migrated_db(&path, 20, ""));
        let store = Arc::new(Store::default());
        push(&store, "db", &path, None);
        store.pack_delay_ms.store(20_000, Ordering::Relaxed);
        store.take_reads();
        let mut o = options("db", None);
        o.warmup_mode = WarmupMode::Auto;
        let t = Instant::now();
        let db = S3SqliteDb::open_with_store(store.clone(), o).unwrap();
        assert!(store.take_reads().iter().any(|k| k.ends_with(".lbp")), "the open asked for the pack");
        let n: i64 = db.conn().query_row("SELECT count(*) FROM t3", [], |r| r.get(0)).unwrap();
        assert_eq!(n, 30);
        assert!(t.elapsed() < Duration::from_secs(10), "waited {:?} for an optional pack", t.elapsed());
    }

    #[test]
    fn auto_warmup_takes_a_pack_only_if_all_of_it_fits() {
        let dir = Dir::new();
        let path = dir.file("a.sqlite3");
        drop(migrated_db(&path, 60, ""));
        let store = Arc::new(Store::default());
        push(&store, "db", &path, None);
        let (pack, _) = checked_pack(&store, "db", None);
        drop_hot_ranges(&store, "db");
        for (room, expected) in [(pack.len() - 1, 0), (pack.len(), pack.len() as u64)] {
            let mut o = options("db", None);
            o.warmup_mode = WarmupMode::Auto;
            o.shared_ram_cache = Some(SharedRamCache::new(room * 4096));
            let db = S3SqliteDb::open_with_store(store.clone(), o).unwrap();
            assert_eq!(db.stats().hotlist_pages_warmed, expected, "room for {room} pages");
        }
        let mut o = options("db", None);
        o.warmup_mode = WarmupMode::Auto;
        o.cache_pages = 20;
        let db = S3SqliteDb::open_with_store(store.clone(), o).unwrap();
        assert_eq!(db.stats().hotlist_pages_warmed, 20, "a cache of its own is filled");
    }
}
