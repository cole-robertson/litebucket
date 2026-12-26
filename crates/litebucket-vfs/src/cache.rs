use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicU8, AtomicUsize, Ordering};

use litebucket_cas::fork::{MadeIn, PerProcess};

use parking_lot::RwLock;

/// Default process-wide shared L1 RAM cache budget across all open LiteBucket databases:
/// **64 MiB** (16,384 × 4 KB pages). Override via `LITEBUCKET_RAM_CACHE_MB` or
/// [`set_global_ram_cache_mb`].
pub const DEFAULT_SHARED_RAM_CACHE_BYTES: usize = 64 * 1024 * 1024;

/// Maximum saturating frequency counter per cached page in S3-FIFO (`0..=3`, 2 bits).
const MAX_FREQ: u8 = 3;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum QueueKind {
    Small,
    Main,
}

#[derive(Debug)]
struct PageEntry {
    data: Vec<u8>,
    queue: QueueKind,
    seq: u64,
    freq: AtomicU8,
}

impl PageEntry {
    fn new(data: Vec<u8>, queue: QueueKind, seq: u64) -> Self {
        Self {
            data,
            queue,
            seq,
            freq: AtomicU8::new(0),
        }
    }

    #[inline]
    fn touch(&self) {
        let cur = self.freq.load(Ordering::Relaxed);
        if cur < MAX_FREQ {
            // Once saturated at 3, warm hits perform zero writes to shared cache lines.
            self.freq.store(cur + 1, Ordering::Relaxed);
        }
    }

    #[inline]
    fn freq(&self) -> u8 {
        self.freq.load(Ordering::Relaxed)
    }
}

/// Scan-resistant S3-FIFO page cache (`Small 10%` probationary FIFO + `Main 90%` working-set FIFO
/// + metadata-only `Ghost` FIFO).
///
/// Compared to pure LRU:
/// - **Scan resistant:** a large sequential table scan churns only inside the 10% `Small` queue,
///   preserving 90% of hot B-tree roots, indexes, and other tenants' working sets in `Main`.
/// - **Zero hit-path queue mutations:** hits only bump a 2-bit `AtomicU8` saturating counter
///   (no `VecDeque::push_back`, no periodic `O(N)` queue compaction stalls).
/// - **Accurate `hottest_pages`:** prioritizes `Main` working-set pages with highest `freq` so
///   `manifest.json` `hot_page_ranges` is never polluted by a pre-shutdown sequential scan.
#[derive(Debug)]
pub struct LruPageCache {
    capacity: usize,
    pages: HashMap<u32, PageEntry>,
    small: VecDeque<(u32, u64)>,
    main: VecDeque<(u32, u64)>,
    small_len: usize,
    main_len: usize,
    ghost: VecDeque<u32>,
    ghost_set: HashSet<u32>,
    next_seq: u64,
    /// No page above this one is cached (see [`SharedRamCacheHandle::invalidate_above`]).
    high_water: u32,
    pub hits: u64,
    pub misses: u64,
    pub evictions: u64,
}

impl LruPageCache {
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(16),
            pages: HashMap::new(),
            small: VecDeque::new(),
            main: VecDeque::new(),
            small_len: 0,
            main_len: 0,
            ghost: VecDeque::new(),
            ghost_set: HashSet::new(),
            next_seq: 0,
            high_water: 0,
            hits: 0,
            misses: 0,
            evictions: 0,
        }
    }

    #[inline]
    fn small_cap(&self) -> usize {
        (self.capacity / 10).max(1).min(self.capacity)
    }

    #[inline]
    fn ghost_cap(&self) -> usize {
        self.capacity.clamp(64, 65_536)
    }

    pub fn capacity(&self) -> usize {
        self.capacity
    }

    pub fn len(&self) -> usize {
        self.pages.len()
    }

    pub fn is_empty(&self) -> bool {
        self.pages.is_empty()
    }

    pub fn contains(&self, pgno: u32) -> bool {
        self.pages.contains_key(&pgno)
    }

    pub fn peek(&self, pgno: u32) -> Option<&[u8]> {
        self.pages.get(&pgno).map(|e| e.data.as_slice())
    }

    pub fn cached_pgnos(&self) -> Vec<u32> {
        self.pages.keys().copied().collect()
    }

    pub fn get(&mut self, pgno: u32) -> Option<&[u8]> {
        if let Some(entry) = self.pages.get(&pgno) {
            entry.touch();
            self.hits += 1;
            return Some(entry.data.as_slice());
        }
        self.misses += 1;
        None
    }

    pub fn insert(&mut self, pgno: u32, data: Vec<u8>) {
        self.insert_with_tier(pgno, data, false);
    }

    /// Insert directly into the scan-protected `Main` working-set queue (used for Page 1,
    /// B-tree interior pages, manifest hotlist warmup, and newly committed writes).
    pub fn insert_main(&mut self, pgno: u32, data: Vec<u8>) {
        self.insert_with_tier(pgno, data, true);
    }

    fn insert_with_tier(&mut self, pgno: u32, data: Vec<u8>, prefer_main: bool) {
        self.high_water = self.high_water.max(pgno);
        if let Some(entry) = self.pages.get_mut(&pgno) {
            entry.data = data;
            if prefer_main && entry.queue == QueueKind::Small {
                self.next_seq = self.next_seq.wrapping_add(1);
                let seq = self.next_seq;
                self.small_len = self.small_len.saturating_sub(1);
                self.main_len = self.main_len.saturating_add(1);
                entry.queue = QueueKind::Main;
                entry.seq = seq;
                self.main.push_back((pgno, seq));
            } else {
                entry.touch();
            }
            self.evict_to_capacity();
            return;
        }

        let in_ghost = self.ghost_set.remove(&pgno);
        let queue = if prefer_main || in_ghost {
            QueueKind::Main
        } else {
            QueueKind::Small
        };
        self.next_seq = self.next_seq.wrapping_add(1);
        let seq = self.next_seq;
        self.pages.insert(pgno, PageEntry::new(data, queue, seq));
        match queue {
            QueueKind::Small => {
                self.small_len += 1;
                self.small.push_back((pgno, seq));
            }
            QueueKind::Main => {
                self.main_len += 1;
                self.main.push_back((pgno, seq));
            }
        }
        self.evict_to_capacity();
    }

    fn evict_to_capacity(&mut self) {
        let s_cap = self.small_cap();
        while self.pages.len() > self.capacity {
            if self.small_len >= s_cap || self.main_len == 0 {
                if !self.evict_one_from_small(s_cap) && !self.evict_one_from_main() {
                    break;
                }
            } else if !self.evict_one_from_main() && !self.evict_one_from_small(s_cap) {
                break;
            }
        }
    }

    fn evict_one_from_small(&mut self, s_cap: usize) -> bool {
        while let Some((cand, seq)) = self.small.pop_front() {
            let is_live = self
                .pages
                .get(&cand)
                .is_some_and(|e| e.queue == QueueKind::Small && e.seq == seq);
            if !is_live {
                continue;
            }
            let freq = self.pages[&cand].freq();
            if freq > 0 && self.capacity > s_cap {
                self.next_seq = self.next_seq.wrapping_add(1);
                let new_seq = self.next_seq;
                if let Some(entry) = self.pages.get_mut(&cand) {
                    entry.queue = QueueKind::Main;
                    entry.seq = new_seq;
                    entry.freq.store(0, Ordering::Relaxed);
                }
                self.small_len = self.small_len.saturating_sub(1);
                self.main_len = self.main_len.saturating_add(1);
                self.main.push_back((cand, new_seq));
                // Promoted out of Small; if Main is now over budget, evict from Main.
                if self.small_len < s_cap {
                    return self.evict_one_from_main();
                }
                continue;
            }
            self.pages.remove(&cand);
            self.small_len = self.small_len.saturating_sub(1);
            self.evictions += 1;
            self.record_ghost(cand);
            return true;
        }
        false
    }

    fn evict_one_from_main(&mut self) -> bool {
        while let Some((cand, seq)) = self.main.pop_front() {
            let is_live = self
                .pages
                .get(&cand)
                .is_some_and(|e| e.queue == QueueKind::Main && e.seq == seq);
            if !is_live {
                continue;
            }
            let freq = self.pages[&cand].freq();
            if freq > 0 {
                self.pages[&cand].freq.store(freq - 1, Ordering::Relaxed);
                self.main.push_back((cand, seq));
                continue;
            }
            self.pages.remove(&cand);
            self.main_len = self.main_len.saturating_sub(1);
            self.evictions += 1;
            return true;
        }
        false
    }

    fn record_ghost(&mut self, pgno: u32) {
        let g_cap = self.ghost_cap();
        if g_cap == 0 || !self.ghost_set.insert(pgno) {
            return;
        }
        self.ghost.push_back(pgno);
        while self.ghost_set.len() > g_cap {
            let Some(old) = self.ghost.pop_front() else {
                break;
            };
            self.ghost_set.remove(&old);
        }
    }

    pub fn available_bytes(&self, page_size: usize) -> usize {
        self.capacity
            .saturating_sub(self.pages.len())
            .saturating_mul(page_size)
    }

    /// Insert `pgno` ONLY if free capacity remains (never evicts existing cached pages).
    pub fn insert_if_room(&mut self, pgno: u32, data: Vec<u8>) -> bool {
        self.insert_if_room_with_tier(pgno, data, false)
    }

    /// Insert `pgno` into `Main` ONLY if free capacity remains (used by non-evicting hotlist warmup).
    pub fn insert_main_if_room(&mut self, pgno: u32, data: Vec<u8>) -> bool {
        self.insert_if_room_with_tier(pgno, data, true)
    }

    fn insert_if_room_with_tier(&mut self, pgno: u32, data: Vec<u8>, prefer_main: bool) -> bool {
        self.high_water = self.high_water.max(pgno);
        if self.capacity == 0
            || self.pages.contains_key(&pgno)
            || self.pages.len() >= self.capacity
        {
            return false;
        }
        let queue = if prefer_main || self.ghost_set.remove(&pgno) {
            QueueKind::Main
        } else {
            QueueKind::Small
        };
        self.next_seq = self.next_seq.wrapping_add(1);
        let seq = self.next_seq;
        self.pages.insert(pgno, PageEntry::new(data, queue, seq));
        match queue {
            QueueKind::Small => {
                self.small_len += 1;
                self.small.push_back((pgno, seq));
            }
            QueueKind::Main => {
                self.main_len += 1;
                self.main.push_back((pgno, seq));
            }
        }
        true
    }

    fn prune_stale_queues_if_bloated(&mut self) {
        let threshold = self.pages.len().max(64).saturating_mul(3);
        if self.small.len() > threshold {
            let pages = &self.pages;
            self.small.retain(|(pg, seq)| {
                pages
                    .get(pg)
                    .is_some_and(|e| e.queue == QueueKind::Small && e.seq == *seq)
            });
        }
        if self.main.len() > threshold {
            let pages = &self.pages;
            self.main.retain(|(pg, seq)| {
                pages
                    .get(pg)
                    .is_some_and(|e| e.queue == QueueKind::Main && e.seq == *seq)
            });
        }
    }

    pub fn invalidate(&mut self, pgno: u32) {
        if let Some(old) = self.pages.remove(&pgno) {
            match old.queue {
                QueueKind::Small => self.small_len = self.small_len.saturating_sub(1),
                QueueKind::Main => self.main_len = self.main_len.saturating_sub(1),
            }
            self.prune_stale_queues_if_bloated();
        }
    }

    pub fn invalidate_above(&mut self, max_pgno: u32) {
        if self.high_water <= max_pgno {
            return;
        }
        self.high_water = max_pgno;
        let mut s_dec = 0usize;
        let mut m_dec = 0usize;
        self.pages.retain(|&pg, entry| {
            if pg > max_pgno {
                match entry.queue {
                    QueueKind::Small => s_dec += 1,
                    QueueKind::Main => m_dec += 1,
                }
                false
            } else {
                true
            }
        });
        self.small_len = self.small_len.saturating_sub(s_dec);
        self.main_len = self.main_len.saturating_sub(m_dec);
        if s_dec > 0 || m_dec > 0 {
            self.prune_stale_queues_if_bloated();
        }
    }

    pub fn clear(&mut self) {
        self.pages.clear();
        self.small.clear();
        self.main.clear();
        self.small_len = 0;
        self.main_len = 0;
        self.ghost.clear();
        self.ghost_set.clear();
    }

    /// Return up to `limit` cached page numbers ordered hottest-first:
    /// proven `Main` working-set pages first, then higher `freq`, then newer generation.
    pub fn hottest_pages(&self, limit: usize) -> Vec<u32> {
        if limit == 0 || self.pages.is_empty() {
            return Vec::new();
        }
        let mut entries: Vec<(bool, u8, u64, u32)> = self
            .pages
            .iter()
            .map(|(&pg, e)| (e.queue == QueueKind::Main, e.freq(), e.seq, pg))
            .collect();
        entries.sort_unstable_by(|a, b| {
            b.0.cmp(&a.0)
                .then_with(|| b.1.cmp(&a.1))
                .then_with(|| b.2.cmp(&a.2))
                .then_with(|| a.3.cmp(&b.3))
        });
        entries.truncate(limit);
        entries.into_iter().map(|(_, _, _, pg)| pg).collect()
    }
}

#[derive(Debug)]
struct SharedRamInner {
    max_bytes: usize,
    current_bytes: usize,
    small_bytes: usize,
    main_bytes: usize,
    pages: HashMap<(u64, u32), PageEntry>,
    by_db: HashMap<u64, HashSet<u32>>,
    small: VecDeque<((u64, u32), u64)>,
    main: VecDeque<((u64, u32), u64)>,
    ghost: VecDeque<(u64, u32)>,
    ghost_set: HashSet<(u64, u32)>,
    next_seq: u64,
}

impl SharedRamInner {
    fn new(max_bytes: usize) -> Self {
        Self {
            max_bytes,
            current_bytes: 0,
            small_bytes: 0,
            main_bytes: 0,
            pages: HashMap::new(),
            by_db: HashMap::new(),
            small: VecDeque::new(),
            main: VecDeque::new(),
            ghost: VecDeque::new(),
            ghost_set: HashSet::new(),
            next_seq: 0,
        }
    }

    #[inline]
    fn small_budget(&self) -> usize {
        (self.max_bytes / 10).max(4096).min(self.max_bytes)
    }

    #[inline]
    fn ghost_cap(&self) -> usize {
        if self.max_bytes == 0 {
            0
        } else {
            (self.max_bytes / 4096).clamp(64, 65_536)
        }
    }

    fn remove_live(&mut self, key: (u64, u32)) -> Option<PageEntry> {
        let old = self.pages.remove(&key)?;
        let len = old.data.len();
        self.current_bytes = self.current_bytes.saturating_sub(len);
        match old.queue {
            QueueKind::Small => self.small_bytes = self.small_bytes.saturating_sub(len),
            QueueKind::Main => self.main_bytes = self.main_bytes.saturating_sub(len),
        }
        if let Some(set) = self.by_db.get_mut(&key.0) {
            set.remove(&key.1);
            if set.is_empty() {
                self.by_db.remove(&key.0);
            }
        }
        Some(old)
    }

    fn record_ghost(&mut self, key: (u64, u32)) {
        let g_cap = self.ghost_cap();
        if g_cap == 0 || !self.ghost_set.insert(key) {
            return;
        }
        self.ghost.push_back(key);
        while self.ghost_set.len() > g_cap {
            let Some(old) = self.ghost.pop_front() else {
                break;
            };
            self.ghost_set.remove(&old);
        }
    }

    fn evict_one_from_small(&mut self, s_budget: usize, evicted: &mut u64) -> bool {
        while let Some((cand, seq)) = self.small.pop_front() {
            let is_live = self
                .pages
                .get(&cand)
                .is_some_and(|e| e.queue == QueueKind::Small && e.seq == seq);
            if !is_live {
                continue;
            }
            let freq = self.pages[&cand].freq();
            if freq > 0 && self.max_bytes > s_budget {
                let len = self.pages[&cand].data.len();
                self.next_seq = self.next_seq.wrapping_add(1);
                let new_seq = self.next_seq;
                if let Some(entry) = self.pages.get_mut(&cand) {
                    entry.queue = QueueKind::Main;
                    entry.seq = new_seq;
                    entry.freq.store(0, Ordering::Relaxed);
                }
                self.small_bytes = self.small_bytes.saturating_sub(len);
                self.main_bytes = self.main_bytes.saturating_add(len);
                self.main.push_back((cand, new_seq));
                if self.small_bytes < s_budget {
                    return self.evict_one_from_main(evicted);
                }
                continue;
            }
            if self.remove_live(cand).is_some() {
                *evicted += 1;
                self.record_ghost(cand);
                return true;
            }
        }
        false
    }

    fn evict_one_from_main(&mut self, evicted: &mut u64) -> bool {
        while let Some((cand, seq)) = self.main.pop_front() {
            let is_live = self
                .pages
                .get(&cand)
                .is_some_and(|e| e.queue == QueueKind::Main && e.seq == seq);
            if !is_live {
                continue;
            }
            let freq = self.pages[&cand].freq();
            if freq > 0 {
                self.pages[&cand].freq.store(freq - 1, Ordering::Relaxed);
                self.main.push_back((cand, seq));
                continue;
            }
            if self.remove_live(cand).is_some() {
                *evicted += 1;
                return true;
            }
        }
        false
    }

    fn evict_to_budget(&mut self) -> u64 {
        let mut evicted = 0u64;
        let s_budget = self.small_budget();
        while self.current_bytes > self.max_bytes {
            if self.small_bytes >= s_budget || self.main_bytes == 0 {
                if !self.evict_one_from_small(s_budget, &mut evicted)
                    && !self.evict_one_from_main(&mut evicted)
                {
                    break;
                }
            } else if !self.evict_one_from_main(&mut evicted)
                && !self.evict_one_from_small(s_budget, &mut evicted)
            {
                break;
            }
        }
        if self.max_bytes == 0 {
            self.small.clear();
            self.main.clear();
            self.ghost.clear();
            self.ghost_set.clear();
        }
        evicted
    }

    /// Reclaim stale queue tombstones only after bulk invalidation/drop (never called on hits!).
    fn prune_stale_queues_if_bloated(&mut self) {
        let threshold = self.pages.len().max(64).saturating_mul(3);
        if self.small.len() > threshold {
            let pages = &self.pages;
            self.small.retain(|(k, seq)| {
                pages
                    .get(k)
                    .is_some_and(|e| e.queue == QueueKind::Small && e.seq == *seq)
            });
        }
        if self.main.len() > threshold {
            let pages = &self.pages;
            self.main.retain(|(k, seq)| {
                pages
                    .get(k)
                    .is_some_and(|e| e.queue == QueueKind::Main && e.seq == *seq)
            });
        }
    }
}

/// Process-wide shared L1 RAM page cache bounded by a single global byte cap across ALL open
/// LiteBucket databases (e.g., 1 large DB can use the full 64 MiB RAM pool for nanosecond hits,
/// while 500 tenant DBs stay strictly capped under the exact same 64 MiB ceiling!).
///
/// Backed by scan-resistant **S3-FIFO** + `parking_lot::RwLock` + per-entry 2-bit `AtomicU8`
/// counters so concurrent readers across all databases & tenants hit L1 in parallel with zero
/// exclusive mutex contention and zero queue-compaction pauses.
#[derive(Debug, Clone)]
pub struct SharedRamCache {
    inner: Arc<RwLock<SharedRamInner>>,
    made_in: MadeIn,
}

static NEXT_DB_CACHE_ID: AtomicU64 = AtomicU64::new(1);
/// What [`set_global_ram_cache_mb`] asked for, which a forked child keeps. `usize::MAX`: nothing yet.
static GLOBAL_MAX_BYTES: AtomicUsize = AtomicUsize::new(usize::MAX);

impl SharedRamCache {
    pub fn new(max_bytes: usize) -> Self {
        Self {
            inner: Arc::new(RwLock::new(SharedRamInner::new(max_bytes))),
            made_in: MadeIn::this_process(),
        }
    }

    /// Process-wide singleton shared L1 RAM cache (default `64 MiB`, overridable via
    /// `LITEBUCKET_RAM_CACHE_MB` or [`set_global_ram_cache_mb`]).
    pub fn global() -> &'static Self {
        static GLOBAL: PerProcess<SharedRamCache> = PerProcess::new();
        GLOBAL.get_or_init(|| {
            let set = GLOBAL_MAX_BYTES.load(Ordering::Relaxed);
            if set != usize::MAX {
                return Self::new(set);
            }
            let bytes = std::env::var("LITEBUCKET_RAM_CACHE_MB")
                .ok()
                .and_then(|s| s.trim().parse::<usize>().ok())
                .map(|mb| mb.saturating_mul(1024 * 1024))
                .unwrap_or(DEFAULT_SHARED_RAM_CACHE_BYTES);
            Self::new(bytes)
        })
    }

    pub fn set_max_bytes(&self, max_bytes: usize) {
        let mut g = self.inner.write();
        g.max_bytes = max_bytes;
        g.evict_to_budget();
        g.prune_stale_queues_if_bloated();
    }

    pub fn max_bytes(&self) -> usize {
        self.inner.read().max_bytes
    }

    pub fn current_bytes(&self) -> usize {
        self.inner.read().current_bytes
    }

    pub fn total_pages(&self) -> usize {
        self.inner.read().pages.len()
    }

    /// Lock-free (shared `RwLock::read`) fast-path copy of a contiguous byte range `[req_start, req_start + avail)`
    /// spanning 1 or more cached pages for `db_id`. Returns `true` ONLY when every page in the
    /// range is present in L1 RAM (zero allocations, zero `Mutex<DbInner>` contention!).
    pub(crate) fn copy_range_fast(
        &self,
        db_id: u64,
        page_size: usize,
        req_start: u64,
        avail: usize,
        out: &mut [u8],
    ) -> bool {
        if page_size == 0 || avail == 0 {
            return true;
        }
        // Only a contended lock costs the check for a fork (see `S3DbState::lock_fast_read`).
        let g = match self.inner.try_read() {
            Some(g) => g,
            None if self.made_in.is_this_process() => self.inner.read(),
            None => return false,
        };
        let mut copied = 0usize;
        while copied < avail {
            let cur = req_start + copied as u64;
            let pgno = (cur / page_size as u64) as u32 + 1;
            let in_page = (cur % page_size as u64) as usize;
            let take = (avail - copied).min(page_size - in_page);
            let Some(entry) = g.pages.get(&(db_id, pgno)) else {
                return false;
            };
            if entry.data.len() < in_page + take {
                return false;
            }
            entry.touch();
            out[copied..copied + take].copy_from_slice(&entry.data[in_page..in_page + take]);
            copied += take;
        }
        true
    }

    /// Create an isolated per-database handle backed by this shared RAM pool.
    /// Dropping the handle automatically evicts all pages belonging to that database.
    pub fn handle(&self) -> SharedRamCacheHandle {
        SharedRamCacheHandle {
            db_id: NEXT_DB_CACHE_ID.fetch_add(1, Ordering::Relaxed),
            pool: self.clone(),
            high_water: 0,
            hits: 0,
            misses: 0,
            evictions: 0,
        }
    }
}

/// Update the process-wide shared L1 RAM cache ceiling in megabytes (`0` disables shared L1).
pub fn set_global_ram_cache_mb(mb: usize) {
    let bytes = mb.saturating_mul(1024 * 1024);
    GLOBAL_MAX_BYTES.store(bytes, Ordering::Relaxed);
    SharedRamCache::global().set_max_bytes(bytes);
}

/// Per-DB view into a [`SharedRamCache`], isolating keys by `db_id` while sharing the global
/// byte ceiling across every open database in the process.
#[derive(Debug)]
pub struct SharedRamCacheHandle {
    db_id: u64,
    pool: SharedRamCache,
    /// No page of this database above this one is cached. Only this handle inserts under `db_id`,
    /// so it needs no lock; evictions can only leave it too high, which costs one extra look.
    high_water: u32,
    pub hits: u64,
    pub misses: u64,
    pub evictions: u64,
}

impl Drop for SharedRamCacheHandle {
    fn drop(&mut self) {
        self.clear();
    }
}

impl SharedRamCacheHandle {
    pub fn capacity(&self) -> usize {
        self.pool.max_bytes() / 4096
    }

    pub fn len(&self) -> usize {
        self.pool
            .inner
            .read()
            .by_db
            .get(&self.db_id)
            .map_or(0, HashSet::len)
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn contains(&self, pgno: u32) -> bool {
        self.pool.inner.read().pages.contains_key(&(self.db_id, pgno))
    }

    pub fn cached_pgnos(&self) -> Vec<u32> {
        self.pool
            .inner
            .read()
            .by_db
            .get(&self.db_id)
            .map(|set| set.iter().copied().collect())
            .unwrap_or_default()
    }

    pub fn peek_with<R>(&self, pgno: u32, f: impl FnOnce(&[u8]) -> R) -> Option<R> {
        let g = self.pool.inner.read();
        g.pages.get(&(self.db_id, pgno)).map(|e| f(e.data.as_slice()))
    }

    /// Concurrent shared-lock zero-allocation read from L1 RAM.
    /// Multiple reader threads across all DBs/tenants execute this in parallel without blocking!
    pub fn get_into(&mut self, pgno: u32, start: usize, end: usize, dst: &mut [u8]) -> bool {
        let g = self.pool.inner.read();
        let key = (self.db_id, pgno);
        if let Some(entry) = g.pages.get(&key) {
            entry.touch();
            dst.copy_from_slice(&entry.data[start..end]);
            self.hits += 1;
            return true;
        }
        self.misses += 1;
        false
    }

    pub fn get_vec(&mut self, pgno: u32) -> Option<Vec<u8>> {
        let g = self.pool.inner.read();
        let key = (self.db_id, pgno);
        if let Some(entry) = g.pages.get(&key) {
            entry.touch();
            self.hits += 1;
            return Some(entry.data.clone());
        }
        self.misses += 1;
        None
    }

    pub fn insert(&mut self, pgno: u32, data: Vec<u8>) {
        self.insert_with_tier(pgno, data, false);
    }

    /// Insert directly into the scan-protected `Main` working-set queue (used for Page 1,
    /// B-tree interior pages, manifest hotlist warmup, and newly committed writes).
    pub fn insert_main(&mut self, pgno: u32, data: Vec<u8>) {
        self.insert_with_tier(pgno, data, true);
    }

    fn insert_with_tier(&mut self, pgno: u32, data: Vec<u8>, prefer_main: bool) {
        self.high_water = self.high_water.max(pgno);
        let g = &mut *self.pool.inner.write();
        let len = data.len();
        if g.max_bytes == 0 || len > g.max_bytes {
            return;
        }
        let key = (self.db_id, pgno);
        if let Some(entry) = g.pages.get_mut(&key) {
            let old_len = entry.data.len();
            let old_queue = entry.queue;
            entry.data = data;
            if prefer_main && old_queue == QueueKind::Small {
                g.next_seq = g.next_seq.wrapping_add(1);
                let seq = g.next_seq;
                entry.queue = QueueKind::Main;
                entry.seq = seq;
                g.small_bytes = g.small_bytes.saturating_sub(old_len);
                g.main_bytes = g.main_bytes.saturating_add(len);
                g.current_bytes = g.current_bytes.saturating_sub(old_len).saturating_add(len);
                g.main.push_back((key, seq));
            } else {
                entry.touch();
                match old_queue {
                    QueueKind::Small => {
                        g.small_bytes = g.small_bytes.saturating_sub(old_len).saturating_add(len);
                    }
                    QueueKind::Main => {
                        g.main_bytes = g.main_bytes.saturating_sub(old_len).saturating_add(len);
                    }
                }
                g.current_bytes = g.current_bytes.saturating_sub(old_len).saturating_add(len);
            }
            let evicted = g.evict_to_budget();
            self.evictions += evicted;
            return;
        }

        let in_ghost = g.ghost_set.remove(&key);
        let queue = if prefer_main || in_ghost {
            QueueKind::Main
        } else {
            QueueKind::Small
        };
        g.next_seq = g.next_seq.wrapping_add(1);
        let seq = g.next_seq;
        g.pages.insert(key, PageEntry::new(data, queue, seq));
        g.current_bytes = g.current_bytes.saturating_add(len);
        g.by_db.entry(self.db_id).or_default().insert(pgno);
        match queue {
            QueueKind::Small => {
                g.small_bytes = g.small_bytes.saturating_add(len);
                g.small.push_back((key, seq));
            }
            QueueKind::Main => {
                g.main_bytes = g.main_bytes.saturating_add(len);
                g.main.push_back((key, seq));
            }
        }
        let evicted = g.evict_to_budget();
        self.evictions += evicted;
    }

    pub fn available_bytes(&self) -> usize {
        let g = self.pool.inner.read();
        g.max_bytes.saturating_sub(g.current_bytes)
    }

    /// Insert `pgno` ONLY if free headroom remains in the shared pool (never evicts live pages
    /// belonging to this or any other open database).
    pub fn insert_if_room(&mut self, pgno: u32, data: Vec<u8>) -> bool {
        self.insert_if_room_with_tier(pgno, data, false)
    }

    /// Insert `pgno` into `Main` ONLY if free headroom remains (used by non-evicting hotlist warmup).
    pub fn insert_main_if_room(&mut self, pgno: u32, data: Vec<u8>) -> bool {
        self.insert_if_room_with_tier(pgno, data, true)
    }

    fn insert_if_room_with_tier(&mut self, pgno: u32, data: Vec<u8>, prefer_main: bool) -> bool {
        self.high_water = self.high_water.max(pgno);
        let mut g = self.pool.inner.write();
        let len = data.len();
        let key = (self.db_id, pgno);
        if g.max_bytes == 0
            || g.pages.contains_key(&key)
            || g.current_bytes.saturating_add(len) > g.max_bytes
        {
            return false;
        }
        let queue = if prefer_main || g.ghost_set.remove(&key) {
            QueueKind::Main
        } else {
            QueueKind::Small
        };
        g.next_seq = g.next_seq.wrapping_add(1);
        let seq = g.next_seq;
        g.pages.insert(key, PageEntry::new(data, queue, seq));
        g.current_bytes = g.current_bytes.saturating_add(len);
        g.by_db.entry(self.db_id).or_default().insert(pgno);
        match queue {
            QueueKind::Small => {
                g.small_bytes = g.small_bytes.saturating_add(len);
                g.small.push_back((key, seq));
            }
            QueueKind::Main => {
                g.main_bytes = g.main_bytes.saturating_add(len);
                g.main.push_back((key, seq));
            }
        }
        true
    }

    pub fn invalidate(&mut self, pgno: u32) {
        let mut g = self.pool.inner.write();
        if g.remove_live((self.db_id, pgno)).is_some() {
            g.prune_stale_queues_if_bloated();
        }
    }

    /// Drop every cached page above `max_pgno`, the new end of the file. Every commit calls this,
    /// and the pool's lock stops the reads of every other database. So a file that did not shrink
    /// takes no lock at all, and one that did costs the smaller of the pages cut off and the pages
    /// cached.
    pub fn invalidate_above(&mut self, max_pgno: u32) {
        if self.high_water <= max_pgno {
            return;
        }
        let old = std::mem::replace(&mut self.high_water, max_pgno);
        let mut g = self.pool.inner.write();
        let to_remove: Vec<u32> = match g.by_db.get(&self.db_id) {
            None => return,
            Some(set) if (old - max_pgno) as usize <= set.len() => {
                (max_pgno + 1..=old).filter(|pg| set.contains(pg)).collect()
            }
            Some(set) => set.iter().copied().filter(|&pg| pg > max_pgno).collect(),
        };
        if to_remove.is_empty() {
            return;
        }
        for pg in to_remove {
            g.remove_live((self.db_id, pg));
        }
        g.prune_stale_queues_if_bloated();
    }

    pub fn clear(&mut self) {
        let mut g = self.pool.inner.write();
        if let Some(set) = g.by_db.remove(&self.db_id) {
            for pg in set {
                if let Some(old) = g.pages.remove(&(self.db_id, pg)) {
                    let len = old.data.len();
                    g.current_bytes = g.current_bytes.saturating_sub(len);
                    match old.queue {
                        QueueKind::Small => g.small_bytes = g.small_bytes.saturating_sub(len),
                        QueueKind::Main => g.main_bytes = g.main_bytes.saturating_sub(len),
                    }
                }
            }
            g.prune_stale_queues_if_bloated();
        }
    }

    /// Return up to `limit` cached page numbers belonging to this DB ordered hottest-first:
    /// proven `Main` working-set pages first, then higher `freq`, then newer generation.
    pub fn hottest_pages(&self, limit: usize) -> Vec<u32> {
        if limit == 0 {
            return Vec::new();
        }
        let g = self.pool.inner.read();
        let Some(set) = g.by_db.get(&self.db_id) else {
            return Vec::new();
        };
        let mut entries: Vec<(bool, u8, u64, u32)> = set
            .iter()
            .filter_map(|&pg| {
                g.pages
                    .get(&(self.db_id, pg))
                    .map(|e| (e.queue == QueueKind::Main, e.freq(), e.seq, pg))
            })
            .collect();
        drop(g);
        entries.sort_unstable_by(|a, b| {
            b.0.cmp(&a.0)
                .then_with(|| b.1.cmp(&a.1))
                .then_with(|| b.2.cmp(&a.2))
                .then_with(|| a.3.cmp(&b.3))
        });
        entries.truncate(limit);
        entries.into_iter().map(|(_, _, _, pg)| pg).collect()
    }
}

/// Unified L1 cache used by `DbInner`: either a dedicated local [`LruPageCache`] (when an explicit
/// per-DB `cache_pages` limit is configured) or a handle into the process-wide [`SharedRamCache`].
#[derive(Debug)]
pub(crate) enum DbPageCache {
    Local(Box<LruPageCache>),
    Shared(SharedRamCacheHandle),
}

impl DbPageCache {
    pub fn local(capacity: usize) -> Self {
        Self::Local(Box::new(LruPageCache::new(capacity)))
    }

    pub fn shared_global() -> Self {
        Self::Shared(SharedRamCache::global().handle())
    }

    pub fn shared_pool(pool: &SharedRamCache) -> Self {
        Self::Shared(pool.handle())
    }

    pub fn shared_fast_handle(&self) -> Option<(u64, SharedRamCache)> {
        match self {
            Self::Local(_) => None,
            Self::Shared(c) => Some((c.db_id, c.pool.clone())),
        }
    }

    pub fn available_bytes(&self, page_size: usize) -> usize {
        match self {
            Self::Local(c) => c.available_bytes(page_size),
            Self::Shared(c) => c.available_bytes(),
        }
    }

    pub fn capacity(&self) -> usize {
        match self {
            Self::Local(c) => c.capacity(),
            Self::Shared(c) => c.capacity(),
        }
    }

    pub fn len(&self) -> usize {
        match self {
            Self::Local(c) => c.len(),
            Self::Shared(c) => c.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        match self {
            Self::Local(c) => c.is_empty(),
            Self::Shared(c) => c.is_empty(),
        }
    }

    pub fn contains(&self, pgno: u32) -> bool {
        match self {
            Self::Local(c) => c.contains(pgno),
            Self::Shared(c) => c.contains(pgno),
        }
    }

    pub fn cached_pgnos(&self) -> Vec<u32> {
        match self {
            Self::Local(c) => c.cached_pgnos(),
            Self::Shared(c) => c.cached_pgnos(),
        }
    }

    pub fn peek_with<R>(&self, pgno: u32, f: impl FnOnce(&[u8]) -> R) -> Option<R> {
        match self {
            Self::Local(c) => c.peek(pgno).map(f),
            Self::Shared(c) => c.peek_with(pgno, f),
        }
    }

    pub fn get_into(&mut self, pgno: u32, start: usize, end: usize, dst: &mut [u8]) -> bool {
        match self {
            Self::Local(c) => {
                if let Some(page) = c.get(pgno) {
                    dst.copy_from_slice(&page[start..end]);
                    true
                } else {
                    false
                }
            }
            Self::Shared(c) => c.get_into(pgno, start, end, dst),
        }
    }

    pub fn get_vec(&mut self, pgno: u32) -> Option<Vec<u8>> {
        match self {
            Self::Local(c) => c.get(pgno).map(|b| b.to_vec()),
            Self::Shared(c) => c.get_vec(pgno),
        }
    }

    pub fn insert(&mut self, pgno: u32, data: Vec<u8>) {
        match self {
            Self::Local(c) => c.insert(pgno, data),
            Self::Shared(c) => c.insert(pgno, data),
        }
    }

    pub fn insert_main(&mut self, pgno: u32, data: Vec<u8>) {
        match self {
            Self::Local(c) => c.insert_main(pgno, data),
            Self::Shared(c) => c.insert_main(pgno, data),
        }
    }

    pub fn insert_if_room(&mut self, pgno: u32, data: Vec<u8>) -> bool {
        match self {
            Self::Local(c) => c.insert_if_room(pgno, data),
            Self::Shared(c) => c.insert_if_room(pgno, data),
        }
    }

    pub fn insert_main_if_room(&mut self, pgno: u32, data: Vec<u8>) -> bool {
        match self {
            Self::Local(c) => c.insert_main_if_room(pgno, data),
            Self::Shared(c) => c.insert_main_if_room(pgno, data),
        }
    }

    pub fn invalidate(&mut self, pgno: u32) {
        match self {
            Self::Local(c) => c.invalidate(pgno),
            Self::Shared(c) => c.invalidate(pgno),
        }
    }

    pub fn invalidate_above(&mut self, max_pgno: u32) {
        match self {
            Self::Local(c) => c.invalidate_above(max_pgno),
            Self::Shared(c) => c.invalidate_above(max_pgno),
        }
    }

    pub fn clear(&mut self) {
        match self {
            Self::Local(c) => c.clear(),
            Self::Shared(c) => c.clear(),
        }
    }

    pub fn hits(&self) -> u64 {
        match self {
            Self::Local(c) => c.hits,
            Self::Shared(c) => c.hits,
        }
    }

    pub fn misses(&self) -> u64 {
        match self {
            Self::Local(c) => c.misses,
            Self::Shared(c) => c.misses,
        }
    }

    pub fn evictions(&self) -> u64 {
        match self {
            Self::Local(c) => c.evictions,
            Self::Shared(c) => c.evictions,
        }
    }

    pub fn hottest_pages(&self, limit: usize) -> Vec<u32> {
        match self {
            Self::Local(c) => c.hottest_pages(limit),
            Self::Shared(c) => c.hottest_pages(limit),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shared_ram_cache_caps_memory_across_many_dbs_isolates_and_reclaims_on_drop() {
        // 16 KiB global budget = 4 pages across ALL databases in this pool
        let pool = SharedRamCache::new(16 * 1024);
        let mut db_a = pool.handle();
        let mut db_b = pool.handle();

        db_a.insert(1, vec![0xAA; 4096]);
        db_a.insert(2, vec![0xA2; 4096]);
        db_b.insert(1, vec![0xBB; 4096]);
        db_b.insert(2, vec![0xB2; 4096]);
        assert_eq!(pool.current_bytes(), 16 * 1024);
        assert_eq!(pool.total_pages(), 4);

        // Same page number 1 stays strictly isolated between db_a and db_b
        assert_eq!(db_a.get_vec(1).unwrap()[0], 0xAA);
        assert_eq!(db_b.get_vec(1).unwrap()[0], 0xBB);

        // Inserting a 5th page evicts a cold page across the shared pool without exceeding cap
        db_b.insert(3, vec![0xB3; 4096]);
        assert!(pool.current_bytes() <= 16 * 1024);
        assert_eq!(pool.total_pages(), 4);
        assert!(db_b.evictions >= 1);

        // invalidate_above only affects db_b, never db_a
        db_b.invalidate_above(1);
        assert!(db_b.contains(1));
        assert!(!db_b.contains(3));
        assert!(db_a.contains(1));

        // Dropping db_a immediately returns its pages to the pool
        let before_drop = pool.current_bytes();
        drop(db_a);
        assert!(pool.current_bytes() < before_drop);
        assert_eq!(pool.total_pages(), db_b.len());

        // Dynamic shrink evicts immediately
        pool.set_max_bytes(0);
        assert_eq!(pool.current_bytes(), 0);
        assert_eq!(pool.total_pages(), 0);
    }

    /// `invalidate_above` skips its walk when it knows nothing is cached past the end. Whatever ran
    /// before it, no page past the end may stay, and no other page may go: checked against a plain
    /// walk over 60,000 random operations, on both caches, with evictions.
    #[test]
    fn invalidate_above_never_leaves_a_page_past_the_end() {
        for seed in 1..=20u64 {
            let mut x = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15);
            let mut below = move |n: u32| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                ((x >> 33) % n as u64) as u32
            };
            let pool = SharedRamCache::new(60 * 512);
            let mut dbs = [
                DbPageCache::shared_pool(&pool),
                DbPageCache::shared_pool(&pool),
                DbPageCache::local(40),
            ];
            for _ in 0..3_000 {
                let db = below(3) as usize;
                let pgno = below(120) + 1;
                let page = vec![pgno as u8; 512];
                match below(12) {
                    0..=2 => dbs[db].insert(pgno, page),
                    3 | 4 => dbs[db].insert_main(pgno, page),
                    5 => _ = dbs[db].insert_if_room(pgno, page),
                    6 => _ = dbs[db].insert_main_if_room(pgno, page),
                    7 => _ = dbs[db].get_vec(pgno),
                    8 => dbs[db].invalidate(pgno),
                    9 if below(20) == 0 => dbs[db].clear(),
                    _ => {
                        let sorted = |c: &DbPageCache| {
                            let mut v = c.cached_pgnos();
                            v.sort_unstable();
                            v
                        };
                        let mut want = dbs.each_ref().map(sorted);
                        want[db].retain(|&pg| pg <= pgno);
                        dbs[db].invalidate_above(pgno);
                        assert_eq!(dbs.each_ref().map(sorted), want, "seed {seed}, end {pgno}");
                    }
                }
                assert_eq!(pool.current_bytes(), pool.total_pages() * 512);
            }
        }
    }

    /// The point of the high-water mark: a commit that does not shrink its file must not wait for,
    /// or hold up, the readers of the other databases in the pool.
    #[test]
    fn invalidate_above_takes_no_lock_unless_the_file_shrank() {
        let pool = SharedRamCache::new(1 << 20);
        let mut db = pool.handle();
        for pg in 1..=50 {
            db.insert(pg, vec![0; 4096]);
        }
        let reader = pool.inner.read();
        db.invalidate_above(50); // would deadlock here if it took the write lock
        db.invalidate_above(51);
        drop(reader);
        db.invalidate_above(49);
        assert_eq!(db.len(), 49);
    }

    #[test]
    fn insert_if_room_uses_free_headroom_without_evicting_other_dbs() {
        let pool = SharedRamCache::new(12 * 1024); // 3 pages
        let mut db_a = pool.handle();
        let mut db_b = pool.handle();

        assert_eq!(db_a.available_bytes(), 12 * 1024);
        assert!(db_a.insert_if_room(1, vec![0xAA; 4096]));
        assert!(db_a.insert_if_room(2, vec![0xA2; 4096]));
        assert_eq!(db_b.available_bytes(), 4096);

        // db_b can use the 1 remaining free slot, then stops with ZERO evictions of db_a!
        assert!(db_b.insert_if_room(1, vec![0xBB; 4096]));
        assert!(!db_b.insert_if_room(2, vec![0xB2; 4096]));
        assert_eq!(db_b.evictions, 0);
        assert!(db_a.contains(1));
        assert!(db_a.contains(2));
        assert!(db_b.contains(1));
        assert!(!db_b.contains(2));
    }

    #[test]
    fn s3_fifo_survives_10x_sequential_scan_and_preserves_hot_working_set() {
        // 100-page shared L1 cache (400 KiB): Small = 10 pages, Main = 90 pages.
        let pool = SharedRamCache::new(100 * 4096);
        let mut tenant_hot = pool.handle();
        let mut tenant_scan = pool.handle();

        // Tenant A builds a 50-page hot working set (accessed 3 times each -> promoted to Main).
        for pg in 1..=50u32 {
            tenant_hot.insert(pg, vec![pg as u8; 4096]);
            assert!(tenant_hot.get_vec(pg).is_some());
            assert!(tenant_hot.get_vec(pg).is_some());
        }
        // Tenant B runs a massive 1,000-page sequential scan (10x entire L1 capacity, 1 read each).
        // Under pure LRU, 100% of Tenant A's 50 hot pages would be wiped out (0/50 surviving)!
        for pg in 1000..2000u32 {
            tenant_scan.insert(pg, vec![0xCC; 4096]);
        }

        let survived = (1..=50u32).filter(|&pg| tenant_hot.contains(pg)).count();
        assert!(
            survived >= 45,
            "S3-FIFO must preserve hot working set during 10x sequential scan (got {survived}/50)"
        );

        // Also verify hottest_pages() for a single DB with mixed hot + scan pages never lets
        // one-hit scan pages displace the true hot working set in manifest hot_page_ranges.
        let mut local = LruPageCache::new(100);
        for pg in 1..=40u32 {
            local.insert(pg, vec![1; 4096]);
            let _ = local.get(pg);
            let _ = local.get(pg);
        }
        for pg in 500..1500u32 {
            local.insert(pg, vec![2; 4096]);
        }
        let top40 = local.hottest_pages(40);
        let hot_in_top = top40.iter().filter(|&&pg| (1..=40).contains(&pg)).count();
        assert!(
            hot_in_top >= 35,
            "hottest_pages must prioritize proven Main pages over scan pages (got {hot_in_top}/40)"
        );
    }

    #[test]
    fn s3_fifo_ghost_queue_recalls_reaccessed_pages_into_main() {
        let pool = SharedRamCache::new(40 * 4096); // Small = 4, Main = 36
        let mut db = pool.handle();

        // Insert page 77 once into Small, then push 50 scan pages (>40 capacity) so 77 is evicted to Ghost.
        db.insert(77, vec![0x77; 4096]);
        for pg in 200..250u32 {
            db.insert(pg, vec![0xEE; 4096]);
        }
        assert!(!db.contains(77), "one-hit page should leave Small into Ghost");

        // Re-inserting 77 hits Ghost -> promotes straight into Main, surviving another huge scan!
        db.insert(77, vec![0x77; 4096]);
        for pg in 300..500u32 {
            db.insert(pg, vec![0xDD; 4096]);
        }
        assert!(
            db.contains(77),
            "ghost-recalled page must enter Main and survive subsequent sequential scans"
        );
    }

    #[test]
    fn shared_ram_cache_parallel_rwlock_reads_scale_cleanly() {
        let pool = SharedRamCache::new(256 * 4096);
        let mut seed = pool.handle();
        for pg in 1..=128u32 {
            seed.insert_main(pg, vec![pg as u8; 4096]);
        }
        let mut handles: Vec<_> = (0..8)
            .map(|_| {
                let mut h = pool.handle();
                for pg in 1..=16u32 {
                    h.insert_main(pg, vec![pg as u8; 4096]);
                }
                h
            })
            .collect();

        std::thread::scope(|s| {
            for h in &mut handles {
                s.spawn(move || {
                    let mut buf = [0u8; 4096];
                    for _ in 0..2_000 {
                        for pg in 1..=16u32 {
                            assert!(h.get_into(pg, 0, 4096, &mut buf));
                            assert_eq!(buf[0], pg as u8);
                        }
                    }
                });
            }
        });
        for h in &handles {
            assert_eq!(h.hits, 32_000);
            assert_eq!(h.misses, 0);
        }
    }
}
