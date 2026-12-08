use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use parking_lot::Mutex;

/// Default process-wide shared L1 RAM cache budget across all open LiteBucket databases:
/// **64 MiB** (16,384 × 4 KB pages). Override via `LITEBUCKET_RAM_CACHE_MB` or
/// [`set_global_ram_cache_mb`].
pub const DEFAULT_SHARED_RAM_CACHE_BYTES: usize = 64 * 1024 * 1024;

/// Bounded LRU page cache (4 KB SQLite pages) with exact hit/miss/eviction telemetry.
/// Keeps ephemeral container memory/disk bounded even when the backing DB in R2/S3 is larger.
#[derive(Debug)]
pub struct LruPageCache {
    capacity: usize,
    pages: HashMap<u32, (Vec<u8>, u64)>,
    order: VecDeque<(u32, u64)>,
    tick: u64,
    pub hits: u64,
    pub misses: u64,
    pub evictions: u64,
}

impl LruPageCache {
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(16),
            pages: HashMap::new(),
            order: VecDeque::new(),
            tick: 0,
            hits: 0,
            misses: 0,
            evictions: 0,
        }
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
        self.pages.get(&pgno).map(|(b, _)| b.as_slice())
    }

    pub fn get(&mut self, pgno: u32) -> Option<&[u8]> {
        if let Some((_, stamp)) = self.pages.get_mut(&pgno) {
            self.tick += 1;
            *stamp = self.tick;
            self.order.push_back((pgno, self.tick));
            self.hits += 1;
            self.compact_queue();
            return self.pages.get(&pgno).map(|(b, _)| b.as_slice());
        }
        self.misses += 1;
        None
    }

    pub fn insert(&mut self, pgno: u32, data: Vec<u8>) {
        self.tick += 1;
        let stamp = self.tick;
        self.pages.insert(pgno, (data, stamp));
        self.order.push_back((pgno, stamp));
        while self.pages.len() > self.capacity {
            if let Some((cand, cand_stamp)) = self.order.pop_front() {
                if let Some((_, cur_stamp)) = self.pages.get(&cand)
                    && *cur_stamp == cand_stamp
                {
                    self.pages.remove(&cand);
                    self.evictions += 1;
                }
            } else {
                break;
            }
        }
        self.compact_queue();
    }

    pub fn available_bytes(&self, page_size: usize) -> usize {
        self.capacity
            .saturating_sub(self.pages.len())
            .saturating_mul(page_size)
    }

    /// Insert `pgno` ONLY if free capacity remains (never evicts existing cached pages).
    pub fn insert_if_room(&mut self, pgno: u32, data: Vec<u8>) -> bool {
        if self.capacity == 0
            || self.pages.contains_key(&pgno)
            || self.pages.len() >= self.capacity
        {
            return false;
        }
        self.tick += 1;
        let stamp = self.tick;
        self.pages.insert(pgno, (data, stamp));
        self.order.push_back((pgno, stamp));
        self.compact_queue();
        true
    }

    pub fn invalidate(&mut self, pgno: u32) {
        self.pages.remove(&pgno);
    }

    pub fn invalidate_above(&mut self, max_pgno: u32) {
        self.pages.retain(|&pg, _| pg <= max_pgno);
    }

    pub fn clear(&mut self) {
        self.pages.clear();
        self.order.clear();
    }

    /// Return up to `limit` cached page numbers ordered most-recently-used (hottest) first.
    pub fn hottest_pages(&self, limit: usize) -> Vec<u32> {
        if limit == 0 || self.pages.is_empty() {
            return Vec::new();
        }
        let mut entries: Vec<(u32, u64)> = self
            .pages
            .iter()
            .map(|(&pg, &(_, stamp))| (pg, stamp))
            .collect();
        entries.sort_unstable_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        entries.truncate(limit);
        entries.into_iter().map(|(pg, _)| pg).collect()
    }

    fn compact_queue(&mut self) {
        if self.order.len() > self.capacity * 4 {
            let pages = &self.pages;
            self.order
                .retain(|(pg, st)| pages.get(pg).map(|(_, cur)| cur == st).unwrap_or(false));
        }
    }
}

#[derive(Debug)]
struct SharedRamInner {
    max_bytes: usize,
    current_bytes: usize,
    pages: HashMap<(u64, u32), (Vec<u8>, u64)>,
    by_db: HashMap<u64, HashSet<u32>>,
    order: VecDeque<((u64, u32), u64)>,
    tick: u64,
}

impl SharedRamInner {
    fn new(max_bytes: usize) -> Self {
        Self {
            max_bytes,
            current_bytes: 0,
            pages: HashMap::new(),
            by_db: HashMap::new(),
            order: VecDeque::new(),
            tick: 0,
        }
    }

    fn evict_to_budget(&mut self) -> u64 {
        let mut evicted = 0u64;
        while self.current_bytes > self.max_bytes {
            let Some((cand, cand_stamp)) = self.order.pop_front() else {
                break;
            };
            if let Some((_, cur_stamp)) = self.pages.get(&cand)
                && *cur_stamp == cand_stamp
                && let Some((old, _)) = self.pages.remove(&cand)
            {
                self.current_bytes = self.current_bytes.saturating_sub(old.len());
                if let Some(set) = self.by_db.get_mut(&cand.0) {
                    set.remove(&cand.1);
                    if set.is_empty() {
                        self.by_db.remove(&cand.0);
                    }
                }
                evicted += 1;
            }
        }
        evicted
    }

    fn compact_queue(&mut self) {
        let threshold = self.pages.len().max(64).saturating_mul(4);
        if self.order.len() > threshold {
            let pages = &self.pages;
            self.order
                .retain(|(k, st)| pages.get(k).map(|(_, cur)| cur == st).unwrap_or(false));
        }
    }
}

/// Process-wide shared L1 RAM page cache bounded by a single global byte cap across ALL open
/// LiteBucket databases (e.g., 1 large DB can use the full 64 MiB RAM pool for nanosecond hits,
/// while 500 tenant DBs stay strictly capped under the exact same 64 MiB ceiling!).
#[derive(Debug, Clone)]
pub struct SharedRamCache {
    inner: Arc<Mutex<SharedRamInner>>,
}

static NEXT_DB_CACHE_ID: AtomicU64 = AtomicU64::new(1);

impl SharedRamCache {
    pub fn new(max_bytes: usize) -> Self {
        Self {
            inner: Arc::new(Mutex::new(SharedRamInner::new(max_bytes))),
        }
    }

    /// Process-wide singleton shared L1 RAM cache (default `64 MiB`, overridable via
    /// `LITEBUCKET_RAM_CACHE_MB` or [`set_global_ram_cache_mb`]).
    pub fn global() -> &'static Self {
        static GLOBAL: OnceLock<SharedRamCache> = OnceLock::new();
        GLOBAL.get_or_init(|| {
            let bytes = std::env::var("LITEBUCKET_RAM_CACHE_MB")
                .ok()
                .and_then(|s| s.trim().parse::<usize>().ok())
                .map(|mb| mb.saturating_mul(1024 * 1024))
                .unwrap_or(DEFAULT_SHARED_RAM_CACHE_BYTES);
            Self::new(bytes)
        })
    }

    pub fn set_max_bytes(&self, max_bytes: usize) {
        let mut g = self.inner.lock();
        g.max_bytes = max_bytes;
        g.evict_to_budget();
        g.compact_queue();
    }

    pub fn max_bytes(&self) -> usize {
        self.inner.lock().max_bytes
    }

    pub fn current_bytes(&self) -> usize {
        self.inner.lock().current_bytes
    }

    pub fn total_pages(&self) -> usize {
        self.inner.lock().pages.len()
    }

    /// Create an isolated per-database handle backed by this shared RAM pool.
    /// Dropping the handle automatically evicts all pages belonging to that database.
    pub fn handle(&self) -> SharedRamCacheHandle {
        SharedRamCacheHandle {
            db_id: NEXT_DB_CACHE_ID.fetch_add(1, Ordering::Relaxed),
            pool: self.clone(),
            hits: 0,
            misses: 0,
            evictions: 0,
        }
    }
}

/// Update the process-wide shared L1 RAM cache ceiling in megabytes (`0` disables shared L1).
pub fn set_global_ram_cache_mb(mb: usize) {
    SharedRamCache::global().set_max_bytes(mb.saturating_mul(1024 * 1024));
}

/// Per-DB view into a [`SharedRamCache`], isolating keys by `db_id` while sharing the global
/// byte ceiling across every open database in the process.
#[derive(Debug)]
pub struct SharedRamCacheHandle {
    db_id: u64,
    pool: SharedRamCache,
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
            .lock()
            .by_db
            .get(&self.db_id)
            .map_or(0, HashSet::len)
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn contains(&self, pgno: u32) -> bool {
        self.pool.inner.lock().pages.contains_key(&(self.db_id, pgno))
    }

    pub fn peek_with<R>(&self, pgno: u32, f: impl FnOnce(&[u8]) -> R) -> Option<R> {
        let g = self.pool.inner.lock();
        g.pages.get(&(self.db_id, pgno)).map(|(b, _)| f(b.as_slice()))
    }

    pub fn get_into(&mut self, pgno: u32, start: usize, end: usize, dst: &mut [u8]) -> bool {
        let mut g = self.pool.inner.lock();
        let key = (self.db_id, pgno);
        if g.pages.contains_key(&key) {
            g.tick += 1;
            let tick = g.tick;
            if let Some((buf, stamp)) = g.pages.get_mut(&key) {
                *stamp = tick;
                dst.copy_from_slice(&buf[start..end]);
            }
            g.order.push_back((key, tick));
            g.compact_queue();
            self.hits += 1;
            return true;
        }
        self.misses += 1;
        false
    }

    pub fn get_vec(&mut self, pgno: u32) -> Option<Vec<u8>> {
        let mut g = self.pool.inner.lock();
        let key = (self.db_id, pgno);
        if g.pages.contains_key(&key) {
            g.tick += 1;
            let tick = g.tick;
            let out = g.pages.get_mut(&key).map(|(buf, stamp)| {
                *stamp = tick;
                buf.clone()
            });
            g.order.push_back((key, tick));
            g.compact_queue();
            self.hits += 1;
            return out;
        }
        self.misses += 1;
        None
    }

    pub fn insert(&mut self, pgno: u32, data: Vec<u8>) {
        let mut g = self.pool.inner.lock();
        let len = data.len();
        if g.max_bytes == 0 || len > g.max_bytes {
            return;
        }
        let key = (self.db_id, pgno);
        g.tick += 1;
        let stamp = g.tick;
        if let Some((old, _)) = g.pages.insert(key, (data, stamp)) {
            g.current_bytes = g.current_bytes.saturating_sub(old.len());
        }
        g.current_bytes = g.current_bytes.saturating_add(len);
        g.by_db.entry(self.db_id).or_default().insert(pgno);
        g.order.push_back((key, stamp));
        let evicted = g.evict_to_budget();
        self.evictions += evicted;
        g.compact_queue();
    }

    pub fn available_bytes(&self) -> usize {
        let g = self.pool.inner.lock();
        g.max_bytes.saturating_sub(g.current_bytes)
    }

    /// Insert `pgno` ONLY if free headroom remains in the shared pool (never evicts live pages
    /// belonging to this or any other open database).
    pub fn insert_if_room(&mut self, pgno: u32, data: Vec<u8>) -> bool {
        let mut g = self.pool.inner.lock();
        let len = data.len();
        let key = (self.db_id, pgno);
        if g.max_bytes == 0
            || g.pages.contains_key(&key)
            || g.current_bytes.saturating_add(len) > g.max_bytes
        {
            return false;
        }
        g.tick += 1;
        let stamp = g.tick;
        g.pages.insert(key, (data, stamp));
        g.current_bytes = g.current_bytes.saturating_add(len);
        g.by_db.entry(self.db_id).or_default().insert(pgno);
        g.order.push_back((key, stamp));
        g.compact_queue();
        true
    }

    pub fn invalidate(&mut self, pgno: u32) {
        let mut g = self.pool.inner.lock();
        if let Some((old, _)) = g.pages.remove(&(self.db_id, pgno)) {
            g.current_bytes = g.current_bytes.saturating_sub(old.len());
        }
        if let Some(set) = g.by_db.get_mut(&self.db_id) {
            set.remove(&pgno);
            if set.is_empty() {
                g.by_db.remove(&self.db_id);
            }
        }
    }

    pub fn invalidate_above(&mut self, max_pgno: u32) {
        let mut g = self.pool.inner.lock();
        let to_remove: Vec<u32> = g
            .by_db
            .get(&self.db_id)
            .map(|set| set.iter().copied().filter(|&pg| pg > max_pgno).collect())
            .unwrap_or_default();
        if to_remove.is_empty() {
            return;
        }
        for pg in &to_remove {
            if let Some((old, _)) = g.pages.remove(&(self.db_id, *pg)) {
                g.current_bytes = g.current_bytes.saturating_sub(old.len());
            }
        }
        if let Some(set) = g.by_db.get_mut(&self.db_id) {
            for pg in to_remove {
                set.remove(&pg);
            }
            if set.is_empty() {
                g.by_db.remove(&self.db_id);
            }
        }
    }

    pub fn clear(&mut self) {
        let mut g = self.pool.inner.lock();
        if let Some(set) = g.by_db.remove(&self.db_id) {
            for pg in set {
                if let Some((old, _)) = g.pages.remove(&(self.db_id, pg)) {
                    g.current_bytes = g.current_bytes.saturating_sub(old.len());
                }
            }
            g.compact_queue();
        }
    }

    /// Return up to `limit` cached page numbers belonging to this DB ordered hottest-first.
    pub fn hottest_pages(&self, limit: usize) -> Vec<u32> {
        if limit == 0 {
            return Vec::new();
        }
        let g = self.pool.inner.lock();
        let Some(set) = g.by_db.get(&self.db_id) else {
            return Vec::new();
        };
        let mut entries: Vec<(u32, u64)> = set
            .iter()
            .filter_map(|&pg| g.pages.get(&(self.db_id, pg)).map(|(_, st)| (pg, *st)))
            .collect();
        drop(g);
        entries.sort_unstable_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        entries.truncate(limit);
        entries.into_iter().map(|(pg, _)| pg).collect()
    }
}

/// Unified L1 cache used by `DbInner`: either a dedicated local [`LruPageCache`] (when an explicit
/// per-DB `cache_pages` limit is configured) or a handle into the process-wide [`SharedRamCache`].
#[derive(Debug)]
pub(crate) enum DbPageCache {
    Local(LruPageCache),
    Shared(SharedRamCacheHandle),
}

impl DbPageCache {
    pub fn local(capacity: usize) -> Self {
        Self::Local(LruPageCache::new(capacity))
    }

    pub fn shared_global() -> Self {
        Self::Shared(SharedRamCache::global().handle())
    }

    pub fn shared_pool(pool: &SharedRamCache) -> Self {
        Self::Shared(pool.handle())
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

    pub fn insert_if_room(&mut self, pgno: u32, data: Vec<u8>) -> bool {
        match self {
            Self::Local(c) => c.insert_if_room(pgno, data),
            Self::Shared(c) => c.insert_if_room(pgno, data),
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

        // Inserting a 5th page evicts the LRU page across the shared pool without exceeding cap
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
}
