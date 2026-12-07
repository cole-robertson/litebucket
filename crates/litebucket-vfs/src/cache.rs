use std::collections::{HashMap, VecDeque};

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
                    && *cur_stamp == cand_stamp {
                        self.pages.remove(&cand);
                        self.evictions += 1;
                    }
            } else {
                break;
            }
        }
        self.compact_queue();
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

    fn compact_queue(&mut self) {
        if self.order.len() > self.capacity * 4 {
            let pages = &self.pages;
            self.order
                .retain(|(pg, st)| pages.get(pg).map(|(_, cur)| cur == st).unwrap_or(false));
        }
    }
}
