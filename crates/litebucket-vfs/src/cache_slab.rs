//! OS-reclaimable `mmap`-backed 4 KiB page slab and container cgroup memory-pressure sensing
//! for [`crate::cache::SharedRamCache`].
//!
//! Why a dedicated anonymous `mmap` slab instead of `Vec<u8>` on the global allocator?
//! - Virtual segments (`16 MiB` each) fault **0 bytes of physical RSS** until slots are written.
//! - Normal steady-state evictions reuse slots in O(1) with **zero syscalls** and zero heap
//!   fragmentation.
//! - Under container memory pressure, budget shrink, or DB close, [`PageSlab::reclaim_unused`]
//!   coalesces free slots and calls `madvise(MADV_DONTNEED)` (Linux) / `MADV_FREE` (macOS),
//!   handing physical RAM **immediately back to the kernel** instead of leaving freed pages
//!   trapped in glibc/allocator arenas.

pub const SLAB_PAGE_SIZE: usize = 4096;
pub const AUTO_RAM_MIN_BYTES: usize = 64 * 1024 * 1024;
pub const AUTO_RAM_MAX_BYTES: usize = 1024 * 1024 * 1024;
pub const PRESSURE_FLOOR_HIGH_BYTES: usize = 8 * 1024 * 1024;
pub const PRESSURE_FLOOR_CRITICAL_BYTES: usize = 4 * 1024 * 1024;
pub const PRESSURE_WARMUP_PAUSE_PCT: u64 = 60;
pub const PRESSURE_SHED_PCT: u64 = 72;
pub const PRESSURE_CRITICAL_PCT: u64 = 85;

/// Compute the default zero-knob elastic L1 ceiling from container cgroup memory limit (or host
/// RAM fallback): `25%` of available memory, clamped to `[64 MiB, 1024 MiB]`.
///
/// Because [`PageSlab`] is backed by anonymous `mmap`, reserving capacity does not consume
/// physical RAM until pages are actually read, and [`crate::cache::SharedRamCache`] sheds pages
/// back to the kernel via `madvise` whenever container memory utilization climbs past 72%.
pub fn auto_ram_cache_bytes() -> usize {
    detect_memory_limit_bytes()
        .map(|limit| (limit / 4).clamp(AUTO_RAM_MIN_BYTES, AUTO_RAM_MAX_BYTES))
        .unwrap_or(AUTO_RAM_MIN_BYTES)
}

/// Same as [`auto_ram_cache_bytes`], expressed in MiB.
pub fn auto_ram_cache_mb() -> usize {
    auto_ram_cache_bytes() / (1024 * 1024)
}

/// Detect the effective memory limit for this process (cgroup v2 -> cgroup v1 -> host RAM).
pub fn detect_memory_limit_bytes() -> Option<usize> {
    #[cfg(target_os = "linux")]
    {
        let host = read_proc_meminfo_kb("MemTotal:").map(|kb| kb.saturating_mul(1024));
        let cgroup = read_cgroup_limit_bytes();
        match (cgroup, host) {
            (Some(cg), Some(h)) if cg > 0 && cg < h => Some(cg),
            (Some(cg), None) if cg > 0 => Some(cg),
            (_, Some(h)) if h > 0 => Some(h),
            _ => None,
        }
    }
    #[cfg(target_os = "macos")]
    {
        let mut mem: u64 = 0;
        let mut len = std::mem::size_of::<u64>();
        let name = c"hw.memsize";
        // SAFETY: `sysctlbyname` writes a single `u64` into `mem` when `len` matches.
        let rc = unsafe {
            libc::sysctlbyname(
                name.as_ptr(),
                (&mut mem as *mut u64).cast(),
                &mut len,
                std::ptr::null_mut(),
                0,
            )
        };
        if rc == 0 && mem > 0 {
            usize::try_from(mem).ok()
        } else {
            None
        }
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        None
    }
}

/// Sample `(used_bytes, limit_bytes)` for container/system memory pressure checks.
///
/// Prefers cgroup v2 (`memory.current` / `memory.max`), then cgroup v1, then `/proc/meminfo`
/// (`MemTotal - MemAvailable`). Returns `None` on platforms without cheap memory telemetry.
pub fn read_system_memory_usage() -> Option<(usize, usize)> {
    #[cfg(target_os = "linux")]
    {
        let host_total = read_proc_meminfo_kb("MemTotal:").map(|kb| kb.saturating_mul(1024));
        // 1. cgroup v2 (Docker, Kubernetes, Laravel Cloud, Fly, systemd slices)
        if let (Some(limit), Some(current)) = (
            read_numeric_file("/sys/fs/cgroup/memory.max"),
            read_numeric_file("/sys/fs/cgroup/memory.current"),
        ) && limit > 0
            && host_total.is_none_or(|h| limit <= h)
        {
            return Some((current, limit));
        }
        // 2. cgroup v1 fallback
        if let (Some(limit), Some(current)) = (
            read_numeric_file("/sys/fs/cgroup/memory/memory.limit_in_bytes"),
            read_numeric_file("/sys/fs/cgroup/memory/memory.usage_in_bytes"),
        ) && limit > 0
            && host_total.is_none_or(|h| limit < h)
        {
            return Some((current, limit));
        }
        // 3. Host /proc/meminfo fallback (bare VPS / non-limited container)
        let total = host_total?;
        let avail = read_proc_meminfo_kb("MemAvailable:")?.saturating_mul(1024);
        if total > 0 {
            return Some((total.saturating_sub(avail), total));
        }
        None
    }
    #[cfg(not(target_os = "linux"))]
    {
        None
    }
}

#[cfg(target_os = "linux")]
fn read_cgroup_limit_bytes() -> Option<usize> {
    read_numeric_file("/sys/fs/cgroup/memory.max")
        .or_else(|| read_numeric_file("/sys/fs/cgroup/memory/memory.limit_in_bytes"))
}

#[cfg(target_os = "linux")]
fn read_numeric_file(path: &str) -> Option<usize> {
    let raw = std::fs::read_to_string(path).ok()?;
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed == "max" {
        return None;
    }
    trimmed.parse::<u64>().ok().and_then(|v| usize::try_from(v).ok())
}

#[cfg(target_os = "linux")]
fn read_proc_meminfo_kb(key: &str) -> Option<usize> {
    let raw = std::fs::read_to_string("/proc/meminfo").ok()?;
    for line in raw.lines() {
        if let Some(rest) = line.strip_prefix(key) {
            return rest
                .split_whitespace()
                .next()
                .and_then(|v| v.parse::<usize>().ok());
        }
    }
    None
}

#[cfg(unix)]
mod unix_slab {
    use super::SLAB_PAGE_SIZE;

    const SLOTS_PER_SEGMENT: usize = 4096; // 16 MiB per mmap segment
    const SEGMENT_BYTES: usize = SLOTS_PER_SEGMENT * SLAB_PAGE_SIZE;
    const SLOT_MASK: u32 = (SLOTS_PER_SEGMENT as u32) - 1;
    const SEGMENT_SHIFT: u32 = 12;

    struct SlabSegment {
        ptr: *mut u8,
        live_count: usize,
        next_fresh: u16,
        free_slots: Vec<u16>,
        /// Tracks slots already handed back to the OS via `madvise` so repeated reclaim passes
        /// do not re-advise or double-count the same pages.
        advised: Vec<u8>, // 1 byte per slot (4 KiB per 16 MiB segment = 0.025% overhead)
    }

    impl std::fmt::Debug for SlabSegment {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("SlabSegment")
                .field("live_count", &self.live_count)
                .field("next_fresh", &self.next_fresh)
                .field("free_slots", &self.free_slots.len())
                .finish()
        }
    }

    impl SlabSegment {
        fn new() -> Option<Self> {
            // SAFETY: Anonymous private mapping with valid length and protection flags.
            let ptr = unsafe {
                libc::mmap(
                    std::ptr::null_mut(),
                    SEGMENT_BYTES,
                    libc::PROT_READ | libc::PROT_WRITE,
                    libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
                    -1,
                    0,
                )
            };
            if ptr == libc::MAP_FAILED || ptr.is_null() {
                return None;
            }
            Some(Self {
                ptr: ptr.cast::<u8>(),
                live_count: 0,
                next_fresh: 0,
                free_slots: Vec::new(),
                advised: vec![0u8; SLOTS_PER_SEGMENT],
            })
        }

        #[inline]
        fn slot_ptr(&self, idx: usize) -> *mut u8 {
            debug_assert!(idx < SLOTS_PER_SEGMENT);
            // SAFETY: `idx < SLOTS_PER_SEGMENT` keeps offset strictly inside `SEGMENT_BYTES`.
            unsafe { self.ptr.add(idx * SLAB_PAGE_SIZE) }
        }

        #[inline]
        fn slice(&self, idx: usize) -> &[u8] {
            assert!(idx < SLOTS_PER_SEGMENT, "slab slot out of bounds");
            // SAFETY: Mapping is valid for `SEGMENT_BYTES` and caller holds shared/exclusive lock.
            unsafe { std::slice::from_raw_parts(self.slot_ptr(idx), SLAB_PAGE_SIZE) }
        }

        #[inline]
        fn write_slot(&mut self, idx: usize, data: &[u8]) {
            assert!(idx < SLOTS_PER_SEGMENT, "slab slot out of bounds");
            assert_eq!(data.len(), SLAB_PAGE_SIZE);
            // SAFETY: Caller holds exclusive lock; destination is 4096 bytes within `SEGMENT_BYTES`.
            unsafe {
                std::ptr::copy_nonoverlapping(data.as_ptr(), self.slot_ptr(idx), SLAB_PAGE_SIZE);
            }
            self.advised[idx] = 0;
        }

        fn alloc_slot(&mut self, data: &[u8]) -> Option<u16> {
            let idx = if let Some(slot) = self.free_slots.pop() {
                slot as usize
            } else if (self.next_fresh as usize) < SLOTS_PER_SEGMENT {
                let slot = self.next_fresh as usize;
                self.next_fresh += 1;
                slot
            } else {
                return None;
            };
            self.write_slot(idx, data);
            self.live_count += 1;
            Some(idx as u16)
        }

        fn free_slot(&mut self, idx: u16) {
            debug_assert!(self.live_count > 0);
            self.live_count = self.live_count.saturating_sub(1);
            self.free_slots.push(idx);
        }

        fn reclaim_unused(&mut self) -> usize {
            if self.live_count == 0 {
                let touched = self.next_fresh as usize;
                if touched == 0 {
                    return 0;
                }
                let unadvised_pages = self.advised[..touched]
                    .iter()
                    .filter(|&&b| b == 0)
                    .count();
                if unadvised_pages > 0 {
                    advise_os_release(self.ptr, touched * SLAB_PAGE_SIZE);
                }
                self.advised[..touched].fill(0);
                self.next_fresh = 0;
                self.free_slots.clear();
                return unadvised_pages * SLAB_PAGE_SIZE;
            }
            if self.free_slots.is_empty() {
                return 0;
            }
            self.free_slots.sort_unstable();
            let mut reclaimed_pages = 0usize;
            let mut run_start: Option<usize> = None;
            let mut run_len = 0usize;
            for &slot in &self.free_slots {
                let idx = slot as usize;
                if self.advised[idx] != 0 {
                    continue;
                }
                self.advised[idx] = 1;
                reclaimed_pages += 1;
                match run_start {
                    Some(start) if start + run_len == idx => {
                        run_len += 1;
                    }
                    Some(start) => {
                        advise_os_release(self.slot_ptr(start), run_len * SLAB_PAGE_SIZE);
                        run_start = Some(idx);
                        run_len = 1;
                    }
                    None => {
                        run_start = Some(idx);
                        run_len = 1;
                    }
                }
            }
            if let Some(start) = run_start {
                advise_os_release(self.slot_ptr(start), run_len * SLAB_PAGE_SIZE);
            }
            reclaimed_pages * SLAB_PAGE_SIZE
        }
    }

    impl Drop for SlabSegment {
        fn drop(&mut self) {
            // SAFETY: `self.ptr` came from `libc::mmap` with `SEGMENT_BYTES`.
            unsafe {
                let _ = libc::munmap(self.ptr.cast(), SEGMENT_BYTES);
            }
        }
    }

    fn advise_os_release(ptr: *mut u8, len: usize) {
        if len == 0 {
            return;
        }
        #[cfg(any(target_os = "linux", target_os = "android", target_os = "freebsd"))]
        let advice = libc::MADV_DONTNEED;
        #[cfg(not(any(target_os = "linux", target_os = "android", target_os = "freebsd")))]
        let advice = libc::MADV_FREE;
        // SAFETY: `ptr..ptr+len` is page-aligned inside our live anonymous `MAP_PRIVATE` segment.
        unsafe {
            let _ = libc::madvise(ptr.cast(), len, advice);
        }
    }

    /// Chunked 16 MiB anonymous `mmap` arena for 4 KiB SQLite pages.
    #[derive(Debug, Default)]
    pub struct PageSlab {
        segments: Vec<SlabSegment>,
    }

    // SAFETY: `PageSlab` owns its anonymous `mmap` segments exclusively and has no interior
    // mutability; all concurrent access is mediated by `SharedRamCache`'s `RwLock`.
    unsafe impl Send for PageSlab {}
    unsafe impl Sync for PageSlab {}

    impl PageSlab {
        pub fn new() -> Self {
            Self {
                segments: Vec::new(),
            }
        }

        pub fn alloc_4k(&mut self, data: &[u8]) -> Option<u32> {
            if data.len() != SLAB_PAGE_SIZE {
                return None;
            }
            for (seg_idx, seg) in self.segments.iter_mut().enumerate() {
                if let Some(slot) = seg.alloc_slot(data) {
                    return Some(((seg_idx as u32) << SEGMENT_SHIFT) | (slot as u32));
                }
            }
            let seg_idx = self.segments.len();
            if seg_idx >= (1 << (32 - SEGMENT_SHIFT)) {
                return None;
            }
            let mut seg = SlabSegment::new()?;
            let slot = seg.alloc_slot(data)?;
            self.segments.push(seg);
            Some(((seg_idx as u32) << SEGMENT_SHIFT) | (slot as u32))
        }

        #[inline]
        pub fn slice(&self, handle: u32) -> &[u8] {
            let seg_idx = (handle >> SEGMENT_SHIFT) as usize;
            let slot = (handle & SLOT_MASK) as usize;
            self.segments[seg_idx].slice(slot)
        }

        #[inline]
        pub fn overwrite_4k(&mut self, handle: u32, data: &[u8]) {
            let seg_idx = (handle >> SEGMENT_SHIFT) as usize;
            let slot = (handle & SLOT_MASK) as usize;
            self.segments[seg_idx].write_slot(slot, data);
        }

        #[inline]
        pub fn free_4k(&mut self, handle: u32) {
            let seg_idx = (handle >> SEGMENT_SHIFT) as usize;
            let slot = (handle & SLOT_MASK) as u16;
            self.segments[seg_idx].free_slot(slot);
        }

        /// Return unused pages in all segments back to the OS kernel (`MADV_DONTNEED` / `MADV_FREE`)
        /// and `munmap` trailing completely empty segments. Returns bytes reclaimed.
        pub fn reclaim_unused(&mut self) -> usize {
            let mut reclaimed = 0usize;
            for seg in &mut self.segments {
                reclaimed = reclaimed.saturating_add(seg.reclaim_unused());
            }
            while self.segments.len() > 1
                && self
                    .segments
                    .last()
                    .is_some_and(|s| s.live_count == 0 && s.next_fresh == 0)
            {
                self.segments.pop();
            }
            reclaimed
        }

        #[cfg(test)]
        pub fn segment_count(&self) -> usize {
            self.segments.len()
        }
    }
}

#[cfg(not(unix))]
mod non_unix_slab {
    #[derive(Debug, Default)]
    pub struct PageSlab;

    impl PageSlab {
        pub fn new() -> Self {
            Self
        }
        pub fn alloc_4k(&mut self, _data: &[u8]) -> Option<u32> {
            None
        }
        pub fn slice(&self, _handle: u32) -> &[u8] {
            unreachable!("non-unix fallback never allocates slab handles")
        }
        pub fn overwrite_4k(&mut self, _handle: u32, _data: &[u8]) {
            unreachable!("non-unix fallback never allocates slab handles")
        }
        pub fn free_4k(&mut self, _handle: u32) {}
        pub fn reclaim_unused(&mut self) -> usize {
            0
        }
    }
}

#[cfg(unix)]
pub use unix_slab::PageSlab;
#[cfg(not(unix))]
pub use non_unix_slab::PageSlab;
