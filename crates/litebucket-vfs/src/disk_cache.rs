use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::{BufReader, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock, Weak};
use std::time::{Duration, SystemTime};

use crc::{CRC_32_ISCSI, Crc};
use parking_lot::Mutex;
use sha2::{Digest, Sha256};
use tracing::warn;

use crate::crypto::{AES_GCM_OVERHEAD, EncryptionKey};

#[cfg(unix)]
use std::os::unix::fs::{FileExt, MetadataExt, OpenOptionsExt, PermissionsExt};

const CRC32: Crc<u32> = Crc::<u32>::new(&CRC_32_ISCSI);

/// Per-slot self-verifying header stored right before each cached page in `.bin`:
/// `key_hash[16] || start_offset[8] || crc32[4]` = 28 bytes.
/// Guarantees that even after an ungraceful `SIGKILL` mid-ring-wrap (when the index is stale
/// relative to `.bin`), `get()` NEVER returns another page's bytes or torn writes — it detects
/// the mismatch, drops the stale index entry, and falls back to S3.
/// When an [`EncryptionKey`] is configured, every slot payload is additionally AES-256-GCM
/// encrypted and authenticated with `key_hash || start_offset` as AAD so plaintext SQLite pages
/// never touch local disk and CRC32 tampering cannot forge pages.
const SLOT_HEADER_LEN: usize = 28;

/// A persistent ring's index file (`l2-persist-*.idx`): a header, then one record per slot, in
/// slot order: `page_tag[8] || sequence[8]`, big endian. The sequence counts inserts from 1, so it
/// also says where the ring continues; 0 is an empty slot. Records are written in place, for the
/// slots that changed.
///
/// Nothing here is synced, and nothing orders this file against the ring. It is only a list of
/// where to look. `get()` believes the slot itself, so a record that is stale, torn, lost or made
/// up costs one miss, and a slot that never reached the disk fails its own checksum.
const INDEX_RECORD_LEN: usize = 16;
const INDEX_HEADER_LEN: usize = 64;
const INDEX_MAGIC: &[u8; 8] = b"LBRING\0\x04";
/// Write the index after this many inserts: what a killed process can forget.
const INDEX_EVERY: u64 = 128;

/// Minimum free disk headroom preserved on the target filesystem before allocating a shared L2
/// disk cache ring (64 MiB). Protects ephemeral cloud containers (such as Laravel Cloud `flex-1gb`)
/// from disk exhaustion even when an application requests a large `.disk_cache_mb(...)`.
pub const MIN_FREE_DISK_HEADROOM_BYTES: u64 = 64 * 1024 * 1024;

#[cfg(unix)]
pub(crate) fn available_disk_bytes(dir: &Path) -> Option<u64> {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;
    let c_path = CString::new(dir.as_os_str().as_bytes()).ok()?;
    let mut stat: libc::statvfs = unsafe { std::mem::zeroed() };
    let rc = unsafe { libc::statvfs(c_path.as_ptr(), &mut stat) };
    if rc != 0 {
        return None;
    }
    let frsize = if stat.f_frsize > 0 {
        stat.f_frsize as u64
    } else {
        stat.f_bsize as u64
    };
    Some((stat.f_bavail as u64).saturating_mul(frsize))
}

#[cfg(not(unix))]
pub(crate) fn available_disk_bytes(_dir: &Path) -> Option<u64> {
    None
}

pub(crate) fn clamp_l2_bytes_for_available_space(
    requested: usize,
    page_size: usize,
    avail_bytes: u64,
    existing_file_bytes: u64,
    persistent: bool,
) -> usize {
    if requested == 0 {
        return 0;
    }
    let effective_avail = if persistent {
        avail_bytes.saturating_add(existing_file_bytes)
    } else {
        avail_bytes
    };
    let spare = effective_avail.saturating_sub(MIN_FREE_DISK_HEADROOM_BYTES);
    let safe_cap = if persistent { spare } else { spare / 2 };
    let min_useful = (page_size.max(512) as u64).saturating_mul(4);
    if safe_cap < min_useful {
        return 0;
    }
    let clamped = (requested as u64).min(safe_cap);
    usize::try_from(clamped).unwrap_or(usize::MAX)
}

fn hash_key_16(ltx_key: &str) -> [u8; 16] {
    let digest = Sha256::digest(ltx_key.as_bytes());
    let mut out = [0u8; 16];
    out.copy_from_slice(&digest[..16]);
    out
}

/// What the index knows a page by: its object and offset, folded to 64 bits (0 is an empty slot).
/// Two pages of one object never share a tag. Two pages of different objects could; the slot holds
/// the full 128-bit hash and the offset, so the second one is a miss.
fn page_tag(key_hash: &[u8; 16], start: u64) -> u64 {
    let (a, b) = key_hash.split_at(8);
    let (a, b) = (u64::from_be_bytes(a.try_into().unwrap()), u64::from_be_bytes(b.try_into().unwrap()));
    // Offsets in an object differ by whole pages, so spread them over all the bits: a ring's size is
    // often a power of two, and [`SlotMap`] takes the tag modulo that. Every step is one to one.
    let mut tag = a ^ start.wrapping_mul(b | 1);
    tag = (tag ^ (tag >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    tag = (tag ^ (tag >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    (tag ^ (tag >> 31)).max(1)
}

/// Which slot holds which page: a hash table whose chains run through the slots. 16 bytes per slot,
/// allocated once. A full ring removes an entry for every one it adds, and a `HashMap` answers that
/// by growing to twice the size and rehashing, with the ring locked.
#[derive(Default)]
struct SlotMap {
    /// Each slot's [`page_tag`], 0 when it is empty.
    tags: Vec<u64>,
    /// `tag % slots` -> the first slot of that chain, plus one. 0 ends a chain.
    heads: Vec<u32>,
    next: Vec<u32>,
    len: usize,
}

impl SlotMap {
    fn new(slots: usize) -> Self {
        Self { tags: vec![0; slots], heads: vec![0; slots], next: vec![0; slots], len: 0 }
    }

    fn chain(&self, tag: u64) -> usize {
        (tag % self.heads.len() as u64) as usize
    }

    fn find(&self, tag: u64) -> Option<usize> {
        if self.len == 0 {
            return None;
        }
        let mut at = self.heads[self.chain(tag)];
        while at != 0 {
            let slot = at as usize - 1;
            if self.tags[slot] == tag {
                return Some(slot);
            }
            at = self.next[slot];
        }
        None
    }

    /// Put `tag`, which must not be in the map, into `slot`, which must be empty.
    fn set(&mut self, slot: usize, tag: u64) {
        debug_assert!(self.tags[slot] == 0 && self.find(tag).is_none());
        let chain = self.chain(tag);
        self.tags[slot] = tag;
        self.next[slot] = std::mem::replace(&mut self.heads[chain], slot as u32 + 1);
        self.len += 1;
    }

    /// Empty `slot`. False if it already was.
    fn clear(&mut self, slot: usize) -> bool {
        let tag = std::mem::take(&mut self.tags[slot]);
        if tag == 0 {
            return false;
        }
        let (chain, this) = (self.chain(tag), slot as u32 + 1);
        if self.heads[chain] == this {
            self.heads[chain] = self.next[slot];
        } else {
            let mut before = self.heads[chain] as usize - 1;
            while self.next[before] != this {
                before = self.next[before] as usize - 1;
            }
            self.next[before] = self.next[slot];
        }
        self.len -= 1;
        true
    }
}

/// The index file's header. An index written for any other ring geometry is not this one's.
fn index_header(page_size: usize, max_slots: usize, encrypted: bool) -> [u8; INDEX_HEADER_LEN] {
    let mut h = [0u8; INDEX_HEADER_LEN];
    h[..8].copy_from_slice(INDEX_MAGIC);
    h[8..16].copy_from_slice(&(page_size as u64).to_be_bytes());
    h[16..24].copy_from_slice(&(max_slots as u64).to_be_bytes());
    h[24] = u8::from(encrypted);
    h
}

/// Read the records of the first `live_slots` slots (the ring file may be shorter than its index).
/// Returns each slot's tag and how many pages were ever inserted. `None`: not this ring's index.
fn read_index(
    file: &File,
    header: &[u8; INDEX_HEADER_LEN],
    max_slots: usize,
    live_slots: usize,
) -> Option<(Vec<u64>, u64)> {
    let mut r = BufReader::with_capacity(1 << 20, file);
    let mut found = [0u8; INDEX_HEADER_LEN];
    r.seek(SeekFrom::Start(0)).ok()?;
    r.read_exact(&mut found).ok()?;
    if found != *header {
        return None;
    }
    let mut slot_tags = vec![0u64; max_slots];
    let mut inserted = 0u64;
    let mut record = [0u8; INDEX_RECORD_LEN];
    for (slot, slot_tag) in slot_tags.iter_mut().enumerate().take(live_slots) {
        if r.read_exact(&mut record).is_err() {
            break;
        }
        let tag = u64::from_be_bytes(record[..8].try_into().unwrap());
        let seq = u64::from_be_bytes(record[8..].try_into().unwrap());
        // A record's sequence belongs to its slot. (The upper bound keeps the counter from wrapping.)
        if tag != 0 && seq != 0 && seq < 1 << 62 && (seq - 1) % max_slots as u64 == slot as u64 {
            *slot_tag = tag;
            inserted = inserted.max(seq);
        }
    }
    Some((slot_tags, inserted))
}

fn slot_crc32(key_hash: &[u8; 16], start: u64, payload: &[u8]) -> u32 {
    let mut d = CRC32.digest();
    d.update(key_hash);
    d.update(&start.to_be_bytes());
    d.update(payload);
    d.finalize()
}

fn slot_aad(key_hash: &[u8; 16], start: u64) -> [u8; 24] {
    let mut aad = [0u8; 24];
    aad[0..16].copy_from_slice(key_hash);
    aad[16..24].copy_from_slice(&start.to_be_bytes());
    aad
}

/// Per-user default L2 cache directory (`/tmp/litebucket-cache-<euid>` on Unix) so multiple local
/// users on a shared host never collide on `ensure_private_dir` ownership checks.
pub fn default_disk_cache_dir() -> PathBuf {
    #[cfg(unix)]
    {
        let euid = unsafe { libc::geteuid() };
        std::env::temp_dir().join(format!("litebucket-cache-{euid}"))
    }
    #[cfg(not(unix))]
    {
        std::env::temp_dir().join("litebucket-cache")
    }
}

pub(crate) fn ensure_private_dir(dir: &Path) -> std::io::Result<()> {
    if !dir.exists() {
        std::fs::create_dir_all(dir)?;
        #[cfg(unix)]
        {
            std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))?;
        }
    }
    let meta = std::fs::symlink_metadata(dir)?;
    if meta.file_type().is_symlink() || !meta.is_dir() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "L2 cache directory must be a real directory (symlinks are forbidden)",
        ));
    }
    #[cfg(unix)]
    {
        let euid = unsafe { libc::geteuid() };
        if meta.uid() != euid {
            return Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "L2 cache directory is not owned by the current user",
            ));
        }
        if (meta.mode() & 0o077) != 0 {
            std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))?;
            let recheck = std::fs::symlink_metadata(dir)?;
            if (recheck.mode() & 0o077) != 0 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "L2 cache directory permissions could not be restricted to 0700",
                ));
            }
        }
    }
    Ok(())
}

pub(crate) fn open_private_file(
    path: &Path,
    truncate: bool,
    create_new: bool,
) -> std::io::Result<File> {
    let mut opts = OpenOptions::new();
    if create_new {
        opts.create_new(true).read(true).write(true);
    } else {
        opts.create(true).read(true).write(true);
        if truncate {
            opts.truncate(true);
        }
    }
    #[cfg(unix)]
    {
        opts.mode(0o600).custom_flags(libc::O_NOFOLLOW);
    }
    let file = opts.open(path)?;
    #[cfg(unix)]
    {
        let meta = file.metadata()?;
        let euid = unsafe { libc::geteuid() };
        if !meta.is_file() || meta.uid() != euid || (meta.mode() & 0o077) != 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "L2 cache file failed ownership/permission verification (must be 0600 owned by current user)",
            ));
        }
    }
    Ok(file)
}

/// Sweep orphaned ephemeral `l2-*.bin`, transaction spill (`litebucket-txn-*.spill`), and stale
/// `l2-persist-*.idx.json.tmp.*` files left behind in `dir` by crashed / `SIGKILL`'d processes
/// whose advisory `flock` is no longer held.
///
/// - Never touches active `l2-persist-*.bin` / `.idx` files, symlinks, non-regular files, or
///   files owned by another user.
/// - Never disturbs live sibling processes (which hold an exclusive `flock` on their `l2-*.bin`
///   and `litebucket-txn-*.spill` files).
/// - Skips brand-new 0-byte files modified `< 2s` ago to avoid racing a sibling mid-creation.
///
/// Returns the number of orphaned files removed.
pub fn sweep_orphaned_caches(dir: &Path) -> usize {
    if !dir.exists() {
        return 0;
    }
    if ensure_private_dir(dir).is_err() {
        return 0;
    }
    let Ok(entries) = std::fs::read_dir(dir) else {
        return 0;
    };
    let mut removed = 0usize;
    let now = SystemTime::now();
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        let is_ephemeral_l2 = name_str.starts_with("l2-")
            && !name_str.starts_with("l2-persist-")
            && name_str.ends_with(".bin");
        let is_txn_spill =
            name_str.starts_with("litebucket-txn-") && name_str.ends_with(".spill");
        let is_stale_idx_tmp =
            name_str.starts_with("l2-persist-") && name_str.contains(".idx.json.tmp.");
        if !is_ephemeral_l2 && !is_txn_spill && !is_stale_idx_tmp {
            continue;
        }
        let path = entry.path();
        let Ok(meta) = std::fs::symlink_metadata(&path) else {
            continue;
        };
        if meta.file_type().is_symlink() || !meta.is_file() {
            continue;
        }
        #[cfg(unix)]
        {
            let euid = unsafe { libc::geteuid() };
            if meta.uid() != euid {
                continue;
            }
        }
        if is_stale_idx_tmp {
            // Only remove stale index tmp files older than 60s so we never race an active atomic rename.
            if let Ok(modified) = meta.modified()
                && now.duration_since(modified).unwrap_or(Duration::ZERO) >= Duration::from_secs(60)
                && std::fs::remove_file(&path).is_ok()
            {
                removed += 1;
            }
            continue;
        }
        // Protect a brand-new 0-byte file that a sibling process just created microseconds ago
        // before calling `try_lock()`.
        if meta.len() == 0
            && let Ok(modified) = meta.modified()
            && now.duration_since(modified).unwrap_or(Duration::ZERO) < Duration::from_secs(2)
        {
            continue;
        }

        let mut opts = OpenOptions::new();
        opts.read(true).write(true);
        #[cfg(unix)]
        {
            opts.custom_flags(libc::O_NOFOLLOW);
        }
        let Ok(file) = opts.open(&path) else {
            continue;
        };
        // Non-blocking exclusive flock: fails immediately if a live process holds the file!
        if file.try_lock().is_ok() {
            if std::fs::remove_file(&path).is_ok() {
                removed += 1;
            }
            drop(file);
        }
    }
    removed
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct SharedCacheKey {
    dir: PathBuf,
    page_size: usize,
    encrypted: bool,
    persistent: bool,
}

type SharedCacheRegistry = Mutex<HashMap<SharedCacheKey, Weak<Mutex<DiskPageCache>>>>;

fn shared_disk_caches() -> &'static SharedCacheRegistry {
    static REG: OnceLock<SharedCacheRegistry> = OnceLock::new();
    REG.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Bounded, content-addressed, self-verifying L2 SSD page cache backed by a single flat file
/// on either an ephemeral container temp dir (`/tmp/litebucket-cache`, auto-removed on drop)
/// or a persistent volume (`LITEBUCKET_DISK_CACHE_PERSISTENT=1`, survives Kamal/VPS restarts
/// with a warm NVMe cache and zero cold S3 Range GETs!).
///
/// Keyed by immutable `(ltx_object_key, byte_start_offset)` with an inline per-slot
/// `(key_hash, start_offset, crc32)` header so stale/corrupt reads after `SIGKILL` or ring wrap
/// are impossible. Holds an exclusive advisory `flock` on BOTH ephemeral and persistent cache
/// files so orphaned files from `SIGKILL`'d processes can be swept safely without disturbing live
/// sibling processes.
pub struct DiskPageCache {
    path: PathBuf,
    /// Persistent rings only. `None` as well when it could not be opened: the ring then works, and
    /// starts cold next time.
    index_file: Option<File>,
    persistent: bool,
    encrypted: bool,
    file: File,
    page_size: usize,
    max_slots: usize,
    /// Pages ever inserted. The next one goes into slot `inserted % max_slots`.
    inserted: u64,
    /// `inserted` when the index file was last written.
    indexed: u64,
    encryption_key: Option<EncryptionKey>,
    slots: SlotMap,
    direct: bool,
    pub hits: u64,
    pub misses: u64,
    pub evictions: u64,
}

impl DiskPageCache {
    /// A direct-mapped ring lets separate processes share immutable base pages without
    /// a mutable side index or a process-wide writer lease. Races, collisions and torn
    /// slots are cache misses (same object hash, offset, CRC and optional AEAD as L2).
    pub(crate) fn for_overlays(
        dir: &Path,
        encrypted: bool,
        max_bytes: usize,
    ) -> std::io::Result<Self> {
        ensure_private_dir(dir)?;
        let page_size = 4096;
        let path = dir.join(format!("overlay-l2-v1-{}.bin", u8::from(encrypted)));
        let file = open_private_file(&path, false, false)?;
        let max_slots = (max_bytes / (page_size + SLOT_HEADER_LEN + AES_GCM_OVERHEAD)).max(1);
        Ok(Self {
            path,
            index_file: None,
            persistent: true,
            encrypted,
            file,
            page_size,
            max_slots,
            inserted: 0,
            indexed: 0,
            encryption_key: None,
            slots: SlotMap::default(),
            direct: true,
            hits: 0,
            misses: 0,
            evictions: 0,
        })
    }

    fn direct_slot(&self, hash: &[u8; 16], start: u64) -> usize {
        let n = u64::from_be_bytes(hash[..8].try_into().unwrap());
        (n.wrapping_add(start / self.page_size as u64) % self.max_slots as u64) as usize
    }

    fn slot_payload_len(&self) -> usize {
        if self.encrypted {
            self.page_size + AES_GCM_OVERHEAD
        } else {
            self.page_size
        }
    }

    fn slot_stride(&self) -> usize {
        SLOT_HEADER_LEN + self.slot_payload_len()
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Open (or reuse) a **process-wide shared** L2 `DiskPageCache` bounded strictly by `max_bytes`
    /// across ALL databases opened in this process (e.g., 5 app DBs or 500 tenant DBs share ONE
    /// single bounded ring file on disk instead of multiplying `max_bytes × N`).
    ///
    /// When `encrypted == true`, each caller supplies its own per-DB or per-tenant HKDF
    /// [`EncryptionKey`] on [`Self::get_with_key`] / [`Self::insert_batch_with_key`] so all
    /// tenants share one bounded ring file while keeping cryptographic tenant isolation intact.
    pub fn open_shared(
        dir: &Path,
        page_size: usize,
        max_bytes: usize,
        persistent: bool,
        encrypted: bool,
    ) -> std::io::Result<Arc<Mutex<Self>>> {
        ensure_private_dir(dir)?;
        let canon_dir = std::fs::canonicalize(dir).unwrap_or_else(|_| dir.to_path_buf());
        let key = SharedCacheKey {
            dir: canon_dir,
            page_size,
            encrypted,
            persistent,
        };
        let mut reg = shared_disk_caches().lock();
        reg.retain(|_, w| w.strong_count() > 0);
        if let Some(existing) = reg.get(&key).and_then(|w| w.upgrade()) {
            return Ok(existing);
        }
        // Reclaim dead orphans BEFORE checking filesystem headroom so stale files from crashed
        // processes do not falsely starve this process.
        let _ = sweep_orphaned_caches(dir);
        let shared_name = format!("shared-p{page_size}-e{}", u8::from(encrypted));
        let existing_persist_bytes = if persistent {
            let name_hash = hex::encode(&Sha256::digest(shared_name.as_bytes())[..16]);
            std::fs::metadata(dir.join(format!("l2-persist-{name_hash}.bin")))
                .map(|m| m.len())
                .unwrap_or(0)
        } else {
            0
        };
        let effective_max_bytes = if let Some(avail) = available_disk_bytes(dir) {
            let clamped = clamp_l2_bytes_for_available_space(
                max_bytes,
                page_size,
                avail,
                existing_persist_bytes,
                persistent,
            );
            if clamped == 0 {
                warn!(
                    dir = %dir.display(),
                    requested_bytes = max_bytes,
                    available_bytes = avail,
                    "skipping L2 disk cache: filesystem free space is below 64 MiB safety headroom (running L1 RAM + S3 only)"
                );
                return Err(std::io::Error::new(
                    std::io::ErrorKind::StorageFull,
                    "insufficient free disk headroom for L2 cache",
                ));
            }
            if clamped < max_bytes {
                warn!(
                    dir = %dir.display(),
                    requested_bytes = max_bytes,
                    clamped_bytes = clamped,
                    available_bytes = avail,
                    "clamped L2 disk cache budget to preserve filesystem free headroom"
                );
            }
            clamped
        } else {
            max_bytes
        };
        let cache = if persistent {
            Self::open_persistent_inner(
                dir,
                &shared_name,
                page_size,
                effective_max_bytes,
                None,
                encrypted,
                true,
            )?
        } else {
            Self::open_ephemeral_inner(dir, page_size, effective_max_bytes, None, encrypted)?
        };
        let arc = Arc::new(Mutex::new(cache));
        reg.insert(key, Arc::downgrade(&arc));
        Ok(arc)
    }

    /// Open an ephemeral L2 cache (auto-removed on Drop; ideal for zero-disk cloud pods).
    pub fn open(dir: &Path, page_size: usize, max_bytes: usize) -> std::io::Result<Self> {
        Self::open_with_key(dir, page_size, max_bytes, None)
    }

    /// Open an ephemeral L2 cache, optionally AES-256-GCM encrypting every slot on disk.
    pub fn open_with_key(
        dir: &Path,
        page_size: usize,
        max_bytes: usize,
        encryption_key: Option<EncryptionKey>,
    ) -> std::io::Result<Self> {
        let encrypted = encryption_key.is_some();
        Self::open_ephemeral_inner(dir, page_size, max_bytes, encryption_key, encrypted)
    }

    fn open_ephemeral_inner(
        dir: &Path,
        page_size: usize,
        max_bytes: usize,
        encryption_key: Option<EncryptionKey>,
        encrypted: bool,
    ) -> std::io::Result<Self> {
        ensure_private_dir(dir)?;
        let _ = sweep_orphaned_caches(dir);
        let max_slots = (max_bytes / page_size.max(512)).clamp(1, u32::MAX as usize - 1);
        let path = dir.join(format!("l2-{}.bin", uuid::Uuid::new_v4()));
        let file = open_private_file(&path, true, true)?;
        // Hold an exclusive advisory flock for this file's lifetime so sibling processes know it
        // is live (and if we are SIGKILL'd, the kernel drops the flock so next startup sweeps it).
        let _ = file.try_lock();
        Ok(Self {
            path,
            index_file: None,
            persistent: false,
            encrypted,
            file,
            page_size,
            max_slots,
            inserted: 0,
            indexed: 0,
            encryption_key,
            slots: SlotMap::new(max_slots),
            direct: false,
            hits: 0,
            misses: 0,
            evictions: 0,
        })
    }

    /// Open a **persistent** L2 NVMe cache keyed by `cache_name` (hashed with SHA-256 so distinct
    /// prefixes like `a/b` and `a_b` never collide) on a mounted volume (Kamal / VPS).
    /// Acquires an exclusive non-blocking file lock; if another process holds the lock, falls
    /// back safely to an ephemeral cache so two processes can never corrupt each other's ring.
    pub fn open_persistent(
        dir: &Path,
        cache_name: &str,
        page_size: usize,
        max_bytes: usize,
    ) -> std::io::Result<Self> {
        Self::open_persistent_with_key(dir, cache_name, page_size, max_bytes, None)
    }

    /// Open a **persistent** L2 NVMe cache, optionally AES-256-GCM encrypting every slot on disk.
    pub fn open_persistent_with_key(
        dir: &Path,
        cache_name: &str,
        page_size: usize,
        max_bytes: usize,
        encryption_key: Option<EncryptionKey>,
    ) -> std::io::Result<Self> {
        let encrypted = encryption_key.is_some();
        Self::open_persistent_inner(
            dir,
            cache_name,
            page_size,
            max_bytes,
            encryption_key,
            encrypted,
            false,
        )
    }

    fn open_persistent_inner(
        dir: &Path,
        cache_name: &str,
        page_size: usize,
        max_bytes: usize,
        encryption_key: Option<EncryptionKey>,
        encrypted: bool,
        enforce_ephemeral_clamp: bool,
    ) -> std::io::Result<Self> {
        ensure_private_dir(dir)?;
        let _ = sweep_orphaned_caches(dir);
        let max_slots = (max_bytes / page_size.max(512)).clamp(1, u32::MAX as usize - 1);
        let name_hash = hex::encode(&Sha256::digest(cache_name.as_bytes())[..16]);
        let path = dir.join(format!("l2-persist-{name_hash}.bin"));
        let index_path = dir.join(format!("l2-persist-{name_hash}.idx"));

        let file = open_private_file(&path, false, false)?;
        if file.try_lock().is_err() {
            // Another process already owns this persistent cache — fall back to a private
            // ephemeral cache, re-clamping strictly against ACTUAL free space (never crediting
            // the sibling process's existing persistent file!).
            let fallback_max = if enforce_ephemeral_clamp
                && let Some(avail) = available_disk_bytes(dir)
            {
                let clamped =
                    clamp_l2_bytes_for_available_space(max_bytes, page_size, avail, 0, false);
                if clamped == 0 {
                    warn!(
                        dir = %dir.display(),
                        available_bytes = avail,
                        "persistent L2 lock held by sibling and free disk headroom < 64 MiB; skipping ephemeral fallback (running L1 RAM + S3 only)"
                    );
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::StorageFull,
                        "insufficient free disk headroom for ephemeral L2 fallback",
                    ));
                }
                clamped
            } else {
                max_bytes
            };
            return Self::open_ephemeral_inner(
                dir,
                page_size,
                fallback_max,
                encryption_key,
                encrypted,
            );
        }

        let file_len = file.metadata().map(|m| m.len()).unwrap_or(0);
        let payload_len = if encrypted {
            page_size + AES_GCM_OVERHEAD
        } else {
            page_size
        };
        let stride = (SLOT_HEADER_LEN + payload_len) as u64;

        // Releases up to 0.8.0 kept a JSON index. Start cold once instead of reading it; an old
        // release that opens this ring later finds no index either, and does the same.
        let _ = std::fs::remove_file(dir.join(format!("l2-persist-{name_hash}.idx.json")));
        let header = index_header(page_size, max_slots, encrypted);
        let live_slots = usize::try_from(file_len / stride).unwrap_or(usize::MAX);
        let mut index_file = open_private_file(&index_path, false, false).ok();
        let (tags, inserted) = index_file
            .as_ref()
            .and_then(|f| read_index(f, &header, max_slots, live_slots))
            .unwrap_or_else(|| {
                // New, damaged, or another geometry's: empty it first, so that no crash can leave
                // old records under the new header.
                if let Some(f) = &mut index_file {
                    let _ = f.set_len(0).and_then(|()| f.rewind()).and_then(|()| f.write_all(&header));
                }
                (vec![0; max_slots], 0)
            });
        // Oldest slot first. A page can be on record twice (it was found damaged and fetched
        // again); the newer slot wins.
        let mut slots = SlotMap { tags, ..SlotMap::new(max_slots) };
        let oldest = (inserted % max_slots as u64) as usize;
        for slot in (oldest..max_slots).chain(0..oldest) {
            let tag = std::mem::take(&mut slots.tags[slot]);
            if tag != 0 {
                if let Some(older) = slots.find(tag) {
                    slots.clear(older);
                }
                slots.set(slot, tag);
            }
        }

        // If the persisted index was rejected (e.g. `disk_cache_mb` was reduced) and the existing
        // file exceeds our new ring capacity, truncate it so local disk space is reclaimed.
        if slots.len == 0 && file_len > (max_slots as u64).saturating_mul(stride) {
            let _ = file.set_len(0);
        }

        Ok(Self {
            path,
            index_file,
            persistent: true,
            encrypted,
            file,
            page_size,
            max_slots,
            inserted,
            indexed: inserted,
            encryption_key,
            slots,
            direct: false,
            hits: 0,
            misses: 0,
            evictions: 0,
        })
    }

    pub fn is_persistent(&self) -> bool {
        self.persistent
    }

    /// Write the index records of the slots filled since the last call: 2 KB per 128 pages, in one
    /// write, or two when the ring wrapped. Best effort: a record that is lost is a page that has
    /// to be fetched again after a restart.
    pub fn persist_index(&mut self) {
        let Some(file) = &mut self.index_file else {
            return;
        };
        let max_slots = self.max_slots as u64;
        let mut seq = self.indexed.max(self.inserted.saturating_sub(max_slots));
        while seq < self.inserted {
            let slot = seq % max_slots;
            let run = (self.inserted - seq).min(max_slots - slot).min(65_536);
            let mut records = Vec::with_capacity(run as usize * INDEX_RECORD_LEN);
            for i in 0..run {
                let tag = self.slots.tags[(slot + i) as usize];
                records.extend_from_slice(&tag.to_be_bytes());
                records.extend_from_slice(&(seq + i + 1).to_be_bytes());
            }
            let offset = INDEX_HEADER_LEN as u64 + slot * INDEX_RECORD_LEN as u64;
            let _ = file.seek(SeekFrom::Start(offset)).and_then(|_| file.write_all(&records));
            seq += run;
        }
        self.indexed = self.inserted;
    }

    pub fn max_slots(&self) -> usize {
        self.max_slots
    }

    pub fn max_bytes(&self) -> usize {
        self.max_slots.saturating_mul(self.page_size)
    }

    pub fn len(&self) -> usize {
        self.slots.len
    }

    pub fn is_empty(&self) -> bool {
        self.slots.len == 0
    }

    pub fn contains(&self, ltx_key: &str, start: u64) -> bool {
        self.slots.find(page_tag(&hash_key_16(ltx_key), start)).is_some()
    }

    pub fn get(&mut self, ltx_key: &str, start: u64) -> Option<Vec<u8>> {
        self.get_with_key(ltx_key, start, None)
    }

    pub fn get_with_key(
        &mut self,
        ltx_key: &str,
        start: u64,
        key_override: Option<&EncryptionKey>,
    ) -> Option<Vec<u8>> {
        let expected_hash = hash_key_16(ltx_key);
        let slot = if self.direct {
            self.direct_slot(&expected_hash, start)
        } else if let Some(slot) = self.slots.find(page_tag(&expected_hash, start)) {
            slot
        } else {
            self.misses += 1;
            return None;
        };
        let stride = self.slot_stride();
        let mut raw = vec![0u8; stride];
        let offset = (slot as u64) * (stride as u64);
        #[cfg(unix)]
        let ok = self.file.read_exact_at(&mut raw, offset).is_ok();
        #[cfg(not(unix))]
        let ok = false;

        if !ok {
            self.forget(slot);
            self.misses += 1;
            return None;
        }

        let stored_hash = &raw[0..16];
        let stored_start = u64::from_be_bytes(raw[16..24].try_into().unwrap());
        let stored_crc = u32::from_be_bytes(raw[24..28].try_into().unwrap());
        let stored_payload = &raw[SLOT_HEADER_LEN..];

        if stored_hash != expected_hash
            || stored_start != start
            || stored_crc != slot_crc32(&expected_hash, start, stored_payload)
        {
            // Stale index entry (e.g. crash after ring wrap) or corrupted slot: evict & re-fetch from S3.
            self.forget(slot);
            self.misses += 1;
            return None;
        }

        let page = if self.encrypted {
            let Some(enc) = key_override.or(self.encryption_key.as_ref()) else {
                self.misses += 1;
                return None;
            };
            let aad = slot_aad(&expected_hash, start);
            match enc.decrypt_aead(&aad, stored_payload) {
                Ok(pt) if pt.len() == self.page_size => pt,
                _ => {
                    self.forget(slot);
                    self.misses += 1;
                    return None;
                }
            }
        } else {
            stored_payload.to_vec()
        };

        self.hits += 1;
        Some(page)
    }

    /// The slot does not hold what the index said.
    fn forget(&mut self, slot: usize) {
        if !self.direct {
            self.slots.clear(slot);
        }
    }

    pub fn insert(&mut self, ltx_key: &str, start: u64, page: &[u8]) {
        self.insert_batch_with_key(ltx_key, None, std::iter::once((start, page)));
    }

    pub fn insert_with_key(
        &mut self,
        ltx_key: &str,
        start: u64,
        page: &[u8],
        key_override: Option<&EncryptionKey>,
    ) {
        self.insert_batch_with_key(ltx_key, key_override, std::iter::once((start, page)));
    }

    /// Insert a batch of pages belonging to the SAME immutable `ltx_key` into L2 SSD cache:
    /// computes `SHA-256(ltx_key)` once, reuses one frame buffer, and writes the changed index
    /// records at most once, at the end of the batch.
    pub fn insert_batch<'a, I>(&mut self, ltx_key: &str, items: I)
    where
        I: IntoIterator<Item = (u64, &'a [u8])>,
    {
        self.insert_batch_with_key(ltx_key, None, items);
    }

    pub fn insert_batch_with_key<'a, I>(
        &mut self,
        ltx_key: &str,
        key_override: Option<&EncryptionKey>,
        items: I,
    ) where
        I: IntoIterator<Item = (u64, &'a [u8])>,
    {
        let mut iter = items.into_iter().peekable();
        if iter.peek().is_none() {
            return;
        }
        let enc_opt = if self.encrypted {
            let Some(enc) = key_override.or(self.encryption_key.as_ref()) else {
                return;
            };
            Some(enc)
        } else {
            None
        };
        let key_hash = hash_key_16(ltx_key);
        let stride = self.slot_stride();
        let mut frame = Vec::with_capacity(stride);

        for (start, page) in iter {
            if page.len() != self.page_size {
                continue;
            }
            let tag = page_tag(&key_hash, start);
            if self.slots.find(tag).is_some() {
                continue;
            }

            let encrypted_buf;
            let payload: &[u8] = if let Some(enc) = enc_opt {
                let aad = slot_aad(&key_hash, start);
                match enc.encrypt_aead(&aad, page) {
                    Ok(ct) => {
                        encrypted_buf = ct;
                        &encrypted_buf
                    }
                    Err(_) => continue,
                }
            } else {
                page
            };

            let slot = if self.direct {
                self.direct_slot(&key_hash, start)
            } else {
                let slot = (self.inserted % self.max_slots as u64) as usize;
                self.inserted += 1;
                self.evictions += u64::from(self.slots.clear(slot));
                slot
            };

            let crc = slot_crc32(&key_hash, start, payload);
            frame.clear();
            frame.extend_from_slice(&key_hash);
            frame.extend_from_slice(&start.to_be_bytes());
            frame.extend_from_slice(&crc.to_be_bytes());
            frame.extend_from_slice(payload);

            let offset = (slot as u64) * (stride as u64);
            #[cfg(unix)]
            if self.file.write_all_at(&frame, offset).is_ok() {
                if self.direct {
                    continue;
                }
                self.slots.set(slot, tag);
            }
        }

        if self.inserted - self.indexed >= INDEX_EVERY {
            self.persist_index();
        }
    }
}

impl Drop for DiskPageCache {
    fn drop(&mut self) {
        if self.persistent {
            self.persist_index();
        } else {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn disk_cache_hits_evicts_and_cleans_up() {
        let dir = std::env::temp_dir().join(format!("s3ltx-l2-test-{}", uuid::Uuid::new_v4()));
        let file_path;
        {
            // Capacity: 2 pages (8192 bytes)
            let mut cache = DiskPageCache::open(&dir, 4096, 8192).expect("open l2");
            file_path = cache.path.clone();
            assert!(file_path.exists());

            let p1 = vec![0x11u8; 4096];
            let p2 = vec![0x22u8; 4096];
            let p3 = vec![0x33u8; 4096];

            assert!(cache.get("ltx/1.ltx", 64).is_none());
            assert_eq!(cache.misses, 1);

            cache.insert("ltx/1.ltx", 64, &p1);
            cache.insert("ltx/1.ltx", 4160, &p2);
            assert_eq!(cache.get("ltx/1.ltx", 64).unwrap(), p1);
            assert_eq!(cache.get("ltx/1.ltx", 4160).unwrap(), p2);
            assert_eq!(cache.hits, 2);

            // Inserting 3rd page evicts slot 0 (p1) cleanly
            cache.insert("ltx/2.ltx", 64, &p3);
            assert_eq!(cache.evictions, 1);
            assert!(cache.get("ltx/1.ltx", 64).is_none());
            assert_eq!(cache.get("ltx/2.ltx", 64).unwrap(), p3);
        }
        // Auto-removed on Drop!
        assert!(!file_path.exists());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn persistent_disk_cache_survives_restart_with_zero_cold_misses() {
        let dir = std::env::temp_dir().join(format!("s3ltx-l2-persist-{}", uuid::Uuid::new_v4()));
        let p1 = vec![0xabu8; 4096];
        let p2 = vec![0xcdu8; 4096];
        {
            let mut c = DiskPageCache::open_persistent(&dir, "prod/main", 4096, 16384).unwrap();
            assert!(c.is_persistent());
            c.insert("prod/main/ltx/1.ltx", 72, &p1);
            c.insert("prod/main/ltx/1.ltx", 4184, &p2);
        }
        // Reopen in a fresh instance -> both pages MUST hit immediately with 0 misses!
        {
            let mut c2 = DiskPageCache::open_persistent(&dir, "prod/main", 4096, 16384).unwrap();
            assert!(c2.is_persistent());
            assert_eq!(c2.len(), 2);
            assert_eq!(c2.get("prod/main/ltx/1.ltx", 72).unwrap(), p1);
            assert_eq!(c2.get("prod/main/ltx/1.ltx", 4184).unwrap(), p2);
            assert_eq!(c2.hits, 2);
            assert_eq!(c2.misses, 0);
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn persistent_cache_detects_stale_ring_wrap_and_tampering() {
        let dir = std::env::temp_dir().join(format!("s3ltx-l2-tamper-{}", uuid::Uuid::new_v4()));
        let p1 = vec![0x11u8; 4096];
        let p2 = vec![0x22u8; 4096];
        let bin_path;
        let idx_path;
        {
            let mut c = DiskPageCache::open_persistent(&dir, "prod/ring", 4096, 4096).unwrap();
            bin_path = c.path.clone();
            idx_path = bin_path.with_extension("idx");
            c.insert("prod/ring/ltx/1.ltx", 64, &p1);
            c.persist_index();
            // Save a stale index pointing slot 0 to ltx/1.ltx, then overwrite slot 0 with ltx/2.ltx
            // without updating the index (simulating SIGKILL mid-ring-wrap!).
            let stale_idx = std::fs::read(&idx_path).unwrap();
            c.insert("prod/ring/ltx/2.ltx", 64, &p2);
            drop(c);
            std::fs::write(&idx_path, stale_idx).unwrap();
        }
        {
            let mut c2 = DiskPageCache::open_persistent(&dir, "prod/ring", 4096, 4096).unwrap();
            // Stale index points to slot 0 which actually holds ltx/2.ltx -> MUST miss, never return p2!
            assert!(c2.get("prod/ring/ltx/1.ltx", 64).is_none());
            assert_eq!(c2.misses, 1);
            // Fresh insert + single byte flip in .bin -> CRC32 catches corruption!
            c2.insert("prod/ring/ltx/3.ltx", 64, &p1);
            let mut raw = std::fs::read(&bin_path).unwrap();
            raw[SLOT_HEADER_LEN + 10] ^= 0xFF;
            std::fs::write(&bin_path, raw).unwrap();
            assert!(c2.get("prod/ring/ltx/3.ltx", 64).is_none());
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn persistent_cache_distinct_prefixes_and_lock_fallback() {
        let dir = std::env::temp_dir().join(format!("s3ltx-l2-lock-{}", uuid::Uuid::new_v4()));
        let c_slash = DiskPageCache::open_persistent(&dir, "a/b", 4096, 8192).unwrap();
        let c_under = DiskPageCache::open_persistent(&dir, "a_b", 4096, 8192).unwrap();
        assert_ne!(c_slash.path, c_under.path);
        assert!(c_slash.is_persistent());
        assert!(c_under.is_persistent());

        // Second concurrent open on the SAME cache_name must safely fall back to ephemeral!
        let c_dup = DiskPageCache::open_persistent(&dir, "a/b", 4096, 8192).unwrap();
        assert!(!c_dup.is_persistent());
        assert_ne!(c_dup.path, c_slash.path);

        drop(c_dup);
        drop(c_under);
        drop(c_slash);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn encrypted_l2_cache_never_writes_plaintext_and_rejects_crc_forged_tampering() {
        let dir = std::env::temp_dir().join(format!("s3ltx-l2-enc-{}", uuid::Uuid::new_v4()));
        let key = EncryptionKey::from_bytes([0x42u8; 32]);
        let mut secret_page = vec![0x00u8; 4096];
        let marker = b"SUPER_SECRET_TENANT_SSN_123_45_6789";
        secret_page[100..100 + marker.len()].copy_from_slice(marker);

        let bin_path;
        {
            let mut c = DiskPageCache::open_persistent_with_key(
                &dir,
                "bucket-a:tenants/acme/main",
                4096,
                16384,
                Some(key.clone()),
            )
            .unwrap();
            bin_path = c.path.clone();
            c.insert("tenants/acme/main/ltx/1.ltx#deadbeef", 68, &secret_page);
            assert_eq!(
                c.get("tenants/acme/main/ltx/1.ltx#deadbeef", 68).unwrap(),
                secret_page
            );
        }

        // Plaintext marker MUST NOT appear anywhere on disk!
        let on_disk = std::fs::read(&bin_path).unwrap();
        assert!(
            !on_disk.windows(marker.len()).any(|w| w == marker),
            "encrypted L2 disk cache must NEVER store plaintext pages on disk"
        );

        // Even if a local attacker tampers with the slot AND recomputes a valid CRC32 header,
        // AES-256-GCM authentication MUST reject the forged slot!
        let mut forged = on_disk.clone();
        forged[SLOT_HEADER_LEN + 20] ^= 0xAA;
        let key_hash = hash_key_16("tenants/acme/main/ltx/1.ltx#deadbeef");
        let new_crc = slot_crc32(
            &key_hash,
            68,
            &forged[SLOT_HEADER_LEN..SLOT_HEADER_LEN + 4096 + AES_GCM_OVERHEAD],
        );
        forged[24..28].copy_from_slice(&new_crc.to_be_bytes());
        std::fs::write(&bin_path, &forged).unwrap();

        let mut c2 = DiskPageCache::open_persistent_with_key(
            &dir,
            "bucket-a:tenants/acme/main",
            4096,
            16384,
            Some(key),
        )
        .unwrap();
        assert!(
            c2.get("tenants/acme/main/ltx/1.ltx#deadbeef", 68).is_none(),
            "CRC32-recomputed tampered L2 slot must fail AES-GCM verification"
        );
        drop(c2);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn sweep_orphaned_caches_reclaims_unlocked_ephemeral_files_and_spares_live_and_persistent() {
        let dir = std::env::temp_dir().join(format!("s3ltx-l2-sweep-{}", uuid::Uuid::new_v4()));
        let live_ephemeral = DiskPageCache::open(&dir, 4096, 8192).expect("open live ephemeral");
        let live_persistent =
            DiskPageCache::open_persistent(&dir, "prod/persist", 4096, 8192).expect("open persist");

        // Simulate an orphaned `l2-<uuid>.bin` file left behind by a SIGKILL'd process (non-empty,
        // no flock held).
        let orphan_path = dir.join(format!("l2-{}.bin", uuid::Uuid::new_v4()));
        {
            let mut f = open_private_file(&orphan_path, true, true).expect("create orphan");
            f.write_all(&vec![0xEEu8; 4096]).expect("write orphan");
        }
        assert!(orphan_path.exists());

        let removed = sweep_orphaned_caches(&dir);
        assert_eq!(removed, 1, "must reclaim exactly the unlocked orphan file");
        assert!(!orphan_path.exists(), "orphan file must be removed");
        assert!(
            live_ephemeral.path().exists(),
            "live locked ephemeral cache must NOT be disturbed"
        );
        assert!(
            live_persistent.path().exists(),
            "persistent cache must NOT be swept"
        );

        drop(live_ephemeral);
        drop(live_persistent);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn open_shared_caps_disk_across_multiple_encrypted_tenants_in_one_ring() {
        let dir = std::env::temp_dir().join(format!("s3ltx-l2-shared-{}", uuid::Uuid::new_v4()));
        let master = EncryptionKey::from_bytes([0x77u8; 32]);
        let key_a = master.derive_for_tenant("tenant-a").unwrap();
        let key_b = master.derive_for_tenant("tenant-b").unwrap();

        // Two tenants open the shared encrypted L2 cache with a tight 3-page (12 KiB) cap.
        let shared_a = DiskPageCache::open_shared(&dir, 4096, 12_288, false, true).unwrap();
        let shared_b = DiskPageCache::open_shared(&dir, 4096, 12_288, false, true).unwrap();
        assert!(
            Arc::ptr_eq(&shared_a, &shared_b),
            "both tenants must share ONE process-wide DiskPageCache instance"
        );

        let page_a = vec![0xA1u8; 4096];
        let page_b = vec![0xB2u8; 4096];
        let page_c = vec![0xC3u8; 4096];
        let page_d = vec![0xD4u8; 4096];

        {
            let mut g = shared_a.lock();
            g.insert_with_key("b:t/a/ltx/1.ltx", 64, &page_a, Some(&key_a));
            g.insert_with_key("b:t/b/ltx/1.ltx", 64, &page_b, Some(&key_b));
            assert_eq!(
                g.get_with_key("b:t/a/ltx/1.ltx", 64, Some(&key_a)).unwrap(),
                page_a
            );
            assert_eq!(
                g.get_with_key("b:t/b/ltx/1.ltx", 64, Some(&key_b)).unwrap(),
                page_b
            );
            // Cross-tenant key MUST fail closed (AES-GCM authentication failure)!
            assert!(
                g.get_with_key("b:t/a/ltx/1.ltx", 64, Some(&key_b)).is_none(),
                "tenant B key must never decrypt tenant A slot"
            );
            // Filling past 3 slots wraps in-place instead of growing disk usage!
            g.insert_with_key("b:t/a/ltx/2.ltx", 64, &page_c, Some(&key_a));
            g.insert_with_key("b:t/b/ltx/2.ltx", 64, &page_d, Some(&key_b));
        }

        // Verify strictly ONE `l2-*.bin` file exists in `dir` and its size never exceeds 3 slots.
        let bin_files: Vec<_> = std::fs::read_dir(&dir)
            .unwrap()
            .flatten()
            .filter(|e| e.file_name().to_str().is_some_and(|n| n.ends_with(".bin")))
            .collect();
        assert_eq!(bin_files.len(), 1, "must allocate only 1 shared ring file");
        let max_expected_bytes = 3 * (SLOT_HEADER_LEN + 4096 + AES_GCM_OVERHEAD) as u64;
        let actual_bytes = bin_files[0].metadata().unwrap().len();
        assert!(
            actual_bytes <= max_expected_bytes,
            "shared ring file ({actual_bytes} B) exceeded global cap ({max_expected_bytes} B)"
        );

        let ring_path = shared_a.lock().path().to_path_buf();
        drop(shared_a);
        assert!(
            ring_path.exists(),
            "ring file stays alive while tenant B still holds Arc"
        );
        drop(shared_b);
        assert!(
            !ring_path.exists(),
            "ephemeral shared ring file must be removed once the last DB drops it"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn statvfs_headroom_clamp_protects_tiny_cloud_pods_and_preserves_mounted_volumes() {
        let mib = 1024 * 1024usize;
        let mib64 = 1024 * 1024u64;

        // 1. Laravel Cloud flex-1gb pod with 128 MiB free on /tmp and hardcoded 128 MiB request:
        //    leaves 64 MiB headroom AND splits remaining 64 MiB in half for sibling processes -> 32 MiB!
        assert_eq!(
            clamp_l2_bytes_for_available_space(128 * mib, 4096, 128 * mib64, 0, false),
            32 * mib
        );

        // 2. Tight pod already below 64 MiB headroom -> disables L2 cleanly (returns 0).
        assert_eq!(
            clamp_l2_bytes_for_available_space(128 * mib, 4096, 50 * mib64, 0, false),
            0
        );
        assert_eq!(
            clamp_l2_bytes_for_available_space(64 * mib, 4096, 64 * mib64, 0, false),
            0
        );

        // 3. Large VPS/dev host (20 GiB free) -> requested 128 MiB is untouched.
        assert_eq!(
            clamp_l2_bytes_for_available_space(128 * mib, 4096, 20 * 1024 * mib64, 0, false),
            128 * mib
        );

        // 4. Persistent volume (256 MiB total: 128 MiB already owned by cache + 128 MiB free)
        //    -> credits existing file size and preserves full 128 MiB persistent cache!
        assert_eq!(
            clamp_l2_bytes_for_available_space(
                128 * mib,
                4096,
                128 * mib64,
                128 * mib64,
                true
            ),
            128 * mib
        );

        // 5. Persistent volume with only 40 MiB free and no existing file -> disabled (0).
        assert_eq!(
            clamp_l2_bytes_for_available_space(128 * mib, 4096, 40 * mib64, 0, true),
            0
        );
    }

    #[test]
    fn slot_map_agrees_with_a_hash_map() {
        let mut x = 77u64;
        let mut below = move |n: u64| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            (x >> 20) % n
        };
        for slots in [1, 2, 7, 100] {
            let (mut map, mut model) = (SlotMap::new(slots), HashMap::new());
            for _ in 0..20_000 {
                // Few tags, half of them multiples of the size, so that chains get long.
                let tag = 1 + below(slots as u64 * 2) * [1, slots as u64][below(2) as usize];
                let slot = below(slots as u64) as usize;
                assert_eq!(map.find(tag), model.get(&tag).copied());
                assert_eq!(map.clear(slot), model.values().any(|&s| s == slot));
                model.retain(|_, s| *s != slot);
                if !model.contains_key(&tag) && below(4) > 0 {
                    map.set(slot, tag);
                    model.insert(tag, slot);
                }
                assert_eq!(map.len, model.len());
            }
            for (tag, slot) in model {
                assert_eq!(map.find(tag), Some(slot));
            }
        }
    }

    /// A ring full of whole 16 MB chunks, the usual content, at the usual power-of-two sizes: a
    /// look-up must not have to walk past the other pages of the same chunk.
    #[test]
    fn chains_stay_short_when_a_ring_holds_whole_chunks() {
        for (slots, page_stride) in [(16_384u64, 4096), (16_384, 4124), (262_144, 4096), (100_000, 4096)] {
            let mut map = SlotMap::new(slots as usize);
            for n in 0..slots {
                let hash = hash_key_16(&format!("bucket:db/snapshots/c{:08x}.ltx", n / 4096));
                map.set(n as usize, page_tag(&hash, 16_448 + n % 4096 * page_stride));
            }
            let longest = map.heads.iter().map(|&head| {
                std::iter::successors((head != 0).then_some(head), |&at| {
                    Some(map.next[at as usize - 1]).filter(|&next| next != 0)
                })
                .count()
            });
            // Random placement at one entry per chain gives 7 to 9.
            assert!(longest.max().unwrap() <= 14, "{slots} slots, stride {page_stride}");
        }
    }

    /// What page `n` of the test's bucket holds. Every hit is compared with this, so a page served
    /// from the wrong slot, a torn page and a stale page all show.
    fn bucket_page(n: u64) -> (String, u64, Vec<u8>) {
        let mut x = n.wrapping_add(1).wrapping_mul(0x9E37_79B9_7F4A_7C15);
        let mut page = Vec::with_capacity(4096);
        while page.len() < 4096 {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            page.extend_from_slice(&x.to_le_bytes());
        }
        (format!("bucket:tenant/ltx/{:016x}.ltx#77", n / 50), 64 + (n % 50) * 4096, page)
    }
    fn put(c: &mut DiskPageCache, n: u64, key: Option<&EncryptionKey>) {
        let (object, start, page) = bucket_page(n);
        c.insert_with_key(&object, start, &page, key);
    }
    /// Look up pages `0..n`: how many hit. Panics on a hit with any byte wrong.
    fn check_all(c: &mut DiskPageCache, n: u64, key: Option<&EncryptionKey>) -> usize {
        let mut hits = 0;
        for i in 0..n {
            let (object, start, want) = bucket_page(i);
            if let Some(got) = c.get_with_key(&object, start, key) {
                assert!(got == want, "page {i} came back wrong");
                hits += 1;
            }
        }
        hits
    }
    struct TestDir(PathBuf);
    impl TestDir {
        fn new() -> Self {
            Self(std::env::temp_dir().join(format!("lb-ring-{}", uuid::Uuid::new_v4())))
        }
        fn ring(&self, slots: usize) -> DiskPageCache {
            let c = DiskPageCache::open_persistent(&self.0, "ring", 4096, slots * 4096).unwrap();
            assert!(c.is_persistent());
            c
        }
        fn file(&self, ext: &str) -> PathBuf {
            let name = hex::encode(&Sha256::digest(b"ring")[..16]);
            self.0.join(format!("l2-persist-{name}.{ext}"))
        }
    }
    impl Drop for TestDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn ring_continues_where_it_stopped_after_a_restart() {
        let dir = TestDir::new();
        // 300 slots, 1,000 pages in 10 sittings: each restart lands somewhere else in the ring.
        for sitting in 0..10 {
            let mut c = dir.ring(300);
            assert_eq!(c.len(), (sitting * 100).min(300), "nothing lost, nothing extra");
            for n in 0..100 {
                put(&mut c, sitting as u64 * 100 + n, None);
            }
        }
        let mut c = dir.ring(300);
        // First in, first out: exactly the last 300 are there.
        assert_eq!(check_all(&mut c, 700, None), 0);
        assert_eq!(check_all(&mut c, 1000, None), 300);
        let records = std::fs::metadata(dir.file("idx")).unwrap().len();
        assert_eq!(records, (INDEX_HEADER_LEN + 300 * INDEX_RECORD_LEN) as u64);
    }

    /// A page whose slot went bad is fetched again, into another slot. The bad slot's record stays
    /// in the index file, so after a restart the page is on record twice: the good one must win.
    #[test]
    fn a_page_fetched_again_is_found_after_a_restart() {
        let dir = TestDir::new();
        let mut c = dir.ring(100);
        for n in 0..90 {
            put(&mut c, n, None);
        }
        c.persist_index();
        for bad in [3, 70] {
            c.file.write_all_at(b"damage", bad * c.slot_stride() as u64 + 500).unwrap();
            assert_eq!(check_all(&mut c, 90, None), 89);
            put(&mut c, bad, None);
            assert_eq!(check_all(&mut c, 90, None), 90);
        }
        drop(c);
        let mut c = dir.ring(100);
        assert_eq!((c.len(), check_all(&mut c, 90, None)), (90, 90));
    }

    /// Only the slots that changed are written: the old index was rewritten whole every time.
    #[test]
    fn index_write_does_not_grow_with_the_ring() {
        let dir = TestDir::new();
        let mut c = dir.ring(100_000);
        for n in 0..INDEX_EVERY - 1 {
            put(&mut c, n, None);
        }
        let len = || std::fs::metadata(dir.file("idx")).unwrap().len();
        assert_eq!(len(), INDEX_HEADER_LEN as u64, "nothing written before {INDEX_EVERY} inserts");
        put(&mut c, INDEX_EVERY - 1, None);
        assert_eq!(len(), INDEX_HEADER_LEN as u64 + INDEX_EVERY * INDEX_RECORD_LEN as u64);
    }

    /// A power cut is worse than a kill: nothing was synced, so each block of each file is on disk
    /// in any version it ever had, or not at all. Build such files and read them.
    #[test]
    fn any_mix_of_old_and_new_disk_blocks_never_serves_a_wrong_page() {
        let mut x = 0xD15C_0000_0001u64;
        let mut below = move |n: u64| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            (x >> 20) % n
        };
        let dir = TestDir::new();
        // What each file held at eight moments while the ring went round twice.
        let mut moments: Vec<[Vec<u8>; 2]> = vec![[vec![], vec![]]];
        let mut c = dir.ring(200);
        for n in 0..480 {
            put(&mut c, n, None);
            if n % 60 == 59 {
                c.persist_index();
                moments.push(["bin", "idx"].map(|e| std::fs::read(dir.file(e)).unwrap()));
            }
        }
        drop(c);
        let (mut hits, mut misses_on_record) = (0, 0);
        for round in 0..300 {
            for (i, ext) in ["bin", "idx"].into_iter().enumerate() {
                let block = [512, 4096][round % 2];
                let mut mixed = moments.last().unwrap()[i].clone();
                for (at, out) in mixed.chunks_mut(block).enumerate() {
                    let from = &moments[below(moments.len() as u64) as usize][i];
                    out.fill(0);
                    if let Some(old) = from.get(at * block..) {
                        let n = old.len().min(out.len());
                        out[..n].copy_from_slice(&old[..n]);
                    }
                }
                // The index header is written once, before any record: keep it, or nothing is read.
                if ext == "idx" {
                    mixed[..64].copy_from_slice(&moments[1][1][..64]);
                }
                std::fs::write(dir.file(ext), mixed).unwrap();
            }
            let mut c = dir.ring(200);
            let on_record = c.len();
            let h = check_all(&mut c, 480, None);
            hits += h;
            misses_on_record += on_record - h;
            // And the ring still works on top of the damage.
            for n in 1000..1100 {
                put(&mut c, n, None);
            }
            assert_eq!(check_all(&mut c, 1100, None) - check_all(&mut c, 480, None), 100);
        }
        assert!(hits > 1000 && misses_on_record > 1000, "{hits} hits, {misses_on_record} misses: the mix is too tame");
    }

    #[test]
    fn random_damage_to_either_file_is_a_miss_never_a_wrong_page() {
        let mut x = 0xBAD_B17Eu64;
        let mut below = move |n: usize| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            (x >> 20) as usize % n
        };
        let key = EncryptionKey::from_bytes([5; 32]);
        for key in [None, Some(key)] {
            let dir = TestDir::new();
            let open = || {
                let c = DiskPageCache::open_persistent_with_key(&dir.0, "ring", 4096, 150 * 4096, key.clone());
                assert!(c.as_ref().unwrap().is_persistent());
                c.unwrap()
            };
            let mut c = open();
            for n in 0..200 {
                put(&mut c, n, None);
            }
            drop(c);
            let good = ["bin", "idx"].map(|e| std::fs::read(dir.file(e)).unwrap());
            let mut lost = 0;
            for round in 0..150u64 {
                for (good, ext) in good.iter().zip(["bin", "idx"]) {
                    let mut bad = good.clone();
                    match round % 5 {
                        // single flipped bits, overwritten runs, runs copied from elsewhere, a cut
                        // file, garbage
                        0 | 1 => (0..40).for_each(|_| bad[below(good.len())] ^= 1 << below(8)),
                        2 => {
                            let (from, to, n) = (below(good.len()), below(good.len()), below(9000));
                            let n = n.min(good.len() - from).min(good.len() - to);
                            bad[to..to + n].copy_from_slice(&good[from..from + n]);
                        }
                        3 => bad.truncate(below(good.len())),
                        _ => {
                            let (at, n) = (below(good.len()), below(20_000));
                            bad[at..].iter_mut().take(n).for_each(|b| *b = below(256) as u8);
                        }
                    }
                    std::fs::write(dir.file(ext), bad).unwrap();
                }
                let mut c = open();
                lost += 150 - check_all(&mut c, 200, None);
                // And the ring still works on top of the damage, over a restart too.
                let fresh = 1000 * (round + 1);
                for n in fresh..fresh + 20 {
                    put(&mut c, n, None);
                }
                drop(c);
                let mut c = open();
                for n in fresh..fresh + 20 {
                    let (object, start, page) = bucket_page(n);
                    assert!(c.get(&object, start) == Some(page), "round {round}: lost page {n}");
                }
            }
            assert!(lost > 150, "the damage never hit anything");
        }
    }

    /// The index knows a page by 64 bits. When two pages share them, the slot settles it.
    #[test]
    fn colliding_index_tags_are_a_miss() {
        let dir = TestDir::new();
        let mut c = dir.ring(8);
        put(&mut c, 1, None);
        let ((a, a_start, _), (b, b_start, _)) = (bucket_page(1), bucket_page(60));
        let (a_tag, b_tag) = (page_tag(&hash_key_16(&a), a_start), page_tag(&hash_key_16(&b), b_start));
        // Pretend that page 60 folds to the tag of page 1.
        let slot = c.slots.find(a_tag).unwrap();
        c.slots.clear(slot);
        c.slots.set(slot, b_tag);
        assert!(c.get(&b, b_start).is_none());
        put(&mut c, 60, None);
        assert_eq!(check_all(&mut c, 100, None), 1);
        // Within one object the fold cannot collide: an odd multiplier maps offsets one to one.
        let hash = hash_key_16(&a);
        let tags: std::collections::HashSet<u64> =
            (0..100_000u64).map(|n| page_tag(&hash, 64 + n * 4096)).collect();
        assert_eq!(tags.len(), 100_000);
    }

    #[test]
    fn reopening_with_other_settings_starts_cold_and_right() {
        let dir = TestDir::new();
        let key = EncryptionKey::from_bytes([3; 32]);
        let mut largest = 0;
        // (page size, slots, encrypted, how many of the 400 pages survive the reopen)
        for (page_size, slots, encrypted, warm) in [
            (4096, 200, false, 0),
            (4096, 200, false, 200), // same settings: all of it
            (4096, 100, false, 0),   // smaller
            (4096, 300, false, 0),   // larger
            (4096, 300, true, 0),    // now encrypted
            (4096, 300, true, 300),
            (4096, 300, false, 0), // and back
            (8192, 150, false, 0),
            (4096, 300, false, 0),
            (4096, 300, false, 300),
        ] {
            let mut c = DiskPageCache::open_persistent_with_key(
                &dir.0, "ring", page_size, slots * page_size, encrypted.then(|| key.clone()),
            )
            .unwrap();
            let what = format!("{page_size} B, {slots} slots, encrypted {encrypted}");
            assert_eq!(c.len(), warm, "{what}");
            if page_size == 4096 {
                assert_eq!(check_all(&mut c, 400, None), warm, "{what}");
            }
            let stride = c.slot_stride();
            for n in 0..400 {
                let (object, start, mut page) = bucket_page(n);
                page.resize(page_size, 7);
                c.insert(&object, start, &page);
            }
            drop(c);
            let len = std::fs::metadata(dir.file("bin")).unwrap().len();
            assert!(len <= (largest.max(slots) * stride) as u64, "{what}: {len} bytes");
            if slots == 100 {
                assert_eq!(len, (slots * stride) as u64, "a smaller ring gives its disk back");
            }
            largest = slots;
        }
    }

    /// 0.8.0 left `*.idx.json` behind. It is not read, not an error, and does not stay.
    #[test]
    fn an_old_json_index_costs_one_cold_start() {
        let dir = TestDir::new();
        let mut c = dir.ring(100);
        for n in 0..50 {
            put(&mut c, n, None);
        }
        drop(c);
        // As 0.8.0 left it: the same slots, its own index, none of ours.
        std::fs::remove_file(dir.file("idx")).unwrap();
        let (object, start, _) = bucket_page(0);
        let json = format!(
            r#"{{"version":3,"page_size":4096,"max_slots":100,"next_slot":50,"encrypted":false,"entries":[["{object}",{start},0]]}}"#
        );
        std::fs::write(dir.file("idx.json"), json).unwrap();
        let mut c = dir.ring(100);
        assert_eq!(c.len(), 0);
        assert!(!dir.file("idx.json").exists());
        for n in 0..50 {
            put(&mut c, n, None);
        }
        drop(c);
        assert_eq!(check_all(&mut dir.ring(100), 50, None), 50);
    }

    /// A full disk, for the ring, the index or both: nothing fails, and what did fit is right.
    #[cfg(target_os = "linux")]
    #[test]
    fn full_disk_costs_pages_not_correctness() {
        let full = || OpenOptions::new().read(true).write(true).open("/dev/full").unwrap();
        for (ring_full, index_full) in [(true, false), (false, true), (true, true)] {
            let dir = TestDir::new();
            let mut c = dir.ring(100);
            for n in 0..150 {
                put(&mut c, n, None);
            }
            let (ring, index) = (c.file.try_clone().unwrap(), c.index_file.take());
            if ring_full {
                c.file = full();
            }
            c.index_file = Some(if index_full { full() } else { index.unwrap() });
            for n in 150..300 {
                put(&mut c, n, None);
            }
            assert_eq!(c.len(), if ring_full { 0 } else { 100 });
            c.persist_index();
            c.file = ring;
            // Space again: it goes on as if nothing had happened.
            for n in 300..340 {
                put(&mut c, n, None);
            }
            assert_eq!(check_all(&mut c, 340, None), if ring_full { 40 } else { 100 });
            drop(c);
            let warm = check_all(&mut dir.ring(100), 340, None);
            assert!(if index_full { warm < 100 } else { warm >= 40 }, "{ring_full} {index_full} {warm}");
        }
    }

    /// Two databases with the same object names, in one persistent ring, across a restart.
    #[test]
    fn databases_sharing_a_persistent_ring_never_see_each_other() {
        let dir = TestDir::new();
        let master = EncryptionKey::from_bytes([1; 32]);
        let keys = ["a", "b"].map(|t| master.derive_for_tenant(t).unwrap());
        for restart in [false, true] {
            let shared = DiskPageCache::open_shared(&dir.0, 4096, 400 * 4096, true, true).unwrap();
            let mut c = shared.lock();
            for (tenant, key) in keys.iter().enumerate() {
                for n in 0..100u64 {
                    let object = format!("bucket-{tenant}:db/ltx/1.ltx");
                    let page = vec![(tenant * 100) as u8 + n as u8; 4096];
                    if restart {
                        assert!(c.get_with_key(&object, n * 4096, Some(key)) == Some(page), "page {n}");
                        assert_eq!(c.get_with_key(&format!("bucket-{tenant}:db/ltx/2.ltx"), n * 4096, Some(key)), None);
                    } else {
                        c.insert_with_key(&object, n * 4096, &page, Some(key));
                    }
                }
            }
            if restart {
                assert_eq!(c.get_with_key("bucket-0:db/ltx/1.ltx", 0, Some(&keys[1])), None);
            }
        }
    }
}
