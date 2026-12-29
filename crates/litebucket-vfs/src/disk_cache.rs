use std::collections::{BTreeMap, HashMap};
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant, SystemTime};

use crc::{CRC_32_ISCSI, Crc};
use litebucket_cas::fork::PerProcess;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tracing::warn;

use crate::crypto::{AES_GCM_OVERHEAD, EncryptionKey};
use crate::sync::Mutex;

#[cfg(unix)]
use std::os::unix::fs::{FileExt, MetadataExt, OpenOptionsExt, PermissionsExt};

const CRC32: Crc<u32> = Crc::<u32>::new(&CRC_32_ISCSI);

/// Per-slot self-verifying header stored right before each cached page in `.bin`:
/// `key_hash[16] || start_offset[8] || crc32[4]` = 28 bytes.
/// Guarantees that even after an ungraceful `SIGKILL` mid-ring-wrap (when `idx.json` is stale
/// relative to `.bin`), `get()` NEVER returns another page's bytes or torn writes — it detects
/// the mismatch, drops the stale index entry, and falls back to S3.
/// When an [`EncryptionKey`] is configured, every slot payload is additionally AES-256-GCM
/// encrypted and authenticated with `key_hash || start_offset` as AAD so plaintext SQLite pages
/// never touch local disk and CRC32 tampering cannot forge pages.
const SLOT_HEADER_LEN: usize = 28;
const INDEX_FORMAT_VERSION: u32 = 3;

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

#[derive(Serialize, Deserialize)]
struct PersistedIndex {
    version: u32,
    page_size: usize,
    max_slots: usize,
    /// Only for older versions, which go on from there.
    next_slot: usize,
    #[serde(default)]
    encrypted: bool,
    /// The oldest first. In no order if an older version has written it.
    entries: Vec<(String, u64, usize)>,
}

fn hash_key_16(ltx_key: &str) -> [u8; 16] {
    let digest = Sha256::digest(ltx_key.as_bytes());
    let mut out = [0u8; 16];
    out.copy_from_slice(&digest[..16]);
    out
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
/// - Never touches active `l2-persist-*.bin` / `.idx.json` files, symlinks, non-regular files, or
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

type SharedCacheRegistry = Mutex<HashMap<SharedCacheKey, Weak<DiskPageCache>>>;

fn shared_disk_caches() -> &'static SharedCacheRegistry {
    static REG: PerProcess<SharedCacheRegistry> = PerProcess::new();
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
///
/// All databases of a process share it, and its only lock is inside, for the index. Nobody reads, writes or syncs with that in hand: on a slow disk, everybody
/// else would wait for it, and those who hold their database couldn't renew its write lease meanwhile.
pub struct DiskPageCache {
    path: PathBuf,
    index_path: Option<PathBuf>,
    persistent: bool,
    encrypted: bool,
    file: File,
    page_size: usize,
    max_slots: usize,
    encryption_key: Option<EncryptionKey>,
    direct: bool,
    ring: Mutex<Ring>,
    /// So many bytes of pages are on their way here in the background, from all databases. Not in a `static`: a forked child would get it as it was, and nobody there would
    /// ever take these bytes off.
    on_their_way: Mutex<usize>,
    /// Runs before each write ("write"), each read ("read"), and before the index is saved ("sync"), so a test can have a disk that hangs.
    #[cfg(test)]
    pub(crate) before_disk: Mutex<Option<BeforeDisk>>,
}

#[cfg(test)]
type BeforeDisk = Arc<dyn Fn(&str) + Send + Sync>;

pub(crate) const AT_MOST_ON_THEIR_WAY: usize = 16 << 20;

/// Room for pages on their way to the disk. It's given back however that ends.
pub(crate) struct Room {
    l2: Arc<DiskPageCache>,
    bytes: usize,
}

impl Drop for Room {
    fn drop(&mut self) {
        *self.l2.on_their_way.lock() -= self.bytes;
    }
}

/// If a write takes longer than this, the disk hangs. A healthy one never takes that long for a page.
pub(crate) const HANGS: Duration = Duration::from_secs(1);

/// The page at this place of the file with this name.
type Page = (String, u64);

/// Which page is in which slot. Each slot is in the index, free, or somebody writes to it, never two of these. So whoever has read a slot, and finds it in the index
/// as before, has read all of one page.
#[derive(Default)]
struct Ring {
    /// The slot of a page, and its age. No two have the same age.
    index: HashMap<Page, (usize, u64)>,
    /// If no slot is free, the oldest page goes.
    by_age: BTreeMap<u64, Page>,
    age: u64,
    free: Vec<usize>,
    /// Since when somebody writes to these.
    writing: HashMap<usize, Instant>,
    inserts_since_persist: usize,
    /// Somebody saves the index.
    saves: bool,
    hits: u64,
    misses: u64,
    evictions: u64,
    /// How often a slot had something else in it than the index said.
    #[cfg(test)]
    wrong: u64,
}

impl Ring {
    /// With these pages from an earlier time, the oldest first.
    fn new(slots: usize, pages: impl IntoIterator<Item = (Page, usize)>) -> Self {
        let (mut ring, mut is_taken) = (Self::default(), vec![false; slots]);
        for (page, slot) in pages {
            if !std::mem::replace(&mut is_taken[slot], true) {
                ring.has_written(slot, Some(page));
            }
        }
        ring.free.extend((0..slots).rev().filter(|slot| !is_taken[*slot]));
        ring.inserts_since_persist = 0;
        ring
    }

    fn hangs(&self) -> bool {
        self.writing.values().any(|since| since.elapsed() >= HANGS)
    }

    /// Until [`Self::has_written`], it's only for the caller. `None` if the page is there, if all slots are being written, or if the disk hangs: whoever writes
    /// then would hang as well, and it's only a cache.
    fn takes_a_slot(&mut self, page: &Page) -> Option<usize> {
        if self.hangs() || self.index.contains_key(page) {
            return None;
        }
        if self.free.is_empty() {
            let oldest = self.by_age.first_key_value()?.1.clone();
            self.forget(&oldest);
            self.evictions += 1;
        }
        let slot = self.free.pop()?;
        self.writing.insert(slot, Instant::now());
        Some(slot)
    }

    /// `None`: that went wrong.
    fn has_written(&mut self, slot: usize, page: Option<Page>) {
        self.writing.remove(&slot);
        // Somebody else can have written the same page into another slot meanwhile.
        let Some(page) = page.filter(|page| !self.index.contains_key(page)) else { return self.free.push(slot) };
        self.age += 1;
        self.by_age.insert(self.age, page.clone());
        self.index.insert(page, (slot, self.age));
        self.inserts_since_persist += 1;
    }

    fn forget(&mut self, page: &Page) {
        if let Some((slot, age)) = self.index.remove(page) {
            self.by_age.remove(&age);
            self.free.push(slot);
        }
    }
}

/// A slot that somebody writes to. If that panics, it's free again. Otherwise it would look like a disk that hangs, for good.
struct Slot<'a> {
    ring: &'a Mutex<Ring>,
    slot: usize,
    page: Option<Page>,
}

impl Drop for Slot<'_> {
    fn drop(&mut self) {
        self.ring.lock().has_written(self.slot, self.page.take());
    }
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
            index_path: None,
            persistent: true,
            encrypted,
            file,
            page_size,
            max_slots,
            encryption_key: None,
            direct: true,
            ring: Mutex::default(),
            on_their_way: Mutex::default(),
            #[cfg(test)]
            before_disk: Mutex::default(),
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
    ) -> std::io::Result<Arc<Self>> {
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
        let arc = Arc::new(cache);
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
        let max_slots = (max_bytes / page_size.max(512)).max(1);
        let path = dir.join(format!("l2-{}.bin", uuid::Uuid::new_v4()));
        let file = open_private_file(&path, true, true)?;
        // Hold an exclusive advisory flock for this file's lifetime so sibling processes know it
        // is live (and if we are SIGKILL'd, the kernel drops the flock so next startup sweeps it).
        let _ = file.try_lock();
        Ok(Self {
            path,
            index_path: None,
            persistent: false,
            encrypted,
            file,
            page_size,
            max_slots,
            encryption_key,
            direct: false,
            ring: Mutex::new(Ring::new(max_slots, [])),
            on_their_way: Mutex::default(),
            #[cfg(test)]
            before_disk: Mutex::default(),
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
        let max_slots = (max_bytes / page_size.max(512)).max(1);
        let name_hash = hex::encode(&Sha256::digest(cache_name.as_bytes())[..16]);
        let path = dir.join(format!("l2-persist-{name_hash}.bin"));
        let index_path = dir.join(format!("l2-persist-{name_hash}.idx.json"));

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

        let mut pages = Vec::new();

        if let Ok(mut idx_file) = open_private_file(&index_path, false, false) {
            let mut raw = Vec::new();
            if std::io::Read::read_to_end(&mut idx_file, &mut raw).is_ok()
                && let Ok(persisted) = serde_json::from_slice::<PersistedIndex>(&raw)
                    && persisted.version == INDEX_FORMAT_VERSION
                        && persisted.page_size == page_size
                        && persisted.max_slots == max_slots
                        && persisted.encrypted == encrypted
                    {
                        for (k, start, slot) in persisted.entries {
                            let end_off = ((slot as u64) + 1).saturating_mul(stride);
                            if slot < max_slots && end_off <= file_len {
                                pages.push(((k, start), slot));
                            }
                        }
                    }
        }

        // If the persisted index was rejected (e.g. `disk_cache_mb` was reduced) and the existing
        // file exceeds our new ring capacity, truncate it so local disk space is reclaimed.
        let ring = Ring::new(max_slots, pages);
        if ring.index.is_empty() && file_len > (max_slots as u64).saturating_mul(stride) {
            let _ = file.set_len(0);
        }

        Ok(Self {
            path,
            index_path: Some(index_path),
            persistent: true,
            encrypted,
            file,
            page_size,
            max_slots,
            encryption_key,
            direct: false,
            ring: Mutex::new(ring),
            on_their_way: Mutex::default(),
            #[cfg(test)]
            before_disk: Mutex::default(),
        })
    }

    pub fn is_persistent(&self) -> bool {
        self.persistent
    }

    pub fn persist_index(&self) {
        let Some(idx_path) = self.index_path.as_ref().filter(|_| self.persistent) else {
            return;
        };
        let snapshot = {
            let mut ring = self.ring.lock();
            // Two at once could put the older one in place last.
            if std::mem::replace(&mut ring.saves, true) {
                return;
            }
            ring.inserts_since_persist = 0;
            PersistedIndex {
                version: INDEX_FORMAT_VERSION,
                page_size: self.page_size,
                max_slots: self.max_slots,
                next_slot: 0,
                encrypted: self.encrypted,
                entries: ring.by_age.values().map(|page| (page.0.clone(), page.1, ring.index[page].0)).collect(),
            }
        };
        self.save(idx_path, &snapshot);
        self.ring.lock().saves = false;
    }

    fn save(&self, idx_path: &Path, snapshot: &PersistedIndex) {
        #[cfg(test)]
        self.before("sync");
        // Ensure all ring slot writes hit disk BEFORE publishing the updated index file.
        if self.file.sync_data().is_err() {
            return;
        }
        if let Ok(bytes) = serde_json::to_vec(snapshot) {
            let tmp = idx_path.with_extension(format!("json.tmp.{}", uuid::Uuid::new_v4()));
            if let Ok(mut tmp_file) = open_private_file(&tmp, false, true) {
                if tmp_file.write_all(&bytes).is_ok() && tmp_file.sync_data().is_ok() {
                    let _ = std::fs::rename(&tmp, idx_path);
                } else {
                    let _ = std::fs::remove_file(&tmp);
                }
            }
        }
    }

    pub fn max_slots(&self) -> usize {
        self.max_slots
    }

    pub fn max_bytes(&self) -> usize {
        self.max_slots.saturating_mul(self.page_size)
    }

    pub fn len(&self) -> usize {
        self.ring.lock().index.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn hits(&self) -> u64 {
        self.ring.lock().hits
    }

    pub fn misses(&self) -> u64 {
        self.ring.lock().misses
    }

    pub fn evictions(&self) -> u64 {
        self.ring.lock().evictions
    }

    pub fn contains(&self, ltx_key: &str, start: u64) -> bool {
        self.ring.lock().index.contains_key(&(ltx_key.to_string(), start))
    }

    /// Other processes write to it as well, so only a look at the disk says what is there.
    pub(crate) fn is_direct(&self) -> bool {
        self.direct
    }

    /// Whether it should be there, without a look at the disk. If not, that counts as a miss.
    pub(crate) fn knows(&self, ltx_key: &str, start: u64) -> bool {
        let there = self.contains(ltx_key, start);
        self.ring.lock().misses += u64::from(!there);
        there
    }

    /// `None`: the disk is so far behind that they would take too much memory, from all databases together. Whoever waits behind nobody always gets it, or one large commit
    /// would keep the small ones of all others from the disk.
    pub(crate) fn makes_room(self: &Arc<Self>, bytes: usize, waits_behind_others: bool) -> Option<Room> {
        let mut now = self.on_their_way.lock();
        if waits_behind_others && *now + bytes > AT_MOST_ON_THEIR_WAY {
            return None;
        }
        *now += bytes;
        Some(Room { l2: Arc::clone(self), bytes })
    }

    pub(crate) fn hangs(&self) -> bool {
        self.ring.lock().hangs()
    }

    #[cfg(test)]
    pub(crate) fn on_their_way(&self) -> usize {
        *self.on_their_way.lock()
    }

    /// The age of the page that came last.
    pub(crate) fn age(&self) -> u64 {
        self.ring.lock().age
    }

    /// Forgets this page if it has come after the one with this age.
    pub(crate) fn forget_since(&self, age: u64, ltx_key: &str, start: u64) {
        let (mut ring, page) = (self.ring.lock(), (ltx_key.to_string(), start));
        if ring.index.get(&page).is_some_and(|(_, came)| *came > age) {
            ring.forget(&page);
        }
    }

    #[cfg(test)]
    pub(crate) fn forget_all(&self) {
        let mut ring = self.ring.lock();
        while let Some(page) = ring.by_age.first_key_value().map(|(_, page)| page.clone()) {
            ring.forget(&page);
        }
    }

    #[cfg(test)]
    fn before(&self, op: &str) {
        let hook = self.before_disk.lock().clone();
        hook.iter().for_each(|hook| hook(op));
    }

    pub fn get(&self, ltx_key: &str, start: u64) -> Option<Vec<u8>> {
        self.get_with_key(ltx_key, start, None)
    }

    pub fn get_with_key(
        &self,
        ltx_key: &str,
        start: u64,
        key_override: Option<&EncryptionKey>,
    ) -> Option<Vec<u8>> {
        let lookup = (ltx_key.to_string(), start);
        let place = if self.direct { Some((self.direct_slot(&hash_key_16(ltx_key), start), 0)) } else { self.ring.lock().index.get(&lookup).copied() };
        let page = place.and_then(|(slot, _)| self.read_slot(slot, ltx_key, start, key_override));
        let mut ring = self.ring.lock();
        // While we were reading, somebody can have written another page there.
        let is_still_there = self.direct || ring.index.get(&lookup).copied() == place;
        if page.is_some() && is_still_there {
            ring.hits += 1;
            return page;
        }
        ring.misses += 1;
        if place.is_some() && is_still_there {
            // Stale index entry (e.g. crash after ring wrap) or corrupted slot: evict & re-fetch from S3.
            ring.forget(&lookup);
            #[cfg(test)]
            (ring.wrong += 1);
        }
        None
    }

    fn read_slot(&self, slot: usize, ltx_key: &str, start: u64, key_override: Option<&EncryptionKey>) -> Option<Vec<u8>> {
        let stride = self.slot_stride();
        let mut raw = vec![0u8; stride];
        let offset = (slot as u64) * (stride as u64);
        #[cfg(test)]
        self.before("read");
        #[cfg(unix)]
        let ok = self.file.read_exact_at(&mut raw, offset).is_ok();
        #[cfg(not(unix))]
        let ok = false;

        let expected_hash = hash_key_16(ltx_key);
        let stored_hash = &raw[0..16];
        let stored_start = u64::from_be_bytes(raw[16..24].try_into().unwrap());
        let stored_crc = u32::from_be_bytes(raw[24..28].try_into().unwrap());
        let stored_payload = &raw[SLOT_HEADER_LEN..];
        if !ok
            || stored_hash != expected_hash
            || stored_start != start
            || stored_crc != slot_crc32(&expected_hash, start, stored_payload)
        {
            return None;
        }
        if !self.encrypted {
            return Some(stored_payload.to_vec());
        }
        let enc = key_override.or(self.encryption_key.as_ref())?;
        let page = enc.decrypt_aead(&slot_aad(&expected_hash, start), stored_payload).ok()?;
        (page.len() == self.page_size).then_some(page)
    }

    pub fn insert(&self, ltx_key: &str, start: u64, page: &[u8]) {
        self.insert_batch_with_key(ltx_key, None, std::iter::once((start, page)));
    }

    pub fn insert_with_key(
        &self,
        ltx_key: &str,
        start: u64,
        page: &[u8],
        key_override: Option<&EncryptionKey>,
    ) {
        self.insert_batch_with_key(ltx_key, key_override, std::iter::once((start, page)));
    }

    /// Insert a batch of pages belonging to the SAME immutable `ltx_key` into L2 SSD cache:
    /// computes `SHA-256(ltx_key)` once, reuses one frame buffer, and persists the index at most
    /// once at the end of the batch (eliminating per-page SHA-256 + repeated fsync stalls during
    /// chunked commits, compaction, readahead, and L2 prefetch!).
    pub fn insert_batch<'a, I>(&self, ltx_key: &str, items: I)
    where
        I: IntoIterator<Item = (u64, &'a [u8])>,
    {
        self.insert_batch_with_key(ltx_key, None, items);
    }

    pub fn insert_batch_with_key<'a, I>(
        &self,
        ltx_key: &str,
        key_override: Option<&EncryptionKey>,
        items: I,
    ) where
        I: IntoIterator<Item = (u64, &'a [u8])>,
    {
        let enc_opt = if self.encrypted {
            let Some(enc) = key_override.or(self.encryption_key.as_ref()) else {
                return;
            };
            Some(enc)
        } else {
            None
        };
        let key_hash = hash_key_16(ltx_key);
        let mut frame = Vec::with_capacity(self.slot_stride());

        for (start, page) in items {
            if page.len() != self.page_size {
                continue;
            }
            if self.direct {
                self.write_slot(self.direct_slot(&key_hash, start), &key_hash, start, page, enc_opt, &mut frame);
                continue;
            }
            let k = (ltx_key.to_string(), start);
            let Some(slot) = self.ring.lock().takes_a_slot(&k) else { continue };
            let mut place = Slot { ring: &self.ring, slot, page: None };
            place.page = self.write_slot(slot, &key_hash, start, page, enc_opt, &mut frame).then_some(k);
        }

        if self.persistent && self.ring.lock().inserts_since_persist >= 128 {
            self.persist_index();
        }
    }

    fn write_slot(&self, slot: usize, key_hash: &[u8; 16], start: u64, page: &[u8], enc: Option<&EncryptionKey>, frame: &mut Vec<u8>) -> bool {
        let encrypted_buf;
        let payload: &[u8] = match enc.map(|enc| enc.encrypt_aead(&slot_aad(key_hash, start), page)) {
            Some(Ok(ct)) => {
                encrypted_buf = ct;
                &encrypted_buf
            }
            Some(Err(_)) => return false,
            None => page,
        };
        let crc = slot_crc32(key_hash, start, payload);
        frame.clear();
        frame.extend_from_slice(key_hash);
        frame.extend_from_slice(&start.to_be_bytes());
        frame.extend_from_slice(&crc.to_be_bytes());
        frame.extend_from_slice(payload);
        #[cfg(test)]
        self.before("write");
        #[cfg(unix)]
        return self.file.write_all_at(frame, (slot as u64) * (self.slot_stride() as u64)).is_ok();
        #[cfg(not(unix))]
        false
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
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

    /// The cache from before. While another test is starting a program, that child has a copy of the lock for a moment, and this would be an empty cache of its own.
    fn open_again(dir: &Path, name: &str, max_bytes: usize) -> DiskPageCache {
        let mut tries = (0..1000).map(|_| DiskPageCache::open_persistent(dir, name, 4096, max_bytes).unwrap());
        let is_it = |cache: &DiskPageCache| cache.is_persistent() || {
            std::thread::sleep(Duration::from_millis(10));
            false
        };
        tries.find(is_it).expect("somebody has had the lock for 10 s")
    }

    #[test]
    fn disk_cache_hits_evicts_and_cleans_up() {
        let dir = std::env::temp_dir().join(format!("s3ltx-l2-test-{}", uuid::Uuid::new_v4()));
        let file_path;
        {
            // Capacity: 2 pages (8192 bytes)
            let cache = DiskPageCache::open(&dir, 4096, 8192).expect("open l2");
            file_path = cache.path.clone();
            assert!(file_path.exists());

            let p1 = vec![0x11u8; 4096];
            let p2 = vec![0x22u8; 4096];
            let p3 = vec![0x33u8; 4096];

            assert!(cache.get("ltx/1.ltx", 64).is_none());
            assert_eq!(cache.misses(), 1);

            cache.insert("ltx/1.ltx", 64, &p1);
            cache.insert("ltx/1.ltx", 4160, &p2);
            assert_eq!(cache.get("ltx/1.ltx", 64).unwrap(), p1);
            assert_eq!(cache.get("ltx/1.ltx", 4160).unwrap(), p2);
            assert_eq!(cache.hits(), 2);

            // Inserting 3rd page evicts slot 0 (p1) cleanly
            cache.insert("ltx/2.ltx", 64, &p3);
            assert_eq!(cache.evictions(), 1);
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
            let c = DiskPageCache::open_persistent(&dir, "prod/main", 4096, 16384).unwrap();
            assert!(c.is_persistent());
            c.insert("prod/main/ltx/1.ltx", 72, &p1);
            c.insert("prod/main/ltx/1.ltx", 4184, &p2);
        }
        // Reopen in a fresh instance -> both pages MUST hit immediately with 0 misses!
        {
            let c2 = open_again(&dir, "prod/main", 16384);
            assert_eq!(c2.len(), 2);
            assert_eq!(c2.get("prod/main/ltx/1.ltx", 72).unwrap(), p1);
            assert_eq!(c2.get("prod/main/ltx/1.ltx", 4184).unwrap(), p2);
            assert_eq!(c2.hits(), 2);
            assert_eq!(c2.misses(), 0);
            // It still knows which one is the oldest.
            (0..3).for_each(|n| c2.insert("prod/main/ltx/2.ltx", n, &p1));
            assert_eq!([72, 4184].map(|start| c2.contains("prod/main/ltx/1.ltx", start)), [false, true]);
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
            let c = DiskPageCache::open_persistent(&dir, "prod/ring", 4096, 4096).unwrap();
            bin_path = c.path.clone();
            idx_path = c.index_path.clone().unwrap();
            c.insert("prod/ring/ltx/1.ltx", 64, &p1);
            c.persist_index();
            // Save stale idx.json pointing slot 0 to ltx/1.ltx, then overwrite slot 0 with ltx/2.ltx
            // without updating idx.json (simulating SIGKILL mid-ring-wrap!).
            let stale_idx = std::fs::read(&idx_path).unwrap();
            c.insert("prod/ring/ltx/2.ltx", 64, &p2);
            drop(c);
            std::fs::write(&idx_path, stale_idx).unwrap();
        }
        {
            let c2 = open_again(&dir, "prod/ring", 4096);
            assert_eq!(c2.path, bin_path);
            // Stale index points to slot 0 which actually holds ltx/2.ltx -> MUST miss, never return p2!
            assert!(c2.get("prod/ring/ltx/1.ltx", 64).is_none());
            assert_eq!(c2.misses(), 1);
            // Fresh insert + single byte flip in .bin -> CRC32 catches corruption!
            c2.insert("prod/ring/ltx/3.ltx", 64, &p1);
            let mut raw = std::fs::read(&bin_path).unwrap();
            raw[SLOT_HEADER_LEN + 10] ^= 0xFF;
            std::fs::write(&bin_path, raw).unwrap();
            assert!(c2.get("prod/ring/ltx/3.ltx", 64).is_none());
            // It has left the index, too. Otherwise, it would never be written again, and downloaded each time.
            c2.insert("prod/ring/ltx/3.ltx", 64, &p1);
            assert!(c2.get("prod/ring/ltx/3.ltx", 64) == Some(p1));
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
            let c = DiskPageCache::open_persistent_with_key(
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

        let c2 = DiskPageCache::open_persistent_with_key(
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

    /// Many threads write to a cache with four slots, so the ring goes round all the time. The checksum would notice a mix of two pages, but it must never have to:
    /// nobody else gets a slot that is being written, and whoever reads one that is given away meanwhile has a miss.
    #[test]
    fn whoever_reads_a_slot_has_all_of_one_page() {
        let dir = std::env::temp_dir().join(format!("lb-ring-{}", uuid::Uuid::new_v4()));
        let cache = DiskPageCache::open(&dir, 4096, 4 * 4096).unwrap();
        let (next, read) = (AtomicU64::new(0), AtomicU64::new(0));
        let page_of = |n: u64| n.to_be_bytes().repeat(512);
        let end = Instant::now() + Duration::from_secs(2);
        std::thread::scope(|threads| {
            for _ in 0..4 {
                threads.spawn(|| {
                    while Instant::now() < end {
                        let n = next.fetch_add(1, Ordering::Relaxed);
                        cache.insert("file", n, &page_of(n));
                    }
                });
                threads.spawn(|| {
                    while Instant::now() < end {
                        for n in next.load(Ordering::Relaxed).saturating_sub(8)..next.load(Ordering::Relaxed) {
                            if let Some(page) = cache.get("file", n) {
                                assert!(page == page_of(n), "page {n}");
                                read.fetch_add(1, Ordering::Relaxed);
                            }
                        }
                    }
                });
            }
        });
        let (written, read) = (next.into_inner(), read.into_inner());
        assert!(written > 100 && read > 0, "{written} pages written, {read} read");
        let ring = cache.ring.lock();
        assert_eq!((ring.wrong, ring.writing.len()), (0, 0), "of {read} reads and {written} writes");
        assert_eq!((ring.index.len() + ring.free.len(), ring.by_age.len()), (4, ring.index.len()));
        drop(ring);
        drop(cache);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The same in slow motion: somebody else gets the only slot while it's being read, and keeps it.
    #[test]
    fn a_slot_that_is_given_away_during_a_read_is_a_miss() {
        let dir = std::env::temp_dir().join(format!("lb-away-{}", uuid::Uuid::new_v4()));
        let cache = Arc::new(DiskPageCache::open(&dir, 4096, 4096).unwrap());
        cache.insert("file", 1, &[1; 4096]);
        let (its_cache, is_first) = (Arc::downgrade(&cache), AtomicBool::new(true));
        *cache.before_disk.lock() = Some(Arc::new(move |op| {
            if op == "read" && is_first.swap(false, Ordering::SeqCst) {
                its_cache.upgrade().unwrap().insert("file", 2, &[2; 4096]);
            }
        }));
        assert_eq!(cache.get("file", 1), None);
        let wrong = cache.ring.lock().wrong;
        assert_eq!((wrong, cache.get("file", 2)), (0, Some(vec![2; 4096])));
        cache.insert("file", 3, &[3; 4096]);
        assert_eq!([1, 2, 3].map(|n| cache.contains("file", n)), [false, false, true], "the ring has lost track of a slot");
        drop(cache);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_slot_is_only_in_one_place() {
        let page = |n: u64| ("file".to_string(), n);
        // The index of a file that somebody has damaged: a slot and a page that are in it twice.
        let mut ring = Ring::new(4, [(page(1), 2), (page(2), 2), (page(1), 3), (page(3), 1)]);
        assert_eq!((ring.index.len(), ring.free.len(), ring.inserts_since_persist), (2, 2, 0));
        let taken: Vec<_> = (4..9).map(|n| ring.takes_a_slot(&page(n))).collect();
        assert_eq!(taken, [Some(0), Some(3), Some(2), Some(1), None], "free ones, then the oldest, and then all are being written");
        // A write that fails gives its slot back.
        ring.has_written(1, None);
        ring.has_written(2, Some(page(6)));
        ring.has_written(3, Some(page(5)));
        assert_eq!([9, 10, 11].map(|n| ring.takes_a_slot(&page(n))), [Some(1), Some(2), Some(3)], "by age, not by number");
        assert_eq!((ring.index.len(), ring.writing.len()), (0, 4));
    }

    /// Two threads have the same page from the bucket. It gets one place, and the other slot is free again.
    #[test]
    fn a_page_that_two_threads_write_has_one_place() {
        let dir = std::env::temp_dir().join(format!("lb-twice-{}", uuid::Uuid::new_v4()));
        let cache = DiskPageCache::open(&dir, 4096, 4 * 4096).unwrap();
        let both = Arc::new(std::sync::Barrier::new(2));
        *cache.before_disk.lock() = Some(Arc::new(move |_| _ = both.wait()));
        std::thread::scope(|threads| (0..2).for_each(|_| drop(threads.spawn(|| cache.insert("file", 1, &[7; 4096])))));
        *cache.before_disk.lock() = None;
        assert_eq!((cache.len(), cache.ring.lock().free.len()), (1, 3));
        (2..5).for_each(|n| cache.insert("file", n, &[7; 4096]));
        assert_eq!((1..5).filter(|n| cache.get("file", *n) == Some(vec![7; 4096])).count(), 4);
        drop(cache);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Whoever begins a write while another one hangs would hang as well, and there are only four threads for uploads.
    #[test]
    fn while_a_write_hangs_the_others_leave_their_pages_out() {
        let dir = std::env::temp_dir().join(format!("lb-hangs-{}", uuid::Uuid::new_v4()));
        let cache = DiskPageCache::open(&dir, 4096, 16 * 4096).unwrap();
        cache.insert("file", 1, &[1; 4096]);
        let (hangs, writes) = (Arc::new(AtomicBool::new(true)), Arc::new(AtomicU64::new(0)));
        let (still_hangs, counts) = (Arc::clone(&hangs), Arc::clone(&writes));
        *cache.before_disk.lock() = Some(Arc::new(move |op| {
            if op == "write" {
                counts.fetch_add(1, Ordering::SeqCst);
                let began = Instant::now();
                while still_hangs.load(Ordering::SeqCst) && began.elapsed() < Duration::from_secs(20) {
                    std::thread::sleep(Duration::from_millis(1));
                }
            }
        }));
        std::thread::scope(|threads| {
            threads.spawn(|| cache.insert("file", 2, &[2; 4096]));
            while cache.ring.lock().writing.values().all(|since| since.elapsed() < HANGS) {
                std::thread::sleep(Duration::from_millis(5));
            }
            cache.insert_batch("file", (3..10).map(|n| (n, &[3; 4096][..])));
            assert_eq!(writes.load(Ordering::SeqCst), 1);
            assert_eq!(cache.get("file", 1), Some(vec![1; 4096]), "reads go on");
            hangs.store(false, Ordering::SeqCst);
        });
        cache.insert("file", 3, &[3; 4096]);
        assert_eq!([1, 2, 3, 4].map(|n| cache.get("file", n).is_some()), [true, true, true, false]);
        drop(cache);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn nobody_waits_while_the_index_is_saved() {
        let dir = std::env::temp_dir().join(format!("lb-saves-{}", uuid::Uuid::new_v4()));
        let cache = DiskPageCache::open_persistent(&dir, "app", 4096, 1000 * 4096).unwrap();
        let ((saves, is_saving), (go_on, may_go)) = (std::sync::mpsc::channel(), std::sync::mpsc::channel::<()>());
        let (first, syncs) = (Mutex::new(Some((saves, may_go))), Arc::new(AtomicU64::new(0)));
        let counts = Arc::clone(&syncs);
        *cache.before_disk.lock() = Some(Arc::new(move |op| {
            counts.fetch_add(u64::from(op == "sync"), Ordering::SeqCst);
            let first = (op == "sync").then(|| first.lock().take()).flatten();
            if let Some((saves, may_go)) = first {
                saves.send(()).unwrap();
                assert!(may_go.recv_timeout(Duration::from_secs(20)).is_ok(), "somebody has waited for it");
            }
        }));
        std::thread::scope(|threads| {
            let pages = |from: u64| cache.insert_batch("file", (from..from + 200).map(|n| (n, &[5; 4096][..])));
            threads.spawn(move || pages(0));
            is_saving.recv_timeout(Duration::from_secs(20)).unwrap();
            // Enough for the next time, and that one is left to whoever comes later.
            pages(200);
            assert_eq!((cache.len(), cache.get("file", 300)), (400, Some(vec![5; 4096])));
            assert_eq!(syncs.load(Ordering::SeqCst), 1, "if the disk hangs, it would catch this one as well");
            go_on.send(()).unwrap();
        });
        drop(cache);
        let again = open_again(&dir, "app", 1000 * 4096);
        assert_eq!((again.len(), again.get("file", 399)), (400, Some(vec![5; 4096])));
        drop(again);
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
            let g = &shared_a;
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

        let ring_path = shared_a.path().to_path_buf();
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
}
