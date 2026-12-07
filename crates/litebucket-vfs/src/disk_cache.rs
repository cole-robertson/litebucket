use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

use crc::{CRC_32_ISCSI, Crc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::crypto::{AES_GCM_OVERHEAD, EncryptionKey};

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

#[derive(Serialize, Deserialize)]
struct PersistedIndex {
    version: u32,
    page_size: usize,
    max_slots: usize,
    next_slot: usize,
    #[serde(default)]
    encrypted: bool,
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

fn ensure_private_dir(dir: &Path) -> std::io::Result<()> {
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

fn open_private_file(path: &Path, truncate: bool, create_new: bool) -> std::io::Result<File> {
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

/// Bounded, content-addressed, self-verifying L2 SSD page cache backed by a single flat file
/// on either an ephemeral container temp dir (`/tmp/litebucket-cache`, auto-removed on drop)
/// or a persistent volume (`LITEBUCKET_DISK_CACHE_PERSISTENT=1`, survives Kamal/VPS restarts
/// with a warm NVMe cache and zero cold S3 Range GETs!).
///
/// Keyed by immutable `(ltx_object_key, byte_start_offset)` with an inline per-slot
/// `(key_hash, start_offset, crc32)` header so stale/corrupt reads after `SIGKILL` or ring wrap
/// are impossible. Uses an exclusive non-blocking file lock on persistent caches and falls back
/// safely to an ephemeral cache if another process already holds the lock.
pub struct DiskPageCache {
    path: PathBuf,
    index_path: Option<PathBuf>,
    persistent: bool,
    file: File,
    page_size: usize,
    max_slots: usize,
    next_slot: usize,
    inserts_since_persist: usize,
    encryption_key: Option<EncryptionKey>,
    /// `(ltx_key, start_offset) -> slot_index`
    index: HashMap<(String, u64), usize>,
    /// Reverse lookup `slot_index -> key` so ring overwrite cleanly removes the evicted key
    slot_keys: Vec<Option<(String, u64)>>,
    pub hits: u64,
    pub misses: u64,
    pub evictions: u64,
}

impl DiskPageCache {
    fn slot_payload_len(&self) -> usize {
        if self.encryption_key.is_some() {
            self.page_size + AES_GCM_OVERHEAD
        } else {
            self.page_size
        }
    }

    fn slot_stride(&self) -> usize {
        SLOT_HEADER_LEN + self.slot_payload_len()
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
        ensure_private_dir(dir)?;
        let max_slots = (max_bytes / page_size.max(512)).max(1);
        let path = dir.join(format!("l2-{}.bin", uuid::Uuid::new_v4()));
        let file = open_private_file(&path, true, true)?;
        Ok(Self {
            path,
            index_path: None,
            persistent: false,
            file,
            page_size,
            max_slots,
            next_slot: 0,
            inserts_since_persist: 0,
            encryption_key,
            index: HashMap::new(),
            slot_keys: vec![None; max_slots],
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
        ensure_private_dir(dir)?;
        let max_slots = (max_bytes / page_size.max(512)).max(1);
        let encrypted = encryption_key.is_some();
        let name_hash = hex::encode(&Sha256::digest(cache_name.as_bytes())[..16]);
        let path = dir.join(format!("l2-persist-{name_hash}.bin"));
        let index_path = dir.join(format!("l2-persist-{name_hash}.idx.json"));

        let file = open_private_file(&path, false, false)?;
        if file.try_lock().is_err() {
            // Another process already owns this persistent cache — fall back to a private
            // ephemeral cache rather than risking concurrent ring corruption.
            return Self::open_with_key(dir, page_size, max_bytes, encryption_key);
        }

        let file_len = file.metadata().map(|m| m.len()).unwrap_or(0);
        let payload_len = if encrypted {
            page_size + AES_GCM_OVERHEAD
        } else {
            page_size
        };
        let stride = (SLOT_HEADER_LEN + payload_len) as u64;

        let mut index = HashMap::new();
        let mut slot_keys = vec![None; max_slots];
        let mut next_slot = 0usize;

        if let Ok(mut idx_file) = open_private_file(&index_path, false, false) {
            let mut raw = Vec::new();
            if std::io::Read::read_to_end(&mut idx_file, &mut raw).is_ok()
                && let Ok(persisted) = serde_json::from_slice::<PersistedIndex>(&raw)
                    && persisted.version == INDEX_FORMAT_VERSION
                        && persisted.page_size == page_size
                        && persisted.max_slots == max_slots
                        && persisted.encrypted == encrypted
                    {
                        next_slot = persisted.next_slot;
                        for (k, start, slot) in persisted.entries {
                            let end_off = ((slot as u64) + 1).saturating_mul(stride);
                            if slot < max_slots && end_off <= file_len {
                                slot_keys[slot] = Some((k.clone(), start));
                                index.insert((k, start), slot);
                            }
                        }
                    }
        }

        Ok(Self {
            path,
            index_path: Some(index_path),
            persistent: true,
            file,
            page_size,
            max_slots,
            next_slot,
            inserts_since_persist: 0,
            encryption_key,
            index,
            slot_keys,
            hits: 0,
            misses: 0,
            evictions: 0,
        })
    }

    pub fn is_persistent(&self) -> bool {
        self.persistent
    }

    pub fn persist_index(&mut self) {
        if !self.persistent {
            return;
        }
        let Some(ref idx_path) = self.index_path else {
            return;
        };
        // Ensure all ring slot writes hit disk BEFORE publishing the updated index file.
        if self.file.sync_data().is_err() {
            return;
        }
        let entries: Vec<(String, u64, usize)> = self
            .index
            .iter()
            .map(|((k, s), &slot)| (k.clone(), *s, slot))
            .collect();
        let snapshot = PersistedIndex {
            version: INDEX_FORMAT_VERSION,
            page_size: self.page_size,
            max_slots: self.max_slots,
            next_slot: self.next_slot,
            encrypted: self.encryption_key.is_some(),
            entries,
        };
        if let Ok(bytes) = serde_json::to_vec(&snapshot) {
            let tmp = idx_path.with_extension(format!("json.tmp.{}", uuid::Uuid::new_v4()));
            if let Ok(mut tmp_file) = open_private_file(&tmp, false, true) {
                if tmp_file.write_all(&bytes).is_ok() && tmp_file.sync_data().is_ok() {
                    let _ = std::fs::rename(&tmp, idx_path);
                } else {
                    let _ = std::fs::remove_file(&tmp);
                }
            }
        }
        self.inserts_since_persist = 0;
    }

    pub fn max_slots(&self) -> usize {
        self.max_slots
    }

    pub fn max_bytes(&self) -> usize {
        self.max_slots.saturating_mul(self.page_size)
    }

    pub fn len(&self) -> usize {
        self.index.len()
    }

    pub fn is_empty(&self) -> bool {
        self.index.is_empty()
    }

    pub fn contains(&self, ltx_key: &str, start: u64) -> bool {
        self.index.contains_key(&(ltx_key.to_string(), start))
    }

    pub fn get(&mut self, ltx_key: &str, start: u64) -> Option<Vec<u8>> {
        let lookup = (ltx_key.to_string(), start);
        let slot = match self.index.get(&lookup).copied() {
            Some(s) => s,
            None => {
                self.misses += 1;
                return None;
            }
        };
        let stride = self.slot_stride();
        let mut raw = vec![0u8; stride];
        let offset = (slot as u64) * (stride as u64);
        #[cfg(unix)]
        let ok = self.file.read_exact_at(&mut raw, offset).is_ok();
        #[cfg(not(unix))]
        let ok = false;

        if !ok {
            self.index.remove(&lookup);
            if slot < self.slot_keys.len() {
                self.slot_keys[slot] = None;
            }
            self.misses += 1;
            return None;
        }

        let expected_hash = hash_key_16(ltx_key);
        let stored_hash = &raw[0..16];
        let stored_start = u64::from_be_bytes(raw[16..24].try_into().unwrap());
        let stored_crc = u32::from_be_bytes(raw[24..28].try_into().unwrap());
        let stored_payload = &raw[SLOT_HEADER_LEN..];

        if stored_hash != expected_hash
            || stored_start != start
            || stored_crc != slot_crc32(&expected_hash, start, stored_payload)
        {
            // Stale index entry (e.g. crash after ring wrap) or corrupted slot: evict & re-fetch from S3.
            self.index.remove(&lookup);
            if slot < self.slot_keys.len() {
                self.slot_keys[slot] = None;
            }
            self.misses += 1;
            return None;
        }

        let page = if let Some(ref enc) = self.encryption_key {
            let aad = slot_aad(&expected_hash, start);
            match enc.decrypt_aead(&aad, stored_payload) {
                Ok(pt) if pt.len() == self.page_size => pt,
                _ => {
                    self.index.remove(&lookup);
                    if slot < self.slot_keys.len() {
                        self.slot_keys[slot] = None;
                    }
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

    pub fn insert(&mut self, ltx_key: &str, start: u64, page: &[u8]) {
        self.insert_batch(ltx_key, std::iter::once((start, page)));
    }

    /// Insert a batch of pages belonging to the SAME immutable `ltx_key` into L2 SSD cache:
    /// computes `SHA-256(ltx_key)` once, reuses one frame buffer, and persists the index at most
    /// once at the end of the batch (eliminating per-page SHA-256 + repeated fsync stalls during
    /// chunked commits, compaction, readahead, and L2 prefetch!).
    pub fn insert_batch<'a, I>(&mut self, ltx_key: &str, items: I)
    where
        I: IntoIterator<Item = (u64, &'a [u8])>,
    {
        let mut iter = items.into_iter().peekable();
        if iter.peek().is_none() {
            return;
        }
        let key_hash = hash_key_16(ltx_key);
        let stride = self.slot_stride();
        let mut frame = Vec::with_capacity(stride);
        let mut inserted_any = false;

        for (start, page) in iter {
            if page.len() != self.page_size {
                continue;
            }
            let k = (ltx_key.to_string(), start);
            if self.index.contains_key(&k) {
                continue;
            }

            let encrypted_buf;
            let payload: &[u8] = if let Some(ref enc) = self.encryption_key {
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

            let slot = self.next_slot % self.max_slots;
            self.next_slot = self.next_slot.wrapping_add(1);

            if let Some(old_key) = self.slot_keys[slot].take() {
                self.index.remove(&old_key);
                self.evictions += 1;
            }

            let crc = slot_crc32(&key_hash, start, payload);
            frame.clear();
            frame.extend_from_slice(&key_hash);
            frame.extend_from_slice(&start.to_be_bytes());
            frame.extend_from_slice(&crc.to_be_bytes());
            frame.extend_from_slice(payload);

            let offset = (slot as u64) * (stride as u64);
            #[cfg(unix)]
            if self.file.write_all_at(&frame, offset).is_ok() {
                self.slot_keys[slot] = Some(k.clone());
                self.index.insert(k, slot);
                inserted_any = true;
                if self.persistent {
                    self.inserts_since_persist += 1;
                }
            }
        }

        if inserted_any && self.persistent && self.inserts_since_persist >= 128 {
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
}
