//! SQLite's rollback journals, statement journals and temp databases in Cloud VFS mode.
//!
//! A file lives in a plain `Vec` until it passes 32 MB, so an ordinary transaction makes no
//! syscall here. Past that the whole file moves to an unlinked file next to the dirty-page spill,
//! and RAM holds about 256 KB of it and 4 bytes per 4 KB block.
//!
//! Rules this module keeps:
//! - **No plaintext on disk.** SQLite opens temp files without a name, so the VFS cannot tell which
//!   database one belongs to. Every spill file is therefore encrypted (AES-256-GCM, like
//!   `DirtyPageBuffer`) with its own random key, which never leaves RAM.
//! - **An acknowledged write is never lost.** A write that fails (disk full) reports the error, and
//!   everything written before it stays readable.
//! - **Reads never write.** A rollback can read the whole journal back on a full disk.
//! - **No usable disk, no spill.** If the file cannot be created, or its directory is short of space
//!   or is itself memory (tmpfs), the data stays in RAM.

use std::cell::Cell;
use std::fs::File;
use std::io::{Error, Read, Result, Seek, SeekFrom, Write};
use std::path::Path;

use tracing::warn;

use crate::crypto::{AES_GCM_OVERHEAD, EncryptionKey};
use crate::dirty_buf::{
    DEFAULT_DIRTY_SPILL_PAGES, create_spill_file, decode_spill_bytes, encode_spill_bytes,
    should_spill_to_disk, spill_dir,
};
use crate::disk_cache::available_disk_bytes;

/// Plaintext bytes per encrypted unit: a temp database page, or about one journal record.
const BLOCK: usize = 4096;
/// Bytes one block takes on disk.
const SLOT: usize = BLOCK + AES_GCM_OVERHEAD;
const NO_BLOCK: usize = usize::MAX;

/// Test-only switches for files opened on the current thread. Production never sets them.
#[doc(hidden)]
#[derive(Debug, Clone, Copy)]
pub struct TempFileHooks {
    /// File size past which a file spills.
    pub spill_bytes: usize,
    /// Most blocks written with one syscall when they follow each other, as in a journal.
    pub run_blocks: usize,
    /// Writes to disk that succeed before it is "full".
    pub disk_full_after: Option<u32>,
    /// Mutant: throw blocks away instead of writing them out.
    pub drop_flushed_blocks: bool,
}

const NO_HOOKS: TempFileHooks = TempFileHooks {
    spill_bytes: DEFAULT_DIRTY_SPILL_PAGES * BLOCK,
    run_blocks: 64,
    disk_full_after: None,
    drop_flushed_blocks: false,
};

impl Default for TempFileHooks {
    fn default() -> Self {
        NO_HOOKS
    }
}

thread_local! {
    static HOOKS: Cell<TempFileHooks> = const { Cell::new(NO_HOOKS) };
    static SPILLS: Cell<u64> = const { Cell::new(0) };
}

#[doc(hidden)]
pub fn set_temp_file_hooks(hooks: TempFileHooks) {
    HOOKS.set(hooks);
}

/// Files spilled by the current thread since it started.
#[doc(hidden)]
pub fn temp_file_spills() -> u64 {
    SPILLS.get()
}

pub(crate) struct TempFile {
    ram: Vec<u8>,
    spill: Option<Spill>,
    /// Size at which the next move to disk is tried.
    spill_at: usize,
}

impl TempFile {
    pub fn new() -> Self {
        Self {
            ram: Vec::new(),
            spill: None,
            spill_at: HOOKS.get().spill_bytes,
        }
    }

    /// For `:memory:` databases, which asked for RAM.
    pub fn ram_only() -> Self {
        Self {
            spill_at: usize::MAX,
            ..Self::new()
        }
    }

    #[cfg(test)]
    pub fn ram_capacity(&self) -> usize {
        self.ram.capacity()
    }

    /// The disk loses everything it holds of this file.
    #[cfg(test)]
    pub fn wipe_spill(&self) {
        self.spill.as_ref().expect("spilled").file.set_len(0).unwrap();
    }

    pub fn len(&self) -> u64 {
        match &self.spill {
            Some(s) => s.len,
            None => self.ram.len() as u64,
        }
    }

    /// Copy the bytes at `offset` into `out` and return how many the file had.
    pub fn read(&mut self, offset: u64, out: &mut [u8]) -> Result<usize> {
        if let Some(s) = &mut self.spill {
            return s.read(offset, out);
        }
        let start = usize::try_from(offset).map_or(self.ram.len(), |o| o.min(self.ram.len()));
        let n = out.len().min(self.ram.len() - start);
        out[..n].copy_from_slice(&self.ram[start..start + n]);
        Ok(n)
    }

    pub fn write(&mut self, offset: u64, src: &[u8]) -> Result<()> {
        if let Some(s) = &mut self.spill {
            return s.write(offset, src);
        }
        let range = usize::try_from(offset)
            .ok()
            .and_then(|start| Some(start..start.checked_add(src.len())?))
            .ok_or_else(|| Error::other("temp file offset out of range"))?;
        if range.end > self.spill_at {
            self.try_spill(range.end);
            if let Some(s) = &mut self.spill {
                return s.write(offset, src);
            }
        }
        if self.ram.len() < range.end {
            self.ram.resize(range.end, 0);
        }
        self.ram[range].copy_from_slice(src);
        Ok(())
    }

    pub fn truncate(&mut self, size: u64) {
        if size == 0 {
            self.spill = None;
        }
        if let Some(s) = &mut self.spill {
            return s.truncate(size);
        }
        self.ram.truncate(usize::try_from(size).unwrap_or(usize::MAX));
        // Reclaim oversized heap allocations from large rollback journals / temp sorters so
        // pooled connections never pin dead `Vec` capacity in RSS forever.
        if self.ram.capacity() > 1024 * 1024 && self.ram.len() <= self.ram.capacity() / 4 {
            self.ram.shrink_to(self.ram.len().max(64 * 1024));
        }
    }

    /// Move the file to disk. When that is not possible it stays in RAM, as it is, and the next try
    /// comes once it has doubled.
    fn try_spill(&mut self, wanted: usize) {
        let dir = spill_dir();
        match Spill::create(&dir, &self.ram) {
            Ok(spill) => {
                self.spill = Some(spill);
                self.ram = Vec::new();
                SPILLS.set(SPILLS.get() + 1);
            }
            Err(e) => {
                self.spill_at = wanted.saturating_mul(2);
                warn!(
                    dir = %dir.display(),
                    bytes = wanted,
                    error = %e,
                    "SQLite journal or temp file stays in RAM: cannot spill it to disk"
                );
            }
        }
    }
}

/// Consecutive plaintext blocks in RAM.
#[derive(Default)]
struct Run {
    first: usize,
    data: Vec<u8>,
}

impl Run {
    fn end(&self) -> usize {
        self.first + self.data.len() / BLOCK
    }

    fn block(&mut self, index: usize) -> Option<&mut [u8]> {
        let at = index.checked_sub(self.first)? * BLOCK;
        self.data.get_mut(at..at + BLOCK)
    }
}

struct Spill {
    /// Already unlinked: the disk space goes back when this closes, even if the process is killed.
    file: File,
    key: EncryptionKey,
    len: u64,
    /// How often each block was written to disk; 0 means never, and reads as zeros. The count is
    /// part of the authenticated data, so an older copy of a block does not pass for the newest.
    versions: Vec<u32>,
    /// The blocks being written. They reach the disk when a write goes elsewhere or the run is full.
    dirty: Run,
    /// The last block read and its index. Separate from `dirty`, so that a read never has to write.
    clean: Vec<u8>,
    clean_index: usize,
    hooks: TempFileHooks,
}

impl Spill {
    fn create(dir: &Path, data: &[u8]) -> Result<Self> {
        if is_ram_backed(dir) {
            return Err(Error::other("the temp directory is itself in memory (tmpfs)"));
        }
        if let Some(avail) = available_disk_bytes(dir)
            && !should_spill_to_disk(data.len() as u64, avail)
        {
            return Err(Error::other(format!("only {avail} bytes free")));
        }
        let (file, path) = create_spill_file(dir)?;
        std::fs::remove_file(&path)?;
        let mut spill = Self {
            file,
            key: EncryptionKey::generate_random(),
            len: 0,
            versions: Vec::new(),
            dirty: Run::default(),
            clean: vec![0; BLOCK],
            clean_index: NO_BLOCK,
            hooks: HOOKS.get(),
        };
        spill.write(0, data)?;
        Ok(spill)
    }

    fn read(&mut self, offset: u64, out: &mut [u8]) -> Result<usize> {
        let n = self.len.saturating_sub(offset).min(out.len() as u64) as usize;
        let mut done = 0;
        while done < n {
            let (index, at) = locate(offset + done as u64);
            let take = (BLOCK - at).min(n - done);
            let block = match self.dirty.block(index) {
                Some(block) => block,
                None => {
                    if self.clean_index != index {
                        self.clean_index = NO_BLOCK;
                        load(&mut self.file, &self.key, &self.versions, index, &mut self.clean)?;
                        self.clean_index = index;
                    }
                    &mut self.clean
                }
            };
            out[done..done + take].copy_from_slice(&block[at..at + take]);
            done += take;
        }
        Ok(n)
    }

    fn write(&mut self, offset: u64, src: &[u8]) -> Result<()> {
        let end = offset
            .checked_add(src.len() as u64)
            .ok_or_else(|| Error::other("temp file offset out of range"))?;
        if offset > self.len {
            self.zero_past_len()?;
        }
        let mut done = 0;
        while done < src.len() {
            let (index, at) = locate(offset + done as u64);
            let take = (BLOCK - at).min(src.len() - done);
            let block = self.make_dirty(index, take == BLOCK)?;
            block[at..at + take].copy_from_slice(&src[done..done + take]);
            done += take;
        }
        self.len = self.len.max(end);
        Ok(())
    }

    fn truncate(&mut self, size: u64) {
        if size < self.len {
            self.len = size;
            let blocks = self.forget_past_len();
            // Only gives disk space back: forgotten blocks are never read again.
            let _ = self.file.set_len(blocks as u64 * SLOT as u64);
        }
    }

    /// Forget every block that lies wholly past the end, and return how many are left.
    fn forget_past_len(&mut self) -> usize {
        let blocks = self.len.div_ceil(BLOCK as u64) as usize;
        self.versions.truncate(blocks);
        self.dirty.data.truncate(blocks.saturating_sub(self.dirty.first) * BLOCK);
        if self.clean_index >= blocks {
            self.clean_index = NO_BLOCK;
        }
        blocks
    }

    /// A write is about to leave a gap after the end, which must read as zeros. A truncate or a
    /// failed write may have left old bytes there.
    fn zero_past_len(&mut self) -> Result<()> {
        let blocks = self.forget_past_len();
        let (_, at) = locate(self.len);
        if at != 0 {
            self.make_dirty(blocks - 1, false)?[at..].fill(0);
        }
        Ok(())
    }

    /// Make `index` a dirty block and return it. With `overwrite` the caller replaces all of it, so
    /// its old bytes are not read back.
    fn make_dirty(&mut self, index: usize, overwrite: bool) -> Result<&mut [u8]> {
        if self.dirty.block(index).is_none() {
            if index != self.dirty.end() || self.dirty.data.len() >= self.hooks.run_blocks * BLOCK {
                // On an error the run stays as it is: its bytes were acknowledged.
                self.flush()?;
                self.dirty.data.clear();
                self.dirty.first = index;
            }
            let len = self.dirty.data.len();
            self.dirty.data.resize(len + BLOCK, 0);
            if !overwrite
                && let Err(e) = load(&mut self.file, &self.key, &self.versions, index, &mut self.dirty.data[len..])
            {
                self.dirty.data.truncate(len);
                return Err(e);
            }
        }
        if self.clean_index == index {
            self.clean_index = NO_BLOCK;
        }
        self.dirty.block(index).ok_or_else(|| Error::other("temp file block lost"))
    }

    fn flush(&mut self) -> Result<()> {
        if self.dirty.data.is_empty() {
            return Ok(());
        }
        match &mut self.hooks.disk_full_after {
            Some(0) => return Err(std::io::ErrorKind::StorageFull.into()),
            Some(left) => *left -= 1,
            None => {}
        }
        if self.versions.len() < self.dirty.end() {
            self.versions.resize(self.dirty.end(), 0);
        }
        let start = self.dirty.first as u64 * SLOT as u64;
        let mut bytes = Vec::with_capacity(self.dirty.data.len() / BLOCK * SLOT);
        for (block, version) in self.dirty.data.chunks(BLOCK).zip(&self.versions[self.dirty.first..]) {
            let offset = start + bytes.len() as u64;
            bytes.extend(encode_spill_bytes(Some(&self.key), next_version(*version), offset, block)?);
        }
        if self.hooks.drop_flushed_blocks {
            return Ok(());
        }
        self.file.seek(SeekFrom::Start(start))?;
        self.file.write_all(&bytes)?;
        for version in &mut self.versions[self.dirty.first..self.dirty.end()] {
            *version = next_version(*version);
        }
        Ok(())
    }
}

/// Never 0, which means "not written".
fn next_version(version: u32) -> u32 {
    version.wrapping_add(1).max(1)
}

fn locate(offset: u64) -> (usize, usize) {
    ((offset / BLOCK as u64) as usize, (offset % BLOCK as u64) as usize)
}

/// Read block `index` from disk, or zeros if it was never written.
fn load(
    file: &mut File,
    key: &EncryptionKey,
    versions: &[u32],
    index: usize,
    out: &mut [u8],
) -> Result<()> {
    let version = versions.get(index).copied().unwrap_or(0);
    if version == 0 {
        out.fill(0);
        return Ok(());
    }
    let offset = index as u64 * SLOT as u64;
    let mut raw = vec![0; SLOT];
    file.seek(SeekFrom::Start(offset))?;
    file.read_exact(&mut raw)?;
    out.copy_from_slice(&decode_spill_bytes(Some(key), version, offset, raw)?);
    Ok(())
}

/// Whether files in `dir` are held in memory, where a spill saves nothing and can hit the size
/// limit of the mount.
#[cfg(target_os = "linux")]
fn is_ram_backed(dir: &Path) -> bool {
    use std::os::unix::ffi::OsStrExt;
    let Ok(path) = std::ffi::CString::new(dir.as_os_str().as_bytes()) else {
        return false;
    };
    let mut stat: libc::statfs = unsafe { std::mem::zeroed() };
    // SAFETY: `path` is NUL-terminated and `stat` is a valid out pointer.
    let known = unsafe { libc::statfs(path.as_ptr(), &mut stat) } == 0;
    known && [libc::TMPFS_MAGIC as u32, 0x8584_58f6 /* ramfs */].contains(&(stat.f_type as u32))
}

#[cfg(not(target_os = "linux"))]
fn is_ram_backed(_dir: &Path) -> bool {
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    const SPILL_AT: usize = 5 * BLOCK;

    /// Runs `f` with a small spill size, every block written on its own, and an optional full disk.
    fn with_hooks<T>(disk_full_after: Option<u32>, f: impl FnOnce() -> T) -> T {
        set_temp_file_hooks(TempFileHooks {
            spill_bytes: SPILL_AT,
            run_blocks: 1,
            disk_full_after,
            ..Default::default()
        });
        let out = f();
        set_temp_file_hooks(TempFileHooks::default());
        out
    }

    fn rng(seed: u64) -> impl FnMut(u64) -> u64 {
        let mut x = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
        move |below| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x % below
        }
    }

    /// What the file was before this module: a `Vec`.
    fn model_write(model: &mut Vec<u8>, at: usize, src: &[u8]) {
        if model.len() < at + src.len() {
            model.resize(at + src.len(), 0);
        }
        model[at..at + src.len()].copy_from_slice(src);
    }

    fn assert_same(file: &mut TempFile, model: &[u8], what: &str) {
        assert_eq!(file.len(), model.len() as u64, "{what}: length");
        let mut all = vec![0xEE; model.len() + 10];
        assert_eq!(file.read(0, &mut all).unwrap(), model.len(), "{what}: bytes read");
        assert!(all[..model.len()] == *model, "{what}: content differs");
    }

    #[test]
    fn random_reads_writes_and_truncates_match_a_vec() {
        with_hooks(None, || {
            for seed in 1..=12 {
                let run_blocks = [1, 3, 16][seed as usize % 3];
                set_temp_file_hooks(TempFileHooks { run_blocks, ..HOOKS.get() });
                let mut rnd = rng(seed);
                let (mut file, mut model) = (TempFile::new(), Vec::new());
                let mut spilled = 0;
                for step in 0..150u64 {
                    let what = format!("seed {seed} step {step}");
                    match rnd(20) {
                        0 => {
                            // Now and then to nothing, like a reused journal.
                            let size = rnd(3) * rnd(model.len() as u64 + 2);
                            file.truncate(size);
                            model.truncate(size as usize);
                        }
                        1..=5 => {
                            let at = rnd(model.len() as u64 + 5000);
                            let mut out = vec![0xEE; rnd(9000) as usize + 1];
                            let n = file.read(at, &mut out).unwrap();
                            let from = (at as usize).min(model.len());
                            let want = &model[from..(from + out.len()).min(model.len())];
                            assert!(out[..n] == *want, "{what}: read {at}+{}", out.len());
                        }
                        kind => {
                            let at = match kind {
                                6..=12 => model.len() as u64,                    // append
                                13 => model.len() as u64 + rnd(3 * BLOCK as u64), // leave a gap
                                14 => rnd(64),                                   // the header
                                _ => rnd(model.len() as u64 + 1),
                            };
                            let len = match rnd(60) {
                                0 => 80_000, // more than one run
                                n => [4, 28, 4096, 4104, 9000][n as usize % 5],
                            };
                            let src = vec![(step % 255) as u8 + 1; len];
                            file.write(at, &src).unwrap();
                            model_write(&mut model, at as usize, &src);
                        }
                    }
                    spilled += usize::from(file.spill.is_some());
                    if step % 30 == 0 {
                        assert_same(&mut file, &model, &what);
                    }
                }
                assert!(spilled > 20, "seed {seed} hardly spilled");
                assert_same(&mut file, &model, "end");
            }
        });
    }

    #[test]
    fn a_full_disk_fails_the_write_and_keeps_every_earlier_byte() {
        for full_after in [0, 3, 4, 5, 6, 7, 11, 17, 25] {
            with_hooks(Some(full_after), || {
                let mut rnd = rng(u64::from(full_after) + 1);
                let (mut file, mut model) = (TempFile::new(), Vec::new());
                let mut failed = 0;
                for step in 0..40u8 {
                    let at = match step % 7 {
                        3 => rnd(model.len() as u64 + 1),
                        5 => model.len() as u64 + rnd(6000), // a gap over what a failed write left
                        _ => model.len() as u64,
                    } as usize;
                    // Overwrites stay inside one block, so that a failed one changes nothing.
                    let len = if at < model.len() { (BLOCK - at % BLOCK).min(28) } else { 4104 };
                    let src = vec![step + 1; len];
                    match file.write(at as u64, &src) {
                        Ok(()) => model_write(&mut model, at, &src),
                        Err(e) => {
                            assert_eq!(e.kind(), std::io::ErrorKind::StorageFull);
                            failed += 1;
                        }
                    }
                    assert_same(&mut file, &model, &format!("full after {full_after}, step {step}"));
                }
                // The move itself writes 4 blocks. If the disk fills up there, the file is whole, in RAM.
                assert_eq!(failed == 0, full_after < 4, "full after {full_after}: {failed} failed");
                assert_eq!(file.spill.is_none(), full_after < 4);
            });
        }
    }

    #[test]
    fn spill_file_has_no_name_and_no_plaintext() {
        with_hooks(None, || {
            let secret = b"SECRET-customer-row-0123456789ab";
            let mut file = TempFile::new();
            for i in 0..40u64 {
                file.write(i * BLOCK as u64, &secret.repeat(BLOCK / secret.len())).unwrap();
            }
            let spill = file.spill.as_mut().expect("spilled");
            assert_eq!(file.ram.capacity(), 0, "the RAM copy is gone");
            #[cfg(unix)]
            {
                use std::os::unix::fs::MetadataExt;
                let meta = spill.file.metadata().unwrap();
                assert_eq!((meta.nlink(), meta.mode() & 0o777), (0, 0o600));
            }
            let mut disk = Vec::new();
            spill.file.seek(SeekFrom::Start(0)).unwrap();
            spill.file.read_to_end(&mut disk).unwrap();
            assert_eq!(disk.len(), 39 * SLOT, "all but the block still in RAM");
            assert!(!disk.windows(8).any(|w| *w == secret[..8]));
        });
    }

    #[test]
    fn a_damaged_or_outdated_block_is_an_error_not_data() {
        with_hooks(None, || {
            let mut file = TempFile::new();
            file.write(0, &vec![1; 10 * BLOCK]).unwrap();
            let mut old = vec![0; SLOT];
            let disk = |file: &mut TempFile, at: usize| {
                let mut f = file.spill.as_ref().unwrap().file.try_clone().unwrap();
                f.seek(SeekFrom::Start(at as u64)).unwrap();
                f
            };
            disk(&mut file, 2 * SLOT).read_exact(&mut old).unwrap();
            file.write(2 * BLOCK as u64, &[2; BLOCK]).unwrap();
            file.write(5 * BLOCK as u64, &[3; BLOCK]).unwrap(); // pushes block 2 out
            let mut out = [0; 16];
            assert_eq!(file.read(2 * BLOCK as u64, &mut out).unwrap(), 16);
            assert_eq!(out, [2; 16]);

            file.read(0, &mut out).unwrap(); // forget the RAM copy of block 2
            disk(&mut file, 2 * SLOT).write_all(&old).unwrap();
            assert!(file.read(2 * BLOCK as u64, &mut out).is_err(), "older version of the block");
            disk(&mut file, 3 * SLOT).write_all(&old).unwrap();
            assert!(file.read(3 * BLOCK as u64, &mut out).is_err(), "block from another place");
            file.read(8 * BLOCK as u64, &mut out).unwrap();
            assert_eq!(out, [1; 16], "the other blocks still read");
        });
    }

    #[test]
    fn small_and_memory_files_stay_in_ram() {
        with_hooks(None, || {
            let mut file = TempFile::new();
            file.write(0, &vec![7; SPILL_AT]).unwrap();
            assert!(file.spill.is_none());
            file.write(SPILL_AT as u64, &[7]).unwrap();
            assert!(file.spill.is_some());
            file.truncate(0);
            assert!(file.spill.is_none(), "an emptied file starts over in RAM");

            let mut memory = TempFile::ram_only();
            memory.write(0, &vec![7; 4 * SPILL_AT]).unwrap();
            assert!(memory.spill.is_none());
        });
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn unusable_directories_are_refused_before_anything_is_written() {
        let refused = |dir: &str| Spill::create(Path::new(dir), &[1; BLOCK]).err().map(|e| e.to_string());
        if is_ram_backed(Path::new("/dev/shm")) {
            assert!(refused("/dev/shm").unwrap().contains("tmpfs"));
        }
        assert!(refused("/nonexistent/litebucket").is_some());
        assert!(refused("/proc").is_some(), "read-only");
    }
}
