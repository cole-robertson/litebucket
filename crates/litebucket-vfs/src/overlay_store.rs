//! Durable, single-writer SQLite page deltas. The store has no base-file handle or
//! object-store capability. A missing page asks the caller to read the pin.
//!
//! LBO v1 starts with an immutable header followed by two alternating pairs of
//! sector-separated roots. Page transactions sync their descriptor and frames before
//! publishing both copies of the new root. Metadata-only roots carry the complete
//! command too, so one sync suffices even if the log suffix tears. Neither write
//! overwrites the prior generation. Recovery replays through the newest valid root,
//! ignoring any uncommitted suffix. Frame verification
//! is lazy on read and exhaustive (including old history) on explicit verify.
//!
//! Numbers are big endian. Each block has a CRC32C over its domain, file UUID, offset,
//! page number, and stored bytes. Encrypted blocks additionally authenticate the same
//! context with the existing AES-256-GCM codec. Headers, names and frames are all sealed.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crc::{CRC_32_ISCSI, Crc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::crypto::{AES_GCM_OVERHEAD, EncryptionKey};
use crate::dirty_buf::DirtyPageBuffer;
use crate::sync::Mutex;

const MAGIC: &[u8; 8] = b"LBO\0\0\0\0\x01";
const SECTOR: u64 = 4096;
// generation + end + inline length + JSON (a 255-byte name can double when escaped)
const ROOT_SIZE: usize = 576;
const MAX_HEADER: usize = 1024 * 1024;
const MAX_DESCRIPTOR: usize = 64 * 1024 * 1024;
const CRC: Crc<u32> = Crc::<u32>::new(&CRC_32_ISCSI);

fn invalid(msg: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg.into())
}

/// Immutable base identity and initial database geometry, persisted once at creation.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct OverlayHeader {
    pub source: String,
    pub base_identity: String,
    pub base_txid: u64,
    pub base_db_checksum: u64,
    pub page_size: u32,
    pub db_size_pages: u32,
    #[serde(default)]
    pub metadata: BTreeMap<String, String>,
}

impl OverlayHeader {
    fn validate(&self) -> io::Result<()> {
        if self.source.is_empty()
            || !(512..=65536).contains(&self.page_size)
            || !self.page_size.is_power_of_two()
        {
            return Err(invalid("invalid overlay source or SQLite page size"));
        }
        Ok(())
    }
}

/// Transaction boundary between a SQLite pager and its durable page delta.
/// All page numbers are one-based. None means read the immutable base.
pub trait OverlayPageStore {
    fn header(&self) -> &OverlayHeader;
    fn db_size_pages(&self) -> u32;
    fn dirty_pages(&self) -> BTreeSet<u32>;
    fn read_page(&self, pgno: u32) -> io::Result<Option<Vec<u8>>>;
    fn commit(&mut self, db_size_pages: u32, pages: &BTreeMap<u32, Vec<u8>>) -> io::Result<()>;
}

#[derive(Serialize, Deserialize)]
enum Action {
    Write { size: u32, pages: Vec<u32> },
    Checkpoint(String),
    Rewind(String),
    Reset,
}

impl Action {
    fn pages(&self) -> &[u32] {
        match self {
            Self::Write { pages, .. } => pages,
            _ => &[],
        }
    }
}

#[derive(Clone)]
struct View {
    // Only pages <= inherited can fall through to the base. Shrink followed by
    // extension must never resurrect bytes from the pre-truncate database.
    inherited: u32,
    size: u32,
    frames: Arc<BTreeMap<u32, u64>>,
}

impl View {
    fn base(size: u32) -> Self {
        Self {
            inherited: size,
            size,
            frames: Arc::default(),
        }
    }

    fn dirty(&self) -> BTreeSet<u32> {
        let mut pages = self.frames.keys().copied().collect::<BTreeSet<_>>();
        if self.inherited < self.size {
            pages.extend(self.inherited + 1..=self.size);
        }
        pages
    }
}

struct History {
    base_size: u32,
    head: View,
    checkpoints: BTreeMap<String, View>,
    redo: Option<(u64, Vec<u8>)>,
}

impl History {
    fn new(size: u32) -> Self {
        Self {
            base_size: size,
            head: View::base(size),
            checkpoints: BTreeMap::new(),
            redo: None,
        }
    }

    fn view(&self, name: &str) -> io::Result<&View> {
        self.checkpoints
            .get(name)
            .ok_or_else(|| invalid("unknown overlay checkpoint"))
    }

    fn validate(&self, action: &Action) -> io::Result<()> {
        match action {
            Action::Write { size, pages } => {
                if pages.first() == Some(&0)
                    || pages.last().is_some_and(|last| last > size)
                    || pages.windows(2).any(|pair| pair[0] >= pair[1])
                {
                    return Err(invalid("invalid or unsorted overlay page numbers"));
                }
            }
            Action::Checkpoint(name) => {
                if name.trim().is_empty() || name.len() > 255 || name.chars().any(char::is_control)
                {
                    return Err(invalid("invalid overlay checkpoint name"));
                }
                if self.checkpoints.contains_key(name) {
                    return Err(invalid("overlay checkpoint already exists"));
                }
            }
            Action::Rewind(name) => {
                self.view(name)?;
            }
            Action::Reset => {}
        }
        Ok(())
    }

    // Called only after validation and successful publication, or during replay.
    fn apply(&mut self, action: Action, mut offset: u64, stride: u64) {
        match action {
            Action::Write { size, pages } => {
                let frames = Arc::make_mut(&mut self.head.frames);
                if size < self.head.size {
                    frames.split_off(&(size + 1));
                    self.head.inherited = self.head.inherited.min(size);
                }
                self.head.size = size;
                for pgno in pages {
                    frames.insert(pgno, offset);
                    offset += stride;
                }
            }
            Action::Checkpoint(name) => {
                self.checkpoints.insert(name, self.head.clone());
            }
            Action::Rewind(name) => self.head = self.checkpoints[&name].clone(),
            Action::Reset => self.head = View::base(self.base_size),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Root {
    generation: u64,
    end: u64,
}

impl Root {
    fn slots(self) -> [u64; 2] {
        let first = (self.generation & 1) * 2;
        [first, first + 1]
    }
}

struct Format {
    id: [u8; 16],
    key: Option<EncryptionKey>,
    slot0: u64,
}

impl Format {
    fn overhead(&self) -> usize {
        4 + if self.key.is_some() {
            AES_GCM_OVERHEAD
        } else {
            0
        }
    }

    fn aad(&self, kind: u8, offset: u64, pgno: u32) -> [u8; 37] {
        let mut aad = [0; 37];
        aad[..8].copy_from_slice(MAGIC);
        aad[8..24].copy_from_slice(&self.id);
        aad[24] = kind;
        aad[25..33].copy_from_slice(&offset.to_be_bytes());
        aad[33..].copy_from_slice(&pgno.to_be_bytes());
        aad
    }

    fn crc(aad: &[u8], data: &[u8]) -> [u8; 4] {
        let mut digest = CRC.digest();
        digest.update(aad);
        digest.update(data);
        digest.finalize().to_be_bytes()
    }

    fn encode(&self, kind: u8, offset: u64, pgno: u32, bytes: &[u8]) -> io::Result<Vec<u8>> {
        let aad = self.aad(kind, offset, pgno);
        let mut block = match &self.key {
            Some(key) => key.encrypt_aead(&aad, bytes).map_err(invalid)?,
            None => bytes.to_vec(),
        };
        block.extend_from_slice(&Self::crc(&aad, &block));
        Ok(block)
    }

    // Only slots can tolerate a torn CRC. AEAD failures are always fatal.
    fn decode(
        &self,
        kind: u8,
        offset: u64,
        pgno: u32,
        mut block: Vec<u8>,
    ) -> io::Result<Option<Vec<u8>>> {
        let aad = self.aad(kind, offset, pgno);
        let len = block
            .len()
            .checked_sub(4)
            .ok_or_else(|| invalid("short overlay block"))?;
        if Self::crc(&aad, &block[..len]) != block[len..] {
            return Ok(None);
        }
        block.truncate(len);
        match &self.key {
            Some(key) => key.decrypt_aead(&aad, &block).map(Some).map_err(invalid),
            None => Ok(Some(block)),
        }
    }

    fn write_record(
        &self,
        f: &mut File,
        kind: u8,
        position: u64,
        bytes: &[u8],
        limit: usize,
    ) -> io::Result<u64> {
        if bytes.len() > limit {
            return Err(invalid("overlay metadata exceeds format limit"));
        }
        let block = self.encode(kind, position, 0, bytes)?;
        f.seek(SeekFrom::Start(position))?;
        f.write_all(&(block.len() as u32).to_be_bytes())?;
        f.write_all(&block)?;
        Ok(position + 4 + block.len() as u64)
    }

    fn read_record(
        &self,
        f: &mut File,
        kind: u8,
        position: u64,
        limit: usize,
        end: u64,
    ) -> io::Result<(Vec<u8>, u64)> {
        let mut len = [0; 4];
        f.seek(SeekFrom::Start(position))?;
        f.read_exact(&mut len)?;
        let len = u32::from_be_bytes(len) as usize;
        if len < self.overhead()
            || len > limit + self.overhead()
            || end.saturating_sub(position) < len as u64 + 4
        {
            return Err(invalid("invalid overlay metadata length"));
        }
        let mut bytes = vec![0; len];
        f.read_exact(&mut bytes)?;
        let data = self
            .decode(kind, position, 0, bytes)?
            .ok_or_else(|| invalid("overlay metadata CRC32C mismatch"))?;
        Ok((data, position + 4 + len as u64))
    }

    fn slot(&self, index: u64) -> u64 {
        self.slot0 + index * SECTOR
    }

    fn write_root(&self, f: &mut File, root: Root, inline: &[u8]) -> io::Result<()> {
        if inline.len() > ROOT_SIZE - 18 {
            return Err(invalid("oversized inline action"));
        }
        let mut bytes = [0; ROOT_SIZE];
        bytes[..8].copy_from_slice(&root.generation.to_be_bytes());
        bytes[8..16].copy_from_slice(&root.end.to_be_bytes());
        bytes[16..18].copy_from_slice(&(inline.len() as u16).to_be_bytes());
        bytes[18..18 + inline.len()].copy_from_slice(inline);
        for slot in root.slots() {
            let offset = self.slot(slot);
            let block = self.encode(b'S', offset, 0, &bytes)?;
            f.seek(SeekFrom::Start(offset))?;
            f.write_all(&block)?;
        }
        f.sync_data()
    }

    fn read_root(&self, f: &mut File) -> io::Result<(Root, Vec<u8>)> {
        let mut latest: Option<(Root, Vec<u8>)> = None;
        for slot in 0..4 {
            let offset = self.slot(slot);
            let mut block = vec![0; ROOT_SIZE + self.overhead()];
            f.seek(SeekFrom::Start(offset))?;
            f.read_exact(&mut block)?;
            if let Some(bytes) = self.decode(b'S', offset, 0, block)? {
                let root = Root {
                    generation: u64::from_be_bytes(bytes[..8].try_into().unwrap()),
                    end: u64::from_be_bytes(bytes[8..16].try_into().unwrap()),
                };
                let len = u16::from_be_bytes(bytes[16..18].try_into().unwrap()) as usize;
                if !root.slots().contains(&slot) || root.end < self.start() || len > ROOT_SIZE - 18
                {
                    return Err(invalid("invalid overlay root"));
                }
                let inline = &bytes[18..18 + len];
                if let Some((prior, backup)) = &latest
                    && prior.generation == root.generation
                    && (prior != &root || backup != inline)
                {
                    return Err(invalid("contradictory overlay roots"));
                }
                if latest
                    .as_ref()
                    .is_none_or(|(prior, _)| prior.generation < root.generation)
                {
                    latest = Some((root, inline.to_vec()));
                }
            }
        }
        let (root, inline) = latest.ok_or_else(|| invalid("no valid overlay publication slots"))?;
        let minimum = if inline.is_empty() {
            root.end
        } else {
            root.end
                .checked_sub(4 + self.overhead() as u64 + inline.len() as u64)
                .ok_or_else(|| invalid("invalid inline boundary"))?
                .saturating_sub(SECTOR - 1)
        };
        if minimum > f.metadata()?.len() {
            return Err(invalid("invalid published overlay extent"));
        }
        Ok((root, inline))
    }

    fn start(&self) -> u64 {
        self.slot0 + 4 * SECTOR
    }

    fn read_frame(&self, f: &mut File, pgno: u32, offset: u64, size: u32) -> io::Result<Vec<u8>> {
        let mut block = vec![0; size as usize + self.overhead()];
        f.seek(SeekFrom::Start(offset))?;
        f.read_exact(&mut block)?;
        self.decode(b'P', offset, pgno, block)?
            .ok_or_else(|| invalid(format!("overlay page {pgno} CRC32C mismatch")))
    }

    fn replay(
        &self,
        f: &mut File,
        header: &OverlayHeader,
        root: Root,
        inline: &[u8],
        verify: bool,
    ) -> io::Result<History> {
        let stride = u64::from(header.page_size) + self.overhead() as u64;
        let mut history = History::new(header.db_size_pages);
        let mut end = self.start();
        for generation in 1..=root.generation {
            let position = end.next_multiple_of(SECTOR);
            let action;
            let offset;
            if generation == root.generation && !inline.is_empty() {
                // The latest metadata root is self-contained. A crash can
                // persist either mirror before the matching log record.
                action = serde_json::from_slice(inline)?;
                if matches!(action, Action::Write { .. }) {
                    return Err(invalid("page write cannot be published inline"));
                }
                offset = position + 4 + self.overhead() as u64 + inline.len() as u64;
                if offset != root.end || end > f.metadata()?.len() {
                    return Err(invalid("invalid metadata boundary"));
                }
                if !self
                    .read_record(f, b'T', position, MAX_DESCRIPTOR, root.end)
                    .is_ok_and(|(bytes, _)| bytes == inline)
                {
                    history.redo = Some((position, inline.to_vec()));
                }
            } else {
                let (bytes, next) =
                    self.read_record(f, b'T', position, MAX_DESCRIPTOR, root.end)?;
                action = serde_json::from_slice(&bytes)?;
                offset = next;
            }
            history.validate(&action)?;
            let len = stride * action.pages().len() as u64;
            if len > root.end - offset {
                return Err(invalid("published overlay page frame is incomplete"));
            }
            if verify {
                for (i, &pgno) in action.pages().iter().enumerate() {
                    self.read_frame(f, pgno, offset + stride * i as u64, header.page_size)?;
                }
            }
            history.apply(action, offset, stride);
            end = offset + len;
        }
        if end != root.end {
            return Err(invalid("overlay publication boundary mismatch"));
        }
        Ok(history)
    }

    fn open(f: &mut File, key: Option<EncryptionKey>) -> io::Result<(Self, OverlayHeader)> {
        let mut prefix = [0; 25];
        f.rewind()?;
        f.read_exact(&mut prefix)?;
        if &prefix[..8] != MAGIC {
            return Err(invalid("unknown overlay magic or format version"));
        }
        if prefix[8] != u8::from(key.is_some()) {
            return Err(invalid("overlay encryption mode and supplied key disagree"));
        }
        let mut format = Self {
            id: prefix[9..].try_into().unwrap(),
            key,
            slot0: 0,
        };
        let (bytes, end) = format.read_record(f, b'H', 25, MAX_HEADER, f.metadata()?.len())?;
        let header: OverlayHeader = serde_json::from_slice(&bytes)?;
        header.validate()?;
        format.slot0 = end.next_multiple_of(SECTOR);
        Ok((format, header))
    }
}

/// If this process starts another program, the child has a copy of all open files until that program runs, and holds their locks with it. So an
/// overlay that nobody uses any more can still be locked for a moment.
fn lock(f: &File) -> Result<(), TryLockError> {
    let until = Instant::now() + Duration::from_millis(200);
    loop {
        match f.try_lock() {
            Err(TryLockError::WouldBlock) if Instant::now() < until => std::thread::sleep(Duration::from_millis(2)),
            done => return done,
        }
    }
}

fn private_file(path: &Path, create: bool) -> io::Result<File> {
    let mut options = OpenOptions::new();
    options.read(true).write(true).create_new(create);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    let f = options.open(path)?;
    lock(&f)?;
    let meta = f.metadata()?;
    if !meta.is_file() {
        return Err(invalid("overlay must be a regular file"));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        // SAFETY: geteuid takes no pointers and cannot fail.
        if meta.uid() != unsafe { libc::geteuid() }
            || meta.mode() & 0o777 != 0o600
            || meta.nlink() != 1
        {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "overlay must be private, owned by this user, mode 0600, without hard links",
            ));
        }
        // If GC replaced the file after open but before try_lock, refuse the stale inode.
        check_inode(&meta, path)?;
    }
    Ok(f)
}

#[cfg(unix)]
fn check_inode(locked: &fs::Metadata, path: &Path) -> io::Result<()> {
    use std::os::unix::fs::MetadataExt;
    let current = fs::symlink_metadata(path)?;
    if (locked.dev(), locked.ino()) != (current.dev(), current.ino()) {
        return Err(invalid("overlay was replaced while locked"));
    }
    Ok(())
}

fn sync_parent(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    File::open(
        path.parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new(".")),
    )?
    .sync_all()?;
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

/// An exclusively locked .lbo file. Dropping this value releases its OS lock.
pub struct OverlayStore {
    path: PathBuf,
    file: Mutex<File>,
    format: Format,
    header: OverlayHeader,
    root: Root,
    history: History,
    needs_open_barrier: bool,
    uncertain: bool,
}

impl OverlayStore {
    /// Creates a new private overlay. Never overwrites another file.
    pub fn create(
        path: impl AsRef<Path>,
        header: OverlayHeader,
        key: Option<EncryptionKey>,
    ) -> io::Result<Self> {
        Self::build(path.as_ref(), header, key, |_| Ok(()))
    }

    fn build(
        path: &Path,
        header: OverlayHeader,
        key: Option<EncryptionKey>,
        populate: impl FnOnce(&mut Self) -> io::Result<()>,
    ) -> io::Result<Self> {
        let path = &std::path::absolute(path)?;
        header.validate()?;
        let temp = path.with_file_name(format!(".lbo-{}.tmp", Uuid::new_v4()));
        let mut file = private_file(&temp, true)?;
        let result: io::Result<Self> = (|| {
            let mut format = Format {
                id: *Uuid::new_v4().as_bytes(),
                key,
                slot0: 0,
            };
            file.write_all(MAGIC)?;
            file.write_all(&[u8::from(format.key.is_some())])?;
            file.write_all(&format.id)?;
            let end = format.write_record(
                &mut file,
                b'H',
                25,
                &serde_json::to_vec(&header)?,
                MAX_HEADER,
            )?;
            format.slot0 = end.next_multiple_of(SECTOR);
            let root = Root {
                generation: 0,
                end: format.start(),
            };
            file.set_len(root.end)?;
            format.write_root(&mut file, root, &[])?;
            file.sync_all()?;
            let history = History::new(header.db_size_pages);
            let mut store = Self {
                path: path.to_owned(),
                file: Mutex::new(file),
                format,
                header,
                root,
                history,
                needs_open_barrier: false,
                uncertain: false,
            };
            populate(&mut store)?;
            fs::hard_link(&temp, path)?;
            Ok(store)
        })();
        let removed = fs::remove_file(&temp);
        let store = result?;
        removed?;
        sync_parent(path)?;
        Ok(store)
    }

    /// Mount an existing file without reading any base pages or frame payloads.
    pub fn open(path: impl AsRef<Path>, key: Option<EncryptionKey>) -> io::Result<Self> {
        let path = std::path::absolute(path)?;
        let mut file = private_file(&path, false)?;
        let (format, header) = Format::open(&mut file, key)?;
        let (root, inline) = format.read_root(&mut file)?;
        let history = format.replay(&mut file, &header, root, &inline, false)?;
        Ok(Self {
            path,
            file: Mutex::new(file),
            format,
            header,
            root,
            history,
            needs_open_barrier: true,
            uncertain: false,
        })
    }

    pub fn header(&self) -> &OverlayHeader {
        &self.header
    }
    pub fn db_size_pages(&self) -> u32 {
        self.history.head.size
    }
    pub fn file_size(&self) -> io::Result<u64> {
        Ok(self.file.lock().metadata()?.len())
    }
    pub fn checkpoints(&self) -> Vec<String> {
        self.history.checkpoints.keys().cloned().collect()
    }

    /// Dirty pages still present in the current database (for publishing).
    pub fn dirty_pages(&self) -> BTreeSet<u32> {
        self.history.head.dirty()
    }

    /// Includes deleted tail pages for logical diff scope computation.
    pub fn modified_pages(&self) -> BTreeSet<u32> {
        let mut modified = self.dirty_pages();
        if self.db_size_pages() < self.header.db_size_pages {
            modified.extend(self.db_size_pages() + 1..=self.header.db_size_pages);
        }
        modified
    }

    fn check_health(&self) -> io::Result<()> {
        if self.uncertain {
            return Err(io::Error::other(
                "overlay publication failed, reopen before continuing",
            ));
        }
        Ok(())
    }

    pub fn read_page(&self, pgno: u32) -> io::Result<Option<Vec<u8>>> {
        self.check_health()?;
        let view = &self.history.head;
        if pgno == 0 || pgno > view.size {
            return Err(invalid("page outside overlay database"));
        }
        if let Some(&offset) = view.frames.get(&pgno) {
            return self
                .format
                .read_frame(&mut self.file.lock(), pgno, offset, self.header.page_size)
                .map(Some);
        }
        Ok((pgno > view.inherited).then(|| vec![0; self.header.page_size as usize]))
    }

    fn append(
        &mut self,
        action: Action,
        mut read: impl FnMut(u32) -> io::Result<Vec<u8>>,
    ) -> io::Result<()> {
        self.check_health()?;
        self.history.validate(&action)?;
        let f = self.file.get_mut();
        if let Some((position, bytes)) = &self.history.redo {
            // A subsequent root will depend on this record being durable.
            self.format
                .write_record(f, b'T', *position, bytes, MAX_DESCRIPTOR)?;
        }
        if self.needs_open_barrier {
            // A previous writer may have died after write(2) but before sync.
            // Force its selected root and any repairs before reusing the older pair.
            f.sync_data()?;
            self.history.redo = None;
            self.needs_open_barrier = false;
        }
        let descriptor = serde_json::to_vec(&action)?;
        let offset = self.format.write_record(
            f,
            b'T',
            self.root.end.next_multiple_of(SECTOR),
            &descriptor,
            MAX_DESCRIPTOR,
        )?;
        let stride = self.header.page_size as u64 + self.format.overhead() as u64;
        let mut end = offset;
        for &pgno in action.pages() {
            let page = read(pgno)?;
            if page.len() != self.header.page_size as usize {
                return Err(invalid("overlay page size mismatch"));
            }
            f.write_all(&self.format.encode(b'P', end, pgno, &page)?)?;
            end += stride;
        }
        let inline = if matches!(action, Action::Write { .. }) {
            f.sync_data()?;
            &[][..]
        } else {
            descriptor.as_slice()
        };
        let root = Root {
            generation: self.root.generation + 1,
            end,
        };
        // Once the slot write starts an EIO is ambiguous. Do not allow a retry
        // to overwrite a possibly committed transaction before recovery.
        self.uncertain = true;
        self.format.write_root(f, root, inline)?;
        self.root = root;
        self.history.apply(action, offset, stride);
        self.uncertain = false;
        Ok(())
    }

    /// Commit a complete SQLite transaction, including its final database length.
    pub fn commit(&mut self, db_size_pages: u32, pages: &BTreeMap<u32, Vec<u8>>) -> io::Result<()> {
        let action = Action::Write {
            size: db_size_pages,
            pages: pages.keys().copied().collect(),
        };
        self.append(action, |pgno| Ok(pages[&pgno].clone()))
    }

    // Stream large dirty transactions from DirtyPageBuffer's authenticated spill.
    pub(crate) fn commit_dirty(
        &mut self,
        db_size_pages: u32,
        dirty: &mut DirtyPageBuffer,
    ) -> io::Result<()> {
        let action = Action::Write {
            size: db_size_pages,
            pages: dirty.dirty_pgnos(),
        };
        self.append(action, |pgno| {
            dirty
                .get(pgno)?
                .ok_or_else(|| invalid("missing dirty overlay page"))
        })
    }

    fn metadata_commit(&mut self, action: Action) -> io::Result<()> {
        self.append(action, |_| {
            Err(invalid("unexpected overlay page in metadata transaction"))
        })
    }

    /// Preserve an immutable named view. Only a name is appended to the log.
    pub fn checkpoint(&mut self, name: &str) -> io::Result<()> {
        self.metadata_commit(Action::Checkpoint(name.to_owned()))
    }

    pub fn rewind(&mut self, name: &str) -> io::Result<()> {
        self.metadata_commit(Action::Rewind(name.to_owned()))
    }

    /// Restore the pinned base. Named checkpoints remain available.
    pub fn reset(&mut self) -> io::Result<()> {
        self.metadata_commit(Action::Reset)
    }

    /// Verify the header, publication boundary, and every committed page in history.
    pub fn verify(&self) -> io::Result<()> {
        self.check_health()?;
        let mut f = self.file.lock();
        let (format, header) = Format::open(&mut f, self.format.key.clone())?;
        let (root, inline) = format.read_root(&mut f)?;
        if header != self.header || format.id != self.format.id || root != self.root {
            return Err(invalid(
                "overlay identity or publication changed while mounted",
            ));
        }
        format.replay(&mut f, &header, self.root, &inline, true)?;
        Ok(())
    }

    // Start with an empty view, reproduce any historical truncation, and copy
    // only surviving physical frames. No access to the base or shared L2 needed.
    fn copy_view(&self, dest: &mut Self, view: &View) -> io::Result<()> {
        if view.inherited < self.header.db_size_pages {
            dest.commit(view.inherited, &BTreeMap::new())?;
        }
        if view.frames.is_empty() && view.size == view.inherited {
            return Ok(());
        }
        let action = Action::Write {
            size: view.size,
            pages: view.frames.keys().copied().collect(),
        };
        dest.append(action, |pgno| {
            self.format.read_frame(
                &mut self.file.lock(),
                pgno,
                view.frames[&pgno],
                self.header.page_size,
            )
        })
    }

    /// Create an independent overlay from the current state or a named checkpoint.
    pub fn fork(&self, path: impl AsRef<Path>, checkpoint: Option<&str>) -> io::Result<Self> {
        self.check_health()?;
        let view = match checkpoint {
            Some(name) => self.history.view(name)?,
            None => &self.history.head,
        };
        Self::build(
            path.as_ref(),
            self.header.clone(),
            self.format.key.clone(),
            |dest| self.copy_view(dest, view),
        )
    }

    /// Compact live checkpoints and head under a new file UUID, then atomically
    /// replace the locked file. Keep the original if compaction would grow it.
    pub fn gc(&mut self) -> io::Result<()> {
        self.verify()?;
        // Forking each checkpoint into a compact file can cost more than the
        // shared history. Skip it if the frames alone would exceed the old file.
        let frame_count = self
            .history
            .checkpoints
            .values()
            .chain(std::iter::once(&self.history.head))
            .map(|view| view.frames.len() as u64)
            .sum::<u64>();
        let stride = self.header.page_size as u64 + self.format.overhead() as u64;
        if frame_count.saturating_mul(stride) >= self.file_size()? {
            return Ok(());
        }
        let temp = self
            .path
            .with_file_name(format!(".lbo-{}.gc", Uuid::new_v4()));
        let mut compact = Self::build(
            &temp,
            self.header.clone(),
            self.format.key.clone(),
            |dest| {
                for (name, view) in &self.history.checkpoints {
                    self.copy_view(dest, view)?;
                    dest.checkpoint(name)?;
                    dest.reset()?;
                }
                self.copy_view(dest, &self.history.head)
            },
        )?;
        let result = (|| {
            compact.verify()?;
            if compact.file_size()? < self.file_size()? {
                #[cfg(unix)]
                {
                    check_inode(&self.file.get_mut().metadata()?, &self.path)?;
                    check_inode(&compact.file.get_mut().metadata()?, &temp)?;
                }
                fs::rename(&temp, &self.path)?;
                compact.path.clone_from(&self.path);
                *self = compact;
                sync_parent(&self.path)?;
            } else {
                fs::remove_file(&temp)?;
            }
            Ok(())
        })();
        if result.is_err() {
            let _ = fs::remove_file(&temp);
        }
        result
    }
}

impl OverlayPageStore for OverlayStore {
    fn header(&self) -> &OverlayHeader {
        self.header()
    }
    fn db_size_pages(&self) -> u32 {
        self.db_size_pages()
    }
    fn dirty_pages(&self) -> BTreeSet<u32> {
        self.dirty_pages()
    }
    fn read_page(&self, pgno: u32) -> io::Result<Option<Vec<u8>>> {
        self.read_page(pgno)
    }
    fn commit(&mut self, db_size_pages: u32, pages: &BTreeMap<u32, Vec<u8>>) -> io::Result<()> {
        self.commit(db_size_pages, pages)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Dir(PathBuf);
    impl Dir {
        fn new() -> Self {
            let path = std::env::temp_dir().join(format!("lbo-{}", Uuid::new_v4()));
            fs::create_dir(&path).unwrap();
            Self(path)
        }
        fn path(&self) -> PathBuf {
            self.0.join("test.lbo")
        }
    }
    impl Drop for Dir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
    fn header() -> OverlayHeader {
        OverlayHeader {
            source: "litebucket://sensitive/prefix".into(),
            base_identity: "endpoint-id".into(),
            base_txid: 42,
            base_db_checksum: 43,
            db_size_pages: 9,
            page_size: 4096,
            metadata: BTreeMap::from([("branch".into(), "some-branch".into())]),
        }
    }
    fn page(n: u8) -> Vec<u8> {
        vec![n; 4096]
    }
    fn write(store: &mut dyn OverlayPageStore, n: u8) {
        store
            .commit(9, &BTreeMap::from([(2, page(n)), (5, page(n + 1))]))
            .unwrap();
    }

    #[test]
    fn encrypted_tree_fork_truncate_regrow_gc_and_restart() -> io::Result<()> {
        let dir = Dir::new();
        let path = dir.path();
        let key = Some(EncryptionKey::from_bytes([32; 32]));
        let mut store = OverlayStore::create(&path, header(), key.clone())?;
        assert!(store.dirty_pages().is_empty());
        assert_eq!(store.read_page(1)?, None);
        write(&mut store, 3);
        store.checkpoint("left")?;
        assert!(store.checkpoint("left").is_err());
        assert!(store.rewind("absent").is_err());
        write(&mut store, 10);
        store.checkpoint("right")?;
        store.rewind("left")?;
        assert_eq!(store.read_page(5)?, Some(page(4)));
        store.commit(3, &BTreeMap::new())?;
        assert_eq!(
            store.modified_pages(),
            BTreeSet::from([2, 4, 5, 6, 7, 8, 9])
        );
        store.commit(9, &BTreeMap::new())?;
        assert_eq!(store.read_page(5)?, Some(page(0)));
        assert_eq!(store.read_page(9)?, Some(page(0)));
        store.checkpoint("regrown")?;
        let mut fork = store.fork(dir.0.join("fork.lbo"), Some("right"))?;
        assert_eq!(fork.read_page(2)?, Some(page(10)));
        assert!(fork.checkpoints().is_empty());
        write(&mut fork, 15);
        store.rewind("right")?;
        assert_eq!(store.read_page(2)?, Some(page(10)));
        for n in 1..=16 {
            write(&mut store, n);
        }
        store.reset()?;
        let before = store.file_size()?;
        store.gc()?;
        assert!(store.file_size()? < before);
        assert!(OverlayStore::open(&path, key.clone()).is_err());
        assert_eq!(fork.read_page(2)?, Some(page(15)));
        drop(store);
        assert!(OverlayStore::open(&path, None).is_err());
        assert!(OverlayStore::open(&path, Some(EncryptionKey::from_bytes([1; 32]))).is_err());
        let bytes = fs::read(&path)?;
        for secret in [b"sensitive".as_slice(), b"regrown", &[3; 32]] {
            assert!(!bytes.windows(secret.len()).any(|window| window == secret));
        }
        let mut store = OverlayStore::open(&path, key)?;
        assert_eq!(store.header(), &header());
        assert_eq!(store.read_page(2)?, None);
        store.rewind("left")?;
        assert_eq!(store.read_page(2)?, Some(page(3)));
        store.rewind("regrown")?;
        assert_eq!(store.read_page(5)?, Some(page(0)));
        store.rewind("right")?;
        assert_eq!(store.read_page(5)?, Some(page(11)));
        store.verify()
    }

    #[test]
    fn save_states_are_metadata_only() -> io::Result<()> {
        use std::time::Instant;

        let dir = Dir::new();
        let mut h = header();
        h.db_size_pages = 2_621_440; // A synthetic 10 GiB pin. No base data is needed.
        let mut store = OverlayStore::create(dir.path(), h.clone(), None)?;
        store.commit(
            h.db_size_pages,
            &BTreeMap::from([(1, page(2)), (99, page(4)), (2_500_000, page(7))]),
        )?;
        let size = store.file_size()?;
        assert!(size < 36 * 1024);
        let mut times = [Vec::new(), Vec::new(), Vec::new()];
        for i in 0..21 {
            let name = format!("checkpoint-{i}");
            let start = Instant::now();
            store.checkpoint(&name)?;
            times[0].push(start.elapsed());
            let start = Instant::now();
            store.reset()?;
            times[1].push(start.elapsed());
            let start = Instant::now();
            store.rewind(&name)?;
            times[2].push(start.elapsed());
        }
        assert_eq!(store.dirty_pages(), BTreeSet::from([1, 99, 2_500_000]));
        assert!(store.file_size()? - size <= 63 * SECTOR + 256);
        let medians = times.map(|mut samples| {
            samples.sort_unstable();
            samples[samples.len() / 2]
        });
        eprintln!("3-page delta {size} B, 21 samples, median checkpoint/reset/rewind {medians:?}");
        Ok(())
    }

    #[test]
    fn crash_matrix_publishes_only_complete_writes_checkpoints_and_rewinds() -> io::Result<()> {
        // Reconstruct crashes at deterministic cut points on both sides of the
        // descriptor/frame sync, including every byte of the publication slot.
        for key in [None, Some(EncryptionKey::from_bytes([5; 32]))] {
            let dir = Dir::new();
            let path = dir.path();
            let mut store = OverlayStore::create(&path, header(), key.clone())?;
            write(&mut store, 11);
            for step in 0..4 {
                let old = fs::read(&path)?;
                let before = store.root;
                let old_pages = (
                    store.read_page(2)?,
                    store.read_page(5)?,
                    store.checkpoints(),
                );
                match step {
                    0 => store.checkpoint("save")?,
                    1 => write(&mut store, 22),
                    2 => store.rewind("save")?,
                    _ => store.reset()?,
                }
                let after = store.root;
                let new_pages = (
                    store.read_page(2)?,
                    store.read_page(5)?,
                    store.checkpoints(),
                );
                let slot = store.format.slot(after.slots()[0]) as usize;
                let mirror = store.format.slot(after.slots()[1]) as usize;
                let slot_len = ROOT_SIZE + store.format.overhead();
                let new = fs::read(&path)?;
                drop(store);
                if step != 1 {
                    // Either root can reach stable storage first, even when
                    // the descriptor and file-length extension are both lost.
                    for sector in [slot, mirror] {
                        let mut partial = old.clone();
                        partial[sector..sector + slot_len]
                            .copy_from_slice(&new[sector..sector + slot_len]);
                        fs::write(&path, partial)?;
                        let mut recovered = OverlayStore::open(&path, key.clone())?;
                        assert_eq!(recovered.root, after);
                        recovered.verify()?;
                        recovered.checkpoint("after-recovery")?;
                        drop(recovered);
                        OverlayStore::open(&path, key.clone())?.verify()?;
                    }
                }
                let mut staged = new.clone();
                staged[slot..slot + slot_len].copy_from_slice(&old[slot..slot + slot_len]);
                staged[mirror..mirror + slot_len].copy_from_slice(&old[mirror..mirror + slot_len]);
                for cut in [
                    old.len(),
                    old.len() + 1,
                    (old.len() + new.len()) / 2,
                    new.len() - 1,
                    new.len(),
                ] {
                    fs::write(&path, &staged[..cut])?;
                    let recovered = OverlayStore::open(&path, key.clone())?;
                    recovered.verify()?;
                    assert_eq!(recovered.root, before);
                    assert_eq!(
                        (
                            recovered.read_page(2)?,
                            recovered.read_page(5)?,
                            recovered.checkpoints()
                        ),
                        old_pages
                    );
                }
                for cut in 1..=slot_len {
                    staged[slot + cut - 1] = new[slot + cut - 1];
                    fs::write(&path, &staged)?;
                    let recovered = OverlayStore::open(&path, key.clone())?;
                    recovered.verify()?;
                    let actual = (
                        recovered.read_page(2)?,
                        recovered.read_page(5)?,
                        recovered.checkpoints(),
                    );
                    if recovered.root == before {
                        assert_eq!(actual, old_pages);
                    } else {
                        assert_eq!(recovered.root, after);
                        assert_eq!(actual, new_pages);
                    }
                }
                for cut in 1..=slot_len {
                    staged[mirror + cut - 1] = new[mirror + cut - 1];
                    fs::write(&path, &staged)?;
                    let recovered = OverlayStore::open(&path, key.clone())?;
                    assert_eq!(recovered.root, after);
                }
                // A lost primary sector cannot roll back an acknowledged commit.
                staged[slot] ^= 1;
                fs::write(&path, &staged)?;
                store = OverlayStore::open(&path, key.clone())?;
                assert_eq!(store.root, after);
            }
        }
        Ok(())
    }

    #[test]
    fn corrupted_committed_data_never_falls_back_to_base() -> io::Result<()> {
        for key in [None, Some(EncryptionKey::from_bytes([19; 32]))] {
            let dir = Dir::new();
            let path = dir.path();
            let mut store = OverlayStore::create(&path, header(), key.clone())?;
            write(&mut store, 77);
            let start = store.format.start() as usize;
            let frame = store.history.head.frames[&2] as usize;
            let aad = store.format.aad(b'P', frame as u64, 2);
            let crc_offset = frame + store.format.overhead() + 4096 - 4;
            let valid = fs::read(&path)?;
            drop(store);
            for offset in [0, 33, start + 8] {
                let mut bad = valid.clone();
                bad[offset] ^= 1;
                fs::write(&path, bad)?;
                assert!(OverlayStore::open(&path, key.clone()).is_err());
            }
            fs::write(&path, &valid[..valid.len() - 1])?;
            assert!(OverlayStore::open(&path, key.clone()).is_err());
            let mut bad = valid;
            bad[frame + 20] ^= 1;
            if key.is_some() {
                // Recompute the public CRC. Authentication must still reject the frame.
                let crc = Format::crc(&aad, &bad[frame..crc_offset]);
                bad[crc_offset..crc_offset + 4].copy_from_slice(&crc);
            }
            fs::write(&path, bad)?;
            let mut store = OverlayStore::open(&path, key)?;
            assert!(store.read_page(2).is_err());
            assert!(store.verify().is_err());
            assert!(store.fork(dir.0.join("bad.lbo"), None).is_err());
            assert!(!dir.0.join("bad.lbo").exists());
            write(&mut store, 2);
            assert!(store.verify().is_err(), "history must also be verified");
        }
        Ok(())
    }

    #[test]
    fn invalid_transaction_or_interrupted_spill_read_never_publishes() -> io::Result<()> {
        let dir = Dir::new();
        let path = dir.path();
        let mut store = OverlayStore::create(&path, header(), None)?;
        write(&mut store, 31);
        let committed = store.root;
        for (pgno, len) in [(0, 4096), (12, 4096), (1, 4095)] {
            assert!(
                store
                    .commit(9, &BTreeMap::from([(pgno, vec![1; len])]))
                    .is_err()
            );
        }
        let result = store.append(
            Action::Write {
                size: 9,
                pages: vec![2, 5],
            },
            |pgno| {
                if pgno == 2 {
                    Ok(page(44))
                } else {
                    Err(io::Error::other("injected EIO"))
                }
            },
        );
        assert!(result.is_err());
        assert_eq!(store.root, committed);
        drop(store);
        let mut store = OverlayStore::open(&path, None)?;
        assert_eq!(store.read_page(2)?, Some(page(31)));
        let mut dirty = DirtyPageBuffer::new(4096, 16);
        for pgno in 1..=100 {
            dirty.insert(pgno, page(pgno as u8))?;
        }
        store.commit_dirty(100, &mut dirty)?;
        assert_eq!(store.read_page(99)?, Some(page(99)));
        store.verify()
    }

    /// A child has a copy of the open file until its program runs. This one also has a copy of every file that
    /// another test holds just then, for 50 ms. So nothing may run beside it: CI runs it by its name.
    #[cfg(unix)]
    #[test]
    #[ignore = "forks, so it must run alone"]
    fn a_copy_that_a_child_has_for_a_moment_doesnt_matter() -> io::Result<()> {
        let dir = Dir::new();
        let store = OverlayStore::create(dir.path(), header(), None)?;
        // SAFETY: the child only sleeps and ends.
        let child = unsafe {
            let child = libc::fork();
            if child == 0 {
                libc::usleep(50_000);
                libc::_exit(0);
            }
            child
        };
        drop(store);
        let opened = OverlayStore::open(dir.path(), None);
        // SAFETY: it's our own child.
        assert_eq!(unsafe { libc::waitpid(child, std::ptr::null_mut(), 0) }, child);
        opened.map(drop)
    }

    #[test]
    fn an_overlay_that_somebody_uses_is_refused_after_a_moment() -> io::Result<()> {
        let dir = Dir::new();
        let _used = OverlayStore::create(dir.path(), header(), None)?;
        let since = Instant::now();
        let refused = OverlayStore::open(dir.path(), None).err().map(|e| e.kind());
        assert_eq!(refused, Some(io::ErrorKind::WouldBlock));
        assert!((200..10_000).contains(&since.elapsed().as_millis()), "{:?}", since.elapsed());
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn exclusive_private_regular_file_and_no_clobber() -> io::Result<()> {
        use std::os::unix::fs::{PermissionsExt, symlink};
        let dir = Dir::new();
        let path = dir.path();
        let store = OverlayStore::create(&path, header(), None)?;
        assert_eq!(fs::metadata(&path)?.permissions().mode() & 0o777, 0o600);
        assert!(OverlayStore::open(&path, None).is_err());
        assert!(OverlayStore::create(&path, header(), None).is_err());
        drop(store);
        let link = dir.0.join("link");
        symlink(&path, &link)?;
        assert!(OverlayStore::open(&link, None).is_err());
        assert!(OverlayStore::create(&link, header(), None).is_err());
        fs::remove_file(&link)?;
        fs::hard_link(&path, &link)?;
        assert!(OverlayStore::open(&link, None).is_err());
        fs::remove_file(&link)?;
        fs::set_permissions(&path, fs::Permissions::from_mode(0o644))?;
        assert!(OverlayStore::open(&path, None).is_err());
        Ok(())
    }
}
