//! One consistent state of a live local SQLite database, for uploads that take minutes.
//!
//! **Never open the main database file yourself.** On Unix, closing *any* descriptor of a file
//! drops every POSIX lock the process holds on it, SQLite's included. The app then believes that
//! it is alone and writes to the file while it is being read. Everything here goes through the
//! descriptor of a SQLite connection: SQLite keeps it open until the last lock on the file is
//! gone. (`-wal` files carry no locks, so opening and closing those is fine.)
//!
//! That protects connections of *our* copy of SQLite only. An app with a copy of its own in the same
//! process would still lose its locks, so nothing here may run there. The Ruby, Python and Node
//! packages run it in `litebucket-worker` instead, see `worker.rs` in `litebucket-ext`.
//!
//! What makes the copy one state of the database:
//!
//! - **WAL mode.** A read transaction is open from before the first byte is read until
//!   [`LocalSnapshot::finish`]. Its read-mark lets a checkpoint copy only frames up to our own position
//!   into the main file, and stops the WAL from being restarted. The committed frames of the WAL
//!   are read once, after the read-mark is in place, and win over the main file, so whatever a
//!   checkpoint copies meanwhile is a page we do not take from there. If the whole WAL had been
//!   copied back already, the read-mark blocks every checkpoint and the main file stands still;
//!   the WAL can be restarted then, which [`read_settled_wal`] deals with. Writers never wait.
//! - **Rollback journals.** A reader blocks every commit, so the lock is held only while a range of
//!   pages is being read, never during an upload. Each range is read under a lock *and* at the file
//!   change counter the snapshot started with. If the app wrote in between, the upload fails.

use std::collections::{BTreeMap, HashSet};
use std::fs::File;
use std::io::Read;
use std::marker::PhantomData;
use std::mem::ManuallyDrop;
use std::os::raw::{c_int, c_void};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use litebucket_cas::S3Error;
use parking_lot::Mutex;
use rusqlite::{Connection, ffi};

use crate::vfs::{VfsError, collect_schema_root_pages, open_local_sqlite_ro};
use crate::wal_replicator::{
    ParsedWalOffsets, WAL_HEADER_SIZE, WalHeader, normalize_page1_for_vfs,
    parse_committed_wal_offsets_up_to, real_path, wal_path_for,
};

const DB_HEADER_SIZE: usize = 100;
/// How much is read from the main file at a time.
const READ_BYTES: usize = 1 << 20;
/// Maximum physical `-wal` size read into RAM by [`LocalSnapshot::open_for_compaction`]; larger
/// WALs cleanly fall back to authoritative S3 Range GETs so concurrent compactions stay memory-bounded.
pub(crate) const MAX_COMPACTION_WAL_BYTES: u64 = 64 * 1024 * 1024;

fn fail(msg: impl Into<String>) -> VfsError {
    VfsError::S3(S3Error::Config(msg.into()))
}

pub(crate) struct SnapshotWal {
    pub(crate) header: WalHeader,
    pub(crate) frames: usize,
    pub(crate) cksum: (u32, u32),
}

pub(crate) struct LocalSnapshot {
    /// Holds the read transaction, and the only descriptor pages are read through.
    conn: Mutex<Connection>,
    /// Original path passed to `open` (may be a symlink).
    original_path: PathBuf,
    /// Canonical target path actually opened by SQLite (`sqlite3_db_filename`).
    path: PathBuf,
    /// `(dev, ino)` of the resolved target file opened by SQLite (Unix only).
    pub(crate) file_id: Option<(u64, u64)>,
    pub(crate) wal_mode: bool,
    pub(crate) page_size: usize,
    pub(crate) file_len: u64,
    main_pages: u32,
    main_change_counter: u32,
    pub(crate) commit_pages: u32,
    /// Change counter of page 1 as of this snapshot.
    pub(crate) change_counter: u32,
    /// `(mtime, length)` of the main file when the snapshot was taken.
    stamp: Option<(u64, u64)>,
    stamp_of: fn(&Path) -> Option<(u64, u64)>,
    /// How far into the WAL this snapshot reaches.
    pub(crate) wal: Option<SnapshotWal>,
    /// Contiguous raw `-wal` buffer (released directly to the OS via `munmap` when >128 KiB on
    /// glibc, avoiding thousands of small 4 KiB per-frame allocations).
    wal_raw: Vec<u8>,
    /// Latest committed WAL page byte offset inside `wal_raw` for each overlaid page.
    overlay_offsets: BTreeMap<u32, usize>,
    pub(crate) schema_root_pages: HashSet<u32>,
    refused: AtomicBool,
}

impl LocalSnapshot {
    /// `stamp_of` is only called while nobody else can put anything new into the main file, so it may
    /// wait for the file clock.
    pub(crate) fn open(
        path: &Path,
        stamp_of: fn(&Path) -> Option<(u64, u64)>,
    ) -> Result<Self, VfsError> {
        Self::open_inner(path, stamp_of, false, None)
    }

    /// Lightweight snapshot for local compaction: uses a tiny SQLite pager cache (`16` pages),
    /// skips `sqlite_master` root-page enumeration, and enforces [`MAX_COMPACTION_WAL_BYTES`] so an
    /// oversized local WAL falls back to S3 Range GETs instead of inflating process RSS.
    pub(crate) fn open_for_compaction(
        path: &Path,
        stamp_of: fn(&Path) -> Option<(u64, u64)>,
    ) -> Result<Self, VfsError> {
        Self::open_inner(path, stamp_of, true, Some(MAX_COMPACTION_WAL_BYTES))
    }

    #[cfg(test)]
    pub(crate) fn open_for_compaction_with_max_wal(
        path: &Path,
        stamp_of: fn(&Path) -> Option<(u64, u64)>,
        max_wal_bytes: u64,
    ) -> Result<Self, VfsError> {
        Self::open_inner(path, stamp_of, true, Some(max_wal_bytes))
    }

    fn open_inner(
        original_path: &Path,
        stamp_of: fn(&Path) -> Option<(u64, u64)>,
        for_compaction: bool,
        max_wal_bytes: Option<u64>,
    ) -> Result<Self, VfsError> {
        // Once for all, as a link can be pointed at another file meanwhile.
        let real = real_path(original_path);
        let path = real.as_path();
        let conn = open_local_sqlite_ro(path)?;
        conn.busy_timeout(Duration::from_millis(250))?;
        if for_compaction {
            let _ = conn.execute_batch("PRAGMA cache_size = 16;");
        }
        begin_read(&conn)?;
        // Bind WAL reading, stamp capture, and identity verification to the EXACT canonical file
        // SQLite opened (`sqlite3_db_filename`), closing the symlink TOCTOU window where DB A
        // could otherwise be overlaid with WAL B!
        let resolved_path = conn
            .path()
            .filter(|p| !p.is_empty())
            .map(PathBuf::from)
            .unwrap_or_else(|| path.to_path_buf());
        let file_id = crate::wal_replicator::file_identity(&resolved_path);
        if file_id.is_some()
            && (crate::wal_replicator::file_identity(path) != file_id
                || crate::wal_replicator::file_identity(original_path) != file_id)
        {
            return Err(fail(format!(
                "'{}' was replaced by another file while opening snapshot",
                original_path.display()
            )));
        }
        let journal_mode: String = conn.query_row("PRAGMA journal_mode;", [], |r| r.get(0))?;
        let wal_mode = journal_mode.eq_ignore_ascii_case("wal");
        let schema_root_pages = if for_compaction {
            HashSet::new()
        } else {
            collect_schema_root_pages(&conn)
        };
        let wal_settled = if wal_mode {
            read_settled_wal(&resolved_path, max_wal_bytes, || {})?
        } else {
            None
        };

        let file_len = main_file_len(&conn)?;
        let not_a_db = || fail("file is not an initialized SQLite database");
        if file_len < DB_HEADER_SIZE as u64 {
            return Err(not_a_db());
        }
        let header = read_header(&conn)?;
        if !header.starts_with(b"SQLite format 3\0") {
            return Err(not_a_db());
        }
        let page_size = match u16::from_be_bytes([header[16], header[17]]) {
            1 => 65536,
            n => n as usize,
        };
        if !crate::ltx::LtxHeader::is_valid_page_size(page_size as u32)
            || !file_len.is_multiple_of(page_size as u64)
        {
            return Err(fail(format!(
                "unexpected sqlite file length {file_len} for page_size {page_size}"
            )));
        }
        let main_pages = (file_len / page_size as u64) as u32;
        let main_change_counter = change_counter_of(&header);

        let mut wal_raw = Vec::new();
        let mut overlay_offsets = BTreeMap::new();
        let mut commit_pages = main_pages;
        let mut change_counter = main_change_counter;
        let wal = wal_settled.map(|(parsed, mut raw)| {
            let position = SnapshotWal {
                frames: parsed.frames,
                header: parsed.header,
                cksum: parsed.cksum,
            };
            if position.header.page_size == page_size {
                if let Some(cp) = parsed.commit_pages {
                    commit_pages = cp;
                }
                if let Some(&p1_off) = parsed.overlay_offsets.get(&1) {
                    change_counter = change_counter_of(&raw[p1_off..p1_off + page_size]);
                }
                overlay_offsets = parsed.overlay_offsets;
                overlay_offsets.retain(|&pgno, _| pgno <= commit_pages);
                if let Some(&max_off) = overlay_offsets.values().max() {
                    let needed = max_off + page_size;
                    raw.truncate(needed);
                    if raw.capacity() > needed.saturating_mul(2).saturating_add(1 << 20) {
                        raw.shrink_to_fit();
                    }
                    wal_raw = raw;
                }
            }
            position
        });

        Ok(Self {
            conn: Mutex::new(conn),
            original_path: original_path.to_path_buf(),
            // In WAL mode, `finish` takes it.
            stamp: if wal_mode { None } else { stamp_of(&resolved_path) },
            path: resolved_path,
            file_id,
            wal_mode,
            page_size,
            file_len,
            main_pages,
            main_change_counter,
            commit_pages,
            change_counter,
            stamp_of,
            wal,
            wal_raw,
            overlay_offsets,
            schema_root_pages,
            refused: AtomicBool::new(false),
        })
    }

    /// Stream pages `first..=last` as of this snapshot through `visit` without allocating a
    /// per-page heap buffer (only a single reusable `<= 1 MiB` read slab).
    pub(crate) fn visit_pages(
        &self,
        first: u32,
        last: u32,
        mut visit: impl FnMut(u32, &[u8]),
    ) -> Result<(), VfsError> {
        if first > last {
            return Ok(());
        }
        let count = (last - first + 1) as usize;
        let last_in_main = last.min(self.main_pages);
        let mut page1_scratch = Vec::new();
        {
            let conn = self.conn.lock();
            // `open` leaves its transaction open, so that a small database is read under one lock.
            if conn.is_autocommit() {
                begin_read(&conn)?;
                if change_counter_of(&read_header(&conn)?) != self.main_change_counter {
                    let _ = conn.execute_batch("ROLLBACK;");
                    // Other threads upload other parts of the same snapshot. Say it once.
                    if !self.refused.swap(true, Ordering::Relaxed) {
                        tracing::error!(
                            path = %self.path.display(),
                            "NO NEW BACKUP WAS MADE: the app wrote to this database while it was being uploaded, and it uses a rollback journal. Turn on WAL to fix this, once is enough: `PRAGMA journal_mode = WAL;`"
                        );
                    }
                    return Err(fail(format!(
                        "'{}' changed while it was being uploaded, so this upload was dropped; it \
                         uses a rollback journal, which cannot be read while the app writes. Run \
                         `PRAGMA journal_mode = WAL;` once to fix this",
                        self.path.display()
                    )));
                }
            }
            let mut buf = vec![0u8; READ_BYTES.min(count * self.page_size)];
            let mut pgno = first;
            while pgno <= last_in_main {
                let want = ((last_in_main - pgno + 1) as usize).min(buf.len() / self.page_size);
                let slice = &mut buf[..want * self.page_size];
                read_main_file(&conn, (pgno as u64 - 1) * self.page_size as u64, slice)?;
                for page in slice.chunks_exact_mut(self.page_size) {
                    if let Some(&off) = self.overlay_offsets.get(&pgno) {
                        let wal_page = &self.wal_raw[off..off + self.page_size];
                        if pgno == 1 {
                            page1_scratch.clear();
                            page1_scratch.extend_from_slice(wal_page);
                            normalize_page1_for_vfs(1, &mut page1_scratch);
                            visit(pgno, &page1_scratch);
                        } else {
                            visit(pgno, wal_page);
                        }
                    } else {
                        if pgno == 1 {
                            normalize_page1_for_vfs(1, page);
                        }
                        visit(pgno, page);
                    }
                    pgno += 1;
                }
            }
            if !self.wal_mode {
                conn.execute_batch("COMMIT;")?;
            }
        }
        // Allocated in the WAL beyond the main file, or allocated but never written: SQLite does
        // not care what an unwritten tail page holds.
        let tail_start = last_in_main.max(first - 1) + 1;
        if tail_start <= last {
            let zero_page = vec![0u8; self.page_size];
            for pgno in tail_start..=last {
                if let Some(&off) = self.overlay_offsets.get(&pgno) {
                    let wal_page = &self.wal_raw[off..off + self.page_size];
                    if pgno == 1 {
                        page1_scratch.clear();
                        page1_scratch.extend_from_slice(wal_page);
                        normalize_page1_for_vfs(1, &mut page1_scratch);
                        visit(pgno, &page1_scratch);
                    } else {
                        visit(pgno, wal_page);
                    }
                } else {
                    visit(pgno, &zero_page);
                }
            }
        }
        Ok(())
    }

    /// Pages `first..=last` as of this snapshot, ready to be encoded.
    pub(crate) fn read_pages(&self, first: u32, last: u32) -> Result<Vec<(u32, Vec<u8>)>, VfsError> {
        let count = (last - first + 1) as usize;
        let mut pages = Vec::with_capacity(count);
        self.visit_pages(first, last, |pgno, page| {
            pages.push((pgno, page.to_vec()));
        })?;
        Ok(pages)
    }

    /// Lets go of the database once the last page has been read. Returns the `(mtime, length)` of
    /// the main file at a moment when everything in it was part of this snapshot.
    ///
    /// Fails if another file has taken this one's place (a restore, a rename). What was read is
    /// still consistent, but it is no longer the database at this path.
    pub(crate) fn finish(self) -> Result<Option<(u64, u64)>, VfsError> {
        // In WAL mode our read transaction is still open: checkpoints may have written to the main
        // file since, but only frames that this snapshot has too.
        let stamp = if self.wal_mode { (self.stamp_of)(&self.path) } else { self.stamp };
        let link_swapped = self.file_id.is_some()
            && crate::wal_replicator::file_identity(&self.original_path) != self.file_id;
        if link_swapped || has_moved(&self.conn.lock()) {
            return Err(fail(format!(
                "'{}' was replaced by another file while it was being uploaded",
                self.original_path.display()
            )));
        }
        Ok(stamp)
    }
}

/// `BEGIN` alone locks nothing. The first read does, and it can fail.
fn begin_read(conn: &Connection) -> Result<(), VfsError> {
    conn.execute_batch("BEGIN;")?;
    let locked = conn.query_row("SELECT count(*) FROM sqlite_master;", [], |_| Ok(()));
    if locked.is_err() {
        // Or the next caller would take the open transaction for a lock.
        let _ = conn.execute_batch("ROLLBACK;");
    }
    Ok(locked?)
}

/// The committed frames of a WAL that may be restarted while we read it.
///
/// That can happen when every frame is in the main file already. Reading only the first part of
/// the old frames would then put old pages over newer ones, so read again if the header changed: a
/// writer replaces the header before it overwrites the first frame. It cannot happen twice, because
/// our read-mark keeps the new frames from being copied back.
fn read_settled_wal(
    db_path: &Path,
    max_wal_bytes: Option<u64>,
    mut after_read: impl FnMut(),
) -> Result<Option<(ParsedWalOffsets, Vec<u8>)>, VfsError> {
    let wal_path = &wal_path_for(db_path);
    for _ in 0..3 {
        if let Some(limit) = max_wal_bytes
            && let Ok(meta) = std::fs::metadata(wal_path)
            && meta.len() > limit
        {
            return Err(fail(format!(
                "'{}' exceeds local compaction WAL cap ({} > {limit} bytes)",
                wal_path.display(),
                meta.len()
            )));
        }
        let before = read_up_to(wal_path, WAL_HEADER_SIZE as u64)?;
        let counted = if before.is_empty() { 0 } else { committed_wal_frames(db_path)? };
        let read_limit = max_wal_bytes.map_or(u64::MAX, |limit| limit.saturating_add(1));
        let raw = read_up_to(wal_path, read_limit)?;
        if let Some(limit) = max_wal_bytes
            && raw.len() as u64 > limit
        {
            return Err(fail(format!(
                "'{}' exceeds local compaction WAL cap (> {limit} bytes)",
                wal_path.display()
            )));
        }
        after_read();
        if raw.starts_with(&before) && before == read_up_to(wal_path, WAL_HEADER_SIZE as u64)? {
            return Ok(parse_committed_wal_offsets_up_to(&raw, counted).map(|p| (p, raw)));
        }
    }
    Err(fail(format!("'{}' kept changing while it was being read", wal_path.display())))
}

/// How many frames of the WAL count as committed. Ask *before* reading them: what counts now is not
/// overwritten until the WAL starts over.
///
/// The file can hold more. An app that is killed after it wrote a commit, and before it told the
/// other connections in `-shm`, leaves a complete transaction. It counts once all connections are
/// gone and the next one reads the whole WAL. But while one stays open, and ours does, it never
/// counts, and the next commit overwrites it.
pub(crate) fn committed_wal_frames(db_path: &Path) -> Result<usize, VfsError> {
    let conn = open_local_sqlite_ro(db_path)?;
    conn.busy_timeout(Duration::from_millis(250))?;
    let _ = conn.execute_batch("PRAGMA cache_size = 16;");
    // SQLite looks for a WAL when it first reads. Without one, it answers -1 below.
    conn.query_row("PRAGMA user_version;", [], |_| Ok(()))?;
    let frames: i64 = conn.query_row("PRAGMA wal_checkpoint(NOOP);", [], |r| r.get(1))?;
    Ok(frames.max(0) as usize)
}

/// The first `limit` bytes of a file, or nothing if there is no such file.
fn read_up_to(path: &Path, limit: u64) -> Result<Vec<u8>, VfsError> {
    let mut raw = Vec::new();
    // raw open: a WAL, and nobody locks those.
    match File::open(path).and_then(|f| f.take(limit).read_to_end(&mut raw)) {
        Ok(_) => Ok(raw),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
        Err(e) => Err(fail(format!("reading '{}' failed: {e}", path.display()))),
    }
}

fn change_counter_of(page1: &[u8]) -> u32 {
    u32::from_be_bytes([page1[24], page1[25], page1[26], page1[27]])
}

/// The 100-byte header and the length of the main file at `path`, without a lock.
pub(crate) fn read_db_header(path: &Path) -> Option<([u8; DB_HEADER_SIZE], u64)> {
    let conn = open_local_sqlite_ro(path).ok()?;
    let header = read_header(&conn).ok()?;
    header.starts_with(b"SQLite format 3\0").then_some((header, main_file_len(&conn).ok()?))
}

/// The change counter in the header of the main file at `path`.
pub(crate) fn read_change_counter(path: &Path) -> Option<u32> {
    read_db_header(path).map(|(header, _)| change_counter_of(&header))
}

fn read_header(conn: &Connection) -> Result<[u8; DB_HEADER_SIZE], VfsError> {
    let mut header = [0u8; DB_HEADER_SIZE];
    read_main_file(conn, 0, &mut header)?;
    Ok(header)
}

/// The file object SQLite itself uses for the main database file, and its methods.
pub(crate) fn main_file(conn: &Connection) -> Result<(*mut ffi::sqlite3_file, &ffi::sqlite3_io_methods), VfsError> {
    let mut file: *mut ffi::sqlite3_file = std::ptr::null_mut();
    file_control(conn, ffi::SQLITE_FCNTL_FILE_POINTER, (&raw mut file).cast())?;
    // SAFETY: SQLite returned the file object of an open connection. It and its static method table
    // live as long as the connection, which the caller keeps borrowed.
    unsafe {
        file.as_ref()
            .and_then(|f| f.pMethods.as_ref())
            .map(|methods| (file, methods))
            .ok_or_else(|| fail("SQLite has no open database file"))
    }
}

/// SQLite's own descriptor of the main file of `conn`, on loan: for what SQLite's methods cannot do
/// (reflinks, extent maps), without opening the file ourselves. It is never closed here. Reading may move
/// its position: SQLite uses `pread` and `pwrite` on Linux and macOS (`USE_PREAD` in its `os_unix.c`),
/// and elsewhere seeks before each read and write.
///
/// SQLite has no call for this. The descriptor is read from the start of its `unixFile`, and used only
/// if the pointer before it is the VFS that made it and it is the file at the path of `conn`. `None`
/// otherwise, and the caller has to do without.
pub(crate) struct MainFile<'c>(ManuallyDrop<File>, PhantomData<&'c Connection>);

impl std::ops::Deref for MainFile<'_> {
    type Target = File;
    fn deref(&self) -> &File {
        &self.0
    }
}

#[cfg(unix)]
pub(crate) fn borrow_main_file(conn: &Connection) -> Option<MainFile<'_>> {
    use std::os::unix::{fs::MetadataExt as _, io::FromRawFd as _};
    #[repr(C)]
    struct UnixFile {
        methods: *const ffi::sqlite3_io_methods,
        vfs: *const ffi::sqlite3_vfs,
        inode: *const c_void,
        fd: c_int,
    }
    let (file, _) = main_file(conn).ok()?;
    // SAFETY: SQLite's file objects are all larger than this, and aligned for pointers. The file
    // object lives as long as the connection, and so does the descriptor in it.
    let fd = unsafe {
        let file = &*file.cast::<UnixFile>();
        let unix = ffi::sqlite3_vfs_find(c"unix".as_ptr());
        (!unix.is_null() && std::ptr::eq(file.vfs, unix) && file.fd >= 0).then_some(file.fd)?
    };
    // SAFETY: as above, and `ManuallyDrop` keeps it from being closed.
    let file = MainFile(ManuallyDrop::new(unsafe { File::from_raw_fd(fd) }), PhantomData);
    let (ours, there) = (file.metadata().ok()?, std::fs::metadata(conn.path()?).ok()?);
    ((ours.dev(), ours.ino()) == (there.dev(), there.ino())).then_some(file)
}

/// Closing a file drops no locks here, but there is nothing to borrow either.
#[cfg(not(unix))]
pub(crate) fn borrow_main_file(_: &Connection) -> Option<MainFile<'_>> {
    None
}

fn file_control(conn: &Connection, op: c_int, arg: *mut c_void) -> Result<(), VfsError> {
    // SAFETY: the connection is open, and both callers pass the type that `op` writes to.
    check(unsafe { ffi::sqlite3_file_control(conn.handle(), c"main".as_ptr(), op, arg) })
}

fn check(rc: c_int) -> Result<(), VfsError> {
    match rc {
        ffi::SQLITE_OK => Ok(()),
        rc => Err(VfsError::Sqlite(rusqlite::Error::SqliteFailure(ffi::Error::new(rc), None))),
    }
}

fn read_main_file(conn: &Connection, offset: u64, buf: &mut [u8]) -> Result<(), VfsError> {
    let (file, methods) = main_file(conn)?;
    let read = methods.xRead.ok_or_else(|| fail("SQLite cannot read the database file"))?;
    // SAFETY: `file` is open, `buf` is ours for `buf.len()` bytes, and `Connection` is not `Sync`,
    // so nobody else uses this file object now.
    check(unsafe { read(file, buf.as_mut_ptr().cast(), buf.len() as c_int, offset as i64) })
}

fn main_file_len(conn: &Connection) -> Result<u64, VfsError> {
    let (file, methods) = main_file(conn)?;
    let size = methods.xFileSize.ok_or_else(|| fail("SQLite cannot size the database file"))?;
    let mut len = 0i64;
    // SAFETY: as in `read_main_file`.
    check(unsafe { size(file, &mut len) })?;
    Ok(len as u64)
}

/// Whether the path this connection was opened with now names another file, or none.
fn has_moved(conn: &Connection) -> bool {
    let mut moved: c_int = 0;
    file_control(conn, ffi::SQLITE_FCNTL_HAS_MOVED, (&raw mut moved).cast()).is_ok() && moved != 0
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::vfs::open_local_sqlite;

    /// The main file holds every frame, so an app may restart the WAL under us. Seeing the first
    /// part of the old frames would bring back old pages.
    #[test]
    fn wal_restarted_while_it_is_read_is_read_again() {
        let dir = std::env::temp_dir().join(format!("lb-snap-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let db = dir.join("a.sqlite3");
        let app = open_local_sqlite(&db).unwrap();
        app.execute_batch(
            "PRAGMA journal_mode = WAL; PRAGMA wal_autocheckpoint = 0;
             CREATE TABLE t (v); INSERT INTO t VALUES (1); PRAGMA wal_checkpoint(PASSIVE);",
        )
        .unwrap();
        let old = read_settled_wal(&db, None, || {}).unwrap().unwrap();

        let mut reads = 0;
        let new = read_settled_wal(&db, None, || {
            reads += 1;
            if reads == 1 {
                app.execute_batch("UPDATE t SET v = 2;").unwrap();
            }
        })
        .unwrap()
        .unwrap();
        assert_eq!(reads, 2);
        assert_ne!(old.0.header, new.0.header, "the app restarted the WAL");

        // Truncated to nothing.
        let mut reads = 0;
        app.execute_batch("PRAGMA wal_checkpoint(PASSIVE);").unwrap();
        let none = read_settled_wal(&db, None, || {
            reads += 1;
            if reads == 1 {
                app.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);").unwrap();
            }
        });
        assert!(none.unwrap().is_none());
        assert_eq!(reads, 2);

        assert!(read_settled_wal(&dir.join("missing"), None, || {}).unwrap().is_none());

        // Oversized WAL exceeds `max_wal_bytes` cap so local compaction falls back to S3.
        app.execute_batch("UPDATE t SET v = 3;").unwrap();
        let capped = LocalSnapshot::open_for_compaction_with_max_wal(&db, |_| None, 64);
        assert!(capped.is_err(), "WAL exceeding max_wal_bytes must fail closed for S3 fallback");
        drop(app);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
