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
use std::io::{Read, Seek, SeekFrom};
use std::marker::PhantomData;
use std::mem::ManuallyDrop;
use std::os::raw::{c_int, c_void};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use litebucket_cas::S3Error;
use rusqlite::{Connection, ffi};

use crate::sync::Mutex;
use crate::vfs::{VfsError, collect_schema_root_pages, open_local_sqlite_ro};
use crate::wal_replicator::{
    WAL_FRAME_HEADER_SIZE, WAL_HEADER_SIZE, WalHeader, WalPages, normalize_page1_for_vfs, real_path, scan_wal, wal_path_for,
};

const DB_HEADER_SIZE: usize = 100;
/// How much is read from the main file at a time.
const READ_BYTES: usize = 1 << 20;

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
    path: PathBuf,
    wal_mode: bool,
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
    /// In which frame of the WAL a page is, if the main file doesn't have it yet. As long as our transaction is open, these frames stay where they are:
    /// nobody can start the WAL over before everything is copied.
    overlay: BTreeMap<u32, usize>,
    wal_file: Option<Mutex<File>>,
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
        // Once for all, as a link can be pointed at another file meanwhile.
        let path = &real_path(path);
        let conn = open_local_sqlite_ro(path)?;
        conn.busy_timeout(Duration::from_millis(250))?;
        begin_read(&conn)?;
        let journal_mode: String = conn.query_row("PRAGMA journal_mode;", [], |r| r.get(0))?;
        let wal_mode = journal_mode.eq_ignore_ascii_case("wal");
        let schema_root_pages = collect_schema_root_pages(&conn);
        let wal = if wal_mode { read_settled_wal(path, || {})? } else { None };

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

        let (mut overlay, mut wal_file) = (BTreeMap::new(), None);
        let mut commit_pages = main_pages;
        let mut change_counter = main_change_counter;
        let wal = match wal {
            Some((wal, is_in_the_main_file)) => {
                if wal.header.page_size == page_size {
                    change_counter = wal.page1.as_deref().map_or(change_counter, change_counter_of);
                    commit_pages = wal.commit_pages.unwrap_or(commit_pages);
                    // Then somebody can start it over at any moment. But the main file has all of it, and nothing newer as long as we read.
                    if !is_in_the_main_file {
                        overlay = wal.newest;
                        // raw open: a WAL, and nobody locks those.
                        let file = File::open(wal_path_for(path)).map_err(|e| fail(format!("opening the WAL of '{}' failed: {e}", path.display())))?;
                        wal_file = Some(Mutex::new(file));
                    }
                }
                Some(SnapshotWal { header: wal.header, frames: wal.frames, cksum: wal.cksum })
            }
            None => None,
        };

        Ok(Self {
            conn: Mutex::new(conn),
            path: path.to_path_buf(),
            wal_mode,
            page_size,
            file_len,
            main_pages,
            main_change_counter,
            commit_pages,
            change_counter,
            // In WAL mode, `finish` takes it.
            stamp: if wal_mode { None } else { stamp_of(path) },
            stamp_of,
            wal,
            overlay,
            wal_file,
            schema_root_pages,
            refused: AtomicBool::new(false),
        })
    }

    /// Pages `first..=last` as of this snapshot, ready to be encoded.
    pub(crate) fn read_pages(&self, first: u32, last: u32) -> Result<Vec<(u32, Vec<u8>)>, VfsError> {
        let count = (last - first + 1) as usize;
        let mut pages = Vec::with_capacity(count);
        let last_in_main = last.min(self.main_pages);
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
                let buf = &mut buf[..want * self.page_size];
                read_main_file(&conn, (pgno as u64 - 1) * self.page_size as u64, buf)?;
                for page in buf.chunks_exact(self.page_size) {
                    pages.push((pgno, page.to_vec()));
                    pgno += 1;
                }
            }
            if !self.wal_mode {
                conn.execute_batch("COMMIT;")?;
            }
        }
        // Allocated but never written: SQLite does not care what such a page holds.
        pages.extend((last_in_main.max(first - 1) + 1..=last).map(|p| (p, vec![0u8; self.page_size])));
        if let Some((1, page)) = pages.first_mut() {
            normalize_page1_for_vfs(1, page);
        }
        for (&pgno, &frame) in self.overlay.range(first..=last) {
            let page = &mut pages[(pgno - first) as usize].1;
            self.read_frame(frame, page)?;
            normalize_page1_for_vfs(pgno, page);
        }
        Ok(pages)
    }

    fn read_frame(&self, frame: usize, page: &mut [u8]) -> Result<(), VfsError> {
        let (Some(wal), Some(file)) = (&self.wal, &self.wal_file) else { return Err(fail("there is no WAL")) };
        let mut file = file.lock();
        let mut header = [0u8; WAL_FRAME_HEADER_SIZE];
        let at = WAL_HEADER_SIZE as u64 + frame as u64 * (WAL_FRAME_HEADER_SIZE + self.page_size) as u64;
        let read = file.seek(SeekFrom::Start(at)).and_then(|_| file.read_exact(&mut header)).and_then(|()| file.read_exact(page));
        read.map_err(|e| fail(format!("reading the WAL of '{}' failed: {e}", self.path.display())))?;
        if !wal.header.has_this_frame(&header) {
            return Err(fail(format!("somebody has replaced the WAL of '{}' while it was being uploaded", self.path.display())));
        }
        Ok(())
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
        if has_moved(&self.conn.lock()) {
            return Err(fail(format!(
                "'{}' was replaced by another file while it was being uploaded",
                self.path.display()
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

/// In the error if a database is refused because SQLite counts frames that we can't read, and in no other one.
pub(crate) const UNREADABLE: &str = "committed frames, but not all of them can be read";

/// The committed frames of a WAL that may be restarted while we read it.
///
/// That can happen when every frame is in the main file already. Reading only the first part of
/// the old frames would then put old pages over newer ones, so read again if the header changed: a
/// writer replaces the header before it overwrites the first frame. It cannot happen twice, because
/// our read-mark keeps the new frames from being copied back.
fn read_settled_wal(
    db_path: &Path,
    mut after_read: impl FnMut(),
) -> Result<Option<(WalPages, bool)>, VfsError> {
    let wal_path = &wal_path_for(db_path);
    for _ in 0..3 {
        let before = read_up_to(wal_path, WAL_HEADER_SIZE as u64)?;
        let (counted, copied) = if before.is_empty() { (0, 0) } else { committed_and_copied(db_path)? };
        let wal = scan_wal(wal_path, counted);
        after_read();
        if before == read_up_to(wal_path, WAL_HEADER_SIZE as u64)? {
            // The main file can hold newer pages than the frames that we could read. Without a readable header, these are none.
            let readable = wal.as_ref().map_or(0, |wal| wal.frames);
            if readable < counted {
                return Err(fail(format!("'{}' has {counted} {UNREADABLE}, only {readable}", wal_path.display())));
            }
            return Ok(wal.map(|wal| (wal, copied == counted)));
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
    Ok(committed_and_copied(db_path)?.0)
}

/// The same, and how many of them are in the main file already.
pub(crate) fn committed_and_copied(db_path: &Path) -> Result<(usize, usize), VfsError> {
    let conn = open_local_sqlite_ro(db_path)?;
    conn.busy_timeout(Duration::from_millis(250))?;
    // SQLite looks for a WAL when it first reads. Without one, it answers -1 below.
    conn.query_row("PRAGMA user_version;", [], |_| Ok(()))?;
    let (frames, copied): (i64, i64) = conn.query_row("PRAGMA wal_checkpoint(NOOP);", [], |r| Ok((r.get(1)?, r.get(2)?)))?;
    Ok((frames.max(0) as usize, copied.max(0) as usize))
}

/// The first `limit` bytes of a file, or nothing if there is no such file.
pub(crate) fn read_up_to(path: &Path, limit: u64) -> Result<Vec<u8>, VfsError> {
    let mut raw = Vec::new();
    // raw open: a WAL, and nobody locks those.
    match File::open(path).and_then(|f| f.take(limit).read_to_end(&mut raw)) {
        Ok(_) => Ok(raw),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
        Err(e) => Err(fail(format!("reading '{}' failed: {e}", path.display()))),
    }
}

/// SQLite's page size, from the start of page 1. 0 is not a valid one.
pub(crate) fn page_size_of(page1: &[u8]) -> u32 {
    match u16::from_be_bytes([page1[16], page1[17]]) {
        1 => 65_536,
        n => u32::from(n),
    }
}

pub(crate) fn change_counter_of(page1: &[u8]) -> u32 {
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

pub(crate) fn main_file_len(conn: &Connection) -> Result<u64, VfsError> {
    let (file, methods) = main_file(conn)?;
    let size = methods.xFileSize.ok_or_else(|| fail("SQLite cannot size the database file"))?;
    let mut len = 0i64;
    // SAFETY: as in `read_main_file`.
    check(unsafe { size(file, &mut len) })?;
    Ok(len as u64)
}

/// Read the whole main file once, so that it's in memory. Without a lock, so what is read is good for nothing else.
pub(crate) fn read_into_memory(conn: &Connection) -> Result<(), VfsError> {
    let mut buf = vec![0; 1024 * 1024];
    for offset in (0..main_file_len(conn)?).step_by(buf.len()) {
        read_main_file(conn, offset, &mut buf)?;
    }
    Ok(())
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
        let old = read_settled_wal(&db, || {}).unwrap().unwrap();

        let mut reads = 0;
        let new = read_settled_wal(&db, || {
            reads += 1;
            if reads == 1 {
                app.execute_batch("UPDATE t SET v = 2;").unwrap();
            }
        })
        .unwrap()
        .unwrap();
        assert_eq!(reads, 2);
        assert_ne!(old.0.header, new.0.header, "the app restarted the WAL");
        assert_eq!((old.1, new.1), (true, false), "whether the main file has all of it");

        // Truncated to nothing.
        let mut reads = 0;
        app.execute_batch("PRAGMA wal_checkpoint(PASSIVE);").unwrap();
        let none = read_settled_wal(&db, || {
            reads += 1;
            if reads == 1 {
                app.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);").unwrap();
            }
        });
        assert!(none.unwrap().is_none());
        assert_eq!(reads, 2);

        assert!(read_settled_wal(&dir.join("missing"), || {}).unwrap().is_none());
        drop(app);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The pages are read from the WAL only when they are uploaded. Until then, the app can go on writing, and even start the WAL over if all of it is in the
    /// main file. The upload still gets the database as it was.
    #[test]
    fn a_snapshot_stays_as_it_was_while_the_app_goes_on() {
        for is_in_the_main_file in [false, true] {
            let dir = std::env::temp_dir().join(format!("lb-snap-stays-{}", uuid::Uuid::new_v4()));
            std::fs::create_dir_all(&dir).unwrap();
            let db = dir.join("a.sqlite3");
            let app = open_local_sqlite(&db).unwrap();
            app.execute_batch(
                "PRAGMA journal_mode = WAL; PRAGMA wal_autocheckpoint = 0; CREATE TABLE t (id INTEGER PRIMARY KEY, v);
                 WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 50) INSERT INTO t(v) SELECT hex(randomblob(1500)) FROM n;",
            )
            .unwrap();
            if is_in_the_main_file {
                app.execute_batch("PRAGMA wal_checkpoint(PASSIVE);").unwrap();
            }
            let snapshot = LocalSnapshot::open(&db, |_| None).unwrap();
            assert_eq!((snapshot.overlay.is_empty(), snapshot.wal.as_ref().unwrap().frames > 50), (is_in_the_main_file, true));
            let before = snapshot.read_pages(1, snapshot.commit_pages).unwrap();
            assert_eq!(snapshot.change_counter, change_counter_of(&before[0].1));
            // Both sides are read again after the app has changed every row, copied what it may, and changed them once more.
            app.execute_batch("UPDATE t SET v = hex(randomblob(1500)); PRAGMA wal_checkpoint(PASSIVE); UPDATE t SET v = hex(randomblob(1500));").unwrap();
            assert!(before == snapshot.read_pages(1, snapshot.commit_pages).unwrap(), "in the main file: {is_in_the_main_file}");
            if !is_in_the_main_file {
                // Nobody can do that to a WAL that SQLite keeps for us. If somebody replaces the file, nothing of it may go up.
                let mut wal = std::fs::read(wal_path_for(&db)).unwrap();
                wal[WAL_HEADER_SIZE..].chunks_mut(WAL_FRAME_HEADER_SIZE + snapshot.page_size).for_each(|frame| frame[8] ^= 1);
                std::fs::write(wal_path_for(&db), wal).unwrap();
                assert!(snapshot.read_pages(1, snapshot.commit_pages).unwrap_err().to_string().contains("replaced the WAL"));
            }
            drop((snapshot, app));
            let _ = std::fs::remove_dir_all(&dir);
        }
    }
}
