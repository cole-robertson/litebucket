//! Raw SQLite C-ABI VFS callbacks, in-memory sidecar files, URI parsing, and router VFS.

use std::borrow::Cow;
use std::ffi::{CString, c_void};

use litebucket_cas::settings::yes_or_no;

use crate::crypto::KeyTexts;
use crate::wal_replicator::normalize_page1_for_vfs;

use super::*;

// ============================================================================
// Raw SQLite C-ABI VFS Implementation (`rusqlite::ffi`)
// ============================================================================

/// What SQLite has done since it asked for the size of the file. A rollback asks first, and then puts the old pages back. A COMMIT only asks if
/// the last pages of the transaction are free again. Then it writes one page at the new end, and nothing after that.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub(super) enum SinceTheSize {
    #[default]
    NotAsked,
    Asked,
    WroteTheEnd,
    PutsBack,
}

impl SinceTheSize {
    fn write(&mut self, behind_the_end: bool) {
        *self = match self {
            Self::NotAsked => Self::NotAsked,
            Self::Asked if behind_the_end => Self::WroteTheEnd,
            _ => Self::PutsBack,
        };
    }

    fn is_a_rollback(self) -> bool {
        matches!(self, Self::Asked | Self::PutsBack)
    }
}

#[repr(C)]
pub(super) struct S3MainFile {
    pub(super) base: ffi::sqlite3_file,
    pub(super) state: *mut S3DbState,
    pub(super) lock_level: c_int,
    pub(super) shared_commits: u64,
    pub(super) shared_reset_gen: u64,
    pub(super) last_seen_reset_gen: u64,
    pub(super) recorded_data_read: bool,
    /// By how much the schema version is shifted in the page 1 that SQLite has, and what it is with that.
    pub(super) schema_shift: u32,
    pub(super) schema_given: u32,
    /// The list of tables in it, see [`tables_on_page_1`]. `None`: SQLite has no page 1 yet.
    pub(super) tables: Option<Option<u64>>,
    /// `PRAGMA locking_mode = EXCLUSIVE`
    pub(super) exclusive: bool,
    pub(super) sqlite: HostSqlite,
    /// Until SQLite tells whose file this is. Null if there is nothing to say about its name.
    pub(super) unclear: *mut UnclearName,
    /// SQLite synced again after a failed commit: to roll back, or because COMMIT was run again.
    /// Only a commit goes on to `SQLITE_FCNTL_COMMIT_PHASETWO`, which refuses it.
    pub(super) synced_after_failure: bool,
    /// The last `xSync` was taken for the end of a rollback, and dropped pages. If it was a commit after all, phase two refuses it, too.
    pub(super) taken_for_rollback: bool,
    pub(super) since_the_size: SinceTheSize,
    /// The same COMMIT again has got its I/O error. What comes next is the rollback, whatever it looks like: if that never worked, this
    /// connection would never read again.
    pub(super) refused_again: bool,
    /// An `xSync` has saved the commit, and SQLite hasn't finished it yet. If another `xSync` comes before that, it takes it back.
    pub(super) waits_for_phase_two: bool,
    /// Change counter of the page 1 that SQLite works from: the last one it read or committed here.
    /// A commit writes page 1 with a higher one, and a rollback puts this one back.
    pub(super) page1_counter: Option<u32>,
    /// That page 1 says that the database is in WAL mode. Then the counter stays the same from commit to commit, and what SQLite
    /// writes here is always a checkpoint: a rollback only drops its part of the WAL.
    pub(super) page1_wal: bool,
    /// This connection has committed since it last unlocked: `locking_mode = EXCLUSIVE`. Only then
    /// does SQLite commit without writing page 1.
    pub(super) committed_since_unlock: bool,
    /// See [`OpenDatabases`].
    pub(super) name: u64,
    /// The next upload is a part of a commit with a super-journal.
    pub(super) has_super_journal: bool,
    /// Where SQLite has the connection that uses this file, see [`may_not_use`]. Null if it has never told.
    pub(super) user: *const *mut ffi::sqlite3,
    /// This connection is in [`overtaken_connections`] because of this file.
    pub(super) overtaken: Option<usize>,
}

/// In Ruby, nobody may wait for others while SQLite has the connection: the `sqlite3` gem keeps Ruby's global lock meanwhile, so the others can't end
/// their queries. A busy handler can let them go on. But if one of them uses the same connection, it waits for that and keeps the lock, which the
/// handler needs to come back: the process stands still for good.
pub(super) fn is_ruby() -> bool {
    #[cfg(unix)]
    {
        use std::sync::atomic::AtomicU8;
        static RUBY: AtomicU8 = AtomicU8::new(0);
        if RUBY.load(Ordering::Relaxed) == 0 {
            let here = unsafe { !libc::dlsym(libc::RTLD_DEFAULT, c"rb_thread_wait_for".as_ptr()).is_null() };
            RUBY.store(if here { 2 } else { 1 }, Ordering::Relaxed);
        }
        RUBY.load(Ordering::Relaxed) == 2
    }
    #[cfg(not(unix))]
    false
}

/// These have a transaction open that others have overtaken: they have written into one of its databases since it began. Nothing of it may be
/// saved any more, also not in its other databases. Each connection is in here once per such database, by its address.
pub(super) fn overtaken_connections() -> &'static Mutex<Vec<usize>> {
    static ALL: PerProcess<Mutex<Vec<usize>>> = PerProcess::new();
    ALL.get_or_init(Mutex::default)
}

impl S3MainFile {
    /// Only while SQLite takes a lock, reads or writes.
    pub(super) unsafe fn connection(&self) -> usize {
        if self.user.is_null() { 0 } else { unsafe { *self.user as usize } }
    }

    /// The error for a page that we can't give to SQLite. After an I/O error, it ends the transaction by itself. If the app catches the error and goes on,
    /// each of its next writes is a transaction of its own, and what it wrote before is gone: half of it would be saved. After an interrupt, SQLite leaves
    /// the transaction as it is if the statement only reads. (A function that this statement has called can have written, and that stays, as after any
    /// error but an I/O error.) As above, only while SQLite is at work.
    ///
    /// **A write to a full-text table reads,** with a statement of its own. After an I/O error in that one, SQLite rolls everything back at once, in the
    /// middle of FTS5's work. That then goes on with "there are no texts yet", and saves it with the next write. After an interrupt, SQLite only rolls
    /// back when the statement that writes has ended. (SQLite 3.55.0 has cured this in FTS5.) A query that is open beside it can be the one that asked:
    /// after an interrupt, its transaction would stay, whatever is half-written there. So then it's an I/O error, too.
    pub(super) unsafe fn no_such_page(&self) -> c_int {
        let connection = unsafe { self.connection() } as *mut ffi::sqlite3;
        let interrupts = !connection.is_null() && unsafe { (self.sqlite.may_interrupt)(connection) } != 0;
        // Not "locked" or "busy", although a transaction survives those as well: SQLite's backup takes them for "try again", goes on with the next page, and
        // leaves this one out. A query that is still open beside the backup looks to us as if it asked for the page. And not "aborted": `sqlite3_get_table()`
        // and `applyChangeset()` in Node take that for an answer of their own, and nobody hears of the error.
        if interrupts { ffi::SQLITE_INTERRUPT } else { ffi::SQLITE_IOERR_READ }
    }

    /// Others have overtaken this transaction, here or in another one of its databases. As above, only while SQLite is at work.
    pub(super) unsafe fn may_save_nothing(&self) -> bool {
        overtaken_connections().lock().contains(&unsafe { self.connection() })
    }

    /// The transaction is over.
    pub(super) fn no_longer_overtaken(&mut self) {
        if let Some(connection) = self.overtaken.take() {
            let mut all = overtaken_connections().lock();
            if let Some(at) = all.iter().position(|&c| c == connection) {
                all.swap_remove(at);
            }
        }
    }
}

impl S3MainFile {
    /// Fail a `PRAGMA` with [`LOST_COMMIT`]. `az` is the argument of `SQLITE_FCNTL_PRAGMA`: SQLite shows
    /// the text in its first element, and frees it.
    pub(super) unsafe fn lost_commit(&self, az: *mut *mut c_char) -> c_int {
        unsafe { *az = (self.sqlite.text)(LOST_COMMIT.as_ptr()) };
        ffi::SQLITE_ABORT_ROLLBACK
    }
}

/// [`flush_and_confirm`] for the connection whose `S3MainFile` is at `file_id`.
pub(super) fn flush_connection(file_id: usize, inner: &Arc<Mutex<DbInner>>) -> Result<bool, VfsError> {
    let own = inner.lock().connection_commits.get(&file_id).map(|own| Arc::clone(&own.fate));
    let result = flush_and_confirm(inner, own.as_ref());
    if matches!(result, Err(VfsError::Fenced)) {
        let mut g = inner.lock();
        g.loss_unreported = false;
        if let Some(own) = g.connection_commits.get_mut(&file_id).filter(|own| is_lost(&own.fate)) {
            own.reported = true;
            mark_thread_loss_reported(&own.fate);
        }
    }
    result
}

#[repr(C)]
pub(super) struct MemFile {
    pub(super) base: ffi::sqlite3_file,
    pub(super) data: *mut MemData,
}

/// A journal or a temporary file.
#[derive(Default)]
pub(super) struct MemData {
    pub(super) bytes: Vec<u8>,
    /// SQLite has written the name of a super-journal into it. A rollback reads no further than that.
    pub(super) has_name: bool,
    /// It is a super-journal.
    pub(super) is_super: bool,
}

/// The databases that SQLite has open through us, by their full names, and how often.
pub(super) struct OpenDatabases;

impl OpenDatabases {
    pub(super) fn all() -> &'static Mutex<HashMap<u64, usize>> {
        static ALL: PerProcess<Mutex<HashMap<u64, usize>>> = PerProcess::new();
        ALL.get_or_init(Default::default)
    }

    pub(super) fn key(name: &[u8]) -> u64 {
        let mut hasher = std::hash::DefaultHasher::new();
        std::hash::Hash::hash(name, &mut hasher);
        std::hash::Hasher::finish(&hasher)
    }

    /// Returns its key.
    pub(super) fn opened(z_name: *const c_char) -> u64 {
        let key = Self::key(unsafe { CStr::from_ptr(z_name) }.to_bytes());
        *Self::all().lock().entry(key).or_default() += 1;
        key
    }

    pub(super) fn closed(key: u64) {
        if let std::collections::hash_map::Entry::Occupied(mut times) = Self::all().lock().entry(key) {
            *times.get_mut() -= 1;
            if *times.get() == 0 {
                times.remove();
            }
        }
    }

    /// Whether this is what SQLite writes into a super-journal for one of them: the full name of its journal. A local file can have the same name.
    /// Then its journal is on the disk now, and ours never is. In doubt: no.
    pub(super) fn has_journal(written: &[u8]) -> bool {
        let Some(name) = written.strip_suffix(b"-journal\0") else { return false };
        let on_disk = || std::str::from_utf8(&written[..written.len() - 1]).map_or(true, |journal| Path::new(journal).try_exists().unwrap_or(true));
        Self::all().lock().contains_key(&Self::key(name)) && !on_disk()
    }
}

pub(super) static MAIN_IO_METHODS: ffi::sqlite3_io_methods = ffi::sqlite3_io_methods {
    iVersion: 1,
    xClose: Some(main_close),
    xRead: Some(main_read),
    xWrite: Some(main_write),
    xTruncate: Some(main_truncate),
    xSync: Some(main_sync),
    xFileSize: Some(main_file_size),
    xLock: Some(main_lock),
    xUnlock: Some(main_unlock),
    xCheckReservedLock: Some(main_check_reserved_lock),
    xFileControl: Some(main_file_control),
    xSectorSize: Some(main_sector_size),
    xDeviceCharacteristics: Some(main_device_characteristics),
    xShmMap: None,
    xShmLock: None,
    xShmBarrier: None,
    xShmUnmap: None,
    xFetch: None,
    xUnfetch: None,
};

pub(super) static MEM_IO_METHODS: ffi::sqlite3_io_methods = ffi::sqlite3_io_methods {
    iVersion: 1,
    xClose: Some(mem_close),
    xRead: Some(mem_read),
    xWrite: Some(mem_write),
    xTruncate: Some(mem_truncate),
    xSync: Some(mem_sync),
    xFileSize: Some(mem_file_size),
    xLock: Some(mem_noop_lock),
    xUnlock: Some(mem_noop_lock),
    xCheckReservedLock: Some(mem_check_reserved),
    xFileControl: Some(mem_file_control),
    xSectorSize: Some(mem_sector_size),
    xDeviceCharacteristics: Some(main_device_characteristics),
    xShmMap: None,
    xShmLock: None,
    xShmBarrier: None,
    xShmUnmap: None,
    xFetch: None,
    xUnfetch: None,
};

pub(super) unsafe extern "C" fn main_close(file: *mut ffi::sqlite3_file) -> c_int {
    if file.is_null() {
        return ffi::SQLITE_OK;
    }
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let file_id = file as usize;
        let f = unsafe { &mut *(file as *mut S3MainFile) };
        if !f.unclear.is_null() {
            drop(unsafe { Box::from_raw(std::mem::replace(&mut f.unclear, ptr::null_mut())) });
        }
        f.no_longer_overtaken(); // the next connection can get the same address
        if !f.state.is_null() {
            OpenDatabases::closed(f.name);
            let state = unsafe { Box::from_raw(f.state) };
            f.state = ptr::null_mut();
            if !state.made_in.is_this_process() {
                // Leak it. The parent still owns the staged commits, the lease and the files.
                std::mem::forget(state);
                return ffi::SQLITE_OK;
            }
            // Release writer lock & unconditionally drain any buffered/in-flight Batched writes on close!
            {
                let mut g = state.inner.lock();
                g.shared_readers.remove(&file_id);
                g.readers_with_data_reads.remove(&file_id);
                g.no_longer_left_behind(file_id);
                g.readers_drained.notify_all();
                g.connection_commits.remove(&file_id);
                if g.writer_owner == Some(file_id) {
                    g.writer_owner = None;
                    g.writer_lock_level = ffi::SQLITE_LOCK_NONE;
                    g.writer_base_commits = None;
                    g.own_commit_loaded = false;
                    g.writer_base_reset_gen = None;
                    g.failed_sync_in_txn = false;
                    g.lost_pages.clear();
                    if !g.mutant_hooks.skip_dirty_clear_on_fence {
                        g.dirty_pages.clear();
                        g.pending_truncate_pages = None;
                    }
                }
                let _ = g.apply_pending_refresh_if_idle();
            }
            // On final handle close (`strong_count <= 2`), unconditionally drain ALL staged &
            // in-flight writes; when other pooled handles remain open, perform a single flush pass
            // so closing one idle pooled connection cannot spin indefinitely under active writes.
            let flush_res = {
                let is_the_last = Arc::strong_count(&state.inner) <= 2;
                let _says = SaysWhatWaits::of(std::slice::from_ref(&state.inner));
                if is_the_last { drain_all_staged_unlocked(&state.inner, false) } else { flush_staged_unlocked(&state.inner) }
            };
            if let Err(e) = flush_res {
                let prefix = state.inner.lock().prefix.clone();
                warn!(%prefix, error = %e, "s3ltx flush on close failed");
                keep_until_saved(&state.inner);
            } else {
                let_go_if_saved(&state.inner);
            }
            // Without this connection.
            let inner = Arc::clone(&state.inner);
            drop(state);
            release_write_lease_if_nobody_is_there(&inner);
        }
        ffi::SQLITE_OK
    }))
    .unwrap_or(ffi::SQLITE_IOERR_CLOSE)
}

pub(super) unsafe extern "C" fn main_read(
    file: *mut ffi::sqlite3_file,
    buf: *mut c_void,
    i_amt: c_int,
    i_ofst: ffi::sqlite3_int64,
) -> c_int {
    if i_amt == 0 {
        return ffi::SQLITE_OK;
    }
    if i_amt < 0 || i_ofst < 0 || file.is_null() || buf.is_null() {
        return ffi::SQLITE_IOERR_READ;
    }
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let file_id = file as usize;
        let f = unsafe { &mut *(file as *mut S3MainFile) };
        if f.state.is_null() {
            return ffi::SQLITE_IOERR_READ;
        }
        let state = unsafe { &*f.state };
        // Otherwise its lock has been checked. SQLite takes none with `?nolock=1`.
        if f.lock_level == ffi::SQLITE_LOCK_NONE && unsafe { may_not_use(f) } {
            return ffi::SQLITE_CANTOPEN;
        }
        let out = unsafe { std::slice::from_raw_parts_mut(buf as *mut u8, i_amt as usize) };
        let is_header_version_probe = i_ofst == 24 && i_amt == 16;

        // Zero-mutex concurrent warm L1 read fast path (shared `RwLock::read` into SharedRamCache):
        // Multiple pooled reader threads execute in parallel across cores without acquiring `Mutex<DbInner>`!
        // Not page 1: its schema version may have to be shifted.
        if i_ofst != 0 && f.lock_level == ffi::SQLITE_LOCK_SHARED && (f.recorded_data_read || is_header_version_probe) {
            let fr = state.lock_fast_read();
            if let Some(fr) = fr
                && fr.enabled
                && (!is_header_version_probe || f.last_seen_reset_gen == fr.pager_reset_gen)
                && let Some((db_id, ref pool)) = fr.shared_cache
            {
                let page_size = fr.page_size;
                let total_bytes = (fr.commit_pages as u64).saturating_mul(page_size as u64);
                let req_start = i_ofst as u64;
                let req_len = i_amt as usize;
                if req_start < total_bytes {
                    let avail = (total_bytes - req_start).min(req_len as u64) as usize;
                    if pool.copy_range_fast(db_id, page_size, req_start, avail, out) {
                        state.fast_read_hits.fetch_add(1, Ordering::Relaxed);
                        if avail < req_len {
                            out[avail..].fill(0);
                            return ffi::SQLITE_IOERR_SHORT_READ;
                        }
                        return ffi::SQLITE_OK;
                    }
                }
            }
        }

        if state.is_inherited() {
            return ffi::SQLITE_IOERR_READ;
        }
        let mut g = state.inner.lock();
        g.last_activity_at = Instant::now();
        let is_writer = g.writer_owner == Some(file_id);
        // SQLite's own copy of a lost page is gone, and it goes on with the old one. If it writes that one back, it proves nothing.
        if g.failed_sync_in_txn && is_writer && !is_header_version_probe {
            let read = i_ofst as u64..i_ofst as u64 + i_amt as u64;
            if g.lost_pages.range(read).next().is_some() {
                g.lost_pages.insert(u64::MAX); // nobody writes there, so it stays until the transaction ends
            }
        }
        // SQLite begins with the version, or with all of page 1 if its cache is empty, and doesn't read them again later.
        if i_ofst != 0 && !is_header_version_probe && g.left_behind.contains(&file_id) {
            set_last_vfs_error("a newer version was loaded in the middle of this transaction: roll it back, and run it again");
            return unsafe { f.no_such_page() };
        }
        // Not an I/O error: SQLite would end the transaction by itself, and the app's next statement would be one of its own.
        if let Some(gone) = g.gone_pages.get(&file_id).filter(|_| !f.exclusive && g.page_size > 0) {
            let size = g.page_size as u64;
            let mut pages = i_ofst as u64 / size + 1..=(i_ofst as u64 + i_amt as u64 - 1) / size + 1;
            let its_own = |page: u32| is_writer && g.dirty_pages.contains_key(page);
            if pages.any(|page| gone.contains(&(page as u32)) && !its_own(page as u32)) {
                set_last_vfs_error("this transaction began with commits that were refused since: roll it back, and run it again");
                // In a `COMMIT`, only the plain code leaves the transaction open. After any other, SQLite rolls back by itself, and one more `RELEASE`, or
                // `commit()` in Python, says OK without asking us.
                return if f.lock_level >= ffi::SQLITE_LOCK_EXCLUSIVE { ffi::SQLITE_BUSY } else { ffi::SQLITE_BUSY_SNAPSHOT };
            }
        }
        if !is_header_version_probe && f.lock_level >= ffi::SQLITE_LOCK_SHARED {
            g.readers_with_data_reads.insert(file_id);
            f.recorded_data_read = true;
        }

        let page_size = g.page_size;
        if page_size == 0 {
            return ffi::SQLITE_IOERR_READ;
        }
        let total_bytes = (g.effective_pages_for(is_writer) as u64).saturating_mul(page_size as u64);
        let req_start = i_ofst as u64;
        let req_len = i_amt as usize;

        if req_start >= total_bytes {
            if is_header_version_probe {
                f.last_seen_reset_gen = g.pager_reset_gen;
                g.no_longer_left_behind(file_id);
            }
            out.fill(0);
            return ffi::SQLITE_IOERR_SHORT_READ;
        }

        let avail = (total_bytes - req_start).min(req_len as u64) as usize;
        let mut copied = 0usize;
        while copied < avail {
            let cur = req_start + copied as u64;
            let pgno = (cur / page_size as u64) as u32 + 1;
            let in_page = (cur % page_size as u64) as usize;
            let take = (avail - copied).min(page_size - in_page);
            let plan = match g.try_copy_page_cached(pgno, is_writer, in_page, &mut out[copied..copied + take]) {
                CopyPageResult::Copied => {
                    copied += take;
                    continue;
                }
                CopyPageResult::Wait(flight) => {
                    drop(g);
                    flight.wait();
                    g = state.inner.lock();
                    continue;
                }
                CopyPageResult::Fetch(plan) => plan,
                CopyPageResult::Err(e) => {
                    set_last_vfs_error(format!("read failed for pgno {pgno}: {e}"));
                    return unsafe { f.no_such_page() };
                }
            };
            // Register singleflight entries for EVERY page in `plan.batch` so concurrent readers
            // hitting this page (or any neighbor in our coalesced batch) wait on this single HTTP
            // Range GET instead of thundering-herding S3/R2!
            let flight = Arc::new(PageFlight::new());
            let mut registered_pgnos = Vec::with_capacity(plan.batch.len());
            for &(b_pgno, _) in &plan.batch {
                if let std::collections::hash_map::Entry::Vacant(e) =
                    g.in_flight_pages.entry(b_pgno)
                {
                    e.insert(Arc::clone(&flight));
                    registered_pgnos.push(b_pgno);
                }
            }
            let flight_guard = PageFlightGuard {
                inner: Arc::clone(&state.inner),
                pgnos: registered_pgnos,
                flight,
                cleaned: false,
            };
            // Drop `state.inner.lock()` across the S3 HTTP Range GET + AES-GCM decryption so
            // cold page faults on large DBs NEVER block concurrent warm readers or writers!
            // Keep `g` moved/uninitialized while `flight_guard` is live so any panic unwind drops
            // `g_inner` BEFORE `flight_guard` and can never self-deadlock on `state.inner.lock()`.
            drop(g);
            let started = Instant::now();
            let page = match plan.fetch() {
                Ok(fetched) => {
                    let asked_the_bucket = matches!(fetched, Fetched::FromBucket(_)).then(|| started.elapsed());
                    let decoded = match decode_cold_page_batch(&plan, fetched) {
                        Ok(d) => d,
                        Err(e) => {
                            set_last_vfs_error(format!("read decode failed for pgno {pgno}: {e}"));
                            return unsafe { f.no_such_page() };
                        }
                    };
                    let mut g_inner = state.inner.lock();
                    if let Some(took) = asked_the_bucket {
                        g_inner.range_latency.record(took);
                    }
                    let commit_pages = g_inner.commit_pages;
                    let mut target_page = None;
                    for (idx, (b_pgno, b_start, page)) in decoded.into_iter().enumerate() {
                        let still_current = g_inner
                            .page_index
                            .get(b_pgno)
                            .map(|cur_loc| cur_loc.key == plan.loc.key && cur_loc.file == plan.loc.file && cur_loc.start == b_start)
                            .unwrap_or(false);
                        if idx == 0 {
                            target_page = Some((still_current, page));
                        } else if still_current {
                            if is_sqlite_btree_structural_page(b_pgno, &page, commit_pages) {
                                g_inner.cache.insert_main(b_pgno, page);
                            } else {
                                g_inner.cache.insert(b_pgno, page);
                            }
                        }
                    }
                    let result = if let Some((still_current, page)) = target_page {
                        let overridden = (is_writer && g_inner.dirty_pages.contains_key(pgno))
                            || g_inner.staged_pages.contains_key(&pgno)
                            || g_inner.flushing_pages.contains_key(&pgno);
                        if still_current && !overridden {
                            // Insert requested page LAST so read-ahead never evicts it from tiny L1.
                            // Page 1 & B-tree interior pages enter S3-FIFO Main directly so sequential
                            // table scans can never evict B-tree roots.
                            if is_sqlite_btree_structural_page(pgno, &page, commit_pages) {
                                g_inner.cache.insert_main(pgno, page.clone());
                            } else {
                                g_inner.cache.insert(pgno, page.clone());
                            }
                            Some(page)
                        } else {
                            // A concurrent refresh/write superseded this page while off-lock; re-read!
                            None
                        }
                    } else {
                        None
                    };
                    // Wake all coalesced readers AFTER pages are inserted into L1!
                    flight_guard.finish_with_guard(&mut g_inner);
                    g = g_inner;
                    match result {
                        Some(page) => page,
                        None => continue,
                    }
                }
                Err(S3Error::NotFound(_)) => {
                    // Rare concurrent compaction GC 404: re-acquire lock and recover via manifest.
                    let mut g_inner = state.inner.lock();
                    flight_guard.finish_with_guard(&mut g_inner);
                    g = g_inner;
                    match g.read_page_for(pgno, is_writer) {
                        Ok(page) => page,
                        Err(e) => {
                            set_last_vfs_error(format!("read recovery failed for pgno {pgno}: {e}"));
                            return unsafe { f.no_such_page() };
                        }
                    }
                }
                Err(e) => {
                    set_last_vfs_error(format!("S3 range read failed for pgno {pgno}: {e}"));
                    return unsafe { f.no_such_page() };
                }
            };
            out[copied..copied + take].copy_from_slice(&page[in_page..in_page + take]);
            copied += take;
        }

        // Capture the real committed SQLite Page 1 File Change Counter (bytes 24..28) BEFORE
        // substituting any synthetic `pager_reset_gen` token, so our defense-in-depth commit
        // barrier always knows the true committed counter at `current_txid`.
        // With older versions, a database could get into WAL mode. An app that sets the exclusive locking itself gets out of it here,
        // with its next commit. For any other, see `explain_wal_mode`.
        if i_ofst == 0 && f.exclusive {
            normalize_page1_for_vfs(1, &mut out[..avail]);
        }

        if (!is_writer || !g.dirty_pages.contains_key(1))
            && req_start <= 24
            && req_start + (avail as u64) >= 28
        {
            let cc_off = (24 - req_start) as usize;
            let real_cc = u32::from_be_bytes([
                out[cc_off],
                out[cc_off + 1],
                out[cc_off + 2],
                out[cc_off + 3],
            ]);
            let prev_cc_missing = g.last_committed_change_counter.is_none();
            g.last_committed_change_counter = Some(real_cc);
            if i_ofst == 0 {
                f.page1_counter = Some(real_cc);
                f.page1_wal = out[18..20].contains(&2);
            }
            if prev_cc_missing {
                g.sync_fast_read();
            }
        }

        if i_ofst == 0 || is_header_version_probe {
            g.no_longer_left_behind(file_id);
        }

        // CRITICAL SQLITE PCACHE INVALIDATION:
        // SQLite's `sqlite3PagerSharedLock` probes bytes 24..40 (`dbFileVers`) to decide whether
        // to purge its in-memory `PCache`. After a remote LTX apply or 412 fence, a remote writer
        // may have produced the exact same 4-byte File Change Counter as our discarded local commit!
        // Returning a unique `pager_reset_gen` token once guarantees `pager_reset()` purges 100%
        // of stale pages from SQLite's `PCache` before SQLite re-reads real Page 1 at offset 0.
        if i_ofst == 24 && i_amt == 16 && avail == 16 && f.last_seen_reset_gen != g.pager_reset_gen {
            let reset_gen = g.pager_reset_gen;
            let token = 0x8000_0000_0000_0000u64 | (reset_gen & 0x7FFF_FFFF_FFFF_FFFF);
            out[0..8].copy_from_slice(&token.to_be_bytes());
            f.last_seen_reset_gen = reset_gen;
        } else if i_ofst == 0
            && avail >= 100
            && f.lock_level >= ffi::SQLITE_LOCK_SHARED
            && f.last_seen_reset_gen != f.shared_reset_gen
        {
            // Fresh connections with an empty SQLite PCache skip the 16-byte `dbFileVers` probe
            // at offset 24 and read Page 1 directly at offset 0; sync `last_seen_reset_gen` to
            // the generation observed when `SHARED` was acquired so `RESERVED` never livelocks.
            f.last_seen_reset_gen = f.shared_reset_gen;
        }
        if i_ofst == 0 {
            if avail > 100 {
                // If the whole list of tables is here, we can see whether it is another one, and SQLite has to
                // see that too. If not, only `shift_schema` tells. The same list keeps its version: in a small
                // database every commit of others brings all pages, and if each of them shifted, SQLite could
                // give up with "database schema has changed".
                let tables = Some(tables_on_page_1(&out[..avail]));
                if f.tables.is_some() && f.tables != tables {
                    g.shift_schema();
                }
                if f.tables != tables || tables == Some(None) {
                    // By chance, the next version could be the one that SQLite has.
                    let next = |shift: u32| schema_version_of(&out[..avail]).unwrap_or(0).wrapping_add(shift);
                    while f.tables.is_some() && f.schema_shift != g.schema_shift && counted_on(f.schema_given, next(g.schema_shift)) {
                        g.shift_schema();
                    }
                    f.schema_shift = g.schema_shift;
                }
                f.tables = tables;
            } else {
                f.schema_shift = g.schema_shift;
            }
            shift_schema_version(&mut out[..avail], f.schema_shift);
            f.schema_given = schema_version_of(&out[..avail]).unwrap_or(0);
        }

        // When it opens the file, SQLite reads 100 bytes, before anybody can have set the locking mode.
        if i_ofst == 0 && avail > 100 && out[18..20].contains(&2) {
            drop(g);
            explain_wal_mode(state);
        }

        if avail < req_len {
            out[avail..].fill(0);
            ffi::SQLITE_IOERR_SHORT_READ
        } else {
            ffi::SQLITE_OK
        }
    }))
    .unwrap_or(ffi::SQLITE_IOERR_READ)
}

pub(super) unsafe extern "C" fn main_write(
    file: *mut ffi::sqlite3_file,
    buf: *const c_void,
    i_amt: c_int,
    i_ofst: ffi::sqlite3_int64,
) -> c_int {
    if i_amt == 0 {
        return ffi::SQLITE_OK;
    }
    if i_amt < 0 || i_ofst < 0 || file.is_null() || buf.is_null() {
        return ffi::SQLITE_IOERR_WRITE;
    }
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let f = unsafe { &mut *(file as *mut S3MainFile) };
        if f.state.is_null() {
            return ffi::SQLITE_IOERR_WRITE;
        }
        let state = unsafe { &*f.state };
        // With a shared cache and `locking_mode = EXCLUSIVE`, the lock can be that of another connection.
        if unsafe { may_not_use(f) } {
            return ffi::SQLITE_CANTOPEN;
        }
        if state.is_inherited() {
            return ffi::SQLITE_IOERR_WRITE;
        }
        let mut src = Cow::Borrowed(unsafe { std::slice::from_raw_parts(buf as *const u8, i_amt as usize) });
        // Any other version is a real one: the app has set it, or SQLite has made a new page 1.
        let shifted = |version| f.schema_shift != 0 && counted_on(f.schema_given, version);
        if i_ofst == 0 && schema_version_of(&src).is_some_and(shifted) {
            shift_schema_version(src.to_mut(), f.schema_shift.wrapping_neg());
        }
        if i_ofst == 0 && f.tables != Some(tables_on_page_1(&src)) {
            f.tables = Some(None); // SQLite has made or changed its list itself, and we haven't seen it
        }
        let wal_mode = i_ofst == 0 && src.get(18..20).is_some_and(|mode| mode.contains(&2));
        if wal_mode {
            normalize_page1_for_vfs(1, src.to_mut());
        }
        let mut g = state.inner.lock();
        if g.pin_txid.is_some() {
            return ffi::SQLITE_READONLY;
        }
        f.since_the_size.write((i_ofst as u64) >= u64::from(g.effective_pages_for(false)) * g.page_size as u64);
        if g.failed_sync_in_txn && !g.mutant_hooks.disable_rollback_sync_suppression {
            // Ignore rollback page restorations after a failed xSync so local state stays pristine. In batched mode, that
            // sync has also fenced us. An error here would end the rollback, and SQLite would keep the failed pages.
            let (page_size, mut offset) = (g.page_size.max(1), i_ofst as u64);
            for piece in src.chunks(page_size) {
                let (pgno, at) = ((offset / page_size as u64) as u32 + 1, (offset % page_size as u64) as usize);
                if g.has_piece(pgno, at, piece) {
                    g.lost_pages.remove(&offset);
                } else {
                    g.lost_pages.insert(offset);
                }
                offset += piece.len() as u64;
            }
            return ffi::SQLITE_OK;
        }
        if wal_mode && g.has_sqlite_page_1(&src) {
            // Nothing else is new, so it is `PRAGMA journal_mode = WAL`, and `main_file_control` hasn't seen the locking mode:
            // the database is attached, or SQLite had prepared the statement before. It now puts page 1 back, as in any rollback.
            drop(g);
            refuse_wal(state);
            return ffi::SQLITE_IOERR_WRITE;
        }
        if wal_mode {
            // A copy of a database in WAL mode, made with SQLite's backup. This connection has to read page 1 again.
            f.last_seen_reset_gen = g.pager_reset_gen.wrapping_sub(1);
        }

        let page_size = g.page_size;
        if page_size == 0 {
            return ffi::SQLITE_IOERR_WRITE;
        }
        if src.len() < page_size {
            g.dirty_pages.note_small_page(i_ofst as u64);
        }
        let mut written = 0usize;
        while written < src.len() {
            let cur = (i_ofst as u64).saturating_add(written as u64);
            let pgno = (cur / page_size as u64) as u32 + 1;
            let in_page = (cur % page_size as u64) as usize;
            let take = (src.len() - written).min(page_size - in_page);

            let page = if in_page == 0 && take == page_size {
                src[written..written + take].to_vec()
            } else {
                let mut base = match g.dirty_pages.get(pgno) {
                    Ok(Some(existing)) => existing,
                    Ok(None) => match g.read_page(pgno) {
                        Ok(p) => p,
                        Err(_) => return ffi::SQLITE_IOERR_WRITE,
                    },
                    Err(e) => {
                        set_last_vfs_error(format!("dirty spill read failed for pgno {pgno}: {e}"));
                        return ffi::SQLITE_IOERR_WRITE;
                    }
                };
                base[in_page..in_page + take].copy_from_slice(&src[written..written + take]);
                base
            };
            if g.dirty_pages.insert(pgno, page).is_err() {
                return ffi::SQLITE_IOERR_WRITE;
            }
            written += take;
        }
        ffi::SQLITE_OK
    }))
    .unwrap_or(ffi::SQLITE_IOERR_WRITE)
}

pub(super) unsafe extern "C" fn main_truncate(
    file: *mut ffi::sqlite3_file,
    size: ffi::sqlite3_int64,
) -> c_int {
    if file.is_null() || size < 0 {
        return ffi::SQLITE_IOERR_TRUNCATE;
    }
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let f = unsafe { &*(file as *const S3MainFile) };
        if f.state.is_null() {
            return ffi::SQLITE_IOERR_TRUNCATE;
        }
        let state = unsafe { &*f.state };
        if state.is_inherited() {
            return ffi::SQLITE_IOERR_TRUNCATE;
        }
        {
            let mut g = state.inner.lock();
            if g.pin_txid.is_some() {
                return ffi::SQLITE_READONLY;
            }
            if g.failed_sync_in_txn && !g.mutant_hooks.disable_rollback_sync_suppression {
                // Ignore rollback page restorations after a failed xSync so local state stays pristine.
                return ffi::SQLITE_OK;
            }
            if g.own_commit_loaded {
                return ffi::SQLITE_OK;
            }
            if g.page_size == 0 {
                return ffi::SQLITE_IOERR_TRUNCATE;
            }
            let new_pages = (size as usize).div_ceil(g.page_size) as u32;
            if g.dirty_pages.is_empty() && new_pages <= g.effective_pages_for(false) {
                // Too late for the last commit, which has taken its size from page 1. Or SQLite takes that commit back, because
                // the one of another database has failed: then its last pages have to stay.
                // Not noted either if the size is the same, as with small pages: the next commit would take it for its own.
                return ffi::SQLITE_OK;
            }
            g.pending_truncate_pages = Some(new_pages);
            g.dirty_pages.retain_up_to(new_pages);
        }
        ffi::SQLITE_OK
    }))
    .unwrap_or(ffi::SQLITE_IOERR_TRUNCATE)
}

pub(super) unsafe extern "C" fn main_sync(file: *mut ffi::sqlite3_file, _flags: c_int) -> c_int {
    if file.is_null() {
        return ffi::SQLITE_IOERR_FSYNC;
    }
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let f = unsafe { &mut *(file as *mut S3MainFile) };
        if f.state.is_null() {
            return ffi::SQLITE_IOERR_FSYNC;
        }
        let state = unsafe { &*f.state };
        if state.is_inherited() {
            return ffi::SQLITE_IOERR_FSYNC;
        }
        // They only say something about this `xSync`.
        let (rolls_back, takes_back_what_is_saved) = (std::mem::take(&mut f.since_the_size).is_a_rollback(), std::mem::take(&mut f.waits_for_phase_two));
        // Then it is a commit, see `SQLITE_FCNTL_SYNC`.
        let has_super_journal = std::mem::take(&mut f.has_super_journal);
        let with_others = has_super_journal && ONLY_OURS.get() != Some(true);
        let overtaken = unsafe { f.may_save_nothing() };
        let (page1, pages, look) = {
            let mut g = state.inner.lock();
            f.synced_after_failure = g.failed_sync_in_txn;
            f.taken_for_rollback = false;
            let same_commit_again = g.failed_sync_in_txn && !rolls_back && !g.lost_pages.is_empty();
            if same_commit_again && overtaken && !g.mutant_hooks.accept_repeated_commit {
                // It stays "locked" until the app rolls back. After an I/O error, below, SQLite does that, and one more `RELEASE`, or `commit()` in
                // Python, says OK without asking us.
                return ffi::SQLITE_BUSY;
            }
            f.refused_again = same_commit_again && !f.refused_again && !g.mutant_hooks.accept_repeated_commit;
            if f.refused_again {
                // Its pages are gone. If this one said OK, SQLite would go on and save the other databases. Now it takes all of them back.
                return ffi::SQLITE_IOERR_FSYNC;
            }
            // The journal mode, for writing and for reading, and from byte 24 on the change counter.
            let mut bytes = [0; 10];
            let page1 = match g.dirty_pages.copy_slice_into(1, 18, &mut bytes) {
                Ok(true) => {
                    let [write, read, .., a, b, c, d] = bytes;
                    Some((u32::from_be_bytes([a, b, c, d]), write == 2 || read == 2))
                }
                Ok(false) => None,
                Err(e) => {
                    set_last_vfs_error(format!("dirty spill read failed for pgno 1: {e}"));
                    return ffi::SQLITE_IOERR_FSYNC;
                }
            };
            if takes_back_what_is_saved && page1.is_some() {
                // This part of the `COMMIT` is saved, but another database's isn't, and SQLite takes both back. A page 1 with an older counter
                // can't be saved. With an I/O error, SQLite forgets its cache and reads again. (After "locked" it would go on with half of it, and
                // crash.) Without page 1, below, the old pages are a commit like any other.
                g.dirty_pages.clear();
                g.pending_truncate_pages = None;
                return ffi::SQLITE_IOERR_FSYNC;
            }
            // (After a failed commit nothing is buffered, so nothing can be told from it.)
            let rollback = !g.failed_sync_in_txn
                && !has_super_journal
                && !f.page1_wal
                && match page1 {
                    // Or the page 1 from before the last commit: SQLite can take back a saved part once more before it reads. Its cache is empty
                    // by then. If that failed, too, this connection would never read again.
                    Some((counter, _)) => [counter, counter.wrapping_add(1)].map(Some).contains(&f.page1_counter),
                    None => !f.committed_since_unlock || rolls_back && !takes_back_what_is_saved,
                };
            if rollback && !g.mutant_hooks.take_rollback_for_commit {
                // The end of a rollback: SQLite had written pages out and has put the old ones back.
                // Nothing to commit. (A stale commit does not get here, its counter is higher.) If it was
                // a commit after all, SQLite goes on to phase two, and it fails there.
                g.lost_pages = g.dirty_pages.written();
                f.taken_for_rollback = !g.lost_pages.is_empty();
                g.dirty_pages.clear();
                g.pending_truncate_pages = None;
                return ffi::SQLITE_OK;
            }
            let look = std::mem::take(&mut g.look_for_lease).then(|| (Arc::clone(&g.s3), g.write_lock_key()));
            (page1, g.dirty_pages.written(), look)
        };
        if let Some((s3, lock_key)) = look {
            warn_if_others_use_the_lease(s3.as_ref(), &lock_key);
        }
        let res = sync_commit_unlocked(&state.inner, overtaken);
        f.waits_for_phase_two = res.is_ok() && !f.synced_after_failure;
        if res.is_err() {
            let mut g = state.inner.lock();
            let end = g.end().max(1); // page 1 has the size, so new pages need no entry
            g.lost_pages = pages.into_iter().filter(|offset| *offset < end).collect();
        }
        let half_is_saved = PART_IS_SAVED.replace(PART_IS_SAVED.get() || f.waits_for_phase_two);
        match res {
            Ok(()) => {
                if !f.synced_after_failure {
                    if let Some((counter, wal)) = page1 {
                        (f.page1_counter, f.page1_wal) = (Some(counter), wal);
                    }
                    f.committed_since_unlock = true;
                }
                ffi::SQLITE_OK
            }
            Err(e) => {
                set_last_vfs_error(if half_is_saved { format!("{HALF_IS_SAVED} ({e})") } else { e.to_string() });
                match e {
                    // If a part is saved, the transaction must not stay open: the app would go on with that part, and save it again.
                    // Neither if a local file can be a part of it. The name of the super-journal is in its journal by now, and what the app
                    // changes there after that is never rolled back.
                    VfsError::Fenced | VfsError::Backpressure if !half_is_saved && !with_others => ffi::SQLITE_BUSY,
                    _ => ffi::SQLITE_IOERR_FSYNC,
                }
            }
        }
    }))
    .unwrap_or(ffi::SQLITE_IOERR_FSYNC)
}

pub(super) unsafe extern "C" fn main_file_size(
    file: *mut ffi::sqlite3_file,
    p_size: *mut ffi::sqlite3_int64,
) -> c_int {
    if file.is_null() || p_size.is_null() {
        return ffi::SQLITE_IOERR_FSTAT;
    }
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let file_id = file as usize;
        let f = unsafe { &mut *(file as *mut S3MainFile) };
        if f.state.is_null() {
            return ffi::SQLITE_IOERR_FSTAT;
        }
        let state = unsafe { &*f.state };
        if f.lock_level == ffi::SQLITE_LOCK_SHARED {
            let fr = state.lock_fast_read();
            if let Some(fr) = fr
                && fr.enabled
                && fr.shared_cache.is_some()
            {
                let bytes = (fr.commit_pages as i64).saturating_mul(fr.page_size as i64);
                unsafe {
                    *p_size = bytes;
                }
                return ffi::SQLITE_OK;
            }
        }
        if state.is_inherited() {
            return ffi::SQLITE_IOERR_FSTAT;
        }
        f.since_the_size = SinceTheSize::Asked;
        let g = state.inner.lock();
        let is_writer = g.writer_owner == Some(file_id);
        let bytes = (g.effective_pages_for(is_writer) as i64).saturating_mul(g.page_size as i64);
        if bytes == 0 {
            f.schema_shift = 0; // SQLite makes page 1 itself, without reading it
            f.tables = None;
        }
        unsafe {
            *p_size = bytes;
        }
        ffi::SQLITE_OK
    }))
    .unwrap_or(ffi::SQLITE_IOERR_FSTAT)
}

pub(super) unsafe extern "C" fn main_lock(file: *mut ffi::sqlite3_file, e_lock: c_int) -> c_int {
    if file.is_null() {
        return ffi::SQLITE_IOERR_LOCK;
    }
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let file_id = file as usize;
        let f = unsafe { &mut *(file as *mut S3MainFile) };
        if f.state.is_null() {
            return ffi::SQLITE_IOERR_LOCK;
        }
        let prev = f.lock_level;
        let state = unsafe { &*f.state };
        if unsafe { may_not_use(f) } {
            return ffi::SQLITE_CANTOPEN;
        }
        if state.is_inherited() {
            return ffi::SQLITE_MISUSE;
        }

        if e_lock >= ffi::SQLITE_LOCK_RESERVED {
            if prev == ffi::SQLITE_LOCK_NONE {
                let mut g = state.inner.lock();
                let _ = g.apply_pending_refresh_if_idle();
            }
            match ensure_write_lease_unlocked(
                &state.inner,
                file_id,
                prev,
                f.shared_commits,
                f.shared_reset_gen,
                f.last_seen_reset_gen,
            ) {
                Ok(()) => {}
                // It holds the write lock, and has written on top of a version that is gone. After "busy", SQLite would keep that lock and only
                // ask again until its time is over. The answer would always be the same, and nobody else could use the database. So it gets
                // the lock, and nothing is uploaded: "database is locked" at once, and the app's ROLLBACK works.
                Err(ffi::SQLITE_BUSY_SNAPSHOT) => {
                    if f.overtaken.is_none() {
                        let connection = unsafe { f.connection() };
                        f.overtaken = Some(connection);
                        overtaken_connections().lock().push(connection);
                    }
                }
                Err(rc) => return rc,
            }
            let (final_level, snap_commits, snap_reset_gen, busy_for_readers) = {
                let mut g = state.inner.lock();
                g.last_activity_at = Instant::now();
                g.shared_readers.insert(file_id);
                if e_lock == ffi::SQLITE_LOCK_EXCLUSIVE
                    && g.shared_readers.iter().any(|&id| id != file_id)
                {
                    // SQLite locking contract: hold PENDING (blocks new SHARED readers) and
                    // return SQLITE_BUSY until existing in-process SHARED readers drain so a
                    // writer can NEVER tear an active reader's B-tree scan!
                    g.writer_lock_level = ffi::SQLITE_LOCK_PENDING;
                    (ffi::SQLITE_LOCK_PENDING, g.commits, g.pager_reset_gen, true)
                } else {
                    g.writer_lock_level = e_lock;
                    (e_lock, g.commits, g.pager_reset_gen, false)
                }
            };
            f.lock_level = final_level;
            if prev == ffi::SQLITE_LOCK_NONE {
                f.shared_commits = snap_commits;
                f.shared_reset_gen = snap_reset_gen;
            }
            if busy_for_readers {
                return ffi::SQLITE_BUSY;
            }
            return ffi::SQLITE_OK;
        }

        if prev == ffi::SQLITE_LOCK_NONE && e_lock >= ffi::SQLITE_LOCK_SHARED {
            let (bg_refresh_arc, snap_commits, snap_reset_gen, is_empty_db) = {
                let mut g = wait_for_a_look(&state.inner, state.inner.lock());
                // Not with `SQLITE_BUSY`: a connection without a `busy_timeout` would fail. And not in its busy handler, or whoever meets a real lock
                // after this would have less of its time left, or none.
                while !is_ruby() && g.makes_way_for_refresh() {
                    let drained = Arc::clone(&g.readers_drained);
                    g = drained.wait_for(g, Duration::from_millis(10));
                }
                // Reject new SHARED locks while another connection holds PENDING (draining
                // existing readers before EXCLUSIVE) or is in its brief commit-publish window;
                // allow non-blocking MVCC reads while a writer is inside a slow off-lock S3 PUT!
                if g.publishing_commit
                    || (g.writer_owner.is_some()
                        && g.writer_owner != Some(file_id)
                        && g.writer_lock_level == ffi::SQLITE_LOCK_PENDING)
                {
                    return ffi::SQLITE_BUSY;
                }
                g.last_activity_at = Instant::now();
                let idle_for_swap = g.idle_for_swap();
                let mut needs_reload_sync = false;
                if idle_for_swap {
                    if g.apply_pending_refresh_if_idle() {
                        needs_reload_sync = true;
                    }
                    // After a refused commit it does that in the background, unless only this way brings the key, too.
                    let new_key = g.starts_over() && g.has_open_key();
                    if needs_reload_sync && g.pin_txid.is_none() && (new_key || !g.starts_over()) {
                        g.pending_refresh = None;
                        if let Err(e) = g.load_initial_index() {
                            set_last_vfs_error(format!("refresh before read failed: {e}"));
                            g.pending_refresh = Some(PendingRemoteRefresh::NeedsReload);
                            g.sync_fast_read();
                            return ffi::SQLITE_BUSY;
                        }
                        g.fenced &= !new_key;
                    }
                }
                let force_fence_catchup = g.fenced
                    && !g.starts_over()
                    && ((g.sync_mode == SyncMode::Strict && g.auto_refresh_on_lock)
                        || g.write_lease_enabled);
                // Otherwise batched mode looks in the background: during an outage, reads must not wait for an answer.
                let start_over = g.may_start_over_now();
                let bg = if (g.auto_refresh_on_lock || force_fence_catchup || start_over)
                    && g.pin_txid.is_none()
                    && !g.has_staged()
                    && g.flushing_pages.is_empty()
                {
                    let at_once = force_fence_catchup || (g.auto_refresh_on_lock && g.refresh_interval_ms == 0);
                    if at_once && idle_for_swap {
                        if !needs_reload_sync
                            && let Err(e) = g.catch_up_inner_opts(force_fence_catchup)
                            && g.pending_refresh.is_some()
                        {
                            set_last_vfs_error(format!("refresh before read failed: {e}"));
                            return ffi::SQLITE_BUSY;
                        }
                        start_over.then(|| Arc::clone(&state.inner))
                    } else if at_once {
                        // Another reader currently holds SHARED: fetch off-lock and defer swap
                        // until all readers unlock!
                        Some(Arc::clone(&state.inner))
                    } else {
                        let ask = std::mem::take(&mut g.making_way.ask);
                        let due = g.last_refresh.is_none_or(|t| t.elapsed() >= Duration::from_millis(g.refresh_interval_ms));
                        if start_over || ask || due && !g.starts_over() {
                            g.last_refresh = Some(Instant::now());
                            Some(Arc::clone(&state.inner))
                        } else {
                            None
                        }
                    }
                } else {
                    None
                };
                let is_empty_db = g.effective_pages_for(false) == 0;
                let told = take_reported_thread_loss(&state.inner);
                if g.connection_commits.get(&file_id).is_some_and(|own| {
                    own.reported || told.is_some_and(|told| Arc::ptr_eq(&told, &own.fate))
                }) {
                    g.connection_commits.remove(&file_id);
                }
                g.shared_readers.insert(file_id);
                (bg, g.commits, g.pager_reset_gen, is_empty_db)
            };
            f.lock_level = e_lock;
            f.shared_commits = snap_commits;
            f.shared_reset_gen = snap_reset_gen;
            if is_empty_db {
                // Empty 0-byte DBs never execute SQLite's 16-byte `dbFileVers` probe at offset 24;
                // sync `last_seen_reset_gen` here so a subsequent `SHARED -> RESERVED` write never
                // livelocks on `last_seen_reset_gen != g.pager_reset_gen`!
                f.last_seen_reset_gen = snap_reset_gen;
            }
            if let Some(arc) = bg_refresh_arc {
                spawn_background_catch_up(arc);
            }
            return ffi::SQLITE_OK;
        }

        f.lock_level = e_lock;
        ffi::SQLITE_OK
    }))
    .unwrap_or(ffi::SQLITE_IOERR_LOCK)
}

pub(super) unsafe extern "C" fn main_unlock(file: *mut ffi::sqlite3_file, e_lock: c_int) -> c_int {
    if file.is_null() {
        return ffi::SQLITE_IOERR_UNLOCK;
    }
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let file_id = file as usize;
        let f = unsafe { &mut *(file as *mut S3MainFile) };
        f.lock_level = e_lock;
        if e_lock == ffi::SQLITE_LOCK_NONE {
            f.recorded_data_read = false;
        }
        if e_lock <= ffi::SQLITE_LOCK_SHARED {
            f.committed_since_unlock = false;
        }
        if e_lock <= ffi::SQLITE_LOCK_SHARED && !f.state.is_null() {
            f.no_longer_overtaken();
            f.synced_after_failure = false;
            f.taken_for_rollback = false;
            f.refused_again = false;
            if std::mem::take(&mut f.waits_for_phase_two) {
                PART_IS_SAVED.set(false);
            }
            let state = unsafe { &*f.state };
            if !state.made_in.is_this_process() {
                return ffi::SQLITE_OK;
            }
            let trigger_bg = {
                let mut g = state.inner.lock();
                if g.writer_owner == Some(file_id) {
                    // Its own commits don't make its pages stale, and nobody else could commit since it became the writer. With its
                    // query still open, it may write again.
                    f.shared_commits = g.commits;
                    g.writer_owner = None;
                    g.writer_lock_level = ffi::SQLITE_LOCK_NONE;
                    g.writer_base_commits = None;
                    g.own_commit_loaded = false;
                    g.writer_base_reset_gen = None;
                    g.failed_sync_in_txn = false;
                    g.lost_pages.clear();
                    // Any dirty pages still lingering when the ACTIVE WRITER unlocks belonged to a
                    // rolled-back transaction. NEVER clear dirty_pages when a concurrent pooled reader
                    // unlocks SHARED -> NONE while a writer holds RESERVED/EXCLUSIVE!
                    if !g.mutant_hooks.skip_dirty_clear_on_fence
                        && (!g.dirty_pages.is_empty() || g.pending_truncate_pages.is_some())
                    {
                        g.dirty_pages.clear();
                        g.pending_truncate_pages = None;
                    }
                }
                if e_lock == ffi::SQLITE_LOCK_NONE {
                    g.shared_readers.remove(&file_id);
                    g.readers_with_data_reads.remove(&file_id);
                    g.no_longer_left_behind(file_id);
                    g.readers_drained.notify_all();
                }
                g.apply_pending_refresh_if_idle()
            };
            if trigger_bg {
                spawn_background_catch_up(Arc::clone(&state.inner));
            }
        }
        ffi::SQLITE_OK
    }))
    .unwrap_or(ffi::SQLITE_IOERR_UNLOCK)
}

pub(super) unsafe extern "C" fn main_check_reserved_lock(
    file: *mut ffi::sqlite3_file,
    p_res_out: *mut c_int,
) -> c_int {
    if file.is_null() || p_res_out.is_null() {
        return ffi::SQLITE_IOERR_CHECKRESERVEDLOCK;
    }
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let f = unsafe { &*(file as *const S3MainFile) };
        if f.state.is_null() {
            return ffi::SQLITE_IOERR_CHECKRESERVEDLOCK;
        }
        let state = unsafe { &*f.state };
        if state.is_inherited() {
            return ffi::SQLITE_IOERR_CHECKRESERVEDLOCK;
        }
        let held = state.inner.lock().writer_owner.is_some();
        unsafe { *p_res_out = i32::from(held) };
        ffi::SQLITE_OK
    }))
    .unwrap_or(ffi::SQLITE_IOERR_CHECKRESERVEDLOCK)
}

pub(super) unsafe extern "C" fn main_file_control(
    file: *mut ffi::sqlite3_file,
    op: c_int,
    p_arg: *mut c_void,
) -> c_int {
    if file.is_null() {
        return ffi::SQLITE_NOTFOUND;
    }
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let f = unsafe { &mut *(file as *mut S3MainFile) };
        // Before anything that takes a lock: in a forked child, a thread of the parent may hold it.
        if matches!(op, ffi::SQLITE_FCNTL_SYNC | ffi::SQLITE_FCNTL_COMMIT_PHASETWO | ffi::SQLITE_FCNTL_PRAGMA)
            && !f.state.is_null()
            && unsafe { &*f.state }.is_inherited()
        {
            return ffi::SQLITE_MISUSE;
        }
        if op == ffi::SQLITE_FCNTL_PDB && !p_arg.is_null() {
            f.user = p_arg.cast();
            unsafe { opened_by(f, f.user) };
            // The connection has its file. In a shared cache, another connection can have opened it, which decides how all commit.
            // Whoever wants `sync=strict` must not hear OK before the commit is uploaded. Not in a forked child that gets its
            // parent's file: a thread of the parent may hold the lock. The child hears why at its first statement.
            if SHARED_AND_STRICT.try_with(std::cell::Cell::take).unwrap_or(false) && !f.state.is_null() {
                let state = unsafe { &*f.state };
                if state.made_in.is_this_process() {
                    state.inner.lock().flush_max_pages = 1;
                }
            }
            return ffi::SQLITE_OK;
        }
        if op == ffi::SQLITE_FCNTL_SYNC {
            // With a super-journal it is a commit, and SQLite ignores what phase two says. It names it only there, not in a rollback. If the name
            // is refused, below, no `xSync` follows, so this counts anew each time.
            f.has_super_journal = !p_arg.is_null();
        }
        if op == ffi::SQLITE_FCNTL_SYNC && !p_arg.is_null() && !f.state.is_null() {
            let failed = unsafe { &*f.state }.inner.lock().failed_sync_in_txn;
            if failed && PART_IS_SAVED.get() {
                set_last_vfs_error(HALF_IS_SAVED);
            }
            return match failed {
                false => ffi::SQLITE_OK,
                true if ONLY_OURS.get() == Some(true) && unsafe { f.may_save_nothing() } => ffi::SQLITE_BUSY,
                true => ffi::SQLITE_IOERR_FSYNC,
            };
        }
        if op == ffi::SQLITE_FCNTL_COMMIT_PHASETWO {
            // (After a commit that makes the database smaller, SQLite has just asked for the size, too.)
            (f.since_the_size, f.waits_for_phase_two) = (SinceTheSize::NotAsked, false);
            PART_IS_SAVED.set(false);
        }
        if op == ffi::SQLITE_FCNTL_COMMIT_PHASETWO
            && std::mem::take(&mut f.synced_after_failure) | std::mem::take(&mut f.taken_for_rollback)
        {
            let mut g = unsafe { &*f.state }.inner.lock();
            if !g.lost_pages.is_empty() && !g.mutant_hooks.accept_repeated_commit {
                // After SQLITE_BUSY the transaction would stay open, and the next COMMIT would say OK.
                return ffi::SQLITE_IOERR_FSYNC;
            }
            // `ROLLBACK TO` the first savepoint, and then its RELEASE. SQLite's page 1 has a new counter.
            let was_current = g.writer_base_reset_gen == Some(g.pager_reset_gen);
            g.pager_reset_gen = g.pager_reset_gen.wrapping_add(1);
            if was_current && g.writer_owner == Some(file as usize) {
                // With exclusive locking, it keeps its lock and never reads page 1 again. Everything else is as in the database, unless a newer
                // version has been loaded meanwhile.
                g.writer_base_reset_gen = Some(g.pager_reset_gen);
            }
        }
        if op == ffi::SQLITE_FCNTL_SIZE_HINT || op == ffi::SQLITE_FCNTL_SYNC {
            return ffi::SQLITE_OK;
        }
        if op == ffi::SQLITE_FCNTL_PRAGMA && !p_arg.is_null() {
            let az = p_arg as *mut *mut c_char;
            let name_ptr = unsafe { *az.add(1) };
            if name_ptr.is_null() {
                return ffi::SQLITE_NOTFOUND;
            }
            let name = unsafe { CStr::from_ptr(name_ptr) }.to_string_lossy();
            let f = unsafe { &mut *(file as *mut S3MainFile) };
            if f.state.is_null() {
                return ffi::SQLITE_IOERR;
            }
            let state = unsafe { &*f.state };
            let arg = unsafe { *az.add(2) };
            let value = if arg.is_null() { &[][..] } else { unsafe { CStr::from_ptr(arg) }.to_bytes() };
            if name.eq_ignore_ascii_case("locking_mode") {
                f.exclusive = value.eq_ignore_ascii_case(b"exclusive") || (f.exclusive && !value.eq_ignore_ascii_case(b"normal"));
                if f.exclusive && f.page1_wal {
                    // The app has read before, and that failed. SQLite has to read page 1 again: from now on, it gets one without WAL.
                    f.last_seen_reset_gen = state.inner.lock().pager_reset_gen.wrapping_sub(1);
                }
            }
            if name.eq_ignore_ascii_case("journal_mode") && f.exclusive && is_wal(value) {
                refuse_wal(state);
                // SQLite answers with the mode it has if it doesn't know the new one.
                unsafe { *arg = b'?' as c_char };
                return ffi::SQLITE_NOTFOUND;
            }
            if state.inner.lock().local.is_some() {
                // The local journal is published by xSync. Never accept a setting that
                // suppresses it, or route maintenance pragmas to the cloud backend.
                let arg = unsafe { *az.add(2) };
                if !arg.is_null() {
                    let val = unsafe { CStr::from_ptr(arg) }.to_string_lossy();
                    if (name.eq_ignore_ascii_case("synchronous")
                        && !matches!(
                            val.to_ascii_lowercase().as_str(),
                            "full" | "normal" | "extra" | "1" | "2" | "3"
                        ))
                        || (name.eq_ignore_ascii_case("journal_mode")
                            && val.eq_ignore_ascii_case("off"))
                    {
                        return ffi::SQLITE_AUTH;
                    }
                }
                return ffi::SQLITE_NOTFOUND;
            }
            if name.eq_ignore_ascii_case("locking_mode") && value.eq_ignore_ascii_case(b"exclusive") {
                explain_exclusive(state);
            }
            if name.eq_ignore_ascii_case("synchronous") && !unsafe { *az.add(2) }.is_null() {
                let value = unsafe { CStr::from_ptr(*az.add(2)) }.to_string_lossy();
                if turns_sync_off(&value) {
                    // SQLite would never call `xSync` again, and that is where a commit is uploaded.
                    warn!(prefix = %state.inner.lock().prefix, "PRAGMA synchronous = {value} is ignored: commits would not reach the bucket");
                    return ffi::SQLITE_OK; // handled, so SQLite keeps its setting
                }
            }
            if name.eq_ignore_ascii_case("temp_store") && !unsafe { *az.add(2) }.is_null() {
                let value = unsafe { CStr::from_ptr(*az.add(2)) }.to_string_lossy();
                let files = value.eq_ignore_ascii_case("file") || value.starts_with('1'); // as SQLite reads it
                if files && state.inner.lock().encryption_key.is_some() {
                    TEMP_FILES_IN_MEMORY.store(2, Ordering::Release);
                }
            }
            if name.eq_ignore_ascii_case("litebucket_flush") || name.eq_ignore_ascii_case("s3ltx_flush") {
                return match flush_connection(file as usize, &state.inner) {
                    // Return SQLITE_NOTFOUND on success so SQLite emits a clean 0-column no-op
                    // without allocating via sqlite3_mprintf (cross-allocator safe in liblitebucket.so
                    // and avoids CPython sqlite3 MemoryError on NULL column names).
                    Ok(_) => ffi::SQLITE_NOTFOUND,
                    Err(VfsError::Fenced) => unsafe { f.lost_commit(az) },
                    Err(_) => ffi::SQLITE_IOERR_FSYNC,
                };
            }
            if name.eq_ignore_ascii_case("litebucket_compact") || name.eq_ignore_ascii_case("s3ltx_compact") {
                if let Err(e) = flush_connection(file as usize, &state.inner) {
                    return match e {
                        VfsError::Fenced => unsafe { f.lost_commit(az) },
                        _ => ffi::SQLITE_IOERR,
                    };
                }
                return match S3SqliteDb::compact_without_lock(&state.inner) {
                    Ok(_) => ffi::SQLITE_NOTFOUND,
                    Err(VfsError::Fenced) => ffi::SQLITE_BUSY,
                    Err(_) => ffi::SQLITE_IOERR,
                };
            }
            if name.eq_ignore_ascii_case("litebucket_catch_up") || name.eq_ignore_ascii_case("s3ltx_catch_up") {
                let mut g = state.inner.lock();
                // Never "caught up" when it hasn't. The upload runs in the background already, and so
                // does the refresh once nobody reads.
                if !g.shared_readers.is_empty() || g.has_unflushed() {
                    drop(g);
                    set_last_vfs_error("not caught up: a transaction is open, or commits wait for their upload");
                    spawn_background_catch_up(Arc::clone(&state.inner));
                    return ffi::SQLITE_BUSY;
                }
                let _ = g.apply_pending_refresh_if_idle();
                return match g.catch_up_inner() {
                    Ok(_) => ffi::SQLITE_NOTFOUND,
                    Err(_) => ffi::SQLITE_IOERR,
                };
            }
            return ffi::SQLITE_NOTFOUND;
        }
        ffi::SQLITE_NOTFOUND
    }))
    .unwrap_or(ffi::SQLITE_IOERR)
}

/// Apart from the header fields that every commit changes, if this is the start of page 1. Both have the same length.
pub(super) fn same_piece(has_header: bool, old: &[u8], page: &[u8]) -> bool {
    if !has_header || page.len() <= 100 {
        return old == page;
    }
    // 18 and 19: see `normalize_page1_for_vfs`
    old[..18] == page[..18] && old[20..24] == page[20..24] && old[28..92] == page[28..92] && old[100..] == page[100..]
}

/// Whether SQLite takes this value of `PRAGMA journal_mode` for `WAL`: the start of the name is enough.
pub(super) fn is_wal(value: &[u8]) -> bool {
    !value.is_empty() && b"wal".get(..value.len()).is_some_and(|wal| wal.eq_ignore_ascii_case(value))
}

/// SQLite never gives its lock back then, and only whoever takes it anew gets the newest version. It isn't refused: no commit that said OK is lost, and
/// whoever is alone with the database reads faster in strict mode.
#[cold]
pub(super) fn explain_exclusive(state: &S3DbState) {
    static SAID: PerProcess<Mutex<HashSet<String>>> = PerProcess::new();
    let before = last_vfs_error();
    say_once(
        &SAID,
        state,
        "PRAGMA locking_mode = EXCLUSIVE: this connection doesn't see what other servers write. Once one of them has written, or the answer to one of \
         its own uploads is lost, each of its COMMITs says \"database is locked\". PRAGMA locking_mode = NORMAL and one query get it out.",
    );
    // It's no error, so whoever asks for the reason of one still gets that.
    before.map_or_else(clear_last_vfs_error, set_last_vfs_error);
}

/// With normal locking, SQLite refuses WAL itself: it needs shared memory for that, and our VFS has none. With
/// `locking_mode = EXCLUSIVE` it doesn't need any, and every COMMIT would say OK and only be in this process's memory.
#[cold]
pub(super) fn refuse_wal(state: &S3DbState) {
    static SAID: PerProcess<Mutex<HashSet<String>>> = PerProcess::new();
    say_once(
        &SAID,
        state,
        "PRAGMA journal_mode = WAL is refused, because commits would only be in this process's memory. The old journal mode stays. \
         Better take PRAGMA locking_mode = EXCLUSIVE out: other processes don't see that lock.",
    );
}

/// With older versions, an app with exclusive locking could get its database into WAL mode. SQLite doesn't open that with normal
/// locking, and that is right: if the app is still running, it has commits that said OK and are only in its memory. It uploads
/// them when it closes the database, and that is refused if somebody else has written meanwhile.
#[cold]
pub(super) fn explain_wal_mode(state: &S3DbState) {
    static SAID: PerProcess<Mutex<HashSet<String>>> = PerProcess::new();
    say_once(
        &SAID,
        state,
        "the database can't be opened, because it says that it is in WAL mode. That comes from an app with PRAGMA \
         locking_mode = EXCLUSIVE and an older version of LiteBucket. If it is still running, it can have commits that aren't \
         uploaded yet: stop it first. Then start this version with the same settings. If the app attaches this database, open it \
         directly once before that, with that locking mode, and write something. Once something is written, everybody can open \
         the database again, and the locking mode can go.",
    );
}

/// On stderr, once per database and process. And as the reason, because SQLite has a fixed text for each error code.
pub(super) fn say_once(said: &'static PerProcess<Mutex<HashSet<String>>>, state: &S3DbState, what: &str) {
    let (place, db) = {
        let g = state.inner.lock();
        (place(&g), g.prefix.trim_matches('/').to_string())
    };
    let line = format!("{db}: {what}");
    set_last_vfs_error(line.as_str());
    if said.get_or_init(Mutex::default).lock().insert(place) {
        say_on_stderr(&line, Instant::now() + STDERR_WAIT);
    }
}

/// Whether SQLite takes this value of `PRAGMA synchronous` for `OFF`. As its `getSafetyLevel` does: a
/// number counts modulo 8, and `7` is off as well.
pub(super) fn turns_sync_off(value: &str) -> bool {
    let value = value.trim();
    let digits: String = value.chars().take_while(char::is_ascii_digit).collect();
    if digits.is_empty() {
        return ["off", "no", "false"].iter().any(|off| value.eq_ignore_ascii_case(off));
    }
    let n = digits.parse::<i32>().unwrap_or(0); // too large for SQLite is 0 as well
    (n as u8).wrapping_add(1) & 7 <= 1
}

/// SQLite asks for this when it opens the database, and at the very end of each rollback that has written pages back. With
/// `locking_mode = EXCLUSIVE`, nothing else tells us that the rollback is over. If an empty transaction came next, its second commit
/// phase would fail. A commit never asks between its `xSync` and that phase.
///
/// After a `COMMIT` that has failed, SQLite puts everything back by then, too: it finds its super-journal, and we refuse none of the pages.
pub(super) unsafe extern "C" fn main_sector_size(file: *mut ffi::sqlite3_file) -> c_int {
    if !file.is_null() {
        let f = unsafe { &mut *(file as *mut S3MainFile) };
        // (The last one can have been the commit that takes a saved part back.)
        (f.synced_after_failure, f.taken_for_rollback, f.waits_for_phase_two) = (false, false, false);
        f.no_longer_overtaken();
        PART_IS_SAVED.set(false);
    }
    DEFAULT_PAGE_SIZE as c_int
}

pub(super) unsafe extern "C" fn mem_sector_size(_file: *mut ffi::sqlite3_file) -> c_int {
    DEFAULT_PAGE_SIZE as c_int
}

pub(super) unsafe extern "C" fn main_device_characteristics(_file: *mut ffi::sqlite3_file) -> c_int {
    ffi::SQLITE_IOCAP_ATOMIC4K | ffi::SQLITE_IOCAP_SAFE_APPEND | ffi::SQLITE_IOCAP_SEQUENTIAL
}

// --- In-memory temporary / rollback journal file ---

pub(super) unsafe extern "C" fn mem_close(file: *mut ffi::sqlite3_file) -> c_int {
    if file.is_null() {
        return ffi::SQLITE_OK;
    }
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let f = unsafe { &mut *(file as *mut MemFile) };
        if !f.data.is_null() {
            let data = unsafe { Box::from_raw(f.data) };
            f.data = ptr::null_mut();
            if data.is_super {
                ONLY_OURS.set(None); // SQLite has asked for all uploads of this commit
            }
        }
        ffi::SQLITE_OK
    }))
    .unwrap_or(ffi::SQLITE_IOERR_CLOSE)
}

pub(super) unsafe extern "C" fn mem_read(
    file: *mut ffi::sqlite3_file,
    buf: *mut c_void,
    i_amt: c_int,
    i_ofst: ffi::sqlite3_int64,
) -> c_int {
    if i_amt == 0 {
        return ffi::SQLITE_OK;
    }
    if i_amt < 0 || i_ofst < 0 || file.is_null() || buf.is_null() {
        return ffi::SQLITE_IOERR_READ;
    }
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let f = unsafe { &*(file as *const MemFile) };
        if f.data.is_null() {
            return ffi::SQLITE_IOERR_READ;
        }
        let data = &unsafe { &*f.data }.bytes;
        let out = unsafe { std::slice::from_raw_parts_mut(buf as *mut u8, i_amt as usize) };
        let start = i_ofst as usize;
        if start >= data.len() {
            out.fill(0);
            return ffi::SQLITE_IOERR_SHORT_READ;
        }
        let avail = (data.len() - start).min(out.len());
        out[..avail].copy_from_slice(&data[start..start + avail]);
        if avail < out.len() {
            out[avail..].fill(0);
            ffi::SQLITE_IOERR_SHORT_READ
        } else {
            ffi::SQLITE_OK
        }
    }))
    .unwrap_or(ffi::SQLITE_IOERR_READ)
}

pub(super) unsafe extern "C" fn mem_write(
    file: *mut ffi::sqlite3_file,
    buf: *const c_void,
    i_amt: c_int,
    i_ofst: ffi::sqlite3_int64,
) -> c_int {
    if i_amt == 0 {
        return ffi::SQLITE_OK;
    }
    if i_amt < 0 || i_ofst < 0 || file.is_null() || buf.is_null() {
        return ffi::SQLITE_IOERR_WRITE;
    }
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let f = unsafe { &mut *(file as *mut MemFile) };
        if f.data.is_null() {
            return ffi::SQLITE_IOERR_WRITE;
        }
        let journal = unsafe { &mut *f.data };
        let src = unsafe { std::slice::from_raw_parts(buf as *const u8, i_amt as usize) };
        let start = i_ofst as usize;
        if journal.is_super {
            ONLY_OURS.set(Some(ONLY_OURS.get() != Some(false) && OpenDatabases::has_journal(src)));
        }
        if start == 0 {
            journal.has_name = false; // the next transaction, or the end of this one
        }
        if SuperJournals::name_is_written(src) {
            journal.has_name = true;
        } else if journal.has_name && src.len() >= 512 {
            // `COMMIT` has said "locked", and the app changes another page in the same transaction. A rollback wouldn't put that one back.
            // With this error, SQLite rolls back now, and the page hasn't changed yet.
            return ffi::SQLITE_IOERR_WRITE;
        }
        let data = &mut journal.bytes;
        let Some(end) = start.checked_add(src.len()) else {
            return ffi::SQLITE_IOERR_WRITE;
        };
        if data.len() < end {
            data.resize(end, 0);
        }
        data[start..end].copy_from_slice(src);
        ffi::SQLITE_OK
    }))
    .unwrap_or(ffi::SQLITE_IOERR_WRITE)
}

pub(super) unsafe extern "C" fn mem_truncate(
    file: *mut ffi::sqlite3_file,
    size: ffi::sqlite3_int64,
) -> c_int {
    if file.is_null() || size < 0 {
        return ffi::SQLITE_IOERR_TRUNCATE;
    }
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let f = unsafe { &mut *(file as *mut MemFile) };
        if f.data.is_null() {
            return ffi::SQLITE_IOERR_TRUNCATE;
        }
        let journal = unsafe { &mut *f.data };
        let data = &mut journal.bytes;
        data.truncate(size as usize);
        // Reclaim oversized heap allocations from large rollback journals / temp sorters so
        // pooled connections never pin 50-200 MB of dead `Vec` capacity in RSS forever.
        if data.capacity() > 1024 * 1024 && data.len() <= data.capacity() / 4 {
            data.shrink_to(data.len().max(64 * 1024));
        }
        ffi::SQLITE_OK
    }))
    .unwrap_or(ffi::SQLITE_IOERR_TRUNCATE)
}

pub(super) unsafe extern "C" fn mem_sync(_file: *mut ffi::sqlite3_file, _flags: c_int) -> c_int {
    ffi::SQLITE_OK
}

pub(super) unsafe extern "C" fn mem_file_size(
    file: *mut ffi::sqlite3_file,
    p_size: *mut ffi::sqlite3_int64,
) -> c_int {
    if file.is_null() || p_size.is_null() {
        return ffi::SQLITE_IOERR_FSTAT;
    }
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let f = unsafe { &*(file as *const MemFile) };
        if f.data.is_null() {
            return ffi::SQLITE_IOERR_FSTAT;
        }
        let data = &unsafe { &*f.data }.bytes;
        unsafe { *p_size = data.len() as i64 };
        ffi::SQLITE_OK
    }))
    .unwrap_or(ffi::SQLITE_IOERR_FSTAT)
}

pub(super) unsafe extern "C" fn mem_noop_lock(_file: *mut ffi::sqlite3_file, _e_lock: c_int) -> c_int {
    ffi::SQLITE_OK
}

pub(super) unsafe extern "C" fn mem_check_reserved(
    _file: *mut ffi::sqlite3_file,
    p_res_out: *mut c_int,
) -> c_int {
    if !p_res_out.is_null() {
        unsafe { *p_res_out = 0 };
    }
    ffi::SQLITE_OK
}

pub(super) unsafe extern "C" fn mem_file_control(
    _file: *mut ffi::sqlite3_file,
    _op: c_int,
    _p_arg: *mut c_void,
) -> c_int {
    ffi::SQLITE_NOTFOUND
}

// --- VFS entrypoints ---

/// Register `"litebucket"` as a named SQLite VFS (`?vfs=litebucket`).
pub fn register_uri_vfs() {
    ensure_vfs_registered();
}

/// Register `"litebucket"` as a named SQLite VFS (`?vfs=litebucket`) with custom process-wide
/// fallback defaults (used when an explicit URI query parameter or `LITEBUCKET_*` env var is not set).
pub fn register_uri_vfs_with_defaults(defaults: DefaultVfsDefaults) {
    *DEFAULT_VFS_DEFAULTS
        .get_or_init(|| RwLock::new(DefaultVfsDefaults::default()))
        .write() = defaults;
    ensure_vfs_registered();
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum WarmupMode {
    /// Default: parallel full-DB L1 RAM warmup when `logical_bytes <= L1 budget`; otherwise
    /// selective parallel warmup of `manifest.hot_page_ranges` (B-tree interior + hot working set)
    /// into L1 RAM.
    #[default]
    Auto,
    /// Parallel full-DB L1 RAM warmup (and persistent L2 if enabled), falling back to manifest
    /// `hot_page_ranges` when `logical_bytes > L1 budget`.
    Full,
    /// Selective parallel warmup of ONLY `manifest.hot_page_ranges` into L1 RAM.
    Hotlist,
    /// Disable background startup warmup (warm purely on demand via coalesced readahead).
    Off,
}

impl WarmupMode {
    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "auto" => Some(Self::Auto),
            "full" => Some(Self::Full),
            "hotlist" => Some(Self::Hotlist),
            "off" | "0" | "false" | "none" => Some(Self::Off),
            _ => None,
        }
    }
}

/// Safe process-wide fallback defaults used by `open_dynamic_uri_state` whenever an explicit
/// URI parameter or `LITEBUCKET_*` environment variable is not set.
#[derive(Debug, Clone, Copy)]
pub struct DefaultVfsDefaults {
    pub sync_mode: Option<SyncMode>,
    pub shared_pool: bool,
    pub write_lease: bool,
    /// `0` is "not set": then a query with [`SyncMode::Batched`] looks for others' commits every 500 ms, and with `Strict` each one looks.
    /// `u64::MAX` is what `refresh_ms=0` says: never with `Batched`.
    pub refresh_interval_ms: u64,
    pub ram_cache_mb: usize,
    pub disk_cache_mb: usize,
    pub disk_cache_persistent: bool,
    pub warmup_mode: WarmupMode,
    pub hotlist: bool,
    pub compact_every_txids: u64,
    pub retain_txids: Option<u64>,
    pub retain_hours: u64,
}

impl Default for DefaultVfsDefaults {
    fn default() -> Self {
        Self {
            sync_mode: None,
            shared_pool: false,
            write_lease: false,
            refresh_interval_ms: 0,
            ram_cache_mb: crate::cache::DEFAULT_SHARED_RAM_CACHE_BYTES / (1024 * 1024),
            disk_cache_mb: 0,
            disk_cache_persistent: false,
            warmup_mode: WarmupMode::Auto,
            hotlist: true,
            compact_every_txids: 0,
            retain_txids: None,
            retain_hours: 0,
        }
    }
}

pub(super) static DEFAULT_VFS_DEFAULTS: OnceLock<RwLock<DefaultVfsDefaults>> = OnceLock::new();

/// Read the currently registered process-wide [`DefaultVfsDefaults`].
pub fn default_vfs_defaults() -> DefaultVfsDefaults {
    *DEFAULT_VFS_DEFAULTS
        .get_or_init(|| RwLock::new(DefaultVfsDefaults::default()))
        .read()
}

pub(super) static DEFAULT_VFS_EXPLICIT: AtomicBool = AtomicBool::new(false);

/// Register `"litebucket"` as the **default** SQLite VFS for this process (`make_default = 1`),
/// so drivers like `sqlx-sqlite` / `laravel-rust` (which pass `vfs = NULL` to `sqlite3_open_v2`)
/// transparently run all queries, transactions, and migrations directly over `litebucket` on S3/R2!
///
/// In `ATTACH` and `VACUUM INTO`, a local file then needs `file:/data/import.db?vfs=unix`.
pub fn register_default_vfs() {
    static DEFAULT_INIT: Once = Once::new();
    DEFAULT_VFS_EXPLICIT.store(true, Ordering::Release);
    call_once(&DEFAULT_INIT, || unsafe {
        let raw = alloc_raw_vfs();
        let rc = ffi::sqlite3_vfs_register(raw, 1);
        assert_eq!(rc, ffi::SQLITE_OK, "failed to register default s3ltx SQLite VFS");
    });
}

/// Register `"litebucket"` as the default SQLite VFS with production-ready fallback defaults
/// (e.g., `shared_pool = true`, `write_lease = true`, `refresh_interval_ms = 500`, `disk_cache_mb = 64`).
/// Explicit URI parameters and `LITEBUCKET_*` environment variables always take precedence.
pub fn register_default_vfs_with_defaults(defaults: DefaultVfsDefaults) {
    *DEFAULT_VFS_DEFAULTS
        .get_or_init(|| RwLock::new(DefaultVfsDefaults::default()))
        .write() = defaults;
    register_default_vfs();
}

pub(super) const ROUTER_VFS_NAME: &str = "litebucket-router";

pub(super) unsafe fn find_os_parent_vfs() -> *mut ffi::sqlite3_vfs {
    #[cfg(unix)]
    let candidates: &[&[u8]] = &[b"unix\0"];
    #[cfg(windows)]
    let candidates: &[&[u8]] = &[b"win32\0"];
    #[cfg(not(any(unix, windows)))]
    let candidates: &[&[u8]] = &[];

    for name in candidates {
        let found = unsafe { ffi::sqlite3_vfs_find(name.as_ptr().cast::<c_char>()) };
        if !found.is_null() {
            return found;
        }
    }
    let cur = unsafe { ffi::sqlite3_vfs_find(ptr::null()) };
    if !cur.is_null() {
        let z = unsafe { (*cur).zName };
        if !z.is_null() {
            let s = unsafe { CStr::from_ptr(z) }.to_string_lossy();
            if s != VFS_NAME && s != ROUTER_VFS_NAME {
                return cur;
            }
        }
    }
    ptr::null_mut()
}

pub(super) unsafe fn is_litebucket_routed_path(z_name: *const c_char) -> bool {
    if z_name.is_null() {
        return false;
    }
    let name = unsafe { CStr::from_ptr(z_name) }.to_string_lossy();
    name.contains(";prefix=")
        || name.starts_with("litebucket://")
        || name.starts_with("s3ltx://")
        || registry().read().contains_key(name.as_ref())
}

/// SQLite doesn't say whose temp file it opens. So behind the router, all of them stay in memory once this process has
/// an encrypted database (`1`), as they always do without the router. `2`: the app has asked for files, with
/// `PRAGMA temp_store = FILE` on a connection to an encrypted one.
pub(super) static TEMP_FILES_IN_MEMORY: AtomicU8 = AtomicU8::new(0);

pub(super) fn keep_temp_files_in_memory(opened: &DbInner) {
    if opened.encryption_key.is_some() {
        let _ = TEMP_FILES_IN_MEMORY.compare_exchange(0, 1, Ordering::AcqRel, Ordering::Acquire);
    }
}

pub(super) unsafe extern "C" fn router_open(
    vfs: *mut ffi::sqlite3_vfs,
    z_name: *const c_char,
    file: *mut ffi::sqlite3_file,
    flags: c_int,
    p_out_flags: *mut c_int,
) -> c_int {
    let temp_in_memory = z_name.is_null() && TEMP_FILES_IN_MEMORY.load(Ordering::Acquire) == 1;
    if temp_in_memory || unsafe { is_litebucket_routed_path(z_name) } {
        return unsafe { vfs_open(vfs, z_name, file, flags, p_out_flags) };
    }
    let parent = unsafe { (*vfs).pAppData as *mut ffi::sqlite3_vfs };
    if !parent.is_null()
        && let Some(x_open) = unsafe { (*parent).xOpen }
    {
        return unsafe { x_open(parent, z_name, file, flags, p_out_flags) };
    }
    unsafe { vfs_open(vfs, z_name, file, flags, p_out_flags) }
}

pub(super) unsafe extern "C" fn router_delete(
    vfs: *mut ffi::sqlite3_vfs,
    z_name: *const c_char,
    sync_dir: c_int,
) -> c_int {
    if unsafe { is_litebucket_routed_path(z_name) } {
        return unsafe { vfs_delete(vfs, z_name, sync_dir) };
    }
    if sync_dir != 0 {
        // The first database is a local file, and this ends the commit. (Without `sync_dir`, the local one has rolled back, and one of ours
        // still has to.)
        SuperJournals::forget(z_name);
    }
    let parent = unsafe { (*vfs).pAppData as *mut ffi::sqlite3_vfs };
    if !parent.is_null()
        && let Some(x_delete) = unsafe { (*parent).xDelete }
    {
        return unsafe { x_delete(parent, z_name, sync_dir) };
    }
    unsafe { vfs_delete(vfs, z_name, sync_dir) }
}

pub(super) unsafe extern "C" fn router_access(
    vfs: *mut ffi::sqlite3_vfs,
    z_name: *const c_char,
    flags: c_int,
    p_res_out: *mut c_int,
) -> c_int {
    if unsafe { is_litebucket_routed_path(z_name) } {
        return unsafe { vfs_access(vfs, z_name, flags, p_res_out) };
    }
    if !p_res_out.is_null() && SuperJournals::is_there(z_name) {
        unsafe { *p_res_out = 1 };
        return ffi::SQLITE_OK;
    }
    let parent = unsafe { (*vfs).pAppData as *mut ffi::sqlite3_vfs };
    if !parent.is_null()
        && let Some(x_access) = unsafe { (*parent).xAccess }
    {
        return unsafe { x_access(parent, z_name, flags, p_res_out) };
    }
    unsafe { vfs_access(vfs, z_name, flags, p_res_out) }
}

pub(super) unsafe extern "C" fn router_full_pathname(
    vfs: *mut ffi::sqlite3_vfs,
    z_name: *const c_char,
    n_out: c_int,
    z_out: *mut c_char,
) -> c_int {
    if unsafe { is_litebucket_routed_path(z_name) } {
        return unsafe { vfs_full_pathname(vfs, z_name, n_out, z_out) };
    }
    let parent = unsafe { (*vfs).pAppData as *mut ffi::sqlite3_vfs };
    if !parent.is_null()
        && let Some(x_full) = unsafe { (*parent).xFullPathname }
    {
        return unsafe { x_full(parent, z_name, n_out, z_out) };
    }
    unsafe { vfs_full_pathname(vfs, z_name, n_out, z_out) }
}

/// Register `"litebucket"` as a named VFS AND register `"litebucket-router"` as the process-default
/// VFS so drivers that call `sqlite3_open_v2(..., zVfs = NULL)` without URI VFS selection
/// (such as `laravel-rust 0.3` / `rusqlite::Connection::open_with_flags`) automatically route
/// LiteBucket matrix URIs (`...;prefix=...`) to LiteBucket while delegating all plain local
/// SQLite files and `:memory:` directly to the native OS VFS (`"unix"` / `"win32"`).
///
/// If [`register_default_vfs`] was already called explicitly, the explicit full-override default
/// VFS is preserved.
pub fn register_router_default_vfs() {
    register_uri_vfs();
    if DEFAULT_VFS_EXPLICIT.load(Ordering::Acquire) {
        return;
    }
    static ROUTER_INIT: Once = Once::new();
    call_once(&ROUTER_INIT, || unsafe {
        let parent = find_os_parent_vfs();
        if parent.is_null() {
            return;
        }
        let name = CString::new(ROUTER_VFS_NAME).expect("valid router vfs name");
        let parent_sz = (*parent).szOsFile.max(0) as usize;
        let sz_os_file = std::mem::size_of::<S3MainFile>()
            .max(std::mem::size_of::<MemFile>())
            .max(parent_sz) as c_int;
        let mx_pathname = (*parent).mxPathname.max(1024);
        let vfs = Box::new(ffi::sqlite3_vfs {
            iVersion: 2,
            szOsFile: sz_os_file,
            mxPathname: mx_pathname,
            pNext: ptr::null_mut(),
            zName: name.into_raw(),
            pAppData: parent as *mut c_void,
            xOpen: Some(router_open),
            xDelete: Some(router_delete),
            xAccess: Some(router_access),
            xFullPathname: Some(router_full_pathname),
            xDlOpen: (*parent).xDlOpen,
            xDlError: (*parent).xDlError,
            xDlSym: (*parent).xDlSym,
            xDlClose: (*parent).xDlClose,
            xRandomness: Some(vfs_randomness),
            xSleep: Some(vfs_sleep),
            xCurrentTime: Some(vfs_current_time),
            xGetLastError: (*parent).xGetLastError,
            xCurrentTimeInt64: Some(vfs_current_time_i64),
            xSetSystemCall: None,
            xGetSystemCall: None,
            xNextSystemCall: None,
        });
        let raw = Box::into_raw(vfs);
        let rc = ffi::sqlite3_vfs_register(raw, 1);
        assert_eq!(rc, ffi::SQLITE_OK, "failed to register litebucket-router SQLite VFS");
    });
}

/// Like [`register_router_default_vfs`], also updating the process-wide [`DefaultVfsDefaults`].
pub fn register_router_default_vfs_with_defaults(defaults: DefaultVfsDefaults) {
    *DEFAULT_VFS_DEFAULTS
        .get_or_init(|| RwLock::new(DefaultVfsDefaults::default()))
        .write() = defaults;
    register_router_default_vfs();
}

/// Allocate a leaked `sqlite3_vfs` struct pointer suitable for registering into an external
/// host SQLite instance (e.g. from `sqlite3_litebucket_init` in `liblitebucket.so` via `pApi->vfs_register`).
pub fn alloc_raw_vfs() -> *mut ffi::sqlite3_vfs {
    let name = CString::new(VFS_NAME).expect("valid vfs name");
    let sz_os_file = std::mem::size_of::<S3MainFile>().max(std::mem::size_of::<MemFile>()) as c_int;
    let vfs = Box::new(ffi::sqlite3_vfs {
        iVersion: 2,
        szOsFile: sz_os_file,
        mxPathname: 1024,
        pNext: ptr::null_mut(),
        zName: name.into_raw(),
        pAppData: ptr::null_mut(),
        xOpen: Some(vfs_open),
        xDelete: Some(vfs_delete),
        xAccess: Some(vfs_access),
        xFullPathname: Some(vfs_full_pathname),
        xDlOpen: None,
        xDlError: None,
        xDlSym: None,
        xDlClose: None,
        xRandomness: Some(vfs_randomness),
        xSleep: Some(vfs_sleep),
        xCurrentTime: Some(vfs_current_time),
        xGetLastError: None,
        xCurrentTimeInt64: Some(vfs_current_time_i64),
        xSetSystemCall: None,
        xGetSystemCall: None,
        xNextSystemCall: None,
    });
    Box::into_raw(vfs)
}

pub(super) unsafe fn parse_uri_params(
    z_name: *const c_char,
    flags: c_int,
) -> Result<(String, HashMap<String, String>), VfsError> {
    let mut params = HashMap::new();
    let first = unsafe { CStr::from_ptr(z_name) };
    let first_str = first.to_string_lossy().to_string();

    // Parse SQLite URI double-NUL parameter list: `path\0k1\0v1\0k2\0v2\0\0`
    if (flags & ffi::SQLITE_OPEN_URI) != 0 {
        let mut ptr_cur = unsafe { z_name.add(first.to_bytes_with_nul().len()) };
        loop {
            if unsafe { *ptr_cur } == 0 {
                break;
            }
            let k_cstr = unsafe { CStr::from_ptr(ptr_cur) };
            let k = k_cstr.to_string_lossy().to_string();
            ptr_cur = unsafe { ptr_cur.add(k_cstr.to_bytes_with_nul().len()) };
            let v_cstr = unsafe { CStr::from_ptr(ptr_cur) };
            let v = v_cstr.to_string_lossy().to_string();
            ptr_cur = unsafe { ptr_cur.add(v_cstr.to_bytes_with_nul().len()) };
            if params.insert(k.clone(), v).is_some() {
                return Err(VfsError::S3(S3Error::Config(format!(
                    "duplicate LiteBucket URI parameter `{k}` rejected"
                ))));
            }
        }
    }

    // Parse combined `?query` and `;matrix` parameters on `first_str`:
    // 1. Split off `?query` (and strip any `#fragment`) FIRST so combined strings like
    //    `prod/main;sync=batched?vfs=litebucket&shared` do not glue `?vfs=...` onto the matrix value.
    // 2. Support valueless flags (`?shared` or `;shared` -> `"1"`).
    // 3. Reject duplicate keys across all parameter sources to prevent `%3Bkey=...` injection.
    let (path_and_matrix, maybe_qs) = match first_str.split_once('?') {
        Some((p, q)) => (p, Some(q.split('#').next().unwrap_or(q))),
        None => (first_str.as_str(), None),
    };
    if let Some(qs) = maybe_qs {
        for pair in qs.split('&') {
            if pair.is_empty() {
                continue;
            }
            let (k, v) = match pair.split_once('=') {
                Some((k, v)) => (k, v),
                None => (pair, "1"),
            };
            if !k.is_empty() && params.insert(k.to_string(), v.to_string()).is_some() {
                return Err(VfsError::S3(S3Error::Config(format!(
                    "duplicate LiteBucket query parameter `{k}` rejected"
                ))));
            }
        }
    }
    if let Some((path, matrix)) = path_and_matrix.split_once(';') {
        for pair in matrix.split(';') {
            if pair.is_empty() {
                continue;
            }
            let (k, v) = match pair.split_once('=') {
                Some((k, v)) => (k, v),
                None => (pair, "1"),
            };
            if !k.is_empty() && params.insert(k.to_string(), v.to_string()).is_some() {
                return Err(VfsError::S3(S3Error::Config(format!(
                    "duplicate LiteBucket matrix parameter `{k}` rejected"
                ))));
            }
        }
        return Ok((path.to_string(), params));
    }

    Ok((path_and_matrix.to_string(), params))
}

pub(super) fn uri_config_override_allowed() -> bool {
    env_flag("LITEBUCKET_ALLOW_URI_CONFIG_OVERRIDE")
}

pub(crate) fn is_truthy_flag(v: &str) -> bool {
    yes_or_no(v) == Some(true)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct ResolvedDynamicKnobs {
    pub(super) sync_mode: SyncMode,
    pub(super) compact_every_txids: u64,
    pub(super) retain_txids: u64,
    pub(super) retain_duration_secs: u64,
    pub(super) refresh_interval_ms: u64,
    pub(super) ram_cache_mb: usize,
    pub(super) disk_cache_mb: usize,
    pub(super) disk_cache_persistent: bool,
    pub(super) warmup_mode: WarmupMode,
    pub(super) hotlist: bool,
    pub(super) write_lease_enabled: bool,
}

pub(super) fn resolve_dynamic_knobs(
    params: &HashMap<String, String>,
    vfs_defaults: DefaultVfsDefaults,
) -> ResolvedDynamicKnobs {
    let sync_mode = params
        .get("sync")
        .or_else(|| params.get("sync_mode"))
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .map(SyncMode::parse)
        .or_else(|| env_non_empty("LITEBUCKET_SYNC_MODE").map(|s| SyncMode::parse(&s)))
        .unwrap_or_else(|| vfs_defaults.sync_mode.unwrap_or(SyncMode::Strict));
    let compact_every_txids = params
        .get("compact_every")
        .and_then(|s| s.trim().parse::<u64>().ok())
        .or_else(|| env_parse::<u64>("LITEBUCKET_COMPACT_EVERY"))
        .unwrap_or(vfs_defaults.compact_every_txids);
    let retain_txids = params
        .get("retain_txids")
        .and_then(|s| s.trim().parse::<u64>().ok())
        .or_else(|| env_parse::<u64>("LITEBUCKET_RETAIN_TXIDS"))
        .or(vfs_defaults.retain_txids)
        .unwrap_or(32);
    let retain_duration_secs = params
        .get("retain_hours")
        .and_then(|s| s.trim().parse::<u64>().ok())
        .or_else(|| env_parse::<u64>("LITEBUCKET_RETAIN_HOURS"))
        .unwrap_or(vfs_defaults.retain_hours)
        .saturating_mul(3_600);
    let refresh_interval_ms = params
        .get("refresh_ms")
        .and_then(|s| s.trim().parse::<u64>().ok())
        .or_else(|| env_parse::<u64>("LITEBUCKET_REFRESH_MS"))
        .unwrap_or(match vfs_defaults.refresh_interval_ms {
            // Otherwise a process that only reads would never see what another one has written.
            // But `auto_refresh=1` alone means that every query looks.
            0 if sync_mode == SyncMode::Batched && !params.contains_key("auto_refresh") => 500,
            u64::MAX => 0,
            ms => ms,
        });
    let ram_cache_mb = params
        .get("ram_cache_mb")
        .and_then(|s| s.trim().parse::<usize>().ok())
        .or_else(|| env_parse::<usize>("LITEBUCKET_RAM_CACHE_MB"))
        .unwrap_or(vfs_defaults.ram_cache_mb);
    let disk_cache_mb = params
        .get("disk_cache_mb")
        .and_then(|s| s.trim().parse::<usize>().ok())
        .or_else(|| env_parse::<usize>("LITEBUCKET_DISK_CACHE_MB"))
        .unwrap_or(vfs_defaults.disk_cache_mb);
    let flag = |param: &str, variable: &str| params.get(param).and_then(|v| yes_or_no(v)).or_else(|| env_bool(variable));
    let disk_cache_persistent = flag("disk_cache_persistent", "LITEBUCKET_DISK_CACHE_PERSISTENT").unwrap_or(vfs_defaults.disk_cache_persistent);
    let warmup_mode = params
        .get("warmup")
        .and_then(|v| WarmupMode::parse(v))
        .or_else(|| env_non_empty("LITEBUCKET_WARMUP").and_then(|v| WarmupMode::parse(&v)))
        .unwrap_or(vfs_defaults.warmup_mode);
    let hotlist = flag("hotlist", "LITEBUCKET_HOTLIST").unwrap_or(vfs_defaults.hotlist);
    let write_lease_enabled = flag("write_lease", "LITEBUCKET_WRITE_LEASE").unwrap_or(vfs_defaults.write_lease);

    ResolvedDynamicKnobs {
        sync_mode,
        compact_every_txids,
        retain_txids,
        retain_duration_secs,
        refresh_interval_ms,
        ram_cache_mb,
        disk_cache_mb,
        disk_cache_persistent,
        warmup_mode,
        hotlist,
        write_lease_enabled,
    }
}

pub(super) fn resolve_dynamic_prefix_from<F>(
    path: &str,
    params: &HashMap<String, String>,
    get: F,
) -> Result<String, VfsError>
where
    F: Fn(&str) -> Option<String>,
{
    let env_lookup = |name: &str| {
        get(name)
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
    };
    let normalize_prefix = |raw: &str| -> Result<String, VfsError> {
        if raw.contains('\0')
            || raw.contains('\\')
            || raw.contains('?')
            || raw.contains('#')
            || raw.contains(';')
            || raw.contains('&')
            || raw.contains('%')
            || raw.chars().any(|c| c.is_control())
        {
            return Err(VfsError::S3(S3Error::Config(format!(
                "invalid LiteBucket prefix {:?}: forbidden character",
                raw
            ))));
        }
        let mut segments = Vec::new();
        for seg in raw.split('/') {
            if seg.is_empty() || seg == "." {
                continue;
            }
            if seg == ".." {
                return Err(VfsError::S3(S3Error::Config(format!(
                    "invalid LiteBucket prefix {:?}: '..' traversal is forbidden",
                    raw
                ))));
            }
            segments.push(seg);
        }
        if segments.is_empty() {
            Ok("default".to_string())
        } else {
            Ok(segments.join("/"))
        }
    };
    // Only treat paths with SQLite file extensions (or relative `./...` paths) as local-file
    // placeholders that defer to `LITEBUCKET_PREFIX`/`S3_PREFIX`; explicit URI paths such as
    // `file:///tenants/acme?vfs=litebucket` (`path = "/tenants/acme"`) must keep `tenants/acme`!
    let path_lower = path.to_ascii_lowercase();
    let looks_like_local_file = path.starts_with("./")
        || path_lower.ends_with(".sqlite")
        || path_lower.ends_with(".sqlite3")
        || path_lower.ends_with(".db");
    if let Some(p) = params.get("prefix") {
        normalize_prefix(p)
    } else if looks_like_local_file {
        match env_lookup("LITEBUCKET_PREFIX").or_else(|| env_lookup("S3_PREFIX")) {
            Some(p) => normalize_prefix(&p),
            None => normalize_prefix(path),
        }
    } else if !path.is_empty() {
        normalize_prefix(path)
    } else {
        match env_lookup("LITEBUCKET_PREFIX").or_else(|| env_lookup("S3_PREFIX")) {
            Some(p) => normalize_prefix(&p),
            None => Ok("default".to_string()),
        }
    }
}

pub(super) static SAID_ONCE: PerProcess<Mutex<HashSet<String>>> = PerProcess::new();

/// To stderr, once for each database. The line begins with its prefix.
pub(super) fn say_line_once(bucket: &str, line: &str) {
    if SAID_ONCE.get_or_init(Mutex::default).lock().insert(format!("{bucket}/{line}")) {
        say_soon(line);
    }
}

pub(super) fn has_its_own_line(error: &str) -> bool {
    SAID_ONCE.get_or_init(Mutex::default).lock().iter().any(|said| said.split_once('/').is_some_and(|(_, line)| error.ends_with(line)))
}

/// The first connection to a database in a process decides about the lease, also for all others that share its state.
pub(super) fn say_if_nobody_has_the_lease(open: &Mutex<DbInner>, asked: &ResolvedDynamicKnobs) {
    let (prefix, bucket) = {
        let g = open.lock();
        if !asked.write_lease_enabled || g.write_lease_enabled || g.pin_txid.is_some() {
            return;
        }
        (g.prefix.trim_matches('/').to_string(), g.s3_bucket.clone())
    };
    let line = format!(
        "{prefix}: a connection asks for the write lease and doesn't get it, because this process has the database open \
         without it. If another process writes there, commits can get lost. Write write_lease=1 in all addresses, or set \
         LITEBUCKET_WRITE_LEASE=1."
    );
    say_line_once(&bucket, &line);
}

/// The key that a connection brings along, from the variables and `tenant_key_id`. A passphrase takes 700,000 rounds. So it is
/// worked out only if somebody needs it, and once for all who ask for it at the same time.
pub(super) struct OwnKey {
    pub(super) texts: KeyTexts,
    pub(super) tenant: Option<String>,
    /// Stands for the two above in this process, and says nothing about them.
    pub(super) id: u64,
    pub(super) worked_out: Arc<OnceLock<Result<Option<EncryptionKey>, String>>>,
}

impl OwnKey {
    pub(super) fn new(texts: KeyTexts, tenant: Option<String>) -> Self {
        type UnderWay = HashMap<u64, Weak<OnceLock<Result<Option<EncryptionKey>, String>>>>;
        static UNDER_WAY: PerProcess<(std::hash::RandomState, Mutex<UnderWay>)> = PerProcess::new();
        let (hash, under_way) = UNDER_WAY.get_or_init(Default::default);
        let id = std::hash::BuildHasher::hash_one(hash, (&texts, &tenant));
        let mut under_way = under_way.lock();
        under_way.retain(|_, key| key.strong_count() > 0);
        let worked_out = under_way.get(&id).and_then(Weak::upgrade).unwrap_or_default();
        under_way.insert(id, Arc::downgrade(&worked_out));
        Self { texts, tenant, id, worked_out }
    }

    /// Can take a second for a passphrase. So nobody may hold a lock, or a database, while they call this for the first time.
    pub(super) fn get(&self) -> Result<Option<&EncryptionKey>, VfsError> {
        let work_out = || match (self.texts.key()?, &self.tenant) {
            (Some(key), Some(tenant)) => key.derive_for_tenant(tenant).map(Some),
            (key, _) => Ok(key),
        };
        let key = self.worked_out.get_or_init(work_out).as_ref();
        key.map(Option::as_ref).map_err(|e| VfsError::Ltx(LtxError::Crypto(e.clone())))
    }
}

/// The database's own key, as this connection's key opens it in the bucket. `rekey --envelope` may have wrapped it anew, and
/// whoever has the database open doesn't know that.
pub(super) fn own_key_in_bucket(
    s3: &dyn BlockingObjectStore,
    manifest_key: &str,
    prefix: &str,
    own: &EncryptionKey,
) -> Result<Option<EncryptionKey>, VfsError> {
    let manifest = match s3.get_object(manifest_key) {
        Ok(object) => object.body,
        Err(S3Error::NotFound(_)) => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    let manifest = serde_json::from_slice::<SnapshotManifest>(&manifest).ok();
    Ok(manifest.and_then(|manifest| own.unwrap_dek(&manifest.wrapped_dek?, prefix).ok()))
}

/// What somebody gets who asks for a database that this process has open.
pub(super) enum Join {
    /// They share what is open.
    Yes(S3DbState),
    /// First their key has to be worked out, and nobody may hold on to the database meanwhile.
    WorkOutTheirKey,
    /// Their key doesn't fit, but the bucket may know more: its handle, the manifest and the prefix.
    AskTheBucket(Arc<dyn BlockingObjectStore>, String, String),
    /// Nobody had it open any more, and their key doesn't fit. So it's as if it weren't there.
    WasALeftover,
    /// Why not.
    No(String),
}

/// In one process, a database that connections share has exactly one writer. Somebody new joins it if their key, or their previous
/// one, opens the key that this writer writes with. Otherwise they are refused: they would be a second writer beside it, and
/// neither of the two sees what the other one hasn't uploaded yet.
pub(super) fn join(db: Arc<Mutex<DbInner>>, own_key: &OwnKey, in_bucket: Option<&Option<EncryptionKey>>) -> Join {
    let mut g = db.lock();
    let own = own_key.worked_out.get();
    let fits = match (own, &g.encryption_key) {
        (Some(Ok(Some(own))), Some(written_with)) => {
            own.opens(written_with, g.manifest_wrapped_dek.as_ref(), &g.prefix)
                || in_bucket.is_some_and(|key| key.as_ref().is_some_and(|key| key.primary_key_eq(written_with)))
        }
        (Some(Ok(None)), None) => true,
        _ => false,
    };
    let is_known = g.known_keys.contains(&own_key.id);
    let given_up = g.given_up.load(Ordering::SeqCst);
    if given_up {
        Join::WasALeftover
    } else if is_known || fits {
        if !is_known {
            g.known_keys.push(own_key.id);
        }
        let connection = Arc::clone(&g.connections); // from now on, somebody has it open
        drop(g);
        let state = S3DbState::from_inner(db);
        drop(connection);
        Join::Yes(state)
    } else if own.is_none() {
        Join::WorkOutTheirKey
    } else if g.is_left_behind() {
        // From now on, it's like a process that was closed.
        g.given_up.store(true, Ordering::SeqCst);
        let this = Arc::downgrade(&db);
        drop(g);
        shared_batched().write().retain(|_, open| !Weak::ptr_eq(open, &this));
        release_write_lease_unlocked(&db);
        Join::WasALeftover
    } else if in_bucket.is_none() && matches!(own, Some(Ok(Some(_)))) && g.encryption_key.is_some() {
        Join::AskTheBucket(Arc::clone(&g.s3), g.manifest_key(), g.prefix.clone())
    } else {
        let how = if g.encryption_key.is_some() { "with another encryption key" } else { "without an encryption key" };
        Join::No(format!(
            "{}: this process has the database open {how}. Give all of its connections the same LITEBUCKET_ENCRYPTION_KEY, \
             LITEBUCKET_PREVIOUS_ENCRYPTION_KEY and tenant_key_id. To go on with another key, close the open connections first, or restart the process.",
            g.prefix.trim_matches('/')
        ))
    }
}

pub(super) fn is_overlay(params: &HashMap<String, String>) -> bool {
    let pins = ["base", "txid", "at"].iter().any(|key| params.contains_key(*key));
    pins || params.keys().any(|key| key.to_ascii_lowercase().starts_with("overlay"))
}

/// Which database an address means, after the variables have had their say.
pub(super) struct Place {
    s3: S3Config,
    prefix: String,
    pin_txid: Option<u64>,
    tenant_key_id: Option<String>,
}

pub(super) fn which_database(path: &str, params: &HashMap<String, String>) -> Result<Place, VfsError> {
    if env_flag("LITEBUCKET_SPECULATIVE") {
        return Err(VfsError::S3(S3Error::Config(
            "speculation requires an overlay URI".into(),
        )));
    }
    let mut s3_cfg = S3Config::from_env()?;
    let allow_override = uri_config_override_allowed();
    if let Some(ep) = params.get("endpoint") {
        if !allow_override {
            return Err(VfsError::S3(S3Error::Config(
                "URI override of `endpoint` is forbidden by default (set LITEBUCKET_ALLOW_URI_CONFIG_OVERRIDE=1 to opt in)".into(),
            )));
        }
        s3_cfg.endpoint = ep.clone();
    }
    if let Some(b) = params.get("bucket") {
        if !allow_override {
            return Err(VfsError::S3(S3Error::Config(
                "URI override of `bucket` is forbidden by default (set LITEBUCKET_ALLOW_URI_CONFIG_OVERRIDE=1 to opt in)".into(),
            )));
        }
        s3_cfg.bucket = b.clone();
    }

    let prefix = resolve_dynamic_prefix_from(path, params, |k| std::env::var(k).ok())?;
    let pin_txid = match params.get("pin_txid") {
        Some(txid) => Some(txid.trim().parse::<u64>().map_err(|e| {
            VfsError::S3(S3Error::Config(format!("invalid pin_txid {txid:?}: {e}")))
        })?),
        None => None,
    };
    let tenant_key_id = match params
        .get("tenant_key_id")
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .or_else(|| env_non_empty("LITEBUCKET_TENANT_KEY_ID"))
    {
        Some(raw) => Some(
            crate::crypto::sanitize_tenant_id(&raw)
                .map_err(|e| VfsError::Ltx(LtxError::Crypto(e)))?,
        ),
        None => None,
    };
    Ok(Place { s3: s3_cfg, prefix, pin_txid, tenant_key_id })
}

pub(super) fn open_dynamic_uri_state(
    path: &str,
    params: &HashMap<String, String>,
    read_only: bool,
) -> Result<S3DbState, VfsError> {
    if is_overlay(params) {
        return overlay::uri_state(path, params);
    }
    let Place { s3: s3_cfg, prefix, pin_txid, tenant_key_id } = which_database(path, params)?;
    let allow_override = uri_config_override_allowed();
    let explicit_cache_pages = params
        .get("cache_pages")
        .and_then(|s| s.trim().parse::<usize>().ok())
        .or_else(|| env_parse::<usize>("LITEBUCKET_CACHE_PAGES"));
    let vfs_defaults = default_vfs_defaults();
    let resolved = resolve_dynamic_knobs(params, vfs_defaults);
    let sync_mode = resolved.sync_mode;
    let flush_interval_ms = params
        .get("flush_ms")
        .and_then(|s| s.trim().parse::<u64>().ok())
        .or_else(|| env_parse::<u64>("LITEBUCKET_FLUSH_INTERVAL_MS"))
        .unwrap_or(100);
    // In code, somebody can want exactly that. In a variable, it looks like "at once".
    let in_a_variable = ["LITEBUCKET_FLUSH_INTERVAL_MS", "LITEBUCKET_FLUSH_MS"].into_iter().find(|name| env_parse::<u64>(name) == Some(0));
    if let Some(name) = in_a_variable.filter(|_| flush_interval_ms == 0 && sync_mode == SyncMode::Batched) {
        let line = format!(
            "{name} is 0, so commits only get into the bucket when the app closes the database or flushes it. If it is killed before, they are \
             lost, although COMMIT said OK. Without this variable, they are uploaded after 0.1 s, and with LITEBUCKET_SYNC_MODE=strict at once"
        );
        say_line_once("", &line);
    }
    let flush_max_pages = params
        .get("flush_max_pages")
        .and_then(|s| s.trim().parse::<usize>().ok())
        .or_else(|| env_parse::<usize>("LITEBUCKET_FLUSH_MAX_PAGES"))
        .unwrap_or(64);
    let compact_every_txids = resolved.compact_every_txids;
    let retain_txids = resolved.retain_txids;
    let refresh_interval_ms = resolved.refresh_interval_ms;
    let auto_refresh = params
        .get("auto_refresh")
        .map(|v| {
            let t = v.trim();
            t != "0" && !t.eq_ignore_ascii_case("false")
        })
        .unwrap_or_else(|| sync_mode == SyncMode::Strict || refresh_interval_ms > 0);

    let shared_key = serde_json::to_string(&(
        &s3_cfg.endpoint,
        &s3_cfg.bucket,
        &prefix,
        pin_txid,
        format!("{sync_mode:?}"),
    ))
    .unwrap_or_else(|_| {
        format!(
            "{}\0{}\0{}\0{:?}\0{:?}",
            s3_cfg.endpoint, s3_cfg.bucket, prefix, pin_txid, sync_mode
        )
    });
    let shared_strict = params
        .get("shared")
        .map(|v| v.trim().is_empty() || is_truthy_flag(v))
        .unwrap_or_else(|| {
            env_bool("LITEBUCKET_SHARED_POOL").unwrap_or(vfs_defaults.shared_pool)
        });
    let mut share_pool = (sync_mode == SyncMode::Batched || shared_strict)
        && params.get("isolated").map(|v| v.trim() != "1").unwrap_or(true);
    // The variables are read once, before anybody waits: they can change meanwhile.
    let own_key = OwnKey::new(KeyTexts::in_env(), tenant_key_id);
    let _open_flight_guard = if share_pool {
        let mut in_bucket = None;
        loop {
            let existing = shared_batched().read().get(&shared_key).and_then(Weak::upgrade);
            if let Some(existing) = existing {
                match join(existing, &own_key, in_bucket.as_ref()) {
                    Join::Yes(state) => {
                        say_if_nobody_has_the_lease(&state.inner, &resolved);
                        return Ok(state);
                    }
                    Join::WorkOutTheirKey => _ = own_key.get()?,
                    Join::AskTheBucket(s3, manifest_key, prefix) => {
                        let own = own_key.get()?;
                        in_bucket = Some(match own {
                            Some(own) => own_key_in_bucket(s3.as_ref(), &manifest_key, &prefix, own)?,
                            None => None,
                        });
                    }
                    Join::WasALeftover => {}
                    // Whoever only reads is no second writer. A wrong key then fails by itself.
                    Join::No(_) if read_only || pin_txid.is_some() => {
                        share_pool = false;
                        break None;
                    }
                    Join::No(why) => {
                        say_line_once(&s3_cfg.bucket, &why);
                        return Err(VfsError::S3(S3Error::Config(why)));
                    }
                }
                continue;
            }
            let maybe_wait = {
                let mut map = open_in_flight().lock();
                // Double-check after acquiring singleflight lock to eliminate race between
                // `shared_batched().insert()` and `open_in_flight().remove()`.
                if shared_batched().read().get(&shared_key).is_some_and(|db| db.strong_count() > 0) {
                    continue; // without this lock: others open databases, too
                }
                if let Some(existing_flight) = map.get(&shared_key).cloned() {
                    Some(existing_flight)
                } else {
                    let flight = Arc::new(OpenFlight::new());
                    map.insert(shared_key.clone(), Arc::clone(&flight));
                    break Some(OpenFlightGuard {
                        key: shared_key.clone(),
                        flight,
                    });
                }
            };
            if let Some(flight) = maybe_wait {
                flight.wait();
            }
        }
    } else {
        None
    };

    let s3_bucket = s3_cfg.bucket.clone();
    let client = Arc::new(BlockingS3Client::new(s3_cfg)?);

    let disk_cache_mb = resolved.disk_cache_mb;
    let disk_cache_persistent = resolved.disk_cache_persistent;
    let disk_cache_dir_opt = if let Some(d) = params.get("disk_cache_dir") {
        if !allow_override {
            return Err(VfsError::S3(S3Error::Config(
                "URI override of `disk_cache_dir` is forbidden by default (configure LITEBUCKET_DISK_CACHE_DIR in env instead)".into(),
            )));
        }
        Some(PathBuf::from(d))
    } else {
        env_non_empty("LITEBUCKET_DISK_CACHE_DIR").map(PathBuf::from)
    };
    let effective_l1_pages = explicit_cache_pages.unwrap_or_else(|| {
        if params.contains_key("ram_cache_mb") {
            crate::cache::set_global_ram_cache_mb(resolved.ram_cache_mb);
        }
        crate::cache::SharedRamCache::global().max_bytes() / DEFAULT_PAGE_SIZE
    });
    let default_readahead = if effective_l1_pages >= 4096 {
        512
    } else if disk_cache_mb >= 32 {
        256
    } else {
        128
    };
    let readahead_pages = params
        .get("readahead")
        .and_then(|s| s.trim().parse::<usize>().ok())
        .or_else(|| env_parse::<usize>("LITEBUCKET_READAHEAD_PAGES"))
        .unwrap_or(default_readahead)
        .max(1);
    let warmup_mode = resolved.warmup_mode;
    let hotlist_enabled = resolved.hotlist;
    let max_unflushed_pages = params
        .get("max_unflushed_mb")
        .and_then(|s| s.trim().parse::<usize>().ok())
        .or_else(|| env_parse::<usize>("LITEBUCKET_MAX_UNFLUSHED_MB"))
        .map(|mb| mb.saturating_mul(256))
        .unwrap_or(16_384);

    let write_lease_enabled = resolved.write_lease_enabled;
    let write_lease_ttl_ms = params
        .get("write_lease_ttl_ms")
        .and_then(|s| s.trim().parse::<i64>().ok())
        .or_else(|| env_parse::<i64>("LITEBUCKET_WRITE_LEASE_TTL_MS"))
        .unwrap_or(4_000)
        .max(1_000);

    let retain_duration_secs = resolved.retain_duration_secs;
    let encryption_key = own_key.get()?.cloned();
    let advertise_addr = if let Some(a) = params.get("advertise_addr") {
        if !allow_override {
            return Err(VfsError::S3(S3Error::Config(
                "URI override of `advertise_addr` is forbidden by default (configure LITEBUCKET_ADVERTISE_ADDR in env instead)".into(),
            )));
        }
        Some(a.trim().to_string()).filter(|s| !s.is_empty())
    } else {
        env_non_empty("LITEBUCKET_ADVERTISE_ADDR")
            .or_else(|| env_non_empty("LITEBUCKET_NODE_ADDR"))
    };

    let snapshot_chunk_pages: u32 = params
        .get("chunk_pages")
        .and_then(|s| s.parse().ok())
        .unwrap_or(DEFAULT_SNAPSHOT_CHUNK_PAGES)
        .max(1);
    let dirty_spill_pages: usize = params
        .get("spill_pages")
        .and_then(|s| s.parse().ok())
        .unwrap_or(DEFAULT_DIRTY_SPILL_PAGES)
        .max(16);

    let s3_store: Arc<dyn BlockingObjectStore> = client;
    let mut inner = DbInner {
        local: None,
        s3: Arc::clone(&s3_store),
        s3_bucket: s3_bucket.clone(),
        prefix,
        page_size: DEFAULT_PAGE_SIZE,
        pin_txid,
        base_manifest_override: None,
        behind_a_gap: false,
        auto_refresh_on_lock: auto_refresh,
        refresh_interval_ms,
        last_refresh: None,
        looked_at: None,
        look_failed: false,
        look_began: None,
        standby_unchanged_polls: 0,
        sync_mode,
        flush_interval_ms,
        flush_max_pages,
        compact_every_txids,
        retain_txids,
        retain_duration_secs,
        snapshot_chunk_pages,
        encryption_key: encryption_key.clone(),
        kek_encryption_key: encryption_key.clone(),
        tenant_key_id: own_key.tenant.clone(),
        known_keys: vec![own_key.id],
        connections: Arc::default(),
        given_up: Arc::default(),
        envelope_encryption: params
            .get("envelope")
            .map(|v| is_truthy_flag(v))
            .unwrap_or_else(|| env_flag("LITEBUCKET_ENCRYPTION_ENVELOPE")),
        manifest_wrapped_dek: None,
        manifest_dek_persisted: false,
        allow_plaintext_read: false,
        advertise_addr,
        known_owner_id: None,
        known_owner_addr: None,
        last_compacted_txid: 0,
        async_compact: params.get("async_compact").map(|v| v != "0").unwrap_or(true),
        readahead_pages,
        ra_streams: std::array::from_fn(|_| RaStream::default()),
        ra_seq: 0,
        compacting_in_flight: Arc::new(AtomicBool::new(false)),
        flush_gate: Arc::default(),
        to_disk: Arc::default(),
        bg_flush_queued: Arc::new(AtomicBool::new(false)),
        lease_poll_in_flight: Arc::new(AtomicBool::new(false)),
        refresh_in_flight: Arc::new(AtomicBool::new(false)),
        self_weak: Weak::new(),
        mutant_hooks: VfsMutantHooks::default(),
        current_txid: 0,
        commit_pages: 0,
        page_index: PageIndex::new(DEFAULT_PAGE_SIZE),
        object_tags: HashMap::new(),
        cache: match explicit_cache_pages {
            Some(pages) => DbPageCache::local(pages),
            None => DbPageCache::shared_global(),
        },
        disk_cache: None,
        warmup_mode,
        hotlist_enabled,
        manifest_hot_ranges: Vec::new(),
        structural_pages: BTreeSet::new(),
        hotlist_pages_warmed: 0,
        bg_warmup_inflight: Arc::new(AtomicUsize::new(0)),
        in_flight_pages: HashMap::new(),
        singleflight_coalesced: 0,
        scatter_window_start: None,
        scatter_single_misses: 0,
        last_scatter_warn: None,
        cold_scatter_warnings: 0,
        range_latency: RangeLatencyStats::default(),
        last_manifest_etag: None,
        life: None,
        schema_shift: 0,
        last_manifest_db_checksum: None,
        dirty_pages: DirtyPageBuffer::new_with_key(
            DEFAULT_PAGE_SIZE,
            dirty_spill_pages,
            encryption_key,
        ),
        pending_truncate_pages: None,
        staged_pages: BTreeMap::new(),
        staged_commit_pages: None,
        staged_commits: 0,
        staged_since: None,
        unsettled_commits: Vec::new(),
        said_that_wait: 0,
        no_upload: None,
        connection_commits: HashMap::new(),
        loss_unreported: false,
        max_unflushed_pages,
        flushing_pages: BTreeMap::new(),
        flushing_commit_pages: None,
        commits: 0,
        flushes: 0,
        compactions: 0,
        gc_deleted_files: 0,
        fenced: false,
        may_be_behind: false,
        seen_snapshot: None,
        said_deleted: 0,
        had_manifest: false,
        next_start: Instant::now(),
        empty_starts: 0,
        no_answer: false,
        fenced_events: 0,
        stale_pcache_blocks: 0,
        lease_handoffs: 0,
        batched_fences: 0,
        failed_sync_in_txn: false,
        lost_pages: BTreeSet::new(),
        writer_owner: None,
        writer_lock_level: ffi::SQLITE_LOCK_NONE,
        writer_base_commits: None,
        writer_base_reset_gen: None,
        last_committed_change_counter: None,
        shared_readers: HashSet::new(),
        readers_with_data_reads: HashSet::new(),
        growing: Arc::default(),
        left_behind: HashSet::new(),
        gone_pages: HashMap::new(),
        own_commit_loaded: false,
        pending_refresh: None,
        making_way: MakingWay::default(),
        failed_commits: 0,
        publishing_commit: false,
        readers_drained: Arc::new(Condvar::new()),
        write_lease_enabled,
        look_for_lease: !write_lease_enabled,
        from_env: FromEnv::read(),
        write_lease_ttl_ms,
        node_id: format!("lv-{}", &uuid::Uuid::new_v4().to_string()[..12]),
        lease_held_until: None,
        lease_etag: None,
        lease_epoch: 0,
        lease_unused_since: None,
        lease_claimed_at: None,
        turn_is_awaited: false,
        handing_over: false,
        giving_back: 0,
        yielding: false,
        lease_wait: None,
        lease_wanted: None,
        lease_shared_at: None,
        slow_lease: false,
        last_write_at: None,
        last_activity_at: Instant::now(),
        last_lease_poll: None,
        paused_bg: Arc::new(AtomicBool::new(false)),
        pager_reset_gen: 0,
        pending_ambiguous_flush: None,
        failed_commit_in_doubt: None,
        unclean_takeover: false,
        look_again: false,
        fast_read: Arc::new(RwLock::new(FastReadState::default())),
        fast_read_hits: Arc::new(AtomicU64::new(0)),
    };
    match inner.load_initial_index() {
        Ok(()) => {}
        Err(VfsError::S3(S3Error::Status { status: 404, .. })) => {
            inner.s3.ensure_bucket()?;
            inner.load_initial_index()?;
        }
        Err(e) => return Err(e),
    }

    // Open process-wide shared L2 DiskPageCache AFTER `load_initial_index()` so it uses the
    // database's actual `page_size` and enforces ONE bounded disk cap across ALL open DBs
    // (5 app DBs or 500 tenant DBs share one bounded ring file on disk!).
    let disk_cache = if disk_cache_mb > 0 {
        let dir = disk_cache_dir_opt
            .unwrap_or_else(crate::disk_cache::default_disk_cache_dir);
        DiskPageCache::open_shared(
            &dir,
            inner.page_size,
            disk_cache_mb.saturating_mul(1024 * 1024),
            disk_cache_persistent,
            inner.encryption_key.is_some(),
        )
        .ok()
    } else {
        None
    };
    inner.disk_cache = disk_cache.clone();

    let skip_pages = inner.seed_l2_and_collect_skip_pages();
    let logical_bytes = (inner.commit_pages as usize).saturating_mul(inner.page_size);
    let remaining_pages = inner.commit_pages.saturating_sub(skip_pages.len() as u32);
    let remaining_bytes = (remaining_pages as usize).saturating_mul(inner.page_size);
    let l1_cap_bytes = inner.cache.capacity().saturating_mul(inner.page_size);
    let no_evict = warmup_mode == WarmupMode::Auto;
    // `WarmupMode::Auto` only fills *free* L1 headroom so opening a new tenant/DB never
    // evicts live hot pages belonging to other active DBs in a shared L1 pool.
    let l1_budget_bytes = if no_evict {
        inner.cache.available_bytes(inner.page_size)
    } else {
        l1_cap_bytes
    };
    let full_l1 = matches!(warmup_mode, WarmupMode::Auto | WarmupMode::Full)
        && l1_budget_bytes > 0
        && remaining_pages > 0
        && remaining_bytes <= l1_budget_bytes;
    let priority_hot_pages = if full_l1
        && !inner.manifest_hot_ranges.is_empty()
        && remaining_pages > 0
    {
        let max_hot = (l1_budget_bytes / inner.page_size.max(512)).min(inner.cache.capacity());
        let expanded = expand_hot_page_ranges(
            &inner.manifest_hot_ranges,
            inner.commit_pages,
            max_hot,
        );
        (!expanded.is_empty()).then_some(expanded)
    } else {
        None
    };
    let selected_hot_pages = if !full_l1
        && warmup_mode != WarmupMode::Off
        && l1_budget_bytes > 0
        && remaining_pages > 0
        && !inner.manifest_hot_ranges.is_empty()
    {
        let max_hot = (l1_budget_bytes / inner.page_size.max(512)).min(inner.cache.capacity());
        let expanded = expand_hot_page_ranges(
            &inner.manifest_hot_ranges,
            inner.commit_pages,
            max_hot,
        );
        (!expanded.is_empty()).then_some(expanded)
    } else {
        None
    };
    let warm_l1 = full_l1 || selected_hot_pages.is_some();
    let is_hotlist = selected_hot_pages.is_some();
    let warm_l2 = warmup_mode != WarmupMode::Off
        && warmup_mode != WarmupMode::Hotlist
        && inner.commit_pages > 0
        && disk_cache.as_ref().is_some_and(|l2| {
            (l2.is_persistent() || warmup_mode == WarmupMode::Full)
                && logical_bytes <= l2.max_bytes()
        });
    let warmup_meta = if warm_l1 || warm_l2 {
        Some((
            inner.s3_bucket.clone(),
            inner.page_index.clone(),
            inner.object_tags.clone(),
            inner.commit_pages,
            inner.page_size,
            inner.current_txid,
            inner.encryption_key.clone(),
        ))
    } else {
        None
    };

    let prefix = inner.prefix.clone();
    let inner_arc = Arc::new(Mutex::new(inner));
    inner_arc.lock().self_weak = Arc::downgrade(&inner_arc);
    if let Some((s3_bucket, index, object_tags, commit_pages, page_size, expected_txid, encryption_key)) =
        warmup_meta
    {
        let inflight = Arc::clone(&inner_arc.lock().bg_warmup_inflight);
        inflight.fetch_add(1, Ordering::AcqRel);
        enqueue_bg_warmup(BgWarmupJob {
            inner_weak: Arc::downgrade(&inner_arc),
            s3: Arc::clone(&s3_store),
            s3_bucket,
            disk_cache,
            index,
            object_tags,
            commit_pages,
            page_size,
            expected_txid,
            expected_load: inner_arc.lock().pager_reset_gen,
            warm_l1,
            warm_l2,
            selected_pages: if full_l1 { None } else { selected_hot_pages },
            priority_pages: priority_hot_pages,
            is_hotlist,
            no_evict,
            encryption_key,
            skip_pages,
            _inflight_guard: BgWarmupDoneGuard(inflight),
        });
    }
    track_open_db(
        &inner_arc,
        prefix,
        sync_mode,
        flush_interval_ms,
        write_lease_enabled,
    );
    let in_pool = Arc::downgrade(&inner_arc);
    let state = S3DbState::from_inner(inner_arc); // before others find it: without a connection, it looks like a leftover
    if share_pool {
        let mut map = shared_batched().write();
        map.retain(|_, w| w.strong_count() > 0);
        map.insert(shared_key, in_pool);
    }
    Ok(state)
}

/// `ATTACH '/data/import.db'` and `VACUUM INTO` use the VFS of their connection, so a local file ended up in the bucket,
/// or was even taken for the database in `LITEBUCKET_PREFIX`: a `DELETE` meant for the file emptied production. So there
/// the name has to say what is meant. An app may go on opening its own database by any name.
///
/// `xOpen` gets the same flags for both. Which one it is shows only right after it, see [`opened_by`].
pub(super) struct UnclearName {
    /// All that SQLite gave us, and where it keeps that. No other file has the same address.
    pub(super) name: CString,
    pub(super) address: *const c_char,
    /// What `ATTACH` and `VACUUM INTO` say: why they don't open it, or that it is a new database.
    pub(super) line: String,
    pub(super) is_refused: bool,
    /// Where SQLite writes down which connection is using this file. Null if everybody may.
    pub(super) user: *const *mut ffi::sqlite3,
    /// The one that has opened it as its own database, if it wasn't `ATTACH`.
    pub(super) opener: *mut ffi::sqlite3,
}

/// SQLite hands over the connection once the file is open, before it takes a lock (`SQLITE_FCNTL_PDB`). If this file isn't what
/// the connection is being opened for, it comes from `ATTACH` or `VACUUM INTO`. If SQLite never tells, or a VFS on top of ours
/// keeps it to itself, the file is open like any other.
///
/// Only the first call is about the connection that has opened the file. With a shared cache, others can get it later, and at that
/// moment SQLite still has the one before them there. Asking about that one can wait for another thread for good.
pub(super) unsafe fn opened_by(f: &mut S3MainFile, user: *const *mut ffi::sqlite3) {
    let Some(this) = (unsafe { f.unclear.as_mut() }).filter(|this| this.user.is_null()) else { return };
    let db = unsafe { *user };
    if db.is_null() {
        return;
    }
    let is_own = unsafe { is_being_opened(&f.sqlite, db, &this.name) };
    if this.is_refused {
        (this.user, this.opener) = (user, if is_own { db } else { ptr::null_mut() });
        return;
    }
    if !is_own {
        say_again_after(A_MINUTE, &this.line);
    }
    drop(unsafe { Box::from_raw(std::mem::replace(&mut f.unclear, ptr::null_mut())) });
}

/// Whether the connection that is using this file now has got it from `ATTACH` or `VACUUM INTO`, with a name that isn't clear enough.
/// Only while SQLite takes a lock, reads or writes: then it holds that connection. With a shared cache, the next one to use the file
/// can be an app whose own database it is, so a refusal never holds for longer than this.
pub(super) unsafe fn may_not_use(f: &mut S3MainFile) -> bool {
    let Some(this) = (unsafe { f.unclear.as_mut() }).filter(|this| !this.user.is_null()) else { return false };
    let db = unsafe { *this.user };
    if db.is_null() || unsafe { main_name(&f.sqlite, db) } == this.address {
        return false;
    }
    if db == this.opener {
        this.user = ptr::null(); // a VFS on top of ours has handed on a copy of the name, so nothing tells its connections apart
        return false;
    }
    say_again_after(A_MINUTE, &this.line);
    set_last_vfs_error(this.line.clone());
    true
}

/// SQLite takes no lock for this answer.
pub(super) unsafe fn main_name(sqlite: &HostSqlite, db: *mut ffi::sqlite3) -> *const c_char {
    unsafe { (sqlite.db_filename)(db, c"main".as_ptr()) }
}

/// SQLite gives the databases of a connection their names only once the first one is open, so until then it doesn't know "temp".
/// Before 3.34, it can't be asked. There, the connection's main database has the name of this file, or none yet.
pub(super) unsafe fn is_being_opened(sqlite: &HostSqlite, db: *mut ffi::sqlite3, name: &CStr) -> bool {
    match unsafe { (sqlite.txn_state)(db, c"temp".as_ptr()) } {
        -2 => {
            let main = unsafe { main_name(sqlite, db) };
            main.is_null() || unsafe { CStr::from_ptr(main) } == name
        }
        state => state < 0,
    }
}

pub(super) fn is_our_address(path: &str) -> bool {
    path.starts_with("litebucket://") || path.starts_with("s3ltx://")
}

/// Whether a name says that a database in the bucket is meant. Any other parameter can belong to a local file.
pub(super) fn names_the_bucket(path: &str, params: &HashMap<String, String>, vfs_is_read: bool) -> bool {
    let has_prefix = params.get("prefix").is_some_and(|prefix| !prefix.trim().is_empty());
    // `litebucket://acme` opens the database `litebucket:/acme`, so it doesn't say what it opens.
    let has_vfs = params.contains_key("vfs") && !is_our_address(path);
    !has_another_vfs(params, vfs_is_read) && (has_prefix || has_vfs || changes_no_database(params))
}

/// An overlay, which never writes to the database it is a copy of, or an older state, which can only be read. Only LiteBucket has
/// these parameters.
pub(super) fn changes_no_database(params: &HashMap<String, String>) -> bool {
    is_overlay(params) || params.contains_key("pin_txid")
}

/// Whether SQLite itself has read `vfs=` in the address. Its parameters stand behind the name, each with a zero at its end.
pub(super) unsafe fn sqlite_has_read_vfs(z_name: *const c_char) -> bool {
    let next = |text: *const c_char| unsafe { text.add(CStr::from_ptr(text).to_bytes_with_nul().len()) };
    let mut key = next(z_name);
    while unsafe { *key } != 0 {
        if unsafe { CStr::from_ptr(key) } == c"vfs" {
            return true;
        }
        key = next(next(key));
    }
    false
}

/// Whoever writes another `vfs=` doesn't mean the bucket. But if SQLite has read it, it has chosen that VFS, and we are asked
/// because it is on top of ours. It doesn't read `VFS=`.
pub(super) fn has_another_vfs(params: &HashMap<String, String>, vfs_is_read: bool) -> bool {
    let is_read = |key: &str| key == "vfs" && vfs_is_read;
    let is_ours = |vfs: &str| vfs == VFS_NAME || vfs == ROUTER_VFS_NAME;
    params.iter().any(|(key, vfs)| key.eq_ignore_ascii_case("vfs") && !is_ours(vfs) && !is_read(key))
}

/// SQLite itself takes only a `file:` in lower case off, and only on some connections.
pub(super) fn without_file(name: &str) -> &str {
    if name.get(..5).is_some_and(|start| start.eq_ignore_ascii_case("file:")) { &name[5..] } else { name }
}

pub(super) fn ends_like_a_database(name: &str) -> bool {
    let lower = name.trim_end().trim_end_matches(['/', '\\']).to_ascii_lowercase();
    [".db", ".sqlite", ".sqlite3"].iter().any(|end| lower.ends_with(end))
}

/// Every name that `resolve_dynamic_prefix_from` takes for the database in `LITEBUCKET_PREFIX` has to be among them.
pub(super) fn looks_like_a_local_file(name: &str) -> bool {
    let name = without_file(name.trim_start());
    matches!(name.split(['/', '\\']).next(), Some("" | "." | ".."))
        || name.starts_with('~')
        || matches!(name.as_bytes(), [drive, b':', ..] if drive.is_ascii_alphabetic())
        || ends_like_a_database(name)
}

/// The messages only say what isn't opened and why. An address that they put together left out what else was in it, such as the
/// overlay, and a `DELETE` there emptied production.
pub(super) const HOW_TO_ATTACH: &str = "https://github.com/cole-robertson/litebucket/blob/main/docs/ATTACH.md";

/// Why `ATTACH` and `VACUUM INTO` don't open it. `name` is all that SQLite gave us, `path` the part before `?` and `;`. A name
/// such as `backups/copy` is a database in the bucket, unless there is a file of that name on this machine.
pub(super) fn why_not_attach(name: &str, path: &str, params: &HashMap<String, String>, vfs_is_read: bool) -> Option<String> {
    if names_the_bucket(path, params, vfs_is_read) {
        // `file:queue.db?vfs=litebucket` is the database in the variable, and nobody would think so.
        return ambiguous_with(path, params).map(|variable| format!("because {variable} is set, it doesn't say which database it means"));
    }
    let is_file = |name: &str| std::path::Path::new(name).is_file();
    let looks_local = looks_like_a_local_file(path) || looks_like_a_local_file(name) || is_file(path) || is_file(name);
    if is_our_address(path) {
        Some("such an address is only for opening a database".into())
    } else if name.starts_with("file:") && looks_local {
        Some("it looks like a file on this machine, and this connection was opened without SQLITE_OPEN_URI, so it reads no addresses".into())
    } else if looks_local || has_another_vfs(params, vfs_is_read) {
        Some("it looks like a file on this machine, and this connection opens databases in the bucket".into())
    } else {
        None
    }
}

/// The variable that decides which database a name means, if the name itself could mean another one.
pub(super) fn ambiguous_with(path: &str, params: &HashMap<String, String>) -> Option<&'static str> {
    if changes_no_database(params) {
        return None;
    }
    let used = std::cell::Cell::new(None);
    let prefix = resolve_dynamic_prefix_from(path, params, |name| {
        let value = env_non_empty(name)?;
        used.set(["LITEBUCKET_PREFIX", "S3_PREFIX"].into_iter().find(|known| *known == name));
        Some(value)
    });
    let itself = resolve_dynamic_prefix_from(path, params, |_| None);
    used.get().filter(|_| prefix.is_ok_and(|prefix| itself.ok() != Some(prefix)))
}

pub(super) const A_MINUTE: Duration = Duration::from_secs(60);

/// Not more often than that: an app may try the same name again and again.
pub(super) fn say_again_after(pause: Duration, line: &str) {
    static SAID: PerProcess<Mutex<HashMap<String, Instant>>> = PerProcess::new();
    let now = Instant::now();
    if is_due(&mut SAID.get_or_init(Mutex::default).lock(), line, now, pause) {
        say_soon(line);
    }
}

/// Forgets the older ones: an app can attach another name for each customer, for months.
pub(super) fn is_due(said: &mut HashMap<String, Instant>, line: &str, now: Instant, pause: Duration) -> bool {
    said.retain(|_, last| now.duration_since(*last) < pause);
    !said.contains_key(line) && said.insert(line.to_string(), now).is_none()
}

pub(super) unsafe extern "C" fn vfs_open(
    vfs: *mut ffi::sqlite3_vfs,
    z_name: *const c_char,
    file: *mut ffi::sqlite3_file,
    flags: c_int,
    p_out_flags: *mut c_int,
) -> c_int {
    if file.is_null() {
        return ffi::SQLITE_CANTOPEN;
    }
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        if !p_out_flags.is_null() {
            unsafe { *p_out_flags = flags };
        }
        let is_main = (flags & ffi::SQLITE_OPEN_MAIN_DB) != 0;
        if is_main && !z_name.is_null() {
            let name = unsafe { CStr::from_ptr(z_name) }.to_string_lossy();
            let name = without_mark(&name); // the messages show it, and nobody has written the mark
            if let Some(state) = registry().read().get(name).cloned() {
                let init_gen = {
                    let g = state.inner.lock();
                    keep_temp_files_in_memory(&g);
                    g.pager_reset_gen
                };
                let f = unsafe { &mut *(file as *mut S3MainFile) };
                f.base.pMethods = &MAIN_IO_METHODS;
                f.name = OpenDatabases::opened(z_name);
                f.has_super_journal = false;
                (f.user, f.overtaken) = (ptr::null(), None);
                f.state = Box::into_raw(Box::new(state));
                f.lock_level = ffi::SQLITE_LOCK_NONE;
                f.shared_commits = 0;
                f.shared_reset_gen = init_gen;
                f.last_seen_reset_gen = init_gen;
                f.recorded_data_read = false;
                f.schema_shift = 0;
                f.schema_given = 0;
                f.tables = None;
                f.exclusive = false;
                f.sqlite = sqlite_for(vfs);
                f.unclear = ptr::null_mut();
                f.synced_after_failure = false;
                f.taken_for_rollback = false;
                f.since_the_size = SinceTheSize::NotAsked;
                f.refused_again = false;
                f.waits_for_phase_two = false;
                f.page1_counter = None;
                f.page1_wal = false;
                f.committed_since_unlock = false;
                return ffi::SQLITE_OK;
            }
            // Dynamic URI open (used by sqlx / Laravel Rust / Rails / Python / Ruby / sqlite3 CLI!)
            clear_last_vfs_error();
            let (path, params) = match unsafe { parse_uri_params(z_name, flags) } {
                Ok(parsed) => parsed,
                Err(e) => {
                    set_last_vfs_error(format!("invalid LiteBucket URI parameters: {e}"));
                    warn!(error = %e, "litebucket VFS rejected malformed URI parameters");
                    return ffi::SQLITE_CANTOPEN;
                }
            };
            if path.is_empty() || path == ":memory:" {
                // Allow `:memory:` / anonymous temp main DBs even when s3ltx is the default VFS!
                let f = unsafe { &mut *(file as *mut MemFile) };
                f.base.pMethods = &MEM_IO_METHODS;
                f.data = Box::into_raw(Box::default());
                return ffi::SQLITE_OK;
            }
            let vfs_is_read = flags & ffi::SQLITE_OPEN_URI != 0 && unsafe { sqlite_has_read_vfs(z_name) };
            let prefix = resolve_dynamic_prefix_from(&path, &params, env_non_empty).unwrap_or_default();
            let refusal = why_not_attach(name, &path, &params, vfs_is_read).map(|why| {
                format!(
                    "LiteBucket didn't open {name:?} for ATTACH or VACUUM INTO: {why}. Up to v0.8.1, that was the database {prefix:?} in \
                     the bucket. What to write instead: {HOW_TO_ATTACH}"
                )
            });
            match open_dynamic_uri_state(&path, &params, flags & ffi::SQLITE_OPEN_READONLY != 0) {
                Ok(state) => {
                    clear_last_vfs_error();
                    let is_new = flags & ffi::SQLITE_OPEN_CREATE != 0 && state.inner.lock().current_txid == 0;
                    let may_be_a_mistake = !names_the_bucket(&path, &params, vfs_is_read)
                        || name.starts_with("file:") && !params.contains_key("prefix");
                    let is_refused = refusal.is_some();
                    let line = refusal.or_else(|| {
                        (is_new && may_be_a_mistake).then(|| {
                            format!("{name:?} is a new database in the bucket, {prefix:?}. For a file on this machine, see {HOW_TO_ATTACH}")
                        })
                    });
                    let raw_name = unsafe { CStr::from_ptr(z_name) };
                    let unclear = line.map(|line| UnclearName { name: raw_name.into(), address: z_name, line, is_refused, user: ptr::null(), opener: ptr::null_mut() });
                    if !p_out_flags.is_null() && state.inner.lock().pin_txid.is_some() {
                        unsafe {
                            *p_out_flags =
                                (flags & !ffi::SQLITE_OPEN_READWRITE) | ffi::SQLITE_OPEN_READONLY;
                        }
                    }
                    let init_gen = {
                        let g = state.inner.lock();
                        keep_temp_files_in_memory(&g);
                        g.pager_reset_gen
                    };
                    let f = unsafe { &mut *(file as *mut S3MainFile) };
                    f.base.pMethods = &MAIN_IO_METHODS;
                    f.name = OpenDatabases::opened(z_name);
                    f.has_super_journal = false;
                    (f.user, f.overtaken) = (ptr::null(), None);
                    f.state = Box::into_raw(Box::new(state));
                    f.lock_level = ffi::SQLITE_LOCK_NONE;
                    f.shared_commits = 0;
                    f.shared_reset_gen = init_gen;
                    f.last_seen_reset_gen = init_gen;
                    f.recorded_data_read = false;
                    f.schema_shift = 0;
                    f.schema_given = 0;
                    f.tables = None;
                    f.exclusive = false;
                    f.sqlite = sqlite_for(vfs);
                    f.unclear = unclear.map_or(ptr::null_mut(), |name| Box::into_raw(Box::new(name)));
                    f.synced_after_failure = false;
                    f.taken_for_rollback = false;
                    f.since_the_size = SinceTheSize::NotAsked;
                    f.refused_again = false;
                    f.waits_for_phase_two = false;
                    f.page1_counter = None;
                    f.page1_wal = false;
                    f.committed_since_unlock = false;
                    return ffi::SQLITE_OK;
                }
                Err(e) => {
                    set_last_vfs_error(format!("open '{path}' failed: {e}"));
                    warn!(path = %path, error = %e, "s3ltx dynamic URI open failed");
                    say_why_nothing_opens(&path, &e);
                    return ffi::SQLITE_CANTOPEN;
                }
            }
        }

        if flags & ffi::SQLITE_OPEN_WAL != 0 {
            set_last_vfs_error("LiteBucket has no WAL: commits would only be in this process's memory. Open the database again");
            return ffi::SQLITE_CANTOPEN;
        }
        // Journals / temp DBs live purely in RAM (zero ephemeral disk footprint!)
        let f = unsafe { &mut *(file as *mut MemFile) };
        f.base.pMethods = &MEM_IO_METHODS;
        let is_super = flags & ffi::SQLITE_OPEN_SUPER_JOURNAL != 0;
        if is_super {
            ONLY_OURS.set(None);
        }
        f.data = Box::into_raw(Box::new(MemData { is_super, ..MemData::default() }));
        ffi::SQLITE_OK
    }))
    .unwrap_or(ffi::SQLITE_CANTOPEN)
}

/// The files that tie a commit over several databases together, by the first of these. SQLite makes one, writes its name into every
/// journal, and deletes it once all of them are saved. If one can't be saved, that database asks whether the file is still there before it rolls
/// back. If it isn't, SQLite takes the commit for finished, and its cache keeps pages that were never saved.
///
/// A few names for each first database are enough: nobody else can begin a commit there before it has rolled back. Some stay behind: if a
/// commit is run again, or if the first database is a local file, because then another VFS deletes it.
#[derive(Default)]
pub(super) struct SuperJournals(pub(super) HashMap<String, VecDeque<String>>);

impl SuperJournals {
    pub(super) const KEPT: usize = 8;

    pub(super) fn all() -> &'static Mutex<Self> {
        static ALL: PerProcess<Mutex<SuperJournals>> = PerProcess::new();
        ALL.get_or_init(Default::default)
    }

    /// The first database, if this is such a name: `<database>-mj01234A9BC`, with random digits.
    pub(super) fn database_of(name: &str) -> Option<&str> {
        let (database, end) = name.split_at_checked(name.len().checked_sub(12)?)?;
        (end.starts_with("-mj") && end.as_bytes()[9] == b'9').then_some(database)
    }

    pub(super) fn is_written(&mut self, name: &str) {
        if let Some(database) = Self::database_of(name) {
            let names = self.0.entry(database.into()).or_default();
            if !names.iter().any(|there| there == name) {
                names.push_back(name.into());
            }
            if names.len() > Self::KEPT {
                names.pop_front();
            }
        }
    }

    pub(super) fn deleted(&mut self, name: &str) {
        if let Some(database) = Self::database_of(name)
            && let Some(names) = self.0.get_mut(database)
        {
            names.retain(|there| there != name);
            if names.is_empty() {
                self.0.remove(database);
            }
        }
    }

    /// SQLite writes something into a journal. Returns whether that is the name of a super-journal, and remembers it.
    ///
    /// A page can end like that as well, if somebody has written it into a row. But every page has a zero in it, and a name has none.
    pub(super) fn name_is_written(written: &[u8]) -> bool {
        if written.len() <= 12 || !written[written.len() - 12..].starts_with(b"-mj") || written.contains(&0) {
            return false;
        }
        let Some(name) = std::str::from_utf8(written).ok().filter(|name| Self::database_of(name).is_some()) else { return false };
        Self::all().lock().is_written(name);
        true
    }

    pub(super) fn is_there(z_name: *const c_char) -> bool {
        !z_name.is_null() && Self::all().lock().has(&unsafe { CStr::from_ptr(z_name) }.to_string_lossy())
    }

    pub(super) fn forget(z_name: *const c_char) {
        if !z_name.is_null() {
            Self::all().lock().deleted(&unsafe { CStr::from_ptr(z_name) }.to_string_lossy());
        }
    }

    pub(super) fn has(&self, name: &str) -> bool {
        Self::database_of(name).and_then(|database| self.0.get(database)).is_some_and(|names| names.iter().any(|there| there == name))
    }
}

pub(super) const HALF_IS_SAVED: &str = "this database wasn't saved, but another one of the same COMMIT was: look at both before you run it again";

// A commit over several databases: SQLite asks for the uploads of all of them, one after the other and in one thread, before it finishes the
// first one. (Without destructors, these two are there until the thread is gone. It can end with a transaction that is still open.)
thread_local! {
    /// One database of this commit is saved.
    static PART_IS_SAVED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// The super-journal of this commit only has names of databases that are open through us. `None`: there is none, it's empty, or another VFS
    /// has made it, because the first database is a local file.
    static ONLY_OURS: std::cell::Cell<Option<bool>> = const { std::cell::Cell::new(None) };
}

pub(super) unsafe extern "C" fn vfs_delete(
    _vfs: *mut ffi::sqlite3_vfs,
    z_name: *const c_char,
    _sync_dir: c_int,
) -> c_int {
    SuperJournals::forget(z_name);
    ffi::SQLITE_OK
}

pub(super) unsafe extern "C" fn vfs_access(
    _vfs: *mut ffi::sqlite3_vfs,
    z_name: *const c_char,
    _flags: c_int,
    p_res_out: *mut c_int,
) -> c_int {
    if p_res_out.is_null() {
        return ffi::SQLITE_IOERR_ACCESS;
    }
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let exists = if !z_name.is_null() {
            let name = unsafe { CStr::from_ptr(z_name) }.to_string_lossy();
            registry().read().contains_key(name.as_ref()) || SuperJournals::is_there(z_name)
        } else {
            false
        };
        unsafe { *p_res_out = if exists { 1 } else { 0 } };
        ffi::SQLITE_OK
    }))
    .unwrap_or(ffi::SQLITE_IOERR_ACCESS)
}

/// The whole address, copied, if it says `cache=shared`. For each parameter, SQLite puts a key, a zero byte, its value and
/// another zero byte behind the name, and an empty key at the end.
///
/// SQLite's documentation promises that for `xOpen`, not here, and a VFS on top of ours can hand us a copy of the name with
/// anything behind it. So this looks at one byte after the other, and stops at the first one that can't be there: behind a copy,
/// that's nearly always the first one. By the letter, even that byte isn't ours.
pub(super) unsafe fn address_with_shared_cache(z_name: *const c_char) -> Option<Vec<u8>> {
    let mut address = unsafe { CStr::from_ptr(z_name) }.to_bytes_with_nul().to_vec();
    let (name, mut in_value) = (address.len(), false);
    while address.len() < name + 4096 {
        let at = unsafe { z_name.add(address.len()) };
        if at.addr().is_multiple_of(4096) && !can_be_read(at) {
            return None;
        }
        let (byte, key_starts) = (unsafe { *at.cast::<u8>() }, !in_value && address.ends_with(&[0]));
        if byte == 0 && key_starts {
            let all: Vec<_> = address[name..].split(|byte| *byte == 0).collect();
            let shared = all.chunks(2).any(|parameter| parameter == [&b"cache"[..], b"shared"]);
            address.push(0);
            return shared.then_some(address);
        }
        if byte == 0 {
            in_value = !in_value;
        } else if byte.is_ascii_control() || address.len() == name && !(byte.is_ascii_alphabetic() || byte == b'_') {
            return None;
        }
        address.push(byte);
    }
    None
}

/// The page we've just read is there, but the next one may not be. The kernel says so, where we'd crash.
pub(super) fn can_be_read(text: *const c_char) -> bool {
    unsafe { libc::access(text, 0) == 0 || std::io::Error::last_os_error().raw_os_error() != Some(libc::EFAULT) }
}

/// The first database that is opened under a name keeps the name as it is (`None`), until the process ends. So all of its connections
/// share it, also those that turn the shared cache on with a flag, which we don't hear about. Each other database under this name
/// gets a mark, also if the first one is closed by then, and so does an old state.
///
/// The mark is the same for all addresses of one database, and different in each process: a forked child must not get a file that
/// its parent has open, and nobody can choose a name that gets the mark of another one. The key's variables don't count: with a
/// shared cache, SQLite doesn't ask us before it reads, so whoever has a wrong key can still join a database that is open.
pub(super) fn mark_of(name: &str, path: &str, params: &HashMap<String, String>) -> Result<Option<String>, VfsError> {
    static HASH: OnceLock<std::hash::RandomState> = OnceLock::new();
    static FIRST: PerProcess<Mutex<HashMap<String, u64>>> = PerProcess::new();
    use std::hash::BuildHasher;
    let (which, live) = if is_overlay(params) {
        (overlay::which_file(path, params)?, true)
    } else {
        let Place { s3, prefix, pin_txid, tenant_key_id } = which_database(path, params)?;
        (format!("{}\0{}\0{prefix}\0{pin_txid:?}\0{tenant_key_id:?}", s3.endpoint, s3.bucket), pin_txid.is_none())
    };
    let mark = HASH.get_or_init(Default::default).hash_one((std::process::id(), which));
    let first = live && *FIRST.get_or_init(Mutex::default).lock().entry(name.to_string()).or_insert(mark) == mark;
    Ok((!first).then(|| format!("{mark:016x}")))
}

pub(super) const MARK: &str = ";open=";

pub(super) fn without_mark(name: &str) -> &str {
    name.rsplit_once(MARK).map_or(name, |(name, _)| name)
}

thread_local! {
    /// Whether the connection that is being opened says `cache=shared` and `sync=strict`.
    static SHARED_AND_STRICT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// With a shared cache, SQLite gives two connections the same open file if we give both the same full name, and doesn't ask us
/// to open anything for the second one. So `file:main?prefix=a` and `file:main?prefix=b` were one database, and so were an old
/// state (`pin_txid`) and the live one. If the address says `cache=shared`, the second database under a name now has a mark at the
/// end of its name, see [`mark_of`]. SQLite doesn't tell us if the shared cache is turned on in another way.
pub(super) unsafe extern "C" fn vfs_full_pathname(
    _vfs: *mut ffi::sqlite3_vfs,
    z_name: *const c_char,
    n_out: c_int,
    z_out: *mut c_char,
) -> c_int {
    if z_name.is_null() || z_out.is_null() || n_out <= 0 {
        return ffi::SQLITE_CANTOPEN;
    }
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let mut name = unsafe { CStr::from_ptr(z_name) }.to_bytes().to_vec();
        let mut strict = false;
        if let Some(address) = unsafe { address_with_shared_cache(z_name) } {
            let read = unsafe { parse_uri_params(address.as_ptr().cast(), ffi::SQLITE_OPEN_URI) };
            strict = read.as_ref().is_ok_and(|(_, params)| wants_strict(params));
            // If the address can't be opened, `xOpen` has to say why.
            static NUMBER: AtomicU64 = AtomicU64::new(0);
            let bare = without_mark(&String::from_utf8_lossy(&name)).to_string();
            let mark = read.and_then(|(path, params)| mark_of(&bare, &path, &params));
            let mark = mark.unwrap_or_else(|_| Some(NUMBER.fetch_add(1, Ordering::Relaxed).to_string()));
            name = mark.map_or(bare.clone(), |mark| format!("{bare}{MARK}{mark}")).into_bytes();
        }
        let _ = SHARED_AND_STRICT.try_with(|cell| cell.set(strict));
        name.push(0);
        if name.len() > n_out as usize {
            // Fail closed instead of silently truncating a tenant prefix/URI!
            return ffi::SQLITE_CANTOPEN;
        }
        unsafe {
            ptr::copy_nonoverlapping(name.as_ptr().cast::<c_char>(), z_out, name.len());
        }
        ffi::SQLITE_OK
    }))
    .unwrap_or(ffi::SQLITE_CANTOPEN)
}

/// Not if nobody says anything about it.
pub(super) fn wants_strict(params: &HashMap<String, String>) -> bool {
    let in_address = params.get("sync").or_else(|| params.get("sync_mode")).filter(|sync| !sync.trim().is_empty());
    let says = in_address.cloned().or_else(|| env_non_empty("LITEBUCKET_SYNC_MODE"));
    says.is_some_and(|sync| SyncMode::parse(&sync) == SyncMode::Strict)
}

pub(super) unsafe extern "C" fn vfs_randomness(
    _vfs: *mut ffi::sqlite3_vfs,
    n_byte: c_int,
    z_out: *mut c_char,
) -> c_int {
    if n_byte <= 0 || z_out.is_null() {
        return 0;
    }
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let slice = unsafe { std::slice::from_raw_parts_mut(z_out.cast::<u8>(), n_byte as usize) };
        use aes_gcm::aead::rand_core::RngCore;
        aes_gcm::aead::OsRng.fill_bytes(slice);
        n_byte
    }))
    .unwrap_or(0)
}

pub(super) unsafe extern "C" fn vfs_sleep(_vfs: *mut ffi::sqlite3_vfs, microseconds: c_int) -> c_int {
    if microseconds > 0 {
        std::thread::sleep(std::time::Duration::from_micros(microseconds as u64));
    }
    microseconds
}

pub(super) unsafe extern "C" fn vfs_current_time(_vfs: *mut ffi::sqlite3_vfs, pr_now: *mut f64) -> c_int {
    if pr_now.is_null() {
        return ffi::SQLITE_ERROR;
    }
    let unix_ms = Utc::now().timestamp_millis() as f64;
    // Julian day offset for Unix epoch 1970-01-01
    unsafe { *pr_now = 2440587.5 + (unix_ms / 86_400_000.0) };
    ffi::SQLITE_OK
}

pub(super) unsafe extern "C" fn vfs_current_time_i64(
    _vfs: *mut ffi::sqlite3_vfs,
    pi_now: *mut ffi::sqlite3_int64,
) -> c_int {
    if pi_now.is_null() {
        return ffi::SQLITE_ERROR;
    }
    let unix_ms = Utc::now().timestamp_millis();
    unsafe { *pi_now = 210_866_760_000_000 + unix_ms };
    ffi::SQLITE_OK
}

pub(super) unsafe fn register_s3ltx_vfs() {
    let raw = alloc_raw_vfs();
    let rc = unsafe { ffi::sqlite3_vfs_register(raw, 0) };
    assert_eq!(rc, ffi::SQLITE_OK, "failed to register s3ltx SQLite VFS");
}

