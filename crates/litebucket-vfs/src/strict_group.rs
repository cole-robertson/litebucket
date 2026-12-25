//! Strict commits: encoding, uploading and publishing one LTX frame, and **strict group commit**,
//! which lets one frame carry every transaction that is waiting for a PUT.
//!
//! # The problem
//!
//! SQLite calls `xSync` while it holds the write lock. Uploading there makes writers on one
//! database queue for one round trip each.
//!
//! # How a grouped commit runs
//!
//! 1. `xSync` moves the transaction into `staged_pages` and joins the staged [`GroupBatch`].
//! 2. `xUnlock(SHARED)` gives the writer slot to the next writer, and only then waits.
//! 3. The first waiter leads: it uploads everything staged as one LTX frame. The others sleep.
//! 4. The frame lands and is published: every transaction in it returns `SQLITE_OK`. Or it fails:
//!    every transaction in it, and every one staged on top of it, returns an I/O error.
//!
//! There is no batching delay. A lone writer leads at once and sends the requests it always sent.
//!
//! # Who can see a transaction that is not durable yet
//!
//! Only the next writer, which builds on it and fails with it. Everybody else (readers, bookmarks,
//! the commit push hook, compaction) sees the last published state, exactly as during the PUT of
//! an ungrouped strict commit. A connection reads the staged state only once it holds the writer
//! slot; [`FileGroup::about_to_write`] is how `xLock(SHARED)` knows to take the slot that early.
//!
//! # Where SQLite can be told that a commit failed
//!
//! `pager_end_transaction` finalizes the journal, then calls `SQLITE_FCNTL_COMMIT_PHASETWO`, then
//! `xUnlock(SHARED)`. An `SQLITE_IOERR` from either puts the pager in its error state: COMMIT
//! fails, the page cache is dropped, and every page read fails until it has been. `SQLITE_BUSY`
//! would not: SQLite would keep the lost pages and call the transaction still open.
//!
//! Three cases never get that far, so they do not wait in `xUnlock`:
//! - **A commit across databases** ignores errors from phase two once the super-journal is gone.
//!   Such a connection has an attached (or temp) database, and is not grouped: see
//!   [`FileGroup::lone_statement`].
//! - **`locking_mode=EXCLUSIVE`** never calls `xUnlock`. The wait then happens in phase two. Only
//!   a deleted journal proves the locking mode is normal, so `journal_mode` TRUNCATE, PERSIST,
//!   MEMORY and OFF wait there too: safe, but they hold the writer slot and do not share a PUT.
//! - **Another statement still open on the connection** keeps `SHARED` after the commit, and would
//!   go on reading after the slot is gone. Not grouped either.

use super::*;

use std::cell::{Cell, RefCell};

/// How long other writers stand back after one that cannot join a group was turned away. Longer
/// than the longest sleep of SQLite's default busy handler (100 ms), so that it does come back.
const OUTSIDER_TURN: Duration = Duration::from_millis(250);

// ------------------------------------------------------------------------------------------------
// One strict LTX frame
// ------------------------------------------------------------------------------------------------

/// An encoded LTX frame and what its upload needs, captured under the `DbInner` lock.
pub(super) struct StrictFrame {
    s3: Arc<dyn BlockingObjectStore>,
    pub(super) prefix: String,
    pub(super) txid: u64,
    key: String,
    manifest_key: String,
    manifest_etag: Option<(String, u64)>,
    body: Vec<u8>,
    hdr: LtxHeader,
    commit_pages: u32,
    lease_deadline: Option<Instant>,
    lease_margin: Duration,
    /// `manifest.json` holding the wrapped key, for the first frame of an envelope-encrypted DB.
    seed_manifest: Option<Vec<u8>>,
    /// [`Self::upload`] stored `seed_manifest`.
    pub(super) envelope_seeded: bool,
}

impl StrictFrame {
    pub(super) fn encode(
        g: &DbInner,
        pages: &BTreeMap<u32, Vec<u8>>,
        commit_pages: u32,
    ) -> Result<Self, VfsError> {
        let txid = g.current_txid + 1;
        let now_ms = Utc::now().timestamp_millis();
        let mut body = encode_ltx_with_key(
            LTX_FLAG_INCREMENTAL,
            g.page_size as u32,
            commit_pages,
            txid,
            txid,
            now_ms,
            pages,
            g.encryption_key.as_ref(),
        )?;
        let hdr = LtxHeader::decode(&body)?;
        if g.mutant_hooks.corrupt_uploaded_ltx_bit && body.len() > LTX_HEADER_SIZE + 8 {
            let idx = body.len() - 1;
            body[idx] ^= 0x01;
        }
        let seed_manifest = if txid == 1
            && !g.manifest_dek_persisted
            && let Some(ref wd) = g.manifest_wrapped_dek
        {
            let seed = SnapshotManifest {
                snapshot_txid: 0,
                snapshot_key: String::new(),
                page_size: g.page_size as u32,
                commit_pages: 0,
                updated_at_ms: now_ms,
                chunk_pages: g.snapshot_chunk_pages.max(1),
                chunks: Vec::new(),
                inline_chunk_b64: None,
                hot_page_ranges: Vec::new(),
                db_checksum: None,
                boot_pack_key: None,
                parent_prefixes: Vec::new(),
                expires_at_ms: g.manifest_expires_at_ms,
                wrapped_dek: Some(wd.clone()),
                fork_parent_prefix: g.manifest_fork_parent_prefix.clone(),
                fork_txid: g.manifest_fork_txid,
            };
            Some(serde_json::to_vec(&seed).unwrap())
        } else {
            None
        };
        Ok(Self {
            s3: Arc::clone(&g.s3),
            prefix: g.prefix.clone(),
            txid,
            key: g.ltx_key(txid),
            manifest_key: g.manifest_key(),
            manifest_etag: g.last_manifest_etag.clone(),
            body,
            hdr,
            commit_pages,
            lease_deadline: if g.write_lease_enabled {
                g.lease_held_until
            } else {
                None
            },
            lease_margin: Duration::from_millis(((g.write_lease_ttl_ms as u64) / 2).max(1_500)),
            seed_manifest,
            envelope_seeded: false,
        })
    }

    /// Blocking network PUT. Runs WITHOUT holding `DbInner`'s mutex!
    ///
    /// When we hold a fresh distributed write lease (well within safety margin), no peer can
    /// compact/GC ahead of us — saving a full WAN RTT (1-RTT Strict commits!). Otherwise, verify
    /// `manifest.snapshot_txid < txid` via conditional `304 Not Modified` GET so a paused
    /// zombie can never hide a ghost LTX behind a compacted snapshot.
    pub(super) fn upload(&mut self) -> Result<(), VfsError> {
        // Fail-closed ordering for brand-new envelope-encrypted DBs: atomically fence and persist
        // `wrapped_dek` in `manifest.json` (`If-None-Match: *`) BEFORE uploading txid=1!
        if let Some(seed) = self.seed_manifest.take() {
            match self.s3.put_if_none_match(&self.manifest_key, seed) {
                Ok(_) => self.envelope_seeded = true,
                Err(S3Error::PreconditionFailed(_)) => return Err(VfsError::Fenced),
                Err(e) => return Err(VfsError::S3(e)),
            }
        }
        let body = std::mem::take(&mut self.body);
        match put_commit_ltx_resolving_ambiguity(self.s3.as_ref(), &self.prefix, &self.key, body) {
            Ok(()) => {}
            Err(S3Error::PreconditionFailed(_)) => return Err(VfsError::Fenced),
            Err(e) => return Err(VfsError::S3(e)),
        }
        let lease_still_fresh = self
            .lease_deadline
            .is_some_and(|deadline| Instant::now() + self.lease_margin < deadline);
        if lease_still_fresh {
            return Ok(());
        }
        DbInner::check_not_behind_compacted_snapshot_conditional(
            self.s3.as_ref(),
            &self.manifest_key,
            &self.key,
            self.txid,
            self.manifest_etag.as_ref().map(|(e, t)| (e.as_str(), *t)),
        )
    }

    /// Make the uploaded frame the state every connection reads. The caller has drained readers
    /// with [`wait_for_commit_publish_slot`].
    pub(super) fn publish(&self, g: &mut DbInner, pages: BTreeMap<u32, Vec<u8>>) {
        let hdr = &self.hdr;
        let tag = hdr.payload_crc64 ^ (hdr.timestamp_ms as u64);
        g.object_tags.insert(Arc::from(self.key.as_str()), tag);
        if let Some(cc) = pages.get(&1).and_then(|p| page1_change_counter(p)) {
            g.last_committed_change_counter = Some(cc);
        }
        let l2_k = l2_scoped_key(&g.s3_bucket, &self.key, &g.object_tags);
        let enc_key = g.encryption_key.clone();
        let l2_arc = g.disk_cache.clone();
        let mut l2_guard = l2_arc.as_ref().map(|d| d.lock());
        for (slot, (pgno, page_bytes)) in pages.into_iter().enumerate() {
            let (start, _end) = hdr.page_byte_range(slot);
            if let Some(ref mut l2) = l2_guard {
                l2.insert_with_key(&l2_k, start, &page_bytes, enc_key.as_ref());
            }
            g.page_index.insert_overlay(
                pgno,
                &self.key,
                start,
                hdr.min_txid,
                hdr.max_txid,
                hdr.is_encrypted(),
                hdr.is_snapshot(),
            );
            g.cache.insert_main(pgno, page_bytes);
        }
        drop(l2_guard);
        g.page_index.retain_up_to(self.commit_pages);
        g.cache.invalidate_above(self.commit_pages);
        g.commit_pages = self.commit_pages;
        g.current_txid = self.txid;
        g.flushes += 1;
        g.fenced = false;
        g.last_write_at = Some(Instant::now());
        g.standby_unchanged_polls = 0;
    }
}

// ------------------------------------------------------------------------------------------------
// Batches and the per-database group state
// ------------------------------------------------------------------------------------------------

#[derive(Debug, Clone)]
enum BatchState {
    /// Staged or being uploaded.
    Pending,
    /// In the bucket, but some reader still holds the state before it.
    Durable,
    /// In the bucket, and what every new reader sees.
    Published,
    /// Not committed. `fenced`: because another writer took the txid.
    Lost { fenced: bool, why: String },
}

/// The transactions that one PUT carries. They commit or fail together. Only changes under the
/// `DbInner` lock.
pub(super) struct GroupBatch {
    state: Mutex<BatchState>,
    /// One of the transactions changed the schema.
    new_schema: AtomicBool,
}

impl GroupBatch {
    fn new() -> Self {
        Self {
            state: Mutex::new(BatchState::Pending),
            new_schema: AtomicBool::new(false),
        }
    }

    fn state(&self) -> BatchState {
        self.state.lock().clone()
    }

    fn set(&self, state: BatchState) {
        *self.state.lock() = state;
    }

    fn is_published(&self) -> bool {
        matches!(*self.state.lock(), BatchState::Published)
    }

    /// Records why this batch was lost as the thread's last error, if it was.
    fn check_lost(&self) -> Result<(), CommitLost> {
        let BatchState::Lost { fenced, why } = self.state() else {
            return Ok(());
        };
        LOST_TO_FENCE.set(LOST_TO_FENCE.get() || fenced);
        set_last_vfs_error(format!("transaction not committed: {why}"));
        Err(CommitLost)
    }
}

/// The transaction, or one it was built on, is not in the bucket.
#[derive(Debug)]
pub(super) struct CommitLost;

/// Group commit state of one database, shared by every connection of the pool.
#[derive(Default)]
pub(super) struct StrictGroup {
    enabled: bool,
    /// Open files on this state. With one there is nobody to share a PUT with.
    open_files: usize,
    staged: Option<Arc<GroupBatch>>,
    uploading: Option<Arc<GroupBatch>>,
    /// A waiter is uploading. The others sleep on `settled`.
    leader: bool,
    settled: Arc<Condvar>,
    /// A writer that cannot join a group was turned away because one is running, and the time
    /// until which the next turn is reserved for it. Without this it would never find a moment
    /// with nothing in flight.
    outsider: Option<(usize, Instant)>,
}

impl StrictGroup {
    /// See [`S3VfsOptions::strict_group_commit`].
    pub(super) fn new(mode: SyncMode, switch: Option<bool>, write_lease: bool) -> Self {
        Self {
            enabled: mode == SyncMode::Strict && switch.unwrap_or(write_lease),
            ..Self::default()
        }
    }

    /// Transactions are staged or uploading, so the writer's state is ahead of the readers'.
    pub(super) fn unsettled(&self) -> bool {
        self.staged.is_some() || self.uploading.is_some()
    }

    fn newest(&self) -> Option<&Arc<GroupBatch>> {
        self.staged.as_ref().or(self.uploading.as_ref())
    }

    /// The writer sees a schema that readers do not see yet.
    fn schema_unsettled(&self) -> bool {
        self.staged
            .iter()
            .chain(&self.uploading)
            .any(|batch| batch.new_schema.load(Ordering::Relaxed))
    }

    /// `file` wanted the writer slot and has to wait for the group to settle first.
    pub(super) fn turn_away(&mut self, file: usize) {
        if !self.reserved_for_another(file) {
            self.outsider = Some((file, Instant::now() + OUTSIDER_TURN));
        }
    }

    /// The next turn belongs to a writer that is not `file`.
    pub(super) fn reserved_for_another(&self, file: usize) -> bool {
        self.outsider
            .is_some_and(|(waiting, until)| waiting != file && until > Instant::now())
    }

    /// `file` got the writer slot.
    pub(super) fn slot_taken_by(&mut self, file: usize) {
        self.outsider.take_if(|(waiting, _)| *waiting == file);
    }
}

impl DbInner {
    /// Move the writer's dirty pages into the staged batch. `None`: this transaction has to be
    /// uploaded alone, by the ordinary path.
    pub(super) fn stage_in_group(
        &mut self,
        header_pages: Option<u32>,
    ) -> Result<Option<Arc<GroupBatch>>, VfsError> {
        let pages = self.effective_pages_for(true);
        let head_pages = self
            .staged_commit_pages
            .or(self.flushing_commit_pages)
            .unwrap_or(self.commit_pages);
        if !self.group.enabled
            || self.group.open_files < 2
            // The first frame may have to persist the encryption envelope before it.
            || self.current_txid == 0
            // Shrinking: a later transaction in the batch could grow back over the pages it drops.
            || pages < head_pages
            // SQLite will truncate the file after `xSync`, in a second frame.
            || header_pages != Some(pages)
            // One frame, and so the RAM of one PUT, stays as small as it is without groups.
            || self.staged_pages.len() + self.dirty_pages.len() > self.snapshot_chunk_pages as usize
        {
            return Ok(None);
        }
        let dirty = self
            .dirty_pages
            .take_all_to_map()
            .map_err(|e| VfsError::S3(S3Error::Config(format!("dirty spill read error: {e}"))))?;
        let cookie = |page1: &[u8]| page1.get(40..44).map(<[u8]>::to_vec);
        let old_cookie = match self.unflushed_page(1, true) {
            Some(page1) => cookie(page1),
            None => self.cache.peek_with(1, cookie).flatten(),
        };
        // An unknown old cookie counts as a change.
        let new_schema = old_cookie.is_none() || dirty.get(&1).and_then(|p| cookie(p)) != old_cookie;
        self.staged_pages.extend(dirty);
        self.staged_commit_pages = Some(pages);
        self.staged_commits += 1;
        self.staged_since.get_or_insert_with(Instant::now);
        self.pending_truncate_pages = None;
        self.commits += 1;
        self.writer_base_commits = Some(self.commits);
        self.last_write_at = Some(Instant::now());
        let batch = self
            .group
            .staged
            .get_or_insert_with(|| Arc::new(GroupBatch::new()));
        batch.new_schema.fetch_or(new_schema, Ordering::Relaxed);
        Ok(Some(Arc::clone(batch)))
    }

    /// Forget the writer's transaction. SQLite's rollback of it stays local.
    fn discard_writer_pages(&mut self) {
        self.dirty_pages.clear();
        self.pending_truncate_pages = None;
        self.failed_sync_in_txn = true;
    }
}

// ------------------------------------------------------------------------------------------------
// Waiting, leading, failing
// ------------------------------------------------------------------------------------------------

#[derive(Clone, Copy, PartialEq, Eq)]
enum Until {
    /// The PUT has landed. Never waits for a reader.
    Durable,
    /// New readers see it too, so the caller may be told "ok".
    Published,
}

/// Wait for `batch`. A committer of the batch passes `lead`, and uploads it if nobody else is:
/// every batch has one, so the others can simply wait.
fn wait(
    inner: &Arc<Mutex<DbInner>>,
    batch: &GroupBatch,
    until: Until,
    lead: bool,
) -> Result<(), CommitLost> {
    let mut g = inner.lock();
    loop {
        match batch.state() {
            BatchState::Published => return Ok(()),
            BatchState::Durable if until == Until::Durable => return Ok(()),
            BatchState::Lost { .. } => return batch.check_lost(),
            BatchState::Pending | BatchState::Durable => {}
        }
        if lead && !g.group.leader {
            g.group.leader = true;
            drop(g);
            let leading = Leading(inner);
            let landed = upload_staged(inner);
            drop(leading);
            if let Some(frame) = landed {
                fire_commit_push_hook(&frame.prefix, frame.txid);
            }
            g = inner.lock();
        } else {
            let settled = Arc::clone(&g.group.settled);
            settled.wait(&mut g);
        }
    }
}

/// Wait until everything staged right now has landed or failed. `false` if it takes longer.
pub(super) fn drain(inner: &Arc<Mutex<DbInner>>, at_most: Option<Duration>) -> bool {
    let deadline = at_most.map(|d| Instant::now() + d);
    let mut g = inner.lock();
    let Some(newest) = g.group.newest().cloned() else {
        return true;
    };
    while matches!(newest.state(), BatchState::Pending | BatchState::Durable) {
        let settled = Arc::clone(&g.group.settled);
        match deadline {
            None => settled.wait(&mut g),
            Some(d) if settled.wait_until(&mut g, d).timed_out() => return false,
            Some(_) => {}
        }
    }
    true
}

/// Ends a leader's turn. Only this clears `leader`, so there is never a second one. After a panic
/// the batch is still marked as uploading: nobody may be left waiting for it.
struct Leading<'a>(&'a Arc<Mutex<DbInner>>);

impl Drop for Leading<'_> {
    fn drop(&mut self) {
        let mut g = self.0.lock();
        if g.group.uploading.is_some() {
            g.publishing_commit = false;
            g.lose_group(false, "the upload was interrupted".into());
        }
        g.group.leader = false;
        g.group.settled.notify_all();
    }
}

/// Upload everything staged as one frame, publish it, and settle its batch either way. Returns
/// the frame if it is committed.
fn upload_staged(inner: &Arc<Mutex<DbInner>>) -> Option<StrictFrame> {
    let (batch, encoded) = {
        let mut g = inner.lock();
        let batch = g.group.staged.take()?;
        let commit_pages = g.staged_commit_pages.take().unwrap_or(g.commit_pages);
        g.flushing_pages = std::mem::take(&mut g.staged_pages);
        g.flushing_commit_pages = Some(commit_pages);
        g.staged_commits = 0;
        g.staged_since = None;
        g.group.uploading = Some(Arc::clone(&batch));
        let encoded = StrictFrame::encode(&g, &g.flushing_pages, commit_pages);
        (batch, encoded)
    };
    let frame = match encoded.and_then(|mut frame| frame.upload().map(|()| frame)) {
        Ok(frame) => frame,
        Err(e) => {
            fail_group(inner, &e);
            return None;
        }
    };
    {
        let mut g = inner.lock();
        // In one step, so that nobody who learns it is durable can still open the state before it.
        g.publishing_commit = true;
        batch.set(BatchState::Durable);
        g.group.settled.notify_all();
    }
    let mut g = wait_for_commit_publish_slot(inner);
    let pages = std::mem::take(&mut g.flushing_pages);
    g.flushing_commit_pages = None;
    frame.publish(&mut g, pages);
    g.group.uploading = None;
    batch.set(BatchState::Published);
    g.maybe_auto_compact();
    g.publishing_commit = false;
    g.sync_fast_read();
    drop(g);
    Some(frame)
}

/// The PUT failed. Everything in it and everything staged on top of it is lost.
fn fail_group(inner: &Arc<Mutex<DbInner>>, err: &VfsError) {
    let fenced = matches!(err, VfsError::Fenced);
    let catch_up = {
        let mut g = inner.lock();
        let txid = g.current_txid + 1;
        let why = if fenced {
            format!("another writer committed txid {txid} first")
        } else {
            format!("uploading txid {txid} failed: {err}")
        };
        warn!(prefix = %g.prefix, attempted_txid = txid, error = %err, "strict group commit failed");
        g.lose_group(fenced, why);
        g.group.settled.notify_all();
        fenced && (g.auto_refresh_on_lock || g.write_lease_enabled)
    };
    if catch_up {
        // Load the rival's commits here, with new readers held off. Left to the next reader that
        // finds the pool idle, a busy pool stays fenced for seconds.
        let mut g = wait_for_commit_publish_slot(inner);
        if g.fenced {
            let _ = g.catch_up_inner_opts(true);
        }
        g.publishing_commit = false;
        g.sync_fast_read();
    }
}

impl DbInner {
    fn lose_group(&mut self, fenced: bool, why: String) {
        let staged = if self.mutant_hooks.keep_group_staged_on_lost_base {
            None
        } else {
            self.staged_pages.clear();
            self.staged_commit_pages = None;
            self.staged_commits = 0;
            self.staged_since = None;
            self.group.staged.take()
        };
        self.flushing_pages.clear();
        self.flushing_commit_pages = None;
        for batch in self.group.uploading.take().into_iter().chain(staged) {
            batch.set(BatchState::Lost {
                fenced,
                why: why.clone(),
            });
        }
        // Every page cache in the pool may hold pages of a lost transaction.
        self.pager_reset_gen = self.pager_reset_gen.wrapping_add(1);
        self.last_committed_change_counter = None;
        if fenced {
            self.fenced = true;
            self.fenced_events += 1;
            self.lease_held_until = None;
            self.lease_etag = None;
        }
        self.sync_fast_read();
    }
}

// ------------------------------------------------------------------------------------------------
// One open file
// ------------------------------------------------------------------------------------------------

/// The functions of the SQLite library that opened a file. An extension must not call the SQLite
/// linked into itself with a handle that belongs to its host.
#[derive(Clone, Copy)]
#[repr(C)]
pub struct SqliteApi {
    next_stmt: unsafe extern "C" fn(*mut ffi::sqlite3, *mut ffi::sqlite3_stmt) -> *mut ffi::sqlite3_stmt,
    stmt_busy: unsafe extern "C" fn(*mut ffi::sqlite3_stmt) -> c_int,
    stmt_readonly: unsafe extern "C" fn(*mut ffi::sqlite3_stmt) -> c_int,
    db_name: unsafe extern "C" fn(*mut ffi::sqlite3, c_int) -> *const c_char,
    file_control:
        unsafe extern "C" fn(*mut ffi::sqlite3, *const c_char, c_int, *mut c_void) -> c_int,
}

impl SqliteApi {
    /// The SQLite linked into this binary.
    pub(super) const LINKED: Self = Self {
        next_stmt: ffi::sqlite3_next_stmt,
        stmt_busy: ffi::sqlite3_stmt_busy,
        stmt_readonly: ffi::sqlite3_stmt_readonly,
        db_name: ffi::sqlite3_db_name,
        file_control: ffi::sqlite3_file_control,
    };

    /// `None` if any function is missing.
    ///
    /// # Safety
    /// `fns` are null or, in this order, `sqlite3_next_stmt`, `sqlite3_stmt_busy`,
    /// `sqlite3_stmt_readonly`, `sqlite3_db_name` and `sqlite3_file_control` of the SQLite that
    /// will use the VFS.
    pub unsafe fn from_host(fns: [*const c_void; 5]) -> Option<Self> {
        if fns.iter().any(|f| f.is_null()) {
            return None;
        }
        // SAFETY: the caller's promise, and `SqliteApi` is `repr(C)` with exactly these fields.
        Some(unsafe { std::mem::transmute::<[*const c_void; 5], Self>(fns) })
    }
}

thread_local! {
    /// The journal this thread deleted last. SQLite deletes it right before phase two of a commit.
    static DELETED_JOURNAL: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
    /// A transaction on this thread was lost because another writer took its txid.
    static LOST_TO_FENCE: Cell<bool> = const { Cell::new(false) };
}

/// Called by `xDelete`.
pub(super) fn journal_deleted(name: &CStr) {
    DELETED_JOURNAL.with_borrow_mut(|j| {
        j.clear();
        j.extend_from_slice(name.to_bytes());
    });
}

/// Whether a transaction on this thread was lost to another writer since the last call.
pub(super) fn take_lost_to_fence() -> bool {
    LOST_TO_FENCE.take()
}

/// What group commit tracks for one open database file.
pub(super) struct FileGroup {
    api: Option<SqliteApi>,
    /// SQLite's `&pBt->db`, from `SQLITE_FCNTL_PDB`.
    db: *mut *mut ffi::sqlite3,
    journal: Vec<u8>,
    /// The batch that holds this connection's commit, until the commit has been answered.
    commit: Option<Arc<GroupBatch>>,
    /// This connection holds the writer slot and reads the staged state. This batch is the newest
    /// one in it.
    base: Option<Arc<GroupBatch>>,
    /// A grouped commit gave the writer slot away, so nothing protects this connection's view any
    /// more. SQLite unlocks the file next.
    finished: bool,
}

impl FileGroup {
    pub(super) fn new(api: Option<SqliteApi>, name: &CStr) -> Self {
        Self {
            api,
            db: ptr::null_mut(),
            journal: [name.to_bytes(), b"-journal"].concat(),
            commit: None,
            base: None,
            finished: false,
        }
    }

    pub(super) fn set_db(&mut self, db: *mut c_void) {
        self.db = db.cast();
    }

    /// The statement that is running on this connection, if its transaction cannot reach further
    /// than this file: no attached database, no temp database, and no second open statement.
    fn lone_statement(&self) -> Option<*mut ffi::sqlite3_stmt> {
        let api = self.api?;
        // SAFETY: SQLite passed `db` for as long as the file is open, and calls the VFS on the
        // thread that holds the connection's (recursive) mutex.
        unsafe {
            let db = *self.db.as_ref()?;
            if db.is_null() || !(api.db_name)(db, 2).is_null() {
                return None;
            }
            let mut temp_file: *mut ffi::sqlite3_file = ptr::null_mut();
            let has_temp = (api.file_control)(
                db,
                c"temp".as_ptr(),
                ffi::SQLITE_FCNTL_FILE_POINTER,
                (&raw mut temp_file).cast(),
            );
            if has_temp == ffi::SQLITE_OK {
                return None;
            }
            let mut running = None;
            let mut stmt = (api.next_stmt)(db, ptr::null_mut());
            while !stmt.is_null() {
                if (api.stmt_busy)(stmt) != 0 && running.replace(stmt).is_some() {
                    return None;
                }
                stmt = (api.next_stmt)(db, stmt);
            }
            running
        }
    }

    /// SQLite is taking `SHARED` only on its way to `RESERVED`. A statement that writes, on a
    /// connection with one database, opens its write transaction before it does anything else, so
    /// nothing it reads under `SHARED` can reach the application.
    pub(super) fn about_to_write(&self) -> bool {
        self.lone_statement().is_some_and(|stmt| {
            // SAFETY: `lone_statement` implies `api`, and the statement is running.
            self.api
                .is_some_and(|api| unsafe { (api.stmt_readonly)(stmt) } == 0)
        })
    }

    /// Take the writer slot already in `xLock(SHARED)`, so that the pages SQLite reads on its way
    /// to `RESERVED` are the staged ones that this transaction builds on.
    pub(super) fn join(&mut self, g: &mut DbInner, file: usize) -> c_int {
        let now = Instant::now();
        let lease_lapsed = g.write_lease_enabled && g.lease_held_until.is_none_or(|t| t <= now);
        if g.writer_owner.is_some_and(|owner| owner != file)
            || g.yielding
            || g.fenced
            || g.pending_refresh.is_some()
            || lease_lapsed
            || g.group.reserved_for_another(file)
        {
            return ffi::SQLITE_BUSY;
        }
        g.last_activity_at = now;
        g.writer_owner = Some(file);
        g.writer_lock_level = ffi::SQLITE_LOCK_SHARED;
        g.writer_base_commits = Some(g.commits);
        g.writer_base_reset_gen = Some(g.pager_reset_gen);
        g.shared_readers.insert(file);
        self.base = g.group.newest().cloned();
        ffi::SQLITE_OK
    }

    /// The published state, which is all that the lock-free read path knows, is not what this
    /// connection may read.
    pub(super) fn has_own_view(&self) -> bool {
        self.base.is_some() || self.finished
    }

    /// This connection has the writer slot and builds on staged transactions.
    pub(super) fn has_joined(&self) -> bool {
        self.base.is_some()
    }

    /// Whether what this connection has read so far still stands.
    pub(super) fn check_view(&self) -> Result<(), CommitLost> {
        if self.finished {
            set_last_vfs_error("read after a grouped commit without a new transaction");
            return Err(CommitLost);
        }
        self.base.as_ref().map_or(Ok(()), |base| base.check_lost())
    }

    /// `xSync` of a transaction.
    pub(super) fn sync(&mut self, inner: &Arc<Mutex<DbInner>>) -> c_int {
        DELETED_JOURNAL.with_borrow_mut(Vec::clear);
        // SQLite syncs twice in one transaction only to undo the first.
        let first = self
            .commit
            .take()
            .map_or(Ok(()), |c| wait(inner, &c, Until::Published, true));
        if first.is_err() || self.check_view().is_err() {
            inner.lock().discard_writer_pages();
            return ffi::SQLITE_IOERR_FSYNC;
        }
        let enabled = inner.lock().group.enabled;
        let may_group = enabled && self.lone_statement().is_some();
        let synced = sync_commit_unlocked(inner, may_group.then_some(&mut self.commit));
        match synced {
            Ok(()) => ffi::SQLITE_OK,
            Err(_) if self.check_view().is_err() => ffi::SQLITE_IOERR_FSYNC,
            Err(VfsError::Fenced | VfsError::Backpressure) => ffi::SQLITE_BUSY,
            Err(_) => ffi::SQLITE_IOERR_FSYNC,
        }
    }

    /// `SQLITE_FCNTL_COMMIT_PHASETWO`: the journal is finalized, the lock is still held, and this
    /// is the last call that SQLite makes in every locking mode.
    pub(super) fn phase_two(&mut self, inner: &Arc<Mutex<DbInner>>) -> c_int {
        let journal_deleted =
            DELETED_JOURNAL.with_borrow_mut(|j| std::mem::take(j) == self.journal);
        let settled = match (&self.commit, &self.base) {
            (Some(_), _) if journal_deleted => return ffi::SQLITE_NOTFOUND, // `unlock` will wait
            (Some(commit), _) => wait(inner, commit, Until::Published, true),
            (None, Some(base)) => wait(inner, base, Until::Durable, false),
            (None, None) => return ffi::SQLITE_NOTFOUND,
        };
        if settled.is_err() {
            self.commit = None;
            return ffi::SQLITE_IOERR_FSYNC;
        }
        if self.commit.take().is_some() {
            self.base = None; // published along with it
        }
        ffi::SQLITE_NOTFOUND
    }

    /// `xUnlock`, before the writer slot is released.
    pub(super) fn before_unlock(
        &mut self,
        inner: &Arc<Mutex<DbInner>>,
        level: c_int,
    ) -> UnlockPlan {
        if level == ffi::SQLITE_LOCK_NONE {
            self.base = None;
            self.finished = false;
        }
        if let Some(commit) = self.commit.take() {
            self.base = None;
            self.finished = level == ffi::SQLITE_LOCK_SHARED;
            return UnlockPlan::ReleaseThenWait(commit);
        }
        let Some(base) = self.base.clone() else {
            return UnlockPlan::Release;
        };
        if base.is_published() {
            self.base = None;
            return UnlockPlan::Release;
        }
        // The transaction wrote nothing or was rolled back, on top of what others staged. If the
        // reason is `SQLITE_SCHEMA`, SQLite now reads the schema as a reader and runs the statement
        // again. It would go in circles until readers see the new schema. This must not wait for
        // readers to leave: one of them may belong to this very thread.
        let new_schema = inner.lock().group.schema_unsettled();
        if new_schema {
            let _ = wait(inner, &base, Until::Durable, false);
        }
        // Another statement may go on reading under `SHARED`. Keep the slot, and with it the view,
        // until SQLite lets go. Pages of `base` that stay in its page cache are harmless: the
        // change counter gives them away to a reader, and `pager_reset_gen` does if `base` is lost.
        UnlockPlan::KeepSlot
    }

    /// `xUnlock`, after the writer slot is released: answer the COMMIT.
    pub(super) fn answer(inner: &Arc<Mutex<DbInner>>, commit: &Arc<GroupBatch>) -> c_int {
        if inner.lock().mutant_hooks.ack_group_before_put {
            let (inner, commit) = (Arc::clone(inner), Arc::clone(commit));
            std::thread::spawn(move || wait(&inner, &commit, Until::Published, true));
            return ffi::SQLITE_OK;
        }
        match wait(inner, commit, Until::Published, true) {
            Ok(()) => ffi::SQLITE_OK,
            Err(CommitLost) => ffi::SQLITE_IOERR_FSYNC,
        }
    }
}

impl FileGroup {
    /// `xClose`. Rolling back pages that SQLite had already written syncs too. In exclusive
    /// locking mode nobody waited for that, and the batch would be left without a leader.
    pub(super) fn close(self, inner: &Arc<Mutex<DbInner>>) {
        if let Some(commit) = self.commit {
            let _ = wait(inner, &commit, Until::Published, true);
        }
    }
}

/// What `xUnlock` does with the writer slot.
pub(super) enum UnlockPlan {
    Release,
    ReleaseThenWait(Arc<GroupBatch>),
    KeepSlot,
}

pub(super) fn file_opened(g: &mut DbInner) {
    g.group.open_files += 1;
}

pub(super) fn file_closed(g: &mut DbInner) {
    g.group.open_files = g.group.open_files.saturating_sub(1);
}
