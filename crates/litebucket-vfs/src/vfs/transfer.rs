//! Full-database `push`, `pull`, `restore`, and streaming `verify` transfers.

use super::*;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum PushIntegrityCheck {
    /// Run full `PRAGMA integrity_check;` before uploading (default).
    #[default]
    Full,
    /// Run `PRAGMA quick_check;` before uploading (verifies B-tree structure and pages without
    /// cross-checking every secondary index — substantially faster on multi-GB databases).
    Quick,
}

#[derive(Debug, Clone, Default)]
pub struct PushOptions {
    pub force: bool,
    pub encryption_key: Option<EncryptionKey>,
    pub integrity_check: PushIntegrityCheck,
    /// Override `LITEBUCKET_HOTLIST` (`None` = read `LITEBUCKET_HOTLIST`, defaulting to `true`).
    pub hotlist: Option<bool>,
}

#[derive(Debug, Clone, Serialize)]
pub struct PushReport {
    pub prefix: String,
    pub source_path: String,
    pub page_size: u32,
    pub commit_pages: u32,
    pub bytes_uploaded: usize,
    pub txid: u64,
    /// 1-RTT `.lbp` B-tree spine & root-page boot pack emitted for multi-chunk pushes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub boot_pack_key: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct PullReport {
    pub prefix: String,
    pub output_path: String,
    pub txid: u64,
    pub page_size: u32,
    pub commit_pages: u32,
    pub bytes_written: u64,
    pub integrity_check: String,
    /// Cumulative XOR of `page_checksum(pgno, plain_bytes)` across all pulled pages `1..=commit_pages`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub db_checksum: Option<u64>,
}

/// Import an existing local SQLite database file into S3/R2 as `txid=1` (checkpointing any
/// pending WAL frames first and verifying `PRAGMA integrity_check == ok`).
/// Refuses to overwrite an existing S3 prefix unless `force == true`. Then the file replaces the
/// database as its next version, and the old versions are removed once that is in place.
pub fn push_sqlite_file(
    s3_cfg: S3Config,
    prefix: &str,
    local_path: &Path,
    force: bool,
) -> Result<PushReport, VfsError> {
    let client = Arc::new(BlockingS3Client::new(s3_cfg)?);
    client.ensure_bucket()?;
    let key = EncryptionKey::from_env().map_err(|e| VfsError::Ltx(LtxError::Crypto(e)))?;
    push_sqlite_file_with_store_opts(client, prefix, local_path, force, key)
}

pub fn push_sqlite_file_with_store(
    client: Arc<dyn BlockingObjectStore>,
    prefix: &str,
    local_path: &Path,
    force: bool,
) -> Result<PushReport, VfsError> {
    push_sqlite_file_with_store_opts(client, prefix, local_path, force, None)
}

/// Open a local filesystem SQLite database explicitly bypassing the process-default VFS so
/// local operations (`pull` verification, `push` checkpointing, `clone --redact`) still work
/// reliably when `"litebucket"` has been registered as the process-default VFS (`LITEBUCKET_VFS=1`).
///
/// The database must already be there. SQLite would create a missing one empty and drop the WAL it left behind.
///
/// SQLite makes no checkpoint when this one closes, and leaves the `-wal` and `-shm` there. Otherwise it does both if nobody else has the database open just then: from the
/// files that it has open, and it deletes by name. If somebody has deleted or replaced them meanwhile, that writes old pages over the newer ones of another program, and
/// takes its files away. So whoever wants a checkpoint asks for one, after a look at [`crate::side_files`]. For a file that nobody else knows, there is [`open_own_sqlite`].
pub(crate) fn open_existing_local_sqlite(path: &Path) -> Result<Connection, rusqlite::Error> {
    let conn = open_own_sqlite(path)?;
    conn.set_db_config(rusqlite::config::DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, true)?;
    Ok(conn)
}

/// With this, SQLite does tidy up when the connection closes, as long as the files beside the database are still those that it has open. If nobody can tell, they stay.
///
/// If somebody has only taken the `-wal` away, and nobody has written anything into the database since, the rows that only we still have go into it that way.
pub(super) struct TidiesUp {
    conn: Option<Connection>,
    db_path: PathBuf,
    /// Without WAL mode, there is nothing to tidy up.
    is_wal: bool,
    files: SideFiles,
    /// The database after our checkpoint. `None`: nobody could tell later whether somebody has written into it.
    stamp: Option<(u64, u64)>,
}

impl TidiesUp {
    /// Whether nobody else has the database open, whichever files they have beside it. Then nobody can open it either until this connection is closed: SQLite takes the
    /// same lock when it tidies up, and one that is there already is fine.
    fn is_alone(conn: &Connection) -> bool {
        let mut file: *mut ffi::sqlite3_file = std::ptr::null_mut();
        // SAFETY: the connection is open, and only we use it. SQLite writes one pointer, which stays right until it is closed. In WAL mode, a connection that has read
        // something keeps its shared lock, so asking for the exclusive one is in order.
        unsafe {
            ffi::sqlite3_file_control(conn.handle(), c"main".as_ptr(), ffi::SQLITE_FCNTL_FILE_POINTER, (&raw mut file).cast()) == ffi::SQLITE_OK
                && file.as_ref().and_then(|file| file.pMethods.as_ref()).and_then(|methods| methods.xLock).is_some_and(|lock| lock(file, ffi::SQLITE_LOCK_EXCLUSIVE) == ffi::SQLITE_OK)
        }
    }

    fn nobody_has_written(&self) -> bool {
        let is_empty = std::fs::metadata(crate::wal_replicator::wal_path_for(&self.db_path)).map_or_else(|e| e.kind() == std::io::ErrorKind::NotFound, |wal| wal.len() == 0);
        is_empty && self.stamp.is_some() && crate::wal_replicator::file_stamp(&self.db_path) == self.stamp
    }
}

impl Drop for TidiesUp {
    fn drop(&mut self) {
        let Some(conn) = self.conn.take().filter(|_| self.is_wal) else { return };
        // The lock first. Whatever we see after that stays like that. If somebody else is there, we don't get it, hold nothing, and have nothing more to ask.
        let tidies_up = Self::is_alone(&conn)
            && has_another_shm(&self.db_path) == Some(false)
            && (!self.files.were_exchanged(&self.db_path) || self.nobody_has_written());
        if tidies_up {
            let _ = conn.set_db_config(rusqlite::config::DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, false);
        }
        let were_exchanged = !tidies_up && self.files.were_exchanged(&self.db_path);
        // Until it's closed, nobody can open the database, and stderr can keep us waiting.
        drop(conn);
        if were_exchanged {
            let line = exchanged_line(&self.db_path, ", and what was only in there can be missing in the database now");
            say_on_stderr(&line, Instant::now() + Duration::from_secs(1));
        }
    }
}

#[cfg(test)]
pub(super) type WhileSaying = Box<dyn FnMut(&str)>;
#[cfg(test)]
thread_local! {
    /// What a test does with each line, at the moment when it is said.
    pub(crate) static WHILE_SAYING: std::cell::RefCell<Option<WhileSaying>> = const { std::cell::RefCell::new(None) };
    /// What somebody does while `push` checks the database. Only for the test's own thread.
    pub(crate) static DURING_THE_CHECK: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
}

/// For a copy that nobody else knows yet: when this connection closes, all of it is in the file, and nothing lies beside it.
pub(crate) fn open_own_sqlite(path: &Path) -> Result<Connection, rusqlite::Error> {
    open_local_sqlite_rw(path, OpenFlags::empty())
}

/// [`open_existing_local_sqlite`] that creates a missing database. An empty one that nobody expects would be
/// restored or uploaded like any other, so this is only for tests.
#[cfg(test)]
pub(crate) fn open_local_sqlite(path: &Path) -> Result<Connection, rusqlite::Error> {
    open_local_sqlite_rw(path, OpenFlags::SQLITE_OPEN_CREATE)
}

pub(super) fn open_local_sqlite_rw(path: &Path, extra: OpenFlags) -> Result<Connection, rusqlite::Error> {
    let flags = OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX | extra;
    #[cfg(unix)]
    {
        Connection::open_with_flags_and_vfs(path, flags, "unix")
    }
    #[cfg(windows)]
    {
        Connection::open_with_flags_and_vfs(path, flags, "win32")
    }
    #[cfg(not(any(unix, windows)))]
    {
        Connection::open_with_flags(path, flags)
    }
}

/// Read-only sibling of [`open_existing_local_sqlite`] (used by `WalReplicator` to pin WAL read-marks
/// without interfering with `LITEBUCKET_VFS=1` or blocking concurrent local SQLite writers).
pub(crate) fn open_local_sqlite_ro(path: &Path) -> Result<Connection, rusqlite::Error> {
    let flags = OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX;
    #[cfg(unix)]
    {
        Connection::open_with_flags_and_vfs(path, flags, "unix")
    }
    #[cfg(windows)]
    {
        Connection::open_with_flags_and_vfs(path, flags, "win32")
    }
    #[cfg(not(any(unix, windows)))]
    {
        Connection::open_with_flags(path, flags)
    }
}

pub(crate) fn hotlist_enabled_from_env() -> bool {
    env_bool("LITEBUCKET_HOTLIST").unwrap_or(true)
}

pub(crate) fn collect_schema_root_pages(conn: &Connection) -> HashSet<u32> {
    let mut roots = HashSet::new();
    roots.insert(1);
    if let Ok(mut stmt) = conn.prepare("SELECT DISTINCT rootpage FROM sqlite_master WHERE rootpage > 0")
        && let Ok(rows) = stmt.query_map([], |r| r.get::<_, i64>(0))
    {
        for pg in rows.flatten() {
            if pg >= 1 && pg <= u32::MAX as i64 {
                roots.insert(pg as u32);
            }
        }
    }
    roots
}

/// Encode and upload a 1-RTT `.lbp` B-tree spine & schema root-page boot pack, prioritizing
/// Page 1, `sqlite_master` root pages, and lowest-numbered B-tree interior structural pages.
/// If incompressible pages push the bundle past [`BOOT_PACK_MAX_COMPRESSED_BYTES`], trims the
/// candidate list gracefully while retaining Page 1 + highest-priority roots.
#[allow(clippy::too_many_arguments)]
pub(crate) fn build_and_upload_boot_pack(
    store: &dyn BlockingObjectStore,
    prefix_slash: &str,
    txid: u64,
    page_size: u32,
    commit_pages: u32,
    priority_pages: BTreeMap<u32, Vec<u8>>,
    structural_pages: BTreeMap<u32, Vec<u8>>,
    encryption_key: Option<&EncryptionKey>,
    force: bool,
) -> Option<(String, usize, usize)> {
    if commit_pages <= 1 {
        return None;
    }
    let page1 = priority_pages
        .get(&1)
        .or_else(|| structural_pages.get(&1))?
        .clone();
    let mut bp_vec: Vec<(u32, Vec<u8>)> = Vec::with_capacity(BOOT_PACK_MAX_PAGES);
    let mut seen: HashSet<u32> = HashSet::with_capacity(BOOT_PACK_MAX_PAGES);
    bp_vec.push((1, page1));
    seen.insert(1);
    for (pg, bytes) in priority_pages {
        if bp_vec.len() >= BOOT_PACK_MAX_PAGES {
            break;
        }
        if pg >= 1 && pg <= commit_pages && seen.insert(pg) {
            bp_vec.push((pg, bytes));
        }
    }
    for (pg, bytes) in structural_pages {
        if bp_vec.len() >= BOOT_PACK_MAX_PAGES {
            break;
        }
        if pg >= 1 && pg <= commit_pages && seen.insert(pg) {
            bp_vec.push((pg, bytes));
        }
    }

    let mut limit = bp_vec.len();
    let encoded = loop {
        match encode_boot_pack(page_size, txid, &bp_vec[..limit], encryption_key) {
            Ok(Some(bytes)) => break Some((bytes, limit)),
            Ok(None) if limit > 1 => {
                limit = (limit / 2).max(1);
            }
            _ => break None,
        }
    }?;

    let (bp_bytes, page_count) = encoded;
    let compressed_len = bp_bytes.len();
    let uniq = &uuid::Uuid::new_v4().simple().to_string()[..12];
    let bp_key = format!("{prefix_slash}snapshots/boot-{txid:016x}-{uniq}.lbp");
    let put_res = if force {
        store.put_object(&bp_key, bp_bytes)
    } else {
        store.put_if_none_match(&bp_key, bp_bytes)
    };
    if put_res.is_ok() {
        Some((bp_key, page_count, compressed_len))
    } else {
        None
    }
}

pub fn push_sqlite_file_with_store_opts(
    client: Arc<dyn BlockingObjectStore>,
    prefix: &str,
    local_path: &Path,
    force: bool,
    encryption_key: Option<EncryptionKey>,
) -> Result<PushReport, VfsError> {
    push_sqlite_file_with_options(
        client,
        prefix,
        local_path,
        PushOptions {
            force,
            encryption_key,
            integrity_check: PushIntegrityCheck::Full,
            hotlist: None,
        },
    )
}

/// Import an existing local SQLite database file into S3/R2 as `txid=1` with explicit
/// [`PushOptions`] (integrity check mode, encryption key, hotlist/boot-pack toggle, and force).
pub fn push_sqlite_file_with_options(
    client: Arc<dyn BlockingObjectStore>,
    prefix: &str,
    local_path: &Path,
    opts: PushOptions,
) -> Result<PushReport, VfsError> {
    push_sqlite_file_with_fork(client, prefix, local_path, opts, (None, None))
}

/// `fork` is what goes into the manifest as `fork_parent_prefix` and `fork_txid`. A small database that isn't
/// pushed with `force` has no manifest or an empty one, so it is lost there.
pub(crate) fn push_sqlite_file_with_fork(
    client: Arc<dyn BlockingObjectStore>,
    prefix: &str,
    local_path: &Path,
    opts: PushOptions,
    fork: (Option<String>, Option<u64>),
) -> Result<PushReport, VfsError> {
    push_sqlite_file_with_store_chunk_pages_opts(client, prefix, local_path, opts, push_chunk_pages(), fork, &mut Default::default())
}

pub(super) fn push_chunk_pages() -> u32 {
    env_parse::<u32>("LITEBUCKET_SNAPSHOT_CHUNK_PAGES").filter(|&n| n >= 4).unwrap_or(DEFAULT_SNAPSHOT_CHUNK_PAGES)
}

/// The commit of a push in one file, for whoever pushes again if it fails: `replicate`.
#[derive(Default)]
pub(crate) struct FirstCommit {
    pub on_the_way: StillOnTheWay,
    /// If the push fails after this, the commit can still arrive.
    pub sent: Option<LtxHeader>,
}

/// [`push_sqlite_file_with_store_opts`] for the first backup of `replicate`.
pub(crate) fn push_first_backup(
    client: Arc<dyn BlockingObjectStore>,
    prefix: &str,
    local_path: &Path,
    encryption_key: Option<EncryptionKey>,
    first: &mut FirstCommit,
) -> Result<PushReport, VfsError> {
    let opts = PushOptions { encryption_key, integrity_check: PushIntegrityCheck::Full, ..Default::default() };
    push_sqlite_file_with_store_chunk_pages_opts(client, prefix, local_path, opts, push_chunk_pages(), (None, None), first)
}

#[cfg_attr(not(test), allow(dead_code))]
pub(crate) fn push_sqlite_file_with_store_chunk_pages(
    client: Arc<dyn BlockingObjectStore>,
    prefix: &str,
    local_path: &Path,
    force: bool,
    encryption_key: Option<EncryptionKey>,
    chunk_pages: u32,
) -> Result<PushReport, VfsError> {
    push_sqlite_file_with_store_chunk_pages_opts(
        client,
        prefix,
        local_path,
        PushOptions {
            force,
            encryption_key,
            integrity_check: PushIntegrityCheck::Full,
            hotlist: None,
        },
        chunk_pages,
        (None, None),
        &mut Default::default(),
    )
}

pub(crate) fn push_sqlite_file_with_store_chunk_pages_opts(
    client: Arc<dyn BlockingObjectStore>,
    prefix: &str,
    local_path: &Path,
    opts: PushOptions,
    chunk_pages: u32,
    (fork_parent_prefix, fork_txid): (Option<String>, Option<u64>),
    first: &mut FirstCommit,
) -> Result<PushReport, VfsError> {
    let force = opts.force;
    let encryption_key = opts.encryption_key;
    let hotlist_enabled = opts.hotlist.unwrap_or_else(hotlist_enabled_from_env);
    let prefix_slash = crate::ops::canonical_prefix_slash(prefix, false)?;
    if !local_path.exists() {
        return Err(VfsError::S3(S3Error::Config(format!(
            "local sqlite file not found: {}",
            local_path.display()
        ))));
    }
    // Checkpoint any WAL frames into the main DB file and verify integrity. Commits that land
    // after this are read from the WAL by the snapshot below. This connection closes last, so that
    // SQLite tidies up the `-wal` and `-shm` files of a database nobody else has open.
    let _conn = {
        let conn = open_existing_local_sqlite(local_path)?;
        let _ = conn.busy_timeout(Duration::from_millis(250));
        // Avoid thrashing SQLite's default 2 MB page cache when checking multi-GB databases.
        let _ = conn.execute_batch("PRAGMA cache_size = -65536; PRAGMA temp_store = MEMORY;");
        let _ = conn.query_row("SELECT count(*) FROM sqlite_schema", [], |_| Ok(()));
        // Now it has both files open. The check below can take minutes, and whatever lies there after that may be somebody else's.
        let files = SideFiles::of(local_path);
        // The app can be in this process, too. If it still has a `-shm` that somebody has deleted or replaced since, a checkpoint would write old pages over newer ones, and
        // the backup would be a mix of both. Without WAL mode, there is no `-shm`. And Windows doesn't let anybody delete a file that is open, so nobody asks there.
        let is_wal = conn.query_row("PRAGMA journal_mode;", [], |r| r.get::<_, String>(0)).is_ok_and(|mode| mode.eq_ignore_ascii_case("wal"));
        if is_wal && (cfg!(unix) && !files.are_both_there() || has_another_shm(local_path) == Some(true)) {
            return Err(VfsError::S3(S3Error::Config(exchanged_line(local_path, ", so it was not uploaded"))));
        }
        let (busy, log_frames, ckpt_frames): (i64, i64, i64) = conn.query_row(
            "PRAGMA wal_checkpoint(TRUNCATE);",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )?;
        if busy != 0 && !force {
            return Err(VfsError::S3(S3Error::Config(format!(
                "refusing to push live SQLite database while WAL checkpoint is busy (busy={busy}, log={log_frames}, checkpointed={ckpt_frames}); stop active writers or pass --force"
            ))));
        }
        // Until here, whoever has written into the database used the same WAL as we.
        let stamp = crate::wal_replicator::settled_file_stamp(local_path).filter(|_| !files.were_exchanged(local_path));
        #[cfg(test)]
        DURING_THE_CHECK.take().into_iter().for_each(|act| act());
        let check_pragma = match opts.integrity_check {
            PushIntegrityCheck::Full => "PRAGMA integrity_check;",
            PushIntegrityCheck::Quick => "PRAGMA quick_check;",
        };
        let t_check = Instant::now();
        let file_mb = std::fs::metadata(local_path)
            .map(|m| m.len() as f64 / (1024.0 * 1024.0))
            .unwrap_or(0.0);
        if file_mb >= 64.0 {
            info!(
                prefix = %prefix,
                check = check_pragma,
                size_mb = format_args!("{file_mb:.1}"),
                "litebucket push: running pre-upload SQLite check"
            );
        }
        let check: String = conn.query_row(check_pragma, [], |r| r.get(0))?;
        if check != "ok" {
            return Err(VfsError::S3(S3Error::Config(format!(
                "refusing to push corrupt sqlite file ({check})"
            ))));
        }
        if file_mb >= 64.0 {
            info!(
                prefix = %prefix,
                check = check_pragma,
                elapsed_s = format_args!("{:.1}", t_check.elapsed().as_secs_f64()),
                "litebucket push: SQLite check passed"
            );
        }
        TidiesUp { conn: Some(conn), db_path: local_path.to_path_buf(), is_wal, files, stamp }
    };

    // One consistent state of the database for the whole upload, whatever the app does meanwhile.
    // The caller remembers the file's time, not we.
    let chunk_pages = chunk_pages.max(4);
    let snapshot = crate::local_snapshot::LocalSnapshot::open(local_path, |_| None, chunk_pages)?;
    let page_size = snapshot.page_size;
    let file_len = snapshot.file_len;
    let commit_pages = snapshot.commit_pages;

    // `--force` commits on top of what is there and removes that last, so that a push which fails
    // or dies leaves the old database or the new one.
    let replaced = force
        .then(|| ReplacedDb::read(&client, &prefix_slash, encryption_key.clone()))
        .transpose()?;
    let txid = replaced.as_ref().map_or(1, |old| old.head_txid.saturating_add(1));
    let encryption_key = replaced.as_ref().map_or(encryption_key, |old| old.data_key.clone());

    let now_ms = Utc::now().timestamp_millis();

    // Small DBs (<= 16 MB / 4,096 pages): upload directly as a single `ltx/0000...0001.ltx`.
    // Large DBs (> 16 MB, e.g. 16 GB!): stream one 16 MB chunk at a time into immutable
    // `snapshots/c{idx:08x}-0000...0001.ltx` chunks + 1-RTT `.lbp` boot_pack + atomic
    // `LTX_FLAG_CHUNK_COMMIT` txid=1 + `manifest.json` so peak RAM stays bounded and never hits
    // S3's 5 GB PUT cap! A forced push always goes that way: only a manifest replaces a database that
    // may have another page size or key.
    let (uploaded_len, boot_pack_key) = if commit_pages <= chunk_pages && !force {
        let entries = snapshot.take_pages(1, commit_pages)?;
        snapshot.finish()?;
        let ltx_bytes = encode_ltx_entries_with_key(
            LTX_FLAG_INCREMENTAL,
            page_size as u32,
            commit_pages,
            1,
            1,
            now_ms,
            &entries,
            encryption_key.as_ref(),
        )?;
        let len = ltx_bytes.len();
        let header = LtxHeader::decode(&ltx_bytes)?;
        let key = format!("{prefix_slash}ltx/{:016x}.ltx", 1u64);
        let empty_manifest = nothing_there(client.as_ref(), &prefix_slash)?;
        if encryption_key.is_some() && empty_manifest.is_none() {
            put_empty_manifest(client.as_ref(), &prefix_slash, page_size as u32, chunk_pages, None)?;
        }
        first.sent = Some(header);
        match client.put_if_none_match_again(&key, ltx_bytes, None, &mut first.on_the_way) {
            Ok(_) => {}
            Err(S3Error::PreconditionFailed(_)) => return Err(VfsError::Fenced),
            Err(e) => return Err(push_failed(client.as_ref(), &key, e)),
        }
        // A large push finds out when it replaces the manifest.
        match first_commit_counts(client.as_ref(), &prefix_slash, header.tag()) {
            Ok(true) => {}
            Ok(false) => return Err(VfsError::Fenced),
            Err(e) => {
                return Err(VfsError::S3(S3Error::Config(format!(
                    "the rows may be in '{prefix}', but the look after the commit failed ({e}). Before you push again, look at \
                     what is there: `litebucket pull --prefix {prefix} -o <a new file>`"
                ))));
            }
        }
        (len, None)
    } else {
        // Check prefix isn't already populated unless `--force` (including compacted DBs whose
        // `ltx/0000...0001.ltx` was already GC'd!).
        let mut empty_manifest = if force { None } else { nothing_there(client.as_ref(), &prefix_slash)? };
        let total_chunks = commit_pages.div_ceil(chunk_pages);
        let mut chunks = Vec::with_capacity(total_chunks as usize);
        let mut total_uploaded = 0usize;
        let t_upload = Instant::now();
        let completed_chunks = AtomicUsize::new(0);
        let completed_bytes = AtomicUsize::new(0);
        let progress_step = ((total_chunks as usize) / 10).clamp(1, 32);

        type PushChunkOutput = (
            SnapshotChunk,
            usize,
            Vec<u32>,
            Vec<(u32, Vec<u8>)>,
            Vec<(u32, Vec<u8>)>,
        );

        let upload_push_chunk = |cidx: u32| -> Result<PushChunkOutput, VfsError> {
            let start_pg = cidx * chunk_pages + 1;
            let end_pg = ((cidx + 1) * chunk_pages).min(commit_pages);
            let count = (end_pg - start_pg + 1) as usize;
            let entries = snapshot.take_pages(start_pg, end_pg)?;
            let mut structural = Vec::new();
            let mut priority_bp: Vec<(u32, Vec<u8>)> = Vec::new();
            let mut struct_bp: Vec<(u32, Vec<u8>)> = Vec::new();
            let mut chunk_checksum = 0u64;
            for (pg, page) in &entries {
                chunk_checksum ^= page_checksum(*pg, page);
                if hotlist_enabled {
                    let is_struct = is_sqlite_btree_structural_page(*pg, page, commit_pages);
                    let is_root = *pg == 1 || snapshot.schema_root_pages.contains(pg);
                    if is_struct || is_root {
                        structural.push(*pg);
                    }
                    if is_root && priority_bp.len() < BOOT_PACK_MAX_PAGES {
                        priority_bp.push((*pg, page.clone()));
                    } else if is_struct && struct_bp.len() < BOOT_PACK_MAX_PAGES {
                        struct_bp.push((*pg, page.clone()));
                    }
                }
            }
            let snap_bytes = encode_ltx_entries_with_key(
                LTX_FLAG_SNAPSHOT,
                page_size as u32,
                commit_pages,
                1,
                txid,
                now_ms,
                &entries,
                encryption_key.as_ref(),
            )?;
            let snap_hdr = LtxHeader::decode(&snap_bytes)?;
            let uniq = &uuid::Uuid::new_v4().simple().to_string()[..12];
            let snap_key = format!("{prefix_slash}snapshots/c{cidx:08x}-{txid:016x}-{uniq}.ltx");
            let sz = snap_bytes.len();
            client.put_if_none_match(&snap_key, snap_bytes).map_err(|e| match e {
                S3Error::PreconditionFailed(_) => VfsError::Fenced,
                other => VfsError::S3(other),
            })?;
            let done = completed_chunks.fetch_add(1, Ordering::Relaxed) + 1;
            let bytes_done = completed_bytes.fetch_add(sz, Ordering::Relaxed) + sz;
            if total_chunks >= 4 && (done.is_multiple_of(progress_step) || done == total_chunks as usize) {
                let elapsed = t_upload.elapsed().as_secs_f64().max(0.001);
                let mb_done = bytes_done as f64 / (1024.0 * 1024.0);
                let total_mb = file_len as f64 / (1024.0 * 1024.0);
                info!(
                    prefix = %prefix,
                    chunks = format_args!("{done}/{total_chunks}"),
                    uploaded_mb = format_args!("{mb_done:.1}/{total_mb:.1}"),
                    mib_per_s = format_args!("{:.1}", mb_done / elapsed),
                    "litebucket push: chunk upload progress"
                );
            }
            Ok((
                SnapshotChunk {
                    chunk_idx: cidx,
                    key: snap_key,
                    txid,
                    page_count: count as u32,
                    data_offset: snap_hdr.data_start_offset(),
                    encrypted: snap_hdr.is_encrypted(),
                    checksum: Some(chunk_checksum),
                },
                sz,
                structural,
                priority_bp,
                struct_bp,
            ))
        };

        let mut push_structural_pages: Vec<u32> = Vec::new();
        let mut priority_bp_map: BTreeMap<u32, Vec<u8>> = BTreeMap::new();
        let mut struct_bp_map: BTreeMap<u32, Vec<u8>> = BTreeMap::new();
        let mut record_bp = |pri: Vec<(u32, Vec<u8>)>, st: Vec<(u32, Vec<u8>)>| {
            for (pg, bytes) in pri {
                if priority_bp_map.len() < BOOT_PACK_MAX_PAGES || pg == 1 {
                    priority_bp_map.insert(pg, bytes);
                }
            }
            for (pg, bytes) in st {
                if struct_bp_map.len() < BOOT_PACK_MAX_PAGES {
                    struct_bp_map.insert(pg, bytes);
                }
            }
        };
        if client.supports_parallel_io() && total_chunks > 1 {
            let workers = (total_chunks as usize).min(4);
            let next_c = AtomicUsize::new(0);
            type ChunkUploadSlot = Mutex<Option<Result<PushChunkOutput, VfsError>>>;
            let mut results: Vec<ChunkUploadSlot> =
                (0..total_chunks).map(|_| Mutex::new(None)).collect();
            let first_failed = OnceLock::new();
            std::thread::scope(|scope| {
                for _ in 0..workers {
                    let first_failed = &first_failed;
                    let next_c = &next_c;
                    let results = &results;
                    let upload_push_chunk = &upload_push_chunk;
                    // Without all its chunks a push is useless: after an error no new upload starts.
                    beside(scope, move || while first_failed.get().is_none() {
                        let c = next_c.fetch_add(1, Ordering::Relaxed) as u32;
                        if c >= total_chunks {
                            break;
                        }
                        let res = upload_push_chunk(c);
                        if res.is_err() {
                            let _ = first_failed.set(c as usize);
                        }
                        *results[c as usize].lock() = Some(res);
                    });
                }
            });
            if let Some(&c) = first_failed.get() {
                results.swap(0, c); // the error to report, and before all that never started
            }
            for slot in results {
                let (ch, sz, st, pri_bp, st_bp) = slot.into_inner().expect("push worker result")?;
                chunks.push(ch);
                total_uploaded += sz;
                push_structural_pages.extend(st);
                record_bp(pri_bp, st_bp);
            }
        } else {
            for cidx in 0..total_chunks {
                let (ch, sz, st, pri_bp, st_bp) = upload_push_chunk(cidx)?;
                chunks.push(ch);
                total_uploaded += sz;
                push_structural_pages.extend(st);
                record_bp(pri_bp, st_bp);
            }
        }
        snapshot.finish()?;
        let snapshot_key = chunks.first().map(|c| c.key.clone()).unwrap_or_default();
        let hot_page_ranges = if hotlist_enabled {
            encode_hot_page_ranges(
                &push_structural_pages,
                &[],
                commit_pages,
                DEFAULT_HOTLIST_MAX_PAGES,
            )
        } else {
            Vec::new()
        };
        let boot_pack_key = if hotlist_enabled {
            if let Some((bp_key, bp_pages, bp_bytes)) = build_and_upload_boot_pack(
                client.as_ref(),
                &prefix_slash,
                txid,
                page_size as u32,
                commit_pages,
                priority_bp_map,
                struct_bp_map,
                encryption_key.as_ref(),
                force,
            ) {
                total_uploaded += bp_bytes;
                info!(
                    prefix = %prefix,
                    boot_pack_key = %bp_key,
                    pages = bp_pages,
                    compressed_bytes = bp_bytes,
                    "litebucket push: uploaded 1-RTT boot_pack"
                );
                Some(bp_key)
            } else {
                None
            }
        } else {
            None
        };
        let db_checksum = if chunks.iter().all(|c| c.checksum.is_some()) {
            Some(chunks.iter().fold(0u64, |acc, c| acc ^ c.checksum.unwrap_or(0)))
        } else {
            None
        };
        let manifest = SnapshotManifest {
            snapshot_txid: txid,
            snapshot_key,
            page_size: page_size as u32,
            commit_pages,
            updated_at_ms: now_ms,
            chunk_pages,
            chunks,
            inline_chunk_b64: None,
            hot_page_ranges,
            db_checksum,
            boot_pack_key: boot_pack_key.clone(),
            parent_prefixes: Vec::new(),
            expires_at_ms: None,
            wrapped_dek: None,
            fork_parent_prefix,
            fork_txid,
            last_ltx: None,
            life: new_life(),
        };
        let manifest_json = serde_json::to_vec(&manifest).unwrap();
        let ltx_bytes = encode_chunk_commit_ltx(
            page_size as u32,
            commit_pages,
            txid,
            now_ms,
            &manifest_json,
        );
        total_uploaded += ltx_bytes.len();
        let ltx_key = format!("{prefix_slash}ltx/{txid:016x}.ltx");
        if let Some(old) = replaced {
            old.replace_with(&client, &prefix_slash, &ltx_key, ltx_bytes, manifest)?;
        } else {
            // Only now: the upload may have taken minutes, and until then the name stays free.
            if encryption_key.is_some() && empty_manifest.is_none() {
                empty_manifest =
                    Some(put_empty_manifest(client.as_ref(), &prefix_slash, page_size as u32, chunk_pages, None)?);
            }
            match client.put_if_none_match(&ltx_key, ltx_bytes) {
                Ok(_) => {}
                Err(S3Error::PreconditionFailed(_)) => return Err(VfsError::Fenced),
                Err(e) => return Err(push_failed(client.as_ref(), &ltx_key, e)),
            }
            let manifest_key = format!("{prefix_slash}manifest.json");
            let put = match empty_manifest {
                Some(etag) => client.put_if_match(&manifest_key, manifest_json, &etag),
                None => client.put_if_none_match(&manifest_key, manifest_json),
            };
            match put {
                Ok(_) => {}
                Err(S3Error::PreconditionFailed(_)) => return Err(VfsError::Fenced),
                Err(e) => return Err(VfsError::S3(e)),
            }
        }
        (total_uploaded, boot_pack_key)
    };

    Ok(PushReport {
        prefix: prefix.to_string(),
        source_path: local_path.display().to_string(),
        page_size: page_size as u32,
        commit_pages,
        bytes_uploaded: uploaded_len,
        txid,
        boot_pack_key,
    })
}

/// The bucket hasn't taken the first commit of a push. Some say 409 if it's there already, for example R2 with a lock on the bucket. Others say that
/// if another request is under way. Only a look tells which. If it's ours after all, that's all right: the text says that it can be.
pub(super) fn push_failed(s3: &dyn BlockingObjectStore, key: &str, e: S3Error) -> VfsError {
    match e {
        S3Error::Status { status: 409, .. } if s3.get_range(key, 0, 0).is_ok() => VfsError::Fenced,
        e => VfsError::S3(e),
    }
}

/// Ask this after an upload to `ltx/…01.ltx` that S3 has taken: is it the first commit of its database? `tag` is its [`LtxHeader::tag`].
/// Others can have created the database while it was on its way, and a cleanup of theirs frees the number again. But first they
/// publish a snapshot.
///
/// `false`: nobody can tell, because a snapshot is past it, and only names its own last commit. So the file has to stay: restore
/// points can need it. And a DELETE has no condition, so one that arrives late could hit the next database with this name.
pub(crate) fn first_commit_counts(s3: &dyn BlockingObjectStore, ps: &str, tag: u64) -> Result<bool, VfsError> {
    match s3.get_object(&format!("{ps}manifest.json")) {
        Ok(obj) => Ok(serde_json::from_slice::<SnapshotManifest>(&obj.body)
            .is_ok_and(|m| m.snapshot_txid == 0 || (m.snapshot_txid == 1 && m.last_ltx == Some(tag)))),
        Err(S3Error::NotFound(_)) => Ok(true),
        Err(e) => Err(VfsError::S3(e)),
    }
}

/// Refuses if there is a database, also one whose first commits were cleaned up. Returns the ETag of a manifest
/// from [`put_empty_manifest`] that has no commit yet: its `push` has failed, and this one goes on from there.
pub(crate) fn nothing_there(s3: &dyn BlockingObjectStore, ps: &str) -> Result<Option<String>, VfsError> {
    let empty_manifest = match s3.get_object(&format!("{ps}manifest.json")) {
        Ok(obj) => match serde_json::from_slice::<SnapshotManifest>(&obj.body) {
            Ok(m) if m.snapshot_txid == 0 && m.wrapped_dek.is_none() => Some(obj.etag),
            _ => return Err(VfsError::Fenced),
        },
        Err(S3Error::NotFound(_)) => None,
        Err(e) => return Err(VfsError::S3(e)),
    };
    if !list_own_files(s3, &format!("{ps}ltx/"))?.is_empty() {
        return Err(VfsError::Fenced);
    }
    Ok(empty_manifest)
}

/// What `push` encrypts, it encrypts with the main key. So it takes the place where an app with envelope encryption
/// saves the key of a new database, before it uploads its commit: whoever comes second finds out while nothing is
/// lost. In the other order, that app could save its key after our look, and nobody could read the pushed commit.
/// Apps take the same two steps in the same order, see [`settle_first_key`]. Returns the ETag.
/// `clone` copies the pages as they are, so it brings their key.
pub(crate) fn put_empty_manifest(
    s3: &dyn BlockingObjectStore,
    ps: &str,
    page_size: u32,
    chunk_pages: u32,
    wrapped_dek: Option<WrappedDek>,
) -> Result<String, VfsError> {
    let empty = manifest_without_commits(page_size, chunk_pages, wrapped_dek);
    match s3.put_if_none_match(&format!("{ps}manifest.json"), serde_json::to_vec(&empty).unwrap()) {
        Ok(etag) => Ok(etag),
        Err(S3Error::PreconditionFailed(_)) => Err(VfsError::Fenced),
        Err(e) => Err(VfsError::S3(e)),
    }
}

pub(super) fn manifest_without_commits(page_size: u32, chunk_pages: u32, wrapped_dek: Option<WrappedDek>) -> SnapshotManifest {
    SnapshotManifest {
        snapshot_txid: 0,
        snapshot_key: String::new(),
        page_size,
        commit_pages: 0,
        updated_at_ms: Utc::now().timestamp_millis(),
        chunk_pages,
        chunks: Vec::new(),
        inline_chunk_b64: None,
        hot_page_ranges: Vec::new(),
        db_checksum: None,
        boot_pack_key: None,
        parent_prefixes: Vec::new(),
        expires_at_ms: None,
        wrapped_dek,
        fork_parent_prefix: None,
        fork_txid: None,
        last_ltx: None,
        // Only `branch`, `clone` and `push` set one, together with their data: they can put a database in the place
        // of another.
        life: None,
    }
}

/// The database a `push --force` replaces.
pub(super) struct ReplacedDb {
    pub(super) head_txid: u64,
    pub(super) key: Option<EncryptionKey>,
    /// `key`, or the data key it unwraps. The new version keeps an envelope: the old manifest has to
    /// open it too, until that is replaced.
    pub(super) data_key: Option<EncryptionKey>,
    /// Chunks newer than the head: pushes that failed before their version was published. And what `promote` has put
    /// here, which seems newer, see [`parse_txid_from_key`].
    pub(super) unpublished: Vec<String>,
}

impl ReplacedDb {
    pub(super) fn read(
        s3: &Arc<dyn BlockingObjectStore>,
        ps: &str,
        key: Option<EncryptionKey>,
    ) -> Result<Self, VfsError> {
        let mut head_txid = 0;
        let mut data_key = key.clone();
        match s3.get_object(&format!("{ps}manifest.json")) {
            Ok(obj) => {
                // Behind a manifest that this key does not open, the new version would not open
                // either until the manifest is replaced.
                let cannot_open = |why: String| {
                    push_refused(ps, &format!(
                        "this encryption key does not open the database that is there, or its manifest.json is damaged ({why}). To replace it all the same, delete it first with `litebucket shred`"
                    ))
                };
                let m: SnapshotManifest =
                    serde_json::from_slice(&obj.body).map_err(|e| cannot_open(e.to_string()))?;
                validate_snapshot_manifest(&m, ps, key.is_some())
                    .map_err(|e| cannot_open(e.to_string()))?;
                if let Some(dek) = &m.wrapped_dek {
                    let kek = key.as_ref().ok_or_else(|| cannot_open("it is encrypted".into()))?;
                    data_key = Some(kek.unwrap_dek(dek, ps).map_err(cannot_open)?);
                }
                head_txid = m.snapshot_txid;
            }
            Err(S3Error::NotFound(_)) => {}
            Err(e) => return Err(VfsError::S3(e)),
        }
        for o in list_own_files(s3.as_ref(), &format!("{ps}ltx/"))? {
            head_txid = head_txid.max(parse_txid_from_key(&o.key).unwrap_or(0));
        }
        let mut unpublished = list_own_files(s3.as_ref(), &format!("{ps}snapshots/"))?;
        unpublished.retain(|o| parse_txid_from_key(&o.key).is_some_and(|t| t > head_txid));
        let unpublished = unpublished.into_iter().map(|o| o.key).collect();
        Ok(Self { head_txid, key, data_key, unpublished })
    }

    /// Publishes the uploaded version as `head_txid + 1`, then removes the old one.
    pub(super) fn replace_with(
        self,
        s3: &Arc<dyn BlockingObjectStore>,
        ps: &str,
        ltx_key: &str,
        ltx_bytes: Vec<u8>,
        mut manifest: SnapshotManifest,
    ) -> Result<(), VfsError> {
        let txid = manifest.snapshot_txid;
        let overtaken = || {
            push_refused(ps, "another process wrote to this database during the push. Stop it, or push again")
        };
        // The upload may have taken minutes.
        if Self::read(s3, ps, self.key)?.head_txid != self.head_txid {
            return Err(overtaken());
        }
        // This is the commit: only one writer can create the frame of a txid.
        match put_commit_ltx_resolving_ambiguity(s3.as_ref(), ps, ltx_key, ltx_bytes) {
            Ok(_) => {}
            Err(S3Error::PreconditionFailed(_)) => return Err(overtaken()),
            Err(e) => return Err(VfsError::S3(e)),
        }
        let not_removed = |e: VfsError| {
            VfsError::S3(S3Error::Config(format!(
                "'{}' now has the pushed database, but the old one could not be removed ({e}). Push again to remove it",
                ps.trim_end_matches('/')
            )))
        };
        let manifest_key = format!("{ps}manifest.json");
        let mut attempt = 0;
        loop {
            let put = match s3.get_object(&manifest_key) {
                Err(S3Error::NotFound(_)) => {
                    s3.put_if_none_match(&manifest_key, serde_json::to_vec(&manifest).unwrap())
                }
                Ok(cur) => {
                    let live = serde_json::from_slice::<SnapshotManifest>(&cur.body)
                        .map_err(|e| not_removed(VfsError::S3(S3Error::Config(e.to_string()))))?;
                    if live.snapshot_txid == txid {
                        break; // ours, or compacted from ours
                    }
                    if live.snapshot_txid > txid {
                        // Others wrote, compacted and cleaned up since we looked. If their snapshot
                        // was there before our frame, it hides the frame.
                        let _ = s3.delete_object(ltx_key);
                        return Err(VfsError::S3(S3Error::Config(format!(
                            "another process wrote to '{}' during the push, which may have had no effect. Stop it and push again",
                            ps.trim_end_matches('/')
                        ))));
                    }
                    manifest.wrapped_dek = live.wrapped_dek;
                    s3.put_if_match(&manifest_key, serde_json::to_vec(&manifest).unwrap(), &cur.etag)
                }
                Err(e) => Err(e),
            };
            attempt += 1;
            match put {
                Ok(_) => break,
                Err(e) if attempt < 6 && (e.is_retryable() || matches!(e, S3Error::PreconditionFailed(_))) => {
                    std::thread::sleep(Duration::from_millis(25 << attempt));
                }
                Err(e) => return Err(not_removed(VfsError::S3(e))),
            }
        }
        // A writer that still holds the lease notices sooner than by its next commit.
        crate::ops::fence_write_lock_epoch(s3, ps);
        invalidate_prefetched_prefix(ps);
        // The usual cleanup, with nothing to retain. It keeps what live branches need.
        gc_and_rollup_ltx_history_with_config(
            s3,
            &format!("{ps}ltx/"),
            &format!("{ps}snapshots/"),
            &manifest,
            Some(&[]),
            self.head_txid,
            0,
            None,
            true,
            false,
            RollupConfig { another_database: true, ..rollup_settings() },
        )
        .and_then(|_| {
            let mut old = self.unpublished;
            if !old.is_empty() {
                // A branch may need what `promote` has put here. The cleanup has just removed the markers of dead ones.
                for marker in overlay::publish::pins(s3.as_ref(), ps)? {
                    let branch: BranchPinRecord = serde_json::from_slice(&s3.get_object(&marker.key)?.body)
                        .map_err(|e| VfsError::S3(S3Error::Config(format!("{}: {e}", marker.key))))?;
                    old.retain(|key| !branch.pinned_keys.contains(key));
                }
                for held in crate::ops::held_from_elsewhere(s3, ps)?.into_values() {
                    old.retain(|key| !held.contains(key));
                }
            }
            delete_keys_batch(s3.as_ref(), &old, true)
        })
        .map_err(not_removed)?;
        Ok(())
    }
}

pub(super) fn push_refused(ps: &str, why: &str) -> VfsError {
    let prefix = ps.trim_end_matches('/');
    VfsError::S3(S3Error::Config(format!("'{prefix}' was not changed: {why}")))
}

/// Materialize an S3/R2 `s3ltx` database (either live head or a historical `pin_txid` PITR
/// snapshot!) into a standard local `.sqlite3` file and verify `PRAGMA integrity_check == ok`.
/// Streams pages directly to disk in 256 KB coalesced Range GETs (O(1) RAM even for a 9 GB DB!).
pub fn pull_sqlite_file(
    s3_cfg: S3Config,
    prefix: &str,
    out_path: &Path,
    pin_txid: Option<u64>,
) -> Result<PullReport, VfsError> {
    let client = Arc::new(BlockingS3Client::new(s3_cfg)?);
    let key = EncryptionKey::from_env().map_err(|e| VfsError::Ltx(LtxError::Crypto(e)))?;
    pull_sqlite_file_with_store_opts(client, prefix, out_path, pin_txid, key)
}

pub fn pull_sqlite_file_with_store(
    store: Arc<dyn BlockingObjectStore>,
    prefix: &str,
    out_path: &Path,
    pin_txid: Option<u64>,
) -> Result<PullReport, VfsError> {
    pull_sqlite_file_with_store_opts(store, prefix, out_path, pin_txid, None)
}

pub(super) struct PullSpan {
    pub(super) key: Arc<str>,
    pub(super) fetch_start: u64,
    pub(super) fetch_end: u64,
    /// `(pgno, loc)` sorted by `loc.start` ascending.
    pub(super) pages: Vec<(u32, PageLocation)>,
}

impl PullSpan {
    pub(super) fn fetch(&self, s3: &dyn BlockingObjectStore) -> Result<bytes::Bytes, S3Error> {
        let file = self.pages.first().and_then(|(_, loc)| loc.file);
        read_file(s3, &self.key, self.fetch_start, self.fetch_end, file)
    }
}

/// Group a set of target pages by backing S3 object key and coalesce nearby ranges into
/// contiguous bulk Range GET spans (up to 32 MB per span, coalescing gaps <= 64 KB).
/// Returns `(spans, missing_zero_pages)`.
pub(super) fn plan_parallel_pull_spans(
    page_index: &PageIndex,
    targets: impl IntoIterator<Item = u32>,
) -> (Vec<PullSpan>, Vec<u32>) {
    const MAX_COALESCE_GAP_BYTES: u64 = 64 * 1024;
    const MAX_SPAN_BYTES: u64 = 32 * 1024 * 1024;

    let mut by_key: BTreeMap<Arc<str>, Vec<(u32, PageLocation)>> = BTreeMap::new();
    let mut missing_pages: Vec<u32> = Vec::new();
    for pgno in targets {
        if let Some(loc) = page_index.get(pgno) {
            by_key.entry(Arc::clone(&loc.key)).or_default().push((pgno, loc));
        } else {
            missing_pages.push(pgno);
        }
    }

    let mut spans = Vec::new();
    for (key, mut entries) in by_key {
        entries.sort_by_key(|(_, loc)| loc.start);
        let mut iter = entries.into_iter();
        let Some((first_pg, first_loc)) = iter.next() else {
            continue;
        };
        let mut cur_start = first_loc.start;
        let mut cur_end = first_loc.end;
        let mut cur_pages = vec![(first_pg, first_loc)];

        for (pgno, loc) in iter {
            let next_end = cur_end.max(loc.end);
            let gap = loc.start.saturating_sub(cur_end.saturating_add(1));
            let merged_len = next_end.saturating_sub(cur_start).saturating_add(1);
            if gap <= MAX_COALESCE_GAP_BYTES && merged_len <= MAX_SPAN_BYTES {
                cur_end = next_end;
                cur_pages.push((pgno, loc));
            } else {
                spans.push(PullSpan {
                    key: Arc::clone(&key),
                    fetch_start: cur_start,
                    fetch_end: cur_end,
                    pages: cur_pages,
                });
                cur_start = loc.start;
                cur_end = loc.end;
                cur_pages = vec![(pgno, loc)];
            }
        }
        spans.push(PullSpan {
            key,
            fetch_start: cur_start,
            fetch_end: cur_end,
            pages: cur_pages,
        });
    }
    (spans, missing_pages)
}

#[cfg(unix)]
pub(super) fn write_file_at(file: &std::fs::File, offset: u64, data: &[u8]) -> std::io::Result<()> {
    use std::os::unix::fs::FileExt;
    file.write_all_at(data, offset)
}

#[cfg(not(unix))]
pub(super) fn write_file_at(
    file: &Mutex<std::fs::File>,
    offset: u64,
    data: &[u8],
) -> std::io::Result<()> {
    use std::io::{Seek, SeekFrom, Write};
    let mut f = file.lock();
    f.seek(SeekFrom::Start(offset))?;
    f.write_all(data)
}

/// Gets the journals of the file that is about to be replaced out of the way. SQLite would take a `-wal`
/// or `-journal` that is still there for one of the new file, and write its pages into it.
///
/// The old file gets what they hold, as it would if somebody opened it. If it is gone or unreadable, they
/// are renamed and kept: they may hold commits that are nowhere else.
pub(super) fn settle_replaced_file(path: &Path) -> Result<(), VfsError> {
    let beside = |suffix: &str| {
        let mut name = path.as_os_str().to_os_string();
        name.push(suffix);
        PathBuf::from(name)
    };
    let left_over = || ["-wal", "-journal"].iter().any(|s| beside(s).try_exists().unwrap_or(true));
    if !left_over() {
        return Ok(());
    }
    let keep_aside = || {
        let now = Utc::now().format("%Y%m%dT%H%M%S%3fZ");
        for suffix in ["-wal", "-journal", "-shm"] {
            let from = beside(suffix);
            if from.try_exists().unwrap_or(true) {
                std::fs::rename(&from, beside(&format!("{suffix}.orphaned-{now}")))
                    .map_err(|e| VfsError::S3(S3Error::Config(e.to_string())))?;
            }
        }
        warn!(path = %path.display(), "kept the journal files of a database that is gone, as *.orphaned-{now}");
        Ok(())
    };
    if !path.try_exists().unwrap_or(true) {
        return keep_aside();
    }
    let settled = open_existing_local_sqlite(path).and_then(|conn| {
        conn.busy_timeout(Duration::from_secs(5))?;
        // Reading rolls a journal back. Leaving WAL mode needs the file to ourselves.
        conn.query_row("SELECT count(*) FROM sqlite_schema", [], |_| Ok(()))?;
        conn.query_row("PRAGMA journal_mode = DELETE", [], |r| r.get::<_, String>(0))
    });
    match settled {
        Ok(_) if !left_over() => Ok(()),
        Err(e)
            if matches!(
                e.sqlite_error_code(),
                Some(rusqlite::ErrorCode::NotADatabase | rusqlite::ErrorCode::DatabaseCorrupt)
            ) =>
        {
            keep_aside()
        }
        _ => Err(VfsError::S3(S3Error::Config(format!(
            "'{}' is in use, so it was not replaced. Stop what has it open, or pull to another path",
            path.display()
        )))),
    }
}

/// A damaged copy is put in place as well. `integrity_check` in the report says so.
pub fn pull_sqlite_file_with_store_opts(
    store: Arc<dyn BlockingObjectStore>,
    prefix: &str,
    out_path: &Path,
    pin_txid: Option<u64>,
    encryption_key: Option<EncryptionKey>,
) -> Result<PullReport, VfsError> {
    pull_file(store, prefix, out_path, pin_txid, encryption_key, false, false)
}

/// The newest state, prepared so that a replicator goes on from there without a full upload.
pub fn pull_sqlite_file_for_replication(
    store: Arc<dyn BlockingObjectStore>,
    prefix: &str,
    out_path: &Path,
    encryption_key: Option<EncryptionKey>,
) -> Result<PullReport, VfsError> {
    pull_file(store, prefix, out_path, None, encryption_key, false, true)
}

/// Brings back a missing database at the start, when nobody is there to read a report. A damaged copy
/// is an error, and never gets the name of the database, as the app may be waiting for it. It is kept as
/// `<out_path>.damaged`. With `for_replication`, a replicator goes on from there without a full upload.
pub fn restore_sqlite_file(
    store: Arc<dyn BlockingObjectStore>,
    prefix: &str,
    out_path: &Path,
    encryption_key: Option<EncryptionKey>,
    for_replication: bool,
) -> Result<PullReport, VfsError> {
    pull_file(store, prefix, out_path, None, encryption_key, true, for_replication)
}

pub(super) fn pull_file(
    store: Arc<dyn BlockingObjectStore>,
    prefix: &str,
    out_path: &Path,
    pin_txid: Option<u64>,
    encryption_key: Option<EncryptionKey>,
    refuse_damaged: bool,
    for_replication: bool,
) -> Result<PullReport, VfsError> {
    // Renaming the copy to a link would replace the link, and the next release would link to the old file again.
    let (given_path, out_path) = (out_path, &crate::real_path(out_path));
    let mut opts = S3VfsOptions::new(prefix);
    opts.pin_txid = pin_txid;
    opts.behind_a_gap = pin_txid.is_some();
    opts.create_bucket = false;
    opts.readahead_pages = 64;
    opts.warmup_mode = WarmupMode::Off;
    opts.disk_cache_bytes = 0;
    opts.encryption_key = encryption_key;
    let source_ps = crate::ops::canonical_prefix_slash(prefix, true)?;
    let source = crate::ops::read_manifest(store.as_ref(), &source_ps)?;
    let db = S3SqliteDb::open_with_store(store, opts)?;

    // Remote prefix is genuinely empty (`txid == 0 && commit_pages == 0`): return cleanly without
    // creating or renaming a bogus 0-byte `.sqlite3` file on disk.
    {
        let g = db.state.inner.lock();
        if g.current_txid == 0 && g.commit_pages == 0 {
            return Ok(PullReport {
                prefix: prefix.to_string(),
                output_path: given_path.display().to_string(),
                txid: 0,
                page_size: g.page_size as u32,
                commit_pages: 0,
                bytes_written: 0,
                integrity_check: "empty".to_string(),
                db_checksum: None,
            });
        }
    }

    if let Some(parent) = out_path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)
            .map_err(|e| VfsError::S3(S3Error::Config(e.to_string())))?;
    }
    // Goes when this returns, unless it has got its name by then.
    let copy = crate::wip_copy::WipCopy::beside(out_path).map_err(|e| VfsError::S3(S3Error::Config(e.to_string())))?;
    let tmp_path = copy.path().to_path_buf();

    // Snapshot page locations & metadata under the lock, then drop the lock completely so
    // parallel S3 chunk downloads, AES-GCM decryption, and positional disk writes run lock-free.
    let (
        txid,
        page_size,
        commit_pages,
        expected_manifest_cs,
        s3,
        enc_key,
        allow_plaintext_read,
        spans,
        missing_pages,
    ) = {
        let g = db.state.inner.lock();
        let cp = g.commit_pages;
        let ps = g.page_size;
        let tx = g.current_txid;
        let expected_manifest_cs = g.last_manifest_db_checksum;
        let s3 = Arc::clone(&g.s3);
        let enc_key = g.encryption_key.clone();
        let allow_plaintext_read = g.allow_plaintext_read;
        let (spans, missing_pages) = plan_parallel_pull_spans(&g.page_index, 1..=cp);
        (
            tx,
            ps,
            cp,
            expected_manifest_cs,
            s3,
            enc_key,
            allow_plaintext_read,
            spans,
            missing_pages,
        )
    };

    let bytes_written = (commit_pages as u64).saturating_mul(page_size as u64);
    let out_file = {
        let mut oo = std::fs::OpenOptions::new();
        oo.create_new(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            oo.mode(0o600).custom_flags(libc::O_NOFOLLOW);
        }
        oo.open(&tmp_path)
            .map_err(|e| VfsError::S3(S3Error::Config(e.to_string())))?
    };
    // Before we need room for our own.
    crate::wip_copy::sweep_beside(out_path, &out_file);
    // Pre-size output file so any missing/sparse zero pages are already zero-filled on disk.
    out_file
        .set_len(bytes_written)
        .map_err(|e| VfsError::S3(S3Error::Config(e.to_string())))?;

    let mut acc_checksum = 0u64;
    if !missing_pages.is_empty() {
        let zero_page = vec![0u8; page_size];
        for pgno in &missing_pages {
            acc_checksum ^= page_checksum(*pgno, &zero_page);
        }
    }

    #[cfg(not(unix))]
    let out_file = Mutex::new(out_file);

    let process_span = |span: &PullSpan| -> Result<u64, VfsError> {
        let raw_bytes = span.fetch(s3.as_ref())?;
        let mut span_cs = 0u64;
        // Coalesce contiguous page writes into ~1 MB positional write buffers so a 16 MB chunk
        // completes in ~16 pwrite syscalls instead of 4,096.
        const WRITE_BUF_LIMIT: usize = 1024 * 1024;
        let mut run_start_pgno: Option<u32> = None;
        let mut run_buf: Vec<u8> = Vec::with_capacity(WRITE_BUF_LIMIT.min(span.pages.len() * page_size));

        let flush_run = |start_pg: &mut Option<u32>, buf: &mut Vec<u8>| -> Result<(), VfsError> {
            if let Some(pg) = start_pg.take()
                && !buf.is_empty()
            {
                let offset = (pg as u64 - 1).saturating_mul(page_size as u64);
                write_file_at(&out_file, offset, buf)
                    .map_err(|e| VfsError::S3(S3Error::Config(e.to_string())))?;
                buf.clear();
            }
            Ok(())
        };

        for (pgno, loc) in &span.pages {
            let off = loc.start.saturating_sub(span.fetch_start) as usize;
            let slot_len = loc.end.saturating_sub(loc.start).saturating_add(1) as usize;
            let end_off = off.saturating_add(slot_len);
            let raw_slice = if end_off <= raw_bytes.len() {
                &raw_bytes[off..end_off]
            } else if off < raw_bytes.len() {
                &raw_bytes[off..]
            } else {
                &[]
            };
            let plain = decode_stored_page(
                raw_slice,
                page_size,
                loc,
                *pgno,
                enc_key.as_ref(),
                allow_plaintext_read,
            )?;
            span_cs ^= page_checksum(*pgno, &plain);

            let contiguous = match run_start_pgno {
                Some(start_pg) => {
                    let expected_pg = start_pg.saturating_add((run_buf.len() / page_size) as u32);
                    *pgno == expected_pg && run_buf.len() + page_size <= WRITE_BUF_LIMIT
                }
                None => false,
            };
            if !contiguous {
                flush_run(&mut run_start_pgno, &mut run_buf)?;
                run_start_pgno = Some(*pgno);
            }
            run_buf.extend_from_slice(&plain);
        }
        flush_run(&mut run_start_pgno, &mut run_buf)?;
        Ok(span_cs)
    };

    if s3.supports_parallel_io() && spans.len() > 1 {
        let workers = spans.len().min(8);
        let next_idx = AtomicUsize::new(0);
        let first_err: Mutex<Option<VfsError>> = Mutex::new(None);
        let worker_checksums: Vec<Mutex<u64>> = (0..workers).map(|_| Mutex::new(0u64)).collect();

        std::thread::scope(|scope| {
            for (wid, cs_slot) in worker_checksums.iter().enumerate() {
                let next_idx = &next_idx;
                let first_err = &first_err;
                let spans = &spans;
                let process_span = &process_span;
                let _ = wid;
                beside(scope, move || {
                    let mut local_cs = 0u64;
                    loop {
                        if first_err.lock().is_some() {
                            break;
                        }
                        let i = next_idx.fetch_add(1, Ordering::Relaxed);
                        if i >= spans.len() {
                            break;
                        }
                        match process_span(&spans[i]) {
                            Ok(cs) => local_cs ^= cs,
                            Err(e) => {
                                let mut g = first_err.lock();
                                if g.is_none() {
                                    *g = Some(e);
                                }
                                break;
                            }
                        }
                    }
                    *cs_slot.lock() = local_cs;
                });
            }
        });
        if let Some(err) = first_err.into_inner() {
            return Err(err);
        }
        for slot in worker_checksums {
            acc_checksum ^= slot.into_inner();
        }
    } else {
        for span in &spans {
            acc_checksum ^= process_span(span)?;
        }
    }

    #[cfg(unix)]
    out_file
        .sync_data()
        .map_err(|e| VfsError::S3(S3Error::Config(e.to_string())))?;
    #[cfg(not(unix))]
    out_file
        .into_inner()
        .sync_data()
        .map_err(|e| VfsError::S3(S3Error::Config(e.to_string())))?;

    if pin_txid.is_none()
        && let Some((snap_txid, expected_cs)) = expected_manifest_cs
        && snap_txid == txid
        && acc_checksum != expected_cs
        && acc_checksum ^ db.state.inner.lock().cut_off_checksum()? != expected_cs
    {
        return Err(VfsError::Ltx(LtxError::PayloadChecksum {
            expected: expected_cs,
            actual: acc_checksum,
        }));
    }
    let pulled_checksum = acc_checksum;

    crate::ops::ensure_same_life(s3.as_ref(), &source_ps, source.as_ref())?;

    // All of this before the copy gets its name. From then on, the app may open it and write.
    let found = open_own_sqlite(&tmp_path)
        .and_then(|c| c.query_row("PRAGMA integrity_check;", [], |r| r.get::<_, String>(0)))
        .unwrap_or_else(|e| e.to_string());
    // Somebody can delete it meanwhile. That says nothing about the backup, and what SQLite and the system say then helps nobody.
    let unless_deleted = |e: VfsError| match tmp_path.exists() {
        true => e,
        false => VfsError::S3(S3Error::Config(format!(
            "{} was not restored, because its unfinished copy {} was deleted meanwhile. Try again",
            out_path.display(),
            tmp_path.display()
        ))),
    };
    if !tmp_path.exists() {
        return Err(unless_deleted(VfsError::S3(S3Error::Config(found))));
    }
    let found = with_the_way_back(&s3, prefix, txid, found);
    if refuse_damaged && found != "ok" {
        let (path, before) = (out_path.display(), txid.saturating_sub(1));
        // It may be the only copy left. Always the same name, as we may be started again and again.
        let kept = match std::fs::rename(&tmp_path, format!("{path}.damaged")) {
            Ok(()) => format!("The damaged copy is {path}.damaged"),
            Err(e) => format!("The damaged copy could not be kept: {e}"),
        };
        return Err(VfsError::S3(S3Error::Config(format!(
            "the newest state of the backup '{prefix}' is damaged, so {path} was not restored. Try the \
             one before it: litebucket pull --prefix {prefix} --txid {before} -o {path} (if that one is \
             damaged too, take a smaller number; if it can't be restored any more, this backup has no \
             sound state left, and `sqlite3 <damaged copy> .recover` may still save rows). Then look at its newest rows: versions up to v0.8.0 \
             could also mix rows of different moments, and no check finds that. {kept}. Found: {}",
            found.lines().take(2).collect::<Vec<_>>().join(" ")
        ))));
    }

    if for_replication && found == "ok" {
        crate::wal_replicator::prepare_unnamed_db(&tmp_path, out_path, prefix, txid, commit_pages)
            .map_err(unless_deleted)?;
    }

    settle_replaced_file(out_path)?;
    std::fs::rename(&tmp_path, out_path)
        .map_err(|e| unless_deleted(VfsError::S3(S3Error::Config(e.to_string()))))?;

    Ok(PullReport {
        prefix: prefix.to_string(),
        output_path: given_path.display().to_string(),
        txid,
        page_size: page_size as u32,
        commit_pages,
        bytes_written,
        integrity_check: found,
        db_checksum: Some(pulled_checksum),
    })
}

/// Result of a zero-disk streaming deep verification (`litebucket verify --deep` / `--sample-pages`).
#[derive(Debug, Clone, Serialize)]
pub struct DeepVerifyReport {
    pub ok: bool,
    pub prefix: String,
    pub mode: String, // "deep_full" or "deep_sampled"
    pub txid: u64,
    pub verified_ltx_max_txid: u64,
    pub page_size: u32,
    pub commit_pages: u32,
    pub pages_verified: u32,
    pub bytes_verified: u64,
    pub db_checksum: Option<String>,
    pub manifest_checksum_matched: Option<bool>,
    pub sqlite_header_ok: bool,
    /// What SQLite's `PRAGMA integrity_check` says. Checksums only prove that the bucket still holds what
    /// was uploaded. If a damaged database was uploaded, they match. A sample can't answer this.
    pub integrity_check: String,
    pub elapsed_ms: u64,
}

/// Zero-disk streaming verification of a LiteBucket prefix directly against S3/R2:
/// - Verifies manifest + every chunk & LTX CRC-64 chain (`verify_ltx_chain()`).
/// - Streams and decrypts either every page (`sample_pages == None` / `Some(0)`) or evenly spaced
///   sampled pages (`Some(n)`, always including page 1 and the last page) with zero local disk I/O.
/// - Verifies SQLite Page 1 header magic (`SQLite format 3\0`) and rolling `db_checksum` against
///   `manifest.json` on full scans.
/// - Runs `PRAGMA integrity_check` on full scans, with up to 256 MB of cache, so that a database up to
///   that size is downloaded once.
pub fn verify_prefix_streaming_with_store(
    store: Arc<dyn BlockingObjectStore>,
    prefix: &str,
    sample_pages: Option<u32>,
    encryption_key: Option<EncryptionKey>,
) -> Result<DeepVerifyReport, VfsError> {
    let started = Instant::now();
    let mut opts = S3VfsOptions::new(prefix);
    opts.encryption_key = encryption_key;
    opts.create_bucket = false;
    opts.warmup_mode = WarmupMode::Off;
    opts.disk_cache_bytes = 0;
    opts.readahead_pages = 64;
    opts.shared_ram_cache = Some(SharedRamCache::new(256 << 20));
    let db = S3SqliteDb::open_with_store(store, opts)?;

    let verified_ltx_max_txid = db.verify_ltx_chain()?;

    let mut g = db.state.inner.lock();
    let txid = g.current_txid;
    let commit_pages = g.commit_pages;
    let page_size = g.page_size as u32;
    let expected_manifest_cs = g.last_manifest_db_checksum;

    if txid == 0 || commit_pages == 0 {
        return Ok(DeepVerifyReport {
            ok: false,
            prefix: prefix.trim_matches('/').to_string(),
            mode: "deep_full".to_string(),
            txid,
            verified_ltx_max_txid,
            page_size,
            commit_pages,
            pages_verified: 0,
            bytes_verified: 0,
            db_checksum: None,
            manifest_checksum_matched: None,
            sqlite_header_ok: false,
            integrity_check: "empty prefix (no database found)".to_string(),
            elapsed_ms: started.elapsed().as_millis() as u64,
        });
    }

    let sample_n = sample_pages.unwrap_or(0);
    let is_sampled = sample_n > 0 && sample_n < commit_pages;
    let mut targets: Vec<u32> = if !is_sampled {
        (1..=commit_pages).collect()
    } else {
        let mut set = std::collections::BTreeSet::new();
        set.insert(1);
        set.insert(commit_pages);
        let step = (commit_pages as f64 / sample_n as f64).max(1.0);
        for i in 0..sample_n {
            let pg = ((i as f64 * step).floor() as u32 + 1).clamp(1, commit_pages);
            set.insert(pg);
        }
        set.into_iter().collect()
    };
    targets.sort_unstable();

    let mut bytes_verified = 0u64;
    let mut acc_checksum = 0u64;
    let mut sqlite_header_ok = false;

    for &pgno in &targets {
        let page = g.read_page(pgno)?;
        if page.len() != page_size as usize {
            return Err(VfsError::Ltx(LtxError::BadPageSize {
                pgno,
                len: page.len(),
                page_size,
            }));
        }
        if pgno == 1 {
            sqlite_header_ok = page.len() >= 16 && &page[0..16] == b"SQLite format 3\0";
        }
        acc_checksum ^= page_checksum(pgno, &page);
        bytes_verified += page.len() as u64;
    }

    let manifest_checksum_matched = if !is_sampled {
        if let Some((snap_txid, expected_cs)) = expected_manifest_cs
            && snap_txid == txid
        {
            if acc_checksum != expected_cs
                && acc_checksum ^ g.cut_off_checksum()? != expected_cs
            {
                return Err(VfsError::Ltx(LtxError::PayloadChecksum {
                    expected: expected_cs,
                    actual: acc_checksum,
                }));
            }
            Some(true)
        } else {
            None
        }
    } else {
        None
    };
    drop(g);

    let integrity_check = if is_sampled {
        format!("not checked: only {} of {commit_pages} pages were read", targets.len())
    } else {
        let verdict = match db.conn().query_row("PRAGMA integrity_check;", [], |r| r.get(0)) {
            Ok(verdict) => verdict,
            Err(e)
                if matches!(
                    e.sqlite_error_code(),
                    Some(rusqlite::ErrorCode::DatabaseCorrupt | rusqlite::ErrorCode::NotADatabase)
                ) =>
            {
                e.to_string()
            }
            Err(e) => return Err(e.into()),
        };
        // Another process may have cleaned up what we were reading. Then this handle has moved on.
        let now = db.current_txid();
        if now != txid {
            return Err(overtaken_in_the_bucket(format!("'{prefix}' moved from txid {txid} to {now} while it was verified; run it again")));
        }
        let s3 = Arc::clone(&db.state.inner.lock().s3);
        with_the_way_back(&s3, prefix, txid, verdict)
    };

    Ok(DeepVerifyReport {
        ok: sqlite_header_ok && (is_sampled || integrity_check == "ok"),
        prefix: prefix.trim_matches('/').to_string(),
        mode: if is_sampled { "deep_sampled" } else { "deep_full" }.to_string(),
        txid,
        verified_ltx_max_txid: verified_ltx_max_txid.max(txid),
        page_size,
        commit_pages,
        pages_verified: targets.len() as u32,
        bytes_verified,
        db_checksum: if !is_sampled {
            Some(format!("{acc_checksum:016x}"))
        } else {
            None
        },
        manifest_checksum_matched,
        sqlite_header_ok,
        integrity_check,
        elapsed_ms: started.elapsed().as_millis() as u64,
    })
}

