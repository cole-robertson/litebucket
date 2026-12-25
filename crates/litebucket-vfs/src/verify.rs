//! `litebucket verify`: download everything that a prefix keeps once, and check all of it on the way.
//!
//! Every object is read front to back in ranges of [`PIECE_BYTES`] by up to [`WORKERS`] threads, so
//! memory stays around 70 MB whatever the size of the database, a chunk or a commit. The database's
//! lock is held only to copy the page index, never during a download.

use super::*;

/// A 16 MB chunk, encrypted or not, takes four of these.
const PIECE_BYTES: u64 = (4 << 20) + (64 << 10);
const WORKERS: usize = 16;
/// How often to start over when a writer compacts, and removes objects that we still had to read.
const MAX_RESTARTS: usize = 3;

/// What an object's header must say.
#[derive(Clone, Copy)]
enum HeaderTxid {
    /// A snapshot: `max_txid` is the one the manifest gives.
    Snapshot(u64),
    /// One commit.
    Commit(u64),
    /// Old commits merged into one file, named after the last.
    Rollup(u64),
}

struct ObjectToCheck {
    key: String,
    txid: HeaderTxid,
}

/// Everything a prefix keeps, and the newest txid that its unbroken chain of commits reaches.
struct Chain {
    objects: Vec<ObjectToCheck>,
    max_txid: u64,
}

/// List the chunks and frames of a prefix. Fails on a bad manifest or a gap in the chain.
fn list_chain(
    s3: &dyn BlockingObjectStore,
    prefix_slash: &str,
    require_encrypted: bool,
) -> Result<Chain, VfsError> {
    // A writer that compacts right after we read the manifest removes commits that it said were
    // there. Look again before calling that a gap.
    list_chain_once(s3, prefix_slash, require_encrypted)
        .or_else(|_| list_chain_once(s3, prefix_slash, require_encrypted))
}

fn list_chain_once(
    s3: &dyn BlockingObjectStore,
    prefix_slash: &str,
    require_encrypted: bool,
) -> Result<Chain, VfsError> {
    let mut snap_txid = 0u64;
    let mut objects = Vec::new();
    match s3.get_object(&format!("{prefix_slash}manifest.json")) {
        Ok(obj) => {
            let manifest: SnapshotManifest = serde_json::from_slice(&obj.body).map_err(|e| {
                VfsError::S3(S3Error::Config(format!("invalid snapshot manifest: {e}")))
            })?;
            validate_snapshot_manifest(&manifest, prefix_slash, require_encrypted)?;
            if manifest.chunks.is_empty() && !manifest.snapshot_key.is_empty() {
                objects.push(ObjectToCheck {
                    key: manifest.snapshot_key,
                    txid: HeaderTxid::Snapshot(manifest.snapshot_txid),
                });
            }
            objects.extend(manifest.chunks.iter().map(chunk_to_check));
            snap_txid = manifest.snapshot_txid;
        }
        Err(S3Error::NotFound(_)) => {}
        Err(e) => return Err(VfsError::S3(e)),
    }

    let mut frames = s3.list_prefix(&format!("{prefix_slash}ltx/"))?;
    frames.sort_by(|a, b| a.key.cmp(&b.key));
    let mut max_txid = snap_txid;
    let mut saw_snap_watermark = snap_txid == 0;
    for obj in frames {
        let Some(txid) = parse_txid_from_key(&obj.key) else {
            continue;
        };
        if txid > snap_txid || snap_txid == 0 {
            if txid != max_txid + 1 {
                return Err(VfsError::S3(S3Error::Config(format!(
                    "gap in LTX chain: expected txid {}, found {txid}",
                    max_txid + 1
                ))));
            }
            max_txid = txid;
        }
        // Frames up to the snapshot are superseded by it, and GC may have left gaps between them.
        // They are still what PITR restores from, so their contents are checked as well.
        saw_snap_watermark |= txid == snap_txid;
        let rollup = txid <= snap_txid && ltx_level_from_key(&obj.key) != LtxLevel::L0;
        objects.push(ObjectToCheck {
            key: obj.key,
            txid: if rollup { HeaderTxid::Rollup(txid) } else { HeaderTxid::Commit(txid) },
        });
    }
    if !saw_snap_watermark {
        return Err(VfsError::S3(S3Error::Config(format!(
            "snapshot watermark LTX txid {snap_txid} was erroneously deleted by GC"
        ))));
    }
    Ok(Chain { objects, max_txid })
}

fn chunk_to_check(c: &SnapshotChunk) -> ObjectToCheck {
    ObjectToCheck { key: c.key.clone(), txid: HeaderTxid::Snapshot(c.txid) }
}

/// Reads an object from front to back, a range at a time.
struct Pieces<'a> {
    s3: &'a dyn BlockingObjectStore,
    key: &'a str,
    /// Where the object ends, once its header has said so.
    end: Option<u64>,
    pos: u64,
    piece: bytes::Bytes,
}

impl Pieces<'_> {
    fn take(&mut self, n: usize) -> Result<bytes::Bytes, VfsError> {
        if self.piece.len() < n {
            // Drops what is left of the last piece, less than one page, and asks for it again.
            let end = self.pos.saturating_add(PIECE_BYTES.max(n as u64));
            let end = self.end.map_or(end, |known| end.min(known));
            self.piece = bytes::Bytes::new(); // Never hold two pieces at a time.
            self.piece = self.s3.get_range(self.key, self.pos, end - 1)?;
            if self.piece.len() < n {
                return Err(VfsError::Ltx(LtxError::TooShort {
                    expected: self.pos as usize + n,
                    actual: self.pos as usize + self.piece.len(),
                }));
            }
        }
        self.pos += n as u64;
        Ok(self.piece.split_to(n))
    }
}

/// The version that is open: where each of its pages is, and how to read it.
struct LivePages<'a> {
    index: PageIndex,
    page_size: usize,
    commit_pages: u32,
    encryption_key: Option<EncryptionKey>,
    allow_plaintext_read: bool,
    /// Pages that opening the database already took from the copy inside `manifest.json`.
    cached: HashMap<u32, Vec<u8>>,
    /// Check only these. `None`: all.
    sample: Option<BTreeSet<u32>>,
    copy_to: Option<&'a LocalCopy>,
}

#[cfg(unix)]
type LocalCopy = std::fs::File;
#[cfg(not(unix))]
type LocalCopy = Mutex<std::fs::File>;

#[derive(Default)]
struct Seen {
    pages: u32,
    /// XOR of `page_checksum` over the pages.
    checksum: u64,
    sqlite_header_ok: bool,
}

impl LivePages<'_> {
    fn wants(&self, pgno: u32) -> bool {
        (1..=self.commit_pages).contains(&pgno)
            && self.sample.as_ref().is_none_or(|s| s.contains(&pgno))
    }

    /// Check one stored page, unless a later commit replaced it.
    fn check(&self, key: &str, start: u64, pgno: u32, raw: &[u8], seen: &mut Seen) -> Result<(), VfsError> {
        if !self.wants(pgno) {
            return Ok(());
        }
        let Some(loc) = self.index.get(pgno).filter(|l| l.key.as_ref() == key && l.start == start) else {
            return Ok(());
        };
        let page = decode_stored_page(
            raw,
            self.page_size,
            &loc,
            pgno,
            self.encryption_key.as_ref(),
            self.allow_plaintext_read,
        )?;
        if page.len() != self.page_size {
            return Err(VfsError::Ltx(LtxError::BadPageSize {
                pgno,
                len: page.len(),
                page_size: self.page_size as u32,
            }));
        }
        if self.cached.get(&pgno).is_some_and(|cached| *cached != page) {
            return Err(VfsError::S3(S3Error::Config(format!(
                "page {pgno} in {key} differs from the copy that opening the database uses"
            ))));
        }
        self.accept(pgno, &page, seen)
    }

    fn accept(&self, pgno: u32, page: &[u8], seen: &mut Seen) -> Result<(), VfsError> {
        if let Some(copy) = self.copy_to {
            write_file_at(copy, (pgno as u64 - 1) * self.page_size as u64, page)
                .map_err(|e| VfsError::S3(S3Error::Config(e.to_string())))?;
        }
        seen.pages += 1;
        seen.checksum ^= page_checksum(pgno, page);
        seen.sqlite_header_ok |= pgno == 1 && page.starts_with(b"SQLite format 3\0");
        Ok(())
    }

    /// Account for pages that no object holds: they read as zeros. Then every page must be there.
    fn finish(&self, seen: &mut Seen) -> Result<(), VfsError> {
        let zeros = vec![0u8; self.page_size];
        let mut wanted = 0u32;
        for pgno in (1..=self.commit_pages).filter(|&p| self.wants(p)) {
            wanted += 1;
            if self.index.get(pgno).is_none() {
                self.accept(pgno, &zeros, seen)?;
            }
        }
        if seen.pages != wanted {
            return Err(VfsError::S3(S3Error::Config(format!(
                "{} of {wanted} pages are not stored where the page index says",
                wanted.abs_diff(seen.pages)
            ))));
        }
        Ok(())
    }
}

/// Download one object and check its header, its checksum, and the live pages it holds.
fn check_object(
    s3: &dyn BlockingObjectStore,
    object: &ObjectToCheck,
    live: Option<&LivePages>,
    seen: &mut Seen,
) -> Result<(), VfsError> {
    let mut pieces = Pieces { s3, key: &object.key, end: None, pos: 0, piece: bytes::Bytes::new() };
    let hdr = LtxHeader::decode(&pieces.take(LTX_HEADER_SIZE)?)?;
    let mut crc = payload_digest();
    if hdr.is_chunk_commit() {
        pieces.end = Some(LTX_HEADER_SIZE as u64 + hdr.page_count as u64);
        crc.update(&pieces.take(hdr.page_count as usize)?);
    } else {
        let slot_len = hdr.stored_page_size();
        pieces.end = Some(hdr.data_start_offset() + hdr.page_count as u64 * slot_len as u64);
        let pgnos = {
            // Part of the first piece: let go of it here, or that piece stays in memory as well.
            let index = pieces.take(hdr.index_byte_len())?;
            crc.update(&index);
            decode_index(&hdr, &index)?
        };
        for (slot, pgno) in pgnos.into_iter().enumerate() {
            let raw = pieces.take(slot_len)?;
            crc.update(&raw);
            if let Some(live) = live {
                live.check(&object.key, hdr.page_byte_range(slot).0, pgno, &raw, seen)?;
            }
        }
    }
    let actual = crc.finalize();
    if actual != hdr.payload_crc64 {
        return Err(VfsError::Ltx(LtxError::PayloadChecksum { expected: hdr.payload_crc64, actual }));
    }
    let as_expected = match object.txid {
        HeaderTxid::Snapshot(txid) => hdr.max_txid == txid,
        HeaderTxid::Commit(txid) => hdr.min_txid == txid && hdr.max_txid == txid,
        HeaderTxid::Rollup(txid) => hdr.max_txid == txid && (1..=txid).contains(&hdr.min_txid),
    };
    if !as_expected {
        return Err(VfsError::S3(S3Error::Config(format!(
            "mismatched LTX header txid for key {}: header {}..{}",
            object.key, hdr.min_txid, hdr.max_txid
        ))));
    }
    Ok(())
}

/// Check `objects` on up to [`WORKERS`] threads. Returns the key along with the first error.
fn check_objects(
    s3: &dyn BlockingObjectStore,
    objects: &[ObjectToCheck],
    live: Option<&LivePages>,
) -> Result<Seen, (String, VfsError)> {
    let next = AtomicUsize::new(0);
    let failed: Mutex<Option<(String, VfsError)>> = Mutex::new(None);
    let work = || {
        let mut seen = Seen::default();
        loop {
            if failed.lock().is_some() {
                return seen;
            }
            let Some(object) = objects.get(next.fetch_add(1, Ordering::Relaxed)) else {
                return seen;
            };
            if let Err(e) = check_object(s3, object, live, &mut seen) {
                failed.lock().get_or_insert((object.key.clone(), e));
            }
        }
    };
    let workers = if s3.supports_parallel_io() { objects.len().min(WORKERS) } else { 1 };
    let seen = if workers <= 1 {
        work()
    } else {
        std::thread::scope(|scope| {
            let threads: Vec<_> = (0..workers).map(|_| scope.spawn(work)).collect();
            threads.into_iter().fold(Seen::default(), |all, t| {
                let one = t.join().expect("verify thread panicked");
                Seen {
                    pages: all.pages + one.pages,
                    checksum: all.checksum ^ one.checksum,
                    sqlite_header_ok: all.sqlite_header_ok | one.sqlite_header_ok,
                }
            })
        })
    };
    match failed.into_inner() {
        Some(e) => Err(e),
        None => Ok(seen),
    }
}

/// Whether the prefix still refers to `key`. If not, a 404 means that a writer has compacted since
/// we listed the prefix, not that something is lost.
fn still_kept(s3: &dyn BlockingObjectStore, prefix_slash: &str, key: &str) -> Result<bool, VfsError> {
    Ok(list_chain(s3, prefix_slash, false)?.objects.iter().any(|o| o.key == key))
}

impl S3SqliteDb {
    /// Verify the S3 snapshot (if compacted) and every remaining LTX file in S3 for this prefix
    /// pass full header + payload CRC64 checksums with zero missing gaps up to `max_txid`.
    pub fn verify_ltx_chain(&self) -> Result<u64, VfsError> {
        let (s3, prefix_slash, require_encrypted) = {
            let g = self.state.inner.lock();
            (Arc::clone(&g.s3), g.prefix_slash(), g.require_encrypted())
        };
        let mut restarts = 0;
        loop {
            let chain = list_chain(s3.as_ref(), &prefix_slash, require_encrypted)?;
            match check_objects(s3.as_ref(), &chain.objects, None) {
                Ok(_) => return Ok(chain.max_txid),
                Err((key, VfsError::S3(S3Error::NotFound(_))))
                    if restarts < MAX_RESTARTS && !still_kept(s3.as_ref(), &prefix_slash, &key)? =>
                {
                    restarts += 1;
                }
                Err((_, e)) => return Err(e),
            }
        }
    }

    /// [`Self::verify_ltx_chain`], and check every page of the open version in the same pass.
    fn verify_chain_and_pages(
        &self,
        sample_pages: Option<u32>,
        copy_to: Option<&LocalCopy>,
    ) -> Result<DeepVerifyReport, VfsError> {
        let started = Instant::now();
        let mut restarts = 0;
        loop {
            let (s3, prefix, prefix_slash, require_encrypted, txid, expected_checksum, live) = {
                let mut g = self.state.inner.lock();
                let commit_pages = g.commit_pages;
                let mut cached = HashMap::new();
                for pgno in 1..=commit_pages {
                    if g.cache.contains(pgno)
                        && let Some(page) = g.cache.get_vec(pgno)
                    {
                        cached.insert(pgno, page);
                    }
                }
                let live = LivePages {
                    index: g.page_index.clone(),
                    page_size: g.page_size,
                    commit_pages,
                    encryption_key: g.encryption_key.clone(),
                    allow_plaintext_read: g.allow_plaintext_read,
                    cached,
                    sample: sample_of(sample_pages, commit_pages),
                    copy_to,
                };
                (
                    Arc::clone(&g.s3),
                    g.prefix.trim_matches('/').to_string(),
                    g.prefix_slash(),
                    g.require_encrypted(),
                    g.current_txid,
                    g.last_manifest_db_checksum,
                    live,
                )
            };
            let mut chain = list_chain(s3.as_ref(), &prefix_slash, require_encrypted)?;
            // A large transaction commits chunks of its own, which only its frame refers to.
            let listed: HashSet<&str> = chain.objects.iter().map(|o| o.key.as_str()).collect();
            let more: Vec<ObjectToCheck> = live
                .index
                .chunks()
                .iter()
                .filter(|c| !listed.contains(c.key.as_str()))
                .map(chunk_to_check)
                .collect();
            chain.objects.extend(more);

            let mut seen = match check_objects(s3.as_ref(), &chain.objects, Some(&live)) {
                Ok(seen) => seen,
                Err((key, VfsError::S3(S3Error::NotFound(_))))
                    if restarts < MAX_RESTARTS && !still_kept(s3.as_ref(), &prefix_slash, &key)? =>
                {
                    restarts += 1;
                    self.state.inner.lock().load_initial_index()?;
                    continue;
                }
                Err((_, e)) => return Err(e),
            };
            live.finish(&mut seen)?;

            let sampled = live.sample.is_some();
            let has_data = txid > 0 && live.commit_pages > 0;
            let expected =
                expected_checksum.filter(|&(snap, _)| snap == txid && has_data && !sampled);
            if let Some((_, expected)) = expected
                && seen.checksum != expected
            {
                return Err(VfsError::Ltx(LtxError::PayloadChecksum {
                    expected,
                    actual: seen.checksum,
                }));
            }
            return Ok(DeepVerifyReport {
                ok: seen.sqlite_header_ok && has_data,
                prefix,
                mode: if sampled { "deep_sampled" } else { "deep_full" }.to_string(),
                txid,
                verified_ltx_max_txid: chain.max_txid.max(txid),
                page_size: live.page_size as u32,
                commit_pages: live.commit_pages,
                pages_verified: seen.pages,
                bytes_verified: seen.pages as u64 * live.page_size as u64,
                db_checksum: (has_data && !sampled).then(|| format!("{:016x}", seen.checksum)),
                manifest_checksum_matched: expected.map(|_| true),
                sqlite_header_ok: seen.sqlite_header_ok,
                elapsed_ms: started.elapsed().as_millis() as u64,
            });
        }
    }
}

/// `n` evenly spaced pages, always including the first and the last. `None`: check all pages.
fn sample_of(n: Option<u32>, commit_pages: u32) -> Option<BTreeSet<u32>> {
    let n = n.filter(|&n| n > 0 && n < commit_pages)?;
    let step = (commit_pages as f64 / n as f64).max(1.0);
    let mut pages: BTreeSet<u32> =
        (0..n).map(|i| ((i as f64 * step).floor() as u32 + 1).clamp(1, commit_pages)).collect();
    pages.extend([1, commit_pages]);
    Some(pages)
}

fn open_for_verify(
    store: Arc<dyn BlockingObjectStore>,
    prefix: &str,
    encryption_key: Option<EncryptionKey>,
) -> Result<S3SqliteDb, VfsError> {
    let mut opts = S3VfsOptions::new(prefix);
    opts.encryption_key = encryption_key;
    opts.warmup_mode = WarmupMode::Off;
    opts.disk_cache_bytes = 0;
    S3SqliteDb::open_with_store(store, opts)
}

/// Zero-disk streaming verification of a LiteBucket prefix directly against S3/R2, in one download:
/// - Verifies the manifest + every chunk & LTX CRC-64 chain, as `verify_ltx_chain()` does.
/// - Decrypts either every page (`sample_pages == None` / `Some(0)`) or evenly spaced sampled pages
///   (`Some(n)`, always including page 1 and the last page) with zero local disk I/O. Sampling saves
///   CPU time only: the chain check needs every object anyway.
/// - Verifies SQLite Page 1 header magic (`SQLite format 3\0`) and rolling `db_checksum` against
///   `manifest.json` on full scans.
pub fn verify_prefix_streaming_with_store(
    store: Arc<dyn BlockingObjectStore>,
    prefix: &str,
    sample_pages: Option<u32>,
    encryption_key: Option<EncryptionKey>,
) -> Result<DeepVerifyReport, VfsError> {
    open_for_verify(store, prefix, encryption_key)?.verify_chain_and_pages(sample_pages, None)
}

/// [`verify_prefix_streaming_with_store`] on every page, which also writes the database to the new
/// file `copy_path` and returns what `PRAGMA integrity_check` says about it (`empty` if there is no
/// database, and then no file either).
pub fn verify_prefix_with_local_copy(
    store: Arc<dyn BlockingObjectStore>,
    prefix: &str,
    copy_path: &Path,
    encryption_key: Option<EncryptionKey>,
) -> Result<(DeepVerifyReport, String), VfsError> {
    let disk = |e: std::io::Error| VfsError::S3(S3Error::Config(e.to_string()));
    let db = open_for_verify(store, prefix, encryption_key)?;
    if db.commit_pages_count() == 0 {
        return Ok((db.verify_chain_and_pages(None, None)?, "empty".into()));
    }
    let mut options = std::fs::File::options();
    options.create_new(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600).custom_flags(libc::O_NOFOLLOW);
    }
    let file = options.open(copy_path).map_err(disk)?;
    #[cfg(not(unix))]
    let file = Mutex::new(file);
    let report = db.verify_chain_and_pages(None, Some(&file))?;
    #[cfg(not(unix))]
    let file = file.into_inner();
    // A restart may have ended on a smaller version than it began with.
    file.set_len(report.commit_pages as u64 * report.page_size as u64).map_err(disk)?;
    drop(file);
    let conn = open_local_sqlite(copy_path)?;
    let verdict = conn.query_row("PRAGMA integrity_check;", [], |r| r.get(0))?;
    Ok((report, verdict))
}
