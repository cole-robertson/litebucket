//! One SQLite online backup per local generation, shared across worktrees.
//! Fixed slots avoid a per-page heap index. WAL frames are included by SQLite.
use super::*;

pub(in crate::vfs) struct Image {
    file: File,
    generation: String,
    key: Option<EncryptionKey>,
}

impl Image {
    fn stride(&self) -> u64 {
        (4096
            + 8
            + if self.key.is_some() {
                AES_GCM_OVERHEAD
            } else {
                0
            }) as u64
    }
    fn aad(&self, pg: u32) -> Vec<u8> {
        format!("lbi1:{}:{pg}", self.generation).into_bytes()
    }
    pub(super) fn read(&mut self, pg: u32) -> Result<Vec<u8>, VfsError> {
        let stride = self.stride();
        let mut buf = vec![0; stride as usize];
        self.file
            .seek(SeekFrom::Start((pg - 1) as u64 * stride))
            .map_err(invalid)?;
        self.file.read_exact(&mut buf).map_err(invalid)?;
        let sum = u64::from_le_bytes(buf[..8].try_into().unwrap());
        let page = match &self.key {
            Some(k) => k.decrypt_aead(&self.aad(pg), &buf[8..]).map_err(invalid)?,
            None => buf[8..].to_vec(),
        };
        if page.len() != 4096 || page_checksum(pg, &page) != sum {
            return Err(invalid("local base page checksum mismatch"));
        }
        Ok(page)
    }
    fn write(&mut self, pg: u32, page: &[u8]) -> Result<u64, VfsError> {
        let sum = page_checksum(pg, page);
        let mut slot = Vec::with_capacity(self.stride() as usize);
        slot.extend_from_slice(&sum.to_le_bytes());
        match &self.key {
            Some(k) => slot.extend(k.encrypt_aead(&self.aad(pg), page).map_err(invalid)?),
            None => slot.extend_from_slice(page),
        }
        self.file
            .seek(SeekFrom::Start((pg - 1) as u64 * self.stride()))
            .and_then(|_| self.file.write_all(&slot))
            .map_err(invalid)?;
        Ok(sum)
    }
    fn footer(&mut self) -> Result<(u32, u64), VfsError> {
        let len = self.file.metadata().map_err(invalid)?.len();
        if len <= 40 || !(len - 40).is_multiple_of(self.stride()) {
            return Err(invalid("invalid local base length"));
        }
        let count = u32::try_from((len - 40) / self.stride()).map_err(invalid)?;
        let mut buf = [0; 40];
        self.file.seek(SeekFrom::End(-40)).map_err(invalid)?;
        self.file.read_exact(&mut buf).map_err(invalid)?;
        let sum = u64::from_le_bytes(buf[..8].try_into().unwrap());
        if Sha256::digest(format!("{}:{count}:{sum}", self.generation))[..] != buf[8..] {
            return Err(invalid("invalid local base footer"));
        }
        Ok((count, sum))
    }
}

/// An image that is still being written. SQLite's backup puts each page straight into its
/// final slot, in any order and possibly more than once. Only `publish` adds the footer,
/// so a file without every page can never be opened as an image.
pub(crate) struct Capture {
    image: Image,
    sums: Vec<Option<u64>>,
}

impl Capture {
    pub(crate) fn contains(&self, pg: u32) -> bool {
        let slot = (pg as usize).checked_sub(1);
        slot.and_then(|i| self.sums.get(i)).is_some_and(Option::is_some)
    }
    pub(crate) fn last_page(&self) -> Option<u32> {
        self.sums.iter().rposition(Option::is_some).map(|i| i as u32 + 1)
    }
    pub(crate) fn truncate(&mut self, pages: u32) {
        self.sums.truncate(pages as usize);
    }
    pub(crate) fn read(&mut self, pg: u32) -> Result<Vec<u8>, VfsError> {
        self.image.read(pg)
    }
    pub(crate) fn write(&mut self, pg: u32, page: &[u8]) -> Result<(), VfsError> {
        if pg == 0 || page.len() != 4096 {
            return Err(invalid("invalid page in SQLite backup"));
        }
        let i = pg as usize - 1;
        if self.sums.len() <= i {
            self.sums.resize(i + 1, None);
        }
        // Forget the old page first. A failed write leaves the slot unusable.
        self.sums[i] = None;
        self.sums[i] = Some(self.image.write(pg, page)?);
        Ok(())
    }
    pub(crate) fn publish(&mut self, count: u32) -> Result<(), VfsError> {
        // SQLite never copies its reserved pending-byte lock page.
        const LOCK_PAGE: u32 = 0x4000_0000 / 4096 + 1;
        if count > LOCK_PAGE && !self.contains(LOCK_PAGE) {
            self.write(LOCK_PAGE, &[0; 4096])?;
        }
        let incomplete = || invalid("incomplete SQLite backup");
        if !self.contains(1) || self.sums.len() != count as usize {
            return Err(incomplete());
        }
        let mut first = self.read(1)?;
        first[18..20].fill(1);
        self.write(1, &first)?;
        let mut checksum = 0u64;
        for sum in &self.sums {
            checksum ^= sum.ok_or_else(incomplete)?;
        }
        let mut footer = checksum.to_le_bytes().to_vec();
        footer.extend(Sha256::digest(format!(
            "{}:{count}:{checksum}",
            self.image.generation
        )));
        let end = count as u64 * self.image.stride();
        let file = &mut self.image.file;
        file.set_len(end)
            .and_then(|_| file.seek(SeekFrom::Start(end)))
            .and_then(|_| file.write_all(&footer))
            .and_then(|_| file.sync_all())
            .map_err(invalid)
    }
}

fn generation(path: &Path, key: Option<&EncryptionKey>) -> Result<String, VfsError> {
    let mut stamp = Sha256::new();
    stamp.update(format!("lbi1:{}", path.display()));
    if let Some(k) = key {
        stamp.update(k.overlay_cache_scope());
    }
    let mut wal = path.as_os_str().to_owned();
    wal.push("-wal");
    for p in [path, Path::new(&wal)] {
        let m = match p.metadata() {
            Ok(m) => m,
            Err(e) if p != path && e.kind() == io::ErrorKind::NotFound => continue,
            Err(e) => return Err(invalid(e)),
        };
        if p != path && m.len() == 0 {
            continue;
        }
        stamp.update(m.len().to_le_bytes());
        stamp.update(format!("{:?}", m.modified().map_err(invalid)?));
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            for n in [m.dev(), m.ino(), m.ctime() as u64, m.ctime_nsec() as u64] {
                stamp.update(n.to_le_bytes())
            }
        }
    }
    Ok(hex::encode(stamp.finalize()))
}

/// A killed capture leaves its unfinished file behind, as large as the database at worst.
/// Every version holds an image's lock for as long as it writes one, so an unfinished file
/// whose lock is free has no owner. Never touches a published image.
fn sweep_unfinished(dir: &Path) {
    for entry in fs::read_dir(dir).into_iter().flatten().flatten() {
        let name = entry.file_name();
        let Some((id, rest)) = name.to_str().and_then(|n| n.split_once('.')) else {
            continue;
        };
        if rest.ends_with(".tmp")
            && let Ok(lock) = open_private_file(&dir.join(format!("{id}.lock")), false, false)
            && lock.try_lock().is_ok()
        {
            let _ = fs::remove_file(entry.path());
        }
    }
}

fn capture(
    src: &Connection,
    dst: &Path,
    id: &str,
    key: Option<EncryptionKey>,
) -> Result<(), VfsError> {
    let tmp = dst.with_extension(format!("{}.tmp", uuid::Uuid::new_v4()));
    let file = open_private_file(&tmp, false, true).map_err(invalid)?;
    let result = (|| {
        let mut state = local_state("backup", key.clone())?;
        state.local = Some(LocalLayer::Capture);
        state.dirty_pages.capture_into(Capture {
            image: Image {
                file,
                generation: id.to_owned(),
                key,
            },
            sums: Vec::new(),
        });
        let mut dest = connection(Arc::new(Mutex::new(state)), false)?;
        let backup = rusqlite::backup::Backup::new(src, &mut dest)?;
        // src is already pinned and dest is private. A busy result here is
        // unexpected and must never cause an infinite retry on the same view.
        if backup.step(-1)? != rusqlite::backup::StepResult::Done {
            return Err(invalid(
                "SQLite could not capture the pinned read transaction",
            ));
        }
        drop(backup);
        drop(dest);
        match fs::hard_link(&tmp, dst) {
            Ok(()) => sync_dir(dst),
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => Ok(()),
            Err(e) => Err(invalid(e)),
        }
    })();
    let _ = fs::remove_file(tmp);
    result
}
pub(super) fn local_base(
    opts: &mut OverlayOptions,
    key: Option<EncryptionKey>,
    old: Option<&OverlayHeader>,
) -> Result<(DbInner, String, u64), VfsError> {
    // A local image is durable backing data. Keep it out of the temporary L2 ring.
    let dir = env_non_empty("LITEBUCKET_DISK_CACHE_DIR")
        .map(PathBuf::from)
        .or_else(|| env_non_empty("XDG_STATE_HOME").map(|p| PathBuf::from(p).join("litebucket")))
        .or_else(|| env_non_empty("HOME").map(|p| PathBuf::from(p).join(".local/state/litebucket")))
        .ok_or_else(|| invalid("set LITEBUCKET_DISK_CACHE_DIR for durable local images"))?
        .join("images");
    ensure_private_dir(&dir).map_err(invalid)?;
    let id = if let Some(h) = old {
        if h.base_identity.len() != 64 || !h.base_identity.bytes().all(|c| c.is_ascii_hexdigit()) {
            return Err(invalid("invalid local image identity"));
        }
        h.base_identity.clone()
    } else {
        if opts.txid.is_some() {
            return Err(invalid("use --at with local checkpoint history"));
        }
        let live = fs::canonicalize(&opts.source).map_err(invalid)?;
        opts.source = live
            .to_str()
            .ok_or_else(|| invalid("non-UTF8 source"))?
            .to_string();
        opts.metadata.insert(
            "target_identity".into(),
            overlay_target_identity(&opts.source)?,
        );
        let path = if let Some(at) = &opts.at {
            let ts = timestamp(at)?;
            let repo = crate::LocalBranchRepo::open(&live)?;
            let rev = repo
                .log(Some("main"), i64::MAX as usize)?
                .into_iter()
                .find(|r| r.created_at_ms <= ts)
                .ok_or_else(|| invalid("no local checkpoint before timestamp"))?;
            let path = PathBuf::from(&rev.snapshot_path);
            if !rev.sha256.is_empty() && rev.sha256 != crate::stream_sha256_file(&path)? {
                return Err(invalid("local checkpoint checksum mismatch"));
            }
            opts.metadata.insert("revision".into(), rev.rev_id);
            path
        } else {
            live
        };
        let src = open_local_sqlite_ro(&path)?;
        let id = generation(&path, key.as_ref())?;
        src.execute_batch("BEGIN; SELECT count(*) FROM sqlite_schema")?;
        if generation(&path, key.as_ref())? != id {
            return Err(invalid("source changed while pinning snapshot, retry"));
        }
        let ps: u32 = src.query_row("PRAGMA page_size", [], |r| r.get(0))?;
        if ps != 4096 {
            return Err(invalid("local source must use 4096-byte pages"));
        }
        let dst = dir.join(format!("{id}.lbi"));
        if !dst.try_exists().map_err(invalid)? {
            sweep_unfinished(&dir);
            // Serialize the first backup across processes. Waiters retain
            // their own read transaction and recheck the published generation.
            let lock =
                open_private_file(&dst.with_extension("lock"), false, false).map_err(invalid)?;
            lock.lock().map_err(invalid)?;
            if !dst.try_exists().map_err(invalid)? {
                capture(&src, &dst, &id, key.clone())?;
            }
        }
        id
    };
    let path = dir.join(format!("{id}.lbi"));
    let mut options = fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW);
    }
    let mut image = Image {
        file: options.open(path).map_err(invalid)?,
        generation: id.clone(),
        key: key.clone(),
    };
    let (pages, sum) = image.footer()?;
    let mut b = local_state("local", key)?;
    let first = image.read(1)?;
    b.current_txid = u32::from_be_bytes(first[24..28].try_into().unwrap()) as u64;
    b.pin_txid = Some(b.current_txid);
    b.commit_pages = pages;
    b.local = Some(LocalLayer::Image(image));
    Ok((b, id, sum))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scratch() -> PathBuf {
        let dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn image(path: &Path, generation: &str, key: &Option<EncryptionKey>) -> Image {
        Image {
            file: fs::OpenOptions::new().read(true).write(true).open(path).unwrap(),
            generation: generation.into(),
            key: key.clone(),
        }
    }

    fn page(fill: u8) -> Vec<u8> {
        vec![fill; 4096]
    }

    #[test]
    fn capture_equals_an_ordinary_backup_while_the_live_wal_moves() {
        for key in [None, Some(EncryptionKey::generate_random())] {
            let dir = scratch();
            let path = dir.join("live.db");
            let live = open_local_sqlite(&path).unwrap();
            // The rows stay in the WAL: nothing here reaches the database file.
            live.execute_batch(
                "PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0;
                 CREATE TABLE t(id INTEGER PRIMARY KEY, n INTEGER, body TEXT);
                 WITH RECURSIVE g(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM g WHERE x<4000)
                   INSERT INTO t SELECT x, 0, 'plaintext-marker-' || hex(randomblob(500)) FROM g;",
            )
            .unwrap();
            let src = open_local_sqlite_ro(&path).unwrap();
            src.execute_batch("BEGIN; SELECT count(*) FROM sqlite_schema").unwrap();
            let plain = dir.join("plain.db");
            let mut copy = open_local_sqlite(&plain).unwrap();
            rusqlite::backup::Backup::new(&src, &mut copy).unwrap().step(-1).unwrap();
            drop(copy);

            let dst = dir.join("a.lbi");
            let done = AtomicBool::new(false);
            std::thread::scope(|s| {
                s.spawn(|| {
                    let writer = open_local_sqlite(&path).unwrap();
                    writer.execute_batch("PRAGMA wal_autocheckpoint=0").unwrap();
                    while !done.load(Ordering::Relaxed) {
                        writer.execute_batch("UPDATE t SET n=n+1 WHERE id%97=0").unwrap();
                    }
                });
                let result = capture(&src, &dst, "gen", key.clone());
                done.store(true, Ordering::Relaxed);
                result.unwrap();
            });

            let expected = fs::read(&plain).unwrap();
            let mut image = image(&dst, "gen", &key);
            let (count, sum) = image.footer().unwrap();
            assert_eq!(count as usize, expected.len() / 4096);
            assert!(count > 1000);
            let mut check = 0;
            for (pg, bytes) in (1..).zip(expected.chunks(4096)) {
                let mut bytes = bytes.to_vec();
                if pg == 1 {
                    bytes[18..20].fill(1);
                }
                assert_eq!(image.read(pg).unwrap(), bytes, "page {pg}");
                check ^= page_checksum(pg, &bytes);
            }
            assert_eq!(check, sum);
            let raw = fs::read(&dst).unwrap();
            let readable = raw.windows(17).any(|w| w == b"plaintext-marker-");
            assert_eq!(readable, key.is_none());
            // Nothing but the published image may stay behind.
            let left = fs::read_dir(&dir).unwrap().flatten();
            assert!(!left.into_iter().any(|e| e.path().extension().is_some_and(|x| x == "tmp")));
            drop((src, live));
            fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn sweep_removes_only_unfinished_files_nobody_is_writing() {
        let dir = scratch();
        let file = |name: &str| {
            let path = dir.join(name);
            open_private_file(&path, false, true).unwrap();
            path
        };
        let dead = file("aa.1.tmp");
        let dead_too = file("aa.2.tmp");
        let live = file("bb.1.tmp");
        let kept = [file("aa.lbi"), file("bb.lbi"), file("cc.lbi")];
        let busy = open_private_file(&dir.join("bb.lock"), false, false).unwrap();
        busy.lock().unwrap();
        sweep_unfinished(&dir);
        assert!(!dead.exists() && !dead_too.exists() && live.exists());
        drop(busy);
        sweep_unfinished(&dir);
        assert!(!live.exists() && kept.iter().all(|p| p.exists()));
        sweep_unfinished(&dir.join("missing"));
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn an_unfinished_capture_is_never_an_image() {
        for key in [None, Some(EncryptionKey::generate_random())] {
            let dir = scratch();
            let path = dir.join("a.tmp");
            File::create(&path).unwrap();
            let mut c = Capture { image: image(&path, "gen", &key), sums: Vec::new() };
            let mut seen = image(&path, "gen", &key);
            assert!(c.publish(0).is_err());
            for pg in [5, 1, 2, 4] {
                c.write(pg, &page(pg as u8)).unwrap();
                assert!(seen.footer().is_err());
            }
            // Page 3 is a hole. Its slot reads as zeros and must not count as a page.
            assert!(!c.contains(3) && c.read(3).is_err());
            assert!(c.publish(5).is_err() && seen.footer().is_err());
            c.write(3, &page(3)).unwrap();
            // Fewer or more pages than SQLite asked for.
            assert!(c.publish(4).is_err() && c.publish(6).is_err());
            assert!(seen.footer().is_err());
            // A rewrite replaces the page, and a truncated page leaves nothing behind.
            c.write(2, &page(22)).unwrap();
            c.write(9, &page(9)).unwrap();
            assert_eq!(c.last_page(), Some(9));
            c.truncate(5);
            assert_eq!(c.last_page(), Some(5));
            c.publish(5).unwrap();

            let (count, sum) = seen.footer().unwrap();
            let mut pages = [page(1), page(22), page(3), page(4), page(5)];
            pages[0][18..20].fill(1);
            assert_eq!(count, 5);
            assert_eq!(sum, crate::ltx::compute_db_checksum((1..).zip(pages.iter().map(Vec::as_slice))));
            for (pg, bytes) in (1..).zip(&pages) {
                assert_eq!(&seen.read(pg).unwrap(), bytes);
            }
            assert!(image(&path, "other", &key).footer().is_err());
            let full = path.metadata().unwrap().len();
            assert_eq!(full, 5 * seen.stride() + 40);
            for lost in [1, 40, 41, seen.stride(), full - 1] {
                c.image.file.set_len(full - lost).unwrap();
                assert!(seen.footer().is_err(), "{lost} bytes lost");
            }

            // A failed write must not leave the page marked as captured.
            let ro = File::open(&path).unwrap();
            c.image.file = ro;
            assert!(c.write(2, &page(2)).is_err() && !c.contains(2));
            assert!(c.publish(5).is_err());
            fs::remove_dir_all(dir).unwrap();
        }
    }
}
