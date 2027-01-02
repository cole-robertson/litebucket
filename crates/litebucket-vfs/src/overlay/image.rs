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
    pub(super) fn publish(
        &mut self,
        count: u32,
        dirty: &mut DirtyPageBuffer,
    ) -> Result<(), VfsError> {
        let mut checksum = 0u64;
        self.file.rewind().map_err(invalid)?;
        for pg in 1..=count {
            // SQLite never copies its reserved pending-byte lock page.
            let mut page = match dirty.get(pg).map_err(invalid)? {
                Some(data) => data,
                None if pg == 0x4000_0000 / 4096 + 1 => vec![0; 4096],
                None => return Err(invalid("incomplete SQLite backup")),
            };
            if pg == 1 {
                page[18..20].fill(1);
            }
            let sum = page_checksum(pg, &page);
            checksum ^= sum;
            if let Some(k) = &self.key {
                page = k.encrypt_aead(&self.aad(pg), &page).map_err(invalid)?
            }
            self.file.write_all(&sum.to_le_bytes()).map_err(invalid)?;
            self.file.write_all(&page).map_err(invalid)?;
        }
        self.file
            .write_all(&checksum.to_le_bytes())
            .map_err(invalid)?;
        self.file
            .write_all(&Sha256::digest(format!(
                "{}:{count}:{checksum}",
                self.generation
            )))
            .map_err(invalid)?;
        self.file.sync_all().map_err(invalid)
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

/// A killed capture leaves its unfinished file behind, as large as the database at worst. Whoever writes an
/// image holds its lock, so an unfinished file whose lock is free has no owner.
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
        state.local = Some(LocalLayer::Image(Image {
            file,
            generation: id.to_owned(),
            key,
        }));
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
            if !rev.sha256.is_empty() {
                let merkle_sidecar = path.with_extension("merkle.json");
                let actual = if merkle_sidecar.exists() {
                    crate::PageMerkleIndex::compute_full(&path)?.0.root_sha256
                } else {
                    crate::stream_sha256_file(&path)?
                };
                if rev.sha256 != actual {
                    return Err(invalid("local checkpoint checksum mismatch"));
                }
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

    #[test]
    fn sweep_removes_only_unfinished_files_nobody_is_writing() {
        let dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        fs::create_dir_all(&dir).unwrap();
        let file = |name: &str| {
            let path = dir.join(name);
            open_private_file(&path, false, true).unwrap();
            path
        };
        let dead = [file("aa.1.tmp"), file("aa.2.tmp")];
        let live = file("bb.1.tmp");
        let images = [file("aa.lbi"), file("bb.lbi"), file("cc.lbi")];
        let writer = open_private_file(&dir.join("bb.lock"), false, false).unwrap();
        writer.lock().unwrap();
        sweep_unfinished(&dir);
        assert!(dead.iter().all(|p| !p.exists()) && live.exists());
        drop(writer);
        sweep_unfinished(&dir);
        assert!(!live.exists() && images.iter().all(|p| p.exists()));
        sweep_unfinished(&dir.join("missing"));
        fs::remove_dir_all(dir).unwrap();
    }
}
