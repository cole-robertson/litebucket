//! `push --force`: commit a local file as the next version of a database that already exists.
//!
//! Nothing is deleted first. Chunks the bucket already holds are referenced again, the others are
//! uploaded under names nobody reads yet, and one `LTX_FLAG_CHUNK_COMMIT` frame at `head + 1`
//! publishes them together, exactly as a huge transaction does. Until that frame lands, every
//! reader, branch and restore point sees what it saw before.

use sha2::{Digest, Sha256};

use super::*;
use crate::page_index::ChunkIdentity;

/// How often a push that keeps losing `head + 1` to another writer tries again.
const PUBLISH_ATTEMPTS: u32 = 10;
/// From this attempt on, take the write lease even if nobody seems to hold it.
const PUBLISH_CLAIMS_LEASE_FROM: u32 = 2;
/// A head read longer ago than this is read again before publishing.
const HEAD_STALE_AFTER: Duration = Duration::from_secs(1);
/// How long to wait for the holder of the write lease to flush its commits and hand it over.
const LEASE_WAIT: Duration = Duration::from_secs(if cfg!(test) { 2 } else { 10 });
const LEASE_TTL_MS: i64 = 10_000;
/// A push that died leaves its pin behind. Cleanup ignores the pin after this long.
const PIN_TTL_MS: i64 = 7 * 86_400_000;
/// `branch_prefix` of a push's pin. No branch lives there.
const PIN_BRANCH: &str = "_litebucket_push/";

/// What a forced push does with the versions it replaces.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum PushHistory {
    /// Keep them as any other commit does: `LITEBUCKET_RETAIN_TXIDS` (32) versions and
    /// `LITEBUCKET_RETAIN_HOURS` (168) hours, whichever keeps more. An app's own defaults count
    /// too, so that a push from inside it never trims more than the app would.
    #[default]
    Retain,
    /// Once the new version is live, erase every older one that no branch still needs.
    Erase,
}

/// Identity of a chunk's plaintext: SHA-256 over page size, first page number, page count and pages.
/// With a key it is an HMAC, so the bucket learns nothing about the content and a chunk written
/// under another key never matches.
pub(crate) fn chunk_sha256<'a>(
    key: Option<&EncryptionKey>,
    page_size: u32,
    first_pgno: u32,
    pages: impl ExactSizeIterator<Item = &'a [u8]>,
) -> String {
    let mut hasher = Sha256::new();
    hasher.update(b"litebucket-chunk-v1");
    hasher.update(page_size.to_be_bytes());
    hasher.update(first_pgno.to_be_bytes());
    hasher.update((pages.len() as u32).to_be_bytes());
    for page in pages {
        hasher.update(page);
    }
    let digest: [u8; 32] = hasher.finalize().into();
    hex::encode(key.map_or(digest, |k| k.chunk_identity(&digest)))
}

/// Uploads a chunk and hashes it at the same time, because not every CPU has instructions for
/// SHA-256. `None` when the store returned no ETag: such a chunk is always uploaded again.
pub(crate) fn upload_and_identify(
    sha256: impl FnOnce() -> String + Send,
    upload: impl FnOnce() -> Result<String, S3Error>,
) -> Result<Option<ChunkIdentity>, S3Error> {
    let (sha256, etag) = std::thread::scope(|s| {
        let sha256 = s.spawn(sha256);
        let etag = upload();
        (sha256.join().expect("hashing thread panicked"), etag)
    });
    let etag = etag?;
    Ok((!etag.is_empty()).then_some(ChunkIdentity { sha256, etag }))
}

/// A dead push's pin, which protects chunks nobody will reference any more.
pub(super) fn pin_expired(pin: &BranchPinRecord, now_ms: i64) -> bool {
    pin.branch_prefix.starts_with(PIN_BRANCH) && pin.expires_at_ms.is_some_and(|t| t < now_ms)
}

/// How many versions and hours of history to keep.
pub(super) fn retention(app: DefaultVfsDefaults) -> (u64, u64) {
    let txids = env_parse("LITEBUCKET_RETAIN_TXIDS").or(app.retain_txids).unwrap_or(32);
    let hours = env_parse("LITEBUCKET_RETAIN_HOURS").unwrap_or(app.retain_hours.max(168));
    (txids, hours)
}

fn refuse(msg: String) -> VfsError {
    VfsError::S3(S3Error::Config(msg))
}

/// What is under the prefix right now.
struct Remote {
    /// `None` when there is no manifest, or one that cannot be read.
    manifest: Option<SnapshotManifest>,
    /// ETag of whatever is at `manifest.json`, readable or not.
    etag: Option<String>,
    head_txid: u64,
    oldest_frame: Option<(u64, String)>,
    /// What pages are encrypted with: the caller's key, or the data key it unwraps.
    data_key: Option<EncryptionKey>,
    /// Nobody holding the caller's key can open the database while this manifest is in place, so
    /// a new frame alone would not be visible to them.
    manifest_blocks_key: bool,
    lease_held: bool,
    read_at: Instant,
}

impl Remote {
    fn read(
        s3: &Arc<dyn BlockingObjectStore>,
        ps: &str,
        key: Option<&EncryptionKey>,
    ) -> Result<Self, VfsError> {
        let read_at = Instant::now();
        let get = |name: &str| match s3.get_object(&format!("{ps}{name}")) {
            Ok(obj) => Ok(Some(obj)),
            Err(S3Error::NotFound(_)) => Ok(None),
            Err(e) => Err(e),
        };
        let list = || s3.list_prefix(&format!("{ps}ltx/"));
        let (manifest, lock, frames) = if s3.supports_parallel_io() {
            std::thread::scope(|s| {
                let manifest = s.spawn(|| get("manifest.json"));
                let lock = s.spawn(|| get("write_lock.json"));
                let frames = list();
                (
                    manifest.join().expect("manifest thread panicked"),
                    lock.join().expect("write lock thread panicked"),
                    frames,
                )
            })
        } else {
            (get("manifest.json"), get("write_lock.json"), list())
        };
        let (manifest_obj, lock, frames) = (manifest?, lock?, frames?);

        let etag = manifest_obj.as_ref().map(|o| o.etag.clone());
        let manifest = manifest_obj
            .and_then(|o| serde_json::from_slice::<SnapshotManifest>(&o.body).ok());
        let unwrapped = manifest
            .as_ref()
            .and_then(|m| m.wrapped_dek.as_ref())
            .map(|dek| key.and_then(|k| k.unwrap_dek(dek, ps).ok()));
        let manifest_blocks_key = match &manifest {
            Some(m) => {
                matches!(unwrapped, Some(None))
                    || validate_snapshot_manifest(m, ps, key.is_some()).is_err()
            }
            None => etag.is_some(),
        };

        let mut txids: Vec<(u64, String)> = frames
            .into_iter()
            .filter_map(|o| parse_txid_from_key(&o.key).map(|t| (t, o.key)))
            .collect();
        txids.sort();
        let mut head_txid = txids.last().map_or(0, |(t, _)| *t);
        match &manifest {
            Some(m) => head_txid = head_txid.max(m.snapshot_txid),
            // The manifest would have named the head. Stay above every version that left a chunk.
            None if etag.is_some() => {
                for o in s3.list_prefix(&format!("{ps}snapshots/"))? {
                    head_txid = head_txid.max(parse_txid_from_key(&o.key).unwrap_or(0));
                }
            }
            None => {}
        }
        let lease_held = lock
            .and_then(|o| serde_json::from_slice::<WriteLockRecord>(&o.body).ok())
            .is_some_and(|r| {
                !r.owner.is_empty() && r.expires_at_ms > Utc::now().timestamp_millis()
            });
        Ok(Self {
            manifest,
            etag,
            head_txid,
            oldest_frame: txids.into_iter().next(),
            data_key: unwrapped.flatten().or_else(|| key.cloned()),
            manifest_blocks_key,
            lease_held,
            read_at,
        })
    }

    fn next_txid(&self) -> Result<u64, VfsError> {
        self.head_txid
            .checked_add(1)
            .ok_or_else(|| refuse("the prefix has no transaction ids left".into()))
    }
}

/// Keeps chunks from being collected while a push is about to reference them.
///
/// Same handshake as an overlay preview: the pin goes in first, then we look for collectors that
/// were already past reading pins. A collector that starts later reads the pin.
struct Pin {
    s3: Arc<dyn BlockingObjectStore>,
    key: String,
}

impl Pin {
    fn install(
        s3: &Arc<dyn BlockingObjectStore>,
        ps: &str,
        pinned_keys: Vec<String>,
    ) -> Result<Self, VfsError> {
        let branch = format!("{PIN_BRANCH}{}", uuid::Uuid::new_v4().simple());
        let key = branch_pin_object_key(&overlay::publish::pin_root(ps), &format!("{branch}/"));
        let now = Utc::now().timestamp_millis();
        let record = BranchPinRecord {
            branch_prefix: branch,
            manifest_txid: 0,
            pinned_keys,
            created_at_ms: now,
            expires_at_ms: Some(now + PIN_TTL_MS),
            fork_txid: None,
            fork_manifest: None,
        };
        let pin = Self { s3: Arc::clone(s3), key };
        s3.put_object(&pin.key, serde_json::to_vec(&record).unwrap())?;
        Ok(pin)
    }
}

impl Drop for Pin {
    fn drop(&mut self) {
        if let Err(e) = self.s3.delete_object(&self.key) {
            warn!(error = %e, pin = %self.key, "could not remove the pin of a finished push");
        }
    }
}

/// The write lease, held only while publishing.
struct Lease<'a> {
    s3: &'a Arc<dyn BlockingObjectStore>,
    lock_key: String,
    node: String,
    claimed_at: Instant,
}

impl<'a> Lease<'a> {
    /// Asks the holder to flush and hand over, as a second app container does. `None` if it is
    /// still busy after [`LEASE_WAIT`], or if the store keeps failing.
    fn claim(s3: &'a Arc<dyn BlockingObjectStore>, ps: &str) -> Option<Self> {
        let lock_key = format!("{ps}write_lock.json");
        let node = format!("push-{}", uuid::Uuid::new_v4().simple());
        let deadline = Instant::now() + LEASE_WAIT;
        let mut errors = 0;
        loop {
            let claimed_at = Instant::now();
            match try_claim_or_request_yield(s3, &lock_key, &node, None, LEASE_TTL_MS) {
                LeaseClaim::Claimed { .. } => {
                    return Some(Self { s3, lock_key, node, claimed_at });
                }
                LeaseClaim::Busy { .. } => {}
                LeaseClaim::Error => errors += 1,
            }
            if errors >= 5 || Instant::now() >= deadline {
                return None;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    fn is_fresh(&self) -> bool {
        self.claimed_at.elapsed() < Duration::from_millis(LEASE_TTL_MS as u64 / 2)
    }
}

impl Drop for Lease<'_> {
    fn drop(&mut self) {
        release_lease_record(self.s3.as_ref(), &self.lock_key, &self.node);
    }
}

enum Advance {
    Done,
    /// The history may have gone past our frame before it landed. It has been removed again.
    Behind,
}

/// A forced push from the moment it looks at the bucket until its version is live.
pub(super) struct ForcedPush<'a> {
    s3: &'a Arc<dyn BlockingObjectStore>,
    ps: &'a str,
    key: Option<&'a EncryptionKey>,
    remote: Remote,
    pin: Option<Pin>,
    skip_pin: bool,
}

impl<'a> ForcedPush<'a> {
    pub(super) fn begin(
        s3: &'a Arc<dyn BlockingObjectStore>,
        ps: &'a str,
        key: Option<&'a EncryptionKey>,
        mutants: VfsMutantHooks,
    ) -> Result<Self, VfsError> {
        if mutants.push_deletes_first {
            for sub in ["ltx/", "snapshots/", "manifest.json"] {
                for o in s3.list_prefix(&format!("{ps}{sub}")).unwrap_or_default() {
                    let _ = s3.delete_object(&o.key);
                }
            }
        }
        let remote = Remote::read(s3, ps, key)?;
        Ok(Self { s3, ps, key, remote, pin: None, skip_pin: mutants.push_skips_pin })
    }

    pub(super) fn data_key(&self) -> Option<EncryptionKey> {
        self.remote.data_key.clone()
    }

    pub(super) fn next_txid(&self) -> Result<u64, VfsError> {
        self.remote.next_txid()
    }

    /// Chunks of the current version that may be referenced instead of uploaded, by chunk index.
    /// Their content is known by [`ChunkIdentity::sha256`]; here we make sure that the object
    /// behind it is still the one that was uploaded, and that it stays. `new_keys` are the names
    /// this push will upload to, which need the same protection.
    pub(super) fn reusable_chunks(
        &mut self,
        page_size: u32,
        chunk_pages: u32,
        new_keys: &[String],
    ) -> Result<HashMap<u32, SnapshotChunk>, VfsError> {
        let snapshots = format!("{}snapshots/", self.ps);
        let mut chunks: HashMap<u32, SnapshotChunk> = match &self.remote.manifest {
            // Nothing is taken from a manifest that does not hold up.
            Some(_) if self.remote.manifest_blocks_key => HashMap::new(),
            Some(m) if m.page_size == page_size && m.chunk_pages == chunk_pages => m
                .chunks
                .iter()
                .filter(|c| c.identity.is_some() && c.key.starts_with(&snapshots))
                .map(|c| (c.chunk_idx, c.clone()))
                .collect(),
            _ => HashMap::new(),
        };
        if chunks.is_empty() {
            return Ok(chunks);
        }
        if !self.skip_pin {
            let keys = chunks.values().map(|c| c.key.clone()).chain(new_keys.iter().cloned());
            match Pin::install(self.s3, self.ps, keys.collect()) {
                Ok(pin) => self.pin = Some(pin),
                Err(e) => {
                    warn!(prefix = %self.ps, error = %e, "cannot pin chunks, so this push uploads all of them");
                    return Ok(HashMap::new());
                }
            }
        }
        let retiring = overlay::publish::retiring_keys(self.s3.as_ref(), self.ps)?;
        let stored: HashMap<String, (u64, String)> = self
            .s3
            .list_prefix(&snapshots)?
            .into_iter()
            .map(|o| (o.key, (o.size, o.etag)))
            .collect();
        chunks.retain(|_, c| {
            let slot = u64::from(page_size) + if c.encrypted { AES_GCM_OVERHEAD as u64 } else { 0 };
            let size = c.data_offset + u64::from(c.page_count) * slot;
            !retiring.contains(&c.key)
                && c.identity.as_ref().is_some_and(|id| {
                    stored.get(&c.key).is_some_and(|(n, etag)| *n == size && *etag == id.etag)
                })
        });
        Ok(chunks)
    }

    /// Commits `manifest` on top of whatever is there. `boot_pack` uploads the boot pack for a txid
    /// and returns its key. Returns the txid and that key.
    ///
    /// The frame is the commit, and `If-None-Match` lets one writer have each txid. The manifest
    /// follows it. Only if the old manifest would keep the new key out does the manifest go first,
    /// so that there is no moment at which neither key opens the database.
    pub(super) fn publish(
        &mut self,
        mut manifest: SnapshotManifest,
        boot_pack: &dyn Fn(u64) -> Option<String>,
    ) -> Result<(u64, Option<String>), VfsError> {
        let mut lease: Option<Lease> = None;
        let mut asked_for_lease = false;
        let mut holder_ignored_us = false;
        for attempt in 0..PUBLISH_ATTEMPTS {
            if attempt > 0 {
                std::thread::sleep(Duration::from_millis(20 << attempt.min(5)));
            }
            if attempt > 0 || self.remote.read_at.elapsed() > HEAD_STALE_AFTER {
                self.reread()?;
            }
            if attempt > 0 && self.pin.is_none() {
                // Our chunks carry the txid we first aimed at. History has moved on since, so a
                // collector may take them for leftovers.
                let keys: Vec<String> = manifest.chunks.iter().map(|c| c.key.clone()).collect();
                self.pin = Some(Pin::install(self.s3, self.ps, keys.clone())?);
                overlay::publish::verify_pin(self.s3.as_ref(), self.ps, &keys).map_err(|e| {
                    refuse(format!("cleanup by another process removed uploads of this push ({e}); push again"))
                })?;
            }
            if self.remote.manifest_blocks_key && lease.as_ref().is_some_and(|l| !l.is_fresh()) {
                lease = None;
                asked_for_lease = false;
            }
            let wants_lease = self.remote.manifest_blocks_key
                || self.remote.lease_held
                || attempt >= PUBLISH_CLAIMS_LEASE_FROM;
            if wants_lease && lease.is_none() && !asked_for_lease {
                asked_for_lease = true;
                lease = Lease::claim(self.s3, self.ps);
                holder_ignored_us = lease.is_none();
                // The holder flushed what it had before handing over.
                self.reread()?;
            }
            // Replacing the manifest first is only safe while nobody else can commit.
            if self.remote.manifest_blocks_key && lease.is_none() {
                if !asked_for_lease {
                    continue;
                }
                return Err(refuse(format!(
                    "another process holds the write lease of '{}' and did not hand it over; stop it and push again (nothing was changed)",
                    self.ps.trim_end_matches('/')
                )));
            }

            let txid = self.remote.next_txid()?;
            manifest.snapshot_txid = txid;
            manifest.boot_pack_key = None;
            if self.remote.manifest_blocks_key {
                manifest.boot_pack_key = boot_pack(txid);
                let etag = self.remote.etag.as_deref().unwrap_or_default();
                let json = serde_json::to_vec(&manifest).unwrap();
                match self.s3.put_if_match(&format!("{}manifest.json", self.ps), json, etag) {
                    Ok(_) => {}
                    // Either someone else replaced it, or ours landed. Reading it again tells.
                    Err(e) if e.is_retryable() || matches!(e, S3Error::PreconditionFailed(_)) => {
                        continue;
                    }
                    Err(e) => return Err(VfsError::S3(e)),
                }
            }
            let ltx_key = format!("{}ltx/{txid:016x}.ltx", self.ps);
            let frame = encode_chunk_commit_ltx(
                manifest.page_size,
                manifest.commit_pages,
                txid,
                manifest.updated_at_ms,
                &serde_json::to_vec(&manifest).unwrap(),
            );
            match put_commit_ltx_resolving_ambiguity(self.s3.as_ref(), self.ps, &ltx_key, frame) {
                Ok(()) => {}
                Err(S3Error::PreconditionFailed(_)) => continue,
                Err(e) => return Err(VfsError::S3(e)),
            }
            if !self.remote.manifest_blocks_key {
                manifest.boot_pack_key = boot_pack(txid);
                if let Advance::Behind = self.advance_manifest(&manifest, &ltx_key)? {
                    continue;
                }
            }
            if holder_ignored_us {
                // Its next commit fails on the txid. This lets it notice sooner.
                crate::ops::fence_write_lock_epoch(self.s3, self.ps);
            }
            invalidate_prefetched_prefix(self.ps);
            return Ok((txid, manifest.boot_pack_key));
        }
        Err(refuse(format!(
            "other writers kept committing to '{}' during the push; stop them and push again",
            self.ps.trim_end_matches('/')
        )))
    }

    fn reread(&mut self) -> Result<(), VfsError> {
        let remote = Remote::read(self.s3, self.ps, self.key)?;
        let same_key = match (&remote.data_key, &self.remote.data_key) {
            (Some(a), Some(b)) => a.primary_key_eq(b),
            (a, b) => a.is_none() && b.is_none(),
        };
        if !same_key {
            return Err(refuse(format!(
                "the encryption key of '{}' changed during the push; push again (nothing was changed)",
                self.ps.trim_end_matches('/')
            )));
        }
        self.remote = remote;
        Ok(())
    }

    /// Points `manifest.json` at the version our frame committed. Unlike an ordinary commit, a push
    /// has to get this done: opening through the old manifest reads every frame since, and one of
    /// them may be what was broken.
    fn advance_manifest(
        &self,
        manifest: &SnapshotManifest,
        ltx_key: &str,
    ) -> Result<Advance, VfsError> {
        let key = format!("{}manifest.json", self.ps);
        let mut last_err = None;
        for attempt in 0..6u32 {
            if attempt > 0 {
                std::thread::sleep(Duration::from_millis(50 << (attempt - 1)));
            }
            let res = match self.s3.get_object(&key) {
                Err(S3Error::NotFound(_)) => {
                    self.s3.put_if_none_match(&key, serde_json::to_vec(manifest).unwrap())
                }
                Ok(cur) => {
                    let prev = serde_json::from_slice::<SnapshotManifest>(&cur.body).ok();
                    if let Some(p) = &prev
                        && p.snapshot_txid >= manifest.snapshot_txid
                    {
                        if p.snapshot_txid == manifest.snapshot_txid && p.chunks == manifest.chunks {
                            // An earlier attempt of ours landed, though we were told it failed.
                            return Ok(Advance::Done);
                        }
                        // Someone compacted past our txid. If that was before our frame landed, the
                        // frame is hidden behind their snapshot. We cannot tell, so publish again.
                        let _ = self.s3.delete_object(ltx_key);
                        return Ok(Advance::Behind);
                    }
                    let mut next = manifest.clone();
                    next.wrapped_dek = prev.as_ref().and_then(|p| p.wrapped_dek.clone());
                    let put =
                        self.s3.put_if_match(&key, serde_json::to_vec(&next).unwrap(), &cur.etag);
                    if let (Ok(_), Some(prev)) = (&put, &prev) {
                        release_retired_branch_pins(
                            self.s3.as_ref(),
                            self.ps,
                            &prev.parent_prefixes,
                            &next.parent_prefixes,
                        );
                    }
                    put
                }
                Err(e) => Err(e),
            };
            match res {
                Ok(_) => return Ok(Advance::Done),
                Err(e) if e.is_retryable() || matches!(e, S3Error::PreconditionFailed(_)) => {
                    last_err = Some(e);
                }
                Err(e) => return Err(VfsError::S3(e)),
            }
        }
        Err(refuse(format!(
            "the push wrote txid {}, but could not confirm it in manifest.json ({}); push again",
            manifest.snapshot_txid,
            last_err.map_or_else(String::new, |e| e.to_string())
        )))
    }

    /// Removes versions nobody needs any more, once the new one is live. Live branches and pinned
    /// chunks are kept by the same code that keeps them during compaction.
    pub(super) fn clean_up(
        mut self,
        txid: u64,
        manifest: &SnapshotManifest,
        history: PushHistory,
    ) -> Result<(), VfsError> {
        self.pin = None;
        let (cutoff, retain_secs) = match history {
            PushHistory::Erase => (txid - 1, 0),
            PushHistory::Retain => {
                let (txids, hours) = retention(default_vfs_defaults());
                (txid.saturating_sub(txids.max(1)), hours.saturating_mul(3_600))
            }
        };
        if history == PushHistory::Retain && !self.oldest_frame_expired(cutoff, retain_secs) {
            return Ok(());
        }
        // Expire only. Merging old frames is work for whoever writes them.
        let mut rollup = rollup_settings();
        (rollup.l1_window, rollup.l2_window) = (0, 0);
        gc_and_rollup_ltx_history_with_config(
            self.s3,
            &format!("{}ltx/", self.ps),
            &format!("{}snapshots/", self.ps),
            manifest,
            cutoff,
            retain_secs,
            self.remote.data_key.as_ref(),
            true,
            false,
            rollup,
        )?;
        Ok(())
    }

    /// One request that tells whether cleanup has anything to do.
    fn oldest_frame_expired(&self, cutoff: u64, retain_secs: u64) -> bool {
        let Some((_, key)) = self.remote.oldest_frame.as_ref().filter(|(t, _)| *t <= cutoff) else {
            return false;
        };
        let keep_ms = i64::try_from(retain_secs.saturating_mul(1_000)).unwrap_or(i64::MAX);
        let oldest_kept = Utc::now().timestamp_millis().saturating_sub(keep_ms);
        self.s3
            .get_range(key, 0, (LTX_HEADER_SIZE - 1) as u64)
            .ok()
            .and_then(|b| LtxHeader::decode(&b).ok())
            .is_none_or(|h| h.timestamp_ms < oldest_kept)
    }
}
