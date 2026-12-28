use super::*;

impl DbInner {
    // A chunk manifest already checksums all pages. Replace only tail versions in
    // the XOR, including the old contribution of every truncated page.
    pub(super) fn pinned_checksum(&mut self) -> Result<u64, VfsError> {
        let Some(manifest) = self
            .base_manifest_override
            .clone()
            .filter(|m| m.db_checksum.is_some() && !m.chunks.is_empty())
        else {
            let mut sum = 0;
            for pg in 1..=self.commit_pages {
                sum ^= page_checksum(pg, &self.read_page_for(pg, false)?);
            }
            return Ok(sum);
        };
        let mut sum = manifest.db_checksum.unwrap();
        let mut initial = PageIndex::new(4096);
        initial.set_base_chunks_at(
            manifest.chunk_pages,
            manifest.chunks,
            manifest.snapshot_txid,
        );
        let tail = self.page_index.overlay_pgnos();
        for pg in tail
            .into_iter()
            .chain(self.commit_pages.saturating_add(1)..=manifest.commit_pages)
        {
            if let Some(loc) = initial.get(pg) {
                let raw = self.s3.get_range(&loc.key, loc.start, loc.end)?;
                let old =
                    decode_stored_page(&raw, 4096, &loc, pg, self.encryption_key.as_ref(), false)?;
                sum ^= page_checksum(pg, &old);
            }
            if pg <= self.commit_pages {
                sum ^= page_checksum(pg, &self.read_page_for(pg, false)?);
            }
        }
        Ok(sum)
    }
}

// Store preview retention pins outside every production prefix. The parent GC and
// destructive-operation guards read these in addition to ordinary branch pins.
pub(crate) fn pin_root(owner: &str) -> String {
    format!(
        "_litebucket_overlay_pins/{}/",
        hex::encode(Sha256::digest(owner.as_bytes()))
    )
}
pub(crate) fn pins(s: &dyn BlockingObjectStore, owner: &str) -> Result<Vec<ListedObject>, S3Error> {
    let folder = crate::ops::name_in_bucket(&format!("{owner}branches/"));
    // `a/branches/b` is a database. What lies in there is no marker of `a`, and neither are the markers of `a/branches/b`.
    let direct = |name: &str| crate::ops::is_marker(name) && !name[folder.len()..].contains('/');
    let mut list = crate::ops::keep_files(&folder, s.list_prefix(&folder)?, direct)?;
    list.extend(s.list_prefix(&format!("{}branches/", pin_root(owner)))?);
    Ok(list)
}
/// Up to v0.8.1, `branch` cut the name of a chunk at its first `snapshots/` to find out whose it is. So for `db-snapshots/prod`,
/// the markers can be in `db-branches/`. `None`: they are where they belong.
pub(crate) fn misplaced_folder(owner: &str) -> Option<String> {
    let chunks = format!("{owner}snapshots/");
    let (cut, _) = chunks.split_once("snapshots/")?;
    (cut != owner).then(|| format!("{cut}branches/"))
}
pub(crate) fn pin_key(
    s: &dyn BlockingObjectStore,
    owner: &str,
    branch: &str,
) -> Result<String, S3Error> {
    let alternate = branch_pin_object_key(&pin_root(owner), branch);
    match s.get_object(&alternate) {
        Ok(_) => Ok(alternate),
        Err(S3Error::NotFound(_)) => Ok(branch_pin_object_key(owner, branch)),
        Err(e) => Err(e),
    }
}

// Two-sided handshake for a pin racing the last phase of chunk GC. A collector
// announces the specific immutable objects it may retire BEFORE re-reading pins.
// A publisher installs pins BEFORE checking those announcements, then checks that
// every object still exists. Strongly consistent S3 lists guarantee at least one
// side sees the other. A crashed collector blocks only its named objects.
const RETIRING: &str = ".retiring/";

pub(crate) struct Retirement<'a> {
    store: &'a dyn BlockingObjectStore,
    marker: String,
}

impl Drop for Retirement<'_> {
    fn drop(&mut self) {
        if let Err(e) = self.store.delete_object(&self.marker) {
            warn!(error = %e, marker = %self.marker, "could not release snapshot GC announcement");
        }
    }
}

pub(crate) fn protect_late_pins<'a>(
    store: &'a dyn BlockingObjectStore,
    snapshots: &str,
    candidates: &[String],
    protected: &mut HashSet<String>,
) -> Result<Retirement<'a>, VfsError> {
    let owner = snapshots
        .strip_suffix("snapshots/")
        .ok_or_else(|| invalid("invalid snapshot path"))?;
    let marker = format!("{snapshots}{RETIRING}{}", uuid::Uuid::new_v4());
    store.put_if_none_match(&marker, serde_json::to_vec(candidates).map_err(invalid)?)?;
    let guard = Retirement { store, marker };
    for obj in store.list_prefix(&format!("{}branches/", pin_root(owner)))? {
        let pin: BranchPinRecord =
            serde_json::from_slice(&store.get_object(&obj.key)?.body).map_err(invalid)?;
        protected.extend(pin.pinned_keys);
    }
    Ok(guard)
}

pub(in crate::vfs) fn verify_pin(
    store: &dyn BlockingObjectStore,
    owner: &str,
    keys: &[String],
) -> Result<(), VfsError> {
    let snapshots = format!("{owner}snapshots/");
    let expected: HashSet<_> = keys.iter().map(String::as_str).collect();
    for obj in store.list_prefix(&format!("{snapshots}{RETIRING}"))? {
        let retiring: Vec<String> =
            serde_json::from_slice(&store.get_object(&obj.key)?.body).map_err(invalid)?;
        if retiring.iter().any(|k| expected.contains(k.as_str())) {
            return Err(invalid(
                "snapshot being retired by GC, retry after compaction",
            ));
        }
    }
    let present: HashSet<_> = store
        .list_prefix(&snapshots)?
        .into_iter()
        .filter(|o| o.size > 0)
        .map(|o| o.key)
        .collect();
    if keys.iter().any(|k| !present.contains(k)) {
        return Err(invalid("shared snapshot no longer available"));
    }
    Ok(())
}

impl OverlaySession {
    /// Publish a new TTL preview. Only this explicit action gets a write capability.
    pub fn push(&self, prefix: &str, ttl_secs: u64) -> Result<(), VfsError> {
        self.push_with_store(
            Arc::new(BlockingS3Client::new(S3Config::from_env()?)?),
            prefix,
            ttl_secs,
        )
    }

    pub fn push_with_store(
        &self,
        s: Arc<dyn BlockingObjectStore>,
        prefix: &str,
        ttl_secs: u64,
    ) -> Result<(), VfsError> {
        if !self.conn.is_autocommit() {
            return Err(invalid("open transaction"));
        }
        let h = self.header();
        let src = h
            .source
            .strip_prefix("litebucket://")
            .ok_or_else(|| invalid("push requires a remote chunk base"))?;
        let dst = crate::ops::canonical_prefix_slash(prefix, false)?;
        let src_ps = format!("{src}/");
        if dst.starts_with(&src_ps)
            || src_ps.starts_with(&dst)
            || src_ps.starts_with("_litebucket_overlay_pins/")
            || dst.starts_with("_litebucket_overlay_pins/")
            || h.metadata.get("target_identity") != Some(&overlay_store_identity(s.as_ref())?)
        {
            return Err(invalid("expected disjoint prefixes in the same bucket"));
        }
        if ttl_secs == 0 || ttl_secs > i64::MAX as u64 / 1000 {
            return Err(invalid("invalid TTL"));
        }
        let now = Utc::now().timestamp_millis();
        let expires_at_ms = Some(now.saturating_add((ttl_secs * 1000) as i64));
        let (mut original, dek, kek) = {
            let b = self.base.lock();
            (
                b.base_manifest_override
                    .clone()
                    .filter(|m| !m.chunks.is_empty())
                    .ok_or_else(|| {
                        invalid("compact the base before creating an overlay for zero-copy push")
                    })?,
                b.encryption_key.clone(),
                b.kek_encryption_key.clone(),
            )
        };
        // Never duplicate an inline copy of immutable base pages in either metadata object.
        original.inline_chunk_b64 = None;
        let mut preview = original.clone();
        let name = dst.trim_end_matches('/');
        preview.parent_prefixes.insert(0, src.into());
        preview.fork_parent_prefix = Some(src.into());
        preview.fork_txid = Some(h.base_txid);
        preview.expires_at_ms = expires_at_ms;
        preview.life = crate::vfs::new_life();
        if let Some(wrapped) = &original.wrapped_dek {
            preview.wrapped_dek = Some(
                kek.ok_or_else(|| invalid("missing KEK"))?
                    .wrap_dek(
                        dek.as_ref().ok_or_else(|| invalid("missing DEK"))?,
                        name,
                        wrapped.kek_id.clone(),
                    )
                    .map_err(invalid)?,
            );
        }
        validate_snapshot_manifest(&preview, &dst, dek.is_some())?;
        if !s.list_prefix(&dst)?.is_empty() {
            return Err(invalid("preview destination already exists"));
        }
        let mut owners: BTreeMap<String, Vec<String>> = BTreeMap::new();
        owners.entry(src_ps.clone()).or_default();
        for key in original
            .chunks
            .iter()
            .map(|c| &c.key)
            .chain(original.boot_pack_key.iter())
        {
            let (owner, _) = key
                .rsplit_once("snapshots/")
                .ok_or_else(|| invalid("invalid shared chunk"))?;
            if dst.starts_with(owner)
                || owner.starts_with(&dst)
                || owner.starts_with("_litebucket_overlay_pins/")
            {
                return Err(invalid("preview overlaps ancestor"));
            }
            owners
                .entry(owner.to_string())
                .or_default()
                .push(key.clone());
        }
        // A pending manifest is intentionally not a SnapshotManifest. Even a
        // reader arriving halfway through the copies must fail closed, never
        // mistake a partial LTX tail for an independent database. Only the
        // publisher holding this reservation can install the real manifest.
        let manifest_key = format!("{dst}manifest.json");
        let pending = format!("pending overlay {}", uuid::Uuid::new_v4());
        let reservation = s.put_if_none_match(&manifest_key, pending.into_bytes())?;
        if reservation.is_empty() {
            return Err(invalid("preview reservation requires a strong ETag"));
        }
        for (owner, pinned_keys) in owners {
            let record = BranchPinRecord {
                branch_prefix: name.into(),
                manifest_txid: original.snapshot_txid,
                pinned_keys,
                created_at_ms: now,
                expires_at_ms,
                fork_txid: Some(h.base_txid),
                fork_manifest: (owner == src_ps).then(|| original.clone()),
            };
            s.put_if_none_match(
                &branch_pin_object_key(&pin_root(&owner), &dst),
                serde_json::to_vec(&record).map_err(invalid)?,
            )?;
            verify_pin(s.as_ref(), &owner, &record.pinned_keys)?;
        }
        // Preserve the original encryption/txid associated data via server-side copy.
        let mut last = original.snapshot_txid;
        let mut tail = Vec::new();
        if last < h.base_txid {
            for obj in crate::ops::list_own_files(s.as_ref(), &format!("{src_ps}ltx/"))? {
                if let Some(t) = parse_txid_from_key(&obj.key)
                    && t > last
                    && t <= h.base_txid
                {
                    tail.push((t, obj.key))
                }
            }
            tail.sort();
            for (t, key) in tail {
                let hdr = LtxHeader::decode(&s.get_range(&key, 0, 63)?)?;
                if hdr.is_chunk_commit() || hdr.min_txid > last + 1 || hdr.max_txid != t {
                    return Err(invalid("base history changed during push"));
                }
                s.copy_object(&key, &format!("{dst}ltx/{t:016x}.ltx"))?;
                last = t;
            }
            if last != h.base_txid {
                return Err(invalid("missing pinned tail"));
            }
        }
        let db = self.state.inner.lock();
        let store = db.overlay_store();
        let mut pages = BTreeMap::new();
        for pg in store.dirty_pages() {
            pages.insert(
                pg,
                store
                    .read_page(pg)
                    .map_err(invalid)?
                    .ok_or_else(|| invalid("missing dirty page"))?,
            );
        }
        if !pages.is_empty() || db.commit_pages != h.db_size_pages {
            let t = last
                .checked_add(1)
                .ok_or_else(|| invalid("txid overflow"))?;
            let data = encode_ltx_with_key(
                LTX_FLAG_INCREMENTAL,
                4096,
                db.commit_pages,
                t,
                t,
                now,
                &pages,
                dek.as_ref(),
            )?;
            s.put_if_none_match(&format!("{dst}ltx/{t:016x}.ltx"), data)?;
        }
        if expires_at_ms.is_some_and(|expiry| Utc::now().timestamp_millis() >= expiry) {
            return Err(invalid("preview expired during publication"));
        }
        s.put_if_match(
            &manifest_key,
            serde_json::to_vec(&preview).map_err(invalid)?,
            &reservation,
        )?;
        invalidate_prefetched_prefix(name);
        Ok(())
    }
}
