use super::*;

/// Pages per request (1 MiB, the widest read-ahead window) and requests in flight while
/// a pin is checked. Together they bound the memory and bandwidth a mount can take.
const RUN_PAGES: usize = 256;
const RUN_GAP_PAGES: usize = 16;
const RUNS_IN_FLIGHT: usize = 32;

impl DbInner {
    // A chunk manifest already checksums all pages. Replace only tail versions in
    // the XOR, including the old contribution of every truncated page.
    pub(super) fn pinned_checksum(&mut self) -> Result<u64, VfsError> {
        let mut initial = PageIndex::new(4096);
        let mut sum = 0;
        let (old, live): (Vec<u32>, Vec<u32>) = match self
            .base_manifest_override
            .clone()
            .filter(|m| m.db_checksum.is_some() && !m.chunks.is_empty())
        {
            Some(m) => {
                sum = m.db_checksum.unwrap();
                initial.set_base_chunks_at(m.chunk_pages, m.chunks, m.snapshot_txid);
                let tail = self.page_index.overlay_pgnos();
                let truncated = self.commit_pages.saturating_add(1)..=m.commit_pages;
                (
                    tail.iter().copied().chain(truncated).collect(),
                    tail.into_iter().filter(|pg| *pg <= self.commit_pages).collect(),
                )
            }
            None => (Vec::new(), (1..=self.commit_pages).collect()),
        };
        // Both versions of a changed page are immutable, so both may come from L2.
        let mut plans = Vec::new();
        for (index, pages, is_live) in [(&initial, old, false), (&self.page_index, live, true)] {
            let mut missing = Vec::new();
            for pg in pages {
                let Some(loc) = index.get(pg) else {
                    if is_live {
                        sum ^= page_checksum(pg, &[0; 4096]);
                    }
                    continue;
                };
                let mut page = is_live.then(|| self.cache.get_vec(pg)).flatten();
                if page.is_none()
                    && let Some(l2) = &self.disk_cache
                {
                    let object = l2_scoped_key(&self.s3_bucket, &loc.key, &self.object_tags);
                    page = l2
                        .lock()
                        .get_with_key(&object, loc.start, self.encryption_key.as_ref());
                    if is_live && let Some(page) = &page {
                        self.cache.insert_if_room(pg, page.clone());
                    }
                }
                match page {
                    Some(page) => sum ^= page_checksum(pg, &page),
                    None => missing.push(pg),
                }
            }
            for (_, batch_start, batch_end, loc, slot_len, batch) in coalesce_selected_page_runs(
                index,
                &missing,
                &HashSet::new(),
                4096,
                RUN_PAGES,
                RUN_GAP_PAGES,
            ) {
                let loc_l2_key = l2_scoped_key(&self.s3_bucket, &loc.key, &self.object_tags);
                let plan = ColdPageFetchPlan {
                    s3: Arc::clone(&self.s3),
                    loc,
                    loc_l2_key,
                    batch,
                    batch_start,
                    batch_end,
                    slot_len,
                    page_size: 4096,
                    encryption_key: self.encryption_key.clone(),
                    allow_plaintext_read: false,
                    disk_cache: self.disk_cache.clone(),
                };
                plans.push((plan, is_live));
            }
        }
        let workers = if self.s3.supports_parallel_io() {
            plans.len().min(RUNS_IN_FLIGHT)
        } else {
            1
        };
        let next = AtomicUsize::new(0);
        let fetched = AtomicU64::new(0);
        let l1 = Mutex::new(&mut self.cache);
        let work = || -> Result<(), VfsError> {
            while let Some((plan, is_live)) = plans.get(next.fetch_add(1, Ordering::Relaxed)) {
                let pages = plan
                    .s3
                    .get_range(&plan.loc.key, plan.batch_start, plan.batch_end)
                    .map_err(VfsError::S3)
                    .and_then(|raw| decode_cold_page_batch(plan, &raw))
                    // One failure fails the mount, so stop the other workers early.
                    .inspect_err(|_| next.store(plans.len(), Ordering::Relaxed))?;
                for (pg, _, page) in pages {
                    fetched.fetch_xor(page_checksum(pg, &page), Ordering::Relaxed);
                    if *is_live {
                        l1.lock().insert_if_room(pg, page);
                    }
                }
            }
            Ok(())
        };
        if workers <= 1 {
            work()?;
        } else {
            std::thread::scope(|s| {
                let running: Vec<_> = (0..workers).map(|_| s.spawn(work)).collect();
                running
                    .into_iter()
                    .try_for_each(|w| w.join().expect("base checksum worker"))
            })?;
        }
        Ok(sum ^ fetched.into_inner())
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
    let mut list = s.list_prefix(&format!("{owner}branches/"))?;
    list.extend(s.list_prefix(&format!("{}branches/", pin_root(owner)))?);
    Ok(list)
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
            for obj in s.list_prefix(&format!("{src_ps}ltx/"))? {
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

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;

    /// An in-memory bucket that logs page reads and can break one of them.
    #[derive(Default)]
    struct Bucket {
        name: String,
        objects: Mutex<BTreeMap<String, Vec<u8>>>,
        ranges: Mutex<Vec<String>>,
        /// Reads until the broken one, and whether it fails (true) or comes back short.
        broken: Mutex<Option<(usize, bool)>>,
    }

    fn etag(body: &[u8]) -> String {
        hex::encode(Sha256::digest(body))
    }

    impl Bucket {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                name: format!("test-{}", uuid::Uuid::new_v4()),
                ..Default::default()
            })
        }
        fn put(&self, k: &str, b: Vec<u8>, ok: impl Fn(Option<&Vec<u8>>) -> bool) -> Result<String, S3Error> {
            let mut objects = self.objects.lock();
            if !ok(objects.get(k)) {
                return Err(S3Error::PreconditionFailed(k.into()));
            }
            let tag = etag(&b);
            objects.insert(k.into(), b);
            Ok(tag)
        }
        /// Reads of page data. Opening the index alone reads each LTX object from byte 0.
        fn take_reads(&self) -> usize {
            std::mem::take(&mut *self.ranges.lock()).len()
        }
    }

    impl BlockingObjectStore for Bucket {
        fn ensure_bucket(&self) -> Result<(), S3Error> {
            Ok(())
        }
        fn get_object(&self, k: &str) -> Result<ObjectData, S3Error> {
            let body = self.objects.lock().get(k).cloned().ok_or_else(|| S3Error::NotFound(k.into()))?;
            Ok(ObjectData { etag: etag(&body), body: Bytes::from(body) })
        }
        fn get_range(&self, k: &str, s: u64, e: u64) -> Result<Bytes, S3Error> {
            let body = self.get_object(k)?.body;
            let mut end = (e as usize + 1).min(body.len());
            if s > 0 {
                self.ranges.lock().push(k.into());
                let mut broken = self.broken.lock();
                match &mut *broken {
                    Some((0, true)) => return Err(S3Error::Config("injected failure".into())),
                    Some((0, false)) => end -= 1,
                    Some((n, _)) => *n -= 1,
                    None => {}
                }
            }
            Ok(body.slice((s as usize).min(end)..end))
        }
        fn put_object(&self, k: &str, b: Vec<u8>) -> Result<String, S3Error> {
            self.put(k, b, |_| true)
        }
        fn put_if_none_match(&self, k: &str, b: Vec<u8>) -> Result<String, S3Error> {
            self.put(k, b, |old| old.is_none())
        }
        fn put_if_match(&self, k: &str, b: Vec<u8>, tag: &str) -> Result<String, S3Error> {
            self.put(k, b, |old| old.is_some_and(|old| etag(old) == tag))
        }
        fn delete_object(&self, k: &str) -> Result<(), S3Error> {
            self.objects.lock().remove(k);
            Ok(())
        }
        fn list_prefix(&self, p: &str) -> Result<Vec<ListedObject>, S3Error> {
            let objects = self.objects.lock();
            Ok(objects
                .iter()
                .filter(|(k, _)| k.starts_with(p))
                .map(|(k, b)| ListedObject { key: k.clone(), size: b.len() as u64, etag: etag(b) })
                .collect())
        }
        fn metrics_snapshot(&self) -> S3MetricsSnapshot {
            S3Metrics::default().snapshot()
        }
        fn reset_metrics(&self) {}
        fn bucket_scope(&self) -> Option<String> {
            Some(self.name.clone())
        }
    }

    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Base {
        NoManifest,
        Tail,
        Grown,
        Shrunk,
    }

    /// About 400 pages. The small chunks make a chunk manifest without a 16 MB fixture. One
    /// commit larger than a chunk would write a manifest by itself, so later ones stay below.
    fn seed(s: &Arc<Bucket>, kind: Base, key: &Option<EncryptionKey>) {
        let mut opts = S3VfsOptions::new("prod/db");
        opts.encryption_key = key.clone();
        if kind != Base::NoManifest {
            opts.snapshot_chunk_pages = 128;
        }
        let db = S3SqliteDb::open_with_store(s.clone(), opts).unwrap();
        let fill = |from: u32, to: u32| {
            db.conn()
                .execute(
                    "WITH RECURSIVE n(x) AS (SELECT ?1 UNION ALL SELECT x+1 FROM n WHERE x<?2)
                     INSERT INTO t SELECT x, 0, hex(randomblob(500)) FROM n",
                    [from, to],
                )
                .unwrap();
        };
        db.conn()
            .execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY, n INTEGER, body TEXT)")
            .unwrap();
        fill(1, 1200);
        if kind != Base::NoManifest {
            db.compact().unwrap();
        }
        for id in (7..1200).step_by(31) {
            db.conn().execute("UPDATE t SET n=n+1 WHERE id=?1", [id]).unwrap();
        }
        match kind {
            Base::Grown => fill(1201, 1500),
            Base::Shrunk => db.conn().execute_batch("DELETE FROM t WHERE id>300; VACUUM").unwrap(),
            _ => {}
        }
    }

    fn pinned(s: &Arc<Bucket>, key: &Option<EncryptionKey>) -> DbInner {
        let mut opts = S3VfsOptions::new("prod/db");
        opts.pin_txid = Some(u64::MAX);
        opts.encryption_key = key.clone();
        let mut b = DbInner::configured(s.clone(), &opts).unwrap();
        b.load_initial_index().unwrap();
        b.pin_txid = Some(b.current_txid);
        b
    }

    fn page_by_page(s: &Arc<Bucket>, key: &Option<EncryptionKey>) -> Vec<Vec<u8>> {
        let mut b = pinned(s, key);
        (1..=b.commit_pages).map(|pg| b.read_page_for(pg, false).unwrap()).collect()
    }

    fn sum(pages: &[Vec<u8>]) -> u64 {
        crate::ltx::compute_db_checksum((1..).zip(pages.iter().map(Vec::as_slice)))
    }

    #[test]
    fn batched_pin_checksum_equals_every_page_read_one_by_one() {
        for key in [None, Some(EncryptionKey::generate_random())] {
            for kind in [Base::NoManifest, Base::Tail, Base::Grown, Base::Shrunk] {
                let s = Bucket::new();
                seed(&s, kind, &key);
                let pages = page_by_page(&s, &key);
                let mut b = pinned(&s, &key);
                let was = b.base_manifest_override.as_ref().map_or(0, |m| m.commit_pages);
                match kind {
                    Base::NoManifest => assert_eq!(was, 0),
                    Base::Tail => assert_eq!(was, b.commit_pages),
                    Base::Grown => assert!(was < b.commit_pages),
                    Base::Shrunk => assert!(was > b.commit_pages),
                }
                assert!(!b.page_index.overlay_pgnos().is_empty());
                s.take_reads();
                assert_eq!(b.pinned_checksum().unwrap(), sum(&pages), "{kind:?}");
                let reads = s.take_reads();
                assert!(reads < 60, "{kind:?} took {reads} reads for {} pages", pages.len());
                // What the check left in memory must be what the pin holds.
                for pg in b.cache.cached_pgnos() {
                    assert_eq!(b.cache.get_vec(pg).unwrap(), pages[pg as usize - 1]);
                }
            }
        }
    }

    #[test]
    fn mount_reads_base_once_and_reopens_from_the_shared_ring() {
        let dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        fs::create_dir_all(&dir).unwrap();
        let key = Some(EncryptionKey::generate_random());
        let s = Bucket::new();
        seed(&s, Base::Tail, &key);
        let expected = sum(&page_by_page(&s, &key));
        let opts = || OverlayOptions { source: "litebucket://prod/db".into(), ..Default::default() };
        let lbo = dir.join("a.lbo");
        let mount = |s: &Arc<Bucket>| {
            OverlaySession::create_with_store(&lbo, opts(), s.clone(), key.clone())
        };

        // A failed or short read must fail the mount, never record another checksum.
        for (last, fails) in [(false, true), (true, true), (false, false), (true, false)] {
            // Another name, so that the pages of an earlier attempt are not in the ring.
            let s = Bucket::new();
            seed(&s, Base::Tail, &key);
            let expected = sum(&page_by_page(&s, &key));
            s.take_reads();
            pinned(&s, &key).pinned_checksum().unwrap();
            let reads = s.take_reads();
            assert!(reads > 1);
            let broken = (if last { reads - 1 } else { 0 }, fails);
            *s.broken.lock() = Some(broken);
            assert!(mount(&s).is_err(), "{broken:?} of {reads}");
            assert!(!lbo.exists());
            // Trying again after a partial mount must not trust anything wrong either.
            *s.broken.lock() = None;
            assert_eq!(mount(&s).unwrap().header().base_db_checksum, expected);
            fs::remove_file(&lbo).unwrap();
        }
        let a = mount(&s).unwrap();
        assert_eq!(a.header().base_db_checksum, expected);
        a.conn().execute_batch("UPDATE t SET n=99 WHERE id=5").unwrap();
        drop(a);

        s.take_reads();
        let a = OverlaySession::open_with_store(&lbo, s.clone(), key.clone()).unwrap();
        // Other tests share the ring and may evict a slot or two.
        let reads = s.take_reads();
        assert!(reads <= 4, "reopen read the base {reads} times");
        let row = |sql: &str| a.conn().query_row(sql, [], |r| r.get::<_, String>(0)).unwrap();
        assert_eq!(row("PRAGMA integrity_check"), "ok");
        assert_eq!(row("SELECT group_concat(n) FROM t WHERE id IN (5,7,8)"), "99,1,0");
        drop(a);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn pin_checksum_still_notices_a_changed_object() {
        let s = Bucket::new();
        seed(&s, Base::Tail, &None);
        let before = pinned(&s, &None).pinned_checksum().unwrap();
        let (key, start) = {
            let b = pinned(&s, &None);
            let loc = b.page_index.get(1).unwrap();
            (loc.key.to_string(), loc.start as usize)
        };
        s.objects.lock().get_mut(&key).unwrap()[start + 2000] ^= 1;
        assert_ne!(pinned(&s, &None).pinned_checksum().unwrap(), before);
    }
}
