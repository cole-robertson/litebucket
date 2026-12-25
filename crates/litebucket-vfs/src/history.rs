//! Old snapshots, kept so that every point inside the retention window can be restored.
//!
//! Restoring a txid takes a full snapshot at or before it and every frame after that snapshot. A
//! compaction replaces `manifest.json`, so [`replace_manifest`] first saves the one it replaces as a
//! *base*. Cleanup asks [`Retained`] what the window still needs: the newest base from before the
//! window, its chunks, and everything after it.

use super::*;
use crate::ops::format_ts_iso;

/// Bases live in `snapshots/`, so `push --force`, `clone --force` and `shred` of every release remove
/// them. No release's cleanup deletes this suffix by itself.
const SUFFIX: &str = ".manifest";

fn base_key(snapshots_prefix: &str, txid: u64) -> String {
    format!("{snapshots_prefix}base-{txid:016x}{SUFFIX}")
}

pub(crate) fn parse_base_key(key: &str) -> Option<u64> {
    let name = key.rsplit('/').next()?;
    u64::from_str_radix(name.strip_prefix("base-")?.strip_suffix(SUFFIX)?, 16).ok()
}

/// Every base in a listing of `snapshots/`, oldest first.
fn bases(objects: &[ListedObject]) -> BTreeSet<u64> {
    objects.iter().filter_map(|o| parse_base_key(&o.key)).collect()
}

/// Swap `manifest.json` for a newer snapshot, saving the one it replaces first.
///
/// A crash or a lost race after the save leaves a base that is also the live snapshot, or was: both
/// describe the database as of their txid, so they are harmless.
pub(crate) fn replace_manifest(
    s3: &dyn BlockingObjectStore,
    manifest_key: &str,
    live: &litebucket_cas::ObjectData,
    next: Vec<u8>,
) -> Result<String, S3Error> {
    if let Some(prefix_slash) = manifest_key.strip_suffix("manifest.json")
        && let Ok(old) = serde_json::from_slice::<SnapshotManifest>(&live.body)
        && !(old.chunks.is_empty() && old.snapshot_key.is_empty())
    {
        // Listed field by field so that a new field needs a decision here.
        let base = SnapshotManifest {
            snapshot_txid: old.snapshot_txid,
            snapshot_key: old.snapshot_key,
            page_size: old.page_size,
            commit_pages: old.commit_pages,
            updated_at_ms: old.updated_at_ms,
            chunk_pages: old.chunk_pages,
            chunks: old.chunks,
            db_checksum: old.db_checksum,
            parent_prefixes: old.parent_prefixes,
            // Only there to speed up an open, and the boot pack goes away with the live snapshot.
            inline_chunk_b64: None,
            hot_page_ranges: Vec::new(),
            boot_pack_key: None,
            // The live manifest has the current one. A copy here would still open with a key that
            // `rekey --envelope` retired.
            wrapped_dek: None,
            expires_at_ms: None,
            fork_parent_prefix: None,
            fork_txid: None,
        };
        let key = base_key(&format!("{prefix_slash}snapshots/"), base.snapshot_txid);
        match s3.put_if_none_match(&key, serde_json::to_vec(&base).unwrap()) {
            Ok(_) | Err(S3Error::PreconditionFailed(_)) => {}
            Err(e) => return Err(e),
        }
    }
    s3.put_if_match(manifest_key, next, &live.etag)
}

/// `None` when the base is gone or can't be trusted.
fn read_base(
    s3: &dyn BlockingObjectStore,
    prefix_slash: &str,
    txid: u64,
    require_encrypted: bool,
) -> Result<Option<SnapshotManifest>, VfsError> {
    let key = base_key(&format!("{prefix_slash}snapshots/"), txid);
    let body = match s3.get_object(&key) {
        Ok(obj) => obj.body,
        Err(S3Error::NotFound(_)) => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    let base = serde_json::from_slice::<SnapshotManifest>(&body)
        .ok()
        .filter(|m| m.snapshot_txid == txid)
        .filter(|m| validate_snapshot_manifest(m, prefix_slash, require_encrypted).is_ok());
    if base.is_none() {
        warn!(%key, "ignoring an unusable saved snapshot");
    }
    Ok(base)
}

fn snapshot_objects(m: &SnapshotManifest) -> impl Iterator<Item = &String> {
    m.chunks.iter().map(|c| &c.key).chain((!m.snapshot_key.is_empty()).then_some(&m.snapshot_key))
}

/// Whether every object of `m` still exists: releases without bases delete chunks that one needs.
fn is_complete(
    s3: &dyn BlockingObjectStore,
    m: &SnapshotManifest,
    prefix_slash: &str,
    own: &HashSet<&str>,
    check_shared: bool,
) -> Result<bool, VfsError> {
    let own_snapshots = format!("{prefix_slash}snapshots/");
    let (mine, shared): (Vec<_>, Vec<_>) =
        snapshot_objects(m).partition(|k| k.starts_with(&own_snapshots));
    if !mine.iter().all(|k| own.contains(k.as_str())) {
        return Ok(false);
    }
    if check_shared {
        // A branch's first snapshots use chunks that belong to its ancestors.
        for parent in &m.parent_prefixes {
            let theirs = format!("{}snapshots/", crate::ops::canonical_prefix_slash(parent, false)?);
            let mut wanted: HashSet<&str> =
                shared.iter().map(|k| k.as_str()).filter(|k| k.starts_with(&theirs)).collect();
            if !wanted.is_empty() {
                for o in s3.list_prefix(&theirs)? {
                    wanted.remove(o.key.as_str());
                }
                if !wanted.is_empty() {
                    return Ok(false);
                }
            }
        }
    }
    Ok(true)
}

fn keys(objects: &[ListedObject]) -> HashSet<&str> {
    objects.iter().map(|o| o.key.as_str()).collect()
}

/// The newest base at or before `pin`.
pub(super) fn find_base(
    s3: &dyn BlockingObjectStore,
    prefix_slash: &str,
    pin: u64,
    require_encrypted: bool,
) -> Result<Option<SnapshotManifest>, VfsError> {
    let objects = s3.list_prefix(&format!("{prefix_slash}snapshots/"))?;
    let own = keys(&objects);
    for txid in bases(&objects).range(..=pin).rev() {
        if let Some(m) = read_base(s3, prefix_slash, *txid, require_encrypted)?
            && is_complete(s3, &m, prefix_slash, &own, true)?
        {
            return Ok(Some(m));
        }
    }
    Ok(None)
}

/// What cleanup has to keep so the window can be restored.
pub(super) struct Retained {
    /// Keep frames from this txid on.
    pub frames_from: u64,
    /// Bases nothing needs any more.
    pub stale_bases: Vec<String>,
    /// The oldest base that stays, and the objects it is made of. Later snapshots only use these and
    /// chunks written after it. The exception, a chunk commit that brings back an older chunk, is a
    /// frame in `ltx/` that names it.
    oldest: Option<(u64, HashSet<String>)>,
}

impl Retained {
    /// Keep nothing for restores.
    pub fn nothing() -> Self {
        Self { frames_from: u64::MAX, stale_bases: Vec::new(), oldest: None }
    }

    /// `needed` is the oldest txid that must stay restorable, or `None` when nothing has expired.
    pub fn plan(
        s3: &dyn BlockingObjectStore,
        prefix_slash: &str,
        snapshots: &[ListedObject],
        live: &SnapshotManifest,
        needed: Option<u64>,
        first_frame: u64,
    ) -> Result<Self, VfsError> {
        let own = keys(snapshots);
        let saved = bases(snapshots);
        let mut plan = Self::nothing();
        let limit = needed.unwrap_or(0);
        if live.snapshot_txid <= limit {
            plan.keep_from(live, &saved, prefix_slash);
            return Ok(plan);
        }
        for txid in saved.range(..=limit).rev() {
            if let Some(m) = read_base(s3, prefix_slash, *txid, false)?
                && is_complete(s3, &m, prefix_slash, &own, false)?
            {
                plan.keep_from(&m, &saved, prefix_slash);
                return Ok(plan);
            }
            // An older release deleted some of its chunks.
            plan.stale_bases.push(base_key(&format!("{prefix_slash}snapshots/"), *txid));
        }
        // No base is old enough yet. History that still starts at the first commit doesn't need one,
        // so keep all of it. Otherwise an older release already cut it, and frames just expire.
        if first_frame <= 1 {
            plan.frames_from = 0;
        }
        for txid in saved.range(limit.saturating_add(1)..) {
            if let Some(m) = read_base(s3, prefix_slash, *txid, false)? {
                plan.oldest = Some((*txid, snapshot_objects(&m).cloned().collect()));
                break;
            }
        }
        Ok(plan)
    }

    fn keep_from(&mut self, base: &SnapshotManifest, saved: &BTreeSet<u64>, prefix_slash: &str) {
        let snapshots = format!("{prefix_slash}snapshots/");
        self.frames_from = base.snapshot_txid;
        self.oldest = Some((base.snapshot_txid, snapshot_objects(base).cloned().collect()));
        self.stale_bases
            .extend(saved.range(..base.snapshot_txid).map(|t| base_key(&snapshots, *t)));
    }

    /// Simulator mutant: lose the base the start of the window is restored from.
    pub fn drop_needed_base(&mut self, prefix_slash: &str) {
        if let Some((txid, _)) = self.oldest {
            self.stale_bases.push(base_key(&format!("{prefix_slash}snapshots/"), txid));
        }
    }

    /// Whether a restore may still read this snapshot chunk.
    pub fn needs_chunk(&self, txid: u64, key: &str) -> bool {
        self.oldest.as_ref().is_some_and(|(base, keys)| txid > *base || keys.contains(key))
    }
}

/// The oldest txid that can be restored, with its time.
pub(crate) fn oldest_restorable(
    s3: &Arc<dyn BlockingObjectStore>,
    prefix_slash: &str,
    require_encrypted: bool,
) -> Result<Option<(u64, i64)>, VfsError> {
    let live = read_live(s3.as_ref(), prefix_slash)?;
    let frames = list_frames(s3.as_ref(), prefix_slash)?;
    let snapshots = s3.list_prefix(&format!("{prefix_slash}snapshots/"))?;
    let own = keys(&snapshots);
    let mut oldest = live.map(|m| (m.snapshot_txid, m.updated_at_ms));
    if frames.first().is_some_and(|(t, _)| *t == 1) {
        oldest = Some((1, 0));
    } else {
        for txid in bases(&snapshots) {
            if let Some(m) = read_base(s3.as_ref(), prefix_slash, txid, require_encrypted)?
                && is_complete(s3.as_ref(), &m, prefix_slash, &own, true)?
            {
                oldest = Some((txid, m.updated_at_ms));
                break;
            }
        }
        // A frame can carry a whole snapshot too.
        let limit = oldest.map_or(u64::MAX, |(t, _)| t);
        let early: Vec<String> = frames
            .iter()
            .filter(|(t, k)| *t < limit && ltx_level_from_key(k) == LtxLevel::L0)
            .map(|(_, k)| k.clone())
            .collect();
        for (hdr, _) in fetch_ltx_headers_batch(s3, &early)? {
            if hdr.is_chunk_commit() || hdr.is_snapshot() {
                return Ok(Some((hdr.max_txid, hdr.timestamp_ms)));
            }
        }
    }
    if let Some((txid, ts)) = &mut oldest
        && let Some((_, key)) = frames.iter().find(|(t, _)| t == txid)
    {
        *ts = fetch_ltx_header_and_index_store(s3.as_ref(), key)?.0.timestamp_ms;
    }
    Ok(oldest)
}

fn read_live(
    s3: &dyn BlockingObjectStore,
    prefix_slash: &str,
) -> Result<Option<SnapshotManifest>, VfsError> {
    match s3.get_object(&format!("{prefix_slash}manifest.json")) {
        Ok(obj) => serde_json::from_slice(&obj.body).map(Some).map_err(|e| {
            VfsError::S3(S3Error::Config(format!("invalid snapshot manifest: {e}")))
        }),
        Err(S3Error::NotFound(_)) => Ok(None),
        Err(e) => Err(e.into()),
    }
}

/// The frames in `ltx/` with their newest txid, oldest first.
fn list_frames(
    s3: &dyn BlockingObjectStore,
    prefix_slash: &str,
) -> Result<Vec<(u64, String)>, VfsError> {
    let mut frames: Vec<(u64, String)> = s3
        .list_prefix(&format!("{prefix_slash}ltx/"))?
        .into_iter()
        .filter_map(|o| Some((parse_txid_from_key(&o.key)?, o.key)))
        .collect();
    frames.sort();
    Ok(frames)
}

/// The error for a `pin` that can't be restored. It says what can be.
pub(super) fn not_restorable(
    s3: &Arc<dyn BlockingObjectStore>,
    prefix_slash: &str,
    pin: u64,
    require_encrypted: bool,
) -> VfsError {
    let describe = || -> Result<String, VfsError> {
        let frames = list_frames(s3.as_ref(), prefix_slash)?;
        let Some((oldest, ts)) = oldest_restorable(s3, prefix_slash, require_encrypted)? else {
            return Ok("no history is left".into());
        };
        if pin < oldest {
            let hint = if frames.first().is_some_and(|(t, _)| *t < oldest) {
                ". An older release deleted a snapshot that earlier commits need; \
                 `litebucket recover-history` may bring some of them back"
            } else {
                ""
            };
            let at = format_ts_iso(ts);
            return Ok(format!(
                "the oldest point that can be restored is txid {oldest} ({at}){hint}"
            ));
        }
        let before = frames.iter().rev().map(|f| f.0).find(|t| *t < pin).unwrap_or(oldest);
        let after = frames.iter().map(|f| f.0).find(|t| *t > pin);
        let after = after.map_or(String::new(), |t| format!(" and {t}"));
        Ok(format!(
            "it was merged into a later restore point, or an older release deleted commits before it. \
             The nearest points are txid {}{after}",
            before.max(oldest)
        ))
    };
    let why = describe().unwrap_or_else(|e| format!("its history is incomplete ({e})"));
    VfsError::S3(S3Error::Config(format!("txid {pin} can't be restored: {why}")))
}

/// What [`recover_history_with_store`] found.
#[derive(Debug, Clone, Serialize)]
pub struct RecoverHistoryReport {
    pub prefix: String,
    /// Whether a snapshot was put back, so that more points can be restored than before.
    pub recovered: bool,
    /// Every commit and rollup boundary from here on can be restored.
    pub restorable_from_txid: u64,
    pub restorable_from_iso: String,
    /// Old snapshots that could not be put back together, and why.
    pub rejected: Vec<String>,
}

/// Bring back history that was cut when an older release deleted its first frames.
///
/// Chunks outlive the snapshot they belonged to by the retention window, and a chunk's name says which
/// pages it holds and as of which txid. So the snapshot at an old compaction can be put together again:
/// for every position, the newest chunk at or before it. This saves the oldest one that checks out as a
/// base, after which every frame since then can be restored.
///
/// It checks out when no part is missing or ambiguous, SQLite's integrity check passes, and every page
/// that no later frame touched is the same as in the live snapshot.
pub fn recover_history_with_store(
    store: Arc<dyn BlockingObjectStore>,
    prefix: &str,
    encryption_key: Option<EncryptionKey>,
) -> Result<RecoverHistoryReport, VfsError> {
    let ps = crate::ops::canonical_prefix_slash(prefix, false)?;
    let mut opts = S3VfsOptions::new(prefix);
    opts.encryption_key = encryption_key.clone();
    let key = {
        let mut db = DbInner::configured(Arc::clone(&store), &opts)?;
        db.load_initial_index()?;
        db.encryption_key.clone()
    };
    let live = read_live(store.as_ref(), &ps)?
        .filter(|m| !m.chunks.is_empty())
        .ok_or_else(|| S3Error::Config("there is no snapshot yet, so no history was cut".into()))?;
    let (oldest, oldest_ts) =
        oldest_restorable(&store, &ps, key.is_some())?.unwrap_or((live.snapshot_txid, 0));
    let mut report = RecoverHistoryReport {
        prefix: prefix.to_string(),
        recovered: false,
        restorable_from_txid: oldest,
        restorable_from_iso: format_ts_iso(oldest_ts),
        rejected: Vec::new(),
    };

    // The frames that lead up to the live snapshot without a gap.
    let mut names = list_frames(store.as_ref(), &ps)?;
    names.retain(|(t, _)| *t <= live.snapshot_txid);
    let names: Vec<String> = names.into_iter().map(|(_, k)| k).collect();
    let mut frames = fetch_ltx_headers_batch(&store, &names)?;
    let mut next = live.snapshot_txid.saturating_add(1);
    let gap = frames.iter().rposition(|(h, _)| {
        let connects = h.max_txid.saturating_add(1) >= next;
        if connects {
            next = next.min(h.min_txid);
        }
        !connects
    });
    frames.drain(..gap.map_or(0, |i| i + 1));

    let old = OldChunks::list(store.as_ref(), &ps, &live)?;
    for txid in old.folds().filter(|t| *t < oldest && t.saturating_add(1) >= next) {
        let base = match old.snapshot_at(&store, txid)? {
            Ok(base) => base,
            Err(why) => {
                report.rejected.push(format!("txid {txid}: {why}"));
                continue;
            }
        };
        if let Err(why) = check_against_live(&store, &base, &live, &frames, key.as_ref())? {
            report.rejected.push(format!("txid {txid}: {why}"));
            continue;
        }
        let mut old_opts = opts.clone();
        old_opts.pin_txid = Some(txid);
        old_opts.base_manifest_override = Some(base.clone());
        let db = S3SqliteDb::open_with_store(Arc::clone(&store), old_opts)?;
        let check: String =
            db.conn().query_row("PRAGMA integrity_check", [], |r| r.get(0))?;
        if check != "ok" {
            report.rejected.push(format!("txid {txid}: integrity check: {check}"));
            continue;
        }
        let saved = base_key(&format!("{ps}snapshots/"), txid);
        match store.put_if_none_match(&saved, serde_json::to_vec(&base).unwrap()) {
            Ok(_) | Err(S3Error::PreconditionFailed(_)) => {}
            Err(e) => return Err(e.into()),
        }
        report.recovered = true;
        report.restorable_from_txid = txid;
        report.restorable_from_iso = format_ts_iso(base.updated_at_ms);
        break;
    }
    Ok(report)
}

/// The snapshot chunks in the bucket, by position and txid.
struct OldChunks<'a> {
    versions: BTreeMap<u32, BTreeMap<u64, Vec<String>>>,
    live: &'a SnapshotManifest,
    /// Chunks a branch holds on to. They can outlive newer ones, so they don't prove anything.
    pinned: HashSet<String>,
}

impl<'a> OldChunks<'a> {
    fn list(
        s3: &dyn BlockingObjectStore,
        prefix_slash: &str,
        live: &'a SnapshotManifest,
    ) -> Result<Self, VfsError> {
        let mut versions: BTreeMap<u32, BTreeMap<u64, Vec<String>>> = BTreeMap::new();
        for o in s3.list_prefix(&format!("{prefix_slash}snapshots/"))? {
            // `c{position}-[r{pages}-]{txid}-{unique}.ltx`
            let name = o.key.rsplit('/').next().unwrap_or_default();
            if let Some(position) = name.strip_prefix('c').and_then(|n| n.get(..8))
                && let Ok(position) = u32::from_str_radix(position, 16)
                && let Some(txid) = parse_txid_from_key(&o.key)
            {
                versions.entry(position).or_default().entry(txid).or_default().push(o.key);
            }
        }
        let mut pinned = HashSet::new();
        for pin in overlay::publish::pins(s3, prefix_slash)? {
            if let Ok(rec) = serde_json::from_slice::<BranchPinRecord>(&s3.get_object(&pin.key)?.body)
            {
                pinned.extend(rec.pinned_keys);
            }
        }
        Ok(Self { versions, live, pinned })
    }

    /// Every commit writes page 1, so every compaction wrote a first chunk.
    fn folds(&self) -> impl Iterator<Item = u64> + '_ {
        self.versions.get(&0).into_iter().flat_map(|v| v.keys().copied())
    }

    /// The snapshot as of the compaction at `txid`, or why there isn't one.
    fn snapshot_at(
        &self,
        s3: &Arc<dyn BlockingObjectStore>,
        txid: u64,
    ) -> Result<Result<SnapshotManifest, String>, VfsError> {
        let mut chunks: Vec<SnapshotChunk> = Vec::new();
        let (mut page_size, mut commit_pages, mut chunk_pages, mut made_at) = (0, 0, 0, 0);
        let mut position = 0;
        while position == 0 || position * chunk_pages < commit_pages {
            let newest =
                self.versions.get(&position).and_then(|v| v.range(..=txid).next_back());
            let Some((&version, copies)) = newest else {
                return Ok(Err(format!("chunk {position} was deleted")));
            };
            let [key] = copies.as_slice() else {
                return Ok(Err(format!("chunk {position} exists more than once")));
            };
            let live = self.live.chunks.get(position as usize).filter(|c| c.key == *key);
            if live.is_none() && version < txid && self.pinned.contains(key) {
                return Ok(Err(format!("chunk {position} is only here because a branch uses it")));
            }
            let (hdr, pages) = fetch_ltx_header_and_index_store(s3.as_ref(), key)?;
            if position == 0 {
                (page_size, commit_pages) = (hdr.page_size, hdr.commit_pages);
                (chunk_pages, made_at) = (hdr.page_count, hdr.timestamp_ms);
            }
            let first = position * chunk_pages + 1;
            let count = chunk_pages.min((commit_pages + 1).saturating_sub(first));
            if !hdr.is_snapshot()
                || hdr.page_size != page_size
                || hdr.max_txid != version
                || count == 0
                || !pages.iter().copied().eq(first..first + count)
            {
                return Ok(Err(format!("chunk {position} doesn't fit")));
            }
            chunks.push(SnapshotChunk {
                chunk_idx: position,
                key: key.clone(),
                txid: version,
                page_count: hdr.page_count,
                data_offset: hdr.data_start_offset(),
                encrypted: hdr.is_encrypted(),
                checksum: live.and_then(|c| c.checksum),
            });
            position += 1;
        }
        Ok(Ok(SnapshotManifest {
            snapshot_txid: txid,
            snapshot_key: chunks[0].key.clone(),
            page_size,
            commit_pages,
            updated_at_ms: made_at,
            chunk_pages,
            chunks,
            inline_chunk_b64: None,
            hot_page_ranges: Vec::new(),
            db_checksum: None,
            boot_pack_key: None,
            parent_prefixes: Vec::new(),
            expires_at_ms: None,
            wrapped_dek: None,
            fork_parent_prefix: None,
            fork_txid: None,
        }))
    }
}

/// Pages no frame after `base` touched must be the same in the live snapshot.
fn check_against_live(
    s3: &Arc<dyn BlockingObjectStore>,
    base: &SnapshotManifest,
    live: &SnapshotManifest,
    frames: &[(LtxHeader, Vec<u32>)],
    key: Option<&EncryptionKey>,
) -> Result<Result<(), String>, VfsError> {
    let mut touched: HashSet<u32> = HashSet::new();
    for (hdr, pages) in frames.iter().filter(|(h, _)| h.max_txid > base.snapshot_txid) {
        if hdr.is_chunk_commit() || hdr.is_snapshot() {
            return Ok(Err(format!("txid {} replaced the whole database", hdr.max_txid)));
        }
        touched.extend(pages);
    }
    if base.page_size != live.page_size {
        return Ok(Err("the page size changed since".into()));
    }
    let index = |m: &SnapshotManifest| {
        let mut index = PageIndex::new(m.page_size as usize);
        index.set_base_chunks_at(m.chunk_pages, m.chunks.clone(), m.snapshot_txid);
        index
    };
    let (then, now) = (index(base), index(live));
    let pages: Vec<u32> = (1..=base.commit_pages.min(live.commit_pages))
        .filter(|pg| !touched.contains(pg))
        .filter(|pg| match (then.get(*pg), now.get(*pg)) {
            (Some(a), Some(b)) => a.key != b.key,
            _ => true,
        })
        .collect();
    for batch in pages.chunks(DEFAULT_SNAPSHOT_CHUNK_PAGES as usize) {
        let read = |index: &PageIndex| read_pages(s3.as_ref(), index, batch, base.page_size, key);
        if read(&then)? != read(&now)? {
            return Ok(Err("pages that never changed since are different".into()));
        }
    }
    Ok(Ok(()))
}

fn read_pages(
    s3: &dyn BlockingObjectStore,
    index: &PageIndex,
    pages: &[u32],
    page_size: u32,
    key: Option<&EncryptionKey>,
) -> Result<BTreeMap<u32, Vec<u8>>, VfsError> {
    let mut out = BTreeMap::new();
    for span in plan_parallel_pull_spans(index, pages.iter().copied()).0 {
        let raw = s3.get_range(&span.key, span.fetch_start, span.fetch_end)?;
        for (pg, loc) in &span.pages {
            let start = (loc.start - span.fetch_start) as usize;
            let end = (loc.end - span.fetch_start) as usize + 1;
            let slot = raw.get(start..end.min(raw.len())).unwrap_or_default();
            out.insert(*pg, decode_stored_page(slot, page_size as usize, loc, *pg, key, false)?);
        }
    }
    Ok(out)
}
