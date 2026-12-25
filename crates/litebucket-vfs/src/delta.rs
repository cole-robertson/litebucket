//! Delta runs: cheap opens over a long `ltx/` tail, without rewriting 16 MB chunks for a few pages.
//!
//! The commit frames above `snapshot_txid` stay the only source of truth. Nothing here deletes or
//! rolls them up, so fencing (`If-None-Match: *` on the next txid) is what it always was.
//!
//! A *delta run* is one immutable object with the newest version of every page changed in
//! `[min_txid, max_txid]`. `manifest.json` names the live runs, so an open reads a few of them
//! instead of every frame. They are only a shortcut: a reader that doesn't know them (an older
//! release), can't use them (a PITR pin inside a run) or finds one missing replays the frames and
//! gets the same database.
//!
//! The tail is bounded by folding it into the base chunks, as every compaction used to, once
//! [`DeltaLimits`] says a fold is worth its upload.

use super::*;

/// One immutable merged run named by [`SnapshotManifest::delta_runs`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeltaRun {
    pub key: String,
    pub min_txid: u64,
    pub max_txid: u64,
    /// Pages in the run, so an open can fetch header and index in one Range GET of known length.
    pub pages: u32,
}

/// When automatic compaction folds the tail into the base chunks instead of adding a delta run.
/// Explicit compaction (`litebucket compact`, `PRAGMA litebucket_compact`, `promote`) always folds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeltaLimits {
    /// `false` folds every time, as releases before delta runs did.
    pub enabled: bool,
    /// Always fold when that uploads no more than this many bytes.
    pub min_fold_bytes: u64,
    /// Fold when the changed pages reach `1 / fold_share` of the pages a fold would upload.
    pub fold_share: u64,
    /// Fold when the tail reaches this many frames...
    pub min_tail_frames: u64,
    /// ...or this many per chunk the fold would rewrite, whichever is more.
    pub tail_frames_per_chunk: u64,
    /// Fold when the base is older than this, so rows deleted long ago leave the bucket.
    pub max_base_age_secs: u64,
    /// Between folds, collect garbage once per this many frames of tail.
    pub collect_every_txids: u64,
}

impl Default for DeltaLimits {
    fn default() -> Self {
        static ENABLED: OnceLock<bool> = OnceLock::new();
        Self {
            enabled: *ENABLED.get_or_init(|| {
                env_non_empty("LITEBUCKET_DELTA_COMPACTION").is_none_or(|v| is_truthy_flag(&v))
            }),
            min_fold_bytes: 1024 * 1024,
            fold_share: 4,
            min_tail_frames: 2_048,
            tail_frames_per_chunk: 16,
            max_base_age_secs: 86_400,
            collect_every_txids: 256,
        }
    }
}

/// Largest run, in pages (64 MB of 4 KB pages): bounds the memory of one merge.
const MAX_RUN_PAGES: usize = 16_384;
/// Most pages all runs together may hold before a fold.
const MAX_DELTA_PAGES: usize = 65_536;
/// Longest tail, however many chunks a fold would rewrite: a release without delta runs replays all
/// of it to open the database.
const MAX_TAIL_FRAMES: u64 = 32_768;
/// Most runs a manifest names, so a cold open reads them all in one wave.
pub(super) const MAX_RUNS: usize = 8;
/// How long a replaced run stays for readers that opened with it.
pub(super) const RUN_GRACE_SECS: i64 = 3_600;
/// Replaying more frames than this is slower than reloading from a manifest that covers them.
pub(super) const MAX_REPLAY_FRAMES: usize = 64;
/// An open reads a run whole up to this size, so its pages are warm...
const WARM_RUN_BYTES: u64 = 64 * 1024;
/// ...and only this many of its first pages (page 1 leads) when it is larger.
const WARM_RUN_PAGES: u64 = 4;

impl SnapshotManifest {
    /// The leading delta runs that extend this base without a gap, up to `pin`.
    pub(crate) fn usable_delta_runs(&self, pin: Option<u64>) -> &[DeltaRun] {
        let mut end = self.snapshot_txid;
        let mut n = 0;
        if !self.chunks.is_empty() {
            for r in &self.delta_runs {
                if Some(r.min_txid) != end.checked_add(1)
                    || r.max_txid < r.min_txid
                    || pin.is_some_and(|p| r.max_txid > p)
                {
                    break;
                }
                end = r.max_txid;
                n += 1;
            }
        }
        &self.delta_runs[..n]
    }

    /// Newest txid an open can reach from the base and its delta runs, without reading a frame.
    pub fn compacted_txid(&self) -> u64 {
        self.usable_delta_runs(None)
            .last()
            .map_or(self.snapshot_txid, |r| r.max_txid)
    }

    /// Newest frame cleanup may touch. The last `retain_txids` compacted commits stay, and always
    /// the snapshot's own frame and every one above it: those are the only full record of the tail
    /// and the fence against a paused writer, whatever the delta runs cover.
    ///
    /// Counting from the snapshot instead would hold on to everything the last fold replaced until
    /// the next one, long after the window has moved past both.
    pub(super) fn gc_cutoff(&self, retain_txids: u64) -> u64 {
        self.compacted_txid()
            .saturating_sub(retain_txids.max(1))
            .min(self.snapshot_txid.saturating_sub(1))
    }
}

pub(super) fn validate_runs(
    manifest: &SnapshotManifest,
    snapshots_prefix: &str,
) -> Result<(), VfsError> {
    // Runs always live under the database's own prefix; branches copy them (`tail_copy_plan`).
    match manifest
        .delta_runs
        .iter()
        .find(|r| !is_safe_snapshot_object_key(&r.key, snapshots_prefix))
    {
        Some(r) => Err(VfsError::S3(S3Error::Config(format!(
            "manifest delta run key {:?} escapes prefix {snapshots_prefix:?}",
            r.key
        )))),
        None => Ok(()),
    }
}

/// A fetched run must be exactly the one the manifest describes.
pub(super) fn check_run(run: &DeltaRun, hdr: &LtxHeader) -> Result<(), VfsError> {
    if hdr.min_txid != run.min_txid
        || hdr.max_txid != run.max_txid
        || hdr.page_count != run.pages
        || hdr.is_chunk_commit()
        || hdr.is_snapshot()
    {
        return Err(VfsError::Ltx(LtxError::BadMagic));
    }
    Ok(())
}

/// Bytes an open reads from the front of a run: header, index and a few warm pages.
pub(super) fn open_bytes(run: &DeltaRun, slot_bytes: u64) -> u64 {
    let head = LTX_HEADER_SIZE as u64 + u64::from(run.pages) * 4;
    let whole = head + u64::from(run.pages) * slot_bytes;
    if whole <= WARM_RUN_BYTES {
        whole
    } else {
        whole.min(head + WARM_RUN_PAGES * slot_bytes)
    }
}

/// `d<created_ms>-<max_txid>-<min_txid>-<uniq>.ltx`. `max_txid` comes first because
/// [`parse_txid_from_key`], in this and older releases, takes the first 16-digit part: an older
/// release then collects a run only once its own fold has passed it.
fn run_key(prefix_slash: &str, created_ms: i64, min_txid: u64, max_txid: u64) -> String {
    let uniq = &uuid::Uuid::new_v4().simple().to_string()[..12];
    format!("{prefix_slash}snapshots/d{created_ms:012x}-{max_txid:016x}-{min_txid:016x}-{uniq}.ltx")
}

#[derive(Debug, Clone, Copy)]
pub(super) struct RunName {
    created_ms: i64,
    min_txid: u64,
    max_txid: u64,
}

pub(super) fn parse_run_key(key: &str) -> Option<RunName> {
    let mut parts = key
        .rsplit('/')
        .next()?
        .strip_suffix(".ltx")?
        .strip_prefix('d')?
        .split('-');
    let mut hex = || u64::from_str_radix(parts.next()?, 16).ok();
    let created = hex()?;
    let (max_txid, min_txid) = (hex()?, hex()?);
    Some(RunName {
        created_ms: i64::try_from(created).ok()?,
        min_txid,
        max_txid,
    })
}

/// Runs nothing names any more and that were replaced at least `grace_ms` ago. `seen` is every run
/// object under the prefix; `live` is the manifest that is current now.
///
/// A run is replaced by the first later run that covers it, or by the fold that passes it. Both
/// times are in the listing or the manifest, so this needs no extra request. A run no manifest
/// ever named (its writer crashed or lost the CAS) is covered the same way.
pub(super) fn retired_runs(
    mut seen: Vec<(RunName, String)>,
    live: &SnapshotManifest,
    now_ms: i64,
    grace_ms: i64,
) -> Vec<String> {
    let covered_to = live.compacted_txid();
    seen.sort_by_key(|(r, _)| (r.max_txid, r.created_ms));
    let mut replaced_ms: Vec<Option<i64>> = vec![None; seen.len()];
    let mut open: Vec<usize> = Vec::new();
    for i in 0..seen.len() {
        while let Some(&top) = open.last() {
            let (old, new) = (seen[top].0, seen[i].0);
            if new.min_txid > old.min_txid || new.max_txid == old.max_txid {
                break;
            }
            replaced_ms[top] = Some(new.created_ms);
            open.pop();
        }
        open.push(i);
    }
    seen.into_iter()
        .zip(replaced_ms)
        .filter(|((r, key), by_run)| {
            let by_fold = (r.max_txid <= live.snapshot_txid).then_some(live.updated_at_ms);
            r.max_txid <= covered_to
                && !live.delta_runs.iter().any(|l| l.key == *key)
                && [*by_run, by_fold]
                    .into_iter()
                    .flatten()
                    .min()
                    .is_some_and(|t| now_ms.saturating_sub(t) >= grace_ms)
        })
        .map(|((_, key), _)| key)
        .collect()
}

/// Whether the pages changed since the base are few enough to layer. `Ok` carries the number of
/// tail frames at which to fold anyway, `Err` the reason to fold now.
pub(super) fn plan(
    index: &PageIndex,
    page_size: usize,
    commit_pages: u32,
    chunk_pages: u32,
    limits: &DeltaLimits,
) -> Result<u64, &'static str> {
    if !limits.enabled {
        return Err("delta compaction is off");
    }
    if index.chunks().is_empty() || index.chunk_pages() != chunk_pages {
        return Err("no base with this chunk size");
    }
    let dirty = index.dirty_chunk_indices(commit_pages, chunk_pages);
    let fold_pages: u64 = dirty
        .iter()
        .map(|&c| u64::from(chunk_pages.min(commit_pages - c * chunk_pages)))
        .sum();
    if fold_pages * page_size as u64 <= limits.min_fold_bytes {
        return Err("a fold is small");
    }
    let changed = index.overlay_len();
    if changed as u64 * limits.fold_share >= fold_pages || changed >= MAX_DELTA_PAGES {
        return Err("enough pages changed");
    }
    Ok((limits.tail_frames_per_chunk * dirty.len() as u64)
        .min(MAX_TAIL_FRAMES)
        .max(limits.min_tail_frames))
}

pub(super) enum DeltaStep {
    /// `manifest` is live and names our new run. `collect`: garbage collection is due.
    Published {
        manifest: SnapshotManifest,
        collect: bool,
    },
    /// A peer folded or published first. Its manifest covers what matters; do nothing.
    Covered(SnapshotManifest),
    /// Fold instead. `runs_ok` is false when a run turned out missing or damaged, so the fold must
    /// read the frames.
    Fold { why: &'static str, runs_ok: bool },
}

fn fold(why: &'static str) -> Result<DeltaStep, VfsError> {
    Ok(DeltaStep::Fold { why, runs_ok: true })
}

/// Merge the frames committed since the last run (and older runs up to twice their size) into one
/// new run, then name it in `manifest.json` with the usual `If-Match` CAS.
///
/// Works only from immutable objects in the bucket, never from this process's caches. A crash
/// before the CAS leaves one object nobody names, which [`retired_runs`] collects.
pub(super) fn publish(
    s3: &Arc<dyn BlockingObjectStore>,
    prefix_slash: &str,
    txid: u64,
    key: Option<&EncryptionKey>,
    limits: &DeltaLimits,
    tail_limit: u64,
    mutants: VfsMutantHooks,
) -> Result<DeltaStep, VfsError> {
    let mkey = format!("{prefix_slash}manifest.json");
    let read_live = || -> Result<(SnapshotManifest, String), VfsError> {
        let obj = s3.get_object(&mkey)?;
        let m: SnapshotManifest = serde_json::from_slice(&obj.body).map_err(|e| {
            VfsError::S3(S3Error::Config(format!("invalid snapshot manifest: {e}")))
        })?;
        validate_snapshot_manifest(&m, prefix_slash, key.is_some())?;
        Ok((m, obj.etag))
    };
    let (mut base, mut etag) = match read_live() {
        Ok(v) => v,
        Err(VfsError::S3(S3Error::NotFound(_))) => return fold("no manifest"),
        Err(e) => return Err(e),
    };
    if base.chunks.is_empty() {
        return fold("no base chunks");
    }
    let from = base.compacted_txid();
    if from >= txid {
        return Ok(DeltaStep::Covered(base));
    }
    // A virtual branch starts with its parent's tail already merged: count from the fork.
    let tail_start = base
        .fork_txid
        .filter(|&f| f <= txid)
        .unwrap_or(0)
        .max(base.snapshot_txid);
    if txid - tail_start >= tail_limit {
        return fold("the tail is long");
    }
    let now_ms = Utc::now().timestamp_millis();
    let max_age_ms = i64::try_from(limits.max_base_age_secs.saturating_mul(1_000)).unwrap_or(i64::MAX);
    if now_ms.saturating_sub(base.updated_at_ms) >= max_age_ms {
        return fold("the base is old");
    }

    // 1. The frames since the last run.
    let ltx = format!("{prefix_slash}ltx/");
    let mut frames: Vec<(u64, ListedObject)> = s3
        .list_prefix_after(&ltx, Some(&format!("{ltx}{from:016x}.ltx")))?
        .into_iter()
        .filter_map(|o| Some((parse_txid_from_key(&o.key)?, o)))
        .filter(|(t, _)| *t > from && *t <= txid)
        .collect();
    frames.sort_by_key(|(t, _)| *t);
    let max_bytes = MAX_RUN_PAGES as u64 * u64::from(base.page_size);
    if frames.iter().map(|(_, o)| o.size).sum::<u64>() > max_bytes {
        return fold("too much changed at once");
    }
    let keys: Vec<String> = frames.iter().map(|(_, o)| o.key.clone()).collect();
    let mut parts: Vec<DecodedLtxFrame> = Vec::with_capacity(keys.len());
    let mut end = from;
    for ((t, _), obj) in frames.iter().zip(fetch_full_objects_batch(s3, &keys)?) {
        let hdr = LtxHeader::decode(&obj.body)?;
        if hdr.is_chunk_commit()
            || hdr.is_snapshot()
            || hdr.page_size != base.page_size
            || hdr.min_txid != end + 1
            || hdr.max_txid != *t
        {
            return fold("the tail can't be merged");
        }
        end = hdr.max_txid;
        parts.push(decode_ltx_pages_with_key(&obj.body, key)?);
    }
    if end != txid {
        return fold("the tail has a gap");
    }
    if mutants.delta_run_misses_newest_frame
        && let Some((_, pages)) = parts.last_mut()
    {
        pages.clear();
    }

    // 2. Older runs to merge in, newest first: each page is rewritten O(log n) times.
    let mut total = parts
        .iter()
        .flat_map(|(_, pages)| pages.iter().map(|(n, _)| *n))
        .collect::<HashSet<_>>()
        .len();
    let mut runs = base.usable_delta_runs(None).to_vec();
    let mut absorbed = Vec::new();
    while let Some(prev) = runs.last() {
        let n = prev.pages as usize;
        if total + n > MAX_RUN_PAGES || (n > total * 2 && runs.len() < MAX_RUNS) {
            break;
        }
        total += n;
        absorbed.extend(runs.pop());
    }
    if total > MAX_RUN_PAGES || runs.len() >= MAX_RUNS {
        return fold("the runs are full");
    }
    absorbed.reverse();
    let keys: Vec<String> = absorbed.iter().map(|r| r.key.clone()).collect();
    let mut older = Vec::with_capacity(parts.len() + keys.len());
    let bad_run = |why| Ok(DeltaStep::Fold { why, runs_ok: false });
    match fetch_full_objects_batch(s3, &keys) {
        Ok(objs) => {
            for (run, obj) in absorbed.iter().zip(objs) {
                match decode_ltx_pages_with_key(&obj.body, key) {
                    Ok(part) if check_run(run, &part.0).is_ok() => older.push(part),
                    _ => return bad_run("a delta run is damaged"),
                }
            }
        }
        Err(VfsError::S3(S3Error::NotFound(_))) => return bad_run("a delta run is missing"),
        Err(e) => return Err(e),
    }
    older.append(&mut parts);

    // 3. Replay them in txid order, truncating as a reader would.
    let min_txid = older[0].0.min_txid;
    let mut pages: BTreeMap<u32, Vec<u8>> = BTreeMap::new();
    let (mut smallest, mut commit_pages, mut timestamp_ms) = (u32::MAX, 0, 0);
    for (hdr, part) in older {
        pages.extend(part);
        pages.split_off(&hdr.commit_pages.saturating_add(1));
        smallest = smallest.min(hdr.commit_pages);
        commit_pages = hdr.commit_pages;
        timestamp_ms = hdr.timestamp_ms;
    }
    // The database shrank to `smallest` and grew back. Whatever the base holds above that is dead,
    // so the run says so for every page nobody wrote since.
    if (commit_pages - smallest) as usize > MAX_RUN_PAGES {
        return fold("the database shrank and grew");
    }
    for pgno in smallest + 1..=commit_pages {
        pages
            .entry(pgno)
            .or_insert_with(|| vec![0; base.page_size as usize]);
    }

    // 4. Durable first, then named.
    let body = encode_ltx_with_key(
        LTX_FLAG_INCREMENTAL,
        base.page_size,
        commit_pages,
        min_txid,
        txid,
        timestamp_ms,
        &pages,
        key,
    )?;
    let run = DeltaRun {
        key: run_key(prefix_slash, now_ms, min_txid, txid),
        min_txid,
        max_txid: txid,
        pages: pages.len() as u32,
    };
    s3.put_if_none_match(&run.key, body)?;
    runs.push(run.clone());
    let tail_mark = |t: u64| (t - base.snapshot_txid) / limits.collect_every_txids.max(1);
    let collect = tail_mark(txid) > tail_mark(from);
    for _ in 0..4 {
        let mut next = base.clone();
        next.delta_runs = runs.clone();
        let err = match s3.put_if_match(&mkey, serde_json::to_vec(&next).unwrap(), &etag) {
            Ok(_) => return Ok(DeltaStep::Published { manifest: next, collect }),
            Err(e) => e,
        };
        let Ok((live, live_etag)) = read_live() else {
            return Err(VfsError::S3(err));
        };
        if live.delta_runs.contains(&run) {
            // The response was lost, the PUT was not.
            return Ok(DeltaStep::Published { manifest: live, collect });
        }
        if !matches!(err, S3Error::PreconditionFailed(_)) {
            return Err(VfsError::S3(err));
        }
        if live.snapshot_txid != base.snapshot_txid || live.delta_runs != base.delta_runs {
            return Ok(DeltaStep::Covered(live));
        }
        // Only the hot list, TTL or wrapped key changed: keep the change and try again.
        (base, etag) = (live, live_etag);
    }
    Err(VfsError::Fenced)
}

/// Objects that rebuild `(snapshot_txid, up_to]` on a copy of `manifest`'s base: the live runs, then
/// the frames after them.
pub(crate) struct TailObject {
    pub src_key: String,
    /// Name under the copy's `ltx/`. A run is stored as a merged frame, which every release reads.
    pub file_name: String,
    pub max_txid: u64,
    pub header: LtxHeader,
}

/// Plan a copy of the tail for a branch, clone or preview, in a few objects however long it is.
/// The copy starts at the source's head, so no paused writer can hold a txid inside a merged frame.
pub(crate) fn tail_copy_plan(
    store: &Arc<dyn BlockingObjectStore>,
    src_ps: &str,
    manifest: &SnapshotManifest,
    up_to: Option<u64>,
) -> Result<Vec<TailObject>, VfsError> {
    let header = |key: &str| -> Result<LtxHeader, VfsError> {
        let head = store.get_range(key, 0, (LTX_HEADER_SIZE - 1) as u64)?;
        Ok(LtxHeader::decode(&head)?)
    };
    let mut out = Vec::new();
    for run in manifest.usable_delta_runs(up_to) {
        match header(&run.key) {
            Ok(hdr) if check_run(run, &hdr).is_ok() => out.push(TailObject {
                src_key: run.key.clone(),
                file_name: format!("{0:016x}-l1-{0:016x}.ltx", run.max_txid),
                max_txid: run.max_txid,
                header: hdr,
            }),
            // Damaged or missing: the frames say the same.
            _ => {
                out.clear();
                break;
            }
        }
    }
    let from = out.last().map_or(manifest.snapshot_txid, |o| o.max_txid);
    let ltx = format!("{src_ps}ltx/");
    let mut frames: Vec<(u64, String)> = store
        .list_prefix_after(&ltx, Some(&format!("{ltx}{from:016x}.ltx")))?
        .into_iter()
        .filter_map(|o| Some((parse_txid_from_key(&o.key)?, o.key)))
        .filter(|(t, _)| *t > from && up_to.is_none_or(|u| *t <= u))
        .collect();
    frames.sort();
    for (max_txid, src_key) in frames {
        out.push(TailObject {
            header: header(&src_key)?,
            file_name: src_key.rsplit('/').next().unwrap_or("frame.ltx").to_string(),
            src_key,
            max_txid,
        });
    }
    Ok(out)
}

/// Check that every run says exactly what its frames say, page by page. `frames` are the verified
/// `(txid, key)` pairs of `ltx/` in order. Encrypted runs need the key and are skipped without it.
pub(super) fn verify_runs(
    s3: &Arc<dyn BlockingObjectStore>,
    runs: &[DeltaRun],
    frames: &[(u64, String)],
    key: Option<&EncryptionKey>,
) -> Result<(), VfsError> {
    let bad = |run: &DeltaRun, what: &str| {
        VfsError::S3(S3Error::Config(format!("delta run {}: {what}", run.key)))
    };
    for run in runs {
        let raw = s3.get_object(&run.key)?;
        let (hdr, _) = verify_full_ltx(&raw.body)?;
        check_run(run, &hdr).map_err(|_| bad(run, "header does not match the manifest"))?;
        if hdr.is_encrypted() && key.is_none() {
            continue;
        }
        let mut expected: BTreeMap<u32, u64> = BTreeMap::new();
        let mut commit_pages = 0;
        let covered: Vec<String> = frames
            .iter()
            .filter(|(t, _)| (run.min_txid..=run.max_txid).contains(t))
            .map(|(_, k)| k.clone())
            .collect();
        for batch in covered.chunks(64) {
            for raw in fetch_full_objects_batch(s3, batch)? {
                let (hdr, pages) = decode_ltx_pages_with_key(&raw.body, key)?;
                expected.extend(pages.iter().map(|(n, p)| (*n, page_checksum(*n, p))));
                expected.split_off(&hdr.commit_pages.saturating_add(1));
                commit_pages = hdr.commit_pages;
            }
        }
        let (_, pages) = decode_ltx_pages_with_key(&raw.body, key)?;
        let zero = vec![0u8; hdr.page_size as usize];
        for (n, page) in &pages {
            let want = expected.remove(n).unwrap_or_else(|| page_checksum(*n, &zero));
            if page_checksum(*n, page) != want {
                return Err(bad(run, &format!("page {n} differs from its newest frame")));
            }
        }
        if !expected.is_empty() || hdr.commit_pages != commit_pages {
            return Err(bad(run, "pages of its frames are missing"));
        }
    }
    Ok(())
}

/// A key to fetch, and how many bytes to read from its front when that is known.
type FrameItem = (String, Option<u64>);

/// Everything in `ltx/` after `resume`, with headers, for an open whose first listing page ended
/// early. Frame names are consecutive, so the likely next ones are read while the listing runs: a
/// long tail costs no extra round trip. The listing alone decides which frames exist.
pub(super) fn fetch_late_frames(
    s3: &Arc<dyn BlockingObjectStore>,
    ltx_prefix: &str,
    resume: &str,
    pin: Option<u64>,
) -> Result<(Vec<FrameItem>, Vec<FetchedLtxEntry>), VfsError> {
    const GUESSES: u64 = 16;
    let after = parse_txid_from_key(resume).unwrap_or(0);
    let guesses: Vec<String> = (1..=GUESSES)
        .map(|i| format!("{ltx_prefix}{:016x}.ltx", after.saturating_add(i)))
        .collect();
    let (listed, mut guessed) = std::thread::scope(|s| {
        let gets: Vec<_> = guesses
            .iter()
            .map(|k| s.spawn(move || fetch_ltx_entry_store(s3.as_ref(), k, Some(WARM_RUN_BYTES))))
            .collect();
        let listed = s3.list_prefix_after(ltx_prefix, Some(resume));
        let got: HashMap<String, FetchedLtxEntry> = guesses
            .iter()
            .cloned()
            .zip(gets)
            .filter_map(|(k, h)| Some((k, h.join().expect("frame guess thread panicked").ok()?)))
            .collect();
        (listed, got)
    });
    let mut items: Vec<(u64, String, Option<u64>)> = listed?
        .into_iter()
        .filter_map(|o| {
            let inline = (o.size > 0 && o.size <= INLINE_LTX_MAX_BYTES).then_some(o.size);
            Some((parse_txid_from_key(&o.key)?, o.key, inline))
        })
        .filter(|(t, _, _)| *t > after && pin.is_none_or(|p| *t <= p))
        .collect();
    items.sort();
    let items: Vec<FrameItem> = items.into_iter().map(|(_, k, sz)| (k, sz)).collect();
    let missing: Vec<FrameItem> = items
        .iter()
        .filter(|(k, _)| !guessed.contains_key(k))
        .cloned()
        .collect();
    let mut rest = fetch_ltx_entries_batch(s3, &missing)?.into_iter();
    let fetched = items
        .iter()
        .map(|(k, size)| match guessed.remove(k) {
            // A partial body may warm pages, but not pass for a whole chunk-commit manifest.
            Some((hdr, pgnos, body)) => {
                let whole = body.as_ref().is_some_and(|b| Some(b.len() as u64) == *size);
                let keep = whole || !hdr.is_chunk_commit();
                (hdr, pgnos, body.filter(|_| keep))
            }
            None => rest.next().expect("one entry per missing frame"),
        })
        .collect();
    Ok((items, fetched))
}

#[cfg(test)]
#[path = "delta_tests.rs"]
mod tests;
