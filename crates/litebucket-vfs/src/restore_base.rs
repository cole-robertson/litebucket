//! Old snapshots, so that every commit in the retention window can be restored.
//!
//! Restoring a commit takes a snapshot from before it and every commit after that snapshot. A compaction
//! replaces the only snapshot, so the list of its chunks is kept as `snapshots/base-<txid>.manifest`.
//! Cleanup keeps the newest one from before the window, its chunks, and everything after it.

use std::collections::{BTreeSet, HashSet};

use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error};

use crate::ltx::{LTX_HEADER_SIZE, LtxHeader};
use crate::vfs::{SnapshotManifest, VfsError, validate_snapshot_manifest};

pub(crate) fn key(prefix_slash: &str, txid: u64) -> String {
    format!("{prefix_slash}snapshots/base-{txid:016x}.manifest")
}

pub(crate) fn txids(objects: &[ListedObject]) -> BTreeSet<u64> {
    let txid = |o: &ListedObject| {
        let name = o.key.rsplit('/').next()?.strip_prefix("base-")?.strip_suffix(".manifest")?;
        u64::from_str_radix(name, 16).ok()
    };
    objects.iter().filter_map(txid).collect()
}

/// Call this before `manifest.json`, which is `live`, is replaced by a newer snapshot.
pub(crate) fn keep(s3: &dyn BlockingObjectStore, manifest_key: &str, live: &ObjectData) -> Result<(), S3Error> {
    let (Some(prefix_slash), Ok(mut old)) =
        (manifest_key.strip_suffix("manifest.json"), serde_json::from_slice::<SnapshotManifest>(&live.body))
    else {
        return Ok(());
    };
    if old.chunks.is_empty() {
        return Ok(());
    }
    // The manifest says when its compaction ended. That can be long after its last commit, which is what somebody means
    // who asks for a time.
    if let Ok(raw) = s3.get_range(&format!("{prefix_slash}ltx/{:016x}.ltx", old.snapshot_txid), 0, LTX_HEADER_SIZE as u64 - 1)
        && let Ok(commit) = LtxHeader::decode(&raw)
    {
        old.updated_at_ms = commit.timestamp_ms;
    }
    // The live manifest has the current one. This copy would still open with a key that `rekey` retired.
    old.wrapped_dek = None;
    // Only make an open faster.
    old.inline_chunk_b64 = None;
    old.hot_page_ranges.clear();
    old.boot_pack_key = None;
    match s3.put_if_none_match(&key(prefix_slash, old.snapshot_txid), serde_json::to_vec(&old)?) {
        Ok(_) | Err(S3Error::PreconditionFailed(_)) => Ok(()),
        Err(e) => Err(e),
    }
}

/// The [`LtxHeader::tag`] of a commit that the current snapshot is too far ahead to name. The first kept one that has it still does.
/// `None`: nobody can tell. A version that doesn't name them has made that snapshot, or no snapshot from back then was kept.
pub(crate) fn tag_of(s3: &dyn BlockingObjectStore, manifest_key: &str, txid: u64) -> Result<Option<u64>, S3Error> {
    let Some(prefix_slash) = manifest_key.strip_suffix("manifest.json") else { return Ok(None) };
    let kept = txids(&s3.list_prefix(&format!("{prefix_slash}snapshots/"))?);
    let Some(&first) = kept.range(txid..).next() else { return Ok(None) };
    match s3.get_object(&key(prefix_slash, first)) {
        Ok(obj) => Ok(serde_json::from_slice::<SnapshotManifest>(&obj.body)?.tag_of(txid)),
        Err(S3Error::NotFound(_)) => Ok(None),
        Err(e) => Err(e),
    }
}

/// The kept snapshots of a database.
pub(crate) struct Bases {
    txids: BTreeSet<u64>,
    present: HashSet<String>,
    /// Whose chunks are in `present` as well.
    parents: HashSet<String>,
}

impl Bases {
    pub fn new(snapshots: &[ListedObject]) -> Self {
        let present = snapshots.iter().map(|o| o.key.clone()).collect();
        Self { txids: txids(snapshots), present, parents: HashSet::new() }
    }

    /// The newest one in `from..=to`. Versions before this list existed delete chunks that it needs, so one
    /// that has lost any is passed over.
    pub fn newest(
        &mut self,
        s3: &dyn BlockingObjectStore,
        prefix_slash: &str,
        from: u64,
        to: u64,
    ) -> Result<Option<SnapshotManifest>, VfsError> {
        while from <= to && let Some(&txid) = self.txids.range(from..=to).next_back() {
            if let Some(base) = self.whole(s3, prefix_slash, txid)? {
                return Ok(Some(base));
            }
        }
        Ok(None)
    }

    pub fn oldest(
        &mut self,
        s3: &dyn BlockingObjectStore,
        prefix_slash: &str,
    ) -> Result<Option<SnapshotManifest>, VfsError> {
        while let Some(&txid) = self.txids.first() {
            if let Some(base) = self.whole(s3, prefix_slash, txid)? {
                return Ok(Some(base));
            }
        }
        Ok(None)
    }

    /// Forgets the one at `txid` if it has lost any chunk.
    fn whole(
        &mut self,
        s3: &dyn BlockingObjectStore,
        prefix_slash: &str,
        txid: u64,
    ) -> Result<Option<SnapshotManifest>, VfsError> {
        let list = match s3.get_object(&key(prefix_slash, txid)) {
            Err(S3Error::NotFound(_)) => {
                self.txids.remove(&txid); // a cleanup was faster
                return Ok(None);
            }
            list => list?,
        };
        let base: SnapshotManifest = serde_json::from_slice(&list.body).map_err(S3Error::Json)?;
        // A branch also uses chunks of its parents, which may be gone.
        for (owner, _) in base.chunks.iter().filter_map(|c| c.key.rsplit_once("snapshots/")) {
            if owner != prefix_slash && self.parents.insert(owner.into()) {
                self.present.extend(s3.list_prefix(&format!("{owner}snapshots/"))?.into_iter().map(|o| o.key));
            }
        }
        if base.chunks.iter().all(|c| self.present.contains(&c.key)) {
            return Ok(Some(base));
        }
        self.txids.remove(&txid);
        Ok(None)
    }

    pub fn after(&self, txid: u64) -> Option<u64> {
        self.txids.range(txid + 1..).next().copied()
    }
}

/// Which txids are there without a gap.
///
/// Cleanup deletes commits only up to a snapshot that it keeps. A commit that failed can leave its upload at a
/// number that is free again, and even look like a whole version. But then the ones between it and the next
/// snapshot are gone. So without a snapshot before it, a commit counts only if everything up to the next
/// snapshot is there.
pub(crate) struct Runs(Vec<(u64, u64)>);

impl Runs {
    pub fn new(mut spans: Vec<(u64, u64)>) -> Self {
        spans.sort_unstable();
        let mut runs: Vec<(u64, u64)> = Vec::new();
        for (min, max) in spans {
            match runs.last_mut() {
                Some(run) if min <= run.1.saturating_add(1) => run.1 = run.1.max(max),
                _ => runs.push((min, max)),
            }
        }
        Self(runs)
    }

    pub fn joins(&self, from: u64, to: u64) -> bool {
        self.0.iter().any(|run| run.0 <= from && to <= run.1)
    }
}

/// The newest one at or before `txid`, and the txid of the next one after it.
pub(crate) fn find(
    s3: &dyn BlockingObjectStore,
    prefix_slash: &str,
    txid: u64,
    require_encrypted: bool,
) -> Result<(Option<SnapshotManifest>, Option<u64>), VfsError> {
    let mut bases = Bases::new(&s3.list_prefix(&format!("{prefix_slash}snapshots/"))?);
    let base = bases.newest(s3, prefix_slash, 0, txid)?;
    if let Some(base) = &base {
        validate_snapshot_manifest(base, prefix_slash, require_encrypted)?;
    }
    Ok((base, bases.after(txid)))
}

/// What cleanup may delete: commits up to `floor`, and chunks up to `floor` that are not in `chunks`.
pub(crate) struct Floor {
    pub txid: u64,
    chunks: HashSet<String>,
    pub stale: Vec<String>,
}

impl Floor {
    pub fn all_before(prefix_slash: &str, snapshots: &[ListedObject], txid: u64) -> Self {
        let stale = txids(snapshots).range(..txid).map(|t| key(prefix_slash, *t)).collect();
        Self { txid: txid.saturating_sub(1), chunks: HashSet::new(), stale }
    }

    /// `expired` is the newest commit that is older than the window. A restore to the start of the window
    /// needs it.
    pub fn new(
        s3: &dyn BlockingObjectStore,
        prefix_slash: &str,
        snapshots: &[ListedObject],
        live: &SnapshotManifest,
        expired: Option<u64>,
        whole: impl FnOnce() -> Result<bool, VfsError>,
    ) -> Result<Self, VfsError> {
        let nothing = Self { txid: 0, chunks: HashSet::new(), stale: Vec::new() };
        let Some(expired) = expired else { return Ok(nothing) };
        let bases = txids(snapshots);
        let base = if live.snapshot_txid <= expired {
            Some(live.clone())
        } else {
            Bases::new(snapshots).newest(s3, prefix_slash, 0, expired)?
        };
        let Some(base) = base else {
            if whole()? {
                return Ok(nothing); // every commit is still there
            }
            // An older version has cut the history, or a slow cleanup has just uploaded something from before
            // it. A kept snapshot can use chunks from before `expired`, and then the oldest one has them too.
            let oldest = Bases::new(snapshots).oldest(s3, prefix_slash)?;
            let chunks = oldest.into_iter().flat_map(|b| b.chunks).map(|c| c.key).collect();
            return Ok(Self { txid: expired, chunks, ..nothing });
        };
        Ok(Self {
            txid: base.snapshot_txid,
            chunks: base.chunks.into_iter().map(|c| c.key).collect(),
            stale: bases.range(..base.snapshot_txid).map(|t| key(prefix_slash, *t)).collect(),
        })
    }

    pub fn needs_chunk(&self, txid: u64, key: &str) -> bool {
        txid > self.txid || self.chunks.contains(key)
    }
}
