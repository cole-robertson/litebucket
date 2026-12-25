//! Old snapshots, kept so that every point inside the retention window can be restored.
//!
//! Restoring a point takes a full snapshot from at or before it, and every commit in between. A
//! compaction replaces the only snapshot there is, so [`replace_manifest`] first saves the manifest it
//! replaces as `snapshots/base-{txid}.manifest`. That is a list of chunks, not a copy of the data.
//!
//! - **Restore** starts from the newest base at or before the point ([`Bases::newest_complete`]) and
//!   follows the commits from there ([`chain`]). If either has a hole, it is an error.
//! - **Cleanup** keeps the newest base from before the window, everything after it, and every chunk that
//!   a base it keeps names ([`Bases::floor`], [`Bases::objects_since`]).
//!
//! Releases without this module ignore the files: their cleanup only looks at `.ltx` and `.lbp` names.
//! They sit in `snapshots/`, which `push --force`, `clone --force` and `shred` of any release empty, so
//! a base never outlives its database.

use std::cell::RefCell;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error};

use crate::vfs::{
    SnapshotManifest, VfsError, fetch_full_objects_batch, release_retired_branch_pins,
    validate_snapshot_manifest,
};

/// Cleanup reads every base it keeps, so it waits until it can drop one for every this many kept.
/// That makes about this many reads per compaction, however long the window is.
const KEPT_PER_STALE: usize = 8;

fn base_key(prefix_slash: &str, txid: u64) -> String {
    format!("{prefix_slash}snapshots/base-{txid:016x}.manifest")
}

fn base_txid(key: &str) -> Option<u64> {
    let hex = key.rsplit('/').next()?.strip_prefix("base-")?.strip_suffix(".manifest")?;
    u64::from_str_radix(hex, 16).ok()
}

fn parse(body: &[u8]) -> Result<SnapshotManifest, S3Error> {
    Ok(serde_json::from_slice(body)?)
}

/// The objects that hold the pages of `m`.
fn objects(m: &SnapshotManifest) -> impl Iterator<Item = &str> {
    let legacy = Some(m.snapshot_key.as_str()).filter(|k| m.chunks.is_empty() && !k.is_empty());
    m.chunks.iter().map(|c| c.key.as_str()).chain(legacy)
}

/// Replace `manifest.json`, last read as `live`, with a snapshot of a later txid. Every such swap must
/// go through here: whatever it replaces is what older points are restored from.
pub(crate) fn replace_manifest(
    s3: &Arc<dyn BlockingObjectStore>,
    prefix_slash: &str,
    live: &ObjectData,
    new: &SnapshotManifest,
) -> Result<String, S3Error> {
    let mut new = new.clone();
    let mut old_parents = Vec::new();
    if let Ok(old) = parse(&live.body) {
        save(s3.as_ref(), prefix_slash, &old)?;
        // A branch keeps its parent's chunks alive by naming the parent. Its bases may still need them
        // after its newest snapshot no longer does.
        let unnamed: Vec<&String> =
            old.parent_prefixes.iter().filter(|p| !new.parent_prefixes.contains(p)).collect();
        if !unnamed.is_empty() {
            let needed = Bases::list(s3, prefix_slash)?.objects_since(0)?;
            for parent in unnamed {
                let dir = format!("{}/snapshots/", parent.trim_matches('/'));
                if needed.iter().any(|k| k.starts_with(&dir)) {
                    new.parent_prefixes.push(parent.clone());
                }
            }
        }
        old_parents = old.parent_prefixes;
    }
    let body = serde_json::to_vec(&new).expect("manifest serializes");
    let etag = s3.put_if_match(&format!("{prefix_slash}manifest.json"), body, &live.etag)?;
    release_retired_branch_pins(s3.as_ref(), prefix_slash, &old_parents, &new.parent_prefixes);
    Ok(etag)
}

fn save(s3: &dyn BlockingObjectStore, prefix_slash: &str, live: &SnapshotManifest) -> Result<(), S3Error> {
    if objects(live).next().is_none() {
        return Ok(());
    }
    let mut base = live.clone();
    // These only make an open of the newest state faster.
    base.inline_chunk_b64 = None;
    base.hot_page_ranges.clear();
    base.boot_pack_key = None;
    let key = base_key(prefix_slash, base.snapshot_txid);
    let body = serde_json::to_vec(&base).expect("manifest serializes");
    match s3.put_if_none_match(&key, body.clone()) {
        Err(S3Error::PreconditionFailed(_)) => {}
        res => return res.map(drop),
    }
    // Normally an earlier try of this same swap. But a process that was still busy with a database that
    // has since been overwritten can leave one of that database here.
    let there = s3.get_object(&key)?;
    if parse(&there.body).is_ok_and(|b| objects(&b).eq(objects(&base))) {
        return Ok(());
    }
    s3.put_if_match(&key, body, &there.etag).map(drop)
}

/// The bases of one database, from a listing of its `snapshots/`.
pub(crate) struct Bases<'a> {
    s3: &'a Arc<dyn BlockingObjectStore>,
    prefix_slash: &'a str,
    txids: BTreeSet<u64>,
    /// What exists, per `snapshots/` folder. Those of a branch's parents are listed when needed.
    existing: RefCell<HashMap<String, HashSet<String>>>,
}

impl<'a> Bases<'a> {
    pub fn list(s3: &'a Arc<dyn BlockingObjectStore>, prefix_slash: &'a str) -> Result<Self, S3Error> {
        Ok(Self::new(s3, prefix_slash, &s3.list_prefix(&format!("{prefix_slash}snapshots/"))?))
    }

    pub fn new(s3: &'a Arc<dyn BlockingObjectStore>, prefix_slash: &'a str, listing: &[ListedObject]) -> Self {
        let existing = listing.iter().map(|o| o.key.clone()).collect();
        Self {
            s3,
            prefix_slash,
            txids: listing.iter().filter_map(|o| base_txid(&o.key)).collect(),
            existing: RefCell::new(HashMap::from([(format!("{prefix_slash}snapshots/"), existing)])),
        }
    }

    pub fn oldest(&self) -> Option<u64> {
        self.txids.first().copied()
    }

    /// Whether every object that holds pages of `m` still exists.
    pub fn is_complete(&self, m: &SnapshotManifest) -> Result<bool, S3Error> {
        let mut existing = self.existing.borrow_mut();
        for key in objects(m) {
            let dir = &key[..key.rfind('/').map_or(0, |i| i + 1)];
            if !existing.contains_key(dir) {
                let keys = self.s3.list_prefix(dir)?.into_iter().map(|o| o.key).collect();
                existing.insert(dir.to_string(), keys);
            }
            if !existing[dir].contains(key) {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// The newest base at or before `txid` that has all of its chunks.
    pub fn newest_complete(
        &self,
        txid: u64,
        require_encrypted: bool,
    ) -> Result<Option<SnapshotManifest>, VfsError> {
        for &t in self.txids.range(..=txid).rev() {
            let base = match self.s3.get_object(&base_key(self.prefix_slash, t)) {
                Ok(obj) => parse(&obj.body)?,
                Err(S3Error::NotFound(_)) => continue,
                Err(e) => return Err(e.into()),
            };
            if base.snapshot_txid != t {
                return Err(S3Error::Config(format!("base {t} is of txid {}", base.snapshot_txid)).into());
            }
            validate_snapshot_manifest(&base, self.prefix_slash, require_encrypted)?;
            if self.is_complete(&base)? {
                return Ok(Some(base));
            }
        }
        Ok(None)
    }

    /// The snapshot that the oldest point still to be kept, `needed`, is restored from. Nothing after it
    /// may go. `None` if there is none, or if it is too early to clean up again.
    pub fn floor(&self, live: &SnapshotManifest, needed: u64) -> Result<Option<SnapshotManifest>, VfsError> {
        if live.snapshot_txid <= needed && objects(live).next().is_some() {
            return Ok(Some(live.clone()));
        }
        let Some(newest) = self.txids.range(..=needed).next_back() else { return Ok(None) };
        let stale = self.txids.range(..newest).count();
        let kept = self.txids.len() - stale;
        if kept > KEPT_PER_STALE && stale * KEPT_PER_STALE < kept {
            return Ok(None);
        }
        self.newest_complete(needed, false)
    }

    pub fn keys_before(&self, txid: u64) -> Vec<String> {
        self.txids.range(..txid).map(|t| base_key(self.prefix_slash, *t)).collect()
    }

    /// Every base at or after `txid`. An error if one of them can't be read.
    pub fn read_since(&self, txid: u64) -> Result<Vec<SnapshotManifest>, S3Error> {
        let keys: Vec<String> = self.txids.range(txid..).map(|t| base_key(self.prefix_slash, *t)).collect();
        let bases = fetch_full_objects_batch(self.s3, &keys).map_err(|e| match e {
            VfsError::S3(e) => e,
            e => S3Error::Config(e.to_string()),
        })?;
        bases.iter().map(|obj| parse(&obj.body)).collect()
    }

    /// Every object that a base at or after `txid` needs.
    pub fn objects_since(&self, txid: u64) -> Result<HashSet<String>, S3Error> {
        let bases = self.read_since(txid)?;
        Ok(bases.iter().flat_map(|b| objects(b).map(str::to_string)).collect())
    }
}

/// One object in `ltx/`: the commits `min..=max`, or, if `full`, the whole database at `max`.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Frame {
    pub min: u64,
    pub max: u64,
    pub full: bool,
}

/// The frames that lead from the database at `base` (0: from nothing) to exactly `txid`, as indices into
/// `frames`. If there is no such chain, the last point before `txid` that can be reached.
///
/// Frames may overlap: a merged one stays next to its sources until they are deleted. A merged frame has
/// the last version of every page that changed in it, so it leads to `max` from any point inside it too.
pub(crate) fn chain(base: u64, txid: u64, frames: &[Frame]) -> Result<Vec<usize>, u64> {
    let first = |f: &Frame| if f.full { 0 } else { f.min };
    let mut by_min: Vec<usize> = (0..frames.len()).filter(|&i| frames[i].max <= txid).collect();
    by_min.sort_by_key(|&i| first(&frames[i]));
    let mut next = by_min.into_iter().peekable();
    let mut furthest: Option<usize> = None;
    let (mut at, mut used) = (base, Vec::new());
    while at < txid {
        while let Some(i) = next.next_if(|&i| first(&frames[i]) <= at + 1) {
            if furthest.is_none_or(|f| frames[f].max < frames[i].max) {
                furthest = Some(i);
            }
        }
        match furthest {
            Some(i) if frames[i].max > at => {
                used.push(i);
                at = frames[i].max;
            }
            _ => return Err(at),
        }
    }
    if at == txid { Ok(used) } else { Err(at) }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn f(min: u64, max: u64) -> Frame {
        Frame { min, max, full: false }
    }

    #[test]
    fn chain_reaches_exactly_the_point_or_says_how_far_it_got() {
        let single: Vec<Frame> = (1..=9).map(|t| f(t, t)).collect();
        assert_eq!(chain(0, 3, &single), Ok(vec![0, 1, 2]));
        assert_eq!(chain(7, 9, &single), Ok(vec![7, 8]));
        assert_eq!(chain(5, 5, &single), Ok(vec![]));
        assert_eq!(chain(0, 12, &single), Err(9), "newer than the newest");

        let hole = [f(4, 4), f(5, 5), f(7, 7), f(8, 8)];
        assert_eq!(chain(3, 5, &hole), Ok(vec![0, 1]));
        assert_eq!(chain(3, 8, &hole), Err(5));
        assert_eq!(chain(0, 8, &hole), Err(0), "no snapshot, and the first commits are gone");
        assert_eq!(chain(6, 8, &hole), Ok(vec![2, 3]));

        // A merged frame, from a snapshot inside it, next to sources of which some are deleted.
        let merged = [f(5, 5), f(6, 6), f(2, 6), f(7, 7)];
        assert_eq!(chain(3, 7, &merged), Ok(vec![2, 3]));
        assert_eq!(chain(3, 5, &merged), Err(3), "5 is only a point if 4 is there too");
        assert_eq!(chain(4, 5, &merged), Ok(vec![0]));

        // Two cleanups merged overlapping ranges.
        assert_eq!(chain(1, 9, &[f(2, 6), f(6, 9)]), Ok(vec![0, 1]));

        // The whole database at 6, after a hole.
        let full = [f(5, 5), Frame { min: 6, max: 6, full: true }, f(7, 7)];
        assert_eq!(chain(1, 7, &full), Ok(vec![1, 2]));
        assert_eq!(chain(1, 5, &full), Err(1));
    }
}
