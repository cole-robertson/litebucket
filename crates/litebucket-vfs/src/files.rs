//! A file of the history only counts if it is still the one that was listed.
//!
//! Cleanup and merging delete commits (`ltx/<N>.ltx`), and their names are free then. A slow process can still upload its
//! own, rejected commit under one of them. Until somebody deletes it, it looks like the old one: same name, same txid, whole.
//! Whoever reads a page there would get one that never was in this database.
//!
//! The ETag that comes with every answer tells the two apart, at no cost. It is only a hint: servers and proxies may
//! change it. Then the file's own header decides. So a strange server costs requests, and never stops a healthy app.

use std::collections::HashMap;

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ObjectData, S3Error};

use crate::ltx::{LTX_HEADER_SIZE, LtxHeader};

/// What a file was when it was read first, or uploaded.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct FileId {
    /// Of its header: checksum and time.
    tag: u64,
    etag: ETag,
}

/// An ETag, without its spelling: listings of MinIO and SeaweedFS write `&#34;` for the quotes. Only a checksum, so it
/// is small enough to be kept for every page that is read.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub(crate) struct ETag(u64);

impl ETag {
    pub(crate) fn new(raw: &str) -> Self {
        let mut raw = raw.trim();
        raw = raw.strip_prefix("W/").unwrap_or(raw);
        for quote in ["\"", "&#34;", "&quot;"] {
            raw = raw.strip_prefix(quote).unwrap_or(raw);
            raw = raw.strip_suffix(quote).unwrap_or(raw);
        }
        ETag(if raw.is_empty() { 0 } else { crate::ltx::checksum(raw.as_bytes()).max(1) })
    }

    /// The same file for sure. `false`: another one, or nobody can tell.
    pub(crate) fn proves(self, other: ETag) -> bool {
        self.0 != 0 && self == other
    }
}

impl FileId {
    pub(crate) fn new(header: &LtxHeader, etag: ETag) -> Self {
        FileId { tag: header.tag(), etag }
    }

    pub(crate) fn tag(self) -> u64 {
        self.tag
    }

    pub(crate) fn etag(self) -> ETag {
        self.etag
    }
}

/// A part of `key`, if that is still the file. Another one under the name counts as gone, because the one we want is.
/// `None`: nobody knows it, or its name can't be used twice.
pub(crate) fn read_file(
    s3: &dyn BlockingObjectStore,
    key: &str,
    start: u64,
    end_inclusive: u64,
    file: Option<FileId>,
) -> Result<Bytes, S3Error> {
    let Some(file) = file else {
        return s3.get_range(key, start, end_inclusive);
    };
    let (bytes, etag) = s3.get_range_with_etag(key, start, end_inclusive)?;
    if etag.is_none_or(|etag| ETag::new(&etag).proves(file.etag)) || is_still(s3, key, start, &bytes, file)? {
        return Ok(bytes);
    }
    tracing::warn!(%key, "another file is under the name of a commit that was cleaned up; not using it");
    Err(S3Error::NotFound(key.to_string()))
}

/// Its header, read after the part. Once the file has been deleted it never comes back, so if it is there now, the part
/// was its own.
fn is_still(s3: &dyn BlockingObjectStore, key: &str, start: u64, part: &Bytes, file: FileId) -> Result<bool, S3Error> {
    let header = match part.get(..LTX_HEADER_SIZE).filter(|_| start == 0) {
        Some(header) => Bytes::copy_from_slice(header),
        None => s3.get_range(key, 0, LTX_HEADER_SIZE as u64 - 1)?,
    };
    Ok(LtxHeader::decode(&header).is_ok_and(|header| header.tag() == file.tag))
}

/// The manifest, if it is no longer the one that was `used`. Then a compaction came in between, or the database is new, was
/// deleted or replaced.
#[allow(clippy::type_complexity)]
pub(crate) fn manifest_if_newer(
    s3: &dyn BlockingObjectStore,
    key: &str,
    used: Option<&ObjectData>,
) -> Result<Option<Result<ObjectData, S3Error>>, S3Error> {
    let now = match used {
        Some(used) if !used.etag.is_empty() => match s3.get_object_if_none_match(key, &used.etag) {
            Ok(None) => return Ok(None),
            now => now.map(Option::unwrap),
        },
        _ => s3.get_object(key),
    };
    match (now, used) {
        // Its ETag changes by itself.
        (Ok(now), Some(used)) if now.body == used.body => Ok(None),
        (Err(S3Error::NotFound(_)), None) => Ok(None),
        (Err(e), _) if !matches!(e, S3Error::NotFound(_)) => Err(e),
        (now, _) => Ok(Some(now)),
    }
}

/// What a cleanup has listed, and the snapshot that it belongs to.
pub(crate) struct Listing {
    pub(crate) files: HashMap<String, Listed>,
    pub(crate) snapshot_txid: u64,
}

pub(crate) struct Listed {
    pub(crate) size: u64,
    /// As the listing spells it. `None`: we have written it ourselves since.
    pub(crate) etag: Option<String>,
}

impl Listing {
    pub(crate) fn size(&self, key: &str) -> Option<u64> {
        self.files.get(key).map(|listed| listed.size)
    }

    pub(crate) fn add(&mut self, key: String, size: u64) {
        self.files.insert(key, Listed { size, etag: None });
    }

    /// Merging makes one file of many, for good, so each one has to be the one that was listed. `read`: the keys, and the
    /// ETags they came with. `Err`: another cleanup came in between, and the next one merges them.
    pub(crate) fn check(&self, s3: &dyn BlockingObjectStore, ltx_prefix: &str, read: &[(&str, &str)]) -> Result<(), S3Error> {
        let listed = |key: &str| self.files.get(key).and_then(|listed| listed.etag.as_deref());
        let comparable: Vec<_> = read.iter().filter(|(key, _)| listed(key).is_some()).collect();
        let as_listed = |(key, etag): &(&str, &str)| ETag::new(etag).proves(ETag::new(listed(key).unwrap_or_default()));
        let doubtful: Vec<_> = comparable.iter().filter(|read| !as_listed(read)).collect();
        let Some(first) = doubtful.iter().map(|(key, _)| *key).min() else {
            return Ok(());
        };
        // Another one is there, or this server spells ETags differently in a listing. Two listings can be compared.
        let now: HashMap<_, _> = s3.list_prefix_after(ltx_prefix, Some(&first[..first.len() - 1]))?.into_iter().map(|obj| (obj.key, obj.etag)).collect();
        let same = |(key, _): &(&str, &str)| now.get(*key).is_some_and(|etag| !etag.is_empty() && Some(etag.as_str()) == listed(key));
        if doubtful.iter().all(|read| same(read)) {
            return Ok(());
        }
        // If one matches the listing now, but not before, it is another file. If the ETags of all others were right, too.
        // Else they don't help on this server. Then every file has to be there still, and nobody else may have compacted
        // since: a cleanup does that before it deletes anything.
        let other = |(key, etag): &(&str, &str)| now.get(*key).is_some_and(|now| ETag::new(etag).proves(ETag::new(now)));
        let etags_help = doubtful.len() < comparable.len() || doubtful.iter().any(|read| other(read));
        let manifest = format!("{}manifest.json", ltx_prefix.strip_suffix("ltx/").unwrap_or(ltx_prefix));
        let snapshot_txid = || -> Result<Option<u64>, S3Error> {
            let manifest: serde_json::Value = serde_json::from_slice(&s3.get_object(&manifest)?.body).unwrap_or_default();
            Ok(manifest["snapshot_txid"].as_u64())
        };
        if !etags_help && doubtful.iter().all(|(key, _)| now.contains_key(*key)) && snapshot_txid()? == Some(self.snapshot_txid) {
            return Ok(());
        }
        Err(S3Error::NotFound(first.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use litebucket_cas::{ListedObject, S3MetricsSnapshot};

    #[test]
    fn an_etag_without_its_spelling() {
        let plain = ETag::new("\"abc\"");
        for same in ["abc", "W/\"abc\"", "&#34;abc&#34;", "&quot;abc&quot;", " \"abc\" "] {
            assert!(ETag::new(same).proves(plain), "{same}");
        }
        for not in ["\"abd\"", "\"abc-gzip\"", ""] {
            assert!(!ETag::new(not).proves(plain), "{not}");
        }
        assert!(!ETag::new("").proves(ETag::new("\"\"")), "none proves nothing");
    }

    /// What the bucket lists now, and the snapshot in its manifest.
    struct Now(Vec<(&'static str, &'static str)>, u64);

    impl BlockingObjectStore for Now {
        fn list_prefix(&self, _: &str) -> Result<Vec<ListedObject>, S3Error> {
            Ok(self.0.iter().map(|(key, etag)| ListedObject { key: key.to_string(), size: 1, etag: etag.to_string() }).collect())
        }
        fn get_object(&self, _: &str) -> Result<ObjectData, S3Error> {
            Ok(ObjectData { body: format!("{{\"snapshot_txid\": {}}}", self.1).into(), etag: String::new() })
        }
        fn ensure_bucket(&self) -> Result<(), S3Error> {
            unimplemented!()
        }
        fn get_range(&self, _: &str, _: u64, _: u64) -> Result<Bytes, S3Error> {
            unimplemented!()
        }
        fn put_object(&self, _: &str, _: Vec<u8>) -> Result<String, S3Error> {
            unimplemented!()
        }
        fn put_if_none_match(&self, _: &str, _: Vec<u8>) -> Result<String, S3Error> {
            unimplemented!()
        }
        fn put_if_match(&self, _: &str, _: Vec<u8>, _: &str) -> Result<String, S3Error> {
            unimplemented!()
        }
        fn delete_object(&self, _: &str) -> Result<(), S3Error> {
            unimplemented!()
        }
        fn metrics_snapshot(&self) -> S3MetricsSnapshot {
            unimplemented!()
        }
        fn reset_metrics(&self) {}
    }

    #[test]
    fn merging_only_takes_what_was_listed() {
        const A: &str = "app/ltx/a.ltx";
        const B: &str = "app/ltx/b.ltx";
        // Name, the ETags of A and B as listed, as read, and as they are listed now. The snapshot is number 9.
        type Two = [&'static str; 2];
        let cases: [(&str, Two, Two, Two, u64, bool); 11] = [
            ("as usual", ["1", "2"], ["1", "2"], ["?", "?"], 0, true),
            ("a listing that spells them differently", ["&#34;1&#34;", "2"], ["\"1\"", "\"2\""], ["?", "?"], 0, true),
            ("a proxy rewrites them, but not in listings", ["1", "2"], ["1-gzip", "2-gzip"], ["1", "2"], 0, true),
            ("another B", ["1", "2"], ["1", "3"], ["1", "3"], 9, false),
            ("another B, and nobody can tell from A", ["", "2"], ["", "3"], ["", "3"], 9, false),
            ("another B, which is gone again", ["1", "2"], ["1", "3"], ["1", "-"], 9, false),
            ("another one of each", ["1", "2"], ["3", "4"], ["3", "4"], 9, false),
            ("none at all", ["", ""], ["", ""], ["", ""], 9, true),
            ("none at all, and somebody has compacted", ["", ""], ["", ""], ["", ""], 10, false),
            ("another one in every answer", ["1", "2"], ["3", "4"], ["5", "6"], 9, true),
            ("another one in every answer, and B is gone", ["1", "2"], ["3", "4"], ["5", "-"], 9, false),
        ];
        for (name, listed, read, now, snapshot, good) in cases {
            let file = |key: &str, etag: &str| (key.to_string(), Listed { size: 1, etag: Some(etag.to_string()) });
            let mut listing = Listing { files: [file(A, listed[0]), file(B, listed[1])].into(), snapshot_txid: 9 };
            let now = Now([(A, now[0]), (B, now[1])].into_iter().filter(|(_, etag)| *etag != "-").collect(), snapshot);
            assert_eq!(listing.check(&now, "app/ltx/", &[(A, read[0]), (B, read[1])]).is_ok(), good, "{name}");
            // One that this cleanup has written itself says nothing about the others.
            listing.add("app/ltx/c.ltx".into(), 1);
            let with_own = [(A, read[0]), (B, read[1]), ("app/ltx/c.ltx", "7")];
            assert_eq!(listing.check(&now, "app/ltx/", &with_own).is_ok(), good, "{name}, with one of our own");
        }
        // Large files are read one at a time.
        let listing = Listing { files: [(A.to_string(), Listed { size: 1, etag: Some("1".into()) })].into(), snapshot_txid: 9 };
        assert!(listing.check(&Now(vec![(A, "3")], 9), "app/ltx/", &[(A, "3")]).is_err(), "another one, alone");
    }
}
