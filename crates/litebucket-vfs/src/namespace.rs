//! Canonical S3 key layout and prefix ownership boundary for a single LiteBucket database.
//!
//! All S3 object paths for a database (`manifest.json`, `write_lock.json`, `ltx/`, `snapshots/`,
//! `branches/`, `shredding.json`) live behind [`DbNamespace`] and the ownership predicates here so
//! prefix normalization, trailing-slash rules, and nested-database filtering (`a` vs
//! `a/snapshots/b` or `a/branches/c`) have a single source of truth.

use litebucket_cas::{BlockingObjectStore, ListedObject, S3Config, S3Error};

use crate::vfs::VfsError;

pub(crate) const SHREDDING: &str = "shredding.json";

/// Validated, normalized S3 key namespace for a single LiteBucket database.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DbNamespace {
    /// Either empty (bucket root) or `"<clean-prefix>/"` with no leading or duplicate slashes.
    prefix_slash: String,
}

impl DbNamespace {
    /// Validate and normalize a user-supplied database prefix.
    pub(crate) fn new(prefix: &str, allow_empty: bool) -> Result<Self, VfsError> {
        let prefix_slash = canonical_prefix_slash(prefix, allow_empty)?;
        Ok(Self { prefix_slash })
    }

    /// Construct a namespace from an already-trusted internal prefix string (trimming outer `/`).
    pub(crate) fn from_raw_prefix(prefix: &str) -> Self {
        let clean = prefix.trim_matches('/');
        let prefix_slash = if clean.is_empty() {
            String::new()
        } else {
            format!("{clean}/")
        };
        Self { prefix_slash }
    }

    /// Prefix with trailing slash (or `""` for root).
    #[inline]
    pub(crate) fn prefix_slash(&self) -> &str {
        &self.prefix_slash
    }

    #[inline]
    pub(crate) fn manifest_key(&self) -> String {
        format!("{}manifest.json", self.prefix_slash)
    }

    #[inline]
    pub(crate) fn write_lock_key(&self) -> String {
        format!("{}write_lock.json", self.prefix_slash)
    }

    #[inline]
    pub(crate) fn shredding_key(&self) -> String {
        format!("{}{SHREDDING}", self.prefix_slash)
    }

    #[inline]
    pub(crate) fn ltx_prefix(&self) -> String {
        format!("{}ltx/", self.prefix_slash)
    }

    #[inline]
    pub(crate) fn ltx_key(&self, txid: u64) -> String {
        format!("{}ltx/{txid:016x}.ltx", self.prefix_slash)
    }

    #[inline]
    pub(crate) fn snapshots_prefix(&self) -> String {
        format!("{}snapshots/", self.prefix_slash)
    }
}

/// What the bucket calls `typed`. The client leaves out empty parts, so `x//y` is `x/y` there.
/// A name that it refuses stays as it is: the client says why.
pub(crate) fn name_in_bucket(typed: &str) -> String {
    S3Config::validate_and_normalize_prefix(typed).unwrap_or_else(|_| typed.to_string())
}

/// For names in JSON. Up to v0.8.1, they are in there as somebody typed them.
pub(crate) mod names_in_json {
    use serde::{Deserialize, Deserializer};

    pub(crate) fn one<'de, D: Deserializer<'de>>(json: D) -> Result<String, D::Error> {
        String::deserialize(json).map(|name| super::name_in_bucket(&name))
    }
    pub(crate) fn maybe<'de, D: Deserializer<'de>>(json: D) -> Result<Option<String>, D::Error> {
        Option::<String>::deserialize(json).map(|name| name.map(|name| super::name_in_bucket(&name)))
    }
    pub(crate) fn many<'de, D: Deserializer<'de>>(json: D) -> Result<Vec<String>, D::Error> {
        Vec::<String>::deserialize(json)
            .map(|names| names.iter().map(|name| super::name_in_bucket(name)).collect())
    }
}

pub(crate) fn canonical_prefix_slash(prefix: &str, allow_empty: bool) -> Result<String, VfsError> {
    let norm = S3Config::validate_and_normalize_prefix(prefix).map_err(VfsError::S3)?;
    let clean = norm.trim_matches('/');
    if clean.is_empty() {
        if !allow_empty {
            return Err(VfsError::S3(S3Error::Config(format!(
                "refusing empty or root prefix {prefix:?}"
            ))));
        }
        Ok(String::new())
    } else {
        Ok(format!("{clean}/"))
    }
}

/// The prefix, with a slash, of the database that a file belongs to. `None`: it is no file of one.
///
/// `lease.json` is what `litebucket run` writes.
pub(crate) fn database_of(key: &str) -> Option<&str> {
    for name in ["manifest.json", "write_lock.json", "lease.json", SHREDDING] {
        if let Some(ps) = key.strip_suffix(name).filter(|ps| ps.ends_with('/')) {
            return Some(ps);
        }
    }
    if is_marker(key) {
        return None;
    }
    let end = ["/ltx/", "/snapshots/"].iter().filter_map(|dir| key.rfind(dir)).max()?;
    Some(&key[..=end])
}

/// `{prefix}/branches/{16 hex digits}.json`: another database, a branch, still needs files of `prefix`.
/// A database can be called `a/branches/b`, too.
pub(crate) fn is_marker(key: &str) -> bool {
    key.rsplit_once('/').is_some_and(|(folder, name)| {
        let id = name.strip_suffix(".json").unwrap_or_default();
        folder.ends_with("/branches") && id.len() == 16 && id.bytes().all(|b| b.is_ascii_hexdigit())
    })
}

/// Lists `folder`, the `ltx/` or `snapshots/` of a database, without the files of other databases
/// below it, such as `a/snapshots/b` below `a`. Whoever reads or deletes what a listing finds has
/// to use this one.
pub(crate) fn list_own_files(
    store: &dyn BlockingObjectStore,
    folder: &str,
) -> Result<Vec<ListedObject>, S3Error> {
    own_files(folder, store.list_prefix(folder)?)
}

/// [`list_own_files`], only what comes after `start_after`.
pub(crate) fn list_own_files_after(
    store: &dyn BlockingObjectStore,
    folder: &str,
    start_after: Option<&str>,
) -> Result<Vec<ListedObject>, S3Error> {
    own_files(
        folder,
        store.list_prefix_after(folder, start_after.map(name_in_bucket).as_deref())?,
    )
}

fn own_files(folder: &str, files: Vec<ListedObject>) -> Result<Vec<ListedObject>, S3Error> {
    own_files_and_others(folder, files).map(|(own, _)| own)
}

pub(crate) fn own_files_and_others(
    folder: &str,
    files: Vec<ListedObject>,
) -> Result<(Vec<ListedObject>, Vec<ListedObject>), S3Error> {
    let folder = name_in_bucket(folder);
    let owner = database_of(&folder);
    let files = keep_files(&folder, files, |_| true)?;
    Ok(files
        .into_iter()
        .partition(|file| database_of(&name_in_bucket(&file.key)) == owner))
}

/// The files in a listing of `folder` whose name `wanted` takes. A file from somewhere else is an
/// error: otherwise a listing that doesn't fit would make a full database look like an empty one,
/// or a branch like one that nobody has.
pub(crate) fn keep_files(
    folder: &str,
    files: Vec<ListedObject>,
    wanted: impl Fn(&str) -> bool,
) -> Result<Vec<ListedObject>, S3Error> {
    let mut kept = Vec::with_capacity(files.len());
    for file in files {
        let name = name_in_bucket(&file.key);
        if !name.starts_with(folder) {
            return Err(S3Error::Config(format!(
                "asked for the files in '{folder}', and the bucket answered with '{}'",
                file.key
            )));
        }
        if wanted(&name) {
            kept.push(file);
        }
    }
    Ok(kept)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn obj(key: &str) -> ListedObject {
        ListedObject { key: key.into(), size: 1, etag: String::new() }
    }

    #[test]
    fn namespace_formats_standard_keys() {
        let ns = DbNamespace::new("tenants//acme/", false).unwrap();
        assert_eq!(ns.prefix_slash(), "tenants/acme/");
        assert_eq!(ns.manifest_key(), "tenants/acme/manifest.json");
        assert_eq!(ns.write_lock_key(), "tenants/acme/write_lock.json");
        assert_eq!(ns.shredding_key(), "tenants/acme/shredding.json");
        assert_eq!(ns.ltx_prefix(), "tenants/acme/ltx/");
        assert_eq!(ns.ltx_key(42), "tenants/acme/ltx/000000000000002a.ltx");
        assert_eq!(ns.snapshots_prefix(), "tenants/acme/snapshots/");
        assert!(DbNamespace::new("/", false).is_err());
        assert_eq!(DbNamespace::new("", true).unwrap().manifest_key(), "manifest.json");
    }

    #[test]
    fn own_files_isolates_nested_databases() {
        let listed = vec![
            obj("prod/snapshots/chunk-0001.ltx"),
            obj("prod/snapshots/before-migration/manifest.json"),
            obj("prod/snapshots/before-migration/ltx/0000000000000001.ltx"),
            obj("prod/snapshots/before-migration/snapshots/chunk-0001.ltx"),
        ];
        let (own, others) = own_files_and_others("prod/snapshots/", listed).unwrap();
        assert_eq!(own.iter().map(|o| o.key.as_str()).collect::<Vec<_>>(), ["prod/snapshots/chunk-0001.ltx"]);
        assert_eq!(others.len(), 3);
    }

    #[test]
    fn marker_distinguishes_branch_pin_from_nested_db() {
        assert!(is_marker("prod/branches/0123456789abcdef.json"));
        assert!(!is_marker("prod/branches/preview/manifest.json"));
        assert!(!is_marker("prod/branches/not-a-pin.json"));
        assert_eq!(database_of("prod/branches/0123456789abcdef.json"), None);
        assert_eq!(database_of("prod/branches/preview/manifest.json"), Some("prod/branches/preview/"));
    }
}
