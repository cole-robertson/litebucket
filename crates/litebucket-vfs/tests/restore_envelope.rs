//! `restore` in place on an encrypted database. With envelope encryption the database has a random key
//! of its own, wrapped in `manifest.json`: the restored version must be encrypted with that key, and the
//! key must still be there afterwards.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::{
    EncryptionKey, S3SqliteDb, S3VfsOptions, SnapshotManifest, branch_sqlite_prefix_with_store_ttl,
    rekey_envelope_with_store, restore_in_place_with_store, set_branch_ttl_with_store,
};

#[derive(Default)]
struct Bucket {
    objects: Mutex<BTreeMap<String, (Vec<u8>, String)>>,
    etags: AtomicUsize,
}

impl Bucket {
    fn put(&self, key: &str, body: Vec<u8>, allowed: impl Fn(Option<&str>) -> bool) -> Result<String, S3Error> {
        let mut objects = self.objects.lock().unwrap();
        if !allowed(objects.get(key).map(|(_, etag)| etag.as_str())) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        let etag = format!("\"{}\"", self.etags.fetch_add(1, SeqCst));
        objects.insert(key.into(), (body, etag.clone()));
        Ok(etag)
    }
}

impl BlockingObjectStore for Bucket {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        let objects = self.objects.lock().unwrap();
        let (body, etag) = objects.get(key).ok_or_else(|| S3Error::NotFound(key.into()))?;
        Ok(ObjectData { body: Bytes::copy_from_slice(body), etag: etag.clone() })
    }
    fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
        let body = self.get_object(key)?.body;
        let end = (end_inclusive as usize + 1).min(body.len());
        Ok(body.slice((start as usize).min(end)..end))
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.put(key, body, |_| true)
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.put(key, body, |there| there.is_none())
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        self.put(key, body, |there| there == Some(etag))
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.objects.lock().unwrap().remove(key);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        let objects = self.objects.lock().unwrap();
        let found = objects.iter().filter(|(key, _)| key.starts_with(prefix));
        Ok(found
            .map(|(key, (body, etag))| ListedObject { key: key.clone(), size: body.len() as u64, etag: etag.clone() })
            .collect())
    }
    fn metrics_snapshot(&self) -> S3MetricsSnapshot {
        litebucket_cas::S3Metrics::default().snapshot()
    }
    fn reset_metrics(&self) {}
}

#[derive(Clone, Copy, PartialEq)]
enum Encryption {
    None,
    Key,
    Envelope,
}

/// Up to 16 MB `restore` uploads one file. Above that it uploads chunks and a new `manifest.json`.
#[derive(Clone, Copy)]
enum Size {
    Small,
    Large,
}

fn key(encryption: Encryption) -> Option<EncryptionKey> {
    (encryption != Encryption::None).then(|| EncryptionKey::parse(&"7a".repeat(32)).unwrap())
}

fn open(bucket: &Arc<Bucket>, encryption: Encryption) -> S3SqliteDb {
    let mut opts = S3VfsOptions::new("app");
    opts.encryption_key = key(encryption);
    opts.envelope_encryption = encryption == Encryption::Envelope;
    S3SqliteDb::open_with_store(Arc::clone(bucket) as Arc<dyn BlockingObjectStore>, opts).unwrap()
}

/// What a process that starts now finds.
fn rows(bucket: &Arc<Bucket>, encryption: Encryption) -> Result<Vec<String>, String> {
    let db = open(bucket, encryption);
    let read = || -> rusqlite::Result<Vec<String>> {
        let ok: String = db.conn().query_row("PRAGMA integrity_check", [], |r| r.get(0))?;
        assert_eq!(ok, "ok");
        db.conn().prepare("SELECT v FROM t ORDER BY v")?.query_map([], |r| r.get(0))?.collect()
    };
    read().map_err(|e| e.to_string())
}

fn restore(bucket: &Arc<Bucket>, encryption: Encryption, txid: u64) -> u32 {
    let store = Arc::clone(bucket) as Arc<dyn BlockingObjectStore>;
    restore_in_place_with_store(store, "app", txid, key(encryption)).unwrap().commit_pages
}

fn restore_and_go_on(encryption: Encryption, size: Size) {
    let bucket = Arc::new(Bucket::default());
    let db = open(&bucket, encryption);
    let run = |db: &S3SqliteDb, sql: &str| db.conn().execute_batch(sql).unwrap();
    run(&db, "CREATE TABLE t(v TEXT); CREATE TABLE big(b BLOB)");
    if let Size::Large = size {
        run(&db, "INSERT INTO big VALUES(zeroblob(17000000))");
    }
    run(&db, "INSERT INTO t VALUES('a')");
    let a = db.current_txid();
    run(&db, "INSERT INTO t VALUES('b')");
    let b = db.current_txid();
    drop(db);

    let pages = restore(&bucket, encryption, a);
    assert_eq!(pages > 4_096, matches!(size, Size::Large), "{pages} pages take the other path");
    // The application goes on.
    run(&open(&bucket, encryption), "INSERT INTO t VALUES('c')");
    assert_eq!(rows(&bucket, encryption), Ok(vec!["a".into(), "c".into()]));

    // The restore itself can be undone.
    if let Size::Small = size {
        restore(&bucket, encryption, b);
        assert_eq!(rows(&bucket, encryption), Ok(vec!["a".into(), "b".into()]));
    }
}

#[test]
fn not_encrypted() {
    restore_and_go_on(Encryption::None, Size::Small);
}

#[test]
fn not_encrypted_large() {
    restore_and_go_on(Encryption::None, Size::Large);
}

#[test]
fn with_a_key() {
    restore_and_go_on(Encryption::Key, Size::Small);
}

#[test]
fn with_a_key_large() {
    restore_and_go_on(Encryption::Key, Size::Large);
}

#[test]
fn with_an_envelope() {
    restore_and_go_on(Encryption::Envelope, Size::Small);
}

#[test]
fn with_an_envelope_large() {
    restore_and_go_on(Encryption::Envelope, Size::Large);
}

/// The manifest is the only place for the wrapped key, and for the `life` by which a reader notices that
/// a database was replaced. Whatever writes a new manifest for the same database has to keep both.
#[test]
fn a_new_manifest_keeps_the_key_and_the_life() {
    let bucket = Arc::new(Bucket::default());
    let store = || Arc::clone(&bucket) as Arc<dyn BlockingObjectStore>;
    let envelope = || key(Encryption::Envelope);
    let db = open(&bucket, Encryption::Envelope);
    let sql = "CREATE TABLE t(v TEXT); CREATE TABLE big(b BLOB); INSERT INTO big VALUES(zeroblob(17000000));";
    db.conn().execute_batch(sql).unwrap();
    db.compact_and_gc().unwrap();
    drop(db);
    branch_sqlite_prefix_with_store_ttl(store(), "app", "copy", None, false, envelope(), envelope(), true, None).unwrap();

    let open_copy = |key: Option<EncryptionKey>| {
        let mut opts = S3VfsOptions::new("copy");
        opts.encryption_key = key;
        opts.envelope_encryption = true;
        S3SqliteDb::open_with_store(store(), opts).unwrap()
    };
    let manifest = || -> SnapshotManifest {
        serde_json::from_slice(&bucket.get_object("copy/manifest.json").unwrap().body).unwrap()
    };
    let first = manifest();
    assert!(first.life.is_some() && first.wrapped_dek.is_some());
    let kept = |what: &str, same_key: bool| {
        let now = manifest();
        assert_eq!(now.life, first.life, "{what}");
        assert!(now.wrapped_dek.is_some(), "{what}");
        assert_eq!(now.wrapped_dek == first.wrapped_dek, same_key, "{what}");
        now.snapshot_txid
    };
    let rows = |key: Option<EncryptionKey>| -> Vec<String> {
        let db = open_copy(key);
        let ok: String = db.conn().query_row("PRAGMA integrity_check", [], |r| r.get(0)).unwrap();
        assert_eq!(ok, "ok");
        let mut q = db.conn().prepare("SELECT v FROM t ORDER BY v").unwrap();
        q.query_map([], |r| r.get(0)).unwrap().collect::<Result<_, _>>().unwrap()
    };

    let db = open_copy(envelope());
    db.conn().execute("INSERT INTO t VALUES('a')", []).unwrap();
    let a = db.current_txid();
    db.compact_and_gc().unwrap();
    let compacted = kept("compaction", true);
    db.conn().execute("INSERT INTO t VALUES('b')", []).unwrap();
    drop(db);
    assert_eq!(rows(envelope()), ["a", "b"]);

    let pages = restore_in_place_with_store(store(), "copy", a, envelope()).unwrap().commit_pages;
    assert!(pages > 4_096, "{pages} pages take the path without a new manifest");
    assert!(kept("restore", true) > compacted, "restore wrote no manifest");
    assert_eq!(rows(envelope()), ["a"]);
    open_copy(envelope()).conn().execute("INSERT INTO t VALUES('c')", []).unwrap();
    assert_eq!(rows(envelope()), ["a", "c"]);

    set_branch_ttl_with_store(store(), "copy", Some(3_600)).unwrap();
    kept("ttl", true);
    let new_key = EncryptionKey::parse(&"5b".repeat(32)).unwrap();
    rekey_envelope_with_store(store(), "copy", envelope().unwrap(), new_key.clone(), None).unwrap();
    kept("rekey --envelope", false);
    assert_eq!(rows(Some(new_key)), ["a", "c"]);
}
