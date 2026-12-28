//! Encrypted backups with a data key of their own, really written by the published v0.8.1 (`test-data/envelope-v0.8.1.json`). It
//! bound the key to the name as somebody had typed it, `x//y` for example, and nothing else in the bucket says how that was.
//! People find out whether a backup can be restored on an empty server.
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};

use base64::Engine;
use bytes::Bytes;
use litebucket_cas::*;
use litebucket_vfs::{
    EncryptionKey, ReplicatePoolConfig, S3SqliteDb, S3VfsOptions, WalReplicatorPool, pull_sqlite_file_with_store_opts,
};
use parking_lot::Mutex;
use rusqlite::Connection;
use serde_json::{Value, json};

/// A name reaches the bucket as the client sends it: without empty parts.
#[derive(Default)]
struct Bucket {
    objects: Mutex<BTreeMap<String, (Bytes, String)>>,
    writes: AtomicU64,
}

fn real(key: &str) -> String {
    S3Config::validate_and_normalize_key(key).unwrap()
}

impl Bucket {
    fn put(&self, key: &str, body: Vec<u8>) -> String {
        let etag = format!("\"{}\"", self.writes.fetch_add(1, SeqCst));
        self.objects.lock().insert(real(key), (body.into(), etag.clone()));
        etag
    }
}

impl BlockingObjectStore for Bucket {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        let found = self.objects.lock().get(&real(key)).cloned();
        let (body, etag) = found.ok_or_else(|| S3Error::NotFound(key.into()))?;
        Ok(ObjectData { body, etag })
    }
    fn get_range(&self, key: &str, start: u64, end: u64) -> Result<Bytes, S3Error> {
        let body = self.get_object(key)?.body;
        Ok(body.slice((start as usize).min(body.len())..(end as usize + 1).min(body.len())))
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        Ok(self.put(key, body))
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        if self.objects.lock().contains_key(&real(key)) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        Ok(self.put(key, body))
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        if self.objects.lock().get(&real(key)).is_none_or(|(_, e)| e != etag) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        Ok(self.put(key, body))
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.objects.lock().remove(&real(key));
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        let prefix = S3Config::validate_and_normalize_prefix(prefix)?;
        let objects = self.objects.lock();
        let found = objects.iter().filter(|(k, _)| k.starts_with(&prefix));
        Ok(found.map(|(k, (b, e))| ListedObject { key: k.clone(), size: b.len() as u64, etag: e.clone() }).collect())
    }
    fn metrics_snapshot(&self) -> S3MetricsSnapshot {
        S3Metrics::default().snapshot()
    }
    fn reset_metrics(&self) {}
}

#[test]
fn every_backup_is_restored_on_an_empty_server_under_every_name() {
    let made: Value = serde_json::from_str(include_str!("../test-data/envelope-v0.8.1.json")).unwrap();
    let key = EncryptionKey::parse(made["key"].as_str().unwrap()).unwrap();
    let backups = made["backups"].as_object().unwrap();
    assert_eq!(backups.len(), 4);
    let dir = std::env::temp_dir().join(format!("lb-v081-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&dir).unwrap();
    for (what, backup) in backups {
        let bucket = || {
            let b = Arc::new(Bucket::default());
            for (name, body) in backup["files"].as_object().unwrap() {
                b.put(name, base64::engine::general_purpose::STANDARD.decode(body.as_str().unwrap()).unwrap());
            }
            b
        };
        let manifest: Value = serde_json::from_slice(&bucket().objects.lock()["x/y/manifest.json"].0).unwrap();
        assert!(manifest["wrapped_dek"].is_object(), "{what}");
        let pieces = |b: Arc<Bucket>| b.objects.lock().keys().filter(|k| k.contains("/snapshots/c")).count();
        assert!(!what.contains("a piece") || pieces(bucket()) > 0, "{what}");
        let rows = |conn: &Connection| conn.query_row(made["fingerprint"].as_str().unwrap(), [], |r| r.get::<_, String>(0)).unwrap();
        let expected = backup["rows"].as_str().unwrap();
        for name in [backup["name"].as_str().unwrap(), "x/y", "x//y", "/x/y", "x/y/", "x///y"] {
            let b = bucket();
            let file = dir.join("pulled.sqlite3");
            pull_sqlite_file_with_store_opts(b.clone(), name, &file, None, Some(key.clone())).unwrap_or_else(|e| panic!("{what}, pull as {name}: {e}"));
            assert_eq!(rows(&Connection::open(&file).unwrap()), expected, "{what}, pull as {name}");
            std::fs::remove_file(file).unwrap();

            let file = dir.join("app.sqlite3");
            let config: ReplicatePoolConfig = serde_json::from_value(json!({ "dbs": [{ "path": file, "prefix": name }] })).unwrap();
            let mut pool = WalReplicatorPool::try_new(b.clone(), Some(key.clone()), config).unwrap();
            assert_eq!(pool.restore_missing_explicit_dbs().unwrap_or_else(|e| panic!("{what}, replicate as {name}: {e}")).len(), 1);
            assert_eq!(rows(&Connection::open(&file).unwrap()), expected, "{what}, replicate as {name}");
            std::fs::remove_file(file).unwrap();

            // An app goes on with it, and the key is still found afterwards.
            let mut o = S3VfsOptions::new(name);
            (o.disk_cache_bytes, o.encryption_key) = (0, Some(key.clone()));
            let app = S3SqliteDb::open_with_store(b.clone(), o).unwrap_or_else(|e| panic!("{what}, open as {name}: {e}"));
            assert_eq!(rows(app.conn()), expected, "{what}, open as {name}");
            app.conn().execute("INSERT INTO t (v) VALUES (x'0102')", []).unwrap();
            app.compact_and_gc().unwrap();
            drop(app);
            let file = dir.join("later.sqlite3");
            pull_sqlite_file_with_store_opts(b, "x/y", &file, None, Some(key.clone())).unwrap_or_else(|e| panic!("{what}, later: {e}"));
            assert!(rows(&Connection::open(&file).unwrap()).starts_with(&format!("{expected} ")), "{what}, {name}");
            std::fs::remove_file(file).unwrap();
        }
    }
    std::fs::remove_dir_all(dir).unwrap();
}
