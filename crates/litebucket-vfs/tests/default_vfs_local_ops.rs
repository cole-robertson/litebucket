//! Verifies that local SQLite file operations (`pull_sqlite_file_with_store_opts`,
//! `push_sqlite_file_with_store_opts`, and `clone_sqlite_prefix_with_store` with SQL redaction)
//! open local files explicitly via the OS VFS (`"unix"` / `"win32"`) instead of the process-default
//! SQLite VFS — so they continue to work reliably when `LITEBUCKET_VFS=1` registered `"litebucket"`
//! as the process-default VFS!

use std::collections::HashMap;
use std::sync::Arc;

use bytes::Bytes;
use litebucket_cas::{
    BlockingObjectStore, ListedObject, ObjectData, S3Error, S3Metrics, S3MetricsSnapshot,
};
use litebucket_vfs::{
    S3SqliteDb, S3VfsOptions, clone_sqlite_prefix_with_store, pull_sqlite_file_with_store_opts,
    push_sqlite_file_with_store_opts, register_default_vfs,
};
use parking_lot::Mutex;

#[derive(Default)]
struct MemStore {
    objects: Mutex<HashMap<String, (Vec<u8>, String)>>,
    metrics: S3Metrics,
}

impl BlockingObjectStore for MemStore {
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        let mut map = self.objects.lock();
        if map.contains_key(key) {
            return Err(S3Error::PreconditionFailed(key.to_string()));
        }
        let etag = format!("\"etag-{}\"", map.len() + 1);
        map.insert(key.to_string(), (body, etag.clone()));
        Ok(etag)
    }

    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        let mut map = self.objects.lock();
        match map.get(key) {
            Some((_, cur)) if cur == etag => {
                let new_etag = format!("\"etag-{}-{}\"", map.len() + 1, body.len());
                map.insert(key.to_string(), (body, new_etag.clone()));
                Ok(new_etag)
            }
            _ => Err(S3Error::PreconditionFailed(key.to_string())),
        }
    }

    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        let mut map = self.objects.lock();
        let etag = format!("\"etag-{}-{}\"", map.len() + 1, body.len());
        map.insert(key.to_string(), (body, etag.clone()));
        Ok(etag)
    }

    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        let map = self.objects.lock();
        match map.get(key) {
            Some((body, etag)) => Ok(ObjectData {
                body: Bytes::from(body.clone()),
                etag: etag.clone(),
            }),
            None => Err(S3Error::NotFound(key.to_string())),
        }
    }

    fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
        let map = self.objects.lock();
        match map.get(key) {
            Some((body, _)) => {
                let s = start as usize;
                let e = (end_inclusive as usize + 1).min(body.len());
                if s >= body.len() {
                    return Err(S3Error::NotFound(key.to_string()));
                }
                Ok(Bytes::copy_from_slice(&body[s..e]))
            }
            None => Err(S3Error::NotFound(key.to_string())),
        }
    }

    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        let map = self.objects.lock();
        let mut out: Vec<ListedObject> = map
            .iter()
            .filter(|(k, _)| k.starts_with(prefix))
            .map(|(k, (b, etag))| ListedObject {
                key: k.clone(),
                size: b.len() as u64,
                etag: etag.clone(),
            })
            .collect();
        out.sort_by(|a, b| a.key.cmp(&b.key));
        Ok(out)
    }

    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.objects.lock().remove(key);
        Ok(())
    }

    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }

    fn metrics_snapshot(&self) -> S3MetricsSnapshot {
        self.metrics.snapshot()
    }

    fn reset_metrics(&self) {}
}

#[test]
fn pull_push_and_redacted_clone_work_when_litebucket_is_default_vfs() {
    // Register `"litebucket"` as the process-default SQLite VFS (same as `LITEBUCKET_VFS=1`).
    // Without explicit OS VFS selection, `Connection::open(local_path)` inside `pull`/`push`/`clone`
    // would route to `"litebucket"` and fail with missing S3 credentials / SQLITE_CANTOPEN!
    register_default_vfs();

    let store = Arc::new(MemStore::default());
    let run_id = uuid::Uuid::new_v4().simple().to_string();
    let src_prefix = format!("defvfs-src-{run_id}");
    let pushed_prefix = format!("defvfs-pushed-{run_id}");
    let cloned_prefix = format!("defvfs-cloned-{run_id}");

    // Seed a database in MemStore via S3SqliteDb.
    {
        let db = S3SqliteDb::open_with_store(store.clone(), S3VfsOptions::new(&src_prefix)).unwrap();
        db.conn()
            .execute_batch(
                "CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT);
                 INSERT INTO users VALUES (1, 'alice@prod.test'), (2, 'bob@prod.test');",
            )
            .unwrap();
    }

    let tmp_dir = std::env::temp_dir().join(format!("litebucket-defvfs-{run_id}"));
    std::fs::create_dir_all(&tmp_dir).unwrap();
    struct CleanupDir(std::path::PathBuf);
    impl Drop for CleanupDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    let _cleanup = CleanupDir(tmp_dir.clone());

    // 1. Pull to local file and verify PRAGMA integrity_check == ok even with default VFS = litebucket!
    let pulled_path = tmp_dir.join("pulled.sqlite3");
    let pull_rep = pull_sqlite_file_with_store_opts(
        store.clone(),
        &src_prefix,
        &pulled_path,
        None,
        None,
    )
    .expect("pull_sqlite_file_with_store_opts must succeed when litebucket is default VFS");
    assert_eq!(pull_rep.integrity_check, "ok");
    assert!(pull_rep.bytes_written >= 4096);

    // 2. Push the pulled local file to a new prefix!
    let push_rep = push_sqlite_file_with_store_opts(
        store.clone(),
        &pushed_prefix,
        &pulled_path,
        true,
        None,
    )
    .expect("push_sqlite_file_with_store_opts must succeed when litebucket is default VFS");
    assert!(push_rep.commit_pages >= 1);

    // 3. Clone with SQL redaction (which opens a local temp SQLite file to run redaction SQL + VACUUM)!
    let clone_rep = clone_sqlite_prefix_with_store(
        store.clone(),
        &src_prefix,
        &cloned_prefix,
        None,
        Some("UPDATE users SET email = 'redacted@example.com';"),
        true,
        None,
    )
    .expect("clone_sqlite_prefix_with_store with redact SQL must succeed when litebucket is default VFS");
    assert!(clone_rep.redacted);
    assert_eq!(clone_rep.integrity_check, "ok");

    let cloned_db =
        S3SqliteDb::open_with_store(store.clone(), S3VfsOptions::new(&cloned_prefix)).unwrap();
    let email: String = cloned_db
        .conn()
        .query_row("SELECT email FROM users WHERE id = 1", [], |r| r.get(0))
        .unwrap();
    assert_eq!(email, "redacted@example.com");
}
