//! Laravel opens databases through `litebucket-router`. SQLite's temp files (large sorts, temp tables,
//! `VACUUM`) then went to the operating system's temp folder, readable, also for an encrypted database.
#![cfg(target_os = "linux")]

use std::collections::BTreeMap;
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::rusqlite::Connection;
use litebucket_vfs::{EncryptionKey, S3SqliteDb, S3VfsOptions, register_router_default_vfs};

#[derive(Default)]
struct Bucket {
    objects: Mutex<BTreeMap<String, (Bytes, u64)>>,
    tag: AtomicU64,
}

impl Bucket {
    fn put(&self, key: &str, body: Vec<u8>, ok: impl Fn(Option<u64>) -> bool) -> Result<String, S3Error> {
        let mut objects = self.objects.lock().unwrap();
        if !ok(objects.get(key).map(|o| o.1)) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        let tag = self.tag.fetch_add(1, SeqCst) + 1;
        objects.insert(key.into(), (body.into(), tag));
        Ok(tag.to_string())
    }
}

impl BlockingObjectStore for Bucket {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        let objects = self.objects.lock().unwrap();
        let (body, tag) = objects.get(key).ok_or_else(|| S3Error::NotFound(key.into()))?;
        Ok(ObjectData { body: body.clone(), etag: tag.to_string() })
    }
    fn get_range(&self, key: &str, start: u64, end: u64) -> Result<Bytes, S3Error> {
        let body = self.get_object(key)?.body;
        Ok(body.slice(start as usize..(end as usize + 1).min(body.len())))
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.put(key, body, |_| true)
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.put(key, body, |tag| tag.is_none())
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        self.put(key, body, |tag| tag.is_some_and(|t| t.to_string() == etag))
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.objects.lock().unwrap().remove(key);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        let objects = self.objects.lock().unwrap();
        Ok(objects
            .iter()
            .filter(|(key, _)| key.starts_with(prefix))
            .map(|(key, (body, tag))| ListedObject {
                key: key.clone(),
                size: body.len() as u64,
                etag: tag.to_string(),
            })
            .collect())
    }
    fn metrics_snapshot(&self) -> S3MetricsSnapshot {
        S3MetricsSnapshot {
            bytes_downloaded: 0,
            bytes_uploaded: 0,
            get_requests: 0,
            range_requests: 0,
            put_requests: 0,
            delete_requests: 0,
            retries: 0,
            precondition_failures: 0,
        }
    }
    fn reset_metrics(&self) {}
}

const MARKER: &str = "plaintext-marker-";

fn database(prefix: &str, key: Option<EncryptionKey>) -> S3SqliteDb {
    let mut o = S3VfsOptions::new(prefix);
    o.encryption_key = key;
    let db = S3SqliteDb::open_with_store(Arc::new(Bucket::default()), o).unwrap();
    db.conn().execute_batch("CREATE TABLE t(v TEXT)").unwrap();
    db
}

fn key() -> Option<EncryptionKey> {
    Some(EncryptionKey::from_bytes([7; 32]))
}

/// Fills a temp table that is larger than SQLite's cache for it. Returns whether an open file of this process then
/// contains its rows.
fn rows_are_readable_on_disk(c: &Connection) -> bool {
    c.execute_batch(&format!(
        "PRAGMA temp.cache_size = 5;
         CREATE TEMP TABLE secret AS
         WITH RECURSIVE i(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM i WHERE n<5000)
         SELECT '{MARKER}' || n || hex(randomblob(100)) AS v FROM i;"
    ))
    .unwrap();
    assert_eq!(c.query_row("SELECT count(*) FROM secret", [], |r| r.get::<_, i64>(0)).unwrap(), 5000);
    std::fs::read_dir("/proc/self/fd").unwrap().flatten().any(|fd| {
        let is_file = std::fs::metadata(fd.path()).is_ok_and(|m| m.is_file());
        is_file && std::fs::read(fd.path()).unwrap().windows(MARKER.len()).any(|w| w == MARKER.as_bytes())
    })
}

/// Opened the way a driver without a VFS name does.
fn connect(db: &S3SqliteDb) -> Connection {
    Connection::open(db.conn().path().unwrap()).unwrap()
}

/// The process remembers that it has an encrypted database, so each case gets one of its own.
#[test]
fn temp_files_of_an_encrypted_database_never_reach_the_disk() {
    let cases: [(&str, fn()); 3] = [
        ("opened", opened),
        ("attached to a local database", attached_to_a_local_database),
        ("the app asks for files", the_app_asks_for_files),
    ];
    if let Ok(name) = std::env::var("ROUTER_TEMP_FILES_CASE") {
        register_router_default_vfs();
        cases.iter().find(|(case, _)| *case == name).unwrap().1();
        println!("done: {name}");
        return;
    }
    for (name, _) in cases {
        let run = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "temp_files_of_an_encrypted_database_never_reach_the_disk", "--nocapture"])
            .env("ROUTER_TEMP_FILES_CASE", name)
            .output()
            .unwrap();
        let out = String::from_utf8_lossy(&run.stdout);
        let done = run.status.success() && out.contains(&format!("done: {name}"));
        assert!(done, "{name}: {out}{}", String::from_utf8_lossy(&run.stderr));
    }
}

fn opened() {
    // Without a key they do, which shows that the search finds them.
    let plain = database("plain", None);
    assert!(rows_are_readable_on_disk(&connect(&plain)));
    let secret = database("secret", key());
    assert!(!rows_are_readable_on_disk(&connect(&secret)));
    // Also next to it, because SQLite doesn't say whose file it opens.
    assert!(!rows_are_readable_on_disk(&connect(&plain)));
}

/// With a VFS name in its address, the encrypted database doesn't go through the router.
fn attached_to_a_local_database() {
    let secret = database("secret", key());
    let file = std::env::temp_dir().join(format!("router-temp-files-{}.sqlite3", std::process::id()));
    let c = Connection::open(&file).unwrap();
    c.execute("ATTACH ? AS s", [format!("file:{}?vfs=litebucket", secret.conn().path().unwrap())]).unwrap();
    assert!(!rows_are_readable_on_disk(&c));
    let _ = std::fs::remove_file(file);
}

/// The app's own choice wins, on a connection to the encrypted database.
fn the_app_asks_for_files() {
    let (plain, secret) = (database("plain", None), database("secret", key()));
    for (db, sql, readable) in [
        (&plain, "PRAGMA temp_store = FILE", false),
        (&secret, "PRAGMA temp_store = MEMORY; PRAGMA temp_store = 0", false),
        (&secret, "PRAGMA temp_store = FILE", true),
        (&secret, "", true),
    ] {
        let c = connect(db);
        c.execute_batch(sql).unwrap();
        assert_eq!(rows_are_readable_on_disk(&c), readable, "{sql:?} on {:?}", c.path());
    }
}

/// The router's own names, but the database is in memory: there is no bucket and no key.
#[test]
fn a_database_in_memory_opens_behind_the_router() {
    register_router_default_vfs();
    for name in [";prefix=a", ":memory:;prefix=a"] {
        let c = Connection::open(name).unwrap();
        c.execute_batch("CREATE TABLE t(v); INSERT INTO t VALUES (1);").unwrap();
        assert_eq!(c.query_row("SELECT count(*) FROM t", [], |r| r.get::<_, i64>(0)).unwrap(), 1, "{name}");
    }
}
