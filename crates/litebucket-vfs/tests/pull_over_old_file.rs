//! `pull` puts a new file where a database was. SQLite takes a `-wal` or `-journal` that is still lying
//! there for one of the new file, and writes its pages into it.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use std::path::{Path, PathBuf};

use litebucket_vfs::rusqlite::Connection;
use litebucket_vfs::{pull_sqlite_file_with_store, push_sqlite_file_with_store};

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

struct Dir(PathBuf);

impl Dir {
    fn new() -> Self {
        let dir = std::env::temp_dir().join(format!("pull-over-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
    fn at(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
    /// What a `kill -9` leaves: the files as they are while somebody has the database open.
    fn copy_as_if_killed(&self, from: &str, to: &str) {
        for suffix in ["", "-wal", "-journal"] {
            let source = self.at(&format!("{from}{suffix}"));
            if source.exists() {
                std::fs::copy(source, self.at(&format!("{to}{suffix}"))).unwrap();
            }
        }
    }
    fn orphans(&self) -> usize {
        let names = std::fs::read_dir(&self.0).unwrap().map(|e| e.unwrap().file_name().into_string().unwrap());
        names.filter(|n| n.contains(".orphaned-")).count()
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

const FILL: &str = "WITH RECURSIVE i(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM i WHERE n<4000)
    INSERT INTO t SELECT n, 'WHO' || hex(randomblob(100)) FROM i;";

/// A bucket whose database has 4,000 rows, all `new`.
fn bucket(dir: &Dir) -> Arc<dyn BlockingObjectStore> {
    let source = dir.at("source.db");
    Connection::open(&source)
        .unwrap()
        .execute_batch(&format!("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT); {}", FILL.replace("WHO", "new")))
        .unwrap();
    let store: Arc<dyn BlockingObjectStore> = Arc::new(Bucket::default());
    push_sqlite_file_with_store(Arc::clone(&store), "db", &source, false).unwrap();
    store
}

/// An old database at `name`, still open, with commits that are only in its journal.
fn old_database(path: &Path, wal: bool) -> Connection {
    let old = Connection::open(path).unwrap();
    let mode = if wal { "WAL" } else { "DELETE" };
    old.query_row(&format!("PRAGMA journal_mode={mode}"), [], |_| Ok(())).unwrap();
    old.execute_batch("PRAGMA wal_autocheckpoint=0; PRAGMA cache_size=10; CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
        .unwrap();
    if wal {
        old.execute_batch(&FILL.replace("WHO", "old")).unwrap();
    } else {
        old.execute_batch(&FILL.replace("WHO", "old")).unwrap();
        // Larger than the cache, so half of it is in the file already, and the journal is needed.
        old.execute_batch("BEGIN; UPDATE t SET v = 'half' || v").unwrap();
    }
    old
}

/// The file is exactly what the bucket has.
fn check(path: &Path, what: &str) {
    let db = Connection::open(path).unwrap();
    let verdict: String =
        db.query_row("PRAGMA integrity_check", [], |r| r.get(0)).unwrap_or_else(|e| e.to_string());
    let new = db.query_row("SELECT count(*) FROM t WHERE v LIKE 'new%'", [], |r| r.get::<_, i64>(0));
    assert!(verdict == "ok" && new == Ok(4000), "{what}: {verdict:.200}, new rows: {new:?}");
}

#[test]
fn a_journal_that_a_killed_app_left_behind_stays_out_of_the_new_file() {
    for wal in [true, false] {
        let dir = Dir::new();
        let store = bucket(&dir);
        let old = old_database(&dir.at("live.db"), wal);
        dir.copy_as_if_killed("live.db", "app.db");
        drop(old);
        pull_sqlite_file_with_store(store, "db", &dir.at("app.db"), None).unwrap();
        check(&dir.at("app.db"), &format!("wal: {wal}"));
    }
}

/// What the automatic restore finds when only the main file was lost.
#[test]
fn a_journal_without_its_database_is_kept_aside() {
    for wal in [true, false] {
        let dir = Dir::new();
        let store = bucket(&dir);
        let old = old_database(&dir.at("live.db"), wal);
        dir.copy_as_if_killed("live.db", "app.db");
        drop(old);
        std::fs::remove_file(dir.at("app.db")).unwrap();
        pull_sqlite_file_with_store(store, "db", &dir.at("app.db"), None).unwrap();
        check(&dir.at("app.db"), &format!("wal: {wal}"));
        assert_eq!(dir.orphans(), 1, "wal: {wal}");
    }
}

/// People restore because the file is broken. That must not stop them.
#[test]
fn an_unreadable_old_file_is_replaced() {
    let dir = Dir::new();
    let store = bucket(&dir);
    let old = old_database(&dir.at("live.db"), true);
    dir.copy_as_if_killed("live.db", "app.db");
    drop(old);
    std::fs::write(dir.at("app.db"), vec![0x5a; 40_960]).unwrap();
    pull_sqlite_file_with_store(store, "db", &dir.at("app.db"), None).unwrap();
    check(&dir.at("app.db"), "garbage");
}

#[test]
fn a_database_in_use_is_not_replaced() {
    let dir = Dir::new();
    let store = bucket(&dir);
    let app = old_database(&dir.at("app.db"), true);
    let error = pull_sqlite_file_with_store(store, "db", &dir.at("app.db"), None).unwrap_err().to_string();
    assert!(error.contains("in use"), "{error}");
    app.execute_batch("INSERT INTO t VALUES (9000, 'old, written after the pull')").unwrap();
    drop(app);
    let rows: i64 = Connection::open(dir.at("app.db"))
        .unwrap()
        .query_row("SELECT count(*) FROM t WHERE v LIKE 'old%'", [], |r| r.get(0))
        .unwrap();
    assert_eq!(rows, 4001);
    let left = std::fs::read_dir(&dir.0).unwrap().filter(|e| e.as_ref().unwrap().path().to_string_lossy().contains(".tmp"));
    assert_eq!(left.count(), 0, "the downloaded copy is still there");
}

/// Nothing changes for a file nobody has open and that has no journal, again and again as `sync-local` does.
#[test]
fn an_ordinary_old_file_is_simply_replaced() {
    let dir = Dir::new();
    let store = bucket(&dir);
    for _ in 0..3 {
        pull_sqlite_file_with_store(Arc::clone(&store), "db", &dir.at("app.db"), None).unwrap();
        check(&dir.at("app.db"), "plain");
    }
    assert_eq!(dir.orphans(), 0);
}
