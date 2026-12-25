//! SQLite writes pages out before the end of a transaction that has outgrown its page cache. When
//! such a transaction is rolled back, SQLite puts the old pages back and calls `xSync`. That was
//! taken for the commit of a stale writer. In the default locking mode the handle then refused
//! writes, without a lease or auto-refresh for good. With `locking_mode = EXCLUSIVE` every later
//! commit said OK and was lost.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::rusqlite::Connection;
use litebucket_vfs::{S3SqliteDb, S3VfsOptions, SyncMode};
use parking_lot::RwLock;

#[derive(Default)]
struct MemStore {
    objects: RwLock<BTreeMap<String, (Vec<u8>, String)>>,
    seq: AtomicU64,
    /// Answer the next commit with "someone else was first", although nobody was.
    refuse_next_commit: AtomicBool,
}

impl MemStore {
    fn put(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        let etag = format!("\"e{}\"", self.seq.fetch_add(1, Ordering::Relaxed));
        self.objects.write().insert(key.into(), (body, etag.clone()));
        Ok(etag)
    }

    fn body(&self, key: &str) -> Result<(Vec<u8>, String), S3Error> {
        let found = self.objects.read().get(key).cloned();
        found.ok_or_else(|| S3Error::NotFound(key.into()))
    }
}

impl BlockingObjectStore for MemStore {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        let (body, etag) = self.body(key)?;
        Ok(ObjectData { body: Bytes::from(body), etag })
    }
    fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
        let body = self.body(key)?.0;
        let end = (end_inclusive as usize + 1).min(body.len());
        Ok(Bytes::copy_from_slice(&body[(start as usize).min(end)..end]))
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.put(key, body)
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        if key.contains("/ltx/") && self.refuse_next_commit.swap(false, Ordering::Relaxed) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        match self.body(key) {
            Ok(_) => Err(S3Error::PreconditionFailed(key.into())),
            Err(_) => self.put(key, body),
        }
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        match self.body(key) {
            Ok((_, current)) if current == etag => self.put(key, body),
            _ => Err(S3Error::PreconditionFailed(key.into())),
        }
    }
    fn copy_object(&self, from: &str, to: &str) -> Result<String, S3Error> {
        self.put(to, self.body(from)?.0)
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.objects.write().remove(key);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        self.list_prefix_after(prefix, None)
    }
    fn list_prefix_after(&self, prefix: &str, after: Option<&str>) -> Result<Vec<ListedObject>, S3Error> {
        let objects = self.objects.read();
        Ok(objects
            .iter()
            .filter(|(key, _)| key.starts_with(prefix) && after.is_none_or(|a| key.as_str() > a))
            .map(|(key, (body, etag))| ListedObject {
                key: key.clone(),
                size: body.len() as u64,
                etag: etag.clone(),
            })
            .collect())
    }
    fn metrics_snapshot(&self) -> S3MetricsSnapshot {
        S3MetricsSnapshot {
            get_requests: 0,
            range_requests: 0,
            put_requests: 0,
            delete_requests: 0,
            retries: 0,
            precondition_failures: 0,
            bytes_uploaded: 0,
            bytes_downloaded: 0,
        }
    }
    fn reset_metrics(&self) {}
}

type Rows = Vec<(i64, i64, String)>;

fn rows(conn: &Connection) -> Rows {
    let check: String = conn.query_row("PRAGMA integrity_check", [], |r| r.get(0)).unwrap();
    assert_eq!(check, "ok");
    let mut st = conn.prepare("SELECT id, n, v FROM t ORDER BY id").unwrap();
    st.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

#[derive(Clone, Copy, Debug)]
struct Setup {
    mode: SyncMode,
    lease: bool,
    auto_refresh: bool,
}

const SETUPS: [Setup; 5] = [
    Setup { mode: SyncMode::Strict, lease: false, auto_refresh: false },
    Setup { mode: SyncMode::Strict, lease: false, auto_refresh: true },
    Setup { mode: SyncMode::Strict, lease: true, auto_refresh: false },
    Setup { mode: SyncMode::Batched, lease: false, auto_refresh: false },
    Setup { mode: SyncMode::Batched, lease: true, auto_refresh: false },
];

const LOCKING: [&str; 4] = [
    "",
    "PRAGMA locking_mode = EXCLUSIVE;",
    "PRAGMA locking_mode = EXCLUSIVE; PRAGMA journal_mode = TRUNCATE;",
    "PRAGMA locking_mode = EXCLUSIVE; PRAGMA journal_mode = PERSIST;",
];

fn open(store: &Arc<MemStore>, setup: Setup) -> S3SqliteDb {
    let mut opts = S3VfsOptions::new("db");
    opts.sync_mode = setup.mode;
    opts.write_lease = setup.lease;
    opts.auto_refresh_on_lock = setup.auto_refresh;
    opts.flush_interval_ms = 0;
    opts.compact_every_txids = 0;
    let db = S3SqliteDb::open_with_store(store.clone(), opts).unwrap();
    db.conn().busy_timeout(std::time::Duration::from_millis(50)).unwrap();
    // Small enough that SQLite writes pages out in the middle of a transaction.
    db.conn().execute_batch("PRAGMA cache_size = 20").unwrap();
    db
}

const SEED: &str = "CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER NOT NULL, v TEXT NOT NULL);
    CREATE INDEX t_n ON t (n, v);
    WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 400)
    INSERT INTO t SELECT x, x, printf('%0*d', 700, x) FROM c;
    CREATE TABLE same_size (v TEXT NOT NULL);
    INSERT INTO same_size SELECT v FROM t;";

/// Big transactions that end in a rollback, and whether SQLite says so with an error.
const UNDONE: [(&str, bool); 4] = [
    // Leaves page 1 alone.
    ("BEGIN; UPDATE same_size SET v = replace(v, '0', 'x'); ROLLBACK", true),
    ("BEGIN; UPDATE t SET n = n + 1; ROLLBACK", true),
    ("BEGIN; CREATE TABLE u AS SELECT * FROM t; DELETE FROM t WHERE id > 50; ROLLBACK", true),
    // Fails on its last row.
    ("INSERT INTO t SELECT CASE id WHEN 400 THEN 1 ELSE id + 1000 END, n, v FROM t", false),
];

#[test]
fn writes_after_a_big_rollback_are_kept() {
    let mut wrong = Vec::new();
    for setup in SETUPS {
        for locking in LOCKING {
            for (undone, ok) in UNDONE {
                let what = format!("{setup:?}, {locking:?}, {undone:?}");
                let store = Arc::new(MemStore::default());
                let db = open(&store, setup);
                let plain = Connection::open_in_memory().unwrap();
                db.conn().execute_batch(locking).unwrap();
                for conn in [db.conn(), &plain] {
                    conn.execute_batch(SEED).unwrap();
                    assert_eq!(conn.execute_batch(undone).is_ok(), ok, "{what}");
                }
                for sql in [
                    "INSERT INTO t VALUES (5000, 1, 'next')",
                    "UPDATE t SET n = n + 1 WHERE id < 5",
                    // Grows the database and does not fit into the cache.
                    "INSERT INTO t SELECT id + 6000, n, v FROM t WHERE id < 200",
                    "BEGIN; DELETE FROM t WHERE id < 30; COMMIT",
                ] {
                    if let Err(e) = db.conn().execute_batch(sql) {
                        wrong.push(format!("REFUSED {what}: then {sql:?}: {e}"));
                        break;
                    }
                    plain.execute_batch(sql).unwrap(); // only what said OK
                }
                db.flush().unwrap();
                let stats = db.stats();
                if (stats.fenced_events, stats.stale_pcache_blocks) != (0, 0) {
                    wrong.push(format!("FENCED {what}, with nobody else connected"));
                }
                drop(db);
                if rows(open(&store, setup).conn()) != rows(&plain) {
                    wrong.push(format!("LOST {what}: a write said OK and is missing"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{} problems:\n{}", wrong.len(), wrong.join("\n"));
}

/// It used to upload the old pages as a new commit. Pages that were free before the transaction even
/// kept what it had written to them.
#[test]
fn a_big_rollback_uploads_nothing() {
    for setup in SETUPS {
        for (undone, _) in UNDONE {
            let store = Arc::new(MemStore::default());
            let db = open(&store, setup);
            db.conn().execute_batch(SEED).unwrap();
            db.conn().execute_batch("CREATE TABLE gone AS SELECT v FROM t; DROP TABLE gone").unwrap();
            db.flush().unwrap();
            let commits = || {
                let objects = store.objects.read();
                objects.keys().filter(|key| !key.ends_with("write_lock.json")).cloned().collect::<Vec<_>>()
            };
            let (before, txid) = (commits(), db.current_txid());
            let _ = db.conn().execute_batch(undone);
            db.flush().unwrap();
            assert_eq!((commits(), db.current_txid()), (before, txid), "{setup:?}, {undone:?}");
        }
    }
}

#[test]
fn the_first_transaction_of_a_database_can_be_rolled_back() {
    for setup in SETUPS {
        for locking in LOCKING {
            let store = Arc::new(MemStore::default());
            let db = open(&store, setup);
            db.conn().execute_batch(locking).unwrap();
            db.conn().execute_batch(&format!("BEGIN; {SEED} ROLLBACK")).unwrap();
            db.conn().execute_batch(SEED).unwrap();
            db.conn().execute_batch("DELETE FROM t WHERE id > 7").unwrap();
            db.flush().unwrap();
            drop(db);
            assert_eq!(rows(open(&store, setup).conn()).len(), 7, "{setup:?}, {locking:?}");
        }
    }
}

/// The check that got it wrong is there to stop this.
#[test]
fn a_stale_commit_is_still_refused() {
    for big in [true, false] {
        let setup = SETUPS[1];
        let store = Arc::new(MemStore::default());
        let (a, b) = (open(&store, setup), {
            let first = open(&store, setup);
            first.conn().execute_batch(SEED).unwrap();
            first
        });
        assert_eq!(rows(a.conn()).len(), 400);
        a.conn().execute_batch("BEGIN; UPDATE t SET n = -1 WHERE id = 1").unwrap();
        if big {
            a.conn().execute_batch("UPDATE t SET n = -2 WHERE id > 1").unwrap();
        }
        b.conn().execute_batch("UPDATE t SET n = 77 WHERE id = 2").unwrap();
        assert!(a.conn().execute_batch("COMMIT").is_err(), "big = {big}: a stale commit went through");
        a.conn().execute_batch("ROLLBACK").unwrap();

        // Both can go on, on top of what the other one did.
        let write = || a.conn().execute_batch("UPDATE t SET n = 88 WHERE id = 3");
        write().or_else(|_| write()).unwrap();
        for conn in [a.conn(), open(&store, setup).conn()] {
            let n: Vec<i64> = rows(conn).iter().take(3).map(|r| r.1).collect();
            assert_eq!(n, [1, 77, 88], "big = {big}");
        }
    }
}

#[test]
fn catch_up_frees_a_fenced_handle_when_there_is_nothing_new() {
    for setup in SETUPS {
        let store = Arc::new(MemStore::default());
        let mut db = open(&store, setup);
        db.conn().execute_batch(SEED).unwrap();
        db.flush().unwrap();
        store.refuse_next_commit.store(true, Ordering::Relaxed);
        let write = |db: &S3SqliteDb| {
            db.conn().execute_batch("UPDATE t SET n = 9 WHERE id = 1").map_err(|e| e.to_string())?;
            db.flush().map_err(|e| e.to_string())
        };
        assert!(write(&db).is_err(), "{setup:?}");
        db.catch_up().unwrap();
        write(&db).unwrap_or_else(|e| panic!("{setup:?}: still refuses writes: {e}"));
        drop(db);
        assert_eq!(rows(open(&store, setup).conn())[0].1, 9, "{setup:?}");
    }
}
