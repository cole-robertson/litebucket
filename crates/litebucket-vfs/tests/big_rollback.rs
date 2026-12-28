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
    refuses_uploads: AtomicBool,
}

impl MemStore {
    fn put(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        if self.refuses_uploads.load(Ordering::SeqCst) {
            return Err(S3Error::Status { status: 403, key: key.into(), body: String::new() });
        }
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

/// One page, and not page 1. With `EXCLUSIVE`, a batched one said OK and was lost.
#[test]
fn a_small_write_after_a_big_rollback_is_kept() {
    let mut wrong = Vec::new();
    for setup in SETUPS {
        for (locking, (undone, _)) in LOCKING.into_iter().flat_map(|locking| UNDONE.map(|undone| (locking, undone))) {
            let what = format!("{setup:?}, {locking:?}, {undone:?}");
            let store = Arc::new(MemStore::default());
            let db = open(&store, setup);
            db.conn().execute_batch(locking).unwrap();
            db.conn().execute_batch(SEED).unwrap();
            let _ = db.conn().execute_batch(undone);
            let mut said_ok = 0;
            for id in [7, 9] {
                match db.conn().execute("UPDATE same_size SET v = replace(v, '0', '2') WHERE rowid = ?1", [id]) {
                    Ok(_) => said_ok += 1,
                    Err(e) => wrong.push(format!("REFUSED {what}: {e}")),
                }
            }
            db.flush().unwrap();
            drop(db);
            let count = "SELECT count(*) FROM same_size WHERE instr(v, '2222') > 0";
            let kept: i64 = open(&store, setup).conn().query_row(count, [], |r| r.get(0)).unwrap();
            if kept != said_ok {
                wrong.push(format!("LOST {what}: {said_ok} said OK, {kept} are there"));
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

/// An application goes through a result and commits a change of its own meanwhile. Then it rolls a big transaction back.
#[test]
fn a_big_rollback_while_a_query_is_open_locks_nobody_out() {
    let mut wrong = Vec::new();
    for setup in SETUPS {
        for (undone, _) in UNDONE {
            let store = Arc::new(MemStore::default());
            let db = open(&store, setup);
            db.conn().execute_batch(SEED).unwrap();
            let mut query = db.conn().prepare("SELECT id FROM t ORDER BY id").unwrap();
            let mut open_query = query.query([]).unwrap();
            assert_eq!(open_query.next().unwrap().unwrap().get::<_, i64>(0).unwrap(), 1);
            let other = db.open_pooled_conn().unwrap();
            let mut write = |who: &str, conn: &Connection, id: i64| {
                if let Err(e) = conn.execute("INSERT INTO t VALUES (?1, 0, 'new')", [id]) {
                    wrong.push(format!("{who}, {setup:?}, {undone:?}: {e}"));
                }
            };
            write("while the query is open", db.conn(), 5001);
            let _ = db.conn().execute_batch(undone);
            write("after the rollback", db.conn(), 5002);
            drop(open_query);
            write("after the query", db.conn(), 5003);
            write("another connection", &other, 5004);
            drop((query, other));
            db.flush().unwrap();
            drop(db);
            let new: Vec<i64> = rows(open(&store, setup).conn()).iter().map(|r| r.0).filter(|id| *id > 5000).collect();
            if new != [5001, 5002, 5003, 5004] {
                wrong.push(format!("in the bucket, {setup:?}, {undone:?}: {new:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{} problems:\n{}", wrong.len(), wrong.join("\n"));
}

/// In WAL mode, page 1 keeps its counter from commit to commit. A checkpoint that was taken for a rollback said OK, and its pages
/// were neither in the bucket nor in the WAL any more.
#[test]
fn a_checkpoint_is_not_a_rollback() {
    let db = open(&Arc::new(MemStore::default()), Setup { mode: SyncMode::Batched, lease: false, auto_refresh: false });
    db.conn().execute_batch("PRAGMA locking_mode = EXCLUSIVE; PRAGMA journal_mode = WAL; CREATE TABLE w (v)").unwrap();
    for n in 1..=5 {
        db.flush().unwrap();
        let before = db.current_txid();
        // Each one needs new pages, so page 1 changes, too.
        db.conn().execute_batch("INSERT INTO w VALUES (zeroblob(9000))").unwrap();
        let busy: i64 = db.conn().query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| r.get(0)).unwrap();
        if busy != 0 {
            return; // refused, and SQLite keeps its WAL
        }
        db.flush().unwrap();
        assert!(db.current_txid() > before, "checkpoint {n} said OK and was not uploaded");
    }
}

/// `BEGIN IMMEDIATE` around something that only reads, as many apps do it.
#[test]
fn an_empty_transaction_after_a_big_rollback_says_ok() {
    for setup in SETUPS {
        for (locking, (undone, _)) in LOCKING.into_iter().flat_map(|locking| UNDONE.map(|undone| (locking, undone))) {
            let db = open(&Arc::new(MemStore::default()), setup);
            db.conn().execute_batch(locking).unwrap();
            db.conn().execute_batch(SEED).unwrap();
            let _ = db.conn().execute_batch(undone);
            let empty = db.conn().execute_batch("BEGIN IMMEDIATE; SELECT count(*) FROM t; COMMIT");
            assert!(empty.is_ok(), "{setup:?}, {locking:?}, {undone:?}: {empty:?}");
        }
    }
}

/// The same with a second database. There, the first one was saved, the app got an error, and would run its change again.
#[test]
fn a_change_to_one_of_two_databases_after_a_big_rollback_says_ok() {
    let mut wrong = Vec::new();
    for setup in SETUPS {
        for journal in ["DELETE", "TRUNCATE", "PERSIST", "MEMORY"] {
            let (a, b) = (Arc::new(MemStore::default()), Arc::new(MemStore::default()));
            let (db, other) = (open(&a, setup), open(&b, setup));
            let c = db.conn();
            c.execute_batch(SEED).unwrap();
            other.conn().execute_batch(SEED).unwrap();
            c.execute("ATTACH ?1 AS o", [other.conn().path().unwrap()]).unwrap();
            c.execute_batch(&format!(
                "PRAGMA o.cache_size = 20; PRAGMA locking_mode = EXCLUSIVE;
                 PRAGMA main.journal_mode = {journal}; PRAGMA o.journal_mode = {journal};
                 BEGIN; CREATE TABLE main.u AS SELECT * FROM main.t; CREATE TABLE o.u AS SELECT * FROM o.t; ROLLBACK;"
            ))
            .unwrap();
            for changed in ["main", "o", "main"] {
                let done = c.execute_batch(&format!("BEGIN IMMEDIATE; UPDATE {changed}.t SET n = n + 1000 WHERE id = 7; COMMIT"));
                if let Err(e) = done {
                    let n: i64 = c.query_row(&format!("SELECT n FROM {changed}.t WHERE id = 7"), [], |r| r.get(0)).unwrap();
                    wrong.push(format!("{setup:?}, {journal}: a change to {changed} says {e}, and n is {n}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{} problems:\n{}", wrong.len(), wrong.join("\n"));
}

/// The safety net has a second reason: a `COMMIT` that has really failed. Over two databases, SQLite doesn't put everything back then, and
/// an empty transaction must not take the net away. The next commit was built on pages that had never been saved, and nobody could
/// open the database any more.
#[test]
fn a_failed_commit_over_two_databases_leaves_the_net_there() {
    for journal in ["DELETE", "TRUNCATE"] {
        let stores = [Arc::new(MemStore::default()), Arc::new(MemStore::default())];
        let [db, other] = [0, 1].map(|n| open(&stores[n], SETUPS[0]));
        let c = db.conn();
        c.execute_batch(SEED).unwrap();
        other.conn().execute_batch(SEED).unwrap();
        c.execute("ATTACH ?1 AS o", [other.conn().path().unwrap()]).unwrap();
        c.execute_batch(&format!(
            "PRAGMA o.cache_size = 20; PRAGMA locking_mode = EXCLUSIVE; PRAGMA main.journal_mode = {journal}; PRAGMA o.journal_mode = {journal};
             BEGIN IMMEDIATE; UPDATE main.t SET v = v || printf('%0300d', id); UPDATE o.t SET v = v || printf('%0300d', id)"
        ))
        .unwrap();
        stores[0].refuses_uploads.store(true, Ordering::SeqCst);
        c.execute_batch("COMMIT").unwrap_err();
        stores[0].refuses_uploads.store(false, Ordering::SeqCst);
        let mut said_ok = Vec::new();
        for id in 7001..7004 {
            for sql in ["BEGIN IMMEDIATE; COMMIT".into(), format!("BEGIN IMMEDIATE; INSERT INTO main.t VALUES ({id}, 0, 'later'); COMMIT")] {
                match c.execute_batch(&sql) {
                    Ok(()) if sql.contains("INSERT") => said_ok.push(id),
                    Err(_) if !c.is_autocommit() => c.execute_batch("ROLLBACK").unwrap(),
                    _ => {}
                }
            }
        }
        let there: Vec<i64> = rows(open(&stores[0], SETUPS[0]).conn()).iter().map(|r| r.0).filter(|id| *id > 7000).collect();
        assert_eq!(there, said_ok, "{journal}");
    }
}
