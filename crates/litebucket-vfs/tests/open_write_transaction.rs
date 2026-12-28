//! In batched mode, a write transaction begins on commits that still wait for their upload. If another server is faster and they are
//! refused meanwhile, their pages are gone. The transaction read a mix of its own version and the one before: "malformed", or wrong
//! numbers without any error. Now whatever it reads from there says that the database is locked, until its `ROLLBACK`.

use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::{S3SqliteDb, S3VfsOptions, SyncMode};
use rusqlite::Connection;

type Objects = std::collections::BTreeMap<String, (Bytes, u64)>;

#[derive(Default)]
struct Bucket(std::sync::Mutex<(Objects, u64)>);

impl Bucket {
    fn put(&self, key: &str, body: Vec<u8>, ok: impl Fn(Option<u64>) -> bool) -> Result<String, S3Error> {
        let mut b = self.0.lock().unwrap();
        if !ok(b.0.get(key).map(|o| o.1)) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        b.1 += 1;
        let tag = b.1;
        b.0.insert(key.into(), (body.into(), tag));
        Ok(tag.to_string())
    }
}

impl BlockingObjectStore for Bucket {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        let b = self.0.lock().unwrap();
        let (body, tag) = b.0.get(key).ok_or_else(|| S3Error::NotFound(key.into()))?;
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
        self.0.lock().unwrap().0.remove(key);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        let b = self.0.lock().unwrap();
        let of = |(key, (body, tag)): (&String, &(Bytes, u64))| ListedObject { key: key.clone(), size: body.len() as u64, etag: tag.to_string() };
        Ok(b.0.iter().filter(|(key, _)| key.starts_with(prefix)).map(of).collect())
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

fn ours(bucket: &Arc<Bucket>) -> S3SqliteDb {
    let mut o = S3VfsOptions::new("db");
    // Nothing is uploaded by itself, and hardly any page stays in memory.
    (o.sync_mode, o.flush_interval_ms, o.flush_max_pages, o.cache_pages) = (SyncMode::Batched, 0, 1_000, 4);
    (o.auto_refresh_on_lock, o.refresh_interval_ms) = (true, 20);
    S3SqliteDb::open_with_store(bucket.clone(), o).unwrap()
}

/// By the table, by the index, and by everything in the rows.
const QUESTIONS: [&str; 4] = [
    "SELECT count(*) FROM t",
    "SELECT count(*) FROM t WHERE v > ''",
    "SELECT sum(length(b)) FROM t",
    "SELECT count(*) FROM t a JOIN t b ON a.v = b.v",
];

fn ask(c: &Connection) -> Vec<Result<i64, String>> {
    QUESTIONS.iter().map(|q| c.query_row(q, [], |r| r.get(0)).map_err(|e| e.to_string())).collect()
}

struct Scene {
    ours: S3SqliteDb,
    c: Connection,
    bucket: Arc<Bucket>,
    /// The answers with the commit that waits.
    before: Vec<i64>,
}

/// `rows` more rows wait for their upload, and another server has just taken their number.
fn scene(page_size: u32, cache: i64, rows: i64) -> Scene {
    let bucket = Arc::new(Bucket::default());
    let first = S3SqliteDb::open_with_store(bucket.clone(), S3VfsOptions::new("db")).unwrap();
    first
        .conn()
        .execute_batch(&format!(
            "PRAGMA page_size = {page_size}; CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT, b BLOB); CREATE INDEX by_v ON t (v); \
             INSERT INTO t VALUES (0, 'first', zeroblob(500))"
        ))
        .unwrap();
    drop(first);
    let ours = ours(&bucket);
    let c = ours.open_pooled_conn().unwrap();
    c.busy_timeout(Duration::ZERO).unwrap();
    c.execute_batch(&format!("PRAGMA cache_size = {cache}")).unwrap();
    let more = "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < ?1) INSERT INTO t SELECT i, hex(randomblob(8)), zeroblob(700) FROM n";
    ours.conn().execute(more, [rows]).unwrap();
    let before: Vec<i64> = ask(&c).into_iter().map(Result::unwrap).collect();
    assert_eq!(before[..3], [rows + 1, rows + 1, rows * 700 + 500]);
    let other = S3SqliteDb::open_with_store(bucket.clone(), S3VfsOptions::new("db")).unwrap();
    other.conn().execute_batch("INSERT INTO t VALUES (1000000, 'theirs', NULL)").unwrap();
    Scene { ours, c, bucket, before }
}

fn message() -> String {
    litebucket_vfs::last_vfs_error().unwrap_or_default()
}

#[test]
fn an_open_write_transaction_never_reads_a_mix() {
    let mut errors = 0;
    for page_size in [512, 1024, 4096, 16_384, 65_536] {
        for (cache, rows) in [(2, 40), (2, 400), (2_000, 40), (2_000, 400)] {
            for begins in ["reads nothing", "reads", "writes", "savepoint"] {
                let what = format!("pages of {page_size}, a cache of {cache}, {rows} rows, it {begins}");
                let Scene { ours, c, bucket, before } = scene(page_size, cache, rows);
                c.execute_batch("BEGIN IMMEDIATE").unwrap();
                match begins {
                    "reads" => assert_eq!(ask(&c)[0], Ok(before[0])),
                    "writes" => c.execute_batch("UPDATE t SET v = 'mine' || id WHERE id < 5").unwrap(),
                    "savepoint" => c.execute_batch("SAVEPOINT a; UPDATE t SET v = 'mine' || id WHERE id < 5").unwrap(),
                    _ => (),
                }
                assert!(ours.flush().is_err(), "{what}: another server was faster");
                if begins == "savepoint" {
                    // It needs no page that isn't in memory, or it fails like the rest.
                    let _ = c.execute_batch("ROLLBACK TO a");
                }
                for (question, (got, expected)) in QUESTIONS.iter().zip(ask(&c).into_iter().zip(&before)) {
                    match got {
                        // From SQLite's own cache, it can still be answered, and rightly.
                        Ok(got) => assert_eq!(got, *expected, "{what}: {question}"),
                        Err(e) => {
                            errors += 1;
                            assert!(e.contains("database is locked"), "{what}: {question}: {e}");
                            assert!(message().contains("roll it back"), "{what}: {}", message());
                        }
                    }
                }
                assert!(!c.is_autocommit(), "{what}: the next statement would run on its own");
                let changed = c.execute_batch("INSERT INTO t VALUES (2000000, 'mine', NULL)").is_ok() || !begins.starts_with("reads");
                // If the first change has failed already, there is nothing to save.
                assert!(c.execute_batch("COMMIT").is_err() || !changed, "{what}: it said OK");
                let _ = c.execute_batch("ROLLBACK");
                // Afterwards, this connection works like any other.
                drop(ours);
                let again = S3SqliteDb::open_with_store(bucket.clone(), S3VfsOptions::new("db")).unwrap();
                assert_eq!(ask(again.conn())[0], Ok(2), "{what}: the first row, and theirs");
                let check: String = again.conn().query_row("PRAGMA integrity_check", [], |r| r.get(0)).unwrap();
                assert_eq!(check, "ok", "{what}");
            }
        }
    }
    assert!(errors > 50, "only {errors} questions met a page that is gone");
}

/// Its own `COMMIT` finds the other server's, and SQLite leaves the transaction open. It may still read, and the commits before it are gone.
#[test]
fn after_its_own_commit_was_refused_it_reads_no_mix_either() {
    for page_size in [512, 4096, 65_536] {
        for (cache, rows) in [(2, 40), (2, 400), (2_000, 400)] {
            let what = format!("pages of {page_size}, a cache of {cache}, {rows} rows");
            let Scene { ours, c, .. } = scene(page_size, cache, rows);
            // So large that it uploads itself.
            c.execute_batch("BEGIN IMMEDIATE; INSERT INTO t VALUES (2000000, 'mine', zeroblob(5000000))").unwrap();
            let view = ask(&c);
            assert!(view.iter().all(Result::is_ok), "{what}: {view:?}");
            assert!(c.execute_batch("COMMIT").is_err(), "{what}: another server was faster");
            assert!(!c.is_autocommit(), "{what}: SQLite leaves it open");
            for (got, expected) in ask(&c).into_iter().zip(&view) {
                assert!(got.is_err() || got == *expected, "{what}: {got:?} instead of {expected:?}");
            }
            c.execute_batch("ROLLBACK").unwrap();
            drop(ours);
        }
    }
}

/// An app that ends its transaction once more after "database is locked". The second time must not say OK either: after most errors, SQLite
/// rolls back by itself, and one more `RELEASE` has nothing to do. `COMMIT` itself needs a lost page here, for the neighbours of a page that
/// it saves (pages of 1024 and 2048), or because `auto_vacuum` moves the last ones.
#[test]
fn the_second_commit_does_not_say_ok_either() {
    let mut refused = 0;
    for page_size in [1024, 2048, 4096] {
        for auto_vacuum in [0, 1] {
            for change in ["DELETE FROM small WHERE id = 1", "DELETE FROM w WHERE id > 5"] {
                let what = format!("pages of {page_size}, auto_vacuum = {auto_vacuum}, {change}");
                let bucket = Arc::new(Bucket::default());
                let first = S3SqliteDb::open_with_store(bucket.clone(), S3VfsOptions::new("db")).unwrap();
                let rows = |n: u32| format!("WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < {n})");
                first
                    .conn()
                    .execute_batch(&format!(
                        "PRAGMA page_size = {page_size}; PRAGMA auto_vacuum = {auto_vacuum}; CREATE TABLE w (id INTEGER PRIMARY KEY, b BLOB); \
                         {} INSERT INTO w SELECT i, zeroblob(900) FROM n; CREATE TABLE t (id INTEGER PRIMARY KEY, b BLOB); \
                         CREATE TABLE small (id INTEGER PRIMARY KEY, v TEXT); {} INSERT INTO t SELECT i, zeroblob(300) FROM n; INSERT INTO small VALUES (1, 'a')",
                        rows(300),
                        rows(60)
                    ))
                    .unwrap();
                drop(first);
                let ours = ours(&bucket);
                ours.conn().execute_batch("BEGIN; UPDATE t SET b = zeroblob(310); INSERT INTO small VALUES (2, 'waits'); COMMIT").unwrap();
                let c = ours.open_pooled_conn().unwrap();
                c.busy_timeout(Duration::ZERO).unwrap();
                c.execute_batch(&format!("SAVEPOINT a; INSERT INTO small VALUES (3, 'mine'); {change}")).unwrap();
                let other = S3SqliteDb::open_with_store(bucket.clone(), S3VfsOptions::new("db")).unwrap();
                other.conn().execute_batch("INSERT INTO small VALUES (1000, 'theirs')").unwrap();
                assert!(ours.flush().is_err(), "{what}: another server was faster");
                for time in 1..=2 {
                    let e = c.execute_batch("RELEASE a").expect_err(&format!("{what}: time {time} said OK, and the row is gone"));
                    assert_eq!(e.to_string(), "database is locked", "{what}, time {time}");
                    refused += usize::from(message().contains("roll it back"));
                }
                assert!(!c.is_autocommit(), "{what}");
                c.execute_batch("ROLLBACK").unwrap();
            }
        }
    }
    assert!(refused > 5, "only {refused} times, COMMIT needed a page that is gone");
}

/// After its `ROLLBACK`, the same connection begins with the version that there is now, and writes.
#[test]
fn after_the_rollback_the_connection_goes_on() {
    let Scene { mut ours, c, bucket, .. } = scene(4096, 2, 400);
    c.busy_timeout(Duration::from_secs(5)).unwrap();
    c.execute_batch("BEGIN IMMEDIATE").unwrap();
    assert!(ours.flush().is_err());
    assert!(ask(&c).iter().any(Result::is_err));
    let _ = c.execute_batch("ROLLBACK");
    ours.catch_up().unwrap();
    assert_eq!(ask(&c)[..3], [Ok(2), Ok(2), Ok(500)]);
    c.execute_batch("INSERT INTO t VALUES (3, 'mine', NULL)").unwrap();
    ours.flush().unwrap();
    let cold = S3SqliteDb::open_with_store(bucket, S3VfsOptions::new("db")).unwrap();
    assert_eq!(ask(cold.conn())[0], Ok(3));
}

/// The upload waits for a read transaction, so that one keeps its version to its end, as before.
#[test]
fn an_open_read_transaction_keeps_its_version() {
    for page_size in [512, 4096, 65_536] {
        let Scene { ours, c, before, .. } = scene(page_size, 2, 400);
        c.execute_batch("BEGIN").unwrap();
        assert_eq!(ask(&c)[0], Ok(before[0]));
        let reads = std::thread::spawn(move || {
            let since = Instant::now();
            while since.elapsed() < Duration::from_millis(400) {
                assert_eq!(ask(&c), before.iter().map(|n| Ok(*n)).collect::<Vec<_>>());
            }
            c.execute_batch("COMMIT").unwrap();
        });
        assert!(ours.flush().is_err());
        reads.join().unwrap();
    }
}
