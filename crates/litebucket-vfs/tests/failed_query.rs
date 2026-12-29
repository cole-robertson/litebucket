//! A query needs a page from the bucket, and gets an error. SQLite ended the whole transaction then. An app that caught the error and went on wrote
//! outside of any transaction: what came before the query was gone, and what came after it was saved. Now the transaction stays, and all of it is
//! saved, or nothing. A statement that writes can't do that: SQLite would keep what it has done so far. So its transaction still ends.
//!
//! Here, each read of each statement fails once.

use std::collections::BTreeMap;
use std::ffi::c_int;
use std::ptr;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::{S3SqliteDb, S3VfsOptions, SyncMode, last_vfs_error};
use rusqlite::{Connection, ErrorCode, OpenFlags, ffi};

type Objects = BTreeMap<String, (Bytes, u64)>;

struct Bucket {
    objects: Mutex<(Objects, u64)>,
    /// So many more pages can be read, and then each one gets a 503.
    left: AtomicI64,
    /// Or only one, and those after it can be read again.
    only_one: AtomicBool,
    /// Not a 503, but an answer that ends too early.
    cuts_off: AtomicBool,
}

const ALL: i64 = i64::MAX / 2;

impl Bucket {
    fn with(objects: (Objects, u64)) -> Arc<Self> {
        Arc::new(Self { objects: Mutex::new(objects), left: AtomicI64::new(ALL), only_one: AtomicBool::new(false), cuts_off: AtomicBool::new(false) })
    }
    fn put(&self, key: &str, body: Vec<u8>, ok: impl Fn(Option<u64>) -> bool) -> Result<String, S3Error> {
        let mut b = self.objects.lock().unwrap();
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
        let b = self.objects.lock().unwrap();
        let (body, tag) = b.0.get(key).ok_or_else(|| S3Error::NotFound(key.into()))?;
        Ok(ObjectData { body: body.clone(), etag: tag.to_string() })
    }
    fn get_range(&self, key: &str, start: u64, end: u64) -> Result<Bytes, S3Error> {
        if self.left.fetch_sub(1, SeqCst) <= 0 {
            if self.only_one.load(SeqCst) {
                self.left.store(ALL, SeqCst);
            }
            if self.cuts_off.load(SeqCst) {
                return Ok(self.get_object(key)?.body.slice(start as usize..start as usize + 99));
            }
            return Err(S3Error::Status { status: 503, key: key.into(), body: "SlowDown".into() });
        }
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
        self.objects.lock().unwrap().0.remove(key);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        let b = self.objects.lock().unwrap();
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

const TABLES: &str = "
    CREATE TABLE log(id INTEGER PRIMARY KEY, who TEXT);
    CREATE TABLE cold(id INTEGER PRIMARY KEY, n INTEGER, x BLOB);
    CREATE INDEX by_n ON cold(n);
    CREATE TABLE child(id INTEGER PRIMARY KEY, of INTEGER REFERENCES cold(id) ON DELETE CASCADE, x BLOB);
    CREATE INDEX by_of ON child(of);
    CREATE TABLE seen(id INTEGER);
    CREATE TABLE copy(id INTEGER PRIMARY KEY, n INTEGER, x BLOB);
    CREATE TRIGGER sees AFTER UPDATE OF n ON cold BEGIN INSERT INTO seen VALUES (new.id); END;
    CREATE VIRTUAL TABLE docs USING fts5(text);
    BEGIN;
    WITH RECURSIVE i(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM i WHERE i < 60) INSERT INTO cold SELECT i, 1000 - i, zeroblob(3000 + 7000 * (i % 5 = 0)) FROM i;
    INSERT INTO child SELECT id, id, zeroblob(2500) FROM cold;
    INSERT INTO docs SELECT 'word' || (id % 7) || ' and ' || hex(randomblob(1500)) FROM cold;
    COMMIT;";

/// Hardly any page stays in memory, neither here nor in SQLite. And nobody reads ahead.
fn open(bucket: &Arc<Bucket>, mode: (SyncMode, bool)) -> S3SqliteDb {
    let mut o = S3VfsOptions::new("db");
    (o.sync_mode, o.write_lease, o.flush_interval_ms, o.cache_pages, o.readahead_pages) = (mode.0, mode.1, 0, 4, 1);
    let db = S3SqliteDb::open_with_store(bucket.clone(), o).unwrap();
    db.conn().execute_batch("PRAGMA cache_size = 5; PRAGMA foreign_keys = ON").unwrap();
    db
}

const MODES: [(SyncMode, bool); 4] = [(SyncMode::Strict, false), (SyncMode::Strict, true), (SyncMode::Batched, false), (SyncMode::Batched, true)];

fn made() -> Arc<Bucket> {
    let bucket = Bucket::with(Default::default());
    open(&bucket, MODES[0]).conn().execute_batch(TABLES).unwrap();
    bucket
}

/// A bucket with the same in it.
fn like(bucket: &Bucket) -> Arc<Bucket> {
    let objects = bucket.objects.lock().unwrap();
    Bucket::with((objects.0.clone(), objects.1))
}

/// Everything that is in the database. Afterwards, hardly anything of it is in memory again.
fn all(c: &Connection) -> String {
    c.execute_batch("PRAGMA cache_size = 5000").unwrap();
    let is = all_of_it(c);
    c.execute_batch("PRAGMA cache_size = 5; PRAGMA shrink_memory").unwrap();
    is
}

fn all_of_it(c: &Connection) -> String {
    let one = |sql: &str| c.query_row(sql, [], |r| r.get::<_, String>(0)).unwrap_or_else(|e| format!("{e}"));
    [
        "SELECT ifnull(group_concat(id), '') FROM (SELECT id FROM log ORDER BY id)",
        "SELECT count(*) || ' ' || sum(n) || ' ' || sum(length(x)) FROM cold NOT INDEXED",
        "SELECT count(*) || ' ' || sum(n) FROM cold INDEXED BY by_n WHERE n > 0",
        "SELECT count(*) || ' ' || sum(of) FROM child",
        "SELECT (SELECT count(*) FROM seen) || ' ' || (SELECT count(*) FROM copy) || ' ' || (SELECT count(*) FROM docs WHERE docs MATCH 'word3')",
        "SELECT group_concat(name) FROM sqlite_schema",
        "SELECT group_concat(integrity_check) FROM pragma_integrity_check",
    ]
    .map(one)
    .join(" | ")
}

/// To its end, whatever it gives.
fn run(c: &Connection, sql: &str) -> rusqlite::Result<()> {
    let mut statement = c.prepare(sql)?;
    let mut rows = statement.query([])?;
    while rows.next()?.is_some() {}
    Ok(())
}

/// Each of them runs alone.
const QUERIES: [&str; 8] = [
    "SELECT id, length(x), x FROM cold",
    "SELECT sum(n) FROM cold INDEXED BY by_n WHERE n > 0",
    "SELECT count(*) FROM cold a JOIN child b ON b.of = a.id AND b.x > ''",
    "SELECT hex(substr(x, 9000, 1)) FROM cold WHERE id % 5 = 0",
    "SELECT n, count(*) FROM cold GROUP BY n % 7 ORDER BY 2, 1",
    "WITH RECURSIVE r(id) AS (SELECT 1 UNION ALL SELECT r.id + 1 FROM r JOIN cold ON cold.id = r.id + 1) SELECT max(id) FROM r",
    "PRAGMA integrity_check(cold)",
    "SELECT * FROM cold WHERE id IN (SELECT of FROM child WHERE length(x) > 1) AND EXISTS (SELECT 1 FROM child WHERE of > 9)",
];

const WRITES: [&str; 16] = [
    "UPDATE cold SET n = n + 5000",
    "UPDATE cold SET x = zeroblob(9000) WHERE id IN (SELECT of FROM child WHERE length(x) > 1)",
    "DELETE FROM cold WHERE id > 2",
    "DELETE FROM child",
    "INSERT INTO copy SELECT id, n, x FROM cold",
    "INSERT OR REPLACE INTO cold(id, n, x) SELECT id, n + 1, x FROM cold WHERE id > 3",
    "INSERT INTO copy SELECT id, n, x FROM cold WHERE true ON CONFLICT DO UPDATE SET n = excluded.n",
    "INSERT INTO copy SELECT id, n, x FROM cold RETURNING id, n",
    "UPDATE cold SET n = n + 1 RETURNING id",
    "INSERT INTO docs SELECT 'word3 ' || hex(x) FROM child",
    "DELETE FROM docs WHERE docs MATCH 'word3'",
    "INSERT INTO docs(docs) VALUES ('rebuild')",
    "CREATE TABLE made AS SELECT * FROM cold",
    "CREATE INDEX more ON cold(x, n)",
    "REINDEX",
    "ALTER TABLE cold DROP COLUMN n2",
];

/// From the first read on, and then further and further apart.
fn places() -> impl Iterator<Item = i64> {
    std::iter::successors(Some(0), |at| Some(at + 1 + at / 5))
}

/// What it says if so many reads work, and none after that. `None`: it hasn't needed any more.
fn no(c: &Connection, bucket: &Bucket, at: i64, sql: &str) -> Option<rusqlite::Error> {
    bucket.left.store(at, SeqCst);
    let said = run(c, sql);
    let was_refused = bucket.left.swap(ALL, SeqCst) < 0;
    assert!(was_refused || said.is_ok(), "{sql}: {said:?}");
    said.err()
}

/// `runs(sql)`: a function of the app that runs statements on the same connection, and gives their error back.
fn with_runs(c: &Connection) {
    unsafe extern "C" fn runs(context: *mut ffi::sqlite3_context, _: c_int, sql: *mut *mut ffi::sqlite3_value) {
        unsafe {
            let sql = ffi::sqlite3_value_text(*sql).cast();
            let said = ffi::sqlite3_exec(ffi::sqlite3_context_db_handle(context), sql, None, ptr::null_mut(), ptr::null_mut());
            if said == ffi::SQLITE_OK { ffi::sqlite3_result_int(context, 1) } else { ffi::sqlite3_result_error_code(context, said) }
        }
    }
    let made = unsafe { ffi::sqlite3_create_function_v2(c.handle(), c"runs".as_ptr(), 1, ffi::SQLITE_UTF8, ptr::null_mut(), Some(runs), None, None, None) };
    assert_eq!(made, ffi::SQLITE_OK);
}

/// The transaction goes on. What the app does after it belongs to the same transaction, whether it's saved in the end or not.
#[test]
fn a_query_that_fails_leaves_the_transaction_as_it_is() {
    let first = made();
    std::thread::scope(|threads| {
        for sql in QUERIES {
            let first = &first;
            threads.spawn(move || {
                let (mut failed, began) = (0, Instant::now());
                for (i, at) in places().enumerate() {
                    let mode = MODES[i % 4];
                    let what = format!("{mode:?}, {sql}, read {at}");
                    let bucket = like(first);
                    let db = open(&bucket, mode);
                    let c = db.conn();
                    let before = all(c);
                    // Some of its pages are changed by now, and there's no room for them in SQLite's memory.
                    let changes = if i % 2 == 0 { "UPDATE cold SET x = zeroblob(2999) WHERE id < 20" } else { "INSERT INTO log VALUES (7, 'more')" };
                    c.execute_batch(&format!("BEGIN; INSERT INTO log VALUES (1, 'before'); {changes}")).unwrap();
                    let with_it = all(c);
                    let savepoint = i % 3 == 1;
                    if savepoint {
                        c.execute_batch("SAVEPOINT s; UPDATE cold SET n = n + 9000 WHERE id > 40").unwrap();
                    }
                    let Some(no) = no(c, &bucket, at, sql) else { break };
                    failed += 1;
                    assert_eq!(no.sqlite_error_code(), Some(ErrorCode::OperationInterrupted), "{what}: {no}");
                    assert!(last_vfs_error().is_some_and(|why| why.contains("503")), "{what}: {:?}", last_vfs_error());
                    assert!(!c.is_autocommit(), "{what}: its transaction is over");
                    if savepoint {
                        c.execute_batch("ROLLBACK TO s; RELEASE s").unwrap();
                    }
                    assert_eq!(all(c), with_it, "{what}: something has changed");
                    run(c, sql).unwrap_or_else(|e| panic!("{what}: once more: {e}"));
                    c.execute_batch("INSERT INTO log VALUES (2, 'after')").unwrap();
                    let with_all = all(c);
                    let commits = i % 5 != 4;
                    c.execute_batch(if commits { "COMMIT" } else { "ROLLBACK" }).unwrap_or_else(|e| panic!("{what}: at the end: {e}"));
                    let is = if commits { with_all } else { before };
                    assert_eq!(all(c), is, "{what}: in the end");
                    db.flush().unwrap();
                    assert_eq!(all(open(&bucket, MODES[0]).conn()), is, "{what}: in the bucket");
                    // And the connection is as good as before.
                    c.execute_batch("INSERT INTO log VALUES (3, 'next')").unwrap();
                }
                println!("TOOK {sql}: {failed} reads have failed, after {:?}", began.elapsed());
                assert!(failed > 0, "{sql}: no read has failed, so it shows nothing");
            });
        }
    });
}

/// A full-text index in small pages and small pieces, so that there is always something to merge.
fn an_index_in_pieces(more: Option<&str>) -> Arc<Bucket> {
    let first = Bucket::with(Default::default());
    {
        let db = open(&first, MODES[0]);
        db.conn().execute_batch(&format!("PRAGMA page_size = 512; {TABLES} CREATE VIRTUAL TABLE words USING fts5vocab(docs, row);")).unwrap();
        for set in ["'pgsz', 64", "'automerge', 2", "'crisismerge', 3"].into_iter().chain(more) {
            db.conn().execute_batch(&format!("INSERT INTO docs(docs, rank) VALUES ({set})")).unwrap();
        }
        let mut dice = 14_u64; // with these texts, ten of the places damage it
        let mut roll = |sides: u64| {
            dice = dice.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let z = (dice ^ (dice >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            let z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            (z ^ (z >> 31)) % sides
        };
        for _ in 0..9 {
            let words = if roll(6) == 0 { 200 + roll(300) } else { 1 + roll(40) };
            let text: Vec<String> = (0..words).map(|_| if roll(3) == 0 { format!("w{}", roll(12)) } else { format!("x{}", roll(5000)) }).collect();
            db.conn().execute("INSERT INTO docs VALUES (?1)", [text.join(" ")]).unwrap();
        }
    }
    first
}

fn is_right(c: &Connection) -> rusqlite::Result<bool> {
    c.execute_batch("INSERT INTO docs(docs, rank) VALUES ('integrity-check', 1)")?;
    c.query_row("SELECT (SELECT count(*) FROM docs WHERE docs MATCH 'another') = (SELECT count(*) FROM docs_content WHERE c0 LIKE '%another%')", [], |r| r.get::<_, bool>(0))
}

/// Nothing in it is in memory after that, also not `docs_idx`. FTS5 reads that one with a statement that has a text, if `secure-delete` is on.
const EVICTS: &str = "SELECT sum(length(x)) FROM cold NOT INDEXED";
const ADDS: &str = "INSERT INTO docs SELECT 'another one' FROM cold WHERE id < 4";

/// Each of these reads with a second statement, or beside another one that is still open. One of the two can be half through with something that it writes:
/// FTS5 writes out what the transaction has changed before it lists words, for example, and so it does before a search with `tokendata=1`. SQLite doesn't
/// say which one asked for the page. So the transaction ends, as after any I/O error, and nothing of it is saved.
#[test]
fn if_a_query_is_not_alone_the_transaction_ends() {
    let first = an_index_in_pieces(Some("'secure-delete', 1"));
    let more = "CREATE VIRTUAL TABLE tokens USING fts5(text, tokendata=1); INSERT INTO tokens(tokens, rank) VALUES ('secure-delete', 1); INSERT INTO tokens SELECT text FROM docs;
        CREATE VIRTUAL TABLE old USING fts4(text); INSERT INTO old SELECT text FROM docs; CREATE VIRTUAL TABLE places USING rtree(id, x0, x1); WITH RECURSIVE i(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM i WHERE i < 1500) INSERT INTO places SELECT i, 900 + i % 90, 903 + i % 90 FROM i;
        CREATE TABLE acct(id INTEGER PRIMARY KEY, n INTEGER UNIQUE); INSERT INTO acct VALUES (1, 100), (2, 200)";
    open(&first, MODES[0]).conn().execute_batch(more).unwrap();
    std::thread::scope(|threads| {
        for (beside, sql) in [
            ("", "SELECT * FROM words"),
            ("", "SELECT count(text) FROM docs WHERE docs MATCH 'w3'"),
            ("", "SELECT count(*) FROM tokens WHERE tokens MATCH 'w3'"),
            ("", "SELECT count(text) FROM old WHERE old MATCH 'w3'"),
            ("", "SELECT count(*) FROM places WHERE x0 > 950"),
            ("", "SELECT runs('UPDATE acct SET n = n - 10 WHERE id = 1; SELECT sum(length(x)) FROM cold; UPDATE acct SET n = n + 10 WHERE id = 2')"),
            ("SELECT id, n FROM cold", EVICTS),
            ("INSERT INTO seen SELECT id FROM cold WHERE id < 9 RETURNING id", "SELECT * FROM words"),
            ("a blob", "SELECT * FROM words"),
        ] {
            let first = &first;
            threads.spawn(move || {
                let mut ended = 0;
                for (i, at) in places().enumerate() {
                    let what = format!("{sql}, beside {beside:?}, read {at}");
                    let bucket = like(first);
                    let db = open(&bucket, MODES[i % 4]);
                    let c = db.conn();
                    with_runs(c);
                    c.execute_batch("BEGIN; INSERT INTO log VALUES (1, 'before'); DELETE FROM docs WHERE rowid IN (3, 4, 5); DELETE FROM tokens WHERE rowid IN (3, 4, 6)").unwrap();
                    run(c, EVICTS).unwrap();
                    let blob = (beside == "a blob").then(|| c.blob_open("main", "cold", "x", 1, false).unwrap());
                    let mut other = c.prepare(if beside.contains(' ') && blob.is_none() { beside } else { "SELECT 1" }).unwrap();
                    let mut rows = other.query([]).unwrap();
                    if !beside.is_empty() {
                        rows.next().unwrap().unwrap();
                    }
                    let Some(no) = no(c, &bucket, at, sql) else { break };
                    // Before it's under way, one of its statements can be alone: FTS5 reads its settings, for example. Nothing is half-written then.
                    let ends = no.sqlite_error_code() == Some(ErrorCode::SystemIoFailure);
                    assert!(ends || no.sqlite_error_code() == Some(ErrorCode::OperationInterrupted), "{what}: {no}");
                    assert_eq!(c.is_autocommit(), ends, "{what}: {no}");
                    assert!(ends || beside.is_empty(), "{what}: {no}");
                    ended += u32::from(ends);
                    drop((rows, blob));
                    // An app that doesn't look at errors. If FTS5 has stopped half-way, it says so once more, with the next statement that needs a savepoint.
                    for _ in 0..2 {
                        let _ = c.execute_batch("INSERT INTO acct SELECT id + 10, n + 1000 FROM acct WHERE id < 3");
                    }
                    let _ = c.execute_batch(ADDS);
                    assert_eq!(c.execute_batch("COMMIT").is_err(), ends, "{what}");
                    db.flush().unwrap();
                    let other = open(&bucket, MODES[0]);
                    let c = other.conn();
                    assert_eq!((is_right(c), all(c).starts_with("1 |")), (Ok(true), !ends), "{what}");
                    c.execute_batch("INSERT INTO tokens(tokens, rank) VALUES ('integrity-check', 1)").unwrap_or_else(|no| panic!("{what}: {no}"));
                    let there: String = c.query_row("SELECT group_concat(n) FROM (SELECT n FROM acct WHERE id < 3 ORDER BY id)", [], |r| r.get(0)).unwrap();
                    assert_eq!(there, "100,200", "{what}: half of a function is saved");
                }
                assert!(ended > 0, "{sql}, beside {beside:?}: the transaction never ended, so it shows nothing");
            });
        }
    });
}

/// A query calls a function for each of its rows, and that one writes, and is through. Then the query itself needs a page, and doesn't get it. What the
/// function has written for the first rows stays. In SQLite, that's so after any error but an I/O error: here, a number is too large, in a local file.
#[test]
fn what_a_function_has_written_stays_as_after_any_other_error() {
    let first = made();
    let sql = |more: &str| format!("SELECT runs('INSERT INTO seen VALUES (' || id || ')'), {more} FROM cold NOT INDEXED");
    let goes_on = |c: &Connection| {
        assert!(!c.is_autocommit());
        c.execute_batch("INSERT INTO log VALUES (2, 'after'); COMMIT").unwrap();
    };
    let there = |c: &Connection| c.query_row("SELECT (SELECT group_concat(id) FROM log) || ' | ' || (SELECT group_concat(id) FROM seen)", [], |r| r.get::<_, String>(0)).unwrap();
    let local = Connection::open_in_memory().unwrap();
    local.execute_batch(TABLES).unwrap();
    let mut shown = 0;
    for at in 0..12 {
        let bucket = like(&first);
        let db = open(&bucket, MODES[at as usize % 4]);
        with_runs(db.conn());
        db.conn().execute_batch("BEGIN; INSERT INTO log VALUES (1, 'before')").unwrap();
        let Some(no) = no(db.conn(), &bucket, at, &sql("length(hex(x))")) else { break };
        if db.conn().is_autocommit() {
            continue; // the function has failed, or something that writes for it
        }
        assert_eq!(no.sqlite_error_code(), Some(ErrorCode::OperationInterrupted), "read {at}: {no}");
        let rows: i64 = db.conn().query_row("SELECT count(*) FROM seen", [], |r| r.get(0)).unwrap();
        goes_on(db.conn());
        db.flush().unwrap();
        // The same in a local file, up to the same row.
        with_runs(&local);
        local.execute_batch("DELETE FROM log; DELETE FROM seen; BEGIN; INSERT INTO log VALUES (1, 'before')").unwrap();
        let ordinary = run(&local, &sql(&format!("abs(CASE id WHEN {rows} THEN -9223372036854775807 - 1 ELSE id END)")));
        assert_eq!(ordinary.is_err(), rows > 0, "{ordinary:?}");
        goes_on(&local);
        if rows > 0 {
            assert_eq!(there(open(&bucket, MODES[0]).conn()), there(&local), "read {at}");
            shown += 1;
        }
    }
    assert!(shown > 0, "the function has never written before the query failed, so it shows nothing");
}

/// The other ways to a page that isn't there: somebody catches up while a transaction is open, an answer of the bucket ends too early, and an overlay on
/// this computer can't be read.
#[test]
fn whatever_is_wrong_with_a_page_leaves_the_transaction_as_it_is() {
    let fails = |c: &Connection, why: &str| {
        let no = run(c, QUERIES[0]).unwrap_err();
        assert_eq!((no.sqlite_error_code(), c.is_autocommit()), (Some(ErrorCode::OperationInterrupted), false), "{why}: {no}");
        assert!(last_vfs_error().is_some_and(|said| said.contains(why)), "{why}: {:?}", last_vfs_error());
    };
    let first = made();

    let bucket = like(&first);
    let mut db = open(&bucket, MODES[0]);
    let writer = db.open_pooled_conn().unwrap();
    writer.execute_batch("PRAGMA cache_size = 5; BEGIN IMMEDIATE").unwrap();
    open(&bucket, MODES[0]).conn().execute_batch("INSERT INTO log VALUES (9, 'theirs'); UPDATE cold SET n = n + 1").unwrap();
    db.catch_up().unwrap();
    fails(&writer, "a newer version was loaded");
    let _ = writer.execute_batch("INSERT INTO log VALUES (1, 'ours'); COMMIT");
    let _ = writer.execute_batch("ROLLBACK");
    writer.execute_batch("INSERT INTO log VALUES (2, 'next')").unwrap();
    assert!(all(open(&bucket, MODES[0]).conn()).starts_with("2,9 |"), "{}", all(&writer));

    let bucket = like(&first);
    let db = open(&bucket, MODES[0]);
    db.conn().execute_batch("BEGIN; INSERT INTO log VALUES (1, 'before')").unwrap();
    bucket.cuts_off.store(true, SeqCst);
    bucket.left.store(3, SeqCst);
    fails(db.conn(), "read decode failed");
    bucket.left.store(ALL, SeqCst);
    db.conn().execute_batch("INSERT INTO log VALUES (2, 'after'); COMMIT").unwrap();
    assert!(all(open(&bucket, MODES[0]).conn()).starts_with("1,2 |"));

    let dir = std::env::temp_dir().join(format!("litebucket-overlay-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let (base, overlay) = (dir.join("base.db"), dir.join("over.lbo"));
    Connection::open(&base).unwrap().execute_batch(TABLES).unwrap();
    let address = format!("file:local?vfs=litebucket&overlay={}", overlay.display());
    Connection::open(format!("{address}&overlay_create=1&base={}", base.display())).unwrap().execute_batch("UPDATE cold SET x = zeroblob(3500)").unwrap();
    let c = Connection::open(&address).unwrap();
    c.execute_batch("PRAGMA cache_size = 5; BEGIN; INSERT INTO log VALUES (1, 'before')").unwrap();
    let whole = std::fs::read(&overlay).unwrap();
    std::fs::OpenOptions::new().write(true).open(&overlay).unwrap().set_len(whole.len() as u64 / 2).unwrap();
    fails(&c, "read failed for pgno");
    std::fs::write(&overlay, whole).unwrap();
    c.execute_batch("INSERT INTO log VALUES (2, 'after'); COMMIT").unwrap();
    drop(c);
    assert!(all(&Connection::open(&address).unwrap()).starts_with("1,2 |"));
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Some of its rows are written by then. None of them stays, and neither does anything else of the transaction.
#[test]
fn a_statement_that_fails_after_writing_ends_the_transaction() {
    let first = made();
    open(&first, MODES[0]).conn().execute_batch("ALTER TABLE cold ADD COLUMN n2 INTEGER DEFAULT 4").unwrap();
    std::thread::scope(|threads| {
        for sql in WRITES {
            let first = &first;
            threads.spawn(move || {
                let (mut failed, began) = (0, Instant::now());
                for (i, at) in places().enumerate() {
                    let mode = MODES[i % 4];
                    let what = format!("{mode:?}, {sql}, read {at}");
                    let bucket = like(first);
                    let db = open(&bucket, mode);
                    let c = db.conn();
                    let before = all(c);
                    c.execute_batch("BEGIN; INSERT INTO log VALUES (1, 'before')").unwrap();
                    let Some(no) = no(c, &bucket, at, sql) else { break };
                    failed += 1;
                    // Unless it has failed before it began: SQLite reads the list of tables first.
                    let ends = c.is_autocommit();
                    let interrupted = no.sqlite_error_code() == Some(ErrorCode::OperationInterrupted);
                    // FTS5 reads with statements of its own, and is interrupted while the statement that writes ends the transaction.
                    assert!(interrupted || ends && no.sqlite_error_code() == Some(ErrorCode::SystemIoFailure), "{what}: {no}");
                    // An app that doesn't look at errors.
                    let _ = c.execute_batch("COMMIT");
                    let is = if ends { before } else { before.replacen(" |", "1 |", 1) };
                    assert_eq!(all(c), is, "{what}");
                    db.flush().unwrap();
                    assert_eq!(all(open(&bucket, MODES[0]).conn()), is, "{what}: in the bucket");
                }
                println!("TOOK {sql}: {failed} reads have failed, after {:?}", began.elapsed());
                assert!(failed > 0, "{sql}: no read has failed, so it shows nothing");
            });
        }
    });
}

/// No error of the bucket at all: another server has written, compacted and cleaned up, and the page is gone that the query needs. Nothing of this
/// transaction can be saved any more, and it has to be all of it. If it has only read so far, it can't write any more, either.
#[test]
fn a_page_that_others_have_cleaned_up_leaves_no_half_transaction() {
    let first = made();
    for (i, has_written) in (0..8).flat_map(|i| [(i, true), (i, false)]) {
        let what = format!("{:?}, has written {has_written}, {i}", MODES[i % 4]);
        let bucket = like(&first);
        let db = open(&bucket, (MODES[i % 4].0, false));
        let c = db.conn();
        c.execute_batch(if has_written { "BEGIN; INSERT INTO log VALUES (1, 'before')" } else { "BEGIN; SELECT count(*) FROM log" }).unwrap();
        if i >= 4 {
            c.query_row("SELECT count(length(x)) FROM cold WHERE id < 9", [], |r| r.get::<_, i64>(0)).unwrap();
        }
        let other = open(&bucket, MODES[0]);
        other.conn().execute_batch("INSERT INTO log VALUES (9, 'theirs'); UPDATE cold SET n = n + 1").unwrap();
        other.compact_and_gc().unwrap();
        // A cleanup deletes these after a while. The snapshot has all of it.
        bucket.objects.lock().unwrap().0.retain(|key, _| !key.contains("/ltx/"));
        let Err(no) = run(c, "SELECT sum(length(x)), sum(n) FROM cold NOT INDEXED") else { panic!("{what}: nothing is gone, so it shows nothing") };
        assert_eq!((no.sqlite_error_code(), c.is_autocommit()), (Some(ErrorCode::OperationInterrupted), false), "{what}: {no}");
        // The app goes on, whatever it hears.
        let after = c.execute_batch("INSERT INTO log VALUES (2, 'after')");
        assert!(has_written || after.is_err(), "{what}: it writes on top of a version that is gone");
        let end = c.execute_batch("COMMIT");
        assert!(!has_written || end.is_err(), "{what}: it said OK");
        let _ = c.execute_batch("ROLLBACK");
        assert!(c.is_autocommit(), "{what}");
        let theirs = all(open(&bucket, MODES[0]).conn());
        assert!(theirs.starts_with("9 |") && theirs.ends_with("| ok"), "{what}: {theirs}");
        // And then it sees what the other one has written, and can write.
        let began = Instant::now();
        while c.execute_batch("INSERT INTO log VALUES (3, 'next')").is_err() {
            assert!(began.elapsed().as_secs() < 10, "{what}: it can't write any more");
            let _ = c.execute_batch("PRAGMA litebucket_catch_up");
        }
        assert!(all(c).starts_with("3,9 |"), "{what}: {}", all(c));
    }
}

/// These give rows, and some of them change something. Either way: if the error isn't one that ends the transaction, nothing has changed.
#[test]
fn whatever_gives_rows_changes_nothing_or_ends_the_transaction() {
    let first = made();
    let more = "CREATE VIRTUAL TABLE places USING rtree(id, x0, x1); INSERT INTO places SELECT id, n, n + 1 FROM cold; ANALYZE; DELETE FROM child WHERE id > 55";
    open(&first, MODES[0]).conn().execute_batch(more).unwrap();
    for sql in [
        "SELECT * FROM places WHERE x0 > 950 AND x1 < 990",
        "SELECT * FROM sqlite_stat1",
        "SELECT * FROM pragma_table_xinfo('cold'), pragma_index_list('cold')",
        "PRAGMA quick_check",
        "PRAGMA foreign_key_check",
        "PRAGMA optimize = 0x10002",
        "PRAGMA incremental_vacuum(5)",
        "ANALYZE",
        "EXPLAIN QUERY PLAN SELECT * FROM cold WHERE n = 5",
    ] {
        for (i, at) in places().enumerate() {
            let what = format!("{:?}, {sql}, read {at}", MODES[i % 4]);
            let bucket = like(&first);
            let db = open(&bucket, MODES[i % 4]);
            let c = db.conn();
            let before = all(c);
            c.execute_batch("BEGIN; INSERT INTO log VALUES (1, 'before')").unwrap();
            let with_it = all(c);
            let Some(no) = no(c, &bucket, at, sql) else { break };
            let ends = no.sqlite_error_code() == Some(ErrorCode::SystemIoFailure);
            assert_eq!((c.is_autocommit(), all(c)), (ends, if ends { before } else { with_it }), "{what}: {no}");
        }
    }
}

/// There's nothing to keep, so programs that look for this error still find it.
#[test]
fn outside_of_a_transaction_it_stays_an_io_error() {
    let first = made();
    for (mode, savepoint) in MODES.into_iter().flat_map(|mode| [(mode, false), (mode, true)]) {
        let bucket = like(&first);
        let db = open(&bucket, mode);
        // One that begins with a savepoint is a transaction, too.
        db.conn().execute_batch(if savepoint { "SAVEPOINT s" } else { "" }).unwrap();
        let no = no(db.conn(), &bucket, 3, QUERIES[0]).unwrap();
        let (code, text) = if savepoint { (ErrorCode::OperationInterrupted, "interrupted") } else { (ErrorCode::SystemIoFailure, "disk I/O error") };
        assert_eq!((no.sqlite_error_code(), no.to_string().as_str()), (Some(code), text), "{mode:?}");
        run(db.conn(), QUERIES[0]).unwrap();
    }
}

/// SQLite's backup goes on after "locked", but behind the page that was missing. The copy had a hole, and it said that it's done. Onto a copy from
/// yesterday, that page kept yesterday's rows, and `integrity_check` said ok. After any other error, the backup is over, also if somebody asks it again.
#[test]
fn a_copy_beside_an_open_query_has_every_page_or_fails() {
    use rusqlite::backup::{Backup, StepResult::Done};
    let rows = |c: &Connection| c.query_row("SELECT group_concat(id || ' ' || n || ' ' || length(x)) FROM (SELECT * FROM cold ORDER BY id)", [], |r| r.get::<_, String>(0)).unwrap();
    let yesterdays = made();
    let first = like(&yesterdays);
    open(&first, MODES[0]).conn().execute_batch("UPDATE cold SET n = n + 1000").unwrap();
    for pages in [-1, 5] {
        for at in places() {
            let what = format!("{pages} pages at a time, read {at}");
            let mut copy = Connection::open_in_memory().unwrap();
            Backup::new(open(&yesterdays, MODES[0]).conn(), &mut copy).unwrap().step(-1).unwrap();
            let bucket = like(&first);
            let db = open(&bucket, MODES[0]);
            let c = db.conn();
            c.execute_batch("BEGIN").unwrap();
            let mut query = c.prepare("SELECT id FROM cold").unwrap();
            let mut open_rows = query.query([]).unwrap();
            open_rows.next().unwrap();
            bucket.only_one.store(true, SeqCst);
            bucket.left.store(at, SeqCst);
            let backup = Backup::new(c, &mut copy).unwrap();
            let said = loop {
                let said = backup.step(pages);
                if !matches!(&said, Ok(is) if *is != Done) {
                    break said;
                }
            };
            let failed = bucket.left.swap(ALL, SeqCst) > ALL / 2;
            assert_eq!(said.is_err(), failed, "{what}: it said {said:?}");
            assert!(!c.is_autocommit(), "{what}: its transaction is over");
            if failed {
                let again = (backup.step(pages), backup.progress().remaining, backup.step(pages), backup.progress().remaining);
                assert!(again.0.is_err() && again.2.is_err() && again.1 == again.3, "{what}: asked again, it goes on: {again:?}");
            }
            drop(backup);
            if !failed {
                assert_eq!(rows(&copy), rows(c), "{what}");
                assert!(at > 9, "{what}: hardly anything was read, so it shows nothing");
                break;
            }
        }
    }
}

#[test]
fn after_one_failed_read_a_query_gives_all_of_its_rows_or_an_error() {
    let first = made();
    // An `integrity_check` gives the error as a row.
    for sql in QUERIES.into_iter().filter(|sql| !sql.starts_with("PRAGMA")) {
        let rows = |c: &Connection| -> rusqlite::Result<Vec<String>> {
            let mut statement = c.prepare(sql)?;
            let columns = statement.column_count();
            statement.query_map([], |r| (0..columns).map(|i| r.get::<_, rusqlite::types::Value>(i).map(|value| format!("{value:?}"))).collect())?.collect()
        };
        let right = rows(open(&first, MODES[0]).conn()).unwrap();
        for at in 0.. {
            let bucket = like(&first);
            let db = open(&bucket, MODES[at as usize % 4]);
            db.conn().execute_batch("BEGIN; INSERT INTO log VALUES (1, 'before')").unwrap();
            bucket.only_one.store(true, SeqCst);
            bucket.left.store(at, SeqCst);
            let said = rows(db.conn());
            let failed = bucket.left.swap(ALL, SeqCst) > ALL / 2;
            assert!(!db.conn().is_autocommit(), "{sql}, read {at}: its transaction is over");
            assert_eq!(said.is_err(), failed, "{sql}, read {at}: {said:?}");
            assert!(failed || said.unwrap() == right, "{sql}, read {at}");
            assert_eq!(rows(db.conn()).unwrap(), right, "{sql}, read {at}, once more");
            if !failed {
                break;
            }
        }
    }
}

/// Who else reads pages without an ordinary statement: a blob that the app has opened, and `VACUUM INTO`.
#[test]
fn a_blob_and_a_vacuum_into_a_file_give_everything_or_an_error() {
    let first = made();
    open(&first, MODES[0]).conn().execute_batch("CREATE TABLE large(t TEXT); INSERT INTO large SELECT hex(randomblob(20000)) FROM cold").unwrap();
    let one = |c: &Connection, sql: &str| c.query_row(sql, [], |r| r.get::<_, String>(0)).unwrap();
    let read = |c: &Connection| {
        let blob = c.blob_open("main", "large", "t", 30, true)?;
        let mut bytes = vec![0; blob.len()];
        blob.read_at_exact(&mut bytes, 0).map(|()| String::from_utf8(bytes).unwrap())
    };
    for at in 0.. {
        let bucket = like(&first);
        let db = open(&bucket, MODES[at as usize % 4]);
        db.conn().execute_batch("BEGIN; INSERT INTO log VALUES (1, 'before')").unwrap();
        bucket.left.store(at, SeqCst);
        let said = read(db.conn());
        let failed = bucket.left.swap(ALL, SeqCst) < 0;
        assert_eq!((said.is_err(), db.conn().is_autocommit()), (failed, failed), "read {at}: {:?}", said.err());
        assert_eq!(read(db.conn()).unwrap(), one(db.conn(), "SELECT t FROM large WHERE rowid = 30"), "read {at}, once more");
        if !failed {
            assert!(at > 2, "hardly anything was read, so it shows nothing");
            break;
        }
    }
    let file = std::env::temp_dir().join(format!("litebucket-vacuum-{}.db", std::process::id()));
    for at in places() {
        let _ = std::fs::remove_file(&file);
        let bucket = like(&first);
        let db = open(&bucket, MODES[0]);
        bucket.left.store(at, SeqCst);
        let said = db.conn().execute("VACUUM INTO ?1", [format!("file:{}?vfs=unix", file.display())]);
        let failed = bucket.left.swap(ALL, SeqCst) < 0;
        assert_eq!(said.is_err(), failed, "read {at}: {said:?}");
        if !failed {
            let rows = "SELECT (SELECT group_concat(t) FROM large) || (SELECT group_concat(id || ' ' || n || ' ' || length(x)) FROM cold)";
            assert_eq!(one(&Connection::open(&file).unwrap(), rows), one(db.conn(), rows));
            assert!(at > 9, "hardly anything was read, so it shows nothing");
            break;
        }
    }
    std::fs::remove_file(&file).unwrap();
}

/// Two connections with `cache=shared` read through the same file. What the other one does at that moment doesn't count, and its transaction stays.
#[test]
fn with_a_shared_cache_only_the_connection_that_reads_counts() {
    let first = made();
    for (reader_begins, code) in [(true, ErrorCode::OperationInterrupted), (false, ErrorCode::SystemIoFailure)] {
        let bucket = like(&first);
        let db = open(&bucket, MODES[0]);
        let shared = || {
            let c = Connection::open_with_flags_and_vfs(db.conn().path().unwrap(), OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_SHARED_CACHE, "litebucket").unwrap();
            c.execute_batch("PRAGMA cache_size = 5").unwrap();
            c
        };
        let (other, reads) = (shared(), shared());
        other.execute_batch("BEGIN; INSERT INTO log VALUES (1, 'before')").unwrap();
        reads.execute_batch(if reader_begins { "BEGIN" } else { "" }).unwrap();
        let no = no(&reads, &bucket, 9, QUERIES[0]).unwrap();
        assert_eq!((no.sqlite_error_code(), reads.is_autocommit(), other.is_autocommit()), (Some(code), !reader_begins, false), "{reader_begins}: {no}");
        run(&reads, QUERIES[0]).unwrap();
        reads.execute_batch(if reader_begins { "COMMIT" } else { "" }).unwrap();
        other.execute_batch("INSERT INTO log VALUES (2, 'after'); COMMIT").unwrap();
        assert!(all(&other).starts_with("1,2 |"), "{reader_begins}: {}", all(&other));
    }
}

/// SQLite first notes where each open query is, also one of the other connection, and needs a page for that. `ROLLBACK TO` only reads for SQLite, and it
/// runs alone here. If it stopped half-way and the transaction stayed, the app would keep what it wanted to take back.
#[test]
fn with_a_shared_cache_going_back_to_a_savepoint_that_fails_ends_the_transaction() {
    let first = made();
    open(&first, MODES[0]).conn().execute_batch("CREATE INDEX by_x ON child(x)").unwrap();
    let mut ended = 0;
    for at in places() {
        let bucket = like(&first);
        let db = open(&bucket, MODES[0]);
        let [ours, theirs] = [0, 1].map(|_| {
            let c = Connection::open_with_flags_and_vfs(db.conn().path().unwrap(), OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_SHARED_CACHE, "litebucket").unwrap();
            c.execute_batch("PRAGMA cache_size = 5").unwrap();
            c
        });
        ours.execute_batch("BEGIN; INSERT INTO log VALUES (1, 'before'); SAVEPOINT s; UPDATE cold SET n = n + 9000 WHERE id < 30").unwrap();
        let mut query = theirs.prepare("SELECT hex(x) FROM child INDEXED BY by_x WHERE x > '' ORDER BY x").unwrap();
        let mut rows = query.query([]).unwrap();
        (0..3).for_each(|_| _ = rows.next().unwrap());
        run(&ours, EVICTS).unwrap();
        let Some(no) = no(&ours, &bucket, at, "ROLLBACK TO s") else { break };
        assert_eq!((no.sqlite_error_code(), ours.is_autocommit()), (Some(ErrorCode::SystemIoFailure), true), "read {at}: {no}");
        ended += 1;
    }
    assert!(ended > 0, "no read has failed, so it shows nothing");
}

/// Two connections of a process, each in a thread of its own. Only its own statements count for each of them.
#[test]
fn what_another_connection_does_at_that_moment_does_not_count() {
    let first = made();
    for mode in MODES {
        let bucket = like(&first);
        let db = open(&bucket, mode);
        let (writes, reads) = (db.open_pooled_conn().unwrap(), db.open_pooled_conn().unwrap());
        reads.execute_batch("PRAGMA cache_size = 5").unwrap();
        reads.execute_batch("BEGIN; SELECT count(*) FROM log").unwrap();
        writes.execute_batch("BEGIN IMMEDIATE; INSERT INTO log VALUES (1, 'before')").unwrap();
        let mut update = writes.prepare("UPDATE cold SET n = n + 1 WHERE id < 9 RETURNING id").unwrap();
        let mut rows = update.query([]).unwrap();
        rows.next().unwrap(); // it's still running, and it writes
        let theirs = Arc::clone(&bucket);
        let (said, reads) = std::thread::spawn(move || (no(&reads, &theirs, 3, QUERIES[0]).unwrap(), reads)).join().unwrap();
        assert_eq!((said.sqlite_error_code(), reads.is_autocommit()), (Some(ErrorCode::OperationInterrupted), false), "{mode:?}: {said}");
        while rows.next().unwrap().is_some() {}
        drop(rows);
        drop(update);
        reads.execute_batch("COMMIT").unwrap();
        writes.execute_batch("INSERT INTO log VALUES (2, 'after'); COMMIT").unwrap();
        assert!(all(&reads).starts_with("1,2 |"), "{mode:?}: {}", all(&reads));
    }
}

/// While a query is still open, another statement of the same connection writes, and fails. Or the query calls a function of the app that writes. Or
/// the app goes back to a savepoint, for which SQLite first has to note where each query is. That one gives no rows and counts as "read only" for SQLite.
#[test]
fn beside_an_open_query_a_statement_that_writes_ends_the_transaction() {
    let first = made();
    open(&first, MODES[0]).conn().execute_batch("CREATE INDEX by_x ON cold(x)").unwrap();
    for others in ["UPDATE cold SET n = n + 5000", "SELECT runs('UPDATE cold SET n = n + 5000 WHERE length(x) > 1') FROM cold WHERE id < 3", "ROLLBACK TO s"] {
        let mut ended = 0;
        for at in places() {
            let bucket = like(&first);
            let db = open(&bucket, MODES[0]);
            let c = db.conn();
            with_runs(c);
            let before = all(c);
            c.execute_batch("BEGIN; INSERT INTO log VALUES (1, 'before'); SAVEPOINT s; UPDATE cold SET n = n + 9000 WHERE id < 30").unwrap();
            let mut query = c.prepare("SELECT hex(x) FROM cold INDEXED BY by_x WHERE x > '' ORDER BY x").unwrap();
            let mut rows = query.query([]).unwrap();
            (0..3).for_each(|_| _ = rows.next().unwrap());
            c.execute_batch("PRAGMA shrink_memory").unwrap();
            let what = format!("{others}, read {at}");
            let Some(no) = no(c, &bucket, at, others) else { break };
            drop(rows);
            drop(query);
            assert_eq!((no.sqlite_error_code(), c.is_autocommit()), (Some(ErrorCode::SystemIoFailure), true), "{what}: {no}");
            ended += 1;
            let _ = c.execute_batch("COMMIT");
            assert_eq!(all(c), before, "{what}");
            assert_eq!(all(open(&bucket, MODES[0]).conn()), before, "{what}: in the bucket");
        }
        assert!(ended > 0, "{others}: nothing that writes has failed, so it shows nothing");
    }
}

const FULL_TEXT: &str = "
    CREATE TABLE notes(id INTEGER PRIMARY KEY, text TEXT);
    CREATE VIRTUAL TABLE found USING fts5(text, content='notes', content_rowid='id');
    CREATE TRIGGER adds AFTER INSERT ON notes BEGIN INSERT INTO found(rowid, text) VALUES (new.id, new.text); END;
    CREATE TRIGGER takes AFTER DELETE ON notes BEGIN INSERT INTO found(found, rowid, text) VALUES ('delete', old.id, old.text); END;
    CREATE VIRTUAL TABLE bare USING fts5(text, content='');
    INSERT INTO notes SELECT id, 'word and ' || hex(randomblob(1500)) FROM cold;
    INSERT INTO bare SELECT text FROM notes;";

/// FTS5 reads with blobs, and an app's own blob looks the same. If the app reads that one beside a write, it hears the error, and nothing else happens.
#[test]
fn beside_an_open_write_the_apps_own_blob_leaves_the_transaction_as_it_is() {
    let first = made();
    for at in 0..2 {
        let bucket = like(&first);
        let db = open(&bucket, MODES[at as usize]);
        let c = db.conn();
        c.execute_batch("BEGIN; INSERT INTO log VALUES (1, 'before'); DELETE FROM docs WHERE rowid = 3").unwrap();
        let mut query = c.prepare("INSERT INTO docs VALUES ('another one') RETURNING rowid").unwrap();
        let mut rows = query.query([]).unwrap();
        rows.next().unwrap().unwrap();
        let mut blob = c.blob_open("main", "cold", "x", 5, true).unwrap();
        run(c, "SELECT count(*) FROM child WHERE x > ''").unwrap();
        bucket.left.store(at, SeqCst);
        let read = std::io::Read::read_exact(&mut blob, &mut [0; 9000]);
        assert!(bucket.left.swap(ALL, SeqCst) < 0 && read.is_err(), "read {at}: {read:?}");
        drop((rows, blob));
        c.execute_batch("INSERT INTO log VALUES (2, 'after'); COMMIT").unwrap_or_else(|no| panic!("read {at}: {no}"));
        db.flush().unwrap();
        let other = open(&bucket, MODES[0]);
        assert_eq!((is_right(other.conn()), all(other.conn()).starts_with("1,2 |")), (Ok(true), true), "read {at}");
    }
}

/// Whether a full-text index is right. SQLite's own check doesn't look at the numbers for the ranks if the texts are nowhere, so they're compared here.
fn index(c: &Connection, table: &str) -> Result<(), String> {
    let numbers = |block: Vec<u8>| {
        let (mut all, mut n) = (Vec::new(), 0u64);
        for b in block {
            n = n << 7 | u64::from(b & 127);
            if b < 128 {
                all.push(std::mem::take(&mut n));
            }
        }
        all
    };
    let says = numbers(c.query_row(&format!("SELECT block FROM {table}_data WHERE id = 1"), [], |r| r.get(0)).unwrap());
    let mut sizes = c.prepare(&format!("SELECT sz FROM {table}_docsize")).unwrap();
    let words: Vec<u64> = sizes.query_map([], |r| Ok(numbers(r.get(0)?)[0])).unwrap().map(Result::unwrap).collect();
    let there = [words.len() as u64, words.iter().sum()];
    let check = c.execute_batch(&format!("INSERT INTO {table}({table}, rank) VALUES ('integrity-check', 1)"));
    if check.is_ok() && says == there { Ok(()) } else { Err(format!("{check:?}, texts and words: it says {says:?}, there are {there:?}")) }
}

/// First, FTS5 reads how many texts and words there are. If this read failed, SQLite rolled everything back in the middle of it, and FTS5 went on with
/// "none". The connection's next write saved that, and the index was damaged for everybody. Most apps fill such a table by triggers.
#[test]
fn a_write_that_fails_does_not_damage_a_full_text_index() {
    let first = made();
    open(&first, MODES[0]).conn().execute_batch(FULL_TEXT).unwrap();
    let mut interrupted = 0;
    for (table, sql) in [
        ("docs", "INSERT INTO docs VALUES ('one more')"),
        ("found", "INSERT INTO notes(text) VALUES ('one more')"),
        ("found", "DELETE FROM notes WHERE id = (SELECT max(id) FROM notes)"),
        ("bare", "INSERT INTO bare VALUES ('one more')"),
    ] {
        for begins in ["", "BEGIN", "BEGIN; INSERT INTO log VALUES (1, 'before'); SAVEPOINT s", "a blob is open", "PRAGMA locking_mode = EXCLUSIVE"] {
            let mut failed = 0;
            for at in 0.. {
                let what = format!("{sql}, {begins:?}, read {at}");
                let bucket = like(&first);
                let db = open(&bucket, MODES[at as usize % 4]);
                let c = db.conn();
                let mut blob = None;
                match begins {
                    "a blob is open" => blob = Some(c.blob_open("main", "cold", "x", 1, true).unwrap()),
                    begins => c.execute_batch(begins).unwrap(),
                }
                let Some(no) = no(c, &bucket, at, sql) else { break };
                failed += 1;
                let code = no.sqlite_error_code();
                interrupted += u32::from(code == Some(ErrorCode::OperationInterrupted));
                assert!(matches!(code, Some(ErrorCode::OperationInterrupted | ErrorCode::SystemIoFailure)), "{what}: {no}");
                assert!(last_vfs_error().is_some_and(|why| why.contains("503")), "{what}: {:?}", last_vfs_error());
                // All of its transaction is gone, not half of it.
                assert!(c.is_autocommit(), "{what}: its transaction is still open");
                // The app's blob stays open meanwhile.
                for _ in 0..2 {
                    c.execute_batch(sql).unwrap_or_else(|no| panic!("{what}: the next one: {no}"));
                }
                drop(blob);
                index(c, table).unwrap_or_else(|no| panic!("{what}: {no}"));
                assert!(all(c).starts_with(" |"), "{what}: half of it is there: {}", all(c));
                db.flush().unwrap();
                let other = open(&bucket, MODES[0]);
                index(other.conn(), table).unwrap_or_else(|no| panic!("{what}, in the bucket: {no}"));
                assert!(all(other.conn()).starts_with(" |"), "{what}: half of it is saved");
            }
            assert!(failed > 0, "{sql}, {begins:?}: no read has failed, so it shows nothing");
        }
    }
    assert!(interrupted > 0, "no read of FTS5 has failed, so it shows nothing");
}
