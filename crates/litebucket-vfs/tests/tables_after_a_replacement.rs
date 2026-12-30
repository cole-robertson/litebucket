//! SQLite reads the list of tables once per connection, and again only if the version of the schema in the
//! file changed. A database that replaces another one can have the same version, but its tables in other
//! places. An app that has it open then reads and writes the wrong ones, without an error.
//!
//! It takes no more than a file that is built from scratch each night, with the same statements, and goes
//! over the last one with `push --force`.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::rusqlite::{Connection, backup::Backup, config::DbConfig};
use litebucket_vfs::*;

#[derive(Default)]
struct Bucket {
    objects: Mutex<BTreeMap<String, (Bytes, String)>>,
    etags: AtomicUsize,
    /// The keys of the objects that somebody read, or tried to.
    reads: Mutex<Vec<String>>,
    /// With 1, no commit gets through.
    is_down: AtomicUsize,
    /// Runs once, right before the next commit is uploaded.
    before_a_commit: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// Everything is deleted right after this thread has listed the commits the next time.
    empty_after_a_listing: Mutex<Option<std::thread::ThreadId>>,
}

impl Bucket {
    fn put(&self, key: &str, body: Vec<u8>, allowed: impl Fn(Option<&str>) -> bool) -> Result<String, S3Error> {
        let mut objects = self.objects.lock().unwrap();
        if !allowed(objects.get(key).map(|(_, etag)| etag.as_str())) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        let etag = format!("\"{}\"", self.etags.fetch_add(1, SeqCst));
        objects.insert(key.into(), (body.into(), etag.clone()));
        Ok(etag)
    }
}

impl BlockingObjectStore for Bucket {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        self.reads.lock().unwrap().push(key.into());
        let found = self.objects.lock().unwrap().get(key).cloned();
        found.map(|(body, etag)| ObjectData { body, etag }).ok_or_else(|| S3Error::NotFound(key.into()))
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
        let run = key.contains("/ltx/").then(|| self.before_a_commit.lock().unwrap().take()).flatten();
        if let Some(run) = run {
            run();
        }
        if key.contains("/ltx/") && self.is_down.load(SeqCst) == 1 {
            return Err(S3Error::Status { status: 503, key: key.into(), body: "SlowDown".into() });
        }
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
        let mut objects = self.objects.lock().unwrap();
        let found = objects.iter().filter(|(key, _)| key.starts_with(prefix));
        let found = found.map(|(k, (b, e))| ListedObject { key: k.clone(), size: b.len() as u64, etag: e.clone() }).collect();
        let me = std::thread::current().id();
        if prefix.ends_with("/ltx/") && self.empty_after_a_listing.lock().unwrap().take_if(|by| *by == me).is_some() {
            objects.clear();
        }
        Ok(found)
    }
    fn metrics_snapshot(&self) -> S3MetricsSnapshot {
        litebucket_cas::S3Metrics::default().snapshot()
    }
    fn reset_metrics(&self) {}
}

const DB: &str = "shop";
const MODES: [SyncMode; 2] = [SyncMode::Batched, SyncMode::Strict];

/// `Batched` with the lease is what Ruby and Laravel do, `Strict` without it what Python and Node do.
fn opts(sync_mode: SyncMode, write_lease: bool) -> S3VfsOptions {
    let mut opts = S3VfsOptions::new(DB);
    opts.sync_mode = sync_mode;
    opts.write_lease = write_lease;
    opts.write_lease_ttl_ms = 1_000;
    opts.auto_refresh_on_lock = true;
    opts.refresh_interval_ms = 50;
    opts
}

fn open(bucket: &Arc<Bucket>, opts: S3VfsOptions) -> S3SqliteDb {
    let db = S3SqliteDb::open_with_store(bucket.clone(), opts).unwrap();
    db.conn().busy_timeout(Duration::from_secs(5)).unwrap();
    db
}

fn temp() -> std::path::PathBuf {
    std::env::temp_dir().join(format!("tables-{}.sqlite3", uuid::Uuid::new_v4()))
}

/// Runs each case on a thread of its own, and says which of them went wrong. Thirty at a time, or they wait for
/// each other's uploads.
fn all<T: Copy + Send + std::fmt::Debug>(cases: Vec<T>, run: impl Fn(T) + Sync) {
    let run = &run;
    let mut wrong = Vec::new();
    for some in cases.chunks(30) {
        std::thread::scope(|s| {
            let started: Vec<_> = some.iter().map(|&case| (case, s.spawn(move || run(case)))).collect();
            wrong.extend(started.into_iter().filter_map(|(case, t)| t.join().is_err().then(|| format!("{case:?}"))));
        });
    }
    assert!(wrong.is_empty(), "{} of {} cases: {wrong:#?}", wrong.len(), cases.len());
}

fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
    let give_up = Instant::now() + Duration::from_secs(20);
    while !done() {
        assert!(Instant::now() < give_up, "waited too long until {what}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// Builds a file with these tables, in this order, and that many users. Returns bytes 24 to 44 of it: what
/// SQLite compares to find out whether its pages are still right, and the version of the schema.
fn push(bucket: &Arc<Bucket>, night: u32, users: u32, order: [&str; 3]) -> Vec<u8> {
    push_and(bucket, night, users, order, "")
}

/// The same, with some more SQL at the end.
fn push_and(bucket: &Arc<Bucket>, night: u32, users: u32, order: [&str; 3], sql: &str) -> Vec<u8> {
    let file = temp();
    let conn = Connection::open(&file).unwrap();
    for table in order {
        let n = if table == "users" { users } else { 9 };
        conn.execute_batch(&format!(
            "CREATE TABLE {table}(id INTEGER PRIMARY KEY, v TEXT);
             WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < {n}) INSERT INTO {table} SELECT i, '{table} {night}' FROM n;"
        ))
        .unwrap();
    }
    conn.execute_batch(sql).unwrap();
    drop(conn);
    push_sqlite_file_with_store(bucket.clone(), DB, &file, night > 1).unwrap();
    let start = std::fs::read(&file).unwrap()[24..44].to_vec();
    std::fs::remove_file(&file).unwrap();
    start
}

/// A commit that changes nothing in the tables. (For `SET v = v`, SQLite writes nothing, and there is none.)
const A_COMMIT: &str = "BEGIN IMMEDIATE; INSERT INTO orders VALUES (5000, ''); DELETE FROM orders WHERE id = 5000; COMMIT";

/// Where the list of tables is when the app opens the database: all of it on page 1, or on other pages, and page
/// 1 only says on which. Then a connection can't compare it, and only the triggers tell that it is another one.
/// It has to be long already when the app reads it: from short to long is another list by itself.
#[derive(Clone, Copy, Debug, PartialEq)]
enum List {
    Short,
    Long,
}

impl List {
    const BOTH: [Self; 2] = [Self::Short, Self::Long];

    /// More tables, if it has to be long.
    fn more(self) -> String {
        let tables = if self == Self::Long { 90 } else { 0 };
        (0..tables).map(|i| format!("CREATE TABLE t{i}(id INTEGER PRIMARY KEY, name TEXT);")).collect()
    }

    /// Whether it really is so in the bucket.
    fn check(self, bucket: &Arc<Bucket>) {
        let file = temp();
        pull_sqlite_file_with_store(bucket.clone(), DB, &file, None).unwrap();
        let leaf = std::fs::read(&file).unwrap()[100] == 13;
        std::fs::remove_file(&file).unwrap();
        assert_eq!(leaf, self == Self::Short, "{self:?}");
    }
}

const USUAL: [&str; 3] = ["users", "orders", "prices"];

/// What is in the three tables, and whether the database is whole. All of it at one moment.
fn tables(conn: &Connection) -> String {
    let whole = conn.is_autocommit().then(|| conn.execute_batch("BEGIN"));
    let look = |sql: &str| conn.query_row(sql, [], |r| r.get::<_, Option<String>>(0)).map_or_else(|e| e.to_string(), |v| v.unwrap_or_default());
    let all = USUAL.map(|t| look(&format!("SELECT group_concat(v || ' x' || n, ', ') FROM (SELECT v, count(*) n FROM {t} GROUP BY v ORDER BY v)")));
    let check = look("SELECT integrity_check FROM pragma_integrity_check LIMIT 1");
    if whole.is_some() {
        let _ = conn.execute_batch("COMMIT");
    }
    format!("{check} | {}", all.join(" | "))
}

fn night(night: u32, users: u32, mine: &str) -> String {
    format!("ok | users {night} x{users} | {mine}orders {night} x9 | prices {night} x9")
}

fn schema_version(conn: &Connection) -> u32 {
    conn.query_row("PRAGMA schema_version", [], |r| r.get::<_, i64>(0)).unwrap() as u32
}

/// The end of every test: the bucket has the version that SQLite would have written without LiteBucket.
fn the_bucket_has(bucket: &Arc<Bucket>, version: u32, content: &str) {
    let new = open(bucket, opts(SyncMode::Strict, false));
    assert_eq!((schema_version(new.conn()), tables(new.conn())), (version, content.to_string()), "a new process");
    new.verify_ltx_chain().unwrap();
    let file = temp();
    pull_sqlite_file_with_store(bucket.clone(), DB, &file, None).unwrap();
    let raw = std::fs::read(&file).unwrap();
    assert_eq!(raw[40..44], version.to_be_bytes(), "in the file that `pull` gives");
    assert_eq!(tables(&Connection::open(&file).unwrap()), content);
    std::fs::remove_file(&file).unwrap();
}

/// Every connection of the process has to notice: one that has prepared statements, one that is in the
/// middle of a read, and one that nobody uses for a while.
#[test]
fn each_night_a_new_file() {
    let mut cases = Vec::new();
    for sync_mode in MODES {
        for write_lease in [true, false] {
            for list in List::BOTH {
                cases.extend([(1000, 1000), (1000, 1100), (1000, 3000), (3000, 1000)].map(|(a, b)| (sync_mode, write_lease, a, b, list)));
            }
        }
    }
    all(cases, |(sync_mode, write_lease, users, then, list)| {
        let bucket = Arc::new(Bucket::default());
        push_and(&bucket, 1, users, USUAL, &list.more());
        list.check(&bucket);
        let version = schema_version(open(&bucket, opts(SyncMode::Strict, false)).conn());
        let app = open(&bucket, opts(sync_mode, write_lease));
        let (reads, idle) = (app.open_pooled_conn().unwrap(), app.open_pooled_conn().unwrap());
        for conn in [app.conn(), &reads, &idle] {
            assert_eq!(tables(conn), night(1, users, ""));
        }
        let mut prepared = app.conn().prepare("SELECT v FROM orders WHERE id = 1").unwrap();
        let mut first = || prepared.query_row([], |r| r.get::<_, String>(0)).unwrap_or_else(|e| e.to_string());
        let mut half = reads.prepare("SELECT v FROM orders").unwrap();
        let mut half = half.query([]).unwrap();
        let mut seen = vec![half.next().unwrap().unwrap().get::<_, String>(0).unwrap()];

        push_and(&bucket, 2, then, USUAL, &list.more());
        // As long as somebody reads, everybody stays on the old one.
        for _ in 0..6 {
            std::thread::sleep(Duration::from_millis(30));
            assert_eq!(first(), "orders 1");
        }
        while let Ok(Some(row)) = half.next() {
            seen.push(row.get(0).unwrap());
        }
        assert!(seen.iter().all(|v| v == "orders 1"), "a read that had begun: {seen:?}");
        drop(half);

        wait_until("the new one is there", || {
            let v = first();
            assert!(["orders 1", "orders 2"].contains(&v.as_str()), "a prepared statement: {v}");
            v == "orders 2"
        });
        assert_eq!(tables(app.conn()), night(2, then, ""), "the connection that reads all the time");
        for id in 100..103 {
            reads.execute("INSERT INTO orders VALUES (?1, 'mine')", [id]).unwrap();
        }
        app.flush().unwrap();
        for (who, conn) in [("the one that wrote", &reads), ("the one that did nothing", &idle), ("the first one", app.conn())] {
            assert_eq!(tables(conn), night(2, then, "mine x3, "), "{who}");
        }
        the_bucket_has(&bucket, version, &night(2, then, "mine x3, "));
    });
}

/// Everything that SQLite looks at is the same: the change counter, the number of pages, and the version.
/// Only the tables are in another order.
#[test]
fn nothing_but_the_tables_differs() {
    all(MODES.to_vec(), |sync_mode| {
        let bucket = Arc::new(Bucket::default());
        let before = push(&bucket, 1, 9, USUAL);
        let app = open(&bucket, opts(sync_mode, sync_mode == SyncMode::Batched));
        assert_eq!(tables(app.conn()), night(1, 9, ""));
        for (n, order) in [(2, ["prices", "orders", "users"]), (3, ["orders", "users", "prices"])] {
            assert_eq!(push(&bucket, n, 9, order), before);
            wait_until("the new one is there", || {
                let now = tables(app.conn());
                assert!([night(n - 1, 9, ""), night(n, 9, "")].contains(&now), "{now}");
                now == night(n, 9, "")
            });
        }
        app.conn().execute("INSERT INTO orders VALUES (100, 'mine')", []).unwrap();
        app.flush().unwrap();
        the_bucket_has(&bucket, 3, &night(3, 9, "mine x1, "));
    });
}

/// Three connections of one pool: from before the first replacement, from after it, and from after the
/// second one. Each of them has page 1 with another version, and all of them write.
#[test]
fn connections_from_three_databases() {
    let mut cases = Vec::new();
    for sync_mode in MODES {
        cases.extend([(sync_mode, true, false), (sync_mode, false, false), (sync_mode, true, true), (sync_mode, false, true)]);
    }
    all(cases, |(sync_mode, write_lease, open_transaction)| {
        let bucket = Arc::new(Bucket::default());
        push(&bucket, 1, 1000, USUAL);
        let app = open(&bucket, opts(sync_mode, write_lease));
        let mut conns = Vec::new();
        let mut version = 3;
        for n in 1..4 {
            if n > 1 {
                push(&bucket, n, 1000 * n, USUAL);
                version = 3;
            }
            let conn = app.open_pooled_conn().unwrap();
            conn.busy_timeout(Duration::from_millis(300)).unwrap();
            wait_until("the new one is there", || tables(&conn) == night(n, 1000 * n, ""));
            conns.push(conn);
        }
        let mut mine = 0;
        if open_transaction {
            // The first one has begun, on what is the newest now. Then that is replaced as well.
            conns[0].execute_batch("BEGIN").unwrap();
            assert_eq!(tables(&conns[0]), night(3, 3000, ""));
            push(&bucket, 4, 4000, USUAL);
            std::thread::sleep(Duration::from_millis(150));
            let told = conns[0].execute("INSERT INTO orders VALUES (99, 'too late')", []).and_then(|_| conns[0].execute_batch("COMMIT"));
            let told = told.map_err(|e| e.to_string()).and_then(|()| app.flush().map_err(|e| e.to_string()));
            assert!(told.is_err(), "a transaction from before the replacement said OK");
            let _ = conns[0].execute_batch("ROLLBACK");
            wait_until("the new one is there", || tables(&conns[1]) == night(4, 4000, ""));
        }
        let n = if open_transaction { 4 } else { 3 };
        for round in 0..3 {
            for (i, conn) in conns.iter().enumerate() {
                wait_until("it can write", || conn.execute("INSERT INTO orders VALUES (?1, 'mine')", [100 + 10 * round + i as i64]).is_ok());
                mine += 1;
                if round == 1 {
                    wait_until("it can write", || conn.execute_batch(&format!("CREATE TABLE more{i}(v)")).is_ok());
                    version += 1;
                }
                app.flush().unwrap();
            }
        }
        for conn in &conns {
            assert_eq!(tables(conn), night(n, 1000 * n, &format!("mine x{mine}, ")));
        }
        the_bucket_has(&bucket, version, &night(n, 1000 * n, &format!("mine x{mine}, ")));
    });
}

/// Afterwards the tables change again: by another process, by the app itself, and by both in turns. And
/// then it is replaced again.
#[test]
fn the_tables_change_afterwards() {
    all(MODES.to_vec(), |sync_mode| {
        let bucket = Arc::new(Bucket::default());
        push(&bucket, 1, 1000, USUAL);
        let app = open(&bucket, opts(sync_mode, true));
        assert_eq!(tables(app.conn()), night(1, 1000, ""));
        let write = |db: &S3SqliteDb, sql: &str| {
            wait_until(sql, || db.conn().execute_batch(sql).is_ok());
            db.flush().unwrap();
        };
        for n in 2..5 {
            push(&bucket, n, 1000 * n, USUAL);
            let other = open(&bucket, opts(SyncMode::Strict, true));
            write(&other, "CREATE TABLE theirs(v)");
            write(&app, "INSERT INTO orders VALUES (100, 'mine')");
            write(&app, "CREATE TABLE mine(v)");
            write(&app, "INSERT INTO mine VALUES ('mine')");
            write(&other, "INSERT INTO mine VALUES ('theirs')");
            write(&other, "CREATE TABLE more(v)");
            write(&app, "INSERT INTO more VALUES ('mine')");
            for db in [&app, &other] {
                wait_until("both have it all", || {
                    let sql = "SELECT (SELECT group_concat(v) FROM mine) || ' ' || (SELECT group_concat(v) FROM more)";
                    db.conn().query_row(sql, [], |r| r.get::<_, String>(0)).is_ok_and(|v| v == "mine,theirs mine")
                });
            }
            the_bucket_has(&bucket, 6, &night(n, 1000 * n, "mine x1, "));
        }
    });
}

/// Whatever SQLite makes from page 1 on a connection that sees another version is sound, and what gets into
/// the bucket has the real one.
#[test]
fn copies_and_vacuum() {
    all(MODES.to_vec(), |sync_mode| {
        let bucket = Arc::new(Bucket::default());
        push(&bucket, 1, 1000, USUAL);
        let app = open(&bucket, opts(sync_mode, true));
        assert_eq!(tables(app.conn()), night(1, 1000, ""));
        push(&bucket, 2, 3000, USUAL);
        wait_until("the new one is there", || tables(app.conn()) == night(2, 3000, ""));

        let (into, backup) = (temp(), temp());
        app.conn().execute("VACUUM INTO ?1", [format!("file:{}?vfs=unix", into.display())]).unwrap();
        let mut to = Connection::open(&backup).unwrap();
        Backup::new(app.conn(), &mut to).unwrap().run_to_completion(1000, Duration::ZERO, None).unwrap();
        drop(to);
        for file in [into, backup] {
            let copy = Connection::open(&file).unwrap();
            copy.execute_batch("CREATE TABLE more(v); DROP TABLE more").unwrap();
            assert_eq!(tables(&copy), night(2, 3000, ""));
            std::fs::remove_file(&file).unwrap();
        }
        the_bucket_has(&bucket, 3, &night(2, 3000, ""));

        app.conn().execute_batch("DELETE FROM users WHERE id > 2000; VACUUM").unwrap();
        app.flush().unwrap();
        assert_eq!(tables(app.conn()), night(2, 2000, ""));
        the_bucket_has(&bucket, 4, &night(2, 2000, ""));
        app.compact_and_gc().unwrap();
        app.conn().execute("INSERT INTO orders VALUES (100, 'mine')", []).unwrap();
        app.flush().unwrap();
        the_bucket_has(&bucket, 4, &night(2, 2000, "mine x1, "));
    });
}

/// How the server of the old release gets to see the restore and the new migration. Each case checks that it
/// was really so.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Seen {
    OneByOne,
    InOneGo,
    /// Only a snapshot is left of both.
    Compacted,
    /// The restore was merged with other commits, as it is done with those older than five minutes.
    Merged,
    /// And another one of them made the file longer, with pages that it didn't write. So that the merged one
    /// doesn't have every page.
    MergedAndGrown,
}

impl Seen {
    fn merged(self) -> bool {
        [Self::Merged, Self::MergedAndGrown].contains(&self)
    }
}

const LONGER: &str = "INSERT INTO users SELECT id + 5000, v FROM users";
const SHORTER: &str = "DELETE FROM users WHERE id > 100; VACUUM";

/// A bad migration is undone with `restore`, and another one is deployed. The last server of the old release
/// is still running. What the bad one did `besides` makes the database longer, or shorter. What was there
/// `before` belongs to both.
fn restored(mut o: S3VfsOptions, list: List, before: &str, besides: &str, seen: Seen, writes: bool) {
    let waits = o.flush_interval_ms == 0; // nothing is uploaded unless it is told to
    if seen != Seen::OneByOne {
        o.refresh_interval_ms = 0; // or it looks in the background, before all of it is there
    }
    let bucket = Arc::new(Bucket::default());
    // Free pages belong to the database too.
    push_and(&bucket, 1, 1000, USUAL, &format!("{} CREATE TABLE gone AS SELECT * FROM users; DROP TABLE gone; {before}", list.more()));
    list.check(&bucket);
    let app = open(&bucket, o);
    assert_eq!(tables(app.conn()), night(1, 1000, ""));
    let run = |sql: &str| {
        app.conn().execute_batch(sql).unwrap();
        app.flush().unwrap();
    };
    let in_the_bucket = || schema_version(open(&bucket, opts(SyncMode::Strict, false)).conn());
    let (good, version) = (app.current_txid(), in_the_bucket());
    run(besides);
    let changes = in_the_bucket() - version;
    run("CREATE TABLE bad(v)");
    while seen.merged() && app.current_txid() % 4 != 1 {
        run(A_COMMIT); // so that the restore is the first of the four that are merged
    }
    if waits {
        app.conn().execute("INSERT INTO bad VALUES ('waits')", []).unwrap();
        assert_eq!(app.stats().staged_commits, 1);
    } else {
        app.release_write_lease();
    }
    let knows = app.current_txid();
    if waits {
        // Up to v0.8.3, a command doesn't ask for the write lease. If it did, the app would upload that commit first.
        bucket.delete_object(&format!("{DB}/write_lock.json")).unwrap();
    }
    restore_in_place_with_store(bucket.clone(), DB, good, None).unwrap();
    let restore = format!("{DB}/ltx/{:016x}.ltx", knows + 1);
    let header = ltx::LtxHeader::decode(&bucket.get_object(&restore).unwrap().body).unwrap();
    assert!(header.is_chunk_commit() || header.page_count == header.commit_pages, "{header:?}");
    if seen == Seen::OneByOne {
        wait_until("the restore is there", || app.conn().execute_batch("SELECT * FROM bad").is_err());
        assert_eq!(app.current_txid(), knows + 1);
    }
    let mut o = opts(SyncMode::Strict, false);
    if seen == Seen::Compacted || seen.merged() {
        o.retain_txids = 1; // the commits themselves go away
    }
    if seen.merged() {
        o.retain_duration_secs = 3_600;
    }
    let other = open(&bucket, o);
    // As many changes as the bad one made, so that the version is the same again.
    let more: String = (0..changes).map(|i| format!("CREATE TABLE more{i}(v);")).collect();
    other.conn().execute_batch(&format!("BEGIN; {more} CREATE TABLE better(v); COMMIT")).unwrap();
    if seen == Seen::MergedAndGrown {
        // These pages are free again before the commit. SQLite doesn't write them.
        let grows = "INSERT INTO orders SELECT id + 1000, hex(randomblob(1500)) FROM users; DELETE FROM orders WHERE id > 1000";
        other.conn().execute_batch(&format!("BEGIN; {grows}; COMMIT")).unwrap();
    } else {
        other.conn().execute_batch(A_COMMIT).unwrap();
    }
    other.conn().execute_batch("INSERT INTO orders VALUES (100, 'mine')").unwrap();
    other.conn().execute_batch(A_COMMIT).unwrap();
    if seen == Seen::Compacted || seen.merged() {
        other.compact_and_gc().unwrap();
        let mut pieces = bucket.list_prefix("shop/ltx/").unwrap();
        pieces.retain(|o| o.key.contains("-l1-"));
        let pieces = pieces.iter().map(|o| ltx::LtxHeader::decode(&bucket.get_object(&o.key).unwrap().body).unwrap());
        let all: Vec<_> = pieces.clone().map(|p| (p.min_txid, p.max_txid, p.page_count, p.commit_pages)).collect();
        let every_page: Vec<bool> = pieces.filter(|p| p.min_txid == knows + 1).map(|p| p.page_count == p.commit_pages).collect();
        let expected: &[bool] = match seen {
            Seen::Merged => &[true],
            Seen::MergedAndGrown => &[false],
            _ => &[],
        };
        assert_eq!(every_page, expected, "merged with the restore, and whether it has every page. The restore is {}, there is {all:?}", knows + 1);
    }
    let there = |key: &str| bucket.objects.lock().unwrap().contains_key(key);
    assert_eq!(there(&restore), [Seen::OneByOne, Seen::InOneGo].contains(&seen));
    if seen != Seen::OneByOne {
        assert_eq!(app.current_txid(), knows, "it has seen some of it before");
    }
    bucket.reads.lock().unwrap().clear();
    if waits {
        assert_eq!(app.stats().staged_commits, 1, "it was uploaded before");
        assert!(app.flush().is_err(), "nobody said that a commit is lost");
    }
    std::thread::sleep(Duration::from_millis(100));
    let mut told = Vec::new();
    for round in 0..20 {
        if round == 5 && seen != Seen::OneByOne {
            // Now it has looked: at the commits themselves, or at a snapshot, because they are gone.
            let reads = bucket.reads.lock().unwrap().clone();
            assert!(app.current_txid() > knows, "it has not seen it yet");
            assert_eq!(reads.contains(&restore), seen == Seen::InOneGo, "{reads:?}");
            assert!(seen == Seen::InOneGo || reads.contains(&format!("{DB}/manifest.json")), "{reads:?}");
        }
        if writes {
            told.push(app.conn().execute("INSERT INTO bad VALUES ('for the bad one')", []).map_err(|e| e.to_string()));
            told.push(app.flush().map(usize::from).map_err(|e| e.to_string()));
        } else {
            told.push(app.conn().query_row("SELECT count(*) FROM bad", [], |r| r.get::<_, i64>(0)).map(|n| n as usize).map_err(|e| e.to_string()));
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    let last = app.conn().query_row("SELECT count(*) FROM bad", [], |r| r.get::<_, i64>(0)).map_err(|e| e.to_string());
    let better = |db: &S3SqliteDb| db.conn().query_row("SELECT count(*) FROM better", [], |r| r.get::<_, i64>(0)).map_err(|e| e.to_string());
    let new = better(&open(&bucket, opts(SyncMode::Strict, false)));
    let right = last.as_ref().is_err_and(|e| e.contains("no such table: bad")) && new == Ok(0) && better(&app) == Ok(0);
    assert!(right, "the old table for the app: {last:?}. Rows in the new one: {new:?}. {told:?}");
    the_bucket_has(&bucket, version + changes + 1, &night(1, 1000, "mine x1, "));
}

fn merge_at_once() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    // SAFETY: before any other thread of this test reads them.
    ONCE.call_once(|| unsafe {
        std::env::set_var("LITEBUCKET_L1_ROLLUP_WINDOW", "4");
        std::env::set_var("LITEBUCKET_L1_MIN_AGE_SECS", "0");
        // Not by blocks of the wall clock: one could end between two of the commits, and they would be merged in two parts.
        std::env::set_var("LITEBUCKET_L1_BUCKET_SECS", "0");
    });
}

#[test]
fn another_migration_after_a_restore() {
    merge_at_once();
    let mut cases = Vec::new();
    for sync_mode in MODES {
        for besides in ["", LONGER, SHORTER] {
            for seen in [Seen::OneByOne, Seen::InOneGo, Seen::Compacted, Seen::Merged, Seen::MergedAndGrown] {
                for list in List::BOTH {
                    cases.extend([true, false].map(|writes| (sync_mode, besides, seen, writes, list)));
                }
            }
        }
    }
    all(cases, |(sync_mode, besides, seen, writes, list)| restored(opts(sync_mode, true), list, "", besides, seen, writes));
}

/// The app runs the restore itself, as a console or a job does. Its other connections have to notice too.
#[test]
fn a_restore_inside_the_app() {
    let cases = List::BOTH.iter().flat_map(|&list| MODES.map(|sync_mode| (sync_mode, list))).collect();
    all(cases, |(sync_mode, list)| {
        let bucket = Arc::new(Bucket::default());
        push_and(&bucket, 1, 1000, USUAL, &list.more());
        list.check(&bucket);
        let version = schema_version(open(&bucket, opts(SyncMode::Strict, false)).conn());
        let app = open(&bucket, opts(sync_mode, true));
        let conn = app.open_pooled_conn().unwrap();
        let good = app.current_txid();
        app.conn().execute_batch("CREATE TABLE bad(v)").unwrap();
        app.flush().unwrap();
        wait_until("both know it", || [app.conn(), &conn].iter().all(|c| c.execute_batch("SELECT * FROM bad").is_ok()));
        app.release_write_lease();
        restore_in_place_with_store(bucket.clone(), DB, good, None).unwrap();
        // The new migration runs in another process, before anybody here has read again.
        open(&bucket, opts(SyncMode::Strict, false)).conn().execute_batch("CREATE TABLE better(v)").unwrap();
        for c in [app.conn(), &conn] {
            wait_until("it is there", || c.execute_batch("SELECT * FROM better").is_ok());
            assert!(c.execute_batch("INSERT INTO bad VALUES ('for the bad one')").unwrap_err().to_string().contains("no such table: bad"));
        }
        the_bucket_has(&bucket, version + 1, &night(1, 1000, ""));
    });
}

/// Above 16 MB, a restore is written in another way.
#[test]
fn another_migration_after_a_restore_above_16_mb() {
    merge_at_once();
    let some = [(LONGER, Seen::OneByOne, true), ("", Seen::InOneGo, true), (SHORTER, Seen::InOneGo, false), ("", Seen::Compacted, false)];
    let cases = List::BOTH.iter().flat_map(|&list| some.map(|(besides, seen, writes)| (list, besides, seen, writes))).collect();
    let big = "CREATE TABLE big(b); INSERT INTO big VALUES (zeroblob(17000000))";
    all(cases, |(list, besides, seen, writes)| restored(opts(SyncMode::Batched, true), list, big, besides, seen, writes));
}

/// The app has a commit that was acknowledged and waits for its upload. It belongs to what was undone, and is
/// reported as lost.
#[test]
fn another_migration_after_a_restore_while_a_commit_waits() {
    merge_at_once();
    let cases = List::BOTH.iter().flat_map(|&list| [Seen::InOneGo, Seen::Compacted, Seen::MergedAndGrown].map(|seen| (list, seen))).collect();
    all(cases, |(list, seen)| {
        let mut o = opts(SyncMode::Batched, true);
        o.flush_interval_ms = 0;
        restored(o, list, "", "", seen, true);
    });
}

/// Two servers of a rolling deploy change the tables at the same time. The change of this one is lost, and it
/// is told. But SQLite already has the version that the other one's change has now.
///
/// Without the write lease, the change has said OK and waits for its upload. With the lease, `COMMIT` uploads
/// it, and only other connections of the process can have seen it before.
#[test]
fn a_migration_that_is_lost() {
    let cases = List::BOTH.iter().flat_map(|&list| [false, true].map(|write_lease| (write_lease, list))).collect();
    all(cases, |(write_lease, list)| {
        let bucket = Arc::new(Bucket::default());
        push_and(&bucket, 1, 1000, USUAL, &list.more());
        list.check(&bucket);
        let version = schema_version(open(&bucket, opts(SyncMode::Strict, false)).conn());
        let mut o = opts(SyncMode::Batched, write_lease);
        o.flush_interval_ms = 0;
        let app = open(&bucket, o);
        let conn = || {
            let conn = app.open_pooled_conn().unwrap();
            conn.busy_timeout(Duration::from_secs(5)).unwrap();
            conn
        };
        // One of them writes later, one only reads, and one is not used again until the end.
        let others = [conn(), conn(), conn()];
        app.conn().execute("INSERT INTO orders VALUES (100, 'mine')", []).unwrap();
        app.flush().unwrap();
        // While `mine` is uploaded: the others read it, and then the other server is faster.
        let (tx, rx) = std::sync::mpsc::channel();
        let theirs = Arc::clone(&bucket);
        *bucket.before_a_commit.lock().unwrap() = Some(Box::new(move || {
            for conn in &others {
                conn.execute_batch("SELECT * FROM mine").unwrap();
            }
            let other = open(&theirs, opts(SyncMode::Strict, false));
            other.conn().execute_batch("BEGIN; CREATE TABLE theirs(v); INSERT INTO theirs VALUES ('theirs'); COMMIT").unwrap();
            tx.send(others).unwrap();
        }));
        let change = app.conn().execute_batch("CREATE TABLE mine(v)").map_err(|e| e.to_string());
        assert_eq!(change.is_err(), write_lease, "{change:?}");
        let flush = app.flush();
        assert!(change.is_err() || flush.is_err(), "nobody said that it is lost");

        let [writes, reads, idle] = rx.recv().unwrap();
        let look = |c: &Connection, table: &str| {
            c.query_row(&format!("SELECT group_concat(DISTINCT v) || ' x' || count(*) FROM {table}"), [], |r| r.get::<_, String>(0)).map_err(|e| e.to_string())
        };
        let mut told = Vec::new();
        for _ in 0..20 {
            for (who, conn) in [("the one that changed the tables", app.conn()), ("the one that writes", &writes)] {
                let insert = conn.execute("INSERT INTO mine VALUES ('mine')", []).map_err(|e| e.to_string());
                told.push((who, insert.map(|n| n.to_string()), app.flush().is_ok()));
            }
            told.push(("the one that reads", look(&reads, "mine"), true));
            std::thread::sleep(Duration::from_millis(20));
        }
        told.push(("the idle one", look(&idle, "mine"), true));
        told.push(("a new one", look(&conn(), "mine"), true));
        let no_table = |e: &String| e.contains("no such table: mine");
        for who in ["the one that changed the tables", "the one that writes", "the one that reads", "the idle one", "a new one"] {
            let last = told.iter().rev().find(|t| t.0 == who).unwrap();
            assert!(last.1.as_ref().is_err_and(no_table), "with the lease: {write_lease}. {who}: {:?}", last.1);
        }
        let never = told.iter().filter(|t| t.0.contains("read") && t.1.is_ok()).collect::<Vec<_>>();
        assert!(never.is_empty(), "it read the other table: {never:?}");
        let new = open(&bucket, opts(SyncMode::Strict, false));
        for conn in [new.conn(), app.conn(), &writes, &reads, &idle] {
            assert_eq!(look(conn, "theirs"), Ok("theirs x1".into()), "with the lease: {write_lease}");
        }
        the_bucket_has(&bucket, version + 1, &night(1, 1000, "mine x1, "));
    });
}

/// A connection that sees another version than the bucket has changes the tables in a transaction that doesn't
/// fit into its memory. Parts of it, and then all of it, are rolled back.
#[test]
fn a_large_transaction_that_is_rolled_back() {
    all(MODES.to_vec(), |sync_mode| {
        let bucket = Arc::new(Bucket::default());
        push(&bucket, 1, 1000, USUAL);
        let app = open(&bucket, opts(sync_mode, true));
        assert_eq!(tables(app.conn()), night(1, 1000, ""));
        push(&bucket, 2, 3000, USUAL);
        wait_until("the new one is there", || tables(app.conn()) == night(2, 3000, ""));
        assert!(schema_version(app.conn()) != 3);
        let sql = |sql: &str| app.conn().execute_batch(sql).unwrap();
        let rows = "SELECT id, hex(randomblob(300)) FROM users";
        sql("PRAGMA cache_size = 1");
        for end in ["ROLLBACK", "COMMIT"] {
            let given = schema_version(app.conn());
            sql(&format!("BEGIN IMMEDIATE; CREATE TABLE a(id, v); INSERT INTO a {rows}"));
            sql(&format!("SAVEPOINT s; CREATE TABLE b(id, v); CREATE INDEX i ON a(v); INSERT INTO b {rows}; UPDATE users SET v = v || 'x'"));
            sql(&format!("ROLLBACK TO s; CREATE TABLE c(id, v); INSERT INTO c {rows}; DROP TABLE c"));
            assert_eq!(schema_version(app.conn()).wrapping_sub(given), 3);
            sql(end);
            app.flush().unwrap();
            let version = if end == "COMMIT" { 6 } else { 3 };
            the_bucket_has(&bucket, version, &night(2, 3000, ""));
        }
        sql("INSERT INTO orders VALUES (100, 'mine')");
        app.flush().unwrap();
        the_bucket_has(&bucket, 6, &night(2, 3000, "mine x1, "));
    });
}

/// Two databases with the same schema version take turns. SQLite must not get a version again that it had
/// before. And the app changes the tables itself, too: that is no replacement, and costs one more look at most.
#[test]
fn back_and_forth() {
    all(MODES.to_vec(), |sync_mode| {
        let bucket = Arc::new(Bucket::default());
        push(&bucket, 1, 9, USUAL);
        let app = open(&bucket, opts(sync_mode, false));
        let second = app.open_pooled_conn().unwrap();
        let mut had = vec![[3, 3]];
        for n in 2..10 {
            let order = if n % 2 == 0 { ["prices", "orders", "users"] } else { USUAL };
            push(&bucket, n, 9, order);
            for conn in [app.conn(), &second] {
                wait_until("the new one is there", || tables(conn) == night(n, 9, ""));
            }
            let now = [app.conn(), &second].map(schema_version);
            assert!(had.iter().all(|before| before[0] != now[0] && before[1] != now[1]), "{had:?}, now {now:?}");
            had.push(now);
        }
        let other = open(&bucket, opts(SyncMode::Strict, false));
        for i in 1..6 {
            wait_until("it can write", || app.conn().execute_batch(&format!("CREATE TABLE own{i}(v)")).is_ok());
            app.flush().unwrap();
            let mut had = vec![schema_version(app.conn())];
            // Others commit, so that SQLite reads page 1 again.
            for _ in 0..3 {
                wait_until("it can write", || {
                    let done = other.conn().execute_batch(A_COMMIT);
                    if done.is_err() {
                        let _ = other.conn().execute_batch("ROLLBACK"); // or the next `BEGIN` fails
                    }
                    done.is_ok()
                });
                wait_until("it has seen that", || app.conn().execute_batch("SELECT * FROM users").is_ok() && app.current_txid() == other.current_txid());
                had.push(schema_version(app.conn()));
            }
            had.dedup();
            assert!(had.len() <= 2, "migration {i}: the tables were read again {} times", had.len() - 1);
        }
        the_bucket_has(&bucket, 8, &night(9, 9, ""));
    });
}

/// The database is deleted and made again. The app first puts the commits of the new one on its old pages: that
/// is a bug of its own. So page 1 already has the new list of tables, and nothing said that it was replaced.
/// Once the app has loaded the new one completely, everything has to be right.
#[test]
fn the_new_list_came_before_the_rest() {
    all(vec![9, 1000], |users| {
        let bucket = Arc::new(Bucket::default());
        push(&bucket, 1, users, USUAL);
        let mut o = opts(SyncMode::Strict, false);
        o.refresh_interval_ms = 0;
        let app = open(&bucket, o);
        for _ in 0..5 {
            app.conn().execute_batch(A_COMMIT).unwrap();
        }
        let knows = app.current_txid();
        shred_prefix_with_store(bucket.clone(), DB).unwrap();
        push(&bucket, 2, 3 * users, ["prices", "users", "orders"]);
        let other = open(&bucket, opts(SyncMode::Strict, false));
        while other.current_txid() < knows + 2 {
            other.conn().execute_batch(A_COMMIT).unwrap();
        }
        let _ = app.conn().query_row("SELECT count(*) FROM orders", [], |r| r.get::<_, i64>(0));
        assert_eq!(app.current_txid(), knows + 2, "it has put them on its old pages");

        other.compact_and_gc().unwrap();
        for o in bucket.list_prefix("shop/ltx/").unwrap() {
            bucket.delete_object(&o.key).unwrap(); // as a cleanup does, some commits later
        }
        other.conn().execute("INSERT INTO orders VALUES (100, 'mine')", []).unwrap();
        for _ in 0..3 {
            let _ = app.conn().query_row("SELECT count(*) FROM orders", [], |r| r.get::<_, i64>(0));
        }
        assert_eq!(app.current_txid(), knows + 3);
        assert_eq!(tables(app.conn()), night(2, 3 * users, "mine x1, "));
    });
}

/// Rails and Laravel by default, and only one process: a migration fails because the bucket doesn't answer. But
/// another connection has already read its table. The next migration, another one, works.
#[test]
fn a_migration_that_fails() {
    for list in List::BOTH {
        let bucket = Arc::new(Bucket::default());
        push_and(&bucket, 1, 1000, USUAL, &list.more());
        list.check(&bucket);
        let version = schema_version(open(&bucket, opts(SyncMode::Strict, false)).conn());
        let app = open(&bucket, opts(SyncMode::Batched, true));
        let second = app.open_pooled_conn().unwrap();
        app.conn().execute("INSERT INTO orders VALUES (100, 'mine')", []).unwrap();
        app.flush().unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        let down = Arc::clone(&bucket);
        *bucket.before_a_commit.lock().unwrap() = Some(Box::new(move || {
            second.execute_batch("SELECT * FROM bad").unwrap();
            down.is_down.store(1, SeqCst);
            tx.send(second).unwrap();
        }));
        assert!(app.conn().execute_batch("CREATE TABLE bad(v)").is_err());
        let second = rx.recv().unwrap();
        bucket.is_down.store(0, SeqCst);
        wait_until("it can write", || app.conn().execute_batch("CREATE TABLE better(v)").is_ok());
        app.flush().unwrap();
        for sql in ["SELECT * FROM bad", "INSERT INTO bad VALUES ('for the bad one')"] {
            let told = second.execute_batch(sql).map_err(|e| e.to_string());
            assert!(told.as_ref().is_err_and(|e| e.contains("no such table: bad")), "{told:?}");
        }
        app.flush().unwrap();
        let better: i64 = open(&bucket, opts(SyncMode::Strict, false)).conn().query_row("SELECT count(*) FROM better", [], |r| r.get(0)).unwrap();
        assert_eq!(better, 0);
        the_bucket_has(&bucket, version + 1, &night(1, 1000, "mine x1, "));
    }
}

/// The app has a database that has replaced another one, so it sees another version than the bucket has.
fn shifted(sync_mode: SyncMode) -> (Arc<Bucket>, S3SqliteDb) {
    let bucket = Arc::new(Bucket::default());
    push(&bucket, 1, 1000, USUAL);
    let app = open(&bucket, opts(sync_mode, true));
    assert_eq!(tables(app.conn()), night(1, 1000, ""));
    push(&bucket, 2, 3000, USUAL);
    wait_until("the new one is there", || tables(app.conn()) == night(2, 3000, ""));
    assert_ne!(schema_version(app.conn()), 3);
    (bucket, app)
}

/// A version that SQLite was not given, but that the app or SQLite has made up, is a real one.
#[test]
fn a_version_that_the_app_sets() {
    for sync_mode in MODES {
        let (bucket, app) = shifted(sync_mode);
        app.conn().execute_batch("PRAGMA schema_version = 7").unwrap();
        app.flush().unwrap();
        the_bucket_has(&bucket, 7, &night(2, 3000, ""));
        app.conn().execute_batch("CREATE TABLE a(v); INSERT INTO orders VALUES (100, 'mine')").unwrap();
        app.flush().unwrap();
        the_bucket_has(&bucket, 8, &night(2, 3000, "mine x1, "));

        // The documented way to empty a database. SQLite makes a new page 1, although it has read the old one.
        let (bucket, app) = shifted(sync_mode);
        app.conn().set_db_config(DbConfig::SQLITE_DBCONFIG_RESET_DATABASE, true).unwrap();
        app.conn().execute_batch("VACUUM").unwrap();
        app.conn().set_db_config(DbConfig::SQLITE_DBCONFIG_RESET_DATABASE, false).unwrap();
        for table in USUAL {
            app.conn().execute_batch(&format!("CREATE TABLE {table}(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO {table} VALUES (1, 'new')")).unwrap();
        }
        app.flush().unwrap();
        the_bucket_has(&bucket, 1 + 3, "ok | new x1 | new x1 | new x1");
    }
}

/// With the shift on top, the version goes past the highest number there is, and starts again at zero. The app
/// changes its tables, and commits something else after that.
#[test]
fn a_version_near_the_end() {
    all(MODES.to_vec(), |sync_mode| {
        const HIGH: u32 = 4_294_900_000;
        let set = format!("PRAGMA schema_version = {}", HIGH as i32);
        let bucket = Arc::new(Bucket::default());
        push_and(&bucket, 1, 1000, USUAL, &set);
        let app = open(&bucket, opts(sync_mode, true));
        assert_eq!((tables(app.conn()), schema_version(app.conn())), (night(1, 1000, ""), HIGH));
        push_and(&bucket, 2, 3000, USUAL, &set);
        wait_until("the new one is there", || tables(app.conn()) == night(2, 3000, ""));
        app.conn().execute_batch("CREATE TABLE a(v)").unwrap();
        app.flush().unwrap();
        the_bucket_has(&bucket, HIGH + 1, &night(2, 3000, ""));
        app.conn().execute("INSERT INTO orders VALUES (100, 'mine')", []).unwrap();
        app.flush().unwrap();
        the_bucket_has(&bucket, HIGH + 1, &night(2, 3000, "mine x1, "));
    });
}

/// A copy that a running app makes with `VACUUM INTO` can have a shifted version. If that is pushed back, the
/// version of the next database can be just what the shift makes the same again. With a short list and a long
/// one, and also if the app itself has changed the tables meanwhile.
#[test]
fn the_shift_leads_to_the_version_from_before() {
    let (bucket, app) = shifted(SyncMode::Strict);
    let shift = schema_version(app.conn()).wrapping_sub(3);
    drop((bucket, app));
    let mut cases = Vec::new();
    for more in [0, 90] {
        cases.extend([0u32, 1, 2].map(|own| (more, own)));
    }
    all(cases, |(more, own)| {
        let bucket = Arc::new(Bucket::default());
        let sql = |version: u32| {
            let more: String = (0..more).map(|i| format!("CREATE TABLE t{i}(v);")).collect();
            format!("{more} PRAGMA schema_version = {}", version as i32)
        };
        push_and(&bucket, 1, 1000, USUAL, &sql(1_000_000));
        let app = open(&bucket, opts(SyncMode::Strict, false));
        assert_eq!(tables(app.conn()), night(1, 1000, ""));
        for i in 0..own {
            app.conn().execute_batch(&format!("CREATE TABLE own{i}(v)")).unwrap();
        }
        push_and(&bucket, 2, 3000, USUAL, &sql((1_000_000 + own).wrapping_sub(shift)));
        wait_until("the new one is there", || {
            let now = tables(app.conn());
            assert!([night(1, 1000, ""), night(2, 3000, "")].contains(&now), "{now}");
            now == night(2, 3000, "")
        });
    });
}

/// The database is deleted, and the app makes a new one in its place. SQLite makes page 1 itself then, without
/// reading it, and no shift may come off its version. Nearly always that shows by the version alone: it has
/// nothing to do with the one that SQLite was given. But here SQLite was given -5, and 1 looks like a bit
/// further on.
#[test]
fn an_empty_database_after_an_unlucky_version() {
    let bucket = Arc::new(Bucket::default());
    let more = List::Long.more();
    push_and(&bucket, 1, 9, USUAL, &more);
    let mut o = opts(SyncMode::Strict, false);
    o.refresh_interval_ms = 0;
    let app = open(&bucket, o);
    assert_eq!(tables(app.conn()), night(1, 9, ""));
    // Each replacement shifts by the same. So after the second one, the version and the shift make -5.
    push_and(&bucket, 2, 9, USUAL, &format!("{more} PRAGMA schema_version = 100"));
    assert_eq!(tables(app.conn()), night(2, 9, ""));
    let shift = schema_version(app.conn()).wrapping_sub(100);
    push_and(&bucket, 3, 9, USUAL, &format!("{more} PRAGMA schema_version = {}", shift.wrapping_mul(2).wrapping_add(5).wrapping_neg() as i32));
    assert_eq!((tables(app.conn()), schema_version(app.conn()) as i32), (night(3, 9, ""), -5));

    empty_while_open(&bucket, &app, "SELECT * FROM orders");
    for table in USUAL {
        app.conn().execute_batch(&format!("CREATE TABLE {table}(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO {table} VALUES (1, 'new')")).unwrap();
    }
    the_bucket_has(&bucket, 3, "ok | new x1 | new x1 | new x1");
}

/// The database is deleted while the app has it open, and the app loads the empty bucket. It takes a moment like
/// this one for that: the app looks for new commits and finds that it has to load everything again, and until it
/// does, there is nothing left. An app that only finds no new commits keeps what it has. It only runs this SQL.
fn empty_while_open(bucket: &Arc<Bucket>, app: &S3SqliteDb, sql: &str) {
    let mut o = opts(SyncMode::Strict, false);
    o.retain_txids = 1;
    let other = open(bucket, o);
    for _ in 0..2 {
        other.conn().execute_batch(A_COMMIT).unwrap();
    }
    other.compact().unwrap(); // Cleanup deletes up to an older snapshot.
    other.conn().execute_batch(A_COMMIT).unwrap();
    other.compact_and_gc().unwrap();
    drop(other);
    *bucket.empty_after_a_listing.lock().unwrap() = Some(std::thread::current().id());
    let _ = app.conn().execute_batch(sql);
    assert!(bucket.empty_after_a_listing.lock().unwrap().is_none(), "it has looked for new commits");
    assert_eq!(app.current_txid(), 0, "it has loaded the empty bucket");
}

/// Where SQLite has its list of tables from, before the database is deleted and made again.
#[derive(Clone, Copy, Debug, PartialEq)]
enum From {
    /// It has read page 1.
    Page1,
    /// The bucket was empty when the app started, and the app made its tables itself, as every app does once.
    Itself,
    /// The app had a database and that was deleted. Then the app made its tables again.
    ItselfAgain,
}

/// SQLite has a list of tables, but we have never given it a page 1. Then one commit of a new database lands on
/// the app's old pages, because it has just the txid that comes next. SQLite takes the new page 1 for its own if
/// the version is the same, and we have seen the new list. When all of it is there, that is no other list.
#[test]
fn an_app_that_made_its_tables_itself() {
    let cases = [From::Page1, From::Itself, From::ItselfAgain].into_iter().flat_map(|from| List::BOTH.map(|list| (from, list)));
    let cases = cases.flat_map(|(from, list)| MODES.map(|mode| (from, list, mode)));
    all(cases.flat_map(|(from, list, mode)| [true, false].map(|lease| (from, list, mode, lease))).collect(), |(from, list, mode, lease)| {
        let bucket = Arc::new(Bucket::default());
        let make = |c: &Connection, night: u32, order: [&str; 3]| {
            for t in order {
                c.execute_batch(&format!("CREATE TABLE {t}(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO {t} VALUES (1, '{t} {night}')")).unwrap();
            }
            c.execute_batch(&format!("BEGIN; {} COMMIT", list.more())).unwrap();
        };
        let mut o = opts(mode, lease);
        o.refresh_interval_ms = 0;
        if from != From::Itself {
            make(open(&bucket, opts(SyncMode::Strict, false)).conn(), 1, USUAL);
        }
        let app = open(&bucket, o);
        if from != From::Itself {
            assert_eq!(tables(app.conn()), "ok | users 1 x1 | orders 1 x1 | prices 1 x1");
        }
        if from == From::ItselfAgain {
            empty_while_open(&bucket, &app, "SELECT * FROM orders");
        }
        if from != From::Page1 {
            make(app.conn(), 1, USUAL);
        }
        for _ in 0..12 {
            app.conn().execute_batch(A_COMMIT).unwrap();
            app.flush().unwrap();
        }
        app.release_write_lease();
        let knows = app.current_txid();

        shred_prefix_with_store(bucket.clone(), DB).unwrap();
        let mut o = opts(SyncMode::Strict, false);
        o.retain_txids = 0;
        let new = open(&bucket, o);
        make(new.conn(), 2, ["prices", "users", "orders"]);
        while new.current_txid() < knows + 1 {
            new.conn().execute_batch(A_COMMIT).unwrap();
        }
        let _ = tables(app.conn());
        assert_eq!(app.current_txid(), knows + 1, "it has put one commit on its old pages");
        new.compact_and_gc().unwrap();
        bucket.objects.lock().unwrap().retain(|key, _| !key.contains("/ltx/"));
        new.conn().execute_batch(A_COMMIT).unwrap();
        let _ = tables(app.conn());
        assert_eq!(app.current_txid(), new.current_txid(), "it has loaded all of the new one");
        assert_eq!(tables(app.conn()), "ok | users 2 x1 | orders 2 x1 | prices 2 x1");
    });
}

/// How the app's own number gets back to the one that SQLite was given.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Back {
    /// The documented way to empty a database. Then it is built again, with one change less.
    Reset,
    /// `PRAGMA schema_version = n`
    Pragma,
    /// It doesn't. For comparison.
    No,
}

fn root(conn: &Connection, table: &str) -> i64 {
    conn.query_row("SELECT rootpage FROM sqlite_schema WHERE name = ?1", [table], |r| r.get(0)).unwrap()
}

/// The app makes other tables, and its number is the same as before. Returns the txid of the ones before.
fn other_tables(app: &S3SqliteDb, back: Back, list: List) -> u64 {
    let c = app.conn();
    let (good, given, was) = (app.current_txid(), schema_version(c), root(c, "orders"));
    let fill = |order: &[&str]| {
        for t in order {
            c.execute_batch(&format!("CREATE TABLE {t}(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO {t} VALUES (1, '{t} 5')")).unwrap();
        }
    };
    if back == Back::Reset {
        c.set_db_config(DbConfig::SQLITE_DBCONFIG_RESET_DATABASE, true).unwrap();
        c.execute_batch("VACUUM").unwrap();
        c.set_db_config(DbConfig::SQLITE_DBCONFIG_RESET_DATABASE, false).unwrap();
        fill(&["orders", "users"]);
        c.execute_batch(&format!("BEGIN; {} COMMIT", list.more())).unwrap();
    } else {
        c.execute_batch("DROP TABLE users; DROP TABLE orders; DROP TABLE prices").unwrap();
        fill(&["prices", "users", "orders"]);
        if root(c, "orders") == was {
            c.execute_batch("DROP TABLE prices; DROP TABLE orders").unwrap();
            fill(&["orders", "prices"]);
        }
        if back == Back::Pragma {
            c.execute_batch(&format!("PRAGMA schema_version = {}", given as i32)).unwrap();
        }
    }
    assert_ne!(root(c, "orders"), was);
    assert_eq!(schema_version(c) == given, back != Back::No);
    good
}

/// The app changes its tables, and its number doesn't count on but goes back. Then a `restore` brings the tables
/// from before. The page 1 is the one that SQLite was given, but by now SQLite has another list for its number.
#[test]
fn the_apps_own_number_goes_back() {
    let mut cases = Vec::new();
    for back in [Back::Reset, Back::Pragma, Back::No] {
        for mode in MODES {
            for (lease, list) in [true, false].into_iter().flat_map(|lease| List::BOTH.map(|list| (lease, list))) {
                // Whether it reads page 1 again before the restore.
                cases.extend([false, true].map(|looks| (back, mode, lease, list, looks)));
            }
        }
    }
    all(cases, |(back, mode, lease, list, looks)| {
        let bucket = Arc::new(Bucket::default());
        push_and(&bucket, 1, 9, USUAL, &list.more());
        list.check(&bucket);
        let mut o = opts(mode, lease);
        o.refresh_interval_ms = 0;
        let app = open(&bucket, o);
        assert_eq!(tables(app.conn()), night(1, 9, ""));
        let good = other_tables(&app, back, list);
        app.flush().unwrap();
        app.release_write_lease();
        let newer = |knows: u64| {
            wait_until("it has the new one", || {
                let _ = app.conn().execute_batch("SELECT * FROM sqlite_schema");
                app.current_txid() > knows
            });
        };
        if looks {
            let knows = app.current_txid();
            open(&bucket, opts(SyncMode::Strict, false)).conn().execute_batch(A_COMMIT).unwrap();
            newer(knows);
        }
        let knows = app.current_txid();
        restore_in_place_with_store(bucket.clone(), DB, good, None).unwrap();
        newer(knows);
        assert_eq!(tables(app.conn()), night(1, 9, ""));
    });
}

/// The same, and the first thing that the app does after the `restore` is to write.
#[test]
fn the_apps_own_number_goes_back_and_it_writes() {
    all(vec![Back::Reset, Back::Pragma, Back::No], |back| {
        let bucket = Arc::new(Bucket::default());
        push(&bucket, 1, 9, USUAL);
        let mut o = opts(SyncMode::Strict, false);
        o.refresh_interval_ms = 0;
        let app = open(&bucket, o);
        assert_eq!(tables(app.conn()), night(1, 9, ""));
        let good = other_tables(&app, back, List::Short);
        restore_in_place_with_store(bucket.clone(), DB, good, None).unwrap();
        app.conn().execute("INSERT INTO orders VALUES (100, 'mine')", []).unwrap();
        the_bucket_has(&bucket, 3, &night(1, 9, "mine x1, "));
    });
}

/// After a replacement, SQLite has a shifted page 1. The app's own commits don't change its tables, so no
/// connection has to read the list again: the version that it sees stays. Two take turns, or neither would ever
/// read page 1 again.
#[test]
fn own_commits_keep_the_version() {
    for mode in MODES {
        let bucket = Arc::new(Bucket::default());
        push(&bucket, 1, 9, USUAL);
        let mut o = opts(mode, false);
        o.refresh_interval_ms = 0;
        let app = open(&bucket, o);
        let pooled = app.open_pooled_conn().unwrap();
        pooled.busy_timeout(Duration::from_secs(5)).unwrap();
        let both = [app.conn(), &pooled];
        assert_eq!(both.map(tables), [night(1, 9, ""), night(1, 9, "")]);
        push(&bucket, 2, 9, ["prices", "users", "orders"]);
        assert_eq!(both.map(tables), [night(2, 9, ""), night(2, 9, "")]);
        let seen = both.map(schema_version);
        assert!(seen.iter().all(|v| *v != 3), "it is shifted: {seen:?}");
        for n in 0..20i64 {
            both[n as usize % 2].execute("INSERT INTO orders VALUES (?1, 'mine')", [100 + n]).unwrap();
            assert_eq!(both.map(schema_version), seen, "{mode:?}, after {} commits", n + 1);
        }
        app.flush().unwrap();
        the_bucket_has(&bucket, 3, &night(2, 9, "mine x20, "));
    }
}

/// The database is deleted, and all that the app does is `BEGIN IMMEDIATE; ROLLBACK`. For that, SQLite sees that
/// the file is empty, but doesn't look at its list of tables: it still has the old one. Then somebody makes the
/// database again, with the same version.
#[test]
fn an_old_list_over_an_empty_file() {
    all(List::BOTH.to_vec(), |list| {
        let bucket = Arc::new(Bucket::default());
        let old = push_and(&bucket, 1, 3000, USUAL, &list.more());
        list.check(&bucket);
        let mut o = opts(SyncMode::Strict, false);
        o.refresh_interval_ms = 0;
        let app = open(&bucket, o);
        assert_eq!(tables(app.conn()), night(1, 3000, ""));
        empty_while_open(&bucket, &app, "BEGIN IMMEDIATE; ROLLBACK");
        let new = push_and(&bucket, 2, 3000, ["prices", "users", "orders"], &list.more());
        assert_eq!(old[16..], new[16..], "the version of the schema");
        assert_eq!(tables(app.conn()), night(2, 3000, ""));
    });
}

/// The same tables in the same places, but one file has the old format. There, `DESC` in an index is ignored.
/// SQLite keeps the format together with the list.
#[test]
fn the_same_list_in_the_old_format() {
    let bucket = Arc::new(Bucket::default());
    let push = |old: bool, force: bool| {
        let file = temp();
        let conn = Connection::open(&file).unwrap();
        conn.set_db_config(DbConfig::SQLITE_DBCONFIG_LEGACY_FILE_FORMAT, old).unwrap();
        conn.execute_batch(
            "CREATE TABLE t(a, b); CREATE INDEX i ON t(a DESC);
             WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 3000) INSERT INTO t SELECT i, i FROM n;",
        )
        .unwrap();
        drop(conn);
        push_sqlite_file_with_store(bucket.clone(), DB, &file, force).unwrap();
        std::fs::remove_file(&file).unwrap();
    };
    push(false, false);
    let mut o = opts(SyncMode::Strict, false);
    o.refresh_interval_ms = 0;
    let app = open(&bucket, o);
    let look = || app.conn().query_row("SELECT count(*), (SELECT integrity_check FROM pragma_integrity_check LIMIT 1) FROM t WHERE a > 2990", [], |r| Ok((r.get(0)?, r.get(1)?)));
    assert_eq!(look(), Ok((10, "ok".to_string())));
    push(true, true);
    assert_eq!(look(), Ok((10, "ok".to_string())));
}

/// The usual app: its list of tables has been longer than page 1 for years, and it has read it like that. In the
/// new file two tables have changed places.
#[test]
fn a_long_list_that_the_app_has_read() {
    let bucket = Arc::new(Bucket::default());
    let push = |first: &str, second: &str, night: u32| {
        let file = temp();
        let conn = Connection::open(&file).unwrap();
        let names: Vec<String> = [first, second].map(String::from).into_iter().chain((2..90).map(|i| format!("t{i}"))).collect();
        let make = |sql: &dyn Fn(&String) -> String| conn.execute_batch(&format!("BEGIN; {} COMMIT", names.iter().map(sql).collect::<String>())).unwrap();
        make(&|t| format!("CREATE TABLE {t}(id INTEGER PRIMARY KEY, v TEXT);"));
        make(&|t| format!("INSERT INTO {t} VALUES (1, '{t} {night}');"));
        drop(conn);
        push_sqlite_file_with_store(bucket.clone(), DB, &file, night > 1).unwrap();
        let page_1 = std::fs::read(&file).unwrap()[..4096].to_vec();
        std::fs::remove_file(&file).unwrap();
        page_1
    };
    let before = push("t0", "t1", 1);
    let app = open(&bucket, opts(SyncMode::Strict, false));
    let look = || app.conn().query_row("SELECT v FROM t1", [], |r| r.get::<_, String>(0)).unwrap();
    assert_eq!(look(), "t1 1");
    // Page 1 isn't a leaf: it has no list, only where it goes on.
    assert_eq!([before[100], push("t1", "t0", 2)[100]], [5, 5]);
    wait_until("the new one is there", || {
        let v = look();
        assert!(["t1 1", "t1 2"].contains(&v.as_str()), "{v}");
        v == "t1 2"
    });
}

/// The app has made a table itself. That is undone with `restore`. Then a `VACUUM` brings the version back to
/// where the app is, with the list of tables from before.
#[test]
fn a_restore_and_a_vacuum() {
    let bucket = Arc::new(Bucket::default());
    push(&bucket, 1, 9, USUAL);
    let mut o = opts(SyncMode::Strict, false);
    o.refresh_interval_ms = 0;
    let app = open(&bucket, o);
    assert_eq!(tables(app.conn()), night(1, 9, ""));
    let good = app.current_txid();
    app.conn().execute_batch("CREATE TABLE bad(v)").unwrap();
    restore_in_place_with_store(bucket.clone(), DB, good, None).unwrap();
    open(&bucket, opts(SyncMode::Strict, false)).conn().execute_batch("VACUUM").unwrap();
    let told = app.conn().execute_batch("SELECT * FROM bad").map_err(|e| e.to_string());
    assert!(told.as_ref().is_err_and(|e| e.contains("no such table: bad")), "{told:?}");
    the_bucket_has(&bucket, 4, &night(1, 9, ""));
}

/// Another server brings nearly all pages, but nothing is replaced. The app has no reason to read its tables
/// again.
#[test]
fn a_big_import_is_no_replacement() {
    let bucket = Arc::new(Bucket::default());
    push(&bucket, 1, 9, USUAL);
    let (app, other) = (open(&bucket, opts(SyncMode::Batched, true)), open(&bucket, opts(SyncMode::Strict, false)));
    assert_eq!(tables(app.conn()), night(1, 9, ""));
    // Every page but the one of `prices`.
    let import = "WITH RECURSIVE n(i) AS (SELECT 10 UNION ALL SELECT i + 1 FROM n WHERE i < 9000) INSERT INTO users SELECT i, 'users 1' FROM n;
                  INSERT INTO orders VALUES (100, 'mine')";
    other.conn().execute_batch(&format!("BEGIN; {import}; COMMIT")).unwrap();
    wait_until("the import is there", || tables(app.conn()) == night(1, 9000, "mine x1, "));
    assert_eq!(schema_version(app.conn()), 3);
    app.conn().execute("INSERT INTO orders VALUES (101, 'mine')", []).unwrap();
    app.flush().unwrap();
    the_bucket_has(&bucket, 3, &night(1, 9000, "mine x2, "));
}

/// In a database of two pages, every commit brings all of them. That alone is no reason to read the tables
/// again: with a new version each time, SQLite would give up with "database schema has changed".
#[test]
fn a_tiny_database_next_to_a_busy_writer() {
    let bucket = Arc::new(Bucket::default());
    let other = open(&bucket, opts(SyncMode::Strict, false));
    other.conn().execute_batch("CREATE TABLE t(v); INSERT INTO t VALUES (0)").unwrap();
    for refresh_interval_ms in [0, 500] {
        let mut o = opts(SyncMode::Strict, false);
        o.refresh_interval_ms = refresh_interval_ms;
        let app = open(&bucket, o);
        let stop = AtomicUsize::new(0);
        let (reads, commits, errors) = std::thread::scope(|s| {
            let writer = s.spawn(|| {
                let (db, mut n) = (open(&bucket, opts(SyncMode::Strict, false)), 0);
                while stop.load(SeqCst) == 0 {
                    n += usize::from(db.conn().execute("UPDATE t SET v = v + 1", []).is_ok());
                }
                n
            });
            let mut prepared = app.conn().prepare("SELECT v FROM t").unwrap();
            let (mut reads, mut errors, end) = (0, BTreeMap::<String, usize>::new(), Instant::now() + Duration::from_secs(3));
            while Instant::now() < end {
                match prepared.query_row([], |r| r.get::<_, i64>(0)) {
                    Ok(_) => reads += 1,
                    Err(e) => *errors.entry(e.to_string()).or_default() += 1,
                }
            }
            stop.store(1, SeqCst);
            (reads, writer.join().unwrap(), errors)
        });
        println!("refresh {refresh_interval_ms}: {reads} reads, {commits} commits by another server, version {}, errors {errors:?}", schema_version(app.conn()));
        assert!(errors.is_empty(), "{errors:?}");
        assert_eq!(schema_version(app.conn()), 1);
    }
}

/// `clone --force` replaces it too: a preview with a migration of its own is made again, from a database
/// that got other ones.
#[test]
fn a_preview_with_its_own_migration() {
    all(MODES.to_vec(), |sync_mode| {
        let bucket = Arc::new(Bucket::default());
        push(&bucket, 1, 1000, USUAL);
        let preview = |force| {
            clone_sqlite_prefix_with_store(bucket.clone(), DB, "preview", None, None, force, None).unwrap();
        };
        preview(false);
        let mut o = opts(sync_mode, true);
        o.prefix = "preview".into();
        let app = open(&bucket, o.clone());
        app.conn().execute_batch("CREATE TABLE a(v); CREATE TABLE b(v)").unwrap();
        app.flush().unwrap();
        let main = open(&bucket, opts(SyncMode::Strict, false));
        main.conn().execute_batch("CREATE TABLE b(v); CREATE TABLE a(v)").unwrap();
        preview(true);
        std::thread::sleep(Duration::from_millis(100));
        wait_until("it can write", || app.conn().execute("INSERT INTO a VALUES ('a')", []).is_ok() && app.flush().is_ok());
        o.sync_mode = SyncMode::Strict;
        for db in [&app, &open(&bucket, o)] {
            let count = |t: &str| db.conn().query_row(&format!("SELECT count(*) FROM {t}"), [], |r| r.get::<_, i64>(0)).unwrap();
            assert_eq!((count("a") > 0, count("b")), (true, 0));
        }
    });
}
