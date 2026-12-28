//! A commit over two databases that fails halfway. SQLite has to put the old pages back in its cache. It asks for its super-journal first,
//! and if that isn't there, it takes the commit for finished and leaves the cache as it is. With `locking_mode = EXCLUSIVE`, the next
//! commit was then built on pages that had never been saved, and nobody could open the database any more.

mod common;

use std::cell::RefCell;
use std::sync::Arc;

use common::{Bucket, Op};
use litebucket_cas::S3Error;
use litebucket_vfs::{S3SqliteDb, S3VfsOptions, SyncMode};
use rusqlite::{Connection, ErrorCode};

const SEED: &str = "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT NOT NULL);
    WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 200) INSERT INTO t SELECT x, printf('%0*d', 500, x) FROM c;";
const NAMES: [&str; 3] = ["main", "o", "third"];
/// They have a super-journal. The others don't.
const JOURNALS: [&str; 3] = ["DELETE", "TRUNCATE", "PERSIST"];

/// A change to each of them that outgrows the cache and the file.
fn to_all(databases: usize) -> String {
    NAMES[..databases].iter().map(|name| format!("UPDATE {name}.t SET v = v || printf('%0300d', id);")).collect()
}

/// Several databases on one connection, each in a bucket of its own.
struct Several {
    buckets: Vec<Arc<Bucket>>,
    dbs: Vec<S3SqliteDb>,
}

impl Several {
    fn new(databases: usize, locking: &str, journal: &str) -> Self {
        Self::with(databases, locking, journal, (4096, 0), S3VfsOptions::new("app"))
    }

    fn with(databases: usize, locking: &str, journal: &str, (page_size, auto_vacuum): (u32, u32), opts: S3VfsOptions) -> Self {
        let buckets: Vec<_> = (0..databases).map(|_| Bucket::new()).collect();
        let open = |bucket: &Arc<Bucket>| S3SqliteDb::open_with_store(bucket.clone(), opts.clone()).unwrap();
        let dbs: Vec<_> = buckets.iter().map(open).collect();
        for db in &dbs {
            db.conn().execute_batch(&format!("PRAGMA page_size = {page_size}; PRAGMA auto_vacuum = {auto_vacuum}; BEGIN; {SEED} COMMIT")).unwrap();
        }
        let c = dbs[0].conn();
        for (db, name) in dbs.iter().zip(NAMES).skip(1) {
            c.execute(&format!("ATTACH ?1 AS {name}"), [db.conn().path().unwrap()]).unwrap();
        }
        c.execute_batch(&format!("PRAGMA locking_mode = {locking}")).unwrap();
        for name in &NAMES[..databases] {
            c.execute_batch(&format!("PRAGMA {name}.cache_size = 8; PRAGMA {name}.journal_mode = {journal}")).unwrap();
        }
        Self { buckets, dbs }
    }

    fn conn(&self) -> &Connection {
        self.dbs[0].conn()
    }

    /// The upload to one of them is refused for good, so `COMMIT` fails. SQLite rolls back by itself, but after a `RELEASE` it waits for a `ROLLBACK`.
    fn fails_halfway(&self, begin: &str, commit: &str, refused: usize) {
        self.conn().execute_batch(&format!("{begin}; {}", to_all(self.dbs.len()))).unwrap();
        refuse_uploads(&self.buckets[refused]);
        self.conn().execute_batch(commit).unwrap_err();
        *self.buckets[refused].hook.lock() = None;
        assert_eq!(self.conn().is_autocommit(), commit.ends_with("COMMIT"));
        if !self.conn().is_autocommit() {
            self.conn().execute_batch("ROLLBACK").unwrap();
        }
    }

    /// What a process finds that starts now.
    fn in_bucket(&self, n: usize) -> Result<Rows, String> {
        let cold = S3SqliteDb::open_with_store(self.buckets[n].clone(), S3VfsOptions::new("app")).map_err(|e| e.to_string())?;
        rows(cold.conn(), "main")
    }
}

/// Strict, or batched, where every commit uploads itself.
fn in_mode(batched: bool) -> S3VfsOptions {
    let mut opts = S3VfsOptions::new("app");
    if batched {
        (opts.sync_mode, opts.flush_interval_ms, opts.flush_max_pages) = (SyncMode::Batched, 0, 1);
    }
    opts
}

fn refuse_uploads(bucket: &Bucket) {
    bucket.on_request(|op, key| match op {
        Op::Put => Err(S3Error::Status { status: 403, key: key.into(), body: String::new() }),
        _ => Ok(()),
    });
}

type Rows = Vec<(i64, String)>;

fn rows(c: &Connection, schema: &str) -> Result<Rows, String> {
    let check: String = c.query_row(&format!("PRAGMA {schema}.integrity_check"), [], |r| r.get(0)).map_err(|e| e.to_string())?;
    if check != "ok" {
        return Err(check);
    }
    let mut query = c.prepare(&format!("SELECT id, v FROM {schema}.t ORDER BY id")).map_err(|e| e.to_string())?;
    let rows = query.query_map([], |r| Ok((r.get(0)?, r.get(1)?))).map_err(|e| e.to_string())?;
    rows.collect::<Result<_, _>>().map_err(|e| e.to_string())
}

/// The databases before the refused one are saved, and nobody can take that back. The refused one and those after it are as before. The
/// connection sees exactly that, right away, and it can go on with each of them.
#[test]
fn after_a_commit_that_fails_halfway_everybody_sees_the_same() {
    let mut wrong = Vec::new();
    let mut cases = 0;
    for (locking, journal) in ["NORMAL", "EXCLUSIVE"].into_iter().flat_map(|l| JOURNALS.map(|j| (l, j))) {
        for (databases, refused) in [(2, 0), (2, 1), (3, 0), (3, 1), (3, 2)] {
            for (begin, commit) in [("BEGIN IMMEDIATE", "COMMIT"), ("SAVEPOINT s", "RELEASE s"), ("BEGIN; SAVEPOINT s", "RELEASE s; COMMIT")] {
                for synchronous in ["FULL", "OFF"] {
                    cases += 1;
                    let several = Several::new(databases, locking, journal);
                    let c = several.conn();
                    for name in &NAMES[..databases] {
                        c.execute_batch(&format!("PRAGMA {name}.synchronous = {synchronous}")).unwrap();
                    }
                    let before = rows(c, "main").unwrap();
                    let changed: Rows = before.iter().map(|(id, v)| (*id, format!("{v}{id:0300}"))).collect();
                    several.fails_halfway(begin, commit, refused);
                    let said = litebucket_vfs::last_vfs_error().unwrap_or_default();
                    let what = format!("{locking}, {journal}, {} of {databases} refused, {begin}, synchronous {synchronous}", NAMES[refused]);
                    if said.contains("but another one of the same COMMIT was") != (refused > 0) {
                        wrong.push(format!("{what}: last_vfs_error is {said}"));
                    }
                    for (n, name) in NAMES[..databases].iter().enumerate() {
                        let mut want = if n < refused { changed.clone() } else { before.clone() };
                        let (sees, there) = (rows(c, name), several.in_bucket(n));
                        if sees.as_ref() != Ok(&want) || there.as_ref() != Ok(&want) {
                            let short = |r: Result<Rows, String>| r.map(|rows| (rows.len(), rows[0].1.len()));
                            wrong.push(format!("{what}: {name}: the connection sees {:?}, in the bucket is {:?}", short(sees), short(there)));
                            continue;
                        }
                        // One of them can still be refused, because of the failure before it.
                        for id in 1001..1004 {
                            if c.execute(&format!("INSERT INTO {name}.t VALUES (?1, 'later')"), [id]).is_ok() {
                                want.push((id, "later".into()));
                            }
                        }
                        if want.len() < 202 || rows(c, name).as_ref() != Ok(&want) || several.in_bucket(n).as_ref() != Ok(&want) {
                            wrong.push(format!("{what}: {name}: {} later commits, and then not the same", want.len() - 200));
                        }
                    }
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{} in {cases} cases:\n{}", wrong.len(), wrong.join("\n"));
}

/// Another process was faster. Then `COMMIT` says `SQLITE_BUSY`, and the transaction stays open for as long as the app likes. Meanwhile, many other
/// commits over two databases fail.
#[test]
fn the_rollback_can_come_much_later_or_never() {
    for end in ["ROLLBACK", "COMMIT", "the connection is closed"] {
        for refused in [0, 1] {
            let pair = Several::new(2, "EXCLUSIVE", "DELETE");
            let c = pair.dbs[0].open_pooled_conn().unwrap();
            drop(rows(&c, "main"));
            pair.conn().execute_batch(&format!("BEGIN IMMEDIATE; {}", to_all(2))).unwrap();
            let rival = S3SqliteDb::open_with_store(pair.buckets[refused].clone(), S3VfsOptions::new("app")).unwrap();
            rival.conn().execute_batch("INSERT INTO t VALUES (500, 'faster')").unwrap();
            pair.conn().execute_batch("COMMIT").unwrap_err();
            // If the first one is saved, nobody may go on with it: SQLite has closed the transaction.
            assert_eq!(pair.conn().is_autocommit(), refused == 1);
            for _ in 0..12 {
                Several::new(2, "EXCLUSIVE", "DELETE").fails_halfway("BEGIN IMMEDIATE", "COMMIT", 1);
            }
            match end {
                "the connection is closed" => {}
                sql => drop(pair.conn().execute_batch(sql)),
            }
            if !pair.conn().is_autocommit() && end != "the connection is closed" {
                pair.conn().execute_batch("ROLLBACK").unwrap();
            }
            let Several { buckets, dbs } = pair;
            if end != "the connection is closed" {
                for id in 1001..1005 {
                    let _ = dbs[0].conn().execute(&format!("INSERT INTO {}.t VALUES (?1, 'later')", ["main", "o"][refused]), [id]);
                }
            }
            drop((c, dbs));
            let cold = S3SqliteDb::open_with_store(buckets[refused].clone(), S3VfsOptions::new("app")).unwrap();
            let there = rows(cold.conn(), "main").unwrap_or_else(|e| panic!("{end}, refused {refused}: {e}"));
            assert!(there.iter().any(|(id, _)| *id == 500), "{end}, refused {refused}: the other process's row is gone");
            assert!(there.iter().all(|(id, v)| *id >= 500 || v.len() == 500), "{end}, refused {refused}: what was refused is there");
            cold.conn().execute_batch("INSERT INTO t VALUES (2000, 'after that')").unwrap();
        }
    }
}

/// Only the second one has changed, and `COMMIT` says `SQLITE_BUSY`. The app goes on in the same transaction, now with the first one as well.
#[test]
fn a_transaction_that_has_failed_goes_on_with_another_database() {
    for (locking, journal) in ["NORMAL", "EXCLUSIVE"].into_iter().flat_map(|l| JOURNALS.map(|j| (l, j))) {
        let what = format!("{locking}, {journal}");
        let mut opts = S3VfsOptions::new("app");
        (opts.auto_refresh_on_lock, opts.refresh_interval_ms) = (true, 0);
        let pair = Several::with(2, locking, journal, (4096, 0), opts);
        let c = pair.conn();
        let faster = |id: i64| {
            let rival = S3SqliteDb::open_with_store(pair.buckets[1].clone(), S3VfsOptions::new("app")).unwrap();
            rival.conn().execute("INSERT INTO t VALUES (?1, 'faster')", [id]).unwrap();
        };
        let commit = || c.execute_batch("COMMIT").unwrap_err().sqlite_error_code().unwrap();
        let half_is_saved = || litebucket_vfs::last_vfs_error().unwrap().contains("but another one of the same COMMIT was");
        c.execute_batch("BEGIN; INSERT INTO o.t VALUES (1001, 'refused')").unwrap();
        faster(500);
        assert_eq!((commit(), half_is_saved(), c.is_autocommit()), (ErrorCode::DatabaseBusy, false, false), "{what}");
        c.execute_batch("INSERT INTO main.t VALUES (1001, 'saved')").unwrap();
        assert_eq!((commit(), half_is_saved(), c.is_autocommit()), (ErrorCode::SystemIoFailure, true, true), "{what}");
        let ids = |rows: Result<Rows, String>| rows.unwrap().into_iter().map(|(id, _)| id).filter(|id| *id > 200).collect::<Vec<_>>();
        assert_eq!((ids(rows(c, "main")), ids(pair.in_bucket(0))), (vec![1001], vec![1001]), "{what}");

        if locking == "EXCLUSIVE" {
            continue; // it never looks for what others have written, and has to be opened again
        }
        // That one is over. What fails now has nothing to do with it.
        let refused: Vec<_> = (0..3).map_while(|_| c.execute_batch("INSERT INTO o.t VALUES (1002, 'later')").err()).collect();
        assert!(refused.len() < 3, "{what}: {refused:?}");
        c.execute_batch("BEGIN; INSERT INTO o.t VALUES (1003, 'refused')").unwrap();
        faster(501);
        assert_eq!((commit(), half_is_saved(), c.is_autocommit()), (ErrorCode::DatabaseBusy, false, false), "{what}");
        c.execute_batch("ROLLBACK").unwrap();
        assert_eq!(ids(pair.in_bucket(1)), [500, 501, 1002], "{what}");
    }
}

/// Another process was faster in one of two databases. If that's the first one, nothing is saved: "database is locked", and the app can run the
/// transaction again. If it's the second one, the first one is saved, and "locked" would make the app write it twice. SQLite only makes a
/// super-journal for some of these.
#[test]
fn locked_means_that_nothing_is_saved() {
    for (batched, locking) in [false, true].into_iter().flat_map(|b| ["NORMAL", "EXCLUSIVE"].map(|l| (b, l))) {
        for (journal, memory_first) in ["DELETE", "TRUNCATE", "PERSIST", "MEMORY", "OFF"].into_iter().flat_map(|j| [(j, false), (j, true)]) {
            for (faster, repeated) in [(0, false), (1, false), (0, true)] {
                let what = format!("batched {batched}, {locking}, {journal}, :memory: first {memory_first}, faster in {faster}, repeated {repeated}");
                let buckets = [Bucket::new(), Bucket::new()];
                let dbs = buckets.each_ref().map(|bucket| S3SqliteDb::open_with_store(bucket.clone(), in_mode(batched)).unwrap());
                dbs.iter().for_each(|db| db.conn().execute_batch(SEED).unwrap());
                let alone = Connection::open_in_memory().unwrap();
                let c = if memory_first { &alone } else { dbs[0].conn() };
                let names = if memory_first { ["a", "b"] } else { ["main", "b"] };
                for (db, name) in dbs.iter().zip(names).filter(|(_, name)| *name != "main") {
                    c.execute(&format!("ATTACH ?1 AS {name}"), [format!("file:{}?vfs=litebucket", db.conn().path().unwrap())]).unwrap();
                }
                c.execute_batch(&format!("PRAGMA locking_mode = {locking}")).unwrap();
                for name in names {
                    c.execute_batch(&format!("PRAGMA {name}.journal_mode = {journal}")).unwrap();
                }
                c.execute_batch(&format!("BEGIN; INSERT INTO {}.t VALUES (900, 'x'); INSERT INTO b.t VALUES (900, 'x')", names[0])).unwrap();
                let rival = S3SqliteDb::open_with_store(buckets[faster].clone(), S3VfsOptions::new("app")).unwrap();
                rival.conn().execute_batch("INSERT INTO t VALUES (500, 'faster')").unwrap();
                let mut said = c.execute_batch("COMMIT").unwrap_err().sqlite_error_code().unwrap();
                assert_eq!(said, if faster == 0 { ErrorCode::DatabaseBusy } else { ErrorCode::SystemIoFailure }, "{what}");
                let half = litebucket_vfs::last_vfs_error().unwrap().contains("but another one of the same COMMIT was");
                assert_eq!((half, c.is_autocommit()), (faster == 1, faster == 1), "{what}");
                if repeated {
                    said = c.execute_batch("COMMIT").unwrap_err().sqlite_error_code().unwrap();
                    assert_eq!((said, c.is_autocommit()), (ErrorCode::SystemIoFailure, true), "{what}: again");
                }
                let is_there = buckets.each_ref().map(|bucket| {
                    let cold = S3SqliteDb::open_with_store(bucket.clone(), S3VfsOptions::new("app")).unwrap();
                    rows(cold.conn(), "main").unwrap().iter().any(|(id, _)| *id == 900)
                });
                assert_eq!(is_there, [faster == 1, false], "{what}");
            }
        }
    }
}

/// With exclusive locking, only the first commit touches page 1. If a later one is saved and the second database is refused, SQLite puts the old
/// pages back, and that can be saved. Whatever happens: the connection has what is in the bucket.
#[test]
fn a_saved_part_without_page_1() {
    for ((batched, journal), page_size) in [false, true].into_iter().flat_map(|b| ["DELETE", "TRUNCATE", "PERSIST", "MEMORY"].map(|j| (b, j))).flat_map(|x| [1024, 4096, 8192].map(|p| (x, p))) {
        let what = format!("batched {batched}, {journal}, pages of {page_size}");
        let pair = Several::with(2, "EXCLUSIVE", journal, (page_size, 0), in_mode(batched));
        let c = pair.conn();
        for name in ["main", "o"] {
            // With a small cache, SQLite would read everything again, and see what is in the bucket whatever we do.
            c.execute_batch(&format!("PRAGMA {name}.cache_size = -4000; UPDATE {name}.t SET v = 'before' WHERE id = 200; UPDATE {name}.t SET v = 'earlier' WHERE id = 200")).unwrap();
        }
        c.execute_batch("BEGIN; UPDATE main.t SET v = 'refused' WHERE id = 200; UPDATE o.t SET v = 'refused' WHERE id = 200").unwrap();
        refuse_uploads(&pair.buckets[1]);
        assert_eq!(c.execute_batch("COMMIT").unwrap_err().sqlite_error_code(), Some(ErrorCode::SystemIoFailure), "{what}");
        *pair.buckets[1].hook.lock() = None;
        for (n, name) in ["main", "o"].into_iter().enumerate() {
            assert!(rows(c, name) == pair.in_bucket(n), "{what}: {name}");
        }
        c.execute_batch("UPDATE main.t SET v = 'later' WHERE id = 100").unwrap_or_else(|e| panic!("{what}: later: {e}"));
        assert!(rows(c, "main") == pair.in_bucket(0), "{what}: later");
    }
}

/// After such a commit, the next one is a new one. With only one database, "locked" is right again.
#[test]
fn the_next_commit_has_nothing_to_do_with_it() {
    let settings = [false, true].into_iter().flat_map(|b| ["DELETE", "TRUNCATE", "PERSIST", "MEMORY", "OFF"].map(|j| (b, j)));
    for ((batched, journal), locking) in settings.flat_map(|s| ["NORMAL", "EXCLUSIVE"].map(|l| (s, l))) {
        if (locking, journal) == ("EXCLUSIVE", "OFF") {
            continue; // nothing tells us that this rollback has ended, so the next commit fails too
        }
        let what = format!("batched {batched}, {locking}, {journal}");
        let pair = Several::with(2, locking, journal, (4096, 0), in_mode(batched));
        let c = pair.conn();
        c.execute_batch("BEGIN; INSERT INTO main.t VALUES (900, 'x'); INSERT INTO o.t VALUES (900, 'x')").unwrap();
        refuse_uploads(&pair.buckets[1]);
        assert_eq!(c.execute_batch("COMMIT").unwrap_err().sqlite_error_code(), Some(ErrorCode::SystemIoFailure), "{what}");
        *pair.buckets[1].hook.lock() = None;
        c.execute_batch("BEGIN; INSERT INTO main.t VALUES (901, 'x')").unwrap();
        // In a thread of its own: SQLite asks for all uploads of a commit in one thread, and we go by that.
        let bucket = pair.buckets[0].clone();
        let faster = || S3SqliteDb::open_with_store(bucket, S3VfsOptions::new("app")).unwrap().conn().execute_batch("INSERT INTO t VALUES (500, 'faster')").unwrap();
        std::thread::scope(|s| s.spawn(faster).join().unwrap());
        assert_eq!(c.execute_batch("COMMIT").unwrap_err().sqlite_error_code(), Some(ErrorCode::DatabaseBusy), "{what}");
        assert!(!litebucket_vfs::last_vfs_error().unwrap().contains("but another one of the same COMMIT was"), "{what}");
    }
}

/// A local file takes part in the transaction, and another process was faster in one of ours. If we said "locked", the transaction would stay
/// open. SQLite has written the name of the super-journal into the journal of the local file by then, and a rollback stops reading there. So
/// whatever the app changes after that would stay in the file, and could damage it.
#[test]
fn a_local_file_that_takes_part_is_taken_back_at_once() {
    // This thread has just had such a commit with only our databases.
    Several::new(2, "NORMAL", "DELETE").conn().execute_batch("BEGIN; INSERT INTO main.t VALUES (900, 'x'); INSERT INTO o.t VALUES (900, 'x'); COMMIT").unwrap();
    // l: the local file, o: one of ours
    for (order, journal) in ["lo", "loo", "olo", "llo", "ool"].into_iter().flat_map(|o| JOURNALS.map(|j| (o, j))) {
        for (faster, begin) in (0..order.matches('o').count()).flat_map(|f| ["BEGIN", "BEGIN IMMEDIATE"].map(|b| (f, b))) {
            let what = format!("{order}, {journal}, faster in number {faster} of ours, {begin}");
            let ours: Vec<_> = order.matches('o').map(|_| Bucket::new()).collect();
            let dbs: Vec<_> = ours.iter().map(|bucket| S3SqliteDb::open_with_store(bucket.clone(), S3VfsOptions::new("app")).unwrap()).collect();
            dbs.iter().for_each(|db| db.conn().execute_batch(SEED).unwrap());
            let files: Vec<_> = order.matches('l').map(|_| std::env::temp_dir().join(format!("two-databases-{}.sqlite3", uuid::Uuid::new_v4()))).collect();
            files.iter().for_each(|file| Connection::open(file).unwrap().execute_batch(SEED).unwrap());
            let (mut o, mut l) = (dbs.iter(), files.iter());
            let paths: Vec<_> = order.chars().map(|kind| match kind {
                'l' => format!("file:{}?vfs=unix", l.next().unwrap().display()),
                _ => format!("file:{}?vfs=litebucket", o.next().unwrap().conn().path().unwrap()),
            }).collect();
            let c = Connection::open(&paths[0]).unwrap();
            let names: Vec<_> = (0..paths.len()).map(|n| if n == 0 { "main".to_string() } else { format!("d{n}") }).collect();
            for (path, name) in paths.iter().zip(&names).skip(1) {
                c.execute(&format!("ATTACH ?1 AS {name}"), [path]).unwrap();
            }
            for name in &names {
                c.execute_batch(&format!("PRAGMA {name}.journal_mode = {journal}; PRAGMA {name}.cache_size = 8")).unwrap();
            }
            let before = rows(&c, "main").unwrap();
            c.execute_batch(&format!("{begin}; {}", names.iter().map(|name| format!("UPDATE {name}.t SET v = 'x' WHERE id = 200;")).collect::<String>())).unwrap();
            let rival = S3SqliteDb::open_with_store(ours[faster].clone(), S3VfsOptions::new("app")).unwrap();
            rival.conn().execute_batch("CREATE TABLE faster (x)").unwrap();
            assert_eq!(c.execute_batch("COMMIT").unwrap_err().sqlite_error_code(), Some(ErrorCode::SystemIoFailure), "{what}");
            assert!(c.is_autocommit(), "{what}: the transaction is still open");
            drop(c);
            for file in &files {
                let there = rows(&Connection::open(file).unwrap(), "main").unwrap_or_else(|e| panic!("{what}: the local file: {e}"));
                // What comes before the one that is refused can be saved, as always. But all of it, or nothing.
                let mut saved = before.clone();
                saved[199].1 = "x".into();
                assert!(there == before || there == saved, "{what}: the local file has a part of it");
                assert!(there == before || !order.starts_with('l'), "{what}: the local file wasn't taken back");
                std::fs::remove_file(file).unwrap();
            }
        }
    }
}

/// The first one is saved, and smaller than before. The second one is refused. With `journal_mode = MEMORY`, there is no super-journal, so SQLite
/// puts the old pages of the first one back, too. We can't take that. If we said "locked", SQLite would go on with half of it, and crash.
#[test]
fn a_saved_database_that_got_smaller_stays_as_it_is() {
    let mut wrong = Vec::new();
    for (batched, locking) in [false, true].into_iter().flat_map(|b| ["NORMAL", "EXCLUSIVE"].map(|l| (b, l))) {
        for (journal, page_size) in ["DELETE", "TRUNCATE", "PERSIST", "MEMORY"].into_iter().flat_map(|j| [512, 1024, 4096, 8192, 65536].map(|p| (j, p))) {
            for earlier in [false, true] {
                let what = format!("batched {batched}, {locking}, {journal}, pages of {page_size}, a commit before that: {earlier}");
                let pair = Several::with(2, locking, journal, (page_size, 1), in_mode(batched));
                let c = pair.conn();
                if earlier {
                    c.execute_batch("INSERT INTO main.t VALUES (300, 'earlier'); DELETE FROM main.t WHERE id = 300; UPDATE o.t SET v = v WHERE id = 1").unwrap();
                }
                let old = rows(c, "o");
                c.execute_batch("BEGIN IMMEDIATE; DELETE FROM main.t WHERE id > 20; DELETE FROM o.t WHERE id > 20").unwrap();
                refuse_uploads(&pair.buckets[1]);
                c.execute_batch("COMMIT").unwrap_err();
                *pair.buckets[1].hook.lock() = None;
                let there = [0, 1].map(|n| pair.in_bucket(n));
                if [rows(c, "main"), rows(c, "o")] != there || there[1] != old || !there[0].as_ref().is_ok_and(|rows| [20, 200].contains(&rows.len())) {
                    wrong.push(format!("{what}: the connection has {:?}, the bucket {:?}", [rows(c, "main"), rows(c, "o")].map(|r| r.map(|r| r.len())), there.map(|r| r.map(|r| r.len()))));
                    continue;
                }
                let mut want = there[0].clone().unwrap();
                for id in 1001..1004 {
                    if c.execute("INSERT INTO main.t VALUES (?1, 'later')", [id]).is_ok() {
                        want.push((id, "later".into()));
                    }
                }
                if pair.in_bucket(0).as_ref() != Ok(&want) || want.len() == there[0].as_ref().unwrap().len() && !(batched && locking == "EXCLUSIVE") {
                    wrong.push(format!("{what}: {} rows said OK, the bucket has {:?}", want.len(), pair.in_bucket(0).map(|r| r.len())));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{} of 160:\n{}", wrong.len(), wrong.join("\n"));
}

/// `COMMIT` has said that the first one is locked, and the app changes more in the same transaction. SQLite has written the name of the
/// super-journal into its journal by then, and a rollback stops reading there. What stands behind it would stay in the cache, and the next commit
/// would be built on it.
#[test]
fn what_an_app_adds_after_a_locked_commit_is_taken_back_too() {
    let mut wrong = Vec::new();
    let more = ["UPDATE main.t SET v = 'more' WHERE id <= 100", "INSERT INTO main.t VALUES (901, 'more')", "DELETE FROM main.t WHERE id % 5 = 1", "UPDATE o.t SET v = 'more' WHERE id <= 100"];
    for (locking, journal) in ["NORMAL", "EXCLUSIVE"].into_iter().flat_map(|l| ["DELETE", "TRUNCATE", "PERSIST", "MEMORY"].map(|j| (l, j))) {
        for (full_buffer, page_size) in [true, false].into_iter().flat_map(|f| [1024, 4096, 8192].map(|p| (f, p))) {
            for (more, end) in more.into_iter().flat_map(|m| ["ROLLBACK", "COMMIT"].map(|e| (m, e))) {
                let what = format!("{locking}, {journal}, full buffer {full_buffer}, pages of {page_size}, {more}, {end}");
                let mut opts = S3VfsOptions::new("app");
                opts.auto_refresh_on_lock = true;
                if full_buffer {
                    (opts.sync_mode, opts.flush_interval_ms, opts.flush_max_pages, opts.max_unflushed_pages) = (SyncMode::Batched, 0, 0, 1);
                }
                let pair = Several::with(2, locking, journal, (page_size, 0), opts);
                let c = pair.conn();
                assert!(pair.dbs.iter().all(|db| db.flush().is_ok()), "{what}");
                if full_buffer {
                    c.execute_batch("INSERT INTO main.t VALUES (300, 'waits')").unwrap();
                }
                c.execute_batch("BEGIN IMMEDIATE; UPDATE main.t SET v = 'x' WHERE id = 200; UPDATE o.t SET v = 'x' WHERE id = 200").unwrap();
                if !full_buffer {
                    let rival = S3SqliteDb::open_with_store(pair.buckets[0].clone(), S3VfsOptions::new("app")).unwrap();
                    rival.conn().execute_batch("INSERT INTO t VALUES (500, 'faster')").unwrap();
                }
                assert_eq!(c.execute_batch("COMMIT").unwrap_err().sqlite_error_code(), Some(ErrorCode::DatabaseBusy), "{what}");
                let _ = c.execute_batch(more);
                if !c.is_autocommit() {
                    assert_eq!(c.execute_batch(end).is_ok(), end == "ROLLBACK", "{what}");
                }
                assert!(c.is_autocommit(), "{what}");
                let of_this = |rows: &Rows| rows.iter().filter(|(id, v)| *id == 901 || v == "x" || v == "more").count();
                let seen = ["main", "o"].map(|name| rows(c, name).map(|rows| (rows.iter().filter(|(id, _)| *id <= 200).count(), of_this(&rows))));
                // And what comes after it.
                let _ = pair.dbs.iter().map(|db| db.flush()).collect::<Vec<_>>();
                let later = ["main", "o"].map(|name| c.execute_batch(&format!("UPDATE {name}.t SET v = v || '.' WHERE id > 50")).is_ok());
                let _ = pair.dbs.iter().map(|db| db.flush()).collect::<Vec<_>>();
                let there = [0, 1].map(|n| pair.in_bucket(n).map(|rows| (rows.iter().filter(|(id, _)| *id <= 200).count(), of_this(&rows))));
                if seen != [Ok((200, 0)), Ok((200, 0))] || there != [Ok((200, 0)), Ok((200, 0))] || !later[1] || !later[0] && locking == "NORMAL" && full_buffer {
                    wrong.push(format!("{what}: rows (all, of this one): the connection {seen:?}, later {later:?}, the bucket {there:?}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}:\n{}", wrong.len(), wrong.join("\n"));
}

/// `COMMIT` has said that the first one is locked, and the app runs it again, perhaps with more in it. With `journal_mode = MEMORY`, SQLite makes
/// no super-journal, so it asks one database after the other. If the first one said OK now, the second one would be saved without it.
#[test]
fn the_same_commit_again_saves_none_of_them() {
    for locking in ["NORMAL", "EXCLUSIVE"] {
        for more in ["", "INSERT INTO main.t VALUES (901, 'more')", "INSERT INTO o.t VALUES (901, 'more')", "UPDATE main.t SET v = 'x' WHERE id > 100"] {
            let what = format!("{locking}, {more:?}");
            let pair = Several::with(2, locking, "MEMORY", (4096, 0), in_mode(true));
            let c = pair.conn();
            let mut before = rows(c, "o").unwrap();
            c.execute_batch(&format!("BEGIN IMMEDIATE; {}", to_all(2))).unwrap();
            let rival = S3SqliteDb::open_with_store(pair.buckets[0].clone(), S3VfsOptions::new("app")).unwrap();
            rival.conn().execute_batch("INSERT INTO t VALUES (500, 'faster')").unwrap();
            assert_eq!(c.execute_batch("COMMIT").unwrap_err().sqlite_error_code(), Some(ErrorCode::DatabaseBusy), "{what}");
            let _ = c.execute_batch(more); // SQLite has written some of the pages out, and they are gone
            assert!(c.execute_batch("COMMIT").is_err(), "{what}");
            if !c.is_autocommit() {
                c.execute_batch("ROLLBACK").unwrap();
            }
            assert_eq!((rows(c, "o").as_ref(), pair.in_bucket(1).as_ref()), (Ok(&before), Ok(&before)), "{what}: the second database");
            before.push((500, "faster".into()));
            assert_eq!(pair.in_bucket(0), Ok(before), "{what}: the first database");
        }
    }
}

/// The transaction grows, and what it has added is deleted again, so SQLite never writes its last pages. Then a COMMIT asks for the size of the
/// file, as a rollback does. It must not count as one. We only believe in a rollback when SQLite asks for the sector size: if a later SQLite did
/// that in a COMMIT, this test would be red. That a rollback does get there: `an_empty_transaction_after_a_failed_commit`. Opening the
/// database gets there, too, so half of the time another connection does that in between.
#[test]
fn the_same_commit_again_after_the_last_pages_are_free() {
    let more = [
        "CREATE TABLE more (x); WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 100) INSERT INTO more SELECT zeroblob(4000) FROM c; DROP TABLE more",
        "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 100) INSERT INTO t SELECT x + 5000, zeroblob(4000) FROM c; DELETE FROM t WHERE id > 5000",
    ];
    let mut wrong = Vec::new();
    let mut asked = 0;
    for (batched, locking) in [false, true].into_iter().flat_map(|b| ["NORMAL", "EXCLUSIVE"].map(|l| (b, l))) {
        for (journal, page_size) in [("DELETE", 4096), ("MEMORY", 4096), ("MEMORY", 1024), ("OFF", 4096)] {
            for ((databases, auto_vacuum), others) in [(1, 0), (1, 2), (2, 0), (2, 2)].into_iter().flat_map(|d| [false, true].map(|o| (d, o))) {
                for (more, before_the_first) in more.into_iter().flat_map(|m| [(m, false), (m, true)]) {
                    for refused in 0..databases {
                        let what = format!("batched {batched}, {locking}, {journal}, pages of {page_size}, {databases} databases, {refused} refused, auto_vacuum {auto_vacuum}, others open it: {others}, before the first COMMIT: {before_the_first}, {:.14}", more);
                        let several = Several::with(databases, locking, journal, (page_size, auto_vacuum), in_mode(batched));
                        let c = several.conn();
                        // A normal cache. With a small one, SQLite writes them out before they are free, and this test is green whatever we do.
                        let cache: String = NAMES[..databases].iter().map(|name| format!("PRAGMA {name}.cache_size = -4000;")).collect();
                        c.execute_batch(&cache).unwrap();
                        let rows_of_all: String = NAMES[..databases].iter().map(|name| format!("INSERT INTO {name}.t VALUES (900, 'step 1');")).collect();
                        c.execute_batch(&format!("BEGIN IMMEDIATE; {rows_of_all}")).unwrap();
                        if before_the_first {
                            c.execute_batch(more).unwrap();
                        }
                        let rival = S3SqliteDb::open_with_store(several.buckets[refused].clone(), S3VfsOptions::new("app")).unwrap();
                        rival.conn().execute_batch("INSERT INTO t VALUES (500, 'faster')").unwrap();
                        let mut said = vec![c.execute_batch("COMMIT").is_ok()];
                        for _ in 0..3 {
                            if others {
                                let other = Connection::open(format!("file:{}?vfs=litebucket", several.dbs[refused].conn().path().unwrap())).unwrap();
                                other.busy_timeout(std::time::Duration::ZERO).unwrap();
                                let _ = other.execute_batch("BEGIN IMMEDIATE; ROLLBACK");
                            }
                            if !c.is_autocommit() {
                                if !before_the_first {
                                    let _ = c.execute_batch(more);
                                }
                                said.push(c.execute_batch("COMMIT").is_ok());
                            }
                        }
                        asked += 1;
                        if !c.is_autocommit() {
                            let _ = c.execute_batch("ROLLBACK");
                        }
                        let is_there = |n: usize| several.in_bucket(n).map(|rows| rows.iter().any(|row| row.0 == 900));
                        let there: Vec<_> = (0..databases).map(is_there).collect();
                        // Nothing may be saved after the one that is refused.
                        let others_saved = there[refused..].contains(&Ok(true));
                        if said.contains(&true) || others_saved || there[refused] != Ok(false) || there.iter().any(|t| t.is_err()) {
                            wrong.push(format!("{what}: said OK {said:?}, step 1 is there {there:?}"));
                        }
                    }
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{} of {asked}:\n{}", wrong.len(), wrong[..wrong.len().min(40)].join("\n"));
}

/// SQLite's pages can be smaller or larger than ours. Whatever comes after the failure: it is there if it said OK, and only then.
#[test]
fn what_comes_after_is_told_right_with_every_page_size() {
    let mut wrong = Vec::new();
    for page_size in [512, 1024, 4096, 8192, 65536] {
        for (batched, locking) in [false, true].into_iter().flat_map(|b| ["NORMAL", "EXCLUSIVE"].map(|l| (b, l))) {
            for (journal, refused) in ["DELETE", "MEMORY"].into_iter().flat_map(|j| [0, 1].map(|r| (j, r))) {
                let pair = Several::with(2, locking, journal, (page_size, 0), in_mode(batched));
                pair.fails_halfway("BEGIN IMMEDIATE", "COMMIT", refused);
                for (n, name) in ["main", "o"].into_iter().enumerate() {
                    let said_ok: Vec<_> = (1001..1005).map(|id| pair.conn().execute(&format!("INSERT INTO {name}.t VALUES (?1, 'later')"), [id]).is_ok()).collect();
                    let there = pair.dbs[n].flush().map_err(|e| e.to_string()).and_then(|_| pair.in_bucket(n));
                    let there = there.map(|rows| (1001..1005).map(|id| rows.iter().any(|row| row.0 == id)).collect::<Vec<_>>());
                    if there.as_ref() != Ok(&said_ok) {
                        wrong.push(format!("{page_size}, batched {batched}, {locking}, {journal}, {refused} refused, {name}: said OK {said_ok:?}, there {there:?}"));
                    }
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{} of 160:\n{}", wrong.len(), wrong.join("\n"));
}

/// SQLite copies the old pages into its journal. These end like the name of a super-journal, because somebody has written that into a row.
#[test]
fn rows_that_look_like_the_name_of_a_super_journal() {
    for (locking, refused) in ["NORMAL", "EXCLUSIVE"].into_iter().flat_map(|l| [(l, 0), (l, 1)]) {
        let pair = Several::new(2, locking, "DELETE");
        let c = pair.conn();
        for name in ["main", "o"] {
            c.execute_batch(&format!("UPDATE {name}.t SET v = replace(hex(zeroblob(2000)), '00', '-mj0123449AB') WHERE id % 4 = 0")).unwrap();
        }
        let before = rows(c, "main").unwrap();
        let changed: Rows = before.iter().map(|(id, v)| (*id, format!("{v}{id:0300}"))).collect();
        pair.fails_halfway("BEGIN IMMEDIATE", "COMMIT", refused);
        for (n, name) in ["main", "o"].into_iter().enumerate() {
            let want = if n < refused { &changed } else { &before };
            assert!(rows(c, name).as_ref() == Ok(want) && pair.in_bucket(n).as_ref() == Ok(want), "{locking}, {refused} refused: {name}");
        }
    }
}

/// The child gets a copy of what its parent's thread knows about the commit that it is in. It runs in a process of its own: if another
/// test held one of SQLite's locks, the child would wait for it forever.
#[cfg(unix)]
#[test]
fn a_fork_in_the_middle_of_such_a_commit() {
    if std::env::var_os("TWO_DATABASES_FORKS").is_none() {
        let mut alone = std::process::Command::new(std::env::current_exe().unwrap());
        let out = alone.args(["--exact", "a_fork_in_the_middle_of_such_a_commit"]).env("TWO_DATABASES_FORKS", "1").output().unwrap();
        assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stdout));
        return;
    }
    /// What a new process does, and what it sees.
    fn is_as_always(locking: &str) -> bool {
        [0, 1].into_iter().all(|refused| {
            let pair = Several::new(2, locking, "DELETE");
            let c = pair.conn();
            for name in ["o", "main"] {
                c.execute(&format!("INSERT INTO {name}.t VALUES (300, 'one alone')"), []).unwrap(); // its first commits
            }
            let before = rows(c, "main").unwrap();
            let changed: Rows = before.iter().map(|(id, v)| (*id, format!("{v}{id:0300}"))).collect();
            pair.fails_halfway("BEGIN IMMEDIATE", "COMMIT", refused);
            ["main", "o"].into_iter().enumerate().all(|(n, name)| {
                let want = if n < refused { &changed } else { &before };
                rows(c, name).as_ref() == Ok(want) && pair.in_bucket(n).as_ref() == Ok(want)
            })
        })
    }
    fn passes_in_child(locking: &str, inherited: Option<&Connection>) -> bool {
        // SAFETY: the child runs the check and exits without unwinding or running exit handlers.
        unsafe {
            let pid = libc::fork();
            if pid == 0 {
                libc::alarm(30);
                let refused = inherited.is_none_or(|c| c.execute_batch("INSERT INTO o.t VALUES (900, 'the child')").is_err());
                let ok = refused && std::panic::catch_unwind(|| is_as_always(locking)).unwrap_or(false);
                libc::_exit(if ok { 0 } else { 1 });
            }
            let mut status = 0;
            assert_eq!(libc::waitpid(pid, &mut status, 0), pid);
            libc::WIFEXITED(status) && libc::WEXITSTATUS(status) == 0
        }
    }
    for locking in ["NORMAL", "EXCLUSIVE"] {
        let pair = Several::new(2, locking, "DELETE");
        let c = pair.conn();
        let before = rows(c, "o").unwrap();
        c.execute_batch(&format!("BEGIN IMMEDIATE; {}", to_all(2))).unwrap();
        // The first one is saved, and the second one is about to be refused.
        let passed = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let (seen, how) = (passed.clone(), locking.to_string());
        pair.buckets[1].on_request(move |op, key| match op {
            Op::Put => {
                let on_this_thread = passes_in_child(&how, None);
                let on_another = std::thread::scope(|s| s.spawn(|| passes_in_child(&how, None)).join().unwrap());
                seen.lock().push((on_this_thread, on_another));
                Err(S3Error::Status { status: 403, key: key.into(), body: String::new() })
            }
            _ => Ok(()),
        });
        c.execute_batch("COMMIT").unwrap_err();
        *pair.buckets[1].hook.lock() = None;
        let passed = passed.lock().clone();
        assert!(!passed.is_empty() && passed.iter().all(|p| *p == (true, true)), "{locking}: {passed:?}");
        assert!(passes_in_child(locking, Some(c)), "{locking}: right after it");
        assert_eq!(rows(c, "o"), Ok(before.clone()), "{locking}");
        assert_eq!(pair.in_bucket(1), Ok(before), "{locking}");
    }
}

/// A thread can end with a connection that is still open, and with its transaction. SQLite then rolls back, and what we keep for each thread
/// is gone already. A panic in there would end the whole process, so this has one of its own.
#[test]
fn a_thread_ends_with_its_connection() {
    struct Last(Several, &'static str);
    impl Drop for Last {
        fn drop(&mut self) {
            let _ = self.0.conn().execute_batch(self.1);
        }
    }
    thread_local! {
        /// It is there from the first step of the thread, so it goes last.
        static LAST: RefCell<Option<Last>> = const { RefCell::new(None) };
    }
    if std::env::var_os("TWO_DATABASES_THREAD_ENDS").is_none() {
        let mut alone = std::process::Command::new(std::env::current_exe().unwrap());
        let args = ["--exact", "a_thread_ends_with_its_connection", "--nocapture"];
        let out = alone.args(args).env("TWO_DATABASES_THREAD_ENDS", "1").output().unwrap();
        let said = format!("{}{}", String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr));
        assert!(out.status.success() && !said.contains("panicked"), "{}: {said}", out.status);
        return;
    }
    let small = |databases: usize| NAMES[..databases].iter().map(|name| format!("INSERT INTO {name}.t VALUES (900, 'open');")).collect::<String>();
    for (batched, locking) in [false, true].into_iter().flat_map(|b| ["NORMAL", "EXCLUSIVE"].map(|l| (b, l))) {
        for (journal, databases) in ["DELETE", "MEMORY"].into_iter().flat_map(|j| [1, 2].map(|d| (j, d))) {
            for how in ["a small transaction is open", "a large one is open", "its COMMIT was locked", "the COMMIT comes at the end and is refused"] {
                let what = format!("batched {batched}, {locking}, {journal}, {databases} databases: {how}");
                println!("{what}");
                let several = Several::with(databases, locking, journal, (4096, 0), in_mode(batched));
                let buckets = several.buckets.clone();
                let last = buckets[databases - 1].clone();
                let before = several.in_bucket(databases - 1).unwrap();
                let sql = format!("BEGIN IMMEDIATE; {}", if how.contains("large") { to_all(databases) } else { small(databases) });
                std::thread::spawn(move || {
                    LAST.with(|slot| {
                        litebucket_vfs::last_vfs_error(); // it is there from now on, and gone before the connection
                        several.conn().execute_batch(&sql).unwrap();
                        if how.contains("locked") {
                            let rival = S3SqliteDb::open_with_store(last.clone(), S3VfsOptions::new("app")).unwrap();
                            rival.conn().execute_batch("DELETE FROM t WHERE id > 200").unwrap();
                            rival.conn().execute_batch("CREATE TABLE faster (x)").unwrap();
                            several.conn().execute_batch("COMMIT").unwrap_err();
                        } else if how.contains("refused") {
                            refuse_uploads(&last);
                        }
                        *slot.borrow_mut() = Some(Last(several, if how.contains("refused") { "COMMIT" } else { "" }));
                    });
                })
                .join()
                .unwrap();
                buckets.iter().for_each(|bucket| *bucket.hook.lock() = None);
                let after = Several { buckets, dbs: Vec::new() };
                assert_eq!(after.in_bucket(databases - 1), Ok(before.clone()), "{what}");
                let first = after.in_bucket(0).unwrap_or_else(|e| panic!("{what}: {e}"));
                assert!(first == before || databases == 2 && how.contains("COMMIT"), "{what}: the first database");
            }
        }
    }
}

/// The first database is a local file, so another VFS makes the super-journal and deletes it.
#[test]
fn attached_to_a_local_database() {
    for journal in JOURNALS {
        let bucket = Bucket::new();
        let db = S3SqliteDb::open_with_store(bucket.clone(), S3VfsOptions::new("app")).unwrap();
        db.conn().execute_batch(SEED).unwrap();
        let file = std::env::temp_dir().join(format!("two-databases-{}-{journal}.sqlite3", uuid::Uuid::new_v4()));
        let c = Connection::open(&file).unwrap();
        c.execute_batch(SEED).unwrap();
        c.execute("ATTACH ?1 AS o", [format!("file:{}?vfs=litebucket", db.conn().path().unwrap())]).unwrap();
        c.execute_batch(&format!(
            "PRAGMA o.cache_size = 8; PRAGMA locking_mode = EXCLUSIVE; PRAGMA main.journal_mode = {journal}; PRAGMA o.journal_mode = {journal}"
        ))
        .unwrap();
        let before = [rows(&c, "main").unwrap(), rows(&c, "o").unwrap()];
        c.execute_batch(&format!("BEGIN IMMEDIATE; {}", to_all(2))).unwrap();
        refuse_uploads(&bucket);
        c.execute_batch("COMMIT").unwrap_err();
        *bucket.hook.lock() = None;
        assert_eq!(rows(&c, "main").as_ref(), Ok(&before[0]), "{journal}: the local one");
        assert_eq!(rows(&c, "o").as_ref(), Ok(&before[1]), "{journal}: the attached one");
        let mut want = before[1].clone();
        for id in 1001..1004 {
            if c.execute("INSERT INTO o.t VALUES (?1, 'later')", [id]).is_ok() {
                want.push((id, "later".into()));
            }
        }
        let cold = S3SqliteDb::open_with_store(bucket, S3VfsOptions::new("app")).unwrap();
        assert_eq!(rows(cold.conn(), "main"), Ok(want), "{journal}: in the bucket");
        drop(c);
        std::fs::remove_file(&file).unwrap();
    }
}
