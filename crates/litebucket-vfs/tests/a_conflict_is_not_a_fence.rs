//! Amazon says 409 to an upload if another one for the same name is under way. It says nothing about whose that is, or whether it arrives.

mod common;

use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use common::{Bucket, Op};
use litebucket_cas::{BlockingObjectStore, S3Error};
use litebucket_vfs::{S3SqliteDb, S3VfsOptions, SyncMode, VfsError, WalReplicator, WalReplicatorConfig, pull_sqlite_file_for_replication, pull_sqlite_file_with_store, push_sqlite_file_with_store};
use rusqlite::{Connection, ErrorCode};

/// The next uploads whose name contains `part` get these answers and aren't stored. `meanwhile` happens before the first of them. Returns how many
/// got theirs.
fn answers(bucket: &Bucket, part: &'static str, statuses: &[u16], meanwhile: impl FnOnce() + Send + 'static) -> Arc<AtomicUsize> {
    let given = Arc::new(AtomicUsize::new(0));
    let counts = given.clone();
    let left = Mutex::new((statuses.iter().copied().collect::<VecDeque<_>>(), Some(meanwhile)));
    bucket.on_request(move |op, key| {
        if op != Op::Put || !key.contains(part) {
            return Ok(());
        }
        let (status, meanwhile) = {
            let mut left = left.lock().unwrap();
            (left.0.pop_front(), left.1.take())
        };
        let Some(status) = status else { return Ok(()) };
        if let Some(meanwhile) = meanwhile {
            meanwhile();
        }
        counts.fetch_add(1, SeqCst);
        Err(match status {
            412 => S3Error::PreconditionFailed(key.into()),
            status => S3Error::Status { status, key: key.into(), body: "ConditionalRequestConflict".into() },
        })
    });
    given
}

/// The next upload whose name contains `part` hears 409. After that, each look for number 1 fails, four times, and theirs lands once somebody asks for
/// the newest commit.
fn then_the_look_fails(bucket: &Bucket, part: &'static str, theirs_lands: impl FnOnce() + Send + 'static) -> Arc<AtomicUsize> {
    let given = Arc::new(AtomicUsize::new(0));
    let (counts, left) = (given.clone(), Mutex::new((4, Some(theirs_lands))));
    bucket.on_request(move |op, key| {
        let says = |status| Err(S3Error::Status { status, key: key.into(), body: "no".into() });
        if op == Op::Put && key.contains(part) && counts.load(SeqCst) == 0 {
            counts.store(1, SeqCst);
            return says(409);
        }
        if op != Op::Read || counts.load(SeqCst) == 0 {
            return Ok(());
        }
        let mut left = left.lock().unwrap();
        if key == "app/ltx/0000000000000001.ltx" && left.0 > 0 {
            left.0 -= 1;
            return says(503);
        }
        let lands = left.1.take_if(|_| key == "app/ltx/");
        drop(left);
        lands.into_iter().for_each(|lands| lands());
        Ok(())
    });
    given
}

/// A server with a file of its own and a replicator.
struct Server {
    file: PathBuf,
    app: Connection,
    rep: WalReplicator,
}

impl Server {
    fn new(bucket: &Arc<Bucket>, dir: &Path, name: &str) -> Self {
        let file = dir.join(name);
        let app = Connection::open(&file).unwrap();
        app.execute_batch("PRAGMA journal_mode = WAL; CREATE TABLE IF NOT EXISTS t (n INTEGER)").unwrap();
        let rep = WalReplicator::with_config(bucket.clone(), &file, "app", None, Default::default());
        Self { file, app, rep }
    }
}

fn folder() -> PathBuf {
    let dir = std::env::temp_dir().join(format!("lb-conflict-{}", uuid::Uuid::new_v4().simple()));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn numbers(conn: &Connection) -> Vec<i64> {
    conn.prepare("SELECT n FROM t ORDER BY n").unwrap().query_map([], |r| r.get(0)).unwrap().map(Result::unwrap).collect()
}

fn pulled(bucket: &Arc<Bucket>, dir: &Path) -> Vec<i64> {
    let copy = dir.join(uuid::Uuid::new_v4().to_string());
    pull_sqlite_file_with_store(bucket.clone(), "app", &copy, None).unwrap();
    numbers(&Connection::open(copy).unwrap())
}

fn open(bucket: &Arc<Bucket>, sync_mode: SyncMode) -> S3SqliteDb {
    let mut opts = S3VfsOptions::new("app");
    (opts.sync_mode, opts.write_lease, opts.flush_interval_ms) = (sync_mode, sync_mode == SyncMode::Batched, 3_600_000);
    opts.auto_refresh_on_lock = true; // as every address has it
    S3SqliteDb::open_with_store(bucket.clone(), opts).unwrap()
}

/// As a framework does it.
fn try_again(db: &S3SqliteDb, sql: &str) {
    let began = Instant::now();
    while let Err(e) = db.conn().execute_batch(sql) {
        assert!(began.elapsed() < Duration::from_secs(5), "{sql}: {e}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn code(result: rusqlite::Result<()>) -> Option<ErrorCode> {
    result.err().and_then(|e| e.sqlite_error_code())
}

#[test]
fn replicate_goes_on_after_a_conflict() {
    let (dir, bucket) = (folder(), Bucket::new());
    let mut server = Server::new(&bucket, &dir, "app");
    server.rep.sync_once().unwrap();
    server.app.execute_batch("INSERT INTO t VALUES (1)").unwrap();
    answers(&bucket, "/ltx/", &[409, 409], || ());
    for _ in 0..2 {
        let e = server.rep.sync_once().unwrap_err();
        assert!(matches!(e, VfsError::S3(S3Error::Status { status: 409, .. })), "{e}");
    }
    server.rep.sync_once().unwrap();
    server.app.execute_batch("INSERT INTO t VALUES (2)").unwrap();
    server.rep.sync_once().unwrap();
    assert_eq!(pulled(&bucket, &dir), [1, 2]);
    std::fs::remove_dir_all(dir).unwrap();
}

/// Two servers begin under one name at the same moment, each with a database of its own. Ours hears 409, and theirs lands. If ours tried again, it would
/// take theirs for an older backup of its own, and replace it without a word.
#[test]
fn replicate_ends_at_a_conflict_in_its_first_upload() {
    let (dir, first) = (folder(), "app/ltx/0000000000000001.ltx");
    let theirs = {
        let bucket = Bucket::new();
        Server::new(&bucket, &dir, "theirs").rep.sync_once().unwrap();
        bucket.objects.lock()[first].0.clone()
    };
    let ways = [("with a WAL", "/ltx/"), ("without a WAL", "/ltx/"), ("in pieces", "/ltx/"), ("in pieces", "/snapshots/")];
    for ((how, part), look_fails) in ways.into_iter().flat_map(|way| [(way, false), (way, true)]) {
        let case = format!("{how}, {}, the look fails: {look_fails}", part.trim_matches('/'));
        let bucket = Bucket::new();
        let mut server = Server::new(&bucket, &dir, &case);
        server.app.execute_batch("WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 9000) INSERT INTO t SELECT i FROM n").unwrap();
        if how == "without a WAL" {
            // Then the first upload is a `push`.
            server.app.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
        }
        let cfg = WalReplicatorConfig { snapshot_chunk_pages: if how == "in pieces" { 8 } else { 0 }, ..Default::default() };
        server.rep = WalReplicator::with_config(bucket.clone(), &server.file, "app", None, cfg);
        let (there, body) = (Arc::downgrade(&bucket), theirs.clone());
        let lands = move || drop(there.upgrade().unwrap().put_object(first, body));
        let given = if look_fails { then_the_look_fails(&bucket, part, lands) } else { answers(&bucket, part, &[409], lands) };
        // The program goes on until it's fenced.
        let ended_after = (1..=8).find(|_| matches!(server.rep.sync_once(), Err(VfsError::Fenced)));
        assert_eq!(given.load(SeqCst), 1);
        if !bucket.objects.lock().contains_key(first) {
            bucket.put_object(first, theirs.clone()).unwrap(); // theirs takes longer
        }
        let commits: Vec<_> = bucket.objects.lock().iter().filter(|(key, _)| key.contains("/ltx/")).map(|(key, (body, _))| (key.clone(), body.clone())).collect();
        assert!(commits == [(first.to_string(), theirs.clone())], "{case}: {} commits, and theirs has to be the only one", commits.len());
        assert_eq!(ended_after, Some(1), "{case}");
    }
    std::fs::remove_dir_all(dir).unwrap();
}

/// Its first commit is confirmed, and the app has written meanwhile. That goes up in the same pass, and there, a 409 is no end any more.
#[test]
fn replicate_goes_on_after_a_conflict_right_after_its_first_commit() {
    let (dir, bucket) = (folder(), Bucket::new());
    let mut server = Server::new(&bucket, &dir, "app");
    server.app.execute_batch("INSERT INTO t VALUES (1)").unwrap();
    let cfg = WalReplicatorConfig { checkpoint_threshold_pages: 1, ..Default::default() };
    server.rep = WalReplicator::with_config(bucket.clone(), &server.file, "app", None, cfg);
    let (file, refused) = (server.file.clone(), Arc::new(AtomicUsize::new(0)));
    let counts = refused.clone();
    bucket.on_request(move |op, key| match key {
        "app/ltx/0000000000000001.ltx" if op == Op::Put => {
            Connection::open(&file).unwrap().execute_batch("INSERT INTO t VALUES (2)").unwrap();
            Ok(())
        }
        "app/ltx/0000000000000002.ltx" if op == Op::Put && counts.fetch_add(1, SeqCst) == 0 => {
            Err(S3Error::Status { status: 409, key: key.into(), body: "ConditionalRequestConflict".into() })
        }
        _ => Ok(()),
    });
    let e = server.rep.sync_once().unwrap_err();
    assert!(matches!(e, VfsError::S3(S3Error::Status { status: 409, .. })), "{e}");
    server.rep.sync_once().unwrap();
    assert_eq!((refused.load(SeqCst), pulled(&bucket, &dir)), (2, vec![1, 2]));
    std::fs::remove_dir_all(dir).unwrap();
}

/// Two servers have the same backup, and their apps make the same change. The bucket has only one of them.
#[test]
fn replicate_does_not_take_an_equal_commit_of_another_server_for_its_own() {
    let dir = folder();
    for status in [409, 503] {
        let bucket = Bucket::new();
        let mut first = Server::new(&bucket, &dir, &format!("first-{status}"));
        first.app.execute_batch("INSERT INTO t VALUES (0)").unwrap();
        first.rep.sync_once().unwrap();
        pull_sqlite_file_for_replication(bucket.clone(), "app", &dir.join(format!("second-{status}")), None).unwrap();
        let mut second = Server::new(&bucket, &dir, &format!("second-{status}"));
        second.rep.sync_once().unwrap();
        let before = bucket.frames("app").len();
        assert_eq!(before, 1, "{status}: the second one has the first one's state, and goes on from there");
        for server in [&first, &second] {
            server.app.execute_batch("UPDATE t SET n = n + 1").unwrap();
        }
        answers(&bucket, "/ltx/", &[status], || ());
        let e = second.rep.sync_once().unwrap_err();
        assert!(!matches!(e, VfsError::Fenced), "{status}: nobody has written yet: {e}");
        first.rep.sync_once().unwrap();
        assert_eq!(bucket.frames("app").len(), before + 1, "{status}");
        let then = second.rep.sync_once();
        assert!(matches!(then, Err(VfsError::Fenced)), "{status}: {} takes the other one's commit for its own: {then:?}", second.file.display());
        assert_eq!(pulled(&bucket, &dir), [1], "{status}");
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn batched_commits_wait_for_a_conflict_to_end() {
    for conflicts in 1..=3 {
        let bucket = Bucket::new();
        let db = open(&bucket, SyncMode::Batched);
        db.conn().execute_batch("CREATE TABLE t (n); PRAGMA litebucket_flush").unwrap();
        // Before the row: it can go up in the background at once.
        let given = answers(&bucket, "/ltx/", &vec![409; conflicts], || ());
        db.conn().execute_batch("INSERT INTO t VALUES (1)").unwrap();
        try_again(&db, "PRAGMA litebucket_flush");
        assert_eq!((given.load(SeqCst), numbers(open(&bucket, SyncMode::Strict).conn())), (conflicts, vec![1]));
    }
}

#[test]
fn batched_commits_are_reported_if_somebody_else_has_won() {
    let bucket = Bucket::new();
    let db = open(&bucket, SyncMode::Batched);
    db.conn().execute_batch("CREATE TABLE t (n); PRAGMA litebucket_flush").unwrap();
    let theirs = open(&bucket, SyncMode::Strict);
    answers(&bucket, "/ltx/", &[409], move || theirs.conn().execute_batch("INSERT INTO t VALUES (2)").unwrap());
    db.conn().execute_batch("INSERT INTO t VALUES (1)").unwrap();
    let mut said = Vec::new();
    while !said.last().is_some_and(|e: &String| e.contains("LITEBUCKET_LOST_COMMIT")) {
        said.push(db.conn().execute_batch("PRAGMA litebucket_flush").map_or_else(|e| e.to_string(), |()| "it's there".into()));
        assert!(said.len() < 10, "{said:?}");
    }
    assert_eq!(numbers(open(&bucket, SyncMode::Strict).conn()), [2]);
}

/// A framework tries again after "database is locked", and not after "disk I/O error". That one means that nobody knows what has become of it.
///
/// Once a try has heard a 503, a conflict can be about that one, and it uses up none of the four.
#[test]
fn a_strict_commit_is_locked_out_by_a_long_conflict() {
    let (locked, io) = (Some(ErrorCode::DatabaseBusy), Some(ErrorCode::SystemIoFailure));
    for (statuses, hears) in [(vec![412], locked), (vec![409; 4], locked), (vec![409], None), (vec![409, 503, 409, 409], None), (vec![409, 503, 503, 503], io), (vec![503; 4], io)] {
        let bucket = Bucket::new();
        let db = open(&bucket, SyncMode::Strict);
        db.conn().execute_batch("CREATE TABLE t (n)").unwrap();
        let given = answers(&bucket, "/ltx/", &statuses, || ());
        assert_eq!(code(db.conn().execute_batch("INSERT INTO t VALUES (1)")), hears, "{statuses:?}");
        assert_eq!(given.load(SeqCst), statuses.len(), "{statuses:?}");
        if hears.is_some() {
            try_again(&db, "INSERT INTO t VALUES (1)");
        }
        assert_eq!(numbers(open(&bucket, SyncMode::Strict).conn()), [1], "{statuses:?}");
    }
}

#[test]
fn a_strict_commit_is_locked_out_if_somebody_else_has_won() {
    let bucket = Bucket::new();
    let db = open(&bucket, SyncMode::Strict);
    db.conn().execute_batch("CREATE TABLE t (n)").unwrap();
    let theirs = open(&bucket, SyncMode::Strict);
    answers(&bucket, "/ltx/", &[409], move || theirs.conn().execute_batch("INSERT INTO t VALUES (2)").unwrap());
    assert_eq!(code(db.conn().execute_batch("INSERT INTO t VALUES (1)")), Some(ErrorCode::DatabaseBusy));
    try_again(&db, "INSERT INTO t VALUES (1)");
    assert_eq!(numbers(open(&bucket, SyncMode::Strict).conn()), [1, 2]);
}

/// It's there, but nobody has said so: the answer got lost, the next tries hear "it's there" (412), and every look at it fails. After "database is
/// locked", a framework would write the row a second time.
#[test]
fn a_strict_commit_that_may_have_landed_is_never_locked_out() {
    for conflicts in 0..2 {
        let bucket = Bucket::new();
        let db = open(&bucket, SyncMode::Strict);
        db.conn().execute_batch("CREATE TABLE t (n)").unwrap();
        let (there, puts) = (Arc::downgrade(&bucket), AtomicUsize::new(0));
        bucket.on_request(move |op, key| {
            let no = |status| Err(S3Error::Status { status, key: key.into(), body: String::new() });
            match op {
                Op::Put if key.contains("/ltx/") => match puts.fetch_add(1, SeqCst) {
                    n if n < conflicts => return no(409),
                    n if n == conflicts => there.upgrade().unwrap().loses_an_answer.store(true, SeqCst),
                    _ => {}
                },
                Op::Read if key.ends_with(".ltx") && puts.load(SeqCst) > 0 => return no(503),
                _ => {}
            }
            Ok(())
        });
        assert_eq!(code(db.conn().execute_batch("INSERT INTO t VALUES (1)")), Some(ErrorCode::SystemIoFailure), "after {conflicts} conflicts");
        *bucket.hook.lock() = None;
        assert_eq!(numbers(open(&bucket, SyncMode::Strict).conn()), [1], "after {conflicts} conflicts");
    }
}

#[test]
fn a_cleanup_waits_for_a_conflict_and_is_locked_out_by_a_long_one() {
    let (locked, io) = (Some(ErrorCode::DatabaseBusy), Some(ErrorCode::SystemIoFailure));
    for (part, statuses, hears) in [
        ("manifest.json", vec![409], None),
        ("manifest.json", vec![409; 9], locked),
        ("manifest.json", vec![503; 9], io),
        // A snapshot that is kept for restores. Without it, nobody can go back to the first one.
        ("/snapshots/base-", vec![409], None),
    ] {
        let bucket = Bucket::new();
        let db = open(&bucket, SyncMode::Strict);
        db.conn().execute_batch("CREATE TABLE t (n); PRAGMA litebucket_compact; INSERT INTO t VALUES (1)").unwrap();
        let given = answers(&bucket, part, &statuses, || ());
        assert_eq!(code(db.conn().execute_batch("PRAGMA litebucket_compact")), hears, "{part}: {statuses:?}");
        assert!(given.load(SeqCst) == statuses.len() || statuses.len() == 9, "{part}: {statuses:?}, {given:?}");
        *bucket.hook.lock() = None;
        assert!(hears.is_some() || bucket.bases("app").contains(&1), "{part}: {statuses:?}, {:?}", bucket.bases("app"));
        assert_eq!(numbers(open(&bucket, SyncMode::Strict).conn()), [1], "{part}: {statuses:?}");
    }
}

/// Only that the row gets there. A claim that is refused and one without an answer both mean "busy", so this can't tell a conflict from an outage.
#[test]
fn the_write_lease_is_claimed_after_a_conflict() {
    let bucket = Bucket::new();
    let db = open(&bucket, SyncMode::Batched);
    let given = answers(&bucket, "write_lock.json", &[409, 409], || ());
    db.conn().execute_batch("CREATE TABLE t (n); INSERT INTO t VALUES (1); PRAGMA litebucket_flush").unwrap();
    assert_eq!((given.load(SeqCst), numbers(open(&bucket, SyncMode::Strict).conn())), (2, vec![1]));
}

#[test]
fn push_says_that_a_database_is_there_only_if_it_is() {
    let (dir, bucket) = (folder(), Bucket::new());
    let file = dir.join("app");
    Connection::open(&file).unwrap().execute_batch("CREATE TABLE t (n); INSERT INTO t VALUES (1)").unwrap();
    let push = || push_sqlite_file_with_store(bucket.clone(), "app", &file, false);
    answers(&bucket, "/ltx/", &[409], || ());
    let e = push().unwrap_err();
    assert!(matches!(e, VfsError::S3(S3Error::Status { status: 409, .. })), "{e}");
    // Some say 409, too, if it's there.
    let there = Arc::downgrade(&bucket);
    answers(&bucket, "/ltx/", &[409], move || drop(there.upgrade().unwrap().put_object("app/ltx/0000000000000001.ltx", vec![1; 100])));
    assert!(matches!(push(), Err(VfsError::Fenced)));
    bucket.objects.lock().clear();
    push().unwrap();
    assert_eq!(pulled(&bucket, &dir), [1]);
    std::fs::remove_dir_all(dir).unwrap();
}
