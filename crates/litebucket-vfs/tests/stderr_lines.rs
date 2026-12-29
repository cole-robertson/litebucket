//! What LiteBucket says on stderr when commits that said OK are lost, or may be: while the process runs, and at its end.
//! A process whose stderr is full, or has no reader any more, has to go on and end as if nothing had been said.
//!
//! The bucket is a folder: what is in there outlives the process. Unlike other Rust programs, this one dies of a SIGPIPE,
//! as programs in C, the `sqlite3` shell, and some in Python do.
#![cfg(unix)]

use std::hash::{DefaultHasher, Hash, Hasher};
use std::io::{BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering::SeqCst};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, BlockingS3Client, ListedObject, ObjectData, S3Config, S3Error, S3MetricsSnapshot};
use litebucket_vfs::{S3SqliteDb, S3VfsOptions, SyncMode, begin_shutdown_drain, flush_prefix};

#[allow(dead_code)]
#[path = "common/silent_server.rs"]
mod silent_server;

const WORKS: u8 = 0;
/// Commits get a 503, and are not stored.
const UPLOADS_FAIL: u8 = 1;
/// Whatever is written lands, and gets no answer.
const NO_ANSWER: u8 = 2;
/// Nothing gets an answer, and nothing is stored.
const DOWN: u8 = 3;
/// Commits wait on their way, until this changes.
const UPLOADS_WAIT: u8 = 4;
/// Commits can't be deleted, because of a legal hold for example.
const COMMITS_STAY: u8 = 5;
/// The lists of older snapshots can't be written.
const NO_OLD_LISTS: u8 = 6;
/// The same, for compactions that run in the background.
const NO_OLD_LISTS_LATER: u8 = 7;
/// What compactions have replaced can't be deleted. They run in the background.
const SNAPSHOTS_STAY: u8 = 8;
/// Nothing gets an answer, not even a no.
const SILENT: u8 = 9;
/// The next two commits land and get no answer. From then on, nothing works.
const TWO_LAND: u8 = 10;
/// Nobody listens at the bucket's address.
const REFUSED: u8 = 11;
/// The key isn't valid any more.
const FORBIDDEN: u8 = 12;
/// The next commit gets a no, and after that everything works.
const ONE_NO: u8 = 13;
/// The same as `UPLOADS_FAIL`, but each no takes two seconds.
const UPLOADS_FAIL_SLOWLY: u8 = 14;
/// The same as `UPLOADS_FAIL`, but the no is a page that is larger than a pipe.
const A_LONG_NO: u8 = 15;
/// Whatever is written lands, and gets no answer. Nobody can look for it either.
const LANDS_UNSEEN: u8 = 16;
/// The next commit gets in. The one after that waits on its way.
const ONE_GETS_IN: u8 = 17;

struct Folder {
    path: PathBuf,
    state: AtomicU8,
    /// A commit is on its way.
    uploading: AtomicBool,
    landed: AtomicU8,
}

fn no_answer(key: &str) -> S3Error {
    S3Error::Status { status: 503, key: key.into(), body: "no answer".into() }
}

/// As the real client says it.
fn refused() -> S3Error {
    let config = S3Config {
        endpoint: "http://127.0.0.1:1".into(),
        bucket: "bucket".into(),
        region: "us-east-1".into(),
        access_key: "key".into(),
        secret_key: "secret".into(),
        session_token: None,
        force_path_style: true,
        connect_timeout_ms: 2_000,
        request_timeout_ms: 2_000,
        max_retries: 0,
    };
    BlockingS3Client::new(config).unwrap().get_object("app/manifest.json").unwrap_err()
}

fn etag(body: &[u8]) -> String {
    let mut hash = DefaultHasher::new();
    body.hash(&mut hash);
    format!("\"{:x}\"", hash.finish())
}

impl Folder {
    fn new(path: &Path) -> Arc<Self> {
        Arc::new(Folder { path: path.into(), state: AtomicU8::new(WORKS), uploading: AtomicBool::new(false), landed: AtomicU8::new(0) })
    }
    fn file(&self, key: &str) -> PathBuf {
        self.path.join(key.replace('/', "%"))
    }
    /// As long as a client would wait.
    fn passes(&self, key: &str) -> Result<(), S3Error> {
        let limit = Duration::from_secs(30);
        match self.state.load(SeqCst) {
            REFUSED => return Err(refused()),
            FORBIDDEN => return Err(S3Error::Status { status: 403, key: key.into(), body: "AccessDenied".into() }),
            _ => {}
        }
        let began = Instant::now();
        while self.state.load(SeqCst) == SILENT {
            if began.elapsed() >= limit {
                return Err(no_answer(key));
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        // What was sent into the silence never arrives, but the client goes on waiting.
        if began.elapsed() >= Duration::from_millis(5) {
            std::thread::sleep(limit.saturating_sub(began.elapsed()));
            return Err(no_answer(key));
        }
        Ok(())
    }
    fn has_commits(&self, db: &str) -> usize {
        self.list_prefix(&format!("{db}/ltx/")).unwrap().len()
    }
    fn put(&self, key: &str, body: &[u8], allowed: impl Fn(Option<String>) -> bool) -> Result<String, S3Error> {
        self.passes(key)?;
        self.uploading.fetch_or(key.contains("/ltx/"), SeqCst);
        while self.state.load(SeqCst) == UPLOADS_WAIT && key.contains("/ltx/") {
            std::thread::sleep(Duration::from_millis(2));
        }
        if self.state.load(SeqCst) == UPLOADS_FAIL_SLOWLY && key.contains("/ltx/") {
            std::thread::sleep(Duration::from_secs(2));
            return Err(no_answer(key));
        }
        let state = self.state.load(SeqCst);
        if state == A_LONG_NO && key.contains("/ltx/") {
            return Err(S3Error::Status { status: 503, key: key.into(), body: "<p>a page from a proxy</p>\n".repeat(10_000) });
        }
        let no_lists = state == NO_OLD_LISTS || state == NO_OLD_LISTS_LATER;
        if state == DOWN || state == UPLOADS_FAIL && key.contains("/ltx/") || no_lists && key.contains("/base-") {
            let page = if no_lists { "<p>a page from a proxy</p>\n".repeat(400) } else { "no answer".into() };
            return Err(S3Error::Status { status: 503, key: key.into(), body: page });
        }
        if !allowed(std::fs::read(self.file(key)).ok().map(|there| etag(&there))) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        std::fs::write(self.file(key), body).unwrap();
        if state == ONE_GETS_IN && key.contains("/ltx/") {
            self.uploading.store(false, SeqCst);
            self.state.store(UPLOADS_WAIT, SeqCst);
            return Ok(etag(body));
        }
        if state == ONE_NO && key.contains("/ltx/") {
            self.state.store(WORKS, SeqCst);
            return Err(no_answer(key));
        }
        if state == TWO_LAND && key.contains("/ltx/") {
            if self.landed.fetch_add(1, SeqCst) == 1 {
                self.state.store(DOWN, SeqCst);
            }
            return Err(no_answer(key));
        }
        if state == NO_ANSWER || state == LANDS_UNSEEN { Err(no_answer(key)) } else { Ok(etag(body)) }
    }
}

impl BlockingObjectStore for Folder {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        self.passes(key)?;
        if [DOWN, LANDS_UNSEEN].contains(&self.state.load(SeqCst)) {
            return Err(no_answer(key));
        }
        let body = std::fs::read(self.file(key)).map_err(|_| S3Error::NotFound(key.into()))?;
        Ok(ObjectData { etag: etag(&body), body: Bytes::from(body) })
    }
    fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
        let body = self.get_object(key)?.body;
        let end = (end_inclusive as usize + 1).min(body.len());
        Ok(body.slice((start as usize).min(end)..end))
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.put(key, &body, |_| true)
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.put(key, &body, |there| there.is_none())
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        self.put(key, &body, |there| there.as_deref() == Some(etag))
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        let state = self.state.load(SeqCst);
        if state == COMMITS_STAY && key.contains("/ltx/") || state == SNAPSHOTS_STAY && key.contains("/snapshots/") {
            return Err(S3Error::Status { status: 403, key: key.into(), body: "legal hold".into() });
        }
        let _ = std::fs::remove_file(self.file(key));
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        self.passes(prefix)?;
        if self.state.load(SeqCst) == DOWN {
            return Err(no_answer(prefix));
        }
        let mut found: Vec<_> = std::fs::read_dir(&self.path)
            .unwrap()
            .map(|file| file.unwrap().file_name().into_string().unwrap().replace('%', "/"))
            .filter(|key| key.starts_with(prefix))
            .map(|key| (std::fs::read(self.file(&key)).unwrap(), key))
            .map(|(body, key)| ListedObject { key, size: body.len() as u64, etag: etag(&body) })
            .collect();
        found.sort_by(|a, b| a.key.cmp(&b.key));
        Ok(found)
    }
    fn metrics_snapshot(&self) -> S3MetricsSnapshot {
        litebucket_cas::S3Metrics::default().snapshot()
    }
    fn reset_metrics(&self) {}
    fn bucket_scope(&self) -> Option<String> {
        Some(format!("{}|shop", self.path.display()))
    }
}

fn open(bucket: &Arc<Folder>, db: &str, flush_interval_ms: u64) -> S3SqliteDb {
    open_with(bucket, db, flush_interval_ms, true)
}

fn open_with(bucket: &Arc<Folder>, db: &str, flush_interval_ms: u64, write_lease: bool) -> S3SqliteDb {
    let mut opts = S3VfsOptions::new(db);
    opts.sync_mode = SyncMode::Batched;
    opts.write_lease = write_lease;
    opts.flush_interval_ms = flush_interval_ms;
    let db = S3SqliteDb::open_with_store(Arc::clone(bucket) as _, opts).unwrap();
    db.conn().execute_batch("CREATE TABLE IF NOT EXISTS t(id INTEGER PRIMARY KEY)").unwrap();
    db.flush().unwrap();
    db
}

fn fill_stderr() {
    unsafe {
        libc::fcntl(2, libc::F_SETFL, libc::O_NONBLOCK);
        while libc::write(2, b"log\n".as_ptr().cast(), 4) > 0 {}
        libc::fcntl(2, libc::F_SETFL, 0);
    }
}

fn tell(what: &str) {
    println!("\n{what}");
    std::io::stdout().flush().unwrap();
}

/// The exit code that the app wants.
const ITS_OWN_CODE: i32 = 3;

/// The process that the tests look at. Does nothing when run by `cargo test`.
#[test]
fn child() {
    let Ok(what) = std::env::var("STDERR_LINES") else { return };
    unsafe { libc::signal(libc::SIGPIPE, libc::SIG_DFL) };
    if std::env::var("STDERR_LINES_FULL").is_ok() {
        fill_stderr();
    }
    let bucket = Folder::new(Path::new(&std::env::var("STDERR_LINES_BUCKET").unwrap()));
    match what.as_str() {
        "loses commits while it runs" => loses_commits_while_it_runs(&bucket),
        "a commit is still running" => ends_during_a_commit(&bucket),
        "a commit gets no answer" => a_commit_gives_up(&bucket),
        "beside a flush, a commit gets no answer" => a_commit_gives_up_beside_a_flush(&bucket, UPLOADS_FAIL),
        "beside a flush, a commit lands without an answer" => a_commit_gives_up_beside_a_flush(&bucket, LANDS_UNSEEN),
        "it ends beside a refused commit" => ends_beside_a_refused_commit(&bucket),
        "the app holds stdout, and logs to it" => ends_with_a_logger(&bucket, &["app", "more"]),
        "the app holds stdout, and logs to it, with one database" => ends_with_a_logger(&bucket, &["app"]),
        "closed, and nobody uploads" => closes_without_an_uploader(&bucket),
        "one of two is closed, and nobody uploads" => closes_one_of_two(&bucket),
        "a no for a while" => ends_while_the_bucket_is_away(&bucket, UPLOADS_FAIL, true),
        "a no for a while, without the lease" => ends_while_the_bucket_is_away(&bucket, UPLOADS_FAIL, false),
        "slow for a while, and the app holds stderr" => {
            std::mem::forget(std::io::stderr().lock());
            ends_while_the_bucket_is_away(&bucket, UPLOADS_WAIT, true);
        }
        "a long no for a while" => ends_while_the_bucket_is_away(&bucket, A_LONG_NO, true),
        "a no for good, for many databases" => ends_with_many_databases(&bucket, UPLOADS_FAIL_SLOWLY),
        "slow for a while, for many databases, and stderr gets full" => {
            let back = Arc::clone(&bucket);
            std::thread::spawn(move || {
                while !back.uploading.load(SeqCst) || back.state.load(SeqCst) != UPLOADS_WAIT {
                    std::thread::sleep(Duration::from_millis(2));
                }
                std::thread::sleep(Duration::from_millis(6_500)); // the lines come after five
                fill_stderr();
                back.state.store(WORKS, SeqCst);
            });
            ends_with_many_databases(&bucket, UPLOADS_WAIT);
        }
        "a single no" => ends_twice(&bucket, ONE_NO),
        "a connection is closed in a silence" => closes_in_a_silence(&bucket, true),
        "a database is dropped in a silence" => closes_in_a_silence(&bucket, false),
        "one is stuck in a read" => ends_while_one_is_stuck(&bucket),
        "a no for good" => ends_twice(&bucket, UPLOADS_FAIL),
        "silent for a while" => ends_while_the_bucket_is_away(&bucket, SILENT, true),
        "commits go on meanwhile" => commits_go_on_during_a_flush(&bucket),
        "nobody is there" => ends_while_the_bucket_is_away(&bucket, REFUSED, true),
        "forbidden" => ends_while_the_bucket_is_away(&bucket, FORBIDDEN, true),
        "loses commits that have waited" => loses_commits_that_have_waited(&bucket),
        "commits stay" => compacts(&bucket, COMMITS_STAY, Duration::MAX),
        "commits stay for a moment" => compacts(&bucket, COMMITS_STAY, Duration::from_secs(3)),
        "no old lists" => compacts(&bucket, NO_OLD_LISTS, Duration::MAX),
        "no old lists, in the background" => compacts(&bucket, NO_OLD_LISTS_LATER, Duration::MAX),
        "snapshots stay" => compacts(&bucket, SNAPSHOTS_STAY, Duration::MAX),
        "asks for a WAL" => asks_for_a_wal(&bucket),
        "goes on in an outage" => goes_on_in_an_outage(&bucket),
        "loses what it has warned about" => loses_what_it_has_warned_about(&bucket),
        "beside a refused one" => beside_a_refused_one(false),
        "beside a silent one" => beside_a_refused_one(true),
        "closes many in a silence" => closes_many_in_a_silence(),
        "ends in a silence" => ends_in_a_silence(),
        _ => ends_with_commits_that_wait(&bucket, &what),
    }
}

/// During the outage, another process has written.
fn loses_what_it_has_warned_about(bucket: &Arc<Folder>) {
    let mut opts = S3VfsOptions::new("app");
    opts.sync_mode = SyncMode::Strict;
    let db = open(bucket, "app", 0);
    db.conn().execute_batch("PRAGMA busy_timeout = 0; INSERT INTO t VALUES(1)").unwrap();
    db.release_write_lease();
    let other = S3SqliteDb::open_with_store(Folder::new(&bucket.path) as _, opts).unwrap();
    bucket.state.store(DOWN, SeqCst);
    db.conn().execute_batch("BEGIN IMMEDIATE").unwrap_err();
    std::thread::sleep(Duration::from_secs(7));
    other.conn().execute_batch("INSERT INTO t VALUES(2)").unwrap();
    bucket.state.store(WORKS, SeqCst);
    db.flush().unwrap_err();
    db.conn().execute_batch("PRAGMA busy_timeout = 10000; INSERT INTO t VALUES(3)").unwrap();
    db.flush().unwrap();
    tell("ends");
    std::process::exit(ITS_OWN_CODE);
}

/// `hot` gets no good answer. Two threads write to `fine` all the time, and its uploads get through.
fn beside_a_refused_one(silent: bool) {
    let server = silent_server::Server::start();
    let (hot, fine) = (server.open("hot"), server.open("fine"));
    *server.only.lock().unwrap() = "hot".into();
    server.silent.store(silent, SeqCst);
    server.fails.store(if silent { 0 } else { 503 }, SeqCst);
    let until = Instant::now() + Duration::from_secs(16);
    std::thread::scope(|threads| {
        for writer in 0..2 {
            let c = fine.open_pooled_conn().unwrap();
            threads.spawn(move || {
                c.execute_batch("PRAGMA busy_timeout = 5000").unwrap();
                for id in 0.. {
                    if Instant::now() > until { break }
                    c.execute_batch(&format!("INSERT INTO t VALUES ({})", 10 + id * 2 + writer)).unwrap();
                    std::thread::sleep(Duration::from_millis(3));
                }
            });
        }
        let c = hot.open_pooled_conn().unwrap();
        threads.spawn(move || {
            while Instant::now() < until {
                let _ = c.execute_batch("INSERT INTO t(id) VALUES (NULL)");
                std::thread::sleep(Duration::from_millis(300));
            }
        });
    });
    server.silent.store(false, SeqCst);
    server.fails.store(0, SeqCst);
    std::thread::sleep(Duration::from_secs(1));
    drop((hot, fine));
    tell("ends");
    std::process::exit(ITS_OWN_CODE);
}

/// The bucket has been silent for a while, and the process knows it, so nobody waits any more. Then the process ends. From now on, what isn't saved
/// is lost, so no upload and no close gives up. The drain gives the lease back, and an open transaction has to ask for it again: that waits for as
/// long as its `busy_timeout` says.
fn ends_in_a_silence() {
    let server = silent_server::Server::start();
    let open = |name| {
        let db = server.open_ttl(name, 60_000);
        let c = db.open_pooled_conn().unwrap();
        c.execute_batch("PRAGMA busy_timeout = 0").unwrap();
        (db, c)
    };
    let [asks, waits, closes, commits] = ["asks/db", "waits/db", "closes/db", "commits/db"].map(open);
    commits.1.execute_batch("PRAGMA busy_timeout = 20000; BEGIN IMMEDIATE; INSERT INTO t VALUES (2)").unwrap();
    server.holds.store(true, SeqCst);
    [&waits, &closes].iter().for_each(|(_, c)| c.execute_batch("INSERT INTO t VALUES (2)").unwrap());
    let first = Instant::now();
    for id in 2.. {
        let began = Instant::now();
        let said = asks.1.execute_batch(&format!("INSERT INTO t VALUES ({id})"));
        if said.is_err_and(|no| no.to_string() == "disk I/O error") && began.elapsed() < Duration::from_secs(1) {
            break;
        }
        assert!(first.elapsed() < Duration::from_secs(40), "nobody gives up while the process runs");
        std::thread::sleep(Duration::from_millis(100));
    }
    let drain = std::thread::spawn(begin_shutdown_drain);
    while !litebucket_vfs::is_draining() {
        std::thread::sleep(Duration::from_millis(1));
    }
    let commits = std::thread::spawn(move || (commits.1.execute_batch("COMMIT"), commits));
    let (_closes, connection) = closes;
    let closes = std::thread::spawn(move || drop(connection));
    std::thread::sleep(Duration::from_secs(4));
    let gave_up = [("drain", drain.is_finished()), ("COMMIT", commits.is_finished()), ("close", closes.is_finished())];
    tell(&format!("gave up: {:?}", gave_up.iter().filter(|(_, is)| *is).map(|(who, _)| who).collect::<Vec<_>>()));
    server.holds.store(false, SeqCst);
    let (said, _commits) = commits.join().unwrap();
    tell(&format!("COMMIT: {said:?}"));
    closes.join().unwrap();
    drain.join().unwrap();
    let rows = ["waits/db", "closes/db", "commits/db"].map(|name| {
        let db = server.beside().open_strict(name, false);
        db.conn().query_row("SELECT count(*) FROM t", [], |r| r.get::<_, i64>(0)).unwrap()
    });
    tell(&format!("rows {rows:?}"));
    tell("ends");
    std::process::exit(ITS_OWN_CODE);
}

/// Each of them has a commit that said OK and waits: no more than there are threads that upload. The bucket is silent for a while, and the end is in good order.
fn closes_many_in_a_silence() {
    let (server, dbs) = silent_server::uploads_in_a_silence(&["a/db", "b/db", "c/db"], silent_server::TTL);
    let (dbs, connections): (Vec<_>, Vec<_>) = dbs.into_iter().unzip();
    let began = Instant::now();
    drop(connections);
    tell(&format!("closed in {} s", began.elapsed().as_secs()));
    std::thread::sleep(Duration::from_secs(10));
    server.silent.store(false, SeqCst);
    for db in &dbs {
        db.flush().unwrap();
    }
    tell("ends");
    std::process::exit(ITS_OWN_CODE);
}

/// Twice for each database, on two connections. Only with exclusive locking, SQLite would really use one.
fn asks_for_a_wal(bucket: &Arc<Folder>) {
    for (name, locking) in [("app", "EXCLUSIVE"), ("more", "EXCLUSIVE"), ("quiet", "NORMAL")] {
        let db = open(bucket, name, 0);
        let conns = [(); 2].map(|_| db.open_pooled_conn().unwrap());
        for (id, conn) in conns.into_iter().enumerate() {
            conn.execute_batch(&format!("PRAGMA locking_mode = {locking}; PRAGMA journal_mode = WAL; INSERT INTO t VALUES({id})")).unwrap();
        }
        db.flush().unwrap();
    }
    tell("ends");
    std::process::exit(ITS_OWN_CODE);
}

fn ends_with_commits_that_wait(bucket: &Arc<Folder>, what: &str) {
    let set = |state| bucket.state.store(state, SeqCst);
    let dbs = ["app", "more"].map(|db| open(bucket, db, if what == "saved in the background" { 10 } else { 0 }));
    let before = bucket.has_commits("app");
    set(match what {
        "landed without an answer, and never found" => TWO_LAND,
        "landed without an answer, found later" => NO_ANSWER,
        _ => UPLOADS_FAIL,
    });
    let write = match what {
        "nothing waits" => 0,
        "only one waits" => 1,
        _ => 2,
    };
    dbs.iter().take(write).for_each(|db| db.conn().execute_batch("INSERT INTO t VALUES(1)").unwrap());
    // One that says that it ends goes on trying, for 25 s here.
    if what.contains("saved") || what.contains("found later") {
        dbs.iter().for_each(|db| drop(db.flush().unwrap_err()));
    } else {
        begin_shutdown_drain();
    }
    match what {
        "saved at the end" | "landed without an answer, found later" => set(WORKS),
        "saved in the background" => {
            set(WORKS);
            while bucket.has_commits("app") == before || dbs.iter().any(|db| db.stats().staged_pages > 0) {
                std::thread::sleep(Duration::from_millis(5));
            }
            std::thread::sleep(Duration::from_millis(200));
        }
        _ => {}
    }
    tell("ends");
    std::process::exit(ITS_OWN_CODE);
}

/// The uploads fail, and that would be worth a line in the app's log.
fn ends_with_a_logger(bucket: &Arc<Folder>, names: &[&str]) {
    let dbs: Vec<_> = names.iter().map(|db| open(bucket, db, 0)).collect();
    bucket.state.store(UPLOADS_FAIL, SeqCst);
    dbs.iter().for_each(|db| db.conn().execute_batch("INSERT INTO t VALUES(1)").unwrap());
    begin_shutdown_drain();
    tracing_subscriber::fmt().with_writer(std::io::stdout).init();
    std::mem::forget(std::io::stdout().lock());
    tell("ends");
    std::process::exit(ITS_OWN_CODE);
}

/// Without a background uploader, closing is the last try.
fn closes_without_an_uploader(bucket: &Arc<Folder>) {
    let dbs = ["app", "more"].map(|db| open(bucket, db, 0));
    bucket.state.store(UPLOADS_FAIL, SeqCst);
    dbs[0].conn().execute_batch("INSERT INTO t VALUES(1)").unwrap();
    drop(dbs);
    bucket.state.store(WORKS, SeqCst);
    tell("ends");
    std::process::exit(ITS_OWN_CODE);
}

/// Its commit doesn't get through while the first connection is closed. The second one saves it.
fn closes_one_of_two(bucket: &Arc<Folder>) {
    let [db, _more] = ["app", "more"].map(|db| open(bucket, db, 0));
    let other = db.open_pooled_conn().unwrap();
    bucket.state.store(UPLOADS_FAIL, SeqCst);
    db.conn().execute_batch("INSERT INTO t VALUES(1)").unwrap();
    drop(db);
    bucket.state.store(WORKS, SeqCst);
    other.execute_batch("PRAGMA litebucket_flush").unwrap();
    tell("ends");
    std::process::exit(ITS_OWN_CODE);
}

const AWAY: Duration = Duration::from_secs(7);

fn ends_while_the_bucket_is_away(bucket: &Arc<Folder>, state: u8, write_lease: bool) {
    // Without the lease and without an uploader, nobody would do anything at the end.
    let dbs = ["app", "more"].map(|db| open_with(bucket, db, if write_lease { 0 } else { 100 }, write_lease));
    bucket.state.store(state, SeqCst);
    dbs.iter().for_each(|db| db.conn().execute_batch("INSERT INTO t VALUES(1)").unwrap());
    dbs[1].conn().execute_batch("INSERT INTO t VALUES(2)").unwrap();
    let back = Arc::clone(bucket);
    std::thread::spawn(move || {
        std::thread::sleep(AWAY);
        back.state.store(WORKS, SeqCst);
    });
    tell("ends");
    std::process::exit(ITS_OWN_CODE);
}

/// `connection`: as in Python, which closes its connections before the end. Otherwise as in Rust.
fn closes_in_a_silence(bucket: &Arc<Folder>, connection: bool) {
    let db = open(bucket, "app", 0);
    let one = db.open_pooled_conn().unwrap();
    bucket.state.store(SILENT, SeqCst);
    one.execute_batch("INSERT INTO t VALUES(1)").unwrap();
    tell("ends");
    if connection {
        drop(one);
    } else {
        std::mem::forget(one);
        drop(db);
    }
    std::process::exit(ITS_OWN_CODE);
}

/// A query of the first database hangs, and holds its lock for as long as that takes.
fn ends_while_one_is_stuck(bucket: &Arc<Folder>) {
    drop(open(bucket, "app", 0));
    let mut opts = S3VfsOptions::new("app");
    (opts.sync_mode, opts.auto_refresh_on_lock) = (SyncMode::Strict, true);
    let stuck = S3SqliteDb::open_with_store(Arc::clone(bucket) as _, opts).unwrap();
    let more = open(bucket, "more", 0);
    bucket.state.store(SILENT, SeqCst);
    more.conn().execute_batch("INSERT INTO t VALUES(1)").unwrap();
    std::thread::spawn(move || stuck.conn().query_row("SELECT count(*) FROM t", [], |r| r.get::<_, i64>(0)));
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(litebucket_vfs::all_open_dbs_stats_within(Duration::ZERO).busy, ["app"], "it isn't stuck, so this shows nothing");
    tell("ends");
    std::process::exit(ITS_OWN_CODE);
}

/// As with Puma: its plugin begins, and `at_exit` does it once more.
fn ends_twice(bucket: &Arc<Folder>, state: u8) {
    let db = open(bucket, "app", 0);
    bucket.state.store(state, SeqCst);
    db.conn().execute_batch("INSERT INTO t VALUES(1)").unwrap();
    tell("ends");
    begin_shutdown_drain();
    begin_shutdown_drain();
    std::process::exit(ITS_OWN_CODE);
}

/// It uploads 16 at a time, so with two seconds for each no, one round of tries takes 12 s here.
fn ends_with_many_databases(bucket: &Arc<Folder>, state: u8) {
    let dbs: Vec<_> = (0..96).map(|i| open(bucket, &format!("app{i}"), 0)).collect();
    bucket.uploading.store(false, SeqCst);
    bucket.state.store(state, SeqCst);
    dbs.iter().for_each(|db| db.conn().execute_batch("INSERT INTO t VALUES(1)").unwrap());
    tell("ends");
    begin_shutdown_drain();
    unsafe { libc::_exit(ITS_OWN_CODE) }
}

/// The process doesn't end. Something in it has only asked for an upload. Without the lease, a `COMMIT` says OK for as long as the
/// bucket is away.
fn commits_go_on_during_a_flush(bucket: &Arc<Folder>) {
    let db = open_with(bucket, "app", 0, false);
    bucket.state.store(SILENT, SeqCst);
    db.conn().execute_batch("INSERT INTO t VALUES(1)").unwrap();
    let flush = std::thread::spawn(litebucket_vfs::flush_all_open_dbs);
    let back = Arc::clone(bucket);
    std::thread::spawn(move || {
        std::thread::sleep(AWAY * 2);
        back.state.store(WORKS, SeqCst);
    });
    std::thread::sleep(AWAY);
    let began = Instant::now();
    db.conn().execute_batch("INSERT INTO t VALUES(2); INSERT INTO t VALUES(3)").unwrap();
    tell(&format!("said OK after {} s", began.elapsed().as_secs()));
    flush.join().unwrap();
    db.flush().unwrap(); // without the lease, and without a background uploader, nobody else does it
    tell("ends");
    std::process::exit(ITS_OWN_CODE);
}

/// An upload takes 6 s, and a second commit waits behind it. Then another writer takes the number. Both are lost, and the process goes on.
fn loses_commits_that_have_waited(bucket: &Arc<Folder>) {
    let db = open_with(bucket, "app", 0, false);
    bucket.state.store(UPLOADS_WAIT, SeqCst);
    db.conn().execute_batch("INSERT INTO t VALUES(1)").unwrap();
    std::thread::scope(|s| {
        let flush = s.spawn(litebucket_vfs::flush_all_open_dbs);
        std::thread::sleep(Duration::from_millis(6_200));
        db.conn().execute_batch("INSERT INTO t VALUES(2)").unwrap();
        let mut opts = S3VfsOptions::new("app");
        opts.sync_mode = SyncMode::Strict;
        let other = S3SqliteDb::open_with_store(Folder::new(&bucket.path), opts).unwrap();
        other.conn().execute_batch("INSERT INTO t VALUES(3)").unwrap();
        bucket.state.store(WORKS, SeqCst);
        flush.join().unwrap();
    });
    db.flush().unwrap_err();
    db.conn().busy_timeout(Duration::from_secs(5)).unwrap();
    db.conn().execute_batch("INSERT INTO t VALUES(4)").unwrap();
    db.flush().unwrap();
    tell("ends");
    std::process::exit(ITS_OWN_CODE);
}

/// Two commits of `app` wait, and none of `more`. The bucket is away for a moment, and then for longer. Somebody wants to write each time.
fn goes_on_in_an_outage(bucket: &Arc<Folder>) {
    let [app, _more] = ["app", "more"].map(|db| open(bucket, db, 0));
    let is_locked = || app.conn().execute_batch("BEGIN IMMEDIATE").is_err();
    app.conn().execute_batch("PRAGMA busy_timeout = 0").unwrap(); // it's 15 s otherwise
    (1..3).for_each(|id| app.conn().execute_batch(&format!("INSERT INTO t VALUES({id})")).unwrap());
    app.release_write_lease();
    for seconds in [2, 12] {
        bucket.state.store(DOWN, SeqCst);
        assert!(is_locked());
        std::thread::sleep(Duration::from_secs(seconds));
        assert!(is_locked());
        if seconds > 10 {
            tell(&litebucket_vfs::last_vfs_error().unwrap());
        }
        bucket.state.store(WORKS, SeqCst);
        std::thread::sleep(Duration::from_secs(1));
    }
    app.flush().unwrap();
    tell("ends");
    std::process::exit(ITS_OWN_CODE);
}

/// Another writer takes the place of a commit that waits. The process notices, and goes on.
fn loses_commits_while_it_runs(bucket: &Arc<Folder>) {
    let open = |sync_mode| {
        let mut opts = S3VfsOptions::new("app");
        opts.sync_mode = sync_mode;
        opts.flush_interval_ms = 0;
        opts.auto_refresh_on_lock = true;
        S3SqliteDb::open_with_store(Arc::clone(bucket) as _, opts).unwrap()
    };
    let other = open(SyncMode::Strict);
    other.conn().execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY)").unwrap();
    let db = open(SyncMode::Batched);
    db.conn().busy_timeout(Duration::from_secs(5)).unwrap();
    db.conn().execute_batch("INSERT INTO t VALUES(1)").unwrap();
    other.conn().execute_batch("INSERT INTO t VALUES(2)").unwrap();
    db.flush().unwrap_err();
    tell("goes on");
    db.conn().execute_batch("INSERT INTO t VALUES(3)").unwrap();
    db.flush().unwrap();
    tell("ends");
    std::process::exit(ITS_OWN_CODE);
}

/// A `COMMIT` that uploads itself fails, and the app says nothing about it. Then it goes on.
fn a_commit_gives_up(bucket: &Arc<Folder>) {
    let db = open(bucket, "app", 0);
    begin_shutdown_drain(); // from now on every COMMIT uploads itself
    bucket.state.store(UPLOADS_FAIL, SeqCst);
    let failed = db.conn().execute_batch("INSERT INTO t VALUES(1)").is_err();
    bucket.state.store(WORKS, SeqCst);
    tell(if failed { "failed" } else { "said OK" });
    db.conn().busy_timeout(Duration::from_secs(5)).unwrap();
    db.conn().execute_batch("INSERT INTO t VALUES(2)").unwrap();
    tell("ends");
    std::process::exit(ITS_OWN_CODE);
}

/// The same while somebody reads: before it says no, it waits for them. Meanwhile, the app flushes twice.
fn a_commit_gives_up_beside_a_flush(bucket: &Arc<Folder>, upload: u8) {
    let db = open(bucket, "app", 0);
    let reads = db.open_pooled_conn().unwrap();
    begin_shutdown_drain();
    bucket.uploading.store(false, SeqCst);
    bucket.state.store(UPLOADS_WAIT, SeqCst);
    let commit = std::thread::spawn(move || (db.conn().execute_batch("INSERT INTO t VALUES(1)").is_err(), db));
    while !bucket.uploading.load(SeqCst) {
        std::thread::sleep(Duration::from_millis(2));
    }
    reads.execute_batch("BEGIN; SELECT * FROM t").unwrap();
    bucket.state.store(upload, SeqCst);
    let _ = flush_prefix("app"); // it waits until the `COMMIT` has no answer
    bucket.state.store(WORKS, SeqCst);
    let _ = flush_prefix("app");
    assert!(!commit.is_finished(), "it didn't wait for the query, so this tests nothing");
    reads.execute_batch("COMMIT").unwrap();
    let (failed, db) = commit.join().unwrap();
    tell(if failed { "failed" } else { "said OK" });
    db.conn().busy_timeout(Duration::from_secs(5)).unwrap();
    db.conn().execute_batch("INSERT INTO t VALUES(2)").unwrap();
    tell("ends");
    std::process::exit(ITS_OWN_CODE);
}

/// The process is about to end, and the bucket says no. One commit has said OK. A second one uploads itself, gets a no as well, and waits for a query
/// before it says so.
fn ends_beside_a_refused_commit(bucket: &Arc<Folder>) {
    let db = open(bucket, "app", 0);
    let reads = db.open_pooled_conn().unwrap();
    db.conn().execute_batch("INSERT INTO t VALUES(1)").unwrap();
    bucket.state.store(UPLOADS_FAIL, SeqCst);
    let drain = std::thread::spawn(begin_shutdown_drain);
    std::thread::sleep(Duration::from_millis(300));
    let commit = std::thread::spawn(move || (db.conn().execute_batch("INSERT INTO t VALUES(2)").is_err(), db));
    std::thread::sleep(Duration::from_secs(2));
    assert_eq!((drain.is_finished(), commit.is_finished()), (false, false), "nobody goes on trying");
    bucket.uploading.store(false, SeqCst);
    bucket.state.store(ONE_GETS_IN, SeqCst);
    while bucket.state.load(SeqCst) != UPLOADS_WAIT || !bucket.uploading.load(SeqCst) {
        std::thread::sleep(Duration::from_millis(2));
    }
    reads.execute_batch("BEGIN; SELECT * FROM t").unwrap();
    bucket.state.store(UPLOADS_FAIL, SeqCst);
    let began = Instant::now();
    drain.join().unwrap();
    tell(&format!("drained after {} s", began.elapsed().as_secs()));
    std::thread::sleep(Duration::from_millis(300));
    assert!(!commit.is_finished(), "it didn't wait for the query, so this tests nothing");
    tell("ends");
    std::process::exit(ITS_OWN_CODE);
}

/// Compacts after each commit, for 21 seconds. The first and the last few work, the others fail while the `trouble` lasts. That's a time,
/// not a number of compactions: on a crowded machine, 20 of them can take longer than the five seconds after which the line is right. In the
/// background, each that fails takes more than three seconds.
fn compacts(bucket: &Arc<Folder>, state: u8, trouble: Duration) {
    let mut opts = S3VfsOptions::new("app");
    (opts.compact_every_txids, opts.retain_txids, opts.async_compact) = (1, 1, state >= NO_OLD_LISTS_LATER);
    let db = S3SqliteDb::open_with_store(Arc::clone(bucket) as _, opts).unwrap();
    db.conn().execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY)").unwrap();
    let mut since = None;
    for i in 0..140 {
        let fails = (5..135).contains(&i) && since.get_or_insert_with(Instant::now).elapsed() < trouble;
        bucket.state.store(if fails { state } else { WORKS }, SeqCst);
        db.conn().execute_batch("INSERT INTO t VALUES(NULL)").unwrap();
        std::thread::sleep(Duration::from_millis(150));
    }
    tell("ends");
    std::process::exit(ITS_OWN_CODE);
}

/// Its upload has failed, and it waits for a query to end before it can say so. It has not said OK, and never does.
fn ends_during_a_commit(bucket: &Arc<Folder>) {
    let db = open(bucket, "app", 0);
    let (writer, reader) = (db.open_pooled_conn().unwrap(), db.open_pooled_conn().unwrap());
    begin_shutdown_drain(); // from now on every COMMIT uploads itself
    bucket.uploading.store(false, SeqCst);
    bucket.state.store(UPLOADS_WAIT, SeqCst);
    std::thread::spawn(move || {
        let _ = writer.execute_batch("INSERT INTO t VALUES(1)");
        tell("the COMMIT has returned");
    });
    while !bucket.uploading.load(SeqCst) {
        std::thread::sleep(Duration::from_millis(2));
    }
    let mut query = reader.prepare("SELECT 1 FROM sqlite_schema").unwrap();
    let mut rows = query.query([]).unwrap();
    rows.next().unwrap().unwrap();
    bucket.state.store(UPLOADS_FAIL, SeqCst);
    std::thread::sleep(Duration::from_millis(200));
    tell("ends");
    std::process::exit(ITS_OWN_CODE);
}

/// Gone with the test.
struct TempDir(PathBuf);

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// What the process's stderr is.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Pipe {
    IsRead,
    /// Full from the start, and nobody reads it until the test does.
    Full,
    HasNoReader,
}

struct Process {
    child: Child,
    gone: Arc<AtomicBool>,
    bucket: TempDir,
    started: Instant,
}

impl Process {
    fn start(what: &str, stderr: Pipe) -> Self {
        let bucket = TempDir(std::env::temp_dir().join(format!("litebucket-stderr-{}", uuid::Uuid::new_v4())));
        std::fs::create_dir(&bucket.0).unwrap();
        let mut command = Command::new(std::env::current_exe().unwrap());
        command.args(["--exact", "child", "--nocapture", "--test-threads=1"]);
        command.env("STDERR_LINES", what).env("STDERR_LINES_BUCKET", &bucket.0);
        if stderr == Pipe::Full {
            command.env("STDERR_LINES_FULL", "1");
        }
        let mut child = command.stdout(Stdio::piped()).stderr(Stdio::piped()).spawn().unwrap();
        if stderr == Pipe::HasNoReader {
            drop(child.stderr.take());
        }
        // One that hangs must not hold the test. The longest takes ten seconds, and several times that on a crowded machine.
        let gone: Arc<AtomicBool> = Arc::default();
        std::thread::spawn({
            let (gone, pid) = (Arc::clone(&gone), child.id() as libc::pid_t);
            move || {
                std::thread::sleep(Duration::from_secs(120));
                if !gone.load(SeqCst) {
                    unsafe { libc::kill(pid, libc::SIGKILL) };
                }
            }
        });
        Process { child, gone, bucket, started: Instant::now() }
    }

    /// Everything it said on stdout until it was about to end.
    fn is_about_to_end(&mut self) -> Vec<String> {
        let stdout = BufReader::new(self.child.stdout.as_mut().unwrap());
        let mut said = Vec::new();
        for line in stdout.lines().map_while(Result::ok) {
            let ends = line == "ends";
            said.push(line);
            if ends {
                self.started = Instant::now();
                return said;
            }
        }
        panic!("it never got to its end: {:?}, {said:?}", self.child.wait());
    }

    /// It has to end with its own code. How long that took, from the moment that it was about to.
    fn ends(&mut self) -> Duration {
        let status = self.child.wait().unwrap();
        self.gone.store(true, SeqCst);
        assert_eq!(status.code(), Some(ITS_OWN_CODE), "it hung, or was killed: {status}");
        self.started.elapsed()
    }

    /// What is in the pipe, without what it was filled with.
    fn said(&mut self) -> String {
        let mut said = String::new();
        self.child.stderr.take().unwrap().read_to_string(&mut said).unwrap();
        said.trim_start_matches("log\n").to_string()
    }

    fn rows(&self, db: &str) -> Vec<i64> {
        let db = S3SqliteDb::open_with_store(Folder::new(&self.bucket.0), S3VfsOptions::new(db)).unwrap();
        let mut rows = db.conn().prepare("SELECT id FROM t ORDER BY id").unwrap();
        rows.query_map([], |r| r.get(0)).unwrap().map(Result::unwrap).collect()
    }
}

fn not_confirmed(db: &str) -> String {
    format!(
        "[litebucket] {db}: the process ends, and the upload of commits that said OK isn't confirmed: up to 1. They may be \
         lost. Look for their rows before you write them again.\n"
    )
}

/// What it says until it is gone, and how many of the two databases have their row.
fn ends(what: &str) -> (String, usize) {
    let mut process = Process::start(what, Pipe::IsRead);
    let said = process.said();
    process.ends();
    (said, process.rows("app").len() + process.rows("more").len())
}

fn both() -> [String; 2] {
    ["app", "more"].map(not_confirmed)
}

#[test]
fn commits_that_were_never_uploaded_are_reported() {
    let (said, saved) = ends("uploads fail until the end");
    assert_eq!(saved, 0, "the test's own outage");
    assert_eq!(said.lines().count(), 4, "that it goes on trying, and that it has given up, once for each database: {said}");
    assert!(both().iter().all(|line| said.contains(line)), "{said}");
}

#[test]
fn only_the_database_with_commits_that_wait_is_named() {
    let said = ends("only one waits").0;
    assert!(said.contains(&not_confirmed("app")) && !said.contains("more: "), "{said}");
}

/// The process can't know that they are saved, and says what is true: it isn't confirmed.
#[test]
fn commits_whose_upload_got_no_answer_are_reported() {
    let (said, saved) = ends("landed without an answer, and never found");
    assert_eq!(saved, 2, "both uploads have to land");
    assert!(both().iter().all(|line| said.contains(line)), "{said}");
}

#[test]
fn nothing_is_reported_if_everything_is_saved() {
    for what in ["saved at the end", "saved in the background", "landed without an answer, found later"] {
        assert_eq!(ends(what), (String::new(), 2), "{what}");
    }
    assert_eq!(ends("nothing waits"), (String::new(), 0));
}

/// A server that is stopped is killed after 10 s, by Docker for example. Until then, it goes on trying, and says what a kill would cost.
#[test]
fn a_process_that_ends_waits_for_the_bucket_and_says_so() {
    std::thread::scope(|s| {
        // Without an answer, the first try takes 30 s, also if the bucket is back before that.
        for (what, why, first_line, limit) in [
            ("a no for a while", "the bucket says no (", 2, 11),
            ("silent for a while", "an upload gets no answer, ", 6, 33),
            // `let mut err = stderr().lock(); writeln!(err, "...")?; exit(1)` is an ordinary end for a Rust program.
            ("slow for a while, and the app holds stderr", "an upload gets no answer, ", 6, 11),
        ] {
            s.spawn(move || {
                let mut process = Process::start(what, Pipe::IsRead);
                process.is_about_to_end();
                let stderr = BufReader::new(process.child.stderr.take().unwrap());
                let began = Instant::now();
                let lines: Vec<_> = stderr.lines().map(|line| (began.elapsed(), line.unwrap())).collect();
                let took = process.ends();
                assert!(took > AWAY - Duration::from_secs(1) && took < Duration::from_secs(limit), "{what}: {took:?}");
                assert_eq!((process.rows("app"), process.rows("more")), (vec![1], vec![1, 2]), "{what}: {lines:?}");
                for (db, commits) in [("app", "1 commit that said OK isn't saved yet"), ("more", "2 commits that said OK aren't saved yet")] {
                    let of: Vec<_> = lines.iter().filter(|(_, line)| line.starts_with(&format!("[litebucket] {db}: "))).collect();
                    let [(at, first), (_, last)] = of[..] else { panic!("{what}: {lines:?}") };
                    assert!(first.contains(why) && first.contains(commits) && first.contains("kills this process now loses them"), "{first}");
                    assert!(*at < Duration::from_secs(first_line), "{what}: only after {at:?}");
                    assert_eq!(*last, format!("[litebucket] {db}: its commits are saved now"));
                }
            });
        }
    });
}

/// Before anybody restarts it, and not because of something that was over soon. And whoever has read that also has to hear when it's over.
#[test]
fn a_process_says_what_an_outage_puts_at_risk_while_it_goes_on() {
    let mut process = Process::start("goes on in an outage", Pipe::IsRead);
    let stdout = process.is_about_to_end();
    let said = process.said();
    // How many seconds it says, and everything else.
    let seconds = |line: &str| {
        let (before, after) = line.split_once("for ").and_then(|(before, after)| Some((before, after.split_once(" s,")?))).unwrap_or_else(|| panic!("{said}"));
        (after.0.parse::<u64>().unwrap(), format!("{before}for # s,{}", after.1))
    };
    let lines: Vec<_> = said.lines().map(|line| line.strip_prefix("[litebucket] ").unwrap()).collect();
    assert_eq!(lines.len(), 4, "{said}");
    let (at, line) = seconds(lines[0]);
    assert!((5..9).contains(&at), "{said}");
    assert_eq!(
        line,
        "app: the bucket hasn't answered for # s, or only with errors, and 2 commits that said OK aren't saved yet. They are uploaded as \
         soon as it answers. If this process ends before that, they are lost."
    );
    let (at, line) = seconds(lines[1]);
    assert!((10..14).contains(&at), "{said}");
    let fails = "hasn't answered for # s, or only with errors. Until it does, writes fail with \"database table is locked\"";
    assert_eq!(line, format!("the bucket \"shop\" {fails}"));
    assert_eq!(lines[2..], ["the bucket \"shop\" answers again", "app: its commits are saved now"]);
    // Whoever gets the error and asks for the last one hears the same.
    let why = stdout.iter().find(|line| line.starts_with("the bucket")).unwrap_or_else(|| panic!("{stdout:?}"));
    assert_eq!(seconds(why).1, format!("the bucket {fails}"));
    process.ends();
    assert_eq!(process.rows("app"), [1, 2]);
}

/// "Its commits are saved now" would be a lie then.
#[test]
fn commits_that_were_lost_after_a_warning_are_not_called_saved() {
    let mut process = Process::start("loses what it has warned about", Pipe::IsRead);
    process.is_about_to_end();
    let said = process.said();
    process.ends();
    assert_eq!(process.rows("app"), [2, 3]);
    let lines: Vec<_> = said.lines().collect();
    assert!(lines[0].contains("1 commit that said OK isn't saved yet") && lines[1].contains("commits that had not reached the bucket yet are lost"), "{said}");
    assert!(!said.contains("are saved now"), "{said}");
}

/// Whoever closes a database hears nothing from SQLite. So stderr says what becomes of its commits, once for all of them, and then how many of
/// each database wait.
#[test]
fn a_silence_says_once_what_closed_databases_leave_behind() {
    let mut process = Process::start("closes many in a silence", Pipe::IsRead);
    let stdout = process.is_about_to_end();
    let said = process.said();
    process.ends();
    let seconds: u64 = stdout.iter().find_map(|line| line.strip_prefix("closed in ")?.strip_suffix(" s")?.parse().ok()).unwrap();
    assert!(seconds < 9, "all of them together took {seconds} s");
    let lines = |what: &str| said.lines().filter(|line| line.contains(what)).count();
    assert_eq!(lines(": closed while commits that said OK could not be uploaded. This process keeps them and goes on trying. The same goes for"), 1, "{said}");
    assert_eq!((lines("closed while"), lines("1 commit that said OK isn't saved yet"), lines("its commits are saved now")), (1, 3, 3), "{said}");
}

/// Not a word about `fine`, and none of its writes fails: the child would end with another code.
#[test]
fn a_refused_database_is_no_trouble_for_a_busy_one() {
    std::thread::scope(|threads| {
        for what in ["beside a refused one", "beside a silent one"] {
            threads.spawn(move || {
                let mut process = Process::start(what, Pipe::IsRead);
                let said = process.said();
                process.ends();
                let of = |start: &str| said.lines().filter(|line| line.starts_with(&format!("[litebucket] {start}"))).count();
                assert!(of("fine") == 0 && of("the bucket") == 0 && of("hot: the bucket hasn't answered for 1") == 1, "{what}: {said}");
            });
        }
    });
}

/// Without the lease, others may have written by then, and an upload that gets through so late would cost them their commits.
#[test]
fn without_the_write_lease_it_does_not_go_on_trying() {
    let mut process = Process::start("a no for a while, without the lease", Pipe::IsRead);
    process.is_about_to_end();
    let took = process.ends();
    assert!(took < Duration::from_secs(3), "{took:?}");
    assert_eq!((process.rows("app"), process.rows("more")), (vec![], vec![]));
    let said = process.said();
    assert!(said.lines().count() == 2 && said.contains(&not_confirmed("app")), "{said}");
}

/// The next try gets through a moment later, so there is nothing to say.
#[test]
fn a_single_no_costs_nothing_and_says_nothing() {
    let mut process = Process::start("a single no", Pipe::IsRead);
    let said = process.said();
    process.ends();
    assert_eq!((process.rows("app"), said.as_str()), (vec![1], ""));
}

/// A close has only one try. The end of the process has more, and one database that is stuck in a query doesn't keep the others from saying it.
#[test]
fn after_five_seconds_of_silence_it_says_what_waits() {
    std::thread::scope(|s| {
        for (what, db, goes_on_for) in [
            ("a connection is closed in a silence", "app", 20..25),
            ("a database is dropped in a silence", "app", 20..25),
            ("one is stuck in a read", "more", 45..50),
        ] {
            s.spawn(move || {
                let mut process = Process::start(what, Pipe::IsRead);
                process.is_about_to_end();
                let mut first = String::new();
                let began = Instant::now();
                BufReader::new(process.child.stderr.take().unwrap()).read_line(&mut first).unwrap();
                process.child.kill().unwrap();
                assert!(began.elapsed() < Duration::from_secs(9), "{what}: {:?}: {first}", began.elapsed());
                let line = format!("{db}: an upload gets no answer, and 1 commit that said OK isn't saved yet.");
                let says = first.split_once("up to ").and_then(|(_, s)| s.split(' ').next()?.parse::<u64>().ok());
                assert!(first.contains(&line) && says.is_some_and(|s| goes_on_for.contains(&s)), "{what}: {first}");
            });
        }
    });
}

/// All databases and all drains of a process together have 25 s from the first error.
#[test]
fn it_goes_on_for_25_seconds_after_an_error() {
    let mut process = Process::start("a no for good", Pipe::IsRead);
    process.is_about_to_end();
    let took = process.ends();
    let said = process.said();
    assert!(took > Duration::from_secs(22) && took < Duration::from_secs(29), "{took:?}: {said}");
    assert!(said.contains("up to 24 s") && said.contains(&not_confirmed("app")), "{said}");
}

/// Those that were refused in the first round wait for a second one. Once the 25 s are over, there is none.
#[test]
fn it_goes_on_for_25_seconds_with_many_databases_too() {
    let mut process = Process::start("a no for good, for many databases", Pipe::HasNoReader);
    process.is_about_to_end();
    let took = process.ends();
    assert!(took > Duration::from_secs(22) && took < Duration::from_secs(33), "{took:?}");
}

/// Waiting doesn't help against these.
#[test]
fn a_no_that_stays_a_no_ends_it_at_once() {
    for what in ["nobody is there", "forbidden"] {
        let mut process = Process::start(what, Pipe::IsRead);
        process.is_about_to_end();
        let took = process.ends();
        assert!(took < Duration::from_secs(3), "{what}: {took:?}");
        let said = process.said();
        assert!(said.lines().count() == 2 && said.contains(&not_confirmed("app")), "{what}: {said}");
    }
}

#[test]
fn the_line_about_lost_commits_says_how_many_and_how_old_they_are() {
    let mut process = Process::start("loses commits that have waited", Pipe::IsRead);
    let said = process.said();
    process.ends();
    assert_eq!(process.rows("app"), [3, 4], "{said}");
    let [waits, lost] = said.lines().collect::<Vec<_>>()[..] else { panic!("it says more, or less: {said}") };
    assert!(waits.contains("an upload gets no answer, and 1 commit that said OK isn't saved yet."), "{said}");
    let age = lost.split_once("are lost: up to 2, from the last ").and_then(|(_, s)| s.split(' ').next()?.parse::<u64>().ok());
    assert!(age.is_some_and(|s| s >= 7), "the first one has waited for more than 6 s: {said}");
}

/// Whoever kills the process reads the last line, and looks for that many.
#[test]
fn says_it_again_if_more_commits_wait_by_now() {
    let mut process = Process::start("commits go on meanwhile", Pipe::IsRead);
    assert!(process.is_about_to_end().contains(&"said OK after 0 s".to_string()), "they waited, too");
    let said = process.said();
    process.ends();
    assert_eq!(process.rows("app"), [1, 2, 3], "{said}");
    let numbers: Vec<_> = said.lines().filter_map(|line| line.split_once("answer, and ")?.1.split(' ').next()).collect();
    assert_eq!(numbers, ["1", "3"], "{said}");
    assert!(said.ends_with("[litebucket] app: its commits are saved now\n"), "{said}");
}

/// It was closed, and the only try has failed. Nobody else would ever say it.
#[test]
fn a_database_that_is_closed_without_an_uploader_says_what_may_be_lost() {
    let line = "[litebucket] app: closed, and the upload of commits that said OK isn't confirmed: up to 1. Nobody tries it again, so \
                they may be lost. Look for their rows before you write them again.\n";
    assert_eq!(ends("closed, and nobody uploads"), (line.to_string(), 0));
    assert_eq!(ends("one of two is closed, and nobody uploads"), (String::new(), 1), "the other connection has saved it");
}

#[test]
fn a_wal_is_refused_once_per_database() {
    let mut process = Process::start("asks for a WAL", Pipe::IsRead);
    let line = |db| {
        format!(
            "[litebucket] {db}: PRAGMA journal_mode = WAL is refused, because commits would only be in this process's memory. \
             The old journal mode stays. Better take PRAGMA locking_mode = EXCLUSIVE out: it brings nothing for a database in a \
             bucket, because other processes don't see that lock.\n"
        )
    };
    assert_eq!(process.said(), ["app", "more"].map(line).concat());
    process.ends();
    assert!(["app", "more", "quiet"].iter().all(|db| process.rows(db) == [0, 1]));
}

#[test]
fn a_commit_that_never_said_ok_is_not_reported() {
    let mut process = Process::start("a commit is still running", Pipe::IsRead);
    let stdout = process.is_about_to_end();
    assert!(!stdout.iter().any(|line| line == "the COMMIT has returned"), "it has to be running: {stdout:?}");
    assert_eq!(process.said(), "");
    process.ends();
}

/// With one database, the thread that uploads isn't the same as with several.
#[test]
fn a_logger_that_needs_a_lock_of_the_app_does_not_hold_the_end() {
    std::thread::scope(|s| {
        for (what, dbs) in [("the app holds stdout, and logs to it", &["app", "more"][..]), ("the app holds stdout, and logs to it, with one database", &["app"])] {
            s.spawn(move || {
                let mut process = Process::start(what, Pipe::IsRead);
                let said = process.said();
                process.ends();
                for db in dbs {
                    assert!(process.rows(db).is_empty() && said.contains(&not_confirmed(db)), "{what}: {said}");
                }
            });
        }
    });
}

#[test]
fn a_slow_reader_gets_the_lines_at_the_end() {
    let mut process = Process::start("uploads fail until the end", Pipe::Full);
    process.is_about_to_end();
    std::thread::sleep(Duration::from_millis(300));
    let said = process.said();
    process.ends();
    assert!(both().iter().all(|line| said.contains(line)), "{said}");
}

/// It waits a second for all databases together, and ends.
#[test]
fn a_full_stderr_does_not_hold_a_process_that_ends() {
    let mut process = Process::start("uploads fail until the end", Pipe::Full);
    process.is_about_to_end();
    let took = process.ends();
    assert!(took > Duration::from_millis(900), "a slow reader needs some time: {took:?}");
    assert!(took < Duration::from_millis(1_900), "once for all databases: {took:?}");
}

/// Its line says what the bucket has answered. If that didn't fit into the pipe, writing it would wait for a reader for good.
#[test]
fn a_long_no_does_not_hold_a_process_that_ends() {
    let mut process = Process::start("a long no for a while", Pipe::IsRead);
    process.is_about_to_end();
    let took = process.ends(); // so far, nobody has read anything
    assert!(took < AWAY + Duration::from_secs(4), "{took:?}");
    assert_eq!((process.rows("app"), process.rows("more")), (vec![1], vec![1, 2]));
    let said = process.said();
    assert!(said.lines().count() == 4 && said.lines().all(|line| line.len() < 500), "{said}");
}

/// Each of 96 databases has something to say when it's saved, and nobody reads it.
#[test]
fn a_stderr_that_gets_full_holds_up_the_last_uploads_only_once() {
    let mut process = Process::start("slow for a while, for many databases, and stderr gets full", Pipe::IsRead);
    process.is_about_to_end();
    let took = process.ends();
    assert!((0..96).all(|i| process.rows(&format!("app{i}")) == [1]));
    let said = process.said();
    assert_eq!(said.matches("an upload gets no answer, and 1 commit that said OK isn't saved yet.").count(), 96, "{said}");
    assert!(took > Duration::from_secs(6) && took < Duration::from_secs(11), "{took:?}");
}

#[test]
fn a_stderr_without_a_reader_does_not_change_how_a_process_ends() {
    let mut process = Process::start("uploads fail until the end", Pipe::HasNoReader);
    process.is_about_to_end();
    process.ends();
}

/// The line is written while the database is locked.
#[test]
fn a_process_that_loses_commits_goes_on() {
    for stderr in [Pipe::IsRead, Pipe::Full, Pipe::HasNoReader] {
        let mut process = Process::start("loses commits while it runs", stderr);
        let stdout = process.is_about_to_end();
        assert!(stdout.iter().any(|line| line == "goes on"), "{stderr:?}: {stdout:?}");
        process.ends();
        assert_eq!(process.rows("app"), [2, 3], "{stderr:?}");
        if stderr == Pipe::IsRead {
            let lost = "[litebucket] app: commits that had not reached the bucket yet are lost: up to 1, from the last 1 s. Look for \
                        their rows before you write them again.\n";
            assert_eq!(process.said(), lost);
        }
    }
}

/// Somebody else's upload mustn't take the pages of this `COMMIT` along, and mustn't find out for itself that they are there: the app would hear no,
/// and nobody would tell it to look.
#[test]
fn beside_a_flush_a_commit_without_an_answer_is_reported() {
    for (what, rows) in [("a commit gets no answer", &[2][..]), ("a commit lands without an answer", &[1, 2])] {
        let mut process = Process::start(&format!("beside a flush, {what}"), Pipe::IsRead);
        let stdout = process.is_about_to_end();
        assert!(stdout.iter().any(|line| line == "failed"), "{what}: {stdout:?}");
        process.ends();
        let line = "[litebucket] app: a COMMIT has failed (txid 2), but its upload may have arrived, or still arrive. Look \
                    for its rows before you write them again, both in one transaction.\n";
        assert_eq!((process.said().as_str(), &process.rows("app")[..]), (line, rows), "{what}");
    }
}

/// The drain goes on trying for the one that has said OK, and not for the other one: that has its own answer.
#[test]
fn a_shutdown_does_not_go_on_for_a_refused_commit() {
    let mut process = Process::start("it ends beside a refused commit", Pipe::IsRead);
    let stdout = process.is_about_to_end();
    let took = process.ends();
    let said = process.said();
    assert!(stdout.iter().any(|line| line == "drained after 0 s") && took < Duration::from_secs(3), "{took:?}, {stdout:?}: {said}");
    assert_eq!(process.rows("app"), [1], "{said}");
    let lines: Vec<_> = said.lines().collect();
    assert!(matches!(lines[..], [no, saved] if no.contains("and 1 commit that said OK isn't saved yet") && saved == "[litebucket] app: its commits are saved now"), "{said}");
}

#[test]
fn no_upload_gives_up_while_the_process_ends() {
    let mut process = Process::start("ends in a silence", Pipe::IsRead);
    let stdout = process.is_about_to_end();
    process.ends();
    let said = |line: &str| stdout.iter().any(|is| is == line);
    assert!(said("gave up: []") && said("COMMIT: Ok(())") && said("rows [2, 2, 2]"), "{stdout:?}, {}", process.said());
}

/// It only failed for the app: the upload can still arrive. So the line says so, once, also while nobody reads stderr.
#[test]
fn a_commit_without_an_answer_is_reported() {
    for stderr in [Pipe::IsRead, Pipe::Full, Pipe::HasNoReader] {
        let mut process = Process::start("a commit gets no answer", stderr);
        let stdout = process.is_about_to_end();
        assert!(stdout.iter().any(|line| line == "failed"), "{stderr:?}: {stdout:?}");
        process.ends();
        assert_eq!(process.rows("app"), [2], "{stderr:?}");
        if stderr == Pipe::IsRead {
            let line = "[litebucket] app: a COMMIT has failed (txid 2), but its upload may have arrived, or still arrive. Look \
                        for its rows before you write them again, both in one transaction.\n";
            assert_eq!(process.said(), line);
        }
    }
}

/// Nobody should have to find out from the bill. It says so once, and not because of something that was over soon. If
/// nobody reads stderr, the app goes on all the same.
#[test]
fn says_that_the_bucket_grows() {
    let cases = [
        ("commits stay", Pipe::IsRead, Some(["app/ltx/", "403", "legal hold"])),
        ("no old lists", Pipe::IsRead, Some(["the last compactions failed", "snapshots/base-", "503"])),
        ("no old lists, in the background", Pipe::IsRead, Some(["the last compactions failed", "snapshots/base-", "503"])),
        ("snapshots stay", Pipe::IsRead, Some(["app/snapshots/", "403", "legal hold"])),
        ("commits stay for a moment", Pipe::IsRead, None),
        ("no old lists", Pipe::Full, None),
        ("no old lists, in the background", Pipe::Full, None),
    ];
    std::thread::scope(|s| {
        for (what, stderr, why) in cases {
            s.spawn(move || {
                let mut process = Process::start(what, stderr);
                process.is_about_to_end();
                assert!(process.ends() < Duration::from_secs(3), "{what}, {stderr:?}");
                let said = process.said();
                let lines: Vec<_> = said.lines().filter(|line| line.starts_with("[litebucket]")).collect();
                match why {
                    None => assert_eq!(lines, Vec::<&str>::new(), "{what}, {stderr:?}"),
                    Some(why) => {
                        assert_eq!(lines.len(), 1, "{what}: {said}");
                        assert!(lines[0].starts_with("[litebucket] app: the bucket grows, because ") && lines[0].len() < 500, "{what}: {said}");
                        why.iter().for_each(|part| assert!(lines[0].contains(part), "{what}: {part} is missing in {said}"));
                    }
                }
                assert_eq!(process.rows("app").len(), 140, "{what}");
            });
        }
    });
}
