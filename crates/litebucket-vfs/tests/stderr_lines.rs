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
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::{S3SqliteDb, S3VfsOptions, SyncMode, begin_shutdown_drain};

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

struct Folder {
    path: PathBuf,
    state: AtomicU8,
    /// A commit is on its way.
    uploading: AtomicBool,
}

fn no_answer(key: &str) -> S3Error {
    S3Error::Status { status: 503, key: key.into(), body: "no answer".into() }
}

fn etag(body: &[u8]) -> String {
    let mut hash = DefaultHasher::new();
    body.hash(&mut hash);
    format!("\"{:x}\"", hash.finish())
}

impl Folder {
    fn new(path: &Path) -> Arc<Self> {
        Arc::new(Folder { path: path.into(), state: AtomicU8::new(WORKS), uploading: AtomicBool::new(false) })
    }
    fn file(&self, key: &str) -> PathBuf {
        self.path.join(key.replace('/', "%"))
    }
    fn has_commits(&self, db: &str) -> usize {
        self.list_prefix(&format!("{db}/ltx/")).unwrap().len()
    }
    fn put(&self, key: &str, body: &[u8], allowed: impl Fn(Option<String>) -> bool) -> Result<String, S3Error> {
        self.uploading.fetch_or(key.contains("/ltx/"), SeqCst);
        while self.state.load(SeqCst) == UPLOADS_WAIT && key.contains("/ltx/") {
            std::thread::sleep(Duration::from_millis(2));
        }
        let state = self.state.load(SeqCst);
        let no_lists = state == NO_OLD_LISTS || state == NO_OLD_LISTS_LATER;
        if state == DOWN || state == UPLOADS_FAIL && key.contains("/ltx/") || no_lists && key.contains("/base-") {
            let page = if no_lists { "<p>a page from a proxy</p>\n".repeat(400) } else { "no answer".into() };
            return Err(S3Error::Status { status: 503, key: key.into(), body: page });
        }
        if !allowed(std::fs::read(self.file(key)).ok().map(|there| etag(&there))) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        std::fs::write(self.file(key), body).unwrap();
        if state == NO_ANSWER { Err(no_answer(key)) } else { Ok(etag(body)) }
    }
}

impl BlockingObjectStore for Folder {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        if self.state.load(SeqCst) == DOWN {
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
    let mut opts = S3VfsOptions::new(db);
    opts.sync_mode = SyncMode::Batched;
    opts.write_lease = true;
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
        "commits stay" => compacts(&bucket, COMMITS_STAY, Duration::MAX),
        "commits stay for a moment" => compacts(&bucket, COMMITS_STAY, Duration::from_secs(3)),
        "no old lists" => compacts(&bucket, NO_OLD_LISTS, Duration::MAX),
        "no old lists, in the background" => compacts(&bucket, NO_OLD_LISTS_LATER, Duration::MAX),
        "snapshots stay" => compacts(&bucket, SNAPSHOTS_STAY, Duration::MAX),
        "asks for a WAL" => asks_for_a_wal(&bucket),
        "goes on in an outage" => goes_on_in_an_outage(&bucket),
        _ => ends_with_commits_that_wait(&bucket, &what),
    }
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
    set(if what.contains("without an answer") { NO_ANSWER } else { UPLOADS_FAIL });
    let write = match what {
        "nothing waits" => 0,
        "only one waits" => 1,
        _ => 2,
    };
    dbs.iter().take(write).for_each(|db| db.conn().execute_batch("INSERT INTO t VALUES(1)").unwrap());
    begin_shutdown_drain();
    match what {
        "saved at the end" | "landed without an answer, found later" => set(WORKS),
        "landed without an answer, and never found" => set(DOWN),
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

/// Compacts after each commit, for ten seconds. The first and the last few work, the others fail while the `trouble` lasts. That's a time,
/// not a number of compactions: on a crowded machine, 20 of them can take longer than the five seconds after which the line is right.
fn compacts(bucket: &Arc<Folder>, state: u8, trouble: Duration) {
    let mut opts = S3VfsOptions::new("app");
    (opts.compact_every_txids, opts.retain_txids, opts.async_compact) = (1, 1, state >= NO_OLD_LISTS_LATER);
    let db = S3SqliteDb::open_with_store(Arc::clone(bucket) as _, opts).unwrap();
    db.conn().execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY)").unwrap();
    let mut since = None;
    for i in 0..70 {
        let fails = (5..65).contains(&i) && since.get_or_insert_with(Instant::now).elapsed() < trouble;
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
        "[litebucket] {db}: the process ends, and the upload of commits that said OK isn't confirmed. They may be lost. \
         Look for their rows before you write them again.\n"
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
    assert_eq!(said.len(), both().concat().len(), "once for each database: {said}");
    assert!(both().iter().all(|line| said.contains(line)), "{said}");
}

#[test]
fn only_the_database_with_commits_that_wait_is_named() {
    assert_eq!(ends("only one waits").0, not_confirmed("app"));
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
    let fails = "hasn't answered for # s, or only with errors. Until it does, writes fail at once with \"database table is locked\"";
    assert_eq!(line, format!("the bucket \"shop\" {fails}"));
    assert_eq!(lines[2..], ["the bucket \"shop\" answers again", "app: its commits are saved now"]);
    // Whoever gets the error and asks for the last one hears the same.
    let why = stdout.iter().find(|line| line.starts_with("the bucket")).unwrap_or_else(|| panic!("{stdout:?}"));
    assert_eq!(seconds(why).1, format!("the bucket {fails}"));
    process.ends();
    assert_eq!(process.rows("app"), [1, 2]);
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
            let lost = "[litebucket] app: commits that had not reached the bucket yet are lost. Look for their rows before you \
                        write them again.\n";
            assert_eq!(process.said(), lost);
        }
    }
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
                assert_eq!(process.rows("app").len(), 70, "{what}");
            });
        }
    });
}
