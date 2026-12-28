//! How many commits were lost, as a program sees it in the numbers: every commit that said OK and was dropped when
//! another process took over, whichever step noticed it. Compared with the rows that are really missing.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::{S3SqliteDb, S3VfsOptions, SyncMode, number_of_lost_commits};

#[derive(Default)]
struct Bucket {
    objects: Mutex<BTreeMap<String, (Bytes, String)>>,
    tag: AtomicU64,
}

#[derive(Clone, Copy, PartialEq, Debug, Default)]
enum Line {
    #[default]
    Up,
    /// Every request gets a 503.
    Refuses,
    /// No request gets an answer before the line changes. None of them has done anything then.
    Silent,
    /// Commits are stored, and their upload gets a 503 all the same.
    LosesAnswers,
    /// Uploads of commits wait until the line changes, and are made then. Everything else works.
    HoldsUploads,
}

/// One process's way to the bucket: others still get through while it is cut off.
#[derive(Default)]
struct Link {
    bucket: Arc<Bucket>,
    line: Mutex<Line>,
    changed: Condvar,
    /// An upload of a commit has arrived.
    held: AtomicBool,
}

impl Link {
    fn set(&self, line: Line) {
        *self.line.lock().unwrap() = line;
        self.changed.notify_all();
    }
    fn pass(&self, key: &str, upload: bool) -> Result<Line, S3Error> {
        let line = self.line.lock().unwrap();
        let at_first = *line;
        let waits = |l: &mut Line| match l {
            Line::Silent => true,
            Line::HoldsUploads => upload,
            _ => false,
        };
        self.held.fetch_or(upload && at_first == Line::HoldsUploads, SeqCst);
        let (line, late) = self.changed.wait_timeout_while(line, Duration::from_secs(60), waits).unwrap();
        assert!(!late.timed_out(), "HANGS: nobody ends the outage");
        match at_first {
            Line::Refuses | Line::Silent => Err(down(key)),
            _ => Ok(*line),
        }
    }
    fn put(&self, key: &str, body: Vec<u8>, ok: impl Fn(Option<&String>) -> bool) -> Result<String, S3Error> {
        let upload = key.contains("/ltx/");
        let line = self.pass(key, upload)?;
        let mut objects = self.bucket.objects.lock().unwrap();
        if !ok(objects.get(key).map(|o| &o.1)) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        let tag = format!("\"{}\"", self.bucket.tag.fetch_add(1, SeqCst));
        objects.insert(key.into(), (body.into(), tag.clone()));
        if line == Line::LosesAnswers && upload { Err(down(key)) } else { Ok(tag) }
    }
}

fn down(key: &str) -> S3Error {
    S3Error::Status { status: 503, key: key.into(), body: "down".into() }
}

impl BlockingObjectStore for Link {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        self.pass(key, false)?;
        let objects = self.bucket.objects.lock().unwrap();
        let (body, etag) = objects.get(key).ok_or_else(|| S3Error::NotFound(key.into()))?;
        Ok(ObjectData { body: body.clone(), etag: etag.clone() })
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
        self.put(key, body, |tag| tag.is_some_and(|t| t == etag))
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.pass(key, false)?;
        self.bucket.objects.lock().unwrap().remove(key);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        self.pass(prefix, false)?;
        let objects = self.bucket.objects.lock().unwrap();
        let found = objects.iter().filter(|(k, _)| k.starts_with(prefix));
        Ok(found
            .map(|(k, (b, t))| ListedObject { key: k.clone(), size: b.len() as u64, etag: t.clone() })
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

/// The upload threads belong to the whole process: one test at a time.
fn alone() -> MutexGuard<'static, ()> {
    static ONE: Mutex<()> = Mutex::new(());
    ONE.lock().unwrap_or_else(|e| e.into_inner())
}

/// A server with batched commits, and what they said.
struct Server {
    link: Arc<Link>,
    prefix: String,
    db: S3SqliteDb,
    said_ok: Vec<i64>,
}

const UPLOADS_AT_ONCE: u64 = 10;
const NEVER_UPLOADS_BY_ITSELF: u64 = 0;

impl Server {
    fn start(name: &str, lease: bool, flush_interval_ms: u64) -> Self {
        // The number outlives the database: each needs a name that no other test has had.
        static STARTED: AtomicU64 = AtomicU64::new(0);
        let link = Arc::new(Link::default());
        let prefix = format!("count-{name}-{}-{}", STARTED.fetch_add(1, SeqCst), std::process::id());
        let mut opts = S3VfsOptions::new(&prefix);
        opts.sync_mode = SyncMode::Batched;
        opts.flush_interval_ms = flush_interval_ms;
        opts.write_lease = lease;
        opts.write_lease_ttl_ms = 2_000;
        opts.flush_max_pages = 16;
        let db = S3SqliteDb::open_with_store(link.clone(), opts).unwrap();
        db.conn().busy_timeout(Duration::from_secs(10)).unwrap();
        db.conn().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY)").unwrap();
        db.flush().unwrap();
        Server { link, prefix, db, said_ok: Vec::new() }
    }
    fn insert(&mut self, ids: std::ops::RangeInclusive<i64>) {
        for id in ids {
            self.db.conn().execute("INSERT INTO t VALUES (?1)", [id]).unwrap();
            self.said_ok.push(id);
        }
    }
    /// So large that it uploads itself: `COMMIT` waits for that, and gives the answer.
    fn commit_that_uploads_itself(&self) -> rusqlite::Result<()> {
        let rows = "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 10000)
                    INSERT INTO t SELECT i + 10000 FROM n";
        self.db.conn().execute(rows, []).map(drop)
    }
    /// Another process, whose way to the bucket works.
    fn another(&self) -> S3SqliteDb {
        let mut opts = S3VfsOptions::new(&self.prefix);
        opts.write_lease = self.leased();
        let link = Arc::new(Link { bucket: self.link.bucket.clone(), ..Link::default() });
        let rival = S3SqliteDb::open_with_store(link, opts).unwrap();
        rival.conn().busy_timeout(Duration::from_secs(30)).unwrap();
        rival
    }
    /// Another process has written since. Waits until the lease has ended.
    fn another_takes_over(&self, compact: bool) {
        let rival = self.another();
        rival.conn().execute_batch("INSERT INTO t SELECT max(ifnull(max(id), 0), 999) + 1 FROM t").unwrap();
        if compact {
            rival.compact_and_gc().unwrap();
        }
    }
    fn leased(&self) -> bool {
        self.link.bucket.objects.lock().unwrap().contains_key(&format!("{}/write_lock.json", self.prefix))
    }
    fn until_nothing_waits(&self) {
        let deadline = Instant::now() + Duration::from_secs(30);
        while self.db.stats().staged_commits > 0 || self.db.stats().staged_pages > 0 {
            assert!(Instant::now() < deadline, "HANGS: commits still wait: {:?}", self.db.stats());
            std::thread::sleep(Duration::from_millis(5));
        }
    }
    /// The commits that said OK, and whose rows a new server doesn't find.
    fn missing(&self) -> u64 {
        let link = Arc::new(Link { bucket: self.link.bucket.clone(), ..Link::default() });
        let cold = S3SqliteDb::open_with_store(link, S3VfsOptions::new(&self.prefix)).unwrap();
        let mut rows = cold.conn().prepare("SELECT id FROM t").unwrap();
        let rows: Vec<i64> = rows.query_map([], |r| r.get(0)).unwrap().map(Result::unwrap).collect();
        self.said_ok.iter().filter(|id| !rows.contains(id)).count() as u64
    }
    /// How often commits were lost, and how many, as Prometheus shows it.
    fn numbers(&self) -> (u64, Option<u64>) {
        let text = self.db.prometheus_metrics();
        let value = |name: &str| {
            let line = format!("litebucket_{name}{{prefix=\"{}\"}} ", self.prefix);
            text.lines().find_map(|l| l.strip_prefix(&line)).map(|n| n.parse().unwrap())
        };
        assert_eq!(value("batched_fences_total"), Some(self.db.stats().batched_fences));
        (self.db.stats().batched_fences, value("lost_commits_total"))
    }
}

type Case = (&'static str, bool, u64, fn(&mut Server));

/// What a case leaves behind: times and commits in the numbers, and the rows that are really missing.
type Outcome = (&'static str, (u64, Option<u64>), u64);

fn run(cases: &[Case]) -> Vec<Outcome> {
    let _alone = alone();
    let all = cases.iter().map(|(name, lease, flush_interval_ms, case)| {
        let mut server = Server::start("case", *lease, *flush_interval_ms);
        case(&mut server);
        server.link.set(Line::Up);
        let _ = server.db.flush();
        server.until_nothing_waits();
        (*name, server.numbers(), server.missing())
    });
    all.collect()
}

fn outage(server: &mut Server, line: Line) {
    server.link.set(line);
    server.insert(1..=7);
    server.another_takes_over(false);
    server.link.set(Line::Up);
    server.until_nothing_waits();
}

/// The other process has the write lease, and has not written anything yet.
fn outage_and_only_the_lease_is_gone(server: &mut Server, line: Line) {
    server.link.set(line);
    server.insert(1..=7);
    let rival = server.another();
    rival.conn().execute_batch("BEGIN IMMEDIATE").unwrap();
    server.link.set(Line::Up);
    server.until_nothing_waits();
}

#[test]
fn a_takeover_counts_each_lost_commit() {
    let cases: [Case; 11] = [
        ("only the lease is gone, the bucket refused", true, UPLOADS_AT_ONCE, |s| {
            outage_and_only_the_lease_is_gone(s, Line::Refuses)
        }),
        ("only the lease is gone, the bucket said nothing", true, UPLOADS_AT_ONCE, |s| {
            outage_and_only_the_lease_is_gone(s, Line::Silent)
        }),
        ("the lease ends while the bucket refuses", true, UPLOADS_AT_ONCE, |s| outage(s, Line::Refuses)),
        ("the lease ends while the bucket says nothing", true, UPLOADS_AT_ONCE, |s| outage(s, Line::Silent)),
        ("no lease, the bucket refuses", false, UPLOADS_AT_ONCE, |s| outage(s, Line::Refuses)),
        ("no lease, the bucket says nothing", false, UPLOADS_AT_ONCE, |s| outage(s, Line::Silent)),
        ("more commits wait behind an upload", false, UPLOADS_AT_ONCE, |s| {
            s.link.set(Line::HoldsUploads);
            s.insert(1..=1);
            let deadline = Instant::now() + Duration::from_secs(30);
            while !s.link.held.load(SeqCst) {
                assert!(Instant::now() < deadline, "HANGS: nothing is uploaded");
                std::thread::sleep(Duration::from_millis(2));
            }
            s.insert(2..=7);
            s.another_takes_over(false);
            s.link.set(Line::Up);
            s.until_nothing_waits();
        }),
        ("a flush finds it", false, NEVER_UPLOADS_BY_ITSELF, |s| {
            s.insert(1..=7);
            s.another_takes_over(false);
            s.db.flush().expect_err("lost");
        }),
        ("the next write finds it", true, NEVER_UPLOADS_BY_ITSELF, |s| {
            s.insert(1..=7);
            s.db.set_simulated_sigstop(true);
            s.another_takes_over(false);
            s.db.set_simulated_sigstop(false);
            let _ = s.db.conn().execute("INSERT INTO t VALUES (8)", []);
            assert_eq!(s.missing(), 7);
        }),
        ("a commit that uploads itself finds it", false, NEVER_UPLOADS_BY_ITSELF, |s| {
            s.insert(1..=7);
            s.another_takes_over(false);
            s.commit_that_uploads_itself().expect_err("another writer was faster");
        }),
        ("two takeovers", false, NEVER_UPLOADS_BY_ITSELF, |s| {
            for ids in [1..=2, 3..=7] {
                s.db.conn().execute_batch("PRAGMA litebucket_catch_up").unwrap();
                s.insert(ids);
                s.another_takes_over(false);
                s.db.flush().expect_err("lost");
            }
        }),
    ];
    let wrong: Vec<_> = run(&cases)
        .into_iter()
        .filter(|(name, numbers, missing)| {
            let times = if *name == "two takeovers" { 2 } else { 1 };
            *missing != 7 || *numbers != (times, Some(7))
        })
        .collect();
    assert!(wrong.is_empty(), "7 commits are lost. Wrong (times, commits) and rows missing: {wrong:#?}");
}

/// The first commit was stored, and its upload got no answer. The others never got that far.
fn first_one_lands(server: &mut Server) {
    server.link.set(Line::LosesAnswers);
    server.insert(1..=1);
    server.db.flush().expect_err("no answer");
    server.link.set(Line::Refuses);
    server.insert(2..=7);
}

#[test]
fn a_commit_that_landed_without_an_answer_is_not_lost() {
    let cases: [Case; 3] = [
        ("only the lease is gone", true, NEVER_UPLOADS_BY_ITSELF, |s| {
            first_one_lands(s);
            let rival = s.another();
            rival.conn().execute_batch("BEGIN IMMEDIATE").unwrap();
            s.link.set(Line::Up);
            s.db.flush().expect_err("lost");
        }),
        ("under a lease", true, NEVER_UPLOADS_BY_ITSELF, |s| {
            first_one_lands(s);
            s.another_takes_over(false);
        }),
        ("no lease", false, NEVER_UPLOADS_BY_ITSELF, |s| {
            first_one_lands(s);
            s.another_takes_over(false);
        }),
    ];
    for (name, numbers, missing) in run(&cases) {
        assert_eq!((numbers, missing), ((1, Some(6)), 6), "{name}");
    }
}

/// Somebody has made a snapshot since. It names the commits that are in it, so the first one isn't reported. A snapshot of v0.8.0
/// names none. Then nobody can tell whether it landed: it is reported as lost, and so it has to be in the number too.
#[test]
fn a_snapshot_says_whether_the_commit_landed() {
    fn taken_over(s: &mut Server) {
        first_one_lands(s);
        s.another_takes_over(true);
    }
    fn taken_over_by_an_old_version(s: &mut Server) {
        taken_over(s);
        for (key, (body, _)) in s.link.bucket.objects.lock().unwrap().iter_mut().filter(|(key, _)| key.contains("manifest")) {
            let mut manifest: serde_json::Value = serde_json::from_slice(body).unwrap();
            let fields = manifest.as_object_mut().unwrap();
            assert!(fields.remove("last_ltx").is_some() | fields.remove("ltx_before").is_some(), "{key} names nothing");
            *body = serde_json::to_vec(&manifest).unwrap().into();
        }
    }
    let cases: [Case; 4] = [
        ("under a lease", true, NEVER_UPLOADS_BY_ITSELF, taken_over),
        ("no lease", false, NEVER_UPLOADS_BY_ITSELF, taken_over),
        ("under a lease, by v0.8.0", true, NEVER_UPLOADS_BY_ITSELF, taken_over_by_an_old_version),
        ("no lease, by v0.8.0", false, NEVER_UPLOADS_BY_ITSELF, taken_over_by_an_old_version),
    ];
    for (name, numbers, missing) in run(&cases) {
        let reported = if name.contains("v0.8.0") { 7 } else { 6 };
        assert_eq!((numbers, missing), ((1, Some(reported)), 6), "{name}");
    }
}

#[test]
fn nothing_is_counted_if_no_commit_that_said_ok_is_lost() {
    let cases: [Case; 7] = [
        ("an outage, and nobody takes over", true, UPLOADS_AT_ONCE, |s| {
            s.link.set(Line::Refuses);
            s.insert(1..=7);
            std::thread::sleep(Duration::from_millis(300));
        }),
        ("all of it landed without an answer", true, NEVER_UPLOADS_BY_ITSELF, |s| {
            s.insert(1..=7);
            s.link.set(Line::LosesAnswers);
            s.db.flush().expect_err("no answer");
            s.link.set(Line::Refuses);
            s.another_takes_over(false);
        }),
        ("a commit that uploads itself is too late", false, UPLOADS_AT_ONCE, |s| {
            s.another_takes_over(false);
            s.commit_that_uploads_itself().expect_err("another writer was faster");
        }),
        ("a commit that uploads itself gets a 503", false, UPLOADS_AT_ONCE, |s| {
            s.link.set(Line::Refuses);
            s.commit_that_uploads_itself().expect_err("no bucket");
        }),
        ("a commit that uploads itself gets no answer, and another takes over", true, UPLOADS_AT_ONCE, |s| {
            s.link.set(Line::LosesAnswers);
            s.commit_that_uploads_itself().expect_err("no answer");
            s.link.set(Line::Refuses);
            s.another_takes_over(false);
        }),
        ("a commit that uploads itself after others", false, NEVER_UPLOADS_BY_ITSELF, |s| {
            s.insert(1..=7);
            s.link.set(Line::Refuses);
            s.commit_that_uploads_itself().expect_err("no bucket");
        }),
        ("another process has written, and nothing waits here", false, UPLOADS_AT_ONCE, |s| {
            s.another_takes_over(false);
            s.db.conn().execute_batch("PRAGMA litebucket_catch_up").unwrap();
            s.insert(1..=7);
        }),
    ];
    let wrong: Vec<_> = run(&cases).into_iter().filter(|r| r.1 != (0, Some(0)) || r.2 != 0).collect();
    assert!(wrong.is_empty(), "nothing is lost. Wrong (times, commits) and rows missing: {wrong:#?}");
}

/// The app that asks later still learns it, and each database has its own number.
#[test]
fn the_number_can_be_asked_for_after_the_database_was_closed() {
    let _alone = alone();
    let mut other = Server::start("other", false, NEVER_UPLOADS_BY_ITSELF);
    other.insert(1..=3);
    let mut server = Server::start("closed", false, NEVER_UPLOADS_BY_ITSELF);
    server.insert(1..=7);
    server.another_takes_over(false);
    server.db.flush().expect_err("lost");
    assert_eq!(server.numbers(), (1, Some(7)));
    let prefix = server.prefix.clone();
    drop(server);
    assert_eq!(number_of_lost_commits(&prefix), 7);
    assert_eq!(number_of_lost_commits(&format!("/{prefix}/")), 7);
    assert_eq!((number_of_lost_commits(&other.prefix), number_of_lost_commits("never-opened")), (0, 0));
}
