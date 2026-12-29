//! A stop comes while `litebucket replicate -- <app>` still uploads or fetches the database, before the app runs. In a container it's process 1, and that one doesn't get a signal it
//! doesn't listen for: the app started seconds after the stop, saved rows, and was killed without being asked.
#![cfg(unix)]

use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use litebucket_vfs::rusqlite::Connection;

#[path = "support/small_s3.rs"]
mod small_s3;
#[path = "support/way.rs"]
mod way;
use way::{OPEN, SILENT, Way, takes};

const ROWS: usize = 200;

struct Lab {
    way: Way,
    bucket: Vec<(&'static str, String)>,
    dir: PathBuf,
}

impl Lab {
    /// A database with rows that aren't in the bucket yet.
    fn new() -> Self {
        let (_, bucket) = small_s3::start();
        let dir = std::env::temp_dir().join(format!("lb-early-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&dir).unwrap();
        let way = Way::to(&bucket.iter().find(|(name, _)| *name == "AWS_ENDPOINT_URL").unwrap().1);
        let lab = Self { way, bucket, dir };
        let db = Connection::open(lab.db()).unwrap();
        db.execute_batch("PRAGMA journal_mode = WAL; PRAGMA synchronous = OFF; CREATE TABLE rows (n INTEGER)").unwrap();
        db.execute("WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < ?1) INSERT INTO rows SELECT i FROM n", [ROWS as i64]).unwrap();
        lab
    }

    fn db(&self) -> PathBuf {
        self.dir.join("app.sqlite3")
    }

    fn replicate(&self, more: &[&str]) -> Command {
        let mut replicate = Command::new(env!("CARGO_BIN_EXE_litebucket"));
        replicate.args(["replicate", "--db", &format!("{}=shop/main", self.db().display())]).args(more);
        replicate.envs(self.bucket.iter().cloned()).env("AWS_ENDPOINT_URL", &self.way.url).env("STARTED", self.dir.join("started")).stdout(Stdio::null());
        replicate
    }

    /// Until it has asked the bucket for something, and waits for the answer.
    fn starts(&self, more: &[&str]) -> Child {
        let log = std::fs::File::create(self.dir.join("log")).unwrap();
        let child = self.replicate(more).stderr(log).spawn().unwrap();
        self.way.is_used();
        std::thread::sleep(Duration::from_millis(300));
        child
    }

    fn said(&self) -> String {
        std::fs::read_to_string(self.dir.join("log")).unwrap()
    }

    fn app_started(&self) -> bool {
        self.dir.join("started").exists()
    }

    fn rows_in_the_bucket(&self) -> usize {
        let copy = self.dir.join(format!("copy-{}", uuid::Uuid::new_v4()));
        let out = Command::new(env!("CARGO_BIN_EXE_litebucket")).args(["pull", "--prefix", "shop/main", "-o"]).arg(&copy).envs(self.bucket.iter().cloned()).output().unwrap();
        assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
        rows(&copy)
    }
}

impl Drop for Lab {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn rows(db: &Path) -> usize {
    Connection::open(db).unwrap().query_row("SELECT count(*) FROM rows", [], |r| r.get::<_, i64>(0)).unwrap() as usize
}

fn gets(child: &Child, signal: i32) -> Instant {
    unsafe { libc::kill(child.id() as i32, signal) };
    Instant::now()
}

/// Its exit code. `None`: the signal has ended it, or it still runs after `seconds`.
fn ends_within(child: &mut Child, seconds: u64) -> Option<i32> {
    let since = Instant::now();
    while since.elapsed() < Duration::from_secs(seconds) {
        if let Some(status) = child.try_wait().unwrap() {
            return status.code();
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    let (_, _) = (child.kill(), child.wait());
    None
}

const APP: [&str; 4] = ["--", "sh", "-c", "touch \"$STARTED\"; exec sleep 100"];

/// Its rows may only be on this disk.
#[test]
fn a_stop_during_the_first_upload_lets_it_finish_and_starts_no_app() {
    std::thread::scope(|all| {
        for (signal, app) in [(libc::SIGTERM, &APP[..]), (libc::SIGINT, &APP), (libc::SIGQUIT, &APP), (libc::SIGTERM, &["--exec", "touch \"$STARTED\"; exec sleep 100"]), (libc::SIGTERM, &[])] {
            all.spawn(move || {
                let lab = Lab::new();
                lab.way.becomes(takes(3));
                let mut replicate = lab.starts(app);
                gets(&replicate, signal);
                assert_eq!(ends_within(&mut replicate, 40), Some(0), "signal {signal}, {app:?}: {}", lab.said());
                assert!(!lab.app_started(), "signal {signal}, {app:?}: {}", lab.said());
                assert_eq!(lab.said().contains("asked to end before the app was started"), !app.is_empty(), "signal {signal}, {app:?}: {}", lab.said());
                // Whoever is about to kill it hears what that would cost.
                assert!(lab.said().contains("asked to end 7 s ago, and not everything has been uploaded even once"), "signal {signal}, {app:?}: {}", lab.said());
                assert_eq!(lab.rows_in_the_bucket(), ROWS, "signal {signal}, {app:?}");
            });
        }
    });
}

/// One of two databases isn't there yet, because the app would have made it. That's no typo.
#[test]
fn nobody_misses_a_database_that_would_have_come_with_the_app() {
    let lab = Lab::new();
    lab.way.becomes(takes(1));
    let queue = format!("{}=shop/queue", lab.dir.join("queue.sqlite3").display());
    let mut replicate = lab.starts(&[&["--db", queue.as_str()], &APP[..]].concat());
    let since = Instant::now();
    while !lab.said().contains("skipping boot auto-restore") {
        assert!(since.elapsed() < Duration::from_secs(20), "{}", lab.said());
        std::thread::sleep(Duration::from_millis(5));
    }
    gets(&replicate, libc::SIGTERM);
    assert_eq!(ends_within(&mut replicate, 40), Some(0), "{}", lab.said());
    assert!(!lab.app_started() && lab.said().contains("asked to end before the app was started") && !lab.said().contains("NO BACKUP"), "{}", lab.said());
    assert_eq!(lab.rows_in_the_bucket(), ROWS);
}

/// A new server, and its disk is empty. Nobody needs what it fetches any more.
#[test]
fn a_stop_while_the_backup_is_being_fetched_ends_it_at_once_and_the_next_start_is_clean() {
    let lab = Lab::new();
    assert!(lab.replicate(&["--once"]).output().unwrap().status.success());
    for end in ["", "-wal", "-shm", "-litebucket-pos.json"] {
        let _ = std::fs::remove_file(format!("{}{end}", lab.db().display()));
    }
    lab.way.becomes(takes(6));
    let mut replicate = lab.starts(&APP);
    let asked = gets(&replicate, libc::SIGTERM);
    assert_eq!(ends_within(&mut replicate, 10), Some(0), "{}", lab.said());
    assert!(asked.elapsed() < Duration::from_secs(2), "it waited for what nobody needs: {:?}", asked.elapsed());
    assert!(!lab.app_started() && !lab.db().exists(), "{}", lab.said());
    lab.way.becomes(OPEN);
    let mut next = lab.starts(&APP);
    let since = Instant::now();
    while !lab.app_started() {
        assert!(since.elapsed() < Duration::from_secs(20), "{}", lab.said());
        std::thread::sleep(Duration::from_millis(20));
    }
    gets(&next, libc::SIGTERM);
    assert!(ends_within(&mut next, 20).is_some(), "{}", lab.said());
    assert_eq!(rows(&lab.db()), ROWS);
}

/// Before, one Ctrl-C was enough here.
#[test]
fn a_second_ctrl_c_ends_the_first_upload_at_once() {
    let lab = Lab::new();
    lab.way.becomes(SILENT);
    let mut replicate = lab.starts(&APP);
    let first = gets(&replicate, libc::SIGINT);
    while !lab.said().contains("Press Ctrl-C again to end it now") {
        assert!(first.elapsed() < Duration::from_secs(5), "{}", lab.said());
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(replicate.try_wait().unwrap().is_none(), "one was enough: {}", lab.said());
    let second = gets(&replicate, libc::SIGINT);
    assert_eq!(ends_within(&mut replicate, 5), Some(130), "{}", lab.said());
    assert!(second.elapsed() < Duration::from_secs(1), "{:?}", second.elapsed());
    assert!(!lab.app_started());
}

/// It starts no app, and somebody waits for it.
#[test]
fn with_once_a_signal_ends_it_at_once() {
    let lab = Lab::new();
    lab.way.becomes(SILENT);
    let mut replicate = lab.starts(&["--once"]);
    let asked = gets(&replicate, libc::SIGTERM);
    assert_eq!(ends_within(&mut replicate, 5), None);
    assert!(asked.elapsed() < Duration::from_secs(1), "{:?}: {}", asked.elapsed(), lab.said());
}
