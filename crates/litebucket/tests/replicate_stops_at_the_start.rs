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
        make(&lab.db());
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

    /// A second database: its backup is in the bucket, and its file is gone.
    fn queue(&self) -> String {
        let file = self.dir.join("queue.sqlite3");
        let db = format!("{}=shop/queue", file.display());
        make(&file);
        let backup = Command::new(env!("CARGO_BIN_EXE_litebucket")).args(["replicate", "--once", "--db", &db]).envs(self.bucket.iter().cloned()).output().unwrap();
        assert!(backup.status.success(), "{}", String::from_utf8_lossy(&backup.stderr));
        is_gone(&file);
        db
    }

    fn rows_in_the_bucket(&self) -> usize {
        self.rows_of("shop/main")
    }

    fn rows_of(&self, place: &str) -> usize {
        let copy = self.dir.join(format!("copy-{}", uuid::Uuid::new_v4()));
        let out = Command::new(env!("CARGO_BIN_EXE_litebucket")).args(["pull", "--prefix", place, "-o"]).arg(&copy).envs(self.bucket.iter().cloned()).output().unwrap();
        assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
        rows(&copy)
    }
}

impl Drop for Lab {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn make(db: &Path) {
    let db = Connection::open(db).unwrap();
    db.execute_batch("PRAGMA journal_mode = WAL; PRAGMA synchronous = OFF; CREATE TABLE rows (n INTEGER)").unwrap();
    db.execute("WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < ?1) INSERT INTO rows SELECT i FROM n", [ROWS as i64]).unwrap();
}

fn is_gone(db: &Path) {
    for end in ["", "-wal", "-shm", "-litebucket-pos.json"] {
        let _ = std::fs::remove_file(format!("{}{end}", db.display()));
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

/// SIGQUIT is a stop before the app has started, and after that, only the app gets it. Whenever it comes, it's one of the two, or this app would run for 100 s.
#[test]
fn a_sigquit_around_the_start_of_the_app_is_never_lost() {
    std::thread::scope(|all| {
        for ms in (0..200).step_by(10) {
            all.spawn(move || {
                let lab = Lab::new();
                let mut replicate = lab.replicate(&APP).stderr(std::fs::File::create(lab.dir.join("log")).unwrap()).spawn().unwrap();
                lab.way.is_used();
                std::thread::sleep(Duration::from_millis(ms));
                gets(&replicate, libc::SIGQUIT);
                let code = ends_within(&mut replicate, 20);
                assert!(code.is_some(), "after {ms} ms, app started: {}: {}", lab.app_started(), lab.said());
                assert!(!lab.app_started() || !lab.said().contains("received termination signal"), "after {ms} ms, the app got SIGTERM: {}", lab.said());
                assert_eq!(lab.rows_in_the_bucket(), ROWS, "after {ms} ms");
            });
        }
    });
}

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
    is_gone(&lab.db());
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

/// One database is being fetched, and nobody needs that one any more. But the others can have rows that are only on this disk.
#[test]
fn a_stop_while_one_backup_is_being_fetched_uploads_the_others() {
    std::thread::scope(|all| {
        for (in_a_folder, app) in [(false, &APP[..]), (false, &[]), (true, &APP), (true, &[])] {
            all.spawn(move || {
                let lab = Lab::new();
                let (queue, folder) = (lab.queue(), lab.dir.join("tenants"));
                let mut more = vec!["--db", queue.as_str()];
                if in_a_folder {
                    std::fs::create_dir(&folder).unwrap();
                    std::fs::rename(lab.db(), folder.join("acme.sqlite3")).unwrap();
                    // This one has the place of the one that is being fetched. Its rows must not replace that backup.
                    make(&folder.join("queue.sqlite3"));
                    Connection::open(folder.join("queue.sqlite3")).unwrap().execute_batch("DELETE FROM rows WHERE n > 7").unwrap();
                    more.extend(["--tenants-dir", folder.to_str().unwrap(), "--prefix-root", "shop"]);
                }
                // The request that it waits for takes long. All that come after the stop don't.
                lab.way.becomes(takes(30));
                let mut replicate = lab.starts(&[&more, app].concat());
                lab.way.becomes(OPEN);
                let asked = gets(&replicate, libc::SIGTERM);
                let what = format!("in a folder: {in_a_folder}, {app:?}");
                assert_eq!(ends_within(&mut replicate, 20), Some(0), "{what}: {}", lab.said());
                assert!(asked.elapsed() < Duration::from_secs(10), "{what}: it waited for what nobody needs: {:?}", asked.elapsed());
                assert!(!lab.app_started() && !lab.dir.join("queue.sqlite3").exists(), "{what}: {}", lab.said());
                // It isn't there, but that's no typo.
                assert!(!lab.said().contains("NO BACKUP"), "{what}: {}", lab.said());
                assert_eq!(lab.rows_of(if in_a_folder { "shop/acme" } else { "shop/main" }), ROWS, "{what}: {}", lab.said());
                assert_eq!(lab.rows_of("shop/queue"), ROWS, "{what}");
            });
        }
    });
}

/// `nginx & exec litebucket replicate -- server` in a container, and nginx puts itself in the background only now. It's still needed while the server finishes its requests.
#[cfg(target_os = "linux")]
#[test]
fn a_service_that_starts_during_the_first_upload_is_left_alone() {
    use std::os::unix::process::CommandExt;
    let lab = Lab::new();
    lab.way.becomes(takes(6));
    let began = |file: &str| lab.dir.join(file).exists();
    let until = |file: &str| {
        let since = Instant::now();
        while !began(file) {
            assert!(since.elapsed() < Duration::from_secs(30), "no {file}: {}", lab.said());
            std::thread::sleep(Duration::from_millis(5));
        }
    };
    let service = r#"trap "touch asked" TERM; echo $$ > pid.new; mv pid.new pid; while :; do sleep 0.05; done"#;
    let shell = format!("(until [ -e uploads ]; do sleep 0.01; done; setsid sh -c '{service}' & ) & exec \"$0\" \"$@\"");
    let replicate = lab.replicate(&APP);
    let mut container = Command::new("sh");
    container.args(["-c", &shell]).arg(replicate.get_program()).args(replicate.get_args()).current_dir(&lab.dir);
    container.envs(replicate.get_envs().filter_map(|(name, value)| Some((name, value?)))).stdout(Stdio::null()).stderr(std::fs::File::create(lab.dir.join("log")).unwrap());
    // As process 1, it gets every child whose parent has ended.
    unsafe {
        container.pre_exec(|| {
            libc::prctl(libc::PR_SET_CHILD_SUBREAPER, 1);
            Ok(())
        });
    }
    let mut replicate = container.spawn().unwrap();
    lab.way.is_used();
    std::fs::write(lab.dir.join("uploads"), "").unwrap();
    until("pid");
    let during_the_upload = !lab.app_started();
    lab.way.becomes(OPEN);
    until("started");
    gets(&replicate, libc::SIGTERM);
    let code = ends_within(&mut replicate, 15);
    let service: i32 = std::fs::read_to_string(lab.dir.join("pid")).unwrap().trim().parse().unwrap();
    let alive = unsafe { libc::kill(service, libc::SIGKILL) } == 0;
    assert!(during_the_upload, "the app was first: {}", lab.said());
    assert!(code.is_some() && alive && !began("asked"), "code {code:?}, alive: {alive}, asked: {}: {}", began("asked"), lab.said());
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

/// Another container waits for it. If it began while the app still runs, or an upload, two would write the same database.
#[cfg(target_os = "linux")]
#[test]
fn a_second_ctrl_c_gives_the_lock_back_only_once_everything_is_gone() {
    let lab = Lab::new();
    let lock = lab.dir.join("lock");
    let app = ["--interval-ms", "100", "--lock-file", lock.to_str().unwrap(), "--", "sh", "-c", "trap '' INT TERM; touch \"$STARTED\"; while :; do sleep 0.05; done"];
    let mut replicate = lab.starts(&app);
    let since = Instant::now();
    while !lab.app_started() {
        assert!(since.elapsed() < Duration::from_secs(20), "{}", lab.said());
        std::thread::sleep(Duration::from_millis(5));
    }
    lab.way.becomes(SILENT);
    Connection::open(lab.db()).unwrap().execute("INSERT INTO rows VALUES (0)", []).unwrap();
    lab.way.is_used();
    let first = gets(&replicate, libc::SIGINT);
    while !lab.said().contains("Press Ctrl-C again to end it now") {
        assert!(first.elapsed() < Duration::from_secs(5), "{}", lab.said());
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(litebucket_vfs::VolumeLock::try_acquire(&lock).unwrap().is_none(), "nobody has the lock: {}", lab.said());
    let second = gets(&replicate, libc::SIGINT);
    while litebucket_vfs::VolumeLock::try_acquire(&lock).unwrap().is_none() {
        assert!(second.elapsed() < Duration::from_secs(5), "{}", lab.said());
        std::thread::sleep(Duration::from_micros(200));
    }
    // A process that ends closes all its files at once.
    let still_open = std::fs::read_dir(format!("/proc/{}/fd", replicate.id())).map_or(0, |files| files.count());
    assert_eq!(ends_within(&mut replicate, 5), Some(130), "{}", lab.said());
    assert_eq!(still_open, 0, "the lock was free, and `replicate` still ran");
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
