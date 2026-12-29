//! `litebucket replicate --tenants-dir`: whatever happens to one tenant, the backups of the others stay new.
#![cfg(unix)]

use rusqlite::Connection;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::time::{Duration, Instant};

#[path = "support/small_s3.rs"]
mod small_s3;

const TENANTS: usize = 20;

struct Replicator(Child);

impl Drop for Replicator {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn file_of(dir: &Path, tenant: usize) -> PathBuf {
    dir.join("tenants").join(format!("t{tenant:02}.sqlite3"))
}

fn write(dir: &Path, tenant: usize) {
    let app = Connection::open(file_of(dir, tenant)).unwrap();
    app.busy_timeout(Duration::from_secs(10)).unwrap();
    app.execute_batch("PRAGMA journal_mode = WAL; CREATE TABLE IF NOT EXISTS t (x); INSERT INTO t VALUES (randomblob(100))").unwrap();
}

fn rows(file: &Path) -> i64 {
    Connection::open(file).unwrap().query_row("SELECT count(*) FROM t", [], |r| r.get(0)).unwrap()
}

/// Waits until nobody is left. Returns who still is after so many seconds.
fn still(secs: u64, mut left: Vec<usize>, is_done: impl Fn(usize) -> bool) -> Vec<usize> {
    let until = Instant::now() + Duration::from_secs(secs);
    loop {
        left.retain(|tenant| !is_done(*tenant));
        if left.is_empty() || Instant::now() >= until {
            return left;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// Whether the first tenant gets no answer, and whether it has asked for something meanwhile.
struct Silence(AtomicBool, AtomicBool);

fn a_bucket_that_can_be_silent(from_the_start: bool) -> (Arc<Silence>, small_s3::Objects, Vec<(&'static str, String)>) {
    let silence = Arc::new(Silence(AtomicBool::new(from_the_start), AtomicBool::new(false)));
    let its = Arc::clone(&silence);
    let (objects, bucket) = small_s3::start_with(move |path| {
        while its.0.load(SeqCst) && path.contains("live/t00/") {
            // Now and then, a thread of its own looks whether a backup can be restored. Only its turn keeps a thread that the others need.
            its.1.fetch_or(from_the_start || path.contains("/ltx/0000000000000002"), SeqCst);
            std::thread::sleep(Duration::from_millis(20));
        }
    });
    (silence, objects, bucket)
}

/// A bucket that doesn't answer for one of them, or whose answer takes very long: a large first upload is the same for the others. By its name, this tenant is the
/// first one, so with a fixed list for each thread, others would be behind it.
fn the_others_go_on(from_the_start: bool, no_more_threads: bool) {
    let dir = std::env::temp_dir().join(format!("lb-one-tenant-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(dir.join("tenants")).unwrap();
    (0..TENANTS).for_each(|tenant| write(&dir, tenant));
    let (silence, objects, bucket) = a_bucket_that_can_be_silent(from_the_start);
    let Silence(silent, asked) = &*silence;
    let program = || {
        let mut program = Command::new(env!("CARGO_BIN_EXE_litebucket"));
        program.envs(bucket.clone());
        program
    };
    let commits = |tenant: usize| {
        let part = format!("bucket/live/t{tenant:02}/ltx/");
        objects.lock().unwrap().keys().filter(|key| key.starts_with(&part)).count()
    };
    let log = dir.join("replicate.log");
    let mut replicator = program();
    replicator.args(["replicate", "--prefix-root", "live", "--interval-ms", "100", "--tenants-dir"]).arg(dir.join("tenants"));
    let mut replicator = Replicator(replicator.stdout(Stdio::null()).stderr(std::fs::File::create(&log).unwrap()).spawn().unwrap());
    let said = || std::fs::read_to_string(&log).unwrap();

    let others = || (1..TENANTS).collect::<Vec<_>>();
    let all = if from_the_start { others() } else { (0..TENANTS).collect() };
    assert_eq!(still(60, all, |tenant| commits(tenant) > 0), [], "no first backup: {}", said());
    silent.store(true, SeqCst);
    write(&dir, 0);
    assert_eq!(still(60, vec![0], |_| asked.load(SeqCst)), [], "it was never silent: {}", said());
    if no_more_threads {
        let none = libc::rlimit { rlim_cur: 1, rlim_max: 1 };
        // SAFETY: it only reads the limit that it gets.
        assert_eq!(unsafe { libc::prlimit(replicator.0.id() as i32, libc::RLIMIT_NPROC, &none, std::ptr::null_mut()) }, 0);
    }
    // A request waits for its answer for 30 s, and there is more than one try.
    for round in 1..=3 {
        let before: Vec<usize> = (0..TENANTS).map(commits).collect();
        others().into_iter().for_each(|tenant| write(&dir, tenant));
        let held_up = still(10, others(), |tenant| commits(tenant) > before[tenant]);
        assert_eq!(held_up, [], "these wait for the silent one, from the start: {from_the_start}, round {round}: {}", said());
    }
    // It gets its turn again, also with what was written while it was busy.
    write(&dir, 0);
    silent.store(false, SeqCst);
    // SAFETY: a signal to a child that has not been waited for.
    unsafe { libc::kill(replicator.0.id() as i32, libc::SIGTERM) };
    assert!(replicator.0.wait().unwrap().success(), "{}", said());
    for tenant in 0..TENANTS {
        let copy = dir.join(format!("copy-{tenant}"));
        let pull = program().args(["pull", "--prefix", &format!("live/t{tenant:02}"), "-o"]).arg(&copy).output().unwrap();
        assert!(pull.status.success(), "tenant {tenant}: {}", String::from_utf8_lossy(&pull.stderr));
        assert_eq!(rows(&copy), rows(&file_of(&dir, tenant)), "tenant {tenant}, from the start: {from_the_start}: {}", said());
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_tenant_whose_bucket_falls_silent_does_not_hold_up_the_others() {
    the_others_go_on(false, false);
}

#[test]
fn a_very_long_first_upload_does_not_hold_up_the_others() {
    the_others_go_on(true, false);
}

/// An app that we start ourselves would write before its backup has begun. So it waits for all of them, also for one that takes longer than a pass.
#[test]
fn an_app_starts_once_every_tenant_has_had_its_turn() {
    let dir = std::env::temp_dir().join(format!("lb-starts-an-app-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(dir.join("tenants")).unwrap();
    (0..3).for_each(|tenant| write(&dir, tenant));
    let (silence, objects, bucket) = a_bucket_that_can_be_silent(true);
    let Silence(silent, asked) = &*silence;
    let has_a_backup = |tenant: usize| objects.lock().unwrap().keys().any(|key| key.starts_with(&format!("bucket/live/t{tenant:02}/ltx/")));
    let (log, app) = (dir.join("replicate.log"), dir.join("the-app-has-started"));
    let mut replicator = Command::new(env!("CARGO_BIN_EXE_litebucket"));
    replicator.envs(bucket).args(["replicate", "--prefix-root", "live", "--tenants-dir"]).arg(dir.join("tenants")).args(["--", "touch"]).arg(&app);
    let mut replicator = Replicator(replicator.stdout(Stdio::null()).stderr(std::fs::File::create(&log).unwrap()).spawn().unwrap());
    let said = || std::fs::read_to_string(&log).unwrap();
    assert_eq!(still(60, vec![0, 1, 2], |tenant| if tenant == 0 { asked.load(SeqCst) } else { has_a_backup(tenant) }), [], "{}", said());
    std::thread::sleep(Duration::from_millis(2500));
    assert!(!app.exists(), "it didn't wait: {}", said());
    silent.store(false, SeqCst);
    assert_eq!(still(60, vec![0], |_| app.exists()), [], "it never started: {}", said());
    assert!(has_a_backup(0), "{}", said());
    assert!(replicator.0.wait().unwrap().success(), "{}", said());
    let _ = std::fs::remove_dir_all(&dir);
}

/// The others go on, so their passes are all good. But whoever is about to kill it has to hear that one of them isn't uploaded.
#[test]
fn at_a_stop_the_one_that_is_still_busy_counts() {
    let dir = std::env::temp_dir().join(format!("lb-still-busy-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(dir.join("tenants")).unwrap();
    (0..3).for_each(|tenant| write(&dir, tenant));
    let (silence, _objects, bucket) = a_bucket_that_can_be_silent(false);
    let Silence(silent, asked) = &*silence;
    let (log, app) = (dir.join("replicate.log"), dir.join("the-app-has-started"));
    let mut replicator = Command::new(env!("CARGO_BIN_EXE_litebucket"));
    replicator.envs(bucket).env("APP", &app).args(["replicate", "--interval-ms", "100", "--prefix-root", "live", "--tenants-dir"]).arg(dir.join("tenants"));
    // It takes its time to end, and meanwhile the uploads go on.
    replicator.args(["--", "sh", "-c", "trap 'sleep 9; exit 0' TERM; touch \"$APP\"; while :; do sleep 0.1; done"]);
    let mut replicator = Replicator(replicator.stdout(Stdio::null()).stderr(std::fs::File::create(&log).unwrap()).spawn().unwrap());
    let said = || std::fs::read_to_string(&log).unwrap();
    assert_eq!(still(60, vec![0], |_| app.exists()), [], "{}", said());
    silent.store(true, SeqCst);
    write(&dir, 0);
    assert_eq!(still(60, vec![0], |_| asked.load(SeqCst)), [], "it was never silent: {}", said());
    // SAFETY: a signal to a child that has not been waited for.
    unsafe { libc::kill(replicator.0.id() as i32, libc::SIGTERM) };
    assert_eq!(still(12, vec![0], |_| said().contains("asked to end 7 s ago, and the last time that everything was uploaded")), [], "{}", said());
    silent.store(false, SeqCst);
    assert!(replicator.0.wait().unwrap().success(), "{}", said());
    let _ = std::fs::remove_dir_all(&dir);
}

/// The app writes all the time, and each upload takes 1.5 s, so there's always one under way. But nothing is old, and a line about that would be a false alarm.
#[test]
fn at_a_stop_one_that_is_always_busy_is_no_alarm() {
    let dir = std::env::temp_dir().join(format!("lb-always-busy-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(dir.join("tenants")).unwrap();
    write(&dir, 0);
    // It keeps the database open, so each upload is one request.
    let writer = Connection::open(file_of(&dir, 0)).unwrap();
    writer.busy_timeout(Duration::from_secs(10)).unwrap();
    let (_, bucket) = small_s3::start_with(|path| if path.contains("/ltx/") { std::thread::sleep(Duration::from_millis(1500)) });
    let (log, app) = (dir.join("replicate.log"), dir.join("the-app-has-started"));
    let mut replicator = Command::new(env!("CARGO_BIN_EXE_litebucket"));
    replicator.envs(bucket).env("APP", &app).args(["replicate", "--interval-ms", "100", "--prefix-root", "live", "--tenants-dir"]).arg(dir.join("tenants"));
    replicator.args(["--", "sh", "-c", "trap 'sleep 8; exit 0' TERM; touch \"$APP\"; while :; do sleep 0.1; done"]);
    let mut replicator = Replicator(replicator.stdout(Stdio::null()).stderr(std::fs::File::create(&log).unwrap()).spawn().unwrap());
    let said = || std::fs::read_to_string(&log).unwrap();
    assert_eq!(still(60, vec![0], |_| app.exists()), [], "{}", said());
    let begin = Instant::now();
    let mut asked = false;
    let status = loop {
        writer.execute("INSERT INTO t VALUES (randomblob(100))", []).unwrap();
        std::thread::sleep(Duration::from_millis(50));
        if !asked && begin.elapsed() > Duration::from_secs(5) {
            // SAFETY: a signal to a child that has not been waited for.
            unsafe { libc::kill(replicator.0.id() as i32, libc::SIGTERM) };
            asked = true;
        }
        if let Some(status) = replicator.0.try_wait().unwrap() {
            break status;
        }
        assert!(begin.elapsed() < Duration::from_secs(60), "{}", said());
    };
    assert!(status.success() && !said().contains("asked to end 7 s ago"), "{}", said());
    let _ = std::fs::remove_dir_all(&dir);
}

/// Two servers with the same place, and the first upload of ours takes long. The program ends, as always when it has lost its place, and the backup is the other one's.
#[test]
fn a_server_that_loses_its_place_during_a_long_upload_leaves_the_backup_alone() {
    let dir = std::env::temp_dir().join(format!("lb-two-servers-{}", uuid::Uuid::new_v4()));
    let file = |server: &str| dir.join(server).join("app.sqlite3");
    for (server, rows) in [("ours", 3), ("theirs", 5)] {
        std::fs::create_dir_all(dir.join(server)).unwrap();
        let app = Connection::open(file(server)).unwrap();
        app.execute_batch("PRAGMA journal_mode = WAL; CREATE TABLE t (x)").unwrap();
        (0..rows).for_each(|_| assert_eq!(app.execute("INSERT INTO t VALUES (randomblob(100))", []).unwrap(), 1));
    }
    let (is_on_its_way, may_go) = (Arc::new(AtomicBool::new(false)), Arc::new(AtomicBool::new(false)));
    let (its_way, its_go) = (Arc::clone(&is_on_its_way), Arc::clone(&may_go));
    let (_, bucket) = small_s3::start_with(move |path| {
        if path.contains("live/app/ltx/0000000000000001") && !its_way.swap(true, SeqCst) {
            while !its_go.load(SeqCst) {
                std::thread::sleep(Duration::from_millis(10));
            }
        }
    });
    let program = |server: &str| {
        let mut program = Command::new(env!("CARGO_BIN_EXE_litebucket"));
        program.envs(bucket.clone()).args(["replicate", "--interval-ms", "100", "--db"]).arg(format!("{}=live/app", file(server).display()));
        program
    };
    let log = dir.join("ours.log");
    let ours = program("ours").stdout(Stdio::null()).stderr(std::fs::File::create(&log).unwrap()).spawn().unwrap();
    let mut ours = Replicator(ours);
    let said = || std::fs::read_to_string(&log).unwrap();
    assert_eq!(still(60, vec![0], |_| is_on_its_way.load(SeqCst)), [], "{}", said());
    // Longer than a pass waits for it.
    std::thread::sleep(Duration::from_millis(1500));
    let theirs = program("theirs").arg("--once").output().unwrap();
    assert!(theirs.status.success(), "{}", String::from_utf8_lossy(&theirs.stderr));
    may_go.store(true, SeqCst);
    assert_eq!(ours.0.wait().unwrap().code(), Some(1), "{}", said());
    assert!(said().contains("SPLIT-BRAIN FENCED"), "{}", said());
    let copy = dir.join("copy");
    let pull = Command::new(env!("CARGO_BIN_EXE_litebucket")).envs(bucket.clone()).args(["pull", "--prefix", "live/app", "-o"]).arg(&copy).output().unwrap();
    assert!(pull.status.success(), "{}", String::from_utf8_lossy(&pull.stderr));
    assert_eq!(rows(&copy), 5, "{}", said());
    let _ = std::fs::remove_dir_all(&dir);
}

/// The one that is silent has a thread since an earlier pass, and the system gives us no other one.
#[test]
fn without_new_threads_the_others_go_on_too() {
    // SAFETY: it only asks.
    if unsafe { libc::geteuid() } == 0 {
        eprintln!("NOT TESTED: root always gets a thread");
        return;
    }
    the_others_go_on(false, true);
}
