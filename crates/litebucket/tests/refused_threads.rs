//! A container, a service or a user can have only so many threads. If the system refuses `litebucket replicate` one, the backup gets slower, and nothing else happens.
#![cfg(target_os = "linux")]

use std::os::unix::process::CommandExt;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use litebucket_vfs::rusqlite::Connection;

#[path = "support/small_s3.rs"]
mod small_s3;

const DATABASES: usize = 40;

/// From now on, this process gets no thread any more: its user has more than one already.
fn refuse_threads(pid: u32) {
    let none = libc::rlimit { rlim_cur: 1, rlim_max: 1 };
    // SAFETY: it only reads the limit that it gets.
    assert_eq!(unsafe { libc::prlimit(pid as i32, libc::RLIMIT_NPROC, &none, std::ptr::null_mut()) }, 0, "{}", std::io::Error::last_os_error());
}

fn is_root() -> bool {
    // SAFETY: it only asks.
    let is_root = unsafe { libc::geteuid() } == 0;
    if is_root {
        eprintln!("NOT TESTED: root always gets a thread");
    }
    is_root
}

fn rows_in_the_backup(bucket: &[(&'static str, String)], name: &str, copy: &std::path::Path) -> i64 {
    let mut pull = Command::new(env!("CARGO_BIN_EXE_litebucket"));
    let pull = pull.args(["pull", "--prefix", &format!("tenants/{name}"), "-o"]).arg(copy).envs(bucket.iter().cloned()).output().unwrap();
    assert!(pull.status.success(), "{}", String::from_utf8_lossy(&pull.stderr));
    Connection::open(copy).unwrap().query_row("SELECT count(*) FROM t", [], |r| r.get(0)).unwrap()
}

fn threads_of(pid: u32) -> usize {
    std::fs::read_dir(format!("/proc/{pid}/task")).map_or(0, Iterator::count)
}

#[test]
fn replicate_goes_on_without_new_threads_and_so_does_its_app() {
    goes_on("127.0.0.1", Duration::ZERO);
}

/// A bucket has a name in real life. Every new connection looks it up, and that takes a thread, too. After some quiet time, there are no connections and no such threads left.
#[test]
fn replicate_finds_its_bucket_without_new_threads() {
    goes_on("localhost", Duration::from_secs(22));
}

/// Each pass runs in a thread that Tokio gives back after 10 seconds without work, unless it's told otherwise. With a longer pause, each pass would need a new one.
#[test]
fn replicate_keeps_the_thread_of_its_passes_over_a_long_pause() {
    if is_root() {
        return;
    }
    let dir = std::env::temp_dir().join(format!("lb-pause-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let app = Connection::open(dir.join("t.sqlite3")).unwrap();
    app.execute_batch("PRAGMA journal_mode = WAL; CREATE TABLE t (v)").unwrap();
    let (objects, bucket) = small_s3::start();
    let mut replicate = Command::new(env!("CARGO_BIN_EXE_litebucket"));
    let mut running = replicate.args(["replicate", "--interval-ms", "10500", "--tenants-dir"]).arg(&dir).envs(bucket.clone()).stdout(Stdio::null()).spawn().unwrap();
    let until = Instant::now() + Duration::from_secs(90);
    while !objects.lock().unwrap().keys().any(|key| key.contains("/ltx/")) {
        assert!(Instant::now() < until, "the first upload");
        std::thread::sleep(Duration::from_millis(20));
    }
    refuse_threads(running.id());
    // The first row can still go up right after the first pass. Before the second one, there is a whole pause.
    for rows in 1..=2 {
        app.execute_batch("INSERT INTO t VALUES (1)").unwrap();
        let mut tries = 0;
        while rows_in_the_backup(&bucket, "t", &dir.join(format!("copy-{rows}-{tries}"))) < rows {
            tries += 1;
            assert!(running.try_wait().unwrap().is_none(), "row {rows}: litebucket has ended");
            assert!(Instant::now() < until, "row {rows} is not uploaded");
            std::thread::sleep(Duration::from_millis(300));
        }
    }
    let _ = (running.kill(), running.wait());
    let _ = std::fs::remove_dir_all(&dir);
}

fn goes_on(host: &str, quiet: Duration) {
    if is_root() {
        return;
    }
    let dir = std::env::temp_dir().join(format!("lb-refused-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let apps: Vec<_> = (0..DATABASES).map(|i| {
        let app = Connection::open(dir.join(format!("t{i}.sqlite3"))).unwrap();
        app.execute_batch("PRAGMA journal_mode = WAL; PRAGMA synchronous = OFF; CREATE TABLE t (v)").unwrap();
        app
    }).collect();
    let (objects, bucket) = small_s3::start();
    let bucket: Vec<_> = bucket.into_iter().map(|(name, value)| (name, value.replace("127.0.0.1", host))).collect();
    let mut replicate = Command::new(env!("CARGO_BIN_EXE_litebucket"));
    replicate.args(["replicate", "--interval-ms", "50", "--compact-every", "3", "--tenants-dir"]).arg(&dir).args(["--", "sleep", "600"]);
    let mut running = replicate.envs(bucket.clone()).stdout(Stdio::null()).process_group(0).spawn().unwrap();
    let until = Instant::now() + Duration::from_secs(60);
    while objects.lock().unwrap().keys().filter(|key| key.contains("/ltx/")).count() < DATABASES {
        assert!(Instant::now() < until, "the first uploads");
        std::thread::sleep(Duration::from_millis(20));
    }
    let its_app = || std::fs::read_to_string(format!("/proc/{0}/task/{0}/children", running.id())).unwrap_or_default().trim().to_string();
    let is_there = |pid: &str| std::fs::metadata(format!("/proc/{pid}/exe")).is_ok();
    // It starts its app after the first pass.
    while its_app().is_empty() {
        assert!(Instant::now() < until, "the app has not begun");
        std::thread::sleep(Duration::from_millis(20));
    }
    let app = its_app();
    std::thread::sleep(quiet);
    refuse_threads(running.id());
    let before = threads_of(running.id());
    // The first upload has a snapshot as well, for transaction 1. Its number is the last but one part of the name.
    let is_later = |name: &str| name.rsplit('-').nth(1).is_some_and(|txid| u64::from_str_radix(txid, 16).unwrap() > 1);
    let snapshots = |key: &String| key.split_once("/snapshots/").filter(|(_, name)| is_later(name)).map(|(database, _)| database.to_string());
    let cleaned_up = || objects.lock().unwrap().keys().filter_map(snapshots).collect::<std::collections::BTreeSet<_>>().len();
    // A cleanup is due after three commits, and after twenty more without a thread, a pass does it itself. Several rows can go up in one commit.
    let (began, mut rows) = (Instant::now(), 0);
    while cleaned_up() < DATABASES {
        assert!(began.elapsed() < Duration::from_secs(90), "only {} databases have had a cleanup after {rows} rows, and the others' backups only grow", cleaned_up());
        rows += 1;
        for app in &apps {
            app.execute_batch(&format!("INSERT INTO t VALUES ({rows})")).unwrap();
        }
        std::thread::sleep(Duration::from_millis(100));
        assert!(running.try_wait().unwrap().is_none(), "row {rows}: litebucket has ended");
    }
    let until = Instant::now() + Duration::from_secs(60);
    for (i, last) in [(0, DATABASES / 2), (DATABASES / 2, DATABASES)].map(|(from, to)| (from, to - 1)) {
        for i in [i, last] {
            let mut tries = 0;
            while rows_in_the_backup(&bucket, &format!("t{i}"), &dir.join(format!("copy-{i}-{tries}"))) < rows {
                tries += 1;
                assert!(Instant::now() < until, "t{i} is not uploaded");
                std::thread::sleep(Duration::from_millis(200));
            }
        }
    }
    assert!(running.try_wait().unwrap().is_none(), "litebucket has ended");
    assert!(threads_of(running.id()) <= before, "it got new threads after all, so this shows nothing");
    assert!(is_there(&app), "its app has ended");
    // SAFETY: a signal to the program that this test has started. It ends its app as well.
    unsafe { libc::kill(running.id() as i32, libc::SIGTERM) };
    running.wait().unwrap();
    assert!(!is_there(&app), "its app goes on after it");
    let _ = std::fs::remove_dir_all(&dir);
}
