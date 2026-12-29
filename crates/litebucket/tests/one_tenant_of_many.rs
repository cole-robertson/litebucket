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

/// A bucket that doesn't answer for one of them, or whose answer takes very long: a large first upload is the same for the others. By its name, this tenant is the
/// first one, so with a fixed list for each thread, others would be behind it.
fn the_others_go_on(from_the_start: bool) {
    let dir = std::env::temp_dir().join(format!("lb-one-tenant-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(dir.join("tenants")).unwrap();
    (0..TENANTS).for_each(|tenant| write(&dir, tenant));
    let (silent, asked) = (Arc::new(AtomicBool::new(from_the_start)), Arc::new(AtomicBool::new(false)));
    let (its_silent, its_asked) = (Arc::clone(&silent), Arc::clone(&asked));
    let (objects, bucket) = small_s3::start_with(move |path| {
        while its_silent.load(SeqCst) && path.contains("live/t00/") {
            its_asked.store(true, SeqCst);
            std::thread::sleep(Duration::from_millis(20));
        }
    });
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
    the_others_go_on(false);
}

#[test]
fn a_very_long_first_upload_does_not_hold_up_the_others() {
    the_others_go_on(true);
}
