//! glibc gives threads that run at the same time a store for memory each, and keeps what they have freed there. `replicate` allows only a few of them.
#![cfg(all(target_os = "linux", target_env = "gnu"))]

use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use litebucket_vfs::rusqlite::Connection;

#[path = "support/small_s3.rs"]
mod small_s3;

/// Beside the first one, each of them begins at a multiple of 64 MB, and what it doesn't use yet is reserved right behind it.
fn stores_of(pid: u32) -> usize {
    const SIZE: u64 = 64 << 20;
    let maps = std::fs::read_to_string(format!("/proc/{pid}/maps")).unwrap();
    let parts: Vec<_> = maps.lines().map(|line| {
        let (from, rest) = line.split_once('-').unwrap();
        let (to, rest) = rest.split_once(' ').unwrap();
        (u64::from_str_radix(from, 16).unwrap(), u64::from_str_radix(to, 16).unwrap(), rest.starts_with("rw-p"))
    }).collect();
    parts.windows(2).filter(|two| two[0].0 % SIZE == 0 && two[0].2 && !two[1].2 && two[1].0 == two[0].1 && two[1].1 == two[0].0 + SIZE).count()
}

#[test]
fn replicate_keeps_little_freed_memory_unless_somebody_wants_it_otherwise() {
    let dir = std::env::temp_dir().join(format!("lb-stores-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    for i in 0..100 {
        Connection::open(dir.join(format!("t{i}.sqlite3"))).unwrap().execute_batch("PRAGMA journal_mode = WAL; CREATE TABLE t (v)").unwrap();
    }
    for (given, value) in [("NOTHING", ""), ("MALLOC_ARENA_MAX", "3"), ("GLIBC_TUNABLES", "glibc.malloc.arena_max=3")] {
        let (objects, bucket) = small_s3::start();
        let mut replicate = Command::new(env!("CARGO_BIN_EXE_litebucket"));
        replicate.args(["replicate", "--interval-ms", "50", "--tenants-dir"]).arg(&dir).envs(bucket).stdout(Stdio::null());
        let mut running = replicate.env_remove("MALLOC_ARENA_MAX").env_remove("GLIBC_TUNABLES").env(given, value).spawn().unwrap();
        let until = Instant::now() + Duration::from_secs(60);
        let uploaded = || objects.lock().unwrap().keys().filter(|key| key.contains("/ltx/")).count();
        while uploaded() < 100 && Instant::now() < until {
            std::thread::sleep(Duration::from_millis(20));
        }
        let (all, stores) = (uploaded(), stores_of(running.id()));
        running.kill().unwrap();
        running.wait().unwrap();
        assert!(all >= 100, "{given}: only {all} databases are uploaded");
        // Beside the first one, that's at most seven of ours, or two of the three that somebody wants.
        let most = if given == "NOTHING" { 7 } else { 2 };
        assert!((1..=most).contains(&stores), "{given}={value}: {stores} stores");
    }
    let _ = std::fs::remove_dir_all(&dir);
}
