//! Ctrl-C, `kill` and a closed terminal for a command that takes the write lease of a database.
#![cfg(unix)]

use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use litebucket_vfs::rusqlite::Connection;

#[path = "support/small_s3.rs"]
mod small_s3;

const LOCK: &str = "bucket/app/write_lock.json";

/// An app has the lease, and the command waits for it. If it is stopped, its wish is gone, too: otherwise the app would give the lease to nobody. If
/// whoever started it has switched the signal off, as `nohup` does, or a script with `&`, it goes on.
#[test]
fn a_command_that_is_stopped_leaves_nothing_behind() {
    let dir = std::env::temp_dir().join(format!("stopped-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let file = dir.join("app.sqlite3");
    Connection::open(&file).unwrap().execute_batch("CREATE TABLE t(v); INSERT INTO t VALUES(1)").unwrap();
    for signal in [libc::SIGINT, libc::SIGTERM, libc::SIGHUP] {
        for ignored in [false, true] {
            let (objects, bucket) = small_s3::start();
            let litebucket = |args: &[&str]| {
                let mut command = Command::new(env!("CARGO_BIN_EXE_litebucket"));
                command.args(args).envs(bucket.iter().map(|(k, v)| (k, v))).current_dir(&dir).stdout(Stdio::null()).stderr(Stdio::piped());
                command
            };
            assert!(litebucket(&["push", "--prefix", "app", file.to_str().unwrap()]).status().unwrap().success());
            let put = |lease: serde_json::Value| {
                let etag = format!("\"{}\"", lease["epoch"]);
                objects.lock().unwrap().insert(LOCK.into(), (serde_json::to_vec(&lease).unwrap(), etag));
            };
            let lease = || serde_json::from_slice::<serde_json::Value>(&objects.lock().unwrap()[LOCK].0).unwrap();
            let in_a_minute = chrono::Utc::now().timestamp_millis() + 60_000;
            put(serde_json::json!({"owner": "app 1", "epoch": 1_000, "expires_at_ms": in_a_minute}));
            let mut command = litebucket(&["restore", "--prefix", "app", "--txid", "1"]);
            // Whatever started this test may have switched them off itself.
            unsafe {
                command.pre_exec(move || {
                    libc::signal(signal, if ignored { libc::SIG_IGN } else { libc::SIG_DFL });
                    Ok(())
                });
            }
            let mut command = command.spawn().unwrap();
            let began = Instant::now();
            while lease()["yield_to"].is_null() {
                assert!(began.elapsed() < Duration::from_secs(8), "it never asks for the lease");
                std::thread::sleep(Duration::from_millis(5));
            }
            assert_eq!(unsafe { libc::kill(command.id() as libc::pid_t, signal) }, 0);
            if ignored {
                std::thread::sleep(Duration::from_millis(300));
                assert!(command.try_wait().unwrap().is_none() && !lease()["yield_to"].is_null(), "signal {signal}: it doesn't go on");
                put(serde_json::json!({"owner": "", "epoch": 1_001, "expires_at_ms": 0}));
            }
            let out = command.wait_with_output().unwrap();
            let said = String::from_utf8_lossy(&out.stderr);
            assert_eq!((out.status.success(), out.status.signal()), (ignored, (!ignored).then_some(signal)), "signal {signal}: {said}");
            assert!(began.elapsed() < Duration::from_secs(8), "signal {signal}: {:?}", began.elapsed());
            let owner = if ignored { "" } else { "app 1" };
            assert_eq!((lease()["owner"].as_str().unwrap(), lease()["yield_to"].is_null()), (owner, true), "signal {signal}: {said}");
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
}
