//! A typo in a setting used to change what the program does without a word.
use std::process::Command;

use litebucket_vfs::rusqlite::Connection;

#[path = "support/small_s3.rs"]
mod small_s3;

#[test]
fn a_typo_in_a_setting_is_said_once_and_the_backup_goes_on() {
    let (objects, bucket) = small_s3::start();
    let dir = std::env::temp_dir().join(format!("lb-settings-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let app = Connection::open(dir.join("app.sqlite3")).unwrap();
    app.execute_batch("PRAGMA journal_mode = WAL; CREATE TABLE t (v)").unwrap();
    let mut command = Command::new(env!("CARGO_BIN_EXE_litebucket"));
    command.args(["replicate", "--db", "app.sqlite3=shop", "--lock-file", "lock", "--once"]).current_dir(&dir).envs(bucket);
    // `LITEBUCKET_VFS` is a switch that several apps have of their own.
    let output = command.envs([("LITEBUCKET_RETAIN_HOURS", "30d"), ("LITEBUCKET_ENCRYPT_KEY", "a secret"), ("LITEBUCKET_VFS", "1")]).output().unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    std::fs::remove_dir_all(&dir).unwrap();
    assert!(output.status.success(), "{stderr}");
    assert!(objects.lock().unwrap().keys().any(|key| key.starts_with("bucket/shop/ltx/")), "nothing was uploaded");
    let lines: Vec<_> = stderr.lines().filter(|line| line.starts_with("[litebucket] LITEBUCKET_")).collect();
    assert_eq!(
        lines,
        [
            "[litebucket] LITEBUCKET_ENCRYPT_KEY: there's no such setting, so it does nothing. Did you mean LITEBUCKET_ENCRYPTION_KEY?",
            "[litebucket] LITEBUCKET_RETAIN_HOURS is '30d', and that isn't a whole number. So it counts as not set: `replicate` keeps 168 hours, and \
             an app with its database in the bucket the last 32 commits",
        ],
    );
    assert!(!stderr.contains("a secret"), "{stderr}");
}
