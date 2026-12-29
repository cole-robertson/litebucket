//! An option that a command doesn't have used to be passed over without a word: `push --dry-run` uploaded.
use std::process::Command;

use litebucket_vfs::rusqlite::Connection;

#[path = "support/small_s3.rs"]
mod small_s3;

#[test]
fn nothing_is_done_with_an_option_that_does_not_exist() {
    let (objects, bucket) = small_s3::start();
    let dir = std::env::temp_dir().join(format!("lb-options-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    Connection::open(dir.join("app.sqlite3")).unwrap().execute_batch("PRAGMA journal_mode = WAL; CREATE TABLE t (v)").unwrap();
    let run = |args: &[&str]| {
        let mut command = Command::new(env!("CARGO_BIN_EXE_litebucket"));
        let output = command.args(args).envs(bucket.iter().cloned()).current_dir(&dir).output().unwrap();
        (output.status.code(), String::from_utf8(output.stderr).unwrap(), String::from_utf8(output.stdout).unwrap())
    };
    let count = || objects.lock().unwrap().len();

    // An app reads stdout, and mustn't take an error for a result.
    let (code, stderr, stdout) = run(&["push", "--prefix", "shop", "app.sqlite3", "--dry-run"]);
    assert_eq!((code, count(), stdout.as_str()), (Some(2), 0, ""), "{stderr}");
    assert!(stderr.contains("error: `push` has no option --dry-run. It has --force, ") && stderr.ends_with("Nothing was done\n"), "{stderr}");

    assert_eq!(run(&["push", "--prefix", "shop", "app.sqlite3"]).0, Some(0));
    let before = count();
    for args in [&["pull", "--prefix", "shop", "-o", "new.sqlite3", "--time=-1h"][..], &["compact", "--prefix", "shop", "--retain-hours", "30d"], &["shred", "--prefix", "shop", "--yes", "--dry-run"]] {
        let (code, stderr, stdout) = run(args);
        assert_eq!((code, count(), stdout.as_str()), (Some(2), before, ""), "{args:?}: {stderr}");
    }
    assert!(!dir.join("new.sqlite3").exists());
    // It used to compact.
    let (code, stderr, stdout) = run(&["compact", "--prefix", "shop", "--help"]);
    assert!(code == Some(0) && stderr.contains("litebucket compact ") && !stdout.contains("manifest"), "{stderr}{stdout}");

    // A service goes on: it may have run with this typo for months.
    let (code, stderr, _) = run(&["replicate", "--db", "app.sqlite3=other", "--lock-file", "lock", "--once", "--retain-hour", "720"]);
    let line = "[litebucket] `replicate` has no option --retain-hour. It has --checkpoint-pages, ";
    assert!(code == Some(0) && stderr.matches(line).count() == 1 && stderr.contains(". It goes on without it\n"), "{stderr}");
    assert!(objects.lock().unwrap().keys().any(|key| key.starts_with("bucket/other/ltx/")), "nothing was uploaded");
    std::fs::remove_dir_all(&dir).unwrap();
}
