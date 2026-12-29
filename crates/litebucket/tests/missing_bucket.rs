//! There's a typo in the name of the bucket. Whoever only reads must not create it: then it would be there, and empty, and nobody would find the
//! typo any more. Whoever writes creates it, because that is what a first start needs, and says so.
use std::process::{Command, Output};

use litebucket_vfs::rusqlite::Connection;

#[path = "support/small_s3.rs"]
mod small_s3;

const PREFIX: [&str; 2] = ["--prefix", "shop"];

struct Shell {
    bucket: Vec<(&'static str, String)>,
    objects: small_s3::Objects,
    dir: std::path::PathBuf,
}

impl Shell {
    fn new() -> Self {
        let (objects, bucket) = small_s3::start();
        let dir = std::env::temp_dir().join(format!("lb-no-bucket-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let app = Connection::open(dir.join("app.sqlite3")).unwrap();
        app.execute_batch("PRAGMA journal_mode = WAL; CREATE TABLE t (v); INSERT INTO t VALUES (1)").unwrap();
        Self { bucket, objects, dir }
    }
    fn run(&self, name: &str, args: &[&str]) -> (Output, String) {
        let mut command = Command::new(env!("CARGO_BIN_EXE_litebucket"));
        let output = command.args(args).envs(self.bucket.iter().cloned()).env("LITEBUCKET_BUCKET", name).current_dir(&self.dir).output().unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
        (output, stderr)
    }
    fn is_there(&self, name: &str) -> bool {
        self.objects.lock().unwrap().contains_key(&format!("{name}/"))
    }
}

impl Drop for Shell {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

#[test]
fn who_only_reads_gets_an_error_and_creates_nothing() {
    let shell = Shell::new();
    let with_prefix = |args: &[&'static str]| [&args[..1], &PREFIX, &args[1..]].concat();
    let mut commands: Vec<_> = [
        &["pull", "-o", "copy.sqlite3"][..], &["pull", "-o", "app.sqlite3", "--force"], &["pull", "-o", "copy.sqlite3", "--at", "-5m"], &["verify"],
        &["verify", "--deep"], &["sql", "SELECT 1"], &["repair"], &["compact"], &["inspect"], &["history"], &["watch-compact", "--once"],
    ]
    .map(with_prefix)
    .into();
    commands.extend([vec!["clone", "--from", "shop", "--to", "copy"], vec!["branch", "--from", "shop", "--to", "other"], vec!["diff", "--from", "shop", "--to", "other"]]);
    for (i, args) in commands.iter().enumerate() {
        for name in [format!("missing-{i}"), format!("missing-mute-{i}")] {
            let (output, stderr) = shell.run(&name, args);
            assert_eq!(output.status.code(), Some(1), "{args:?}: {stderr}");
            assert!(stderr.contains(&format!("there is no bucket '{name}'")), "{args:?} doesn't name it: {stderr}");
            assert!(!shell.is_there(&name), "{args:?} has created the bucket");
        }
    }
    assert!(!shell.dir.join("copy.sqlite3").exists());
    let app = Connection::open(shell.dir.join("app.sqlite3")).unwrap();
    assert_eq!(app.query_row("SELECT count(*) FROM t", [], |r| r.get::<_, i64>(0)), Ok(1), "`pull` wrote over it");
}

#[test]
fn who_writes_creates_it_and_says_so_once() {
    let shell = Shell::new();
    for (i, args) in [
        &["push", "--prefix", "shop", "app.sqlite3"][..],
        &["replicate", "--db", "app.sqlite3=shop", "--lock-file", "one", "--once"],
        &["replicate", "--db", "gone.sqlite3=shop", "--lock-file", "two", "--once"],
        &["sql", "--prefix", "shop", "--rw", "CREATE TABLE t (v)"],
        &["run", "--", "true"],
        &["doctor"],
    ]
    .iter()
    .enumerate()
    {
        for name in [format!("missing-{i}"), format!("missing-mute-{i}")] {
            let line = format!("[litebucket] there was no bucket '{name}', so LiteBucket has made one, and nothing is in it.");
            let (output, stderr) = shell.run(&name, args);
            assert!(output.status.success(), "{args:?}: {stderr}");
            assert_eq!((stderr.matches(&line).count(), shell.is_there(&name)), (1, true), "{args:?}: {stderr}");
            if args == &["doctor"] {
                for is_new in [true, false] {
                    let (output, stderr) = if is_new { (output.clone(), stderr.clone()) } else { shell.run(&name, args) };
                    let report: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
                    assert_eq!((&report["ok"], &report["bucket_created"]), (&true.into(), &is_new.into()), "{report}");
                    assert_eq!(stderr.contains(&line), is_new, "{stderr}");
                }
            }
        }
    }
}
