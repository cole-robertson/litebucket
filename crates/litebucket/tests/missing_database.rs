//! There's a typo in the name of the database. That used to look like a backup which is gone: `pull` said "empty", and a new server started with
//! nothing.
use std::fs::File;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use litebucket_vfs::rusqlite::Connection;

#[path = "support/small_s3.rs"]
mod small_s3;

struct Shell {
    bucket: Vec<(&'static str, String)>,
    objects: small_s3::Objects,
    dir: PathBuf,
}

impl Shell {
    /// With a database of three rows, in the bucket under each of these names.
    fn with(names: &[&str]) -> Self {
        let (objects, bucket) = small_s3::start();
        let dir = std::env::temp_dir().join(format!("lb-no-database-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let shell = Self { bucket, objects, dir };
        let app = Connection::open(shell.dir.join("old.sqlite3")).unwrap();
        app.execute_batch("CREATE TABLE t (v); INSERT INTO t VALUES (1), (2), (3)").unwrap();
        drop(app);
        for name in names {
            assert_eq!(shell.run(&["push", "--prefix", name, "old.sqlite3"]).0, Some(0));
        }
        shell
    }
    /// Its exit code, and what it says.
    fn run(&self, args: &[&str]) -> (Option<i32>, String) {
        let mut command = Command::new(env!("CARGO_BIN_EXE_litebucket"));
        let output = command.args(args).envs(self.bucket.iter().cloned()).current_dir(&self.dir).output().unwrap();
        (output.status.code(), String::from_utf8(output.stderr).unwrap())
    }
    fn rows(&self, file: &str) -> i64 {
        Connection::open(self.dir.join(file)).unwrap().query_row("SELECT count(*) FROM t", [], |r| r.get(0)).unwrap()
    }
}

impl Drop for Shell {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

#[test]
fn whoever_needs_a_database_hears_that_its_name_is_wrong() {
    let shell = Shell::with(&["shop/primary"]);
    let before = shell.objects.lock().unwrap().len();
    let with_name = |args: &[&'static str]| [&args[..1], &["--prefix", "shop/primry"], &args[1..]].concat();
    let mut commands: Vec<_> = [
        &["pull", "-o", "new.sqlite3"][..], &["pull", "-o", "old.sqlite3", "--force"], &["pull", "-o", "new.sqlite3", "--at", "-5m"], &["verify"],
        &["verify", "--deep"], &["sql", "SELECT 1"], &["repair"], &["compact"], &["inspect"], &["history"], &["restore", "--at", "-5m"],
    ]
    .map(with_name)
    .into();
    commands.extend([
        vec!["clone", "--from", "shop/primry", "--to", "copy"],
        vec!["branch", "--from", "shop/primry", "--to", "other"],
        vec!["diff", "--from", "shop/primary", "--to", "shop/primry"],
    ]);
    for args in commands {
        let (code, stderr) = shell.run(&args);
        assert_eq!(code, Some(1), "{args:?}: {stderr}");
        assert!(stderr.contains("there's no database 'shop/primry' in the bucket 'bucket'. Did you mean 'shop/primary'?"), "{args:?}: {stderr}");
    }
    assert_eq!((shell.objects.lock().unwrap().len(), shell.rows("old.sqlite3")), (before, 3), "something was changed");
    assert!(!shell.dir.join("new.sqlite3").exists());
}

#[test]
fn only_databases_that_are_there_are_named() {
    let shell = Shell::with(&["shop/primary", "shop/queue", "litebucket/production", "tenants/acme", "tenants/acme-2"]);
    shell.objects.lock().unwrap().insert("bucket/shops/picture.png".into(), (vec![1], "\"1\"".into()));
    for (typed, there) in [
        ("Shop/Primary", "Did you mean 'shop/primary'?"),
        ("'shop/primary'", "Did you mean 'shop/primary'?"),
        ("litebucket://shop/primary", "Did you mean 'shop/primary'?"),
        ("shop/primary/main", "Did you mean 'shop/primary'?"),
        ("shop", "Did you mean 'shop/primary' or 'shop/queue'?"),
        ("production", "Did you mean 'litebucket/production'?"),
        ("tenants/acmee", "Did you mean 'tenants/acme'?"),
        ("tenants/zebra", "Check the name, and the bucket"),
        ("picture", "Check the name, and the bucket"),
    ] {
        let (code, stderr) = shell.run(&["history", "--prefix", typed]);
        assert!(code == Some(1) && stderr.contains(&format!("in the bucket 'bucket'. {there}")), "{typed}: {stderr}");
    }
}

#[test]
fn a_new_server_says_that_it_begins_without_a_backup() {
    let start = |shell: &Shell, name: &str| {
        let empty = shell.dir.join("empty.sqlite3");
        Connection::open(&empty).unwrap().execute_batch("PRAGMA journal_mode = WAL; CREATE TABLE IF NOT EXISTS t (v)").unwrap();
        let app = "[ -e app.sqlite3 ] || cp empty.sqlite3 app.sqlite3"; // makes its database if there's none
        let (code, stderr) = shell.run(&["replicate", "--db", &format!("app.sqlite3={name}"), "--lock-file", "lock", "--", "sh", "-c", app]);
        assert_eq!(code, Some(0), "{stderr}");
        stderr.lines().filter(|line| line.starts_with("[litebucket] there's no backup")).map(str::to_string).collect::<Vec<_>>()
    };
    let shell = Shell::with(&["other"]);
    let calm = "[litebucket] there's no backup 'shop' in the bucket 'bucket' yet, so your app starts with an empty database. If there should be one, \
                stop the app and check the name and the bucket";
    assert_eq!(start(&shell, "shop"), [calm]);

    // With a typo, and then what the line says.
    let shell = Shell::with(&["shop"]);
    let lines = start(&shell, "shopp");
    assert!(lines.len() == 1 && lines[0].contains("in the bucket 'bucket', but there is 'shop'. Your app now starts with an empty database."), "{lines:?}");
    assert_eq!(shell.rows("app.sqlite3"), 0);
    std::fs::rename(shell.dir.join("app.sqlite3"), shell.dir.join("away.sqlite3")).unwrap();
    for end in ["-wal", "-shm"] {
        let _ = std::fs::rename(shell.dir.join(format!("app.sqlite3{end}")), shell.dir.join(format!("away.sqlite3{end}")));
    }
    assert_eq!(start(&shell, "shop"), [""; 0]);
    assert_eq!(shell.rows("app.sqlite3"), 3, "the backup didn't come back");
}

/// The bucket says that there's no backup, and then falls silent. A similar name is only a hint, so the app doesn't wait long for it: 3 s, also with several
/// databases. Without a limit, it would be 30 s, and with one for each of the six 18 s.
#[test]
fn a_silent_bucket_does_not_keep_the_app_from_its_start() {
    for (silent, databases) in [("all", 1), ("begun", 1), ("folders", 6)] {
        let shell = Shell::with(&["shop"]);
        shell.objects.lock().unwrap().insert("silent".into(), (silent.into(), String::new()));
        let mut command = Command::new(env!("CARGO_BIN_EXE_litebucket"));
        command.arg("replicate").args((0..databases).map(|n| format!("--db=app{n}.sqlite3=shopp{n}")));
        command.args(["--lock-file", "lock", "--", "sh", "-c", "touch started; exec sleep 5"]).envs(shell.bucket.iter().cloned()).current_dir(&shell.dir);
        let (began, said) = (Instant::now(), shell.dir.join("stderr"));
        let mut replicate = command.stdin(Stdio::null()).stdout(Stdio::null()).stderr(File::create(&said).unwrap()).spawn().unwrap();
        while !shell.dir.join("started").exists() && began.elapsed() < Duration::from_secs(15) {
            std::thread::sleep(Duration::from_millis(10));
        }
        let has_started = shell.dir.join("started").exists();
        replicate.kill().unwrap();
        replicate.wait().unwrap();
        let said = std::fs::read_to_string(said).unwrap();
        assert!(has_started, "{silent}: the app still waits: {said}");
        let lines = said.matches("' in the bucket 'bucket' yet, so your app starts with an empty database.").count();
        assert_eq!(lines, databases, "{silent}: {said}");
    }
}

/// The name of another bucket in the endpoint. If `bucket` is an object in there, `doctor` can create, read and delete, and it said "ok". But nothing
/// else works without the list.
#[test]
fn doctor_notices_that_the_bucket_cannot_be_listed() {
    let mut shell = Shell::with(&[]);
    assert_eq!(shell.run(&["doctor"]).0, Some(0));
    shell.objects.lock().unwrap().insert("other/bucket".into(), (Vec::new(), "\"1\"".into()));
    shell.bucket.iter_mut().filter(|(name, _)| *name == "AWS_ENDPOINT_URL").for_each(|(_, url)| url.push_str("/other"));
    let output = Command::new(env!("CARGO_BIN_EXE_litebucket")).arg("doctor").envs(shell.bucket.iter().cloned()).output().unwrap();
    let report: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!((output.status.code(), &report["ok"], &report["range_read_ok"], &report["list_ok"]), (Some(1), &false.into(), &true.into(), &false.into()), "{report}");
    assert!(report["error"].as_str().unwrap().contains("no bucket 'bucket'") && report["error"].as_str().unwrap().contains("Does '/other' belong into the endpoint?"), "{report}");
}
