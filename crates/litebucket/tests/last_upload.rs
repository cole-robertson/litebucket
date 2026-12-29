//! The last upload before `replicate` ends has several pieces to do, and the app goes on meanwhile. If `replicate` ends with 0, every row is in the backup that was committed before.
#![cfg(unix)]

use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use litebucket_vfs::rusqlite::Connection;

#[path = "support/small_s3.rs"]
mod small_s3;

struct Rig {
    dir: PathBuf,
    env: Vec<(&'static str, String)>,
    bucket: small_s3::Objects,
    app: Connection,
}

impl Rig {
    fn new() -> Self {
        let dir = std::env::temp_dir().join(format!("lb-last-upload-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&dir).unwrap();
        let (bucket, env) = small_s3::start();
        let app = Connection::open(dir.join("app")).unwrap();
        app.busy_timeout(Duration::from_secs(20)).unwrap();
        app.execute_batch("PRAGMA journal_mode = WAL; PRAGMA synchronous = OFF; PRAGMA wal_autocheckpoint = 0; CREATE TABLE t (x, b); INSERT INTO t VALUES ('first', '')").unwrap();
        Self { dir, env, bucket, app }
    }

    fn litebucket(&self, args: &[&str]) -> Command {
        let mut litebucket = Command::new(env!("CARGO_BIN_EXE_litebucket"));
        litebucket.envs(self.env.iter().map(|(name, value)| (name, value))).args(args).stdout(Stdio::null()).stderr(Stdio::null());
        litebucket
    }

    fn replicate(&self, option: &[&str]) -> Child {
        self.litebucket(&["replicate"]).args(option).arg("--db").arg(format!("{}=app", self.dir.join("app").display())).spawn().unwrap()
    }

    fn commits(&self) -> usize {
        self.bucket.lock().unwrap().keys().filter(|key| key.starts_with("bucket/app/ltx/")).count()
    }

    /// 150 MB of the WAL, so five pieces.
    fn import(&self) {
        self.app.execute_batch("WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 200) INSERT INTO t SELECT i, zeroblob(3500) FROM n").unwrap();
        for _ in 0..190 {
            self.app.execute_batch("INSERT INTO t SELECT x, b FROM t WHERE x <> 'first' LIMIT 200").unwrap();
        }
    }

    /// Waits for the next piece. While the bucket holds back the one after it, the app does this.
    fn while_the_one_after_is_on_its_way(&self, replicate: &mut Child, pieces: usize, sql: &str) {
        while self.commits() < pieces {
            if replicate.try_wait().unwrap().is_some() {
                return;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        let _nobody_else = self.bucket.lock().unwrap();
        std::thread::sleep(Duration::from_millis(700));
        self.app.execute_batch(sql).unwrap();
    }

    fn rows(&self, file: &str) -> i64 {
        Connection::open(self.dir.join(file)).unwrap().query_row("SELECT count(*) FROM t WHERE x <> 'since'", [], |r| r.get(0)).unwrap()
    }
}

impl Drop for Rig {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn ends_with_everything(how: &str) {
    let rig = Rig::new();
    let mut replicate = rig.replicate(if how == "--once" { &["--once"] } else { &["--interval-ms", "600000"] });
    if how == "--once" {
        assert!(replicate.wait().unwrap().success());
    }
    while rig.commits() == 0 {
        std::thread::sleep(Duration::from_millis(5));
    }
    std::thread::sleep(Duration::from_millis(300));
    let (before, began) = (rig.commits(), std::time::Instant::now());
    rig.import();
    if how == "--once" {
        replicate = rig.replicate(&["--once"]);
    } else {
        assert!(Command::new("kill").arg(replicate.id().to_string()).status().unwrap().success());
    }
    rig.while_the_one_after_is_on_its_way(&mut replicate, before + 1, "PRAGMA wal_checkpoint(PASSIVE)");
    for pieces in 2..5 {
        rig.while_the_one_after_is_on_its_way(&mut replicate, before + pieces, "INSERT INTO t VALUES ('since', '')");
    }
    assert_eq!(replicate.wait().unwrap().code(), Some(0), "{how}, {:?}", began.elapsed());
    assert!(rig.litebucket(&["pull", "--prefix", "app", "-o"]).arg(rig.dir.join("copy")).status().unwrap().success());
    assert_eq!(rig.rows("copy"), rig.rows("app"), "{how}");
}

#[test]
fn a_stop_ends_with_every_row_from_before_it() {
    ends_with_everything("SIGTERM");
}

#[test]
fn replicate_once_ends_with_every_row_from_before_it() {
    ends_with_everything("--once");
}
