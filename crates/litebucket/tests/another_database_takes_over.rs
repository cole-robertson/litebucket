//! A server starts `replicate` under a name that has a backup already, and its file isn't smaller. If it's another database, stderr says so, with the
//! command for the old one. If it's a copy of this backup, nothing is said.

use std::path::{Path, PathBuf};
use std::process::Command;

use litebucket_vfs::rusqlite::Connection;

#[path = "support/small_s3.rs"]
mod small_s3;

struct Rig {
    dir: PathBuf,
    env: Vec<(&'static str, String)>,
    bucket: small_s3::Objects,
}

impl Rig {
    /// A backup with a few commits, of a database that nobody has any more.
    fn new(pages_in_a_piece: &str) -> Self {
        let rig = Self::empty(pages_in_a_piece);
        let first = rig.database("first");
        for n in 0..3 {
            write(&first, n);
            rig.replicate("first");
        }
        rig
    }

    fn empty(pages_in_a_piece: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("lb-another-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&dir).unwrap();
        let (bucket, mut env) = small_s3::start();
        env.push(("LITEBUCKET_SNAPSHOT_CHUNK_PAGES", pages_in_a_piece.into()));
        Self { dir, env, bucket }
    }

    fn database(&self, name: &str) -> Connection {
        let db = Connection::open(self.dir.join(name)).unwrap();
        db.execute_batch(
            "PRAGMA journal_mode = WAL; PRAGMA synchronous = OFF; CREATE TABLE IF NOT EXISTS t (id INTEGER PRIMARY KEY, v);
             INSERT OR IGNORE INTO t WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 600) SELECT i, hex(randomblob(500)) FROM n",
        )
        .unwrap();
        db
    }

    fn litebucket(&self) -> Command {
        let mut litebucket = Command::new(env!("CARGO_BIN_EXE_litebucket"));
        litebucket.envs(self.env.iter().map(|(name, value)| (name, value)));
        litebucket
    }

    /// Until everything is uploaded. What it has said on stderr, without its log.
    fn replicate(&self, name: &str) -> String {
        self.replicate_with(name, &[])
    }

    fn replicate_with(&self, name: &str, options: &[&str]) -> String {
        let out = self.litebucket().args(["replicate", "--once"]).args(options).arg("--db").arg(format!("{}=app", self.dir.join(name).display())).output().unwrap();
        let said = String::from_utf8_lossy(&out.stderr);
        assert!(out.status.success(), "{said}");
        said.lines().filter(|line| line.starts_with("[litebucket]")).map(|line| format!("{line}\n")).collect()
    }

    fn pull(&self, name: &str) {
        let out = self.litebucket().args(["pull", "--prefix", "app", "-o"]).arg(self.dir.join(name)).output().unwrap();
        assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    }
}

impl Drop for Rig {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn write(db: &Connection, n: i64) {
    db.execute("UPDATE t SET v = hex(randomblob(500)) WHERE id BETWEEN ?1 * 20 + 1 AND ?1 * 20 + 8", [n]).unwrap();
}

fn rows(file: &Path) -> Vec<(i64, String)> {
    let db = Connection::open(file).unwrap();
    db.prepare("SELECT id, v FROM t ORDER BY id").unwrap().query_map([], |r| Ok((r.get(0)?, r.get(1)?))).unwrap().map(Result::unwrap).collect()
}

/// It fits into one piece, or it goes up in pieces.
const SIZES: [&str; 2] = ["4096", "80"];

#[test]
fn another_database_is_named_with_the_command_for_the_old_one() {
    for size in SIZES {
        let rig = Rig::new(size);
        rig.database("second");
        let (from, said) = (chrono::Utc::now(), rig.replicate_with("second", &["--retain-hours", "5"]));
        let path = rig.dir.join("second");
        let begins = format!("[litebucket] app: THIS BACKUP IS BEING REPLACED by '{}', which looks like another database: most pages that the backup's last commits wrote (the newest at 20", path.display());
        assert!(said.starts_with(&begins) && said.lines().count() == 1, "{size}: {said}");
        assert!(said.contains(") are different in it. If that is wrong, stop the app. Until 20"), "{size}: {said}");
        let until = said.split_once("Until ").unwrap().1.split_once(" UTC").unwrap().0;
        let until = chrono::NaiveDateTime::parse_from_str(until, "%Y-%m-%d %H:%M").unwrap().and_utc();
        assert_eq!((until - from + chrono::TimeDelta::minutes(1)).num_hours(), 5, "{size}: {said}");
        // As somebody types it in.
        let (_, command) = said.trim().rsplit_once(": ").unwrap();
        let bin = Path::new(env!("CARGO_BIN_EXE_litebucket")).parent().unwrap();
        let path_with_it = format!("{}:{}", bin.display(), std::env::var("PATH").unwrap());
        let out = Command::new("sh").args(["-c", command]).envs(rig.env.iter().map(|(name, value)| (name, value))).env("PATH", path_with_it).output().unwrap();
        assert!(out.status.success(), "{command}: {}", String::from_utf8_lossy(&out.stderr));
        assert!(rows(&rig.dir.join("second.txid-3")) == rows(&rig.dir.join("first")), "{size}: {command}");
        // Only once, also if it loses its position now.
        write(&rig.database("second"), 5);
        assert_eq!(rig.replicate("second"), "", "{size}");
        write(&rig.database("second"), 6);
        std::fs::remove_file(rig.dir.join("second-litebucket-pos.json")).unwrap();
        assert_eq!(rig.replicate("second"), "", "{size}, and the position is lost");
    }
}

#[test]
fn a_copy_of_the_backup_is_no_other_database() {
    for size in SIZES {
        for changes in [0, 1, 10, 600] {
            let rig = Rig::new(size);
            rig.pull("copy");
            let copy = rig.database("copy");
            if changes == 600 {
                // Four of five pages are new.
                copy.execute("UPDATE t SET v = hex(randomblob(500)) WHERE (id - 1) % 20 < 16", []).unwrap();
            } else {
                (5..5 + changes).for_each(|n| write(&copy, n));
            }
            // Whoever copies only the database has no position.
            let _ = std::fs::remove_file(rig.dir.join("copy-litebucket-pos.json"));
            assert_eq!(rig.replicate("copy"), "", "{size}, {changes} changes");
            // Nor has whoever has lost it.
            write(&copy, 14);
            std::fs::remove_file(rig.dir.join("copy-litebucket-pos.json")).unwrap();
            assert_eq!(rig.replicate("copy"), "", "{size}, {changes} changes, and the position is lost");
        }
    }
}

/// Then nobody knows, and the upload is through anyway.
#[test]
fn if_the_old_one_cannot_be_read_nothing_is_said() {
    let rig = Rig::new("4096");
    // So many that the first commit isn't one of the last ones any more. It's only read to see whether the quiet pages are there.
    for n in 3..15 {
        write(&rig.database("first"), n);
        rig.replicate("first");
    }
    rig.bucket.lock().unwrap().get_mut("bucket/app/ltx/0000000000000001.ltx").unwrap().0 = b"unreadable".to_vec();
    rig.database("second");
    assert_eq!(rig.replicate("second"), "");
}

/// Somebody stops the app and puts another file in the place of its own, while `replicate` runs. It goes on being backed up, and one line says that all of it goes up once. `replicate` has
/// seen that it's another file, so the line from a start, which only guesses, doesn't come as well.
#[test]
fn a_file_put_in_place_is_named_once() {
    for is_another in [false, true] {
        let rig = Rig::empty("4096");
        let (file, new, said) = (rig.dir.join("app"), rig.dir.join("new"), rig.dir.join("said"));
        let commits = || rig.bucket.lock().unwrap().keys().filter(|key| key.starts_with("bucket/app/ltx/")).count();
        let until = |what: &str, is_so: &dyn Fn() -> bool| {
            let begin = std::time::Instant::now();
            while !is_so() {
                assert!(begin.elapsed().as_secs() < 60, "another one: {is_another}, {what}: {}", std::fs::read_to_string(&said).unwrap());
                std::thread::sleep(std::time::Duration::from_millis(20));
            }
        };
        let app = rig.database("app");
        let mut replicate = rig.litebucket();
        replicate.args(["replicate", "--interval-ms", "50", "--db"]).arg(format!("{}=app", file.display()));
        let mut replicate = replicate.stdout(std::process::Stdio::null()).stderr(std::fs::File::create(&said).unwrap()).spawn().unwrap();
        for n in 0..3 {
            write(&app, n);
            until("a commit", &|| commits() > n as usize);
        }
        if is_another {
            rig.database("new").execute_batch("PRAGMA journal_mode = DELETE").unwrap();
        } else {
            app.backup("main", &new, None::<fn(litebucket_vfs::rusqlite::backup::Progress)>).unwrap();
        }
        drop(app);
        std::fs::rename(&new, &file).unwrap();
        for suffix in ["-wal", "-shm"] {
            let _ = std::fs::remove_file(rig.dir.join(format!("app{suffix}")));
        }
        let before = commits();
        until("the new file", &|| {
            write(&rig.database("app"), 5);
            commits() > before + 1
        });
        let named = |how: &str| std::fs::read_to_string(&said).unwrap().lines().filter(|line| line.contains(how)).count();
        until("the line", &|| named("was replaced, or changed without SQLite") > 0);
        std::thread::sleep(std::time::Duration::from_secs(1));
        replicate.kill().unwrap();
        replicate.wait().unwrap();
        assert_eq!((named("was replaced, or changed without SQLite"), named("BEING REPLACED")), (1, 0), "another one: {is_another}");
    }
}

/// It only has other pages where the app always writes: all pages of the last commits are different, and it's the same database.
#[test]
fn an_app_that_always_writes_the_same_pages_is_no_other_database() {
    for size in SIZES {
        let rig = Rig::new(size);
        for _ in 0..20 {
            write(&rig.database("first"), 7);
            rig.replicate("first");
        }
        write(&rig.database("first"), 7);
        std::fs::remove_file(rig.dir.join("first-litebucket-pos.json")).unwrap();
        assert_eq!(rig.replicate("first"), "", "{size}");
    }
}

/// So small that a few writes change all of its pages. That says nothing, neither about the same file nor about a restored copy.
#[test]
fn a_tiny_database_is_no_other_one() {
    let rig = Rig::empty("4096");
    let open = |name: &str| Connection::open(rig.dir.join(name)).unwrap();
    open("first").execute_batch("PRAGMA journal_mode = WAL; CREATE TABLE t (id INTEGER PRIMARY KEY, v); INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, 'c')").unwrap();
    rig.replicate("first");
    let changes = |name: &str| {
        // It grows, so that its first page is a new one, too.
        open(name).execute_batch("UPDATE t SET v = hex(randomblob(500)); INSERT INTO t (v) SELECT hex(randomblob(500)) FROM t").unwrap();
        let _ = std::fs::remove_file(rig.dir.join(format!("{name}-litebucket-pos.json")));
        rig.replicate(name)
    };
    assert_eq!([changes("first"), changes("first")], ["", ""]);
    rig.pull("copy");
    assert_eq!(changes("copy"), "");
}
