//! `--branch`, `--to` and others are for a local file. A command that turned to the bucket passed over them without a word: `shred --prefix p --branch work`
//! deleted all of `p`, and `restore --prefix p --txid 1 --to p-old` replaced `p`.
use std::io::Write;
use std::path::PathBuf;
use std::process::{Command, Stdio};

use litebucket_vfs::rusqlite::Connection;

#[path = "support/small_s3.rs"]
mod small_s3;

struct Shell {
    bucket: Vec<(&'static str, String)>,
    objects: small_s3::Objects,
    dir: PathBuf,
    /// The file of the branch.
    work: PathBuf,
}

/// Exit code, stdout and stderr.
type Said = (Option<i32>, String, String);

impl Shell {
    /// `p` in the bucket has three rows, and four at its first commit. `app.sqlite3` is a local file with three rows and a branch `work`.
    fn new() -> Self {
        let (objects, bucket) = small_s3::start();
        let dir = std::env::temp_dir().join(format!("lb-ignored-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(dir.join("data")).unwrap();
        let mut shell = Self { bucket, objects, dir, work: PathBuf::new() };
        shell.local("app.sqlite3", "CREATE TABLE t (id INTEGER PRIMARY KEY); INSERT INTO t VALUES (1), (2), (3), (4)");
        for args in [&["push", "--prefix", "p", "app.sqlite3"][..], &["sql", "--prefix", "p", "--rw", "--sql", "DELETE FROM t WHERE id = 4"], &["compact", "--prefix", "p"]] {
            assert_eq!(shell.run(args, &[]).0, Some(0), "{args:?}");
        }
        shell.local("app.sqlite3", "DELETE FROM t WHERE id = 4");
        let (_, branch, stderr) = shell.run(&["branch", "app.sqlite3", "--to", "work"], &[]);
        let path = branch.split("\"path\": \"").nth(1).unwrap_or_else(|| panic!("{stderr}"));
        shell.work = shell.dir.join(path.split('"').next().unwrap());
        shell
    }
    fn local(&self, file: &str, sql: &str) {
        Connection::open(self.dir.join(file)).unwrap().execute_batch(sql).unwrap();
    }
    fn run_with(&self, args: &[&str], names: &[(&str, &str)], stdin: &str) -> Said {
        let mut command = Command::new(env!("CARGO_BIN_EXE_litebucket"));
        for name in ["DATABASE_URL", "LITEBUCKET_PREFIX", "S3_PREFIX"] {
            command.env_remove(name);
        }
        command.args(args).envs(self.bucket.iter().cloned()).envs(names.iter().copied()).current_dir(&self.dir);
        let mut child = command.stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped()).spawn().unwrap();
        let _ = child.stdin.take().unwrap().write_all(stdin.as_bytes()); // most of them don't read it
        let output = child.wait_with_output().unwrap();
        (output.status.code(), String::from_utf8(output.stdout).unwrap(), String::from_utf8(output.stderr).unwrap())
    }
    fn run(&self, args: &[&str], names: &[(&str, &str)]) -> Said {
        self.run_with(args, names, "")
    }
    fn rows(&self, prefix: &str) -> String {
        let (code, stdout, stderr) = self.run(&["sql", "--prefix", prefix, "SELECT group_concat(id) AS ids FROM t"], &[]);
        assert_eq!(code, Some(0), "{stderr}");
        stdout.split("\"ids\": \"").nth(1).unwrap().split('"').next().unwrap().to_string()
    }
    /// It ends with an error that says `why`, and nothing has changed, neither in the bucket nor in the local file and its branch.
    fn refuses(&self, args: &[&str], names: &[(&str, &str)], why: &str) {
        let local = || {
            [&self.dir.join("app.sqlite3"), &self.work].map(|file| Connection::open(file).unwrap().query_row("SELECT group_concat(id) FROM t", [], |r| r.get::<_, String>(0)).unwrap())
        };
        let before = (self.objects.lock().unwrap().clone(), local());
        let (code, stdout, stderr) = self.run(args, names);
        assert_eq!((code, stdout.as_str()), (Some(2), ""), "{args:?} {names:?}: {stderr}");
        assert!(stderr.starts_with("error: `") && stderr.contains(why) && stderr.ends_with("\nNothing was done\n"), "{args:?} {names:?}: {stderr}");
        assert!(before == (self.objects.lock().unwrap().clone(), local()), "{args:?} {names:?}: something has changed");
    }
}

impl Drop for Shell {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

#[test]
fn nothing_happens_to_a_database_in_the_bucket_if_an_option_is_for_a_file() {
    let shell = Shell::new();
    let own = "A branch in the bucket has a prefix of its own";
    let unknown = "finds no database file 'data/app' here";
    let delete = "DELETE FROM t";
    let commands: [(&[&str], &str); 21] = [
        (&["shred", "--branch", "work", "--yes"], own),
        (&["shred", "--branch=work", "--yes"], own),
        (&["shred", "data/app", "--yes"], unknown),
        (&["restore", "--txid", "1", "--to", "p-old"], "--to 'p-old' --txid '1'`"),
        (&["restore", "--txid=1", "--to=p-old"], "--to 'p-old' --txid '1'`"),
        (&["restore", "--txid", "1", "--expect-head", "r"], "has no --expect-head for that"),
        (&["sql", "--branch", "work", "--rw", "--sql", delete], own),
        (&["sql", "--branch=work", "--rw", delete], own),
        (&["sql", "--rev", "r", "--rw", delete], "--txid or --at names an older state"),
        (&["sql", "--rw", "--sandbox", "--sql", delete], "Nothing protects the other tables there"),
        (&["sql", "--rw", "--allow-table", "other", "--sql", delete], "Nothing protects the other tables there"),
        (&["sql", "data/app", "--rw", "--sql", delete], unknown),
        (&["sql", "data/app", "--rw", delete], unknown),
        (&["sql", "--db", "", "--rw", "--sql", delete], "needs a name behind --db, and it's empty"),
        (&["sql", "--branch", "", "--rw", "--sql", delete], "needs a name behind --branch, and it's empty"),
        (&["ttl", "--branch", "work", "--ttl", "1h"], own),
        (&["ttl", "--branch=work", "--clear"], own),
        (&["ttl", "data/app", "--ttl", "1h"], unknown),
        (&["verify", "data/app"], unknown),
        (&["verify", "--target", "work"], own),
        (&["gc-branches", "data/app"], unknown),
    ];
    for (args, why) in commands {
        shell.refuses(&[args, &["--prefix", "p"]].concat(), &[], why);
        for name in [("DATABASE_URL", "litebucket://p"), ("LITEBUCKET_PREFIX", "p"), ("S3_PREFIX", "p")] {
            shell.refuses(args, &[name], why);
        }
    }
    for (args, why) in [
        (&["shred", "--prefix", "", "--yes"][..], "needs a name behind --prefix, and it's empty"),
        (&["branch", "--from", "p", "--to", "x", "--rev", "r"], "--txid or --at"),
        (&["branch", "--from", "p", "--to", "x", "--copy", "--ttl", "1h"], "So leave out --ttl"),
        (&["merge", "--from", "x", "--to", "p", "--base-rev", "r"], "it's --base-txid"),
        (&["diff", "data/app", "--from", "x", "--to", "p"], unknown),
    ] {
        shell.refuses(args, &[("LITEBUCKET_PREFIX", "p")], why);
    }
    // It's never for a file, also if one is there.
    assert_eq!(shell.run(&["push", "--prefix", "work", "app.sqlite3"], &[]).0, Some(0));
    for file in [&["app.sqlite3"][..], &["--db", "app.sqlite3"], &["--db=app.sqlite3"], &["data/app"]] {
        for rest in [&["--from", "work", "--to", "p", "--force"][..], &["--from", "work", "--to", "q"], &["--from", "p", "--to", "q", "--txid", "1"]] {
            let args = [&["clone"], file, rest].concat();
            shell.refuses(&args, &[], "`clone` is only for databases in the bucket, and ");
            shell.refuses(&args, &[("LITEBUCKET_PREFIX", "p")], "For a local file, it's `litebucket branch`\n");
        }
    }
    shell.refuses(&["clone", "--from", "p", "--to", "q", "--rev", "r"], &[], "has no --rev for that. For a local file, it's `litebucket branch`");
    assert_eq!(shell.rows("p"), "1,2,3");
}

#[test]
fn nothing_happens_to_a_local_file_if_an_option_is_for_the_bucket() {
    let shell = Shell::new();
    for (args, why) in [
        (&["sql", "app.sqlite3", "--at", "-1h", "SELECT 1"][..], "--rev names an older state"),
        (&["sql", "app.sqlite3", "--txid", "1", "SELECT 1"], "--rev names an older state"),
        (&["sql", "app.sqlite3", "--prefix", "p", "--rw", "DELETE FROM t"], "leave out one of them"),
        (&["restore", "app.sqlite3", "--at", "-1h"], "--rev names an older state"),
        (&["shred", "app.sqlite3", "--branch", "work", "--yes", "--prefix", "p"], "leave out one of them"),
        (&["gc-branches", "app.sqlite3", "--prefix", "p"], "leave out one of them"),
        (&["merge", "app.sqlite3", "--from", "work", "--expect-branch-txid", "3"], "has no --expect-branch-txid for a local file"),
        (&["branch", "app.sqlite3", "--to", "x", "--redact", "x.sql"], "has no --redact for a local file"),
    ] {
        shell.refuses(args, &[], why);
    }
}

/// `promote app.db --from work --to main` replaced `main`, and `compact other/db` worked on the database that the environment names.
#[test]
fn a_word_that_nobody_uses_is_an_error() {
    let shell = Shell::new();
    for args in [&["push", "--prefix", "work", "app.sqlite3"][..], &["compact", "--prefix", "work"]] {
        assert_eq!(shell.run(args, &[]).0, Some(0));
    }
    let live = [("LITEBUCKET_PREFIX", "p")];
    let instead = "is named with an option: --prefix 'other/db'";
    for (args, why) in [
        (&["promote", "app.sqlite3", "--from", "work", "--to", "p"][..], "has no use for 'app.sqlite3'"),
        (&["promote", "app.sqlite3", "--from", "work", "--to", "p", "--force"], "--from and --to name them"),
        (&["push", "app.sqlite3", "data/app", "--force"], "has no use for 'data/app'. It takes one file"),
        (&["compact", "other/db"], instead),
        (&["repair", "other/db"], instead),
        (&["rekey", "other/db"], instead),
        (&["history", "other/db"], instead),
        (&["inspect", "other/db"], instead),
        (&["pull", "other/db", "-o", "new.sqlite3"], instead),
        (&["pitr", "other/db", "--txid", "1"], instead),
        (&["bench", "other/db"], instead),
        (&["restore", "app.sqlite3", "p", "--rev", "r"], "has no use for 'p'. It takes one database file"),
        (&["log", "app.sqlite3", "data/app"], "has no use for 'data/app'. It takes one database file"),
        (&["log", "data/app"], "finds no database file 'data/app' here"),
        (&["init", "data/app"], "finds no database file 'data/app' here"),
    ] {
        shell.refuses(args, &live, why);
    }
    assert!(!shell.dir.join("new.sqlite3").exists());
    assert_eq!(shell.rows("p"), "1,2,3");
    // A service may have run like this for months. It says so, and goes on.
    let (code, _, stderr) = shell.run(&["replicate", "data", "more", "--once"], &[]);
    let line = "[litebucket] `replicate` has no use for 'more'. It takes one folder. It goes on without it\n";
    assert!(code == Some(0) && stderr.matches(line).count() == 1, "{code:?} {stderr}");
    // What stands behind `--` belongs to the app.
    let (code, stdout, stderr) = shell.run(&["replicate", "data", "--", "echo", "one", "two"], &[]);
    assert!(code == Some(0) && stdout.contains("one two") && !stderr.contains("has no use for"), "{code:?} {stdout} {stderr}");
}

/// What the advice says, word for word, and everything that isn't a mistake.
#[test]
fn what_makes_sense_goes_on_working() {
    let shell = Shell::new();
    let runs = |args: &[&str], names: &[(&str, &str)]| {
        let (code, stdout, stderr) = shell.run(args, names);
        assert_eq!(code, Some(0), "{args:?}: {stderr}");
        stdout
    };
    runs(&["clone", "--from", "p", "--to", "p-old", "--txid", "1"], &[]);
    assert_eq!((shell.rows("p-old"), shell.rows("p")), ("1,2,3,4".into(), "1,2,3".into()));
    runs(&["branch", "--from", "p", "--to", "p-try", "--ttl", "1h"], &[]);
    runs(&["sql", "--prefix", "p-try", "--rw", "DELETE FROM t WHERE id = 1"], &[]);
    runs(&["shred", "--prefix", "p-try", "--yes"], &[]);
    runs(&["restore", "--prefix", "p", "--txid", "1"], &[]);
    assert_eq!(shell.rows("p"), "1,2,3,4");
    // The way back, also for somebody who had written `--to` behind it.
    runs(&["restore", "--prefix", "p", "--txid", "2"], &[]);
    assert_eq!(shell.rows("p"), "1,2,3");

    // A prefix can look like a file.
    runs(&["push", "--prefix", "shop.sqlite3", "app.sqlite3"], &[]);
    for args in [&["verify", "--prefix", "shop.sqlite3"][..], &["restore", "--prefix", "shop.sqlite3", "--txid", "1"], &["shred", "--prefix", "shop.sqlite3", "--yes"]] {
        assert!(runs(args, &[]).contains("prefix\": \"shop.sqlite3\""), "{args:?}");
    }

    // The environment names a database, and the command a file. A file that is there is one, whatever its name is. With an ending such as `.db`, it can be a new one.
    let live = [("LITEBUCKET_PREFIX", "p")];
    shell.local("data/app", "CREATE TABLE t (id INTEGER PRIMARY KEY); INSERT INTO t VALUES (1), (2)");
    assert!(runs(&["sql", "data/app", "--rw", "--sql", "DELETE FROM t"], &live).contains("\"rows_affected\": 2"));
    runs(&["sql", "data/new.db", "--rw", "CREATE TABLE t (v)"], &live);
    assert!(shell.dir.join("data/new.db").exists());
    runs(&["sql", "app.sqlite3", "--branch", "work", "--rw", "--sandbox", "--sql", "DELETE FROM t"], &live);
    runs(&["verify", "app.sqlite3", "--deep"], &live);
    runs(&["branch", "app.sqlite3", "--to", "copy", "--copy"], &live);
    runs(&["shred", "app.sqlite3", "--branch", "work", "--yes"], &live);
    assert_eq!(shell.rows("p"), "1,2,3");
}

/// It took the path for the statement.
#[test]
fn a_statement_for_the_bucket_can_come_from_a_file() {
    let shell = Shell::new();
    let insert = |id: u32| format!("INSERT INTO t VALUES ({id})");
    std::fs::write(shell.dir.join("one.sql"), insert(5)).unwrap();
    std::fs::write(shell.dir.join("two.sql"), insert(8) + ";" + &insert(9)).unwrap();
    for (args, stdin) in [(&["--sql-file", "one.sql"][..], String::new()), (&["--sql-file=-"], insert(6)), (&["--sql", "-"], insert(7))] {
        let (code, _, stderr) = shell.run_with(&[&["sql", "--prefix", "p", "--rw"], args].concat(), &[], &stdin);
        assert_eq!(code, Some(0), "{args:?}: {stderr}");
    }
    assert_eq!(shell.rows("p"), "1,2,3,5,6,7");
    let (code, _, stderr) = shell.run(&["sql", "--prefix", "p", "--rw", "--sql-file", "two.sql"], &[]);
    assert!(code == Some(1) && stderr.contains("Multiple statements"), "{stderr}");
    assert_eq!(shell.rows("p"), "1,2,3,5,6,7");
}
