//! An app that writes to a database file while commands run on it: two processes, each with a new
//! connection for every transaction.
//!
//! They run in Python, for its SQLite. Since 3.51, SQLite does not remove a WAL that others still use
//! even if their locks on the main file are gone. That hides the mistake these tests look for, and
//! the SQLite of many apps is older.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};

use rusqlite::Connection;

const APP: &str = r#"
import os, random, sqlite3, sys, time
name, dir, pause = sys.argv[1], sys.argv[2], float(sys.argv[3]) / 1000
log, n = open(f"{dir}/{name}.log", "w", buffering=1), 1
while not os.path.exists(f"{dir}/stop"):
    id = f"{name}-{n}"
    try:
        app = sqlite3.connect(f"{dir}/app.sqlite3", timeout=10, isolation_level=None)
        app.execute("PRAGMA synchronous = NORMAL")
        app.execute("BEGIN IMMEDIATE")
        app.execute("INSERT INTO rows VALUES (?, ?)", (id, (id + ";") * 100))
        app.execute("UPDATE last SET n = ? WHERE writer = ?", (n, name))
        app.execute("COMMIT")
        log.write(id + "\n")
        n += 1
    except sqlite3.Error as e:
        print(name, e, file=sys.stderr)
    finally:
        app.close()
    time.sleep(random.uniform(0, 2 * pause))
"#;

/// A directory with a database `app.sqlite3` in it. In memory if possible: files can't be cloned
/// there, so that every snapshot is a real copy, as on ext4.
pub struct AppDir(pub PathBuf);

impl AppDir {
    pub fn new(journal_mode: &str, megabytes: u32) -> Self {
        let shm = PathBuf::from("/dev/shm");
        let base = if shm.is_dir() { shm } else { std::env::temp_dir() };
        let dir = Self(base.join(format!("lb-live-{}", uuid::Uuid::new_v4().simple())));
        std::fs::create_dir_all(&dir.0).unwrap();
        Connection::open(dir.db())
            .unwrap()
            .execute_batch(&format!(
                "PRAGMA journal_mode = {journal_mode};
                 CREATE TABLE rows (id TEXT PRIMARY KEY, pad TEXT);
                 CREATE TABLE last (writer TEXT PRIMARY KEY, n INTEGER);
                 INSERT INTO last VALUES ('a', 0), ('b', 0);
                 CREATE TABLE fix (id INTEGER PRIMARY KEY, v TEXT);
                 WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 1000)
                 INSERT INTO fix SELECT i, 'old' FROM n;
                 WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < {megabytes} * 500)
                 INSERT INTO rows SELECT 'seed-' || i, hex(randomblob(1000)) FROM n;"
            ))
            .unwrap();
        dir
    }

    pub fn db(&self) -> PathBuf {
        self.0.join("app.sqlite3")
    }
}

impl Drop for AppDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// The two processes. They stop when this is dropped.
pub struct Writers<'a>(&'a AppDir, Vec<Child>);

impl<'a> Writers<'a> {
    /// Each waits about `pause_ms` after a transaction.
    pub fn start(dir: &'a AppDir, pause_ms: u32) -> Self {
        let start = |name| {
            Command::new("python3")
                .args(["-c", APP, name, dir.0.to_str().unwrap(), &pause_ms.to_string()])
                .stderr(Stdio::null())
                .spawn()
                .expect("these tests need python3")
        };
        let version = Command::new("python3")
            .args(["-c", "import sqlite3; print(sqlite3.sqlite_version)"])
            .output()
            .expect("these tests need python3");
        println!("the app uses SQLite {}", String::from_utf8_lossy(&version.stdout).trim());
        Self(dir, vec![start("a"), start("b")])
    }

    /// The rows that were acknowledged so far.
    pub fn acknowledged(&self) -> Vec<String> {
        let log = |name| std::fs::read_to_string(self.0.0.join(name)).unwrap_or_default();
        let all = log("a.log") + &log("b.log");
        // The last line may still be on its way.
        all.split_inclusive('\n').filter_map(|l| l.strip_suffix('\n')).map(str::to_string).collect()
    }

    pub fn stop(&mut self) {
        std::fs::write(self.0.0.join("stop"), "").unwrap();
        for writer in &mut self.1 {
            writer.wait().unwrap();
        }
    }
}

impl Drop for Writers<'_> {
    fn drop(&mut self) {
        self.stop();
    }
}

const ONE_CONNECTION: &str = r#"
import sqlite3, sys
app = sqlite3.connect(sys.argv[1], timeout=20, isolation_level=None)
for id in sys.stdin:
    app.execute("INSERT INTO rows VALUES (?, NULL)", (id.strip(),))
    print(id.strip(), flush=True)
"#;

/// One connection of the app that stays open.
#[allow(dead_code)]
pub struct AppConnection(Child, std::sync::mpsc::Receiver<String>);

#[allow(dead_code)]
impl AppConnection {
    pub fn open(db: &Path) -> Self {
        let mut app = Command::new("python3")
            .args(["-c", ONE_CONNECTION, db.to_str().unwrap()])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .expect("these tests need python3");
        let (tell, told) = std::sync::mpsc::channel();
        let out = std::io::BufReader::new(app.stdout.take().unwrap());
        std::thread::spawn(move || {
            for id in std::io::BufRead::lines(out).map_while(Result::ok) {
                let _ = tell.send(id);
            }
        });
        Self(app, told)
    }

    pub fn insert(&mut self, id: &str) {
        std::io::Write::write_all(self.0.stdin.as_mut().unwrap(), format!("{id}\n").as_bytes()).unwrap();
    }

    /// Whether the app has been told by then that a row is committed.
    pub fn is_acknowledged_within(&self, wait: std::time::Duration) -> bool {
        self.1.recv_timeout(wait).is_ok()
    }

    /// `kill -9`. SQLite promises that this loses nothing that was acknowledged.
    pub fn kill(mut self) {
        self.0.kill().unwrap();
        self.0.wait().unwrap();
    }
}

/// What is wrong with a database or a copy of it. It has to be one state: whole, with all the rows
/// that each process had written by then, and none after that.
pub fn problem_with(db: &Path, acknowledged_before: &[String]) -> Option<String> {
    let look = || -> rusqlite::Result<Option<String>> {
        let conn = Connection::open(db)?;
        let check: String = conn.query_row("PRAGMA integrity_check", [], |r| r.get(0))?;
        if check != "ok" {
            return Ok(Some(format!("integrity check: {check:.60}")));
        }
        let mut rows = BTreeSet::new();
        // Not through the index: it could hide what is wrong with the table.
        let mut stmt = conn.prepare("SELECT id, pad FROM rows NOT INDEXED WHERE id NOT LIKE 'seed%'")?;
        for row in stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))? {
            let (id, pad) = row?;
            if pad != format!("{id};").repeat(100) {
                return Ok(Some(format!("row {id} has another content")));
            }
            rows.insert(id);
        }
        let mut expected = BTreeSet::new();
        for writer in ["a", "b"] {
            let last: i64 =
                conn.query_row("SELECT n FROM last WHERE writer = ?1", [writer], |r| r.get(0))?;
            expected.extend((1..=last).map(|n| format!("{writer}-{n}")));
        }
        if rows != expected {
            return Ok(Some(format!("integrity ok, {} rows, but {} were written", rows.len(), expected.len())));
        }
        let missing = acknowledged_before.iter().filter(|id| !rows.contains(*id)).count();
        Ok((missing > 0).then(|| format!("integrity ok, {missing} rows from before are missing")))
    };
    look().unwrap_or_else(|e| Some(e.to_string()))
}
