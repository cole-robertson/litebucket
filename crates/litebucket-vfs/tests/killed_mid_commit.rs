//! An app that is killed after writing its commit to the WAL, and before telling the other
//! connections about it in `-shm`, leaves a transaction that looks committed but does not count.
//! While any connection is open, and the replicator's is, the next commit overwrites it.
#![cfg(unix)]

use std::path::{Path, PathBuf};
use std::sync::Arc;

use litebucket_cas::BlockingObjectStore;
use litebucket_vfs::{WalReplicator, WalReplicatorConfig, WalSyncReport, pull_sqlite_file_with_store};
use rusqlite::Connection;

#[path = "support/live_db.rs"]
mod live_db;
use live_db::{Scratch, hook_store};

const PREFIX: &str = "killed/db";

fn side_file(db: &Path, suffix: &str) -> PathBuf {
    let mut path = db.to_path_buf().into_os_string();
    path.push(suffix);
    path.into()
}

fn rows(db: &Path) -> Vec<(i64, i64)> {
    let conn = Connection::open(db).unwrap();
    let mut stmt = conn.prepare("SELECT id, k FROM t ORDER BY id").unwrap();
    stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?))).unwrap().map(Result::unwrap).collect()
}

struct Rig {
    dir: Scratch,
    db: PathBuf,
    app: Connection,
    store: Arc<dyn BlockingObjectStore>,
    rep: WalReplicator,
}

impl Rig {
    fn new() -> Self {
        let dir = Scratch::new("killed");
        let db = dir.file("app.sqlite3");
        let app = Connection::open(&db).unwrap();
        app.execute_batch(
            "PRAGMA journal_mode = WAL; PRAGMA synchronous = OFF;
             CREATE TABLE t (id INTEGER PRIMARY KEY, k INTEGER NOT NULL, pad BLOB NOT NULL);
             WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 600)
             INSERT INTO t SELECT i, 0, randomblob(3600) FROM n;
             PRAGMA wal_checkpoint(TRUNCATE);",
        )
        .unwrap();
        let store = hook_store().1;
        let rep = Self::replicator(&store, &db);
        Self { dir, db, app, store, rep }
    }

    fn replicator(store: &Arc<dyn BlockingObjectStore>, db: &Path) -> WalReplicator {
        WalReplicator::with_config(Arc::clone(store), db, PREFIX, None, WalReplicatorConfig::default())
    }

    /// Change `n` rows, which are a page each, in one transaction.
    fn write(&self, n: usize) {
        self.app.execute_batch(&format!("UPDATE t SET k = k + 1 WHERE id <= {n};")).unwrap();
    }

    /// Let a copy of the database go on with this WAL, and take over the frames, but not `-shm`.
    fn killed_while_committing(&self, sql: &str) {
        let (twin, wal) = (self.dir.file("twin.sqlite3"), side_file(&self.db, "-wal"));
        std::fs::copy(&self.db, &twin).unwrap();
        std::fs::copy(&wal, side_file(&twin, "-wal")).unwrap();
        let before = std::fs::metadata(&wal).unwrap().len();
        let conn = Connection::open(&twin).unwrap();
        conn.execute_batch(sql).unwrap();
        let after = std::fs::read(side_file(&twin, "-wal")).unwrap();
        assert!(after.len() as u64 > before);
        std::fs::write(&wal, after).unwrap();
    }

    fn sync(&mut self) -> WalSyncReport {
        self.rep.sync_once().unwrap()
    }

    fn restored(&self) -> Vec<(i64, i64)> {
        let copy = self.dir.file("copy.sqlite3");
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(side_file(&copy, suffix));
        }
        let pulled = pull_sqlite_file_with_store(Arc::clone(&self.store), PREFIX, &copy, None).unwrap();
        assert_eq!(pulled.integrity_check, "ok");
        rows(&copy)
    }

    fn missing(&self) -> usize {
        rows(&self.db).iter().zip(&self.restored()).filter(|(a, b)| a != b).count()
    }
}

const PHANTOM: &str = "UPDATE t SET k = 666 WHERE id BETWEEN 300 AND 340;";

#[test]
fn a_commit_that_never_counted_does_not_silence_the_replicator() {
    let mut rig = Rig::new();
    rig.sync();
    rig.write(10);
    rig.sync();
    rig.killed_while_committing(PHANTOM);
    rig.sync();
    for n in [2, 100, 2] {
        rig.write(n);
        rig.sync();
        assert_eq!(rig.missing(), 0, "after {n} more rows");
    }
}

#[test]
fn a_full_upload_leaves_out_a_commit_that_never_counted() {
    let mut rig = Rig::new();
    rig.write(10);
    rig.killed_while_committing(PHANTOM);
    assert_eq!(rig.sync().mode, "bootstrap");
    rig.write(2);
    rig.sync();
    assert_eq!(rig.missing(), 0);
}

/// A bookmark of an older release can stand behind such a commit. Whatever a restart makes of it,
/// nothing may be missing.
#[test]
fn a_restart_in_between_misses_nothing() {
    for rows_before in [0, 2, 100] {
        let mut rig = Rig::new();
        rig.sync();
        rig.write(10);
        rig.sync();
        rig.killed_while_committing(PHANTOM);
        rig.sync();
        if rows_before > 0 {
            rig.write(rows_before);
        }
        rig.rep = Rig::replicator(&rig.store, &rig.db);
        rig.sync();
        rig.write(2);
        rig.sync();
        assert_eq!(rig.missing(), 0, "{rows_before} rows before the restart");
    }
}
