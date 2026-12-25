//! A local `merge` works out which rows the branch changed, and then reads those rows. Both have to be
//! about the same state of the branch, and the rows have to be looked up the way the target stores them.

use std::path::{Path, PathBuf};

use litebucket_vfs::rusqlite::Connection;
use litebucket_vfs::rusqlite::types::FromSql;
use litebucket_vfs::{LocalBranchRepo, LogicalMergeOptions, MergeBarrierHooks};

struct Dir(PathBuf);

impl Dir {
    fn new() -> Self {
        let dir = std::env::temp_dir().join(format!("merge-state-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// `t` with 2,000 rows on small pages, so hundreds of leaves, and a branch `work` of it.
fn repo(key: &str) -> (Dir, PathBuf, LocalBranchRepo, PathBuf) {
    let dir = Dir::new();
    let db = dir.0.join("app.sqlite3");
    exec(
        &db,
        &format!(
            "PRAGMA page_size = 512; PRAGMA journal_mode = WAL;
             CREATE TABLE t (id {key}, v TEXT, pad TEXT);
             WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 2000)
                 INSERT INTO t SELECT i, 'v', hex(zeroblob(60)) FROM s;"
        ),
    );
    let (repo, _) = LocalBranchRepo::init(&db).unwrap();
    let work = repo.branch("main", "work", None, None, false).unwrap().path.into();
    (dir, db, repo, work)
}

fn exec(path: &Path, sql: &str) {
    Connection::open(path).unwrap().execute_batch(sql).unwrap();
}

fn one<T: FromSql>(path: &Path, sql: &str) -> T {
    Connection::open(path).unwrap().query_row(sql, [], |r| r.get(0)).unwrap()
}

/// A transaction on the branch changes two rows, one of them right next to a row that was changed before.
/// It commits at one of two moments during the merge.
#[test]
fn a_commit_to_the_branch_during_its_merge_is_never_merged_in_part() {
    let mut wrong = Vec::new();
    for key in ["INTEGER PRIMARY KEY", "TEXT PRIMARY KEY"] {
        for before_comparing in [true, false] {
            let (_dir, db, repo, work) = repo(key);
            exec(&work, "UPDATE t SET v = 'branch' WHERE id = '1000'");
            // Stays open, so that the commit below remains in the WAL.
            let app = Connection::open(&work).unwrap();
            app.query_row("SELECT count(*) FROM t", [], |_| Ok(())).unwrap();
            let write = || app.execute_batch("UPDATE t SET v = 'late' WHERE id IN ('1001', '3')").unwrap();
            let hooks = if before_comparing {
                MergeBarrierHooks { on_before_target_snapshot: Some(&write), ..Default::default() }
            } else {
                MergeBarrierHooks { on_after_target_snapshot_before_lock: Some(&write), ..Default::default() }
            };
            let r = repo.merge_with_hooks("work", "main", None, &LogicalMergeOptions::default(), &hooks).unwrap();
            assert!(r.applied);
            assert_eq!(one::<String>(&db, "SELECT v FROM t WHERE id = '1000'"), "branch");
            let late: i64 = one(&db, "SELECT count(*) FROM t WHERE v = 'late'");
            if late == 1 {
                wrong.push(format!("{key}, before comparing: {before_comparing}"));
            }
            // What was not merged is still on the branch, and the next merge brings it.
            drop(app);
            assert!(repo.merge("work", "main", None, &LogicalMergeOptions::default()).unwrap().applied);
            assert_eq!(one::<i64>(&db, "SELECT count(*) FROM t WHERE v = 'late'"), 2, "{key}");
        }
    }
    assert!(wrong.is_empty(), "one of two rows of a transaction was merged: {wrong:#?}");
}

/// `id INTEGER PRIMARY KEY` is the rowid, `id INT PRIMARY KEY` is not. When main was rebuilt from the first
/// to the second, the branch's rowid ranges say nothing about main's rows.
#[test]
fn a_target_with_a_rebuilt_key_still_gets_every_change() {
    for dry_run in [true, false] {
        let (_dir, db, repo, work) = repo("INTEGER PRIMARY KEY");
        exec(&work, "DELETE FROM t WHERE id = 10; UPDATE t SET v = 'branch' WHERE id = 1000");
        exec(
            &db,
            "CREATE TABLE t2 (id INT PRIMARY KEY, v TEXT, pad TEXT);
             INSERT INTO t2 SELECT * FROM t ORDER BY id DESC; DROP TABLE t; ALTER TABLE t2 RENAME TO t;",
        );
        let opts = LogicalMergeOptions { dry_run, ..Default::default() };
        let r = repo.merge("work", "main", None, &opts).unwrap();
        assert_eq!((r.rows_deleted, r.rows_updated, r.conflicts.len()), (1, 1, 0), "dry run: {dry_run}");
        if !dry_run {
            assert_eq!(one::<i64>(&db, "SELECT count(*) FROM t WHERE id = 10"), 0);
            assert_eq!(one::<String>(&db, "SELECT v FROM t WHERE id = 1000"), "branch");
        }
    }
}
