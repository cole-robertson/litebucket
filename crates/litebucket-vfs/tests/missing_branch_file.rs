//! SQLite treats a missing or zero-byte file as an empty database, and creates it. For a branch that
//! would mean "every table was deleted", so nothing that reads a branch may ever see one that way.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use litebucket_vfs::{
    LocalBranchRepo, LocalMergeReport, LogicalMergeOptions, MergeBarrierHooks, RecoverSelectiveRequest,
};
use rusqlite::{Connection, params};

struct Repo {
    dir: PathBuf,
    db: PathBuf,
    repo: LocalBranchRepo,
}

impl Drop for Repo {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn new_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("lb-missing-{tag}-{}", uuid::Uuid::new_v4().simple()));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

impl Repo {
    /// `main` has `t` with ids 1 to 3 and `other` with one row.
    fn new(tag: &str) -> Self {
        let dir = new_dir(tag);
        let db = dir.join("app.sqlite3");
        Connection::open(&db)
            .unwrap()
            .execute_batch(
                "PRAGMA journal_mode=WAL;
                 CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT);
                 CREATE TABLE other (id INTEGER PRIMARY KEY, v TEXT);
                 INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, 'c');
                 INSERT INTO other VALUES (1, 'x');",
            )
            .unwrap();
        let repo = LocalBranchRepo::init(&db).unwrap().0;
        Repo { dir, db, repo }
    }

    /// A branch with row 100 in `t`, whose WAL still holds that row. Returns the path of its file.
    fn branch_with_wal(&self, name: &str) -> PathBuf {
        let path = PathBuf::from(self.repo.branch("main", name, None, None, false).unwrap().path);
        let c = Connection::open(&path).unwrap();
        c.execute_batch("PRAGMA journal_mode=WAL; INSERT INTO t VALUES (100, 'branch');").unwrap();
        // The last connection to close would fold the WAL into the file. Put it back afterwards.
        let wal = std::fs::read(sidecar(&path, "-wal")).unwrap();
        assert!(!wal.is_empty());
        let file = std::fs::read(&path).unwrap();
        drop(c);
        std::fs::write(&path, file).unwrap();
        std::fs::write(sidecar(&path, "-wal"), wal).unwrap();
        path
    }

    fn main_ids(&self) -> Vec<i64> {
        let c = Connection::open(&self.db).unwrap();
        c.busy_timeout(Duration::from_secs(10)).unwrap();
        let mut s = c.prepare("SELECT id FROM t ORDER BY id").expect("table `t` must still be in main");
        s.query_map([], |r| r.get(0)).unwrap().collect::<Result<_, _>>().unwrap()
    }

    fn assert_main_untouched(&self) {
        assert_eq!(self.main_ids(), [1, 2, 3]);
        let n: i64 = Connection::open(&self.db)
            .unwrap()
            .query_row("SELECT COUNT(*) FROM other", [], |r| r.get(0))
            .unwrap();
        assert_eq!(n, 1);
    }

    /// Name and content of everything in `branches/`.
    fn branch_files(&self) -> BTreeMap<String, Vec<u8>> {
        std::fs::read_dir(self.repo.catalog_dir().join("branches"))
            .unwrap()
            .map(|e| e.unwrap())
            .map(|e| (e.file_name().to_string_lossy().into_owned(), std::fs::read(e.path()).unwrap()))
            .collect()
    }

    fn merge(&self, name: &str, dry_run: bool) -> Result<LocalMergeReport, String> {
        let opts = LogicalMergeOptions { dry_run, ..Default::default() };
        self.repo.merge(name, "main", None, &opts).map_err(|e| e.to_string())
    }
}

fn sidecar(path: &Path, suffix: &str) -> PathBuf {
    PathBuf::from(format!("{}{suffix}", path.display()))
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Gone {
    Missing,
    ZeroBytes,
}

/// Break the branch file, and leave only the sidecars in `left`.
fn break_branch(path: &Path, how: Gone, left: &[&str]) {
    match how {
        Gone::Missing => std::fs::remove_file(path).unwrap(),
        Gone::ZeroBytes => std::fs::write(path, b"").unwrap(),
    }
    if !left.contains(&"-wal") {
        std::fs::remove_file(sidecar(path, "-wal")).unwrap();
    }
    let _ = std::fs::remove_file(sidecar(path, "-shm"));
    for s in left.iter().filter(|s| **s != "-wal") {
        std::fs::write(sidecar(path, s), vec![0u8; 512]).unwrap();
    }
}

const LEFTOVERS: [&[&str]; 5] = [&[], &["-wal"], &["-shm"], &["-journal"], &["-wal", "-shm", "-journal"]];

/// The bug that started this: `merge` dropped every table of the target and reported success.
#[test]
fn merge_of_a_branch_without_its_file_fails_and_leaves_main_alone() {
    let mut wrong = Vec::new();
    for how in [Gone::Missing, Gone::ZeroBytes] {
        for left in LEFTOVERS {
            for dry_run in [true, false] {
                let r = Repo::new("merge");
                break_branch(&r.branch_with_wal("b"), how, left);
                let before = r.branch_files();
                let res = r.merge("b", dry_run);
                let main = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| r.assert_main_untouched()));
                let clear = res.as_ref().is_err_and(|e| e.contains("b.sqlite3"));
                if !clear || main.is_err() || r.branch_files() != before {
                    wrong.push(format!(
                        "{how:?} left={left:?} dry_run={dry_run}: merge={:?} main_ok={} files_unchanged={}",
                        res.map(|m| (m.mode, m.applied, m.tables_dropped)),
                        main.is_ok(),
                        r.branch_files() == before
                    ));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{} of 20 cases are wrong:\n{}", wrong.len(), wrong.join("\n"));
}

#[test]
fn merge_still_drops_tables_that_were_dropped_on_purpose() {
    let r = Repo::new("drop");
    let path = r.repo.branch("main", "one", None, None, false).unwrap().path;
    Connection::open(path).unwrap().execute_batch("DROP TABLE other").unwrap();
    let rep = r.merge("one", false).unwrap();
    assert!(rep.applied);
    assert_eq!(rep.tables_dropped, ["other"]);
    assert_eq!(r.main_ids(), [1, 2, 3]);

    // Even with every table dropped and the file vacuumed, SQLite keeps at least one page.
    let path = r.repo.branch("main", "all", None, None, false).unwrap().path;
    Connection::open(&path).unwrap().execute_batch("DROP TABLE t; VACUUM; PRAGMA wal_checkpoint(TRUNCATE);").unwrap();
    assert!(std::fs::metadata(&path).unwrap().len() > 0);
    let rep = r.merge("all", false).unwrap();
    assert!(rep.applied);
    assert_eq!(rep.tables_dropped, ["t"]);
}

/// `rails db:create` leaves a zero-byte file, and a branch of it can be a zero-byte file as well.
#[test]
fn branches_of_a_still_empty_database_work() {
    let dir = new_dir("empty");
    let db = dir.join("app.sqlite3");
    std::fs::File::create(&db).unwrap();
    let repo = LocalBranchRepo::init(&db).unwrap().0;
    let path = repo.branch("main", "first", None, None, false).unwrap().path;
    repo.merge("first", "main", None, &LogicalMergeOptions::default()).unwrap();
    repo.diff("main", "first", true, true, 10).unwrap();
    repo.checkpoint("first", None).unwrap();
    let c = Connection::open(path).unwrap();
    c.execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY); INSERT INTO t VALUES (7);").unwrap();
    drop(c);
    let rep = repo.merge("first", "main", None, &LogicalMergeOptions::default()).unwrap();
    assert_eq!(rep.tables_created, ["t"]);
    let id: i64 = Connection::open(&db).unwrap().query_row("SELECT id FROM t", [], |r| r.get(0)).unwrap();
    assert_eq!(id, 7);
    let _ = std::fs::remove_dir_all(&dir);
}

/// The branch goes away, or is replaced by a new one of the same name, after `merge` has opened it.
#[test]
fn merge_fails_when_the_branch_is_deleted_or_replaced_meanwhile() {
    for replace in [false, true] {
        let r = Repo::new("replace");
        let path = r.repo.branch("main", "b", None, None, false).unwrap().path;
        let c = Connection::open(&path).unwrap();
        c.execute_batch("INSERT INTO t VALUES (100, 'branch'); PRAGMA wal_checkpoint(TRUNCATE);").unwrap();
        drop(c);
        let swap = || {
            r.repo.shred_branch("b").unwrap();
            if replace {
                r.repo.branch("main", "b", None, None, false).unwrap();
            }
        };
        let res = r.repo.merge_with_hooks(
            "b",
            "main",
            None,
            &LogicalMergeOptions::default(),
            &MergeBarrierHooks { on_before_target_snapshot: Some(&swap), on_after_target_snapshot_before_lock: None },
        );
        match res {
            Ok(rep) => {
                assert_eq!(r.main_ids(), [1, 2, 3, 100], "replace={replace}: merge said {:?}", rep.mode);
            }
            Err(_) => r.assert_main_untouched(),
        }
    }
}

/// The branch goes away, or is replaced by a new one of the same name, after `changeset create` has
/// read it for the last time. It then still looks at `main`, and waits here because that is locked.
#[test]
fn changeset_create_fails_when_the_branch_is_deleted_or_replaced_meanwhile() {
    for replace in [false, true] {
        let r = Repo::new("changeset");
        // Only then does a writer keep readers out.
        let main = Connection::open(&r.db).unwrap();
        main.query_row("PRAGMA journal_mode = DELETE", [], |_| Ok(())).unwrap();
        let path = r.repo.branch("main", "b", None, None, false).unwrap().path;
        Connection::open(&path).unwrap().execute_batch("INSERT INTO t VALUES (100, 'branch')").unwrap();

        main.execute_batch("BEGIN EXCLUSIVE").unwrap();
        let res = std::thread::scope(|s| {
            let create = s.spawn(|| r.repo.create_changeset("b", "main", None));
            // Its snapshot of the branch is stored: that was the last read.
            while !r.repo.log(Some("b"), 10).unwrap().iter().any(|rev| {
                rev.label.as_deref().is_some_and(|label| label.starts_with("changeset:"))
            }) {
                assert!(!create.is_finished(), "it did not wait for main");
                std::thread::sleep(Duration::from_millis(5));
            }
            r.repo.shred_branch("b").unwrap();
            if replace {
                let old = r.repo.log(Some("main"), 1).unwrap().remove(0).rev_id;
                r.repo.branch("main", "b", Some(&old), None, false).unwrap();
            }
            main.execute_batch("ROLLBACK").unwrap();
            create.join().unwrap()
        });
        let e = res.expect_err("the branch is gone").to_string();
        assert!(e.contains("was deleted or replaced"), "replace={replace}: {e}");
        assert!(r.repo.list_changesets(None).unwrap().is_empty(), "replace={replace}: it was stored");
    }
}

/// Run `merge` against `other` on the same branch, at many offsets.
fn race(tag: &str, other: impl Fn(&Repo, &str) + Sync) {
    let rounds: i64 = std::env::var("LB_RACE_ROUNDS").ok().and_then(|n| n.parse().ok()).unwrap_or(120);
    let r = Repo::new(tag);
    let (mut merged, mut refused, mut merged_with_error) = (0, 0, 0);
    let mut expected = vec![1, 2, 3];
    for i in 0..rounds {
        let (name, id) = (format!("r{}", i % 3), 1000 + i);
        let path = r.repo.branch("main", &name, None, Some(1), false).unwrap().path;
        let c = Connection::open(&path).unwrap();
        c.busy_timeout(Duration::from_secs(5)).unwrap();
        c.execute_batch("PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0;").unwrap();
        c.execute("INSERT INTO t VALUES (?1, 'race')", params![id]).unwrap();
        // Every other round the branch is still open, so its row is only in the WAL. A reader in a
        // transaction keeps `merge` from folding the WAL into the file, so it has to copy both.
        let open = (i % 2 == 0).then(|| {
            c.execute_batch("BEGIN; SELECT COUNT(*) FROM t;").unwrap();
            c
        });
        let start = std::sync::Barrier::new(2);
        let res = std::thread::scope(|s| {
            let m = s.spawn(|| {
                start.wait();
                r.merge(&name, false)
            });
            start.wait();
            std::thread::sleep(Duration::from_micros((i as u64 % 40) * 250));
            other(&r, &name);
            m.join().unwrap()
        });
        drop(open);
        match res {
            Ok(rep) => {
                assert!(rep.applied && rep.tables_dropped.is_empty(), "round {i}: {rep:?}");
                expected.push(id);
                merged += 1;
            }
            // `merge` commits, and then takes a snapshot of `main`. If only that fails, the rows are
            // in although `merge` reports an error. (`gc` can cause it: it sweeps live temp files.)
            Err(_) if r.main_ids().last() == Some(&id) => {
                expected.push(id);
                merged_with_error += 1;
            }
            Err(_) => refused += 1,
        }
        assert_eq!(r.main_ids(), expected, "round {i}: merged={merged} refused={refused}");
        let _ = r.repo.shred_branch(&name);
    }
    eprintln!("merge against {tag}: {merged} merged, {refused} refused, {merged_with_error} merged with an error");
}

#[test]
fn merge_racing_shred_merges_every_row_or_fails() {
    race("shred", |r, name| {
        let _ = r.repo.shred_branch(name);
    });
}

#[test]
fn merge_racing_gc_merges_every_row_or_fails() {
    let later = chrono::Utc::now().timestamp_millis() + 3_600_000;
    race("gc", |r, _| {
        let _ = r.repo.gc_branches(Some(later), false);
    });
}

/// Everything else that reads a branch by name.
#[test]
fn other_commands_fail_on_a_branch_without_its_file() {
    type Op = (&'static str, fn(&LocalBranchRepo) -> Result<(), String>);
    let ops: [Op; 7] = [
        ("checkpoint", |r| r.checkpoint("b", None).map(drop).map_err(|e| e.to_string())),
        ("checkpoint_with_merkle", |r| r.checkpoint_with_merkle("b", None).map(drop).map_err(|e| e.to_string())),
        ("create_changeset", |r| r.create_changeset("b", "main", None).map(drop).map_err(|e| e.to_string())),
        ("create_pr", |r| r.create_pr("b", "main", "t", "me").map(drop).map_err(|e| e.to_string())),
        ("diff", |r| r.diff("main", "b", true, true, 10).map(drop).map_err(|e| e.to_string())),
        ("verify", |r| r.verify("b").map(drop).map_err(|e| e.to_string())),
        ("open_branch_conn", |r| r.open_branch_conn("b").map(drop).map_err(|e| e.to_string())),
    ];
    let mut wrong = Vec::new();
    for how in [Gone::Missing, Gone::ZeroBytes] {
        for left in [&[][..], &["-wal"][..]] {
            for (name, op) in ops {
                let r = Repo::new("other");
                break_branch(&r.branch_with_wal("b"), how, left);
                let (before, revs) = (r.branch_files(), r.repo.log(None, 100).unwrap().len());
                let failed = op(&r.repo).is_err();
                let same = r.branch_files() == before && r.repo.log(None, 100).unwrap().len() == revs;
                if !failed || !same {
                    wrong.push(format!("{name} {how:?} left={left:?}: failed={failed} nothing_changed={same}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{} of 28 cases are wrong:\n{}", wrong.len(), wrong.join("\n"));
}

/// The target can be missing too. Merging into a new, empty file would invent a database.
#[test]
fn nothing_is_merged_into_a_missing_target() {
    let r = Repo::new("target");
    let first = r.repo.log(Some("main"), 1).unwrap()[0].rev_id.clone();
    let path = r.repo.branch("main", "b", None, None, false).unwrap().path;
    Connection::open(path).unwrap().execute("INSERT INTO t VALUES (100, 'branch')", []).unwrap();
    let cs = r.repo.create_changeset("b", "main", None).unwrap();
    Connection::open(&r.db).unwrap().execute("INSERT INTO t VALUES (4, 'd')", []).unwrap();
    let second = r.repo.checkpoint("main", None).unwrap().rev_id;
    for f in ["", "-wal", "-shm"] {
        let _ = std::fs::remove_file(sidecar(&r.db, f));
    }
    let opts = LogicalMergeOptions::default();
    let dry = LogicalMergeOptions { dry_run: true, ..Default::default() };
    let recover = RecoverSelectiveRequest {
        from_rev_id: first.clone(),
        target_branch: "main".into(),
        repair_branch_name: None,
        tables: vec![],
        row_pks: BTreeMap::new(),
        include_modified: false,
        include_fk_dependencies: true,
        validate_sql: vec![],
        ttl_secs: None,
        actor: None,
    };
    let results = [
        ("merge", r.repo.merge("b", "main", None, &opts).is_err()),
        ("merge dry run", r.repo.merge("b", "main", None, &dry).is_err()),
        ("apply_changeset", r.repo.apply_changeset(&cs.id, &opts).is_err()),
        ("validate_changeset", r.repo.validate_changeset(&cs.id, &opts).is_err()),
        ("revert", r.repo.revert_revisions(&first, &second, "main", &opts).is_err()),
        ("revert dry run", r.repo.revert_revisions(&first, &second, "main", &dry).is_err()),
        ("recover", r.repo.recover_selective(&recover).is_err()),
        ("checkpoint", r.repo.checkpoint("main", None).is_err()),
        ("diff", r.repo.diff("main", "b", true, true, 10).is_err()),
    ];
    let wrong: Vec<_> = results.iter().filter(|(_, failed)| !failed).map(|(n, _)| *n).collect();
    assert!(wrong.is_empty(), "these worked on a missing database: {wrong:?}");
    assert!(!r.db.exists(), "a missing database was created");

    // `restore` is the one command that must bring a deleted database back.
    r.repo.restore_revision(&second, "main").unwrap();
    assert_eq!(r.main_ids(), [1, 2, 3, 4]);
}
