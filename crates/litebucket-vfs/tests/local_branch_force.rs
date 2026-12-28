//! `branch --force` replaces a local branch. The old one goes only when its replacement can be made, and
//! nothing of it gets into the new one.

use std::sync::atomic::{AtomicU64, Ordering::SeqCst};

use litebucket_vfs::LocalBranchRepo;
use litebucket_vfs::rusqlite::Connection;

struct Tmp(std::path::PathBuf);
impl Tmp {
    fn new() -> Self {
        static N: AtomicU64 = AtomicU64::new(0);
        let p = std::env::temp_dir().join(format!("lb-audit-{}-{}", std::process::id(), N.fetch_add(1, SeqCst)));
        std::fs::create_dir_all(&p).unwrap();
        Tmp(p)
    }
}
impl Drop for Tmp {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn repo(mode: &str) -> (Tmp, LocalBranchRepo) {
    let dir = Tmp::new();
    let path = dir.0.join("app.sqlite3");
    Connection::open(&path)
        .unwrap()
        .execute_batch(&format!(
            "PRAGMA journal_mode = {mode}; CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT, pad BLOB);
             WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 4000)
             INSERT INTO t SELECT i, 'old', randomblob(300) FROM n;"
        ))
        .unwrap();
    let (repo, _) = LocalBranchRepo::init(&path).unwrap();
    (dir, repo)
}
fn run(r: &LocalBranchRepo, branch: &str, sql: &str) {
    r.open_branch_conn(branch).unwrap().execute_batch(sql).unwrap();
}
fn state(c: &Connection) -> String {
    let check: String = c.query_row("SELECT integrity_check FROM pragma_integrity_check LIMIT 1", [], |r| r.get(0)).unwrap();
    let rows: String = c
        .query_row("SELECT group_concat(v || '=' || n) FROM (SELECT v, count(*) AS n FROM t GROUP BY v)", [], |r| r.get(0))
        .unwrap();
    format!("{check} {rows}")
}

#[test]
fn a_source_that_cannot_be_copied_leaves_the_old_branch() {
    let (_d, r) = repo("WAL");
    r.branch("main", "feat", None, None, false).unwrap();
    r.branch("main", "broken", None, None, false).unwrap();
    std::fs::write(&r.list_branches().unwrap().iter().find(|b| b.name == "broken").unwrap().path, vec![7u8; 8192]).unwrap();
    run(&r, "feat", "UPDATE t SET v = 'work'");
    for (from, rev) in [("mian", None), ("feat", None), ("broken", None), ("main", Some("rev-nope"))] {
        let res = r.branch(from, "feat", rev, None, true);
        assert!(res.is_err(), "{from} {rev:?}");
        assert_eq!(state(&r.open_branch_conn("feat").unwrap()), "ok work=4000", "{from} {rev:?}");
    }
    let rev = r.checkpoint("main", None).unwrap();
    run(&r, "main", "UPDATE t SET v = 'new'");
    r.branch("main", "feat", None, None, true).unwrap();
    assert_eq!(state(&r.open_branch_conn("feat").unwrap()), "ok new=4000");
    r.branch("main", "feat", Some(&rev.rev_id), None, true).unwrap();
    assert_eq!(state(&r.open_branch_conn("feat").unwrap()), "ok old=4000");
}

/// An app that is killed in the middle of a transaction leaves its journal.
fn leave_a_journal(path: &str) {
    let c = Connection::open(path).unwrap();
    c.execute_batch("PRAGMA cache_size = 5; BEGIN; UPDATE t SET v = 'xxx', pad = randomblob(310);").unwrap();
    let journal = format!("{path}-journal");
    let left = std::fs::read(&journal).unwrap();
    c.execute_batch("ROLLBACK").unwrap();
    drop(c);
    std::fs::write(journal, left).unwrap();
}

#[test]
fn an_old_journal_never_gets_into_the_new_branch() {
    for force in [true, false] {
        let (_d, r) = repo("DELETE");
        let old = r.branch("main", "feat", None, None, false).unwrap();
        leave_a_journal(&old.path);
        run(&r, "main", "UPDATE t SET v = 'new', pad = randomblob(500); DELETE FROM t WHERE id % 3 = 0;");
        if !force {
            r.shred_branch("feat").unwrap();
        }
        let new = r.branch("main", "feat", None, None, force).unwrap();
        assert_eq!(state(&Connection::open(&new.path).unwrap()), "ok new=2667", "force: {force}");
    }
}

/// Several agents that pick the same name. One gets the branch, and what it does there stays.
#[test]
fn only_one_of_several_gets_a_name() {
    let (d, r) = repo("WAL");
    for round in 0..15 {
        let name = format!("feat{round}");
        let start = std::sync::Barrier::new(4);
        let winners: Vec<String> = std::thread::scope(|s| {
            let agents: Vec<_> = (0..4)
                .map(|agent| {
                    let (d, name, start) = (&d, &name, &start);
                    s.spawn(move || {
                        let r = LocalBranchRepo::open(d.0.join("app.sqlite3")).unwrap();
                        start.wait();
                        // Not all at the same moment: one may be done while another is still at it.
                        std::thread::sleep(std::time::Duration::from_micros(agent * 700 * (round % 5)));
                        r.branch("main", name, None, None, false).map_err(|e| assert!(e.to_string().contains("already exists"), "{e}")).ok()?;
                        run(&r, name, &format!("UPDATE t SET v = 'agent{agent}'"));
                        Some(format!("ok agent{agent}=4000"))
                    })
                })
                .collect();
            agents.into_iter().filter_map(|a| a.join().unwrap()).collect()
        });
        assert_eq!(winners.len(), 1, "round {round}: {winners:?} were told that the branch is theirs");
        assert_eq!(state(&r.open_branch_conn(&name).unwrap()), winners[0], "round {round}");
    }
}

/// `shred` and somebody who takes the name as soon as it is free.
#[test]
fn a_shred_does_not_take_the_next_branch_along() {
    let (d, r) = repo("WAL");
    for round in 0..40 {
        r.branch("main", "feat", None, None, false).unwrap();
        std::thread::scope(|s| {
            s.spawn(|| LocalBranchRepo::open(d.0.join("app.sqlite3")).unwrap().shred_branch("feat").unwrap());
            while r.branch("main", "feat", None, None, false).is_err() {}
        });
        let path = r.list_branches().unwrap().into_iter().find(|b| b.name == "feat").unwrap().path;
        assert!(std::path::Path::new(&path).exists(), "round {round}: the new branch has no file");
        assert_eq!(state(&r.open_branch_conn("feat").unwrap()), "ok old=4000", "round {round}");
        r.shred_branch("feat").unwrap();
    }
}

/// `gc` reads which branches have expired, and deletes them after that.
#[test]
fn gc_does_not_take_a_new_branch_for_the_expired_one() {
    let (d, r) = repo("WAL");
    for round in 0..40 {
        for n in 0..4 {
            r.branch("main", &format!("old{n}"), None, Some(1), false).unwrap();
        }
        // In an hour they have expired. The new `old3` never does.
        let later = chrono::Utc::now().timestamp_millis() + 3_600_000;
        std::thread::scope(|s| {
            s.spawn(|| LocalBranchRepo::open(d.0.join("app.sqlite3")).unwrap().gc_branches(Some(later), false).unwrap());
            while r.branch("main", "old3", None, None, true).is_err() {}
        });
        let left = r.list_branches().unwrap();
        assert!(left.iter().any(|b| b.name == "old3"), "round {round}: gc deleted the new branch");
        assert_eq!(state(&r.open_branch_conn("old3").unwrap()), "ok old=4000", "round {round}");
        r.shred_branch("old3").unwrap();
        r.gc_branches(Some(later), false).unwrap();
    }
}

fn takes_capitals_for_small_letters(dir: &Tmp) -> bool {
    std::fs::write(dir.0.join("capitals"), "").unwrap();
    let one_file = dir.0.join("CAPITALS").exists();
    assert!(one_file || std::env::var_os("LITEBUCKET_TEST_ONE_FILE").is_none(), "this disk tells them apart");
    one_file
}

/// On a Mac, for example, `try.sqlite3` and `Try.sqlite3` are one file. Elsewhere, both branches are possible, as they always were.
#[test]
fn a_branch_never_takes_the_file_of_one_in_other_capitals() {
    let (dir, r) = repo("WAL");
    let one_file = takes_capitals_for_small_letters(&dir);
    let rows = |branch: &str| state(&r.open_branch_conn(branch).unwrap());
    let names = || r.list_branches().unwrap().into_iter().map(|b| b.name).collect::<Vec<_>>();

    r.branch("main", "try", None, None, false).unwrap();
    run(&r, "try", "UPDATE t SET v = 'try'");
    for force in [false, true] {
        let made = r.branch("main", "Try", None, None, force);
        assert_eq!(rows("try"), "ok try=4000", "force: {force}");
        if one_file {
            let said = made.unwrap_err().to_string();
            assert!(said.contains("'Try' would have the same file as 'try'"), "{said}");
            assert_eq!(names(), ["main", "try"]);
        } else {
            made.unwrap();
            assert_eq!(rows("Try"), "ok old=4000");
            run(&r, "Try", "UPDATE t SET v = 'Try'");
        }
    }
    // It can still be replaced itself. `main` has its file elsewhere, and a name is free again once its branch is gone.
    r.branch("main", "try", None, None, true).unwrap();
    r.branch("main", "Main", None, None, false).unwrap();
    run(&r, "Main", "UPDATE t SET v = 'Main'");
    assert_eq!([rows("try"), rows("main"), rows("Main")], ["ok old=4000", "ok old=4000", "ok Main=4000"]);
    r.shred_branch("try").unwrap();
    r.branch("main", "TRY", None, None, true).unwrap();
    assert_eq!(rows("TRY"), "ok old=4000");

    // An older version may have made both. Whichever goes first, the file stays for the other one.
    for (gone, stays) in [("one", "ONE"), ("TWO", "two")] {
        r.branch("main", &stays.to_lowercase(), None, None, false).unwrap();
        run(&r, &stays.to_lowercase(), "UPDATE t SET v = 'work'");
        r.branch("main", "another", None, None, false).unwrap();
        let list = Connection::open(r.catalog_dir().join("catalog.sqlite3")).unwrap();
        list.execute("UPDATE branches SET name = upper(?1) WHERE name = 'another'", [stays]).unwrap();
        if one_file {
            let said = r.branch("main", stays, None, None, true).unwrap_err().to_string();
            assert!(said.contains(&format!("'{stays}' would have the same file as '{gone}'")), "{said}");
            r.shred_branch(gone).unwrap();
            assert_eq!(rows(stays), "ok work=4000");
        }
        r.shred_branch(stays).unwrap();
        assert!(r.open_branch_conn(stays).is_err());
        let file = r.catalog_dir().join("branches").join(format!("{stays}.sqlite3"));
        assert!(!file.exists(), "nobody uses {} any more", file.display());
    }
}

/// The list can be on a disk that folds capitals while `branches` is a link to one that doesn't. `BRANCHES` stands for such a disk.
#[test]
fn a_branch_without_its_file_takes_no_name_from_others() {
    let (dir, r) = repo("WAL");
    if takes_capitals_for_small_letters(&dir) {
        return; // two spellings are one file here
    }
    std::fs::create_dir(r.catalog_dir().join("BRANCHES")).unwrap();
    let file = |branch: &str| r.catalog_dir().join("branches").join(format!("{branch}.sqlite3"));
    r.branch("main", "try", None, None, false).unwrap();
    r.branch("main", "Try", None, None, false).unwrap();
    std::fs::remove_file(file("try")).unwrap();

    r.branch("main", "Try", None, None, true).unwrap();
    r.branch("main", "TRY", None, None, false).unwrap();
    for name in ["Try", "TRY"] {
        assert_eq!(state(&r.open_branch_conn(name).unwrap()), "ok old=4000", "{name}");
        r.shred_branch(name).unwrap();
        assert!(!file(name).exists(), "{name} is deleted, and its rows are still there");
    }
}

/// Each of them looks before it copies, and once more when it writes the branch down.
#[test]
fn names_in_other_capitals_at_the_same_moment() {
    let (dir, r) = repo("WAL");
    let one_file = takes_capitals_for_small_letters(&dir);
    let names = ["race", "Race", "RACE", "rAcE"];
    for round in 0..8 {
        let start = std::sync::Barrier::new(names.len());
        let made: Vec<&str> = std::thread::scope(|s| {
            let all = names.map(|name| {
                let (start, path) = (&start, dir.0.join("app.sqlite3"));
                s.spawn(move || {
                    let (r, _) = LocalBranchRepo::init(&path).unwrap();
                    start.wait();
                    r.branch("main", name, None, None, false).is_ok().then_some(name)
                })
            });
            all.into_iter().filter_map(|t| t.join().unwrap()).collect()
        });
        assert_eq!(made.len(), if one_file { 1 } else { names.len() }, "round {round}: {made:?}");
        for name in made {
            assert_eq!(state(&r.open_branch_conn(name).unwrap()), "ok old=4000", "round {round}: {name}");
            r.shred_branch(name).unwrap();
        }
    }
}

/// Also if the file of `try` is missing, or a link to a disk that is away: where capitals are folded, `Try` would be a second branch with
/// the same file.
#[test]
fn a_branch_without_its_file_keeps_its_name() {
    let (dir, r) = repo("WAL");
    let one_file = takes_capitals_for_small_letters(&dir);
    let file = |branch: &str| r.catalog_dir().join("branches").join(format!("{branch}.sqlite3"));
    let names = || r.list_branches().unwrap().into_iter().map(|b| b.name).collect::<Vec<_>>();
    r.branch("main", "try", None, None, false).unwrap();
    std::fs::remove_file(file("try")).unwrap();
    assert_eq!(r.branch("main", "Try", None, None, false).is_err(), one_file);
    assert_eq!(names().contains(&"Try".to_string()), !one_file);

    #[cfg(unix)]
    if one_file {
        r.branch("main", "try", None, None, true).unwrap();
        r.branch("main", "another", None, None, false).unwrap();
        let list = Connection::open(r.catalog_dir().join("catalog.sqlite3")).unwrap();
        list.execute("UPDATE branches SET name = 'Try' WHERE name = 'another'", []).unwrap();
        let (away, back) = (dir.0.join("away"), dir.0.join("back"));
        std::fs::rename(file("try"), &back).unwrap();
        std::os::unix::fs::symlink(&away, file("try")).unwrap();
        r.shred_branch("Try").unwrap();
        std::fs::rename(&back, &away).unwrap();
        assert_eq!(state(&r.open_branch_conn("try").unwrap()), "ok old=4000", "the link of `try` went with `Try`");
    }
}

/// Both are in the list, as older versions left them, and neither has its file. If `force` is refused, both are still in the list.
#[test]
fn a_refused_force_keeps_the_list() {
    let (dir, r) = repo("WAL");
    let file = |branch: &str| r.catalog_dir().join("branches").join(format!("{branch}.sqlite3"));
    let names = || r.list_branches().unwrap().into_iter().map(|b| b.name).collect::<Vec<_>>();
    r.branch("main", "try", None, None, false).unwrap();
    r.branch("main", "another", None, None, false).unwrap();
    let list = Connection::open(r.catalog_dir().join("catalog.sqlite3")).unwrap();
    list.execute("UPDATE branches SET name = 'Try' WHERE name = 'another'", []).unwrap();
    std::fs::remove_file(file("try")).unwrap();
    std::fs::remove_file(file("another")).unwrap();
    let before = names();
    assert_eq!(r.branch("main", "Try", None, None, true).is_err(), takes_capitals_for_small_letters(&dir));
    assert_eq!(names(), before);
}

/// `force` stops when the file has been replaced and the list has not: killed, or a full disk. Nobody may take the new file for the work of the old branch.
#[test]
fn a_force_that_stops_halfway_never_mixes_two_branches() {
    let (_d, r) = repo("WAL");
    for name in ["feat", "other"] {
        r.branch("main", name, None, None, false).unwrap();
        run(&r, name, &format!("UPDATE t SET v = '{name}' WHERE id = {}", name.len()));
    }
    // The COMMIT fails, not the INSERT.
    let list = Connection::open(r.catalog_dir().join("catalog.sqlite3")).unwrap();
    list.execute_batch(
        "CREATE TABLE p (id INTEGER PRIMARY KEY); CREATE TABLE c (id REFERENCES p DEFERRABLE INITIALLY DEFERRED);
         CREATE TRIGGER no_commit AFTER INSERT ON branches BEGIN INSERT INTO c VALUES (1); END;",
    )
    .unwrap();
    let stopped = r.branch("other", "feat", None, None, true).unwrap_err().to_string();
    assert!(stopped.contains("FOREIGN KEY"), "{stopped}");
    let _ = r.merge("feat", "main", None, &litebucket_vfs::LogicalMergeOptions::default());
    let main = state(&r.open_branch_conn("main").unwrap());
    assert!(!main.contains("other"), "a merge of `feat` brought the rows of `other`: {main}");
}

/// A branch can outlive its parent, for example one that was made from a checkpoint of a deleted one. The parent's name is free all the same.
#[test]
fn the_name_of_a_deleted_branch_is_free_although_a_child_is_left() {
    let (_d, r) = repo("WAL");
    r.branch("main", "feat", None, None, false).unwrap();
    let rev = r.checkpoint("feat", None).unwrap();
    r.shred_branch("feat").unwrap();
    r.branch("feat", "rescued", Some(&rev.rev_id), None, false).unwrap();
    r.branch("main", "feat", None, None, false).unwrap();
}
