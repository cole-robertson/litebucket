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
