//! Somebody copies a project folder, with its branches, and works in the copy. The original must not notice. The catalog
//! says where each file was when it was created, and in the copy, that is the original's.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};

use litebucket_vfs::rusqlite::Connection;
use litebucket_vfs::{LocalBranchRepo, LogicalMergeOptions};

struct Tmp(PathBuf);
impl Tmp {
    fn new() -> Self {
        static N: AtomicU64 = AtomicU64::new(0);
        let p = std::env::temp_dir().join(format!("lb-copied-{}-{}", std::process::id(), N.fetch_add(1, SeqCst)));
        std::fs::create_dir_all(&p).unwrap();
        Tmp(p)
    }
}
impl Drop for Tmp {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// `cp -r`
fn copy(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for e in std::fs::read_dir(from).unwrap().map(Result::unwrap) {
        let to = to.join(e.file_name());
        if e.file_type().unwrap().is_dir() {
            copy(&e.path(), &to);
        } else {
            std::fs::copy(e.path(), to).unwrap();
        }
    }
}

/// Every file below `dir`, with its content.
fn files(dir: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut all = BTreeMap::new();
    for e in std::fs::read_dir(dir).unwrap().map(Result::unwrap) {
        if e.file_type().unwrap().is_dir() {
            all.extend(files(&e.path()));
        } else {
            all.insert(e.path(), std::fs::read(e.path()).unwrap());
        }
    }
    all
}

fn run(r: &LocalBranchRepo, branch: &str, sql: &str) {
    r.open_branch_conn(branch).unwrap().execute_batch(sql).unwrap();
}

fn says(r: &LocalBranchRepo, branch: &str) -> String {
    let c = r.open_branch_conn(branch).unwrap();
    c.query_row("SELECT v || ' ' || (SELECT integrity_check FROM pragma_integrity_check LIMIT 1) FROM t WHERE id = 1", [], |r| r.get(0)).unwrap()
}

/// `main` says `main`, and three branches say their own name. `old` has expired.
fn project(dir: &Path) -> LocalBranchRepo {
    std::fs::create_dir_all(dir).unwrap();
    let path = dir.join("app.sqlite3");
    let c = Connection::open(&path).unwrap();
    c.execute_batch(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT, n INTEGER);
         WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 500) INSERT INTO t SELECT i, 'main', 0 FROM n",
    )
    .unwrap();
    drop(c);
    let (r, _) = LocalBranchRepo::init(&path).unwrap();
    for (name, ttl) in [("old", Some(1)), ("feat", None), ("other", None)] {
        run(&r, "main", "UPDATE t SET n = n + 1"); // so each of them has a snapshot of its own
        r.branch("main", name, None, ttl, false).unwrap();
        run(&r, name, &format!("UPDATE t SET v = '{name}' WHERE id = 1"));
    }
    r
}

type Command = fn(&LocalBranchRepo);

/// Each of them reads or writes something that the catalog knows by its path.
const COMMANDS: [(&str, Command); 14] = [
    ("write to a branch", |r| run(r, "feat", "UPDATE t SET n = 1")),
    ("write to main", |r| run(r, "main", "UPDATE t SET n = 1")),
    ("merge", |r| {
        let merged = r.merge("feat", "main", None, &LogicalMergeOptions::default()).unwrap();
        assert!(merged.applied, "{merged:?}");
        assert_eq!(says(r, "main"), "feat ok");
    }),
    ("diff", |r| assert!(!r.diff("main", "feat", true, true, 10).unwrap().changed_tables.is_empty())),
    ("checkpoint", |r| {
        let rev = r.checkpoint("feat", Some("mine")).unwrap();
        assert!(Path::new(&rev.snapshot_path).starts_with(r.catalog_dir()));
        r.checkpoint_with_merkle("feat", Some("mine")).unwrap();
        r.checkpoint_with_merkle("feat", Some("mine")).unwrap();
    }),
    ("prune", |r| {
        for i in 0..4 {
            run(r, "feat", &format!("UPDATE t SET n = {i}"));
            r.checkpoint("feat", Some("mine")).unwrap();
        }
        assert_eq!(r.prune_revisions("feat", &["mine".into()], 1, &[], false).unwrap().pruned_count, 3);
    }),
    ("branch of a branch", |r| {
        r.branch("feat", "sub", None, None, false).unwrap();
        assert_eq!(says(r, "sub"), "feat ok");
    }),
    ("branch --force", |r| {
        r.branch("main", "feat", None, None, true).unwrap();
        assert_eq!(says(r, "feat"), "main ok");
    }),
    ("restore", |r| {
        let rev = r.checkpoint("feat", None).unwrap();
        run(r, "feat", "UPDATE t SET v = 'changed'");
        r.restore_revision(&rev.rev_id, "feat").unwrap();
        assert_eq!(says(r, "feat"), "feat ok");
    }),
    ("restore of main", |r| {
        let rev = r.checkpoint("main", None).unwrap();
        run(r, "main", "UPDATE t SET v = 'changed'");
        r.restore_revision(&rev.rev_id, "main").unwrap();
        assert_eq!(says(r, "main"), "main ok");
    }),
    ("a data PR", |r| {
        let pr = r.create_pr("feat", "main", "title", "me").unwrap();
        assert!(r.merge_pr(&pr.id, &LogicalMergeOptions::default(), true).unwrap().applied);
        assert_eq!(says(r, "main"), "feat ok");
    }),
    ("gc", |r| {
        let gc = r.gc_branches(Some(chrono::Utc::now().timestamp_millis() + 3_600_000), false).unwrap();
        assert_eq!((gc.reaped_branches, gc.reclaimed_revisions > 0), (vec!["old".to_string()], true));
    }),
    ("shred", |r| r.shred_branch("feat").unwrap()),
    ("verify", |r| {
        for rev in r.log(None, 100).unwrap() {
            assert!(Path::new(&rev.snapshot_path).starts_with(r.catalog_dir()), "{}", rev.snapshot_path);
            assert!(r.verify(&rev.rev_id).unwrap().ok);
        }
    }),
];

fn all_there(r: &LocalBranchRepo, but: &str) {
    for b in r.list_branches().unwrap() {
        assert!(Path::new(&b.path).exists(), "after {but}: {} has lost its file", b.name);
        assert_eq!(b.path, r.branch_path(&b.name).unwrap().display().to_string());
    }
}

#[test]
fn whatever_happens_in_a_copy_the_original_stays_as_it_is() {
    let mut wrong = Vec::new();
    for (what, command) in COMMANDS {
        let dir = Tmp::new();
        let (original, copied) = (dir.0.join("project"), dir.0.join("copy"));
        drop(project(&original));
        copy(&original, &copied);
        let before = files(&original);
        let r = LocalBranchRepo::open(copied.join("app.sqlite3")).unwrap();
        let done = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            command(&r);
            all_there(&r, what);
        }));
        let after = files(&original);
        let touched: Vec<_> = before
            .iter()
            .filter(|(path, was)| after.get(*path) != Some(was))
            .map(|(path, _)| path)
            .chain(after.keys().filter(|path| !before.contains_key(*path)))
            .map(|path| {
                let gone = if after.contains_key(path) { "changed" } else { "GONE" };
                format!("{} {gone}", path.strip_prefix(&original).unwrap().display())
            })
            .collect();
        if done.is_err() || !touched.is_empty() {
            wrong.push(format!("{what}: worked in the copy: {}, in the original: {touched:?}", done.is_ok()));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn a_moved_folder_works_as_before() {
    for (what, command) in COMMANDS {
        let dir = Tmp::new();
        let (before, after) = (dir.0.join("project"), dir.0.join("moved"));
        drop(project(&before));
        std::fs::rename(&before, &after).unwrap();
        let r = LocalBranchRepo::open(after.join("app.sqlite3")).unwrap();
        command(&r);
        all_there(&r, what);
        assert!(!before.exists(), "after {what}: something is back at the old place");
    }
}

/// Versions up to v0.8.1 look for the files where the catalog says they are.
#[test]
fn the_catalog_still_says_where_the_files_are() {
    let dir = Tmp::new();
    let r = project(&dir.0.join("project"));
    r.checkpoint("feat", None).unwrap();
    let catalog = Connection::open(r.catalog_dir().join("catalog.sqlite3")).unwrap();
    for sql in ["SELECT path FROM branches", "SELECT snapshot_path FROM revisions"] {
        let mut paths = catalog.prepare(sql).unwrap();
        for path in paths.query_map([], |r| r.get::<_, String>(0)).unwrap().map(Result::unwrap) {
            assert!(Path::new(&path).is_absolute() && Path::new(&path).exists(), "{path}");
        }
    }
}

/// The same project, reached by a link to its folder.
#[cfg(unix)]
#[test]
fn a_link_to_the_folder_leads_to_the_same_branches() {
    let dir = Tmp::new();
    let real = project(&dir.0.join("project"));
    std::os::unix::fs::symlink(dir.0.join("project"), dir.0.join("link")).unwrap();
    let linked = LocalBranchRepo::open(dir.0.join("link/app.sqlite3")).unwrap();
    linked.branch("main", "by-link", None, None, false).unwrap();
    run(&linked, "by-link", "UPDATE t SET v = 'by-link'");
    run(&real, "feat", "UPDATE t SET v = 'by path'");
    assert_eq!((says(&real, "by-link").as_str(), says(&linked, "feat").as_str()), ("by-link ok", "by path ok"));
    real.shred_branch("by-link").unwrap();
    linked.shred_branch("feat").unwrap();
    for r in [&real, &linked] {
        assert_eq!(r.list_branches().unwrap().len(), 3);
        all_there(r, "shred");
    }
    assert!(!dir.0.join("project/.litebucket/app.sqlite3/branches/feat.sqlite3").exists());
}

/// What v0.8.1 does: it writes to where the catalog says that the branch is.
fn as_v081(dir: &Path, branch: &str, sql: &str) {
    let catalog = Connection::open(dir.join(".litebucket/app.sqlite3/catalog.sqlite3")).unwrap();
    let path: String = catalog.query_row("SELECT path FROM branches WHERE name = ?1", [branch], |r| r.get(0)).unwrap();
    Connection::open(path).unwrap().execute_batch(sql).unwrap();
}

fn paths(dir: &Path) -> Vec<String> {
    let c = Connection::open(dir.join(".litebucket/app.sqlite3/catalog.sqlite3")).unwrap();
    let mut s = c.prepare("SELECT path FROM branches UNION ALL SELECT snapshot_path FROM revisions").unwrap();
    s.query_map([], |r| r.get::<_, String>(0)).unwrap().map(Result::unwrap).collect()
}

/// After `init` in the copy, v0.8.1 stays in there, too. Nothing else changes a path: somebody who only looks into a backup
/// may put it back to where it was.
#[test]
fn only_init_makes_a_copy_its_own() {
    let dir = Tmp::new();
    let (original, copied) = (dir.0.join("project"), dir.0.join("copy"));
    drop(project(&original));
    copy(&original, &copied);
    let before = (paths(&copied), files(&original));
    let r = LocalBranchRepo::open(copied.join("app.sqlite3")).unwrap();
    assert_eq!(says(&r, "feat"), "feat ok");
    r.list_branches().unwrap();
    assert_eq!(paths(&copied), before.0);

    LocalBranchRepo::init(copied.join("app.sqlite3")).unwrap();
    let here = copied.display().to_string();
    assert!(paths(&copied).iter().all(|path| path.starts_with(&here)), "{:?}", paths(&copied));
    as_v081(&copied, "feat", "UPDATE t SET v = 'here' WHERE id = 1");
    assert_eq!(says(&r, "feat"), "here ok");
    assert!(r.merge("feat", "main", None, &LogicalMergeOptions::default()).unwrap().applied);
    assert_eq!(says(&r, "main"), "here ok");
    assert_eq!(files(&original), before.1);
}

/// The original itself, also when it is reached by a link: its catalog stays as it is, for whoever uses the other path.
#[cfg(unix)]
#[test]
fn a_link_to_the_folder_changes_no_path() {
    let dir = Tmp::new();
    drop(project(&dir.0.join("project")));
    std::os::unix::fs::symlink(dir.0.join("project"), dir.0.join("link")).unwrap();
    let before = paths(&dir.0.join("project"));
    LocalBranchRepo::open(dir.0.join("link/app.sqlite3")).unwrap();
    LocalBranchRepo::init(dir.0.join("link/app.sqlite3")).unwrap();
    assert_eq!(paths(&dir.0.join("project")), before);
}

/// Somebody has put a path into the catalog where a name belongs.
#[test]
fn a_manipulated_name_does_not_lead_out_of_the_folder() {
    let dir = Tmp::new();
    let r = project(&dir.0.join("project"));
    let victim = dir.0.join("victim.sqlite3");
    let catalog = Connection::open(r.catalog_dir().join("catalog.sqlite3")).unwrap();
    for name in ["../../../../victim".to_string(), dir.0.join("victim").display().to_string()] {
        std::fs::write(&victim, "somebody else's").unwrap();
        catalog.execute("UPDATE branches SET name = ?1 WHERE name = 'old'", [&name]).unwrap();
        catalog.execute("UPDATE revisions SET rev_id = ?1, label = 'fork:x' WHERE rowid = (SELECT max(rowid) FROM revisions)", [&name]).unwrap();
        let _ = r.shred_branch(&name);
        let _ = r.gc_branches(Some(i64::MAX / 2), false);
        assert_eq!(std::fs::read_to_string(&victim).unwrap(), "somebody else's", "{name}");
        catalog.execute("INSERT OR REPLACE INTO branches SELECT 'old', path, parent_branch, fork_rev_id, head_rev_id, strategy, bytes_copied, 1, 1, 1, 'active' FROM branches WHERE name = 'feat'", []).unwrap();
    }
}
