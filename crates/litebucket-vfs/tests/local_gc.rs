//! `gc` and `prune` of local branch repos: one catalog transaction, files removed after it commits,
//! and nothing lost when another process changes a branch, reuses its name, or is killed meanwhile.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use litebucket_vfs::LocalBranchRepo;
use rusqlite::{Connection, params};

const HOUR_MS: i64 = 3_600_000;

struct Repo {
    dir: PathBuf,
    repo: LocalBranchRepo,
}

impl Repo {
    fn new(tag: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("lb-gc-{tag}-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&dir).unwrap();
        let db = dir.join("app.sqlite3");
        let c = Connection::open(&db).unwrap();
        c.execute_batch(
            "PRAGMA journal_mode=WAL; CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES (1, 'a');",
        )
        .unwrap();
        drop(c);
        let repo = LocalBranchRepo::init(&db).unwrap().0;
        Repo { dir, repo }
    }

    fn catalog(&self) -> Connection {
        let c = Connection::open(self.repo.catalog_dir().join("catalog.sqlite3")).unwrap();
        // Far longer than the 10 s of the library: a test may only fail on what it checks.
        c.busy_timeout(Duration::from_secs(300)).unwrap();
        c
    }

    /// A branch that has expired by `later()`.
    fn expiring(&self, name: &str) -> PathBuf {
        PathBuf::from(self.repo.branch("main", name, None, Some(60), false).unwrap().path)
    }

    /// `gc` as it would run in an hour.
    fn gc(&self) -> litebucket_vfs::LocalGcReport {
        self.repo.gc_branches(Some(later()), false).unwrap()
    }

    fn active(&self) -> Vec<String> {
        self.repo.list_branches().unwrap().into_iter().map(|b| b.name).collect()
    }

    fn listed(&self) -> i64 {
        self.catalog().query_row("SELECT COUNT(*) FROM gc_unlinks", [], |r| r.get(0)).unwrap()
    }

    /// No catalog row may point at a missing file.
    fn assert_rows_have_files(&self) {
        let c = self.catalog();
        // Hold the write lock, so that nothing changes between reading the rows and the files.
        c.execute_batch("BEGIN IMMEDIATE").unwrap();
        for sql in [
            "SELECT path FROM branches WHERE status = 'active'",
            "SELECT snapshot_path FROM revisions",
        ] {
            let mut s = c.prepare(sql).unwrap();
            for p in s.query_map([], |r| r.get::<_, String>(0)).unwrap() {
                let p = p.unwrap();
                assert!(Path::new(&p).exists(), "a catalog row points at missing file {p}");
            }
        }
        let orphaned: i64 = c
            .query_row(
                "SELECT COUNT(*) FROM branches b WHERE status = 'active' AND fork_rev_id IS NOT NULL
                 AND NOT EXISTS (SELECT 1 FROM revisions r WHERE r.rev_id = b.fork_rev_id)",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(orphaned, 0, "an active branch lost the revision it was forked from");
        c.execute_batch("ROLLBACK").unwrap();
    }

    /// Every file in the repo must belong to a catalog row.
    fn assert_no_stray_files(&self) {
        let c = self.catalog();
        let known: BTreeSet<String> = c
            .prepare("SELECT path FROM branches WHERE status = 'active' UNION SELECT snapshot_path FROM revisions")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        for sub in ["branches", "revisions"] {
            for e in std::fs::read_dir(self.repo.catalog_dir().join(sub)).unwrap() {
                let p = e.unwrap().path().display().to_string();
                let owner = p.replace(".merkle.json", ".sqlite3"); // a revision's sidecar
                assert!(known.contains(&owner), "stray file {p}");
            }
        }
    }

    /// Add `n` expired branches, each with a fork revision of its own, and `n` old checkpoints of
    /// `main`. Writes rows and placeholder files directly, because real branches take ~50 ms each.
    fn seed_expired(&self, round: usize, n: usize) {
        let c = self.catalog();
        let cat = self.repo.catalog_dir();
        c.execute_batch("BEGIN IMMEDIATE").unwrap();
        for i in 0..n {
            for (kind, label) in [("f", format!("fork:x{i}")), ("c", "auto".to_string())] {
                let rev = format!("rev-{kind}-{round}-{i}");
                let snap = cat.join("revisions").join(format!("{rev}.sqlite3"));
                std::fs::write(&snap, b"x").unwrap();
                std::fs::write(snap.with_extension("merkle.json"), b"{}").unwrap();
                c.execute(
                    "INSERT INTO revisions (rev_id, branch_name, snapshot_path, label, strategy, bytes_copied, created_at_ms)
                     VALUES (?1, 'main', ?2, ?3, 'backup', 1, 1)",
                    params![rev, snap.to_str(), label],
                )
                .unwrap();
            }
            let path = cat.join("branches").join(format!("x{i}.sqlite3"));
            for suffix in ["", "-wal", "-shm"] {
                std::fs::write(format!("{}{suffix}", path.display()), b"x").unwrap();
            }
            c.execute(
                "INSERT OR REPLACE INTO branches (name, path, parent_branch, fork_rev_id, head_rev_id, strategy, bytes_copied, ttl_secs, expires_at_ms, created_at_ms, status)
                 VALUES (?1, ?2, 'main', ?3, ?3, 'backup', 1, 1, 1, 1, 'active')",
                params![format!("x{i}"), path.to_str(), format!("rev-f-{round}-{i}")],
            )
            .unwrap();
        }
        c.execute_batch("COMMIT").unwrap();
    }
}

impl Drop for Repo {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn later() -> i64 {
    chrono::Utc::now().timestamp_millis() + HOUR_MS
}

/// Run `gc` on another thread while this one holds the catalog's write lock, and make `change`
/// inside that lock. `gc` must see the change, because it can only act after it.
fn gc_waits_for(r: &Repo, change: impl FnOnce(&Connection)) -> litebucket_vfs::LocalGcReport {
    let c = r.catalog();
    c.execute_batch("BEGIN IMMEDIATE").unwrap();
    std::thread::scope(|s| {
        let gc = s.spawn(|| r.gc());
        std::thread::sleep(Duration::from_millis(300));
        change(&c);
        c.execute_batch("COMMIT").unwrap();
        gc.join().unwrap()
    })
}

#[test]
fn gc_reaps_all_expired_branches_or_none() {
    let r = Repo::new("atomic");
    let paths = ["b1", "b2", "b3"].map(|n| r.expiring(n));
    r.catalog()
        .execute_batch(
            "CREATE TRIGGER boom BEFORE UPDATE ON branches WHEN NEW.name = 'b3'
             BEGIN SELECT RAISE(ABORT, 'boom'); END;",
        )
        .unwrap();
    assert!(r.repo.gc_branches(Some(later()), false).is_err());
    assert_eq!(r.active(), ["main", "b1", "b2", "b3"], "a failed gc must reap nothing");
    assert!(paths.iter().all(|p| p.exists()));

    r.catalog().execute_batch("DROP TRIGGER boom").unwrap();
    assert_eq!(r.gc().reaped_branches, ["b1", "b2", "b3"]);
    assert_eq!(r.active(), ["main"]);
    r.assert_rows_have_files();
    r.assert_no_stray_files();
    assert_eq!(r.listed(), 0);
}

#[test]
fn ttl_extended_while_gc_waits_keeps_the_branch() {
    let r = Repo::new("ttl");
    let path = r.expiring("work");
    let rep = gc_waits_for(&r, |c| {
        c.execute("UPDATE branches SET expires_at_ms = ?1 WHERE name = 'work'", [later() + HOUR_MS])
            .unwrap();
    });
    assert!(rep.reaped_branches.is_empty(), "gc reaped a branch whose TTL had been extended");
    assert!(path.exists());
    r.assert_rows_have_files();
}

#[test]
fn child_created_while_gc_waits_protects_its_parent() {
    let r = Repo::new("child");
    let path = r.expiring("parent");
    let rep = gc_waits_for(&r, |c| {
        c.execute(
            "INSERT INTO branches SELECT 'child', path || '.child', 'parent', fork_rev_id, head_rev_id, strategy, 0, NULL, NULL, 1, 'active'
             FROM branches WHERE name = 'parent'",
            [],
        )
        .unwrap();
    });
    assert_eq!(rep.skipped_live_children, ["parent"]);
    assert!(path.exists(), "gc reaped a branch that had just become a parent");
}

#[test]
fn branch_fails_when_its_base_revision_was_removed_meanwhile() {
    let r = Repo::new("base");
    let base = r.repo.checkpoint("main", Some("fork:old")).unwrap();
    r.repo.checkpoint("main", None).unwrap(); // `main` moves on: nothing pins `base` now
    let c = r.catalog();
    c.execute_batch("BEGIN IMMEDIATE").unwrap();
    let res = std::thread::scope(|s| {
        let b = s.spawn(|| r.repo.branch("main", "late", Some(&base.rev_id), None, false));
        std::thread::sleep(Duration::from_millis(300));
        c.execute("DELETE FROM revisions WHERE rev_id = ?1", [&base.rev_id]).unwrap();
        c.execute_batch("COMMIT").unwrap();
        b.join().unwrap()
    });
    assert!(res.is_err(), "a branch without its base revision can never be merged");
    assert_eq!(r.active(), ["main"]);
    assert!(!r.repo.catalog_dir().join("branches/late.sqlite3").exists());
}

#[test]
fn files_left_by_a_killed_gc_go_with_the_next_one_but_a_reused_name_stays() {
    let r = Repo::new("left");
    let (gone, reused, old_release) = (r.expiring("gone"), r.expiring("reused"), r.expiring("old"));
    let half_done = r.repo.catalog_dir().join("branches/half.sqlite3.reaped");
    // As if `gc` was killed right after its commit, and another one after its rename.
    r.catalog()
        .execute_batch(
            "UPDATE branches SET status = 'deleted' WHERE name != 'main';
             INSERT INTO gc_unlinks SELECT path, 'branch' FROM branches WHERE status = 'deleted';",
        )
        .unwrap();
    std::fs::write(&half_done, b"x").unwrap();

    r.repo.branch("main", "reused", None, None, false).unwrap();
    // An older release does not know the list, so its new branch leaves the path on it.
    r.catalog().execute("UPDATE branches SET status = 'active', expires_at_ms = NULL WHERE name = 'old'", []).unwrap();

    r.gc();
    assert!(!gone.exists() && !half_done.exists(), "the next gc must remove what was left");
    assert_eq!(r.active(), ["main", "old", "reused"]);
    for name in ["reused", "old"] {
        let n: i64 = r
            .repo
            .open_branch_conn(name)
            .unwrap()
            .query_row("SELECT COUNT(*) FROM t", [], |r| r.get(0))
            .unwrap();
        assert_eq!(n, 1, "gc removed the file of a new branch with an old name");
    }
    assert!(reused.exists() && old_release.exists());
    assert_eq!(r.listed(), 0);
}

#[test]
fn a_file_that_cannot_be_removed_stays_listed() {
    let r = Repo::new("stuck");
    r.seed_expired(0, 1);
    let snap = r.repo.catalog_dir().join("revisions/rev-f-0-0.sqlite3");
    std::fs::remove_file(&snap).unwrap();
    std::fs::create_dir(&snap).unwrap(); // `unlink` fails on a directory
    r.gc();
    assert_eq!(r.listed(), 1);
    std::fs::remove_dir(&snap).unwrap();
    std::fs::write(&snap, b"x").unwrap();
    r.gc();
    assert!(!snap.exists());
    assert_eq!(r.listed(), 0);
}

#[test]
fn opening_a_reaped_branch_fails_instead_of_creating_an_empty_one() {
    let r = Repo::new("open");
    let path = r.expiring("work");
    std::fs::remove_file(&path).unwrap(); // reaped after we looked up its path
    assert!(r.repo.open_branch_conn("work").is_err());
    assert!(r.repo.checkpoint("work", None).is_err());
    assert!(!path.exists());
}

#[test]
fn prune_and_gc_remove_merkle_sidecars() {
    let r = Repo::new("merkle");
    for label in ["auto", "auto", "fork:x", "auto"] {
        r.repo.checkpoint_with_merkle("main", Some(label)).unwrap();
    }
    let sidecars = || {
        std::fs::read_dir(r.repo.catalog_dir().join("revisions"))
            .unwrap()
            .filter(|e| e.as_ref().unwrap().path().extension().is_some_and(|x| x == "json"))
            .count()
    };
    assert_eq!(sidecars(), 4);
    assert_eq!(r.gc().reclaimed_revisions, 1);
    assert_eq!(sidecars(), 3);
    let rep = r.repo.prune_revisions("main", &["auto".into()], 1, &[], false).unwrap();
    assert_eq!(rep.pruned_count, 2);
    assert_eq!(sidecars(), 1);
    assert_eq!(r.listed(), 0);
    // The chain still works from the one that is left.
    let (_, _, stats) = r.repo.checkpoint_with_merkle("main", None).unwrap();
    assert!(stats.pages_reused > 0, "{stats:?}");
}

#[test]
fn older_catalog_gets_the_index_when_writable_and_still_opens_read_only() {
    use std::os::unix::fs::PermissionsExt as _;
    let r = Repo::new("index");
    r.expiring("work");
    r.catalog().execute_batch("DROP INDEX revisions_parent; DROP TABLE gc_unlinks;").unwrap();
    let file = r.repo.catalog_dir().join("catalog.sqlite3");
    let objects = || -> i64 {
        r.catalog()
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE name IN ('revisions_parent', 'gc_unlinks')",
                [],
                |r| r.get(0),
            )
            .unwrap()
    };

    let chmod = |mode| {
        // SQLite gives new `-wal` and `-shm` files the mode of the database.
        for e in std::fs::read_dir(r.repo.catalog_dir()).unwrap().flatten() {
            if e.file_name().to_string_lossy().starts_with("catalog.sqlite3") {
                std::fs::set_permissions(e.path(), std::fs::Permissions::from_mode(mode)).unwrap();
            }
        }
    };
    chmod(0o444);
    let read_only = std::fs::OpenOptions::new().write(true).open(&file).is_err(); // not for root
    assert_eq!(r.active(), ["main", "work"]);
    let dry = r.repo.gc_branches(Some(later()), true).unwrap();
    assert_eq!(dry.reaped_branches, ["work"]);
    if read_only {
        assert_eq!(objects(), 0);
    }
    chmod(0o644);

    assert_eq!(r.active(), ["main", "work"]);
    assert_eq!(objects(), 2);
    let plan: String = r
        .catalog()
        .query_row(
            "EXPLAIN QUERY PLAN UPDATE revisions SET parent_rev_id = NULL WHERE parent_rev_id = 'x'",
            [],
            |r| r.get(3),
        )
        .unwrap();
    assert!(plan.contains("revisions_parent"), "{plan}");
}

/// Unfinished copies are `.wip-<id>.sqlite3`, and `.wip-<id>.lock` is locked while the writer lives.
#[test]
fn gc_and_prune_spare_live_copies_and_remove_abandoned_ones() {
    let r = Repo::new("wip");
    let copy = |dir: &str, id: &str| {
        let path = r.repo.catalog_dir().join(dir).join(format!(".wip-{id}.sqlite3"));
        let lock = std::fs::File::create(path.with_extension("lock")).unwrap();
        lock.lock().unwrap();
        std::fs::write(&path, b"unfinished").unwrap();
        (path, lock)
    };
    for (round, prune) in [false, true].into_iter().enumerate() {
        r.seed_expired(round, 20);
        let live = ["branches", "revisions"].map(|d| copy(d, &format!("live{round}")));
        let dead = ["branches", "revisions"].map(|d| copy(d, &format!("dead{round}")).0);
        if prune {
            let rep = r.repo.prune_revisions("main", &["auto".into()], 1, &[], false).unwrap();
            assert!(rep.pruned_count >= 19, "{rep:?}");
        } else {
            let rep = r.gc();
            assert_eq!((rep.reaped_branches.len(), rep.reclaimed_revisions), (20, 20));
        }
        assert!(live.iter().all(|(p, _)| p.exists() && p.with_extension("lock").exists()));
        assert!(!dead.iter().any(|p| p.exists() || p.with_extension("lock").exists()));
        drop(live); // their writers are gone now, so the next one removes them
    }
    r.gc();
    r.assert_rows_have_files();
    r.assert_no_stray_files();
}

#[test]
fn many_can_be_the_first_to_open_an_older_catalog() {
    let r = Repo::new("first");
    let head = r.repo.log(Some("main"), 1).unwrap()[0].rev_id.clone();
    for round in 0..5 {
        r.catalog().execute_batch("DROP INDEX revisions_parent; DROP TABLE gc_unlinks;").unwrap();
        let start = std::sync::Barrier::new(8);
        std::thread::scope(|s| {
            for i in 0..8 {
                let (r, start, head) = (&r, &start, &head);
                s.spawn(move || {
                    start.wait();
                    r.repo.branch("main", &format!("b{round}-{i}"), Some(head), None, false).unwrap();
                });
            }
        });
    }
    assert_eq!(r.active().len(), 41);
    r.assert_rows_have_files();
}

/// The child of `killed_gc_and_prune_never_leave_a_row_without_its_file`.
#[test]
fn gc_child() {
    let Ok(db) = std::env::var("LB_GC_CHILD_DB") else { return };
    let repo = LocalBranchRepo::open(db).unwrap();
    println!("ready");
    repo.gc_branches(Some(later()), false).unwrap();
    repo.prune_revisions("main", &["auto".into()], 1, &[], false).unwrap();
}

#[test]
fn killed_gc_and_prune_never_leave_a_row_without_its_file() {
    use std::io::BufRead as _;
    let r = Repo::new("kill");
    let mut interrupted = 0;
    for round in 0..40usize {
        r.seed_expired(round, 60);
        let mut child = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["gc_child", "--exact", "--nocapture"])
            .env("LB_GC_CHILD_DB", r.repo.main_path())
            .stdout(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        let mut out = std::io::BufReader::new(child.stdout.take().unwrap()).lines();
        while !out.next().expect("child died early").unwrap().contains("ready") {}
        std::thread::sleep(Duration::from_micros(round as u64 * 700));
        child.kill().unwrap();
        interrupted += usize::from(!child.wait().unwrap().success());
        r.assert_rows_have_files();
    }
    assert!(interrupted > 0, "every run finished before it was killed");
    r.gc();
    r.repo.prune_revisions("main", &["auto".into()], 1, &[], false).unwrap();
    r.gc();
    r.assert_rows_have_files();
    r.assert_no_stray_files();
    assert_eq!(r.listed(), 0);
}

/// Stops the worker threads, also when an assertion fails: the scope waits for them.
struct StopOnDrop<'a>(&'a AtomicBool);
impl Drop for StopOnDrop<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

/// Branches come and go under a few names while `gc` and `prune` run all the time.
#[test]
fn concurrent_gc_prune_and_name_reuse_lose_nothing() {
    let r = Repo::new("stress");
    let (stop, made) = (AtomicBool::new(false), AtomicUsize::new(0));
    std::thread::scope(|s| {
        for w in 0..4 {
            let (r, stop, made) = (&r, &stop, &made);
            s.spawn(move || {
                let mut i = 0;
                while !stop.load(Ordering::Relaxed) {
                    i += 1;
                    // Fails cleanly if `gc` or `prune` takes the new base revision before it is pinned.
                    if r.repo.branch("main", &format!("n{w}-{}", i % 2), None, Some(1), true).is_ok() {
                        made.fetch_add(1, Ordering::Relaxed);
                    }
                }
            });
        }
        for _ in 0..2 {
            s.spawn(|| {
                while !stop.load(Ordering::Relaxed) {
                    let _ = r.repo.gc_branches(Some(later()), false);
                    let _ = r.repo.prune_revisions("main", &[], 1, &[], false);
                    std::thread::sleep(Duration::from_millis(15));
                }
            });
        }
        let _stop = StopOnDrop(&stop);
        // Long enough for real overlap: 40 branches, however slow the disk is (within reason).
        let t = std::time::Instant::now();
        while made.load(Ordering::Relaxed) < 40 && t.elapsed() < Duration::from_secs(60) {
            r.assert_rows_have_files();
            std::thread::sleep(Duration::from_millis(5));
        }
    });
    assert!(made.load(Ordering::Relaxed) > 0, "no branch could be made");
    r.assert_rows_have_files();
}
