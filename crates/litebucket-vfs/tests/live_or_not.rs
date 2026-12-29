//! Is a change live? `apply` commits it at the beginning, writes a copy of the database, and only then tells the catalog. If it's stopped in
//! between, the catalog doesn't know. A program that asks and is told "not live" says so to a person, who does the same change once more.

use std::path::{Path, PathBuf};

use litebucket_vfs::rusqlite::Connection;
use litebucket_vfs::{ChangesetApplyMode, LocalBranchRepo, LogicalMergeOptions, MergeBarrierHooks};

struct Dir(PathBuf);

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct App {
    dir: Dir,
    db: PathBuf,
    repo: LocalBranchRepo,
}

fn exec(path: &Path, sql: &str) {
    Connection::open(path).unwrap().execute_batch(sql).unwrap_or_else(|e| panic!("{e}: {sql}"));
}

impl App {
    /// `stock` is 10, and a branch takes 5 away.
    fn new() -> Self {
        Self::with_encoding("UTF-8")
    }

    fn with_encoding(encoding: &str) -> Self {
        let dir = Dir(std::env::temp_dir().join(format!("live-or-not-{}", uuid::Uuid::new_v4())));
        std::fs::create_dir_all(&dir.0).unwrap();
        let db = dir.0.join("app.sqlite3");
        exec(&db, &format!("PRAGMA encoding = '{encoding}'; PRAGMA journal_mode = WAL; CREATE TABLE items (id INTEGER PRIMARY KEY, stock INTEGER); INSERT INTO items VALUES (1, 10), (2, 10);"));
        let (repo, _) = LocalBranchRepo::init(&db).unwrap();
        exec(Path::new(&repo.branch("main", "work", None, None, false).unwrap().path), "UPDATE items SET stock = stock - 5 WHERE id = 1");
        Self { dir, db, repo }
    }

    fn changeset(&self, mode: ChangesetApplyMode) -> String {
        self.repo.create_changeset_with_binding("work", "main", None, mode, &LogicalMergeOptions::default(), None).unwrap().id
    }

    fn catalog(&self) -> Connection {
        Connection::open(self.dir.0.join(".litebucket/app.sqlite3/catalog.sqlite3")).unwrap()
    }

    /// What the catalog itself says, and nothing else.
    fn in_catalog(&self, id: &str) -> String {
        self.catalog().query_row("SELECT status FROM changesets WHERE id = ?1", [id], |r| r.get(0)).unwrap()
    }

    /// As a kill leaves it. Older versions also put it back to `open` if the copy failed.
    fn catalog_forgets(&self, id: &str, status: &str) {
        self.catalog().execute("UPDATE changesets SET status = ?2, applied_at_ms = NULL WHERE id = ?1", [id, status]).unwrap();
    }

    /// What `pr list` says about the only one.
    fn pr_says(&self) -> (String, String) {
        let [pr] = <[_; 1]>::try_from(self.repo.list_prs(None).unwrap()).unwrap();
        (pr.status, pr.status_from)
    }

    /// The lock that an `apply` or a `pr merge` holds.
    fn lock_files(&self) -> Vec<PathBuf> {
        let files = std::fs::read_dir(self.dir.0.join(".litebucket/app.sqlite3")).unwrap().map(|f| f.unwrap().path());
        files.filter(|f| f.extension().is_some_and(|e| e == "lock") && f.file_name().unwrap().to_str().unwrap().starts_with("apply-")).collect()
    }

    fn stock(&self) -> i64 {
        Connection::open(&self.db).unwrap().query_row("SELECT stock FROM items WHERE id = 1", [], |r| r.get(0)).unwrap()
    }

    /// What `inspect` says, and what the lists say about it with each filter.
    fn says(&self, id: &str) -> (String, String) {
        let one = self.repo.get_changeset(id).unwrap();
        let all = self.repo.list_changesets(None).unwrap();
        let listed = all.iter().find(|c| c.id == id).unwrap();
        assert_eq!((&listed.status, &listed.status_from, listed.applied_at_ms), (&one.status, &one.status_from, one.applied_at_ms));
        for filter in ["open", "applying", "applied", "closed"] {
            let there = self.repo.list_changesets(Some(filter)).unwrap().iter().any(|c| c.id == id);
            assert_eq!(there, one.status == filter, "{filter}");
        }
        assert_eq!(one.applied_at_ms.is_some(), one.status == "applied");
        (one.status, one.status_from)
    }
}

fn says(status: &str, from: &str) -> (String, String) {
    (status.into(), from.into())
}

/// The change is live, and then the copy can't be written, as on a full disk.
#[test]
fn a_copy_that_fails_never_makes_a_live_change_open_again() {
    for mode in [ChangesetApplyMode::Reconcile, ChangesetApplyMode::Exact] {
        let app = App::new();
        let id = app.changeset(mode);
        let copies = app.dir.0.join(".litebucket/app.sqlite3/revisions");
        let away = app.dir.0.join("away");
        // The copies that `apply` needs are open by now. Another one can't be made in a file.
        let no_room = || {
            std::fs::rename(&copies, &away).unwrap();
            std::fs::write(&copies, "").unwrap();
        };
        let hooks = MergeBarrierHooks { on_after_target_snapshot_before_lock: Some(&no_room), ..Default::default() };
        let error = app.repo.apply_changeset_with_hooks(&id, &LogicalMergeOptions::default(), &hooks).unwrap_err().to_string();
        assert!(error.contains("the change is live in 'main'. Only the copy of the database after it couldn't be stored"), "{error}");
        assert_eq!(app.stock(), 5);
        assert_eq!(app.says(&id), says("applied", "catalog"));
        assert!(app.repo.apply_changeset_bound(&id, false).unwrap_err().to_string().contains("already applied"));
        assert_eq!(app.stock(), 5);
    }
}

/// An `apply` that fails before anything is live changes nothing, and it can be tried again.
#[test]
fn a_refused_change_is_open_again() {
    let app = App::new();
    let id = app.changeset(ChangesetApplyMode::Reconcile);
    let never = LogicalMergeOptions { validate_sql: vec!["SELECT count(*) FROM items WHERE stock < 6".into()], ..Default::default() };
    assert!(!app.repo.apply_changeset(&id, &never).is_ok_and(|m| m.applied));
    assert_eq!((app.stock(), app.in_catalog(&id), app.says(&id)), (10, "open".into(), says("open", "catalog")));
    assert_eq!(app.repo.apply_changeset_bound(&id, false).unwrap().mode, "three_way");
    assert_eq!((app.stock(), app.says(&id)), (5, says("applied", "catalog")));
}

/// The same for `pr merge`. Here the catalog can't take the new copy.
#[test]
fn a_pr_whose_copy_fails_is_merged() {
    let app = App::new();
    let pr = app.repo.create_pr("work", "main", "less stock", "me").unwrap();
    app.catalog().execute_batch("CREATE TRIGGER full BEFORE INSERT ON revisions WHEN new.label LIKE 'merge:%' BEGIN SELECT RAISE(ABORT, 'no room'); END").unwrap();
    let error = app.repo.merge_pr(&pr.id, &LogicalMergeOptions::default(), false).unwrap_err().to_string();
    assert!(error.contains("the change is live in 'main'") && error.contains("no room"), "{error}");
    let status = || app.repo.list_prs(None).unwrap().iter().map(|p| (p.status.clone(), p.status_from.clone())).collect::<Vec<_>>();
    assert_eq!((app.stock(), status(), app.says(&pr.changeset_id)), (5, vec![says("merged", "catalog")], says("applied", "catalog")));

    // One that fails before anything is live is open again.
    exec(Path::new(&app.repo.branch("main", "more", None, None, false).unwrap().path), "UPDATE items SET stock = -1 WHERE id = 2");
    let pr = app.repo.create_pr("more", "main", "none left", "me").unwrap();
    let never = LogicalMergeOptions { validate_sql: vec!["SELECT count(*) FROM items WHERE stock < 0".into()], ..Default::default() };
    assert!(!app.repo.merge_pr(&pr.id, &never, false).is_ok_and(|m| m.applied));
    assert_eq!((status()[0].clone(), app.says(&pr.changeset_id)), (says("open", "catalog"), says("open", "catalog")));
}

#[test]
fn what_a_kill_leaves_behind_is_answered_by_the_live_database() {
    for mode in [ChangesetApplyMode::Reconcile, ChangesetApplyMode::Exact] {
        for left in ["applying", "open"] {
            // Before the COMMIT: it isn't live, and nobody says so. `apply` does it once.
            let app = App::new();
            let id = app.changeset(mode);
            app.catalog_forgets(&id, left);
            assert_eq!(app.says(&id), says(left, "catalog"));
            assert_eq!(app.repo.apply_changeset_bound(&id, false).unwrap().mode, "three_way");
            assert_eq!((app.stock(), app.says(&id)), (5, says("applied", "catalog")));

            // After it. Asking changes nothing, neither in the catalog nor in the live database.
            app.catalog_forgets(&id, left);
            let live = std::fs::read(&app.db).unwrap();
            assert_eq!(app.says(&id), says("applied", "live database"));
            assert_eq!((app.in_catalog(&id).as_str(), std::fs::read(&app.db).unwrap() == live), (left, true));
            // The mark is the truth, also if somebody has put the old value back since.
            exec(&app.db, "UPDATE items SET stock = 10 WHERE id = 1");
            assert_eq!(app.says(&id), says("applied", "live database"));
            assert_eq!(app.repo.apply_changeset_bound(&id, false).unwrap().mode, "idempotent_recovered");
            assert_eq!((app.stock(), app.in_catalog(&id).as_str()), (10, "applied"));
        }
    }
}

/// Taking back works, whatever the catalog knows. The cleanup keeps what that needs.
#[test]
fn a_change_that_only_the_live_database_knows_can_be_taken_back() {
    let app = App::new();
    let id = app.changeset(ChangesetApplyMode::Reconcile);
    app.repo.apply_changeset_bound(&id, false).unwrap();
    app.catalog_forgets(&id, "applying");
    app.repo.gc_branches(None, false).unwrap();
    app.repo.prune_revisions("main", &["initial".into()], 1, &[], false).unwrap();
    let rec = app.repo.get_changeset(&id).unwrap();
    let back = app.repo.revert_revisions(&rec.base_rev_id, &rec.source_rev_id, "main", &LogicalMergeOptions::default()).unwrap();
    assert!(back.applied);
    assert_eq!(app.stock(), 10);
    // It isn't done again by an `apply` that comes too late.
    assert_eq!(app.repo.apply_changeset_bound(&id, false).unwrap().mode, "idempotent_recovered");
    assert_eq!(app.stock(), 10);
}

#[test]
fn a_pr_that_is_live_is_merged() {
    for (left, changeset_left) in [("merging", "open"), ("open", "open"), ("merging", "applying")] {
        let app = App::new();
        let pr = app.repo.create_pr("work", "main", "less stock", "me").unwrap();
        let status = |filter: Option<&str>| app.repo.list_prs(filter).unwrap().iter().map(|p| (p.status.clone(), p.status_from.clone(), p.merged_at_ms.is_some())).collect::<Vec<_>>();
        assert_eq!(status(None), [("open".to_string(), "catalog".to_string(), false)]);
        assert!(app.repo.merge_pr(&pr.id, &LogicalMergeOptions::default(), false).unwrap().applied);
        app.catalog().execute("UPDATE data_prs SET status = ?1, merged_at_ms = NULL", [left]).unwrap();
        app.catalog_forgets(&pr.changeset_id, changeset_left);
        assert_eq!(status(None), [("merged".to_string(), "live database".to_string(), true)]);
        assert_eq!((status(Some("open")).len(), status(Some("merging")).len(), status(Some("merged")).len()), (0, 0, 1));
        assert_eq!(app.says(&pr.changeset_id), says("applied", "live database"));

        // Neither the `pr` nor its changeset is done a second time.
        exec(&app.db, "UPDATE items SET stock = 10 WHERE id = 1");
        assert_eq!(app.repo.merge_pr(&pr.id, &LogicalMergeOptions::default(), false).unwrap().mode, "idempotent_recovered");
        app.catalog_forgets(&pr.changeset_id, changeset_left);
        assert_eq!(app.repo.apply_changeset_bound(&pr.changeset_id, false).unwrap().mode, "idempotent_recovered");
        assert_eq!((app.stock(), status(None)[0].1.as_str()), (10, "catalog"));
    }
}

/// A kill in the middle of the COMMIT, when the disk is busy: the transaction is complete in the WAL, and nobody has been told. The next
/// write goes over it. Without one it counts as soon as all programs have ended, after a restart for example.
#[test]
fn a_commit_that_nobody_sees_yet_is_not_a_no() {
    for (way, encoding, then) in [
        ("apply", "UTF-8", "restart"),
        ("apply", "UTF-8", "write"),
        ("apply", "UTF-8", "again"),
        ("pr merge", "UTF-8", "restart"),
        ("pr merge", "UTF-8", "write"),
        ("pr merge", "UTF-8", "again"),
        ("apply", "UTF-8", "close"),
        ("pr merge", "UTF-8", "close"),
        ("apply", "UTF-16le", "restart"),
        ("apply", "UTF-16be", "restart"),
    ] {
        let what = format!("{way}, {encoding}, then {then}");
        let app = App::with_encoding(encoding);
        let pr = app.repo.create_pr("work", "main", "less stock", "me").unwrap();
        let id = pr.changeset_id.clone();
        let run = || if way == "apply" { app.repo.apply_changeset_bound(&id, false) } else { app.repo.merge_pr(&pr.id, &LogicalMergeOptions::default(), false) };
        // A quiet app that has the database open. What it knows of the WAL is at the beginning of the `-shm`.
        let quiet = Connection::open(&app.db).unwrap();
        quiet.execute_batch("INSERT INTO items VALUES (9, 9)").unwrap();
        let stock = || quiet.query_row("SELECT stock FROM items WHERE id = 1", [], |r| r.get::<_, i64>(0)).unwrap();
        assert_eq!(stock(), 10);
        let shm = PathBuf::from(format!("{}-shm", app.db.display()));
        let told = std::fs::read(&shm).unwrap()[..136].to_vec();
        run().unwrap();
        // As the kill leaves it: each of the two only tells the catalog about its own.
        app.catalog_forgets(&id, if way == "apply" { "applying" } else { "open" });
        app.catalog().execute("UPDATE data_prs SET status = ?1, merged_at_ms = NULL", [if way == "apply" { "open" } else { "merging" }]).unwrap();
        {
            use std::io::Write;
            std::fs::OpenOptions::new().write(true).open(&shm).unwrap().write_all(&told).unwrap();
        }
        assert_eq!(stock(), 10, "{what}: nobody sees it");

        let error = app.repo.get_changeset(&id).unwrap_err().to_string();
        assert!(error.contains("nobody knows whether this change is live") && error.contains("in the middle of its COMMIT"), "{what}: {error}");
        assert_eq!((app.repo.list_changesets(None).unwrap()[0].status.as_str(), app.pr_says().0.as_str()), ("unknown", "unknown"), "{what}");
        // As after a crash: what is on the disk, and nobody has it open.
        let after_a_restart = || {
            let after = app.dir.0.join("after.sqlite3");
            for end in ["", "-wal"] {
                std::fs::copy(format!("{}{end}", app.db.display()), format!("{}{end}", after.display())).unwrap();
            }
            Connection::open(&after).unwrap().query_row("SELECT stock FROM items WHERE id = 1", [], |r| r.get::<_, i64>(0)).unwrap()
        };
        match then {
            "restart" => assert_eq!(after_a_restart(), 5, "{what}: this test doesn't leave what a kill leaves"),
            "close" => {
                app.repo.close_changeset(&id).unwrap();
                assert_eq!((stock(), after_a_restart(), app.says(&id), app.pr_says()), (10, 10, says("closed", "catalog"), says("closed", "catalog")), "{what}");
            }
            "write" => {
                quiet.execute_batch("UPDATE items SET stock = 11 WHERE id = 9").unwrap();
                assert_eq!((stock(), app.in_catalog(&id), app.says(&id)), (10, app.in_catalog(&id), says(&app.in_catalog(&id), "catalog")), "{what}");
                assert_eq!(app.pr_says(), says(if way == "apply" { "open" } else { "merging" }, "catalog"), "{what}");
            }
            _ => {
                assert_eq!(run().unwrap().mode, "three_way", "{what}");
                assert_eq!((stock(), app.says(&id), app.pr_says()), (5, says("applied", "catalog"), says("merged", "catalog")), "{what}");
            }
        }
    }
}

/// The app itself has a slow disk, and its COMMIT takes long. That's somebody else's commit, and says nothing about ours.
#[test]
fn a_slow_commit_of_the_app_is_not_ours() {
    let app = App::new();
    let id = app.changeset(ChangesetApplyMode::Reconcile);
    let quiet = Connection::open(&app.db).unwrap();
    quiet.execute_batch("INSERT INTO items VALUES (9, 9)").unwrap();
    let shm = PathBuf::from(format!("{}-shm", app.db.display()));
    let told = std::fs::read(&shm).unwrap()[..136].to_vec();
    quiet.execute_batch("UPDATE items SET stock = 11 WHERE id = 9").unwrap();
    {
        use std::io::Write;
        std::fs::OpenOptions::new().write(true).open(&shm).unwrap().write_all(&told).unwrap();
    }
    app.catalog_forgets(&id, "applying");
    assert_eq!(app.says(&id), says("applying", "catalog"));
}

/// `changeset apply` and `pr merge` make the same change live. Whichever comes first, the other one does nothing. Both write both names, and look
/// for both: older versions only write their own, and only look for that.
#[test]
fn a_change_is_never_done_twice_under_its_other_name() {
    for (first, stopped, older) in [("apply", false, false), ("apply", true, false), ("apply", true, true), ("pr merge", false, false), ("pr merge", true, false), ("pr merge", true, true)] {
        let what = format!("first {first}, stopped {stopped}, by an older version {older}");
        let app = App::new();
        let pr = app.repo.create_pr("work", "main", "less stock", "me").unwrap();
        let id = pr.changeset_id.clone();
        let apply = || app.repo.apply_changeset_bound(&id, false);
        let merge = || app.repo.merge_pr(&pr.id, &LogicalMergeOptions::default(), false);
        assert_eq!(if first == "apply" { apply() } else { merge() }.unwrap().mode, "three_way", "{what}");
        let names = || Connection::open(&app.db).unwrap().query_row("SELECT group_concat(changeset_id) FROM (SELECT * FROM _litebucket_applied_changesets ORDER BY 1)", [], |r| r.get::<_, String>(0)).unwrap();
        assert_eq!(names(), format!("{id},pr:{}", pr.id), "{what}");
        if older {
            exec(&app.db, &format!("DELETE FROM _litebucket_applied_changesets WHERE changeset_id {} 'pr:%'", if first == "apply" { "LIKE" } else { "NOT LIKE" }));
        }
        if stopped {
            app.catalog_forgets(&id, if first == "apply" { "applying" } else { "open" });
            app.catalog().execute("UPDATE data_prs SET status = ?1, merged_at_ms = NULL", [if first == "apply" { "open" } else { "merging" }]).unwrap();
        }
        // The shop has filled it up since.
        exec(&app.db, "UPDATE items SET stock = 10 WHERE id = 1");
        let from = if stopped { "live database" } else { "catalog" };
        assert_eq!((app.says(&id), app.pr_says()), (says("applied", from), says("merged", from)), "{what}");
        let second = if first == "apply" { merge() } else { apply() };
        match second {
            Ok(done) => assert_eq!((done.mode.as_str(), done.rows_updated, stopped), ("idempotent_recovered", 0, true), "{what}"),
            Err(e) => assert!(!stopped && (e.to_string().contains("already applied") || e.to_string().contains("is 'merged'")), "{what}: {e}"),
        }
        assert_eq!((app.stock(), app.says(&id), app.pr_says()), (10, says("applied", "catalog"), says("merged", "catalog")), "{what}");
    }
}

/// The other one comes between our look and our write. An older version doesn't know our lock, so the look inside the transaction has to notice.
#[test]
fn a_change_is_never_done_twice_at_the_same_moment() {
    for first in ["apply", "pr merge"] {
        let app = App::new();
        let pr = app.repo.create_pr("work", "main", "less stock", "me").unwrap();
        let in_between = || {
            app.lock_files().iter().for_each(|lock| std::fs::remove_file(lock).unwrap());
            let other = LocalBranchRepo::open(&app.db).unwrap();
            let done = if first == "apply" { other.apply_changeset_bound(&pr.changeset_id, false) } else { other.merge_pr(&pr.id, &LogicalMergeOptions::default(), false) };
            assert_eq!(done.unwrap().mode, "three_way");
            exec(&app.db, "UPDATE items SET stock = 10 WHERE id = 1");
            // An older version tells the catalog only about its own.
            if first == "apply" {
                app.catalog().execute("UPDATE data_prs SET status = 'open', merged_at_ms = NULL", []).unwrap();
            }
        };
        let ours = if first == "apply" {
            app.repo.merge_pr_with_hook(&pr.id, &LogicalMergeOptions::default(), false, Some(&in_between))
        } else {
            let hooks = MergeBarrierHooks { on_after_target_snapshot_before_lock: Some(&in_between), ..Default::default() };
            app.repo.apply_changeset_with_hooks(&pr.changeset_id, &LogicalMergeOptions::default(), &hooks)
        };
        assert_eq!(ours.unwrap().mode, "idempotent_recovered", "{first}");
        assert_eq!((app.stock(), app.says(&pr.changeset_id), app.pr_says()), (10, says("applied", "catalog"), says("merged", "catalog")), "{first}");
    }
}

/// While an `apply` or a `pr merge` is running, or just ending after a kill, the answer can change at any moment. So it's waited for.
#[test]
fn one_that_is_still_running_is_waited_for() {
    for way in ["apply", "pr merge"] {
        let app = App::new();
        let pr = app.repo.create_pr("work", "main", "less stock", "me").unwrap();
        let id = &pr.changeset_id;
        let answers = std::sync::Mutex::new(Vec::new());
        std::thread::scope(|threads| {
            let ask = || {
                // It has the claim now, and hasn't committed yet.
                for list in [false, true] {
                    let (answers, app) = (&answers, &app);
                    threads.spawn(move || {
                        let began = std::time::Instant::now();
                        let repo = LocalBranchRepo::open(&app.db).unwrap();
                        let status = if list { repo.list_prs(None).unwrap()[0].status.clone() } else { repo.get_changeset(id).unwrap().status };
                        answers.lock().unwrap().push((status, began.elapsed()));
                    });
                }
                // The other way has to wait, too.
                let other = LocalBranchRepo::open(&app.db).unwrap();
                let refused = if way == "apply" { other.merge_pr(&pr.id, &LogicalMergeOptions::default(), false) } else { other.apply_changeset_bound(id, false) };
                assert!(refused.unwrap_err().to_string().contains("somebody else is making it live"), "{way}");
                assert!(answers.lock().unwrap().is_empty(), "{way}: it answered while nobody could know");
            };
            let done = if way == "apply" {
                let hooks = MergeBarrierHooks { on_after_target_snapshot_before_lock: Some(&ask), ..Default::default() };
                app.repo.apply_changeset_with_hooks(id, &LogicalMergeOptions::default(), &hooks)
            } else {
                app.repo.merge_pr_with_hook(&pr.id, &LogicalMergeOptions::default(), false, Some(&ask))
            };
            assert!(done.unwrap().applied, "{way}");
        });
        let mut answers = answers.into_inner().unwrap();
        answers.sort();
        assert_eq!(answers.iter().map(|a| a.0.as_str()).collect::<Vec<_>>(), ["applied", "merged"], "{way}");
        assert!(answers.iter().all(|a| a.1 < std::time::Duration::from_secs(4)), "{way}: {answers:?}");
    }
}

/// If the live database can't be asked, nobody knows. That's never "not live".
#[test]
fn a_live_database_that_cant_be_read_is_never_a_no() {
    for (what, reason) in [("gone", "is missing"), ("empty", "so that may be another database"), ("no database", "not a database"), ("another one", "so that may be another database"), ("locked", "locked")] {
        for left in ["applying", "open"] {
            let app = App::new();
            let id = app.changeset(ChangesetApplyMode::Reconcile);
            let more = [(); 3].map(|()| app.changeset(ChangesetApplyMode::Reconcile));
            let done = app.changeset(ChangesetApplyMode::Reconcile);
            app.repo.apply_changeset_bound(&done, false).unwrap();
            app.catalog_forgets(&id, left);
            for end in ["-wal", "-shm"] {
                let _ = std::fs::remove_file(format!("{}{end}", app.db.display()));
            }
            let mut holder = None;
            match what {
                "gone" => std::fs::remove_file(&app.db).unwrap(),
                "empty" => std::fs::write(&app.db, "").unwrap(),
                "no database" => std::fs::write(&app.db, "this is a text, and a long one, as somebody can put it there by mistake".repeat(40)).unwrap(),
                "another one" => {
                    std::fs::remove_file(&app.db).unwrap();
                    exec(&app.db, "PRAGMA journal_mode = WAL; CREATE TABLE quite_different (id INTEGER)");
                }
                _ => {
                    let c = Connection::open(&app.db).unwrap();
                    c.execute_batch("PRAGMA journal_mode = DELETE; BEGIN EXCLUSIVE; UPDATE items SET stock = 0").unwrap();
                    holder = Some(c);
                }
            }
            let error = app.repo.get_changeset(&id).unwrap_err().to_string();
            assert!(error.contains("nobody knows whether this change is live") && error.contains(reason), "{what}, {left}: {error}");
            // Nobody closes one of those. `close` waits longer, so one locked database is enough.
            if what != "locked" || left == "open" {
                let error = app.repo.close_changeset(&id).unwrap_err().to_string();
                assert!(error.contains("nobody knows whether this change is live") && error.contains(reason), "{what}, {left}: {error}");
                assert_eq!(app.in_catalog(&id), left, "{what}");
            }
            // The rest of it is there all the same.
            let rec = app.repo.inspect_changeset(&id).unwrap();
            assert_eq!((rec.status.as_str(), rec.rows_updated, rec.applied_at_ms), ("unknown", 1, None), "{what}, {left}");
            assert!(rec.status_from.starts_with("nobody knows") && !rec.status_from.contains("s3 error") && error.contains(&rec.status_from), "{what}, {left}: {}", rec.status_from);
            // One command waits 2 s at most, however many changesets there are.
            let began = std::time::Instant::now();
            let (all, unknown) = app.repo.list_changesets_and_unknown(None).unwrap();
            assert!(began.elapsed() < std::time::Duration::from_secs(4), "{what}: {:?}", began.elapsed());
            let of = |id: &str| all.iter().find(|c| c.id == id).unwrap();
            for id in more.iter().chain([&id]) {
                assert!(of(id).status == "unknown" && of(id).status_from.contains("nobody knows"), "{what}, {left}: {}", of(id).status_from);
            }
            assert!(unknown.is_empty(), "{what}: they are in the list");
            // What the catalog knows needs no question.
            assert_eq!((of(&done).status.as_str(), app.repo.get_changeset(&done).unwrap().status.as_str()), ("applied", "applied"), "{what}, {left}");
            if what != "locked" {
                let (open, unknown) = app.repo.list_changesets_and_unknown(Some("open")).unwrap();
                assert_eq!((open.len(), unknown.len()), (0, 4), "{what}, {left}");
            }
            // Asked again when it's there, it answers.
            if holder.take().is_some() {
                assert_eq!(app.repo.get_changeset(&id).unwrap().status, left);
            }
        }
    }
}

/// A migration has renamed the table while the changeset was open, or dropped it. That's no other database if it has our marks.
#[test]
fn a_renamed_table_is_no_other_database() {
    for migration in ["ALTER TABLE items RENAME TO products", "DROP TABLE items"] {
        let app = App::new();
        let done = app.changeset(ChangesetApplyMode::Reconcile);
        app.repo.apply_changeset_bound(&done, false).unwrap();
        let id = app.changeset(ChangesetApplyMode::Reconcile);
        exec(&app.db, migration);
        assert_eq!(app.says(&id), says("open", "catalog"), "{migration}");
    }
    // Without any mark, the other tables say it, as long as all of them are there.
    let app = App::new();
    exec(&app.db, "CREATE TABLE customers (id INTEGER); CREATE TABLE orders (id INTEGER)");
    exec(Path::new(&app.repo.branch("main", "later", None, None, false).unwrap().path), "UPDATE items SET stock = 1");
    let id = app.repo.create_changeset("later", "main", None).unwrap().id;
    exec(&app.db, "ALTER TABLE items RENAME TO products");
    assert_eq!(app.says(&id), says("open", "catalog"));
    exec(&app.db, "DROP TABLE orders");
    assert_eq!(app.repo.inspect_changeset(&id).unwrap().status, "unknown");
    // If it was the only one, nobody can tell. `apply` still says what's wrong with the change, and not that nobody knows.
    let app = App::new();
    let id = app.changeset(ChangesetApplyMode::Reconcile);
    exec(&app.db, "ALTER TABLE items RENAME TO products");
    assert_eq!(app.repo.inspect_changeset(&id).unwrap().status, "unknown");
    let refused = app.repo.apply_changeset_bound(&id, false);
    let said = refused.as_ref().map_or_else(|e| e.to_string(), |m| format!("{:?}", m.conflicts));
    assert!(!refused.is_ok_and(|m| m.applied) && said.contains("items") && !said.contains("nobody knows"), "{said}");
    assert_eq!(app.in_catalog(&id), "open");
}

/// Somebody else has run `apply`, root for example, and only they can open its lock. What's certain without it is said, and nothing else.
#[cfg(unix)]
#[test]
fn a_lock_that_cant_be_opened_is_never_a_no() {
    use std::os::unix::fs::PermissionsExt;
    let app = App::new();
    let id = app.changeset(ChangesetApplyMode::Reconcile);
    app.repo.apply_changeset_bound(&id, false).unwrap();
    let set_mode = |mode| app.lock_files().iter().for_each(|lock| std::fs::set_permissions(lock, std::fs::Permissions::from_mode(mode)).unwrap());
    set_mode(0);
    if std::fs::File::open(&app.lock_files()[0]).is_ok() {
        return; // Root can open everything.
    }
    // The catalog has a final status, or the mark is there.
    assert_eq!(app.says(&id), says("applied", "catalog"));
    app.catalog_forgets(&id, "applying");
    assert_eq!(app.says(&id), says("applied", "live database"));
    exec(&app.db, "DELETE FROM _litebucket_applied_changesets");
    for left in ["open", "applying"] {
        app.catalog_forgets(&id, left);
        let rec = app.repo.inspect_changeset(&id).unwrap();
        assert!(rec.status == "unknown" && rec.status_from.contains("its lock can't be opened (Permission denied"), "{left}: {} {}", rec.status, rec.status_from);
        assert_eq!(app.repo.list_changesets(None).unwrap()[0].status, "unknown", "{left}");
    }
    set_mode(0o600);
    assert_eq!(app.says(&id), says("applying", "catalog"));
}

/// Somebody asks just when an `apply` begins. That's no other `apply`.
#[test]
fn an_apply_waits_for_somebody_who_only_asks() {
    let app = App::new();
    let id = app.changeset(ChangesetApplyMode::Reconcile);
    let never = LogicalMergeOptions { validate_sql: vec!["SELECT count(*) FROM items WHERE stock < 6".into()], ..Default::default() };
    assert!(!app.repo.apply_changeset(&id, &never).is_ok_and(|m| m.applied));
    let asks = std::fs::File::open(&app.lock_files()[0]).unwrap();
    asks.lock_shared().unwrap();
    std::thread::scope(|threads| {
        threads.spawn(|| {
            std::thread::sleep(std::time::Duration::from_millis(150));
            asks.unlock().unwrap();
        });
        assert_eq!(app.repo.apply_changeset_bound(&id, false).unwrap().mode, "three_way");
    });
}

/// The live database goes away while an `apply` writes, and it fails. Nobody knows then what has become of the change, so it isn't open again.
#[test]
fn an_apply_whose_database_goes_away_is_not_open_again() {
    let app = App::new();
    let id = app.changeset(ChangesetApplyMode::Reconcile);
    let away = app.dir.0.join("away");
    let goes = || std::fs::rename(&app.db, &away).unwrap();
    let hooks = MergeBarrierHooks { on_after_target_snapshot_before_lock: Some(&goes), ..Default::default() };
    assert!(app.repo.apply_changeset_with_hooks(&id, &LogicalMergeOptions::default(), &hooks).is_err());
    assert_eq!(app.in_catalog(&id), "applying");
    assert_eq!(app.repo.inspect_changeset(&id).unwrap().status, "unknown");
    std::fs::rename(&away, &app.db).unwrap();
    let stock = app.stock();
    assert_eq!(app.says(&id).0, if stock == 5 { "applied" } else { "applying" }, "stock {stock}");
}

/// The same for a `revert` whose copy can't be stored.
#[test]
fn a_revert_whose_copy_fails_says_that_it_is_live() {
    let app = App::new();
    let rec = app.repo.get_changeset(&app.changeset(ChangesetApplyMode::Reconcile)).unwrap();
    app.repo.apply_changeset_bound(&rec.id, false).unwrap();
    app.catalog().execute_batch("CREATE TRIGGER full BEFORE INSERT ON revisions WHEN new.label LIKE 'revert:%' BEGIN SELECT RAISE(ABORT, 'no room'); END").unwrap();
    let error = app.repo.revert_revisions(&rec.base_rev_id, &rec.source_rev_id, "main", &LogicalMergeOptions::default()).unwrap_err().to_string();
    assert!(error.contains("the revert is live in 'main'. Only the copy of the database after it couldn't be stored") && error.contains("no room"), "{error}");
    assert_eq!(app.stock(), 10);
}

/// The disk is full as soon as the change is live, so not even the catalog can be told. The error says that it's live.
#[test]
fn a_catalog_that_cant_be_told_is_no_no() {
    let app = App::new();
    let id = app.changeset(ChangesetApplyMode::Reconcile);
    app.catalog().execute_batch("CREATE TRIGGER full BEFORE UPDATE ON changesets WHEN new.status = 'applied' BEGIN SELECT RAISE(ABORT, 'no room'); END").unwrap();
    let error = app.repo.apply_changeset_bound(&id, false).unwrap_err().to_string();
    assert!(error.contains("the change is live in 'main'. Only the catalog couldn't be told") && error.contains("no room"), "{error}");
    assert_eq!((app.stock(), app.in_catalog(&id), app.says(&id)), (5, "applying".into(), says("applied", "live database")));
}

/// A change that only makes a new table finds none of its tables in the live database. That's not another one.
#[test]
fn a_new_table_is_no_other_database() {
    let app = App::new();
    exec(&app.repo.branch_path("work").unwrap(), "UPDATE items SET stock = 10; CREATE TABLE notes (id INTEGER PRIMARY KEY, text TEXT); INSERT INTO notes VALUES (1, 'new')");
    let id = app.changeset(ChangesetApplyMode::Reconcile);
    assert_eq!(app.says(&id), says("open", "catalog"));
    // Also if the copy of the state before is gone, which says what other tables there were.
    let copies = app.dir.0.join(".litebucket/app.sqlite3/revisions");
    std::fs::rename(&copies, app.dir.0.join("away")).unwrap();
    assert_eq!(app.says(&id), says("open", "catalog"));
    let _ = std::fs::remove_dir(&copies);
    std::fs::rename(app.dir.0.join("away"), &copies).unwrap();
    assert!(app.repo.apply_changeset_bound(&id, false).unwrap().applied);
    app.catalog_forgets(&id, "applying");
    assert_eq!(app.says(&id), says("applied", "live database"));
}

/// A change for a branch that was deleted since is what the catalog says.
#[test]
fn a_deleted_target_needs_no_question() {
    let app = App::new();
    app.repo.branch("main", "staging", None, None, false).unwrap();
    let id = app.repo.create_changeset_with_binding("work", "staging", Some(&app.repo.get_changeset(&app.changeset(ChangesetApplyMode::Reconcile)).unwrap().base_rev_id), ChangesetApplyMode::Reconcile, &LogicalMergeOptions::default(), None).unwrap().id;
    app.repo.shred_branch("staging").unwrap();
    assert_eq!(app.says(&id), says("open", "catalog"));
}

/// `--no-copy`: the change goes live as always, only the copy after it is missing. It can still be taken back alone.
#[test]
fn without_a_copy_the_change_is_live_and_can_be_taken_back() {
    for mode in [ChangesetApplyMode::Exact, ChangesetApplyMode::Reconcile] {
        let app = App::new();
        let id = app.changeset(mode);
        let copies = || std::fs::read_dir(app.dir.0.join(".litebucket/app.sqlite3/revisions")).unwrap().count();
        let before = (copies(), app.repo.log(Some("main"), 100).unwrap().len());
        let apply = || app.repo.apply_changeset_without_copy(&id, &app.repo.bound_options(&id, false).unwrap());

        let report = apply().unwrap();
        assert_eq!((report.mode.as_str(), report.applied, report.rows_updated, report.new_target_rev_id), ("three_way", true, 1, None));
        assert_eq!((copies(), app.repo.log(Some("main"), 100).unwrap().len()), before);
        assert_eq!((app.stock(), app.in_catalog(&id)), (5, "applied".into()));
        assert!(apply().unwrap_err().to_string().contains("already applied"));

        // Stopped before the catalog heard of it.
        app.catalog_forgets(&id, "applying");
        assert_eq!(app.repo.inspect_changeset(&id).unwrap().status, "applied");
        let again = apply().unwrap();
        assert_eq!((again.mode.as_str(), again.new_target_rev_id, app.stock()), ("idempotent_recovered", None, 5));

        // Somebody has changed another row since.
        exec(&app.db, "UPDATE items SET stock = 99 WHERE id = 2");
        let rec = app.repo.inspect_changeset(&id).unwrap();
        assert!(app.repo.revert_revisions(&rec.base_rev_id, &rec.source_rev_id, "main", &LogicalMergeOptions::default()).unwrap().applied);
        let other: i64 = Connection::open(&app.db).unwrap().query_row("SELECT stock FROM items WHERE id = 2", [], |r| r.get(0)).unwrap();
        assert_eq!((app.stock(), other), (10, 99));
    }

    // Only if somebody asks for it.
    let app = App::new();
    let id = app.changeset(ChangesetApplyMode::Exact);
    assert!(app.repo.apply_changeset_bound(&id, false).unwrap().new_target_rev_id.is_some());
}

/// Closing one ends it: nobody can make it live any more, and its copies go if nobody else needs them.
#[test]
fn a_closed_changeset_never_goes_live() {
    for left in ["open", "applying"] {
        let app = App::new();
        // Where the disk can clone files, a branch uses the newest copy of `main` again if nothing has changed. This one gets its own.
        exec(&app.db, "PRAGMA user_version = 7");
        exec(Path::new(&app.repo.branch("main", "later", None, None, false).unwrap().path), "UPDATE items SET stock = 5 WHERE id = 1");
        let pr = app.repo.create_pr("later", "main", "less stock", "me").unwrap();
        let rec = app.repo.get_changeset(&pr.changeset_id).unwrap();
        let id = rec.id.as_str();
        app.catalog_forgets(id, left);
        let copies = || [&rec.base_rev_id, &rec.source_rev_id].map(|rev| app.dir.0.join(format!(".litebucket/app.sqlite3/revisions/{rev}.sqlite3")).exists());

        // The branch still needs both.
        let closed = app.repo.close_changeset(id).unwrap();
        assert_eq!((closed.reclaimed_bytes, closed.removed_rev_ids.len(), closed.kept_rev_ids.len(), copies()), (0, 0, 2, [true, true]), "{left}");
        assert_eq!(closed.was_begun, left == "applying");
        assert_eq!((app.says(id), app.pr_says()), (says("closed", "catalog"), says("closed", "catalog")), "{left}");
        let refused = [
            app.repo.apply_changeset_bound(id, false).map(|_| ()),
            app.repo.apply_changeset_bound(id, true).map(|_| ()),
            app.repo.validate_changeset(id, &LogicalMergeOptions::default()).map(|_| ()),
            app.repo.merge_pr(&pr.id, &LogicalMergeOptions::default(), false).map(|_| ()),
        ];
        assert!(refused.iter().all(|r| r.as_ref().is_err_and(|e| e.to_string().contains("closed"))), "{left}: {refused:?}");
        let version: i64 = Connection::open(&app.db).unwrap().query_row("PRAGMA user_version", [], |r| r.get(0)).unwrap();
        assert_eq!((app.stock(), version), (10, 7), "{left}: nothing has changed");

        // `main` has another copy as its newest one, and the branch is gone. Now nobody needs them.
        app.repo.checkpoint("main", None).unwrap();
        app.repo.shred_branch("later").unwrap();
        let on_disk = |dir: PathBuf| std::fs::read_dir(dir).unwrap().map(|e| e.unwrap().metadata().unwrap().len()).sum::<u64>();
        let before = on_disk(app.dir.0.join(".litebucket/app.sqlite3/revisions"));
        let closed = app.repo.close_changeset(id).unwrap();
        assert_eq!(closed.reclaimed_bytes, before - on_disk(app.dir.0.join(".litebucket/app.sqlite3/revisions")), "{left}: {closed:?}");
        assert!(closed.reclaimed_bytes > 0 && closed.kept_rev_ids.is_empty(), "{left}: {closed:?}");
        assert_eq!((closed.removed_rev_ids.len(), copies(), app.says(id)), (2, [false, false], says("closed", "catalog")), "{left}");
        assert_eq!(app.repo.close_changeset(id).unwrap().reclaimed_bytes, 0, "{left}");
    }
}

/// One that is live is never closed, whatever the catalog says. It becomes `applied`, and can still be taken back. After an `apply` without a
/// copy, its own two copies are the only way back.
#[test]
fn a_live_change_is_never_closed() {
    for (left, copy) in [("open", true), ("applying", true), ("applied", true), ("open", false), ("applying", false), ("applied", false)] {
        let app = App::new();
        let [id, other] = [(); 2].map(|()| app.changeset(ChangesetApplyMode::Reconcile));
        if copy {
            app.repo.apply_changeset_bound(&id, false).unwrap();
        } else {
            app.repo.apply_changeset_without_copy(&id, &app.repo.bound_options(&id, false).unwrap()).unwrap();
        }
        if left != "applied" {
            app.catalog_forgets(&id, left);
        }
        let error = app.repo.close_changeset(&id).unwrap_err().to_string();
        assert!(error.contains("went live in 'main'"), "{left}: {error}");
        assert_eq!((app.in_catalog(&id), app.stock()), ("applied".into(), 5), "{left}");

        // Another one from the same branch has the same copy of the state before. Closing that leaves it there.
        app.repo.shred_branch("work").unwrap();
        let closed = app.repo.close_changeset(&other).unwrap();
        let rec = app.repo.get_changeset(&id).unwrap();
        assert_eq!((closed.removed_rev_ids.len(), closed.kept_rev_ids), (1, vec![rec.base_rev_id.clone()]), "{left}");
        assert!(app.repo.revert_revisions(&rec.base_rev_id, &rec.source_rev_id, "main", &LogicalMergeOptions::default()).unwrap().applied, "{left}");
        assert_eq!(app.stock(), 10, "{left}");
    }
}

/// An `apply` is running, and somebody wants to close it. One of the two wins.
#[test]
fn nobody_closes_a_change_that_is_going_live() {
    let app = App::new();
    let id = app.changeset(ChangesetApplyMode::Reconcile);
    let close = || {
        let error = LocalBranchRepo::open(&app.db).unwrap().close_changeset(&id).unwrap_err().to_string();
        assert!(error.contains("somebody else is making it live"), "{error}");
    };
    let hooks = MergeBarrierHooks { on_before_target_snapshot: Some(&close), ..Default::default() };
    assert!(app.repo.apply_changeset_with_hooks(&id, &LogicalMergeOptions::default(), &hooks).unwrap().applied);
    assert_eq!((app.stock(), app.says(&id)), (5, says("applied", "catalog")));
}

/// A checkpoint that somebody made on purpose isn't ours to delete.
#[test]
fn closing_leaves_a_checkpoint_of_the_users_own() {
    let app = App::new();
    let mine = app.repo.checkpoint("main", Some("before the big change")).unwrap().rev_id;
    exec(Path::new(&app.repo.branch("main", "later", Some(&mine), None, false).unwrap().path), "UPDATE items SET stock = 1");
    let id = app.repo.create_changeset("later", "main", None).unwrap().id;
    app.repo.checkpoint("main", None).unwrap();
    app.repo.shred_branch("later").unwrap();
    let closed = app.repo.close_changeset(&id).unwrap();
    assert_eq!((closed.removed_rev_ids.len(), closed.kept_rev_ids), (1, vec![mine.clone()]));
    assert!(app.repo.verify(&mine).unwrap().ok);
}

/// Many closed ones cost one look at the live database, and nobody waits for the app. One that an older version made live at the last moment is
/// `applied` all the same.
#[test]
fn closed_ones_wait_for_nobody() {
    let app = App::new();
    let ids = [(); 20].map(|()| app.repo.create_pr("work", "main", "less stock", "me").unwrap()).map(|pr| (pr.id, pr.changeset_id));
    for (_, id) in &ids {
        app.repo.close_changeset(id).unwrap();
    }
    let holder = Connection::open(&app.db).unwrap();
    holder.execute_batch("PRAGMA journal_mode = DELETE; BEGIN EXCLUSIVE; UPDATE items SET stock = 0 WHERE id = 2").unwrap();
    let began = std::time::Instant::now();
    let all = app.repo.list_changesets(None).unwrap();
    let one = app.repo.get_changeset(&ids[0].1).unwrap();
    assert!(began.elapsed() < std::time::Duration::from_secs(1), "{:?}", began.elapsed());
    assert!(all.len() == 20 && all.iter().chain([&one]).all(|c| c.status == "closed" && c.status_from.contains("can't be asked") && c.status_from.contains("locked")), "{}", one.status_from);
    holder.execute_batch("ROLLBACK").unwrap();

    assert!(app.repo.list_changesets(None).unwrap().iter().all(|c| (c.status.as_str(), c.status_from.as_str()) == ("closed", "catalog")));
    // One by its own name, and one by that of its `pr`.
    exec(&app.db, "CREATE TABLE _litebucket_applied_changesets (changeset_id TEXT PRIMARY KEY, applied_rev_id TEXT NOT NULL, applied_at_ms INTEGER NOT NULL)");
    exec(&app.db, &format!("INSERT INTO _litebucket_applied_changesets VALUES ('{}', '', 1), ('pr:{}', '', 2)", ids[3].1, ids[7].0));
    for (n, (_, id)) in ids.iter().enumerate() {
        assert_eq!(app.says(id), if n == 3 || n == 7 { says("applied", "live database") } else { says("closed", "catalog") }, "{n}");
    }
}
