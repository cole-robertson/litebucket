//! A local `merge` works out which rows the branch changed, and then reads those rows. Both have to be
//! about the same state of the branch, and the rows have to be looked up the way the target stores them.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use litebucket_vfs::rusqlite::types::{FromSql, Value};
use litebucket_vfs::rusqlite::{Connection, Row};
use litebucket_vfs::{
    ChangesetApplyMode, LocalBranchRepo, LogicalMergeOptions, MergeBarrierHooks, MergeConflictPolicy, apply_merge_plan_atomic, build_logical_changeset,
    plan_changeset_against_target, plan_three_way_merge, set_at_place_for_test,
};

#[path = "support/random_changes.rs"]
mod random_changes;
use random_changes::{Rng, backfill, change, key_of, tables};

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

/// `id INTEGER PRIMARY KEY` is the rowid. With `DESC` behind it, or as `id INT PRIMARY KEY`, it is not. When main was rebuilt from the
/// first to one of these, the branch's rowid ranges say nothing about main's rows.
#[test]
fn a_target_with_a_rebuilt_key_still_gets_every_change() {
    for (key, merges) in [("INTEGER PRIMARY KEY DESC", true), ("INT PRIMARY KEY", false)] {
        for dry_run in [true, false] {
            let (_dir, db, repo, work) = repo("INTEGER PRIMARY KEY");
            exec(&work, "DELETE FROM t WHERE id = 10; UPDATE t SET v = 'branch' WHERE id = 1000");
            exec(
                &db,
                &format!(
                    "CREATE TABLE t2 (id {key}, v TEXT, pad TEXT);
                     INSERT INTO t2 SELECT * FROM t ORDER BY id DESC; DROP TABLE t; ALTER TABLE t2 RENAME TO t;"
                ),
            );
            assert_eq!(one::<i64>(&db, "SELECT rowid FROM t WHERE id = 10"), 1991, "{key} is the rowid");
            let opts = LogicalMergeOptions { dry_run, ..Default::default() };
            let r = repo.merge("work", "main", None, &opts).unwrap();
            let there = |sql: &str| one::<i64>(&db, &format!("SELECT count(*) FROM t WHERE {sql}"));
            if merges {
                assert_eq!((r.rows_deleted, r.rows_updated, r.conflicts.len()), (1, 1, 0), "{key}, dry run: {dry_run}");
            } else {
                // The key has another type, and then the whole table is refused.
                assert!(!r.applied && r.conflicts.len() == 1, "{r:?}");
                assert_eq!((r.conflicts[0].kind.as_str(), r.conflicts[0].table.as_str()), ("schema_conflict", "t"));
                assert!(r.conflicts[0].detail.as_ref().unwrap().contains("target altered table 't' incompatibly while branch modified its rows"), "{r:?}");
            }
            let merged = i64::from(merges && !dry_run);
            assert_eq!((there("id = 10"), there("id = 1000 AND v = 'branch'"), there("v = 'v'")), (1 - merged, merged, 2000 - 2 * merged), "{key}, dry run: {dry_run}");
        }
    }
}

/// Every insert into an `AUTOINCREMENT` table also changes `sqlite_sequence`. That's no reason to read
/// all other tables with the write lock held.
#[test]
fn an_insert_into_an_autoincrement_table_reads_no_other_table() {
    let dir = Dir::new();
    let db = dir.0.join("app.sqlite3");
    exec(&db, "PRAGMA journal_mode = WAL;");
    for t in ["posts", "comments", "users"] {
        exec(&db, &format!("CREATE TABLE {t} (id INTEGER PRIMARY KEY AUTOINCREMENT, v TEXT); CREATE INDEX {t}_v ON {t} (v); INSERT INTO {t} (v) VALUES ('a'), ('b');"));
    }
    let (repo, _) = LocalBranchRepo::init(&db).unwrap();
    let work = PathBuf::from(repo.branch("main", "work", None, None, false).unwrap().path);
    exec(&work, "INSERT INTO posts (v) VALUES ('new');");
    exec(&db, "INSERT INTO users (v) VALUES ('meanwhile');");
    let merged = repo.merge("work", "main", None, &LogicalMergeOptions::default()).unwrap();
    assert_eq!((merged.rows_inserted, merged.tables_skipped), (1, 2), "{merged:?}");
    assert_eq!(one::<String>(&db, "SELECT group_concat(name || seq) FROM (SELECT * FROM sqlite_sequence ORDER BY name)"), "comments2,posts3,users3");
}

/// One row of a large table has changed, or a hundred all over it. Whoever reads all the others comes across a text that isn't one.
#[test]
fn a_changeset_and_revert_read_only_what_has_changed() {
    for (which, rows) in [("id = 5", 1), ("id % 40 = 5", 100)] {
        let dir = Dir::new();
        let db = dir.0.join("app.sqlite3");
        exec(&db, "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT);
                   WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 4000) INSERT INTO t SELECT i, hex(zeroblob(100)) FROM s;
                   UPDATE t SET a = CAST(x'ff' AS TEXT) WHERE id = 1025");
        let (repo, _) = LocalBranchRepo::init(&db).unwrap();
        let work = PathBuf::from(repo.branch("main", "work", None, None, false).unwrap().path);
        exec(&work, &format!("UPDATE t SET a = 'new' WHERE {which} AND id <> 1005"));
        let rows = rows - usize::from(rows > 1);
        let changeset = repo.create_changeset("work", "main", None).unwrap();
        assert_eq!((changeset.rows_inserted, changeset.rows_updated, changeset.rows_deleted), (0, rows, 0));
        assert!(repo.validate_changeset(&changeset.id, &LogicalMergeOptions::default()).unwrap().valid);
        assert!(repo.apply_changeset(&changeset.id, &LogicalMergeOptions::default()).unwrap().applied);
        let new = || one::<i64>(&db, "SELECT count(*) FROM t WHERE a = 'new'") as usize;
        assert_eq!(new(), rows);
        assert!(repo.revert_revisions(&changeset.base_rev_id, &changeset.source_rev_id, "main", &LogicalMergeOptions::default()).unwrap().applied);
        assert_eq!(new(), 0);
        // The control.
        let everything = std::panic::catch_unwind(|| build_logical_changeset(&Connection::open(&db).unwrap(), &Connection::open(&work).unwrap(), "", "", "", None));
        assert!(!matches!(everything, Ok(Ok(_))), "{everything:?}");
    }
}

/// 2,000 rows with a text as key, so the target is asked by key. On the branch, `sql` has run.
fn with_a_change(key: &str, sql: &str) -> (Dir, PathBuf, LocalBranchRepo) {
    let dir = Dir::new();
    let db = dir.0.join("app.sqlite3");
    exec(&db, &format!("CREATE TABLE t (id {key}, a TEXT); WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 2000) INSERT INTO t SELECT i, 'as it was' FROM s"));
    let (repo, _) = LocalBranchRepo::init(&db).unwrap();
    exec(Path::new(&repo.branch("main", "work", None, None, false).unwrap().path), sql);
    (dir, db, repo)
}

/// `revert` plans once before it has the lock, only so that the rows are in memory. What the app writes right after that counts, too.
#[test]
fn a_revert_sees_what_the_app_wrote_right_before_the_lock() {
    thread_local!(static APP: std::cell::RefCell<PathBuf> = const { std::cell::RefCell::new(PathBuf::new()) });
    for (key, policy, row_6) in [("TEXT PRIMARY KEY", MergeConflictPolicy::Fail, "branch"), ("INTEGER PRIMARY KEY", MergeConflictPolicy::Fail, "branch"), ("TEXT PRIMARY KEY", MergeConflictPolicy::TargetWins, "as it was")] {
        let (_dir, db, repo) = with_a_change(key, "UPDATE t SET a = 'branch' WHERE id IN ('5', '6')");
        let changeset = repo.create_changeset("work", "main", None).unwrap();
        assert!(repo.apply_changeset(&changeset.id, &LogicalMergeOptions::default()).unwrap().applied);
        APP.set(db.clone());
        set_at_place_for_test(|place| {
            if place == "planned without the lock" {
                APP.with_borrow(|db| exec(db, "UPDATE t SET a = 'app' WHERE id = '5'"));
            }
        });
        let report = repo.revert_revisions(&changeset.base_rev_id, &changeset.source_rev_id, "main", &LogicalMergeOptions { policy, ..Default::default() });
        set_at_place_for_test(|_| ());
        let report = report.unwrap();
        assert_eq!((report.applied, report.conflicts.len()), (policy != MergeConflictPolicy::Fail, 1), "{key}, {policy:?}");
        assert_eq!(one::<String>(&db, "SELECT group_concat(a) FROM (SELECT a FROM t WHERE id IN ('5', '6') ORDER BY id)"), format!("app,{row_6}"), "{key}, {policy:?}");
    }
}

/// `diff` compares the pages, and then it reads the rows in the places that differ, one after the other. What the app commits in between isn't a change of the
/// branch, and no part of it may look like one. Without the app, the report has to be the same.
#[test]
fn a_diff_shows_one_state_of_the_live_database() {
    thread_local!(static APP: std::cell::RefCell<(PathBuf, String, usize)> = const { std::cell::RefCell::new((PathBuf::new(), String::new(), 0)) });
    // Both change the first and the last of the places, and a row between them that is the same on both sides.
    let transaction = "BEGIN; UPDATE t SET a = 'app' WHERE rowid IN (1, 1001, 1951); COMMIT";
    // The row gets a new place at the end of the table. Its key was there at every moment.
    let upsert = "INSERT OR REPLACE INTO t SELECT id, 'app' FROM t WHERE rowid IN (1, 1951)";
    for (key, places) in [("INTEGER PRIMARY KEY", 2), ("TEXT PRIMARY KEY", 2), ("TEXT PRIMARY KEY", 40)] {
        for journal in ["WAL", "DELETE"] {
            for sql in [transaction, upsert] {
                for command in ["diff", "pr"] {
                    let (_dir, db, repo) = with_a_change(key, &format!("UPDATE t SET a = 'branch' WHERE rowid % {} = 1 OR rowid = 1951", 2000 / places));
                    exec(&db, &format!("PRAGMA journal_mode = {journal}"));
                    let what_it_says = || match command {
                        "diff" => serde_json::to_value(repo.diff("main", "work", true, true, 100).unwrap()).unwrap(),
                        _ => repo.create_pr("work", "main", "title", "author").unwrap().diff_summary,
                    };
                    let before = what_it_says();
                    APP.set((db.clone(), sql.into(), 0));
                    set_at_place_for_test(|place| {
                        if place == "pages compared" {
                            APP.with_borrow_mut(|(db, sql, written)| {
                                let app = Connection::open(db).unwrap();
                                app.busy_timeout(std::time::Duration::ZERO).unwrap();
                                *written += usize::from(app.execute_batch(sql).is_ok());
                            });
                        }
                    });
                    let said = what_it_says();
                    set_at_place_for_test(|_| ());
                    assert_eq!(said, before, "{key}, {places} places, {journal}, {command}: {sql}");
                    // With another journal than a WAL, the app has to wait. Here it doesn't, and gets an error.
                    let written = APP.with_borrow(|(_, _, written)| *written);
                    assert_eq!(written, usize::from(journal == "WAL"), "{key}, {journal}: whether the app could write");
                    assert_eq!(one::<i64>(&db, "SELECT count(*) FROM t WHERE a = 'app'") > 0, journal == "WAL");
                }
            }
        }
    }
}

/// While `diff` reads one state, the app can have to wait for it. So everything that comes from the disk is read before that. Linux counts it for each thread.
#[cfg(target_os = "linux")]
#[test]
fn a_diff_reads_the_pages_before_anybody_has_to_wait() {
    thread_local!(static READ: std::cell::RefCell<Vec<(String, u64)>> = const { std::cell::RefCell::new(Vec::new()) });
    fn note(place: &str) {
        let io = std::fs::read_to_string("/proc/thread-self/io").unwrap();
        let bytes = io.lines().find_map(|line| line.strip_prefix("rchar: ")).unwrap().parse().unwrap();
        READ.with_borrow_mut(|read| read.push((place.into(), bytes)));
    }
    for journal in ["WAL", "DELETE"] {
        let (_dir, db, repo) = with_a_change("TEXT PRIMARY KEY", "UPDATE t SET a = 'branch' WHERE rowid IN (1, 1951)");
        exec(&db, &format!("PRAGMA journal_mode = {journal}"));
        READ.take();
        note("begun");
        set_at_place_for_test(note);
        repo.diff("main", "work", true, true, 100).unwrap();
        set_at_place_for_test(|_| ());
        let read = READ.take();
        let at = |name: &str| read.iter().find(|(place, _)| place == name).unwrap_or_else(|| panic!("{name}: {read:?}")).1;
        let (before, meanwhile) = (at("the WAL was empty") - at("begun"), at("pages compared") - at("the WAL was empty"));
        // The same once more, but from memory. A disk that clones files says which pages are the same, then it's little both times.
        assert!(before * 10 >= meanwhile * 8, "{journal}: {before} bytes before, {meanwhile} while somebody can wait");
    }
}

/// The app commits after `diff` has seen an empty WAL, and before it reads. Then the pages of the file are an old state, and the rows a new one.
#[test]
fn a_diff_whose_wal_fills_up_right_before_it_reads() {
    thread_local!(static APP: std::cell::RefCell<PathBuf> = const { std::cell::RefCell::new(PathBuf::new()) });
    for key in ["INTEGER PRIMARY KEY", "TEXT PRIMARY KEY"] {
        let (_dir, db, repo) = with_a_change(key, "UPDATE t SET a = 'branch' WHERE rowid IN (1, 1951)");
        exec(&db, "PRAGMA journal_mode = WAL");
        let files = || std::fs::read_dir(repo.catalog_dir().join("revisions")).unwrap().map(|file| file.unwrap().file_name()).collect::<BTreeSet<_>>();
        let before = files();
        APP.set(db.clone());
        // It stays open, or closing it would empty the WAL again.
        thread_local!(static OPEN: std::cell::RefCell<Vec<Connection>> = const { std::cell::RefCell::new(Vec::new()) });
        set_at_place_for_test(|place| {
            if place == "the WAL was empty" && OPEN.with_borrow(Vec::is_empty) {
                let app = Connection::open(APP.with_borrow(PathBuf::clone)).unwrap();
                app.execute_batch("UPDATE t SET a = 'app' WHERE rowid IN (1, 1001)").unwrap();
                OPEN.with_borrow_mut(|open| open.push(app));
            }
        });
        let said = repo.diff("main", "work", true, true, 100);
        set_at_place_for_test(|_| ());
        let said = serde_json::to_value(said.unwrap().row_diffs).unwrap();
        // What a diff says that begins after it.
        assert_eq!(said, serde_json::to_value(repo.diff("main", "work", true, true, 100).unwrap().row_diffs).unwrap(), "{key}");
        assert_eq!(said[0]["changes"].as_array().map(Vec::len), Some(3), "{key}: {said}");
        assert_eq!(files(), before, "{key}: the copy that it took is still there");
        OPEN.take();
    }
}

/// The comparison for the reviewer can fail, here because the app has written a row that nobody can ask for by its key. Then no changeset is left without its
/// pull request: it would keep two copies of the database.
#[test]
fn a_pull_request_that_fails_leaves_no_changeset() {
    let (_dir, db, repo) = with_a_change("TEXT PRIMARY KEY", "UPDATE t SET a = 'branch' WHERE id = '5'");
    exec(&db, "INSERT INTO t VALUES (NULL, 'app')");
    let why = repo.create_pr("work", "main", "title", "author").map(|_| ()).unwrap_err().to_string();
    assert!(why.contains("NULL or duplicate primary key"), "{why}");
    assert_eq!((repo.list_changesets(None).unwrap().len(), repo.list_prs(None).unwrap().len()), (0, 0));
    exec(&db, "DELETE FROM t WHERE id IS NULL");
    repo.create_pr("work", "main", "title", "author").unwrap();
    assert_eq!((repo.list_changesets(None).unwrap().len(), repo.list_prs(None).unwrap().len()), (1, 1));
}

/// The same bytes, but another type: `WHERE a = 'as it was'` doesn't find the row any more.
#[test]
fn a_text_that_became_a_blob_is_a_change() {
    let (_dir, db, repo) = with_a_change("TEXT PRIMARY KEY", "UPDATE t SET a = CAST(a AS BLOB) WHERE id = '5'");
    let changeset = repo.create_changeset("work", "main", None).unwrap();
    let kind = || one::<String>(&db, "SELECT typeof(a) FROM t WHERE id = '5'");
    assert_eq!(changeset.rows_updated, 1);
    assert!(repo.apply_changeset(&changeset.id, &LogicalMergeOptions::default()).unwrap().applied);
    assert_eq!(kind(), "blob");
    assert!(repo.revert_revisions(&changeset.base_rev_id, &changeset.source_rev_id, "main", &LogicalMergeOptions::default()).unwrap().applied);
    assert_eq!(kind(), "text");
}

/// SQLite allows `NULL` in a `TEXT PRIMARY KEY`, as often as you like. Nobody can ask for such a row by its key.
#[test]
fn a_changed_row_with_null_as_its_key_is_refused() {
    let (_dir, _, repo) = with_a_change("TEXT PRIMARY KEY", "INSERT INTO t VALUES (NULL, 'new')");
    let why = [repo.create_changeset("work", "main", None).unwrap_err(), repo.merge("work", "main", None, &LogicalMergeOptions::default()).unwrap_err()];
    assert!(why.iter().all(|e| e.to_string().contains("cannot safely address NULL or duplicate primary key in \"t\"")), "{why:?}");
}

/// A migration gave the live table a key of two columns, and the branch has one. That's a conflict that says so, not an error about parameters.
#[test]
fn a_live_table_with_another_key_is_a_conflict() {
    let (_dir, db, repo) = with_a_change("TEXT PRIMARY KEY", "UPDATE t SET a = 'new' WHERE id = '5'");
    exec(&db, "CREATE TABLE n (id TEXT, a TEXT, PRIMARY KEY (id, a)); INSERT INTO n SELECT * FROM t; DROP TABLE t; ALTER TABLE n RENAME TO t");
    let report = repo.merge("work", "main", None, &LogicalMergeOptions::default()).unwrap();
    assert_eq!((report.applied, report.conflicts.iter().map(|c| c.kind.as_str()).collect::<Vec<_>>()), (false, vec!["schema_conflict"]), "{report:?}");
}

/// Whoever gives us a changeset has to give us the one that was approved.
#[test]
fn a_changeset_that_somebody_has_edited_is_refused() {
    let (_dir, db, repo) = with_a_change("TEXT PRIMARY KEY", "UPDATE t SET a = 'new' WHERE id = '5'");
    let mut changeset = repo.create_changeset("work", "main", None).unwrap().changeset;
    let plan = |changeset: &_| plan_changeset_against_target(&Connection::open(&db).unwrap(), changeset, &LogicalMergeOptions::default()).map(|_| ());
    plan(&changeset).unwrap();
    changeset.table_changes[0].updates[0].after.insert("a".into(), "edited".into());
    let why = plan(&changeset).unwrap_err().to_string();
    assert!(why.contains("digest"), "{why}");
}

/// Everything but the rows, and the table in which LiteBucket writes down what it has applied.
fn schema(path: &Path) -> Vec<String> {
    let c = Connection::open(path).unwrap();
    let mut all = c.prepare("SELECT type || ' ' || name || ' on ' || tbl_name || ': ' || coalesce(sql, '') FROM sqlite_master WHERE name NOT GLOB 'sqlite_stat*' AND tbl_name NOT GLOB '_litebucket_*' ORDER BY 1").unwrap();
    let mut all: Vec<String> = all.query_map([], |r| r.get(0)).unwrap().map(Result::unwrap).collect();
    all.push(format!("user_version {}", one::<i64>(path, "PRAGMA user_version")));
    all
}

const APP: &str = "PRAGMA journal_mode = WAL; PRAGMA user_version = 1;
    CREATE TABLE users (id INTEGER PRIMARY KEY AUTOINCREMENT, email TEXT, n INTEGER); INSERT INTO users (email, n) VALUES ('a@x', 1), ('b@x', 2);
    CREATE TABLE posts (id INTEGER PRIMARY KEY, title TEXT UNIQUE); INSERT INTO posts VALUES (1, 'one');
    CREATE INDEX users_n ON users (n); CREATE VIEW names AS SELECT email FROM users;
    CREATE TRIGGER log AFTER INSERT ON posts BEGIN SELECT 1; END;";

/// `app.sqlite3` with a branch of it, both changed.
fn app(on_branch: &str, on_target: &str) -> (Dir, PathBuf, LocalBranchRepo, PathBuf) {
    let dir = Dir::new();
    let db = dir.0.join("app.sqlite3");
    exec(&db, APP);
    let (repo, _) = LocalBranchRepo::init(&db).unwrap();
    let work = PathBuf::from(repo.branch("main", "work", None, None, false).unwrap().path);
    exec(&work, on_branch);
    exec(&db, on_target);
    (dir, db, repo, work)
}

const CHANGES: [(&str, &str); 16] = [
    ("view", "DROP VIEW names; CREATE VIEW names AS SELECT n FROM users; CREATE TRIGGER t INSTEAD OF INSERT ON names BEGIN SELECT 1; END"),
    ("index", "CREATE UNIQUE INDEX users_email ON users (email)"),
    ("index", "DROP INDEX users_n"),
    ("index", "DROP INDEX users_n; CREATE INDEX users_n ON users (n, email)"),
    ("view", "CREATE VIEW ids AS SELECT id FROM users"),
    ("view", "DROP VIEW names"),
    ("view", "DROP VIEW names; CREATE VIEW names AS SELECT email, n FROM users"),
    ("trigger", "CREATE TRIGGER never BEFORE DELETE ON users BEGIN SELECT raise(ABORT, 'it''s \"no\"; or'); END"),
    ("trigger", "DROP TRIGGER log"),
    ("trigger", "DROP TRIGGER log; CREATE TRIGGER log AFTER DELETE ON posts BEGIN SELECT 2; END"),
    ("user_version", "PRAGMA user_version = 2"),
    ("trigger", "CREATE VIEW ids AS SELECT id FROM users; CREATE TRIGGER into_ids INSTEAD OF INSERT ON ids BEGIN SELECT 1; END"),
    ("trigger", "CREATE TABLE tags (v TEXT); CREATE TRIGGER tag AFTER INSERT ON users BEGIN INSERT INTO tags VALUES (new.email); END"),
    ("index", "CREATE TABLE tags (v TEXT); CREATE INDEX tags_v ON tags (v); INSERT INTO tags VALUES ('v')"),
    ("view", "ALTER TABLE posts RENAME TO articles; CREATE INDEX articles_id ON articles (id); CREATE VIEW titles AS SELECT title FROM articles"),
    ("index", "DROP TABLE posts; CREATE VIEW posts AS SELECT 1 AS id, 'one' AS title; CREATE INDEX users_id ON users (id)"),
];

/// Indexes, views, triggers and `user_version` are what they are on the branch, and the answer names each of them. So do `diff` and `pr`.
#[test]
fn a_merge_brings_the_whole_schema() {
    for (kind, change) in CHANGES {
        for row in ["", "UPDATE users SET n = 9 WHERE id = 1"] {
            for way in ["merge", "pr"] {
                let what = format!("{way}, {change}; {row}");
                let (_dir, db, repo, work) = app(&format!("{change}; {row}"), "UPDATE users SET n = 7 WHERE id = 2");
                let opts = LogicalMergeOptions::default();
                let names = |changes: &[String]| changes.iter().any(|sql| sql.to_lowercase().contains(kind));
                let diff = repo.diff("main", "work", true, true, 50).unwrap();
                assert!(names(&diff.schema_changes), "{what}: {diff:?}");
                let merged = if way == "pr" {
                    let pr = repo.create_pr("work", "main", "title", "me").unwrap();
                    assert_eq!(pr.diff_summary["schema_changes"], serde_json::json!(diff.schema_changes), "{what}");
                    repo.merge_pr(&pr.id, &opts, false).unwrap()
                } else {
                    let dry = repo.merge("work", "main", None, &LogicalMergeOptions { dry_run: true, ..opts.clone() }).unwrap();
                    assert!(names(&dry.schema_changes), "{what}: {dry:?}");
                    repo.merge("work", "main", None, &opts).unwrap()
                };
                assert!(merged.applied && merged.conflicts.is_empty() && names(&merged.schema_changes), "{what}: {merged:?}");
                assert_eq!(schema(&db), schema(&work), "{what}");
                assert_eq!(one::<String>(&db, "SELECT group_concat(n) FROM (SELECT n FROM users ORDER BY id)"), if row.is_empty() { "1,7" } else { "9,7" }, "{what}");
                assert_eq!(one::<String>(&db, "PRAGMA integrity_check"), "ok", "{what}");
                // There's nothing left to do.
                assert!(repo.diff("main", "work", true, true, 50).unwrap().schema_changes.is_empty(), "{what}");
            }
        }
    }
}

/// Both sides change their schema at random. Each part has to be what follows from what it was, and what each side has made of it.
#[test]
fn a_merge_brings_what_only_the_branch_has_changed() {
    let seeds = std::env::var("MERGE_SEEDS").unwrap_or("0..40".into());
    let (from, to) = seeds.split_once("..").unwrap();
    // A part of the schema can be missing, or one of three.
    let part = |name: &str, n: usize| match (name, n) {
        (_, 0) => None,
        ("i" | "j", n) => Some(format!("CREATE INDEX {name} ON {}", ["users (n)", "users (n, email)", "posts (title)"][n - 1])),
        ("v", n) => Some(format!("CREATE VIEW v AS SELECT {n} AS n")),
        ("on_v", n) => Some(format!("CREATE TRIGGER on_v INSTEAD OF INSERT ON v BEGIN SELECT {n}; END")),
        (_, n) => Some(format!("CREATE TRIGGER {name} AFTER {} ON posts BEGIN SELECT {n}; END", ["INSERT", "DELETE", "UPDATE"][n - 1])),
    };
    let names = ["i", "j", "v", "on_v", "t"];
    let (mut merges, mut conflicts) = (0, 0);
    for seed in from.parse::<u64>().unwrap()..to.parse().unwrap() {
        let mut rng = Rng((seed + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15));
        let mut some = |of: Option<&[usize; 6]>| {
            let mut all = std::array::from_fn(|i| match of {
                Some(of) if rng.below(3) > 0 => of[i],
                _ => rng.below(4),
            });
            if all[2] == 0 {
                all[3] = 0; // no trigger without its view
            }
            all
        };
        let base = some(None);
        let (branch, target) = (some(Some(&base)), some(Some(&base)));
        let sql = |all: &[usize; 6]| {
            let drop = ["DROP INDEX IF EXISTS i", "DROP INDEX IF EXISTS j", "DROP VIEW IF EXISTS v", "DROP TRIGGER IF EXISTS t"].join("; ");
            let make = names.iter().zip(all).filter_map(|(name, n)| part(name, *n)).collect::<Vec<_>>().join("; ");
            format!("{drop}; {make}; PRAGMA user_version = {}", all[5])
        };
        let dir = Dir::new();
        let db = dir.0.join("app.sqlite3");
        exec(&db, &format!("{APP}; {}", sql(&base)));
        let (repo, _) = LocalBranchRepo::init(&db).unwrap();
        let work = PathBuf::from(repo.branch("main", "work", None, None, false).unwrap().path);
        exec(&work, &format!("{}; UPDATE users SET n = 9 WHERE id = 1", sql(&branch)));
        exec(&db, &sql(&target));
        let before = (rows(&db), schema(&db));

        let mut right = [0; 6];
        let mut conflict = false;
        for i in 0..6 {
            right[i] = if branch[i] == base[i] { target[i] } else { branch[i] };
            conflict |= branch[i] != base[i] && target[i] != base[i] && branch[i] != target[i];
        }
        // One side has removed the view, and the other has a new trigger on it.
        conflict |= right[2] == 0 && right[3] != 0;
        let what = format!("seed {seed}, {base:?} -> branch {branch:?}, target {target:?}");
        let merged = repo.merge("work", "main", None, &LogicalMergeOptions::default());
        assert_eq!(merged.as_ref().is_ok_and(|m| m.applied), !conflict, "{what}: {merged:?}");
        if conflict {
            conflicts += 1;
            assert_eq!((rows(&db), schema(&db)), before, "{what}: a refused merge has changed something");
        } else {
            merges += 1;
            let mut wanted: Vec<String> = names.iter().zip(&right).filter_map(|(name, n)| part(name, *n)).collect();
            wanted.sort();
            let there = "SELECT sql FROM sqlite_master WHERE name IN ('i', 'j', 'v', 'on_v', 't') ORDER BY 1";
            let there: Vec<String> = Connection::open(&db).unwrap().prepare(there).unwrap().query_map([], |r| r.get(0)).unwrap().map(Result::unwrap).collect();
            assert_eq!(there, wanted, "{what}: {merged:?}");
            assert_eq!(one::<i64>(&db, "PRAGMA user_version"), right[5] as i64, "{what}");
            assert_eq!(one::<i64>(&db, "SELECT n FROM users WHERE id = 1"), 9, "{what}");
        }
    }
    assert!(merges > 0 && conflicts > 0, "{merges} merges, {conflicts} conflicts");
    println!("{seeds}: {merges} merges, {conflicts} conflicts");
}

/// A change that only looks small is one.
#[test]
fn a_merge_brings_a_view_with_other_capitals_in_a_text() {
    for (old, new) in [("'A'", "'a'"), ("\"A\"", "\"a\""), ("1 -- two\n + 2", "1 -- two + 2"), ("'a  b'", "'a b'"), ("1 + 23", "12 + 3"), ("1 /* the customer's app */ || 'A'", "1 /* the customer's app */ || 'a'"), ("1 /* a  b */", "1 /* a b */")] {
        let view = |what: &str| format!("DROP VIEW IF EXISTS w; CREATE VIEW w AS SELECT {what}\n AS v FROM (SELECT 1 AS \"A\")");
        let dir = Dir::new();
        let db = dir.0.join("app.sqlite3");
        exec(&db, &format!("{APP}; {}", view(old)));
        let (repo, _) = LocalBranchRepo::init(&db).unwrap();
        let work = PathBuf::from(repo.branch("main", "work", None, None, false).unwrap().path);
        exec(&work, &view(new));
        assert!(repo.merge("work", "main", None, &LogicalMergeOptions::default()).unwrap().applied, "{old} -> {new}");
        assert_eq!(schema(&db), schema(&work), "{old} -> {new}");
    }
}

/// If the target has something else under the same name, the merge changes nothing and has a statement for each side.
#[test]
fn a_part_of_the_schema_that_both_sides_have_changed_is_a_conflict() {
    const VIEW: &str = "CREATE TRIGGER t INSTEAD OF INSERT ON names BEGIN SELECT 1; END";
    for (what, on_branch, on_target) in [
        ("index 'users_n'", "DROP INDEX users_n; CREATE INDEX users_n ON users (n, email)", "DROP INDEX users_n; CREATE INDEX users_n ON users (n, id)"),
        ("index 'users_n'", "DROP INDEX users_n; CREATE INDEX users_n ON users (n, email)", "DROP INDEX users_n"),
        ("index 'users_n'", "DROP INDEX users_n", "DROP INDEX users_n; CREATE INDEX users_n ON users (n, id)"),
        ("index 'i'", "CREATE INDEX i ON users (n, email)", "CREATE INDEX i ON posts (title)"),
        ("view 'names'", "DROP VIEW names; CREATE VIEW names AS SELECT 1", "DROP VIEW names; CREATE VIEW names AS SELECT 2"),
        ("view 'names'", "DROP VIEW names", VIEW),
        ("trigger 'log'", "DROP TRIGGER log; CREATE TRIGGER log AFTER DELETE ON posts BEGIN SELECT 2; END", "DROP TRIGGER log"),
        ("user_version", "PRAGMA user_version = 2", "PRAGMA user_version = 3"),
    ] {
        for (take, after) in [("the branch's, run this on the target: ", "To keep"), ("the target's, run this on the branch: ", "\0")] {
            let (_dir, db, repo, work) = app(on_branch, on_target);
            exec(&work, "UPDATE users SET n = 9 WHERE id = 1");
            let before = (rows(&db), schema(&db));
            let merge = || repo.merge("work", "main", None, &LogicalMergeOptions::default()).unwrap();
            let refused = merge();
            assert!(!refused.applied && refused.mode == "conflict" && refused.conflicts.len() == 1, "{what}: {refused:?}");
            assert_eq!((rows(&db), schema(&db)), before, "{what}: a refused merge has changed something");
            let said = refused.conflicts[0].detail.clone().unwrap();
            assert!(said.contains(&format!("changed the {what}. ")), "{said}");
            // Somebody does what it says, for one side or the other.
            let statement = said.split_once(take).unwrap().1.split(after).next().unwrap();
            let on_the_target = after == "To keep";
            exec(if on_the_target { &db } else { &work }, statement);
            let merged = merge();
            assert!(merged.applied && merged.conflicts.is_empty(), "{what}: {said} {merged:?}");
            assert_eq!(schema(&db), if on_the_target { schema(&work) } else { before.1 }, "{what}: {said}");
        }
    }
}

/// Only ranges of rows are read. Each row is changed once here, so also the first and the last one of every page.
#[test]
fn a_changeset_misses_no_row_at_the_edge_of_a_page() {
    for some in 0..16 {
        let dir = Dir::new();
        let db = dir.0.join("app.sqlite3");
        exec(&db, "PRAGMA page_size = 512; CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT);
                   WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 320) INSERT INTO t SELECT i, printf('%0100d', i) FROM s");
        let (repo, _) = LocalBranchRepo::init(&db).unwrap();
        let work = PathBuf::from(repo.branch("main", "work", None, None, false).unwrap().path);
        exec(&work, &format!("UPDATE t SET a = 'new' || substr(a, 4) WHERE id % 16 = {some}"));
        let changeset = repo.create_changeset("work", "main", None).unwrap();
        let mut ids: Vec<i64> = changeset.changeset.table_changes.iter().flat_map(|t| &t.updates).map(|u| u.pk["id"].as_i64().unwrap()).collect();
        ids.sort();
        assert_eq!(ids, (1..=320).filter(|id| id % 16 == some).collect::<Vec<_>>());
        assert!(repo.revert_revisions(&changeset.base_rev_id, &changeset.source_rev_id, "work", &LogicalMergeOptions::default()).unwrap().applied);
        assert_eq!(rows(&work), rows(&db));
    }
}

/// `revert` takes back rows and new tables. It names what stays beside them, and its statements undo that.
#[test]
fn revert_names_what_it_leaves() {
    for (kind, change) in CHANGES {
        let (_dir, _, repo, work) = app("", "");
        let before = repo.checkpoint("work", None).unwrap().rev_id;
        let schema_before = schema(&work);
        exec(&work, &format!("{change}; UPDATE users SET n = 9 WHERE id = 1"));
        let after = repo.checkpoint("work", None).unwrap().rev_id;
        let reverted = repo.revert_revisions(&before, &after, "work", &LogicalMergeOptions::default());
        if change.contains("RENAME") || change.contains("DROP TABLE") {
            assert!(reverted.is_err(), "{change}: {reverted:?}");
            continue;
        }
        let reverted = reverted.unwrap();
        assert!(reverted.applied && reverted.schema_changes.is_empty(), "{change}: {reverted:?}");
        assert_eq!(one::<i64>(&work, "SELECT n FROM users WHERE id = 1"), 1, "{change}");
        // An index goes with its new table.
        let left = reverted.schema_not_reverted;
        assert_eq!(left.iter().any(|sql| sql.to_lowercase().contains(kind)), !change.contains("tags_v"), "{change}: {left:?}");
        exec(&work, &left.join(" "));
        assert_eq!(schema(&work), schema_before, "{change}: {left:?}");
    }
}

/// A trigger that only the target has on a view stays there if the branch makes the view anew.
#[test]
fn a_view_that_is_made_anew_keeps_its_triggers() {
    let (_dir, db, repo, _) = app(
        "DROP VIEW names; CREATE VIEW names AS SELECT email, n FROM users",
        "CREATE TRIGGER own INSTEAD OF INSERT ON names BEGIN SELECT 1; END",
    );
    assert!(repo.merge("work", "main", None, &LogicalMergeOptions::default()).unwrap().applied);
    assert_eq!(one::<String>(&db, "SELECT group_concat(name) FROM (SELECT name FROM sqlite_master WHERE tbl_name = 'names' ORDER BY 1)"), "names,own");
    exec(&db, "INSERT INTO names VALUES ('c@x', 3)");
}

/// The rows of the target can stand against a new index. Then nothing is changed, and the answer names the statement.
#[test]
fn a_merge_whose_index_cant_be_made_changes_nothing() {
    let (_dir, db, repo, _) = app("CREATE UNIQUE INDEX users_email ON users (email); UPDATE posts SET title = 'new'", "INSERT INTO users (email) VALUES ('a@x')");
    let before = (rows(&db), schema(&db));
    let error = repo.merge("work", "main", None, &LogicalMergeOptions::default()).unwrap_err().to_string();
    assert!(error.contains("CREATE UNIQUE INDEX users_email ON users (email)") && error.contains("UNIQUE constraint failed"), "{error}");
    assert_eq!((rows(&db), schema(&db)), before);
}

/// The target has renamed a column that a new index of the branch names. In double quotes, the name would be a text for SQLite then, and the
/// index would be one for nothing. Rails, Django and Laravel write them.
#[test]
fn an_index_on_a_missing_column_is_never_brought() {
    for change in [
        "CREATE UNIQUE INDEX \"u\" ON \"users\" (\"email\") WHERE \"n\" = 1",
        "CREATE INDEX \"u\" ON \"users\" (\"n\")",
        "CREATE INDEX \"u\" ON \"users\" (\"email\", \"n\" DESC)",
        "CREATE INDEX u ON users (n)",
    ] {
        for renamed in [false, true] {
            let (_dir, db, repo, work) = app(change, if renamed { "DROP INDEX users_n; ALTER TABLE users RENAME COLUMN n TO points" } else { "" });
            let before = (rows(&db), schema(&db));
            let merged = repo.merge("work", "main", None, &LogicalMergeOptions::default());
            if renamed {
                let error = merged.unwrap_err().to_string();
                assert!(error.contains(&format!("the merge can't run this on the target: {change}; ")), "{change}: {error}");
                assert_eq!((rows(&db), schema(&db)), before, "{change}");
            } else {
                assert!(merged.unwrap().applied, "{change}");
                assert_eq!(schema(&db), schema(&work), "{change}");
            }
        }
    }
}

/// A view that doesn't work on the branch either is brought as it is.
#[test]
fn a_view_that_is_broken_on_the_branch_is_no_reason_to_refuse() {
    let (_dir, db, repo, work) = app("CREATE VIEW a AS SELECT * FROM names; DROP VIEW names; UPDATE users SET n = 9 WHERE id = 1", "");
    assert!(repo.merge("work", "main", None, &LogicalMergeOptions::default()).unwrap().applied);
    assert_eq!(schema(&db), schema(&work));
}

/// A statement can have bytes that aren't UTF-8. Rows are merged all the same, and a change of such a byte isn't left out without a word.
#[test]
fn bytes_that_are_not_utf_8_in_a_statement() {
    let with_byte = |path: &Path, byte: &str| {
        exec(path, &format!(
            "PRAGMA writable_schema = ON;
             UPDATE sqlite_master SET sql = replace('CREATE VIEW names AS SELECT email, ''~'' FROM users', '~', CAST(x'{byte}' AS TEXT)) WHERE name = 'names';
             PRAGMA writable_schema = RESET"
        ));
    };
    for byte in ["ff", "fe"] {
        for way in ["merge", "pr", "changeset"] {
            let dir = Dir::new();
            let db = dir.0.join("app.sqlite3");
            exec(&db, APP);
            exec(&db, "CREATE TABLE spare (x)");
            with_byte(&db, "ff");
            let (repo, _) = LocalBranchRepo::init(&db).unwrap();
            let work = PathBuf::from(repo.branch("main", "work", None, None, false).unwrap().path);
            exec(&work, "UPDATE users SET n = 9 WHERE id = 1");
            if way != "changeset" {
                // What goes with a table is only information.
                exec(&work, "DROP TABLE spare");
            }
            with_byte(&work, byte);
            let opts = LogicalMergeOptions::default();
            let merged = match way {
                "merge" => repo.merge("work", "main", None, &opts),
                "pr" => repo.create_pr("work", "main", "title", "me").and_then(|pr| repo.merge_pr(&pr.id, &opts, false)),
                _ => repo.create_changeset("work", "main", None).and_then(|cs| repo.apply_changeset(&cs.id, &opts)),
            };
            let done = one::<i64>(&db, "SELECT n FROM users WHERE id = 1") == 9;
            assert_eq!((merged.is_ok(), done), if byte == "ff" { (true, true) } else { (false, false) }, "{way}, {byte}: {merged:?}");
            if let Err(e) = merged {
                assert!(e.to_string().contains("not UTF-8: CREATE VIEW names AS SELECT email, "), "{way}: {e}");
            }
        }
    }
}

/// `changeset` waits for the target as long as everything else does.
#[test]
fn a_changeset_waits_for_a_locked_target() {
    let (_dir, db, repo, work) = app("UPDATE users SET n = 9 WHERE id = 1", "");
    exec(&db, "PRAGMA journal_mode = DELETE");
    let changeset = repo.create_changeset("work", "main", None).unwrap();
    exec(&work, "UPDATE users SET n = 8 WHERE id = 2");
    let app = Connection::open(&db).unwrap();
    app.execute_batch("BEGIN EXCLUSIVE").unwrap();
    std::thread::scope(|s| {
        let create = s.spawn(|| repo.create_changeset("work", "main", None).map(|_| ()));
        let apply = s.spawn(|| repo.apply_changeset(&changeset.id, &LogicalMergeOptions::default()).map(|_| ()));
        std::thread::sleep(std::time::Duration::from_secs(7));
        app.execute_batch("COMMIT").unwrap();
        create.join().unwrap().unwrap();
        apply.join().unwrap().unwrap();
    });
}

/// What a conflict says to run: if the second statement fails, the first one isn't done either. A comment at the end swallows nothing.
#[test]
fn the_advice_of_a_conflict_loses_nothing() {
    let advice = |said: &str| said.split_once("run this on the target: ").unwrap().1.split(" To keep").next().unwrap().to_string();
    let (_dir, db, repo, _) = app(
        "DROP INDEX users_n; CREATE UNIQUE INDEX users_n ON users (n)",
        "DROP INDEX users_n; CREATE INDEX users_n ON users (n, id); UPDATE users SET n = 1",
    );
    let refused = repo.merge("work", "main", None, &LogicalMergeOptions::default()).unwrap();
    let said = refused.conflicts[0].detail.clone().unwrap();
    let before = schema(&db);
    let error = Connection::open(&db).unwrap().execute_batch(&advice(&said)).unwrap_err().to_string();
    assert!(error.contains("UNIQUE constraint failed"), "{said}: {error}");
    assert_eq!(schema(&db), before, "{said}");

    let (_dir, db, repo, work) = app(
        "DROP VIEW names; CREATE VIEW names AS SELECT id FROM users -- the numbers\n; CREATE TRIGGER t INSTEAD OF INSERT ON names BEGIN SELECT 1; END",
        "DROP VIEW names; CREATE VIEW names AS SELECT 2; CREATE TRIGGER t INSTEAD OF INSERT ON names BEGIN SELECT 2; END",
    );
    for conflict in repo.merge("work", "main", None, &LogicalMergeOptions::default()).unwrap().conflicts {
        exec(&db, &advice(&conflict.detail.unwrap()));
    }
    assert_eq!(schema(&db), schema(&work));
}

/// Nobody approves something that a changeset doesn't have. Rows, new tables and their indexes are fine.
#[test]
fn a_changeset_refuses_what_it_cant_bring() {
    for (kind, change) in CHANGES {
        let (_dir, db, repo, work) = app(change, "");
        exec(&work, "UPDATE users SET n = 9 WHERE id = 1");
        let made = repo.create_changeset("work", "main", None);
        if change.contains("tags_v") {
            repo.apply_changeset(&made.unwrap().id, &LogicalMergeOptions::default()).unwrap();
            assert_eq!(schema(&db), schema(&work));
            continue;
        }
        let error = made.unwrap_err().to_string();
        let statement = error.split_once("run this on the target first: ").unwrap_or_else(|| panic!("{change}: {error}")).1;
        assert!(statement.to_lowercase().contains(kind), "{change}: {statement}");
        // Somebody does what it says. What refers to a table that only the branch has can't be run before.
        if !change.contains("tags") && !change.contains("posts") {
            exec(&db, statement.trim_end_matches(')'));
            let applied = repo.apply_changeset(&repo.create_changeset("work", "main", None).unwrap().id, &LogicalMergeOptions::default());
            assert!(applied.unwrap().applied, "{change}");
            assert_eq!(schema(&db), schema(&work), "{change}");
        }
    }
    // An index that went with its table isn't one of them.
    let (_dir, _, repo, _) = app("DROP VIEW names; DROP TABLE users; CREATE VIEW names AS SELECT email FROM users", "");
    assert_eq!(repo.create_changeset("work", "main", None).unwrap().changeset.tables_to_drop, ["users"]);
    // A `pr` has a changeset of its own, and it can be applied by hand. An older version has stored one without a word.
    let (_dir, db, repo, _) = app("CREATE INDEX i ON users (email); UPDATE users SET n = 9 WHERE id = 1", "");
    let pr = repo.create_pr("work", "main", "title", "me").unwrap();
    let before = (rows(&db), schema(&db));
    let error = repo.apply_changeset(&pr.changeset_id, &LogicalMergeOptions::default()).unwrap_err().to_string();
    assert!(error.contains("run this on the target first: CREATE INDEX i ON users (email);"), "{error}");
    assert_eq!((rows(&db), schema(&db)), before);
    exec(&db, "CREATE INDEX i ON users (email)");
    assert!(repo.apply_changeset(&pr.changeset_id, &LogicalMergeOptions::default()).unwrap().applied);
}

/// What a merge has always done right goes on.
#[test]
fn a_merge_is_not_refused_for_a_schema_that_needs_nothing() {
    for (what, on_branch, on_target) in [
        ("only rows", "", ""),
        ("the same on both sides", "CREATE UNIQUE INDEX i ON users (email); PRAGMA user_version = 2", "CREATE UNIQUE INDEX i ON users (email); PRAGMA user_version = 2"),
        ("the same in another spelling", "CREATE INDEX i ON users (email, n)", "create index  i on Users( email,n )"),
        ("both have dropped it", "DROP INDEX users_n; DROP VIEW names", "DROP VIEW names; DROP INDEX users_n"),
        ("only the target has more", "", "CREATE INDEX own ON users (email); CREATE TRIGGER own_t AFTER DELETE ON users BEGIN SELECT 1; END; DROP VIEW names; PRAGMA user_version = 5"),
        ("a new table with an index", "CREATE TABLE tags (id INTEGER PRIMARY KEY, v TEXT UNIQUE); CREATE INDEX tags_id ON tags (id); INSERT INTO tags VALUES (1, 'v')", ""),
        ("a table is gone, with its trigger", "DROP TABLE posts", ""),
        ("ANALYZE", "ANALYZE", ""),
    ] {
        let (_dir, db, repo, work) = app(on_branch, on_target);
        let own = schema(&db);
        exec(&work, "UPDATE users SET n = 9 WHERE id = 1");
        let merged = repo.merge("work", "main", None, &LogicalMergeOptions::default()).unwrap();
        assert!(merged.applied && merged.rows_updated == 1, "{what}: {merged:?}");
        assert!(own.iter().all(|part| schema(&db).contains(part) || on_branch.contains("DROP TABLE posts") && part.contains("on posts")), "{what}: {:?}", schema(&db));
    }
}

/// The numbers of `AUTOINCREMENT`. 0 is the same as none.
fn numbers(path: &Path) -> BTreeMap<String, i64> {
    let c = Connection::open(path).unwrap();
    let mut all = c.prepare("SELECT name, seq FROM sqlite_sequence WHERE typeof(seq) = 'integer' AND seq <> 0").unwrap();
    all.query_map([], |r| Ok((r.get(0)?, r.get(1)?))).unwrap().map(Result::unwrap).collect()
}

/// `AUTOINCREMENT` never gives a number twice, also not after a merge: the higher one of both sides stays.
#[test]
fn a_merge_keeps_the_higher_number_of_autoincrement() {
    const NEW: &str = "INSERT INTO posts (v) VALUES ('new');";
    const LAST: &str = "DELETE FROM posts WHERE id = (SELECT max(id) FROM posts);";
    // What the branch does, what the target does, then the numbers of the target, and how the merge ends.
    type Case = (&'static str, String, String, &'static [(&'static str, i64)], &'static str);
    let cases: &[Case] = &[
        ("nothing", "".into(), "".into(), &[("posts", 5), ("users", 2)], "noop"),
        ("inserted and deleted again", format!("{NEW}{LAST}"), "".into(), &[("posts", 6), ("users", 2)], "three_way"),
        ("the same, and more on the target", format!("{NEW}{LAST}"), format!("{NEW}{NEW}{NEW}"), &[("posts", 8), ("users", 2)], "noop"),
        ("the same, and less on the target", format!("{NEW}{NEW}{NEW}{LAST}{LAST}{LAST}"), NEW.into(), &[("posts", 8), ("users", 2)], "three_way"),
        ("one of three stays", format!("{NEW}{NEW}{NEW}{LAST}{LAST}"), "".into(), &[("posts", 8), ("users", 2)], "three_way"),
        ("both insert the same row, one of them another one", format!("{NEW}{NEW}{LAST}"), NEW.into(), &[("posts", 7), ("users", 2)], "three_way"),
        ("a conflict", format!("INSERT INTO posts (v) VALUES ('other');{NEW}{LAST}"), NEW.into(), &[("posts", 6), ("users", 2)], "conflict"),
        ("a new table", "CREATE TABLE tags (id INTEGER PRIMARY KEY AUTOINCREMENT, v TEXT); INSERT INTO tags (v) VALUES ('a'), ('b'), ('c'); DELETE FROM tags WHERE id = 3".into(), "".into(), &[("posts", 5), ("tags", 3), ("users", 2)], "three_way"),
        ("a new table that is empty again", "CREATE TABLE tags (id INTEGER PRIMARY KEY AUTOINCREMENT, v TEXT); INSERT INTO tags (v) VALUES ('a'); DELETE FROM tags".into(), "".into(), &[("posts", 5), ("tags", 1), ("users", 2)], "three_way"),
        ("dropped and made again on the branch", "DROP TABLE users; CREATE TABLE users (id INTEGER PRIMARY KEY AUTOINCREMENT, v TEXT)".into(), "".into(), &[("posts", 5), ("users", 2)], "three_way"),
        ("dropped on the branch", "DROP TABLE users".into(), "".into(), &[("posts", 5)], "three_way"),
        ("dropped on the target", "".into(), "DROP TABLE users".into(), &[("posts", 5)], "noop"),
        ("dropped on the target, inserted and deleted on the branch", "INSERT INTO users (v) VALUES ('new'); DELETE FROM users WHERE id = 3".into(), "DROP TABLE users".into(), &[("posts", 5)], "noop"),
        ("raised by hand on the branch", "UPDATE sqlite_sequence SET seq = 100 WHERE name = 'posts'".into(), "".into(), &[("posts", 100), ("users", 2)], "three_way"),
        ("raised by hand on the target", "".into(), "UPDATE sqlite_sequence SET seq = 100 WHERE name = 'posts'".into(), &[("posts", 100), ("users", 2)], "noop"),
        ("lowered by hand on the branch", "UPDATE sqlite_sequence SET seq = 1 WHERE name = 'posts'".into(), "".into(), &[("posts", 5), ("users", 2)], "noop"),
        ("lowered by hand on the branch, and a row", "UPDATE posts SET v = 'x' WHERE id = 5; UPDATE sqlite_sequence SET seq = 1".into(), "UPDATE sqlite_sequence SET seq = 0".into(), &[("posts", 1), ("users", 1)], "three_way"),
        ("lowered by hand on the target", "".into(), "UPDATE sqlite_sequence SET seq = 1 WHERE name = 'posts'".into(), &[("posts", 5), ("users", 2)], "three_way"),
        ("emptied on the branch", "DELETE FROM sqlite_sequence".into(), "".into(), &[("posts", 5), ("users", 2)], "noop"),
        ("emptied on the target", "".into(), "DELETE FROM sqlite_sequence".into(), &[("posts", 5), ("users", 2)], "three_way"),
        ("nonsense on the target", "".into(), "UPDATE sqlite_sequence SET seq = 'many' WHERE name = 'posts'".into(), &[("posts", 5), ("users", 2)], "three_way"),
        ("nonsense on the branch", "UPDATE sqlite_sequence SET seq = 'many' WHERE name = 'posts'; INSERT INTO sqlite_sequence VALUES (NULL, 7), ('gone', 9)".into(), "".into(), &[("posts", 5), ("users", 2)], "noop"),
    ];
    for (what, on_branch, on_target, expected, mode) in cases {
        let dir = Dir::new();
        let db = dir.0.join("app.sqlite3");
        exec(&db, "PRAGMA journal_mode = WAL;
                   CREATE TABLE posts (id INTEGER PRIMARY KEY AUTOINCREMENT, v TEXT); INSERT INTO posts (v) VALUES ('a'), ('b'), ('c'), ('d'), ('e');
                   CREATE TABLE users (id INTEGER PRIMARY KEY AUTOINCREMENT, v TEXT); INSERT INTO users (v) VALUES ('a'), ('b');
                   CREATE TABLE plain (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO plain VALUES (9, 'a');");
        let (repo, _) = LocalBranchRepo::init(&db).unwrap();
        let work = PathBuf::from(repo.branch("main", "work", None, None, false).unwrap().path);
        exec(&work, on_branch);
        exec(&db, on_target);
        let merged = repo.merge("work", "main", None, &LogicalMergeOptions::default()).unwrap();
        assert_eq!(merged.mode, *mode, "{what}: {merged:?}");
        assert_eq!(merged.conflicts.is_empty(), *mode != "conflict", "{what}: {merged:?}");
        assert!(numbers(&db).iter().map(|(name, seq)| (name.as_str(), *seq)).eq(expected.iter().copied()), "{what}: {:?}", numbers(&db));
        if *mode != "conflict" {
            let again = repo.merge("work", "main", None, &LogicalMergeOptions::default()).unwrap();
            assert_eq!(again.mode, "noop", "{what}, once more: {again:?}");
        }
        exec(&db, NEW);
        assert_eq!(one::<i64>(&db, "SELECT max(id) FROM posts"), expected[0].1.max(5) + 1, "{what}");
    }
}

/// All rows, `sqlite_sequence` too.
fn rows(path: &Path) -> Vec<String> {
    let c = Connection::open(path).unwrap();
    let mut out: Vec<String> = vec![];
    // `revert` leaves a note, which isn't one of the app's rows.
    let mut names = c.prepare("SELECT name FROM sqlite_master WHERE type = 'table' AND name != '_litebucket_reverted_changes' ORDER BY name").unwrap();
    for t in names.query_map([], |r| r.get::<_, String>(0)).unwrap().map(Result::unwrap) {
        let id = key_of(&t);
        let mut all = c.prepare(&format!("SELECT {id}, * FROM {t} ORDER BY 1, 2")).unwrap();
        let columns = all.column_count();
        let row = |r: &Row| Ok(format!("{t} {:?}", (0..columns).map(|i| r.get(i)).collect::<Result<Vec<Value>, _>>()?));
        let id_of_sequence_does_not_count = |s: String| if t == "sqlite_sequence" { s.split_once(", ").unwrap().1.to_string() } else { s };
        out.extend(all.query_map([], row).unwrap().map(|r| id_of_sequence_does_not_count(r.unwrap())));
    }
    out.sort();
    out
}

/// To a column with `NOCASE`, `Key5` and `KEY5` are the same key. Whoever asks for both gets the row twice, and that's no reason to refuse.
#[test]
fn a_key_in_other_capitals_is_merged_and_taken_back() {
    let dir = Dir::new();
    let db = dir.0.join("app.sqlite3");
    exec(&db, "CREATE TABLE t (id TEXT PRIMARY KEY COLLATE NOCASE, a TEXT); WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 2000) INSERT INTO t SELECT 'Key' || i, 'a' FROM s");
    let (repo, _) = LocalBranchRepo::init(&db).unwrap();
    let work = PathBuf::from(repo.branch("main", "work", None, None, false).unwrap().path);
    exec(&work, "UPDATE t SET id = upper(id) WHERE id = 'key5'");
    let changeset = repo.create_changeset("work", "main", None).unwrap();
    let id = || one::<String>(&db, "SELECT id FROM t WHERE id = 'key5'");
    assert!(repo.apply_changeset(&changeset.id, &LogicalMergeOptions::default()).unwrap().applied);
    assert_eq!(id(), "KEY5");
    assert!(repo.revert_revisions(&changeset.base_rev_id, &changeset.source_rev_id, "main", &LogicalMergeOptions::default()).unwrap().applied);
    assert_eq!((id().as_str(), one::<i64>(&db, "SELECT count(*) FROM t")), ("Key5", 2000));
}

/// Branch and target change at random. The merge has to do what one does that reads both completely.
#[test]
fn a_merge_misses_nothing_next_to_sqlite_sequence() {
    let seeds = std::env::var("MERGE_SEEDS").unwrap_or("0..20".into());
    let (from, to) = seeds.split_once("..").unwrap();
    let mut narrow = 0;
    for seed in from.parse::<u64>().unwrap()..to.parse().unwrap() {
        let mut rng = Rng::new(seed);
        let dir = Dir::new();
        let db = dir.0.join("app.sqlite3");
        let with_a_backfill = seed % 6 == 0;
        // On small pages, `sqlite_sequence` has several of them.
        let page = [512, 1024, 4096, 16_384, 65_536][rng.below(5)];
        exec(&db, &format!("PRAGMA page_size = {page}; PRAGMA auto_vacuum = {}; PRAGMA journal_mode = WAL; BEGIN; {} COMMIT;", rng.below(3), tables(with_a_backfill)));
        let (repo, init) = LocalBranchRepo::init(&db).unwrap();
        let work = PathBuf::from(repo.branch("main", "work", None, None, false).unwrap().path);
        change(&mut rng, "branch").iter().for_each(|sql| exec(&work, sql));
        change(&mut rng, "target").iter().for_each(|sql| exec(&db, sql));
        if with_a_backfill {
            exec(&work, &backfill(&mut rng));
        }
        match rng.below(12) {
            0 => exec(&work, "VACUUM"),
            1 => exec(&db, "VACUUM"),
            _ => {}
        }
        let policy = [MergeConflictPolicy::Fail, MergeConflictPolicy::BranchWins, MergeConflictPolicy::TargetWins][rng.below(3)];
        let opts = LogicalMergeOptions { policy, ..Default::default() };

        let whole = dir.0.join("read-completely.sqlite3");
        std::fs::copy(&db, &whole).unwrap();
        let base = PathBuf::from(repo.get_revision(&init.initial_rev_id).unwrap().snapshot_path);
        let open = |p: &Path| Connection::open(p).unwrap();
        let plan = plan_three_way_merge(&open(&base), &open(&whole), &open(&work), &opts).unwrap();
        let conflicts = plan.has_schema_conflict || plan.has_unresolved_conflict;
        let right = if conflicts { Ok(()) } else { apply_merge_plan_atomic(&open(&whole), &plan, &[]) };

        let (before, on_branch) = (numbers(&db), numbers(&work));
        let merged = repo.merge("work", "main", None, &opts);
        let what = format!("seed {seed}, pages of {page}, {policy:?}: {merged:?}");
        assert_eq!(merged.is_ok(), right.is_ok(), "{what}, but reading everything: {right:?}");
        if let Ok(merged) = merged {
            assert_eq!(merged.conflicts, plan.conflicts, "{what}");
            assert_eq!((merged.rows_inserted, merged.rows_updated, merged.rows_deleted), (plan.rows_inserted, plan.rows_updated, plan.rows_deleted), "{what}");
            assert_eq!(merged.applied, !conflicts, "{what}");
            narrow += u32::from(merged.tables_skipped > 0);
        }
        assert_eq!(rows(&db), rows(&whole), "{what}");
        // The higher number stays, for every table that is there, and none goes down.
        let after = numbers(&db);
        let there = |name: &str| one::<bool>(&db, &format!("SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE name = '{name}')"));
        for name in before.keys().chain(on_branch.keys()) {
            let both = before.get(name).max(on_branch.get(name));
            let right = if conflicts || right.is_err() { before.get(name) } else { both.filter(|_| there(name)) };
            let new_rows_may_raise_it = right.is_some() && !conflicts;
            assert!(after.get(name) == right || new_rows_may_raise_it && after.get(name) > right, "{what}: {name} {before:?} {on_branch:?} {after:?}");
        }
        // A changeset has exactly what one has that reads both completely, and `revert` takes all of it back.
        let changeset = repo.create_changeset("work", "main", None).unwrap().changeset;
        let source = PathBuf::from(repo.get_revision(&changeset.source_rev_id).unwrap().snapshot_path);
        let (from, to, sha) = (&changeset.base_rev_id, &changeset.source_rev_id, &changeset.source_sha256);
        let mut all = build_logical_changeset(&open(&base), &open(&source), from, to, sha, None).unwrap();
        all.binding = changeset.binding.clone();
        assert_eq!(changeset.changeset_sha256, all.compute_digest(), "{what}");
        let reverted = repo.revert_revisions(from, to, "work", &LogicalMergeOptions::default());
        assert_eq!(reverted.as_ref().is_ok_and(|r| r.applied || r.mode == "noop"), changeset.invertible, "{what}: {reverted:?}");
        if changeset.invertible {
            // `rows` gives those of `sqlite_sequence` without its name.
            let without_numbers = |path: &Path| rows(path).into_iter().filter(|r| !r.starts_with("Text(")).collect::<BTreeSet<_>>();
            let (now, before) = (without_numbers(&work), without_numbers(&base));
            let other: Vec<_> = now.symmetric_difference(&before).collect();
            assert!(other.is_empty(), "{what}: {other:?} {reverted:?}");
        }
        // No id is given twice.
        for t in ["auto_a", "auto_b"] {
            let highest: i64 = one(&db, &format!("SELECT max(id) FROM {t}"));
            exec(&db, &format!("INSERT INTO {t} (a) VALUES ('next')"));
            assert!(one::<i64>(&db, &format!("SELECT max(id) FROM {t}")) > highest, "{what}");
        }
    }
    assert!(narrow > 0, "every merge has read everything");
    println!("{seeds}: {narrow} merges didn't read everything");
}

/// The hash of the target needs a copy of the whole database. Only `exact` mode compares it, so only that one makes it. If the target is gone,
/// both say so.
#[test]
fn only_exact_mode_pays_for_a_hash_of_the_target() {
    for (mode, length, still_applies) in [(ChangesetApplyMode::Exact, 64, false), (ChangesetApplyMode::Reconcile, 0, true)] {
        let (_dir, db, repo, _) = app("UPDATE users SET n = 5 WHERE id = 1", "");
        let create = || repo.create_changeset_with_binding("work", "main", None, mode, &LogicalMergeOptions::default(), None);
        let made = create().unwrap();
        assert_eq!(made.changeset.binding.as_ref().unwrap().target_head_sha256.len(), length, "{mode:?}");
        assert!(made.changeset.verify_digest() && repo.validate_changeset(&made.id, &LogicalMergeOptions::default()).unwrap().valid, "{mode:?}");
        exec(&db, "UPDATE users SET n = 9 WHERE id = 2");
        assert_eq!(repo.validate_changeset(&made.id, &LogicalMergeOptions::default()).unwrap().valid, still_applies, "{mode:?}");
        assert_eq!(repo.apply_changeset(&made.id, &LogicalMergeOptions::default()).is_ok_and(|m| m.applied), still_applies, "{mode:?}");
        assert_eq!(one::<String>(&db, "SELECT group_concat(n) FROM users"), if still_applies { "5,9" } else { "1,9" }, "{mode:?}");

        std::fs::rename(&db, db.with_extension("away")).unwrap();
        let error = create().unwrap_err().to_string();
        assert!(error.contains("app.sqlite3' is missing"), "{mode:?}: {error}");
        assert!(!db.exists(), "{mode:?}: an empty database was made");
    }
}

/// `restore` says how many rows it has overwritten. SQLite counts them for that, and `diff` finds the same.
#[test]
fn the_count_of_a_restore_is_the_one_of_a_diff() {
    let dir = std::env::temp_dir().join(format!("count-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("app.sqlite3");
    let exec = |sql: &str| Connection::open(&db).unwrap().execute_batch(sql).unwrap();
    let tables = [("a", "id INTEGER PRIMARY KEY, x TEXT)"), ("\"it's b\"", "id TEXT PRIMARY KEY, x TEXT) WITHOUT ROWID"), ("c", "id INT, x TEXT)"), ("d", "id INT, x TEXT, \"the \"\"n\" INT, PRIMARY KEY (id, x))"), ("e", "id TEXT PRIMARY KEY COLLATE NOCASE, x TEXT COLLATE NOCASE)")];
    for (name, columns) in tables {
        exec(&format!("CREATE TABLE {name} ({columns}; INSERT INTO {name} (id, x) VALUES (1, 'one'), (2, 'two'), (3, {}), (4, 'four'), (5, 'five');", if name == "d" { "''" } else { "NULL" }));
    }
    exec("CREATE TABLE goes (x); INSERT INTO goes VALUES (1), (2); CREATE VIRTUAL TABLE words USING fts5(w); INSERT INTO words VALUES ('one two');");
    let (repo, _) = LocalBranchRepo::init(&db).unwrap();
    let before = repo.checkpoint("main", None).unwrap().rev_id;
    let same = repo.checkpoint("main", None).unwrap().rev_id;
    let limit = std::time::Duration::from_secs(60);
    assert_eq!(repo.count_changes(&before, &same, limit).unwrap(), litebucket_vfs::RowsOverwritten::default());
    for (name, _) in tables {
        exec(&format!("DELETE FROM {name} WHERE id = 1; UPDATE {name} SET x = 'TWO' WHERE id = 2; UPDATE {name} SET x = 'three' WHERE id = 3; UPDATE {name} SET x = 'FOUR' WHERE id = 4; INSERT INTO {name} (id, x) VALUES (6, 'six'), (7, 'seven');"));
    }
    exec("ALTER TABLE a ADD COLUMN later TEXT; DROP TABLE goes; CREATE TABLE comes (x); INSERT INTO comes VALUES (1), (2), (3);");
    let after = repo.checkpoint("main", None).unwrap().rev_id;
    let count = repo.count_changes(&before, &after, limit).unwrap();
    let diff = repo.diff(&before, &after, false, true, 1).unwrap().row_diffs;
    let sum = |of: fn(&litebucket_vfs::TableRowDiff) -> usize| diff.iter().filter(|t| !t.table.starts_with("words")).map(of).sum::<usize>() as i64;
    assert_eq!((count.rows_gone, count.rows_back, count.rows_changed), (sum(|t| t.deleted), sum(|t| t.inserted), sum(|t| t.modified)), "{diff:?}");
    // In `d`, `x` is a part of the key: a row with another one is another row.
    assert_eq!((count.rows_gone, count.rows_back, count.rows_changed), (4 + 4 + 2, 4 * 2 + 5 + 3, 4 * 3));
    let _ = std::fs::remove_dir_all(&dir);
}

/// If a migration has made another column the key, each row looks through the whole other table: 20,000 rows took 6 s, and 200,000 would take ten
/// minutes. The count gives up in time.
#[test]
fn a_count_that_would_take_for_ever_ends() {
    let dir = Dir::new();
    let db = dir.0.join("app.sqlite3");
    exec(&db, "PRAGMA journal_mode = WAL; PRAGMA synchronous = OFF; CREATE TABLE t (id INTEGER, uuid TEXT PRIMARY KEY);
        WITH RECURSIVE i(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM i WHERE n < 200000) INSERT INTO t SELECT n, 'u' || n FROM i");
    let (repo, _) = LocalBranchRepo::init(&db).unwrap();
    let before = repo.checkpoint("main", None).unwrap().rev_id;
    exec(&db, "CREATE TABLE a_t (id INTEGER PRIMARY KEY, uuid TEXT); INSERT INTO a_t SELECT * FROM t; DROP TABLE t; ALTER TABLE a_t RENAME TO t");
    let after = repo.checkpoint("main", None).unwrap().rev_id;
    let start = std::time::Instant::now();
    let stopped = repo.count_changes(&before, &after, std::time::Duration::from_secs(1)).unwrap_err().to_string();
    assert!(stopped.contains("interrupted") && start.elapsed() < std::time::Duration::from_secs(20), "{stopped} after {:?}", start.elapsed());
}
