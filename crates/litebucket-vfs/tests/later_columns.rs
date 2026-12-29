//! A migration adds a column to the live database while a change waits for its yes, or before somebody takes one back. The change doesn't know that
//! column. A row that it deletes may have something there that somebody has just written, and that must not be gone without a word.

use std::path::{Path, PathBuf};

use litebucket_vfs::rusqlite::Connection;
use litebucket_vfs::rusqlite::types::Value;
use litebucket_vfs::{ChangesetApplyMode, LocalBranchRepo, LocalMergeReport, LogicalMergeOptions, MergeConflictPolicy, MergeGranularity};

struct Dir(PathBuf);

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct App {
    _dir: Dir,
    db: PathBuf,
    repo: LocalBranchRepo,
    way: &'static str,
    opts: LogicalMergeOptions,
    id: String,
    revs: (String, String),
}

const WAYS: [&str; 4] = ["merge", "apply", "pr merge", "revert"];
const T: &str = "CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER);";

fn exec(path: &Path, sql: &str) {
    Connection::open(path).unwrap().execute_batch(sql).unwrap_or_else(|e| panic!("{e}: {sql}"));
}

fn opts(granularity: MergeGranularity, policy: MergeConflictPolicy) -> LogicalMergeOptions {
    LogicalMergeOptions { granularity, policy, ..Default::default() }
}

impl App {
    /// `t` has the rows 1 and 2, and `change` runs on a branch. For `revert`, it's the other way round: `back` has gone live, and is taken back later.
    fn new(way: &'static str, table: &str, change: &str, back: &str, opts: LogicalMergeOptions) -> Self {
        let dir = Dir(std::env::temp_dir().join(format!("later-{}", uuid::Uuid::new_v4())));
        std::fs::create_dir_all(&dir.0).unwrap();
        let db = dir.0.join("app.sqlite3");
        exec(&db, &format!("PRAGMA journal_mode = WAL; PRAGMA synchronous = OFF; {table} INSERT INTO t VALUES (1, 1), (2, 2);"));
        if way == "revert" && back.starts_with("INSERT") {
            exec(&db, "DELETE FROM t WHERE id = 2");
        }
        let (repo, _) = LocalBranchRepo::init(&db).unwrap();
        let work = repo.branch("main", "work", None, None, false).unwrap().path;
        exec(Path::new(&work), if way == "revert" { back } else { change });
        let (mut id, mut revs) = (String::new(), Default::default());
        match way {
            "pr merge" => id = repo.create_pr_with_policy("work", "main", "a change", "me", &opts).unwrap().id,
            "apply" | "revert" => {
                let made = repo.create_changeset_with_binding("work", "main", None, ChangesetApplyMode::Reconcile, &opts, None).unwrap();
                if way == "revert" {
                    assert!(repo.apply_changeset(&made.id, &opts).unwrap().applied);
                }
                (id, revs) = (made.id, (made.base_rev_id, made.source_rev_id));
            }
            _ => {}
        }
        Self { _dir: dir, db, repo, way, opts, id, revs }
    }

    fn run(&self) -> Result<LocalMergeReport, litebucket_vfs::VfsError> {
        match self.way {
            "merge" => self.repo.merge("work", "main", None, &self.opts),
            "apply" => self.repo.apply_changeset(&self.id, &self.opts),
            "pr merge" => self.repo.merge_pr(&self.id, &self.opts, false),
            _ => self.repo.revert_revisions(&self.revs.0, &self.revs.1, "main", &self.opts),
        }
    }

    fn rows(&self) -> Vec<Vec<Value>> {
        let conn = Connection::open(&self.db).unwrap();
        let mut rows = conn.prepare("SELECT * FROM t ORDER BY 1").unwrap();
        let n = rows.column_count();
        rows.query_map([], |r| (0..n).map(|i| r.get(i)).collect()).unwrap().collect::<Result<_, _>>().unwrap()
    }
}

/// As Rails does it for everything that `ALTER TABLE` can't: a new table, the rows copied, and the old name.
fn made_anew(columns: &str, copied: &str) -> String {
    format!("CREATE TABLE a_t (id INTEGER PRIMARY KEY, n INTEGER, {columns}); INSERT INTO a_t (id, n{copied} FROM t; DROP TABLE t; ALTER TABLE a_t RENAME TO t;")
}

/// The change deletes row 2. A migration, what somebody writes after it, and the columns because of which the row stays.
fn cases() -> Vec<(String, &'static str, &'static [&'static str])> {
    let gold = "ALTER TABLE t ADD COLUMN tier TEXT DEFAULT 'gold'";
    let alter = |sql: &str| sql.to_string();
    let made_strict = "CREATE TABLE a_t (id INTEGER PRIMARY KEY, n INTEGER, tier ANY DEFAULT '5') STRICT; INSERT INTO a_t (id, n) SELECT id, n FROM t; DROP TABLE t; ALTER TABLE a_t RENAME TO t";
    vec![
        (alter(gold), "", &[]),
        (alter(gold), "UPDATE t SET tier = 'silver' WHERE id = 2", &["tier"]),
        (alter(gold), "UPDATE t SET tier = 'silver' WHERE id = 1", &[]),
        (alter(gold), "UPDATE t SET tier = 'gold'", &[]),
        // `NULL` is nothing, whoever has written it.
        (alter(gold), "UPDATE t SET tier = NULL", &[]),
        (alter(gold), "UPDATE t SET tier = ''", &["tier"]),
        // Without a default, nothing is there, whoever has written that.
        (alter("ALTER TABLE t ADD COLUMN tier TEXT"), "", &[]),
        (alter("ALTER TABLE t ADD COLUMN tier TEXT"), "UPDATE t SET tier = NULL", &[]),
        (alter("ALTER TABLE t ADD COLUMN tier TEXT"), "UPDATE t SET tier = 'silver'", &["tier"]),
        // `change_column_default` doesn't touch the rows that are there.
        (made_anew("tier TEXT DEFAULT 'new'", ", tier) SELECT id, n, NULL"), "", &[]),
        (made_anew("tier TEXT DEFAULT 'new'", ", tier) SELECT id, n, 'old'"), "", &["tier"]),
        // The default as the column stores it.
        (alter("ALTER TABLE t ADD COLUMN tier INTEGER NOT NULL DEFAULT '5'"), "", &[]),
        (alter("ALTER TABLE t ADD COLUMN tier INTEGER DEFAULT '5'"), "UPDATE t SET tier = 6", &["tier"]),
        (alter("ALTER TABLE t ADD COLUMN tier decimal(12,2) DEFAULT 1.0"), "", &[]),
        (alter("ALTER TABLE t ADD COLUMN tier BOOLEAN DEFAULT TRUE NOT NULL"), "", &[]),
        (alter("ALTER TABLE t ADD COLUMN tier BLOB DEFAULT x'00ff'"), "", &[]),
        (alter("ALTER TABLE t ADD COLUMN tier DEFAULT gold"), "", &[]),
        (alter("ALTER TABLE t ADD COLUMN \"the \"\"tier\" TEXT DEFAULT 'it''s'"), "", &[]),
        (made_strict.into(), "", &[]),
        (made_strict.into(), "UPDATE t SET tier = 5", &["tier"]),
        // The migration itself has filled it in, for every row.
        (format!("{gold}; UPDATE t SET tier = 'tier ' || id"), "", &["tier"]),
        // Two of them, and one was written.
        (format!("{gold}; ALTER TABLE t ADD COLUMN level INTEGER DEFAULT 0"), "UPDATE t SET level = 3", &["level"]),
        (format!("{gold}; ALTER TABLE t ADD COLUMN level INTEGER DEFAULT 0"), "UPDATE t SET level = 3, tier = 'silver'", &["tier", "level"]),
        // Nobody can write there.
        (alter("ALTER TABLE t ADD COLUMN twice INTEGER GENERATED ALWAYS AS (n * 2) VIRTUAL"), "", &[]),
        (made_anew("twice INTEGER GENERATED ALWAYS AS (n * 2) STORED", ") SELECT id, n"), "", &[]),
        // The whole table made anew.
        (made_anew("tier varchar DEFAULT 'gold'", ") SELECT id, n"), "", &[]),
        (made_anew("tier varchar DEFAULT 'gold'", ") SELECT id, n"), "UPDATE t SET tier = 'silver'", &["tier"]),
        (made_anew("tier varchar NOT NULL", ", tier) SELECT id, n, 'x'"), "", &["tier"]),
        // An expression.
        (made_anew("tier INTEGER DEFAULT (abs(-5))", ") SELECT id, n"), "", &[]),
        (made_anew("tier INTEGER DEFAULT (abs(-5))", ") SELECT id, n"), "UPDATE t SET tier = -5", &["tier"]),
        // It depends on the moment, so nobody knows whether somebody has written that.
        (made_anew("at TEXT DEFAULT CURRENT_TIMESTAMP", ", at) SELECT id, n, '2020-01-01 00:00:00'"), "", &["at"]),
        (made_anew("at INTEGER DEFAULT (random())", ") SELECT id, n"), "", &["at"]),
        // Also if it's still the same today.
        (made_anew("at TEXT DEFAULT CURRENT_DATE", ") SELECT id, n"), "UPDATE t SET at = date('now')", &["at"]),
        (made_anew("at TEXT DEFAULT ('on ' || CURRENT_DATE)", ") SELECT id, n"), "", &["at"]),
        (made_anew("at TEXT DEFAULT (strftime('%Y', 'now'))", ") SELECT id, n"), "", &["at"]),
        // Only the app has this function.
        (made_anew("who TEXT DEFAULT (app_user())", ", who) SELECT id, n, 'me'"), "", &["who"]),
        // An index is no column.
        (alter("CREATE INDEX by_n ON t (n)"), "", &[]),
    ]
}

#[test]
fn nothing_that_somebody_has_written_goes_without_a_word() {
    // They mostly wait for the disk.
    std::thread::scope(|s| {
        for way in WAYS {
            for granularity in [MergeGranularity::Row, MergeGranularity::Column] {
                s.spawn(move || each_case(way, granularity));
            }
        }
    });
}

fn each_case(way: &'static str, granularity: MergeGranularity) {
    for (migration, person, stays) in cases() {
        let what = format!("{way}, {granularity:?}, {migration}; {person}");
        for policy in [MergeConflictPolicy::Fail, MergeConflictPolicy::TargetWins, MergeConflictPolicy::BranchWins] {
            if stays.is_empty() && policy != MergeConflictPolicy::Fail {
                continue;
            }
            let app = App::new(way, T, "DELETE FROM t WHERE id = 2", "INSERT INTO t VALUES (2, 2)", opts(granularity, policy));
            exec(&app.db, &format!("{migration}; {person}"));
            let before = app.rows();
            let dry = LogicalMergeOptions { dry_run: true, ..app.opts.clone() };
            let would = match way {
                "merge" => app.repo.merge("work", "main", None, &dry),
                "apply" => app.repo.apply_changeset(&app.id, &dry),
                "pr merge" => app.repo.merge_pr(&app.id, &dry, false),
                _ => app.repo.revert_revisions(&app.revs.0, &app.revs.1, "main", &dry),
            };
            assert_eq!(would.unwrap().mode, if stays.is_empty() || policy != MergeConflictPolicy::Fail { "dry_run" } else { "conflict" }, "{what}");
            if way == "apply" {
                let valid = app.repo.validate_changeset(&app.id, &app.opts).unwrap();
                assert_eq!(valid.valid, stays.is_empty() || policy != MergeConflictPolicy::Fail, "{what}: {valid:?}");
            }
            let report = app.run().unwrap_or_else(|e| panic!("{what}: {e}"));
            let gone = stays.is_empty() || policy == MergeConflictPolicy::BranchWins;
            assert_eq!(app.rows(), if gone { before[..1].to_vec() } else { before }, "{what}, {policy:?}: {report:?}");
            if stays.is_empty() {
                assert!(report.applied && report.conflicts.is_empty() && report.rows_deleted == 1, "{what}: {report:?}");
                continue;
            }
            let [conflict] = &report.conflicts[..] else { panic!("{what}: {report:?}") };
            assert!(conflict.kind.ends_with("update_delete") && conflict.conflicting_columns == stays, "{what}: {conflict:?}");
            let (detail, open) = (conflict.detail.as_ref().unwrap(), policy == MergeConflictPolicy::Fail);
            assert!(stays.iter().all(|c| detail.contains(&format!("'{c}'")) && conflict.target_row.as_ref().unwrap().contains_key(*c)), "{what}: {conflict:?}");
            assert!(detail.contains(if ["at", "who"].contains(&stays[0]) { "that's something else each time" } else { "somebody has written it, or a migration has" }), "{detail}");
            assert!(!person.contains("tier = 'silver'") || detail.contains("'tier' has 'silver'"), "{detail}");
            assert_eq!(detail.contains("run `checkpoint` before `branch-wins`"), open, "{detail}");
            assert_eq!((report.applied, detail.contains("--resolve"), detail.contains("Make a new branch after the migration")), (!open, open, open && way != "revert"), "{what}: {detail}");
        }
    }
}

/// One row can be decided by hand. As long as the other one isn't, nothing changes.
#[test]
fn each_row_can_be_decided_by_itself() {
    for way in WAYS {
        // The rows that would go: `revert` takes back two new ones.
        let ids = if way == "revert" { [4, 5] } else { [2, 3] };
        for decided in [1, 2] {
            let conflict_overrides = ids[..decided].iter().map(|id| (format!("t:{{\"id\":{id}}}"), MergeConflictPolicy::BranchWins)).collect();
            let table = format!("{T} INSERT INTO t VALUES (3, 3);");
            let app = App::new(way, &table, "DELETE FROM t WHERE id > 1", "INSERT INTO t VALUES (4, 4), (5, 5)", LogicalMergeOptions { conflict_overrides, ..Default::default() });
            exec(&app.db, "ALTER TABLE t ADD COLUMN tier TEXT DEFAULT 'gold'; UPDATE t SET tier = 'silver'");
            let before = app.rows();
            let report = app.run().unwrap();
            let open = report.conflicts.iter().filter(|c| c.resolution == "unresolved").count();
            assert_eq!((report.applied, report.conflicts.len(), open), (decided == 2, 2, 2 - decided), "{way}: {report:?}");
            let left = if decided == 2 { before.len() - 2 } else { before.len() };
            assert_eq!(app.rows(), before[..left], "{way}");
        }
    }
}

/// A row that the change only edits keeps what somebody has written, also with `--granularity row`: nothing is lost.
#[test]
fn an_edited_row_keeps_what_somebody_has_written() {
    for way in WAYS {
        for granularity in [MergeGranularity::Row, MergeGranularity::Column] {
            for migration in ["ALTER TABLE t ADD COLUMN tier TEXT DEFAULT 'gold'".to_string(), made_anew("tier TEXT DEFAULT 'gold'", ") SELECT id, n")] {
                let app = App::new(way, T, "UPDATE t SET n = 7 WHERE id = 2", "UPDATE t SET n = 0 WHERE id = 2", opts(granularity, MergeConflictPolicy::Fail));
                exec(&app.db, &format!("{migration}; UPDATE t SET tier = 'silver' WHERE id = 2"));
                let report = app.run().unwrap();
                assert!(report.applied && report.conflicts.is_empty(), "{way}: {report:?}");
                let n = if way == "revert" { 2 } else { 7 };
                assert_eq!(app.rows()[1], [Value::Integer(2), Value::Integer(n), Value::Text("silver".into())], "{way}, {granularity:?}");
            }
        }
    }
}

/// A row that comes back gets the default, or the reason why it can't.
#[test]
fn a_row_comes_back_after_a_migration() {
    let back = || App::new("revert", T, "", "DELETE FROM t WHERE id = 2", LogicalMergeOptions::default());
    for (migration, value) in [("ALTER TABLE t ADD COLUMN tier TEXT DEFAULT 'gold'".to_string(), Value::Text("gold".into())), ("ALTER TABLE t ADD COLUMN tier TEXT".into(), Value::Null)] {
        let app = back();
        exec(&app.db, &migration);
        assert!(app.run().unwrap().applied, "{migration}");
        assert_eq!(app.rows()[1], [Value::Integer(2), Value::Integer(2), value], "{migration}");
    }
    let app = back();
    exec(&app.db, &made_anew("tier TEXT NOT NULL", ", tier) SELECT id, n, 'x'"));
    let before = app.rows();
    let error = app.run().unwrap_err().to_string();
    assert!(error.contains("t.tier"), "{error}");
    assert_eq!(app.rows(), before);
}

/// If a column is gone, has another name or another type, or if there's no key, nobody knows what belongs together. Nothing is changed then.
#[test]
fn another_table_is_refused_and_says_what_is_different() {
    for (table, migration, says) in [
        (T, "ALTER TABLE t RENAME COLUMN n TO number".to_string(), "'n' is gone, and 'number' is new"),
        (T, "ALTER TABLE t ADD COLUMN x TEXT; ALTER TABLE t DROP COLUMN n".into(), "'n' is gone, and 'x' is new"),
        (T, "ALTER TABLE t DROP COLUMN n".into(), "'n' is gone"),
        (T, "CREATE TABLE a_t (id INTEGER PRIMARY KEY, n TEXT); INSERT INTO a_t SELECT * FROM t; DROP TABLE t; ALTER TABLE a_t RENAME TO t;".into(), "another type"),
        (T, "CREATE TABLE a_t (id INTEGER, n INTEGER PRIMARY KEY); INSERT INTO a_t SELECT * FROM t; DROP TABLE t; ALTER TABLE a_t RENAME TO t;".into(), "another primary key"),
        (T, "CREATE TABLE a_t (n INTEGER, id INTEGER PRIMARY KEY); INSERT INTO a_t SELECT n, id FROM t; DROP TABLE t; ALTER TABLE a_t RENAME TO t;".into(), "in another order"),
        ("CREATE TABLE t (id INTEGER, n INTEGER);", "ALTER TABLE t ADD COLUMN tier TEXT DEFAULT 'gold'".into(), "no primary key"),
    ] {
        for way in WAYS {
            let app = App::new(way, table, "DELETE FROM t WHERE id = 2", "INSERT INTO t VALUES (2, 2)", LogicalMergeOptions::default());
            exec(&app.db, &migration);
            let before = app.rows();
            let report = app.run().unwrap();
            assert_eq!((report.mode.as_str(), app.rows()), ("conflict", before), "{way}, {migration}");
            let conflict = &report.conflicts[0];
            if way == "revert" && says == "another type" {
                // The names are the same, so each row says for itself that it's another one now.
                assert_eq!(conflict.kind, "update_delete");
                continue;
            }
            assert_eq!(conflict.kind, "schema_conflict", "{way}, {migration}");
            let detail = conflict.detail.as_ref().unwrap();
            if way == "revert" {
                assert!(detail.contains(says) && detail.contains("Nothing was changed") && detail.contains("litebucket diff '"), "{migration}: {detail}");
            }
        }
    }
}

/// `revert` takes back a new table. What somebody has written there since isn't a part of the change.
#[test]
fn a_new_table_only_goes_with_its_own_rows() {
    const NOTES: &str = "CREATE TABLE notes (id INTEGER PRIMARY KEY, x TEXT);";
    for (made, since, stays) in [
        ("INSERT INTO notes VALUES (1, 'a')", "", None),
        ("INSERT INTO notes VALUES (1, 'a')", "DELETE FROM notes", None),
        ("INSERT INTO notes VALUES (1, 'a')", "CREATE INDEX i ON notes (x); ALTER TABLE notes ADD COLUMN y TEXT DEFAULT 'none'", None),
        ("INSERT INTO notes VALUES (1, 'a')", "INSERT INTO notes VALUES (2, 'since'), (3, 'since')", Some("2 more row(s)")),
        ("INSERT INTO notes VALUES (1, 'a')", "DELETE FROM notes; INSERT INTO notes VALUES (2, 'since')", Some("1 more row(s)")),
        ("INSERT INTO notes VALUES (1, 'a')", "ALTER TABLE notes ADD COLUMN y TEXT; INSERT INTO notes VALUES (2, 'since', 'b')", Some("1 more row(s)")),
        ("INSERT INTO notes VALUES (1, 'a')", "ALTER TABLE notes ADD COLUMN y TEXT; UPDATE notes SET y = 'b'", Some("'y'")),
        ("INSERT INTO notes VALUES (1, 'a')", "UPDATE notes SET x = 'since'", Some("")),
        ("", "INSERT INTO notes VALUES (2, 'since')", Some("1 more row(s)")),
        ("", "", None),
    ] {
        for policy in [MergeConflictPolicy::Fail, MergeConflictPolicy::BranchWins, MergeConflictPolicy::TargetWins] {
            let app = App::new("revert", T, "", &format!("{NOTES} INSERT INTO t VALUES (3, 3); {made}"), opts(MergeGranularity::Column, policy));
            exec(&app.db, since);
            let rows = || Connection::open(&app.db).unwrap().query_row("SELECT count(*) FROM notes", [], |r| r.get::<_, i64>(0)).ok();
            let before = rows();
            let report = app.run().unwrap();
            // Rows that nobody has decided about are never in the way of a decision on the change's own.
            let goes = stays.is_none() || policy == MergeConflictPolicy::BranchWins && !stays.unwrap().contains("row(s)");
            assert_eq!((report.applied, rows()), (goes, if goes { None } else { before }), "{made}; {since}, {policy:?}: {report:?}");
            assert!(stays.is_none_or(|s| report.conflicts.iter().any(|c| c.table == "notes" && c.detail.as_deref().unwrap_or_default().contains(s))), "{made}; {since}: {report:?}");
            assert_eq!(app.rows().len(), if goes { 2 } else { 3 }, "{made}; {since}: the other table");
            let kept = policy == MergeConflictPolicy::TargetWins && stays.is_some_and(|s| !s.contains("row(s)"));
            assert_eq!(report.conflicts.iter().any(|c| c.detail.as_deref().unwrap_or_default().contains("1 row(s) in it stay with target-wins")), kept, "{made}; {since}: {report:?}");
            assert!(!kept || report.tables_dropped.is_empty(), "{made}; {since}: {report:?}");
        }
    }
}

/// A row of the change is gone, and somebody has added one whose key is equal to SQLite, but isn't the same. They must not cancel each other out.
#[test]
fn a_new_table_stays_if_a_row_has_an_equal_key() {
    for (key, own, since) in [("TEXT PRIMARY KEY COLLATE NOCASE", "'a'", "'A'"), ("TEXT PRIMARY KEY COLLATE RTRIM", "'a'", "'a '"), ("PRIMARY KEY", "1", "1.0")] {
        for policy in [MergeConflictPolicy::Fail, MergeConflictPolicy::BranchWins, MergeConflictPolicy::TargetWins] {
            let app = App::new("revert", T, "", &format!("CREATE TABLE notes (id {key}, x TEXT); INSERT INTO notes VALUES ({own}, 'mine')"), opts(MergeGranularity::Column, policy));
            exec(&app.db, &format!("DELETE FROM notes; INSERT INTO notes VALUES ({since}, 'since')"));
            let report = app.run().unwrap();
            let left: String = Connection::open(&app.db).unwrap().query_row("SELECT x FROM notes", [], |r| r.get(0)).unwrap();
            assert_eq!((report.mode.as_str(), left.as_str()), ("conflict", "since"), "{key}, {policy:?}: {report:?}");
        }
    }
}

/// A row with a new key is a deleted one and a new one. What somebody has written into a later column doesn't move along, and with a unique column
/// the row can neither stay nor go.
#[test]
fn a_row_with_a_new_key_says_what_works() {
    for unique in ["", " UNIQUE"] {
        for way in WAYS {
            let table = format!("CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER{unique});");
            let change = "UPDATE t SET id = 7 WHERE id = 2";
            let made = |policy, since: &str| {
                let app = App::new(way, &table, change, change, opts(MergeGranularity::Column, policy));
                exec(&app.db, &format!("ALTER TABLE t ADD COLUMN tier TEXT DEFAULT 'gold'; {since}"));
                app
            };
            let app = made(MergeConflictPolicy::Fail, "UPDATE t SET tier = 'silver'");
            let before = app.rows();
            let report = app.run().unwrap();
            let detail = report.conflicts[0].detail.as_deref().unwrap();
            assert_eq!((report.mode.as_str(), app.rows()), ("conflict", before), "{way}: {report:?}");
            assert_eq!((detail.contains("Neither side works here"), detail.contains("--resolve")), (!unique.is_empty(), unique.is_empty()), "{way}: {detail}");
            assert_eq!(detail.contains("its value doesn't move along"), unique.is_empty(), "{way}: {detail}");
            assert_eq!(detail.contains(if way == "revert" { "litebucket diff '" } else { "make the change there again" }), !unique.is_empty(), "{way}: {detail}");
            // It's true.
            let app = made(MergeConflictPolicy::BranchWins, "UPDATE t SET tier = 'silver'");
            assert_eq!(app.run().is_ok_and(|r| r.applied), unique.is_empty(), "{way}");
            let app = made(MergeConflictPolicy::TargetWins, "UPDATE t SET tier = 'silver'");
            assert_eq!(app.run().is_ok_and(|r| r.applied), unique.is_empty(), "{way}");
            // Nothing is there, so nothing can get lost.
            let app = made(MergeConflictPolicy::Fail, "UPDATE t SET tier = NULL");
            assert!(app.run().unwrap().applied, "{way}, {unique}");
        }
    }
}

/// The other way round: only the branch has the new column, or both have one with the same name and another default. That was refused before, too.
#[test]
fn a_new_column_on_the_branch_is_refused() {
    for on_main in ["", "ALTER TABLE t ADD COLUMN tier TEXT DEFAULT 'gold'"] {
        for way in ["merge", "pr merge"] {
            let app = App::new(way, T, "ALTER TABLE t ADD COLUMN tier TEXT DEFAULT 'silver'; DELETE FROM t WHERE id = 2", "", LogicalMergeOptions::default());
            exec(&app.db, on_main);
            let before = app.rows();
            let report = app.run().unwrap();
            assert_eq!((report.mode.as_str(), app.rows()), ("conflict", before), "{way}, {on_main}: {report:?}");
        }
    }
}

/// SQLite drops an index and a trigger with their table without a word, and a view fails from then on. If the change doesn't know them, the answer names them.
#[test]
fn what_goes_with_a_table_is_named() {
    const NOTES: &str = "CREATE TABLE notes (id INTEGER PRIMARY KEY, x TEXT); CREATE INDEX own ON notes (id, x); CREATE VIEW mine AS SELECT x FROM notes;";
    const SINCE: &str = "CREATE INDEX since ON notes (x); CREATE TRIGGER told AFTER INSERT ON notes BEGIN SELECT 1; END; CREATE VIEW seen AS SELECT x FROM notes; CREATE VIEW of_t AS SELECT n FROM t; CREATE INDEX by_n ON t (n); CREATE VIEW no_function AS SELECT of_the_app(x) FROM notes;";
    for way in ["merge", "pr merge", "revert"] {
        for (since, named) in [("", vec![]), (SINCE, vec!["index 'since' on 'notes'", "trigger 'told' on 'notes'", "view 'seen', which fails now"])] {
            let app = App::new(way, &format!("{T} {}", if way == "revert" { "" } else { NOTES }), "DROP VIEW mine; DROP TABLE notes", "CREATE TABLE notes (id INTEGER PRIMARY KEY, x TEXT)", LogicalMergeOptions::default());
            exec(&app.db, since);
            for dry_run in [true, false] {
                let options = LogicalMergeOptions { dry_run, ..Default::default() };
                let report = match way {
                    "merge" => app.repo.merge("work", "main", None, &options),
                    "pr merge" => app.repo.merge_pr(&app.id, &options, false),
                    _ => app.repo.revert_revisions(&app.revs.0, &app.revs.1, "main", &options),
                }
                .unwrap();
                assert_eq!((report.applied, report.gone_with_tables.iter().map(String::as_str).collect::<Vec<_>>()), (!dry_run, named.clone()), "{way}: {report:?}");
            }
            // It's true.
            let conn = Connection::open(&app.db).unwrap();
            assert_eq!((conn.prepare("SELECT * FROM seen").is_ok(), conn.prepare("SELECT * FROM of_t").is_ok()), (false, !since.is_empty()), "{way}");
        }
    }
}
