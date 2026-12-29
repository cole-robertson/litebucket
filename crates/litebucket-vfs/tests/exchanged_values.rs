//! Rows can take over a unique value from each other. SQLite checks it at every row, not at the end of a transaction, so a merge that
//! writes one row after the other has to find an order, or make room.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use litebucket_vfs::rusqlite::Connection;
use litebucket_vfs::rusqlite::types::Value;
use litebucket_vfs::{LocalBranchRepo, LogicalMergeOptions};

struct Dir(PathBuf);

impl Dir {
    fn new() -> Self {
        let dir = std::env::temp_dir().join(format!("exchanged-values-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn exec(path: &Path, sql: &str) {
    Connection::open(path).unwrap().execute_batch(sql).unwrap_or_else(|e| panic!("{e}: {sql}"));
}

/// Every row of `table` with its rowid, if it has one.
fn rows(path: &Path, table: &str) -> Vec<Vec<Value>> {
    let c = Connection::open(path).unwrap();
    let read = |sql: &str| -> Result<Vec<Vec<Value>>, _> {
        let mut all = c.prepare(sql)?;
        let columns = all.column_count();
        all.query_map([], |r| (0..columns).map(|i| r.get(i)).collect())?.collect()
    };
    read(&format!("SELECT _rowid_, * FROM {table} ORDER BY 1")).or_else(|_| read(&format!("SELECT * FROM {table} ORDER BY 1"))).unwrap()
}

/// `base`, with a branch of it, both changed.
fn app(base: &str, on_branch: &str, on_target: &str) -> (Dir, PathBuf, LocalBranchRepo, PathBuf) {
    let dir = Dir::new();
    let db = dir.0.join("app.sqlite3");
    exec(&db, base);
    let (repo, _) = LocalBranchRepo::init(&db).unwrap();
    let work = PathBuf::from(repo.branch("main", "work", None, None, false).unwrap().path);
    exec(&work, on_branch);
    exec(&db, on_target);
    (dir, db, repo, work)
}

const LIST: &str = "CREATE TABLE t (id INTEGER PRIMARY KEY, position INTEGER, name TEXT); CREATE UNIQUE INDEX by_position ON t (position);
    INSERT INTO t VALUES (1, 1, 'a'), (2, 2, 'b'), (3, 3, 'c'), (4, 4, 'd'), (5, 5, 'e');";

/// Moves each row to the position that `new` gives for `position`, as an app does it: out of the way first.
fn moved(new: &str) -> String {
    format!("UPDATE t SET position = -position; UPDATE t SET position = (SELECT {new} FROM (SELECT -t.position AS position))")
}

/// `merge`, `pr`, `changeset`, and then `revert` of the same.
#[test]
fn rows_that_take_over_values_from_each_other_are_merged() {
    for (what, base, on_branch) in [
        ("two exchange", LIST, moved("CASE position WHEN 2 THEN 4 WHEN 4 THEN 2 ELSE position END")),
        ("a circle of three", LIST, moved("CASE position WHEN 1 THEN 2 WHEN 2 THEN 3 WHEN 3 THEN 1 ELSE position END")),
        ("two circles", LIST, moved("CASE position WHEN 1 THEN 2 WHEN 2 THEN 1 WHEN 3 THEN 4 WHEN 4 THEN 3 ELSE position END")),
        ("all move up", LIST, moved("position + 1")),
        ("all move down", LIST, moved("position - 1")),
        ("the other way round", LIST, moved("6 - position")),
        ("the first one is gone, and the others move up", LIST, format!("DELETE FROM t WHERE id = 1; {}", moved("position - 1"))),
        ("a new first one", LIST, format!("{}; INSERT INTO t VALUES (0, 1, 'new')", moved("position + 1"))),
        ("seeds loaded again in another order", LIST, "DELETE FROM t; INSERT INTO t VALUES (1, 5, 'e'), (2, 1, 'a'), (3, 3, 'c'), (4, 2, 'b')".into()),
        ("two indexes, each wants another order",
            "CREATE TABLE t (id INTEGER PRIMARY KEY, position INTEGER UNIQUE, name TEXT UNIQUE); INSERT INTO t VALUES (1, 1, 'a'), (2, 2, 'b'), (3, 3, 'c')",
            "DELETE FROM t; INSERT INTO t VALUES (1, 2, 'x'), (2, 9, 'a'), (3, 1, 'b')".into()),
        ("a new row waits for one that is in a circle",
            "CREATE TABLE t (id INTEGER PRIMARY KEY, position INTEGER UNIQUE, name TEXT UNIQUE); INSERT INTO t VALUES (2, 1, 'a'), (3, 2, 'b')",
            "DELETE FROM t; INSERT INTO t VALUES (1, 9, 'a'), (2, 2, 'x'), (3, 1, 'b')".into()),
        ("without an INTEGER PRIMARY KEY",
            "CREATE TABLE t (position INTEGER UNIQUE, name TEXT); INSERT INTO t (rowid, position, name) VALUES (7, 1, 'a'), (9, 2, 'b'), (30, 3, 'c')",
            moved("4 - position")),
        ("a value has moved to another row, and its old one is gone",
            "CREATE TABLE t (name TEXT UNIQUE); INSERT INTO t (rowid, name) VALUES (1, 'a'), (2, 'b'), (3, 'c')",
            "DELETE FROM t WHERE name = 'c'; INSERT INTO t (rowid, name) VALUES (9, 'c'); DELETE FROM t WHERE name = 'a'; INSERT INTO t (rowid, name) VALUES (3, 'a')".into()),
        ("a text as key",
            "CREATE TABLE t (id TEXT PRIMARY KEY, position INTEGER UNIQUE); INSERT INTO t (rowid, id, position) VALUES (7, 'x', 1), (9, 'y', 2), (30, 'z', 3)",
            moved("4 - position")),
        ("a new row waits, and the last row is out for a moment: it mustn't get its rowid",
            "CREATE TABLE t (id TEXT PRIMARY KEY, position INTEGER UNIQUE, name TEXT UNIQUE); INSERT INTO t (rowid, id, position, name) VALUES (2, 'y', 1, 'a'), (3, 'z', 2, 'b')",
            "UPDATE t SET position = -position, name = NULL; UPDATE t SET position = 2, name = 'x' WHERE id = 'y'; UPDATE t SET position = 1, name = 'b' WHERE id = 'z'; INSERT INTO t VALUES ('n', 9, 'a')".into()),
        ("WITHOUT ROWID",
            "CREATE TABLE t (a TEXT, b INTEGER, position INTEGER UNIQUE, PRIMARY KEY (b, a)) WITHOUT ROWID; INSERT INTO t VALUES ('x', 1, 1), ('y', 1, 2), ('x', 2, 3)",
            moved("4 - position")),
        ("a partial index",
            "CREATE TABLE t (id INTEGER PRIMARY KEY, position INTEGER, name TEXT); CREATE UNIQUE INDEX main_one ON t (position) WHERE name = 'main';
             INSERT INTO t VALUES (1, 1, 'main'), (2, 1, 'x'), (3, 1, 'x')",
            "UPDATE t SET name = 'x' WHERE id = 1; UPDATE t SET name = 'main' WHERE id = 3".into()),
        ("an index on an expression",
            "CREATE TABLE t (id INTEGER PRIMARY KEY, position INTEGER, name TEXT); CREATE UNIQUE INDEX by_name ON t (lower(name)); INSERT INTO t VALUES (1, 1, 'A'), (2, 2, 'b')",
            "UPDATE t SET name = '?' WHERE id = 1; UPDATE t SET name = 'a' WHERE id = 2; UPDATE t SET name = 'B' WHERE id = 1".into()),
        ("a generated column",
            "CREATE TABLE t (id INTEGER PRIMARY KEY, position INTEGER, twice INTEGER AS (position * 2) UNIQUE); INSERT INTO t (id, position) VALUES (1, 1), (2, 2)",
            moved("3 - position")),
    ] {
        for way in ["merge", "pr", "changeset"] {
            let (_dir, db, repo, work) = app(base, &on_branch, "");
            let before = rows(&db, "t");
            let opts = LogicalMergeOptions::default();
            let changeset = repo.create_changeset("work", "main", None).unwrap();
            let merged = match way {
                "merge" => repo.merge("work", "main", None, &opts),
                "pr" => repo.merge_pr(&repo.create_pr("work", "main", "title", "me").unwrap().id, &opts, false),
                _ => repo.apply_changeset(&changeset.id, &opts),
            };
            assert!(merged.as_ref().is_ok_and(|m| m.applied), "{way}, {what}: {merged:?}");
            assert_eq!(rows(&db, "t"), rows(&work, "t"), "{way}, {what}");
            let reverted = repo.revert_revisions(&changeset.base_rev_id, &changeset.source_rev_id, "main", &opts);
            assert!(reverted.as_ref().is_ok_and(|m| m.applied), "revert, {what}: {reverted:?}");
            assert_eq!(rows(&db, "t"), before, "revert, {what}");
        }
    }
}

/// Another row of the target has the value, and keeps it: that's no circle, and nothing is changed.
#[test]
fn a_value_that_another_row_of_the_target_keeps_is_still_refused() {
    for on_branch in [
        "INSERT INTO t VALUES (6, 6, 'f')".to_string(),
        moved("position + 1"),
        moved("CASE position WHEN 1 THEN 2 WHEN 2 THEN 6 ELSE position END"),
        moved("CASE position WHEN 1 THEN 2 WHEN 2 THEN 1 WHEN 3 THEN 6 ELSE position END"),
    ] {
        let (_dir, db, repo, _) = app(LIST, &on_branch, "INSERT INTO t VALUES (7, 6, 'own')");
        let before = rows(&db, "t");
        let error = repo.merge("work", "main", None, &LogicalMergeOptions::default()).unwrap_err().to_string();
        assert!(error.contains("UNIQUE constraint failed: t.position"), "{on_branch}: {error}");
        assert_eq!(rows(&db, "t"), before, "{on_branch}");
    }
}

/// The target has a column that the branch doesn't know. A row that is taken out for a moment keeps its value there.
#[test]
fn a_column_that_only_the_target_has_keeps_its_values() {
    const OWN: &str = "ALTER TABLE t ADD COLUMN own TEXT DEFAULT 'none'; UPDATE t SET own = 'own' || id; ALTER TABLE t ADD COLUMN twice TEXT AS (own || own)";
    const TEXT_KEY: &str = "CREATE TABLE t (id TEXT PRIMARY KEY, position INTEGER UNIQUE); INSERT INTO t VALUES ('x', 1), ('y', 2), ('z', 3);";
    const WITHOUT_ROWID: &str = "CREATE TABLE t (id TEXT PRIMARY KEY, position INTEGER UNIQUE) WITHOUT ROWID; INSERT INTO t VALUES ('x', 1), ('y', 2), ('z', 3);";
    for (base, new) in [(LIST, "position + 1"), (LIST, "6 - position"), (LIST, "CASE position WHEN 2 THEN 4 WHEN 4 THEN 2 ELSE position END"), (TEXT_KEY, "4 - position"), (WITHOUT_ROWID, "4 - position")] {
        let (_dir, db, repo, work) = app(base, &moved(new), OWN);
        assert!(repo.merge("work", "main", None, &LogicalMergeOptions::default()).unwrap().applied, "{new}");
        exec(&work, OWN);
        assert_eq!(rows(&db, "t"), rows(&work, "t"), "{base}: {new}");
    }
}

/// A row that has got another key is one that goes and a new one, and the target's own value would be gone. A row that only moves up is still itself.
#[test]
fn a_new_key_never_loses_what_only_the_target_knows() {
    const USERS: &str = "CREATE TABLE t (id TEXT PRIMARY KEY, email TEXT UNIQUE, position INTEGER UNIQUE); INSERT INTO t VALUES ('f', 'f@x', 1), ('m', 'm@x', 2), ('q', 'q@x', 3);";
    const OWN: &str = "ALTER TABLE t ADD COLUMN level INTEGER DEFAULT 0; ALTER TABLE t ADD COLUMN note TEXT DEFAULT 'none'; UPDATE t SET note = 'own ' || id;";
    let without_rowid = USERS.replacen("UNIQUE);", "UNIQUE) WITHOUT ROWID;", 1);
    let other_capitals = USERS.replacen("PRIMARY KEY", "PRIMARY KEY COLLATE NOCASE", 1);
    for (what, base, on_branch, on_target, lost) in [
        ("a key that comes earlier", USERS, "UPDATE t SET id = 'a' WHERE id = 'm'", OWN.to_string(), true),
        ("a key that comes later", USERS, "UPDATE t SET id = 'z' WHERE id = 'm'", OWN.to_string(), true),
        ("WITHOUT ROWID", &without_rowid, "UPDATE t SET id = 'z' WHERE id = 'm'", OWN.to_string(), true),
        ("the key in capitals", &other_capitals, "UPDATE t SET id = 'M' WHERE id = 'm'", OWN.to_string(), true),
        ("another email as well", USERS, "UPDATE t SET id = 'a', email = 'new@x' WHERE id = 'm'", OWN.to_string(), true),
        ("only the default there", USERS, "UPDATE t SET id = 'a' WHERE id = 'm'", format!("{OWN} UPDATE t SET note = 'none' WHERE id = 'm'"), false),
        ("no column of its own", USERS, "UPDATE t SET id = 'a' WHERE id = 'm'", String::new(), false),
        ("one goes, and the others move up", USERS, "DELETE FROM t WHERE id = 'f'; UPDATE t SET position = 1 WHERE id = 'm'; UPDATE t SET position = 2 WHERE id = 'q'", OWN.to_string(), false),
        ("one goes, and a new one takes nothing of it", USERS, "DELETE FROM t WHERE id = 'm'; INSERT INTO t VALUES ('n', 'n@x', 9)", OWN.to_string(), false),
        ("a new one takes the place of one that has moved", USERS, "UPDATE t SET position = 9 WHERE id = 'm'; INSERT INTO t VALUES ('n', 'n@x', 2); DELETE FROM t WHERE id = 'q'", OWN.to_string(), false),
    ] {
        for way in ["merge", "changeset"] {
            let (_dir, db, repo, work) = app(base, on_branch, &on_target);
            let before = rows(&db, "t");
            let opts = LogicalMergeOptions::default();
            let merged = if way == "merge" { repo.merge("work", "main", None, &opts) } else { repo.apply_changeset(&repo.create_changeset("work", "main", None).unwrap().id, &opts) };
            if lost {
                let error = merged.unwrap_err().to_string();
                assert!(error.contains(r#"t:{"id":"m"} is deleted, and a new row takes over a unique value of it"#) && error.contains("in the column 'note'"), "{way}, {what}: {error}");
                assert_eq!(rows(&db, "t"), before, "{way}, {what}");
                continue;
            }
            assert!(merged.as_ref().is_ok_and(|m| m.applied), "{way}, {what}: {merged:?}");
            let text = |path: &Path, sql: &str| Connection::open(path).unwrap().query_row(sql, [], |r| r.get::<_, Option<String>>(0)).unwrap();
            const KNOWN: &str = "SELECT group_concat(id || email || position) FROM (SELECT * FROM t ORDER BY id)";
            assert_eq!(text(&db, KNOWN), text(&work, KNOWN), "{way}, {what}");
            if !on_target.is_empty() {
                assert_eq!(text(&db, "SELECT group_concat(id) FROM t WHERE note != 'own ' || id AND id NOT IN ('a', 'n')"), None, "{way}, {what}: a row that stays has lost its own value");
            }
        }
    }
}

/// 20,000 rows go, and 20,000 new ones take over values of rows that move away. Whether one of those that go is a changed key has to be clear
/// in one look at each.
#[test]
fn many_new_rows_and_many_that_go() {
    let numbers = |from: usize| format!("WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 20000) INSERT INTO t SELECT printf('%s%05d', {}, i), {from} + i FROM s;", if from == 0 { "'k'" } else { "'g'" });
    let base = format!("CREATE TABLE t (id TEXT PRIMARY KEY, position INTEGER UNIQUE); {} {}", numbers(0), numbers(100_000));
    let on_branch = format!("DELETE FROM t WHERE id >= 'g' AND id < 'h'; UPDATE t SET position = position + 200000; {}", numbers(0).replace("'k'", "'n'"));
    let (_dir, db, repo, _) = app(&base, &on_branch, "ALTER TABLE t ADD COLUMN note TEXT; UPDATE t SET note = 'own ' || id");
    let began = std::time::Instant::now();
    assert!(repo.merge("work", "main", None, &LogicalMergeOptions::default()).unwrap().applied);
    println!("20000 rows, trigger false: many new ones after {:?}", began.elapsed());
    assert!(began.elapsed() < std::time::Duration::from_secs(60), "{:?}", began.elapsed());
    let there = Connection::open(&db).unwrap().query_row("SELECT count(*), sum(note = 'own ' || id), sum(id >= 'n') FROM t", [], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?))).unwrap();
    assert_eq!(there, (40000, 20000, 20000));
}

/// A trigger guards a limit that stands in another table. That table is finished before the trigger is asked, also if its rows had to wait.
#[test]
fn a_trigger_sees_the_tables_before_it_as_they_will_be() {
    const LISTS: &str = "CREATE TABLE lists (id INTEGER PRIMARY KEY, position INTEGER UNIQUE, cap INTEGER); INSERT INTO lists VALUES (1, 3, 3), (2, 1, 3), (3, 4, 3), (4, 2, 3);
        CREATE TABLE tasks (id INTEGER PRIMARY KEY, list INTEGER); INSERT INTO tasks VALUES (1, 1);
        CREATE TRIGGER full BEFORE INSERT ON tasks WHEN (SELECT count(*) FROM tasks WHERE list = new.list) >= (SELECT cap FROM lists WHERE id = new.list) BEGIN SELECT raise(ABORT, 'the list is full'); END;";
    for moves in ["", "UPDATE lists SET position = -position; UPDATE lists SET position = 1 - position", "UPDATE lists SET position = -position; UPDATE lists SET position = 5 + position"] {
        for (cap, fits) in [(2, false), (3, true)] {
            let (_dir, db, repo, work) = app(LISTS, &format!("INSERT INTO tasks VALUES (2, 1); UPDATE lists SET cap = {cap} WHERE id = 1; {moves}"), "INSERT INTO tasks VALUES (3, 1)");
            let before = (rows(&db, "lists"), rows(&db, "tasks"));
            let merged = repo.merge("work", "main", None, &LogicalMergeOptions::default());
            if fits {
                assert!(merged.as_ref().is_ok_and(|m| m.applied), "{moves:?}: {merged:?}");
                assert_eq!((rows(&db, "lists"), rows(&db, "tasks").len()), (rows(&work, "lists"), 3), "{moves:?}");
            } else {
                let error = merged.unwrap_err().to_string();
                assert!(error.contains("merge rejected by a trigger on tasks: the list is full"), "{moves:?}: {error}");
                assert_eq!((rows(&db, "lists"), rows(&db, "tasks")), before, "{moves:?}");
            }
        }
    }
}

/// Rows that belong to one which is taken out for a moment stay as they are.
#[test]
fn children_notice_nothing() {
    for on_delete in ["CASCADE", "SET NULL", "SET DEFAULT", "RESTRICT", "NO ACTION DEFERRABLE INITIALLY DEFERRED"] {
        let base = format!("{LIST} CREATE TABLE child (id INTEGER PRIMARY KEY, t_id INTEGER DEFAULT 5 REFERENCES t (id) ON DELETE {on_delete}); INSERT INTO child VALUES (1, 1), (2, 2), (3, 4);");
        let (_dir, db, repo, work) = app(&base, &moved("6 - position"), "INSERT INTO child VALUES (4, 2)");
        let children = rows(&db, "child");
        assert!(repo.merge("work", "main", None, &LogicalMergeOptions::default()).unwrap().applied, "{on_delete}");
        assert_eq!((rows(&db, "t"), rows(&db, "child")), (rows(&work, "t"), children), "{on_delete}");
    }
}

/// The target writes a column in capitals since. It's the same one, and not one of its own.
#[test]
fn a_column_in_capitals_is_no_other_one() {
    let (_dir, db, repo, work) = app(LIST, &moved("6 - position"), "");
    let id = repo.create_changeset("work", "main", None).unwrap().id;
    exec(&db, "ALTER TABLE t RENAME COLUMN name TO NAME");
    let applied = repo.apply_changeset(&id, &LogicalMergeOptions::default());
    println!("a column in capitals: {applied:?}");
    if applied.is_ok_and(|m| m.applied) {
        assert_eq!(rows(&db, "t"), rows(&work, "t"));
    } else {
        assert_eq!(rows(&db, "t").len(), 5);
    }
}

/// For the table, `AB` is taken by `ab`. For the merge, it's a new key, and it comes first.
#[test]
fn a_key_in_capitals() {
    let (_dir, db, repo, work) = app("CREATE TABLE t (id TEXT PRIMARY KEY COLLATE NOCASE, name TEXT) WITHOUT ROWID; INSERT INTO t VALUES ('z', 'a'), ('ab', 'b')", "UPDATE t SET id = 'AB' WHERE id = 'ab'", "");
    assert!(repo.merge("work", "main", None, &LogicalMergeOptions::default()).unwrap().applied);
    assert_eq!(rows(&db, "t"), rows(&work, "t"));
}

/// With a column called `_rowid_`, nobody can say which rowid a row had. So it's never taken out, and the merge is refused as before.
#[test]
fn a_column_called_rowid() {
    let base = r#"CREATE TABLE t (id TEXT PRIMARY KEY, position INTEGER UNIQUE, "_rowid_" TEXT); INSERT INTO t VALUES ('x', 1, 'a'), ('y', 2, 'b')"#;
    let (_dir, db, repo, _) = app(base, &moved("3 - position"), "");
    let before = rows(&db, "t");
    let error = repo.merge("work", "main", None, &LogicalMergeOptions::default()).unwrap_err().to_string();
    assert!(error.contains("UNIQUE constraint failed: t.position"), "{error}");
    assert_eq!(rows(&db, "t"), before);
}

/// A trigger is asked about each row that is updated. In a circle it would see a table without some of its rows, so that is refused as before.
#[test]
fn a_table_with_a_trigger() {
    let base = format!("{LIST} CREATE TABLE log (what TEXT); CREATE TRIGGER told AFTER UPDATE ON t BEGIN INSERT INTO log VALUES (old.position || new.position); END;");
    for (new, applied) in [("position + 1", true), ("position - 1", true), ("6 - position", false)] {
        let (_dir, db, repo, work) = app(&base, &moved(new), "");
        let before = rows(&db, "t");
        let merged = repo.merge("work", "main", None, &LogicalMergeOptions::default());
        assert_eq!(merged.is_ok(), applied, "{new}: {merged:?}");
        assert_eq!(rows(&db, "t"), if applied { rows(&work, "t") } else { before }, "{new}");
    }
    // Its no counts as before, also for a row that had to wait.
    let (_dir, db, repo, _) = app(LIST, &moved("position + 1"), "CREATE TRIGGER guard BEFORE UPDATE ON t WHEN new.position = 2 BEGIN SELECT raise(ABORT, 'not there'); END");
    let before = rows(&db, "t");
    let error = repo.merge("work", "main", None, &LogicalMergeOptions::default()).unwrap_err().to_string();
    assert!(error.contains("merge rejected by a trigger on t: not there"), "{error}");
    assert_eq!(rows(&db, "t"), before);
}

/// Moving a long list on by one, up or down, and turning it round. With a trigger, no row can be taken out: it takes two rounds then, and
/// one for each row if they were always tried in the same direction.
#[test]
fn a_long_list() {
    let base = "CREATE TABLE t (id INTEGER PRIMARY KEY, position INTEGER UNIQUE);
        WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 10000) INSERT INTO t SELECT i, i FROM s";
    for new in ["position + 1", "position - 1", "10001 - position", "(position * 7919) % 10007"] {
        let (_dir, db, repo, work) = app(base, &moved(new), "");
        assert!(repo.merge("work", "main", None, &LogicalMergeOptions::default()).unwrap().applied, "{new}");
        assert_eq!(rows(&db, "t"), rows(&work, "t"), "{new}");
    }
    for new in ["position + 1", "position - 1"] {
        let (_dir, db, repo, work) = app(&format!("{base}; CREATE TRIGGER told AFTER UPDATE ON t BEGIN SELECT 1; END"), &moved(new), "");
        assert!(repo.merge("work", "main", None, &LogicalMergeOptions::default()).unwrap().applied, "{new}");
        assert_eq!(rows(&db, "t"), rows(&work, "t"), "{new}");
    }
}

/// In a list that somebody has sorted by hand, the rows find their order one by one if none can be taken out. Nobody else can write
/// meanwhile, so the merge gives up in time. A short one gets there.
#[test]
fn a_list_sorted_by_hand_never_keeps_others_from_writing_for_long() {
    for (count, trigger) in [(300, true), (20000, true), (20000, false)] {
        let trigger = if trigger { "CREATE TRIGGER told AFTER UPDATE ON t BEGIN SELECT 1; END;" } else { "" };
        let (mut rng, mut order) = (Rng(count as u64), (1..=count).collect::<Vec<usize>>());
        for i in (1..count).rev() {
            order.swap(i, rng.below(i + 1));
        }
        let list: Vec<String> = order.iter().enumerate().map(|(id, position)| format!("({id}, {position})")).collect();
        let base = format!(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, position INTEGER UNIQUE); CREATE TABLE other (n INTEGER); INSERT INTO other VALUES (0); INSERT INTO t VALUES {}; {trigger}",
            list.join(", ")
        );
        let (_dir, db, repo, work) = app(&base, &moved("position + 1"), "");
        let done = std::sync::atomic::AtomicBool::new(false);
        let (merged, longest) = std::thread::scope(|threads| {
            let writer = threads.spawn(|| {
                let app = Connection::open(&db).unwrap();
                app.busy_timeout(std::time::Duration::from_secs(60)).unwrap();
                let mut longest = std::time::Duration::ZERO;
                while !done.load(std::sync::atomic::Ordering::SeqCst) {
                    let began = std::time::Instant::now();
                    app.execute("UPDATE other SET n = n + 1", []).unwrap();
                    longest = longest.max(began.elapsed());
                    std::thread::sleep(std::time::Duration::from_millis(5));
                }
                longest
            });
            let merged = repo.merge("work", "main", None, &LogicalMergeOptions::default());
            done.store(true, std::sync::atomic::Ordering::SeqCst);
            (merged, writer.join().unwrap())
        });
        println!("{count} rows, trigger {}: applied {}, the longest write of somebody else {longest:?}", !trigger.is_empty(), merged.is_ok());
        assert!(longest < std::time::Duration::from_secs(5), "{count}: a write waited {longest:?}");
        if count == 300 || trigger.is_empty() {
            assert!(merged.as_ref().is_ok_and(|m| m.applied), "{count}: {merged:?}");
            assert_eq!(rows(&db, "t"), rows(&work, "t"), "{count}");
        } else {
            let error = merged.unwrap_err().to_string();
            assert!(error.contains("UNIQUE constraint failed: t.position. Too many rows of 't'"), "{count}: {error}");
        }
    }
}

struct Rng(u64);

impl Rng {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % n as u64) as usize
    }
}

/// Both sides change at random. If the rows of both fit into one table, the merge has to find the way there. If they don't, it changes nothing.
#[test]
fn a_merge_finds_the_way_if_there_is_one() {
    let seeds = std::env::var("MERGE_SEEDS").unwrap_or("0..150".into());
    let (from, to) = seeds.split_once("..").unwrap();
    let (mut merges, mut refused, mut new_keys) = (0, 0, 0);
    for seed in from.parse::<u64>().unwrap()..to.parse().unwrap() {
        let mut rng = Rng((seed + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15));
        let table = [
            "CREATE TABLE t (id INTEGER PRIMARY KEY, position INTEGER UNIQUE, name TEXT)",
            "CREATE TABLE t (id INTEGER PRIMARY KEY, position INTEGER, name TEXT); CREATE UNIQUE INDEX i ON t (position); CREATE UNIQUE INDEX j ON t (lower(name))",
            "CREATE TABLE t (id INTEGER PRIMARY KEY, position INTEGER, name TEXT); CREATE UNIQUE INDEX i ON t (position) WHERE name <> 'n1'",
            "CREATE TABLE t (id TEXT PRIMARY KEY, position INTEGER, name TEXT, UNIQUE (position, name))",
            "CREATE TABLE t (id INTEGER PRIMARY KEY, position INTEGER UNIQUE, name TEXT) WITHOUT ROWID",
        ][rng.below(5)];
        let count = [3, 6, 12, 40][rng.below(4)];
        type Table = BTreeMap<usize, (usize, String)>;
        let make = |rows: &Table| {
            let rows: Vec<String> = rows.iter().map(|(id, (position, name))| format!("INSERT INTO t VALUES ({id}, {position}, '{name}');")).collect();
            format!("BEGIN; {table}; {} COMMIT", rows.concat())
        };
        let fits = |rows: &Table| Connection::open_in_memory().unwrap().execute_batch(&make(rows)).is_ok();
        let base: Table = (1..=count).map(|i| (i, (i, format!("n{i}")))).collect();
        // Some rows get the values of others, some go, some come.
        let mut change = |ids: std::ops::Range<usize>, new_id: usize| loop {
            let mut rows = base.clone();
            for _ in 0..rng.below(4) {
                let mut moving: Vec<usize> = ids.clone().filter(|id| rows.contains_key(id) && rng.below(2) == 0).collect();
                let values: Vec<_> = moving.iter().map(|id| rows[id].clone()).collect();
                let by = rng.below(moving.len().max(1));
                moving.rotate_left(by);
                moving.iter().zip(values).for_each(|(id, value)| drop(rows.insert(*id, value)));
            }
            for _ in 0..rng.below(3) {
                rows.remove(&(ids.start + rng.below(ids.len())));
            }
            for id in new_id..new_id + rng.below(3) {
                rows.insert(id, (1 + rng.below(count + 4), format!("N{}", 1 + rng.below(count + 4))));
            }
            if fits(&rows) {
                return rows;
            }
        };
        let (half, end) = (1 + count / 2, 1 + count);
        let branch = if seed % 3 == 0 { change(1..end, 100) } else { change(1..half, 100) };
        let target = if seed % 3 == 0 { base.clone() } else { change(half..end, 200) };

        let dir = Dir::new();
        let db = dir.0.join("app.sqlite3");
        exec(&db, &make(&base));
        let (repo, _) = LocalBranchRepo::init(&db).unwrap();
        let work = PathBuf::from(repo.branch("main", "work", None, None, false).unwrap().path);
        for (path, rows) in [(&work, &branch), (&db, &target)] {
            let without_table = make(rows).replacen(&format!("{table};"), "DELETE FROM t;", 1);
            exec(path, &without_table);
        }
        // Sometimes the target has a column that the branch doesn't know.
        let own = seed % 4 == 1;
        if own {
            exec(&db, "ALTER TABLE t ADD COLUMN own TEXT; UPDATE t SET own = id");
        }
        // No row was changed on both sides, so each comes from the side that has changed it.
        let mut both = target.clone();
        for id in base.keys().chain(branch.keys()).filter(|id| base.get(id) != branch.get(id)) {
            match branch.get(id) {
                Some(row) => drop(both.insert(*id, row.clone())),
                None => drop(both.remove(id)),
            }
        }
        let before = rows(&db, "t");
        // A new row that takes over a unique value of one that goes could be the same one with a new key. Its own value would be lost.
        let gone = target.iter().filter(|(id, _)| !both.contains_key(id));
        let mut pairs = gone.flat_map(|(id, row)| both.iter().filter(|(new, _)| !target.contains_key(new)).map(move |(new, other)| [(*id, row.clone()), (*new, other.clone())]));
        let new_key = own && pairs.any(|pair| !fits(&BTreeMap::from(pair)));
        let what = format!("seed {seed}, {table}: branch {branch:?}, target {target:?}");
        let merged = repo.merge("work", "main", None, &LogicalMergeOptions::default());
        if new_key {
            new_keys += 1;
            assert!(merged.is_err_and(|e| e.to_string().contains("in the column 'own'")), "{what}");
            assert_eq!(rows(&db, "t"), before, "{what}");
        } else if fits(&both) {
            merges += 1;
            assert!(merged.as_ref().is_ok_and(|m| m.applied && m.conflicts.is_empty()), "{what}: {merged:?}");
            let expected = dir.0.join("expected.sqlite3");
            exec(&expected, &make(&both));
            let sorted = |path: &Path| {
                let c = Connection::open(path).unwrap();
                let mut all = c.prepare("SELECT CAST(id AS INTEGER), position, name FROM t ORDER BY 1").unwrap();
                all.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?))).unwrap().collect::<Result<Vec<(i64, i64, String)>, _>>().unwrap()
            };
            assert_eq!(sorted(&db), sorted(&expected), "{what}");
            if own {
                let kept = |path: &Path| Connection::open(path).unwrap().query_row("SELECT count(*) FROM t WHERE own = id", [], |r| r.get::<_, i64>(0)).unwrap() as usize;
                assert_eq!(kept(&db), both.keys().filter(|id| target.contains_key(id)).count(), "{what}: a value that only the target knows is gone");
            }
        } else {
            refused += 1;
            assert!(merged.is_err_and(|e| e.to_string().contains("UNIQUE constraint failed")), "{what}");
            assert_eq!(rows(&db, "t"), before, "{what}");
        }
    }
    assert!(merges > 0 && refused > 0 && new_keys > 0, "{merges} merged, {refused} refused, {new_keys} new keys");
    println!("{seeds}: {merges} merged, {refused} refused, {new_keys} new keys");
}
