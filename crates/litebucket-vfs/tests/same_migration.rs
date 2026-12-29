//! Branch and target run the same migration, as two branches of one app do. What a row had before is only known for some of its
//! columns then. In the others, two different values are a conflict, and never decided without a word.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use litebucket_vfs::rusqlite::types::Value;
use litebucket_vfs::rusqlite::{Connection, Row};
use litebucket_vfs::{
    ChangesetApplyMode, LocalBranchRepo, LocalMergeReport, LogicalMergeOptions, MergeConflictPolicy, MergeGranularity, apply_merge_plan_atomic, diff_connections, plan_three_way_merge,
};

struct Dir(PathBuf);

impl Dir {
    fn new() -> Self {
        let dir = std::env::temp_dir().join(format!("same-migration-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn open(path: &Path) -> Connection {
    Connection::open(path).unwrap()
}

fn exec(path: &Path, sql: &str) {
    open(path).execute_batch(sql).unwrap_or_else(|e| panic!("{e}: {sql}"));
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

const TABLES: [&str; 4] = [
    "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, b INTEGER DEFAULT 0, c TEXT)",
    "CREATE TABLE t (id INTEGER, a TEXT, b INTEGER DEFAULT 0, c TEXT)",
    "CREATE TABLE t (id TEXT PRIMARY KEY, a TEXT, b INTEGER DEFAULT 0, c TEXT)",
    "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, b INTEGER DEFAULT 0, c TEXT) WITHOUT ROWID",
];

/// What the migration does, and a column that is new after it.
const MIGRATIONS: [(&str, &str); 42] = [
    ("ALTER TABLE t ADD COLUMN x TEXT", "x"),
    ("ALTER TABLE t ADD COLUMN x TEXT DEFAULT 'none'", "x"),
    ("ALTER TABLE t ADD COLUMN x INTEGER DEFAULT 0", "x"),
    ("ALTER TABLE t ADD COLUMN x INTEGER DEFAULT '5'", "x"),
    ("ALTER TABLE t ADD COLUMN x BOOLEAN DEFAULT TRUE NOT NULL", "x"),
    ("ALTER TABLE t ADD COLUMN x BLOB DEFAULT x'00ff'", "x"),
    ("ALTER TABLE t ADD COLUMN w TEXT DEFAULT 'w'; ALTER TABLE t ADD COLUMN x INTEGER DEFAULT 1", "x"),
    ("ALTER TABLE t ADD COLUMN x TEXT GENERATED ALWAYS AS (a || c) VIRTUAL", "a"),
    ("ALTER TABLE t ADD COLUMN x TEXT GENERATED ALWAYS AS (a || c) VIRTUAL; ALTER TABLE t DROP COLUMN b", "a"),
    ("ALTER TABLE t DROP COLUMN a", "c"),
    ("ALTER TABLE t DROP COLUMN b", "c"),
    ("ALTER TABLE t DROP COLUMN c", "a"),
    ("ALTER TABLE t RENAME COLUMN a TO x", "x"),
    ("ALTER TABLE t RENAME COLUMN c TO x", "x"),
    ("ALTER TABLE t RENAME COLUMN a TO x; ALTER TABLE t RENAME COLUMN b TO y", "x"),
    ("ALTER TABLE t RENAME COLUMN a TO x; ALTER TABLE t RENAME COLUMN c TO a", "x"),
    ("ALTER TABLE t RENAME COLUMN a TO x; ALTER TABLE t RENAME COLUMN c TO a; ALTER TABLE t RENAME COLUMN x TO c", "c"),
    ("ALTER TABLE t RENAME COLUMN c TO d; ALTER TABLE t RENAME COLUMN a TO c", "c"),
    ("ALTER TABLE t RENAME COLUMN c TO d; ALTER TABLE t RENAME COLUMN b TO c", "c"),
    ("ALTER TABLE t RENAME COLUMN a TO x; ALTER TABLE t ADD COLUMN a TEXT", "a"),
    ("ALTER TABLE t RENAME COLUMN c TO x; ALTER TABLE t ADD COLUMN c TEXT", "x"),
    ("ALTER TABLE t DROP COLUMN c; ALTER TABLE t ADD COLUMN x TEXT", "x"),
    ("ALTER TABLE t DROP COLUMN c; ALTER TABLE t ADD COLUMN x TEXT DEFAULT 'a1'", "x"),
    ("ALTER TABLE t DROP COLUMN c; ALTER TABLE t ADD COLUMN c TEXT DEFAULT 'none'", "c"),
    ("ALTER TABLE t DROP COLUMN c; ALTER TABLE t ADD COLUMN c INTEGER", "c"),
    ("ALTER TABLE t DROP COLUMN a; ALTER TABLE t ADD COLUMN a TEXT DEFAULT 'a1'", "a"),
    ("ALTER TABLE t DROP COLUMN c; ALTER TABLE t RENAME COLUMN a TO c", "c"),
    ("ALTER TABLE t DROP COLUMN b; ALTER TABLE t RENAME COLUMN c TO b", "b"),
    ("ALTER TABLE t DROP COLUMN a; ALTER TABLE t RENAME COLUMN c TO x", "x"),
    ("ALTER TABLE t DROP COLUMN b; ALTER TABLE t ADD COLUMN x INTEGER DEFAULT 0", "x"),
    ("ALTER TABLE t DROP COLUMN b; ALTER TABLE t DROP COLUMN c; ALTER TABLE t ADD COLUMN d TEXT; ALTER TABLE t ADD COLUMN c TEXT", "c"),
    ("ALTER TABLE t ADD COLUMN x TEXT; UPDATE t SET x = c; ALTER TABLE t DROP COLUMN c; ALTER TABLE t RENAME COLUMN x TO c", "c"),
    ("ALTER TABLE t ADD COLUMN x TEXT DEFAULT ''; UPDATE t SET x = a || c", "x"),
    ("ALTER TABLE t ADD COLUMN x TEXT DEFAULT 'none'; UPDATE t SET x = 'c1'", "x"),
    ("ALTER TABLE t ADD COLUMN x INTEGER DEFAULT 0; UPDATE t SET x = b + 1", "x"),
    ("ALTER TABLE t ADD COLUMN x INTEGER DEFAULT 0; UPDATE t SET x = 1 WHERE id = '1'", "x"),
    ("ALTER TABLE t ADD COLUMN x TEXT; UPDATE t SET x = 'c1' WHERE id IN ('1', '3')", "x"),
    ("ALTER TABLE t ADD COLUMN x INTEGER DEFAULT 0; UPDATE t SET x = b = 0; ALTER TABLE t DROP COLUMN b; ALTER TABLE t RENAME COLUMN x TO b", "b"),
    ("CREATE TABLE n (id INTEGER PRIMARY KEY, a TEXT, b TEXT, c TEXT); INSERT INTO n SELECT * FROM t; DROP TABLE t; ALTER TABLE n RENAME TO t", "b"),
    ("CREATE TABLE n (id INTEGER PRIMARY KEY, x TEXT DEFAULT 'none', a TEXT, b INTEGER, c TEXT); INSERT INTO n SELECT id, 'none', a, b, c FROM t; DROP TABLE t; ALTER TABLE n RENAME TO t", "x"),
    ("CREATE TABLE n (c TEXT, id INTEGER PRIMARY KEY, b INTEGER, a TEXT); INSERT INTO n SELECT c, id, b, a FROM t; DROP TABLE t; ALTER TABLE n RENAME TO t", "c"),
    ("CREATE TABLE n (key TEXT PRIMARY KEY, a TEXT, b INTEGER, c TEXT); INSERT INTO n SELECT 'u' || id, a, b, c FROM t; DROP TABLE t; ALTER TABLE n RENAME TO t", "a"),
];

fn change(path: &Path, rng: &mut Rng, columns: &[&str], rows: usize) {
    for _ in 0..rng.below(4) {
        let id = 1 + rng.below(rows);
        // Few different values, so both sides often write the same one, one that was there before, or the default of a new column.
        let value = ["'a1'", "'a2'", "'c1'", "0", "1", "NULL", "'none'", "'5'", "''"][rng.below(9)];
        let column = columns[rng.below(columns.len())];
        let _ = open(path).execute_batch(&match rng.below(8) {
            0 => format!("DELETE FROM t WHERE id = '{id}'"),
            1 => format!("INSERT OR IGNORE INTO t (rowid, id) VALUES ({0}, {0})", 1 + rng.below(rows + 3)),
            2 => format!("INSERT OR IGNORE INTO t (id) VALUES ({})", 1 + rng.below(rows + 3)),
            _ => format!("UPDATE OR IGNORE t SET {column} = {value} WHERE id = '{id}'"),
        });
    }
}

/// Every row by its key, as a conflict names it.
fn rows(path: &Path, key: &str) -> BTreeMap<String, Vec<Value>> {
    let c = open(path);
    let mut all = c.prepare(&format!("SELECT CAST({key} AS TEXT), * FROM t")).unwrap();
    let columns = all.column_count();
    let row = |r: &Row| Ok((r.get(0)?, (1..columns).map(|i| r.get(i)).collect::<Result<_, _>>()?));
    all.query_map([], row).unwrap().map(Result::unwrap).collect()
}

#[test]
fn a_merge_after_the_same_migration_is_as_if_the_base_had_run_it() {
    let seeds = std::env::var("MERGE_SEEDS").unwrap_or("0..108".into());
    let (from, to) = seeds.split_once("..").unwrap();
    let mut seen: BTreeMap<(usize, bool, &str), Vec<u64>> = BTreeMap::new();
    for seed in from.parse::<u64>().unwrap()..to.parse().unwrap() {
        let mut rng = Rng((seed + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15));
        let which = seed as usize % MIGRATIONS.len();
        let (migration, new) = MIGRATIONS[which];
        let dir = Dir::new();
        let db = dir.0.join("app.sqlite3");
        let count = [1, 2, 5, 40, 2000][rng.below(5)];
        let fill: String = (1..=count).map(|i| format!("INSERT INTO t VALUES ({i}, 'a{}', {}, 'c{}');", i % 3, i % 2, i % 3)).collect();
        let table = if migration.starts_with("CREATE") { TABLES[0] } else { TABLES[rng.below(4)] };
        let key = if migration.contains("(key") { "key" } else if table.contains("id INTEGER,") { "rowid" } else { "id" };
        exec(&db, &format!("PRAGMA journal_mode = WAL; BEGIN; {table}; {fill} COMMIT"));
        let (repo, init) = LocalBranchRepo::init(&db).unwrap();
        let work = PathBuf::from(repo.branch("main", "work", None, None, false).unwrap().path);
        // Or only the target. What an UPDATE made of the target's rows says nothing about those of the branch.
        let both = rng.below(4) > 0 || migration.contains("UPDATE");
        for side in [&work, &db] {
            change(side, &mut rng, &["a", "b", "c"], count);
            if side == &work && !both {
                continue;
            }
            exec(side, migration);
            let columns: Vec<String> = open(side).prepare("SELECT name FROM pragma_table_info('t') WHERE name NOT IN ('id', 'key')").unwrap().query_map([], |r| r.get(0)).unwrap().map(Result::unwrap).collect();
            let old = ["a", "b", "c"];
            // A row that the target changed only in a new column, and the branch deleted, is deleted: that's not a conflict yet.
            let columns: Vec<&str> = columns.iter().map(String::as_str).chain([new, new]).filter(|c| both || old.contains(c)).collect();
            change(side, &mut rng, &columns, count);
        }
        let policy = [MergeConflictPolicy::Fail, MergeConflictPolicy::BranchWins, MergeConflictPolicy::TargetWins][rng.below(3)];
        let granularity = [MergeGranularity::Column, MergeGranularity::Row][rng.below(2)];
        let opts = LogicalMergeOptions { policy, granularity, ..Default::default() };

        let (base, right) = (dir.0.join("migrated-base.sqlite3"), dir.0.join("right.sqlite3"));
        std::fs::copy(repo.get_revision(&init.initial_rev_id).unwrap().snapshot_path, &base).unwrap();
        exec(&base, migration);
        let branch = dir.0.join("migrated-branch.sqlite3");
        std::fs::copy(&work, &branch).unwrap();
        if !both {
            exec(&branch, migration);
        }
        let before = rows(&db, key);
        // The merge on a base that has run the migration, too.
        let by_hand = |granularity| {
            std::fs::copy(&db, &right).unwrap();
            let plan = plan_three_way_merge(&open(&base), &open(&right), &open(&branch), &LogicalMergeOptions { granularity, ..opts.clone() }).unwrap();
            let conflict = plan.has_schema_conflict || plan.has_unresolved_conflict;
            let applied = conflict || apply_merge_plan_atomic(&open(&right), &plan, &[]).is_ok();
            (plan.conflicts.len(), conflict, applied, rows(&right, key))
        };
        let by_column = by_hand(MergeGranularity::Column);
        let (conflicts, conflict, applied, right) = by_hand(granularity);

        let merged = std::panic::catch_unwind(|| repo.merge("work", "main", None, &opts));
        let after = rows(&db, key);
        let named = |m: &LocalMergeReport| {
            let named: Vec<String> = m.conflicts.iter().flat_map(|c| c.pk.iter().flat_map(|pk| pk.values())).map(|v| v.to_string().replace('"', "")).collect();
            let by_column = |key| after.get(key) == by_column.3.get(key);
            before.keys().chain(right.keys()).all(|key| after.get(key) == right.get(key) || named.contains(key) || by_column(key))
        };
        let end = match &merged {
            Err(_) => "CRASH",
            Ok(Err(_)) if applied => "error, should be fine",
            Ok(Err(_)) => "error, rightly",
            Ok(Ok(m)) if !m.applied && after != before => "CHANGED ALTHOUGH REFUSED",
            Ok(Ok(m)) if !m.applied && conflict => "conflict, rightly",
            Ok(Ok(m)) if !m.applied && m.conflicts.iter().any(|c| c.kind == "schema_conflict") => "too careful (whole table)",
            Ok(Ok(m)) if !m.applied => "too careful",
            Ok(Ok(m)) if after == right && m.conflicts.len() == conflicts => "right",
            // With `--granularity row`, both sides have changed the row, but one of them only what the other one has, too.
            Ok(Ok(_)) if by_column.0 == 0 && after == by_column.3 => "right, column by column",
            Ok(Ok(_)) if conflict => "MISSED CONFLICT",
            Ok(Ok(_)) if after == right => "right rows, other conflicts reported",
            Ok(Ok(m)) if named(m) => "other rows, all named as conflicts",
            Ok(Ok(_)) => "WRONG ROWS",
        };
        if end.starts_with(char::is_uppercase) {
            println!("SEED {seed} {end}: {opts:?}\n  {table}, {migration}\n  merged {:?}\n  after {after:?}\n  right {right:?}", merged.map(|m| m.map(|m| m.conflicts)));
        }
        seen.entry((which, both, end)).or_default().push(seed);
    }
    for ((which, both, end), seeds) in &seen {
        let on = if *both { "both sides" } else { "the target" };
        println!("END {which:2} {:110} {end:38} {:5}  e.g. {:?}", format!("on {on}: {}", MIGRATIONS[*which].0), seeds.len(), &seeds[..seeds.len().min(3)]);
    }
    let bad: Vec<_> = seen.iter().filter(|((_, _, end), _)| end.chars().next().unwrap().is_uppercase() || end.contains("should be fine")).collect();
    assert!(bad.is_empty(), "{bad:?}");
}

/// A database with a branch, and what each side does.
fn sides(base: &str, on_branch: &str, on_target: &str) -> (Dir, PathBuf, LocalBranchRepo) {
    let dir = Dir::new();
    let db = dir.0.join("app.sqlite3");
    exec(&db, base);
    let (repo, _) = LocalBranchRepo::init(&db).unwrap();
    let work = PathBuf::from(repo.branch("main", "work", None, None, false).unwrap().path);
    exec(&work, on_branch);
    exec(&db, on_target);
    (dir, db, repo)
}

/// Every row as text, by what it contains and not by its number.
fn all_rows(db: &Path, table: &str) -> Vec<String> {
    let c = open(db);
    let mut all = c.prepare(&format!("SELECT * FROM {table}")).unwrap();
    let columns = all.column_count();
    let row = |r: &Row| (0..columns).map(|i| r.get::<_, Value>(i)).collect::<Result<Vec<_>, _>>().map(|r| format!("{r:?}"));
    let mut rows: Vec<String> = all.query_map([], row).unwrap().map(Result::unwrap).collect();
    rows.sort();
    rows
}

/// The whole table is refused, whatever the policy is. The answer names it and says why, and nothing has changed.
fn assert_refused(what: &str, base: &str, on_branch: &str, on_target: &str, table: &str, why: &str) {
    for policy in [MergeConflictPolicy::Fail, MergeConflictPolicy::BranchWins, MergeConflictPolicy::TargetWins] {
        let (_dir, db, repo) = sides(base, on_branch, on_target);
        let before = all_rows(&db, table);
        let refused = repo.merge("work", "main", None, &LogicalMergeOptions { policy, ..Default::default() }).unwrap();
        assert!(!refused.applied, "{what}: {refused:?}");
        let [c] = refused.conflicts.as_slice() else { panic!("{what}: {refused:?}") };
        assert_eq!((c.kind.as_str(), c.table.as_str()), ("schema_conflict", table), "{what}: {c:?}");
        let detail = c.detail.as_ref().unwrap();
        assert!(detail.contains(why) && detail.contains("Make a new branch after the migration"), "{what}: {c:?}");
        assert_eq!(all_rows(&db, table), before, "{what}: a refused merge has changed something");
    }
}

/// `users`, with a branch. Both sides run the migration, then each its own statement.
fn users(count: usize, migration: &str, on_branch: &str, on_target: &str) -> (Dir, PathBuf, LocalBranchRepo) {
    let base = format!(
        "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT, email TEXT);
         WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < {count}) INSERT INTO users SELECT i, 'n' || i, 'e' || i FROM s"
    );
    sides(&base, &format!("{migration}; {on_branch}"), &format!("{migration}; {on_target}"))
}

fn user(db: &Path, id: usize) -> String {
    let row = format!("SELECT * FROM users WHERE id = {id}");
    open(db).query_row(&row, [], |r| (1..r.as_ref().column_count()).map(|i| r.get::<_, Value>(i)).collect::<Result<Vec<_>, _>>()).map_or("gone".into(), |r| format!("{r:?}"))
}

/// The migration has made user 1 an admin, and the target has taken that back. It never comes back without a word.
#[test]
fn a_value_that_the_migration_wrote_never_comes_back() {
    const ADMIN: &str = "ALTER TABLE users ADD COLUMN admin INTEGER NOT NULL DEFAULT 0; UPDATE users SET admin = 1 WHERE id = 1";
    for count in [2, 10, 1000] {
        for way in ["merge", "pr", "changeset"] {
            let merge = |policy: MergeConflictPolicy| {
                let (dir, db, repo) = users(count, ADMIN, "UPDATE users SET name = 'new' WHERE id = 2", "UPDATE users SET admin = 0 WHERE id = 1");
                let opts = LogicalMergeOptions { policy, ..Default::default() };
                let merged = match way {
                    "merge" => repo.merge("work", "main", None, &opts),
                    "pr" => repo.merge_pr(&repo.create_pr_with_policy("work", "main", "t", "me", &opts).unwrap().id, &opts, false),
                    _ => repo.apply_changeset_bound(&repo.create_changeset_with_binding("work", "main", None, ChangesetApplyMode::Reconcile, &opts, None).unwrap().id, false),
                };
                (dir, db, merged.unwrap())
            };
            let named = |m: &LocalMergeReport| {
                assert_eq!(m.conflicts.len(), 1, "{way}: {m:?}");
                let c = &m.conflicts[0];
                assert_eq!((c.kind.as_str(), c.conflicting_columns.as_slice(), &c.pk.as_ref().unwrap()["id"]), ("after_migration", ["admin".into()].as_slice(), &serde_json::json!(1)), "{way}: {c:?}");
                let detail = c.detail.as_ref().unwrap();
                assert!(detail.contains("ran a migration on table 'users', so nobody knows what this row had in admin before"), "{c:?}");
                // What to do stands there as long as nobody has decided.
                assert_eq!(detail.contains("Make a new branch after the migration, or choose a side: `--resolve`"), !m.applied, "{c:?}");
            };
            let (_dir, db, refused) = merge(MergeConflictPolicy::Fail);
            assert!(!refused.applied, "{way}: {refused:?}");
            named(&refused);
            assert!(user(&db, 1).ends_with("Integer(0)]") && user(&db, 2).contains("n2"), "{way}: a refused merge has changed something");
            // Somebody decides for all such rows, and the answer still names them.
            for (policy, admin) in [(MergeConflictPolicy::TargetWins, "Integer(0)]"), (MergeConflictPolicy::BranchWins, "Integer(1)]")] {
                let (_dir, db, merged) = merge(policy);
                assert!(merged.applied, "{way}: {merged:?}");
                named(&merged);
                assert!(user(&db, 1).ends_with(admin) && user(&db, 2).contains("new"), "{way}: {policy:?}");
            }
        }
    }
}

/// Which columns are certainly the same ones after a migration. A change of one side is merged there, and a conflict in any other.
/// If more has changed than one name or columns at the end, the whole table is refused.
#[test]
fn only_columns_that_are_certainly_the_same_are_merged_as_always() {
    const MERGED: &str = "";
    const ROW: &str = "after_migration";
    const TABLE: &str = "schema_conflict";
    let anew = |columns: &str| format!("CREATE TABLE n ({columns}); INSERT INTO n SELECT * FROM users; DROP TABLE users; ALTER TABLE n RENAME TO users");
    let alter = |all: &[&str]| all.iter().map(|a| format!("ALTER TABLE users {a}")).collect::<Vec<_>>().join("; ");
    for (migration, column, end) in [
        (alter(&["ADD COLUMN x TEXT"]), "name", MERGED),
        (alter(&["ADD COLUMN x TEXT"]), "email", MERGED),
        (alter(&["ADD COLUMN x TEXT"]), "x", ROW),
        (alter(&["RENAME COLUMN name TO x"]), "x", ROW),
        (alter(&["RENAME COLUMN name TO x"]), "email", ROW),
        (alter(&["RENAME COLUMN email TO x"]), "name", MERGED),
        (alter(&["RENAME COLUMN email TO x"]), "x", ROW),
        (alter(&["RENAME COLUMN name TO x", "RENAME COLUMN email TO y"]), "y", TABLE),
        (alter(&["DROP COLUMN email"]), "name", TABLE),
        (alter(&["DROP COLUMN name"]), "email", TABLE),
        (alter(&["DROP COLUMN name", "RENAME COLUMN email TO name"]), "name", TABLE),
        // Another column has come into its place, and only its definition says so.
        (alter(&["DROP COLUMN email", "ADD COLUMN email TEXT DEFAULT 'none'"]), "email", TABLE),
        (alter(&["DROP COLUMN email", "ADD COLUMN email BLOB"]), "name", TABLE),
        (alter(&["DROP COLUMN email", "ADD COLUMN email BLOB", "ADD COLUMN x TEXT"]), "name", TABLE),
        (alter(&["DROP COLUMN email", "DROP COLUMN name", "ADD COLUMN name BLOB", "ADD COLUMN x TEXT"]), "name", TABLE),
        // Made anew, with the same columns.
        (anew("id INTEGER PRIMARY KEY, name VARCHAR NOT NULL, email TEXT"), "name", MERGED),
        (anew("id INTEGER PRIMARY KEY, name VARCHAR NOT NULL, email TEXT"), "email", MERGED),
        (anew("id INTEGER PRIMARY KEY, name TEXT, email VARCHAR"), "name", TABLE),
        (anew("id VARCHAR PRIMARY KEY, name TEXT, email TEXT"), "name", TABLE),
        // The migration has written an old column.
        (alter(&["ADD COLUMN x TEXT; UPDATE users SET name = upper(name)"]), "name", ROW),
        (alter(&["ADD COLUMN x TEXT; UPDATE users SET name = upper(name)"]), "email", MERGED),
    ] {
        for on_branch in [true, false] {
            let what = format!("{migration}: {column}, changed on the {}", if on_branch { "branch" } else { "target" });
            let change = format!("UPDATE users SET {column} = 'new' WHERE id = 7");
            let (_dir, db, repo) = users(20, &migration, if on_branch { &change } else { "" }, if on_branch { "" } else { &change });
            let before = all_rows(&db, "users");
            let merged = repo.merge("work", "main", None, &LogicalMergeOptions::default()).unwrap();
            let kinds: Vec<_> = merged.conflicts.iter().map(|c| c.kind.as_str()).collect();
            assert_eq!((merged.applied, kinds.join(" ").as_str()), (end == MERGED, end), "{what}: {merged:?}");
            assert_eq!(all_rows(&db, "users") == before, end != MERGED || !on_branch, "{what}");
        }
        // Nothing to decide if the rows are the same.
        let (_dir, _, repo) = users(20, &migration, "", "");
        assert!(repo.merge("work", "main", None, &LogicalMergeOptions::default()).unwrap().applied, "{migration}");
    }
}

/// A tool that makes a table anew for each migration, like Prisma, writes this if a field gets another name: the new column stands in the place
/// of the old one, and the values are gone. The table looks exactly as after `RENAME COLUMN`.
///
/// So what a row had before is never known in a column with a new name, nor behind it. That refuses merges in which nothing is unclear. Don't make
/// it finer: whoever takes such a column for the old one has to believe the old value, and then a value that somebody has put back since looks as
/// if nobody had changed it. The merge deletes it without a word. Rows that nobody has touched don't tell the two apart, because many of them
/// have NULL or the default there.
#[test]
fn a_column_replaced_in_its_place_is_never_taken_for_a_renamed_one() {
    let fill = |count: usize, name: &str, email: &str| format!("WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < {count}) INSERT INTO t SELECT i, {name}, {email} FROM s;");
    let anew = |columns: &str, into: &str, from: &str| format!("CREATE TABLE n ({columns}); INSERT INTO n ({into}) SELECT {from} FROM t; DROP TABLE t; ALTER TABLE n RENAME TO t;");
    const T: &str = "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT, email TEXT);";
    const FULL: &str = "id INTEGER PRIMARY KEY, full_name TEXT, email TEXT";
    let people = |count| T.to_string() + &fill(count, "'n' || i", "'e' || i");
    let few_names = T.to_string() + &fill(1000, "CASE WHEN i % 200 = 0 THEN 'n' || i END", "'e' || i");
    let few_emails = T.to_string() + &fill(20, "'n' || i", "CASE WHEN i < 4 THEN 'e' || i END");
    let few_off = "CREATE TABLE t (id INTEGER PRIMARY KEY, active INTEGER NOT NULL DEFAULT 1, email TEXT);".to_string() + &fill(1000, "i % 200 <> 0", "'e' || i");
    let addresses = "CREATE TABLE t (id INTEGER PRIMARY KEY, note TEXT, address TEXT);".to_string() + &fill(20, "'n' || i", "'a' || i");
    let two = "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT, email TEXT, z TEXT); INSERT INTO t VALUES (1, 'n1', 'e1', 'z'), (2, NULL, NULL, 'z'), (3, 's', 's', 'z');";

    let (empty, copied) = (anew(FULL, "id, email", "id, email"), anew(FULL, "id, full_name, email", "id, name, email"));
    let flag = anew("id INTEGER PRIMARY KEY, enabled INTEGER NOT NULL DEFAULT 1, email TEXT", "id, email", "id, email");
    let again = "ALTER TABLE t DROP COLUMN name; ALTER TABLE t DROP COLUMN email; ALTER TABLE t ADD COLUMN full_name TEXT; ALTER TABLE t ADD COLUMN email TEXT;";
    let old_address = "ALTER TABLE t DROP COLUMN note; ALTER TABLE t RENAME COLUMN address TO old_address; ALTER TABLE t ADD COLUMN address TEXT;";
    let places = anew("id INTEGER PRIMARY KEY, Email TEXT, Name TEXT, z TEXT", "id, Email, Name, z", "id, email, name, z");
    let names_and_places = anew("id INTEGER PRIMARY KEY, mail TEXT, title TEXT, z TEXT", "id, mail, title, z", "id, email, name, z");

    const EMAIL: &str = "UPDATE t SET email = 'new' WHERE id = 3";
    const BACK: &str = "UPDATE t SET full_name = 'n' || id";
    const FEW_BACK: &str = "UPDATE t SET full_name = 'n' || id WHERE id % 200 = 0";
    const OFF: &str = "UPDATE t SET enabled = 0 WHERE id % 200 = 0";
    const EMAILS_BACK: &str = "UPDATE t SET email = 'e' || id WHERE id < 4";
    // The migration of the branch and of the target, what each of them writes after it, and what the merge has to name.
    const ROW: &str = "after_migration";
    const TABLE: &str = "schema_conflict";
    for (what, base, (branch_ran, target_ran), (on_branch, on_target), (kind, named)) in [
        ("the target has put the names back", people(20), (empty.as_str(), empty.as_str()), (EMAIL, BACK), (ROW, 20)),
        ("the branch has put the names back", people(20), (&empty, &empty), (BACK, ""), (ROW, 20)),
        ("only the target's migration kept the names", people(20), (&empty, &copied), (EMAIL, ""), (ROW, 20)),
        ("only the branch's migration kept the names", people(20), (&copied, &empty), (EMAIL, ""), (ROW, 20)),
        ("a table with one row", people(1), (&empty, &empty), ("UPDATE t SET email = 'new'", BACK), (ROW, 1)),
        ("5 of 1,000 had a name, the target has put them back", few_names.clone(), (&empty, &empty), (EMAIL, FEW_BACK), (ROW, 6)),
        ("5 of 1,000 had a name, the branch has put them back", few_names, (&empty, &empty), (FEW_BACK, ""), (ROW, 5)),
        ("5 of 1,000 were off, the target has switched them off again", few_off.clone(), (&flag, &flag), (EMAIL, OFF), (ROW, 6)),
        ("5 of 1,000 were off, the branch has switched them off again", few_off, (&flag, &flag), (OFF, ""), (ROW, 5)),
        ("all columns dropped and added, the branch has put the emails back", few_emails, (again, again), (EMAILS_BACK, ""), (ROW, 3)),
        ("a new column with an old name", addresses, (old_address, old_address), ("UPDATE t SET address = 'moved' WHERE id = 3", "UPDATE t SET address = old_address"), (ROW, 20)),
        ("two columns in each other's place", two.into(), (&places, &places), ("UPDATE t SET z = 'b' WHERE id = 2", "UPDATE t SET Name = 'e1', Email = 'n1' WHERE id = 1"), (TABLE, 1)),
        ("two columns with new names in each other's place", two.into(), (&names_and_places, &names_and_places), ("UPDATE t SET z = 'b' WHERE id = 2", "UPDATE t SET title = 'e1', mail = 'n1' WHERE id = 1"), (TABLE, 1)),
    ] {
        for way in ["merge", "pr", "changeset"] {
            let (_dir, db, repo) = sides(&base, &format!("{branch_ran} {on_branch}"), &format!("{target_ran} {on_target}"));
            let (before, opts) = (all_rows(&db, "t"), LogicalMergeOptions::default());
            let refused = match way {
                "merge" => repo.merge("work", "main", None, &opts),
                "pr" => repo.merge_pr(&repo.create_pr("work", "main", what, "test").unwrap().id, &opts, false),
                _ => repo.apply_changeset(&repo.create_changeset("work", "main", None).unwrap().id, &opts),
            };
            let refused = refused.unwrap_or_else(|e| panic!("{way}, {what}: {e}"));
            assert!(!refused.applied, "{way}, {what}: merged without a word");
            assert_eq!((refused.conflicts.len(), refused.conflicts.iter().all(|c| c.kind == kind)), (named, true), "{way}, {what}: {:?}", refused.conflicts);
            assert_eq!(all_rows(&db, "t"), before, "{way}, {what}: a refused merge has changed something");
        }
    }
}

/// `DROP email` and `ADD x` look like a new name for `email`. The target writes into `x` what `email` had, and that's a change.
#[test]
fn a_new_last_column_never_counts_as_the_one_that_was_there() {
    for count in [1, 20] {
        for migration in ["ALTER TABLE users DROP COLUMN email; ALTER TABLE users ADD COLUMN x TEXT", "ALTER TABLE users DROP COLUMN email; ALTER TABLE users ADD COLUMN x BLOB"] {
            for (on_branch, on_target) in [("", "UPDATE users SET x = 'e1' WHERE id = 1"), ("UPDATE users SET x = 'e1' WHERE id = 1", ""), ("UPDATE users SET name = 'new' WHERE id = 1", "UPDATE users SET x = 'e1' WHERE id = 1")] {
                let what = format!("{count} rows, {migration}, {on_branch:?}, {on_target:?}");
                let (_dir, db, repo) = users(count, migration, on_branch, on_target);
                let before = all_rows(&db, "users");
                let refused = repo.merge("work", "main", None, &LogicalMergeOptions::default()).unwrap();
                assert!(!refused.applied && refused.conflicts.len() == 1, "{what}: {refused:?}");
                assert_eq!((refused.conflicts[0].kind.as_str(), refused.conflicts[0].conflicting_columns.as_slice()), ("after_migration", ["x".to_string()].as_slice()), "{what}: {refused:?}");
                assert_eq!(all_rows(&db, "users"), before, "{what}");
            }
        }
    }
}

/// Without a key, a row only has its number. A table that was made anew counts from 1 again, and so the number is another row's.
#[test]
fn a_table_without_a_key_is_refused_after_a_migration() {
    const MEMBERS: &str = "CREATE TABLE members (user TEXT, team TEXT, role TEXT);
        INSERT INTO members VALUES ('ann', 'red', NULL), ('bob', 'red', NULL), ('cem', 'red', NULL), ('dia', 'red', NULL), ('eli', 'red', NULL);";
    const ONE_OUT_ONE_IN: &str = "DELETE FROM members WHERE user = 'ann'; INSERT INTO members VALUES ('fay', 'red', NULL);";
    const BOSS: &str = "UPDATE members SET role = 'boss' WHERE user = 'cem';";
    const WHY: &str = "It has no primary key";
    let anew = |columns: &str, values: &str| format!("CREATE TABLE n ({columns}); INSERT INTO n SELECT {values} FROM members; DROP TABLE members; ALTER TABLE n RENAME TO members;");
    for migration in [
        anew("user TEXT, team TEXT, role TEXT, since TEXT", "user, team, role, NULL"),
        anew("user TEXT NOT NULL, team TEXT, role TEXT", "user, team, role"),
        "ALTER TABLE members ADD COLUMN since TEXT;".into(),
    ] {
        assert_refused("the target writes afterwards", MEMBERS, &format!("{ONE_OUT_ONE_IN} {migration}"), &format!("{migration} {BOSS}"), "members", WHY);
        assert_refused("the branch writes afterwards", MEMBERS, &format!("{migration} {BOSS}"), &format!("{ONE_OUT_ONE_IN} {migration}"), "members", WHY);
        assert_refused("the target writes before", MEMBERS, &format!("{ONE_OUT_ONE_IN} {migration}"), &format!("{BOSS} {migration}"), "members", WHY);
        let gap = format!("{MEMBERS} DELETE FROM members WHERE user = 'ann'");
        assert_refused("a row was deleted long ago", &gap, &format!("{migration} {BOSS}"), &migration, "members", WHY);
        assert_refused("only on the target", &gap, BOSS, &migration, "members", "incompatibly");
        // Nothing to decide if the rows are the same, or if the branch hasn't changed any.
        for (on_branch, on_target) in [(migration.clone(), migration.clone()), (String::new(), format!("{migration} {BOSS}"))] {
            let (_dir, db, repo) = sides(&gap, &on_branch, &on_target);
            let before = all_rows(&db, "members");
            assert!(repo.merge("work", "main", None, &LogicalMergeOptions::default()).unwrap().applied);
            assert_eq!(all_rows(&db, "members"), before);
        }
    }
}

/// `create_join_table`, and then a migration that copies the table, with the statements of Rails 8.1. Rails gives it no key.
#[test]
fn a_join_table_of_rails_is_refused_after_it_was_copied() {
    const COLUMNS: &str = r#"("member_id" integer NOT NULL, "team_id" integer NOT NULL)"#;
    let base = format!(
        r#"CREATE TABLE "members" ("id" integer PRIMARY KEY AUTOINCREMENT NOT NULL, "name" varchar); INSERT INTO "members" VALUES (1, 'ann'), (2, 'bob'), (3, 'cem'), (4, 'dia');
           CREATE TABLE "members_teams" {COLUMNS}; INSERT INTO "members_teams" VALUES (1, 10), (2, 10), (3, 10), (4, 10)"#
    );
    // `change_column :members_teams, :team_id, :bigint`, and `add_foreign_key :members_teams, :members`.
    for copy in [r#"("member_id" integer NOT NULL, "team_id" bigint NOT NULL)"#, r#"("member_id" integer NOT NULL, "team_id" integer NOT NULL, CONSTRAINT "fk_rails_1" FOREIGN KEY ("member_id") REFERENCES "members" ("id"))"#] {
        let copied = format!(
            r#"BEGIN; CREATE TEMPORARY TABLE "amembers_teams" {COLUMNS}; INSERT INTO "amembers_teams" ("member_id","team_id") SELECT "member_id","team_id" FROM "members_teams"; DROP TABLE "members_teams";
               CREATE TABLE "members_teams" {copy}; INSERT INTO "members_teams" ("member_id","team_id") SELECT "member_id","team_id" FROM "amembers_teams"; DROP TABLE "amembers_teams"; COMMIT;"#
        );
        const LEFT: &str = "DELETE FROM members_teams WHERE member_id = 1;";
        const MOVED: &str = "UPDATE members_teams SET team_id = 20 WHERE member_id = 3;";
        assert_refused("the branch had one leave", &base, &format!("{LEFT} {copied}"), &format!("{copied} {MOVED}"), "members_teams", "It has no primary key");
        assert_refused("the target had one leave", &base, &format!("{copied} {MOVED}"), &format!("{LEFT} {copied}"), "members_teams", "It has no primary key");
        assert_refused("only on the target", &base, MOVED, &format!("{LEFT} {copied}"), "members_teams", "incompatibly");
        // The other tables are merged if this one is the same on both sides.
        let (_dir, db, repo) = sides(&base, &format!("{LEFT} {copied} UPDATE members SET name = 'new' WHERE id = 2"), &format!("{LEFT} {copied}"));
        assert!(repo.merge("work", "main", None, &LogicalMergeOptions::default()).unwrap().applied);
        assert!(all_rows(&db, "members")[1].contains("new"));
        assert_eq!(all_rows(&db, "members_teams").len(), 3);
    }
}

/// `RENAME TO` on both sides: for the merge that's a new table, and one that's gone. A row that one side has deleted came back.
#[test]
fn a_renamed_table_is_refused_if_its_rows_differ() {
    const USERS: &str = "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT); INSERT INTO users VALUES (1, 'ann'), (2, 'bob'), (3, 'cem');";
    const RENAME: &str = "ALTER TABLE users RENAME TO people;";
    const DELETE: &str = "DELETE FROM people WHERE id = 2;";
    for (on_branch, on_target) in [(DELETE, ""), ("", DELETE), ("UPDATE people SET name = 'new' WHERE id = 3;", DELETE)] {
        assert_refused(on_branch, USERS, &format!("{RENAME} {on_branch}"), &format!("{RENAME} {on_target}"), "people", "the table 'users' is gone");
    }
    // Another table takes the name of one that's gone, and has a column more.
    let base = format!("{USERS} CREATE TABLE people (id INTEGER PRIMARY KEY, name TEXT, age INTEGER); INSERT INTO people VALUES (1, 'ann', 1), (2, 'bob', 2), (3, 'cem', 3), (4, 'dia', 4);");
    const TAKE: &str = "DROP TABLE users; ALTER TABLE people RENAME TO users;";
    assert_refused("it has another one's name", &base, &format!("{TAKE} DELETE FROM users WHERE id = 4"), TAKE, "users", "The table 'people' is gone");
    // The same rows on both sides, or a new table without one that's gone: merged.
    let (_dir, _, repo) = sides(USERS, RENAME, RENAME);
    assert!(repo.merge("work", "main", None, &LogicalMergeOptions::default()).unwrap().applied);
    const NEW: &str = "CREATE TABLE people (id INTEGER PRIMARY KEY, name TEXT);";
    let (_dir, db, repo) = sides(USERS, &format!("{NEW} INSERT INTO people VALUES (1, 'branch')"), &format!("{NEW} INSERT INTO people VALUES (2, 'target')"));
    assert!(repo.merge("work", "main", None, &LogicalMergeOptions::default()).unwrap().applied);
    assert_eq!(all_rows(&db, "people").len(), 2);
}

/// Both sides have filled the new column with the same values. With `--granularity row`, that isn't a change to every row.
#[test]
fn a_column_that_both_sides_have_filled_is_no_change() {
    let (_dir, db, repo) = users(5, "ALTER TABLE users ADD COLUMN x TEXT; UPDATE users SET x = name", "UPDATE users SET name = 'new' WHERE id = 2", "");
    let merged = repo.merge("work", "main", None, &LogicalMergeOptions { granularity: MergeGranularity::Row, ..Default::default() }).unwrap();
    assert!(merged.applied && merged.conflicts.is_empty(), "{merged:?}");
    assert!(user(&db, 2).contains("new"));
}

/// Only the target has run it. The branch still writes the old columns.
#[test]
fn a_column_that_was_replaced_on_the_target_never_gets_the_value_of_the_old_one() {
    // Row 7 has an email, row 8 has none: there, a new empty column looks as if nobody had changed it.
    const USERS: &str = "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT, email TEXT); INSERT INTO users VALUES (7, 'n7', 'e7'), (8, 'n8', NULL)";
    for (migration, merges) in [
        ("ALTER TABLE users ADD COLUMN x TEXT", true),
        ("ALTER TABLE users RENAME COLUMN email TO x; ALTER TABLE users ADD COLUMN email TEXT", false),
        ("ALTER TABLE users DROP COLUMN email; ALTER TABLE users ADD COLUMN email TEXT DEFAULT 'none'", false),
        ("ALTER TABLE users DROP COLUMN email; ALTER TABLE users ADD COLUMN email BLOB", false),
        ("ALTER TABLE users DROP COLUMN name", false),
    ] {
        for id in [7, 8] {
            let (_dir, db, repo) = sides(USERS, &format!("UPDATE users SET email = 'new' WHERE id = {id}"), migration);
            let before = user(&db, id);
            let merged = repo.merge("work", "main", None, &LogicalMergeOptions::default()).unwrap();
            assert_eq!(merged.applied, merges, "{migration}: {merged:?}");
            assert_eq!(user(&db, id) == before, !merges, "{migration}");
        }
    }
}

/// A key with another name or another column: the rows can't be put side by side.
#[test]
fn another_key_is_a_conflict_if_the_rows_differ() {
    const KEY: &str = "CREATE TABLE n (email TEXT PRIMARY KEY, id INTEGER, name TEXT); INSERT INTO n SELECT email, id, name FROM users; DROP TABLE users; ALTER TABLE n RENAME TO users";
    let (_dir, _, repo) = users(5, KEY, "", "");
    assert!(repo.merge("work", "main", None, &LogicalMergeOptions::default()).unwrap().applied);
    let (_dir, _, repo) = users(5, KEY, "UPDATE users SET name = 'new' WHERE id = 2", "");
    let refused = repo.merge("work", "main", None, &LogicalMergeOptions { policy: MergeConflictPolicy::BranchWins, ..Default::default() }).unwrap();
    assert!(!refused.applied && refused.conflicts[0].detail.as_ref().unwrap().contains("another primary key"), "{refused:?}");
}

/// The preview before a merge: `DROP COLUMN` and a new empty column aren't a change to every row.
#[test]
fn a_migration_is_not_a_change_to_every_row() {
    let changed = |migration: &str| {
        let dir = Dir::new();
        let (before, after) = (dir.0.join("before.sqlite3"), dir.0.join("after.sqlite3"));
        exec(&before, "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, b INTEGER, c TEXT); INSERT INTO t VALUES (1, 'a1', 1, 'c1'), (2, 'a2', 2, 'c2'), (3, 'a3', 3, 'c3')");
        std::fs::copy(&before, &after).unwrap();
        exec(&after, migration);
        let diff = diff_connections(Some(&open(&before)), Some(&open(&after)), true, true, 100, None).unwrap();
        assert!(diff.changed_tables[0].schema_changed);
        let rows = diff.row_diffs.into_iter().flat_map(|t| t.changes);
        rows.map(|r| format!("{} {}", r.pk["id"], r.changed_columns.join(" "))).collect::<Vec<_>>()
    };
    for migration in ["ADD COLUMN x TEXT", "DROP COLUMN b", "DROP COLUMN a"] {
        let migration = format!("ALTER TABLE t {migration};");
        assert!(changed(&migration).is_empty(), "{migration}");
        assert_eq!(changed(&format!("{migration} UPDATE t SET c = 'new' WHERE id = 2")), ["2 c"], "{migration}");
    }
    assert_eq!(changed("ALTER TABLE t ADD COLUMN x TEXT; UPDATE t SET x = 9, c = 'new' WHERE id = 3"), ["3 c x"]);
    // Nobody knows whether that's the default, or what the old column had. It's shown.
    assert_eq!(changed("ALTER TABLE t ADD COLUMN x INTEGER DEFAULT 7; UPDATE t SET x = NULL WHERE id = 2"), ["1 x", "2 x", "3 x"]);
    assert_eq!(changed("ALTER TABLE t RENAME COLUMN b TO x; UPDATE t SET x = NULL WHERE id = 2"), ["1 x", "2 x", "3 x"]);
}

/// The name of a type can be any text, and it stays one.
#[test]
fn a_type_is_only_a_name() {
    let dir = Dir::new();
    let made = dir.0.join("made.sqlite3");
    let migration = format!("ALTER TABLE users ADD COLUMN x \"TEXT; ATTACH DATABASE '{}' AS y; CREATE TABLE y.z (a)\" DEFAULT 'x'; ATTACH", made.display());
    let migration = migration.trim_end_matches("; ATTACH");
    let (_dir, _, repo) = users(5, migration, "UPDATE users SET name = 'new' WHERE id = 2", "UPDATE users SET x = 'new' WHERE id = 3");
    repo.diff("main", "work", true, true, 100).unwrap();
    repo.merge("work", "main", None, &LogicalMergeOptions { policy: MergeConflictPolicy::TargetWins, ..Default::default() }).unwrap();
    assert!(!made.exists());
}
