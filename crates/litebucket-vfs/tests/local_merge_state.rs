//! A local `merge` works out which rows the branch changed, and then reads those rows. Both have to be
//! about the same state of the branch, and the rows have to be looked up the way the target stores them.

use std::path::{Path, PathBuf};

use litebucket_vfs::rusqlite::types::{FromSql, Value};
use litebucket_vfs::rusqlite::{Connection, Row};
use litebucket_vfs::{
    LocalBranchRepo, LogicalMergeOptions, MergeBarrierHooks, MergeConflictPolicy, apply_merge_plan_atomic, plan_three_way_merge,
};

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

/// `id INTEGER PRIMARY KEY` is the rowid, `id INT PRIMARY KEY` is not. When main was rebuilt from the first
/// to the second, the branch's rowid ranges say nothing about main's rows.
#[test]
fn a_target_with_a_rebuilt_key_still_gets_every_change() {
    for dry_run in [true, false] {
        let (_dir, db, repo, work) = repo("INTEGER PRIMARY KEY");
        exec(&work, "DELETE FROM t WHERE id = 10; UPDATE t SET v = 'branch' WHERE id = 1000");
        exec(
            &db,
            "CREATE TABLE t2 (id INT PRIMARY KEY, v TEXT, pad TEXT);
             INSERT INTO t2 SELECT * FROM t ORDER BY id DESC; DROP TABLE t; ALTER TABLE t2 RENAME TO t;",
        );
        let opts = LogicalMergeOptions { dry_run, ..Default::default() };
        let r = repo.merge("work", "main", None, &opts).unwrap();
        assert_eq!((r.rows_deleted, r.rows_updated, r.conflicts.len()), (1, 1, 0), "dry run: {dry_run}");
        if !dry_run {
            assert_eq!(one::<i64>(&db, "SELECT count(*) FROM t WHERE id = 10"), 0);
            assert_eq!(one::<String>(&db, "SELECT v FROM t WHERE id = 1000"), "branch");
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

struct Rng(u64);

impl Rng {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % n as u64) as usize
    }
}

/// Some changes, most of them next to `sqlite_sequence`.
fn change(path: &Path, rng: &mut Rng, side: &str) {
    for _ in 0..1 + rng.below(12) {
        let auto = ["auto_a".to_string(), "auto_b".to_string(), format!("one_of_many_tables_with_ids_of_its_own_{}", rng.below(60))][rng.below(3)].clone();
        let (n, id) = (rng.below(1_000), 1 + rng.below(330));
        exec(path, &match rng.below(16) {
            0..=3 => format!("INSERT INTO {auto} (a) VALUES ('{side}{n}')"),
            4 => format!("DELETE FROM {auto} WHERE id = (SELECT max(id) FROM {auto})"),
            5 => format!("INSERT OR IGNORE INTO {auto} (id, a) VALUES ({}, '{side}')", id * 7),
            6 => format!("UPDATE {auto} SET a = '{side}{n}' WHERE id = {id}"),
            7 => format!("DELETE FROM {auto} WHERE id = {id}"),
            8 => format!("UPDATE sqlite_sequence SET seq = {} WHERE name = '{auto}'", n * 3),
            9 => format!("DELETE FROM sqlite_sequence WHERE name = '{auto}'"),
            10 => format!("INSERT INTO no_key VALUES ('{side}{n}'); UPDATE no_key SET a = '{side}' WHERE rowid = {id}"),
            11 => format!("DELETE FROM no_key WHERE rowid = {id}"),
            12 => format!("INSERT OR REPLACE INTO without_rowid VALUES ('{}', '{side}')", id * 2),
            13 => format!("DELETE FROM without_rowid WHERE k = '{id}'; UPDATE by_text SET a = '{side}{n}' WHERE k = '{id}'"),
            14 => format!("CREATE TABLE IF NOT EXISTS new_{} (id INTEGER PRIMARY KEY AUTOINCREMENT, a TEXT); INSERT INTO new_{0} (a) VALUES ('{side}')", if n % 2 == 0 { side } else { "both" }),
            _ => format!("UPDATE auto_a SET a = '{}' WHERE id = {id}", side.repeat(n * 5)),
        });
    }
}

/// All rows, `sqlite_sequence` too.
fn rows(path: &Path) -> Vec<String> {
    let c = Connection::open(path).unwrap();
    let mut out: Vec<String> = vec![];
    let mut names = c.prepare("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name").unwrap();
    for t in names.query_map([], |r| r.get::<_, String>(0)).unwrap().map(Result::unwrap) {
        let id = if t == "without_rowid" { "k" } else { "rowid" };
        let mut all = c.prepare(&format!("SELECT {id}, * FROM {t} ORDER BY 1, 2")).unwrap();
        let columns = all.column_count();
        let row = |r: &Row| Ok(format!("{t} {:?}", (0..columns).map(|i| r.get(i)).collect::<Result<Vec<Value>, _>>()?));
        let id_of_sequence_does_not_count = |s: String| if t == "sqlite_sequence" { s.split_once(", ").unwrap().1.to_string() } else { s };
        out.extend(all.query_map([], row).unwrap().map(|r| id_of_sequence_does_not_count(r.unwrap())));
    }
    out.sort();
    out
}

/// Branch and target change at random. The merge has to do what one does that reads both completely.
#[test]
fn a_merge_misses_nothing_next_to_sqlite_sequence() {
    let seeds = std::env::var("MERGE_SEEDS").unwrap_or("0..20".into());
    let (from, to) = seeds.split_once("..").unwrap();
    let mut narrow = 0;
    for seed in from.parse::<u64>().unwrap()..to.parse().unwrap() {
        let mut rng = Rng((seed + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15));
        let dir = Dir::new();
        let db = dir.0.join("app.sqlite3");
        // On small pages, `sqlite_sequence` has several of them.
        let page = [512, 1024, 4096, 16_384, 65_536][rng.below(5)];
        let many: String = (0..60).map(|i| format!("CREATE TABLE one_of_many_tables_with_ids_of_its_own_{i} (id INTEGER PRIMARY KEY AUTOINCREMENT, a TEXT); INSERT INTO one_of_many_tables_with_ids_of_its_own_{i} (a) VALUES ('a'), ('b');")).collect();
        exec(&db, &format!(
            "PRAGMA page_size = {page}; PRAGMA auto_vacuum = {}; PRAGMA journal_mode = WAL; BEGIN; {many}
             CREATE TABLE auto_a (id INTEGER PRIMARY KEY AUTOINCREMENT, a TEXT); CREATE INDEX auto_a_a ON auto_a (a);
             CREATE TABLE auto_b (id INTEGER PRIMARY KEY AUTOINCREMENT, a TEXT);
             CREATE TABLE no_key (a TEXT);
             CREATE TABLE without_rowid (k TEXT PRIMARY KEY, a TEXT) WITHOUT ROWID;
             CREATE TABLE by_text (k TEXT PRIMARY KEY, a TEXT);
             WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 300) INSERT INTO auto_a (a) SELECT 'a' || i FROM s;
             INSERT INTO auto_b (a) SELECT a FROM auto_a; INSERT INTO no_key SELECT a FROM auto_a;
             INSERT INTO without_rowid SELECT id, a FROM auto_a; INSERT INTO by_text SELECT id, a FROM auto_a; COMMIT;",
            rng.below(2)
        ));
        let (repo, init) = LocalBranchRepo::init(&db).unwrap();
        let work = PathBuf::from(repo.branch("main", "work", None, None, false).unwrap().path);
        change(&work, &mut rng, "branch");
        change(&db, &mut rng, "target");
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
