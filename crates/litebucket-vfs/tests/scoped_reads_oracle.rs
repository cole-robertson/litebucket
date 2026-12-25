//! Randomised oracle: reading only the changed rows must give exactly what reading everything gives.
//!
//! `perf_oracle_and_fiemap` has the same aim with tables of about 30 leaves. Here every table has
//! hundreds of leaves (small pages), so scattered edits leave far more than 64 separate ranges.
//! Each seed runs `diff`, `changeset create`, `merge`, `revert` and `recover` through the public
//! repository API and compares each one with a second answer that is computed without any hint.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::OnceLock;

use litebucket_vfs::rusqlite::types::Value;
use litebucket_vfs::rusqlite::{Connection, params};

use litebucket_vfs::local_branch::compute_local_dirty_scope;
use litebucket_vfs::{
    LocalBranchRepo, LogicalMergeOptions, MergeConflict, MergeConflictPolicy, MergeGranularity,
    RecoverSelectiveRequest, TableRowScope, VfsError, apply_merge_plan_atomic,
    build_logical_changeset, diff_connections, invert_logical_changeset,
    plan_changeset_against_target, plan_three_way_merge,
};

const ROWS: i64 = 1200;
/// Every table, with the columns that identify a row.
const TABLES: [(&str, &str); 10] = [
    ("int_pk", "id"),
    ("auto_pk", "id"),
    ("txt_pk", "code"),
    ("comp_pk", "tenant, seq"),
    ("no_pk", "_rowid_"),
    ("wr", "k"),
    ("parent", "id"),
    ("child", "id"),
    ("big", "id"),
    ("log", "id"),
];

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, n: i64) -> i64 {
        (self.next() % n as u64) as i64
    }
}

struct Dir(PathBuf);
impl Dir {
    fn new() -> Self {
        let d = std::env::temp_dir().join(format!("lb-scoped-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&d).unwrap();
        Self(d)
    }
}
impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// The start database, built once per process. Rows sit on even ids so that edits can insert
/// between them.
fn seed_bytes(auto_vacuum: bool) -> &'static [u8] {
    static PLAIN: OnceLock<Vec<u8>> = OnceLock::new();
    static AUTO_VACUUM: OnceLock<Vec<u8>> = OnceLock::new();
    let cell = if auto_vacuum { &AUTO_VACUUM } else { &PLAIN };
    cell.get_or_init(|| {
        let dir = Dir::new();
        let path = dir.0.join("seed.sqlite3");
        let c = Connection::open(&path).unwrap();
        c.execute_batch(&format!(
            "PRAGMA page_size = 512; PRAGMA auto_vacuum = {};
             PRAGMA journal_mode = OFF; PRAGMA synchronous = OFF;
             CREATE TABLE int_pk (id INTEGER PRIMARY KEY, a TEXT, n INT, pad TEXT);
             CREATE TABLE auto_pk (id INTEGER PRIMARY KEY AUTOINCREMENT, a TEXT, pad TEXT);
             CREATE TABLE txt_pk (code TEXT PRIMARY KEY, a TEXT, n INT, pad TEXT);
             CREATE TABLE comp_pk (tenant TEXT, seq INT, a TEXT, n INT, pad TEXT, PRIMARY KEY (tenant, seq));
             CREATE TABLE no_pk (a TEXT, n INT, pad TEXT);
             CREATE TABLE wr (k TEXT PRIMARY KEY, a TEXT, n INT, pad TEXT) WITHOUT ROWID;
             CREATE TABLE parent (id INTEGER PRIMARY KEY, a TEXT, pad TEXT);
             CREATE TABLE child (id INTEGER PRIMARY KEY, parent_id INT NOT NULL REFERENCES parent(id), a TEXT, pad TEXT);
             CREATE TABLE big (id INTEGER PRIMARY KEY, a TEXT, body TEXT);
             CREATE TABLE log (id INTEGER PRIMARY KEY, what TEXT);
             CREATE INDEX int_n ON int_pk(n);
             CREATE INDEX txt_n ON txt_pk(n);
             CREATE INDEX child_parent ON child(parent_id);
             BEGIN;",
            if auto_vacuum { "FULL" } else { "NONE" }
        ))
        .unwrap();
        let pad = "p".repeat(150);
        for i in 1..=ROWS {
            let id = i * 2;
            c.execute("INSERT INTO int_pk VALUES (?1, 'a', ?1, ?2)", params![id, pad]).unwrap();
            c.execute("INSERT INTO auto_pk VALUES (?1, 'a', ?2)", params![id, pad]).unwrap();
            c.execute("INSERT INTO txt_pk (_rowid_, code, a, n, pad) VALUES (?1, ?2, 'a', ?1, ?3)", params![id, key(i * 1009 % ROWS), pad]).unwrap();
            c.execute("INSERT INTO comp_pk (_rowid_, tenant, seq, a, n, pad) VALUES (?1, ?2, ?3, 'a', ?1, ?4)", params![id, tenant(i), i, pad]).unwrap();
            c.execute("INSERT INTO no_pk (_rowid_, a, n, pad) VALUES (?1, 'a', ?1, ?2)", params![id, pad]).unwrap();
            c.execute("INSERT INTO wr VALUES (?1, 'a', ?2, ?3)", params![key(i), i, pad]).unwrap();
            c.execute("INSERT INTO parent VALUES (?1, 'a', ?2)", params![id, pad]).unwrap();
            c.execute("INSERT INTO child VALUES (?1, ?1, 'a', ?2)", params![id, pad]).unwrap();
            if i % 10 == 0 {
                c.execute("INSERT INTO big VALUES (?1, 'a', ?2)", params![i / 10, "b".repeat(3000)]).unwrap();
            }
        }
        c.execute_batch("COMMIT; PRAGMA journal_mode = WAL;").unwrap();
        drop(c);
        std::fs::read(&path).unwrap()
    })
}
fn key(i: i64) -> String {
    format!("k{i:06}")
}
fn tenant(i: i64) -> String {
    format!("t{}", i % 7)
}

/// `n` random edits on every table. `lane` keeps two writers on different existing rows (0 or 1);
/// `None` lets them collide. New TEXT and composite keys always come from one small pool, so two
/// writers do insert the same key at different rowids.
fn edit(path: &Path, rng: &mut Rng, n: i64, lane: Option<i64>, tag: &str) {
    let c = Connection::open(path).unwrap();
    c.execute_batch("PRAGMA synchronous = OFF; BEGIN; PRAGMA defer_foreign_keys = ON;").unwrap();
    let run = |sql: &str, p: &[&dyn litebucket_vfs::rusqlite::ToSql]| c.execute(sql, p).unwrap();
    for step in 0..n {
        let mut row = |max: i64| match lane {
            Some(l) => 1 + (rng.below(max / 2 - 1)) * 2 + l,
            None => 1 + rng.below(max),
        };
        let (i, j) = (row(ROWS), row(ROWS));
        let b = row(ROWS / 10);
        let new = 1 + rng.below(400);
        let a = format!("{tag}{step}");
        match rng.below(10) {
            0..=4 => {
                run("UPDATE int_pk SET a = ?1 WHERE id = ?2", &[&a, &(i * 2)]);
                run("UPDATE auto_pk SET a = ?1 WHERE id = ?2", &[&a, &(i * 2)]);
                run("UPDATE txt_pk SET a = ?1 WHERE code = ?2", &[&a, &key(i)]);
                run("UPDATE comp_pk SET a = ?1 WHERE tenant = ?2 AND seq = ?3", &[&a, &tenant(i), &i]);
                run("UPDATE no_pk SET a = ?1 WHERE _rowid_ = ?2", &[&a, &(i * 2)]);
                run("UPDATE wr SET a = ?1 WHERE k = ?2", &[&a, &key(i)]);
                run("UPDATE child SET a = ?1 WHERE id = ?2", &[&a, &(i * 2)]);
                run("UPDATE big SET a = ?1 WHERE id = ?2", &[&a, &b]);
            }
            5 => {
                // Another column of the same row: merges column by column. Also touches indexes.
                run("UPDATE int_pk SET n = -n WHERE id = ?1", &[&(i * 2)]);
                run("UPDATE txt_pk SET n = -n WHERE code = ?1", &[&key(i)]);
                run("UPDATE comp_pk SET n = -n WHERE tenant = ?1 AND seq = ?2", &[&tenant(i), &i]);
                run("UPDATE wr SET n = -n WHERE k = ?1", &[&key(i)]);
            }
            6 => {
                // Inserts, between rows and at the end.
                run("INSERT OR IGNORE INTO int_pk (id, a, n, pad) VALUES (?1, ?2, 0, 'new')", &[&(i * 2 + 1), &a]);
                run("INSERT INTO auto_pk (a) VALUES (?1)", &[&a]);
                run("INSERT OR IGNORE INTO txt_pk (code, a, n, pad) VALUES (?1, ?2, 0, 'new')", &[&format!("n{new}"), &a]);
                run("INSERT OR IGNORE INTO comp_pk VALUES ('new', ?1, ?2, 0, 'new')", &[&new, &a]);
                run("INSERT OR IGNORE INTO no_pk (_rowid_, a) VALUES (?1, ?2)", &[&(i * 2 + 1), &a]);
                run("INSERT OR IGNORE INTO wr (k, a, n, pad) VALUES (?1, ?2, 0, 'new')", &[&format!("n{new}"), &a]);
                run("INSERT OR IGNORE INTO parent VALUES (?1, ?2, 'new')", &[&(i * 2 + 1), &a]);
                run("INSERT OR IGNORE INTO child VALUES (?1, ?1, ?2, 'new')", &[&(i * 2 + 1), &a]);
            }
            7 => {
                // Deletes: one row, and now and then a whole run of leaves.
                let hi = i * 2 + if step % 7 == 0 { 60 } else { 0 };
                run("DELETE FROM int_pk WHERE id BETWEEN ?1 AND ?2", &[&(i * 2), &hi]);
                run("DELETE FROM auto_pk WHERE id = ?1", &[&(i * 2)]);
                run("DELETE FROM txt_pk WHERE _rowid_ BETWEEN ?1 AND ?2", &[&(i * 2), &hi]);
                run("DELETE FROM comp_pk WHERE tenant = ?1 AND seq = ?2", &[&tenant(i), &i]);
                run("DELETE FROM no_pk WHERE _rowid_ = ?1", &[&(i * 2)]);
                run("DELETE FROM wr WHERE k = ?1", &[&key(i)]);
                run("DELETE FROM child WHERE parent_id = ?1", &[&(i * 2)]);
                run("DELETE FROM parent WHERE id = ?1", &[&(i * 2)]);
            }
            8 => {
                // Moved keys: the same key at a new rowid, and a row that takes another key.
                run("UPDATE OR IGNORE txt_pk SET _rowid_ = ?1 WHERE code = ?2", &[&(100_000 + i * 2), &key(i)]);
                run("UPDATE OR IGNORE comp_pk SET _rowid_ = ?1 WHERE tenant = ?2 AND seq = ?3", &[&(j * 2 + 1), &tenant(i), &i]);
                run("UPDATE OR IGNORE txt_pk SET code = ?1 WHERE code = ?2", &[&format!("n{new}"), &key(j)]);
                run("UPDATE OR IGNORE comp_pk SET tenant = 'new', seq = ?1 WHERE tenant = ?2 AND seq = ?3", &[&new, &tenant(j), &j]);
                run("UPDATE OR IGNORE int_pk SET id = ?1 WHERE id = ?2", &[&(j * 2 + 1), &(i * 2)]);
            }
            _ => {
                // Overflow chains grow, shrink and change in the middle.
                let len = 200 + rng.below(6000) as usize;
                run("UPDATE big SET body = ?1 WHERE id = ?2", &[&"c".repeat(len), &b]);
                run("UPDATE int_pk SET pad = ?1 WHERE id = ?2", &[&"d".repeat(len), &(i * 2)]);
            }
        }
    }
    c.execute_batch("COMMIT").unwrap();
}

type Dump = BTreeMap<String, BTreeMap<String, String>>;

fn dump(path: &Path) -> Dump {
    let c = Connection::open(path).unwrap();
    let mut out = Dump::new();
    let mut names = c.prepare("SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' AND name NOT LIKE '_litebucket_%'").unwrap();
    for name in names.query_map([], |r| r.get::<_, String>(0)).unwrap().map(Result::unwrap) {
        let pk = TABLES.iter().find(|(t, _)| *t == name).map_or("id", |(_, pk)| pk);
        let keys = pk.split(", ").count();
        let mut st = c.prepare(&format!("SELECT {pk}, * FROM {name}")).unwrap();
        let cols = st.column_count();
        let mut rows = st.query([]).unwrap();
        let mut table = BTreeMap::new();
        while let Some(r) = rows.next().unwrap() {
            let get = |from: usize, to: usize| {
                (from..to).map(|i| format!("{:?}", r.get::<_, Value>(i).unwrap())).collect::<Vec<_>>().join("|")
            };
            assert!(table.insert(get(0, keys), get(keys, cols)).is_none());
        }
        out.insert(name, table);
    }
    out
}

/// What a write command did: the conflicts it reported, or its error, or the rows afterwards.
type Outcome = Result<(Vec<MergeConflict>, [usize; 4]), String>;

struct Case {
    seed: u64,
    ranges_seen: usize,
}

impl Case {
    fn say(&self, what: &str) -> String {
        format!("seed {}: {what} differs from a full read", self.seed)
    }

    /// Largest number of separate ranges any table was narrowed to.
    fn note_ranges(&mut self, a: &Path, b: &Path) {
        let (ca, cb) = (Connection::open(a).unwrap(), Connection::open(b).unwrap());
        for s in compute_local_dirty_scope(a, b, &ca, &cb).iter().flat_map(|s| s.row_scopes.values()) {
            if let TableRowScope::RowidRanges(r) = s {
                self.ranges_seen = self.ranges_seen.max(r.len());
            }
        }
    }
}

fn same_dump(got: &Dump, want: &Dump, msg: &str) {
    for name in got.keys().chain(want.keys()).collect::<BTreeSet<_>>() {
        let empty = BTreeMap::new();
        let (g, w) = (got.get(name).unwrap_or(&empty), want.get(name).unwrap_or(&empty));
        for k in g.keys().chain(w.keys()) {
            assert_eq!(g.get(k), w.get(k), "{msg}: {name} {k}");
        }
        assert_eq!(got.contains_key(name), want.contains_key(name), "{msg}: table {name}");
    }
}

/// Run one seed. Returns the largest number of ranges a table was narrowed to.
fn oracle(seed: u64) -> usize {
    let mut case = Case { seed, ranges_seen: 0 };
    let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let dir = Dir::new();
    let db = dir.0.join("app.sqlite3");
    std::fs::write(&db, seed_bytes(seed % 5 == 4)).unwrap();
    if seed % 4 == 3 {
        let c = Connection::open(&db).unwrap();
        c.execute_batch(
            "CREATE TRIGGER child_au AFTER UPDATE ON child BEGIN INSERT INTO log(what) VALUES ('u' || new.id); END;
             CREATE TRIGGER txt_ad AFTER DELETE ON txt_pk BEGIN UPDATE int_pk SET n = n + 1 WHERE id = 2; END;",
        )
        .unwrap();
    }
    let (repo, init) = LocalBranchRepo::init(&db).unwrap();
    let rev_path = |id: &str| PathBuf::from(repo.get_revision(id).unwrap().snapshot_path);
    let copy_of = |src: &Path, name: &str| {
        let dst = dir.0.join(name);
        std::fs::copy(src, &dst).unwrap();
        dst
    };
    let ro = |p: &Path| Connection::open(p).unwrap();

    // Edits on the branch, and other edits on main.
    let amounts = [1, 12, 80, 110, 140];
    let n = amounts[rng.below(5) as usize];
    let collide = seed.is_multiple_of(3);
    let work = PathBuf::from(repo.branch("main", "work", None, None, false).unwrap().path);
    edit(&work, &mut rng, n, (!collide).then_some(0), "b");
    let m = amounts[rng.below(5) as usize];
    edit(&db, &mut rng, m, (!collide).then_some(1), "m");
    match seed % 8 {
        1 => ro(&work).execute_batch("VACUUM").unwrap(),
        2 => ro(&db).execute_batch("VACUUM").unwrap(),
        5 => ro(&work)
            .execute_batch(
                "CREATE TABLE fresh (id INTEGER PRIMARY KEY, a TEXT); INSERT INTO fresh VALUES (1, 'x'), (9, 'y');
                 CREATE INDEX fresh_a ON fresh(a); DROP TABLE log; CREATE INDEX no_n ON no_pk(n);",
            )
            .unwrap(),
        6 => ro(&db)
            .execute_batch("ALTER TABLE txt_pk ADD COLUMN extra TEXT; ALTER TABLE int_pk ADD COLUMN extra TEXT; UPDATE int_pk SET extra = 'e' WHERE id < 40;")
            .unwrap(),
        7 => ro(&work).execute_batch("ALTER TABLE wr ADD COLUMN extra TEXT; ALTER TABLE big ADD COLUMN extra TEXT;").unwrap(),
        _ => {}
    }
    let base = rev_path(&init.initial_rev_id);
    case.note_ranges(&base, &work);

    // diff
    let got = repo.diff(&init.initial_rev_id, "work", true, true, 100_000).unwrap();
    let want = diff_connections(Some(&ro(&base)), Some(&ro(&work)), true, true, 100_000, None).unwrap();
    assert_eq!(got.changed_tables, want.changed_tables, "{}", case.say("diff"));
    assert_eq!(got.row_diffs, want.row_diffs, "{}", case.say("diff rows"));

    // changeset create
    let rec = repo.create_changeset("work", "main", None).unwrap();
    let mut got = rec.changeset.clone();
    let want = build_logical_changeset(
        &ro(&base),
        &ro(&rev_path(&rec.source_rev_id)),
        rec.base_rev_id.as_str(),
        rec.source_rev_id.as_str(),
        rec.source_sha256.as_str(),
        None,
    )
    .unwrap();
    got.binding = None;
    got.changeset_sha256 = got.compute_digest();
    assert_eq!(got.changeset_sha256, want.changeset_sha256, "{}", case.say("changeset"));
    assert_eq!(got, want);

    // merge: first the plan, then the rows it leaves on main
    let opts = LogicalMergeOptions {
        policy: [MergeConflictPolicy::Fail, MergeConflictPolicy::BranchWins, MergeConflictPolicy::TargetWins]
            [rng.below(3) as usize],
        granularity: [MergeGranularity::Column, MergeGranularity::Row][rng.below(2) as usize],
        ..Default::default()
    };
    let expected = copy_of(&db, "expected-merge.sqlite3");
    let full = |e: &VfsError| e.to_string();
    let want: Outcome = {
        let target = ro(&expected);
        let plan = plan_three_way_merge(&ro(&base), &target, &ro(&work), &opts).unwrap();
        let counts = [plan.rows_inserted, plan.rows_updated, plan.rows_deleted, plan.columns_merged];
        if plan.has_schema_conflict || plan.has_unresolved_conflict {
            Ok((plan.conflicts, counts))
        } else {
            apply_merge_plan_atomic(&target, &plan, &[]).map(|()| (plan.conflicts, counts)).map_err(|e| full(&e))
        }
    };
    let dry = repo.merge("work", "main", None, &LogicalMergeOptions { dry_run: true, ..opts.clone() }).unwrap();
    if let Ok((conflicts, counts)) = &want {
        assert_eq!(&dry.conflicts, conflicts, "{}", case.say("dry-run merge"));
        assert_eq!([dry.rows_inserted, dry.rows_updated, dry.rows_deleted, dry.columns_merged], *counts, "{}", case.say("dry-run merge"));
    }
    let got: Outcome = repo
        .merge("work", "main", None, &opts)
        .map(|r| (r.conflicts, [r.rows_inserted, r.rows_updated, r.rows_deleted, r.columns_merged]))
        .map_err(|e| full(&e));
    assert_eq!(got, want, "{}", case.say("merge"));
    same_dump(&dump(&db), &dump(&expected), &case.say("merged rows"));

    // revert a change on main that later edits have partly moved past
    let from = repo.checkpoint("main", None).unwrap();
    edit(&db, &mut rng, n, Some(0), "r");
    if seed % 6 == 5 {
        ro(&db).execute_batch("VACUUM").unwrap();
    }
    let to = repo.checkpoint("main", None).unwrap();
    edit(&db, &mut rng, 12, Some(1), "s");
    let (from_path, to_path) = (rev_path(&from.rev_id), rev_path(&to.rev_id));
    case.note_ranges(&from_path, &to_path);
    let expected = copy_of(&db, "expected-revert.sqlite3");
    let want: Outcome = {
        let target = ro(&expected);
        let forward =
            build_logical_changeset(&ro(&from_path), &ro(&to_path), "a", "b", "c", None).unwrap();
        let inverse = invert_logical_changeset(&forward).unwrap();
        plan_changeset_against_target(&target, &inverse, &opts)
            .and_then(|plan| {
                let counts = [plan.rows_inserted, plan.rows_updated, plan.rows_deleted, plan.columns_merged];
                if !plan.has_schema_conflict && !plan.has_unresolved_conflict {
                    apply_merge_plan_atomic(&target, &plan, &[])?;
                }
                Ok((plan.conflicts, counts))
            })
            .map_err(|e| full(&e))
    };
    let got: Outcome = repo
        .revert_revisions(&from.rev_id, &to.rev_id, "main", &opts)
        .map(|r| (r.conflicts, [r.rows_inserted, r.rows_updated, r.rows_deleted, r.columns_merged]))
        .map_err(|e| full(&e));
    assert_eq!(got, want, "{}", case.say("revert"));
    same_dump(&dump(&db), &dump(&expected), &case.say("reverted rows"));

    // recover: every row of `hist` that main lost (or changed) comes back, nothing else moves
    let hist = repo.checkpoint("main", None).unwrap();
    edit(&db, &mut rng, n, None, "x");
    let include_modified = seed.is_multiple_of(2);
    let (lost, live) = (dump(&rev_path(&hist.rev_id)), dump(&db));
    let mut want = live.clone();
    let mut count = 0;
    for (name, rows) in &lost {
        let table = want.get_mut(name).unwrap();
        for (k, v) in rows {
            if table.get(k).is_none_or(|now| include_modified && now != v) {
                table.insert(k.clone(), v.clone());
                count += 1;
            }
        }
    }
    let got = repo
        .recover_selective(&RecoverSelectiveRequest {
            from_rev_id: hist.rev_id.clone(),
            target_branch: "main".into(),
            repair_branch_name: Some("repair".into()),
            tables: vec![],
            row_pks: BTreeMap::new(),
            include_modified,
            include_fk_dependencies: true,
            validate_sql: vec![],
            ttl_secs: None,
            actor: None,
        })
        .unwrap();
    assert_eq!(got.rows_recovered, count, "{}", case.say("recovered row count"));
    same_dump(&dump(&repo.branch_path("repair").unwrap()), &want, &case.say("recovered rows"));
    case.ranges_seen
}

/// Seeds are split over several tests so that they run side by side.
fn seeds(range: std::ops::Range<u64>) {
    let widest = range.map(oracle).max().unwrap();
    assert!(widest > 0, "no table was ever narrowed: this oracle compared full reads with full reads");
}

macro_rules! oracle_tests {
    ($($name:ident: $seeds:expr;)*) => {$(
        #[test]
        fn $name() {
            seeds($seeds);
        }
    )*};
}
oracle_tests! {
    narrowed_reads_match_full_reads_0: 0..4;
    narrowed_reads_match_full_reads_1: 4..8;
    narrowed_reads_match_full_reads_2: 8..12;
    narrowed_reads_match_full_reads_3: 12..16;
    narrowed_reads_match_full_reads_4: 16..20;
    narrowed_reads_match_full_reads_5: 20..24;
    narrowed_reads_match_full_reads_6: 24..28;
    narrowed_reads_match_full_reads_7: 28..32;
}

/// The dirty tables between two revisions, or `None` when every table has to be read in full.
fn dirty(repo: &LocalBranchRepo, from: &str, to: &str) -> Option<BTreeSet<String>> {
    let path = |id: &str| PathBuf::from(repo.get_revision(id).unwrap().snapshot_path);
    let (a, b) = (path(from), path(to));
    let (ca, cb) = (Connection::open(&a).unwrap(), Connection::open(&b).unwrap());
    compute_local_dirty_scope(&a, &b, &ca, &cb).map(|s| s.dirty_tables)
}

/// SQLite and LiteBucket keep their own bookkeeping tables next to the user's: `sqlite_sequence`
/// changes on every AUTOINCREMENT insert, `_litebucket_applied_changesets` on every applied
/// changeset, and an FTS index with its table. None of them is ever reported as a changed row, so
/// a change in one must not force a full read of every user table.
#[test]
fn bookkeeping_tables_do_not_force_a_full_read() {
    let dir = Dir::new();
    let db = dir.0.join("app.sqlite3");
    std::fs::write(&db, seed_bytes(false)).unwrap();
    Connection::open(&db)
        .unwrap()
        .execute_batch("CREATE VIRTUAL TABLE words USING fts5(t); INSERT INTO words VALUES ('one two'); ANALYZE;")
        .unwrap();
    let (repo, init) = LocalBranchRepo::init(&db).unwrap();
    let sql = |s: &str| Connection::open(&db).unwrap().execute_batch(s).unwrap();
    let only = |t: &str| Some(BTreeSet::from([t.to_string()]));

    sql("INSERT INTO auto_pk (a) VALUES ('new')");
    let r1 = repo.checkpoint("main", None).unwrap();
    assert_eq!(dirty(&repo, &init.initial_rev_id, &r1.rev_id), only("auto_pk"), "AUTOINCREMENT insert");

    sql("INSERT INTO words VALUES ('three'); UPDATE int_pk SET a = 'x' WHERE id = 2000");
    let r2 = repo.checkpoint("main", None).unwrap();
    assert_eq!(dirty(&repo, &r1.rev_id, &r2.rev_id), only("int_pk"), "FTS insert");

    let work = repo.branch("main", "work", None, None, false).unwrap();
    Connection::open(&work.path).unwrap().execute("UPDATE txt_pk SET a = 'x' WHERE _rowid_ = 2000", []).unwrap();
    let cs = repo.create_changeset("work", "main", None).unwrap();
    assert!(repo.apply_changeset(&cs.id, &LogicalMergeOptions::default()).unwrap().applied);
    let r3 = repo.checkpoint("main", None).unwrap();
    assert_eq!(dirty(&repo, &r2.rev_id, &r3.rev_id), only("txt_pk"), "applied changeset");

    // Reverting that changeset is the everyday use. It puts the old row back.
    let r = repo.revert_revisions(&r2.rev_id, &r3.rev_id, "main", &LogicalMergeOptions::default()).unwrap();
    assert_eq!((r.mode.as_str(), r.rows_updated), ("revert", 1));
    let rev2 = PathBuf::from(repo.get_revision(&r2.rev_id).unwrap().snapshot_path);
    let only_user = |mut d: Dump| {
        d.retain(|t, _| !t.starts_with("words"));
        d
    };
    let dump_user = |p: &Path| {
        let copy = dir.0.join("dump.sqlite3");
        std::fs::copy(p, &copy).unwrap();
        Connection::open(&copy).unwrap().execute_batch("DROP TABLE words").unwrap();
        only_user(dump(&copy))
    };
    same_dump(&dump_user(&db), &dump_user(&rev2), "reverted changeset");
}

/// A column called `_rowid_` hides the real rowid, also when it is generated and `table_info` doesn't
/// list it. Such a table is read in full: ranges would select on the column instead.
#[test]
fn a_column_named_rowid_is_never_used_to_narrow() {
    for column in ["_rowid_ INT", "_ROWID_ INT GENERATED ALWAYS AS (-id) VIRTUAL"] {
        let dir = Dir::new();
        let db = dir.0.join("app.sqlite3");
        let c = Connection::open(&db).unwrap();
        c.execute_batch(&format!(
            "PRAGMA page_size = 512; CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT, pad TEXT, {column});
             WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 2000)
             INSERT INTO t (id, v, pad) SELECT i, 'v', hex(zeroblob(60)) FROM s;"
        ))
        .unwrap();
        let (repo, _) = LocalBranchRepo::init(&db).unwrap();
        let work = repo.branch("main", "work", None, None, false).unwrap();
        Connection::open(&work.path).unwrap().execute("UPDATE t SET v = 'new' WHERE id = 1000", []).unwrap();
        let cs = repo.create_changeset("work", "main", None).unwrap();
        assert_eq!(cs.rows_updated, 1, "{column}");
    }
}
