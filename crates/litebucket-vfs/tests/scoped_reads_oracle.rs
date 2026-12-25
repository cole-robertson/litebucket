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
    LocalBranchRepo, LocalMergeReport, LogicalMergeOptions, MergeBarrierHooks, MergeConflict,
    MergeConflictPolicy, MergeGranularity, RecoverSelectiveRequest, TableRowScope, VfsError,
    apply_merge_plan_atomic, build_logical_changeset, diff_connections, invert_logical_changeset,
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
    let n = amounts[(seed % 5) as usize];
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
    assert!(widest > 64, "never more than {widest} ranges: this oracle must go far past the old cap");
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

/// A small repository: `sql` seeds main, then `work` is branched from it.
fn small_repo(sql: &str) -> (Dir, PathBuf, LocalBranchRepo, PathBuf) {
    let dir = Dir::new();
    let db = dir.0.join("app.sqlite3");
    Connection::open(&db)
        .unwrap()
        .execute_batch(&format!("PRAGMA page_size = 512; PRAGMA journal_mode = WAL; BEGIN; {sql}; COMMIT;"))
        .unwrap();
    let (repo, _) = LocalBranchRepo::init(&db).unwrap();
    let work = repo.branch("main", "work", None, None, false).unwrap().path.into();
    (dir, db, repo, work)
}
/// 2,000 rows (hundreds of leaves) for `INSERT INTO t`.
fn rows(select: &str) -> String {
    format!(
        "WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 2000)
         INSERT INTO t SELECT {select} FROM s"
    )
}
fn exec(path: &Path, sql: &str) {
    Connection::open(path).unwrap().execute_batch(sql).unwrap();
}
fn one<T: litebucket_vfs::rusqlite::types::FromSql>(path: &Path, sql: &str) -> T {
    Connection::open(path).unwrap().query_row(sql, [], |r| r.get(0)).unwrap()
}
fn merge(repo: &LocalBranchRepo) -> Result<LocalMergeReport, VfsError> {
    repo.merge("work", "main", None, &LogicalMergeOptions::default())
}

/// The reason merges used to read whole tables with TEXT keys: the target can hold the branch's key
/// at a rowid that is outside every range the branch changed.
#[test]
fn same_text_or_composite_key_at_another_rowid_is_still_a_conflict() {
    for (table, key) in [
        ("CREATE TABLE t (k TEXT PRIMARY KEY, v TEXT, pad TEXT)", "'new'"),
        ("CREATE TABLE t (k TEXT, k2 INT DEFAULT 7, v TEXT, pad TEXT, PRIMARY KEY (k, k2))", "'new'"),
        ("CREATE TABLE t (k INT PRIMARY KEY, v TEXT, pad TEXT)", "-5"),
        ("CREATE TABLE t (k INTEGER PRIMARY KEY DESC, v TEXT, pad TEXT)", "-5"),
    ] {
        let fill = rows("i, 'v', hex(zeroblob(60))").replace("INTO t", "INTO t (k, v, pad)");
        let (_dir, db, repo, work) = small_repo(&format!("{table}; {fill}"));
        exec(&work, &format!("INSERT INTO t (k, v) VALUES ({key}, 'branch')"));
        exec(&db, &rows("i + 5000, 'v', 'later rows'").replace("INTO t", "INTO t (k, v, pad)"));
        exec(&db, &format!("INSERT INTO t (k, v) VALUES ({key}, 'main')"));
        let r = merge(&repo).unwrap();
        assert!(!r.applied, "{table}");
        assert_eq!(r.conflicts.len(), 1, "{table}");
        assert_eq!(r.conflicts[0].kind, "row_insert_insert", "{table}");
        // The same row on both sides is no conflict.
        exec(&db, &format!("UPDATE t SET v = 'branch' WHERE k = {key}"));
        assert_eq!(merge(&repo).unwrap().mode, "noop", "{table}");
    }
}

/// `=` follows the key's collation, so one target row can answer two lookups.
#[test]
fn changing_only_the_case_of_a_nocase_key_merges() {
    let (_dir, db, repo, work) = small_repo(&format!(
        "CREATE TABLE t (k TEXT COLLATE NOCASE PRIMARY KEY, v TEXT, pad TEXT); {}",
        rows("'key' || i, 'v', hex(zeroblob(60))")
    ));
    exec(&work, "UPDATE t SET k = 'KEY1000' WHERE k = 'key1000'");
    let plan = |repo: &LocalBranchRepo| {
        repo.merge("work", "main", None, &LogicalMergeOptions { dry_run: true, ..Default::default() }).unwrap()
    };
    let r = plan(&repo);
    assert_eq!((r.rows_inserted, r.rows_deleted, r.conflicts.len()), (1, 1, 0));
    // An edit on main to the same row is seen through either spelling.
    exec(&db, "UPDATE t SET v = 'main' WHERE k = 'key1000'");
    let r = plan(&repo);
    assert_eq!(r.conflicts.len(), 1);
    assert_eq!(r.conflicts[0].kind, "row_update_delete");
}

/// `id INTEGER PRIMARY KEY` is the rowid, `id INT PRIMARY KEY` is not. When main was rebuilt from the
/// first to the second, the branch's rowid ranges say nothing about main's rows. Before, the delete
/// below was silently lost.
#[test]
fn a_target_rebuilt_without_the_rowid_alias_still_gets_every_change() {
    let (_dir, db, repo, work) = small_repo(&format!(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT, pad TEXT); {}",
        rows("i, 'v', hex(zeroblob(60))")
    ));
    exec(&work, "DELETE FROM t WHERE id = 10; UPDATE t SET v = 'branch' WHERE id = 1000");
    exec(
        &db,
        "CREATE TABLE t2 (id INT PRIMARY KEY, v TEXT, pad TEXT);
         INSERT INTO t2 SELECT * FROM t ORDER BY id DESC; DROP TABLE t; ALTER TABLE t2 RENAME TO t;",
    );
    let r = merge(&repo).unwrap();
    assert!(r.applied, "{:?}", r.conflicts);
    assert_eq!((r.rows_deleted, r.rows_updated), (1, 1));
    assert_eq!(one::<i64>(&db, "SELECT COUNT(*) FROM t WHERE id = 10"), 0);
    assert_eq!(one::<String>(&db, "SELECT v FROM t WHERE id = 1000"), "branch");
}

/// Somebody commits to the branch while it is being merged. That commit is merged in full or not at
/// all, also when only one of its rows lies in a range the branch had already changed.
#[test]
fn a_commit_to_the_branch_during_its_merge_is_never_merged_in_part() {
    for key in ["INTEGER PRIMARY KEY", "TEXT PRIMARY KEY"] {
        let (_dir, db, repo, work) = small_repo(&format!(
            "CREATE TABLE t (id {key}, v TEXT, pad TEXT); {}",
            rows("i, 'v', hex(zeroblob(60))")
        ));
        exec(&work, "UPDATE t SET v = 'branch' WHERE id = '1000'");
        let write = || exec(&work, "UPDATE t SET v = 'late' WHERE id IN ('1001', '3')");
        let hooks = MergeBarrierHooks {
            on_after_target_snapshot_before_lock: Some(&write),
            ..Default::default()
        };
        let r = repo.merge_with_hooks("work", "main", None, &LogicalMergeOptions::default(), &hooks).unwrap();
        assert!(r.applied);
        assert_eq!(one::<String>(&db, "SELECT v FROM t WHERE id = '1000'"), "branch");
        let late: i64 = one(&db, "SELECT COUNT(*) FROM t WHERE v = 'late'");
        assert!(late == 0 || late == 2, "{key}: {late} of 2 rows of one transaction were merged");
    }
}

/// SQLite allows NULL in a TEXT or composite key, and such a row can't be addressed. It only stands
/// in the way when the branch changed that row.
#[test]
fn a_null_key_blocks_a_merge_only_when_that_row_changed() {
    let (_dir, db, repo, work) = small_repo(&format!(
        "CREATE TABLE t (k TEXT PRIMARY KEY, v TEXT, pad TEXT); {}; INSERT INTO t VALUES (NULL, 'v', 'p')",
        rows("'key' || i, 'v', hex(zeroblob(60))")
    ));
    exec(&work, "UPDATE t SET v = 'branch' WHERE k = 'key1000'");
    let r = merge(&repo).unwrap();
    assert_eq!((r.applied, r.rows_updated), (true, 1));
    assert_eq!(one::<i64>(&db, "SELECT COUNT(*) FROM t WHERE v = 'branch'"), 1);
    assert_eq!(one::<i64>(&db, "SELECT COUNT(*) FROM t WHERE k IS NULL"), 1);

    exec(&work, "UPDATE t SET v = 'branch' WHERE k IS NULL");
    let err = merge(&repo).unwrap_err().to_string();
    assert!(err.contains("NULL or duplicate primary key"), "{err}");
}

/// 100 scattered rows are more than 64 separate ranges. That was once the limit for local files, and
/// past it every command read the whole table: `merge` while it held the write lock. Nothing else
/// notices when the limit comes back, because the results stay right.
///
/// So this table has a tripwire: an untouched row whose text is not valid UTF-8. Reading that row
/// fails, whoever reads it and however the ranges are found.
#[test]
fn a_hundred_scattered_rows_never_read_the_whole_table() {
    for (table, key) in [
        ("CREATE TABLE t (k INTEGER PRIMARY KEY, v TEXT, pad TEXT)", "i"),
        ("CREATE TABLE t (k TEXT PRIMARY KEY, v TEXT, pad TEXT)", "printf('key-%05d', i)"),
    ] {
        let fill = rows(&format!("{key}, 'v', hex(zeroblob(60))")).replace("i < 2000", "i < 3000");
        let (_dir, db, repo, work) = small_repo(&format!(
            "{table}; {fill}; UPDATE t SET v = CAST(x'ff' AS TEXT) WHERE _rowid_ = 1516"
        ));
        exec(&work, "UPDATE t SET v = 'new' WHERE _rowid_ % 30 = 0");
        let ro = |p: &Path| Connection::open(p).unwrap();
        let ok = |what: &str, r: Result<usize, VfsError>| match r {
            Ok(changed) => assert_eq!(changed, 100, "{what}: {table}"),
            Err(e) => panic!("{what} read rows that did not change: {e}\n{table}"),
        };

        // The tripwire works: without ranges, the same comparison fails.
        assert!(diff_connections(Some(&ro(&db)), Some(&ro(&work)), true, true, 10, None).is_err());

        let opts = LogicalMergeOptions::default();
        let dry = LogicalMergeOptions { dry_run: true, ..Default::default() };
        ok("diff", repo.diff("main", "work", true, true, 10).map(|d| d.row_diffs[0].modified));
        let cs = repo.create_changeset("work", "main", None);
        let id = cs.as_ref().map(|c| c.id.clone()).unwrap_or_default();
        ok("changeset create", cs.map(|c| c.rows_updated));
        let valid = repo.validate_changeset(&id, &opts);
        ok("changeset validate", valid.map(|v| if v.valid { 100 } else { 0 }));
        ok("merge --dry-run", repo.merge("work", "main", None, &dry).map(|r| r.rows_updated));
        let before = repo.checkpoint("main", None).unwrap().rev_id;
        ok("merge", repo.merge("work", "main", None, &opts).map(|r| r.rows_updated));
        let after = repo.checkpoint("main", None).unwrap().rev_id;
        let recovered = repo.recover_selective(&RecoverSelectiveRequest {
            from_rev_id: before.clone(),
            target_branch: "main".into(),
            repair_branch_name: None,
            tables: vec![],
            row_pks: BTreeMap::new(),
            include_modified: true,
            include_fk_dependencies: true,
            validate_sql: vec![],
            ttl_secs: None,
            actor: None,
        });
        ok("recover", recovered.map(|r| r.rows_recovered));
        ok("revert", repo.revert_revisions(&before, &after, "main", &opts).map(|r| r.rows_updated));
        assert_eq!(one::<i64>(&db, "SELECT COUNT(*) FROM t WHERE v = 'v'"), 2999);
    }
}

// ---------------------------------------------------------------------------------------------
// The branch goes away while it is being merged. `missing_branch_file` covers this for one small
// table. Here 120 scattered rows change in each of two tables with hundreds of leaves, one keyed by
// TEXT, so that the merge compares pages by path, reads many ranges and looks up keys.
// ---------------------------------------------------------------------------------------------

const RACE_ROWS: i64 = 3000;
const RACE_CHANGED: i64 = 120;

/// Change every 25th row of both tables, in one transaction.
fn mark(path: &Path, mark: &str, start: i64) -> Result<(), litebucket_vfs::rusqlite::Error> {
    let c = Connection::open(path)?;
    c.busy_timeout(std::time::Duration::from_secs(5))?;
    c.execute_batch(&format!(
        "BEGIN; UPDATE n SET v = '{mark}' WHERE id % 25 = {start};
         UPDATE t SET v = '{mark}' WHERE _rowid_ % 25 = {start}; COMMIT;"
    ))
}

struct RaceRepo {
    _dir: Dir,
    db: PathBuf,
    repo: LocalBranchRepo,
}
impl RaceRepo {
    fn new() -> Self {
        let dir = Dir::new();
        let db = dir.0.join("app.sqlite3");
        exec(
            &db,
            &format!(
                "PRAGMA page_size = 512; PRAGMA journal_mode = WAL;
                 CREATE TABLE n (id INTEGER PRIMARY KEY, v TEXT, pad TEXT);
                 CREATE TABLE t (k TEXT PRIMARY KEY, v TEXT, pad TEXT);
                 BEGIN;
                 WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < {RACE_ROWS})
                 INSERT INTO n SELECT i, 'old', hex(zeroblob(60)) FROM s;
                 INSERT INTO t SELECT printf('key-%05d', id * 7 % {RACE_ROWS}), v, pad FROM n;
                 COMMIT;"
            ),
        );
        let repo = LocalBranchRepo::init(&db).unwrap().0;
        Self { _dir: dir, db, repo }
    }

    /// Fork `name` and mark its rows. The branch has more ranges than the old cap of 64.
    fn branch(&self, name: &str, tag: &str, start: i64) -> PathBuf {
        let path: PathBuf = self.repo.branch("main", name, None, Some(1), false).unwrap().path.into();
        mark(&path, tag, start).unwrap();
        path
    }

    /// Was `tag` merged? Panics if only some of its rows are in main, or if a row or table is gone.
    fn merged(&self, tag: &str, what: &str) -> bool {
        let c = Connection::open(&self.db).unwrap();
        c.busy_timeout(std::time::Duration::from_secs(10)).unwrap();
        let count = |sql: &str| c.query_row(sql, [], |r| r.get::<_, i64>(0)).unwrap();
        for table in ["n", "t"] {
            assert_eq!(count(&format!("SELECT COUNT(*) FROM {table}")), RACE_ROWS, "{what}: rows of {table}");
        }
        let found = ["n", "t"].map(|t| count(&format!("SELECT COUNT(*) FROM {t} WHERE v = '{tag}'")));
        assert!(
            found == [0, 0] || found == [RACE_CHANGED, RACE_CHANGED],
            "{what}: {found:?} of {RACE_CHANGED} rows of '{tag}' in the two tables were merged"
        );
        found[0] > 0
    }
}

/// Run `merge` against `other` on the same branch, at many offsets.
fn merge_race(what: &str, other: impl Fn(&RaceRepo, &str, i64) + Sync) {
    let rounds: i64 = std::env::var("LB_RACE_ROUNDS").ok().and_then(|n| n.parse().ok()).unwrap_or(60);
    let r = RaceRepo::new();
    let (mut merged, mut merged_other, mut refused) = (0, 0, 0);
    for i in 0..rounds {
        let name = format!("r{}", i % 3);
        let work = r.branch(&name, &format!("first-{i}"), i % 25);
        if i == 0 {
            let base = r.repo.get_revision(&r.repo.log(Some("main"), 1).unwrap()[0].rev_id).unwrap();
            let base = PathBuf::from(base.snapshot_path);
            let scope = compute_local_dirty_scope(
                &base,
                &work,
                &Connection::open(&base).unwrap(),
                &Connection::open(&work).unwrap(),
            );
            for (table, rows) in scope.unwrap().row_scopes {
                assert!(matches!(&rows, TableRowScope::RowidRanges(r) if r.len() > 64), "{table}: {rows:?}");
            }
        }
        let start = std::sync::Barrier::new(2);
        let res = std::thread::scope(|s| {
            let m = s.spawn(|| {
                start.wait();
                r.repo.merge(&name, "main", None, &LogicalMergeOptions::default())
            });
            start.wait();
            std::thread::sleep(std::time::Duration::from_micros((i as u64 * 7 % 40) * 750));
            other(&r, &name, i);
            m.join().unwrap()
        });
        // `merge` can commit and then fail to take its snapshot of main, so judge by the rows.
        let first = r.merged(&format!("first-{i}"), what);
        let second = r.merged(&format!("second-{i}"), what);
        assert!(!(first && second), "{what} round {i}: one merge took rows of two branches");
        match res {
            Ok(rep) => {
                assert!(rep.applied && rep.tables_dropped.is_empty(), "{what} round {i}: {rep:?}");
                assert_eq!(rep.rows_updated > 0, first || second, "{what} round {i}: {rep:?}");
            }
            Err(_) if !first && !second => refused += 1,
            Err(_) => {}
        }
        merged += i32::from(first);
        merged_other += i32::from(second);
        let _ = r.repo.shred_branch(&name);
    }
    eprintln!("merge against {what}: {merged} merged, {merged_other} merged the new branch, {refused} refused");
}

#[test]
fn a_big_merge_racing_shred_merges_every_row_or_none() {
    merge_race("shred", |r, name, _| {
        let _ = r.repo.shred_branch(name);
    });
}

#[test]
fn a_big_merge_racing_gc_merges_every_row_or_none() {
    merge_race("gc", |r, _, _| {
        let _ = r.repo.gc_branches(Some(i64::MAX / 4), false);
    });
}

/// The path of the branch now leads to another file, with other rows changed.
#[test]
fn a_big_merge_racing_a_new_branch_of_the_same_name_merges_one_of_them_or_none() {
    merge_race("replace", |r, name, i| {
        let _ = r.repo.shred_branch(name);
        if let Ok(b) = r.repo.branch("main", name, None, Some(1), false) {
            let _ = mark(Path::new(&b.path), &format!("second-{i}"), (i + 7) % 25);
        }
    });
}

/// The same in a fixed order. The merge has the old branch open, but the page comparison goes by
/// path and finds a new, unchanged branch there: "nothing changed". Only the check of the branch's
/// row, after the last read by path, keeps that from being reported as a successful empty merge.
#[test]
fn a_branch_replaced_before_its_pages_are_compared_is_refused() {
    for replace in [true, false] {
        let r = RaceRepo::new();
        r.branch("b", "first", 3);
        let swap = || {
            r.repo.shred_branch("b").unwrap();
            if replace {
                r.repo.branch("main", "b", None, None, false).unwrap();
            }
        };
        let hooks = MergeBarrierHooks { on_before_target_snapshot: Some(&swap), ..Default::default() };
        let res = r.repo.merge_with_hooks("b", "main", None, &LogicalMergeOptions::default(), &hooks);
        assert!(!r.merged("first", "replaced"), "replace={replace}");
        let err = res.expect_err("a merge of a deleted or replaced branch must fail").to_string();
        assert!(err.contains("was deleted or replaced"), "replace={replace}: {err}");
    }
}
