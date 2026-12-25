use std::sync::atomic::{AtomicU64, Ordering};

use super::*;

fn db(sql: &str) -> Connection {
    let conn = Connection::open_in_memory().unwrap();
    conn.execute_batch("PRAGMA foreign_keys = OFF").unwrap();
    conn.execute_batch(sql).unwrap();
    conn
}

fn plan(base: &Connection, target: &Connection, branch: &Connection, all: bool) -> LogicalMergePlan {
    let opts = LogicalMergeOptions {
        policy: MergeConflictPolicy::BranchWins,
        check_all_foreign_keys: all,
        ..Default::default()
    };
    plan_three_way_merge(base, target, branch, &opts).unwrap()
}

/// Merge into a fresh copy of `base + target` what `branch` adds to `base`.
fn merge(base: &str, target: &str, branch: &str, all: bool) -> Result<Connection, String> {
    let b = db(base);
    let t = db(&format!("{base};{target}"));
    let br = db(&format!("{base};{branch}"));
    let plan = plan(&b, &t, &br, all);
    apply_merge_plan_atomic(&t, &plan, &[]).map(|()| t).map_err(|e| e.to_string())
}

/// The default check and the full one must both accept or both refuse.
fn both(base: &str, target: &str, branch: &str) -> Result<(), String> {
    let rows = merge(base, target, branch, false).map(|_| ());
    let full = merge(base, target, branch, true).map(|_| ());
    assert_eq!(rows.is_ok(), full.is_ok(), "rows: {rows:?}\nfull: {full:?}");
    rows
}

const FAMILY: &str = "
    CREATE TABLE p(id INTEGER PRIMARY KEY, code TEXT UNIQUE, v);
    CREATE TABLE c(id INTEGER PRIMARY KEY, pid INTEGER REFERENCES p(id), code TEXT REFERENCES p(code), v);
    CREATE INDEX c_pid ON c(pid);
    INSERT INTO p VALUES(1, 'a', 0), (2, 'b', 0), (3, 'c', 0);
    INSERT INTO c VALUES(10, 1, 'a', 0), (11, 2, NULL, 0), (12, NULL, 'b', 0)";
/// A child that already had no parent before the merge.
const ORPHAN: &str = "INSERT INTO c VALUES(99, 77, NULL, 0)";

#[test]
fn a_written_row_needs_its_parent() {
    let e = both(FAMILY, "", "INSERT INTO c VALUES(20, 9, NULL, 0)").unwrap_err();
    assert!(e.contains("foreign key violation: table=c rowid=Some(20) parent=p"), "{e}");
    let e = both(FAMILY, "", "UPDATE c SET code='zz' WHERE id=10").unwrap_err();
    assert!(e.contains("table=c rowid=Some(10) parent=p"), "{e}");
    // Each side is fine alone: the target deletes the parent the branch starts to use.
    both(FAMILY, "DELETE FROM p WHERE id=3", "INSERT INTO c VALUES(20, 3, NULL, 0)").unwrap_err();
    both(FAMILY, "UPDATE p SET v=1", "INSERT INTO c VALUES(20, 3, 'c', 0)").unwrap();
    both(FAMILY, "", "INSERT INTO p VALUES(9, 'i', 0); INSERT INTO c VALUES(20, 9, 'i', 0)").unwrap();
    both(FAMILY, "", "INSERT INTO c VALUES(20, NULL, NULL, 0)").unwrap();
}

#[test]
fn a_parent_that_goes_away_needs_its_children_gone() {
    // The child is on the target only, so it is in no plan.
    let child = "INSERT INTO c VALUES(30, 3, NULL, 0)";
    let e = both(FAMILY, child, "DELETE FROM p WHERE id=3").unwrap_err();
    assert!(e.contains("table=c rowid=Some(30) parent=p"), "{e}");
    both(FAMILY, child, "UPDATE p SET id=33 WHERE id=3").unwrap_err();
    both(FAMILY, "INSERT INTO c VALUES(30, NULL, 'c', 0)", "UPDATE p SET code='x' WHERE id=3")
        .unwrap_err();
    both(FAMILY, child, "UPDATE p SET v=5 WHERE id=3").unwrap();
    both(FAMILY, "", "DELETE FROM p WHERE id=3").unwrap();
    // The key moves to another row: the child has a parent again.
    let moved = "UPDATE c SET pid=NULL WHERE pid=2; DELETE FROM p WHERE id=2; UPDATE p SET code='b' WHERE id=3";
    both(FAMILY, "INSERT INTO c VALUES(30, NULL, 'b', 0)", moved).unwrap();
}

#[test]
fn an_old_violation_elsewhere_refuses_only_with_the_full_check() {
    let base = format!("{FAMILY};{ORPHAN}");
    let good = "INSERT INTO c VALUES(20, 1, 'a', 0)";
    merge(&base, "UPDATE p SET v=1", good, false).unwrap();
    let e = merge(&base, "UPDATE p SET v=1", good, true).map(|_| ()).unwrap_err();
    assert!(e.contains("rowid=Some(99)"), "{e}");
    // Writing to the violating row itself is still refused, though SQLite would allow it.
    let e = both(&base, "", "UPDATE c SET v=5 WHERE id=99").unwrap_err();
    assert!(e.contains("rowid=Some(99)"), "{e}");
    both(&base, "", "DELETE FROM c WHERE id=99").unwrap();
    both(&base, "", "UPDATE c SET pid=1 WHERE id=99").unwrap();
}

#[test]
fn the_rule_does_not_depend_on_an_index() {
    // `c.code` has none, so its children are found by reading the table. Still only the children
    // of the deleted parent count, not the old violation in row 99.
    let base = format!("{FAMILY};{ORPHAN}");
    merge(&base, "UPDATE p SET v=1 WHERE id=1", "DELETE FROM p WHERE id=3", false).unwrap();
    both(&base, "INSERT INTO c VALUES(30, NULL, 'c', 0)", "DELETE FROM p WHERE id=3").unwrap_err();
    // Many parents of a large table without an index: one full check instead of a scan for each.
    let big = "CREATE TABLE p(id INTEGER PRIMARY KEY);
        CREATE TABLE c(id INTEGER PRIMARY KEY, pid INT REFERENCES p(id));
        WITH RECURSIVE i(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM i WHERE n<3000) INSERT INTO p SELECT n FROM i;
        INSERT INTO c SELECT id, id FROM p WHERE id<=2900";
    both(big, "", "DELETE FROM p WHERE id>2980").unwrap();
    both(big, "INSERT INTO c VALUES(5000, 2999)", "DELETE FROM p WHERE id>2980").unwrap_err();
    // That is the one place where the size of a merge decides about an old violation.
    let old = format!("{big}; INSERT INTO c VALUES(9000, 77777)");
    merge(&old, "", "DELETE FROM p WHERE id>2995", false).unwrap();
    merge(&old, "", "DELETE FROM p WHERE id>2980", false).map(|_| ()).unwrap_err();
}

#[test]
fn repairing_an_old_violation_does_not_hide_a_new_one() {
    // SQLite counts: one violation more, one less, and COMMIT succeeds.
    let base = format!("{FAMILY};{ORPHAN}");
    let sqlite = db(&base);
    sqlite
        .execute_batch(
            "PRAGMA foreign_keys = ON; BEGIN; PRAGMA defer_foreign_keys = ON;
             INSERT INTO c VALUES(20, 9, NULL, 0); DELETE FROM c WHERE id=99; COMMIT",
        )
        .unwrap();
    let new_and_repaired = "INSERT INTO c VALUES(20, 9, NULL, 0); DELETE FROM c WHERE id=99";
    let e = both(&base, "", new_and_repaired).unwrap_err();
    assert!(e.contains("rowid=Some(20)"), "{e}");
    let e = both(&base, "INSERT INTO c VALUES(30, 3, NULL, 0)", "DELETE FROM p WHERE id=3; DELETE FROM c WHERE id=99");
    e.unwrap_err();
}

#[test]
fn composite_keys_nulls_and_self_references() {
    let base = "
        CREATE TABLE p(a INT, b TEXT, v, PRIMARY KEY(a, b));
        CREATE TABLE c(id INTEGER PRIMARY KEY, y TEXT, x INT, FOREIGN KEY(x, y) REFERENCES p(a, b));
        CREATE INDEX c_yx ON c(y, x);
        CREATE TABLE tree(id INTEGER PRIMARY KEY, up INT REFERENCES tree, v);
        INSERT INTO p VALUES(1, 'one', 0), (2, 'two', 0);
        INSERT INTO tree VALUES(1, NULL, 0), (2, 1, 0), (3, 3, 0)";
    both(base, "", "INSERT INTO c VALUES(1, 'one', 1), (2, NULL, 5), (3, 'zz', NULL)").unwrap();
    both(base, "", "INSERT INTO c VALUES(1, 'two', 1)").unwrap_err();
    both(base, "INSERT INTO c VALUES(1, 'two', 2)", "DELETE FROM p WHERE a=2").unwrap_err();
    both(base, "INSERT INTO c VALUES(1, NULL, 2)", "DELETE FROM p WHERE a=2").unwrap();
    both(base, "", "INSERT INTO tree VALUES(4, 4, 0), (5, 6, 0), (6, 5, 0)").unwrap();
    both(base, "", "INSERT INTO tree VALUES(4, 9, 0)").unwrap_err();
    both(base, "INSERT INTO tree VALUES(4, 2, 0)", "DELETE FROM tree WHERE id=2").unwrap_err();
    both(base, "", "DELETE FROM tree WHERE id=3").unwrap();
    // Without a primary key, a merge knows the parent by its rowid.
    let base = "CREATE TABLE p(code TEXT UNIQUE, v);
        CREATE TABLE c(k TEXT PRIMARY KEY, code REFERENCES p(code)) WITHOUT ROWID;
        INSERT INTO p VALUES('a', 0), ('b', 0)";
    let child = "INSERT INTO c VALUES('x', 'b')";
    both(base, child, "UPDATE p SET v=1").unwrap();
    both(base, child, "UPDATE p SET code='z' WHERE code='a'").unwrap();
    both(base, child, "UPDATE p SET code='z' WHERE code='b'").unwrap_err();
    let e = both(base, child, "DELETE FROM p WHERE code='b'").unwrap_err();
    assert!(e.contains("table=c rowid=None parent=p"), "{e}");
}

#[test]
fn keys_that_match_only_after_conversion() {
    // '01' in a TEXT column refers to the integer 1, and 'ABC' to a NOCASE 'abc'.
    let base = "
        CREATE TABLE p(id INTEGER PRIMARY KEY, name TEXT COLLATE NOCASE UNIQUE, r REAL UNIQUE);
        CREATE TABLE c(id INTEGER PRIMARY KEY, n TEXT REFERENCES p(id), s TEXT REFERENCES p(name),
            f INT REFERENCES p(r), raw REFERENCES p(id));
        CREATE INDEX c_n ON c(n); CREATE INDEX c_s ON c(s); CREATE INDEX c_raw ON c(raw);
        CREATE INDEX c_f ON c(f);
        INSERT INTO p VALUES(1, 'abc', 1.0), (2, 'def', 2.0)";
    let child = "INSERT INTO c VALUES(1, '01', 'ABC', 1, '1')";
    both(base, "", child).unwrap();
    both(base, "", "INSERT INTO c VALUES(1, '01x', NULL, NULL, NULL)").unwrap_err();
    for column in ["n", "s", "f", "raw"] {
        let only = ["n", "s", "f", "raw"].iter().filter(|c| **c != column);
        let clear: String = only.map(|c| format!("UPDATE c SET {c}=NULL;")).collect();
        let e = both(base, &format!("{child};{clear}"), "DELETE FROM p WHERE id=1").unwrap_err();
        assert!(e.contains("foreign key violation: table=c"), "{column}: {e}");
        both(base, &format!("{child};{clear}"), "DELETE FROM p WHERE id=2").unwrap();
    }
}

#[test]
fn actions_and_triggers_that_write_other_rows() {
    let with = |action: &str| {
        format!(
            "CREATE TABLE p(id INTEGER PRIMARY KEY, v);
             CREATE TABLE c(id INTEGER PRIMARY KEY, pid INT DEFAULT 8 REFERENCES p(id) {action});
             CREATE TABLE g(id INTEGER PRIMARY KEY, cid INT REFERENCES c(id));
             CREATE INDEX c_pid ON c(pid); CREATE INDEX g_cid ON g(cid);
             INSERT INTO p VALUES(1, 0), (2, 0); INSERT INTO c VALUES(10, 1)"
        )
    };
    let child = "INSERT INTO c VALUES(20, 2)";
    let (gone, moved) = ("DELETE FROM p WHERE id=2", "UPDATE p SET id=5 WHERE id=2");
    for (action, change, ok) in [
        ("ON DELETE CASCADE", gone, true),
        ("ON DELETE SET NULL", gone, true),
        ("ON DELETE SET DEFAULT", gone, false),
        ("ON DELETE RESTRICT", gone, false),
        ("ON DELETE NO ACTION", gone, false),
        // A merge knows rows by primary key, so a new one is a delete and an insert.
        ("ON DELETE CASCADE", moved, true),
        ("ON UPDATE CASCADE", moved, false),
    ] {
        assert_eq!(both(&with(action), child, change).is_ok(), ok, "{action}: {change}");
    }
    let by_code = "CREATE TABLE p(id INTEGER PRIMARY KEY, code TEXT UNIQUE);
        CREATE TABLE c(id INTEGER PRIMARY KEY, code TEXT REFERENCES p(code) ON UPDATE CASCADE);
        INSERT INTO p VALUES(1, 'a')";
    both(by_code, "INSERT INTO c VALUES(1, 'a')", "UPDATE p SET code='b'").unwrap();
    // The cascade deletes a row that has a child of its own.
    let two = format!("{child}; INSERT INTO g VALUES(1, 20)");
    both(&with("ON DELETE CASCADE"), &two, gone).unwrap_err();

    // An insert into `log` makes a trigger write an orphan, while the plan repairs an old one. That
    // is invisible to SQLite's count and is not in the plan.
    let base = format!(
        "{FAMILY};{ORPHAN}; CREATE TABLE log(id INTEGER PRIMARY KEY);
         CREATE TRIGGER t AFTER INSERT ON log BEGIN INSERT INTO c VALUES(50, 66, NULL, 0); END"
    );
    let branch = "DROP TRIGGER t; INSERT INTO log VALUES(1); DELETE FROM c WHERE id=99";
    let e = both(&base, "", branch).unwrap_err();
    assert!(e.contains("rowid=Some(50)"), "{e}");
}

#[test]
fn a_key_sqlite_cannot_use_is_still_an_error() {
    let base = "CREATE TABLE p(id INTEGER PRIMARY KEY, x);
        CREATE TABLE c(id INTEGER PRIMARY KEY, x REFERENCES p(x), v);
        CREATE TABLE lost(id INTEGER PRIMARY KEY, x REFERENCES nowhere(x), v);
        INSERT INTO p VALUES(1, 1); INSERT INTO c VALUES(1, NULL, 0); INSERT INTO lost VALUES(1, NULL, 0)";
    let e = both(base, "", "UPDATE c SET v=1").unwrap_err();
    assert!(e.contains("foreign key mismatch"), "{e}");
    let e = both(base, "", "UPDATE lost SET v=1").unwrap_err();
    assert!(e.contains("no such table"), "{e}");
}

#[test]
fn created_and_dropped_tables_get_the_full_check() {
    let base = format!("{FAMILY};{ORPHAN}");
    let new = "CREATE TABLE n(id INTEGER PRIMARY KEY, pid INT REFERENCES p(id)); INSERT INTO n VALUES(1, 9)";
    both(FAMILY, "", new).unwrap_err();
    both(&base, "", &format!("{new}; DELETE FROM n; UPDATE c SET v=1 WHERE id=10")).unwrap_err();
    both(FAMILY, "", "DROP TABLE p").unwrap_err();
}

#[test]
fn one_row_does_not_read_the_table() {
    let base = "CREATE TABLE p(id INTEGER PRIMARY KEY, v);
        CREATE TABLE c(id INTEGER PRIMARY KEY, pid INT NOT NULL REFERENCES p(id), v);
        CREATE INDEX c_pid ON c(pid);
        WITH RECURSIVE i(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM i WHERE n<20000) INSERT INTO p SELECT n, 0 FROM i;
        INSERT INTO c SELECT id, id, 0 FROM p WHERE id < 19000";
    let steps = |branch: &str, all: bool| -> u64 {
        let (b, mut t) = (db(base), db(base));
        let plan = plan(&b, &t, &db(&format!("{base};{branch}")), all);
        let n = std::sync::Arc::new(AtomicU64::new(0));
        let seen = std::sync::Arc::clone(&n);
        t.progress_handler(100, Some(move || seen.fetch_add(100, Ordering::Relaxed) > u64::MAX / 2))
            .unwrap();
        apply_merge_plan_atomic(&t, &plan, &[]).unwrap();
        n.load(Ordering::Relaxed)
    };
    for branch in ["UPDATE c SET v=1 WHERE id=5", "DELETE FROM p WHERE id=19500", "UPDATE p SET v=1 WHERE id=7"] {
        let (rows, all) = (steps(branch, false), steps(branch, true));
        assert!(rows < 3_000, "{branch}: {rows} VM steps");
        println!("{branch}: {rows} steps, {all} with the full check");
    }
    assert!(steps("UPDATE c SET v=1 WHERE id=5", true) > 50_000);
}

/// SplitMix64: the same seed always gives the same databases.
struct Rng(u64);

impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        (z ^ (z >> 31)) % n
    }
    fn pick<'a>(&mut self, of: &[&'a str]) -> &'a str {
        of[self.below(of.len() as u64) as usize]
    }
}

fn random_schema(r: &mut Rng) -> String {
    let actions = ["", "", "", "ON DELETE CASCADE", "ON DELETE SET NULL", "ON UPDATE CASCADE",
        "ON DELETE SET DEFAULT", "ON DELETE RESTRICT", "ON DELETE CASCADE ON UPDATE CASCADE"];
    let types = ["INT", "INTEGER", "TEXT", "", "REAL", "NUMERIC", "TEXT COLLATE NOCASE"];
    let mut sql = format!(
        "CREATE TABLE p(id INTEGER PRIMARY KEY, u {} UNIQUE, a {}, b {}, UNIQUE(a, b));
         CREATE TABLE w(k {} PRIMARY KEY, up {} REFERENCES w(k) {}) WITHOUT ROWID;
         CREATE TABLE c1(id INTEGER PRIMARY KEY, x {} DEFAULT 2 REFERENCES p(id) {}, v);
         CREATE TABLE c2(id INTEGER PRIMARY KEY, x {} REFERENCES p(u) {}, y {} REFERENCES w {}, v);
         CREATE TABLE c3(m {}, n {}, v, FOREIGN KEY(m, n) REFERENCES p(a, b) {});
         CREATE TABLE c4(id INTEGER PRIMARY KEY REFERENCES p(id) {}, v);",
        r.pick(&types), r.pick(&types), r.pick(&types), r.pick(&types), r.pick(&types),
        r.pick(&actions), r.pick(&types), r.pick(&actions), r.pick(&types), r.pick(&actions),
        r.pick(&types), r.pick(&actions), r.pick(&types), r.pick(&types), r.pick(&actions),
        r.pick(&actions),
    );
    for index in ["c1(x)", "c2(x, v)", "c2(y)", "c3(n, m)", "w(up)", "c1(x COLLATE NOCASE)"] {
        if r.below(2) == 0 {
            sql += &format!("CREATE INDEX i{} ON {index};", r.below(u64::MAX));
        }
    }
    if r.below(5) == 0 {
        sql += "CREATE TRIGGER t1 AFTER UPDATE ON p BEGIN UPDATE c1 SET v=v+1 WHERE x=old.id; END;";
    }
    if r.below(5) == 0 {
        sql += "CREATE TRIGGER t2 AFTER INSERT ON c1 BEGIN INSERT OR IGNORE INTO c4 VALUES(new.x, 0); END;";
    }
    sql
}

fn random_write(r: &mut Rng) -> String {
    let n = r.below(9);
    let text = [format!("{n}"), format!("'{n}'"), format!("'0{n}'"), format!("{n}.0"), "NULL".into(),
        format!("'{}'", r.pick(&["a", "A", "b"]))];
    let v = |r: &mut Rng| text[r.below(12).min(5) as usize % 6].clone();
    let (id, a, b) = (r.below(9), v(r), v(r));
    match r.below(16) {
        0..=2 => format!("INSERT INTO p VALUES({id}, {a}, {b}, {n})"),
        3 => format!("INSERT INTO w VALUES({a}, {b})"),
        4 | 5 => format!("INSERT INTO c1 VALUES({}, {a}, 0)", r.below(30)),
        6 => format!("INSERT INTO c2 VALUES({}, {a}, {b}, 0)", r.below(30)),
        7 => format!("INSERT INTO c3 VALUES({a}, {n}, 0)"),
        8 => format!("INSERT INTO c4 VALUES({id}, 0)"),
        9 => format!("DELETE FROM p WHERE id={id}"),
        10 => format!("UPDATE p SET {}={a} WHERE id={id}", r.pick(&["id", "u", "a", "b"])),
        11 => format!("DELETE FROM w WHERE k={a}"),
        12 => format!("UPDATE c1 SET {}={a} WHERE id%5={}", r.pick(&["x", "v"]), id % 5),
        13 => format!("UPDATE c2 SET {}={a} WHERE id%5={}", r.pick(&["x", "y", "v"]), id % 5),
        14 => format!("UPDATE c3 SET {}={a} WHERE rowid={id}", r.pick(&["m", "n", "v"])),
        _ => format!("DELETE FROM {} WHERE rowid%5={}", r.pick(&["c1", "c2", "c3", "c4"]), id % 5),
    }
}

/// `(table, rowid, fkid)` of each violation. A WITHOUT ROWID table has no rowid to tell rows apart.
fn violations(conn: &Connection) -> BTreeSet<(String, Option<i64>, i64)> {
    let mut q = conn.prepare("PRAGMA foreign_key_check").unwrap();
    let rows = q.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(3)?))).unwrap();
    rows.map(Result::unwrap).collect()
}

#[derive(Default, Debug)]
struct Seen {
    accepted: usize,
    refused: usize,
    by_rows: usize,
    dirty_accepted: usize,
    dirty_refused: usize,
}

fn random_merge(seed: u64, seen: &mut Seen) {
    let mut r = Rng(seed);
    let schema = random_schema(&mut r);
    let clean = r.below(2) == 0;
    let script = |r: &mut Rng, n: u64| -> Vec<String> { (0..n).map(|_| random_write(r)).collect() };
    let (seeded, on_target, on_branch) = (script(&mut r, 40), script(&mut r, 4), script(&mut r, 5));
    let build = |scripts: &[(&Vec<String>, bool)]| {
        let conn = db(&schema);
        for (script, enforced) in scripts {
            conn.execute_batch(&format!("PRAGMA foreign_keys={}", u8::from(*enforced))).unwrap();
            for s in *script {
                let _ = conn.execute_batch(s); // Refused writes are simply not part of the history.
            }
        }
        conn.execute_batch("PRAGMA foreign_keys=0").unwrap();
        conn
    };
    let base = build(&[(&seeded, clean)]);
    let target = || build(&[(&seeded, clean), (&on_target, clean)]);
    let branch = build(&[(&seeded, clean), (&on_branch, r.below(2) == 0)]);
    let opts = LogicalMergeOptions { policy: MergeConflictPolicy::BranchWins, ..Default::default() };
    // Rows without a usable key can't be merged at all: not under test.
    let Ok(mut plan) = plan_three_way_merge(&base, &target(), &branch, &opts) else {
        return;
    };
    let t = target();
    let before = violations(&t);
    // Enforcement compares some mixed types differently from the pragma, and lets a few rows in.
    let clean = clean && before.is_empty();
    let rows = apply_merge_plan_atomic(&t, &plan, &[]).map_err(|e| e.to_string());
    plan.check_all_foreign_keys = true;
    let full = apply_merge_plan_atomic(&target(), &plan, &[]).map_err(|e| e.to_string());

    if clean {
        assert_eq!(rows.is_ok(), full.is_ok(), "seed {seed}\nrows {rows:?}\nfull {full:?}\n{schema}");
        assert!(rows.is_err() || violations(&t).is_empty(), "seed {seed}");
        seen.accepted += usize::from(rows.is_ok());
        seen.refused += usize::from(rows.is_err());
        seen.by_rows += usize::from(rows.is_err_and(|e| e.contains("foreign key violation")));
        return;
    }
    // With old violations in the target: refused when the merge adds one or writes to one. Work
    // out which by running the same operations without enforcement.
    let free = target();
    free.execute_batch("BEGIN").unwrap();
    plan.check_all_foreign_keys = false;
    let start = free.total_changes();
    let applied = apply_merge_plan_body_and_validate(&free, &plan, &[]).map_err(|e| e.to_string());
    let refused = applied.as_ref().is_err_and(|e| e.contains("foreign key violation"));
    if applied.is_err() && !refused || free.total_changes() - start != plan.ops.len() as u64 {
        return; // Another constraint failed, or a trigger wrote more: that gets today's check.
    }
    let written: BTreeSet<(String, Option<i64>)> = plan
        .ops
        .iter()
        .filter_map(|op| match op {
            MergeRowOp::Insert { table, rowid: Some(id), .. } => Some((table, id.clone())),
            MergeRowOp::Insert { table, values, .. } => Some((table, values[0].clone())),
            MergeRowOp::Update { table, pk_values, .. } => Some((table, pk_values[0].clone())),
            MergeRowOp::Delete { .. } => None,
        })
        .map(|(t, id)| (t.clone(), if let SqlVal::Integer(id) = id { Some(id) } else { None }))
        .collect();
    let after = violations(&free);
    if before.iter().chain(&after).any(|v| v.1.is_none()) {
        return;
    }
    let expected = after
        .iter()
        .any(|v| !before.contains(v) || written.contains(&(v.0.clone(), v.1)));
    assert_eq!(refused, expected, "seed {seed}\n{applied:?}\nbefore {before:?}\nafter {after:?}\nwritten {written:?}\n{schema}");
    seen.dirty_accepted += usize::from(!refused);
    seen.dirty_refused += usize::from(refused);
}

/// `LITEBUCKET_FK_SEEDS=first..last` runs others. Few by default: tests that measure time share this
/// process.
#[test]
fn random_merges_get_the_verdict_of_the_full_check() {
    let seeds = std::env::var("LITEBUCKET_FK_SEEDS").ok();
    let (first, last) = seeds
        .as_deref()
        .and_then(|s| s.split_once(".."))
        .map_or((0, 300), |(a, b)| (a.parse().unwrap(), b.parse().unwrap()));
    let mut seen = Seen::default();
    for seed in first..last {
        random_merge(seed, &mut seen);
    }
    println!("{seen:?}");
    let n = (last - first) as usize / 100;
    assert!(seen.accepted > n && seen.by_rows > n, "{seen:?}");
    assert!(seen.dirty_accepted > n && seen.dirty_refused > n, "{seen:?}");
}
