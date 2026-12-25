//! A merge writes the rows that the branch has. Triggers and `ON DELETE CASCADE` ran when the branch was
//! written, so their work is in those rows. They must not write again on the target. But a trigger that
//! refuses a write is asked again, because the target may have changed. And `recover` must not delete a row
//! to change it.

use std::sync::atomic::{AtomicU64, Ordering::SeqCst};

use litebucket_vfs::rusqlite::Connection;
use litebucket_vfs::*;

struct Tmp(std::path::PathBuf);
impl Tmp {
    fn new() -> Self {
        static N: AtomicU64 = AtomicU64::new(0);
        let p = std::env::temp_dir().join(format!("lb-audit-{}-{}", std::process::id(), N.fetch_add(1, SeqCst)));
        std::fs::create_dir_all(&p).unwrap();
        Tmp(p)
    }
}
impl Drop for Tmp {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

const SHOP: &str = "PRAGMA journal_mode = WAL;
    CREATE TABLE customers (id INTEGER PRIMARY KEY, email TEXT UNIQUE);
    CREATE TABLE orders (id INTEGER PRIMARY KEY, customer INTEGER REFERENCES customers(id) ON DELETE CASCADE);
    INSERT INTO customers VALUES (1, 'a@x'), (2, 'b@x'), (3, 'c@x');
    INSERT INTO orders VALUES (1, 1), (2, 1), (3, 2);";

/// `balance` comes before `payments` when sorted by name, `total` after.
const BANK: &str = "PRAGMA journal_mode = WAL;
    CREATE TABLE balance (id INTEGER PRIMARY KEY, n INT); INSERT INTO balance VALUES (1, 100);
    CREATE TABLE payments (id INTEGER PRIMARY KEY, n INT);
    CREATE TABLE total (id INTEGER PRIMARY KEY, n INT); INSERT INTO total VALUES (1, 0);
    CREATE TABLE log (id INTEGER PRIMARY KEY, what TEXT);
    CREATE TRIGGER paid AFTER INSERT ON payments BEGIN
        UPDATE balance SET n = n - new.n; UPDATE total SET n = n + new.n; INSERT INTO log (what) VALUES ('paid ' || new.n);
    END;";
const BANK_STATE: &str = "SELECT (SELECT n FROM balance) || ' ' || (SELECT n FROM total) || ' ' || (SELECT count(*) FROM log)";

fn repo(sql: &str) -> (Tmp, LocalBranchRepo) {
    let dir = Tmp::new();
    let path = dir.0.join("app.sqlite3");
    Connection::open(&path).unwrap().execute_batch(sql).unwrap();
    let (repo, _) = LocalBranchRepo::init(&path).unwrap();
    (dir, repo)
}
fn run(r: &LocalBranchRepo, branch: &str, sql: &str) {
    let c = r.open_branch_conn(branch).unwrap();
    c.execute_batch(&format!("PRAGMA foreign_keys = ON; {sql}")).unwrap();
}
fn text(c: &Connection, sql: &str) -> String {
    c.query_row(sql, [], |r| r.get(0)).unwrap()
}
fn main_has(r: &LocalBranchRepo, sql: &str) -> String {
    text(&r.open_branch_conn("main").unwrap(), sql)
}
fn orders(r: &LocalBranchRepo) -> String {
    main_has(r, "SELECT coalesce(group_concat(id || '>' || ifnull(customer, '-')), '') FROM (SELECT * FROM orders ORDER BY id)")
}
fn merge(r: &LocalBranchRepo) -> Result<LocalMergeReport, VfsError> {
    r.merge("feat", "main", None, &LogicalMergeOptions::default())
}

#[test]
fn a_trigger_does_not_run_again() {
    for how in ["merge", "changeset"] {
        let (_d, r) = repo(BANK);
        r.branch("main", "feat", None, None, false).unwrap();
        run(&r, "feat", "INSERT INTO payments VALUES (1, 30)");
        if how == "merge" {
            assert!(merge(&r).unwrap().applied);
        } else {
            let cs = r.create_changeset("feat", "main", None).unwrap();
            let check = r.validate_changeset(&cs.id, &LogicalMergeOptions::default()).unwrap();
            assert!(check.valid, "{check:?}");
            assert!(r.apply_changeset(&cs.id, &LogicalMergeOptions::default()).unwrap().applied);
        }
        assert_eq!(main_has(&r, BANK_STATE), "70 30 1", "{how}");
        // The app's own writes still run it.
        run(&r, "main", "INSERT INTO payments VALUES (2, 10)");
        assert_eq!(main_has(&r, BANK_STATE), "60 40 2", "{how}");
    }
}

#[test]
fn revert_does_not_run_triggers() {
    let (_d, r) = repo(&format!("{BANK} CREATE TRIGGER back AFTER DELETE ON payments BEGIN UPDATE balance SET n = n + old.n; END;"));
    let before = r.checkpoint("main", Some("before")).unwrap();
    run(&r, "main", "INSERT INTO payments VALUES (1, 30)");
    let after = r.checkpoint("main", Some("after")).unwrap();
    assert!(r.revert_revisions(&before.rev_id, &after.rev_id, "main", &LogicalMergeOptions::default()).unwrap().applied);
    assert_eq!(main_has(&r, BANK_STATE), "100 0 0");
}

#[test]
fn a_cascade_of_the_branch_can_be_merged() {
    let (_d, r) = repo(SHOP);
    r.branch("main", "feat", None, None, false).unwrap();
    run(&r, "feat", "DELETE FROM customers WHERE id = 1");
    let m = merge(&r).unwrap();
    assert!(m.applied);
    assert_eq!((m.rows_deleted, orders(&r).as_str()), (3, "3>2"));
}

/// The branch deletes a customer, `main` gets orders for them meanwhile.
#[test]
fn a_cascade_never_deletes_rows_the_branch_did_not_see() {
    for on_delete in ["ON DELETE CASCADE", "ON DELETE SET NULL", ""] {
        let (_d, r) = repo(&SHOP.replace("ON DELETE CASCADE", on_delete));
        r.branch("main", "feat", None, None, false).unwrap();
        run(&r, "feat", "DELETE FROM customers WHERE id = 3");
        run(&r, "main", "INSERT INTO orders VALUES (50, 3), (51, 3)");
        let e = merge(&r).expect_err("main still needs the customer").to_string();
        assert!(e.contains("foreign key"), "{e}");
        assert_eq!(orders(&r), "1>1,2>1,3>2,50>3,51>3", "{on_delete}");
        assert_eq!(main_has(&r, "SELECT count(*) || '' FROM customers"), "3");
    }
}

fn recover(r: &LocalBranchRepo, from: &str, include_modified: bool) -> Result<RecoverSelectiveReport, VfsError> {
    let req = serde_json::json!({ "from_rev_id": from, "target_branch": "main", "repair_branch_name": "fix",
        "tables": ["customers"], "include_modified": include_modified });
    r.recover_selective(&serde_json::from_value(req).unwrap())
}

#[test]
fn recovering_a_changed_row_keeps_what_refers_to_it() {
    let (_d, r) = repo(SHOP);
    let good = r.checkpoint("main", Some("good")).unwrap();
    run(&r, "main", "UPDATE customers SET email = 'oops' WHERE id = 1; INSERT INTO orders VALUES (4, 1);
        ALTER TABLE customers ADD COLUMN phone TEXT; UPDATE customers SET phone = '555';");
    let rep = recover(&r, &good.rev_id, true).unwrap();
    let applied = r.apply_changeset(&rep.changeset_id, &LogicalMergeOptions::default()).unwrap();
    assert_eq!((applied.applied, applied.rows_updated, applied.rows_deleted), (true, 1, 0));
    assert_eq!(orders(&r), "1>1,2>1,3>2,4>1");
    // A column that is newer than the revision keeps its value.
    assert_eq!(main_has(&r, "SELECT email || phone FROM customers WHERE id = 1"), "a@x555");
}

#[test]
fn recovering_a_deleted_row_never_deletes_another() {
    let (_d, r) = repo(SHOP);
    let good = r.checkpoint("main", Some("good")).unwrap();
    run(&r, "main", "DELETE FROM customers WHERE id = 1; INSERT INTO customers VALUES (9, 'a@x'); INSERT INTO orders VALUES (9, 9);");
    let e = recover(&r, &good.rev_id, false).expect_err("the email is taken").to_string();
    assert!(e.contains("UNIQUE"), "{e}");
    assert_eq!(orders(&r), "3>2,9>9");
    assert!(r.list_branches().unwrap().iter().all(|b| b.name == "main"));
}

/// Entries only in an open period. Another trigger on the same table writes to
/// `a_log`, which is merged before `entries`, and to `total`, which is merged after.
const BOOKS: &str = "PRAGMA journal_mode = WAL;
    CREATE TABLE periods (id INTEGER PRIMARY KEY, open INT); INSERT INTO periods VALUES (1, 1), (2, 1);
    CREATE TABLE entries (id INTEGER PRIMARY KEY, period INT, n INT); INSERT INTO entries VALUES (1, 2, 5);
    CREATE TABLE a_log (id INTEGER PRIMARY KEY, what TEXT);
    CREATE TABLE total (id INTEGER PRIMARY KEY, n INT); INSERT INTO total VALUES (1, 100);
    CREATE TRIGGER booked AFTER INSERT ON entries BEGIN
        INSERT INTO a_log VALUES (new.id, 'entry'); UPDATE total SET n = n - new.n; DELETE FROM a_log WHERE what = 'x'; END;";
const BOOKS_STATE: &str = "SELECT (SELECT ifnull(group_concat(id || ':' || n), '-') FROM entries) || ' ' || (SELECT count(*) FROM a_log) || ' ' || (SELECT n FROM total)";

/// Runs last on an insert, after `booked` has written. A side effect that fails must not hide it.
fn guard(on: &str, how: &str) -> String {
    let (row, time) = if on == "DELETE" { ("old", "BEFORE") } else { ("new", "AFTER") };
    format!("CREATE TRIGGER a_guard_{on} {time} {on} ON entries WHEN (SELECT open FROM periods WHERE id = {row}.period) = 0
        BEGIN SELECT RAISE({how}, 'the period is closed'); END;")
}

#[test]
fn a_guard_is_asked_again_and_nothing_else_happens() {
    for how in ["ABORT", "FAIL", "ROLLBACK"] {
        for (on, sql) in [
            ("INSERT", "INSERT INTO entries VALUES (2, 1, 30)"),
            ("UPDATE", "UPDATE entries SET n = 6 WHERE id = 1"),
            ("DELETE", "DELETE FROM entries WHERE id = 1"),
        ] {
            for close in [true, false] {
                let (_d, r) = repo(&format!("{BOOKS} {}", guard(on, how)));
                r.branch("main", "feat", None, None, false).unwrap();
                // The first row of the plan is fine, the second one is refused.
                run(&r, "feat", &format!("CREATE TABLE IF NOT EXISTS a_first (id INTEGER PRIMARY KEY); INSERT INTO a_first VALUES (1); {sql}"));
                let want = text(&r.open_branch_conn("feat").unwrap(), BOOKS_STATE);
                if close {
                    run(&r, "main", "UPDATE periods SET open = 0");
                }
                let before = main_has(&r, BOOKS_STATE);
                let res = merge(&r);
                if close {
                    let e = res.expect_err(how).to_string();
                    assert!(e.contains("the period is closed"), "{e}");
                    assert_eq!(main_has(&r, BOOKS_STATE), before, "{how} {on}");
                    assert_eq!(main_has(&r, "SELECT count(*) || '' FROM sqlite_schema WHERE name = 'a_first'"), "0", "{how} {on}");
                } else {
                    assert!(res.unwrap().applied);
                    assert_eq!(main_has(&r, BOOKS_STATE), want, "{how} {on}");
                }
            }
        }
    }
}

/// A `DELETE` in a trigger can't be left out like its other writes. It is taken back.
#[test]
fn a_trigger_deletes_nothing() {
    let (_d, r) = repo(BOOKS);
    r.branch("main", "feat", None, None, false).unwrap();
    run(&r, "feat", "INSERT INTO entries VALUES (2, 1, 30)");
    run(&r, "main", "INSERT INTO a_log VALUES (77, 'x')");
    assert!(merge(&r).unwrap().applied);
    assert_eq!(main_has(&r, "SELECT group_concat(id || what) FROM a_log"), "2entry,77x");
}

/// `RAISE(IGNORE)` leaves the row out without an error. The merge says so instead.
#[test]
fn a_row_that_a_trigger_would_skip_is_refused() {
    let (_d, r) = repo(&format!("{BOOKS} CREATE TRIGGER skip BEFORE INSERT ON entries WHEN (SELECT open FROM periods WHERE id = new.period) = 0
        BEGIN SELECT RAISE(IGNORE); END;"));
    r.branch("main", "feat", None, None, false).unwrap();
    run(&r, "feat", "INSERT INTO entries VALUES (2, 1, 30)");
    run(&r, "main", "UPDATE periods SET open = 0");
    let e = merge(&r).unwrap_err().to_string();
    assert!(e.contains("affected 0 rows"), "{e}");
    assert_eq!(main_has(&r, BOOKS_STATE), "1:5 0 100");
}

/// A guard that can't run has not said yes.
#[test]
fn a_guard_with_a_function_of_the_app_is_refused() {
    let (_d, r) = repo(BOOKS);
    r.branch("main", "feat", None, None, false).unwrap();
    run(&r, "feat", "INSERT INTO entries VALUES (2, 1, 30)");
    run(&r, "main", "CREATE TRIGGER who BEFORE INSERT ON entries WHEN app_user() <> 1 BEGIN SELECT RAISE(ABORT, 'not you'); END;");
    let e = merge(&r).unwrap_err().to_string();
    assert!(e.contains("app_user"), "{e}");
    assert_eq!(main_has(&r, BOOKS_STATE), "1:5 0 100");
}

#[test]
fn every_command_asks_the_guards() {
    let closed = |e: VfsError| assert!(e.to_string().contains("the period is closed"), "{e}");
    let opts = LogicalMergeOptions::default();
    let all = format!("{BOOKS} {} {} {}", guard("INSERT", "ABORT"), guard("UPDATE", "ABORT"), guard("DELETE", "ABORT"));

    let (_d, r) = repo(&all);
    r.branch("main", "feat", None, None, false).unwrap();
    run(&r, "feat", "INSERT INTO entries VALUES (2, 1, 30)");
    let cs = r.create_changeset("feat", "main", None).unwrap();
    assert!(r.validate_changeset(&cs.id, &opts).unwrap().valid);
    run(&r, "main", "UPDATE periods SET open = 0");
    let check = r.validate_changeset(&cs.id, &opts).unwrap();
    assert!(!check.valid && check.error.unwrap().contains("the period is closed"));
    closed(r.apply_changeset(&cs.id, &opts).unwrap_err());
    assert_eq!(main_has(&r, BOOKS_STATE), "1:5 0 100");

    let (_d, r) = repo(&all);
    let before = r.checkpoint("main", None).unwrap();
    run(&r, "main", "INSERT INTO entries VALUES (2, 1, 30)");
    let after = r.checkpoint("main", None).unwrap();
    run(&r, "main", "UPDATE periods SET open = 0");
    closed(r.revert_revisions(&before.rev_id, &after.rev_id, "main", &opts).unwrap_err());
    assert_eq!(main_has(&r, BOOKS_STATE), "1:5,2:30 1 70");

    let (_d, r) = repo(&all);
    let before = r.checkpoint("main", None).unwrap();
    run(&r, "main", "DELETE FROM entries; UPDATE periods SET open = 0");
    let req = serde_json::json!({ "from_rev_id": before.rev_id, "target_branch": "main", "tables": ["entries"] });
    closed(r.recover_selective(&serde_json::from_value(req).unwrap()).unwrap_err());
    assert_eq!(main_has(&r, "SELECT count(*) || '' FROM entries"), "0");
}

/// What cloud `merge` calls. The connection is as before afterwards.
#[test]
fn the_same_for_a_plan_on_a_connection_of_the_caller() {
    for close in [true, false] {
        let conn = || {
            let c = Connection::open_in_memory().unwrap();
            c.execute_batch(&format!("PRAGMA foreign_keys = ON; {BOOKS} {}", guard("INSERT", "ABORT"))).unwrap();
            c
        };
        let (base, target, branch) = (conn(), conn(), conn());
        branch.execute_batch("INSERT INTO entries VALUES (2, 1, 30)").unwrap();
        if close {
            target.execute_batch("UPDATE periods SET open = 0").unwrap();
        }
        let plan = plan_three_way_merge(&base, &target, &branch, &LogicalMergeOptions::default()).unwrap();
        let res = apply_merge_plan_atomic(&target, &plan, &[]);
        assert_eq!(res.is_err(), close, "{res:?}");
        assert_eq!(text(&target, BOOKS_STATE), if close { "1:5 0 100" } else { "1:5,2:30 1 70" });
        assert_eq!(text(&target, "SELECT foreign_keys || '' FROM pragma_foreign_keys"), "1");
        let own = target.execute("INSERT INTO entries VALUES (3, 1, 10)", []);
        assert_eq!(own.is_err(), close);
        assert_eq!(text(&target, "SELECT n || '' FROM total"), if close { "100" } else { "60" });
    }
}
