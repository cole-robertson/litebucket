//! `apply` of an `exact` changeset refuses if the target has changed since it was made, and `pr merge` if the branch has. A program that only starts,
//! reads or stops changes nothing. But it decides whether the disk can clone the database (btrfs, XFS, APFS) or SQLite has to copy it, and the
//! two copies have other counters in their header. In CI, the Mac has such a disk.

use std::path::Path;

use litebucket_vfs::rusqlite::Connection;
use litebucket_vfs::{ChangesetApplyMode, LocalBranchRepo, LogicalMergeOptions};

const READS: &str = "PRAGMA journal_mode = WAL; BEGIN; SELECT * FROM items;";

fn open(db: &Path, sql: &str) -> Connection {
    let conn = Connection::open(db).unwrap();
    conn.execute_batch(sql).unwrap();
    let _: i64 = conn.query_row("SELECT COUNT(*) FROM items", [], |r| r.get(0)).unwrap();
    conn
}

/// `kind` is made while an app is there or not (`before`), and `then` something happens to that app. If somebody also runs `change`, it has to be
/// refused, and otherwise not.
fn check(kind: &str, before: &str, then: &str, change: Option<&str>) {
    let opts = LogicalMergeOptions::default();
    let what = format!("{kind}: {before}, then it {then}, changed: {change:?}");
    let dir = std::env::temp_dir().join(format!("nothing-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("app.sqlite3");
    let tables = "PRAGMA journal_mode = WAL; CREATE TABLE items (id INTEGER PRIMARY KEY, stock INTEGER DEFAULT 1); CREATE INDEX by_stock ON items (stock);";
    Connection::open(&db).unwrap().execute_batch(&format!("{tables} INSERT INTO items VALUES (1, 10), (2, 10), (3, 10);")).unwrap();
    let (repo, _) = LocalBranchRepo::init(&db).unwrap();
    let work = repo.branch("main", "work", None, None, false).unwrap().path;
    drop(open(Path::new(&work), "UPDATE items SET stock = 5 WHERE id = 1"));

    let watched = if kind == "pr" { Path::new(&work) } else { &db };
    let mut app = (before != "nobody").then(|| open(watched, "PRAGMA journal_mode = WAL; UPDATE items SET stock = 11 WHERE id = 2;"));
    if before == "reads" {
        app = Some(open(watched, READS));
    }
    let id = if kind == "pr" {
        repo.create_pr("work", "main", "less stock", "me").unwrap().id
    } else {
        repo.create_changeset_with_binding("work", "main", None, ChangesetApplyMode::Exact, &opts, None).unwrap().id
    };
    if then != "stays" {
        drop(app.take());
    }
    match then {
        "starts" => app = Some(open(watched, "")),
        "reads" => app = Some(open(watched, READS)),
        _ => {}
    }
    if let Some(sql) = change {
        drop(open(watched, sql));
    }

    if kind == "exact" {
        assert_eq!(repo.validate_changeset(&id, &opts).unwrap().valid, change.is_none(), "{what}");
    }
    let done = if kind == "pr" { repo.merge_pr(&id, &opts, false) } else { repo.apply_changeset(&id, &opts) };
    match done {
        Ok(report) => assert!(report.applied && change.is_none(), "{what}: accepted"),
        Err(e) => {
            let said = e.to_string();
            assert!(change.is_some() && (said.contains("isn't exactly as it was") || said.contains("was modified after review")), "{what}: {said}");
        }
    }
    drop(app);
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn a_program_that_only_starts_or_stops_changes_nothing() {
    for kind in ["exact", "pr"] {
        for before in ["nobody", "open", "reads"] {
            for then in ["stays", "stops", "starts", "reads"] {
                check(kind, before, then, None);
                check(kind, before, then, Some("UPDATE items SET stock = 12 WHERE id = 3"));
            }
        }
    }
}

/// Without the counters in the header, every real difference still counts. The schema has a counter there, but it's also in the pages.
#[test]
fn a_real_difference_is_refused() {
    for change in [
        "UPDATE items SET stock = 12 WHERE id = 3",
        "CREATE INDEX another ON items (id, stock)",
        "DROP INDEX by_stock",
        "CREATE TABLE empty (id INTEGER)",
        "PRAGMA writable_schema = ON; UPDATE sqlite_schema SET sql = replace(sql, 'DEFAULT 1', 'DEFAULT 2') WHERE name = 'items';",
        "PRAGMA user_version = 1",
        "PRAGMA application_id = 1",
    ] {
        for kind in ["exact", "pr"] {
            // Copied by SQLite and cloned; cloned both times, where the disk can.
            for (before, then) in [("reads", "stops"), ("nobody", "stays")] {
                check(kind, before, then, Some(change));
            }
        }
    }
}
