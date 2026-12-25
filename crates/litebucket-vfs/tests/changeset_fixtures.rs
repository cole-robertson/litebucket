//! Changesets are signed: their SHA-256 is what a person approves. So the way rows are *read* may
//! change, but the bytes may not.
//!
//! `fixtures/changesets-main.txt` was written by this same file at commit `a72247a`, before
//! changesets were built from changed row ranges. It uses the public API only, so it can be run
//! again on that commit: `LB_WRITE_FIXTURES=1 cargo test -p litebucket-vfs --test changeset_fixtures -- --nocapture`
//! prints one `FIXTURE` line per scenario.

use std::path::{Path, PathBuf};

use litebucket_vfs::rusqlite::{Connection, params};

use litebucket_vfs::{LocalBranchRepo, LogicalChangeset, LogicalMergeOptions};

const FIXTURES: &str = include_str!("fixtures/changesets-main.txt");
const ROWS: i64 = 2400;

struct Dir(PathBuf);
impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn seed(path: &Path) {
    let c = Connection::open(path).unwrap();
    // Small pages: many leaves, so that scattered edits leave far more than 64 separate ranges.
    c.execute_batch(
        "PRAGMA page_size = 1024; PRAGMA journal_mode = WAL; PRAGMA synchronous = OFF;
         CREATE TABLE int_pk (id INTEGER PRIMARY KEY, a TEXT, n INT, r REAL, b BLOB);
         CREATE TABLE auto_pk (id INTEGER PRIMARY KEY AUTOINCREMENT, a TEXT, pad TEXT);
         CREATE TABLE txt_pk (code TEXT PRIMARY KEY, v TEXT, pad TEXT);
         CREATE TABLE comp_pk (tenant TEXT, seq INT, v TEXT, pad TEXT, PRIMARY KEY (tenant, seq));
         CREATE TABLE no_pk (label TEXT, n INT, pad TEXT);
         CREATE TABLE wr (k TEXT PRIMARY KEY, n INT, pad TEXT) WITHOUT ROWID;
         CREATE TABLE child (id INTEGER PRIMARY KEY, int_id INT REFERENCES int_pk(id), pad TEXT);
         CREATE TABLE big (id INTEGER PRIMARY KEY, body TEXT);
         CREATE TABLE doomed (id INTEGER PRIMARY KEY, a TEXT);
         CREATE INDEX int_n ON int_pk(n);
         CREATE INDEX child_int ON child(int_id);",
    )
    .unwrap();
    let pad = "p".repeat(120);
    c.execute_batch("BEGIN").unwrap();
    for i in 1..=ROWS {
        let tenant = format!("t{}", i % 7);
        c.execute(
            "INSERT INTO int_pk VALUES (?1, ?2, ?3, ?4, ?5)",
            params![i, format!("a{i} {pad}"), i * 3, i as f64 / 7.0, vec![(i % 251) as u8; 9]],
        )
        .unwrap();
        c.execute("INSERT INTO auto_pk (a, pad) VALUES (?1, ?2)", params![format!("a{i}"), pad]).unwrap();
        c.execute("INSERT INTO txt_pk VALUES (?1, 'v', ?2)", params![format!("k{:05}", (i * 977) % ROWS), pad]).unwrap();
        c.execute("INSERT INTO comp_pk VALUES (?1, ?2, 'v', ?3)", params![tenant, i, pad]).unwrap();
        c.execute("INSERT INTO no_pk VALUES (?1, ?2, ?3)", params![format!("l{i}"), i, pad]).unwrap();
        c.execute("INSERT INTO wr VALUES (?1, ?2, ?3)", params![format!("w{i:05}"), i, pad]).unwrap();
        c.execute("INSERT INTO child VALUES (?1, ?2, ?3)", params![i, 1 + i / 2, pad]).unwrap();
        if i % 8 == 0 {
            c.execute("INSERT INTO big VALUES (?1, ?2)", params![i / 8, format!("{i}-").repeat(900)]).unwrap();
        }
        if i % 40 == 0 {
            c.execute("INSERT INTO doomed VALUES (?1, 'x')", [i]).unwrap();
        }
    }
    c.execute_batch("COMMIT").unwrap();
}

/// `n` ids spread evenly over the table.
fn spread(n: i64) -> impl Iterator<Item = i64> {
    (0..n).map(move |i| 1 + i * (ROWS / n))
}

fn scattered_updates(c: &Connection, n: i64) {
    for i in spread(n) {
        c.execute("UPDATE int_pk SET a = 'new' || id, r = r * 1.1 WHERE id = ?1", [i]).unwrap();
        c.execute("UPDATE auto_pk SET a = 'new' WHERE id = ?1", [i]).unwrap();
        c.execute("UPDATE txt_pk SET v = 'new' WHERE rowid = ?1", [i]).unwrap();
        c.execute("UPDATE comp_pk SET v = 'new' WHERE seq = ?1 AND tenant = 't' || (?1 % 7)", [i]).unwrap();
        c.execute("UPDATE no_pk SET n = -n WHERE rowid = ?1", [i]).unwrap();
        c.execute("UPDATE wr SET n = -n WHERE k = printf('w%05d', ?1)", [i]).unwrap();
    }
}

fn mutate(scenario: &str, c: &Connection) {
    c.execute_batch("BEGIN").unwrap();
    match scenario {
        "one_row" => {
            c.execute("UPDATE int_pk SET a = 'one' WHERE id = 1234", []).unwrap();
        }
        "one_text_key" => {
            c.execute("UPDATE txt_pk SET v = 'one' WHERE code = 'k01234'", []).unwrap();
        }
        "scattered_20" => scattered_updates(c, 20),
        "scattered_100" => scattered_updates(c, 100),
        "inserts_deletes_moves" => {
            for i in spread(80) {
                c.execute("DELETE FROM child WHERE id = ?1", [i]).unwrap();
                // The key stays, the row moves to a new rowid at the end of the table.
                c.execute("DELETE FROM txt_pk WHERE code = printf('k%05d', ?1)", [i]).unwrap();
                c.execute("INSERT INTO txt_pk VALUES (printf('k%05d', ?1), 'moved', 'p')", [i]).unwrap();
                c.execute("UPDATE comp_pk SET seq = seq + 100000 WHERE seq = ?1", [i]).unwrap();
                c.execute("INSERT INTO int_pk VALUES (?1, 'ins', NULL, 1e300, x'00ff')", [ROWS + i * 5]).unwrap();
                c.execute("INSERT INTO auto_pk (a) VALUES ('ins')", []).unwrap();
                c.execute("DELETE FROM no_pk WHERE rowid = ?1", [i]).unwrap();
                c.execute("DELETE FROM wr WHERE k = printf('w%05d', ?1)", [i]).unwrap();
            }
        }
        "overflow" => {
            for i in (1..=300).step_by(3) {
                c.execute("UPDATE big SET body = body || 'tail' WHERE id = ?1", [i]).unwrap();
            }
            c.execute("DELETE FROM big WHERE id % 50 = 0", []).unwrap();
        }
        "schema" => {
            c.execute_batch(
                "ALTER TABLE int_pk ADD COLUMN extra TEXT;
                 DROP TABLE doomed;
                 CREATE TABLE fresh (id INTEGER PRIMARY KEY, t TEXT);
                 CREATE INDEX fresh_t ON fresh(t);
                 INSERT INTO fresh VALUES (1, 'one'), (2, 'two');",
            )
            .unwrap();
            scattered_updates(c, 70);
        }
        "vacuum" => {
            scattered_updates(c, 3);
            c.execute_batch("DELETE FROM doomed WHERE id < 1000; COMMIT; VACUUM; BEGIN;").unwrap();
        }
        "every_row" => {
            c.execute("UPDATE comp_pk SET v = 'all'", []).unwrap();
        }
        other => panic!("unknown scenario {other}"),
    }
    c.execute_batch("COMMIT").unwrap();
}

/// Ids and file hashes differ on every run. Pin them, so the digest covers only the content.
fn canonical(mut cs: LogicalChangeset) -> LogicalChangeset {
    cs.base_rev_id = "base".into();
    cs.source_rev_id = "source".into();
    cs.source_sha256 = "sha".into();
    cs.binding = None;
    cs.changeset_sha256 = cs.compute_digest();
    cs
}

fn check(scenario: &str) {
    let dir = Dir(std::env::temp_dir().join(format!("lb-csfix-{}", uuid::Uuid::new_v4().simple())));
    std::fs::create_dir_all(&dir.0).unwrap();
    let db = dir.0.join("app.sqlite3");
    seed(&db);
    let (repo, _) = LocalBranchRepo::init(&db).unwrap();
    repo.branch("main", "work", None, None, false).unwrap();
    mutate(scenario, &repo.open_branch_conn("work").unwrap());

    let rec = repo.create_changeset("work", "main", None).unwrap();
    assert!(rec.changeset.verify_digest());
    // What is stored and applied later is the same thing that was returned.
    assert_eq!(repo.get_changeset(&rec.id).unwrap().changeset, rec.changeset);
    let cs = canonical(rec.changeset);
    let json = serde_json::to_vec(&cs).unwrap();
    let line = format!(
        "{scenario} sha256={} json_bytes={} ins={} upd={} del={}",
        cs.changeset_sha256,
        json.len(),
        cs.rows_inserted,
        cs.rows_updated,
        cs.rows_deleted
    );
    if std::env::var_os("LB_WRITE_FIXTURES").is_some() {
        println!("FIXTURE {line}");
        return;
    }
    assert!(FIXTURES.lines().any(|l| l == line), "{scenario} is not byte-identical: {line}");
    // And it still applies.
    if scenario != "schema" {
        let r = repo.apply_changeset(&rec.id, &LogicalMergeOptions::default()).unwrap();
        assert!(r.applied, "{scenario}: {:?}", r.conflicts);
    }
}

macro_rules! fixtures {
    ($($name:ident),*) => {$(
        #[test]
        fn $name() {
            check(stringify!($name));
        }
    )*};
}
fixtures!(
    one_row, one_text_key, scattered_20, scattered_100, inserts_deletes_moves, overflow, schema,
    vacuum, every_row
);
