//! End-to-end CLI verification for local state lifecycle enhancements:
//! - `litebucket sql <db> --rev <rev_id>` (read-only authorizer-enforced historical SQL + `--rw` refusal)
//! - `litebucket changeset create` with P0-03 binding (`--mode exact|reconcile`, `--allow-table`, `--validate-sql`)
//!   + `changeset apply --bound` + policy-weakening rejection
//! - `litebucket restore --rev <id> --expect-head <id>` CAS fence
//! - `litebucket checkpoint --merkle` incremental page Merkle telemetry

use std::process::Command;

use litebucket_vfs::rusqlite::Connection;
use serde_json::Value;

fn run_cli(args: &[&str]) -> (bool, String, String) {
    let bin = env!("CARGO_BIN_EXE_litebucket");
    let mut cmd = Command::new(bin);
    cmd.args(args);
    for k in [
        "LITEBUCKET_BUCKET",
        "AWS_BUCKET",
        "AWS_ACCESS_KEY_ID",
        "AWS_SECRET_ACCESS_KEY",
        "AWS_ENDPOINT_URL",
        "DATABASE_URL",
    ] {
        cmd.env_remove(k);
    }
    let out = cmd.output().expect("run litebucket CLI");
    (
        out.status.success(),
        String::from_utf8_lossy(&out.stdout).to_string(),
        String::from_utf8_lossy(&out.stderr).to_string(),
    )
}

#[test]
fn cli_sql_rev_bound_changesets_fenced_restore_and_merkle_checkpoint() {
    let dir = std::env::temp_dir().join(format!(
        "litebucket-cli-e2e-{}",
        uuid::Uuid::new_v4().simple()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("tenant.sqlite3");
    {
        let c = Connection::open(&db).unwrap();
        c.execute_batch(
            "PRAGMA journal_mode = WAL;
             CREATE TABLE customers (id INTEGER PRIMARY KEY, email TEXT, balance INT);
             INSERT INTO customers VALUES (1, 'a@old.com', 100), (2, 'b@old.com', 200);",
        )
        .unwrap();
    }
    let db_s = db.to_str().unwrap();

    // 1. init + checkpoint --merkle
    let (ok, init_out, err) = run_cli(&["init", db_s]);
    assert!(ok, "init failed: {err}");
    let init_json: Value = serde_json::from_str(&init_out).unwrap();
    let init_rev = init_json["initial_revision"]["initial_rev_id"]
        .as_str()
        .unwrap()
        .to_string();

    let (ok, mk1_out, err) = run_cli(&["checkpoint", db_s, "--name", "m1", "--merkle"]);
    assert!(ok, "checkpoint --merkle failed: {err}");
    let mk1: Value = serde_json::from_str(&mk1_out).unwrap();
    let rev_m1 = mk1["revision"]["rev_id"].as_str().unwrap().to_string();
    assert_eq!(mk1["merkle_stats"]["incremental"], false);

    // 2. `litebucket sql <db> --rev <rev_id>` reads immutable historical snapshot & refuses `--rw`!
    let (ok, sql_out, err) = run_cli(&["sql", db_s, "--rev", &rev_m1, "SELECT COUNT(*) AS cnt FROM customers"]);
    assert!(ok, "sql --rev failed: {err}");
    let sql_json: Value = serde_json::from_str(&sql_out).unwrap();
    assert_eq!(sql_json["rows"][0]["cnt"], 2);

    let (ok_rw, _, _) = run_cli(&["sql", db_s, "--rev", &rev_m1, "--rw", "DELETE FROM customers"]);
    assert!(!ok_rw, "--rw on immutable rev MUST be refused");

    // 3. Branch + edit + `diff --from <fork_rev_id> --to <branch>` + `changeset create --mode exact ...`
    let (ok, br_out, err) = run_cli(&["branch", db_s, "--from", "main", "--to", "fix-email", "--ttl", "1h"]);
    assert!(ok, "branch failed: {err}");
    let br_json: Value = serde_json::from_str(&br_out).unwrap();
    let fork_rev = br_json["fork_rev_id"].as_str().unwrap().to_string();
    let (ok, _, err) = run_cli(&[
        "sql",
        db_s,
        "--branch",
        "fix-email",
        "--rw",
        "UPDATE customers SET email = 'a@new.com' WHERE id = 1",
    ]);
    assert!(ok, "branch sql failed: {err}");

    // Diff directly against immutable `fork_rev_id` (immune to concurrent live `main` writes)!
    let (ok, diff_out, err) = run_cli(&["diff", db_s, "--from", &fork_rev, "--to", "fix-email", "--rows"]);
    assert!(ok, "diff --from <rev_id> failed: {err}");
    let diff_json: Value = serde_json::from_str(&diff_out).unwrap();
    assert_eq!(diff_json["changed_tables"][0]["table"], "customers");
    assert_eq!(diff_json["fork_rev_id"], fork_rev);

    let (ok, cs_out, err) = run_cli(&[
        "changeset",
        "create",
        db_s,
        "--from",
        "fix-email",
        "--to",
        "main",
        "--mode",
        "exact",
        "--allow-table",
        "customers",
        "--validate-sql",
        "SELECT 'neg' FROM customers WHERE balance < 0 LIMIT 1",
    ]);
    assert!(ok, "changeset create failed: {err}");
    let cs: Value = serde_json::from_str(&cs_out).unwrap();
    let cs_id = cs["id"].as_str().unwrap().to_string();
    assert_eq!(cs["changeset"]["binding"]["apply_mode"], "exact");

    // Weakening policy (`--on-conflict branch-wins`) MUST fail closed!
    let (ok_weak, _, _) = run_cli(&[
        "changeset",
        "apply",
        db_s,
        "--id",
        &cs_id,
        "--on-conflict",
        "branch-wins",
    ]);
    assert!(!ok_weak, "weakening bound policy via CLI MUST be rejected");

    // Applying with `--bound` succeeds cleanly!
    let (ok, app_out, err) = run_cli(&["changeset", "apply", db_s, "--id", &cs_id, "--bound"]);
    assert!(ok, "changeset apply --bound failed: {err}");
    let app: Value = serde_json::from_str(&app_out).unwrap();
    assert_eq!(app["applied"], true);
    let post_rev = app["new_target_rev_id"].as_str().unwrap().to_string();

    // 4. `restore --rev <init_rev> --expect-head <stale>` fails CAS; with `<post_rev>` succeeds!
    let (ok_stale, _, _) = run_cli(&[
        "restore",
        db_s,
        "--rev",
        &init_rev,
        "--expect-head",
        &init_rev,
    ]);
    assert!(!ok_stale, "stale --expect-head CAS fence MUST fail");

    let (ok, rest_out, err) = run_cli(&[
        "restore",
        db_s,
        "--rev",
        &init_rev,
        "--expect-head",
        &post_rev,
    ]);
    assert!(ok, "fenced restore failed: {err}");
    let rest: Value = serde_json::from_str(&rest_out).unwrap();
    assert_eq!(rest["restored_from_rev_id"], init_rev);
    assert!(rest["pre_restore_rev"]["rev_id"].as_str().is_some());

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn cli_litestream_coexistence_sandbox_sql_and_compare_parity() {
    let dir = std::env::temp_dir().join(format!(
        "lb-litestream-sandbox-compare-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let db_a = dir.join("live.sqlite3");
    let db_b = dir.join("replica.sqlite3");
    let db_a_s = db_a.to_str().unwrap();
    let db_b_s = db_b.to_str().unwrap();

    // Seed two DBs with identical user data + different Litestream/LiteBucket internal tables.
    for (idx, p) in [&db_a, &db_b].iter().enumerate() {
        let conn = Connection::open(p).unwrap();
        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             CREATE TABLE customers (id INTEGER PRIMARY KEY, name TEXT NOT NULL, email TEXT NOT NULL);
             CREATE TABLE _litestream_seq (id INTEGER PRIMARY KEY, seq INTEGER);
             CREATE TABLE _litestream_lock (id INTEGER);
             CREATE TABLE _litestream_verification (id INTEGER PRIMARY KEY, uuid BLOB);
             INSERT INTO customers VALUES (1, 'Acme', 'old@acme.test'), (2, 'Beta', 'b@beta.test');",
        )
        .unwrap();
        conn.execute(
            "INSERT INTO _litestream_seq VALUES (1, ?1);",
            [100 + idx as i64 * 77],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO _litestream_verification VALUES (1, ?1);",
            [vec![idx as u8; 16]],
        )
        .unwrap();
    }

    // 1. `compare` ignores `_litestream_seq` / `_litestream_lock` and reports identical=true (exit 0).
    let (ok, cmp_out, err) = run_cli(&["compare", db_a_s, db_b_s, "--rows"]);
    assert!(ok, "compare should succeed on equal user tables: {err}\n{cmp_out}");
    let cmp_json: Value = serde_json::from_str(&cmp_out).unwrap();
    assert_eq!(cmp_json["identical"], true);
    assert!(cmp_json["changed_tables"].as_array().unwrap().is_empty());

    // An index that only one of them has is a difference.
    let other = Connection::open(&db_b).unwrap();
    other.execute_batch("CREATE INDEX only_here ON customers (id)").unwrap();
    let (ok, cmp_out, _) = run_cli(&["compare", db_a_s, db_b_s]);
    let cmp_json: Value = serde_json::from_str(&cmp_out).unwrap();
    assert!(!ok && cmp_json["identical"] == false, "{cmp_out}");
    assert_eq!(cmp_json["schema_changes"], serde_json::json!(["CREATE INDEX only_here ON customers (id);"]));
    other.execute_batch("DROP INDEX only_here").unwrap();
    drop(other);

    // 2. Init + branch + hold a persistent Litestream-like WAL read-mark on `live.sqlite3`.
    let (ok, _, err) = run_cli(&["init", db_a_s]);
    assert!(ok, "init failed: {err}");
    let (ok, _, err) = run_cli(&["branch", db_a_s, "--to", "sql-fix"]);
    assert!(ok, "branch failed: {err}");

    let wal_reader = Connection::open(&db_a).unwrap();
    wal_reader.execute_batch("BEGIN DEFERRED; SELECT COUNT(*) FROM customers;").unwrap();
    {
        let writer = Connection::open(&db_a).unwrap();
        writer
            .execute("UPDATE _litestream_seq SET seq = 999 WHERE id = 1;", [])
            .unwrap();
    }
    let wal_path = dir.join("live.sqlite3-wal");
    let wal_size_before = std::fs::metadata(&wal_path).map(|m| m.len()).unwrap_or(0);
    assert!(wal_size_before > 0, "expected non-empty live WAL before diff");

    // 3. Sandboxed branch SQL: refuses `main`, refuses `ATTACH`, refuses `_litestream_seq`,
    //    rolls back multi-statement failures atomically, and succeeds cleanly on allowed DML!
    let (ok_main, _, _) = run_cli(&[
        "sql",
        db_a_s,
        "--rw",
        "--sandbox",
        "UPDATE customers SET email = 'bad@acme.test' WHERE id = 1;",
    ]);
    assert!(!ok_main, "--sandbox MUST refuse running on live main");

    let (ok_attach, _, _) = run_cli(&[
        "sql",
        db_a_s,
        "--branch",
        "sql-fix",
        "--rw",
        "--sandbox",
        "ATTACH DATABASE ':memory:' AS leak;",
    ]);
    assert!(!ok_attach, "--sandbox MUST block ATTACH DATABASE");

    let (ok_ls, _, _) = run_cli(&[
        "sql",
        db_a_s,
        "--branch",
        "sql-fix",
        "--rw",
        "--sandbox",
        "UPDATE _litestream_seq SET seq = 1 WHERE id = 1;",
    ]);
    assert!(!ok_ls, "--sandbox MUST block writing _litestream_seq");

    let (ok_atomic_fail, _, _) = run_cli(&[
        "sql",
        db_a_s,
        "--branch",
        "sql-fix",
        "--rw",
        "--sandbox",
        "UPDATE customers SET email = 'partial@acme.test' WHERE id = 1; UPDATE missing_table SET x = 1;",
    ]);
    assert!(!ok_atomic_fail, "multi-statement error must fail and roll back");

    let sql_file = dir.join("fix.sql");
    std::fs::write(
        &sql_file,
        "UPDATE customers SET email = 'fixed@acme.test' WHERE id = 1;\nUPDATE customers SET name = 'Beta Co' WHERE id = 2;\n",
    )
    .unwrap();
    let (ok, sql_out, err) = run_cli(&[
        "sql",
        db_a_s,
        "--branch",
        "sql-fix",
        "--rw",
        "--sandbox",
        "--allow-table",
        "customers",
        "--sql-file",
        sql_file.to_str().unwrap(),
    ]);
    assert!(ok, "sandboxed --sql-file failed: {err}");
    let sql_json: Value = serde_json::from_str(&sql_out).unwrap();
    assert_eq!(sql_json["mode"], "local-sandbox");
    assert_eq!(sql_json["rows_affected"], 2);

    // 4. `diff --from main --to sql-fix` MUST NOT truncate live WAL and MUST ignore `_litestream_seq`!
    let (ok, diff_out, err) = run_cli(&["diff", db_a_s, "--from", "main", "--to", "sql-fix", "--rows"]);
    assert!(ok, "diff failed: {err}");
    let wal_size_after = std::fs::metadata(&wal_path).map(|m| m.len()).unwrap_or(0);
    assert_eq!(
        wal_size_after, wal_size_before,
        "diff MUST NOT truncate or modify live main WAL"
    );
    let diff_json: Value = serde_json::from_str(&diff_out).unwrap();
    let changed_names: Vec<&str> = diff_json["changed_tables"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["table"].as_str().unwrap())
        .collect();
    assert_eq!(changed_names, vec!["customers"]);
    drop(wal_reader);

    // 5. After applying changeset to `db_a`, `compare db_a db_b` detects divergence (exit non-zero).
    let (ok, cs_out, err) = run_cli(&[
        "changeset",
        "create",
        db_a_s,
        "--from",
        "sql-fix",
        "--to",
        "main",
        "--mode",
        "exact",
    ]);
    assert!(ok, "changeset create failed: {err}");
    let cs_id = serde_json::from_str::<Value>(&cs_out).unwrap()["id"]
        .as_str()
        .unwrap()
        .to_string();
    let (ok, applied, err) = run_cli(&["changeset", "apply", db_a_s, "--id", &cs_id, "--bound", "--no-copy"]);
    assert!(ok, "changeset apply failed: {err}");
    let applied: Value = serde_json::from_str(&applied).unwrap();
    assert_eq!((&applied["applied"], &applied["new_target_rev_id"]), (&Value::Bool(true), &Value::Null));

    let (ok_div, cmp_div_out, _) = run_cli(&["compare", db_a_s, db_b_s, "--rows"]);
    assert!(!ok_div, "compare MUST exit non-zero on diverged DBs");
    let cmp_div: Value = serde_json::from_str(&cmp_div_out).unwrap();
    assert_eq!(cmp_div["identical"], false);
    assert_eq!(cmp_div["changed_tables"][0]["table"], "customers");

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn live_main_snapshots_never_block_writers_or_truncate_wal_under_litestream_reader() {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    };
    use std::time::Duration;

    let dir = std::env::temp_dir().join(format!(
        "lb-live-wal-lockfree-{}",
        uuid::Uuid::new_v4().simple()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let live_db = dir.join("live.sqlite3");
    let live_s = live_db.to_str().unwrap().to_string();

    {
        let c = Connection::open(&live_db).unwrap();
        c.execute_batch(
            "PRAGMA journal_mode = WAL;
             CREATE TABLE events (id INTEGER PRIMARY KEY AUTOINCREMENT, note TEXT NOT NULL);
             CREATE TABLE customers (id INTEGER PRIMARY KEY, name TEXT NOT NULL);
             INSERT INTO customers VALUES (1, 'Acme');
             INSERT INTO events (note) VALUES ('seed');",
        )
        .unwrap();
    }

    // Hold a persistent WAL read-mark simulating Litestream's active replication reader.
    let litestream_reader = Connection::open(&live_db).unwrap();
    litestream_reader
        .execute_batch("BEGIN DEFERRED; SELECT COUNT(*) FROM events;")
        .unwrap();

    // Write additional WAL frames so live.sqlite3-wal is guaranteed non-empty.
    {
        let c = Connection::open(&live_db).unwrap();
        c.execute("INSERT INTO events (note) VALUES ('wal-frame-1');", [])
            .unwrap();
    }
    let wal_path = dir.join("live.sqlite3-wal");
    let initial_wal_len = std::fs::metadata(&wal_path).map(|m| m.len()).unwrap_or(0);
    assert!(initial_wal_len > 0, "expected non-empty WAL before lifecycle");

    // Hammer live.sqlite3 with concurrent writers under a strict 500ms busy_timeout.
    // Previously, `capture_consistent_snapshot` ran `PRAGMA wal_checkpoint(TRUNCATE)` with
    // a 10s busy_timeout on live `main`, holding WAL_WRITE_LOCK for 10s while waiting on
    // `litestream_reader` and causing every concurrent writer to fail with SQLITE_BUSY.
    let stop = Arc::new(AtomicBool::new(false));
    let busy_errors = Arc::new(AtomicUsize::new(0));
    let commits = Arc::new(AtomicUsize::new(0));

    let stop_w = Arc::clone(&stop);
    let busy_w = Arc::clone(&busy_errors);
    let commits_w = Arc::clone(&commits);
    let live_db_w = live_db.clone();
    let writer_thread = std::thread::spawn(move || {
        let w = Connection::open(&live_db_w).unwrap();
        w.busy_timeout(Duration::from_millis(500)).unwrap();
        let mut i = 0usize;
        while !stop_w.load(Ordering::Relaxed) {
            i += 1;
            let res = (|| -> rusqlite::Result<()> {
                w.execute_batch("BEGIN IMMEDIATE;")?;
                w.execute("INSERT INTO events (note) VALUES (?1);", [format!("w-{i}")])?;
                w.execute_batch("COMMIT;")?;
                Ok(())
            })();
            match res {
                Ok(()) => {
                    commits_w.fetch_add(1, Ordering::Relaxed);
                }
                Err(_) => {
                    let _ = w.execute_batch("ROLLBACK;");
                    busy_w.fetch_add(1, Ordering::Relaxed);
                }
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    });

    let (ok, _, err) = run_cli(&["init", &live_s]);
    assert!(ok, "init failed: {err}");

    let (ok, _, err) = run_cli(&["checkpoint", &live_s, "--name", "c1"]);
    assert!(ok, "checkpoint failed: {err}");

    let (ok, _, err) = run_cli(&["branch", &live_s, "--to", "fix-cust"]);
    assert!(ok, "branch failed: {err}");

    let (ok, _, err) = run_cli(&[
        "sql",
        &live_s,
        "--branch",
        "fix-cust",
        "--rw",
        "--sandbox",
        "UPDATE customers SET name = 'Acme Updated' WHERE id = 1;",
    ]);
    assert!(ok, "sandbox sql failed: {err}");

    let (ok, _, err) = run_cli(&["diff", &live_s, "--from", "main", "--to", "fix-cust", "--rows"]);
    assert!(ok, "diff failed: {err}");

    let (ok, cs_out, err) = run_cli(&[
        "changeset",
        "create",
        &live_s,
        "--from",
        "fix-cust",
        "--to",
        "main",
        "--mode",
        "reconcile",
    ]);
    assert!(ok, "changeset create failed: {err}");
    let cs_id = serde_json::from_str::<Value>(&cs_out).unwrap()["id"]
        .as_str()
        .unwrap()
        .to_string();

    let (ok, val_out, err) = run_cli(&["changeset", "validate", &live_s, "--id", &cs_id]);
    assert!(ok, "changeset validate failed: {err}\n{val_out}");

    let (ok, _, err) = run_cli(&["verify", &live_s, "--target", "main"]);
    assert!(ok, "verify failed: {err}");

    stop.store(true, Ordering::Relaxed);
    writer_thread.join().unwrap();

    let wal_len_after_busy = std::fs::metadata(&wal_path).map(|m| m.len()).unwrap_or(0);
    assert!(
        wal_len_after_busy >= initial_wal_len,
        "live WAL must not be truncated while Litestream reader is active"
    );
    assert_eq!(
        busy_errors.load(Ordering::Relaxed),
        0,
        "live snapshot lifecycle must NEVER starve concurrent writers with SQLITE_BUSY"
    );
    assert!(
        commits.load(Ordering::Relaxed) > 0,
        "concurrent writer should have committed rows during snapshot lifecycle"
    );

    // Even AFTER the Litestream reader releases its read-mark (keeping an idle,
    // non-transactional connection open so SQLite does not auto-delete `-wal` on
    // last-connection close), snapshot commands on live `main` must still NEVER
    // run `PRAGMA wal_checkpoint(TRUNCATE)`.
    let idle_keeper = Connection::open(&live_db).unwrap();
    idle_keeper
        .execute_batch("PRAGMA wal_autocheckpoint = 0;")
        .unwrap();
    drop(litestream_reader);
    idle_keeper
        .execute("INSERT INTO events (note) VALUES ('idle-wal-frame');", [])
        .unwrap();
    let wal_before_idle_ckpt = std::fs::metadata(&wal_path).map(|m| m.len()).unwrap_or(0);
    assert!(wal_before_idle_ckpt > 0);

    let (ok, _, err) = run_cli(&["checkpoint", &live_s, "--name", "c2"]);
    assert!(ok, "idle checkpoint failed: {err}");
    let (ok, _, err) = run_cli(&["changeset", "validate", &live_s, "--id", &cs_id]);
    assert!(ok, "idle validate failed: {err}");
    let (ok, _, err) = run_cli(&["verify", &live_s, "--target", "main"]);
    assert!(ok, "idle verify failed: {err}");

    let wal_after_idle_ckpt = std::fs::metadata(&wal_path).map(|m| m.len()).unwrap_or(0);
    assert_eq!(
        wal_after_idle_ckpt, wal_before_idle_ckpt,
        "snapshots on live main must NEVER run PRAGMA wal_checkpoint(TRUNCATE)"
    );
    drop(idle_keeper);

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn cli_sql_rw_never_creates_a_branch_but_still_creates_a_new_database() {
    let dir = std::env::temp_dir().join(format!("litebucket-cli-rw-{}", uuid::Uuid::new_v4().simple()));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("app.sqlite3");
    let db_s = db.to_str().unwrap();

    // A plain path may be a new database.
    let (ok, _, err) = run_cli(&["sql", db_s, "--rw", "CREATE TABLE t (id INTEGER PRIMARY KEY)"]);
    assert!(ok, "a new plain path must still be created: {err}");
    assert!(run_cli(&["init", db_s]).0);

    let (ok, out, err) = run_cli(&["branch", db_s, "--to", "work"]);
    assert!(ok, "branch failed: {err}");
    let file = dir.join(".litebucket/app.sqlite3/branches/work.sqlite3");
    assert!(file.exists(), "{out}");
    let insert = ["sql", db_s, "--branch", "work", "--rw", "INSERT INTO t VALUES (1)"];
    let (ok, _, err) = run_cli(&insert);
    assert!(ok, "sql --rw on a branch failed: {err}");

    // The branch loses its file after the catalog was read.
    std::fs::remove_file(&file).unwrap();
    for sandbox in [false, true] {
        let mut args = vec!["sql", db_s, "--branch", "work", "--rw", "CREATE TABLE lost (id INTEGER)"];
        if sandbox {
            args.insert(5, "--sandbox");
        }
        let (ok, _, _) = run_cli(&args);
        assert!(!ok && !file.exists(), "sandbox={sandbox}: an empty branch was created");
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// Both sides have run a migration, and a row differs in the new column. Somebody types what stands on stderr, with a key that needs quotes.
#[test]
fn what_a_refusal_after_a_migration_says_can_be_typed() {
    let dir = std::env::temp_dir().join(format!("lb-after-migration-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    // The name of the table begins with a space, and the key is full of quotes.
    const KEY: &str = r#"it''s = "1" $HOME"#;
    for command in ["merge", "pr", "changeset"] {
        for (all, value) in [(false, "branch"), (true, "branch"), (false, "target")] {
            let db = dir.join(format!("{command}-{all}-{value}.sqlite3"));
            let db_s = db.to_str().unwrap();
            let sql = |path: &str, sql: &str| Connection::open(path).unwrap().execute_batch(sql).unwrap();
            sql(db_s, &format!("CREATE TABLE \" t\" (id TEXT PRIMARY KEY, a TEXT); INSERT INTO \" t\" VALUES ('{KEY}', 'a'), ('2', 'b')"));
            let run = |args: &[&str]| {
                let (ok, out, err) = run_cli(args);
                (ok, serde_json::from_str::<Value>(&out).unwrap_or(Value::Null), err)
            };
            assert!(run(&["init", db_s]).0);
            let (_, branch, err) = run(&["branch", db_s, "--to", "work"]);
            let work = branch["path"].as_str().unwrap_or_else(|| panic!("{err}"));
            sql(work, r#"ALTER TABLE " t" ADD COLUMN x TEXT; UPDATE " t" SET x = 'branch'"#);
            sql(db_s, r#"ALTER TABLE " t" ADD COLUMN x TEXT; UPDATE " t" SET x = 'target'"#);

            // Merges, with more options at the end. `None`: refused, with what stands on stderr.
            let merge = |more: &str| -> Option<String> {
                let first = match command {
                    "merge" => format!("merge '{db_s}' --from work"),
                    "pr" => {
                        let (_, pr, err) = run(&["pr", "create", db_s, "--from", "work", "--title", "t"]);
                        format!("pr merge '{db_s}' --id {}", pr["id"].as_str().unwrap_or_else(|| panic!("{err}")))
                    }
                    _ => format!("changeset create '{db_s}' --from work"),
                };
                let typed = |line: &str| Command::new("sh").arg("-c").arg(format!("'{}' {line}", env!("CARGO_BIN_EXE_litebucket"))).output().unwrap();
                let mut out = typed(&format!("{first} {more}"));
                if command == "changeset" {
                    let id = serde_json::from_slice::<Value>(&out.stdout).unwrap()["id"].as_str().unwrap().to_string();
                    out = typed(&format!("changeset apply '{db_s}' --id {id} --bound"));
                }
                (!out.status.success()).then(|| String::from_utf8(out.stderr).unwrap())
            };
            let said = merge("").unwrap();
            assert!(said.contains("[litebucket] nobody knows which side has changed  t:{") && said.contains(" and 1 more, because both sides ran a migration."), "{said}");
            assert!(said.contains("create the changeset again") == (command == "changeset"), "{said}");
            let advice = if all { said.split(" For all: ").nth(1) } else { said.split("For this row: ").nth(1).unwrap().split(" For all: ").next() };
            let advice = advice.unwrap().trim().replace("branch-wins", &format!("{value}-wins"));
            let mut typed = advice.clone();
            if !all {
                // One row is decided, and the next refusal is about the other one.
                let said = merge(&typed).unwrap();
                assert!(!said.contains(" more, because"), "{said}");
                typed += &format!(" {}", said.split("For this row: ").nth(1).unwrap().split(" For all: ").next().unwrap().replace("branch-wins", &format!("{value}-wins")));
            }
            assert_eq!(merge(&typed), None, "{command}: {typed}");
            let there: String = Connection::open(&db).unwrap().query_row(r#"SELECT group_concat(x) FROM " t""#, [], |r| r.get(0)).unwrap();
            assert_eq!(there, format!("{value},{value}"), "{command}: {typed}");
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// Somebody looks at the catalog where the live database isn't. Nobody knows then whether the change is live, but all the rest is there.
#[test]
fn a_changeset_whose_live_database_is_gone() {
    let dir = std::env::temp_dir().join(format!("lb-gone-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("app.sqlite3");
    let db_s = db.to_str().unwrap();
    let run = |args: &[&str]| {
        let out = Command::new(env!("CARGO_BIN_EXE_litebucket")).args(args).output().unwrap();
        (out.status.code().unwrap(), serde_json::from_slice::<Value>(&out.stdout).unwrap_or(Value::Null), String::from_utf8_lossy(&out.stderr).into_owned())
    };
    Connection::open(&db).unwrap().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, x TEXT); INSERT INTO t VALUES (1, 'a')").unwrap();
    run(&["init", db_s]);
    let mut ids = Vec::new();
    for name in ["one", "two", "three"] {
        let branch = run(&["branch", db_s, "--to", name]).1;
        Connection::open(branch["path"].as_str().unwrap()).unwrap().execute("UPDATE t SET x = ?1", [name]).unwrap();
        ids.push(run(&["changeset", "create", db_s, "--from", name]).1["id"].as_str().unwrap().to_string());
    }
    assert!(run(&["changeset", "apply", db_s, "--id", &ids[0], "--bound"]).1["applied"].as_bool().unwrap());
    let known = run(&["changeset", "inspect", db_s, "--id", &ids[1]]);
    assert_eq!((known.0, known.1["status"].as_str(), known.2.as_str()), (0, Some("open"), ""));
    let order = |list: &Value| list.as_array().unwrap().iter().map(|c| c["id"].as_str().unwrap().to_string()).collect::<Vec<_>>();
    let before = order(&run(&["changeset", "list", db_s]).1);

    // An `apply` that was killed before the change went live. Nothing makes it live but another one, and that's what a person has to know.
    let catalog = |status: &str| Connection::open(dir.join(".litebucket/app.sqlite3/catalog.sqlite3")).unwrap().execute("UPDATE changesets SET status = ?1 WHERE id = ?2", [status, &ids[1]]).unwrap();
    catalog("applying");
    let (code, rec, said) = run(&["changeset", "inspect", db_s, "--id", &ids[1]]);
    assert_eq!((code, rec["status"].as_str()), (0, Some("applying")));
    assert!(said.contains("Run `changeset apply` again to make it live") && said.contains("it can't go live by itself"), "{said}");
    catalog("open");

    std::fs::rename(&db, dir.join("away")).unwrap();
    let (code, mut rec, said) = run(&["changeset", "inspect", db_s, "--id", &ids[1]]);
    assert_eq!((code, rec["status"].as_str()), (3, Some("unknown")), "{said}");
    assert!(said.starts_with("error: nobody knows") && said.contains("app.sqlite3' is missing") && !said.contains("s3 error") && said.contains("before you discard it or propose it again"), "{said}");
    // All the rest is as before.
    for field in ["status", "status_from"] {
        rec[field] = known.1[field].clone();
    }
    assert_eq!(rec, known.1);
    assert_eq!(run(&["changeset", "inspect", db_s, "--id", &ids[0]]).0, 0, "what the catalog knows needs no question");

    let (code, all, said) = run(&["changeset", "list", db_s]);
    assert_eq!((code, order(&all), said.as_str()), (0, before, ""));
    assert_eq!(all.as_array().unwrap().iter().map(|c| c["status"].as_str().unwrap()).collect::<Vec<_>>(), ["unknown", "unknown", "applied"]);
    for (filter, there) in [("open", 0), ("applied", 1), ("unknown", 2)] {
        let (code, list, said) = run(&["changeset", "list", db_s, "--status", filter]);
        assert_eq!((code, list.as_array().unwrap().len()), (0, there), "{filter}");
        assert_eq!(said.matches("isn't in this list").count(), if filter == "unknown" { 0 } else { 2 }, "{filter}: {said}");
    }

    // Close one: not while nobody knows, and not the one that is live.
    let close = |id: &str| run_cli(&["changeset", "close", db_s, "--id", id]);
    assert!(!close(&ids[1]).0);
    std::fs::rename(dir.join("away"), &db).unwrap();
    assert!(!close(&ids[0]).0);
    let (ok, closed, said) = close(&ids[1]);
    assert!(ok && closed.contains("\"status\": \"closed\"") && said.contains("Not removed: rev-"), "{closed}{said}");
    assert!(!run_cli(&["changeset", "apply", db_s, "--id", &ids[1], "--bound"]).0);
    let _ = std::fs::remove_dir_all(&dir);
}

/// `changeset apply` or `pr merge` is killed with `kill -9` while it writes its copy of the database. The change is live by then, and everybody
/// who asks is told so. Whoever comes next, by the same way or by the other one, does nothing twice.
#[cfg(unix)]
#[test]
fn a_change_that_went_live_before_a_kill_is_never_done_twice() {
    let dir = std::env::temp_dir().join(format!("lb-killed-apply-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let mut name = 0;
    for (first, then) in [("apply", "apply"), ("apply", "merge"), ("merge", "apply"), ("merge", "merge")] {
        let mut hit = 0;
        for _ in 0..20 {
            name += 1;
            let db = dir.join(format!("{name}.sqlite3"));
            let db_s = db.to_str().unwrap();
            let sql = |path: &str, sql: &str| Connection::open(path).unwrap().execute_batch(sql).unwrap();
            sql(db_s, "PRAGMA journal_mode = WAL; CREATE TABLE items (id INTEGER PRIMARY KEY, stock INTEGER, pad BLOB);
                WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 10000) INSERT INTO items SELECT i, 10, randomblob(3000) FROM s");
            let run = |args: &[&str]| {
                let (ok, out, err) = run_cli(args);
                assert!(ok, "{args:?}: {err}");
                serde_json::from_str::<Value>(&out).unwrap()
            };
            run(&["init", db_s]);
            let branch = run(&["branch", db_s, "--to", "work"]);
            sql(branch["path"].as_str().unwrap(), "UPDATE items SET stock = stock - 5 WHERE id = 1");
            let pr = run(&["pr", "create", db_s, "--from", "work", "--title", "less stock"]);
            let (pr, id) = (pr["id"].as_str().unwrap(), pr["changeset_id"].as_str().unwrap());
            let way = |way: &str| if way == "apply" { ["changeset", "apply", db_s, "--id", id].map(str::to_string) } else { ["pr", "merge", db_s, "--id", pr].map(str::to_string) };
            let copies = dir.join(format!(".litebucket/{name}.sqlite3/revisions"));
            let writing = || std::fs::read_dir(&copies).unwrap().any(|f| f.unwrap().file_name().to_str().unwrap().starts_with(".wip-"));

            let mut child = Command::new(env!("CARGO_BIN_EXE_litebucket")).args(way(first)).stdout(std::process::Stdio::null()).spawn().unwrap();
            // The copy of the database comes after the change is live. `pr merge` also makes one of the branch before that, so the file alone says nothing.
            let looks = Connection::open(&db).unwrap();
            let live = || looks.query_row("SELECT count(*) FROM _litebucket_applied_changesets", [], |r| r.get::<_, i64>(0)).is_ok_and(|n| n > 0);
            while !(live() && writing()) && child.try_wait().unwrap().is_none() {
                std::thread::sleep(std::time::Duration::from_micros(200));
            }
            drop(looks);
            // While it's still running, the change is live, too.
            let meanwhile = run(&["changeset", "inspect", db_s, "--id", id]);
            assert_eq!(meanwhile["status"], "applied", "{first}: {meanwhile}");
            child.kill().unwrap();
            let killed = !child.wait().unwrap().success();

            let inspected = run(&["changeset", "inspect", db_s, "--id", id]);
            assert_eq!(inspected["status"], "applied", "{first}");
            for (list, status, count) in [("changeset", "applied", 1), ("changeset", "open", 0), ("pr", "merged", 1), ("pr", "open", 0)] {
                assert_eq!(run(&[list, "list", db_s, "--status", status]).as_array().unwrap().len(), count, "{first}: {list} {status}");
            }
            let stock = || Connection::open(&db).unwrap().query_row("SELECT stock FROM items WHERE id = 1", [], |r| r.get::<_, i64>(0)).unwrap();
            assert_eq!(stock(), 5);
            if killed && inspected["status_from"] == "live database" {
                hit += 1;
                // The shop has filled it up since.
                sql(db_s, "UPDATE items SET stock = 10 WHERE id = 1");
                let again = run(&way(then).each_ref().map(String::as_str));
                assert_eq!((again["applied"].as_bool(), again["mode"].as_str(), stock()), (Some(true), Some("idempotent_recovered"), 10), "first {first}, then {then}");
                assert_eq!(run(&["changeset", "inspect", db_s, "--id", id])["status_from"], "catalog");
                assert_eq!(run(&["pr", "list", db_s])[0]["status_from"], "catalog");
            }
            for file in [db_s.to_string(), format!("{db_s}-wal"), format!("{db_s}-shm")] {
                let _ = std::fs::remove_file(file);
            }
            let _ = std::fs::remove_dir_all(dir.join(format!(".litebucket/{name}.sqlite3")));
            if hit == 2 {
                break;
            }
        }
        assert_eq!(hit, 2, "first {first}, then {then}: never killed at the right moment");
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// A migration ran between the branch and its merge. `revert` can't take that back, and what it says instead works as it is, typed in a new shell.
#[test]
fn a_merge_across_a_migration_can_be_taken_back_as_it_says() {
    for way in ["merge", "changeset", "the branch has run the same migration"] {
        let dir = std::env::temp_dir().join(format!("it's across {}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let db = dir.join("app.sqlite3");
        let exec = |path: &str, sql: &str| Connection::open(path).unwrap().execute_batch(sql).unwrap();
        exec(db.to_str().unwrap(), "CREATE TABLE items (id INTEGER PRIMARY KEY, stock INTEGER); INSERT INTO items VALUES (1, 10), (2, 20);");
        let typed = |line: &str| {
            let programs = std::path::Path::new(env!("CARGO_BIN_EXE_litebucket")).parent().unwrap();
            let out = Command::new("sh").args(["-c", line]).current_dir("/").env_clear().env("PATH", format!("{}:/usr/bin:/bin", programs.display())).output().unwrap();
            (out.status.code().unwrap(), serde_json::from_slice::<Value>(&out.stdout).unwrap_or_default(), String::from_utf8(out.stderr).unwrap())
        };
        let quoted = litebucket_vfs::in_quotes(db.to_str().unwrap());
        assert_eq!(typed(&format!("litebucket init {quoted}")).0, 0);
        let work = typed(&format!("litebucket branch {quoted} --to work")).1["path"].as_str().unwrap().to_string();
        let own = way.starts_with("the branch");
        const MIGRATION: &str = "ALTER TABLE items ADD COLUMN tier TEXT DEFAULT 'gold'";
        exec(&work, &format!("{}; DELETE FROM items WHERE id = 2", if own { MIGRATION } else { "" }));
        let run = if way == "changeset" {
            let made = typed(&format!("litebucket changeset create {quoted} --from work")).1;
            format!("litebucket changeset apply {quoted} --id {}", made["id"].as_str().unwrap())
        } else {
            format!("litebucket merge {quoted} --from work --on-conflict {}", if own { "branch-wins" } else { "fail" })
        };
        exec(db.to_str().unwrap(), MIGRATION);
        let (code, merged, said) = typed(&run);
        assert!(code == 0 && merged["applied"] == true, "{way}: {merged} {said}");

        let of = |report: &Value, name: &str| report[name].as_str().unwrap().to_string();
        let (code, _, said) = typed(&format!("litebucket revert {quoted} --from-rev {} --to-rev {}", of(&merged, "base_rev_id"), of(&merged, "new_target_rev_id")));
        assert_ne!(code, 0, "{way}: {said}");
        let command = |start: &str| said.lines().rev().find_map(|line| Some(line[line.find(start)?..].to_string()));
        if own {
            assert_eq!(command("litebucket revert"), None, "it would end in the same way: {said}");
        } else {
            let mut revert = command("litebucket revert").unwrap();
            if way == "merge" {
                revert = revert.replace("<rev_id>", &of(&typed(&command("litebucket checkpoint").unwrap()).1, "rev_id"));
            }
            let (code, _, said) = typed(&revert);
            assert_eq!(code, 0, "{way}: {revert}: {said}");
            let rows: String = Connection::open(&db).unwrap().query_row("SELECT group_concat(id || ' ' || stock || ' ' || tier) FROM items", [], |r| r.get(0)).unwrap();
            assert_eq!(rows, "1 10 gold,2 20 gold", "{way}");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// The copy after a change takes most of the time, and somebody may end the command while it's written. So stderr says before it that the change is live,
/// and how to ask. Here the copy fails: a line that came after it would be missing.
#[test]
fn a_command_says_that_its_change_is_live_before_it_copies() {
    for (way, copies) in [("apply", true), ("apply", false), ("pr merge", true), ("merge", true), ("revert", true)] {
        let dir = std::env::temp_dir().join(format!("it's live {}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let db = dir.join("app.sqlite3");
        Connection::open(&db).unwrap().execute_batch("CREATE TABLE items (id INTEGER PRIMARY KEY, stock INTEGER); INSERT INTO items VALUES (1, 10);").unwrap();
        let typed = |line: &str| {
            let programs = std::path::Path::new(env!("CARGO_BIN_EXE_litebucket")).parent().unwrap();
            let out = Command::new("sh").args(["-c", line]).current_dir("/").env_clear().env("PATH", format!("{}:/usr/bin:/bin", programs.display())).output().unwrap();
            (out.status.success(), serde_json::from_slice::<Value>(&out.stdout).unwrap_or_default(), String::from_utf8(out.stderr).unwrap())
        };
        let done = |line: &str| {
            let (ok, answer, said) = typed(line);
            assert!(ok, "{way}: {line}: {said}");
            (answer, said)
        };
        let quoted = litebucket_vfs::in_quotes(db.to_str().unwrap());
        done(&format!("litebucket init {quoted}"));
        let work = done(&format!("litebucket branch {quoted} --to work")).0["path"].as_str().unwrap().to_string();
        Connection::open(work).unwrap().execute_batch("UPDATE items SET stock = 5").unwrap();
        let pr = done(&format!("litebucket pr create {quoted} --from work --title 'less stock'")).0;
        let id = pr["changeset_id"].as_str().unwrap();
        let mut command = match way {
            "apply" => format!("litebucket changeset apply {quoted} --id {id}"),
            "pr merge" => format!("litebucket pr merge {quoted} --id {}", pr["id"].as_str().unwrap()),
            _ => format!("litebucket merge {quoted} --from work"),
        };
        if way == "revert" {
            let change = done(&format!("litebucket changeset inspect {quoted} --id {id}")).0;
            let live = done(&command).1;
            assert!(live.contains("It's live in 'main'"), "{live}");
            command = format!("litebucket revert {quoted} --from-rev {} --to-rev {}", change["base_rev_id"].as_str().unwrap(), change["source_rev_id"].as_str().unwrap());
        }
        let counted = || {
            let (plan, said) = done(&format!("{command} --dry-run"));
            assert!(!said.contains("It's live in"), "{way}: {said}");
            ["rows_inserted", "rows_updated", "rows_deleted"].map(|rows| plan[rows].as_u64().unwrap())
        };
        assert_eq!(counted(), [0, 1, 0], "{way}");

        let full = "CREATE TRIGGER full BEFORE INSERT ON revisions BEGIN SELECT RAISE(ABORT, 'no room'); END";
        Connection::open(dir.join(".litebucket/app.sqlite3/catalog.sqlite3")).unwrap().execute_batch(full).unwrap();
        let (ok, _, said) = typed(&format!("{command}{}", if copies { "" } else { " --no-copy" }));
        assert_eq!((ok, said.contains("no room")), (!copies, copies), "{way}: {said}");
        let line = said.lines().find(|line| line.contains("It's live in 'main'")).unwrap_or_else(|| panic!("{way}: {said}"));
        assert_eq!(line.contains("Only the copy of the database after it is still being written"), copies, "{way}: {line}");
        let stock: i64 = Connection::open(&db).unwrap().query_row("SELECT stock FROM items", [], |r| r.get(0)).unwrap();
        assert_eq!(stock, if way == "revert" { 10 } else { 5 }, "{way}");
        match line.split_once("Ask at any time: ") {
            Some((_, ask)) => assert_eq!(done(ask).0["status"], "applied", "{ask}"),
            None => assert_eq!(counted(), [0, 0, 0], "{way}: {line}"),
        }
        assert_eq!(line.contains("Ask at any time: "), way == "apply" || way == "pr merge", "{line}");
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// `gc-branches` deletes the copies that a `revert` needs, once the branch is deleted. It says so, and the dry run names the same changes.
#[test]
fn gc_says_which_live_changes_have_no_way_back_after_it() {
    let dir = std::env::temp_dir().join(format!("way-back-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("app.sqlite3");
    let db_s = db.to_str().unwrap();
    Connection::open(&db).unwrap().execute_batch("CREATE TABLE items (id INTEGER PRIMARY KEY, stock INTEGER); INSERT INTO items VALUES (1, 10), (2, 10), (3, 10), (4, 10);").unwrap();
    let run = |args: &[&str]| {
        let (ok, out, err) = run_cli(args);
        assert!(ok, "{args:?}: {err}");
        (serde_json::from_str::<Value>(&out).unwrap(), err)
    };
    run(&["init", db_s]);
    let mut changes = Vec::new();
    for (row, name) in [(1, "deleted"), (2, "expired"), (3, "there"), (4, "waits")] {
        let work = run(&["branch", db_s, "--to", name]).0["path"].as_str().unwrap().to_string();
        Connection::open(work).unwrap().execute("UPDATE items SET stock = 5 WHERE id = ?1", [row]).unwrap();
        let change = run(&["changeset", "create", db_s, "--from", name]).0;
        if name != "waits" {
            run(&["changeset", "apply", db_s, "--id", change["id"].as_str().unwrap()]);
        }
        changes.push(change);
    }
    let [deleted, expired, there, waits] = changes.try_into().unwrap();
    let nobody = run(&["gc-branches", db_s, "--dry-run"]);
    assert_eq!((nobody.0["without_a_way_back"].clone(), nobody.1.contains("can take back")), (serde_json::json!([]), false), "{nobody:?}");

    run(&["shred", db_s, "--branch", "deleted", "--yes"]);
    run(&["shred", db_s, "--branch", "waits", "--yes"]);
    let catalog = Connection::open(dir.join(".litebucket/app.sqlite3/catalog.sqlite3")).unwrap();
    catalog.execute("UPDATE branches SET expires_at_ms = 1 WHERE name = 'expired'", []).unwrap();
    // How many copies there are depends on the disk: where it clones files, the first branch begins with the copy that `init` has made.
    let copies = || catalog.query_row("SELECT count(*) FROM revisions", [], |r| r.get::<_, i64>(0)).unwrap();
    let take_back = |change: &Value| run_cli(&["revert", db_s, "--from-rev", change["base_rev_id"].as_str().unwrap(), "--to-rev", change["source_rev_id"].as_str().unwrap(), "--dry-run"]).0;
    assert_eq!([&deleted, &expired, &there].map(take_back), [true; 3]);

    let had = copies();
    let (planned, said) = run(&["gc-branches", db_s, "--dry-run"]);
    assert!(said.contains("After this without --dry-run, nobody can take back 2 change(s) that are live"), "{said}");
    assert_eq!([&deleted, &expired, &there].map(take_back), [true; 3], "a dry run has deleted something");
    let (done, said) = run(&["gc-branches", db_s]);
    assert!(said.contains("Nobody can take back 2 change(s) that are live"), "{said}");
    for (what, names) in [("without_a_way_back", serde_json::json!([deleted["id"], expired["id"]])), ("reclaimed_revisions", (had - copies()).into())] {
        assert_eq!((&planned[what], &done[what]), (&names, &names), "{what}");
    }
    assert_eq!([&deleted, &expired, &there].map(take_back), [false, false, true]);
    run(&["changeset", "apply", db_s, "--id", waits["id"].as_str().unwrap()]);

    // One of the two copies is gone already, so its way back isn't lost only now.
    run(&["shred", db_s, "--branch", "there", "--yes"]);
    catalog.execute("DELETE FROM revisions WHERE rev_id = ?1", [there["source_rev_id"].as_str().unwrap()]).unwrap();
    let had = copies();
    let (done, _) = run(&["gc-branches", db_s]);
    assert_eq!((&done["without_a_way_back"], &done["reclaimed_revisions"]), (&serde_json::json!([waits["id"]]), &(had - copies()).into()));
    drop(catalog);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Somebody reads "failed" because of a time limit, and takes the change back once more. The database knows that it was done, but only a row that somebody has set
/// to the change again since makes a difference: that one stays, unless `--again` says otherwise.
#[test]
fn revert_knows_that_it_was_done() {
    let dir = std::env::temp_dir().join(format!("done-already-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("app.sqlite3");
    let db_s = db.to_str().unwrap();
    let exec = |sql: &str| Connection::open(&db).unwrap().execute_batch(sql).unwrap();
    let text = |sql: &str| Connection::open(&db).unwrap().query_row(sql, [], |r| r.get::<_, String>(0)).unwrap();
    let stock = || text("SELECT group_concat(id || ':' || stock) FROM items");
    let our_tables = || text("SELECT ifnull(group_concat(name), '') FROM sqlite_schema WHERE type = 'table' AND name GLOB '_litebucket_*'");
    exec("CREATE TABLE items (id INTEGER PRIMARY KEY, stock INTEGER); INSERT INTO items VALUES (1, 10), (2, 10), (3, 10);");
    let run = |args: &[&str]| {
        let bin = Command::new(env!("CARGO_BIN_EXE_litebucket")).args(args).output().unwrap();
        (bin.status.code().unwrap(), serde_json::from_slice::<Value>(&bin.stdout).unwrap_or_default(), String::from_utf8(bin.stderr).unwrap())
    };
    let create = |branch: &str, sql: &str| {
        let work = run(&["branch", db_s, "--to", branch]).1["path"].as_str().unwrap().to_string();
        Connection::open(work).unwrap().execute_batch(sql).unwrap();
        run(&["changeset", "create", db_s, "--from", branch]).1
    };
    let apply = |change: &Value| assert_eq!(run(&["changeset", "apply", db_s, "--id", change["id"].as_str().unwrap()]).0, 0);
    let change = |branch: &str, sql: &str| {
        let change = create(branch, sql);
        apply(&change);
        change
    };
    run(&["init", db_s]);
    let first = create("work", "UPDATE items SET stock = 5 WHERE id < 3; INSERT INTO items VALUES (4, 5)");
    let of = |field: &str| first[field].as_str().unwrap();
    let revert = |more: &[&str]| run(&[&["revert", db_s, "--from-rev", of("base_rev_id"), "--to-rev", of("source_rev_id")], more].concat());
    let says = |(code, report, said): (i32, Value, String), mode: &str, wanted: i32, rows: u64, line: &str| {
        let counted: u64 = ["rows_updated", "rows_inserted", "rows_deleted"].iter().map(|n| report[n].as_u64().unwrap()).sum();
        let before = report["reverted_before_at_ms"].as_i64().is_some();
        assert_eq!((code, report["mode"].as_str(), counted, before, said.contains(line)), (wanted, Some(mode), rows, !line.is_empty(), true), "{report} {said}");
        assert_eq!(said.contains("was taken back before, at 20"), before, "{said}");
    };
    let revisions = || run(&["log", db_s, "--limit", "1000"]).1.as_array().unwrap().len();

    // It isn't live yet, so nothing is taken back, and nothing is noted: it can still go live.
    says(revert(&[]), "revert", 0, 0, "");
    assert_eq!((stock().as_str(), our_tables().as_str()), ("1:10,2:10,3:10", ""));
    apply(&first);
    assert_eq!((stock().as_str(), our_tables().as_str()), ("1:5,2:5,3:10,4:5", "_litebucket_applied_changesets"));
    let live = run(&["checkpoint", db_s]).1;
    says(revert(&["--dry-run"]), "dry_run", 0, 3, "");
    assert_eq!(our_tables(), "_litebucket_applied_changesets", "a dry run writes nothing");
    says(revert(&[]), "revert", 0, 3, "");
    assert_eq!((stock().as_str(), our_tables().as_str()), ("1:10,2:10,3:10", "_litebucket_applied_changesets,_litebucket_reverted_changes"));
    assert_eq!(text("SELECT changeset_id FROM _litebucket_reverted_changes"), of("id"));
    assert_eq!(text("SELECT changeset_id FROM _litebucket_applied_changesets"), of("id"), "it went live once");

    // Nobody has touched the rows: nothing is written, not even a copy.
    let had = revisions();
    says(revert(&["--dry-run"]), "dry_run", 0, 0, "There is nothing left to do");
    let again = revert(&[]);
    assert_eq!(again.1["applied"], true);
    says(again, "already_reverted", 0, 0, "There is nothing left to do");
    assert_eq!(revisions(), had);

    // Somebody wants the 5 after all.
    exec("UPDATE items SET stock = 5 WHERE id = 1");
    says(revert(&["--dry-run"]), "dry_run", 0, 1, "somebody has changed 1 of its row(s) again. Without --again, those stay");
    let kept = revert(&[]);
    assert_eq!(kept.1["applied"], false);
    says(kept, "set_again", 2, 1, "somebody has changed 1 of its row(s) again. Without --again, those stay");
    assert_eq!((stock().as_str(), revisions()), ("1:5,2:10,3:10", had));
    let since = || Connection::open(&db).unwrap().query_row("SELECT reverted_at_ms FROM _litebucket_reverted_changes", [], |r| r.get::<_, i64>(0)).unwrap();
    let before = since();
    says(revert(&["--again"]), "revert", 0, 1, "this change was taken back before");
    assert_eq!((stock().as_str(), since() > before), ("1:10,2:10,3:10", true));

    // A conflict stays one, with or without `--again`.
    exec("UPDATE items SET stock = 7 WHERE id = 1; INSERT INTO items VALUES (4, 5)");
    for more in [&[][..], &["--again"]] {
        says(revert(more), "conflict", 2, 1, "this change was taken back before");
    }
    assert_eq!(stock(), "1:7,2:10,3:10,4:5");

    // The new table is ours: no change brings it along or drops it, and no comparison shows it.
    let second = change("more", "UPDATE items SET stock = 1 WHERE id = 3");
    assert_eq!((second["changeset"]["tables"].as_object().map_or(1, |tables| tables.len()), stock().as_str()), (1, "1:7,2:10,3:1,4:5"), "{second}");
    let compared = run(&["diff", db_s, "--from", of("base_rev_id"), "--to", "main", "--tables"]);
    assert!(compared.0 == 0 && !compared.1.to_string().contains("_litebucket_"), "{compared:?}");
    let work = run(&["branch", db_s, "--to", "merged"]).1["path"].as_str().unwrap().to_string();
    Connection::open(work).unwrap().execute_batch("DELETE FROM _litebucket_reverted_changes; UPDATE items SET stock = 2 WHERE id = 3").unwrap();
    assert_eq!(run(&["merge", db_s, "--from", "merged"]).0, 0);
    assert_eq!((stock().as_str(), text("SELECT count(*) || '' FROM _litebucket_reverted_changes").as_str()), ("1:7,2:10,3:2,4:5", "1"));

    // Before the `revert`, there's no note, and the change is live. So it can be taken back. Rails 8.1.3 makes the table from its `schema.rb`, with the columns sorted by name.
    assert_eq!(run(&["restore", db_s, "--rev", live["rev_id"].as_str().unwrap()]).0, 0);
    assert_eq!((stock().as_str(), our_tables().as_str()), ("1:5,2:5,3:10,4:5", "_litebucket_applied_changesets"));
    exec("CREATE TABLE _litebucket_reverted_changes (changeset_id TEXT NOT NULL, from_rev_id TEXT NOT NULL, reverted_at_ms INTEGER NOT NULL, to_rev_id TEXT NOT NULL, PRIMARY KEY (from_rev_id, to_rev_id))");
    says(revert(&[]), "revert", 0, 3, "");
    assert_eq!((stock().as_str(), text("SELECT changeset_id FROM _litebucket_reverted_changes").as_str()), ("1:10,2:10,3:10", of("id")));
    says(revert(&[]), "already_reverted", 0, 0, "There is nothing left to do");
    let _ = std::fs::remove_dir_all(&dir);
}

/// Neither the check of a new copy nor `verify` asks the system for each page by itself.
#[cfg(target_os = "linux")]
#[test]
fn a_check_reads_large_pieces() {
    let dir = std::env::temp_dir().join(format!("large-pieces-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("app.sqlite3");
    let db_s = db.to_str().unwrap();
    Connection::open(&db).unwrap().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, x BLOB); WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 8000) INSERT INTO t SELECT i, zeroblob(1000) FROM n").unwrap();
    // The answer, and how often the command has asked for something to be read: a shell counts what its children did.
    let reads = |args: &[&str]| {
        let line = r#""$0" "$@" && grep syscr: /proc/$$/io >&2"#;
        let out = Command::new("sh").args(["-c", line, env!("CARGO_BIN_EXE_litebucket")]).args(args).output().unwrap();
        let said = String::from_utf8(out.stderr).unwrap();
        let count = said.lines().find_map(|l| l.strip_prefix("syscr: ")?.parse::<u64>().ok()).unwrap_or_else(|| panic!("{said}"));
        (serde_json::from_slice::<Value>(&out.stdout).unwrap(), count)
    };
    reads(&["init", db_s]);
    let pages = std::fs::metadata(&db).unwrap().len() / 4096;
    let (copy, copied) = reads(&["checkpoint", db_s]);
    let (_, verified) = reads(&["verify", db_s, "--target", copy["rev_id"].as_str().unwrap()]);
    // SQLite copies page by page. A clone asks for none.
    let to_copy = if copy["strategy"] == "backup" { pages } else { 0 };
    assert!(pages > 2000 && copied < to_copy + 500 && verified < 500, "{copied} and {verified} reads for {pages} pages, {}", copy["strategy"]);
    let _ = std::fs::remove_dir_all(&dir);
}

/// `restore` overwrites everything, and `recover --include-modified` what was edited since. Both say how many rows that are, and `restore` how to go back.
#[test]
fn restore_and_recover_say_what_they_overwrite() {
    let dir = std::env::temp_dir().join(format!("it's back {}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("app.sqlite3");
    let exec = |sql: &str| Connection::open(&db).unwrap().execute_batch(sql).unwrap();
    let rows = || Connection::open(&db).unwrap().query_row("SELECT group_concat(id || name) FROM c", [], |r| r.get::<_, String>(0)).unwrap();
    exec("CREATE TABLE c (id INTEGER PRIMARY KEY, name TEXT); INSERT INTO c VALUES (1, 'a'), (2, 'b'), (3, 'c');");
    let typed = |line: &str| {
        let programs = std::path::Path::new(env!("CARGO_BIN_EXE_litebucket")).parent().unwrap();
        let out = Command::new("sh").args(["-c", line]).current_dir("/").env_clear().env("PATH", format!("{}:/usr/bin:/bin", programs.display())).output().unwrap();
        assert!(out.status.success(), "{line}: {}", String::from_utf8_lossy(&out.stderr));
        (serde_json::from_slice::<Value>(&out.stdout).unwrap(), String::from_utf8(out.stderr).unwrap())
    };
    let quoted = litebucket_vfs::in_quotes(db.to_str().unwrap());
    typed(&format!("litebucket init {quoted}"));
    let old = typed(&format!("litebucket checkpoint {quoted}")).0["rev_id"].as_str().unwrap().to_string();
    exec("DELETE FROM c WHERE id = 3; UPDATE c SET name = 'since' WHERE id = 1; INSERT INTO c VALUES (4, 'd'), (5, 'e'); CREATE TABLE new (x); INSERT INTO new VALUES (1);");

    for (flag, recovered, overwritten) in [("", 1, 0), (" --include-modified", 2, 1)] {
        let (report, _) = typed(&format!("litebucket recover {quoted} --from-rev {old} --table c{flag}"));
        assert_eq!((report["rows_recovered"].as_u64(), report["rows_overwritten"].as_u64()), (Some(recovered), Some(overwritten)), "{report}");
    }

    let before = rows();
    let (report, said) = typed(&format!("litebucket restore {quoted} --rev {old}"));
    assert_eq!(["rows_gone", "rows_back", "rows_changed"].map(|n| report[n].as_u64()), [Some(3), Some(1), Some(1)], "{report}");
    assert_eq!(rows(), "1a,2b,3c");
    let (report, _) = typed(said.lines().find_map(|line| Some(&line[line.find("litebucket restore")?..])).unwrap());
    assert_eq!(["rows_gone", "rows_back", "rows_changed"].map(|n| report[n].as_u64()), [Some(1), Some(3), Some(1)], "{report}");
    assert_eq!(rows(), before);
    let _ = std::fs::remove_dir_all(&dir);
}

/// `restore` needs the database for itself, and in WAL mode one idle connection is enough to keep it out. Then it says who has to go. What it says about
/// `revert` is true: that works beside the app, typed in a new shell.
#[test]
fn restore_says_that_somebody_still_has_the_database_open() {
    let dir = std::env::temp_dir().join(format!("it's open {}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("app.sqlite3");
    let app = Connection::open(&db).unwrap();
    app.execute_batch("PRAGMA journal_mode = WAL; CREATE TABLE items (id INTEGER PRIMARY KEY, stock INTEGER); INSERT INTO items VALUES (1, 10);").unwrap();
    let typed = |line: &str| {
        let programs = std::path::Path::new(env!("CARGO_BIN_EXE_litebucket")).parent().unwrap();
        let out = Command::new("sh").args(["-c", line]).current_dir("/").env_clear().env("PATH", format!("{}:/usr/bin:/bin", programs.display())).output().unwrap();
        (out.status.success(), serde_json::from_slice::<Value>(&out.stdout).unwrap_or_default(), String::from_utf8(out.stderr).unwrap())
    };
    let stock = || Connection::open(&db).unwrap().query_row("SELECT stock FROM items", [], |r| r.get::<_, i64>(0)).unwrap();
    let quoted = litebucket_vfs::in_quotes(db.to_str().unwrap());
    typed(&format!("litebucket init {quoted}"));
    let work = typed(&format!("litebucket branch {quoted} --to work")).1["path"].as_str().unwrap().to_string();
    Connection::open(work).unwrap().execute_batch("UPDATE items SET stock = 5").unwrap();
    let change = typed(&format!("litebucket changeset create {quoted} --from work")).1;
    let of = |field: &str| change[field].as_str().unwrap().to_string();
    assert!(typed(&format!("litebucket changeset apply {quoted} --id {}", of("id"))).0);

    let restore = format!("litebucket restore {quoted} --rev {}", of("base_rev_id"));
    let (ok, _, said) = typed(&restore);
    let sentence = format!("error: s3 error: config error: somebody still has {quoted} open, so it was not restored, and nothing has changed. Stop the app");
    assert!(!ok && said.contains(&sentence) && !said.contains("database is locked"), "{said}");
    assert_eq!((stock(), said.find("It waits for 9 more seconds. Stop the app") < said.find(&sentence)), (5, true), "{said}");
    let revert = said.lines().last().unwrap().split_once("while everything runs: ").unwrap().1.replace("<base_rev_id>", &of("base_rev_id")).replace("<source_rev_id>", &of("source_rev_id"));
    let (ok, _, said) = typed(&revert);
    assert!(ok, "{revert}: {said}");
    assert_eq!(stock(), 10);

    // Into a branch, it works beside the app. And once the app is gone, here as well.
    let (ok, _, said) = typed(&format!("{restore} --to work"));
    assert!(ok, "{said}");
    // It hears the line, and closes the database in time.
    app.execute_batch("UPDATE items SET stock = 3").unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_litebucket")).args(["restore", db.to_str().unwrap(), "--rev", &of("base_rev_id")]).stdout(std::process::Stdio::null()).stderr(std::process::Stdio::piped()).spawn().unwrap();
    let mut lines = std::io::BufRead::lines(std::io::BufReader::new(child.stderr.take().unwrap()));
    assert!(lines.any(|line| line.unwrap().contains("It waits for 9 more seconds")));
    drop(app);
    let rest: Vec<_> = lines.map(Result::unwrap).collect();
    assert!(child.wait().unwrap().success(), "{rest:?}");
    assert_eq!(stock(), 10);
    let (ok, _, said) = typed(&restore);
    assert!(ok && !said.contains("somebody"), "{said}");
    let _ = std::fs::remove_dir_all(&dir);
}

/// Somebody closes a change that had been begun. A LiteBucket before 0.9.0 can still be at it, which takes no lock, and only a person can know that.
/// The command in the sentence has to tell the truth, typed in a new shell and in another folder.
#[test]
fn close_says_how_to_see_whether_it_went_live() {
    for begun in ["open", "applying", "merging"] {
        let dir = std::env::temp_dir().join(format!("it's begun {}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let db = dir.join("app.sqlite3");
        let db_s = db.to_str().unwrap();
        Connection::open(&db).unwrap().execute_batch("CREATE TABLE items (id INTEGER PRIMARY KEY, stock INTEGER); INSERT INTO items VALUES (1, 10);").unwrap();
        let run = |args: &[&str]| {
            let (ok, out, err) = run_cli(args);
            assert!(ok, "{args:?}: {err}");
            (serde_json::from_str::<Value>(&out).unwrap(), err)
        };
        run(&["init", db_s]);
        let work = run(&["branch", db_s, "--to", "work"]).0["path"].as_str().unwrap().to_string();
        Connection::open(work).unwrap().execute_batch("UPDATE items SET stock = 5").unwrap();
        let pr = run(&["pr", "create", db_s, "--from", "work", "--title", "less stock"]).0;
        let id = pr["changeset_id"].as_str().unwrap();
        let catalog = Connection::open(dir.join(".litebucket/app.sqlite3/catalog.sqlite3")).unwrap();
        match begun {
            "applying" => catalog.execute_batch("UPDATE changesets SET status = 'applying'").unwrap(),
            "merging" => catalog.execute_batch("UPDATE data_prs SET status = 'merging'").unwrap(),
            _ => {}
        }

        let (closed, said) = run(&["changeset", "close", db_s, "--id", id]);
        assert_eq!((closed["status"].as_str(), closed["was_begun"].as_bool()), (Some("closed"), Some(begun != "open")), "{begun}");
        assert_eq!(said.contains("Somebody had begun to make it live"), begun != "open", "{begun}: {said}");
        if begun != "open" {
            let command = said.lines().find_map(|line| line.split("this shows whether it's live: ").nth(1)).unwrap();
            let typed = || {
                let programs = std::path::Path::new(env!("CARGO_BIN_EXE_litebucket")).parent().unwrap();
                let out = Command::new("sh").args(["-c", command]).current_dir("/").env_clear().env("PATH", format!("{}:/usr/bin:/bin", programs.display())).output().unwrap();
                assert!(out.status.success(), "{command}: {}", String::from_utf8_lossy(&out.stderr));
                serde_json::from_slice::<Value>(&out.stdout).unwrap()["status"].as_str().unwrap().to_string()
            };
            assert_eq!(typed(), "closed", "{command}");
            // The older one was at it, and was killed before it told the catalog.
            Connection::open(&db)
                .unwrap()
                .execute_batch(&format!(
                    "BEGIN; UPDATE items SET stock = 5; CREATE TABLE _litebucket_applied_changesets (changeset_id TEXT PRIMARY KEY, applied_rev_id TEXT NOT NULL, applied_at_ms INTEGER NOT NULL);
                     INSERT INTO _litebucket_applied_changesets VALUES ('pr:{}', '', 1); COMMIT;",
                    pr["id"].as_str().unwrap()
                ))
                .unwrap();
            assert_eq!(typed(), "applied", "{command}");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// A migration has added a column, somebody has written there, and then a change wants to delete the row. It stays, and what the program says about it
/// works as it is, typed in a new shell and in another folder.
#[test]
fn a_row_that_would_take_something_with_it_can_be_decided_by_hand() {
    for way in ["merge", "changeset", "revert", "revert after a rename"] {
        let dir = std::env::temp_dir().join(format!("it's later {}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let db = dir.join("app.sqlite3");
        let (db_s, reverts) = (db.to_str().unwrap(), way.starts_with("revert"));
        let exec = |path: &str, sql: &str| Connection::open(path).unwrap().execute_batch(sql).unwrap();
        exec(db_s, "CREATE TABLE items (id INTEGER PRIMARY KEY, stock INTEGER); INSERT INTO items VALUES (1, 10), (2, 20);");
        let typed = |line: &str| {
            let programs = std::path::Path::new(env!("CARGO_BIN_EXE_litebucket")).parent().unwrap();
            let out = Command::new("sh").args(["-c", line]).current_dir("/").env_clear().env("PATH", format!("{}:/usr/bin:/bin", programs.display())).output().unwrap();
            (out.status.code().unwrap(), serde_json::from_slice::<Value>(&out.stdout).unwrap_or_default(), String::from_utf8(out.stderr).unwrap())
        };
        let quoted = litebucket_vfs::in_quotes(db_s);
        assert_eq!(typed(&format!("litebucket init {quoted}")).0, 0);
        let work = typed(&format!("litebucket branch {quoted} --to work")).1["path"].as_str().unwrap().to_string();
        exec(&work, if reverts { "INSERT INTO items VALUES (3, 30)" } else { "DELETE FROM items WHERE id = 2" });
        let create = format!("litebucket changeset create {quoted} --from work --granularity row");
        let made = typed(&create).1;
        // From the folder of the database, with its name alone. What it says is typed in another folder.
        let here = format!("cd {} && litebucket", litebucket_vfs::in_quotes(dir.to_str().unwrap()));
        let apply = |made: &Value| format!("{here} changeset apply app.sqlite3 --id {} --bound", made["id"].as_str().unwrap());
        let mut run = if way == "merge" { format!("{here} merge app.sqlite3 --from work") } else { apply(&made) };
        if reverts {
            assert_eq!(typed(&run).0, 0);
            run = format!("{here} revert app.sqlite3 --from-rev {} --to-rev {}", made["base_rev_id"].as_str().unwrap(), made["source_rev_id"].as_str().unwrap());
        }
        let count = || Connection::open(&db).unwrap().query_row("SELECT count(*) FROM items", [], |r| r.get::<_, i64>(0)).unwrap();
        let before = count();

        if way == "revert after a rename" {
            exec(db_s, "ALTER TABLE items RENAME COLUMN stock TO amount");
            let (code, report, said) = typed(&run);
            let detail = report["conflicts"][0]["detail"].as_str().unwrap();
            assert!(said.contains(detail), "{said}");
            assert!(code == 2 && detail.contains("'stock' is gone, and 'amount' is new"), "{detail}");
            let (code, diff, said) = typed(detail.split("write it back yourself: ").nth(1).unwrap());
            assert!(code == 0 && diff.to_string().contains("30"), "{detail}: {diff} {said}");
        } else {
            exec(db_s, "ALTER TABLE items ADD COLUMN tier TEXT DEFAULT 'gold'; UPDATE items SET tier = 'silver'");
            let (code, report, said) = typed(&run);
            assert_eq!((code, report["mode"].as_str(), count()), (2, Some("conflict"), before), "{way}: {said}");
            assert!(said.contains("in the column 'tier'") && said.contains("this change doesn't know it"), "{said}");
            assert_eq!(said.contains("Make a new branch after the migration"), !reverts, "{said}");
            let advice = said.split("For this row: ").nth(1).unwrap().split(" For all: ").next().unwrap();
            let copy = typed(said.split("before you choose branch-wins: ").nth(1).unwrap().lines().next().unwrap()).1;
            if way == "changeset" {
                assert!(said.contains("create the changeset again with a side (`apply` takes none)"), "{said}");
                // As it says: `apply` changes nothing, with the side or without.
                assert_ne!(typed(&format!("{run} {advice}")).0, 0);
                assert_eq!(count(), before);
                // Made again on a new branch, it knows the column.
                let again = typed(&format!("litebucket branch {quoted} --to again")).1["path"].as_str().unwrap().to_string();
                exec(&again, "DELETE FROM items WHERE id = 1");
                assert_eq!(typed(&apply(&typed(&create.replace("work", "again")).1)).0, 0);
                run = apply(&typed(&format!("{create} {advice}")).1);
            } else {
                run = format!("{run} {advice}");
            }
            assert_eq!(typed(&run).0, 0, "{run}");
            assert_eq!(count(), before - if way == "changeset" { 2 } else { 1 }, "{way}");
            // The copy still has what's gone now.
            let gone = typed(&format!("litebucket diff {quoted} --from {} --to main --rows", copy["rev_id"].as_str().unwrap())).1;
            assert!(gone.to_string().contains("silver"), "{way}: {gone}");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// A typo, or another folder: `checkpoint` and `branch` made an empty database of that name and said OK. No command does that but `init`.
#[test]
fn no_command_makes_a_database_out_of_a_typo() {
    let dir = std::env::temp_dir().join(format!("it's a typo {}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let dir = dir.canonicalize().unwrap();
    let run = |args: &[&str]| {
        let out = Command::new(env!("CARGO_BIN_EXE_litebucket")).args(args).current_dir(&dir).output().unwrap();
        (out.status.success(), String::from_utf8(out.stderr).unwrap())
    };
    for command in ["checkpoint typo.db", "checkpoint typo.db --merkle", "branch typo.db --to work", "log typo.db", "merge typo.db --from work", "changeset list typo.db", "pr list typo.db", "gc-branches typo.db", "restore typo.db --rev rev-1", "recover typo.db --from-rev rev-1"] {
        let (ok, said) = run(&command.split(' ').collect::<Vec<_>>());
        assert!(!ok && said.contains(&format!("there's no file '{}'", dir.join("typo.db").display())), "{command}: {said}");
        assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 0, "{command} has made something");
    }
    // A database that's there needs no `init`, and `init` still makes a new one.
    Connection::open(dir.join("app.db")).unwrap().execute_batch("CREATE TABLE t (x)").unwrap();
    for command in ["branch app.db --to work", "checkpoint app.db", "init new.db", "checkpoint new.db"] {
        let (ok, said) = run(&command.split(' ').collect::<Vec<_>>());
        assert!(ok, "{command}: {said}");
    }
    let _ = std::fs::remove_dir_all(&dir);
}
