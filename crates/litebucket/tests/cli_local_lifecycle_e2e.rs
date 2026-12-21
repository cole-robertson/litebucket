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
