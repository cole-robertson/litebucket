//! Fixing data in a live database through a branch, the way an app does it, with the real binary.
use super::{MockS3, cli_cmd};
use serde_json::Value;
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

#[path = "../../../litebucket-vfs/tests/support/app_writers.rs"]
mod app_writers;
use app_writers::{AppDir, Writers, problem_with};

fn json(cmd: &mut Command) -> Result<Value, String> {
    let out = cmd.output().unwrap();
    if !out.status.success() {
        let said = [&out.stderr[..], &out.stdout[..]].concat();
        return Err(String::from_utf8_lossy(&said).trim().to_string());
    }
    serde_json::from_slice(&out.stdout).map_err(|e| e.to_string())
}

/// Two processes write to the database and open a new connection for every row, and
/// `litebucket replicate` runs beside them. No file can be cloned. Meanwhile one row after the other
/// is fixed: branch with a TTL, SQL in its sandbox, a look at the diff, a changeset without
/// `--allow-table`, and a bound apply.
///
/// Nothing in this order would stop a wrong changeset, so each one has to be right by itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fixes_through_a_branch_are_right_while_the_app_writes_and_is_replicated() {
    let (addr, _srv) = MockS3::default().start().await;
    let endpoint = format!("http://{addr}");
    let dir = AppDir::new("WAL", 3);
    let db = dir.db();
    let db_arg = db.to_str().unwrap();
    let run = |args: &[&str]| json(cli_cmd(&endpoint).args(args));

    run(&["init", db_arg]).unwrap();
    let mut replicator = cli_cmd(&endpoint)
        .args(["replicate", "--db", &format!("{db_arg}=live/app"), "--interval-ms", "200"])
        .args(["--state-dir", dir.0.join("state").to_str().unwrap()])
        .stdout(Stdio::null())
        .stderr(std::fs::File::create(dir.0.join("replicate.log")).unwrap())
        .spawn()
        .unwrap();
    let mut writers = Writers::start(&dir, 2);

    let mut fixed = 0;
    let mut wrong = Vec::new();
    let end = Instant::now() + Duration::from_secs(12);
    while Instant::now() < end {
        let id = fixed + wrong.len() + 1;
        let branch = format!("fix-{id}");
        let one_fix = || -> Result<(), String> {
            run(&["branch", db_arg, "--from", "main", "--to", &branch, "--ttl", "1h"])?;
            let sql = format!("UPDATE fix SET v = 'new' WHERE id = {id}");
            run(&["sql", db_arg, "--branch", &branch, "--rw", "--sandbox", "--sql", &sql])?;
            let diff = run(&["diff", db_arg, "--from", "main", "--to", &branch, "--rows", "--limit", "500"])?;
            let changed = diff["row_diffs"].as_array().unwrap().iter().find(|t| t["table"] == "fix");
            if changed.is_none_or(|t| t["changes"].as_array().is_some_and(|c| c.len() != 1)) {
                return Err(format!("the diff does not show the one fixed row: {changed:?}"));
            }
            let made = run(&[
                "changeset", "create", db_arg, "--from", &branch, "--to", "main", "--mode", "reconcile",
                "--on-conflict", "fail", "--granularity", "row",
            ])?;
            let rows = ["rows_inserted", "rows_updated", "rows_deleted"].map(|k| made[k].as_u64().unwrap());
            let drops = made["changeset"]["tables_to_drop"].as_array().map_or(0, Vec::len);
            if rows != [0, 1, 0] || drops != 0 {
                return Err(format!("changeset: {rows:?} rows inserted, updated, deleted, {drops} tables dropped"));
            }
            let applied = run(&["changeset", "apply", db_arg, "--id", made["id"].as_str().unwrap(), "--bound"])?;
            if applied["applied"] != true {
                return Err(format!("not applied: {applied}"));
            }
            Ok(())
        };
        match one_fix() {
            Ok(()) => fixed += 1,
            Err(e) => wrong.push(format!("{branch}: {e}")),
        }
        let _ = run(&["shred", db_arg, "--branch", &branch, "--yes"]);
        // `/dev/shm` may be small.
        for file in std::fs::read_dir(dir.0.join(".litebucket/app.sqlite3/revisions")).unwrap() {
            let _ = std::fs::remove_file(file.unwrap().path());
        }
    }
    writers.stop();
    let acknowledged = writers.acknowledged();
    println!("{fixed} fixes, {} wrong, {} rows written meanwhile", wrong.len(), acknowledged.len());

    assert!(replicator.try_wait().unwrap().is_none(), "the replicator must still run");
    // SAFETY: a signal to a child that has not been waited for.
    unsafe { libc::kill(replicator.id() as i32, libc::SIGTERM) };
    replicator.wait().unwrap();
    let backup = dir.0.join("backup.sqlite3");
    run(&["pull", "--prefix", "live/app", "-o", backup.to_str().unwrap()]).unwrap_or_else(|e| {
        let log = std::fs::read_to_string(dir.0.join("replicate.log")).unwrap();
        panic!("no backup: {e}\n{log:.4000}")
    });

    assert!(wrong.is_empty(), "{} of {} went wrong: {wrong:#?}", wrong.len(), fixed + wrong.len());
    assert!(fixed > 3 && acknowledged.len() > 100, "too little happened to say anything");
    for (what, file) in [("the database", &db), ("its backup", &backup)] {
        assert_eq!(problem_with(file, &acknowledged), None, "{what}");
        assert_eq!(new_values(file), fixed as i64, "{what} must have every fix");
    }
}

fn new_values(db: &Path) -> i64 {
    let conn = rusqlite::Connection::open(db).unwrap();
    conn.query_row("SELECT count(*) FROM fix WHERE v = 'new'", [], |r| r.get(0)).unwrap()
}
