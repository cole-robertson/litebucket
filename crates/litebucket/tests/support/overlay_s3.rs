//! Exercise real HTTP requests, Git metadata and independent CLI processes. The in-process
//! S3 fixture records every PUT and DELETE, even rejected conditional operations.
use super::{MockS3, cli_cmd};
use serde_json::Value;
use std::path::Path;
use std::process::Command;

fn cli(endpoint: &str, cwd: &Path, cache: &Path, args: &[&str]) -> String {
    let out = cli_cmd(endpoint)
        .args(args)
        .current_dir(cwd)
        .env("TOKIO_WORKER_THREADS", "2")
        .env_remove("LITEBUCKET_SPECULATIVE")
        .env("LITEBUCKET_DISK_CACHE_DIR", cache)
        .env("LITEBUCKET_DISK_CACHE_MB", "8")
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap()
}

fn json(endpoint: &str, cwd: &Path, cache: &Path, args: &[&str]) -> Value {
    serde_json::from_str(&cli(endpoint, cwd, cache, args)).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn four_worktrees_and_dirty_only_preview() {
    let s3 = MockS3::default();
    let (addr, _srv) = s3.clone().start().await;
    let endpoint = &format!("http://{addr}");
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let cache = &dir.join("shared");
    let db = dir.join("seed.sqlite3");
    rusqlite::Connection::open(&db)
        .unwrap()
        .execute_batch(
            "CREATE TABLE items(id INTEGER PRIMARY KEY, label TEXT);
         INSERT INTO items VALUES(1,'baseline');
         CREATE TABLE untouched(id INTEGER PRIMARY KEY,payload BLOB);
         WITH RECURSIVE n(v) AS (SELECT 1 UNION ALL SELECT v+1 FROM n WHERE v<300)
         INSERT INTO untouched SELECT v,randomblob(3000) FROM n;",
        )
        .unwrap();
    let base_bytes = db.metadata().unwrap().len();
    cli(
        endpoint,
        dir,
        cache,
        &["push", "--prefix", "prod/main", "seed.sqlite3"],
    );
    cli(endpoint, dir, cache, &["compact", "--prefix", "prod/main"]);
    s3.mutations.lock().unwrap().clear();

    for args in [
        &["compact", "--prefix="][..],
        &["compact", "--prefix", "   "],
        &["run", "--", "true", "--prefix", "child"],
    ] {
        let rejected = cli_cmd(endpoint)
            .env("DATABASE_URL", "litebucket://prod/main?overlay=/absent")
            .args(args)
            .output()
            .unwrap();
        assert!(!rejected.status.success());
        assert!(String::from_utf8_lossy(&rejected.stderr).contains("unset the overlay"));
    }
    for key in ["OVERLAY", "overLay_create", "%6fverlay"] {
        let failed = cli_cmd(endpoint)
            .env(
                "DATABASE_URL",
                format!("litebucket://prod/main?{key}=/absent"),
            )
            .env_remove("LITEBUCKET_SPECULATIVE")
            .args(["sql", "--rw", "UPDATE items SET label='unsafe fallback'"])
            .output()
            .unwrap();
        assert!(!failed.status.success(), "accepted malformed {key}");
    }
    assert!(s3.mutations.lock().unwrap().is_empty());

    let dirs = (0..4)
        .map(|id| {
            let cwd = dir.join(format!("worktree-{id}"));
            std::fs::create_dir(&cwd).unwrap();
            for args in [
                &["init", "-q"][..],
                &[
                    "-c",
                    "user.email=fixture@example.invalid",
                    "-c",
                    "user.name=fixture",
                    "-c",
                    "commit.gpgsign=false",
                    "commit",
                    "--allow-empty",
                    "-qm",
                    "test",
                ][..],
            ] {
                let git = Command::new("git")
                    .current_dir(&cwd)
                    .args(args)
                    .output()
                    .unwrap();
                assert!(
                    git.status.success(),
                    "{}",
                    String::from_utf8_lossy(&git.stderr)
                );
            }
            cwd
        })
        .collect::<Vec<_>>();
    std::thread::scope(|scope| {
        for (id, cwd) in dirs.iter().enumerate() {
            scope.spawn(move || {
                let attached = json(endpoint,cwd,cache,&["worktree","attach","--from","prod/main"]);
                let env = cli(endpoint,cwd,cache,&["worktree","env"]);
                let url=attached["database_url"].as_str().unwrap();
                assert!(env.contains(&format!("export DATABASE_URL='{url}'")));
                let sql=format!("BEGIN; ALTER TABLE items ADD COLUMN revision INTEGER; UPDATE items SET revision={id}; COMMIT");
                cli(endpoint,cwd,cache,&["sql",url,"--rw",&sql]);
                let view=json(endpoint,cwd,cache,&["sql",url,"SELECT revision FROM items"]);
                assert_eq!(view["rows"][0]["revision"],id);
                let status=json(endpoint,cwd,cache,&["worktree","status"]);
                assert!(status["overlay_bytes"].as_u64().unwrap()<64*1024);
                let diff=json(endpoint,cwd,cache,&["worktree","diff"]);
                assert_eq!(diff["schema"][0]["name"],"items");
                assert!(diff["logical"]["tables_skipped"].as_u64().unwrap()>=1);
            });
        }
    });
    assert!(s3.mutations.lock().unwrap().is_empty());
    let preview = json(
        endpoint,
        &dirs[2],
        cache,
        &["worktree", "push", "--to", "previews/agent", "--ttl", "1h"],
    );
    assert_eq!(preview["database_url"], "litebucket://previews/agent");
    {
        let writes = s3.mutations.lock().unwrap();
        assert!(!writes.is_empty());
        assert!(
            writes
                .iter()
                .all(|(key, _)| key.starts_with("previews/agent/")
                    || key.starts_with("_litebucket_overlay_pins/")),
            "{writes:?}"
        );
        let uploaded = writes.iter().map(|(_, n)| *n as u64).sum::<u64>();
        assert!(uploaded < base_bytes / 10, "{writes:?}");
        eprintln!(
            "four concurrent CLI overlays, base {base_bytes} B, preview {uploaded} B including metadata"
        );
    }
    let preview = json(
        endpoint,
        dir,
        &dir.join("fresh"),
        &[
            "sql",
            "--prefix",
            "previews/agent",
            "SELECT revision,(SELECT count(*) FROM untouched) AS n FROM items",
        ],
    );
    assert_eq!(preview["rows"][0]["revision"], 2);
    assert_eq!(preview["rows"][0]["n"], 300);
    let reset = json(endpoint, &dirs[1], cache, &["worktree", "reset"]);
    assert_eq!(reset["dirty_pages"], 0);
    let detached = json(endpoint, &dirs[1], cache, &["worktree", "detach"]);
    assert!(Path::new(detached["detached"].as_str().unwrap()).is_file());
}
