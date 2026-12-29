//! `litebucket` — Zero-Proxy Production Launcher & Ops CLI for SQLite on Ephemeral Clouds.
//!
//! Subcommands:
//! ```text
//! litebucket run [--engine vfs|litestream] [--no-lease] -- <app command...>
//! litebucket doctor
//! litebucket verify  [--prefix <prefix>]
//! litebucket compact [--prefix <prefix>] [--retain <txids>]
//! litebucket pitr    --txid <N> [--prefix <prefix>] [--sql "<query>"]
//! ```
//!
//! Unlike `litebucket-proxy`, `litebucket run` puts ZERO HTTP proxy in front of
//! web requests: your app binds directly to `$PORT` once the app of the server before has ended and
//! `$MIGRATE_CMD` is done. It gets the write lease of its database, and goes on if the bucket fails.

#[path = "../mcp.rs"]
mod mcp;
#[path = "../options.rs"]
mod options;
#[path = "../playground.rs"]
mod playground;
#[path = "../workflows.rs"]
mod workflows;

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::process::{ExitCode, Stdio};
use std::time::{Duration, Instant};

use litebucket_cas::settings::yes_or_no;
use litebucket_cas::{BlockingS3Client, FencedLease, LeaseSnapshot, LeaseState, S3Client, S3Config, S3Error};
use litebucket_vfs::wal_replicator::{HAD_NO_TURN, MakesWay};
use litebucket_vfs::{
    EncryptionKey, GivenFiles, LocalBranchRepo, LogicalMergeOptions, MergeConflictPolicy, MergeGranularity,
    PushIntegrityCheck, PushOptions, ReplicateDbTarget, ReplicatePoolConfig, S3SqliteDb,
    S3VfsOptions, SyncMode, VfsError, VolumeLock, WalReplicator, WalReplicatorConfig, WalReplicatorPool,
    clone_sqlite_prefix_with_store_keys, import_litestream_dir_with_store,
    import_litestream_s3_with_store, inspect_prefix_with_store, list_ltx_history,
    parse_litebucket_url, parse_pitr_timestamp, poll_cdc_events_with_store,
    pull_sqlite_file_with_store_opts, push_sqlite_file_with_options, read_redact_sql,
    rekey_prefix_with_store, repair_prefix_with_store_opts, resolve_txid_at_timestamp,
    restore_in_place_with_store, shred_prefix_with_databases_below, shred_prefix_with_store, verify_prefix_streaming_with_store,
};
use litebucket_vfs::vfs::Refusals;
use std::sync::Arc;
use tokio::process::{Child, Command};
use tokio::sync::watch;
use tracing::{error, info, warn};

fn print_usage() {
    eprintln!(
        r#"litebucket {} — Branchable, Durable SQLite (Local Native or S3/R2 Cloud)

LOCAL NATIVE BRANCHING (zero S3 credentials, zero sidecars — works on any .sqlite3 file):
  litebucket init        <app.sqlite3>
  litebucket checkpoint  <app.sqlite3> [--branch main] [--name <label>]
  litebucket branch      <app.sqlite3> --to <name> [--from main] [--rev <id>] [--ttl <30m|24h|7d>] [--force]
  litebucket branches    <app.sqlite3>
  litebucket log         <app.sqlite3> [--branch <name>] [--limit <N>]
  litebucket sql         <app.sqlite3> [--branch <name> | --rev <rev_id>] [--rw [--sandbox [--allow-table <t>]...]] [--sql-file <path>] "<SQL>"
  litebucket compare     <db_a.sqlite3> <db_b.sqlite3> [--rows] [--limit <N>]
  litebucket diff        <app.sqlite3> --from <base> --to <branch> [--tables] [--rows] [--limit <N>]
  litebucket merge       <app.sqlite3> --from <branch> [--to main] [--base-rev <id>] [--granularity column|row]
                                       [--on-conflict fail|branch-wins|target-wins] [--resolve <table:pk>=<policy>]...
                                       [--validate-sql "<SQL>"]... [--dry-run]
  litebucket pr create   <app.sqlite3> --from <branch> [--to main] --title "<title>" [--validate-sql "<SQL>"]...
  litebucket pr list     <app.sqlite3> [--status open|merged|closed]
  litebucket pr merge    <app.sqlite3> --id <N> [--granularity column|row] [--on-conflict ...] [--resolve ...] [--dry-run]
  litebucket changeset   <create|list|inspect|validate|invert|apply|close> <app.sqlite3> ...
  litebucket changeset apply <app.sqlite3> --id <cs-id> [--bound] [--no-copy] [--validate-sql "<SQL>"]... [--dry-run]
                                       --no-copy stores no copy of the database after the change. That's much faster, but nobody can go back
                                       to the moment right after it. `revert` can still take back the change itself.
  litebucket recover     <app.sqlite3> --from-rev <rev_id> [--to main] [--table <name>]... [--include-modified] [--no-fk-deps] [--validate-sql "<SQL>"]...
  litebucket revert      <app.sqlite3> --from-rev <rev_id> --to-rev <rev_id> [--to main] [--on-conflict ...] [--again] [--dry-run]
  litebucket verify      <app.sqlite3> [--target main|<rev_id>]
  litebucket restore     <app.sqlite3> --rev <rev_id> [--to main]
  litebucket audit       <app.sqlite3> [--limit <N>]
  litebucket ttl         <app.sqlite3> --branch <name> (--ttl <30m|24h|7d> | --clear)
  litebucket gc-branches <app.sqlite3> [--dry-run]
  litebucket prune       <app.sqlite3> [--branch main] [--label <l>]... [--keep <N>] [--protect-rev <rev_id>]... [--dry-run]
  litebucket shred       <app.sqlite3> --branch <name> --yes

  gc-branches also deletes the two copies of a change that is live, once its branch is deleted. Nobody can take that
  change back then (revert). It says how many those are, with --dry-run as well.

WRITABLE OVERLAYS (see each command's --help for options):
  litebucket overlay create --from <db|prefix> --out <file.lbo> [--at <ts>|--txid <N>]
  litebucket overlay status|inspect|verify|checkpoint|rewind|fork|reset|diff|push|materialize|gc <file.lbo> ...
  litebucket push-overlay <file.lbo> --to <prefix> [--ttl 24h]
  litebucket materialize <file.lbo> --out <file.sqlite3>
  litebucket worktree attach --from <db|prefix> [--at <ts>|--txid <N>]
  litebucket worktree status|env|reset|diff|push|detach ...
  litebucket sql [litebucket://<prefix>?overlay=/path/to/file.lbo] [--rw] "<SQL>"
  litebucket repro --from <db|prefix> (--at <ts>|--txid <N>) [--sha <rev>] [--out <file.lbo>] [-- <command>...]
  litebucket speculate --from <db|prefix> [--validate-sql <query>]... [--changeset-out <file.lbcs>]
                       [--report-md <path>] [--report-html <path>] [--apply-if-clean] -- <command>...
  litebucket speculate inspect <file.lbcs>
  litebucket speculate apply <file.lbcs> --to <db|prefix>
  litebucket impact --from <db|prefix> [--explain-sql <query>]... [--format json|md|html] [--out <path>] -- <command>...

SCOPED MCP SERVER (stdio JSON-RPC 2.0, least-privilege profiles, SQLite C authorizer):
  litebucket mcp --stdio --root <dir> [--profile observer|sandbox|operator|admin] [--actor <name>] [--allow-db <name>]...

CLOUD OBJECT STORAGE & OPTIONAL S3/R2 DURABILITY:
  litebucket replicate [storage_dir] [--db <path>[=<prefix>]]... [--tenants-dir <dir>] [--lock-file <path>] [--passive] [--state-dir <dir>] [--force-overwrite] [-- <cmd...>]
  litebucket safe-copy --db <file>=<new name> [--db ...] [--encrypted] [--tenant-key-id <id>]
  litebucket run       [--no-lease] -- <cmd...>
  litebucket init      [--write]
  litebucket doctor
  litebucket inspect   [--prefix <prefix>]
  litebucket verify    [--prefix <prefix>] [--deep] [--sample-pages <N>]
  litebucket import-litestream --from <dir|s3-prefix> --to <prefix> [--txid <N>] [--force]
  litebucket repair    [--prefix <prefix>]
  litebucket history   [--prefix <prefix>] [--limit <N>]
  litebucket pull      [--prefix <prefix>] [--txid <N> | --at <ISO8601|-5m>] -o <out.sqlite3>
  litebucket push      [--prefix <prefix>] [--quick-check] [--force] <local.sqlite3>
  litebucket pitr      (--txid <N> | --at <ISO8601|-5m>) [--prefix <prefix>] [--sql "<query>"]
  litebucket restore   (--txid <N> | --at <ISO8601|-5m>) [--prefix <prefix>]
  litebucket clone     --from <src> --to <dst> [--txid <N> | --at <ts>] [--redact <file.sql>] [--force]
  litebucket branch    --from <src> --to <dst> [--ttl <30m|24h|7d>] [--copy] [--force]
  litebucket diff      --from <base> --to <branch> [--tables] [--rows] [--limit <N>]
  litebucket promote   --from <branch> --to <target> [--expect-txid <N>] [--force]
  litebucket merge     --from <branch> --to <target> [--base-txid <N>] [--expect-branch-txid <N>] [--granularity column|row]
                       [--on-conflict fail|branch-wins|target-wins] [--resolve <table:pk>=<policy>]... [--validate-sql "<SQL>"]... [--dry-run]
  litebucket ttl       --prefix <branch> (--ttl <30m|24h|7d> | --clear)
  litebucket gc-branches [--prefix <parent>] [--dry-run]
  litebucket playground [--listen <127.0.0.1:8080>] [--prefix <playground/main>] [--memory]
  litebucket compact   [--prefix <prefix>] [--retain <txids>] [--retain-hours <H>]
  litebucket sql       [--prefix <prefix>] [--txid <N> | --at <ts>] [--rw] "<SQL>"
  litebucket rekey     [--prefix <prefix>] [--envelope] [--kek-id <id>]
  litebucket shred     --prefix <prefix> --yes [--with-databases-below]
  litebucket sync-local [--prefix <prefix>] -o <replica.sqlite3> [--interval-ms <ms>] [--once]
  litebucket tail      [--prefix <prefix>] [--since-txid <N>] [--poll-ms <ms>] [--once] [--webhook <url>]
  litebucket forward   --listen <addr> --upstream <local_url> [--prefix <prefix>] [--advertise <peer_url>]
  litebucket bench     [--prefix <prefix>]
  litebucket serve-metrics [--listen <addr>] [--prefix <prefix>]
  litebucket watch-compact [--prefix <prefix>] [--interval-s <sec>] [--min-lag <N>] [--retain <N>] [--retain-hours <H>] [--once]

  shred --prefix deletes this database and its branches below that name. If other databases lie below it, it
  deletes nothing and names them. With --with-databases-below, they go as well.

  Before shred, gc-branches, or branch, clone and push with --force: stop every app that has that database open,
  and start it again afterwards. A running app can bring a deleted database back with all of its rows, write its
  old one back over the new one, or show rows of both databases, and integrity_check doesn't find all of that. If
  the app runs v0.8.0 or older, stop it before a restore, too: it could write rows into the wrong table afterwards.
  After shred, restore points of its branches that build on it are gone, too. Old versions that the bucket keeps,
  and copies under other names, stay.

  Stop litebucket replicate, too, before you shred its backup. Otherwise it goes on and says OK, but the backup
  can't be restored any more. To get a good backup again as long as the live database file is there, stop it, run
  shred once more, and start it. If that file is gone, don't run shred again: it would delete the last copy. Try
  litebucket pull of v0.8.0 first.

ENVIRONMENT (ONLY required for S3/R2 cloud commands — local branching needs ZERO env vars):
  LITEBUCKET_BUCKET          S3/R2 bucket name (also reads AWS_BUCKET, LITESTREAM_REPLICA_BUCKET)
  AWS_ACCESS_KEY_ID          S3/R2 access key (or LITEBUCKET_ACCESS_KEY_ID for isolated IAM creds)
  AWS_SECRET_ACCESS_KEY      S3/R2 secret key (or LITEBUCKET_SECRET_ACCESS_KEY)
  AWS_ENDPOINT_URL           Optional custom S3 endpoint / LITEBUCKET_ENDPOINT (R2/MinIO)
  DATABASE_URL               litebucket://<prefix> (Cloud VFS prefix) or sqlite:///path/to/app.sqlite3
  LITEBUCKET_ENCRYPTION_KEY  Optional 32-byte AES-256-GCM key (64-char hex, base64, or pass:<secret>)
"#,
        env!("CARGO_PKG_VERSION")
    );
}

fn main() -> ExitCode {
    litebucket_vfs::let_checks_map_files();
    let mut threads = tokio::runtime::Builder::new_multi_thread();
    if std::env::args_os().nth(1).is_some_and(|command| command == "replicate") {
        litebucket_vfs::malloc::keep_little();
        // Each pass runs in a thread that Tokio would give back after 10 s without work. If the system refuses a new one then, Tokio panics. Other commands can need hundreds
        // for a moment, and give them back.
        threads.thread_keep_alive(Duration::from_secs(365 * 24 * 3600));
    }
    match threads.enable_all().build() {
        Ok(threads) => threads.block_on(with_threads()),
        Err(e) => {
            eprintln!("error: litebucket can't start: {e}");
            ExitCode::FAILURE
        }
    }
}

async fn with_threads() -> ExitCode {
    tracing_subscriber::fmt()
        .with_writer(|| litebucket_cas::stderr::Log)
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info".into()),
        )
        .init();

    let mut args: Vec<String> = std::env::args().skip(1).collect();
    if args.is_empty() || matches!(args[0].as_str(), "-h" | "--help" | "help") {
        print_usage();
        return ExitCode::SUCCESS;
    }
    if matches!(args[0].as_str(), "-V" | "--version" | "version") {
        println!("litebucket {}", env!("CARGO_PKG_VERSION"));
        return ExitCode::SUCCESS;
    }

    // Keep both portable-state shortcuts on the same parser and implementation.
    if matches!(args[0].as_str(), "push-overlay" | "materialize") {
        if args[0] == "push-overlay" {
            args[0] = "push".into();
        }
        args.insert(0, "overlay".into());
    }
    // These have a help of their own.
    if options::asks_for_help(&args) && !matches!(args[0].as_str(), "replicate" | "import-litestream") {
        print_usage();
        return ExitCode::SUCCESS;
    }
    let wrong = options::what_is_wrong(&args);
    if options::is_service(&args[0]) {
        for wrong in wrong {
            litebucket_vfs::vfs::say_on_stderr(&format!("{wrong}. It goes on without it"), std::time::Instant::now() + Duration::from_secs(1));
        }
    } else if !wrong.is_empty() {
        wrong.iter().for_each(|wrong| eprintln!("error: {wrong}"));
        eprintln!("Nothing was done");
        return ExitCode::from(2);
    }
    let ends_at_once = matches!(args[0].as_str(), "run" | "replicate");
    if matches!(args[0].as_str(), "merge" | "changeset" | "pr" | "revert") {
        litebucket_vfs::say_when_live();
    }
    let res = match args[0].as_str() {
        "overlay" | "worktree" | "speculate" | "repro" | "impact" => {
            tokio::task::spawn_blocking(move || workflows::dispatch(&args))
                .await
                .unwrap_or_else(|error| Err(error.into()))
        }
        // Some live commands ignore --prefix or pass it through to a child.
        // Never infer a live target from the base portion of an overlay URL.
        sub if sub != "sql" && workflows::env_overlay().is_some() => {
            Err("unset the overlay DATABASE_URL before running a live command".into())
        }
        "run" => cmd_run(&args[1..]).await,
        "init" => cmd_init(&args[1..]),
        "checkpoint" => cmd_checkpoint(&args[1..]),
        "branches" => cmd_branches(&args[1..]),
        "log" => cmd_log(&args[1..]),
        "pr" => cmd_pr(&args[1..]),
        "changeset" => cmd_changeset(&args[1..]),
        "recover" => cmd_recover(&args[1..]),
        "revert" => cmd_revert(&args[1..]),
        "audit" => cmd_audit(&args[1..]),
        "mcp" => cmd_mcp(&args[1..]),
        "doctor" => cmd_doctor().await,
        "bench" => cmd_bench(&args[1..]).await,
        "verify" => cmd_verify(&args[1..]).await,
        "repair" => cmd_repair(&args[1..]).await,
        "compact" => cmd_compact(&args[1..]).await,
        "history" => cmd_history(&args[1..]).await,
        "pitr" => cmd_pitr(&args[1..]).await,
        "restore" => cmd_restore(&args[1..]).await,
        "clone" => cmd_clone(&args[1..], false).await,
        "branch" => cmd_clone(&args[1..], true).await,
        "diff" => cmd_diff(&args[1..]).await,
        "promote" => cmd_promote(&args[1..]).await,
        "merge" => cmd_merge(&args[1..]).await,
        "ttl" => cmd_ttl(&args[1..]).await,
        "gc-branches" => cmd_gc_branches(&args[1..]).await,
        "prune" => cmd_prune(&args[1..]),
        "playground" => playground::cmd_playground(&args[1..]).await,
        "tail" => cmd_tail(&args[1..]).await,
        "forward" => cmd_forward(&args[1..]).await,
        "push" => cmd_push(&args[1..]).await,
        "pull" => cmd_pull(&args[1..]).await,
        "inspect" => cmd_inspect(&args[1..]).await,
        "rekey" => cmd_rekey(&args[1..]).await,
        "sql" => cmd_sql(&args[1..]).await,
        "compare" => cmd_compare(&args[1..]),
        "sync-local" => cmd_sync_local(&args[1..]).await,
        "replicate" => cmd_replicate(&args[1..]).await,
        "safe-copy" => cmd_safe_copy(&args[1..]).await,
        "shred" => cmd_shred(&args[1..]).await,
        "serve-metrics" => cmd_serve_metrics(&args[1..]).await,
        "watch-compact" => cmd_watch_compact(&args[1..]).await,
        "import-litestream" => cmd_import_litestream(&args[1..]).await,
        other => {
            eprintln!("unknown subcommand: {other}");
            print_usage();
            Ok(2)
        }
    };

    let code = match res {
        Ok(code) => code,
        Err(e) => {
            error!(error = %e, "litebucket failed");
            eprintln!("error: {e}");
            1
        }
    };
    if ends_at_once {
        // Without a network, a lookup of the bucket's name hangs for up to 20 s, and a large backup that is being fetched takes minutes. Leaving `main` would wait for it.
        std::process::exit(code.into());
    }
    ExitCode::from(code)
}

/// A list with `--status` leaves out those whose status nobody knows. They could belong there.
fn say_what_is_unknown<'a>(left_out: impl Iterator<Item = (&'a String, &'a String)>) {
    for (id, why) in left_out {
        eprintln!("warning: {id} isn't in this list: {why}");
    }
}

async fn cmd_doctor() -> Result<u8, Box<dyn std::error::Error + Send + Sync>> {
    let cfg = S3Config::from_env()?;
    let client = S3Client::new(cfg)?;
    let report = client.doctor_check().await;
    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(if report.ok { 0 } else { 1 })
}

fn looks_like_local_db_path(s: &str) -> bool {
    let t = s.trim();
    if t.is_empty() || t.starts_with('-') || t.starts_with("litebucket://") {
        return false;
    }
    let lower = t.to_ascii_lowercase();
    lower.ends_with(".sqlite3")
        || lower.ends_with(".sqlite")
        || lower.ends_with(".db")
        || lower.ends_with(".db3")
        || t.starts_with("./")
        || t.starts_with("../")
        || t.starts_with('/')
        || std::path::Path::new(t).is_file()
}

fn extract_local_db_path(args: &[String], value_flags: &[&str]) -> Option<PathBuf> {
    if let Some(p) = flag_val(args, "--db") {
        let t = p.trim();
        if !t.is_empty() {
            return Some(PathBuf::from(t));
        }
    }
    let mut i = 0;
    while i < args.len() {
        let a = args[i].as_str();
        if value_flags.contains(&a) {
            i += 2;
            continue;
        }
        if a.starts_with('-') {
            i += 1;
            continue;
        }
        if looks_like_local_db_path(a) {
            return Some(PathBuf::from(a));
        }
        i += 1;
    }
    None
}

fn parse_merge_options(
    args: &[String],
) -> Result<LogicalMergeOptions, Box<dyn std::error::Error + Send + Sync>> {
    let policy_raw = flag_val(args, "--on-conflict").unwrap_or_else(|| "fail".into());
    let policy = MergeConflictPolicy::parse(&policy_raw)?;
    let gran_raw = flag_val(args, "--granularity").unwrap_or_else(|| "column".into());
    let granularity = MergeGranularity::parse(&gran_raw)?;
    let dry_run = args.iter().any(|a| a == "--dry-run");
    let validate_sql = flag_vals(args, "--validate-sql");
    let mut conflict_overrides = std::collections::BTreeMap::new();
    for spec in flag_vals(args, "--resolve") {
        let (key, pol) = spec.rsplit_once('=').ok_or_else(|| {
            format!("invalid --resolve '{spec}': expected '<table:pk_json>=branch-wins|target-wins'")
        })?;
        let parsed = MergeConflictPolicy::parse(pol)?;
        conflict_overrides.insert(key.to_string(), parsed);
    }
    Ok(LogicalMergeOptions {
        policy,
        granularity,
        dry_run,
        conflict_overrides,
        validate_sql,
        dirty_tables_hint: None,
        dirty_row_scopes_hint: None,
    })
}

fn cmd_checkpoint(args: &[String]) -> Result<u8, Box<dyn std::error::Error + Send + Sync>> {
    let db_path = extract_local_db_path(args, &["--db", "--branch", "--name"])
        .ok_or("usage: litebucket checkpoint <app.sqlite3> [--branch main] [--name <label>] [--merkle]")?;
    let branch = flag_val(args, "--branch").unwrap_or_else(|| "main".into());
    let label = flag_val(args, "--name");
    let use_merkle = args.iter().any(|a| a == "--merkle");
    let repo = LocalBranchRepo::open_or_init(&db_path)?;
    if use_merkle {
        let (rev, _merkle, stats) = repo.checkpoint_with_merkle(&branch, label.as_deref())?;
        println!(
            "{}",
            serde_json::to_string_pretty(&serde_json::json!({
                "revision": rev,
                "merkle_stats": stats,
            }))?
        );
    } else {
        let rev = repo.checkpoint(&branch, label.as_deref())?;
        println!("{}", serde_json::to_string_pretty(&rev)?);
    }
    Ok(0)
}

fn cmd_branches(args: &[String]) -> Result<u8, Box<dyn std::error::Error + Send + Sync>> {
    let db_path = extract_local_db_path(args, &["--db"])
        .ok_or("usage: litebucket branches <app.sqlite3>")?;
    let repo = LocalBranchRepo::open(&db_path)?;
    let list = repo.list_branches()?;
    println!("{}", serde_json::to_string_pretty(&list)?);
    Ok(0)
}

fn cmd_log(args: &[String]) -> Result<u8, Box<dyn std::error::Error + Send + Sync>> {
    let db_path = extract_local_db_path(args, &["--db", "--branch", "--limit"])
        .ok_or("usage: litebucket log <app.sqlite3> [--branch <name>] [--limit <N>]")?;
    let branch = flag_val(args, "--branch");
    let limit = match flag_val(args, "--limit") {
        Some(v) => v.parse::<usize>().map_err(|_| format!("invalid --limit '{v}'"))?,
        None => 50,
    };
    let repo = LocalBranchRepo::open(&db_path)?;
    let revs = repo.log(branch.as_deref(), limit)?;
    println!("{}", serde_json::to_string_pretty(&revs)?);
    Ok(0)
}

fn cmd_pr(args: &[String]) -> Result<u8, Box<dyn std::error::Error + Send + Sync>> {
    if args.is_empty() {
        return Err("usage: litebucket pr <create|list|merge> <app.sqlite3> ...".into());
    }
    let sub = args[0].as_str();
    let rest = &args[1..];
    match sub {
        "create" => {
            let db_path = extract_local_db_path(
                rest,
                &["--db", "--from", "--to", "--title", "--author"],
            )
            .ok_or("usage: litebucket pr create <app.sqlite3> --from <branch> [--to main] --title \"<title>\" [--author <name>]")?;
            let from = flag_val(rest, "--from")
                .ok_or("missing --from <branch> for `litebucket pr create`")?;
            let to = flag_val(rest, "--to").unwrap_or_else(|| "main".into());
            let title = flag_val(rest, "--title")
                .unwrap_or_else(|| format!("Merge {from} into {to}"));
            let author = flag_val(rest, "--author").unwrap_or_else(|| "cli".into());
            let repo = LocalBranchRepo::open(&db_path)?;
            let bound_opts = parse_merge_options(rest)?;
            let pr = repo.create_pr_with_policy(&from, &to, &title, &author, &bound_opts)?;
            println!("{}", serde_json::to_string_pretty(&pr)?);
            Ok(0)
        }
        "list" => {
            let db_path = extract_local_db_path(rest, &["--db", "--status"])
                .ok_or("usage: litebucket pr list <app.sqlite3> [--status open|merged|unknown]")?;
            let status = flag_val(rest, "--status");
            let repo = LocalBranchRepo::open(&db_path)?;
            let (prs, unknown) = repo.list_prs_and_unknown(status.as_deref())?;
            println!("{}", serde_json::to_string_pretty(&prs)?);
            say_what_is_unknown(unknown.iter().map(|pr| (&pr.id, &pr.status_from)));
            Ok(0)
        }
        "merge" => {
            let db_path = extract_local_db_path(
                rest,
                &[
                    "--db",
                    "--id",
                    "--granularity",
                    "--on-conflict",
                    "--resolve",
                    "--validate-sql",
                ],
            )
            .ok_or("usage: litebucket pr merge <app.sqlite3> --id <pr-id> [--granularity column|row] [--on-conflict ...] [--resolve ...] [--validate-sql ...] [--shred-after] [--dry-run]")?;
            let id = flag_val(rest, "--id")
                .ok_or("missing --id <pr-id> for `litebucket pr merge`")?;
            let shred_after = rest.iter().any(|a| a == "--shred-after");
            let opts = parse_merge_options(rest)?;
            let repo = LocalBranchRepo::open(&db_path)?;
            let rep = repo.merge_pr(&id, &opts, shred_after)?;
            println!("{}", serde_json::to_string_pretty(&rep)?);
            say_how_to_decide(&rep.conflicts, "merge", Some(repo.main_path()));
            say_what_goes_along(&rep.gone_with_tables, &rep.tables_dropped, rep.applied);
            Ok(if rep.mode == "conflict" { 2 } else { 0 })
        }
        other => Err(format!("unknown `litebucket pr` subcommand '{other}' (expected create, list, or merge)").into()),
    }
}

/// After a migration, a merge can name rows that somebody has to decide about. The answer is JSON, and nobody can copy a key
/// with quotes out of that. So here is what to type, for the first row.
fn say_how_to_decide(conflicts: &[litebucket_vfs::MergeConflict], what: &str, local_db: Option<&std::path::Path>) {
    let until = std::time::Instant::now() + std::time::Duration::from_secs(1);
    // A table that `revert` can't take back.
    for why in conflicts.iter().filter(|c| what == "revert" && c.kind == "schema_conflict").filter_map(|c| c.detail.as_deref()) {
        litebucket_vfs::vfs::say_on_stderr(why, until);
    }
    let would_go = |c: &litebucket_vfs::MergeConflict| c.kind.ends_with("update_delete") && !c.conflicting_columns.is_empty();
    let no_side = |c: &litebucket_vfs::MergeConflict| would_go(c) && c.detail.as_ref().is_some_and(|d| d.contains("Neither side works here"));
    let open = || conflicts.iter().filter(|c| (c.kind == "after_migration" || would_go(c)) && c.resolution == "unresolved");
    let Some(first) = open().find(|c| no_side(c)).or_else(|| open().next()) else { return };
    let Some(key) = first.conflict_key.as_ref() else { return };
    let more = match open().count() {
        1 => String::new(),
        n => format!(" and {} more", n - 1),
    };
    let why = if would_go(first) {
        format!(
            "{key}{more} would be deleted, and with it what it has in the column '{}'. That column came later, so this change doesn't know it",
            first.conflicting_columns.join("', '")
        )
    } else {
        format!("nobody knows which side has changed {key}{more}, because both sides ran a migration")
    };
    let line = if no_side(first) {
        let instead = if what == "revert" { "The answer shows the command for the old values, so that you can write them back yourself" } else { "Make a new branch after the migration, and make the change there again" };
        format!("{why}. Neither side works here, because the change adds a row with the same unique value. {instead}")
    } else {
        let again = if what == "changeset" { "create the changeset again with a side (`apply` takes none)" } else { "run this again with a side" };
        let new_branch = if what == "revert" { "To delete it all the same," } else { "Make a new branch after the migration, or" };
        format!(
            "{why}. {new_branch} {again}, branch-wins or target-wins. For this row: --resolve {} For all: --on-conflict branch-wins",
            litebucket_vfs::in_quotes(&format!("{key}=branch-wins"))
        )
    };
    litebucket_vfs::vfs::say_on_stderr(&line, until);
    // With the whole path: in another folder, `checkpoint` would make a new database of that name, and a copy of nothing.
    if let Some(db) = local_db.filter(|_| would_go(first) && !no_side(first)) {
        let line = format!("The copies that LiteBucket has made may not have what's there now. This makes one, before you choose branch-wins: litebucket checkpoint {}", litebucket_vfs::in_quotes(&db.display().to_string()));
        litebucket_vfs::vfs::say_on_stderr(&line, until);
    }
}

/// SQLite drops an index and a trigger with their table without a word, and a view fails from then on. Somebody has made these since.
fn say_what_goes_along(gone: &[String], tables: &[String], applied: bool) {
    if !gone.is_empty() {
        let line = format!(
            "{} the table(s) '{}', something {} that this change doesn't know: {}",
            if applied { "With" } else { "If this goes through, then with" },
            tables.join("', '"),
            if applied { "has gone" } else { "goes" },
            gone.join(", ")
        );
        litebucket_vfs::vfs::say_on_stderr(&line, std::time::Instant::now() + std::time::Duration::from_secs(1));
    }
}

fn cmd_changeset(args: &[String]) -> Result<u8, Box<dyn std::error::Error + Send + Sync>> {
    if args.is_empty() {
        return Err(
            "usage: litebucket changeset <create|list|inspect|validate|invert|apply|close> <app.sqlite3> ..."
                .into(),
        );
    }
    let sub = args[0].as_str();
    let rest = &args[1..];
    match sub {
        "create" => {
            let db_path = extract_local_db_path(
                rest,
                &[
                    "--db",
                    "--from",
                    "--to",
                    "--base-rev",
                    "--mode",
                    "--on-conflict",
                    "--granularity",
                    "--resolve",
                    "--validate-sql",
                    "--allow-table",
                ],
            )
            .ok_or("usage: litebucket changeset create <app.sqlite3> --from <branch> [--to main] [--base-rev <id>] [--mode exact|reconcile] [--on-conflict ...] [--granularity ...] [--allow-table <tbl>]... [--validate-sql <sql>]...")?;
            let from = flag_val(rest, "--from")
                .ok_or("missing --from <branch> for `litebucket changeset create`")?;
            let to = flag_val(rest, "--to").unwrap_or_else(|| "main".into());
            let base_rev = flag_val(rest, "--base-rev");
            let apply_mode = match flag_val(rest, "--mode") {
                Some(raw) => litebucket_vfs::ChangesetApplyMode::parse(&raw)?,
                None => litebucket_vfs::ChangesetApplyMode::Reconcile,
            };
            let bound_opts = parse_merge_options(rest)?;
            let allow_tables_raw = flag_vals(rest, "--allow-table");
            let allowed_tables: Option<BTreeSet<String>> =
                if allow_tables_raw.is_empty() {
                    None
                } else {
                    Some(allow_tables_raw.into_iter().collect())
                };
            let repo = LocalBranchRepo::open(&db_path)?;
            let cs = repo.create_changeset_with_binding(
                &from,
                &to,
                base_rev.as_deref(),
                apply_mode,
                &bound_opts,
                allowed_tables,
            )?;
            println!("{}", serde_json::to_string_pretty(&cs)?);
            Ok(0)
        }
        "list" => {
            let db_path = extract_local_db_path(rest, &["--db", "--status"])
                .ok_or("usage: litebucket changeset list <app.sqlite3> [--status open|applied|closed|unknown]")?;
            let status = flag_val(rest, "--status");
            let repo = LocalBranchRepo::open(&db_path)?;
            let (list, unknown) = repo.list_changesets_and_unknown(status.as_deref())?;
            println!("{}", serde_json::to_string_pretty(&list)?);
            say_what_is_unknown(unknown.iter().map(|cs| (&cs.id, &cs.status_from)));
            Ok(0)
        }
        "inspect" => {
            let db_path = extract_local_db_path(rest, &["--db", "--id"])
                .ok_or("usage: litebucket changeset inspect <app.sqlite3> --id <cs-id>")?;
            let id = flag_val(rest, "--id").ok_or("missing --id <cs-id>")?;
            let repo = LocalBranchRepo::open(&db_path)?;
            let cs = repo.inspect_changeset(&id)?;
            println!("{}", serde_json::to_string_pretty(&cs)?);
            if cs.status == "unknown" {
                eprintln!("error: {}", cs.status_from);
                return Ok(3);
            }
            if cs.status == "applying" {
                eprintln!(
                    "No `apply` is running, and the change isn't live. Run `changeset apply` again to make it live. \
                     If it's never meant to go live, there's no hurry: it can't go live by itself. `changeset close` frees the space of its copies."
                );
            }
            Ok(0)
        }
        "validate" => {
            let db_path = extract_local_db_path(
                rest,
                &[
                    "--db",
                    "--id",
                    "--granularity",
                    "--on-conflict",
                    "--resolve",
                    "--validate-sql",
                ],
            )
            .ok_or("usage: litebucket changeset validate <app.sqlite3> --id <cs-id> [--validate-sql ...]...")?;
            let id = flag_val(rest, "--id").ok_or("missing --id <cs-id>")?;
            let opts = parse_merge_options(rest)?;
            let repo = LocalBranchRepo::open(&db_path)?;
            let rep = repo.validate_changeset(&id, &opts)?;
            println!("{}", serde_json::to_string_pretty(&rep)?);
            say_how_to_decide(&rep.conflicts, "changeset", Some(repo.main_path()));
            Ok(if rep.valid { 0 } else { 2 })
        }
        "invert" => {
            let db_path = extract_local_db_path(rest, &["--db", "--id"])
                .ok_or("usage: litebucket changeset invert <app.sqlite3> --id <cs-id>")?;
            let id = flag_val(rest, "--id").ok_or("missing --id <cs-id>")?;
            let repo = LocalBranchRepo::open(&db_path)?;
            let inv = repo.invert_changeset(&id)?;
            println!("{}", serde_json::to_string_pretty(&inv)?);
            Ok(0)
        }
        "apply" => {
            let db_path = extract_local_db_path(
                rest,
                &[
                    "--db",
                    "--id",
                    "--granularity",
                    "--on-conflict",
                    "--resolve",
                    "--validate-sql",
                ],
            )
            .ok_or("usage: litebucket changeset apply <app.sqlite3> --id <cs-id> [--bound] [--no-copy] [--validate-sql ...] [--dry-run]")?;
            let id = flag_val(rest, "--id").ok_or("missing --id <cs-id>")?;
            let use_bound = rest.iter().any(|a| a == "--bound");
            let dry_run = rest.iter().any(|a| a == "--dry-run");
            let repo = LocalBranchRepo::open(&db_path)?;
            let opts = if use_bound { repo.bound_options(&id, dry_run)? } else { parse_merge_options(rest)? };
            let rep = if rest.iter().any(|a| a == "--no-copy") {
                repo.apply_changeset_without_copy(&id, &opts)?
            } else {
                repo.apply_changeset(&id, &opts)?
            };
            println!("{}", serde_json::to_string_pretty(&rep)?);
            say_how_to_decide(&rep.conflicts, "changeset", Some(repo.main_path()));
            Ok(if rep.mode == "conflict" { 2 } else { 0 })
        }
        "close" => {
            let db_path = extract_local_db_path(rest, &["--db", "--id"])
                .ok_or("usage: litebucket changeset close <app.sqlite3> --id <cs-id>")?;
            let id = flag_val(rest, "--id").ok_or("missing --id <cs-id>")?;
            let rep = LocalBranchRepo::open(&db_path)?.close_changeset(&id)?;
            println!("{}", serde_json::to_string_pretty(&rep)?);
            if rep.was_begun {
                let db = std::path::absolute(&db_path)?;
                eprintln!(
                    "Somebody had begun to make it live. If a LiteBucket before 0.9.0 is still doing that right now, it goes live all the same. When that has ended, this shows whether it's live: litebucket changeset inspect {} --id {}",
                    litebucket_vfs::in_quotes(&db.display().to_string()),
                    litebucket_vfs::in_quotes(&id)
                );
            }
            if !rep.kept_rev_ids.is_empty() {
                eprintln!(
                    "Not removed: {}. A branch or another changeset needs that, or it's a checkpoint of your own. If you delete the branch, run `changeset close` once more.",
                    rep.kept_rev_ids.join(", ")
                );
            }
            Ok(0)
        }
        other => Err(format!("unknown `litebucket changeset` subcommand '{other}'").into()),
    }
}

fn cmd_recover(args: &[String]) -> Result<u8, Box<dyn std::error::Error + Send + Sync>> {
    let db_path = extract_local_db_path(
        args,
        &[
            "--db",
            "--from-rev",
            "--to",
            "--table",
            "--repair-branch",
            "--validate-sql",
            "--ttl",
            "--actor",
        ],
    )
    .ok_or("usage: litebucket recover <app.sqlite3> --from-rev <rev_id> [--to main] [--table <name>]... [--include-modified] [--no-fk-deps] [--validate-sql ...]...")?;
    let from_rev_id = flag_val(args, "--from-rev")
        .ok_or("missing --from-rev <rev_id> for `litebucket recover`")?;
    let target_branch = flag_val(args, "--to").unwrap_or_else(|| "main".into());
    let tables = flag_vals(args, "--table");
    let include_modified = args.iter().any(|a| a == "--include-modified");
    let include_fk_dependencies = !args.iter().any(|a| a == "--no-fk-deps");
    let validate_sql = flag_vals(args, "--validate-sql");
    let ttl_secs = match flag_val(args, "--ttl") {
        Some(v) => Some(litebucket_vfs::parse_ttl_duration_secs(&v)?),
        None => None,
    };
    let repo = LocalBranchRepo::open(&db_path)?;
    let rep = repo.recover_selective(&litebucket_vfs::RecoverSelectiveRequest {
        from_rev_id,
        target_branch,
        repair_branch_name: flag_val(args, "--repair-branch"),
        tables,
        row_pks: std::collections::BTreeMap::new(),
        include_modified,
        include_fk_dependencies,
        validate_sql,
        ttl_secs,
        actor: flag_val(args, "--actor"),
    })?;
    println!("{}", serde_json::to_string_pretty(&rep)?);
    Ok(0)
}

fn cmd_revert(args: &[String]) -> Result<u8, Box<dyn std::error::Error + Send + Sync>> {
    let db_path = extract_local_db_path(
        args,
        &[
            "--db",
            "--from-rev",
            "--to-rev",
            "--to",
            "--granularity",
            "--on-conflict",
            "--resolve",
            "--validate-sql",
        ],
    )
    .ok_or("usage: litebucket revert <app.sqlite3> --from-rev <rev_id> --to-rev <rev_id> [--to main] [--on-conflict ...] [--again] [--dry-run]")?;
    let from_rev_id = flag_val(args, "--from-rev").ok_or("missing --from-rev <rev_id>")?;
    let to_rev_id = flag_val(args, "--to-rev").ok_or("missing --to-rev <rev_id>")?;
    let target = flag_val(args, "--to").unwrap_or_else(|| "main".into());
    let opts = parse_merge_options(args)?;
    let repo = LocalBranchRepo::open(&db_path)?;
    let again = args.iter().any(|a| a == "--again");
    let rep = if again { repo.revert_revisions_again(&from_rev_id, &to_rev_id, &target, &opts) } else { repo.revert_revisions(&from_rev_id, &to_rev_id, &target, &opts) }?;
    println!("{}", serde_json::to_string_pretty(&rep)?);
    if let Some(at) = rep.reverted_before_at_ms {
        let rows = rep.rows_updated + rep.rows_inserted + rep.rows_deleted;
        let what_now = match rep.mode.as_str() {
            "conflict" | "revert" => String::new(),
            _ if rows == 0 => ". There is nothing left to do".into(),
            "dry_run" if again => format!(". Since then, somebody has changed {rows} of its row(s) again"),
            _ => format!(". Since then, somebody has changed {rows} of its row(s) again. Without --again, those stay as they are"),
        };
        let line = format!("this change was taken back before, at {}{what_now}", litebucket_vfs::ops::format_ts_iso(at));
        litebucket_vfs::vfs::say_on_stderr(&line, Instant::now() + Duration::from_secs(1));
    }
    say_how_to_decide(&rep.conflicts, "revert", Some(repo.main_path()));
    say_what_goes_along(&rep.gone_with_tables, &rep.tables_dropped, rep.applied);
    Ok(if matches!(rep.mode.as_str(), "conflict" | "set_again") { 2 } else { 0 })
}

fn cmd_audit(args: &[String]) -> Result<u8, Box<dyn std::error::Error + Send + Sync>> {
    let db_path = extract_local_db_path(args, &["--db", "--limit"])
        .ok_or("usage: litebucket audit <app.sqlite3> [--limit <N>]")?;
    let limit = match flag_val(args, "--limit") {
        Some(v) => v.parse::<usize>().map_err(|_| format!("invalid --limit '{v}'"))?,
        None => 50,
    };
    let repo = LocalBranchRepo::open(&db_path)?;
    let entries = repo.list_audit_log(limit)?;
    println!("{}", serde_json::to_string_pretty(&entries)?);
    Ok(0)
}

fn cmd_mcp(args: &[String]) -> Result<u8, Box<dyn std::error::Error + Send + Sync>> {
    let root_raw = flag_val(args, "--root")
        .ok_or("usage: litebucket mcp --stdio --root <dir> [--profile observer|sandbox|operator|admin] [--actor <name>] [--allow-db <name>]... [--policy-file <path>] [--deny-table <tbl>]...")?;
    let profile_raw = flag_val(args, "--profile").unwrap_or_else(|| "observer".into());
    let profile = mcp::McpProfile::parse(&profile_raw)?;
    let mut cfg = mcp::McpServerConfig::new(PathBuf::from(root_raw), profile);
    if let Some(actor) = flag_val(args, "--actor") {
        cfg.actor = actor;
    }
    let allow_dbs = flag_vals(args, "--allow-db");
    if !allow_dbs.is_empty() {
        cfg.allowed_dbs = Some(allow_dbs.into_iter().collect());
    }
    if let Some(policy_path) = flag_val(args, "--policy-file") {
        let raw = std::fs::read_to_string(&policy_path)?;
        cfg.policy = serde_json::from_str(&raw)?;
    }
    for tbl in flag_vals(args, "--deny-table") {
        cfg.policy.table_policy.denied_tables.insert(tbl);
    }
    let allow_tables = flag_vals(args, "--allow-table");
    if !allow_tables.is_empty() {
        cfg.policy.table_policy.allowed_tables = Some(allow_tables.into_iter().collect());
    }
    let allow_branches = flag_vals(args, "--allow-branch");
    if !allow_branches.is_empty() {
        cfg.policy.allowed_branches = Some(allow_branches.into_iter().collect());
    }
    if let Some(tok) = flag_val(args, "--require-apply-token") {
        cfg.policy.require_approval_token_for_apply = Some(tok);
    }
    if let Some(tok) = flag_val(args, "--require-restore-token") {
        cfg.policy.require_approval_token_for_restore = Some(tok);
    }
    if let Some(ms_raw) = flag_val(args, "--query-timeout-ms") {
        cfg.query_timeout_ms = ms_raw
            .parse::<u64>()
            .map_err(|_| format!("invalid --query-timeout-ms '{ms_raw}'"))?;
    }
    let server = mcp::McpServer::new(cfg)?;
    server.run_stdio()?;
    Ok(0)
}

fn cmd_init(args: &[String]) -> Result<u8, Box<dyn std::error::Error + Send + Sync>> {
    if let Some(db_path) = extract_local_db_path(args, &["--db"]) {
        let (repo, rev) = LocalBranchRepo::init(&db_path)?;
        println!(
            "{}",
            serde_json::to_string_pretty(&serde_json::json!({
                "mode": "local",
                "db_path": repo.main_path().display().to_string(),
                "catalog_dir": repo.catalog_dir().display().to_string(),
                "initial_revision": rev,
            }))?
        );
        return Ok(0);
    }
    let write = args.iter().any(|a| a == "--write");
    let cwd = std::env::current_dir()?;
    let is_rails = cwd.join("Gemfile").exists() && cwd.join("config/database.yml").exists();
    let is_laravel_rust = cwd
        .join("Cargo.toml")
        .exists()
        && std::fs::read_to_string(cwd.join("Cargo.toml"))
            .map(|s| s.contains("laravel-rust"))
            .unwrap_or(false);

    let stack = if is_rails {
        "rails"
    } else if is_laravel_rust {
        "laravel-rust"
    } else {
        "generic"
    };

    let mut written_files: Vec<String> = Vec::new();
    let env_template = r#"# LiteBucket S3 / Cloudflare R2 Configuration (3 required vars for AWS S3)
LITEBUCKET_BUCKET=my-app-sqlite
AWS_ACCESS_KEY_ID=<ACCESS_KEY_ID>
AWS_SECRET_ACCESS_KEY=<SECRET_ACCESS_KEY>
# Optional: custom endpoint for Cloudflare R2 / MinIO (omit for standard AWS S3)
# AWS_ENDPOINT_URL=https://<ACCOUNT_ID>.r2.cloudflarestorage.com
# Optional: client-side AES-256-GCM encryption (64-char hex, base64, or pass:<secret>)
# LITEBUCKET_ENCRYPTION_KEY=
"#;

    let next_steps: Vec<&str> = match stack {
        "rails" => vec![
            "Persistent VPS / Kamal: add `gem \"litebucket\", require: false`, add a `replicator:` role with `cmd: bundle exec litebucket-replicate`, and set `LITEBUCKET_BUCKET`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` (or `LITEBUCKET_ACCESS_KEY_ID` / `LITEBUCKET_SECRET_ACCESS_KEY` to isolate from other AWS services).",
            "Ephemeral cloud (zero disk): add `gem \"litebucket\"`, set `DATABASE_URL=litebucket://myapp/primary`, and point `config/database.yml` production at `LiteBucket.database_uri_from_env(\"myapp/primary\")`.",
            "Run `litebucket doctor` to verify S3/R2 conditional-write & Range support.",
        ],
        "laravel-rust" => vec![
            "Add `laravel-litebucket` to Cargo.toml and call `.with_litebucket()` in `laravel::Application::configure()`.",
            "Ephemeral cloud: set `DATABASE_URL=litebucket://prod/main` plus your bucket credentials (0 S3 vars needed on Laravel Cloud).",
            "Persistent VPS: keep `DATABASE_URL=sqlite:///data/production.sqlite3` and run `litebucket replicate /data -- ./your-app`.",
            "Run `litebucket doctor` to verify S3/R2 conditional-write & Range support.",
        ],
        _ => vec![
            "Persistent VPS: replicate local SQLite with `litebucket replicate /data -- ./your-app`.",
            "Ephemeral cloud VFS: wrap with `litebucket run -- ./your-app`. It sets `DATABASE_URL=litebucket://<prefix>`, turns on the write lease, and in a deploy the new server waits until the old app has ended.",
            "Run `litebucket doctor` to verify S3/R2 CAS + Range support.",
        ],
    };

    if write {
        let env_path = cwd.join(".env.litebucket.example");
        if !env_path.exists() {
            std::fs::write(&env_path, env_template)?;
            written_files.push(".env.litebucket.example".into());
        }
    }

    println!(
        "{}",
        serde_json::to_string_pretty(&serde_json::json!({
            "detected_stack": stack,
            "write_mode": write,
            "written_files": written_files,
            "next_steps": next_steps,
        }))?
    );
    Ok(0)
}

async fn cmd_bench(args: &[String]) -> Result<u8, Box<dyn std::error::Error + Send + Sync>> {
    let s3_cfg = S3Config::from_env()?;
    let base_prefix = flag_val(args, "--prefix")
        .unwrap_or_else(|| format!("_ephemeral_bench/{}", &uuid::Uuid::new_v4().to_string()[..8]));

    let report = tokio::task::spawn_blocking(move || -> Result<serde_json::Value, String> {
        // 1. Strict mode benchmark (20 autocommit INSERTs)
        let strict_prefix = format!("{base_prefix}/strict");
        let mut s_opts = S3VfsOptions::new(&strict_prefix);
        s_opts.sync_mode = SyncMode::Strict;
        let strict_db = S3SqliteDb::open(s3_cfg.clone(), s_opts).map_err(|e| e.to_string())?;
        strict_db
            .conn()
            .execute_batch("CREATE TABLE bench (id INTEGER PRIMARY KEY, pad TEXT NOT NULL);")
            .map_err(|e| e.to_string())?;
        strict_db.reset_s3_metrics();
        let t0 = Instant::now();
        for i in 1..=20i64 {
            strict_db
                .conn()
                .execute("INSERT INTO bench VALUES (?1, ?2)", (i, "x".repeat(256)))
                .map_err(|e| e.to_string())?;
        }
        let strict_total_ms = t0.elapsed().as_secs_f64() * 1000.0;
        let strict_puts = strict_db.stats().s3.put_requests;
        drop(strict_db);

        // 2. Batched mode benchmark (200 autocommit INSERTs + explicit flush)
        let batched_prefix = format!("{base_prefix}/batched");
        let mut b_opts = S3VfsOptions::new(&batched_prefix);
        b_opts.sync_mode = SyncMode::Batched;
        b_opts.flush_interval_ms = 0;
        b_opts.flush_max_pages = 512;
        let batched_db = S3SqliteDb::open(s3_cfg.clone(), b_opts).map_err(|e| e.to_string())?;
        batched_db
            .conn()
            .execute_batch("CREATE TABLE bench (id INTEGER PRIMARY KEY, pad TEXT NOT NULL);")
            .map_err(|e| e.to_string())?;
        batched_db.flush().map_err(|e| e.to_string())?;
        batched_db.reset_s3_metrics();
        let pad = "p".repeat(1500);
        let t1 = Instant::now();
        for i in 1..=200i64 {
            batched_db
                .conn()
                .execute("INSERT INTO bench VALUES (?1, ?2)", (i, &pad))
                .map_err(|e| e.to_string())?;
        }
        let batched_local_ms = t1.elapsed().as_secs_f64() * 1000.0;
        let t2 = Instant::now();
        batched_db.flush().map_err(|e| e.to_string())?;
        let batched_flush_ms = t2.elapsed().as_secs_f64() * 1000.0;
        let batched_puts = batched_db.stats().s3.put_requests;
        let db_logical_bytes = batched_db.stats().db_logical_bytes;
        drop(batched_db);

        // 3. Cold lazy boot + L1 RAM vs L2 Ephemeral-SSD vs L3 S3 Range read profile
        let t_cold = Instant::now();
        let mut r_opts = S3VfsOptions::new(&batched_prefix);
        r_opts.cache_pages = 4; // Tiny 16 KB L1 RAM cache to force L2 SSD hits!
        r_opts.disk_cache_bytes = 32 * 1024 * 1024; // 32 MB L2 ephemeral-SSD cache
        let cold_db = S3SqliteDb::open(s3_cfg.clone(), r_opts).map_err(|e| e.to_string())?;
        let cold_boot_ms = t_cold.elapsed().as_secs_f64() * 1000.0;

        // First scan populates L2 SSD from L3 S3
        let t_l3 = Instant::now();
        let cnt1: i64 = cold_db
            .conn()
            .query_row("SELECT COUNT(*) FROM bench", [], |r| r.get(0))
            .map_err(|e| e.to_string())?;
        let l3_scan_ms = t_l3.elapsed().as_secs_f64() * 1000.0;
        let l3_range_gets = cold_db.stats().s3.range_requests;

        // Second scan (with tiny 4-page L1 RAM cache): MUST hit L2 ephemeral-SSD with ZERO new S3 Range GETs!
        cold_db.reset_s3_metrics();
        let t_l2 = Instant::now();
        let cnt2: i64 = cold_db
            .conn()
            .query_row("SELECT COUNT(*) FROM bench", [], |r| r.get(0))
            .map_err(|e| e.to_string())?;
        let l2_scan_ms = t_l2.elapsed().as_secs_f64() * 1000.0;
        let post_stats = cold_db.stats();

        Ok(serde_json::json!({
            "ok": cnt1 == 200 && cnt2 == 200 && post_stats.s3.range_requests == 0 && post_stats.disk_cache_hits > 0,
            "prefix": base_prefix,
            "db_logical_bytes": db_logical_bytes,
            "strict_20_inserts_ms": (strict_total_ms * 100.0).round() / 100.0,
            "strict_ms_per_insert": ((strict_total_ms / 20.0) * 1000.0).round() / 1000.0,
            "strict_s3_puts": strict_puts,
            "batched_200_inserts_ms": (batched_local_ms * 100.0).round() / 100.0,
            "batched_ms_per_insert": ((batched_local_ms / 200.0) * 1000.0).round() / 1000.0,
            "batched_flush_ms": (batched_flush_ms * 100.0).round() / 100.0,
            "batched_s3_puts": batched_puts,
            "cold_boot_ms": (cold_boot_ms * 100.0).round() / 100.0,
            "l3_cold_scan_ms": (l3_scan_ms * 100.0).round() / 100.0,
            "l3_range_gets": l3_range_gets,
            "l2_ssd_warm_scan_ms": (l2_scan_ms * 100.0).round() / 100.0,
            "l2_ssd_hits": post_stats.disk_cache_hits,
            "l2_ssd_cached_pages": post_stats.disk_cache_pages,
            "s3_range_gets_on_l2_warm_scan": post_stats.s3.range_requests,
        }))
    })
    .await??;

    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(if report["ok"].as_bool().unwrap_or(false) { 0 } else { 1 })
}

fn flag_val(args: &[String], name: &str) -> Option<String> {
    let eq_prefix = format!("{name}=");
    let mut i = 0;
    while i < args.len() {
        if args[i] == name {
            return args.get(i + 1).cloned();
        }
        if let Some(val) = args[i].strip_prefix(&eq_prefix) {
            return Some(val.to_string());
        }
        i += 1;
    }
    None
}

fn env_non_empty(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

/// `None`: nothing names the database.
fn resolve_explicit_prefix_from<F>(args: &[String], get: F) -> Result<Option<String>, String>
where
    F: Fn(&str) -> Option<String>,
{
    let given = |name: Option<String>| name.map(|s| s.trim().to_string()).filter(|s| !s.is_empty());
    if let Some(prefix) = given(flag_val(args, "--prefix")) {
        return Ok(Some(prefix));
    }
    // An address for many databases names none. Then the next variable does, as it always has.
    let named = given(get("LITEBUCKET_PREFIX")).or_else(|| given(get("S3_PREFIX")));
    if let Some(url) = given(get("DATABASE_URL"))
        && !(named.is_some() && litebucket_vfs::is_for_many_databases(&url))
        && let Some(prefix) = litebucket_vfs::prefix_in_database_url(&url, given(get("LITEBUCKET_PREFIX")).as_deref())?
    {
        // Until v0.9.0, `run` and `replicate` go on without such an address, see [`prefix_for_an_app`]. A command that took it would
        // look at another database than the one they work on.
        if !url.starts_with("litebucket:") && named.as_ref() != Some(&prefix) {
            return Err("DATABASE_URL begins with LITEBUCKET: in capital letters, and `litebucket` can't use that. Write litebucket: in small letters".into());
        }
        return Ok(Some(prefix));
    }
    Ok(named)
}

fn resolve_prefix_from<F>(args: &[String], get: F) -> Result<String, String>
where
    F: Fn(&str) -> Option<String>,
{
    if let Some(prefix) = resolve_explicit_prefix_from(args, get)? {
        return Ok(prefix);
    }
    if args.iter().any(|a| a == "--prefix" || a.starts_with("--prefix=")) {
        return Err("--prefix is empty, and nothing else names the database".into());
    }
    Ok("app/db".into())
}

fn resolve_tenant_key_id(args: &[String]) -> Option<String> {
    flag_val(args, "--tenant-key-id")
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .or_else(|| env_non_empty("LITEBUCKET_TENANT_KEY_ID"))
}

fn resolve_encryption_key(args: &[String]) -> Result<Option<EncryptionKey>, String> {
    let base_key = EncryptionKey::from_env()?;
    let tenant_key_id = resolve_tenant_key_id(args);
    match (base_key, tenant_key_id) {
        (Some(k), Some(tid)) => Ok(Some(k.derive_for_tenant(&tid)?)),
        (Some(k), None) => Ok(Some(k)),
        (None, _) => Ok(None),
    }
}

async fn cmd_verify(args: &[String]) -> Result<u8, Box<dyn std::error::Error + Send + Sync>> {
    if let Some(db_path) = extract_local_db_path(args, &["--db", "--target"]) {
        let target = flag_val(args, "--target").unwrap_or_else(|| "main".into());
        let repo = LocalBranchRepo::open(&db_path)?;
        let rep = repo.verify(&target)?;
        println!("{}", serde_json::to_string_pretty(&rep)?);
        return Ok(if rep.ok { 0 } else { 1 });
    }
    let s3_cfg = S3Config::from_env()?;
    let prefix = that_is_there(&s3_cfg, default_prefix(args)?).await?;
    let eff_key = resolve_encryption_key(args)?;
    let sample_pages = flag_val(args, "--sample-pages").and_then(|s| s.trim().parse::<u32>().ok());
    let deep = args.iter().any(|a| a == "--deep") || sample_pages.is_some();

    if deep {
        // Zero-disk streaming deep verify: checks manifest + every chunk/LTX CRC64 + decrypts
        // and hashes every page (or sampled pages) directly from S3/R2 without touching local disk.
        let report = tokio::task::spawn_blocking(move || -> Result<serde_json::Value, String> {
            let store: Arc<dyn litebucket_cas::BlockingObjectStore> =
                Arc::new(BlockingS3Client::new(s3_cfg).map_err(|e| e.to_string())?);
            let rep = verify_prefix_streaming_with_store(store, &prefix, sample_pages, eff_key)
                .map_err(|e| e.to_string())?;
            serde_json::to_value(rep).map_err(|e| e.to_string())
        })
        .await??;
        println!("{}", serde_json::to_string_pretty(&report)?);
        return Ok(if report["ok"].as_bool().unwrap_or(false) { 0 } else { 1 });
    }

    // Stream-pull snapshot chunks + every LTX delta in parallel (verifying every LTX1 header,
    // CRC64 checksum, and AES-GCM tag) to a temporary file, then run `PRAGMA integrity_check`
    // locally at NVMe speed (seconds even on 500 MB - multi-GB DBs!).
    let report = tokio::task::spawn_blocking(move || -> Result<serde_json::Value, String> {
        let started = std::time::Instant::now();
        let store: Arc<dyn litebucket_cas::BlockingObjectStore> =
            Arc::new(BlockingS3Client::new(s3_cfg).map_err(|e| e.to_string())?);
        let tmp_path = std::env::temp_dir().join(format!(
            "litebucket-verify-{}.sqlite3",
            uuid::Uuid::new_v4()
        ));
        struct VerifyTmpGuard(std::path::PathBuf);
        impl Drop for VerifyTmpGuard {
            fn drop(&mut self) {
                let _ = std::fs::remove_file(&self.0);
                for suffix in ["-wal", "-shm", "-journal"] {
                    let mut sidecar = self.0.as_os_str().to_os_string();
                    sidecar.push(suffix);
                    let _ = std::fs::remove_file(std::path::PathBuf::from(sidecar));
                }
            }
        }
        let _tmp_guard = VerifyTmpGuard(tmp_path.clone());
        let rep = pull_sqlite_file_with_store_opts(
            Arc::clone(&store),
            &prefix,
            &tmp_path,
            None,
            eff_key.clone(),
        )
        .map_err(|e| e.to_string())?;
        // Also verify every retained historical LTX frame's CRC64 & chain integrity!
        let mut opts = S3VfsOptions::new(&prefix);
        opts.encryption_key = eff_key;
        opts.warmup_mode = litebucket_vfs::WarmupMode::Off;
        let db = S3SqliteDb::open_with_store(store, opts).map_err(|e| e.to_string())?;
        let ltx_chain_max_txid = db.verify_ltx_chain().map_err(|e| e.to_string())?;
        let non_empty = rep.txid > 0 && rep.commit_pages > 0;
        Ok(serde_json::json!({
            "ok": non_empty && rep.integrity_check == "ok",
            "prefix": rep.prefix,
            "integrity_check": if non_empty { rep.integrity_check } else { "empty prefix (no database found)".to_string() },
            "verified_ltx_max_txid": ltx_chain_max_txid.max(rep.txid),
            "commit_pages": rep.commit_pages,
            "page_size": rep.page_size,
            "bytes_verified": rep.bytes_written,
            "db_checksum": rep.db_checksum.map(|c| format!("{c:016x}")),
            "elapsed_ms": started.elapsed().as_millis() as u64,
        }))
    })
    .await??;

    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(if report["ok"].as_bool().unwrap_or(false) { 0 } else { 1 })
}

async fn cmd_repair(args: &[String]) -> Result<u8, Box<dyn std::error::Error + Send + Sync>> {
    let s3_cfg = S3Config::from_env()?;
    let prefix = that_is_there(&s3_cfg, default_prefix(args)?).await?;
    let eff_key = resolve_encryption_key(args)?;

    let report = tokio::task::spawn_blocking(move || -> Result<serde_json::Value, String> {
        let started = std::time::Instant::now();
        let store: Arc<dyn litebucket_cas::BlockingObjectStore> =
            Arc::new(BlockingS3Client::new(s3_cfg).map_err(|e| e.to_string())?);
        let rep = repair_prefix_with_store_opts(store, &prefix, eff_key, None)
            .map_err(|e| e.to_string())?;
        Ok(serde_json::json!({
            "ok": rep.ok,
            "repaired": rep.repaired,
            "prefix": rep.prefix,
            "action": rep.action,
            "before_errors": rep.before_errors,
            "after_errors": rep.after_errors,
            "txid": rep.txid,
            "commit_pages": rep.commit_pages,
            "elapsed_ms": started.elapsed().as_millis() as u64,
        }))
    })
    .await??;

    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(if report["ok"].as_bool().unwrap_or(false) { 0 } else { 1 })
}

/// For a command that needs a database which is there already. If there's none, the most likely reason is a typo in the name.
async fn that_is_there(s3_cfg: &S3Config, prefix: String) -> Result<String, String> {
    let s3_cfg = s3_cfg.clone();
    let look = move || {
        let (bucket, store) = (s3_cfg.bucket.clone(), BlockingS3Client::new(s3_cfg).map_err(|e| e.to_string())?);
        // The open after this one doesn't ask again.
        match litebucket_vfs::s3_prefix_exists_and_prefetch(&store, &bucket, &prefix).map_err(|e| e.to_string())? {
            true => Ok(prefix),
            false => Err(litebucket_vfs::no_such_database(&store, &prefix)),
        }
    };
    tokio::task::spawn_blocking(look).await.map_err(|e| e.to_string())?
}

async fn cmd_compact(args: &[String]) -> Result<u8, Box<dyn std::error::Error + Send + Sync>> {
    let s3_cfg = S3Config::from_env()?;
    let prefix = that_is_there(&s3_cfg, default_prefix(args)?).await?;
    let retain: u64 = flag_val(args, "--retain")
        .or_else(|| env_non_empty("LITEBUCKET_RETAIN_TXIDS"))
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(32);

    let retain_hours: u64 = flag_val(args, "--retain-hours")
        .or_else(|| env_non_empty("LITEBUCKET_RETAIN_HOURS"))
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(168);
    let tenant_key_id = resolve_tenant_key_id(args);

    let report = tokio::task::spawn_blocking(move || -> Result<serde_json::Value, String> {
        let mut opts = S3VfsOptions::new(&prefix);
        opts.retain_txids = retain;
        opts.retain_duration_secs = retain_hours.saturating_mul(3_600);
        opts.encryption_key = EncryptionKey::from_env()?;
        opts.tenant_key_id = tenant_key_id;
        opts.create_bucket = false;
        let db = S3SqliteDb::open(s3_cfg, opts).map_err(|e| e.to_string())?;
        let rep = db.compact_and_gc().map_err(|e| e.to_string())?;
        Ok(serde_json::to_value(rep).unwrap())
    })
    .await??;

    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(0)
}

fn resolve_cli_target_txid(
    s3_cfg: &S3Config,
    prefix: &str,
    txid_flag: Option<String>,
    at_flag: Option<String>,
) -> Result<Option<(u64, Option<String>)>, String> {
    if let Some(t) = txid_flag {
        let n: u64 = t.parse().map_err(|e| format!("invalid --txid: {e}"))?;
        return Ok(Some((n, None)));
    }
    if let Some(at_spec) = at_flag {
        use std::io::Write as _;
        let now_ms = chrono::Utc::now().timestamp_millis();
        let target_ms = parse_pitr_timestamp(&at_spec, now_ms)?;
        let resolved = resolve_txid_at_timestamp(s3_cfg.clone(), prefix, target_ms)
            .map_err(|e| e.to_string())?
            .ok_or_else(|| {
                format!(
                    "no historical LTX frame found at or before '{at_spec}'. `litebucket history --prefix {prefix}` lists what \
                     can be restored, and `--txid` takes one of those"
                )
            })?;
        // It can be much older: nobody wrote, or cleanup has merged the commits after it.
        let _ = writeln!(
            std::io::stderr(),
            "--at {at_spec}: taking the state of {} (txid {}), the last one until then that can still be restored.",
            resolved.timestamp_iso, resolved.txid
        );
        return Ok(Some((resolved.txid, Some(resolved.timestamp_iso))));
    }
    Ok(None)
}

async fn cmd_history(args: &[String]) -> Result<u8, Box<dyn std::error::Error + Send + Sync>> {
    let s3_cfg = S3Config::from_env()?;
    let prefix = that_is_there(&s3_cfg, default_prefix(args)?).await?;
    let limit = flag_val(args, "--limit").and_then(|s| s.trim().parse::<usize>().ok());

    let frames = tokio::task::spawn_blocking(move || {
        list_ltx_history(s3_cfg, &prefix).map_err(|e| e.to_string())
    })
    .await??;
    let out: Vec<_> = match limit {
        Some(n) if frames.len() > n => frames[frames.len() - n..].to_vec(),
        _ => frames,
    };
    println!("{}", serde_json::to_string_pretty(&out)?);
    Ok(0)
}

async fn cmd_pitr(args: &[String]) -> Result<u8, Box<dyn std::error::Error + Send + Sync>> {
    let s3_cfg = S3Config::from_env()?;
    let prefix = that_is_there(&s3_cfg, default_prefix(args)?).await?;
    let txid_flag = flag_val(args, "--txid");
    let at_flag = flag_val(args, "--at");
    if txid_flag.is_none() && at_flag.is_none() {
        return Err("missing --txid <N> or --at <ISO8601|-5m>".into());
    }
    let sql = flag_val(args, "--sql")
        .unwrap_or_else(|| "PRAGMA integrity_check;".into());
    let tenant_key_id = resolve_tenant_key_id(args);

    let report = tokio::task::spawn_blocking(move || -> Result<serde_json::Value, String> {
        let (txid, resolved_ts) = resolve_cli_target_txid(&s3_cfg, &prefix, txid_flag, at_flag)?
            .ok_or_else(|| "missing --txid or --at".to_string())?;
        let mut opts = S3VfsOptions::new(&prefix);
        opts.pin_txid = Some(txid);
        opts.encryption_key = EncryptionKey::from_env()?;
        opts.tenant_key_id = tenant_key_id;
        let db = S3SqliteDb::open(s3_cfg, opts).map_err(|e| e.to_string())?;
        let _ = db
            .conn()
            .set_limit(rusqlite::limits::Limit::SQLITE_LIMIT_ATTACHED, 0);
        let _ = db
            .conn()
            .set_db_config(rusqlite::config::DbConfig::SQLITE_DBCONFIG_DEFENSIVE, true);
        let _ = db.conn().execute_batch("PRAGMA query_only = ON;");
        let val: String = db
            .conn()
            .query_row(&sql, [], |r| {
                if let Ok(n) = r.get::<_, i64>(0) {
                    Ok(n.to_string())
                } else {
                    r.get::<_, String>(0)
                }
            })
            .map_err(|e| e.to_string())?;
        Ok(serde_json::json!({
            "prefix": prefix,
            "pin_txid": txid,
            "resolved_timestamp": resolved_ts,
            "sql": sql,
            "result": val,
        }))
    })
    .await??;

    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(0)
}

async fn cmd_restore(args: &[String]) -> Result<u8, Box<dyn std::error::Error + Send + Sync>> {
    if let Some(db_path) =
        extract_local_db_path(args, &["--db", "--rev", "--to", "--expect-head"])
    {
        let rev_id = flag_val(args, "--rev")
            .ok_or("usage: litebucket restore <app.sqlite3> --rev <rev_id> [--to main] [--expect-head <rev_id>]")?;
        let target = flag_val(args, "--to").unwrap_or_else(|| "main".into());
        let expected_head_rev_id = flag_val(args, "--expect-head");
        let repo = LocalBranchRepo::open(&db_path)?;
        let rep = repo.restore_revision_with_options(
            &rev_id,
            &target,
            &litebucket_vfs::RestoreOptions {
                expected_head_rev_id,
            },
            &litebucket_vfs::RestoreBarrierHooks::default(),
        )?;
        let before = &rep.pre_restore_rev.rev_id;
        let say = |line: &str| litebucket_vfs::vfs::say_on_stderr(line, std::time::Instant::now() + std::time::Duration::from_secs(1));
        // Before counting: whoever doesn't wait for that has to know that it's done, and how to go back.
        let db = litebucket_vfs::in_quotes(&repo.main_path().display().to_string());
        say(&format!("Restored. The database as it was before: litebucket restore {db} --rev {before} --to {}", litebucket_vfs::in_quotes(&target)));
        let mut report = serde_json::to_value(&rep)?;
        // The app can write again. If nobody can count, or not in time, that's no reason to call it failed.
        if let Ok(litebucket_vfs::RowsOverwritten { rows_gone: gone, rows_back: back, rows_changed: changed }) =
            repo.count_changes(before, &rep.restored_rev.rev_id, std::time::Duration::from_secs(10))
        {
            (report["rows_gone"], report["rows_back"], report["rows_changed"]) = (gone.into(), back.into(), changed.into());
            say(&format!("{gone} row(s) are gone, {back} came back, and {changed} have their old values again"));
        }
        println!("{}", serde_json::to_string_pretty(&report)?);
        return Ok(0);
    }
    let s3_cfg = S3Config::from_env()?;
    let prefix = that_is_there(&s3_cfg, default_prefix(args)?).await?;
    let txid_flag = flag_val(args, "--txid");
    let at_flag = flag_val(args, "--at");
    if txid_flag.is_none() && at_flag.is_none() {
        return Err("usage: litebucket restore --prefix <p> (--txid <N> | --at <ISO8601|-5m>)".into());
    }
    let key = resolve_encryption_key(args)?;

    let report = tokio::task::spawn_blocking(move || -> Result<serde_json::Value, String> {
        let (txid, _) = resolve_cli_target_txid(&s3_cfg, &prefix, txid_flag, at_flag)?
            .ok_or_else(|| "missing --txid or --at".to_string())?;
        let client = Arc::new(BlockingS3Client::new(s3_cfg).map_err(|e| e.to_string())?);
        let rep = restore_in_place_with_store(client, &prefix, txid, key)
            .map_err(|e| e.to_string())?;
        Ok(serde_json::to_value(rep).unwrap())
    })
    .await??;
    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(0)
}

async fn cmd_clone(
    args: &[String],
    default_virtual_branch: bool,
) -> Result<u8, Box<dyn std::error::Error + Send + Sync>> {
    if default_virtual_branch
        && let Some(db_path) = extract_local_db_path(
            args,
            &["--db", "--from", "--to", "--rev", "--ttl"],
        )
    {
        let from_branch = flag_val(args, "--from").unwrap_or_else(|| "main".into());
        let to_branch = flag_val(args, "--to").ok_or(
            "usage: litebucket branch <app.sqlite3> --to <name> [--from main] [--rev <id>] [--ttl <dur>] [--force]",
        )?;
        let from_rev = flag_val(args, "--rev");
        let ttl_secs = match flag_val(args, "--ttl") {
            Some(raw) => Some(litebucket_vfs::parse_ttl_duration_secs(&raw)?),
            None => None,
        };
        let force = args.iter().any(|a| a == "--force");
        let repo = LocalBranchRepo::open_or_init(&db_path)?;
        let rep = repo.branch(
            &from_branch,
            &to_branch,
            from_rev.as_deref(),
            ttl_secs,
            force,
        )?;
        println!("{}", serde_json::to_string_pretty(&rep)?);
        return Ok(0);
    }
    let s3_cfg = S3Config::from_env()?;
    let from_prefix = match flag_val(args, "--from").map(|s| s.trim().to_string()).filter(|s| !s.is_empty()) {
        Some(from) => Some(from),
        None => resolve_explicit_prefix_from(args, |k| std::env::var(k).ok()).map_err(litebucket_vfs::nothing_was_done)?,
    };
    let from_prefix = from_prefix
        .ok_or("usage: litebucket clone|branch --from <src_prefix> --to <dst_prefix> [--txid N | --at ts] [--redact file.sql] [--copy] [--force]")?;
    let to_prefix = flag_val(args, "--to")
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .ok_or("missing --to <dst_prefix>")?;
    let txid_flag = flag_val(args, "--txid");
    let at_flag = flag_val(args, "--at");
    let redact_path = flag_val(args, "--redact").map(PathBuf::from);
    let force = args.iter().any(|a| a == "--force");
    let materialize_copy = args.iter().any(|a| a == "--copy" || a == "--materialize");
    let ttl_secs = match flag_val(args, "--ttl") {
        Some(raw) => Some(litebucket_vfs::parse_ttl_duration_secs(&raw)?),
        None => None,
    };
    let from_prefix = that_is_there(&s3_cfg, from_prefix).await?;
    let use_virtual_branch = default_virtual_branch && !materialize_copy && redact_path.is_none();

    let base_key = EncryptionKey::from_env()?;
    let shared_tid = resolve_tenant_key_id(args);
    let src_tid = flag_val(args, "--src-tenant-key-id")
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .or_else(|| shared_tid.clone());
    let dst_tid = flag_val(args, "--dst-tenant-key-id")
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .or(shared_tid);
    let src_key = match (&base_key, &src_tid) {
        (Some(k), Some(tid)) => Some(k.derive_for_tenant(tid)?),
        (Some(k), None) => Some(k.clone()),
        (None, _) => None,
    };
    let dst_key = match (&base_key, &dst_tid) {
        (Some(k), Some(tid)) => Some(k.derive_for_tenant(tid)?),
        (Some(k), None) => Some(k.clone()),
        (None, _) => None,
    };
    let same_key = src_tid == dst_tid;

    let report = tokio::task::spawn_blocking(move || -> Result<serde_json::Value, String> {
        let pin_txid = resolve_cli_target_txid(&s3_cfg, &from_prefix, txid_flag, at_flag)?
            .map(|(t, _)| t);
        let redact_sql = match redact_path {
            Some(ref p) => Some(read_redact_sql(p).map_err(|e| e.to_string())?),
            None => None,
        };
        let client = Arc::new(BlockingS3Client::new(s3_cfg).map_err(|e| e.to_string())?);
        let rep = if use_virtual_branch {
            litebucket_vfs::branch_sqlite_prefix_with_store_ttl(
                client,
                &from_prefix,
                &to_prefix,
                pin_txid,
                force,
                src_key,
                dst_key,
                same_key,
                ttl_secs,
            )
            .map_err(|e| e.to_string())?
        } else {
            clone_sqlite_prefix_with_store_keys(
                client,
                &from_prefix,
                &to_prefix,
                pin_txid,
                redact_sql.as_deref(),
                force,
                src_key,
                dst_key,
                same_key,
            )
            .map_err(|e| e.to_string())?
        };
        Ok(serde_json::to_value(rep).unwrap())
    })
    .await??;
    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(0)
}

async fn cmd_tail(args: &[String]) -> Result<u8, Box<dyn std::error::Error + Send + Sync>> {
    let s3_cfg = S3Config::from_env()?;
    let prefix = default_prefix(args)?;
    let mut cursor: u64 = flag_val(args, "--since-txid")
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let poll_ms: u64 = flag_val(args, "--poll-ms")
        .and_then(|s| s.parse().ok())
        .unwrap_or(500)
        .max(50);
    let once = args.iter().any(|a| a == "--once");
    let webhook = match flag_val(args, "--webhook") {
        Some(raw) => {
            let parsed = reqwest::Url::parse(raw.trim())
                .map_err(|_| format!("invalid --webhook URL: {raw:?}"))?;
            let origin = match parsed.port() {
                Some(p) => format!(
                    "{}://{}:{p}",
                    parsed.scheme(),
                    parsed.host_str().unwrap_or("")
                ),
                None => format!("{}://{}", parsed.scheme(), parsed.host_str().unwrap_or("")),
            };
            if !parsed.username().is_empty() || parsed.password().is_some() {
                return Err("--webhook URL must not contain userinfo".into());
            }
            litebucket_vfs::validate_http_origin_no_ssrf(&origin)
                .map_err(|e| format!("unsafe --webhook URL {raw:?}: {e}"))?;
            Some(parsed.to_string())
        }
        None => None,
    };
    let http = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(Duration::from_secs(5))
        .timeout(Duration::from_secs(15))
        .build()?;
    let store = tokio::task::spawn_blocking(move || BlockingS3Client::new(s3_cfg))
        .await??;
    let store = Arc::new(store);

    loop {
        let store_c = Arc::clone(&store);
        let pref_c = prefix.clone();
        let events = tokio::task::spawn_blocking(move || {
            poll_cdc_events_with_store(store_c, &pref_c, cursor).map_err(|e| e.to_string())
        })
        .await??;

        for ev in events {
            cursor = ev.txid;
            let line = serde_json::to_string(&ev)?;
            println!("{line}");
            if let Some(ref url) = webhook
                && let Err(e) = http
                    .post(url)
                    .header("content-type", "application/json")
                    .body(line)
                    .send()
                    .await
            {
                warn!(webhook = %url, error = %e, "CDC webhook delivery failed");
            }
        }
        if once {
            break;
        }
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_millis(poll_ms)) => {}
            _ = tokio::signal::ctrl_c() => break,
        }
    }
    Ok(0)
}

/// Universal automatic write-forwarding proxy for horizontal multi-replica scaling on ONE single
/// SQLite file: serves GET/HEAD/OPTIONS locally on every replica at sub-ms latency, and forwards
/// POST/PUT/PATCH/DELETE directly to the current `{prefix}/write_lock.json` owner's `owner_addr`
/// over private LAN (falling back to local upstream automatically if owner is unreachable!).
fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

fn env_is_true(name: &str) -> bool {
    std::env::var(name).is_ok_and(|v| yes_or_no(&v) == Some(true))
}

fn forward_loop_token(secret: &str) -> String {
    let hex_mac = litebucket_cas::sigv4::hmac_sha256_hex(
        secret.as_bytes(),
        b"litebucket-forward-loop-v1",
    );
    hex_mac[..32].to_string()
}

async fn kill_pgroup(child: &mut Child) {
    #[cfg(unix)]
    if let Some(pid) = child.id() {
        unsafe {
            libc::kill(-(pid as libc::pid_t), libc::SIGKILL);
        }
    }
    let _ = child.kill().await;
    let _ = child.wait().await;
}

async fn terminate_pgroup_gracefully(child: &mut Child, grace: Duration) {
    #[cfg(unix)]
    if let Some(pid) = child.id() {
        unsafe {
            libc::kill(-(pid as libc::pid_t), libc::SIGTERM);
        }
    }
    match tokio::time::timeout(grace, child.wait()).await {
        Ok(_) => {}
        Err(_) => {
            kill_pgroup(child).await;
        }
    }
}

/// Ends the app, and gives our turn back. Meanwhile `lease.json` says `Draining` and goes on being renewed, so that no other server begins
/// beside it.
async fn end_the_app(app: &mut Child, group: Option<u32>, others: &BTreeSet<i32>, turn: Option<Turn>, signal: i32) {
    let asked = Instant::now();
    if let Some(turn) = &turn {
        turn.phase.send_replace(Phase::Drain);
    }
    end_all_of_it(app, group, others, signal, DRAINS_FOR).await;
    Turn::give_back(turn, ENDS_WITHIN.saturating_sub(asked.elapsed())).await;
}

/// Everything that the app has started. A shell in between ends at once, while the server behind it still uploads, and in a container
/// nobody outlives us. Whatever still runs after `grace` is killed. `group`: its number, also if the app itself has ended already.
/// `others`: who was our child before the app.
async fn end_all_of_it(app: &mut Child, group: Option<u32>, others: &BTreeSet<i32>, signal: i32, grace: Duration) {
    #[cfg(unix)]
    if let Some(group) = group.map(|pid| pid as i32) {
        // Whoever has made a session of its own (`setsid`, `set -m`) isn't in the group. Now it becomes our child once its parent has ended.
        #[cfg(target_os = "linux")]
        unsafe {
            libc::prctl(libc::PR_SET_CHILD_SUBREAPER, 1);
        }
        unsafe { libc::kill(-group, signal) };
        let mut asked = others.clone();
        let all = async {
            let _ = app.wait().await;
            while somebody_runs(group, others, &mut asked, signal) {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        if tokio::time::timeout(grace, all).await.is_ok() {
            return;
        }
        kill_all_of_it(group, others);
    }
    let _ = app.kill().await;
}

#[cfg(unix)]
fn somebody_runs(group: i32, others: &BTreeSet<i32>, asked: &mut BTreeSet<i32>, signal: i32) -> bool {
    // Those without a parent are ours, so we have to take them away once they have ended.
    while unsafe { libc::waitpid(-1, std::ptr::null_mut(), libc::WNOHANG) } > 0 {}
    let ours = &our_children() - others;
    for pid in &ours {
        // The group has been asked already. For some programs, a second time means "at once".
        if unsafe { libc::getpgid(*pid) } != group && asked.insert(*pid) {
            unsafe { libc::kill(*pid, signal) };
        }
    }
    !ours.is_empty() || unsafe { libc::kill(-group, 0) } == 0
}

/// Only Linux says so.
fn our_children() -> BTreeSet<i32> {
    let threads = std::fs::read_dir("/proc/self/task").into_iter().flatten().flatten();
    let lists = threads.filter_map(|thread| std::fs::read_to_string(thread.path().join("children")).ok());
    lists.flat_map(|pids| pids.split_whitespace().filter_map(|pid| pid.parse().ok()).collect::<Vec<_>>()).collect()
}

#[cfg(unix)]
fn kill_all_of_it(group: i32, others: &BTreeSet<i32>) {
    for pid in our_children().difference(others).chain([&-group]) {
        unsafe { libc::kill(*pid, libc::SIGKILL) };
    }
}

fn app_runs(group: Option<u32>, others: &BTreeSet<i32>) -> bool {
    #[cfg(unix)]
    return group.is_some_and(|group| unsafe { libc::kill(-(group as i32), 0) } == 0 || !our_children().is_subset(others));
    #[cfg(not(unix))]
    return group.is_some();
}

/// A container is killed after 10 s, but whoever sits at a terminal would have to wait until everything is uploaded. So a second Ctrl-C ends it at once, and before it can, stderr
/// has said what that means.
///
/// Whoever has started us may pass a Ctrl-C on that we've heard from the terminal ourselves. So whatever comes within a second is still the first one.
async fn the_second_ctrl_c(app: &App) {
    let ctrl_c = || async {
        if tokio::signal::ctrl_c().await.is_err() {
            std::future::pending().await
        }
    };
    ctrl_c().await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    let (does, app) = if app.get().is_some_and(|(pid, others)| app_runs(Some(*pid), others)) {
        ("it waits for the app to end, and uploads what is missing in the bucket", "the app is killed, and ")
    } else {
        ("it uploads what is missing in the bucket", "")
    };
    let line = format!("Ctrl-C: {does}. Press Ctrl-C again to end it now. Then {app}what is missing in the bucket is only on this disk until the next start uploads it");
    // Not awaited: nobody may read stderr.
    tokio::task::spawn_blocking(move || litebucket_vfs::vfs::say_on_stderr(&line, Instant::now() + Duration::from_secs(1)));
    ctrl_c().await;
}

/// The app with all that it has started, as far as that goes within a second.
async fn kill_everything(group: Option<u32>, others: &BTreeSet<i32>) {
    #[cfg(unix)]
    if let Some(pid) = group {
        // Whoever has made a session of its own only becomes our child once its parent has ended.
        #[cfg(target_os = "linux")]
        unsafe {
            libc::prctl(libc::PR_SET_CHILD_SUBREAPER, 1);
        }
        for _ in 0..100 {
            kill_all_of_it(pid as i32, others);
            tokio::time::sleep(Duration::from_millis(10)).await;
            while unsafe { libc::waitpid(-1, std::ptr::null_mut(), libc::WNOHANG) } > 0 {}
            if !app_runs(group, others) {
                break;
            }
        }
    }
}

async fn cmd_forward(args: &[String]) -> Result<u8, Box<dyn std::error::Error + Send + Sync>> {
    use axum::body::Body;
    use axum::extract::State;
    use axum::http::{HeaderName, HeaderValue, Method, Request, Response, StatusCode};

    const MAX_FORWARD_RESPONSE_BYTES: usize = 32 * 1024 * 1024;

    #[derive(Clone)]
    struct FwdState {
        s3: Arc<S3Client>,
        lock_key: String,
        local_upstream: String,
        my_advertise: Option<String>,
        forward_token: Option<String>,
        dev_defaults: bool,
        max_response_bytes: usize,
        http: reqwest::Client,
    }

    let s3_cfg = S3Config::from_env()?;
    let prefix = prefix_for_an_app(args);
    let listen = flag_val(args, "--listen").unwrap_or_else(|| "0.0.0.0:8080".into());
    let upstream = flag_val(args, "--upstream")
        .ok_or("usage: litebucket forward --listen 0.0.0.0:8080 --upstream http://127.0.0.1:3000 [--prefix P] [--advertise http://pod-ip:8080]")?;
    let advertise = flag_val(args, "--advertise")
        .or_else(|| std::env::var("LITEBUCKET_ADVERTISE_ADDR").ok());

    let dev_defaults = env_is_true("LITEBUCKET_DEV_DEFAULTS");
    let fwd_secret = env_non_empty("LITEBUCKET_FORWARD_SECRET")
        .or_else(|| (!s3_cfg.secret_key.is_empty()).then(|| s3_cfg.secret_key.clone()));
    let forward_token = fwd_secret.as_deref().map(forward_loop_token);
    if forward_token.is_none() && !dev_defaults {
        return Err(
            "litebucket forward requires LITEBUCKET_FORWARD_SECRET (or S3 secret key); set LITEBUCKET_DEV_DEFAULTS=1 for local dev"
                .into(),
        );
    }
    let max_response_bytes = env_non_empty("LITEBUCKET_FORWARD_MAX_RESPONSE_BYTES")
        .and_then(|s| s.parse::<usize>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(MAX_FORWARD_RESPONSE_BYTES);

    let p_trim = prefix.trim_end_matches('/');
    let lock_key = if p_trim.is_empty() {
        "write_lock.json".to_string()
    } else {
        format!("{p_trim}/write_lock.json")
    };
    let state = FwdState {
        s3: Arc::new(S3Client::new(s3_cfg)?),
        lock_key,
        local_upstream: upstream.trim_end_matches('/').to_string(),
        my_advertise: advertise.map(|s| s.trim_end_matches('/').to_string()),
        forward_token,
        dev_defaults,
        max_response_bytes,
        http: reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(30))
            .build()?,
    };

    fn is_hop_by_hop_hdr(name: &str) -> bool {
        matches!(
            name.to_ascii_lowercase().as_str(),
            "connection"
                | "keep-alive"
                | "proxy-authenticate"
                | "proxy-authorization"
                | "te"
                | "trailer"
                | "trailers"
                | "transfer-encoding"
                | "upgrade"
        )
    }

    async fn read_capped_body(
        mut resp: reqwest::Response,
        max_bytes: usize,
    ) -> Result<bytes::Bytes, ()> {
        if let Some(cl) = resp.content_length()
            && cl as usize > max_bytes
        {
            return Err(());
        }
        let mut out = bytes::BytesMut::new();
        loop {
            match resp.chunk().await {
                Ok(Some(chunk)) => {
                    if out.len().saturating_add(chunk.len()) > max_bytes {
                        return Err(());
                    }
                    out.extend_from_slice(&chunk);
                }
                Ok(None) => break,
                Err(_) => return Err(()),
            }
        }
        Ok(out.freeze())
    }

    async fn handle(State(st): State<FwdState>, req: Request<Body>) -> Response<Body> {
        let method = req.method().clone();
        let path_q = req
            .uri()
            .path_and_query()
            .map(|pq| pq.as_str().to_string())
            .unwrap_or_else(|| "/".to_string());
        if !path_q.starts_with('/') || path_q.starts_with("//") {
            return Response::builder()
                .status(StatusCode::BAD_REQUEST)
                .body(Body::from("invalid request path"))
                .unwrap();
        }
        let is_write = !matches!(method, Method::GET | Method::HEAD | Method::OPTIONS);
        let already_forwarded = match (&st.forward_token, req.headers().get("x-litebucket-forwarded")) {
            (Some(expected), Some(hdr)) => hdr
                .to_str()
                .map(|s| ct_eq(s.trim().as_bytes(), expected.as_bytes()))
                .unwrap_or(false),
            (None, Some(_)) => st.dev_defaults,
            _ => false,
        };

        let mut target_base = st.local_upstream.clone();
        let mut pinned_peer_addrs: Option<Vec<std::net::SocketAddr>> = None;
        let mut forwarded_to_peer = false;
        if is_write
            && !already_forwarded
            && let Ok(obj) = st.s3.get_object(&st.lock_key).await
            && let Ok(v) = serde_json::from_slice::<serde_json::Value>(&obj.body)
        {
            let now_ms = chrono::Utc::now().timestamp_millis();
            let expires = v.get("expires_at_ms").and_then(|x| x.as_i64()).unwrap_or(0);
            if expires > now_ms
                && let Some(addr) = v.get("owner_addr").and_then(|x| x.as_str())
            {
                let peer = addr.trim_end_matches('/').to_string();
                if !peer.is_empty() && st.my_advertise.as_deref() != Some(peer.as_str()) {
                    let resolved = tokio::task::spawn_blocking(move || {
                        litebucket_vfs::resolve_and_validate_peer_url(&peer)
                    })
                    .await
                    .ok()
                    .and_then(|r| r.ok());
                    if let Some((origin, addrs)) = resolved {
                        target_base = origin;
                        pinned_peer_addrs = Some(addrs);
                        forwarded_to_peer = true;
                    }
                }
            }
        }

        let headers_in = req.headers().clone();
        let body_bytes = match axum::body::to_bytes(req.into_body(), 8 * 1024 * 1024).await {
            Ok(b) => b,
            Err(_) => {
                return Response::builder()
                    .status(StatusCode::PAYLOAD_TOO_LARGE)
                    .body(Body::from("payload too large"))
                    .unwrap();
            }
        };

        let build_url_and_client = |base: &str,
                                    pinned: Option<&[std::net::SocketAddr]>|
         -> Result<(reqwest::Url, reqwest::Client), &'static str> {
            let base_url = reqwest::Url::parse(base).map_err(|_| "invalid base url")?;
            let full_url =
                reqwest::Url::parse(&format!("{base}{path_q}")).map_err(|_| "invalid target url")?;
            if full_url.scheme() != base_url.scheme()
                || full_url.host_str() != base_url.host_str()
                || full_url.port_or_known_default() != base_url.port_or_known_default()
            {
                return Err("target url origin mismatch");
            }
            let client = if let Some(addrs) = pinned {
                let host = base_url.host_str().ok_or("missing peer host")?;
                reqwest::Client::builder()
                    .redirect(reqwest::redirect::Policy::none())
                    .timeout(Duration::from_secs(30))
                    .resolve_to_addrs(host, addrs)
                    .build()
                    .map_err(|_| "failed to build pinned peer client")?
            } else {
                st.http.clone()
            };
            Ok((full_url, client))
        };

        let send_to = |base: &str,
                       pinned: Option<&[std::net::SocketAddr]>,
                       mark_fwd: bool| {
            let built = build_url_and_client(base, pinned);
            let method_c = method.clone();
            let headers_c = headers_in.clone();
            let body_c = body_bytes.clone();
            let fwd_tok = st.forward_token.clone();
            async move {
                let (url, client) = built.map_err(|msg| {
                    tracing::warn!(reason = msg, "blocked invalid forward target");
                    None::<reqwest::Error>
                })?;
                let mut rb = client.request(method_c, url);
                for (k, v) in headers_c.iter() {
                    if is_hop_by_hop_hdr(k.as_str())
                        || k.as_str().eq_ignore_ascii_case("content-length")
                        || k.as_str().eq_ignore_ascii_case("x-litebucket-forwarded")
                    {
                        continue;
                    }
                    rb = rb.header(k, v);
                }
                if mark_fwd {
                    let tok = fwd_tok.as_deref().unwrap_or("1");
                    rb = rb.header("x-litebucket-forwarded", tok);
                }
                rb.body(body_c).send().await.map_err(Some)
            }
        };

        let resp = match send_to(&target_base, pinned_peer_addrs.as_deref(), forwarded_to_peer).await
        {
            Ok(r) => r,
            Err(Some(e)) if forwarded_to_peer && e.is_connect() => {
                // Only fall back locally on TCP connect failure (before request bytes were
                // processed by the peer) so non-idempotent POST/PUT/DELETE are NEVER executed twice!
                match send_to(&st.local_upstream, None, false).await {
                    Ok(r) => r,
                    Err(err_opt) => {
                        if let Some(e2) = err_opt {
                            tracing::warn!(error = %e2, "litebucket forward local fallback failed");
                        }
                        return Response::builder()
                            .status(StatusCode::BAD_GATEWAY)
                            .body(Body::from("upstream bad gateway"))
                            .unwrap();
                    }
                }
            }
            Err(err_opt) => {
                if let Some(e) = err_opt {
                    tracing::warn!(error = %e, "litebucket forward upstream request failed");
                }
                return Response::builder()
                    .status(StatusCode::BAD_GATEWAY)
                    .body(Body::from("upstream bad gateway"))
                    .unwrap();
            }
        };

        let status = resp.status();
        let mut out_builder = Response::builder().status(status);
        for (k, v) in resp.headers().iter() {
            if is_hop_by_hop_hdr(k.as_str()) || k.as_str().eq_ignore_ascii_case("content-length") {
                continue;
            }
            if let (Ok(hn), Ok(hv)) = (
                HeaderName::from_bytes(k.as_str().as_bytes()),
                HeaderValue::from_bytes(v.as_bytes()),
            ) {
                out_builder = out_builder.header(hn, hv);
            }
        }
        if forwarded_to_peer {
            out_builder = out_builder.header("x-litebucket-routed", "peer-writer");
        }
        let Ok(bytes) = read_capped_body(resp, st.max_response_bytes).await else {
            return Response::builder()
                .status(StatusCode::BAD_GATEWAY)
                .body(Body::from("upstream response exceeded maximum allowed size"))
                .unwrap();
        };
        out_builder.body(Body::from(bytes)).unwrap()
    }

    let app = axum::Router::new()
        .fallback(axum::routing::any(handle))
        .with_state(state);
    let listener = tokio::net::TcpListener::bind(&listen).await?;
    info!(%listen, %upstream, "litebucket write-forwarding proxy listening");
    axum::serve(listener, app).await?;
    Ok(0)
}

async fn cmd_push(args: &[String]) -> Result<u8, Box<dyn std::error::Error + Send + Sync>> {
    let s3_cfg = S3Config::from_env()?;
    let prefix = default_prefix(args)?;
    let (local_path, force, quick_check) = parse_push_args(args)?;
    let eff_key = resolve_encryption_key(args)?;
    let integrity_check = if quick_check {
        PushIntegrityCheck::Quick
    } else {
        PushIntegrityCheck::Full
    };
    let report = tokio::task::spawn_blocking(move || -> Result<_, String> {
        let client = Arc::new(BlockingS3Client::new(s3_cfg).map_err(|e| e.to_string())?);
        client.ensure_bucket().map_err(|e| e.to_string())?;
        push_sqlite_file_with_options(
            client,
            &prefix,
            &local_path,
            PushOptions {
                force,
                encryption_key: eff_key,
                integrity_check,
                hotlist: None,
            },
        )
        .map_err(|e| match e {
            VfsError::Fenced => format!(
                "prefix '{prefix}' already exists in S3 (412 Precondition Failed). It can have your rows already, and newer \
                 ones. Look at what is there first: `litebucket pull --prefix {prefix} -o <a new file>`. --force replaces all \
                 of it with this file"
            ),
            other => other.to_string(),
        })
    })
    .await??;
    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(0)
}

fn parse_push_args(args: &[String]) -> Result<(PathBuf, bool, bool), &'static str> {
    let force = args.iter().any(|a| a == "--force");
    let quick_check = args.iter().any(|a| a == "--quick-check")
        || env_is_true("LITEBUCKET_PUSH_QUICK_CHECK");
    // Find positional file path argument (skipping flags and their values)
    let mut file_arg: Option<PathBuf> = flag_val(args, "--from").map(PathBuf::from);
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--prefix" | "--from" | "--tenant-key-id" => i += 2,
            "--force" | "--quick-check" => i += 1,
            other
                if other.starts_with("--prefix=")
                    || other.starts_with("--from=")
                    || other.starts_with("--tenant-key-id=") =>
            {
                i += 1;
            }
            other => {
                if file_arg.is_none() {
                    file_arg = Some(PathBuf::from(other));
                }
                i += 1;
            }
        }
    }
    let local_path = file_arg
        .ok_or("usage: litebucket push [--prefix <p>] [--quick-check] [--force] <local.sqlite3>")?;
    Ok((local_path, force, quick_check))
}

async fn cmd_pull(args: &[String]) -> Result<u8, Box<dyn std::error::Error + Send + Sync>> {
    let s3_cfg = S3Config::from_env()?;
    let prefix = that_is_there(&s3_cfg, default_prefix(args)?).await?;
    let txid_flag = flag_val(args, "--txid");
    let at_flag = flag_val(args, "--at");
    let out_path = PathBuf::from(
        flag_val(args, "-o")
            .or_else(|| flag_val(args, "--out"))
            .unwrap_or_else(|| "pulled.sqlite3".into()),
    );
    let eff_key = resolve_encryption_key(args)?;
    let report = tokio::task::spawn_blocking(move || -> Result<_, String> {
        let pin_txid = resolve_cli_target_txid(&s3_cfg, &prefix, txid_flag, at_flag)?
            .map(|(t, _)| t);
        let client = Arc::new(BlockingS3Client::new(s3_cfg).map_err(|e| e.to_string())?);
        pull_sqlite_file_with_store_opts(client, &prefix, &out_path, pin_txid, eff_key)
            .map_err(|e| e.to_string())
    })
    .await??;
    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(if report.integrity_check == "ok" { 0 } else { 1 })
}

async fn cmd_run(args: &[String]) -> Result<u8, Box<dyn std::error::Error + Send + Sync>> {
    let mut use_lease = env_non_empty("LITEBUCKET_LEASE").and_then(|v| yes_or_no(&v)).unwrap_or(true);

    let mut i = 0;
    let mut cmd_args: Vec<String> = Vec::new();
    while i < args.len() {
        match args[i].as_str() {
            "--" => {
                cmd_args = args[i + 1..].to_vec();
                break;
            }
            "--no-lease" => {
                use_lease = false;
                i += 1;
            }
            _ => {
                cmd_args = args[i..].to_vec();
                break;
            }
        }
    }

    if cmd_args.is_empty() {
        return Err("no app command supplied (use: litebucket run -- <cmd...>)".into());
    }

    // Cloud VFS lease-handoff runner (use `litebucket replicate` for persistent local-disk WAL replication)
    let node_id = env_non_empty("NODE_ID")
        .unwrap_or_else(|| format!("node-{}", &uuid::Uuid::new_v4().to_string()[..8]));
    // A renewal that hangs is given up, so that we soon hear of it if somebody else has begun meanwhile.
    let mut s3_cfg = S3Config::from_env()?;
    s3_cfg.request_timeout_ms = s3_cfg.request_timeout_ms.min(5_000);
    let s3 = S3Client::new(s3_cfg)?;

    // As the bucket calls it. No app takes an address with a double slash.
    let prefix = S3Config::validate_and_normalize_prefix(&prefix_for_an_app(&[]))?.trim_matches('/').to_string();
    let migrate_cmd = env_non_empty("MIGRATE_CMD");

    // From here on, SIGTERM doesn't end us by itself any more. So whatever can take long is raced against it.
    let mut stop = tokio::spawn(wait_for_termination_signal());
    let others = our_children();

    tokio::select! {
        ready = s3.ensure_bucket() => ready?,
        _ = &mut stop => return Ok(143),
    }

    // 1. Wait for our turn BEFORE binding $PORT: in a rolling deploy, the old server ends its app first
    let mut turn = None;
    if use_lease {
        let lease = FencedLease::new(s3.clone(), format!("{prefix}/lease.json"), LEASE_JSON_TTL_MS);
        let (snap, given_back) = tokio::select! {
            ours = take_our_turn(&lease, &node_id) => ours?,
            _ = &mut stop => return Ok(143),
        };
        turn = Some(Turn::keep(lease, snap));
        tokio::select! {
            _ = wait_until_the_old_app_cannot_write(&s3, &prefix, given_back) => {}
            _ = &mut stop => {
                Turn::give_back(turn, ENDS_WITHIN).await;
                return Ok(143);
            }
        }
    }

    // 2. Configure Cloud VFS child environment
    let default_sync = if use_lease { "batched" } else { "strict" };
    let sync_mode = env_non_empty("LITEBUCKET_SYNC_MODE").unwrap_or_else(|| default_sync.into());
    let mut child_envs: Vec<(String, String)> = vec![
        ("NODE_ID".into(), node_id.clone()),
        ("LITEBUCKET_PREFIX".into(), prefix.clone()),
        ("LITEBUCKET_SYNC_MODE".into(), sync_mode.clone()),
    ];
    let given_url = env_non_empty("DATABASE_URL");
    if use_lease {
        // Without `shared`, strict connections of one process take the lease from each other. Batched ones always share it.
        let unset = ["LITEBUCKET_WRITE_LEASE", "LITEBUCKET_SHARED_POOL"].into_iter().filter(|name| env_non_empty(name).and_then(|v| yes_or_no(&v)).is_none());
        child_envs.extend(unset.map(|name| (name.into(), "1".into())));
        let options = given_url.as_deref().and_then(parse_litebucket_url).map(|(_, options)| options).unwrap_or_default();
        let in_url = options.into_iter().find(|(name, value)| name == "write_lease" && !value.is_empty()).map(|(_, value)| ("DATABASE_URL", value));
        let set = in_url.or_else(|| Some(("LITEBUCKET_WRITE_LEASE", env_non_empty("LITEBUCKET_WRITE_LEASE")?)));
        if let Some((name, value)) = set
            && yes_or_no(&value) == Some(false)
        {
            warn!(
                "{name} turns the database's write lease off (`{value}`), and that stays so. But `run` doesn't end an app any more because \
                 it can't reach the bucket: if a new server begins meanwhile, both write, and commits that said OK are lost. Leave it out, \
                 and `run` turns the lease on"
            );
        }
    }
    if given_url.is_none() {
        let url = format!("litebucket://{prefix}?sync={sync_mode}");
        if let Some((name, _)) = parse_litebucket_url(&url)
            && name != prefix
        {
            warn!(
                "the app gets '{prefix}' in an address, and there the name ends at the `?`. So it opens '{name}', as up to now, and the \
                 lease lies at '{prefix}'. Take a name without a `?`. From v0.9.0 on, this is an error"
            );
        }
        child_envs.push(("DATABASE_URL".into(), url));
    }

    // 3. Run migrations once, BEFORE spawning web traffic
    if let Some(ref mig) = migrate_cmd {
        let mut cmd = Command::new("sh");
        cmd.arg("-c").arg(mig).envs(child_envs.clone()).kill_on_drop(true);
        #[cfg(unix)]
        cmd.process_group(0);
        let mut migration = cmd.spawn()?;
        let group = migration.id();
        let status = tokio::select! {
            status = migration.wait() => status?,
            _ = &mut stop => {
                info!(node = %node_id, "asked to end during MIGRATE_CMD; draining cleanly");
                end_the_app(&mut migration, group, &others, turn, libc::SIGTERM).await;
                return Ok(143);
            }
        };
        if !status.success() {
            Turn::give_back(turn, ENDS_WITHIN).await;
            return Err(format!("MIGRATE_CMD failed with {status}").into());
        }
    }

    // 4. Spawn app directly on $PORT (zero HTTP proxy in front of requests) in its own pgroup
    let mut app_cmd = Command::new(&cmd_args[0]);
    app_cmd
        .args(&cmd_args[1..])
        .envs(child_envs)
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .kill_on_drop(true);
    #[cfg(unix)]
    app_cmd.process_group(0);
    let mut app_child = app_cmd.spawn()?;
    let group = app_child.id();

    // 5. The app runs until it ends, somebody ends us, or it's another server's turn
    let mut signal = libc::SIGTERM;
    let exit_code = tokio::select! {
        status = app_child.wait() => match status {
            Ok(st) => {
                info!(node = %node_id, status = %st, "wrapped app exited");
                st.code().unwrap_or(1) as u8
            }
            Err(e) => {
                error!(error = %e, "failed waiting on wrapped app");
                1
            }
        },
        asked = &mut stop => {
            signal = asked.unwrap_or(libc::SIGTERM);
            info!(node = %node_id, "asked to end; draining cleanly");
            0
        }
        over = Turn::over(&mut turn) => match over {
            Over::Asked(requester) => {
                info!(node = %node_id, %requester, "yield requested by incoming deploy; draining cleanly");
                0
            }
            Over::Taken => {
                error!(
                    node = %node_id,
                    "another server has taken over while this one couldn't reach the bucket; draining cleanly. What the app has saved shortly before \
                     may be lost, also if it heard OK"
                );
                75
            }
        },
    };

    end_the_app(&mut app_child, group, &others, turn, signal).await;
    Ok(exit_code)
}

const LEASE_JSON_TTL_MS: i64 = 2_500;
/// Docker kills everything 10 s after SIGTERM.
const ENDS_WITHIN: Duration = Duration::from_millis(9_500);
/// With 2 s per request, the last upload of an app needs up to 9 s: it looks after the one before, and whether the write lease is still its own.
const DRAINS_FOR: Duration = Duration::from_secs(9);
/// If the old app can still renew the write lease of its database, its `run` hears of us within 6 s, also if a request hangs, and ends it
/// within [`DRAINS_FOR`]. Whoever renews it later is somebody else.
const THE_OLD_APP_HAS_ENDED: Duration = Duration::from_secs(15);
/// A renewal is two requests. If the old server is only slow, or its answers come late, the next one comes this much after the lease is over.
/// If our app began in between, commits that said OK there would be lost, or ours would give up at its start.
const RENEWS_TOO_LATE_BY: i64 = 2_000;
/// Usually, the lease of a killed app is over after 4 s. Somebody may have set more, or the clock of the old server is ahead.
const WAITS_FOR_THE_OLD_APP: Duration = Duration::from_secs(30);

/// `lease.json` only decides whose turn it is in a deploy. A task of its own renews it, so that a request without an answer holds up
/// nobody. If a renewal fails, the app goes on: its database has a lease of its own, and without that one nobody can write.
struct Turn {
    phase: watch::Sender<Phase>,
    over: watch::Receiver<Option<Over>>,
    renews: tokio::task::JoinHandle<()>,
}

#[derive(Clone, Copy, PartialEq)]
enum Phase {
    Keep,
    Drain,
    GiveBack,
}

#[derive(Clone)]
enum Over {
    Asked(String),
    Taken,
}

impl Turn {
    fn keep(lease: FencedLease, snap: LeaseSnapshot) -> Self {
        let ((phase, phases), (say, over)) = (watch::channel(Phase::Keep), watch::channel(None));
        Self { phase, over, renews: tokio::spawn(renew_our_turn(lease, snap, phases, say)) }
    }

    /// Waits for good if there is no `lease.json`.
    async fn over(turn: &mut Option<Self>) -> Over {
        if let Some(turn) = turn
            && let Ok(over) = turn.over.wait_for(Option::is_some).await
            && let Some(over) = over.clone()
        {
            return over;
        }
        std::future::pending().await
    }

    /// If the bucket doesn't answer in time, it runs out by itself.
    async fn give_back(turn: Option<Self>, most: Duration) {
        if let Some(turn) = turn {
            turn.phase.send_replace(Phase::GiveBack);
            let _ = tokio::time::timeout(most.min(Duration::from_millis(LEASE_JSON_TTL_MS as u64)), turn.renews).await;
        }
    }
}

async fn renew_our_turn(lease: FencedLease, mut ours: LeaseSnapshot, mut phases: watch::Receiver<Phase>, say: watch::Sender<Option<Over>>) {
    let node = ours.record.holder_id.clone();
    let mut tick = tokio::time::interval(Duration::from_millis(LEASE_JSON_TTL_MS as u64 / 4));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut fails = false;
    loop {
        tokio::select! {
            _ = tick.tick() => {}
            _ = phases.changed() => {}
        }
        let phase = *phases.borrow_and_update();
        let mut answer = match phase {
            Phase::Keep => lease.renew(&ours).await,
            Phase::Drain => lease.mark_draining(&ours).await,
            Phase::GiveBack => lease.release(&ours, None).await,
        };
        // Somebody has written a wish into it, an answer got lost, or it isn't ours any more
        if let Err(S3Error::PreconditionFailed(_)) = answer {
            answer = match lease.read().await {
                Ok(Some(now)) if now.record.holder_id == node && now.record.epoch == ours.record.epoch => Ok(now),
                Ok(Some(_)) => {
                    say.send_replace(Some(Over::Taken));
                    return;
                }
                Ok(None) => lease.try_acquire_fresh(&node).await,
                Err(e) => Err(e),
            };
        } else if phase == Phase::GiveBack && answer.is_ok() {
            info!(%node, "released S3/R2 fenced lease cleanly");
            return;
        }
        match answer {
            Ok(now) => {
                if std::mem::take(&mut fails) {
                    info!(%node, "the bucket answers again, and it's still our turn");
                }
                if let Some(requester) = &now.record.yield_requested_by {
                    say.send_replace(Some(Over::Asked(requester.clone())));
                }
                ours = now;
            }
            Err(error) if phase == Phase::Keep && !std::mem::replace(&mut fails, true) => {
                warn!(%node, %error, "can't renew `lease.json`. The app goes on. If another server begins meanwhile, this one can't write any more");
            }
            Err(_) => {}
        }
    }
}

/// Our turn, and whether the server before us has given it back, so that its app has ended.
async fn take_our_turn(lease: &FencedLease, node_id: &str) -> Result<(LeaseSnapshot, bool), Box<dyn std::error::Error + Send + Sync>> {
    let deadline = Instant::now() + Duration::from_secs(25);
    let mut requested_yield = false;
    loop {
        let (ours, given_back) = match lease.read().await? {
            None => (lease.try_acquire_fresh(node_id).await, true),
            Some(snap) if snap.record.can_be_claimed(FencedLease::now_ms()) => {
                (lease.try_promote(&snap, node_id).await, snap.record.state == LeaseState::Released)
            }
            Some(snap) => {
                if !requested_yield && snap.record.state == LeaseState::Active && snap.record.holder_id != node_id {
                    info!(
                        node = %node_id,
                        holder = %snap.record.holder_id,
                        epoch = snap.record.epoch,
                        "requesting graceful yield from current primary"
                    );
                    requested_yield = lease.request_yield(&snap, node_id).await.is_ok();
                }
                (Err(S3Error::PreconditionFailed(lease.key().to_string())), false)
            }
        };
        match ours {
            Ok(ours) => {
                info!(node = %node_id, epoch = ours.record.epoch, given_back, "acquired S3/R2 fenced lease (cloud VFS mode)");
                return Ok((ours, given_back));
            }
            Err(S3Error::PreconditionFailed(_)) => {}
            Err(e) => return Err(e.into()),
        }
        if Instant::now() >= deadline {
            return Err("timed out waiting to acquire S3/R2 lease".into());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The app before ours may have been killed, or its server can't reach the bucket and it still runs. Nobody can write without the
/// database's own lease. So wait until that one is over. Otherwise our app could give up at its start, and MIGRATE_CMD could change the
/// tables under an old app that still writes. `it_has_ended`, or [`THE_OLD_APP_HAS_ENDED`]: then whoever renews the lease is somebody else,
/// such as a worker, and hands it over when our app asks.
async fn wait_until_the_old_app_cannot_write(s3: &S3Client, prefix: &str, it_has_ended: bool) {
    let lock = format!("{prefix}/write_lock.json");
    let (began, mut seen) = (Instant::now(), None::<(String, i64)>);
    while began.elapsed() < WAITS_FOR_THE_OLD_APP {
        // No file, or no answer: then our app finds out by itself.
        let Ok(Ok(file)) = tokio::time::timeout(WAITS_FOR_THE_OLD_APP, s3.get_object(&lock)).await else { return };
        let held: serde_json::Value = serde_json::from_slice(&file.body).unwrap_or_default();
        let (owner, until) = (held["owner"].as_str().unwrap_or_default(), held["expires_at_ms"].as_i64().unwrap_or_default());
        let now = FencedLease::now_ms();
        let left = until + if it_has_ended { 0 } else { RENEWS_TOO_LATE_BY } - now;
        if owner.is_empty() || left <= 0 {
            return;
        }
        if seen.is_none() {
            info!(%owner, "somebody still has the write lease of the database. Waiting until it is given back, or over in {} s", left / 1_000 + 1);
        }
        if let Some((before, was_until)) = seen.replace((owner.to_string(), until))
            && was_until < until
        {
            // It was over, and a worker, for example, has taken it. Whoever takes an expired one says OK only after an upload.
            let taken_over = before != owner && was_until < now;
            if it_has_ended || taken_over || began.elapsed() > THE_OLD_APP_HAS_ENDED {
                return;
            }
        }
        tokio::time::sleep(Duration::from_millis(left.clamp(50, 500) as u64)).await;
    }
    warn!("another process still has the write lease of '{prefix}'. This server begins now, beside it");
}

fn default_prefix(args: &[String]) -> Result<String, String> {
    resolve_prefix_from(args, |k| std::env::var(k).ok()).map_err(litebucket_vfs::nothing_was_done)
}

/// For `run` and `replicate`, which start an app, and for `forward` and `serve-metrics`, which stand in front of one. Up to v0.8.1, they
/// took the next name if `DATABASE_URL` couldn't be used. They still start, with exactly the same name: under another one there is no
/// backup and no lease.
fn prefix_for_an_app(args: &[String]) -> String {
    let url = env_non_empty("DATABASE_URL").unwrap_or_default();
    let given = flag_val(args, "--prefix").map(|name| name.trim().to_string()).filter(|name| !name.is_empty());
    let before = given
        .or_else(|| parse_litebucket_url(&url).map(|(name, _)| name))
        .or_else(|| env_non_empty("LITEBUCKET_PREFIX"))
        .or_else(|| env_non_empty("S3_PREFIX"))
        .unwrap_or_else(|| "app/db".into());
    match resolve_prefix_from(args, |k| std::env::var(k).ok()) {
        Ok(_) => {}
        Err(_) if litebucket_vfs::is_for_many_databases(&url) => {
            warn!("DATABASE_URL is for many databases. For itself, this command takes '{before}'. LITEBUCKET_PREFIX names another one")
        }
        Err(why) => warn!("{why}. This goes on with '{before}', as up to now. From v0.9.0 on, it's an error"),
    }
    before
}

async fn cmd_inspect(args: &[String]) -> Result<u8, Box<dyn std::error::Error + Send + Sync>> {
    let s3_cfg = S3Config::from_env()?;
    let prefix = that_is_there(&s3_cfg, default_prefix(args)?).await?;
    let report = tokio::task::spawn_blocking(move || -> Result<_, String> {
        let client = Arc::new(BlockingS3Client::new(s3_cfg).map_err(|e| e.to_string())?);
        inspect_prefix_with_store(client, &prefix).map_err(|e| e.to_string())
    })
    .await??;
    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(0)
}

fn cmd_prune(args: &[String]) -> Result<u8, Box<dyn std::error::Error + Send + Sync>> {
    let Some(db_path) = extract_local_db_path(args, &["--db"]) else {
        eprintln!("usage: litebucket prune <app.sqlite3> [--branch main] [--label <l>]... [--keep <N>] [--protect-rev <rev_id>]... [--dry-run]");
        return Ok(2);
    };
    let branch = flag_val(args, "--branch").unwrap_or_else(|| "main".to_string());
    let labels = flag_vals(args, "--label");
    let keep: usize = match flag_val(args, "--keep") {
        Some(raw) => raw
            .trim()
            .parse::<usize>()
            .map_err(|_| format!("invalid --keep value: {raw:?}"))?,
        None => 1,
    };
    let protected = flag_vals(args, "--protect-rev");
    let dry_run = args.iter().any(|a| a == "--dry-run");
    let repo = LocalBranchRepo::open(&db_path)?;
    let report = repo.prune_revisions(&branch, &labels, keep, &protected, dry_run)?;
    println!("{}", serde_json::to_string_pretty(&report)?);
    if !report.unlink_errors.is_empty() {
        return Ok(1);
    }
    Ok(0)
}

async fn cmd_gc_branches(args: &[String]) -> Result<u8, Box<dyn std::error::Error + Send + Sync>> {
    let dry_run = args.iter().any(|a| a == "--dry-run");
    if let Some(db_path) = extract_local_db_path(args, &["--db"]) {
        let repo = LocalBranchRepo::open(&db_path)?;
        let report = repo.gc_branches(None, dry_run)?;
        println!("{}", serde_json::to_string_pretty(&report)?);
        if let lost @ 1.. = report.without_a_way_back.len() {
            let when = if dry_run { "After this without --dry-run, nobody" } else { "Nobody" };
            let line = format!("{when} can take back {lost} change(s) that are live: their copies go with it. `without_a_way_back` names them");
            litebucket_vfs::vfs::say_on_stderr(&line, std::time::Instant::now() + std::time::Duration::from_secs(1));
        }
        return Ok(0);
    }
    let s3_cfg = S3Config::from_env()?;
    let parent_prefix = flag_val(args, "--prefix")
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let report = tokio::task::spawn_blocking(move || -> Result<_, String> {
        let client: Arc<dyn litebucket_cas::BlockingObjectStore> =
            Arc::new(BlockingS3Client::new(s3_cfg).map_err(|e| e.to_string())?);
        litebucket_vfs::gc_expired_branches_with_store(
            client,
            parent_prefix.as_deref(),
            None,
            dry_run,
        )
        .map_err(|e| e.to_string())
    })
    .await??;
    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(0)
}

async fn cmd_diff(args: &[String]) -> Result<u8, Box<dyn std::error::Error + Send + Sync>> {
    let include_tables = args.iter().any(|a| a == "--tables");
    let include_rows = args.iter().any(|a| a == "--rows");
    let limit = match flag_val(args, "--limit") {
        Some(v) => v.parse::<usize>().map_err(|_| format!("invalid --limit '{v}'"))?,
        None => 200,
    };
    if let Some(db_path) = extract_local_db_path(args, &["--db", "--from", "--to", "--limit"]) {
        let from = flag_val(args, "--from").unwrap_or_else(|| "main".into());
        let to = flag_val(args, "--to").ok_or(
            "usage: litebucket diff <app.sqlite3> --from <base> --to <branch> [--tables] [--rows] [--limit <N>]",
        )?;
        let repo = LocalBranchRepo::open(&db_path)?;
        let report = repo.diff(
            &from,
            &to,
            include_tables || !include_rows,
            include_rows,
            limit,
        )?;
        println!("{}", serde_json::to_string_pretty(&report)?);
        return Ok(0);
    }
    let s3_cfg = S3Config::from_env()?;
    let from = flag_val(args, "--from")
        .ok_or("usage: litebucket diff --from <base> --to <branch> [--tables] [--rows] [--limit <N>]")?;
    let to = flag_val(args, "--to")
        .ok_or("usage: litebucket diff --from <base> --to <branch> [--tables] [--rows] [--limit <N>]")?;
    let (from, to) = (that_is_there(&s3_cfg, from).await?, that_is_there(&s3_cfg, to).await?);
    let key = EncryptionKey::from_env()?;
    let report = tokio::task::spawn_blocking(move || -> Result<_, String> {
        let client: Arc<dyn litebucket_cas::BlockingObjectStore> =
            Arc::new(BlockingS3Client::new(s3_cfg).map_err(|e| e.to_string())?);
        litebucket_vfs::diff_prefixes_with_store_opts(
            client,
            &from,
            &to,
            key.clone(),
            key,
            include_tables,
            include_rows,
            limit,
        )
        .map_err(|e| e.to_string())
    })
    .await??;
    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(0)
}

async fn cmd_merge(args: &[String]) -> Result<u8, Box<dyn std::error::Error + Send + Sync>> {
    let merge_opts = parse_merge_options(args)?;
    if let Some(db_path) = extract_local_db_path(
        args,
        &[
            "--db",
            "--from",
            "--to",
            "--base-rev",
            "--granularity",
            "--on-conflict",
            "--resolve",
            "--validate-sql",
        ],
    ) {
        let from = flag_val(args, "--from").ok_or(
            "usage: litebucket merge <app.sqlite3> --from <branch> [--to main] [--base-rev <id>] [--granularity column|row] [--on-conflict fail|branch-wins|target-wins] [--resolve <k>=<p>]... [--validate-sql \"<SQL>\"]... [--dry-run]",
        )?;
        let to = flag_val(args, "--to").unwrap_or_else(|| "main".into());
        let base_rev = flag_val(args, "--base-rev");
        let repo = LocalBranchRepo::open(&db_path)?;
        let report = repo.merge(&from, &to, base_rev.as_deref(), &merge_opts)?;
        println!("{}", serde_json::to_string_pretty(&report)?);
        say_how_to_decide(&report.conflicts, "merge", Some(repo.main_path()));
        say_what_goes_along(&report.gone_with_tables, &report.tables_dropped, report.applied);
        return Ok(if report.mode == "conflict" { 2 } else { 0 });
    }
    let s3_cfg = S3Config::from_env()?;
    let from = flag_val(args, "--from").ok_or(
        "usage: litebucket merge --from <branch> --to <target> [--base-txid <N>] [--expect-branch-txid <N>] [--granularity column|row] [--on-conflict fail|branch-wins|target-wins] [--resolve <k>=<p>]... [--validate-sql \"<SQL>\"]... [--dry-run]",
    )?;
    let to = flag_val(args, "--to").ok_or(
        "usage: litebucket merge --from <branch> --to <target> [--base-txid <N>] [--expect-branch-txid <N>] [--granularity column|row] [--on-conflict fail|branch-wins|target-wins] [--resolve <k>=<p>]... [--validate-sql \"<SQL>\"]... [--dry-run]",
    )?;
    let base_txid = match flag_val(args, "--base-txid") {
        Some(v) => Some(v.parse::<u64>().map_err(|_| format!("invalid --base-txid '{v}'"))?),
        None => None,
    };
    let expect_branch_txid = match flag_val(args, "--expect-branch-txid") {
        Some(v) => Some(v.parse::<u64>().map_err(|_| format!("invalid --expect-branch-txid '{v}'"))?),
        None => None,
    };
    let key = EncryptionKey::from_env()?;
    let report = tokio::task::spawn_blocking(move || -> Result<_, String> {
        let client: Arc<dyn litebucket_cas::BlockingObjectStore> =
            Arc::new(BlockingS3Client::new(s3_cfg).map_err(|e| e.to_string())?);
        litebucket_vfs::merge_branch_with_store_opts(
            client,
            &from,
            &to,
            base_txid,
            expect_branch_txid,
            &merge_opts,
            key.clone(),
            key,
        )
        .map_err(|e| e.to_string())
    })
    .await??;
    println!("{}", serde_json::to_string_pretty(&report)?);
    say_how_to_decide(&report.conflicts, "merge", None);
    say_what_goes_along(&report.gone_with_tables, &report.tables_dropped, report.applied);
    if report.mode == "conflict" {
        Ok(2)
    } else {
        Ok(0)
    }
}

async fn cmd_promote(args: &[String]) -> Result<u8, Box<dyn std::error::Error + Send + Sync>> {
    let s3_cfg = S3Config::from_env()?;
    let from = flag_val(args, "--from")
        .ok_or("usage: litebucket promote --from <branch> --to <target> [--expect-txid <N>] [--force]")?;
    let to = flag_val(args, "--to")
        .ok_or("usage: litebucket promote --from <branch> --to <target> [--expect-txid <N>] [--force]")?;
    let expect_txid = match flag_val(args, "--expect-txid") {
        Some(v) => Some(v.parse::<u64>().map_err(|_| format!("invalid --expect-txid '{v}'"))?),
        None => None,
    };
    let force = args.iter().any(|a| a == "--force");
    let key = EncryptionKey::from_env()?;
    let report = tokio::task::spawn_blocking(move || -> Result<_, String> {
        let client: Arc<dyn litebucket_cas::BlockingObjectStore> =
            Arc::new(BlockingS3Client::new(s3_cfg).map_err(|e| e.to_string())?);
        litebucket_vfs::promote_branch_with_store(
            client,
            &from,
            &to,
            expect_txid,
            force,
            key.clone(),
            key,
        )
        .map_err(|e| e.to_string())
    })
    .await??;
    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(0)
}

async fn cmd_ttl(args: &[String]) -> Result<u8, Box<dyn std::error::Error + Send + Sync>> {
    let clear = args.iter().any(|a| a == "--clear" || a == "--persist");
    let ttl_secs = if clear {
        None
    } else {
        let spec = flag_val(args, "--ttl").ok_or(
            "usage: litebucket ttl [<app.sqlite3> --branch <name> | --prefix <branch>] (--ttl <30m|24h|7d> | --clear)",
        )?;
        Some(litebucket_vfs::parse_ttl_duration_secs(&spec)?)
    };
    if let Some(db_path) = extract_local_db_path(args, &["--db", "--branch", "--ttl"]) {
        let branch = flag_val(args, "--branch")
            .ok_or("usage: litebucket ttl <app.sqlite3> --branch <name> (--ttl <dur> | --clear)")?;
        let repo = LocalBranchRepo::open(&db_path)?;
        let info = repo.set_branch_ttl(&branch, ttl_secs)?;
        println!("{}", serde_json::to_string_pretty(&info)?);
        return Ok(0);
    }
    let s3_cfg = S3Config::from_env()?;
    let prefix = default_prefix(args)?;
    let report = tokio::task::spawn_blocking(move || -> Result<_, String> {
        let client: Arc<dyn litebucket_cas::BlockingObjectStore> =
            Arc::new(BlockingS3Client::new(s3_cfg).map_err(|e| e.to_string())?);
        litebucket_vfs::set_branch_ttl_with_store(client, &prefix, ttl_secs)
            .map_err(|e| e.to_string())
    })
    .await??;
    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(0)
}

async fn cmd_rekey(args: &[String]) -> Result<u8, Box<dyn std::error::Error + Send + Sync>> {
    let s3_cfg = S3Config::from_env()?;
    let prefix = default_prefix(args)?;
    let envelope = args.iter().any(|a| a == "--envelope");
    let kek_id = flag_val(args, "--kek-id")
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let new_raw = std::env::var("LITEBUCKET_ENCRYPTION_KEY")
        .map_err(|_| "LITEBUCKET_ENCRYPTION_KEY must be set to the NEW target encryption key")?;
    let tenant_key_id = flag_val(args, "--tenant-key-id")
        .or_else(|| std::env::var("LITEBUCKET_TENANT_KEY_ID").ok())
        .filter(|s| !s.trim().is_empty());
    let base_new = EncryptionKey::parse(&new_raw)?;
    let new_key = match &tenant_key_id {
        Some(tid) => base_new.derive_for_tenant(tid)?,
        None => base_new,
    };
    let prev_key = match std::env::var("LITEBUCKET_PREVIOUS_ENCRYPTION_KEY")
        .ok()
        .filter(|s| !s.trim().is_empty())
    {
        Some(raw) => {
            let base_prev = EncryptionKey::parse(&raw)?;
            Some(match &tenant_key_id {
                Some(tid) => base_prev.derive_for_tenant(tid)?,
                None => base_prev,
            })
        }
        None => None,
    };
    if envelope {
        let current_kek = prev_key.ok_or(
            "rekey --envelope requires LITEBUCKET_PREVIOUS_ENCRYPTION_KEY set to the CURRENT KEK",
        )?;
        let report = tokio::task::spawn_blocking(move || -> Result<_, String> {
            let client: Arc<dyn litebucket_cas::BlockingObjectStore> =
                Arc::new(BlockingS3Client::new(s3_cfg).map_err(|e| e.to_string())?);
            // A replicator doesn't know the own key that a database gets here, and goes on with the main one.
            let manifest = client.get_object(&format!("{}/manifest.json", prefix.trim_matches('/')));
            let has_own_key = manifest.is_ok_and(|m| {
                serde_json::from_slice::<litebucket_vfs::SnapshotManifest>(&m.body).is_ok_and(|m| m.wrapped_dek.is_some())
            });
            if !has_own_key {
                use std::io::Write;
                let _ = writeln!(
                    std::io::stderr(),
                    "If `litebucket replicate` or another replicator writes '{prefix}', stop it now, and start it under a new \
                     name. Once it goes on here, a new server may not be able to restore this backup any more."
                );
            }
            litebucket_vfs::rekey_envelope_with_store(client, &prefix, current_kek, new_key, kek_id)
                .map_err(|e| e.to_string())
        })
        .await??;
        println!("{}", serde_json::to_string_pretty(&report)?);
        return Ok(0);
    }
    let report = tokio::task::spawn_blocking(move || -> Result<_, String> {
        let client = Arc::new(BlockingS3Client::new(s3_cfg).map_err(|e| e.to_string())?);
        rekey_prefix_with_store(client, &prefix, new_key, prev_key).map_err(|e| e.to_string())
    })
    .await??;
    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(0)
}

async fn cmd_sql(args: &[String]) -> Result<u8, Box<dyn std::error::Error + Send + Sync>> {
    let rw = args.iter().any(|a| a == "--rw");
    let sandbox = args.iter().any(|a| a == "--sandbox");
    let allow_tables = flag_vals(args, "--allow-table");
    let explicit_db = extract_local_db_path(
        args,
        &[
            "--db",
            "--branch",
            "--rev",
            "--sql",
            "--sql-file",
            "--allow-table",
        ],
    );
    let explicit_url = args
        .iter()
        .find(|arg| workflows::litebucket_scheme(arg))
        .cloned()
        .or_else(|| flag_val(args, "--db").filter(|s| workflows::litebucket_scheme(s)));
    let url = explicit_url.or_else(workflows::env_overlay);
    if url.is_none() && env_is_true("LITEBUCKET_SPECULATIVE") {
        return Err("speculative SQL requires an overlay URL".into());
    }
    if let Some(url) = &url {
        if !workflows::is_overlay(url) {
            return Err("expected an overlay URL, use --prefix for a cloud primary".into());
        }
        if ["--branch", "--rev", "--prefix", "--txid", "--at"]
            .iter()
            .any(|f| flag_val(args, f).is_some())
            || explicit_db
                .as_ref()
                .is_some_and(|db| db != std::path::Path::new(url))
        {
            return Err("cannot combine an overlay URL with another database target".into());
        }
    }
    let Some(db_path) = url.as_ref().map(PathBuf::from).or(explicit_db) else {
        return cmd_cloud_sql(args, rw).await;
    };
    // The overlay may lazily issue blocking S3 reads during any sqlite3_step.
    tokio::task::block_in_place(|| {
        let rev_flag = flag_val(args, "--rev");
        let target = rev_flag
            .clone()
            .or_else(|| flag_val(args, "--branch"))
            .unwrap_or_else(|| "main".into());
        let mut sql_arg = if let Some(sql_file) = flag_val(args, "--sql-file") {
            if sql_file == "-" {
                use std::io::Read as _;
                let mut buf = String::new();
                std::io::stdin().read_to_string(&mut buf)?;
                Some(buf)
            } else {
                Some(std::fs::read_to_string(&sql_file)?)
            }
        } else {
            flag_val(args, "--sql")
        };
        if sql_arg.as_deref() == Some("-") {
            use std::io::Read as _;
            let mut buf = String::new();
            std::io::stdin().read_to_string(&mut buf)?;
            sql_arg = Some(buf);
        }
        if sql_arg.is_none() {
            let db_str = db_path.to_string_lossy();
            let mut skipped_db = flag_val(args, "--db").is_some();
            let mut i = 0;
            while i < args.len() {
                match args[i].as_str() {
                    "--db" | "--branch" | "--rev" | "--sql" | "--sql-file" | "--allow-table" => {
                        i += 2
                    }
                    "--rw" | "--sandbox" => i += 1,
                    other
                        if other.starts_with("--db=")
                            || other.starts_with("--branch=")
                            || other.starts_with("--rev=")
                            || other.starts_with("--sql=")
                            || other.starts_with("--sql-file=")
                            || other.starts_with("--allow-table=") =>
                    {
                        i += 1;
                    }
                    other => {
                        if !skipped_db && other == db_str.as_ref() {
                            skipped_db = true;
                        } else {
                            sql_arg = Some(other.to_string());
                        }
                        i += 1;
                    }
                }
            }
        }
        let sql = sql_arg.ok_or(
        "usage: litebucket sql <app.sqlite3> [--branch <name> | --rev <rev_id>] [--rw [--sandbox [--allow-table <t>]...]] [--sql-file <path>] \"<SQL>\"",
    )?;
        let (target_path, is_rev) = if target == "main" {
            (db_path.clone(), false)
        } else {
            let repo = LocalBranchRepo::open(&db_path)?;
            if let Ok(rev) = repo.get_revision(&target) {
                (PathBuf::from(rev.snapshot_path), true)
            } else if rev_flag.is_some() {
                return Err(format!("historical revision '{target}' not found").into());
            } else {
                (repo.branch_path(&target)?, false)
            }
        };
        if is_rev && (rw || sandbox) {
            return Err(format!(
            "refusing --rw on immutable historical revision '{target}' (fork a branch with `litebucket branch --rev {target}` instead)"
        )
        .into());
        }
        if sandbox && target == "main" && url.is_none() {
            return Err(
                "refusing --sandbox on live 'main' database (specify an isolated --branch <name>)"
                    .into(),
            );
        }
        if sandbox && !rw {
            return Err("--sandbox requires --rw on an isolated branch".into());
        }
        let mut session;
        let mut local;
        let conn = if let Some(url) = &url {
            session = litebucket_vfs::OverlaySession::open_url(url)?;
            session
                .conn_mut()
                .set_limit(rusqlite::limits::Limit::SQLITE_LIMIT_ATTACHED, 0)?;
            session.conn_mut()
        } else {
            local = if rw {
                // Only a plain path may be a new database. A branch comes from the catalog: if its
                // file is gone, an empty one must not take its place.
                let mut flags = rusqlite::OpenFlags::default();
                if target != "main" {
                    flags.remove(rusqlite::OpenFlags::SQLITE_OPEN_CREATE);
                }
                rusqlite::Connection::open_with_flags(&target_path, flags)?
            } else {
                rusqlite::Connection::open_with_flags(
                    &target_path,
                    rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
                )?
            };
            &mut local
        };
        conn.busy_timeout(Duration::from_secs(5))?;
        if sandbox {
            let _ = conn.set_limit(rusqlite::limits::Limit::SQLITE_LIMIT_ATTACHED, 0);
            let _ = conn.set_db_config(rusqlite::config::DbConfig::SQLITE_DBCONFIG_DEFENSIVE, true);
            conn.execute_batch("PRAGMA trusted_schema = OFF; PRAGMA foreign_keys = ON;")?;
            let policy = litebucket_vfs::SqliteTableAccessPolicy {
                allowed_tables: if allow_tables.is_empty() {
                    None
                } else {
                    Some(allow_tables.into_iter().collect())
                },
                denied_tables: Default::default(),
            };
            litebucket_vfs::install_sqlite_authorizer_with_policy(
                conn,
                litebucket_vfs::SqliteSandboxMode::IsolatedBranchWrite,
                &policy,
            )?;
            let before_changes = conn.total_changes();
            conn.execute_batch("BEGIN IMMEDIATE;")?;
            let exec_res = conn.execute_batch(&sql);
            match exec_res {
                Ok(()) => {
                    conn.execute_batch("COMMIT;")?;
                    let changed = conn.total_changes().saturating_sub(before_changes);
                    println!(
                        "{}",
                        serde_json::to_string_pretty(&serde_json::json!({
                            "mode": "local-sandbox",
                            "branch": target,
                            "path": target_path.display().to_string(),
                            "rows_affected": changed,
                        }))?
                    );
                    return Ok(0);
                }
                Err(e) => {
                    let _ = conn.execute_batch("ROLLBACK;");
                    return Err(e.into());
                }
            }
        }
        if !rw {
            let _ = conn.set_limit(rusqlite::limits::Limit::SQLITE_LIMIT_ATTACHED, 0);
            let _ = conn.set_db_config(rusqlite::config::DbConfig::SQLITE_DBCONFIG_DEFENSIVE, true);
            litebucket_vfs::install_sqlite_authorizer(
                conn,
                litebucket_vfs::SqliteSandboxMode::ReadOnly,
            )?;
        }
        // An overlay migration may refer to columns introduced by an earlier
        // statement. Compile each statement only after the preceding one ran.
        use rusqlite::fallible_iterator::FallibleIterator as _;
        let mut batch = rusqlite::Batch::new(conn, &sql);
        let batch_mode = url.is_some() && rw;
        let mut stmt = if batch_mode {
            batch.next()?.ok_or(rusqlite::Error::Empty)?
        } else {
            conn.prepare(&sql)?
        };
        let before = conn.total_changes();
        while stmt.column_count() == 0 {
            let changed = stmt.execute([])?;
            if batch_mode && let Some(next) = batch.next()? {
                stmt = next;
                continue;
            }
            let changed = if batch_mode {
                conn.total_changes().saturating_sub(before)
            } else {
                changed as u64
            };
            println!(
                "{}",
                serde_json::to_string_pretty(&serde_json::json!({
                    "mode": if url.is_some() { "overlay" } else { "local" },
                    "branch": target,
                    "path": target_path.display().to_string(),
                    "rows_affected": changed,
                }))?
            );
            return Ok(0);
        }
        if batch_mode && batch.next()?.is_some() {
            return Err("a row-returning statement must be last in an overlay SQL batch".into());
        }
        let col_names: Vec<String> = stmt.column_names().map(|s| s.to_string()).collect();
        let mut rows_out = Vec::new();
        let mut rows = stmt.query([])?;
        while let Some(row) = rows.next()? {
            let mut obj = serde_json::Map::new();
            for (idx, name) in col_names.iter().enumerate() {
                let v = match row.get_ref(idx)? {
                    rusqlite::types::ValueRef::Null => serde_json::Value::Null,
                    rusqlite::types::ValueRef::Integer(n) => serde_json::json!(n),
                    rusqlite::types::ValueRef::Real(f) => serde_json::json!(f),
                    rusqlite::types::ValueRef::Text(t) => {
                        serde_json::json!(String::from_utf8_lossy(t).to_string())
                    }
                    rusqlite::types::ValueRef::Blob(b) => {
                        serde_json::json!(format!("<blob {}B>", b.len()))
                    }
                };
                obj.insert(name.clone(), v);
            }
            rows_out.push(serde_json::Value::Object(obj));
        }
        println!(
            "{}",
            serde_json::to_string_pretty(&serde_json::json!({
                "mode": if url.is_some() { "overlay" } else { "local" },
                "branch": target,
                "path": target_path.display().to_string(),
                "row_count": rows_out.len(),
                "rows": rows_out,
            }))?
        );
        Ok(0)
    })
}

async fn cmd_cloud_sql(
    args: &[String],
    rw: bool,
) -> Result<u8, Box<dyn std::error::Error + Send + Sync>> {
    let s3_cfg = S3Config::from_env()?;
    let prefix = default_prefix(args)?;
    let txid_flag = flag_val(args, "--txid");
    let at_flag = flag_val(args, "--at");
    let mut sql_arg = flag_val(args, "--sql");
    if sql_arg.is_none() {
        let mut i = 0;
        while i < args.len() {
            match args[i].as_str() {
                "--prefix" | "--txid" | "--at" | "--sql" | "--tenant-key-id" => i += 2,
                "--rw" => i += 1,
                other
                    if other.starts_with("--prefix=")
                        || other.starts_with("--txid=")
                        || other.starts_with("--at=")
                        || other.starts_with("--sql=")
                        || other.starts_with("--tenant-key-id=") =>
                {
                    i += 1;
                }
                other => {
                    sql_arg = Some(other.to_string());
                    i += 1;
                }
            }
        }
    }
    let sql = sql_arg.ok_or("usage: litebucket sql [--prefix <p>] [--at <ts>|--txid <N>] [--rw] \"<SQL>\"")?;
    let tenant_key_id = resolve_tenant_key_id(args);
    let prefix = if rw { prefix } else { that_is_there(&s3_cfg, prefix).await? };

    let output = tokio::task::spawn_blocking(move || -> Result<serde_json::Value, String> {
        let pin_txid = resolve_cli_target_txid(&s3_cfg, &prefix, txid_flag, at_flag)?
            .map(|(t, _)| t);
        let enc_key = EncryptionKey::from_env()?;
        let mut opts = S3VfsOptions::new(&prefix);
        opts.encryption_key = enc_key;
        opts.tenant_key_id = tenant_key_id;
        opts.sync_mode = SyncMode::Strict;
        opts.write_lease = rw;
        opts.create_bucket = rw;
        if let Some(pin) = pin_txid {
            opts.pin_txid = Some(pin);
        }
        let db = S3SqliteDb::open(s3_cfg, opts).map_err(|e| e.to_string())?;
        if !rw {
            let _ = db
                .conn()
                .set_limit(rusqlite::limits::Limit::SQLITE_LIMIT_ATTACHED, 0);
            let _ = db
                .conn()
                .set_db_config(rusqlite::config::DbConfig::SQLITE_DBCONFIG_DEFENSIVE, true);
            let _ = db.conn().execute_batch("PRAGMA query_only = ON;");
        }
        let mut stmt = db.conn().prepare(&sql).map_err(|e| e.to_string())?;
        let col_names: Vec<String> = stmt.column_names().map(|s| s.to_string()).collect();
        if col_names.is_empty() {
            let changed = db.conn().execute(&sql, []).map_err(|e| e.to_string())?;
            return Ok(serde_json::json!({
                "txid": db.current_txid(),
                "rows_affected": changed
            }));
        }
        let mut rows_out = Vec::new();
        let mut rows = stmt.query([]).map_err(|e| e.to_string())?;
        while let Some(row) = rows.next().map_err(|e| e.to_string())? {
            let mut obj = serde_json::Map::new();
            for (idx, name) in col_names.iter().enumerate() {
                let v = match row.get_ref(idx).map_err(|e| e.to_string())? {
                    rusqlite::types::ValueRef::Null => serde_json::Value::Null,
                    rusqlite::types::ValueRef::Integer(n) => serde_json::json!(n),
                    rusqlite::types::ValueRef::Real(f) => serde_json::json!(f),
                    rusqlite::types::ValueRef::Text(t) => {
                        serde_json::json!(String::from_utf8_lossy(t).to_string())
                    }
                    rusqlite::types::ValueRef::Blob(b) => serde_json::json!(format!("<blob {}B>", b.len())),
                };
                obj.insert(name.clone(), v);
            }
            rows_out.push(serde_json::Value::Object(obj));
        }
        Ok(serde_json::json!({
            "txid": db.current_txid(),
            "row_count": rows_out.len(),
            "rows": rows_out
        }))
    })
    .await??;
    println!("{}", serde_json::to_string_pretty(&output)?);
    Ok(0)
}

/// Read-only, WAL-safe parity comparison between two SQLite databases (e.g., a Litestream restore
/// vs a LiteBucket restore). Verifies `integrity_check` + `foreign_key_check` on both DBs and
/// compares every user table's schema & rows while ignoring internal replication metadata tables
/// (`_litestream_seq`, `_litestream_lock`, `_litebucket_applied_changesets`).
fn cmd_compare(args: &[String]) -> Result<u8, Box<dyn std::error::Error + Send + Sync>> {
    let include_rows = args.iter().any(|a| a == "--rows");
    let max_rows_per_table: usize = flag_val(args, "--limit")
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(200);

    let mut positionals: Vec<PathBuf> = Vec::new();
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--limit" => i += 2,
            "--rows" => i += 1,
            other if other.starts_with("--limit=") => i += 1,
            other if other.starts_with('-') => {
                return Err(format!("unknown flag for compare: {other}").into());
            }
            other => {
                positionals.push(PathBuf::from(other));
                i += 1;
            }
        }
    }
    if positionals.len() != 2 {
        return Err("usage: litebucket compare <db_a.sqlite3> <db_b.sqlite3> [--rows] [--limit <N>]".into());
    }
    let db_a = &positionals[0];
    let db_b = &positionals[1];

    let tmp_dir = std::env::temp_dir().join(format!(
        "litebucket-compare-{}",
        uuid::Uuid::new_v4().simple()
    ));
    std::fs::create_dir_all(&tmp_dir)?;
    struct CleanDir(PathBuf);
    impl Drop for CleanDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    let _cleanup = CleanDir(tmp_dir.clone());

    let snap_a = tmp_dir.join("a.sqlite3");
    let snap_b = tmp_dir.join("b.sqlite3");
    litebucket_vfs::capture_consistent_snapshot(db_a, &snap_a)?;
    litebucket_vfs::capture_consistent_snapshot(db_b, &snap_b)?;

    let check_db = |path: &PathBuf| -> Result<(rusqlite::Connection, String, Vec<String>), Box<dyn std::error::Error + Send + Sync>> {
        let conn = rusqlite::Connection::open_with_flags(
            path,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )?;
        let integrity: String = conn.query_row("PRAGMA integrity_check;", [], |r| r.get(0))?;
        let fk_errors: Vec<String> = {
            let mut fk_stmt = conn.prepare("PRAGMA foreign_key_check;")?;
            let out: Vec<String> = fk_stmt
                .query_map([], |r| {
                    let table: String = r.get(0)?;
                    let rowid: Option<i64> = r.get(1)?;
                    let parent: String = r.get(2)?;
                    Ok(format!("{table}({rowid:?})->{parent}"))
                })?
                .collect::<Result<Vec<_>, _>>()?;
            drop(fk_stmt);
            out
        };
        Ok((conn, integrity, fk_errors))
    };

    let (conn_a, integrity_a, fk_a) = check_db(&snap_a)?;
    let (conn_b, integrity_b, fk_b) = check_db(&snap_b)?;

    let diff = litebucket_vfs::diff_connections(
        Some(&conn_a),
        Some(&conn_b),
        true,
        include_rows,
        max_rows_per_table,
        None,
    )?;

    let identical = integrity_a == "ok"
        && integrity_b == "ok"
        && fk_a.is_empty()
        && fk_b.is_empty()
        && diff.changed_tables.is_empty()
        && diff.schema_changes.is_empty();

    println!(
        "{}",
        serde_json::to_string_pretty(&serde_json::json!({
            "identical": identical,
            "db_a": {
                "path": db_a.display().to_string(),
                "integrity": integrity_a,
                "fk_errors": fk_a,
            },
            "db_b": {
                "path": db_b.display().to_string(),
                "integrity": integrity_b,
                "fk_errors": fk_b,
            },
            "total_tables_compared": diff.total_tables_compared,
            "changed_tables": diff.changed_tables,
            "row_diffs": diff.row_diffs,
            "schema_changes": diff.schema_changes,
        }))?
    );
    Ok(if identical { 0 } else { 2 })
}

/// Zero-FUSE continuous local `.sqlite3` read-replica mirror for BI tools (DuckDB, Metabase,
/// Datasette, TablePlus, `sqlite3`). Atomically refreshes `<out>` whenever `head_txid` advances!
async fn cmd_sync_local(args: &[String]) -> Result<u8, Box<dyn std::error::Error + Send + Sync>> {
    let s3_cfg = S3Config::from_env()?;
    let prefix = default_prefix(args)?;
    let out_path = PathBuf::from(
        flag_val(args, "-o")
            .or_else(|| flag_val(args, "--out"))
            .ok_or("usage: litebucket sync-local [--prefix <p>] -o <replica.sqlite3> [--interval-ms 2000] [--once]")?,
    );
    let interval_ms: u64 = flag_val(args, "--interval-ms")
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(2_000);
    let once = args.iter().any(|a| a == "--once");
    let eff_key = resolve_encryption_key(args)?;

    let mut last_txid = 0u64;
    loop {
        let cfg = s3_cfg.clone();
        let p = prefix.clone();
        let out = out_path.clone();
        let key_c = eff_key.clone();
        let prev = last_txid;
        let synced = match tokio::task::spawn_blocking(move || -> Result<Option<(u64, u64)>, String> {
            let client: Arc<dyn litebucket_cas::BlockingObjectStore> =
                Arc::new(BlockingS3Client::new(cfg).map_err(|e| e.to_string())?);
            let info = inspect_prefix_with_store(Arc::clone(&client), &p).map_err(|e| e.to_string())?;
            if info.head_txid == 0 || (info.head_txid == prev && out.exists()) {
                return Ok(None);
            }
            let rep = pull_sqlite_file_with_store_opts(client, &p, &out, None, key_c)
                .map_err(|e| e.to_string())?;
            Ok(Some((rep.txid, rep.bytes_written)))
        })
        .await?
        {
            Ok(v) => v,
            Err(e) if once => return Err(e.into()),
            Err(e) => {
                warn!(prefix = %prefix, error = %e, "sync-local tick failed; will retry");
                None
            }
        };

        if let Some((txid, bytes)) = synced {
            last_txid = txid;
            println!(
                "{}",
                serde_json::json!({
                    "event": "local_mirror_synced",
                    "prefix": prefix,
                    "path": out_path.display().to_string(),
                    "txid": txid,
                    "bytes": bytes
                })
            );
        }
        if once {
            return Ok(0);
        }
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_millis(interval_ms)) => {}
            _ = wait_for_termination_signal() => return Ok(0),
        }
    }
}

/// Discover tenant SQLite files inside `--tenants-dir` matching either:
/// - `<tenants_dir>/<tenant>/main.sqlite3` (or `*.sqlite3` / `*.sqlite` inside `<tenant>/`)
/// - `<tenants_dir>/<tenant>.sqlite3` (or `<tenant>.sqlite`)
///
/// Returns sorted `(tenant_id, db_path)` pairs after strict InfoSec `sanitize_tenant_id` validation.
fn flag_vals(args: &[String], name: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut i = 0;
    while i < args.len() {
        if args[i] == name && i + 1 < args.len() {
            out.push(args[i + 1].clone());
            i += 2;
        } else if let Some(rest) = args[i].strip_prefix(&format!("{name}=")) {
            out.push(rest.to_string());
            i += 1;
        } else {
            i += 1;
        }
    }
    out
}

/// The port for the endpoints, not open yet: whether somebody else has it shows here, but nobody can connect.
async fn take_port(addr: &str) -> std::io::Result<tokio::net::TcpSocket> {
    use tokio::net::TcpSocket;
    let mut taken = Err(std::io::Error::new(std::io::ErrorKind::InvalidInput, format!("{addr} has no address")));
    for addr in tokio::net::lookup_host(addr).await? {
        let socket = if addr.is_ipv4() { TcpSocket::new_v4() } else { TcpSocket::new_v6() };
        taken = socket.and_then(|socket| {
            #[cfg(not(windows))] // there it would let two programs have the same port
            socket.set_reuseaddr(true)?;
            socket.bind(addr).map(|()| socket)
        });
        if taken.is_ok() {
            break;
        }
    }
    taken
}

/// The app runs, so the port may be open. If another program that had taken it as well was faster, the app has to end
/// too: it would go on without a backup.
async fn open_port(port: tokio::net::TcpSocket, app: Option<&mut Child>) -> std::io::Result<tokio::net::TcpListener> {
    let open = port.listen(1024);
    if let (Err(_), Some(app)) = (&open, app) {
        terminate_pgroup_gracefully(app, Duration::from_secs(25)).await;
    }
    open
}

/// An app may take its time to end, and goes on saving meanwhile. Docker kills everything 10 s after the signal (`asked`), and then only what is
/// uploaded is left. So from the fifth second on, this uploads without a pause. Not before: most apps have ended by then, and if the bucket is
/// silent for a moment, an upload that hangs holds up the last one, after the app. None begins that would make that one come too late.
/// Whoever is still alive after 10 s has more time, and it goes on.
/// Once the app has ended, only the last upload counts. One that is still under way then makes way for it if it takes much longer than usual.
async fn uploads_until(
    all_have_ended: impl Future<Output = ()>,
    pass: &(impl Fn(bool, Option<&MakesWay>) -> Result<bool, VfsError> + Clone + Send + 'static),
    pass_ms: &std::sync::atomic::AtomicU64,
    asked: Instant,
) {
    const DOCKER_WAITS: Duration = Duration::from_secs(10);
    tokio::pin!(all_have_ended);
    let mut wait = Duration::from_secs(5).saturating_sub(asked.elapsed());
    loop {
        tokio::select! {
            _ = &mut all_have_ended => return,
            _ = tokio::time::sleep(wait) => wait = Duration::from_millis(100),
        }
        let two = Duration::from_millis(2 * pass_ms.load(std::sync::atomic::Ordering::Relaxed));
        if asked.elapsed() < DOCKER_WAITS && asked.elapsed() + two > DOCKER_WAITS {
            continue;
        }
        let (pass, makes_way) = (pass.clone(), MakesWay::default());
        // What goes wrong is on stderr, and the last pass comes after this.
        let mut under_way = tokio::task::spawn_blocking({
            let makes_way = makes_way.clone();
            move || pass(false, Some(&makes_way))
        });
        tokio::select! {
            _ = &mut under_way => {}
            _ = &mut all_have_ended => {
                makes_way.now(Duration::from_secs(2));
                let _ = under_way.await;
                return;
            }
        }
    }
}

fn spawn_replicate_child(
    exec_cmd: Option<&str>,
    trailing_cmd: &[String],
) -> Result<Option<Child>, Box<dyn std::error::Error + Send + Sync>> {
    if !trailing_cmd.is_empty() {
        let mut cmd = Command::new(&trailing_cmd[0]);
        if trailing_cmd.len() > 1 {
            cmd.args(&trailing_cmd[1..]);
        }
        cmd.stdin(Stdio::inherit())
            .stdout(Stdio::inherit())
            .stderr(Stdio::inherit());
        #[cfg(unix)]
        cmd.process_group(0);
        // SAFETY: it only calls `setrlimit`.
        #[cfg(unix)]
        unsafe {
            cmd.pre_exec(litebucket_vfs::open_files::go_back_to_the_given_limit);
        }
        return Ok(Some(cmd.spawn()?));
    }
    if let Some(shell_cmd) = exec_cmd {
        let mut cmd = Command::new("sh");
        cmd.arg("-c")
            .arg(shell_cmd)
            .stdin(Stdio::inherit())
            .stdout(Stdio::inherit())
            .stderr(Stdio::inherit());
        #[cfg(unix)]
        cmd.process_group(0);
        // SAFETY: it only calls `setrlimit`.
        #[cfg(unix)]
        unsafe {
            cmd.pre_exec(litebucket_vfs::open_files::go_back_to_the_given_limit);
        }
        return Ok(Some(cmd.spawn()?));
    }
    Ok(None)
}

/// Returns the signal that the app gets for it. The images of php-fpm and nginx stop with SIGQUIT, and at that one these finish their requests
/// first. SIGTERM cuts them off. It listens from the call on, not only from the first `await`.
fn wait_for_termination_signal() -> impl Future<Output = i32> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{Signal, SignalKind, signal};
        async fn came(signal: std::io::Result<Signal>) {
            match signal {
                Ok(mut signal) => drop(signal.recv().await),
                Err(_) => std::future::pending().await,
            }
        }
        let [term, ctrl_c, quit] = [SignalKind::terminate(), SignalKind::interrupt(), SignalKind::quit()].map(signal);
        async {
            tokio::select! {
                _ = came(term) => libc::SIGTERM,
                _ = came(ctrl_c) => libc::SIGTERM,
                _ = came(quit) => libc::SIGQUIT,
            }
        }
    }
    #[cfg(not(unix))]
    async {
        let _ = tokio::signal::ctrl_c().await;
        libc::SIGTERM
    }
}

/// The app of `replicate` once it runs, and who was our child right before that.
type App = std::sync::OnceLock<(u32, BTreeSet<i32>)>;

/// The signal that the app gets for a stop, and when that came. Also if it's a while ago, and as often as somebody asks.
type Stop = watch::Receiver<Option<(i32, Instant)>>;

async fn stopped(stop: &mut Stop) -> (i32, Instant) {
    match stop.wait_for(Option::is_some).await.ok().and_then(|came| *came) {
        Some(came) => came,
        None => std::future::pending().await,
    }
}

fn exit_status_to_code(status: std::process::ExitStatus) -> u8 {
    match status.code() {
        Some(c) if (0..=255).contains(&c) => c as u8,
        Some(_) => 1,
        None => 143,
    }
}

/// Each database once as a whole, under a new name, while everything keeps running. It is a command of its own and no option of
/// `replicate`: versions that don't know an option ignore it, and would go on with whatever is under that name.
async fn cmd_safe_copy(args: &[String]) -> Result<u8, Box<dyn std::error::Error + Send + Sync>> {
    let (mut dbs, mut encrypted) = (Vec::new(), false);
    let mut rest = args.iter();
    while let Some(arg) = rest.next() {
        match arg.as_str() {
            "--encrypted" => encrypted = true,
            "--tenant-key-id" if rest.next().is_some() => {}
            "--db" => {
                // The path can have a `=`, too.
                let db = rest.next().and_then(|db| db.rsplit_once('=')).filter(|(file, name)| !file.is_empty() && !name.trim_matches(['/', ' ']).is_empty());
                let (file, name) = db.ok_or("--db needs <file>=<new name>")?;
                dbs.push((PathBuf::from(file), name.trim().trim_matches('/').to_string()));
            }
            "-h" | "--help" => {
                eprintln!(
                    "litebucket safe-copy --db <file>=<new name> [--db ...] [--encrypted] [--tenant-key-id <id>]\n\n\
                     Uploads each database once as a whole. The app and litebucket replicate can keep running.\n\
                     It ends with an error if something has used that name before, or if there is no such file.\n\n\
                     \x20 --encrypted           End with an error if LITEBUCKET_ENCRYPTION_KEY is not set, instead of uploading in clear text\n\
                     \x20 --tenant-key-id <id>  Use the key of this tenant"
                );
                return Ok(0);
            }
            other => return Err(format!("safe-copy doesn't know {other:?}. Nothing has been uploaded").into()),
        }
    }
    if dbs.is_empty() {
        return Err("safe-copy needs --db <file>=<new name>".into());
    }
    let key = match (EncryptionKey::from_env()?, resolve_tenant_key_id(args)) {
        (None, id) if encrypted || id.is_some() => return Err("LITEBUCKET_ENCRYPTION_KEY is not set here. Nothing has been uploaded".into()),
        (Some(key), Some(id)) => Some(key.derive_for_tenant(&id)?),
        (key, _) => key,
    };
    let s3_cfg = S3Config::from_env()?;
    let failed = tokio::task::spawn_blocking(move || -> Result<Vec<String>, String> {
        let store: Arc<dyn litebucket_cas::BlockingObjectStore> = Arc::new(BlockingS3Client::new(s3_cfg).map_err(|e| e.to_string())?);
        Ok(dbs.iter().filter_map(|(file, name)| safe_copy(&store, key.clone(), file, name).err()).collect())
    })
    .await??;
    // The others are there.
    if failed.is_empty() { Ok(0) } else { Err(failed.join("\n").into()) }
}

/// The name can be the live backup of another server by now, or in a moment, and its app would lose what it has written since. So a
/// copy is only ever the first commit under its name.
fn safe_copy(store: &Arc<dyn litebucket_cas::BlockingObjectStore>, key: Option<EncryptionKey>, file: &std::path::Path, name: &str) -> Result<(), String> {
    const NEW: &str = "Take a name that nothing has used before";
    let given = file.display();
    // SQLite keeps the newest rows beside the real file, not beside a link to it.
    let file = file.canonicalize().map_err(|e| format!("{given} was not copied, because there is no such file, or this user can't see it ({e})"))?;
    if !store.list_prefix(&format!("{name}/")).map_err(|e| format!("{given} was not copied: {e}"))?.is_empty() {
        return Err(format!("there is something under {name:?} already, so {given} was not copied. {NEW}"));
    }
    let config = WalReplicatorConfig {
        only_a_new_name: true,
        // It never goes on from anywhere, so nobody needs its place. And it leaves the file as it is.
        persist_position: false,
        passive_shadow: true,
        checkpoint_threshold_pages: 0,
        compact_every_txids: 0,
        ..WalReplicatorConfig::production()
    };
    match WalReplicator::with_config(Arc::clone(store), file, name, key, config).sync_once() {
        Ok(done) if done.txid == 1 && done.mode == "bootstrap" => {
            println!("{}", serde_json::to_string(&done).map_err(|e| e.to_string())?);
            Ok(())
        }
        Ok(done) => Err(format!("{given}: this is no whole copy ({} at txid {}). {NEW}", done.mode, done.txid)),
        Err(VfsError::Fenced) => Err(format!("somebody else was faster and has used {name:?}, so {given} was not copied. {NEW}")),
        Err(e) => Err(format!("it isn't certain that {given} was copied: {e}. Don't rely on {name:?}. {NEW}")),
    }
}

/// Hardened Incremental SQLite WAL-Frame Replicator (Disk mode).
///
/// Runs stock boring WAL SQLite on persistent local NVMe (Kamal / VPS) with ZERO VFS in the
/// app's hot path while shipping incremental 4 KB `LTX1` diffs directly into LiteBucket's native
/// S3/R2 bucket format (persistent SQLite read-mark, O(delta) tail-seek, lossless controlled
/// checkpointing, periodic compaction + PITR retention GC, `If-None-Match: *` 412 fencing,
/// optional `--lock-file` flock handoff for Kamal zero-downtime deploy overlaps, repeatable `--db`
/// and `--tenants-dir` in one parallel pool, `--exec` process supervision, and zero-RPO `SIGTERM`
/// final WAL drain).
async fn cmd_replicate(args: &[String]) -> Result<u8, Box<dyn std::error::Error + Send + Sync>> {
    let ((came, stop), app) = (watch::channel(None), App::new());
    // It starts no app, so a signal simply ends it.
    if args.iter().take_while(|arg| *arg != "--").any(|arg| arg == "--once") {
        return replicate(args, stop, &app).await;
    }
    // From the beginning: process 1 of a container doesn't get a signal that nobody listens for, and would start the app after the stop.
    let signal = wait_for_termination_signal();
    tokio::spawn(async move { came.send_replace(Some((signal.await, Instant::now()))) });
    // `select!` drops what has lost. This has to stay as it is until the process is gone: with the lock of `--lock-file`, the next one would begin while the app still writes.
    let replicates = replicate(args, stop, &app);
    tokio::pin!(replicates);
    tokio::select! {
        done = &mut replicates => done,
        // Nothing is uploaded any more then, and nobody says that everything is fine.
        () = the_second_ctrl_c(&app) => {
            if let Some((pid, others)) = app.get() {
                kill_everything(Some(*pid), others).await;
            }
            std::process::exit(130);
        }
    }
}

async fn replicate(args: &[String], mut stop: Stop, app: &App) -> Result<u8, Box<dyn std::error::Error + Send + Sync>> {
    // Split CLI flags before `--` from optional supervised child command after `--`.
    let (flag_args, trailing_cmd): (&[String], &[String]) =
        if let Some(pos) = args.iter().position(|a| a == "--") {
            (&args[..pos], &args[pos + 1..])
        } else {
            (args, &[])
        };

    if flag_args.iter().any(|a| a == "-h" || a == "--help") {
        eprintln!(
            "usage: litebucket replicate [--db <path>[=<prefix>]]... [--prefix <p>] [--tenants-dir <dir> [--prefix-root tenants] [--per-tenant-key]] [--lock-file <path>]\n\
             \n\
             OPTIONS:\n\
             \x20 --db <path>[=<prefix>]      Local SQLite file to replicate (repeatable; auto-restored on boot if absent)\n\
             \x20                             Give each file a prefix of its own. Without one, it goes to the default below, whatever\n\
             \x20                             the file is called, and replaces the backup of another file there\n\
             \x20 --prefix <prefix>           Default S3/R2 prefix for a single --db (default: S3_PREFIX or \"app/db\")\n\
             \x20 --tenants-dir <dir>         Watch & replicate all tenant SQLite files in parallel (can combine with --db!)\n\
             \x20 --prefix-root <prefix>      Prefix root for --tenants-dir mode (default: \"tenants\")\n\
             \x20 --per-tenant-key            Derive HKDF per-tenant AES-256-GCM keys from LITEBUCKET_ENCRYPTION_KEY\n\
             \x20 --tenant-key-id <id>        Derive HKDF key for explicit --db target(s)\n\
             \x20 --lock-file <path>          Exclusive flock path on shared volume for Kamal zero-downtime deploy handoff\n\
             \x20 --interval-ms <ms>          WAL poll interval in ms (default: 1000)\n\
             \x20 --checkpoint-pages <N>      Controlled WAL TRUNCATE checkpoint threshold in pages (default: 1000; 0 disables)\n\
             \x20 --passive                   Shadow mode alongside Litestream: read-only snapshots, no checkpointing, no read-mark pin, no auto-restore\n\
             \x20 --state-dir <dir>           Store WAL position bookmarks in <dir> instead of beside live SQLite files\n\
             \x20 --compact-every <N>         Periodic S3 LTX compaction cadence in txids (default: 64; 0 disables)\n\
             \x20 --retain <N>                Minimum recent LTX txids retained for PITR during GC (default: 32 / LITEBUCKET_RETAIN_TXIDS)\n\
             \x20 --retain-hours <H>          Time-based PITR retention window in hours (default: 168 / LITEBUCKET_RETAIN_HOURS)\n\
             \x20 --force-overwrite           Let much smaller databases replace their backups: ALL of them, tenants too (only for one start)\n\
             \x20 --only-if-refused           With --once --force-overwrite: upload nothing if the database isn't refused (any more)\n\
             \x20 --metrics-addr <host:port>  Expose Gear 1 Prometheus /metrics, /healthz, and /ready HTTP endpoints\n\
             \x20 --max-lag-secs <N>          /ready says 503 until the first pass was good, and once the last good one is more than\n\
             \x20                             N seconds ago (default: 60; 0: however long ago). A pass isn't good if a --db file\n\
             \x20                             can't be uploaded, or if one fails and nothing else was. Also 503 if nobody can restore the\n\
             \x20                             backup of a --db file, if another writer has taken over a database, and while replicate is\n\
             \x20                             ending\n\
             \x20 --once                      Run one replication pass (and auto-restore if absent) then exit. If a --db file isn't there and\n\
             \x20                             has no backup, stderr says so, and it's no error. Without --once, it's one at the end, if\n\
             \x20                             none of them has ever been there\n\
             \x20 --exec \"<shell cmd>\"        Supervise app process, end it at SIGTERM, SIGINT or SIGQUIT, and drain final WAL before exit\n\
             \x20 -- <cmd...>                 Supervise app argv directly (alternative to --exec)"
        );
        return Ok(0);
    }

    litebucket_vfs::open_files::allow_many_open_files();
    let s3_cfg = S3Config::from_env()?;
    let interval_ms: u64 = flag_val(flag_args, "--interval-ms")
        .or_else(|| env_non_empty("LITEBUCKET_REPLICATE_INTERVAL_MS"))
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(1000);
    let once = flag_args.iter().any(|a| a == "--once");
    let per_tenant_key = flag_args.iter().any(|a| a == "--per-tenant-key");
    let tenant_key_id = resolve_tenant_key_id(flag_args);
    let exec_cmd = flag_val(flag_args, "--exec");
    let metrics_addr = flag_val(flag_args, "--metrics-addr")
        .or_else(|| env_non_empty("LITEBUCKET_METRICS_ADDR"));
    let max_lag_secs: u64 = flag_val(flag_args, "--max-lag-secs")
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(60);
    let mut lock_files: BTreeSet<PathBuf> = flag_val(flag_args, "--lock-file").map(PathBuf::from).into_iter().collect();
    let mut tenants_dir = flag_val(flag_args, "--tenants-dir").map(PathBuf::from);
    let mut prefix_root = flag_val(flag_args, "--prefix-root")
        .unwrap_or_else(|| "tenants".into())
        .trim_matches('/')
        .to_string();

    let mut rep_cfg = WalReplicatorConfig::production();
    if once {
        rep_cfg.async_compact = false;
    }
    if let Some(n) = flag_val(flag_args, "--compact-every").and_then(|s| s.trim().parse::<u64>().ok()) {
        rep_cfg.compact_every_txids = n;
    }
    if let Some(n) = flag_val(flag_args, "--retain")
        .or_else(|| env_non_empty("LITEBUCKET_RETAIN_TXIDS"))
        .and_then(|s| s.trim().parse::<u64>().ok())
    {
        rep_cfg.retain_txids = n;
    }
    let retain_hours = flag_val(flag_args, "--retain-hours")
        .or_else(|| env_non_empty("LITEBUCKET_RETAIN_HOURS"))
        .and_then(|s| s.trim().parse::<u64>().ok())
        .unwrap_or(168);
    rep_cfg.retain_duration_secs = retain_hours.saturating_mul(3600);
    if let Some(n) = flag_val(flag_args, "--checkpoint-pages").and_then(|s| s.trim().parse::<usize>().ok())
    {
        rep_cfg.checkpoint_threshold_pages = n;
    }
    if flag_args.iter().any(|a| a == "--force-overwrite") {
        rep_cfg.allow_destructive_shrink = true;
    }
    rep_cfg.only_if_refused = flag_args.iter().any(|a| a == "--only-if-refused");
    if rep_cfg.only_if_refused && !once {
        return Err("--only-if-refused only goes with --once: otherwise there would be no backup from then on".into());
    }
    let passive_shadow = flag_args.iter().any(|a| a == "--passive");
    if passive_shadow {
        rep_cfg.passive_shadow = true;
        rep_cfg.checkpoint_threshold_pages = 0;
    }
    if let Some(state_dir) = flag_val(flag_args, "--state-dir") {
        rep_cfg.position_dir = Some(PathBuf::from(state_dir));
    }
    rep_cfg.program = std::env::current_exe().ok();

    // Parse repeatable `--db <path>[=<prefix>]` targets, or auto-discover a storage directory
    // (`litebucket replicate /rails/storage`, `litebucket replicate --once /rails/storage`,
    // or default `/rails/storage` / `./storage`).
    let raw_dbs = flag_vals(flag_args, "--db");
    let mut dbs: Vec<ReplicateDbTarget> = Vec::new();
    let positional_dir: Option<PathBuf> = find_replicate_positional_dir(flag_args);
    let place_for = |stem: &str| {
        let root = std::env::var("LITEBUCKET_PREFIX_ROOT").unwrap_or_else(|_| "litebucket".into());
        [root.trim_matches('/'), stem].into_iter().filter(|part| !part.is_empty()).collect::<Vec<_>>().join("/")
    };
    // Which folder was given, or found, and whether it counts.
    let mut folder = positional_dir.clone().map(|dir| (dir, false));

    if raw_dbs.is_empty() && tenants_dir.is_none() {
        let storage_dir = positional_dir
            .clone()
            .or_else(|| std::env::var("STORAGE_ROOT").ok().filter(|s| !s.trim().is_empty()).map(PathBuf::from))
            .or_else(|| {
                let rails = PathBuf::from("/rails/storage");
                if rails.is_dir() {
                    Some(rails)
                } else {
                    let local = PathBuf::from("storage");
                    local.is_dir().then_some(local)
                }
            });
        if let Some(dir) = storage_dir {
            folder = Some((dir.clone(), true));
            prefix_root = place_for("tenants");
            dbs.push(ReplicateDbTarget {
                path: dir.join("production.sqlite3"),
                prefix: place_for("production"),
                tenant_key_id: tenant_key_id.clone(),
            });
            tenants_dir = Some(dir.join("tenants"));
            if lock_files.is_empty() {
                // If the database is a link, another replicator may have been started in the folder of the real file.
                let real = litebucket_vfs::real_path(&dir.join("production.sqlite3"));
                lock_files = [litebucket_vfs::real_path(&dir).join("litebucket.lock"), real.with_file_name("litebucket.lock")].into();
            }
        } else {
            return Err(
                "usage: litebucket replicate [storage_dir] [--db <path>[=<prefix>]]... [--tenants-dir <dir>] [--lock-file <path>] [-- <cmd...>]"
                    .into(),
            );
        }
    } else {
        for spec in raw_dbs {
            let (path_str, pfx) = match spec.split_once('=') {
                Some((p, pf)) if !pf.trim().is_empty() => (p, pf.trim().to_string()),
                _ => (spec.as_str(), prefix_for_an_app(flag_args)),
            };
            dbs.push(ReplicateDbTarget {
                path: PathBuf::from(path_str),
                prefix: pfx,
                tenant_key_id: tenant_key_id.clone(),
            });
        }
    }

    let s3_cfg_bg = s3_cfg.clone();
    let store: Arc<dyn litebucket_cas::BlockingObjectStore> = Arc::new(
        tokio::task::spawn_blocking(move || BlockingS3Client::new(s3_cfg_bg)).await??,
    );
    let base_key = EncryptionKey::from_env()?;

    // Optional exclusive volume flock handoff (Kamal zero-downtime deploy overlap!).
    // Waits cleanly for the previous container's replicator to drain and release its lock.
    let mut _volume_locks = Vec::new();
    for lock_path in &lock_files {
        let mut logged_wait = false;
        loop {
            match VolumeLock::try_acquire(lock_path)? {
                Some(lock) => {
                    info!(lock = %lock.path().display(), "acquired exclusive replication volume lock");
                    _volume_locks.push(lock);
                    break;
                }
                None => {
                    if once {
                        return Err(format!(
                            "replication volume lock {} is held by another process",
                            lock_path.display()
                        )
                        .into());
                    }
                    if !logged_wait {
                        info!(lock = %lock_path.display(), "waiting for previous container to release replication volume lock");
                        logged_wait = true;
                    }
                    tokio::select! {
                        _ = stopped(&mut stop) => {
                            info!(lock = %lock_path.display(), "received termination signal while waiting for volume lock; exiting cleanly");
                            return Ok(0);
                        }
                        _ = tokio::time::sleep(Duration::from_millis(100)) => {}
                    }
                }
            }
        }
    }

    if let Some((folder, counts)) = &folder {
        let where_to = match (counts, &positional_dir) {
            (true, Some(_)) => "instead of the folder",
            (true, None) => "after `replicate`",
            (false, _) => "instead of the folder, --db, --tenants-dir and --prefix-root",
        };
        let tenants = tenants_dir.as_deref().map(|dir| (dir, prefix_root.as_str()));
        let has_a_lock = flag_val(flag_args, "--lock-file").is_some();
        if let Some(line) = what_a_folder_leaves_out(folder, *counts, &dbs, tenants, has_a_lock, place_for, where_to) {
            litebucket_vfs::vfs::say_on_stderr(&line, Instant::now() + Duration::from_secs(1));
        }
    }
    let single_explicit_mode = dbs.len() == 1 && tenants_dir.is_none();
    let mut given = GivenFiles::new(&dbs, flag_vals(flag_args, "--db").is_empty());
    let explicit_count = dbs.len();
    let pool_cfg = ReplicatePoolConfig {
        dbs,
        tenants_dir,
        prefix_root,
        per_tenant_key,
        auto_restore: !passive_shadow,
        max_workers: 8,
        replicator: rep_cfg,
    };
    let mut pool = Arc::new(std::sync::Mutex::new(WalReplicatorPool::try_new(Arc::clone(&store), base_key.clone(), pool_cfg.clone())?));

    // Auto-restore missing explicit DBs from S3/R2 on boot (Litestream parity!)
    // Propagate real S3/auth/decryption errors instead of silently swallowing them.
    let mut was_given_up = false;
    {
        let p = Arc::clone(&pool);
        let restored = tokio::task::spawn_blocking(move || {
            p.lock()
                .unwrap_or_else(|e| e.into_inner())
                .restore_missing_explicit_dbs()
        });
        tokio::select! {
            restored = restored => for (pfx, txid, bytes) in restored?? {
                info!(prefix = %pfx, txid, bytes, "restored local SQLite database from S3/R2 on boot");
            },
            _ = stopped(&mut stop) => {
                info!("asked to end before the first upload. If a backup was being fetched, the next start fetches it again");
                // The others can have rows that are only on this disk, so all goes on as at any other stop. The fetch doesn't let go of its pool before it's through. If that is just
                // now, it does no harm: the file gets its name last, and is complete.
                was_given_up = true;
                pool = Arc::new(std::sync::Mutex::new(WalReplicatorPool::after_a_given_up_fetch(store, base_key, pool_cfg)?));
            }
        }
    }
    // What the endpoints answer with. The pool itself is locked for as long as a pass takes.
    let status = Arc::new(std::sync::Mutex::new(pool.lock().unwrap_or_else(|e| e.into_inner()).status()));

    // How long the last one took, and when the last one without an error began: it only has what was there by then.
    let pass_ms = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let all_uploaded = Arc::new(std::sync::Mutex::new(None::<Instant>));
    let run_pool_pass = {
        let (pool, status, refusals) = (Arc::clone(&pool), Arc::clone(&status), Arc::new(std::sync::Mutex::new(Refusals::default())));
        let (pass_ms, all_uploaded) = (Arc::clone(&pass_ms), Arc::clone(&all_uploaded));
        move |emit_noop: bool, makes_way: Option<&MakesWay>| -> Result<bool, VfsError> {
            let mut guard = pool.lock().unwrap_or_else(|e| e.into_inner());
            let began = Instant::now();
            let outcomes = guard.sync_pass_that(makes_way);
            pass_ms.store(began.elapsed().as_millis() as u64, std::sync::atomic::Ordering::Relaxed);
            *status.lock().unwrap_or_else(|e| e.into_inner()) = guard.status();
            let mut single_fenced = false;
            let mut had_error = false;
            for out in outcomes {
                match out {
                    Ok(r) if r.mode != "noop" || r.checkpointed || r.compacted || emit_noop => {
                        if let Ok(line) = serde_json::to_string(&r) {
                            println!("{line}");
                        }
                    }
                    Ok(_) => {}
                    Err((pfx, VfsError::Fenced)) => {
                        had_error = true;
                        error!(
                            prefix = %pfx,
                            "SPLIT-BRAIN FENCED (412 Precondition Failed): another host advanced this prefix's LTX txid; halting replication for this prefix. \
                             If no other host writes to it, that was a late upload of this one from before its last start, for example because the database \
                             file has been replaced since. Then start it again: the backup becomes this file as it is now"
                        );
                        if single_explicit_mode {
                            single_fenced = true;
                        }
                    }
                    // With `--once`, this is the only thing it says.
                    Err((pfx, e)) if once => {
                        had_error = true;
                        error!(prefix = %pfx, error = %e, "WAL replication pass failed");
                    }
                    Err((pfx, e)) => {
                        had_error = true;
                        let why = e.to_string();
                        if why.contains(HAD_NO_TURN) {
                            // The last pass is next, and all of them have their turn there.
                        } else if !Refusals::is_one(&why) {
                            warn!(prefix = %pfx, error = %e, "WAL replication pass failed; will retry");
                        } else if refusals.lock().unwrap_or_else(|e| e.into_inner()).is_due(&pfx, &why, Instant::now()) {
                            error!(prefix = %pfx, error = %e, "WAL replication pass failed; will retry");
                        }
                    }
                }
            }
            if !had_error {
                *all_uploaded.lock().unwrap_or_else(|e| e.into_inner()) = Some(began);
            }
            let snap = guard.snapshot();
            if single_fenced
                || (explicit_count > 0
                    && snap.active_databases > 0
                    && snap.fenced_prefixes.len() >= snap.active_databases)
            {
                return Err(VfsError::Fenced);
            }
            Ok(!had_error)
        }
    };

    // By itself, because we only hear of the signal after the upload that is under way, and that one may hang.
    tokio::spawn({
        let (all_uploaded, mut stop) = (Arc::clone(&all_uploaded), stop.clone());
        async move {
            stopped(&mut stop).await;
            // Later than the first upload in `uploads_until`, or it would also come if all is well.
            tokio::time::sleep(Duration::from_secs(7)).await;
            let last = all_uploaded.lock().unwrap_or_else(|e| e.into_inner()).map(|at| at.elapsed().as_secs());
            if last.is_none_or(|ago| ago > 2) {
                let last = last.map_or("not everything has been uploaded even once".into(), |ago| format!("the last time that everything was uploaded was {ago} s ago"));
                error!("asked to end 7 s ago, and {last}. What is missing in the bucket is only on this disk. Whoever kills this process now loses it if the disk goes, too");
            }
        }
    });

    // Initial pass before spawning child app (or exit immediately in --once mode).
    if once {
        let pass = run_pool_pass.clone();
        let all_ok = tokio::task::spawn_blocking(move || {
            let all_ok = pass(single_explicit_mode, None);
            litebucket_vfs::wait_for_comparisons(Duration::from_secs(5));
            all_ok
        })
        .await??;
        // Each of those was named on stderr.
        let snap = pool.lock().unwrap_or_else(|e| e.into_inner()).snapshot();
        // Only a line: on a new server, `replicate --once && ./app` finds neither the file nor a backup, and the app has to start.
        given.say(snap.active_databases, true);
        let left_out = snap.databases_left_out;
        return Ok(if all_ok && left_out == 0 { 0 } else { 1 });
    }
    {
        let pass = run_pool_pass.clone();
        if let Err(VfsError::Fenced) = tokio::task::spawn_blocking(move || pass(false, None)).await? {
            return Ok(1);
        }
    }

    // If the port is taken, this program ends, and an app that runs already would go on without a backup.
    let port = match metrics_addr {
        Some(addr) => Some(take_port(&addr).await?),
        None => None,
    };
    // After a stop, no app begins any more. The rest is as always: what is missing goes up, and then it ends.
    let is_too_late = stop.borrow().is_some() && (exec_cmd.is_some() || !trailing_cmd.is_empty());
    if is_too_late {
        info!("asked to end before the app was started, so it isn't started any more");
    }
    // Only now: whatever has put itself in the background during the first upload isn't the app's, and goes on running at a stop.
    let others = our_children();
    let mut child = if is_too_late { None } else { spawn_replicate_child(exec_cmd.as_deref(), trailing_cmd)? };
    let group = child.as_ref().and_then(Child::id);
    if let Some(pid) = group {
        let _ = app.set((pid, others.clone()));
    }
    let draining_flag = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let metrics_task = if let Some(port) = port {
        let listener = open_port(port, child.as_mut()).await?;
        let pool_m = Arc::clone(&status);
        let draining_m = Arc::clone(&draining_flag);
        let bound = listener.local_addr()?;
        info!(metrics_addr = %bound, "litebucket replicate serving /metrics, /healthz, /ready");
        let answer = move |axum::extract::Path(path): axum::extract::Path<String>| {
            let is_draining = draining_m.load(std::sync::atomic::Ordering::Acquire);
            let status = pool_m.lock().unwrap_or_else(|e| e.into_inner()).clone();
            let answer = status.answer(&format!("/{path}"), max_lag_secs, is_draining);
            let (code, kind, body) = answer.unwrap_or((404, "text/plain; charset=utf-8", String::new()));
            let code = axum::http::StatusCode::from_u16(code).unwrap_or(axum::http::StatusCode::INTERNAL_SERVER_ERROR);
            std::future::ready((code, [(axum::http::header::CONTENT_TYPE, kind)], body))
        };
        let router = axum::Router::new().route("/{path}", axum::routing::get(answer));
        Some(tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        }))
    } else {
        None
    };

    let mut ticker = tokio::time::interval(Duration::from_millis(interval_ms.max(10)));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    let with_backup = || pool.lock().unwrap_or_else(|e| e.into_inner()).snapshot().active_databases;
    let exit_code: u8 = loop {
        tokio::select! {
            // After a slow upload, the next one is due as well. The stop comes first.
            biased;
            (signal, asked) = stopped(&mut stop) => {
                draining_flag.store(true, std::sync::atomic::Ordering::Release);
                info!("litebucket replicate received termination signal; stopping child & running final WAL drain");
                let code = if let Some(ref mut c) = child {
                    uploads_until(end_all_of_it(c, group, &others, signal, Duration::from_secs(25)), &run_pool_pass, &pass_ms, asked).await;
                    c.try_wait().ok().flatten().map(exit_status_to_code).unwrap_or(0)
                } else {
                    0
                };
                for attempt in 0..3 {
                    let final_pass = run_pool_pass.clone();
                    match tokio::task::spawn_blocking(move || final_pass(false, None)).await {
                        Ok(Ok(true)) => {
                            if given.missing(with_backup()).is_empty() {
                                info!("final WAL drain to S3/R2 completed cleanly");
                            }
                            break;
                        }
                        Ok(Ok(false)) if attempt < 2 => {
                            tokio::time::sleep(Duration::from_millis(250 * (attempt + 1))).await;
                        }
                        Ok(Ok(false)) => error!("final WAL drain had transient errors after retries"),
                        Ok(Err(e)) => {
                            error!(error = %e, "final WAL drain error");
                            break;
                        }
                        Err(e) => {
                            error!(error = %e, "final WAL drain task panicked");
                            break;
                        }
                    }
                }
                break code;
            }
            status_res = async {
                if let Some(ref mut c) = child {
                    c.wait().await
                } else {
                    std::future::pending().await
                }
            } => {
                let code = status_res.map(exit_status_to_code).unwrap_or(1);
                draining_flag.store(true, std::sync::atomic::Ordering::Release);
                info!(exit_code = code, "supervised process exited; running final WAL drain");
                if let Some(ref mut c) = child {
                    // No stop has come yet, or that would have been its turn.
                    uploads_until(end_all_of_it(c, group, &others, libc::SIGTERM, Duration::from_secs(25)), &run_pool_pass, &pass_ms, Instant::now()).await;
                }
                for attempt in 0..3 {
                    let final_pass = run_pool_pass.clone();
                    match tokio::task::spawn_blocking(move || final_pass(false, None)).await {
                        Ok(Ok(true)) => break,
                        Ok(Ok(false)) if attempt < 2 => {
                            tokio::time::sleep(Duration::from_millis(250 * (attempt + 1))).await;
                        }
                        Ok(Ok(false)) => error!("final WAL drain had transient errors after retries"),
                        Ok(Err(e)) => {
                            error!(error = %e, "final WAL drain error");
                            break;
                        }
                        Err(e) => {
                            error!(error = %e, "final WAL drain task panicked");
                            break;
                        }
                    }
                }
                break code;
            }
            _ = ticker.tick() => {
                let pass = run_pool_pass.clone();
                match tokio::task::spawn_blocking(move || pass(false, None)).await? {
                    Ok(_) => given.look(with_backup()),
                    Err(VfsError::Fenced) => {
                        error!("SPLIT-BRAIN FENCED (412 Precondition Failed); terminating supervised process");
                        if let Some(ref mut c) = child {
                            terminate_pgroup_gracefully(c, Duration::from_secs(10)).await;
                        }
                        break 1;
                    }
                    Err(e) => {
                        warn!(error = %e, "WAL replication pass error");
                    }
                }
            }
        }
    };
    if let Some(task) = metrics_task {
        task.abort();
    }
    drop(_volume_locks);
    // Its database may only come with the app, or was still being fetched.
    Ok(if is_too_late || was_given_up { exit_code } else { given.at_the_end(with_backup(), exit_code) })
}

/// Whoever gives a folder thinks that everything in it is backed up. But that only means `production.sqlite3` and the tenants, and beside `--db` it means
/// nothing at all. `counts`: whether it means something. The line for stderr, with what has to stand there so that all of it is backed up, and nothing
/// that is backed up now gets another place.
fn what_a_folder_leaves_out(
    folder: &Path, counts: bool, dbs: &[ReplicateDbTarget], tenants: Option<(&Path, &str)>, has_a_lock: bool, place_for: impl Fn(&str) -> String, where_to: &str,
) -> Option<String> {
    let whole = |path: &Path| std::path::absolute(path).unwrap_or_else(|_| path.into()).display().to_string();
    let others = litebucket_vfs::other_databases_in(folder, &dbs.iter().map(|db| db.path.clone()).collect::<Vec<_>>());
    let its_tenants = folder.join("tenants");
    let are_given = tenants.is_some_and(|(dir, _)| litebucket_vfs::real_path(dir) == litebucket_vfs::real_path(&its_tenants));
    let left_out = if are_given { 0 } else { litebucket_vfs::wal_replicator::discover_tenant_dbs(&its_tenants).len() };
    let why = if counts { "a folder only means production.sqlite3 and the tenants in it".into() } else {
        format!("beside --db or --tenants-dir, the folder {} has no effect", litebucket_vfs::in_quotes(&whole(folder)))
    };
    if others.is_empty() && left_out == 0 {
        return (!counts).then_some(why);
    }
    let mut names: Vec<_> = others.iter().map(|path| litebucket_vfs::in_quotes(&whole(path))).collect();
    if left_out > 0 {
        names.push(format!("{left_out} database(s) in {}", litebucket_vfs::in_quotes(&whole(&its_tenants))));
    }

    // We look for `production.sqlite3` by ourselves. Given with `--db`, it would be missed.
    let mut all: Vec<_> = dbs.iter().filter(|db| !counts || db.path.exists()).map(|db| (whole(&db.path), db.prefix.clone())).collect();
    for path in &others {
        let stem = path.file_stem().unwrap_or_default().to_string_lossy().to_ascii_lowercase();
        let place = place_for(&stem.replace(|c: char| !c.is_ascii_alphanumeric() && c != '_' && c != '-', "-"));
        let is_free = |place: &String| all.iter().all(|(_, taken)| taken != place);
        let place = std::iter::once(place.clone()).chain((2..).map(|n| format!("{place}-{n}"))).find(is_free)?;
        all.push((whole(path), place));
    }
    let line = format!("NO BACKUP of {}: {why}", names.join(", "));
    if all.iter().any(|(path, _)| path.contains('=')) {
        return Some(line); // `--db` can't take that path
    }
    let (dir, root) = tenants.map_or_else(|| (whole(&its_tenants), place_for("tenants")), |(dir, root)| (whole(dir), root.into()));
    let mut flags: Vec<_> = all.iter().map(|(path, place)| ("--db", format!("{path}={place}"))).collect();
    flags.extend([("--tenants-dir", dir), ("--prefix-root", root)]);
    if !has_a_lock {
        flags.push(("--lock-file", whole(&folder.join("litebucket.lock"))));
    }
    let flags = flags.iter().map(|(flag, value)| format!("{flag} {}", litebucket_vfs::in_quotes(value))).collect::<Vec<_>>().join(" ");
    Some(format!("{line}. To back up all of it, write this {where_to}, and leave the rest as it is: {flags}"))
}

async fn cmd_import_litestream(
    args: &[String],
) -> Result<u8, Box<dyn std::error::Error + Send + Sync>> {
    if args.iter().any(|a| a == "-h" || a == "--help") {
        eprintln!(
            "usage: litebucket import-litestream --from <dir|s3://prefix> --to <prefix> [--txid <N>] [--force] [--tenant-key-id <slug>]"
        );
        return Ok(0);
    }
    let from = flag_val(args, "--from")
        .ok_or("import-litestream requires --from <local-dir|s3://prefix>")?;
    let to = match flag_val(args, "--to") {
        Some(to) => to,
        None => default_prefix(args)?,
    };
    let target_txid = flag_val(args, "--txid").and_then(|s| s.trim().parse::<u64>().ok());
    let force = args.iter().any(|a| a == "--force");
    let s3_cfg = S3Config::from_env()?;
    let eff_key = resolve_encryption_key(args)?;

    let report = tokio::task::spawn_blocking(move || -> Result<serde_json::Value, String> {
        let store: Arc<dyn litebucket_cas::BlockingObjectStore> =
            Arc::new(BlockingS3Client::new(s3_cfg).map_err(|e| e.to_string())?);
        let rep = if let Some(s3_pfx) = from.strip_prefix("s3://") {
            import_litestream_s3_with_store(
                Arc::clone(&store),
                s3_pfx,
                store,
                &to,
                target_txid,
                force,
                eff_key,
            )
            .map_err(|e| e.to_string())?
        } else {
            let p = PathBuf::from(&from);
            if p.is_dir() {
                import_litestream_dir_with_store(&p, store, &to, target_txid, force, eff_key)
                    .map_err(|e| e.to_string())?
            } else {
                import_litestream_s3_with_store(
                    Arc::clone(&store),
                    &from,
                    store,
                    &to,
                    target_txid,
                    force,
                    eff_key,
                )
                .map_err(|e| e.to_string())?
            }
        };
        serde_json::to_value(rep).map_err(|e| e.to_string())
    })
    .await??;

    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(0)
}

/// Delete the database at `--prefix` and its branches below that name (snapshots, LTX history, manifest, lease). Requires `--yes`.
/// Close the database in every process first: an app that still has it open can write all of
/// the old rows into the bucket again, without a message. Old versions that the bucket keeps, and copies, stay.
async fn cmd_shred(args: &[String]) -> Result<u8, Box<dyn std::error::Error + Send + Sync>> {
    let has = |flag: &str| args.iter().any(|a| a == flag);
    if !has("--yes") {
        return Err("refusing to shred without --yes (usage: litebucket shred [<app.sqlite3> --branch <name> | --prefix <p>] --yes)".into());
    }
    if let Some(db_path) = extract_local_db_path(args, &["--db", "--branch"]) {
        let branch = flag_val(args, "--branch")
            .ok_or("usage: litebucket shred <app.sqlite3> --branch <name> --yes")?;
        let repo = LocalBranchRepo::open(&db_path)?;
        repo.shred_branch(&branch)?;
        println!(
            "{}",
            serde_json::to_string_pretty(&serde_json::json!({
                "mode": "local",
                "shredded_branch": branch,
                "ok": true,
            }))?
        );
        return Ok(0);
    }
    let s3_cfg = S3Config::from_env()?;
    let prefix = flag_val(args, "--prefix")
        .ok_or("explicit --prefix <p> is required for `litebucket shred`")?;
    let shred = if has("--with-databases-below") { shred_prefix_with_databases_below } else { shred_prefix_with_store };
    let report = tokio::task::spawn_blocking(move || -> Result<_, String> {
        let store: Arc<dyn litebucket_cas::BlockingObjectStore> =
            Arc::new(BlockingS3Client::new(s3_cfg).map_err(|e| e.to_string())?);
        shred(store, &prefix).map_err(|e| match e {
            VfsError::DatabasesBelow { .. } => {
                let prefix = litebucket_vfs::in_quotes(&prefix);
                format!("{e}. To delete them as well: litebucket shred --prefix {prefix} --yes --with-databases-below")
            }
            e => e.to_string(),
        })
    })
    .await??;
    println!("{}", serde_json::to_string_pretty(&report)?);
    if report.remaining_objects > 0 {
        return Err("NOT fully deleted: something is still writing there. Stop it and run shred again until it reports success".into());
    }
    Ok(0)
}

/// Standalone Prometheus `/metrics` & `/healthz` HTTP sidecar exporting bucket-level LiteBucket health.
async fn cmd_serve_metrics(args: &[String]) -> Result<u8, Box<dyn std::error::Error + Send + Sync>> {
    use axum::{Router, http::HeaderMap, routing::get};

    const METRICS_CACHE_TTL: Duration = Duration::from_secs(10);

    let s3_cfg = S3Config::from_env()?;
    let client: Arc<dyn litebucket_cas::BlockingObjectStore> =
        Arc::new(tokio::task::spawn_blocking(move || BlockingS3Client::new(s3_cfg)).await??);
    let prefix = Arc::new(prefix_for_an_app(args));
    let listen = flag_val(args, "--listen").unwrap_or_else(|| "127.0.0.1:9090".into());
    let expected_token: Arc<Option<String>> = Arc::new(env_non_empty("LITEBUCKET_METRICS_TOKEN"));
    let cache: Arc<tokio::sync::Mutex<Option<(Instant, String)>>> =
        Arc::new(tokio::sync::Mutex::new(None));

    let app = Router::new()
        .route("/healthz", get(|| async { "ok\n" }))
        .route(
            "/metrics",
            get({
                let client = Arc::clone(&client);
                let prefix = Arc::clone(&prefix);
                let expected_token = Arc::clone(&expected_token);
                let cache = Arc::clone(&cache);
                move |headers: HeaderMap| {
                    let client = Arc::clone(&client);
                    let prefix = Arc::clone(&prefix);
                    let expected_token = Arc::clone(&expected_token);
                    let cache = Arc::clone(&cache);
                    async move {
                        if let Some(ref tok) = *expected_token {
                            let authorized = headers
                                .get(axum::http::header::AUTHORIZATION)
                                .and_then(|v| v.to_str().ok())
                                .and_then(|s| s.strip_prefix("Bearer "))
                                .map(|supplied| ct_eq(supplied.trim().as_bytes(), tok.as_bytes()))
                                .unwrap_or(false);
                            if !authorized {
                                return (
                                    axum::http::StatusCode::UNAUTHORIZED,
                                    "unauthorized\n".to_string(),
                                );
                            }
                        }

                        // Serve cached scrape if within TTL to prevent S3-amplification DoS!
                        {
                            let g = cache.lock().await;
                            if let Some((ts, ref body)) = *g
                                && ts.elapsed() < METRICS_CACHE_TTL
                            {
                                return (axum::http::StatusCode::OK, body.clone());
                            }
                        }

                        let res = tokio::task::spawn_blocking(move || -> Result<String, String> {
                            let r = inspect_prefix_with_store(client, &prefix)
                                .map_err(|e| e.to_string())?;
                            let p = prefix
                                .replace('\\', "\\\\")
                                .replace('"', "\\\"")
                                .replace('\n', "\\n")
                                .replace('\r', "");
                            Ok(format!(
                                "# TYPE litebucket_bucket_head_txid gauge\n\
                                 litebucket_bucket_head_txid{{prefix=\"{p}\"}} {}\n\
                                 # TYPE litebucket_bucket_snapshot_txid gauge\n\
                                 litebucket_bucket_snapshot_txid{{prefix=\"{p}\"}} {}\n\
                                 # TYPE litebucket_bucket_logical_bytes gauge\n\
                                 litebucket_bucket_logical_bytes{{prefix=\"{p}\"}} {}\n\
                                 # TYPE litebucket_bucket_chunk_count gauge\n\
                                 litebucket_bucket_chunk_count{{prefix=\"{p}\"}} {}\n\
                                 # TYPE litebucket_bucket_uncompacted_ltx gauge\n\
                                 litebucket_bucket_uncompacted_ltx{{prefix=\"{p}\"}} {}\n\
                                 # TYPE litebucket_bucket_s3_objects gauge\n\
                                 litebucket_bucket_s3_objects{{prefix=\"{p}\"}} {}\n\
                                 # TYPE litebucket_bucket_s3_bytes gauge\n\
                                 litebucket_bucket_s3_bytes{{prefix=\"{p}\"}} {}\n\
                                 # TYPE litebucket_bucket_lease_active gauge\n\
                                 litebucket_bucket_lease_active{{prefix=\"{p}\"}} {}\n",
                                r.head_txid,
                                r.snapshot_txid,
                                r.logical_bytes,
                                r.chunk_count,
                                r.uncompacted_ltx_count,
                                r.total_s3_objects,
                                r.total_s3_bytes,
                                u8::from(r.active_lease_owner.is_some()),
                            ))
                        })
                        .await;
                        match res {
                            Ok(Ok(body)) => {
                                *cache.lock().await = Some((Instant::now(), body.clone()));
                                (axum::http::StatusCode::OK, body)
                            }
                            Ok(Err(e)) => {
                                tracing::warn!(error = %e, "litebucket metrics scrape failed");
                                (
                                    axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                                    "metrics scrape failed\n".to_string(),
                                )
                            }
                            Err(e) => {
                                tracing::warn!(error = %e, "litebucket metrics task join failed");
                                (
                                    axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                                    "metrics scrape failed\n".to_string(),
                                )
                            }
                        }
                    }
                }
            }),
        );

    let listener = tokio::net::TcpListener::bind(&listen).await?;
    info!(%listen, prefix = %prefix, "litebucket Prometheus metrics exporter listening");
    axum::serve(listener, app).await?;
    Ok(0)
}

fn find_replicate_positional_dir(flag_args: &[String]) -> Option<PathBuf> {
    const VALUE_FLAGS: &[&str] = &[
        "--db",
        "--prefix",
        "--tenants-dir",
        "--prefix-root",
        "--tenant-key-id",
        "--lock-file",
        "--interval-ms",
        "--checkpoint-pages",
        "--compact-every",
        "--retain",
        "--retain-hours",
        "--exec",
        "--metrics-addr",
        "--max-lag-secs",
        "--state-dir",
    ];
    let mut i = 0;
    while i < flag_args.len() {
        let arg = flag_args[i].as_str();
        if VALUE_FLAGS.contains(&arg) {
            i += 2;
            continue;
        }
        if arg.starts_with('-') {
            i += 1;
            continue;
        }
        return Some(PathBuf::from(arg));
    }
    None
}

/// Dedicated off-box compactor & PITR retention enforcer (ideal for multi-GB DBs so web pods
/// never spend CPU compacting chunks).
async fn cmd_watch_compact(args: &[String]) -> Result<u8, Box<dyn std::error::Error + Send + Sync>> {
    let s3_cfg = S3Config::from_env()?;
    let prefix = default_prefix(args)?;
    let interval_s: u64 = flag_val(args, "--interval-s")
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(300);
    let min_lag: usize = flag_val(args, "--min-lag")
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(32);
    let retain_txids: u64 = flag_val(args, "--retain")
        .or_else(|| env_non_empty("LITEBUCKET_RETAIN_TXIDS"))
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(32);
    let retain_hours: u64 = flag_val(args, "--retain-hours")
        .or_else(|| env_non_empty("LITEBUCKET_RETAIN_HOURS"))
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(168);
    let once = args.iter().any(|a| a == "--once");
    let eff_key = resolve_encryption_key(args)?;

    loop {
        let cfg = s3_cfg.clone();
        let p = prefix.clone();
        let key_c = eff_key.clone();
        let res = match tokio::task::spawn_blocking(move || -> Result<Option<serde_json::Value>, String> {
            let store: Arc<dyn litebucket_cas::BlockingObjectStore> =
                Arc::new(BlockingS3Client::new(cfg).map_err(|e| e.to_string())?);
            let info = inspect_prefix_with_store(Arc::clone(&store), &p)
                .map_err(|e| e.to_string())?;
            if info.uncompacted_ltx_count < min_lag && !once {
                return Ok(None);
            }
            let mut opts = S3VfsOptions::new(&p);
            opts.retain_txids = retain_txids;
            opts.retain_duration_secs = retain_hours.saturating_mul(3_600);
            opts.encryption_key = key_c;
            opts.create_bucket = false;
            let db = S3SqliteDb::open_with_store(store, opts).map_err(|e| e.to_string())?;
            let rep = db.compact_and_gc().map_err(|e| e.to_string())?;
            Ok(Some(serde_json::to_value(rep).unwrap()))
        })
        .await?
        {
            Ok(v) => v,
            Err(e) if once => return Err(e.into()),
            Err(e) => {
                warn!(prefix = %prefix, error = %e, "watch-compact tick failed; will retry");
                None
            }
        };

        if let Some(val) = res {
            println!("{}", serde_json::to_string(&val)?);
        }
        if once {
            return Ok(0);
        }
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_secs(interval_s)) => {}
            _ = wait_for_termination_signal() => return Ok(0),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn s(items: &[&str]) -> Vec<String> {
        items.iter().map(|v| (*v).to_string()).collect()
    }

    #[test]
    fn flag_val_supports_space_and_equals_forms() {
        let args = s(&["--prefix=prod/main", "--retain", "64", "--once"]);
        assert_eq!(flag_val(&args, "--prefix").as_deref(), Some("prod/main"));
        assert_eq!(flag_val(&args, "--retain").as_deref(), Some("64"));
        assert_eq!(flag_val(&args, "--missing"), None);
        let trailing = s(&["--prefix"]);
        assert_eq!(flag_val(&trailing, "--prefix"), None);
    }

    /// The app has to end, and one more pass to follow, before Docker loses patience. That counts from the signal, also if the app only hears of it
    /// later. Whoever is alive after 10 s has more time.
    #[tokio::test(flavor = "multi_thread")]
    async fn uploads_while_the_app_ends_never_make_the_stop_take_too_long() {
        // The signal came so many seconds ago, a pass takes, the app ends after: so many passes, and all is over within
        let cases = [(0, 1, 4, 0, 5), (0, 3, 6, 0, 7), (0, 2, 8, 1, 9), (4, 2, 4, 1, 5), (0, 3, 12, 1, 14)];
        let all = cases.map(|(ago, takes, ends_after, passes, at_most)| {
            tokio::spawn(async move {
                let (done, began) = (Arc::new(std::sync::atomic::AtomicU64::new(0)), Instant::now());
                let count = Arc::clone(&done);
                let pass = move |_: bool, _: Option<&MakesWay>| {
                    std::thread::sleep(Duration::from_secs(takes));
                    count.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    Ok(true)
                };
                let pass_ms = std::sync::atomic::AtomicU64::new(takes * 1_000);
                uploads_until(tokio::time::sleep(Duration::from_secs(ends_after)), &pass, &pass_ms, began - Duration::from_secs(ago)).await;
                let case = format!("{ago} s ago, {takes} s a pass, ends after {ends_after} s: {:?}", began.elapsed());
                assert_eq!(done.load(std::sync::atomic::Ordering::Relaxed), passes, "{case}");
                assert!(began.elapsed() < Duration::from_secs(at_most), "{case}");
            })
        });
        for case in all {
            case.await.unwrap();
        }
    }

    /// Whoever kills the app after 25 s has to do that also while an upload hangs. And once the app has ended, that one is asked to make way.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_upload_that_hangs_never_holds_up_the_end_of_the_app() {
        let (began, ended) = (Instant::now(), std::sync::OnceLock::new());
        let pass = |_: bool, makes_way: Option<&MakesWay>| {
            let waits_until = Instant::now() + Duration::from_secs(20);
            while !makes_way.unwrap().is_asked() && Instant::now() < waits_until {
                std::thread::sleep(Duration::from_millis(5));
            }
            Ok(false)
        };
        let app = async {
            tokio::time::sleep(Duration::from_secs(1)).await;
            let _ = ended.set(began.elapsed());
        };
        uploads_until(app, &pass, &Default::default(), began - Duration::from_secs(5)).await;
        assert!(*ended.get().unwrap() < Duration::from_secs(3) && began.elapsed() < Duration::from_secs(4), "{ended:?}, {:?}", began.elapsed());
    }

    #[tokio::test]
    async fn a_port_is_taken_before_the_app_starts_and_open_after_it() {
        let port = take_port("localhost:0").await.unwrap();
        let addr = port.local_addr().unwrap();
        assert!(tokio::net::TcpStream::connect(addr).await.is_err(), "nobody can connect yet");
        let late = take_port(&addr.to_string()).await.unwrap();
        let _open = open_port(port, None).await.unwrap();
        tokio::net::TcpStream::connect(addr).await.unwrap();
        let taken = std::io::ErrorKind::AddrInUse;
        assert_eq!(take_port(&addr.to_string()).await.unwrap_err().kind(), taken);

        // Two had taken it at the same time. The slower one's app doesn't go on without a backup.
        let mut app = spawn_replicate_child(Some("sleep 100"), &[]).unwrap().unwrap();
        assert_eq!(open_port(late, Some(&mut app)).await.unwrap_err().kind(), taken);
        assert!(app.try_wait().unwrap().is_some(), "its app has ended");
    }

    #[test]
    fn resolve_prefix_from_unifies_precedence_and_filters_empty_values() {
        let env = |pairs: &[(&str, &str)]| {
            let map: std::collections::HashMap<String, String> = pairs
                .iter()
                .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
                .collect();
            move |k: &str| map.get(k).cloned()
        };

        // --prefix wins over everything (both --prefix=val and --prefix val)
        assert_eq!(
            resolve_prefix_from(
                &s(&["--prefix=cli/pfx"]),
                env(&[
                    ("DATABASE_URL", "litebucket://url/pfx"),
                    ("LITEBUCKET_PREFIX", "lb/pfx"),
                    ("S3_PREFIX", "s3/pfx"),
                ])
            ),
            Ok("cli/pfx".into())
        );
        // DATABASE_URL=litebucket://... wins over LITEBUCKET_PREFIX / S3_PREFIX
        assert_eq!(
            resolve_prefix_from(
                &[],
                env(&[
                    ("DATABASE_URL", "litebucket://url/pfx?sync=batched"),
                    ("LITEBUCKET_PREFIX", "lb/pfx"),
                    ("S3_PREFIX", "s3/pfx"),
                ])
            ),
            Ok("url/pfx".into())
        );
        // Empty DATABASE_URL="" and LITEBUCKET_PREFIX="" fall through cleanly to S3_PREFIX
        assert_eq!(
            resolve_prefix_from(
                &[],
                env(&[
                    ("DATABASE_URL", ""),
                    ("LITEBUCKET_PREFIX", "   "),
                    ("S3_PREFIX", "s3/pfx"),
                ])
            ),
            Ok("s3/pfx".into())
        );
        // Default fallback when all unset/empty
        assert_eq!(
            resolve_prefix_from(&[], env(&[("DATABASE_URL", ""), ("S3_PREFIX", "")])),
            Ok("app/db".into())
        );
        // The default is only for whoever has named nothing at all.
        for (args, url) in [(&["--prefix", " "][..], ""), (&["--prefix="], ""), (&["--prefix"], ""), (&[], "litebucket://x//y"), (&[], "LITEBUCKET://")] {
            let named = env(&[("DATABASE_URL", url)]);
            assert!(resolve_prefix_from(&s(args), named).is_err(), "{args:?} {url}");
        }
        // An address for many databases names none. Alone it's an error, and with another name that one counts.
        let many = "litebucket://tenants/%{tenant}/main";
        assert!(resolve_prefix_from(&[], env(&[("DATABASE_URL", many)])).is_err());
        for variable in ["LITEBUCKET_PREFIX", "S3_PREFIX"] {
            assert_eq!(resolve_prefix_from(&[], env(&[("DATABASE_URL", many), (variable, "shop/main")])), Ok("shop/main".into()));
        }
        // `run` and `replicate` don't understand capital letters. If both names are the same, there is no doubt.
        let capitals = |name| resolve_prefix_from(&[], env(&[("DATABASE_URL", "LITEBUCKET://shop/main?sync=strict"), ("LITEBUCKET_PREFIX", name)]));
        assert!(capitals("").is_err() && capitals("other").is_err());
        assert_eq!(capitals("shop/main"), Ok("shop/main".into()));
        // Also not a name that comes later. But one on the command line always counts.
        let both = || env(&[("DATABASE_URL", "litebucket://x//y"), ("LITEBUCKET_PREFIX", "lb/pfx")]);
        assert!(resolve_prefix_from(&[], both()).is_err());
        assert_eq!(resolve_prefix_from(&s(&["--prefix", "cli/pfx"]), both()), Ok("cli/pfx".into()));
        assert_eq!(resolve_prefix_from(&s(&["--prefix", ""]), env(&[("S3_PREFIX", "s3/pfx")])), Ok("s3/pfx".into()));
    }

    #[test]
    fn find_replicate_positional_dir_handles_flags_before_dir() {
        assert_eq!(
            find_replicate_positional_dir(&s(&["/rails/storage"])),
            Some(PathBuf::from("/rails/storage"))
        );
        assert_eq!(
            find_replicate_positional_dir(&s(&["--once", "/rails/storage"])),
            Some(PathBuf::from("/rails/storage"))
        );
        assert_eq!(
            find_replicate_positional_dir(&s(&[
                "--interval-ms",
                "500",
                "--force-overwrite",
                "/data"
            ])),
            Some(PathBuf::from("/data"))
        );
        assert_eq!(
            find_replicate_positional_dir(&s(&["--interval-ms=500", "/data"])),
            Some(PathBuf::from("/data"))
        );
        assert_eq!(
            find_replicate_positional_dir(&s(&[
                "--passive",
                "--state-dir",
                "/rails/storage/.litebucket-shadow",
                "/rails/storage"
            ])),
            Some(PathBuf::from("/rails/storage"))
        );
        assert_eq!(
            find_replicate_positional_dir(&s(&["--db", "/data/app.sqlite3", "--once"])),
            None
        );
    }

    #[test]
    fn forward_loop_tokens_differ_by_secret() {
        let t1 = forward_loop_token("super-secret");
        let t2 = forward_loop_token("super-secret");
        let t3 = forward_loop_token("other-secret");
        assert_eq!(t1.len(), 32);
        assert!(ct_eq(t1.as_bytes(), t2.as_bytes()));
        assert!(!ct_eq(t1.as_bytes(), t3.as_bytes()));
        assert!(!ct_eq(t1.as_bytes(), b"1"));
    }

    #[test]
    fn parse_push_args_supports_quick_check_and_force_flags() {
        let s = |xs: &[&str]| xs.iter().map(|v| v.to_string()).collect::<Vec<_>>();
        let (p, force, quick) =
            parse_push_args(&s(&["--prefix", "archie/statev2", "--quick-check", "--force", "/tmp/a.db"]))
                .unwrap();
        assert_eq!(p, PathBuf::from("/tmp/a.db"));
        assert!(force);
        assert!(quick);

        let (p2, force2, quick2) =
            parse_push_args(&s(&["--prefix=prod/main", "--from=/tmp/b.db"])).unwrap();
        assert_eq!(p2, PathBuf::from("/tmp/b.db"));
        assert!(!force2);
        assert!(!quick2);

        assert!(parse_push_args(&s(&["--quick-check", "--force"])).is_err());
    }
}
