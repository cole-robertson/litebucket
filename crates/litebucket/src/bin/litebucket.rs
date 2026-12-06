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
//! web requests: your app binds directly to `$PORT` after this supervisor acquires the R2/S3
//! fenced lease, restores/prepares storage, and runs migrations.

use std::path::PathBuf;
use std::process::{ExitCode, Stdio};
use std::time::{Duration, Instant};

use litebucket_cas::{BlockingS3Client, FencedLease, LeaseSnapshot, LeaseState, S3Client, S3Config, S3Error};
use litebucket_handoff::litestream::{LitestreamDbSpec, LitestreamPaths, terminate_gracefully};
use litebucket_vfs::{
    EncryptionKey, S3SqliteDb, S3VfsOptions, SyncMode, VfsError, WalReplicator,
    WalReplicatorConfig, clone_sqlite_prefix, inspect_prefix_with_store, list_ltx_history,
    parse_pitr_timestamp, poll_cdc_events_with_store, pull_sqlite_file,
    pull_sqlite_file_with_store_opts, push_sqlite_file, read_redact_sql, rekey_prefix_with_store,
    resolve_txid_at_timestamp, restore_in_place_with_store, sanitize_tenant_id,
    shred_prefix_with_store,
};
use std::sync::Arc;
use tokio::process::{Child, Command};
use tracing::{error, info, warn};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Engine {
    Litestream,
    Vfs,
}

fn print_usage() {
    eprintln!(
        r#"litebucket — Zero-Proxy SQLite Launcher & Ops CLI for Ephemeral Clouds

USAGE:
  litebucket run     [--engine litestream|vfs] [--no-lease] -- <app_cmd...>
  litebucket init    [--write]
  litebucket doctor
  litebucket bench   [--prefix <prefix>]
  litebucket verify  [--prefix <prefix>]
  litebucket compact [--prefix <prefix>] [--retain <txids>] [--retain-hours <H>]
  litebucket history [--prefix <prefix>] [--limit <N>]
  litebucket pitr    (--txid <N> | --at <ISO8601|-5m>) [--prefix <prefix>] [--sql "<query>"]
  litebucket restore (--txid <N> | --at <ISO8601|-5m>) [--prefix <prefix>]
  litebucket clone   --from <src_prefix> --to <dst_prefix> [--txid <N> | --at <ts>] [--redact <file.sql>] [--force]
  litebucket tail    [--prefix <prefix>] [--since-txid <N>] [--poll-ms <ms>] [--once] [--webhook <url>]
  litebucket forward --listen <addr> --upstream <local_url> [--prefix <prefix>] [--advertise <peer_url>]
  litebucket push          [--prefix <prefix>] [--force] <local.sqlite3>
  litebucket pull          [--prefix <prefix>] [--txid <N> | --at <ISO8601|-5m>] -o <out.sqlite3>
  litebucket inspect       [--prefix <prefix>]
  litebucket rekey         [--prefix <prefix>]  (rotates LITEBUCKET_PREVIOUS_ENCRYPTION_KEY -> LITEBUCKET_ENCRYPTION_KEY)
  litebucket sql           [--prefix <prefix>] [--txid <N> | --at <ts>] [--rw] "<SQL>"
  litebucket sync-local    [--prefix <prefix>] -o <replica.sqlite3> [--interval-ms <ms>] [--once]
  litebucket replicate     (--db <local.sqlite3> [--prefix <p>] | --tenants-dir <dir> [--prefix-root tenants] [--per-tenant-key]) [--interval-ms 100] [--compact-every 64] [--retain 32] [--retain-hours <H>] [--checkpoint-pages 1000] [--once] [--exec "<cmd>" | -- <cmd...>]
  litebucket shred         --prefix <prefix> --yes  (permanently deletes all objects for GDPR / tenant offboarding)
  litebucket serve-metrics --listen <addr> [--prefix <prefix>]
  litebucket watch-compact [--prefix <prefix>] [--interval-s <sec>] [--min-lag <N>] [--retain <N>] [--retain-hours <H>] [--once]

ENVIRONMENT:
  S3_ENDPOINT, S3_BUCKET, S3_REGION, S3_ACCESS_KEY_ID, S3_SECRET_ACCESS_KEY (or AWS_*)
  S3_PREFIX / LITEBUCKET_PREFIX         Database prefix (default: "app/db")
  LITEBUCKET_ENCRYPTION_KEY             Optional 32-byte AES-256-GCM key (64-char hex, base64, or pass:<secret>)
  LITEBUCKET_RETAIN_HOURS               Time-based PITR retention window in hours (e.g. 168 = 7 days)
  LITEBUCKET_ADVERTISE_ADDR             Private LAN URL for multi-replica automatic write forwarding
  LEASE_KEY                            R2/S3 fenced lease object key (default: "app/lease.json")
  LEASE_TTL_MS                         Lease TTL in milliseconds (default: 2500)
  DB_PATH / DB_PATHS                   Local SQLite path(s) for engine=litestream
  MIGRATE_CMD                          Optional shell command run once after acquiring lease
  WORKER_CMD                           Optional background worker command supervised under lease
  LITESTREAM_BIN                       Path to litestream binary (engine=litestream)
  S3LTX_SYNC_MODE                      "batched" (sub-ms local commits) or "strict" (RPO=0 per commit)
  S3LTX_FLUSH_INTERVAL_MS              Background flush interval in batched mode (default: 100)
  S3LTX_DISK_CACHE_MB                  L2 ephemeral-SSD cache size in MB (default: 128 in vfs engine)
  S3LTX_COMPACT_EVERY                  Auto-compact every N S3 txids (default: 64 in vfs engine)
  S3LTX_RETAIN_TXIDS                   PITR retention window during GC (default: 32)
"#
    );
}

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info".into()),
        )
        .init();

    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.is_empty() || matches!(args[0].as_str(), "-h" | "--help" | "help") {
        print_usage();
        return ExitCode::SUCCESS;
    }

    let res = match args[0].as_str() {
        "run" => cmd_run(&args[1..]).await,
        "init" => cmd_init(&args[1..]),
        "doctor" => cmd_doctor().await,
        "bench" => cmd_bench(&args[1..]).await,
        "verify" => cmd_verify(&args[1..]).await,
        "compact" => cmd_compact(&args[1..]).await,
        "history" => cmd_history(&args[1..]).await,
        "pitr" => cmd_pitr(&args[1..]).await,
        "restore" => cmd_restore(&args[1..]).await,
        "clone" => cmd_clone(&args[1..]).await,
        "tail" => cmd_tail(&args[1..]).await,
        "forward" => cmd_forward(&args[1..]).await,
        "push" => cmd_push(&args[1..]).await,
        "pull" => cmd_pull(&args[1..]).await,
        "inspect" => cmd_inspect(&args[1..]).await,
        "rekey" => cmd_rekey(&args[1..]).await,
        "sql" => cmd_sql(&args[1..]).await,
        "sync-local" => cmd_sync_local(&args[1..]).await,
        "replicate" => cmd_replicate(&args[1..]).await,
        "shred" => cmd_shred(&args[1..]).await,
        "serve-metrics" => cmd_serve_metrics(&args[1..]).await,
        "watch-compact" => cmd_watch_compact(&args[1..]).await,
        other => {
            eprintln!("unknown subcommand: {other}");
            print_usage();
            Ok(2)
        }
    };

    match res {
        Ok(code) => ExitCode::from(code),
        Err(e) => {
            error!(error = %e, "litebucket failed");
            eprintln!("error: {e}");
            ExitCode::FAILURE
        }
    }
}

async fn cmd_doctor() -> Result<u8, Box<dyn std::error::Error + Send + Sync>> {
    let cfg = S3Config::from_env()?;
    let client = S3Client::new(cfg)?;
    let report = client.doctor_check().await;
    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(if report.ok { 0 } else { 1 })
}

fn cmd_init(args: &[String]) -> Result<u8, Box<dyn std::error::Error + Send + Sync>> {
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
    let env_template = r#"# Ephemeral SQLite R2/S3 Configuration
S3_ENDPOINT=https://<ACCOUNT_ID>.r2.cloudflarestorage.com
S3_BUCKET=my-app-sqlite
S3_REGION=auto
S3_ACCESS_KEY_ID=<R2_ACCESS_KEY_ID>
S3_SECRET_ACCESS_KEY=<R2_SECRET_ACCESS_KEY>
S3_PREFIX=prod/main
LITEBUCKET_ENGINE=vfs
S3LTX_SYNC_MODE=batched
S3LTX_FLUSH_INTERVAL_MS=100
S3LTX_DISK_CACHE_MB=128
S3LTX_COMPACT_EVERY=64
S3LTX_RETAIN_TXIDS=32
"#;

    let next_steps: Vec<&str> = match stack {
        "rails" => vec![
            "Option A (Zero Rails code changes, multi-DB Litestream): copy litebucket + litestream in Dockerfile and set ENTRYPOINT [\"/usr/local/bin/litebucket\", \"run\", \"--engine\", \"litestream\", \"--\", \"/rails/bin/docker-entrypoint\"].",
            "Option B (Zero Litestream, zero local .sqlite3 files): add `gem \"litebucket\"` (or keep config/initializers/litebucket.rb) and point production database in config/database.yml to `file:myapp/primary?vfs=litebucket&sync=batched`.",
            "In Kamal config/deploy.yml: remove `volumes:` and add S3_* env vars + secrets.",
            "Run `litebucket doctor` to verify R2 CAS + Range support.",
        ],
        "laravel-rust" => vec![
            "Add `laravel-rust-litebucket` to Cargo.toml.",
            "Add `.with_providers(|p| p.add(laravel_rust_litebucket::LiteBucketServiceProvider))` to Application::configure().",
            "Set S3_* env vars + LITEBUCKET_ENGINE=vfs + MIGRATE_CMD=\"./app migrate --force\" (leave Laravel Cloud pre-deploy migrate hook empty).",
            "Start command: `litebucket run -- ./app serve` (zero HTTP proxy!).",
        ],
        _ => vec![
            "Wrap your start command with `litebucket run -- <your app>` (zero HTTP proxy!).",
            "For zero-disk VFS in Python/Ruby/PHP/Node/CLI, load `/usr/local/lib/liblitebucket.so` and open `file:prod/main?vfs=litebucket&sync=batched`.",
            "Run `litebucket doctor` to verify R2/S3 CAS + Range support.",
        ],
    };

    if write {
        let env_path = cwd.join(".env.ephemeral.example");
        if !env_path.exists() {
            std::fs::write(&env_path, env_template)?;
            written_files.push(".env.ephemeral.example".into());
        }
        if is_rails {
            let init_path = cwd.join("config/initializers/litebucket.rb");
            if !init_path.exists() {
                if let Some(p) = init_path.parent() {
                    std::fs::create_dir_all(p)?;
                }
                std::fs::write(
                    &init_path,
                    "# Auto-registers the s3ltx zero-disk SQLite VFS when LITEBUCKET_EXT_PATH is set.\nif ENV[\"LITEBUCKET_EXT_PATH\"].present?\n  boot = SQLite3::Database.new(\":memory:\")\n  boot.enable_load_extension(true)\n  boot.load_extension(ENV[\"LITEBUCKET_EXT_PATH\"])\n  boot.close\nend\n",
                )?;
                written_files.push("config/initializers/litebucket.rb".into());
            }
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
    args.windows(2)
        .find(|w| w[0] == name)
        .map(|w| w[1].clone())
}

async fn cmd_verify(args: &[String]) -> Result<u8, Box<dyn std::error::Error + Send + Sync>> {
    let s3_cfg = S3Config::from_env()?;
    let prefix = flag_val(args, "--prefix")
        .or_else(|| std::env::var("S3_PREFIX").ok())
        .unwrap_or_else(|| "app/db".into());

    let report = tokio::task::spawn_blocking(move || -> Result<serde_json::Value, String> {
        let db = S3SqliteDb::open(s3_cfg, S3VfsOptions::new(&prefix)).map_err(|e| e.to_string())?;
        let check: String = db
            .conn()
            .query_row("PRAGMA integrity_check;", [], |r| r.get(0))
            .map_err(|e| e.to_string())?;
        let max_txid = db.verify_ltx_chain().map_err(|e| e.to_string())?;
        Ok(serde_json::json!({
            "ok": check == "ok",
            "prefix": prefix,
            "integrity_check": check,
            "verified_ltx_max_txid": max_txid,
            "stats": db.stats(),
        }))
    })
    .await??;

    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(if report["ok"].as_bool().unwrap_or(false) { 0 } else { 1 })
}

async fn cmd_compact(args: &[String]) -> Result<u8, Box<dyn std::error::Error + Send + Sync>> {
    let s3_cfg = S3Config::from_env()?;
    let prefix = flag_val(args, "--prefix")
        .or_else(|| std::env::var("S3_PREFIX").ok())
        .unwrap_or_else(|| "app/db".into());
    let retain: u64 = flag_val(args, "--retain")
        .or_else(|| std::env::var("S3LTX_RETAIN_TXIDS").ok())
        .and_then(|s| s.parse().ok())
        .unwrap_or(32);

    let retain_hours: u64 = flag_val(args, "--retain-hours")
        .or_else(|| std::env::var("LITEBUCKET_RETAIN_HOURS").ok())
        .or_else(|| std::env::var("S3LTX_RETAIN_HOURS").ok())
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);

    let report = tokio::task::spawn_blocking(move || -> Result<serde_json::Value, String> {
        let mut opts = S3VfsOptions::new(&prefix);
        opts.retain_txids = retain;
        opts.retain_duration_secs = retain_hours.saturating_mul(3_600);
        opts.encryption_key = EncryptionKey::from_env()?;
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
        let now_ms = chrono::Utc::now().timestamp_millis();
        let target_ms = parse_pitr_timestamp(&at_spec, now_ms)?;
        let resolved = resolve_txid_at_timestamp(s3_cfg.clone(), prefix, target_ms)
            .map_err(|e| e.to_string())?
            .ok_or_else(|| {
                format!(
                    "no historical LTX frame found at or before '{at_spec}' (check `litebucket history --prefix {prefix}`)"
                )
            })?;
        return Ok(Some((resolved.txid, Some(resolved.timestamp_iso))));
    }
    Ok(None)
}

async fn cmd_history(args: &[String]) -> Result<u8, Box<dyn std::error::Error + Send + Sync>> {
    let s3_cfg = S3Config::from_env()?;
    let prefix = flag_val(args, "--prefix")
        .or_else(|| std::env::var("LITEBUCKET_PREFIX").ok())
        .or_else(|| std::env::var("S3_PREFIX").ok())
        .unwrap_or_else(|| "app/db".into());
    let limit = flag_val(args, "--limit").and_then(|s| s.parse::<usize>().ok());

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
    let prefix = flag_val(args, "--prefix")
        .or_else(|| std::env::var("LITEBUCKET_PREFIX").ok())
        .or_else(|| std::env::var("S3_PREFIX").ok())
        .unwrap_or_else(|| "app/db".into());
    let txid_flag = flag_val(args, "--txid");
    let at_flag = flag_val(args, "--at");
    if txid_flag.is_none() && at_flag.is_none() {
        return Err("missing --txid <N> or --at <ISO8601|-5m>".into());
    }
    let sql = flag_val(args, "--sql")
        .unwrap_or_else(|| "PRAGMA integrity_check;".into());

    let report = tokio::task::spawn_blocking(move || -> Result<serde_json::Value, String> {
        let (txid, resolved_ts) = resolve_cli_target_txid(&s3_cfg, &prefix, txid_flag, at_flag)?
            .ok_or_else(|| "missing --txid or --at".to_string())?;
        let mut opts = S3VfsOptions::new(&prefix);
        opts.pin_txid = Some(txid);
        opts.encryption_key = EncryptionKey::from_env()?;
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
    let s3_cfg = S3Config::from_env()?;
    let prefix = flag_val(args, "--prefix")
        .or_else(|| std::env::var("LITEBUCKET_PREFIX").ok())
        .or_else(|| std::env::var("S3_PREFIX").ok())
        .unwrap_or_else(|| "app/db".into());
    let txid_flag = flag_val(args, "--txid");
    let at_flag = flag_val(args, "--at");
    if txid_flag.is_none() && at_flag.is_none() {
        return Err("usage: litebucket restore --prefix <p> (--txid <N> | --at <ISO8601|-5m>)".into());
    }

    let report = tokio::task::spawn_blocking(move || -> Result<serde_json::Value, String> {
        let (txid, _) = resolve_cli_target_txid(&s3_cfg, &prefix, txid_flag, at_flag)?
            .ok_or_else(|| "missing --txid or --at".to_string())?;
        let client = Arc::new(BlockingS3Client::new(s3_cfg).map_err(|e| e.to_string())?);
        let key = EncryptionKey::from_env()?;
        let rep = restore_in_place_with_store(client, &prefix, txid, key)
            .map_err(|e| e.to_string())?;
        Ok(serde_json::to_value(rep).unwrap())
    })
    .await??;
    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(0)
}

async fn cmd_clone(args: &[String]) -> Result<u8, Box<dyn std::error::Error + Send + Sync>> {
    let s3_cfg = S3Config::from_env()?;
    let from_prefix = flag_val(args, "--from")
        .ok_or("usage: litebucket clone --from <src_prefix> --to <dst_prefix> [--txid N | --at ts] [--redact file.sql] [--force]")?;
    let to_prefix = flag_val(args, "--to")
        .ok_or("missing --to <dst_prefix>")?;
    let txid_flag = flag_val(args, "--txid");
    let at_flag = flag_val(args, "--at");
    let redact_path = flag_val(args, "--redact").map(PathBuf::from);
    let force = args.iter().any(|a| a == "--force");

    let report = tokio::task::spawn_blocking(move || -> Result<serde_json::Value, String> {
        let pin_txid = resolve_cli_target_txid(&s3_cfg, &from_prefix, txid_flag, at_flag)?
            .map(|(t, _)| t);
        let redact_sql = match redact_path {
            Some(ref p) => Some(read_redact_sql(p).map_err(|e| e.to_string())?),
            None => None,
        };
        let key = EncryptionKey::from_env()?;
        let rep = clone_sqlite_prefix(
            s3_cfg,
            &from_prefix,
            &to_prefix,
            pin_txid,
            redact_sql.as_deref(),
            force,
            key,
        )
        .map_err(|e| e.to_string())?;
        Ok(serde_json::to_value(rep).unwrap())
    })
    .await??;
    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(0)
}

async fn cmd_tail(args: &[String]) -> Result<u8, Box<dyn std::error::Error + Send + Sync>> {
    let s3_cfg = S3Config::from_env()?;
    let prefix = flag_val(args, "--prefix")
        .or_else(|| std::env::var("LITEBUCKET_PREFIX").ok())
        .or_else(|| std::env::var("S3_PREFIX").ok())
        .unwrap_or_else(|| "app/db".into());
    let mut cursor: u64 = flag_val(args, "--since-txid")
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let poll_ms: u64 = flag_val(args, "--poll-ms")
        .and_then(|s| s.parse().ok())
        .unwrap_or(500)
        .max(50);
    let once = args.iter().any(|a| a == "--once");
    let webhook = flag_val(args, "--webhook");
    let http = reqwest::Client::new();
    let store = Arc::new(BlockingS3Client::new(s3_cfg)?);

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
async fn cmd_forward(args: &[String]) -> Result<u8, Box<dyn std::error::Error + Send + Sync>> {
    use axum::body::Body;
    use axum::extract::State;
    use axum::http::{HeaderName, HeaderValue, Method, Request, Response, StatusCode};

    #[derive(Clone)]
    struct FwdState {
        s3: Arc<S3Client>,
        lock_key: String,
        local_upstream: String,
        my_advertise: Option<String>,
        http: reqwest::Client,
    }

    let s3_cfg = S3Config::from_env()?;
    let prefix = flag_val(args, "--prefix")
        .or_else(|| std::env::var("LITEBUCKET_PREFIX").ok())
        .or_else(|| std::env::var("S3_PREFIX").ok())
        .unwrap_or_else(|| "app/db".into());
    let listen = flag_val(args, "--listen").unwrap_or_else(|| "0.0.0.0:8080".into());
    let upstream = flag_val(args, "--upstream")
        .ok_or("usage: litebucket forward --listen 0.0.0.0:8080 --upstream http://127.0.0.1:3000 [--prefix P] [--advertise http://pod-ip:8080]")?;
    let advertise = flag_val(args, "--advertise")
        .or_else(|| std::env::var("LITEBUCKET_ADVERTISE_ADDR").ok());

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

    fn is_safe_peer_url(raw: &str) -> bool {
        let Ok(parsed) = reqwest::Url::parse(raw.trim()) else {
            return false;
        };
        if !matches!(parsed.scheme(), "http" | "https") {
            return false;
        }
        if !parsed.username().is_empty()
            || parsed.password().is_some()
            || parsed.query().is_some()
            || parsed.fragment().is_some()
        {
            return false;
        }
        let Some(host) = parsed.host_str() else {
            return false;
        };
        let host_lc = host.to_ascii_lowercase();
        if matches!(
            host_lc.as_str(),
            "169.254.169.254"
                | "metadata.google.internal"
                | "metadata"
                | "100.100.100.200"
                | "fd00:ec2::254"
                | "[fd00:ec2::254]"
        ) {
            return false;
        }
        if let Ok(ip) = host
            .trim_matches(|c| c == '[' || c == ']')
            .parse::<std::net::IpAddr>()
        {
            match ip {
                std::net::IpAddr::V4(v4) if v4.is_link_local() => return false,
                std::net::IpAddr::V6(v6) if (v6.segments()[0] & 0xffc0) == 0xfe80 => return false,
                _ => {}
            }
        }
        if let Ok(allow) = std::env::var("LITEBUCKET_ALLOWED_PEERS") {
            let entries: Vec<&str> = allow
                .split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .collect();
            if !entries.is_empty() {
                let host_port = match parsed.port() {
                    Some(p) => format!("{host_lc}:{p}"),
                    None => host_lc.clone(),
                };
                if !entries.iter().any(|e| {
                    let elc = e.to_ascii_lowercase();
                    elc == host_lc || elc == host_port
                }) {
                    return false;
                }
            }
        }
        true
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
        let already_forwarded = req.headers().contains_key("x-litebucket-forwarded");

        let mut target_base = st.local_upstream.clone();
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
                let peer = addr.trim_end_matches('/');
                if !peer.is_empty()
                    && st.my_advertise.as_deref() != Some(peer)
                    && is_safe_peer_url(peer)
                {
                    target_base = peer.to_string();
                    forwarded_to_peer = true;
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

        let send_to = |base: &str, mark_fwd: bool| {
            let url = format!("{base}{path_q}");
            let mut rb = st.http.request(method.clone(), url);
            for (k, v) in headers_in.iter() {
                // Preserve original `Host` header so TrustHosts / HostAuthorization checks pass!
                if is_hop_by_hop_hdr(k.as_str())
                    || k.as_str().eq_ignore_ascii_case("content-length")
                    || k.as_str().eq_ignore_ascii_case("x-litebucket-forwarded")
                {
                    continue;
                }
                rb = rb.header(k, v);
            }
            if mark_fwd {
                rb = rb.header("x-litebucket-forwarded", "1");
            }
            rb.body(body_bytes.clone()).send()
        };

        let resp = match send_to(&target_base, forwarded_to_peer).await {
            Ok(r) => r,
            Err(_) if forwarded_to_peer => {
                // Active lease owner died/unreachable: fall back immediately to local replica!
                match send_to(&st.local_upstream, false).await {
                    Ok(r) => r,
                    Err(e) => {
                        tracing::warn!(error = %e, "litebucket forward local fallback failed");
                        return Response::builder()
                            .status(StatusCode::BAD_GATEWAY)
                            .body(Body::from("upstream bad gateway"))
                            .unwrap();
                    }
                }
            }
            Err(e) => {
                tracing::warn!(error = %e, "litebucket forward upstream request failed");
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
        let bytes = resp.bytes().await.unwrap_or_default();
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
    let prefix = flag_val(args, "--prefix")
        .or_else(|| std::env::var("S3_PREFIX").ok())
        .unwrap_or_else(|| "app/db".into());
    let force = args.iter().any(|a| a == "--force");
    // Find positional file path argument (skipping flags and --prefix value)
    let mut file_arg: Option<PathBuf> = flag_val(args, "--from").map(PathBuf::from);
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--prefix" | "--from" => i += 2,
            "--force" => i += 1,
            other => {
                if file_arg.is_none() {
                    file_arg = Some(PathBuf::from(other));
                }
                i += 1;
            }
        }
    }
    let local_path = file_arg.ok_or("usage: litebucket push [--prefix <p>] [--force] <local.sqlite3>")?;
    let report = tokio::task::spawn_blocking(move || {
        push_sqlite_file(s3_cfg, &prefix, &local_path, force).map_err(|e| e.to_string())
    })
    .await??;
    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(0)
}

async fn cmd_pull(args: &[String]) -> Result<u8, Box<dyn std::error::Error + Send + Sync>> {
    let s3_cfg = S3Config::from_env()?;
    let prefix = flag_val(args, "--prefix")
        .or_else(|| std::env::var("LITEBUCKET_PREFIX").ok())
        .or_else(|| std::env::var("S3_PREFIX").ok())
        .unwrap_or_else(|| "app/db".into());
    let txid_flag = flag_val(args, "--txid");
    let at_flag = flag_val(args, "--at");
    let out_path = PathBuf::from(
        flag_val(args, "-o")
            .or_else(|| flag_val(args, "--out"))
            .unwrap_or_else(|| "pulled.sqlite3".into()),
    );
    let report = tokio::task::spawn_blocking(move || -> Result<_, String> {
        let pin_txid = resolve_cli_target_txid(&s3_cfg, &prefix, txid_flag, at_flag)?
            .map(|(t, _)| t);
        pull_sqlite_file(s3_cfg, &prefix, &out_path, pin_txid).map_err(|e| e.to_string())
    })
    .await??;
    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(if report.integrity_check == "ok" { 0 } else { 1 })
}

/// Extract a local SQLite filesystem path from `DATABASE_URL` (e.g. `sqlite:/app/storage/production.sqlite?mode=rwc`
/// or `sqlite://storage/app.sqlite`), returning `None` for `:memory:` or non-SQLite URLs.
fn sqlite_path_from_database_url(url: &str) -> Option<PathBuf> {
    let rest = url
        .strip_prefix("sqlite3://")
        .or_else(|| url.strip_prefix("sqlite://"))
        .or_else(|| url.strip_prefix("sqlite:"))?;
    let path_part = rest.split('?').next().unwrap_or(rest).trim();
    if path_part.is_empty() || path_part == ":memory:" {
        return None;
    }
    Some(PathBuf::from(path_part))
}

fn resolve_litestream_dbs(work_dir: &std::path::Path, prefix: &str) -> Vec<LitestreamDbSpec> {
    let base_prefix = prefix.trim_end_matches('/');
    // 1. Multi-DB `DB_PATHS=/rails/storage/production.sqlite3,/rails/storage/production_queue.sqlite3`
    if let Ok(paths_csv) = std::env::var("DB_PATHS") {
        let mut specs = Vec::new();
        for (idx, raw) in paths_csv.split(',').map(str::trim).filter(|s| !s.is_empty()).enumerate() {
            let p = PathBuf::from(raw);
            let stem = p
                .file_stem()
                .and_then(|s| s.to_str())
                .unwrap_or("db");
            let rep_prefix = if idx == 0 {
                base_prefix.to_string()
            } else {
                format!("{base_prefix}/{stem}")
            };
            specs.push(LitestreamDbSpec {
                db_path: p,
                replica_prefix: rep_prefix,
            });
        }
        if !specs.is_empty() {
            return specs;
        }
    }
    // 2. Single explicit `DB_PATH` (e.g. `/rails/storage/production.sqlite3`)
    if let Ok(p) = std::env::var("DB_PATH") {
        let trimmed = p.trim();
        if !trimmed.is_empty() {
            return vec![LitestreamDbSpec {
                db_path: PathBuf::from(trimmed),
                replica_prefix: base_prefix.to_string(),
            }];
        }
    }
    // 3. Auto-detect local SQLite file path from `DATABASE_URL` (e.g. `laravel-rust-react-kit`)
    if let Ok(url) = std::env::var("DATABASE_URL")
        && let Some(p) = sqlite_path_from_database_url(&url)
    {
        return vec![LitestreamDbSpec {
            db_path: p,
            replica_prefix: base_prefix.to_string(),
        }];
    }
    // 4. Default work_dir/app.sqlite
    vec![LitestreamDbSpec {
        db_path: work_dir.join("app.sqlite"),
        replica_prefix: base_prefix.to_string(),
    }]
}

async fn cmd_run(args: &[String]) -> Result<u8, Box<dyn std::error::Error + Send + Sync>> {
    let mut engine_opt: Option<Engine> = std::env::var("LITEBUCKET_ENGINE")
        .ok()
        .map(|s| {
            if s.eq_ignore_ascii_case("litestream") {
                Engine::Litestream
            } else {
                Engine::Vfs
            }
        });
    let mut use_lease = std::env::var("LITEBUCKET_LEASE")
        .ok()
        .map(|v| v != "0" && v != "false")
        .unwrap_or(true);

    let mut i = 0;
    let mut cmd_args: Vec<String> = Vec::new();
    while i < args.len() {
        match args[i].as_str() {
            "--" => {
                cmd_args = args[i + 1..].to_vec();
                break;
            }
            "--engine" => {
                let v = args.get(i + 1).ok_or("--engine requires litestream|vfs")?;
                engine_opt = Some(if v.eq_ignore_ascii_case("litestream") {
                    Engine::Litestream
                } else {
                    Engine::Vfs
                });
                i += 2;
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
        if let Ok(app_cmd) = std::env::var("APP_CMD") {
            cmd_args = vec!["sh".into(), "-c".into(), app_cmd];
        } else {
            return Err("no app command supplied (use: litebucket run -- <cmd...>)".into());
        }
    }

    let engine = engine_opt.unwrap_or_else(|| {
        if std::env::var("LITESTREAM_BIN").is_ok() {
            Engine::Litestream
        } else {
            Engine::Vfs
        }
    });

    let node_id = std::env::var("NODE_ID")
        .unwrap_or_else(|_| format!("node-{}", &uuid::Uuid::new_v4().to_string()[..8]));
    let s3_cfg = S3Config::from_env()?;
    let s3 = S3Client::new(s3_cfg.clone())?;
    s3.ensure_bucket().await?;

    let prefix = std::env::var("S3_PREFIX")
        .or_else(|_| std::env::var("REPLICA_PREFIX"))
        .unwrap_or_else(|_| "app/db".into());
    let lease_key = std::env::var("LEASE_KEY").unwrap_or_else(|_| format!("{prefix}/lease.json"));
    let lease_ttl_ms: i64 = std::env::var("LEASE_TTL_MS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(2500);
    let acquire_timeout_ms: u64 = std::env::var("LEASE_ACQUIRE_TIMEOUT_MS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(25_000);
    let migrate_cmd = std::env::var("MIGRATE_CMD").ok().filter(|s| !s.is_empty());
    let worker_cmd = std::env::var("WORKER_CMD").ok().filter(|s| !s.is_empty());

    let lease = FencedLease::new(s3.clone(), lease_key.clone(), lease_ttl_ms);
    let mut active_lease: Option<LeaseSnapshot> = None;
    let mut took_over = false;

    // 1. Acquire fenced R2/S3 lease BEFORE binding $PORT (rolling deploy waits cleanly while old primary drains!)
    if use_lease {
        let deadline = Instant::now() + Duration::from_millis(acquire_timeout_ms);
        let mut requested_yield = false;
        loop {
            let now = FencedLease::now_ms();
            match lease.read().await? {
                None => match lease.try_acquire_fresh(&node_id).await {
                    Ok(snap) => {
                        active_lease = Some(snap);
                        break;
                    }
                    Err(S3Error::PreconditionFailed(_)) => {}
                    Err(e) => return Err(Box::new(e)),
                },
                Some(snap) if snap.record.can_be_claimed(now) => {
                    match lease.try_promote(&snap, &node_id).await {
                        Ok(claimed) => {
                            took_over = true;
                            active_lease = Some(claimed);
                            break;
                        }
                        Err(S3Error::PreconditionFailed(_)) => {}
                        Err(e) => return Err(Box::new(e)),
                    }
                }
                Some(snap) => {
                    if !requested_yield
                        && snap.record.state == LeaseState::Active
                        && snap.record.holder_id != node_id
                    {
                        info!(
                            node = %node_id,
                            holder = %snap.record.holder_id,
                            epoch = snap.record.epoch,
                            "requesting graceful yield from current primary (zero-proxy handoff)"
                        );
                        let _ = lease.request_yield(&snap, &node_id).await;
                        requested_yield = true;
                    }
                }
            }
            if Instant::now() >= deadline {
                return Err("timed out waiting to acquire R2/S3 lease".into());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        info!(
            node = %node_id,
            epoch = active_lease.as_ref().map(|s| s.record.epoch).unwrap_or(0),
            took_over,
            engine = ?engine,
            "acquired R2/S3 fenced lease (zero-proxy direct mode)"
        );
    }

    // 2. Prepare storage backend (Litestream restore OR zero-disk s3ltx VFS)
    let mut ls_opt: Option<LitestreamPaths> = None;
    let mut replicate_child: Option<Child> = None;
    let mut child_envs: Vec<(String, String)> = vec![
        ("NODE_ID".into(), node_id.clone()),
        ("SQLITE_ROLE".into(), "primary".into()),
        ("S3_PREFIX".into(), prefix.clone()),
    ];

    match engine {
        Engine::Litestream => {
            let work_dir = PathBuf::from(
                std::env::var("WORK_DIR")
                    .unwrap_or_else(|_| format!("/tmp/ephemeral-run-{node_id}")),
            );
            let litestream_bin = PathBuf::from(
                std::env::var("LITESTREAM_BIN").unwrap_or_else(|_| "litestream".into()),
            );
            let sync_interval =
                std::env::var("SYNC_INTERVAL").unwrap_or_else(|_| "150ms".into());
            let dbs = resolve_litestream_dbs(&work_dir, &prefix);
            let ls = LitestreamPaths::with_dbs(litestream_bin, work_dir, dbs, sync_interval);
            ls.write_config(&s3_cfg)?;
            let _restored = ls.restore(took_over).await?;
            let db_str = ls.db_path.display().to_string();
            child_envs.push(("DB_PATH".into(), db_str.clone()));
            if std::env::var("DATABASE_URL").is_err() {
                child_envs.push(("DATABASE_URL".into(), format!("sqlite://{db_str}?mode=rwc")));
            }
            ls_opt = Some(ls);
        }
        Engine::Vfs => {
            // Default to sub-ms batched write-back when protected by a single-writer lease AND
            // running a single process. If `WORKER_CMD` is also set (two separate OS processes)
            // or `--no-lease` (multi-replica), default to `strict` so processes never collide!
            let default_sync = if use_lease && worker_cmd.is_none() {
                "batched".to_string()
            } else {
                "strict".to_string()
            };
            let sync_mode = std::env::var("S3LTX_SYNC_MODE")
                .or_else(|_| std::env::var("LITEBUCKET_SYNC_MODE"))
                .unwrap_or(default_sync);
            let compact_every = std::env::var("S3LTX_COMPACT_EVERY")
                .or_else(|_| std::env::var("LITEBUCKET_COMPACT_EVERY"))
                .unwrap_or_else(|_| "64".into());
            let disk_cache_mb = std::env::var("S3LTX_DISK_CACHE_MB")
                .unwrap_or_else(|_| "128".into());
            child_envs.push(("LITEBUCKET_VFS".into(), "1".into()));
            child_envs.push(("S3LTX_SYNC_MODE".into(), sync_mode));
            child_envs.push(("S3LTX_COMPACT_EVERY".into(), compact_every));
            child_envs.push(("S3LTX_DISK_CACHE_MB".into(), disk_cache_mb));
            if std::env::var("DATABASE_URL").is_err() {
                child_envs.push((
                    "DATABASE_URL".into(),
                    format!("sqlite://{prefix}?mode=rwc"),
                ));
            }
        }
    }

    // 3. Run migrations once safely under lease BEFORE spawning web traffic
    if let Some(ref mig) = migrate_cmd {
        let mut cmd = Command::new("sh");
        cmd.arg("-c").arg(mig);
        for (k, v) in &child_envs {
            cmd.env(k, v);
        }
        let status = cmd.status().await?;
        if !status.success() {
            if let Some(snap) = active_lease.take() {
                let _ = lease.release(&snap, None).await;
            }
            return Err(format!("MIGRATE_CMD failed with {status}").into());
        }
    }

    // For Litestream engine: start `litestream replicate` BEFORE spawning the app so even
    // entrypoint migrations (`./bin/rails db:prepare` or `kit migrate`) replicate in real time,
    // without ever creating a bogus 0-byte file before SQLite initializes!
    if let Some(ref ls) = ls_opt {
        let rep = ls.spawn_replicate().await?;
        replicate_child = Some(rep);
        if ls.db_path.metadata().map(|m| m.len() > 0).unwrap_or(false)
            && let Err(e) = ls.sync_wait(10).await
        {
            warn!(error = %e, "initial litestream sync -wait warning");
        }
    }

    // 4. Spawn web app directly on $PORT (ZERO HTTP proxy in front of requests!)
    let mut app_cmd = Command::new(&cmd_args[0]);
    if cmd_args.len() > 1 {
        app_cmd.args(&cmd_args[1..]);
    }
    for (k, v) in &child_envs {
        app_cmd.env(k, v);
    }
    app_cmd
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .kill_on_drop(true);
    let mut app_child = app_cmd.spawn()?;

    // Optional background worker supervised under the same lease
    let mut worker_child: Option<Child> = if let Some(ref wcmd) = worker_cmd {
        let mut wc = Command::new("sh");
        wc.arg("-c").arg(wcmd);
        for (k, v) in &child_envs {
            wc.env(k, v);
        }
        wc.stdout(Stdio::inherit())
            .stderr(Stdio::inherit())
            .kill_on_drop(true);
        Some(wc.spawn()?)
    } else {
        None
    };

    // 5. Supervise app + lease renewal + graceful drain + zombie self-fencing
    let renew_interval = Duration::from_millis((lease_ttl_ms as u64 / 4).max(150));
    let mut renew_tick = tokio::time::interval(renew_interval);
    renew_tick.tick().await; // consume immediate first tick

    let mut exit_code: u8 = 0;
    let mut fenced_out = false;

    let mut sigterm = {
        #[cfg(unix)]
        {
            Some(tokio::signal::unix::signal(
                tokio::signal::unix::SignalKind::terminate(),
            )?)
        }
        #[cfg(not(unix))]
        {
            None::<()>
        }
    };

    loop {
        tokio::select! {
            status = app_child.wait() => {
                match status {
                    Ok(st) => {
                        info!(node = %node_id, status = %st, "wrapped app exited");
                        exit_code = st.code().unwrap_or(1) as u8;
                    }
                    Err(e) => {
                        error!(error = %e, "failed waiting on wrapped app");
                        exit_code = 1;
                    }
                }
                break;
            }
            _ = tokio::signal::ctrl_c() => {
                info!(node = %node_id, "SIGINT received; draining cleanly");
                break;
            }
            _ = async {
                #[cfg(unix)]
                if let Some(ref mut s) = sigterm {
                    s.recv().await;
                } else {
                    std::future::pending::<()>().await;
                }
                #[cfg(not(unix))]
                std::future::pending::<()>().await;
            } => {
                info!(node = %node_id, "SIGTERM received; draining cleanly");
                break;
            }
            _ = renew_tick.tick(), if use_lease => {
                let Some(snap) = active_lease.clone() else { continue };
                match lease.renew(&snap).await {
                    Ok(next) => {
                        let yield_req = next.record.yield_requested_by.clone();
                        active_lease = Some(next);
                        if let Some(requester) = yield_req {
                            info!(node = %node_id, %requester, "yield requested by incoming deploy; draining cleanly");
                            break;
                        }
                    }
                    Err(S3Error::PreconditionFailed(_)) => match lease.read().await {
                        Ok(Some(latest))
                            if latest.record.holder_id == node_id
                                && latest.record.epoch == snap.record.epoch =>
                        {
                            let yield_req = latest.record.yield_requested_by.clone();
                            active_lease = Some(latest);
                            if let Some(requester) = yield_req {
                                info!(node = %node_id, %requester, "yield requested (detected on CAS); draining cleanly");
                                break;
                            }
                        }
                        _ => {
                            error!(node = %node_id, "FENCED OUT! Lease taken by another node; SIGKILLing child immediately");
                            fenced_out = true;
                            exit_code = 75;
                            break;
                        }
                    },
                    Err(e) => {
                        warn!(node = %node_id, error = %e, "transient lease renew error");
                    }
                }
            }
        }
    }

    // 6. Teardown: hard SIGKILL if fenced, graceful drain + final flush + lease release otherwise!
    if fenced_out {
        if let Some(mut w) = worker_child.take() {
            let _ = w.kill().await;
            let _ = w.wait().await;
        }
        let _ = app_child.kill().await;
        let _ = app_child.wait().await;
        if let Some(mut rep) = replicate_child.take() {
            let _ = rep.kill().await;
            let _ = rep.wait().await;
        }
        return Ok(exit_code);
    }

    if let Some(mut w) = worker_child.take() {
        terminate_gracefully(&mut w, Duration::from_secs(4)).await;
    }
    terminate_gracefully(&mut app_child, Duration::from_secs(6)).await;

    let mut final_txid: Option<String> = None;
    if let Some(ref ls) = ls_opt {
        final_txid = ls.sync_wait(15).await.ok().flatten();
    }
    if let Some(mut rep) = replicate_child.take() {
        terminate_gracefully(&mut rep, Duration::from_secs(5)).await;
    }

    if let Some(snap) = active_lease.take() {
        let cur = lease.read().await.ok().flatten().unwrap_or(snap);
        if cur.record.holder_id == node_id {
            let _ = lease.release(&cur, final_txid).await;
            info!(node = %node_id, "released R2/S3 fenced lease cleanly");
        }
    }

    Ok(exit_code)
}

fn default_prefix(args: &[String]) -> String {
    flag_val(args, "--prefix")
        .or_else(|| std::env::var("LITEBUCKET_PREFIX").ok())
        .or_else(|| std::env::var("S3_PREFIX").ok())
        .unwrap_or_else(|| "app/db".into())
}

async fn cmd_inspect(args: &[String]) -> Result<u8, Box<dyn std::error::Error + Send + Sync>> {
    let s3_cfg = S3Config::from_env()?;
    let prefix = default_prefix(args);
    let report = tokio::task::spawn_blocking(move || -> Result<_, String> {
        let client = Arc::new(BlockingS3Client::new(s3_cfg).map_err(|e| e.to_string())?);
        inspect_prefix_with_store(client, &prefix).map_err(|e| e.to_string())
    })
    .await??;
    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(0)
}

async fn cmd_rekey(args: &[String]) -> Result<u8, Box<dyn std::error::Error + Send + Sync>> {
    let s3_cfg = S3Config::from_env()?;
    let prefix = default_prefix(args);
    let new_raw = std::env::var("LITEBUCKET_ENCRYPTION_KEY")
        .or_else(|_| std::env::var("S3LTX_ENCRYPTION_KEY"))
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
        .or_else(|_| std::env::var("S3LTX_PREVIOUS_ENCRYPTION_KEY"))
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
    let report = tokio::task::spawn_blocking(move || -> Result<_, String> {
        let client = Arc::new(BlockingS3Client::new(s3_cfg).map_err(|e| e.to_string())?);
        rekey_prefix_with_store(client, &prefix, new_key, prev_key).map_err(|e| e.to_string())
    })
    .await??;
    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(0)
}

async fn cmd_sql(args: &[String]) -> Result<u8, Box<dyn std::error::Error + Send + Sync>> {
    let s3_cfg = S3Config::from_env()?;
    let prefix = default_prefix(args);
    let txid_flag = flag_val(args, "--txid");
    let at_flag = flag_val(args, "--at");
    let rw = args.iter().any(|a| a == "--rw");
    let mut sql_arg = flag_val(args, "--sql");
    if sql_arg.is_none() {
        let mut i = 0;
        while i < args.len() {
            match args[i].as_str() {
                "--prefix" | "--txid" | "--at" | "--sql" => i += 2,
                "--rw" => i += 1,
                other => {
                    sql_arg = Some(other.to_string());
                    i += 1;
                }
            }
        }
    }
    let sql = sql_arg.ok_or("usage: litebucket sql [--prefix <p>] [--at <ts>|--txid <N>] [--rw] \"<SQL>\"")?;

    let output = tokio::task::spawn_blocking(move || -> Result<serde_json::Value, String> {
        let pin_txid = resolve_cli_target_txid(&s3_cfg, &prefix, txid_flag, at_flag)?
            .map(|(t, _)| t);
        let enc_key = EncryptionKey::from_env()?;
        let mut opts = S3VfsOptions::new(&prefix);
        opts.encryption_key = enc_key;
        opts.sync_mode = SyncMode::Strict;
        opts.write_lease = rw;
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
        let col_names: Vec<String> = stmt.column_names().into_iter().map(|s| s.to_string()).collect();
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

/// Zero-FUSE continuous local `.sqlite3` read-replica mirror for BI tools (DuckDB, Metabase,
/// Datasette, TablePlus, `sqlite3`). Atomically refreshes `<out>` whenever `head_txid` advances!
async fn cmd_sync_local(args: &[String]) -> Result<u8, Box<dyn std::error::Error + Send + Sync>> {
    let s3_cfg = S3Config::from_env()?;
    let prefix = default_prefix(args);
    let out_path = PathBuf::from(
        flag_val(args, "-o")
            .or_else(|| flag_val(args, "--out"))
            .ok_or("usage: litebucket sync-local [--prefix <p>] -o <replica.sqlite3> [--interval-ms 2000] [--once]")?,
    );
    let interval_ms: u64 = flag_val(args, "--interval-ms")
        .and_then(|s| s.parse().ok())
        .unwrap_or(2_000);
    let once = args.iter().any(|a| a == "--once");

    let mut last_txid = 0u64;
    loop {
        let cfg = s3_cfg.clone();
        let p = prefix.clone();
        let out = out_path.clone();
        let prev = last_txid;
        let synced = tokio::task::spawn_blocking(move || -> Result<Option<(u64, u64)>, String> {
            let client = Arc::new(BlockingS3Client::new(cfg.clone()).map_err(|e| e.to_string())?);
            let info = inspect_prefix_with_store(client, &p).map_err(|e| e.to_string())?;
            if info.head_txid == 0 || (info.head_txid == prev && out.exists()) {
                return Ok(None);
            }
            let rep = pull_sqlite_file(cfg, &p, &out, None).map_err(|e| e.to_string())?;
            Ok(Some((rep.txid, rep.bytes_written)))
        })
        .await??;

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
        tokio::time::sleep(Duration::from_millis(interval_ms)).await;
    }
}

/// Discover tenant SQLite files inside `--tenants-dir` matching either:
/// - `<tenants_dir>/<tenant>/main.sqlite3` (or `*.sqlite3` / `*.sqlite` inside `<tenant>/`)
/// - `<tenants_dir>/<tenant>.sqlite3` (or `<tenant>.sqlite`)
///
/// Returns sorted `(tenant_id, db_path)` pairs after strict InfoSec `sanitize_tenant_id` validation.
fn discover_tenant_dbs(tenants_dir: &std::path::Path) -> Vec<(String, PathBuf)> {
    let mut found = Vec::new();
    let Ok(entries) = std::fs::read_dir(tenants_dir) else {
        return found;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let Some(name) = entry.file_name().to_str().map(|s| s.to_string()) else {
            continue;
        };
        if path.is_dir() {
            let Ok(tid) = sanitize_tenant_id(&name) else {
                continue;
            };
            let candidates = [
                path.join("main.sqlite3"),
                path.join("main.sqlite"),
                path.join("production.sqlite3"),
                path.join(format!("{tid}.sqlite3")),
            ];
            if let Some(db) = candidates.into_iter().find(|p| p.is_file()) {
                found.push((tid, db));
            }
        } else if path.is_file() {
            let stem = name
                .strip_suffix(".sqlite3")
                .or_else(|| name.strip_suffix(".sqlite"))
                .or_else(|| name.strip_suffix(".db"));
            if let Some(raw_tid) = stem
                && let Ok(tid) = sanitize_tenant_id(raw_tid)
            {
                found.push((tid, path));
            }
        }
    }
    found.sort_by(|a, b| a.0.cmp(&b.0));
    found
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
        return Ok(Some(cmd.spawn()?));
    }
    if let Some(shell_cmd) = exec_cmd {
        let mut cmd = Command::new("sh");
        cmd.arg("-c")
            .arg(shell_cmd)
            .stdin(Stdio::inherit())
            .stdout(Stdio::inherit())
            .stderr(Stdio::inherit());
        return Ok(Some(cmd.spawn()?));
    }
    Ok(None)
}

async fn wait_for_termination_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut sigterm = signal(SignalKind::terminate()).ok();
        let mut sigint = signal(SignalKind::interrupt()).ok();
        tokio::select! {
            _ = async {
                if let Some(ref mut s) = sigterm {
                    s.recv().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {}
            _ = async {
                if let Some(ref mut s) = sigint {
                    s.recv().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

fn exit_status_to_code(status: std::process::ExitStatus) -> u8 {
    match status.code() {
        Some(c) if (0..=255).contains(&c) => c as u8,
        Some(_) => 1,
        None => 143,
    }
}

/// Run one parallel multi-tenant WAL replication pass (up to 8 concurrent HTTP/2 workers),
/// pruning deleted tenant DBs and recording any split-brain fenced (`412`) tenants.
fn sync_tenants_parallel(
    replicators: &mut std::collections::BTreeMap<String, WalReplicator>,
    fenced_tenants: &mut std::collections::HashSet<String>,
) -> Vec<Result<litebucket_vfs::WalSyncReport, (String, VfsError)>> {
    // Prune deleted tenant databases cleanly (prevents memory leaks & warning spam after GDPR shred/delete).
    replicators.retain(|_, r| r.db_path().exists());

    let mut active: Vec<(String, WalReplicator)> = Vec::new();
    let keys: Vec<String> = replicators.keys().cloned().collect();
    for k in keys {
        if fenced_tenants.contains(&k) {
            continue;
        }
        if let Some(rep) = replicators.remove(&k) {
            active.push((k, rep));
        }
    }
    if active.is_empty() {
        return Vec::new();
    }

    let workers = active.len().min(8);
    let chunk_size = active.len().div_ceil(workers);
    let mut results: Vec<Result<litebucket_vfs::WalSyncReport, (String, VfsError)>> = Vec::new();

    std::thread::scope(|s| {
        let mut handles = Vec::new();
        for chunk in active.chunks_mut(chunk_size) {
            handles.push(s.spawn(move || {
                let mut local_out = Vec::with_capacity(chunk.len());
                for (tid, rep) in chunk.iter_mut() {
                    match rep.sync_once() {
                        Ok(r) => local_out.push(Ok(r)),
                        Err(e) => local_out.push(Err((tid.clone(), e))),
                    }
                }
                local_out
            }));
        }
        for h in handles {
            if let Ok(mut part) = h.join() {
                results.append(&mut part);
            }
        }
    });

    for (tid, rep) in active {
        replicators.insert(tid, rep);
    }
    for res in &results {
        if let Err((tid, VfsError::Fenced)) = res {
            fenced_tenants.insert(tid.clone());
        }
    }
    results
}

/// Gear 1 — Hardened Incremental SQLite WAL-Frame Replicator (Litestream-Parity Sidecar).
///
/// Runs stock boring WAL SQLite on persistent local NVMe (Kamal / VPS) with ZERO VFS in the
/// app's hot path while shipping incremental 4 KB `LTX1` diffs directly into LiteBucket's native
/// S3/R2 bucket format (persistent SQLite read-mark, O(delta) tail-seek, lossless controlled
/// checkpointing, periodic compaction + PITR retention GC, `If-None-Match: *` 412 fencing,
/// `--exec` process supervision, and zero-RPO `SIGTERM` final WAL drain).
async fn cmd_replicate(args: &[String]) -> Result<u8, Box<dyn std::error::Error + Send + Sync>> {
    // Split CLI flags before `--` from optional supervised child command after `--`.
    let (flag_args, trailing_cmd): (&[String], &[String]) =
        if let Some(pos) = args.iter().position(|a| a == "--") {
            (&args[..pos], &args[pos + 1..])
        } else {
            (args, &[])
        };

    if flag_args.iter().any(|a| a == "-h" || a == "--help") {
        eprintln!(
            "usage: litebucket replicate (--db <local.sqlite3> [--prefix <p>] | --tenants-dir <dir> [--prefix-root tenants] [--per-tenant-key])\n\
             \n\
             OPTIONS:\n\
             \x20 --db <path>                 Local SQLite file to replicate (restored from S3/R2 on boot if absent)\n\
             \x20 --prefix <prefix>           S3/R2 key prefix (default: S3_PREFIX or \"app/db\")\n\
             \x20 --tenants-dir <dir>         Watch & replicate all tenant SQLite files in parallel (up to 8 workers)\n\
             \x20 --prefix-root <prefix>      Prefix root for --tenants-dir mode (default: \"tenants\")\n\
             \x20 --per-tenant-key            Derive HKDF per-tenant AES-256-GCM keys from LITEBUCKET_ENCRYPTION_KEY\n\
             \x20 --tenant-key-id <id>        Derive HKDF key for a single tenant DB\n\
             \x20 --interval-ms <ms>          WAL poll interval in ms (default: 100)\n\
             \x20 --checkpoint-pages <N>      Controlled WAL TRUNCATE checkpoint threshold in pages (default: 1000; 0 disables)\n\
             \x20 --compact-every <N>         Periodic S3 LTX compaction cadence in txids (default: 64; 0 disables)\n\
             \x20 --retain <N>                Minimum recent LTX txids retained for PITR during GC (default: 32)\n\
             \x20 --retain-hours <H>          Time-based PITR retention window in hours (default: 0 / LITEBUCKET_RETAIN_HOURS)\n\
             \x20 --once                      Run one replication pass (and auto-restore if absent) then exit\n\
             \x20 --exec \"<shell cmd>\"        Supervise app process, forward SIGTERM/SIGINT, and drain final WAL before exit\n\
             \x20 -- <cmd...>                 Supervise app argv directly (alternative to --exec)"
        );
        return Ok(0);
    }

    let s3_cfg = S3Config::from_env()?;
    let interval_ms: u64 = flag_val(flag_args, "--interval-ms")
        .and_then(|s| s.parse().ok())
        .unwrap_or(100);
    let once = flag_args.iter().any(|a| a == "--once");
    let per_tenant_key = flag_args.iter().any(|a| a == "--per-tenant-key");
    let tenant_key_id = flag_val(flag_args, "--tenant-key-id")
        .or_else(|| std::env::var("LITEBUCKET_TENANT_KEY_ID").ok())
        .filter(|s| !s.trim().is_empty());
    let exec_cmd = flag_val(flag_args, "--exec");

    let mut rep_cfg = WalReplicatorConfig::production();
    if let Some(n) = flag_val(flag_args, "--compact-every").and_then(|s| s.parse::<u64>().ok()) {
        rep_cfg.compact_every_txids = n;
    }
    if let Some(n) = flag_val(flag_args, "--retain").and_then(|s| s.parse::<u64>().ok()) {
        rep_cfg.retain_txids = n;
    }
    let retain_hours = flag_val(flag_args, "--retain-hours")
        .and_then(|s| s.parse::<u64>().ok())
        .or_else(|| {
            std::env::var("LITEBUCKET_RETAIN_HOURS")
                .or_else(|_| std::env::var("S3LTX_RETAIN_HOURS"))
                .ok()
                .and_then(|s| s.trim().parse::<u64>().ok())
        })
        .unwrap_or(0);
    rep_cfg.retain_duration_secs = retain_hours.saturating_mul(3600);
    if let Some(n) = flag_val(flag_args, "--checkpoint-pages").and_then(|s| s.parse::<usize>().ok())
    {
        rep_cfg.checkpoint_threshold_pages = n;
    }

    let store: Arc<dyn litebucket_cas::BlockingObjectStore> =
        Arc::new(BlockingS3Client::new(s3_cfg.clone())?);
    let base_key = EncryptionKey::from_env()?;

    // Multi-tenant directory mode (`--tenants-dir storage/tenants --prefix-root tenants --per-tenant-key`)
    if let Some(tdir_str) = flag_val(flag_args, "--tenants-dir") {
        let tenants_dir = PathBuf::from(tdir_str);
        let prefix_root = flag_val(flag_args, "--prefix-root")
            .unwrap_or_else(|| "tenants".into())
            .trim_matches('/')
            .to_string();

        let state = Arc::new(std::sync::Mutex::new((
            std::collections::BTreeMap::<String, WalReplicator>::new(),
            std::collections::HashSet::<String>::new(),
        )));

        let run_tenant_pass = {
            let state = Arc::clone(&state);
            let store = Arc::clone(&store);
            let tenants_dir = tenants_dir.clone();
            let prefix_root = prefix_root.clone();
            let base_key = base_key.clone();
            let rep_cfg = rep_cfg.clone();
            move || -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
                let mut guard = state.lock().unwrap_or_else(|e| e.into_inner());
                let (ref mut replicators, ref mut fenced) = *guard;
                let discovered = discover_tenant_dbs(&tenants_dir);
                for (tid, db_path) in discovered {
                    if let std::collections::btree_map::Entry::Vacant(e) = replicators.entry(tid) {
                        let prefix = if prefix_root.is_empty() {
                            e.key().clone()
                        } else {
                            format!("{prefix_root}/{}", e.key())
                        };
                        let key = match (&base_key, per_tenant_key) {
                            (Some(k), true) => Some(k.derive_for_tenant(e.key())?),
                            (Some(k), false) => Some(k.clone()),
                            (None, _) => None,
                        };
                        e.insert(WalReplicator::with_config(
                            Arc::clone(&store),
                            db_path,
                            prefix,
                            key,
                            rep_cfg.clone(),
                        ));
                    }
                }
                let outcomes = sync_tenants_parallel(replicators, fenced);
                for out in outcomes {
                    match out {
                        Ok(r) if r.mode != "noop" || r.checkpointed || r.compacted => {
                            println!("{}", serde_json::to_string(&r)?);
                        }
                        Ok(_) => {}
                        Err((tid, VfsError::Fenced)) => {
                            error!(
                                tenant = %tid,
                                "SPLIT-BRAIN FENCED (412 Precondition Failed): another host advanced this tenant's LTX txid; halting replication for this tenant"
                            );
                        }
                        Err((tid, e)) => {
                            warn!(tenant = %tid, error = %e, "tenant WAL replication pass failed; will retry");
                        }
                    }
                }
                Ok(())
            }
        };

        // Initial pass before spawning child app
        let pass_init = run_tenant_pass.clone();
        tokio::task::spawn_blocking(pass_init).await??;
        if once {
            return Ok(0);
        }

        let mut child = spawn_replicate_child(exec_cmd.as_deref(), trailing_cmd)?;
        let shutdown = wait_for_termination_signal();
        tokio::pin!(shutdown);
        let mut ticker = tokio::time::interval(Duration::from_millis(interval_ms.max(10)));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        let exit_code: u8 = loop {
            tokio::select! {
                _ = &mut shutdown => {
                    info!("litebucket replicate received termination signal; draining child & final tenant WALs");
                    let code = if let Some(ref mut c) = child {
                        terminate_gracefully(c, Duration::from_secs(25)).await;
                        c.try_wait().ok().flatten().map(exit_status_to_code).unwrap_or(0)
                    } else {
                        0
                    };
                    let final_pass = run_tenant_pass.clone();
                    let _ = tokio::task::spawn_blocking(final_pass).await;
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
                    info!(exit_code = code, "supervised process exited; running final tenant WAL drain");
                    let final_pass = run_tenant_pass.clone();
                    let _ = tokio::task::spawn_blocking(final_pass).await;
                    break code;
                }
                _ = ticker.tick() => {
                    let pass = run_tenant_pass.clone();
                    if let Err(e) = tokio::task::spawn_blocking(pass).await? {
                        warn!(error = %e, "multi-tenant WAL sync tick error");
                    }
                }
            }
        };
        return Ok(exit_code);
    }

    // Single-database incremental WAL replication mode (`--db <local.sqlite3>`)
    let prefix = default_prefix(flag_args);
    let db_path = PathBuf::from(
        flag_val(flag_args, "--db")
            .or_else(|| std::env::var("DB_PATH").ok())
            .ok_or("usage: litebucket replicate (--db <local.sqlite3> [--prefix <p>] | --tenants-dir <dir> [--prefix-root tenants] [--per-tenant-key]) [--interval-ms 100] [--compact-every 64] [--retain 32] [--retain-hours <H>] [--checkpoint-pages 1000] [--once] [--exec \"<cmd>\" | -- <cmd...>]")?,
    );
    let eff_key = match (base_key, tenant_key_id) {
        (Some(k), Some(tid)) => Some(k.derive_for_tenant(&tid)?),
        (Some(k), None) => Some(k),
        (None, _) => None,
    };

    // On boot, if local file does not exist yet but S3 has data, restore automatically (Litestream parity!)
    if !db_path.exists() {
        let st = Arc::clone(&store);
        let p = prefix.clone();
        let out = db_path.clone();
        let k = eff_key.clone();
        match tokio::task::spawn_blocking(move || {
            pull_sqlite_file_with_store_opts(st, &p, &out, None, k)
        })
        .await?
        {
            Ok(rep) => {
                info!(
                    prefix = %prefix,
                    txid = rep.txid,
                    bytes = rep.bytes_written,
                    path = %db_path.display(),
                    "restored local SQLite database from S3/R2 on boot"
                );
            }
            Err(e) => {
                // Brand-new empty bucket/prefix is expected on first boot; app will initialize DB.
                info!(prefix = %prefix, detail = %e, "no existing remote snapshot to restore on boot (starting fresh)");
            }
        }
    }

    let replicator = Arc::new(std::sync::Mutex::new(WalReplicator::with_config(
        store,
        db_path.clone(),
        prefix.clone(),
        eff_key,
        rep_cfg,
    )));

    let run_single_pass = {
        let replicator = Arc::clone(&replicator);
        let db_path = db_path.clone();
        move |emit_noop: bool| -> Result<bool, VfsError> {
            if !db_path.exists() {
                return Ok(false);
            }
            let mut rep = replicator.lock().unwrap_or_else(|e| e.into_inner());
            let report = rep.sync_once()?;
            if report.mode != "noop" || report.checkpointed || report.compacted || emit_noop {
                if let Ok(line) = serde_json::to_string(&report) {
                    println!("{line}");
                }
                return Ok(true);
            }
            Ok(false)
        }
    };

    // Perform an initial sync before starting child (or return immediately in `--once` mode).
    if once {
        let pass = run_single_pass.clone();
        tokio::task::spawn_blocking(move || pass(true)).await??;
        return Ok(0);
    }
    if db_path.exists() {
        let pass = run_single_pass.clone();
        if let Err(VfsError::Fenced) = tokio::task::spawn_blocking(move || pass(false)).await? {
            error!(
                %prefix,
                "SPLIT-BRAIN FENCED (412 Precondition Failed): another host advanced this prefix's LTX txid; refusing to start"
            );
            return Ok(1);
        }
    }

    let mut child = spawn_replicate_child(exec_cmd.as_deref(), trailing_cmd)?;
    let shutdown = wait_for_termination_signal();
    tokio::pin!(shutdown);
    let mut ticker = tokio::time::interval(Duration::from_millis(interval_ms.max(10)));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    let exit_code: u8 = loop {
        tokio::select! {
            _ = &mut shutdown => {
                info!(%prefix, "litebucket replicate received termination signal; stopping child & running final WAL drain");
                let code = if let Some(ref mut c) = child {
                    terminate_gracefully(c, Duration::from_secs(25)).await;
                    c.try_wait().ok().flatten().map(exit_status_to_code).unwrap_or(0)
                } else {
                    0
                };
                let final_pass = run_single_pass.clone();
                match tokio::task::spawn_blocking(move || final_pass(false)).await {
                    Ok(Ok(_)) => info!(%prefix, "final WAL drain to S3/R2 completed cleanly"),
                    Ok(Err(e)) => error!(%prefix, error = %e, "final WAL drain error"),
                    Err(e) => error!(%prefix, error = %e, "final WAL drain task panicked"),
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
                info!(%prefix, exit_code = code, "supervised process exited; running final WAL drain");
                let final_pass = run_single_pass.clone();
                if let Ok(Err(e)) = tokio::task::spawn_blocking(move || final_pass(false)).await {
                    error!(%prefix, error = %e, "final WAL drain error");
                }
                break code;
            }
            _ = ticker.tick() => {
                let pass = run_single_pass.clone();
                match tokio::task::spawn_blocking(move || pass(false)).await? {
                    Ok(_) => {}
                    Err(VfsError::Fenced) => {
                        error!(
                            %prefix,
                            "SPLIT-BRAIN FENCED (412 Precondition Failed): another host advanced this prefix's LTX txid; terminating supervised process"
                        );
                        if let Some(ref mut c) = child {
                            terminate_gracefully(c, Duration::from_secs(10)).await;
                        }
                        break 1;
                    }
                    Err(e) => {
                        warn!(%prefix, error = %e, "WAL replication pass failed; will retry");
                    }
                }
            }
        }
    };
    Ok(exit_code)
}

/// Permanently delete every S3/R2 object under `--prefix` (snapshots, LTX history, manifest, lease)
/// for GDPR/SOC2 tenant offboarding and cryptographic shredding. Requires `--yes`.
async fn cmd_shred(args: &[String]) -> Result<u8, Box<dyn std::error::Error + Send + Sync>> {
    if !args.iter().any(|a| a == "--yes") {
        return Err("refusing to shred without --yes (usage: litebucket shred --prefix <p> --yes)".into());
    }
    let s3_cfg = S3Config::from_env()?;
    let prefix = flag_val(args, "--prefix")
        .ok_or("explicit --prefix <p> is required for `litebucket shred`")?;
    let report = tokio::task::spawn_blocking(move || -> Result<_, String> {
        let store: Arc<dyn litebucket_cas::BlockingObjectStore> =
            Arc::new(BlockingS3Client::new(s3_cfg).map_err(|e| e.to_string())?);
        shred_prefix_with_store(store, &prefix).map_err(|e| e.to_string())
    })
    .await??;
    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(if report.remaining_objects == 0 { 0 } else { 1 })
}

/// Standalone Prometheus `/metrics` & `/healthz` HTTP sidecar exporting bucket-level LiteBucket health.
async fn cmd_serve_metrics(args: &[String]) -> Result<u8, Box<dyn std::error::Error + Send + Sync>> {
    use axum::{Router, routing::get};

    let s3_cfg = Arc::new(S3Config::from_env()?);
    let prefix = Arc::new(default_prefix(args));
    let listen = flag_val(args, "--listen").unwrap_or_else(|| "0.0.0.0:9090".into());

    let app = Router::new()
        .route("/healthz", get(|| async { "ok\n" }))
        .route(
            "/metrics",
            get({
                let s3_cfg = Arc::clone(&s3_cfg);
                let prefix = Arc::clone(&prefix);
                move || {
                    let s3_cfg = Arc::clone(&s3_cfg);
                    let prefix = Arc::clone(&prefix);
                    async move {
                        let res = tokio::task::spawn_blocking(move || -> Result<String, String> {
                            let client =
                                Arc::new(BlockingS3Client::new((*s3_cfg).clone()).map_err(|e| e.to_string())?);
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
                            Ok(Ok(body)) => (axum::http::StatusCode::OK, body),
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

/// Dedicated off-box compactor & PITR retention enforcer (ideal for multi-GB DBs so web pods
/// never spend CPU compacting chunks).
async fn cmd_watch_compact(args: &[String]) -> Result<u8, Box<dyn std::error::Error + Send + Sync>> {
    let s3_cfg = S3Config::from_env()?;
    let prefix = default_prefix(args);
    let interval_s: u64 = flag_val(args, "--interval-s")
        .and_then(|s| s.parse().ok())
        .unwrap_or(300);
    let min_lag: usize = flag_val(args, "--min-lag")
        .and_then(|s| s.parse().ok())
        .unwrap_or(32);
    let retain_txids: u64 = flag_val(args, "--retain")
        .and_then(|s| s.parse().ok())
        .unwrap_or(32);
    let retain_hours: u64 = flag_val(args, "--retain-hours")
        .or_else(|| std::env::var("LITEBUCKET_RETAIN_HOURS").ok())
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let once = args.iter().any(|a| a == "--once");

    loop {
        let cfg = s3_cfg.clone();
        let p = prefix.clone();
        let res = tokio::task::spawn_blocking(move || -> Result<Option<serde_json::Value>, String> {
            let store: Arc<dyn litebucket_cas::BlockingObjectStore> =
                Arc::new(BlockingS3Client::new(cfg.clone()).map_err(|e| e.to_string())?);
            let info = inspect_prefix_with_store(Arc::clone(&store), &p)
                .map_err(|e| e.to_string())?;
            if info.uncompacted_ltx_count < min_lag && !once {
                return Ok(None);
            }
            let enc = EncryptionKey::from_env()?;
            let mut opts = S3VfsOptions::new(&p);
            opts.retain_txids = retain_txids;
            opts.retain_duration_secs = retain_hours.saturating_mul(3_600);
            opts.encryption_key = enc;
            let db = S3SqliteDb::open_with_store(store, opts).map_err(|e| e.to_string())?;
            let rep = db.compact_and_gc().map_err(|e| e.to_string())?;
            Ok(Some(serde_json::to_value(rep).unwrap()))
        })
        .await??;

        if let Some(val) = res {
            println!("{}", serde_json::to_string(&val)?);
        }
        if once {
            return Ok(0);
        }
        tokio::time::sleep(Duration::from_secs(interval_s)).await;
    }
}
