use std::time::Instant;

use litebucket_cas::S3Config;
use litebucket_vfs::{S3SqliteDb, S3VfsOptions, VfsError};

fn usage() -> ! {
    eprintln!(
        "Usage: tier2-cli <command> <prefix> [args...]
Commands:
  seed <prefix> <rows>              Create table + insert <rows> large rows (multi-MB DB)
  write-and-kill <prefix> <marker>  Commit marker synchronously, print COMMITTED, wait for SIGKILL
  verify <prefix>                   Cold-boot verify integrity_check + count + latest marker
  zombie-proof <prefix>             Prove zombie writer at stale txid is fenced by S3 412 If-None-Match
  lazy-read-proof <prefix> <id>     Cold-boot single PK lookup & prove tiny Range bytes downloaded
  pitr-compact-proof <prefix>       Prove time-travel read at historical txid + snapshot compaction
  group-commit-bench <prefix> <n>   Compare N individual commits vs 1 group-committed batch"
    );
    std::process::exit(2);
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "warn,tier2_vfs=info".into()),
        )
        .init();

    let args: Vec<String> = std::env::args().collect();
    if args.len() < 3 {
        usage();
    }
    let cmd = args[1].as_str();
    let prefix = args[2].clone();
    let s3 = S3Config::from_env()?;

    match cmd {
        "seed" => {
            let rows: usize = args.get(3).and_then(|s| s.parse().ok()).unwrap_or(500);
            let db = S3SqliteDb::open(s3, S3VfsOptions::new(&prefix))?;
            let t0 = Instant::now();
            db.conn().execute_batch(
                "CREATE TABLE IF NOT EXISTS records (
                    id INTEGER PRIMARY KEY,
                    marker TEXT NOT NULL,
                    payload TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_records_marker ON records(marker);",
            )?;
            let txid_after_schema = db.current_txid();

            // Insert rows in a transaction (creates multi-MB database with ~4 KB payload/row)
            let payload = "X".repeat(3500);
            db.conn().execute_batch("BEGIN IMMEDIATE")?;
            {
                let mut stmt = db
                    .conn()
                    .prepare("INSERT INTO records (id, marker, payload) VALUES (?1, ?2, ?3)")?;
                for i in 1..=rows {
                    stmt.execute((i as i64, format!("row-{i}"), &payload))?;
                }
            }
            db.conn().execute_batch("COMMIT")?;
            let stats = db.stats();
            println!(
                "{}",
                serde_json::json!({
                    "ok": true,
                    "rows": rows,
                    "txid_after_schema": txid_after_schema,
                    "current_txid": stats.current_txid,
                    "db_logical_bytes": stats.db_logical_bytes,
                    "commit_pages": stats.commit_pages,
                    "elapsed_ms": t0.elapsed().as_millis(),
                    "bytes_uploaded": stats.s3.bytes_uploaded,
                })
            );
        }

        "write-and-kill" => {
            let marker = args.get(3).cloned().unwrap_or_else(|| "pre-sigkill".into());
            let db = S3SqliteDb::open(s3, S3VfsOptions::new(&prefix))?;
            let next_id: i64 = db
                .conn()
                .query_row("SELECT COALESCE(MAX(id), 0) + 1 FROM records", [], |r| r.get(0))?;
            let t0 = Instant::now();
            db.conn().execute(
                "INSERT INTO records (id, marker, payload) VALUES (?1, ?2, ?3)",
                (next_id, &marker, "zero-rpo-payload"),
            )?;
            // The moment execute() returns, S3 PUT If-None-Match: * has ALREADY succeeded!
            println!(
                "COMMITTED id={} marker={} txid={} commit_ms={}",
                next_id,
                marker,
                db.current_txid(),
                t0.elapsed().as_millis()
            );
            // Flush stdout and sit idle so parent script can immediately SIGKILL us!
            use std::io::Write;
            std::io::stdout().flush()?;
            std::thread::sleep(std::time::Duration::from_secs(60));
        }

        "verify" => {
            let db = S3SqliteDb::open(s3, S3VfsOptions::new(&prefix))?;
            let integrity: String =
                db.conn()
                    .query_row("PRAGMA integrity_check;", [], |r| r.get(0))?;
            let count: i64 =
                db.conn()
                    .query_row("SELECT COUNT(*) FROM records", [], |r| r.get(0))?;
            let latest: String = db.conn().query_row(
                "SELECT marker FROM records ORDER BY id DESC LIMIT 1",
                [],
                |r| r.get(0),
            )?;
            let stats = db.stats();
            println!(
                "{}",
                serde_json::json!({
                    "integrity_check": integrity,
                    "count": count,
                    "latest_marker": latest,
                    "current_txid": stats.current_txid,
                    "db_logical_bytes": stats.db_logical_bytes,
                })
            );
        }

        "zombie-proof" => {
            // Open two independent ephemeral handles at the SAME txid (simulating Container A frozen while Container B promotes)
            let writer_a_zombie = S3SqliteDb::open(s3.clone(), S3VfsOptions::new(&prefix))?;
            let writer_b_new = S3SqliteDb::open(s3.clone(), S3VfsOptions::new(&prefix))?;
            let shared_txid = writer_a_zombie.current_txid();
            assert_eq!(shared_txid, writer_b_new.current_txid());

            // Writer B legitimately advances txid -> shared_txid + 1
            let next_id: i64 = writer_b_new
                .conn()
                .query_row("SELECT COALESCE(MAX(id), 0) + 1 FROM records", [], |r| r.get(0))?;
            writer_b_new.conn().execute(
                "INSERT INTO records (id, marker, payload) VALUES (?1, 'legit-writer-b', 'ok')",
                [next_id],
            )?;
            let new_txid = writer_b_new.current_txid();

            // Now Zombie Writer A (still believing head == shared_txid) tries to commit!
            let zombie_res = writer_a_zombie.conn().execute(
                "INSERT INTO records (id, marker, payload) VALUES (?1, 'ZOMBIE-CORRUPTION', 'bad')",
                [next_id + 1000],
            );
            let fenced = zombie_res.is_err() && writer_a_zombie.was_fenced();
            let stats_a = writer_a_zombie.stats();

            // Verify fresh cold reader sees Writer B's row, NEVER Zombie A's row, and integrity_check == ok
            let verifier = S3SqliteDb::open(s3, S3VfsOptions::new(&prefix))?;
            let integrity: String =
                verifier
                    .conn()
                    .query_row("PRAGMA integrity_check;", [], |r| r.get(0))?;
            let zombie_rows: i64 = verifier.conn().query_row(
                "SELECT COUNT(*) FROM records WHERE marker = 'ZOMBIE-CORRUPTION'",
                [],
                |r| r.get(0),
            )?;
            let legit_rows: i64 = verifier.conn().query_row(
                "SELECT COUNT(*) FROM records WHERE marker = 'legit-writer-b'",
                [],
                |r| r.get(0),
            )?;

            println!(
                "{}",
                serde_json::json!({
                    "shared_txid": shared_txid,
                    "writer_b_txid": new_txid,
                    "zombie_blocked": fenced,
                    "zombie_error": zombie_res.err().map(|e| e.to_string()),
                    "s3_412_count": stats_a.s3.precondition_failures,
                    "fenced_events": stats_a.fenced_events,
                    "zombie_rows_in_db": zombie_rows,
                    "legit_rows_in_db": legit_rows,
                    "integrity_check": integrity,
                })
            );
            if !fenced || zombie_rows != 0 || legit_rows != 1 || integrity != "ok" {
                std::process::exit(1);
            }
        }

        "lazy-read-proof" => {
            let target_id: i64 = args.get(3).and_then(|s| s.parse().ok()).unwrap_or(250);
            let t0 = Instant::now();
            // Brand-new cold reader on an empty ephemeral container!
            let db = S3SqliteDb::open(s3, S3VfsOptions::new(&prefix))?;
            let boot_ms = t0.elapsed().as_millis();
            let marker: String = db.conn().query_row(
                "SELECT marker FROM records WHERE id = ?1",
                [target_id],
                |r| r.get(0),
            )?;
            let total_ms = t0.elapsed().as_millis();
            let stats = db.stats();
            let pct_downloaded = if stats.db_logical_bytes > 0 {
                (stats.s3.bytes_downloaded as f64 / stats.db_logical_bytes as f64) * 100.0
            } else {
                0.0
            };
            println!(
                "{}",
                serde_json::json!({
                    "target_id": target_id,
                    "marker": marker,
                    "cold_boot_ms": boot_ms,
                    "total_query_ms": total_ms,
                    "db_logical_bytes": stats.db_logical_bytes,
                    "bytes_downloaded": stats.s3.bytes_downloaded,
                    "percent_of_db_downloaded": (pct_downloaded * 100.0).round() / 100.0,
                    "range_requests": stats.s3.range_requests,
                    "cached_pages": stats.cached_pages,
                    "cache_hits": stats.cache_hits,
                    "cache_misses": stats.cache_misses,
                })
            );
            // Verify we downloaded far less than the full DB!
            if stats.s3.bytes_downloaded >= stats.db_logical_bytes / 2 {
                eprintln!("ERROR: lazy reader downloaded too much of the DB!");
                std::process::exit(1);
            }
        }

        "pitr-compact-proof" => {
            // 1. Read current head & pick an earlier txid
            let head_db = S3SqliteDb::open(s3.clone(), S3VfsOptions::new(&prefix))?;
            let head_txid = head_db.current_txid();
            let head_count: i64 =
                head_db
                    .conn()
                    .query_row("SELECT COUNT(*) FROM records", [], |r| r.get(0))?;

            // Insert 2 more mutations so we have distinct historical txids
            head_db.conn().execute(
                "INSERT INTO records (id, marker, payload) VALUES (900001, 'pitr-step-1', 'v1')",
                [],
            )?;
            let txid_step1 = head_db.current_txid();
            head_db.conn().execute(
                "DELETE FROM records WHERE id = 900001",
                [],
            )?;
            let txid_after_delete = head_db.current_txid();

            // 2. Time-travel read pinned to `txid_step1` (BEFORE the accidental DELETE!)
            let mut pitr_opts = S3VfsOptions::new(&prefix);
            pitr_opts.pin_txid = Some(txid_step1);
            let pitr_db = S3SqliteDb::open(s3.clone(), pitr_opts)?;
            let recovered_marker: String = pitr_db.conn().query_row(
                "SELECT marker FROM records WHERE id = 900001",
                [],
                |r| r.get(0),
            )?;
            let head_sees_deleted: i64 = head_db.conn().query_row(
                "SELECT COUNT(*) FROM records WHERE id = 900001",
                [],
                |r| r.get(0),
            )?;

            // 3. Compact full LTX chain into a single snapshot + manifest
            let manifest = head_db.compact()?;

            // 4. Cold-boot a fresh reader using the compacted snapshot & run integrity_check + lazy query
            let post_compact = S3SqliteDb::open(s3, S3VfsOptions::new(&prefix))?;
            let post_stats_before = post_compact.stats();
            let post_count: i64 =
                post_compact
                    .conn()
                    .query_row("SELECT COUNT(*) FROM records", [], |r| r.get(0))?;
            let post_integrity: String =
                post_compact
                    .conn()
                    .query_row("PRAGMA integrity_check;", [], |r| r.get(0))?;

            println!(
                "{}",
                serde_json::json!({
                    "initial_head_txid": head_txid,
                    "txid_step1": txid_step1,
                    "txid_after_delete": txid_after_delete,
                    "pitr_recovered_marker": recovered_marker,
                    "head_sees_deleted_count": head_sees_deleted,
                    "compacted_snapshot_txid": manifest.snapshot_txid,
                    "compacted_snapshot_pages": manifest.commit_pages,
                    "cold_boot_bytes_from_snapshot_index": post_stats_before.s3.bytes_downloaded,
                    "post_compact_count": post_count,
                    "expected_count": head_count,
                    "post_compact_integrity": post_integrity,
                })
            );
            if recovered_marker != "pitr-step-1"
                || head_sees_deleted != 0
                || post_count != head_count
                || post_integrity != "ok"
            {
                std::process::exit(1);
            }
        }

        "group-commit-bench" => {
            let n: usize = args.get(3).and_then(|s| s.parse().ok()).unwrap_or(25);
            let mut db = S3SqliteDb::open(s3, S3VfsOptions::new(&prefix))?;
            db.conn().execute_batch(
                "CREATE TABLE IF NOT EXISTS bench (id INTEGER PRIMARY KEY AUTOINCREMENT, v TEXT);",
            )?;
            db.reset_s3_metrics();

            // Individual commits (N separate S3 If-None-Match PUTs)
            let t1 = Instant::now();
            for i in 0..n {
                db.write_with_retry(2, |c| {
                    c.execute("INSERT INTO bench (v) VALUES (?1)", [format!("solo-{i}")])?;
                    Ok(())
                })?;
            }
            let solo_ms = t1.elapsed().as_millis();
            let solo_puts = db.stats().s3.put_requests;

            db.reset_s3_metrics();
            // Group commit (N writes batched into 1 SQLite txn -> 1 S3 If-None-Match PUT!)
            let t2 = Instant::now();
            db.write_with_retry(2, |c| {
                let mut stmt = c.prepare("INSERT INTO bench (v) VALUES (?1)")?;
                for i in 0..n {
                    stmt.execute([format!("batch-{i}")])?;
                }
                Ok(())
            })?;
            let batch_ms = t2.elapsed().as_millis();
            let batch_puts = db.stats().s3.put_requests;
            println!(
                "{}",
                serde_json::json!({
                    "writes": n,
                    "individual_ms": solo_ms,
                    "individual_s3_puts": solo_puts,
                    "group_commit_ms": batch_ms,
                    "group_commit_s3_puts": batch_puts,
                })
            );
        }

        _ => {
            let _: Result<(), VfsError> = Ok(());
            usage();
        }
    }

    Ok(())
}
