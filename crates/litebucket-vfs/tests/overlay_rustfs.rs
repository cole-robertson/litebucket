//! Run with scripts/test-overlay-rustfs.sh. Uses an isolated real S3-compatible server.
use litebucket_cas::{BlockingObjectStore, BlockingS3Client, S3Config};
use litebucket_vfs::{
    OverlayOptions, OverlaySession, S3SqliteDb, S3VfsOptions, apply_overlay_changeset_with_store,
    diff_overlay, freeze_overlay, push_sqlite_file_with_store, rusqlite::Connection,
};
use std::{fs, sync::Arc, time::Instant};

#[test]
#[ignore = "requires a disposable RustFS instance"]
fn overlay_rustfs() {
    assert_eq!(std::env::var("LITEBUCKET_RUSTFS_PROOF").as_deref(), Ok("1"));
    let cfg = S3Config::from_env().unwrap();
    assert_eq!(cfg.endpoint.trim_end_matches('/'), "http://127.0.0.1:18991");
    let s = Arc::new(BlockingS3Client::new(cfg).unwrap());
    s.ensure_bucket().unwrap();
    let dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
    fs::create_dir(&dir).unwrap();
    let source = dir.join("seed.db");
    Connection::open(&source)
        .unwrap()
        .execute_batch(
            "
        CREATE TABLE items(id INTEGER PRIMARY KEY, value INTEGER);
        WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<20000)
          INSERT INTO items SELECT x,x FROM n;
        CREATE TABLE payload(id INTEGER PRIMARY KEY,data BLOB);
        INSERT INTO payload SELECT id,zeroblob(3000) FROM items;",
        )
        .unwrap();
    push_sqlite_file_with_store(s.clone(), "prod/db", &source, false).unwrap();
    let size = source.metadata().unwrap().len();
    let opts = OverlayOptions {
        source: "litebucket://prod/db".into(),
        ..Default::default()
    };
    let create = |id| {
        OverlaySession::create_with_store(
            dir.join(format!("{id}.lbo")),
            opts.clone(),
            s.clone(),
            None,
        )
        .unwrap()
    };
    let start = Instant::now();
    let first = create(0);
    let cold = start.elapsed();
    s.reset_metrics();
    std::thread::scope(|scope| {
        for id in 1..=4 {
            let create = &create;
            scope.spawn(move || {
                let db = create(id);
                let sql = format!("BEGIN; ALTER TABLE items ADD COLUMN agent INT; UPDATE items SET agent={id} WHERE id=1; COMMIT");
                db.conn().execute_batch(&sql).unwrap();
                assert_eq!(db.conn().query_row("SELECT agent FROM items WHERE id=1",[],|r|r.get::<_,i64>(0)).unwrap(),id);
            });
        }
    });
    let write = |conn: &Connection| {
        conn.execute_batch("UPDATE items SET value=-value WHERE id IN(1,10000,20000)")
            .unwrap()
    };
    write(first.conn());
    let start = Instant::now();
    let diff = diff_overlay(&first).unwrap();
    let elapsed = start.elapsed();
    assert_eq!(diff.logical.tables_skipped, 1);
    assert_eq!(diff.logical.row_diffs[0].modified, 3);
    let misses = s.metrics_snapshot();
    assert_eq!((misses.put_requests, misses.delete_requests), (0, 0));
    assert!(misses.bytes_downloaded < size / 5);
    let path = dir.join("0.lbo");
    drop(first);
    let mut store = OverlaySession::store(&path).unwrap();
    let bytes = store.file_size().unwrap();
    assert!(bytes < 64 * 1024);
    let start = Instant::now();
    store.checkpoint("stable").unwrap();
    let checkpoint = start.elapsed();
    store.reset().unwrap();
    let start = Instant::now();
    store.rewind("stable").unwrap();
    let rewind = start.elapsed();
    let mut timings = [Vec::new(), Vec::new(), Vec::new()];
    for i in 0..30 {
        let name = format!("sample-{i}");
        let start = Instant::now();
        store.checkpoint(&name).unwrap();
        timings[0].push(start.elapsed());
        let start = Instant::now();
        store.reset().unwrap();
        timings[1].push(start.elapsed());
        let start = Instant::now();
        store.rewind(&name).unwrap();
        timings[2].push(start.elapsed());
    }
    for (mut samples, label) in timings.into_iter().zip(["checkpoint", "reset", "rewind"]) {
        samples.sort();
        eprintln!("{label} n=30 p50={:?} p95={:?}", samples[14], samples[28]);
    }
    drop(store);
    let db = OverlaySession::open_with_store(&path, s.clone(), None).unwrap();
    s.reset_metrics();
    db.push_with_store(s.clone(), "previews/review", 3600)
        .unwrap();
    let upload = s.metrics_snapshot().bytes_uploaded;
    assert!(upload < 256 * 1024);
    let preview =
        S3SqliteDb::open_with_store(s.clone(), S3VfsOptions::new("previews/review")).unwrap();
    assert_eq!(
        preview
            .conn()
            .query_row(
                "SELECT sum(value) FROM items WHERE id IN(1,10000,20000)",
                [],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
        -30001
    );
    let prod = S3SqliteDb::open_with_store(s.clone(), S3VfsOptions::new("prod/db")).unwrap();
    write(prod.conn());
    let t2 = prod.current_txid();
    let historical = create(5);
    assert_eq!(historical.header().base_txid, t2);
    let at = litebucket_vfs::list_ltx_history_with_store(s.clone(), "prod/db")
        .unwrap()
        .into_iter()
        .find(|e| e.txid == t2)
        .unwrap()
        .timestamp_ms;
    prod.conn()
        .execute_batch("UPDATE items SET value=999 WHERE id=1")
        .unwrap();
    let before_bug = OverlaySession::create_with_store(
        dir.join("before.lbo"),
        OverlayOptions {
            at: Some(at.to_string()),
            ..opts.clone()
        },
        s.clone(),
        None,
    )
    .unwrap();
    assert_eq!(before_bug.header().base_txid, t2);
    assert_eq!(
        before_bug
            .conn()
            .query_row("SELECT value FROM items WHERE id=1", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        -1
    );
    before_bug
        .conn()
        .execute_batch("UPDATE items SET value=42 WHERE id=1")
        .unwrap();
    before_bug
        .push_with_store(s.clone(), "previews/historical", 3600)
        .unwrap();
    let replay =
        S3SqliteDb::open_with_store(s.clone(), S3VfsOptions::new("previews/historical")).unwrap();
    assert_eq!(
        replay
            .conn()
            .query_row(
                "SELECT sum(value) FROM items WHERE id IN (1,10000,20000)",
                [],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
        -29958
    );
    prod.compact_and_gc().unwrap();
    let fresh =
        S3SqliteDb::open_with_store(s.clone(), S3VfsOptions::new("previews/review")).unwrap();
    assert_eq!(
        fresh
            .conn()
            .query_row("SELECT length(data) FROM payload WHERE id=20000", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        3000
    );
    eprintln!(
        "RustFS: base={size}B cold_mount={cold:?} overlay={bytes}B checkpoint={checkpoint:?} rewind={rewind:?} diff={elapsed:?} upload={upload}B four_writers_download={}B",
        misses.bytes_downloaded
    );
    drop((preview, fresh, replay));
    let result = litebucket_vfs::ops::gc_expired_branches_with_store(
        s.clone(),
        Some("prod/db"),
        Some(i64::MAX),
        false,
    )
    .unwrap();
    assert_eq!(result.reaped_prefixes.len(), 2);
    assert!(s.list_prefix("previews/").unwrap().is_empty());
    assert!(
        s.list_prefix("_litebucket_overlay_pins/")
            .unwrap()
            .is_empty()
    );
    fs::remove_dir_all(dir).unwrap();
}

#[test]
#[ignore = "requires a disposable RustFS instance via scripts/bench-overlay-scale-rustfs.sh"]
fn overlay_scale_rustfs() {
    assert_eq!(std::env::var("LITEBUCKET_RUSTFS_SCALE").as_deref(), Ok("1"));
    let scale_gb: u64 = std::env::var("LITEBUCKET_SCALE_GB")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(2)
        .max(1);
    let cfg = S3Config::from_env().unwrap();
    assert_eq!(cfg.endpoint.trim_end_matches('/'), "http://127.0.0.1:18993");
    let s = Arc::new(BlockingS3Client::new(cfg).unwrap());
    s.ensure_bucket().unwrap();

    let dir = std::env::temp_dir().join(format!("lb-scale-{}", uuid::Uuid::new_v4()));
    fs::create_dir_all(&dir).unwrap();
    let source = dir.join(format!("seed-{scale_gb}gb.db"));

    // 1. Generate a real multi-GB SQLite database:
    //    - `records`: 200k indexed rows (~330 MB) where we mutate 3 rows to prove
    //      B-tree leaf rowid narrowing avoids scanning even the modified large table.
    //    - `archive_blobs`: fills the remaining GBs across 128-320+ 16 MB chunks.
    let gen_start = Instant::now();
    let conn = Connection::open(&source).unwrap();
    conn.execute_batch(
        "PRAGMA page_size = 4096;
         PRAGMA journal_mode = OFF;
         PRAGMA synchronous = OFF;
         PRAGMA cache_size = -131072;
         CREATE TABLE records(
           id INTEGER PRIMARY KEY,
           account_id INTEGER NOT NULL,
           status TEXT NOT NULL,
           amount INTEGER NOT NULL,
           note TEXT NOT NULL
         );
         CREATE TABLE archive_blobs(
           id INTEGER PRIMARY KEY,
           payload BLOB NOT NULL
         );",
    )
    .unwrap();

    let note_pad = "x".repeat(1450);
    conn.execute_batch("BEGIN").unwrap();
    {
        let mut stmt = conn
            .prepare_cached(
                "INSERT INTO records(id, account_id, status, amount, note) VALUES (?1, ?2, 'open', ?3, ?4)",
            )
            .unwrap();
        for id in 1_i64..=200_000 {
            stmt.execute(rusqlite::params![id, id % 1000, id * 10, &note_pad])
                .unwrap();
        }
    }
    conn.execute_batch("CREATE INDEX idx_records_account ON records(account_id); COMMIT;")
        .unwrap();

    let current_size = source.metadata().unwrap().len();
    let target_bytes = scale_gb * 1024 * 1024 * 1024;
    let remaining = target_bytes.saturating_sub(current_size);
    let blob_size: usize = 15_000;
    // Each 15 KB blob occupies ~4 4096-byte pages (~16,384 B) including B-tree overhead.
    let blob_rows = (remaining / 16_000).max(1) as i64;
    conn.execute_batch("BEGIN").unwrap();
    {
        let mut stmt = conn
            .prepare_cached("INSERT INTO archive_blobs(id, payload) VALUES (?1, zeroblob(?2))")
            .unwrap();
        for id in 1_i64..=blob_rows {
            stmt.execute(rusqlite::params![id, blob_size as i64])
                .unwrap();
        }
    }
    conn.execute_batch("COMMIT").unwrap();
    drop(conn);
    let gen_elapsed = gen_start.elapsed();
    let db_size = source.metadata().unwrap().len();
    assert!(
        db_size >= target_bytes * 9 / 10,
        "expected >= ~{scale_gb} GB DB, got {db_size} bytes"
    );

    // 2. Push the multi-GB DB to RustFS.
    let push_start = Instant::now();
    push_sqlite_file_with_store(s.clone(), "prod/scale", &source, false).unwrap();
    let push_elapsed = push_start.elapsed();
    // Free local seed file immediately so disk usage stays lean.
    fs::remove_file(&source).unwrap();

    let chunk_count = s
        .list_prefix("prod/scale/snapshots/")
        .unwrap()
        .into_iter()
        .filter(|obj| obj.key.ends_with(".ltx"))
        .count();
    assert!(
        chunk_count >= 60,
        "expected multi-chunk (>=60) 16 MB storage, got {chunk_count}"
    );

    let opts = OverlayOptions {
        source: "litebucket://prod/scale".into(),
        ..Default::default()
    };

    // 3. Cold mount + first indexed point query.
    s.reset_metrics();
    let mount_start = Instant::now();
    let first = OverlaySession::create_with_store(dir.join("wt0.lbo"), opts.clone(), s.clone(), None)
        .unwrap();
    let cold_mount = mount_start.elapsed();
    let mount_metrics = s.metrics_snapshot();

    let query_start = Instant::now();
    let (amt, status): (i64, String) = first
        .conn()
        .query_row(
            "SELECT amount, status FROM records WHERE id = 150000",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    let first_query = query_start.elapsed();
    assert_eq!(amt, 1_500_000);
    assert_eq!(status, "open");
    let query_metrics = s.metrics_snapshot();

    // 4. Mutate 3 rows inside the ~330 MB indexed `records` table.
    s.reset_metrics();
    let write_start = Instant::now();
    first
        .conn()
        .execute_batch("UPDATE records SET amount = amount + 50 WHERE id IN (1, 100000, 200000)")
        .unwrap();
    let write_elapsed = write_start.elapsed();
    let write_metrics = s.metrics_snapshot();
    assert_eq!(
        (write_metrics.put_requests, write_metrics.delete_requests),
        (0, 0),
        "overlay writes must never issue PUT/DELETE to prod bucket"
    );

    // 5. Measure O(dirty) diff inside the 330 MB table of the multi-GB DB.
    s.reset_metrics();
    let diff_start = Instant::now();
    let diff = diff_overlay(&first).unwrap();
    let diff_elapsed = diff_start.elapsed();
    let diff_metrics = s.metrics_snapshot();
    assert_eq!(diff.logical.tables_skipped, 1);
    assert_eq!(diff.logical.row_diffs.len(), 1);
    assert_eq!(diff.logical.row_diffs[0].table, "records");
    assert_eq!(diff.logical.row_diffs[0].modified, 3);
    assert_eq!(
        (diff_metrics.put_requests, diff_metrics.delete_requests),
        (0, 0)
    );
    // Must stay far below scanning even the 330 MB modified table (let alone the multi-GB DB).
    assert!(
        diff_metrics.bytes_downloaded < 16 * 1024 * 1024,
        "O(dirty) diff downloaded too much: {} bytes on {db_size}-byte DB",
        diff_metrics.bytes_downloaded
    );

    // 6. Freeze changeset, advance live prod concurrently on a disjoint column, and 3-way merge.
    let freeze_start = Instant::now();
    let artifact = freeze_overlay(
        &first,
        &["SELECT count(*) FROM records WHERE amount < 0".into()],
    )
    .unwrap();
    let freeze_elapsed = freeze_start.elapsed();
    assert!(artifact.is_clean());

    // Measure overlay file size & checkpoint/rewind on multi-GB DB.
    let wt0_path = dir.join("wt0.lbo");
    let wt0_bytes = fs::metadata(&wt0_path).unwrap().len();
    assert!(
        wt0_bytes < 128 * 1024,
        "overlay file should stay KB-scale on {scale_gb} GB DB, got {wt0_bytes} bytes"
    );

    // 7. Delta-only push-overlay preview upload.
    s.reset_metrics();
    let preview_start = Instant::now();
    first
        .push_with_store(s.clone(), "previews/scale-pr", 3600)
        .unwrap();
    let preview_elapsed = preview_start.elapsed();
    let preview_upload = s.metrics_snapshot().bytes_uploaded;
    assert!(
        preview_upload < 256 * 1024,
        "preview upload should be KB-scale, got {preview_upload} bytes"
    );
    drop(first);

    // Verify checkpoint/reset/rewind latency on the multi-GB overlay file.
    let mut store = OverlaySession::store(&wt0_path).unwrap();
    let cp_start = Instant::now();
    store.checkpoint("pre-apply").unwrap();
    let checkpoint_elapsed = cp_start.elapsed();
    store.reset().unwrap();
    let rw_start = Instant::now();
    store.rewind("pre-apply").unwrap();
    let rewind_elapsed = rw_start.elapsed();
    drop(store);

    // Verify preview sees both modified row and untouched tail of multi-GB archive_blobs.
    let preview =
        S3SqliteDb::open_with_store(s.clone(), S3VfsOptions::new("previews/scale-pr")).unwrap();
    assert_eq!(
        preview
            .conn()
            .query_row("SELECT amount FROM records WHERE id = 100000", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        1_000_050
    );
    assert_eq!(
        preview
            .conn()
            .query_row(
                "SELECT length(payload) FROM archive_blobs WHERE id = ?1",
                [blob_rows],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
        blob_size as i64
    );
    drop(preview);

    // 8. Concurrent 4-worktree cold-page eviction stress under tight 16 MB shared L2 disk cache.
    s.reset_metrics();
    let stress_start = Instant::now();
    std::thread::scope(|scope| {
        for worker_id in 1_i64..=4 {
            let dir = &dir;
            let opts = &opts;
            let s = &s;
            scope.spawn(move || {
                let db = OverlaySession::create_with_store(
                    dir.join(format!("wt-evict-{worker_id}.lbo")),
                    opts.clone(),
                    s.clone(),
                    None,
                )
                .unwrap();
                // Touch cold archive blobs spread across the full multi-GB range to force
                // aggressive eviction in the 16 MB shared L2 cache.
                let stride = (blob_rows / 400).max(1);
                for step in 0..400_i64 {
                    let target = ((step * stride + worker_id * 17) % blob_rows) + 1;
                    let len: i64 = db
                        .conn()
                        .query_row(
                            "SELECT length(payload) FROM archive_blobs WHERE id = ?1",
                            [target],
                            |r| r.get(0),
                        )
                        .unwrap();
                    assert_eq!(len, blob_size as i64);
                }
                // Write worker-specific state to verify total isolation during L2 churn.
                db.conn()
                    .execute(
                        "UPDATE records SET status = ?1 WHERE id = ?2",
                        rusqlite::params![format!("wt-{worker_id}"), worker_id],
                    )
                    .unwrap();
                let got: String = db
                    .conn()
                    .query_row(
                        "SELECT status FROM records WHERE id = ?1",
                        [worker_id],
                        |r| r.get(0),
                    )
                    .unwrap();
                assert_eq!(got, format!("wt-{worker_id}"));
            });
        }
    });
    let stress_elapsed = stress_start.elapsed();
    let stress_metrics = s.metrics_snapshot();
    assert_eq!(
        (stress_metrics.put_requests, stress_metrics.delete_requests),
        (0, 0),
        "4 concurrent worktrees under L2 eviction must issue 0 PUT/DELETE to prod"
    );

    // 9. Advance live prod concurrently on a disjoint column (`status`) and 3-way merge changeset!
    {
        let prod = S3SqliteDb::open_with_store(s.clone(), S3VfsOptions::new("prod/scale")).unwrap();
        prod.conn()
            .execute(
                "UPDATE records SET status = 'live-reviewed' WHERE id = 100000",
                [],
            )
            .unwrap();
    }
    let apply_start = Instant::now();
    let applied =
        apply_overlay_changeset_with_store(s.clone(), "prod/scale", None, &artifact).unwrap();
    let apply_elapsed = apply_start.elapsed();
    assert!(applied.applied);
    assert_eq!(applied.rows_updated, 3);
    assert_eq!(applied.columns_merged, 1);
    {
        let prod = S3SqliteDb::open_with_store(s.clone(), S3VfsOptions::new("prod/scale")).unwrap();
        let (st, am): (String, i64) = prod
            .conn()
            .query_row(
                "SELECT status, amount FROM records WHERE id = 100000",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(st, "live-reviewed");
        assert_eq!(am, 1_000_050);
    }

    eprintln!(
        "SCALE_BENCH_JSON={}",
        serde_json::json!({
            "scale_gb_target": scale_gb,
            "db_size_bytes": db_size,
            "chunk_count": chunk_count,
            "gen_ms": gen_elapsed.as_millis(),
            "push_ms": push_elapsed.as_millis(),
            "cold_mount_ms": cold_mount.as_secs_f64() * 1000.0,
            "cold_mount_bytes": mount_metrics.bytes_downloaded,
            "cold_mount_gets": mount_metrics.get_requests,
            "first_query_ms": first_query.as_secs_f64() * 1000.0,
            "first_query_total_bytes": query_metrics.bytes_downloaded,
            "write_3_rows_ms": write_elapsed.as_secs_f64() * 1000.0,
            "overlay_bytes": wt0_bytes,
            "diff_ms": diff_elapsed.as_secs_f64() * 1000.0,
            "diff_bytes_downloaded": diff_metrics.bytes_downloaded,
            "freeze_ms": freeze_elapsed.as_secs_f64() * 1000.0,
            "preview_push_ms": preview_elapsed.as_secs_f64() * 1000.0,
            "preview_upload_bytes": preview_upload,
            "checkpoint_ms": checkpoint_elapsed.as_secs_f64() * 1000.0,
            "rewind_ms": rewind_elapsed.as_secs_f64() * 1000.0,
            "eviction_4wt_ms": stress_elapsed.as_secs_f64() * 1000.0,
            "eviction_4wt_bytes": stress_metrics.bytes_downloaded,
            "three_way_apply_ms": apply_elapsed.as_secs_f64() * 1000.0,
        })
    );

    fs::remove_dir_all(dir).unwrap();
}
