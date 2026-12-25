//! Run with scripts/test-overlay-rustfs.sh. Uses an isolated real S3-compatible server.
use litebucket_cas::{BlockingObjectStore, BlockingS3Client, S3Config};
use litebucket_vfs::{
    OverlayOptions, OverlaySession, S3SqliteDb, S3VfsOptions, diff_overlay,
    push_sqlite_file_with_store, rusqlite::Connection,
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
