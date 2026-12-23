//! Hardcore verification suite for Storage-Independent Native Local SQLite Branching,
//! B-tree interior-spine dirty-table skipping (randomized oracle proof), concurrent WAL
//! snapshot consistency, Data PR fingerprint binding, SQL invariant validators, TTL/ancestor
//! GC protection, and live `WalReplicator` S3 coexistence (zero split-brain unification proof!).

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3MetricsSnapshot};
use litebucket_vfs::{
    LocalBranchRepo, LogicalMergeOptions, MergeConflictPolicy, MergeGranularity, S3SqliteDb,
    S3VfsOptions, WalReplicator, WalReplicatorConfig, compute_dirty_tables_from_modified_pages,
    diff_connections, diff_sqlite_file_pages, plan_three_way_merge, record_deferred_side_effect,
};
use rusqlite::{Connection, params};

fn temp_dir(tag: &str) -> std::path::PathBuf {
    let d = std::env::temp_dir().join(format!(
        "lb-local-torture-{tag}-{}",
        uuid::Uuid::new_v4().simple()
    ));
    std::fs::create_dir_all(&d).unwrap();
    d
}

/// Minimal in-memory CAS object store for proving local native branching + live `WalReplicator`
/// S3 coexistence with zero split-brain!
type StoreMap = BTreeMap<String, (Vec<u8>, String)>;

#[derive(Default)]
struct TestMemStore {
    inner: Mutex<(StoreMap, u64)>,
}

impl BlockingObjectStore for TestMemStore {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        let g = self.inner.lock().unwrap();
        let (b, e) = g
            .0
            .get(key)
            .ok_or_else(|| S3Error::NotFound(key.to_string()))?;
        Ok(ObjectData {
            body: Bytes::from(b.clone()),
            etag: e.clone(),
        })
    }
    fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
        let g = self.inner.lock().unwrap();
        let (b, _) = g
            .0
            .get(key)
            .ok_or_else(|| S3Error::NotFound(key.to_string()))?;
        let s = start as usize;
        if s >= b.len() {
            return Ok(Bytes::new());
        }
        let e = (end_inclusive as usize + 1).min(b.len());
        Ok(Bytes::from(b[s..e].to_vec()))
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        let mut g = self.inner.lock().unwrap();
        g.1 += 1;
        let etag = format!("\"e-{}\"", g.1);
        g.0.insert(key.to_string(), (body, etag.clone()));
        Ok(etag)
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        let mut g = self.inner.lock().unwrap();
        if g.0.contains_key(key) {
            return Err(S3Error::PreconditionFailed(key.to_string()));
        }
        g.1 += 1;
        let etag = format!("\"e-{}\"", g.1);
        g.0.insert(key.to_string(), (body, etag.clone()));
        Ok(etag)
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        let mut g = self.inner.lock().unwrap();
        match g.0.get(key) {
            Some((_, cur)) if cur == etag => {
                g.1 += 1;
                let next = format!("\"e-{}\"", g.1);
                g.0.insert(key.to_string(), (body, next.clone()));
                Ok(next)
            }
            _ => Err(S3Error::PreconditionFailed(key.to_string())),
        }
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.inner.lock().unwrap().0.remove(key);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        let g = self.inner.lock().unwrap();
        Ok(g.0
            .iter()
            .filter(|(k, _)| k.starts_with(prefix))
            .map(|(k, (b, e))| ListedObject {
                key: k.clone(),
                size: b.len() as u64,
                etag: e.clone(),
            })
            .collect())
    }
    fn metrics_snapshot(&self) -> S3MetricsSnapshot {
        S3MetricsSnapshot {
            bytes_downloaded: 0,
            bytes_uploaded: 0,
            get_requests: 0,
            range_requests: 0,
            put_requests: 0,
            delete_requests: 0,
            retries: 0,
            precondition_failures: 0,
        }
    }
    fn reset_metrics(&self) {}
}

#[test]
fn concurrent_wal_writers_and_long_running_readers_never_corrupt_local_snapshots() {
    let dir = temp_dir("wal-concurrency");
    let db_path = dir.join("prod.sqlite3");

    {
        let c = Connection::open(&db_path).unwrap();
        c.execute_batch(
            "PRAGMA page_size = 4096;
             PRAGMA journal_mode = WAL;
             CREATE TABLE events (id INTEGER PRIMARY KEY, worker INT NOT NULL, seq INT NOT NULL, payload TEXT NOT NULL);",
        )
        .unwrap();
    }

    let (repo, init_rep) = LocalBranchRepo::init(&db_path).unwrap();
    assert!(!init_rep.already_initialized);

    let stop = Arc::new(AtomicBool::new(false));
    let committed = Arc::new(AtomicU64::new(0));
    let mut handles = Vec::new();

    // 3 concurrent WAL writers continuously inserting multi-row atomic transactions
    for w in 0..3i64 {
        let p = db_path.clone();
        let st = Arc::clone(&stop);
        let cnt = Arc::clone(&committed);
        handles.push(std::thread::spawn(move || {
            let conn = Connection::open(&p).unwrap();
            conn.busy_timeout(Duration::from_secs(10)).unwrap();
            let mut seq = 1i64;
            while !st.load(Ordering::Relaxed) {
                let res: rusqlite::Result<()> = (|| {
                    conn.execute_batch("BEGIN IMMEDIATE;")?;
                    let base_id = w * 1_000_000 + seq * 2;
                    conn.execute(
                        "INSERT INTO events VALUES (?1, ?2, ?3, ?4)",
                        params![base_id, w, seq, format!("pair-a-{w}-{seq}")],
                    )?;
                    conn.execute(
                        "INSERT INTO events VALUES (?1, ?2, ?3, ?4)",
                        params![base_id + 1, w, seq, format!("pair-b-{w}-{seq}")],
                    )?;
                    conn.execute_batch("COMMIT;")?;
                    Ok(())
                })();
                if res.is_ok() {
                    cnt.fetch_add(1, Ordering::Relaxed);
                    seq += 1;
                } else {
                    let _ = conn.execute_batch("ROLLBACK;");
                }
            }
        }));
    }

    // 1 long-running reader holding a WAL read transaction open (forces consistent online backup!)
    {
        let p = db_path.clone();
        let st = Arc::clone(&stop);
        handles.push(std::thread::spawn(move || {
            let conn = Connection::open(&p).unwrap();
            conn.busy_timeout(Duration::from_secs(10)).unwrap();
            while !st.load(Ordering::Relaxed) {
                if conn.execute_batch("BEGIN DEFERRED;").is_ok() {
                    let _: i64 = conn
                        .query_row("SELECT COUNT(*) FROM events", [], |r| r.get(0))
                        .unwrap_or(0);
                    std::thread::sleep(Duration::from_millis(20));
                    let _ = conn.execute_batch("COMMIT;");
                }
            }
        }));
    }

    // Take 16 rapid branches while writers & long-running reader hammer WAL!
    let mut prev_min_rows = 0i64;
    for i in 0..16 {
        let bname = format!("snap-{i}");
        let br = repo.branch("main", &bname, None, Some(3600), true).unwrap();
        let bc = Connection::open(&br.path).unwrap();
        let chk: String = bc
            .query_row("PRAGMA integrity_check;", [], |r| r.get(0))
            .unwrap();
        assert_eq!(chk, "ok", "corrupt snapshot on {bname}");
        // Every committed transaction inserted EXACTLY 2 paired rows -> total rows MUST be even!
        let row_count: i64 = bc
            .query_row("SELECT COUNT(*) FROM events", [], |r| r.get(0))
            .unwrap();
        assert_eq!(
            row_count % 2,
            0,
            "torn transaction detected in snapshot {bname}: row_count={row_count}"
        );
        assert!(row_count >= prev_min_rows);
        prev_min_rows = row_count;
        drop(bc);
        repo.shred_branch(&bname).unwrap();
    }

    stop.store(true, Ordering::Relaxed);
    for h in handles {
        h.join().unwrap();
    }
    assert!(committed.load(Ordering::Relaxed) > 0);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn randomized_fuzz_oracle_proves_btree_dirty_table_skipping_never_misses_a_change() {
    let dir = temp_dir("fuzz-oracle");

    // Simple deterministic PRNG (xorshift64)
    let mut state: u64 = 0x5EED_CAFE_1234_9999;
    let mut next_u64 = || -> u64 {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };

    for seed in 0..20u64 {
        let db_path = dir.join(format!("fuzz-{seed}.sqlite3"));
        {
            let c = Connection::open(&db_path).unwrap();
            c.execute_batch(
                "PRAGMA page_size = 4096;
                 CREATE TABLE t0 (id INTEGER PRIMARY KEY, a TEXT, b INT, c BLOB);
                 CREATE TABLE t1 (k1 TEXT, k2 INT, val REAL, PRIMARY KEY (k1, k2));
                 CREATE TABLE t2 (note TEXT, score INT); -- rowid table!
                 CREATE TABLE t3 (id TEXT PRIMARY KEY, body TEXT) WITHOUT ROWID;
                 CREATE TABLE untouched_a (id INTEGER PRIMARY KEY, pad BLOB);
                 CREATE TABLE untouched_b (id INTEGER PRIMARY KEY, pad BLOB);",
            )
            .unwrap();
            for i in 1..=20i64 {
                c.execute(
                    "INSERT INTO t0 VALUES (?1, ?2, ?3, ?4)",
                    params![i, format!("a-{i}"), i * 10, vec![i as u8; 64]],
                )
                .unwrap();
                c.execute(
                    "INSERT INTO t1 VALUES (?1, ?2, ?3)",
                    params![format!("k-{i}"), i, (i as f64) * 1.5],
                )
                .unwrap();
                c.execute("INSERT INTO t2 VALUES (?1, ?2)", params![format!("n-{i}"), i])
                    .unwrap();
                c.execute(
                    "INSERT INTO t3 VALUES (?1, ?2)",
                    params![format!("w-{i:03}"), format!("body-{i}")],
                )
                .unwrap();
                c.execute(
                    "INSERT INTO untouched_a VALUES (?1, ?2)",
                    params![i, vec![0xAAu8; 512]],
                )
                .unwrap();
                c.execute(
                    "INSERT INTO untouched_b VALUES (?1, ?2)",
                    params![i, vec![0xBBu8; 512]],
                )
                .unwrap();
            }
        }

        let (repo, _) = LocalBranchRepo::init(&db_path).unwrap();
        let br = repo.branch("main", "exp", None, None, false).unwrap();

        // Apply random mutations to 1..=3 of {t0, t1, t2, t3} on BOTH main and exp, leaving untouched_a & untouched_b untouched!
        for target_is_branch in [false, true] {
            let conn = if target_is_branch {
                Connection::open(&br.path).unwrap()
            } else {
                Connection::open(&db_path).unwrap()
            };
            let ops = 3 + (next_u64() % 6);
            for _ in 0..ops {
                let tbl = next_u64() % 4;
                let id = 1 + (next_u64() % 20) as i64;
                let tag = if target_is_branch { "br" } else { "main" };
                match tbl {
                    0 => match next_u64() % 4 {
                        0 => {
                            let _ = conn.execute(
                                "UPDATE t0 SET a = ?1 WHERE id = ?2",
                                params![format!("{tag}-{}", next_u64() % 100), id],
                            );
                        }
                        1 => {
                            let _ = conn.execute(
                                "UPDATE t0 SET b = ?1 WHERE id = ?2",
                                params![(next_u64() % 500) as i64, id],
                            );
                        }
                        2 => {
                            let _ = conn.execute("DELETE FROM t0 WHERE id = ?1", params![id]);
                        }
                        _ => {
                            let nid = 100 + (next_u64() % 500) as i64;
                            let _ = conn.execute(
                                "INSERT OR IGNORE INTO t0 VALUES (?1, ?2, ?3, NULL)",
                                params![nid, format!("ins-{tag}"), nid],
                            );
                        }
                    },
                    1 => {
                        let _ = conn.execute(
                            "UPDATE t1 SET val = ?1 WHERE k1 = ?2 AND k2 = ?3",
                            params![(next_u64() % 999) as f64 / 3.0, format!("k-{id}"), id],
                        );
                    }
                    2 => {
                        let _ = conn.execute(
                            "UPDATE t2 SET score = score + 1 WHERE _rowid_ = ?1",
                            params![id],
                        );
                    }
                    _ => {
                        let _ = conn.execute(
                            "UPDATE t3 SET body = ?1 WHERE id = ?2",
                            params![format!("w-{tag}-{}", next_u64() % 50), format!("w-{id:03}")],
                        );
                    }
                }
            }
            if seed % 5 == 0 && target_is_branch {
                conn.execute_batch(
                    "CREATE TABLE extra_tbl (id INTEGER PRIMARY KEY, x TEXT);
                     INSERT INTO extra_tbl VALUES (1, 'added');",
                )
                .unwrap();
            }
        }

        // Compare B-tree dirty-page-skipped diff & merge plan against brute-force full-scan oracle!
        let fast_diff = repo.diff("main", "exp", true, true, 500).unwrap();
        assert!(
            fast_diff.tables_skipped >= 2,
            "expected untouched_a & untouched_b skipped (got {})",
            fast_diff.tables_skipped
        );

        let c_main = Connection::open(&db_path).unwrap();
        let c_exp = Connection::open(&br.path).unwrap();
        let oracle_diff =
            diff_connections(Some(&c_main), Some(&c_exp), true, true, 500, None).unwrap();
        assert_eq!(
            fast_diff.changed_tables, oracle_diff.changed_tables,
            "seed {seed}: changed_tables mismatch between B-tree skip and full-scan oracle!"
        );
        assert_eq!(
            fast_diff.row_diffs, oracle_diff.row_diffs,
            "seed {seed}: row_diffs mismatch between B-tree skip and full-scan oracle!"
        );

        // Also compare 3-way merge plan (dry-run fast vs full-scan oracle)!
        let base_rev = repo.get_revision(br.fork_rev_id.as_deref().unwrap()).unwrap();
        let c_base = Connection::open(&base_rev.snapshot_path).unwrap();
        let opts_dry = LogicalMergeOptions {
            policy: MergeConflictPolicy::Fail,
            granularity: MergeGranularity::Column,
            dry_run: true,
            ..Default::default()
        };
        let fast_merge = repo.merge("exp", "main", None, &opts_dry).unwrap();
        let oracle_plan = plan_three_way_merge(&c_base, &c_main, &c_exp, &opts_dry).unwrap();
        assert_eq!(fast_merge.rows_inserted, oracle_plan.rows_inserted);
        assert_eq!(fast_merge.rows_updated, oracle_plan.rows_updated);
        assert_eq!(fast_merge.rows_deleted, oracle_plan.rows_deleted);
        assert_eq!(fast_merge.columns_merged, oracle_plan.columns_merged);
        assert_eq!(fast_merge.conflicts, oracle_plan.conflicts);
    }

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn local_native_branching_coexists_with_live_wal_replicator_to_s3_zero_split_brain() {
    let dir = temp_dir("wal-rep-coexist");
    let db_path = dir.join("app.sqlite3");
    let store: Arc<dyn BlockingObjectStore> = Arc::new(TestMemStore::default());

    // 1. Seed native local SQLite DB in WAL mode
    {
        let c = Connection::open(&db_path).unwrap();
        c.execute_batch(
            "PRAGMA page_size = 4096;
             PRAGMA journal_mode = WAL;
             CREATE TABLE orders (id INTEGER PRIMARY KEY, customer TEXT, status TEXT, total_cents INT);
             INSERT INTO orders VALUES (1, 'acme', 'pending', 5000), (2, 'globex', 'pending', 9000);",
        )
        .unwrap();
    }

    // 2. Start live WalReplicator replicating native app.sqlite3 to S3!
    let rep_cfg = WalReplicatorConfig {
        snapshot_chunk_pages: 4,
        ..Default::default()
    };
    let mut replicator = WalReplicator::with_config(
        Arc::clone(&store),
        &db_path,
        "unified/main",
        None,
        rep_cfg,
    );
    replicator.sync_once().unwrap();

    // 3. Initialize LOCAL native branching on the EXACT SAME live app.sqlite3 (0 S3 calls!)
    let (repo, _) = LocalBranchRepo::init(&db_path).unwrap();
    let br_a = repo.branch("main", "agent-a", None, Some(3600), false).unwrap();
    let br_b = repo.branch("main", "agent-b", None, Some(3600), false).unwrap();

    // 4. Simulate live production web traffic updating order 1's total_cents on native main
    //    AND replicating to S3 simultaneously!
    {
        let c_main = Connection::open(&db_path).unwrap();
        c_main
            .execute("UPDATE orders SET total_cents = 5500 WHERE id = 1", [])
            .unwrap();
    }
    replicator.sync_once().unwrap();

    // 5. Agent A updates a DISJOINT column (`status`) on order 1 + records a deferred outbox email!
    {
        let ca = Connection::open(&br_a.path).unwrap();
        ca.execute("UPDATE orders SET status = 'approved' WHERE id = 1", [])
            .unwrap();
        record_deferred_side_effect(
            &ca,
            "send_email",
            r#"{"to":"billing@acme.com","order_id":1}"#,
        )
        .unwrap();
    }

    // 6. Agent B updates order 2 and inserts order 3
    {
        let cb = Connection::open(&br_b.path).unwrap();
        cb.execute_batch(
            "UPDATE orders SET status = 'shipped' WHERE id = 2;
             INSERT INTO orders VALUES (3, 'initech', 'open', 12000);",
        )
        .unwrap();
    }

    // 7. 3-way column-level merge BOTH branches directly into LIVE native app.sqlite3!
    let opts = LogicalMergeOptions::default();
    let m_a = repo.merge("agent-a", "main", None, &opts).unwrap();
    assert!(m_a.applied);
    assert_eq!(m_a.columns_merged, 1);
    assert_eq!(m_a.tables_created, vec!["_litebucket_outbox"]);

    let m_b = repo.merge("agent-b", "main", None, &opts).unwrap();
    assert!(m_b.applied);
    assert_eq!(m_b.rows_inserted, 1);
    assert_eq!(m_b.rows_updated, 1);

    // 8. WalReplicator streams the merged native WAL commits straight to S3 — ZERO split-brain!
    replicator.sync_once().unwrap();

    // 9. Cold-boot a brand new Cloud VFS reader from S3 and verify 100% exact parity!
    let mut vfs_opts = S3VfsOptions::new("unified/main");
    vfs_opts.disk_cache_bytes = 0;
    let cloud_db = S3SqliteDb::open_with_store(Arc::clone(&store), vfs_opts).unwrap();
    let chk: String = cloud_db
        .conn()
        .query_row("PRAGMA integrity_check;", [], |r| r.get(0))
        .unwrap();
    assert_eq!(chk, "ok");

    let (s1, t1): (String, i64) = cloud_db
        .conn()
        .query_row(
            "SELECT status, total_cents FROM orders WHERE id = 1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(s1, "approved"); // from agent-a
    assert_eq!(t1, 5500); // from live main traffic!

    let s2: String = cloud_db
        .conn()
        .query_row("SELECT status FROM orders WHERE id = 2", [], |r| r.get(0))
        .unwrap();
    assert_eq!(s2, "shipped");

    let c3: i64 = cloud_db
        .conn()
        .query_row("SELECT total_cents FROM orders WHERE id = 3", [], |r| r.get(0))
        .unwrap();
    assert_eq!(c3, 12000);

    let outbox_count: i64 = cloud_db
        .conn()
        .query_row("SELECT COUNT(*) FROM _litebucket_outbox WHERE kind = 'send_email'", [], |r| r.get(0))
        .unwrap();
    assert_eq!(outbox_count, 1);

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn local_data_prs_fingerprint_binding_sql_invariants_and_ancestor_gc_protection() {
    let dir = temp_dir("data-pr-gc");
    let db_path = dir.join("ledger.sqlite3");
    {
        let c = Connection::open(&db_path).unwrap();
        c.execute_batch(
            "CREATE TABLE accounts (id INTEGER PRIMARY KEY, name TEXT, balance INT);
             INSERT INTO accounts VALUES (1, 'treasury', 1000), (2, 'vendor', 200);",
        )
        .unwrap();
    }

    let (repo, _) = LocalBranchRepo::init(&db_path).unwrap();
    let br = repo.branch("main", "payout-pr", None, Some(1), false).unwrap();
    let fork_rev = repo.get_revision(br.fork_rev_id.as_deref().unwrap()).unwrap();
    assert!(std::path::Path::new(&fork_rev.snapshot_path).exists());

    // Branch edits balance
    {
        let cb = Connection::open(&br.path).unwrap();
        cb.execute("UPDATE accounts SET balance = 600 WHERE id = 1", [])
            .unwrap();
        cb.execute("UPDATE accounts SET balance = 600 WHERE id = 2", [])
            .unwrap();
    }

    // Open a Data PR binding the exact reviewed branch fingerprint!
    let pr = repo
        .create_pr("payout-pr", "main", "Approve $400 vendor payout", "agent-finance")
        .unwrap();
    assert_eq!(pr.status, "open");

    // Unreviewed mutation on branch MUST trip fingerprint check and fail closed!
    {
        let cb = Connection::open(&br.path).unwrap();
        cb.execute("UPDATE accounts SET balance = -500 WHERE id = 1", [])
            .unwrap();
    }
    let tampered = repo.merge_pr(&pr.id, &LogicalMergeOptions::default(), false);
    assert!(tampered.is_err(), "tampered PR branch must fail closed");

    // Refresh PR with the negative balance -> SQL invariant validator MUST reject & roll back!
    let pr_bad = repo
        .create_pr("payout-pr", "main", "Bad negative payout", "agent-finance")
        .unwrap();
    let inv_opts = LogicalMergeOptions {
        validate_sql: vec![
            "SELECT 'overdraft on ' || name FROM accounts WHERE balance < 0 LIMIT 1".into(),
        ],
        ..Default::default()
    };
    let rejected = repo.merge_pr(&pr_bad.id, &inv_opts, false);
    assert!(rejected.is_err());
    assert!(rejected.unwrap_err().to_string().contains("overdraft on treasury"));

    // Restore valid balance, create fresh PR, merge cleanly with shred_after = true!
    {
        let cb = Connection::open(&br.path).unwrap();
        cb.execute("UPDATE accounts SET balance = 600 WHERE id = 1", [])
            .unwrap();
    }
    let pr_good = repo
        .create_pr("payout-pr", "main", "Verified $400 payout", "agent-finance")
        .unwrap();
    let merged = repo.merge_pr(&pr_good.id, &inv_opts, true).unwrap();
    assert!(merged.applied);

    // Ancestor GC: create parent+child branch with 10s TTL, advance clock -> parent skipped while
    // child is alive, then once both expire & child is reaped, child's fork snapshot (owned only
    // by ephem-parent) is reclaimed while main's head revision stays protected!
    let p_br = repo.branch("main", "ephem-parent", None, Some(10), false).unwrap();
    let c_br = repo
        .branch("ephem-parent", "ephem-child", None, Some(3600), false)
        .unwrap();
    let p_fork_snap = repo
        .get_revision(p_br.fork_rev_id.as_deref().unwrap())
        .unwrap()
        .snapshot_path;
    let c_fork_snap = repo
        .get_revision(c_br.fork_rev_id.as_deref().unwrap())
        .unwrap()
        .snapshot_path;
    assert!(std::path::Path::new(&p_fork_snap).exists());
    assert!(std::path::Path::new(&c_fork_snap).exists());

    let future_parent_only = chrono::Utc::now().timestamp_millis() + 60_000;
    let gc1 = repo.gc_branches(Some(future_parent_only), false).unwrap();
    assert_eq!(gc1.skipped_live_children, vec!["ephem-parent"]);
    assert!(std::path::Path::new(&p_fork_snap).exists());
    assert!(std::path::Path::new(&c_fork_snap).exists());

    let future_both = chrono::Utc::now().timestamp_millis() + 7_200_000;
    let _gc2 = repo.gc_branches(Some(future_both), false).unwrap(); // reaps child
    let gc3 = repo.gc_branches(Some(future_both), false).unwrap(); // now reaps parent + reclaims child fork snap!
    assert_eq!(gc3.reaped_branches, vec!["ephem-parent"]);
    assert!(!std::path::Path::new(&c_fork_snap).exists());
    // `p_fork_snap` is still `main`'s current head_rev_id, so GC MUST preserve it until main advances!
    assert!(std::path::Path::new(&p_fork_snap).exists());
    repo.checkpoint("main", Some("advance-head")).unwrap();
    let gc4 = repo.gc_branches(Some(future_both), false).unwrap();
    assert!(gc4.reclaimed_revisions >= 1);
    assert!(!std::path::Path::new(&p_fork_snap).exists());

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn scale_load_test_25_branches_and_untouched_table_skip_speedup() {
    let dir = temp_dir("scale-25");
    let db_path = dir.join("scale.sqlite3");

    // Seed 10 tables (9 large untouched tables + 1 active table)
    {
        let c = Connection::open(&db_path).unwrap();
        c.execute_batch("PRAGMA page_size = 4096; PRAGMA journal_mode = WAL; BEGIN;")
            .unwrap();
        for t in 0..10 {
            c.execute_batch(&format!(
                "CREATE TABLE tbl_{t} (id INTEGER PRIMARY KEY, label TEXT, payload BLOB);"
            ))
            .unwrap();
            let blob = vec![(t as u8) + 1; 1024];
            for i in 1..=200i64 {
                c.execute(
                    &format!("INSERT INTO tbl_{t} VALUES (?1, ?2, ?3)"),
                    params![i, format!("row-{t}-{i}"), &blob],
                )
                .unwrap();
            }
        }
        c.execute_batch("COMMIT;").unwrap();
    }

    let (repo, _) = LocalBranchRepo::init(&db_path).unwrap();

    // Fork 25 independent branches & mutate 1 row in tbl_0 on each
    let t0 = Instant::now();
    for i in 0..25 {
        let bname = format!("worker-{i:02}");
        let br = repo.branch("main", &bname, None, Some(3600), false).unwrap();
        let bc = Connection::open(&br.path).unwrap();
        bc.execute(
            "UPDATE tbl_0 SET label = ?1 WHERE id = ?2",
            params![format!("edited-by-{i}"), (i + 1) as i64],
        )
        .unwrap();
    }
    let fork_and_edit_ms = t0.elapsed().as_millis();

    // Diff & merge all 25 branches sequentially into main — EVERY diff/merge MUST skip all 9 untouched tables!
    let t1 = Instant::now();
    let opts = LogicalMergeOptions::default();
    for i in 0..25 {
        let bname = format!("worker-{i:02}");
        let d = repo.diff("main", &bname, true, true, 50).unwrap();
        assert_eq!(d.tables_skipped, 9, "expected all 9 untouched tables skipped");
        let m = repo.merge(&bname, "main", None, &opts).unwrap();
        assert!(m.applied);
        assert_eq!(m.tables_skipped, 9);
        repo.shred_branch(&bname).unwrap();
    }
    let merge_all_ms = t1.elapsed().as_millis();

    // Verify all 25 workers' edits landed cleanly on main!
    let verify = Connection::open(&db_path).unwrap();
    for i in 0..25 {
        let lbl: String = verify
            .query_row(
                "SELECT label FROM tbl_0 WHERE id = ?1",
                params![(i + 1) as i64],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(lbl, format!("edited-by-{i}"));
    }
    eprintln!(
        "scale_load_test_25_branches: fork+edit 25 branches={fork_and_edit_ms}ms, diff+3way-merge+shred 25 branches (9/10 untouched tables skipped)={merge_all_ms}ms"
    );

    // Silence unused imports when compiled without optional debug helpers
    let _ = (diff_sqlite_file_pages, compute_dirty_tables_from_modified_pages::<fn(u32) -> Option<Vec<u8>>, fn(u32) -> Option<Vec<u8>>>);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn prune_revisions_respects_keep_labels_protected_revs_branches_and_changesets() {
    let dir = std::env::temp_dir().join(format!(
        "lb_prune_revs_{}",
        uuid::Uuid::new_v4().simple()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let db_path = dir.join("tenant.sqlite3");

    let conn = Connection::open(&db_path).unwrap();
    conn.execute_batch(
        "PRAGMA journal_mode=WAL;
         CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT NOT NULL);
         INSERT INTO items VALUES (1, 'seed');",
    )
    .unwrap();
    drop(conn);

    let (repo, _init) = LocalBranchRepo::init(&db_path).unwrap();
    let r1 = repo.checkpoint("main", Some("scheduled-dr")).unwrap();
    let r2 = repo.checkpoint("main", Some("scheduled-dr")).unwrap();
    let r3 = repo.checkpoint("main", Some("manual-keep")).unwrap();
    let r4 = repo.checkpoint("main", Some("scheduled-dr")).unwrap();

    // Create a branch + changeset explicitly anchored on r4 so r4 is pinned by both.
    let br = repo
        .branch("main", "edit-1", Some(&r4.rev_id), None, false)
        .unwrap();
    let bconn = Connection::open(&br.path).unwrap();
    bconn
        .execute("INSERT INTO items VALUES (2, 'from-branch')", [])
        .unwrap();
    drop(bconn);
    let _cs = repo
        .create_changeset("edit-1", "main", Some(&r4.rev_id))
        .unwrap();

    // Add one more scheduled-dr checkpoint so r1, r2 are superseded, r4 is pinned by branch/changeset, r5 is newest.
    let r5 = repo.checkpoint("main", Some("scheduled-dr")).unwrap();

    let labels = vec!["initial".to_string(), "scheduled-dr".to_string()];
    // Dry-run protects r1 explicitly -> only initial + r2 should be candidates.
    let dry = repo
        .prune_revisions("main", &labels, 1, std::slice::from_ref(&r1.rev_id), true)
        .unwrap();
    assert!(dry.dry_run);
    assert!(dry.pruned_rev_ids.contains(&r2.rev_id));
    assert!(!dry.pruned_rev_ids.contains(&r1.rev_id), "explicitly protected rev must be kept");
    assert!(!dry.pruned_rev_ids.contains(&r3.rev_id), "non-matching label must be kept");
    assert!(!dry.pruned_rev_ids.contains(&r4.rev_id), "branch/changeset-pinned rev must be kept");
    assert!(!dry.pruned_rev_ids.contains(&r5.rev_id), "newest keep=1 rev must be kept");
    assert!(std::path::Path::new(&r2.snapshot_path).exists(), "dry-run must not unlink");

    let live = repo
        .prune_revisions("main", &labels, 1, std::slice::from_ref(&r1.rev_id), false)
        .unwrap();
    assert!(!live.dry_run);
    assert!(live.unlink_errors.is_empty());
    assert!(live.reclaimed_bytes > 0);
    assert!(live.pruned_rev_ids.contains(&r2.rev_id));
    assert!(!std::path::Path::new(&r2.snapshot_path).exists(), "pruned snapshot must be removed");
    assert!(std::path::Path::new(&r1.snapshot_path).exists());
    assert!(std::path::Path::new(&r3.snapshot_path).exists());
    assert!(std::path::Path::new(&r4.snapshot_path).exists());
    assert!(std::path::Path::new(&r5.snapshot_path).exists());

    // Reject keep == 0
    assert!(repo.prune_revisions("main", &labels, 0, &[], false).is_err());

    let _ = std::fs::remove_dir_all(&dir);
}
