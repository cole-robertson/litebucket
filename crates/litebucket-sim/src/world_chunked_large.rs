//! World 6: Deterministic Simulation of Multi-Chunk Incremental Snapshots, Spill-to-`/tmp` Huge
//! Transactions (`LTX_FLAG_CHUNK_COMMIT`), AES-256-GCM Encryption + Zero-Downtime Key Rotation
//! (`rekey_prefix_with_store`), `VACUUM` Shrink, Non-Destructive PITR `restore_in_place`, and
//! Chunk-Safe Garbage Collection under S3 `503`s, Ambiguous PUTs, and `412` Fences.

use std::collections::BTreeMap;
use std::sync::Arc;

use litebucket_vfs::{
    EncryptionKey, S3SqliteDb, S3VfsOptions, SyncMode, VfsMutantHooks,
    rekey_prefix_with_store_hooks, restore_in_place_with_store,
};

use crate::rng::{SimRng, TraceLog};
use crate::sim_s3::{SimFaultConfig, SimulatedS3};
use crate::world_vfs::WorldOutcome;

const PREFIX: &str = "sim-chunked";

fn open_node(
    s3: &Arc<SimulatedS3>,
    node_name: &str,
    enc_key: Option<EncryptionKey>,
    hooks: VfsMutantHooks,
) -> Result<S3SqliteDb, String> {
    let mut opts = S3VfsOptions::new(PREFIX);
    opts.sync_mode = SyncMode::Strict;
    opts.cache_pages = 12; // Tiny L1 forces constant Range GETs across chunks!
    opts.snapshot_chunk_pages = 8; // 32 KB chunks -> 10+ chunks easily exercised in DST!
    opts.dirty_spill_pages = 10; // 40 KB spill threshold -> exercises /tmp spill & LTX_FLAG_CHUNK_COMMIT!
    opts.retain_txids = 4;
    opts.encryption_key = enc_key;
    opts.mutant_hooks = hooks;
    let db = S3SqliteDb::open_with_store(s3.node_view(node_name, true), opts)
        .map_err(|e| e.to_string())?;
    // Small SQLite pager cache forces mid-transaction page spills & re-writes into DirtyPageBuffer!
    let _ = db.conn().execute_batch("PRAGMA cache_size = 6;");
    Ok(db)
}

fn verify_oracle(
    s3: &Arc<SimulatedS3>,
    enc_key: Option<EncryptionKey>,
    expected_rows: &BTreeMap<i64, String>,
    step_label: &str,
    violations: &mut Vec<String>,
) {
    let mut opts = S3VfsOptions::new(PREFIX);
    opts.encryption_key = enc_key;
    opts.snapshot_chunk_pages = 8;
    let cold = match S3SqliteDb::open_with_store(s3.oracle_view(), opts) {
        Ok(d) => d,
        Err(e) => {
            violations.push(format!("{step_label}: COLD_OPEN_FAILED {e}"));
            return;
        }
    };
    let chk: String = cold
        .conn()
        .query_row("PRAGMA integrity_check;", [], |r| r.get(0))
        .unwrap_or_else(|e| format!("ERR:{e}"));
    if chk != "ok" {
        violations.push(format!("{step_label}: INTEGRITY_CHECK_FAILED ({chk})"));
    }
    if let Err(e) = cold.verify_ltx_chain() {
        violations.push(format!("{step_label}: LTX_CHAIN_VERIFY_FAILED ({e})"));
    }
    let mut actual: BTreeMap<i64, String> = BTreeMap::new();
    match cold.conn().prepare("SELECT id, tag FROM items ORDER BY id") {
        Ok(mut st) => {
            if let Ok(rows) = st.query_map([], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?))) {
                for r in rows {
                    if let Ok((id, tag)) = r {
                        actual.insert(id, tag);
                    } else if let Err(e) = r {
                        violations.push(format!("{step_label}: ROW_READ_FAILED ({e})"));
                        return;
                    }
                }
            }
        }
        Err(e) => {
            violations.push(format!("{step_label}: QUERY_PREPARE_FAILED ({e})"));
            return;
        }
    }
    if &actual != expected_rows {
        violations.push(format!(
            "{step_label}: STATE_MISMATCH expected_len={} actual_len={}",
            expected_rows.len(),
            actual.len()
        ));
    }
}

pub fn run_chunked_large_world(
    seed: u64,
    steps: usize,
    faults: SimFaultConfig,
    hooks: VfsMutantHooks,
    record_trace: bool,
) -> WorldOutcome {
    let mut rng = SimRng::new(seed ^ 0xC40C_FEED_1234_5678);
    let mut trace = TraceLog::new(record_trace);
    let mut violations = Vec::new();
    let clean_faults = SimFaultConfig::default();

    let use_encryption = true;
    let key_v1 = EncryptionKey::parse("pass:dst-chunked-key-v1").unwrap();
    let key_v2 = EncryptionKey::parse("pass:dst-chunked-key-v2").unwrap();
    let mut active_key: Option<EncryptionKey> = if use_encryption {
        Some(key_v1.clone())
    } else {
        None
    };

    let s3 = Arc::new(SimulatedS3::new(seed ^ 0xABCD_EF01, clean_faults));
    let mut primary = open_node(&s3, "primary", active_key.clone(), hooks).expect("open primary");
    primary
        .conn()
        .execute_batch(
            "CREATE TABLE items (id INTEGER PRIMARY KEY, tag TEXT NOT NULL, payload BLOB NOT NULL);",
        )
        .expect("init schema");

    // Seed initial multi-chunk state (~80 KB = 20+ pages = 3+ chunks of 8 pages)
    let mut expected: BTreeMap<i64, String> = BTreeMap::new();
    let mut next_id = 1i64;
    primary.conn().execute_batch("BEGIN;").unwrap();
    for _ in 0..8 {
        let id = next_id;
        next_id += 1;
        let tag = format!("seed-{id}");
        let blob = vec![(id as u8).wrapping_mul(17); 9_000];
        primary
            .conn()
            .execute(
                "INSERT INTO items (id, tag, payload) VALUES (?1, ?2, ?3)",
                (id, &tag, &blob),
            )
            .unwrap();
        expected.insert(id, tag);
    }
    primary.conn().execute_batch("COMMIT;").unwrap();
    let _ = primary.compact_and_gc();

    let mut replica = open_node(&s3, "replica", active_key.clone(), hooks).expect("open replica");
    let mut history_snapshots: Vec<(u64, BTreeMap<i64, String>)> = Vec::new();
    history_snapshots.push((primary.current_txid(), expected.clone()));

    let mut huge_commits = 0u64;
    let mut big_ltx_commits = 0u64;
    let mut compactions = 0u64;
    let mut restores = 0u64;
    let mut vacuumed_since_compact = false;
    let mut rekeyed = false;

    s3.set_faults(faults);

    for step in 0..steps {
        let roll = rng.gen_range(100);
        if roll < 30 {
            // 1. Small single-row OLTP insert/update (touches 1-2 chunks only!)
            let id = next_id;
            next_id += 1;
            let tag = format!("oltp-{step}-{id}");
            let blob = vec![(step & 0xff) as u8; 512];
            if primary
                .conn()
                .execute(
                    "INSERT INTO items (id, tag, payload) VALUES (?1, ?2, ?3)",
                    (id, &tag, &blob),
                )
                .is_ok()
            {
                expected.insert(id, tag);
                history_snapshots.push((primary.current_txid(), expected.clone()));
                trace.record(format!("step={step} oltp_insert id={id} tx={}", primary.current_txid()));
            } else {
                // Re-sync primary cleanly after injected 503/412
                s3.set_faults(clean_faults);
                let _ = primary.catch_up();
                // Reconcile expected from actual S3 oracle if PUT was ambiguous
                let mut cur = BTreeMap::new();
                if let Ok(mut st) = primary.conn().prepare("SELECT id, tag FROM items")
                    && let Ok(rows) = st.query_map([], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?))) {
                        for (k, v) in rows.flatten() {
                            cur.insert(k, v);
                        }
                    }
                expected = cur;
                s3.set_faults(faults);
                trace.record(format!("step={step} oltp_err_recovered"));
            }
        } else if roll < 58 && expected.len() >= 24 && roll.is_multiple_of(2) {
            // 2a. Large scattered UPDATE: more than 10 dirty pages, spilled, over nearly every
            //     chunk -> one ordinary LTX frame, with faults on its COMMIT only.
            s3.set_faults(clean_faults);
            let res = primary
                .conn()
                .execute_batch(&format!("BEGIN; UPDATE items SET tag = 'wide-{step}-' || id;"))
                .and_then(|()| {
                    s3.set_faults(faults);
                    primary.conn().execute_batch("COMMIT;")
                });
            s3.set_faults(clean_faults);
            if res.is_err() {
                let _ = primary.conn().execute_batch("ROLLBACK;");
                if primary.was_fenced() {
                    // Without a lease or auto-refresh nothing un-fences a writer but a restart.
                    match open_node(&s3, "primary", active_key.clone(), hooks) {
                        Ok(p) => primary = p,
                        Err(e) => {
                            violations.push(format!("step={step}: REOPEN_AFTER_FENCE_FAILED ({e})"));
                            break;
                        }
                    }
                } else {
                    let _ = primary.catch_up();
                }
            }
            // A chunk commit leaves no overlay behind.
            if res.is_ok() && primary.stats().overlay_pages > 10 {
                big_ltx_commits += 1;
            }
            let mut seen = BTreeMap::new();
            if let Ok(mut st) = primary.conn().prepare("SELECT id, tag FROM items")
                && let Ok(rows) = st.query_map([], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?)))
            {
                seen.extend(rows.flatten());
            }
            let wide: BTreeMap<i64, String> =
                expected.keys().map(|id| (*id, format!("wide-{step}-{id}"))).collect();
            // All or nothing; a failed COMMIT may still have landed (ambiguous PUT).
            if seen != wide && (res.is_ok() || seen != expected) {
                violations.push(format!("step={step}: WIDE_UPDATE_TORN_OR_STALE ok={}", res.is_ok()));
            }
            expected = seen;
            history_snapshots.push((primary.current_txid(), expected.clone()));
            if let Err(e) = replica.catch_up() {
                violations.push(format!("step={step}: REPLICA_BIG_LTX_CATCHUP_FAILED ({e})"));
            }
            verify_oracle(&s3, active_key.clone(), &expected, &format!("step={step}_wide"), &mut violations);
            s3.set_faults(faults);
            trace.record(format!("step={step} wide_update tx={}", primary.current_txid()));
        } else if roll < 58 {
            // 2. Huge spilled transaction (> 10 dirty pages -> spills to /tmp + LTX_FLAG_CHUNK_COMMIT!)
            //    Also overwrites an existing row AFTER spilling so `skip_spill_overwrite_update` is killed!
            s3.set_faults(clean_faults);
            let existing_id = expected.keys().next().copied();
            let mut batch_expected = expected.clone();
            let run = (|| -> Result<(), rusqlite::Error> {
                primary.conn().execute_batch("BEGIN;")?;
                if let Some(eid) = existing_id {
                    primary.conn().execute(
                        "UPDATE items SET tag = ?1 WHERE id = ?2",
                        (format!("pre-spill-{step}-{eid}"), eid),
                    )?;
                }
                for k in 0..10 {
                    let id = next_id + k;
                    let tag = format!("huge-{step}-{id}");
                    let blob = vec![((step + k as usize) & 0xff) as u8; 10_000];
                    primary.conn().execute(
                        "INSERT INTO items (id, tag, payload) VALUES (?1, ?2, ?3)",
                        (id, &tag, &blob),
                    )?;
                    batch_expected.insert(id, tag);
                }
                if let Some(eid) = existing_id {
                    let new_tag = format!("overwritten-{step}-{eid}");
                    primary.conn().execute(
                        "UPDATE items SET tag = ?1 WHERE id = ?2",
                        (&new_tag, eid),
                    )?;
                    batch_expected.insert(eid, new_tag);
                }
                primary.conn().execute_batch("COMMIT;")?;
                Ok(())
            })();
            if run.is_ok() {
                next_id += 10;
                expected = batch_expected;
                huge_commits += 1;
                history_snapshots.push((primary.current_txid(), expected.clone()));
                // Immediately catch up replica across `LTX_FLAG_CHUNK_COMMIT`!
                if let Err(e) = replica.catch_up() {
                    violations.push(format!("step={step}: REPLICA_CHUNK_COMMIT_CATCHUP_FAILED ({e})"));
                }
                trace.record(format!("step={step} huge_spill_commit tx={}", primary.current_txid()));
            } else {
                let _ = primary.conn().execute_batch("ROLLBACK;");
            }
            s3.set_faults(faults);
        } else if roll < 76 {
            // 3. Incremental chunk compaction + chunk-safe GC!
            s3.set_faults(clean_faults);
            match primary.compact_and_gc() {
                Ok(rep) => {
                    compactions += 1;
                    vacuumed_since_compact = false;
                    if rep.manifest.commit_pages > 0 && rep.manifest.db_checksum.is_none() {
                        violations.push(format!(
                            "step={step}: COMPACT_MISSING_DB_CHECKSUM at tx={}",
                            rep.manifest.snapshot_txid
                        ));
                    }
                    trace.record(format!(
                        "step={step} compact_gc tx={} chunks={} del_ltx={} del_snap={} cs={:?}",
                        rep.manifest.snapshot_txid,
                        rep.manifest.chunks.len(),
                        rep.deleted_ltx_files,
                        rep.deleted_snapshot_files,
                        rep.manifest.db_checksum
                    ));
                    // Verify cold oracle immediately after GC (catches `gc_deletes_live_unchanged_chunk`!)
                    verify_oracle(
                        &s3,
                        active_key.clone(),
                        &expected,
                        &format!("step={step}_post_gc"),
                        &mut violations,
                    );
                    // Also verify the whole-database cumulative XOR `db_checksum` via streaming pull!
                    if rep.manifest.db_checksum.is_some() {
                        let tmp_pull = std::env::temp_dir().join(format!(
                            "lb-sim-pull-{}-{seed}-{step}.sqlite3",
                            std::process::id()
                        ));
                        match litebucket_vfs::pull_sqlite_file_with_store_opts(
                            s3.oracle_view(),
                            PREFIX,
                            &tmp_pull,
                            None,
                            active_key.clone(),
                        ) {
                            Ok(pr) => {
                                if pr.txid == rep.manifest.snapshot_txid
                                    && pr.db_checksum != rep.manifest.db_checksum
                                {
                                    violations.push(format!(
                                        "step={step}: DB_CHECKSUM_MISMATCH manifest={:?} pulled={:?}",
                                        rep.manifest.db_checksum, pr.db_checksum
                                    ));
                                }
                            }
                            Err(e) => {
                                violations.push(format!(
                                    "step={step}: PULL_CHECKSUM_VERIFY_FAILED ({e})"
                                ));
                            }
                        }
                        let _ = std::fs::remove_file(&tmp_pull);
                    }
                }
                Err(e) => {
                    violations.push(format!("step={step}: COMPACT_GC_FAILED ({e})"));
                }
            }
            s3.set_faults(faults);
        } else if roll < 86 && expected.len() > 6 {
            // 4. Read full tail BLOB + compact (recording high hot_page_ranges), then delete half
            //    the rows + VACUUM shrink across multiple chunks!
            s3.set_faults(clean_faults);
            let _ = primary.conn().query_row(
                "SELECT payload FROM items ORDER BY id DESC LIMIT 1",
                [],
                |r| r.get::<_, Vec<u8>>(0),
            );
            if !rekeyed {
                let _ = primary.compact_and_gc();
            }
            let del_count = if !rekeyed && expected.len() > 4 {
                // Shrink down to 2 rows so VACUUM writes <= dirty_spill_pages (incremental LTX
                // shrink, matching <16 MB production DBs) and leaves pre-VACUUM manifest_hot_ranges
                // > post-VACUUM commit_pages until compaction or rekey!
                expected.len().saturating_sub(2)
            } else {
                (expected.len() / 2).max(4)
            };
            let victims: Vec<i64> = expected.keys().skip(2).take(del_count).copied().collect();
            let ok = (|| -> Result<(), rusqlite::Error> {
                primary.conn().execute_batch("BEGIN;")?;
                for vid in &victims {
                    primary.conn().execute("DELETE FROM items WHERE id = ?1", [vid])?;
                }
                primary.conn().execute_batch("COMMIT;")?;
                primary.conn().execute_batch("VACUUM;")?;
                Ok(())
            })();
            if ok.is_ok() {
                for vid in victims {
                    expected.remove(&vid);
                }
                vacuumed_since_compact = true;
                history_snapshots.push((primary.current_txid(), expected.clone()));
                trace.record(format!("step={step} vacuum_shrink tx={}", primary.current_txid()));
            }
            s3.set_faults(faults);
        } else if !rekeyed && vacuumed_since_compact && use_encryption {
            // 5. Zero-downtime AES-256-GCM key rotation (`key_v1` -> `key_v2`), then retire `key_v1`!
            s3.set_faults(clean_faults);
            match rekey_prefix_with_store_hooks(
                s3.oracle_view(),
                PREFIX,
                key_v2.clone(),
                Some(key_v1.clone()),
                hooks,
            ) {
                Ok(rep) => {
                    rekeyed = true;
                    // Retire `key_v1`: from now on ONLY `key_v2` is allowed!
                    active_key = Some(key_v2.clone());
                    match open_node(&s3, "primary", active_key.clone(), hooks) {
                        Ok(p) => primary = p,
                        Err(e) => {
                            violations.push(format!("step={step}: REOPEN_PRIMARY_POST_REKEY_FAILED ({e})"));
                            break;
                        }
                    }
                    match open_node(&s3, "replica", active_key.clone(), hooks) {
                        Ok(r) => replica = r,
                        Err(e) => {
                            violations.push(format!("step={step}: REOPEN_REPLICA_POST_REKEY_FAILED ({e})"));
                            break;
                        }
                    }
                    history_snapshots.clear();
                    history_snapshots.push((primary.current_txid(), expected.clone()));
                    trace.record(format!(
                        "step={step} rekey_v2 chunks={} tx={}",
                        rep.chunks_reencrypted, rep.new_txid
                    ));
                    verify_oracle(
                        &s3,
                        active_key.clone(),
                        &expected,
                        &format!("step={step}_post_rekey"),
                        &mut violations,
                    );
                }
                Err(e) => violations.push(format!("step={step}: REKEY_FAILED ({e})")),
            }
            s3.set_faults(faults);
        } else if history_snapshots.len() >= 2 {
            // 6. Non-destructive in-place PITR restore to an earlier historical txid!
            s3.set_faults(clean_faults);
            let idx = (rng.next_u64() as usize) % (history_snapshots.len() - 1);
            let (target_txid, target_state) = history_snapshots[idx].clone();
            // Only restore if target_txid is still retained (not GC'd before latest snapshot)
            let res = restore_in_place_with_store(
                s3.oracle_view(),
                PREFIX,
                target_txid,
                active_key.clone(),
            );
            if let Ok(rep) = res {
                expected = target_state;
                restores += 1;
                let _ = primary.catch_up();
                let _ = replica.catch_up();
                history_snapshots.push((rep.dest_txid, expected.clone()));
                trace.record(format!(
                    "step={step} pitr_restore from={target_txid} to={}",
                    rep.dest_txid
                ));
            }
            s3.set_faults(faults);
        }
    }

    s3.set_faults(clean_faults);
    verify_oracle(&s3, active_key, &expected, "final_cold_boot", &mut violations);

    let s3_stats = s3.stats();
    WorldOutcome {
        world: "chunked_large".to_string(),
        seed,
        steps,
        violations,
        trace_digest: trace.digest_hex(),
        trace: trace.lines,
        stats: serde_json::json!({
            "huge_commits": huge_commits,
            "big_ltx_commits": big_ltx_commits,
            "compactions": compactions,
            "restores": restores,
            "rekeyed": rekeyed,
            "s3_412s": s3_stats.precondition_failures,
            "injected_503s": s3_stats.injected_503s,
            "injected_ambiguous_puts": s3_stats.injected_ambiguous_puts,
        }),
    }
}
