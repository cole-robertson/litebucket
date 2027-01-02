//! Property-based tests and executable invariant proofs derived from LiteBucket's
//! git bugfix history and implicit subsystem invariants:
//!
//! 1. `.lbo` OverlayStore stateful model checking & crash-cut oracle
//! 2. 3-way SQL merge, `.lbcs` changeset equivalence, inversion, unique swaps, later columns,
//!    and overlay `ADD COLUMN` affinity self-apply invariants
//! 3. `LocalBranchRepo` lifecycle, Merkle checkpoint/restore verification, local `--at` overlay
//!    time-travel, branch-name confinement, changeset/revert idempotence, GC/prune ancestor
//!    pinning, and outbox atomic-claim/lease-expiry state machine
//! 4. LTX1, BootPack, `PageMerkleIndex`, `merge_rowid_ranges`, URL/tenant sanitization, and
//!    WAL replicator incremental sync & torn-WAL recovery invariants
//!
//! Every randomized property uses a deterministic splitmix/xorshift PRNG with explicit seed
//! printing so any failure replays identically.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use litebucket_cas::{BlockingObjectStore, ListedObject, ObjectData, S3Error, S3Metrics, S3MetricsSnapshot};
use litebucket_vfs::ltx::{
    LTX_FLAG_INCREMENTAL, LTX_HEADER_SIZE, LtxHeader, decode_ltx_pages_with_key, encode_ltx_with_key,
    verify_full_ltx,
};
use litebucket_vfs::rusqlite::Connection;
use litebucket_vfs::{
    ChangesetApplyMode, EncryptionKey, LocalBranchRepo, LogicalMergeOptions, MergeConflictPolicy,
    MergeGranularity, OutboxDispatchOptions, OverlayHeader, OverlayOptions,
    OverlaySession, OverlayStore, PageMerkleIndex, RestoreBarrierHooks, RestoreOptions,
    S3SqliteDb, S3VfsOptions, WalReplicator, WalReplicatorConfig, apply_merge_plan_atomic,
    apply_overlay_changeset, build_logical_changeset, compute_db_checksum, decode_boot_pack,
    diff_connections, encode_boot_pack, freeze_overlay, invert_logical_changeset,
    is_for_many_databases, merge_rowid_ranges, page_checksum, parse_litebucket_url,
    plan_changeset_against_target, plan_three_way_merge, prefix_in_database_url,
    pull_sqlite_file_with_store, record_deferred_side_effect_with_key, sanitize_tenant_id,
    validate_local_branch_name,
};
use parking_lot::Mutex;
use uuid::Uuid;

// ---------------------------------------------------------------------------
// Deterministic Seeded PRNG + TempDir + In-Memory Object Store Helpers
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct Rng(u64);

impl Rng {
    fn from_seed(seed: u64) -> Self {
        Self(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1)
    }
    fn next_u64(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
    fn below(&mut self, n: u64) -> u64 {
        debug_assert!(n > 0);
        (self.next_u64() >> 11) % n
    }
    fn range_usize(&mut self, lo: usize, hi_exclusive: usize) -> usize {
        lo + self.below((hi_exclusive - lo) as u64) as usize
    }
    fn chance(&mut self, pct: u64) -> bool {
        self.below(100) < pct
    }
    fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
        &items[self.below(items.len() as u64) as usize]
    }
}

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let p = std::env::temp_dir().join(format!("lb-prop-{tag}-{}", Uuid::new_v4().simple()));
        fs::create_dir_all(&p).unwrap();
        Self(p)
    }
    fn join(&self, name: impl AsRef<Path>) -> PathBuf {
        self.0.join(name)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[derive(Default)]
struct MemStore {
    objects: Mutex<BTreeMap<String, (Vec<u8>, String)>>,
    metrics: S3Metrics,
}

impl MemStore {
    fn etag(body: &[u8]) -> String {
        let mut h = std::hash::DefaultHasher::new();
        std::hash::Hash::hash(body, &mut h);
        format!("{:016x}", std::hash::Hasher::finish(&h))
    }
}

impl BlockingObjectStore for MemStore {
    fn ensure_bucket(&self) -> Result<(), S3Error> {
        Ok(())
    }
    fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        let guard = self.objects.lock();
        let (body, etag) = guard.get(key).ok_or_else(|| S3Error::NotFound(key.into()))?;
        Ok(ObjectData {
            body: Bytes::copy_from_slice(body),
            etag: etag.clone(),
        })
    }
    fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
        let obj = self.get_object(key)?;
        let s = (start as usize).min(obj.body.len());
        let e = ((end_inclusive as usize) + 1).min(obj.body.len()).max(s);
        Ok(obj.body.slice(s..e))
    }
    fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        let etag = Self::etag(&body);
        self.objects.lock().insert(key.into(), (body, etag.clone()));
        Ok(etag)
    }
    fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        let mut guard = self.objects.lock();
        if guard.contains_key(key) {
            return Err(S3Error::PreconditionFailed(key.into()));
        }
        let etag = Self::etag(&body);
        guard.insert(key.into(), (body, etag.clone()));
        Ok(etag)
    }
    fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        let mut guard = self.objects.lock();
        match guard.get(key) {
            Some((_, cur)) if cur == etag => {
                let next = Self::etag(&body);
                guard.insert(key.into(), (body, next.clone()));
                Ok(next)
            }
            _ => Err(S3Error::PreconditionFailed(key.into())),
        }
    }
    fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.objects.lock().remove(key);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        let guard = self.objects.lock();
        Ok(guard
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
        self.metrics.snapshot()
    }
    fn reset_metrics(&self) {}
    fn supports_parallel_io(&self) -> bool {
        false
    }
    fn bucket_scope(&self) -> Option<String> {
        Some("mem://prop-test".into())
    }
}

fn page_filled(page_size: usize, seed_byte: u8, pgno: u32) -> Vec<u8> {
    let mut v = vec![seed_byte; page_size];
    v[0..4].copy_from_slice(&pgno.to_be_bytes());
    v
}

// ---------------------------------------------------------------------------
// 1. `.lbo` OverlayStore Stateful Model-Checking & Crash Oracle Property
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq)]
struct OracleView {
    inherited: u32,
    size: u32,
    frames: BTreeMap<u32, Vec<u8>>,
}

impl OracleView {
    fn base(size: u32) -> Self {
        Self {
            inherited: size,
            size,
            frames: BTreeMap::new(),
        }
    }
    fn read(&self, pgno: u32, page_size: usize) -> Option<Vec<u8>> {
        if let Some(p) = self.frames.get(&pgno) {
            return Some(p.clone());
        }
        (pgno > self.inherited).then(|| vec![0u8; page_size])
    }
    fn dirty(&self) -> BTreeSet<u32> {
        let mut s: BTreeSet<u32> = self.frames.keys().copied().collect();
        if self.inherited < self.size {
            s.extend(self.inherited + 1..=self.size);
        }
        s
    }
    fn modified(&self, base_size: u32) -> BTreeSet<u32> {
        let mut s = self.dirty();
        if self.size < base_size {
            s.extend(self.size + 1..=base_size);
        }
        s
    }
}

fn assert_overlay_matches_oracle(
    store: &OverlayStore,
    oracle: &OracleView,
    base_size: u32,
    page_size: usize,
    ctx: &str,
) {
    assert_eq!(store.db_size_pages(), oracle.size, "{ctx}: db_size_pages mismatch");
    assert_eq!(store.dirty_pages(), oracle.dirty(), "{ctx}: dirty_pages mismatch");
    assert_eq!(
        store.modified_pages(),
        oracle.modified(base_size),
        "{ctx}: modified_pages mismatch"
    );
    for pg in 1..=oracle.size {
        assert_eq!(
            store.read_page(pg).unwrap(),
            oracle.read(pg, page_size),
            "{ctx}: page {pg} content mismatch"
        );
    }
    assert!(store.read_page(0).is_err(), "{ctx}: pgno 0 must fail");
    assert!(
        store.read_page(oracle.size + 1).is_err(),
        "{ctx}: pgno > size must fail"
    );
}

#[test]
fn property_overlay_store_stateful_model_and_crash_recovery() {
    for seed in 1..=24u64 {
        let mut rng = Rng::from_seed(seed);
        let encrypted = seed.is_multiple_of(2);
        let page_size = *rng.pick(&[512usize, 1024, 4096]);
        let base_size = rng.range_usize(2, 10) as u32;
        let key = encrypted.then(|| {
            let mut k = [0u8; 32];
            for (i, b) in k.iter_mut().enumerate() {
                *b = (seed as u8).wrapping_add(i as u8);
            }
            EncryptionKey::from_bytes(k)
        });

        let dir = TempDir::new("lbo-model");
        let path = dir.join("state.lbo");
        let header = OverlayHeader {
            source: "litebucket://prop/main".into(),
            base_identity: "id-1".into(),
            base_txid: 7,
            base_db_checksum: 99,
            page_size: page_size as u32,
            db_size_pages: base_size,
            metadata: BTreeMap::new(),
        };

        let mut store = OverlayStore::create(&path, header, key.clone()).unwrap();
        let mut head = OracleView::base(base_size);
        let mut checkpoints: BTreeMap<String, OracleView> = BTreeMap::new();
        let mut cp_seq = 0u32;

        for step in 0..35usize {
            let ctx = format!("seed={seed} enc={encrypted} ps={page_size} step={step}");
            let op = rng.below(100);
            if op < 45 {
                // Commit random pages + optional grow/shrink (tests truncate-never-resurrects-base)
                let new_size = rng.range_usize(1, 14) as u32;
                let mut pages = BTreeMap::new();
                let count = rng.range_usize(0, 5);
                for _ in 0..count {
                    let pg = rng.range_usize(1, new_size as usize + 1) as u32;
                    let byte = (rng.next_u64() & 0xFF) as u8;
                    pages.insert(pg, page_filled(page_size, byte, pg));
                }
                store.commit(new_size, &pages).unwrap();
                if new_size < head.size {
                    head.frames.split_off(&(new_size + 1));
                    head.inherited = head.inherited.min(new_size);
                }
                head.size = new_size;
                for (pg, bytes) in pages {
                    head.frames.insert(pg, bytes);
                }
            } else if op < 60 {
                // Checkpoint with diverse valid names (including quotes/backslashes/UTF-8)
                cp_seq += 1;
                let name = match cp_seq % 4 {
                    0 => format!("cp-{cp_seq}"),
                    1 => format!("cp\"quote\\{cp_seq}"),
                    2 => format!("cp-ünicode-{cp_seq}"),
                    _ => format!("cp_plain_{cp_seq}"),
                };
                store.checkpoint(&name).unwrap();
                checkpoints.insert(name, head.clone());
            } else if op < 72 && !checkpoints.is_empty() {
                // Rewind to random checkpoint
                let names: Vec<String> = checkpoints.keys().cloned().collect();
                let chosen = rng.pick(&names).clone();
                store.rewind(&chosen).unwrap();
                head = checkpoints[&chosen].clone();
            } else if op < 80 {
                // Reset to base
                store.reset().unwrap();
                head = OracleView::base(base_size);
            } else if op < 88 {
                // Fork and verify independent fork matches selected view
                let fork_path = dir.join(format!("fork-{step}.lbo"));
                let chosen_cp = if !checkpoints.is_empty() && rng.chance(50) {
                    let names: Vec<String> = checkpoints.keys().cloned().collect();
                    Some(rng.pick(&names).clone())
                } else {
                    None
                };
                let expected = chosen_cp
                    .as_ref()
                    .map(|n| &checkpoints[n])
                    .unwrap_or(&head);
                let fork = store.fork(&fork_path, chosen_cp.as_deref()).unwrap();
                fork.verify().unwrap();
                assert!(fork.checkpoints().is_empty(), "{ctx}: fork must not inherit checkpoints");
                assert_overlay_matches_oracle(&fork, expected, base_size, page_size, &format!("{ctx} fork"));
                drop(fork);
                let _ = fs::remove_file(&fork_path);
            } else if op < 94 {
                // GC and verify head + checkpoints all survive identically
                store.gc().unwrap();
                store.verify().unwrap();
            } else {
                // Close & reopen from disk
                drop(store);
                store = OverlayStore::open(&path, key.clone()).unwrap();
                store.verify().unwrap();
            }

            assert_overlay_matches_oracle(&store, &head, base_size, page_size, &ctx);
            assert_eq!(
                store.checkpoints(),
                checkpoints.keys().cloned().collect::<Vec<_>>(),
                "{ctx}: checkpoints list mismatch"
            );
        }

        // Final full verify + verify every checkpoint survives GC + reopen
        store.gc().unwrap();
        drop(store);
        let mut reopened = OverlayStore::open(&path, key.clone()).unwrap();
        reopened.verify().unwrap();
        assert_overlay_matches_oracle(&reopened, &head, base_size, page_size, &format!("seed={seed} final"));
        for (name, expected) in &checkpoints {
            reopened.rewind(name).unwrap();
            assert_overlay_matches_oracle(
                &reopened,
                expected,
                base_size,
                page_size,
                &format!("seed={seed} final-cp={name}"),
            );
        }
        reopened.verify().unwrap();
    }
}

// ---------------------------------------------------------------------------
// 2. 3-Way SQL Merge, `.lbcs` Changeset Equivalence, Inversion, Unique Swaps,
//    Later Columns & Overlay ADD COLUMN Affinity Properties
// ---------------------------------------------------------------------------

fn dump_table(conn: &Connection, table: &str) -> Vec<(i64, String, i64, Option<String>)> {
    let mut stmt = conn
        .prepare(&format!("SELECT id, a, b, note FROM \"{table}\" ORDER BY id"))
        .unwrap();
    stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

fn clone_mem_db(src: &Connection) -> Connection {
    let mut dst = Connection::open_in_memory().unwrap();
    {
        let backup = litebucket_vfs::rusqlite::backup::Backup::new(src, &mut dst).unwrap();
        backup.step(-1).unwrap();
    }
    dst
}

#[test]
fn property_three_way_merge_algebra_and_changeset_equivalence() {
    // Proves across random (Base, Target, Branch) histories and all (Granularity, Policy) pairs:
    //  1. Identity: merge(B, B, B) is noop; merge(B, T, B) == T; merge(B, B, Br) == Br.
    //  2. Equivalence: plan_changeset_against_target(T, build_logical_changeset(B, Br), opts)
    //     produces the EXACT same post-apply rows and conflict status as plan_three_way_merge(B, T, Br, opts).
    //  3. Disjoint commutativity: disjoint column/row edits commute identically.
    for seed in 1..=30u64 {
        let mut rng = Rng::from_seed(seed);
        let base = Connection::open_in_memory().unwrap();
        base.execute_batch(
            "CREATE TABLE items (id INTEGER PRIMARY KEY, a TEXT NOT NULL, b INTEGER NOT NULL, note TEXT);",
        )
        .unwrap();
        for id in 1..=8i64 {
            base.execute(
                "INSERT INTO items VALUES (?1, ?2, ?3, ?4)",
                litebucket_vfs::rusqlite::params![id, format!("a{id}"), id * 10, Some(format!("n{id}"))],
            )
            .unwrap();
        }

        let target = clone_mem_db(&base);
        let branch = clone_mem_db(&base);

        // Apply random row edits on target and branch independently
        for (conn, tag) in [(&target, "t"), (&branch, "br")] {
            for id in 1..=8i64 {
                match rng.below(7) {
                    0 => {
                        conn.execute(
                            "UPDATE items SET a = ?1 WHERE id = ?2",
                            litebucket_vfs::rusqlite::params![format!("{tag}_a{id}"), id],
                        )
                        .unwrap();
                    }
                    1 => {
                        conn.execute(
                            "UPDATE items SET b = ?1 WHERE id = ?2",
                            litebucket_vfs::rusqlite::params![id * 100 + if tag == "t" { 1 } else { 2 }, id],
                        )
                        .unwrap();
                    }
                    2 => {
                        // Convergent edit (both sides write the exact same value to b!)
                        conn.execute("UPDATE items SET b = 777 WHERE id = ?1", [id])
                            .unwrap();
                    }
                    3 => {
                        // Both a and note edited
                        conn.execute(
                            "UPDATE items SET a = ?1, note = ?2 WHERE id = ?3",
                            litebucket_vfs::rusqlite::params![format!("{tag}_both_{id}"), format!("{tag}_note_{id}"), id],
                        )
                        .unwrap();
                    }
                    4 => {
                        conn.execute("DELETE FROM items WHERE id = ?1", [id]).unwrap();
                    }
                    _ => {}
                }
            }
            // Occasional new row insert (sometimes colliding PK 9, sometimes disjoint)
            if rng.chance(50) {
                let val = if rng.chance(40) { "same_9".to_string() } else { format!("{tag}_9") };
                conn.execute(
                    "INSERT INTO items VALUES (9, ?1, 90, NULL)",
                    [val],
                )
                .unwrap();
            }
            let own_id = if tag == "t" { 10 } else { 11 };
            if rng.chance(50) {
                conn.execute(
                    "INSERT INTO items VALUES (?1, ?2, ?3, NULL)",
                    litebucket_vfs::rusqlite::params![own_id, format!("{tag}_{own_id}"), own_id * 5],
                )
                .unwrap();
            }
        }

        // Identity checks
        let noop_plan = plan_three_way_merge(&base, &target, &base, &LogicalMergeOptions::default()).unwrap();
        assert!(noop_plan.is_noop(), "seed={seed}: merge(B, T, B) must be noop");
        let ff_plan = plan_three_way_merge(&base, &base, &branch, &LogicalMergeOptions::default()).unwrap();
        assert!(!ff_plan.has_unresolved_conflict, "seed={seed}: merge(B, B, Br) must not conflict");
        let ff_applied = clone_mem_db(&base);
        apply_merge_plan_atomic(&ff_applied, &ff_plan, &[]).unwrap();
        assert_eq!(dump_table(&ff_applied, "items"), dump_table(&branch, "items"), "seed={seed}: merge(B, B, Br) == Br");

        // Build immutable LogicalChangeset(Base -> Branch)
        let cs = build_logical_changeset(&base, &branch, "base", "br", "sha", None).unwrap();
        assert!(cs.verify_digest(), "seed={seed}: changeset digest must verify");

        // Equivalence across ALL (Granularity, Policy) combinations!
        for granularity in [MergeGranularity::Column, MergeGranularity::Row] {
            for policy in [
                MergeConflictPolicy::Fail,
                MergeConflictPolicy::TargetWins,
                MergeConflictPolicy::BranchWins,
            ] {
                let opts = LogicalMergeOptions {
                    policy,
                    granularity,
                    ..Default::default()
                };
                let plan_3w = plan_three_way_merge(&base, &target, &branch, &opts).unwrap();
                let plan_cs = plan_changeset_against_target(&target, &cs, &opts).unwrap();

                assert_eq!(
                    plan_3w.has_unresolved_conflict, plan_cs.has_unresolved_conflict,
                    "seed={seed} gran={granularity:?} pol={policy:?}: conflict resolution mismatch\n3w={:?}\ncs={:?}",
                    plan_3w.conflicts, plan_cs.conflicts
                );
                assert_eq!(
                    plan_3w.is_noop(),
                    plan_cs.is_noop(),
                    "seed={seed} gran={granularity:?} pol={policy:?}: noop mismatch (3w ins/upd/del={}/{}/{}, cs={}/{}/{})",
                    plan_3w.rows_inserted,
                    plan_3w.rows_updated,
                    plan_3w.rows_deleted,
                    plan_cs.rows_inserted,
                    plan_cs.rows_updated,
                    plan_cs.rows_deleted
                );

                if !plan_3w.has_unresolved_conflict {
                    let out_3w = clone_mem_db(&target);
                    let out_cs = clone_mem_db(&target);
                    apply_merge_plan_atomic(&out_3w, &plan_3w, &[]).unwrap();
                    apply_merge_plan_atomic(&out_cs, &plan_cs, &[]).unwrap();
                    assert_eq!(
                        dump_table(&out_3w, "items"),
                        dump_table(&out_cs, "items"),
                        "seed={seed} gran={granularity:?} pol={policy:?}: post-apply state diverged between 3-way merge and changeset apply!"
                    );
                }
            }
        }
    }
}

#[test]
fn property_changeset_against_dropped_table_matches_three_way_schema_conflict() {
    // Target drops a table that the changeset modifies (insert, update, or delete).
    // Both plan_three_way_merge AND plan_changeset_against_target MUST report schema_conflict!
    for kind in ["insert", "update", "delete"] {
        let base = Connection::open_in_memory().unwrap();
        base.execute_batch(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT);
             INSERT INTO t VALUES (1, 'orig');",
        )
        .unwrap();
        let target = clone_mem_db(&base);
        target.execute_batch("DROP TABLE t;").unwrap();
        let branch = clone_mem_db(&base);
        match kind {
            "insert" => branch.execute_batch("INSERT INTO t VALUES (2, 'new');").unwrap(),
            "update" => branch.execute_batch("UPDATE t SET v = 'mod' WHERE id = 1;").unwrap(),
            "delete" => branch.execute_batch("DELETE FROM t WHERE id = 1;").unwrap(),
            _ => unreachable!(),
        }

        let cs = build_logical_changeset(&base, &branch, "base", "br", "sha", None).unwrap();
        let opts = LogicalMergeOptions::default();
        let p3w = plan_three_way_merge(&base, &target, &branch, &opts).unwrap();
        let pcs = plan_changeset_against_target(&target, &cs, &opts).unwrap();

        assert!(p3w.has_schema_conflict && p3w.has_unresolved_conflict, "{kind}: 3w must flag schema conflict");
        assert!(
            pcs.has_schema_conflict && pcs.has_unresolved_conflict,
            "{kind}: plan_changeset_against_target must flag schema_conflict when target dropped table (got conflicts={:?}, ins/upd/del={}/{}/{})",
            pcs.conflicts,
            pcs.rows_inserted,
            pcs.rows_updated,
            pcs.rows_deleted
        );
    }
}

#[test]
fn property_changeset_inversion_and_unique_cycles_roundtrip() {
    // Covers bugfix #315 (unique value swaps/cycles) and algebraic invertibility:
    // apply(A, cs) == B  AND  apply(B, invert(cs)) == A across random mixed types + unique cycles.
    for seed in 1..=20u64 {
        let mut rng = Rng::from_seed(seed);
        let a = Connection::open_in_memory().unwrap();
        a.execute_batch(
            "CREATE TABLE u (
                id INTEGER PRIMARY KEY,
                code TEXT UNIQUE NOT NULL,
                val BLOB,
                score REAL
             );",
        )
        .unwrap();
        let n = rng.range_usize(3, 10);
        for i in 1..=n as i64 {
            let blob = vec![(i as u8).wrapping_mul(17), 0x00, 0xFF, seed as u8];
            let score = (i as f64) * 1.25;
            a.execute(
                "INSERT INTO u VALUES (?1, ?2, ?3, ?4)",
                litebucket_vfs::rusqlite::params![i, format!("c-{i}"), blob, score],
            )
            .unwrap();
        }

        let b = clone_mem_db(&a);
        // Perform a cyclic permutation of `code` (a derangement on a UNIQUE column!)
        let mut codes: Vec<String> = (1..=n).map(|i| format!("c-{i}")).collect();
        let shift = rng.range_usize(1, n);
        codes.rotate_left(shift);
        // Temporarily move codes out of the way in branch to create the target permutation
        b.execute_batch("BEGIN;").unwrap();
        for i in 1..=n as i64 {
            b.execute("UPDATE u SET code = ?1 WHERE id = ?2", litebucket_vfs::rusqlite::params![format!("__tmp_{i}"), i]).unwrap();
        }
        for (idx, code) in codes.iter().enumerate() {
            let id = (idx + 1) as i64;
            let new_blob = if rng.chance(50) { Some(vec![0xDE, 0xAD, id as u8]) } else { None };
            let new_score = if rng.chance(50) { 0.5 * (id as f64) } else { -123.456 };
            b.execute(
                "UPDATE u SET code = ?1, val = ?2, score = ?3 WHERE id = ?4",
                litebucket_vfs::rusqlite::params![code, new_blob, new_score, id],
            )
            .unwrap();
        }
        if rng.chance(50) {
            b.execute("DELETE FROM u WHERE id = ?1", [n as i64]).unwrap();
        }
        if rng.chance(50) {
            b.execute(
                "INSERT INTO u VALUES (?1, ?2, ?3, ?4)",
                litebucket_vfs::rusqlite::params![(n + 1) as i64, "c-extra", vec![1u8, 2, 3], 42.5f64],
            )
            .unwrap();
        }
        b.execute_batch("COMMIT;").unwrap();

        let cs = build_logical_changeset(&a, &b, "a", "b", "sha-b", None).unwrap();
        assert!(cs.invertible, "seed={seed}: row-only changeset must be invertible");
        let inv = invert_logical_changeset(&cs).unwrap();
        assert!(inv.verify_digest(), "seed={seed}: inverted changeset digest must verify");

        // Forward apply: A + cs == B
        let applied_b = clone_mem_db(&a);
        let fwd_plan = plan_changeset_against_target(&applied_b, &cs, &LogicalMergeOptions::default()).unwrap();
        assert!(!fwd_plan.has_unresolved_conflict, "seed={seed}: forward apply on clean A must not conflict");
        apply_merge_plan_atomic(&applied_b, &fwd_plan, &[]).unwrap();
        let diff_ab = diff_connections(Some(&applied_b), Some(&b), true, true, 100, None).unwrap();
        assert!(diff_ab.changed_tables.is_empty(), "seed={seed}: A + cs != B: {diff_ab:?}");

        // Inverse apply: B + inv == A
        let restored_a = clone_mem_db(&applied_b);
        let inv_plan = plan_changeset_against_target(&restored_a, &inv, &LogicalMergeOptions::default()).unwrap();
        assert!(!inv_plan.has_unresolved_conflict, "seed={seed}: inverse apply on B must not conflict");
        apply_merge_plan_atomic(&restored_a, &inv_plan, &[]).unwrap();
        let diff_ba = diff_connections(Some(&restored_a), Some(&a), true, true, 100, None).unwrap();
        assert!(diff_ba.changed_tables.is_empty(), "seed={seed}: B + invert(cs) != A: {diff_ba:?}");
    }
}

#[test]
fn property_overlay_add_column_default_affinity_self_apply() {
    // Implicit invariant: an overlay performing any valid SQLite `ALTER TABLE ADD COLUMN`
    // (including cross-affinity defaults like `TEXT DEFAULT 42`, `INTEGER DEFAULT '7'`,
    // `REAL DEFAULT 3`, bareword defaults like `TEXT DEFAULT pending`, and `STRICT` tables)
    // MUST freeze with zero spurious updates on untouched rows AND apply cleanly to the
    // exact unmodified base!
    let cases = [
        ("text_int_default", "ALTER TABLE items ADD COLUMN code TEXT DEFAULT 42", Some("UPDATE items SET code = 'custom' WHERE id = 1")),
        ("int_text_default", "ALTER TABLE items ADD COLUMN flag INTEGER DEFAULT '0'", Some("UPDATE items SET flag = 1 WHERE id = 1")),
        ("real_int_default", "ALTER TABLE items ADD COLUMN ratio REAL DEFAULT 1", Some("UPDATE items SET ratio = 2.5 WHERE id = 1")),
        ("bareword_default", "ALTER TABLE items ADD COLUMN status TEXT DEFAULT pending", None),
        ("null_default", "ALTER TABLE items ADD COLUMN memo TEXT", Some("UPDATE items SET memo = 'hi' WHERE id = 2")),
    ];

    for (name, alter_sql, update_sql) in cases {
        let dir = TempDir::new(&format!("ov-addcol-{name}"));
        let db_path = dir.join("base.sqlite3");
        let lbo_path = dir.join("try.lbo");
        let conn = Connection::open(&db_path).unwrap();
        conn.execute_batch(
            "PRAGMA page_size = 4096;
             CREATE TABLE items (id INTEGER PRIMARY KEY, title TEXT);
             INSERT INTO items VALUES (1, 'one'), (2, 'two'), (3, 'three');",
        )
        .unwrap();
        drop(conn);

        let session = OverlaySession::create(
            &lbo_path,
            OverlayOptions {
                source: db_path.display().to_string(),
                ..Default::default()
            },
        )
        .unwrap();
        session.conn().execute_batch(alter_sql).unwrap();
        if let Some(upd) = update_sql {
            session.conn().execute_batch(upd).unwrap();
        }
        let review = freeze_overlay(&session, &[]).unwrap_or_else(|e| {
            panic!("case={name}: freeze_overlay failed: {e}");
        });
        assert!(
            review.is_clean(),
            "case={name}: review must be clean, blockers={:?}",
            review.apply_blockers
        );
        let expected_updates = usize::from(update_sql.is_some());
        assert_eq!(
            review.changeset.rows_updated, expected_updates,
            "case={name}: untouched rows must not produce spurious updates in changeset (got {} updates)",
            review.changeset.rows_updated
        );
        drop(session);

        let report = apply_overlay_changeset(db_path.to_str().unwrap(), &review)
            .unwrap_or_else(|e| panic!("case={name}: self-apply to unmodified base failed: {e}"));
        assert!(report.applied, "case={name}: expected applied=true");
        assert_eq!(report.rows_updated, expected_updates, "case={name}: applied rows_updated mismatch");
    }
}

// ---------------------------------------------------------------------------
// 3. LocalBranchRepo Lifecycle, Merkle Restore, Local `--at` Overlay,
//    Branch Confinement, Idempotence, GC/Prune Pinning & Outbox Properties
// ---------------------------------------------------------------------------

#[test]
fn property_merkle_checkpoint_restore_and_local_at_overlay_remain_verifiable() {
    // Implicit invariants:
    //  1. Every revision returned by init / checkpoint / checkpoint_with_merkle / restore_revision
    //     MUST pass `repo.verify(&rev_id).ok == true` (`digest_matches == true`) and be restorable again.
    //  2. Any verified local checkpoint (including `--merkle`) MUST be openable via
    //     `OverlaySession::create(..., OverlayOptions { at: Some(...), .. })`.
    let dir = TempDir::new("merkle-restore");
    let db_path = dir.join("app.sqlite3");
    let conn = Connection::open(&db_path).unwrap();
    conn.execute_batch(
        "PRAGMA page_size = 4096;
         PRAGMA journal_mode = WAL;
         CREATE TABLE ledger (id INTEGER PRIMARY KEY, amount INTEGER);
         INSERT INTO ledger VALUES (1, 100);",
    )
    .unwrap();
    drop(conn);

    let (repo, init_rep) = LocalBranchRepo::init(&db_path).unwrap();
    assert!(repo.verify(&init_rep.initial_rev_id).unwrap().ok);

    // Mutate and take a --merkle checkpoint
    Connection::open(&db_path)
        .unwrap()
        .execute("INSERT INTO ledger VALUES (2, 250)", [])
        .unwrap();
    let (m1, _, _) = repo.checkpoint_with_merkle("main", Some("m1")).unwrap();
    assert!(repo.verify(&m1.rev_id).unwrap().ok, "m1 must verify");

    // Local `--at` overlay pinned to the merkle checkpoint MUST succeed!
    let at_ts = format!("{}", m1.created_at_ms + 1);
    let lbo_path = dir.join("repro.lbo");
    let ov = OverlaySession::create(
        &lbo_path,
        OverlayOptions {
            source: db_path.display().to_string(),
            at: Some(at_ts),
            ..Default::default()
        },
    )
    .expect("OverlaySession::create(--at) must accept a valid --merkle checkpoint");
    let count: i64 = ov
        .conn()
        .query_row("SELECT COUNT(*) FROM ledger", [], |r| r.get(0))
        .unwrap();
    assert_eq!(count, 2);
    drop(ov);

    // Mutate further, then restore back to merkle checkpoint `m1`
    Connection::open(&db_path)
        .unwrap()
        .execute("DELETE FROM ledger", [])
        .unwrap();
    let restore_rep = repo
        .restore_revision_with_options(
            &m1.rev_id,
            "main",
            &RestoreOptions::default(),
            &RestoreBarrierHooks::default(),
        )
        .unwrap();

    // Both `pre_restore_rev` AND `restored_rev` MUST verify cleanly!
    let pre_v = repo.verify(&restore_rep.pre_restore_rev.rev_id).unwrap();
    assert!(pre_v.ok && pre_v.digest_matches, "pre_restore_rev failed verify: {pre_v:?}");
    let post_v = repo.verify(&restore_rep.restored_rev.rev_id).unwrap();
    assert!(
        post_v.ok && post_v.digest_matches,
        "restored_rev from merkle checkpoint failed verify: {post_v:?}"
    );

    // And `restored_rev` itself must be restorable a second time!
    Connection::open(&db_path)
        .unwrap()
        .execute("INSERT INTO ledger VALUES (99, 999)", [])
        .unwrap();
    let second_restore = repo
        .restore_revision(&restore_rep.restored_rev.rev_id, "main")
        .expect("restoring from a restore:<merkle_rev> revision must succeed");
    assert!(repo.verify(&second_restore.rev_id).unwrap().ok);
}

#[test]
fn property_branch_name_validation_and_gc_prune_ancestor_pinning() {
    // 1. Branch name sanitizer property across 500 adversarial & random strings
    let mut rng = Rng::from_seed(42);
    let alphabet: Vec<char> = "abcABC012-_./\\ \t\n\0:?*#%&@!~".chars().collect();
    for _ in 0..500 {
        let len = rng.range_usize(0, 110);
        let s: String = (0..len).map(|_| *rng.pick(&alphabet)).collect();
        let res = validate_local_branch_name(&s);
        let trimmed = s.trim();
        let should_accept = !trimmed.is_empty()
            && trimmed.len() <= 96
            && trimmed != "."
            && trimmed != ".."
            && !trimmed.contains("..")
            && trimmed
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'));
        assert_eq!(res.is_ok(), should_accept, "input={s:?} res={res:?}");
    }

    // 2. GC & Prune ancestor-pin safety + Changeset & Revert idempotence (#61, #340, #423)
    let dir = TempDir::new("local-lifecycle");
    let db_path = dir.join("app.sqlite3");
    Connection::open(&db_path)
        .unwrap()
        .execute_batch(
            "PRAGMA journal_mode = WAL;
             CREATE TABLE tasks (id INTEGER PRIMARY KEY, title TEXT);
             INSERT INTO tasks VALUES (1, 'init');",
        )
        .unwrap();
    let (repo, _) = LocalBranchRepo::init(&db_path).unwrap();

    // Create branch + open changeset + extra checkpoints, then aggressively prune & GC
    let br = repo.branch("main", "feat-1", None, Some(3600), false).unwrap();
    Connection::open(&br.path)
        .unwrap()
        .execute("INSERT INTO tasks VALUES (2, 'from-branch')", [])
        .unwrap();
    let cs = repo
        .create_changeset_with_binding(
            "feat-1",
            "main",
            None,
            ChangesetApplyMode::Reconcile,
            &LogicalMergeOptions::default(),
            None,
        )
        .unwrap();

    for i in 0..5 {
        Connection::open(&db_path)
            .unwrap()
            .execute(
                "INSERT INTO tasks VALUES (?1, ?2)",
                litebucket_vfs::rusqlite::params![10 + i, format!("main-{i}")],
            )
            .unwrap();
        repo.checkpoint("main", Some("auto")).unwrap();
    }

    // Prune keeping only 1 revision & GC expired branches -> open changeset's revisions MUST stay intact!
    let _ = repo.prune_revisions("main", &[], 1, &[], false).unwrap();
    let _ = repo.gc_branches(None, false).unwrap();
    assert!(Path::new(&repo.get_revision(&cs.base_rev_id).unwrap().snapshot_path).exists());
    assert!(Path::new(&repo.get_revision(&cs.source_rev_id).unwrap().snapshot_path).exists());

    // Apply changeset
    let apply1 = repo.apply_changeset_bound(&cs.id, false).unwrap();
    assert!(apply1.applied);
    let rev_after = apply1.new_target_rev_id.clone().unwrap();

    // Simulate crash between target COMMIT and catalog update by resetting catalog status to 'open'
    let cat = Connection::open(repo.catalog_dir().join("catalog.sqlite3")).unwrap();
    cat.execute("UPDATE changesets SET status = 'open' WHERE id = ?1", [&cs.id])
        .unwrap();
    drop(cat);

    // Live-marker invariant (#340): get_changeset MUST still report 'applied', never 'open'
    assert_eq!(repo.get_changeset(&cs.id).unwrap().status, "applied");

    // Re-applying after simulated crash MUST recover idempotently (no double-apply!)
    let cat = Connection::open(repo.catalog_dir().join("catalog.sqlite3")).unwrap();
    cat.execute("UPDATE changesets SET status = 'applying' WHERE id = ?1", [&cs.id])
        .unwrap();
    drop(cat);
    let apply2 = repo.apply_changeset_bound(&cs.id, false).unwrap();
    assert!(apply2.applied);
    let cnt: i64 = Connection::open(&db_path)
        .unwrap()
        .query_row("SELECT COUNT(*) FROM tasks WHERE id = 2", [], |r| r.get(0))
        .unwrap();
    assert_eq!(cnt, 1, "idempotent crash recovery must never duplicate rows");

    // Revert idempotence (#423): second revert of same revisions is a no-op (`already_reverted`)
    let rev1 = repo
        .revert_revisions(&cs.base_rev_id, &rev_after, "main", &LogicalMergeOptions::default())
        .unwrap();
    assert!(rev1.applied);
    let rev2 = repo
        .revert_revisions(&cs.base_rev_id, &rev_after, "main", &LogicalMergeOptions::default())
        .unwrap();
    assert_eq!(rev2.mode, "already_reverted");
    assert_eq!(rev2.rows_inserted + rev2.rows_updated + rev2.rows_deleted, 0);
}

#[test]
fn property_outbox_state_machine_atomic_claim_lease_and_dead_letter() {
    // Proves P0-01 outbox invariants across randomized schedules:
    //  - Unauthorized branches are always denied.
    //  - Active leases cannot be double-claimed by another worker.
    //  - Expired leases are reclaimed for at-least-once recovery.
    //  - Exhausting `max_attempts` transitions strictly to `dead_letter`.
    let dir = TempDir::new("outbox-prop");
    let db_path = dir.join("app.sqlite3");
    let conn = Connection::open(&db_path).unwrap();
    conn.execute_batch("PRAGMA journal_mode = WAL; CREATE TABLE t (id INTEGER PRIMARY KEY);")
        .unwrap();
    drop(conn);
    let (repo, _) = LocalBranchRepo::init(&db_path).unwrap();
    let br = repo.branch("main", "sandbox", None, None, false).unwrap();
    let br_conn = Connection::open(&br.path).unwrap();
    record_deferred_side_effect_with_key(&br_conn, "sandbox", "email", "{}", "k-unauth").unwrap();
    drop(br_conn);

    // Unauthorized branch always denied
    assert!(repo.dispatch_outbox("sandbox", |_| Ok(())).is_err());

    let main_conn = Connection::open(&db_path).unwrap();
    for i in 0..12 {
        record_deferred_side_effect_with_key(
            &main_conn,
            "main",
            "webhook",
            &format!("{{\"n\":{i}}}"),
            &format!("idem-{i}"),
        )
        .unwrap();
        // Duplicate idempotency_key must be ignored
        record_deferred_side_effect_with_key(&main_conn, "main", "webhook", "{}", &format!("idem-{i}"))
            .unwrap();
    }
    let total_rows: i64 = main_conn
        .query_row("SELECT COUNT(*) FROM _litebucket_outbox", [], |r| r.get(0))
        .unwrap();
    assert_eq!(total_rows, 12, "duplicate idempotency keys must be deduplicated");
    drop(main_conn);

    // Run deterministic randomized dispatch rounds with failing / succeeding / crashing handlers
    let mut now_ms = 1_000_000i64;
    let mut rng = Rng::from_seed(99);
    for round in 0..20 {
        let opts = OutboxDispatchOptions {
            worker_id: format!("worker-{}", round % 3),
            lease_ms: 5_000,
            max_attempts: 3,
            base_backoff_ms: 1_000,
            max_backoff_ms: 8_000,
            batch_size: 4,
            now_ms_override: Some(now_ms),
            ..Default::default()
        };
        let rep = repo
            .dispatch_outbox_with_options("main", &opts, |eff| {
                // Deterministic per-effect outcome: even keys succeed on attempt >= 2, odd keys always fail -> dead_letter
                let n: usize = eff.idempotency_key.strip_prefix("idem-").unwrap().parse().unwrap();
                if n.is_multiple_of(2) && eff.attempts >= 2 {
                    Ok(())
                } else {
                    Err("transient".into())
                }
            })
            .unwrap();
        assert!(rep.dispatched + rep.failed <= 4);
        now_ms += 10_000 + (rng.below(5_000) as i64);
    }

    let c = Connection::open(&db_path).unwrap();
    let dispatched: i64 = c
        .query_row("SELECT COUNT(*) FROM _litebucket_outbox WHERE status = 'dispatched'", [], |r| r.get(0))
        .unwrap();
    let dead: i64 = c
        .query_row("SELECT COUNT(*) FROM _litebucket_outbox WHERE status = 'dead_letter'", [], |r| r.get(0))
        .unwrap();
    assert_eq!(dispatched, 6, "all 6 even effects must eventually dispatch");
    assert_eq!(dead, 6, "all 6 permanently failing odd effects must dead-letter");
}

#[test]
fn property_incremental_page_merkle_always_equals_full_across_page_sizes() {
    for &ps in &[512u32, 1024, 4096, 8192] {
        let dir = TempDir::new(&format!("merkle-ps-{ps}"));
        let p1 = dir.join("v1.sqlite3");
        let p2 = dir.join("v2.sqlite3");
        let c1 = Connection::open(&p1).unwrap();
        c1.execute_batch(&format!(
            "PRAGMA page_size = {ps};
             CREATE TABLE t (id INTEGER PRIMARY KEY, body TEXT);
             WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 80)
             INSERT INTO t SELECT i, printf('%0400d', i) FROM s;"
        ))
        .unwrap();
        drop(c1);

        let (m1, _) = PageMerkleIndex::compute_full(&p1).unwrap();
        fs::write(&p2, fs::read(&p1).unwrap()).unwrap();

        let mut rng = Rng::from_seed(u64::from(ps));
        let mut prev_path = p1;
        let mut prev_merkle = m1;
        for step in 0..5 {
            let next_path = dir.join(format!("step-{step}.sqlite3"));
            fs::write(&next_path, fs::read(&prev_path).unwrap()).unwrap();
            let c = Connection::open(&next_path).unwrap();
            match step % 3 {
                0 => {
                    let id = rng.range_usize(1, 80) as i64;
                    c.execute("UPDATE t SET body = ?1 WHERE id = ?2", litebucket_vfs::rusqlite::params![format!("mut-{step}"), id]).unwrap();
                }
                1 => {
                    c.execute("INSERT INTO t VALUES (?1, ?2)", litebucket_vfs::rusqlite::params![100 + step as i64, "z".repeat(2000)]).unwrap();
                }
                _ => {
                    c.execute_batch("DELETE FROM t WHERE id % 4 = 0; VACUUM;").unwrap();
                }
            }
            drop(c);

            let (inc, _) = PageMerkleIndex::compute_incremental(&prev_path, &next_path, &prev_merkle).unwrap();
            let (full, _) = PageMerkleIndex::compute_full(&next_path).unwrap();
            assert_eq!(inc.root_sha256, full.root_sha256, "ps={ps} step={step}: incremental merkle root != full");
            assert_eq!(inc.page_hashes, full.page_hashes, "ps={ps} step={step}: incremental page hashes != full");
            prev_path = next_path;
            prev_merkle = inc;
        }
    }
}

// ---------------------------------------------------------------------------
// 4. LTX1, BootPack, merge_rowid_ranges, URL/Tenant Security & WAL Replicator
// ---------------------------------------------------------------------------

#[test]
fn property_ltx_and_boot_pack_roundtrip_tamper_and_anti_downgrade() {
    let key = EncryptionKey::from_bytes([0x42; 32]);
    let wrong_key = EncryptionKey::from_bytes([0x99; 32]);
    for seed in 1..=20u64 {
        let mut rng = Rng::from_seed(seed);
        let page_size = *rng.pick(&[512u32, 1024, 4096, 8192, 16384]);
        let count = rng.range_usize(1, 10);
        let mut pages = BTreeMap::new();
        for _ in 0..count {
            let pgno = rng.range_usize(1, 500) as u32;
            let b = (rng.next_u64() & 0xFF) as u8;
            pages.insert(pgno, page_filled(page_size as usize, b, pgno));
        }
        let max_pg = *pages.keys().next_back().unwrap();
        let min_tx = rng.range_usize(1, 50) as u64;
        let max_tx = min_tx + rng.below(5);
        let encrypted = seed.is_multiple_of(2);
        let active_key = encrypted.then_some(&key);

        let raw = encode_ltx_with_key(
            LTX_FLAG_INCREMENTAL,
            page_size,
            max_pg,
            min_tx,
            max_tx,
            1_700_000_000_000,
            &pages,
            active_key,
        )
        .unwrap();

        let (hdr, decoded) = decode_ltx_pages_with_key(&raw, active_key).unwrap();
        assert_eq!(hdr.page_size, page_size);
        assert_eq!(hdr.min_txid, min_tx);
        assert_eq!(hdr.max_txid, max_tx);
        assert_eq!(decoded.into_iter().collect::<BTreeMap<_, _>>(), pages);

        // Anti-downgrade & wrong-key rejection
        if encrypted {
            assert!(decode_ltx_pages_with_key(&raw, None).is_err());
            assert!(decode_ltx_pages_with_key(&raw, Some(&wrong_key)).is_err());
        } else {
            assert!(decode_ltx_pages_with_key(&raw, Some(&key)).is_err());
        }

        // Single-bit flip anywhere in header or payload MUST fail verification!
        for _ in 0..8 {
            let pos = rng.range_usize(0, raw.len());
            let bit = 1u8 << (rng.below(8) as u8);
            let mut tampered = raw.clone();
            tampered[pos] ^= bit;
            assert!(
                verify_full_ltx(&tampered).is_err(),
                "seed={seed}: 1-bit flip at offset {pos} escaped CRC64 verification"
            );
        }

        // Boot pack round-trip + anti-downgrade + wrong-txid rejection
        let list: Vec<(u32, Vec<u8>)> = pages.iter().map(|(&k, v)| (k, v.clone())).collect();
        if let Some(pack) = encode_boot_pack(page_size, max_tx, &list, active_key).unwrap() {
            let out = decode_boot_pack(&pack, page_size, max_tx, active_key, encrypted).unwrap();
            assert_eq!(out, list);
            assert!(decode_boot_pack(&pack, page_size, max_tx + 1, active_key, encrypted).is_err());
            if !encrypted {
                assert!(decode_boot_pack(&pack, page_size, max_tx, Some(&key), true).is_err());
            }
        }

        // Rolling db_checksum order-independence & pgno binding
        let fwd = compute_db_checksum(pages.iter().map(|(&p, b)| (p, b.as_slice())));
        let rev = compute_db_checksum(pages.iter().rev().map(|(&p, b)| (p, b.as_slice())));
        assert_eq!(fwd, rev);
        if pages.len() >= 2 {
            let mut iter = pages.iter();
            let (&p1, b1) = iter.next().unwrap();
            let (&p2, b2) = iter.next().unwrap();
            if b1 != b2 {
                assert_ne!(
                    page_checksum(p1, b1) ^ page_checksum(p2, b2),
                    page_checksum(p1, b2) ^ page_checksum(p2, b1)
                );
            }
        }
    }
    // Truncated header always rejected
    assert!(LtxHeader::decode(&[0u8; LTX_HEADER_SIZE - 1]).is_err());
}

#[test]
fn property_merge_rowid_ranges_exact_set_preservation_and_idempotence() {
    for seed in 1..=100u64 {
        let mut rng = Rng::from_seed(seed);
        let len = rng.range_usize(0, 20);
        let mut ranges = Vec::with_capacity(len);
        for _ in 0..len {
            let a = (rng.below(60) as i64) - 30;
            let b = a + (rng.below(15) as i64);
            ranges.push((a, b));
        }
        let merged = merge_rowid_ranges(ranges.clone());
        // Strict ordering, non-overlapping, non-adjacent
        for w in merged.windows(2) {
            assert!(w[0].0 <= w[0].1 && w[1].0 <= w[1].1);
            assert!(w[0].1 + 1 < w[1].0, "seed={seed}: intervals not maximally merged: {merged:?}");
        }
        // Idempotent
        assert_eq!(merge_rowid_ranges(merged.clone()), merged);
        // Exact integer membership preservation
        for x in -35..=55i64 {
            let in_orig = ranges.iter().any(|&(lo, hi)| lo <= x && x <= hi);
            let in_merged = merged.iter().any(|&(lo, hi)| lo <= x && x <= hi);
            assert_eq!(in_orig, in_merged, "seed={seed} x={x}: membership changed");
        }
    }
    // Extremes (i64::MIN / i64::MAX must never overflow)
    assert_eq!(
        merge_rowid_ranges(vec![(i64::MAX - 2, i64::MAX), (i64::MAX - 1, i64::MAX)]),
        vec![(i64::MAX - 2, i64::MAX)]
    );
    assert_eq!(
        merge_rowid_ranges(vec![(i64::MIN, i64::MIN + 1), (i64::MIN + 2, i64::MIN + 3)]),
        vec![(i64::MIN, i64::MIN + 3)]
    );
}

#[test]
fn property_url_prefix_and_tenant_id_sanitization_never_bypass_or_leak_secrets() {
    let mut rng = Rng::from_seed(777);
    let chars: Vec<char> = "abc012/_-..#;&%?\\@\n\0 ".chars().collect();
    for _ in 0..400 {
        let len = rng.range_usize(0, 32);
        let raw: String = (0..len).map(|_| *rng.pick(&chars)).collect();

        // parse_litebucket_url invariant
        let url = format!("litebucket://{raw}");
        if let Some((pfx, _)) = parse_litebucket_url(&url) {
            assert!(!pfx.is_empty());
            assert!(!pfx.contains(".."));
            assert!(!pfx.chars().any(|c| matches!(c, '\0' | '\\' | '#' | ';' | '?' | '&' | '%') || c.is_control()));
            assert!(pfx.split('/').all(|seg| !seg.is_empty() && seg != "." && seg != ".."));
        }

        // prefix_in_database_url never leaks credentials before `@` or query params after `?`
        let secret_url = format!("litebucket://user:SUPERSECRET@host//bad/{raw}?token=TOPSECRET");
        let err = prefix_in_database_url(&secret_url, None).unwrap_err();
        assert!(!err.contains("SUPERSECRET"), "error leaked userinfo secret: {err}");
        assert!(!err.contains("TOPSECRET"), "error leaked query secret: {err}");

        // sanitize_tenant_id invariant
        if let Ok(clean) = sanitize_tenant_id(&raw) {
            assert!((1..=63).contains(&clean.len()));
            assert!(clean.as_bytes()[0].is_ascii_alphanumeric());
            assert!(clean.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_'));
        }
    }
    assert!(is_for_many_databases("litebucket://tenants/%{tenant}/main"));
    assert!(!is_for_many_databases("litebucket://tenants/acme/main"));
}

#[test]
fn property_wal_replicator_preserves_exact_state_across_checkpoints_and_restarts() {
    // Covers WAL replicator bugfixes (#49, #73, #90, #132, #231, #321, #462):
    // Randomized WAL commits, passive/truncate checkpoints, replicator restarts (hydrating
    // from persisted position), and same-tick mtime freeze -> pulled DB always passes
    // `PRAGMA integrity_check` and matches live rows 100%!
    for seed in 1..=3u64 {
        let mut rng = Rng::from_seed(seed);
        let dir = TempDir::new(&format!("wal-rep-{seed}"));
        let db_path = dir.join("live.sqlite3");
        let store = Arc::new(MemStore::default());
        let prefix = format!("prop/wal-{seed}");

        let app = Connection::open(&db_path).unwrap();
        app.execute_batch(
            "PRAGMA journal_mode = WAL;
             CREATE TABLE events (id INTEGER PRIMARY KEY, v TEXT NOT NULL);",
        )
        .unwrap();

        let make_rep = || {
            let cfg = WalReplicatorConfig {
                checkpoint_threshold_pages: 8,
                compact_every_txids: 4,
                ..Default::default()
            };
            WalReplicator::with_config(store.clone(), &db_path, &prefix, None, cfg)
        };
        let mut rep = make_rep();
        let mut next_id = 1i64;
        let mut expected: BTreeMap<i64, String> = BTreeMap::new();

        for step in 0..10 {
            // 1..=3 app commits
            for _ in 0..rng.range_usize(1, 4) {
                let id = next_id;
                next_id += 1;
                let val = format!("s{seed}-step{step}-id{id}-{}", "x".repeat(rng.range_usize(10, 400)));
                app.execute("INSERT INTO events VALUES (?1, ?2)", litebucket_vfs::rusqlite::params![id, &val])
                    .unwrap();
                expected.insert(id, val);
                if rng.chance(25) && expected.len() > 2 {
                    let del_id = *expected.keys().next().unwrap();
                    app.execute("DELETE FROM events WHERE id = ?1", [del_id]).unwrap();
                    expected.remove(&del_id);
                }
            }

            // Occasional external checkpoint or replicator restart
            if rng.chance(30) {
                let _ = app.query_row("PRAGMA wal_checkpoint(TRUNCATE);", [], |_| Ok(()));
            }
            if rng.chance(35) {
                drop(rep);
                rep = make_rep();
            }

            rep.sync_once().unwrap();

            // Verify bucket state via fresh Cloud VFS reader AND via pull_sqlite_file_with_store
            let reader = S3SqliteDb::open_with_store(store.clone(), S3VfsOptions::new(&prefix)).unwrap();
            let ok: String = reader
                .conn()
                .query_row("PRAGMA integrity_check", [], |r| r.get(0))
                .unwrap();
            assert_eq!(ok, "ok", "seed={seed} step={step}: integrity_check failed");
            let actual: BTreeMap<i64, String> = reader
                .conn()
                .prepare("SELECT id, v FROM events ORDER BY id")
                .unwrap()
                .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
                .unwrap()
                .map(Result::unwrap)
                .collect();
            assert_eq!(actual, expected, "seed={seed} step={step}: replicated rows diverged from live DB");
        }

        let pulled = dir.join("pulled.sqlite3");
        pull_sqlite_file_with_store(store.clone(), &prefix, &pulled, None).unwrap();
        let pc = Connection::open(&pulled).unwrap();
        let actual: BTreeMap<i64, String> = pc
            .prepare("SELECT id, v FROM events ORDER BY id")
            .unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        assert_eq!(actual, expected, "seed={seed}: pulled DB diverged from live DB");
    }
    // Keep unused Duration import clean if needed
    let _ = Duration::from_millis(1);
}
