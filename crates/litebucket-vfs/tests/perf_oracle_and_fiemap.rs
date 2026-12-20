//! Soundness Oracle Proof for Linux `FIEMAP` Extent-Diffing & B-Tree Leaf-Page `rowid` Narrowing.
//!
//! Runs a 30-seed randomized fuzz oracle over multi-page SQLite B-trees (INTEGER PK, TEXT PK,
//! composite PK, implicit `_rowid_`, and `WITHOUT ROWID`) with inserts, updates, deletes, leaf
//! splits, full-leaf range deletions, and TEXT-PK delete+reinsert at new rowids — asserting
//! **100% byte-for-byte equivalence** between:
//! 1. `FIEMAP`-accelerated `diff_sqlite_file_pages_with_stats` vs brute-force byte comparison.
//! 2. B-tree leaf-page `rowid`-narrowed `diff_connections_scoped` vs brute-force full-DB diff.
//! 3. B-tree leaf-page `rowid`-narrowed `plan_three_way_merge` vs brute-force full-DB 3-way merge.

use std::collections::BTreeSet;
use std::fs;
use std::path::Path;

use litebucket_vfs::rusqlite::Connection;
use litebucket_vfs::{
    LocalBranchRepo, LogicalMergeOptions, TableRowScope, compute_dirty_scope_from_modified_pages,
    diff_connections, diff_connections_scoped, diff_sqlite_file_pages_with_stats,
    merge_dirty_scopes, plan_three_way_merge,
};

struct XorShift64(u64);
impl XorShift64 {
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }
    fn range(&mut self, hi: u64) -> u64 {
        self.next() % hi.max(1)
    }
}

fn brute_force_diff_pages(a: &Path, b: &Path, page_size: usize) -> BTreeSet<u32> {
    let ba = fs::read(a).unwrap();
    let bb = fs::read(b).unwrap();
    let max_pages = ba.len().max(bb.len()).div_ceil(page_size);
    let mut out = BTreeSet::new();
    for p in 0..max_pages {
        let s = p * page_size;
        let sa = if s < ba.len() {
            &ba[s..(s + page_size).min(ba.len())]
        } else {
            &[]
        };
        let sb = if s < bb.len() {
            &bb[s..(s + page_size).min(bb.len())]
        } else {
            &[]
        };
        if sa != sb {
            out.insert(p as u32 + 1);
        }
    }
    out
}

fn read_page(path: &Path, pgno: u32) -> Option<Vec<u8>> {
    use std::io::{Read as _, Seek as _};
    let mut f = fs::File::open(path).ok()?;
    let offset = (pgno as u64 - 1) * 4096;
    f.seek(std::io::SeekFrom::Start(offset)).ok()?;
    let mut buf = vec![0u8; 4096];
    f.read_exact(&mut buf).ok()?;
    Some(buf)
}

#[test]
fn fiemap_and_btree_rowid_narrowing_30_seed_randomized_oracle_proof() {
    let dir = std::env::temp_dir().join(format!(
        "lb-perf-oracle-{}",
        uuid::Uuid::new_v4().simple()
    ));
    fs::create_dir_all(&dir).unwrap();
    let db_path = dir.join("oracle.sqlite3");

    // Seed multi-page B-trees (~30+ leaf pages each) across ALL 5 SQLite table archetypes!
    {
        let conn = Connection::open(&db_path).unwrap();
        conn.execute_batch(
            "PRAGMA page_size = 4096;
             PRAGMA journal_mode = WAL;
             CREATE TABLE int_pk (id INTEGER PRIMARY KEY, a TEXT, b INT, pad TEXT);
             CREATE TABLE txt_pk (code TEXT PRIMARY KEY, val TEXT, pad TEXT);
             CREATE TABLE comp_pk (tenant TEXT, seq INT, status TEXT, pad TEXT, PRIMARY KEY (tenant, seq));
             CREATE TABLE no_pk (label TEXT, score INT, pad TEXT);
             CREATE TABLE wr_tbl (k TEXT PRIMARY KEY, v INT, pad TEXT) WITHOUT ROWID;
             CREATE TABLE untouched_big (id INTEGER PRIMARY KEY, pad TEXT);",
        )
        .unwrap();
        let pad = "X".repeat(220);
        conn.execute_batch("BEGIN;").unwrap();
        for i in 1..=1500i64 {
            conn.execute(
                "INSERT INTO int_pk VALUES (?1, ?2, ?3, ?4)",
                (i, format!("a-{i}"), i * 10, &pad),
            )
            .unwrap();
            conn.execute(
                "INSERT INTO txt_pk VALUES (?1, ?2, ?3)",
                (format!("K-{i:05}"), format!("v-{i}"), &pad),
            )
            .unwrap();
            conn.execute(
                "INSERT INTO comp_pk VALUES (?1, ?2, 'open', ?3)",
                (format!("t{}", i % 5), i, &pad),
            )
            .unwrap();
            conn.execute(
                "INSERT INTO no_pk VALUES (?1, ?2, ?3)",
                (format!("lbl-{i}"), i, &pad),
            )
            .unwrap();
            conn.execute(
                "INSERT INTO wr_tbl VALUES (?1, ?2, ?3)",
                (format!("W-{i:05}"), i, &pad),
            )
            .unwrap();
            conn.execute(
                "INSERT INTO untouched_big VALUES (?1, ?2)",
                (i, &pad),
            )
            .unwrap();
        }
        conn.execute_batch("COMMIT; PRAGMA wal_checkpoint(TRUNCATE);")
            .unwrap();
    }

    let (repo, init) = LocalBranchRepo::init(&db_path).unwrap();
    let base_rev = repo.get_revision(&init.initial_rev_id).unwrap();
    let base_path = std::path::PathBuf::from(&base_rev.snapshot_path);

    let mut narrowed_hits = 0usize;
    let pad_new = "Y".repeat(220);

    for seed in 1..=30u64 {
        let mut rng = XorShift64(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15).wrapping_add(1));
        let t_name = format!("tgt-{seed}");
        let b_name = format!("br-{seed}");
        repo.branch("main", &t_name, Some(&init.initial_rev_id), None, true)
            .unwrap();
        repo.branch("main", &b_name, Some(&init.initial_rev_id), None, true)
            .unwrap();
        let t_path = repo.branch_path(&t_name).unwrap();
        let b_path = repo.branch_path(&b_name).unwrap();

        let mutate = |path: &Path, rng: &mut XorShift64, tag: &str| {
            let c = Connection::open(path).unwrap();
            let ops = 1 + rng.range(6);
            c.execute_batch("BEGIN;").unwrap();
            for step in 0..ops {
                match rng.range(8) {
                    // Sparse update on int_pk
                    0 => {
                        let id = 1 + rng.range(1500) as i64;
                        if rng.range(2) == 0 {
                            c.execute(
                                "UPDATE int_pk SET a = ?1 WHERE id = ?2",
                                (format!("{tag}-s{step}"), id),
                            )
                            .unwrap();
                        } else {
                            c.execute(
                                "UPDATE int_pk SET b = ?1 WHERE id = ?2",
                                (-(id + step as i64), id),
                            )
                            .unwrap();
                        }
                    }
                    // Insert new row (possibly splitting rightmost leaf)
                    1 => {
                        let id = 2000 + (seed * 100 + step) as i64;
                        c.execute(
                            "INSERT OR REPLACE INTO int_pk VALUES (?1, ?2, ?3, ?4)",
                            (id, format!("{tag}-ins"), id, &pad_new),
                        )
                        .unwrap();
                    }
                    // Delete a contiguous range (can empty and free an entire leaf page!)
                    2 => {
                        let start = 1 + rng.range(1400) as i64;
                        let count = 1 + rng.range(25) as i64;
                        c.execute(
                            "DELETE FROM int_pk WHERE id BETWEEN ?1 AND ?2",
                            (start, start + count),
                        )
                        .unwrap();
                    }
                    // TEXT PK delete + reinsert at brand-new _rowid_!
                    3 => {
                        let id = 1 + rng.range(1500) as i64;
                        let k = format!("K-{id:05}");
                        c.execute("DELETE FROM txt_pk WHERE code = ?1", [&k])
                            .unwrap();
                        c.execute(
                            "INSERT INTO txt_pk VALUES (?1, ?2, ?3)",
                            (&k, format!("{tag}-reins-{step}"), &pad_new),
                        )
                        .unwrap();
                    }
                    // Composite PK sparse update
                    4 => {
                        let id = 1 + rng.range(1500) as i64;
                        c.execute(
                            "UPDATE comp_pk SET status = ?1 WHERE tenant = ?2 AND seq = ?3",
                            (format!("{tag}-st"), format!("t{}", id % 5), id),
                        )
                        .unwrap();
                    }
                    // Implicit _rowid_ table update
                    5 => {
                        let rid = 1 + rng.range(1500) as i64;
                        c.execute(
                            "UPDATE no_pk SET score = ?1 WHERE _rowid_ = ?2",
                            (9000 + step as i64, rid),
                        )
                        .unwrap();
                    }
                    // WITHOUT ROWID table update (must fall back cleanly to Full!)
                    6 => {
                        let id = 1 + rng.range(1500) as i64;
                        c.execute(
                            "UPDATE wr_tbl SET v = ?1 WHERE k = ?2",
                            (777 + step as i64, format!("W-{id:05}")),
                        )
                        .unwrap();
                    }
                    // Delete from txt_pk
                    _ => {
                        let id = 1 + rng.range(1500) as i64;
                        c.execute("DELETE FROM txt_pk WHERE code = ?1", [format!("K-{id:05}")])
                            .unwrap();
                    }
                }
            }
            c.execute_batch("COMMIT; PRAGMA wal_checkpoint(TRUNCATE);")
                .unwrap();
        };

        mutate(&t_path, &mut rng, "tgt");
        mutate(&b_path, &mut rng, "br");

        // 1. Prove FIEMAP page diff == brute-force byte-by-byte page diff!
        let (p_tgt, _st_t) = diff_sqlite_file_pages_with_stats(&base_path, &t_path).unwrap();
        let (p_br, _st_b) = diff_sqlite_file_pages_with_stats(&base_path, &b_path).unwrap();
        assert_eq!(
            p_tgt,
            brute_force_diff_pages(&base_path, &t_path, 4096),
            "seed {seed}: FIEMAP page diff (base->target) MUST match brute-force!"
        );
        assert_eq!(
            p_br,
            brute_force_diff_pages(&base_path, &b_path, 4096),
            "seed {seed}: FIEMAP page diff (base->branch) MUST match brute-force!"
        );

        let c_base = Connection::open(&base_path).unwrap();
        let c_tgt = Connection::open(&t_path).unwrap();
        let c_br = Connection::open(&b_path).unwrap();

        let s_tgt = compute_dirty_scope_from_modified_pages(
            &c_base,
            &c_tgt,
            &p_tgt,
            |pg| read_page(&base_path, pg),
            |pg| read_page(&t_path, pg),
        )
        .unwrap();
        let s_br = compute_dirty_scope_from_modified_pages(
            &c_base,
            &c_br,
            &p_br,
            |pg| read_page(&base_path, pg),
            |pg| read_page(&b_path, pg),
        )
        .unwrap();

        // Untouched table must ALWAYS be skipped!
        assert!(!s_tgt.dirty_tables.contains("untouched_big"));
        assert!(!s_br.dirty_tables.contains("untouched_big"));
        if s_br
            .row_scopes
            .values()
            .any(|s| matches!(s, TableRowScope::RowidRanges(_)))
        {
            narrowed_hits += 1;
        }

        // 2. Prove narrowed 2-way diff == brute-force full-DB diff!
        let d_opt = diff_connections_scoped(
            Some(&c_base),
            Some(&c_br),
            true,
            true,
            5000,
            Some(&s_br.dirty_tables),
            Some(&s_br.row_scopes),
        )
        .unwrap();
        let d_full = diff_connections(Some(&c_base), Some(&c_br), true, true, 5000, None).unwrap();
        assert_eq!(
            d_opt.changed_tables, d_full.changed_tables,
            "seed {seed}: narrowed diff changed_tables mismatch"
        );
        assert_eq!(
            d_opt.row_diffs, d_full.row_diffs,
            "seed {seed}: narrowed diff row_diffs mismatch"
        );

        // 3. Prove narrowed 3-way merge plan == brute-force full-DB 3-way merge plan!
        let combined = merge_dirty_scopes(s_tgt, s_br);
        let opts_opt = LogicalMergeOptions {
            dirty_tables_hint: Some(combined.dirty_tables),
            dirty_row_scopes_hint: Some(combined.row_scopes),
            ..Default::default()
        };
        let p_opt = plan_three_way_merge(&c_base, &c_tgt, &c_br, &opts_opt).unwrap();
        let p_full =
            plan_three_way_merge(&c_base, &c_tgt, &c_br, &LogicalMergeOptions::default()).unwrap();

        assert_eq!(p_opt.rows_inserted, p_full.rows_inserted, "seed {seed} ins");
        assert_eq!(p_opt.rows_updated, p_full.rows_updated, "seed {seed} upd");
        assert_eq!(p_opt.rows_deleted, p_full.rows_deleted, "seed {seed} del");
        assert_eq!(
            p_opt.columns_merged, p_full.columns_merged,
            "seed {seed} cols"
        );
        assert_eq!(
            p_opt.has_unresolved_conflict, p_full.has_unresolved_conflict,
            "seed {seed} conflict flag"
        );
        assert_eq!(p_opt.conflicts, p_full.conflicts, "seed {seed} conflicts");

        repo.shred_branch(&t_name).unwrap();
        repo.shred_branch(&b_name).unwrap();
    }

    assert!(
        narrowed_hits >= 20,
        "expected leaf-page rowid narrowing to activate on >= 20/30 seeds, got {narrowed_hits}"
    );
    let _ = fs::remove_dir_all(&dir);
}
