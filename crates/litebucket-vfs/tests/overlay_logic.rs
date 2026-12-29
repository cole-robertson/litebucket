use std::fs;
use std::path::PathBuf;
use std::time::Instant;

use litebucket_vfs::{
    OverlayChangeset, OverlayOptions, OverlaySession, apply_overlay_changeset, diff_connections,
    diff_overlay, freeze_overlay, record_deferred_side_effect_with_key, rusqlite::Connection,
};

struct Fixture {
    dir: PathBuf,
    path: String,
    live: Connection,
}

impl Fixture {
    fn new() -> Self {
        let dir = std::env::temp_dir().join(format!("overlay-logic-{}", uuid::Uuid::new_v4()));
        fs::create_dir(&dir).unwrap();
        let path = dir.join("live.sqlite3").to_str().unwrap().to_owned();
        let live = Connection::open(&path).unwrap();
        live.execute_batch(
            "PRAGMA page_size=4096; PRAGMA journal_mode=WAL;
             CREATE TABLE accounts(id INTEGER PRIMARY KEY, name TEXT, cents INTEGER);
             INSERT INTO accounts VALUES(1,'Ada',100),(2,'Bill',0);
             CREATE TABLE other(id INTEGER PRIMARY KEY, b BLOB);",
        )
        .unwrap();
        Self { dir, path, live }
    }

    fn branch(&self) -> OverlaySession {
        let opts = OverlayOptions {
            source: self.path.clone(),
            ..Default::default()
        };
        OverlaySession::create(self.dir.join("test.lbo"), opts).unwrap()
    }

    fn verify_rollback(&self) {
        let state: (i64,i64) = self.live.query_row(
            "SELECT cents, (SELECT count(*) FROM sqlite_schema WHERE name GLOB '_litebucket_*') FROM accounts WHERE id=1",
            [], |r| Ok((r.get(0)?, r.get(1)?)),
        ).unwrap();
        assert_eq!(state, (100, 0));
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        if let Ok(store) = OverlaySession::store(self.dir.join("test.lbo")) {
            let state = std::env::var_os("LITEBUCKET_DISK_CACHE_DIR")
                .map(PathBuf::from)
                .or_else(|| {
                    std::env::var_os("XDG_STATE_HOME").map(|p| PathBuf::from(p).join("litebucket"))
                })
                .or_else(|| {
                    std::env::var_os("HOME")
                        .map(|p| PathBuf::from(p).join(".local/state/litebucket"))
                });
            if let Some(dir) = state {
                let _ = fs::remove_file(
                    dir.join("images")
                        .join(format!("{}.lbi", store.header().base_identity)),
                );
            }
        }
        let _ = fs::remove_dir_all(&self.dir);
    }
}

fn draft(f: &Fixture) -> OverlayChangeset {
    let session = f.branch();
    let db = session.conn();
    db.execute_batch("BEGIN; UPDATE accounts SET cents=80 WHERE id=1;")
        .unwrap();
    assert!(diff_overlay(&session).is_err());
    record_deferred_side_effect_with_key(db, "agent", "send_receipt", "{}", "payment:123").unwrap();
    db.execute_batch("COMMIT").unwrap();
    let frozen = freeze_overlay(&session, &["SELECT sum(cents)>100 FROM accounts".into()]).unwrap();
    assert!(frozen.is_clean());
    assert_eq!(frozen.outbox.len(), 1);
    assert_eq!(frozen.changeset.rows_updated, 1);
    assert_eq!(frozen.changeset.rows_inserted, 1);
    let json = serde_json::to_vec(&frozen).unwrap();
    let frozen: OverlayChangeset = serde_json::from_slice(&json).unwrap();
    assert!(frozen.verify_digest());
    frozen
}

#[test]
fn advancing_wal_reconciles_inside_fence_and_promotes_outbox_exactly_once() {
    let f = Fixture::new();
    let review = draft(&f);
    f.live
        .execute_batch(
            "UPDATE accounts SET name='Alice' WHERE id=1; INSERT INTO accounts VALUES(3,'Carol',2)",
        )
        .unwrap();
    let applied = apply_overlay_changeset(&f.path, &review).unwrap();
    assert_eq!(applied.columns_merged, 1);
    assert_eq!(applied.outbox_released, 1);
    let state: (String, i64, i64) = f
        .live
        .query_row(
            "SELECT name, cents, (SELECT count(*) FROM accounts) FROM accounts WHERE id=1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!(state, ("Alice".to_string(), 80, 3));
    assert!(apply_overlay_changeset(&f.path, &review).is_err());
    let count: i64 = f.live.query_row("SELECT count(*) FROM _litebucket_outbox WHERE status='pending' AND idempotency_key='payment:123'",[],|r| r.get(0)).unwrap();
    assert_eq!(count, 1);
}

#[test]
fn conflict_or_live_validation_failure_rolls_back_ddl_rows_and_marker() {
    let f = Fixture::new();
    let review = draft(&f);
    f.live
        .execute_batch("UPDATE accounts SET cents=30 WHERE id=2")
        .unwrap();
    let err = apply_overlay_changeset(&f.path, &review)
        .unwrap_err()
        .to_string();
    assert!(err.contains("invariant"), "{err}");
    f.verify_rollback();
    f.live
        .execute_batch("UPDATE accounts SET cents=70 WHERE id=1")
        .unwrap();
    let err = apply_overlay_changeset(&f.path, &review)
        .unwrap_err()
        .to_string();
    assert!(err.contains("conflict"), "{err}");
    f.live
        .execute_batch("UPDATE accounts SET cents=100 WHERE id=1")
        .unwrap();
    f.verify_rollback();
}

#[test]
fn wrong_target_tamper_and_validator_escape_attempts_are_rejected() {
    let f = Fixture::new();
    let session = f.branch();
    session
        .conn()
        .execute_batch("UPDATE accounts SET cents=42")
        .unwrap();
    for bad in [
        "COMMIT",
        "DELETE FROM accounts RETURNING 0",
        "SELECT 0; COMMIT",
        "SELECT 0 UNION ALL SELECT 1",
        "SELECT ?1",
    ] {
        let review = freeze_overlay(&session, &[bad.into()]).unwrap();
        assert!(!review.is_clean(), "{bad}");
        assert!(apply_overlay_changeset(&f.path, &review).is_err());
    }
    let mut review = freeze_overlay(&session, &[]).unwrap();
    assert!(apply_overlay_changeset(&Fixture::new().path, &review).is_err());
    review.base_db_checksum ^= 1;
    assert!(!review.verify_digest());
    assert!(apply_overlay_changeset(&f.path, &review).is_err());
    f.verify_rollback();
}

#[test]
fn additive_migration_preserves_live_edits_and_indexes() {
    let f = Fixture::new();
    let session = f.branch();
    session
        .conn()
        .execute_batch(
            "ALTER TABLE accounts ADD COLUMN flag INTEGER NOT NULL DEFAULT 0;
         UPDATE accounts SET flag=1 WHERE id=1;
         CREATE INDEX accounts_by_flag ON accounts(flag);",
        )
        .unwrap();
    let review = freeze_overlay(&session, &[]).unwrap();
    assert!(review.is_clean(), "{:?}", review.apply_blockers);
    assert_eq!(review.diff.schema.len(), 2);
    f.live
        .execute_batch("UPDATE accounts SET name='Bob' WHERE id=1")
        .unwrap();
    apply_overlay_changeset(&f.path, &review).unwrap();
    let name: String = f
        .live
        .query_row(
            "SELECT name FROM accounts INDEXED BY accounts_by_flag WHERE flag=1",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(name, "Bob");
}

#[test]
fn an_overlay_brings_user_version() {
    let f = Fixture::new();
    let version = || f.live.query_row("PRAGMA user_version", [], |r| r.get::<_, i64>(0)).unwrap();
    let session = f.branch();
    session.conn().execute_batch("UPDATE accounts SET cents=7 WHERE id=2; PRAGMA user_version=-3").unwrap();
    let review = freeze_overlay(&session, &[]).unwrap();
    assert!(review.is_clean(), "{:?}", review.apply_blockers);
    assert_eq!((review.diff.schema.len(), review.diff.schema[0].name.as_str()), (1, "user_version"));
    // Another migration has run on the target since.
    f.live.execute_batch("PRAGMA user_version=5").unwrap();
    let error = apply_overlay_changeset(&f.path, &review).unwrap_err().to_string();
    assert!(error.contains("user_version changed since the overlay was pinned"), "{error}");
    assert_eq!(version(), 5);
    f.verify_rollback();
    f.live.execute_batch("PRAGMA user_version=0").unwrap();
    apply_overlay_changeset(&f.path, &review).unwrap();
    assert_eq!(version(), -3);
}

#[test]
fn dropped_table_rejects_unreviewed_insert() {
    let f = Fixture::new();
    let session = f.branch();
    session.conn().execute_batch("DROP TABLE other").unwrap();
    let review = freeze_overlay(&session, &[]).unwrap();
    f.live
        .execute_batch("INSERT INTO other VALUES(1,x'fedc')")
        .unwrap();
    assert!(apply_overlay_changeset(&f.path, &review).is_err());
    f.verify_rollback();
}

#[test]
fn sparse_delta_matches_full_scan_without_counting_the_table() {
    let f = Fixture::new();
    f.live
        .execute_batch(
            "WITH RECURSIVE seq(n) AS (VALUES(3) UNION ALL SELECT n+1 FROM seq WHERE n<10000)
         INSERT INTO accounts SELECT n, hex(zeroblob(300)), n FROM seq;
         INSERT INTO other SELECT id, randomblob(200) FROM accounts;",
        )
        .unwrap();
    let session = f.branch();
    session
        .conn()
        .execute_batch("UPDATE accounts SET cents=-cents WHERE id IN(11,5000,9998)")
        .unwrap();
    let start = Instant::now();
    let diff = diff_overlay(&session).unwrap();
    eprintln!(
        "3-row overlay diff {:?}, {} pages in base, {} dirty",
        start.elapsed(),
        session.header().db_size_pages,
        session.dirty_pages().len()
    );
    assert_eq!(diff.logical.tables_skipped, 1);
    assert_eq!(diff.logical.changed_tables[0].base_rows, None);
    let frozen = freeze_overlay(&session, &[]).unwrap();
    assert_eq!(frozen.changeset.rows_updated, 3);
    let full = diff_connections(
        Some(session.base_conn()),
        Some(session.conn()),
        true,
        true,
        usize::MAX,
        None,
    )
    .unwrap();
    assert_eq!(diff.logical.row_diffs, full.row_diffs);
}

#[test]
fn real_blob_and_composite_primary_keys_survive_freeze_and_reconciliation() {
    let f = Fixture::new();
    f.live
        .execute_batch(
            "CREATE TABLE values_by_tenant(
           tenant TEXT, id INTEGER, payload BLOB, amount REAL, note TEXT,
           PRIMARY KEY (tenant,id)
         ) WITHOUT ROWID;
         INSERT INTO values_by_tenant VALUES ('one', 9, x'00ff', 0.3333333333333333, 'old')",
        )
        .unwrap();
    let session = f.branch();
    session
        .conn()
        .execute_batch(
            "UPDATE values_by_tenant SET amount=9e999, payload=x'ffeedd' WHERE tenant='one'",
        )
        .unwrap();
    let review = freeze_overlay(&session, &[]).unwrap();
    let frozen = serde_json::from_slice(&serde_json::to_vec(&review).unwrap()).unwrap();
    f.live
        .execute_batch("UPDATE values_by_tenant SET note='live'")
        .unwrap();
    let applied = apply_overlay_changeset(&f.path, &frozen).unwrap();
    assert_eq!(applied.columns_merged, 1);
    let state: (Vec<u8>, f64, String) = f
        .live
        .query_row(
            "SELECT payload,amount,note FROM values_by_tenant",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!(
        state,
        (vec![255, 238, 221], f64::INFINITY, "live".to_string())
    );
}

#[test]
fn foreign_key_cascade_cannot_erase_unreviewed_live_rows() {
    let f = Fixture::new();
    f.live.execute_batch(
        "CREATE TABLE payments(id INTEGER PRIMARY KEY, account INTEGER REFERENCES accounts(id) ON DELETE CASCADE)",
    ).unwrap();
    let session = f.branch();
    session
        .conn()
        .execute_batch("DELETE FROM accounts WHERE id=1")
        .unwrap();
    let review = freeze_overlay(&session, &[]).unwrap();
    f.live
        .execute_batch("INSERT INTO payments VALUES(15,1)")
        .unwrap();
    assert!(apply_overlay_changeset(&f.path, &review).is_err());
    f.verify_rollback();
    let n: i64 = f
        .live
        .query_row("SELECT count(*) FROM payments", [], |r| r.get(0))
        .unwrap();
    assert_eq!(n, 1);
}

/// A trigger guards that a list never gets shorter than two. In an overlay it's asked, and a row that is out for a moment would mislead it.
#[test]
fn rows_that_exchange_a_unique_value_are_refused_if_a_trigger_looks() {
    let f = Fixture::new();
    f.live
        .execute_batch(
            "CREATE TABLE lists (id INTEGER PRIMARY KEY, position INTEGER UNIQUE); INSERT INTO lists VALUES (1, 1), (2, 2);
             CREATE TRIGGER looks AFTER INSERT ON lists BEGIN SELECT 1; END;",
        )
        .unwrap();
    let session = f.branch();
    session.conn().execute_batch("UPDATE lists SET position = -position; UPDATE lists SET position = 3 + position").unwrap();
    let error = apply_overlay_changeset(&f.path, &freeze_overlay(&session, &[]).unwrap()).unwrap_err().to_string();
    assert!(error.contains("UNIQUE constraint failed: lists.position"), "{error}");
    f.verify_rollback();
}

/// In an overlay, `ON DELETE CASCADE` runs. A row that is taken out for a moment would take its children along, so that's refused.
#[test]
fn rows_that_exchange_a_unique_value_never_cost_their_children() {
    let f = Fixture::new();
    f.live
        .execute_batch(
            "CREATE TABLE lists (id INTEGER PRIMARY KEY, position INTEGER UNIQUE); INSERT INTO lists VALUES (1, 1), (2, 2), (3, 3);
             CREATE TABLE tasks (id INTEGER PRIMARY KEY, list INTEGER REFERENCES lists(id) ON DELETE CASCADE); INSERT INTO tasks VALUES (1, 1), (2, 2), (3, 3);",
        )
        .unwrap();
    for (moved, applied) in [("4 - position", false), ("position + 1", true)] {
        let session = f.branch();
        session.conn().execute_batch(&format!("UPDATE lists SET position = -position; UPDATE lists SET position = (SELECT {moved} FROM (SELECT -lists.position AS position))")).unwrap();
        let review = freeze_overlay(&session, &[]).unwrap();
        let done = apply_overlay_changeset(&f.path, &review);
        assert_eq!(done.is_ok(), applied, "{moved}: {:?}", done.err());
        let there: (String, i64) = f.live.query_row("SELECT (SELECT group_concat(position) FROM (SELECT position FROM lists ORDER BY id)), (SELECT count(*) FROM tasks)", [], |r| Ok((r.get(0)?, r.get(1)?))).unwrap();
        assert_eq!(there, (if applied { "2,3,4" } else { "1,2,3" }.to_string(), 3), "{moved}");
        drop(session);
        for file in fs::read_dir(&f.dir).unwrap().map(|e| e.unwrap().path()) {
            if file.file_name().unwrap().to_str().unwrap().starts_with("test.lbo") {
                fs::remove_file(file).unwrap();
            }
        }
    }
}

#[test]
fn before_trigger_cannot_replace_a_reviewed_write_with_an_unreviewed_one() {
    let f = Fixture::new();
    f.live
        .execute_batch(
            "CREATE TRIGGER divert BEFORE UPDATE OF cents ON accounts WHEN OLD.name='Alice'
             BEGIN
               INSERT INTO other(id) VALUES(OLD.id);
               SELECT RAISE(IGNORE);
             END;",
        )
        .unwrap();
    let review = draft(&f);
    f.live
        .execute_batch("UPDATE accounts SET name='Alice' WHERE id=1")
        .unwrap();

    // The trigger's insert exactly offsets the skipped update in total_changes().
    let err = apply_overlay_changeset(&f.path, &review)
        .unwrap_err()
        .to_string();
    assert!(err.contains("affected 0 rows"), "{err}");
    f.verify_rollback();
    let count: i64 = f
        .live
        .query_row("SELECT count(*) FROM other", [], |r| r.get(0))
        .unwrap();
    assert_eq!(count, 0);
}
