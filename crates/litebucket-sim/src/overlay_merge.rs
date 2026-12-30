//! Execute the real overlay, SQL merge and conditional Cloud VFS commit against
//! a seeded object store. Switch faults only at deterministic transaction boundaries.
use crate::sim_s3::{SimFaultConfig, SimulatedS3};
use litebucket_vfs::{
    OverlayOptions, OverlaySession, S3SqliteDb, S3VfsOptions, apply_overlay_changeset_with_store,
    freeze_overlay, record_deferred_side_effect_with_key,
};

#[test]
fn moving_cloud_head_partition_and_lost_commit_ack() {
    let bucket = SimulatedS3::new(37, SimFaultConfig::default());
    let prefix = "proof/accounts";
    let open =
        || S3SqliteDb::open_with_store(bucket.oracle_view(), S3VfsOptions::new(prefix)).unwrap();
    let live = open();
    live.conn()
        .execute_batch(
            "BEGIN; CREATE TABLE customers(id INTEGER PRIMARY KEY, email TEXT, cents INTEGER);
         INSERT INTO customers VALUES(1,'alice',100); COMMIT;",
        )
        .unwrap();
    let before = bucket.stats();
    let path = std::env::temp_dir().join(format!("{}.lbo", uuid::Uuid::new_v4()));
    let session = OverlaySession::create_with_store(
        &path,
        OverlayOptions {
            source: format!("litebucket://{prefix}"),
            ..Default::default()
        },
        bucket.node_view("sandbox", true),
        None,
    )
    .unwrap();
    session
        .conn()
        .execute_batch("UPDATE customers SET cents=90 WHERE id=1")
        .unwrap();
    record_deferred_side_effect_with_key(session.conn(), "test", "receipt", "{}", "payment-1")
        .unwrap();
    let review = freeze_overlay(
        &session,
        &["SELECT count(*) FROM customers WHERE cents<0".into()],
    )
    .unwrap();
    drop(session);
    std::fs::remove_file(path).unwrap();
    assert_eq!(before.put_requests, bucket.stats().put_requests);
    assert_eq!(before.delete_requests, bucket.stats().delete_requests);
    live.conn()
        .execute_batch(
            "BEGIN; UPDATE customers SET email='bob' WHERE id=1;
         INSERT INTO customers VALUES(2,'carol',40); COMMIT;",
        )
        .unwrap();
    drop(live);
    let apply = || {
        apply_overlay_changeset_with_store(bucket.node_view("apply", true), prefix, None, &review)
    };
    bucket.set_partitioned("apply", true);
    assert!(apply().is_err());
    bucket.clear_all_partitions();
    assert!(bucket.stats().injected_partition_blocks > 0);
    assert_eq!(
        open()
            .conn()
            .query_row("SELECT cents FROM customers WHERE id=1", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        100
    );
    // Fence the prepared SQL plan: publish another writer's transaction
    // precisely between planning and the first conditional LTX upload.
    bucket.arm_ltx_put_pause();
    std::thread::scope(|scope| {
        let pending = scope.spawn(|| {
            let result = apply();
            bucket.release_ltx_put_pause();
            result
        });
        bucket.wait_ltx_put_entered();
        let writer = open();
        let update = writer
            .conn()
            .execute("UPDATE customers SET email='racing' WHERE id=1", []);
        bucket.release_ltx_put_pause();
        update.unwrap();
        assert!(pending.join().unwrap().is_err());
    });
    assert!(bucket.stats().precondition_failures > 0);
    let state: (i64, i64) = open()
        .conn()
        .query_row(
            "SELECT cents,(SELECT count(*) FROM sqlite_schema WHERE name GLOB '_litebucket_*')
         FROM customers WHERE id=1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(state, (100, 0));
    // S3 persists this conditional PUT and loses its acknowledgment. Inspect
    // the durable result with a new reader, regardless of client outcome.
    // Only from the commit on: without an answer, it doesn't get the write lease.
    bucket.arm_ltx_put_pause();
    let outcome = std::thread::scope(|scope| {
        let pending = scope.spawn(apply);
        bucket.wait_ltx_put_entered();
        bucket.set_faults(SimFaultConfig {
            ambiguous_put_per_mille: 1000,
            ..Default::default()
        });
        bucket.release_ltx_put_pause();
        pending.join().unwrap()
    });
    assert!(bucket.stats().injected_ambiguous_puts > 0, "{outcome:?}");
    bucket.set_faults(SimFaultConfig::default());
    assert!(
        apply().is_err(),
        "a lost acknowledgment must never double-apply"
    );
    let snapshot = open();
    let state: (String, i64, i64, i64, i64) = snapshot
        .conn()
        .query_row(
            "SELECT email,cents,(SELECT count(*) FROM customers),
         (SELECT count(*) FROM _litebucket_outbox WHERE status='pending'),
         (SELECT count(*) FROM _litebucket_applied_changesets)
         FROM customers WHERE id=1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
        )
        .unwrap();
    assert_eq!(state, ("racing".into(), 90, 2, 1, 1));
}
