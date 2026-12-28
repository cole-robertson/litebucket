//! MinIO writes `'` as `&#39;` in the list of a folder. A database with one in its name, and others below it, through the real client.
use std::sync::Arc;

use litebucket_cas::{BlockingS3Client, S3Config};
use litebucket_vfs::{S3SqliteDb, S3VfsOptions, list_ltx_history_with_store, shred_prefix_with_store};

#[path = "support/small_s3.rs"]
mod small_s3;

#[test]
fn a_database_with_a_quotation_mark_only_has_its_own_files() {
    let (objects, given) = small_s3::start();
    let endpoint = given.into_iter().find(|(name, _)| *name == "AWS_ENDPOINT_URL").unwrap().1;
    let config = S3Config {
        endpoint,
        bucket: "bucket".into(),
        region: "us-east-1".into(),
        access_key: "k".into(),
        secret_key: "s".into(),
        session_token: None,
        force_path_style: true,
        connect_timeout_ms: 5_000,
        request_timeout_ms: 10_000,
        max_retries: 1,
    };
    let store = Arc::new(BlockingS3Client::new(config).unwrap());
    let open = |name: &str| {
        let mut options = S3VfsOptions::new(name);
        options.retain_txids = 1;
        S3SqliteDb::open_with_store(store.clone(), options).unwrap()
    };
    let names = ["tenants/O'Brien", "tenants/O'Brien/ltx/it's", "tenants/O'Brien/snapshots/it's"];
    for (name, commits) in names.into_iter().zip([3, 9, 5]) {
        let db = open(name);
        db.conn().execute_batch("CREATE TABLE t (name TEXT)").unwrap();
        for _ in 1..commits {
            db.conn().execute("INSERT INTO t VALUES (?1)", [name]).unwrap();
        }
    }
    for compacted in [false, true] {
        for (name, commits) in names.into_iter().zip([3, 9, 5]) {
            let db = open(name);
            let rows = db.conn().query_row("SELECT count(*), count(*) FILTER (WHERE name = ?1) FROM t", [name], |r| Ok((r.get(0)?, r.get(1)?)));
            assert_eq!(rows.unwrap(), (commits - 1, commits - 1), "{name}, compacted: {compacted}");
            let newest = list_ltx_history_with_store(store.clone(), name).unwrap().last().unwrap().txid;
            assert_eq!(newest, commits as u64, "{name}, compacted: {compacted}");
            db.compact_and_gc().unwrap();
        }
    }
    for name in names.into_iter().rev() {
        assert_eq!(shred_prefix_with_store(store.clone(), name).unwrap().remaining_objects, 0, "{name}");
    }
    assert!(objects.lock().unwrap().is_empty());
}
