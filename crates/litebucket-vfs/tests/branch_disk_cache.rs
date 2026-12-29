//! What a local branch reads from its parent goes into the branches' disk cache, so the next branch or process needn't download it again.
//! Alone in its process, because it sets a variable.

mod common;

use common::{Bucket, Op};
use litebucket_vfs::{OverlayOptions, OverlaySession, push_sqlite_file_with_store};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

#[test]
fn the_next_branch_finds_what_one_has_read() {
    let dir = std::env::temp_dir().join(format!("lb-branch-cache-{}", uuid::Uuid::new_v4().simple()));
    std::fs::create_dir_all(&dir).unwrap();
    // SAFETY: nothing else runs in this process yet.
    unsafe { std::env::set_var("LITEBUCKET_DISK_CACHE_DIR", dir.join("cache")) };
    let bucket = Bucket::new();
    *bucket.scope.lock() = Some("b".into());
    let file = dir.join("main.sqlite3");
    let rows = "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 3000) INSERT INTO t SELECT randomblob(3000) FROM n";
    rusqlite::Connection::open(&file).unwrap().execute_batch(&format!("CREATE TABLE t(v); {rows}")).unwrap();
    push_sqlite_file_with_store(bucket.clone(), "shop/main", &file, true).unwrap();
    let reads = Arc::new(AtomicUsize::new(0));
    let counts = Arc::clone(&reads);
    bucket.on_request(move |op, key| {
        if op == Op::Read && (key.contains("/snapshots/") || key.contains("/ltx/")) {
            counts.fetch_add(1, Relaxed);
        }
        Ok(())
    });
    let read_all = |name: &str| {
        let opts = OverlayOptions { source: "litebucket://shop/main".into(), ..Default::default() };
        let branch = OverlaySession::create_with_store(dir.join(name), opts, bucket.clone(), None).unwrap();
        let before = reads.load(Relaxed);
        let rows: i64 = branch.conn().query_row("SELECT count(*) FROM t WHERE length(v) = 3000", [], |r| r.get(0)).unwrap();
        assert_eq!(rows, 3_000);
        reads.load(Relaxed) - before
    };
    let (first, second) = (read_all("one.lbo"), read_all("two.lbo"));
    assert!(first > 10 && second * 10 < first, "{first} requests for the first branch, {second} for the second");
    let _ = std::fs::remove_dir_all(&dir);
}
