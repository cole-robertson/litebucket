//! Handles of the Rust API in a forked child. The language bindings are covered with a real S3
//! server in `python/litebucket/tests/test_fork.py`.
#![cfg(unix)]

mod common;

use common::Bucket;
use litebucket_cas::{BlockingS3Client, S3Config};
use litebucket_vfs::{DiskPageCache, S3SqliteDb, S3VfsOptions, SharedRamCache, SyncMode, set_global_ram_cache_mb};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

/// Runs `check` in a forked child, which must not return to the test harness.
fn passes_in_child(check: impl FnOnce() -> bool) -> bool {
    // SAFETY: the child runs `check` and exits without unwinding or running exit handlers.
    unsafe {
        let pid = libc::fork();
        if pid == 0 {
            libc::alarm(30); // a child that hangs doesn't pass, either
            let ok = std::panic::catch_unwind(std::panic::AssertUnwindSafe(check));
            libc::_exit(if matches!(ok, Ok(true)) { 0 } else { 1 });
        }
        let mut status = 0;
        assert_eq!(libc::waitpid(pid, &mut status, 0), pid);
        libc::WIFEXITED(status) && libc::WEXITSTATUS(status) == 0
    }
}

#[test]
fn a_client_made_before_the_fork_sends_nothing_from_the_child() {
    let server = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    server.set_nonblocking(true).unwrap();
    let client = BlockingS3Client::new(S3Config {
        endpoint: format!("http://{}", server.local_addr().unwrap()),
        bucket: "fork".into(),
        region: "us-east-1".into(),
        access_key: "test".into(),
        secret_key: "test".into(),
        session_token: None,
        force_path_style: true,
        connect_timeout_ms: 1_000,
        request_timeout_ms: 1_000,
        max_retries: 0,
    })
    .unwrap();
    let refused = |e: String| e.contains("before fork()");
    assert!(passes_in_child(|| {
        refused(client.get_object("k").unwrap_err().to_string())
            && refused(client.put_object("k", vec![1]).unwrap_err().to_string())
            && refused(client.put_if_none_match("k", vec![1]).unwrap_err().to_string())
            && refused(client.put_if_match("k", vec![1], "\"e\"").unwrap_err().to_string())
            && refused(client.delete_object("k").unwrap_err().to_string())
            && refused(client.list_prefix("k").unwrap_err().to_string())
            && refused(client.get_range("k", 0, 1).unwrap_err().to_string())
            && refused(client.ensure_bucket().unwrap_err().to_string())
    }));
    let nobody = server.accept().unwrap_err();
    assert_eq!(nobody.kind(), std::io::ErrorKind::WouldBlock, "the child connected");
}

#[test]
fn a_child_keeps_the_ram_budget_but_not_the_pages() {
    set_global_ram_cache_mb(7);
    let mut parent = SharedRamCache::global().handle();
    parent.insert(1, vec![1; 4096]);
    assert_eq!(SharedRamCache::global().total_pages(), 1);
    assert!(passes_in_child(|| {
        let ram = SharedRamCache::global();
        ram.max_bytes() == 7 * 1024 * 1024 && ram.total_pages() == 0
    }));
    assert_eq!(SharedRamCache::global().total_pages(), 1);
}

/// Puma and Solid Queue fork, and just then, somebody in the parent can be in the middle of a write to the disk cache. That one never ends in the child.
#[test]
fn a_child_doesnt_need_its_parents_disk_cache() {
    const SIZE: usize = 64 * 4096;
    let (dir, bucket) = (std::env::temp_dir().join(format!("lb-fork-{}", uuid::Uuid::new_v4().simple())), Bucket::new());
    let open = |prefix: &str| {
        let mut o = S3VfsOptions::new(prefix);
        (o.sync_mode, o.disk_cache_dir, o.disk_cache_bytes) = (SyncMode::Strict, Some(dir.clone()), SIZE);
        let db = S3SqliteDb::open_with_store(bucket.clone(), o).unwrap();
        db.conn().execute_batch("CREATE TABLE t(v); INSERT INTO t VALUES(1)").unwrap();
        (db, DiskPageCache::open_shared(&dir, 4096, SIZE, false, false).unwrap())
    };
    let (parent, cache) = open("parent");
    let (is_over, written) = (AtomicBool::new(false), AtomicU64::new(0));
    std::thread::scope(|threads| {
        for _ in 0..2 {
            threads.spawn(|| {
                while !is_over.load(Ordering::Relaxed) {
                    cache.insert("file", written.fetch_add(1, Ordering::Relaxed), &[1; 4096]);
                }
            });
        }
        while written.load(Ordering::Relaxed) < 100 {
            std::thread::yield_now();
        }
        let passed = (0..20).filter(|_| {
            passes_in_child(|| {
                let (child, own) = open("child");
                !own.is_empty() && own.path() != cache.path() && child.conn().query_row("SELECT v FROM t", [], |r| r.get::<_, i64>(0)) == Ok(1)
            })
        });
        let passed = passed.count();
        is_over.store(true, Ordering::Relaxed);
        assert_eq!(passed, 20);
    });
    assert!(cache.path().exists(), "a child has deleted it");
    drop((parent, cache));
    let _ = std::fs::remove_dir_all(&dir);
}
