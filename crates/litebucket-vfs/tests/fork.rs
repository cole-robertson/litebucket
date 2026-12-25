//! Handles of the Rust API in a forked child. The language bindings are covered with a real S3
//! server in `python/litebucket/tests/test_fork.py`.
#![cfg(unix)]

use litebucket_cas::{BlockingS3Client, S3Config};
use litebucket_vfs::{SharedRamCache, set_global_ram_cache_mb};

/// Runs `check` in a forked child, which must not return to the test harness.
fn passes_in_child(check: impl FnOnce() -> bool) -> bool {
    // SAFETY: the child runs `check` and exits without unwinding or running exit handlers.
    unsafe {
        let pid = libc::fork();
        if pid == 0 {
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
