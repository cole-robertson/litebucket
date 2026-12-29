//! The end of `litebucket-proxy`.
#![cfg(unix)]

use litebucket_vfs::rusqlite::Connection;

#[path = "support/proxy.rs"]
mod proxy;
#[path = "support/small_s3.rs"]
mod small_s3;

use proxy::Proxy;

#[test]
fn the_app() {
    proxy::app();
}

/// As Docker and Kamal do it.
#[test]
fn a_primary_ends_after_sigterm_and_every_row_is_in_the_bucket() {
    let mut proxy = Proxy::start(|_, _| ());
    proxy.is_soon("primary");
    for _ in 0..5 {
        assert!(proxy.ask("POST /").starts_with("HTTP/1.1 200"));
    }
    assert_eq!(unsafe { libc::kill(proxy.program.id() as libc::pid_t, libc::SIGTERM) }, 0);
    assert_eq!(proxy.ends(), Some(0));
    let copy = Connection::open(proxy.dir.join("copy")).unwrap();
    assert_eq!(copy.query_row("SELECT count(*) FROM t", [], |row| row.get::<_, i64>(0)).unwrap(), 5);
    assert!(proxy.dir.join("copy-ended").exists(), "Litestream got the signal, too");
    let lease = proxy.bucket.lock().unwrap().get("bucket/proxy/lease.json").unwrap().0.clone();
    assert!(String::from_utf8(lease).unwrap().contains("\"released\""), "the next one doesn't have to wait");
}

/// With one lease, it notices after a request that got no answer, and with the other one before the next request.
#[test]
fn a_primary_that_cant_renew_its_lease_stops() {
    for lease in ["1600", "3000"] {
        let proxy = Proxy::start(|command, _| {
            command.env("LEASE_TTL_MS", lease);
        });
        proxy.is_soon("primary");
        let bucket = proxy.bucket.clone();
        let _silent = bucket.lock().unwrap();
        proxy.is_soon("stopped");
    }
}
