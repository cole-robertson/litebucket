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

/// Then the newest rows are only on this disk, and by default that's a folder under /tmp.
#[test]
fn if_the_last_upload_fails_stderr_says_where_the_rows_are() {
    for fails in [false, true] {
        let mut proxy = Proxy::start(|command, _| {
            command.envs(fails.then_some(("SYNC_FAILS", "1")));
        });
        proxy.is_soon("primary");
        assert!(proxy.ask("POST /").starts_with("HTTP/1.1 200"));
        assert_eq!(unsafe { libc::kill(proxy.program.id() as libc::pid_t, libc::SIGTERM) }, 0);
        // Not another code: then Docker would start it again with `restart: on-failure`.
        assert_eq!(proxy.ends(), Some(0));
        let (said, db) = (proxy.said(), proxy.dir.join("app.sqlite"));
        let line = format!("the newest rows may only be in '{}' and the -wal beside it", db.display());
        assert_eq!((said.matches(&line).count(), said.matches("no bucket").count() > 0), (fails.into(), fails), "{said}");
        assert_eq!(Connection::open(db).unwrap().query_row("SELECT count(*) FROM t", [], |row| row.get::<_, i64>(0)).unwrap(), 1);
    }
}

/// Its app would end at once, and the proxy would hand every request to whoever has the port.
#[test]
fn it_does_not_start_if_somebody_else_has_the_port_of_its_app() {
    let port = proxy::ports::port();
    let _other = std::net::TcpListener::bind(("127.0.0.1", port)).unwrap();
    let mut proxy = Proxy::start(|command, _| {
        command.env("UPSTREAM_PORT", port.to_string());
    });
    assert_eq!(proxy.ends(), Some(1));
    let said = proxy.said();
    assert!(said.contains(&format!("can't listen on 127.0.0.1:{port}")) && said.contains("UPSTREAM_PORT") && proxy.bucket.lock().unwrap().is_empty(), "{said}");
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
