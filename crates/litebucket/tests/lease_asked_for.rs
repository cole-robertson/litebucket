//! Batched connections to one database, and strict ones with `shared=1`, share what LiteBucket has open. The first one decides
//! about the write lease. If a later one asks for it, stderr says that it doesn't get it.

use std::process::Command;

use litebucket_cas::S3Config;
use litebucket_vfs::{S3SqliteDb, S3VfsOptions, register_uri_vfs};
use litebucket_vfs::rusqlite::Connection;

#[path = "support/small_s3.rs"]
mod small_s3;

/// Runs as a process of its own, because of its stderr.
#[test]
fn app() {
    let Ok(sharing) = std::env::var("LEASE_ASKED_FOR_APP") else { return };
    if sharing == "without" {
        return;
    }
    register_uri_vfs();
    let open = |name: &str, more: &str| Connection::open(format!("file:{name}?vfs=litebucket&{sharing}{more}")).unwrap();
    let first = ["", "&bucket=another"].map(|bucket| open("shop/main", bucket));
    first[0].execute_batch("CREATE TABLE t (id); PRAGMA litebucket_flush").unwrap();
    // These get what they ask for: the lease from the start, none, an old state, and a database of their own.
    let _fine = ["&write_lease=1", "&write_lease=1", ""].map(|lease| open("shop/other", lease));
    let _too = ["", "&write_lease=0", "&pin_txid=1", "&pin_txid=1&write_lease=1", "&isolated=1&write_lease=1"].map(|more| open("shop/main", more));
    eprintln!("NOW");
    for bucket in ["", "&bucket=another"] {
        let _again = ["&write_lease=1", "&write_lease=1&refresh_ms=5"].map(|lease| open("shop/main", &format!("{bucket}{lease}")));
    }
}

#[test]
fn a_connection_that_does_not_get_the_lease_says_so_once() {
    for sharing in ["sync=batched", "sync=strict&shared=1"] {
        let (_, bucket) = small_s3::start();
        let mut app = Command::new(std::env::current_exe().unwrap());
        app.args(["--exact", "app", "--nocapture"]).env("LEASE_ASKED_FOR_APP", sharing);
        let out = app.env("LITEBUCKET_ALLOW_URI_CONFIG_OVERRIDE", "1").envs(bucket).output().unwrap();
        let said = String::from_utf8_lossy(&out.stderr);
        assert!(out.status.success(), "{sharing}, {}: {said}", out.status);
        let (before, after) = said.split_once("NOW\n").unwrap();
        let line = "[litebucket] shop/main: a connection asks for the write lease and doesn't get it";
        assert!(!before.contains("lease") && after.matches(line).count() == 2, "once in each bucket, {sharing}: {said}");
        assert_eq!(after.matches("[litebucket]").count(), 2, "{sharing}: {said}");
    }
}

/// Runs as a process of its own, because of its stderr. Every package opens a database in one of these ways.
#[test]
fn app_without() {
    if std::env::var("LEASE_ASKED_FOR_APP").as_deref() != Ok("without") {
        return;
    }
    register_uri_vfs();
    let write = |db: &Connection| db.execute_batch("CREATE TABLE t (id)").unwrap();
    for more in ["address?vfs=litebucket&write_lease=0", "address?vfs=litebucket&write_lease=0", "fine?vfs=litebucket", "batched?vfs=litebucket&sync=batched"] {
        let db = Connection::open(format!("file:shop/{more}")).unwrap();
        db.execute_batch(&format!("CREATE TABLE IF NOT EXISTS t{} (id)", more.len())).unwrap();
    }
    let in_code = |name: &str, lease: bool| {
        let mut opts = S3VfsOptions::new(name);
        opts.write_lease = lease;
        S3SqliteDb::open(S3Config::from_env().unwrap(), opts).unwrap()
    };
    write(in_code("shop/code", false).conn());
    write(in_code("shop/asks", true).conn());
}

#[test]
fn a_database_without_the_lease_that_the_variable_asks_for_says_so_once() {
    for (asked, lines) in [(Some("1"), 2), (Some("On"), 2), (Some("0"), 0), (None, 0)] {
        let (_, bucket) = small_s3::start();
        let mut app = Command::new(std::env::current_exe().unwrap());
        app.args(["--exact", "app_without", "--nocapture"]).env("LEASE_ASKED_FOR_APP", "without").env_remove("LITEBUCKET_WRITE_LEASE");
        let out = app.envs(asked.map(|v| ("LITEBUCKET_WRITE_LEASE", v))).envs(bucket).output().unwrap();
        let said = String::from_utf8_lossy(&out.stderr);
        assert!(out.status.success(), "{asked:?}, {}: {said}", out.status);
        assert_eq!(said.matches("LITEBUCKET_WRITE_LEASE asks for the write lease").count(), lines, "{asked:?}: {said}");
        for name in ["shop/address", "shop/code"] {
            assert_eq!(said.contains(&format!("[litebucket] {name}: LITEBUCKET_WRITE_LEASE asks")), lines > 0, "{asked:?}: {said}");
        }
    }
}
