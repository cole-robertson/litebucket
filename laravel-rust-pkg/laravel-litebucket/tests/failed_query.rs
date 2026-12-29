//! A query in a transaction needs rows from the bucket, and gets an error. If the app catches it and goes on, all of its transaction is saved, or
//! nothing. SQLite ended the transaction, and what the app wrote after that was saved by itself. In a program of its own, because the address of the
//! bucket is in the environment. Needs `node`, for the in-memory S3 server.
#![cfg(unix)]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use laravel::config::database::{ConnectionConfig, Database};
use laravel::db::DatabaseManager;
use litebucket_vfs::{DefaultVfsDefaults, SyncMode};

const ALL: &str = "SELECT id FROM cold WHERE length(x) > 1";

struct Server(Child, String);

impl Server {
    /// An outage begins, or ends.
    fn outage(&self, away: bool) {
        assert!(Command::new("kill").args(["-USR2", &self.0.id().to_string()]).status().unwrap().success());
        let is_away = || {
            let (mut asks, mut status) = (TcpStream::connect(&self.1).unwrap(), [0; 12]);
            asks.write_all(b"GET / HTTP/1.1\r\nhost: x\r\nconnection: close\r\n\r\n").unwrap();
            asks.read_exact(&mut status).unwrap();
            status.ends_with(b"503")
        };
        while is_away() != away {
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[tokio::test]
async fn half_a_transaction_is_never_saved() {
    let program = concat!(env!("CARGO_MANIFEST_DIR"), "/../../node/litebucket/test/mock_s3.mjs");
    let mut server = Server(Command::new("node").arg(program).stdout(Stdio::piped()).spawn().unwrap(), String::new());
    let ready = BufReader::new(server.0.stdout.take().unwrap()).lines().next().unwrap().unwrap();
    server.1 = ready.trim().rsplit('/').next().unwrap().into();
    // SAFETY: nobody else reads the environment yet.
    unsafe {
        for (name, value) in [
            ("AWS_ENDPOINT_URL", ready.strip_prefix("READY ").unwrap().trim()), ("AWS_REGION", "us-east-1"), ("AWS_USE_PATH_STYLE_ENDPOINT", "true"),
            ("AWS_ACCESS_KEY_ID", "testkey"), ("AWS_SECRET_ACCESS_KEY", "testsecret"), ("LITEBUCKET_BUCKET", "failed-query"),
        ] {
            std::env::set_var(name, value);
        }
    }
    litebucket_vfs::register_router_default_vfs_with_defaults(DefaultVfsDefaults {
        sync_mode: Some(SyncMode::Batched),
        write_lease: true,
        ..DefaultVfsDefaults::default()
    });
    let manager = DatabaseManager::new(&Database::default(), std::env::temp_dir());
    // A database that was closed just now can still be there, and the next connection gets its memory. So hardly anything stays in it.
    let connect = |name: &str, readahead: u32| {
        let mut config = ConnectionConfig::new(format!("sqlite://{name};prefix={name};readahead={readahead};warmup=off;cache_pages=4?mode=rwc&vfs=litebucket"));
        config.max_connections = 1;
        manager.connect(config).unwrap()
    };
    for commits in [true, false] {
        let name = format!("app/{commits}");
        let db = connect(&name, 8);
        for sql in [
            "CREATE TABLE log(id INTEGER PRIMARY KEY)",
            "CREATE TABLE cold(id INTEGER PRIMARY KEY, x)",
            "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 500) INSERT INTO cold SELECT i, randomblob(3000) FROM n",
            "PRAGMA litebucket_flush",
        ] {
            db.query(sql).statement().await.unwrap();
        }
        db.close().await;
        let db = connect(&name, 8);
        let said = db.transaction(async |transaction| {
            transaction.query("INSERT INTO log VALUES (1)").statement().await?;
            server.outage(true);
            let no = transaction.query(ALL).select().await.unwrap_err().to_string();
            server.outage(false);
            assert!(no.contains("interrupted"), "{no}");
            assert_eq!(transaction.query(ALL).select().await?.len(), 500);
            transaction.query("INSERT INTO log VALUES (2)").statement().await?;
            if commits { Ok(()) } else { Err(laravel::Error::msg("the app takes it back")) }
        }).await;
        assert_eq!(said.is_ok(), commits, "{said:?}");
        let rows = db.query("SELECT group_concat(id) FROM log").scalar::<Option<String>>().await.unwrap().flatten();
        assert_eq!(rows.as_deref(), commits.then_some("1,2"));
        db.close().await;
        // An error between two rows is never the end of them.
        for in_memory in ["SELECT 1", "SELECT sum(length(x)) FROM (SELECT x FROM cold LIMIT 250)", "SELECT sum(length(x)) FROM (SELECT x FROM cold LIMIT 499)"] {
            let db = connect(&name, 1);
            db.transaction(async |transaction| {
                transaction.query(in_memory).select().await?;
                server.outage(true);
                let said = transaction.query(ALL).select().await;
                server.outage(false);
                let no = said.map(|rows| rows.len()).unwrap_err().to_string();
                assert!(no.contains("interrupted"), "{in_memory}: {no}");
                assert_eq!(transaction.query(ALL).select().await?.len(), 500);
                Ok(())
            }).await.unwrap();
            db.close().await;
        }
    }
}
