//! `litebucket-proxy` with an app, and with a stand-in for Litestream: a script that copies the database when it's asked to sync, or fails with `$SYNC_FAILS`.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command};
use std::time::{Duration, Instant};

use litebucket_vfs::rusqlite::Connection;

use crate::small_s3::{self, Objects};

#[path = "ports.rs"]
pub mod ports;

const LITESTREAM: &str = r#"#!/bin/sh
for last; do :; done
copy=$(dirname "$0")/copy
case $1 in
  replicate) touch "$(sed -n 's/^  path: "\(.*\)"$/\1/p' "$3")"; trap 'touch "$copy-ended"; exit 0' TERM; while :; do sleep 0.05; done;;
  sync) [ -z "$SYNC_FAILS" ] || { echo "no bucket" >&2; exit 1; }; cp "$last" "$copy"; if [ -s "$last-wal" ]; then cp "$last-wal" "$copy-wal"; fi; echo '{"txid":"7"}';;
esac
"#;

/// The app that the proxy starts is the test program again, with its test `the_app`: `POST` adds a row. In an ordinary run, it does nothing.
pub fn app() {
    let (Ok(db), Ok(port)) = (std::env::var("DB_PATH"), std::env::var("PORT")) else { return };
    let db = Connection::open(db).unwrap();
    db.execute_batch("PRAGMA journal_mode = WAL; CREATE TABLE IF NOT EXISTS t (id INTEGER PRIMARY KEY)").unwrap();
    for stream in TcpListener::bind(format!("127.0.0.1:{port}")).unwrap().incoming() {
        let mut stream = stream.unwrap();
        let mut request = String::new();
        let mut lines = BufReader::new(stream.try_clone().unwrap());
        while lines.read_line(&mut request).unwrap() > 2 {}
        if request.starts_with("POST") {
            db.execute("INSERT INTO t DEFAULT VALUES", []).unwrap();
        }
        let _ = stream.write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\n\r\n");
    }
}

pub struct Proxy {
    pub program: Child,
    pub dir: PathBuf,
    pub bucket: Objects,
    port: u16,
}

impl Proxy {
    /// `with` can change the command. It gets the folder of this test, too, which is also `WORK_DIR`.
    pub fn start(with: impl FnOnce(&mut Command, &Path)) -> Self {
        let dir = std::env::temp_dir().join(format!("lb-proxy-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let litestream = dir.join("litestream");
        std::fs::write(&litestream, LITESTREAM).unwrap();
        std::fs::set_permissions(&litestream, std::fs::Permissions::from_mode(0o700)).unwrap();
        let (bucket, variables) = small_s3::start();
        let [port, of_the_app] = [(); 2].map(|()| ports::port());
        let log = std::fs::File::create(dir.join("log")).unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_litebucket-proxy"));
        command
            .envs(variables)
            .envs([("S3_REQUEST_TIMEOUT_MS", "500"), ("S3_MAX_RETRIES", "0"), ("LEASE_TTL_MS", "2000"), ("BIND_ADDR", "127.0.0.1")])
            .envs([("PORT", port.to_string()), ("UPSTREAM_PORT", of_the_app.to_string())])
            .envs([("WORK_DIR", &dir), ("LITESTREAM_BIN", &litestream)])
            .env("APP_CMD", format!("exec '{}' --exact the_app", std::env::current_exe().unwrap().display()))
            .stdout(log.try_clone().unwrap())
            .stderr(log);
        with(&mut command, &dir);
        Self { program: command.spawn().unwrap(), dir, bucket, port }
    }

    /// Everything that it has said so far.
    pub fn said(&self) -> String {
        std::fs::read_to_string(self.dir.join("log")).unwrap()
    }

    pub fn ask(&self, what: &str) -> String {
        let mut answer = String::new();
        let Ok(mut stream) = TcpStream::connect(("127.0.0.1", self.port)) else { return answer };
        stream.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let _ = write!(stream, "{what} HTTP/1.1\r\nhost: x\r\ncontent-length: 0\r\nconnection: close\r\n\r\n");
        let _ = stream.read_to_string(&mut answer);
        answer
    }

    pub fn is_soon(&self, role: &str) {
        let (until, wanted) = (Instant::now() + Duration::from_secs(30), format!("\"role\":\"{role}\""));
        loop {
            let up = self.ask("GET /up");
            if up.contains(&wanted) {
                return;
            }
            assert!(Instant::now() < until, "it isn't {role}: {up}\n{}", self.said());
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    /// Waits until it has ended by itself. The code.
    pub fn ends(&mut self) -> Option<i32> {
        let since = Instant::now();
        loop {
            if let Some(status) = self.program.try_wait().unwrap() {
                return status.code();
            }
            assert!(since.elapsed() < Duration::from_secs(25), "it still runs after 25 s: {}\n{}", self.ask("GET /up"), self.said());
            std::thread::sleep(Duration::from_millis(50));
        }
    }
}

impl Drop for Proxy {
    fn drop(&mut self) {
        let _ = self.program.kill();
        let _ = self.program.wait();
        if std::thread::panicking() {
            println!("What the proxy said:\n{}", std::fs::read_to_string(self.dir.join("log")).unwrap_or_default());
        }
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}
