//! `SIGTERM` must let a web server stop by itself, and never end it at once: what batched commits have
//! not uploaded yet would be lost. The server runs in a process of its own and opens no database.
#![cfg(unix)]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::os::unix::process::ExitStatusExt;
use std::process::{Command, Stdio};
use std::time::Duration;

use laravel::time::ToSpan;
use laravel_litebucket::prelude::*;
use tokio::signal::unix::{SignalKind, signal};

const CHILD: &str = "LITEBUCKET_TEST_SIGTERM_CHILD";

fn serve(own_listener_first: bool) -> ! {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let served = runtime.block_on(async {
        let _own = own_listener_first.then(|| signal(SignalKind::terminate()).unwrap());
        laravel::Application::configure()
            .with_litebucket()
            // The server still has work to do when it stops, as with commits to upload.
            .with_ticks(|ticks, _| {
                let work = || tokio::time::sleep(Duration::from_secs(2));
                ticks.every(1.hour(), work).run_on_shutdown();
            })
            // The signal's handler waits between the listeners registered so far and Laravel's, so
            // that the server has already heard of the signal when Laravel's turn comes.
            .booted(|_| async {
                let wait = || std::thread::sleep(Duration::from_millis(500));
                // SAFETY: sleeping is allowed in a signal handler.
                unsafe {
                    signal_hook_registry::register(SignalKind::terminate().as_raw_value(), wait)
                }
                .unwrap();
                laravel::Result::Ok(())
            })
            .create()
            .serve("127.0.0.1:0")
            .await
    });
    std::process::exit(if served.is_ok() { 0 } else { 1 });
}

fn stops_by_itself(test: &str, own_listener_first: bool) {
    if std::env::var_os(CHILD).is_some() {
        serve(own_listener_first);
    }
    let mut server = Command::new(std::env::current_exe().unwrap())
        .args([test, "--exact", "--nocapture"])
        .env(CHILD, "1")
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(server.stderr.take().unwrap()).lines();
    let line = lines
        .by_ref()
        .map_while(Result::ok)
        .find(|l| l.contains("Server running"))
        .expect("the server starts");
    std::thread::spawn(move || lines.for_each(drop));
    // The line comes before the server listens for signals, its first answer after.
    let address = line
        .split("http://")
        .nth(1)
        .unwrap()
        .split('`')
        .next()
        .unwrap();
    let mut request = TcpStream::connect(address).unwrap();
    request.write_all(b"GET / HTTP/1.0\r\n\r\n").unwrap();
    request.read_to_end(&mut Vec::new()).unwrap();

    let sent = Command::new("kill")
        .args(["-TERM", &server.id().to_string()])
        .status()
        .unwrap();
    assert!(sent.success());
    let ended = (0..300).find_map(|_| {
        std::thread::sleep(Duration::from_millis(100));
        server.try_wait().unwrap()
    });
    let ended = ended.unwrap_or_else(|| {
        server.kill().unwrap();
        panic!("the server still runs 30 seconds after SIGTERM")
    });
    assert_eq!(
        (ended.signal(), ended.code()),
        (None, Some(0)),
        "SIGTERM must not end the process at once"
    );
}

#[test]
fn sigterm_lets_the_server_stop_by_itself() {
    stops_by_itself("sigterm_lets_the_server_stop_by_itself", false);
}

#[test]
fn sigterm_lets_the_server_stop_when_the_app_listens_too() {
    stops_by_itself(
        "sigterm_lets_the_server_stop_when_the_app_listens_too",
        true,
    );
}
