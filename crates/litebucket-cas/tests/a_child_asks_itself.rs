//! In a file of its own, because it forks.
#![cfg(unix)]

use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::Arc;
use std::time::{Duration, Instant};

use litebucket_cas::{BlockingS3Client, Patience, S3Config, StillOpen};

/// A bucket that says nothing for the first 3 s.
fn silent_for_a_while() -> BlockingS3Client {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let (mut config, began) = (S3Config::local_dev(), Instant::now());
    config.endpoint = format!("http://{}", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        // After an error, for example because of too many open files, it goes on.
        for mut stream in listener.incoming().filter_map(|stream| stream.map_err(|_| std::thread::sleep(Duration::from_millis(20))).ok()) {
            std::thread::spawn(move || {
                let mut some = [0; 4096];
                let _ = stream.read(&mut some);
                if began.elapsed() > Duration::from_secs(3) {
                    let _ = stream.write_all(b"HTTP/1.1 200 X\r\nconnection: close\r\netag: \"v\"\r\ncontent-length: 2\r\n\r\nit");
                } else {
                    let _ = stream.read(&mut some); // until the other end goes
                }
            });
        }
    });
    BlockingS3Client::new(config).unwrap()
}

/// The thread that asks doesn't exist in a forked child, so the child gets one of its own. What its parent still asks isn't its business: it can let go of
/// that, and the parent still hears its answer.
#[test]
fn a_forked_child_asks_with_a_thread_of_its_own() {
    let (open, parents) = (Arc::new(StillOpen::default()), silent_for_a_while());
    {
        let _patience = Patience::of(Duration::from_millis(300), &open);
        assert!(parents.get_object("k").is_err());
    }
    std::thread::sleep(Duration::from_millis(1_900));
    assert!(!open.has_a_sign(), "now the second one is out, beside the first");
    // SAFETY: the child uses nothing of its parent, except for what it drops, and ends.
    unsafe {
        let child = libc::fork();
        if child == 0 {
            drop(open);
            let (began, own) = (Instant::now(), silent_for_a_while());
            let said = own.ask("k", None, None, None).is_ok_and(|found| found.is_some_and(|found| &found.body[..] == b"it"));
            let in_time = (Duration::from_secs(3)..Duration::from_secs(7)).contains(&began.elapsed());
            libc::_exit(if !said { 1 } else if !in_time { 2 } else { 7 });
        }
        let (mut status, began) = (0, Instant::now());
        while libc::waitpid(child, &raw mut status, libc::WNOHANG) == 0 {
            if began.elapsed() > Duration::from_secs(50) {
                libc::kill(child, libc::SIGKILL);
                panic!("the child waits for a thread that it doesn't have");
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(libc::WEXITSTATUS(status), 7, "1: no answer, 2: not from a second question");
    }
    // The child has taken nothing away from its parent.
    let began = Instant::now();
    while !open.has_a_sign() {
        assert!(began.elapsed() < Duration::from_secs(5), "the parent's questions are gone");
        std::thread::sleep(Duration::from_millis(50));
    }
}
