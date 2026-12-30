//! In a file of its own, because the process has no room for any more files in there.
#![cfg(unix)]

use std::fs::File;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::SeqCst};
use std::time::{Duration, Instant};

use litebucket_cas::{BlockingS3Client, Patience, S3Config, StillOpen};

/// Each question has a connection. If the process may open no more files, the ones that go out later get none. That's no answer, and takes nothing away from
/// the first one, which is under way. And it's no sign that the bucket is back.
#[test]
fn a_question_without_a_connection_takes_nothing_from_the_first_one() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let (mut config, takes_ms, asked) = (S3Config::local_dev(), Arc::new(AtomicU64::new(0)), Arc::new(AtomicUsize::new(0)));
    config.endpoint = format!("http://{}", listener.local_addr().unwrap());
    let (takes, counts) = (Arc::clone(&takes_ms), Arc::clone(&asked));
    std::thread::spawn(move || {
        for mut stream in listener.incoming().filter_map(|stream| stream.map_err(|_| std::thread::sleep(Duration::from_millis(20))).ok()) {
            let (takes, counts) = (Arc::clone(&takes), Arc::clone(&counts));
            std::thread::spawn(move || {
                let _ = stream.read(&mut [0; 4096]);
                counts.fetch_add(1, SeqCst);
                std::thread::sleep(Duration::from_millis(takes.load(SeqCst)));
                let _ = stream.write_all(b"HTTP/1.1 200 X\r\nconnection: close\r\netag: \"v\"\r\ncontent-length: 2\r\n\r\nit");
            });
        }
    });
    let client = BlockingS3Client::new(config).unwrap();
    client.ask("k", None, None, None).unwrap(); // so that its thread is there
    let fill = || {
        let few = libc::rlimit { rlim_cur: 200, rlim_max: 200 };
        // SAFETY: only for this process.
        assert_eq!(unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &few) }, 0);
        std::iter::from_fn(|| File::open("/dev/null").ok()).collect::<Vec<_>>()
    };

    asked.store(0, SeqCst);
    takes_ms.store(5_000, SeqCst);
    let began = Instant::now();
    let said = std::thread::scope(|both| {
        let first = both.spawn(|| client.ask("k", None, None, None));
        std::thread::sleep(Duration::from_secs(1));
        let _all = fill();
        first.join().unwrap()
    });
    assert_eq!(&said.expect("the first one was under way").unwrap().body[..], b"it");
    assert!((4_900..7_000).contains(&began.elapsed().as_millis()) && asked.load(SeqCst) == 1, "after {:?}, {} requests", began.elapsed(), asked.load(SeqCst));

    // Nobody waits any longer, and the later ones only hear that there's no room.
    let open = Arc::new(StillOpen::default());
    let began = Instant::now();
    {
        let _patience = Patience::of(Duration::from_millis(300), &open);
        assert!(client.get_object("k").is_err());
    }
    let _all = fill();
    while began.elapsed() < Duration::from_millis(4_500) {
        assert!(!open.has_a_sign(), "after {:?}, and the bucket hasn't said anything", began.elapsed());
        std::thread::sleep(Duration::from_millis(50));
    }
    std::thread::sleep(Duration::from_millis(1_000));
    assert!(open.has_a_sign(), "that was the first one");
}
