//! In a file of its own, because it counts what the process has open.
#![cfg(target_os = "linux")]

use std::io::Read;
use std::net::TcpListener;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::time::Duration;

use litebucket_cas::{BlockingS3Client, S3Config, StillOnTheWay};

fn open_files() -> usize {
    std::fs::read_dir("/proc/self/fd").unwrap().count()
}

/// A `COMMIT` stops its uploads and then looks a last time whether its file is there. If something could still be sent after that, it could say that it
/// has failed, and be saved. So the connections are gone when `end` returns, however busy the machine is.
#[test]
fn nothing_is_sent_any_more_once_the_uploads_have_ended() {
    let bucket = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", bucket.local_addr().unwrap());
    // It takes the beginning of each upload, and never answers.
    std::thread::spawn(move || {
        let all: Vec<_> = bucket.incoming().map(|connection| {
            let mut connection = connection.unwrap();
            let _ = connection.read(&mut [0; 1000]);
            connection
        }).collect();
        drop(all);
    });
    let config = S3Config {
        endpoint,
        bucket: "b".into(),
        region: "auto".into(),
        access_key: "k".into(),
        secret_key: "s".into(),
        session_token: None,
        force_path_style: true,
        connect_timeout_ms: 5_000,
        request_timeout_ms: 5_000,
        max_retries: 0,
    };
    let client = BlockingS3Client::new(config).unwrap();
    let mut stayed = Vec::new();
    for _ in 0..5 {
        let mut on_the_way = StillOnTheWay::default();
        for _ in 0..2 {
            client.put_if_none_match_again("k", vec![7; 16 << 20], Some(Duration::from_millis(50)), &mut on_the_way).unwrap_err();
        }
        let busy = Arc::new(AtomicBool::new(true));
        let threads: Vec<_> = (0..4 * std::thread::available_parallelism().map_or(4, usize::from))
            .map(|_| {
                let busy = Arc::clone(&busy);
                std::thread::spawn(move || while busy.load(Relaxed) { std::hint::spin_loop() })
            })
            .collect();
        let before = open_files();
        on_the_way.end();
        // Of each one at least the connection, and what its runtime waits with.
        stayed.push(open_files() + 2 * 2 > before);
        busy.store(false, Relaxed);
        threads.into_iter().for_each(|thread| thread.join().unwrap());
    }
    assert!(!stayed.contains(&true), "{stayed:?}");
}
