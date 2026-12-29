//! A cleanup has up to four pieces of 16 MB on their way at once. If the client copied each of them for its upload, that would be 64 MB more.

use std::alloc::{GlobalAlloc, Layout, System};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::time::Duration;

use litebucket_cas::{BlockingS3Client, S3Config};

const BODY: usize = 16 << 20;

/// How much memory is in use, and the most since somebody has set it back.
struct Counts;

static NOW: AtomicUsize = AtomicUsize::new(0);
static MOST: AtomicUsize = AtomicUsize::new(0);

// SAFETY: it only counts, and the system does the work.
unsafe impl GlobalAlloc for Counts {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        MOST.fetch_max(NOW.fetch_add(layout.size(), SeqCst) + layout.size(), SeqCst);
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, at: *mut u8, layout: Layout) {
        NOW.fetch_sub(layout.size(), SeqCst);
        unsafe { System.dealloc(at, layout) }
    }
}

#[global_allocator]
static COUNTS: Counts = Counts;

/// Takes one upload per connection, and keeps nothing of it. Returns how long the bodies were.
fn bucket(listener: TcpListener, uploads: usize) -> Vec<usize> {
    let take = |_| {
        let mut from = BufReader::new(listener.accept().unwrap().0);
        let (mut length, mut line) = (0, String::new());
        while from.read_line(&mut line).unwrap() > 2 {
            if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                length = value.trim().parse().unwrap();
            }
            line.clear();
        }
        let got = std::io::copy(&mut from.by_ref().take(length), &mut std::io::sink()).unwrap();
        from.into_inner().write_all(b"HTTP/1.1 200 OK\r\netag: \"e\"\r\ncontent-length: 0\r\nconnection: close\r\n\r\n").unwrap();
        got as usize
    };
    (0..uploads).map(take).collect()
}

#[test]
fn an_upload_does_not_copy_its_body() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut config = S3Config::local_dev();
    config.endpoint = format!("http://{}", listener.local_addr().unwrap());
    let client = BlockingS3Client::new(config).unwrap();
    type Way<'a> = (&'a str, &'a dyn Fn(Vec<u8>) -> bool);
    let ways: [Way; 3] = [
        ("a new object", &|body| client.put_if_none_match("piece", body).is_ok()),
        ("any object", &|body| client.put_object("piece", body).is_ok()),
        ("a commit", &|body| client.put_if_none_match_with_timeout("piece", body, Duration::from_secs(60)).is_ok()),
    ];
    let server = std::thread::spawn(move || bucket(listener, 3));
    for (way, upload) in ways {
        let body = vec![7; BODY];
        let before = NOW.load(SeqCst);
        MOST.store(before, SeqCst);
        assert!(upload(body), "{way}");
        let more = MOST.load(SeqCst) - before;
        assert!(more < BODY / 4, "{way}: {} MB more", more >> 20);
    }
    assert_eq!(server.join().unwrap(), [BODY; 3]);
}
