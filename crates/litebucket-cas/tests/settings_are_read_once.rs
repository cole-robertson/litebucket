//! In a file of its own, because it changes the environment of the process.

use std::io::{Read, Write};
use std::net::TcpListener;

use litebucket_cas::{BlockingS3Client, S3Config};

/// Takes every upload.
fn bucket() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        for connection in listener.incoming() {
            let mut connection = connection.unwrap();
            std::thread::spawn(move || {
                let (mut got, mut part) = (Vec::new(), vec![0; 65536]);
                loop {
                    let head = got.windows(4).position(|end| end == b"\r\n\r\n").map(|at| at + 4);
                    let length = |head: &[u8]| {
                        let head = String::from_utf8_lossy(head).to_lowercase();
                        head.lines().find_map(|line| line.strip_prefix("content-length: ")?.parse::<usize>().ok()).unwrap_or(0)
                    };
                    if let Some(whole) = head.map(|head| head + length(&got[..head])).filter(|whole| got.len() >= *whole) {
                        got.drain(..whole);
                        connection.write_all(b"HTTP/1.1 200 OK\r\nETag: \"1\"\r\nContent-Length: 0\r\n\r\n").unwrap();
                        continue;
                    }
                    match connection.read(&mut part) {
                        Ok(0) | Err(_) => return,
                        Ok(n) => got.extend_from_slice(&part[..n]),
                    }
                }
            });
        }
    });
    format!("http://{address}")
}

/// Large uploads get an HTTP client of their own, on a thread that the app knows nothing about. It must not read the environment then: the app may be
/// changing it at that very moment.
#[test]
fn what_the_app_changes_in_its_environment_later_does_not_count() {
    let set = |name: &str, value: &str| {
        // SAFETY: nothing else in this process reads or writes the environment now.
        unsafe { std::env::set_var(name, value) }
    };
    for name in ["ALL_PROXY", "all_proxy", "HTTP_PROXY", "http_proxy", "NO_PROXY", "no_proxy", "REQUEST_METHOD"] {
        // SAFETY: as above.
        unsafe { std::env::remove_var(name) };
    }
    let config = S3Config {
        endpoint: bucket(),
        bucket: "b".into(),
        region: "auto".into(),
        access_key: "k".into(),
        secret_key: "s".into(),
        force_path_style: true,
        session_token: None,
        connect_timeout_ms: 5_000,
        request_timeout_ms: 5_000,
        max_retries: 0,
    };
    let client = BlockingS3Client::new(config).unwrap();
    set("HTTP_PROXY", "http://127.0.0.1:1");
    std::thread::spawn(move || {
        for bytes in [10, 1 << 20] {
            client.put_object("k", vec![7; bytes]).unwrap_or_else(|e| panic!("{bytes} bytes: {e}"));
        }
    })
    .join()
    .unwrap();
}
