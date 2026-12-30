//! The way from one server to the bucket. It can be slow, or fail in two ways.
#![allow(dead_code)]

use std::io::{Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::sync::atomic::{AtomicIsize, AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, Instant};

pub const OPEN: u8 = 0;
/// Nobody ever gets an answer, also not afterwards.
pub const SILENT: u8 = 1;
pub const REFUSED: u8 = 2;
pub const SLOW: u8 = takes(2);

/// So many seconds per request: half of them there, and half back.
pub const fn takes(seconds: u8) -> u8 {
    10 + seconds
}

#[derive(Clone)]
pub struct Way {
    pub is: Arc<AtomicU8>,
    /// How often something was sent to the bucket.
    pub sent: Arc<AtomicUsize>,
    /// How many requests and answers hang because it is silent.
    pub hang: Arc<AtomicUsize>,
    /// So many of the next uploads get a 503. From 0 on, it goes on counting.
    pub refuses: Arc<AtomicIsize>,
    pub open: Arc<Mutex<Vec<TcpStream>>>,
    pub url: String,
}

impl Way {
    pub fn to(bucket: &str) -> Self {
        // Each connection takes six, and many tests run at once.
        litebucket_vfs::open_files::allow_many_open_files();
        let door = TcpListener::bind("127.0.0.1:0").unwrap();
        let (bucket, url) = (bucket.trim_start_matches("http://").to_string(), format!("http://{}", door.local_addr().unwrap()));
        let way = Self { is: Arc::default(), sent: Arc::default(), hang: Arc::default(), refuses: Arc::default(), open: Arc::default(), url };
        let (is, sent_there, hang, open) = (Arc::clone(&way.is), Arc::clone(&way.sent), Arc::clone(&way.hang), Arc::clone(&way.open));
        let refuses = Arc::clone(&way.refuses);
        std::thread::spawn(move || {
            for here in door.incoming().flatten() {
                if is.load(Ordering::SeqCst) == REFUSED {
                    continue; // closes it
                }
                let there = TcpStream::connect(&bucket).unwrap();
                for s in [&here, &there] {
                    s.set_nodelay(true).unwrap();
                    open.lock().unwrap().push(s.try_clone().unwrap());
                }
                let back = (there.try_clone().unwrap(), here.try_clone().unwrap());
                for ((mut from, mut to), counts) in [((here, there), Arc::clone(&sent_there)), (back, Arc::default())] {
                    let (is, hang, (sent, arrives)) = (Arc::clone(&is), Arc::clone(&hang), mpsc::channel());
                    let refuses = Arc::clone(&refuses);
                    std::thread::spawn(move || {
                        let mut bytes = [0; 65536];
                        while let Ok(n @ 1..) = from.read(&mut bytes) {
                            counts.fetch_add(1, Ordering::SeqCst);
                            if bytes[..n].starts_with(b"PUT ") && refuses.fetch_sub(1, Ordering::SeqCst) > 0 {
                                let _ = from.write_all(b"HTTP/1.1 503 Slow Down\r\ncontent-length: 0\r\nconnection: close\r\n\r\n");
                                let _ = from.shutdown(Shutdown::Both);
                                break;
                            }
                            let wait = match is.load(Ordering::SeqCst) {
                                OPEN => 0,
                                slow @ 10.. => (slow as u64 - 10) * 500,
                                _ => {
                                    hang.fetch_add(1, Ordering::SeqCst);
                                    600_000
                                }
                            };
                            let _ = sent.send((Instant::now() + Duration::from_millis(wait), bytes[..n].to_vec()));
                        }
                    });
                    std::thread::spawn(move || {
                        for (at, bytes) in arrives {
                            std::thread::sleep(at.saturating_duration_since(Instant::now()));
                            if to.write_all(&bytes).is_err() {
                                break;
                            }
                        }
                        let _ = to.shutdown(Shutdown::Both);
                    });
                }
            }
        });
        way
    }

    /// Until the next request begins.
    pub fn is_used(&self) {
        let (before, began) = (self.sent.load(Ordering::SeqCst), Instant::now());
        while self.sent.load(Ordering::SeqCst) == before {
            assert!(began.elapsed() < Duration::from_secs(20), "nobody asks the bucket");
            std::thread::sleep(Duration::from_millis(2));
        }
    }

    pub fn becomes(&self, now: u8) {
        self.is.store(now, Ordering::SeqCst);
        if now == REFUSED {
            self.open.lock().unwrap().drain(..).for_each(|s| drop(s.shutdown(Shutdown::Both)));
        }
    }
}
