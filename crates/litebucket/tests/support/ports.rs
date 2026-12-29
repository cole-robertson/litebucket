//! Ports for programs that only take a number.

use std::net::TcpListener;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU16, Ordering};

const BLOCK: u16 = 50;

/// A port that nobody else gets, not even before our program has opened it. Whoever asks for port 0, reads the number and lets go of it has a gap: another
/// test's program can take it, and then our requests go there.
///
/// Each test process has a block of ports and holds the first one of it until it ends, so that no other test process takes the block. They are below 32,768,
/// from where the system hands them out by itself.
pub fn port() -> u16 {
    static OURS: OnceLock<(TcpListener, AtomicU16)> = OnceLock::new();
    let (first, used) = OURS.get_or_init(|| {
        let mut blocks = (0..400).map(|n| 10_000 + ((std::process::id() + n) % 400) as u16 * BLOCK);
        (blocks.find_map(|port| TcpListener::bind(("127.0.0.1", port)).ok()).expect("400 blocks of ports are taken"), AtomicU16::new(1))
    });
    loop {
        let next = used.fetch_add(1, Ordering::Relaxed);
        assert!(next < BLOCK, "one test process needs more than {BLOCK} ports");
        let port = first.local_addr().unwrap().port() + next;
        // Something that isn't a test may run there, a database of this machine for example.
        if TcpListener::bind(("127.0.0.1", port)).is_ok() {
            return port;
        }
    }
}

/// A port that somebody has, for as long as the test keeps the listener. Not `port()` and then open it: a child that another test starts at the moment when
/// `port()` looks has a copy of the open port until it runs its program.
#[allow(dead_code)] // not every test file needs one
pub fn taken() -> (TcpListener, u16) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    (listener, port)
}
