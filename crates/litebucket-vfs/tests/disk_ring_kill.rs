//! The disk ring syncs nothing and keeps no order between its two files. This kills real processes
//! that are writing one. It has a file of its own because it forks a lot: a forked process briefly
//! holds a copy of every lock the parent has, which other tests of locks would notice.
#![cfg(unix)]

use std::io::{BufRead, BufReader, Write};
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::Duration;

use litebucket_vfs::{DiskPageCache, EncryptionKey};

const RING_SLOTS: usize = 700;
/// The ring writes its index after this many inserts.
const RING_INDEX_EVERY: usize = 128;

/// Page `n` of a made-up bucket: its object, its offset in it, and its bytes.
fn ring_page(n: u64) -> (String, u64, Vec<u8>) {
    let mut x = n.wrapping_add(1).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    let mut page = Vec::with_capacity(4096);
    while page.len() < 4096 {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        page.extend_from_slice(&x.to_le_bytes());
    }
    (format!("bucket:tenant/ltx/{:016x}.ltx#77", n / 50), 64 + (n % 50) * 4096, page)
}

/// One plain ring and one encrypted, in `dir`. A process that is just being forked can hold a copy of
/// a closed ring's lock for a moment, so try again until both are really ours.
fn open_rings(dir: &Path) -> [(DiskPageCache, Option<EncryptionKey>); 2] {
    [None, Some(EncryptionKey::from_bytes([9; 32]))].map(|key| {
        for _ in 0..500 {
            let name = if key.is_some() { "encrypted" } else { "plain" };
            let ring = DiskPageCache::open_persistent_with_key(
                dir, name, 4096, RING_SLOTS * 4096, key.clone(),
            )
            .unwrap();
            if ring.is_persistent() {
                return (ring, key);
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        panic!("the ring stayed locked");
    })
}

#[test]
fn ring_writer_entrypoint() {
    let Some(dir) = std::env::var_os("LB_RING_KILL_DIR") else {
        return;
    };
    let first: u64 = std::env::var("LB_RING_KILL_FIRST").unwrap().parse().unwrap();
    let mut rings = open_rings(Path::new(&dir));
    for i in 0..u64::MAX {
        let (object, start, page) = ring_page((first + i * 7) % 2000);
        for (ring, key) in &mut rings {
            ring.insert_with_key(&object, start, &page, key.as_ref());
        }
        if i == 200 {
            // Straight to the pipe: the test harness keeps `println!` to itself.
            std::io::stdout().write_all(b"WRITING\n").unwrap();
            std::io::stdout().flush().unwrap();
        }
    }
}

/// The disk ring syncs nothing. Kill its writer 25 times, at any point: every page the next process
/// finds is the right one, and it finds all but the last few.
#[test]
fn sigkilled_ring_writer_leaves_no_wrong_page() {
    let dir = std::env::temp_dir().join(format!("lb-ring-kill-{}", uuid::Uuid::new_v4()));
    let mut left_by_last = [0usize; 2];
    for round in 0..25u64 {
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "ring_writer_entrypoint", "--nocapture"])
            .env("LB_RING_KILL_DIR", &dir)
            .env("LB_RING_KILL_FIRST", (round * 331).to_string())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
        assert!(lines.any(|l| l.unwrap().contains("WRITING")), "the writer died by itself");
        std::thread::sleep(Duration::from_micros(round * 7919 % 40_000));
        child.kill().unwrap();
        child.wait().unwrap();

        for ((ring, key), last) in open_rings(&dir).iter_mut().zip(&mut left_by_last) {
            let on_record = ring.len();
            let mut hits = 0;
            for n in 0..2000 {
                let (object, start, page) = ring_page(n);
                if let Some(got) = ring.get_with_key(&object, start, key.as_ref()) {
                    assert!(got == page, "round {round}: page {n} came back wrong");
                    hits += 1;
                }
            }
            // A kill forgets the inserts since the last index write, and loses the pages those
            // overwrote. Nothing else.
            assert!(hits + RING_INDEX_EVERY >= on_record, "round {round}: {hits} of {on_record}");
            assert!(hits + RING_INDEX_EVERY >= *last, "round {round}: {hits}, {last} before");
            *last = hits;
        }
    }
    assert!(left_by_last.iter().all(|&n| n >= RING_SLOTS - RING_INDEX_EVERY), "{left_by_last:?}");
    let _ = std::fs::remove_dir_all(&dir);
}
