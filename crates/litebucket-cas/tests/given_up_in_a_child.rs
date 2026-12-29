//! In a file of its own, because it forks.
#![cfg(unix)]

use std::time::{Duration, Instant};

use litebucket_cas::StillOnTheWay;

/// As a client is whose thread doesn't exist in the child.
struct NeverGoes;

impl Drop for NeverGoes {
    fn drop(&mut self) {
        std::thread::sleep(Duration::from_secs(60));
    }
}

#[test]
fn a_child_leaves_the_uploads_of_its_parent_alone() {
    let mut on_the_way = StillOnTheWay::default();
    on_the_way.keep(NeverGoes, Duration::from_secs(5));
    let began = Instant::now();
    // SAFETY: the child only drops what it has, and ends.
    unsafe {
        let child = libc::fork();
        if child == 0 {
            drop(on_the_way);
            libc::_exit(7);
        }
        let mut status = 0;
        while libc::waitpid(child, &raw mut status, libc::WNOHANG) == 0 {
            if began.elapsed() > Duration::from_secs(10) {
                libc::kill(child, libc::SIGKILL);
                panic!("the child waits for a thread that it doesn't have");
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(libc::WEXITSTATUS(status), 7);
    }
    std::mem::forget(on_the_way);
}
