//! What `beside` does if the system refuses a thread.
#![cfg(target_os = "linux")]

use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};

use litebucket_cas::threads::beside;

/// In a process of its own, because the limit holds for all of it.
#[test]
fn without_threads() {
    if std::env::var_os("LB_WITHOUT_THREADS").is_none() {
        return;
    }
    let none = libc::rlimit { rlim_cur: 1, rlim_max: 1 };
    // SAFETY: it only reads the limit that it gets.
    assert_eq!(unsafe { libc::setrlimit(libc::RLIMIT_NPROC, &none) }, 0);
    assert!(std::panic::catch_unwind(|| std::thread::scope(|scope| scope.spawn(|| ()).join())).is_err(), "it gets threads all the same, so this shows nothing");
    let (next, done) = (AtomicUsize::new(0), AtomicUsize::new(0));
    let (one, sum, crashed) = std::thread::scope(|scope| {
        let one = beside(scope, || String::from("done"));
        for _ in 0..4 {
            beside(scope, || while next.fetch_add(1, Ordering::Relaxed) < 100 {
                done.fetch_add(1, Ordering::Relaxed);
            });
        }
        let crashed = beside(scope, || -> u8 { panic!("only this work") });
        assert!(!one.has_a_thread());
        (one.join().unwrap(), done.load(Ordering::Relaxed), crashed.join().is_err())
    });
    assert_eq!((one.as_str(), sum, crashed), ("done", 100, true));
    let nobody_asks = std::panic::catch_unwind(|| std::thread::scope(|scope| { beside(scope, || panic!("nobody asks for this")); }));
    assert!(nobody_asks.is_err(), "the caller goes on with half a result");
    println!("ALL WITHOUT A THREAD");
}

#[test]
fn work_is_done_with_and_without_a_thread() {
    let result = std::thread::scope(|scope| {
        let work = beside(scope, std::thread::current);
        assert!(work.has_a_thread());
        work.join().unwrap().id()
    });
    assert_ne!(result, std::thread::current().id());
    // SAFETY: it only asks.
    if unsafe { libc::geteuid() } == 0 {
        eprintln!("NOT TESTED: root always gets a thread");
        return;
    }
    let mut child = Command::new(std::env::current_exe().unwrap());
    let out = child.args(["--exact", "without_threads", "--nocapture", "--test-threads", "1"]).env("LB_WITHOUT_THREADS", "1").output().unwrap();
    let said = String::from_utf8_lossy(&out.stdout);
    assert!(out.status.success() && said.contains("ALL WITHOUT A THREAD"), "{said}{}", String::from_utf8_lossy(&out.stderr));
}
