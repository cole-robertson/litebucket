//! Keeping a forked child from acting as its parent.
//!
//! `fork` copies all memory but only the calling thread. In the child, every global still says that
//! worker threads and connections exist, and a lock that another thread held stays locked forever.
//! So nothing made before a fork is used after it: globals live in [`PerProcess`] and start again
//! empty, and handles carry a [`MadeIn`] and refuse to work in a process that didn't make them.
//!
//! What a child needs from its parent, such as our VFS in SQLite, is made with [`call_once`], and a `fork` waits for that.

use std::sync::Once;
use std::sync::atomic::{AtomicPtr, Ordering};

/// Which process made something. Checking costs one relaxed load and a compare.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MadeIn(u32);

impl MadeIn {
    pub fn this_process() -> Self {
        forks::watch();
        Self(forks::count())
    }

    #[inline]
    pub fn is_this_process(self) -> bool {
        self.0 == forks::count()
    }
}

/// Like [`Once::call_once`], for what counts in children as well. In the child of a `fork` in the middle of it, `once` would never be done, and
/// SQLite would keep its own lock for its start. So the `fork` waits until `init` is through, for 5 seconds at most.
///
/// `init` must be short, and may neither fork nor call this again.
pub fn call_once(once: &Once, init: impl FnOnce()) {
    if !once.is_completed() {
        let _no_fork = forks::NoFork::now();
        once.call_once(init);
    }
}

#[cfg(unix)]
mod forks {
    use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering};
    use std::time::{Duration, Instant};

    /// The thread that forks right now, or that may not be interrupted by a fork. No lock of the system: the child has to let go of it, too.
    static HOLDER: AtomicUsize = AtomicUsize::new(0);

    fn me() -> usize {
        // SAFETY: it only says which thread this is, and that's the same in the child.
        unsafe { libc::pthread_self() as usize }
    }

    /// Twice in a row is once, see [`watch`].
    fn take(patience: Duration) {
        let since = Instant::now();
        while HOLDER.compare_exchange(0, me(), Ordering::Acquire, Ordering::Relaxed).is_err_and(|holder| holder != me())
            && since.elapsed() < patience
        {
            std::thread::sleep(Duration::from_micros(50));
        }
    }

    /// If another thread doesn't get done with its start, the fork goes on without it, and the child can hang.
    extern "C" fn before_fork() {
        take(Duration::from_secs(5));
    }

    /// After a fork as well.
    extern "C" fn let_go() {
        let _ = HOLDER.compare_exchange(me(), 0, Ordering::Release, Ordering::Relaxed);
    }

    pub(super) struct NoFork;

    impl NoFork {
        pub(super) fn now() -> Self {
            watch();
            take(Duration::MAX);
            Self
        }
    }

    impl Drop for NoFork {
        fn drop(&mut self) {
            let_go();
        }
    }

    /// How many forks lie between this process and the one that loaded the library.
    static FORKS: AtomicU32 = AtomicU32::new(0);
    static WATCHING: AtomicBool = AtomicBool::new(false);

    /// Runs in the child before `fork` returns, where only async-signal-safe work is allowed.
    extern "C" fn in_child() {
        FORKS.fetch_add(1, Ordering::Relaxed);
        HOLDER.store(0, Ordering::Release);
    }

    /// Must come before anything is marked with the current count. No `Once`: a fork in the middle
    /// of one would block the child. Registering twice only makes a fork count twice.
    pub(super) fn watch() {
        if !WATCHING.load(Ordering::Acquire) {
            // SAFETY: `in_child` only touches atomics.
            let rc = unsafe { libc::pthread_atfork(Some(before_fork), Some(let_go), Some(in_child)) };
            assert_eq!(rc, 0, "pthread_atfork failed");
            WATCHING.store(true, Ordering::Release);
        }
    }

    #[inline]
    pub(super) fn count() -> u32 {
        FORKS.load(Ordering::Relaxed)
    }
}

#[cfg(not(unix))]
mod forks {
    pub(super) struct NoFork;
    impl NoFork {
        pub(super) fn now() -> Self {
            Self
        }
    }
    pub(super) fn watch() {}
    #[inline]
    pub(super) fn count() -> u32 {
        0
    }
}

/// A `OnceLock` for a `static` that is empty again in a forked child.
///
/// It takes no lock, so a fork can't catch one held. Threads that race for the first use may each
/// run `init`, and all get the same winner. The parent's value is leaked in the child: dropping it
/// would join threads that don't exist there, or delete files the parent still uses.
pub struct PerProcess<T: 'static> {
    slot: AtomicPtr<Slot<T>>,
}

struct Slot<T> {
    made_in: MadeIn,
    value: T,
}

impl<T: Send + Sync + 'static> PerProcess<T> {
    #[allow(clippy::new_without_default)]
    pub const fn new() -> Self {
        Self { slot: AtomicPtr::new(std::ptr::null_mut()) }
    }

    #[inline]
    pub fn get_or_init(&self, init: impl FnOnce() -> T) -> &'static T {
        let current = self.slot.load(Ordering::Acquire);
        // SAFETY: a published slot is never changed or freed.
        match unsafe { current.as_ref() } {
            Some(slot) if slot.made_in.is_this_process() => &slot.value,
            _ => self.install(current, init()),
        }
    }

    #[cold]
    fn install(&self, stale: *mut Slot<T>, value: T) -> &'static T {
        let fresh = Box::into_raw(Box::new(Slot { made_in: MadeIn::this_process(), value }));
        let installed =
            match self.slot.compare_exchange(stale, fresh, Ordering::AcqRel, Ordering::Acquire) {
                Ok(_) => fresh,
                Err(winner) => {
                    // SAFETY: `fresh` was never published. `winner` replaced `stale` in this process.
                    drop(unsafe { Box::from_raw(fresh) });
                    winner
                }
            };
        // SAFETY: as above.
        unsafe { &(*installed).value }
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::sync::Mutex;
    use std::sync::atomic::AtomicBool;

    /// Runs `check` in a forked child, which must not return to the test harness.
    fn passes_in_child(check: impl FnOnce() -> bool) -> bool {
        // SAFETY: the child runs `check` and exits without unwinding or running exit handlers.
        unsafe {
            let pid = libc::fork();
            if pid == 0 {
                let ok = std::panic::catch_unwind(std::panic::AssertUnwindSafe(check));
                libc::_exit(if matches!(ok, Ok(true)) { 0 } else { 1 });
            }
            let mut status = 0;
            assert_eq!(libc::waitpid(pid, &mut status, 0), pid);
            libc::WIFEXITED(status) && libc::WEXITSTATUS(status) == 0
        }
    }

    #[test]
    fn a_child_starts_with_an_empty_global_even_if_the_parents_lock_is_held() {
        static LIST: PerProcess<Mutex<Vec<&str>>> = PerProcess::new();
        let list = || LIST.get_or_init(Default::default);
        list().lock().unwrap().push("parent");
        let held = list().lock().unwrap();
        assert!(passes_in_child(|| {
            let empty = list().lock().unwrap().is_empty();
            list().lock().unwrap().push("child");
            // A worker that forks again (Puma's fork_worker) gives its child the same guarantee.
            empty && passes_in_child(|| list().lock().unwrap().is_empty())
        }));
        drop(held);
        assert_eq!(*list().lock().unwrap(), ["parent"]);
    }

    /// Otherwise the child would wait forever for a thread that it doesn't have.
    #[test]
    fn a_fork_waits_for_a_start_that_is_under_way() {
        static START: Once = Once::new();
        let (begins, has_begun) = std::sync::mpsc::channel();
        std::thread::scope(|threads| {
            threads.spawn(move || {
                call_once(&START, || {
                    begins.send(()).unwrap();
                    std::thread::sleep(std::time::Duration::from_millis(300));
                });
            });
            has_begun.recv().unwrap();
            assert!(passes_in_child(|| {
                // SAFETY: it ends a child that hangs.
                unsafe { libc::alarm(20) };
                call_once(&START, || panic!("the parent has done that"));
                START.is_completed()
            }));
        });
        // The next ones find nothing in their way, in the parent and in a child of the child.
        assert!(passes_in_child(|| passes_in_child(|| {
            static ANOTHER: Once = Once::new();
            call_once(&ANOTHER, || ());
            ANOTHER.is_completed()
        })));
    }

    /// A process that can't fork any more would be worse than a child that hangs.
    ///
    /// In a process of its own: its child lives for five seconds. Here, it would keep every connection open that another test has just then.
    #[test]
    fn a_fork_doesnt_wait_forever_for_a_start_that_is_stuck() {
        if std::env::var_os("LB_FORKS_ALONE").is_none() {
            let mut alone = std::process::Command::new(std::env::current_exe().unwrap());
            alone.args(["--exact", "fork::tests::a_fork_doesnt_wait_forever_for_a_start_that_is_stuck", "--nocapture"]).env("LB_FORKS_ALONE", "1");
            let out = alone.output().unwrap();
            let said = String::from_utf8_lossy(&out.stdout);
            assert!(out.status.success() && said.contains("IT FORKED"), "{said}{}", String::from_utf8_lossy(&out.stderr));
            return;
        }
        static STUCK: Once = Once::new();
        static HAS_BEGUN: AtomicBool = AtomicBool::new(false);
        std::thread::spawn(|| {
            call_once(&STUCK, || {
                HAS_BEGUN.store(true, Ordering::Release);
                std::thread::sleep(std::time::Duration::from_secs(3600));
            });
        });
        while !HAS_BEGUN.load(Ordering::Acquire) {
            std::thread::yield_now();
        }
        let since = std::time::Instant::now();
        assert!(passes_in_child(|| {
            static ANOTHER: Once = Once::new();
            call_once(&ANOTHER, || ());
            ANOTHER.is_completed()
        }));
        assert!((4..60).contains(&since.elapsed().as_secs()), "{:?}", since.elapsed());
        println!("IT FORKED");
    }

    #[test]
    fn a_child_knows_what_its_parent_made() {
        let parents = MadeIn::this_process();
        assert!(parents.is_this_process());
        assert!(passes_in_child(|| {
            !parents.is_this_process() && MadeIn::this_process().is_this_process()
        }));
        assert!(parents.is_this_process());
    }

    #[test]
    fn racing_first_uses_agree_on_one_value() {
        for _ in 0..200 {
            let cell: &PerProcess<usize> = Box::leak(Box::new(PerProcess::new()));
            let seen: Vec<usize> = std::thread::scope(|s| {
                let threads: Vec<_> =
                    (0..4).map(|i| s.spawn(move || *cell.get_or_init(|| i))).collect();
                threads.into_iter().map(|t| t.join().unwrap()).collect()
            });
            assert!(seen.iter().all(|v| *v == seen[0]), "{seen:?}");
        }
    }
}
