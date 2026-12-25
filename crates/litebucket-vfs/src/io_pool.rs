//! Worker threads for blocking S3 requests, shared by every open database in the process.
//!
//! One thread runs one request at a time, so the number of threads divided by the round trip time
//! is the most requests per second the process can send. A few threads always run. More start when
//! urgent work is waiting and nobody is free, and leave again when they are no longer needed.

use std::collections::{BTreeMap, VecDeque};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use parking_lot::{Condvar, Mutex};

/// Most waiting tasks per thread before [`IoPool::is_behind`] says so, however fast S3 seems.
const MAX_WAITING_PER_THREAD: usize = 4;

/// Background tasks share the `core` threads. Upkeep goes first but never uses more than half of
/// them, so neither kind can crowd the other out.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Background {
    Upkeep,
    Other,
}

/// Urgent tasks run lowest level first, then by due time, and may start extra threads.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
pub(crate) enum Urgency {
    /// An acknowledged commit depends on it.
    CommitAtRisk,
    /// Has a deadline, but nothing is lost when it is missed.
    Deadline,
}

pub(crate) struct IoPool<T: Send + 'static> {
    name: &'static str,
    /// Threads that always run. Background tasks never use more than this many at once, which
    /// also caps how many requests per second they can cost.
    core: usize,
    max: usize,
    /// Extra threads leave once the pool has not needed all of its threads for this long.
    linger: Duration,
    run: fn(T),
    state: Mutex<State<T>>,
    work: Condvar,
    /// Moving average of one request, in microseconds, as reported by [`IoPool::observe`].
    request_us: AtomicU64,
}

struct State<T> {
    urgent: BTreeMap<(Urgency, Instant, u64), T>,
    upkeep: Lane<T>,
    other: Lane<T>,
    pushed: u64,
    taken: u64,
    threads: usize,
    /// Threads running a task. One that was just started counts as free, so that the next push does
    /// not start another in its place.
    busy: usize,
    /// When all threads were last busy at the same time.
    last_full: Instant,
}

struct Lane<T> {
    waiting: VecDeque<T>,
    running: usize,
}

impl<T: Send + 'static> IoPool<T> {
    pub(crate) fn new(
        name: &'static str,
        core: usize,
        max: usize,
        linger: Duration,
        run: fn(T),
    ) -> Self {
        Self {
            name,
            core,
            max,
            linger,
            run,
            state: Mutex::new(State {
                urgent: BTreeMap::new(),
                upkeep: Lane { waiting: VecDeque::new(), running: 0 },
                other: Lane { waiting: VecDeque::new(), running: 0 },
                pushed: 0,
                taken: 0,
                threads: 0,
                busy: 0,
                last_full: Instant::now(),
            }),
            work: Condvar::new(),
            // Until the first request has been measured, assume a slow bucket.
            request_us: AtomicU64::new(100_000),
        }
    }

    /// Start the threads that always run. Call once.
    pub(crate) fn start(&'static self) {
        self.state.lock().threads += self.core;
        for _ in 0..self.core {
            self.spawn();
        }
    }

    pub(crate) fn push_urgent(&'static self, urgency: Urgency, due: Instant, task: T) {
        let mut s = self.state.lock();
        s.pushed += 1;
        let key = (urgency, due, s.pushed);
        s.urgent.insert(key, task);
        self.wake(s);
    }

    pub(crate) fn push_background(&'static self, kind: Background, task: T) {
        let mut s = self.state.lock();
        s.lane(kind).waiting.push_back(task);
        self.wake(s);
    }

    fn wake(&'static self, mut s: parking_lot::MutexGuard<'_, State<T>>) {
        // Threads that were notified but have not woken yet still count as free, so compare with
        // everything that is waiting instead of looking for one free thread.
        let grow = s.runnable(self.core) > s.free() && s.threads < self.max;
        s.threads += usize::from(grow);
        // Starting a thread is slow on a busy machine, and commits wait for this lock.
        drop(s);
        if grow {
            self.spawn();
        }
        self.work.notify_one();
    }

    /// Whether urgent work is waiting for a thread.
    pub(crate) fn has_urgent_waiting(&self) -> bool {
        !self.state.lock().urgent.is_empty()
    }

    /// Whether an urgent task pushed now could wait longer than `limit`: all threads are busy, and
    /// the tasks ahead need more time than that at the current request time.
    pub(crate) fn is_behind(&self, limit: Duration) -> bool {
        let s = self.state.lock();
        let waiting = s.urgent.len();
        // Below `max` only while the pool grows, or when the system refuses to start more threads.
        let threads = s.threads.max(1);
        let work_us = waiting as u128 * u128::from(self.request_us.load(Ordering::Relaxed));
        waiting > s.free()
            && (waiting > threads * MAX_WAITING_PER_THREAD
                || work_us > limit.as_micros() * threads as u128)
    }

    /// Report how long one request took.
    pub(crate) fn observe(&self, request: Duration) {
        let us = request.as_micros().min(u128::from(u32::MAX)) as u64;
        // Racing updates may drop a sample, which an average does not mind.
        let old = self.request_us.load(Ordering::Relaxed);
        self.request_us.store((old * 7 + us) / 8, Ordering::Relaxed);
    }

    /// Start a thread that `threads` already counts.
    fn spawn(&'static self) {
        let thread = std::thread::Builder::new().name(self.name.into());
        if thread.spawn(move || self.work()).is_err() {
            // Refused (container limit). Not an error: the running ones keep going, and the next
            // push tries again.
            self.state.lock().threads -= 1;
        }
    }

    fn work(&'static self) {
        let mut s = self.state.lock();
        loop {
            if let Some((task, background)) = s.take(self.core) {
                s.busy += 1;
                if s.free() == 0 {
                    s.last_full = Instant::now();
                }
                drop(s);
                // A panicking task must not take its thread along: nobody would start it again.
                let _ = catch_unwind(AssertUnwindSafe(|| (self.run)(task)));
                s = self.state.lock();
                s.busy -= 1;
                if let Some(kind) = background {
                    s.lane(kind).running -= 1;
                }
                continue;
            }
            // Not "this thread was idle for a while": every task wakes another idle thread, so a
            // trickle of work would keep all of them.
            if s.threads > self.core {
                if s.last_full.elapsed() >= self.linger {
                    s.threads -= 1;
                    return;
                }
                self.work.wait_for(&mut s, self.linger);
            } else {
                self.work.wait(&mut s);
            }
        }
    }
}

impl<T> State<T> {
    fn free(&self) -> usize {
        self.threads - self.busy
    }

    fn lane(&mut self, kind: Background) -> &mut Lane<T> {
        match kind {
            Background::Upkeep => &mut self.upkeep,
            Background::Other => &mut self.other,
        }
    }

    /// Waiting tasks that may run now, given the limits of the background lanes.
    fn runnable(&self, core: usize) -> usize {
        let upkeep = self.upkeep.waiting.len().min(upkeep_max(core) - self.upkeep.running);
        let free = core - self.upkeep.running - self.other.running;
        self.urgent.len() + (upkeep + self.other.waiting.len()).min(free)
    }

    fn next_background(&self, core: usize) -> Option<Background> {
        if self.upkeep.running + self.other.running >= core {
            None
        } else if !self.upkeep.waiting.is_empty() && self.upkeep.running < upkeep_max(core) {
            Some(Background::Upkeep)
        } else {
            (!self.other.waiting.is_empty()).then_some(Background::Other)
        }
    }

    /// The next task, and its lane if it is a background one.
    fn take(&mut self, core: usize) -> Option<(T, Option<Background>)> {
        let background = self.next_background(core);
        // Every eighth task is a background one if there is any, so that urgent work can slow
        // refreshes down but never stop them.
        let background_turn = self.taken % 8 == 7 && background.is_some();
        let urgent = if background_turn { None } else { self.urgent.pop_first() };
        let found = match (urgent, background) {
            (Some((_, task)), _) => (task, None),
            (None, Some(kind)) => {
                let lane = self.lane(kind);
                lane.running += 1;
                (lane.waiting.pop_front()?, Some(kind))
            }
            (None, None) => return None,
        };
        self.taken += 1;
        Some(found)
    }
}

/// How many of the `core` threads upkeep may use at once.
fn upkeep_max(core: usize) -> usize {
    core.div_ceil(2)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::mpsc::{Receiver, Sender, channel};

    /// Reports its name when it starts, then blocks until the test lets it go.
    struct Job {
        name: &'static str,
        started: Sender<&'static str>,
        gate: Arc<(Mutex<bool>, Condvar)>,
    }

    fn run_job(job: Job) {
        job.started.send(job.name).unwrap();
        assert!(job.name != "panics", "a task that panics");
        let mut open = job.gate.0.lock();
        while !*open {
            job.gate.1.wait(&mut open);
        }
    }

    struct Rig {
        pool: &'static IoPool<Job>,
        gate: Arc<(Mutex<bool>, Condvar)>,
        tx: Sender<&'static str>,
        rx: Receiver<&'static str>,
    }

    impl Rig {
        fn new(core: usize, max: usize) -> Self {
            let linger = Duration::from_millis(50);
            let pool = Box::leak(Box::new(IoPool::new("test-pool", core, max, linger, run_job)));
            pool.start();
            let (tx, rx) = channel();
            Self { pool, gate: Arc::default(), tx, rx }
        }
        fn job(&self, name: &'static str) -> Job {
            Job { name, started: self.tx.clone(), gate: Arc::clone(&self.gate) }
        }
        fn urgent(&self, name: &'static str) {
            self.pool.push_urgent(Urgency::Deadline, Instant::now(), self.job(name));
        }
        fn started(&self, n: usize) -> Vec<&'static str> {
            (0..n).map(|_| self.rx.recv_timeout(Duration::from_secs(10)).unwrap()).collect()
        }
        fn nothing_starts(&self) {
            assert!(self.rx.recv_timeout(Duration::from_millis(100)).is_err());
        }
        fn open_gate(&self) {
            *self.gate.0.lock() = true;
            self.gate.1.notify_all();
        }
        fn threads_become(&self, n: usize) {
            let give_up = Instant::now() + Duration::from_secs(10);
            while self.pool.state.lock().threads != n {
                assert!(Instant::now() < give_up, "{} threads", self.pool.state.lock().threads);
                std::thread::sleep(Duration::from_millis(5));
            }
        }
    }

    #[test]
    fn grows_only_when_everyone_is_busy_stops_at_max_and_shrinks_again() {
        let rig = Rig::new(2, 5);
        rig.urgent("a");
        rig.urgent("b");
        rig.started(2);
        assert_eq!(rig.pool.state.lock().threads, 2, "two tasks fit the two threads");
        for _ in 0..10 {
            rig.urgent("c");
        }
        rig.started(3);
        rig.nothing_starts();
        assert_eq!(rig.pool.state.lock().threads, 5);
        rig.open_gate();
        rig.started(7);
        rig.threads_become(2);
        rig.urgent("still works");
        rig.started(1);
    }

    #[test]
    fn a_trickle_of_work_does_not_keep_extra_threads() {
        let rig = Rig::new(2, 12);
        for _ in 0..12 {
            rig.urgent("burst");
        }
        rig.started(12);
        rig.open_gate();
        // One short task at a time, far more often than the threads linger.
        let give_up = Instant::now() + Duration::from_secs(10);
        while rig.pool.state.lock().threads > 2 {
            assert!(Instant::now() < give_up, "{} threads", rig.pool.state.lock().threads);
            rig.urgent("trickle");
            rig.started(1);
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    #[test]
    fn a_burst_is_not_left_waiting_behind_threads_that_have_not_woken_yet() {
        let rig = Rig::new(4, 32);
        for _ in 0..32 {
            rig.urgent("burst");
        }
        rig.started(32); // blocked tasks, so all 32 run at the same time
        rig.open_gate();
    }

    #[test]
    fn background_tasks_never_start_threads_and_cannot_be_starved() {
        let rig = Rig::new(2, 8);
        for _ in 0..5 {
            rig.pool.push_background(Background::Other, rig.job("background"));
        }
        rig.started(2);
        rig.nothing_starts();
        assert_eq!(rig.pool.state.lock().threads, 2);
        // Urgent work gets a new thread instead of waiting for a background task to finish.
        rig.urgent("urgent");
        assert_eq!(rig.started(1), ["urgent"]);
        rig.open_gate();
        rig.started(3);

        // One thread, a queue full of urgent work: a background task still gets a turn.
        let rig = Rig::new(1, 1);
        rig.urgent("first");
        rig.started(1);
        rig.pool.push_background(Background::Other, rig.job("background"));
        for _ in 0..50 {
            rig.urgent("urgent");
        }
        rig.open_gate();
        let order = rig.started(51);
        let turn = order.iter().position(|n| *n == "background").unwrap();
        assert!(turn < 8, "background task ran after {turn} urgent ones");
    }

    #[test]
    fn upkeep_goes_first_but_only_on_half_of_the_background_threads() {
        let rig = Rig::new(4, 8);
        for _ in 0..4 {
            rig.pool.push_background(Background::Upkeep, rig.job("upkeep"));
        }
        assert_eq!(rig.started(2), ["upkeep", "upkeep"]);
        rig.nothing_starts();
        for _ in 0..3 {
            rig.pool.push_background(Background::Other, rig.job("other"));
        }
        assert_eq!(rig.started(2), ["other", "other"]);
        rig.nothing_starts();
        assert_eq!(rig.pool.state.lock().threads, 4);
        rig.open_gate();
        rig.started(3);
    }

    #[test]
    fn tasks_that_protect_commits_go_first_then_the_earliest_deadline() {
        let rig = Rig::new(1, 1);
        rig.urgent("running");
        rig.started(1);
        let now = Instant::now();
        let later = now + Duration::from_secs(1);
        rig.pool.push_urgent(Urgency::Deadline, later, rig.job("deadline later"));
        rig.pool.push_urgent(Urgency::Deadline, now, rig.job("deadline now"));
        rig.pool.push_urgent(Urgency::CommitAtRisk, later, rig.job("commit"));
        rig.open_gate();
        assert_eq!(rig.started(3), ["commit", "deadline now", "deadline later"]);
    }

    #[test]
    fn a_panicking_task_does_not_cost_a_thread() {
        let rig = Rig::new(1, 1);
        for _ in 0..3 {
            rig.urgent("panics");
        }
        rig.urgent("after");
        assert_eq!(rig.started(4), ["panics", "panics", "panics", "after"]);
        rig.open_gate();
    }

    #[test]
    fn is_behind_when_the_queue_needs_longer_than_the_limit() {
        let rig = Rig::new(2, 2);
        let limit = Duration::from_millis(500);
        assert!(!rig.pool.is_behind(limit), "nothing to do");
        for _ in 0..2 {
            rig.urgent("running");
        }
        rig.started(2);
        assert!(!rig.pool.is_behind(limit), "busy, but nothing is waiting");
        for _ in 0..4 {
            rig.urgent("waiting");
        }
        for _ in 0..100 {
            rig.pool.observe(Duration::from_millis(100));
        }
        assert!(!rig.pool.is_behind(limit), "4 requests of 100 ms on 2 threads: 200 ms");
        assert!(rig.pool.is_behind(Duration::from_millis(150)));
        for _ in 0..100 {
            rig.pool.observe(Duration::from_millis(400));
        }
        assert!(rig.pool.is_behind(limit), "4 requests of 400 ms on 2 threads: 800 ms");
        for _ in 0..100 {
            rig.pool.observe(Duration::ZERO);
        }
        for _ in 0..4 {
            rig.urgent("waiting");
        }
        assert!(!rig.pool.is_behind(limit));
        rig.urgent("one more than 4 per thread");
        assert!(rig.pool.is_behind(limit), "bounded even when requests look free");
        rig.open_gate();
    }
}
