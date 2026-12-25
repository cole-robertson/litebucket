//! Finding and fetching the `ltx/` frames a cold open or a reload needs on top of its snapshot.

use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

use litebucket_cas::{BlockingObjectStore, ListedObject, S3Error};
use parking_lot::{Condvar, Mutex, MutexGuard};

use crate::ltx::LtxHeader;
use crate::vfs::VfsError;

/// The listing of `ltx/`, sorted, without paging through history the snapshot already covers.
///
/// `first_page` was read together with the manifest, before `base_txid` was known. Retained history
/// sorts first, so when that page didn't reach the end, carry on after the base.
pub(crate) fn finish_listing(
    s3: &dyn BlockingObjectStore,
    ltx_prefix: &str,
    first_page: (Vec<ListedObject>, bool),
    base_txid: u64,
) -> Result<Vec<ListedObject>, S3Error> {
    let (mut objects, truncated) = first_page;
    if truncated {
        let base = format!("{ltx_prefix}{base_txid:016x}.ltx");
        let after = objects.last().map_or(base.clone(), |o| o.key.clone().max(base));
        let rest = s3.list_prefix_after(ltx_prefix, Some(&after))?;
        // A store that ignores `start-after` sends everything again.
        objects.extend(rest.into_iter().filter(|o| o.key > after));
    }
    objects.sort_by(|a, b| a.key.cmp(&b.key));
    Ok(objects)
}

/// Fail unless `frames`, sorted by their last txid, cover every txid after `base_txid`.
///
/// The manifest and the listing are read at different moments. When a compaction lands in between, the
/// manifest is the old one and the frames right after it may be deleted already. A compaction publishes
/// its manifest before it deletes anything, so whoever gets this error can start over and find it.
pub(crate) fn check_no_gap<'a>(
    ltx_prefix: &str,
    base_txid: u64,
    frames: impl DoubleEndedIterator<Item = &'a LtxHeader>,
) -> Result<(), VfsError> {
    let missing = |after: u64, before: u64| {
        VfsError::S3(S3Error::NotFound(format!(
            "{ltx_prefix} has no frames for txid {}..={}",
            after + 1,
            before - 1
        )))
    };
    // From the newest back: an interrupted rollup leaves some of the frames it merged, with holes
    // between them, and the merged frame that covers them all comes later.
    let mut covered_from = None;
    for hdr in frames.rev() {
        let reached = hdr.max_txid.max(base_txid);
        if let Some(from) = covered_from
            && reached.saturating_add(1) < from
        {
            return Err(missing(reached, from));
        }
        if hdr.is_snapshot() || hdr.is_chunk_commit() {
            // Carries the whole database: nothing before it matters.
            return Ok(());
        }
        covered_from = Some(covered_from.map_or(hdr.min_txid, |from: u64| from.min(hdr.min_txid)));
    }
    match covered_from {
        Some(from) if base_txid.saturating_add(1) < from => Err(missing(base_txid, from)),
        _ => Ok(()),
    }
}

/// Threads one batch may use.
const MAX_THREADS: usize = 64;
/// Threads a batch gets however busy the process is, and where backing off stops.
const MIN_THREADS: usize = 12;
/// Fetches in flight in the whole process. With 100 databases opening at once, both fewer and more
/// were slower: the HTTP client keeps 64 idle connections, so a bigger crowd mostly adds handshakes.
const MAX_IN_FLIGHT: usize = 256;

/// Bounds the fetches of all batches in the process together.
pub(crate) struct FetchGate {
    max_in_flight: fn() -> usize,
    load: Mutex<Load>,
    landed: Condvar,
}

struct Load {
    /// The process these were counted in.
    pid: u32,
    threads: usize,
    in_flight: usize,
}

pub(crate) static FETCHES: FetchGate = FetchGate::new(max_in_flight);

/// AWS and R2 only speak HTTP/1.1, so every fetch in flight is a socket of its own: leave the process
/// three quarters of its file descriptors.
fn max_in_flight() -> usize {
    (open_file_limit() / 4).clamp(1, MAX_IN_FLIGHT)
}

fn open_file_limit() -> usize {
    #[cfg(unix)]
    {
        let mut files = libc::rlimit { rlim_cur: 0, rlim_max: 0 };
        // SAFETY: `files` is a valid `rlimit` to write to.
        if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut files) } == 0 {
            return usize::try_from(files.rlim_cur).unwrap_or(usize::MAX);
        }
    }
    1024
}

/// Gives back what it counted when dropped, also when a fetch panics.
struct Undo<F: FnMut()>(F);
impl<F: FnMut()> Drop for Undo<F> {
    fn drop(&mut self) {
        (self.0)();
    }
}

impl FetchGate {
    const fn new(max_in_flight: fn() -> usize) -> Self {
        Self {
            max_in_flight,
            load: Mutex::new(Load { pid: 0, threads: 0, in_flight: 0 }),
            landed: Condvar::new(),
        }
    }

    fn load(&self) -> MutexGuard<'_, Load> {
        let mut load = self.load.lock();
        let pid = std::process::id();
        if load.pid != pid {
            // Forked: whatever the parent was fetching doesn't land here.
            *load = Load { pid, threads: 0, in_flight: 0 };
        }
        load
    }

    /// `fetch(0)..fetch(n - 1)`, in order, or the first error.
    pub(crate) fn fetch_all<T: Send>(
        &self,
        parallel: bool,
        n: usize,
        fetch: impl Fn(usize) -> Result<T, VfsError> + Sync,
    ) -> Result<Vec<T>, VfsError> {
        if n <= 1 || !parallel {
            return (0..n).map(fetch).collect();
        }
        let limit = (self.max_in_flight)();
        let threads = {
            let mut load = self.load();
            let spare = limit.saturating_sub(load.threads).max(MIN_THREADS);
            let threads = n.min(MAX_THREADS).min(spare);
            load.threads += threads;
            threads
        };
        let _threads = Undo(|| self.load().threads -= threads);

        let out: Vec<Mutex<Option<T>>> = (0..n).map(|_| Mutex::new(None)).collect();
        let mut round = threads;
        loop {
            let todo: Vec<usize> = (0..n).filter(|&i| out[i].lock().is_none()).collect();
            if todo.is_empty() {
                return Ok(out.into_iter().filter_map(Mutex::into_inner).collect());
            }
            round = self.fetch_round(limit, round.min(todo.len()), todo.len(), |i| {
                *out[todo[i]].lock() = Some(fetch(todo[i])?);
                Ok(())
            })?;
        }
    }

    /// Fetch what it can with up to `threads` threads, and return how many to go on with.
    ///
    /// A store that says "slow down" to more than [`MIN_THREADS`], after the client's own retries,
    /// gets half as many. What it turned down is left for the next round.
    fn fetch_round(
        &self,
        limit: usize,
        threads: usize,
        n: usize,
        fetch: impl Fn(usize) -> Result<(), VfsError> + Sync,
    ) -> Result<usize, VfsError> {
        let allowed = AtomicUsize::new(threads);
        let next = AtomicUsize::new(0);
        let failed = Mutex::new(None);
        let stop = || next.fetch_max(n, Relaxed);
        let work = |id: usize| {
            while id < allowed.load(Relaxed) {
                let i = next.fetch_add(1, Relaxed);
                if i >= n {
                    break;
                }
                let crowd = allowed.load(Relaxed);
                match self.fetch_one(limit, || fetch(i)) {
                    Ok(()) => {}
                    Err(VfsError::S3(S3Error::Status { status: 429 | 503, .. })) if threads > MIN_THREADS => {
                        if crowd > MIN_THREADS {
                            let fewer = (crowd / 2).max(MIN_THREADS);
                            let _ = allowed.compare_exchange(crowd, fewer, Relaxed, Relaxed);
                        } else {
                            stop();
                        }
                    }
                    Err(e) => {
                        failed.lock().get_or_insert(e);
                        stop();
                    }
                }
            }
        };
        std::thread::scope(|s| {
            for id in 1..threads {
                let work = &work;
                // Out of threads: go on with those there are.
                if std::thread::Builder::new().spawn_scoped(s, move || work(id)).is_err() {
                    break;
                }
            }
            work(0);
        });
        failed.into_inner().map_or(Ok(allowed.into_inner()), Err)
    }

    fn fetch_one<T>(&self, limit: usize, fetch: impl Fn() -> T) -> T {
        let mut load = self.load();
        while load.in_flight >= limit {
            self.landed.wait(&mut load);
        }
        load.in_flight += 1;
        drop(load);
        let _in_flight = Undo(|| {
            self.load().in_flight -= 1;
            self.landed.notify_one();
        });
        fetch()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn slow_down() -> VfsError {
        VfsError::S3(S3Error::Status { status: 503, key: "k".into(), body: "SlowDown".into() })
    }

    fn idle(gate: &FetchGate) -> bool {
        let load = gate.load();
        (load.threads, load.in_flight) == (0, 0)
    }

    /// Counts how many run at once and the most there ever were.
    #[derive(Default)]
    struct Crowd {
        now: AtomicUsize,
        most: AtomicUsize,
    }
    impl Crowd {
        fn join(&self) -> usize {
            let now = self.now.fetch_add(1, Relaxed) + 1;
            self.most.fetch_max(now, Relaxed);
            std::thread::sleep(Duration::from_millis(2));
            self.now.fetch_sub(1, Relaxed);
            now
        }
    }

    #[test]
    fn the_limit_holds_for_all_batches_together() {
        let gate = FetchGate::new(|| 8);
        let crowd = Crowd::default();
        std::thread::scope(|s| {
            for _ in 0..20 {
                s.spawn(|| {
                    let got = gate.fetch_all(true, 30, |i| {
                        crowd.join();
                        Ok(i)
                    });
                    assert_eq!(got.unwrap(), (0..30).collect::<Vec<_>>());
                });
            }
        });
        assert_eq!(crowd.most.load(Relaxed), 8);
        assert!(idle(&gate));
    }

    #[test]
    fn a_busy_process_gives_a_batch_fewer_threads_but_never_too_few() {
        let gate = FetchGate::new(|| 100);
        for (busy, most) in [(0, MAX_THREADS), (80, 20), (100, MIN_THREADS), (500, MIN_THREADS)] {
            gate.load().threads = busy;
            let crowd = Crowd::default();
            gate.fetch_all(true, 1_000, |_| Ok(crowd.join())).unwrap();
            assert!(crowd.most.load(Relaxed) <= most, "{busy} busy");
            assert_eq!(gate.load().threads, busy);
        }
    }

    #[test]
    fn a_store_that_wants_fewer_requests_gets_fewer() {
        let gate = FetchGate::new(|| 1024);
        let crowd = Crowd::default();
        let got = gate.fetch_all(true, 500, |i| if crowd.join() > 20 { Err(slow_down()) } else { Ok(i) });
        assert_eq!(got.unwrap(), (0..500).collect::<Vec<_>>());

        // One that never answers fails the batch, soon.
        let tries = AtomicUsize::new(0);
        let got: Result<Vec<()>, _> = gate.fetch_all(true, 500, |_| {
            tries.fetch_add(1, Relaxed);
            Err(slow_down())
        });
        assert!(matches!(got, Err(VfsError::S3(S3Error::Status { status: 503, .. }))));
        assert!(tries.load(Relaxed) <= 4 * MAX_THREADS, "{tries:?}");

        // Few enough threads from the start: its answer is final, as it always was.
        tries.store(0, Relaxed);
        let got: Result<Vec<()>, _> = gate.fetch_all(true, MIN_THREADS, |_| {
            tries.fetch_add(1, Relaxed);
            Err(slow_down())
        });
        assert!(got.is_err() && tries.load(Relaxed) <= MIN_THREADS);
    }

    #[test]
    fn the_first_error_stops_the_batch() {
        let gate = FetchGate::new(|| 1024);
        let tries = AtomicUsize::new(0);
        let got: Result<Vec<()>, _> = gate.fetch_all(true, 10_000, |i| {
            tries.fetch_add(1, Relaxed);
            std::thread::sleep(Duration::from_millis(1));
            if i == 3 { Err(VfsError::S3(S3Error::NotFound("gone".into()))) } else { Ok(()) }
        });
        assert!(matches!(got, Err(VfsError::S3(S3Error::NotFound(_)))));
        assert!(tries.load(Relaxed) < 5_000);
    }

    #[test]
    fn a_panicking_fetch_gives_its_place_back() {
        let gate = FetchGate::new(|| 4);
        let run = std::panic::AssertUnwindSafe(|| {
            let _ = gate.fetch_all(true, 20, |i| if i == 5 { panic!("test") } else { Ok(i) });
        });
        assert!(std::panic::catch_unwind(run).is_err());
        assert!(idle(&gate));
    }

    #[test]
    fn a_forked_child_starts_with_every_place_free() {
        let gate = FetchGate::new(|| 4);
        *gate.load.lock() = Load { pid: std::process::id() + 1, threads: 4, in_flight: 4 };
        assert_eq!(gate.fetch_all(true, 3, Ok).unwrap(), [0, 1, 2]);
        assert!(idle(&gate));
    }

    #[test]
    fn a_gap_is_what_no_frame_covers() {
        let frame = |min_txid, max_txid, flags| LtxHeader {
            flags,
            page_size: 4096,
            commit_pages: 1,
            min_txid,
            max_txid,
            timestamp_ms: 0,
            page_count: 1,
            payload_crc64: 0,
        };
        let ok = |base, frames: &[LtxHeader]| check_no_gap("p/ltx/", base, frames.iter()).is_ok();
        let inc = crate::ltx::LTX_FLAG_INCREMENTAL;
        let snap = crate::ltx::LTX_FLAG_SNAPSHOT;
        assert!(ok(0, &[]) && ok(7, &[]));
        assert!(ok(0, &[frame(1, 1, inc), frame(2, 2, inc)]));
        assert!(!ok(0, &[frame(2, 2, inc)]));
        assert!(!ok(5, &[frame(6, 6, inc), frame(8, 8, inc)]));
        // Rollups are named by their last txid, may start below the base and overlap their sources.
        assert!(ok(5, &[frame(3, 9, inc), frame(10, 10, inc)]));
        assert!(ok(5, &[frame(6, 9, inc), frame(9, 9, inc), frame(10, 10, inc)]));
        assert!(!ok(5, &[frame(7, 9, inc)]));
        // An interrupted rollup: holes between the frames it left, all covered by the merged one.
        assert!(ok(5, &[frame(8, 8, inc), frame(11, 11, inc), frame(6, 12, inc), frame(13, 13, inc)]));
        assert!(!ok(5, &[frame(8, 8, inc), frame(11, 11, inc), frame(7, 12, inc)]));
        assert!(!ok(5, &[frame(8, 8, inc), frame(11, 11, inc)]));
        // A frame at or below the base is no hole.
        assert!(ok(5, &[frame(3, 4, inc), frame(6, 6, inc)]));
        // A whole database needs nothing before it.
        assert!(ok(5, &[frame(20, 20, snap), frame(21, 21, inc)]));
        assert!(ok(5, &[frame(9, 9, inc), frame(20, 20, snap), frame(21, 21, inc)]));
        assert!(!ok(5, &[frame(20, 20, snap), frame(22, 22, inc)]));
    }
}
