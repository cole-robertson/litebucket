//! Whether the owner of a lease is gone. The clocks of two servers can differ, so nobody compares them. A lease is over if its file hasn't been renewed
//! for its whole time: by the stopwatch of whoever wants it, or by the clock of the bucket.
//!
//! The owner stops before that. It counts from before it has sent its last renewal, and only trusts three quarters of the time.

use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

use crate::fork::PerProcess;

/// What the file of a lease says. Whatever changes in here, its owner has done, or somebody else has it now. A wish for the lease isn't in here.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Held {
    pub owner: String,
    pub epoch: u64,
    /// By the owner's clock. 0: it was given back.
    pub expires_at_ms: i64,
    /// Up to v0.8.3, nobody wrote these two down. An older version also drops them when it writes its wish. Then the watching begins again.
    pub ttl_ms: Option<i64>,
    /// Each renewal counts it up. `expires_at_ms` alone can be the same twice, if the owner's clock is set back.
    pub renewals: Option<u64>,
}

/// `Last-Modified` only has whole seconds, so two of them can be up to one further apart than the writes were. The other two are for buckets with several
/// servers, whose clocks can differ.
const MORE_BY_THE_BUCKET_MS: i64 = 3_000;

/// No lease lasts longer: `clone` takes its for 30 s, and 8 s more for each MB. What says so in its file is wrong.
const LONGEST_MS: i64 = 24 * 3_600_000;

#[derive(Debug, Clone)]
struct Seen {
    held: Held,
    since: Instant,
    /// When the bucket got the file, in seconds, by its own clock.
    written: Option<i64>,
    was_written_again: bool,
}

/// The lease of somebody else, as long as it stays as it is.
#[derive(Debug, Clone, Default)]
pub struct Watch {
    seen: Option<Seen>,
    /// It counts for so much longer than it says.
    pub more_ms: i64,
}

impl Watch {
    /// Whether others may take it. `written` is the file's `Last-Modified`, and `None` if the bucket doesn't say. `now` is by [`now`], and `clock_ms` by
    /// our clock. That one alone never counts.
    pub fn is_over(&mut self, held: Held, written: Option<i64>, our_ttl_ms: i64, now: Instant, clock_ms: i64) -> bool {
        if held.expires_at_ms == 0 {
            return true;
        }
        let known = held.ttl_ms.filter(|ttl_ms| (1..=LONGEST_MS).contains(ttl_ms));
        let (ttl_ms, our_clock_agrees) = (known.unwrap_or(our_ttl_ms) + self.more_ms, held.expires_at_ms.saturating_add(self.more_ms) <= clock_ms);
        let mut seen = match self.seen.take() {
            Some(seen) if seen.held == held => seen,
            before => {
                let was_written_again = before.is_some_and(|seen| seen.was_written_again && (&seen.held.owner, seen.held.epoch) == (&held.owner, held.epoch));
                Seen { held, since: now, written, was_written_again }
            }
        };
        seen.written = seen.written.or(written);
        let watched_ms = now.saturating_duration_since(seen.since).as_millis() as i64;
        let apart_ms = seen.written.zip(written).map_or(0, |(first, last)| (last - first) * 1_000);
        self.seen = Some(seen);
        // If we don't know how long its owner has it, our own time counts, and only if our clock says the same.
        watched_ms >= ttl_ms && (known.is_some() || our_clock_agrees) || apart_ms >= ttl_ms + MORE_BY_THE_BUCKET_MS && our_clock_agrees || watched_ms >= LONGEST_MS
    }

    /// Whether to write the file once more, with `If-Match`, and look again: as it is, or with a wish. The bucket gives it a new time, and if that's long after
    /// the one before, nobody has renewed it since. So whoever comes after a crash doesn't have to watch first.
    ///
    /// Only if our clock says that the lease is over, and once for each owner: an owner that is alive has to get its renewals through.
    pub fn may_write_it_again(&mut self, clock_ms: i64) -> bool {
        let may = |seen: &&mut Seen| seen.held.expires_at_ms.saturating_add(self.more_ms) <= clock_ms && seen.written.is_some() && !seen.was_written_again;
        self.seen.as_mut().filter(may).map(|seen| seen.was_written_again = true).is_some()
    }
}

/// A stopwatch that goes on while the machine sleeps. [`Instant`] stands still then, and an owner that wakes up would go on believing in its lease.
pub fn now() -> Instant {
    static FIRST: PerProcess<(Instant, Duration)> = PerProcess::new();
    let Some(awake_or_not) = since_boot() else { return Instant::now() };
    let (instant, then) = FIRST.get_or_init(|| (Instant::now(), awake_or_not));
    *instant + awake_or_not.saturating_sub(*then)
}

#[cfg(any(target_os = "linux", target_os = "android", target_vendor = "apple"))]
fn since_boot() -> Option<Duration> {
    // On a Mac, this one goes on while it sleeps.
    #[cfg(target_vendor = "apple")]
    const CLOCK: libc::clockid_t = libc::CLOCK_MONOTONIC;
    #[cfg(not(target_vendor = "apple"))]
    const CLOCK: libc::clockid_t = libc::CLOCK_BOOTTIME;
    let mut time = libc::timespec { tv_sec: 0, tv_nsec: 0 };
    // SAFETY: it only writes into `time`.
    let is_there = unsafe { libc::clock_gettime(CLOCK, &mut time) } == 0;
    is_there.then(|| Duration::new(time.tv_sec as u64, time.tv_nsec as u32))
}

#[cfg(not(any(target_os = "linux", target_os = "android", target_vendor = "apple")))]
fn since_boot() -> Option<Duration> {
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    const TTL: i64 = 4_000;
    const HOUR: i64 = 3_600_000;
    /// Our clock, at first.
    const CLOCK: i64 = 1_800_000_000_000;

    /// Whoever watches, so many ms after the first look.
    struct Waiting {
        watch: Watch,
        began: Instant,
    }

    impl Waiting {
        fn new() -> Self {
            Self { watch: Watch::default(), began: now() }
        }
        fn is_over(&mut self, held: &Held, written: Option<i64>, after_ms: i64) -> bool {
            self.watch.is_over(held.clone(), written, TTL, self.began + Duration::from_millis(after_ms as u64), CLOCK + after_ms)
        }
        fn may_write_it_again(&mut self) -> bool {
            self.watch.may_write_it_again(CLOCK)
        }
    }

    /// Renewed just now, by an owner whose clock is so far ahead of ours.
    fn held(ahead: i64, ttl_ms: Option<i64>, renewals: Option<u64>) -> Held {
        Held { owner: "a".into(), epoch: 7, expires_at_ms: CLOCK + ahead + ttl_ms.unwrap_or(TTL), ttl_ms, renewals }
    }

    #[test]
    fn whoever_watches_it_for_its_whole_time_may_take_it_whatever_the_clocks_say() {
        for ahead in [0, 5_000, -5_000, HOUR, -HOUR, 1_000 * HOUR] {
            let lease = held(ahead, Some(TTL), Some(3));
            let mut b = Waiting::new();
            assert!(!b.is_over(&lease, Some(100), 0) && !b.is_over(&lease, Some(100), TTL - 1), "too early, {ahead} ms ahead");
            assert!(b.is_over(&lease, Some(100), TTL), "{ahead} ms ahead");
            // It's renewed at the last moment, and only the number shows it: the owner's clock was set back.
            assert!(!b.is_over(&Held { renewals: Some(4), ..lease.clone() }, Some(104), TTL), "{ahead} ms ahead: its owner is alive");
            assert!(!b.is_over(&Held { renewals: Some(4), ..lease }, Some(104), 2 * TTL - 1));
        }
        // `clone` has it for longer than an app.
        let (lease, mut b) = (held(0, Some(38_000), Some(0)), Waiting::new());
        assert!(!b.is_over(&lease, None, 0) && !b.is_over(&lease, None, 37_999) && b.is_over(&lease, None, 38_000));
        // Given back. Nobody has to watch.
        assert!(Waiting::new().is_over(&Held { expires_at_ms: 0, ..lease }, None, 0));
    }

    /// Up to v0.8.3, nobody knows how long they have it. So our clock has to say so, too.
    #[test]
    fn an_older_owner_is_only_gone_if_our_clock_says_the_same() {
        for (ahead, is_over) in [(-HOUR, true), (0, true), (HOUR, false)] {
            let (lease, mut b) = (held(ahead, None, None), Waiting::new());
            assert!(!b.is_over(&lease, None, 0) && !b.is_over(&lease, None, TTL - 1), "too early, {ahead} ms ahead");
            assert_eq!(b.is_over(&lease, None, TTL), is_over, "{ahead} ms ahead");
        }
        // It writes its wish into the file of a new one, and drops what it doesn't know. The watching begins again.
        let (lease, mut b) = (held(-HOUR, Some(TTL), Some(3)), Waiting::new());
        assert!(!b.is_over(&lease, None, 0) && !b.is_over(&Held { ttl_ms: None, renewals: None, ..lease }, None, TTL));
    }

    /// After a crash, nobody has to watch: the bucket says how old the file is.
    #[test]
    fn the_time_of_the_bucket_counts_if_our_clock_says_the_same() {
        let dead = held(-HOUR, Some(TTL), Some(3));
        let mut b = Waiting::new();
        assert!(!b.is_over(&dead, Some(100), 0) && b.may_write_it_again(), "it has to write it once more to know");
        assert!(!b.is_over(&dead, Some(106), 1) && !b.may_write_it_again(), "6 s apart can be 5, and the clocks of two servers of the bucket differ");
        assert!(b.is_over(&dead, Some(107), 2));
        // Ours alone doesn't count: an hour ahead, and its owner is alive.
        let mut b = Waiting::new();
        assert!(!b.is_over(&dead, Some(100), 0) && b.may_write_it_again() && !b.is_over(&dead, Some(100), 10));
        // And neither does the one of the bucket.
        let (alive, mut b) = (held(HOUR, Some(TTL), Some(3)), Waiting::new());
        assert!(!b.is_over(&alive, Some(100), 0) && !b.may_write_it_again() && !b.is_over(&alive, Some(200), 10));
        // An old copy from a cache, and a bucket whose clock was set back.
        let mut b = Waiting::new();
        assert!(!b.is_over(&dead, Some(100), 0) && !b.is_over(&dead, Some(50), 1));
        // Without a time, only watching counts.
        let mut b = Waiting::new();
        assert!(!b.is_over(&dead, None, 0) && !b.may_write_it_again() && !b.is_over(&dead, None, TTL - 1) && b.is_over(&dead, None, TTL));
        // An old server that is only slow renews it later than it should.
        let mut b = Waiting::new();
        b.watch.more_ms = 2_000;
        assert!(!b.is_over(&dead, Some(100), 0) && !b.is_over(&dead, Some(108), TTL) && b.is_over(&dead, Some(109), TTL) && b.is_over(&dead, None, TTL + 2_000));
    }

    /// Whoever writes the file again gives it a new time. Then the others can't tell its age by the bucket any more. But that only takes away their shortcut:
    /// nobody waits for longer than the lease lasts, from their first look on.
    #[test]
    fn nobody_can_put_it_off_for_the_others() {
        let mut random = 7u64;
        let mut upto = |n: i64| {
            random = random.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
            ((random >> 33) % n as u64) as i64
        };
        let (mut longest, mut at_once) = (0, 0);
        for _ in 0..5_000 {
            // Its owner was killed right after a renewal. Three servers begin up to 20 s later, and look about every 100 ms.
            let (dead, mut written_ms) = (held(-HOUR, Some(TTL), Some(3)), 0);
            let mut servers = [(); 3].map(|()| (Waiting::new(), upto(20_000), 0));
            servers.iter_mut().for_each(|(_, first, next)| *next = *first);
            let taken = loop {
                let (server, first, next) = servers.iter_mut().min_by_key(|(_, _, next)| *next).unwrap();
                let at = *next;
                if server.is_over(&dead, Some(written_ms / 1_000), at) {
                    break at - *first;
                }
                if server.may_write_it_again() {
                    written_ms = at;
                    if server.is_over(&dead, Some(written_ms / 1_000), at) {
                        break at - *first;
                    }
                }
                *next = at + 50 + upto(100);
            };
            longest = longest.max(taken);
            at_once += u32::from(taken == 0);
        }
        assert!(longest < TTL + 150 && at_once > 1_000, "somebody has waited {longest} ms, and {at_once} of 5000 not at all");
    }

    /// Each time is in the way of an owner that wants to renew it.
    #[test]
    fn nobody_writes_it_again_twice_for_the_same_owner() {
        let mut b = Waiting::new();
        for renewals in 0..20 {
            let lease = held(-HOUR, Some(TTL), Some(renewals));
            assert!(!b.is_over(&lease, Some(100 + renewals as i64), 2_000 * renewals as i64));
            assert_eq!(b.may_write_it_again(), renewals == 0, "renewal {renewals}");
        }
        assert!(!b.is_over(&Held { epoch: 8, ..held(-HOUR, Some(TTL), Some(0)) }, Some(150), 50_000) && b.may_write_it_again(), "somebody else has it now");
    }

    /// Somebody has written nonsense into the file. It must let nobody in too early, and lock nobody out for good.
    #[test]
    fn a_time_that_cannot_be_right_does_not_count() {
        for ttl_ms in [0, -1, i64::MIN, LONGEST_MS + 1, 365 * 24 * HOUR, i64::MAX] {
            for (ahead, is_over) in [(-HOUR, true), (HOUR, false)] {
                let (lease, mut b) = (Held { ttl_ms: Some(ttl_ms), ..held(ahead, None, None) }, Waiting::new());
                assert!(!b.is_over(&lease, None, 0) && !b.is_over(&lease, None, TTL - 1), "{ttl_ms}: too early");
                assert_eq!(b.is_over(&lease, None, TTL), is_over, "{ttl_ms}, {ahead} ms ahead");
            }
            // Even if its end is in a thousand years.
            let (lease, mut b) = (Held { ttl_ms: Some(ttl_ms), ..held(365_000 * 24 * HOUR, None, None) }, Waiting::new());
            assert!(!b.is_over(&lease, None, 0) && !b.is_over(&lease, None, LONGEST_MS - 1) && b.is_over(&lease, None, LONGEST_MS), "{ttl_ms}: for good");
        }
    }

    #[test]
    fn the_stopwatch_goes_on() {
        let (ours, real) = (now(), Instant::now());
        std::thread::sleep(Duration::from_millis(50));
        let (ours, real) = (now() - ours, real.elapsed());
        assert!(ours >= Duration::from_millis(50) && ours.abs_diff(real) < Duration::from_millis(40), "{ours:?} and {real:?}");
    }
}
