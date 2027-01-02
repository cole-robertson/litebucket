//! Process supervision, deploy-turn `lease.json` renewal, and OS signal handling for
//! `litebucket run` and `litebucket replicate`.

use std::time::{Duration, Instant};

use litebucket_cas::{FencedLease, LeaseSnapshot, LeaseState, S3Client, S3Error};
use tokio::sync::watch;
use tracing::{info, warn};

pub(crate) const LEASE_JSON_TTL_MS: i64 = 2_500;
/// Docker kills everything 10 s after SIGTERM.
pub(crate) const ENDS_WITHIN: Duration = Duration::from_millis(9_500);
/// With 2 s per request, the last upload of an app needs up to 9 s: it looks after the one before,
/// and whether the write lease is still its own.
pub(crate) const DRAINS_FOR: Duration = Duration::from_secs(9);
/// If the old app can still renew the write lease of its database, its `run` hears of us within
/// 6 s, also if a request hangs, and ends it within [`DRAINS_FOR`]. Whoever renews it later is
/// somebody else.
const THE_OLD_APP_HAS_ENDED: Duration = Duration::from_secs(15);
/// A renewal is two requests. If the old server is only slow, or its answers come late, the next
/// one comes this much after the lease is over. If our app began in between, commits that said OK
/// there would be lost, or ours would give up at its start.
const RENEWS_TOO_LATE_BY: i64 = 2_000;
/// Usually, the lease of a killed app is over after 4 s. Somebody may have set more, or the clock
/// of the old server is ahead.
const WAITS_FOR_THE_OLD_APP: Duration = Duration::from_secs(30);

/// `lease.json` only decides whose turn it is in a deploy. A task of its own renews it, so that a
/// request without an answer holds up nobody. If a renewal fails, the app goes on: its database
/// has a lease of its own, and without that one nobody can write.
pub(crate) struct Turn {
    pub(crate) phase: watch::Sender<Phase>,
    over: watch::Receiver<Option<Over>>,
    renews: tokio::task::JoinHandle<()>,
}

#[derive(Clone, Copy, PartialEq)]
pub(crate) enum Phase {
    Keep,
    Drain,
    GiveBack,
}

#[derive(Clone)]
pub(crate) enum Over {
    Asked(String),
    Taken,
}

impl Turn {
    pub(crate) fn keep(lease: FencedLease, snap: LeaseSnapshot) -> Self {
        let ((phase, phases), (say, over)) = (watch::channel(Phase::Keep), watch::channel(None));
        Self {
            phase,
            over,
            renews: tokio::spawn(renew_our_turn(lease, snap, phases, say)),
        }
    }

    /// Waits for good if there is no `lease.json`.
    pub(crate) async fn over(turn: &mut Option<Self>) -> Over {
        if let Some(turn) = turn
            && let Ok(over) = turn.over.wait_for(Option::is_some).await
            && let Some(over) = over.clone()
        {
            return over;
        }
        std::future::pending().await
    }

    /// If the bucket doesn't answer in time, it runs out by itself.
    pub(crate) async fn give_back(turn: Option<Self>, most: Duration) {
        if let Some(turn) = turn {
            turn.phase.send_replace(Phase::GiveBack);
            let _ = tokio::time::timeout(
                most.min(Duration::from_millis(LEASE_JSON_TTL_MS as u64)),
                turn.renews,
            )
            .await;
        }
    }
}

async fn renew_our_turn(
    lease: FencedLease,
    mut ours: LeaseSnapshot,
    mut phases: watch::Receiver<Phase>,
    say: watch::Sender<Option<Over>>,
) {
    let node = ours.record.holder_id.clone();
    let mut tick = tokio::time::interval(Duration::from_millis(LEASE_JSON_TTL_MS as u64 / 4));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut fails = false;
    loop {
        tokio::select! {
            _ = tick.tick() => {}
            _ = phases.changed() => {}
        }
        let phase = *phases.borrow_and_update();
        let mut answer = match phase {
            Phase::Keep => lease.renew(&ours).await,
            Phase::Drain => lease.mark_draining(&ours).await,
            Phase::GiveBack => lease.release(&ours, None).await,
        };
        // Somebody has written a wish into it, an answer got lost, or it isn't ours any more
        if let Err(S3Error::PreconditionFailed(_)) = answer {
            answer = match lease.read().await {
                Ok(Some(now))
                    if now.record.holder_id == node && now.record.epoch == ours.record.epoch =>
                {
                    Ok(now)
                }
                Ok(Some(_)) => {
                    say.send_replace(Some(Over::Taken));
                    return;
                }
                Ok(None) => lease.try_acquire_fresh(&node).await,
                Err(e) => Err(e),
            };
        } else if phase == Phase::GiveBack && answer.is_ok() {
            info!(%node, "released S3/R2 fenced lease cleanly");
            return;
        }
        match answer {
            Ok(now) => {
                if std::mem::take(&mut fails) {
                    info!(%node, "the bucket answers again, and it's still our turn");
                }
                if let Some(requester) = &now.record.yield_requested_by {
                    say.send_replace(Some(Over::Asked(requester.clone())));
                }
                ours = now;
            }
            Err(error) if phase == Phase::Keep && !std::mem::replace(&mut fails, true) => {
                warn!(
                    %node,
                    %error,
                    "can't renew `lease.json`. The app goes on. If another server begins meanwhile, this one can't write any more"
                );
            }
            Err(_) => {}
        }
    }
}

/// Our turn, and whether the server before us has given it back, so that its app has ended.
pub(crate) async fn take_our_turn(
    lease: &FencedLease,
    node_id: &str,
) -> Result<(LeaseSnapshot, bool), Box<dyn std::error::Error + Send + Sync>> {
    let deadline = Instant::now() + Duration::from_secs(25);
    let mut requested_yield = false;
    loop {
        let (ours, given_back) = match lease.read().await? {
            None => (lease.try_acquire_fresh(node_id).await, true),
            Some(snap) if snap.record.can_be_claimed(FencedLease::now_ms()) => (
                lease.try_promote(&snap, node_id).await,
                snap.record.state == LeaseState::Released,
            ),
            Some(snap) => {
                if !requested_yield
                    && snap.record.state == LeaseState::Active
                    && snap.record.holder_id != node_id
                {
                    info!(
                        node = %node_id,
                        holder = %snap.record.holder_id,
                        epoch = snap.record.epoch,
                        "requesting graceful yield from current primary"
                    );
                    requested_yield = lease.request_yield(&snap, node_id).await.is_ok();
                }
                (Err(S3Error::PreconditionFailed(lease.key().to_string())), false)
            }
        };
        match ours {
            Ok(ours) => {
                info!(
                    node = %node_id,
                    epoch = ours.record.epoch,
                    given_back,
                    "acquired S3/R2 fenced lease (cloud VFS mode)"
                );
                return Ok((ours, given_back));
            }
            Err(S3Error::PreconditionFailed(_)) => {}
            Err(e) => return Err(e.into()),
        }
        if Instant::now() >= deadline {
            return Err("timed out waiting to acquire S3/R2 lease".into());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The app before ours may have been killed, or its server can't reach the bucket and it still
/// runs. Nobody can write without the database's own lease. So wait until that one is over.
/// Otherwise our app could give up at its start, and MIGRATE_CMD could change the tables under an
/// old app that still writes. `it_has_ended`, or [`THE_OLD_APP_HAS_ENDED`]: then whoever renews
/// the lease is somebody else, such as a worker, and hands it over when our app asks.
pub(crate) async fn wait_until_the_old_app_cannot_write(
    s3: &S3Client,
    prefix: &str,
    it_has_ended: bool,
) {
    let lock = format!("{prefix}/write_lock.json");
    let (began, mut seen) = (Instant::now(), None::<(String, i64)>);
    while began.elapsed() < WAITS_FOR_THE_OLD_APP {
        // No file, or no answer: then our app finds out by itself.
        let Ok(Ok(file)) = tokio::time::timeout(WAITS_FOR_THE_OLD_APP, s3.get_object(&lock)).await
        else {
            return;
        };
        let held: serde_json::Value = serde_json::from_slice(&file.body).unwrap_or_default();
        let (owner, until) = (
            held["owner"].as_str().unwrap_or_default(),
            held["expires_at_ms"].as_i64().unwrap_or_default(),
        );
        let now = FencedLease::now_ms();
        let left = until + if it_has_ended { 0 } else { RENEWS_TOO_LATE_BY } - now;
        if owner.is_empty() || left <= 0 {
            return;
        }
        if seen.is_none() {
            info!(
                %owner,
                "somebody still has the write lease of the database. Waiting until it is given back, or over in {} s",
                left / 1_000 + 1
            );
        }
        if let Some((before, was_until)) = seen.replace((owner.to_string(), until))
            && was_until < until
        {
            // It was over, and a worker, for example, has taken it. Whoever takes an expired one says OK only after an upload.
            let taken_over = before != owner && was_until < now;
            if it_has_ended || taken_over || began.elapsed() > THE_OLD_APP_HAS_ENDED {
                return;
            }
        }
        tokio::time::sleep(Duration::from_millis(left.clamp(50, 500) as u64)).await;
    }
    warn!("another process still has the write lease of '{prefix}'. This server begins now, beside it");
}

/// SIGTERM, Ctrl-C and SIGQUIT. It listens from `new` on, and what comes between two calls of
/// `next` isn't lost.
pub(crate) struct Signals {
    #[cfg(unix)]
    all: [Option<tokio::signal::unix::Signal>; 3],
}

impl Signals {
    pub(crate) fn new() -> Self {
        #[cfg(unix)]
        use tokio::signal::unix::{SignalKind, signal};
        Self {
            #[cfg(unix)]
            all: [SignalKind::terminate(), SignalKind::interrupt(), SignalKind::quit()]
                .map(|kind| signal(kind).ok()),
        }
    }

    /// Returns the signal that the app gets for it. The images of php-fpm and nginx stop with
    /// SIGQUIT, and at that one these finish their requests first. SIGTERM cuts them off.
    pub(crate) async fn next(&mut self) -> i32 {
        #[cfg(unix)]
        {
            async fn came(signal: &mut Option<tokio::signal::unix::Signal>) {
                match signal {
                    Some(signal) => drop(signal.recv().await),
                    None => std::future::pending().await,
                }
            }
            let [term, ctrl_c, quit] = &mut self.all;
            tokio::select! {
                _ = came(term) => libc::SIGTERM,
                _ = came(ctrl_c) => libc::SIGTERM,
                _ = came(quit) => libc::SIGQUIT,
            }
        }
        #[cfg(not(unix))]
        {
            let _ = tokio::signal::ctrl_c().await;
            libc::SIGTERM
        }
    }
}

/// The first one. It listens from the call on, not only from the first `await`.
pub(crate) fn wait_for_termination_signal() -> impl Future<Output = i32> {
    let mut signals = Signals::new();
    async move { signals.next().await }
}

/// To the app's group. Once somebody has asked how the app has ended, its number is free, and the
/// signal could reach a stranger.
#[cfg(unix)]
pub(crate) fn pass_on(signal: i32, app: u32) {
    // SAFETY: `waitid` only writes to `how`, for which zeros are valid. With `WNOWAIT`, the app can still be asked for by its owner.
    unsafe {
        let mut how: libc::siginfo_t = std::mem::zeroed();
        if libc::waitid(
            libc::P_PID,
            app,
            &mut how,
            libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
        ) == 0
        {
            libc::kill(-(app as libc::pid_t), signal);
        }
    }
}

/// Whether a stop has come.
pub(crate) type Stop = watch::Receiver<bool>;

/// Also if it's a while ago, and as often as somebody asks.
pub(crate) async fn stopped(stop: &mut Stop) {
    if stop.wait_for(|came| *came).await.is_err() {
        std::future::pending().await
    }
}

pub(crate) fn exit_status_to_code(status: std::process::ExitStatus) -> u8 {
    match status.code() {
        Some(c) if (0..=255).contains(&c) => c as u8,
        Some(_) => 1,
        None => 143,
    }
}
