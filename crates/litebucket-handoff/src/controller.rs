use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use litebucket_cas::{FencedLease, LeaseSnapshot, LeaseState, S3Client, S3Config, S3Error};
use rusqlite::{Connection, OpenFlags};
use serde::Serialize;
use tokio::process::Child;
use tokio::sync::{Mutex, Notify, RwLock, watch};
use tracing::{error, info, warn};

use crate::litestream::{LitestreamPaths, terminate_gracefully};

#[derive(Clone)]
pub struct SqlitePool {
    conn: Arc<Mutex<Option<Connection>>>,
}

impl SqlitePool {
    pub async fn with_conn<T, F>(&self, f: F) -> Result<T, rusqlite::Error>
    where
        F: FnOnce(&Connection) -> Result<T, rusqlite::Error> + Send + 'static,
        T: Send + 'static,
    {
        let arc = Arc::clone(&self.conn);
        tokio::task::spawn_blocking(move || {
            let guard = arc.blocking_lock();
            let conn = guard.as_ref().ok_or(rusqlite::Error::InvalidQuery)?;
            f(conn)
        })
        .await
        .map_err(|_| rusqlite::Error::InvalidQuery)?
    }

    pub async fn close(&self) {
        let arc = Arc::clone(&self.conn);
        let _ = tokio::task::spawn_blocking(move || {
            let _ = arc.blocking_lock().take();
        })
        .await;
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "role", rename_all = "snake_case")]
pub enum NodeRole {
    Booting,
    Standby { primary_holder: String, epoch: u64 },
    Promoting,
    Primary { epoch: u64 },
    Draining,
    Stopped,
}

#[derive(Debug, Clone)]
pub struct HandoffConfig {
    pub node_id: String,
    pub work_dir: PathBuf,
    pub litestream_bin: PathBuf,
    pub s3: S3Config,
    pub replica_prefix: String,
    pub lease_key: String,
    pub lease_ttl_ms: i64,
    pub renew_interval_ms: u64,
    pub poll_interval_ms: u64,
    pub write_hold_timeout_ms: u64,
    pub sync_interval: String,
}

pub struct HandoffController {
    cfg: HandoffConfig,
    ls: LitestreamPaths,
    lease: FencedLease,
    role_tx: watch::Sender<NodeRole>,
    role_rx: watch::Receiver<NodeRole>,
    rw_pool: RwLock<Option<SqlitePool>>,
    ro_pool: RwLock<Option<SqlitePool>>,
    /// Serializes promotion vs graceful_drain so SIGTERM arriving mid-promotion never leaks a lease.
    lifecycle_lock: Mutex<()>,
    active_lease: Mutex<Option<LeaseSnapshot>>,
    replicate_child: Mutex<Option<Child>>,
    follow_child: Mutex<Option<Child>>,
    in_flight_writes: AtomicUsize,
    writes_drained: Notify,
    drain_signal: Notify,
    held_writes_total: AtomicU64,
    max_hold_ms: AtomicU64,
    jobs_processed: AtomicU64,
}

impl HandoffController {
    pub async fn start(cfg: HandoffConfig) -> Result<Arc<Self>, Box<dyn std::error::Error + Send + Sync>> {
        let s3 = S3Client::new(cfg.s3.clone())?;
        s3.ensure_bucket().await?;
        let ls = LitestreamPaths::new(
            cfg.litestream_bin.clone(),
            cfg.work_dir.clone(),
            cfg.replica_prefix.clone(),
            cfg.sync_interval.clone(),
        );
        ls.write_config(&cfg.s3)?;
        let lease = FencedLease::new(s3, cfg.lease_key.clone(), cfg.lease_ttl_ms);
        let (role_tx, role_rx) = watch::channel(NodeRole::Booting);

        let ctrl = Arc::new(Self {
            cfg,
            ls,
            lease,
            role_tx,
            role_rx,
            rw_pool: RwLock::new(None),
            ro_pool: RwLock::new(None),
            lifecycle_lock: Mutex::new(()),
            active_lease: Mutex::new(None),
            replicate_child: Mutex::new(None),
            follow_child: Mutex::new(None),
            in_flight_writes: AtomicUsize::new(0),
            writes_drained: Notify::new(),
            drain_signal: Notify::new(),
            held_writes_total: AtomicU64::new(0),
            max_hold_ms: AtomicU64::new(0),
            jobs_processed: AtomicU64::new(0),
        });

        ctrl.boot().await?;
        ctrl.spawn_background_loops();
        Ok(ctrl)
    }

    pub fn node_id(&self) -> &str {
        &self.cfg.node_id
    }

    pub fn role(&self) -> NodeRole {
        self.role_rx.borrow().clone()
    }

    pub fn role_watch(&self) -> watch::Receiver<NodeRole> {
        self.role_rx.clone()
    }

    pub fn write_hold_timeout(&self) -> Duration {
        Duration::from_millis(self.cfg.write_hold_timeout_ms)
    }

    pub fn record_hold(&self, elapsed_ms: u64) {
        self.held_writes_total.fetch_add(1, Ordering::Relaxed);
        self.max_hold_ms.fetch_max(elapsed_ms, Ordering::Relaxed);
    }

    pub fn stats(&self) -> serde_json::Value {
        serde_json::json!({
            "node_id": self.cfg.node_id,
            "role": self.role(),
            "in_flight_writes": self.in_flight_writes.load(Ordering::Relaxed),
            "held_writes_total": self.held_writes_total.load(Ordering::Relaxed),
            "max_hold_ms": self.max_hold_ms.load(Ordering::Relaxed),
            "jobs_processed": self.jobs_processed.load(Ordering::Relaxed),
        })
    }

    /// Acquire a read-capable pool (RW if Primary, hot-tailed RO if Standby).
    pub async fn read_pool(&self) -> Option<SqlitePool> {
        if let Some(p) = self.rw_pool.read().await.clone() {
            return Some(p);
        }
        self.ro_pool.read().await.clone()
    }

    /// Acquire the RW pool + an in-flight write guard that prevents drain from completing mid-transaction.
    pub async fn begin_write(self: &Arc<Self>) -> Option<(SqlitePool, WriteGuard)> {
        if !matches!(self.role(), NodeRole::Primary { .. }) {
            return None;
        }
        self.in_flight_writes.fetch_add(1, Ordering::SeqCst);
        // Double-check role after incrementing so drain cannot race past us.
        if !matches!(self.role(), NodeRole::Primary { .. }) {
            self.finish_write();
            return None;
        }
        let pool = match self.rw_pool.read().await.clone() {
            Some(p) => p,
            None => {
                self.finish_write();
                return None;
            }
        };
        Some((
            pool,
            WriteGuard {
                ctrl: Arc::clone(self),
            },
        ))
    }

    fn finish_write(&self) {
        let prev = self.in_flight_writes.fetch_sub(1, Ordering::SeqCst);
        if prev == 1 {
            self.writes_drained.notify_waiters();
        }
    }

    /// Called by middleware when a write arrives at a Standby container:
    /// asks the active Primary to drain & yield cleanly (handles LB switch before SIGTERM).
    pub async fn signal_primary_yield(&self) {
        if let Ok(Some(snap)) = self.lease.read().await
            && snap.record.state == LeaseState::Active && snap.record.holder_id != self.cfg.node_id {
                match self.lease.request_yield(&snap, &self.cfg.node_id).await {
                    Ok(_) => info!(
                        node = %self.cfg.node_id,
                        primary = %snap.record.holder_id,
                        "standby requested primary yield via S3 If-Match"
                    ),
                    Err(S3Error::PreconditionFailed(_)) => {}
                    Err(e) => warn!(error = %e, "request_yield failed"),
                }
            }
    }

    /// Wait until this node becomes Primary (or timeout / fatal stop).
    pub async fn wait_for_primary(&self, timeout: Duration) -> Result<u64, &'static str> {
        let started = Instant::now();
        let mut rx = self.role_rx.clone();
        loop {
            match rx.borrow().clone() {
                NodeRole::Primary { .. } => {
                    let waited = started.elapsed().as_millis() as u64;
                    if waited > 0 {
                        self.record_hold(waited);
                    }
                    return Ok(waited);
                }
                NodeRole::Draining | NodeRole::Stopped => return Err("node_draining"),
                _ => {}
            }
            let remaining = timeout.saturating_sub(started.elapsed());
            if remaining.is_zero() {
                return Err("handoff_timeout");
            }
            match tokio::time::timeout(remaining, rx.changed()).await {
                Ok(Ok(())) => continue,
                Ok(Err(_)) => return Err("controller_closed"),
                Err(_) => return Err("handoff_timeout"),
            }
        }
    }

    async fn boot(self: &Arc<Self>) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let now = FencedLease::now_ms();
        match self.lease.read().await? {
            None => {
                // Brand-new cluster (or cold start with no lease object yet)
                match self.lease.try_acquire_fresh(&self.cfg.node_id).await {
                    Ok(snap) => {
                        info!(node = %self.cfg.node_id, epoch = snap.record.epoch, "acquired fresh lease");
                        self.activate_primary(snap, false).await?;
                    }
                    Err(S3Error::PreconditionFailed(_)) => {
                        info!(node = %self.cfg.node_id, "lost fresh lease race, entering standby");
                        self.enter_standby().await?;
                    }
                    Err(e) => return Err(Box::new(e)),
                }
            }
            Some(snap) if snap.record.can_be_claimed(now) => {
                // Previous container hibernated/released or died past TTL
                match self.lease.try_promote(&snap, &self.cfg.node_id).await {
                    Ok(claimed) => {
                        info!(
                            node = %self.cfg.node_id,
                            epoch = claimed.record.epoch,
                            "claimed released/expired lease on cold boot"
                        );
                        self.activate_primary(claimed, true).await?;
                    }
                    Err(S3Error::PreconditionFailed(_)) => {
                        info!(node = %self.cfg.node_id, "lost promotion race on boot, entering standby");
                        self.enter_standby().await?;
                    }
                    Err(e) => return Err(Box::new(e)),
                }
            }
            Some(snap) => {
                info!(
                    node = %self.cfg.node_id,
                    active_primary = %snap.record.holder_id,
                    epoch = snap.record.epoch,
                    "active primary exists; booting in hot-standby mode"
                );
                self.enter_standby().await?;
            }
        }
        Ok(())
    }

    async fn enter_standby(&self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        // Stop any existing follow child & RO pool cleanly before re-entering standby!
        if let Some(mut child) = self.follow_child.lock().await.take() {
            terminate_gracefully(&mut child, Duration::from_secs(2)).await;
        }
        if let Some(ro) = self.ro_pool.write().await.take() {
            ro.close().await;
        }
        // Hydrate baseline from S3 replica (if one exists)
        let restored = self.ls.restore(true).await?;
        if restored {
            // Open read-only pool so Standby serves GETs immediately!
            let ro = open_ro_pool(&self.ls.db_path).await?;
            *self.ro_pool.write().await = Some(ro);
            // Start continuous follow mode (`litestream restore -f`)
            let child = self.ls.spawn_follow("100ms")?;
            *self.follow_child.lock().await = Some(child);
        }
        let (holder, epoch) = match self.lease.read().await? {
            Some(s) => (s.record.holder_id, s.record.epoch),
            None => ("unknown".into(), 0),
        };
        let _ = self.role_tx.send(NodeRole::Standby {
            primary_holder: holder,
            epoch,
        });
        Ok(())
    }

    async fn activate_primary(
        self: &Arc<Self>,
        lease_snap: LeaseSnapshot,
        force_restore: bool,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let _guard = self.lifecycle_lock.lock().await;
        if matches!(self.role(), NodeRole::Draining | NodeRole::Stopped) {
            // Shutdown raced with promotion: immediately release the lease we just claimed!
            let _ = self.lease.release(&lease_snap, None).await;
            return Ok(());
        }
        // Record lease immediately and keep renewing in the background while restore + migrations
        // run so a large DB restore can never let the lease expire before entering Primary!
        *self.active_lease.lock().await = Some(lease_snap.clone());
        let (keepalive_stop_tx, mut keepalive_stop_rx) = tokio::sync::oneshot::channel::<()>();
        let ka_ctrl = Arc::clone(self);
        let ka_interval = Duration::from_millis(self.cfg.renew_interval_ms.max(250));
        let keepalive_task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = &mut keepalive_stop_rx => break,
                    _ = tokio::time::sleep(ka_interval) => {
                        let cur = ka_ctrl.active_lease.lock().await.clone();
                        if let Some(snap) = cur
                            && let Ok(next) = ka_ctrl.lease.renew(&snap).await {
                                *ka_ctrl.active_lease.lock().await = Some(next);
                            }
                    }
                }
            }
        });
        // Stop standby follow process + close RO pool if any
        if let Some(mut child) = self.follow_child.lock().await.take() {
            terminate_gracefully(&mut child, Duration::from_secs(2)).await;
        }
        if let Some(ro) = self.ro_pool.write().await.take() {
            ro.close().await;
        }

        // Restore latest LTX state from S3 (guarantees we have old primary's final_txid!)
        let restore_res = self.ls.restore(force_restore).await;
        let restored = match restore_res {
            Ok(r) => r,
            Err(e) => {
                let _ = keepalive_stop_tx.send(());
                let _ = keepalive_task.await;
                return Err(e.into());
            }
        };
        info!(
            node = %self.cfg.node_id,
            restored,
            epoch = lease_snap.record.epoch,
            "restored database before primary activation"
        );

        // Pre-create & migrate DB before starting litestream replicate so 0.5.18 sees the file
        // immediately on tick 0 (avoiding the first-boot stop gap discovered in README.md!).
        let pool = match open_rw_pool(&self.ls.db_path).await {
            Ok(p) => p,
            Err(e) => {
                let _ = keepalive_stop_tx.send(());
                let _ = keepalive_task.await;
                return Err(e.into());
            }
        };
        if let Err(e) = run_migrations(&pool).await {
            let _ = keepalive_stop_tx.send(());
            let _ = keepalive_task.await;
            return Err(e.into());
        }

        // Start litestream replicate with control socket enabled
        let child = match self.ls.spawn_replicate().await {
            Ok(c) => c,
            Err(e) => {
                let _ = keepalive_stop_tx.send(());
                let _ = keepalive_task.await;
                return Err(e.into());
            }
        };
        *self.replicate_child.lock().await = Some(child);

        // ALWAYS force an immediate sync on activation (whether fresh OR restored!) so Litestream 0.5.18
        // initializes its WAL monitor right away instead of waiting for its first monitor tick.
        if let Err(e) = self.ls.sync_wait(10).await {
            warn!(error = %e, "initial litestream sync -wait returned warning");
        }

        let _ = keepalive_stop_tx.send(());
        let _ = keepalive_task.await;
        let latest_epoch = self
            .active_lease
            .lock()
            .await
            .as_ref()
            .map(|s| s.record.epoch)
            .unwrap_or(lease_snap.record.epoch);

        *self.rw_pool.write().await = Some(pool);
        let _ = self.role_tx.send(NodeRole::Primary {
            epoch: latest_epoch,
        });
        info!(
            node = %self.cfg.node_id,
            epoch = lease_snap.record.epoch,
            "PRIMARY ACTIVE (read-write + litestream replicate + in-process queue)"
        );
        Ok(())
    }

    fn spawn_background_loops(self: &Arc<Self>) {
        // 1. Lease supervisor loop: renews lease as Primary (detecting yield/fencing),
        //    or watches for release/expiry as Standby to promote atomically.
        let ctrl = Arc::clone(self);
        tokio::spawn(async move {
            let mut last_confirmed_renew = Instant::now();
            loop {
                let role = ctrl.role();
                match role {
                    NodeRole::Primary { .. } => {
                        tokio::time::sleep(Duration::from_millis(ctrl.cfg.renew_interval_ms)).await;
                        if !matches!(ctrl.role(), NodeRole::Primary { .. }) {
                            continue;
                        }
                        let snap_opt = ctrl.active_lease.lock().await.clone();
                        let Some(snap) = snap_opt else { continue };
                        let req_started = Instant::now();
                        match ctrl.lease.renew(&snap).await {
                            Ok(next) => {
                                last_confirmed_renew = req_started;
                                let yield_req = next.record.yield_requested_by.clone();
                                *ctrl.active_lease.lock().await = Some(next);
                                if let Some(requester) = yield_req {
                                    info!(
                                        node = %ctrl.cfg.node_id,
                                        requester = %requester,
                                        "detected yield_requested_by during renew; initiating graceful drain"
                                    );
                                    ctrl.graceful_drain().await;
                                }
                            }
                            Err(S3Error::PreconditionFailed(_)) => {
                                // Either a Standby wrote yield_requested_by, OR we were fenced!
                                match ctrl.lease.read().await {
                                    Ok(Some(latest))
                                        if latest.record.holder_id == ctrl.cfg.node_id
                                            && latest.record.epoch == snap.record.epoch =>
                                    {
                                        *ctrl.active_lease.lock().await = Some(latest.clone());
                                        if latest.record.yield_requested_by.is_some() {
                                            info!(
                                                node = %ctrl.cfg.node_id,
                                                requester = ?latest.record.yield_requested_by,
                                                "standby requested yield; initiating graceful drain"
                                            );
                                            ctrl.graceful_drain().await;
                                        }
                                    }
                                    Ok(other) => {
                                        error!(
                                            node = %ctrl.cfg.node_id,
                                            latest = ?other.map(|s| (s.record.holder_id, s.record.epoch)),
                                            "FENCED OUT! Another node owns the lease; stopping writes immediately"
                                        );
                                        ctrl.emergency_fence_stop().await;
                                    }
                                    Err(e) => warn!(error = %e, "failed reading lease after 412"),
                                }
                            }
                            Err(e) => {
                                warn!(error = %e, "lease renew error");
                                let ttl = Duration::from_millis(ctrl.cfg.lease_ttl_ms.max(1000) as u64);
                                if last_confirmed_renew.elapsed() >= ttl {
                                    error!(
                                        node = %ctrl.cfg.node_id,
                                        "MONOTONIC LEASE TTL EXPIRED during renew outage; self-fencing immediately"
                                    );
                                    ctrl.emergency_fence_stop().await;
                                }
                            }
                        }
                    }
                    NodeRole::Standby { .. } => {
                        tokio::time::sleep(Duration::from_millis(ctrl.cfg.poll_interval_ms)).await;
                        if !matches!(ctrl.role(), NodeRole::Standby { .. }) {
                            continue;
                        }
                        match ctrl.lease.read().await {
                            Ok(Some(snap)) => {
                                let now = FencedLease::now_ms();
                                if snap.record.can_be_claimed(now) {
                                    info!(
                                        node = %ctrl.cfg.node_id,
                                        prev_holder = %snap.record.holder_id,
                                        prev_state = ?snap.record.state,
                                        final_txid = ?snap.record.final_txid,
                                        "previous lease released/expired; attempting atomic promotion"
                                    );
                                    let _ = ctrl.role_tx.send(NodeRole::Promoting);
                                    match ctrl.lease.try_promote(&snap, &ctrl.cfg.node_id).await {
                                        Ok(claimed) => {
                                            if let Err(e) = ctrl.activate_primary(claimed, true).await {
                                                error!(error = %e, "failed activating primary after claim");
                                                let _ = ctrl.role_tx.send(NodeRole::Stopped);
                                                break;
                                            }
                                        }
                                        Err(S3Error::PreconditionFailed(_)) => {
                                            info!(node = %ctrl.cfg.node_id, "another standby won promotion; returning to standby");
                                            if let Err(e) = ctrl.enter_standby().await {
                                                error!(error = %e, "failed re-entering standby");
                                            }
                                        }
                                        Err(e) => {
                                            warn!(error = %e, "try_promote failed");
                                            let _ = ctrl.enter_standby().await;
                                        }
                                    }
                                } else {
                                    // If standby booted before first snapshot existed, try opening RO pool once replica appears
                                    if ctrl.ro_pool.read().await.is_none()
                                        && let Ok(true) = ctrl.ls.restore(true).await
                                            && let Ok(ro) = open_ro_pool(&ctrl.ls.db_path).await {
                                                *ctrl.ro_pool.write().await = Some(ro);
                                                if let Ok(c) = ctrl.ls.spawn_follow("100ms") {
                                                    *ctrl.follow_child.lock().await = Some(c);
                                                }
                                            }
                                }
                            }
                            Ok(None) => {}
                            Err(e) => warn!(error = %e, "standby lease poll failed"),
                        }
                    }
                    NodeRole::Stopped => break,
                    _ => tokio::time::sleep(Duration::from_millis(50)).await,
                }
            }
        });

        // 2. In-process queue worker (runs ONLY while Primary; automatically pauses in Standby/Draining!)
        let qctrl = Arc::clone(self);
        tokio::spawn(async move {
            loop {
                match qctrl.role() {
                    NodeRole::Primary { .. } => {
                        if let Some((pool, _guard)) = qctrl.begin_write().await {
                            let node_id = qctrl.node_id().to_string();
                            let now = chrono::Utc::now().to_rfc3339();
                            let processed = pool
                                .with_conn(move |conn| {
                                    let mut stmt = conn.prepare(
                                        "SELECT id, payload FROM jobs WHERE status = 'pending' ORDER BY id ASC LIMIT 1",
                                    )?;
                                    let mut rows = stmt.query([])?;
                                    if let Some(row) = rows.next()? {
                                        let id: i64 = row.get(0)?;
                                        drop(rows);
                                        drop(stmt);
                                        let changed = conn.execute(
                                            "UPDATE jobs SET status = 'done', processed_by = ?1, processed_at = ?2 WHERE id = ?3 AND status = 'pending'",
                                            rusqlite::params![node_id, now, id],
                                        )?;
                                        Ok(changed > 0)
                                    } else {
                                        Ok(false)
                                    }
                                })
                                .await;
                            if matches!(processed, Ok(true)) {
                                qctrl.jobs_processed.fetch_add(1, Ordering::Relaxed);
                            }
                        }
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                    NodeRole::Stopped => break,
                    _ => tokio::time::sleep(Duration::from_millis(100)).await,
                }
            }
        });
    }

    /// Trigger graceful drain (called on SIGTERM or yield request).
    pub async fn graceful_drain(&self) {
        let _guard = self.lifecycle_lock.lock().await;
        if matches!(self.role(), NodeRole::Draining | NodeRole::Stopped) {
            return;
        }
        let was_primary = matches!(self.role(), NodeRole::Primary { .. })
            || self.active_lease.lock().await.is_some();
        let _ = self.role_tx.send(NodeRole::Draining);
        self.drain_signal.notify_waiters();

        if !was_primary {
            if let Some(mut c) = self.follow_child.lock().await.take() {
                terminate_gracefully(&mut c, Duration::from_secs(2)).await;
            }
            if let Some(ro) = self.ro_pool.write().await.take() {
                ro.close().await;
            }
            let _ = self.role_tx.send(NodeRole::Stopped);
            return;
        }

        // 1. Wait for all in-flight writes to commit locally
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while self.in_flight_writes.load(Ordering::SeqCst) > 0 {
            let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
            if rem.is_zero() {
                warn!("timed out waiting for in-flight writes during drain");
                break;
            }
            let _ = tokio::time::timeout(rem, self.writes_drained.notified()).await;
        }

        // 2. Mark lease Draining (best-effort CAS)
        let mut lease_snap = self.active_lease.lock().await.take();
        if let Some(snap) = lease_snap.take() {
            lease_snap = match self.lease.mark_draining(&snap).await {
                Ok(s) => Some(s),
                Err(_) => self.lease.read().await.ok().flatten(),
            };
        }

        // 3. Close RW pool cleanly so SQLite WAL is quiescent before final sync
        if let Some(pool) = self.rw_pool.write().await.take() {
            pool.close().await;
        }

        // 4. Force synchronous remote flush via `litestream sync -wait`!
        let final_txid = match self.ls.sync_wait(15).await {
            Ok(txid) => txid,
            Err(e) => {
                warn!(error = %e, "litestream sync -wait failed during drain; falling back to graceful SIGTERM");
                None
            }
        };

        // 5. Gracefully stop `litestream replicate` (ensuring its final sync completes)
        if let Some(mut child) = self.replicate_child.lock().await.take() {
            terminate_gracefully(&mut child, Duration::from_secs(5)).await;
        }

        // 6. Release the S3 lease atomically with `final_txid` so Standby can promote immediately!
        if let Some(snap) = lease_snap
            && snap.record.holder_id == self.cfg.node_id {
                match self.lease.release(&snap, final_txid.clone()).await {
                    Ok(rel) => info!(
                        node = %self.cfg.node_id,
                        epoch = rel.record.epoch,
                        final_txid = ?rel.record.final_txid,
                        "lease released cleanly; handoff complete"
                    ),
                    Err(e) => warn!(error = %e, "lease release CAS failed"),
                }
            }

        let _ = self.role_tx.send(NodeRole::Stopped);
    }

    async fn emergency_fence_stop(&self) {
        let _ = self.role_tx.send(NodeRole::Draining);
        if let Some(pool) = self.rw_pool.write().await.take() {
            pool.close().await;
        }
        if let Some(mut child) = self.replicate_child.lock().await.take() {
            let _ = child.kill().await;
            let _ = child.wait().await;
        }
        *self.active_lease.lock().await = None;
        let _ = self.role_tx.send(NodeRole::Stopped);
    }
}

pub struct WriteGuard {
    ctrl: Arc<HandoffController>,
}

impl Drop for WriteGuard {
    fn drop(&mut self) {
        self.ctrl.finish_write();
    }
}

async fn open_rw_pool(db_path: &std::path::Path) -> Result<SqlitePool, rusqlite::Error> {
    let path = db_path.to_path_buf();
    let conn = tokio::task::spawn_blocking(move || -> Result<Connection, rusqlite::Error> {
        let conn = Connection::open_with_flags(
            &path,
            OpenFlags::SQLITE_OPEN_READ_WRITE
                | OpenFlags::SQLITE_OPEN_CREATE
                | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        conn.busy_timeout(Duration::from_secs(5))?;
        conn.execute_batch(
            "PRAGMA journal_mode = WAL; PRAGMA synchronous = NORMAL; PRAGMA foreign_keys = ON;",
        )?;
        Ok(conn)
    })
    .await
    .map_err(|_| rusqlite::Error::InvalidQuery)??;
    Ok(SqlitePool {
        conn: Arc::new(Mutex::new(Some(conn))),
    })
}

async fn open_ro_pool(db_path: &std::path::Path) -> Result<SqlitePool, rusqlite::Error> {
    let path = db_path.to_path_buf();
    let conn = tokio::task::spawn_blocking(move || -> Result<Connection, rusqlite::Error> {
        let conn = Connection::open_with_flags(
            &path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        conn.busy_timeout(Duration::from_secs(5))?;
        Ok(conn)
    })
    .await
    .map_err(|_| rusqlite::Error::InvalidQuery)??;
    Ok(SqlitePool {
        conn: Arc::new(Mutex::new(Some(conn))),
    })
}

async fn run_migrations(pool: &SqlitePool) -> Result<(), rusqlite::Error> {
    pool.with_conn(|conn| {
        conn.execute_batch(
            r#"
        CREATE TABLE IF NOT EXISTS items (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            key TEXT NOT NULL UNIQUE,
            written_by TEXT NOT NULL,
            created_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS jobs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            payload TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'pending',
            processed_by TEXT,
            processed_at TEXT
        );
        "#,
        )
    })
    .await
}
