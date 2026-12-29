//! Language-agnostic Tier 1 ephemeral SQLite supervisor & Tokio write-holding reverse proxy.
//!
//! Wraps ANY web server (Rails/Puma, Laravel Rust, Laravel PHP/FrankenPHP, Django, Node):
//! - Owns the R2/S3 `FencedLease` (`If-None-Match: *` / `If-Match: <etag>`) and Litestream 0.5.18.
//! - Passes `/up` immediately in `Standby` (hot-tailing via `litestream restore -f`).
//! - Proxies `GET`/`HEAD` immediately to the wrapped upstream app.
//! - Parks `POST`/`PUT`/`PATCH`/`DELETE` in Tokio during rolling deploy cutovers, signals
//!   `yield_requested_by` to the old primary, promotes atomically, runs migrations, restarts
//!   the wrapped app in read-write mode, and replays the parked HTTP requests with zero 5xx errors!

use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use axum::body::{Body, to_bytes};
use axum::extract::{Request, State};
use axum::http::{HeaderName, HeaderValue, Method, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::any;
use axum::{Json, Router};
use litebucket_cas::{FencedLease, LeaseSnapshot, LeaseState, S3Client, S3Config, S3Error};
use serde::Serialize;
use litebucket_handoff::litestream::LitestreamPaths;
use tokio::net::TcpStream;
use tokio::process::{Child, Command};
use tokio::sync::{Mutex, Notify, watch};
use tracing::{error, info, warn};

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "role", rename_all = "snake_case")]
pub enum ProxyRole {
    Booting,
    Standby { primary_holder: String, epoch: u64 },
    Promoting,
    Primary { epoch: u64 },
    Draining,
    Stopped,
}

#[derive(Debug, Clone)]
pub struct ProxyConfig {
    pub node_id: String,
    pub listen_addr: SocketAddr,
    pub upstream_addr: SocketAddr,
    pub work_dir: PathBuf,
    pub litestream_bin: PathBuf,
    pub s3: S3Config,
    pub replica_prefix: String,
    pub lease_key: String,
    pub lease_ttl_ms: i64,
    pub sync_interval: String,
    pub app_cmd: String,
    pub migrate_cmd: Option<String>,
    pub worker_cmd: Option<String>,
    pub write_hold_timeout_ms: u64,
}

pub struct ProxySupervisor {
    cfg: ProxyConfig,
    ls: LitestreamPaths,
    lease: FencedLease,
    http: reqwest::Client,
    role_tx: watch::Sender<ProxyRole>,
    role_rx: watch::Receiver<ProxyRole>,
    lifecycle_lock: Mutex<()>,
    active_lease: Arc<Mutex<Option<LeaseSnapshot>>>,
    lease_deadline: Arc<Mutex<Option<Instant>>>,
    replicate_child: Arc<Mutex<Option<Child>>>,
    follow_child: Arc<Mutex<Option<Child>>>,
    app_child: Arc<Mutex<Option<Child>>>,
    worker_child: Arc<Mutex<Option<Child>>>,
    in_flight_writes: AtomicUsize,
    writes_drained: Notify,
    held_writes_total: AtomicU64,
    max_hold_ms: AtomicU64,
}

impl ProxySupervisor {
    pub async fn start(cfg: ProxyConfig) -> Result<Arc<Self>, Box<dyn std::error::Error + Send + Sync>> {
        // Nobody of ours runs yet. If our app couldn't have this port, we'd take whoever answers there for it, and its rows would go into another database.
        if let Err(e) = std::net::TcpListener::bind(cfg.upstream_addr) {
            return Err(format!("the app can't listen on {}: {e}. Each litebucket-proxy on a server needs an UPSTREAM_PORT of its own (PORT + 10000 if it isn't set)", cfg.upstream_addr).into());
        }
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
        let (role_tx, role_rx) = watch::channel(ProxyRole::Booting);
        let http = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()?;

        let sup = Arc::new(Self {
            cfg,
            ls,
            lease,
            http,
            role_tx,
            role_rx,
            lifecycle_lock: Mutex::new(()),
            active_lease: Arc::new(Mutex::new(None)),
            lease_deadline: Arc::new(Mutex::new(None)),
            replicate_child: Arc::new(Mutex::new(None)),
            follow_child: Arc::new(Mutex::new(None)),
            app_child: Arc::new(Mutex::new(None)),
            worker_child: Arc::new(Mutex::new(None)),
            in_flight_writes: AtomicUsize::new(0),
            writes_drained: Notify::new(),
            held_writes_total: AtomicU64::new(0),
            max_hold_ms: AtomicU64::new(0),
        });

        sup.boot().await?;
        sup.spawn_lease_loop();
        Ok(sup)
    }

    pub fn role(&self) -> ProxyRole {
        self.role_rx.borrow().clone()
    }

    pub fn stats(&self) -> serde_json::Value {
        serde_json::json!({
            "node_id": self.cfg.node_id,
            "role": self.role(),
            "upstream": self.cfg.upstream_addr.to_string(),
            "in_flight_writes": self.in_flight_writes.load(Ordering::Relaxed),
            "held_writes_total": self.held_writes_total.load(Ordering::Relaxed),
            "max_hold_ms": self.max_hold_ms.load(Ordering::Relaxed),
        })
    }

    async fn spawn_shell_child(&self, cmd_str: &str, role_env: &str) -> Result<Child, std::io::Error> {
        let db_str = self.ls.db_path.display().to_string();
        let mode = if role_env == "standby" { "ro" } else { "rwc" };
        let db_url = format!("sqlite://{db_str}?mode={mode}");
        let mut cmd = Command::new("sh");
        cmd.arg("-c")
            .arg(cmd_str)
            .env("PORT", self.cfg.upstream_addr.port().to_string())
            .env("APP_HOST", self.cfg.upstream_addr.ip().to_string())
            .env("DB_PATH", &db_str)
            .env("DATABASE_URL", &db_url)
            .env("SQLITE_ROLE", role_env)
            .env("NODE_ID", &self.cfg.node_id)
            .stdout(Stdio::inherit())
            .stderr(Stdio::inherit())
            .kill_on_drop(true);
        #[cfg(unix)]
        cmd.process_group(0);
        let child = cmd.spawn()?;
        Ok(child)
    }

    async fn stop_child_slot(&self, slot: &Mutex<Option<Child>>, grace: Duration) {
        if let Some(mut child) = slot.lock().await.take() {
            terminate_pgroup_gracefully(&mut child, grace).await;
        }
    }

    async fn wait_upstream_tcp(&self, timeout: Duration) -> Result<(), String> {
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            if TcpStream::connect(self.cfg.upstream_addr).await.is_ok() {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
        Err(format!("upstream {} did not open TCP port", self.cfg.upstream_addr))
    }

    async fn boot(self: &Arc<Self>) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let now = FencedLease::now_ms();
        match self.lease.read().await? {
            None => match self.lease.try_acquire_fresh(&self.cfg.node_id).await {
                Ok(snap) => self.activate_primary(snap, false).await?,
                Err(S3Error::PreconditionFailed(_)) => self.enter_standby().await?,
                Err(e) => return Err(Box::new(e)),
            },
            Some(snap) if snap.record.can_be_claimed(now) => {
                match self.lease.try_promote(&snap, &self.cfg.node_id).await {
                    Ok(claimed) => self.activate_primary(claimed, true).await?,
                    Err(S3Error::PreconditionFailed(_)) => self.enter_standby().await?,
                    Err(e) => return Err(Box::new(e)),
                }
            }
            Some(_) => self.enter_standby().await?,
        }
        Ok(())
    }

    async fn enter_standby(&self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let _guard = self.lifecycle_lock.lock().await;
        let restored = self.ls.restore(true).await?;
        if restored {
            let child = self.ls.spawn_follow("100ms")?;
            *self.follow_child.lock().await = Some(child);
            // Launch wrapped upstream app in read-only standby mode so GETs serve immediately!
            let app = self.spawn_shell_child(&self.cfg.app_cmd, "standby").await?;
            *self.app_child.lock().await = Some(app);
            let _ = self.wait_upstream_tcp(Duration::from_secs(10)).await;
        }
        let (holder, epoch) = match self.lease.read().await? {
            Some(s) => (s.record.holder_id, s.record.epoch),
            None => ("unknown".into(), 0),
        };
        let _ = self.role_tx.send(ProxyRole::Standby {
            primary_holder: holder,
            epoch,
        });
        info!(node = %self.cfg.node_id, "proxy STANDBY ready (serving GETs + holding writes)");
        Ok(())
    }

    async fn activate_primary(
        &self,
        lease_snap: LeaseSnapshot,
        force_restore: bool,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let _guard = self.lifecycle_lock.lock().await;
        if matches!(self.role(), ProxyRole::Draining | ProxyRole::Stopped) {
            let _ = self.lease.release(&lease_snap, None).await;
            return Ok(());
        }
        *self.active_lease.lock().await = Some(lease_snap.clone());
        let initial_deadline = Instant::now() + Duration::from_millis(self.cfg.lease_ttl_ms.max(500) as u64);
        *self.lease_deadline.lock().await = Some(initial_deadline);

        // Renew the FencedLease in the background across the entire primary activation
        // (restore + MIGRATE_CMD + app startup + litestream sync) with local TTL self-fencing!
        let renew_interval = Duration::from_millis((self.cfg.lease_ttl_ms as u64 / 4).max(150));
        let (_keepalive, fenced, fenced_notify) = spawn_lease_keepalive(
            self.lease.clone(),
            Arc::clone(&self.active_lease),
            Arc::clone(&self.lease_deadline),
            self.cfg.node_id.clone(),
            renew_interval,
            self.cfg.lease_ttl_ms,
            None,
        );

        // Stop standby upstream + follow process before restoring final snapshot
        self.stop_child_slot(&self.app_child, Duration::from_secs(3)).await;
        self.stop_child_slot(&self.follow_child, Duration::from_secs(2)).await;

        let _restored = self.ls.restore(force_restore).await?;
        if fenced.load(Ordering::SeqCst) {
            return Err("fenced out of lease during restore".into());
        }

        // Run migrations (or create fresh DB file before starting litestream replicate!)
        if let Some(ref mig) = self.cfg.migrate_cmd {
            let db_str = self.ls.db_path.display().to_string();
            let mut mig_cmd = Command::new("sh");
            mig_cmd
                .arg("-c")
                .arg(mig)
                .env("DB_PATH", &db_str)
                .env("DATABASE_URL", format!("sqlite://{db_str}"))
                .env("SQLITE_ROLE", "primary")
                .kill_on_drop(true);
            #[cfg(unix)]
            mig_cmd.process_group(0);
            let mut mig_child = mig_cmd.spawn()?;
            let status = tokio::select! {
                res = mig_child.wait() => res?,
                _ = fenced_notify.notified() => {
                    error!(node = %self.cfg.node_id, "FENCED OUT during MIGRATE_CMD; killing migration process group");
                    kill_pgroup(&mut mig_child).await;
                    return Err("fenced out of lease during migrate_cmd".into());
                }
            };
            if !status.success() {
                if let Some(snap) = self.active_lease.lock().await.take() {
                    let cur = self.lease.read().await.ok().flatten().unwrap_or(snap);
                    if cur.record.holder_id == self.cfg.node_id {
                        let _ = self.lease.release(&cur, None).await;
                    }
                }
                return Err(format!("migrate command failed with {status}").into());
            }
        }
        if fenced.load(Ordering::SeqCst) {
            return Err("fenced out of lease after migrate_cmd".into());
        }

        // Start wrapped upstream app in Primary RW mode
        let app = self.spawn_shell_child(&self.cfg.app_cmd, "primary").await?;
        *self.app_child.lock().await = Some(app);
        self.wait_upstream_tcp(Duration::from_secs(15)).await?;

        // Ensure DB file exists (even if app creates it lazily on boot/first request)
        if !self.ls.db_path.exists() {
            let _ = std::fs::File::create(&self.ls.db_path);
        }

        // Start Litestream replicate + force immediate initial sync so monitor is live at t=0
        let rep = self.ls.spawn_replicate().await?;
        *self.replicate_child.lock().await = Some(rep);
        if let Err(e) = self.ls.sync_wait(10).await {
            warn!(error = %e, "initial litestream sync -wait warning");
        }

        if fenced.load(Ordering::SeqCst) {
            self.stop_child_slot(&self.app_child, Duration::from_secs(2)).await;
            self.stop_child_slot(&self.replicate_child, Duration::from_secs(2)).await;
            return Err("fenced out of lease before primary activation completed".into());
        }

        // Start optional background worker ONLY while Primary
        if let Some(ref wcmd) = self.cfg.worker_cmd {
            let w = self.spawn_shell_child(wcmd, "primary").await?;
            *self.worker_child.lock().await = Some(w);
        }

        let _ = self.role_tx.send(ProxyRole::Primary {
            epoch: lease_snap.record.epoch,
        });
        info!(
            node = %self.cfg.node_id,
            epoch = lease_snap.record.epoch,
            "proxy PRIMARY ACTIVE"
        );
        Ok(())
    }

    fn spawn_lease_loop(self: &Arc<Self>) {
        let sup = Arc::clone(self);
        tokio::spawn(async move {
            let renew_ms = (sup.cfg.lease_ttl_ms as u64 / 4).max(150);
            loop {
                match sup.role() {
                    ProxyRole::Primary { .. } => {
                        tokio::time::sleep(Duration::from_millis(renew_ms)).await;
                        if !matches!(sup.role(), ProxyRole::Primary { .. }) {
                            continue;
                        }
                        let snap_opt = sup.active_lease.lock().await.clone();
                        let Some(snap) = snap_opt else { continue };
                        let is_over = |deadline: Option<Instant>| deadline.is_some_and(|deadline| Instant::now() >= deadline);
                        let deadline = *sup.lease_deadline.lock().await;
                        if is_over(deadline) {
                            error!(node = %sup.cfg.node_id, "LOCAL LEASE TTL EXPIRED without renewal; self-fencing immediately!");
                            sup.emergency_fence_stop().await;
                            continue;
                        }
                        let req_start = Instant::now();
                        match sup.lease.renew(&snap).await {
                            Ok(next) => {
                                *sup.lease_deadline.lock().await =
                                    Some(req_start + Duration::from_millis(sup.cfg.lease_ttl_ms as u64));
                                let y = next.record.yield_requested_by.clone();
                                *sup.active_lease.lock().await = Some(next);
                                if y.is_some() {
                                    sup.graceful_drain().await;
                                }
                            }
                            Err(S3Error::PreconditionFailed(_)) => match sup.lease.read().await {
                                Ok(Some(latest))
                                    if latest.record.holder_id == sup.cfg.node_id
                                        && latest.record.epoch == snap.record.epoch =>
                                {
                                    *sup.active_lease.lock().await = Some(latest.clone());
                                    if latest.record.yield_requested_by.is_some() {
                                        sup.graceful_drain().await;
                                    }
                                }
                                _ => {
                                    error!(node = %sup.cfg.node_id, "FENCED OUT! Killing wrapped app + litestream immediately");
                                    sup.emergency_fence_stop().await;
                                }
                            },
                            Err(e) => {
                                warn!(error = %e, "lease renew error");
                                let deadline = *sup.lease_deadline.lock().await;
                                if is_over(deadline) {
                                    error!(node = %sup.cfg.node_id, "LOCAL LEASE TTL EXPIRED during renew error; self-fencing!");
                                    sup.emergency_fence_stop().await;
                                }
                            }
                        }
                    }
                    ProxyRole::Standby { .. } => {
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        if !matches!(sup.role(), ProxyRole::Standby { .. }) {
                            continue;
                        }
                        if let Ok(Some(snap)) = sup.lease.read().await
                            && snap.record.can_be_claimed(FencedLease::now_ms()) {
                                let _ = sup.role_tx.send(ProxyRole::Promoting);
                                match sup.lease.try_promote(&snap, &sup.cfg.node_id).await {
                                    Ok(claimed) => {
                                        if let Err(e) = sup.activate_primary(claimed, true).await {
                                            error!(error = %e, "promotion failed");
                                            let _ = sup.role_tx.send(ProxyRole::Stopped);
                                            break;
                                        }
                                    }
                                    Err(S3Error::PreconditionFailed(_)) => {
                                        let _ = sup.enter_standby().await;
                                    }
                                    Err(_) => {
                                        let _ = sup.enter_standby().await;
                                    }
                                }
                            }
                    }
                    ProxyRole::Stopped => break,
                    _ => tokio::time::sleep(Duration::from_millis(50)).await,
                }
            }
        });
    }

    pub async fn signal_yield(&self) {
        if let Ok(Some(snap)) = self.lease.read().await
            && snap.record.state == LeaseState::Active && snap.record.holder_id != self.cfg.node_id {
                let _ = self.lease.request_yield(&snap, &self.cfg.node_id).await;
            }
    }

    pub async fn wait_for_primary(&self) -> Result<u64, &'static str> {
        let timeout = Duration::from_millis(self.cfg.write_hold_timeout_ms);
        let started = Instant::now();
        let mut rx = self.role_rx.clone();
        loop {
            match rx.borrow().clone() {
                ProxyRole::Primary { .. } => {
                    let ms = started.elapsed().as_millis() as u64;
                    if ms > 0 {
                        self.held_writes_total.fetch_add(1, Ordering::Relaxed);
                        self.max_hold_ms.fetch_max(ms, Ordering::Relaxed);
                    }
                    return Ok(ms);
                }
                ProxyRole::Draining | ProxyRole::Stopped => return Err("draining"),
                _ => {}
            }
            let rem = timeout.saturating_sub(started.elapsed());
            if rem.is_zero() {
                return Err("handoff_timeout");
            }
            match tokio::time::timeout(rem, rx.changed()).await {
                Ok(Ok(())) => continue,
                _ => return Err("handoff_timeout"),
            }
        }
    }

    pub async fn graceful_drain(&self) {
        let _guard = self.lifecycle_lock.lock().await;
        if matches!(self.role(), ProxyRole::Draining | ProxyRole::Stopped) {
            return;
        }
        let was_primary = matches!(self.role(), ProxyRole::Primary { .. })
            || self.active_lease.lock().await.is_some();
        let _ = self.role_tx.send(ProxyRole::Draining);

        if !was_primary {
            self.stop_child_slot(&self.app_child, Duration::from_secs(2)).await;
            self.stop_child_slot(&self.follow_child, Duration::from_secs(2)).await;
            let _ = self.role_tx.send(ProxyRole::Stopped);
            return;
        }

        // Keep renewing the lease (marked `LeaseState::Draining`) throughout the ENTIRE drain
        // pipeline (in-flight writes + worker + app + litestream sync + replicate) so no standby
        // can promote early; if fenced or local TTL expires mid-drain, SIGKILL all child pgroups!
        // Not in the `if let`: it would hold the lock until its end, and the lease is set in there.
        let snap = self.active_lease.lock().await.clone();
        if let Some(snap) = snap {
            let req_start = Instant::now();
            if let Ok(draining) = self.lease.mark_draining(&snap).await {
                *self.lease_deadline.lock().await =
                    Some(req_start + Duration::from_millis(self.cfg.lease_ttl_ms as u64));
                *self.active_lease.lock().await = Some(draining);
            }
        }
        let renew_interval = Duration::from_millis((self.cfg.lease_ttl_ms as u64 / 4).max(150));
        let drain_slots = vec![
            Arc::clone(&self.worker_child),
            Arc::clone(&self.app_child),
            Arc::clone(&self.replicate_child),
        ];
        let (drain_keepalive, drain_fenced, _drain_fenced_notify) = spawn_lease_keepalive(
            self.lease.clone(),
            Arc::clone(&self.active_lease),
            Arc::clone(&self.lease_deadline),
            self.cfg.node_id.clone(),
            renew_interval,
            self.cfg.lease_ttl_ms,
            Some(drain_slots),
        );

        // 1. Drain in-flight proxied writes
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while self.in_flight_writes.load(Ordering::SeqCst) > 0 && !drain_fenced.load(Ordering::SeqCst) {
            let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
            if rem.is_zero() {
                break;
            }
            let _ = tokio::time::timeout(rem, self.writes_drained.notified()).await;
        }

        // 2. Stop wrapped upstream app & worker cleanly so SQLite WAL flushes
        if !drain_fenced.load(Ordering::SeqCst) {
            self.stop_child_slot(&self.worker_child, Duration::from_secs(3)).await;
            self.stop_child_slot(&self.app_child, Duration::from_secs(4)).await;
        }

        // 3. Force remote sync via `litestream sync -wait` then gracefully stop replicate
        let final_txid = if !drain_fenced.load(Ordering::SeqCst) {
            let tx = self.ls.sync_wait(15).await.unwrap_or_else(|e| {
                let line = format!(
                    "the last upload before the end has failed, so the newest rows may only be in {} and the -wal beside it. Save both before litebucket-proxy starts again, \
                     because it can replace them with the backup. They're also gone once this machine or that folder is. ({e})",
                    litebucket_vfs::in_quotes(&self.ls.db_path.display().to_string())
                );
                litebucket_vfs::vfs::say_on_stderr(&line, Instant::now() + Duration::from_secs(1));
                None
            });
            self.stop_child_slot(&self.replicate_child, Duration::from_secs(5)).await;
            tx
        } else {
            None
        };

        drop(drain_keepalive);

        if drain_fenced.load(Ordering::SeqCst) {
            self.emergency_fence_stop().await;
            return;
        }

        // 4. Release R2 lease with exact `final_txid`
        if let Some(snap) = self.active_lease.lock().await.take() {
            let cur = self.lease.read().await.ok().flatten().unwrap_or(snap);
            if cur.record.holder_id == self.cfg.node_id {
                let _ = self.lease.release(&cur, final_txid).await;
            }
        }
        *self.lease_deadline.lock().await = None;
        let _ = self.role_tx.send(ProxyRole::Stopped);
    }

    async fn emergency_fence_stop(&self) {
        let _ = self.role_tx.send(ProxyRole::Draining);
        for slot in [&self.worker_child, &self.app_child, &self.replicate_child] {
            if let Some(mut c) = slot.lock().await.take() {
                kill_pgroup(&mut c).await;
            }
        }
        *self.active_lease.lock().await = None;
        *self.lease_deadline.lock().await = None;
        let _ = self.role_tx.send(ProxyRole::Stopped);
    }
}

async fn kill_pgroup(child: &mut Child) {
    #[cfg(unix)]
    if let Some(pid) = child.id() {
        unsafe {
            libc::kill(-(pid as libc::pid_t), libc::SIGKILL);
        }
    }
    let _ = child.kill().await;
    let _ = child.wait().await;
}

async fn terminate_pgroup_gracefully(child: &mut Child, grace: Duration) {
    #[cfg(unix)]
    if let Some(pid) = child.id() {
        let pid = pid as libc::pid_t;
        // Litestream has no group of its own.
        unsafe {
            if libc::kill(-pid, libc::SIGTERM) != 0 {
                libc::kill(pid, libc::SIGTERM);
            }
        }
    }
    match tokio::time::timeout(grace, child.wait()).await {
        Ok(_) => {}
        Err(_) => {
            kill_pgroup(child).await;
        }
    }
}

struct AbortOnDrop(tokio::task::JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

fn spawn_lease_keepalive(
    lease: FencedLease,
    active_lease: Arc<Mutex<Option<LeaseSnapshot>>>,
    lease_deadline: Arc<Mutex<Option<Instant>>>,
    node_id: String,
    renew_interval: Duration,
    lease_ttl_ms: i64,
    fence_kill_slots: Option<Vec<Arc<Mutex<Option<Child>>>>>,
) -> (AbortOnDrop, Arc<AtomicBool>, Arc<Notify>) {
    let fenced = Arc::new(AtomicBool::new(false));
    let fenced_notify = Arc::new(Notify::new());
    let fenced_bg = Arc::clone(&fenced);
    let fenced_notify_bg = Arc::clone(&fenced_notify);

    let handle = tokio::spawn(async move {
        let mut tick = tokio::time::interval(renew_interval);
        tick.tick().await;
        loop {
            let dl_opt = *lease_deadline.lock().await;
            let sleep_dl = async {
                if let Some(dl) = dl_opt {
                    tokio::time::sleep_until(tokio::time::Instant::from_std(dl)).await;
                } else {
                    std::future::pending::<()>().await;
                }
            };
            let trigger_fence = |reason: &str| {
                error!(node = %node_id, reason, "FENCED OUT / TTL EXPIRED during keepalive!");
            };
            let mut should_fence = false;
            tokio::select! {
                _ = sleep_dl => {
                    trigger_fence("local monotonic lease TTL expired without confirmed renewal");
                    should_fence = true;
                }
                _ = tick.tick() => {
                    let snap_opt = active_lease.lock().await.clone();
                    let Some(snap) = snap_opt else { break };
                    let req_start = Instant::now();
                    match lease.renew(&snap).await {
                        Ok(next) => {
                            *lease_deadline.lock().await =
                                Some(req_start + Duration::from_millis(lease_ttl_ms as u64));
                            *active_lease.lock().await = Some(next);
                        }
                        Err(S3Error::PreconditionFailed(_)) => match lease.read().await {
                            Ok(Some(latest))
                                if latest.record.holder_id == node_id
                                    && latest.record.epoch == snap.record.epoch =>
                            {
                                *active_lease.lock().await = Some(latest.clone());
                                let r2 = Instant::now();
                                if let Ok(renewed) = lease.renew(&latest).await {
                                    *lease_deadline.lock().await =
                                        Some(r2 + Duration::from_millis(lease_ttl_ms as u64));
                                    *active_lease.lock().await = Some(renewed);
                                }
                            }
                            _ => {
                                trigger_fence("another node claimed the lease");
                                should_fence = true;
                            }
                        },
                        Err(e) => {
                            warn!(error = %e, "lease renew error during keepalive");
                            if let Some(dl) = *lease_deadline.lock().await
                                && Instant::now() >= dl
                            {
                                trigger_fence("local TTL expired during transient renew error");
                                should_fence = true;
                            }
                        }
                    }
                }
            }
            if should_fence {
                *active_lease.lock().await = None;
                *lease_deadline.lock().await = None;
                if let Some(ref slots) = fence_kill_slots {
                    for slot in slots {
                        if let Some(mut c) = slot.lock().await.take() {
                            kill_pgroup(&mut c).await;
                        }
                    }
                }
                fenced_bg.store(true, Ordering::SeqCst);
                fenced_notify_bg.notify_waiters();
                break;
            }
        }
    });
    (AbortOnDrop(handle), fenced, fenced_notify)
}

fn is_write_method(m: &Method) -> bool {
    matches!(m, &Method::POST | &Method::PUT | &Method::PATCH | &Method::DELETE)
}

async fn proxy_handler(State(sup): State<Arc<ProxySupervisor>>, req: Request) -> Response {
    let path_and_query = req
        .uri()
        .path_and_query()
        .map(|pq| pq.as_str().to_string())
        .unwrap_or_else(|| "/".to_string());

    if req.uri().path() == "/up" {
        return match sup.role() {
            ProxyRole::Primary { .. } | ProxyRole::Standby { .. } | ProxyRole::Promoting => {
                (StatusCode::OK, Json(sup.stats())).into_response()
            }
            _ => (StatusCode::SERVICE_UNAVAILABLE, Json(sup.stats())).into_response(),
        };
    }
    if req.uri().path() == "/_ephemeral/status" {
        return Json(sup.stats()).into_response();
    }

    let method = req.method().clone();
    let headers = req.headers().clone();
    let is_write = is_write_method(&method);
    let mut waited_ms: Option<u64> = None;

    if is_write {
        match sup.role() {
            ProxyRole::Primary { .. } => {}
            ProxyRole::Standby { .. } | ProxyRole::Promoting | ProxyRole::Booting => {
                let s = Arc::clone(&sup);
                tokio::spawn(async move {
                    s.signal_yield().await;
                });
                match sup.wait_for_primary().await {
                    Ok(ms) => waited_ms = Some(ms),
                    Err(reason) => {
                        let mut r = (StatusCode::SERVICE_UNAVAILABLE, format!("handoff: {reason}")).into_response();
                        r.headers_mut().insert("retry-after", HeaderValue::from_static("1"));
                        return r;
                    }
                }
            }
            ProxyRole::Draining | ProxyRole::Stopped => {
                let mut r = (StatusCode::SERVICE_UNAVAILABLE, "draining").into_response();
                r.headers_mut().insert("retry-after", HeaderValue::from_static("1"));
                return r;
            }
        }
    } else if matches!(sup.role(), ProxyRole::Promoting | ProxyRole::Booting) {
        // Hold GET/HEAD briefly (~50ms) while upstream restarts from Standby RO -> Primary RW
        // so live reads experience ZERO 502 errors during rolling deploy promotion!
        let _ = sup.wait_for_primary().await;
    }

    // Track in-flight writes so drain waits for completion
    struct Guard(Arc<ProxySupervisor>);
    impl Drop for Guard {
        fn drop(&mut self) {
            if self.0.in_flight_writes.fetch_sub(1, Ordering::SeqCst) == 1 {
                self.0.writes_drained.notify_waiters();
            }
        }
    }
    let _write_guard = if is_write {
        sup.in_flight_writes.fetch_add(1, Ordering::SeqCst);
        if !matches!(sup.role(), ProxyRole::Primary { .. }) {
            if sup.in_flight_writes.fetch_sub(1, Ordering::SeqCst) == 1 {
                sup.writes_drained.notify_waiters();
            }
            let mut r = (StatusCode::SERVICE_UNAVAILABLE, "draining").into_response();
            r.headers_mut().insert("retry-after", HeaderValue::from_static("1"));
            return r;
        }
        Some(Guard(Arc::clone(&sup)))
    } else {
        None
    };

    let body_bytes = match to_bytes(req.into_body(), 16 * 1024 * 1024).await {
        Ok(b) => b,
        Err(e) => return (StatusCode::BAD_REQUEST, e.to_string()).into_response(),
    };

    let is_hop_by_hop = |h: &str| {
        matches!(
            h.to_ascii_lowercase().as_str(),
            "connection"
                | "keep-alive"
                | "proxy-authenticate"
                | "proxy-authorization"
                | "te"
                | "trailer"
                | "trailers"
                | "transfer-encoding"
                | "upgrade"
        )
    };
    let target_url = format!("http://{}{}", sup.cfg.upstream_addr, path_and_query);
    let mut upstream_resp = None;
    let mut last_err = None;
    for attempt in 0..2 {
        let mut out_req = sup.http.request(method.clone(), &target_url).body(body_bytes.clone());
        for (name, val) in headers.iter() {
            if name.as_str().eq_ignore_ascii_case("host")
                || name.as_str().eq_ignore_ascii_case("content-length")
                || is_hop_by_hop(name.as_str())
            {
                continue;
            }
            out_req = out_req.header(name, val);
        }
        match out_req.send().await {
            Ok(r) => {
                upstream_resp = Some(r);
                break;
            }
            Err(e) => {
                last_err = Some(e);
                if attempt == 0 && !is_write && matches!(sup.role(), ProxyRole::Promoting | ProxyRole::Standby { .. }) {
                    let _ = sup.wait_for_primary().await;
                    continue;
                }
                break;
            }
        }
    }
    let upstream_resp = match upstream_resp {
        Some(r) => r,
        None => {
            tracing::warn!(error = ?last_err, "litebucket-proxy upstream error");
            return (StatusCode::BAD_GATEWAY, "upstream bad gateway").into_response();
        }
    };

    let status = upstream_resp.status();
    let resp_headers = upstream_resp.headers().clone();
    let resp_bytes = upstream_resp.bytes().await.unwrap_or_default();

    let mut resp = Response::builder().status(status).body(Body::from(resp_bytes)).unwrap();
    for (k, v) in resp_headers.iter() {
        if is_hop_by_hop(k.as_str()) || k.as_str().eq_ignore_ascii_case("content-length") {
            continue;
        }
        if let Ok(name) = HeaderName::from_bytes(k.as_str().as_bytes()) {
            resp.headers_mut().append(name, v.clone());
        }
    }
    if let Some(ms) = waited_ms
        && let Ok(v) = HeaderValue::from_str(&ms.to_string()) {
            resp.headers_mut().insert("x-ephemeral-handoff-wait-ms", v);
        }
    resp
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info".into()),
        )
        .init();

    let port: u16 = std::env::var("PORT").ok().and_then(|s| s.parse().ok()).unwrap_or(8080);
    let upstream_port: u16 = std::env::var("UPSTREAM_PORT")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(port + 10000);
    let node_id = std::env::var("NODE_ID")
        .unwrap_or_else(|_| format!("proxy-{}", &uuid::Uuid::new_v4().to_string()[..8]));
    let work_dir = PathBuf::from(
        std::env::var("WORK_DIR").unwrap_or_else(|_| format!("/tmp/ephemeral-proxy-{node_id}")),
    );
    let litestream_bin = PathBuf::from(
        std::env::var("LITESTREAM_BIN").unwrap_or_else(|_| "litestream".into()),
    );
    let app_cmd = std::env::var("APP_CMD").expect("APP_CMD env var required");
    let migrate_cmd = std::env::var("MIGRATE_CMD").ok().filter(|s| !s.is_empty());
    let worker_cmd = std::env::var("WORKER_CMD").ok().filter(|s| !s.is_empty());

    let bind_host = std::env::var("BIND_ADDR")
        .or_else(|_| std::env::var("HOST"))
        .unwrap_or_else(|_| "::".to_string());
    let listen_addr: SocketAddr = match bind_host.parse::<std::net::IpAddr>() {
        Ok(ip) => SocketAddr::new(ip, port),
        Err(_) => SocketAddr::from(([0, 0, 0, 0], port)),
    };

    let cfg = ProxyConfig {
        node_id: node_id.clone(),
        listen_addr,
        upstream_addr: SocketAddr::from(([127, 0, 0, 1], upstream_port)),
        work_dir,
        litestream_bin,
        s3: S3Config::from_env()?,
        replica_prefix: std::env::var("REPLICA_PREFIX").unwrap_or_else(|_| "proxy/db".into()),
        lease_key: std::env::var("LEASE_KEY").unwrap_or_else(|_| "proxy/lease.json".into()),
        lease_ttl_ms: std::env::var("LEASE_TTL_MS")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(2500),
        sync_interval: std::env::var("SYNC_INTERVAL").unwrap_or_else(|_| "150ms".into()),
        app_cmd,
        migrate_cmd,
        worker_cmd,
        write_hold_timeout_ms: 15_000,
    };

    let listen_addr = cfg.listen_addr;
    let sup = ProxySupervisor::start(cfg).await?;

    let app = Router::new().fallback(any(proxy_handler)).with_state(Arc::clone(&sup));
    let listener = match tokio::net::TcpListener::bind(listen_addr).await {
        Ok(l) => l,
        Err(_) if listen_addr.is_ipv6() => {
            let fallback = SocketAddr::from(([0, 0, 0, 0], port));
            tokio::net::TcpListener::bind(fallback).await?
        }
        Err(e) => return Err(e.into()),
    };
    let bound_addr = listener.local_addr()?;
    info!(listen_addr = %bound_addr, %node_id, "litebucket-proxy listening");

    let sup_shutdown = Arc::clone(&sup);
    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            shutdown_signal().await;
            sup_shutdown.graceful_drain().await;
        })
        .await?;

    Ok(())
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        let mut sig = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("install SIGTERM handler");
        sig.recv().await;
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn activation_lease_keepalive_renews_in_background_and_stops_on_drop() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let put_count = Arc::new(AtomicUsize::new(0));
        let put_count_bg = Arc::clone(&put_count);

        let server = tokio::spawn(async move {
            let mut etag_seq = 0usize;
            while let Ok((mut sock, _)) = listener.accept().await {
                let mut buf = vec![0u8; 4096];
                let n = sock.read(&mut buf).await.unwrap_or(0);
                if n == 0 {
                    continue;
                }
                let req = String::from_utf8_lossy(&buf[..n]);
                if req.starts_with("PUT ") {
                    etag_seq += 1;
                    put_count_bg.fetch_add(1, Ordering::SeqCst);
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nETag: \"e{etag_seq}\"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                } else {
                    let _ = sock
                        .write_all(
                            b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                        )
                        .await;
                }
            }
        });

        let s3_cfg = S3Config {
            endpoint: format!("http://{addr}"),
            bucket: "test-bkt".into(),
            region: "us-east-1".into(),
            access_key: "ak".into(),
            secret_key: "sk".into(),
            session_token: None,
            force_path_style: true,
            connect_timeout_ms: 2000,
            request_timeout_ms: 2000,
            max_retries: 0,
        };
        let s3 = S3Client::new(s3_cfg).unwrap();
        let lease = FencedLease::new(s3, "proxy/lease.json", 400);
        let snap = lease.try_acquire_fresh("proxy-1").await.unwrap();
        assert_eq!(put_count.load(Ordering::SeqCst), 1);

        let active_lease = Arc::new(Mutex::new(Some(snap)));
        let lease_deadline = Arc::new(Mutex::new(Some(
            Instant::now() + Duration::from_millis(400),
        )));
        let (keepalive, fenced, _notify) = spawn_lease_keepalive(
            lease,
            Arc::clone(&active_lease),
            Arc::clone(&lease_deadline),
            "proxy-1".into(),
            Duration::from_millis(80),
            400,
            None,
        );
        tokio::time::sleep(Duration::from_millis(320)).await;
        drop(keepalive);

        assert!(!fenced.load(Ordering::SeqCst));
        let count_after_drop = put_count.load(Ordering::SeqCst);
        assert!(
            count_after_drop >= 3,
            "expected >=2 background lease renewals during activation, got {} total PUTs",
            count_after_drop
        );
        // Confirm keepalive actually stopped after drop
        tokio::time::sleep(Duration::from_millis(160)).await;
        assert_eq!(put_count.load(Ordering::SeqCst), count_after_drop);
        server.abort();
    }
}
