use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use litebucket_cas::S3Config;
use thiserror::Error;
use tokio::process::{Child, Command};
use tracing::{info, warn};

#[derive(Debug, Error)]
pub enum LitestreamError {
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("litestream command `{cmd}` failed (status {status:?}): {stderr}")]
    CommandFailed {
        cmd: String,
        status: Option<i32>,
        stderr: String,
    },
    #[error("timed out waiting for litestream control socket at {0}")]
    SocketTimeout(PathBuf),
}

#[derive(Debug, Clone)]
pub struct LitestreamDbSpec {
    pub db_path: PathBuf,
    pub replica_prefix: String,
}

#[derive(Debug, Clone)]
pub struct LitestreamPaths {
    pub binary: PathBuf,
    pub work_dir: PathBuf,
    pub db_path: PathBuf,
    pub extra_dbs: Vec<LitestreamDbSpec>,
    pub config_path: PathBuf,
    pub socket_path: PathBuf,
    pub replica_prefix: String,
    pub sync_interval: String,
}

impl LitestreamPaths {
    pub fn new(
        binary: PathBuf,
        work_dir: PathBuf,
        replica_prefix: impl Into<String>,
        sync_interval: impl Into<String>,
    ) -> Self {
        let db_path = work_dir.join("app.sqlite");
        Self::with_dbs(
            binary,
            work_dir,
            vec![LitestreamDbSpec {
                db_path,
                replica_prefix: replica_prefix.into(),
            }],
            sync_interval,
        )
    }

    pub fn with_dbs(
        binary: PathBuf,
        work_dir: PathBuf,
        mut dbs: Vec<LitestreamDbSpec>,
        sync_interval: impl Into<String>,
    ) -> Self {
        assert!(!dbs.is_empty(), "at least one LitestreamDbSpec is required");
        let primary = dbs.remove(0);
        let config_path = work_dir.join("litestream.yml");
        let socket_path = work_dir.join("litestream.sock");
        Self {
            binary,
            work_dir,
            db_path: primary.db_path,
            extra_dbs: dbs,
            config_path,
            socket_path,
            replica_prefix: primary.replica_prefix,
            sync_interval: sync_interval.into(),
        }
    }

    pub fn all_dbs(&self) -> Vec<LitestreamDbSpec> {
        let mut all = Vec::with_capacity(1 + self.extra_dbs.len());
        all.push(LitestreamDbSpec {
            db_path: self.db_path.clone(),
            replica_prefix: self.replica_prefix.clone(),
        });
        all.extend(self.extra_dbs.iter().cloned());
        all
    }

    pub fn write_config(&self, s3: &S3Config) -> Result<(), LitestreamError> {
        std::fs::create_dir_all(&self.work_dir)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(&self.work_dir, std::fs::Permissions::from_mode(0o700));
        }
        let yaml_str = |s: &str| serde_json::to_string(s).unwrap_or_else(|_| "\"\"".to_string());
        let mut dbs_yml = String::new();
        for spec in self.all_dbs() {
            ensure_parent(&spec.db_path)?;
            dbs_yml.push_str(&format!(
                "  - path: {db}\n    monitor-interval: 100ms\n    replica:\n      type: s3\n      bucket: {bucket}\n      path: {prefix}\n      endpoint: {endpoint}\n      region: {region}\n      access-key-id: {access_key}\n      secret-access-key: {secret_key}\n      force-path-style: {force_path_style}\n      sync-interval: {sync_interval}\n",
                db = yaml_str(&spec.db_path.to_string_lossy()),
                bucket = yaml_str(&s3.bucket),
                prefix = yaml_str(&spec.replica_prefix),
                endpoint = yaml_str(&s3.endpoint),
                region = yaml_str(&s3.region),
                access_key = yaml_str(&s3.access_key),
                secret_key = yaml_str(&s3.secret_key),
                force_path_style = s3.force_path_style,
                sync_interval = yaml_str(&self.sync_interval),
            ));
        }
        let yml = format!(
            "socket:\n  enabled: true\n  path: {}\n\ndbs:\n{}",
            yaml_str(&self.socket_path.to_string_lossy()),
            dbs_yml,
        );
        {
            use std::io::Write;
            let mut opts = std::fs::OpenOptions::new();
            opts.create(true).write(true).truncate(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                opts.mode(0o600).custom_flags(libc::O_NOFOLLOW);
            }
            let mut file = opts.open(&self.config_path)?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let _ = file.set_permissions(std::fs::Permissions::from_mode(0o600));
            }
            file.write_all(yml.as_bytes())?;
            file.sync_all()?;
        }
        Ok(())
    }

    /// Restore all configured databases from their S3 replicas. Returns `true` if the primary DB exists after restore.
    pub async fn restore(&self, force: bool) -> Result<bool, LitestreamError> {
        for spec in self.all_dbs() {
            ensure_parent(&spec.db_path)?;
            let mut cmd = Command::new(&self.binary);
            cmd.arg("restore")
                .arg("-config")
                .arg(&self.config_path)
                .arg("-if-replica-exists");
            if force {
                cmd.arg("-force");
            } else {
                cmd.arg("-if-db-not-exists");
            }
            cmd.arg(&spec.db_path);

            let out = cmd.output().await?;
            if !out.status.success() {
                let stderr = String::from_utf8_lossy(&out.stderr).to_string();
                return Err(LitestreamError::CommandFailed {
                    cmd: format!("restore {}", spec.db_path.display()),
                    status: out.status.code(),
                    stderr,
                });
            }
        }
        Ok(self.db_path.exists())
    }

    /// Spawn `litestream restore -f` to continuously tail LTX files into a read-only local copy.
    pub fn spawn_follow(&self, follow_interval: &str) -> Result<Child, LitestreamError> {
        let child = Command::new(&self.binary)
            .arg("restore")
            .arg("-config")
            .arg(&self.config_path)
            .arg("-f")
            .arg("-follow-interval")
            .arg(follow_interval)
            .arg("-force")
            .arg(&self.db_path)
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()?;
        Ok(child)
    }

    /// Spawn `litestream replicate` with its control socket enabled, waiting until the socket is live.
    pub async fn spawn_replicate(&self) -> Result<Child, LitestreamError> {
        let _ = std::fs::remove_file(&self.socket_path);
        let mut child = Command::new(&self.binary)
            .arg("replicate")
            .arg("-config")
            .arg(&self.config_path)
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()?;

        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while tokio::time::Instant::now() < deadline {
            if self.socket_path.exists() {
                return Ok(child);
            }
            if let Some(status) = child.try_wait()? {
                return Err(LitestreamError::CommandFailed {
                    cmd: "replicate".into(),
                    status: status.code(),
                    stderr: "litestream replicate exited before socket became ready".into(),
                });
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let _ = child.kill().await;
        Err(LitestreamError::SocketTimeout(self.socket_path.clone()))
    }

    /// Force an immediate remote sync through the control socket for all existing DBs.
    pub async fn sync_wait(&self, timeout_secs: u64) -> Result<Option<String>, LitestreamError> {
        let mut primary_txid: Option<String> = None;
        for (idx, spec) in self.all_dbs().into_iter().enumerate() {
            if !spec.db_path.exists() {
                continue;
            }
            let out = Command::new(&self.binary)
                .arg("sync")
                .arg("-wait")
                .arg("-timeout")
                .arg(timeout_secs.to_string())
                .arg("-socket")
                .arg(&self.socket_path)
                .arg("-json")
                .arg(&spec.db_path)
                .output()
                .await?;

            if !out.status.success() {
                let stderr = String::from_utf8_lossy(&out.stderr).to_string();
                return Err(LitestreamError::CommandFailed {
                    cmd: format!("sync -wait {}", spec.db_path.display()),
                    status: out.status.code(),
                    stderr,
                });
            }
            let stdout = String::from_utf8_lossy(&out.stdout);
            let txid = extract_txid_from_json(&stdout);
            info!(db = %spec.db_path.display(), txid = ?txid, "litestream sync -wait completed");
            if idx == 0 {
                primary_txid = txid;
            }
        }
        if primary_txid.is_some() {
            return Ok(primary_txid);
        }
        // Fallback: query latest LTX file txid from primary replica
        self.latest_ltx_txid().await
    }

    /// Query highest LTX max_txid visible in the S3 replica.
    pub async fn latest_ltx_txid(&self) -> Result<Option<String>, LitestreamError> {
        let out = Command::new(&self.binary)
            .arg("ltx")
            .arg("-config")
            .arg(&self.config_path)
            .arg("-level")
            .arg("all")
            .arg("-json")
            .arg(&self.db_path)
            .output()
            .await?;
        if !out.status.success() {
            return Ok(None);
        }
        let stdout = String::from_utf8_lossy(&out.stdout);
        Ok(extract_max_txid_from_ltx_list(&stdout))
    }
}

pub async fn terminate_gracefully(child: &mut Child, grace: Duration) {
    #[cfg(unix)]
    if let Some(pid) = child.id() {
        // Send SIGTERM directly via libc::kill (no external `kill` binary needed in minimal/distroless images)
        // so Litestream flushes its final sync cleanly instead of getting SIGKILLed.
        unsafe {
            libc::kill(pid as libc::pid_t, libc::SIGTERM);
        }
    }
    match tokio::time::timeout(grace, child.wait()).await {
        Ok(Ok(_)) => {}
        _ => {
            warn!("child did not exit within grace period, sending SIGKILL");
            let _ = child.kill().await;
            let _ = child.wait().await;
        }
    }
}

fn extract_txid_from_json(raw: &str) -> Option<String> {
    let val: serde_json::Value = serde_json::from_str(raw.trim()).ok()?;
    for key in ["txid", "max_txid", "maxTXID", "TXID"] {
        if let Some(v) = val.get(key) {
            if let Some(s) = v.as_str() {
                if !s.is_empty() {
                    return Some(s.to_string());
                }
            } else if let Some(n) = v.as_u64() {
                return Some(format!("{n:016x}"));
            }
        }
    }
    None
}

fn extract_max_txid_from_ltx_list(raw: &str) -> Option<String> {
    let val: serde_json::Value = serde_json::from_str(raw.trim()).ok()?;
    let arr = val.as_array()?;
    let mut best: Option<String> = None;
    for item in arr {
        for key in ["max_txid", "maxTXID", "MaxTXID"] {
            if let Some(s) = item.get(key).and_then(|v| v.as_str()) {
                if best.as_deref().map(|b| s > b).unwrap_or(true) {
                    best = Some(s.to_string());
                }
            }
        }
    }
    best
}

pub fn ensure_parent(path: &Path) -> std::io::Result<()> {
    if let Some(p) = path.parent() {
        std::fs::create_dir_all(p)?;
    }
    Ok(())
}
