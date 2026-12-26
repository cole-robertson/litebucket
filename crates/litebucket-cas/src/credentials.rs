//! Dynamic AWS IAM credential resolution & refresh (zero AWS SDK bloat).
//!
//! Supports:
//! - Static credentials (`AWS_ACCESS_KEY_ID` / `LITEBUCKET_ACCESS_KEY_ID` / etc.) — zero-lock fast path.
//! - **ECS / Fargate Task Roles** (`AWS_CONTAINER_CREDENTIALS_RELATIVE_URI` or
//!   `AWS_CONTAINER_CREDENTIALS_FULL_URI` + optional `AWS_CONTAINER_AUTHORIZATION_TOKEN[_FILE]`).
//! - **EKS IRSA / OIDC Web Identity** (`AWS_WEB_IDENTITY_TOKEN_FILE` + `AWS_ROLE_ARN` via STS
//!   `AssumeRoleWithWebIdentity`).
//! - **EC2 IMDSv2** (`LITEBUCKET_AWS_IMDS=1` or `AWS_EC2_METADATA_SERVICE_ENDPOINT`, using
//!   `PUT /latest/api/token` + `GET /latest/meta-data/iam/security-credentials/<role>`).
//!
//! From 5 minutes before expiry, requests keep using the cached credentials while one background
//! attempt at a time fetches new ones. Requests wait only when there are no credentials, when they
//! have expired, or after a `403 ExpiredToken`. Then one caller fetches and the rest share its result.

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, RwLock, Weak};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::client::S3Error;
use crate::fork::PerProcess;

/// Sentinel `access_key` stored in [`crate::S3Config`] when credentials are resolved dynamically
/// from AWS IAM (ECS / EKS IRSA / EC2 IMDSv2) instead of static env vars.
pub const DYNAMIC_IAM_ACCESS_KEY_SENTINEL: &str = "__litebucket_aws_iam_dynamic__";

const DEFAULT_REFRESH_MARGIN_SECS: i64 = 300;
/// Time between the end of one fetch and the start of a background refresh.
const REFRESH_PAUSE: Duration = Duration::from_secs(10);
const ECS_LINK_LOCAL_HOST: &str = "http://169.254.170.2";
const IMDS_DEFAULT_BASE_URL: &str = "http://169.254.169.254";

/// Resolved AWS signing credentials (secret & token zeroized on drop).
#[derive(Clone)]
pub struct AwsCredentials {
    pub access_key: String,
    pub secret_key: String,
    pub session_token: Option<String>,
    pub expires_at: Option<DateTime<Utc>>,
}

impl std::fmt::Debug for AwsCredentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AwsCredentials")
            .field("access_key", &self.access_key)
            .field("secret_key", &"[REDACTED]")
            .field(
                "session_token",
                &self.session_token.as_ref().map(|_| "[REDACTED]"),
            )
            .field("expires_at", &self.expires_at)
            .finish()
    }
}

impl Drop for AwsCredentials {
    fn drop(&mut self) {
        wipe_string(&mut self.secret_key);
        if let Some(ref mut tok) = self.session_token {
            wipe_string(tok);
        }
    }
}

fn wipe_string(s: &mut String) {
    // SAFETY: writing zeroes to existing UTF-8 capacity before clearing leaves a valid empty String.
    unsafe {
        for b in s.as_bytes_mut() {
            std::ptr::write_volatile(b, 0);
        }
    }
    s.clear();
}

impl AwsCredentials {
    pub fn is_valid_at(&self, now: DateTime<Utc>, margin_secs: i64) -> bool {
        match self.expires_at {
            None => true,
            Some(exp) => exp - chrono::Duration::seconds(margin_secs) > now,
        }
    }

    pub fn append_session_header(&self, extra: &mut Vec<(String, String)>) {
        if let Some(ref tok) = self.session_token {
            extra.push(("x-amz-security-token".to_string(), tok.clone()));
        }
    }
}

/// Source descriptor for dynamic AWS IAM credentials.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum DynamicCredentialSource {
    /// AWS ECS / Fargate container credentials endpoint.
    EcsContainer {
        url: String,
        #[serde(default)]
        auth_token: Option<String>,
        #[serde(default)]
        auth_token_file: Option<PathBuf>,
    },
    /// AWS EKS IRSA / OIDC Web Identity (`sts:AssumeRoleWithWebIdentity`).
    WebIdentity {
        role_arn: String,
        token_file: PathBuf,
        role_session_name: String,
        sts_endpoint: String,
        region: String,
    },
    /// AWS EC2 IMDSv2 metadata service (`PUT /latest/api/token` + role lookup).
    ImdsV2 { base_url: String },
}

impl DynamicCredentialSource {
    /// Validate that dynamic endpoint URLs are safe (no CR/LF/NUL, and ECS/IMDS HTTP URLs are
    /// restricted to AWS link-local or loopback addresses unless HTTPS).
    pub fn validate(&self) -> Result<(), S3Error> {
        match self {
            DynamicCredentialSource::EcsContainer { url, .. } => {
                validate_ecs_credential_url(url)?;
            }
            DynamicCredentialSource::WebIdentity {
                role_arn,
                token_file,
                sts_endpoint,
                ..
            } => {
                if role_arn.trim().is_empty()
                    || role_arn.bytes().any(|b| b == b'\r' || b == b'\n' || b == 0)
                {
                    return Err(S3Error::Config("invalid AWS_ROLE_ARN".into()));
                }
                if token_file.as_os_str().is_empty() {
                    return Err(S3Error::Config("empty AWS_WEB_IDENTITY_TOKEN_FILE".into()));
                }
                validate_sts_endpoint_url(sts_endpoint)?;
            }
            DynamicCredentialSource::ImdsV2 { base_url } => {
                validate_imds_url(base_url)?;
            }
        }
        Ok(())
    }
}

fn validate_no_ctrl(s: &str, label: &str) -> Result<(), S3Error> {
    if s.is_empty() || s.bytes().any(|b| b < 0x20 || b == 0x7f) {
        return Err(S3Error::Config(format!("invalid {label}: empty or control character")));
    }
    Ok(())
}

fn extract_host_and_scheme(url: &str) -> Result<(&str, String), S3Error> {
    validate_no_ctrl(url, "credential URL")?;
    let (scheme, rest) = if let Some(r) = url.strip_prefix("https://") {
        ("https", r)
    } else if let Some(r) = url.strip_prefix("http://") {
        ("http", r)
    } else {
        return Err(S3Error::Config(format!(
            "credential URL must start with http:// or https://, got {url:?}"
        )));
    };
    let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
    if authority.is_empty() || authority.contains('@') {
        return Err(S3Error::Config(format!(
            "invalid authority in credential URL {url:?}"
        )));
    }
    let host = if let Some(after_open) = authority.strip_prefix('[') {
        after_open
            .split(']')
            .next()
            .unwrap_or("")
            .to_ascii_lowercase()
    } else {
        authority
            .split(':')
            .next()
            .unwrap_or("")
            .to_ascii_lowercase()
    };
    if host.is_empty() {
        return Err(S3Error::Config(format!(
            "missing host in credential URL {url:?}"
        )));
    }
    Ok((scheme, host))
}

fn is_loopback_or_ecs_link_local(host: &str) -> bool {
    matches!(
        host,
        "169.254.170.2" | "169.254.170.23" | "127.0.0.1" | "::1" | "localhost"
    )
}

fn validate_ecs_credential_url(url: &str) -> Result<(), S3Error> {
    let (scheme, host) = extract_host_and_scheme(url)?;
    if scheme == "https" || is_loopback_or_ecs_link_local(&host) {
        Ok(())
    } else {
        Err(S3Error::Config(format!(
            "refusing non-HTTPS ECS credential URL pointing to non-loopback/non-link-local host {host:?}"
        )))
    }
}

fn validate_imds_url(url: &str) -> Result<(), S3Error> {
    let (scheme, host) = extract_host_and_scheme(url)?;
    if matches!(
        host.as_str(),
        "169.254.169.254" | "fd00:ec2::254" | "127.0.0.1" | "::1" | "localhost"
    ) || scheme == "https"
    {
        Ok(())
    } else {
        Err(S3Error::Config(format!(
            "refusing IMDSv2 URL pointing to disallowed host {host:?}"
        )))
    }
}

fn validate_sts_endpoint_url(url: &str) -> Result<(), S3Error> {
    let (scheme, host) = extract_host_and_scheme(url)?;
    if scheme == "https" || matches!(host.as_str(), "127.0.0.1" | "::1" | "localhost") {
        Ok(())
    } else {
        Err(S3Error::Config(format!(
            "refusing non-HTTPS STS endpoint pointing to non-loopback host {host:?}"
        )))
    }
}

/// Detect dynamic AWS IAM credentials from an env lookup closure (pure, testable without touching
/// global `std::env`).
pub fn detect_dynamic_source_from_lookup<F>(
    get: &F,
    region: &str,
) -> Result<Option<DynamicCredentialSource>, S3Error>
where
    F: Fn(&str) -> Option<String>,
{
    let non_empty = |k: &str| {
        get(k).and_then(|v| {
            let t = v.trim();
            if t.is_empty() {
                None
            } else {
                Some(t.to_string())
            }
        })
    };

    // 1. ECS / Fargate container credentials
    if let Some(rel) = non_empty("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI") {
        let sep = if rel.starts_with('/') { "" } else { "/" };
        let url = format!("{ECS_LINK_LOCAL_HOST}{sep}{rel}");
        let src = DynamicCredentialSource::EcsContainer {
            url,
            auth_token: non_empty("AWS_CONTAINER_AUTHORIZATION_TOKEN"),
            auth_token_file: non_empty("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE").map(PathBuf::from),
        };
        src.validate()?;
        return Ok(Some(src));
    }
    if let Some(full) = non_empty("AWS_CONTAINER_CREDENTIALS_FULL_URI") {
        let src = DynamicCredentialSource::EcsContainer {
            url: full,
            auth_token: non_empty("AWS_CONTAINER_AUTHORIZATION_TOKEN"),
            auth_token_file: non_empty("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE").map(PathBuf::from),
        };
        src.validate()?;
        return Ok(Some(src));
    }

    // 2. EKS IRSA / OIDC Web Identity
    if let (Some(token_file), Some(role_arn)) = (
        non_empty("AWS_WEB_IDENTITY_TOKEN_FILE"),
        non_empty("AWS_ROLE_ARN"),
    ) {
        let role_session_name = non_empty("AWS_ROLE_SESSION_NAME")
            .unwrap_or_else(|| "litebucket-session".to_string());
        let sts_endpoint = non_empty("AWS_STS_ENDPOINT_URL")
            .unwrap_or_else(|| format!("https://sts.{region}.amazonaws.com"));
        let src = DynamicCredentialSource::WebIdentity {
            role_arn,
            token_file: PathBuf::from(token_file),
            role_session_name,
            sts_endpoint,
            region: region.to_string(),
        };
        src.validate()?;
        return Ok(Some(src));
    }

    // 3. EC2 IMDSv2 (opt-in via `LITEBUCKET_AWS_IMDS=1` or explicit `AWS_EC2_METADATA_SERVICE_ENDPOINT`,
    //    never enabled if `AWS_EC2_METADATA_DISABLED=true`, so local dev/tests fail fast!).
    let imds_disabled = non_empty("AWS_EC2_METADATA_DISABLED")
        .map(|v| matches!(v.to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
        .unwrap_or(false);
    if !imds_disabled {
        let imds_opt_in = non_empty("LITEBUCKET_AWS_IMDS")
            .map(|v| matches!(v.to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
            .unwrap_or(false);
        let explicit_ep = non_empty("AWS_EC2_METADATA_SERVICE_ENDPOINT");
        if imds_opt_in || explicit_ep.is_some() {
            let base_url = explicit_ep
                .unwrap_or_else(|| IMDS_DEFAULT_BASE_URL.to_string())
                .trim_end_matches('/')
                .to_string();
            let src = DynamicCredentialSource::ImdsV2 { base_url };
            src.validate()?;
            return Ok(Some(src));
        }
    }

    Ok(None)
}

fn shared_imds_blocking_client() -> Result<&'static reqwest::blocking::Client, S3Error> {
    // The client runs on a thread of its own, which a forked child does not have.
    static CLIENT: PerProcess<std::sync::OnceLock<reqwest::blocking::Client>> = PerProcess::new();
    let client = CLIENT.get_or_init(Default::default);
    if let Some(c) = client.get() {
        return Ok(c);
    }
    let build = || {
        reqwest::blocking::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(2))
            .timeout(Duration::from_secs(5))
            .build()
    };
    let built = if tokio::runtime::Handle::try_current().is_ok() {
        std::thread::spawn(build)
            .join()
            .map_err(|_| S3Error::Config("IMDS HTTP client builder thread panicked".into()))??
    } else {
        build()?
    };
    Ok(client.get_or_init(|| built))
}

enum ProviderMode {
    Static(AwsCredentials),
    Dynamic(Arc<Dynamic>),
}

struct Dynamic {
    source: Arc<DynamicCredentialSource>,
    cache: RwLock<Option<AwsCredentials>>,
    refresh: Mutex<Refresh>,
    fetch_ended: Condvar,
    refresh_margin_secs: i64,
    refresh_pause: Duration,
    refresh_count: AtomicU64,
}

/// The running fetch and the outcome of the last one. Never locked while a fetch runs.
#[derive(Default)]
struct Refresh {
    /// Fetches started so far.
    started: u64,
    /// The process whose fetch is running. A forked child copies this but not the thread that
    /// would clear it, so it only counts in the process that set it.
    running_in: Option<u32>,
    last: Option<Ended>,
}

struct Ended {
    at: Instant,
    failure: Option<Failure>,
}

/// Why a fetch failed, for the callers that waited for it and for the log.
#[derive(Clone)]
struct Failure {
    why: String,
    retryable: bool,
}

impl Refresh {
    fn is_running(&self) -> bool {
        self.running_in == Some(std::process::id())
    }

    fn ended_within(&self, pause: Duration) -> Option<&Ended> {
        self.last.as_ref().filter(|last| last.at.elapsed() < pause)
    }
}

impl Failure {
    /// Leaves out what the endpoint sent, which can hold a secret, and its URL, which can hold the
    /// id that ECS hands out credentials for.
    fn new(err: &S3Error) -> Self {
        let why = match err {
            S3Error::Http(e) if e.is_timeout() => "the credential endpoint timed out",
            S3Error::Http(e) if e.is_connect() => "cannot connect to the credential endpoint",
            S3Error::Http(_) => "the request to the credential endpoint failed",
            // Our own words come before the first ": ", the endpoint's after it.
            S3Error::Config(msg) => msg.split(": ").next().unwrap_or_default(),
            _ => "credential fetch failed",
        };
        Self { why: why.to_string(), retryable: err.is_retryable() }
    }
}

impl From<Failure> for S3Error {
    fn from(f: Failure) -> Self {
        if f.retryable {
            // The caller that fetched got a `reqwest::Error`, which cannot be cloned. This is
            // retried the same way.
            S3Error::Status { status: 503, key: "credential endpoint".into(), body: f.why }
        } else {
            S3Error::Config(f.why)
        }
    }
}

/// A fetch in progress. Others wait for it to end, so dropping it ends it too, as a failure: the
/// fetch panicked, or its thread could not start.
struct Fetch {
    /// Weak, so that a hanging background fetch doesn't keep the secrets of a dropped provider.
    provider: Weak<Dynamic>,
    failure: Option<Failure>,
}

impl Fetch {
    /// `background` means that the cached credentials still work, so an older answer (a stale
    /// metadata service) must not replace them.
    fn end(mut self, result: &Result<AwsCredentials, S3Error>, background: bool) {
        self.failure = result.as_ref().err().map(Failure::new);
        let (Some(provider), Ok(fresh)) = (self.provider.upgrade(), result) else {
            return;
        };
        let mut cache = provider.cache.write().unwrap_or_else(|e| e.into_inner());
        let cached_until = cache.as_ref().and_then(|c| c.expires_at);
        let older = fresh.expires_at.is_some() && fresh.expires_at < cached_until;
        if !(background && older) {
            *cache = Some(fresh.clone());
        }
        drop(cache);
        provider.refresh_count.fetch_add(1, Ordering::Relaxed);
    }
}

impl Drop for Fetch {
    fn drop(&mut self) {
        let Some(provider) = self.provider.upgrade() else {
            return;
        };
        let mut refresh = provider.lock_refresh();
        refresh.running_in = None;
        refresh.last = Some(Ended { at: Instant::now(), failure: self.failure.take() });
        drop(refresh);
        provider.fetch_ended.notify_all();
    }
}

impl Dynamic {
    fn lock_refresh(&self) -> MutexGuard<'_, Refresh> {
        self.refresh.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Cached credentials for which `usable` holds.
    fn cached(&self, usable: impl FnOnce(&AwsCredentials) -> bool) -> Option<AwsCredentials> {
        let cache = self.cache.read().unwrap_or_else(|e| e.into_inner());
        cache.as_ref().filter(|c| usable(c)).cloned()
    }

    fn start_fetch(self: &Arc<Self>, refresh: &mut Refresh) -> Fetch {
        refresh.started += 1;
        refresh.running_in = Some(std::process::id());
        Fetch {
            provider: Arc::downgrade(self),
            failure: Some(Failure { why: "credential fetch did not finish".into(), retryable: false }),
        }
    }

    /// Credentials that need no waiting. Refreshes them in the background if they expire soon.
    fn ready(self: &Arc<Self>) -> Option<AwsCredentials> {
        let now = Utc::now();
        if let Some(c) = self.cached(|c| c.is_valid_at(now, self.refresh_margin_secs)) {
            return Some(c);
        }
        let c = self.cached(|c| c.is_valid_at(now, 0))?;
        self.refresh_in_background();
        Some(c)
    }

    fn refresh_in_background(self: &Arc<Self>) {
        let mut refresh = self.lock_refresh();
        if refresh.is_running() || refresh.ended_within(self.refresh_pause).is_some() {
            return;
        }
        let fetch = self.start_fetch(&mut refresh);
        drop(refresh);
        let source = Arc::clone(&self.source);
        // A thread for this one attempt: a long-lived one would be missing in a forked child. If it
        // can't start, dropping `fetch` ends the attempt and a request after the pause tries again.
        let spawned = std::thread::Builder::new().name("litebucket-creds".into()).spawn(move || {
            let result = fetch_credentials(&source);
            if let Err(e) = &result {
                let why = Failure::new(e).why;
                tracing::warn!(why, "credential refresh failed; the current ones are used until they expire");
            }
            fetch.end(&result, true);
        });
        if let Err(error) = spawned {
            tracing::warn!(%error, "cannot start a thread to refresh credentials");
        }
    }

    /// Waits for a fetch by another caller, or makes one, until `usable` finds credentials.
    fn wait_or_fetch(
        self: &Arc<Self>,
        usable: impl Fn(&Refresh) -> Option<AwsCredentials>,
    ) -> Result<AwsCredentials, S3Error> {
        let mut refresh = self.lock_refresh();
        let asked_at = refresh.started;
        loop {
            if let Some(c) = usable(&refresh) {
                return Ok(c);
            }
            if refresh.is_running() {
                refresh = self.fetch_ended.wait(refresh).unwrap_or_else(|e| e.into_inner());
                continue;
            }
            // A failure is shared only if that fetch began after this call.
            let failure = refresh.last.as_ref().and_then(|last| last.failure.clone());
            match failure {
                Some(f) if refresh.started > asked_at => return Err(f.into()),
                _ => break,
            }
        }
        let fetch = self.start_fetch(&mut refresh);
        drop(refresh);
        let result = fetch_credentials(&self.source);
        fetch.end(&result, false);
        result
    }

    fn get(self: &Arc<Self>) -> Result<AwsCredentials, S3Error> {
        if let Some(c) = self.ready() {
            return Ok(c);
        }
        self.wait_or_fetch(|refresh| {
            // Expired by our clock, yet just handed out: our clock is off or the endpoint is behind.
            // S3 decides, instead of every request fetching the same credentials again.
            let just_fetched =
                refresh.ended_within(self.refresh_pause).is_some_and(|last| last.failure.is_none());
            let mut cache = self.cache.write().unwrap_or_else(|e| e.into_inner());
            // Expired secrets have no use, so don't keep them for as long as the endpoint is down.
            drop(cache.take_if(|c| !just_fetched && !c.is_valid_at(Utc::now(), 0)));
            cache.clone()
        })
    }

    /// S3 rejected the cached credentials, so only a fetch that began after this call, or one that
    /// brought different ones, will do.
    fn force(self: &Arc<Self>) -> Result<AwsCredentials, S3Error> {
        let asked_at = self.lock_refresh().started;
        let rejected = self.cached(|_| true).map(|c| c.access_key.clone());
        self.wait_or_fetch(|refresh| {
            let fetched_since = !refresh.is_running()
                && refresh.started > asked_at
                && refresh.last.as_ref().is_some_and(|last| last.failure.is_none());
            self.cached(|c| fetched_since || Some(&c.access_key) != rejected.as_ref())
        })
    }
}

/// Thread-safe, zero-bloat AWS credential provider shared across [`crate::S3Client`] and
/// [`crate::BlockingS3Client`].
#[derive(Clone)]
pub struct CredentialProvider {
    inner: Arc<ProviderMode>,
}

impl CredentialProvider {
    /// Static credentials (zero locks, zero network calls).
    pub fn static_creds(
        access_key: String,
        secret_key: String,
        session_token: Option<String>,
    ) -> Self {
        Self {
            inner: Arc::new(ProviderMode::Static(AwsCredentials {
                access_key,
                secret_key,
                session_token,
                expires_at: None,
            })),
        }
    }

    /// Dynamic IAM credential provider that refreshes in the background from 5 minutes before expiry.
    pub fn dynamic(source: DynamicCredentialSource) -> Result<Self, S3Error> {
        Self::dynamic_with_margin(source, DEFAULT_REFRESH_MARGIN_SECS)
    }

    /// Dynamic IAM credential provider with a custom refresh margin (seconds before expiry).
    pub fn dynamic_with_margin(
        source: DynamicCredentialSource,
        refresh_margin_secs: i64,
    ) -> Result<Self, S3Error> {
        source.validate()?;
        Ok(Self {
            inner: Arc::new(ProviderMode::Dynamic(Arc::new(Dynamic {
                source: Arc::new(source),
                cache: RwLock::new(None),
                refresh: Mutex::default(),
                fetch_ended: Condvar::new(),
                refresh_margin_secs: refresh_margin_secs.max(0),
                refresh_pause: REFRESH_PAUSE,
                refresh_count: AtomicU64::new(0),
            }))),
        })
    }

    /// Construct from an [`crate::S3Config`]: returns a dynamic provider when `access_key` carries
    /// [`DYNAMIC_IAM_ACCESS_KEY_SENTINEL`], otherwise a static provider.
    pub fn from_s3_config(cfg: &crate::S3Config) -> Result<Self, S3Error> {
        if cfg.access_key == DYNAMIC_IAM_ACCESS_KEY_SENTINEL {
            let source: DynamicCredentialSource = serde_json::from_str(&cfg.secret_key)
                .map_err(|e| S3Error::Config(format!("invalid dynamic IAM descriptor: {e}")))?;
            Self::dynamic(source)
        } else {
            Ok(Self::static_creds(
                cfg.access_key.clone(),
                cfg.secret_key.clone(),
                cfg.session_token.clone(),
            ))
        }
    }

    /// True if backed by a dynamic rotating IAM source (ECS / EKS IRSA / EC2 IMDSv2).
    pub fn is_dynamic(&self) -> bool {
        matches!(*self.inner, ProviderMode::Dynamic(_))
    }

    /// Number of dynamic credential fetches performed by this provider (observability/tests).
    pub fn refresh_count(&self) -> u64 {
        match &*self.inner {
            ProviderMode::Static(_) => 0,
            ProviderMode::Dynamic(d) => d.refresh_count.load(Ordering::Relaxed),
        }
    }

    /// Return valid credentials. Waits only when there are none or they have expired; ones that
    /// expire soon are returned at once and refreshed in the background.
    pub fn get_blocking(&self) -> Result<AwsCredentials, S3Error> {
        match &*self.inner {
            ProviderMode::Static(c) => Ok(c.clone()),
            ProviderMode::Dynamic(d) => d.get(),
        }
    }

    /// Force an immediate credential refresh (e.g. after S3 returns `403 ExpiredToken`).
    /// No-op for static credentials.
    pub fn force_refresh_blocking(&self) -> Result<AwsCredentials, S3Error> {
        match &*self.inner {
            ProviderMode::Static(c) => Ok(c.clone()),
            ProviderMode::Dynamic(d) => d.force(),
        }
    }

    /// Async wrapper safe to call inside Tokio runtimes without blocking worker threads.
    pub async fn get_async(&self) -> Result<AwsCredentials, S3Error> {
        match &*self.inner {
            ProviderMode::Static(c) => Ok(c.clone()),
            ProviderMode::Dynamic(d) => {
                // Avoids `spawn_blocking` on 99.99% of S3 requests!
                if let Some(c) = d.ready() {
                    return Ok(c);
                }
                let me = self.clone();
                tokio::task::spawn_blocking(move || me.get_blocking())
                    .await
                    .map_err(|e| S3Error::Config(format!("credential refresh join error: {e}")))?
            }
        }
    }

    /// Async wrapper for [`Self::force_refresh_blocking`].
    pub async fn force_refresh_async(&self) -> Result<AwsCredentials, S3Error> {
        if !self.is_dynamic() {
            return self.get_blocking();
        }
        let me = self.clone();
        tokio::task::spawn_blocking(move || me.force_refresh_blocking())
            .await
            .map_err(|e| S3Error::Config(format!("credential refresh join error: {e}")))?
    }
}

/// True when an S3 error is a `403` caused by an expired or rotated temporary STS token.
pub fn is_expired_token_error(err: &S3Error) -> bool {
    match err {
        S3Error::Status {
            status: 400 | 403,
            body,
            ..
        } => {
            body.contains("ExpiredToken")
                || body.contains("InvalidToken")
                || body.contains("TokenRefreshRequired")
        }
        _ => false,
    }
}

fn fetch_credentials(source: &DynamicCredentialSource) -> Result<AwsCredentials, S3Error> {
    let http = shared_imds_blocking_client()?;
    let mut last_err = None;
    for attempt in 0..3u32 {
        match fetch_credentials_once(http, source) {
            Ok(creds) => return Ok(creds),
            Err(e) if attempt < 2 => {
                last_err = Some(e);
                std::thread::sleep(Duration::from_millis(50u64 << attempt));
            }
            Err(e) => return Err(e),
        }
    }
    Err(last_err.unwrap_or_else(|| S3Error::Config("credential fetch failed".into())))
}

#[derive(Deserialize)]
struct EcsImdsJson {
    #[serde(rename = "AccessKeyId")]
    access_key_id: String,
    #[serde(rename = "SecretAccessKey")]
    secret_access_key: String,
    #[serde(rename = "Token")]
    token: Option<String>,
    #[serde(rename = "Expiration")]
    expiration: Option<String>,
}

fn parse_expiration(raw: Option<&str>) -> Option<DateTime<Utc>> {
    raw.and_then(|s| DateTime::parse_from_rfc3339(s.trim()).ok())
        .map(|dt| dt.with_timezone(&Utc))
}

fn fetch_credentials_once(
    http: &reqwest::blocking::Client,
    source: &DynamicCredentialSource,
) -> Result<AwsCredentials, S3Error> {
    match source {
        DynamicCredentialSource::EcsContainer {
            url,
            auth_token,
            auth_token_file,
        } => {
            let mut req = http.get(url);
            if let Some(tok_file) = auth_token_file {
                let raw = std::fs::read_to_string(tok_file).map_err(|e| {
                    S3Error::Config(format!(
                        "failed to read AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE: {e}"
                    ))
                })?;
                req = req.header("Authorization", raw.trim());
            } else if let Some(tok) = auth_token {
                req = req.header("Authorization", tok.trim());
            }
            let resp = req.send()?;
            let status = resp.status().as_u16();
            let body = resp.text().unwrap_or_default();
            if status != 200 {
                return Err(S3Error::Config(format!(
                    "ECS credential endpoint returned HTTP {status}: {body}"
                )));
            }
            let parsed: EcsImdsJson = serde_json::from_str(&body).map_err(|e| {
                S3Error::Config(format!("invalid JSON from ECS credential endpoint: {e}"))
            })?;
            build_checked_creds(
                parsed.access_key_id,
                parsed.secret_access_key,
                parsed.token,
                parse_expiration(parsed.expiration.as_deref()),
            )
        }
        DynamicCredentialSource::WebIdentity {
            role_arn,
            token_file,
            role_session_name,
            sts_endpoint,
            ..
        } => {
            let jwt = std::fs::read_to_string(token_file).map_err(|e| {
                S3Error::Config(format!(
                    "failed to read AWS_WEB_IDENTITY_TOKEN_FILE ({}): {e}",
                    token_file.display()
                ))
            })?;
            let jwt = jwt.trim();
            if jwt.is_empty() {
                return Err(S3Error::Config("AWS_WEB_IDENTITY_TOKEN_FILE is empty".into()));
            }
            let form_body = format!(
                "Action=AssumeRoleWithWebIdentity&Version=2011-06-15&RoleArn={}&RoleSessionName={}&WebIdentityToken={}",
                form_urlencode(role_arn),
                form_urlencode(role_session_name),
                form_urlencode(jwt),
            );
            let resp = http
                .post(sts_endpoint)
                .header("Content-Type", "application/x-www-form-urlencoded")
                .body(form_body)
                .send()?;
            let status = resp.status().as_u16();
            let body = resp.text().unwrap_or_default();
            if status != 200 {
                return Err(S3Error::Config(format!(
                    "STS AssumeRoleWithWebIdentity returned HTTP {status}: {body}"
                )));
            }
            parse_sts_web_identity_xml(&body)
        }
        DynamicCredentialSource::ImdsV2 { base_url } => {
            let token_url = format!("{base_url}/latest/api/token");
            let tok_resp = http
                .put(&token_url)
                .header("X-aws-ec2-metadata-token-ttl-seconds", "21600")
                .send()?;
            let tok_status = tok_resp.status().as_u16();
            let imds_token = tok_resp.text().unwrap_or_default();
            if tok_status != 200 || imds_token.trim().is_empty() {
                return Err(S3Error::Config(format!(
                    "EC2 IMDSv2 token request failed with HTTP {tok_status}"
                )));
            }
            let imds_token = imds_token.trim();
            let role_list_url = format!("{base_url}/latest/meta-data/iam/security-credentials/");
            let role_resp = http
                .get(&role_list_url)
                .header("X-aws-ec2-metadata-token", imds_token)
                .send()?;
            let role_status = role_resp.status().as_u16();
            let role_body = role_resp.text().unwrap_or_default();
            let role_name = role_body
                .lines()
                .map(str::trim)
                .find(|l| !l.is_empty())
                .ok_or_else(|| {
                    S3Error::Config(format!(
                        "EC2 IMDSv2 returned no IAM role (HTTP {role_status})"
                    ))
                })?;
            if role_status != 200
                || role_name.contains('/')
                || role_name.contains("..")
                || role_name.bytes().any(|b| b < 0x20)
            {
                return Err(S3Error::Config(format!(
                    "invalid IAM role from EC2 IMDSv2: {role_name:?} (HTTP {role_status})"
                )));
            }
            let creds_url =
                format!("{base_url}/latest/meta-data/iam/security-credentials/{role_name}");
            let creds_resp = http
                .get(&creds_url)
                .header("X-aws-ec2-metadata-token", imds_token)
                .send()?;
            let creds_status = creds_resp.status().as_u16();
            let creds_body = creds_resp.text().unwrap_or_default();
            if creds_status != 200 {
                return Err(S3Error::Config(format!(
                    "EC2 IMDSv2 credentials endpoint returned HTTP {creds_status}: {creds_body}"
                )));
            }
            let parsed: EcsImdsJson = serde_json::from_str(&creds_body).map_err(|e| {
                S3Error::Config(format!("invalid JSON from EC2 IMDSv2 credentials: {e}"))
            })?;
            build_checked_creds(
                parsed.access_key_id,
                parsed.secret_access_key,
                parsed.token,
                parse_expiration(parsed.expiration.as_deref()),
            )
        }
    }
}

fn build_checked_creds(
    access_key: String,
    secret_key: String,
    session_token: Option<String>,
    expires_at: Option<DateTime<Utc>>,
) -> Result<AwsCredentials, S3Error> {
    let ak = access_key.trim().to_string();
    let sk = secret_key.trim().to_string();
    let tok = session_token.and_then(|t| {
        let s = t.trim();
        if s.is_empty() {
            None
        } else {
            Some(s.to_string())
        }
    });
    if ak.is_empty() || sk.is_empty() {
        return Err(S3Error::Config(
            "dynamic IAM provider returned empty AccessKeyId or SecretAccessKey".into(),
        ));
    }
    if ak.bytes().any(|b| b == b'\r' || b == b'\n' || b == 0)
        || sk.bytes().any(|b| b == b'\r' || b == b'\n' || b == 0)
        || tok
            .as_deref()
            .map(|t| t.bytes().any(|b| b == b'\r' || b == b'\n' || b == 0))
            .unwrap_or(false)
    {
        return Err(S3Error::Config(
            "dynamic IAM credentials contain forbidden CR/LF/NUL characters".into(),
        ));
    }
    Ok(AwsCredentials {
        access_key: ak,
        secret_key: sk,
        session_token: tok,
        expires_at,
    })
}

fn form_urlencode(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char);
            }
            _ => {
                out.push_str(&format!("%{:02X}", b));
            }
        }
    }
    out
}

fn extract_xml_tag(xml: &str, tag: &str) -> Option<String> {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let start = xml.find(&open)? + open.len();
    let end = start + xml[start..].find(&close)?;
    let raw = xml[start..end].trim();
    Some(
        raw.replace("&amp;", "&")
            .replace("&lt;", "<")
            .replace("&gt;", ">")
            .replace("&quot;", "\"")
            .replace("&apos;", "'"),
    )
}

fn parse_sts_web_identity_xml(xml: &str) -> Result<AwsCredentials, S3Error> {
    let ak = extract_xml_tag(xml, "AccessKeyId")
        .ok_or_else(|| S3Error::Config("missing <AccessKeyId> in STS response".into()))?;
    let sk = extract_xml_tag(xml, "SecretAccessKey")
        .ok_or_else(|| S3Error::Config("missing <SecretAccessKey> in STS response".into()))?;
    let tok = extract_xml_tag(xml, "SessionToken");
    let exp = extract_xml_tag(xml, "Expiration");
    build_checked_creds(ak, sk, tok, parse_expiration(exp.as_deref()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::io::{Read, Write};
    use std::net::TcpListener;

    fn spawn_http_mock<F>(handler: F) -> String
    where
        F: Fn(&str, &str) -> (u16, String) + Send + Sync + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let handler = Arc::new(handler);
        std::thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let handler = Arc::clone(&handler);
                std::thread::spawn(move || {
                    let mut s = stream;
                    let _ = s.set_read_timeout(Some(Duration::from_secs(2)));
                    let mut buf = vec![0u8; 8192];
                    let n = s.read(&mut buf).unwrap_or(0);
                    if n == 0 {
                        return;
                    }
                    let req = String::from_utf8_lossy(&buf[..n]).to_string();
                    let first_line = req.lines().next().unwrap_or("");
                    let (status, body) = handler(first_line, &req);
                    let resp = format!(
                        "HTTP/1.1 {status} OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = s.write_all(resp.as_bytes());
                });
            }
        });
        format!("http://{addr}")
    }

    #[test]
    fn ecs_container_credentials_refresh_singleflight_and_rotate() {
        let calls = Arc::new(AtomicU64::new(0));
        let calls_c = Arc::clone(&calls);
        let base = spawn_http_mock(move |line, req| {
            assert!(line.starts_with("GET /v2/credentials "));
            assert!(
                req.to_ascii_lowercase()
                    .contains("authorization: ecs-secret-tok")
            );
            let n = calls_c.fetch_add(1, Ordering::SeqCst) + 1;
            // First call expires immediately (in 1s, inside 5s refresh margin on next force/check),
            // second call expires in 1 hour.
            let exp = if n == 1 {
                (Utc::now() + chrono::Duration::seconds(2)).to_rfc3339()
            } else {
                (Utc::now() + chrono::Duration::hours(1)).to_rfc3339()
            };
            (
                200,
                serde_json::json!({
                    "AccessKeyId": format!("ASIA_ECS_{n}"),
                    "SecretAccessKey": format!("SECRET_ECS_{n}"),
                    "Token": format!("TOK_ECS_{n}"),
                    "Expiration": exp
                })
                .to_string(),
            )
        });

        let src = DynamicCredentialSource::EcsContainer {
            url: format!("{base}/v2/credentials"),
            auth_token: Some("ecs-secret-tok".into()),
            auth_token_file: None,
        };
        let provider = CredentialProvider::dynamic_with_margin(src, 1).unwrap();

        // 16 concurrent threads hit cold provider -> singleflight must issue only 1 HTTP request!
        let results: Vec<String> = std::thread::scope(|s| {
            let handles: Vec<_> = (0..16)
                .map(|_| {
                    let p = provider.clone();
                    s.spawn(move || p.get_blocking().unwrap().access_key.clone())
                })
                .collect();
            handles.into_iter().map(|h| h.join().unwrap()).collect()
        });
        assert!(results.iter().all(|k| k == "ASIA_ECS_1"));
        assert_eq!(calls.load(Ordering::SeqCst), 1, "singleflight must prevent stampede");

        // Force refresh (e.g. ExpiredToken) rotates cleanly to generation 2!
        let rotated = provider.force_refresh_blocking().unwrap();
        assert_eq!(rotated.access_key, "ASIA_ECS_2");
        assert_eq!(rotated.session_token.as_deref(), Some("TOK_ECS_2"));
        assert_eq!(provider.refresh_count(), 2);
    }

    #[test]
    fn eks_irsa_web_identity_exchanges_jwt_and_parses_sts_xml() {
        let dir = std::env::temp_dir().join(format!("lb-irsa-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let jwt_path = dir.join("token");
        std::fs::write(&jwt_path, "eyJhbGciOiJSUzI1NiJ9.mock-jwt-payload.sig\n").unwrap();

        let base = spawn_http_mock(|line, req| {
            assert!(line.starts_with("POST / "));
            assert!(req.contains("Action=AssumeRoleWithWebIdentity"));
            assert!(req.contains("mock-jwt-payload"));
            let exp = (Utc::now() + chrono::Duration::hours(1)).to_rfc3339();
            let xml = format!(
                "<AssumeRoleWithWebIdentityResponse><AssumeRoleWithWebIdentityResult><Credentials><AccessKeyId>ASIA_IRSA_1</AccessKeyId><SecretAccessKey>SEC_IRSA_1</SecretAccessKey><SessionToken>TOK_IRSA_1</SessionToken><Expiration>{exp}</Expiration></Credentials></AssumeRoleWithWebIdentityResult></AssumeRoleWithWebIdentityResponse>"
            );
            (200, xml)
        });

        let mut env = HashMap::new();
        env.insert(
            "AWS_WEB_IDENTITY_TOKEN_FILE".to_string(),
            jwt_path.display().to_string(),
        );
        env.insert(
            "AWS_ROLE_ARN".to_string(),
            "arn:aws:iam::123456789012:role/litebucket-app".to_string(),
        );
        env.insert("AWS_STS_ENDPOINT_URL".to_string(), base);
        let src = detect_dynamic_source_from_lookup(&|k| env.get(k).cloned(), "us-east-1")
            .unwrap()
            .expect("expected WebIdentity source");
        let provider = CredentialProvider::dynamic(src).unwrap();
        let creds = provider.get_blocking().unwrap();
        assert_eq!(creds.access_key, "ASIA_IRSA_1");
        assert_eq!(creds.secret_key, "SEC_IRSA_1");
        assert_eq!(creds.session_token.as_deref(), Some("TOK_IRSA_1"));
        assert!(creds.expires_at.is_some());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn ec2_imdsv2_fetches_session_token_role_and_credentials() {
        let base = spawn_http_mock(|line, req| {
            if line.starts_with("PUT /latest/api/token ") {
                assert!(
                    req.to_ascii_lowercase()
                        .contains("x-aws-ec2-metadata-token-ttl-seconds: 21600")
                );
                (200, "imds-v2-session-token".to_string())
            } else if line.starts_with("GET /latest/meta-data/iam/security-credentials/ ") {
                assert!(
                    req.to_ascii_lowercase()
                        .contains("x-aws-ec2-metadata-token: imds-v2-session-token")
                );
                (200, "litebucket-ec2-role\n".to_string())
            } else if line
                .starts_with("GET /latest/meta-data/iam/security-credentials/litebucket-ec2-role ")
            {
                let exp = (Utc::now() + chrono::Duration::hours(2)).to_rfc3339();
                (
                    200,
                    serde_json::json!({
                        "AccessKeyId": "ASIA_IMDS_1",
                        "SecretAccessKey": "SEC_IMDS_1",
                        "Token": "TOK_IMDS_1",
                        "Expiration": exp
                    })
                    .to_string(),
                )
            } else {
                (404, "not found".to_string())
            }
        });

        let mut env = HashMap::new();
        env.insert("AWS_EC2_METADATA_SERVICE_ENDPOINT".to_string(), base);
        let src = detect_dynamic_source_from_lookup(&|k| env.get(k).cloned(), "us-east-1")
            .unwrap()
            .expect("expected ImdsV2 source");
        let provider = CredentialProvider::dynamic(src).unwrap();
        let creds = provider.get_blocking().unwrap();
        assert_eq!(creds.access_key, "ASIA_IMDS_1");
        assert_eq!(creds.session_token.as_deref(), Some("TOK_IMDS_1"));
    }

    #[test]
    fn ssrf_guards_reject_remote_plain_http_credential_endpoints() {
        let bad_ecs = DynamicCredentialSource::EcsContainer {
            url: "http://evil.example.com/creds".into(),
            auth_token: None,
            auth_token_file: None,
        };
        assert!(bad_ecs.validate().is_err());

        let bad_imds = DynamicCredentialSource::ImdsV2 {
            base_url: "http://10.0.0.5".into(),
        };
        assert!(bad_imds.validate().is_err());

        let bad_sts = DynamicCredentialSource::WebIdentity {
            role_arn: "arn:aws:iam::1:role/x".into(),
            token_file: PathBuf::from("/tmp/tok"),
            role_session_name: "s".into(),
            sts_endpoint: "http://169.254.169.254".into(),
            region: "us-east-1".into(),
        };
        assert!(bad_sts.validate().is_err());
    }

    /// The JSON of the `n`-th credentials, valid for `ttl_s` seconds from now.
    fn answer(n: u64, ttl_s: i64) -> (u16, String) {
        let exp = Utc::now() + chrono::Duration::seconds(ttl_s);
        let body = serde_json::json!({
            "AccessKeyId": format!("KEY_{n}"),
            "SecretAccessKey": format!("SECRET_{n}"),
            "Token": format!("TOKEN_{n}"),
            "Expiration": exp.to_rfc3339(),
        });
        (200, body.to_string())
    }

    /// A provider with the usual 300 s margin. `reply(n)` answers its `n`-th request, from 1.
    fn provider(
        pause: Duration,
        reply: impl Fn(u64) -> (u16, String) + Send + Sync + 'static,
    ) -> (CredentialProvider, Arc<AtomicU64>) {
        let requests = Arc::new(AtomicU64::new(0));
        let seen = Arc::clone(&requests);
        let url = spawn_http_mock(move |_, _| reply(seen.fetch_add(1, Ordering::SeqCst) + 1));
        let source =
            DynamicCredentialSource::EcsContainer { url, auth_token: None, auth_token_file: None };
        let mut provider = CredentialProvider::dynamic(source).unwrap();
        match Arc::get_mut(&mut provider.inner) {
            Some(ProviderMode::Dynamic(d)) => Arc::get_mut(d).unwrap().refresh_pause = pause,
            _ => unreachable!(),
        }
        (provider, requests)
    }

    fn dynamic(p: &CredentialProvider) -> &Arc<Dynamic> {
        match &*p.inner {
            ProviderMode::Dynamic(d) => d,
            ProviderMode::Static(_) => unreachable!(),
        }
    }

    const LONG: Duration = Duration::from_secs(600);

    fn key(p: &CredentialProvider) -> String {
        p.get_blocking().unwrap().access_key.clone()
    }

    fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
        let start = Instant::now();
        while !done() {
            assert!(start.elapsed() < Duration::from_secs(10), "timed out: {what}");
            std::thread::sleep(Duration::from_millis(2));
        }
    }

    /// 16 threads call `f` at once.
    fn sixteen<T: Send>(f: impl Fn() -> T + Sync) -> Vec<T> {
        let start = std::sync::Barrier::new(16);
        std::thread::scope(|s| {
            let threads: Vec<_> = (0..16)
                .map(|_| {
                    s.spawn(|| {
                        start.wait();
                        f()
                    })
                })
                .collect();
            threads.into_iter().map(|t| t.join().unwrap()).collect()
        })
    }

    #[test]
    fn a_failing_endpoint_fails_no_one_while_the_credentials_still_work() {
        let (p, requests) = provider(LONG, |n| match n {
            1 => answer(1, 60),
            _ => (500, "down".into()),
        });
        assert_eq!(key(&p), "KEY_1");
        dynamic(&p).lock_refresh().last = None;
        assert!(sixteen(|| key(&p)).iter().all(|k| k == "KEY_1"));
        wait_until("the attempt ends", || !dynamic(&p).lock_refresh().is_running());
        assert!(sixteen(|| key(&p)).iter().all(|k| k == "KEY_1"));
        assert_eq!(requests.load(Ordering::SeqCst), 1 + 3, "one attempt of three tries, then a pause");
    }

    #[test]
    fn a_hanging_endpoint_delays_no_one_while_the_credentials_still_work() {
        let (p, requests) = provider(Duration::ZERO, |n| {
            if n > 1 {
                std::thread::sleep(Duration::from_secs(3));
            }
            answer(n, 60)
        });
        assert_eq!(key(&p), "KEY_1");
        let start = Instant::now();
        assert!(sixteen(|| key(&p)).iter().all(|k| k == "KEY_1"));
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        assert_eq!(rt.block_on(p.get_async()).unwrap().access_key, "KEY_1");
        assert!(start.elapsed() < Duration::from_secs(1), "{:?}", start.elapsed());
        wait_until("the attempt reaches the endpoint", || requests.load(Ordering::SeqCst) == 2);

        // The provider is dropped while the attempt hangs. Its secrets must not wait for that.
        let cached = Arc::downgrade(dynamic(&p));
        drop(p);
        assert!(cached.upgrade().is_none());
    }

    #[test]
    fn new_credentials_replace_the_old_ones_in_the_background() {
        let (p, requests) = provider(Duration::ZERO, |n| answer(n, if n == 1 { 60 } else { 3600 }));
        assert_eq!(key(&p), "KEY_1");
        assert_eq!(key(&p), "KEY_1", "served while the refresh runs");
        wait_until("the new credentials arrive", || key(&p) == "KEY_2");
        sixteen(|| assert_eq!(key(&p), "KEY_2"));
        assert_eq!(requests.load(Ordering::SeqCst), 2);
        wait_until("it is counted", || p.refresh_count() == 2);
    }

    #[test]
    fn unchanged_credentials_are_asked_for_again_only_after_the_pause() {
        let (p, requests) = provider(LONG, |_| answer(1, 60));
        key(&p);
        sixteen(|| key(&p));
        assert_eq!(requests.load(Ordering::SeqCst), 1, "just fetched");
        dynamic(&p).lock_refresh().last = None; // the pause is over
        sixteen(|| key(&p));
        wait_until("one more attempt", || p.refresh_count() == 2);
        sixteen(|| key(&p));
        assert_eq!(requests.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn a_background_answer_that_expires_sooner_is_not_used() {
        let (p, _) = provider(Duration::ZERO, |n| answer(n, if n == 1 { 60 } else { -60 }));
        assert_eq!(key(&p), "KEY_1");
        key(&p);
        wait_until("the stale answer arrives", || p.refresh_count() >= 2);
        assert_eq!(key(&p), "KEY_1");
    }

    #[test]
    fn expired_credentials_are_fetched_by_one_caller_for_all() {
        let (p, requests) = provider(Duration::ZERO, |n| {
            std::thread::sleep(Duration::from_millis(200));
            answer(n, if n == 1 { 1 } else { 3600 })
        });
        assert_eq!(key(&p), "KEY_1");
        std::thread::sleep(Duration::from_millis(1100));
        assert!(sixteen(|| key(&p)).iter().all(|k| k == "KEY_2"));
        assert_eq!(requests.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn a_failure_after_expiry_is_shared_and_the_expired_secret_is_dropped() {
        let (p, requests) = provider(Duration::ZERO, |n| match n {
            1 => answer(1, 1),
            _ => {
                std::thread::sleep(Duration::from_millis(100));
                (500, "SECRET_IN_BODY".into())
            }
        });
        assert_eq!(key(&p), "KEY_1");
        std::thread::sleep(Duration::from_millis(1100));
        let errors = sixteen(|| p.get_blocking().unwrap_err().to_string());
        assert!(errors.iter().all(|e| e.contains("returned HTTP 500")), "{errors:?}");
        let shared = errors.iter().filter(|e| !e.contains("SECRET_IN_BODY")).count();
        assert!(shared >= 14, "{errors:?}");
        // Callers that came during the first attempt share a second one: 2 attempts, 3 tries each.
        assert!(requests.load(Ordering::SeqCst) <= 1 + 6);
        assert!(dynamic(&p).cached(|_| true).is_none());
    }

    #[test]
    fn callers_that_find_expired_credentials_wait_for_the_running_background_fetch() {
        let (p, requests) = provider(Duration::ZERO, |n| {
            if n == 2 {
                std::thread::sleep(Duration::from_secs(3));
            }
            answer(n, if n == 1 { 2 } else { 3600 })
        });
        assert_eq!(key(&p), "KEY_1");
        assert_eq!(key(&p), "KEY_1", "starts the refresh");
        std::thread::sleep(Duration::from_millis(2100));
        assert!(sixteen(|| key(&p)).iter().all(|k| k == "KEY_2"));
        assert_eq!(requests.load(Ordering::SeqCst), 2);
    }

    /// Our clock is ahead, or the metadata service hands out old credentials during an outage.
    #[test]
    fn credentials_that_arrive_expired_are_left_for_s3_to_judge() {
        let (p, requests) = provider(LONG, |n| answer(n, -60));
        assert!(sixteen(|| key(&p)).iter().all(|k| k == "KEY_1"));
        assert_eq!(requests.load(Ordering::SeqCst), 1);
        assert_eq!(p.force_refresh_blocking().unwrap().access_key, "KEY_2");
        assert_eq!(key(&p), "KEY_2");
        assert_eq!(requests.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn credentials_without_an_expiry_are_replaced_only_when_s3_rejects_them() {
        let (p, requests) = provider(Duration::ZERO, |n| {
            (200, format!(r#"{{"AccessKeyId":"KEY_{n}","SecretAccessKey":"S"}}"#))
        });
        assert!(sixteen(|| key(&p)).iter().all(|k| k == "KEY_1"));
        assert_eq!(requests.load(Ordering::SeqCst), 1);
        assert_eq!(p.force_refresh_blocking().unwrap().access_key, "KEY_2");
        assert_eq!(key(&p), "KEY_2");
    }

    #[test]
    fn requests_rejected_together_share_the_forced_refresh() {
        let (p, requests) = provider(Duration::ZERO, |n| {
            std::thread::sleep(Duration::from_millis(500));
            answer(if n < 3 { 1 } else { n }, 3600)
        });
        assert_eq!(key(&p), "KEY_1");
        // The endpoint has nothing new yet: a caller that came during the first fetch wants its own.
        assert!(sixteen(|| p.force_refresh_blocking().unwrap()).len() == 16);
        assert!(requests.load(Ordering::SeqCst) <= 1 + 2);
        let before = requests.load(Ordering::SeqCst);
        let keys = sixteen(|| p.force_refresh_blocking().unwrap().access_key.clone());
        assert!(keys.iter().all(|k| k != "KEY_1"), "{keys:?}");
        assert_eq!(requests.load(Ordering::SeqCst), before + 1);
    }

    #[test]
    fn a_fetch_that_never_ran_or_belongs_to_the_parent_process_blocks_no_one() {
        let (p, requests) = provider(Duration::ZERO, |n| answer(n, 3600));
        // The thread could not start, or panicked.
        let fetch = dynamic(&p).start_fetch(&mut dynamic(&p).lock_refresh());
        drop(fetch);
        assert_eq!(key(&p), "KEY_1");
        // A fork while the parent was fetching: the child has the mark but not the thread.
        dynamic(&p).lock_refresh().running_in = Some(std::process::id() + 1);
        *dynamic(&p).cache.write().unwrap() = None;
        assert_eq!(key(&p), "KEY_2");
        assert_eq!(requests.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn a_logged_failure_never_holds_what_the_endpoint_sent() {
        for reply in [
            (500, "SECRET".to_string()),
            (201, answer(1, 60).1),
            (200, "\"SECRET\"".to_string()),
            (200, r#"{"AccessKeyId":"SECRET","SecretAccessKey":["SECRET"]}"#.to_string()),
            (200, r#"{"AccessKeyId":"SECRET","SecretAccessKey":""}"#.to_string()),
        ] {
            let (p, _) = provider(Duration::ZERO, move |_| reply.clone());
            let why = Failure::new(&p.get_blocking().unwrap_err()).why;
            assert!(!why.is_empty() && !why.contains("SECRET"), "{why}");
        }
        let source = DynamicCredentialSource::EcsContainer {
            url: "http://127.0.0.1:1/v2/credentials/TASK_ID".into(),
            auth_token: None,
            auth_token_file: None,
        };
        let refused = CredentialProvider::dynamic(source).unwrap().get_blocking().unwrap_err();
        assert!(refused.is_retryable());
        let shared = S3Error::from(Failure::new(&refused));
        assert!(shared.is_retryable(), "{shared}");
        assert!(!shared.to_string().contains("TASK_ID"), "{shared}");
    }

    /// The whole path, through both clients: a request near expiry, and one that S3 answers with
    /// `403 ExpiredToken` because our clock is behind.
    #[test]
    fn both_clients_read_through_a_dead_endpoint_and_recover_from_expired_token() {
        let s3 = spawn_http_mock(|_, req| {
            if req.contains("TOKEN_2") {
                (403, "<Error><Code>ExpiredToken</Code></Error>".into())
            } else {
                (200, "body".into())
            }
        });
        let mut config = crate::S3Config::local_dev();
        config.endpoint = s3;
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        for blocking in [true, false] {
            let (p, requests) = provider(Duration::ZERO, |n| match n {
                1 => answer(1, 60),
                2..=4 => (500, "down".into()),
                5 => answer(2, 3600),
                _ => answer(3, 3600),
            });
            let read = || {
                if blocking {
                    let c = crate::BlockingS3Client::with_credential_provider(config.clone(), p.clone());
                    c.unwrap().get_object("k").map(|o| o.body)
                } else {
                    let c = crate::S3Client::with_credential_provider(config.clone(), p.clone());
                    rt.block_on(async { c.unwrap().get_object("k").await.map(|o| o.body) })
                }
            };
            while p.refresh_count() < 2 {
                assert_eq!(&read().unwrap()[..], b"body");
            }
            assert_eq!(&read().unwrap()[..], b"body", "recovers from ExpiredToken");
            assert_eq!(key(&p), "KEY_3");
            assert_eq!(requests.load(Ordering::SeqCst), 6);
        }
    }
}
