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
//! Refreshes credentials singleflight 5 minutes before expiry (and immediately on `403 ExpiredToken`).

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock, TryLockError};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::answer;
use crate::client::S3Error;
use crate::fork::PerProcess;
use crate::settings::yes_or_no;

/// Sentinel `access_key` stored in [`crate::S3Config`] when credentials are resolved dynamically
/// from AWS IAM (ECS / EKS IRSA / EC2 IMDSv2) instead of static env vars.
pub const DYNAMIC_IAM_ACCESS_KEY_SENTINEL: &str = "__litebucket_aws_iam_dynamic__";

const DEFAULT_REFRESH_MARGIN_SECS: i64 = 300;
/// After a failed refresh, credentials that are still valid are used this long before the next try.
const REFRESH_RETRY_AFTER: Duration = Duration::from_secs(10);
/// Somebody has just tried in vain to fetch new ones, which can take 15 s and more. So long, whoever has little time hears that at once.
const JUST_FAILED: Duration = Duration::from_secs(3);

fn nobody_could_fetch_any() -> S3Error {
    S3Error::TooSlow("the AWS credentials have run out, and nobody could fetch new ones just now".into())
}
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

impl AwsCredentials {
    /// What no answer may bring back into an error. The secret key isn't sent, but it costs nothing to look for it, too.
    pub(crate) fn sent(&self) -> [&str; 3] {
        [&self.access_key, &self.secret_key, self.session_token.as_deref().unwrap_or_default()]
    }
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
            "credential URL must start with http:// or https://, got {:?}",
            answer::address(url)
        )));
    };
    let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
    if authority.is_empty() || authority.contains('@') {
        return Err(S3Error::Config(format!(
            "invalid authority in credential URL {:?}",
            answer::address(url)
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
            "missing host in credential URL {:?}",
            answer::address(url)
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
        let imds_opt_in = non_empty("LITEBUCKET_AWS_IMDS").and_then(|v| yes_or_no(&v)).unwrap_or(false);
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
            .proxy(crate::clients::proxy())
            .dns_resolver(Arc::new(crate::threads::Names))
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(2))
            .timeout(Duration::from_secs(5))
            .build()
    };
    let built = if tokio::runtime::Handle::try_current().is_ok() {
        std::thread::Builder::new()
            .spawn(build)
            .map_err(|e| S3Error::Config(format!("the system gives no thread for the IMDS HTTP client: {e}")))?
            .join()
            .map_err(|_| S3Error::Config("IMDS HTTP client builder thread panicked".into()))??
    } else {
        build()?
    };
    Ok(client.get_or_init(|| built))
}

enum ProviderMode {
    Static(AwsCredentials),
    Dynamic {
        source: DynamicCredentialSource,
        cache: RwLock<Option<AwsCredentials>>,
        /// Held while refreshing. When the last attempt failed, if it did.
        refresh_lock: Mutex<Option<Instant>>,
        refresh_margin_secs: i64,
        refresh_count: AtomicU64,
    },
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

    /// Dynamic IAM credential provider with singleflight refresh 5 minutes before expiry.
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
            inner: Arc::new(ProviderMode::Dynamic {
                source,
                cache: RwLock::new(None),
                refresh_lock: Mutex::new(None),
                refresh_margin_secs: refresh_margin_secs.max(0),
                refresh_count: AtomicU64::new(0),
            }),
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
        matches!(*self.inner, ProviderMode::Dynamic { .. })
    }

    /// Number of dynamic credential fetches performed by this provider (observability/tests).
    pub fn refresh_count(&self) -> u64 {
        match &*self.inner {
            ProviderMode::Static(_) => 0,
            ProviderMode::Dynamic { refresh_count, .. } => refresh_count.load(Ordering::Relaxed),
        }
    }

    /// Return currently valid credentials, refreshing singleflight if missing or near expiry.
    ///
    /// Near expiry the old ones still work. So a refresh that fails is no error yet, and only the caller
    /// that refreshes waits for it.
    pub fn get_blocking(&self) -> Result<AwsCredentials, S3Error> {
        match &*self.inner {
            ProviderMode::Static(c) => Ok(c.clone()),
            ProviderMode::Dynamic {
                source,
                cache,
                refresh_lock,
                refresh_margin_secs,
                refresh_count,
            } => {
                let (now, began) = (Utc::now(), Instant::now());
                if let Some(c) = cache.read().unwrap_or_else(|e| e.into_inner()).as_ref()
                    && c.is_valid_at(now, *refresh_margin_secs)
                {
                    return Ok(c.clone());
                }
                let cached = || cache.read().unwrap_or_else(|e| e.into_inner()).clone();
                let still_valid = || cached().filter(|c| c.is_valid_at(Utc::now(), 0));
                let mut last_failure = match refresh_lock.try_lock() {
                    Ok(guard) => guard,
                    Err(TryLockError::Poisoned(e)) => e.into_inner(),
                    Err(TryLockError::WouldBlock) => match still_valid() {
                        Some(c) => return Ok(c),
                        None => refresh_lock.lock().unwrap_or_else(|e| e.into_inner()),
                    },
                };
                if let Some(c) = cached()
                    && c.is_valid_at(Utc::now(), *refresh_margin_secs)
                {
                    return Ok(c);
                }
                if last_failure.is_some_and(|at| at.elapsed() < REFRESH_RETRY_AFTER)
                    && let Some(c) = still_valid()
                {
                    return Ok(c);
                }
                // While we waited for our turn. Otherwise, each one who waits would try it for as long.
                if last_failure.is_some_and(|at| at >= began) {
                    return Err(nobody_could_fetch_any());
                }
                let fetched =
                    shared_imds_blocking_client().and_then(|http| fetch_credentials_with_retries(http, source));
                let fresh = match fetched {
                    Ok(fresh) => fresh,
                    Err(e) => {
                        *last_failure = Some(Instant::now());
                        let Some(c) = still_valid() else { return Err(e) };
                        tracing::warn!(error = %e, expires_at = ?c.expires_at, "could not refresh the AWS credentials; the old ones still work");
                        return Ok(c);
                    }
                };
                *last_failure = None;
                refresh_count.fetch_add(1, Ordering::Relaxed);
                *cache.write().unwrap_or_else(|e| e.into_inner()) = Some(fresh.clone());
                Ok(fresh)
            }
        }
    }

    /// For whoever has little time: `get_blocking`, or `force_refresh_blocking` if the bucket has `refused` the ones that are there. An error at once if somebody has
    /// just tried in vain to fetch any.
    pub(crate) fn get_in_time(&self, refused: bool) -> Result<AwsCredentials, S3Error> {
        if let ProviderMode::Dynamic { cache, refresh_lock, .. } = &*self.inner {
            let still_valid = || cache.read().unwrap_or_else(|e| e.into_inner()).as_ref().is_some_and(|c| c.is_valid_at(Utc::now(), 0));
            let last_failure = match refresh_lock.try_lock() {
                Ok(last) => *last,
                Err(TryLockError::Poisoned(e)) => *e.into_inner(),
                Err(TryLockError::WouldBlock) => None,
            };
            if last_failure.is_some_and(|at| at.elapsed() < JUST_FAILED) && (refused || !still_valid()) {
                return Err(nobody_could_fetch_any());
            }
        }
        if refused { self.force_refresh_blocking() } else { self.get_blocking() }
    }

    /// Force an immediate credential refresh (e.g. after S3 returns `403 ExpiredToken`).
    /// No-op for static credentials.
    pub fn force_refresh_blocking(&self) -> Result<AwsCredentials, S3Error> {
        match &*self.inner {
            ProviderMode::Static(c) => Ok(c.clone()),
            ProviderMode::Dynamic {
                source,
                cache,
                refresh_lock,
                refresh_count,
                ..
            } => {
                let began = Instant::now();
                let mut last_failure = refresh_lock.lock().unwrap_or_else(|e| e.into_inner());
                if last_failure.is_some_and(|at| at >= began) {
                    return Err(nobody_could_fetch_any());
                }
                let http = shared_imds_blocking_client()?;
                let fresh = fetch_credentials_with_retries(http, source).inspect_err(|_| *last_failure = Some(Instant::now()))?;
                *last_failure = None;
                refresh_count.fetch_add(1, Ordering::Relaxed);
                *cache.write().unwrap_or_else(|e| e.into_inner()) = Some(fresh.clone());
                Ok(fresh)
            }
        }
    }

    /// Async wrapper safe to call inside Tokio runtimes without blocking worker threads.
    pub async fn get_async(&self) -> Result<AwsCredentials, S3Error> {
        match &*self.inner {
            ProviderMode::Static(c) => Ok(c.clone()),
            ProviderMode::Dynamic {
                cache,
                refresh_margin_secs,
                ..
            } => {
                // Fast lock-free read check avoids `spawn_blocking` on 99.99% of S3 requests!
                let now = Utc::now();
                if let Some(c) = cache.read().unwrap_or_else(|e| e.into_inner()).as_ref()
                    && c.is_valid_at(now, *refresh_margin_secs)
                {
                    return Ok(c.clone());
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

fn fetch_credentials_with_retries(
    http: &reqwest::blocking::Client,
    source: &DynamicCredentialSource,
) -> Result<AwsCredentials, S3Error> {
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
            let raw = match auth_token_file {
                Some(tok_file) => Some(std::fs::read_to_string(tok_file).map_err(|e| {
                    S3Error::Config(format!(
                        "failed to read AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE: {e}"
                    ))
                })?),
                None => auth_token.clone(),
            };
            let tok = raw.as_deref().map(str::trim);
            if let Some(tok) = tok {
                req = req.header("Authorization", tok);
            }
            let resp = req.send()?;
            let status = resp.status().as_u16();
            let body = resp.text().unwrap_or_default();
            if status != 200 {
                return Err(S3Error::Config(format!(
                    "ECS credential endpoint returned HTTP {status}: {}",
                    answer::short(&body, &[tok.unwrap_or_default()])
                )));
            }
            let parsed: EcsImdsJson = serde_json::from_str(&body).map_err(|e| {
                S3Error::Config(format!("invalid JSON from ECS credential endpoint: {}", answer::json(&e)))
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
                    "STS AssumeRoleWithWebIdentity returned HTTP {status}: {}",
                    answer::short(&body, &[jwt])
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
                    "EC2 IMDSv2 credentials endpoint returned HTTP {creds_status}: {}",
                    answer::short(&creds_body, &[imds_token])
                )));
            }
            let parsed: EcsImdsJson = serde_json::from_str(&creds_body).map_err(|e| {
                S3Error::Config(format!("invalid JSON from EC2 IMDSv2 credentials: {}", answer::json(&e)))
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

    fn ecs(url: String) -> CredentialProvider {
        let source = DynamicCredentialSource::EcsContainer { url, auth_token: None, auth_token_file: None };
        CredentialProvider::dynamic(source).unwrap()
    }

    fn answer(n: u64, valid_for_secs: i64) -> (u16, String) {
        let expiration = (Utc::now() + chrono::Duration::seconds(valid_for_secs)).to_rfc3339();
        let body = serde_json::json!({
            "AccessKeyId": format!("ASIA_{n}"), "SecretAccessKey": "s", "Token": "t", "Expiration": expiration
        });
        (200, body.to_string())
    }

    /// The first answer is valid for another minute, inside the five minutes in which it gets refreshed.
    /// After that the endpoint is down.
    #[test]
    fn a_failed_refresh_is_no_error_while_the_old_credentials_work() {
        let calls = Arc::new(AtomicU64::new(0));
        let counted = Arc::clone(&calls);
        let base = spawn_http_mock(move |_, _| match counted.fetch_add(1, Ordering::SeqCst) {
            0 => answer(1, 60),
            _ => (500, "down".into()),
        });
        let provider = ecs(format!("{base}/creds"));
        for i in 0..20 {
            let got = provider.get_blocking().unwrap_or_else(|e| panic!("call {i}: {e}"));
            assert_eq!(got.access_key, "ASIA_1");
        }
        assert!(calls.load(Ordering::SeqCst) < 10, "every request asked again");
    }

    #[test]
    fn a_failed_refresh_is_an_error_once_they_have_expired() {
        let calls = AtomicU64::new(0);
        let base = spawn_http_mock(move |_, _| match calls.fetch_add(1, Ordering::SeqCst) {
            0 => answer(1, 1),
            _ => (500, "down".into()),
        });
        let provider = ecs(format!("{base}/creds"));
        assert_eq!(provider.get_blocking().unwrap().access_key, "ASIA_1");
        std::thread::sleep(Duration::from_millis(1_200));
        assert!(provider.get_blocking().is_err());
    }

    #[test]
    fn others_do_not_wait_for_a_refresh() {
        let calls = AtomicU64::new(0);
        let base = spawn_http_mock(move |_, _| match calls.fetch_add(1, Ordering::SeqCst) {
            0 => answer(1, 60),
            _ => {
                std::thread::sleep(Duration::from_millis(800));
                answer(2, 3_600)
            }
        });
        let provider = ecs(format!("{base}/creds"));
        assert_eq!(provider.get_blocking().unwrap().access_key, "ASIA_1");
        std::thread::scope(|s| {
            let refreshing = s.spawn(|| provider.get_blocking().unwrap());
            std::thread::sleep(Duration::from_millis(200));
            let started = Instant::now();
            assert_eq!(provider.get_blocking().unwrap().access_key, "ASIA_1");
            assert!(started.elapsed() < Duration::from_millis(300), "waited {:?}", started.elapsed());
            assert_eq!(refreshing.join().unwrap().access_key, "ASIA_2");
        });
        assert_eq!(provider.get_blocking().unwrap().access_key, "ASIA_2");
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

    /// An endpoint for keys, or a proxy before it, can repeat what it got.
    #[test]
    fn no_error_has_the_token_for_the_keys_in_it() {
        const TOKEN: &str = "made-up/TOKENforTHEkeys";
        let base = spawn_http_mock(|line, request| match line {
            line if line.starts_with("PUT ") => (200, TOKEN.into()),
            line if line.ends_with("security-credentials/ HTTP/1.1") => (200, "role".into()),
            _ => (403, format!("<html><pre>{request}</pre></html>")),
        });
        let file = std::env::temp_dir().join(format!("litebucket-token-{}", uuid::Uuid::new_v4()));
        std::fs::write(&file, TOKEN).unwrap();
        let of_a_container = |auth_token: Option<&str>, auth_token_file| DynamicCredentialSource::EcsContainer {
            url: format!("{base}/keys"),
            auth_token: auth_token.map(str::to_string),
            auth_token_file,
        };
        for source in [
            of_a_container(Some(TOKEN), None),
            of_a_container(None, Some(file.clone())),
            DynamicCredentialSource::ImdsV2 { base_url: base.clone() },
            DynamicCredentialSource::WebIdentity {
                role_arn: "arn:aws:iam::1:role/x".into(),
                token_file: file.clone(),
                role_session_name: "s".into(),
                sts_endpoint: base.clone(),
                region: "us-east-1".into(),
            },
        ] {
            let error = fetch_credentials_once(&reqwest::blocking::Client::new(), &source).unwrap_err().to_string();
            assert!(error.contains("HTTP 403") && error.contains("<html>"), "{error}");
            assert!(!error.contains("TOKENforTHEkeys"), "{error}");
        }
        std::fs::remove_file(file).unwrap();
        // The keys, but as a text instead of an object.
        let base = spawn_http_mock(|_, _| (200, serde_json::to_string(r#"{"SecretAccessKey": "SECRET"}"#).unwrap()));
        let source = DynamicCredentialSource::EcsContainer { url: format!("{base}/keys"), auth_token: None, auth_token_file: None };
        let error = fetch_credentials_once(&reqwest::blocking::Client::new(), &source).unwrap_err().to_string();
        assert!(error.contains("invalid JSON from ECS") && !error.contains("SECRET"), "{error}");
        for url in ["me:SECRET@host", "https://me:SECRET@host", "https://"] {
            let error = validate_ecs_credential_url(url).unwrap_err().to_string();
            assert!(error.contains("credential URL") && !error.contains("SECRET"), "{error}");
        }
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
}
