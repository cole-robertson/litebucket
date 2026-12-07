use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use chrono::Utc;
use reqwest::header::{AUTHORIZATION, ETAG, IF_MATCH, IF_NONE_MATCH, RANGE};
use serde::Serialize;
use thiserror::Error;

use crate::sigv4::{sign_request, uri_encode};

#[derive(Clone)]
pub struct S3Config {
    pub endpoint: String,
    pub bucket: String,
    pub region: String,
    pub access_key: String,
    pub secret_key: String,
    pub session_token: Option<String>,
    /// `true` uses `endpoint/{bucket}/{key}` (Cloudflare R2, RustFS, MinIO, Tigris).
    /// `false` uses virtual-hosted style `{bucket}.endpoint/{key}` (AWS S3).
    pub force_path_style: bool,
    pub connect_timeout_ms: u64,
    pub request_timeout_ms: u64,
    pub max_retries: u32,
}

impl Drop for S3Config {
    fn drop(&mut self) {
        fn wipe_string(s: &mut str) {
            // SAFETY: replacing bytes with 0x00 keeps UTF-8 validity and scrubs secret material.
            let bytes = unsafe { s.as_bytes_mut() };
            for b in bytes {
                unsafe { std::ptr::write_volatile(b, 0) };
            }
            std::sync::atomic::compiler_fence(Ordering::SeqCst);
        }
        wipe_string(&mut self.secret_key);
        if let Some(ref mut tok) = self.session_token {
            wipe_string(tok);
        }
    }
}

impl std::fmt::Debug for S3Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("S3Config")
            .field("endpoint", &self.endpoint)
            .field("bucket", &self.bucket)
            .field("region", &self.region)
            .field("access_key", &self.access_key)
            .field("secret_key", &"[REDACTED]")
            .field(
                "session_token",
                &self.session_token.as_ref().map(|_| "[REDACTED]"),
            )
            .field("force_path_style", &self.force_path_style)
            .field("connect_timeout_ms", &self.connect_timeout_ms)
            .field("request_timeout_ms", &self.request_timeout_ms)
            .field("max_retries", &self.max_retries)
            .finish()
    }
}

impl S3Config {
    /// Local development defaults (MinIO / RustFS on `http://127.0.0.1:59000`).
    /// Never used automatically in production unless `LITEBUCKET_DEV_DEFAULTS=1` is set.
    pub fn local_dev() -> Self {
        Self {
            endpoint: "http://127.0.0.1:59000".to_string(),
            bucket: "frontier".to_string(),
            region: "us-east-1".to_string(),
            access_key: "lsadmin".to_string(),
            secret_key: "lsadminsecret".to_string(),
            session_token: None,
            force_path_style: true,
            connect_timeout_ms: 5_000,
            request_timeout_ms: 30_000,
            max_retries: 3,
        }
    }

    fn first_non_empty_from<F>(get: &F, names: &[&'static str]) -> Option<(&'static str, String)>
    where
        F: Fn(&str) -> Option<String>,
    {
        for &name in names {
            if let Some(v) = get(name) {
                let trimmed = v.trim();
                if !trimmed.is_empty() {
                    return Some((name, trimmed.to_string()));
                }
            }
        }
        None
    }

    fn endpoint_host_lower(endpoint: &str) -> String {
        let rest = endpoint
            .strip_prefix("https://")
            .or_else(|| endpoint.strip_prefix("http://"))
            .unwrap_or(endpoint);
        let authority = rest.split('/').next().unwrap_or(rest);
        let host = authority.split(':').next().unwrap_or(authority);
        host.to_ascii_lowercase()
    }

    fn host_is_r2(host_lower: &str) -> bool {
        host_lower == "r2.cloudflarestorage.com"
            || host_lower.ends_with(".r2.cloudflarestorage.com")
            || host_lower == "laravel.cloud"
            || host_lower.ends_with(".laravel.cloud")
    }

    fn host_is_aws(host_lower: &str) -> bool {
        host_lower == "amazonaws.com" || host_lower.ends_with(".amazonaws.com")
    }

    /// Load S3 / Cloudflare R2 / Laravel Cloud Object Storage configuration from environment
    /// variables. Recognizes `LITEBUCKET_*`, `S3_*`, `LITESTREAM_*`, Laravel Cloud
    /// `FILESYSTEM_*`, and standard `AWS_*` variable names.
    ///
    /// **Credential isolation:** when dedicated `LITEBUCKET_ACCESS_KEY_ID`,
    /// `LITEBUCKET_SECRET_ACCESS_KEY`, or `LITEBUCKET_ENDPOINT` variables are set, LiteBucket
    /// does not bleed unrelated `AWS_SESSION_TOKEN`, `AWS_ENDPOINT_URL`, or `AWS_REGION` values
    /// from other AWS services (SES, Bedrock, user uploads) into the LiteBucket client.
    ///
    /// Fails fast with `S3Error::Config` when required settings (`endpoint`, `bucket`,
    /// `access_key`, `secret_key`) are missing — set `LITEBUCKET_DEV_DEFAULTS=1` (or call
    /// [`S3Config::local_dev`]) for local dev defaults.
    pub fn from_env() -> Result<Self, S3Error> {
        Self::from_lookup(|name| std::env::var(name).ok())
    }

    /// Pure lookup-based constructor (used by [`Self::from_env`] and unit tests).
    pub(crate) fn from_lookup<F>(get: F) -> Result<Self, S3Error>
    where
        F: Fn(&str) -> Option<String>,
    {
        let allow_dev_defaults = get("LITEBUCKET_DEV_DEFAULTS")
            .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
            .unwrap_or(false);

        let bucket = Self::first_non_empty_from(
            &get,
            &[
                "LITEBUCKET_BUCKET",
                "S3_BUCKET",
                "LITESTREAM_BUCKET",
                "LITESTREAM_REPLICA_BUCKET",
                "FILESYSTEM_BUCKET",
                "AWS_BUCKET",
            ],
        )
        .map(|(_, v)| v)
        .or_else(|| allow_dev_defaults.then(|| "frontier".to_string()))
        .ok_or_else(|| {
            S3Error::Config(
                "missing S3 bucket: set LITEBUCKET_BUCKET (or AWS_BUCKET / LITESTREAM_REPLICA_BUCKET)"
                    .to_string(),
            )
        })?;

        let dedicated_lb_creds = Self::first_non_empty_from(
            &get,
            &["LITEBUCKET_ACCESS_KEY_ID", "LITEBUCKET_SECRET_ACCESS_KEY"],
        )
        .is_some();
        let dedicated_lb_endpoint =
            Self::first_non_empty_from(&get, &["LITEBUCKET_ENDPOINT"]).is_some();
        let dedicated_lb_provider = dedicated_lb_creds || dedicated_lb_endpoint;

        let explicit_region = if dedicated_lb_provider {
            Self::first_non_empty_from(&get, &["LITEBUCKET_REGION"]).map(|(_, v)| v)
        } else {
            Self::first_non_empty_from(
                &get,
                &[
                    "LITEBUCKET_REGION",
                    "S3_REGION",
                    "LITESTREAM_REPLICA_REGION",
                    "FILESYSTEM_REGION",
                    "AWS_DEFAULT_REGION",
                    "AWS_REGION",
                ],
            )
            .map(|(_, v)| v)
        };

        // Note: intentionally excludes `AWS_URL` and `FILESYSTEM_URL`, which in Laravel/Rails apps
        // are public CloudFront/R2 CDN asset URLs rather than S3 API endpoints.
        let endpoint = if dedicated_lb_provider {
            Self::first_non_empty_from(&get, &["LITEBUCKET_ENDPOINT"]).map(|(_, v)| v)
        } else {
            Self::first_non_empty_from(
                &get,
                &[
                    "LITEBUCKET_ENDPOINT",
                    "S3_ENDPOINT",
                    "LITESTREAM_ENDPOINT",
                    "LITESTREAM_REPLICA_ENDPOINT",
                    "FILESYSTEM_ENDPOINT",
                    "AWS_ENDPOINT",
                    "AWS_ENDPOINT_URL_S3",
                    "AWS_ENDPOINT_URL",
                ],
            )
            .map(|(_, v)| v)
        }
        .or_else(|| allow_dev_defaults.then(|| "http://127.0.0.1:59000".to_string()))
        .or_else(|| {
            // Standard AWS S3: if no custom endpoint is set (and region isn't R2's `"auto"`),
            // default cleanly to AWS S3 using explicit region or `us-east-1` so a 3-env-var setup
            // (`LITEBUCKET_BUCKET`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`) works immediately.
            match explicit_region.as_deref() {
                Some(r) if r.eq_ignore_ascii_case("auto") => None,
                Some(r) => Some(format!("https://s3.{r}.amazonaws.com")),
                None => Some("https://s3.us-east-1.amazonaws.com".to_string()),
            }
        })
        .ok_or_else(|| {
            S3Error::Config(
                "missing S3 endpoint for region=auto (R2/custom S3 requires AWS_ENDPOINT_URL or LITEBUCKET_ENDPOINT)"
                    .to_string(),
            )
        })?;

        let host_lower = Self::endpoint_host_lower(&endpoint);
        let is_r2 = Self::host_is_r2(&host_lower);
        let is_aws = Self::host_is_aws(&host_lower);

        let region = explicit_region.unwrap_or_else(|| {
            if is_r2 {
                "auto".to_string()
            } else {
                "us-east-1".to_string()
            }
        });

        let (ak_source, access_key) = if dedicated_lb_creds {
            Self::first_non_empty_from(&get, &["LITEBUCKET_ACCESS_KEY_ID"]).ok_or_else(|| {
                S3Error::Config(
                    "LITEBUCKET_SECRET_ACCESS_KEY is set without LITEBUCKET_ACCESS_KEY_ID"
                        .to_string(),
                )
            })?
        } else {
            Self::first_non_empty_from(
                &get,
                &[
                    "LITEBUCKET_ACCESS_KEY_ID",
                    "S3_ACCESS_KEY_ID",
                    "LITESTREAM_ACCESS_KEY_ID",
                    "FILESYSTEM_ACCESS_KEY_ID",
                    "AWS_ACCESS_KEY_ID",
                ],
            )
            .or_else(|| allow_dev_defaults.then(|| ("LITEBUCKET_DEV_DEFAULTS", "lsadmin".to_string())))
            .ok_or_else(|| {
                S3Error::Config(
                    "missing S3 access key: set LITEBUCKET_ACCESS_KEY_ID, AWS_ACCESS_KEY_ID, or FILESYSTEM_ACCESS_KEY_ID"
                        .to_string(),
                )
            })?
        };

        let secret_key = if dedicated_lb_creds {
            Self::first_non_empty_from(&get, &["LITEBUCKET_SECRET_ACCESS_KEY"])
                .map(|(_, v)| v)
                .ok_or_else(|| {
                    S3Error::Config(
                        "LITEBUCKET_ACCESS_KEY_ID is set without LITEBUCKET_SECRET_ACCESS_KEY"
                            .to_string(),
                    )
                })?
        } else {
            Self::first_non_empty_from(
                &get,
                &[
                    "LITEBUCKET_SECRET_ACCESS_KEY",
                    "S3_SECRET_ACCESS_KEY",
                    "LITESTREAM_SECRET_ACCESS_KEY",
                    "FILESYSTEM_SECRET_ACCESS_KEY",
                    "AWS_SECRET_ACCESS_KEY",
                ],
            )
            .map(|(_, v)| v)
            .or_else(|| allow_dev_defaults.then(|| "lsadminsecret".to_string()))
            .ok_or_else(|| {
                S3Error::Config(
                    "missing S3 secret key: set LITEBUCKET_SECRET_ACCESS_KEY, AWS_SECRET_ACCESS_KEY, or FILESYSTEM_SECRET_ACCESS_KEY"
                        .to_string(),
                )
            })?
        };

        // Match session token strictly to the namespace that supplied `access_key` so an unrelated
        // AWS STS `AWS_SESSION_TOKEN` is never attached to dedicated `LITEBUCKET_*` or R2 keys!
        let session_token_vars: &[&str] = match ak_source {
            "LITEBUCKET_ACCESS_KEY_ID" => &["LITEBUCKET_SESSION_TOKEN"],
            "S3_ACCESS_KEY_ID" => &["S3_SESSION_TOKEN"],
            "LITESTREAM_ACCESS_KEY_ID" => &["LITESTREAM_SESSION_TOKEN"],
            "FILESYSTEM_ACCESS_KEY_ID" => &["FILESYSTEM_SESSION_TOKEN"],
            "AWS_ACCESS_KEY_ID" => &["AWS_SESSION_TOKEN"],
            _ => &[],
        };
        let session_token = Self::first_non_empty_from(&get, session_token_vars).map(|(_, v)| v);

        let force_path_style = if dedicated_lb_provider {
            Self::first_non_empty_from(&get, &["LITEBUCKET_FORCE_PATH_STYLE"]).map(|(_, v)| v)
        } else {
            Self::first_non_empty_from(
                &get,
                &[
                    "LITEBUCKET_FORCE_PATH_STYLE",
                    "S3_FORCE_PATH_STYLE",
                    "FILESYSTEM_USE_PATH_STYLE_ENDPOINT",
                    "AWS_USE_PATH_STYLE_ENDPOINT",
                ],
            )
            .map(|(_, v)| v)
        }
        .map(|v| matches!(v.to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
        .unwrap_or(!is_aws);

        let connect_timeout_ms = get("S3_CONNECT_TIMEOUT_MS")
            .and_then(|s| s.parse().ok())
            .unwrap_or(5_000);
        let request_timeout_ms = get("S3_REQUEST_TIMEOUT_MS")
            .and_then(|s| s.parse().ok())
            .unwrap_or(30_000);
        let max_retries = get("S3_MAX_RETRIES")
            .and_then(|s| s.parse().ok())
            .unwrap_or(3);

        Ok(Self {
            endpoint,
            bucket,
            region,
            access_key,
            secret_key,
            session_token,
            force_path_style,
            connect_timeout_ms,
            request_timeout_ms,
            max_retries,
        })
    }

    pub fn validate(&self) -> Result<(), S3Error> {
        let _ = self.scheme_and_host()?;
        if self.bucket.is_empty()
            || self.bucket.contains('/')
            || self.bucket.contains('\\')
            || self.bucket.contains('@')
            || self.bucket.contains('?')
            || self.bucket.contains('#')
            || self.bucket.contains("..")
            || self
                .bucket
                .chars()
                .any(|c| c.is_control() || c.is_whitespace())
        {
            return Err(S3Error::Config(format!(
                "invalid S3 bucket name: {:?}",
                self.bucket
            )));
        }
        for (field, val) in [
            ("region", self.region.as_str()),
            ("access_key", self.access_key.as_str()),
            ("secret_key", self.secret_key.as_str()),
        ] {
            if val.chars().any(|c| matches!(c, '\r' | '\n' | '\0')) {
                return Err(S3Error::Config(format!(
                    "invalid S3 {field}: CR/LF/NUL characters are forbidden"
                )));
            }
        }
        if let Some(ref tok) = self.session_token
            && tok.chars().any(|c| matches!(c, '\r' | '\n' | '\0'))
        {
            return Err(S3Error::Config(
                "invalid S3 session_token: CR/LF/NUL characters are forbidden".to_string(),
            ));
        }
        Ok(())
    }

    fn scheme_and_host(&self) -> Result<(&str, &str), S3Error> {
        if self
            .endpoint
            .chars()
            .any(|c| c.is_control() || c.is_whitespace())
        {
            return Err(S3Error::Config(format!(
                "invalid endpoint (control or whitespace characters forbidden): {}",
                self.endpoint
            )));
        }
        let (scheme, rest) = if let Some(r) = self.endpoint.strip_prefix("https://") {
            ("https", r)
        } else if let Some(r) = self.endpoint.strip_prefix("http://") {
            ("http", r)
        } else {
            return Err(S3Error::Config(format!("invalid endpoint: {}", self.endpoint)));
        };
        let host = rest.split('/').next().unwrap_or(rest);
        if host.is_empty()
            || host.contains('@')
            || host.contains('?')
            || host.contains('#')
            || host.contains('\\')
        {
            return Err(S3Error::Config(format!(
                "invalid endpoint authority: {}",
                self.endpoint
            )));
        }
        Ok((scheme, host))
    }

    pub(crate) fn host_header(&self) -> Result<String, S3Error> {
        let (_scheme, host) = self.scheme_and_host()?;
        if self.force_path_style {
            Ok(host.to_string())
        } else {
            if self.bucket.is_empty()
                || self.bucket.contains('/')
                || self.bucket.contains('\\')
                || self.bucket.contains('@')
                || self.bucket.contains('?')
                || self.bucket.contains('#')
                || self
                    .bucket
                    .chars()
                    .any(|c| c.is_control() || c.is_whitespace())
            {
                return Err(S3Error::Config(format!(
                    "invalid S3 bucket name for virtual-hosted routing: {:?}",
                    self.bucket
                )));
            }
            let host_lower = host.to_ascii_lowercase();
            let bucket_prefix = format!("{}.", self.bucket.to_ascii_lowercase());
            if host_lower.starts_with(&bucket_prefix) {
                Ok(host.to_string())
            } else {
                Ok(format!("{}.{host}", self.bucket))
            }
        }
    }

    pub(crate) fn validate_and_normalize_key(key: &str) -> Result<String, S3Error> {
        if key.contains('\0') || key.contains('\\') {
            return Err(S3Error::Config(format!(
                "invalid S3 object key {:?}: control or backslash characters are forbidden",
                key
            )));
        }
        let mut segments = Vec::new();
        for seg in key.split('/') {
            if seg.is_empty() || seg == "." {
                continue;
            }
            if seg == ".." {
                return Err(S3Error::Config(format!(
                    "invalid S3 object key {:?}: '..' path traversal segments are forbidden",
                    key
                )));
            }
            segments.push(seg);
        }
        Ok(segments.join("/"))
    }

    pub(crate) fn object_path(&self, key: &str) -> Result<String, S3Error> {
        let normalized = Self::validate_and_normalize_key(key)?;
        if self.force_path_style {
            Ok(format!(
                "/{}/{}",
                uri_encode(&self.bucket, true),
                uri_encode(&normalized, false)
            ))
        } else {
            Ok(format!("/{}", uri_encode(&normalized, false)))
        }
    }

    pub(crate) fn bucket_path(&self) -> String {
        if self.force_path_style {
            format!("/{}", uri_encode(&self.bucket, true))
        } else {
            "/".to_string()
        }
    }

    pub(crate) fn full_url(&self, path: &str, query: &[(String, String)]) -> Result<String, S3Error> {
        let (scheme, _) = self.scheme_and_host()?;
        let host = self.host_header()?;
        let base = format!("{scheme}://{host}");
        if query.is_empty() {
            Ok(format!("{base}{path}"))
        } else {
            let mut q: Vec<(String, String)> = query
                .iter()
                .map(|(k, v)| (uri_encode(k, true), uri_encode(v, true)))
                .collect();
            q.sort();
            let qs = q
                .into_iter()
                .map(|(k, v)| format!("{k}={v}"))
                .collect::<Vec<_>>()
                .join("&");
            Ok(format!("{base}{path}?{qs}"))
        }
    }

    /// Build the normalized full URL for an object key (useful for diagnostics and SigV4 tests).
    pub fn normalized_object_url(&self, key: &str) -> Result<String, S3Error> {
        let path = self.object_path(key)?;
        self.full_url(&path, &[])
    }

    fn append_session_header(&self, extra: &mut Vec<(String, String)>) {
        if let Some(ref tok) = self.session_token {
            extra.push(("x-amz-security-token".to_string(), tok.clone()));
        }
    }
}

#[derive(Debug, Error)]
pub enum S3Error {
    #[error("config error: {0}")]
    Config(String),
    #[error("not found: {0}")]
    NotFound(String),
    #[error("precondition failed (412) on key {0}")]
    PreconditionFailed(String),
    #[error("http error: {0}")]
    Http(#[from] reqwest::Error),
    #[error("s3 status {status} on {key}: {body}")]
    Status { status: u16, key: String, body: String },
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
}

impl S3Error {
    /// True for transient network or 5xx/429/408 errors safe to retry with backoff.
    /// NEVER true for `PreconditionFailed (412)`, `NotFound (404)`, or `403`.
    pub fn is_retryable(&self) -> bool {
        match self {
            S3Error::Http(_) => true,
            S3Error::Status { status, .. } => matches!(status, 408 | 429 | 500 | 502 | 503 | 504),
            _ => false,
        }
    }
}

fn retry_backoff(attempt: u32) -> Duration {
    let base_ms = 40u64.saturating_mul(1u64 << attempt.min(5));
    let jitter_ms = (Utc::now().timestamp_subsec_micros() as u64) % 35;
    Duration::from_millis((base_ms + jitter_ms).min(2_000))
}

#[derive(Debug, Clone)]
pub struct ObjectData {
    pub body: Bytes,
    pub etag: String,
}

#[derive(Debug, Clone)]
pub struct ListedObject {
    pub key: String,
    pub size: u64,
    pub etag: String,
}

#[derive(Debug, Default)]
pub struct S3Metrics {
    pub bytes_downloaded: AtomicU64,
    pub bytes_uploaded: AtomicU64,
    pub get_requests: AtomicU64,
    pub range_requests: AtomicU64,
    pub put_requests: AtomicU64,
    pub delete_requests: AtomicU64,
    pub retries: AtomicU64,
    pub precondition_failures: AtomicU64,
}

#[derive(Debug, Clone, Copy, Serialize)]
pub struct S3MetricsSnapshot {
    pub bytes_downloaded: u64,
    pub bytes_uploaded: u64,
    pub get_requests: u64,
    pub range_requests: u64,
    pub put_requests: u64,
    pub delete_requests: u64,
    pub retries: u64,
    pub precondition_failures: u64,
}

impl S3Metrics {
    pub fn snapshot(&self) -> S3MetricsSnapshot {
        S3MetricsSnapshot {
            bytes_downloaded: self.bytes_downloaded.load(Ordering::Relaxed),
            bytes_uploaded: self.bytes_uploaded.load(Ordering::Relaxed),
            get_requests: self.get_requests.load(Ordering::Relaxed),
            range_requests: self.range_requests.load(Ordering::Relaxed),
            put_requests: self.put_requests.load(Ordering::Relaxed),
            delete_requests: self.delete_requests.load(Ordering::Relaxed),
            retries: self.retries.load(Ordering::Relaxed),
            precondition_failures: self.precondition_failures.load(Ordering::Relaxed),
        }
    }

    pub fn reset(&self) {
        self.bytes_downloaded.store(0, Ordering::Relaxed);
        self.bytes_uploaded.store(0, Ordering::Relaxed);
        self.get_requests.store(0, Ordering::Relaxed);
        self.range_requests.store(0, Ordering::Relaxed);
        self.put_requests.store(0, Ordering::Relaxed);
        self.delete_requests.store(0, Ordering::Relaxed);
        self.retries.store(0, Ordering::Relaxed);
        self.precondition_failures.store(0, Ordering::Relaxed);
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct DoctorReport {
    pub ok: bool,
    pub endpoint: String,
    pub bucket: String,
    pub region: String,
    pub force_path_style: bool,
    pub bucket_ok: bool,
    pub if_none_match_create_ok: bool,
    pub if_none_match_412_fence_ok: bool,
    pub if_match_cas_ok: bool,
    pub if_match_stale_412_ok: bool,
    pub range_read_ok: bool,
    pub delete_ok: bool,
    pub put_rtt_ms: u64,
    pub range_rtt_ms: u64,
    pub error: Option<String>,
}

/// Async S3/R2 client with native conditional writes (`If-None-Match: *`, `If-Match: <etag>`),
/// HTTP Range reads, virtual-hosted/path-style routing, and automatic transient retries.
#[derive(Clone)]
pub struct S3Client {
    config: S3Config,
    http: reqwest::Client,
    metrics: Arc<S3Metrics>,
}

impl S3Client {
    pub fn new(config: S3Config) -> Result<Self, S3Error> {
        config.validate()?;
        let http = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .pool_max_idle_per_host(64)
            .pool_idle_timeout(Duration::from_secs(90))
            .tcp_nodelay(true)
            .http2_adaptive_window(true)
            .http2_keep_alive_interval(Some(Duration::from_secs(30)))
            .http2_keep_alive_while_idle(true)
            .connect_timeout(Duration::from_millis(config.connect_timeout_ms))
            .timeout(Duration::from_millis(config.request_timeout_ms))
            .build()?;
        Ok(Self {
            config,
            http,
            metrics: Arc::new(S3Metrics::default()),
        })
    }

    pub fn config(&self) -> &S3Config {
        &self.config
    }

    pub fn metrics(&self) -> &Arc<S3Metrics> {
        &self.metrics
    }

    pub async fn ensure_bucket(&self) -> Result<(), S3Error> {
        for attempt in 0..=self.config.max_retries {
            match self.ensure_bucket_once().await {
                Ok(()) => return Ok(()),
                Err(e) if e.is_retryable() && attempt < self.config.max_retries => {
                    self.metrics.retries.fetch_add(1, Ordering::Relaxed);
                    tokio::time::sleep(retry_backoff(attempt)).await;
                }
                Err(e) => return Err(e),
            }
        }
        unreachable!()
    }

    async fn ensure_bucket_once(&self) -> Result<(), S3Error> {
        let path = self.config.bucket_path();
        let host = self.config.host_header()?;
        let mut extra = Vec::new();
        self.config.append_session_header(&mut extra);
        let url = self.config.full_url(&path, &[])?;

        // 1. Check HeadBucket first so non-us-east-1 AWS S3 buckets and least-privilege IAM /
        //    Cloudflare R2 scoped temporary credentials (without CreateBucket permission) succeed
        //    without ever issuing PUT /bucket.
        let head_signed = sign_request(
            "HEAD",
            &host,
            &path,
            &[],
            &extra,
            &[],
            &self.config.access_key,
            &self.config.secret_key,
            &self.config.region,
            Utc::now(),
        );
        let mut head_req = self
            .http
            .head(&url)
            .header("x-amz-date", head_signed.amz_date)
            .header("x-amz-content-sha256", head_signed.content_sha256)
            .header(AUTHORIZATION, head_signed.authorization);
        if let Some(ref tok) = self.config.session_token {
            head_req = head_req.header("x-amz-security-token", tok);
        }
        let head_resp = head_req.send().await?;
        let head_status = head_resp.status().as_u16();
        if head_status == 200 {
            return Ok(());
        }
        if head_status == 301 {
            let actual_region = head_resp
                .headers()
                .get("x-amz-bucket-region")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("unknown");
            return Err(S3Error::Status {
                status: 301,
                key: self.config.bucket.clone(),
                body: format!(
                    "bucket '{}' is in region '{}' (configured '{}') — set LITEBUCKET_REGION={} or AWS_REGION={}",
                    self.config.bucket, actual_region, self.config.region, actual_region, actual_region
                ),
            });
        }
        if head_status == 403 {
            // Some object-scoped R2/IAM tokens disallow HeadBucket while permitting ListObjectsV2.
            if self.list_prefix("__litebucket_probe__/").await.is_ok() {
                return Ok(());
            }
            return Err(S3Error::Status {
                status: head_status,
                key: self.config.bucket.clone(),
                body: "HeadBucket and ListObjectsV2 both returned AccessDenied (403)".into(),
            });
        }

        // 2. Bucket does not exist (404) — auto-create it (handy for RustFS/MinIO/fresh buckets).
        let signed = sign_request(
            "PUT",
            &host,
            &path,
            &[],
            &extra,
            &[],
            &self.config.access_key,
            &self.config.secret_key,
            &self.config.region,
            Utc::now(),
        );
        let mut req = self
            .http
            .put(url)
            .header("x-amz-date", signed.amz_date)
            .header("x-amz-content-sha256", signed.content_sha256)
            .header(AUTHORIZATION, signed.authorization);
        if let Some(ref tok) = self.config.session_token {
            req = req.header("x-amz-security-token", tok);
        }
        let resp = req.send().await?;
        let status = resp.status().as_u16();
        if status == 200 || status == 409 {
            Ok(())
        } else {
            let body = resp.text().await.unwrap_or_default();
            Err(S3Error::Status {
                status,
                key: self.config.bucket.clone(),
                body,
            })
        }
    }

    pub async fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        for attempt in 0..=self.config.max_retries {
            match self.get_object_once(key).await {
                Ok(d) => return Ok(d),
                Err(e) if e.is_retryable() && attempt < self.config.max_retries => {
                    self.metrics.retries.fetch_add(1, Ordering::Relaxed);
                    tokio::time::sleep(retry_backoff(attempt)).await;
                }
                Err(e) => return Err(e),
            }
        }
        unreachable!()
    }

    async fn get_object_once(&self, key: &str) -> Result<ObjectData, S3Error> {
        let path = self.config.object_path(key)?;
        let host = self.config.host_header()?;
        let mut extra = Vec::new();
        self.config.append_session_header(&mut extra);
        let signed = sign_request(
            "GET",
            &host,
            &path,
            &[],
            &extra,
            &[],
            &self.config.access_key,
            &self.config.secret_key,
            &self.config.region,
            Utc::now(),
        );
        let url = self.config.full_url(&path, &[])?;
        self.metrics.get_requests.fetch_add(1, Ordering::Relaxed);
        let mut req = self
            .http
            .get(url)
            .header("x-amz-date", signed.amz_date)
            .header("x-amz-content-sha256", signed.content_sha256)
            .header(AUTHORIZATION, signed.authorization);
        if let Some(ref tok) = self.config.session_token {
            req = req.header("x-amz-security-token", tok);
        }
        let resp = req.send().await?;
        let status = resp.status().as_u16();
        if status == 404 {
            return Err(S3Error::NotFound(key.to_string()));
        }
        if status != 200 {
            let body = resp.text().await.unwrap_or_default();
            return Err(S3Error::Status {
                status,
                key: key.to_string(),
                body,
            });
        }
        let etag = resp
            .headers()
            .get(ETAG)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_string();
        let body = resp.bytes().await?;
        self.metrics
            .bytes_downloaded
            .fetch_add(body.len() as u64, Ordering::Relaxed);
        Ok(ObjectData { body, etag })
    }

    pub async fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
        for attempt in 0..=self.config.max_retries {
            match self.get_range_once(key, start, end_inclusive).await {
                Ok(b) => return Ok(b),
                Err(e) if e.is_retryable() && attempt < self.config.max_retries => {
                    self.metrics.retries.fetch_add(1, Ordering::Relaxed);
                    tokio::time::sleep(retry_backoff(attempt)).await;
                }
                Err(e) => return Err(e),
            }
        }
        unreachable!()
    }

    async fn get_range_once(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
        let path = self.config.object_path(key)?;
        let host = self.config.host_header()?;
        let range_val = format!("bytes={start}-{end_inclusive}");
        let mut extra = vec![("range".to_string(), range_val.clone())];
        self.config.append_session_header(&mut extra);
        let signed = sign_request(
            "GET",
            &host,
            &path,
            &[],
            &extra,
            &[],
            &self.config.access_key,
            &self.config.secret_key,
            &self.config.region,
            Utc::now(),
        );
        let url = self.config.full_url(&path, &[])?;
        self.metrics.range_requests.fetch_add(1, Ordering::Relaxed);
        let mut req = self
            .http
            .get(url)
            .header(RANGE, range_val)
            .header("x-amz-date", signed.amz_date)
            .header("x-amz-content-sha256", signed.content_sha256)
            .header(AUTHORIZATION, signed.authorization);
        if let Some(ref tok) = self.config.session_token {
            req = req.header("x-amz-security-token", tok);
        }
        let resp = req.send().await?;
        let status = resp.status().as_u16();
        if status == 404 {
            return Err(S3Error::NotFound(key.to_string()));
        }
        if status != 200 && status != 206 {
            let body = resp.text().await.unwrap_or_default();
            return Err(S3Error::Status {
                status,
                key: key.to_string(),
                body,
            });
        }
        let body = resp.bytes().await?;
        self.metrics
            .bytes_downloaded
            .fetch_add(body.len() as u64, Ordering::Relaxed);
        Ok(body)
    }

    async fn put_internal(
        &self,
        key: &str,
        body: Vec<u8>,
        if_none_match: Option<&str>,
        if_match: Option<&str>,
    ) -> Result<String, S3Error> {
        // Conditional PUTs (`If-None-Match` / `If-Match`) are NOT idempotent under ambiguous
        // transport/5xx errors: retrying a winning write turns it into a false 412 fence!
        // Surface the error immediately so callers can run CRC/lease recovery safely.
        if if_none_match.is_some() || if_match.is_some() {
            return self.put_once(key, &body, if_none_match, if_match).await;
        }
        for attempt in 0..=self.config.max_retries {
            match self
                .put_once(key, &body, if_none_match, if_match)
                .await
            {
                Ok(etag) => return Ok(etag),
                Err(e) if e.is_retryable() && attempt < self.config.max_retries => {
                    self.metrics.retries.fetch_add(1, Ordering::Relaxed);
                    tokio::time::sleep(retry_backoff(attempt)).await;
                }
                Err(e) => return Err(e),
            }
        }
        unreachable!()
    }

    async fn put_once(
        &self,
        key: &str,
        body: &[u8],
        if_none_match: Option<&str>,
        if_match: Option<&str>,
    ) -> Result<String, S3Error> {
        let path = self.config.object_path(key)?;
        let host = self.config.host_header()?;
        let mut extra = Vec::new();
        if let Some(v) = if_none_match {
            extra.push(("if-none-match".to_string(), v.to_string()));
        }
        if let Some(v) = if_match {
            extra.push(("if-match".to_string(), v.to_string()));
        }
        self.config.append_session_header(&mut extra);
        let signed = sign_request(
            "PUT",
            &host,
            &path,
            &[],
            &extra,
            body,
            &self.config.access_key,
            &self.config.secret_key,
            &self.config.region,
            Utc::now(),
        );
        let url = self.config.full_url(&path, &[])?;
        let body_len = body.len() as u64;
        self.metrics.put_requests.fetch_add(1, Ordering::Relaxed);
        let mut req = self
            .http
            .put(url)
            .header("x-amz-date", signed.amz_date)
            .header("x-amz-content-sha256", signed.content_sha256)
            .header(AUTHORIZATION, signed.authorization)
            .body(body.to_vec());
        if let Some(ref tok) = self.config.session_token {
            req = req.header("x-amz-security-token", tok);
        }
        if let Some(v) = if_none_match {
            req = req.header(IF_NONE_MATCH, v);
        }
        if let Some(v) = if_match {
            req = req.header(IF_MATCH, v);
        }
        let resp = req.send().await?;
        let status = resp.status().as_u16();
        if status == 412 || status == 409 {
            self.metrics
                .precondition_failures
                .fetch_add(1, Ordering::Relaxed);
            return Err(S3Error::PreconditionFailed(key.to_string()));
        }
        if status != 200 && status != 201 {
            let err_body = resp.text().await.unwrap_or_default();
            return Err(S3Error::Status {
                status,
                key: key.to_string(),
                body: err_body,
            });
        }
        self.metrics
            .bytes_uploaded
            .fetch_add(body_len, Ordering::Relaxed);
        let etag = resp
            .headers()
            .get(ETAG)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_string();
        Ok(etag)
    }

    pub async fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.put_internal(key, body, None, None).await
    }

    /// Atomic create-only PUT (`If-None-Match: *`). Fails with `PreconditionFailed` if key exists.
    pub async fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.put_internal(key, body, Some("*"), None).await
    }

    /// Atomic compare-and-swap PUT (`If-Match: <etag>`). Fails with `PreconditionFailed` if ETag changed.
    pub async fn put_if_match(
        &self,
        key: &str,
        body: Vec<u8>,
        etag: &str,
    ) -> Result<String, S3Error> {
        self.put_internal(key, body, None, Some(etag)).await
    }

    pub async fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        for attempt in 0..=self.config.max_retries {
            match self.delete_object_once(key).await {
                Ok(()) => return Ok(()),
                Err(e) if e.is_retryable() && attempt < self.config.max_retries => {
                    self.metrics.retries.fetch_add(1, Ordering::Relaxed);
                    tokio::time::sleep(retry_backoff(attempt)).await;
                }
                Err(e) => return Err(e),
            }
        }
        unreachable!()
    }

    async fn delete_object_once(&self, key: &str) -> Result<(), S3Error> {
        let path = self.config.object_path(key)?;
        let host = self.config.host_header()?;
        let mut extra = Vec::new();
        self.config.append_session_header(&mut extra);
        let signed = sign_request(
            "DELETE",
            &host,
            &path,
            &[],
            &extra,
            &[],
            &self.config.access_key,
            &self.config.secret_key,
            &self.config.region,
            Utc::now(),
        );
        let url = self.config.full_url(&path, &[])?;
        self.metrics.delete_requests.fetch_add(1, Ordering::Relaxed);
        let mut req = self
            .http
            .delete(url)
            .header("x-amz-date", signed.amz_date)
            .header("x-amz-content-sha256", signed.content_sha256)
            .header(AUTHORIZATION, signed.authorization);
        if let Some(ref tok) = self.config.session_token {
            req = req.header("x-amz-security-token", tok);
        }
        let resp = req.send().await?;
        let status = resp.status().as_u16();
        if status == 204 || status == 200 || status == 404 {
            Ok(())
        } else {
            let body = resp.text().await.unwrap_or_default();
            Err(S3Error::Status {
                status,
                key: key.to_string(),
                body,
            })
        }
    }

    /// List all objects under a prefix using ListObjectsV2 pagination.
    pub async fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        self.list_prefix_after(prefix, None).await
    }

    /// List objects under `prefix` strictly after `start_after` using S3 `start-after` + pagination.
    pub async fn list_prefix_after(
        &self,
        prefix: &str,
        start_after: Option<&str>,
    ) -> Result<Vec<ListedObject>, S3Error> {
        const MAX_LIST_PAGES: usize = 10_000;
        let mut results = Vec::new();
        let mut continuation: Option<String> = None;
        let mut seen_tokens = std::collections::HashSet::new();
        let mut pages = 0usize;
        loop {
            pages += 1;
            if pages > MAX_LIST_PAGES {
                return Err(S3Error::Config(format!(
                    "S3 ListObjectsV2 pagination exceeded {MAX_LIST_PAGES} pages for prefix {prefix:?}"
                )));
            }
            let (page, next_token) = {
                let mut res = None;
                let sa = if continuation.is_none() {
                    start_after
                } else {
                    None
                };
                for attempt in 0..=self.config.max_retries {
                    match self
                        .list_prefix_page(prefix, sa, continuation.as_deref())
                        .await
                    {
                        Ok(pair) => {
                            res = Some(pair);
                            break;
                        }
                        Err(e) if e.is_retryable() && attempt < self.config.max_retries => {
                            self.metrics.retries.fetch_add(1, Ordering::Relaxed);
                            tokio::time::sleep(retry_backoff(attempt)).await;
                        }
                        Err(e) => return Err(e),
                    }
                }
                res.unwrap()
            };
            for obj in page {
                if !obj.key.starts_with(prefix) {
                    return Err(S3Error::Config(format!(
                        "S3 ListObjectsV2 returned out-of-prefix key {:?} for requested prefix {:?}",
                        obj.key, prefix
                    )));
                }
                results.push(obj);
            }
            match next_token {
                Some(t) if !t.is_empty() => {
                    if !seen_tokens.insert(t.clone()) {
                        return Err(S3Error::Config(format!(
                            "S3 ListObjectsV2 repeated continuation token for prefix {prefix:?}"
                        )));
                    }
                    continuation = Some(t);
                }
                _ => break,
            }
        }
        Ok(results)
    }

    async fn list_prefix_page(
        &self,
        prefix: &str,
        start_after: Option<&str>,
        continuation: Option<&str>,
    ) -> Result<(Vec<ListedObject>, Option<String>), S3Error> {
        let path = self.config.bucket_path();
        let host = self.config.host_header()?;
        let mut query = vec![
            ("list-type".to_string(), "2".to_string()),
            ("prefix".to_string(), prefix.to_string()),
        ];
        if let Some(sa) = start_after {
            query.push(("start-after".to_string(), sa.to_string()));
        }
        if let Some(token) = continuation {
            query.push(("continuation-token".to_string(), token.to_string()));
        }
        let mut extra = Vec::new();
        self.config.append_session_header(&mut extra);
        let signed = sign_request(
            "GET",
            &host,
            &path,
            &query,
            &extra,
            &[],
            &self.config.access_key,
            &self.config.secret_key,
            &self.config.region,
            Utc::now(),
        );
        let url = self.config.full_url(&path, &query)?;
        let mut req = self
            .http
            .get(url)
            .header("x-amz-date", signed.amz_date)
            .header("x-amz-content-sha256", signed.content_sha256)
            .header(AUTHORIZATION, signed.authorization);
        if let Some(ref tok) = self.config.session_token {
            req = req.header("x-amz-security-token", tok);
        }
        let resp = req.send().await?;
        let status = resp.status().as_u16();
        let xml = resp.text().await.unwrap_or_default();
        if status != 200 {
            return Err(S3Error::Status {
                status,
                key: prefix.to_string(),
                body: xml,
            });
        }
        Ok(parse_list_v2_xml(&xml))
    }

    /// Live self-test verifying that this S3/R2 bucket supports every atomic CAS & Range primitive
    /// required by Tier 1, Tier 2, and Tier 3.
    pub async fn doctor_check(&self) -> DoctorReport {
        let mut report = DoctorReport {
            ok: false,
            endpoint: self.config.endpoint.clone(),
            bucket: self.config.bucket.clone(),
            region: self.config.region.clone(),
            force_path_style: self.config.force_path_style,
            bucket_ok: false,
            if_none_match_create_ok: false,
            if_none_match_412_fence_ok: false,
            if_match_cas_ok: false,
            if_match_stale_412_ok: false,
            range_read_ok: false,
            delete_ok: false,
            put_rtt_ms: 0,
            range_rtt_ms: 0,
            error: None,
        };

        let probe_key = format!("_ephemeral_doctor/{}.probe", uuid::Uuid::new_v4());
        if let Err(e) = self.ensure_bucket().await {
            report.error = Some(format!("ensure_bucket failed: {e}"));
            return report;
        }
        report.bucket_ok = true;

        let t0 = Instant::now();
        let etag1 = match self
            .put_if_none_match(&probe_key, b"0123456789abcdef".to_vec())
            .await
        {
            Ok(et) => {
                report.put_rtt_ms = t0.elapsed().as_millis() as u64;
                report.if_none_match_create_ok = true;
                et
            }
            Err(e) => {
                report.error = Some(format!("put_if_none_match create failed: {e}"));
                return report;
            }
        };

        // Second create-only PUT MUST fail with 412 PreconditionFailed
        match self
            .put_if_none_match(&probe_key, b"overwrite-attempt".to_vec())
            .await
        {
            Err(S3Error::PreconditionFailed(_)) => report.if_none_match_412_fence_ok = true,
            Ok(_) => {
                report.error = Some(
                    "CRITICAL: S3 endpoint ignored If-None-Match: * and allowed overwrite!"
                        .to_string(),
                );
                let _ = self.delete_object(&probe_key).await;
                return report;
            }
            Err(e) => {
                report.error = Some(format!("put_if_none_match 412 probe failed: {e}"));
                let _ = self.delete_object(&probe_key).await;
                return report;
            }
        }

        // Valid If-Match CAS update
        let _etag2 = match self
            .put_if_match(&probe_key, b"ABCDEFGHIJKLMNOP".to_vec(), &etag1)
            .await
        {
            Ok(et) => {
                report.if_match_cas_ok = true;
                et
            }
            Err(e) => {
                report.error = Some(format!("put_if_match valid CAS failed: {e}"));
                let _ = self.delete_object(&probe_key).await;
                return report;
            }
        };

        // Stale If-Match MUST fail with 412 PreconditionFailed
        match self
            .put_if_match(&probe_key, b"stale-write".to_vec(), &etag1)
            .await
        {
            Err(S3Error::PreconditionFailed(_)) => report.if_match_stale_412_ok = true,
            Ok(_) => {
                report.error = Some(
                    "CRITICAL: S3 endpoint ignored stale If-Match ETag and allowed overwrite!"
                        .to_string(),
                );
                let _ = self.delete_object(&probe_key).await;
                return report;
            }
            Err(e) => {
                report.error = Some(format!("put_if_match stale probe failed: {e}"));
                let _ = self.delete_object(&probe_key).await;
                return report;
            }
        }

        // HTTP Range read check
        let t1 = Instant::now();
        match self.get_range(&probe_key, 4, 9).await {
            Ok(slice) if slice.as_ref() == b"EFGHIJ" => {
                report.range_rtt_ms = t1.elapsed().as_millis() as u64;
                report.range_read_ok = true;
            }
            Ok(slice) => {
                report.error = Some(format!("unexpected range slice: {:?}", slice));
                let _ = self.delete_object(&probe_key).await;
                return report;
            }
            Err(e) => {
                report.error = Some(format!("get_range failed: {e}"));
                let _ = self.delete_object(&probe_key).await;
                return report;
            }
        }

        // Cleanup DELETE check
        match self.delete_object(&probe_key).await {
            Ok(()) => report.delete_ok = true,
            Err(e) => {
                report.error = Some(format!("delete_object failed: {e}"));
                return report;
            }
        }

        report.ok = report.bucket_ok
            && report.if_none_match_create_ok
            && report.if_none_match_412_fence_ok
            && report.if_match_cas_ok
            && report.if_match_stale_412_ok
            && report.range_read_ok
            && report.delete_ok;
        report
    }
}

fn shared_blocking_http_client(
    connect_timeout_ms: u64,
    request_timeout_ms: u64,
) -> Result<reqwest::blocking::Client, S3Error> {
    use std::collections::HashMap;
    use std::sync::{Mutex, OnceLock};

    static POOL: OnceLock<Mutex<HashMap<(u64, u64), reqwest::blocking::Client>>> = OnceLock::new();
    let map = POOL.get_or_init(|| Mutex::new(HashMap::new()));
    let key = (connect_timeout_ms, request_timeout_ms);
    if let Some(existing) = map.lock().unwrap_or_else(|e| e.into_inner()).get(&key) {
        return Ok(existing.clone());
    }
    let client = reqwest::blocking::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .pool_max_idle_per_host(64)
        .pool_idle_timeout(Duration::from_secs(90))
        .tcp_nodelay(true)
        .tcp_keepalive(Some(Duration::from_secs(30)))
        .http2_adaptive_window(true)
        .connect_timeout(Duration::from_millis(connect_timeout_ms))
        .timeout(Duration::from_millis(request_timeout_ms))
        .build()?;
    let mut guard = map.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(existing) = guard.get(&key) {
        return Ok(existing.clone());
    }
    if guard.len() < 32 {
        guard.insert(key, client.clone());
    }
    Ok(client)
}

/// Blocking S3/R2 client for synchronous SQLite VFS callbacks (no Tokio nesting hazard).
#[derive(Clone)]
pub struct BlockingS3Client {
    config: S3Config,
    http: reqwest::blocking::Client,
    metrics: Arc<S3Metrics>,
}

impl BlockingS3Client {
    pub fn new(config: S3Config) -> Result<Self, S3Error> {
        config.validate()?;
        let http = shared_blocking_http_client(config.connect_timeout_ms, config.request_timeout_ms)?;
        Ok(Self {
            config,
            http,
            metrics: Arc::new(S3Metrics::default()),
        })
    }

    pub fn config(&self) -> &S3Config {
        &self.config
    }

    pub fn metrics(&self) -> &Arc<S3Metrics> {
        &self.metrics
    }

    pub fn ensure_bucket(&self) -> Result<(), S3Error> {
        for attempt in 0..=self.config.max_retries {
            match self.ensure_bucket_once() {
                Ok(()) => return Ok(()),
                Err(e) if e.is_retryable() && attempt < self.config.max_retries => {
                    self.metrics.retries.fetch_add(1, Ordering::Relaxed);
                    std::thread::sleep(retry_backoff(attempt));
                }
                Err(e) => return Err(e),
            }
        }
        unreachable!()
    }

    fn ensure_bucket_once(&self) -> Result<(), S3Error> {
        let path = self.config.bucket_path();
        let host = self.config.host_header()?;
        let mut extra = Vec::new();
        self.config.append_session_header(&mut extra);
        let url = self.config.full_url(&path, &[])?;

        // 1. Check HeadBucket first so non-us-east-1 AWS S3 buckets and least-privilege IAM /
        //    Cloudflare R2 scoped temporary credentials (without CreateBucket permission) succeed
        //    without ever issuing PUT /bucket.
        let head_signed = sign_request(
            "HEAD",
            &host,
            &path,
            &[],
            &extra,
            &[],
            &self.config.access_key,
            &self.config.secret_key,
            &self.config.region,
            Utc::now(),
        );
        let mut head_req = self
            .http
            .head(&url)
            .header("x-amz-date", head_signed.amz_date)
            .header("x-amz-content-sha256", head_signed.content_sha256)
            .header(AUTHORIZATION, head_signed.authorization);
        if let Some(ref tok) = self.config.session_token {
            head_req = head_req.header("x-amz-security-token", tok);
        }
        let head_resp = head_req.send()?;
        let head_status = head_resp.status().as_u16();
        if head_status == 200 {
            return Ok(());
        }
        if head_status == 301 {
            let actual_region = head_resp
                .headers()
                .get("x-amz-bucket-region")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("unknown");
            return Err(S3Error::Status {
                status: 301,
                key: self.config.bucket.clone(),
                body: format!(
                    "bucket '{}' is in region '{}' (configured '{}') — set LITEBUCKET_REGION={} or AWS_REGION={}",
                    self.config.bucket, actual_region, self.config.region, actual_region, actual_region
                ),
            });
        }
        if head_status == 403 {
            if self.list_prefix("__litebucket_probe__/").is_ok() {
                return Ok(());
            }
            return Err(S3Error::Status {
                status: head_status,
                key: self.config.bucket.clone(),
                body: "HeadBucket and ListObjectsV2 both returned AccessDenied (403)".into(),
            });
        }

        // 2. Bucket does not exist (404) — auto-create it.
        let signed = sign_request(
            "PUT",
            &host,
            &path,
            &[],
            &extra,
            &[],
            &self.config.access_key,
            &self.config.secret_key,
            &self.config.region,
            Utc::now(),
        );
        let mut req = self
            .http
            .put(url)
            .header("x-amz-date", signed.amz_date)
            .header("x-amz-content-sha256", signed.content_sha256)
            .header(AUTHORIZATION, signed.authorization);
        if let Some(ref tok) = self.config.session_token {
            req = req.header("x-amz-security-token", tok);
        }
        let resp = req.send()?;
        let status = resp.status().as_u16();
        if status == 200 || status == 409 {
            Ok(())
        } else {
            let body = resp.text().unwrap_or_default();
            Err(S3Error::Status {
                status,
                key: self.config.bucket.clone(),
                body,
            })
        }
    }

    pub fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        for attempt in 0..=self.config.max_retries {
            match self.get_object_once(key) {
                Ok(d) => return Ok(d),
                Err(e) if e.is_retryable() && attempt < self.config.max_retries => {
                    self.metrics.retries.fetch_add(1, Ordering::Relaxed);
                    std::thread::sleep(retry_backoff(attempt));
                }
                Err(e) => return Err(e),
            }
        }
        unreachable!()
    }

    fn get_object_once(&self, key: &str) -> Result<ObjectData, S3Error> {
        let path = self.config.object_path(key)?;
        let host = self.config.host_header()?;
        let mut extra = Vec::new();
        self.config.append_session_header(&mut extra);
        let signed = sign_request(
            "GET",
            &host,
            &path,
            &[],
            &extra,
            &[],
            &self.config.access_key,
            &self.config.secret_key,
            &self.config.region,
            Utc::now(),
        );
        let url = self.config.full_url(&path, &[])?;
        self.metrics.get_requests.fetch_add(1, Ordering::Relaxed);
        let mut req = self
            .http
            .get(url)
            .header("x-amz-date", signed.amz_date)
            .header("x-amz-content-sha256", signed.content_sha256)
            .header(AUTHORIZATION, signed.authorization);
        if let Some(ref tok) = self.config.session_token {
            req = req.header("x-amz-security-token", tok);
        }
        let resp = req.send()?;
        let status = resp.status().as_u16();
        if status == 404 {
            return Err(S3Error::NotFound(key.to_string()));
        }
        if status != 200 {
            let body = resp.text().unwrap_or_default();
            return Err(S3Error::Status {
                status,
                key: key.to_string(),
                body,
            });
        }
        let etag = resp
            .headers()
            .get(ETAG)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_string();
        let body = resp.bytes()?;
        self.metrics
            .bytes_downloaded
            .fetch_add(body.len() as u64, Ordering::Relaxed);
        Ok(ObjectData { body, etag })
    }

    pub fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
        for attempt in 0..=self.config.max_retries {
            match self.get_range_once(key, start, end_inclusive) {
                Ok(b) => return Ok(b),
                Err(e) if e.is_retryable() && attempt < self.config.max_retries => {
                    self.metrics.retries.fetch_add(1, Ordering::Relaxed);
                    std::thread::sleep(retry_backoff(attempt));
                }
                Err(e) => return Err(e),
            }
        }
        unreachable!()
    }

    fn get_range_once(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
        let path = self.config.object_path(key)?;
        let host = self.config.host_header()?;
        let range_val = format!("bytes={start}-{end_inclusive}");
        let mut extra = vec![("range".to_string(), range_val.clone())];
        self.config.append_session_header(&mut extra);
        let signed = sign_request(
            "GET",
            &host,
            &path,
            &[],
            &extra,
            &[],
            &self.config.access_key,
            &self.config.secret_key,
            &self.config.region,
            Utc::now(),
        );
        let url = self.config.full_url(&path, &[])?;
        self.metrics.range_requests.fetch_add(1, Ordering::Relaxed);
        let mut req = self
            .http
            .get(url)
            .header(RANGE, range_val)
            .header("x-amz-date", signed.amz_date)
            .header("x-amz-content-sha256", signed.content_sha256)
            .header(AUTHORIZATION, signed.authorization);
        if let Some(ref tok) = self.config.session_token {
            req = req.header("x-amz-security-token", tok);
        }
        let resp = req.send()?;
        let status = resp.status().as_u16();
        if status == 404 {
            return Err(S3Error::NotFound(key.to_string()));
        }
        if status != 200 && status != 206 {
            let body = resp.text().unwrap_or_default();
            return Err(S3Error::Status {
                status,
                key: key.to_string(),
                body,
            });
        }
        let body = resp.bytes()?;
        self.metrics
            .bytes_downloaded
            .fetch_add(body.len() as u64, Ordering::Relaxed);
        Ok(body)
    }

    fn put_internal(
        &self,
        key: &str,
        body: Vec<u8>,
        if_none_match: Option<&str>,
        if_match: Option<&str>,
    ) -> Result<String, S3Error> {
        // Conditional PUTs (`If-None-Match` / `If-Match`) are NOT idempotent under ambiguous
        // transport/5xx errors: retrying a winning write turns it into a false 412 fence!
        // Surface the error immediately so callers can run CRC/lease recovery safely.
        if if_none_match.is_some() || if_match.is_some() {
            return self.put_once(key, &body, if_none_match, if_match);
        }
        for attempt in 0..=self.config.max_retries {
            match self.put_once(key, &body, if_none_match, if_match) {
                Ok(etag) => return Ok(etag),
                Err(e) if e.is_retryable() && attempt < self.config.max_retries => {
                    self.metrics.retries.fetch_add(1, Ordering::Relaxed);
                    std::thread::sleep(retry_backoff(attempt));
                }
                Err(e) => return Err(e),
            }
        }
        unreachable!()
    }

    fn put_once(
        &self,
        key: &str,
        body: &[u8],
        if_none_match: Option<&str>,
        if_match: Option<&str>,
    ) -> Result<String, S3Error> {
        let path = self.config.object_path(key)?;
        let host = self.config.host_header()?;
        let mut extra = Vec::new();
        if let Some(v) = if_none_match {
            extra.push(("if-none-match".to_string(), v.to_string()));
        }
        if let Some(v) = if_match {
            extra.push(("if-match".to_string(), v.to_string()));
        }
        self.config.append_session_header(&mut extra);
        let signed = sign_request(
            "PUT",
            &host,
            &path,
            &[],
            &extra,
            body,
            &self.config.access_key,
            &self.config.secret_key,
            &self.config.region,
            Utc::now(),
        );
        let url = self.config.full_url(&path, &[])?;
        let body_len = body.len() as u64;
        self.metrics.put_requests.fetch_add(1, Ordering::Relaxed);
        let mut req = self
            .http
            .put(url)
            .header("x-amz-date", signed.amz_date)
            .header("x-amz-content-sha256", signed.content_sha256)
            .header(AUTHORIZATION, signed.authorization)
            .body(body.to_vec());
        if let Some(ref tok) = self.config.session_token {
            req = req.header("x-amz-security-token", tok);
        }
        if let Some(v) = if_none_match {
            req = req.header(IF_NONE_MATCH, v);
        }
        if let Some(v) = if_match {
            req = req.header(IF_MATCH, v);
        }
        let resp = req.send()?;
        let status = resp.status().as_u16();
        if status == 412 || status == 409 {
            self.metrics
                .precondition_failures
                .fetch_add(1, Ordering::Relaxed);
            return Err(S3Error::PreconditionFailed(key.to_string()));
        }
        if status != 200 && status != 201 {
            let err_body = resp.text().unwrap_or_default();
            return Err(S3Error::Status {
                status,
                key: key.to_string(),
                body: err_body,
            });
        }
        self.metrics
            .bytes_uploaded
            .fetch_add(body_len, Ordering::Relaxed);
        let etag = resp
            .headers()
            .get(ETAG)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_string();
        Ok(etag)
    }

    pub fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.put_internal(key, body, None, None)
    }

    pub fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.put_internal(key, body, Some("*"), None)
    }

    pub fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        self.put_internal(key, body, None, Some(etag))
    }

    /// Native server-side S3/R2 `CopyObject` (`PUT` + `x-amz-copy-source`) — copies objects
    /// inside the bucket with zero client download/upload bandwidth!
    pub fn copy_object(&self, src_key: &str, dst_key: &str) -> Result<String, S3Error> {
        for attempt in 0..=self.config.max_retries {
            match self.copy_object_once(src_key, dst_key) {
                Ok(etag) => return Ok(etag),
                Err(e) if e.is_retryable() && attempt < self.config.max_retries => {
                    self.metrics.retries.fetch_add(1, Ordering::Relaxed);
                    std::thread::sleep(retry_backoff(attempt));
                }
                Err(e) => return Err(e),
            }
        }
        unreachable!()
    }

    fn copy_object_once(&self, src_key: &str, dst_key: &str) -> Result<String, S3Error> {
        let path = self.config.object_path(dst_key)?;
        let clean_src = S3Config::validate_and_normalize_key(src_key)?;
        let host = self.config.host_header()?;
        let encoded_src = format!(
            "/{}/{}",
            uri_encode(&self.config.bucket, true),
            uri_encode(&clean_src, false)
        );
        let mut extra: Vec<(String, String)> =
            vec![("x-amz-copy-source".to_string(), encoded_src.clone())];
        self.config.append_session_header(&mut extra);
        let signed = sign_request(
            "PUT",
            &host,
            &path,
            &[],
            &extra,
            &[],
            &self.config.access_key,
            &self.config.secret_key,
            &self.config.region,
            Utc::now(),
        );
        let url = self.config.full_url(&path, &[])?;
        self.metrics.put_requests.fetch_add(1, Ordering::Relaxed);
        let mut req = self
            .http
            .put(url)
            .header("x-amz-date", signed.amz_date)
            .header("x-amz-content-sha256", signed.content_sha256)
            .header("x-amz-copy-source", &encoded_src)
            .header(AUTHORIZATION, signed.authorization);
        if let Some(ref tok) = self.config.session_token {
            req = req.header("x-amz-security-token", tok);
        }
        let resp = req.body(Vec::new()).send()?;
        let status = resp.status();
        let headers = resp.headers().clone();
        let resp_body = resp.text().unwrap_or_default();
        if !status.is_success() {
            return Err(S3Error::Status {
                status: status.as_u16(),
                key: dst_key.to_string(),
                body: resp_body,
            });
        }
        let etag = headers
            .get(ETAG)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_string();
        Ok(etag)
    }

    pub fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        for attempt in 0..=self.config.max_retries {
            match self.delete_object_once(key) {
                Ok(()) => return Ok(()),
                Err(e) if e.is_retryable() && attempt < self.config.max_retries => {
                    self.metrics.retries.fetch_add(1, Ordering::Relaxed);
                    std::thread::sleep(retry_backoff(attempt));
                }
                Err(e) => return Err(e),
            }
        }
        unreachable!()
    }

    fn delete_object_once(&self, key: &str) -> Result<(), S3Error> {
        let path = self.config.object_path(key)?;
        let host = self.config.host_header()?;
        let mut extra = Vec::new();
        self.config.append_session_header(&mut extra);
        let signed = sign_request(
            "DELETE",
            &host,
            &path,
            &[],
            &extra,
            &[],
            &self.config.access_key,
            &self.config.secret_key,
            &self.config.region,
            Utc::now(),
        );
        let url = self.config.full_url(&path, &[])?;
        self.metrics.delete_requests.fetch_add(1, Ordering::Relaxed);
        let mut req = self
            .http
            .delete(url)
            .header("x-amz-date", signed.amz_date)
            .header("x-amz-content-sha256", signed.content_sha256)
            .header(AUTHORIZATION, signed.authorization);
        if let Some(ref tok) = self.config.session_token {
            req = req.header("x-amz-security-token", tok);
        }
        let resp = req.send()?;
        let status = resp.status().as_u16();
        if status == 204 || status == 200 || status == 404 {
            Ok(())
        } else {
            let body = resp.text().unwrap_or_default();
            Err(S3Error::Status {
                status,
                key: key.to_string(),
                body,
            })
        }
    }

    pub fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
        self.list_prefix_after(prefix, None)
    }

    pub fn list_prefix_after(
        &self,
        prefix: &str,
        start_after: Option<&str>,
    ) -> Result<Vec<ListedObject>, S3Error> {
        const MAX_LIST_PAGES: usize = 10_000;
        let mut results = Vec::new();
        let mut continuation: Option<String> = None;
        let mut seen_tokens = std::collections::HashSet::new();
        let mut pages = 0usize;
        loop {
            pages += 1;
            if pages > MAX_LIST_PAGES {
                return Err(S3Error::Config(format!(
                    "S3 ListObjectsV2 pagination exceeded {MAX_LIST_PAGES} pages for prefix {prefix:?}"
                )));
            }
            let (page, next_token) = {
                let mut res = None;
                let sa = if continuation.is_none() {
                    start_after
                } else {
                    None
                };
                for attempt in 0..=self.config.max_retries {
                    match self.list_prefix_page(prefix, sa, continuation.as_deref()) {
                        Ok(pair) => {
                            res = Some(pair);
                            break;
                        }
                        Err(e) if e.is_retryable() && attempt < self.config.max_retries => {
                            self.metrics.retries.fetch_add(1, Ordering::Relaxed);
                            std::thread::sleep(retry_backoff(attempt));
                        }
                        Err(e) => return Err(e),
                    }
                }
                res.unwrap()
            };
            for obj in page {
                if !obj.key.starts_with(prefix) {
                    return Err(S3Error::Config(format!(
                        "S3 ListObjectsV2 returned out-of-prefix key {:?} for requested prefix {:?}",
                        obj.key, prefix
                    )));
                }
                results.push(obj);
            }
            match next_token {
                Some(t) if !t.is_empty() => {
                    if !seen_tokens.insert(t.clone()) {
                        return Err(S3Error::Config(format!(
                            "S3 ListObjectsV2 repeated continuation token for prefix {prefix:?}"
                        )));
                    }
                    continuation = Some(t);
                }
                _ => break,
            }
        }
        Ok(results)
    }

    fn list_prefix_page(
        &self,
        prefix: &str,
        start_after: Option<&str>,
        continuation: Option<&str>,
    ) -> Result<(Vec<ListedObject>, Option<String>), S3Error> {
        let path = self.config.bucket_path();
        let host = self.config.host_header()?;
        let mut query = vec![
            ("list-type".to_string(), "2".to_string()),
            ("prefix".to_string(), prefix.to_string()),
        ];
        if let Some(sa) = start_after {
            query.push(("start-after".to_string(), sa.to_string()));
        }
        if let Some(token) = continuation {
            query.push(("continuation-token".to_string(), token.to_string()));
        }
        let mut extra = Vec::new();
        self.config.append_session_header(&mut extra);
        let signed = sign_request(
            "GET",
            &host,
            &path,
            &query,
            &extra,
            &[],
            &self.config.access_key,
            &self.config.secret_key,
            &self.config.region,
            Utc::now(),
        );
        let url = self.config.full_url(&path, &query)?;
        let mut req = self
            .http
            .get(url)
            .header("x-amz-date", signed.amz_date)
            .header("x-amz-content-sha256", signed.content_sha256)
            .header(AUTHORIZATION, signed.authorization);
        if let Some(ref tok) = self.config.session_token {
            req = req.header("x-amz-security-token", tok);
        }
        let resp = req.send()?;
        let status = resp.status().as_u16();
        let xml = resp.text().unwrap_or_default();
        if status != 200 {
            return Err(S3Error::Status {
                status,
                key: prefix.to_string(),
                body: xml,
            });
        }
        Ok(parse_list_v2_xml(&xml))
    }

    /// Synchronous bucket self-test verifying `ensure_bucket`, `If-None-Match: *` create + 412 fence,
    /// `If-Match` CAS + stale 412 rejection, HTTP Range 206 read, DELETE, and live RTTs.
    pub fn doctor_check(&self) -> DoctorReport {
        let mut report = DoctorReport {
            ok: false,
            endpoint: self.config.endpoint.clone(),
            bucket: self.config.bucket.clone(),
            region: self.config.region.clone(),
            force_path_style: self.config.force_path_style,
            bucket_ok: false,
            if_none_match_create_ok: false,
            if_none_match_412_fence_ok: false,
            if_match_cas_ok: false,
            if_match_stale_412_ok: false,
            range_read_ok: false,
            delete_ok: false,
            put_rtt_ms: 0,
            range_rtt_ms: 0,
            error: None,
        };

        let probe_key = format!("_ephemeral_doctor/{}.probe", uuid::Uuid::new_v4());
        if let Err(e) = self.ensure_bucket() {
            report.error = Some(format!("ensure_bucket failed: {e}"));
            return report;
        }
        report.bucket_ok = true;

        let t0 = Instant::now();
        let etag1 = match self.put_if_none_match(&probe_key, b"0123456789abcdef".to_vec()) {
            Ok(et) => {
                report.put_rtt_ms = t0.elapsed().as_millis() as u64;
                report.if_none_match_create_ok = true;
                et
            }
            Err(e) => {
                report.error = Some(format!("put_if_none_match create failed: {e}"));
                return report;
            }
        };

        match self.put_if_none_match(&probe_key, b"overwrite-attempt".to_vec()) {
            Err(S3Error::PreconditionFailed(_)) => report.if_none_match_412_fence_ok = true,
            Ok(_) => {
                report.error = Some(
                    "CRITICAL: S3 endpoint ignored If-None-Match: * and allowed overwrite!"
                        .to_string(),
                );
                let _ = self.delete_object(&probe_key);
                return report;
            }
            Err(e) => {
                report.error = Some(format!("put_if_none_match 412 probe failed: {e}"));
                let _ = self.delete_object(&probe_key);
                return report;
            }
        }

        match self.put_if_match(&probe_key, b"ABCDEFGHIJKLMNOP".to_vec(), &etag1) {
            Ok(_) => report.if_match_cas_ok = true,
            Err(e) => {
                report.error = Some(format!("put_if_match valid CAS failed: {e}"));
                let _ = self.delete_object(&probe_key);
                return report;
            }
        }

        match self.put_if_match(&probe_key, b"stale-write".to_vec(), &etag1) {
            Err(S3Error::PreconditionFailed(_)) => report.if_match_stale_412_ok = true,
            Ok(_) => {
                report.error = Some(
                    "CRITICAL: S3 endpoint ignored stale If-Match ETag and allowed overwrite!"
                        .to_string(),
                );
                let _ = self.delete_object(&probe_key);
                return report;
            }
            Err(e) => {
                report.error = Some(format!("put_if_match stale probe failed: {e}"));
                let _ = self.delete_object(&probe_key);
                return report;
            }
        }

        let t1 = Instant::now();
        match self.get_range(&probe_key, 4, 9) {
            Ok(slice) if slice.as_ref() == b"EFGHIJ" => {
                report.range_rtt_ms = t1.elapsed().as_millis() as u64;
                report.range_read_ok = true;
            }
            Ok(slice) => {
                report.error = Some(format!("unexpected range slice: {:?}", slice));
                let _ = self.delete_object(&probe_key);
                return report;
            }
            Err(e) => {
                report.error = Some(format!("get_range failed: {e}"));
                let _ = self.delete_object(&probe_key);
                return report;
            }
        }

        match self.delete_object(&probe_key) {
            Ok(()) => report.delete_ok = true,
            Err(e) => {
                report.error = Some(format!("delete_object failed: {e}"));
                return report;
            }
        }

        report.ok = report.bucket_ok
            && report.if_none_match_create_ok
            && report.if_none_match_412_fence_ok
            && report.if_match_cas_ok
            && report.if_match_stale_412_ok
            && report.range_read_ok
            && report.delete_ok;
        report
    }
}

fn extract_tag<'a>(slice: &'a str, tag: &str) -> Option<&'a str> {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let start = slice.find(&open)? + open.len();
    let end = slice[start..].find(&close)? + start;
    Some(&slice[start..end])
}

fn unescape_xml(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut rest = s;
    while let Some(amp) = rest.find('&') {
        out.push_str(&rest[..amp]);
        let after = &rest[amp..];
        if let Some(rem) = after.strip_prefix("&amp;") {
            out.push('&');
            rest = rem;
        } else if let Some(rem) = after.strip_prefix("&lt;") {
            out.push('<');
            rest = rem;
        } else if let Some(rem) = after.strip_prefix("&gt;") {
            out.push('>');
            rest = rem;
        } else if let Some(rem) = after.strip_prefix("&quot;") {
            out.push('"');
            rest = rem;
        } else if let Some(rem) = after.strip_prefix("&apos;") {
            out.push('\'');
            rest = rem;
        } else {
            out.push('&');
            rest = &after[1..];
        }
    }
    out.push_str(rest);
    out
}

fn parse_list_v2_xml(xml: &str) -> (Vec<ListedObject>, Option<String>) {
    let mut items = Vec::new();
    let mut rest = xml;
    while let Some(idx) = rest.find("<Contents>") {
        let after = &rest[idx + "<Contents>".len()..];
        let Some(end) = after.find("</Contents>") else {
            break;
        };
        let block = &after[..end];
        if let Some(key) = extract_tag(block, "Key") {
            let size = extract_tag(block, "Size")
                .and_then(|s| s.parse::<u64>().ok())
                .unwrap_or(0);
            let etag = extract_tag(block, "ETag")
                .map(unescape_xml)
                .unwrap_or_default();
            items.push(ListedObject {
                key: unescape_xml(key),
                size,
                etag,
            });
        }
        rest = &after[end + "</Contents>".len()..];
    }
    let explicitly_not_truncated = extract_tag(xml, "IsTruncated")
        .map(|v| v.trim().eq_ignore_ascii_case("false"))
        .unwrap_or(false);
    let next_token = if explicitly_not_truncated {
        None
    } else {
        extract_tag(xml, "NextContinuationToken").map(unescape_xml)
    };
    (items, next_token)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg(endpoint: &str, force_path_style: bool) -> S3Config {
        S3Config {
            endpoint: endpoint.to_string(),
            bucket: "my-bucket".to_string(),
            region: "us-east-1".to_string(),
            access_key: "ak".to_string(),
            secret_key: "sk".to_string(),
            session_token: None,
            force_path_style,
            connect_timeout_ms: 5000,
            request_timeout_ms: 30000,
            max_retries: 2,
        }
    }

    #[test]
    fn virtual_hosted_and_path_style_routing() {
        let vh = cfg("https://s3.us-east-1.amazonaws.com", false);
        assert_eq!(vh.host_header().unwrap(), "my-bucket.s3.us-east-1.amazonaws.com");
        assert_eq!(vh.bucket_path(), "/");
        assert_eq!(vh.object_path("app/ltx/0001.ltx").unwrap(), "/app/ltx/0001.ltx");
        assert_eq!(
            vh.full_url(&vh.object_path("a/b c.ltx").unwrap(), &[]).unwrap(),
            "https://my-bucket.s3.us-east-1.amazonaws.com/a/b%20c.ltx"
        );

        let ps = cfg("https://acct.r2.cloudflarestorage.com", true);
        assert_eq!(ps.host_header().unwrap(), "acct.r2.cloudflarestorage.com");
        assert_eq!(ps.bucket_path(), "/my-bucket");
        assert_eq!(ps.object_path("app/ltx/0001.ltx").unwrap(), "/my-bucket/app/ltx/0001.ltx");
        assert_eq!(
            ps.full_url(
                &ps.bucket_path(),
                &[
                    ("list-type".into(), "2".into()),
                    ("prefix".into(), "app/ltx/".into()),
                    ("start-after".into(), "app/ltx/0001.ltx".into()),
                ]
            )
            .unwrap(),
            "https://acct.r2.cloudflarestorage.com/my-bucket?list-type=2&prefix=app%2Fltx%2F&start-after=app%2Fltx%2F0001.ltx"
        );
        assert_eq!(
            ps.object_path("./litebucket.sqlite/manifest.json").unwrap(),
            "/my-bucket/litebucket.sqlite/manifest.json"
        );
        assert_eq!(
            vh.object_path("./litebucket.sqlite/manifest.json").unwrap(),
            "/litebucket.sqlite/manifest.json"
        );
        assert!(ps.object_path("../escape/manifest.json").is_err());
        assert!(ps.object_path("tenants/acme/../../other/manifest.json").is_err());
        assert!(ps.object_path("tenants\\acme\\manifest.json").is_err());
    }

    #[test]
    fn parse_list_v2_xml_handles_pagination_and_entities() {
        let xml = r#"<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult>
  <IsTruncated>true</IsTruncated>
  <NextContinuationToken>tok&amp;1+2</NextContinuationToken>
  <Contents>
    <Key>app/ltx/0000000000000001.ltx</Key>
    <Size>8264</Size>
    <ETag>&quot;abc123&quot;</ETag>
  </Contents>
  <Contents>
    <Key>app/a&amp;b/0000000000000002.ltx</Key>
    <Size>4164</Size>
    <ETag>&quot;def456&quot;</ETag>
  </Contents>
</ListBucketResult>"#;
        let (items, next) = parse_list_v2_xml(xml);
        assert_eq!(next.as_deref(), Some("tok&1+2"));
        assert_eq!(items.len(), 2);
        assert_eq!(items[0].key, "app/ltx/0000000000000001.ltx");
        assert_eq!(items[0].size, 8264);
        assert_eq!(items[0].etag, "\"abc123\"");
        assert_eq!(items[1].key, "app/a&b/0000000000000002.ltx");
    }

    #[test]
    fn retryable_error_classification() {
        assert!(!S3Error::PreconditionFailed("k".into()).is_retryable());
        assert!(!S3Error::NotFound("k".into()).is_retryable());
        assert!(!S3Error::Status { status: 403, key: "k".into(), body: "".into() }.is_retryable());
        assert!(S3Error::Status { status: 503, key: "k".into(), body: "".into() }.is_retryable());
        assert!(S3Error::Status { status: 429, key: "k".into(), body: "".into() }.is_retryable());
    }

    #[test]
    fn security_s3_config_validation_and_xml_hardening() {
        // 1. Reject CR/LF/userinfo/traversal in endpoint and bucket
        let bad_ep = cfg("https://user:pass@s3.example.com", true);
        assert!(bad_ep.validate().is_err());
        let crlf_ep = cfg("https://s3.example.com\r\nX-Evil: 1", true);
        assert!(crlf_ep.validate().is_err());

        let mut bad_bucket = cfg("https://s3.example.com", true);
        bad_bucket.bucket = "foo/../bar".into();
        assert!(bad_bucket.validate().is_err());
        bad_bucket.bucket = "foo\r\nbar".into();
        assert!(bad_bucket.validate().is_err());

        // 2. Single-pass XML unescape must NOT double-unescape `&amp;lt;` into `<`
        assert_eq!(unescape_xml("a&amp;lt;b&amp;amp;c"), "a&lt;b&amp;c");
        assert_eq!(unescape_xml("&lt;tag&gt;&quot;&apos;"), "<tag>\"'");

        // 3. Respect <IsTruncated>false</IsTruncated> even if a stray NextContinuationToken appears
        let not_trunc = r#"<ListBucketResult>
          <IsTruncated>false</IsTruncated>
          <NextContinuationToken>should-be-ignored</NextContinuationToken>
          <Contents><Key>app/ltx/0000000000000001.ltx</Key><Size>100</Size><ETag>&quot;e1&quot;</ETag></Contents>
        </ListBucketResult>"#;
        let (items, next) = parse_list_v2_xml(not_trunc);
        assert_eq!(items.len(), 1);
        assert_eq!(next, None);
    }

    #[test]
    fn from_lookup_isolates_litebucket_from_aws_and_ignores_cdn_urls() {
        let lookup = |pairs: &[(&str, &str)]| {
            let map: std::collections::HashMap<String, String> = pairs
                .iter()
                .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
                .collect();
            S3Config::from_lookup(move |k| map.get(k).cloned())
        };

        // 1. Dedicated LITEBUCKET_* for R2 must NOT inherit unrelated AWS_REGION or AWS_SESSION_TOKEN!
        let r2 = lookup(&[
            ("AWS_REGION", "us-west-2"),
            ("AWS_ACCESS_KEY_ID", "aws-sts-key"),
            ("AWS_SECRET_ACCESS_KEY", "aws-sts-secret"),
            ("AWS_SESSION_TOKEN", "aws-sts-token"),
            ("AWS_BUCKET", "user-uploads"),
            ("LITEBUCKET_ENDPOINT", "https://acct123.r2.cloudflarestorage.com"),
            ("LITEBUCKET_BUCKET", "sqlite-prod"),
            ("LITEBUCKET_ACCESS_KEY_ID", "r2-key"),
            ("LITEBUCKET_SECRET_ACCESS_KEY", "r2-secret"),
        ])
        .unwrap();
        assert_eq!(r2.bucket, "sqlite-prod");
        assert_eq!(r2.region, "auto");
        assert_eq!(r2.access_key, "r2-key");
        assert_eq!(r2.session_token, None);
        assert!(r2.force_path_style);

        // 2. Dedicated LITEBUCKET_* for AWS S3 must NOT inherit an unrelated R2 AWS_ENDPOINT_URL!
        let aws_isolated = lookup(&[
            ("AWS_ENDPOINT_URL", "https://acct999.r2.cloudflarestorage.com"),
            ("AWS_REGION", "auto"),
            ("AWS_ACCESS_KEY_ID", "r2-uploads-key"),
            ("AWS_SECRET_ACCESS_KEY", "r2-uploads-secret"),
            ("LITEBUCKET_BUCKET", "aws-sqlite-prod"),
            ("LITEBUCKET_ACCESS_KEY_ID", "aws-db-key"),
            ("LITEBUCKET_SECRET_ACCESS_KEY", "aws-db-secret"),
        ])
        .unwrap();
        assert_eq!(aws_isolated.endpoint, "https://s3.us-east-1.amazonaws.com");
        assert_eq!(aws_isolated.region, "us-east-1");
        assert!(!aws_isolated.force_path_style);

        // 3. Public CDN URLs (AWS_URL / FILESYSTEM_URL) must NOT hijack the S3 API endpoint!
        let cdn = lookup(&[
            ("AWS_URL", "https://cdn.example.com"),
            ("FILESYSTEM_URL", "https://pub-123.r2.dev"),
            ("LITEBUCKET_BUCKET", "my-aws-db"),
            ("AWS_ACCESS_KEY_ID", "ak"),
            ("AWS_SECRET_ACCESS_KEY", "sk"),
        ])
        .unwrap();
        assert_eq!(cdn.endpoint, "https://s3.us-east-1.amazonaws.com");
        assert_eq!(cdn.region, "us-east-1");
        assert!(!cdn.force_path_style);

        // 4. Half-configured dedicated LITEBUCKET_ACCESS_KEY_ID must fail fast instead of mixing with AWS_SECRET_ACCESS_KEY!
        let half = lookup(&[
            ("LITEBUCKET_BUCKET", "my-db"),
            ("LITEBUCKET_ACCESS_KEY_ID", "lb-only-key"),
            ("AWS_SECRET_ACCESS_KEY", "unrelated-aws-secret"),
        ]);
        assert!(half.is_err());

        // 5. Bucket-qualified AWS endpoint must not double-prepend the bucket in Host header!
        let mut prequalified = cfg("https://my-bucket.s3.us-east-1.amazonaws.com", false);
        prequalified.bucket = "my-bucket".into();
        assert_eq!(
            prequalified.host_header().unwrap(),
            "my-bucket.s3.us-east-1.amazonaws.com"
        );

        // 6. Hostname-only matching (substring in path does not fool AWS/R2 detection)
        assert!(!S3Config::host_is_aws("evil-amazonaws.com"));
        assert!(S3Config::host_is_aws("s3.us-east-1.amazonaws.com"));
        assert!(!S3Config::host_is_r2("evil-r2.cloudflarestorage.com"));
        assert!(S3Config::host_is_r2("acct.eu.r2.cloudflarestorage.com"));
    }
}
