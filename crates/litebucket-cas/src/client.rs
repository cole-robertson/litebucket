use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use base64::Engine as _;
use bytes::Bytes;
use chrono::Utc;
use reqwest::header::{AUTHORIZATION, CONTENT_LENGTH, CONTENT_RANGE, ETAG, HeaderMap, HeaderName, IF_MATCH, IF_NONE_MATCH, RANGE};
use serde::Serialize;
use thiserror::Error;

use crate::answer;
use crate::clients::{Uploader, new_blocking_http_client};
use crate::credentials::{
    AwsCredentials, CredentialProvider, DYNAMIC_IAM_ACCESS_KEY_SENTINEL, DynamicCredentialSource,
    detect_dynamic_source_from_lookup, is_expired_token_error,
};
use crate::fork::{MadeIn, PerProcess};
use crate::on_the_way::StillOnTheWay;
use crate::patience;
use crate::questions::{Answer, NO_SIGN_FOR, Question, Questions};
use crate::settings::yes_or_no;
use crate::sigv4::{sign_request, uri_encode};
use crate::threads::{Names, beside};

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
            .field("endpoint", &answer::address(&self.endpoint))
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
        let rest = if let Some((_, r)) = endpoint.split_once("://") {
            r
        } else {
            endpoint
        };
        let authority = rest.split(['/', '?', '#']).next().unwrap_or(rest);
        let host = if let Some(after_lbracket) = authority.strip_prefix('[') {
            after_lbracket
                .split(']')
                .next()
                .unwrap_or(after_lbracket)
        } else {
            authority.split(':').next().unwrap_or(authority)
        };
        host.to_ascii_lowercase()
    }

    fn host_is_r2(host_lower: &str) -> bool {
        host_lower == "r2.cloudflarestorage.com"
            || host_lower.ends_with(".r2.cloudflarestorage.com")
            || host_lower == "laravel.cloud"
            || host_lower.ends_with(".laravel.cloud")
    }

    fn host_is_aws(host_lower: &str) -> bool {
        host_lower == "amazonaws.com"
            || host_lower.ends_with(".amazonaws.com")
            || host_lower == "amazonaws.com.cn"
            || host_lower.ends_with(".amazonaws.com.cn")
    }

    fn infer_aws_region_from_host(host_lower: &str) -> Option<String> {
        let prefix = host_lower
            .strip_suffix(".amazonaws.com.cn")
            .or_else(|| host_lower.strip_suffix(".amazonaws.com"))?;
        let labels: Vec<&str> = prefix.split('.').filter(|s| !s.is_empty()).collect();
        let last = *labels.last()?;
        let looks_like_region = |s: &str| -> bool {
            !matches!(
                s,
                "s3" | "dualstack"
                    | "fips"
                    | "accelerate"
                    | "external-1"
                    | "s3-accelerate"
                    | "s3-control"
                    | "s3-accesspoint"
                    | "s3-outposts"
            ) && s.contains('-')
                && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
        };
        if labels.len() >= 2
            && labels[..labels.len() - 1]
                .iter()
                .any(|&l| l == "s3" || l == "s3-fips")
            && looks_like_region(last)
        {
            return Some(last.to_string());
        }
        if let Some(rem) = last.strip_prefix("s3-")
            && looks_like_region(rem)
        {
            return Some(rem.to_string());
        }
        None
    }

    /// Load S3 / Cloudflare R2 / Laravel Cloud Object Storage configuration from environment
    /// variables. Recognizes `LITEBUCKET_*`, `S3_*`, `LITESTREAM_*`, Laravel Cloud
    /// `FILESYSTEM_*`, standard `AWS_*`, and Laravel Cloud's injected `LARAVEL_CLOUD_DISK_CONFIG`
    /// JSON array (selecting `LITEBUCKET_DISK`, then `is_default: true`, then `FILESYSTEM_DISK`,
    /// then `"s3"`, then the first attached bucket).
    ///
    /// **Credential isolation:** when dedicated `LITEBUCKET_*`, `S3_*`, `LITESTREAM_*`, or
    /// `FILESYSTEM_*` variables are set, LiteBucket scopes endpoint, region, session token, and
    /// path-style defaults cleanly so unrelated `AWS_*` settings from other AWS services (SES,
    /// Bedrock, user uploads) never bleed across namespaces.
    ///
    /// Fails fast with `S3Error::Config` when required settings (`endpoint`, `bucket`,
    /// `access_key`, `secret_key`) are missing or half-configured — set `LITEBUCKET_DEV_DEFAULTS=1`
    /// (or call [`S3Config::local_dev`]) for local dev defaults.
    pub fn from_env() -> Result<Self, S3Error> {
        crate::settings::say_what_is_wrong();
        Self::from_lookup(|name| std::env::var(name).ok())
    }

    /// Pure lookup-based constructor (used by [`Self::from_env`] and unit tests).
    pub(crate) fn from_lookup<F>(get: F) -> Result<Self, S3Error>
    where
        F: Fn(&str) -> Option<String>,
    {
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        enum CredNamespace {
            LiteBucket,
            S3,
            Litestream,
            Filesystem,
            Aws,
            LaravelCloud,
            DevDefaults,
        }

        #[derive(serde::Deserialize)]
        struct LaravelCloudDiskEntry {
            #[serde(default)]
            disk: String,
            bucket: String,
            endpoint: String,
            access_key_id: String,
            access_key_secret: String,
            #[serde(default)]
            region: Option<String>,
            #[serde(default)]
            is_default: bool,
        }

        #[derive(serde::Deserialize)]
        #[serde(untagged)]
        enum LaravelCloudDiskConfigRaw {
            List(Vec<LaravelCloudDiskEntry>),
            Single(LaravelCloudDiskEntry),
        }

        let parse_laravel_cloud_disk = |raw: &str| -> Result<Option<LaravelCloudDiskEntry>, S3Error> {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                return Ok(None);
            }
            let parsed: LaravelCloudDiskConfigRaw = serde_json::from_str(trimmed).map_err(|e| {
                S3Error::Config(format!("invalid LARAVEL_CLOUD_DISK_CONFIG JSON: {e}"))
            })?;
            let disks = match parsed {
                LaravelCloudDiskConfigRaw::List(v) => v,
                LaravelCloudDiskConfigRaw::Single(one) => vec![one],
            };
            if disks.is_empty() {
                return Ok(None);
            }
            let chosen = if let Some((_, wanted)) =
                Self::first_non_empty_from(&get, &["LITEBUCKET_DISK", "LITEBUCKET_CLOUD_DISK"])
            {
                disks
                    .into_iter()
                    .find(|d| d.disk.trim() == wanted)
                    .ok_or_else(|| {
                        S3Error::Config(format!(
                            "disk {wanted:?} not found in LARAVEL_CLOUD_DISK_CONFIG"
                        ))
                    })?
            } else if let Some(idx) = disks.iter().rposition(|d| d.is_default) {
                disks.into_iter().nth(idx).unwrap()
            } else if let Some((_, fs_disk)) = Self::first_non_empty_from(&get, &["FILESYSTEM_DISK"])
                && let Some(idx) = disks.iter().position(|d| d.disk.trim() == fs_disk)
            {
                disks.into_iter().nth(idx).unwrap()
            } else if let Some(idx) = disks.iter().position(|d| d.disk.trim() == "s3") {
                disks.into_iter().nth(idx).unwrap()
            } else {
                disks.into_iter().next().unwrap()
            };
            if chosen.access_key_id.trim().is_empty()
                || chosen.access_key_secret.trim().is_empty()
                || chosen.bucket.trim().is_empty()
                || chosen.endpoint.trim().is_empty()
            {
                return Err(S3Error::Config(format!(
                    "LARAVEL_CLOUD_DISK_CONFIG disk {:?} is missing required bucket/endpoint/access_key_id/access_key_secret fields",
                    chosen.disk
                )));
            }
            Ok(Some(chosen))
        };

        let allow_dev_defaults = get("LITEBUCKET_DEV_DEFAULTS")
            .is_some_and(|v| yes_or_no(&v) == Some(true));

        // 1. Determine the winning credential namespace (first namespace with either access_key or
        //    secret_key set) and fail fast on any half-configured namespace instead of falling
        //    through to mix keys with `AWS_*`.
        let cred_namespaces = [
            (
                CredNamespace::LiteBucket,
                "LITEBUCKET_ACCESS_KEY_ID",
                "LITEBUCKET_SECRET_ACCESS_KEY",
            ),
            (
                CredNamespace::S3,
                "S3_ACCESS_KEY_ID",
                "S3_SECRET_ACCESS_KEY",
            ),
            (
                CredNamespace::Litestream,
                "LITESTREAM_ACCESS_KEY_ID",
                "LITESTREAM_SECRET_ACCESS_KEY",
            ),
            (
                CredNamespace::Filesystem,
                "FILESYSTEM_ACCESS_KEY_ID",
                "FILESYSTEM_SECRET_ACCESS_KEY",
            ),
            (
                CredNamespace::Aws,
                "AWS_ACCESS_KEY_ID",
                "AWS_SECRET_ACCESS_KEY",
            ),
        ];

        let mut resolved_creds: Option<(CredNamespace, String, String)> = None;
        for (ns, ak_var, sk_var) in cred_namespaces {
            let ak = Self::first_non_empty_from(&get, &[ak_var]).map(|(_, v)| v);
            let sk = Self::first_non_empty_from(&get, &[sk_var]).map(|(_, v)| v);
            match (ak, sk) {
                (Some(a), Some(s)) => {
                    resolved_creds = Some((ns, a, s));
                    break;
                }
                (Some(_), None) => {
                    return Err(S3Error::Config(format!(
                        "{ak_var} is set without {sk_var}"
                    )));
                }
                (None, Some(_)) => {
                    return Err(S3Error::Config(format!(
                        "{sk_var} is set without {ak_var}"
                    )));
                }
                (None, None) => {}
            }
        }
        let mut laravel_cloud_disk: Option<LaravelCloudDiskEntry> = None;
        if resolved_creds.is_none()
            && let Some((_, raw_lc)) =
                Self::first_non_empty_from(&get, &["LARAVEL_CLOUD_DISK_CONFIG"])
            && let Some(disk) = parse_laravel_cloud_disk(&raw_lc)?
        {
            resolved_creds = Some((
                CredNamespace::LaravelCloud,
                disk.access_key_id.trim().to_string(),
                disk.access_key_secret.trim().to_string(),
            ));
            laravel_cloud_disk = Some(disk);
        }

        // Dynamic AWS IAM credentials (ECS Task Roles, EKS IRSA Web Identity, EC2 IMDSv2).
        if resolved_creds.is_none() {
            let region_hint = Self::first_non_empty_from(
                &get,
                &["LITEBUCKET_REGION", "AWS_REGION", "AWS_DEFAULT_REGION"],
            )
            .map(|(_, v)| v)
            .unwrap_or_else(|| "us-east-1".to_string());
            if let Some(dyn_src) = detect_dynamic_source_from_lookup(&get, &region_hint)? {
                let encoded = serde_json::to_string(&dyn_src)?;
                resolved_creds = Some((
                    CredNamespace::Aws,
                    DYNAMIC_IAM_ACCESS_KEY_SENTINEL.to_string(),
                    encoded,
                ));
            }
        }

        let (cred_ns, access_key, secret_key) = resolved_creds
            .or_else(|| {
                allow_dev_defaults.then(|| {
                    (
                        CredNamespace::DevDefaults,
                        "lsadmin".to_string(),
                        "lsadminsecret".to_string(),
                    )
                })
            })
            .ok_or_else(|| {
                S3Error::Config(
                    "missing S3 credentials: set LITEBUCKET_ACCESS_KEY_ID/LITEBUCKET_SECRET_ACCESS_KEY, AWS_ACCESS_KEY_ID/AWS_SECRET_ACCESS_KEY, FILESYSTEM_ACCESS_KEY_ID/FILESYSTEM_SECRET_ACCESS_KEY, or LARAVEL_CLOUD_DISK_CONFIG"
                        .to_string(),
                )
            })?;

        // Scope bucket lookup to the winning credential namespace so dedicated `LITEBUCKET_*`,
        // `S3_*`, `LITESTREAM_*`, `FILESYSTEM_*`, or `LARAVEL_CLOUD_DISK_CONFIG` credentials never
        // silently bleed `AWS_BUCKET` (while still honoring `LITEBUCKET_BUCKET` as an explicit
        // override, including the common 3-env AWS setup `LITEBUCKET_BUCKET` + `AWS_ACCESS_KEY_ID`
        // + `AWS_SECRET_ACCESS_KEY`).
        let bucket_vars: &[&str] = match cred_ns {
            CredNamespace::LiteBucket => &["LITEBUCKET_BUCKET"],
            CredNamespace::S3 => &["LITEBUCKET_BUCKET", "S3_BUCKET"],
            CredNamespace::Litestream => &[
                "LITEBUCKET_BUCKET",
                "LITESTREAM_BUCKET",
                "LITESTREAM_REPLICA_BUCKET",
            ],
            CredNamespace::Filesystem => &["LITEBUCKET_BUCKET", "FILESYSTEM_BUCKET"],
            CredNamespace::LaravelCloud => &["LITEBUCKET_BUCKET"],
            CredNamespace::Aws | CredNamespace::DevDefaults => &[
                "LITEBUCKET_BUCKET",
                "S3_BUCKET",
                "LITESTREAM_BUCKET",
                "LITESTREAM_REPLICA_BUCKET",
                "FILESYSTEM_BUCKET",
                "AWS_BUCKET",
            ],
        };
        let bucket = Self::first_non_empty_from(&get, bucket_vars)
            .map(|(_, v)| v)
            .or_else(|| laravel_cloud_disk.as_ref().map(|d| d.bucket.trim().to_string()))
            .or_else(|| allow_dev_defaults.then(|| "frontier".to_string()))
            .ok_or_else(|| {
                S3Error::Config(
                    "missing S3 bucket: set LITEBUCKET_BUCKET (or matching namespace bucket env var)"
                        .to_string(),
                )
            })?;

        // Match session token strictly to the namespace that supplied credentials so an unrelated
        // AWS STS `AWS_SESSION_TOKEN` is never attached to dedicated `LITEBUCKET_*` or R2 keys.
        let session_token_vars: &[&str] = match cred_ns {
            CredNamespace::LiteBucket => &["LITEBUCKET_SESSION_TOKEN"],
            CredNamespace::S3 => &["S3_SESSION_TOKEN"],
            CredNamespace::Litestream => &["LITESTREAM_SESSION_TOKEN"],
            CredNamespace::Filesystem => &["FILESYSTEM_SESSION_TOKEN"],
            CredNamespace::Aws => &["AWS_SESSION_TOKEN"],
            CredNamespace::LaravelCloud | CredNamespace::DevDefaults => &[],
        };
        let session_token = Self::first_non_empty_from(&get, session_token_vars).map(|(_, v)| v);

        // 2. Scope endpoint lookup to prevent unrelated `AWS_ENDPOINT_URL` from hijacking
        //    `LITEBUCKET_*`, `S3_*`, `LITESTREAM_*`, `FILESYSTEM_*`, or `LARAVEL_CLOUD_DISK_CONFIG`.
        //    Intentionally excludes `AWS_URL`, `FILESYSTEM_URL`, and `LARAVEL_CLOUD_DISK_CONFIG[].url`
        //    (public CDN asset URLs).
        let endpoint_vars: &[&str] = match cred_ns {
            CredNamespace::LiteBucket => &["LITEBUCKET_ENDPOINT"],
            CredNamespace::S3 => &["LITEBUCKET_ENDPOINT", "S3_ENDPOINT"],
            CredNamespace::Litestream => &[
                "LITEBUCKET_ENDPOINT",
                "LITESTREAM_ENDPOINT",
                "LITESTREAM_REPLICA_ENDPOINT",
            ],
            CredNamespace::Filesystem => &["LITEBUCKET_ENDPOINT", "FILESYSTEM_ENDPOINT"],
            CredNamespace::LaravelCloud => &["LITEBUCKET_ENDPOINT"],
            CredNamespace::Aws | CredNamespace::DevDefaults => &[
                "LITEBUCKET_ENDPOINT",
                "S3_ENDPOINT",
                "LITESTREAM_ENDPOINT",
                "LITESTREAM_REPLICA_ENDPOINT",
                "FILESYSTEM_ENDPOINT",
                "AWS_ENDPOINT",
                "AWS_ENDPOINT_URL_S3",
                "AWS_ENDPOINT_URL",
            ],
        };
        let explicit_endpoint = Self::first_non_empty_from(&get, endpoint_vars);
        let endpoint_ns = explicit_endpoint.as_ref().map(|(name, _)| match *name {
            "LITEBUCKET_ENDPOINT" => CredNamespace::LiteBucket,
            "S3_ENDPOINT" => CredNamespace::S3,
            "LITESTREAM_ENDPOINT" | "LITESTREAM_REPLICA_ENDPOINT" => CredNamespace::Litestream,
            "FILESYSTEM_ENDPOINT" => CredNamespace::Filesystem,
            _ => CredNamespace::Aws,
        });

        // 3. Scope region lookup cleanly:
        //    - Dedicated `LITEBUCKET_*` keys never inherit `AWS_REGION` / `AWS_DEFAULT_REGION`.
        //    - `S3_*` / `LITESTREAM_*` / `FILESYSTEM_*` / `LARAVEL_CLOUD_DISK_CONFIG` never inherit `AWS_REGION`.
        //    - `AWS_*` keys + `LITEBUCKET_ENDPOINT` honor `AWS_REGION` for non-R2 endpoints
        //      (e.g. Backblaze B2), while R2 endpoints default to `"auto"` unless `LITEBUCKET_REGION`
        //      is explicitly set.
        //    - `AWS_REGION` takes precedence over `AWS_DEFAULT_REGION`; `LITESTREAM_REGION` takes
        //      precedence over `LITESTREAM_REPLICA_REGION`.
        let region_vars: &[&str] = match cred_ns {
            CredNamespace::LiteBucket => &["LITEBUCKET_REGION"],
            CredNamespace::S3 => &["LITEBUCKET_REGION", "S3_REGION"],
            CredNamespace::Litestream => &[
                "LITEBUCKET_REGION",
                "LITESTREAM_REGION",
                "LITESTREAM_REPLICA_REGION",
            ],
            CredNamespace::Filesystem => &["LITEBUCKET_REGION", "FILESYSTEM_REGION"],
            CredNamespace::LaravelCloud => &["LITEBUCKET_REGION"],
            CredNamespace::Aws | CredNamespace::DevDefaults => match endpoint_ns {
                Some(CredNamespace::S3) => &["LITEBUCKET_REGION", "S3_REGION"],
                Some(CredNamespace::Litestream) => &[
                    "LITEBUCKET_REGION",
                    "LITESTREAM_REGION",
                    "LITESTREAM_REPLICA_REGION",
                ],
                Some(CredNamespace::Filesystem) => &["LITEBUCKET_REGION", "FILESYSTEM_REGION"],
                Some(CredNamespace::LiteBucket) => {
                    let ep_host = explicit_endpoint
                        .as_ref()
                        .map(|(_, v)| Self::endpoint_host_lower(v))
                        .unwrap_or_default();
                    if Self::host_is_r2(&ep_host) {
                        &["LITEBUCKET_REGION"]
                    } else {
                        &["LITEBUCKET_REGION", "AWS_REGION", "AWS_DEFAULT_REGION"]
                    }
                }
                Some(CredNamespace::Aws)
                | Some(CredNamespace::LaravelCloud)
                | Some(CredNamespace::DevDefaults)
                | None => &[
                    "LITEBUCKET_REGION",
                    "S3_REGION",
                    "LITESTREAM_REGION",
                    "LITESTREAM_REPLICA_REGION",
                    "FILESYSTEM_REGION",
                    "AWS_REGION",
                    "AWS_DEFAULT_REGION",
                ],
            },
        };
        let explicit_region = Self::first_non_empty_from(&get, region_vars)
            .map(|(_, v)| v)
            .or_else(|| {
                laravel_cloud_disk
                    .as_ref()
                    .and_then(|d| d.region.as_deref())
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(ToString::to_string)
            });

        let endpoint = explicit_endpoint
            .map(|(_, v)| v)
            .or_else(|| laravel_cloud_disk.as_ref().map(|d| d.endpoint.trim().to_string()))
            .or_else(|| allow_dev_defaults.then(|| "http://127.0.0.1:59000".to_string()))
            .or_else(|| {
                // Standard AWS S3 (including AWS China `cn-*` -> `.amazonaws.com.cn`):
                // if no custom endpoint is set (and region isn't R2's `"auto"`), default cleanly
                // so a 3-env-var setup (`LITEBUCKET_BUCKET`, `AWS_ACCESS_KEY_ID`,
                // `AWS_SECRET_ACCESS_KEY`) works immediately.
                match explicit_region.as_deref() {
                    Some(r) if r.eq_ignore_ascii_case("auto") => None,
                    Some(r) if r.to_ascii_lowercase().starts_with("cn-") => {
                        Some(format!("https://s3.{r}.amazonaws.com.cn"))
                    }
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
            if is_r2 || cred_ns == CredNamespace::LaravelCloud {
                "auto".to_string()
            } else if let Some(inferred) = Self::infer_aws_region_from_host(&host_lower) {
                inferred
            } else {
                "us-east-1".to_string()
            }
        });

        let force_path_style_vars: &[&str] = match cred_ns {
            CredNamespace::LiteBucket | CredNamespace::LaravelCloud => {
                &["LITEBUCKET_FORCE_PATH_STYLE"]
            }
            CredNamespace::S3 => &["LITEBUCKET_FORCE_PATH_STYLE", "S3_FORCE_PATH_STYLE"],
            CredNamespace::Litestream => &["LITEBUCKET_FORCE_PATH_STYLE"],
            CredNamespace::Filesystem => &[
                "LITEBUCKET_FORCE_PATH_STYLE",
                "FILESYSTEM_USE_PATH_STYLE_ENDPOINT",
            ],
            CredNamespace::Aws | CredNamespace::DevDefaults => match endpoint_ns {
                Some(CredNamespace::S3) => &["LITEBUCKET_FORCE_PATH_STYLE", "S3_FORCE_PATH_STYLE"],
                Some(CredNamespace::Litestream) => &["LITEBUCKET_FORCE_PATH_STYLE"],
                Some(CredNamespace::Filesystem) => &[
                    "LITEBUCKET_FORCE_PATH_STYLE",
                    "FILESYSTEM_USE_PATH_STYLE_ENDPOINT",
                ],
                Some(CredNamespace::LiteBucket) if is_r2 => &["LITEBUCKET_FORCE_PATH_STYLE"],
                _ => &[
                    "LITEBUCKET_FORCE_PATH_STYLE",
                    "S3_FORCE_PATH_STYLE",
                    "FILESYSTEM_USE_PATH_STYLE_ENDPOINT",
                    "AWS_USE_PATH_STYLE_ENDPOINT",
                ],
            },
        };
        let explicit_force_path_style = Self::first_non_empty_from(&get, force_path_style_vars)
            .and_then(|(_, v)| yes_or_no(&v));
        let is_https = endpoint.len() >= 8 && endpoint[..8].eq_ignore_ascii_case("https://");
        // AWS S3 wildcard TLS certs (`*.s3.<region>.amazonaws.com`) reject multi-label bucket names
        // containing dots (e.g. `my.app.sqlite`) under virtual-hosted routing over HTTPS.
        let dotted_https_bucket = is_https && bucket.contains('.');
        let force_path_style = explicit_force_path_style
            .unwrap_or(cred_ns == CredNamespace::LaravelCloud || !is_aws || dotted_https_bucket);

        let connect_timeout_ms = Self::first_non_empty_from(&get, &["S3_CONNECT_TIMEOUT_MS"])
            .and_then(|(_, s)| s.parse().ok())
            .unwrap_or(5_000);
        let request_timeout_ms = Self::first_non_empty_from(&get, &["S3_REQUEST_TIMEOUT_MS"])
            .and_then(|(_, s)| s.parse().ok())
            .unwrap_or(30_000);
        let max_retries = Self::first_non_empty_from(&get, &["S3_MAX_RETRIES"])
            .and_then(|(_, s)| s.parse().ok())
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
        let (_, _, path) = self.parse_endpoint()?;
        // `https://…/mine` and `mine`: some web pages show the address like that. Then a request for the bucket is one for an object in it, and
        // `doctor` created that. But the address of Supabase itself ends with `/s3`, and a bucket there can have that name.
        if path.rsplit_once('/').is_some_and(|(_, last)| last == self.bucket) && self.bucket != "s3" {
            return Err(S3Error::Config(format!(
                "the endpoint ends with '/{0}', and that's the name of the bucket. Leave it out there, for example in AWS_ENDPOINT_URL or \
                 LITEBUCKET_ENDPOINT: the name only belongs into LITEBUCKET_BUCKET",
                self.bucket
            )));
        }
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
        if self.region.is_empty()
            || !self
                .region
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
        {
            return Err(S3Error::Config(format!(
                "invalid S3 region {:?}: must match [a-zA-Z0-9_-]+",
                self.region
            )));
        }
        for (field, val) in [
            ("access_key", self.access_key.as_str()),
            ("secret_key", self.secret_key.as_str()),
        ] {
            if val.chars().any(|c| matches!(c, '\r' | '\n' | '\0')) {
                return Err(S3Error::Config(format!(
                    "invalid S3 {field}: CR/LF/NUL characters are forbidden"
                )));
            }
        }
        if self.access_key == DYNAMIC_IAM_ACCESS_KEY_SENTINEL {
            let dyn_src: DynamicCredentialSource = serde_json::from_str(&self.secret_key)
                .map_err(|e| S3Error::Config(format!("invalid dynamic IAM descriptor: {e}")))?;
            dyn_src.validate()?;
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

    /// Parse `self.endpoint` into `(scheme, normalized_authority, base_path)`:
    /// - `scheme` is `"https"` or `"http"`.
    /// - `normalized_authority` has a lowercased host (preserving IPv6 brackets) and strips
    ///   default ports (`:443` for `https`, `:80` for `http`) so SigV4 signed `host` always
    ///   matches `reqwest`/`url::Url`'s wire `Host` header.
    /// - `base_path` is `""` or a normalized leading-slash prefix (e.g. `"/s3"`) without a
    ///   trailing slash so reverse-proxy S3 endpoints preserve their path prefix.
    fn parse_endpoint(&self) -> Result<(&'static str, String, String), S3Error> {
        let wrong = |what: &str| S3Error::Config(format!("{what}: {}", answer::address(&self.endpoint)));
        if self
            .endpoint
            .chars()
            .any(|c| c.is_control() || c.is_whitespace())
        {
            return Err(wrong("invalid endpoint (control or whitespace characters forbidden)"));
        }
        let (scheme, rest) =
            if self.endpoint.len() >= 8 && self.endpoint[..8].eq_ignore_ascii_case("https://") {
                ("https", &self.endpoint[8..])
            } else if self.endpoint.len() >= 7 && self.endpoint[..7].eq_ignore_ascii_case("http://")
            {
                ("http", &self.endpoint[7..])
            } else {
                return Err(wrong("invalid endpoint"));
            };
        let (raw_authority, raw_path) = match rest.split_once('/') {
            Some((a, p)) => (a, p),
            None => (rest, ""),
        };
        if raw_authority.is_empty()
            || raw_authority.contains('@')
            || raw_authority.contains('?')
            || raw_authority.contains('#')
            || raw_authority.contains('\\')
        {
            return Err(wrong("invalid endpoint authority"));
        }

        let (host_lower, port_opt) = if let Some(after_lb) = raw_authority.strip_prefix('[') {
            let Some(close_idx) = after_lb.find(']') else {
                return Err(wrong("invalid IPv6 endpoint authority"));
            };
            let ipv6_host = &raw_authority[..=close_idx + 1];
            let rem = &raw_authority[close_idx + 2..];
            let port = if rem.is_empty() {
                None
            } else if let Some(p_str) = rem.strip_prefix(':') {
                let p: u16 = p_str.parse().map_err(|_| wrong("invalid endpoint port"))?;
                Some(p)
            } else {
                return Err(wrong("invalid IPv6 endpoint authority"));
            };
            (ipv6_host.to_ascii_lowercase(), port)
        } else if let Some((h, p_str)) = raw_authority.split_once(':') {
            if h.is_empty() {
                return Err(wrong("invalid endpoint host"));
            }
            let p: u16 = p_str.parse().map_err(|_| wrong("invalid endpoint port"))?;
            (h.to_ascii_lowercase(), Some(p))
        } else {
            (raw_authority.to_ascii_lowercase(), None)
        };

        let normalized_authority = match port_opt {
            Some(443) if scheme == "https" => host_lower,
            Some(80) if scheme == "http" => host_lower,
            Some(p) => format!("{host_lower}:{p}"),
            None => host_lower,
        };

        if raw_path.contains('?') || raw_path.contains('#') || raw_path.contains('\\') {
            return Err(wrong("invalid endpoint path (query/fragment/backslash forbidden)"));
        }
        let mut path_segments = Vec::new();
        for seg in raw_path.split('/') {
            if seg.is_empty() {
                continue;
            }
            if seg == "." || seg == ".." {
                return Err(wrong("invalid endpoint path ('.'/'..' traversal forbidden)"));
            }
            path_segments.push(uri_encode(seg, true));
        }
        let base_path = if path_segments.is_empty() {
            String::new()
        } else {
            format!("/{}", path_segments.join("/"))
        };

        Ok((scheme, normalized_authority, base_path))
    }

    fn endpoint_base_path(&self) -> String {
        self.parse_endpoint()
            .map(|(_, _, base_path)| base_path)
            .unwrap_or_default()
    }

    pub(crate) fn host_header(&self) -> Result<String, S3Error> {
        let (_scheme, host, _base_path) = self.parse_endpoint()?;
        if self.force_path_style {
            Ok(host)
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
            let bucket_lower = self.bucket.to_ascii_lowercase();
            let bucket_prefix = format!("{bucket_lower}.");
            if host.starts_with(&bucket_prefix) {
                Ok(host)
            } else {
                Ok(format!("{bucket_lower}.{host}"))
            }
        }
    }

    pub fn validate_and_normalize_key(key: &str) -> Result<String, S3Error> {
        if key.contains('\0') || key.contains('\\') {
            return Err(S3Error::Config(format!(
                "invalid S3 object key {:?}: control or backslash characters are forbidden",
                key
            )));
        }
        let mut segments = Vec::new();
        for seg in key.split('/') {
            if seg.is_empty() {
                continue;
            }
            if seg == "." || seg == ".." {
                return Err(S3Error::Config(format!(
                    "invalid S3 object key {:?}: '.' and '..' path segments are forbidden",
                    key
                )));
            }
            segments.push(seg);
        }
        Ok(segments.join("/"))
    }

    /// Normalize a `ListObjectsV2` prefix or `start-after` key using the exact same segment rules
    /// as [`Self::validate_and_normalize_key`], preserving a single trailing `/` when non-empty.
    pub fn validate_and_normalize_prefix(prefix: &str) -> Result<String, S3Error> {
        let norm = Self::validate_and_normalize_key(prefix)?;
        if !norm.is_empty() && prefix.ends_with('/') {
            Ok(format!("{norm}/"))
        } else {
            Ok(norm)
        }
    }

    pub(crate) fn object_path(&self, key: &str) -> Result<String, S3Error> {
        let normalized = Self::validate_and_normalize_key(key)?;
        if normalized.is_empty() {
            return Err(S3Error::Config(format!(
                "invalid S3 object key {:?}: normalized key must not be empty",
                key
            )));
        }
        let base = self.endpoint_base_path();
        if self.force_path_style {
            Ok(format!(
                "{base}/{}/{}",
                uri_encode(&self.bucket, true),
                uri_encode(&normalized, false)
            ))
        } else {
            Ok(format!("{base}/{}", uri_encode(&normalized, false)))
        }
    }

    pub(crate) fn bucket_path(&self) -> String {
        let base = self.endpoint_base_path();
        if self.force_path_style {
            format!("{base}/{}", uri_encode(&self.bucket, true))
        } else if base.is_empty() {
            "/".to_string()
        } else {
            base
        }
    }

    pub(crate) fn create_bucket_body(&self) -> Vec<u8> {
        let host_lower = Self::endpoint_host_lower(&self.endpoint);
        if Self::host_is_aws(&host_lower) && !self.region.eq_ignore_ascii_case("us-east-1") {
            format!(
                "<CreateBucketConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><LocationConstraint>{}</LocationConstraint></CreateBucketConfiguration>",
                escape_xml(&self.region)
            )
            .into_bytes()
        } else {
            Vec::new()
        }
    }

    pub(crate) fn full_url(&self, path: &str, query: &[(String, String)]) -> Result<String, S3Error> {
        let (scheme, _, _) = self.parse_endpoint()?;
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

    /// Whoever has mistyped the name would only see that nothing is there. And whoever looks after them, too, because now the bucket is.
    fn says_that_it_is_new(&self) -> bool {
        let line = format!(
            "there was no bucket '{}', so LiteBucket has made one, and nothing is in it. If the name is wrong, correct it, for example in \
             LITEBUCKET_BUCKET",
            self.bucket
        );
        crate::stderr::say(&line, Instant::now() + Duration::from_secs(1));
        true
    }

    /// What can't be listed is no bucket. With a path in the endpoint, its name can be the one of an object in another bucket.
    fn is_no_bucket(&self, error: S3Error) -> S3Error {
        match error {
            S3Error::Status { status: 502, body, .. } if body.starts_with("invalid or truncated ListObjectsV2") => {
                let path = self.endpoint_base_path();
                let hint = if path.is_empty() { String::new() } else { format!(". Does '{path}' belong into the endpoint?") };
                S3Error::Config(format!("the server has no bucket '{}': what is there under that name can't be listed{hint}", self.bucket))
            }
            error => error,
        }
    }

    fn cannot_create_bucket(&self, error: S3Error) -> S3Error {
        match error {
            S3Error::Status { status, key, body } if status != 404 => {
                let body = format!("there is no bucket '{}', and it can't be created: {body}", self.bucket);
                S3Error::Status { status, key, body }
            }
            error => error,
        }
    }

    /// `creds`: those that the request was signed with.
    fn status_error(
        &self,
        creds: &AwsCredentials,
        status: u16,
        key: &str,
        headers: &reqwest::header::HeaderMap,
        body: &str,
    ) -> S3Error {
        let mut body = answer::short(body, &creds.sent());
        // Some servers say it without a body.
        if status == 404 && (body.is_empty() || body.contains("NoSuchBucket")) {
            body = format!("NoSuchBucket: there is no bucket '{}'. Is its name right, for example in LITEBUCKET_BUCKET?", self.bucket);
        }
        if status == 301 {
            let actual_region = headers
                .get("x-amz-bucket-region")
                .and_then(|v| v.to_str().ok())
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let detail = if let Some(actual) = actual_region {
                if body.is_empty() {
                    format!(
                        "bucket '{}' is in region '{}' (configured '{}') — set LITEBUCKET_REGION={} or AWS_REGION={}",
                        self.bucket, actual, self.region, actual, actual
                    )
                } else {
                    format!(
                        "bucket '{}' is in region '{}' (configured '{}') — set LITEBUCKET_REGION={} or AWS_REGION={} (response: {})",
                        self.bucket, actual, self.region, actual, actual, body
                    )
                }
            } else if body.is_empty() {
                format!(
                    "bucket '{}' returned 301 PermanentRedirect (configured region '{}') — verify LITEBUCKET_REGION / AWS_REGION and endpoint",
                    self.bucket, self.region
                )
            } else {
                body
            };
            return S3Error::Status {
                status: 301,
                key: key.to_string(),
                body: detail,
            };
        }
        if status == 307 {
            let location = headers
                .get(reqwest::header::LOCATION)
                .and_then(|v| v.to_str().ok())
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let actual_region = headers
                .get("x-amz-bucket-region")
                .and_then(|v| v.to_str().ok())
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let mut msg = format!("S3 temporary redirect (307) on bucket '{}'", self.bucket);
            if let Some(r) = actual_region {
                msg.push_str(&format!(" (x-amz-bucket-region={r})"));
            }
            if let Some(loc) = location {
                msg.push_str(&format!(" (location={loc})"));
            }
            if !body.is_empty() {
                msg.push_str(&format!(": {body}"));
            }
            return S3Error::Status {
                status: 307,
                key: key.to_string(),
                body: msg,
            };
        }
        S3Error::Status {
            status,
            key: key.to_string(),
            body,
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
    #[error("too slow: {0}")]
    TooSlow(String),
    #[error("s3 status {status} on {key}: {body}")]
    Status { status: u16, key: String, body: String },
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
}

impl S3Error {
    /// For whoever reads the object once more and tries again. Then it doesn't matter whether another one is there (412) or another request is
    /// under way (409).
    pub fn is_refused_for_now(&self) -> bool {
        matches!(self, S3Error::PreconditionFailed(_) | S3Error::Status { status: 409, .. })
    }

    /// Its time was over before the answer was through.
    pub fn is_no_answer(&self) -> bool {
        matches!(self, S3Error::TooSlow(_)) || matches!(self, S3Error::Http(e) if e.is_timeout())
    }

    /// True for transient network or 5xx/429/409/408/307 errors safe to retry with backoff.
    /// NEVER true for `PreconditionFailed (412)`, `NotFound (404)`, `301`, or `403`.
    ///
    /// A 409 says that another request for the same object is under way, and that can be an earlier one of ours. It doesn't say that the object
    /// is there. Whoever writes with a condition has to look then, as after a 503, whether it's there and whether it's ours. We don't look here
    /// and make a 412 of it: nobody looks after a 412 any more, and ours may just have arrived.
    pub fn is_retryable(&self) -> bool {
        match self {
            S3Error::Http(_) | S3Error::TooSlow(_) => true,
            // Whatever stands before the bucket has numbers of its own, for example 520 to 524 for "it hasn't answered me". Only these two are a no.
            S3Error::Status { status, .. } => matches!(status, 307 | 408 | 409 | 429 | 499 | 500..=599) && !matches!(status, 501 | 505),
            _ => false,
        }
    }
}

fn retry_backoff(attempt: u32) -> Duration {
    let base_ms = 40u64.saturating_mul(1u64 << attempt.min(5));
    let jitter_ms = (Utc::now().timestamp_subsec_micros() as u64) % 35;
    Duration::from_millis((base_ms + jitter_ms).min(2_000))
}

/// Validate and RFC 9110-normalize an `If-Match` entity-tag so empty ETags fail closed and
/// unquoted ETags are properly quoted for strict S3/R2/Ceph servers.
fn normalize_if_match_etag(etag: &str) -> Result<String, S3Error> {
    let trimmed = etag.trim();
    if trimmed.is_empty() {
        return Err(S3Error::Config(
            "put_if_match requires a non-empty ETag".into(),
        ));
    }
    if trimmed == "*" || trimmed.starts_with('"') || trimmed.starts_with("W/\"") {
        Ok(trimmed.to_string())
    } else {
        Ok(format!("\"{trimmed}\""))
    }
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
    /// It wasn't there, and `doctor` has made it.
    pub bucket_created: bool,
    pub if_none_match_create_ok: bool,
    pub if_none_match_412_fence_ok: bool,
    pub if_match_cas_ok: bool,
    pub if_match_stale_412_ok: bool,
    pub range_read_ok: bool,
    /// Whether the list of the bucket has what was just written.
    pub list_ok: bool,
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
    creds: CredentialProvider,
}

impl S3Client {
    pub fn new(config: S3Config) -> Result<Self, S3Error> {
        config.validate()?;
        let creds = CredentialProvider::from_s3_config(&config)?;
        Self::with_credential_provider(config, creds)
    }

    /// Construct an async [`S3Client`] backed by an explicit [`CredentialProvider`].
    pub fn with_credential_provider(
        config: S3Config,
        creds: CredentialProvider,
    ) -> Result<Self, S3Error> {
        config.validate()?;
        let http = reqwest::Client::builder()
            .dns_resolver(Arc::new(Names))
            .redirect(reqwest::redirect::Policy::none())
            .pool_max_idle_per_host(64)
            .pool_idle_timeout(Duration::from_secs(20))
            .tcp_nodelay(true)
            .http2_adaptive_window(true)
            .http2_keep_alive_interval(Some(Duration::from_secs(15)))
            .http2_keep_alive_while_idle(true)
            .connect_timeout(Duration::from_millis(config.connect_timeout_ms))
            .timeout(Duration::from_millis(config.request_timeout_ms))
            .build()?;
        Ok(Self {
            config,
            http,
            metrics: Arc::new(S3Metrics::default()),
            creds,
        })
    }

    pub fn config(&self) -> &S3Config {
        &self.config
    }

    pub fn metrics(&self) -> &Arc<S3Metrics> {
        &self.metrics
    }

    pub fn credential_provider(&self) -> &CredentialProvider {
        &self.creds
    }

    pub async fn ensure_bucket(&self) -> Result<(), S3Error> {
        self.create_bucket_if_missing().await.map(drop)
    }

    /// Whether it wasn't there. Then a line on stderr says so.
    async fn create_bucket_if_missing(&self) -> Result<bool, S3Error> {
        let mut attempt = 0;
        let mut token_refreshed = false;
        loop {
            match self.ensure_bucket_once().await {
                Ok(created) => return Ok(created),
                Err(e) if self.creds.is_dynamic() && is_expired_token_error(&e) && !token_refreshed => {
                    token_refreshed = true;
                    let _ = self.creds.force_refresh_async().await?;
                    continue;
                }
                Err(e) if e.is_retryable() && attempt < self.config.max_retries => {
                    self.metrics.retries.fetch_add(1, Ordering::Relaxed);
                    tokio::time::sleep(retry_backoff(attempt)).await;
                    attempt += 1;
                }
                Err(e) => return Err(e),
            }
        }
    }

    async fn ensure_bucket_once(&self) -> Result<bool, S3Error> {
        let creds = self.creds.get_async().await?;
        let path = self.config.bucket_path();
        let host = self.config.host_header()?;
        let mut extra = Vec::new();
        creds.append_session_header(&mut extra);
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
            &creds.access_key,
            &creds.secret_key,
            &self.config.region,
            Utc::now(),
        );
        let mut head_req = self
            .http
            .head(&url)
            .header("x-amz-date", head_signed.amz_date)
            .header("x-amz-content-sha256", head_signed.content_sha256)
            .header(AUTHORIZATION, head_signed.authorization);
        if let Some(ref tok) = creds.session_token {
            head_req = head_req.header("x-amz-security-token", tok);
        }
        let head_resp = head_req.send().await?;
        let head_status = head_resp.status().as_u16();
        let head_headers = head_resp.headers().clone();
        if head_status == 200 {
            return Ok(false);
        }
        if head_status == 301 {
            return Err(self
                .config
                .status_error(&creds, 301, &self.config.bucket, &head_headers, ""));
        }
        if head_status == 403 {
            // Some object-scoped R2/IAM tokens disallow HeadBucket while permitting ListObjectsV2.
            return match self.list_prefix("__litebucket_probe__/").await {
                Ok(_) => Ok(false),
                Err(e) if e.is_retryable() => Err(e),
                Err(S3Error::Status {
                    status: 301,
                    key,
                    body,
                }) => Err(S3Error::Status {
                    status: 301,
                    key,
                    body,
                }),
                Err(S3Error::Status { status, body, .. }) => Err(S3Error::Status {
                    status: 403,
                    key: self.config.bucket.clone(),
                    body: format!(
                        "HeadBucket returned 403 AccessDenied and ListObjectsV2 probe failed with status {status}: {body}"
                    ),
                }),
                Err(e) => Err(e),
            };
        }
        if head_status != 404 {
            return Err(self.config.status_error(
                &creds,
                head_status,
                &self.config.bucket,
                &head_headers,
                "",
            ));
        }

        // 2. Bucket does not exist (404) — auto-create it (handy for RustFS/MinIO/fresh buckets).
        //    For AWS S3 outside `us-east-1`, include `<CreateBucketConfiguration><LocationConstraint>`.
        let create_body = self.config.create_bucket_body();
        let mut put_extra = extra;
        if !create_body.is_empty() {
            put_extra.push(("content-type".to_string(), "application/xml".to_string()));
        }
        let signed = sign_request(
            "PUT",
            &host,
            &path,
            &[],
            &put_extra,
            &create_body,
            &creds.access_key,
            &creds.secret_key,
            &self.config.region,
            Utc::now(),
        );
        let mut req = self
            .http
            .put(url)
            .header("x-amz-date", signed.amz_date)
            .header("x-amz-content-sha256", signed.content_sha256)
            .header(AUTHORIZATION, signed.authorization);
        if let Some(ref tok) = creds.session_token {
            req = req.header("x-amz-security-token", tok);
        }
        if !create_body.is_empty() {
            req = req
                .header("content-type", "application/xml")
                .body(create_body);
        }
        let resp = req.send().await?;
        let status = resp.status().as_u16();
        let headers = resp.headers().clone();
        if status == 200 {
            // Another server can have made it at the same moment, and written to it.
            let (objects, _) = self.list_prefix_page("", None, None).await.map_err(|error| self.config.is_no_bucket(error))?;
            Ok(objects.is_empty() && self.config.says_that_it_is_new())
        } else if status == 409 {
            Ok(false)
        } else {
            let body = resp.text().await.unwrap_or_default();
            Err(self.config.cannot_create_bucket(self.config.status_error(&creds, status, &self.config.bucket, &headers, &body)))
        }
    }

    pub async fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        let mut attempt = 0;
        let mut token_refreshed = false;
        loop {
            match self.get_object_once(key, None).await {
                Ok(Some(d)) => return Ok(d),
                Ok(None) => return Err(S3Error::NotFound(key.to_string())),
                Err(e) if self.creds.is_dynamic() && is_expired_token_error(&e) && !token_refreshed => {
                    token_refreshed = true;
                    let _ = self.creds.force_refresh_async().await?;
                    continue;
                }
                Err(e) if e.is_retryable() && attempt < self.config.max_retries => {
                    self.metrics.retries.fetch_add(1, Ordering::Relaxed);
                    tokio::time::sleep(retry_backoff(attempt)).await;
                    attempt += 1;
                }
                Err(e) => return Err(e),
            }
        }
    }

    /// Conditional GET with `If-None-Match: <etag>`. Returns `Ok(None)` on HTTP `304 Not Modified`
    /// (zero response body downloaded), `Ok(Some(ObjectData))` on `200 OK`, or `Err(S3Error::NotFound)`.
    pub async fn get_object_if_none_match(
        &self,
        key: &str,
        etag: &str,
    ) -> Result<Option<ObjectData>, S3Error> {
        let cond = if etag.trim().is_empty() { None } else { Some(etag.trim()) };
        let mut attempt = 0;
        let mut token_refreshed = false;
        loop {
            match self.get_object_once(key, cond).await {
                Ok(d) => return Ok(d),
                Err(e) if self.creds.is_dynamic() && is_expired_token_error(&e) && !token_refreshed => {
                    token_refreshed = true;
                    let _ = self.creds.force_refresh_async().await?;
                    continue;
                }
                Err(e) if e.is_retryable() && attempt < self.config.max_retries => {
                    self.metrics.retries.fetch_add(1, Ordering::Relaxed);
                    tokio::time::sleep(retry_backoff(attempt)).await;
                    attempt += 1;
                }
                Err(e) => return Err(e),
            }
        }
    }

    async fn get_object_once(
        &self,
        key: &str,
        if_none_match: Option<&str>,
    ) -> Result<Option<ObjectData>, S3Error> {
        let creds = self.creds.get_async().await?;
        let path = self.config.object_path(key)?;
        let host = self.config.host_header()?;
        let mut extra = Vec::new();
        if let Some(etag) = if_none_match {
            extra.push(("if-none-match".to_string(), etag.to_string()));
        }
        creds.append_session_header(&mut extra);
        let signed = sign_request(
            "GET",
            &host,
            &path,
            &[],
            &extra,
            &[],
            &creds.access_key,
            &creds.secret_key,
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
        if let Some(etag) = if_none_match {
            req = req.header(IF_NONE_MATCH, etag);
        }
        if let Some(ref tok) = creds.session_token {
            req = req.header("x-amz-security-token", tok);
        }
        let resp = req.send().await?;
        let status = resp.status().as_u16();
        if status == 304 && if_none_match.is_some() {
            let _ = resp.bytes().await;
            return Ok(None);
        }
        if status == 404 {
            let _ = resp.bytes().await;
            return Err(S3Error::NotFound(key.to_string()));
        }
        if status != 200 {
            let headers = resp.headers().clone();
            let body = resp.text().await.unwrap_or_default();
            return Err(self.config.status_error(&creds, status, key, &headers, &body));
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
        Ok(Some(ObjectData { body, etag }))
    }

    pub async fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
        let mut attempt = 0;
        let mut token_refreshed = false;
        loop {
            match self.get_range_once(key, start, end_inclusive).await {
                Ok(b) => return Ok(b),
                Err(e) if self.creds.is_dynamic() && is_expired_token_error(&e) && !token_refreshed => {
                    token_refreshed = true;
                    let _ = self.creds.force_refresh_async().await?;
                    continue;
                }
                Err(e) if e.is_retryable() && attempt < self.config.max_retries => {
                    self.metrics.retries.fetch_add(1, Ordering::Relaxed);
                    tokio::time::sleep(retry_backoff(attempt)).await;
                    attempt += 1;
                }
                Err(e) => return Err(e),
            }
        }
    }

    async fn get_range_once(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
        let creds = self.creds.get_async().await?;
        let path = self.config.object_path(key)?;
        let host = self.config.host_header()?;
        let range_val = format!("bytes={start}-{end_inclusive}");
        let mut extra = vec![("range".to_string(), range_val.clone())];
        creds.append_session_header(&mut extra);
        let signed = sign_request(
            "GET",
            &host,
            &path,
            &[],
            &extra,
            &[],
            &creds.access_key,
            &creds.secret_key,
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
        if let Some(ref tok) = creds.session_token {
            req = req.header("x-amz-security-token", tok);
        }
        let resp = req.send().await?;
        let status = resp.status().as_u16();
        let headers = resp.headers().clone();
        if status == 404 {
            let _ = resp.bytes().await;
            return Err(S3Error::NotFound(key.to_string()));
        }
        if status != 200 && status != 206 {
            let body = resp.text().await.unwrap_or_default();
            return Err(self.config.status_error(&creds, status, key, &headers, &body));
        }
        let body = resp.bytes().await?;
        let validated = validate_range_response(key, status, start, end_inclusive, &headers, body)?;
        self.metrics
            .bytes_downloaded
            .fetch_add(validated.len() as u64, Ordering::Relaxed);
        Ok(validated)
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
            match self.put_once(key, &body, if_none_match, if_match).await {
                Err(e) if self.creds.is_dynamic() && is_expired_token_error(&e) => {
                    let _ = self.creds.force_refresh_async().await?;
                    return self.put_once(key, &body, if_none_match, if_match).await;
                }
                other => return other,
            }
        }
        let mut attempt = 0;
        let mut token_refreshed = false;
        loop {
            match self
                .put_once(key, &body, if_none_match, if_match)
                .await
            {
                Ok(etag) => return Ok(etag),
                Err(e) if self.creds.is_dynamic() && is_expired_token_error(&e) && !token_refreshed => {
                    token_refreshed = true;
                    let _ = self.creds.force_refresh_async().await?;
                    continue;
                }
                Err(e) if e.is_retryable() && attempt < self.config.max_retries => {
                    self.metrics.retries.fetch_add(1, Ordering::Relaxed);
                    tokio::time::sleep(retry_backoff(attempt)).await;
                    attempt += 1;
                }
                Err(e) => return Err(e),
            }
        }
    }

    async fn put_once(
        &self,
        key: &str,
        body: &[u8],
        if_none_match: Option<&str>,
        if_match: Option<&str>,
    ) -> Result<String, S3Error> {
        let creds = self.creds.get_async().await?;
        let path = self.config.object_path(key)?;
        let host = self.config.host_header()?;
        let mut extra = Vec::new();
        if let Some(v) = if_none_match {
            extra.push(("if-none-match".to_string(), v.to_string()));
        }
        if let Some(v) = if_match {
            extra.push(("if-match".to_string(), v.to_string()));
        }
        creds.append_session_header(&mut extra);
        let signed = sign_request(
            "PUT",
            &host,
            &path,
            &[],
            &extra,
            body,
            &creds.access_key,
            &creds.secret_key,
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
        if let Some(ref tok) = creds.session_token {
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
        // Not a 409, see `is_retryable`.
        if status == 412 {
            let _ = resp.bytes().await;
            self.metrics
                .precondition_failures
                .fetch_add(1, Ordering::Relaxed);
            return Err(S3Error::PreconditionFailed(key.to_string()));
        }
        if status != 200 && status != 201 {
            let headers = resp.headers().clone();
            let err_body = resp.text().await.unwrap_or_default();
            return Err(self.config.status_error(&creds, status, key, &headers, &err_body));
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
        let _ = resp.bytes().await;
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
        let normalized = normalize_if_match_etag(etag)?;
        self.put_internal(key, body, None, Some(&normalized)).await
    }

    pub async fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        let mut attempt = 0;
        let mut token_refreshed = false;
        loop {
            match self.delete_object_once(key).await {
                Ok(()) => return Ok(()),
                Err(e) if self.creds.is_dynamic() && is_expired_token_error(&e) && !token_refreshed => {
                    token_refreshed = true;
                    let _ = self.creds.force_refresh_async().await?;
                    continue;
                }
                Err(e) if e.is_retryable() && attempt < self.config.max_retries => {
                    self.metrics.retries.fetch_add(1, Ordering::Relaxed);
                    tokio::time::sleep(retry_backoff(attempt)).await;
                    attempt += 1;
                }
                Err(e) => return Err(e),
            }
        }
    }

    async fn delete_object_once(&self, key: &str) -> Result<(), S3Error> {
        let creds = self.creds.get_async().await?;
        let path = self.config.object_path(key)?;
        let host = self.config.host_header()?;
        let mut extra = Vec::new();
        creds.append_session_header(&mut extra);
        let signed = sign_request(
            "DELETE",
            &host,
            &path,
            &[],
            &extra,
            &[],
            &creds.access_key,
            &creds.secret_key,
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
        if let Some(ref tok) = creds.session_token {
            req = req.header("x-amz-security-token", tok);
        }
        let resp = req.send().await?;
        let status = resp.status().as_u16();
        if status == 204 || status == 200 || status == 404 {
            Ok(())
        } else {
            let headers = resp.headers().clone();
            let body = resp.text().await.unwrap_or_default();
            Err(self.config.status_error(&creds, status, key, &headers, &body))
        }
    }

    /// Delete multiple keys using S3 Multi-Object Delete (`POST /?delete`, up to 1,000 keys per
    /// request), falling back cleanly to individual `delete_object` calls if an S3-compatible
    /// endpoint rejects `POST /?delete` (`400`/`405`/`501`).
    pub async fn delete_objects(&self, keys: &[String]) -> Result<(), S3Error> {
        if keys.is_empty() {
            return Ok(());
        }
        if keys.len() == 1 {
            return self.delete_object(&keys[0]).await;
        }
        for chunk in keys.chunks(1_000) {
            let mut normalized = Vec::with_capacity(chunk.len());
            for key in chunk {
                let clean = S3Config::validate_and_normalize_key(key)?;
                if clean.is_empty() {
                    return Err(S3Error::Config(format!(
                        "invalid S3 object key {key:?}: normalized key must not be empty"
                    )));
                }
                normalized.push(clean);
            }
            match self.delete_objects_batch_async(&normalized).await {
                Ok(()) => {}
                Err(S3Error::Status {
                    status: 400 | 405 | 501,
                    ..
                }) => {
                    for key in &normalized {
                        self.delete_object(key).await?;
                    }
                }
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }

    async fn delete_objects_batch_async(&self, keys: &[String]) -> Result<(), S3Error> {
        let mut remaining: Vec<String> = keys.to_vec();
        let mut attempt = 0;
        let mut token_refreshed = false;
        loop {
            match self.delete_objects_batch_once_async(&remaining).await {
                Ok(BatchDeleteOutcome::Complete) => return Ok(()),
                Ok(BatchDeleteOutcome::PartialRetryable(failed_keys))
                    if attempt < self.config.max_retries =>
                {
                    self.metrics.retries.fetch_add(1, Ordering::Relaxed);
                    remaining = failed_keys;
                    tokio::time::sleep(retry_backoff(attempt)).await;
                    attempt += 1;
                }
                Ok(BatchDeleteOutcome::PartialRetryable(failed_keys)) => {
                    return Err(S3Error::Status {
                        status: 503,
                        key: failed_keys.first().cloned().unwrap_or_default(),
                        body: format!(
                            "batch DeleteObjects failed for {} key(s) after retries",
                            failed_keys.len()
                        ),
                    });
                }
                Err(e)
                    if self.creds.is_dynamic()
                        && is_expired_token_error(&e)
                        && !token_refreshed =>
                {
                    token_refreshed = true;
                    let _ = self.creds.force_refresh_async().await?;
                    continue;
                }
                Err(e) if e.is_retryable() && attempt < self.config.max_retries => {
                    self.metrics.retries.fetch_add(1, Ordering::Relaxed);
                    tokio::time::sleep(retry_backoff(attempt)).await;
                    attempt += 1;
                }
                Err(e) => return Err(e),
            }
        }
    }

    async fn delete_objects_batch_once_async(
        &self,
        keys: &[String],
    ) -> Result<BatchDeleteOutcome, S3Error> {
        let creds = self.creds.get_async().await?;
        let path = self.config.bucket_path();
        let host = self.config.host_header()?;
        let xml_body = build_delete_objects_xml(keys);
        let content_md5 = base64::engine::general_purpose::STANDARD.encode(md5_digest(&xml_body));
        let query = vec![("delete".to_string(), String::new())];
        let mut extra = vec![
            ("content-md5".to_string(), content_md5.clone()),
            ("content-type".to_string(), "application/xml".to_string()),
        ];
        creds.append_session_header(&mut extra);
        let signed = sign_request(
            "POST",
            &host,
            &path,
            &query,
            &extra,
            &xml_body,
            &creds.access_key,
            &creds.secret_key,
            &self.config.region,
            Utc::now(),
        );
        let url = self.config.full_url(&path, &query)?;
        self.metrics.delete_requests.fetch_add(1, Ordering::Relaxed);
        let mut req = self
            .http
            .post(url)
            .header("content-md5", content_md5)
            .header("content-type", "application/xml")
            .header("x-amz-date", signed.amz_date)
            .header("x-amz-content-sha256", signed.content_sha256)
            .header(AUTHORIZATION, signed.authorization);
        if let Some(ref tok) = creds.session_token {
            req = req.header("x-amz-security-token", tok);
        }
        let resp = req.body(xml_body).send().await?;
        let status = resp.status().as_u16();
        let headers = resp.headers().clone();
        let resp_body = resp.text().await.unwrap_or_default();
        if status != 200 {
            return Err(self
                .config
                .status_error(&creds, status, keys.first().map(|s| s.as_str()).unwrap_or(""), &headers, &resp_body));
        }
        parse_delete_objects_response(&resp_body, &creds.sent())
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
        let norm_prefix = S3Config::validate_and_normalize_prefix(prefix)?;
        let norm_start_after = match start_after {
            Some(sa) => Some(S3Config::validate_and_normalize_prefix(sa)?),
            None => None,
        };
        let mut results = Vec::new();
        let mut continuation: Option<String> = None;
        let mut seen_tokens = std::collections::HashSet::new();
        let mut pages = 0usize;
        loop {
            pages += 1;
            if pages > MAX_LIST_PAGES {
                return Err(S3Error::Config(format!(
                    "S3 ListObjectsV2 pagination exceeded {MAX_LIST_PAGES} pages for prefix {norm_prefix:?}"
                )));
            }
            let (page, next_token) = {
                let sa = if continuation.is_none() {
                    norm_start_after.as_deref()
                } else {
                    None
                };
                let mut attempt = 0;
                let mut token_refreshed = false;
                loop {
                    match self
                        .list_prefix_page(&norm_prefix, sa, continuation.as_deref())
                        .await
                    {
                        Ok(pair) => break pair,
                        Err(e) if self.creds.is_dynamic() && is_expired_token_error(&e) && !token_refreshed => {
                            token_refreshed = true;
                            let _ = self.creds.force_refresh_async().await?;
                            continue;
                        }
                        Err(e) if e.is_retryable() && attempt < self.config.max_retries => {
                            self.metrics.retries.fetch_add(1, Ordering::Relaxed);
                            tokio::time::sleep(retry_backoff(attempt)).await;
                            attempt += 1;
                        }
                        Err(e) => return Err(e),
                    }
                }
            };
            for obj in page {
                if !obj.key.starts_with(&norm_prefix) {
                    return Err(S3Error::Config(format!(
                        "S3 ListObjectsV2 returned out-of-prefix key {:?} for requested prefix {:?}",
                        obj.key, norm_prefix
                    )));
                }
                results.push(obj);
            }
            match next_token {
                Some(t) if !t.is_empty() => {
                    if !seen_tokens.insert(t.clone()) {
                        return Err(S3Error::Config(format!(
                            "S3 ListObjectsV2 repeated continuation token for prefix {norm_prefix:?}"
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
        let creds = self.creds.get_async().await?;
        let mut extra = Vec::new();
        creds.append_session_header(&mut extra);
        let signed = sign_request(
            "GET",
            &host,
            &path,
            &query,
            &extra,
            &[],
            &creds.access_key,
            &creds.secret_key,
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
        if let Some(ref tok) = creds.session_token {
            req = req.header("x-amz-security-token", tok);
        }
        let resp = req.send().await?;
        let status = resp.status().as_u16();
        let headers = resp.headers().clone();
        if status != 200 {
            let xml = resp.text().await.unwrap_or_default();
            return Err(self.config.status_error(&creds, status, prefix, &headers, &xml));
        }
        let xml = resp.text().await?;
        parse_list_v2_xml(&xml, prefix, &creds.sent())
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
            bucket_created: false,
            if_none_match_create_ok: false,
            if_none_match_412_fence_ok: false,
            if_match_cas_ok: false,
            if_match_stale_412_ok: false,
            range_read_ok: false,
            list_ok: false,
            delete_ok: false,
            put_rtt_ms: 0,
            range_rtt_ms: 0,
            error: None,
        };

        let probe_key = format!("_ephemeral_doctor/{}.probe", uuid::Uuid::new_v4());
        match self.create_bucket_if_missing().await {
            Ok(created) => (report.bucket_ok, report.bucket_created) = (true, created),
            Err(e) => {
                report.error = Some(format!("ensure_bucket failed: {e}"));
                return report;
            }
        }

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
            Err(S3Error::PreconditionFailed(_) | S3Error::Status { status: 409, .. }) => report.if_none_match_412_fence_ok = true,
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
            Err(S3Error::PreconditionFailed(_) | S3Error::Status { status: 409, .. }) => report.if_match_stale_412_ok = true,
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
        match self.list_prefix(&probe_key).await {
            Ok(found) if found.iter().any(|object| object.key == probe_key) => report.list_ok = true,
            other => {
                report.error = Some(match other {
                    Err(error) => self.config.is_no_bucket(error).to_string(),
                    Ok(_) => "the list of the bucket doesn't have what was just written".into(),
                });
                let _ = self.delete_object(&probe_key).await;
                return report;
            }
        }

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
            && report.list_ok
            && report.delete_ok;
        report
    }
}

/// An upload gets the request timeout plus the time its size takes at this speed. The HTTP client
/// can't tell whether an upload still moves, so one that gets no answer takes that long to fail.
const SLOWEST_UPLOAD_BYTES_PER_SEC: u64 = 128 * 1024;

/// At most so much is read at once.
const READ_BYTES: usize = 64 * 1024;

/// What has arrived of a download so far, and the first answer. The next request only asks for the rest.
#[derive(Default)]
struct Partial {
    status: u16,
    headers: HeaderMap,
    body: Vec<u8>,
}

impl Partial {
    /// How long the whole answer is.
    fn len(&self) -> u64 {
        header(&self.headers, CONTENT_LENGTH).parse().unwrap_or(0)
    }

    /// The rest has to come from the same object. Without a (strong) ETag, only the whole of it can be fetched again.
    fn can_go_on(&self) -> bool {
        let etag = header(&self.headers, ETAG);
        !etag.is_empty() && !etag.starts_with("W/") && self.len() > 0
    }
}

fn header(headers: &HeaderMap, name: HeaderName) -> &str {
    headers.get(name).and_then(|v| v.to_str().ok()).unwrap_or_default()
}

fn shared_blocking_http_client(
    connect_timeout_ms: u64,
    request_timeout_ms: u64,
) -> Result<reqwest::blocking::Client, S3Error> {
    use std::collections::HashMap;
    use std::sync::Mutex;

    // A client runs on a thread of its own, which a forked child does not have.
    static POOL: PerProcess<Mutex<HashMap<(u64, u64), reqwest::blocking::Client>>> =
        PerProcess::new();
    let map = POOL.get_or_init(|| Mutex::new(HashMap::new()));
    let key = (connect_timeout_ms, request_timeout_ms);
    if let Some(existing) = map.lock().unwrap_or_else(|e| e.into_inner()).get(&key) {
        return Ok(existing.clone());
    }
    let client = new_blocking_http_client(connect_timeout_ms, request_timeout_ms)?;
    let mut guard = map.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(existing) = guard.get(&key) {
        return Ok(existing.clone());
    }
    if guard.len() < 32 {
        guard.insert(key, client.clone());
    }
    Ok(client)
}

type Headers = Vec<(String, String)>;

/// What is larger gets an [`Uploader`]. The system takes in a smaller one at once.
const SMALL_UPLOAD_BYTES: usize = 64 * 1024;

/// Blocking S3/R2 client for synchronous SQLite VFS callbacks (no Tokio nesting hazard).
#[derive(Clone)]
pub struct BlockingS3Client {
    config: S3Config,
    http: reqwest::blocking::Client,
    /// Whether the bucket's last answer came with HTTP/1.1. Without TLS, there is nothing else.
    http_1: Arc<AtomicBool>,
    /// How long it took for its last answer, in ms.
    answers_in: Arc<AtomicU64>,
    metrics: Arc<S3Metrics>,
    creds: CredentialProvider,
    made_in: MadeIn,
}

impl BlockingS3Client {
    pub fn new(config: S3Config) -> Result<Self, S3Error> {
        config.validate()?;
        let creds = CredentialProvider::from_s3_config(&config)?;
        Self::with_credential_provider(config, creds)
    }

    /// Construct a blocking [`BlockingS3Client`] backed by an explicit [`CredentialProvider`].
    pub fn with_credential_provider(
        config: S3Config,
        creds: CredentialProvider,
    ) -> Result<Self, S3Error> {
        config.validate()?;
        let http = shared_blocking_http_client(config.connect_timeout_ms, config.request_timeout_ms)?;
        let http_1 = Arc::new(AtomicBool::new(config.parse_endpoint()?.0 == "http"));
        Ok(Self {
            config,
            http,
            http_1,
            answers_in: Arc::default(),
            metrics: Arc::new(S3Metrics::default()),
            creds,
            made_in: MadeIn::this_process(),
        })
    }

    /// Every request starts here. A forked child must not send any through its parent's client:
    /// they could upload the parent's commits or give away its lease.
    fn request_creds(&self) -> Result<AwsCredentials, S3Error> {
        if !self.made_in.is_this_process() {
            return Err(S3Error::Config(
                "this S3 client was made before fork(); make a new one in the child process".into(),
            ));
        }
        self.creds.get_blocking()
    }

    /// For a question. If new ones can't be fetched because nobody answers there, that's as if the bucket said nothing: whoever has little time doesn't try it again and
    /// again. `refused`: the bucket says that the last ones have run out.
    fn creds_in_time(&self, refused: bool) -> Result<AwsCredentials, S3Error> {
        if self.patience().is_none() || !self.made_in.is_this_process() {
            return if refused { self.creds.force_refresh_blocking() } else { self.request_creds() };
        }
        let got = self.creds.get_in_time(refused);
        if got.as_ref().is_err_and(S3Error::is_no_answer) {
            patience::no_answer();
        }
        got
    }

    /// After every answer, also on a connection of its own.
    fn heard(&self, version: reqwest::Version) {
        self.http_1.store(version < reqwest::Version::HTTP_2, Ordering::Relaxed);
    }

    /// Whether a question goes out again beside the first one, and whoever waits has less time. Not with HTTP/2: there, all requests share a connection. A look for
    /// an upload waits behind it, so it knows when that one is through, and what's asked in a connection of its own overtakes it. At `https`, only the first
    /// answer says which one it is.
    pub fn asks_beside(&self) -> bool {
        self.http_1.load(Ordering::Relaxed)
    }

    fn patience(&self) -> Option<Duration> {
        patience::limit().filter(|_| self.asks_beside())
    }

    /// `timeout`: if not the usual one, or the one of this thread if that's shorter, see [`Patience`](crate::Patience).
    fn send(&self, request: reqwest::blocking::RequestBuilder, timeout: Option<Duration>) -> reqwest::Result<reqwest::blocking::Response> {
        let began = Instant::now();
        let usual = Duration::from_millis(self.config.request_timeout_ms);
        let request = match timeout.or_else(|| self.patience().map(|limit| limit.min(usual))) {
            Some(timeout) => request.timeout(timeout),
            None => request,
        };
        let answer = request.send();
        match &answer {
            Ok(answer) => {
                self.heard(answer.version());
                self.answers_in.store(began.elapsed().as_millis() as u64, Ordering::Relaxed);
            }
            Err(e) if e.is_timeout() && self.patience().is_some() => patience::no_answer(),
            Err(_) => {}
        }
        answer
    }

    /// How long the bucket took for the beginning of its last answer.
    pub fn answers_in(&self) -> Duration {
        Duration::from_millis(self.answers_in.load(Ordering::Relaxed))
    }

    pub fn config(&self) -> &S3Config {
        &self.config
    }

    pub(crate) fn bucket_scope_id(&self) -> String {
        format!("{}|{}", self.config.endpoint, self.config.bucket)
    }

    pub fn metrics(&self) -> &Arc<S3Metrics> {
        &self.metrics
    }

    pub fn credential_provider(&self) -> &CredentialProvider {
        &self.creds
    }

    pub fn ensure_bucket(&self) -> Result<(), S3Error> {
        self.create_bucket_if_missing().map(drop)
    }

    /// Whether it wasn't there. Then a line on stderr says so.
    fn create_bucket_if_missing(&self) -> Result<bool, S3Error> {
        let mut attempt = 0;
        let mut token_refreshed = false;
        loop {
            match self.ensure_bucket_once() {
                Ok(created) => return Ok(created),
                Err(e) if self.creds.is_dynamic() && is_expired_token_error(&e) && !token_refreshed => {
                    token_refreshed = true;
                    let _ = self.creds.force_refresh_blocking()?;
                    continue;
                }
                Err(e) if e.is_retryable() && attempt < self.config.max_retries => {
                    self.metrics.retries.fetch_add(1, Ordering::Relaxed);
                    std::thread::sleep(retry_backoff(attempt));
                    attempt += 1;
                }
                Err(e) => return Err(e),
            }
        }
    }

    fn ensure_bucket_once(&self) -> Result<bool, S3Error> {
        let creds = self.request_creds()?;
        let path = self.config.bucket_path();
        let host = self.config.host_header()?;
        let mut extra = Vec::new();
        creds.append_session_header(&mut extra);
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
            &creds.access_key,
            &creds.secret_key,
            &self.config.region,
            Utc::now(),
        );
        let mut head_req = self
            .http
            .head(&url)
            .header("x-amz-date", head_signed.amz_date)
            .header("x-amz-content-sha256", head_signed.content_sha256)
            .header(AUTHORIZATION, head_signed.authorization);
        if let Some(ref tok) = creds.session_token {
            head_req = head_req.header("x-amz-security-token", tok);
        }
        let head_resp = self.send(head_req, None)?;
        let head_status = head_resp.status().as_u16();
        let head_headers = head_resp.headers().clone();
        if head_status == 200 {
            return Ok(false);
        }
        if head_status == 301 {
            return Err(self
                .config
                .status_error(&creds, 301, &self.config.bucket, &head_headers, ""));
        }
        if head_status == 403 {
            return match self.list_prefix("__litebucket_probe__/") {
                Ok(_) => Ok(false),
                Err(e) if e.is_retryable() => Err(e),
                Err(S3Error::Status {
                    status: 301,
                    key,
                    body,
                }) => Err(S3Error::Status {
                    status: 301,
                    key,
                    body,
                }),
                Err(S3Error::Status { status, body, .. }) => Err(S3Error::Status {
                    status: 403,
                    key: self.config.bucket.clone(),
                    body: format!(
                        "HeadBucket returned 403 AccessDenied and ListObjectsV2 probe failed with status {status}: {body}"
                    ),
                }),
                Err(e) => Err(e),
            };
        }
        if head_status != 404 {
            return Err(self.config.status_error(
                &creds,
                head_status,
                &self.config.bucket,
                &head_headers,
                "",
            ));
        }

        // 2. Bucket does not exist (404) — auto-create it.
        //    For AWS S3 outside `us-east-1`, include `<CreateBucketConfiguration><LocationConstraint>`.
        let create_body = self.config.create_bucket_body();
        let mut put_extra = extra;
        if !create_body.is_empty() {
            put_extra.push(("content-type".to_string(), "application/xml".to_string()));
        }
        let signed = sign_request(
            "PUT",
            &host,
            &path,
            &[],
            &put_extra,
            &create_body,
            &creds.access_key,
            &creds.secret_key,
            &self.config.region,
            Utc::now(),
        );
        let mut req = self
            .http
            .put(url)
            .header("x-amz-date", signed.amz_date)
            .header("x-amz-content-sha256", signed.content_sha256)
            .header(AUTHORIZATION, signed.authorization);
        if let Some(ref tok) = creds.session_token {
            req = req.header("x-amz-security-token", tok);
        }
        if !create_body.is_empty() {
            req = req
                .header("content-type", "application/xml")
                .body(create_body);
        }
        let resp = self.send(req, None)?;
        let status = resp.status().as_u16();
        let headers = resp.headers().clone();
        if status == 200 {
            // Another server can have made it at the same moment, and written to it.
            let (objects, _) = self.list_prefix_page("", None, None).map_err(|error| self.config.is_no_bucket(error))?;
            Ok(objects.is_empty() && self.config.says_that_it_is_new())
        } else if status == 409 {
            Ok(false)
        } else {
            let body = resp.text().unwrap_or_default();
            Err(self.config.cannot_create_bucket(self.config.status_error(&creds, status, &self.config.bucket, &headers, &body)))
        }
    }

    pub fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
        self.get(key, None, None)?.ok_or_else(|| S3Error::NotFound(key.to_string()))
    }

    /// Conditional GET with `If-None-Match: <etag>`. Returns `Ok(None)` on HTTP `304 Not Modified`
    /// (zero response body downloaded), `Ok(Some(ObjectData))` on `200 OK`, or `Err(S3Error::NotFound)`.
    pub fn get_object_if_none_match(
        &self,
        key: &str,
        etag: &str,
    ) -> Result<Option<ObjectData>, S3Error> {
        self.get(key, None, Some(etag.trim()).filter(|etag| !etag.is_empty()))
    }

    pub fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Bytes, S3Error> {
        self.get_range_with_etag(key, start, end_inclusive).map(|(bytes, _)| bytes)
    }

    /// `get_range`, and the ETag of the answer: empty if it had none.
    pub fn get_range_with_etag(
        &self,
        key: &str,
        start: u64,
        end_inclusive: u64,
    ) -> Result<(Bytes, String), S3Error> {
        let got = self.get(key, Some((start, end_inclusive)), None)?;
        got.map(|got| (got.body, got.etag)).ok_or_else(|| S3Error::NotFound(key.to_string()))
    }

    /// `get_range_with_etag` as a single request, which gives up after `timeout`.
    pub fn get_range_once(
        &self,
        key: &str,
        start: u64,
        end_inclusive: u64,
        timeout: Duration,
    ) -> Result<(Bytes, String), S3Error> {
        let got = self.get_once(key, Some((start, end_inclusive)), None, Some(timeout), &mut Partial::default())?;
        got.map(|got| (got.body, got.etag)).ok_or_else(|| S3Error::NotFound(key.to_string()))
    }

    /// A download whose question goes out again beside itself if there's no answer, see `questions.rs`. It ends once nothing has come for
    /// 30 s, and not after `until`. After an error, it's asked again as always. `None` is the answer "304 Not Modified". Not with HTTP/2, see [`Self::asks_beside`].
    pub fn ask(&self, key: &str, range: Option<(u64, u64)>, if_none_match: Option<&str>, until: Option<Instant>) -> Result<Option<ObjectData>, S3Error> {
        if !self.asks_beside() {
            return self.get(key, range, if_none_match);
        }
        let mut attempt = 0;
        let mut token_refreshed = false;
        loop {
            match self.ask_once(key, range, if_none_match, until) {
                Err(e) if self.creds.is_dynamic() && is_expired_token_error(&e) && !token_refreshed => {
                    token_refreshed = true;
                    let _ = self.creds_in_time(true)?;
                }
                Err(e) if e.is_retryable() && !e.is_no_answer() && attempt < self.config.max_retries => {
                    self.metrics.retries.fetch_add(1, Ordering::Relaxed);
                    std::thread::sleep(retry_backoff(attempt));
                    attempt += 1;
                }
                said => return said,
            }
        }
    }

    fn ask_once(&self, key: &str, range: Option<(u64, u64)>, if_none_match: Option<&str>, until: Option<Instant>) -> Result<Option<ObjectData>, S3Error> {
        let mut extra = Vec::new();
        extra.extend(range.map(|(start, end)| ("range".to_string(), format!("bytes={start}-{end}"))));
        extra.extend(if_none_match.map(|etag| ("if-none-match".to_string(), etag.to_string())));
        // Without a thread for that, in line.
        let Some((answer, creds)) = self.question(&self.config.object_path(key)?, &[], extra, until)? else {
            return self.get_once(key, range, if_none_match, None, &mut Partial::default());
        };
        let etag = header(&answer.headers, ETAG).to_string();
        let body = match (answer.status, range) {
            (304, _) if if_none_match.is_some() => return Ok(None),
            (404, _) => return Err(S3Error::NotFound(key.to_string())),
            (200, None) => answer.body,
            (200 | 206, Some((start, end))) => validate_range_response(key, answer.status, start, end, &answer.headers, answer.body)?,
            _ => return Err(self.config.status_error(&creds, answer.status, key, &answer.headers, &String::from_utf8_lossy(&answer.body))),
        };
        self.metrics.bytes_downloaded.fetch_add(body.len() as u64, Ordering::Relaxed);
        Ok(Some(ObjectData { body, etag }))
    }

    /// Whatever the bucket says to this `GET`, see `questions.rs`. `None`: the system gives no thread for it.
    fn question(&self, path: &str, query: &[(String, String)], extra: Headers, until: Option<Instant>) -> Result<Option<(Answer, AwsCredentials)>, S3Error> {
        let Ok(questions) = Questions::get(self.config.connect_timeout_ms) else { return Ok(None) };
        // All that go out for this question have the same ones. New ones can take 15 s and more to fetch, and if these have run out meanwhile, that's an answer, too.
        let creds = self.creds_in_time(false)?;
        let (this, path, query, signs) = (self.clone(), path.to_string(), query.to_vec(), creds.clone());
        let request = move |client: &reqwest::Client| {
            if query.is_empty() {
                let is_ranged = extra.iter().any(|(name, _)| name == "range");
                let requests = if is_ranged { &this.metrics.range_requests } else { &this.metrics.get_requests };
                requests.fetch_add(1, Ordering::Relaxed);
            }
            let (url, headers) = this.signed(&path, &query, extra.clone(), &signs)?;
            Ok(headers.iter().fold(client.get(url), |request, (name, value)| request.header(name, value)).build()?)
        };
        let usual = Duration::from_millis(self.config.request_timeout_ms);
        let mut question = Question::new(questions, Box::new(request), usual, Arc::clone(&self.answers_in));
        match question.wait(self.patience().unwrap_or(NO_SIGN_FOR), until) {
            Ok(answer) => {
                self.heard(answer.version);
                Ok(Some((answer, creds)))
            }
            Err(e) => {
                if e.is_no_answer() {
                    patience::stays_open(question);
                }
                Err(e)
            }
        }
    }

    /// Its address, and all of its headers.
    fn signed(&self, path: &str, query: &[(String, String)], mut extra: Headers, creds: &AwsCredentials) -> Result<(String, Headers), S3Error> {
        creds.append_session_header(&mut extra);
        let host = self.config.host_header()?;
        let signed = sign_request("GET", &host, path, query, &extra, &[], &creds.access_key, &creds.secret_key, &self.config.region, Utc::now());
        extra.extend([
            ("x-amz-date".to_string(), signed.amz_date),
            ("x-amz-content-sha256".to_string(), signed.content_sha256),
            ("authorization".to_string(), signed.authorization),
        ]);
        Ok((self.config.full_url(path, query)?, extra))
    }

    /// Every download but `get_range_once`. `None` is the answer "304 Not Modified".
    fn get(
        &self,
        key: &str,
        range: Option<(u64, u64)>,
        if_none_match: Option<&str>,
    ) -> Result<Option<ObjectData>, S3Error> {
        if self.patience().is_some() {
            return self.ask(key, range, if_none_match, None);
        }
        let mut got = Partial::default();
        let mut attempt = 0;
        let mut token_refreshed = false;
        loop {
            let before = got.body.len();
            match self.get_once(key, range, if_none_match, None, &mut got) {
                Ok(data) => return Ok(data),
                Err(e) if self.creds.is_dynamic() && is_expired_token_error(&e) && !token_refreshed => {
                    token_refreshed = true;
                    let _ = self.creds.force_refresh_blocking()?;
                }
                Err(e) if e.is_retryable() => {
                    // On a slow network, each request brings a part. It has only failed if that's too little, or if it stopped.
                    let came = got.body.len().saturating_sub(before) as u64;
                    let failed = !matches!(e, S3Error::TooSlow(_)) || came <= got.len() / 16;
                    if failed && attempt >= self.config.max_retries {
                        return Err(e);
                    }
                    self.metrics.retries.fetch_add(1, Ordering::Relaxed);
                    std::thread::sleep(retry_backoff(attempt));
                    attempt += u32::from(failed);
                }
                Err(e) => return Err(e),
            }
        }
    }

    /// One request of a download. It only asks for what isn't in `got` yet, and leaves there what has arrived if it fails.
    fn get_once(
        &self,
        key: &str,
        range: Option<(u64, u64)>,
        if_none_match: Option<&str>,
        timeout: Option<Duration>,
        got: &mut Partial,
    ) -> Result<Option<ObjectData>, S3Error> {
        let have = got.body.len() as u64;
        let from = have + range.map_or(0, |(start, _)| start);
        let mut extra = Vec::new();
        match range {
            Some((_, end)) => extra.push(("range".to_string(), format!("bytes={from}-{end}"))),
            None if have > 0 => extra.push(("range".to_string(), format!("bytes={from}-"))),
            None => {}
        }
        if have > 0 {
            extra.push(("if-match".to_string(), header(&got.headers, ETAG).to_string()));
        } else if let Some(etag) = if_none_match {
            extra.push(("if-none-match".to_string(), etag.to_string()));
        }
        let ranged = have > 0 || range.is_some();
        let creds = self.request_creds()?;
        let (url, headers) = self.signed(&self.config.object_path(key)?, &[], extra, &creds)?;
        let requests = if ranged { &self.metrics.range_requests } else { &self.metrics.get_requests };
        requests.fetch_add(1, Ordering::Relaxed);
        let req = headers.iter().fold(self.http.get(url), |request, (name, value)| request.header(name, value));
        let resp = self.send(req, timeout)?;
        let status = resp.status().as_u16();
        if status == 304 && if_none_match.is_some() && have == 0 {
            let _ = resp.bytes();
            return Ok(None);
        }
        if status == 404 {
            let _ = resp.bytes();
            return Err(S3Error::NotFound(key.to_string()));
        }
        let goes_on = status == 206
            && header(resp.headers(), CONTENT_RANGE).starts_with(&format!("bytes {from}-"))
            && header(resp.headers(), ETAG) == header(&got.headers, ETAG);
        if have > 0 && !goes_on && matches!(status, 200 | 206 | 412 | 416) {
            *got = Partial::default();
            return Err(S3Error::Status {
                status: 502,
                key: key.to_string(),
                body: "the object was replaced during its download, or the bucket can't send the rest of it".into(),
            });
        }
        if status != 200 && !(status == 206 && ranged) {
            let headers = resp.headers().clone();
            let body = resp.text().unwrap_or_default();
            return Err(self.config.status_error(&creds, status, key, &headers, &body));
        }
        if have == 0 {
            (got.status, got.headers) = (status, resp.headers().clone());
        }
        // A bucket that answers a range with the whole object has sent another part than the one asked for.
        let can_go_on = got.can_go_on() && got.status == if range.is_some() { 206 } else { 200 };
        if let Err(e) = self.read_body(key, resp, &mut got.body, can_go_on) {
            if !can_go_on {
                *got = Partial::default();
            }
            return Err(e);
        }
        let whole = std::mem::take(got);
        if have > 0 && whole.body.len() as u64 != whole.len() {
            return Err(S3Error::Status {
                status: 502,
                key: key.to_string(),
                body: format!("expected {} bytes, got {}", whole.len(), whole.body.len()),
            });
        }
        let etag = header(&whole.headers, ETAG).to_string();
        let mut body = Bytes::from(whole.body);
        if let Some((start, end)) = range {
            body = validate_range_response(key, whole.status, start, end, &whole.headers, body)?;
        }
        self.metrics.bytes_downloaded.fetch_add(body.len() as u64, Ordering::Relaxed);
        Ok(Some(ObjectData { body, etag }))
    }

    /// Reads an answer to its end, unless its connection is too slow: that's one that isn't through after the request timeout, or not
    /// even half through after half of it, if the next request can go on from there, over another connection.
    fn read_body(
        &self,
        key: &str,
        mut resp: reqwest::blocking::Response,
        body: &mut Vec<u8>,
        can_go_on: bool,
    ) -> Result<(), S3Error> {
        let limit = Duration::from_millis(self.config.request_timeout_ms);
        let (began, before) = (Instant::now(), body.len());
        let len = resp.content_length().unwrap_or(u64::MAX);
        body.reserve_exact(len.min(64 * 1024 * 1024) as usize + 1);
        loop {
            let at = body.len();
            // One byte more than there is, to see the end.
            let left = len.saturating_sub((at - before) as u64);
            body.resize(at + left.clamp(1, READ_BYTES as u64) as usize, 0);
            let read = std::io::Read::read(&mut resp, &mut body[at..]);
            body.truncate(at + *read.as_ref().unwrap_or(&0));
            match read {
                Ok(0) => {
                    body.shrink_to_fit(); // it can stay in a cache
                    return Ok(());
                }
                Ok(_) => {}
                Err(e) => {
                    return Err(match e.downcast::<reqwest::Error>() {
                        Ok(e) => S3Error::Http(e),
                        Err(e) => S3Error::Config(format!("cannot read the answer: {e}")),
                    });
                }
            }
            let (took, came) = (began.elapsed(), (body.len() - before) as u64);
            if came < len && (took > limit || (can_go_on && took > limit / 2 && came < len / 2)) {
                return Err(S3Error::TooSlow(format!("{came} of {len} bytes of {key} came in {} s", took.as_secs())));
            }
        }
    }

    fn put_internal(
        &self,
        key: &str,
        body: Vec<u8>,
        if_none_match: Option<&str>,
        if_match: Option<&str>,
    ) -> Result<String, S3Error> {
        let body = Bytes::from(body);
        // Conditional PUTs (`If-None-Match` / `If-Match`) are NOT idempotent under ambiguous
        // transport/5xx errors: retrying a winning write turns it into a false 412 fence!
        // Surface the error immediately so callers can run CRC/lease recovery safely.
        if if_none_match.is_some() || if_match.is_some() {
            match self.put_once(key, &body, if_none_match, if_match, None, None) {
                Err(e) if self.creds.is_dynamic() && is_expired_token_error(&e) => {
                    let _ = self.creds.force_refresh_blocking()?;
                    return self.put_once(key, &body, if_none_match, if_match, None, None);
                }
                other => return other,
            }
        }
        let mut attempt = 0;
        let mut token_refreshed = false;
        loop {
            match self.put_once(key, &body, if_none_match, if_match, None, None) {
                Ok(etag) => return Ok(etag),
                Err(e) if self.creds.is_dynamic() && is_expired_token_error(&e) && !token_refreshed => {
                    token_refreshed = true;
                    let _ = self.creds.force_refresh_blocking()?;
                    continue;
                }
                Err(e) if e.is_retryable() && attempt < self.config.max_retries => {
                    self.metrics.retries.fetch_add(1, Ordering::Relaxed);
                    std::thread::sleep(retry_backoff(attempt));
                    attempt += 1;
                }
                Err(e) => return Err(e),
            }
        }
    }

    fn put_once(
        &self,
        key: &str,
        body: &Bytes,
        if_none_match: Option<&str>,
        if_match: Option<&str>,
        timeout: Option<Duration>,
        on_the_way: Option<&mut StillOnTheWay>,
    ) -> Result<String, S3Error> {
        let creds = self.request_creds()?;
        let path = self.config.object_path(key)?;
        let host = self.config.host_header()?;
        let mut extra = Vec::new();
        if let Some(v) = if_none_match {
            extra.push(("if-none-match".to_string(), v.to_string()));
        }
        if let Some(v) = if_match {
            extra.push(("if-match".to_string(), v.to_string()));
        }
        creds.append_session_header(&mut extra);
        let signed = sign_request(
            "PUT",
            &host,
            &path,
            &[],
            &extra,
            body,
            &creds.access_key,
            &creds.secret_key,
            &self.config.region,
            Utc::now(),
        );
        let url = self.config.full_url(&path, &[])?;
        let body_len = body.len() as u64;
        self.metrics.put_requests.fetch_add(1, Ordering::Relaxed);
        let mut headers = vec![
            ("x-amz-date", signed.amz_date),
            ("x-amz-content-sha256", signed.content_sha256),
            ("authorization", signed.authorization),
        ];
        headers.extend(creds.session_token.clone().map(|token| ("x-amz-security-token", token)));
        headers.extend(if_none_match.map(|etag| ("if-none-match", etag.to_string())));
        headers.extend(if_match.map(|etag| ("if-match", etag.to_string())));
        let timeout = timeout.unwrap_or_else(|| {
            Duration::from_millis(self.config.request_timeout_ms)
                + Duration::from_secs(body_len / SLOWEST_UPLOAD_BYTES_PER_SEC)
        });
        // With HTTP/2, an upload that's given up ends by itself, so it goes the way of all others. Whoever looks for it is behind it there, and hears
        // whether what was on its way already was all of it. A large upload is hardly ever the first request. If it is, it goes that way, too.
        // Without a thread for one of its own, it goes on in the background.
        let of_its_own = body.len() > SMALL_UPLOAD_BYTES && self.http_1.load(Ordering::Relaxed);
        let uploader = if of_its_own { Uploader::get(&self.config).ok() } else { None };
        let answer = match &uploader {
            Some(uploader) => uploader.put(url, &headers, body.clone(), timeout).map(|(version, answer)| {
                self.heard(version);
                answer
            }),
            None => {
                let request = headers.iter().fold(self.http.put(url), |request, (name, value)| request.header(*name, value));
                let answer = self.send(request.body(body.clone()), Some(self.patience().map_or(timeout, |limit| limit.min(timeout))));
                answer.map(|answer| (answer.status().as_u16(), answer.headers().clone(), answer.bytes().unwrap_or_default())).map_err(S3Error::from)
            }
        };
        let (status, headers, answer) = match answer {
            Ok(answer) => answer,
            Err(e) => {
                if e.is_no_answer() && self.patience().is_some() {
                    patience::no_answer();
                }
                let gave_up = matches!(&e, S3Error::Http(e) if e.is_timeout() && !e.is_connect());
                if let (true, Some(uploader), Some(on_the_way)) = (gave_up, uploader, on_the_way) {
                    on_the_way.keep(uploader, timeout);
                }
                return Err(e);
            }
        };
        // Not a 409, see `is_retryable`.
        if status == 412 {
            self.metrics
                .precondition_failures
                .fetch_add(1, Ordering::Relaxed);
            return Err(S3Error::PreconditionFailed(key.to_string()));
        }
        if status != 200 && status != 201 {
            return Err(self.config.status_error(&creds, status, key, &headers, &String::from_utf8_lossy(&answer)));
        }
        self.metrics
            .bytes_uploaded
            .fetch_add(body_len, Ordering::Relaxed);
        let etag = headers
            .get(ETAG)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_string();
        if let Some(uploader) = uploader {
            uploader.waits_for_the_next();
        }
        Ok(etag)
    }

    pub fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.put_internal(key, body, None, None)
    }

    pub fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
        self.put_internal(key, body, Some("*"), None)
    }

    /// `put_if_none_match` with a per-request timeout that overrides the client-wide
    /// `request_timeout_ms` for this one request (e.g. a small commit LTX that must not hold a
    /// SQLite write lock for the full default timeout when a pooled connection hangs).
    /// Not retried, like every conditional PUT.
    pub fn put_if_none_match_with_timeout(
        &self,
        key: &str,
        body: Vec<u8>,
        timeout: Duration,
    ) -> Result<String, S3Error> {
        self.put_new(key, &body.into(), Some(timeout), None)
    }

    /// For whoever sends the same file again if its time runs out. The upload goes on then, for as long as `on_the_way` is there.
    pub fn put_if_none_match_again(&self, key: &str, body: Vec<u8>, timeout: Option<Duration>, on_the_way: &mut StillOnTheWay) -> Result<String, S3Error> {
        self.put_new(key, &body.into(), timeout, Some(on_the_way))
    }

    fn put_new(&self, key: &str, body: &Bytes, timeout: Option<Duration>, mut on_the_way: Option<&mut StillOnTheWay>) -> Result<String, S3Error> {
        match self.put_once(key, body, Some("*"), None, timeout, on_the_way.as_deref_mut()) {
            Err(e) if self.creds.is_dynamic() && is_expired_token_error(&e) => {
                let _ = self.creds.force_refresh_blocking()?;
                self.put_once(key, body, Some("*"), None, timeout, on_the_way)
            }
            other => other,
        }
    }

    pub fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
        let normalized = normalize_if_match_etag(etag)?;
        self.put_internal(key, body, None, Some(&normalized))
    }

    /// Native server-side S3/R2 `CopyObject` (`PUT` + `x-amz-copy-source`) — copies objects
    /// inside the bucket with zero client download/upload bandwidth!
    pub fn copy_object(&self, src_key: &str, dst_key: &str) -> Result<String, S3Error> {
        let mut attempt = 0;
        let mut token_refreshed = false;
        loop {
            match self.copy_object_once(src_key, dst_key) {
                Ok(etag) => return Ok(etag),
                Err(e) if self.creds.is_dynamic() && is_expired_token_error(&e) && !token_refreshed => {
                    token_refreshed = true;
                    let _ = self.creds.force_refresh_blocking()?;
                    continue;
                }
                Err(e) if e.is_retryable() && attempt < self.config.max_retries => {
                    self.metrics.retries.fetch_add(1, Ordering::Relaxed);
                    std::thread::sleep(retry_backoff(attempt));
                    attempt += 1;
                }
                Err(e) => return Err(e),
            }
        }
    }

    fn copy_object_once(&self, src_key: &str, dst_key: &str) -> Result<String, S3Error> {
        let creds = self.request_creds()?;
        let path = self.config.object_path(dst_key)?;
        let clean_src = S3Config::validate_and_normalize_key(src_key)?;
        if clean_src.is_empty() {
            return Err(S3Error::Config(format!(
                "invalid S3 copy source key {:?}: normalized key must not be empty",
                src_key
            )));
        }
        let host = self.config.host_header()?;
        let encoded_src = format!(
            "/{}/{}",
            uri_encode(&self.config.bucket, true),
            uri_encode(&clean_src, false)
        );
        let mut extra: Vec<(String, String)> =
            vec![("x-amz-copy-source".to_string(), encoded_src.clone())];
        creds.append_session_header(&mut extra);
        let signed = sign_request(
            "PUT",
            &host,
            &path,
            &[],
            &extra,
            &[],
            &creds.access_key,
            &creds.secret_key,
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
        if let Some(ref tok) = creds.session_token {
            req = req.header("x-amz-security-token", tok);
        }
        let resp = self.send(req.body(Vec::new()), None)?;
        let status = resp.status();
        let headers = resp.headers().clone();
        if !status.is_success() {
            let resp_body = resp.text().unwrap_or_default();
            return Err(self
                .config
                .status_error(&creds, status.as_u16(), dst_key, &headers, &resp_body));
        }
        let resp_body = resp.text()?;
        let header_etag = headers.get(ETAG).and_then(|v| v.to_str().ok());
        parse_copy_object_response(dst_key, &resp_body, header_etag, &creds.sent())
    }

    pub fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        let mut attempt = 0;
        let mut token_refreshed = false;
        loop {
            match self.delete_object_once(key, None) {
                Ok(()) => return Ok(()),
                Err(e) if self.creds.is_dynamic() && is_expired_token_error(&e) && !token_refreshed => {
                    token_refreshed = true;
                    let _ = self.creds.force_refresh_blocking()?;
                    continue;
                }
                Err(e) if e.is_retryable() && attempt < self.config.max_retries => {
                    self.metrics.retries.fetch_add(1, Ordering::Relaxed);
                    std::thread::sleep(retry_backoff(attempt));
                    attempt += 1;
                }
                Err(e) => return Err(e),
            }
        }
    }

    fn delete_object_once(&self, key: &str, timeout: Option<Duration>) -> Result<(), S3Error> {
        let creds = self.request_creds()?;
        let path = self.config.object_path(key)?;
        let host = self.config.host_header()?;
        let mut extra = Vec::new();
        creds.append_session_header(&mut extra);
        let signed = sign_request(
            "DELETE",
            &host,
            &path,
            &[],
            &extra,
            &[],
            &creds.access_key,
            &creds.secret_key,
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
        if let Some(ref tok) = creds.session_token {
            req = req.header("x-amz-security-token", tok);
        }
        let resp = self.send(req, timeout)?;
        let status = resp.status().as_u16();
        if status == 204 || status == 200 || status == 404 {
            Ok(())
        } else {
            let headers = resp.headers().clone();
            let body = resp.text().unwrap_or_default();
            Err(self.config.status_error(&creds, status, key, &headers, &body))
        }
    }

    /// Delete multiple keys using S3 Multi-Object Delete (`POST /?delete`, up to 1,000 keys per
    /// request), falling back cleanly to 16-worker parallel `delete_object` calls if an
    /// S3-compatible endpoint rejects `POST /?delete` (`400`/`405`/`501`).
    pub fn delete_objects(&self, keys: &[String]) -> Result<(), S3Error> {
        if keys.is_empty() {
            return Ok(());
        }
        if keys.len() == 1 {
            return self.delete_object(&keys[0]);
        }
        for chunk in keys.chunks(1_000) {
            let mut normalized = Vec::with_capacity(chunk.len());
            for key in chunk {
                let clean = S3Config::validate_and_normalize_key(key)?;
                if clean.is_empty() {
                    return Err(S3Error::Config(format!(
                        "invalid S3 object key {key:?}: normalized key must not be empty"
                    )));
                }
                normalized.push(clean);
            }
            match self.delete_objects_batch_blocking(&normalized) {
                Ok(()) => {}
                Err(S3Error::Status {
                    status: 400 | 405 | 501,
                    ..
                }) => {
                    self.delete_objects_parallel_fallback(&normalized)?;
                }
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }

    /// [`Self::delete_objects`] for what can also stay: every request has `timeout`, and nothing is asked again after the first one that fails.
    pub fn delete_objects_once(&self, keys: &[String], timeout: Duration) -> Result<(), S3Error> {
        let keys = keys.iter().map(|key| S3Config::validate_and_normalize_key(key)).collect::<Result<Vec<_>, _>>()?;
        keys.chunks(1_000).try_for_each(|keys| match self.delete_objects_batch_once_blocking(keys, Some(timeout)) {
            Err(S3Error::Status { status: 400 | 405 | 501, .. }) => keys.iter().try_for_each(|key| self.delete_object_once(key, Some(timeout))),
            asked => asked.map(drop),
        })
    }

    fn delete_objects_parallel_fallback(&self, keys: &[String]) -> Result<(), S3Error> {
        let workers = keys.len().min(16);
        let next_idx = AtomicUsize::new(0);
        let first_err: std::sync::Mutex<Option<S3Error>> = std::sync::Mutex::new(None);
        std::thread::scope(|s| {
            for _ in 0..workers {
                let next_idx = &next_idx;
                let first_err = &first_err;
                beside(s, move || loop {
                    if first_err.lock().unwrap_or_else(|e| e.into_inner()).is_some() {
                        break;
                    }
                    let i = next_idx.fetch_add(1, Ordering::Relaxed);
                    if i >= keys.len() {
                        break;
                    }
                    if let Err(e) = self.delete_object(&keys[i]) {
                        let mut guard = first_err.lock().unwrap_or_else(|e| e.into_inner());
                        if guard.is_none() {
                            *guard = Some(e);
                        }
                        break;
                    }
                });
            }
        });
        if let Some(err) = first_err.into_inner().unwrap_or_else(|e| e.into_inner()) {
            return Err(err);
        }
        Ok(())
    }

    fn delete_objects_batch_blocking(&self, keys: &[String]) -> Result<(), S3Error> {
        let mut remaining: Vec<String> = keys.to_vec();
        let mut attempt = 0;
        let mut token_refreshed = false;
        loop {
            match self.delete_objects_batch_once_blocking(&remaining, None) {
                Ok(BatchDeleteOutcome::Complete) => return Ok(()),
                Ok(BatchDeleteOutcome::PartialRetryable(failed_keys))
                    if attempt < self.config.max_retries =>
                {
                    self.metrics.retries.fetch_add(1, Ordering::Relaxed);
                    remaining = failed_keys;
                    std::thread::sleep(retry_backoff(attempt));
                    attempt += 1;
                }
                Ok(BatchDeleteOutcome::PartialRetryable(failed_keys)) => {
                    return Err(S3Error::Status {
                        status: 503,
                        key: failed_keys.first().cloned().unwrap_or_default(),
                        body: format!(
                            "batch DeleteObjects failed for {} key(s) after retries",
                            failed_keys.len()
                        ),
                    });
                }
                Err(e)
                    if self.creds.is_dynamic()
                        && is_expired_token_error(&e)
                        && !token_refreshed =>
                {
                    token_refreshed = true;
                    let _ = self.creds.force_refresh_blocking()?;
                    continue;
                }
                Err(e) if e.is_retryable() && attempt < self.config.max_retries => {
                    self.metrics.retries.fetch_add(1, Ordering::Relaxed);
                    std::thread::sleep(retry_backoff(attempt));
                    attempt += 1;
                }
                Err(e) => return Err(e),
            }
        }
    }

    fn delete_objects_batch_once_blocking(
        &self,
        keys: &[String],
        timeout: Option<Duration>,
    ) -> Result<BatchDeleteOutcome, S3Error> {
        let creds = self.request_creds()?;
        let path = self.config.bucket_path();
        let host = self.config.host_header()?;
        let xml_body = build_delete_objects_xml(keys);
        let content_md5 = base64::engine::general_purpose::STANDARD.encode(md5_digest(&xml_body));
        let query = vec![("delete".to_string(), String::new())];
        let mut extra = vec![
            ("content-md5".to_string(), content_md5.clone()),
            ("content-type".to_string(), "application/xml".to_string()),
        ];
        creds.append_session_header(&mut extra);
        let signed = sign_request(
            "POST",
            &host,
            &path,
            &query,
            &extra,
            &xml_body,
            &creds.access_key,
            &creds.secret_key,
            &self.config.region,
            Utc::now(),
        );
        let url = self.config.full_url(&path, &query)?;
        self.metrics.delete_requests.fetch_add(1, Ordering::Relaxed);
        let mut req = self
            .http
            .post(url)
            .header("content-md5", content_md5)
            .header("content-type", "application/xml")
            .header("x-amz-date", signed.amz_date)
            .header("x-amz-content-sha256", signed.content_sha256)
            .header(AUTHORIZATION, signed.authorization);
        if let Some(ref tok) = creds.session_token {
            req = req.header("x-amz-security-token", tok);
        }
        let resp = self.send(req.body(xml_body), timeout)?;
        let status = resp.status().as_u16();
        let headers = resp.headers().clone();
        let resp_body = resp.text().unwrap_or_default();
        if status != 200 {
            return Err(self
                .config
                .status_error(&creds, status, keys.first().map(|s| s.as_str()).unwrap_or(""), &headers, &resp_body));
        }
        parse_delete_objects_response(&resp_body, &creds.sent())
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
        let norm_prefix = S3Config::validate_and_normalize_prefix(prefix)?;
        let norm_start_after = match start_after {
            Some(sa) => Some(S3Config::validate_and_normalize_prefix(sa)?),
            None => None,
        };
        let mut results = Vec::new();
        let mut continuation: Option<String> = None;
        let mut seen_tokens = std::collections::HashSet::new();
        let mut pages = 0usize;
        loop {
            pages += 1;
            if pages > MAX_LIST_PAGES {
                return Err(S3Error::Config(format!(
                    "S3 ListObjectsV2 pagination exceeded {MAX_LIST_PAGES} pages for prefix {norm_prefix:?}"
                )));
            }
            let (page, next_token) = {
                let sa = if continuation.is_none() {
                    norm_start_after.as_deref()
                } else {
                    None
                };
                let mut attempt = 0;
                let mut token_refreshed = false;
                loop {
                    match self.list_prefix_page(&norm_prefix, sa, continuation.as_deref()) {
                        Ok(pair) => break pair,
                        Err(e) if self.creds.is_dynamic() && is_expired_token_error(&e) && !token_refreshed => {
                            token_refreshed = true;
                            let _ = self.creds_in_time(true)?;
                            continue;
                        }
                        Err(e) if e.is_retryable() && attempt < self.config.max_retries && !(self.patience().is_some() && e.is_no_answer()) => {
                            self.metrics.retries.fetch_add(1, Ordering::Relaxed);
                            std::thread::sleep(retry_backoff(attempt));
                            attempt += 1;
                        }
                        Err(e) => return Err(e),
                    }
                }
            };
            for obj in page {
                if !obj.key.starts_with(&norm_prefix) {
                    return Err(S3Error::Config(format!(
                        "S3 ListObjectsV2 returned out-of-prefix key {:?} for requested prefix {:?}",
                        obj.key, norm_prefix
                    )));
                }
                results.push(obj);
            }
            match next_token {
                Some(t) if !t.is_empty() => {
                    if !seen_tokens.insert(t.clone()) {
                        return Err(S3Error::Config(format!(
                            "S3 ListObjectsV2 repeated continuation token for prefix {norm_prefix:?}"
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
        let from = start_after.map(|key| ("start-after", key)).into_iter().chain(continuation.map(|token| ("continuation-token", token)));
        let (xml, creds) = self.list_answer(prefix, from, None)?;
        parse_list_v2_xml(&xml, prefix, &creds.sent())
    }

    /// The names of the folders directly below `prefix`, at most 1,000. One request, however much is in them, and it gives up after `timeout`.
    pub fn folders(&self, prefix: &str, timeout: Duration) -> Result<Vec<String>, S3Error> {
        let (xml, _) = self.list_answer(prefix, [("delimiter", "/")], Some(timeout))?;
        let folders = xml.split("<CommonPrefixes>").skip(1).filter_map(|part| extract_tag(part, "Prefix"));
        Ok(folders.filter_map(|path| Some(unescape_xml(path).strip_prefix(prefix)?.trim_end_matches('/').to_string())).collect())
    }

    fn list_answer<'a>(
        &self,
        prefix: &str,
        more: impl IntoIterator<Item = (&'a str, &'a str)>,
        timeout: Option<Duration>,
    ) -> Result<(String, AwsCredentials), S3Error> {
        let path = self.config.bucket_path();
        let mut query = vec![
            ("list-type".to_string(), "2".to_string()),
            ("prefix".to_string(), prefix.to_string()),
        ];
        query.extend(more.into_iter().map(|(name, value)| (name.to_string(), value.to_string())));
        if self.patience().is_some()
            && let Some((answer, creds)) = self.question(&path, &query, Vec::new(), None)?
        {
            let xml = String::from_utf8_lossy(&answer.body);
            return match answer.status {
                200 => Ok((xml.into_owned(), creds)),
                status => Err(self.config.status_error(&creds, status, prefix, &answer.headers, &xml)),
            };
        }
        let creds = self.request_creds()?;
        let (url, headers) = self.signed(&path, &query, Vec::new(), &creds)?;
        let req = headers.iter().fold(self.http.get(url), |request, (name, value)| request.header(name, value));
        let resp = self.send(req, timeout)?;
        let status = resp.status().as_u16();
        let headers = resp.headers().clone();
        if status != 200 {
            let xml = resp.text().unwrap_or_default();
            return Err(self.config.status_error(&creds, status, prefix, &headers, &xml));
        }
        Ok((resp.text()?, creds))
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
            bucket_created: false,
            if_none_match_create_ok: false,
            if_none_match_412_fence_ok: false,
            if_match_cas_ok: false,
            if_match_stale_412_ok: false,
            range_read_ok: false,
            list_ok: false,
            delete_ok: false,
            put_rtt_ms: 0,
            range_rtt_ms: 0,
            error: None,
        };

        let probe_key = format!("_ephemeral_doctor/{}.probe", uuid::Uuid::new_v4());
        match self.create_bucket_if_missing() {
            Ok(created) => (report.bucket_ok, report.bucket_created) = (true, created),
            Err(e) => {
                report.error = Some(format!("ensure_bucket failed: {e}"));
                return report;
            }
        }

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
            Err(S3Error::PreconditionFailed(_) | S3Error::Status { status: 409, .. }) => report.if_none_match_412_fence_ok = true,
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
            Err(S3Error::PreconditionFailed(_) | S3Error::Status { status: 409, .. }) => report.if_match_stale_412_ok = true,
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

        match self.list_prefix(&probe_key) {
            Ok(found) if found.iter().any(|object| object.key == probe_key) => report.list_ok = true,
            other => {
                report.error = Some(match other {
                    Err(error) => self.config.is_no_bucket(error).to_string(),
                    Ok(_) => "the list of the bucket doesn't have what was just written".into(),
                });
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
            && report.list_ok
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
        rest = &rest[amp + 1..];
        match rest.split_once(';').and_then(|(name, behind)| Some((xml_character(name)?, behind))) {
            Some((character, behind)) => {
                out.push(character);
                rest = behind;
            }
            None => out.push('&'),
        }
    }
    out.push_str(rest);
    out
}

/// What stands between `&` and `;`. MinIO and other servers written in Go send `'` as `&#39;` and `"` as `&#34;`.
fn xml_character(name: &str) -> Option<char> {
    let Some(number) = name.strip_prefix('#') else {
        return match name {
            "amp" => Some('&'),
            "lt" => Some('<'),
            "gt" => Some('>'),
            "quot" => Some('"'),
            "apos" => Some('\''),
            _ => None,
        };
    };
    let (digits, radix) = number.strip_prefix('x').map_or((number, 10), |hex| (hex, 16));
    if !digits.chars().all(|digit| digit.is_digit(radix)) {
        return None; // `from_str_radix` takes a sign, too
    }
    char::from_u32(u32::from_str_radix(digits, radix).ok()?)
}

fn escape_xml(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            other => out.push(other),
        }
    }
    out
}

#[derive(Debug)]
enum BatchDeleteOutcome {
    Complete,
    PartialRetryable(Vec<String>),
}

fn build_delete_objects_xml(keys: &[String]) -> Vec<u8> {
    let mut xml = String::with_capacity(96 + keys.len() * 64);
    xml.push_str("<Delete xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Quiet>true</Quiet>");
    for key in keys {
        xml.push_str("<Object><Key>");
        xml.push_str(&escape_xml(key));
        xml.push_str("</Key></Object>");
    }
    xml.push_str("</Delete>");
    xml.into_bytes()
}

fn parse_delete_objects_response(xml: &str, secrets: &[&str]) -> Result<BatchDeleteOutcome, S3Error> {
    if !xml.is_empty() && !xml.contains("<DeleteResult") {
        let snippet = answer::begin(xml, secrets);
        return Err(S3Error::Status {
            status: 502,
            key: "delete".to_string(),
            body: format!("invalid DeleteObjects XML response: {snippet}"),
        });
    }
    let mut retryable_keys: Vec<String> = Vec::new();
    let mut rest = xml;
    while let Some(idx) = rest.find("<Error>") {
        let after = &rest[idx + "<Error>".len()..];
        let Some(end) = after.find("</Error>") else {
            return Err(S3Error::Status {
                status: 502,
                key: "delete".to_string(),
                body: "truncated DeleteObjects XML response (unclosed <Error>)".to_string(),
            });
        };
        let block = &after[..end];
        let key = extract_tag(block, "Key").map(unescape_xml).unwrap_or_default();
        let code = extract_tag(block, "Code").map(unescape_xml).unwrap_or_default();
        let message = extract_tag(block, "Message").map(unescape_xml).unwrap_or_default();
        if code != "NoSuchKey" {
            let is_transient = matches!(
                code.as_str(),
                "InternalError" | "SlowDown" | "ServiceUnavailable" | "RequestTimeout"
            );
            if is_transient && !key.is_empty() {
                retryable_keys.push(key);
            } else {
                let status = if code == "AccessDenied" { 403 } else { 500 };
                return Err(S3Error::Status {
                    status,
                    key,
                    body: answer::short(&format!("DeleteObjects error ({code}): {message}"), secrets),
                });
            }
        }
        rest = &after[end + "</Error>".len()..];
    }
    if retryable_keys.is_empty() {
        Ok(BatchDeleteOutcome::Complete)
    } else {
        Ok(BatchDeleteOutcome::PartialRetryable(retryable_keys))
    }
}

/// Pure-Rust RFC 1321 MD5 digest solely for the S3 `Content-MD5` header required by
/// `POST /?delete` Multi-Object Delete across AWS S3, Cloudflare R2, MinIO, and RustFS.
fn md5_digest(input: &[u8]) -> [u8; 16] {
    const S: [u32; 64] = [
        7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 5, 9, 14, 20, 5, 9, 14, 20,
        5, 9, 14, 20, 5, 9, 14, 20, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23,
        6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21,
    ];
    const K: [u32; 64] = [
        0xd76aa478, 0xe8c7b756, 0x242070db, 0xc1bdceee, 0xf57c0faf, 0x4787c62a, 0xa8304613,
        0xfd469501, 0x698098d8, 0x8b44f7af, 0xffff5bb1, 0x895cd7be, 0x6b901122, 0xfd987193,
        0xa679438e, 0x49b40821, 0xf61e2562, 0xc040b340, 0x265e5a51, 0xe9b6c7aa, 0xd62f105d,
        0x02441453, 0xd8a1e681, 0xe7d3fbc8, 0x21e1cde6, 0xc33707d6, 0xf4d50d87, 0x455a14ed,
        0xa9e3e905, 0xfcefa3f8, 0x676f02d9, 0x8d2a4c8a, 0xfffa3942, 0x8771f681, 0x6d9d6122,
        0xfde5380c, 0xa4beea44, 0x4bdecfa9, 0xf6bb4b60, 0xbebfbc70, 0x289b7ec6, 0xeaa127fa,
        0xd4ef3085, 0x04881d05, 0xd9d4d039, 0xe6db99e5, 0x1fa27cf8, 0xc4ac5665, 0xf4292244,
        0x432aff97, 0xab9423a7, 0xfc93a039, 0x655b59c3, 0x8f0ccc92, 0xffeff47d, 0x85845dd1,
        0x6fa87e4f, 0xfe2ce6e0, 0xa3014314, 0x4e0811a1, 0xf7537e82, 0xbd3af235, 0x2ad7d2bb,
        0xeb86d391,
    ];
    let mut a0: u32 = 0x67452301;
    let mut b0: u32 = 0xefcdab89;
    let mut c0: u32 = 0x98badcfe;
    let mut d0: u32 = 0x10325476;

    let bit_len = (input.len() as u64).wrapping_mul(8);
    let mut msg = Vec::with_capacity(input.len() + 72);
    msg.extend_from_slice(input);
    msg.push(0x80);
    while (msg.len() % 64) != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bit_len.to_le_bytes());

    for chunk in msg.as_chunks::<64>().0 {
        let mut m = [0u32; 16];
        for (i, word) in m.iter_mut().enumerate() {
            let off = i * 4;
            *word = u32::from_le_bytes([chunk[off], chunk[off + 1], chunk[off + 2], chunk[off + 3]]);
        }
        let (mut a, mut b, mut c, mut d) = (a0, b0, c0, d0);
        for i in 0..64 {
            let (f, g) = match i {
                0..=15 => ((b & c) | ((!b) & d), i),
                16..=31 => ((d & b) | ((!d) & c), (5 * i + 1) % 16),
                32..=47 => (b ^ c ^ d, (3 * i + 5) % 16),
                _ => (c ^ (b | (!d)), (7 * i) % 16),
            };
            let temp = d;
            d = c;
            c = b;
            b = b.wrapping_add(
                a.wrapping_add(f)
                    .wrapping_add(K[i])
                    .wrapping_add(m[g])
                    .rotate_left(S[i]),
            );
            a = temp;
        }
        a0 = a0.wrapping_add(a);
        b0 = b0.wrapping_add(b);
        c0 = c0.wrapping_add(c);
        d0 = d0.wrapping_add(d);
    }

    let mut out = [0u8; 16];
    out[0..4].copy_from_slice(&a0.to_le_bytes());
    out[4..8].copy_from_slice(&b0.to_le_bytes());
    out[8..12].copy_from_slice(&c0.to_le_bytes());
    out[12..16].copy_from_slice(&d0.to_le_bytes());
    out
}

fn validate_range_response(
    key: &str,
    status: u16,
    start: u64,
    end_inclusive: u64,
    headers: &reqwest::header::HeaderMap,
    body: Bytes,
) -> Result<Bytes, S3Error> {
    if end_inclusive < start {
        return Err(S3Error::Config(format!(
            "invalid byte range {start}-{end_inclusive} for key {key:?}"
        )));
    }
    let requested_len = end_inclusive - start + 1;
    if let Some(cl) = headers
        .get(reqwest::header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<u64>().ok())
        && (body.len() as u64) != cl
    {
        return Err(S3Error::Status {
            status: 502,
            key: key.to_string(),
            body: format!(
                "truncated HTTP {status} range response: expected Content-Length {cl}, got {} bytes",
                body.len()
            ),
        });
    }

    if status == 200 {
        let len = body.len() as u64;
        if start == 0 {
            if len > end_inclusive {
                return Ok(body.slice(0..=(end_inclusive as usize)));
            }
            return Ok(body);
        }
        if len > end_inclusive {
            return Ok(body.slice((start as usize)..=(end_inclusive as usize)));
        }
        return Err(S3Error::Status {
            status: 502,
            key: key.to_string(),
            body: format!(
                "HTTP 200 response for Range bytes={start}-{end_inclusive} is too short ({len} bytes)"
            ),
        });
    }

    // status == 206 Partial Content
    if let Some(cr) = headers
        .get(reqwest::header::CONTENT_RANGE)
        .and_then(|v| v.to_str().ok())
        && let Some(spec) = cr.trim().strip_prefix("bytes ")
        && let Some((span, total_str)) = spec.split_once('/')
        && let Some((rs, re)) = span.split_once('-')
        && let (Ok(r_start), Ok(r_end)) = (rs.trim().parse::<u64>(), re.trim().parse::<u64>())
    {
        if r_start != start || r_end < r_start || r_end > end_inclusive {
            return Err(S3Error::Status {
                status: 502,
                key: key.to_string(),
                body: format!(
                    "mismatched Content-Range '{cr}' for requested bytes={start}-{end_inclusive}"
                ),
            });
        }
        let cr_len = r_end - r_start + 1;
        if (body.len() as u64) != cr_len {
            return Err(S3Error::Status {
                status: 502,
                key: key.to_string(),
                body: format!(
                    "truncated HTTP 206 body: Content-Range '{cr}' expects {cr_len} bytes, got {}",
                    body.len()
                ),
            });
        }
        if let Ok(total) = total_str.trim().parse::<u64>()
            && total > end_inclusive
            && r_end != end_inclusive
        {
            return Err(S3Error::Status {
                status: 502,
                key: key.to_string(),
                body: format!(
                    "short HTTP 206 Content-Range '{cr}' for requested bytes={start}-{end_inclusive}"
                ),
            });
        }
    }
    if (body.len() as u64) > requested_len {
        return Err(S3Error::Status {
            status: 502,
            key: key.to_string(),
            body: format!(
                "oversized HTTP 206 body: requested at most {requested_len} bytes, got {}",
                body.len()
            ),
        });
    }
    Ok(body)
}

fn parse_copy_object_response(
    dst_key: &str,
    resp_body: &str,
    header_etag: Option<&str>,
    secrets: &[&str],
) -> Result<String, S3Error> {
    // AWS S3 can return HTTP 200 OK with an XML `<Error>` (or `<Error xmlns="...">`) body,
    // or disconnect mid-stream. Fail closed with a retryable 500 error unless `<CopyObjectResult`
    // is properly closed AND a non-empty ETag is present!
    if resp_body.contains("<Error>") || resp_body.contains("<Error ") {
        return Err(S3Error::Status {
            status: 500,
            key: dst_key.to_string(),
            body: answer::short(resp_body, secrets),
        });
    }
    let has_valid_result = resp_body.contains("<CopyObjectResult")
        && (resp_body.contains("</CopyObjectResult>") || resp_body.contains("<CopyObjectResult/>"));
    if !has_valid_result {
        let snippet = answer::begin(resp_body, secrets);
        return Err(S3Error::Status {
            status: 500,
            key: dst_key.to_string(),
            body: format!(
                "invalid or truncated CopyObject XML response (missing complete <CopyObjectResult>): {snippet}"
            ),
        });
    }
    let xml_etag = extract_tag(resp_body, "ETag")
        .map(unescape_xml)
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let etag = xml_etag.or_else(|| {
        header_etag
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string)
    });
    match etag {
        Some(e) => Ok(e),
        None => Err(S3Error::Status {
            status: 500,
            key: dst_key.to_string(),
            body: "CopyObject XML response missing non-empty <ETag>".to_string(),
        }),
    }
}

fn parse_list_v2_xml(xml: &str, prefix: &str, secrets: &[&str]) -> Result<(Vec<ListedObject>, Option<String>), S3Error> {
    let has_complete_root = xml.contains("<ListBucketResult")
        && (xml.contains("</ListBucketResult>") || xml.contains("<ListBucketResult/>"));
    if !has_complete_root {
        let snippet = answer::begin(xml, secrets);
        return Err(S3Error::Status {
            status: 502,
            key: prefix.to_string(),
            body: format!(
                "invalid or truncated ListObjectsV2 XML response (missing complete <ListBucketResult>): {snippet}"
            ),
        });
    }
    let mut items = Vec::new();
    let mut rest = xml;
    while let Some(idx) = rest.find("<Contents>") {
        let after = &rest[idx + "<Contents>".len()..];
        let Some(end) = after.find("</Contents>") else {
            return Err(S3Error::Status {
                status: 502,
                key: prefix.to_string(),
                body: "truncated ListObjectsV2 XML response (unclosed <Contents>)".to_string(),
            });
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
    let is_truncated_val = extract_tag(xml, "IsTruncated").map(|v| v.trim());
    let explicitly_not_truncated = is_truncated_val
        .map(|v| v.eq_ignore_ascii_case("false"))
        .unwrap_or(false);
    let explicitly_truncated = is_truncated_val
        .map(|v| v.eq_ignore_ascii_case("true"))
        .unwrap_or(false);
    let next_token = if explicitly_not_truncated {
        None
    } else {
        extract_tag(xml, "NextContinuationToken")
            .map(unescape_xml)
            .filter(|t| !t.is_empty())
    };
    if explicitly_truncated && next_token.is_none() {
        return Err(S3Error::Status {
            status: 502,
            key: prefix.to_string(),
            body: "invalid ListObjectsV2 XML response: IsTruncated=true without NextContinuationToken"
                .to_string(),
        });
    }
    Ok((items, next_token))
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
        assert!(ps.object_path("./litebucket.sqlite/manifest.json").is_err());
        assert!(vh.object_path("./litebucket.sqlite/manifest.json").is_err());
        assert!(ps.object_path(".").is_err());
        assert!(ps.object_path("./").is_err());
        assert!(ps.object_path("").is_err());
        assert!(ps.object_path("/").is_err());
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
        let (items, next) = parse_list_v2_xml(xml, "app/", &[]).unwrap();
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
        // From whatever stands before the bucket. It doesn't say what the bucket has done.
        for (status, may_be_done) in [(499, true), (520, true), (522, true), (524, true), (529, true), (501, false), (505, false), (400, false)] {
            assert_eq!(S3Error::Status { status, key: "k".into(), body: "".into() }.is_retryable(), may_be_done, "{status}");
        }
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
        // Characters by their number, as MinIO sends them
        assert_eq!(unescape_xml("O&#39;Brien &#34;&#x27;&#xA;&#13;&#xe9;&#128512;"), "O'Brien \"'\n\r\u{e9}\u{1f600}");
        assert_eq!(unescape_xml("&amp;#39; &#39 &#; &#x; &#+39; &#-1; &#xD800; &#99999999999; &nbsp; & ;"), "&#39; &#39 &#; &#x; &#+39; &#-1; &#xD800; &#99999999999; &nbsp; & ;");

        // 3. Respect <IsTruncated>false</IsTruncated> even if a stray NextContinuationToken appears
        let not_trunc = r#"<ListBucketResult>
          <IsTruncated>false</IsTruncated>
          <NextContinuationToken>should-be-ignored</NextContinuationToken>
          <Contents><Key>app/ltx/0000000000000001.ltx</Key><Size>100</Size><ETag>&quot;e1&quot;</ETag></Contents>
        </ListBucketResult>"#;
        let (items, next) = parse_list_v2_xml(not_trunc, "app/", &[]).unwrap();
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
        assert!(S3Config::host_is_aws("s3.cn-north-1.amazonaws.com.cn"));
        assert!(!S3Config::host_is_aws("evil-amazonaws.com.cn"));
        assert!(!S3Config::host_is_r2("evil-r2.cloudflarestorage.com"));
        assert!(S3Config::host_is_r2("acct.eu.r2.cloudflarestorage.com"));
    }

    #[test]
    fn from_lookup_namespace_isolation_all_providers_and_edge_cases() {
        let lookup = |pairs: &[(&str, &str)]| {
            let map: std::collections::HashMap<String, String> = pairs
                .iter()
                .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
                .collect();
            S3Config::from_lookup(move |k| map.get(k).cloned())
        };

        // 1. Half-configured credentials in ANY namespace must fail fast (never mix with AWS_*)
        for (ak_var, sk_var) in [
            ("LITEBUCKET_ACCESS_KEY_ID", "LITEBUCKET_SECRET_ACCESS_KEY"),
            ("S3_ACCESS_KEY_ID", "S3_SECRET_ACCESS_KEY"),
            ("LITESTREAM_ACCESS_KEY_ID", "LITESTREAM_SECRET_ACCESS_KEY"),
            ("FILESYSTEM_ACCESS_KEY_ID", "FILESYSTEM_SECRET_ACCESS_KEY"),
            ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"),
        ] {
            let only_ak = lookup(&[
                ("LITEBUCKET_BUCKET", "bkt"),
                (ak_var, "partial-ak"),
                ("AWS_SECRET_ACCESS_KEY", "fallback-sk"),
            ]);
            if ak_var != "AWS_ACCESS_KEY_ID" {
                assert!(only_ak.is_err(), "{ak_var} without {sk_var} must fail fast");
            }
            let only_sk = lookup(&[
                ("LITEBUCKET_BUCKET", "bkt"),
                (sk_var, "partial-sk"),
                ("AWS_ACCESS_KEY_ID", "fallback-ak"),
            ]);
            if sk_var != "AWS_SECRET_ACCESS_KEY" {
                assert!(only_sk.is_err(), "{sk_var} without {ak_var} must fail fast");
            }
        }

        // 2. Laravel Cloud FILESYSTEM_* must NOT inherit AWS_REGION, AWS_ENDPOINT_URL, or AWS_USE_PATH_STYLE_ENDPOINT
        let lc = lookup(&[
            ("FILESYSTEM_BUCKET", "lc-bucket"),
            ("FILESYSTEM_ACCESS_KEY_ID", "lc-ak"),
            ("FILESYSTEM_SECRET_ACCESS_KEY", "lc-sk"),
            ("FILESYSTEM_ENDPOINT", "https://acct.r2.cloudflarestorage.com"),
            ("AWS_REGION", "us-west-2"),
            ("AWS_DEFAULT_REGION", "eu-central-1"),
            ("AWS_ENDPOINT_URL", "https://evil.example.com"),
            ("AWS_USE_PATH_STYLE_ENDPOINT", "false"),
            ("AWS_SESSION_TOKEN", "sts-tok"),
        ])
        .unwrap();
        assert_eq!(lc.endpoint, "https://acct.r2.cloudflarestorage.com");
        assert_eq!(lc.region, "auto");
        assert!(lc.force_path_style);
        assert_eq!(lc.session_token, None);

        // 3. S3_* and LITESTREAM_* isolation from AWS_* + LITESTREAM_REGION precedence
        let ls = lookup(&[
            ("LITESTREAM_BUCKET", "ls-bucket"),
            ("LITESTREAM_ACCESS_KEY_ID", "ls-ak"),
            ("LITESTREAM_SECRET_ACCESS_KEY", "ls-sk"),
            ("LITESTREAM_ENDPOINT", "https://minio.internal:9000"),
            ("LITESTREAM_REGION", "eu-west-1"),
            ("LITESTREAM_REPLICA_REGION", "ap-south-1"),
            ("AWS_ENDPOINT_URL", "https://s3.us-east-1.amazonaws.com"),
            ("AWS_REGION", "us-east-1"),
            ("AWS_USE_PATH_STYLE_ENDPOINT", "false"),
        ])
        .unwrap();
        assert_eq!(ls.endpoint, "https://minio.internal:9000");
        assert_eq!(ls.region, "eu-west-1");
        assert!(ls.force_path_style);

        // 4. LITEBUCKET_ENDPOINT (non-R2 like Backblaze B2) + AWS_* credentials DOES honor AWS_REGION
        let b2 = lookup(&[
            ("LITEBUCKET_BUCKET", "b2-db"),
            ("LITEBUCKET_ENDPOINT", "https://s3.us-west-004.backblazeb2.com"),
            ("AWS_ACCESS_KEY_ID", "b2-ak"),
            ("AWS_SECRET_ACCESS_KEY", "b2-sk"),
            ("AWS_REGION", "us-west-004"),
            ("AWS_DEFAULT_REGION", "us-east-1"),
        ])
        .unwrap();
        assert_eq!(b2.endpoint, "https://s3.us-west-004.backblazeb2.com");
        assert_eq!(b2.region, "us-west-004");
        assert!(b2.force_path_style);

        // 5. LITEBUCKET_ENDPOINT (R2) + AWS_* credentials defaults region to "auto" (ignores AWS_REGION)
        let r2_aws_keys = lookup(&[
            ("LITEBUCKET_BUCKET", "r2-db"),
            ("LITEBUCKET_ENDPOINT", "https://acct.r2.cloudflarestorage.com"),
            ("AWS_ACCESS_KEY_ID", "r2-ak"),
            ("AWS_SECRET_ACCESS_KEY", "r2-sk"),
            ("AWS_REGION", "us-west-2"),
            ("AWS_USE_PATH_STYLE_ENDPOINT", "false"),
        ])
        .unwrap();
        assert_eq!(r2_aws_keys.region, "auto");
        assert!(r2_aws_keys.force_path_style);

        // 6. AWS_REGION takes precedence over AWS_DEFAULT_REGION
        let aws_reg = lookup(&[
            ("LITEBUCKET_BUCKET", "prod-db"),
            ("AWS_ACCESS_KEY_ID", "ak"),
            ("AWS_SECRET_ACCESS_KEY", "sk"),
            ("AWS_REGION", "eu-central-1"),
            ("AWS_DEFAULT_REGION", "us-east-1"),
        ])
        .unwrap();
        assert_eq!(aws_reg.region, "eu-central-1");
        assert_eq!(aws_reg.endpoint, "https://s3.eu-central-1.amazonaws.com");

        // 7. AWS China cn-* constructs .amazonaws.com.cn and infers region from regional endpoint
        let cn = lookup(&[
            ("LITEBUCKET_BUCKET", "cn-db"),
            ("AWS_ACCESS_KEY_ID", "ak"),
            ("AWS_SECRET_ACCESS_KEY", "sk"),
            ("AWS_REGION", "cn-north-1"),
        ])
        .unwrap();
        assert_eq!(cn.endpoint, "https://s3.cn-north-1.amazonaws.com.cn");
        assert!(!cn.force_path_style);

        let inferred = lookup(&[
            ("LITEBUCKET_BUCKET", "eu-db"),
            ("LITEBUCKET_ENDPOINT", "https://s3.eu-west-1.amazonaws.com"),
            ("LITEBUCKET_ACCESS_KEY_ID", "ak"),
            ("LITEBUCKET_SECRET_ACCESS_KEY", "sk"),
        ])
        .unwrap();
        assert_eq!(inferred.region, "eu-west-1");
        assert!(!inferred.force_path_style);

        // 8. Dotted AWS bucket over HTTPS defaults force_path_style=true unless explicitly false
        let dotted = lookup(&[
            ("LITEBUCKET_BUCKET", "my.app.sqlite"),
            ("AWS_ACCESS_KEY_ID", "ak"),
            ("AWS_SECRET_ACCESS_KEY", "sk"),
            ("AWS_REGION", "us-west-2"),
        ])
        .unwrap();
        assert!(dotted.force_path_style);

        let dotted_forced_vh = lookup(&[
            ("LITEBUCKET_BUCKET", "my.app.sqlite"),
            ("AWS_ACCESS_KEY_ID", "ak"),
            ("AWS_SECRET_ACCESS_KEY", "sk"),
            ("LITEBUCKET_FORCE_PATH_STYLE", "false"),
        ])
        .unwrap();
        assert!(!dotted_forced_vh.force_path_style);

        // 9. Numeric/bool env vars with whitespace/newlines & empty strings
        let trimmed = lookup(&[
            ("LITEBUCKET_BUCKET", "my-db"),
            ("AWS_ACCESS_KEY_ID", "ak"),
            ("AWS_SECRET_ACCESS_KEY", "sk"),
            ("S3_CONNECT_TIMEOUT_MS", " 1234\n"),
            ("S3_REQUEST_TIMEOUT_MS", "  "),
            ("S3_MAX_RETRIES", "5\n"),
            ("LITEBUCKET_FORCE_PATH_STYLE", "  true\n"),
        ])
        .unwrap();
        assert_eq!(trimmed.connect_timeout_ms, 1234);
        assert_eq!(trimmed.request_timeout_ms, 30_000);
        assert_eq!(trimmed.max_retries, 5);
        assert!(trimmed.force_path_style);
    }

    #[test]
    fn sigv4_host_normalization_ipv6_and_endpoint_path_prefix() {
        // 1. IPv6 host extraction and default port stripping
        assert_eq!(S3Config::endpoint_host_lower("http://[::1]:9000"), "::1");
        assert_eq!(S3Config::endpoint_host_lower("https://[2001:db8::1]:443/s3"), "2001:db8::1");

        let ipv6 = cfg("http://[::1]:9000", true);
        assert_eq!(ipv6.host_header().unwrap(), "[::1]:9000");
        assert_eq!(
            ipv6.normalized_object_url("app/1.ltx").unwrap(),
            "http://[::1]:9000/my-bucket/app/1.ltx"
        );

        let ipv6_default_port = cfg("http://[::1]:80", true);
        assert_eq!(ipv6_default_port.host_header().unwrap(), "[::1]");

        // 2. Uppercase host & default ports stripped (:443 for https, :80 for http)
        let upper_https = cfg("HTTPS://S3.US-EAST-1.AMAZONAWS.COM:443", false);
        assert_eq!(
            upper_https.host_header().unwrap(),
            "my-bucket.s3.us-east-1.amazonaws.com"
        );
        let upper_http = cfg("http://MINIO.LOCAL:80", true);
        assert_eq!(upper_http.host_header().unwrap(), "minio.local");
        let custom_port = cfg("https://MINIO.LOCAL:9443", true);
        assert_eq!(custom_port.host_header().unwrap(), "minio.local:9443");

        // 3. Endpoint path prefixes preserved in bucket_path, object_path, and full_url
        let proxy = cfg("https://proxy.example.com/s3/", true);
        assert_eq!(proxy.bucket_path(), "/s3/my-bucket");
        assert_eq!(
            proxy.object_path("app/ltx/0001.ltx").unwrap(),
            "/s3/my-bucket/app/ltx/0001.ltx"
        );
        assert_eq!(
            proxy.normalized_object_url("app/ltx/0001.ltx").unwrap(),
            "https://proxy.example.com/s3/my-bucket/app/ltx/0001.ltx"
        );

        // 4. Prefix normalization rejects '.' and '..' segments while preserving trailing slash
        assert_eq!(
            S3Config::validate_and_normalize_prefix("/app//ltx/").unwrap(),
            "app/ltx/"
        );
        assert_eq!(
            S3Config::validate_and_normalize_prefix("/app//ltx").unwrap(),
            "app/ltx"
        );
        assert_eq!(S3Config::validate_and_normalize_prefix("/").unwrap(), "");
        assert!(S3Config::validate_and_normalize_prefix(".").is_err());
        assert!(S3Config::validate_and_normalize_prefix("./").is_err());
        assert!(S3Config::validate_and_normalize_prefix("./app//ltx/").is_err());
        assert!(S3Config::validate_and_normalize_prefix("../escape/").is_err());

        // 5. CreateBucketConfiguration XML body for non-us-east-1 AWS S3
        let mut eu_aws = cfg("https://s3.eu-west-1.amazonaws.com", false);
        eu_aws.region = "eu-west-1".into();
        let body = String::from_utf8(eu_aws.create_bucket_body()).unwrap();
        assert_eq!(
            body,
            "<CreateBucketConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><LocationConstraint>eu-west-1</LocationConstraint></CreateBucketConfiguration>"
        );
        let us_aws = cfg("https://s3.us-east-1.amazonaws.com", false);
        assert!(us_aws.create_bucket_body().is_empty());
        let r2_cfg = cfg("https://acct.r2.cloudflarestorage.com", true);
        assert!(r2_cfg.create_bucket_body().is_empty());
    }

    #[test]
    fn parse_list_v2_fails_closed_on_html_and_copy_object_detects_200_xml_error() {
        // 1. HTML proxy/CDN 200 OK page must fail closed (never return empty Ok)
        let html = "<!doctype html><html><body>502 Bad Gateway</body></html>";
        let err = parse_list_v2_xml(html, "app/", &[]).expect_err("HTML must not be parsed as empty list");
        assert!(err.is_retryable());

        // 2. CopyObject 200 OK with XML <Error> must return retryable server error
        let xml_err = r#"<?xml version="1.0" encoding="UTF-8"?>
<Error><Code>InternalError</Code><Message>We encountered an internal error.</Message></Error>"#;
        let copy_err = parse_copy_object_response("dst/key", xml_err, None, &[])
            .expect_err("200 OK XML <Error> must fail");
        assert!(copy_err.is_retryable());

        // 3. CopyObject 200 OK parses <ETag> from <CopyObjectResult> XML, falling back to header
        let ok_xml = r#"<CopyObjectResult><ETag>&quot;deadbeef&quot;</ETag></CopyObjectResult>"#;
        assert_eq!(
            parse_copy_object_response("dst/key", ok_xml, Some("\"hdr\""), &[]).unwrap(),
            "\"deadbeef\""
        );
        assert_eq!(
            parse_copy_object_response("dst/key", "<CopyObjectResult/>", Some("\"hdr\""), &[]).unwrap(),
            "\"hdr\""
        );

        // 4. 307 is retryable; 301 surfaces x-amz-bucket-region
        assert!(S3Error::Status { status: 307, key: "k".into(), body: "".into() }.is_retryable());
        assert!(!S3Error::Status { status: 301, key: "k".into(), body: "".into() }.is_retryable());

        let mut hdrs = reqwest::header::HeaderMap::new();
        hdrs.insert("x-amz-bucket-region", "eu-west-1".parse().unwrap());
        let creds = CredentialProvider::static_creds("k".into(), "s".into(), None).get_blocking().unwrap();
        let err301 = cfg("https://s3.us-east-1.amazonaws.com", false).status_error(
            &creds,
            301,
            "app/ltx/0001.ltx",
            &hdrs,
            "",
        );
        assert!(err301.to_string().contains("eu-west-1"));
    }

    #[test]
    fn ensure_bucket_only_creates_on_404_and_preserves_transient_errors() {
        use std::io::{Read, Write};
        use std::net::TcpListener;
        use std::sync::atomic::{AtomicUsize, Ordering};

        // Mock HTTP server that returns 503 on HEAD; ensure_bucket MUST NOT issue PUT CreateBucket!
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let saw_put = Arc::new(AtomicUsize::new(0));
        let saw_put_bg = Arc::clone(&saw_put);
        let handle = std::thread::spawn(move || {
            for _ in 0..2 {
                let (mut stream, _) = listener.accept().unwrap();
                let mut buf = [0u8; 2048];
                let n = stream.read(&mut buf).unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]);
                if req.starts_with("PUT ") {
                    saw_put_bg.fetch_add(1, Ordering::SeqCst);
                }
                let _ = stream.write_all(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
            }
        });

        let mut c = cfg(&format!("http://{addr}"), true);
        c.max_retries = 1;
        let client = BlockingS3Client::new(c).unwrap();
        let err = client.ensure_bucket().expect_err("503 must fail");
        assert!(err.is_retryable(), "503 must remain retryable, got: {err}");
        assert_eq!(saw_put.load(Ordering::SeqCst), 0, "503 must never trigger PUT CreateBucket");
        handle.join().unwrap();
    }

    #[test]
    fn audit_regressions_crit1_high4_high6_med4() {
        // CRIT-1: '.' and '..' and empty object keys must fail closed
        let c = cfg("https://acct.r2.cloudflarestorage.com", true);
        for bad in ["", "/", ".", "./", "./.", "a/./b", "../a", "a/../b"] {
            assert!(c.object_path(bad).is_err(), "object_path({bad:?}) must fail");
        }
        for bad_pfx in [".", "./", "./.", "a/./b/", "../a/"] {
            assert!(
                S3Config::validate_and_normalize_prefix(bad_pfx).is_err(),
                "prefix({bad_pfx:?}) must fail"
            );
        }

        // HIGH-4: CopyObject fails closed on empty/truncated/XML-attributed-Error/missing-ETag
        assert!(parse_copy_object_response("dst/k", "", None, &[]).unwrap_err().is_retryable());
        assert!(parse_copy_object_response("dst/k", "<CopyObjectResult><ETag>\"e\"</ETag>", None, &[])
            .unwrap_err()
            .is_retryable());
        assert!(parse_copy_object_response(
            "dst/k",
            r#"<Error xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Code>InternalError</Code></Error>"#,
            Some("\"hdr\""), &[]
        )
        .unwrap_err()
        .is_retryable());
        assert!(parse_copy_object_response("dst/k", "<CopyObjectResult></CopyObjectResult>", None, &[])
            .unwrap_err()
            .is_retryable());
        assert!(parse_copy_object_response("dst/k", "<html>200 Error</html>", Some("\"hdr\""), &[])
            .unwrap_err()
            .is_retryable());

        // HIGH-6: get_range HTTP 200 slices strictly or rejects short bodies; 206 validates Content-Range
        let hdrs = reqwest::header::HeaderMap::new();
        let full = Bytes::from_static(b"0123456789abcdef");
        let sliced = validate_range_response("k", 200, 4, 9, &hdrs, full.clone()).unwrap();
        assert_eq!(sliced.as_ref(), b"456789");
        // HTTP 200 too short for requested range start>0 must fail!
        assert!(validate_range_response("k", 200, 10, 20, &hdrs, full.clone()).is_err());
        // HTTP 200 start==0 on small object returns full object (e.g. header probe 0..4095)
        let small = validate_range_response("k", 200, 0, 4095, &hdrs, full.clone()).unwrap();
        assert_eq!(small.as_ref(), b"0123456789abcdef");
        // HTTP 206 with mismatched Content-Range or truncated body must fail
        let mut bad_cr = reqwest::header::HeaderMap::new();
        bad_cr.insert(reqwest::header::CONTENT_RANGE, "bytes 0-5/16".parse().unwrap());
        assert!(
            validate_range_response("k", 206, 4, 9, &bad_cr, Bytes::from_static(b"012345")).is_err()
        );
        let mut short_206 = reqwest::header::HeaderMap::new();
        short_206.insert(reqwest::header::CONTENT_RANGE, "bytes 4-9/16".parse().unwrap());
        assert!(
            validate_range_response("k", 206, 4, 9, &short_206, Bytes::from_static(b"4567")).is_err()
        );

        // MED-4: bucket namespace isolation (dedicated LITEBUCKET_* must NOT bleed AWS_BUCKET)
        let lookup = |pairs: &[(&str, &str)]| {
            let map: std::collections::HashMap<String, String> = pairs
                .iter()
                .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
                .collect();
            S3Config::from_lookup(move |k| map.get(k).cloned())
        };
        let bleed = lookup(&[
            ("LITEBUCKET_ENDPOINT", "https://acct.r2.cloudflarestorage.com"),
            ("LITEBUCKET_ACCESS_KEY_ID", "r2-ak"),
            ("LITEBUCKET_SECRET_ACCESS_KEY", "r2-sk"),
            ("AWS_BUCKET", "unrelated-aws-bucket"),
        ]);
        assert!(bleed.is_err(), "dedicated LITEBUCKET_* creds must not inherit AWS_BUCKET");
        // 3-env AWS setup (LITEBUCKET_BUCKET + AWS_*) still works!
        let three_env = lookup(&[
            ("LITEBUCKET_BUCKET", "my-db"),
            ("AWS_ACCESS_KEY_ID", "ak"),
            ("AWS_SECRET_ACCESS_KEY", "sk"),
        ])
        .unwrap();
        assert_eq!(three_env.bucket, "my-db");

        // MED-4: region validation rejects XML injection chars & create_bucket_body escapes XML
        let mut bad_reg = cfg("https://s3.eu-west-1.amazonaws.com", false);
        bad_reg.region = "eu-west-1<evil>".into();
        assert!(bad_reg.validate().is_err());
        let escaped_body = String::from_utf8(bad_reg.create_bucket_body()).unwrap();
        assert!(escaped_body.contains("&lt;evil&gt;"));

        // MED-4: parse_list_v2_xml rejects truncated XML and IsTruncated=true without token
        let trunc_xml = "<ListBucketResult><Contents><Key>a/1.ltx</Key><Size>1</Size></Contents>";
        assert!(parse_list_v2_xml(trunc_xml, "a/", &[]).unwrap_err().is_retryable());
        let no_tok_xml = "<ListBucketResult><IsTruncated>true</IsTruncated><Contents><Key>a/1.ltx</Key><Size>1</Size></Contents></ListBucketResult>";
        assert!(parse_list_v2_xml(no_tok_xml, "a/", &[]).unwrap_err().is_retryable());

        // MED-4: endpoint base_path percent-encodes non-unreserved chars consistently
        let ep_enc = cfg("https://proxy.example.com/s3+store/v1", true);
        assert_eq!(ep_enc.bucket_path(), "/s3%2Bstore/v1/my-bucket");
    }

    #[test]
    fn from_lookup_discovers_laravel_cloud_disk_config_with_safe_precedence() {
        let lookup = |pairs: &[(&str, &str)]| {
            let map: std::collections::HashMap<String, String> = pairs
                .iter()
                .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
                .collect();
            S3Config::from_lookup(move |k| map.get(k).cloned())
        };

        // Exact JSON shape injected by Laravel Cloud (mirrors laravel-rust-core's CloudDisk schema)
        let lc_json = r#"[
            {
                "disk": "avatars",
                "access_key_id": "key-avatars",
                "access_key_secret": "secret-avatars",
                "bucket": "fls-public",
                "url": "https://fls-public.laravel.cloud",
                "endpoint": "https://acct.r2.cloudflarestorage.com",
                "region": "eu",
                "is_default": false,
                "credentials": null
            },
            {
                "disk": "s3",
                "access_key_id": "key-default",
                "access_key_secret": "secret-default",
                "bucket": "fls-private",
                "url": null,
                "endpoint": "https://acct.r2.cloudflarestorage.com",
                "is_default": true
            }
        ]"#;

        // 1. Default disk (`is_default: true`) is selected automatically; ignores unrelated AWS_* vars
        let cfg_default = lookup(&[
            ("LARAVEL_CLOUD_DISK_CONFIG", lc_json),
            ("AWS_REGION", "us-west-2"),
            ("AWS_ENDPOINT_URL", "https://unrelated.example.com"),
            ("AWS_SESSION_TOKEN", "sts-should-not-bleed"),
        ])
        .unwrap();
        assert_eq!(cfg_default.bucket, "fls-private");
        assert_eq!(cfg_default.endpoint, "https://acct.r2.cloudflarestorage.com");
        assert_eq!(cfg_default.access_key, "key-default");
        assert_eq!(cfg_default.secret_key, "secret-default");
        assert_eq!(cfg_default.region, "auto");
        assert_eq!(cfg_default.session_token, None);
        assert!(cfg_default.force_path_style);

        // 2. Explicit `LITEBUCKET_DISK` selects a non-default attached bucket and honors its region
        let cfg_named = lookup(&[
            ("LARAVEL_CLOUD_DISK_CONFIG", lc_json),
            ("LITEBUCKET_DISK", "avatars"),
        ])
        .unwrap();
        assert_eq!(cfg_named.bucket, "fls-public");
        assert_eq!(cfg_named.access_key, "key-avatars");
        assert_eq!(cfg_named.secret_key, "secret-avatars");
        assert_eq!(cfg_named.region, "eu");
        assert!(cfg_named.force_path_style);

        // 3. Unknown `LITEBUCKET_DISK` fails fast
        assert!(
            lookup(&[
                ("LARAVEL_CLOUD_DISK_CONFIG", lc_json),
                ("LITEBUCKET_DISK", "nonexistent"),
            ])
            .is_err()
        );

        // 4. When no disk has `is_default: true`, falls back to FILESYSTEM_DISK -> "s3" -> first disk
        let no_default_json = r#"[
            {"disk":"media","access_key_id":"ak1","access_key_secret":"sk1","bucket":"b-media","endpoint":"https://acct.r2.cloudflarestorage.com"},
            {"disk":"s3","access_key_id":"ak2","access_key_secret":"sk2","bucket":"b-s3","endpoint":"https://acct.r2.cloudflarestorage.com"}
        ]"#;
        let by_fs_disk = lookup(&[
            ("LARAVEL_CLOUD_DISK_CONFIG", no_default_json),
            ("FILESYSTEM_DISK", "media"),
        ])
        .unwrap();
        assert_eq!(by_fs_disk.bucket, "b-media");

        let by_s3_name = lookup(&[("LARAVEL_CLOUD_DISK_CONFIG", no_default_json)]).unwrap();
        assert_eq!(by_s3_name.bucket, "b-s3");

        let first_only = lookup(&[(
            "LARAVEL_CLOUD_DISK_CONFIG",
            r#"[{"disk":"custom","access_key_id":"ak9","access_key_secret":"sk9","bucket":"b-custom","endpoint":"https://custom.storage.internal"}]"#,
        )])
        .unwrap();
        assert_eq!(first_only.bucket, "b-custom");
        assert_eq!(first_only.region, "auto");
        assert!(first_only.force_path_style);

        // 5. Single JSON object form also parses cleanly
        let single_obj = lookup(&[(
            "LARAVEL_CLOUD_DISK_CONFIG",
            r#"{"disk":"s3","access_key_id":"ak-one","access_key_secret":"sk-one","bucket":"b-one","endpoint":"https://acct.r2.cloudflarestorage.com"}"#,
        )])
        .unwrap();
        assert_eq!(single_obj.bucket, "b-one");
        assert_eq!(single_obj.access_key, "ak-one");

        // 6. Explicit LITEBUCKET_* / S3_* / FILESYSTEM_* / AWS_* ALWAYS take precedence over LARAVEL_CLOUD_DISK_CONFIG
        //    (even if LARAVEL_CLOUD_DISK_CONFIG is malformed!)
        let explicit_aws = lookup(&[
            ("LARAVEL_CLOUD_DISK_CONFIG", "{not valid json"),
            ("LITEBUCKET_BUCKET", "my-aws-bucket"),
            ("AWS_ACCESS_KEY_ID", "aws-ak"),
            ("AWS_SECRET_ACCESS_KEY", "aws-sk"),
        ])
        .unwrap();
        assert_eq!(explicit_aws.bucket, "my-aws-bucket");
        assert_eq!(explicit_aws.access_key, "aws-ak");

        let explicit_lb = lookup(&[
            ("LARAVEL_CLOUD_DISK_CONFIG", lc_json),
            ("LITEBUCKET_BUCKET", "override-bucket"),
            ("LITEBUCKET_ACCESS_KEY_ID", "lb-ak"),
            ("LITEBUCKET_SECRET_ACCESS_KEY", "lb-sk"),
            ("LITEBUCKET_ENDPOINT", "https://minio.local:9000"),
        ])
        .unwrap();
        assert_eq!(explicit_lb.bucket, "override-bucket");
        assert_eq!(explicit_lb.access_key, "lb-ak");

        // 7. Malformed JSON, missing required fields, or empty array fail cleanly with S3Error::Config
        assert!(lookup(&[("LARAVEL_CLOUD_DISK_CONFIG", "not-json")]).is_err());
        assert!(lookup(&[("LARAVEL_CLOUD_DISK_CONFIG", r#"[{"disk":"s3"}]"#)]).is_err());
        assert!(lookup(&[("LARAVEL_CLOUD_DISK_CONFIG", "[]")]).is_err());
        assert!(
            lookup(&[(
                "LARAVEL_CLOUD_DISK_CONFIG",
                r#"[{"disk":"s3","access_key_id":"ak","access_key_secret":"","bucket":"b","endpoint":"https://acct.r2.cloudflarestorage.com"}]"#,
            )])
            .is_err()
        );
    }

    #[test]
    fn blocking_get_object_if_none_match_handles_304_and_200() {
        use std::io::{Read, Write};
        use std::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = std::thread::spawn(move || {
            for _ in 0..2 {
                let (mut sock, _) = listener.accept().unwrap();
                let mut buf = [0u8; 4096];
                let n = sock.read(&mut buf).unwrap();
                let req = String::from_utf8_lossy(&buf[..n]).to_ascii_lowercase();
                if req.contains("if-none-match: \"etag-v1\"") {
                    let resp = "HTTP/1.1 304 Not Modified\r\nETag: \"etag-v1\"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
                    sock.write_all(resp.as_bytes()).unwrap();
                } else {
                    let body = b"{\"snapshot_txid\":2}";
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nETag: \"etag-v2\"\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    );
                    sock.write_all(resp.as_bytes()).unwrap();
                    sock.write_all(body).unwrap();
                }
            }
        });

        let cfg = S3Config {
            endpoint: format!("http://{addr}"),
            bucket: "test-bucket".into(),
            region: "us-east-1".into(),
            access_key: "ak".into(),
            secret_key: "sk".into(),
            session_token: None,
            force_path_style: true,
            connect_timeout_ms: 2_000,
            request_timeout_ms: 2_000,
            max_retries: 0,
        };
        let client = BlockingS3Client::new(cfg).unwrap();

        // Matching ETag -> 304 Not Modified -> Ok(None) with 0 bytes downloaded
        let r1 = client
            .get_object_if_none_match("app/manifest.json", "\"etag-v1\"")
            .unwrap();
        assert!(r1.is_none());
        assert_eq!(client.metrics().snapshot().bytes_downloaded, 0);

        // Stale ETag -> 200 OK -> Ok(Some(ObjectData)) with new body + ETag
        let r2 = client
            .get_object_if_none_match("app/manifest.json", "\"etag-old\"")
            .unwrap()
            .expect("stale ETag must return new object");
        assert_eq!(r2.etag, "\"etag-v2\"");
        assert_eq!(r2.body.as_ref(), b"{\"snapshot_txid\":2}");
        srv.join().unwrap();
    }

    #[test]
    fn requests_with_a_timeout_override_the_client_request_timeout() {
        use std::io::Read;
        use std::net::TcpListener;

        // A server that reads the request but never answers: the hung pooled connection that
        // held cloud.rebulk.com's central write lock for the full 30 s request timeout.
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let (done_tx, done_rx) = std::sync::mpsc::channel::<()>();
        let srv = std::thread::spawn(move || {
            let mut socks = Vec::new();
            for _ in 0..2 {
                let (mut sock, _) = listener.accept().unwrap();
                let mut buf = [0u8; 4096];
                let _ = sock.read(&mut buf);
                socks.push(sock);
            }
            let _ = done_rx.recv_timeout(Duration::from_secs(30));
        });

        let cfg = S3Config {
            endpoint: format!("http://{addr}"),
            bucket: "test-bucket".into(),
            region: "us-east-1".into(),
            access_key: "ak".into(),
            secret_key: "sk".into(),
            session_token: None,
            force_path_style: true,
            connect_timeout_ms: 2_000,
            request_timeout_ms: 30_000,
            max_retries: 3,
        };
        let client = BlockingS3Client::new(cfg).unwrap();
        let started = Instant::now();
        let err = client
            .put_if_none_match_with_timeout("db/ltx/1.ltx", vec![1, 2, 3], Duration::from_millis(300))
            .expect_err("hung PUT must time out");
        let elapsed = started.elapsed();
        assert!(err.is_retryable(), "timeout must be retryable: {err:?}");
        assert!(elapsed < Duration::from_secs(5), "took {elapsed:?}");
        // Conditional PUTs are never blind-retried by the client.
        assert_eq!(client.metrics().snapshot().put_requests, 1);

        let started = Instant::now();
        let err = client.get_range_once("db/ltx/1.ltx", 0, 63, Duration::from_millis(300)).expect_err("hung GET must time out");
        let elapsed = started.elapsed();
        assert!(err.is_retryable(), "timeout must be retryable: {err:?}");
        assert!(elapsed < Duration::from_secs(5), "took {elapsed:?}");
        assert_eq!(client.metrics().snapshot().range_requests, 1, "it is a single request");
        done_tx.send(()).unwrap();
        srv.join().unwrap();
    }

    type Conn = std::io::BufReader<std::net::TcpStream>;

    /// A client with this request timeout and no retries, and the heads of all requests so far. `serve` gets each with its number, its
    /// head in small letters, and the length of its body.
    fn client_of(
        timeout_ms: u64,
        serve: impl Fn(usize, &str, &mut Conn, usize) + Send + Sync + 'static,
    ) -> (BlockingS3Client, Arc<std::sync::Mutex<Vec<String>>>) {
        use std::io::BufRead;
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        // The system must not take in megabytes ahead of a server that reads slowly.
        #[cfg(unix)]
        unsafe {
            let (size, fd) = (65_536i32, std::os::fd::AsRawFd::as_raw_fd(&listener));
            libc::setsockopt(fd, libc::SOL_SOCKET, libc::SO_RCVBUF, (&raw const size).cast(), 4);
        }
        let mut config = cfg(&format!("http://{}", listener.local_addr().unwrap()), true);
        config.request_timeout_ms = timeout_ms;
        config.max_retries = 0;
        let (heads, serve) = (Arc::new(std::sync::Mutex::new(Vec::new())), Arc::new(serve));
        let seen = heads.clone();
        std::thread::spawn(move || {
            for sock in listener.incoming() {
                let (seen, serve) = (seen.clone(), serve.clone());
                std::thread::spawn(move || {
                    let mut sock = std::io::BufReader::new(sock.unwrap());
                    let mut head = String::new();
                    while sock.read_line(&mut head).unwrap() > 2 {}
                    let head = head.to_lowercase();
                    let n = { let mut seen = seen.lock().unwrap(); seen.push(head.clone()); seen.len() - 1 };
                    serve(n, &head, &mut sock, field(&head, "content-length").parse().unwrap_or(0));
                });
            }
        });
        (BlockingS3Client::new(config).unwrap(), heads)
    }

    fn field<'a>(head: &'a str, name: &str) -> &'a str {
        head.lines().find_map(|line| line.strip_prefix(name)?.strip_prefix(": ")).unwrap_or_default()
    }

    /// Reads that much of an upload, in pieces with a pause before each. `false` once the client has gone.
    fn take(sock: &mut Conn, len: usize, piece: usize, pause_ms: u64) -> bool {
        let mut buf = vec![0; piece];
        (0..len / piece).all(|_| {
            std::thread::sleep(Duration::from_millis(pause_ms));
            std::io::Read::read_exact(sock, &mut buf).is_ok()
        })
    }

    fn say_ok(sock: &mut Conn) {
        let _ = std::io::Write::write_all(sock.get_mut(), b"HTTP/1.1 200 OK\r\netag: \"v1\"\r\nconnection: close\r\ncontent-length: 0\r\n\r\n");
    }

    /// Answers a download as S3 does, in pieces with a pause before each.
    fn give(head: &str, sock: &mut Conn, object: &[u8], etag: &str, piece: usize, pause_ms: u64) {
        use std::io::Write;
        let wanted = field(head, "if-match");
        if !wanted.is_empty() && wanted != etag {
            let _ = sock.get_mut().write_all(b"HTTP/1.1 412 Precondition Failed\r\nconnection: close\r\ncontent-length: 0\r\n\r\n");
            return;
        }
        let etag = if etag.is_empty() { String::new() } else { format!("etag: {etag}\r\n") };
        let (status, body) = match field(head, "range").strip_prefix("bytes=").and_then(|range| range.split_once('-')) {
            Some((from, to)) => {
                let (from, to) = (from.parse::<usize>().unwrap(), to.parse::<usize>().unwrap_or(object.len() - 1));
                (format!("206 Partial Content\r\ncontent-range: bytes {from}-{to}/{}", object.len()), &object[from..=to])
            }
            None => ("200 OK".to_string(), object),
        };
        let head = format!("HTTP/1.1 {status}\r\n{etag}connection: close\r\ncontent-length: {}\r\n\r\n", body.len());
        let _ = sock.get_mut().write_all(head.as_bytes());
        for piece in body.chunks(piece) {
            std::thread::sleep(Duration::from_millis(pause_ms));
            if sock.get_mut().write_all(piece).is_err() {
                return;
            }
        }
    }

    const MB: usize = 1024 * 1024;

    fn retrying(mut client: BlockingS3Client, times: u32) -> BlockingS3Client {
        client.config.max_retries = times;
        client
    }

    fn an_object(seed: u32) -> Vec<u8> {
        (0..MB as u32 / 4).flat_map(|i| (i ^ seed).to_le_bytes()).collect()
    }

    /// Amazon answers with a 409 if another request for the same object is under way. Nobody else needs to have written it.
    #[test]
    fn a_conflict_does_not_say_that_the_object_is_there() {
        for (status, is_there) in [(409, false), (412, true)] {
            let (client, heads) = client_of(2_000, move |_, _, sock, len| {
                take(sock, len, len, 0);
                let _ = std::io::Write::write_all(sock.get_mut(), format!("HTTP/1.1 {status} X\r\nconnection: close\r\ncontent-length: 0\r\n\r\n").as_bytes());
            });
            for e in [client.put_if_none_match("k", vec![1]), client.put_if_match("k", vec![1], "\"e\""), client.put_if_none_match_with_timeout("k", vec![1], Duration::from_secs(2))] {
                let e = e.unwrap_err();
                assert_eq!((matches!(e, S3Error::PreconditionFailed(_)), e.is_retryable()), (is_there, !is_there), "{status}: {e}");
            }
            // Whoever has asked decides what comes next.
            assert_eq!(heads.lock().unwrap().len(), 3);
        }
    }

    #[test]
    fn a_slow_but_steady_upload_is_not_cut_off() {
        // 512 KiB in 1.6 s, with a request timeout of 0.5 s.
        let (client, _) = client_of(500, |_, _, sock, len| {
            if take(sock, len, len / 8, 200) {
                say_ok(sock);
            }
        });
        let body = vec![7; MB / 2];
        assert_eq!(client.put_object("chunk", body.clone()).unwrap(), "\"v1\"");
        assert_eq!(client.put_if_none_match("chunk", body).unwrap(), "\"v1\"");
    }

    /// On a slow line, the first try can be through before the next one is. So it goes on for as long as somebody keeps it, and no longer.
    #[test]
    fn an_upload_whose_time_is_over_goes_on_for_as_long_as_it_is_kept() {
        for kept in [true, false] {
            let (ended, waits) = std::sync::mpsc::channel();
            let ended = std::sync::Mutex::new(ended);
            // 16 MB in 1.3 s
            let (client, _) = client_of(30_000, move |_, _, sock, len| {
                let _ = ended.lock().unwrap().send(take(sock, len, 64 * 1024, 5));
            });
            let mut on_the_way = StillOnTheWay::default();
            let e = crate::BlockingObjectStore::put_if_none_match_again(&client, "k", vec![7; 16 * MB], Some(Duration::from_millis(300)), &mut on_the_way).unwrap_err();
            assert!(e.is_retryable(), "{e}");
            if !kept {
                on_the_way.end();
            }
            assert_eq!(waits.recv_timeout(Duration::from_secs(30)).unwrap(), kept, "whether all of it arrives");
        }
    }

    /// Its time is over, or the answer is a no. Then we stop sending. What is on its way already goes on, so only a large file is cut off.
    #[test]
    fn we_stop_sending_an_upload_that_was_given_up() {
        let whole = Arc::new(AtomicU64::new(0));
        for status in [None, Some(503)] {
            let (ended, waits) = std::sync::mpsc::channel();
            let (whole, ended) = (whole.clone(), std::sync::Mutex::new(ended));
            let (client, _) = client_of(30_000, move |_, _, sock, len| {
                if let Some(status) = status {
                    let _ = std::io::Write::write_all(sock.get_mut(), format!("HTTP/1.1 {status} X\r\ncontent-length: 0\r\n\r\n").as_bytes());
                }
                // 32 MB in 2.5 s
                whole.fetch_add(u64::from(take(sock, len, 64 * 1024, 5)), Ordering::SeqCst);
                let _ = ended.lock().unwrap().send(());
            });
            let e = client.put_if_none_match_with_timeout("k", vec![7; 32 * MB], Duration::from_millis(300)).unwrap_err();
            assert!(e.is_retryable(), "{e}");
            waits.recv_timeout(Duration::from_secs(30)).unwrap();
        }
        assert_eq!(whole.load(Ordering::SeqCst), 0, "32 MB arrived although they were given up at the beginning");
    }

    #[test]
    fn a_no_before_the_end_of_an_upload_is_heard_at_once() {
        for (status, reads_on) in [(412, true), (412, false), (403, true), (403, false)] {
            let (client, _) = client_of(30_000, move |_, _, sock, len| {
                let _ = std::io::Write::write_all(sock.get_mut(), format!("HTTP/1.1 {status} X\r\nconnection: close\r\ncontent-length: 0\r\n\r\n").as_bytes());
                if reads_on {
                    take(sock, len, 64 * 1024, 20);
                } else {
                    std::thread::sleep(Duration::from_secs(20));
                }
            });
            let began = Instant::now();
            let e = client.put_if_none_match("k", vec![7; 16 * MB]).unwrap_err();
            let is_right = if status == 412 { matches!(e, S3Error::PreconditionFailed(_)) } else { matches!(e, S3Error::Status { status: 403, .. }) };
            assert!(is_right && began.elapsed() < Duration::from_secs(3), "{status}, reads on: {reads_on}: {e} after {:?}", began.elapsed());
        }
    }

    /// A new connection for each would cost several round trips.
    #[test]
    fn the_next_upload_takes_the_same_connection() {
        use std::io::{BufRead, Read, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let mut config = cfg(&format!("http://{}", listener.local_addr().unwrap()), true);
        config.request_timeout_ms = 29_000; // nobody else has these
        let connections = Arc::new(AtomicU64::new(0));
        let counts = connections.clone();
        std::thread::spawn(move || {
            for sock in listener.incoming() {
                counts.fetch_add(1, Ordering::SeqCst);
                std::thread::spawn(move || {
                    let mut sock = std::io::BufReader::new(sock.unwrap());
                    loop {
                        let mut head = String::new();
                        while sock.read_line(&mut head).unwrap_or(0) > 2 {}
                        let Ok(len) = field(&head.to_lowercase(), "content-length").parse() else { return };
                        let _ = sock.read_exact(&mut vec![0; len]);
                        let _ = sock.get_mut().write_all(b"HTTP/1.1 200 OK\r\netag: \"v1\"\r\ncontent-length: 0\r\n\r\n");
                    }
                });
            }
        });
        let client = BlockingS3Client::new(config).unwrap();
        for _ in 0..5 {
            assert_eq!(client.put_if_none_match("k", vec![7; MB]).unwrap(), "\"v1\"");
        }
        assert_eq!(connections.load(Ordering::SeqCst), 1);
        // All tests share the ones that wait, so this one comes last here: it pushes out those of others.
        assert!(Uploader::wait_after(6) <= 4);
    }

    /// At Amazon, the address begins with https, so only the first answer says that it's HTTP/1.1.
    #[test]
    fn after_an_answer_with_http_1_an_upload_goes_its_own_way() {
        let (client, _) = client_of(28_000, |_, _, sock, len| {
            take(sock, len, 1024, 0);
            say_ok(sock);
        });
        client.http_1.store(false, Ordering::Relaxed); // as with https
        client.get_object("k").unwrap();
        assert!(client.http_1.load(Ordering::Relaxed));
    }

    /// There, an upload that's given up ends, and the next request only gets through after all that was on its way already.
    #[test]
    fn with_http_2_an_upload_takes_the_connection_of_all_others() {
        use std::io::{Read, Write};
        let bucket = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let mut client = BlockingS3Client::new(cfg(&format!("http://{}", bucket.local_addr().unwrap()), true)).unwrap();
        client.http = reqwest::blocking::Client::builder().http2_prior_knowledge().build().unwrap();
        let connections = Arc::new(AtomicU64::new(0));
        let counts = connections.clone();
        std::thread::spawn(move || {
            for sock in bucket.incoming() {
                counts.fetch_add(1, Ordering::SeqCst);
                std::thread::spawn(move || {
                    let mut sock = sock.unwrap();
                    // It may send everything: SETTINGS_INITIAL_WINDOW_SIZE, and a WINDOW_UPDATE for the connection.
                    sock.write_all(&[0, 0, 6, 4, 0, 0, 0, 0, 0, 0, 4, 0x7f, 0xff, 0xff, 0xff]).unwrap();
                    sock.write_all(&[0, 0, 4, 8, 0, 0, 0, 0, 0, 0x7f, 0, 0, 0]).unwrap();
                    let mut frame = [0; 9];
                    let _ = sock.read_exact(&mut [0; 24]); // PRI * HTTP/2.0 ...
                    while sock.read_exact(&mut frame).is_ok() {
                        let _ = sock.read_exact(&mut vec![0; u32::from_be_bytes([0, frame[0], frame[1], frame[2]]) as usize]);
                        // The last DATA or HEADERS of a request. The answer: HEADERS with `:status: 200`, and that's all.
                        if frame[3] <= 1 && frame[4] & 1 == 1 {
                            let _ = sock.write_all(&[&[0, 0, 1, 1, 5], &frame[5..], &[0x88]].concat());
                        }
                    }
                });
            }
        });
        client.get_object("k").unwrap();
        client.put_if_none_match("k", vec![7; MB]).unwrap();
        assert_eq!(connections.load(Ordering::SeqCst), 1);
        // Nor do questions get one of their own.
        let _patience = crate::Patience::of(Duration::from_secs(3), &Arc::default());
        client.get_object("k").unwrap();
        client.ask("k", None, None, None).unwrap();
        assert_eq!(connections.load(Ordering::SeqCst), 1);
    }

    /// With HTTP/2, whoever asks waits as long as always, and asks as often: all of it shares one connection, and a question beside an upload would overtake it.
    #[test]
    fn only_a_bucket_with_http_1_is_asked_again_beside_the_first_question() {
        for http_1 in [true, false] {
            let bucket = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let mut config = cfg(&format!("http://{}", bucket.local_addr().unwrap()), true);
            (config.request_timeout_ms, config.max_retries) = (400, 3);
            let client = BlockingS3Client::new(config).unwrap();
            client.http_1.store(http_1, Ordering::Relaxed);
            let asked = Arc::new(AtomicUsize::new(0));
            let counts = Arc::clone(&asked);
            std::thread::spawn(move || {
                for sock in bucket.incoming().map_while(Result::ok) {
                    counts.fetch_add(1, Ordering::SeqCst);
                    std::thread::spawn(move || {
                        std::thread::sleep(Duration::from_secs(20));
                        drop(sock);
                    });
                }
            });
            let limited = crate::Patience::of(Duration::from_millis(100), &Arc::default());
            for ask in [&(|| client.get_object("k").is_err()) as &dyn Fn() -> bool, &|| client.list_prefix("k").is_err(), &|| client.ask("k", None, None, None).is_err()] {
                let (began, before) = (Instant::now(), asked.load(Ordering::SeqCst));
                assert!(ask());
                let (took, times) = (began.elapsed(), asked.load(Ordering::SeqCst) - before);
                assert!(if http_1 { times == 1 && took < Duration::from_millis(390) } else { times == 4 && took >= Duration::from_millis(1_600) }, "{http_1}: {times} times, {took:?}");
            }
            let began = Instant::now();
            assert!(client.put_if_none_match_with_timeout("k", vec![7], Duration::from_millis(300)).is_err());
            assert_eq!(began.elapsed() < Duration::from_millis(290), http_1);
            assert_eq!(limited.got_no_answer(), http_1);
        }
    }

    #[test]
    fn what_can_also_stay_is_deleted_once_or_not_at_all() {
        let keys = ["a".to_string(), "b".to_string()];
        // No answer to anything.
        let (client, heads) = client_of(30_000, |_, _, _, _| std::thread::sleep(Duration::from_secs(60)));
        let (client, began) = (retrying(client, 3), Instant::now());
        client.delete_objects_once(&keys, Duration::from_millis(300)).unwrap_err();
        assert!(began.elapsed() < Duration::from_secs(5) && heads.lock().unwrap().len() == 1, "{:?}, {heads:?}", began.elapsed());
        // This one can only delete one by one.
        let (client, heads) = client_of(30_000, |n, _, sock, len| {
            take(sock, len, len.max(1), 0);
            let _ = std::io::Write::write_all(sock.get_mut(), format!("HTTP/1.1 {} X\r\nconnection: close\r\ncontent-length: 0\r\n\r\n", if n == 0 { 501 } else { 204 }).as_bytes());
        });
        client.delete_objects_once(&keys, Duration::from_secs(10)).unwrap();
        let heads = heads.lock().unwrap();
        assert!(heads.len() == 3 && heads[1].starts_with("delete ") && heads[2].starts_with("delete "), "{heads:?}");
    }

    #[test]
    fn an_upload_that_gets_no_answer_still_ends() {
        let (client, _) = client_of(500, |_, _, sock, len| {
            take(sock, len, len, 0);
            std::thread::sleep(Duration::from_secs(60));
        });
        // A small upload has only the request timeout, a big one gets the time for its size on top.
        for (len, at_most) in [(1024, 1_900), (256 * 1024, 10_000)] {
            let started = Instant::now();
            let err = client.put_object("chunk", vec![7; len]).unwrap_err();
            let took = started.elapsed().as_millis();
            assert!(err.is_retryable(), "{err:?}");
            assert!(took < at_most, "{len} bytes took {took} ms");
        }
    }

    #[test]
    fn a_slow_download_goes_on_where_it_was_cut_off() {
        // Each connection needs 1.6 s for all of it, with a request timeout of 1 s.
        let object = an_object(0);
        let served = object.clone();
        let (client, heads) = client_of(1_000, move |_, head, sock, _| give(head, sock, &served, "\"v1\"", MB / 32, 50));
        assert!(client.get_object("chunk").unwrap().body == object);
        assert!(client.get_object_if_none_match("chunk", "\"v0\"").unwrap().unwrap().body == object);
        assert!(client.get_range("chunk", 1_000, 900_000).unwrap() == object[1_000..=900_000]);
        let heads = heads.lock().unwrap();
        let rest: Vec<_> = heads.iter().filter(|head| field(head, "if-match") == "\"v1\"").collect();
        assert!(rest.len() >= 3 && rest.iter().all(|head| !field(head, "range").is_empty()), "{heads:?}");
    }

    #[test]
    fn a_small_download_keeps_no_more_memory_than_it_needs() {
        for length in ["content-length: 1000\r\n", ""] {
            let (client, _) = client_of(1_000, move |_, _, sock, _| {
                let _ = std::io::Write::write_all(sock.get_mut(), format!("HTTP/1.1 200 OK\r\n{length}connection: close\r\n\r\n").as_bytes());
                let _ = std::io::Write::write_all(sock.get_mut(), &[7; 1000]);
            });
            let got = Vec::from(client.get_object("commit").unwrap().body);
            assert!(got == [7; 1000] && got.capacity() < 1100, "{} bytes for {}", got.capacity(), got.len());
        }
    }

    #[test]
    fn a_download_leaves_a_slow_connection() {
        let object = an_object(0);
        let served = object.clone();
        let (client, heads) = client_of(2_000, move |n, head, sock, _| {
            let pause_ms = if n % 2 == 0 { 20 } else { 0 };
            give(head, sock, &served, "\"v1\"", 1024, pause_ms)
        });
        let client = retrying(client, 1);
        // Each of them leaves it after 1 s.
        let started = Instant::now();
        assert!(client.get_object("chunk").unwrap().body == object);
        assert!(client.get_range("chunk", 1_000, 900_000).unwrap() == object[1_000..=900_000]);
        assert!(started.elapsed() < Duration::from_millis(3_800), "took {:?}", started.elapsed());
        assert_eq!(heads.lock().unwrap().len(), 4);
    }

    #[test]
    fn a_download_never_mixes_two_objects() {
        // The object is replaced while the first request of each download is on its way. The second bucket doesn't look at `If-Match`,
        // and the third one has no ETags.
        for (old, new, looks) in [("\"v1\"", "\"v2\"", true), ("\"v1\"", "\"v2\"", false), ("", "", true)] {
            let second = an_object(!0);
            for range in [None, Some((1_000, 900_000))] {
                let served = [an_object(0), second.clone()];
                let (client, _) = client_of(1_000, move |n, head, sock, _| {
                    let head = if looks { head.to_string() } else { head.replace("if-match", "x-unknown") };
                    match n {
                        0 => give(&head, sock, &served[0], old, MB / 32, 50),
                        _ => give(&head, sock, &served[1], new, MB, 0),
                    }
                });
                let client = retrying(client, 2);
                let (body, etag) = match range {
                    Some((from, to)) => client.get_range_with_etag("chunk", from, to).unwrap(),
                    None => client.get_object("chunk").map(|got| (got.body, got.etag)).unwrap(),
                };
                let (from, to) = range.unwrap_or((0, MB as u64 - 1));
                assert!(body == second[from as usize..=to as usize] && etag == new, "{old} {looks} {range:?}");
            }
        }
    }

    #[test]
    fn a_download_that_hardly_moves_still_ends() {
        // Always a bit, so it never stops.
        let object = an_object(0);
        let (client, heads) = client_of(500, move |_, head, sock, _| give(head, sock, &object, "\"v1\"", 1024, 20));
        assert!(retrying(client, 2).get_object("chunk").unwrap_err().is_retryable());
        assert_eq!(heads.lock().unwrap().len(), 3);
    }

    #[test]
    fn a_download_refuses_a_rest_that_is_not_the_one_it_asked_for() {
        use std::io::Write;
        // It's the whole object, or ends too early, or is another part of the same length, or there is none. The third request gets everything.
        for (moved, missing) in [(usize::MAX, 0), (0, 1), (1, 1), (9, 0)] {
            let object = an_object(0);
            let served = object.clone();
            let (client, heads) = client_of(1_000, move |n, head, sock, _| {
                if n != 1 {
                    return give(head, sock, &served, "\"v1\"", MB / 32, if n == 0 { 50 } else { 0 });
                }
                if moved == 9 {
                    let _ = sock.get_mut().write_all(b"HTTP/1.1 416 X\r\nconnection: close\r\ncontent-length: 0\r\n\r\n");
                    return;
                }
                let asked: usize = field(head, "range")[6..].split('-').next().unwrap().parse().unwrap();
                let (from, to) = (asked.saturating_sub(moved), MB - 1 - missing);
                let body = &served[from..=to];
                let head = format!("bytes {from}-{to}/{MB}\r\netag: \"v1\"\r\nconnection: close\r\ncontent-length: {}", body.len());
                let _ = sock.get_mut().write_all(format!("HTTP/1.1 206 OK\r\ncontent-range: {head}\r\n\r\n").as_bytes());
                let _ = sock.get_mut().write_all(body);
            });
            assert!(retrying(client, 1).get_object("chunk").unwrap().body == object);
            assert_eq!(heads.lock().unwrap().len(), 3);
        }
    }

    #[test]
    fn a_download_that_cannot_go_on_keeps_its_time() {
        use std::io::Write;
        // Almost everything comes after 1.7 s, with a request timeout of 3 s. The answer has no ETag, or no length, or it's
        // the whole object where a part was asked for.
        for more in ["content-length: 1048576", "etag: \"v1\"", "content-length: 1048576\r\netag: \"v1\""] {
            let object = an_object(0);
            let served = object.clone();
            let (client, heads) = client_of(3_000, move |_, _, sock, _| {
                let _ = sock.get_mut().write_all(format!("HTTP/1.1 200 OK\r\n{more}\r\nconnection: close\r\n\r\n").as_bytes());
                let _ = sock.get_mut().write_all(&served[..1024]);
                std::thread::sleep(Duration::from_millis(1_700));
                let _ = sock.get_mut().write_all(&served[1024..]);
            });
            if more.contains("\r\n") {
                assert!(client.get_range("chunk", 1_000, 900_000).unwrap() == object[1_000..=900_000]);
            } else {
                assert!(client.get_object("chunk").unwrap().body == object);
            }
            assert_eq!(heads.lock().unwrap().len(), 1);
        }
    }

    #[test]
    fn a_download_that_stops_in_the_middle_still_ends() {
        use std::io::Write;
        // Each answer stops after half of what is still missing: every time counts, whatever it has brought.
        let (client, heads) = client_of(500, |_, head, sock, _| {
            let from: usize = field(head, "range").trim_start_matches("bytes=").split('-').next().unwrap().parse().unwrap_or(0);
            let (status, rest) = (if from > 0 { "206 OK" } else { "200 OK" }, MB - from);
            let head = format!("HTTP/1.1 {status}\r\ncontent-range: bytes {from}-{}/{MB}\r\netag: \"v1\"\r\ncontent-length: {rest}\r\n\r\n", MB - 1);
            let _ = sock.get_mut().write_all(head.as_bytes());
            let _ = sock.get_mut().write_all(&vec![7; rest / 2]);
            std::thread::sleep(Duration::from_secs(60));
        });
        let started = Instant::now();
        let err = retrying(client, 2).get_object("chunk").unwrap_err();
        let took = started.elapsed();
        assert!(err.is_retryable(), "{err:?}");
        assert!((Duration::from_millis(1_500)..Duration::from_secs(5)).contains(&took), "took {took:?}");
        // On a busy machine, one can begin so late that it counts as slow, and not as failed.
        assert!((3..=5).contains(&heads.lock().unwrap().len()), "{:?}", heads.lock().unwrap());
    }

    #[test]
    fn normalize_if_match_etag_rejects_empty_and_quotes_bare_tags() {
        assert!(normalize_if_match_etag("").is_err());
        assert!(normalize_if_match_etag("   ").is_err());
        assert_eq!(normalize_if_match_etag("*").unwrap(), "*");
        assert_eq!(normalize_if_match_etag("\"abc\"").unwrap(), "\"abc\"");
        assert_eq!(normalize_if_match_etag("W/\"abc\"").unwrap(), "W/\"abc\"");
        assert_eq!(normalize_if_match_etag("abc123").unwrap(), "\"abc123\"");
    }

    #[test]
    fn dynamic_ecs_iam_credentials_recover_from_403_expired_token_on_get_and_cas_put() {
        // The first request hears that the token has expired.
        let key = "prod/ltx/0000000000000001.ltx";
        goes_on_with_a_new_token(|_| ());
        goes_on_with_a_new_token(|client| assert!(matches!(client.ask(key, None, None, None), Err(S3Error::NotFound(_)))));
    }

    fn goes_on_with_a_new_token(first: impl Fn(&BlockingS3Client)) {
        use std::io::{Read, Write};
        use std::net::TcpListener;
        use std::sync::atomic::AtomicU64;

        // 1. Mock ECS credentials endpoint issuing gen-1 (expired on S3) then gen-2 (valid).
        let cred_listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let cred_addr = cred_listener.local_addr().unwrap();
        let cred_gen = Arc::new(AtomicU64::new(0));
        let cred_gen_bg = Arc::clone(&cred_gen);
        std::thread::spawn(move || {
            for stream in cred_listener.incoming().flatten() {
                let g = cred_gen_bg.fetch_add(1, Ordering::SeqCst) + 1;
                std::thread::spawn(move || {
                    let mut s = stream;
                    let mut buf = [0u8; 2048];
                    let _ = s.read(&mut buf);
                    let exp = (Utc::now() + chrono::Duration::hours(1)).to_rfc3339();
                    let body = serde_json::json!({
                        "AccessKeyId": format!("ASIA_ROT_{g}"),
                        "SecretAccessKey": format!("SECRET_ROT_{g}"),
                        "Token": format!("TOK_ROT_{g}"),
                        "Expiration": exp
                    })
                    .to_string();
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = s.write_all(resp.as_bytes());
                });
            }
        });

        // 2. Mock S3 server that rejects TOK_ROT_1 with 403 ExpiredToken and accepts TOK_ROT_2+.
        let s3_listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let s3_addr = s3_listener.local_addr().unwrap();
        let objects: Arc<std::sync::Mutex<std::collections::HashMap<String, Vec<u8>>>> =
            Arc::new(std::sync::Mutex::new(std::collections::HashMap::new()));
        let objects_bg = Arc::clone(&objects);
        std::thread::spawn(move || {
            for stream in s3_listener.incoming().flatten() {
                let objs = Arc::clone(&objects_bg);
                std::thread::spawn(move || {
                    let mut s = stream;
                    let _ = s.set_read_timeout(Some(Duration::from_secs(2)));
                    let mut buf = vec![0u8; 16384];
                    let n = s.read(&mut buf).unwrap_or(0);
                    if n == 0 {
                        return;
                    }
                    let req = String::from_utf8_lossy(&buf[..n]).to_string();
                    let first = req.lines().next().unwrap_or("");
                    let parts: Vec<&str> = first.split_whitespace().collect();
                    let method = parts.first().copied().unwrap_or("");
                    let path = parts.get(1).copied().unwrap_or("/");
                    if req.contains("x-amz-security-token: TOK_ROT_1") {
                        let xml = "<Error><Code>ExpiredToken</Code><Message>The provided token has expired.</Message></Error>";
                        let resp = format!(
                            "HTTP/1.1 403 Forbidden\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{xml}",
                            xml.len()
                        );
                        let _ = s.write_all(resp.as_bytes());
                        return;
                    }
                    if method == "PUT" {
                        let body_start = req.find("\r\n\r\n").map(|i| i + 4).unwrap_or(n);
                        let payload = buf[body_start..n].to_vec();
                        objs.lock().unwrap().insert(path.to_string(), payload);
                        let _ = s.write_all(
                            b"HTTP/1.1 200 OK\r\nETag: \"e-rot\"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                        );
                    } else if method == "GET" {
                        if let Some(data) = objs.lock().unwrap().get(path).cloned() {
                            let hdr = format!(
                                "HTTP/1.1 200 OK\r\nETag: \"e-rot\"\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                                data.len()
                            );
                            let _ = s.write_all(hdr.as_bytes());
                            let _ = s.write_all(&data);
                        } else {
                            let _ = s.write_all(
                                b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                            );
                        }
                    }
                });
            }
        });

        let env = std::collections::HashMap::from([
            ("LITEBUCKET_BUCKET", "rot-bucket".to_string()),
            ("AWS_ENDPOINT_URL", format!("http://{s3_addr}")),
            ("AWS_REGION", "us-east-1".to_string()),
            ("AWS_USE_PATH_STYLE_ENDPOINT", "true".to_string()),
            (
                "AWS_CONTAINER_CREDENTIALS_FULL_URI",
                format!("http://{cred_addr}/creds"),
            ),
        ]);
        let cfg = S3Config::from_lookup(|k| env.get(k).cloned()).unwrap();
        let client = BlockingS3Client::new(cfg).unwrap();
        assert!(client.credential_provider().is_dynamic());
        first(&client);

        // First conditional PUT gets TOK_ROT_1 -> S3 returns 403 ExpiredToken ->
        // client force-refreshes to TOK_ROT_2 and succeeds transparently!
        let etag = client
            .put_if_none_match("prod/ltx/0000000000000001.ltx", b"hello-iam".to_vec())
            .unwrap();
        assert_eq!(etag, "\"e-rot\"");
        assert_eq!(client.credential_provider().refresh_count(), 2);

        // Concurrent GETs from 8 threads reuse cached TOK_ROT_2 with 0 extra refreshes!
        std::thread::scope(|scope| {
            for _ in 0..8 {
                let c = client.clone();
                scope.spawn(move || {
                    let obj = c.get_object("prod/ltx/0000000000000001.ltx").unwrap();
                    assert_eq!(obj.body.as_ref(), b"hello-iam");
                });
            }
        });
        assert_eq!(client.credential_provider().refresh_count(), 2);
    }

    /// One for each reason to refuse it.
    #[test]
    fn no_refused_endpoint_shows_its_password() {
        for typed in [
            "https://me:SECRET@host name", "me:SECRET@host", "https://me:SECRET@host", "http://[::1/me:SECRET@host", "http://[::1]:x/me:SECRET@host",
            "http://[::1]x/me:SECRET@host", "http://:9000/me:SECRET@host", "https://me:SEC/SECRET@host", "https://host/p?key=SECRET", "https://host/me:SECRET@host/../x",
        ] {
            let config = cfg(typed, true);
            let (error, debug) = (config.validate().unwrap_err().to_string(), format!("{config:?}"));
            assert!(error.contains("invalid ") && error.contains("endpoint") && !error.contains("SEC") && !debug.contains("SEC"), "{typed}: {error} {debug}");
        }
    }

    #[test]
    fn the_buckets_name_does_not_belong_into_the_endpoint() {
        let is_wrong = |endpoint: &str, bucket: &str| {
            let mut config = cfg(endpoint, true);
            config.bucket = bucket.into();
            let error = BlockingS3Client::new(config.clone()).err().map(|error| error.to_string());
            assert_eq!(S3Client::new(config).err().map(|error| error.to_string()), error);
            error.inspect(|error| assert!(error.contains(&format!("the endpoint ends with '/{bucket}', and that's the name of the bucket")), "{error}")).is_some()
        };
        for wrong in ["https://a.r2.example/mine", "https://a.r2.example/mine/", "http://127.0.0.1:9000//mine", "https://p.supabase.example/storage/v1/s3/mine"] {
            assert!(is_wrong(wrong, "mine"), "{wrong}");
        }
        for right in ["https://a.r2.example", "https://a.r2.example/", "https://mine.s3.example", "https://a.example/mine/s3", "https://a.example/not-mine"] {
            assert!(!is_wrong(right, "mine"), "{right}");
        }
        assert!(!is_wrong("https://p.supabase.example/storage/v1/s3", "s3"));
    }

    #[test]
    fn a_missing_bucket_is_named() {
        use crate::answer::tests::server;
        const S3: &str = "<Error><Code>NoSuchBucket</Code><Message>The specified bucket does not exist</Message></Error>";
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        for body in [S3, ""] {
            let url = server(move |request| match request.starts_with("PUT /my-bucket ") {
                true => (403, "<Error><Code>AccessDenied</Code></Error>".into()),
                false => (404, body.into()),
            });
            let mut config = cfg(&url, true);
            config.max_retries = 0;
            let named = format!("there is no bucket '{}'", config.bucket);
            let (blocking, client) = (BlockingS3Client::new(config.clone()).unwrap(), S3Client::new(config).unwrap());
            for error in [
                blocking.list_prefix("app/").unwrap_err(),
                blocking.put_object("key", vec![1]).unwrap_err(),
                runtime.block_on(client.list_prefix("app/")).unwrap_err(),
            ] {
                // The replicator looks for this word.
                assert!(matches!(&error, S3Error::Status { status: 404, body, .. } if body.starts_with("NoSuchBucket") && body.contains(&named)), "{error}");
            }
            for error in [blocking.ensure_bucket().unwrap_err(), runtime.block_on(client.ensure_bucket()).unwrap_err()] {
                let error = error.to_string();
                assert!(error.contains(&format!("{named}, and it can't be created")) && error.contains("AccessDenied"), "{error}");
            }
        }
    }

    /// Whatever is asked, and whatever comes back: S3's own error, the same with a 200, a page from a proxy that repeats what it got, and half of one.
    #[test]
    fn no_error_has_our_keys_in_it() {
        use crate::answer::tests::{KEY, TOKEN, server};
        let sent = |request: &str| request.replace("\r\n", "\n");
        let error = move |request: &str| {
            let signed = sent(request);
            format!("<Error><Code>SignatureDoesNotMatch</Code><Message>m</Message><AWSAccessKeyId>{KEY}</AWSAccessKeyId><CanonicalRequest>{signed}</CanonicalRequest></Error>")
        };
        let page = move |request: &str| format!("<html><pre>{}</pre></html>", sent(request));
        type Answer = Box<dyn Fn(&str) -> (u16, String) + Send>;
        let answers: [(&str, Answer); 6] = [
            ("an error", Box::new(move |request| (403, error(request)))),
            ("an error with a 200", Box::new(move |request| (200, error(request)))),
            ("half an error", Box::new(move |request| (403, error(request).replace("</Error>", "")))),
            ("a page", Box::new(move |request| (403, page(request)))),
            ("a page with a 200", Box::new(move |request| (200, page(request)))),
            ("elsewhere", Box::new(move |request| (301, page(request)))),
        ];
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        for (what, answer) in answers {
            let mut config = cfg(&server(answer), true);
            (config.access_key, config.session_token, config.max_retries) = (KEY.into(), Some(TOKEN.into()), 0);
            let (key, keys, body) = ("app/1", vec!["app/1".to_string(), "app/2".to_string()], || b"x".to_vec());
            let client = BlockingS3Client::new(config.clone()).unwrap();
            let mut errors = vec![
                ("bucket", client.ensure_bucket().err()),
                ("get", client.get_object(key).err()),
                ("range", client.get_range(key, 0, 1).err()),
                ("put", client.put_object(key, body()).err()),
                ("put a new one", client.put_if_none_match(key, body()).err()),
                ("copy", client.copy_object(key, "app/2").err()),
                ("delete", client.delete_object(key).err()),
                ("delete many", client.delete_objects(&keys).err()),
                ("list", client.list_prefix("app/").err()),
            ];
            let client = S3Client::new(config).unwrap();
            runtime.block_on(async {
                errors.push(("async bucket", client.ensure_bucket().await.err()));
                errors.push(("async get", client.get_object(key).await.err()));
                errors.push(("async range", client.get_range(key, 0, 1).await.err()));
                errors.push(("async put", client.put_object(key, body()).await.err()));
                errors.push(("async delete", client.delete_object(key).await.err()));
                errors.push(("async delete many", client.delete_objects(&keys).await.err()));
                errors.push(("async list", client.list_prefix("app/").await.err()));
            });
            let mut refused = 0;
            for (asked, error) in errors {
                let Some(error) = error else { continue };
                let text = format!("{error} {error:?}");
                let hidden = !text.contains(KEY) && !TOKEN.split(['/', '+', '=']).any(|part| part.len() >= 8 && text.contains(part));
                assert!(hidden, "{what}, {asked}: {text}");
                let is_code = what.contains("error") && !what.ends_with("200");
                assert!(!is_code || text.contains("<Code>SignatureDoesNotMatch</Code>"), "{what}, {asked}: {text}");
                refused += 1;
            }
            // With a 200, a download, an upload and a DELETE are fine.
            assert!(refused >= if what.ends_with("200") { 5 } else { 16 }, "{what}: only {refused}");
        }
    }

    #[test]
    fn md5_digest_matches_rfc1321_vectors() {
        assert_eq!(
            hex::encode(md5_digest(b"")),
            "d41d8cd98f00b204e9800998ecf8427e"
        );
        assert_eq!(
            hex::encode(md5_digest(b"abc")),
            "900150983cd24fb0d6963f7d28e17f72"
        );
        assert_eq!(
            hex::encode(md5_digest(b"message digest")),
            "f96b697d7cb7938d525a2f31aaf161d0"
        );
        assert_eq!(
            hex::encode(md5_digest(
                b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789"
            )),
            "d174ab98d277d9f5a5611c2c9f419d9f"
        );
    }

    #[test]
    fn delete_objects_xml_and_response_parser() {
        let keys = vec!["a/b&c.ltx".to_string(), "a/<d>.ltx".to_string()];
        let xml = String::from_utf8(build_delete_objects_xml(&keys)).unwrap();
        assert!(xml.contains("<Quiet>true</Quiet>"));
        assert!(xml.contains("<Key>a/b&amp;c.ltx</Key>"));
        assert!(xml.contains("<Key>a/&lt;d&gt;.ltx</Key>"));

        assert!(matches!(
            parse_delete_objects_response(
                "<DeleteResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"></DeleteResult>", &[]
            )
            .unwrap(),
            BatchDeleteOutcome::Complete
        ));
        assert!(matches!(
            parse_delete_objects_response(
                "<DeleteResult><Error><Key>a.ltx</Key><Code>NoSuchKey</Code><Message>gone</Message></Error></DeleteResult>", &[]
            )
            .unwrap(),
            BatchDeleteOutcome::Complete
        ));
        match parse_delete_objects_response(
            "<DeleteResult><Error><Key>b.ltx</Key><Code>SlowDown</Code><Message>throttle</Message></Error></DeleteResult>", &[],
        )
        .unwrap()
        {
            BatchDeleteOutcome::PartialRetryable(retry) => assert_eq!(retry, vec!["b.ltx"]),
            BatchDeleteOutcome::Complete => panic!("expected retryable partial error"),
        }
        let err = parse_delete_objects_response(
            "<DeleteResult><Error><Key>c.ltx</Key><Code>AccessDenied</Code><Message>denied</Message></Error></DeleteResult>", &[],
        )
        .unwrap_err();
        assert!(matches!(err, S3Error::Status { status: 403, .. }));
        assert!(parse_delete_objects_response("<html>502</html>", &[]).is_err());
    }

    #[test]
    fn blocking_delete_objects_batches_and_falls_back_on_501() {
        use std::io::{Read, Write};
        use std::net::TcpListener;
        use std::sync::atomic::AtomicUsize;

        // 1. Batch POST /my-bucket?delete= deletes 5 keys in ONE HTTP request!
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let post_hits = Arc::new(AtomicUsize::new(0));
        let post_hits_srv = Arc::clone(&post_hits);
        std::thread::spawn(move || {
            for stream in listener.incoming().take(1).flatten() {
                let mut s = stream;
                let mut buf = [0u8; 8192];
                let n = s.read(&mut buf).unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]);
                assert!(req.starts_with("POST /my-bucket?delete="), "req: {req}");
                let lower = req.to_ascii_lowercase();
                assert!(lower.contains("content-md5:"), "missing content-md5: {req}");
                assert!(req.contains("<Key>k/1.ltx</Key>"));
                assert!(req.contains("<Key>k/5.ltx</Key>"));
                post_hits_srv.fetch_add(1, Ordering::SeqCst);
                let body = "<DeleteResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"></DeleteResult>";
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = s.write_all(resp.as_bytes());
            }
        });

        let client = BlockingS3Client::new(cfg(&format!("http://{addr}"), true)).unwrap();
        let keys: Vec<String> = (1..=5).map(|i| format!("k/{i}.ltx")).collect();
        client.delete_objects(&keys).unwrap();
        assert_eq!(post_hits.load(Ordering::SeqCst), 1);

        // 2. Endpoint returning 501 on POST /?delete cleanly falls back to parallel single DELETEs!
        let listener2 = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr2 = listener2.local_addr().unwrap();
        let single_deletes = Arc::new(AtomicUsize::new(0));
        let single_deletes_srv = Arc::clone(&single_deletes);
        std::thread::spawn(move || {
            for stream in listener2.incoming().take(5).flatten() {
                let sd = Arc::clone(&single_deletes_srv);
                std::thread::spawn(move || {
                    let mut s = stream;
                    let mut buf = [0u8; 4096];
                    let n = s.read(&mut buf).unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    if req.starts_with("POST ") {
                        let _ = s.write_all(
                            b"HTTP/1.1 501 Not Implemented\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                        );
                    } else if req.starts_with("DELETE ") {
                        sd.fetch_add(1, Ordering::SeqCst);
                        let _ = s.write_all(
                            b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                        );
                    }
                });
            }
        });

        let client2 = BlockingS3Client::new(cfg(&format!("http://{addr2}"), true)).unwrap();
        let keys2: Vec<String> = (1..=4).map(|i| format!("fb/{i}.ltx")).collect();
        client2.delete_objects(&keys2).unwrap();
        assert_eq!(single_deletes.load(Ordering::SeqCst), 4);
    }
}
