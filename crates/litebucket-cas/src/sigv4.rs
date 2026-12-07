use chrono::{DateTime, Utc};
use hmac::{Hmac, Mac};
use sha2::{Digest, Sha256};

type HmacSha256 = Hmac<Sha256>;

/// Percent-encode per AWS SigV4 rules (RFC 3986 unreserved: A-Z a-z 0-9 - _ . ~).
pub fn uri_encode(input: &str, encode_slash: bool) -> String {
    let mut out = String::with_capacity(input.len());
    for b in input.bytes() {
        let keep = matches!(
            b,
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~'
        ) || (!encode_slash && b == b'/');
        if keep {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{:02X}", b));
        }
    }
    out
}

const EMPTY_SHA256_HEX: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

pub fn sha256_hex(data: &[u8]) -> String {
    if data.is_empty() {
        return EMPTY_SHA256_HEX.to_string();
    }
    let mut hasher = Sha256::new();
    hasher.update(data);
    hex::encode(hasher.finalize())
}

fn hmac_sha256(key: &[u8], data: &[u8]) -> Vec<u8> {
    let mut mac = HmacSha256::new_from_slice(key).expect("HMAC can take key of any size");
    mac.update(data);
    mac.finalize().into_bytes().to_vec()
}

/// Compute lowercase hex-encoded HMAC-SHA256(key, data).
pub fn hmac_sha256_hex(key: &[u8], data: &[u8]) -> String {
    hex::encode(hmac_sha256(key, data))
}

fn sanitize_header_component(s: &str) -> String {
    s.chars()
        .filter(|&c| c != '\r' && c != '\n' && c != '\0')
        .collect()
}

pub struct SignedHeaders {
    pub amz_date: String,
    pub content_sha256: String,
    pub authorization: String,
}

/// Sign an S3 request with AWS Signature Version 4.
/// `extra_headers` must be lowercase header names; they will be sorted and included in the signature.
#[allow(clippy::too_many_arguments)]
pub fn sign_request(
    method: &str,
    host: &str,
    canonical_uri: &str,
    query_params: &[(String, String)],
    extra_headers: &[(String, String)],
    payload: &[u8],
    access_key: &str,
    secret_key: &str,
    region: &str,
    now: DateTime<Utc>,
) -> SignedHeaders {
    let amz_date = now.format("%Y%m%dT%H%M%SZ").to_string();
    let date_stamp = now.format("%Y%m%d").to_string();
    let content_sha256 = sha256_hex(payload);

    let mut q: Vec<(String, String)> = query_params
        .iter()
        .map(|(k, v)| (uri_encode(k, true), uri_encode(v, true)))
        .collect();
    q.sort();
    let canonical_querystring = q
        .into_iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&");

    let mut headers: Vec<(String, String)> = vec![
        (
            "host".to_string(),
            sanitize_header_component(&host.trim().to_ascii_lowercase()),
        ),
        ("x-amz-content-sha256".to_string(), content_sha256.clone()),
        ("x-amz-date".to_string(), amz_date.clone()),
    ];
    for (k, v) in extra_headers {
        let clean_k = sanitize_header_component(&k.to_ascii_lowercase());
        let clean_v = sanitize_header_component(v.trim());
        headers.push((clean_k, clean_v));
    }
    headers.sort_by(|a, b| a.0.cmp(&b.0));

    let canonical_headers = headers
        .iter()
        .map(|(k, v)| format!("{k}:{v}\n"))
        .collect::<String>();
    let signed_headers = headers
        .iter()
        .map(|(k, _)| k.as_str())
        .collect::<Vec<_>>()
        .join(";");

    let canonical_request = format!(
        "{method}\n{canonical_uri}\n{canonical_querystring}\n{canonical_headers}\n{signed_headers}\n{content_sha256}"
    );
    let canonical_hash = sha256_hex(canonical_request.as_bytes());
    let credential_scope = format!("{date_stamp}/{region}/s3/aws4_request");
    let string_to_sign =
        format!("AWS4-HMAC-SHA256\n{amz_date}\n{credential_scope}\n{canonical_hash}");

    let mut k_secret = format!("AWS4{secret_key}").into_bytes();
    let k_date = hmac_sha256(&k_secret, date_stamp.as_bytes());
    for b in &mut k_secret {
        unsafe { std::ptr::write_volatile(b, 0) };
    }
    std::sync::atomic::compiler_fence(std::sync::atomic::Ordering::SeqCst);
    let k_region = hmac_sha256(&k_date, region.as_bytes());
    let k_service = hmac_sha256(&k_region, b"s3");
    let k_signing = hmac_sha256(&k_service, b"aws4_request");
    let signature = hex::encode(hmac_sha256(&k_signing, string_to_sign.as_bytes()));

    let authorization = format!(
        "AWS4-HMAC-SHA256 Credential={access_key}/{credential_scope}, SignedHeaders={signed_headers}, Signature={signature}"
    );

    SignedHeaders {
        amz_date,
        content_sha256,
        authorization,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    #[test]
    fn uri_encode_handles_slashes_and_special_chars() {
        assert_eq!(uri_encode("a/b c+d~1.ltx", false), "a/b%20c%2Bd~1.ltx");
        assert_eq!(uri_encode("a/b c", true), "a%2Fb%20c");
    }

    #[test]
    fn sign_request_sorts_query_and_includes_sts_security_token() {
        let ts = Utc.with_ymd_and_hms(2026, 12, 1, 12, 0, 0).unwrap();
        let q1 = vec![
            ("prefix".to_string(), "app/ltx/".to_string()),
            ("list-type".to_string(), "2".to_string()),
            ("start-after".to_string(), "app/ltx/0001.ltx".to_string()),
        ];
        let q2 = vec![
            ("start-after".to_string(), "app/ltx/0001.ltx".to_string()),
            ("list-type".to_string(), "2".to_string()),
            ("prefix".to_string(), "app/ltx/".to_string()),
        ];
        let extra = vec![
            ("x-amz-security-token".to_string(), "tok-xyz".to_string()),
            ("if-none-match".to_string(), "*".to_string()),
        ];
        let s1 = sign_request("GET", "example.r2.cloudflarestorage.com", "/bkt", &q1, &extra, b"", "AK", "SK", "auto", ts);
        let s2 = sign_request("GET", "example.r2.cloudflarestorage.com", "/bkt", &q2, &extra, b"", "AK", "SK", "auto", ts);
        assert_eq!(s1.authorization, s2.authorization);
        assert!(s1.authorization.contains("Credential=AK/20261201/auto/s3/aws4_request"));
        assert!(s1.authorization.contains("SignedHeaders=host;if-none-match;x-amz-content-sha256;x-amz-date;x-amz-security-token"));
        assert_eq!(s1.amz_date, "20261201T120000Z");
    }
}
