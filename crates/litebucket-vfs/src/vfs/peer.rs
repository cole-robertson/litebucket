//! SSRF-safe peer HTTP origin validation and DNS resolution.

use super::*;

pub(super) fn is_blocked_peer_ipv4(v4: std::net::Ipv4Addr, allow_loopback: bool) -> bool {
    v4.octets()[0] == 0
        || v4.is_link_local()
        || v4 == std::net::Ipv4Addr::new(100, 100, 100, 200)
        || v4.is_unspecified()
        || v4.is_multicast()
        || v4.is_broadcast()
        || (!allow_loopback && v4.is_loopback())
}

pub(super) fn is_blocked_peer_ipv6(v6: std::net::Ipv6Addr, allow_loopback: bool) -> bool {
    let segs = v6.segments();
    // NAT64 well-known prefix (64:ff9b::/96) and local-use NAT64 (64:ff9b:1::/48)
    let is_nat64 = segs[0] == 0x0064
        && segs[1] == 0xff9b
        && (segs[2..6] == [0, 0, 0, 0] || segs[2] == 0x0001);
    // SIIT IPv4-translated prefix (::ffff:0:0:0/96) & IPv4-mapped (::ffff:0:0/96)
    let is_siit_or_mapped = v6.to_ipv4_mapped().is_some()
        || (segs[0..4] == [0, 0, 0, 0] && segs[4] == 0xffff && segs[5] == 0);
    if v6.is_unspecified()
        || v6.is_multicast()
        || (!allow_loopback && v6.is_loopback())
        || (segs[0] & 0xffc0) == 0xfe80
        || v6 == std::net::Ipv6Addr::new(0xfd00, 0x0ec2, 0, 0, 0, 0, 0, 0x0254)
        || is_nat64
        || is_siit_or_mapped
    {
        return true;
    }
    #[allow(deprecated)]
    if let Some(v4) = v6.to_ipv4()
        && is_blocked_peer_ipv4(v4, allow_loopback)
    {
        return true;
    }
    false
}

pub(super) fn is_blocked_peer_ip(ip: std::net::IpAddr, allow_loopback: bool) -> bool {
    match ip {
        std::net::IpAddr::V4(v4) => is_blocked_peer_ipv4(v4, allow_loopback),
        std::net::IpAddr::V6(v6) => is_blocked_peer_ipv6(v6, allow_loopback),
    }
}

pub(super) fn default_allow_loopback_peer() -> bool {
    cfg!(test) || env_flag("LITEBUCKET_DEV_DEFAULTS")
}

/// Validate an HTTP(S) origin (`scheme://host[:port][/]`) against SSRF: blocks non-http(s)
/// schemes, userinfo, non-empty paths/queries/fragments, metadata service hostnames, link-local
/// IPv4/IPv6, `0.0.0.0/8`, loopback (unless dev/test), NAT64 (`64:ff9b::/96`), SIIT/IPv4-mapped
/// (`::ffff:0:0/96`), AWS EC2 IMDSv2 IPv6 (`fd00:ec2::254`), unspecified/multicast/broadcast IPs,
/// and obfuscated numeric IPv4 hostnames.
///
/// Returns the normalized origin string (`scheme://host[:port]`, no trailing slash).
pub fn validate_http_origin_no_ssrf(raw: &str) -> Result<String, &'static str> {
    let (origin, _, _, _, _) =
        parse_and_validate_http_origin(raw, default_allow_loopback_peer())?;
    Ok(origin)
}

pub(super) fn parse_and_validate_http_origin(
    raw: &str,
    allow_loopback: bool,
) -> Result<(String, &'static str, String, String, Option<u16>), &'static str> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.chars().any(|c| c.is_control() || c.is_whitespace()) {
        return Err("invalid peer URL");
    }
    let (scheme, rest) = if let Some(r) = trimmed.strip_prefix("http://") {
        ("http", r)
    } else if let Some(r) = trimmed.strip_prefix("https://") {
        ("https", r)
    } else if trimmed.len() >= 8 && trimmed[..8].eq_ignore_ascii_case("https://") {
        ("https", &trimmed[8..])
    } else if trimmed.len() >= 7 && trimmed[..7].eq_ignore_ascii_case("http://") {
        ("http", &trimmed[7..])
    } else {
        return Err("peer URL must use http or https scheme");
    };
    if rest.contains('?') || rest.contains('#') || rest.contains('\\') {
        return Err("peer URL must not contain query, fragment, or backslash");
    }
    let (authority, path) = match rest.find('/') {
        Some(idx) => (&rest[..idx], &rest[idx..]),
        None => (rest, ""),
    };
    if !path.is_empty() && path != "/" {
        return Err("peer URL must not contain a non-empty path");
    }
    if authority.is_empty() || authority.contains('@') {
        return Err("peer URL must not contain userinfo or empty host");
    }

    let (raw_host, port_opt, bracketed) = if let Some(after_open) = authority.strip_prefix('[') {
        let close = after_open.find(']').ok_or("malformed IPv6 host in peer URL")?;
        let ipv6_str = &after_open[..close];
        let tail = &after_open[close + 1..];
        let port = if tail.is_empty() {
            None
        } else if let Some(p_str) = tail.strip_prefix(':') {
            let p: u16 = p_str.parse().map_err(|_| "invalid port in peer URL")?;
            if p == 0 {
                return Err("peer URL port must be non-zero");
            }
            Some(p)
        } else {
            return Err("invalid IPv6 authority in peer URL");
        };
        (ipv6_str, port, true)
    } else if let Some((h, p_str)) = authority.rsplit_once(':') {
        if h.contains(':') {
            return Err("unbracketed IPv6 host in peer URL");
        }
        let p: u16 = p_str.parse().map_err(|_| "invalid port in peer URL")?;
        if p == 0 {
            return Err("peer URL port must be non-zero");
        }
        (h, Some(p), false)
    } else {
        (authority, None, false)
    };

    if raw_host.is_empty() {
        return Err("peer URL missing host");
    }
    let host_lc = raw_host.trim_end_matches('.').to_ascii_lowercase();
    if host_lc.is_empty() {
        return Err("peer URL missing host");
    }
    if matches!(
        host_lc.as_str(),
        "169.254.169.254"
            | "metadata.google.internal"
            | "metadata.goog"
            | "metadata"
            | "instance-data"
            | "100.100.100.200"
            | "fd00:ec2::254"
    ) {
        return Err("peer URL targets blocked metadata host");
    }
    if !allow_loopback && (host_lc == "localhost" || host_lc.ends_with(".localhost")) {
        return Err("peer URL targets blocked loopback host");
    }

    if bracketed {
        let v6: std::net::Ipv6Addr = host_lc
            .parse()
            .map_err(|_| "invalid IPv6 literal in peer URL")?;
        if is_blocked_peer_ipv6(v6, allow_loopback) {
            return Err("peer URL targets blocked IPv6 address");
        }
    } else if let Ok(v4) = host_lc.parse::<std::net::Ipv4Addr>() {
        if is_blocked_peer_ipv4(v4, allow_loopback) {
            return Err("peer URL targets blocked IPv4 address");
        }
    } else {
        let last_label = host_lc.rsplit('.').next().unwrap_or("");
        let looks_numeric_ip = !last_label.is_empty()
            && (last_label.bytes().all(|b| b.is_ascii_digit())
                || (last_label.starts_with("0x")
                    && last_label.len() > 2
                    && last_label[2..].bytes().all(|b| b.is_ascii_hexdigit())));
        if looks_numeric_ip {
            return Err("peer URL uses disallowed numeric/obfuscated IP host");
        }
        if !host_lc
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_'))
        {
            return Err("peer URL contains invalid hostname characters");
        }
    }

    let formatted_host = if bracketed {
        format!("[{host_lc}]")
    } else {
        host_lc.clone()
    };
    let origin = match port_opt {
        Some(p) => format!("{scheme}://{formatted_host}:{p}"),
        None => format!("{scheme}://{formatted_host}"),
    };
    Ok((origin, scheme, host_lc, formatted_host, port_opt))
}

pub(super) fn check_allowed_peers_match(
    origin: &str,
    host_lc: &str,
    formatted_host: &str,
    port_opt: Option<u16>,
) -> Result<bool, &'static str> {
    if let Ok(allow) = std::env::var("LITEBUCKET_ALLOWED_PEERS") {
        let entries: Vec<&str> = allow
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .collect();
        if !entries.is_empty() {
            let host_port = match port_opt {
                Some(p) => format!("{formatted_host}:{p}"),
                None => formatted_host.to_string(),
            };
            let plain_host_port = match port_opt {
                Some(p) => format!("{host_lc}:{p}"),
                None => host_lc.to_string(),
            };
            let matched = entries.iter().any(|e| {
                let elc = e.trim_end_matches('/').to_ascii_lowercase();
                elc == host_lc
                    || elc == formatted_host
                    || elc == host_port
                    || elc == plain_host_port
                    || elc == origin
            });
            if !matched {
                return Err("peer URL host is not in LITEBUCKET_ALLOWED_PEERS");
            }
            return Ok(true);
        }
    }
    Ok(false)
}

pub(super) fn validate_peer_url_with_policy(
    raw: &str,
    allow_loopback_default: bool,
) -> Result<(String, &'static str, String, Option<u16>, bool), &'static str> {
    // Parse permissively wrt loopback first so we can check `LITEBUCKET_ALLOWED_PEERS`
    // (explicitly allowlisted loopback entries are permitted even in production!).
    let (origin, scheme, host_lc, formatted_host, port_opt) =
        parse_and_validate_http_origin(raw, true)?;
    let explicitly_allowed =
        check_allowed_peers_match(&origin, &host_lc, &formatted_host, port_opt)?;
    let allow_loopback = explicitly_allowed || allow_loopback_default;
    if !allow_loopback {
        // Re-check strict loopback policy now that we know whether peer is explicitly allowed.
        let _ = parse_and_validate_http_origin(raw, false)?;
    }
    Ok((origin, scheme, host_lc, port_opt, allow_loopback))
}

/// Validate a peer base URL (e.g. `owner_addr` read from S3 `write_lock.json`) against SSRF,
/// metadata service addresses, loopback (unless explicitly allowed via `LITEBUCKET_ALLOWED_PEERS`,
/// `LITEBUCKET_DEV_DEFAULTS=1`, or tests), NAT64/SIIT/IPv4-mapped IPv6 encodings, `0.0.0.0/8`,
/// obfuscated numeric IPs, userinfo, and path/query/fragment injection.
///
/// Returns the normalized origin string (`scheme://host[:port]`, no trailing slash).
pub fn validate_peer_url(raw: &str) -> Result<String, &'static str> {
    let (origin, _, _, _, _) = validate_peer_url_with_policy(raw, default_allow_loopback_peer())?;
    Ok(origin)
}

/// Resolve DNS for a peer base URL, validate EVERY resolved IP address against the SSRF denylist
/// (defeating DNS-to-IMDS and DNS-rebinding attacks), and return `(normalized_origin, resolved_addrs)`
/// so HTTP clients can pin connections via `reqwest::ClientBuilder::resolve_to_addrs`.
pub fn resolve_and_validate_peer_url(
    raw: &str,
) -> Result<(String, Vec<std::net::SocketAddr>), String> {
    use std::net::ToSocketAddrs;
    let (origin, scheme, host_lc, port_opt, allow_loopback) =
        validate_peer_url_with_policy(raw, default_allow_loopback_peer())
            .map_err(|e| e.to_string())?;
    let port = port_opt.unwrap_or(if scheme == "https" { 443 } else { 80 });
    let addrs: Vec<std::net::SocketAddr> = (host_lc.as_str(), port)
        .to_socket_addrs()
        .map_err(|e| format!("failed to resolve peer host '{host_lc}': {e}"))?
        .collect();
    if addrs.is_empty() {
        return Err(format!("peer host '{host_lc}' resolved to no IP addresses"));
    }
    for addr in &addrs {
        if is_blocked_peer_ip(addr.ip(), allow_loopback) {
            return Err(format!(
                "peer host '{host_lc}' resolved to blocked IP address {}",
                addr.ip()
            ));
        }
    }
    Ok((origin, addrs))
}

pub(super) fn sanitize_owner_addr(addr: Option<String>) -> Option<String> {
    addr.and_then(|raw| validate_peer_url(&raw).ok())
}

