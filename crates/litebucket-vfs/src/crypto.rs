//! Client-side AES-256-GCM per-page envelope encryption for LiteBucket LTX1 frames.
//!
//! Each 4 KB SQLite page is individually encrypted and authenticated (`4096 + 28 = 4124` bytes:
//! `12-byte CSPRNG nonce || ciphertext || 16-byte GCM tag`) with authenticated associated data
//! (AAD) binding `(txid, pgno, page_size, is_snapshot)`.
//!
//! Because every encrypted page gets a fresh CSPRNG 96-bit nonce, nonces are NEVER reused even
//! across 412 CAS retries, batched retries, shared keys across databases, clones, or re-chunking.
//! Because encryption operates per page slot, cold boot (2 WAN RTTs) and lazy HTTP Range GETs
//! continue to fetch and decrypt single 4 KB pages (or coalesced sequential runs) without
//! downloading the whole LTX file — while S3/R2 never sees a single plaintext SQLite byte.

use std::sync::Arc;

use aes_gcm::aead::rand_core::RngCore;
use aes_gcm::aead::{Aead, AeadCore, AeadInPlace, KeyInit, OsRng, Payload};
use aes_gcm::{Aes256Gcm, Nonce};
use base64::Engine;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// AES-256-GCM envelope-wrapped Data Encryption Key (DEK) stored in `manifest.json`.
///
/// Enables **1-PUT O(1) master KEK rotation** (`litebucket rekey --envelope`) without rewriting
/// any snapshot chunks or LTX frames, regardless of database size (1 MB or 100 GB).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WrappedDek {
    /// Envelope schema version (currently `1`).
    pub version: u8,
    /// Optional operator-defined KEK identifier or KMS key version label (e.g. `"v2"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kek_id: Option<String>,
    /// Base64-encoded 96-bit CSPRNG AES-GCM nonce.
    pub nonce_b64: String,
    /// Base64-encoded AES-256-GCM ciphertext + 16-byte authentication tag wrapping the 32-byte DEK.
    pub ciphertext_b64: String,
}

pub const AES_GCM_NONCE_LEN: usize = 12;
pub const AES_GCM_TAG_LEN: usize = 16;
/// Total per-page overhead stored in encrypted LTX frames (`12-byte nonce + 16-byte GCM tag`).
pub const AES_GCM_OVERHEAD: usize = AES_GCM_NONCE_LEN + AES_GCM_TAG_LEN;

/// Strict InfoSec tenant identifier validation:
/// - 1..=63 characters
/// - ASCII lowercase alphanumeric, `-`, or `_`, starting with alphanumeric
/// - Rejects path traversal (`..`, `/`, `\`), whitespace, null bytes, and control chars.
pub fn sanitize_tenant_id(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > 63 {
        return Err(format!(
            "invalid tenant_id {:?}: must be 1..=63 characters",
            raw
        ));
    }
    let lowered = trimmed.to_ascii_lowercase();
    let bytes = lowered.as_bytes();
    if !bytes[0].is_ascii_alphanumeric() {
        return Err(format!(
            "invalid tenant_id {:?}: must start with ASCII alphanumeric",
            raw
        ));
    }
    if !bytes
        .iter()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-' || *b == b'_')
    {
        return Err(format!(
            "invalid tenant_id {:?}: only [a-z0-9_-] allowed (no slashes, dots, or spaces)",
            raw
        ));
    }
    Ok(lowered)
}

fn zeroize_bytes(buf: &mut [u8]) {
    for b in buf.iter_mut() {
        // SAFETY: `b` is a valid, aligned mutable reference to a `u8`.
        unsafe { std::ptr::write_volatile(b, 0) };
    }
    std::sync::atomic::compiler_fence(std::sync::atomic::Ordering::SeqCst);
}

/// Pure-Rust HMAC-SHA256 (RFC 2104) using `sha2::Sha256`.
fn hmac_sha256(key: &[u8], data: &[u8]) -> [u8; 32] {
    const BLOCK_SIZE: usize = 64;
    let mut k_block = [0u8; BLOCK_SIZE];
    if key.len() > BLOCK_SIZE {
        let digest = Sha256::digest(key);
        k_block[..32].copy_from_slice(&digest);
    } else {
        k_block[..key.len()].copy_from_slice(key);
    }
    let mut ipad = [0x36u8; BLOCK_SIZE];
    let mut opad = [0x5cu8; BLOCK_SIZE];
    for i in 0..BLOCK_SIZE {
        ipad[i] ^= k_block[i];
        opad[i] ^= k_block[i];
    }
    let mut inner = Sha256::new();
    inner.update(ipad);
    inner.update(data);
    let inner_hash = inner.finalize();

    let mut outer = Sha256::new();
    outer.update(opad);
    outer.update(inner_hash);
    let mut out = [0u8; 32];
    out.copy_from_slice(&outer.finalize());
    zeroize_bytes(&mut k_block);
    zeroize_bytes(&mut ipad);
    zeroize_bytes(&mut opad);
    out
}

/// RFC 5869 HKDF-SHA256 Extract + Expand (32-byte output key material).
fn hkdf_sha256_32(salt: &[u8], ikm: &[u8], info: &[u8]) -> [u8; 32] {
    let mut prk = hmac_sha256(salt, ikm);
    let mut t1_input = Vec::with_capacity(info.len() + 1);
    t1_input.extend_from_slice(info);
    t1_input.push(0x01);
    let out = hmac_sha256(&prk, &t1_input);
    zeroize_bytes(&mut prk);
    zeroize_bytes(&mut t1_input);
    out
}

/// RFC 2898 PBKDF2-HMAC-SHA256 (32-byte derived key, single block `INT(1)`).
fn pbkdf2_hmac_sha256_32(password: &[u8], salt: &[u8], iterations: u32) -> [u8; 32] {
    let mut salt_block = Vec::with_capacity(salt.len() + 4);
    salt_block.extend_from_slice(salt);
    salt_block.extend_from_slice(&1u32.to_be_bytes());
    let mut u = hmac_sha256(password, &salt_block);
    let mut out = u;
    for _ in 1..iterations {
        u = hmac_sha256(password, &u);
        for (o, b) in out.iter_mut().zip(u.iter()) {
            *o ^= *b;
        }
    }
    zeroize_bytes(&mut u);
    out
}

/// 256-bit client-side encryption key for AES-256-GCM page encryption.
/// Caches the pre-expanded `Aes256Gcm` key schedule & GHASH table once per key so per-page
/// encrypt/decrypt avoids redundant cipher initialization!
/// Optionally carries a `previous_cipher` (`LITEBUCKET_PREVIOUS_ENCRYPTION_KEY`) for zero-downtime
/// key rotation: new writes always encrypt with `cipher`, while reads transparently decrypt old
/// chunks/frames encrypted with `previous_cipher` until `litebucket rekey` finishes.
/// Supports RFC 5869 HKDF-SHA256 per-tenant key derivation (`derive_for_tenant`) for cryptographic
/// tenant isolation in database-per-tenant architectures.
#[derive(Clone)]
pub struct EncryptionKey {
    raw_bytes: [u8; 32],
    cipher: Arc<Aes256Gcm>,
    fallback_keys: Vec<([u8; 32], Arc<Aes256Gcm>)>,
}

/// In constant time.
fn same_bytes(a: &[u8; 32], b: &[u8; 32]) -> bool {
    a.iter().zip(b).fold(0, |diff, (a, b)| diff | (a ^ b)) == 0
}

/// What `LITEBUCKET_ENCRYPTION_KEY` and `LITEBUCKET_PREVIOUS_ENCRYPTION_KEY` say, before a passphrase is worked out.
#[derive(Hash)]
pub(crate) struct KeyTexts(pub(crate) [Option<String>; 2]);

impl KeyTexts {
    pub(crate) fn in_env() -> Self {
        let read = |name| std::env::var(name).ok().filter(|text| !text.trim().is_empty());
        Self(["LITEBUCKET_ENCRYPTION_KEY", "LITEBUCKET_PREVIOUS_ENCRYPTION_KEY"].map(read))
    }

    pub(crate) fn key(&self) -> Result<Option<EncryptionKey>, String> {
        let [Some(key), previous] = &self.0 else { return Ok(None) };
        let key = EncryptionKey::parse(key)?;
        Ok(Some(match previous {
            Some(previous) => key.with_previous(EncryptionKey::parse(previous)?),
            None => key,
        }))
    }
}

impl Drop for EncryptionKey {
    fn drop(&mut self) {
        zeroize_bytes(&mut self.raw_bytes);
        for (raw, _) in &mut self.fallback_keys {
            zeroize_bytes(raw);
        }
    }
}

impl std::fmt::Debug for EncryptionKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("EncryptionKey([REDACTED])")
    }
}

/// More than this isn't tried. A few milliseconds' worth, and only if the key doesn't fit.
const MOST_SPELLINGS: usize = 10_000;

/// `name` with up to 64 more slashes, the fewest first. If it has many parts, there are too many ways to spread them, so it
/// ends earlier: after 19 with five parts.
fn other_spellings(name: &str) -> impl Iterator<Item = String> {
    let (slashes, mut so_far) = (name.matches('/').count(), 1);
    let fits = move |more: &usize| {
        so_far = so_far * (slashes + more) / more;
        slashes > 0 && so_far <= MOST_SPELLINGS
    };
    (1..=64).take_while(fits).flat_map(move |more| with_more_slashes(name, more))
}

/// `name` with `more` slashes on top of its own, in every way to spread them.
fn with_more_slashes(name: &str, more: usize) -> Vec<String> {
    let Some((first, rest)) = name.split_once('/') else {
        return if more == 0 { vec![name.into()] } else { Vec::new() };
    };
    let here = |n: usize| with_more_slashes(rest, more - n).into_iter().map(move |rest| format!("{first}{}{rest}", "/".repeat(n + 1)));
    (0..=more).flat_map(here).collect()
}

impl EncryptionKey {
    pub fn from_bytes(bytes: [u8; 32]) -> Self {
        let cipher = Aes256Gcm::new_from_slice(&bytes).expect("32-byte AES-256 key is always valid");
        Self {
            raw_bytes: bytes,
            cipher: Arc::new(cipher),
            fallback_keys: Vec::new(),
        }
    }

    /// Generate a cryptographically random 256-bit Data Encryption Key (DEK) from the OS CSPRNG.
    pub fn generate_random() -> Self {
        let mut raw = [0u8; 32];
        OsRng.fill_bytes(&mut raw);
        let key = Self::from_bytes(raw);
        zeroize_bytes(&mut raw);
        key
    }

    /// Domain-separated local snapshot cache partition. Never store key material.
    pub(crate) fn overlay_cache_scope(&self) -> [u8; 32] {
        hmac_sha256(&self.raw_bytes, b"litebucket/overlay/local-cache/v1")
    }

    /// Constant-time comparison of the primary 256-bit key material.
    pub(crate) fn primary_key_eq(&self, other: &Self) -> bool {
        same_bytes(&self.raw_bytes, &other.raw_bytes)
    }

    /// Whether this key, or a previous one, opens the key that a database is written with: that is the main key itself, or the
    /// database's own one, which the main key has `wrapped`.
    pub(crate) fn opens(&self, written_with: &Self, wrapped: Option<&WrappedDek>, prefix: &str) -> bool {
        match wrapped {
            Some(wrapped) => self.unwrap_dek(wrapped, prefix).is_ok_and(|key| key.primary_key_eq(written_with)),
            None => {
                let previous = self.fallback_keys.iter().any(|(raw, _)| same_bytes(raw, &written_with.raw_bytes));
                self.primary_key_eq(written_with) || previous
            }
        }
    }

    fn dek_aad(prefix: &str) -> Vec<u8> {
        let clean = prefix.trim().trim_matches('/');
        format!("litebucket-dek-v1:{clean}").into_bytes()
    }

    /// Wrap a per-database Data Encryption Key (DEK) with this Key Encryption Key (KEK) using
    /// AES-256-GCM and AAD bound to `prefix` (preventing cross-tenant DEK replay).
    pub fn wrap_dek(
        &self,
        dek: &EncryptionKey,
        prefix: &str,
        kek_id: Option<String>,
    ) -> Result<WrappedDek, String> {
        let nonce = Aes256Gcm::generate_nonce(&mut OsRng);
        let aad = Self::dek_aad(&crate::ops::name_in_bucket(prefix));
        let ct = self
            .cipher
            .encrypt(
                &nonce,
                Payload {
                    msg: &dek.raw_bytes,
                    aad: &aad,
                },
            )
            .map_err(|_| "AES-256-GCM DEK wrap failed".to_string())?;
        Ok(WrappedDek {
            version: 1,
            kek_id: kek_id.filter(|s| !s.trim().is_empty()),
            nonce_b64: base64::engine::general_purpose::STANDARD.encode(nonce.as_slice()),
            ciphertext_b64: base64::engine::general_purpose::STANDARD.encode(ct),
        })
    }

    /// Unwrap a [`WrappedDek`] using this KEK (or any attached `with_previous` rotation fallback),
    /// verifying AAD bound to `prefix`. Fails closed on wrong KEK, wrong prefix, or tampering.
    pub fn unwrap_dek(&self, wrapped: &WrappedDek, prefix: &str) -> Result<EncryptionKey, String> {
        if wrapped.version != 1 {
            return Err(format!(
                "unsupported wrapped DEK envelope version {} (expected 1)",
                wrapped.version
            ));
        }
        let nonce_bytes = base64::engine::general_purpose::STANDARD
            .decode(wrapped.nonce_b64.trim())
            .map_err(|e| format!("invalid wrapped DEK nonce base64: {e}"))?;
        if nonce_bytes.len() != AES_GCM_NONCE_LEN {
            return Err(format!(
                "invalid wrapped DEK nonce length {} (expected {AES_GCM_NONCE_LEN})",
                nonce_bytes.len()
            ));
        }
        let ct = base64::engine::general_purpose::STANDARD
            .decode(wrapped.ciphertext_b64.trim())
            .map_err(|e| format!("invalid wrapped DEK ciphertext base64: {e}"))?;
        let nonce = Nonce::from_slice(&nonce_bytes);
        let try_one = |cipher: &Aes256Gcm, aad: &[u8]| -> Option<EncryptionKey> {
            let mut plain = cipher
                .decrypt(
                    nonce,
                    Payload { msg: &ct, aad },
                )
                .ok()?;
            if plain.len() != 32 {
                zeroize_bytes(&mut plain);
                return None;
            }
            let mut raw = [0u8; 32];
            raw.copy_from_slice(&plain);
            zeroize_bytes(&mut plain);
            let k = EncryptionKey::from_bytes(raw);
            zeroize_bytes(&mut raw);
            Some(k)
        };
        let real = crate::ops::name_in_bucket(prefix);
        // Up to v0.8.1, a key was bound to the name as somebody typed it, such as `x//y`, and nothing in the bucket says how
        // that was. All of these are names of the same database, so trying them lets nobody else in.
        let names = std::iter::once(real.clone()).chain([prefix.to_string()]).chain(other_spellings(real.trim_matches('/')));
        for aad in names.map(|name| Self::dek_aad(&name)) {
            let mut ciphers = std::iter::once(&self.cipher).chain(self.fallback_keys.iter().map(|(_, cipher)| cipher));
            if let Some(key) = ciphers.find_map(|cipher| try_one(cipher, &aad)) {
                return Ok(key);
            }
        }
        Err("DEK unwrap failed: wrong KEK, wrong prefix, or tampered manifest envelope".into())
    }

    /// Attach a previous key (and any legacy fallback keys it carries) for zero-downtime key
    /// rotation (fallback on decrypt only). Preserves ALL existing fallbacks so rotating `pass:`
    /// keys retains both v2 and legacy v1 derivations across old and new passphrases.
    pub fn with_previous(mut self, previous: EncryptionKey) -> Self {
        let mut push_unique = |raw: [u8; 32], cipher: Arc<Aes256Gcm>| {
            if raw != self.raw_bytes && !self.fallback_keys.iter().any(|(b, _)| *b == raw) {
                self.fallback_keys.push((raw, cipher));
            }
        };
        push_unique(previous.raw_bytes, previous.cipher.clone());
        for (fb_raw, fb_cipher) in &previous.fallback_keys {
            push_unique(*fb_raw, fb_cipher.clone());
        }
        self
    }

    pub fn has_previous(&self) -> bool {
        !self.fallback_keys.is_empty()
    }

    /// Derive a cryptographically distinct 256-bit AES-256-GCM key for a specific tenant via
    /// RFC 5869 HKDF-SHA256 (`salt="litebucket-tenant-v1"`, `info="tenant:<id>"`).
    /// All attached rotation/legacy fallback keys are derived for the same tenant as well so
    /// zero-downtime master-key rotation works seamlessly across all tenant databases!
    pub fn derive_for_tenant(&self, tenant_id: &str) -> Result<Self, String> {
        let clean = sanitize_tenant_id(tenant_id)?;
        let info = format!("tenant:{clean}");
        let mut derived = hkdf_sha256_32(b"litebucket-tenant-v1", &self.raw_bytes, info.as_bytes());
        let mut out = Self::from_bytes(derived);
        zeroize_bytes(&mut derived);
        for (prev, _) in &self.fallback_keys {
            let mut prev_derived = hkdf_sha256_32(b"litebucket-tenant-v1", prev, info.as_bytes());
            out = out.with_previous(Self::from_bytes(prev_derived));
            zeroize_bytes(&mut prev_derived);
        }
        Ok(out)
    }

    /// Parse a 32-byte key from:
    /// - 64-char hex string (with optional `0x` or `hex:` prefix),
    /// - standard/URL-safe base64 (44 chars, optional `base64:` prefix), or
    /// - passphrase prefixed with `pass:` (stretched via PBKDF2-HMAC-SHA256, 600,000 iterations).
    pub fn parse(raw: &str) -> Result<Self, String> {
        let s = raw.trim();
        if s.is_empty() {
            return Err("encryption key is empty".into());
        }
        if let Some(pass) = s.strip_prefix("pass:") {
            if pass.trim().is_empty() {
                return Err("encryption passphrase after `pass:` must not be empty".into());
            }
            let mut derived = pbkdf2_hmac_sha256_32(
                pass.as_bytes(),
                b"litebucket-passphrase-v2",
                600_000,
            );
            // Attach legacy v1 passphrase derivation (100k PBKDF2, `litebucket-passphrase-v1`)
            // as a read-only fallback so databases encrypted by litebucket-vfs <= 0.1.16 remain
            // transparently readable across upgrades while all new writes use v2.
            let mut legacy_v1 = pbkdf2_hmac_sha256_32(
                pass.as_bytes(),
                b"litebucket-passphrase-v1",
                100_000,
            );
            let key = Self::from_bytes(derived).with_previous(Self::from_bytes(legacy_v1));
            zeroize_bytes(&mut derived);
            zeroize_bytes(&mut legacy_v1);
            return Ok(key);
        }
        let hex_candidate = s
            .strip_prefix("hex:")
            .or_else(|| s.strip_prefix("0x"))
            .unwrap_or(s);
        if hex_candidate.len() == 64 && hex_candidate.bytes().all(|b| b.is_ascii_hexdigit()) {
            let mut decoded =
                hex::decode(hex_candidate).map_err(|e| format!("invalid hex key: {e}"))?;
            let mut out = [0u8; 32];
            out.copy_from_slice(&decoded);
            zeroize_bytes(&mut decoded);
            let key = Self::from_bytes(out);
            zeroize_bytes(&mut out);
            return Ok(key);
        }
        let b64_candidate = s.strip_prefix("base64:").unwrap_or(s);
        if let Ok(mut decoded) = base64::engine::general_purpose::STANDARD
            .decode(b64_candidate)
            .or_else(|_| base64::engine::general_purpose::URL_SAFE.decode(b64_candidate))
            .or_else(|_| base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(b64_candidate))
            .or_else(|_| base64::engine::general_purpose::STANDARD_NO_PAD.decode(b64_candidate))
            && decoded.len() == 32
        {
            let mut out = [0u8; 32];
            out.copy_from_slice(&decoded);
            zeroize_bytes(&mut decoded);
            let key = Self::from_bytes(out);
            zeroize_bytes(&mut out);
            return Ok(key);
        }
        Err("LITEBUCKET_ENCRYPTION_KEY must be 64-char hex, 32-byte base64, or `pass:<secret>`".into())
    }

    /// Load optional encryption key from `LITEBUCKET_ENCRYPTION_KEY`, automatically attaching
    /// `LITEBUCKET_PREVIOUS_ENCRYPTION_KEY` if set for zero-downtime key rotation.
    pub fn from_env() -> Result<Option<Self>, String> {
        KeyTexts::in_env().key()
    }

    fn build_aad(
        min_txid: u64,
        max_txid: u64,
        pgno: u32,
        page_size: u32,
        is_snapshot: bool,
    ) -> [u8; 29] {
        let mut aad = [0u8; 29];
        aad[0..4].copy_from_slice(b"LTX2");
        aad[4..12].copy_from_slice(&min_txid.to_be_bytes());
        aad[12..20].copy_from_slice(&max_txid.to_be_bytes());
        aad[20..24].copy_from_slice(&pgno.to_be_bytes());
        aad[24..28].copy_from_slice(&page_size.to_be_bytes());
        aad[28] = u8::from(is_snapshot);
        aad
    }

    /// Legacy 17-byte AAD used by `litebucket-vfs <= 0.1.16` (read-only fallback on decrypt so
    /// existing encrypted S3/R2 databases upgrade seamlessly with zero downtime).
    fn build_legacy_v1_aad(txid: u64, pgno: u32, page_size: u32, is_snapshot: bool) -> [u8; 17] {
        let mut aad = [0u8; 17];
        aad[0..8].copy_from_slice(&txid.to_be_bytes());
        aad[8..12].copy_from_slice(&pgno.to_be_bytes());
        aad[12..16].copy_from_slice(&page_size.to_be_bytes());
        aad[16] = u8::from(is_snapshot);
        aad
    }

    pub fn encrypt_page(
        &self,
        min_txid: u64,
        max_txid: u64,
        pgno: u32,
        is_snapshot: bool,
        plaintext: &[u8],
    ) -> Result<Vec<u8>, String> {
        let mut out = Vec::with_capacity(plaintext.len() + AES_GCM_OVERHEAD);
        self.encrypt_page_into(min_txid, max_txid, pgno, is_snapshot, plaintext, &mut out)?;
        Ok(out)
    }

    /// Zero-allocation in-place page encryption directly onto the tail of `out`.
    /// Format appended: `nonce[12] || ciphertext[plaintext.len()] || tag[16]`.
    pub fn encrypt_page_into(
        &self,
        min_txid: u64,
        max_txid: u64,
        pgno: u32,
        is_snapshot: bool,
        plaintext: &[u8],
        out: &mut Vec<u8>,
    ) -> Result<(), String> {
        let aad = Self::build_aad(min_txid, max_txid, pgno, plaintext.len() as u32, is_snapshot);
        let nonce = Aes256Gcm::generate_nonce(&mut OsRng);
        out.extend_from_slice(nonce.as_slice());
        let start = out.len();
        out.extend_from_slice(plaintext);
        let tag = self
            .cipher
            .encrypt_in_place_detached(&nonce, &aad, &mut out[start..])
            .map_err(|_| "AES-256-GCM page encryption failed".to_string())?;
        out.extend_from_slice(tag.as_slice());
        Ok(())
    }

    pub fn decrypt_page(
        &self,
        min_txid: u64,
        max_txid: u64,
        pgno: u32,
        page_size: u32,
        is_snapshot: bool,
        ciphertext_with_nonce_and_tag: &[u8],
    ) -> Result<Vec<u8>, String> {
        let expected_len = (page_size as usize) + AES_GCM_OVERHEAD;
        if ciphertext_with_nonce_and_tag.len() != expected_len {
            return Err(format!(
                "AES-256-GCM page length mismatch (txid={min_txid}..={max_txid}, pgno={pgno}): expected {expected_len}, got {}",
                ciphertext_with_nonce_and_tag.len()
            ));
        }
        let aad = Self::build_aad(min_txid, max_txid, pgno, page_size, is_snapshot);
        let nonce = Nonce::from_slice(&ciphertext_with_nonce_and_tag[..AES_GCM_NONCE_LEN]);
        let msg = &ciphertext_with_nonce_and_tag[AES_GCM_NONCE_LEN..];
        let payload = Payload { msg, aad: &aad };
        if let Ok(pt) = self.cipher.decrypt(nonce, payload) {
            return Ok(pt);
        }
        for (_, prev) in &self.fallback_keys {
            if let Ok(pt) = prev.decrypt(nonce, Payload { msg, aad: &aad }) {
                return Ok(pt);
            }
        }
        // Backward-compatible read fallback for pages encrypted by `litebucket-vfs <= 0.1.16`
        // (17-byte v1 AAD). New writes/compactions always use LTX2 AAD; AES-256-GCM's 128-bit
        // authentication tag prevents forgery or downgrade.
        let v1_aad = Self::build_legacy_v1_aad(max_txid, pgno, page_size, is_snapshot);
        if let Ok(pt) = self.cipher.decrypt(nonce, Payload { msg, aad: &v1_aad }) {
            return Ok(pt);
        }
        for (_, prev) in &self.fallback_keys {
            if let Ok(pt) = prev.decrypt(nonce, Payload { msg, aad: &v1_aad }) {
                return Ok(pt);
            }
        }
        Err(format!(
            "AES-256-GCM page decryption/authentication failed (txid={min_txid}..={max_txid}, pgno={pgno}) — wrong key or tampered object"
        ))
    }

    /// Encrypt arbitrary bytes with AES-256-GCM bound to caller-supplied AAD (used by the L2
    /// on-disk page cache so plaintext SQLite pages never touch disk when encryption is enabled).
    pub(crate) fn encrypt_aead(&self, aad: &[u8], plaintext: &[u8]) -> Result<Vec<u8>, String> {
        let mut out = Vec::with_capacity(plaintext.len() + AES_GCM_OVERHEAD);
        let nonce = Aes256Gcm::generate_nonce(&mut OsRng);
        out.extend_from_slice(nonce.as_slice());
        let start = out.len();
        out.extend_from_slice(plaintext);
        let tag = self
            .cipher
            .encrypt_in_place_detached(&nonce, aad, &mut out[start..])
            .map_err(|_| "AES-256-GCM encryption failed".to_string())?;
        out.extend_from_slice(tag.as_slice());
        Ok(out)
    }

    /// Decrypt and authenticate bytes produced by [`Self::encrypt_aead`].
    pub(crate) fn decrypt_aead(
        &self,
        aad: &[u8],
        ciphertext_with_nonce_and_tag: &[u8],
    ) -> Result<Vec<u8>, String> {
        if ciphertext_with_nonce_and_tag.len() < AES_GCM_OVERHEAD {
            return Err("AES-256-GCM ciphertext too short".into());
        }
        let nonce = Nonce::from_slice(&ciphertext_with_nonce_and_tag[..AES_GCM_NONCE_LEN]);
        let msg = &ciphertext_with_nonce_and_tag[AES_GCM_NONCE_LEN..];
        let payload = Payload { msg, aad };
        if let Ok(pt) = self.cipher.decrypt(nonce, payload) {
            return Ok(pt);
        }
        for (_, prev) in &self.fallback_keys {
            if let Ok(pt) = prev.decrypt(nonce, Payload { msg, aad }) {
                return Ok(pt);
            }
        }
        Err("AES-256-GCM authentication failed".into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_and_tamper_detection() {
        let key = EncryptionKey::parse(
            "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
        )
        .unwrap();
        let plain = vec![0x42u8; 4096];
        let mut ct = key.encrypt_page(7, 7, 1, false, &plain).unwrap();
        let ct2 = key.encrypt_page(7, 7, 1, false, &plain).unwrap();
        assert_eq!(ct.len(), 4096 + AES_GCM_OVERHEAD);
        assert_ne!(&ct[AES_GCM_NONCE_LEN..AES_GCM_NONCE_LEN + 4096], &plain[..]);
        // Random CSPRNG nonce: encrypting identical (txid, pgno, plaintext) twice produces distinct nonces & ciphertexts!
        assert_ne!(&ct[..AES_GCM_NONCE_LEN], &ct2[..AES_GCM_NONCE_LEN]);
        assert_ne!(ct, ct2);
        assert_eq!(key.decrypt_page(7, 7, 1, 4096, false, &ct2).unwrap(), plain);

        let dec = key.decrypt_page(7, 7, 1, 4096, false, &ct).unwrap();
        assert_eq!(dec, plain);

        // Wrong page number / min_txid / max_txid / snapshot flag must fail AAD authentication
        assert!(key.decrypt_page(7, 7, 2, 4096, false, &ct).is_err());
        assert!(key.decrypt_page(2, 7, 1, 4096, false, &ct).is_err()); // blocks L0 <-> L1/L2 transplant!
        assert!(key.decrypt_page(7, 8, 1, 4096, false, &ct).is_err());
        assert!(key.decrypt_page(7, 7, 1, 4096, true, &ct).is_err());

        // Wrong key must fail
        let bad = EncryptionKey::parse("pass:wrong-secret").unwrap();
        assert!(bad.decrypt_page(7, 7, 1, 4096, false, &ct).is_err());

        // Single-bit ciphertext tamper must fail
        ct[123] ^= 0x01;
        assert!(key.decrypt_page(7, 7, 1, 4096, false, &ct).is_err());
    }

    /// Whoever reads a page can have another processor than whoever wrote it, with an AES of its own or without. So each has to do the same as OpenSSL, both ways.
    #[test]
    fn every_processor_encrypts_like_openssl() {
        // Made with node 20.19.6, which has OpenSSL 3.0.17 in it. 160 bytes, as the processor takes 8 blocks at once, and what's left one by one:
        // node -e 'const e = crypto.createCipheriv("aes-256-gcm", "0123456789abcdef".repeat(2), Buffer.alloc(12, 7)); e.setAAD(Buffer.from("page"));
        //     console.log(Buffer.concat([e.update(Buffer.from([...Array(160).keys()])), e.final(), e.getAuthTag()]).toString("hex"))'
        let hex = "b483f5040b97422445c5279dba7e4062af98ff26c2852c5ec04dee08d11a3f4b48579e5a5d19e9434e5f61cd275cf0b896fbaaa5fab48fc3bcfd48f8c6f952fa\
                   9e72f96ad7aad3101deb537e03dfbb39e7162b7292aaaba73baa44e01c9f7a16fbc6181b7c3d464f992cb0bb23d977754d38f0b2888bf86b5e96e16d7540b439\
                   310be62f87029b7f22f77bf4066ef93ba8ddc96bae7238bc8dcb5c68e3ea53890937c389ea3684e7783e44ebdb0257ff";
        let theirs: Vec<u8> = (0..hex.len()).step_by(2).map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap()).collect();
        let (key, nonce, plain) = (EncryptionKey::from_bytes(*b"0123456789abcdef0123456789abcdef"), [7; 12], (0..160).collect::<Vec<u8>>());
        let mut ours = plain.clone();
        let tag = key.cipher.encrypt_in_place_detached(Nonce::from_slice(&nonce), b"page", &mut ours).unwrap();
        ours.extend_from_slice(&tag);
        assert_eq!(ours, theirs);
        assert_eq!(key.decrypt_aead(b"page", &[&nonce[..], &theirs].concat()).unwrap(), plain);
    }

    #[test]
    fn per_tenant_hkdf_key_isolation_and_rotation() {
        let master_v1 = EncryptionKey::parse(
            "1111111111111111111111111111111111111111111111111111111111111111",
        )
        .unwrap();
        let master_v2 = EncryptionKey::parse(
            "2222222222222222222222222222222222222222222222222222222222222222",
        )
        .unwrap();

        let acme_v1 = master_v1.derive_for_tenant("acme").unwrap();
        let globex_v1 = master_v1.derive_for_tenant("globex").unwrap();

        let plain = vec![0x7au8; 4096];
        let ct_acme = acme_v1.encrypt_page(1, 1, 1, false, &plain).unwrap();

        // Tenant acme decrypts its own page
        assert_eq!(acme_v1.decrypt_page(1, 1, 1, 4096, false, &ct_acme).unwrap(), plain);
        // Tenant globex AND raw master key CANNOT decrypt tenant acme's ciphertext!
        assert!(globex_v1.decrypt_page(1, 1, 1, 4096, false, &ct_acme).is_err());
        assert!(master_v1.decrypt_page(1, 1, 1, 4096, false, &ct_acme).is_err());

        // Zero-downtime master rotation derives BOTH v2 and previous v1 per tenant!
        let dual_master = master_v2.clone().with_previous(master_v1);
        let acme_dual = dual_master.derive_for_tenant("acme").unwrap();
        assert_eq!(acme_dual.decrypt_page(1, 1, 1, 4096, false, &ct_acme).unwrap(), plain);

        // Strict tenant-ID sanitization blocks path traversal & weird chars
        assert_eq!(sanitize_tenant_id("Acme_01-beta").unwrap(), "acme_01-beta");
        assert!(sanitize_tenant_id("../other").is_err());
        assert!(sanitize_tenant_id("acme/prod").is_err());
        assert!(sanitize_tenant_id("").is_err());
        assert!(sanitize_tenant_id("-leading-dash").is_err());
    }

    #[test]
    fn parse_supports_padded_url_safe_base64_and_rejects_empty_passphrase() {
        // Key bytes that produce `-`, `_`, and trailing `=` under URL_SAFE base64
        let raw = [
            0xfb, 0xff, 0xfe, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b,
            0x0c, 0x0d, 0x0e, 0x0f, 0x10, 0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18, 0x19,
            0x1a, 0x1b, 0x1c, 0x1d,
        ];
        let url_safe_padded = base64::engine::general_purpose::URL_SAFE.encode(raw);
        assert!(url_safe_padded.contains('-') || url_safe_padded.contains('_'));
        assert!(url_safe_padded.ends_with('='));

        let parsed = EncryptionKey::parse(&url_safe_padded)
            .expect("padded URL_SAFE base64 key must parse");
        let parsed_prefixed = EncryptionKey::parse(&format!("base64:{url_safe_padded}"))
            .expect("base64:-prefixed padded URL_SAFE key must parse");
        let plain = vec![0x55u8; 4096];
        let ct = parsed.encrypt_page(1, 1, 1, false, &plain).unwrap();
        assert_eq!(
            parsed_prefixed.decrypt_page(1, 1, 1, 4096, false, &ct).unwrap(),
            plain
        );

        // Empty passphrase must be rejected
        assert!(EncryptionKey::parse("pass:").is_err());
        assert!(EncryptionKey::parse("pass:   ").is_err());
        assert!(EncryptionKey::parse("  pass:\t\n ").is_err());
    }

    #[test]
    fn decrypts_legacy_v1_aad_pages_for_zero_downtime_upgrade() {
        let key = EncryptionKey::parse(
            "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
        )
        .unwrap();
        let plain = vec![0x55u8; 4096];
        let v1_aad = EncryptionKey::build_legacy_v1_aad(28853, 1, 4096, true);
        let nonce = Aes256Gcm::generate_nonce(&mut OsRng);
        let mut legacy_ct = Vec::with_capacity(plain.len() + AES_GCM_OVERHEAD);
        legacy_ct.extend_from_slice(nonce.as_slice());
        let start = legacy_ct.len();
        legacy_ct.extend_from_slice(&plain);
        let tag = key
            .cipher
            .encrypt_in_place_detached(&nonce, &v1_aad, &mut legacy_ct[start..])
            .unwrap();
        legacy_ct.extend_from_slice(tag.as_slice());

        // Decryption transparently reads legacy v1 AAD pages from pre-0.1.17 databases.
        let dec = key.decrypt_page(1, 28853, 1, 4096, true, &legacy_ct).unwrap();
        assert_eq!(dec, plain);

        // Tampered metadata or wrong key STILL fails authentication!
        assert!(key.decrypt_page(1, 28853, 2, 4096, true, &legacy_ct).is_err());
        assert!(key.decrypt_page(1, 28854, 1, 4096, true, &legacy_ct).is_err());
        assert!(key.decrypt_page(1, 28853, 1, 4096, false, &legacy_ct).is_err());
        let wrong_key = EncryptionKey::parse(
            "fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210",
        )
        .unwrap();
        assert!(wrong_key.decrypt_page(1, 28853, 1, 4096, true, &legacy_ct).is_err());
    }

    #[test]
    fn med1_passphrase_rotation_preserves_legacy_v1_and_multi_tenant_fallbacks() {
        // Simulate a legacy pre-0.1.17 `pass:old-secret` (100k PBKDF2 v1) page AND a v2 `pass:old-secret` page
        let legacy_old_raw = pbkdf2_hmac_sha256_32(b"old-secret", b"litebucket-passphrase-v1", 100_000);
        let legacy_old_key = EncryptionKey::from_bytes(legacy_old_raw);
        let old_key = EncryptionKey::parse("pass:old-secret").unwrap();
        let new_key = EncryptionKey::parse("pass:new-secret").unwrap();

        let plain_legacy = vec![0x11u8; 4096];
        let plain_old_v2 = vec![0x22u8; 4096];
        let ct_legacy = legacy_old_key.encrypt_page(1, 1, 1, false, &plain_legacy).unwrap();
        let ct_old_v2 = old_key.encrypt_page(2, 2, 1, false, &plain_old_v2).unwrap();

        // Rotating `pass:new-secret` with `pass:old-secret` MUST retain v1(new), v2(old), AND v1(old)!
        let rotated = new_key.with_previous(old_key);
        assert!(rotated.has_previous());
        assert_eq!(rotated.decrypt_page(1, 1, 1, 4096, false, &ct_legacy).unwrap(), plain_legacy);
        assert_eq!(rotated.decrypt_page(2, 2, 1, 4096, false, &ct_old_v2).unwrap(), plain_old_v2);

        // Tenant derivation must also preserve ALL fallback keys!
        let legacy_tenant = legacy_old_key.derive_for_tenant("acme").unwrap();
        let ct_tenant_legacy = legacy_tenant.encrypt_page(3, 3, 1, false, &plain_legacy).unwrap();
        let rotated_tenant = rotated.derive_for_tenant("acme").unwrap();
        assert_eq!(
            rotated_tenant
                .decrypt_page(3, 3, 1, 4096, false, &ct_tenant_legacy)
                .unwrap(),
            plain_legacy
        );
    }

    #[test]
    fn envelope_wrap_unwrap_binds_prefix_and_supports_kek_rotation() {
        let kek_v1 = EncryptionKey::from_bytes([0x11; 32]);
        let kek_v2 = EncryptionKey::from_bytes([0x22; 32]);
        let wrong_kek = EncryptionKey::from_bytes([0x33; 32]);
        let dek = EncryptionKey::generate_random();

        let wrapped = kek_v1
            .wrap_dek(&dek, "tenants/acme/main", Some("kek-v1".into()))
            .unwrap();
        assert_eq!(wrapped.version, 1);
        assert_eq!(wrapped.kek_id.as_deref(), Some("kek-v1"));

        // Unwrap succeeds with exact KEK + prefix and yields identical page encryption key
        let unwrapped = kek_v1.unwrap_dek(&wrapped, "tenants/acme/main/").unwrap();
        let page = vec![0xABu8; 4096];
        let ct = dek.encrypt_page(1, 1, 1, false, &page).unwrap();
        assert_eq!(unwrapped.decrypt_page(1, 1, 1, 4096, false, &ct).unwrap(), page);

        // Cross-tenant prefix replay MUST fail closed!
        assert!(kek_v1.unwrap_dek(&wrapped, "tenants/evil/main").is_err());
        // Wrong KEK MUST fail closed!
        assert!(wrong_kek.unwrap_dek(&wrapped, "tenants/acme/main").is_err());

        // Fallback KEK works for zero-downtime rollout
        let kek_v2_with_fallback = kek_v2.clone().with_previous(kek_v1.clone());
        let unwrapped_fb = kek_v2_with_fallback
            .unwrap_dek(&wrapped, "tenants/acme/main")
            .unwrap();
        assert_eq!(unwrapped_fb.decrypt_page(1, 1, 1, 4096, false, &ct).unwrap(), page);

        // Re-wrap under KEK v2 -> old KEK v1 fails, new KEK v2 succeeds!
        let wrapped_v2 = kek_v2
            .wrap_dek(&unwrapped_fb, "tenants/acme/main", Some("kek-v2".into()))
            .unwrap();
        assert!(kek_v1.unwrap_dek(&wrapped_v2, "tenants/acme/main").is_err());
        let unwrapped_v2 = kek_v2.unwrap_dek(&wrapped_v2, "tenants/acme/main").unwrap();
        assert_eq!(unwrapped_v2.decrypt_page(1, 1, 1, 4096, false, &ct).unwrap(), page);
    }

    /// Up to v0.8.1, a key was bound to the name as somebody typed it.
    #[test]
    fn a_key_opens_under_every_spelling_of_its_database() {
        let kek = EncryptionKey::from_bytes([0x11; 32]);
        let next = EncryptionKey::from_bytes([0x22; 32]).with_previous(kek.clone());
        let dek = EncryptionKey::generate_random();
        // As v0.8.1 did it.
        let sealed_for = |name: &str| {
            let nonce = Aes256Gcm::generate_nonce(&mut OsRng);
            let aad = format!("litebucket-dek-v1:{}", name.trim_matches('/'));
            let sealed = kek.cipher.encrypt(&nonce, Payload { msg: &dek.raw_bytes, aad: aad.as_bytes() }).unwrap();
            let b64 = |bytes: &[u8]| base64::engine::general_purpose::STANDARD.encode(bytes);
            WrappedDek { version: 1, kek_id: None, nonce_b64: b64(&nonce), ciphertext_b64: b64(&sealed) }
        };
        let spellings = ["x/y/z", "x//y/z", "x/y//z", "/x//y//z/", "x///y/z", "x/////y/z", "x//////y/z", "x///////////y////////////z"];
        for made in spellings {
            for (what, wrapped) in [("old", sealed_for(made)), ("new", kek.wrap_dek(&dek, made, None).unwrap())] {
                for opened in spellings {
                    for key in [&kek, &next] {
                        assert_eq!(key.unwrap_dek(&wrapped, opened).unwrap().raw_bytes, dek.raw_bytes, "{what}, {made}, {opened}");
                    }
                }
                let v081 = |name: &str| {
                    let b64 = |text: &str| base64::engine::general_purpose::STANDARD.decode(text).unwrap();
                    let aad = format!("litebucket-dek-v1:{name}");
                    let payload = Payload { msg: &b64(&wrapped.ciphertext_b64), aad: aad.as_bytes() };
                    kek.cipher.decrypt(Nonce::from_slice(&b64(&wrapped.nonce_b64)), payload).is_ok()
                };
                assert_eq!(v081("x/y/z"), what == "new" || made == "x/y/z", "{what}, {made}: v0.8.1 can open it under the bucket's name");
                for other in ["x/y", "x/z/y", "xy/z", "x/yz", "x/y/z/z", "x//y/zz"] {
                    assert!(kek.unwrap_dek(&wrapped, other).is_err(), "{what}, {made}, {other}");
                }
            }
        }
        let many = "/".repeat(65);
        for (made, real) in [(format!("a{many}b"), "a/b"), ("a//b//c//d//e//f///g".into(), "a/b/c/d/e/f/g")] {
            assert_eq!(kek.unwrap_dek(&sealed_for(&made), real).unwrap().raw_bytes, dek.raw_bytes, "{made}");
        }
        assert_eq!(with_more_slashes("a/b/c", 1), ["a/b//c", "a//b/c"]);
        assert_eq!(with_more_slashes("a", 1), Vec::<String>::new());
        let most = |name: &str| other_spellings(name).map(|other| other.len() - name.len()).max();
        assert_eq!([most("a"), most("a/b"), most("a/b/c"), most("a/b/c/d/e"), most(&["a"; 400].join("/"))], [None, Some(64), Some(64), Some(19), Some(1)]);
        assert!(["a/b/c", "a/b/c/d/e", "a/b/c/d/e/f/g/h/i"].iter().all(|name| other_spellings(name).count() < MOST_SPELLINGS));
    }
}
