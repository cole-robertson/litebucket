use std::collections::BTreeMap;

use crc::{CRC_64_XZ, Crc};
use thiserror::Error;

use crate::crypto::{AES_GCM_OVERHEAD, EncryptionKey};

pub const LTX_MAGIC: &[u8; 4] = b"LTX1";
pub const LTX_HEADER_SIZE: usize = 64;
pub const LTX_FLAG_SNAPSHOT: u32 = 1 << 0;
pub const LTX_FLAG_INCREMENTAL: u32 = 1 << 1;
pub const LTX_FLAG_ENCRYPTED: u32 = 1 << 2;
/// Marks an atomic chunked-commit LTX frame (used for huge transactions > 16 MB, streaming pushes,
/// and large in-place restores): `page_count` holds the byte length of the embedded JSON
/// `SnapshotManifest` directly after the 64-byte header (protected by `payload_crc64`).
pub const LTX_FLAG_CHUNK_COMMIT: u32 = 1 << 3;

const CRC64: Crc<u64> = Crc::<u64>::new(&CRC_64_XZ);

#[derive(Debug, Error)]
pub enum LtxError {
    #[error("ltx buffer too short: expected at least {expected}, got {actual}")]
    TooShort { expected: usize, actual: usize },
    #[error("invalid ltx magic")]
    BadMagic,
    #[error("ltx header checksum mismatch (expected {expected:#x}, got {actual:#x})")]
    HeaderChecksum { expected: u64, actual: u64 },
    #[error("ltx payload checksum mismatch (expected {expected:#x}, got {actual:#x})")]
    PayloadChecksum { expected: u64, actual: u64 },
    #[error("page {pgno} has invalid length {len}, expected {page_size}")]
    BadPageSize { pgno: u32, len: usize, page_size: u32 },
    #[error("crypto error: {0}")]
    Crypto(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LtxHeader {
    pub flags: u32,
    pub page_size: u32,
    pub commit_pages: u32,
    pub min_txid: u64,
    pub max_txid: u64,
    pub timestamp_ms: i64,
    pub page_count: u32,
    pub payload_crc64: u64,
}

impl LtxHeader {
    pub fn is_snapshot(&self) -> bool {
        (self.flags & LTX_FLAG_SNAPSHOT) != 0
    }

    pub fn is_encrypted(&self) -> bool {
        (self.flags & LTX_FLAG_ENCRYPTED) != 0
    }

    pub fn is_chunk_commit(&self) -> bool {
        (self.flags & LTX_FLAG_CHUNK_COMMIT) != 0
    }

    /// Bytes stored on S3 per page slot (`page_size` plain, `page_size + 16` AES-256-GCM).
    pub fn stored_page_size(&self) -> usize {
        if self.is_encrypted() {
            (self.page_size as usize) + AES_GCM_OVERHEAD
        } else {
            self.page_size as usize
        }
    }

    pub fn index_byte_len(&self) -> usize {
        if self.is_chunk_commit() {
            0
        } else {
            (self.page_count as usize) * 4
        }
    }

    pub fn data_start_offset(&self) -> u64 {
        (LTX_HEADER_SIZE + self.index_byte_len()) as u64
    }

    /// Validate a SQLite page size: power of 2 in `512..=65536`.
    pub fn is_valid_page_size(page_size: u32) -> bool {
        (512..=65_536).contains(&page_size) && page_size.is_power_of_two()
    }

    /// Exact byte range `[start, end_inclusive]` of the `slot`-th page in this LTX object.
    pub fn page_byte_range(&self, slot: usize) -> (u64, u64) {
        let sp = self.stored_page_size() as u64;
        let start = self
            .data_start_offset()
            .saturating_add((slot as u64).saturating_mul(sp));
        let end = start.saturating_add(sp.saturating_sub(1));
        (start, end)
    }

    pub fn encode(&self) -> [u8; LTX_HEADER_SIZE] {
        let mut buf = [0u8; LTX_HEADER_SIZE];
        buf[0..4].copy_from_slice(LTX_MAGIC);
        buf[4..8].copy_from_slice(&self.flags.to_be_bytes());
        buf[8..12].copy_from_slice(&self.page_size.to_be_bytes());
        buf[12..16].copy_from_slice(&self.commit_pages.to_be_bytes());
        buf[16..24].copy_from_slice(&self.min_txid.to_be_bytes());
        buf[24..32].copy_from_slice(&self.max_txid.to_be_bytes());
        buf[32..40].copy_from_slice(&self.timestamp_ms.to_be_bytes());
        buf[40..44].copy_from_slice(&self.page_count.to_be_bytes());
        // 44..48 reserved zero
        buf[48..56].copy_from_slice(&self.payload_crc64.to_be_bytes());
        let hdr_crc = CRC64.checksum(&buf[0..56]);
        buf[56..64].copy_from_slice(&hdr_crc.to_be_bytes());
        buf
    }

    pub fn decode(buf: &[u8]) -> Result<Self, LtxError> {
        if buf.len() < LTX_HEADER_SIZE {
            return Err(LtxError::TooShort {
                expected: LTX_HEADER_SIZE,
                actual: buf.len(),
            });
        }
        if &buf[0..4] != LTX_MAGIC {
            return Err(LtxError::BadMagic);
        }
        let expected_crc = u64::from_be_bytes(buf[56..64].try_into().unwrap());
        let actual_crc = CRC64.checksum(&buf[0..56]);
        if expected_crc != actual_crc {
            return Err(LtxError::HeaderChecksum {
                expected: expected_crc,
                actual: actual_crc,
            });
        }
        let hdr = Self {
            flags: u32::from_be_bytes(buf[4..8].try_into().unwrap()),
            page_size: u32::from_be_bytes(buf[8..12].try_into().unwrap()),
            commit_pages: u32::from_be_bytes(buf[12..16].try_into().unwrap()),
            min_txid: u64::from_be_bytes(buf[16..24].try_into().unwrap()),
            max_txid: u64::from_be_bytes(buf[24..32].try_into().unwrap()),
            timestamp_ms: i64::from_be_bytes(buf[32..40].try_into().unwrap()),
            page_count: u32::from_be_bytes(buf[40..44].try_into().unwrap()),
            payload_crc64: u64::from_be_bytes(buf[48..56].try_into().unwrap()),
        };
        if !Self::is_valid_page_size(hdr.page_size) {
            return Err(LtxError::BadPageSize {
                pgno: 0,
                len: hdr.page_size as usize,
                page_size: 4096,
            });
        }
        if hdr.min_txid > hdr.max_txid {
            return Err(LtxError::BadMagic);
        }
        Ok(hdr)
    }
}

/// Encode an LTX file (header + sorted 4-byte page index + contiguous page payloads).
/// Placing the compact page index directly after the 64-byte header lets cold nodes index
/// an entire multi-MB database in a single tiny HTTP Range GET without downloading any pages.
pub fn encode_ltx(
    flags: u32,
    page_size: u32,
    commit_pages: u32,
    min_txid: u64,
    max_txid: u64,
    timestamp_ms: i64,
    pages: &BTreeMap<u32, Vec<u8>>,
) -> Result<Vec<u8>, LtxError> {
    encode_ltx_with_key(
        flags,
        page_size,
        commit_pages,
        min_txid,
        max_txid,
        timestamp_ms,
        pages,
        None,
    )
}

/// Encode an LTX1 file, optionally encrypting every page slot individually with AES-256-GCM
/// (`LTX_FLAG_ENCRYPTED`) so lazy HTTP Range GETs work at full speed without decrypting the file.
#[allow(clippy::too_many_arguments)]
pub fn encode_ltx_with_key(
    flags: u32,
    page_size: u32,
    commit_pages: u32,
    min_txid: u64,
    max_txid: u64,
    timestamp_ms: i64,
    pages: &BTreeMap<u32, Vec<u8>>,
    key: Option<&EncryptionKey>,
) -> Result<Vec<u8>, LtxError> {
    let actual_flags = if key.is_some() {
        flags | LTX_FLAG_ENCRYPTED
    } else {
        flags & !LTX_FLAG_ENCRYPTED
    };
    let is_snapshot = (actual_flags & LTX_FLAG_SNAPSHOT) != 0;
    let stored_ps = if key.is_some() {
        (page_size as usize) + AES_GCM_OVERHEAD
    } else {
        page_size as usize
    };
    let page_count = pages.len() as u32;
    let index_len = (page_count as usize) * 4;
    let payload_len = (page_count as usize) * stored_ps;
    let mut out = Vec::with_capacity(LTX_HEADER_SIZE + index_len + payload_len);
    out.resize(LTX_HEADER_SIZE, 0);

    for (&pgno, data) in pages {
        if data.len() != page_size as usize {
            return Err(LtxError::BadPageSize {
                pgno,
                len: data.len(),
                page_size,
            });
        }
        out.extend_from_slice(&pgno.to_be_bytes());
    }
    for (&pgno, data) in pages {
        if let Some(k) = key {
            k.encrypt_page_into(min_txid, max_txid, pgno, is_snapshot, data, &mut out)
                .map_err(LtxError::Crypto)?;
        } else {
            out.extend_from_slice(data);
        }
    }

    let payload_crc64 = CRC64.checksum(&out[LTX_HEADER_SIZE..]);
    let hdr = LtxHeader {
        flags: actual_flags,
        page_size,
        commit_pages,
        min_txid,
        max_txid,
        timestamp_ms,
        page_count,
        payload_crc64,
    };
    out[0..LTX_HEADER_SIZE].copy_from_slice(&hdr.encode());
    Ok(out)
}

/// Encode one frame by pulling its pages from `read_page` one at a time, so a large transaction
/// that spilled to disk never has all its pages and the encoded body in RAM together.
/// `pgnos` must be sorted. The bytes are exactly those of [`encode_ltx_with_key`].
#[allow(clippy::too_many_arguments)]
pub fn encode_ltx_from_reader<E: From<LtxError>>(
    flags: u32,
    page_size: u32,
    commit_pages: u32,
    txid: u64,
    timestamp_ms: i64,
    pgnos: &[u32],
    key: Option<&EncryptionKey>,
    mut read_page: impl FnMut(u32) -> Result<Vec<u8>, E>,
) -> Result<Vec<u8>, E> {
    let mut hdr = LtxHeader {
        flags: if key.is_some() {
            flags | LTX_FLAG_ENCRYPTED
        } else {
            flags & !LTX_FLAG_ENCRYPTED
        },
        page_size,
        commit_pages,
        min_txid: txid,
        max_txid: txid,
        timestamp_ms,
        page_count: pgnos.len() as u32,
        payload_crc64: 0,
    };
    let total = hdr.data_start_offset() as usize + pgnos.len() * hdr.stored_page_size();
    let mut out = Vec::with_capacity(total);
    out.resize(LTX_HEADER_SIZE, 0);
    for pgno in pgnos {
        out.extend_from_slice(&pgno.to_be_bytes());
    }
    for &pgno in pgnos {
        let page = read_page(pgno)?;
        if page.len() != page_size as usize {
            return Err(LtxError::BadPageSize {
                pgno,
                len: page.len(),
                page_size,
            }
            .into());
        }
        if let Some(k) = key {
            k.encrypt_page_into(txid, txid, pgno, hdr.is_snapshot(), &page, &mut out)
                .map_err(LtxError::Crypto)?;
        } else {
            out.extend_from_slice(&page);
        }
    }
    hdr.payload_crc64 = CRC64.checksum(&out[LTX_HEADER_SIZE..]);
    out[..LTX_HEADER_SIZE].copy_from_slice(&hdr.encode());
    Ok(out)
}

/// Encode a dense/chunked slice of `(pgno, page_bytes)` pairs (must be sorted by `pgno`)
/// without needing an intermediate `BTreeMap`.
#[allow(clippy::too_many_arguments)]
pub fn encode_ltx_entries_with_key(
    flags: u32,
    page_size: u32,
    commit_pages: u32,
    min_txid: u64,
    max_txid: u64,
    timestamp_ms: i64,
    pages: &[(u32, Vec<u8>)],
    key: Option<&EncryptionKey>,
) -> Result<Vec<u8>, LtxError> {
    let actual_flags = if key.is_some() {
        flags | LTX_FLAG_ENCRYPTED
    } else {
        flags & !LTX_FLAG_ENCRYPTED
    };
    let is_snapshot = (actual_flags & LTX_FLAG_SNAPSHOT) != 0;
    let stored_ps = if key.is_some() {
        (page_size as usize) + AES_GCM_OVERHEAD
    } else {
        page_size as usize
    };
    let page_count = pages.len() as u32;
    let index_len = (page_count as usize) * 4;
    let payload_len = (page_count as usize) * stored_ps;
    let mut out = Vec::with_capacity(LTX_HEADER_SIZE + index_len + payload_len);
    out.resize(LTX_HEADER_SIZE, 0);

    for (pgno, data) in pages {
        if data.len() != page_size as usize {
            return Err(LtxError::BadPageSize {
                pgno: *pgno,
                len: data.len(),
                page_size,
            });
        }
        out.extend_from_slice(&pgno.to_be_bytes());
    }
    for (pgno, data) in pages {
        if let Some(k) = key {
            k.encrypt_page_into(min_txid, max_txid, *pgno, is_snapshot, data, &mut out)
                .map_err(LtxError::Crypto)?;
        } else {
            out.extend_from_slice(data);
        }
    }

    let payload_crc64 = CRC64.checksum(&out[LTX_HEADER_SIZE..]);
    let hdr = LtxHeader {
        flags: actual_flags,
        page_size,
        commit_pages,
        min_txid,
        max_txid,
        timestamp_ms,
        page_count,
        payload_crc64,
    };
    out[0..LTX_HEADER_SIZE].copy_from_slice(&hdr.encode());
    Ok(out)
}

/// Encode an atomic `LTX_FLAG_CHUNK_COMMIT` frame whose payload is a serialized `SnapshotManifest`
/// JSON document referencing immutable 16 MB snapshot chunks.
pub fn encode_chunk_commit_ltx(
    page_size: u32,
    commit_pages: u32,
    txid: u64,
    timestamp_ms: i64,
    manifest_json: &[u8],
) -> Vec<u8> {
    let payload_crc64 = CRC64.checksum(manifest_json);
    let hdr = LtxHeader {
        flags: LTX_FLAG_INCREMENTAL | LTX_FLAG_CHUNK_COMMIT,
        page_size,
        commit_pages,
        min_txid: txid,
        max_txid: txid,
        timestamp_ms,
        page_count: manifest_json.len() as u32,
        payload_crc64,
    };
    let mut out = Vec::with_capacity(LTX_HEADER_SIZE + manifest_json.len());
    out.extend_from_slice(&hdr.encode());
    out.extend_from_slice(manifest_json);
    out
}

/// Decode and CRC64-verify the embedded manifest JSON payload of a `LTX_FLAG_CHUNK_COMMIT` frame.
pub fn decode_chunk_commit_payload(raw: &[u8]) -> Result<(LtxHeader, &[u8]), LtxError> {
    let hdr = LtxHeader::decode(raw)?;
    let len = hdr.page_count as usize;
    let expected_total = LTX_HEADER_SIZE
        .checked_add(len)
        .ok_or(LtxError::TooShort {
            expected: usize::MAX,
            actual: raw.len(),
        })?;
    if raw.len() < expected_total {
        return Err(LtxError::TooShort {
            expected: expected_total,
            actual: raw.len(),
        });
    }
    let payload = &raw[LTX_HEADER_SIZE..expected_total];
    let actual_crc = CRC64.checksum(payload);
    if actual_crc != hdr.payload_crc64 {
        return Err(LtxError::PayloadChecksum {
            expected: hdr.payload_crc64,
            actual: actual_crc,
        });
    }
    Ok((hdr, payload))
}

/// Decode only the page numbers from the index slice (bytes `64 .. 64 + page_count * 4`).
pub fn decode_index(header: &LtxHeader, index_bytes: &[u8]) -> Result<Vec<u32>, LtxError> {
    if header.is_chunk_commit() {
        return Ok(Vec::new());
    }
    let expected = header.index_byte_len();
    if index_bytes.len() < expected {
        return Err(LtxError::TooShort {
            expected,
            actual: index_bytes.len(),
        });
    }
    let mut pgnos = Vec::with_capacity(header.page_count as usize);
    for chunk in index_bytes[..expected].as_chunks::<4>().0 {
        pgnos.push(u32::from_be_bytes(*chunk));
    }
    Ok(pgnos)
}

/// Verify full LTX payload CRC64 (used on compaction/integrity verification).
pub fn verify_full_ltx(raw: &[u8]) -> Result<(LtxHeader, Vec<u32>), LtxError> {
    let hdr = LtxHeader::decode(raw)?;
    if hdr.is_chunk_commit() {
        let (h, _) = decode_chunk_commit_payload(raw)?;
        return Ok((h, Vec::new()));
    }
    let expected_total = LTX_HEADER_SIZE
        .checked_add(hdr.index_byte_len())
        .and_then(|v| {
            (hdr.page_count as usize)
                .checked_mul(hdr.stored_page_size())
                .and_then(|p| v.checked_add(p))
        })
        .ok_or(LtxError::TooShort {
            expected: usize::MAX,
            actual: raw.len(),
        })?;
    if raw.len() < expected_total {
        return Err(LtxError::TooShort {
            expected: expected_total,
            actual: raw.len(),
        });
    }
    let actual_crc = CRC64.checksum(&raw[LTX_HEADER_SIZE..expected_total]);
    if actual_crc != hdr.payload_crc64 {
        return Err(LtxError::PayloadChecksum {
            expected: hdr.payload_crc64,
            actual: actual_crc,
        });
    }
    let pgnos = decode_index(&hdr, &raw[LTX_HEADER_SIZE..])?;
    Ok((hdr, pgnos))
}

/// [`verify_full_ltx`] for a frame too large to hold in RAM: reads `size` bytes in pieces of at
/// most `part_bytes` through `read_range(start, end_inclusive)` and checks the same CRC64.
pub fn verify_ltx_in_parts<E: From<LtxError>, B: AsRef<[u8]>>(
    size: u64,
    part_bytes: u64,
    mut read_range: impl FnMut(u64, u64) -> Result<B, E>,
) -> Result<LtxHeader, E> {
    static CRC: Crc<u64> = CRC64;
    let part_bytes = part_bytes.max(LTX_HEADER_SIZE as u64);
    let short = |expected: u64, actual: u64| LtxError::TooShort {
        expected: expected as usize,
        actual: actual as usize,
    };
    let first = read_range(0, size.min(part_bytes).saturating_sub(1))?;
    let first = first.as_ref();
    let hdr = LtxHeader::decode(first)?;
    let payload = if hdr.is_chunk_commit() {
        hdr.page_count as u64
    } else {
        hdr.index_byte_len() as u64 + hdr.page_count as u64 * hdr.stored_page_size() as u64
    };
    let total = LTX_HEADER_SIZE as u64 + payload;
    if size < total {
        return Err(short(total, size).into());
    }
    let mut digest = CRC.digest();
    let mut pos = (first.len() as u64).min(total);
    digest.update(&first[LTX_HEADER_SIZE..pos as usize]);
    while pos < total {
        let end = (pos + part_bytes).min(total);
        let part = read_range(pos, end - 1)?;
        if part.as_ref().len() as u64 != end - pos {
            return Err(short(end, pos + part.as_ref().len() as u64).into());
        }
        digest.update(part.as_ref());
        pos = end;
    }
    let actual = digest.finalize();
    if actual != hdr.payload_crc64 {
        return Err(LtxError::PayloadChecksum {
            expected: hdr.payload_crc64,
            actual,
        }
        .into());
    }
    Ok(hdr)
}

/// A CRC64-verified and decrypted LTX1 frame: `(header, [(pgno, plaintext_page_bytes), ...])`.
pub type DecodedLtxFrame = (LtxHeader, Vec<(u32, Vec<u8>)>);

/// Verify full LTX CRC64 checksum and decode all `(pgno, plaintext_page_bytes)` pairs.
/// Handles both plaintext and AES-256-GCM encrypted (`LTX_FLAG_ENCRYPTED`) LTX1 frames.
pub fn decode_ltx_pages_with_key(
    raw: &[u8],
    key: Option<&EncryptionKey>,
) -> Result<DecodedLtxFrame, LtxError> {
    let (hdr, pgnos) = verify_full_ltx(raw)?;
    if hdr.is_chunk_commit() {
        return Ok((hdr, Vec::new()));
    }
    let is_snapshot = hdr.is_snapshot();
    let mut out = Vec::with_capacity(pgnos.len());
    for (slot, &pgno) in pgnos.iter().enumerate() {
        let (start, end) = hdr.page_byte_range(slot);
        let slice = &raw[start as usize..=end as usize];
        let plain = if hdr.is_encrypted() {
            let k = key.ok_or_else(|| {
                LtxError::Crypto("encrypted LTX frame requires encryption key".into())
            })?;
            k.decrypt_page(hdr.min_txid, hdr.max_txid, pgno, hdr.page_size, is_snapshot, slice)
                .map_err(LtxError::Crypto)?
        } else {
            if key.is_some() {
                return Err(LtxError::Crypto(format!(
                    "encryption downgrade blocked: unencrypted LTX frame (txid={}) encountered while encryption key is active",
                    hdr.max_txid
                )));
            }
            slice.to_vec()
        };
        out.push((pgno, plain));
    }
    Ok((hdr, out))
}

/// Maximum number of B-tree spine + hot pages bundled into a single 1-RTT `.lbp` boot pack.
pub const BOOT_PACK_MAX_PAGES: usize = 128;
/// Maximum compressed payload size (256 KiB) for a 1-RTT `.lbp` boot pack.
pub const BOOT_PACK_MAX_COMPRESSED_BYTES: usize = 256 * 1024;

const BOOT_PACK_INNER_MAGIC: &[u8; 4] = b"LBP1";
const BOOT_PACK_OUTER_PLAIN: &[u8; 4] = b"LBPC";
const BOOT_PACK_OUTER_ENC: &[u8; 4] = b"LBPE";

/// Deterministic, order-independent, non-linear per-page checksum binding `(pgno, plain_bytes)`.
/// Uses `CRC64_XZ(plain_page)` mixed non-linearly with `pgno` via SplitMix64 so GF(2) linearity
/// cannot cancel swapped pages across page numbers when XORed into `SnapshotManifest::db_checksum`.
pub fn page_checksum(pgno: u32, plain_page: &[u8]) -> u64 {
    let crc = CRC64.checksum(plain_page);
    let mut z = crc.wrapping_add((pgno as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15));
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// Compute the cumulative XOR rolling checksum over `(pgno, plain_page)` pairs.
pub fn compute_db_checksum<'a>(pages: impl IntoIterator<Item = (u32, &'a [u8])>) -> u64 {
    let mut acc = 0u64;
    for (pgno, plain) in pages {
        acc ^= page_checksum(pgno, plain);
    }
    acc
}

/// Encode a 1-RTT B-tree spine & hot-set boot pack (`snapshots/boot-{txid}-{uniq}.lbp`).
/// Compresses with LZ4 and optionally encrypts with AES-256-GCM bound to `snapshot_txid`.
/// Returns `Ok(None)` if `pages` is empty or the compressed bundle exceeds
/// [`BOOT_PACK_MAX_COMPRESSED_BYTES`].
pub fn encode_boot_pack(
    page_size: u32,
    snapshot_txid: u64,
    pages: &[(u32, Vec<u8>)],
    encryption_key: Option<&EncryptionKey>,
) -> Result<Option<Vec<u8>>, LtxError> {
    if pages.is_empty() || !LtxHeader::is_valid_page_size(page_size) {
        return Ok(None);
    }
    let ps = page_size as usize;
    let count = pages.len().min(BOOT_PACK_MAX_PAGES);
    let mut inner = Vec::with_capacity(20 + count * (4 + ps));
    inner.extend_from_slice(BOOT_PACK_INNER_MAGIC);
    inner.extend_from_slice(&page_size.to_le_bytes());
    inner.extend_from_slice(&(count as u32).to_le_bytes());
    inner.extend_from_slice(&snapshot_txid.to_le_bytes());
    for (pgno, plain) in pages.iter().take(count) {
        if plain.len() != ps {
            return Err(LtxError::BadPageSize {
                pgno: *pgno,
                len: plain.len(),
                page_size,
            });
        }
        inner.extend_from_slice(&pgno.to_le_bytes());
        inner.extend_from_slice(plain);
    }
    let compressed = lz4_flex::compress_prepend_size(&inner);
    if compressed.len() > BOOT_PACK_MAX_COMPRESSED_BYTES {
        return Ok(None);
    }
    let (magic, payload) = if let Some(key) = encryption_key {
        let mut aad = [0u8; 20];
        aad[0..12].copy_from_slice(b"lb-bootpk-v1");
        aad[12..20].copy_from_slice(&snapshot_txid.to_le_bytes());
        let ct = key
            .encrypt_aead(&aad, &compressed)
            .map_err(LtxError::Crypto)?;
        (BOOT_PACK_OUTER_ENC, ct)
    } else {
        (BOOT_PACK_OUTER_PLAIN, compressed)
    };
    let crc = CRC64.checksum(&payload);
    let mut out = Vec::with_capacity(12 + payload.len());
    out.extend_from_slice(magic);
    out.extend_from_slice(&crc.to_be_bytes());
    out.extend_from_slice(&payload);
    Ok(Some(out))
}

/// Decode and strictly verify a 1-RTT `.lbp` boot pack (CRC64, AES-256-GCM AAD, anti-downgrade,
/// LZ4 size cap, and `page_size` / `snapshot_txid` match).
pub fn decode_boot_pack(
    raw: &[u8],
    expected_page_size: u32,
    expected_txid: u64,
    encryption_key: Option<&EncryptionKey>,
    require_encrypted: bool,
) -> Result<Vec<(u32, Vec<u8>)>, LtxError> {
    if raw.len() < 12 {
        return Err(LtxError::TooShort {
            expected: 12,
            actual: raw.len(),
        });
    }
    let magic = &raw[0..4];
    let expected_crc = u64::from_be_bytes(raw[4..12].try_into().unwrap());
    let payload = &raw[12..];
    let actual_crc = CRC64.checksum(payload);
    if actual_crc != expected_crc {
        return Err(LtxError::PayloadChecksum {
            expected: expected_crc,
            actual: actual_crc,
        });
    }
    let compressed = if magic == BOOT_PACK_OUTER_ENC {
        let key = encryption_key.ok_or_else(|| {
            LtxError::Crypto("encrypted boot pack requires an active EncryptionKey".into())
        })?;
        let mut aad = [0u8; 20];
        aad[0..12].copy_from_slice(b"lb-bootpk-v1");
        aad[12..20].copy_from_slice(&expected_txid.to_le_bytes());
        key.decrypt_aead(&aad, payload).map_err(LtxError::Crypto)?
    } else if magic == BOOT_PACK_OUTER_PLAIN {
        if require_encrypted {
            return Err(LtxError::Crypto(
                "encryption downgrade blocked: plaintext boot pack rejected while encryption is active".into(),
            ));
        }
        payload.to_vec()
    } else {
        return Err(LtxError::BadMagic);
    };

    if compressed.len() < 4 {
        return Err(LtxError::TooShort {
            expected: 4,
            actual: compressed.len(),
        });
    }
    let max_uncompressed = 20usize + BOOT_PACK_MAX_PAGES * (4 + (expected_page_size as usize));
    let declared_len = u32::from_le_bytes(compressed[0..4].try_into().unwrap()) as usize;
    if declared_len > max_uncompressed {
        return Err(LtxError::Crypto(format!(
            "boot pack uncompressed size {declared_len} exceeds cap {max_uncompressed}"
        )));
    }
    let inner = lz4_flex::decompress_size_prepended(&compressed)
        .map_err(|e| LtxError::Crypto(format!("boot pack LZ4 decode failed: {e}")))?;
    if inner.len() < 20 || &inner[0..4] != BOOT_PACK_INNER_MAGIC {
        return Err(LtxError::BadMagic);
    }
    let page_size = u32::from_le_bytes(inner[4..8].try_into().unwrap());
    let count = u32::from_le_bytes(inner[8..12].try_into().unwrap()) as usize;
    let txid = u64::from_le_bytes(inner[12..20].try_into().unwrap());
    if page_size != expected_page_size || txid != expected_txid || count > BOOT_PACK_MAX_PAGES {
        return Err(LtxError::BadMagic);
    }
    let ps = page_size as usize;
    let expected_inner = 20usize
        .checked_add(count.checked_mul(4 + ps).ok_or(LtxError::BadMagic)?)
        .ok_or(LtxError::BadMagic)?;
    if inner.len() != expected_inner {
        return Err(LtxError::TooShort {
            expected: expected_inner,
            actual: inner.len(),
        });
    }
    let mut out = Vec::with_capacity(count);
    let mut pos = 20usize;
    for _ in 0..count {
        let pgno = u32::from_le_bytes(inner[pos..pos + 4].try_into().unwrap());
        pos += 4;
        let page = inner[pos..pos + ps].to_vec();
        pos += ps;
        out.push((pgno, page));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frame_from_reader_matches_and_verifies_in_parts() {
        let pages: BTreeMap<u32, Vec<u8>> =
            (0..50u32).map(|i| (3 + i * 7, vec![i as u8; 4096])).collect();
        let pgnos: Vec<u32> = pages.keys().copied().collect();
        let whole = encode_ltx(LTX_FLAG_INCREMENTAL, 4096, 400, 9, 9, 77, &pages).unwrap();
        let read = |pgno| Ok::<_, LtxError>(pages[&pgno].clone());
        let pulled =
            encode_ltx_from_reader(LTX_FLAG_INCREMENTAL, 4096, 400, 9, 77, &pgnos, None, read)
                .unwrap();
        assert_eq!(pulled, whole);

        let key = EncryptionKey::parse("pass:parts").unwrap();
        let sealed =
            encode_ltx_from_reader(LTX_FLAG_INCREMENTAL, 4096, 400, 9, 77, &pgnos, Some(&key), read)
                .unwrap();
        let (hdr, plain) = decode_ltx_pages_with_key(&sealed, Some(&key)).unwrap();
        assert!(hdr.is_encrypted());
        assert_eq!(plain.into_iter().collect::<BTreeMap<_, _>>(), pages);
        assert!(
            encode_ltx_from_reader(LTX_FLAG_INCREMENTAL, 4096, 400, 9, 77, &pgnos, None, |_| {
                Ok::<_, LtxError>(vec![0; 100])
            })
            .is_err(),
            "a short page must never be framed"
        );

        let chunk_commit = encode_chunk_commit_ltx(4096, 400, 9, 77, &vec![b'x'; 9_000]);
        for raw in [&whole, &sealed, &chunk_commit] {
            for part in [1, 64, 1_000, 4_096, 1 << 20] {
                let verify = |raw: &[u8]| {
                    verify_ltx_in_parts::<LtxError, _>(raw.len() as u64, part, |s, e| {
                        Ok(raw[s as usize..=(e as usize).min(raw.len() - 1)].to_vec())
                    })
                };
                assert_eq!(verify(raw).unwrap(), LtxHeader::decode(raw).unwrap());
                for at in [40, 64, 300, raw.len() - 1] {
                    let mut bad = raw.to_vec();
                    bad[at] ^= 1;
                    assert!(verify(&bad).is_err(), "flip at {at}, parts of {part}");
                }
                assert!(verify(&raw[..raw.len() - 1]).is_err(), "truncated, parts of {part}");
            }
        }
    }

    #[test]
    fn roundtrip_and_range_offsets() {
        let mut pages = BTreeMap::new();
        pages.insert(1, vec![0xAA; 4096]);
        pages.insert(7, vec![0xBB; 4096]);
        let encoded = encode_ltx(LTX_FLAG_INCREMENTAL, 4096, 7, 5, 5, 123456, &pages).unwrap();
        let (hdr, pgnos) = verify_full_ltx(&encoded).unwrap();
        assert_eq!(hdr.max_txid, 5);
        assert_eq!(pgnos, vec![1, 7]);
        let (s0, e0) = hdr.page_byte_range(0);
        let (s1, e1) = hdr.page_byte_range(1);
        assert_eq!(&encoded[s0 as usize..=e0 as usize], &[0xAA; 4096]);
        assert_eq!(&encoded[s1 as usize..=e1 as usize], &[0xBB; 4096]);
    }

    #[test]
    fn security_ltx_rejects_bad_page_size_and_encryption_downgrade() {
        // 1. Forged header with page_size=0 must be rejected cleanly (never divide-by-zero!)
        let zero_ps = LtxHeader {
            flags: LTX_FLAG_INCREMENTAL,
            page_size: 0,
            commit_pages: 1,
            min_txid: 1,
            max_txid: 1,
            timestamp_ms: 1,
            page_count: 0,
            payload_crc64: 0,
        };
        assert!(LtxHeader::decode(&zero_ps.encode()).is_err());

        // Non-power-of-2 page_size and inverted txid range must also fail
        let bad_ps = LtxHeader { page_size: 3000, ..zero_ps };
        assert!(LtxHeader::decode(&bad_ps.encode()).is_err());
        let bad_tx = LtxHeader { page_size: 4096, min_txid: 10, max_txid: 5, ..zero_ps };
        assert!(LtxHeader::decode(&bad_tx.encode()).is_err());

        // 2. Encryption downgrade: decoding plaintext LTX frame with an active EncryptionKey MUST fail!
        let mut pages = BTreeMap::new();
        pages.insert(1, vec![0x42; 4096]);
        let plain_ltx = encode_ltx(LTX_FLAG_INCREMENTAL, 4096, 1, 1, 1, 1234, &pages).unwrap();
        let key = EncryptionKey::parse(
            "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
        )
        .unwrap();
        assert!(
            decode_ltx_pages_with_key(&plain_ltx, Some(&key)).is_err(),
            "decode_ltx_pages_with_key must fail closed when encryption key is set and frame is plaintext"
        );
    }

    #[test]
    fn page_checksum_is_order_independent_and_pgno_bound() {
        let p1 = vec![0x11; 4096];
        let p2 = vec![0x22; 4096];
        assert_eq!(
            compute_db_checksum([(1, p1.as_slice()), (2, p2.as_slice())]),
            compute_db_checksum([(2, p2.as_slice()), (1, p1.as_slice())])
        );
        // Swapping page contents across page numbers MUST change the checksum!
        assert_ne!(
            compute_db_checksum([(1, p1.as_slice()), (2, p2.as_slice())]),
            compute_db_checksum([(1, p2.as_slice()), (2, p1.as_slice())])
        );
    }

    #[test]
    fn boot_pack_roundtrips_plain_and_encrypted_and_blocks_downgrade() {
        let key = EncryptionKey::parse(
            "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
        )
        .unwrap();
        let pages = vec![(1, vec![0xAA; 4096]), (42, vec![0xBB; 4096])];
        let plain = encode_boot_pack(4096, 7, &pages, None).unwrap().unwrap();
        assert_eq!(decode_boot_pack(&plain, 4096, 7, None, false).unwrap(), pages);
        assert!(
            decode_boot_pack(&plain, 4096, 7, Some(&key), true).is_err(),
            "plaintext boot pack must fail closed when encryption is active"
        );
        let enc = encode_boot_pack(4096, 7, &pages, Some(&key)).unwrap().unwrap();
        assert_eq!(decode_boot_pack(&enc, 4096, 7, Some(&key), true).unwrap(), pages);
        assert!(decode_boot_pack(&enc, 4096, 8, Some(&key), true).is_err());
    }
}
