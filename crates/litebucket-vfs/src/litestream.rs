//! Zero-bloat migration importer for Litestream v0.5+ (`superfly/ltx`) replicas.
//!
//! Reads standard Litestream v0.5+ LTX files (100-byte big-endian header, LZ4-block or raw
//! pages, varint page index, CRC-64/GO-ISO file & post-apply checksums) from either a local
//! directory (`ltx/<level>/<min>-<max>.ltx`) or an S3/R2 bucket (`<prefix>/<level %04x>/` or
//! `<prefix>/ltx/<level>/`), reconstructs a verified SQLite database, and pushes it directly
//! into a native LiteBucket prefix (with optional AES-256-GCM encryption & 1-RTT `boot_pack`).

#[cfg(test)]
use std::collections::BTreeMap;
use std::fs::OpenOptions;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crc::{CRC_64_GO_ISO, Crc};
use litebucket_cas::{BlockingObjectStore, S3Error};
use serde::Serialize;

use crate::crypto::EncryptionKey;
use crate::ltx::LtxError;
use crate::vfs::{
    PushIntegrityCheck, PushOptions, VfsError, open_existing_local_sqlite,
    push_sqlite_file_with_options,
};

const SUPERFLY_MAGIC: &[u8; 4] = b"LTX1";
const SUPERFLY_HEADER_SIZE: usize = 100;
const SUPERFLY_PAGE_HEADER_SIZE: usize = 6;
const SUPERFLY_FLAG_NO_CHECKSUM: u32 = 1 << 1;
const SUPERFLY_PAGE_FLAG_SIZE: u16 = 1 << 0;
const SUPERFLY_CHECKSUM_FLAG: u64 = 1 << 63;

const CRC64_ISO: Crc<u64> = Crc::<u64>::new(&CRC_64_GO_ISO);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SuperflyHeader {
    pub flags: u32,
    pub page_size: u32,
    pub commit: u32,
    pub min_txid: u64,
    pub max_txid: u64,
    pub timestamp_ms: i64,
    pub pre_apply_checksum: u64,
}

impl SuperflyHeader {
    pub fn is_snapshot(&self) -> bool {
        self.min_txid == 1
    }

    pub fn no_checksum(&self) -> bool {
        (self.flags & SUPERFLY_FLAG_NO_CHECKSUM) != 0
    }
}

#[derive(Debug, Clone)]
pub struct DecodedSuperflyLtx {
    pub header: SuperflyHeader,
    pub pages: Vec<(u32, Vec<u8>)>,
    pub post_apply_checksum: u64,
    pub file_checksum: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LitestreamFileRef {
    pub level: u32,
    pub min_txid: u64,
    pub max_txid: u64,
    pub key_or_path: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct LitestreamImportReport {
    pub source: String,
    pub dest_prefix: String,
    pub files_replayed: usize,
    pub source_max_txid: u64,
    pub dest_txid: u64,
    pub page_size: u32,
    pub commit_pages: u32,
    pub bytes_uploaded: usize,
    pub integrity_check: String,
}

fn parse_ltx_filename(name: &str) -> Option<(u64, u64)> {
    let stem = name.strip_suffix(".ltx")?;
    let (a, b) = stem.split_once('-')?;
    let is_hex =
        |s: &str| s.len() == 16 && s.bytes().all(|c| matches!(c, b'0'..=b'9' | b'a'..=b'f'));
    if !is_hex(a) || !is_hex(b) {
        return None;
    }
    Some((
        u64::from_str_radix(a, 16).ok()?,
        u64::from_str_radix(b, 16).ok()?,
    ))
}

fn parse_level_segment(seg: &str) -> Option<u32> {
    if seg.is_empty() || seg.len() > 4 {
        return None;
    }
    if seg.len() == 4 && seg.bytes().all(|b| b.is_ascii_hexdigit()) {
        u32::from_str_radix(seg, 16).ok()
    } else if seg.bytes().all(|b| b.is_ascii_digit()) {
        seg.parse::<u32>().ok()
    } else {
        None
    }
}

/// Decode and CRC-64/ISO-verify a single `superfly/ltx` v0.5+ file.
pub fn decode_superfly_ltx(raw: &[u8]) -> Result<DecodedSuperflyLtx, VfsError> {
    if raw.len() < SUPERFLY_HEADER_SIZE + SUPERFLY_PAGE_HEADER_SIZE + 24 {
        return Err(VfsError::Ltx(LtxError::TooShort {
            expected: SUPERFLY_HEADER_SIZE + SUPERFLY_PAGE_HEADER_SIZE + 24,
            actual: raw.len(),
        }));
    }
    if &raw[0..4] != SUPERFLY_MAGIC {
        return Err(VfsError::Ltx(LtxError::BadMagic));
    }
    let u32_at = |i: usize| u32::from_be_bytes(raw[i..i + 4].try_into().unwrap());
    let u64_at = |i: usize| u64::from_be_bytes(raw[i..i + 8].try_into().unwrap());

    let header = SuperflyHeader {
        flags: u32_at(4),
        page_size: u32_at(8),
        commit: u32_at(12),
        min_txid: u64_at(16),
        max_txid: u64_at(24),
        timestamp_ms: u64_at(32) as i64,
        pre_apply_checksum: u64_at(40),
    };
    if !(512..=65_536).contains(&header.page_size) || !header.page_size.is_power_of_two() {
        return Err(VfsError::S3(S3Error::Config(format!(
            "invalid Litestream LTX page size: {}",
            header.page_size
        ))));
    }
    if header.min_txid == 0 || header.max_txid < header.min_txid {
        return Err(VfsError::S3(S3Error::Config(format!(
            "invalid Litestream LTX txid range: ({}, {})",
            header.min_txid, header.max_txid
        ))));
    }

    let mut hash = CRC64_ISO.digest();
    hash.update(&raw[0..SUPERFLY_HEADER_SIZE]);

    let page_size = header.page_size as usize;
    let mut pos = SUPERFLY_HEADER_SIZE;
    let mut pages: Vec<(u32, Vec<u8>)> = Vec::new();

    loop {
        if pos + SUPERFLY_PAGE_HEADER_SIZE > raw.len() {
            return Err(VfsError::Ltx(LtxError::TooShort {
                expected: pos + SUPERFLY_PAGE_HEADER_SIZE,
                actual: raw.len(),
            }));
        }
        let ph = &raw[pos..pos + SUPERFLY_PAGE_HEADER_SIZE];
        hash.update(ph);
        pos += SUPERFLY_PAGE_HEADER_SIZE;

        let pgno = u32::from_be_bytes(ph[0..4].try_into().unwrap());
        let flags = u16::from_be_bytes(ph[4..6].try_into().unwrap());
        if pgno == 0 && flags == 0 {
            break;
        }
        if pgno == 0 || pgno > header.commit {
            return Err(VfsError::S3(S3Error::Config(format!(
                "Litestream LTX page {pgno} out of bounds for commit {}",
                header.commit
            ))));
        }

        let page_bytes = if (flags & SUPERFLY_PAGE_FLAG_SIZE) != 0 {
            if pos + 4 > raw.len() {
                return Err(VfsError::Ltx(LtxError::TooShort {
                    expected: pos + 4,
                    actual: raw.len(),
                }));
            }
            let sz_bytes = &raw[pos..pos + 4];
            hash.update(sz_bytes);
            pos += 4;
            let comp_len = u32::from_be_bytes(sz_bytes.try_into().unwrap()) as usize;
            if pos + comp_len > raw.len() {
                return Err(VfsError::Ltx(LtxError::TooShort {
                    expected: pos + comp_len,
                    actual: raw.len(),
                }));
            }
            let compressed = &raw[pos..pos + comp_len];
            pos += comp_len;
            let decompressed = lz4_flex::block::decompress(compressed, page_size).map_err(|e| {
                VfsError::S3(S3Error::Config(format!(
                    "Litestream LTX LZ4 decompress failed for page {pgno}: {e}"
                )))
            })?;
            if decompressed.len() != page_size {
                return Err(VfsError::Ltx(LtxError::BadPageSize {
                    pgno,
                    len: decompressed.len(),
                    page_size: header.page_size,
                }));
            }
            // superfly/ltx hashes the UNCOMPRESSED page bytes!
            hash.update(&decompressed);
            decompressed
        } else {
            if pos + page_size > raw.len() {
                return Err(VfsError::Ltx(LtxError::TooShort {
                    expected: pos + page_size,
                    actual: raw.len(),
                }));
            }
            let raw_page = raw[pos..pos + page_size].to_vec();
            pos += page_size;
            hash.update(&raw_page);
            raw_page
        };

        pages.push((pgno, page_bytes));
    }

    // Remainder after the zero page-header sentinel is:
    //   [varint page index ...] [index_size: u64] [post_apply_checksum: u64] [file_checksum: u64]
    if raw.len() < pos + 24 {
        return Err(VfsError::Ltx(LtxError::TooShort {
            expected: pos + 24,
            actual: raw.len(),
        }));
    }
    let trailer_start = raw.len() - 16;
    let index_size_off = trailer_start - 8;
    let index_size = u64::from_be_bytes(raw[index_size_off..trailer_start].try_into().unwrap()) as usize;
    if pos + index_size != index_size_off {
        return Err(VfsError::S3(S3Error::Config(format!(
            "Litestream LTX page index size mismatch: header end {pos} + index_size {index_size} != {index_size_off}"
        ))));
    }
    let post_apply_checksum =
        u64::from_be_bytes(raw[trailer_start..trailer_start + 8].try_into().unwrap());
    let file_checksum =
        u64::from_be_bytes(raw[trailer_start + 8..trailer_start + 16].try_into().unwrap());

    // Hash everything from page index through post_apply_checksum (all bytes except final 8-byte file_checksum).
    hash.update(&raw[pos..trailer_start + 8]);
    let computed = SUPERFLY_CHECKSUM_FLAG | hash.finalize();
    if computed != file_checksum {
        return Err(VfsError::Ltx(LtxError::PayloadChecksum {
            expected: file_checksum,
            actual: computed,
        }));
    }

    Ok(DecodedSuperflyLtx {
        header,
        pages,
        post_apply_checksum,
        file_checksum,
    })
}

/// Compute an ordered contiguous Litestream restore plan (preferring higher compaction levels
/// to minimize the number of files downloaded).
pub fn calc_litestream_restore_plan(
    files: &[LitestreamFileRef],
    target_txid: Option<u64>,
) -> Result<Vec<LitestreamFileRef>, VfsError> {
    if files.is_empty() {
        return Err(VfsError::S3(S3Error::Config(
            "no Litestream LTX files found at source".into(),
        )));
    }
    let max_avail = files
        .iter()
        .filter(|f| target_txid.map(|t| f.max_txid <= t).unwrap_or(true))
        .map(|f| f.max_txid)
        .max()
        .ok_or_else(|| {
            VfsError::S3(S3Error::Config(
                "no Litestream LTX file matches requested target_txid".into(),
            ))
        })?;
    let goal = target_txid.unwrap_or(max_avail);

    // 1. Pick the snapshot (`min_txid == 1`, `max_txid <= goal`) with the highest `max_txid`
    //    (tie-breaking by highest compaction level).
    let snap = files
        .iter()
        .filter(|f| f.min_txid == 1 && f.max_txid <= goal)
        .max_by_key(|f| (f.max_txid, f.level))
        .ok_or_else(|| {
            VfsError::S3(S3Error::Config(
                "no Litestream snapshot (min_txid == 1) found to anchor restore".into(),
            ))
        })?
        .clone();

    let mut plan = vec![snap.clone()];
    let mut cur = snap.max_txid;

    // 2. Greedily advance `cur` to `goal` using contiguous intervals covering `cur + 1`,
    //    preferring the file that extends furthest (and highest compaction level on ties).
    while cur < goal {
        let next_needed = cur + 1;
        let candidate = files
            .iter()
            .filter(|f| f.min_txid <= next_needed && f.max_txid >= next_needed && f.max_txid <= goal)
            .max_by_key(|f| (f.max_txid, f.level));
        let Some(chosen) = candidate else {
            return Err(VfsError::S3(S3Error::Config(format!(
                "gap in Litestream LTX chain after txid {cur:016x} (target {goal:016x})"
            ))));
        };
        if chosen.max_txid <= cur {
            break;
        }
        cur = chosen.max_txid;
        plan.push(chosen.clone());
    }
    Ok(plan)
}

fn replay_plan_to_sqlite_file<F>(
    plan: &[LitestreamFileRef],
    out_path: &Path,
    mut load_bytes: F,
) -> Result<(u32, u32, u64, String), VfsError>
where
    F: FnMut(&LitestreamFileRef) -> Result<Vec<u8>, VfsError>,
{
    let mut file = OpenOptions::new()
        .create(true)
        .write(true)
        .read(true)
        .truncate(true)
        .open(out_path)
        .map_err(|e| VfsError::S3(S3Error::Config(e.to_string())))?;

    let mut page_size: u32 = 0;
    let mut commit_pages: u32 = 0;
    let mut max_txid: u64 = 0;

    for fref in plan {
        let raw = load_bytes(fref)?;
        let decoded = decode_superfly_ltx(&raw)?;
        if page_size == 0 {
            page_size = decoded.header.page_size;
        } else if decoded.header.page_size != page_size {
            return Err(VfsError::S3(S3Error::Config(format!(
                "Litestream page size changed mid-chain: {} vs {}",
                page_size, decoded.header.page_size
            ))));
        }
        for (pgno, page) in &decoded.pages {
            let off = ((*pgno - 1) as u64) * (page_size as u64);
            file.seek(SeekFrom::Start(off))
                .map_err(|e| VfsError::S3(S3Error::Config(e.to_string())))?;
            file.write_all(page)
                .map_err(|e| VfsError::S3(S3Error::Config(e.to_string())))?;
        }
        commit_pages = decoded.header.commit;
        let final_len = (commit_pages as u64) * (page_size as u64);
        file.set_len(final_len)
            .map_err(|e| VfsError::S3(S3Error::Config(e.to_string())))?;
        max_txid = decoded.header.max_txid;
    }

    // Normalize Page 1 journal mode bytes from WAL (2,2) to DELETE (1,1) for clean verification
    // & LiteBucket VFS compatibility.
    if commit_pages >= 1 && page_size >= 512 {
        file.seek(SeekFrom::Start(18))
            .map_err(|e| VfsError::S3(S3Error::Config(e.to_string())))?;
        let mut jm = [0u8; 2];
        if file.read_exact(&mut jm).is_ok() && (jm[0] == 2 || jm[1] == 2) {
            file.seek(SeekFrom::Start(18))
                .map_err(|e| VfsError::S3(S3Error::Config(e.to_string())))?;
            file.write_all(&[1u8, 1u8])
                .map_err(|e| VfsError::S3(S3Error::Config(e.to_string())))?;
        }
    }
    file.sync_all()
        .map_err(|e| VfsError::S3(S3Error::Config(e.to_string())))?;
    drop(file);

    let conn = open_existing_local_sqlite(out_path)?;
    let check: String = conn.query_row("PRAGMA integrity_check;", [], |r| r.get(0))?;
    if check != "ok" {
        return Err(VfsError::S3(S3Error::Config(format!(
            "imported Litestream database failed PRAGMA integrity_check: {check}"
        ))));
    }
    Ok((page_size, commit_pages, max_txid, check))
}

fn discover_litestream_dir_files(dir: &Path) -> Result<Vec<LitestreamFileRef>, VfsError> {
    let mut found = Vec::new();
    let ltx_root = if dir.join("ltx").is_dir() {
        dir.join("ltx")
    } else {
        dir.to_path_buf()
    };
    let entries = std::fs::read_dir(&ltx_root).map_err(|e| {
        VfsError::S3(S3Error::Config(format!(
            "cannot read Litestream directory {}: {e}",
            ltx_root.display()
        )))
    })?;
    for lvl_entry in entries.flatten() {
        let lvl_path = lvl_entry.path();
        if !lvl_path.is_dir() {
            continue;
        }
        let Some(lvl_name) = lvl_entry.file_name().to_str().map(|s| s.to_string()) else {
            continue;
        };
        let Some(level) = parse_level_segment(&lvl_name) else {
            continue;
        };
        let Ok(files) = std::fs::read_dir(&lvl_path) else {
            continue;
        };
        for f in files.flatten() {
            let fp = f.path();
            if !fp.is_file() {
                continue;
            }
            if let Some(fname) = f.file_name().to_str()
                && let Some((min_txid, max_txid)) = parse_ltx_filename(fname)
            {
                found.push(LitestreamFileRef {
                    level,
                    min_txid,
                    max_txid,
                    key_or_path: fp.display().to_string(),
                });
            }
        }
    }
    Ok(found)
}

fn discover_litestream_s3_files(
    src_store: &dyn BlockingObjectStore,
    src_prefix: &str,
) -> Result<Vec<LitestreamFileRef>, VfsError> {
    let clean = src_prefix.trim_matches('/');
    let list_pfx = if clean.is_empty() {
        String::new()
    } else {
        format!("{clean}/")
    };
    let objs = src_store.list_prefix(&list_pfx)?;
    let mut found = Vec::new();
    for obj in objs {
        let rel = obj.key.strip_prefix(&list_pfx).unwrap_or(&obj.key);
        let parts: Vec<&str> = rel.split('/').filter(|s| !s.is_empty()).collect();
        // Match `<level>/<min>-<max>.ltx` OR `ltx/<level>/<min>-<max>.ltx`
        let parsed = match parts.as_slice() {
            [lvl, fname] => parse_level_segment(lvl)
                .and_then(|l| parse_ltx_filename(fname).map(|(a, b)| (l, a, b))),
            ["ltx", lvl, fname] => parse_level_segment(lvl)
                .and_then(|l| parse_ltx_filename(fname).map(|(a, b)| (l, a, b))),
            _ => None,
        };
        if let Some((level, min_txid, max_txid)) = parsed {
            found.push(LitestreamFileRef {
                level,
                min_txid,
                max_txid,
                key_or_path: obj.key,
            });
        }
    }
    Ok(found)
}

struct TempFileGuard(PathBuf);
impl Drop for TempFileGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
        for suffix in ["-wal", "-shm", "-journal"] {
            let mut s = self.0.as_os_str().to_os_string();
            s.push(suffix);
            let _ = std::fs::remove_file(PathBuf::from(s));
        }
    }
}

/// Import a Litestream v0.5+ replica from a local directory directly into a LiteBucket prefix.
pub fn import_litestream_dir_with_store(
    src_dir: &Path,
    dst_store: Arc<dyn BlockingObjectStore>,
    dst_prefix: &str,
    target_txid: Option<u64>,
    force: bool,
    encryption_key: Option<EncryptionKey>,
) -> Result<LitestreamImportReport, VfsError> {
    let files = discover_litestream_dir_files(src_dir)?;
    let plan = calc_litestream_restore_plan(&files, target_txid)?;
    let tmp = std::env::temp_dir().join(format!(
        "litebucket-import-ls-{}.sqlite3",
        uuid::Uuid::new_v4()
    ));
    let _guard = TempFileGuard(tmp.clone());
    let (page_size, commit_pages, source_max_txid, integrity_check) =
        replay_plan_to_sqlite_file(&plan, &tmp, |fref| {
            std::fs::read(&fref.key_or_path)
                .map_err(|e| VfsError::S3(S3Error::Config(e.to_string())))
        })?;
    let push_rep = push_sqlite_file_with_options(
        dst_store,
        dst_prefix,
        &tmp,
        PushOptions {
            force,
            encryption_key,
            integrity_check: PushIntegrityCheck::Quick,
            ..Default::default()
        },
    )?;
    Ok(LitestreamImportReport {
        source: src_dir.display().to_string(),
        dest_prefix: dst_prefix.trim_matches('/').to_string(),
        files_replayed: plan.len(),
        source_max_txid,
        dest_txid: push_rep.txid,
        page_size,
        commit_pages,
        bytes_uploaded: push_rep.bytes_uploaded,
        integrity_check,
    })
}

/// Import a Litestream v0.5+ replica from an S3/R2 prefix directly into a LiteBucket prefix.
pub fn import_litestream_s3_with_store(
    src_store: Arc<dyn BlockingObjectStore>,
    src_prefix: &str,
    dst_store: Arc<dyn BlockingObjectStore>,
    dst_prefix: &str,
    target_txid: Option<u64>,
    force: bool,
    encryption_key: Option<EncryptionKey>,
) -> Result<LitestreamImportReport, VfsError> {
    let files = discover_litestream_s3_files(src_store.as_ref(), src_prefix)?;
    let plan = calc_litestream_restore_plan(&files, target_txid)?;
    let tmp = std::env::temp_dir().join(format!(
        "litebucket-import-ls-{}.sqlite3",
        uuid::Uuid::new_v4()
    ));
    let _guard = TempFileGuard(tmp.clone());
    let (page_size, commit_pages, source_max_txid, integrity_check) =
        replay_plan_to_sqlite_file(&plan, &tmp, |fref| {
            let obj = src_store.get_object(&fref.key_or_path)?;
            Ok(obj.body.to_vec())
        })?;
    let push_rep = push_sqlite_file_with_options(
        dst_store,
        dst_prefix,
        &tmp,
        PushOptions {
            force,
            encryption_key,
            integrity_check: PushIntegrityCheck::Quick,
            ..Default::default()
        },
    )?;
    Ok(LitestreamImportReport {
        source: format!("s3://{src_prefix}"),
        dest_prefix: dst_prefix.trim_matches('/').to_string(),
        files_replayed: plan.len(),
        source_max_txid,
        dest_txid: push_rep.txid,
        page_size,
        commit_pages,
        bytes_uploaded: push_rep.bytes_uploaded,
        integrity_check,
    })
}

/// Read all pages from a local SQLite database file (for testing / helper tooling).
#[cfg(test)]
fn encode_superfly_ltx_for_test(
    min_txid: u64,
    max_txid: u64,
    page_size: u32,
    commit: u32,
    pages: &BTreeMap<u32, Vec<u8>>,
) -> Vec<u8> {
    let mut out = Vec::new();
    let mut hdr = [0u8; SUPERFLY_HEADER_SIZE];
    hdr[0..4].copy_from_slice(SUPERFLY_MAGIC);
    hdr[4..8].copy_from_slice(&SUPERFLY_FLAG_NO_CHECKSUM.to_be_bytes());
    hdr[8..12].copy_from_slice(&page_size.to_be_bytes());
    hdr[12..16].copy_from_slice(&commit.to_be_bytes());
    hdr[16..24].copy_from_slice(&min_txid.to_be_bytes());
    hdr[24..32].copy_from_slice(&max_txid.to_be_bytes());
    hdr[32..40].copy_from_slice(&1_700_000_000_000i64.to_be_bytes());

    let mut hash = CRC64_ISO.digest();
    out.extend_from_slice(&hdr);
    hash.update(&hdr);

    let mut index: Vec<(u32, u64, u64)> = Vec::new();
    for (&pgno, data) in pages {
        let off = out.len() as u64;
        let compressed = lz4_flex::block::compress(data);
        let mut ph = [0u8; 10];
        ph[0..4].copy_from_slice(&pgno.to_be_bytes());
        ph[4..6].copy_from_slice(&SUPERFLY_PAGE_FLAG_SIZE.to_be_bytes());
        ph[6..10].copy_from_slice(&(compressed.len() as u32).to_be_bytes());
        out.extend_from_slice(&ph);
        hash.update(&ph);
        out.extend_from_slice(&compressed);
        hash.update(data); // uncompressed page hashed per superfly/ltx spec
        index.push((pgno, off, (out.len() as u64) - off));
    }

    // End of pages sentinel
    let zero_ph = [0u8; SUPERFLY_PAGE_HEADER_SIZE];
    out.extend_from_slice(&zero_ph);
    hash.update(&zero_ph);

    // Varint index
    let mut idx_buf = Vec::new();
    let append_varint = |buf: &mut Vec<u8>, mut v: u64| {
        while v >= 0x80 {
            buf.push((v as u8) | 0x80);
            v >>= 7;
        }
        buf.push(v as u8);
    };
    for &(pg, off, sz) in &index {
        append_varint(&mut idx_buf, pg as u64);
        append_varint(&mut idx_buf, off);
        append_varint(&mut idx_buf, sz);
    }
    append_varint(&mut idx_buf, 0);
    let idx_sz = idx_buf.len() as u64;
    out.extend_from_slice(&idx_buf);
    hash.update(&idx_buf);
    out.extend_from_slice(&idx_sz.to_be_bytes());
    hash.update(&idx_sz.to_be_bytes());

    // Trailer: post_apply_checksum (0 when NO_CHECKSUM) + file_checksum
    let post = 0u64.to_be_bytes();
    out.extend_from_slice(&post);
    hash.update(&post);
    let file_cs = SUPERFLY_CHECKSUM_FLAG | hash.finalize();
    out.extend_from_slice(&file_cs.to_be_bytes());
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::vfs::{S3SqliteDb, S3VfsOptions, open_local_sqlite};
    use bytes::Bytes;
    use litebucket_cas::{ListedObject, ObjectData, S3MetricsSnapshot};
    use parking_lot::Mutex;

    #[derive(Default)]
    struct MemStore {
        objs: Mutex<BTreeMap<String, (Vec<u8>, String)>>,
    }

    impl BlockingObjectStore for MemStore {
        fn ensure_bucket(&self) -> Result<(), S3Error> {
            Ok(())
        }
        fn get_object(&self, key: &str) -> Result<ObjectData, S3Error> {
            let g = self.objs.lock();
            let (b, e) = g
                .get(key)
                .ok_or_else(|| S3Error::NotFound(key.to_string()))?;
            Ok(ObjectData {
                body: Bytes::from(b.clone()),
                etag: e.clone(),
            })
        }
        fn get_range(&self, key: &str, start: u64, end: u64) -> Result<Bytes, S3Error> {
            let g = self.objs.lock();
            let (b, _) = g
                .get(key)
                .ok_or_else(|| S3Error::NotFound(key.to_string()))?;
            let s = start as usize;
            let e = (end as usize + 1).min(b.len());
            Ok(Bytes::copy_from_slice(&b[s..e]))
        }
        fn put_object(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
            let mut g = self.objs.lock();
            let etag = format!("e-{}", g.len() + 1);
            g.insert(key.to_string(), (body, etag.clone()));
            Ok(etag)
        }
        fn put_if_none_match(&self, key: &str, body: Vec<u8>) -> Result<String, S3Error> {
            let mut g = self.objs.lock();
            if g.contains_key(key) {
                return Err(S3Error::PreconditionFailed(key.to_string()));
            }
            let etag = format!("e-{}", g.len() + 1);
            g.insert(key.to_string(), (body, etag.clone()));
            Ok(etag)
        }
        fn put_if_match(&self, key: &str, body: Vec<u8>, etag: &str) -> Result<String, S3Error> {
            let mut g = self.objs.lock();
            match g.get(key) {
                Some((_, cur)) if cur == etag => {
                    let ne = format!("e-{}-u", g.len() + 1);
                    g.insert(key.to_string(), (body, ne.clone()));
                    Ok(ne)
                }
                _ => Err(S3Error::PreconditionFailed(key.to_string())),
            }
        }
        fn delete_object(&self, key: &str) -> Result<(), S3Error> {
            self.objs.lock().remove(key);
            Ok(())
        }
        fn list_prefix(&self, prefix: &str) -> Result<Vec<ListedObject>, S3Error> {
            let g = self.objs.lock();
            Ok(g.iter()
                .filter(|(k, _)| k.starts_with(prefix))
                .map(|(k, (b, e))| ListedObject {
                    key: k.clone(),
                    size: b.len() as u64,
                    etag: e.clone(),
                })
                .collect())
        }
        fn metrics_snapshot(&self) -> S3MetricsSnapshot {
            S3MetricsSnapshot {
                bytes_downloaded: 0,
                bytes_uploaded: 0,
                get_requests: 0,
                range_requests: 0,
                put_requests: 0,
                delete_requests: 0,
                retries: 0,
                precondition_failures: 0,
            }
        }
        fn reset_metrics(&self) {}
    }

    fn read_db_pages(path: &Path) -> (u32, BTreeMap<u32, Vec<u8>>) {
        let raw = std::fs::read(path).unwrap();
        let ps = u16::from_be_bytes([raw[16], raw[17]]) as usize;
        let ps = if ps == 1 { 65536 } else { ps };
        let mut map = BTreeMap::new();
        for (i, chunk) in raw.chunks_exact(ps).enumerate() {
            map.insert((i + 1) as u32, chunk.to_vec());
        }
        (ps as u32, map)
    }

    #[test]
    fn imports_litestream_snapshot_plus_incremental_ltx_from_dir_and_s3_into_encrypted_litebucket() {
        let dir = std::env::temp_dir().join(format!("lb-ls-import-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(dir.join("ls/ltx/9")).unwrap();
        std::fs::create_dir_all(dir.join("ls/ltx/0")).unwrap();
        let db_path = dir.join("src.sqlite3");

        // Build state at txid=1 (snapshot) and state at txid=2 (incremental diff)
        let conn = open_local_sqlite(&db_path).unwrap();
        conn.execute_batch("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT NOT NULL);")
            .unwrap();
        conn.execute("INSERT INTO users VALUES (1, 'alice')", [])
            .unwrap();
        conn.execute("INSERT INTO users VALUES (2, 'bob')", [])
            .unwrap();
        drop(conn);
        let (ps, pages_v1) = read_db_pages(&db_path);
        let snap_bytes =
            encode_superfly_ltx_for_test(1, 1, ps, pages_v1.len() as u32, &pages_v1);

        let conn2 = open_local_sqlite(&db_path).unwrap();
        conn2
            .execute("INSERT INTO users VALUES (3, 'charlie-after-snapshot')", [])
            .unwrap();
        drop(conn2);
        let (_, pages_v2) = read_db_pages(&db_path);
        let mut diff_v2 = BTreeMap::new();
        for (&pg, data) in &pages_v2 {
            if pages_v1.get(&pg) != Some(data) {
                diff_v2.insert(pg, data.clone());
            }
        }
        assert!(!diff_v2.is_empty());
        let inc_bytes =
            encode_superfly_ltx_for_test(2, 2, ps, pages_v2.len() as u32, &diff_v2);

        // Tamper detection check: flipping 1 bit must fail CRC-64/ISO!
        let mut tampered = inc_bytes.clone();
        tampered[120] ^= 0x01;
        assert!(decode_superfly_ltx(&tampered).is_err());

        // Write Litestream local directory layout (`ltx/9/...` + `ltx/0/...`)
        std::fs::write(
            dir.join("ls/ltx/9/0000000000000001-0000000000000001.ltx"),
            &snap_bytes,
        )
        .unwrap();
        std::fs::write(
            dir.join("ls/ltx/0/0000000000000002-0000000000000002.ltx"),
            &inc_bytes,
        )
        .unwrap();

        let store: Arc<dyn BlockingObjectStore> = Arc::new(MemStore::default());
        let key = EncryptionKey::from_bytes([0x42u8; 32]);

        // 1. Import from local Litestream dir -> encrypted LiteBucket prefix!
        let rep1 = import_litestream_dir_with_store(
            &dir.join("ls"),
            Arc::clone(&store),
            "migrated/from-dir",
            None,
            false,
            Some(key.clone()),
        )
        .unwrap();
        assert_eq!(rep1.files_replayed, 2);
        assert_eq!(rep1.source_max_txid, 2);
        assert_eq!(rep1.integrity_check, "ok");

        // Verify via encrypted LiteBucket Cloud VFS!
        let mut vfs_opts = S3VfsOptions::new("migrated/from-dir");
        vfs_opts.encryption_key = Some(key.clone());
        let cloud_db = S3SqliteDb::open_with_store(Arc::clone(&store), vfs_opts).unwrap();
        let names: Vec<String> = cloud_db
            .conn()
            .prepare("SELECT name FROM users ORDER BY id")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(names, vec!["alice", "bob", "charlie-after-snapshot"]);

        // 2. Import from S3 Litestream layout (`legacy-ls/0009/...` + `legacy-ls/0000/...`)!
        store
            .put_object(
                "legacy-ls/0009/0000000000000001-0000000000000001.ltx",
                snap_bytes,
            )
            .unwrap();
        store
            .put_object(
                "legacy-ls/0000/0000000000000002-0000000000000002.ltx",
                inc_bytes,
            )
            .unwrap();
        let rep2 = import_litestream_s3_with_store(
            Arc::clone(&store),
            "legacy-ls",
            Arc::clone(&store),
            "migrated/from-s3",
            None,
            false,
            None,
        )
        .unwrap();
        assert_eq!(rep2.files_replayed, 2);
        assert_eq!(rep2.integrity_check, "ok");

        let cloud_db2 =
            S3SqliteDb::open_with_store(Arc::clone(&store), S3VfsOptions::new("migrated/from-s3"))
                .unwrap();
        let cnt: i64 = cloud_db2
            .conn()
            .query_row("SELECT COUNT(*) FROM users", [], |r| r.get(0))
            .unwrap();
        assert_eq!(cnt, 3);

        let _ = std::fs::remove_dir_all(&dir);
    }
}
