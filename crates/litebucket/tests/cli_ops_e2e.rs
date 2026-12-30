//! End-to-end tests for the `litebucket` CLI operational commands:
//! - `litebucket verify --deep` and `--sample-pages` (clean + bit-flip tamper detection)
//! - `litebucket import-litestream` (real `superfly/ltx` v0.5+ snapshot + incremental frame -> Cloud VFS SQL)
//! - `litebucket replicate --metrics-addr` (`/metrics`, `/healthz`, `/ready`, live WAL sync + `SIGTERM` RPO=0 drain)

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::body::Bytes;
use axum::extract::{Path as AxumPath, Query, Request, State};
use axum::http::{HeaderMap, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::Router;
use crc::{Crc, CRC_64_GO_ISO};

const CRC64_ISO: Crc<u64> = Crc::<u64>::new(&CRC_64_GO_ISO);
const LTX_CHECKSUM_FLAG: u64 = 1u64 << 63;

struct TempDirGuard(PathBuf);
impl TempDirGuard {
    fn new(tag: &str) -> Self {
        let p = std::env::temp_dir().join(format!("lb-cli-e2e-{tag}-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&p).unwrap();
        Self(p)
    }
    fn path(&self) -> &Path {
        &self.0
    }
}
impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

type ObjectMap = BTreeMap<String, (Vec<u8>, String)>;

#[derive(Clone, Default)]
struct MockS3 {
    objects: Arc<Mutex<ObjectMap>>,
    seq: Arc<Mutex<u64>>,
    mutations: Arc<Mutex<Vec<(String, usize)>>>,
    /// Refuse to delete keys that contain this.
    undeletable: Arc<Mutex<Option<&'static str>>>,
    /// Requests with this in their path or query get no answer for as long as it is set.
    silent: Arc<Mutex<Option<&'static str>>>,
    /// The ones that are waiting, by number.
    waiting: Arc<Mutex<BTreeMap<u64, String>>>,
    /// Answer these with 503.
    refused: Arc<Mutex<Option<&'static str>>>,
}

async fn s3_silent_or_refusing(State(s3): State<MockS3>, req: Request, next: Next) -> Response {
    let asked = req.uri().to_string().replace("%2F", "/");
    let silent = || s3.silent.lock().unwrap().is_some_and(|what| asked.contains(what));
    if silent() {
        /// The client may give up, and then nothing after the wait runs.
        struct Waiting(MockS3, u64);
        impl Drop for Waiting {
            fn drop(&mut self) {
                self.0.waiting.lock().unwrap().remove(&self.1);
            }
        }
        let number = {
            let mut seq = s3.seq.lock().unwrap();
            *seq += 1;
            *seq
        };
        s3.waiting.lock().unwrap().insert(number, asked.clone());
        let _waiting = Waiting(s3.clone(), number);
        while silent() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
    if s3.refused.lock().unwrap().is_some_and(|what| asked.contains(what)) {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    next.run(req).await
}

impl MockS3 {
    async fn start(self) -> (SocketAddr, tokio::task::JoinHandle<()>) {
        let app = Router::new()
            .route(
                "/{bucket}",
                get(s3_list_or_head_bucket)
                    .head(s3_head_bucket)
                    .put(s3_create_bucket),
            )
            .route(
                "/{bucket}/{*key}",
                get(s3_get_object)
                    .head(s3_head_object)
                    .put(s3_put_object)
                    .delete(s3_delete_object),
            )
            .layer(axum::extract::DefaultBodyLimit::disable())
            .layer(axum::middleware::from_fn_with_state(self.clone(), s3_silent_or_refusing))
            .with_state(self);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (addr, handle)
    }
}

async fn s3_head_bucket() -> StatusCode {
    StatusCode::OK
}

async fn s3_create_bucket() -> StatusCode {
    StatusCode::OK
}

async fn s3_list_or_head_bucket(
    State(s3): State<MockS3>,
    Query(params): Query<BTreeMap<String, String>>,
) -> Response {
    let prefix = params.get("prefix").cloned().unwrap_or_default();
    let objs = s3.objects.lock().unwrap();
    let mut xml = String::from(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult><IsTruncated>false</IsTruncated>",
    );
    for (k, (data, etag)) in objs.iter() {
        if k.starts_with(&prefix) {
            xml.push_str(&format!(
                "<Contents><Key>{k}</Key><ETag>&#34;{etag}&#34;</ETag><Size>{}</Size></Contents>", // as MinIO writes it
                data.len()
            ));
        }
    }
    xml.push_str("</ListBucketResult>");
    (
        StatusCode::OK,
        [("content-type", "application/xml")],
        xml,
    )
        .into_response()
}

async fn s3_head_object(
    State(s3): State<MockS3>,
    AxumPath((_bucket, key)): AxumPath<(String, String)>,
) -> Response {
    let objs = s3.objects.lock().unwrap();
    if let Some((data, etag)) = objs.get(&key) {
        (
            StatusCode::OK,
            [
                ("etag", format!("\"{etag}\"")),
                ("content-length", data.len().to_string()),
            ],
        )
            .into_response()
    } else {
        StatusCode::NOT_FOUND.into_response()
    }
}

async fn s3_get_object(
    State(s3): State<MockS3>,
    AxumPath((_bucket, key)): AxumPath<(String, String)>,
    headers: HeaderMap,
) -> Response {
    let objs = s3.objects.lock().unwrap();
    let Some((data, etag)) = objs.get(&key) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    if let Some(inm) = headers.get("if-none-match").and_then(|v| v.to_str().ok())
        && inm.trim_matches('"') == etag
    {
        return StatusCode::NOT_MODIFIED.into_response();
    }
    if let Some(range) = headers.get("range").and_then(|v| v.to_str().ok())
        && let Some(spec) = range.strip_prefix("bytes=")
        && let Some((s, e)) = spec.split_once('-')
    {
        let start: usize = s.parse().unwrap_or(0);
        let end: usize = e.parse().unwrap_or(data.len().saturating_sub(1));
        if start < data.len() {
            let slice_end = (end + 1).min(data.len());
            return (
                StatusCode::PARTIAL_CONTENT,
                [
                    ("etag", format!("\"{etag}\"")),
                    (
                        "content-range",
                        format!("bytes {start}-{}/{}", slice_end - 1, data.len()),
                    ),
                ],
                data[start..slice_end].to_vec(),
            )
                .into_response();
        }
    }
    (
        StatusCode::OK,
        [("etag", format!("\"{etag}\""))],
        data.clone(),
    )
        .into_response()
}

async fn s3_put_object(
    State(s3): State<MockS3>,
    AxumPath((_bucket, key)): AxumPath<(String, String)>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    s3.mutations.lock().unwrap().push((key.clone(), body.len()));
    let mut objs = s3.objects.lock().unwrap();
    if let Some(inm) = headers.get("if-none-match").and_then(|v| v.to_str().ok())
        && inm == "*"
        && objs.contains_key(&key)
    {
        return StatusCode::PRECONDITION_FAILED.into_response();
    }
    if let Some(im) = headers.get("if-match").and_then(|v| v.to_str().ok()) {
        let expected = im.trim_matches('"');
        match objs.get(&key) {
            Some((_, cur)) if cur == expected => {}
            _ => return StatusCode::PRECONDITION_FAILED.into_response(),
        }
    }
    let mut seq = s3.seq.lock().unwrap();
    *seq += 1;
    let etag = format!("etag-{seq}");
    if let Some(copy_src) = headers.get("x-amz-copy-source").and_then(|v| v.to_str().ok()) {
        let trimmed = copy_src.trim_start_matches('/');
        let src_key = trimmed
            .split_once('/')
            .map(|(_, k)| k)
            .unwrap_or(trimmed);
        let Some((src_bytes, _)) = objs.get(src_key).cloned() else {
            return StatusCode::NOT_FOUND.into_response();
        };
        objs.insert(key, (src_bytes, etag.clone()));
        let xml = format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><CopyObjectResult><ETag>\"{etag}\"</ETag></CopyObjectResult>"
        );
        return (
            StatusCode::OK,
            [
                ("content-type", "application/xml".to_string()),
                ("etag", format!("\"{etag}\"")),
            ],
            xml,
        )
            .into_response();
    }
    objs.insert(key, (body.to_vec(), etag.clone()));
    (StatusCode::OK, [("etag", format!("\"{etag}\""))]).into_response()
}

async fn s3_delete_object(
    State(s3): State<MockS3>,
    AxumPath((_bucket, key)): AxumPath<(String, String)>,
) -> StatusCode {
    if s3.undeletable.lock().unwrap().is_some_and(|part| key.contains(part)) {
        return StatusCode::FORBIDDEN;
    }
    s3.mutations.lock().unwrap().push((key.clone(), 0));
    s3.objects.lock().unwrap().remove(&key);
    StatusCode::NO_CONTENT
}

fn cli_cmd(endpoint: &str) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_litebucket"));
    cmd.env("AWS_ENDPOINT_URL", endpoint)
        .env("AWS_REGION", "us-east-1")
        .env("AWS_ACCESS_KEY_ID", "test-ak")
        .env("AWS_SECRET_ACCESS_KEY", "test-sk")
        .env("AWS_USE_PATH_STYLE_ENDPOINT", "true")
        .env("LITEBUCKET_BUCKET", "test-bucket")
        .env_remove("LITEBUCKET_ENCRYPTION_KEY")
        .env_remove("DATABASE_URL");
    cmd
}

fn put_uvarint(dst: &mut Vec<u8>, mut x: u64) {
    while x >= 0x80 {
        dst.push((x as u8) | 0x80);
        x >>= 7;
    }
    dst.push(x as u8);
}

fn superfly_page_checksum(pgno: u32, page: &[u8]) -> u64 {
    let mut digest = CRC64_ISO.digest();
    digest.update(&pgno.to_be_bytes());
    digest.update(page);
    LTX_CHECKSUM_FLAG | digest.finalize()
}

/// Encode a standards-compliant `superfly/ltx` v0.5+ file (raw pages + varint page index + CRC trailer).
fn build_superfly_ltx_file(
    page_size: u32,
    commit: u32,
    min_txid: u64,
    max_txid: u64,
    pre_apply_checksum: u64,
    post_apply_checksum: u64,
    pages: &[(u32, &[u8])],
) -> Vec<u8> {
    let mut out = Vec::new();
    // 100-byte header
    out.extend_from_slice(b"LTX1");
    out.extend_from_slice(&0u32.to_be_bytes()); // flags = 0 (uncompressed)
    out.extend_from_slice(&page_size.to_be_bytes());
    out.extend_from_slice(&commit.to_be_bytes());
    out.extend_from_slice(&min_txid.to_be_bytes());
    out.extend_from_slice(&max_txid.to_be_bytes());
    out.extend_from_slice(&1_700_000_000_000i64.to_be_bytes()); // timestamp ms
    out.extend_from_slice(&pre_apply_checksum.to_be_bytes());
    out.extend_from_slice(&0u32.to_be_bytes()); // wal_offset
    out.extend_from_slice(&0u32.to_be_bytes()); // wal_size
    out.extend_from_slice(&0u32.to_be_bytes()); // wal_salt1
    out.extend_from_slice(&0u32.to_be_bytes()); // wal_salt2
    out.extend_from_slice(&0u64.to_be_bytes()); // node_id
    out.resize(100, 0);

    let mut index_entries: Vec<(u32, usize, usize)> = Vec::new();
    for &(pgno, data) in pages {
        let offset = out.len();
        out.extend_from_slice(&pgno.to_be_bytes());
        out.extend_from_slice(&0u16.to_be_bytes()); // page flags = 0 (raw page)
        out.extend_from_slice(data);
        index_entries.push((pgno, offset, 6 + data.len()));
    }
    // End of page block marker (6-byte zero page header: pgno=0, flags=0)
    out.extend_from_slice(&[0u8; 6]);

    let idx_start = out.len();
    for (pgno, off, sz) in index_entries {
        put_uvarint(&mut out, pgno as u64);
        put_uvarint(&mut out, off as u64);
        put_uvarint(&mut out, sz as u64);
    }
    put_uvarint(&mut out, 0);
    let idx_size = (out.len() - idx_start) as u64;
    out.extend_from_slice(&idx_size.to_be_bytes());

    // Trailer: post_apply_checksum (8B) + file CRC-64-GO-ISO (8B)
    out.extend_from_slice(&post_apply_checksum.to_be_bytes());
    let mut d = CRC64_ISO.digest();
    d.update(&out);
    let file_checksum = LTX_CHECKSUM_FLAG | d.finalize();
    out.extend_from_slice(&file_checksum.to_be_bytes());
    out
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cli_verify_deep_detects_clean_and_corrupted_chunks() {
    let s3 = MockS3::default();
    let (addr, _srv) = s3.clone().start().await;
    let endpoint = format!("http://{addr}");
    let tmp = TempDirGuard::new("verify-deep");

    // Create a local SQLite DB with enough rows to span multiple pages
    let db_path = tmp.path().join("source.sqlite3");
    {
        let conn = rusqlite::Connection::open(&db_path).unwrap();
        conn.execute_batch(
            "CREATE TABLE items (id INTEGER PRIMARY KEY, payload TEXT NOT NULL);",
        )
        .unwrap();
        for i in 1..=800i64 {
            conn.execute(
                "INSERT INTO items VALUES (?1, ?2)",
                (i, format!("row-{i}-{}", "x".repeat(400))),
            )
            .unwrap();
        }
    }

    // Push to mock S3, then compact so manifest.json + snapshots/ + db_checksum are materialized
    let push_out = cli_cmd(&endpoint)
        .args(["push", "--prefix", "e2e/verify", db_path.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(
        push_out.status.success(),
        "push failed: {}",
        String::from_utf8_lossy(&push_out.stderr)
    );

    let compact_out = cli_cmd(&endpoint)
        .args(["compact", "--prefix", "e2e/verify"])
        .output()
        .unwrap();
    assert!(
        compact_out.status.success(),
        "compact failed: {}",
        String::from_utf8_lossy(&compact_out.stderr)
    );

    // 1. Full zero-disk deep verify must succeed & match manifest rolling db_checksum
    let deep_out = cli_cmd(&endpoint)
        .args(["verify", "--prefix", "e2e/verify", "--deep"])
        .output()
        .unwrap();
    assert!(
        deep_out.status.success(),
        "verify --deep failed: {}",
        String::from_utf8_lossy(&deep_out.stderr)
    );
    let deep_json: serde_json::Value = serde_json::from_slice(&deep_out.stdout).unwrap();
    assert_eq!(deep_json["ok"], true, "deep_json={deep_json}");
    assert_eq!(deep_json["mode"], "deep_full");
    assert_eq!(deep_json["manifest_checksum_matched"], true);
    assert_eq!(deep_json["sqlite_header_ok"], true);
    assert!(deep_json["pages_verified"].as_u64().unwrap() >= 5);

    // 2. Sampled deep verify must also succeed
    let sample_out = cli_cmd(&endpoint)
        .args([
            "verify",
            "--prefix",
            "e2e/verify",
            "--deep",
            "--sample-pages",
            "2",
        ])
        .output()
        .unwrap();
    assert!(sample_out.status.success());
    let sample_json: serde_json::Value = serde_json::from_slice(&sample_out.stdout).unwrap();
    assert_eq!(sample_json["ok"], true, "sample_json={sample_json}");
    assert_eq!(sample_json["mode"], "deep_sampled");
    let sampled_pages = sample_json["pages_verified"].as_u64().unwrap();
    let total_pages = deep_json["commit_pages"].as_u64().unwrap();
    assert!(
        (2..total_pages).contains(&sampled_pages),
        "expected sampled pages in 2..{total_pages}, got {sampled_pages}"
    );

    // 3. Bit-flip a byte inside the snapshot chunk (`.ltx`, not optional `.lbp` boot_pack) in S3 -> verify --deep MUST catch it!
    {
        let mut objs = s3.objects.lock().unwrap();
        let target_key = objs
            .keys()
            .find(|k| k.starts_with("e2e/verify/snapshots/") && k.ends_with(".ltx"))
            .or_else(|| objs.keys().find(|k| k.starts_with("e2e/verify/ltx/")))
            .expect("snapshot or ltx object must exist")
            .clone();
        let (bytes, _) = objs.get_mut(&target_key).unwrap();
        let mid = bytes.len() / 2;
        bytes[mid] ^= 0xFF;
    }

    let bad_out = cli_cmd(&endpoint)
        .args(["verify", "--prefix", "e2e/verify", "--deep"])
        .output()
        .unwrap();
    assert!(
        !bad_out.status.success(),
        "corrupted snapshot must fail verify --deep, stdout={}",
        String::from_utf8_lossy(&bad_out.stdout)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cli_import_litestream_from_dir_then_verify_and_query_sql() {
    let s3 = MockS3::default();
    let (addr, _srv) = s3.clone().start().await;
    let endpoint = format!("http://{addr}");
    let tmp = TempDirGuard::new("import-ls");

    // Build two SQLite states (tx1 snapshot, tx2 incremental update)
    let db_path = tmp.path().join("ls.sqlite3");
    {
        let conn = rusqlite::Connection::open(&db_path).unwrap();
        conn.execute_batch(
            "PRAGMA page_size = 4096;
             CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT NOT NULL);
             INSERT INTO notes VALUES (1, 'from-litestream-tx1');",
        )
        .unwrap();
    }
    let img1 = std::fs::read(&db_path).unwrap();
    assert_eq!(img1.len() % 4096, 0);
    let n1 = (img1.len() / 4096) as u32;

    {
        let conn = rusqlite::Connection::open(&db_path).unwrap();
        conn.execute(
            "INSERT INTO notes VALUES (2, 'from-litestream-tx2-delta')",
            [],
        )
        .unwrap();
    }
    let img2 = std::fs::read(&db_path).unwrap();
    let n2 = (img2.len() / 4096) as u32;

    // Encode superfly/ltx snapshot tx1 and incremental tx2 into a Litestream v0.5 directory
    let ls_dir = tmp.path().join("litestream-replica").join("0000");
    std::fs::create_dir_all(&ls_dir).unwrap();

    let pages1: Vec<(u32, &[u8])> = (1..=n1)
        .map(|pg| {
            let off = ((pg - 1) as usize) * 4096;
            (pg, &img1[off..off + 4096])
        })
        .collect();
    let mut cksum1 = 0u64;
    for &(pg, data) in &pages1 {
        cksum1 ^= superfly_page_checksum(pg, data);
    }
    let ltx1 = build_superfly_ltx_file(4096, n1, 1, 1, 0, cksum1, &pages1);
    std::fs::write(
        ls_dir.join("0000000000000001-0000000000000001.ltx"),
        &ltx1,
    )
    .unwrap();

    let mut delta_pages: Vec<(u32, &[u8])> = Vec::new();
    let mut cksum2 = 0u64;
    for pg in 1..=n2 {
        let off = ((pg - 1) as usize) * 4096;
        let p2 = &img2[off..off + 4096];
        cksum2 ^= superfly_page_checksum(pg, p2);
        let changed = if pg <= n1 {
            &img1[off..off + 4096] != p2
        } else {
            true
        };
        if changed {
            delta_pages.push((pg, p2));
        }
    }
    let ltx2 = build_superfly_ltx_file(4096, n2, 2, 2, cksum1, cksum2, &delta_pages);
    std::fs::write(
        ls_dir.join("0000000000000002-0000000000000002.ltx"),
        &ltx2,
    )
    .unwrap();

    // Run `litebucket import-litestream`
    let imp_out = cli_cmd(&endpoint)
        .args([
            "import-litestream",
            "--from",
            tmp.path().join("litestream-replica").to_str().unwrap(),
            "--to",
            "migrated/app",
        ])
        .output()
        .unwrap();
    assert!(
        imp_out.status.success(),
        "import-litestream failed: {}",
        String::from_utf8_lossy(&imp_out.stderr)
    );
    let imp_json: serde_json::Value = serde_json::from_slice(&imp_out.stdout).unwrap();
    assert_eq!(imp_json["integrity_check"], "ok", "imp_json={imp_json}");
    assert_eq!(imp_json["files_replayed"], 2);
    assert_eq!(imp_json["source_max_txid"], 2);

    // Run `litebucket verify --deep` on imported prefix
    let ver_out = cli_cmd(&endpoint)
        .args(["verify", "--prefix", "migrated/app", "--deep"])
        .output()
        .unwrap();
    assert!(
        ver_out.status.success(),
        "verify --deep after import failed: {}",
        String::from_utf8_lossy(&ver_out.stderr)
    );

    // Query directly via Cloud VFS (`litebucket sql`)
    let sql_out = cli_cmd(&endpoint)
        .args([
            "sql",
            "--prefix",
            "migrated/app",
            "SELECT id, body FROM notes ORDER BY id",
        ])
        .output()
        .unwrap();
    assert!(
        sql_out.status.success(),
        "sql after import failed: {}",
        String::from_utf8_lossy(&sql_out.stderr)
    );
    let sql_json: serde_json::Value = serde_json::from_slice(&sql_out.stdout).unwrap();
    assert_eq!(sql_json["row_count"], 2);
    assert_eq!(sql_json["rows"][0]["body"], "from-litestream-tx1");
    assert_eq!(sql_json["rows"][1]["body"], "from-litestream-tx2-delta");
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cli_replicate_metrics_healthz_ready_and_sigterm_rpo_zero() {
    let s3 = MockS3::default();
    let (addr, _srv) = s3.clone().start().await;
    let endpoint = format!("http://{addr}");
    let tmp = TempDirGuard::new("replicate-metrics");

    let db_path = tmp.path().join("app.sqlite3");
    let conn = rusqlite::Connection::open(&db_path).unwrap();
    conn.execute_batch(
        "PRAGMA journal_mode = WAL;
         CREATE TABLE events (id INTEGER PRIMARY KEY, msg TEXT NOT NULL);
         INSERT INTO events VALUES (1, 'boot-event');",
    )
    .unwrap();

    let metrics_addr = format!("127.0.0.1:{}", ports::port());

    let mut child = cli_cmd(&endpoint)
        .args([
            "replicate",
            "--db",
            &format!("{}=e2e/rep", db_path.display()),
            "--interval-ms",
            "100",
            "--metrics-addr",
            &metrics_addr,
            "--max-lag-secs",
            "30",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();

    let http = reqwest::Client::new();
    let base = format!("http://{metrics_addr}");

    // Wait for /healthz and /ready to come up (200 OK)
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut ready_ok = false;
    let mut last_status = None;
    while Instant::now() < deadline {
        if let Some(status) = child.try_wait().unwrap() {
            let out = child.wait_with_output().unwrap();
            panic!(
                "litebucket replicate exited prematurely ({status}):\nstdout={}\nstderr={}",
                String::from_utf8_lossy(&out.stdout),
                String::from_utf8_lossy(&out.stderr),
            );
        }
        if let Ok(resp) = http.get(format!("{base}/ready")).send().await {
            last_status = Some(resp.status());
            if resp.status() == StatusCode::OK {
                ready_ok = true;
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    if !ready_ok {
        let _ = child.kill();
        let out = child.wait_with_output().unwrap();
        panic!(
            "litebucket replicate /ready never became 200 OK (last_status={last_status:?}):\nstdout={}\nstderr={}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr),
        );
    }

    let healthz = http.get(format!("{base}/healthz")).send().await.unwrap();
    assert_eq!(healthz.status(), StatusCode::OK);

    // Insert a second row and wait for incremental WAL sync to appear in /metrics
    conn.execute("INSERT INTO events VALUES (2, 'live-wal-event')", [])
        .unwrap();
    let mut metrics_body = String::new();
    let sync_deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < sync_deadline {
        let resp = http.get(format!("{base}/metrics")).send().await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        metrics_body = resp.text().await.unwrap();
        if metrics_body.contains("litebucket_wal_prefix_txid{prefix=\"e2e/rep\"} 2")
            || metrics_body.contains("litebucket_wal_prefix_txid{prefix=\"e2e/rep\"} 3")
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(80)).await;
    }
    assert!(
        metrics_body.contains("litebucket_wal_prefix_txid{prefix=\"e2e/rep\"}"),
        "missing prefix_txid gauge in /metrics:\n{metrics_body}"
    );
    assert!(
        metrics_body.contains("litebucket_wal_syncs_total "),
        "missing syncs_total counter in /metrics:\n{metrics_body}"
    );
    assert!(
        metrics_body.contains("litebucket_wal_bytes_uploaded_total "),
        "missing bytes_uploaded_total in /metrics:\n{metrics_body}"
    );
    assert!(
        metrics_body.contains("litebucket_wal_lag_seconds "),
        "missing lag_seconds in /metrics:\n{metrics_body}"
    );

    // Write a final row right before SIGTERM to verify RPO=0 drain!
    conn.execute("INSERT INTO events VALUES (3, 'final-rpo-zero-event')", [])
        .unwrap();
    drop(conn);

    unsafe {
        libc::kill(child.id() as libc::pid_t, libc::SIGTERM);
    }
    let out = child.wait_with_output().unwrap();
    assert!(
        out.status.success(),
        "replicate did not exit cleanly on SIGTERM: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    // Verify all 3 rows exist in S3 via `litebucket sql`!
    let sql_out = cli_cmd(&endpoint)
        .args([
            "sql",
            "--prefix",
            "e2e/rep",
            "SELECT id, msg FROM events ORDER BY id",
        ])
        .output()
        .unwrap();
    assert!(
        sql_out.status.success(),
        "sql after replicate drain failed: {}",
        String::from_utf8_lossy(&sql_out.stderr)
    );
    let sql_json: serde_json::Value = serde_json::from_slice(&sql_out.stdout).unwrap();
    assert_eq!(sql_json["row_count"], 3);
    assert_eq!(sql_json["rows"][0]["msg"], "boot-event");
    assert_eq!(sql_json["rows"][1]["msg"], "live-wal-event");
    assert_eq!(sql_json["rows"][2]["msg"], "final-rpo-zero-event");
}

#[cfg(unix)]
async fn until(what: &str, mut is_so: impl FnMut() -> bool) {
    let begun = Instant::now();
    while !is_so() {
        assert!(begun.elapsed() < Duration::from_secs(60), "never happened: {what}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// systemd and Docker often start a program with 1,024 open files, and each database costs about four. With 300 customers, nobody's new
/// rows were backed up any more.
#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replicate_opens_as_many_files_as_it_may_and_its_command_gets_the_given_limit() {
    use std::os::unix::process::CommandExt;
    let (addr, _srv) = MockS3::default().start().await;
    let tmp = TempDirGuard::new("open-files");
    for n in 0..20 {
        let db = rusqlite::Connection::open(tmp.path().join(format!("t{n}.sqlite3"))).unwrap();
        db.execute_batch("PRAGMA journal_mode = WAL; CREATE TABLE t (v)").unwrap();
    }
    let mut own = libc::rlimit { rlim_cur: 0, rlim_max: 0 };
    // SAFETY: it only writes to the struct that it gets.
    assert_eq!(unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut own) }, 0);
    for command in [["--", "sh", "-c"].as_slice(), &["--exec"]] {
        // 20 databases need 320 to keep their connections, and 640 with all uploads that go on. And never more than 65,536, also where the system allows it.
        for hard in [own.rlim_max, 512, 319] {
            let ours = hard.min(65_536);
            let mut replicate = cli_cmd(&format!("http://{addr}"));
            replicate.args(["replicate", "--tenants-dir"]).arg(tmp.path()).args(command);
            replicate.arg("echo its own: $(ulimit -Sn) $(ulimit -Hn), ours: $(grep 'open files' /proc/$PPID/limits)");
            // SAFETY: `setrlimit` may be called between fork and exec.
            unsafe {
                replicate.pre_exec(move || {
                    match libc::setrlimit(libc::RLIMIT_NOFILE, &libc::rlimit { rlim_cur: 128, rlim_max: hard }) {
                        0 => Ok(()),
                        _ => Err(std::io::Error::last_os_error()),
                    }
                })
            };
            let out = tokio::task::spawn_blocking(move || replicate.output()).await.unwrap().unwrap();
            let (said, warned) = (String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr));
            assert!(out.status.success(), "{said}{warned}");
            assert!(said.contains(&format!("its own: 128 {hard}, ours: Max open files {ours} {hard} files")), "{said}{warned}");
            let line = "[litebucket] TOO FEW OPEN FILES ARE ALLOWED HERE for 20 databases: enough for 19, and all of them need 640 files.";
            assert_eq!(warned.matches(line).count(), usize::from(hard < 320), "{warned}");
            assert_eq!(warned.matches("OPEN FILES").count(), usize::from(hard < 320), "{warned}");
        }
    }
}

/// `litebucket replicate` for the databases `e2e/db0`, `e2e/db1`, ..., with its endpoints.
#[cfg(unix)]
struct Replicate {
    s3: MockS3,
    process: std::process::Child,
    dbs: Vec<PathBuf>,
    stderr: PathBuf,
}

#[cfg(unix)]
impl Replicate {
    async fn start(s3: &MockS3, tmp: &TempDirGuard, databases: usize, args: &[&str]) -> Self {
        Self::start_with_limit(s3, tmp, databases, args, "30000").await
    }
    /// `limit`: how many milliseconds it waits for an answer to one request
    async fn start_with_limit(s3: &MockS3, tmp: &TempDirGuard, databases: usize, args: &[&str], limit: &str) -> Self {
        let (addr, _srv) = s3.clone().start().await;
        let dbs: Vec<_> = (0..databases).map(|n| tmp.path().join(format!("db{n}.sqlite3"))).collect();
        let targets = dbs.iter().enumerate().map(|(n, db)| format!("{}=e2e/db{n}", db.display()));
        let stderr = tmp.path().join("stderr");
        let process = cli_cmd(&format!("http://{addr}"))
            .args(["replicate", "--interval-ms", "50", "--metrics-addr", "127.0.0.1:0"])
            .args(targets.flat_map(|target| ["--db".to_string(), target]))
            .args(args)
            .env("S3_REQUEST_TIMEOUT_MS", limit)
            .env("RUST_LOG", "info")
            .stdout(Stdio::null())
            .stderr(std::fs::File::create(&stderr).unwrap())
            .spawn()
            .unwrap();
        Self { s3: s3.clone(), process, dbs, stderr }
    }
    fn write(&self) {
        for db in &self.dbs {
            let db = rusqlite::Connection::open(db).unwrap();
            db.execute_batch("PRAGMA journal_mode = WAL; CREATE TABLE IF NOT EXISTS t (v); INSERT INTO t VALUES (1)").unwrap();
        }
    }
    /// From now on, requests with this in them get no answer. Returns the first one that waits.
    async fn silence(&self, what: &'static str) -> (u64, String) {
        *self.s3.silent.lock().unwrap() = Some(what);
        self.somebody_waits().await
    }
    async fn somebody_waits(&self) -> (u64, String) {
        let mut first = None;
        until("a request waits", || {
            first = self.s3.waiting.lock().unwrap().iter().next().map(|(number, asked)| (*number, asked.clone()));
            first.is_some()
        })
        .await;
        first.unwrap()
    }
    fn speak_again(&self) {
        *self.s3.silent.lock().unwrap() = None;
    }
    /// `None` until it serves them. A port that this test had picked for it could be taken again by then.
    fn url(&self, path: &str) -> Option<String> {
        let said = std::fs::read_to_string(&self.stderr).unwrap();
        let port = said.split_once("serving /metrics")?.1.split_once("127.0.0.1:")?.1;
        Some(format!("http://127.0.0.1:{}{path}", port.split_once(|c: char| !c.is_ascii_digit())?.0))
    }
    async fn ask(&self, path: &str, limit: Duration) -> Option<(u16, String)> {
        let answer = reqwest::Client::new().get(self.url(path)?).timeout(limit).send().await.ok()?;
        Some((answer.status().as_u16(), answer.text().await.ok()?))
    }
    /// A full machine can be late once, but whoever waits for the bucket is late every time.
    async fn at_once(&self, path: &str) -> (u16, String) {
        for _ in 0..10 {
            if let Some(answer) = self.ask(path, Duration::from_millis(100)).await {
                return answer;
            }
        }
        panic!("{path} waits for the bucket");
    }
    fn sigterm(&self) {
        unsafe { libc::kill(self.process.id() as libc::pid_t, libc::SIGTERM) };
    }
    fn said(&self, what: &str) -> bool {
        std::fs::read_to_string(&self.stderr).unwrap().contains(what)
    }
    fn exit_code(&mut self) -> Option<i32> {
        self.process.wait().unwrap().code()
    }
    async fn until(&self, path: &str, status: u16) {
        let begun = Instant::now();
        while self.ask(path, Duration::from_secs(1)).await.is_none_or(|(now, _)| now != status) {
            assert!(begun.elapsed() < Duration::from_secs(30), "{path} never said {status}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    async fn until_metrics(&self, line: &str) -> String {
        let begun = Instant::now();
        loop {
            let metrics = self.ask("/metrics", Duration::from_secs(1)).await.unwrap_or_default().1;
            if metrics.lines().any(|there| there == line) {
                return metrics;
            }
            assert!(begun.elapsed() < Duration::from_secs(30), "/metrics never said {line}:\n{metrics}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

#[cfg(unix)]
impl Drop for Replicate {
    fn drop(&mut self) {
        self.speak_again();
        let _ = self.process.kill();
        let _ = self.process.wait();
        if std::thread::panicking() {
            eprintln!("it said:\n{}", std::fs::read_to_string(&self.stderr).unwrap());
        }
    }
}

/// A nightly `--once` said OK although a customer had no backup. With many customers that have an entry of their own, it took too long.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cli_replicate_names_the_customers_without_a_backup() {
    let s3 = MockS3::default();
    let (addr, _srv) = s3.clone().start().await;
    let tmp = TempDirGuard::new("replicate-left-out");
    let tenants = tmp.path().join("tenants");
    std::fs::create_dir(&tenants).unwrap();
    let make = |name: &str| {
        let path = tenants.join(name);
        rusqlite::Connection::open(&path).unwrap().execute_batch("PRAGMA journal_mode = WAL; CREATE TABLE t (v); INSERT INTO t VALUES (1)").unwrap();
        path.to_str().unwrap().to_string()
    };
    let run = |dbs: &[String]| {
        let mut cmd = cli_cmd(&format!("http://{addr}"));
        cmd.args(["replicate", "--once", "--prefix-root", "app", "--tenants-dir"]).arg(&tenants).args(dbs.iter().flat_map(|db| ["--db", db]));
        let out = cmd.output().unwrap();
        (out.status.code(), String::from_utf8_lossy(&out.stderr).into_owned())
    };
    let is_there = |prefix: &str| s3.objects.lock().unwrap().keys().any(|key| key.contains(&format!("{prefix}/ltx/")));
    make("acme.sqlite3");
    std::fs::create_dir(tenants.join("beta")).unwrap();
    let cache = ["beta/main.sqlite3", "beta/cache.sqlite3"].map(make)[1].clone();
    let (code, said) = run(&[]);
    assert!(code == Some(0) && is_there("app/acme") && is_there("app/beta") && !said.contains("NO BACKUP"), "{said}");
    assert!(said.contains(&format!("These are not: {cache}.")), "{said}");

    let [dotted, second] = ["shop.example.com.sqlite3", "ACME.sqlite"].map(make);
    let (code, said) = run(&[]);
    assert_eq!((code, said.matches("NO BACKUP of ").count()), (Some(1), 2), "{said}");
    // What the lines say, typed in.
    let example = |path: &str| said.split_once(&format!("for example {path}=")).unwrap().1.split_once(':').unwrap().0.to_string();
    let own = [&dotted, &second].map(|path| format!("{path}={}", example(path)));
    let (code, said) = run(&own);
    assert!(code == Some(0) && !said.contains("NO BACKUP"), "{said}");
    assert!(own.iter().all(|db| is_there(db.rsplit_once('=').unwrap().1)), "{own:?}");

    // The first of the two with one place is gone. The second one still doesn't get it by itself, but the line says how.
    std::fs::remove_file(tenants.join("acme.sqlite3")).unwrap();
    let (code, said) = run(&own[..1]);
    assert!(code == Some(1) && said.contains("another file, which is gone: app/acme."), "{said}");
    std::fs::remove_file(said.split_once(", delete ").unwrap().1.split_once(", and start it again").unwrap().0).unwrap();
    let (code, said) = run(&own[..1]);
    assert!(code == Some(0) && !said.contains("NO BACKUP"), "{said}");
}

/// `--db` with a typo: no backup was ever made, and `replicate` ended with "completed cleanly" and 0.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replicate_names_a_given_file_that_isnt_there() {
    let s3 = MockS3::default();
    let (addr, _srv) = s3.clone().start().await;
    let tmp = TempDirGuard::new("replicate-typo");
    let root = std::fs::canonicalize(tmp.path()).unwrap();
    let folder = move |name: &str, files: &[&str]| {
        let dir = root.join(name);
        for folder in ["tenants", "closed"] {
            std::fs::create_dir_all(dir.join(folder)).unwrap();
        }
        for file in files {
            rusqlite::Connection::open(dir.join(file)).unwrap().execute_batch("PRAGMA journal_mode = WAL; CREATE TABLE t (v); INSERT INTO t VALUES (1)").unwrap();
        }
        dir
    };
    // Where, what's there, the options, and after how many seconds somebody ends it. Then: its code, how many lines while it runs and at the end, and whether
    // it says that all went well.
    #[allow(clippy::type_complexity)]
    let cases: [(&str, &[&str], &[&str], u64, i32, usize, usize, bool); 12] = [
        ("typo", &["app.sqlite3"], &["--db", "ap.sqlite3=e2e/typo"], 12, 1, 1, 1, false),
        ("one-of-two", &["app.sqlite3"], &["--db", "app.sqlite3=e2e/right", "--db", "ap.sqlite3=e2e/wrong"], 12, 0, 1, 1, false),
        ("right", &["app.sqlite3"], &["--db", "app.sqlite3=e2e/alone"], 12, 0, 0, 0, true),
        ("soon", &[], &["--db", "app.sqlite3=e2e/soon"], 12, 0, 0, 0, true),
        ("later", &[], &["--db", "ap.sqlite3=e2e/later"], 16, 0, 1, 0, true),
        ("once", &[], &["--once", "--db", "ap.sqlite3=e2e/once"], 60, 0, 0, 1, false),
        ("the-app-fails", &[], &["--db", "ap.sqlite3=e2e/fails", "--", "sh", "-c", "exit 3"], 60, 3, 0, 1, false),
        ("the-app-is-done", &[], &["--db", "ap.sqlite3=e2e/done", "--", "true"], 60, 1, 0, 1, false),
        ("the-app-takes-3-s", &[], &["--db", "ap.sqlite3=e2e/slow", "--", "sh", "-c", "trap 'sleep 3; exit 0' TERM; while :; do sleep 0.1; done"], 12, 1, 1, 1, false),
        ("not-allowed", &["closed/app.sqlite3"], &["--db", "closed/app.sqlite3=e2e/closed"], 12, 1, 1, 1, false),
        ("only-tenants", &["tenants/acme.sqlite3"], &["."], 12, 0, 0, 0, true),
        ("wrong-folder", &[], &["."], 12, 0, 1, 1, false),
    ];
    tokio::task::spawn_blocking(move || {
        std::thread::scope(|scope| {
            for (name, files, options, seconds, code, while_it_runs, at_the_end, well) in cases {
                let (folder, addr) = (&folder, &addr);
                scope.spawn(move || {
                    let dir = folder(name, files);
                    let may = |mode| std::fs::set_permissions(dir.join("closed"), std::os::unix::fs::PermissionsExt::from_mode(mode)).unwrap();
                    may(0);
                    if name == "not-allowed" && std::fs::read_dir(dir.join("closed")).is_ok() {
                        return may(0o700); // `root` may do everything
                    }
                    let mut cmd = cli_cmd(&format!("http://{addr}"));
                    cmd.current_dir(&dir).env("LITEBUCKET_PREFIX_ROOT", format!("e2e/{name}")).args(["replicate", "--interval-ms", "100"]).args(options);
                    let child = cmd.stdout(std::process::Stdio::null()).stderr(std::process::Stdio::piped()).spawn().unwrap();
                    let pid = child.id() as i32;
                    let ended = std::thread::spawn(move || child.wait_with_output().unwrap());
                    let began = std::time::Instant::now();
                    while !ended.is_finished() && began.elapsed().as_secs() < seconds {
                        std::thread::sleep(std::time::Duration::from_millis(50));
                        // The app makes it: before the line comes, or after that.
                        for (what, after, file) in [("soon", 2, "app.sqlite3"), ("later", 13, "ap.sqlite3")] {
                            if name == what && began.elapsed().as_secs() >= after && !dir.join(file).exists() {
                                folder(name, &[file]);
                            }
                        }
                    }
                    if !ended.is_finished() {
                        // SAFETY: a signal to our own child, which nobody has waited for yet.
                        unsafe { libc::kill(pid, libc::SIGTERM) };
                    }
                    let out = ended.join().unwrap();
                    let said = String::from_utf8_lossy(&out.stderr).into_owned();
                    may(0o700);
                    let (missing, why) = match name {
                        "not-allowed" => ("closed/app.sqlite3", "it can't be read (Permission denied (os error 13))"),
                        "wrong-folder" => ("production.sqlite3", "there's no such file"),
                        _ => ("ap.sqlite3", "there's no such file"),
                    };
                    let line = format!("NO BACKUP of '{}': {why}", dir.join(missing).display());
                    let (yet, all) = (said.matches("The backup begins by itself").count(), said.matches(&line).count());
                    assert_eq!((out.status.code(), yet, all - yet, said.contains("completed cleanly")), (Some(code), while_it_runs, at_the_end, well), "{name}: {said}");
                    assert_eq!((all, at_the_end), (said.matches("NO BACKUP").count(), said.matches("so nothing of it was backed up").count()), "{name}: {said}");
                });
            }
        });
    })
    .await
    .unwrap();
    let is_there = |prefix: &str| s3.objects.lock().unwrap().keys().any(|key| key.contains(&format!("{prefix}/ltx/")));
    assert_eq!(["e2e/right", "e2e/alone", "e2e/soon", "e2e/later", "e2e/only-tenants/tenants/acme", "e2e/typo", "e2e/wrong", "e2e/closed"].map(is_there), [true, true, true, true, true, false, false, false]);
}

/// `replicate storage` leaves out the queue, and `replicate storage --db storage/jobs.sqlite3` leaves out `production.sqlite3` and all tenants. Nobody said so.
/// What the line says is typed in a new shell and another folder. Then all of it is backed up, and what was backed up before goes on where it was.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replicate_says_what_a_folder_leaves_out() {
    let s3 = MockS3::default();
    let (addr, _srv) = s3.clone().start().await;
    let tmp = TempDirGuard::new("replicate-folder");
    let root = std::fs::canonicalize(tmp.path()).unwrap();
    let endpoint = format!("http://{addr}");
    tokio::task::spawn_blocking(move || {
        for (name, options, before, left_out) in [
            ("folder", "storage", ["production", "tenants/acme"].as_slice(), ["jobs", "production_queue"].as_slice()),
            ("beside", "storage --db storage/jobs.sqlite3=beside/jobs", &["jobs"], &["production", "production_queue"]),
            ("nothing", "storage --db storage/production.sqlite3=nothing/production --db storage/jobs.sqlite3=nothing/jobs --db storage/production_queue.sqlite3=nothing/queue --tenants-dir storage/tenants --prefix-root nothing/tenants", &["production", "jobs", "queue", "tenants/acme"], &[]),
        ] {
            let dir = root.join(format!("it's {name}"));
            std::fs::create_dir_all(dir.join("storage/tenants")).unwrap();
            for file in ["production", "production_queue", "production_cache", "jobs", "tenants/acme"] {
                let db = rusqlite::Connection::open(dir.join(format!("storage/{file}.sqlite3"))).unwrap();
                db.execute_batch("PRAGMA journal_mode = WAL; CREATE TABLE t (v); INSERT INTO t VALUES (1)").unwrap();
            }
            // One pass with these options, typed in `from`. What it said, which places it has uploaded something to, and to which of them a whole database.
            let replicate = |options: &str, from: &std::path::Path| {
                let mut cmd = Command::new("sh");
                let like = cli_cmd(&endpoint);
                for (key, value) in like.get_envs() {
                    match value {
                        Some(value) => cmd.env(key, value),
                        None => cmd.env_remove(key),
                    };
                }
                let program = litebucket_vfs::in_quotes(env!("CARGO_BIN_EXE_litebucket"));
                let out = cmd.args(["-c", &format!("{program} replicate --once {options}")]).env("LITEBUCKET_PREFIX_ROOT", name).current_dir(from).output().unwrap();
                let said = String::from_utf8(out.stderr).unwrap();
                assert!(out.status.success(), "{name}: {said}");
                let reports: Vec<_> = String::from_utf8(out.stdout).unwrap().lines().map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap()).collect();
                let places = |only_whole: bool| {
                    let which = reports.iter().filter(|report| report["bytes_uploaded"] != 0 && (!only_whole || report["mode"] == "bootstrap"));
                    let mut places: Vec<_> = which.map(|report| report["prefix"].as_str().unwrap().strip_prefix(&format!("{name}/")).unwrap().to_string()).collect();
                    places.sort();
                    places
                };
                (said, places(false), places(true))
            };
            let mut places = before.to_vec();
            places.sort();
            let (said, uploaded, _) = replicate(options, &dir);
            assert_eq!(uploaded, places, "{name}: {said}");
            let files = left_out.iter().map(|file| format!("{}/storage/{file}.sqlite3", dir.display())).map(|file| litebucket_vfs::in_quotes(&file)).collect::<Vec<_>>().join(", ");
            let folder = litebucket_vfs::in_quotes(&format!("{}/storage", dir.display()));
            let no_effect = format!("beside --db or --tenants-dir, the folder {folder} has no effect");
            let line = match name {
                "folder" => format!("[litebucket] NO BACKUP of {files}: a folder only means production.sqlite3 and the tenants in it. To back up all of it, write this instead of the folder"),
                "beside" => format!("[litebucket] NO BACKUP of {files}, 1 database(s) in {}: {no_effect}. To back up all of it, write this instead of the folder, --db", folder.replace("storage'", "storage/tenants'")),
                _ => format!("[litebucket] {no_effect}\n"),
            };
            assert!(said.contains(&line) && !said.contains("production_cache"), "{name}: {said}\n{line}");
            let Some((_, all)) = said.split_once("and leave the rest as it is: ") else {
                assert_eq!(name, "nothing", "{said}");
                continue;
            };
            // The app goes on writing, and each new row has to get there.
            let files = ["jobs", "production", "production_queue", "tenants/acme"];
            for file in files {
                rusqlite::Connection::open(dir.join(format!("storage/{file}.sqlite3"))).unwrap().execute_batch("INSERT INTO t VALUES (2)").unwrap();
            }
            let (said, uploaded, whole) = replicate(all.lines().next().unwrap(), std::path::Path::new("/"));
            assert_eq!((uploaded, said.contains("NO BACKUP")), (files.map(str::to_string).to_vec(), false), "{name}: {said}");
            assert_eq!(whole, files.into_iter().filter(|place| !before.contains(place)).collect::<Vec<_>>(), "{name}: {said}");
        }
    })
    .await
    .unwrap();
    for name in ["folder", "beside"] {
        let is_there = |place: &str| s3.objects.lock().unwrap().keys().any(|key| key.contains(&format!("{name}/{place}/ltx/")));
        assert_eq!(["production", "tenants/acme", "jobs", "production_queue", "production_cache"].map(is_there), [true, true, true, true, false], "{name}");
    }
}

/// Capistrano's `linked_files`: each release has a folder of its own, with a link to the one database.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cli_replicate_waits_for_the_one_beside_the_real_file() {
    let s3 = MockS3::default();
    let (addr, _srv) = s3.clone().start().await;
    let tmp = TempDirGuard::new("replicate-linked");
    let [shared, one, two] = ["shared", "one", "two"].map(|dir| tmp.path().join(dir));
    let real = shared.join("production.sqlite3");
    for dir in [&shared, &one, &two] {
        std::fs::create_dir(dir).unwrap();
        if *dir != shared {
            std::os::unix::fs::symlink(&real, dir.join("production.sqlite3")).unwrap();
        }
    }
    let app = rusqlite::Connection::open(&real).unwrap();
    app.execute_batch("PRAGMA journal_mode = WAL; CREATE TABLE t (v); INSERT INTO t VALUES (1)").unwrap();

    let replicate = |dir: &Path| {
        let mut cmd = cli_cmd(&format!("http://{addr}"));
        cmd.arg("replicate").arg(dir).stdout(Stdio::piped()).stderr(Stdio::piped());
        cmd
    };
    for running in [&one, &shared] {
        let mut first = replicate(running).spawn().unwrap();
        // It prints a line for the first upload, and it has the lock by then.
        std::io::BufRead::read_line(&mut std::io::BufReader::new(first.stdout.as_mut().unwrap()), &mut String::new()).unwrap();
        for dir in [&one, &two, &shared] {
            let second = replicate(dir).arg("--once").output().unwrap();
            let said = String::from_utf8_lossy(&second.stderr);
            assert!(!second.status.success() && said.contains("is held by another process"), "{}: {said}", dir.display());
        }
        first.kill().unwrap();
        first.wait().unwrap();
        app.execute_batch("INSERT INTO t VALUES (2)").unwrap(); // for the first line of the next one
    }
    assert!(replicate(&two).arg("--once").output().unwrap().status.success());
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cli_replicate_status_never_waits_for_the_bucket() {
    let (s3, tmp) = (MockS3::default(), TempDirGuard::new("replicate-status"));
    let app = Replicate::start(&s3, &tmp, 3, &["--max-lag-secs", "2"]).await;
    app.write();
    app.until_metrics("litebucket_wal_active_databases 3").await;
    app.until("/ready", 200).await;

    // One of the three databases is stuck.
    *s3.silent.lock().unwrap() = Some("e2e/db1/");
    app.write();
    app.somebody_waits().await;
    assert_eq!(app.at_once("/ready").await.0, 200, "the last upload was a moment ago");
    assert_eq!(app.at_once("/healthz").await.0, 200);
    let metrics = app.at_once("/metrics").await.1;
    assert!(metrics.contains("litebucket_wal_active_databases 3\n"), "{metrics}");

    // Nothing new has happened, only time has passed.
    app.until("/ready", 503).await;
    assert_eq!(app.at_once("/healthz").await.0, 200, "it is alive, and must not be restarted for this");
    let metrics = app.at_once("/metrics").await.1;
    let lag = metrics.lines().find_map(|line| line.strip_prefix("litebucket_wal_lag_seconds ")).unwrap();
    assert!(lag.parse::<u64>().unwrap() >= 2, "{metrics}");

    app.speak_again();
    app.until("/ready", 200).await;

    // One of them keeps failing. The other two find nothing to upload, and don't hide that. `/metrics` says which one it is.
    let failing = |n: u8, yes: u8| format!("litebucket_wal_prefix_failing{{prefix=\"e2e/db{n}\"}} {yes}");
    *s3.refused.lock().unwrap() = Some("e2e/db1/");
    app.write();
    let metrics = app.until_metrics(&failing(1, 1)).await;
    assert!(metrics.contains(&failing(0, 0)) && metrics.contains(&failing(2, 0)), "{metrics}");
    app.until("/ready", 503).await;
    *s3.refused.lock().unwrap() = None;
    app.until_metrics(&failing(1, 0)).await;
    app.until("/ready", 200).await;

    // One of them is gone. The other two don't hide that.
    let (db, away) = (&app.dbs[2], tmp.path().join("away"));
    std::fs::rename(db, &away).unwrap();
    app.until("/ready", 503).await;
    app.until_metrics(&failing(2, 1)).await;
    std::fs::rename(&away, db).unwrap();
    app.until("/ready", 200).await;
    app.until_metrics(&failing(2, 0)).await;
}

/// People wait for `/ready` before they start their app or rely on the backup.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cli_replicate_is_not_ready_before_it_has_uploaded_or_restored() {
    let (s3, tmp) = (MockS3::default(), TempDirGuard::new("replicate-first"));
    let db = tmp.path().join("db0.sqlite3");
    rusqlite::Connection::open(&db).unwrap().execute_batch("CREATE TABLE t (v)").unwrap();
    // The first upload stands still. Nobody says yes, not even `/healthz`.
    *s3.silent.lock().unwrap() = Some("e2e/db0/");
    let app = Replicate::start(&s3, &tmp, 1, &[]).await;
    app.somebody_waits().await;
    for path in ["/ready", "/healthz"] {
        let answer = app.ask(path, Duration::from_secs(1)).await;
        assert!(answer.as_ref().is_none_or(|(status, _)| *status != 200), "{path}: {answer:?}");
    }
    drop(app);

    // The first upload fails.
    *s3.refused.lock().unwrap() = Some("e2e/db0/");
    let app = Replicate::start(&s3, &tmp, 1, &["--max-lag-secs", "0"]).await;
    app.until("/healthz", 200).await;
    let answer = app.ask("/ready", Duration::from_secs(30)).await.unwrap();
    assert!(s3.objects.lock().unwrap().is_empty());
    assert_eq!(answer.0, 503, "nothing is in the bucket: {answer:?}");
    *s3.refused.lock().unwrap() = None;
    app.until("/ready", 200).await;
    assert!(!s3.objects.lock().unwrap().is_empty());
    // From then on it doesn't matter how long ago the last good pass was, with `--max-lag-secs 0`.
    app.write();
    app.silence("e2e/db0/").await;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(app.at_once("/ready").await.0, 200);
    drop(app);

    // A new server, and its first restore stands still. Whoever started the app now would get an empty database.
    for end in ["", "-wal", "-shm", "-litebucket-pos.json"] {
        let _ = std::fs::remove_file(format!("{}{end}", db.display()));
    }
    *s3.silent.lock().unwrap() = Some("e2e/db0/");
    let app = Replicate::start(&s3, &tmp, 1, &[]).await;
    app.somebody_waits().await;
    for path in ["/ready", "/healthz"] {
        let answer = app.ask(path, Duration::from_secs(1)).await;
        assert!(answer.as_ref().is_none_or(|(status, _)| *status != 200), "{path}: {answer:?}");
    }
    assert!(!db.exists());
    app.speak_again();
    app.until("/ready", 200).await;
    assert!(db.exists());
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cli_replicate_is_not_ready_while_its_app_ends() {
    let (s3, tmp) = (MockS3::default(), TempDirGuard::new("replicate-draining"));
    let up = tmp.path().join("up");
    let app = format!("trap 'sleep 3; exit 3' TERM; : > {}; while :; do sleep 0.1; done", up.display());
    let mut app = Replicate::start(&s3, &tmp, 1, &["--", "sh", "-c", &app]).await;
    until("the app is up", || up.exists()).await;
    app.until("/ready", 200).await;
    app.sigterm();
    app.until("/ready", 503).await;
    assert_eq!(app.at_once("/ready").await.1, "draining\n");
    assert_eq!(app.exit_code(), Some(3), "the app's own");
}

/// The same if the app ends by itself: its last commits are not in the bucket yet.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cli_replicate_is_not_ready_once_its_app_has_ended() {
    let (s3, tmp) = (MockS3::default(), TempDirGuard::new("replicate-ended"));
    let end = tmp.path().join("end");
    let app = format!("until [ -e {} ]; do sleep 0.05; done; exit 7", end.display());
    let mut app = Replicate::start(&s3, &tmp, 1, &["--", "sh", "-c", &app]).await;
    app.until("/ready", 200).await;
    *s3.refused.lock().unwrap() = Some("e2e/db0/");
    app.write();
    std::fs::write(&end, "").unwrap();
    until("the end of the app is noticed", || app.said("supervised process exited")).await;
    app.silence("e2e/db0/").await;
    assert_eq!(app.at_once("/ready").await, (503, "draining\n".to_string()));
    *s3.refused.lock().unwrap() = None;
    app.speak_again();
    assert_eq!(app.exit_code(), Some(7), "the app's own");
}

/// The first database can't be uploaded, and then it is gone. If it was a tenant, that is a server without a database
/// again. A `--db` file has to be there.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cli_replicate_is_ready_again_once_a_failing_tenant_is_deleted() {
    for (databases, ready) in [(0, 200), (1, 503)] {
        let (s3, tmp) = (MockS3::default(), TempDirGuard::new("replicate-tenant"));
        let tenants = tmp.path().join("tenants");
        std::fs::create_dir(&tenants).unwrap();
        let db = [tenants.join("t.sqlite3"), tmp.path().join("db0.sqlite3")][databases].clone();
        rusqlite::Connection::open(&db).unwrap().execute_batch("CREATE TABLE t (v)").unwrap();
        *s3.refused.lock().unwrap() = Some("/");
        let args = ["--max-lag-secs", "0", "--tenants-dir", tenants.to_str().unwrap()];
        let app = Replicate::start(&s3, &tmp, databases, &args).await;
        app.until("/healthz", 200).await;
        assert_eq!(app.ask("/ready", Duration::from_secs(30)).await.unwrap().0, 503, "no pass was good");
        // The pass that is running still knows the file, and must not upload it after all.
        let failed = || std::fs::read_to_string(&app.stderr).unwrap().matches("WAL replication pass failed").count();
        app.silence(["tenants/t/", "e2e/db0/"][databases]).await;
        let before = failed();
        std::fs::remove_file(&db).unwrap();
        app.speak_again();
        until("the running pass is over", || failed() > before).await;
        *s3.refused.lock().unwrap() = None;
        tokio::time::sleep(Duration::from_millis(500)).await; // some passes later
        app.until("/ready", ready).await;
    }
}

/// The error names the other databases, and its command works as it stands there.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cli_shred_deletes_other_databases_only_if_told_to() {
    let s3 = MockS3::default();
    let (addr, _srv) = s3.clone().start().await;
    let endpoint = format!("http://{addr}");
    let tmp = TempDirGuard::new("shred-below");
    let db_path = tmp.path().join("src.sqlite3");
    let sql = "CREATE TABLE t (id INTEGER PRIMARY KEY); INSERT INTO t VALUES (1);";
    rusqlite::Connection::open(&db_path).unwrap().execute_batch(sql).unwrap();
    let db = db_path.to_str().unwrap();
    let run = |args: &[&str]| {
        let out = cli_cmd(&endpoint).args(args).output().unwrap();
        (out.status.success(), String::from_utf8(out.stdout).unwrap(), String::from_utf8(out.stderr).unwrap())
    };
    for args in [
        ["push", "--prefix", "my shop/production", db].as_slice(),
        &["compact", "--prefix", "my shop/production"],
        &["branch", "--from", "my shop/production", "--to", "my shop/production/preview"],
        &["push", "--prefix", "my shop/production/queue", db],
    ] {
        let (ok, _, why) = run(args);
        assert!(ok, "{args:?}: {why}");
    }
    let files = || s3.objects.lock().unwrap().keys().cloned().collect::<Vec<_>>();
    let before = files();
    let (ok, out, why) = run(&["shred", "--prefix", "my shop/production", "--yes"]);
    assert!(!ok && out.is_empty() && why.contains("nothing was deleted") && why.contains("(1): 'my shop/production/queue'"), "{why}");
    assert_eq!(files(), before);
    let told = why.lines().last().unwrap().split("To delete them as well: litebucket ").nth(1).unwrap().to_string();

    let mut typed = Command::new("sh");
    let known = cli_cmd(&endpoint);
    typed.envs(known.get_envs().filter_map(|(k, v)| Some((k, v?))));
    let out = typed.args(["-c", &format!("'{}' {told}", known.get_program().to_str().unwrap())]).output().unwrap();
    let report: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert!(report["deleted_objects"].as_u64().unwrap() > 5 && files().is_empty(), "{report} {:?}", files());

    // Nothing tells the clone of a branch from a branch, so it goes. But not without a word.
    for args in [
        ["push", "--prefix", "shop", db].as_slice(),
        &["compact", "--prefix", "shop"],
        &["branch", "--from", "shop", "--to", "shop/preview"],
        &["clone", "--from", "shop/preview", "--to", "shop/kept"],
    ] {
        let (ok, _, why) = run(args);
        assert!(ok, "{args:?}: {why}");
    }
    let (ok, _, said) = run(&["shred", "--prefix", "shop", "--yes"]);
    assert!(ok && files().is_empty() && said.contains("this also deletes") && said.contains("(1): 'shop/kept'"), "{said} {:?}", files());
}

/// A `shred` that could not delete everything must not look finished, and the next one finishes it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cli_shred_says_when_it_is_not_finished() {
    let s3 = MockS3::default();
    let (addr, _srv) = s3.clone().start().await;
    let endpoint = format!("http://{addr}");
    let tmp = TempDirGuard::new("shred");
    let db_path = tmp.path().join("src.sqlite3");
    let sql = "CREATE TABLE t (id INTEGER PRIMARY KEY); INSERT INTO t VALUES (1);";
    rusqlite::Connection::open(&db_path).unwrap().execute_batch(sql).unwrap();
    for args in [
        vec!["push", "--prefix", "ops/gone", db_path.to_str().unwrap()],
        vec!["compact", "--prefix", "ops/gone"],
        vec!["branch", "--from", "ops/gone", "--to", "ops/gone/kid"],
        vec!["sql", "--prefix", "ops/gone/kid", "--rw", "INSERT INTO t VALUES (2)"],
    ] {
        let out = cli_cmd(&endpoint).args(&args).output().unwrap();
        assert!(out.status.success(), "{args:?}: {}", String::from_utf8_lossy(&out.stderr));
    }
    let left = || s3.objects.lock().unwrap().keys().filter(|k| k.starts_with("ops/gone/")).cloned().collect::<Vec<_>>();
    let shred = || cli_cmd(&endpoint).args(["shred", "--prefix", "ops/gone", "--yes"]).output().unwrap();

    *s3.undeletable.lock().unwrap() = Some("/ltx/");
    let out = shred();
    let said = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(1), "{said}");
    assert!(said.contains("NOT fully deleted") && said.contains("Run shred again"), "{said}");
    assert!(left().iter().any(|k| k.starts_with("ops/gone/kid/ltx/")) && !left().iter().any(|k| k.ends_with("manifest.json")), "{:?}", left());

    *s3.undeletable.lock().unwrap() = None;
    let out = shred();
    assert_eq!(out.status.code(), Some(0), "{}", String::from_utf8_lossy(&out.stderr));
    assert_eq!(left(), Vec::<String>::new());
    assert!(!String::from_utf8_lossy(&out.stderr).contains("There is nothing named"));

    // Once more proves that it is gone. But whoever has mistyped the name must not take that for a deletion.
    let out = shred();
    assert_eq!(out.status.code(), Some(0));
    assert!(String::from_utf8_lossy(&out.stdout).contains(r#""deleted_objects": 0"#));
    assert!(String::from_utf8_lossy(&out.stderr).contains("There is nothing named 'ops/gone' in this bucket, so nothing was deleted"));
}

/// The app would go on without a backup.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cli_replicate_starts_no_app_if_its_port_is_taken() {
    let (s3, tmp) = (MockS3::default(), TempDirGuard::new("replicate-port"));
    let (addr, _srv) = s3.start().await;
    let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let (db, started) = (tmp.path().join("db0.sqlite3"), tmp.path().join("started"));
    let out = cli_cmd(&format!("http://{addr}"))
        .args(["replicate", "--metrics-addr", &taken.local_addr().unwrap().to_string()])
        .args(["--db", &format!("{}=e2e/db0", db.display()), "--", "touch", started.to_str().unwrap()])
        .output()
        .unwrap();
    let said = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success() && said.contains("Address already in use"), "{said}");
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(!started.exists());
}

/// Somebody types this in because it stands in the log of a broken backup. Without the key, the copy would lie in the bucket in clear
/// text. If they can't see the file, there is no copy at all. Both have to look like an error, and other databases are still copied.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cli_safe_copy_ends_with_an_error_if_there_is_no_safe_copy() {
    let (s3, tmp) = (MockS3::default(), TempDirGuard::new("replicate-copy"));
    let (addr, _srv) = s3.clone().start().await;
    let path = |name: &str| tmp.path().join(name).display().to_string();
    rusqlite::Connection::open(path("db0")).unwrap().execute_batch("PRAGMA journal_mode = WAL; CREATE TABLE secret (x)").unwrap();
    let run = |key: Option<&str>, args: &[&str]| {
        let mut cmd = cli_cmd(&format!("http://{addr}"));
        if let Some(key) = key {
            cmd.env("LITEBUCKET_ENCRYPTION_KEY", key);
        }
        let out = cmd.args(args).output().unwrap();
        let mut objects = s3.objects.lock().unwrap();
        let there = objects.keys().filter_map(|k| Some(k.split_once("/ltx/")?.0.to_string())).collect::<Vec<_>>();
        objects.clear();
        (out.status.code(), there, String::from_utf8_lossy(&out.stderr).to_string())
    };
    let (db, gone) = (format!("{}=e2e/copy", path("db0")), format!("{}=e2e/gone", path("no such file")));
    let copied = vec!["e2e/copy".to_string()];
    let (code, there, said) = run(None, &["safe-copy", "--encrypted", "--db", &db]);
    assert!(code == Some(1) && there.is_empty() && said.contains("LITEBUCKET_ENCRYPTION_KEY is not set"), "{said}");
    let (code, there, said) = run(Some(&"ab".repeat(32)), &["safe-copy", "--encrypted", "--db", &db]);
    assert_eq!((code, &there), (Some(0), &copied), "{said}");
    let (code, there, said) = run(None, &["safe-copy", "--db", &db]);
    assert_eq!((code, &there), (Some(0), &copied), "{said}");
    for args in [["safe-copy", "--db", &gone, "--db", &db], ["safe-copy", "--db", &db, "--db", &gone]] {
        let (code, there, said) = run(None, &args);
        assert_eq!((code, &there), (Some(1), &copied), "{said}");
        assert!(said.contains(&path("no such file")) && !said.contains(&path("db0")), "{said}");
    }
    std::fs::create_dir_all(tmp.path().join("a=b")).unwrap();
    std::fs::copy(path("db0"), path("a=b/c=d.db")).unwrap();
    let (code, there, said) = run(None, &["safe-copy", "--db", &format!("{}=e2e/copy", path("a=b/c=d.db"))]);
    assert_eq!((code, &there), (Some(0), &copied), "{said}");
    // SQLite keeps the newest rows beside the real file.
    let live = rusqlite::Connection::open(path("db0")).unwrap();
    live.execute_batch("INSERT INTO secret VALUES (1), (2), (3)").unwrap();
    std::os::unix::fs::symlink("db0", path("link")).unwrap();
    std::os::unix::fs::symlink("nowhere", path("dangling")).unwrap();
    let copy = |file: &str, name: &str| format!("{}={name}", path(file));
    let out = cli_cmd(&format!("http://{addr}")).args(["safe-copy", "--db", &copy("link", "e2e/link")]).output().unwrap();
    assert!(out.status.success(), "{out:?}");
    let back = path("back");
    assert!(cli_cmd(&format!("http://{addr}")).args(["pull", "--prefix", "e2e/link", "-o", &back]).output().unwrap().status.success());
    let rows: i64 = rusqlite::Connection::open(&back).unwrap().query_row("SELECT count(*) FROM secret", [], |r| r.get(0)).unwrap();
    assert_eq!(rows, 3);
    drop(live);
    s3.objects.lock().unwrap().clear();
    let (code, there, said) = run(None, &["safe-copy", "--db", &copy("dangling", "e2e/copy")]);
    assert!(code == Some(1) && there.is_empty() && said.contains(&path("dangling")), "{said}");
    // Each one has to be there: the same name twice, and an id without a key.
    let (code, there, said) = run(None, &["safe-copy", "--db", &copy("db0", "e2e/copy"), "--db", &copy("a=b/c=d.db", "e2e/copy")]);
    assert_eq!((code, &there), (Some(1), &copied), "{said}");
    let (code, there, said) = run(None, &["safe-copy", "--tenant-key-id", "acme", "--db", &copy("db0", "e2e/copy")]);
    assert!(code == Some(1) && there.is_empty() && said.contains("LITEBUCKET_ENCRYPTION_KEY"), "{said}");
    let (code, there, said) = run(Some(&"ab".repeat(32)), &["safe-copy", "--tenant-key-id", "no/id", "--db", &copy("db0", "e2e/copy")]);
    assert!(code == Some(1) && there.is_empty(), "{said}");
    // Their backups have the names of the live ones.
    let (code, there, said) = run(None, &["safe-copy", "--db", &db, "--tenants-dir", &path("")]);
    assert!(code == Some(1) && there.is_empty() && said.contains("--tenants-dir"), "{said}");
    let (code, there, said) = run(None, &["safe-copy", "--db", &path("db0")]);
    assert!(code == Some(1) && there.is_empty() && said.contains("<new name>"), "{said}");
    // It leaves nothing beside the database. And a job that has run every night until now doesn't change.
    assert_eq!(std::fs::read_dir(tmp.path()).unwrap().filter(|f| f.as_ref().unwrap().file_name().to_str().unwrap().contains("litebucket")).count(), 0);
    let (code, there, said) = run(None, &["replicate", "--once", "--passive", "--db", &db, "--db", &gone]);
    assert_eq!((code, &there), (Some(0), &copied), "{said}");
}

/// A tenant's database has a key of its own, made from the main key and the tenant's name. These commands took the main key itself, so they
/// always ended with "disk I/O error".
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cli_diff_merge_and_promote_take_the_key_of_a_tenant() {
    for as_option in [true, false] {
        let (s3, tmp) = (MockS3::default(), TempDirGuard::new("tenant-key"));
        let (addr, _srv) = s3.clone().start().await;
        let file = tmp.path().join("a.sqlite3").display().to_string();
        rusqlite::Connection::open(&file).unwrap().execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v); INSERT INTO t VALUES (1, 'main')").unwrap();
        let run = |args: &[&str]| {
            let mut cmd = cli_cmd(&format!("http://{addr}"));
            cmd.args(args).env("LITEBUCKET_ENCRYPTION_KEY", "ab".repeat(32)).env_remove("LITEBUCKET_TENANT_KEY_ID");
            match as_option {
                true => cmd.args(["--tenant-key-id", "acme"]),
                false => cmd.env("LITEBUCKET_TENANT_KEY_ID", "acme"),
            };
            let out = cmd.output().unwrap();
            let said = String::from_utf8_lossy(&out.stderr);
            assert!(out.status.success(), "{args:?}, as an option: {as_option}: {said}");
            String::from_utf8_lossy(&out.stdout).to_string()
        };
        let sql = |prefix: &str, sql: &str| run(&["sql", "--prefix", prefix, "--rw", sql]);
        run(&["push", "--prefix", "app/acme", &file]);
        for (command, id) in [("merge", 2), ("promote", 3)] {
            let branch = format!("app/acme-{command}");
            run(&["branch", "--from", "app/acme", "--to", &branch]);
            sql(&branch, &format!("INSERT INTO t VALUES ({id}, 'by {command}')"));
            let diff = run(&["diff", "--from", "app/acme", "--to", &branch, "--rows"]);
            assert!(diff.contains(&format!("by {command}")), "{diff}");
            run(&[command, "--from", &branch, "--to", "app/acme"]);
            assert!(sql("app/acme", "SELECT v FROM t").contains(&format!("by {command}")), "{command}");
        }
    }
}

/// The copy's name has become the live backup of a new server, and somebody types the command in once more on the old one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cli_safe_copy_never_writes_where_something_is() {
    let (s3, tmp) = (MockS3::default(), TempDirGuard::new("replicate-copy-twice"));
    let (addr, _srv) = s3.clone().start().await;
    let (old, new) = (tmp.path().join("old"), tmp.path().join("new"));
    let run = |args: &[&str]| cli_cmd(&format!("http://{addr}")).args(args).output().unwrap();
    let app = rusqlite::Connection::open(&old).unwrap();
    app.execute_batch("PRAGMA journal_mode = WAL; CREATE TABLE t (who); INSERT INTO t VALUES ('old')").unwrap();
    let copy = ["safe-copy", "--db", &format!("{}=e2e/copy", old.display())];
    assert!(run(&copy).status.success());
    let live = format!("{}=e2e/copy", new.display());
    // The new server has fetched the copy, and hasn't uploaded anything yet. Then it has.
    for uploads in [0, 1] {
        assert!(run(&["replicate", "--once", "--db", &live]).status.success());
        if uploads == 1 {
            rusqlite::Connection::open(&new).unwrap().execute("INSERT INTO t VALUES ('new')", []).unwrap();
            assert!(run(&["replicate", "--once", "--db", &live]).status.success());
        }
        app.execute("INSERT INTO t VALUES ('too late')", []).unwrap();
        let before: Vec<String> = s3.objects.lock().unwrap().keys().cloned().collect();
        let out = run(&copy);
        let said = String::from_utf8_lossy(&out.stderr);
        assert!(!out.status.success() && said.contains("e2e/copy") && said.contains("Take a name that nothing has used before"), "{said}");
        assert_eq!(s3.objects.lock().unwrap().keys().cloned().collect::<Vec<_>>(), before);
    }
    let back = tmp.path().join("back");
    assert!(run(&["pull", "--prefix", "e2e/copy", "-o", back.to_str().unwrap()]).status.success());
    let who: String = rusqlite::Connection::open(&back).unwrap().query_row("SELECT group_concat(who) FROM t", [], |r| r.get(0)).unwrap();
    assert_eq!(who, "old,new");
}

/// If the app's program doesn't exist, nobody must take this for a server that has started. The port stays taken here
/// all the time, so that no other test gets it.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cli_replicate_opens_no_port_if_its_app_cannot_start() {
    use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
    let (s3, tmp) = (MockS3::default(), TempDirGuard::new("replicate-no-app"));
    let (addr, _srv) = s3.start().await;
    let taken = tokio::net::TcpSocket::new_v4().unwrap();
    taken.set_reuseaddr(true).unwrap();
    taken.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let port = taken.local_addr().unwrap();
    let over = Arc::new(AtomicBool::new(false));
    let client = std::thread::spawn({
        let over = Arc::clone(&over);
        move || {
            let mut connected = 0;
            while !over.load(SeqCst) {
                connected += usize::from(std::net::TcpStream::connect(port).is_ok());
            }
            connected
        }
    });
    for _ in 0..10 {
        let out = cli_cmd(&format!("http://{addr}"))
            .args(["replicate", "--metrics-addr", &port.to_string()])
            .args(["--db", &format!("{}=e2e/db0", tmp.path().join("db0.sqlite3").display()), "--", "/no/such/program"])
            .output()
            .unwrap();
        let said = String::from_utf8_lossy(&out.stderr);
        assert!(!out.status.success() && said.contains("No such file or directory"), "{said}");
    }
    over.store(true, SeqCst);
    assert_eq!(client.join().unwrap(), 0);
}

/// This program has the port when the app starts. If the app had it too, the next `litebucket replicate` couldn't start. Another test can take a port that
/// has just become free, but not three times.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cli_replicate_does_not_hand_its_port_to_the_app() {
    let mut free = Ok(());
    for n in 0..3 {
        let (s3, tmp) = (MockS3::default(), TempDirGuard::new(&format!("replicate-inherit-{n}")));
        let up = tmp.path().join("up");
        let app = format!("echo $$ > {0}.new; mv {0}.new {0}; exec sleep 100", up.display());
        let mut replicate = Replicate::start(&s3, &tmp, 1, &["--", "sh", "-c", &app]).await;
        until("the app is up", || up.exists()).await;
        replicate.until("/ready", 200).await;
        let port = replicate.url("").unwrap().replace("http://", "");
        replicate.process.kill().unwrap();
        replicate.process.wait().unwrap();
        // A connection of another test can have it for a moment.
        let begun = Instant::now();
        while std::net::TcpListener::bind(&port).is_err() && begun.elapsed() < Duration::from_secs(10) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        free = std::net::TcpListener::bind(&port).map(drop);
        let app: libc::pid_t = std::fs::read_to_string(up).unwrap().trim().parse().unwrap();
        assert_eq!(unsafe { libc::kill(app, libc::SIGKILL) }, 0, "the app has ended, so this test shows nothing");
        if free.is_ok() {
            break;
        }
    }
    free.unwrap();
}

/// `--at` takes the last state until then that is still there. That can be an older one than somebody expects.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cli_says_which_state_at_has_found() {
    let (s3, tmp) = (MockS3::default(), TempDirGuard::new("at-says-which"));
    let (addr, _srv) = s3.clone().start().await;
    let (db, out) = (tmp.path().join("app"), tmp.path().join("out"));
    let run = |args: &[&str]| {
        let got = cli_cmd(&format!("http://{addr}")).args(args).output().unwrap();
        assert!(got.status.success(), "{args:?}: {got:?}");
        (serde_json::from_slice::<serde_json::Value>(&got.stdout).ok(), String::from_utf8(got.stderr).unwrap())
    };
    let app = rusqlite::Connection::open(&db).unwrap();
    app.execute_batch("PRAGMA journal_mode = WAL; CREATE TABLE t (x)").unwrap();
    for _ in 0..3 {
        app.execute_batch("INSERT INTO t VALUES (1)").unwrap();
        run(&["replicate", "--once", "--db", &format!("{}=app/db", db.display())]);
        std::thread::sleep(Duration::from_millis(20));
    }
    let history = run(&["history", "--prefix", "app/db"]).0.unwrap();
    let time = |i: usize| history[i]["timestamp_iso"].as_str().unwrap().to_string();
    let line = |at: &str, i: usize| {
        format!("--at {at}: taking the state of {} (txid {}), the last one until then that can still be restored.\n", time(i), history[i]["txid"])
    };
    let out = out.to_str().unwrap();
    for (at, i) in [(time(1), 1), ("-0s".into(), 2)] {
        let (report, said) = run(&["pull", "--prefix", "app/db", &format!("--at={at}"), "-o", out]);
        assert_eq!((&report.unwrap()["txid"], said), (&history[i]["txid"], line(&at, i)));
    }
    assert_eq!(run(&["clone", "--from", "app/db", "--to", "app/copy", &format!("--at={}", time(0))]).1, line(&time(0), 0));
    assert_eq!(run(&["pull", "--prefix", "app/db", "--txid", "2", "-o", out]).1, "", "it is that one, or none");
}

/// Two customers whose server was lost. The next one has begun a new database for each, and both are refused. Only acme's is the right one.
#[cfg(unix)]
struct TwoCustomers {
    s3: MockS3,
    tmp: TempDirGuard,
    endpoint: String,
    key: Option<String>,
}

#[cfg(unix)]
impl TwoCustomers {
    async fn new(tag: &str, key: Option<String>) -> Self {
        let (s3, tmp) = (MockS3::default(), TempDirGuard::new(tag));
        let (addr, _srv) = s3.clone().start().await;
        let it = Self { s3, tmp, endpoint: format!("http://{addr}"), key };
        for name in ["acme", "beta"] {
            it.add("old", name, 60);
            it.add("new", name, 1);
        }
        let out = it.replicate("old", &["--once"]).output().unwrap();
        assert!(out.status.success(), "{out:?}");
        it
    }
    fn add(&self, server: &str, name: &str, rows: usize) {
        drop(self.open(server, name, rows));
    }
    fn open(&self, server: &str, name: &str, rows: usize) -> rusqlite::Connection {
        let dir = self.tmp.path().join(server);
        std::fs::create_dir_all(&dir).unwrap();
        let db = rusqlite::Connection::open(dir.join(format!("{name}.sqlite3"))).unwrap();
        db.execute_batch("PRAGMA journal_mode = WAL; CREATE TABLE IF NOT EXISTS t (who, pad)").unwrap();
        for _ in 0..rows {
            db.execute("INSERT INTO t VALUES (?1, hex(randomblob(1500)))", [server]).unwrap();
        }
        db
    }
    fn cli(&self) -> Command {
        let mut cli = cli_cmd(&self.endpoint);
        cli.env("NO_COLOR", "1").env_remove("RUST_LOG");
        if let Some(key) = &self.key {
            cli.env("LITEBUCKET_ENCRYPTION_KEY", key);
        }
        cli
    }
    fn replicate(&self, server: &str, more: &[&str]) -> Command {
        let mut cli = self.cli();
        cli.args(["replicate", "--interval-ms", "50", "--tenants-dir"]).arg(self.tmp.path().join(server)).args(more);
        if self.key.is_some() {
            cli.arg("--per-tenant-key");
        }
        cli
    }
    fn start(&self, more: &[&str]) -> Replicate {
        let stderr = self.tmp.path().join("stderr");
        let mut replicate = self.replicate("new", more);
        replicate.args(["--metrics-addr", "127.0.0.1:0"]).env("RUST_LOG", "info").stdout(Stdio::null());
        let process = replicate.stderr(std::fs::File::create(&stderr).unwrap()).spawn().unwrap();
        Replicate { s3: self.s3.clone(), process, dbs: Vec::new(), stderr }
    }
    /// Typed into a shell that has the same environment.
    fn typed(&self, command: &str) -> Command {
        let (cli, mut shell) = (self.cli(), Command::new("sh"));
        for (name, value) in cli.get_envs() {
            match value {
                Some(value) => shell.env(name, value),
                None => shell.env_remove(name),
            };
        }
        shell.args(["-c", command]);
        shell
    }
    /// What the line with `what` in it says after `begin`.
    fn advice(&self, said: &str, what: &str, begin: &str) -> String {
        let line = said.lines().find(|line| line.contains(what)).unwrap_or_else(|| panic!("{said}"));
        line.split_once(begin).unwrap_or_else(|| panic!("{line}")).1.trim().to_string()
    }
    fn backup(&self, name: &str) -> ObjectMap {
        let there = format!("tenants/{name}/");
        self.s3.objects.lock().unwrap().iter().filter(|(key, _)| key.contains(&there)).map(|(key, object)| (key.clone(), object.clone())).collect()
    }
    /// Whose rows are in the backup, and how many.
    fn rows(&self, name: &str) -> String {
        let out = self.tmp.path().join("pulled");
        let mut pull = self.cli();
        pull.args(["pull", "--prefix", &format!("tenants/{name}"), "-o"]).arg(&out);
        if self.key.is_some() {
            pull.args(["--tenant-key-id", name]);
        }
        let got = pull.output().unwrap();
        assert!(got.status.success(), "{got:?}");
        let db = rusqlite::Connection::open(&out).unwrap();
        db.query_row(WHOSE, [], |r| r.get(0)).unwrap()
    }
    /// Types in the command from the line about a takeover. Whose rows are in the file then?
    fn old_state(&self, command: &str, name: &str) -> String {
        let out = self.typed(command).output().unwrap();
        assert!(out.status.success(), "{command}: {out:?}");
        let file = self.tmp.path().join(format!("new/{name}.sqlite3.txid-1"));
        rusqlite::Connection::open(file).unwrap().query_row(WHOSE, [], |r| r.get(0)).unwrap()
    }
}

#[cfg(unix)]
const WHOSE: &str = "SELECT count(*) || ' ' || group_concat(DISTINCT who) FROM t";
#[cfg(unix)]
const TAKEN_OVER: &str = "THIS BACKUP IS BEING REPLACED";

/// The command from the message, typed in while everything goes on.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cli_a_refused_small_database_is_uploaded_by_its_command_alone() {
    let two = TwoCustomers::new("refused-small", None).await;
    let beta = two.backup("beta");
    let running = two.start(&[]);
    let said = || std::fs::read_to_string(&running.stderr).unwrap();
    until("both are refused", || said().matches("refusing to overwrite").count() >= 2).await;
    for name in ["acme", "beta"] {
        running.until_metrics(&format!("litebucket_wal_prefix_failing{{prefix=\"tenants/{name}\"}} 1")).await;
    }
    // Each pass counts as an error, but says nothing new, also if the database has grown a little.
    let passes = |metrics: String| metrics.lines().find_map(|line| line.strip_prefix("litebucket_wal_errors_total ")?.parse::<u64>().ok());
    for rows in 1..=8 {
        two.add("new", "acme", 1);
        while passes(running.ask("/metrics", Duration::from_secs(30)).await.unwrap().1).unwrap() < rows * 6 {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    assert_eq!(said().matches("refusing to overwrite").count(), 2, "{}", said());
    let refused = "remote DB 'tenants/acme'";
    assert!(!two.advice(&said(), refused, "If the local DB is the right one, ").contains("replace_larger_backup"), "it counts for all of them");
    let command_for_acme = two.advice(&said(), refused, "this uploads only this one, and everything can keep running: ");
    let out = two.typed(&command_for_acme).output().unwrap();
    assert!(out.status.success(), "{command_for_acme}: {out:?}");
    assert_eq!((two.rows("acme"), two.rows("beta")), ("9 new".into(), "60 old".into()));
    // Whoever has done that by mistake can go back as well.
    let command = two.advice(&String::from_utf8_lossy(&out.stderr), TAKEN_OVER, "everything can keep running: ");
    assert_eq!(two.old_state(&command, "acme"), "60 old");
    // The running one goes on from there.
    let acme = two.backup("acme");
    two.add("new", "acme", 1);
    until("the running one goes on", || two.backup("acme") != acme).await;
    assert_eq!(two.rows("acme"), "10 new");
    // Pasted once more, hours later. There is a new commit, and the running one hasn't uploaded it yet.
    unsafe { libc::kill(running.process.id() as libc::pid_t, libc::SIGSTOP) };
    let acme = two.backup("acme");
    two.add("new", "acme", 1);
    let out = two.typed(&command_for_acme).output().unwrap();
    unsafe { libc::kill(running.process.id() as libc::pid_t, libc::SIGCONT) };
    assert!(!out.status.success() && String::from_utf8_lossy(&out.stderr).contains("isn't refused any more, so nothing was uploaded"), "{out:?}");
    until("the running one still goes on", || two.backup("acme") != acme).await;
    assert_eq!(two.rows("acme"), "11 new");
    assert!(!said().contains(TAKEN_OVER) && !said().contains("SPLIT-BRAIN"), "{}", said());
    running.until_metrics("litebucket_wal_prefix_failing{prefix=\"tenants/acme\"} 0").await;
    assert!(two.backup("beta") == beta, "beta's backup has changed");
}

/// The same with everything that the command has to carry along. Without the key it uploads nothing, least of all in clear text.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cli_a_refused_small_database_keeps_its_key_and_its_state_dir() {
    let two = TwoCustomers::new("refused-key", Some("ab".repeat(32))).await;
    let (acme, beta, state) = (two.backup("acme"), two.backup("beta"), two.tmp.path().join("state"));
    let start = || two.replicate("new", &["--once", "--state-dir", state.to_str().unwrap(), "--retain-hours", "5"]).output().unwrap();
    let said = String::from_utf8(start().stderr).unwrap();
    let command = two.advice(&said, "remote DB 'tenants/acme'", "this uploads only this one, and everything can keep running: ");
    let out = two.typed(&command).env_remove("LITEBUCKET_ENCRYPTION_KEY").output().unwrap();
    assert!(!out.status.success() && String::from_utf8_lossy(&out.stderr).contains("no key is set here"), "{out:?}");
    // Without --once, it would go on, and upload nothing once the database has grown.
    let mut goes_on = two.replicate("new", &["--force-overwrite", "--only-if-refused"]).stdout(Stdio::null()).stderr(Stdio::null()).spawn().unwrap();
    until("it ends", || goes_on.try_wait().unwrap().is_some_and(|ended| !ended.success())).await;
    assert!(two.backup("acme") == acme, "uploaded without the key");
    let out = two.typed(&command).output().unwrap();
    assert!(out.status.success(), "{command}: {out:?}");
    assert_eq!(two.rows("acme"), "1 new");
    // It says until when the running one keeps the old state.
    let until = two.advice(&String::from_utf8_lossy(&out.stderr), TAKEN_OVER, "Until ");
    let until = chrono::NaiveDateTime::parse_from_str(&until[..16], "%Y-%m-%d %H:%M").unwrap().and_utc();
    let hours = (until - chrono::Utc::now()).num_minutes() as f64 / 60.0;
    assert!((4.9..5.1).contains(&hours), "{hours}");
    // The next start finds the position where it looks for it.
    two.add("new", "acme", 1);
    start();
    assert_eq!(two.rows("acme"), "2 new");
    assert!(two.backup("beta") == beta, "beta's backup has changed");
    let ours = |file: std::io::Result<std::fs::DirEntry>| file.unwrap().file_name().to_string_lossy().contains("litebucket");
    assert!(!std::fs::read_dir(two.tmp.path().join("new")).unwrap().any(ours), "a position beside the database");
}

/// The refused database has grown, and replaces the backup. Whoever reads that can fetch the old state with one command.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cli_a_takeover_says_how_to_fetch_the_old_state() {
    for (key, more, begin) in [
        (None, vec![], "everything can keep running: "),
        (Some("ab".repeat(32)), vec!["--state-dir", "state"], "everything can keep running: "),
        (None, vec!["--retain-hours", "0"], "the next cleanup deletes it: "),
    ] {
        let two = TwoCustomers::new("taken-over", key).await;
        let (beta, stderr) = (two.backup("beta"), two.tmp.path().join("stderr"));
        let mut replicate = two.replicate("new", &more);
        replicate.args(["--metrics-addr", "127.0.0.1:0"]).current_dir(two.tmp.path()).env("RUST_LOG", "error,litebucket=info");
        let process = replicate.stdout(Stdio::null()).stderr(std::fs::File::create(&stderr).unwrap()).spawn().unwrap();
        let running = Replicate { s3: two.s3.clone(), process, dbs: Vec::new(), stderr };
        let said = || std::fs::read_to_string(&running.stderr).unwrap();
        until("both are refused", || said().matches("refusing to overwrite").count() >= 2).await;
        running.until_metrics("litebucket_wal_takeovers_total 0").await;
        two.add("new", "acme", 30);
        until("it is said", || said().contains(TAKEN_OVER)).await;
        running.until_metrics("litebucket_wal_takeovers_total 1").await;
        // Straight to stderr, so it doesn't hang on RUST_LOG.
        assert!(said().lines().any(|line| line.starts_with("[litebucket] tenants/acme: ") && line.contains(TAKEN_OVER)), "{}", said());
        let command = two.advice(&said(), TAKEN_OVER, begin);
        // Without retention, the command comes first.
        let command = command.split(". THIS BACKUP").next().unwrap();
        assert_eq!(two.old_state(command, "acme"), "60 old");
        // The file in the folder of the customers isn't another customer.
        two.add("new", "acme", 1);
        until("the new one goes on", || two.rows("acme") == "32 new").await;
        assert!(!two.s3.objects.lock().unwrap().keys().any(|key| key.contains("txid-")));
        assert_eq!((said().matches(TAKEN_OVER).count(), two.rows("beta")), (1, "60 old".into()));
        assert!(two.backup("beta") == beta, "beta's backup has changed");
    }
}

/// Whoever starts it with `--once`, for example with cron, sees nothing else.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cli_replicate_once_says_why_it_failed() {
    let two = TwoCustomers::new("once-refused", None).await;
    let once = || two.replicate("new", &["--once"]).env("RUST_LOG", "error").output().unwrap();
    let refused = once();
    assert_eq!(refused.status.code(), Some(1));
    assert_eq!(String::from_utf8_lossy(&refused.stderr).matches("refusing to overwrite").count(), 2, "{refused:?}");
    *two.s3.refused.lock().unwrap() = Some("/");
    let failed = once();
    assert_eq!(failed.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&failed.stderr).contains("tenants/acme"), "it says nothing: {failed:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cli_branch_ttl_gc_and_envelope_1put_rekey() {
    let s3 = MockS3::default();
    let (addr, _srv) = s3.clone().start().await;
    let endpoint = format!("http://{addr}");
    let tmp = TempDirGuard::new("branch-ttl-env");

    let db_path = tmp.path().join("src.sqlite3");
    {
        let conn = rusqlite::Connection::open(&db_path).unwrap();
        conn.execute_batch(
            "CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT NOT NULL);
             INSERT INTO docs VALUES (1, 'hello-envelope');",
        )
        .unwrap();
    }

    let kek_v1 = "1111111111111111111111111111111111111111111111111111111111111111";
    let kek_v2 = "2222222222222222222222222222222222222222222222222222222222222222";
    let kek_v3 = "3333333333333333333333333333333333333333333333333333333333333333";

    // Without --prefix, it takes `app/db`, and there is nothing.
    for more in [&[][..], &["--envelope"]] {
        let out = cli_cmd(&endpoint)
            .env("LITEBUCKET_PREVIOUS_ENCRYPTION_KEY", kek_v1)
            .env("LITEBUCKET_ENCRYPTION_KEY", kek_v2)
            .arg("rekey")
            .args(more)
            .output()
            .unwrap();
        assert_eq!(out.status.code(), Some(1));
        let said = String::from_utf8_lossy(&out.stderr);
        assert!(said.contains("there is no database at 'app/db'. Nothing was changed"), "{said}");
    }

    // 1. Push encrypted DB, migrate to envelope encryption, then perform a 1-PUT KEK rotation!
    let push_out = cli_cmd(&endpoint)
        .env("LITEBUCKET_ENCRYPTION_KEY", kek_v1)
        .args(["push", "--prefix", "ops/main", db_path.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(push_out.status.success(), "{}", String::from_utf8_lossy(&push_out.stderr));

    let mig_out = cli_cmd(&endpoint)
        .env("LITEBUCKET_PREVIOUS_ENCRYPTION_KEY", kek_v1)
        .env("LITEBUCKET_ENCRYPTION_KEY", kek_v2)
        .args(["rekey", "--prefix", "ops/main", "--envelope", "--kek-id", "kms-v2"])
        .output()
        .unwrap();
    assert!(mig_out.status.success(), "{}", String::from_utf8_lossy(&mig_out.stderr));
    let mig_json: serde_json::Value = serde_json::from_slice(&mig_out.stdout).unwrap();
    assert_eq!(mig_json["mode"], "migrated_to_envelope");
    let warns = |stderr: &[u8]| String::from_utf8_lossy(stderr).contains("replicator writes 'ops/main', stop it now");
    assert!(warns(&mig_out.stderr), "{}", String::from_utf8_lossy(&mig_out.stderr));

    // Second rotation MUST be pure 1-PUT O(1) with 0 chunks rewritten!
    let rot_out = cli_cmd(&endpoint)
        .env("LITEBUCKET_PREVIOUS_ENCRYPTION_KEY", kek_v2)
        .env("LITEBUCKET_ENCRYPTION_KEY", kek_v3)
        .args(["rekey", "--prefix", "ops/main", "--envelope", "--kek-id", "kms-v3"])
        .output()
        .unwrap();
    assert!(rot_out.status.success(), "{}", String::from_utf8_lossy(&rot_out.stderr));
    let rot_json: serde_json::Value = serde_json::from_slice(&rot_out.stdout).unwrap();
    assert_eq!(rot_json["mode"], "envelope_1put");
    assert!(!warns(&rot_out.stderr), "it has a key of its own already");
    assert_eq!(rot_json["chunks_rewritten"], 0);
    assert_eq!(rot_json["s3_puts"], 1);

    // 2. Branch with 1-second TTL, verify SQL read under KEK v3, wait 1.1s, then `gc-branches` reaps it!
    let br_out = cli_cmd(&endpoint)
        .env("LITEBUCKET_ENCRYPTION_KEY", kek_v3)
        .args([
            "branch",
            "--from",
            "ops/main",
            "--to",
            "ops/pr-99",
            "--ttl",
            "1s",
        ])
        .output()
        .unwrap();
    assert!(br_out.status.success(), "{}", String::from_utf8_lossy(&br_out.stderr));
    let br_json: serde_json::Value = serde_json::from_slice(&br_out.stdout).unwrap();
    assert_eq!(br_json["virtual_branch"], true);

    let sql_out = cli_cmd(&endpoint)
        .env("LITEBUCKET_ENCRYPTION_KEY", kek_v3)
        .args(["sql", "--prefix", "ops/pr-99", "SELECT body FROM docs"])
        .output()
        .unwrap();
    assert!(sql_out.status.success(), "{}", String::from_utf8_lossy(&sql_out.stderr));
    let sql_json: serde_json::Value = serde_json::from_slice(&sql_out.stdout).unwrap();
    assert_eq!(sql_json["rows"][0]["body"], "hello-envelope");

    tokio::time::sleep(Duration::from_millis(1150)).await;

    let gc_out = cli_cmd(&endpoint)
        .args(["gc-branches", "--prefix", "ops/main"])
        .output()
        .unwrap();
    assert!(gc_out.status.success(), "{}", String::from_utf8_lossy(&gc_out.stderr));
    let gc_json: serde_json::Value = serde_json::from_slice(&gc_out.stdout).unwrap();
    assert_eq!(gc_json["expired_branches"], 1);
    assert_eq!(gc_json["reaped_prefixes"][0], "ops/pr-99");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cli_git_for_sqlite_diff_ttl_and_atomic_promote() {
    let s3 = MockS3::default();
    let (addr, _srv) = s3.clone().start().await;
    let endpoint = format!("http://{addr}");
    let tmp = TempDirGuard::new("git-sqlite-cli");

    let db_path = tmp.path().join("base.sqlite3");
    {
        let conn = rusqlite::Connection::open(&db_path).unwrap();
        conn.execute_batch(
            "PRAGMA page_size = 4096;
             CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT NOT NULL);
             INSERT INTO items VALUES (1, 'v1');",
        )
        .unwrap();
    }

    assert!(
        cli_cmd(&endpoint)
            .args(["push", "--prefix", "gitcli/main", db_path.to_str().unwrap()])
            .output()
            .unwrap()
            .status
            .success()
    );
    assert!(
        cli_cmd(&endpoint)
            .args(["compact", "--prefix", "gitcli/main"])
            .output()
            .unwrap()
            .status
            .success()
    );

    // 1. Branch with short TTL, then clear TTL with `litebucket ttl --clear`
    let br = cli_cmd(&endpoint)
        .args(["branch", "--from", "gitcli/main", "--to", "gitcli/feat", "--ttl", "30m"])
        .output()
        .unwrap();
    assert!(br.status.success(), "{}", String::from_utf8_lossy(&br.stderr));
    let br_json: serde_json::Value = serde_json::from_slice(&br.stdout).unwrap();
    let parent_txid = br_json["source_txid"].as_u64().unwrap();

    let ttl_out = cli_cmd(&endpoint)
        .args(["ttl", "--prefix", "gitcli/feat", "--clear"])
        .output()
        .unwrap();
    assert!(ttl_out.status.success(), "{}", String::from_utf8_lossy(&ttl_out.stderr));
    let ttl_json: serde_json::Value = serde_json::from_slice(&ttl_out.stdout).unwrap();
    assert_eq!(ttl_json["persistent"], true);

    // 2. Write on the branch via `litebucket sql --rw`
    let wr = cli_cmd(&endpoint)
        .args([
            "sql",
            "--prefix",
            "gitcli/feat",
            "--rw",
            "INSERT INTO items VALUES (2, 'from-branch')",
        ])
        .output()
        .unwrap();
    assert!(wr.status.success(), "{}", String::from_utf8_lossy(&wr.stderr));

    // 3. `litebucket diff --tables` reports `items` modified with +1 row!
    let diff_out = cli_cmd(&endpoint)
        .args(["diff", "--from", "gitcli/main", "--to", "gitcli/feat", "--tables"])
        .output()
        .unwrap();
    assert!(diff_out.status.success(), "{}", String::from_utf8_lossy(&diff_out.stderr));
    let diff_json: serde_json::Value = serde_json::from_slice(&diff_out.stdout).unwrap();
    assert_eq!(diff_json["is_virtual_descendant"], true);
    assert_eq!(diff_json["changed_tables"][0]["table"], "items");
    assert_eq!(diff_json["changed_tables"][0]["row_delta"], 1);

    // 4. `litebucket promote --expect-txid <parent_txid>` atomically promotes branch onto main!
    let promo_out = cli_cmd(&endpoint)
        .args([
            "promote",
            "--from",
            "gitcli/feat",
            "--to",
            "gitcli/main",
            "--expect-txid",
            &parent_txid.to_string(),
        ])
        .output()
        .unwrap();
    assert!(promo_out.status.success(), "{}", String::from_utf8_lossy(&promo_out.stderr));
    let promo_json: serde_json::Value = serde_json::from_slice(&promo_out.stdout).unwrap();
    assert_eq!(promo_json["new_target_txid"], parent_txid + 1);

    // 5. Query `gitcli/main` -> sees promoted row!
    let chk = cli_cmd(&endpoint)
        .args(["sql", "--prefix", "gitcli/main", "SELECT COUNT(*) AS c FROM items"])
        .output()
        .unwrap();
    assert!(chk.status.success(), "{}", String::from_utf8_lossy(&chk.stderr));
    let chk_json: serde_json::Value = serde_json::from_slice(&chk.stdout).unwrap();
    assert_eq!(chk_json["rows"][0]["c"], 2);

    // 6. Parallel 3-way merge + row-level diff (`diff --rows`) + conflict fail-closed (exit 2) & branch-wins!
    for br_name in ["gitcli/a", "gitcli/b"] {
        let out = cli_cmd(&endpoint)
            .args(["branch", "--from", "gitcli/main", "--to", br_name, "--ttl", "1h"])
            .output()
            .unwrap();
        assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    }
    assert!(
        cli_cmd(&endpoint)
            .args(["sql", "--prefix", "gitcli/a", "--rw", "INSERT INTO items VALUES (10, 'agent-a')"])
            .output()
            .unwrap()
            .status
            .success()
    );
    assert!(
        cli_cmd(&endpoint)
            .args(["sql", "--prefix", "gitcli/b", "--rw", "INSERT INTO items VALUES (11, 'agent-b')"])
            .output()
            .unwrap()
            .status
            .success()
    );
    assert!(
        cli_cmd(&endpoint)
            .args(["sql", "--prefix", "gitcli/b", "--rw", "UPDATE items SET name = 'v1-b' WHERE id = 1"])
            .output()
            .unwrap()
            .status
            .success()
    );

    let rdiff = cli_cmd(&endpoint)
        .args(["diff", "--from", "gitcli/main", "--to", "gitcli/b", "--rows"])
        .output()
        .unwrap();
    assert!(rdiff.status.success(), "{}", String::from_utf8_lossy(&rdiff.stderr));
    let rdiff_json: serde_json::Value = serde_json::from_slice(&rdiff.stdout).unwrap();
    assert_eq!(rdiff_json["row_diffs"][0]["inserted"], 1);
    assert_eq!(rdiff_json["row_diffs"][0]["modified"], 1);

    let merge_a = cli_cmd(&endpoint)
        .args(["merge", "--from", "gitcli/a", "--to", "gitcli/main"])
        .output()
        .unwrap();
    assert!(merge_a.status.success(), "{}", String::from_utf8_lossy(&merge_a.stderr));
    let ma_json: serde_json::Value = serde_json::from_slice(&merge_a.stdout).unwrap();
    assert_eq!(ma_json["mode"], "fast_forward");

    let merge_b = cli_cmd(&endpoint)
        .args(["merge", "--from", "gitcli/b", "--to", "gitcli/main", "--on-conflict", "fail"])
        .output()
        .unwrap();
    assert!(merge_b.status.success(), "{}", String::from_utf8_lossy(&merge_b.stderr));
    let mb_json: serde_json::Value = serde_json::from_slice(&merge_b.stdout).unwrap();
    assert_eq!(mb_json["mode"], "three_way");
    assert_eq!(mb_json["applied"], true);

    // Trigger conflict on id=1 -> default `fail` MUST exit with code 2 and leave main untouched!
    assert!(
        cli_cmd(&endpoint)
            .args(["branch", "--from", "gitcli/main", "--to", "gitcli/c"])
            .output()
            .unwrap()
            .status
            .success()
    );
    assert!(
        cli_cmd(&endpoint)
            .args(["sql", "--prefix", "gitcli/main", "--rw", "UPDATE items SET name = 'main-win' WHERE id = 1"])
            .output()
            .unwrap()
            .status
            .success()
    );
    assert!(
        cli_cmd(&endpoint)
            .args(["sql", "--prefix", "gitcli/c", "--rw", "UPDATE items SET name = 'c-win' WHERE id = 1"])
            .output()
            .unwrap()
            .status
            .success()
    );
    let conflict_out = cli_cmd(&endpoint)
        .args(["merge", "--from", "gitcli/c", "--to", "gitcli/main", "--on-conflict", "fail"])
        .output()
        .unwrap();
    assert_eq!(conflict_out.status.code(), Some(2));
    let c_json: serde_json::Value = serde_json::from_slice(&conflict_out.stdout).unwrap();
    assert_eq!(c_json["mode"], "conflict");
    assert_eq!(c_json["conflicts"].as_array().unwrap().len(), 1);

    let resolved = cli_cmd(&endpoint)
        .args(["merge", "--from", "gitcli/c", "--to", "gitcli/main", "--on-conflict", "branch-wins"])
        .output()
        .unwrap();
    assert!(resolved.status.success(), "{}", String::from_utf8_lossy(&resolved.stderr));
    let r_json: serde_json::Value = serde_json::from_slice(&resolved.stdout).unwrap();
    assert_eq!(r_json["applied"], true);
}

#[tokio::test]
async fn cli_playground_memory_http_e2e() {
    let mut child = std::process::Command::new(env!("CARGO_BIN_EXE_litebucket"))
        .args(["playground", "--memory", "--listen", "127.0.0.1:0"])
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();

    // It says which address it has got, once it listens there.
    let mut line = String::new();
    std::io::BufRead::read_line(&mut std::io::BufReader::new(child.stdout.as_mut().unwrap()), &mut line).unwrap();
    let base = line.trim().trim_end_matches('/').rsplit(' ').next().unwrap().to_string();
    assert!(base.starts_with("http://127.0.0.1:"), "it says {line:?}");
    let client = reqwest::Client::new();

    // 1. HTML serves live mode bootstrap
    let html = client.get(format!("{base}/")).send().await.unwrap().text().await.unwrap();
    assert!(html.contains("LITEBUCKET_PLAYGROUND_MODE = 'live'"));

    // 2. Fork two parallel branches via live HTTP API
    for br in ["agent-a", "agent-b"] {
        let r = client
            .post(format!("{base}/api/branch"))
            .json(&serde_json::json!({ "from": "main", "name": br, "ttlSeconds": 3600 }))
            .send()
            .await
            .unwrap();
        assert!(r.status().is_success());
    }

    // 3. Execute parallel SQL on agent-a and agent-b
    let r_a = client
        .post(format!("{base}/api/sql"))
        .json(&serde_json::json!({ "branch": "agent-a", "sql": "UPDATE tasks SET status = 'done' WHERE id = 1;" }))
        .send()
        .await
        .unwrap();
    assert!(r_a.status().is_success());

    let r_b = client
        .post(format!("{base}/api/sql"))
        .json(&serde_json::json!({ "branch": "agent-b", "sql": "UPDATE tasks SET status = 'review' WHERE id = 2;" }))
        .send()
        .await
        .unwrap();
    assert!(r_b.status().is_success());

    // 4. Row-level diff via live API
    let diff: serde_json::Value = client
        .post(format!("{base}/api/diff"))
        .json(&serde_json::json!({ "base": "main", "branch": "agent-b" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(diff["row_diffs"][0]["modified"], 1);

    // 5. Fast-forward promote agent-a, then 3-way merge agent-b + 1-PUT KEK rotate!
    let promo: serde_json::Value = client
        .post(format!("{base}/api/promote"))
        .json(&serde_json::json!({ "branch": "agent-a", "target": "main" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(promo["applied"], true);

    let merged: serde_json::Value = client
        .post(format!("{base}/api/merge"))
        .json(&serde_json::json!({ "branch": "agent-b", "target": "main", "onConflict": "fail" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(merged["mode"], "three_way");
    assert_eq!(merged["applied"], true);

    let rekeyed: serde_json::Value = client
        .post(format!("{base}/api/rekey"))
        .json(&serde_json::json!({ "branch": "main" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(rekeyed["branches"][0]["kekVersion"], 2);
    assert!(rekeyed["stats"]["s3Requests"].as_u64().unwrap() > 0);

    let _ = child.kill();
    let _ = child.wait();
}

#[test]
fn cli_local_native_branching_column_merge_pr_and_invariants_zero_s3_creds() {
    let tmp = std::env::temp_dir().join(format!(
        "litebucket-cli-local-e2e-{}",
        uuid::Uuid::new_v4()
    ));
    std::fs::create_dir_all(&tmp).unwrap();
    let db_path = tmp.join("app.sqlite3");
    let db_str = db_path.to_str().unwrap();

    // Seed a stock native SQLite file.
    {
        let conn = rusqlite::Connection::open(&db_path).unwrap();
        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             CREATE TABLE deals (id INTEGER PRIMARY KEY, stage TEXT NOT NULL, owner TEXT NOT NULL, amount INT NOT NULL);
             INSERT INTO deals VALUES (1, 'lead', 'alice', 1000), (2, 'lead', 'bob', 2500);",
        )
        .unwrap();
    }

    // Helper running `litebucket` with ALL S3/AWS env vars explicitly scrubbed!
    let run_offline = |args: &[&str]| -> std::process::Output {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_litebucket"));
        cmd.args(args)
            .env_remove("LITEBUCKET_BUCKET")
            .env_remove("AWS_BUCKET")
            .env_remove("AWS_ACCESS_KEY_ID")
            .env_remove("AWS_SECRET_ACCESS_KEY")
            .env_remove("AWS_ENDPOINT_URL")
            .env_remove("DATABASE_URL");
        cmd.output().expect("spawn litebucket offline")
    };

    // 1. init + branch + branches (0 S3 creds!)
    let o_init = run_offline(&["init", db_str]);
    assert!(o_init.status.success(), "init failed: {}", String::from_utf8_lossy(&o_init.stderr));
    let j_init: serde_json::Value = serde_json::from_slice(&o_init.stdout).unwrap();
    assert_eq!(j_init["mode"], "local");

    let o_br = run_offline(&["branch", db_str, "--to", "agent-pricing", "--ttl", "1h"]);
    assert!(o_br.status.success(), "branch failed: {}", String::from_utf8_lossy(&o_br.stderr));

    // 2. Divergent edits on the SAME row id=1 (disjoint columns: main edits `owner`, branch edits `stage` + `amount`)
    let o_main_sql = run_offline(&["sql", db_str, "--rw", "UPDATE deals SET owner = 'carol' WHERE id = 1"]);
    assert!(o_main_sql.status.success(), "main sql failed: {}", String::from_utf8_lossy(&o_main_sql.stderr));

    let o_br_sql = run_offline(&[
        "sql",
        db_str,
        "--branch",
        "agent-pricing",
        "--rw",
        "UPDATE deals SET stage = 'won', amount = 1500 WHERE id = 1",
    ]);
    assert!(o_br_sql.status.success(), "branch sql failed: {}", String::from_utf8_lossy(&o_br_sql.stderr));

    // 3. Diff --rows
    let o_diff = run_offline(&["diff", db_str, "--from", "main", "--to", "agent-pricing", "--rows"]);
    assert!(o_diff.status.success(), "diff failed: {}", String::from_utf8_lossy(&o_diff.stderr));
    let j_diff: serde_json::Value = serde_json::from_slice(&o_diff.stdout).unwrap();
    assert_eq!(j_diff["row_diffs"][0]["modified"], 1);

    // 4. Create Data PR -> reject failing SQL invariant -> approve with passing SQL invariant (column-level merge!)
    let o_pr = run_offline(&[
        "pr",
        "create",
        db_str,
        "--from",
        "agent-pricing",
        "--to",
        "main",
        "--title",
        "Close deal #1",
        "--author",
        "agent-sales",
    ]);
    assert!(o_pr.status.success(), "pr create failed: {}", String::from_utf8_lossy(&o_pr.stderr));
    let j_pr: serde_json::Value = serde_json::from_slice(&o_pr.stdout).unwrap();
    let pr_id = j_pr["id"].as_str().unwrap().to_string();

    let o_pr_fail = run_offline(&[
        "pr",
        "merge",
        db_str,
        "--id",
        &pr_id,
        "--validate-sql",
        "SELECT 'deal exceeds $1000 cap: ' || id FROM deals WHERE amount > 1000 LIMIT 1",
    ]);
    assert!(!o_pr_fail.status.success(), "failing invariant must roll back PR merge");

    let o_pr_ok = run_offline(&[
        "pr",
        "merge",
        db_str,
        "--id",
        &pr_id,
        "--granularity",
        "column",
        "--validate-sql",
        "SELECT COUNT(*) FROM deals WHERE amount <= 0",
        "--shred-after",
    ]);
    assert!(o_pr_ok.status.success(), "pr merge failed: {}", String::from_utf8_lossy(&o_pr_ok.stderr));
    let j_merge: serde_json::Value = serde_json::from_slice(&o_pr_ok.stdout).unwrap();
    assert_eq!(j_merge["applied"], true);
    assert_eq!(j_merge["columns_merged"], 1);

    // 5. Verify both main's `owner='carol'` AND branch's `stage='won', amount=1500` survived on live native SQLite!
    let o_chk = run_offline(&["sql", db_str, "SELECT stage, owner, amount FROM deals WHERE id = 1"]);
    assert!(o_chk.status.success());
    let j_chk: serde_json::Value = serde_json::from_slice(&o_chk.stdout).unwrap();
    assert_eq!(j_chk["rows"][0]["stage"], "won");
    assert_eq!(j_chk["rows"][0]["owner"], "carol");
    assert_eq!(j_chk["rows"][0]["amount"], 1500);

    // 6. Log + branches + gc-branches
    let o_log = run_offline(&["log", db_str, "--branch", "main", "--limit", "5"]);
    assert!(o_log.status.success());
    let j_log: serde_json::Value = serde_json::from_slice(&o_log.stdout).unwrap();
    assert!(j_log.as_array().unwrap().len() >= 2);

    let o_gc = run_offline(&["gc-branches", db_str, "--dry-run"]);
    assert!(o_gc.status.success());

    let _ = std::fs::remove_dir_all(&tmp);
}

/// With an address in `DATABASE_URL` that LiteBucket can't use, no command may go on with the default name `app/db`: that can be
/// another database.
#[tokio::test(flavor = "multi_thread")]
async fn an_unusable_database_url_stops_every_command() {
    let s3 = MockS3::default();
    let (addr, _srv) = s3.clone().start().await;
    let endpoint = format!("http://{addr}");
    let tmp = TempDirGuard::new("database-url");
    rusqlite::Connection::open(tmp.path().join("app.sqlite3"))
        .unwrap()
        .execute_batch("PRAGMA journal_mode = WAL; CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES (1, 'new');")
        .unwrap();
    std::fs::create_dir(tmp.path().join("litestream")).unwrap();
    let run = |url: Option<&str>, args: &str| {
        let mut cmd = cli_cmd(&endpoint);
        cmd.current_dir(tmp.path()).args(args.split(' ')).env_remove("LITEBUCKET_PREFIX").env_remove("S3_PREFIX");
        cmd.env("LITEBUCKET_ENCRYPTION_KEY", "11".repeat(32));
        if let Some(url) = url {
            cmd.env("DATABASE_URL", url);
        }
        let out = cmd.output().unwrap();
        (out.status.success(), format!("{}{}", String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr)))
    };
    // Without any name, the default still counts.
    let (ok, said) = run(None, "push app.sqlite3");
    assert!(ok, "{said}");
    assert!(run(None, "sql --rw INSERT/**/INTO/**/t/**/VALUES(2,'more')").0);
    let before = s3.objects.lock().unwrap().clone();
    assert!(before.keys().all(|key| key.starts_with("app/db/")) && before.len() > 1, "{:?}", before.keys());
    let writing = [
        "push --force app.sqlite3",
        "restore --txid 1",
        "sql --rw DELETE/**/FROM/**/t",
        "shred --yes",
        "rekey",
        "rekey --envelope",
        "clone --to copy",
        "branch --to copy",
        "ttl --ttl 1h",
        "compact",
        "repair",
        "import-litestream --from litestream",
    ];
    let reading = ["verify", "history", "inspect", "pull -o out.sqlite3", "sql SELECT/**/1", "sync-local --once -o out.sqlite3", "tail --once"];
    let secret = "do-not-print-this";
    for (url, shown) in [
        ("litebucket://x//y".to_string(), "litebucket://x//y"),
        ("litebucket://../app/db".into(), "litebucket://../app/db"),
        (format!("litebucket://x#{secret}"), "litebucket://x..."),
        ("litebucket://".into(), "litebucket://"),
        (format!("LITEBUCKET://x//y?encryption_key={secret}"), "litebucket://x//y..."),
        (format!("litebucket://me:{secret}@host//x"), "litebucket://...@host//x"),
        // `litebucket run` and `replicate` don't understand these, and take another database.
        ("LITEBUCKET://prod/main".into(), ""),
    ] {
        let why = if shown.is_empty() { "DATABASE_URL begins with LITEBUCKET: in capital letters".to_string() } else { format!("DATABASE_URL is '{shown}'") };
        for args in writing.iter().chain(&reading) {
            let (ok, said) = run(Some(&url), args);
            assert!(!ok, "{url}, {args}: {said}");
            assert!(said.contains(&why) || *args == "shred --yes", "{url}, {args}: {said}");
            assert!(!said.contains(secret), "{url}, {args}: {said}");
            assert!(*s3.objects.lock().unwrap() == before, "{url}, {args} has changed something: {said}");
        }
        // Whoever has to repair something can still say which database is meant.
        for args in ["verify --prefix app/db", "inspect --prefix=app/db", "branch --from app/db --to copy", "shred --prefix copy --yes", "replicate --once --db app.sqlite3=copy", "shred --prefix copy --yes"] {
            let (ok, said) = run(Some(&url), args);
            assert!(ok, "{url}, {args}: {said}");
        }
        s3.objects.lock().unwrap().retain(|key, _| before.contains_key(key));
        assert!(*s3.objects.lock().unwrap() == before, "{url}");
    }
    // These can be used, and then they mean that database.
    for (url, name) in [("litebucket://my app/db", "my app/db"), ("litebucket://prod/2?something=new", "prod/2")] {
        let (ok, said) = run(Some(url), "push app.sqlite3");
        assert!(ok, "{url}: {said}");
        let objects = s3.objects.lock().unwrap().clone();
        assert!(objects.keys().any(|key| key.starts_with(&format!("{name}/"))), "{url}: {:?}", objects.keys());
        assert!(before.iter().all(|(key, object)| objects.get(key) == Some(object)), "{url}");
    }
}

/// A commit that holds every page can be restored without the ones before it. It can also be one of an app that had read another
/// database, so somebody has to look at the rows. Whoever doesn't ask for that commit gets an error.
#[tokio::test(flavor = "multi_thread")]
async fn pull_says_that_commits_before_it_are_missing() {
    use litebucket_vfs::ltx::{LTX_HEADER_SIZE, LtxHeader};
    let s3 = MockS3::default();
    let (addr, _srv) = s3.clone().start().await;
    let endpoint = format!("http://{addr}");
    let tmp = TempDirGuard::new("missing");
    let rows = |file: &str| -> String {
        rusqlite::Connection::open(tmp.path().join(file)).unwrap().query_row("SELECT group_concat(v) FROM t", [], |r| r.get(0)).unwrap()
    };
    rusqlite::Connection::open(tmp.path().join("app.sqlite3")).unwrap().execute_batch("CREATE TABLE t (v TEXT); INSERT INTO t VALUES ('one'), ('two');").unwrap();
    let run = |args: &str| {
        let out = cli_cmd(&endpoint).current_dir(tmp.path()).env_remove("LITEBUCKET_PREFIX").args(args.split(' ')).output().unwrap();
        (out.status.code(), String::from_utf8_lossy(&out.stderr).into_owned())
    };
    assert_eq!(run("push --prefix shop app.sqlite3").0, Some(0));
    let (code, said) = run("pull --prefix shop --txid 1 -o healthy.sqlite3");
    assert!(code == Some(0) && !said.contains("missing"), "{said}");

    let mut commit = s3.objects.lock().unwrap().remove("shop/ltx/0000000000000001.ltx").unwrap();
    let mut header = LtxHeader::decode(&commit.0).unwrap();
    (header.min_txid, header.max_txid) = (10, 10);
    commit.0[..LTX_HEADER_SIZE].copy_from_slice(&header.encode());
    s3.objects.lock().unwrap().insert("shop/ltx/000000000000000a.ltx".into(), commit);
    let (code, said) = run("pull --prefix shop -o nothing.sqlite3");
    assert!(code == Some(1) && said.contains("no commits for txid 1..=9"), "{said}");
    let (code, said) = run("pull --prefix shop --txid 10 -o found.sqlite3");
    assert_eq!((code, rows("found.sqlite3")), (Some(0), "one,two".into()), "{said}");
    let line = "[litebucket] 'shop': this begins with commit 10, which holds every page. The commits 1 to 9 before it are missing, so rows of \
                another database can be in it, and some of its own can be missing. Look at the rows first: `litebucket push --force` deletes \
                everything that the bucket has of 'shop'\n";
    assert_eq!(said.matches(line).count(), 1, "{said}");
    assert_eq!(said.matches("begins with commit").count(), 1, "{said}");
}

/// `litebucket run` gives its child the name twice, in LITEBUCKET_PREFIX and in an address. A `litebucket` in the child has to end
/// up at the same database, whatever is in the name.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn run_and_its_child_mean_the_same_database() {
    let s3 = MockS3::default();
    let (addr, _srv) = s3.clone().start().await;
    let endpoint = format!("http://{addr}");
    let tmp = TempDirGuard::new("run-name");
    rusqlite::Connection::open(tmp.path().join("app.sqlite3")).unwrap().execute_batch("PRAGMA journal_mode = WAL; CREATE TABLE t (v TEXT); INSERT INTO t VALUES ('new');").unwrap();
    let run = |env: &[(&str, &str)], app: &str| {
        let mut cmd = cli_cmd(&endpoint);
        cmd.current_dir(tmp.path()).env_remove("LITEBUCKET_PREFIX").env_remove("S3_PREFIX").envs(env.iter().copied());
        let out = cmd.args(["run", "--", "sh", "-c", app]).output().unwrap();
        (out.status.success(), String::from_utf8_lossy(&out.stdout).into_owned(), String::from_utf8_lossy(&out.stderr).into_owned())
    };
    let program = env!("CARGO_BIN_EXE_litebucket");
    let push = format!("{program} push --force app.sqlite3");
    let show = "echo \"$DATABASE_URL $LITEBUCKET_PREFIX\"";
    let touched = |s3: &MockS3| s3.objects.lock().unwrap().keys().filter(|key| !key.ends_with("lease.json")).cloned().collect::<Vec<_>>();
    for (name, there) in [
        ("app/production", "app/production"),
        ("app//production", "app/production"),
        ("/app///production/", "app/production"),
        ("50% off/main", "50% off/main"),
        ("a;b/main", "a;b/main"),
        ("a&b//main", "a&b/main"),
        ("a#b/main", "a#b/main"),
        ("my app/main", "my app/main"),
        ("my+app/main", "my+app/main"),
    ] {
        for variable in ["LITEBUCKET_PREFIX", "S3_PREFIX"] {
            // Ruby, Python and Node take no address with a double slash.
            let (_, out, _) = run(&[(variable, name)], show);
            assert_eq!(out.trim(), format!("litebucket://{there}?sync=batched {there}"));
            for (env, app) in [(vec![(variable, name)], &*push), (vec![(variable, name), ("MIGRATE_CMD", &push)], "echo THE APP RUNS")] {
                s3.objects.lock().unwrap().clear();
                let (ok, out, err) = run(&env, app);
                assert!(ok, "{env:?}: {out}{err}");
                let touched = touched(&s3);
                assert!(!touched.is_empty() && touched.iter().all(|key| key.starts_with(&format!("{there}/"))), "{env:?}: {touched:?}");
                assert!(s3.objects.lock().unwrap().keys().all(|key| key.starts_with(&format!("{there}/"))), "{env:?}: the lease is somewhere else");
            }
        }
    }
    // In an address, a `?` ends the name: the app opens `a`, as it did before.
    s3.objects.lock().unwrap().clear();
    let (ok, out, err) = run(&[("LITEBUCKET_PREFIX", "a?b/main")], &format!("{show}; {push}"));
    assert!(ok && out.contains("litebucket://a?b/main?sync=batched a?b/main"), "{out}{err}");
    assert!(err.contains("opens 'a', as up to now, and the lease lies at 'a?b/main'") && err.contains("v0.9.0"), "{err}");
    assert!(touched(&s3).iter().all(|name| name.starts_with("a/")), "{:?}", touched(&s3));
    assert!(s3.objects.lock().unwrap().contains_key("a?b/main/lease.json"));

    // An address for many databases, as the gem takes it. The app puts the tenant in, so nobody may stop it.
    for (url, given, lease) in [
        ("litebucket://tenants/%{tenant}/main", None, "app/db"),
        ("litebucket://tenants/%{tenant}/main?tenant_key_id=%{tenant}", Some("shop"), "shop"),
        ("litebucket://%{tenant}", None, "app/db"),
    ] {
        s3.objects.lock().unwrap().clear();
        let mut env = vec![("DATABASE_URL", url)];
        env.extend(given.map(|name| ("LITEBUCKET_PREFIX", name)));
        let (ok, out, err) = run(&env, show);
        assert!(ok && out.contains(&format!("{url} {lease}")), "{url}: {out}{err}");
        // Only if nothing else names one is it worth a line which one that is.
        assert_eq!(err.contains("many databases") && err.contains(&format!("'{lease}'")), given.is_none(), "{url}: {err}");
        assert_eq!(s3.objects.lock().unwrap().keys().cloned().collect::<Vec<_>>(), [format!("{lease}/lease.json")], "{url}");
        // The address names none, so a command takes the one that `run` has taken, as it always has. An app starts with it, too.
        for (env, app) in [(env.clone(), &*push), ([&env[..], &[("MIGRATE_CMD", &push)]].concat(), "echo THE APP RUNS")] {
            s3.objects.lock().unwrap().clear();
            let (ok, out, err) = run(&env, app);
            assert!(ok && !touched(&s3).is_empty() && touched(&s3).iter().all(|name| name.starts_with(&format!("{lease}/"))), "{env:?}: {out}{err}");
        }
        s3.objects.lock().unwrap().clear();
        let (ok, out, err) = run(&env, &format!("{program} push --prefix tenants/acme/main app.sqlite3"));
        assert!(ok && touched(&s3).iter().all(|name| name.starts_with("tenants/acme/main")), "{url}: {out}{err}");
    }
    // Nothing to say about these.
    let (ok, out, err) = run(&[("DATABASE_URL", "litebucket://prod/main?sync=strict"), ("LITEBUCKET_PREFIX", "other")], show);
    assert!(ok && out.contains(" prod/main") && !err.contains("up to now"), "{out}{err}");
    // This one names a single database.
    let (ok, out, err) = run(&[("DATABASE_URL", "litebucket://acme/main?tenant_key_id=%{tenant}")], show);
    assert!(ok && out.contains(" acme/main") && !err.contains("many databases"), "{out}{err}");
    // Whatever has started up to v0.8.1 goes on starting, with the same database, and says that it's wrong.
    for (url, says) in [
        ("litebucket://x//y?key=secret", "DATABASE_URL is 'litebucket://x//y...'"),
        ("litebucket://prod%2Fmain", "DATABASE_URL is 'litebucket://prod%2Fmain'"),
        ("litebucket://tenants//%{tenant}", "DATABASE_URL is 'litebucket://tenants//%{tenant}'"),
        ("LITEBUCKET://prod/main", "DATABASE_URL begins with LITEBUCKET: in capital letters"),
    ] {
        for given in [None, Some("shop/given")] {
            let name = given.unwrap_or("app/db");
            let mut env = vec![("DATABASE_URL", url)];
            env.extend(given.map(|name| ("LITEBUCKET_PREFIX", name)));
            let loud = |err: &str| err.contains(says) && err.contains(&format!("'{name}', as up to now")) && err.contains("v0.9.0") && !err.contains("secret");
            s3.objects.lock().unwrap().clear();
            let (ok, out, err) = run(&env, show);
            assert!(ok && out.contains(&format!("{url} {name}")) && loud(&err), "{env:?}: {out}{err}");
            assert_eq!(s3.objects.lock().unwrap().keys().cloned().collect::<Vec<_>>(), [format!("{name}/lease.json")], "{env:?}");
            let mut cmd = cli_cmd(&endpoint);
            cmd.current_dir(tmp.path()).env_remove("LITEBUCKET_PREFIX").env_remove("S3_PREFIX").envs(env.iter().copied());
            let out = cmd.args(["replicate", "--db", "app.sqlite3", "--", "echo", "THE APP RUNS"]).output().unwrap();
            let err = String::from_utf8_lossy(&out.stderr);
            assert!(out.status.success() && String::from_utf8_lossy(&out.stdout).contains("THE APP RUNS") && loud(&err), "{env:?}: {err}");
            assert!(touched(&s3).iter().any(|key| key.starts_with(&format!("{name}/ltx/"))), "{env:?}: {err}");
            // These two stand in front of an app. They get as far as the address that nobody can listen on.
            for args in [&["serve-metrics", "--listen", "nowhere"][..], &["forward", "--listen", "nowhere", "--upstream", "http://127.0.0.1:1"]] {
                let mut cmd = cli_cmd(&endpoint);
                let out = cmd.env_remove("LITEBUCKET_PREFIX").env_remove("S3_PREFIX").envs(env.iter().copied()).args(args).output().unwrap();
                let err = String::from_utf8_lossy(&out.stderr);
                assert!(loud(&err) && err.contains("socket address") && !err.contains("nothing was done"), "{env:?}, {args:?}: {err}");
            }
        }
    }
}

#[cfg(unix)]
#[path = "support/ports.rs"]
mod ports;
#[path = "support/live_app.rs"]
mod live_app;
#[path = "support/overlay_s3.rs"]
mod overlay_s3;
