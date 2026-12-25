//! `litebucket replicate --tenants-dir` on a server that has lost its disk: the real CLI against a
//! local S3 server.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Router;
use axum::body::Bytes;
use axum::extract::{Path as UrlPath, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use rusqlite::Connection;

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let p = std::env::temp_dir().join(format!("lb-tenant-restore-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&p).unwrap();
        Self(p)
    }
    fn dir(&self, name: &str) -> PathBuf {
        let p = self.0.join(name);
        std::fs::create_dir_all(&p).unwrap();
        p
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[derive(Clone, Default)]
struct S3(Arc<Mutex<Inner>>);

#[derive(Default)]
struct Inner {
    objects: BTreeMap<String, Vec<u8>>,
    seq: u64,
    /// Requests for keys that contain this fail with a 503.
    failing: Option<String>,
    delay: Duration,
    ignores_delimiter: bool,
}

fn etag(body: &[u8]) -> String {
    format!("\"{:016x}\"", crc::Crc::<u64>::new(&crc::CRC_64_GO_ISO).checksum(body))
}

impl S3 {
    async fn start() -> (Self, String) {
        let s3 = Self::default();
        let app = Router::new()
            .route("/{bucket}", get(list).head(|| async {}).put(|| async {}))
            .route("/{bucket}/", get(list).head(|| async {}).put(|| async {}))
            .route("/{bucket}/{*key}", get(read).put(write).delete(delete))
            .with_state(s3.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (s3, url)
    }

    async fn check(&self, key: &str) -> Result<(), StatusCode> {
        let (fails, delay) = {
            let g = self.0.lock().unwrap();
            (g.failing.as_ref().is_some_and(|f| key.contains(f.as_str())), g.delay)
        };
        tokio::time::sleep(delay).await;
        if fails { Err(StatusCode::SERVICE_UNAVAILABLE) } else { Ok(()) }
    }

    fn keys(&self) -> Vec<String> {
        self.0.lock().unwrap().objects.keys().cloned().collect()
    }
}

async fn list(State(s3): State<S3>, Query(q): Query<BTreeMap<String, String>>) -> Response {
    let get = |k: &str| q.get(k).cloned().unwrap_or_default();
    let (prefix, after, delimiter) = (get("prefix"), get("start-after"), get("delimiter"));
    if let Err(e) = s3.check(&prefix).await {
        return e.into_response();
    }
    let mut xml = format!("<ListBucketResult><Prefix>{prefix}</Prefix><IsTruncated>false</IsTruncated>");
    let mut last_common = String::new();
    let grouped = delimiter == "/" && !s3.0.lock().unwrap().ignores_delimiter;
    for (k, v) in s3.0.lock().unwrap().objects.range(prefix.clone()..) {
        let Some(rest) = k.strip_prefix(&prefix) else { break };
        if *k <= after {
            continue;
        }
        if let Some((dir, _)) = rest.split_once('/').filter(|_| grouped) {
            if dir != last_common {
                xml += &format!("<CommonPrefixes><Prefix>{prefix}{dir}/</Prefix></CommonPrefixes>");
                last_common = dir.into();
            }
        } else {
            xml += &format!("<Contents><Key>{k}</Key><Size>{}</Size><ETag>{}</ETag></Contents>", v.len(), etag(v));
        }
    }
    (xml + "</ListBucketResult>").into_response()
}

async fn read(State(s3): State<S3>, UrlPath((_, key)): UrlPath<(String, String)>, h: HeaderMap) -> Response {
    if let Err(e) = s3.check(&key).await {
        return e.into_response();
    }
    let Some(body) = s3.0.lock().unwrap().objects.get(&key).cloned() else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let tag = etag(&body);
    let range = h.get("range").and_then(|r| r.to_str().ok()?.strip_prefix("bytes=")?.split_once('-'));
    if let Some((a, b)) = range {
        let (a, len) = (a.parse::<usize>().unwrap(), body.len());
        let b = b.parse::<usize>().unwrap_or(usize::MAX - 1).min(len - 1);
        let headers = [("etag", tag), ("content-range", format!("bytes {a}-{b}/{len}"))];
        return (StatusCode::PARTIAL_CONTENT, headers, body[a..=b].to_vec()).into_response();
    }
    ([("etag", tag)], body).into_response()
}

async fn write(
    State(s3): State<S3>,
    UrlPath((_, key)): UrlPath<(String, String)>,
    h: HeaderMap,
    body: Bytes,
) -> Response {
    if let Err(e) = s3.check(&key).await {
        return e.into_response();
    }
    let mut g = s3.0.lock().unwrap();
    let current = g.objects.get(&key).map(|b| etag(b));
    let if_match = h.get("if-match").map(|v| v.to_str().unwrap().to_string());
    if (h.contains_key("if-none-match") && current.is_some()) || (if_match.is_some() && if_match != current) {
        return StatusCode::PRECONDITION_FAILED.into_response();
    }
    g.seq += 1;
    let tag = etag(&body);
    g.objects.insert(key, body.to_vec());
    (StatusCode::OK, [("etag", tag)]).into_response()
}

async fn delete(State(s3): State<S3>, UrlPath((_, key)): UrlPath<(String, String)>) -> StatusCode {
    s3.0.lock().unwrap().objects.remove(&key);
    StatusCode::NO_CONTENT
}

fn replicate(url: &str, tenants: &Path, args: &[&str]) -> Command {
    let mut c = Command::new(env!("CARGO_BIN_EXE_litebucket"));
    c.args(["replicate", "--tenants-dir", tenants.to_str().unwrap(), "--prefix-root", "app/tenants"])
        .args(args)
        .env("AWS_ENDPOINT_URL", url)
        .env("AWS_REGION", "us-east-1")
        .env("AWS_ACCESS_KEY_ID", "test")
        .env("AWS_SECRET_ACCESS_KEY", "test")
        .env("AWS_USE_PATH_STYLE_ENDPOINT", "true")
        .env("S3_BUCKET", "b")
        .env("LITEBUCKET_BUCKET", "b")
        .env("RUST_LOG", "info")
        .env("NO_COLOR", "1")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    c
}

async fn run(mut c: Command) -> Output {
    tokio::task::spawn_blocking(move || c.output().unwrap()).await.unwrap()
}

fn text(o: &Output) -> String {
    format!("{}{}", String::from_utf8_lossy(&o.stdout), String::from_utf8_lossy(&o.stderr))
}

/// One database per relative path, each with rows only it has.
fn create(dir: &Path, files: &[String]) {
    for (i, f) in files.iter().enumerate() {
        let p = dir.join(f);
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        let c = Connection::open(p).unwrap();
        c.execute_batch("PRAGMA journal_mode=WAL; CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT, b BLOB)").unwrap();
        for r in 0..3 + i % 20 {
            c.execute("INSERT INTO t (v, b) VALUES (?1, randomblob(700))", [format!("{f} row {r}")]).unwrap();
        }
    }
}

fn rows(p: &Path) -> Vec<(i64, String, Vec<u8>)> {
    // Never create the file that is being looked for.
    assert!(p.is_file(), "{} is missing", p.display());
    let c = Connection::open(p).unwrap();
    let mut q = c.prepare("SELECT id, v, b FROM t ORDER BY id").unwrap();
    q.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?))).unwrap().map(Result::unwrap).collect()
}

/// Every layout that `--tenants-dir` finds, upper case included.
fn layouts(n: usize) -> Vec<String> {
    (0..n)
        .map(|i| match i % 5 {
            0 => format!("t{i:03}/main.sqlite3"),
            1 => format!("t{i:03}.sqlite"),
            2 => format!("T{i:03}-Corp.sqlite3"),
            3 => format!("t{i:03}/t{i:03}.sqlite3"),
            _ => format!("t{i:03}.sqlite3"),
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn all_tenants_come_back_on_an_empty_disk() {
    let (_s3, url) = S3::start().await;
    let tmp = TempDir::new();
    let (old, new) = (tmp.dir("old"), tmp.dir("new"));
    let files = layouts(200);
    create(&old, &files);
    let out = run(replicate(&url, &old, &["--once"])).await;
    assert!(out.status.success(), "{}", text(&out));

    let out = run(replicate(&url, &new, &["--once"])).await;
    let back = files.iter().filter(|f| new.join(f).is_file()).count();
    assert_eq!(back, 200, "tenants on disk after the restart. Output: {}", text(&out));
    assert!(out.status.success(), "{}", text(&out));
    for f in &files {
        assert_eq!(rows(&new.join(f)), rows(&old.join(f)), "{f}");
    }
}

/// 12 tenants in S3, and an empty directory to restore them to.
async fn lost_disk(url: &str, tmp: &TempDir) -> (PathBuf, PathBuf, Vec<String>) {
    let (old, new) = (tmp.dir("old"), tmp.dir("new"));
    let files = layouts(12);
    create(&old, &files);
    let out = run(replicate(url, &old, &["--once"])).await;
    assert!(out.status.success(), "{}", text(&out));
    (old, new, files)
}

fn is_held(p: &Path) -> bool {
    p.is_dir() && std::fs::read_dir(p).unwrap().next().is_none()
}

#[tokio::test(flavor = "multi_thread")]
async fn one_failed_tenant_stops_no_other_and_never_looks_like_success() {
    let (s3, url) = S3::start().await;
    let tmp = TempDir::new();
    let (old, new, files) = lost_disk(&url, &tmp).await;
    // t004 is damaged in S3: its commits cannot be read.
    let damaged: Vec<String> = s3.keys().into_iter().filter(|k| k.contains("/t004/ltx/")).collect();
    let good: Vec<Vec<u8>> = damaged.iter().map(|k| s3.0.lock().unwrap().objects[k].clone()).collect();
    for k in &damaged {
        s3.0.lock().unwrap().objects.insert(k.clone(), b"not a commit".to_vec());
    }

    let out = run(replicate(&url, &new, &["--once"])).await;
    assert_eq!(out.status.code(), Some(1), "{}", text(&out));
    let log = text(&out);
    assert!(log.contains("t004") && log.contains("restored=11") && log.contains("failed=1"), "{log}");
    for f in files.iter().filter(|f| !f.starts_with("t004")) {
        assert_eq!(rows(&new.join(f)), rows(&old.join(f)), "{f}");
    }
    // The app cannot create an empty database in its place.
    let lost = new.join("t004.sqlite3");
    assert!(is_held(&lost));
    assert!(Connection::open(&lost).and_then(|c| c.execute_batch("CREATE TABLE x (y)")).is_err());

    // It stays a failure while the app runs, and in the exit code.
    let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let addr = format!("127.0.0.1:{port}");
    let mut c = replicate(&url, &new, &["--metrics-addr", &addr, "--", "sleep", "4"]);
    let child = c.spawn().unwrap();
    let mut codes = Vec::new();
    for path in ["healthz", "ready"] {
        for _ in 0..300 {
            if let Ok(r) = reqwest::get(format!("http://{addr}/{path}")).await {
                codes.push((path, r.status().as_u16()));
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
    let metrics = reqwest::get(format!("http://{addr}/metrics")).await.unwrap().text().await.unwrap();
    let out = tokio::task::spawn_blocking(move || child.wait_with_output().unwrap()).await.unwrap();
    assert_eq!(codes, [("healthz", 503), ("ready", 503)], "{}", text(&out));
    assert!(metrics.contains("litebucket_wal_not_restored_tenants 1\n"), "{metrics}");
    assert_eq!(out.status.code(), Some(1), "the app ended well, the restore did not: {}", text(&out));

    // Once S3 is right again, the next start brings it back, although this is no new disk any more.
    for (k, body) in damaged.iter().zip(good) {
        s3.0.lock().unwrap().objects.insert(k.clone(), body);
    }
    let out = run(replicate(&url, &new, &["--once"])).await;
    assert!(out.status.success(), "{}", text(&out));
    assert_eq!(rows(&lost), rows(&old.join("t004.sqlite3")));
}

#[tokio::test(flavor = "multi_thread")]
async fn the_app_starts_after_the_last_tenant_is_back() {
    let (s3, url) = S3::start().await;
    let tmp = TempDir::new();
    let (_, new, files) = lost_disk(&url, &tmp).await;
    s3.0.lock().unwrap().delay = Duration::from_millis(60);
    let seen = tmp.0.join("seen");
    let app = format!("find {} -type f > {}", new.display(), seen.display());
    let out = run(replicate(&url, &new, &["--", "sh", "-c", &app])).await;
    assert!(out.status.success(), "{}", text(&out));
    let seen = std::fs::read_to_string(seen).unwrap();
    for f in &files {
        assert!(seen.lines().any(|l| l.ends_with(f.as_str())), "{f} was not there yet: {seen}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_disk_with_tenants_only_gets_the_missing_ones_when_asked() {
    let (_s3, url) = S3::start().await;
    let tmp = TempDir::new();
    let (old, _, files) = lost_disk(&url, &tmp).await;
    // Two files are gone. An empty and an older one are still there.
    let (gone, empty, older) = (["t001.sqlite", "t004.sqlite3"], "t006.sqlite", "t009.sqlite3");
    let before: BTreeMap<String, Vec<(i64, String, Vec<u8>)>> =
        files.iter().map(|f| (f.clone(), rows(&old.join(f)))).collect();
    let old_copy = std::fs::read(old.join(older)).unwrap();
    {
        let c = Connection::open(old.join(older)).unwrap();
        c.execute("INSERT INTO t (v) VALUES ('newer')", []).unwrap();
    }
    assert!(run(replicate(&url, &old, &["--once"])).await.status.success());
    for f in gone.iter().chain([&empty, &older]) {
        for s in ["", "-wal", "-shm", "-litebucket-pos.json"] {
            let _ = std::fs::remove_file(old.join(format!("{f}{s}")));
        }
    }
    std::fs::write(old.join(empty), b"").unwrap();
    std::fs::write(old.join(older), &old_copy).unwrap();

    let out = run(replicate(&url, &old, &["--", "true"])).await;
    let log = text(&out);
    assert!(log.contains("NOT restored") && log.contains("t001, t004"), "{log}");
    assert!(gone.iter().all(|f| !old.join(f).exists()));

    let out = run(replicate(&url, &old, &["--restore-tenants", "always", "--", "true"])).await;
    for f in gone {
        assert_eq!(rows(&old.join(f)), before[f], "{f}: {}", text(&out));
    }
    assert_eq!(std::fs::read(old.join(empty)).unwrap(), b"");
    assert_eq!(rows(&old.join(older)), before[older], "an older file was replaced");
}

#[tokio::test(flavor = "multi_thread")]
async fn without_a_recorded_file_name_nothing_is_guessed() {
    let (s3, url) = S3::start().await;
    let tmp = TempDir::new();
    let (old, new) = (tmp.dir("old"), tmp.dir("new"));
    let files: Vec<String> = (0..5).map(|i| format!("t{i}/main.sqlite3")).collect();
    create(&old, &files);
    assert!(run(replicate(&url, &old, &["--once"])).await.status.success());
    // As 0.8.0 and older leave a bucket.
    s3.0.lock().unwrap().objects.retain(|k, _| !k.ends_with("/local_file.json"));

    let started = tmp.0.join("started");
    for _ in 0..2 {
        // The second start must not take the traces of the first one for a disk that had tenants.
        let out = run(replicate(&url, &new, &["--", "touch", started.to_str().unwrap()])).await;
        assert_eq!(out.status.code(), Some(1), "{}", text(&out));
        assert!(text(&out).contains("--tenant-layout"), "{}", text(&out));
        assert!(!started.exists(), "the app would create empty databases");
    }
    let bad = run(replicate(&url, &new, &["--once", "--tenant-layout", "../{id}.sqlite3"])).await;
    assert!(!bad.status.success());

    let out = run(replicate(&url, &new, &["--once", "--tenant-layout", "{id}/main.sqlite3"])).await;
    assert!(out.status.success(), "{}", text(&out));
    for f in &files {
        assert_eq!(rows(&new.join(f)), rows(&old.join(f)), "{f}");
    }
    // Replicating them records the names, so the next disk needs no option.
    let third = tmp.dir("third");
    let out = run(replicate(&url, &third, &["--once"])).await;
    assert!(out.status.success(), "{}", text(&out));
    assert_eq!(rows(&third.join(&files[0])), rows(&old.join(&files[0])));
}

#[tokio::test(flavor = "multi_thread")]
async fn never_gives_up_on_them_and_lets_the_app_have_the_names() {
    let (s3, url) = S3::start().await;
    let tmp = TempDir::new();
    let (_, new, _) = lost_disk(&url, &tmp).await;
    for (k, v) in s3.0.lock().unwrap().objects.iter_mut() {
        if k.contains("/t004/ltx/") {
            *v = b"not a commit".to_vec();
        }
    }
    assert_eq!(run(replicate(&url, &new, &["--once"])).await.status.code(), Some(1));
    assert!(is_held(&new.join("t004.sqlite3")));
    let out = run(replicate(&url, &new, &["--once", "--restore-tenants", "never"])).await;
    assert!(out.status.success(), "{}", text(&out));
    assert!(!new.join("t004.sqlite3").exists());
}

/// Not every S3 clone knows every option. This one must not look like an empty bucket.
#[tokio::test(flavor = "multi_thread")]
async fn a_server_that_ignores_the_delimiter_still_gives_every_tenant_back() {
    let (s3, url) = S3::start().await;
    s3.0.lock().unwrap().ignores_delimiter = true;
    let tmp = TempDir::new();
    let (old, new, files) = lost_disk(&url, &tmp).await;
    let out = run(replicate(&url, &new, &["--once"])).await;
    assert!(out.status.success(), "{}", text(&out));
    for f in &files {
        assert_eq!(rows(&new.join(f)), rows(&old.join(f)), "{f}: {}", text(&out));
    }
}

/// `kill -9` at any moment of a restore: no name ever shows half a database, and the next start
/// finishes the job.
#[tokio::test(flavor = "multi_thread")]
async fn a_restore_that_is_killed_leaves_no_half_database_and_is_continued() {
    let (s3, url) = S3::start().await;
    let tmp = TempDir::new();
    let (old, _, files) = lost_disk(&url, &tmp).await;
    let mut interrupted = 0;
    for round in 0..12u64 {
        let new = tmp.dir(&format!("new{round}"));
        s3.0.lock().unwrap().delay = Duration::from_millis(15);
        let mut child = replicate(&url, &new, &["--once"]).stdout(Stdio::null()).stderr(Stdio::null()).spawn().unwrap();
        tokio::time::sleep(Duration::from_millis(40 + round * 12)).await;
        child.kill().unwrap();
        child.wait().unwrap();
        s3.0.lock().unwrap().delay = Duration::ZERO;
        let mut there = 0;
        for f in files.iter().filter(|f| new.join(f).is_file()) {
            assert_eq!(rows(&new.join(f)), rows(&old.join(f)), "round {round}: {f} is not complete");
            there += 1;
        }
        interrupted += (there < files.len()) as usize;
        let out = run(replicate(&url, &new, &["--once"])).await;
        assert!(out.status.success(), "round {round}: {}", text(&out));
        for f in &files {
            assert_eq!(rows(&new.join(f)), rows(&old.join(f)), "round {round}: {f}");
        }
        let left: Vec<_> = std::fs::read_dir(&new)
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .filter(|n| n.contains("restoring") || n.contains(".tmp"))
            .collect();
        assert!(left.is_empty(), "round {round}: {left:?}");
    }
    assert!(interrupted >= 3, "the kills came too late to prove anything: {interrupted}");
}

#[tokio::test(flavor = "multi_thread")]
async fn two_containers_on_one_disk_restore_it_once() {
    let (s3, url) = S3::start().await;
    let tmp = TempDir::new();
    let (old, new, files) = lost_disk(&url, &tmp).await;
    s3.0.lock().unwrap().delay = Duration::from_millis(20);
    let (a, b) = tokio::join!(
        run(replicate(&url, &new, &["--once"])),
        run(replicate(&url, &new, &["--once"]))
    );
    assert!(a.status.success() && b.status.success(), "{}\n----\n{}", text(&a), text(&b));
    let restored = [&a, &b].iter().filter(|o| text(o).contains("restored=12")).count();
    assert_eq!(restored, 1, "{}\n----\n{}", text(&a), text(&b));
    for f in &files {
        assert_eq!(rows(&new.join(f)), rows(&old.join(f)), "{f}");
    }
}
