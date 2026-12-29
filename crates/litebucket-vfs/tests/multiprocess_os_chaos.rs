//! Real Multi-Process OS Chaos Harness for LiteBucket VFS.
//!
//! Spawns genuine OS child processes (via self-re-exec) talking over real TCP loopback HTTP to a
//! fault-injecting S3/R2 mock server (`If-None-Match: *`, `If-Match`, `Range`, `304`, `503`s, and
//! simulated network latency):
//! - 2 concurrent OS writer processes, each running 2 pooled SQLite connections via
//!   `register_uri_vfs()` (`open_dynamic_uri_state` + `BlockingS3Client` + `SyncMode::Batched` +
//!   `write_lease=1` + background flusher), mutating multi-index `sessions`.
//! - 1 concurrent OS `vacuum` process running `DROP TABLE ephemeral_work; VACUUM; CREATE TABLE ...`.
//! - Real OS `SIGKILL` of a writer process mid-flight + fresh OS replacement process.
//! - Cold-boot verification asserting `PRAGMA integrity_check == ["ok"]`, secondary index parity,
//!   complete LTX CRC64 chain verification, and 100% survival of every explicitly flushed commit.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use litebucket_cas::{BlockingS3Client, S3Config};
use litebucket_vfs::{
    LocalBranchRepo, S3SqliteDb, S3VfsOptions, VFS_NAME, flush_all_open_dbs, register_uri_vfs,
};
use parking_lot::Mutex;
use rusqlite::{Connection, OpenFlags};
use sha2::{Digest, Sha256};

struct MockS3State {
    objects: Mutex<BTreeMap<String, (Vec<u8>, String)>>,
    stop: AtomicBool,
    req_counter: AtomicU64,
    injected_503s: AtomicU64,
    fences_412: AtomicU64,
    faults_enabled: AtomicBool,
    latency_ms: u64,
}

impl MockS3State {
    fn compute_etag(body: &[u8]) -> String {
        let hash = Sha256::digest(body);
        format!("\"{}\"", hex::encode(&hash[..16]))
    }
}

fn spawn_mock_s3_server(latency_ms: u64) -> (String, Arc<MockS3State>, std::thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback mock S3");
    listener
        .set_nonblocking(true)
        .expect("set_nonblocking listener");
    let addr = listener.local_addr().unwrap();
    let state = Arc::new(MockS3State {
        objects: Mutex::new(BTreeMap::new()),
        stop: AtomicBool::new(false),
        req_counter: AtomicU64::new(0),
        injected_503s: AtomicU64::new(0),
        fences_412: AtomicU64::new(0),
        faults_enabled: AtomicBool::new(false),
        latency_ms,
    });
    let st_bg = Arc::clone(&state);
    let handle = std::thread::spawn(move || {
        while !st_bg.stop.load(Ordering::Relaxed) {
            match listener.accept() {
                Ok((stream, _)) => {
                    let st = Arc::clone(&st_bg);
                    std::thread::spawn(move || handle_http_conn(stream, st));
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    std::thread::sleep(Duration::from_millis(5));
                }
                Err(_) => break,
            }
        }
    });
    (format!("http://{addr}"), state, handle)
}

fn write_http_response(
    stream: &mut TcpStream,
    status: u16,
    reason: &str,
    headers: &[(&str, String)],
    body: &[u8],
) -> std::io::Result<()> {
    let mut head = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Length: {}\r\nConnection: keep-alive\r\n",
        body.len()
    );
    for (k, v) in headers {
        head.push_str(&format!("{k}: {v}\r\n"));
    }
    head.push_str("\r\n");
    stream.write_all(head.as_bytes())?;
    if !body.is_empty() {
        stream.write_all(body)?;
    }
    stream.flush()
}

fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let Ok(hex_str) = std::str::from_utf8(&bytes[i + 1..i + 3])
            && let Ok(val) = u8::from_str_radix(hex_str, 16)
        {
            out.push(val);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn xml_escape(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

fn handle_http_conn(stream: TcpStream, state: Arc<MockS3State>) {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
    let _ = stream.set_nodelay(true);
    let mut writer = match stream.try_clone() {
        Ok(s) => s,
        Err(_) => return,
    };
    let mut reader = BufReader::new(stream);

    loop {
        let mut req_line = String::new();
        match reader.read_line(&mut req_line) {
            Ok(0) | Err(_) => break,
            Ok(_) => {}
        }
        let req_line = req_line.trim_end_matches(['\r', '\n']);
        if req_line.is_empty() {
            continue;
        }
        let mut parts = req_line.split_whitespace();
        let method = parts.next().unwrap_or("");
        let target = parts.next().unwrap_or("/");

        let mut headers: BTreeMap<String, String> = BTreeMap::new();
        loop {
            let mut line = String::new();
            match reader.read_line(&mut line) {
                Ok(0) | Err(_) => return,
                Ok(_) => {
                    let trimmed = line.trim_end_matches(['\r', '\n']);
                    if trimmed.is_empty() {
                        break;
                    }
                    if let Some((k, v)) = trimmed.split_once(':') {
                        headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
                    }
                }
            }
        }

        let content_len: usize = headers
            .get("content-length")
            .and_then(|v| v.parse().ok())
            .unwrap_or(0);
        let mut body = vec![0u8; content_len];
        if content_len > 0 && reader.read_exact(&mut body).is_err() {
            break;
        }

        if state.latency_ms > 0 {
            std::thread::sleep(Duration::from_millis(state.latency_ms));
        }
        let n = state.req_counter.fetch_add(1, Ordering::Relaxed);
        if state.faults_enabled.load(Ordering::Relaxed) && n % 47 == 13 {
            state.injected_503s.fetch_add(1, Ordering::Relaxed);
            if write_http_response(&mut writer, 503, "SlowDown", &[], b"injected 503").is_err() {
                break;
            }
            continue;
        }

        let (raw_path, raw_query) = match target.split_once('?') {
            Some((p, q)) => (p, Some(q)),
            None => (target, None),
        };
        let path_trimmed = raw_path.trim_start_matches('/');
        let key_opt = match path_trimmed.split_once('/') {
            Some((_bucket, k)) if !k.is_empty() => Some(percent_decode(k)),
            _ => None,
        };

        let resp_ok = match (method, key_opt) {
            ("HEAD", None) | ("PUT", None) => {
                write_http_response(&mut writer, 200, "OK", &[], &[])
            }
            ("GET", None) => {
                let mut prefix = String::new();
                if let Some(q) = raw_query {
                    for pair in q.split('&') {
                        if let Some((k, v)) = pair.split_once('=')
                            && k == "prefix"
                        {
                            prefix = percent_decode(v);
                        }
                    }
                }
                let map = state.objects.lock();
                let mut xml = String::from(
                    r#"<?xml version="1.0" encoding="UTF-8"?><ListBucketResult><Name>chaos</Name><IsTruncated>false</IsTruncated>"#,
                );
                for (k, (b, etag)) in map.range(prefix.clone()..).take_while(|(k, _)| k.starts_with(&prefix)) {
                    xml.push_str(&format!(
                        "<Contents><Key>{}</Key><Size>{}</Size><ETag>{}</ETag></Contents>",
                        xml_escape(k),
                        b.len(),
                        xml_escape(etag)
                    ));
                }
                xml.push_str("</ListBucketResult>");
                write_http_response(
                    &mut writer,
                    200,
                    "OK",
                    &[("Content-Type", "application/xml".to_string())],
                    xml.as_bytes(),
                )
            }
            ("GET", Some(key)) => {
                let map = state.objects.lock();
                match map.get(&key) {
                    None => write_http_response(
                        &mut writer,
                        404,
                        "Not Found",
                        &[],
                        b"<Error><Code>NoSuchKey</Code></Error>",
                    ),
                    Some((data, etag)) => {
                        if let Some(inm) = headers.get("if-none-match")
                            && (inm.trim() == etag.as_str()
                                || inm.trim().trim_matches('"') == etag.trim_matches('"'))
                        {
                            write_http_response(
                                &mut writer,
                                304,
                                "Not Modified",
                                &[("ETag", etag.clone())],
                                &[],
                            )
                        } else if let Some(rng) = headers.get("range")
                            && let Some(spec) = rng.strip_prefix("bytes=")
                            && let Some((s_str, e_str)) = spec.split_once('-')
                            && let (Ok(s), Ok(e)) = (s_str.parse::<usize>(), e_str.parse::<usize>())
                        {
                            let s_clamped = s.min(data.len());
                            let e_clamped = (e + 1).min(data.len());
                            let slice = if s_clamped <= e_clamped {
                                &data[s_clamped..e_clamped]
                            } else {
                                &[]
                            };
                            write_http_response(
                                &mut writer,
                                206,
                                "Partial Content",
                                &[("ETag", etag.clone())],
                                slice,
                            )
                        } else {
                            write_http_response(
                                &mut writer,
                                200,
                                "OK",
                                &[("ETag", etag.clone())],
                                data,
                            )
                        }
                    }
                }
            }
            ("PUT", Some(key)) => {
                let mut map = state.objects.lock();
                if let Some(inm) = headers.get("if-none-match")
                    && inm.trim() == "*"
                    && map.contains_key(&key)
                {
                    state.fences_412.fetch_add(1, Ordering::Relaxed);
                    write_http_response(
                        &mut writer,
                        412,
                        "Precondition Failed",
                        &[],
                        b"<Error><Code>PreconditionFailed</Code></Error>",
                    )
                } else if let Some(im) = headers.get("if-match") {
                    let matches = map
                        .get(&key)
                        .map(|(_, cur)| cur == im.trim() || cur.trim_matches('"') == im.trim().trim_matches('"'))
                        .unwrap_or(false);
                    if !matches {
                        state.fences_412.fetch_add(1, Ordering::Relaxed);
                        write_http_response(
                            &mut writer,
                            412,
                            "Precondition Failed",
                            &[],
                            b"<Error><Code>PreconditionFailed</Code></Error>",
                        )
                    } else {
                        let etag = MockS3State::compute_etag(&body);
                        map.insert(key, (body, etag.clone()));
                        write_http_response(
                            &mut writer,
                            200,
                            "OK",
                            &[("ETag", etag)],
                            &[],
                        )
                    }
                } else {
                    let etag = MockS3State::compute_etag(&body);
                    map.insert(key, (body, etag.clone()));
                    write_http_response(&mut writer, 200, "OK", &[("ETag", etag)], &[])
                }
            }
            ("DELETE", Some(key)) => {
                state.objects.lock().remove(&key);
                write_http_response(&mut writer, 204, "No Content", &[], &[])
            }
            _ => write_http_response(&mut writer, 400, "Bad Request", &[], &[]),
        };
        if resp_ok.is_err() {
            break;
        }
    }
}

/// Child-process worker entrypoint invoked by `real_multiprocess_os_chaos_sigkill_and_vacuum`.
/// Does nothing when run directly by `cargo test` without `LITEBUCKET_CHAOS_ROLE`.
#[test]
fn os_chaos_worker_entrypoint() {
    let Ok(role) = std::env::var("LITEBUCKET_CHAOS_ROLE") else {
        return;
    };
    let prefix = std::env::var("LITEBUCKET_CHAOS_PREFIX").expect("prefix");
    let worker_id = std::env::var("LITEBUCKET_CHAOS_WORKER_ID").unwrap_or_else(|_| "w0".into());
    let iters: usize = std::env::var("LITEBUCKET_CHAOS_ITERS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(18);

    register_uri_vfs();
    let uri = format!(
        "file:{prefix}?vfs={VFS_NAME}&sync_mode=batched&write_lease=1&write_lease_ttl_ms=1200&flush_ms=25&compact_every=12&refresh_ms=40"
    );
    let flags = OpenFlags::SQLITE_OPEN_READ_WRITE
        | OpenFlags::SQLITE_OPEN_CREATE
        | OpenFlags::SQLITE_OPEN_URI;

    let open_conn = || -> Connection {
        let c = Connection::open_with_flags_and_vfs(&uri, flags, VFS_NAME)
            .expect("worker open_with_flags_and_vfs");
        c.execute_batch("PRAGMA busy_timeout = 5000;").unwrap();
        c
    };

    match role.as_str() {
        "writer" => {
            let conn0 = open_conn();
            let conn1 = open_conn();
            for i in 0..iters {
                let conn = if i % 2 == 0 { &conn0 } else { &conn1 };
                let sid = format!("{worker_id}-s-{i}");
                let uid = (i as i64 % 5) + 1;
                let payload = format!("payload-{worker_id}-{i}-{}", "a".repeat((i % 8) * 64 + 16));
                let ts = 1_000 + (i as i64);
                for _attempt in 0..6 {
                    match conn.execute(
                        "INSERT OR REPLACE INTO sessions (id, user_id, payload, last_activity) VALUES (?1, ?2, ?3, ?4)",
                        rusqlite::params![&sid, uid, &payload, ts],
                    ) {
                        Ok(_) => {
                            // Explicitly flush every 3rd commit and record durable ID on stdout!
                            if i % 3 == 0 && conn.execute_batch("PRAGMA litebucket_flush;").is_ok() {
                                println!("DURABLE:{sid}");
                                let _ = std::io::stdout().flush();
                            }
                            break;
                        }
                        Err(_) => {
                            std::thread::sleep(Duration::from_millis(25));
                        }
                    }
                }
                std::thread::sleep(Duration::from_millis(12));
            }
            let _ = flush_all_open_dbs();
        }
        "vacuum" => {
            let conn = open_conn();
            for i in 0..iters {
                let sql = format!(
                    "DROP TABLE IF EXISTS ephemeral_work;
                     VACUUM;
                     CREATE TABLE IF NOT EXISTS ephemeral_work (id INTEGER PRIMARY KEY, body TEXT NOT NULL);
                     INSERT INTO ephemeral_work (body) VALUES ('vac-{i}-' || hex(zeroblob(4096)));"
                );
                let _ = conn.execute_batch(&sql);
                let _ = conn.execute_batch("PRAGMA litebucket_flush;");
                std::thread::sleep(Duration::from_millis(40));
            }
            let _ = flush_all_open_dbs();
        }
        "end" => {
            // Until its end, only this process has the commits. It closes nothing, like an app with a pool.
            let uri = |n| format!("file:{prefix}/{n}?vfs={VFS_NAME}&sync_mode=batched&write_lease=1&flush_ms=60000");
            let all: Vec<_> =
                (0..iters).map(|n| Connection::open_with_flags_and_vfs(uri(n), flags, VFS_NAME).unwrap()).collect();
            for db in &all {
                db.execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY); INSERT INTO t VALUES (1)").unwrap();
            }
            println!("READY");
            std::io::stdin().read_line(&mut String::new()).unwrap();
            for db in &all {
                db.execute_batch("INSERT INTO t VALUES (2)").unwrap();
            }
            std::process::exit(7);
        }
        other => panic!("unknown chaos role: {other}"),
    }
}

#[test]
fn real_multiprocess_os_chaos_sigkill_and_vacuum() {
    let (endpoint, state, server_handle) = spawn_mock_s3_server(2);
    let prefix = "os-chaos/main";

    // Bootstrap schema cleanly via real BlockingS3Client over TCP loopback
    let s3_cfg = S3Config {
        endpoint: endpoint.clone(),
        bucket: "chaos".to_string(),
        region: "us-east-1".to_string(),
        access_key: "test".to_string(),
        secret_key: "test".to_string(),
        session_token: None,
        force_path_style: true,
        connect_timeout_ms: 5_000,
        request_timeout_ms: 10_000,
        max_retries: 3,
    };
    {
        let client = Arc::new(BlockingS3Client::new(s3_cfg.clone()).expect("bootstrap s3 client"));
        let mut opts = S3VfsOptions::new(prefix);
        opts.write_lease = true;
        opts.write_lease_ttl_ms = 1_200;
        let db = S3SqliteDb::open_with_store(client, opts).expect("bootstrap db");
        db.conn()
            .execute_batch(
                "CREATE TABLE sessions (
                    id TEXT PRIMARY KEY,
                    user_id INTEGER NOT NULL,
                    payload TEXT NOT NULL,
                    last_activity INTEGER NOT NULL
                 );
                 CREATE INDEX sessions_user_id_index ON sessions(user_id);
                 CREATE INDEX sessions_last_activity_index ON sessions(last_activity);
                 CREATE TABLE ephemeral_work (id INTEGER PRIMARY KEY, body TEXT NOT NULL);
                 INSERT INTO sessions (id, user_id, payload, last_activity) VALUES ('genesis', 1, 'ok', 1);
                 INSERT INTO ephemeral_work (body) VALUES (hex(zeroblob(4096))), (hex(zeroblob(4096)));",
            )
            .expect("bootstrap schema");
        db.release_write_lease();
    }

    // Enable transient 503 injection during multi-process chaos
    state.faults_enabled.store(true, Ordering::Relaxed);

    let exe = std::env::current_exe().expect("current_exe");
    let spawn_child = |role: &str, worker_id: &str, iters: usize| {
        Command::new(&exe)
            .args(["--exact", "os_chaos_worker_entrypoint", "--nocapture"])
            .env("LITEBUCKET_CHAOS_ROLE", role)
            .env("LITEBUCKET_CHAOS_PREFIX", prefix)
            .env("LITEBUCKET_CHAOS_WORKER_ID", worker_id)
            .env("LITEBUCKET_CHAOS_ITERS", iters.to_string())
            .env("LITEBUCKET_ENDPOINT", &endpoint)
            .env("LITEBUCKET_BUCKET", "chaos")
            .env("LITEBUCKET_REGION", "us-east-1")
            .env("LITEBUCKET_ACCESS_KEY_ID", "test")
            .env("LITEBUCKET_SECRET_ACCESS_KEY", "test")
            .env("LITEBUCKET_FORCE_PATH_STYLE", "true")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn child OS process")
    };

    // Launch 2 OS writers (each with 2 pooled connections) + 1 OS VACUUM container concurrently!
    let mut writer_victim = spawn_child("writer", "w-victim", 40);
    let writer_survivor = spawn_child("writer", "w-surv", 14);
    let vacuum_proc = spawn_child("vacuum", "vac", 4);

    // Let them hammer the DB concurrently over real TCP, then hard SIGKILL writer_victim mid-flight!
    std::thread::sleep(Duration::from_millis(650));
    let _ = writer_victim.kill();
    let victim_out = writer_victim.wait_with_output().expect("wait killed victim");

    // Spawn a fresh replacement OS writer right after SIGKILL!
    let writer_repl = spawn_child("writer", "w-repl", 10);

    let surv_out = writer_survivor.wait_with_output().expect("wait survivor");
    let vac_out = vacuum_proc.wait_with_output().expect("wait vacuum");
    let repl_out = writer_repl.wait_with_output().expect("wait replacement");

    assert!(
        surv_out.status.success(),
        "writer_survivor failed: stderr={}",
        String::from_utf8_lossy(&surv_out.stderr)
    );
    assert!(
        vac_out.status.success(),
        "vacuum_proc failed: stderr={}",
        String::from_utf8_lossy(&vac_out.stderr)
    );
    assert!(
        repl_out.status.success(),
        "writer_repl failed: stderr={}",
        String::from_utf8_lossy(&repl_out.stderr)
    );

    let mut expected_durable: BTreeSet<String> = BTreeSet::from(["genesis".to_string()]);
    for out in [&victim_out, &surv_out, &repl_out] {
        for line in String::from_utf8_lossy(&out.stdout).lines() {
            if let Some(sid) = line.strip_prefix("DURABLE:") {
                expected_durable.insert(sid.trim().to_string());
            }
        }
    }

    // Pause fault injection and perform a brand-new cold boot verification over TCP!
    state.faults_enabled.store(false, Ordering::Relaxed);
    let verifier_client = Arc::new(BlockingS3Client::new(s3_cfg).expect("verifier client"));
    let cold = S3SqliteDb::open_with_store(verifier_client, S3VfsOptions::new(prefix))
        .expect("cold boot after multi-process OS chaos");

    // 1. Full PRAGMA integrity_check (ALL rows!)
    let mut stmt = cold.conn().prepare("PRAGMA integrity_check;").unwrap();
    let integrity_rows: Vec<String> = stmt
        .query_map([], |r| r.get::<_, String>(0))
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(
        integrity_rows,
        vec!["ok".to_string()],
        "CRITICAL: PRAGMA integrity_check failed after multi-process OS chaos: {integrity_rows:?}"
    );

    // 2. Complete LTX CRC64 chain verification
    cold.verify_ltx_chain()
        .expect("LTX chain verification must pass after multi-process OS chaos");

    // 3. Secondary index vs table scan exact count parity (catches ghost index entries!)
    let actual_ids: BTreeSet<String> = {
        let mut s = cold.conn().prepare("SELECT id FROM sessions").unwrap();
        s.query_map([], |r| r.get::<_, String>(0))
            .unwrap()
            .map(|r| r.unwrap())
            .collect()
    };
    let idx_act: i64 = cold
        .conn()
        .query_row(
            "SELECT COUNT(*) FROM sessions INDEXED BY sessions_last_activity_index",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let idx_usr: i64 = cold
        .conn()
        .query_row(
            "SELECT COUNT(*) FROM sessions INDEXED BY sessions_user_id_index",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(idx_act, actual_ids.len() as i64, "last_activity index count mismatch");
    assert_eq!(idx_usr, actual_ids.len() as i64, "user_id index count mismatch");

    // 4. Every explicitly flushed durable row MUST survive SIGKILL + concurrent VACUUM!
    assert!(
        expected_durable.len() >= 3,
        "expected >= 3 durable flushed rows from child OS processes, got {}",
        expected_durable.len()
    );
    for sid in &expected_durable {
        assert!(
            actual_ids.contains(sid),
            "DURABLE ROW LOST AFTER MULTI-PROCESS OS CHAOS: {sid}"
        );
    }

    eprintln!(
        "multi-process OS chaos passed: total_rows={} verified_durable={} s3_reqs={} injected_503s={} s3_412s={}",
        actual_ids.len(),
        expected_durable.len(),
        state.req_counter.load(Ordering::Relaxed),
        state.injected_503s.load(Ordering::Relaxed),
        state.fences_412.load(Ordering::Relaxed),
    );

    state.stop.store(true, Ordering::Relaxed);
    let _ = server_handle.join();
}

// ---------------------------------------------------------------------------
// The end of a process that closes nothing
// ---------------------------------------------------------------------------

/// A process with this many open databases commits, and ends with `exit(7)`. Returns its exit code, and what it said on
/// stderr.
fn end_of_a_process(databases: usize) -> (Arc<MockS3State>, String, Option<i32>, String) {
    let (endpoint, state, _server) = spawn_mock_s3_server(0);
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "os_chaos_worker_entrypoint", "--nocapture"])
        .env("LITEBUCKET_CHAOS_ROLE", "end")
        .env("LITEBUCKET_CHAOS_PREFIX", "app")
        .env("LITEBUCKET_CHAOS_ITERS", databases.to_string())
        .env("LITEBUCKET_ENDPOINT", &endpoint)
        .env("LITEBUCKET_BUCKET", "chaos")
        .env("LITEBUCKET_REGION", "us-east-1")
        .env("LITEBUCKET_ACCESS_KEY_ID", "test")
        .env("LITEBUCKET_SECRET_ACCESS_KEY", "test")
        .env("LITEBUCKET_FORCE_PATH_STYLE", "true")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let ready = BufReader::new(child.stdout.take().unwrap()).lines().map_while(Result::ok).any(|l| l.contains("READY"));
    assert!(ready, "the process did not get to its last commit");
    child.stdin.take().unwrap().write_all(b"go\n").unwrap();
    let out = child.wait_with_output().unwrap();
    (state, endpoint, out.status.code(), String::from_utf8_lossy(&out.stderr).into_owned())
}

#[test]
fn a_process_that_ends_uploads_its_last_commits_and_gives_back_the_lease() {
    for databases in [1, 3] {
        let (state, endpoint, code, stderr) = end_of_a_process(databases);
        assert_eq!(code, Some(7), "with {databases} open: {stderr}");
        assert!(!stderr.contains("[litebucket]"), "{stderr}");
        for n in 0..databases {
            let lease = state.objects.lock()[&format!("app/{n}/write_lock.json")].0.clone();
            let lease: serde_json::Value = serde_json::from_slice(&lease).unwrap();
            assert_eq!(lease["expires_at_ms"], 0, "the next process has to wait: {lease}");
            let client = BlockingS3Client::new(S3Config {
                endpoint: endpoint.clone(),
                bucket: "chaos".into(),
                region: "us-east-1".into(),
                access_key: "test".into(),
                secret_key: "test".into(),
                session_token: None,
                force_path_style: true,
                connect_timeout_ms: 5_000,
                request_timeout_ms: 10_000,
                max_retries: 3,
            });
            let db = S3SqliteDb::open_with_store(Arc::new(client.unwrap()), S3VfsOptions::new(format!("app/{n}")));
            let rows = db.unwrap().conn().query_row("SELECT count(*) FROM t", [], |r| r.get::<_, i64>(0)).unwrap();
            assert_eq!(rows, 2, "a commit that said OK is missing from database {n} of {databases}");
        }
        state.stop.store(true, Ordering::Relaxed);
    }
}

// ---------------------------------------------------------------------------
// Local branching: unfinished snapshot copies of live and of killed processes
// ---------------------------------------------------------------------------

/// Child process of the tests below: takes one checkpoint. Does nothing when run by `cargo test`.
#[cfg(unix)]
#[test]
fn checkpoint_worker_entrypoint() {
    if let Ok(db) = std::env::var("LITEBUCKET_CHECKPOINT_DB") {
        let repo = LocalBranchRepo::open(db).unwrap();
        repo.checkpoint("main", Some("worker")).unwrap();
    }
}

#[cfg(unix)]
struct CheckpointFixture {
    dir: std::path::PathBuf,
    db: std::path::PathBuf,
    repo: LocalBranchRepo,
    /// Keeps the WAL from being emptied, so that a checkpoint copies the database (tens of
    /// milliseconds) even where the filesystem could clone it at once.
    _conn: Connection,
}

#[cfg(unix)]
impl CheckpointFixture {
    /// Large enough to stop a checkpoint in the middle of its copy.
    fn new(tag: &str) -> Self {
        Self::with_rows(tag, 8000)
    }

    fn with_rows(tag: &str, rows: usize) -> Self {
        let dir = std::env::temp_dir().join(format!("lb-live-tmp-{tag}-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let db = dir.join("app.sqlite3");
        let conn = Connection::open(&db).unwrap();
        conn.execute_batch(&format!(
            "PRAGMA journal_mode = WAL; PRAGMA synchronous = OFF; PRAGMA wal_autocheckpoint = 0;
             CREATE TABLE t (id INTEGER PRIMARY KEY, body BLOB);
             WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < {rows})
             INSERT INTO t SELECT i, zeroblob(4000) FROM n;",
        ))
        .unwrap();
        let (repo, _) = LocalBranchRepo::init(&db).unwrap();
        Self { dir, db, repo, _conn: conn }
    }

    fn spawn_checkpoint(&self) -> std::process::Child {
        Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "checkpoint_worker_entrypoint", "--nocapture"])
            .env("LITEBUCKET_CHECKPOINT_DB", &self.db)
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap()
    }

    /// Hidden files in `revisions/`: copies that are not finished, and whatever goes with them.
    fn unfinished(&self) -> BTreeSet<std::path::PathBuf> {
        std::fs::read_dir(self.repo.catalog_dir().join("revisions"))
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|p| p.file_name().unwrap().to_str().unwrap().starts_with('.'))
            .collect()
    }

    /// Start a checkpoint in another process and stop it (`SIGSTOP`) while its copy is unfinished.
    fn checkpoint_stopped_midway(&self) -> (std::process::Child, std::path::PathBuf) {
        let before = self.unfinished();
        for _ in 0..50 {
            let mut child = self.spawn_checkpoint();
            let copy = loop {
                let new = self.unfinished().into_iter().find(|p| {
                    !before.contains(p) && p.extension().is_some_and(|e| e == "sqlite3")
                });
                if new.is_some() || child.try_wait().unwrap().is_some() {
                    break new;
                }
            };
            let Some(copy) = copy else { continue };
            let pid = child.id() as libc::pid_t;
            let mut status = 0;
            // SAFETY: `pid` is our own child and has not been waited for; `status` is a valid int.
            unsafe {
                libc::kill(pid, libc::SIGSTOP);
                libc::waitpid(pid, &mut status, libc::WUNTRACED);
            }
            if libc::WIFSTOPPED(status) {
                if copy.exists() {
                    return (child, copy);
                }
                resume(&child);
                assert!(child.wait().unwrap().success());
            }
        }
        panic!("never caught a checkpoint in the middle of its copy");
    }
}

#[cfg(unix)]
impl Drop for CheckpointFixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

#[cfg(unix)]
fn resume(child: &std::process::Child) {
    // SAFETY: plain signal to our own child, which has not been waited for.
    unsafe { libc::kill(child.id() as libc::pid_t, libc::SIGCONT) };
}

#[cfg(unix)]
fn assert_succeeded(child: std::process::Child, what: &str) {
    let out = child.wait_with_output().unwrap();
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{what} failed: {}\n{stderr}", out.status);
}

#[cfg(unix)]
#[test]
fn other_processes_never_remove_the_unfinished_copy_of_a_live_one() {
    let f = CheckpointFixture::new("live");
    let (slow, copy) = f.checkpoint_stopped_midway();

    // Everything that sweeps, while `slow` is in the middle of its copy.
    assert_succeeded(f.spawn_checkpoint(), "a checkpoint next to the slow one");
    let other = LocalBranchRepo::open(&f.db).unwrap();
    LocalBranchRepo::init(&f.db).unwrap();
    other.gc_branches(None, false).unwrap();
    other.prune_revisions("main", &["none".into()], 1, &[], false).unwrap();
    let survived = copy.exists();

    resume(&slow);
    assert_succeeded(slow, "the slow checkpoint");
    assert!(survived, "{} was removed under a live process", copy.display());
    let revs = f.repo.log(Some("main"), 50).unwrap();
    let made: Vec<_> = revs.iter().filter(|r| r.label.as_deref() == Some("worker")).collect();
    assert!(made.len() >= 2, "{revs:?}");
    for rev in made {
        assert!(f.repo.verify(&rev.rev_id).unwrap().ok);
    }
    assert_eq!(f.unfinished(), BTreeSet::new());
}

#[cfg(unix)]
#[test]
fn the_unfinished_copy_of_a_killed_process_is_removed_by_the_next_command() {
    let f = CheckpointFixture::new("killed");
    let (slow, live_copy) = f.checkpoint_stopped_midway();
    let (mut killed, dead_copy) = f.checkpoint_stopped_midway();
    killed.kill().unwrap();
    killed.wait().unwrap();
    assert!(dead_copy.exists());

    LocalBranchRepo::open(&f.db).unwrap();
    assert!(!dead_copy.exists(), "{} was left behind", dead_copy.display());
    assert!(live_copy.exists(), "{} was removed under a live process", live_copy.display());

    resume(&slow);
    assert_succeeded(slow, "the slow checkpoint");
    LocalBranchRepo::open(&f.db).unwrap();
    assert_eq!(f.unfinished(), BTreeSet::new());
}

#[cfg(unix)]
#[test]
fn a_repo_in_a_read_only_directory_still_opens() {
    use std::os::unix::fs::PermissionsExt;
    let f = CheckpointFixture::new("readonly");
    let (mut killed, dead_copy) = f.checkpoint_stopped_midway();
    killed.kill().unwrap();
    killed.wait().unwrap();
    let revisions = f.repo.catalog_dir().join("revisions");
    let chmod = |mode| {
        std::fs::set_permissions(&revisions, std::fs::Permissions::from_mode(mode)).unwrap()
    };

    chmod(0o555);
    let opened = LocalBranchRepo::open(&f.db).and_then(|r| r.log(Some("main"), 10));
    chmod(0o755);
    assert_eq!(opened.unwrap().len(), 1);
    // Root ignores the mode, and may already have removed it.
    LocalBranchRepo::open(&f.db).unwrap();
    assert!(!dead_copy.exists());
}

// ---------------------------------------------------------------------------
// Local branching: `gc` and `prune` while another process makes a revision and has yet to record
// what it needs it for
// ---------------------------------------------------------------------------

/// Child process of the tests below: runs one command. Does nothing when run by `cargo test`.
#[cfg(unix)]
#[test]
fn local_command_entrypoint() {
    let Ok(db) = std::env::var("LITEBUCKET_LOCAL_DB") else { return };
    let arg = |name: &str| std::env::var(name).unwrap();
    let repo = LocalBranchRepo::open(db).unwrap();
    let opts = litebucket_vfs::LogicalMergeOptions::default();
    litebucket_vfs::set_at_place_for_test(stop_at_place);
    match arg("LITEBUCKET_LOCAL_COMMAND").as_str() {
        "branch" => drop(repo.branch("main", "x", None, None, false).unwrap()),
        "branch --rev" => {
            drop(repo.branch("main", "x", Some(&arg("LITEBUCKET_LOCAL_REV")), None, false).unwrap())
        }
        "changeset" => drop(repo.create_changeset("b", "main", None).unwrap()),
        "changeset --mode exact" => {
            let exact = litebucket_vfs::ChangesetApplyMode::Exact;
            drop(repo.create_changeset_with_binding("b", "main", None, exact, &opts, None).unwrap());
        }
        "pr" => drop(repo.create_pr_with_policy("b", "main", "x", "test", &opts).unwrap()),
        "recover" => {
            let req = serde_json::json!({
                "from_rev_id": arg("LITEBUCKET_LOCAL_REV"),
                "target_branch": "main",
                "tables": ["lost"],
                "repair_branch_name": "x",
            });
            drop(repo.recover_selective(&serde_json::from_value(req).unwrap()).unwrap());
        }
        "gc" => drop(repo.gc_branches(None, false).unwrap()),
        "checkpoint" => drop(repo.checkpoint("main", None).unwrap()),
        "checkpoint --merkle" => drop(repo.checkpoint_with_merkle("main", None).unwrap()),
        "restore" => drop(repo.restore_revision(&arg("LITEBUCKET_LOCAL_REV"), "b").unwrap()),
        "diff" => drop(repo.diff("main", "b", true, true, 5).unwrap()),
        "merge" => assert!(repo.merge("b", "main", None, &opts).unwrap().applied),
        "verify" => assert!(repo.verify("main").unwrap().ok),
        "validate" => assert!(repo.validate_changeset(&arg("LITEBUCKET_LOCAL_REV"), &opts).unwrap().valid),
        "apply" => assert!(repo.apply_changeset(&arg("LITEBUCKET_LOCAL_REV"), &opts).unwrap().applied),
        other => panic!("unknown command {other}"),
    }
}

/// Stops this process at the place named by `LITEBUCKET_LOCAL_STOP`. Only once: a command whose revision is gone tries again.
#[cfg(unix)]
fn stop_at_place(place: &str) {
    static STOPPED: AtomicBool = AtomicBool::new(false);
    if std::env::var("LITEBUCKET_LOCAL_STOP").is_ok_and(|stop| stop == place) && !STOPPED.swap(true, Ordering::SeqCst) {
        // SAFETY: a signal to this very process, which goes on with `SIGCONT`.
        unsafe { libc::raise(libc::SIGSTOP) };
    }
}

/// Wait until `child` has stopped or ended. Did it stop?
#[cfg(unix)]
fn has_stopped(child: &std::process::Child) -> bool {
    // SAFETY: our own child, which has not been waited for, and a zeroed `siginfo_t` for the kernel to fill in. `WNOWAIT` leaves an
    // exit for `Child`.
    unsafe {
        let mut info: libc::siginfo_t = std::mem::zeroed();
        let options = libc::WSTOPPED | libc::WEXITED | libc::WNOWAIT;
        assert_eq!(libc::waitid(libc::P_PID, child.id(), &mut info, options), 0);
        info.si_code == libc::CLD_STOPPED
    }
}

#[cfg(unix)]
impl CheckpointFixture {
    /// A `main` whose rows in `lost` are gone since the first revision, and a branch `b` with one
    /// more row in `t`. Returns that first revision.
    fn with_branch(tag: &str) -> (Self, String) {
        let f = Self::with_rows(tag, 50);
        f._conn.execute_batch("CREATE TABLE lost (id INTEGER PRIMARY KEY); INSERT INTO lost VALUES (1), (2);").unwrap();
        let first = f.repo.checkpoint("main", Some("first")).unwrap().rev_id;
        f._conn.execute_batch("DELETE FROM lost;").unwrap();
        f.repo.branch("main", "b", None, None, false).unwrap();
        f.repo.open_branch_conn("b").unwrap().execute("INSERT INTO t VALUES (100000, 'b')", []).unwrap();
        (f, first)
    }

    fn catalog(&self) -> Connection {
        Connection::open(self.repo.catalog_dir().join("catalog.sqlite3")).unwrap()
    }

    fn count(&self, sql: &str) -> i64 {
        self.catalog().query_row(sql, [], |r| r.get(0)).unwrap()
    }

    fn has_file(&self, dir: &str, matches: impl Fn(&str) -> bool) -> bool {
        std::fs::read_dir(self.repo.catalog_dir().join(dir))
            .unwrap()
            .any(|e| matches(e.unwrap().file_name().to_str().unwrap()))
    }

    /// Runs `command`, which makes a branch or a pull request `x` if it makes one.
    fn spawn_command(&self, command: &str, rev: &str, stop: &str) -> std::process::Child {
        Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "local_command_entrypoint", "--nocapture"])
            .env("LITEBUCKET_LOCAL_DB", &self.db)
            .env("LITEBUCKET_LOCAL_COMMAND", command)
            .env("LITEBUCKET_LOCAL_REV", rev)
            .env("LITEBUCKET_LOCAL_STOP", stop)
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap()
    }

    /// Run `command` in another process, which stops itself at this place. No disk is too fast for that.
    fn hold(&self, command: &str, rev: &str, place: &str) -> std::process::Child {
        let child = self.spawn_command(command, rev, place);
        if !has_stopped(&child) {
            assert_succeeded(child, command);
            panic!("`{command}` never got to \"{place}\"");
        }
        child
    }

    /// Run `command` in another process and stop it (`SIGSTOP`) once `reached` holds. Checked again
    /// after it has stopped, so it really is held there. `None` if it was too fast, and is done.
    fn stop_once(&self, command: &str, mut reached: impl FnMut() -> bool) -> Option<std::process::Child> {
        let mut child = self.spawn_command(command, "", "");
        while !reached() && child.try_wait().unwrap().is_none() {}
        if child.try_wait().unwrap().is_none() {
            // SAFETY: a signal to our own child, which has not been waited for.
            unsafe { libc::kill(child.id() as libc::pid_t, libc::SIGSTOP) };
            if has_stopped(&child) && reached() {
                return Some(child);
            }
            resume(&child);
        }
        assert_succeeded(child, command);
        None
    }

    /// What other processes may do meanwhile: new checkpoints of both branches, so that nothing else
    /// keeps the older revisions, then `gc` and `prune`. The latter spares `protect`.
    fn collect(&self, protect: &str) {
        self._conn.execute("INSERT INTO t (body) VALUES ('later')", []).unwrap();
        self.repo.checkpoint("main", Some("auto")).unwrap();
        if self.repo.branch_path("b").is_ok() {
            self.repo.open_branch_conn("b").unwrap().execute("INSERT INTO t (body) VALUES ('later')", []).unwrap();
            self.repo.checkpoint("b", Some("auto")).unwrap();
            self.repo.prune_revisions("b", &[], 1, &[protect.into()], false).unwrap();
        }
        self.repo.gc_branches(None, false).unwrap();
        self.repo.prune_revisions("main", &[], 1, &[protect.into()], false).unwrap();
    }

    /// Everything in the catalog must have what it needs, and every file must be in the catalog.
    fn assert_whole(&self) {
        let cat = self.catalog();
        let missing: Vec<String> = cat
            .prepare(
                "WITH needs(who, rev) AS (
                    SELECT 'branch ' || name, head_rev_id FROM branches WHERE status = 'active'
                    UNION ALL SELECT 'branch ' || name, fork_rev_id FROM branches WHERE status = 'active' AND fork_rev_id IS NOT NULL
                    UNION ALL SELECT 'changeset ' || id, base_rev_id FROM changesets WHERE status = 'open'
                    UNION ALL SELECT 'changeset ' || id, source_rev_id FROM changesets WHERE status = 'open'
                    UNION ALL SELECT 'pr ' || id, base_rev_id FROM data_prs WHERE status = 'open'
                    UNION ALL SELECT 'pr ' || id, reviewed_rev_id FROM data_prs WHERE status = 'open')
                 SELECT who || ' needs ' || rev FROM needs WHERE rev NOT IN (SELECT rev_id FROM revisions)",
            )
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert!(missing.is_empty(), "revisions are gone: {missing:?}");
        let rows: BTreeSet<String> = cat
            .prepare("SELECT rev_id || '.sqlite3' FROM revisions")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        let files: BTreeSet<String> = std::fs::read_dir(self.repo.catalog_dir().join("revisions"))
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .filter(|n| !n.ends_with("-wal") && !n.ends_with("-shm") && !n.ends_with(".merkle.json"))
            .collect();
        assert_eq!(files, rows, "files in revisions/, and rows in the catalog");
    }
}

#[cfg(unix)]
#[test]
fn gc_and_prune_never_take_the_base_of_a_branch_being_created() {
    for command in ["branch", "recover"] {
        let (f, first) = CheckpointFixture::with_branch("gc-branch");
        let child = f.hold(command, &first, "branch copied");
        f.collect(&first);
        resume(&child);
        assert_succeeded(child, command);
        f.assert_whole();
        // `collect` made a checkpoint of `main` meanwhile.
        let newer = "SELECT COUNT(*) FROM branches b JOIN revisions r ON r.rev_id = b.head_rev_id
                     JOIN revisions n ON n.branch_name = 'main' AND n.created_at_ms > r.created_at_ms
                     WHERE b.name = 'main'";
        assert_eq!(f.count(newer), 0, "{command}: the head of main went back");
        if command == "branch" {
            f.repo.open_branch_conn("x").unwrap().execute("INSERT INTO t VALUES (200000, 'x')", []).unwrap();
            assert!(f.repo.merge("x", "main", None, &Default::default()).unwrap().applied);
        }
    }
}

/// Where the filesystem can clone, `branch` uses the newest revision again if `main` is unchanged.
/// Nothing but `main` needs that one, so it may be gone before the branch is recorded.
#[cfg(unix)]
#[test]
fn gc_and_prune_never_leave_a_branch_without_the_revision_it_reuses() {
    let (f, _) = CheckpointFixture::with_branch("gc-reuse");
    f._conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(())).unwrap();
    let head = f.repo.checkpoint("main", Some("auto")).unwrap();
    std::fs::copy(&f.db, &head.snapshot_path).unwrap(); // byte for byte, as a clone is
    let child = f.hold("branch", "", "branch copied");
    assert_eq!(f.repo.log(Some("main"), 1).unwrap()[0].rev_id, head.rev_id, "it did not reuse it");
    f.collect("");
    assert!(f.repo.get_revision(&head.rev_id).is_err());
    resume(&child);
    assert_succeeded(child, "branch");
    f.assert_whole();
    f.repo.open_branch_conn("x").unwrap().execute("INSERT INTO t VALUES (200000, 'x')", []).unwrap();
    assert!(f.repo.merge("x", "main", None, &Default::default()).unwrap().applied);
}

/// A revision asked for by name may be pruned meanwhile, but then there must be no branch.
#[cfg(unix)]
#[test]
fn a_branch_from_a_revision_that_is_pruned_meanwhile_fails() {
    let (f, first) = CheckpointFixture::with_branch("gc-rev");
    let child = f.hold("branch --rev", &first, "branch copied");
    f.collect("");
    assert!(f.repo.get_revision(&first).is_err());
    resume(&child);
    let out = child.wait_with_output().unwrap();
    assert!(!out.status.success(), "it made a branch that can never be merged");
    assert!(String::from_utf8_lossy(&out.stderr).contains(&first), "{out:?}");
    assert!(f.repo.branch_path("x").is_err());
    f.assert_whole();
}

#[cfg(unix)]
#[test]
fn gc_and_prune_never_take_the_revisions_of_a_changeset_that_is_hashing_its_target() {
    // Only `exact` mode hashes it. `pr` and `recover` never do.
    collect_during_changeset("target copied", &["changeset --mode exact"]);
}

/// By now it may have read all it needs from both revisions, and not notice that they are gone.
#[cfg(unix)]
#[test]
fn gc_and_prune_never_take_the_revisions_of_a_changeset_that_is_being_computed() {
    collect_during_changeset("changeset computed", &["changeset", "changeset --mode exact", "pr", "recover"]);
}

#[cfg(unix)]
fn collect_during_changeset(place: &str, commands: &[&str]) {
    for &command in commands {
        let (f, first) = CheckpointFixture::with_branch("gc-changeset");
        let child = f.hold(command, &first, place);
        f.collect(&first);
        if command == "recover" {
            // Its own branch gets a new revision too.
            f.repo.open_branch_conn("x").unwrap().execute_batch("CREATE TABLE later (id)").unwrap();
            f.repo.checkpoint("x", Some("auto")).unwrap();
            f.repo.gc_branches(None, false).unwrap();
        }
        resume(&child);
        assert_succeeded(child, command);
        f.assert_whole();
        for cs in f.repo.list_changesets(Some("open")).unwrap() {
            let opts = Default::default();
            let valid = f.repo.validate_changeset(&cs.id, &opts).unwrap();
            assert!(valid.valid, "{command}: {valid:?}");
            assert!(f.repo.apply_changeset(&cs.id, &opts).unwrap().applied, "{command}");
        }
    }
}

/// Killed between the first and the last file: the catalog must not list a file that is gone.
#[cfg(unix)]
#[test]
fn a_gc_killed_while_it_deletes_leaves_no_revision_without_its_file() {
    const OLD: usize = 2_000;
    let (f, _) = CheckpointFixture::with_branch("gc-dies");
    let old = |i: usize| f.repo.catalog_dir().join(format!("revisions/rev-old-{i}.sqlite3"));
    let caught = (0..20).find_map(|_| {
        let mut cat = f.catalog();
        let tx = cat.transaction().unwrap();
        for i in 0..OLD {
            std::fs::write(old(i), "").unwrap();
            tx.execute(
                "INSERT INTO revisions (rev_id, branch_name, snapshot_path, label, strategy, bytes_copied, sha256, created_at_ms)
                 VALUES ('rev-old-' || ?1, 'main', ?2, 'fork:old', 'copy', 0, '', 0)",
                rusqlite::params![i as i64, old(i).to_str().unwrap()],
            )
            .unwrap();
        }
        tx.commit().unwrap();
        f.stop_once("gc", || !old(0).exists() && old(OLD - 1).exists())
    });
    let mut child = caught.expect("never caught `gc` while it was deleting");
    child.kill().unwrap();
    child.wait().unwrap();
    let without_file = || {
        let all = f.repo.log(None, 2 * OLD).unwrap();
        all.iter().filter(|r| !std::path::Path::new(&r.snapshot_path).exists()).count()
    };
    assert_eq!(without_file(), 0, "revisions in the catalog have lost their file");
    f.repo.gc_branches(None, false).unwrap();
    assert_eq!(f.count("SELECT COUNT(*) FROM revisions WHERE label = 'fork:old'"), 0);
    assert_eq!(without_file(), 0);
}

/// `prune` removes the row first and the file afterwards. In between, comparing works as if nothing
/// had happened.
#[cfg(unix)]
#[test]
fn a_changeset_whose_revision_has_left_the_catalog_but_not_the_disk_makes_another() {
    let (f, _) = CheckpointFixture::with_branch("gc-row");
    let child = f.hold("changeset", "", "changeset computed");
    let made = f.repo.log(Some("b"), 1).unwrap().remove(0);
    assert!(made.label.unwrap().starts_with("changeset:"));
    f.catalog().execute("DELETE FROM revisions WHERE rev_id = ?1", [&made.rev_id]).unwrap();
    resume(&child);
    assert_succeeded(child, "changeset");
    std::fs::remove_file(&made.snapshot_path).unwrap();
    f.assert_whole();
}

#[cfg(unix)]
#[test]
fn a_command_killed_before_it_records_its_revision_leaves_nothing_behind() {
    for (command, place) in [
        ("branch", "branch copied"),
        ("changeset --mode exact", "target copied"),
        ("changeset", "changeset computed"),
    ] {
        let (f, first) = CheckpointFixture::with_branch("gc-killed");
        let mut child = f.hold(command, &first, place);
        child.kill().unwrap();
        child.wait().unwrap();
        f.collect("");
        f.assert_whole();
        assert_eq!(f.count("SELECT COUNT(*) FROM revisions WHERE label = 'fork:x' OR label GLOB 'changeset:*'"), 0, "{command}");
        assert!(!f.has_file("branches", |n| n.starts_with('.')), "{command}");
    }
}

/// Each of these copies the whole database. If it's killed then, the copy must not stay forever. If it's only slow, nobody may take it away.
#[cfg(unix)]
#[test]
fn a_command_killed_after_its_copy_leaves_none_behind() {
    for command in ["checkpoint", "checkpoint --merkle", "restore", "diff", "merge", "verify", "validate", "apply", "changeset", "changeset --mode exact", "pr"] {
        let mut stops = vec![(true, "copied"), (false, "copied")];
        match command {
            "checkpoint" | "merge" | "changeset" | "pr" => stops.extend([(true, "revision hashed"), (false, "revision hashed")]),
            "changeset --mode exact" => stops.push((true, "target copied")),
            _ => {}
        }
        for (killed, place) in stops {
            let (f, first) = CheckpointFixture::with_branch("copy");
            // Both databases are in use, or `diff` and `merge` read them where they are.
            let branch = f.repo.open_branch_conn("b").unwrap();
            branch.execute_batch("INSERT INTO t VALUES (100001, 'b'); BEGIN; SELECT COUNT(*) FROM t;").unwrap();
            let rev = match command {
                "validate" | "apply" => f.repo.create_changeset_with_binding("b", "main", None, litebucket_vfs::ChangesetApplyMode::Exact, &Default::default(), None).unwrap().id,
                _ => first,
            };
            if command == "restore" {
                branch.execute_batch("COMMIT").unwrap();
                drop(branch);
            }
            // What is there beside the catalog and the locks of an `apply`.
            let all = || {
                let mut names = BTreeSet::new();
                for dir in ["", "revisions", "branches"] {
                    for e in std::fs::read_dir(f.repo.catalog_dir().join(dir)).unwrap() {
                        let name = e.unwrap().file_name().into_string().unwrap();
                        if !name.starts_with("catalog.") && !name.ends_with("-wal") && !name.ends_with("-shm") && !name.starts_with("apply-") && name != "restore.lock" {
                            names.insert(format!("{dir}/{name}"));
                        }
                    }
                }
                names
            };
            let before = all();
            let mut child = f.hold(command, &rev, place);
            assert!(all().len() > before.len(), "{command}: there's no copy to leave behind");
            let clear_away = || drop(LocalBranchRepo::open(&f.db).unwrap().gc_branches(None, false).unwrap());
            if killed {
                child.kill().unwrap();
                child.wait().unwrap();
                clear_away();
                // `assert_whole` looks at finished revisions: one with a row in the catalog may stay.
                let more: Vec<_> = all().difference(&before).filter(|name| !name.starts_with("revisions/rev-")).cloned().collect();
                assert!(more.is_empty(), "{command}, killed when it had \"{place}\", has left {more:?}");
            } else {
                clear_away();
                if place == "revision hashed" {
                    // Others need the very same state of both databases, and clear away what they can.
                    f.repo.branch("main", "second", None, None, false).unwrap();
                    f.repo.checkpoint("b", None).unwrap();
                    f.repo.prune_revisions("main", &[], 1, std::slice::from_ref(&rev), false).unwrap();
                    f.repo.prune_revisions("b", &[], 1, &[], false).unwrap();
                }
                resume(&child);
                assert_succeeded(child, command);
            }
            f.assert_whole();
            for rev in f.repo.log(None, 100).unwrap() {
                assert!(f.repo.verify(&rev.rev_id).unwrap().ok, "{command}, {place}: {rev:?}");
            }
        }
    }
}
