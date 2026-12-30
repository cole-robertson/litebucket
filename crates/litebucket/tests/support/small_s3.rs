//! As much of S3 as one app needs. A bucket whose name begins with "missing" isn't there until somebody creates it, and is then an object
//! `<bucket>/`. If the name goes on with "-mute", nobody says why.
//!
//! With an object `silent`, the first question for folders gets no answer: `folders`, and neither do later ones. `all`: nor anything else after
//! it. `begun`: the same, but its answer has begun.

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};

/// By `<bucket>/<key>`.
pub type Objects = Arc<Mutex<BTreeMap<String, (Vec<u8>, String)>>>;

/// The objects in it, and the variables with which an app finds it.
pub fn start() -> (Objects, Vec<(&'static str, String)>) {
    let (objects, server) = (Objects::default(), TcpListener::bind("127.0.0.1:0").unwrap());
    let endpoint = format!("http://{}", server.local_addr().unwrap());
    let shared = Arc::clone(&objects);
    std::thread::spawn(move || {
        for stream in server.incoming() {
            let objects = Arc::clone(&shared);
            std::thread::spawn(move || answer(stream.unwrap(), &objects));
        }
    });
    let given = [
        ("AWS_REGION", "us-east-1"), ("AWS_ACCESS_KEY_ID", "k"), ("AWS_SECRET_ACCESS_KEY", "s"),
        ("AWS_USE_PATH_STYLE_ENDPOINT", "true"), ("LITEBUCKET_BUCKET", "bucket"), ("LITEBUCKET_DISK_CACHE_MB", "0"),
    ];
    let given = given.map(|(name, value)| (name, value.to_string()));
    (objects, [("AWS_ENDPOINT_URL", endpoint)].into_iter().chain(given).collect())
}

fn answer(mut stream: TcpStream, objects: &Objects) -> std::io::Result<()> {
    stream.set_nodelay(true)?; // or each answer takes 40 ms
    let mut from = BufReader::new(stream.try_clone()?);
    loop {
        let (mut line, mut length, mut only_if_new, mut only_if, mut copy_of) = (String::new(), 0, false, None, None);
        if from.read_line(&mut line)? == 0 {
            return Ok(());
        }
        let (method, path) = line.split_once(' ').unwrap();
        let (method, path) = (method.to_string(), path.split(' ').next().unwrap().replace("%2F", "/").replace("%3A", ":").replace("%27", "'"));
        loop {
            let mut header = String::new();
            from.read_line(&mut header)?;
            let Some((name, value)) = header.trim().split_once(": ") else { break };
            match name.to_ascii_lowercase().as_str() {
                "content-length" => length = value.parse().unwrap(),
                "if-none-match" => only_if_new = value == "*",
                "if-match" => only_if = Some(value.to_string()),
                "x-amz-copy-source" => copy_of = Some(value.trim_start_matches('/').replace("%2F", "/").replace("%3A", ":").replace("%27", "'")),
                _ => {}
            }
        }
        let mut body = vec![0; length];
        from.read_exact(&mut body)?;
        let (path, query) = path.split_once('?').unwrap_or((&path, ""));
        let bucket = path.trim_matches('/').split('/').next().unwrap().to_string() + "/";
        let key = path.trim_start_matches('/').to_string();
        let whole_bucket = key.trim_end_matches('/').len() < bucket.len();
        let mut objects = objects.lock().unwrap();
        if let Some((how, asked)) = objects.get_mut("silent")
            && (query.contains("delimiter=/") || how != b"folders" && !asked.is_empty())
        {
            let begins = how == b"begun" && asked.is_empty();
            *asked = "asked".into();
            drop(objects);
            if begins {
                stream.write_all(b"HTTP/1.1 200 X\r\ncontent-length: 1000\r\n\r\n<ListBucketResult>")?;
            }
            loop {
                std::thread::park();
            }
        }
        let there = objects.get(&key).cloned();
        let is_missing = bucket.starts_with("missing") && !objects.contains_key(&bucket);
        let (status, etag, body) = match method.as_str() {
            "PUT" if is_missing && whole_bucket => {
                objects.insert(bucket, Default::default());
                (200, String::new(), Vec::new())
            }
            _ if is_missing && bucket.starts_with("missing-mute") => (404, String::new(), Vec::new()),
            _ if is_missing => (404, String::new(), b"<Error><Code>NoSuchBucket</Code><Message>It isn't there.</Message></Error>".to_vec()),
            "GET" if whole_bucket => {
                let prefix = query.split('&').find_map(|q| q.strip_prefix("prefix=")).unwrap_or("");
                let there = objects.iter().filter_map(|(key, object)| Some((key.strip_prefix(&bucket)?, object)));
                let there = there.filter(|(key, _)| !key.is_empty() && key.starts_with(prefix));
                // Asked for folders, it only has what is directly below.
                let (deeper, there): (Vec<_>, Vec<_>) = there.partition(|(key, _)| query.contains("delimiter=/") && key[prefix.len()..].contains('/'));
                let folders: std::collections::BTreeSet<_> = deeper.iter().map(|(key, _)| key[prefix.len()..].split('/').next().unwrap()).collect();
                let folders: String = folders.iter().map(|folder| format!("<CommonPrefixes><Prefix>{prefix}{folder}/</Prefix></CommonPrefixes>")).collect();
                let found = there.into_iter().map(|(key, (body, etag))| {
                    let etag = etag.replace('"', "&quot;");
                    let key = key.replace('\'', "&#39;"); // as MinIO and others written in Go do it
                    format!("<Contents><Key>{key}</Key><Size>{}</Size><ETag>{etag}</ETag></Contents>", body.len())
                });
                let found = found.collect::<String>();
                let list = format!("<ListBucketResult>{found}{folders}<IsTruncated>false</IsTruncated></ListBucketResult>");
                (200, String::new(), list.into_bytes())
            }
            "PUT" if whole_bucket => (200, String::new(), Vec::new()),
            // Another request for it is under way: as often as `409 <bucket>/<key>` has bytes.
            "PUT" if objects.get_mut(&format!("409 {key}")).is_some_and(|(left, _)| left.pop().is_some()) => (409, String::new(), Vec::new()),
            "PUT" if only_if_new && there.is_some()
                || only_if.as_ref().is_some_and(|e| there.as_ref().is_none_or(|(_, etag)| etag != e)) =>
            {
                (412, String::new(), Vec::new())
            }
            "PUT" if copy_of.as_ref().is_some_and(|from| !objects.contains_key(from)) => (404, String::new(), Vec::new()),
            "PUT" => {
                let (body, said) = match copy_of {
                    Some(from) => (objects[&from].0.clone(), b"<CopyObjectResult></CopyObjectResult>".to_vec()),
                    None => (body, Vec::new()),
                };
                let etag = format!("\"{}\"", uuid::Uuid::new_v4().simple());
                // From now on, those of `409 later <bucket>/<key>` count.
                if let Some(later) = objects.remove(&format!("409 later {key}")) {
                    objects.insert(format!("409 {key}"), later);
                }
                objects.insert(key, (body, etag.clone()));
                (200, etag, said)
            }
            "DELETE" => {
                objects.remove(&key);
                (204, String::new(), Vec::new())
            }
            _ if whole_bucket => (200, String::new(), Vec::new()),
            _ => there.map_or((404, String::new(), Vec::new()), |(body, etag)| (200, etag, body)),
        };
        drop(objects);
        let etag = if etag.is_empty() { etag } else { format!("etag: {etag}\r\n") };
        write!(stream, "HTTP/1.1 {status} X\r\ncontent-length: {}\r\n{etag}\r\n", body.len())?;
        if method != "HEAD" {
            stream.write_all(&body)?;
        }
    }
}
