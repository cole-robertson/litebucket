//! If a key is wrong, S3 answers with the key's id and the whole text that was signed. With temporary keys, the session token is in there. Nothing of
//! that may get into a log, or into an error that an app hands on.
#![cfg(unix)]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::process::{Command, Stdio};
use std::time::Duration;

use litebucket_vfs::register_uri_vfs;
use litebucket_vfs::rusqlite::Connection;

const KEY: &str = "AKIAMADEUPKEYID";
const TOKEN: &str = "FwoGZXIvYXdzEBYaDMADEUPmadeupTOKENmadeUPmade";

/// Refuses everything, in the way that S3 does it for `code`. Its address.
fn refuses(code: &'static str) -> String {
    let door = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", door.local_addr().unwrap());
    std::thread::spawn(move || {
        for mut stream in door.incoming().flatten() {
            std::thread::spawn(move || {
                let mut from = BufReader::new(stream.try_clone().unwrap());
                let (mut request, mut length) = (String::new(), 0);
                while from.read_line(&mut request).is_ok_and(|n| n > 2) {
                    let last = request.lines().last().unwrap().to_ascii_lowercase();
                    length = last.strip_prefix("content-length: ").map_or(length, |n| n.parse().unwrap());
                }
                let _ = from.read_exact(&mut vec![0; length]);
                let answer = format!(
                    "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>{code}</Code><Message>S3 says no.</Message><AWSAccessKeyId>{KEY}</AWSAccessKeyId>\
                     <Token-0>{TOKEN}</Token-0><StringToSign>AWS4-HMAC-SHA256\nscope</StringToSign><CanonicalRequest>{}</CanonicalRequest>\
                     <RequestId>R1</RequestId><HostId>H1</HostId></Error>",
                    request.replace("\r\n", "\n")
                );
                let _ = write!(stream, "HTTP/1.1 403 Forbidden\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{answer}", answer.len());
            });
        }
    });
    url
}

/// The only test here: it sets variables of its own process.
#[test]
fn no_key_of_ours_gets_into_a_log_or_an_error() {
    let dir = std::env::temp_dir().join(format!("lb-answers-{}", uuid::Uuid::new_v4()));
    for code in ["InvalidAccessKeyId", "SignatureDoesNotMatch", "ExpiredToken"] {
        let folder = dir.join(code);
        std::fs::create_dir_all(&folder).unwrap();
        let app = Connection::open(folder.join("app.sqlite3")).unwrap();
        app.execute_batch("PRAGMA journal_mode = WAL; PRAGMA synchronous = OFF; CREATE TABLE t (v)").unwrap();
        let bucket = [
            ("AWS_ENDPOINT_URL", refuses(code)), ("AWS_REGION", "us-east-1".into()), ("LITEBUCKET_BUCKET", "bucket".into()), ("AWS_ACCESS_KEY_ID", KEY.into()),
            ("AWS_SECRET_ACCESS_KEY", "made up".into()), ("AWS_SESSION_TOKEN", TOKEN.into()), ("AWS_USE_PATH_STYLE_ENDPOINT", "true".into()),
            ("LITEBUCKET_DISK_CACHE_MB", "0".into()),
        ];
        let start = |args: &[&str]| {
            let mut command = Command::new(env!("CARGO_BIN_EXE_litebucket"));
            command.args(args).envs(bucket.iter().cloned()).current_dir(&folder).stdout(Stdio::piped()).stderr(Stdio::piped()).spawn().unwrap()
        };
        let mut said = Vec::new();
        for (what, args) in [
            ("replicate", &["replicate", "--db", "app.sqlite3=shop", "--lock-file", "one"][..]),
            ("replicate without its file", &["replicate", "--db", "gone.sqlite3=gone", "--lock-file", "two"]),
            ("pull", &["pull", "--prefix", "shop", "-o", "copy.sqlite3"]),
        ] {
            said.push((what, start(args)));
        }
        std::thread::sleep(Duration::from_secs(4));
        let mut texts = Vec::new();
        for (what, process) in said {
            unsafe { libc::kill(process.id() as i32, libc::SIGTERM) };
            let output = process.wait_with_output().unwrap();
            texts.push((what, String::from_utf8([output.stdout, output.stderr].concat()).unwrap()));
        }
        // SAFETY: nothing else runs in this process.
        bucket.iter().for_each(|(name, value)| unsafe { std::env::set_var(name, value) });
        register_uri_vfs();
        let error = Connection::open("file:shop?vfs=litebucket").and_then(|db| db.execute_batch("CREATE TABLE t (v)")).unwrap_err();
        texts.push(("the app's error", format!("{error} {}", litebucket_vfs::last_vfs_error().unwrap())));
        for (what, text) in texts {
            assert!(text.contains(&format!("<Code>{code}</Code><Message>S3 says no.</Message>")), "{code}, {what} doesn't say why: {text}");
            for ours in [KEY, TOKEN, "AWS4-HMAC", "x-amz-", "CanonicalRequest"] {
                assert!(!text.contains(ours), "{code}, {what} has {ours} in it: {text}");
            }
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
}
