//! Large uploads that go on for as long as they move.
//!
//! The blocking HTTP client has one time limit for a whole request, and can't see whether an upload still moves. Four pieces of
//! 16 MB at once over a slow line each need longer than one alone. A limit that is long enough for all of them would also be the
//! time until we give up on a bucket that never answers. So these uploads run on a thread of their own, where they can be watched
//! and stopped.

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::convert::Infallible;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use bytes::Bytes;
use http_body::{Body, Frame, SizeHint};
use reqwest::header::HeaderMap;

use crate::client::S3Error;
use crate::fork::PerProcess;
use crate::threads::Names;

/// Linux and macOS take in at most so much of an upload before it's on its way.
const IN_THE_SYSTEM: u64 = 4 << 20;

/// Counts what the connection has taken of it.
struct Watched {
    rest: Bytes,
    taken: Arc<AtomicU64>,
}

impl Body for Watched {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
        let len = self.rest.len().min(64 * 1024);
        if len == 0 {
            return Poll::Ready(None);
        }
        self.taken.fetch_add(len as u64, Ordering::Relaxed);
        Poll::Ready(Some(Ok(Frame::data(self.rest.split_to(len)))))
    }

    fn is_end_stream(&self) -> bool {
        self.rest.is_empty()
    }

    fn size_hint(&self) -> SizeHint {
        SizeHint::with_exact(self.rest.len() as u64)
    }
}

struct Uploads {
    thread: tokio::runtime::Handle,
    /// By the time that they have to connect.
    clients: HashMap<Duration, reqwest::Client>,
}

/// The thread for uploads, and a client on it. `None`: the system gives no thread right now. The next upload asks again.
fn uploads(connect: Duration) -> Option<(tokio::runtime::Handle, reqwest::Client)> {
    // A forked child doesn't have the thread, and gets its own.
    static UPLOADS: PerProcess<Mutex<Option<Uploads>>> = PerProcess::new();
    let mut uploads = UPLOADS.get_or_init(Mutex::default).lock().unwrap_or_else(|e| e.into_inner());
    if uploads.is_none() {
        let (tell, told) = mpsc::channel();
        let runs = move || {
            let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build()?;
            let _ = tell.send(runtime.handle().clone());
            runtime.block_on(std::future::pending::<std::io::Result<()>>())
        };
        std::thread::Builder::new().name("litebucket-put".into()).spawn(runs).ok()?;
        *uploads = Some(Uploads { thread: told.recv().ok()?, clients: HashMap::new() });
    }
    let uploads = uploads.as_mut()?;
    let client = match uploads.clients.entry(connect) {
        Entry::Occupied(there) => there.get().clone(),
        Entry::Vacant(free) => free.insert(client(connect).ok()?).clone(),
    };
    Some((uploads.thread.clone(), client))
}

fn client(connect: Duration) -> reqwest::Result<reqwest::Client> {
    // A connection for each upload: over a single one with HTTP/2, they would wait for each other.
    reqwest::Client::builder()
        .dns_resolver(Arc::new(Names))
        .redirect(reqwest::redirect::Policy::none())
        .pool_idle_timeout(Duration::from_secs(20))
        .tcp_nodelay(true)
        .tcp_keepalive(Some(Duration::from_secs(15)))
        .tcp_keepalive_interval(Some(Duration::from_secs(5)))
        .tcp_keepalive_retries(3)
        .http1_only()
        .connect_timeout(connect)
        .build()
}

/// The answer to an upload: status, headers and text. It has `limit` for all of it, as every request. After that, it's given up once nothing
/// has moved for `quiet`, plus the time that the system needs for what it has taken in already, at the speed so far. `None`: nothing was sent,
/// because the system gives no thread.
pub(crate) fn put(url: &str, headers: &HeaderMap, body: &Bytes, connect: Duration, limit: Duration, quiet: Duration) -> Option<Result<Answer, S3Error>> {
    let (thread, client) = uploads(connect)?;
    Some(wait_for(thread, client.put(url).headers(headers.clone()), body.clone(), limit, quiet))
}

/// Status, headers and text.
pub(crate) type Answer = (u16, HeaderMap, String);

fn wait_for(thread: tokio::runtime::Handle, request: reqwest::RequestBuilder, body: Bytes, limit: Duration, quiet: Duration) -> Result<Answer, S3Error> {
    let (len, taken, (tell, answer)) = (body.len(), Arc::new(AtomicU64::new(0)), mpsc::channel());
    let request = request.body(reqwest::Body::wrap(Watched { rest: body, taken: taken.clone() }));
    let upload = thread.spawn(async move {
        let answer = async {
            let answer = request.send().await?;
            let (status, headers) = (answer.status().as_u16(), answer.headers().clone());
            Ok((status, headers, answer.text().await.unwrap_or_default()))
        };
        let _ = tell.send(answer.await.map_err(S3Error::Http));
    });
    let began = Instant::now();
    let (mut had, mut moved) = (0, began);
    loop {
        match answer.recv_timeout(Duration::from_millis(100)) {
            Ok(answer) => return answer,
            Err(mpsc::RecvTimeoutError::Disconnected) => return Err(S3Error::TooSlow("the upload has crashed".into())),
            Err(mpsc::RecvTimeoutError::Timeout) => {}
        }
        let (now, has) = (Instant::now(), taken.load(Ordering::Relaxed));
        if has > had {
            (had, moved) = (has, now);
        }
        let in_the_system = IN_THE_SYSTEM.min(had / 2);
        let takes = (moved - began).mul_f64(in_the_system as f64 / (had - in_the_system).max(1) as f64);
        if now - began > limit && now - moved > quiet + takes {
            upload.abort();
            return Err(S3Error::TooSlow(format!("an upload of {len} bytes has stopped after {had}, {} s ago", (now - moved).as_secs())));
        }
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use std::io::{BufRead, BufReader, Read, Write};

    use super::*;
    use crate::client::{BlockingS3Client, S3Config};

    const MB: usize = 1 << 20;

    /// Takes one upload after the other, all on one thread.
    fn bucket() -> String {
        let server = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = format!("http://{}", server.local_addr().unwrap());
        // A client can also open a connection and never use it.
        std::thread::spawn(move || server.incoming().for_each(|stream| drop(stream.and_then(take))));
        address
    }

    fn take(stream: std::net::TcpStream) -> std::io::Result<()> {
        let (mut from, mut len) = (BufReader::new(stream), 0);
        loop {
            let mut line = String::new();
            if from.read_line(&mut line)? <= 2 {
                break;
            }
            if let Some(("content-length", value)) = line.trim().to_lowercase().split_once(": ") {
                len = value.parse().unwrap();
            }
        }
        from.read_exact(&mut vec![0; len])?;
        from.get_mut().write_all(b"HTTP/1.1 200 OK\r\netag: \"v1\"\r\nconnection: close\r\ncontent-length: 0\r\n\r\n")
    }

    fn try_one(url: &str) -> Option<Result<Answer, S3Error>> {
        let second = Duration::from_secs(1);
        put(url, &HeaderMap::new(), &vec![7; MB].into(), 10 * second, 60 * second, 10 * second)
    }

    /// In a process of its own, because the limit holds for all of it.
    #[test]
    fn a_system_without_threads() {
        if std::env::var_os("LB_WITHOUT_THREADS").is_none() {
            return;
        }
        let url = bucket();
        let config = S3Config {
            endpoint: url.clone(), bucket: "b".into(), region: "us-east-1".into(), access_key: "k".into(), secret_key: "s".into(), session_token: None,
            force_path_style: true, connect_timeout_ms: 10_000, request_timeout_ms: 10_000, max_retries: 0,
        };
        let client = BlockingS3Client::new(config).unwrap();
        let mut had = libc::rlimit { rlim_cur: 0, rlim_max: 0 };
        // SAFETY: it only writes the limit there.
        assert_eq!(unsafe { libc::getrlimit(libc::RLIMIT_NPROC, &mut had) }, 0);
        // SAFETY: it only reads the limit that it gets.
        let limit = |limit: &libc::rlimit| assert_eq!(unsafe { libc::setrlimit(libc::RLIMIT_NPROC, limit) }, 0);
        limit(&libc::rlimit { rlim_cur: 1, ..had });
        assert!(std::thread::Builder::new().spawn(|| ()).is_err(), "it gets threads all the same, so this shows nothing");
        assert!(try_one(&url).is_none());
        assert_eq!(client.put_object("chunk", vec![7; MB]).unwrap(), "\"v1\"");
        // One refused thread isn't for good. And whoever comes first with others at the same moment makes only one.
        limit(&had);
        std::thread::scope(|all| (0..8).for_each(|_| drop(all.spawn(|| assert_eq!(try_one(&url).unwrap().unwrap().0, 200)))));
        // The list can leave some out while others are just ending.
        let threads = |_| {
            std::thread::sleep(Duration::from_millis(5));
            let names = std::fs::read_dir("/proc/self/task").unwrap().filter_map(|thread| std::fs::read_to_string(thread.ok()?.path().join("comm")).ok());
            names.filter(|name| name.trim() == "litebucket-put").count()
        };
        assert_eq!((0..40).map(threads).max(), Some(1));
        // Every new connection looks up the bucket's address, and that needs a thread, too.
        limit(&libc::rlimit { rlim_cur: 1, ..had });
        assert_eq!(try_one(&url.replace("127.0.0.1", "localhost")).unwrap().unwrap().0, 200);
        println!("ALL UPLOADED");
    }

    #[test]
    fn uploads_get_through_without_a_thread_and_go_on_with_one() {
        // SAFETY: it only asks.
        if unsafe { libc::geteuid() } == 0 {
            eprintln!("NOT TESTED: root always gets a thread");
            return;
        }
        let mut child = std::process::Command::new(std::env::current_exe().unwrap());
        let out = child.args(["--exact", "upload::tests::a_system_without_threads", "--nocapture"]).env("LB_WITHOUT_THREADS", "1").output().unwrap();
        let said = String::from_utf8_lossy(&out.stdout);
        assert!(out.status.success() && said.contains("ALL UPLOADED"), "{said}{}", String::from_utf8_lossy(&out.stderr));
    }
}
