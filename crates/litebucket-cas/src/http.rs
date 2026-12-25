//! Blocking HTTP for [`BlockingS3Client`](crate::BlockingS3Client).
//!
//! `reqwest::blocking` has one limit for a whole request. It can't tell an upload that is slow from
//! one whose connection has died, and it hands out the next dead connection after a timeout. So the
//! requests run on `reqwest`'s async client, on one background thread per process, and the calling
//! thread waits here. When it gives up, it also stops using the connections it gave up on.
//!
//! The calling thread only blocks on a std channel, so callers may themselves be inside a runtime.

use std::collections::HashMap;
use std::convert::Infallible;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{Receiver, RecvTimeoutError, channel};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use bytes::Bytes;
use http_body::{Body, Frame, SizeHint};
use reqwest::header::{CONTENT_LENGTH, HeaderMap};
use reqwest::{IntoUrl, Method, StatusCode};

use crate::client::S3Error;

/// An upload is handed to the connection in pieces of this size, so that progress shows.
const PIECE: usize = 64 * 1024;

/// Bytes the connection has taken may still sit in buffers here or on the way. Allow them 1 Mbit/s,
/// for as many of them as the default Linux and macOS socket buffers can hold.
const DRAIN_MS_PER_MIB: u64 = 8_000;
const MAX_BUFFERED: u64 = 4 * 1024 * 1024;

/// Finished requests leave this many connections open for the next ones, for 20 s. With fewer than are in
/// use at once, a busy process keeps reconnecting.
const MAX_IDLE: usize = 256;

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// HTTP/1.1, which gives every request under way a connection of its own. AWS S3 and R2 speak nothing
/// else. Endpoints that also offer HTTP/2 would get all requests on one connection, which small reads
/// leave at 64 KB per round trip for the next big one.
///
/// `S3_HTTP2=1` offers HTTP/2, for an endpoint or proxy that needs it. The windows are fixed because the
/// adaptive one is what gets stuck.
pub(crate) fn choose_protocol(builder: reqwest::ClientBuilder) -> reqwest::ClientBuilder {
    let http2 = std::env::var("S3_HTTP2").is_ok_and(|v| matches!(v.trim(), "1" | "true"));
    protocol(builder, http2)
}

fn protocol(builder: reqwest::ClientBuilder, http2: bool) -> reqwest::ClientBuilder {
    if !http2 {
        return builder.http1_only();
    }
    builder
        .http2_initial_stream_window_size(16 * 1024 * 1024)
        .http2_initial_connection_window_size(64 * 1024 * 1024)
        .http2_keep_alive_interval(Duration::from_secs(15))
        .http2_keep_alive_while_idle(true)
}

/// The connections shared by every client with the same timeouts.
struct Pool {
    connect_timeout: Duration,
    /// How often the client was replaced, and the one in use.
    current: Mutex<(u64, reqwest::Client)>,
}

impl Pool {
    fn build(connect_timeout: Duration) -> Result<reqwest::Client, S3Error> {
        let builder = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .pool_max_idle_per_host(MAX_IDLE)
            .pool_idle_timeout(Duration::from_secs(20))
            .tcp_nodelay(true)
            .tcp_keepalive(Some(Duration::from_secs(15)))
            .tcp_keepalive_interval(Some(Duration::from_secs(5)))
            .tcp_keepalive_retries(3)
            .connect_timeout(connect_timeout);
        Ok(choose_protocol(builder).build()?)
    }

    /// Requests from now on use new connections. Those under way keep theirs. Any number of requests
    /// that gave up on the same client replace it once.
    fn retire(&self, generation: u64) {
        let mut current = lock(&self.current);
        if current.0 == generation
            && let Ok(client) = Self::build(self.connect_timeout)
        {
            *current = (generation + 1, client);
        }
    }
}

/// The thread that runs the connections of every pool in this process.
struct Shared {
    runtime: tokio::runtime::Handle,
    pools: Mutex<HashMap<(u64, u64), Arc<Pool>>>,
}

fn shared() -> Result<&'static Shared, S3Error> {
    static SHARED: OnceLock<Shared> = OnceLock::new();
    static STARTING: Mutex<()> = Mutex::new(());
    if let Some(shared) = SHARED.get() {
        return Ok(shared);
    }
    let _one_at_a_time = lock(&STARTING);
    if let Some(shared) = SHARED.get() {
        return Ok(shared);
    }
    let failed = |e: std::io::Error| S3Error::Config(format!("could not start the HTTP thread: {e}"));
    let (tx, started) = channel();
    std::thread::Builder::new()
        .name("litebucket-http".into())
        .spawn(move || match tokio::runtime::Builder::new_current_thread().enable_all().build() {
            Ok(runtime) => {
                let _ = tx.send(Ok(runtime.handle().clone()));
                runtime.block_on(std::future::pending::<()>());
            }
            Err(e) => drop(tx.send(Err(e))),
        })
        .map_err(failed)?;
    let runtime = started
        .recv()
        .unwrap_or_else(|_| Err(std::io::Error::other("it stopped")))
        .map_err(failed)?;
    Ok(SHARED.get_or_init(|| Shared { runtime, pools: Mutex::default() }))
}

#[derive(Clone)]
pub(crate) struct Http {
    pool: Arc<Pool>,
    request_timeout: Duration,
}

impl Http {
    pub(crate) fn shared(connect_timeout_ms: u64, request_timeout_ms: u64) -> Result<Self, S3Error> {
        let mut pools = lock(&shared()?.pools);
        let key = (connect_timeout_ms, request_timeout_ms);
        let pool = match pools.get(&key) {
            Some(pool) => Arc::clone(pool),
            None => {
                let connect_timeout = Duration::from_millis(connect_timeout_ms);
                let pool = Arc::new(Pool {
                    connect_timeout,
                    current: Mutex::new((0, Pool::build(connect_timeout)?)),
                });
                if pools.len() < 32 {
                    pools.insert(key, Arc::clone(&pool));
                }
                pool
            }
        };
        Ok(Self { pool, request_timeout: Duration::from_millis(request_timeout_ms) })
    }

    fn request(&self, method: Method, url: impl IntoUrl) -> Request {
        let (generation, client) = lock(&self.pool.current).clone();
        Request {
            builder: client.request(method, url),
            pool: Arc::clone(&self.pool),
            generation,
            body: None,
            request_timeout: self.request_timeout,
            quiet: self.request_timeout,
        }
    }

    pub(crate) fn get(&self, url: impl IntoUrl) -> Request {
        self.request(Method::GET, url)
    }
    pub(crate) fn head(&self, url: impl IntoUrl) -> Request {
        self.request(Method::HEAD, url)
    }
    pub(crate) fn put(&self, url: impl IntoUrl) -> Request {
        self.request(Method::PUT, url)
    }
    pub(crate) fn post(&self, url: impl IntoUrl) -> Request {
        self.request(Method::POST, url)
    }
    pub(crate) fn delete(&self, url: impl IntoUrl) -> Request {
        self.request(Method::DELETE, url)
    }

    #[cfg(test)]
    pub(crate) fn generation(&self) -> u64 {
        lock(&self.pool.current).0
    }
}

pub(crate) struct Request {
    builder: reqwest::RequestBuilder,
    pool: Arc<Pool>,
    generation: u64,
    body: Option<Bytes>,
    request_timeout: Duration,
    quiet: Duration,
}

impl Request {
    pub(crate) fn header(mut self, name: impl AsRef<str>, value: impl AsRef<str>) -> Self {
        self.builder = self.builder.header(name.as_ref(), value.as_ref());
        self
    }

    pub(crate) fn body(mut self, body: impl Into<Bytes>) -> Self {
        self.body = Some(body.into());
        self
    }

    /// Give up once `limit` has passed in which the connection took no more of the body and no answer
    /// came. Without this, `request_timeout` is that limit. An upload that keeps moving may take as long
    /// as it needs.
    pub(crate) fn quiet_limit(mut self, limit: Duration) -> Self {
        self.quiet = limit;
        self
    }

    /// Returns once the status and headers are there.
    pub(crate) fn send(self) -> Result<Response, S3Error> {
        let sent = Arc::new(Sent { started: Instant::now(), bytes: AtomicU64::new(0), at_ms: AtomicU64::new(0) });
        let mut builder = self.builder;
        if let Some(body) = self.body {
            // S3 refuses an upload without a length, an empty one included.
            builder = builder
                .header(CONTENT_LENGTH, body.len())
                .body(reqwest::Body::wrap(Upload { left: body, sent: Arc::clone(&sent) }));
        }
        let (client, request) = builder.build_split();
        let request = request?;
        let what = format!("{} {}", request.method(), request.url().path());

        let (tx, events) = channel();
        let task = shared()?.runtime.spawn(async move {
            // Let pending work go first. A connection that has just finished is then back in the pool,
            // and this request takes it instead of opening one more.
            tokio::task::yield_now().await;
            let mut resp = match client.execute(request).await {
                Ok(resp) => resp,
                Err(e) => return drop(tx.send(Event::End(Err(e)))),
            };
            let headers = std::mem::take(resp.headers_mut());
            let mut open = tx.send(Event::Head(resp.status(), headers)).is_ok();
            while open {
                open = match resp.chunk().await {
                    Ok(Some(data)) => tx.send(Event::Data(data)).is_ok(),
                    end => {
                        let _ = tx.send(Event::End(end.map(drop)));
                        false
                    }
                };
            }
        });
        let exchange = Exchange {
            events,
            task: task.abort_handle(),
            pool: self.pool,
            generation: self.generation,
            what,
        };

        match exchange.next(|| sent.quiet_until(self.quiet))? {
            Event::Head(status, headers) => {
                Ok(Response { exchange, status, headers, quiet: self.request_timeout })
            }
            Event::End(Err(e)) => Err(S3Error::Http(e)),
            Event::Data(_) | Event::End(Ok(())) => Err(exchange.broken()),
        }
    }
}

/// How much of an upload the connection has taken, and when it last took some.
struct Sent {
    started: Instant,
    bytes: AtomicU64,
    at_ms: AtomicU64,
}

impl Sent {
    fn quiet_until(&self, quiet: Duration) -> Instant {
        let buffered = self.bytes.load(Ordering::Relaxed).min(MAX_BUFFERED);
        let drain_ms = buffered * DRAIN_MS_PER_MIB / (1024 * 1024);
        self.started + Duration::from_millis(self.at_ms.load(Ordering::Relaxed) + drain_ms) + quiet
    }
}

struct Upload {
    left: Bytes,
    sent: Arc<Sent>,
}

impl Body for Upload {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
        if self.left.is_empty() {
            return Poll::Ready(None);
        }
        let len = self.left.len().min(PIECE);
        let piece = self.left.split_to(len);
        self.sent.at_ms.store(self.sent.started.elapsed().as_millis() as u64, Ordering::Relaxed);
        self.sent.bytes.fetch_add(len as u64, Ordering::Relaxed);
        Poll::Ready(Some(Ok(Frame::data(piece))))
    }

    fn is_end_stream(&self) -> bool {
        self.left.is_empty()
    }

    fn size_hint(&self) -> SizeHint {
        SizeHint::with_exact(self.left.len() as u64)
    }
}

enum Event {
    Head(StatusCode, HeaderMap),
    Data(Bytes),
    End(Result<(), reqwest::Error>),
}

/// One request under way on the background thread. Dropping it cancels the request.
struct Exchange {
    events: Receiver<Event>,
    task: tokio::task::AbortHandle,
    pool: Arc<Pool>,
    generation: u64,
    what: String,
}

impl Exchange {
    /// The next event. `until` is asked again whenever the time it gave has come.
    fn next(&self, until: impl Fn() -> Instant) -> Result<Event, S3Error> {
        let waiting_since = Instant::now();
        loop {
            let left = until().saturating_duration_since(Instant::now());
            match self.events.recv_timeout(left) {
                Ok(event) => return Ok(event),
                Err(RecvTimeoutError::Timeout) if until() > Instant::now() => {}
                Err(RecvTimeoutError::Timeout) => {
                    self.pool.retire(self.generation);
                    return Err(S3Error::TimedOut {
                        what: self.what.clone(),
                        after_ms: waiting_since.elapsed().as_millis() as u64,
                    });
                }
                Err(RecvTimeoutError::Disconnected) => return Err(self.broken()),
            }
        }
    }

    fn broken(&self) -> S3Error {
        S3Error::Status { status: 502, key: self.what.clone(), body: "the HTTP exchange broke off".into() }
    }
}

impl Drop for Exchange {
    fn drop(&mut self) {
        self.task.abort();
    }
}

pub(crate) struct Response {
    exchange: Exchange,
    status: StatusCode,
    headers: HeaderMap,
    quiet: Duration,
}

impl Response {
    pub(crate) fn status(&self) -> StatusCode {
        self.status
    }

    pub(crate) fn headers(&self) -> &HeaderMap {
        &self.headers
    }

    /// The whole body. It may take as long as it needs, but no `request_timeout` may pass without any
    /// of it arriving.
    pub(crate) fn bytes(self) -> Result<Bytes, S3Error> {
        let mut first = Bytes::new();
        let mut all: Vec<u8> = Vec::new();
        loop {
            let quiet_until = Instant::now() + self.quiet;
            match self.exchange.next(|| quiet_until)? {
                Event::Data(data) if first.is_empty() && all.is_empty() => first = data,
                Event::Data(data) => {
                    if all.is_empty() {
                        // The length is the server's claim: don't let it reserve any amount of memory.
                        let len = self.headers.get(CONTENT_LENGTH).and_then(|v| v.to_str().ok()?.parse().ok());
                        all.reserve(len.unwrap_or(0).min(64 * 1024 * 1024).max(first.len() + data.len()));
                        all.extend_from_slice(&std::mem::take(&mut first));
                    }
                    all.extend_from_slice(&data);
                }
                Event::End(Ok(())) => return Ok(if all.is_empty() { first } else { all.into() }),
                Event::End(Err(e)) => return Err(S3Error::Http(e)),
                Event::Head(..) => return Err(self.exchange.broken()),
            }
        }
    }

    pub(crate) fn text(self) -> Result<String, S3Error> {
        Ok(String::from_utf8_lossy(&self.bytes()?).into_owned())
    }
}

#[cfg(test)]
mod tests {
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};

    use super::*;
    use crate::{BlockingS3Client, S3Config};

    /// An endpoint that runs `serve` for each connection, on a thread of its own.
    fn endpoint(serve: impl Fn(TcpStream) + Send + Sync + 'static) -> S3Config {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let serve = Arc::new(serve);
        std::thread::spawn(move || {
            for conn in listener.incoming().flatten() {
                let serve = Arc::clone(&serve);
                std::thread::spawn(move || serve(conn));
            }
        });
        // A pool belongs to its pair of timeouts, so a pair of its own keeps each test alone.
        static UNIQUE: AtomicU64 = AtomicU64::new(0);
        let mut config = S3Config::local_dev();
        config.endpoint = format!("http://{addr}");
        config.request_timeout_ms = 30_000 + UNIQUE.fetch_add(1, SeqCst);
        config.max_retries = 3;
        config
    }

    /// Reads one request's headers, in lower case. `None` once the client has hung up.
    fn headers(conn: &mut BufReader<TcpStream>) -> Option<String> {
        let mut all = String::new();
        while !all.ends_with("\r\n\r\n") {
            if conn.read_line(&mut all).ok()? == 0 {
                return None;
            }
        }
        Some(all.to_ascii_lowercase())
    }

    fn content_length(headers: &str) -> usize {
        let value = headers.split("content-length: ").nth(1).expect("S3 refuses an upload without a length");
        value.split("\r\n").next().unwrap().parse().unwrap()
    }

    const OK: &[u8] = b"HTTP/1.1 200 OK\r\nETag: \"e\"\r\nContent-Length: 2\r\n\r\nhi";

    /// `open` connections are in the pool when all of them go silent. Then `reads` threads read once.
    /// Returns how many reads were swallowed, and how many new clients they built.
    fn read_on_silent_connections(open: usize, reads: usize) -> (usize, u64) {
        let silent = Arc::new(AtomicBool::new(false));
        let swallowed = Arc::new(AtomicUsize::new(0));
        let (silent2, swallowed2) = (Arc::clone(&silent), Arc::clone(&swallowed));
        let everyone = std::sync::Barrier::new(open);
        let config = endpoint(move |conn| {
            let old = !silent2.load(SeqCst);
            let mut conn = BufReader::new(conn);
            while headers(&mut conn).is_some() {
                if old && silent2.load(SeqCst) {
                    swallowed2.fetch_add(1, SeqCst);
                    std::thread::sleep(Duration::from_secs(60));
                }
                if old {
                    // Each of the first requests needs a connection of its own.
                    everyone.wait();
                }
                conn.get_mut().write_all(OK).unwrap();
            }
        });
        let http = Http::shared(config.connect_timeout_ms, config.request_timeout_ms).unwrap();
        // Without retries it waits for its answer as long as it takes. It shares the pool.
        let mut patient = config.clone();
        patient.max_retries = 0;
        let (patient, client) = (BlockingS3Client::new(patient).unwrap(), BlockingS3Client::new(config).unwrap());
        let read = |client: &BlockingS3Client, threads: usize| {
            std::thread::scope(|s| {
                for _ in 0..threads {
                    s.spawn(|| assert_eq!(client.get_object("k").unwrap().body, "hi"));
                }
            })
        };
        read(&patient, open);
        silent.store(true, SeqCst);
        read(&client, reads);
        (swallowed.load(SeqCst), http.generation())
    }

    #[test]
    fn a_read_does_not_meet_the_next_dead_connection() {
        assert_eq!(read_on_silent_connections(8, 1), (1, 1));
    }

    #[test]
    fn a_hundred_reads_on_silent_connections_do_not_build_a_hundred_clients() {
        let (swallowed, new_clients) = read_on_silent_connections(100, 100);
        assert!(swallowed > 50, "the pool handed out only {swallowed} silent connections");
        assert!(new_clients < 5, "{new_clients}");
    }

    #[test]
    fn busy_threads_keep_reusing_their_connections() {
        const THREADS: usize = 16;
        let connections = Arc::new(AtomicUsize::new(0));
        let opened = Arc::clone(&connections);
        let config = endpoint(move |conn| {
            opened.fetch_add(1, SeqCst);
            let mut conn = BufReader::new(conn);
            let mut answer = b"HTTP/1.1 200 OK\r\nContent-Length: 65536\r\n\r\n".to_vec();
            answer.resize(answer.len() + 65_536, 7);
            while headers(&mut conn).is_some() {
                conn.get_mut().write_all(&answer).unwrap();
            }
        });
        let client = BlockingS3Client::new(config).unwrap();
        std::thread::scope(|s| {
            for _ in 0..THREADS {
                s.spawn(|| {
                    for _ in 0..100 {
                        assert_eq!(client.get_object("k").unwrap().body.len(), 65_536);
                    }
                });
            }
        });
        let connections = connections.load(SeqCst);
        // Each may open a spare one at the start, when a finished request beats the new connection.
        assert!(connections < 3 * THREADS, "{connections} connections for {THREADS} threads");
    }

    #[test]
    fn an_endpoint_that_is_only_slow_still_answers() {
        let config = endpoint(|conn| {
            let mut conn = BufReader::new(conn);
            while headers(&mut conn).is_some() {
                std::thread::sleep(Duration::from_millis(2_500));
                if conn.get_mut().write_all(OK).is_err() {
                    break;
                }
            }
        });
        let client = BlockingS3Client::new(config).unwrap();
        assert_eq!(client.get_object("k").unwrap().body, "hi");
        assert!(client.metrics().snapshot().retries > 0);

        // With no retry left, the first attempt gets the whole request timeout.
        let mut config = client.config().clone();
        config.max_retries = 0;
        let client = BlockingS3Client::new(config).unwrap();
        assert_eq!(client.get_object("k").unwrap().body, "hi");
    }

    /// The limit is on time without progress: twice as long as the limit is fine.
    #[test]
    fn a_slow_upload_that_keeps_moving_is_not_cut_off() {
        const LEN: usize = 24 * 1024 * 1024;
        let config = endpoint(|conn| {
            let mut conn = BufReader::new(conn);
            let mut left = content_length(&headers(&mut conn).unwrap());
            assert_eq!(left, LEN);
            let mut buf = vec![0; 256 * 1024];
            while left > 0 {
                left -= conn.read(&mut buf).unwrap();
                std::thread::sleep(Duration::from_millis(60));
            }
            conn.get_mut().write_all(OK).unwrap();
        });
        let http = Http::shared(config.connect_timeout_ms, config.request_timeout_ms).unwrap();
        let client = BlockingS3Client::new(config).unwrap();
        let started = Instant::now();
        client.put_if_none_match_with_timeout("k", vec![7; LEN], Duration::from_secs(2)).unwrap();
        assert!(started.elapsed() > Duration::from_secs(4), "too fast to prove anything");
        assert_eq!(http.generation(), 0);
    }

    #[test]
    fn an_upload_that_stops_moving_is_given_up() {
        let config = endpoint(|mut conn| {
            let _ = conn.read(&mut [0; 1024]);
            std::thread::sleep(Duration::from_secs(60));
        });
        let http = Http::shared(config.connect_timeout_ms, config.request_timeout_ms).unwrap();
        let client = BlockingS3Client::new(config).unwrap();
        let started = Instant::now();
        let err = client
            .put_if_none_match_with_timeout("k", vec![7; 256 * 1024], Duration::from_secs(1))
            .unwrap_err();
        assert!(matches!(err, S3Error::TimedOut { .. }) && err.is_retryable(), "{err:?}");
        assert!(started.elapsed() < Duration::from_secs(30), "that is the whole request timeout");
        assert_eq!(http.generation(), 1, "the next request must not meet the same connection");
    }

    #[test]
    fn what_an_upload_handed_over_gets_time_to_drain() {
        let limit_after = |bytes: u64, at_ms: u64| {
            let started = Instant::now();
            let sent = Sent { started, bytes: AtomicU64::new(bytes), at_ms: AtomicU64::new(at_ms) };
            sent.quiet_until(Duration::from_secs(2)) - started
        };
        assert_eq!(limit_after(0, 0), Duration::from_secs(2));
        // 256 KiB at 1 Mbit/s take two seconds. The clock restarts with every piece.
        assert_eq!(limit_after(256 * 1024, 0), Duration::from_secs(4));
        assert_eq!(limit_after(256 * 1024, 7_000), Duration::from_secs(11));
        // No path buffers more than 4 MiB, however big the upload.
        assert_eq!(limit_after(1 << 40, 0), Duration::from_secs(34));
    }

    #[test]
    fn a_transfer_that_keeps_moving_may_outlast_the_request_timeout() {
        const LEN: usize = 24 * 1024 * 1024;
        const PART: usize = 256 * 1024;
        let mut config = endpoint(|conn| {
            let mut conn = BufReader::new(conn);
            let request = headers(&mut conn).unwrap();
            let mut buf = vec![0; PART];
            if request.starts_with("put") {
                let mut left = content_length(&request);
                while left > 0 {
                    left -= conn.read(&mut buf).unwrap();
                    std::thread::sleep(Duration::from_millis(60));
                }
                conn.get_mut().write_all(OK).unwrap();
            } else {
                write!(conn.get_mut(), "HTTP/1.1 206 OK\r\nContent-Length: {LEN}\r\n\r\n").unwrap();
                for _ in 0..LEN / PART {
                    conn.get_mut().write_all(&buf).unwrap();
                    std::thread::sleep(Duration::from_millis(60));
                }
            }
        });
        config.request_timeout_ms -= 28_000;
        config.max_retries = 0;
        let client = BlockingS3Client::new(config).unwrap();
        let timed = |transfer: &(dyn Fn() + Sync)| {
            let started = Instant::now();
            transfer();
            assert!(started.elapsed() > Duration::from_secs(4), "too fast: {:?}", started.elapsed());
        };
        std::thread::scope(|s| {
            s.spawn(|| timed(&|| drop(client.put_if_none_match("k", vec![7; LEN]).unwrap())));
            s.spawn(|| {
                timed(&|| assert_eq!(client.get_range("k", 0, LEN as u64 - 1).unwrap().len(), LEN))
            });
        });
    }

    #[test]
    fn a_download_that_stops_halfway_is_tried_again() {
        let answers = AtomicUsize::new(0);
        let mut config = endpoint(move |conn| {
            let mut conn = BufReader::new(conn);
            headers(&mut conn).unwrap();
            if answers.fetch_add(1, SeqCst) == 0 {
                conn.get_mut().write_all(&OK[..OK.len() - 1]).unwrap();
                std::thread::sleep(Duration::from_secs(60));
            }
            conn.get_mut().write_all(OK).unwrap();
        });
        config.request_timeout_ms -= 28_000;
        let client = BlockingS3Client::new(config).unwrap();
        assert_eq!(client.get_object("k").unwrap().body, "hi");
        assert!(client.metrics().snapshot().retries > 0);
    }

    #[test]
    fn an_empty_body_has_a_length_too() {
        let config = endpoint(|conn| {
            let mut conn = BufReader::new(conn);
            while let Some(headers) = headers(&mut conn) {
                assert_eq!(content_length(&headers), 0);
                assert!(!headers.contains("transfer-encoding"));
                conn.get_mut().write_all(OK).unwrap();
            }
        });
        BlockingS3Client::new(config).unwrap().put_object("k", Vec::new()).unwrap();
    }

    /// What a client offers in its TLS hello, which is sent in the clear.
    fn offers_http2(request: impl FnOnce(S3Config) + Send + 'static) -> bool {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut config = S3Config::local_dev();
        config.endpoint = format!("https://{}", listener.local_addr().unwrap());
        config.max_retries = 0;
        std::thread::spawn(move || request(config));
        let mut hello = [0; 4096];
        let len = listener.accept().unwrap().0.read(&mut hello).unwrap();
        let has = |name: &[u8]| hello[..len].windows(name.len()).any(|w| w == name);
        assert!(has(b"\x08http/1.1"), "no protocol list in the hello");
        has(b"\x02h2")
    }

    #[test]
    fn both_clients_ask_for_http1_only() {
        assert!(!offers_http2(|config| drop(BlockingS3Client::new(config).unwrap().get_object("k"))));
        assert!(!offers_http2(|config| {
            let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
            drop(runtime.block_on(crate::S3Client::new(config).unwrap().get_object("k")));
        }));
        // What `S3_HTTP2=1` gets.
        assert!(offers_http2(|config| {
            let client = protocol(reqwest::Client::builder(), true).build().unwrap();
            let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
            drop(runtime.block_on(client.get(&config.endpoint).send()));
        }));
    }

    #[test]
    fn requests_work_inside_an_async_runtime() {
        let config = endpoint(|conn| {
            let mut conn = BufReader::new(conn);
            while headers(&mut conn).is_some() {
                conn.get_mut().write_all(OK).unwrap();
            }
        });
        let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
        runtime.block_on(async {
            let client = BlockingS3Client::new(config).unwrap();
            // More than one task's budget of 128 steps.
            for _ in 0..300 {
                assert_eq!(client.get_object("k").unwrap().body, "hi");
            }
        });
    }
}
