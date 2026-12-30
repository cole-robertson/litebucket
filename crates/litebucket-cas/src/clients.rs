//! The HTTP clients, and what they need from the environment.
//!
//! An app may change its environment at any time, in Python for example with `os.environ`. In C, that can move all variables, and whoever reads one on
//! another thread just then reads memory that's gone (glibc before 2.41). `reqwest` reads the proxy settings for each client that's made, and Tokio a
//! setting of its own for each runtime. So both are read only once, when the app opens its first database, and later clients, which are made on
//! threads of ours while the app runs, get the same ones.

use std::sync::mpsc::{Receiver, channel};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use base64::Engine;
use bytes::Bytes;
use hyper_util::client::proxy::matcher::Matcher;
use reqwest::Version;
use reqwest::header::HeaderMap;
use tokio::sync::oneshot;

use crate::client::{S3Config, S3Error};
use crate::fork::PerProcess;
use crate::threads::Names;

struct Settings {
    proxies: Arc<Matcher>,
    runtime: Mutex<tokio::runtime::Builder>,
}

fn settings() -> &'static Settings {
    static SETTINGS: PerProcess<Settings> = PerProcess::new();
    SETTINGS.get_or_init(|| {
        let mut runtime = tokio::runtime::Builder::new_current_thread();
        runtime.enable_all();
        // What `reqwest` uses itself.
        Settings { proxies: Arc::new(Matcher::from_system()), runtime: Mutex::new(runtime) }
    })
}

/// The proxy settings as they were at the first client.
pub(crate) fn proxy() -> reqwest::Proxy {
    proxy_from(Arc::clone(&settings().proxies))
}

fn proxy_from(proxies: Arc<Matcher>) -> reqwest::Proxy {
    reqwest::Proxy::custom(move |url| {
        let proxy = proxies.intercept(&url.as_str().parse().ok()?)?;
        let mut address = reqwest::Url::parse(&proxy.uri().to_string()).ok()?;
        // They have only the finished header, and `reqwest` takes a name and a password only as a part of the address.
        if let Some(header) = proxy.basic_auth() {
            let both = base64::engine::general_purpose::STANDARD.decode(header.as_bytes().strip_prefix(b"Basic ")?).ok()?;
            let both = String::from_utf8(both).ok()?.replace('%', "%25");
            let (name, password) = both.split_once(':')?;
            address.set_username(name).ok()?;
            address.set_password(Some(password)).ok()?;
        }
        Some(address)
    })
}

/// For requests to a bucket.
pub(crate) fn builder(connect_timeout_ms: u64) -> reqwest::ClientBuilder {
    reqwest::Client::builder()
        .proxy(proxy())
        .dns_resolver(Arc::new(Names))
        .redirect(reqwest::redirect::Policy::none())
        .pool_max_idle_per_host(64)
        .pool_idle_timeout(Duration::from_secs(20))
        .tcp_nodelay(true)
        // Finds dead connections. The blocking client can't do that with HTTP/2.
        .tcp_keepalive(Some(Duration::from_secs(15)))
        .tcp_keepalive_interval(Some(Duration::from_secs(5)))
        .tcp_keepalive_retries(3)
        .http2_adaptive_window(true)
        .connect_timeout(Duration::from_millis(connect_timeout_ms))
}

/// For everything but large uploads.
pub(crate) fn new_blocking_http_client(connect_timeout_ms: u64, request_timeout_ms: u64) -> Result<reqwest::blocking::Client, S3Error> {
    let builder = builder(connect_timeout_ms);
    let build = move || reqwest::blocking::ClientBuilder::from(builder).timeout(Duration::from_millis(request_timeout_ms)).build();
    Ok(if tokio::runtime::Handle::try_current().is_ok() {
        std::thread::Builder::new()
            .spawn(build)
            .map_err(|e| S3Error::Config(format!("the system gives no thread for the HTTP client: {e}")))?
            .join()
            .map_err(|_| S3Error::Config("blocking HTTP client builder thread panicked".into()))??
    } else {
        build()?
    })
}

/// It has a thread of its own. When it goes, the runtime goes, with everything that runs there and its connections.
pub(crate) struct Runtime {
    handle: tokio::runtime::Handle,
    stays: Option<oneshot::Sender<()>>,
    /// Says so once they are gone.
    gone: Mutex<Receiver<()>>,
}

impl Runtime {
    pub(crate) fn new(name: &str) -> Result<Self, S3Error> {
        let (settings, (tell, made), (stays, goes), (is_there, gone)) = (settings(), channel(), oneshot::channel(), channel());
        let works = move || {
            let runtime = settings.runtime.lock().unwrap_or_else(PoisonError::into_inner).build();
            let _ = tell.send(runtime.as_ref().map(|runtime| runtime.handle().clone()).map_err(|e| e.to_string()));
            let _ = runtime.map(|runtime| runtime.block_on(goes));
            drop(is_there);
        };
        let refused = |e: String| S3Error::Config(format!("the system gives no thread for {name}: {e}"));
        std::thread::Builder::new().name(name.into()).spawn(works).map_err(|e| refused(e.to_string()))?;
        let handle = made.recv().map_err(|e| refused(e.to_string()))?.map_err(refused)?;
        Ok(Self { handle, stays: Some(stays), gone: Mutex::new(gone) })
    }

    pub(crate) fn spawn(&self, work: impl Future<Output = ()> + Send + 'static) -> tokio::task::JoinHandle<()> {
        self.handle.spawn(work)
    }
}

/// Whoever stops an upload looks right after that whether the file is there. So nothing may be sent any more by then, also on a busy machine.
impl Drop for Runtime {
    fn drop(&mut self) {
        self.stays = None;
        let gone = self.gone.get_mut().unwrap_or_else(PoisonError::into_inner);
        let _ = gone.recv_timeout(Duration::from_secs(1));
    }
}

/// So many wait for the next upload, each with a thread and maybe a connection.
const IDLE_UPLOADERS: usize = 4;

/// An HTTP client for one upload at a time. When the time of a request is over, the client only stops waiting, and goes on sending the rest of the
/// file. It stops sending only if its runtime goes. So one whose upload got no good answer is thrown away, or kept for a while in a
/// [`StillOnTheWay`](crate::StillOnTheWay).
///
/// That's no promise that the upload won't arrive: what is on its way already can't be called back, and that can be the rest of it.
///
/// It isn't a `reqwest::blocking::Client`, because each of those makes a runtime from scratch.
pub(crate) struct Uploader {
    timeouts: (u64, u64),
    client: reqwest::Client,
    runtime: Runtime,
}

impl Uploader {
    fn idle() -> &'static Mutex<Vec<Self>> {
        static IDLE: PerProcess<Mutex<Vec<Uploader>>> = PerProcess::new();
        IDLE.get_or_init(Default::default)
    }

    pub(crate) fn get(config: &S3Config) -> Result<Self, S3Error> {
        let timeouts = (config.connect_timeout_ms, config.request_timeout_ms);
        let mut idle = Self::idle().lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(at) = idle.iter().position(|uploader| uploader.timeouts == timeouts) {
            return Ok(idle.remove(at));
        }
        drop(idle);
        Self::new(timeouts)
    }

    fn new(timeouts: (u64, u64)) -> Result<Self, S3Error> {
        Ok(Self { timeouts, client: builder(timeouts.0).build()?, runtime: Runtime::new("litebucket-upload")? })
    }

    /// The version of HTTP, and the status, the headers and the body of the answer. If the body breaks off, that's its end.
    pub(crate) fn put(&self, url: String, headers: &[(&str, String)], body: Bytes, timeout: Duration) -> Result<(Version, (u16, HeaderMap, Bytes)), S3Error> {
        let request = headers.iter().fold(self.client.put(url), |request, (name, value)| request.header(*name, value));
        let (tell, said) = channel();
        self.runtime.spawn(async move {
            let answer = match request.body(body).timeout(timeout).send().await {
                Ok(answer) => Ok((answer.version(), (answer.status().as_u16(), answer.headers().clone(), answer.bytes().await.unwrap_or_default()))),
                Err(e) => Err(e),
            };
            let _ = tell.send(answer);
        });
        Ok(said.recv().map_err(|_| S3Error::TooSlow("the thread of this upload has ended".into()))??)
    }

    /// How many still wait after so many were busy at the same time.
    #[cfg(test)]
    pub(crate) fn wait_after(busy: usize) -> usize {
        let all: Vec<_> = (0..busy).map(|_| Self::new((77, 77)).unwrap()).collect();
        all.into_iter().for_each(Self::waits_for_the_next);
        Self::idle().lock().unwrap().len()
    }

    pub(crate) fn waits_for_the_next(self) {
        let mut idle = Self::idle().lock().unwrap_or_else(PoisonError::into_inner);
        idle.push(self);
        // The one that has waited longest goes: its time limits may not be needed any more.
        let goes = (idle.len() > IDLE_UPLOADERS).then(|| idle.remove(0));
        drop(idle);
        drop(goes);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::net::TcpListener;

    /// What a proxy hears if it's asked for `url`. `None`: nobody comes.
    fn heard(settings: impl Fn(&str) -> Matcher, url: &str) -> Option<String> {
        let proxy = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = proxy.local_addr().unwrap().to_string();
        let answers = std::thread::spawn(move || {
            let (mut asks, _) = proxy.accept().unwrap();
            let (mut heard, mut part) = (Vec::new(), [0; 4096]);
            while !heard.windows(4).any(|end| end == b"\r\n\r\n") {
                match asks.read(&mut part) {
                    Ok(0) | Err(_) => break,
                    Ok(n) => heard.extend_from_slice(&part[..n]),
                }
            }
            let _ = asks.write_all(b"HTTP/1.1 418 I am a proxy\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
            String::from_utf8(heard).unwrap()
        });
        let client = reqwest::Client::builder().proxy(proxy_from(Arc::new(settings(&address)))).timeout(Duration::from_secs(5));
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let _ = runtime.block_on(async { client.build().unwrap().get(url).send().await });
        // Ends the wait if nobody has come.
        let _ = std::net::TcpStream::connect(address);
        Some(answers.join().unwrap()).filter(|heard| !heard.is_empty())
    }

    #[test]
    fn the_proxy_gets_what_reqwest_would_have_sent() {
        let with = |login: &'static str| move |address: &str| Matcher::builder().all(format!("http://{login}{address}")).no("localhost, 127.0.0.0/8").build();
        let bucket = "http://bucket.invalid/key";
        for (login, header) in [
            ("", None),
            ("name:password@", Some("name:password")),
            ("name@", Some("name:")),
            ("na%25me:p%40ss%3Aw%2Ford%2541%20%23%3F@", Some("na%me:p@ss:w/ord%41 #?")),
            ("n%C3%A4me:p%C3%A4ss@", Some("n\u{e4}me:p\u{e4}ss")),
        ] {
            let heard = heard(with(login), bucket).unwrap_or_else(|| panic!("{login}: nobody has come"));
            assert!(heard.starts_with("GET http://bucket.invalid/key HTTP/1.1\r\n"), "{login}: {heard}");
            let sent = heard.lines().find_map(|line| line.to_lowercase().starts_with("proxy-authorization: ").then(|| &line[21..]));
            let expected = header.map(|header| format!("Basic {}", base64::engine::general_purpose::STANDARD.encode(header)));
            assert_eq!(sent, expected.as_deref(), "{login}");
        }
        // For HTTPS, it's asked for a tunnel, also with the name and the password.
        let heard_tls = heard(with("name:password@"), "https://bucket.invalid/key").unwrap();
        assert!(heard_tls.starts_with("CONNECT bucket.invalid:443 HTTP/1.1\r\n") && heard_tls.to_lowercase().contains("proxy-authorization: basic "), "{heard_tls}");
        assert_eq!([heard(with(""), "http://localhost:9/key"), heard(with(""), "http://127.0.0.2:9/key")], [None, None]);
    }
}
