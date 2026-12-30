//! How long this thread waits for a bucket that doesn't answer. The client has 30 s for each request, and asks four times. That's right for an upload,
//! but whoever begins a transaction asks first, and in Ruby, no other thread of the process runs meanwhile.

use std::cell::RefCell;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use crate::questions::Question;

struct Limit {
    each: Duration,
    /// A question got no answer in time.
    silent: AtomicBool,
    open: Arc<StillOpen>,
}

thread_local! {
    static LIMIT: RefCell<Option<Arc<Limit>>> = const { RefCell::new(None) };
}

/// At the end of a process, SQLite closes databases, and the thread's own values can be gone by then. So there's no limit any more.
fn current() -> Option<Arc<Limit>> {
    LIMIT.try_with(|limit| limit.borrow().clone()).ok().flatten()
}

fn replace(limit: Option<Arc<Limit>>) -> Option<Arc<Limit>> {
    LIMIT.try_with(|current| current.replace(limit)).ok().flatten()
}

/// As long as it's there, no request of this thread waits longer than that for an answer, and none is made again after one that got none. The time counts
/// for each request, so a slow bucket can take longer for all of them together. An answer that has begun can take longer, too.
///
/// Threads that do a part of the work with [`beside`](crate::threads::beside) have the same limit.
#[must_use]
pub struct Patience {
    before: Option<Arc<Limit>>,
    limit: Option<Arc<Limit>>,
}

impl Patience {
    /// `open` gets the first question that nobody waits for any longer.
    pub fn of(each: Duration, open: &Arc<StillOpen>) -> Self {
        Self::with(Some(Arc::new(Limit { each, silent: AtomicBool::new(false), open: Arc::clone(open) })))
    }

    /// The usual time again, for a question that decides something for good: a lost answer must not count as a no.
    pub fn usual() -> Self {
        Self::with(None)
    }

    fn with(limit: Option<Arc<Limit>>) -> Self {
        Self { before: replace(limit.clone()), limit }
    }

    /// One of the requests until now, here or in one of those threads.
    pub fn got_no_answer(&self) -> bool {
        self.limit.as_ref().is_some_and(|limit| limit.silent.load(Relaxed))
    }
}

impl Drop for Patience {
    fn drop(&mut self) {
        replace(self.before.take());
    }
}

/// A question that got no answer in time. It goes on, but only as a sign: whatever comes says that the bucket is back. What it says is too old for whoever
/// asks later.
#[derive(Default)]
pub struct StillOpen(Mutex<Option<Question>>);

impl StillOpen {
    /// Only `true` if it has said something since. Asks once more if it's time.
    pub fn has_a_sign(&self) -> bool {
        let mut open = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        open.take_if(Question::has_a_sign).is_some()
    }
}

/// Nobody waits for this one any longer.
pub(crate) fn stays_open(question: Question) {
    if let Some(limit) = current() {
        limit.silent.store(true, Relaxed);
        limit.open.0.lock().unwrap_or_else(PoisonError::into_inner).get_or_insert(question);
    }
}

/// For the next request.
pub(crate) fn limit() -> Option<Duration> {
    current().map(|limit| limit.each)
}

/// A request got no answer in time.
pub(crate) fn no_answer() {
    if let Some(limit) = current() {
        limit.silent.store(true, Relaxed);
    }
}

/// For a part of the work that another thread does.
pub(crate) fn carried<T>(work: impl FnOnce() -> T) -> impl FnOnce() -> T {
    let limit = current();
    move || {
        let _patience = limit.map(|limit| Patience::with(Some(limit)));
        work()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{BlockingS3Client, S3Config};
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::atomic::{AtomicU32, Ordering::SeqCst};
    use std::time::Instant;

    /// Each request is a connection of its own.
    fn client(answers: impl Fn(&str, &mut TcpStream) + Send + Sync + 'static) -> (BlockingS3Client, Arc<AtomicU32>) {
        client_with(|_| (), answers)
    }

    fn client_with(set: impl FnOnce(&mut S3Config), answers: impl Fn(&str, &mut TcpStream) + Send + Sync + 'static) -> (BlockingS3Client, Arc<AtomicU32>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut config = S3Config::local_dev();
        set(&mut config);
        (config.endpoint, config.max_retries) = (format!("http://{}", listener.local_addr().unwrap()), 3);
        let (asked, answers) = (Arc::new(AtomicU32::new(0)), Arc::new(answers));
        let counts = Arc::clone(&asked);
        std::thread::spawn(move || {
            for mut stream in listener.incoming().map_while(Result::ok) {
                counts.fetch_add(1, SeqCst);
                let answers = Arc::clone(&answers);
                std::thread::spawn(move || {
                    let mut head = [0; 4096];
                    let n = stream.read(&mut head).unwrap();
                    answers(&String::from_utf8_lossy(&head[..n]), &mut stream);
                });
            }
        });
        (BlockingS3Client::new(config).unwrap(), asked)
    }

    fn says(stream: &mut TcpStream, status: u16, headers: &str, length: usize) {
        let _ = stream.write_all(format!("HTTP/1.1 {status} X\r\nconnection: close\r\netag: \"v\"\r\n{headers}content-length: {length}\r\n\r\n").as_bytes());
    }

    #[test]
    fn a_silence_is_asked_once_and_an_error_as_often_as_always() {
        let (silent, asked) = client(|_, _| std::thread::sleep(Duration::from_secs(20)));
        let open = Arc::new(StillOpen::default());
        let limited = Patience::of(Duration::from_millis(300), &open);
        let began = Instant::now();
        let ends = || (silent.get_object("k").is_err(), silent.list_prefix("k").is_err(), silent.put_if_none_match("k", vec![1]).is_err());
        assert_eq!((ends(), asked.load(SeqCst)), ((true, true, true), 3));
        // Also in another thread.
        std::thread::scope(|scope| assert!(crate::threads::beside(scope, || silent.get_object("k").is_err()).join().unwrap()));
        assert!(began.elapsed() < Duration::from_secs(4) && asked.load(SeqCst) == 4, "{:?}", began.elapsed());
        assert!(limited.got_no_answer());
        let inner = Patience::of(Duration::from_millis(200), &open);
        std::thread::scope(|scope| assert!(crate::threads::beside(scope, || silent.get_object("k").is_err()).join().unwrap()));
        assert!(inner.got_no_answer(), "a thread beside this one has heard nothing, and nobody knows");
        drop(inner);
        assert_eq!(limit(), Some(Duration::from_millis(300)));
        let (busy, asked) = client(|_, stream| says(stream, 503, "", 0));
        assert!(busy.get_object("k").is_err() && busy.list_prefix("k").is_err());
        assert_eq!(asked.load(SeqCst), 8);
        let healthy = Patience::of(Duration::from_millis(300), &open);
        assert!(busy.get_object("k").is_err() && !healthy.got_no_answer(), "a 503 is an answer");
        drop(healthy);
        drop(limited);
        assert!(limit().is_none());
    }

    /// If the client gives each request less time, that counts, and the question goes out again until ours is over. And a question that decides something for good
    /// has all of the usual time.
    #[test]
    fn the_shorter_time_counts_for_each_request_or_only_the_usual_one() {
        let (silent, asked) = client_with(|config| config.request_timeout_ms = 500, |_, _| std::thread::sleep(Duration::from_secs(20)));
        let open = Arc::new(StillOpen::default());
        let limited = Patience::of(Duration::from_millis(1_800), &open);
        let ends = |ask: &dyn Fn() -> bool| {
            let (began, before) = (Instant::now(), asked.load(SeqCst));
            assert!(ask());
            (began.elapsed().as_millis() / 100, asked.load(SeqCst) - before)
        };
        let (took, requests) = ends(&|| silent.list_prefix("k").is_err());
        assert!((18..25).contains(&took) && requests == 4, "{took}, {requests}");
        let (took, requests) = ends(&|| silent.put_if_none_match("k", vec![1]).is_err());
        assert!((5..12).contains(&took) && requests == 1, "{took}, {requests}");
        drop(limited);
        let limited = Patience::of(Duration::from_millis(100), &open);
        let decides = Patience::usual();
        let (took, requests) = ends(&|| silent.list_prefix("k").is_err());
        assert!(took >= 20 && requests == 4 && limit().is_none() && !decides.got_no_answer(), "{took}, {requests}");
        drop(decides);
        assert!(limit() == Some(Duration::from_millis(100)) && !limited.got_no_answer());
    }

    /// Each answer takes 1.2 s, and nobody waits longer than 0.3 s. The question goes on, but only as a sign: whoever comes later has to ask, and knows how slow
    /// the bucket is.
    #[test]
    fn a_question_that_nobody_waits_for_is_only_a_sign() {
        let (slow, asked) = client(|_, stream| {
            std::thread::sleep(Duration::from_millis(1_200));
            says(stream, 200, "", 0);
        });
        let (open, began) = (Arc::new(StillOpen::default()), Instant::now());
        for _ in 0..2 {
            let limited = Patience::of(Duration::from_millis(300), &open);
            assert!(slow.get_object("k").is_err() && limited.got_no_answer());
        }
        assert!((590..1_100).contains(&began.elapsed().as_millis()) && !open.has_a_sign(), "{:?}", began.elapsed());
        while !open.has_a_sign() {
            assert!(began.elapsed() < Duration::from_secs(10));
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!((1_190..1_500).contains(&began.elapsed().as_millis()) && !open.has_a_sign(), "{:?}", began.elapsed());
        assert!(slow.answers_in() >= Duration::from_millis(1_200) && asked.load(SeqCst) == 2, "{:?}, {} requests", slow.answers_in(), asked.load(SeqCst));
    }

    /// Credentials that come from a role run out, here after 1 s, and new ones can take a long time to fetch. Whoever only looks for a sign has the database's lock,
    /// so it never fetches any. The question still goes out again, with the ones that it has.
    #[test]
    fn who_only_looks_for_a_sign_fetches_no_credentials() {
        let (fetched, counts) = (Arc::new(AtomicU32::new(0)), Arc::new(AtomicU32::new(0)));
        let roles = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}/creds", roles.local_addr().unwrap());
        let count = Arc::clone(&fetched);
        std::thread::spawn(move || {
            for mut stream in roles.incoming().map_while(Result::ok) {
                let _ = stream.read(&mut [0; 4096]);
                if count.fetch_add(1, SeqCst) > 0 {
                    std::thread::sleep(Duration::from_secs(20));
                }
                let ends = (chrono::Utc::now() + chrono::Duration::seconds(1)).to_rfc3339();
                let body = format!(r#"{{"AccessKeyId":"A","SecretAccessKey":"s","Token":"t","Expiration":"{ends}"}}"#);
                let _ = stream.write_all(format!("HTTP/1.1 200 X\r\nconnection: close\r\ncontent-length: {}\r\n\r\n{body}", body.len()).as_bytes());
            }
        });
        let bucket = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut config = S3Config::local_dev();
        config.endpoint = format!("http://{}", bucket.local_addr().unwrap());
        let count = Arc::clone(&counts);
        std::thread::spawn(move || {
            for stream in bucket.incoming().map_while(Result::ok) {
                count.fetch_add(1, SeqCst);
                std::thread::spawn(move || {
                    std::thread::sleep(Duration::from_secs(20));
                    drop(stream);
                });
            }
        });
        let source = crate::credentials::DynamicCredentialSource::EcsContainer { url, auth_token: None, auth_token_file: None };
        let silent = BlockingS3Client::with_credential_provider(config, crate::CredentialProvider::dynamic(source).unwrap()).unwrap();
        let open = Arc::new(StillOpen::default());
        {
            let _patience = Patience::of(Duration::from_millis(300), &open);
            assert!(silent.get_object("k").is_err());
        }
        for (after, requests) in [(1_500, 1), (700, 2)] {
            std::thread::sleep(Duration::from_millis(after));
            let began = Instant::now();
            assert!(!open.has_a_sign() && began.elapsed() < Duration::from_millis(200), "{:?}", began.elapsed());
            std::thread::sleep(Duration::from_millis(200));
            assert_eq!((fetched.load(SeqCst), counts.load(SeqCst)), (1, requests), "fetched, and asked");
        }
    }

    /// The value that was made last goes first. So the limit is gone when this one asks.
    #[test]
    fn a_thread_that_ends_can_still_ask() {
        struct Asks;
        impl Drop for Asks {
            fn drop(&mut self) {
                let _patience = Patience::of(Duration::from_secs(1), &Arc::default());
                assert!(LIMIT.try_with(|_| ()).is_err() && limit().is_none());
                carried(|| ())();
                ENDED.fetch_add(1, SeqCst);
            }
        }
        static ENDED: AtomicU32 = AtomicU32::new(0);
        thread_local!(static ASKS: Asks = const { Asks });
        std::thread::spawn(|| {
            ASKS.with(|_| ());
            drop(Patience::of(Duration::from_secs(1), &Arc::default()));
        })
        .join()
        .unwrap();
        assert_eq!(ENDED.load(SeqCst), 1);
    }

    /// 40 parts, one every 50 ms. So the answer begins at once, and takes 2 s.
    #[test]
    fn a_slow_line_is_no_silence() {
        let (slow, _) = client(|head, stream| {
            let (mut body, status, mut headers) = (vec![b'x'; 40_000], 200, String::new());
            if head.contains("list-type") {
                body.splice(..39, *b"<ListBucketResult><IsTruncated>false</I").for_each(drop);
                body.truncate(39);
                body.extend(b"sTruncated>");
                body.extend(vec![b' '; 39_000]);
                body.extend(b"</ListBucketResult>");
            }
            let from: usize = head.lines().find_map(|line| line.to_lowercase().strip_prefix("range: bytes=")?.split('-').next()?.parse().ok()).unwrap_or(0);
            let status = if from > 0 { 206 } else { status };
            if from > 0 {
                headers = format!("content-range: bytes {from}-{}/{}\r\n", body.len() - 1, body.len());
            }
            says(stream, status, &headers, body.len() - from);
            for part in body[from..].chunks(1_000) {
                if stream.write_all(part).is_err() {
                    return;
                }
                std::thread::sleep(Duration::from_millis(50));
            }
        });
        let _limited = Patience::of(Duration::from_millis(400), &Arc::default());
        assert_eq!(slow.get_object("k").unwrap().body.len(), 40_000);
        assert!(slow.list_prefix("k").unwrap().is_empty());
    }
}
