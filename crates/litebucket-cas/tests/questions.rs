//! If a bucket says nothing, the same question goes out again beside itself. The first answer counts, and none is given up because of time.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::ops::Range;
use std::sync::{Arc, RwLock};
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::time::{Duration, Instant};

use litebucket_cas::{BlockingS3Client, CredentialProvider, DynamicCredentialSource, Patience, S3Config, S3Error, StillOpen};

/// The limit for all questions together is for the whole process. So the test that needs all of it runs alone.
static ALONE: RwLock<()> = RwLock::new(());

#[derive(Default)]
struct Seen {
    asked: AtomicUsize,
    /// Connections whose other end is still there, and the most of them.
    open: AtomicUsize,
    most: AtomicUsize,
}

/// `answers` gets the number of the request, how long the bucket has been running, and what was asked.
fn bucket(set: impl FnOnce(&mut S3Config), answers: impl Fn(usize, Duration, &str, &mut TcpStream) + Send + Sync + 'static) -> (BlockingS3Client, Arc<Seen>) {
    allow_many_open_files();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut config = S3Config::local_dev();
    (config.endpoint, config.max_retries) = (format!("http://{}", listener.local_addr().unwrap()), 3);
    set(&mut config);
    let (seen, answers, began) = (Arc::new(Seen::default()), Arc::new(answers), Instant::now());
    let counts = Arc::clone(&seen);
    std::thread::spawn(move || {
        // After an error, for example because of too many open files, it goes on.
        for mut stream in listener.incoming().filter_map(|stream| stream.map_err(|_| std::thread::sleep(Duration::from_millis(20))).ok()) {
            let (counts, answers) = (Arc::clone(&counts), Arc::clone(&answers));
            std::thread::spawn(move || {
                counts.most.fetch_max(counts.open.fetch_add(1, SeqCst) + 1, SeqCst);
                let mut head = [0; 4096];
                if let Ok(n @ 1..) = stream.read(&mut head) {
                    let nth = counts.asked.fetch_add(1, SeqCst) + 1;
                    answers(nth, began.elapsed(), &String::from_utf8_lossy(&head[..n]), &mut stream);
                    let _ = stream.read(&mut head); // until the other end goes
                }
                counts.open.fetch_sub(1, SeqCst);
            });
        }
    });
    (BlockingS3Client::new(config).unwrap(), seen)
}

/// Both ends of each connection are in this process, and many systems only allow 1,024 open files, or 256.
fn allow_many_open_files() {
    #[cfg(unix)]
    // SAFETY: it only reads and writes this struct.
    unsafe {
        let mut limit = libc::rlimit { rlim_cur: 0, rlim_max: 0 };
        libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit);
        limit.rlim_cur = limit.rlim_max.min(10_240);
        libc::setrlimit(libc::RLIMIT_NOFILE, &limit);
    }
}

fn says(stream: &mut TcpStream, status: u16, body: &str) {
    let _ = stream.write_all(format!("HTTP/1.1 {status} X\r\nconnection: close\r\netag: \"v\"\r\ncontent-length: {}\r\n\r\n{body}", body.len()).as_bytes());
}

/// `false`: the other end has gone meanwhile.
fn stays_for(time: Duration, stream: &TcpStream) -> bool {
    let _ = stream.set_read_timeout(Some(time.max(Duration::from_millis(1))));
    let went = matches!((&*stream).read(&mut [0]), Ok(0));
    let _ = stream.set_read_timeout(None);
    !went
}

fn seconds(range: Range<f64>, took: Duration) -> bool {
    range.contains(&took.as_secs_f64())
}

/// A quick bucket after a silence, a slow one, and one that's slow after a silence.
#[test]
fn a_silence_ends_when_the_bucket_is_back_and_a_slow_bucket_gets_its_time() {
    let _together = ALONE.read().unwrap_or_else(|e| e.into_inner());
    std::thread::scope(|all| {
        for (what, silent, slow, takes, asks) in [("silent", 5.0, 0.0, 5.9..7.5, 4), ("slow", 0.0, 5.0, 4.9..5.9, 3), ("silent, and then slow", 3.0, 5.0, 8.9..10.5, 5), ("quick", 0.0, 0.0, 0.0..1.0, 1)] {
            all.spawn(move || {
                let (client, seen) = bucket(|_| (), move |_, at, _, stream| {
                    if at.as_secs_f64() >= silent && stays_for(Duration::from_secs_f64(slow), stream) {
                        says(stream, 200, "it");
                    }
                });
                let began = Instant::now();
                assert_eq!(&client.ask("k", None, None, None).unwrap().unwrap().body[..], b"it", "{what}");
                assert!(seconds(takes, began.elapsed()), "{what}: {:?}", began.elapsed());
                assert_eq!(seen.asked.load(SeqCst), asks, "{what}: requests");
                std::thread::sleep(Duration::from_millis(500));
                assert_eq!(seen.open.load(SeqCst), 0, "{what}: a question is still open");
            });
        }
    });
}

/// It takes 5 s for all of it. Others beside it would only take a part of the line. But one that stops in the middle doesn't hold up anybody.
#[test]
fn an_answer_that_has_begun_goes_on_alone() {
    let _together = ALONE.read().unwrap_or_else(|e| e.into_inner());
    let trickles = |stream: &mut TcpStream, parts: usize| {
        let _ = stream.write_all(b"HTTP/1.1 200 X\r\nconnection: close\r\netag: \"v\"\r\ncontent-length: 10\r\n\r\n");
        for _ in 0..parts {
            std::thread::sleep(Duration::from_millis(500));
            let _ = stream.write_all(b"x");
        }
    };
    let (client, seen) = bucket(|_| (), move |_, _, _, stream| trickles(stream, 10));
    let began = Instant::now();
    assert_eq!(client.ask("k", None, None, None).unwrap().unwrap().body.len(), 10);
    assert!(seconds(4.9..6.5, began.elapsed()) && seen.asked.load(SeqCst) == 1, "{:?}, {} requests", began.elapsed(), seen.asked.load(SeqCst));
    let (client, seen) = bucket(|_| (), move |nth, _, _, stream| trickles(stream, if nth == 1 { 2 } else { 10 }));
    let began = Instant::now();
    assert_eq!(client.ask("k", None, None, None).unwrap().unwrap().body.len(), 10);
    assert!(seconds(7.9..9.5, began.elapsed()) && seen.asked.load(SeqCst) == 2, "{:?}, {} requests", began.elapsed(), seen.asked.load(SeqCst));
    // The second one goes out after 2 s, and ends as soon as the first one is there.
    let (client, seen) = bucket(|_| (), move |nth, _, _, stream| {
        if stays_for(Duration::from_millis(if nth == 1 { 2_500 } else { 20_000 }), stream) {
            trickles(stream, 10);
        }
    });
    let asks = std::thread::spawn(move || client.ask("k", None, None, None).unwrap().unwrap().body.len());
    std::thread::sleep(Duration::from_millis(4_000));
    assert_eq!((seen.asked.load(SeqCst), seen.open.load(SeqCst)), (2, 1), "requests, and connections that are still open");
    assert_eq!(asks.join().unwrap(), 10);
}

/// An error is an answer. It's asked again as always, up to four times.
#[test]
fn an_error_is_an_answer() {
    let _together = ALONE.read().unwrap_or_else(|e| e.into_inner());
    for (errors, works) in [(3, true), (4, false)] {
        let (client, seen) = bucket(|_| (), move |nth, _, _, stream| if nth <= errors { says(stream, 503, "") } else { says(stream, 200, "it") });
        assert_eq!((client.ask("k", None, None, None).is_ok(), seen.asked.load(SeqCst)), (works, 4), "{errors}");
    }
    for (status, range) in [(404, None), (304, None), (403, Some((0, 1)))] {
        let (client, seen) = bucket(|_| (), move |_, _, _, stream| says(stream, status, ""));
        let said = client.ask("k", range, Some("\"v\""), None);
        assert!(matches!((status, &said), (404, Err(S3Error::NotFound(_))) | (304, Ok(None)) | (403, Err(S3Error::Status { status: 403, .. }))), "{status}: {said:?}");
        assert_eq!(seen.asked.load(SeqCst), 1);
    }
    let (client, _) = bucket(|_| (), |_, _, head, stream| {
        assert!(head.to_lowercase().contains("range: bytes=2-3"));
        let _ = stream.write_all(b"HTTP/1.1 206 X\r\nconnection: close\r\ncontent-range: bytes 2-3/9\r\ncontent-length: 2\r\n\r\nit");
    });
    assert_eq!(&client.ask("k", Some((2, 3)), None, None).unwrap().unwrap().body[..], b"it");
}

/// 30 s without a sign, or the end that somebody has set. And if somebody gives each request less time, the question goes out again after that.
#[test]
fn it_has_an_end() {
    let _together = ALONE.read().unwrap_or_else(|e| e.into_inner());
    std::thread::scope(|all| {
        all.spawn(|| {
            let (client, seen) = bucket(|_| (), |_, _, _, _| ());
            let began = Instant::now();
            assert!(client.ask("k", None, None, None).unwrap_err().is_no_answer());
            assert!(seconds(29.9..32.0, began.elapsed()), "{:?}", began.elapsed());
            assert_eq!(seen.most.load(SeqCst), 15, "beside each other");
        });
        all.spawn(|| {
            let (client, _) = bucket(|_| (), |_, _, _, _| ());
            let began = Instant::now();
            assert!(client.ask("k", None, None, Some(Instant::now() + Duration::from_secs(3))).unwrap_err().is_no_answer());
            assert!(seconds(2.9..4.0, began.elapsed()), "{:?}", began.elapsed());
        });
        all.spawn(|| {
            let (client, seen) = bucket(|config| config.request_timeout_ms = 500, |_, at, _, stream| {
                if at > Duration::from_secs(3) {
                    says(stream, 200, "it");
                }
            });
            let began = Instant::now();
            client.ask("k", None, None, None).unwrap();
            assert!(seconds(2.9..4.5, began.elapsed()) && seen.most.load(SeqCst) <= 3, "{:?}, {} at once", began.elapsed(), seen.most.load(SeqCst));
        });
    });
}

/// With so many at once, each still has two: the first one, and the last one. So all of them get their answer when the bucket is back, also if it's slow then,
/// or has only been slow all the time. If each answer comes within two seconds, as in a healthy bucket, there's never more than one for each.
#[test]
fn a_hundred_questions_leave_room_for_others() {
    let _alone = ALONE.write().unwrap_or_else(|e| e.into_inner());
    for (silent, slow, takes, open) in [(7, 0, 5..12, 150..=320), (3, 3, 6..12, 150..=320), (0, 7, 6..9, 150..=320), (0, 1, 1..4, 90..=100)] {
        let (client, seen) = bucket(|_| (), move |_, at, _, stream| {
            if at >= Duration::from_secs(silent) && stays_for(Duration::from_secs(slow), stream) {
                says(stream, 200, "it");
            }
        });
        let began = Instant::now();
        std::thread::scope(|all| {
            for _ in 0..100 {
                all.spawn(|| client.ask("k", None, None, None).unwrap());
            }
        });
        assert!(takes.contains(&began.elapsed().as_secs()), "silent for {silent} s, slow {slow}: {:?}", began.elapsed());
        assert!(open.contains(&seen.most.load(SeqCst)), "silent for {silent} s, slow {slow}: {} connections", seen.most.load(SeqCst));
    }
}

/// Seventy have given up, each while it had a second question beside the first. These end by themselves, although nobody looks at any of them again, as in an app
/// whose connections are idle after a silence. So there's room again for a question that goes out more than twice.
#[test]
fn questions_that_nobody_looks_at_again_leave_their_room() {
    let _alone = ALONE.write().unwrap_or_else(|e| e.into_inner());
    let (client, seen) = bucket(|config| config.request_timeout_ms = 3_000, |_, _, _, _| ());
    let open: Vec<_> = (0..70).map(|_| Arc::new(StillOpen::default())).collect();
    std::thread::scope(|all| {
        for open in &open {
            all.spawn(|| {
                let _patience = Patience::of(Duration::from_millis(2_300), open);
                assert!(client.get_object("k").unwrap_err().is_no_answer());
            });
        }
    });
    assert!((130..=140).contains(&seen.open.load(SeqCst)), "{} connections", seen.open.load(SeqCst));
    std::thread::sleep(Duration::from_millis(3_500));
    assert_eq!(seen.open.load(SeqCst), 0, "they are over");
    let (silent, its) = bucket(|_| (), |_, _, _, _| ());
    assert!(silent.ask("k", None, None, Some(Instant::now() + Duration::from_millis(7_000))).unwrap_err().is_no_answer());
    assert_eq!(its.most.load(SeqCst), 4, "at 0, 2, 4 and 6 s, and all beside each other");
    drop(open);
}

/// If nobody waits any longer, its beginning is all that anybody wants to know. The rest isn't fetched, and doesn't lie there until somebody looks.
#[test]
fn a_late_answer_that_nobody_waits_for_ends_after_its_beginning() {
    let _together = ALONE.read().unwrap_or_else(|e| e.into_inner());
    let sent = Arc::new(AtomicUsize::new(0));
    let counts = Arc::clone(&sent);
    let (client, _) = bucket(|_| (), move |_, _, _, stream| {
        std::thread::sleep(Duration::from_millis(1_000));
        let part = vec![0; 1 << 20];
        let _ = stream.write_all(format!("HTTP/1.1 200 X\r\nconnection: close\r\netag: \"v\"\r\ncontent-length: {}\r\n\r\n", 64 << 20).as_bytes());
        while counts.load(SeqCst) < 64 && stream.write_all(&part).is_ok() {
            counts.fetch_add(1, SeqCst);
        }
    });
    let open = Arc::new(StillOpen::default());
    {
        let _patience = Patience::of(Duration::from_millis(300), &open);
        assert!(client.get_object("k").unwrap_err().is_no_answer());
    }
    std::thread::sleep(Duration::from_millis(2_500));
    assert!(sent.load(SeqCst) < 32, "{} MB of 64 have come, and nobody wants them", sent.load(SeqCst));
    assert!(open.has_a_sign(), "but the bucket is back");
}

/// The credentials come from a role and run out in the silence. The first question is lost, the second one is as old, and hears that. Then it fetches new ones and
/// asks again, for a file, and for a file and a list if somebody only waits for a short time.
#[test]
fn a_question_whose_credentials_have_run_out_meanwhile_asks_again_with_new_ones() {
    let _together = ALONE.read().unwrap_or_else(|e| e.into_inner());
    for how in ["a file", "a file, with patience", "a list, with patience"] {
        let (roles, fetched) = (TcpListener::bind("127.0.0.1:0").unwrap(), Arc::new(AtomicUsize::new(0)));
        let url = format!("http://{}/creds", roles.local_addr().unwrap());
        let counts = Arc::clone(&fetched);
        std::thread::spawn(move || {
            for mut stream in roles.incoming().map_while(Result::ok) {
                let _ = stream.read(&mut [0; 4096]);
                let nth = counts.fetch_add(1, SeqCst) + 1;
                says(&mut stream, 200, &format!(r#"{{"AccessKeyId":"NO{nth}","SecretAccessKey":"s","Token":"t{nth}","Expiration":"2099-01-01T00:00:00Z"}}"#));
            }
        });
        let (local, seen) = bucket(|_| (), |nth, _, head, stream| {
            if nth == 1 {
                return; // lost
            }
            if head.contains("Credential=NO1/") {
                says(stream, 403, "<Error><Code>ExpiredToken</Code><Message>The provided token has expired.</Message></Error>");
            } else if head.contains("list-type") {
                says(stream, 200, "<ListBucketResult><Contents><Key>k</Key><Size>2</Size><ETag>v</ETag></Contents><IsTruncated>false</IsTruncated></ListBucketResult>");
            } else {
                says(stream, 200, "it");
            }
        });
        let source = DynamicCredentialSource::EcsContainer { url, auth_token: None, auth_token_file: None };
        let client = BlockingS3Client::with_credential_provider(local.config().clone(), CredentialProvider::dynamic(source).unwrap()).unwrap();
        let _patience = how.ends_with("patience").then(|| Patience::of(Duration::from_secs(5), &Arc::default()));
        let began = Instant::now();
        let found = if how.starts_with("a file") { client.ask("k", None, None, None).map(|found| found.unwrap().body.len()) } else { client.list_prefix("k").map(|list| list.len() + 1) };
        assert!(matches!(found, Ok(2)), "{how}: {found:?}");
        assert!(seconds(1.9..4.5, began.elapsed()), "{how}: {:?}", began.elapsed());
        assert_eq!((fetched.load(SeqCst), seen.asked.load(SeqCst)), (2, 3), "{how}: fetched, and asked");
    }
}
