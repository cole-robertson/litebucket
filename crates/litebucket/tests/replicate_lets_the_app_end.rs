//! SIGTERM for `litebucket replicate -- <app>`: in a container, nobody outlives it, and often the disk is gone, too. So everything that the
//! app still saves while it ends has to be in the bucket before that.
#![cfg(unix)]

use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use litebucket_vfs::rusqlite::Connection;

#[path = "support/small_s3.rs"]
mod small_s3;
#[path = "support/way.rs"]
mod way;
use way::{OPEN, SILENT, Way, takes};

/// Runs as a process of its own: saves a row every 20 ms, and goes on for `$MORE` ms after SIGTERM, as an app that finishes its requests.
#[test]
fn a_local_app() {
    static ASKED: AtomicBool = AtomicBool::new(false);
    extern "C" fn asked(_: libc::c_int) {
        ASKED.store(true, Ordering::SeqCst);
    }
    let Ok(more) = std::env::var("MORE") else { return };
    let asked: extern "C" fn(libc::c_int) = asked;
    // As php-fpm and nginx: with `$QUIT`, it's only SIGQUIT that lets it finish.
    let signal = if std::env::var_os("QUIT").is_some() { libc::SIGQUIT } else { libc::SIGTERM };
    unsafe { libc::signal(signal, asked as libc::sighandler_t) };
    let mut events = std::fs::OpenOptions::new().create(true).append(true).open(std::env::var("EVENTS").unwrap()).unwrap();
    let mut note = |what: String| events.write_all(format!("{what}\n").as_bytes()).unwrap();
    note(format!("pid {}", std::process::id()));
    let db = Connection::open(std::env::var("DB").unwrap()).unwrap();
    // Only the bucket counts here, so nobody has to wait for the disk.
    db.execute_batch("PRAGMA journal_mode = WAL; PRAGMA synchronous = OFF; CREATE TABLE IF NOT EXISTS rows (n INTEGER)").unwrap();
    let mut ends = None;
    for n in 1.. {
        db.execute("INSERT INTO rows VALUES (?1)", [n]).unwrap();
        note(format!("OK {n}"));
        std::thread::sleep(Duration::from_millis(20));
        if ASKED.load(Ordering::SeqCst) && *ends.get_or_insert_with(|| Instant::now() + Duration::from_millis(more.parse().unwrap())) <= Instant::now() {
            break;
        }
    }
    drop(db);
    note("ended".into());
}

struct Lab {
    objects: small_s3::Objects,
    way: Way,
    bucket: Vec<(&'static str, String)>,
    dir: PathBuf,
    replicate: Child,
}

impl Lab {
    /// `how`: a script for the shell, with the app in `$APP`.
    fn new(how: &str, more_ms: u32) -> Self {
        Self::with(how, more_ms, &[])
    }

    fn with(how: &str, more_ms: u32, options: &[&str]) -> Self {
        Self::beside("", how, more_ms, options)
    }

    /// `other`: a script that a shell runs in the background before it becomes `replicate`.
    fn beside(other: &str, how: &str, more_ms: u32, options: &[&str]) -> Self {
        Self::with_stderr(other, how, more_ms, options, None)
    }

    /// `stderr`: otherwise, it's a file.
    fn with_stderr(other: &str, how: &str, more_ms: u32, options: &[&str], stderr: Option<std::io::PipeWriter>) -> Self {
        let (objects, bucket) = small_s3::start();
        let dir = std::env::temp_dir().join(format!("lb-replicate-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&dir).unwrap();
        let app = format!("'{}' --exact a_local_app --nocapture", std::env::current_exe().unwrap().display());
        let mut replicate = Command::new("sh");
        replicate.args(["-c", &format!("{other} exec \"$0\" \"$@\""), env!("CARGO_BIN_EXE_litebucket")]);
        let way = Way::to(&bucket.iter().find(|(name, _)| *name == "AWS_ENDPOINT_URL").unwrap().1);
        replicate.args(["replicate", "--db", &format!("{}=shop/main", dir.join("app.sqlite3").display())]).args(options);
        replicate.args(["--", "sh", "-c", &how.replace("$APP", &app)]);
        replicate.envs(bucket.iter().cloned()).env("AWS_ENDPOINT_URL", &way.url).env("DB", dir.join("app.sqlite3")).env("EVENTS", dir.join("events")).env("MORE", more_ms.to_string());
        let log = std::fs::File::create(dir.join("log")).unwrap();
        let log = stderr.map_or(Stdio::from(log), Stdio::from);
        let replicate = replicate.env("CRASHES", dir.join("crashes")).stdout(Stdio::null()).stderr(log).spawn().unwrap();
        let lab = Self { objects, way, bucket, dir, replicate };
        let began = Instant::now();
        while lab.saved() < 20 {
            assert!(began.elapsed() < Duration::from_secs(20), "{}", lab.said());
            std::thread::sleep(Duration::from_millis(10));
        }
        lab
    }

    fn events(&self) -> String {
        std::fs::read_to_string(self.dir.join("events")).unwrap_or_default()
    }

    fn said(&self) -> String {
        std::fs::read_to_string(self.dir.join("log")).unwrap_or_default()
    }

    /// How many rows said OK.
    fn saved(&self) -> usize {
        self.events().matches("OK ").count()
    }

    /// Somebody waits for the bucket, and it's silent.
    fn something_hangs(&self) -> bool {
        self.way.hang.load(Ordering::SeqCst) > 0
    }

    fn uploads(&self) -> usize {
        self.objects.lock().unwrap().keys().filter(|key| key.contains("/ltx/")).count()
    }

    fn wait_for_uploads(&self, many: usize) {
        let began = Instant::now();
        while self.uploads() < many {
            assert!(began.elapsed() < Duration::from_secs(20), "{}", self.said());
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    fn asked_to_end(&self) {
        self.gets(libc::SIGTERM);
    }

    fn gets(&self, signal: i32) {
        unsafe { libc::kill(self.replicate.id() as i32, signal) };
    }

    fn kill_everything(&mut self) {
        let (_, _) = (self.replicate.kill(), self.replicate.wait());
        for pid in self.events().lines().filter_map(|l| l.strip_prefix("pid ").or(l.strip_prefix("other "))?.parse().ok()) {
            unsafe { libc::kill(pid, libc::SIGKILL) };
        }
    }

    /// Everything is killed, and the disk is gone. How many of the rows that said OK aren't in the bucket?
    fn lost(&mut self) -> usize {
        self.kill_everything();
        self.saved() - self.rows_in_the_bucket()
    }

    fn rows_in_the_bucket(&self) -> usize {
        let copy = self.dir.join(format!("copy-{}.db", uuid::Uuid::new_v4()));
        let mut pull = Command::new(env!("CARGO_BIN_EXE_litebucket"));
        let out = pull.args(["pull", "--prefix", "shop/main", "-o"]).arg(&copy).envs(self.bucket.iter().cloned()).output().unwrap();
        assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
        rows(&copy)
    }
}

fn rows(db: &Path) -> usize {
    let there: i64 = Connection::open(db).unwrap().query_row("SELECT count(*) FROM rows", [], |r| r.get(0)).unwrap();
    there as usize
}

impl Drop for Lab {
    fn drop(&mut self) {
        self.kill_everything();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// Its own log goes to stderr, and somebody else has filled that, who writes to the same pipe. Its line about SIGTERM comes before everything that it does then.
#[test]
fn it_ends_and_saves_everything_even_if_nobody_reads_stderr() {
    let (from, mut to) = std::io::pipe().unwrap();
    let mut lab = Lab::with_stderr("", "exec $APP", 1_500, &[], Some(to.try_clone().unwrap()));
    lab.wait_for_uploads(1);
    let fills = std::thread::spawn(move || _ = to.write_all(&vec![b'x'; 1 << 20]));
    std::thread::sleep(Duration::from_millis(500));
    let asked = Instant::now();
    lab.asked_to_end();
    while lab.replicate.try_wait().unwrap().is_none() {
        assert!(asked.elapsed() < Duration::from_secs(20), "it doesn't end");
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(lab.events().ends_with("ended\n"), "it was cut off");
    assert_eq!(lab.lost(), 0);
    drop(from);
    fills.join().unwrap();
}

/// The same if it can't even begin.
#[test]
fn an_error_ends_it_even_if_nobody_reads_stderr() {
    let (from, mut to) = std::io::pipe().unwrap();
    let stderr = to.try_clone().unwrap();
    let fills = std::thread::spawn(move || _ = to.write_all(&vec![b'x'; 1 << 20]));
    std::thread::sleep(Duration::from_millis(500));
    let mut replicate = Command::new(env!("CARGO_BIN_EXE_litebucket")).args(["replicate", "--interval-ms", "often"]).stderr(stderr).spawn().unwrap();
    let began = Instant::now();
    let status = loop {
        match replicate.try_wait().unwrap() {
            None if began.elapsed() < Duration::from_secs(20) => std::thread::sleep(Duration::from_millis(20)),
            status => break status,
        }
    };
    let _ = replicate.kill();
    assert_eq!(status.and_then(|status| status.code()), Some(1), "it doesn't end");
    drop(from);
    fills.join().unwrap();
}

/// The images of php-fpm and nginx stop with SIGQUIT.
#[test]
fn sigquit_reaches_the_app_as_sigquit_and_nothing_is_lost() {
    let mut lab = Lab::new("export QUIT=1; exec $APP", 1_500);
    lab.gets(libc::SIGQUIT);
    lab.replicate.wait().unwrap();
    assert!(lab.events().ends_with("ended\n"), "it was cut off");
    assert_eq!(lab.lost(), 0);
}

/// It only hears SIGTERM.
const GOES_ON: &str = "trap '' QUIT; exec $APP";

/// As process 1, v0.8.3 doesn't hear SIGQUIT, and goes on uploading until Docker kills everything. That's still so, whether the app takes its time to end then or doesn't care. A stop with
/// SIGTERM or Ctrl-C is the same as without a SIGQUIT before it: nothing goes up any more before the app has ended.
#[test]
fn at_sigquit_uploads_go_on_until_the_kill() {
    use libc::{SIGINT, SIGQUIT, SIGTERM};
    std::thread::scope(|all| {
        for (how, signals, go_on) in [
            ("export QUIT=1; exec $APP", vec![SIGQUIT], true),
            (GOES_ON, vec![SIGQUIT, SIGQUIT], true),
            ("exec $APP", vec![SIGTERM], false),
            (GOES_ON, vec![SIGQUIT, SIGTERM], false),
            (GOES_ON, vec![SIGQUIT, SIGINT], false),
        ] {
            all.spawn(move || {
                let mut lab = Lab::with(how, 60_000, &["--interval-ms", "200"]);
                lab.wait_for_uploads(1);
                for signal in &signals {
                    lab.gets(*signal);
                    std::thread::sleep(Duration::from_millis(1_500));
                }
                // An upload that was under way has only what was there when it began.
                let before = lab.saved();
                std::thread::sleep(Duration::from_secs(7));
                let (now, line) = (lab.saved(), lab.said().contains(LINE));
                assert!(now > before && lab.replicate.try_wait().unwrap().is_none(), "{signals:?}: the app has ended: {}", lab.said());
                let began = Instant::now();
                while go_on && lab.rows_in_the_bucket() < now {
                    assert!(began.elapsed() < Duration::from_secs(10), "{signals:?}: {} of {now}: {}", lab.rows_in_the_bucket(), lab.said());
                    std::thread::sleep(Duration::from_millis(100));
                }
                assert!(go_on || lab.rows_in_the_bucket() <= before, "{signals:?}: {} of {before}", lab.rows_in_the_bucket());
                assert_eq!(line, !go_on, "{signals:?}: {}", lab.said());
                if signals.ends_with(&[SIGINT]) {
                    let second = Instant::now();
                    lab.gets(SIGINT);
                    while lab.replicate.try_wait().unwrap().is_none() {
                        assert!(second.elapsed() < Duration::from_secs(2), "it still runs: {}", lab.said());
                        std::thread::sleep(Duration::from_millis(10));
                    }
                    assert_eq!(lab.replicate.wait().unwrap().code(), Some(130), "{}", lab.said());
                }
            });
        }
    });
}

/// Java writes a list of its threads at SIGQUIT and goes on. Whoever stops it then with SIGTERM gets the same stop as always.
#[test]
fn an_app_that_goes_on_at_sigquit_still_hears_the_stop() {
    std::thread::scope(|all| {
        for signal in [libc::SIGTERM, libc::SIGINT] {
            all.spawn(move || {
                let mut lab = Lab::new(GOES_ON, 1_000);
                lab.gets(libc::SIGQUIT);
                std::thread::sleep(Duration::from_millis(1_500));
                assert!(lab.replicate.try_wait().unwrap().is_none(), "{}", lab.said());
                let asked = Instant::now();
                lab.gets(signal);
                while lab.replicate.try_wait().unwrap().is_none() {
                    assert!(asked.elapsed() < Duration::from_secs(10), "{signal}: the app hasn't heard it: {}", lab.said());
                    std::thread::sleep(Duration::from_millis(10));
                }
                assert!(lab.events().ends_with("ended\n"), "{signal}: it was cut off");
                assert_eq!((lab.replicate.wait().unwrap().code(), lab.lost()), (Some(0), 0), "{signal}: {}", lab.said());
            });
        }
    });
}

/// An upload that hangs does so for 30 s and more, and Docker kills everything after 10.
#[test]
fn each_sigquit_reaches_the_app_at_once_also_while_an_upload_hangs() {
    // What a shell starts with `&` doesn't hear SIGQUIT.
    let lab = Lab::new("trap 'echo heard >> \"$EVENTS\"' QUIT; $APP & while :; do sleep 0.05; done", 60_000);
    lab.wait_for_uploads(1);
    lab.way.becomes(SILENT);
    let began = Instant::now();
    while !lab.something_hangs() {
        assert!(began.elapsed() < Duration::from_secs(20), "{}", lab.said());
        std::thread::sleep(Duration::from_millis(5));
    }
    // The first one that hangs can also be a request in the background, which holds up nothing.
    std::thread::sleep(Duration::from_millis(1_500));
    for heard in 1..=3 {
        let asked = Instant::now();
        lab.gets(libc::SIGQUIT);
        while lab.events().matches("heard").count() < heard {
            assert!(asked.elapsed() < Duration::from_secs(1), "{heard}: {}", lab.said());
            std::thread::sleep(Duration::from_millis(5));
        }
    }
}

/// By then, its number can belong to somebody else. Here, its worker still has it, and that one would end at a SIGQUIT.
#[test]
fn once_the_app_has_ended_nobody_gets_a_sigquit() {
    let lab = Lab::new(&format!("export QUIT=1; {CRASH}"), 0);
    lab.wait_for_uploads(1);
    lab.way.becomes(SILENT);
    std::fs::write(lab.dir.join("crashes"), "").unwrap();
    let began = Instant::now();
    while !lab.said().contains("supervised process exited") {
        assert!(began.elapsed() < Duration::from_secs(60), "{}", lab.said());
        std::thread::sleep(Duration::from_millis(10));
    }
    lab.gets(libc::SIGQUIT);
    std::thread::sleep(Duration::from_secs(1));
    let before = lab.saved();
    std::thread::sleep(Duration::from_millis(500));
    assert!(lab.saved() > before, "the worker has heard it: {}", lab.said());
}

/// The server crashes as soon as `$CRASHES` is there, and the worker goes on.
const CRASH: &str = "$APP & while ! [ -e \"$CRASHES\" ]; do sleep 0.05; done; exit 3";

/// More than the 9 s that `run` gives it. Whoever has 30 s in Docker can use 25 of them.
#[test]
fn an_app_that_needs_11_s_is_not_cut_off() {
    let mut lab = Lab::new("exec $APP", 11_000);
    lab.asked_to_end();
    lab.replicate.wait().unwrap();
    assert!(lab.events().ends_with("ended\n"), "it was cut off");
    assert_eq!(lab.lost(), 0);
}

/// `nginx & exec litebucket replicate -- server`: nginx isn't ours, and is still needed while the server finishes its requests.
#[test]
fn whoever_was_there_before_us_is_left_alone() {
    let nginx = r#"sh -c 'trap "echo other asked >> \"$EVENTS\"" TERM; echo "other $$" >> "$EVENTS"; while :; do sleep 0.05; done' &"#;
    let mut lab = Lab::beside(nginx, "exec $APP", 500, &[]);
    let other: i32 = lab.events().lines().find_map(|l| l.strip_prefix("other ")?.parse().ok()).unwrap();
    lab.asked_to_end();
    lab.replicate.wait().unwrap();
    let (events, alive) = (lab.events(), unsafe { libc::kill(other, 0) } == 0);
    unsafe { libc::kill(other, libc::SIGKILL) };
    assert!(alive && !events.contains("other asked"), "alive: {alive}, asked: {}", events.contains("other asked"));
}

/// It doesn't care about a stop.
const HELPER: &str = "(trap '' TERM; exec sleep 100) & ";

/// `sh -c "helper & exec app"`: the last upload comes as soon as the app itself has ended, and doesn't wait for the helper. It's also there with a long interval, before the very first one, and if
/// the bucket refuses the first try, or the first two.
#[test]
fn a_helper_that_goes_on_does_not_keep_the_rows_from_the_bucket() {
    std::thread::scope(|all| {
        for (more_ms, options, refused) in [(1_000, vec![], 0), (0, vec![], 0), (1_000, vec!["--interval-ms", "3600000"], 0), (1_000, vec![], 1), (1_000, vec![], 2)] {
            all.spawn(move || {
                let mut lab = Lab::with(&format!("{HELPER}exec $APP"), more_ms, &options);
                let asked = Instant::now();
                lab.asked_to_end();
                if refused > 0 {
                    // Whatever was under way has arrived by then, and nothing new goes up before the app has ended.
                    std::thread::sleep(Duration::from_millis(500));
                    lab.way.refuses.store(refused, Ordering::SeqCst);
                }
                while lab.replicate.try_wait().unwrap().is_none() {
                    assert!(asked.elapsed() < Duration::from_secs(5), "{more_ms}, {options:?}: it waits for the helper: {}", lab.said());
                    std::thread::sleep(Duration::from_millis(10));
                }
                assert!(lab.way.refuses.load(Ordering::SeqCst) <= 0, "{refused}: not so many uploads came");
                assert_eq!((lab.replicate.wait().unwrap().code(), lab.lost()), (Some(0), 0), "{more_ms}, {options:?}, {refused}: {}", lab.said());
            });
        }
    });
}

/// The server ends, by itself or because it's asked to, and its worker goes on saving. What was there by then is in the bucket, also if that refuses the first two tries.
#[test]
fn a_worker_that_goes_on_does_not_keep_the_rows_from_the_bucket() {
    const SERVER: &str = "$APP & trap 'sleep 0.5; exit 0' TERM; while :; do sleep 0.05; done";
    std::thread::scope(|all| {
        for (how, code) in [(CRASH, 3), (SERVER, 0)] {
            all.spawn(move || {
                let mut lab = Lab::with(how, 60_000, &["--interval-ms", "3600000"]);
                let (before, asked) = (lab.saved(), Instant::now());
                lab.way.refuses.store(2, Ordering::SeqCst);
                if how == CRASH { std::fs::write(lab.dir.join("crashes"), "").unwrap() } else { lab.asked_to_end() }
                while lab.replicate.try_wait().unwrap().is_none() {
                    assert!(asked.elapsed() < Duration::from_secs(5), "{how}: it waits for the worker: {}", lab.said());
                    std::thread::sleep(Duration::from_millis(10));
                }
                assert_eq!((lab.replicate.wait().unwrap().code(), lab.way.refuses.load(Ordering::SeqCst) <= 0), (Some(code), true), "{how}: {}", lab.said());
                lab.kill_everything();
                assert!(lab.rows_in_the_bucket() >= before, "{how}: {} of {before}", lab.rows_in_the_bucket());
            });
        }
    });
}

/// Nothing goes up while the app takes its time to end, so nothing can hang then and hold up the last one.
#[test]
fn a_short_silence_after_five_seconds_costs_nothing() {
    let mut lab = Lab::new("exec $APP", 8_000);
    lab.wait_for_uploads(1);
    let asked = Instant::now();
    lab.asked_to_end();
    std::thread::sleep(Duration::from_millis(5_300));
    lab.way.becomes(SILENT);
    std::thread::sleep(Duration::from_millis(1_200));
    lab.way.becomes(OPEN);
    lab.replicate.wait().unwrap();
    assert!(asked.elapsed() < Duration::from_secs(12), "{:?}: {}", asked.elapsed(), lab.said());
    assert_eq!(lab.lost(), 0);
}

/// The same for an app that needs 3 s, as most do at the most.
#[test]
fn a_short_silence_while_the_app_ends_costs_nothing() {
    let mut lab = Lab::new("exec $APP", 3_000);
    lab.wait_for_uploads(1);
    let asked = Instant::now();
    lab.asked_to_end();
    std::thread::sleep(Duration::from_millis(500));
    lab.way.becomes(SILENT);
    std::thread::sleep(Duration::from_millis(1_500));
    lab.way.becomes(OPEN);
    lab.replicate.wait().unwrap();
    assert!(asked.elapsed() < Duration::from_secs(8), "{:?}: {}", asked.elapsed(), lab.said());
    assert_eq!(lab.lost(), 0);
}

const LINE: &str = "asked to end 7 s ago";

/// Nobody hears afterwards what was missing, if somebody kills `replicate`.
#[test]
fn if_the_uploads_do_not_get_through_stderr_says_so_before_the_kill() {
    let broken = std::env::temp_dir().join(format!("lb-broken-{}.sqlite3", uuid::Uuid::new_v4()));
    std::fs::write(&broken, [7; 8192]).unwrap();
    let broken_db = format!("{}=shop/broken", broken.display());
    let (ago, never) = ("the last time that everything was uploaded was", "not everything has been uploaded even once");
    std::thread::scope(|all| {
        for (how, more_ms, options, uploads, bucket, why) in [
            // An upload hangs already when the stop comes.
            ("exec $APP", 500, vec![], 2, Some((SILENT, 1_500)), ago),
            // The app only begins after the first pass, and the next one would be an hour later.
            ("sleep 1; exec $APP", 500, vec!["--interval-ms", "3600000"], 0, Some((SILENT, 0)), ago),
            // One that takes 6 s is through a second before the line, but it only has what was there when it began.
            ("exec $APP", 20_000, vec![], 2, Some((takes(6), 0)), ago),
            // The other database gets through, all the time.
            ("exec $APP", 9_000, vec!["--db", broken_db.as_str()], 2, None, never),
        ] {
            all.spawn(move || {
                let mut lab = Lab::with(how, more_ms, &options);
                lab.wait_for_uploads(uploads);
                if let Some((state, ms)) = bucket {
                    lab.way.becomes(state);
                    std::thread::sleep(Duration::from_millis(ms));
                    if state != SILENT { lab.way.is_used() }
                }
                lab.asked_to_end();
                std::thread::sleep(Duration::from_millis(8_500));
                let said = lab.said();
                assert_eq!((said.matches(LINE).count(), said.matches(why).count()), (1, 1), "{said}");
                assert!(bucket.is_none() || lab.uploads() == 0 || lab.lost() > 0, "so the line was right");
            });
        }
        // And if everything is fine, there is no such line.
        all.spawn(|| {
            let mut lab = Lab::new("exec $APP", 6_000);
            lab.asked_to_end();
            assert_eq!(lab.replicate.wait().unwrap().code(), Some(0));
            assert!(!lab.said().contains(LINE), "{}", lab.said());
        });
    });
    std::fs::remove_file(broken).unwrap();
}

/// After an upload that has taken long, the next one is due as well as the stop. Whoever takes one of the two at random can be lucky, so it's many.
/// And 8 s, because Tokio's clock moves on when the line above is due. Before that, it often doesn't know that the next one is.
#[test]
fn the_app_hears_of_the_stop_right_after_the_upload_that_is_under_way() {
    std::thread::scope(|all| {
        for _ in 0..8 {
            all.spawn(|| {
                let lab = Lab::new("exec $APP", 0);
                lab.wait_for_uploads(2);
                lab.way.becomes(takes(8));
                lab.way.is_used();
                let asked = Instant::now();
                lab.asked_to_end();
                while !lab.said().contains("received termination signal") {
                    assert!(asked.elapsed() < Duration::from_secs(11), "after {:?}, it still hasn't heard it", asked.elapsed());
                    std::thread::sleep(Duration::from_millis(10));
                }
            });
        }
    });
}

/// The signal comes when an upload begins, and that takes 4 s. Then the app hears it, needs 1.5 s, and the last upload takes 4 s: 9.5 s in all.
/// With one more upload in between, it's 13, and Docker kills everything after 10.
///
/// With 2 s, and an app that needs 5.2 s, it's 9.2 s.
#[test]
fn with_a_slow_bucket_everything_is_through_before_docker_kills_it() {
    std::thread::scope(|all| {
        for (seconds, more_ms, at_most_ms) in [(4, 1_500, 11_500), (2, 5_200, 10_300)] {
            all.spawn(move || {
                let mut lab = Lab::new("exec $APP", more_ms);
                lab.wait_for_uploads(2);
                lab.way.becomes(takes(seconds));
                // After this, one of them has taken as long as all do now.
                std::thread::sleep(Duration::from_millis(5_500));
                lab.way.is_used();
                let asked = Instant::now();
                lab.asked_to_end();
                lab.replicate.wait().unwrap();
                assert!(asked.elapsed() < Duration::from_millis(at_most_ms), "{seconds} s: {:?}: {}", asked.elapsed(), lab.said());
                assert_eq!(lab.lost(), 0);
            });
        }
    });
}

const AGAIN: &str = "Press Ctrl-C again to end it now";

/// Somebody at a terminal, and the bucket doesn't answer. Nobody kills `replicate` there after 10 s.
#[test]
fn a_second_ctrl_c_ends_everything_at_once_and_the_next_start_uploads_the_rest() {
    // If an upload hangs already, the app hasn't heard of the first one yet.
    const HANGS: &str = "an upload hangs already";
    let mut cases = vec![("exec $APP", 60_000, "silent"), ("$APP; true", 60_000, HANGS), ("exec $APP", 0, "silent"), ("exec $APP", 60_000, "quick")];
    if cfg!(target_os = "linux") {
        // These aren't in the group of the app.
        cases.extend(["silent", HANGS].map(|bucket| ("setsid sh -c \"$APP; true\"; true", 60_000, bucket)));
    }
    std::thread::scope(|all| {
        for (how, more_ms, bucket) in cases {
            all.spawn(move || {
                let case = format!("{how}, it needs {more_ms} ms, bucket: {bucket}");
                let mut tries = 0;
                let mut lab = loop {
                    let mut lab = Lab::with(how, more_ms, &["--interval-ms", if bucket == HANGS { "200" } else { "2000" }]);
                    lab.wait_for_uploads(2);
                    lab.way.becomes(if bucket == "quick" { OPEN } else { SILENT });
                    let (saved, began) = (lab.saved(), Instant::now());
                    // Until there are new rows, or an upload of them hangs.
                    while if bucket == HANGS { !lab.something_hangs() } else { lab.saved() == saved } {
                        assert!(began.elapsed() < Duration::from_secs(20), "{case}: {}", lab.said());
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    if bucket == HANGS {
                        std::thread::sleep(Duration::from_millis(500)); // a request in the background can be the first that hangs, and that one holds up nothing
                    }
                    let first = Instant::now();
                    lab.gets(libc::SIGINT);
                    while !lab.said().contains(AGAIN) {
                        assert!(first.elapsed() < Duration::from_secs(5), "{case}: no line: {}", lab.said());
                        std::thread::sleep(Duration::from_millis(10));
                    }
                    std::thread::sleep(Duration::from_secs(2));
                    assert!(lab.replicate.try_wait().unwrap().is_none(), "{case}: one was enough: {}", lab.said());
                    // On a busy machine, an upload can begin right before the signal, or too late, or an app that needs no time still runs after a second. Then this was another case.
                    let was_heard = lab.said().contains("received termination signal");
                    let was_another = lab.something_hangs() && was_heard == (bucket == HANGS) || more_ms == 0 && lab.said().contains("the app is killed");
                    tries += 1;
                    if !was_another || tries == 5 {
                        break lab;
                    }
                };
                assert_eq!(lab.said().contains("the app is killed"), more_ms > 0, "{case}: {}", lab.said());
                assert_eq!(lab.said().contains("received termination signal"), bucket != HANGS, "{case}: {}", lab.said());
                let second = Instant::now();
                lab.gets(libc::SIGINT);
                while lab.replicate.try_wait().unwrap().is_none() {
                    assert!(second.elapsed() < Duration::from_secs(2), "{case}: it still runs: {}", lab.said());
                    std::thread::sleep(Duration::from_millis(10));
                }
                assert_eq!(lab.replicate.wait().unwrap().code(), Some(130), "{case}: {}", lab.said());
                assert!(!lab.said().contains("completed cleanly"), "{case}: {}", lab.said());
                let before = lab.events();
                std::thread::sleep(Duration::from_millis(300));
                assert!(lab.events() == before, "{case}: the app still runs");
                // Nobody else has that disk, so nothing is lost.
                let here = lab.dir.join("app.sqlite3");
                assert!(bucket == "quick" || rows(&here) > lab.rows_in_the_bucket(), "{case}: nothing was missing, so this shows nothing");
                let mut next = Command::new(env!("CARGO_BIN_EXE_litebucket"));
                let next = next.args(["replicate", "--once", "--db", &format!("{}=shop/main", here.display())]).envs(lab.bucket.iter().cloned()).output().unwrap();
                assert!(next.status.success(), "{case}: {}", String::from_utf8_lossy(&next.stderr));
                assert_eq!(lab.rows_in_the_bucket(), rows(&here), "{case}");
            });
        }
    });
}

/// The terminal sends a Ctrl-C to everybody, and whoever has started us may pass it on as well. So twice within a second is one Ctrl-C. And with SIGTERM, nothing cuts it short.
#[test]
fn a_doubled_ctrl_c_and_a_second_sigterm_cut_nothing_off() {
    std::thread::scope(|all| {
        for (signal, pause_ms, lines) in [(libc::SIGINT, 5, 1), (libc::SIGINT, 700, 1), (libc::SIGTERM, 1_500, 0)] {
            all.spawn(move || {
                let mut lab = Lab::new("exec $APP", 3_000);
                lab.gets(signal);
                std::thread::sleep(Duration::from_millis(pause_ms));
                lab.gets(signal);
                assert_eq!(lab.replicate.wait().unwrap().code(), Some(0), "signal {signal}, {pause_ms} ms: {}", lab.said());
                assert!(lab.events().ends_with("ended\n"), "signal {signal}, {pause_ms} ms: it was cut off");
                assert_eq!((lab.said().matches(AGAIN).count(), lab.lost()), (lines, 0), "signal {signal}, {pause_ms} ms");
            });
        }
    });
}
