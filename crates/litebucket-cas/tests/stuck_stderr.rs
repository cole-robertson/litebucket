//! What a line on stderr costs whoever says it, if nobody reads there: a second at most, and only the first one. Each case runs in a process of its own.
#![cfg(unix)]

use std::io::{BufRead, BufReader, Read, Write};
use std::os::fd::{AsRawFd, FromRawFd};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::time::{Duration, Instant};

use litebucket_cas::stderr::{Log, let_them_out, say, say_soon};

const ITS_OWN_CODE: i32 = 3;

fn soon() -> Instant {
    Instant::now() + Duration::from_secs(1)
}

fn tell(what: &str) {
    println!("\n{what}");
    std::io::stdout().flush().unwrap();
}

/// Then the test reads one page, so that `poll` says that there is room, and a longer line needs more. Nobody reads after that.
fn fills_stderr() {
    unsafe {
        libc::fcntl(2, libc::F_SETFL, libc::O_NONBLOCK);
        while libc::write(2, [b'x'; 4096].as_ptr().cast(), 4096) > 0 {}
        libc::fcntl(2, libc::F_SETFL, 0);
    }
    tell("full");
    std::io::stdin().read_line(&mut String::new()).unwrap();
}

fn a_line_gets_stuck() -> Duration {
    fills_stderr();
    let began = Instant::now();
    assert!(!say(&"L".repeat(5000), Instant::now() + Duration::from_millis(100)), "it wasn't stuck, so this shows nothing");
    began.elapsed()
}

fn stderr_goes_to(place: &impl AsRawFd) {
    assert_eq!(unsafe { libc::dup2(place.as_raw_fd(), 2) }, 2);
}

fn file(name: &str) -> std::fs::File {
    std::fs::File::create(std::path::Path::new(&std::env::var("STUCK_STDERR_FOLDER").unwrap()).join(name)).unwrap()
}

fn content(name: &str) -> String {
    std::fs::read_to_string(std::path::Path::new(&std::env::var("STUCK_STDERR_FOLDER").unwrap()).join(name)).unwrap()
}

/// Says a line in a forked child, which has a stderr of its own. `None`: the child hangs.
fn a_forked_child_says(name: &str) -> Option<bool> {
    let its_own = file(name);
    unsafe {
        let pid = libc::fork();
        if pid == 0 {
            libc::dup2(its_own.as_raw_fd(), 2);
            libc::_exit(if say("from the child", soon()) { 0 } else { 1 });
        }
        let (mut status, began) = (0, Instant::now());
        while libc::waitpid(pid, &mut status, libc::WNOHANG) == 0 {
            if began.elapsed() > Duration::from_secs(10) {
                libc::kill(pid, libc::SIGKILL);
                libc::waitpid(pid, &mut status, 0);
                return None;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        Some(libc::WIFEXITED(status) && libc::WEXITSTATUS(status) == 0 && content(name) == "[litebucket] from the child\n")
    }
}

#[cfg(target_os = "linux")]
fn mask_of_the_thread() -> Option<u64> {
    std::fs::read_dir("/proc/self/task").unwrap().flatten().find_map(|thread| {
        let status = std::fs::read_to_string(thread.path().join("status")).ok()?;
        let of = |what: &str| status.lines().find_map(|line| line.strip_prefix(what).map(|value| value.trim().to_string()));
        (of("Name:")? == "litebucket-says").then(|| u64::from_str_radix(&of("SigBlk:").unwrap(), 16).unwrap())
    })
}

/// Does nothing when run by `cargo test`.
#[test]
fn child() {
    let Ok(what) = std::env::var("STUCK_STDERR") else { return };
    // Its stderr can be anywhere.
    std::panic::set_hook(Box::new(|why| println!("\n{why}")));
    match what.as_str() {
        "stuck" => {
            let first = a_line_gets_stuck();
            let began = Instant::now();
            let others = (0..100).filter(|_| say("short", soon())).count();
            assert!(first < Duration::from_secs(4) && others == 0 && began.elapsed() < Duration::from_millis(500), "{first:?}, {others}, {:?}", began.elapsed());
        }
        "somebody reads again" => {
            a_line_gets_stuck();
            assert!((0..100).all(|_| !say("short", soon())));
            tell("read");
            let_them_out();
            assert!(say("again", soon()) && say("and again", soon()));
        }
        "nobody waited for them" => {
            fills_stderr();
            // The second one is said before anybody knows that the first one is stuck.
            let began = Instant::now();
            assert!(say_soon(&"L".repeat(5000)) && say_soon("nothing is saved right now") && began.elapsed() < Duration::from_millis(500));
            std::thread::sleep(Duration::from_millis(1500));
            assert!(!say_soon("too late"));
            tell("read");
            let_them_out();
            assert!(say_soon("last words"));
        }
        "two at once" => {
            // On Linux, the second line waits until nobody has the pipe any more, so each round takes a second there.
            for n in 0..if cfg!(target_os = "linux") { 5 } else { 100 } {
                let (from, to) = std::io::pipe().unwrap();
                #[cfg(target_os = "linux")]
                assert_eq!(unsafe { libc::fcntl(to.as_raw_fd(), libc::F_SETPIPE_SZ, 4096) }, 4096);
                stderr_goes_to(&to);
                // On Linux, one of them has room there. A new pipe of a Mac has 512 bytes.
                let (line, both) = ("L".repeat(if cfg!(target_os = "linux") { 2500 } else { 300 }), Arc::new(std::sync::Barrier::new(2)));
                let two = [(); 2].map(|_| (line.clone(), Arc::clone(&both))).map(|(line, both)| std::thread::spawn(move || _ = (both.wait(), say(&line, Instant::now()))));
                two.into_iter().for_each(|one| one.join().unwrap());
                if n == 0 {
                    tell("the first two are through");
                }
                drop(from); // what is stuck ends with that
            }
        }
        "a log" => {
            tell("slowly");
            let threads = (0..8).map(|t| std::thread::spawn(move || (0..1000).for_each(|n| Log.write_all(format!("{t} says {n} {}\n", "x".repeat(150)).as_bytes()).unwrap())));
            threads.collect::<Vec<_>>().into_iter().for_each(|thread| thread.join().unwrap());
        }
        "a log is stuck" => {
            unsafe { libc::fcntl(2, libc::F_SETFL, libc::O_NONBLOCK) };
            while unsafe { libc::write(2, [b'x'; 4096].as_ptr().cast(), 4096) } > 0 {}
            unsafe { libc::fcntl(2, libc::F_SETFL, 0) };
            let began = Instant::now();
            (0..100).for_each(|n| Log.write_all(format!("{n}\n").as_bytes()).unwrap());
            assert!((Duration::from_secs(4)..Duration::from_secs(8)).contains(&began.elapsed()), "{:?}", began.elapsed());
        }
        "a fork" => {
            fills_stderr();
            // What waits here is its parent's business.
            assert!(say_soon(&"L".repeat(5000)) && say_soon("from the parent"));
            assert_eq!([1, 2].map(|n| a_forked_child_says(&format!("child {n}"))), [Some(true); 2]);
        }
        "many forks" => {
            stderr_goes_to(&file("parent"));
            let over = Arc::new(AtomicBool::new(false));
            let others: Vec<_> = (0..4).map(|_| Arc::clone(&over)).map(|over| std::thread::spawn(move || while !over.load(SeqCst) { assert!(say("from the parent", soon())) })).collect();
            let children: Vec<_> = (0..200).map(|n| a_forked_child_says(&format!("child {n}"))).collect();
            over.store(true, SeqCst);
            others.into_iter().for_each(|other| other.join().unwrap());
            assert!(children.iter().all(|child| *child == Some(true)), "{children:?}");
        }
        "order" => {
            tell("read");
            #[cfg(target_os = "linux")]
            assert!(mask_of_the_thread().is_none(), "a thread before the first line");
            // Half of them wait, and the others say all of theirs at once.
            let says = |t, line: String| if t % 2 == 0 { say(&line, soon()) } else { say_soon(&line) };
            let threads = (0..8).map(|t| std::thread::spawn(move || (0..250).for_each(|n| assert!(says(t, format!("{t} says {n}"))))));
            threads.collect::<Vec<_>>().into_iter().for_each(|thread| thread.join().unwrap());
            #[cfg(target_os = "linux")]
            {
                let can_be_blocked = !(1 << (libc::SIGKILL - 1) | 1 << (libc::SIGSTOP - 1) | 1 << 31 | 1 << 32);
                assert_eq!(mask_of_the_thread().map(|mask| mask & can_be_blocked), Some(can_be_blocked), "a handler of the app can run on it");
            }
            let mut mine = unsafe { std::mem::zeroed() };
            assert_eq!(unsafe { (libc::pthread_sigmask(libc::SIG_SETMASK, std::ptr::null(), &mut mine), libc::sigismember(&mine, libc::SIGTERM)) }, (0, 0), "the app's own thread");
        }
        #[cfg(target_os = "linux")]
        "no thread" => {
            let none = libc::rlimit { rlim_cur: 1, rlim_max: 1 };
            assert_eq!(unsafe { libc::setrlimit(libc::RLIMIT_NPROC, &none) }, 0);
            assert!(std::thread::Builder::new().spawn(|| ()).is_err(), "it gets threads all the same, so this shows nothing");
            assert!(say("without a thread", soon()));
        }
        "other places" => {
            // As programs in C have it. Rust ignores it.
            unsafe { libc::signal(libc::SIGPIPE, libc::SIG_DFL) };
            let say = |what: &str| say(what, Instant::now());
            stderr_goes_to(&file("first"));
            assert!(say("into a file") && content("first") == "[litebucket] into a file\n");
            stderr_goes_to(&std::fs::File::options().write(true).open("/dev/null").unwrap());
            // `poll` of a Mac says no to that one.
            assert!(say("into nothing") || cfg!(target_vendor = "apple"));
            #[cfg(target_os = "linux")]
            {
                stderr_goes_to(&std::fs::File::options().write(true).open("/dev/full").unwrap());
                assert!(!say("onto a full disk"));
            }
            let (mut from, mut to) = (0, 0);
            assert_eq!(unsafe { libc::openpty(&mut from, &mut to, std::ptr::null_mut(), std::ptr::null_mut(), std::ptr::null_mut()) }, 0);
            // SAFETY: both are open, and nobody else has them.
            let (mut screen, terminal) = unsafe { (std::fs::File::from_raw_fd(from), std::fs::File::from_raw_fd(to)) };
            stderr_goes_to(&terminal);
            let is_out = say("onto a terminal");
            Log.write_all(b"a log\n").unwrap();
            unsafe { libc::fcntl(from, libc::F_SETFL, libc::O_NONBLOCK) };
            let (mut seen, mut page) = (Vec::new(), [0; 4096]);
            while let Ok(n @ 1..) = screen.read(&mut page) {
                seen.extend_from_slice(&page[..n]);
            }
            let seen = String::from_utf8(seen).unwrap();
            assert!(is_out && seen == "[litebucket] onto a terminal\r\na log\r\n", "{is_out}, {seen:?}");
            let (from, to) = std::io::pipe().unwrap();
            stderr_goes_to(&to);
            drop((from, to));
            assert!(!say("to nobody"));
            // Nobody waits for this one. It mustn't be written at all, or the process ends with it.
            assert!(!say_soon("to nobody either"));
            let_them_out();
            let last = file("last"); // or it would get the number 2
            unsafe { libc::close(2) };
            assert!(!say("closed"));
            stderr_goes_to(&last);
            assert!(say("into a file again") && content("last") == "[litebucket] into a file again\n");
        }
        what => panic!("{what}?"),
    }
    tell("ends");
    std::process::exit(ITS_OWN_CODE);
}

/// What it said on stderr. It has to end with its own code, and soon after it has said so.
fn run(what: &str) -> String {
    let folder = std::env::temp_dir().join(format!("litebucket-stuck-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&folder).unwrap();
    let mut command = Command::new(std::env::current_exe().unwrap());
    command.args(["--exact", "child", "--nocapture", "--test-threads=1"]).env("STUCK_STDERR", what).env("STUCK_STDERR_FOLDER", &folder);
    let mut child = command.stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped()).spawn().unwrap();
    let (mut stdin, mut stderr) = (child.stdin.take().unwrap(), child.stderr.take().unwrap());
    let (tells, told) = std::sync::mpsc::channel();
    let stdout = BufReader::new(child.stdout.take().unwrap());
    std::thread::spawn(move || stdout.lines().map_while(Result::ok).for_each(|line| _ = tells.send(line)));
    let (mut page, mut said, mut reads) = ([0; 4096], Vec::new(), None);
    let mut everything = |stderr: std::process::ChildStderr, slowly: bool| {
        reads = Some(std::thread::spawn(move || {
            let (mut stderr, mut all, mut page) = (stderr, Vec::new(), [0; 4096]);
            while let n @ 1.. = stderr.read(&mut page).unwrap() {
                // It takes a break once, as somebody who scrolls.
                let is_the_break = slowly && all.len() < 500_000 && all.len() + n >= 500_000;
                all.extend_from_slice(&page[..n]);
                std::thread::sleep(if is_the_break { Duration::from_secs(3) } else { Duration::from_micros(500 * u64::from(slowly)) });
            }
            all
        }));
    };
    let mut kept = None;
    let patience = Instant::now() + Duration::from_secs(60);
    loop {
        match told.recv_timeout(patience.saturating_duration_since(Instant::now())) {
            Ok(line) if line == "full" => {
                stderr.read_exact(&mut page).unwrap();
                stdin.write_all(b"\n").unwrap();
            }
            Ok(line) if line == "read" || line == "slowly" => {
                everything(stderr, line == "slowly");
                break;
            }
            Ok(line) if line == "ends" => {
                kept = Some(stderr);
                break;
            }
            Ok(line) => said.push(line),
            Err(e) => {
                child.kill().unwrap();
                let mut rest = String::new();
                stderr.read_to_string(&mut rest).unwrap();
                panic!("{what}: {e}, {said:?}, {}", rest.trim_start_matches('x'));
            }
        }
    }
    let ends = Instant::now() + Duration::from_secs(30);
    let status = loop {
        match child.try_wait().unwrap() {
            Some(status) => break status,
            None if Instant::now() > ends => {
                child.kill().unwrap();
                panic!("{what}: it hangs at its end");
            }
            None => std::thread::sleep(Duration::from_millis(2)),
        }
    };
    if let Some(stderr) = kept {
        everything(stderr, false);
    }
    let all = String::from_utf8(reads.unwrap().join().unwrap()).unwrap();
    assert_eq!(status.code(), Some(ITS_OWN_CODE), "{what}: {status}, {said:?}, {}", all.trim_start_matches('x'));
    let _ = std::fs::remove_dir_all(&folder);
    all.trim_start_matches('x').to_string()
}

#[test]
fn a_line_that_is_stuck_holds_nobody_up() {
    run("stuck");
}

#[test]
fn once_somebody_reads_again_it_says_how_many_are_missing() {
    let said = run("somebody reads again");
    let lines: Vec<_> = said.lines().collect();
    assert_eq!((lines[0].len(), &lines[1..]), (5013, &["[litebucket] stderr had no room for a while, so 100 of our lines are missing here", "[litebucket] again", "[litebucket] and again"][..]), "{said}");
}

/// A line that nobody waits for comes later, too. And what is said right before the end is out as well.
#[test]
fn lines_that_nobody_waits_for_come_later() {
    let said = run("nobody waited for them");
    let missing = "[litebucket] stderr had no room for a while, so 1 of our lines are missing here";
    assert_eq!(said.lines().skip(1).collect::<Vec<_>>(), [missing, "[litebucket] nothing is saved right now", "[litebucket] last words"]);
}

#[test]
fn a_forked_child_says_its_own_lines() {
    run("a fork");
    run("many forks");
}

/// How many lines each of the eight threads has said. Each line has to be whole, and those of a thread have to be in order.
fn of_each_thread(said: &str) -> [usize; 8] {
    let mut next = [0; 8];
    for line in said.lines() {
        let line = line.trim_start_matches("[litebucket] ").trim_end_matches('x').trim_end();
        let (thread, n) = line.split_once(" says ").unwrap_or_else(|| panic!("{line}"));
        let next = &mut next[thread.parse::<usize>().unwrap()];
        assert_eq!(n.parse(), Ok(*next));
        *next += 1;
    }
    next
}

#[test]
fn many_lines_keep_their_order() {
    assert_eq!(of_each_thread(&run("order")), [250; 8]);
}

/// On a Mac, both find room in a small pipe, and there is only enough for one of them.
#[test]
fn two_at_the_same_moment_dont_get_stuck() {
    run("two at once");
}

/// 1.3 MB for somebody who reads slowly, and not at all for three seconds.
#[test]
fn a_log_loses_nothing_as_long_as_somebody_reads() {
    assert_eq!(of_each_thread(&run("a log")), [1000; 8]);
}

#[test]
fn a_log_that_nobody_reads_waits_once() {
    run("a log is stuck");
}

/// On a Mac, that limit is only about processes.
#[cfg(target_os = "linux")]
#[test]
fn without_a_thread_it_is_said_all_the_same() {
    // SAFETY: it only asks.
    if unsafe { libc::geteuid() } == 0 {
        eprintln!("NOT TESTED: root always gets a thread");
        return;
    }
    assert_eq!(run("no thread"), "[litebucket] without a thread\n");
}

#[test]
fn other_places_than_a_pipe() {
    run("other places");
}
