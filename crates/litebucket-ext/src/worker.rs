//! Everything that opens the app's databases runs in a process of its own.
//!
//! The app brings its own copy of SQLite. SQLite's locks belong to the process, not to the copy: if
//! this library opened the same database in the app's process, closing it again would drop the app's
//! locks, and neither copy would see the other's. Another process could then overwrite the app's
//! commits or delete its WAL. See "Multiple copies of SQLite linked into the same application" in
//! <https://www.sqlite.org/howtocorrupt.html>.
//!
//! So the library starts `litebucket-worker`, a small program that lies next to it. That loads the
//! library again and calls [`litebucket_worker_main`]. Both sides talk in lines: a request in JSON,
//! then for a replicator `status` and `stop`. Each gets one line of JSON back.

use std::collections::BTreeMap;
use std::ffi::{CStr, CString, OsStr, c_char, c_int};
use std::io::{BufRead, BufReader, Write};
use std::os::fd::AsFd;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::mpsc::{Receiver, RecvTimeoutError, channel};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use litebucket_cas::fork::PerProcess;
use litebucket_cas::stderr::say_soon;
use litebucket_vfs::OverlayOptions;
use serde_json::{Value, json};

/// An answer can be this long. It is only written to as far as it is needed.
const MAX_ANSWER: usize = 64 * 1024 * 1024;

/// A worker that is alive answers `status` at once, also during an upload.
const STATUS_LIMIT: Duration = Duration::from_secs(10);

struct Worker {
    input: ChildStdin,
    answers: Receiver<String>,
    /// It still owes the answer to a `status` that nobody waited for any longer.
    late: bool,
}

impl Worker {
    /// Starts a worker with this request, and returns its first answer.
    fn start(request: &Value) -> Result<(Self, Child, Value), String> {
        let library = this_library()?;
        let program = std::env::var_os("LITEBUCKET_WORKER_PATH")
            .map_or_else(|| library.with_file_name("litebucket-worker"), PathBuf::from);
        let spawn = || {
            let mut command = Command::new(&program);
            // Node closes its stderr for every program that it doesn't start itself.
            if let Ok(stderr) = std::io::stderr().as_fd().try_clone_to_owned() {
                command.stderr(stderr);
            }
            command.arg(&library).stdin(Stdio::piped()).stdout(Stdio::piped()).spawn()
        };
        let mut process = spawn()
            .or_else(|e| {
                // Some installers drop the mode.
                let executable = std::fs::Permissions::from_mode(0o755);
                if e.kind() != std::io::ErrorKind::PermissionDenied
                    || std::fs::set_permissions(&program, executable).is_err()
                {
                    return Err(e);
                }
                spawn()
            })
            .map_err(|e| {
                format!(
                    "cannot start {}: {e}. LiteBucket does not open your database inside your app's \
                     process, because that would drop SQLite's locks there. Run \
                     `litebucket replicate`, or the `litebucket` command for branches, instead",
                    program.display()
                )
            })?;
        let input = process.stdin.take().ok_or("no pipe to litebucket-worker")?;
        let output = BufReader::new(process.stdout.take().ok_or("no pipe from litebucket-worker")?);
        let (sender, answers) = channel();
        let read = move || output.lines().map_while(Result::ok).try_for_each(|line| sender.send(line));
        std::thread::Builder::new().spawn(read).map_err(|e| e.to_string())?;
        let mut worker = Self { input, answers, late: false };
        if let Some(answer) = worker.ask(&request.to_string()) {
            return Ok((worker, process, answer));
        }
        drop(worker);
        Err(format!("litebucket-worker {}", how_it_ended(&mut process)))
    }

    /// `None` if the worker is gone.
    fn ask(&mut self, line: &str) -> Option<Value> {
        writeln!(self.input, "{line}").ok()?;
        if self.late {
            self.answers.recv().ok()?;
        }
        serde_json::from_str(&self.answers.recv().ok()?).ok()
    }

    /// `Timeout` if the worker does not answer. The next call then only looks for that answer.
    fn status(&mut self) -> Result<Value, RecvTimeoutError> {
        let limit = if self.late { Duration::ZERO } else { STATUS_LIMIT };
        if !self.late {
            writeln!(self.input, "status").map_err(|_| RecvTimeoutError::Disconnected)?;
        }
        let answer = self.answers.recv_timeout(limit);
        self.late = answer == Err(RecvTimeoutError::Timeout);
        serde_json::from_str(&answer?).map_err(|_| RecvTimeoutError::Disconnected)
    }
}

fn how_it_ended(process: &mut Child) -> String {
    process.wait().map_or_else(|e| format!("ended: {e}"), |status| format!("ended: {status}"))
}

/// The file this code was loaded from.
fn this_library() -> Result<PathBuf, String> {
    // SAFETY: `dladdr` fills `info` for an address in a loaded library, and names live as long as it.
    unsafe {
        let mut info: libc::Dl_info = std::mem::zeroed();
        let here = litebucket_worker_main as *const () as *const libc::c_void;
        if libc::dladdr(here, &mut info) == 0 || info.dli_fname.is_null() {
            return Err("cannot find the file of the LiteBucket library".into());
        }
        let name = OsStr::from_bytes(CStr::from_ptr(info.dli_fname).to_bytes());
        std::path::absolute(name).map_err(|e| e.to_string())
    }
}

struct Replicator {
    worker: Worker,
    /// To start it again.
    request: Value,
    /// As of the last answer, over all workers so far.
    status: Value,
    /// What the workers before this one had counted.
    counted: Value,
    deaths: u64,
    stopped: bool,
}

/// Each has a lock of its own, so that none waits for the worker of another.
type Replicators = BTreeMap<i64, Arc<Mutex<Replicator>>>;

/// Empty in a forked child: the replicators are the parent's, and so are the pipes to them.
static REPLICATORS: PerProcess<Mutex<Replicators>> = PerProcess::new();

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|e| e.into_inner())
}

fn replicators() -> MutexGuard<'static, Replicators> {
    lock(REPLICATORS.get_or_init(Mutex::default))
}

const COUNTERS: [&str; 5] =
    ["total_syncs", "total_checkpoints", "total_compactions", "total_errors", "total_full_syncs"];

impl Replicator {
    fn heard(&mut self, mut status: Value) {
        for name in COUNTERS {
            let sum = status[name].as_u64().unwrap_or(0) + self.counted[name].as_u64().unwrap_or(0);
            status[name] = sum.into();
        }
        // The new one counts its databases after its first pass. If that one was good, nothing is wrong any more.
        if status["last_error"].is_null() && self.deaths > 0 && status["active_databases"] == 0 {
            status["last_error"] = "litebucket-worker died and was started again".into();
        }
        status["worker_restarts"] = self.deaths.into();
        self.status = status;
    }
}

fn start_replicating(request: &Value) -> Result<(Worker, Child, Value), String> {
    let (worker, mut process, mut answer) = Worker::start(request)?;
    if let Some(e) = answer["error"].as_str() {
        let _ = process.wait();
        return Err(e.to_owned());
    }
    Ok((worker, process, answer["status"].take()))
}

pub(crate) fn start_replicator(config: &str) -> Result<i64, String> {
    static NEXT: AtomicI64 = AtomicI64::new(1);
    let config: Value =
        serde_json::from_str(config).map_err(|e| format!("invalid replicate config JSON: {e}"))?;
    let request = json!({ "replicate": config, "app": std::process::id() });
    let (worker, process, status) = start_replicating(&request)?;
    let id = NEXT.fetch_add(1, Ordering::Relaxed);
    let (counted, deaths, stopped) = (Value::Null, 0, false);
    let mut replicator =
        Replicator { worker, request, status: Value::Null, counted, deaths, stopped };
    replicator.heard(status);
    let replicator = Arc::new(Mutex::new(replicator));
    replicators().insert(id, Arc::clone(&replicator));
    if let Err(e) = std::thread::Builder::new().spawn(move || keep_alive(&replicator, process)) {
        // Nobody would start it again. Without its pipe, the worker ends.
        replicators().remove(&id);
        return Err(format!("the system gives no thread for the replicator: {e}"));
    }
    Ok(id)
}

/// Starts the worker again if it dies. The app may never ask, and would have no backup from then on.
fn keep_alive(replicator: &Mutex<Replicator>, mut process: Child) {
    const LONGEST_PAUSE: Duration = Duration::from_secs(60);
    let mut pause = Duration::from_millis(500);
    loop {
        let started = Instant::now();
        let ended = how_it_ended(&mut process);
        if started.elapsed() > LONGEST_PAUSE {
            pause = Duration::from_millis(500);
        }
        {
            let mut replicator = lock(replicator);
            if replicator.stopped {
                return;
            }
            replicator.deaths += 1;
            let errors = replicator.status["total_errors"].as_u64().unwrap_or(0) + 1;
            replicator.status["total_errors"] = errors.into();
            replicator.counted = replicator.status.clone();
        }
        say_soon(&format!("litebucket-worker {ended}. Starting it again"));
        process = loop {
            std::thread::sleep(pause);
            pause = (pause * 2).min(LONGEST_PAUSE);
            let mut replicator = lock(replicator);
            if replicator.stopped {
                return;
            }
            match start_replicating(&replicator.request) {
                Ok((worker, process, status)) => {
                    replicator.worker = worker;
                    replicator.heard(status);
                    break process;
                }
                Err(e) => _ = say_soon(&format!("NOTHING IS BACKED UP: {e}")),
            }
        };
    }
}

pub(crate) fn replicator_status(id: i64) -> Option<String> {
    let replicator = Arc::clone(replicators().get(&id)?);
    let mut replicator = lock(&replicator);
    if !replicator.stopped {
        match replicator.worker.status() {
            Ok(status) => replicator.heard(status),
            Err(RecvTimeoutError::Timeout) => {
                replicator.status["last_error"] = "litebucket-worker does not answer".into();
            }
            Err(RecvTimeoutError::Disconnected) => {
                replicator.status["running"] = false.into();
                replicator.status["last_error"] =
                    "litebucket-worker died and is being started again".into();
            }
        }
    }
    Some(replicator.status.to_string())
}

/// Stops a replicator after its last upload, and returns its final status.
pub(crate) fn stop_replicator(id: i64) -> Option<String> {
    let replicator = replicators().remove(&id)?;
    let mut replicator = lock(&replicator);
    replicator.stopped = true;
    let last = replicator.worker.ask("stop").map(Ok).unwrap_or_else(|| {
        // It has just died. The app's last commits still have to be uploaded.
        let (mut worker, mut process, _) = start_replicating(&replicator.request)?;
        let last = worker.ask("stop");
        let ended = how_it_ended(&mut process);
        last.ok_or_else(|| format!("litebucket-worker {ended}"))
    });
    match last {
        Ok(status) => replicator.heard(status),
        Err(e) => {
            let errors = replicator.status["total_errors"].as_u64().unwrap_or(0) + 1;
            let status = &mut replicator.status;
            (status["running"], status["finished"]) = (false.into(), true.into());
            (status["total_errors"], status["last_error"]) = (errors.into(), e.into());
        }
    }
    Some(replicator.status.to_string())
}

fn run(local_op: &Value) -> Result<Value, String> {
    let (_worker, mut process, answer) = Worker::start(&json!({ "local_op": local_op }))?;
    let _ = process.wait();
    Ok(answer)
}

pub(crate) fn local_op(request: &str) -> Result<String, String> {
    let request = serde_json::from_str(request).map_err(|e| format!("invalid JSON: {e}"))?;
    Ok(run(&request)?.to_string())
}

pub(crate) fn create_overlay(path: &Path, o: &OverlayOptions) -> Result<(), String> {
    let answer = run(&json!({
        "op": "overlay_create", "db_path": path, "source": o.source, "at": o.at, "txid": o.txid,
    }))?;
    match answer["error"].as_str() {
        Some(e) => Err(e.into()),
        None => Ok(()),
    }
}

/// Runs in the worker, until its app stops it or is gone.
///
/// # Safety
/// Call it once, from the main thread of a process that does nothing else.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn litebucket_worker_main() -> c_int {
    litebucket_vfs::malloc::keep_little();
    litebucket_vfs::open_files::allow_many_open_files();
    let mut request = String::new();
    let _ = std::io::stdin().read_line(&mut request);
    let request: Value = serde_json::from_str(&request).unwrap_or_default();
    let c_string = |v: &Value| CString::new(v.to_string()).unwrap_or_default();

    if !request["local_op"].is_null() {
        litebucket_vfs::let_checks_map_files();
        let op = c_string(&request["local_op"]);
        // SAFETY: `op` is a C string, and `answer` passes a buffer of the size it says.
        say(&answer(|buf, cap| unsafe { crate::local_op_here(op.as_ptr(), buf, cap) }));
        return 0;
    }

    // Ctrl-C and many service managers signal the whole group. The app decides when we stop, and we
    // still have its last commits to upload after that. The same if it dies without reading our answer.
    // SAFETY: ignoring a signal installs no handler.
    unsafe {
        libc::signal(libc::SIGPIPE, libc::SIG_IGN);
        libc::signal(libc::SIGINT, libc::SIG_IGN);
        libc::signal(libc::SIGTERM, libc::SIG_IGN);
    }
    let config = c_string(&request["replicate"]);
    let mut id = 0;
    // SAFETY: as above.
    let error = answer(|buf, cap| unsafe {
        id = crate::replicate_start_here(config.as_ptr(), buf, cap);
        0
    });
    if id <= 0 {
        say(&json!({ "error": error }).to_string());
        return 1;
    }
    // SAFETY: as above.
    let status = || answer(|buf, cap| unsafe { crate::replicate_status_here(id, buf, cap) });
    say(&format!("{{\"status\":{}}}", status()));

    let (sender, asked) = channel();
    std::thread::spawn(move || {
        std::io::stdin().lines().map_while(Result::ok).try_for_each(|line| sender.send(line))
    });
    loop {
        match asked.recv_timeout(Duration::from_millis(200)) {
            Ok(line) if line == "status" => say(&status()),
            // Told to stop, or the app closed the pipe.
            Ok(_) | Err(RecvTimeoutError::Disconnected) => break,
            // A child that the app forked can keep the pipe open after the app is gone.
            // SAFETY: `getppid` cannot fail.
            Err(RecvTimeoutError::Timeout) => {
                if unsafe { libc::getppid() } as u64 != request["app"].as_u64().unwrap_or(0) {
                    break;
                }
            }
        }
    }
    // SAFETY: as above.
    say(&answer(|buf, cap| unsafe { crate::replicate_stop_here(id, buf, cap) }));
    0
}

/// The app may be gone, so nobody has to hear it.
fn say(line: &str) {
    let mut out = std::io::stdout().lock();
    let _ = writeln!(out, "{line}").and_then(|()| out.flush());
}

fn answer(call: impl FnOnce(*mut c_char, usize) -> isize) -> String {
    let mut buf = vec![0u8; MAX_ANSWER];
    call(buf.as_mut_ptr().cast(), buf.len());
    let end = buf.iter().position(|&b| b == 0).unwrap_or(0);
    String::from_utf8_lossy(&buf[..end]).into_owned()
}
