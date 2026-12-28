//! `/metrics`, `/healthz` and `/ready` for the replicator of the packages. They answer what `litebucket replicate --metrics-addr` answers.
//!
//! Unlike there, the port is open from the start. A new container waits for the lock of the old one, and Kamal ends the old one only when the
//! new one is healthy. So `/healthz` says yes meanwhile, and `/ready` no.

use std::io::{ErrorKind, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use litebucket_vfs::ReplicatePoolStatus;

pub(crate) struct Endpoints {
    pub addr: String,
    pub max_lag_secs: u64,
    /// `/metrics` has the names of all databases, and so of the customers.
    pub token: Option<String>,
    pub status: Arc<Mutex<ReplicatePoolStatus>>,
    /// Why there is no backup yet. A new replicator can wait for the old one for hours, if nobody ends that.
    pub waits_for: Arc<Mutex<Option<String>>>,
    /// The replicator ends, or has ended.
    pub is_draining: Arc<AtomicBool>,
}

impl Endpoints {
    /// The backup goes on if the port is taken: without this, nobody hears of it either, and a deploy on the host's network has it only once the
    /// old container is gone.
    pub fn start(self) -> std::io::Result<()> {
        std::thread::Builder::new().name("litebucket-endpoints".into()).spawn(move || self.serve()).map(drop)
    }

    fn serve(self) {
        // Somebody may have written `http://name:password@host:port`.
        let addr = self.addr.rsplit('@').next().unwrap_or_default();
        let say = |what: String| litebucket_vfs::vfs::say_on_stderr(&format!("{addr}: {what}"), Instant::now() + Duration::from_secs(1));
        let mut said: Option<Instant> = None;
        let port = loop {
            match TcpListener::bind(&*self.addr) {
                Ok(port) => break port,
                Err(e) if said.is_none_or(|at| at.elapsed() >= Duration::from_secs(3600)) => {
                    let why = if e.kind() == ErrorKind::InvalidInput { "an address looks like 127.0.0.1:9100".into() } else { e.to_string() };
                    say(format!("nobody can ask for /metrics and /ready there: {why}. The backup goes on, and this is tried again every second"));
                    said = Some(Instant::now());
                }
                Err(_) => {}
            }
            std::thread::sleep(Duration::from_secs(1));
        };
        if said.is_some() {
            say("/metrics and /ready can be asked now".into());
        }
        loop {
            match port.accept() {
                // One after the other: nobody gets more than a second, and the status is there at once.
                Ok((client, _)) => drop(self.answer(client)),
                Err(_) => std::thread::sleep(Duration::from_millis(100)),
            }
        }
    }

    fn answer(&self, mut client: TcpStream) -> std::io::Result<()> {
        let until = Instant::now() + Duration::from_secs(1);
        let mut request = Vec::new();
        while !request.windows(4).any(|end| end == b"\r\n\r\n") && request.len() < 1 << 16 {
            client.set_read_timeout(Some(until.saturating_duration_since(Instant::now()).max(Duration::from_millis(1))))?;
            let mut part = [0; 4096];
            match client.read(&mut part)? {
                0 => return Ok(()),
                n => request.extend_from_slice(&part[..n]),
            }
            if Instant::now() >= until {
                return Ok(());
            }
        }
        let request = String::from_utf8_lossy(&request);
        let (first, headers) = request.split_once("\r\n").unwrap_or_default();
        let mut words = first.split(' ');
        let (method, path) = (words.next().unwrap_or_default(), words.next().unwrap_or_default());
        let path = path.split('?').next().unwrap_or_default();
        let text = |code, text: &str| (code, "text/plain; charset=utf-8", text.to_string());
        let (code, kind, body) = if !["GET", "HEAD"].contains(&method) {
            text(405, "")
        } else if path == "/metrics" && !self.may_read(headers) {
            text(401, "unauthorized\n")
        } else {
            let is_draining = self.is_draining.load(Ordering::Acquire);
            let waits_for = self.waits_for.lock().unwrap_or_else(|e| e.into_inner()).clone().filter(|_| path == "/ready" && !is_draining);
            let status = self.status.lock().unwrap_or_else(|e| e.into_inner()).clone();
            let answer = status.answer(path, self.max_lag_secs, is_draining).unwrap_or_else(|| text(404, ""));
            waits_for.map_or(answer, |why| text(503, &format!("{why}\n")))
        };
        let (length, body) = (body.len(), if method == "HEAD" { "" } else { &body });
        client.set_write_timeout(Some(Duration::from_secs(1)))?;
        client.write_all(format!("HTTP/1.1 {code} \r\ncontent-type: {kind}\r\ncontent-length: {length}\r\nconnection: close\r\n\r\n{body}").as_bytes())
    }

    fn may_read(&self, headers: &str) -> bool {
        let Some(token) = &self.token else { return true };
        let given = headers.lines().filter_map(|line| line.split_once(':')).find(|(name, _)| name.trim().eq_ignore_ascii_case("authorization"));
        let given = given.and_then(|(_, given)| given.trim().strip_prefix("Bearer ")).unwrap_or_default().trim();
        // Every byte is compared, so the time doesn't tell how many were right.
        given.len() == token.len() && given.bytes().zip(token.bytes()).fold(0, |other, (a, b)| other | (a ^ b)) == 0
    }
}
