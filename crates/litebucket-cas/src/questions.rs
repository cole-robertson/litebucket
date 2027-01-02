//! Questions that go out again beside each other. Only for what can be asked twice without harm, a download or a list, and only for somebody who waits.
//!
//! If a bucket says nothing, nobody can know whether it's silent or slow. In a silence, a question is lost, and only a new one gets through once the bucket
//! is back. If it's slow, the first one is the furthest. So none is given up because of time: the same question goes out once more beside it, and whichever
//! is answered first counts. How often that happens is only a matter of the price then, and never of the answer.
//!
//! An answer says how the bucket was when its request got there. So it only counts for whoever has asked for it, and one that nobody
//! waits for any longer is only a sign that the bucket is back.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::Relaxed, Ordering::SeqCst};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use reqwest::header::HeaderMap;
use reqwest::{Request, Version};

use crate::client::S3Error;
use crate::clients::Runtime;
use crate::fork::{MadeIn, PerProcess};

/// A question without a sign of life goes out once more after that. In our tests with a bucket that comes back only for 0.3 to 5 s at a time, half as many
/// questions missed it ten times as often.
const ONCE_MORE_AFTER: Duration = Duration::from_secs(2);
/// It's over once nothing has come for so long. That's how long the client waits for any other answer, so whatever it would hear, a question hears, too.
pub(crate) const NO_SIGN_FOR: Duration = Duration::from_secs(30);
/// As soon as so many are out in the whole process, besides the first one of each question, no question gets a third one: it has the first one, which is the
/// furthest if the bucket is slow, and the last one, which gets through if it was silent. Each has a connection.
const MANY_BESIDE: usize = 64;

/// A forked child begins with none.
fn beside() -> &'static AtomicUsize {
    static BESIDE: PerProcess<AtomicUsize> = PerProcess::new();
    BESIDE.get_or_init(Default::default)
}

/// Counts one of those, for as long as its request is under way. So it goes with that one, and doesn't wait for anybody to look.
struct Place(&'static AtomicUsize);

impl Place {
    /// And whether there was still room.
    fn take() -> (Self, bool) {
        let all = beside();
        (Self(all), all.fetch_add(1, SeqCst) < MANY_BESIDE)
    }
}

impl Drop for Place {
    fn drop(&mut self) {
        self.0.fetch_sub(1, SeqCst);
    }
}

/// Ends when it goes.
struct Asked {
    id: usize,
    since: Instant,
    has_begun: bool,
    task: tokio::task::JoinHandle<()>,
    made_in: MadeIn,
}

impl Drop for Asked {
    fn drop(&mut self) {
        // In a forked child, there's no thread that would end it, and it isn't the child's.
        if self.made_in.is_this_process() {
            self.task.abort();
        }
    }
}

pub(crate) struct Answer {
    pub(crate) version: Version,
    pub(crate) status: u16,
    pub(crate) headers: HeaderMap,
    pub(crate) body: Bytes,
}

enum Sign {
    /// After how long.
    Begun(usize, Duration),
    More,
    Done(Answer),
    /// The bucket has refused the connection, or it broke. `None`: the usual time for the beginning of an answer is over, or the connection is dead.
    Failed(usize, Option<reqwest::Error>),
}

/// They run on a thread of their own, which stays. A forked child gets a new one.
pub(crate) struct Questions {
    client: reqwest::Client,
    runtime: Runtime,
}

impl Questions {
    pub(crate) fn get(connect_timeout_ms: u64) -> Result<Arc<Self>, S3Error> {
        static ALL: PerProcess<Mutex<HashMap<u64, Arc<Questions>>>> = PerProcess::new();
        let mut all = ALL.get_or_init(Default::default).lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(there) = all.get(&connect_timeout_ms) {
            return Ok(Arc::clone(there));
        }
        let new = Arc::new(Self { client: crate::clients::builder(connect_timeout_ms).build()?, runtime: Runtime::new("litebucket-asks")? });
        all.insert(connect_timeout_ms, Arc::clone(&new));
        Ok(new)
    }
}

type Makes = Box<dyn FnMut(&reqwest::Client) -> Result<Request, S3Error> + Send>;

/// One question, with all that is out for it. They end with it, and nobody reads the rest of their answers.
pub(crate) struct Question {
    all: Arc<Questions>,
    /// Makes it anew each time, from what's there: whoever only looks for a sign has the database's lock, so that must not take any time.
    request: Makes,
    /// How long one of them waits for the beginning of its answer.
    usual: Duration,
    /// How long the bucket took for the beginning of its last answer, in ms.
    answers_in: Arc<AtomicU64>,
    tell: Sender<Sign>,
    said: Receiver<Sign>,
    /// Somebody waits for the answer. If not, its beginning is enough.
    is_awaited: Arc<AtomicBool>,
    asked: Vec<Asked>,
    id: usize,
    last_sign: Instant,
    /// When it goes out once more.
    next: Instant,
}

impl Question {
    pub(crate) fn new(all: Arc<Questions>, request: Makes, usual: Duration, answers_in: Arc<AtomicU64>) -> Self {
        let ((tell, said), now) = (channel(), Instant::now());
        Self { all, request, usual, answers_in, tell, said, is_awaited: Arc::new(AtomicBool::new(true)), asked: Vec::new(), id: 0, last_sign: now, next: now }
    }

    /// `quiet`: it's over if nothing has come for so long. `until`: not after that.
    pub(crate) fn wait(&mut self, quiet: Duration, until: Option<Instant>) -> Result<Answer, S3Error> {
        loop {
            let over = until.into_iter().chain([self.last_sign + quiet]).min().expect("one is there");
            if Instant::now() >= over {
                self.is_awaited.store(false, SeqCst);
                return Err(S3Error::TooSlow("no answer in time".into()));
            }
            self.goes_out_if_its_time()?;
            let Ok(sign) = self.said.recv_timeout(self.next.min(over).saturating_duration_since(Instant::now())) else { continue };
            match self.hears(sign) {
                Some(Heard::All(answer)) => return Ok(answer),
                Some(Heard::Error(e)) if self.asked.is_empty() => return Err(e),
                _ => {}
            }
        }
    }

    /// Nobody waits for its answer any more. But whatever comes says that the bucket is back. An error doesn't: it can be ours, for example too many open files.
    pub(crate) fn has_a_sign(&mut self) -> bool {
        while let Ok(sign) = self.said.try_recv() {
            if matches!(self.hears(sign), Some(Heard::Part | Heard::All(_))) {
                return true;
            }
        }
        let _ = self.goes_out_if_its_time();
        false
    }

    fn goes_out_if_its_time(&mut self) -> Result<(), S3Error> {
        let now = Instant::now();
        if now >= self.next {
            self.next = now + ONCE_MORE_AFTER;
            let mut place = None;
            if let Some(last) = self.asked.last() {
                // Without room, the last one makes way, but only once it has had nearly as much time as all before it: 2, 4, 6 and 10 s. The bucket can be
                // slow after a silence.
                let had_its_time = (now - last.since) * 5 / 2 >= now - self.last_sign;
                let (one, had_room) = Place::take();
                place = Some(one);
                if !had_room && self.asked.len() > 1 {
                    if !had_its_time {
                        return Ok(());
                    }
                    self.asked.pop();
                }
            }
            self.id += 1;
            let request = (self.request)(&self.all.client)?;
            let asks = one(self.all.client.clone(), request, self.usual, self.id, self.tell.clone(), Arc::clone(&self.is_awaited));
            let task = self.all.runtime.spawn(async move {
                let _place = place;
                asks.await;
            });
            self.asked.push(Asked { id: self.id, since: now, has_begun: false, task, made_in: MadeIn::this_process() });
        }
        Ok(())
    }

    /// `None`: that was no sign of the bucket.
    fn hears(&mut self, sign: Sign) -> Option<Heard> {
        let now = Instant::now();
        match sign {
            // The others would only take a part of the line from it. If it stops in the middle, the question goes out again.
            Sign::Begun(id, after) => {
                self.answers_in.store(after.as_millis() as u64, Relaxed);
                if let Some(it) = self.asked.iter_mut().find(|one| one.id == id) {
                    it.has_begun = true;
                    self.asked.retain(|one| one.has_begun);
                }
            }
            Sign::More => {}
            Sign::Done(answer) => return Some(Heard::All(answer)),
            Sign::Failed(id, why) => {
                self.asked.retain(|one| one.id != id);
                if why.is_none() && self.asked.is_empty() {
                    self.next = now; // each request can have less time than there is between two of them
                }
                return why.map(|e| Heard::Error(e.into()));
            }
        }
        (self.last_sign, self.next) = (now, now + ONCE_MORE_AFTER);
        Some(Heard::Part)
    }
}

enum Heard {
    Part,
    All(Answer),
    /// The others may still get through.
    Error(S3Error),
}

async fn one(client: reqwest::Client, request: Request, usual: Duration, id: usize, tell: Sender<Sign>, is_awaited: Arc<AtomicBool>) {
    let began = Instant::now();
    let sign = match tokio::time::timeout(usual, client.execute(request)).await {
        Err(_) => Sign::Failed(id, None),
        // The client has given its connection up, because nothing comes back there. That's no answer of the bucket either.
        Ok(Err(e)) if e.is_timeout() => Sign::Failed(id, None),
        Ok(Err(e)) => Sign::Failed(id, Some(e)),
        Ok(Ok(mut answer)) => {
            let _ = tell.send(Sign::Begun(id, began.elapsed()));
            let mut body = BytesMut::new();
            loop {
                if !is_awaited.load(SeqCst) {
                    return; // the rest would only lie there until somebody looks
                }
                match answer.chunk().await {
                    Ok(Some(part)) => {
                        body.extend_from_slice(&part);
                        let _ = tell.send(Sign::More);
                    }
                    Ok(None) => {
                        let (version, status) = (answer.version(), answer.status().as_u16());
                        break Sign::Done(Answer { version, status, headers: std::mem::take(answer.headers_mut()), body: body.freeze() });
                    }
                    Err(e) => break Sign::Failed(id, Some(e)),
                }
            }
        }
    };
    let _ = tell.send(sign);
}
