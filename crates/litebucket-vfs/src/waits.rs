//! In batched mode, an app hears OK before its commit is in the bucket. If nothing gets in there for a while, somebody has to hear it: whoever
//! kills the process then loses those commits. So stderr says it once for all databases of the process, and once more when they're saved.
use super::*;

/// Nothing changes by itself in between.
const SAYS_IT_AGAIN_AFTER: Duration = Duration::from_secs(300);
/// After such a gap between two looks, the whole process stood still, and its uploads did, too.
const STOOD_STILL: Duration = Duration::from_secs(5);
/// Once one has waited for long enough, the line counts all that wait for longer than a healthy bucket takes.
const COUNTS_AFTER: Duration = Duration::from_secs(1);

/// One look at all databases of the process.
#[derive(Default)]
pub(super) struct Look {
    /// Since when the oldest commit waits, however short that is.
    oldest: Option<Instant>,
    stuck: Vec<Stuck>,
    /// One was locked. Nobody waits for that.
    pub(super) missed_one: bool,
}

/// A database whose commits said OK, and nothing has got into the bucket `since`.
struct Stuck {
    db: String,
    commits: u64,
    since: Instant,
    why: String,
}

/// What stderr has said: when, and in which databases commits waited. With the losses that each had had by then.
struct Said {
    at: Instant,
    dbs: BTreeMap<String, u64>,
}

struct Waits {
    said: Option<Said>,
    looked_at: Instant,
    runs_since: Instant,
}

impl Waits {
    fn from(now: Instant) -> Self {
        Waits { said: None, looked_at: now, runs_since: now }
    }
}

impl Look {
    pub(super) fn at(&mut self, db: &DbInner) {
        // Without a background uploader, it's up to the app when they are uploaded.
        let Some(since) = db.waits_since().filter(|_| db.flush_interval_ms > 0) else { return };
        self.oldest = Some(self.oldest.map_or(since, |oldest| oldest.min(since)));
        let Some(none) = &db.no_upload else { return };
        let since = none.since.max(since);
        if since.elapsed() < COUNTS_AFTER {
            return;
        }
        let why = none.failed.clone().unwrap_or_else(|| match db.flushing_pages.len() * db.page_size {
            0 => "The bucket hasn't answered yet".into(),
            bytes => format!("An upload of {} KB is under way, and has no answer yet", bytes.div_ceil(1024)),
        });
        self.stuck.push(Stuck { db: db.prefix.trim_matches('/').into(), commits: db.commits_that_wait(), since, why });
    }

    /// Whoever looks also renews the leases, so nothing here waits for stderr. What has no room there is said after the next look.
    pub(super) fn says(mut self) {
        static WAITS: PerProcess<Mutex<Waits>> = PerProcess::new();
        let now = Instant::now();
        if is_draining() {
            self.stuck.clear(); // At its end, the process has a line for each database.
        }
        self.tells(&mut WAITS.get_or_init(|| Mutex::new(Waits::from(now))).lock(), now, |line| say_on_stderr(line, now));
    }

    fn tells(mut self, waits: &mut Waits, now: Instant, say: impl Fn(&str) -> bool) {
        if now - std::mem::replace(&mut waits.looked_at, now) >= STOOD_STILL {
            waits.runs_since = now;
        }
        // Those that it was about are gone. Newer ones have a time of their own.
        if let Some(said) = waits.said.as_ref().filter(|said| !self.missed_one && self.oldest.is_none_or(|oldest| oldest > said.at)) {
            if what_became_of(&said.dbs).is_none_or(|line| say(&line)) {
                waits.said = None;
            }
            return;
        }
        self.stuck.sort_by_key(|stuck| stuck.since);
        let Some(longest) = self.stuck.first().filter(|longest| now - longest.since >= OK_WITHOUT_UPLOADS) else { return };
        // One that was locked just now belongs into the line, too. But it can be locked for long.
        let is_sure = !self.missed_one || now - longest.since >= OK_WITHOUT_UPLOADS + Duration::from_secs(1);
        let is_due = waits.said.as_ref().is_none_or(|said| now - said.at >= SAYS_IT_AGAIN_AFTER);
        if is_sure && is_due && now - waits.runs_since >= OK_WITHOUT_UPLOADS && say(&self.line(longest, now)) {
            let said = waits.said.get_or_insert_with(|| Said { at: now, dbs: BTreeMap::new() });
            said.at = now;
            for Stuck { db, .. } in self.stuck {
                let losses = lost_commits_for_prefix(&db);
                said.dbs.entry(db).or_insert(losses);
            }
        }
    }

    fn line(&self, longest: &Stuck, now: Instant) -> String {
        format!(
            "{}, the oldest for {} s: {}. {}. LiteBucket goes on trying. If this process is killed before they are saved, they are lost.",
            not_saved_yet(self.stuck.iter().map(|stuck| stuck.commits).sum()),
            (now - longest.since).as_secs(),
            a_few(self.stuck.iter().map(|stuck| format!("{} ({})", shown(&stuck.db), stuck.commits))),
            longest.why
        )
    }
}

/// Whoever has lost commits has got a line of its own about that, before this one.
fn what_became_of(dbs: &BTreeMap<String, u64>) -> Option<String> {
    let (saved, lost): (Vec<_>, Vec<_>) = dbs.iter().partition(|(db, losses)| lost_commits_for_prefix(db) == **losses);
    let names = |dbs: &[(&String, &u64)]| a_few(dbs.iter().map(|(db, _)| shown(db)));
    match (saved.is_empty(), lost.is_empty()) {
        (true, _) => None,
        (_, true) => Some(format!("all commits that waited are saved now: {}", names(&saved))),
        _ => Some(format!("the commits that waited are saved now in {}, but NOT in {}: some of those are lost", names(&saved), names(&lost))),
    }
}

pub(super) fn not_saved_yet(commits: u64) -> String {
    if commits == 1 { "1 commit that said OK isn't saved yet".into() } else { format!("{commits} commits that said OK aren't saved yet") }
}

fn shown(db: &str) -> String {
    crate::ops::in_quotes(&in_short(db))
}

/// So few that the line always has room in a pipe that takes one at all.
fn a_few(names: impl ExactSizeIterator<Item = String>) -> String {
    let more = names.len().saturating_sub(3);
    let some = names.take(3).collect::<Vec<_>>().join(", ");
    if more > 0 { format!("{some} and {more} more") } else { some }
}

/// Never the bucket's whole answer: if the key is wrong, S3's has the key's id in it, and the text that was to be signed.
pub(super) fn in_a_few_words(error: &VfsError) -> String {
    match error {
        VfsError::S3(S3Error::Status { status, body, .. }) => {
            let code = body.split_once("<Code>").and_then(|(_, rest)| rest.split_once("</Code>")).map(|(code, _)| code.trim());
            let code = code.filter(|code| code.len() <= 64 && code.bytes().all(|b| b.is_ascii_alphanumeric())).unwrap_or_default();
            format!("The bucket said no: {status} {code}").trim_end().into()
        }
        VfsError::S3(S3Error::NotFound(_)) => "The bucket said no: 404".into(),
        VfsError::S3(S3Error::Http(e)) if e.is_connect() && !e.is_timeout() => "The bucket can't be reached".into(),
        VfsError::S3(S3Error::Http(_) | S3Error::TooSlow(_)) => "The bucket didn't answer".into(),
        _ => "An upload has failed".into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn secs(secs: u64) -> Duration {
        Duration::from_secs(secs)
    }

    /// Databases with one commit each that has been waiting since then.
    fn look(dbs: &[(&str, Instant)], now: Instant) -> Look {
        let stuck = dbs.iter().filter(|(_, since)| now - *since >= COUNTS_AFTER);
        let stuck = stuck.map(|(db, since)| Stuck { db: db.to_string(), commits: 1, since: *since, why: "Why".into() }).collect();
        Look { oldest: dbs.iter().map(|(_, since)| *since).min(), stuck, missed_one: false }
    }

    /// What it says if it looks every second, from then until then.
    fn says(waits: &mut Waits, began: Instant, seconds: std::ops::Range<u64>, dbs: &[(&str, Instant)], room: bool) -> Vec<String> {
        let lines = std::cell::RefCell::new(Vec::new());
        for second in seconds {
            let now = began + secs(second);
            look(dbs, now).tells(waits, now, |line| {
                if room {
                    lines.borrow_mut().push(format!("{second}: {line}"));
                }
                room
            });
        }
        lines.into_inner()
    }

    fn line(second: u64, what: &str, age: u64, dbs: &str) -> String {
        format!(
            "{second}: {what} saved yet, the oldest for {age} s: {dbs}. Why. LiteBucket goes on trying. If this process is killed before they \
             are saved, they are lost."
        )
    }

    #[test]
    fn says_it_after_ten_seconds_then_every_five_minutes_and_once_they_are_saved() {
        let began = Instant::now();
        let mut waits = Waits::from(began);
        let (one, two) = (("one", began), ("two", began + secs(5)));
        let first = line(10, "2 commits that said OK aren't", 10, "'one' (1), 'two' (1)");
        assert_eq!(says(&mut waits, began, 1..310, &[one, two], true), [first]);
        let again = line(310, "2 commits that said OK aren't", 310, "'one' (1), 'two' (1)");
        assert_eq!(says(&mut waits, began, 310..320, &[one, two], true), [again]);
        // One is saved, and another has only just begun to wait. That's not all of them.
        assert_eq!(says(&mut waits, began, 320..325, &[two, ("new", began + secs(319))], true), [""; 0]);
        assert_eq!(says(&mut waits, began, 325..327, &[("new", began + secs(319))], true), ["325: all commits that waited are saved now: 'one', 'two'"]);
        // A fault of its own.
        let new = line(329, "1 commit that said OK isn't", 10, "'new' (1)");
        assert_eq!(says(&mut waits, began, 327..340, &[("new", began + secs(319))], true), [new]);
    }

    #[test]
    fn a_line_that_had_no_room_comes_later() {
        let began = Instant::now();
        let mut waits = Waits::from(began);
        assert_eq!(says(&mut waits, began, 1..20, &[("one", began)], false), [""; 0]);
        assert_eq!(says(&mut waits, began, 20..30, &[("one", began)], true), [line(20, "1 commit that said OK isn't", 20, "'one' (1)")]);
        assert_eq!(says(&mut waits, began, 30..40, &[], false), [""; 0]);
        assert_eq!(says(&mut waits, began, 40..50, &[], true), ["40: all commits that waited are saved now: 'one'"]);
    }

    /// `docker pause`, for example. Its uploads get their turn first.
    #[test]
    fn a_process_that_stood_still_gets_ten_seconds() {
        let began = Instant::now();
        let mut waits = Waits::from(began);
        assert_eq!(says(&mut waits, began, 1..5, &[("one", began)], true), [""; 0]);
        assert_eq!(says(&mut waits, began, 60..75, &[("one", began)], true), [line(70, "1 commit that said OK isn't", 70, "'one' (1)")]);
    }

    /// The one that is locked can be one of those that wait.
    #[test]
    fn a_locked_database_is_not_taken_for_a_saved_one() {
        let (began, lines) = (Instant::now(), std::cell::RefCell::new(Vec::new()));
        let (mut waits, one) = (Waits::from(began), [("one", began)]);
        for (second, dbs, missed_one) in [(4, &one[..], false), (8, &one, false), (10, &one, true), (11, &one, true), (12, &[], true), (13, &[], false)] {
            let now = began + secs(second);
            Look { missed_one, ..look(dbs, now) }.tells(&mut waits, now, |line| {
                lines.borrow_mut().push(format!("{second}: {}", &line[..11]));
                true
            });
        }
        assert_eq!(lines.into_inner(), ["11: 1 commit th", "13: all commits"]);
    }

    #[test]
    fn names_only_a_few_and_never_breaks_the_line() {
        let began = Instant::now();
        let names: Vec<_> = (0..500).map(|i| format!("customer {i}\n")).collect();
        let dbs: Vec<_> = names.iter().map(|name| (name.as_str(), began)).collect();
        let mut waits = Waits::from(began);
        let some = "'customer 0 ' (1), 'customer 1 ' (1), 'customer 2 ' (1) and 497 more";
        assert_eq!(says(&mut waits, began, 1..12, &dbs, true), [line(10, "500 commits that said OK aren't", 10, some)]);
        let saved = "12: all commits that waited are saved now: 'customer 0 ', 'customer 1 ', 'customer 10 ' and 497 more";
        assert_eq!(says(&mut waits, began, 12..14, &[], true), [saved]);
        // A pipe that takes a line at all has room for 4,096 bytes.
        let long: Vec<_> = (0..500).map(|i| "\u{1F4BE}".repeat(1_000) + &i.to_string()).collect();
        let long: Vec<_> = long.iter().map(|name| (name.as_str(), began)).collect();
        let line = &says(&mut Waits::from(began), began, 1..12, &long, true)[0];
        assert!(line.len() < 4_000, "{}", line.len());
    }

    #[test]
    fn the_reason_is_a_number_and_a_short_code() {
        let no = |status, body: &str| in_a_few_words(&VfsError::S3(S3Error::Status { status, key: "app/ltx/1.ltx".into(), body: body.into() }));
        let wrong_key = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>InvalidAccessKeyId</Code><Message>The AWS Access Key Id you \
                         provided does not exist in our records.</Message><AWSAccessKeyId>AKIAMADEUP</AWSAccessKeyId></Error>";
        let wrong_secret = "<Error><Code>SignatureDoesNotMatch</Code><AWSAccessKeyId>AKIAMADEUP</AWSAccessKeyId><StringToSign>AWS4-HMAC-SHA256\n\
                            20261229</StringToSign><SignatureProvided>abc</SignatureProvided></Error>";
        for (status, body, says) in [
            (403, wrong_key, "The bucket said no: 403 InvalidAccessKeyId"),
            (403, wrong_secret, "The bucket said no: 403 SignatureDoesNotMatch"),
            (403, "<Error><Code> ExpiredToken\n</Code></Error>", "The bucket said no: 403 ExpiredToken"),
            (503, "", "The bucket said no: 503"),
            (502, "<html>a proxy, key AKIAMADEUP</html>", "The bucket said no: 502"),
            (400, "<Code>key AKIAMADEUP</Code>", "The bucket said no: 400"),
            (400, "<Code>AKIAMADEUP", "The bucket said no: 400"),
        ] {
            assert_eq!(no(status, body), says);
        }
        assert_eq!(no(500, &format!("<Code>{}</Code>", "a".repeat(65))), "The bucket said no: 500");
        assert_eq!(in_a_few_words(&VfsError::S3(S3Error::TooSlow("at https://AKIAMADEUP@host".into()))), "The bucket didn't answer");
        assert_eq!(in_a_few_words(&VfsError::S3(S3Error::Config("the key AKIAMADEUP".into()))), "An upload has failed");
    }
}
