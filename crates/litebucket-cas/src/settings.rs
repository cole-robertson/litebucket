//! What the `LITEBUCKET_…` variables can say. A typo in one of them used to change what LiteBucket does without a word.
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::time::{Duration, Instant};

/// `None`: neither.
pub fn yes_or_no(text: &str) -> Option<bool> {
    match text.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "y" | "on" | "enabled" => Some(true),
        "0" | "false" | "no" | "n" | "off" | "disabled" => Some(false),
        _ => None,
    }
}

/// Trimmed non-empty environment variable value.
///
/// Only call from the caller's thread during startup/open — never from a background worker
/// thread while the host runtime (e.g. Python) may mutate its environment.
pub fn env_non_empty(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

/// Parse a trimmed non-empty environment variable into `T`.
pub fn env_parse<T: std::str::FromStr>(name: &str) -> Option<T> {
    env_non_empty(name).and_then(|s| s.parse::<T>().ok())
}

/// Parse a boolean environment variable via [`yes_or_no`].
pub fn env_bool(name: &str) -> Option<bool> {
    env_non_empty(name).and_then(|s| yes_or_no(&s))
}

/// True iff `name` is set to a truthy value recognized by [`yes_or_no`].
pub fn env_flag(name: &str) -> bool {
    env_bool(name) == Some(true)
}

/// True iff `name` is present in the environment but blank/whitespace-only.
pub fn env_is_empty(name: &str) -> bool {
    std::env::var(name).is_ok_and(|v| v.trim().is_empty())
}

enum Takes {
    YesOrNo,
    Number,
    /// One of these words. With any other, the first one counts.
    Word(&'static [&'static str]),
    /// Whoever reads it says what is wrong with it.
    Text,
    /// For ourselves. Nobody has to know its name.
    Ours,
}
use Takes::*;

/// Every variable that one of our packages reads, without `LITEBUCKET_`. A test compares them with the source.
const KNOWN: &[(&str, Takes)] = &[
    ("ACCESS_KEY_ID", Text),
    ("ADVERTISE_ADDR", Text),
    ("ALLOWED_PEERS", Text),
    ("ALLOW_URI_CONFIG_OVERRIDE", YesOrNo),
    ("AUTO_RESTORE", YesOrNo),
    ("AWS_IMDS", YesOrNo),
    ("BUCKET", Text),
    ("CACHE_PAGES", Number),
    ("CHECKPOINT_PAGES", Number),
    ("CLOUD_DISK", Text),
    ("COMMIT_PUT_TIMEOUT_MS", Number),
    ("COMPACT_EVERY", Number),
    ("DB", Text),
    ("DEV_DEFAULTS", YesOrNo),
    ("DISK", Text),
    ("DISK_CACHE_DIR", Text),
    ("DISK_CACHE_MB", Number),
    ("DISK_CACHE_PERSISTENT", YesOrNo),
    ("ENCRYPTION_ENVELOPE", YesOrNo),
    ("ENCRYPTION_KEY", Text),
    ("ENDPOINT", Text),
    ("EXT_PATH", Ours),
    ("FLUSH_INTERVAL_MS", Number),
    ("FLUSH_MAX_PAGES", Number),
    ("FLUSH_MS", Number),
    ("FORCE_PATH_STYLE", YesOrNo),
    ("FORWARD_MAX_BODY_BYTES", Number),
    ("FORWARD_MAX_RESPONSE_BYTES", Number),
    ("FORWARD_SECRET", Text),
    ("HOTLIST", YesOrNo),
    ("L1_BUCKET_SECS", Number),
    ("L1_MIN_AGE_SECS", Number),
    ("L1_ROLLUP_WINDOW", Number),
    ("L2_BUCKET_SECS", Number),
    ("L2_MIN_AGE_SECS", Number),
    ("L2_ROLLUP_WINDOW", Number),
    ("LEASE", YesOrNo),
    ("LOCK_FILE", Text),
    ("MAX_UNFLUSHED_MB", Number),
    ("METRICS_ADDR", Text),
    ("METRICS_TOKEN", Text),
    ("NODE_ADDR", Ours),
    ("NODE_PATH", Ours),
    ("PER_TENANT_KEY", YesOrNo),
    ("PREFETCH", Text),
    ("PREFETCH_MB", Number),
    ("PREFIX", Text),
    ("PREFIX_ROOT", Text),
    ("PREVIOUS_ENCRYPTION_KEY", Text),
    ("PUSH_QUICK_CHECK", YesOrNo),
    ("RAM_CACHE_MB", Number),
    ("READAHEAD", Number),
    ("READAHEAD_PAGES", Number),
    ("REFRESH_MS", Number),
    ("REGION", Text),
    ("REPLICATE_DB", Text),
    ("REPLICATE_DBS", Text),
    ("REPLICATE_INTERVAL_MS", Number),
    ("REPLICATE_ONCE", YesOrNo),
    ("RETAIN_HOURS", Number),
    ("RETAIN_TXIDS", Number),
    ("SECRET_ACCESS_KEY", Text),
    ("SESSION_TOKEN", Text),
    ("SHARED_POOL", YesOrNo),
    ("SNAPSHOT_CHUNK_PAGES", Number),
    ("SPECULATIVE", Ours),
    ("STANDBY_IDLE_SECS", Number),
    ("STANDBY_PEERS", Text),
    ("SYNC_MODE", Word(&["strict", "batched", "async", "writeback", "write_back"])),
    ("TENANTS_DIR", Text),
    ("TENANTS_PREFIX", Text),
    ("TENANT_KEY_ID", Text),
    ("WARMUP", Word(&["auto", "full", "hotlist", "off", "0", "false", "none"])),
    ("WORKER_PATH", Ours),
    ("WRITE_FORWARDING", YesOrNo),
    ("WRITE_LEASE", YesOrNo),
    ("WRITE_LEASE_TTL_MS", Number),
];

/// What people write who only remember half of the name.
const HALF_NAMES: &[(&str, &str)] =
    &[("ENCRYPTION", "ENCRYPTION_KEY"), ("RETAIN", "RETAIN_HOURS"), ("RETENTION", "RETAIN_HOURS"), ("SYNC", "SYNC_MODE")];

/// Says once per process what nobody else would. Only for whoever is just reading the settings anyway: a thread of ours must not look at
/// the environment while the app may change it. And no `Once`: in a child that was forked meanwhile, it would never end.
pub(crate) fn say_what_is_wrong() {
    static SAID: AtomicBool = AtomicBool::new(false);
    if SAID.swap(true, Relaxed) {
        return;
    }
    let ours = std::env::vars_os().filter_map(|(name, value)| {
        let name = name.to_str()?.strip_prefix("LITEBUCKET_")?.to_string();
        Some((name, value.to_string_lossy().trim().to_string()))
    });
    let until = Instant::now() + Duration::from_secs(1);
    what_is_wrong(&ours.collect()).iter().for_each(|line| _ = crate::stderr::say(line, until));
}

/// The names without `LITEBUCKET_`.
fn what_is_wrong(set: &BTreeMap<String, String>) -> Vec<String> {
    let counts = |name: &str| set.get(name).is_some_and(|value| !value.is_empty());
    let mut lines = Vec::new();
    for (name, value) in set.iter().filter(|(_, value)| !value.is_empty()) {
        let Some((_, takes)) = KNOWN.iter().find(|(known, _)| known == name) else {
            // If the right one is set, too, this one is the app's own.
            let meant: Vec<_> = KNOWN.iter().filter(|(known, takes)| !matches!(takes, Ours) && is_like(name, known)).map(|(known, _)| *known).collect();
            if !meant.is_empty() && !meant.iter().any(|known| counts(known)) {
                let meant = meant.iter().map(|known| format!("LITEBUCKET_{known}")).collect::<Vec<_>>().join(" or ");
                lines.push(format!("LITEBUCKET_{name}: there's no such setting, so it does nothing. Did you mean {meant}?"));
            }
            continue;
        };
        let (wrong, instead) = match takes {
            YesOrNo if yes_or_no(value).is_none() => ("that's neither yes nor no. It can be 1, true, yes or on, or 0, false, no or off".into(), None),
            Number if value.parse::<u64>().is_err() => ("that isn't a whole number".into(), None),
            Word(words) if !words.contains(&value.to_ascii_lowercase().as_str()) => (format!("it can only be {}", words.join(", ")), Some(words[0])),
            _ => continue,
        };
        let shown: String = value.chars().map(|c| if c.is_control() { ' ' } else { c }).take(40).collect();
        let instead = match (name.as_str(), instead) {
            ("RETAIN_HOURS", _) => "So it counts as not set: `replicate` keeps 168 hours, and an app with its database in the bucket the last 32 commits".into(),
            ("WRITE_LEASE", _) => "So it counts as not set: the write lease is on with Ruby, Laravel and `litebucket run`, and off everywhere else".into(),
            ("SYNC_MODE", _) => "So strict counts: each COMMIT waits until it's in the bucket".into(),
            (_, Some(word)) => format!("So {word} counts"),
            (_, None) => "So it counts as not set, and the default stays".into(),
        };
        lines.push(format!("LITEBUCKET_{name} is '{shown}', and {wrong}. {instead}"));
    }
    lines
}

/// Only what is most likely a mistake: an app can have variables of its own that begin with `LITEBUCKET_`, and it would get the line at every start.
fn is_like(name: &str, known: &str) -> bool {
    if HALF_NAMES.contains(&(name, known)) || name.replace('_', "") == known.replace('_', "") {
        return true;
    }
    let (words, ours): (Vec<_>, Vec<_>) = (name.split('_').collect(), known.split('_').collect());
    if words.len() == ours.len() {
        return words.iter().zip(&ours).all(|(word, our)| is_like_word(word, our));
    }
    // One word is left out, as in `SECRET_KEY`.
    words.len() > 1 && words.len() + 1 == ours.len() && words[0] == ours[0] && (1..ours.len()).any(|i| [&ours[..i], &ours[i + 1..]].concat() == words)
}

fn is_like_word(word: &str, our: &str) -> bool {
    const UNITS: [&str; 8] = ["DAYS", "HOURS", "MINUTES", "MINS", "SECONDS", "SECS", "MILLISECONDS", "MS"];
    let is_unit = |word| UNITS.contains(&word);
    let same_letters = word.bytes().zip(our.bytes()).take_while(|(a, b)| a == b).count();
    // `ENCRYPT` and `ENCRYPTION`, `RETENTION` and `RETAIN`
    let same_root = same_letters >= 3 && word.len().min(our.len()) >= 6;
    word == our || is_unit(word) && is_unit(our) || same_root || our.len() > 3 && differs_little(word.as_bytes(), our.as_bytes(), 1 + our.len() / 8)
}

/// At most `most` letters are missing, too many, wrong, or swapped with the next one.
pub fn differs_little(a: &[u8], b: &[u8], most: usize) -> bool {
    match (a, b) {
        ([x, a_rest @ ..], [y, b_rest @ ..]) if x == y => differs_little(a_rest, b_rest, most),
        ([x, a_rest @ ..], [y, b_rest @ ..]) if most > 0 => {
            let swapped = a_rest.first() == Some(y) && b_rest.first() == Some(x) && differs_little(&a_rest[1..], &b_rest[1..], most - 1);
            swapped || [(a_rest, b_rest), (a_rest, b), (a, b_rest)].iter().any(|(a, b)| differs_little(a, b, most - 1))
        }
        _ => a.len().max(b.len()) <= most,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;
    use std::path::Path;

    fn lines(set: &[(&str, &str)]) -> Vec<String> {
        what_is_wrong(&set.iter().map(|(name, value)| (name.to_string(), value.to_string())).collect())
    }

    #[test]
    fn a_value_that_nobody_understands_is_named() {
        for (name, value, says) in [
            ("RETAIN_HOURS", "30d", "that isn't a whole number. So it counts as not set: `replicate` keeps 168 hours"),
            ("RETAIN_HOURS", "-1", "that isn't a whole number"),
            ("WRITE_LEASE", "sure", "that's neither yes nor no"),
            ("SYNC_MODE", "stict", "So strict counts: each COMMIT"),
            ("WARMUP", "hot", "So auto counts"),
            ("HOTLIST", "2", "and the default stays"),
        ] {
            let lines = lines(&[(name, value)]);
            assert!(lines.len() == 1 && lines[0].starts_with(&format!("LITEBUCKET_{name} is '{value}', and ")) && lines[0].contains(says), "{lines:?}");
        }
        let right = [("RETAIN_HOURS", "720"), ("WRITE_LEASE", "On"), ("SYNC_MODE", "Batched"), ("WARMUP", "off"), ("HOTLIST", ""), ("SHARED_POOL", "disabled")];
        assert_eq!(lines(&right), [""; 0]);
        // Nobody wants a line break of a value in their log, or all of it.
        assert!(lines(&[("RETAIN_HOURS", &format!("a\nb{}", "x".repeat(500)))])[0].len() < 300);
    }

    #[test]
    fn a_name_that_is_nearly_ours_is_named_without_its_value() {
        for (name, meant) in [
            ("SYNC", "SYNC_MODE"),
            ("SYNC_MDOE", "SYNC_MODE"),
            ("SYNCMODE", "SYNC_MODE"),
            ("ENCRYPT_KEY", "ENCRYPTION_KEY"),
            ("ENCRYPTON_KEY", "ENCRYPTION_KEY"),
            ("RETENTION_HOURS", "RETAIN_HOURS"),
            ("RETAIN_DAYS", "RETAIN_HOURS"),
            ("SECRET_KEY", "SECRET_ACCESS_KEY"),
            ("ACCESS_KEY", "ACCESS_KEY_ID"),
            ("WRTIE_LEASE", "WRITE_LEASE"),
            ("BUCKT", "BUCKET"),
            ("FLUSH_INTERVAL_SECS", "FLUSH_INTERVAL_MS"),
            ("DISK_CACHE", "DISK_CACHE_DIR or LITEBUCKET_DISK_CACHE_MB or LITEBUCKET_DISK_CACHE_PERSISTENT"),
        ] {
            let line = format!("LITEBUCKET_{name}: there's no such setting, so it does nothing. Did you mean LITEBUCKET_{meant}?");
            assert_eq!(lines(&[(name, "a secret")]), [line]);
        }
        assert_eq!(lines(&[("SYNC", "1"), ("SYNC_MODE", "strict")]), [""; 0], "the right one is set, so this one is the app's");
    }

    /// Several Laravel apps have a switch `LITEBUCKET_VFS=1`.
    #[test]
    fn a_variable_of_the_app_gets_no_line() {
        let long = "X".repeat(100_000);
        for name in [
            "VFS", "ENABLED", "URL", "NAME", "PATH", "MODE", "KEY", "TOKEN", "PORT", "ENV", "VERSION", "LOG_LEVEL", "LOG_FILE", "TENANT", "BACKUP_BUCKET", "SESSION_TTL", "SYNC_JOBS", "CUSTOMER_ID", "RELEASE",
            "", "_", &long,
        ] {
            assert_eq!(lines(&[(name, "1")]), [""; 0], "{name}");
        }
    }

    /// Everything in our packages and texts that looks like a variable.
    #[test]
    fn the_table_has_every_variable_and_no_other() {
        // Names in the playground's page, an error's first word, for the gem's build and a benchmark, an app's own switch, and the README's typo.
        const OTHERS: [&str; 7] = ["LIVE_BOOTSTRAP", "PLAYGROUND_MODE", "LOST_COMMIT", "PLATFORM", "SCALE_GB", "VFS", "SYNC"];
        fn look(path: &Path, found: &mut BTreeSet<String>) {
            let name = path.file_name().unwrap().to_string_lossy().into_owned();
            if path.is_dir() {
                if !["target", "node_modules", "test", "tests", "dist"].contains(&&*name) {
                    std::fs::read_dir(path).unwrap().for_each(|entry| look(&entry.unwrap().path(), found));
                }
            } else if name != "settings.rs" && !name.ends_with("_tests.rs")
                && let Ok(text) = std::fs::read_to_string(path)
            {
                for (i, _) in text.match_indices("LITEBUCKET_") {
                    let before = text[..i].chars().next_back();
                    let name: String = text[i + 11..].chars().take_while(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || *c == '_').collect();
                    if !before.is_some_and(|c| c.is_ascii_alphanumeric() || c == '_') && !name.is_empty() && !name.ends_with('_') && !name.starts_with("TEST_") {
                        found.insert(name);
                    }
                }
            }
        }
        let (root, mut found) = (Path::new(env!("CARGO_MANIFEST_DIR")).join("../.."), BTreeSet::new());
        for part in ["crates", "laravel-rust-pkg", "python", "ruby", "node", "README.md", "docs", "docs-site/build.mjs"] {
            look(&root.join(part), &mut found);
        }
        OTHERS.iter().for_each(|other| _ = found.remove(*other));
        let known: BTreeSet<_> = KNOWN.iter().map(|(name, _)| name.to_string()).collect();
        assert_eq!(found.difference(&known).collect::<Vec<_>>(), [""; 0], "read or described somewhere, but not in the table");
        assert_eq!(known.difference(&found).collect::<Vec<_>>(), [""; 0], "in the table, but nobody reads it");
    }
}
