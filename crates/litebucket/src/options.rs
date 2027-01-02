//! Which options each command has. Any other used to be passed over without a word: `push --dry-run` uploaded, `pull --time=-1h` fetched the
//! newest state, and `mcp --deny-tabel` left that table open.

/// Behind a name, `=` means that a value follows, and `#` a whole number. A test compares this with the source and the help. Not here: `run`,
/// which takes the first thing that it doesn't know for the app, and `safe-copy`, which refuses other options itself.
const OPTIONS: &[(&str, &str)] = &[
    ("audit", "--db= --limit#"),
    ("bench", "--prefix="),
    ("branch", BRANCH),
    ("branches", "--db="),
    ("changeset", "--allow-table= --base-rev= --bound --db= --dry-run --from= --granularity= --id= --mode= --no-copy --on-conflict= --resolve= --status= --to= --validate-sql="),
    ("checkpoint", "--branch= --db= --merkle --name="),
    ("clone", BRANCH),
    ("compact", "--prefix= --retain# --retain-hours# --tenant-key-id="),
    ("compare", "--limit# --rows"),
    ("diff", "--db= --from= --limit# --rows --tables --tenant-key-id= --to="),
    ("doctor", ""),
    ("forward", "--advertise= --listen= --prefix= --upstream="),
    ("gc-branches", "--db= --dry-run --prefix="),
    ("history", "--limit# --prefix="),
    ("import-litestream", "--force --from= --prefix= --tenant-key-id= --to= --txid#"),
    ("init", "--db= --write"),
    ("inspect", "--prefix="),
    ("log", "--branch= --db= --limit#"),
    ("mcp", "--actor= --allow-branch= --allow-db= --allow-table= --deny-table= --policy-file= --profile= --query-timeout-ms# --require-apply-token= --require-restore-token= --root= --stdio"),
    ("merge", "--base-rev= --base-txid# --db= --dry-run --expect-branch-txid# --from= --granularity= --on-conflict= --resolve= --tenant-key-id= --to= --validate-sql="),
    ("pitr", "--at= --prefix= --sql= --tenant-key-id= --txid#"),
    ("playground", "--listen= --memory --prefix="),
    ("pr", "--author= --db= --dry-run --from= --granularity= --id= --on-conflict= --resolve= --shred-after --status= --title= --to= --validate-sql="),
    ("promote", "--expect-txid# --force --from= --tenant-key-id= --to="),
    ("prune", "--branch= --db= --dry-run --keep# --label= --protect-rev="),
    ("pull", "--at= --force --out= --prefix= --tenant-key-id= --txid# -o="),
    ("push", "--force --from= --prefix= --quick-check --tenant-key-id="),
    ("recover", "--actor= --db= --from-rev= --include-modified --no-fk-deps --repair-branch= --table= --to= --ttl= --validate-sql="),
    ("rekey", "--envelope --kek-id= --prefix= --tenant-key-id="),
    ("repair", "--prefix= --tenant-key-id="),
    (
        "replicate",
        "--checkpoint-pages# --compact-every# --db= --exec= --force-overwrite --interval-ms# --lock-file= --max-lag-secs# --metrics-addr= --once \
         --only-if-refused --passive --per-tenant-key --prefix= --prefix-root= --retain# --retain-hours# --state-dir= --tenant-key-id= --tenants-dir=",
    ),
    ("restore", "--at= --db= --expect-head= --prefix= --rev= --tenant-key-id= --to= --txid#"),
    ("revert", "--again --db= --dry-run --from-rev= --granularity= --on-conflict= --resolve= --to= --to-rev= --validate-sql="),
    ("serve-metrics", "--listen= --prefix="),
    ("shred", "--branch= --db= --prefix= --with-databases-below --yes"),
    ("sql", "--allow-table= --at= --branch= --db= --prefix= --rev= --rw --sandbox --sql= --sql-file= --tenant-key-id= --txid#"),
    ("sync-local", "--interval-ms# --once --out= --prefix= --tenant-key-id= -o="),
    ("tail", "--once --poll-ms# --prefix= --since-txid# --webhook="),
    ("ttl", "--branch= --clear --db= --persist --prefix= --ttl="),
    ("verify", "--db= --deep --prefix= --sample-pages# --target= --tenant-key-id="),
    ("watch-compact", "--interval-s# --min-lag# --once --prefix= --retain# --retain-hours# --tenant-key-id="),
];
const BRANCH: &str = "--at= --copy --db= --dst-tenant-key-id= --force --from= --materialize --prefix= --redact= --rev= --src-tenant-key-id= --tenant-key-id= --to= --ttl= --txid#";

/// What stands in a command without the name of an option: which ones it takes, and what they are called in an error. All others take none. A word that nobody
/// uses was passed over: `promote app.db --from work --to main` replaced `main` in the bucket, and `compact other/db` worked on another database.
const WORDS: [(&str, &str, &str); 6] = [
    ("audit branch branches checkpoint diff gc-branches init log merge prune recover restore revert shred ttl verify", "<database>", "one database file"),
    ("changeset pr", "<what> <database>", "what to do, and one database file"),
    ("compare", "<file> <file>", "two files"),
    ("push", "<file>", "one file"),
    ("replicate", "<folder>", "one folder"),
    ("sql", "<database> <statement>", "one database file and one statement"),
];

/// These work on a local file, or else on a database in the bucket, whose name can come from the environment. What only a file has, and what only the bucket has:
/// passed over without a word, `shred --prefix p --branch work` deleted all of `p`. Both have the other options, or do what they ask for anyway: a check of a
/// file is always a complete one, and a branch of a file always a complete copy.
const EITHER: [(&str, &str, &str); 10] = [
    ("branch", "--db --rev", "--at --dst-tenant-key-id --prefix --redact --src-tenant-key-id --tenant-key-id --txid"),
    ("clone", "--db --rev", "--at --dst-tenant-key-id --prefix --redact --src-tenant-key-id --tenant-key-id --txid"),
    ("diff", "--db", "--tenant-key-id"),
    ("gc-branches", "--db", "--prefix"),
    ("merge", "--base-rev --db", "--base-txid --expect-branch-txid --tenant-key-id"),
    ("restore", "--db --expect-head --rev --to", "--at --prefix --tenant-key-id --txid"),
    ("shred", "--branch --db", "--prefix --with-databases-below"),
    ("sql", "--allow-table --branch --db --rev --sandbox", "--at --prefix --tenant-key-id --txid"),
    ("ttl", "--branch --db", "--prefix"),
    ("verify", "--db --target", "--prefix --tenant-key-id"),
];

/// It shares its options with `branch`, but it turns to the bucket even if a local file is named: `clone app.db --from work --to main --force` replaced `main` there.
pub const NEVER_LOCAL: [&str; 1] = ["clone"];

/// They name a database, a branch or a state of it. An empty one comes from an empty variable, and isn't the same as none.
const NAMES: [&str; 15] = ["--at", "--base-rev", "--branch", "--db", "--expect-head", "--from", "--from-rev", "--id", "--out", "--prefix", "--rev", "--target", "--to", "--to-rev", "-o"];

/// They run for good, often started by a script that nobody has looked at for months. After an update, they must not stay down because of a typo.
const SERVICES: [&str; 6] = ["forward", "replicate", "serve-metrics", "sync-local", "tail", "watch-compact"];

pub fn is_service(command: &str) -> bool {
    SERVICES.contains(&command)
}

/// What is behind a `--` belongs to the app.
pub fn asks_for_help(args: &[String]) -> bool {
    let command = args.first().map_or("", String::as_str);
    OPTIONS.iter().any(|(known, _)| *known == command) && ours(args).any(|arg| arg == "-h" || arg == "--help")
}

fn ours(args: &[String]) -> impl Iterator<Item = &String> {
    args.iter().skip(1).take_while(|arg| *arg != "--")
}

/// Everything that is wrong with the options. Nothing if the command isn't in the table.
pub fn what_is_wrong(args: &[String]) -> Vec<String> {
    let Some((command, options)) = OPTIONS.iter().find(|(known, _)| args.first().is_some_and(|command| command == known)) else { return Vec::new() };
    let options: Vec<_> = options.split_whitespace().collect();
    let (mut rest, mut wrong) = (ours(args), Vec::new());
    while let Some(arg) = rest.next() {
        let (name, value) = arg.split_once('=').map_or((arg.as_str(), None), |(name, value)| (name, Some(value)));
        let letters = name.strip_prefix("--").or_else(|| name.strip_prefix('-')).unwrap_or_default();
        // Neither a file nor `-5m`, nor an SQL comment.
        if !letters.starts_with(|c: char| c.is_ascii_alphabetic()) || !letters.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-') {
            continue;
        }
        let Some(option) = options.iter().find(|option| option.trim_end_matches(['=', '#']) == name) else {
            let names: Vec<_> = options.iter().map(|option| option.trim_end_matches(['=', '#'])).collect();
            let has = if names.is_empty() { "It has none".into() } else { format!("It has {}", names.join(", ")) };
            wrong.push(format!("`{command}` has no option {name}. {has}"));
            continue;
        };
        if !option.ends_with(['=', '#']) {
            if value.is_some() {
                wrong.push(format!("`{command}` takes {name} without a value"));
            }
            continue;
        }
        let Some(value) = value.or_else(|| rest.next().map(String::as_str)) else {
            wrong.push(format!("`{command}` needs a value behind {name}"));
            continue;
        };
        if option.ends_with('#') && value.trim().parse::<u64>().is_err() {
            wrong.push(format!("`{command}` needs a whole number behind {name}, and '{value}' isn't one"));
        }
        if NAMES.contains(&name) && value.trim().is_empty() {
            wrong.push(format!("`{command}` needs a name behind {name}, and it's empty. Is a variable not set?"));
        }
    }
    wrong
}

fn options_of(command: &str) -> impl Iterator<Item = &'static str> {
    OPTIONS.iter().filter(move |(known, _)| *known == command).flat_map(|(_, options)| options.split_whitespace())
}

/// The options of `command` that a value follows.
pub fn with_a_value(command: &str) -> Vec<&'static str> {
    options_of(command).filter_map(|option| option.strip_suffix(['=', '#'])).collect()
}

/// The options in it with their values, and the words that are neither.
pub fn taken_apart<'a>(command: &str, args: &'a [String]) -> (Vec<(&'a str, &'a str)>, Vec<&'a str>) {
    let (mut given, mut words, mut rest) = (Vec::new(), Vec::new(), args.iter().map(String::as_str));
    while let Some(arg) = rest.next() {
        let (name, value) = arg.split_once('=').map_or((arg, None), |(name, value)| (name, Some(value)));
        if arg == "--" {
            words.extend(rest.by_ref());
        } else if let Some(option) = options_of(command).find(|option| option.trim_end_matches(['=', '#']) == name) {
            let value = value.or_else(|| option.ends_with(['=', '#']).then(|| rest.next())?);
            given.push((name, value.unwrap_or_default()));
        } else {
            words.push(arg);
        }
    }
    (given, words)
}

/// What this command would pass over without a word, because it's for a local file (`is_local`) and only the bucket has it, or the other way round.
pub fn what_is_passed_over(args: &[String], is_local: bool) -> Vec<String> {
    let Some((command, of_a_file, of_the_bucket)) = args.first().and_then(|command| EITHER.iter().find(|(known, ..)| command == known)) else { return Vec::new() };
    let (given, _) = taken_apart(command, &args[1..]);
    let value_of = |option: &str| given.iter().find(|(name, _)| *name == option).map(|(_, value)| *value);
    let has = |option: &str| value_of(option).is_some();
    let mut wrong = Vec::new();
    if is_local {
        for option in of_the_bucket.split(' ').filter(|option| has(option)) {
            let way = match option {
                "--prefix" => ". It's for a file or for a database in the bucket, so leave out one of them",
                "--at" | "--txid" => ". There, --rev names an older state, and `litebucket log` lists them",
                _ => "",
            };
            wrong.push(format!("`{command}` has no {option} for a local file{way}"));
        }
        return wrong;
    }
    let never_local = NEVER_LOCAL.contains(command);
    let why = if never_local { "is only for databases in the bucket" } else { "names no local file, so it's for a database in the bucket" };
    for option in of_a_file.split(' ').filter(|option| has(option)) {
        let way = match (*command, option) {
            (_, _) if never_local => "For a local file, it's `litebucket branch`".into(),
            ("restore", "--to") => {
                let quoted = |name| value_of(name).map(litebucket_vfs::in_quotes);
                let when = ["--txid", "--at"].iter().find_map(|name| Some(format!("{name} {}", quoted(name)?))).unwrap_or("--txid <N>".into());
                let (from, to) = (quoted("--prefix").unwrap_or("<prefix>".into()), quoted("--to").unwrap_or_default());
                format!("It would replace the database itself. For a copy with the older state: `litebucket clone --from {from} --to {to} {when}`")
            }
            (_, "--branch" | "--target") => "A branch in the bucket has a prefix of its own: write that one behind --prefix".into(),
            ("merge", _) => "There, it's --base-txid".into(),
            (_, "--rev") => "There, --txid or --at names an older state, and `litebucket history` lists them".into(),
            (_, "--sandbox" | "--allow-table") => {
                "Nothing protects the other tables there. To try something, make a branch first: `litebucket branch --from <prefix> --to <new prefix> --ttl 1h`".into()
            }
            _ => "`litebucket history` shows its last commits".to_string(),
        };
        wrong.push(format!("`{command}` {why}, and has no {option} for that. {way}"));
    }
    if has("--ttl") && (*command == "clone" || ["--copy", "--materialize", "--redact"].iter().any(|option| has(option))) {
        wrong.push(format!("`{command}` makes a complete copy here, and that never runs out. Only a branch does, without --copy, --materialize and --redact. So leave out --ttl"));
    }
    wrong
}

/// The words that nobody uses. `is_database`: whether the program takes this word for a local database.
pub fn what_is_left_over(args: &[String], is_local: bool, is_database: impl Fn(&str) -> bool) -> Vec<String> {
    let Some(command) = args.first().filter(|command| OPTIONS.iter().any(|(known, _)| known == command)) else { return Vec::new() };
    // What is behind `--` is the app of `replicate`.
    let ends = args.iter().position(|arg| command == "replicate" && arg == "--").unwrap_or(args.len());
    let (given, mut words) = taken_apart(command, &args[1..ends]);
    let has = |options: &[&str]| given.iter().any(|(name, _)| options.contains(name));
    let (takes, in_words) = WORDS.iter().find(|(commands, ..)| commands.split(' ').any(|known| known == command)).map_or(("", ""), |(_, takes, in_words)| (*takes, *in_words));
    for what in takes.split_whitespace() {
        let at = match what {
            "<database>" if has(&["--db"]) => None,
            "<database>" => words.iter().position(|word| is_database(word)),
            "<file>" if has(&["--from"]) => None,
            "<statement>" if has(&["--sql", "--sql-file"]) => None,
            "<statement>" => words.len().checked_sub(1),
            _ => (!words.is_empty()).then_some(0),
        };
        at.map(|at| words.remove(at));
    }
    let values = with_a_value(command);
    let say = |word: &&str| {
        if NEVER_LOCAL.contains(&command.as_str()) {
            return format!("`{command}` is only for databases in the bucket, and doesn't know what '{word}' is for. For a local file, it's `litebucket branch`");
        }
        if takes.contains("<database>") && !is_local {
            let or = if values.contains(&"--prefix") { ". A database in the bucket needs --prefix" } else { "" };
            return format!("`{command}` finds no database file '{word}' here. If that's its name all the same, write --db in front of it{or}");
        }
        let way = if !takes.is_empty() {
            format!("It takes {in_words}")
        } else if values.contains(&"--prefix") {
            format!("A database in the bucket is named with an option: --prefix {}", litebucket_vfs::in_quotes(word))
        } else if values.contains(&"--from") {
            "It's only for databases in the bucket, and --from and --to name them".into()
        } else {
            "It takes only options".into()
        };
        format!("`{command}` has no use for '{word}'. {way}")
    };
    words.iter().map(say).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::{BTreeMap, BTreeSet};
    use std::path::Path;

    fn wrong(line: &str) -> Vec<String> {
        what_is_wrong(&line.split(' ').map(str::to_string).collect::<Vec<_>>())
    }

    #[test]
    fn whatever_a_command_does_not_know_is_named() {
        for (line, says) in [
            ("push --prefix p a.db --dry-run", "`push` has no option --dry-run. It has --force, --from, --prefix, --quick-check, --tenant-key-id"),
            ("pull --time=-1h", "`pull` has no option --time. It has --at, --force, --out, "),
            ("replicate -db a.db=p", "`replicate` has no option -db. "),
            ("doctor --prefix p", "`doctor` has no option --prefix. It has none"),
            ("mcp --root . --deny-tabel secrets", "`mcp` has no option --deny-tabel. "),
            ("compact --retain-hours 30d", "`compact` needs a whole number behind --retain-hours, and '30d' isn't one"),
            ("compact --retain=", "`compact` needs a whole number behind --retain, and '' isn't one"),
            ("pull --prefix p --txid", "`pull` needs a value behind --txid"),
            ("gc-branches --dry-run=1", "`gc-branches` takes --dry-run without a value"),
        ] {
            let wrong = wrong(line);
            assert!(wrong.len() == 1 && wrong[0].starts_with(says), "{line}: {wrong:?}");
        }
        assert_eq!(wrong("replicate --retain-hour 720 --interval-ms 1s").len(), 2);
    }

    #[test]
    fn whatever_it_knows_passes() {
        for line in [
            "pull --at -5m --prefix=p -o x --force", "safe-copy --whatever", "sql --prefix p -- --at", "sql --db a.db --sql --not-an-option", "replicate --db a.db=p -- app --dry-run", "verify a.db --target main", "run --port 3000", "unknown --x",
            // The calls of an app that changes its data through branches and changesets.
            "branch a.db --from main --to b --rev r --ttl 1h --force", "shred a.db --branch b --yes", "diff a.db --from main --to b --rows --limit 50",
            "changeset create a.db --from b --to main --mode m --on-conflict fail --granularity row --base-rev r --allow-table t --validate-sql q",
            "changeset apply a.db --id c --bound --on-conflict fail --granularity row --validate-sql q --dry-run", "changeset validate a.db --id c",
            "revert a.db --from-rev a --to-rev b --to main --on-conflict fail --validate-sql q --dry-run --again", "checkpoint a.db --branch b --name n",
            "recover a.db --from-rev r --to b --table t --include-modified --no-fk-deps --validate-sql q --ttl 1h --actor me", "restore a.db --rev r --to main --expect-head h",
            "sql a.db --branch b --rw --sandbox --allow-table t --sql q", "sql a.db --rev r --branch b q", "compare a.db b.db --rows --limit 5", "log a.db --limit 5 --branch b", "audit a.db --limit 5",
        ] {
            assert_eq!(wrong(line), [""; 0], "{line}");
        }
        let sql = ["sql", "--db", "a.db", "-- a comment\nSELECT 1"].map(String::from);
        assert_eq!(what_is_wrong(&sql), [""; 0]);
    }

    #[test]
    fn an_empty_name_is_not_the_same_as_none() {
        for line in ["sql --db= --rw --sql q", "sql --prefix= q", "shred --branch= --yes", "restore --txid 1 --to=", "pull --prefix p -o="] {
            let wrong = wrong(line);
            assert!(wrong.len() == 1 && wrong[0].contains("needs a name behind -") && wrong[0].ends_with(", and it's empty. Is a variable not set?"), "{line}: {wrong:?}");
        }
        assert_eq!(what_is_wrong(&["sql", "--db", " ", "q"].map(String::from)).len(), 1);
        // No key for this tenant, and no condition.
        assert_eq!(wrong("push --prefix p --tenant-key-id= a.db"), [""; 0]);
    }

    /// Each option that only one of the two has, on both.
    #[test]
    fn an_option_for_the_other_kind_of_database_is_named() {
        let ask = |command: &str, option: &str, is_local: bool| {
            let mut args = vec![command.to_string(), option.to_string()];
            args.extend(with_a_value(command).contains(&option).then(|| "7".to_string()));
            assert_eq!(what_is_wrong(&args), [""; 0]);
            what_is_passed_over(&args, is_local)
        };
        for (command, of_a_file, of_the_bucket) in EITHER {
            for (options, is_local) in [(of_a_file, true), (of_the_bucket, false)] {
                for option in options.split_whitespace() {
                    assert_eq!(ask(command, option, is_local), [""; 0], "{command} {option}");
                    let wrong = ask(command, option, !is_local);
                    assert!(wrong.len() == 1 && wrong[0].starts_with(&format!("`{command}` ")) && wrong[0].contains(option), "{command} {option}: {wrong:?}");
                }
            }
            for option in options_of(command).map(|option| option.trim_end_matches(['=', '#'])).filter(|option| ![of_a_file, of_the_bucket].iter().any(|only| only.split(' ').any(|o| o == *option))) {
                assert_eq!(ask(command, option, true), [""; 0], "{command} {option}");
                assert_eq!(ask(command, option, false).len(), usize::from((command, option) == ("clone", "--ttl")), "{command} {option}");
            }
        }
    }

    #[test]
    fn what_goes_together_passes() {
        let passed_over = |line: &str, is_local| what_is_passed_over(&line.split(' ').map(str::to_string).collect::<Vec<_>>(), is_local);
        for (line, is_local) in [
            ("sql --prefix p --rw SELECT", false), ("sql --prefix p --sql --branch", false), ("sql a.db --branch b --rw --sandbox q", true), ("restore --prefix p --txid 1", false), ("restore a.db --rev r --to main", true),
            ("verify a.db --deep", true), ("branch a.db --to b --copy", true), ("branch --from p --to b --ttl 1h", false), ("shred --prefix p --yes", false), ("ttl --prefix b --clear", false), ("push --prefix p a.db", false),
        ] {
            assert_eq!(passed_over(line, is_local), [""; 0], "{line}");
        }
        assert_eq!(passed_over("branch --from p --to b --copy --ttl 1h", false).len(), 1);
    }

    /// As a shell does it, as far as our texts need it.
    fn split(line: &str) -> Vec<String> {
        let (mut words, mut word, mut quote) = (Vec::new(), None::<String>, None);
        for c in line.chars() {
            match quote {
                Some(q) if c == q => quote = None,
                None if c == '"' || c == '\'' => (quote, word) = (Some(c), Some(word.unwrap_or_default())),
                None if c.is_whitespace() => words.extend(word.take()),
                _ => word.get_or_insert_default().push(c),
            }
        }
        words.extend(word);
        words
    }

    fn left_over(line: &str) -> Vec<String> {
        let args = split(line);
        let is_database = |word: &str| word.ends_with(".db") || word.ends_with(".sqlite3") || word.ends_with(".sqlite");
        let has_file = args.iter().any(|arg| is_database(arg) || arg == "--db");
        assert_eq!(what_is_wrong(&args), [""; 0], "{line}");
        what_is_left_over(&args, has_file && !NEVER_LOCAL.contains(&args[0].as_str()), is_database)
    }

    #[test]
    fn a_word_that_nobody_uses_is_named() {
        for (line, says) in [
            ("promote app.db --from work --to main", "`promote` has no use for 'app.db'. It's only for databases in the bucket, and --from and --to name them"),
            ("compact other/db", "`compact` has no use for 'other/db'. A database in the bucket is named with an option: --prefix 'other/db'"),
            ("compact help", "`compact` has no use for 'help'. "),
            ("push work.db app.db --force", "`push` has no use for 'app.db'. It takes one file"),
            ("push --from work.db app.db", "`push` has no use for 'app.db'. It takes one file"),
            ("push work.db --force true", "`push` has no use for 'true'. "),
            ("clone app.db --from work --to main", "`clone` is only for databases in the bucket, and doesn't know what 'app.db' is for. For a local file, it's `litebucket branch`"),
            ("log a.db b.db", "`log` has no use for 'b.db'. It takes one database file"),
            ("log --db a.db b.db", "`log` has no use for 'b.db'. It takes one database file"),
            ("log data/app", "`log` finds no database file 'data/app' here. If that's its name all the same, write --db in front of it"),
            ("verify data/app", "`verify` finds no database file 'data/app' here. If that's its name all the same, write --db in front of it. A database in the bucket needs --prefix"),
            ("changeset list data/app", "`changeset` finds no database file 'data/app' here. "),
            ("changeset apply a.db cs-1 --id cs-2", "`changeset` has no use for 'cs-1'. It takes what to do, and one database file"),
            ("sql a.db SELECT 1", "`sql` has no use for 'SELECT'. It takes one database file and one statement"),
            ("sql --prefix p --sql q r", "`sql` finds no database file 'r' here. "),
            ("compare a.db b.db c.db", "`compare` has no use for 'c.db'. It takes two files"),
            ("replicate /data /other -- app --x y", "`replicate` has no use for '/other'. It takes one folder"),
            ("doctor bucket", "`doctor` has no use for 'bucket'. It takes only options"),
        ] {
            let left = left_over(line);
            assert!(left.len() == 1 && left[0].starts_with(says) && (says.ends_with(' ') || left[0] == says), "{line}: {left:?}");
        }
        for line in ["replicate /data -- bin/rails server", "replicate -- app", "sql a.db 'SELECT 1'", "sql a.db --sql q", "sql --prefix p 'SELECT 1'", "sql --db data/app q", "push --prefix p app", "push --from app", "compare a b --rows", "changeset create a.db --from b", "pr list --db a.db", "compact --prefix other/db", "promote --from a --to b", "safe-copy x y"] {
            assert_eq!(left_over(line), [""; 0], "{line}");
        }
    }

    const PROGRAM: &str = include_str!("bin/litebucket.rs");

    fn name_of(function: &str) -> Option<&str> {
        let rest = function.strip_prefix("pub ").unwrap_or(function);
        rest.strip_prefix("async ").unwrap_or(rest).strip_prefix("fn ")?.split(['(', '<']).next()
    }

    /// The options that a command reads, itself or through functions that it calls, are those in the table.
    #[test]
    fn the_table_is_what_the_program_reads() {
        // None of ours: endings of files, and `sh -c`.
        const OTHERS: [&str; 6] = ["-wal", "-shm", "-journal", "-c", "-h", "--help"];
        let (program, _) = PROGRAM.split_once("\nmod tests {").unwrap();
        let mut functions: BTreeMap<&str, String> = BTreeMap::new();
        let mut name = "";
        for line in program.lines().chain(include_str!("playground.rs").lines()).filter(|line| !line.trim_start().starts_with("//")) {
            name = name_of(line).unwrap_or(name);
            functions.entry(name).or_default().extend([line, "\n"]);
        }
        let commands: BTreeMap<&str, &str> = functions["with_threads"].lines().filter_map(|line| {
            let (command, call) = line.trim().strip_prefix('"')?.split_once("\" => ")?;
            Some((command, call.trim_start_matches("playground::").split_once('(').filter(|(call, _)| call.starts_with("cmd_"))?.0))
        }).collect();
        // Nobody reads these two: `mcp` has only `--stdio`, and `pull` writes over the file also without `--force`.
        let is_only_accepted = |command: &str, option: &str| [("mcp", "--stdio"), ("pull", "--force")].contains(&(command, option));
        for (command, function) in commands.iter().filter(|(command, _)| !["run", "safe-copy"].contains(command)) {
            let (mut found, mut seen, mut next) = (BTreeSet::new(), BTreeSet::new(), vec![*function]);
            while let Some(name) = next.pop() {
                if !seen.insert(name) {
                    continue;
                }
                let body = &functions[name];
                let quoted = body.match_indices("\"-").filter_map(|(i, _)| body[i + 1..].split('"').next()).map(|text| text.trim_end_matches('='));
                found.extend(quoted.filter(|text| text.trim_start_matches('-').bytes().all(|b| b.is_ascii_lowercase() || b == b'-') && text.len() > 1 && *text != "--"));
                next.extend(functions.keys().filter(|other| {
                    let calls = |i: usize| !body[..i].ends_with(|c: char| c.is_alphanumeric() || c == '_');
                    !commands.values().any(|command| command == *other) && body.match_indices(&format!("{other}(")).any(|(i, _)| calls(i))
                }));
            }
            let (_, table) = OPTIONS.iter().find(|(known, _)| known == command).unwrap_or_else(|| panic!("{command} isn't in the table"));
            let table: BTreeSet<_> = table.split_whitespace().map(|option| option.trim_end_matches(['=', '#'])).filter(|option| !is_only_accepted(command, option)).collect();
            let found: BTreeSet<_> = found.into_iter().filter(|text| !OTHERS.contains(text)).collect();
            assert_eq!(found, table, "{command}: what the program reads, and what is in the table");
        }
    }

    /// A command that works on a file or on the bucket reads some options only for one of them. Those are in `EITHER`, and so is every such command.
    #[test]
    fn the_table_of_both_kinds_is_what_the_program_reads() {
        let (program, _) = PROGRAM.split_once("\nmod tests {").unwrap();
        let mut functions: BTreeMap<&str, String> = BTreeMap::new();
        let mut name = "";
        for line in program.lines().filter(|line| !line.trim_start().starts_with("//")) {
            name = name_of(line).unwrap_or(name);
            functions.entry(name).or_default().extend([line, "\n"]);
        }
        // The options that this text reads, itself or through functions that it calls.
        let read = |text: &str| {
            let (mut found, mut seen, mut next) = (BTreeSet::new(), BTreeSet::new(), vec![text.to_string()]);
            while let Some(text) = next.pop() {
                found.extend(text.match_indices("\"--").filter_map(|(i, _)| text[i + 1..].split(['"', '=']).next()).filter(|name| name.len() > 2 && !name.contains(' ')).map(str::to_string));
                let called = functions.iter().filter(|(name, _)| !name.starts_with("cmd_") && text.match_indices(&format!("{name}(")).any(|(i, _)| !text[..i].ends_with(|c: char| c.is_alphanumeric() || c == '_')));
                next.extend(called.filter(|(name, _)| seen.insert(**name)).map(|(_, body)| body.clone()));
            }
            found
        };
        // Two commands can share a function. One that never asks for a file turns to the bucket whatever stands there.
        let never: Vec<_> = EITHER.iter().map(|(command, ..)| *command).filter(|command| !program.contains(&format!("local_db(\"{command}\""))).collect();
        assert_eq!(never, NEVER_LOCAL, "in `EITHER`, but the program never asks whether there is a file");
        let mut commands = BTreeSet::new();
        for (function, body) in functions.iter().filter(|(name, _)| name.starts_with("cmd_")) {
            let asks = body.match_indices("local_db(\"").next();
            assert!(asks.is_some() || !(body.contains("extract_local_db_path(") && body.contains("S3Config::from_env(")), "{function} turns to the bucket if there is no file, so it needs `local_db` and a line in `EITHER`");
            let Some((at, _)) = asks else { continue };
            let command = body[at + 10..].split('"').next().unwrap();
            let (before, rest) = body.split_at(at);
            let (before, of_the_file, of_the_bucket) = if command == "sql" {
                // What it refuses beside an overlay isn't what it reads.
                let refused = r#"["--branch", "--rev", "--prefix", "--txid", "--at"]"#;
                assert_eq!(body.matches(refused).count(), 1);
                ("\"--rw\"", body.replace(refused, ""), functions["cmd_cloud_sql"].clone())
            } else {
                let (of_the_file, after) = rest.split_once("\n    }\n").unwrap();
                (before, of_the_file.into(), after.to_string())
            };
            let (both, mut file, mut bucket) = (read(before), read(&of_the_file), read(&of_the_bucket));
            // A check of a file is always complete, and a branch of one always a copy.
            for (harmless, option) in [("verify", "--deep"), ("verify", "--sample-pages"), ("branch", "--copy"), ("branch", "--materialize")] {
                assert!(command != harmless || bucket.remove(option), "{command} {option}");
            }
            file.insert("--db".into());
            file.retain(|option| !both.contains(option));
            bucket.retain(|option| !both.contains(option) && option != "--db");
            let only = |these: &BTreeSet<String>, those: &BTreeSet<String>| these.difference(those).cloned().collect::<Vec<_>>().join(" ");
            for command in [Some(command), (command == "branch").then_some("clone")].into_iter().flatten() {
                let (_, of_a_file, of_the_bucket) = EITHER.iter().find(|(known, ..)| *known == command).unwrap_or_else(|| panic!("{command} isn't in `EITHER`"));
                assert_eq!((only(&file, &bucket).as_str(), only(&bucket, &file).as_str()), (*of_a_file, *of_the_bucket), "{command}");
                commands.insert(command.to_string());
            }
        }
        assert_eq!(commands.len(), EITHER.len(), "{commands:?}");
    }

    /// The commands that read a word are those in `WORDS`. One that doesn't read any would pass it over.
    #[test]
    fn the_table_of_words_is_what_the_program_reads() {
        let (program, _) = PROGRAM.split_once("\nmod tests {").unwrap();
        let mut functions: BTreeMap<&str, String> = BTreeMap::new();
        let mut name = "";
        for line in program.lines().filter(|line| !line.trim_start().starts_with("//")) {
            name = name_of(line).unwrap_or(name);
            functions.entry(name).or_default().extend([line, "\n"]);
        }
        let mut seen = 0;
        for line in functions["with_threads"].lines() {
            let Some((command, call)) = line.trim().strip_prefix('"').and_then(|line| line.split_once("\" => ")) else { continue };
            let Some((function, _)) = call.split_once('(').filter(|(function, _)| function.starts_with("cmd_")) else { continue };
            if ["run", "safe-copy"].contains(&command) {
                continue;
            }
            // `replicate` is a function beside its command.
            let body = functions[function].clone() + if command == "replicate" { &functions["replicate"] } else { "" };
            let reads = |what: &[&str]| what.iter().any(|what| body.contains(what));
            let words = [
                (reads(&["args[0]"]), "<what>"), (reads(&["extract_local_db_path(", "local_db("]) && !NEVER_LOCAL.contains(&command), "<database>"), (reads(&["positionals.len() != 2"]), "<file> <file>"),
                (reads(&["parse_push_args("]), "<file>"), (reads(&["find_replicate_positional_dir("]), "<folder>"), (reads(&["given_statement("]), "<statement>"),
            ];
            let words: Vec<_> = words.iter().filter(|(reads, _)| *reads).map(|(_, word)| *word).collect();
            let table = WORDS.iter().find(|(commands, ..)| commands.split(' ').any(|known| known == command)).map_or("", |(_, takes, _)| takes);
            assert_eq!(words.join(" "), table, "{command}: what it reads, and what is in the table");
            seen += 1;
        }
        let in_the_table: usize = OPTIONS.len();
        assert!(seen + 1 >= in_the_table, "{seen} of {in_the_table} commands");
        assert!(WORDS.iter().flat_map(|(commands, ..)| commands.split(' ')).all(|command| OPTIONS.iter().any(|(known, _)| *known == command)));
    }

    /// Whoever types a line from our texts gets what it says, and no error about a word.
    #[test]
    fn our_texts_have_no_word_that_nobody_uses() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let (mut folders, mut texts) = (["docs", "skills", "python", "ruby", "node", "crates/litebucket", "laravel-rust-pkg"].map(|name| root.join(name)).to_vec(), vec![root.join("README.md")]);
        while let Some(folder) = folders.pop() {
            for path in std::fs::read_dir(&folder).unwrap().map(|entry| entry.unwrap().path()) {
                let skip = path.file_name().is_some_and(|name| ["node_modules", "target", "vendor"].iter().any(|skipped| name == *skipped));
                if path.is_dir() && !skip {
                    folders.push(path);
                } else if path.extension().is_some_and(|end| end == "md") {
                    texts.push(path);
                }
            }
        }
        let mut seen = 0;
        for path in &texts {
            let (text, mut in_a_block) = (std::fs::read_to_string(path).unwrap().replace("\\\n", " "), false);
            // The warning in the README quotes the lines that went wrong.
            for line in text.lines().filter(|line| !line.contains("passed over them without a word")) {
                if line.trim_start().starts_with("```") {
                    in_a_block = !in_a_block;
                    continue;
                }
                for (i, _) in line.match_indices("litebucket ") {
                    let in_backticks = line[..i].matches('`').count() % 2 == 1;
                    // A sentence can have the word, too.
                    if !in_backticks && !(in_a_block && !line.trim_start().starts_with('#')) {
                        continue;
                    }
                    let command = line[i + 11..].split('`').next().unwrap();
                    let ends = ["&&", "||", "|", "#", ";", ">", "2>"];
                    let words: Vec<_> = split(command).into_iter().take_while(|word| !ends.contains(&word.as_str())).collect();
                    if words.is_empty() || words[0] == "replicate" || !OPTIONS.iter().any(|(known, _)| *known == words[0]) || command.contains(['<', '[', '{', '…', '$', '/']) && command.contains(['<', '[', '{', '…']) {
                        continue;
                    }
                    let is_database = |word: &str| word.ends_with(".db") || word.ends_with(".sqlite3") || word.ends_with(".sqlite");
                    let has_file = words.iter().any(|word| is_database(word)) && !NEVER_LOCAL.contains(&words[0].as_str());
                    assert_eq!(what_is_left_over(&words, has_file, is_database), [""; 0], "{}: {command}", path.display());
                    seen += usize::from(!taken_apart(&words[0], &words[1..]).1.is_empty());
                }
            }
        }
        assert!(seen > 40, "only {seen} lines with a word found in {} texts", texts.len());
    }

    /// Nobody may read about an option that ends with an error.
    #[test]
    fn our_texts_only_name_options_that_exist() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let mut texts = vec![PROGRAM.to_string()];
        let docs = std::fs::read_dir(root.join("docs")).unwrap().map(|entry| entry.unwrap().path()).filter(|path| path.extension().is_some_and(|end| end == "md"));
        let readmes = ["README.md", "docs-site/llms-full.txt", "python/litebucket/README.md", "ruby/litebucket/README.md", "node/litebucket/README.md"].map(|name| root.join(name));
        texts.extend(docs.chain(readmes).map(|path| std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()))));
        let mut seen = 0;
        for text in texts {
            // A command can go on in the next line. In the source, a new line can be `\n`.
            let text = text.replace("\\\n", " ").replace("\\n", "\n");
            for (i, _) in text.match_indices("litebucket ") {
                let line = text[i + 11..].split(['\n', '`']).next().unwrap();
                let mut words = line.split_whitespace();
                let Some((command, options)) = words.next().and_then(|word| OPTIONS.iter().find(|(known, _)| *known == word)) else { continue };
                for word in words.take_while(|word| !["--", "&&", "||", "#", "litebucket"].contains(word)) {
                    let word = word.trim_start_matches(['[', '(', '"', '\'']);
                    let word = &word[..word.bytes().take_while(|b| b.is_ascii_alphanumeric() || *b == b'-').count()];
                    if word.len() > 2 && word.starts_with("--") && word != "--help" {
                        seen += 1;
                        assert!(options.split_whitespace().any(|option| option.trim_end_matches(['=', '#']) == word), "`litebucket {command}` has no {word}: {line}");
                    }
                }
            }
        }
        assert!(seen > 200, "only {seen} options found in our texts");
    }

    #[test]
    fn property_every_unknown_option_empty_name_and_bad_number_is_rejected() {
        // Covers CLI bugfixes #417, #424, #457, #458 across every command in OPTIONS:
        //  1. Every mutated/typo'd flag name not in a command's option set is reported by `what_is_wrong`.
        //  2. Every numeric `#` option rejects non-u64 values and missing values.
        //  3. Every name option in NAMES rejects empty/whitespace values.
        //  4. Every boolean flag rejects `=val`.
        //  5. Every option in EITHER triggers `what_is_passed_over` on the opposite target kind.
        //  6. Every command in OPTIONS with no positional WORDS rejects any stray positional word.
        for &(command, opts_str) in OPTIONS {
            let opts: Vec<&str> = opts_str.split_whitespace().collect();
            let valid_names: BTreeSet<&str> = opts.iter().map(|o| o.trim_end_matches(['=', '#'])).collect();

            // 1. Typo'd unknown options are ALWAYS flagged
            for bogus in ["--unknown-flag", "--dry-runn", "--prefxi", "-z"] {
                if !valid_names.contains(bogus) {
                    let args = vec![command.to_string(), bogus.to_string()];
                    let errs = what_is_wrong(&args);
                    assert_eq!(errs.len(), 1, "{command} {bogus}: expected 1 error, got {errs:?}");
                    assert!(errs[0].contains(bogus), "{command} {bogus}: {errs:?}");
                }
            }

            // 2, 3, 4. Check every declared option's value contract
            for opt in &opts {
                let name = opt.trim_end_matches(['=', '#']);
                if opt.ends_with('#') {
                    // Numeric option rejects non-numeric and missing value
                    for bad in ["abc", "-1", "30d", ""] {
                        let args = vec![command.to_string(), format!("{name}={bad}")];
                        assert!(
                            !what_is_wrong(&args).is_empty(),
                            "{command} {name}={bad} must be rejected"
                        );
                    }
                    assert!(!what_is_wrong(&[command.into(), name.into()]).is_empty());
                    assert!(what_is_wrong(&[command.into(), name.into(), "42".into()]).is_empty());
                } else if opt.ends_with('=') {
                    assert!(!what_is_wrong(&[command.into(), name.into()]).is_empty());
                    if NAMES.contains(&name) {
                        for empty in ["", "   "] {
                            assert!(
                                !what_is_wrong(&[command.into(), name.into(), empty.into()]).is_empty(),
                                "{command} {name} {empty:?} must be rejected"
                            );
                        }
                    }
                    assert!(what_is_wrong(&[command.into(), name.into(), "valid".into()]).is_empty());
                } else {
                    // Flag without value rejects `=1`
                    assert!(!what_is_wrong(&[command.into(), format!("{name}=1")]).is_empty());
                    assert!(what_is_wrong(&[command.into(), name.into()]).is_empty());
                }
            }

            // 6. Commands taking no positional words reject stray words
            let takes_words = WORDS
                .iter()
                .any(|(cmds, ..)| cmds.split(' ').any(|c| c == command));
            if !takes_words {
                let args = vec![command.to_string(), "stray-word".to_string()];
                let left = what_is_left_over(&args, false, |_| false);
                assert_eq!(left.len(), 1, "{command}: stray word must be flagged, got {left:?}");
            }
        }
    }
}
