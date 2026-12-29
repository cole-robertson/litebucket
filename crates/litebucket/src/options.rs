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
    ("diff", "--db= --from= --limit# --rows --tables --to="),
    ("doctor", ""),
    ("forward", "--advertise= --listen= --prefix= --upstream="),
    ("gc-branches", "--db= --dry-run --prefix="),
    ("history", "--limit# --prefix="),
    ("import-litestream", "--force --from= --prefix= --tenant-key-id= --to= --txid#"),
    ("init", "--db= --write"),
    ("inspect", "--prefix="),
    ("log", "--branch= --db= --limit#"),
    ("mcp", "--actor= --allow-branch= --allow-db= --allow-table= --deny-table= --policy-file= --profile= --query-timeout-ms# --require-apply-token= --require-restore-token= --root= --stdio"),
    ("merge", "--base-rev= --base-txid# --db= --dry-run --expect-branch-txid# --from= --granularity= --on-conflict= --resolve= --to= --validate-sql="),
    ("pitr", "--at= --prefix= --sql= --tenant-key-id= --txid#"),
    ("playground", "--listen= --memory --prefix="),
    ("pr", "--author= --db= --dry-run --from= --granularity= --id= --on-conflict= --resolve= --shred-after --status= --title= --to= --validate-sql="),
    ("promote", "--expect-txid# --force --from= --to="),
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
    }
    wrong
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
}
