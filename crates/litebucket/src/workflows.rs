//! Local page overlays and the application workflows built on top of them.
//! Commands here run on a blocking thread, including S3 reads and child processes.

#[path = "review.rs"]
mod review;

use std::collections::BTreeMap;
use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Instant;

use clap::{Args, Parser, Subcommand, ValueEnum};
use litebucket_vfs::overlay_logic::{
    OverlayChangeset, apply_overlay_changeset, diff_overlay, freeze_overlay,
};
use litebucket_vfs::{
    OverlayOptions, OverlaySession, OverlayStore, SpeculativeRunner, parse_ttl_duration_secs,
};
use serde::Serialize;
use serde_json::json;
use sha2::{Digest, Sha256};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

#[derive(Parser)]
#[command(name = "litebucket")]
enum Workflow {
    /// Manage local, writable page deltas.
    #[command(subcommand)]
    Overlay(Overlay),
    /// Bind an isolated overlay to the current Git worktree.
    #[command(subcommand)]
    Worktree(Worktree),
    /// Pin the incident state and optionally run an application against it.
    Repro {
        #[command(flatten)]
        base: Base,
        /// Record the deployed revision without changing this checkout.
        #[arg(long)]
        sha: Option<String>,
        #[arg(long)]
        out: Option<PathBuf>,
        #[arg(last = true)]
        command: Vec<String>,
    },
    /// Run an application in isolation, freeze its changes and optionally merge.
    #[command(args_conflicts_with_subcommands = true)]
    Speculate {
        #[command(subcommand)]
        action: Option<Frozen>,
        #[command(flatten)]
        run: Run,
        /// Merge after successful process exit, invariant checks and artifact creation.
        #[arg(long)]
        apply_if_clean: bool,
    },
    /// Report migration or job impact, including before/after SQLite query plans.
    Impact {
        #[command(flatten)]
        run: Run,
        #[arg(long)]
        explain_sql: Vec<String>,
        #[arg(long, value_enum, default_value = "json")]
        format: Format,
        #[arg(long)]
        out: Option<PathBuf>,
    },
}

#[derive(Args, Default)]
struct Base {
    /// Existing local SQLite file, object prefix, or litebucket:// URL.
    #[arg(long)]
    from: Option<String>,
    #[arg(long, conflicts_with = "txid", allow_hyphen_values = true)]
    at: Option<String>,
    #[arg(long)]
    txid: Option<u64>,
}

impl Base {
    fn options(self) -> Result<OverlayOptions> {
        let source = self.from.ok_or("provide --from <prefix-or-db>")?;
        let source =
            if crate::looks_like_local_db_path(&source) || source.starts_with("litebucket://") {
                source
            } else {
                format!("litebucket://{source}")
            };
        Ok(OverlayOptions {
            source,
            txid: self.txid,
            at: self.at,
            metadata: BTreeMap::new(),
        })
    }
}

#[derive(Args, Default)]
struct Run {
    #[command(flatten)]
    base: Base,
    /// Keep the overlay at this path. Otherwise use a private temporary directory.
    #[arg(long)]
    overlay: Option<PathBuf>,
    /// A nonempty/nonzero first result indicates a violation. May be repeated.
    #[arg(long)]
    validate_sql: Vec<String>,
    #[arg(long)]
    changeset_out: Option<PathBuf>,
    #[arg(long)]
    report_md: Option<PathBuf>,
    #[arg(long)]
    report_html: Option<PathBuf>,
    #[arg(last = true)]
    command: Vec<String>,
}

#[derive(Clone, Copy, Default, ValueEnum)]
enum Format {
    #[default]
    Json,
    Md,
    Html,
}

#[derive(Subcommand)]
enum Frozen {
    /// Verify the digest before showing the captured data.
    Inspect { changeset: PathBuf },
    /// Apply verified changes inside one transaction on the original target.
    Apply {
        changeset: PathBuf,
        #[arg(long)]
        to: String,
    },
}

#[derive(Subcommand)]
enum Overlay {
    Create {
        #[command(flatten)]
        base: Base,
        #[arg(long)]
        out: PathBuf,
    },
    #[command(alias = "inspect")]
    Status {
        path: PathBuf,
    },
    Verify {
        path: PathBuf,
    },
    Checkpoint {
        path: PathBuf,
        #[arg(long)]
        name: String,
    },
    Rewind {
        path: PathBuf,
        #[arg(long)]
        name: String,
    },
    Fork {
        path: PathBuf,
        #[arg(long)]
        checkpoint: Option<String>,
        #[arg(long)]
        out: PathBuf,
    },
    Reset {
        path: PathBuf,
    },
    Diff {
        path: PathBuf,
        #[command(flatten)]
        review: Capture,
    },
    Push {
        path: PathBuf,
        #[command(flatten)]
        dest: Destination,
    },
    Materialize {
        path: PathBuf,
        #[arg(long)]
        out: PathBuf,
    },
    /// Compact unreachable page frames, retaining named checkpoints.
    Gc {
        path: PathBuf,
    },
}

#[derive(Args)]
struct Capture {
    /// Freeze the reviewed state for `speculate inspect` or `speculate apply`.
    #[arg(long)]
    changeset_out: Option<PathBuf>,
    #[arg(long, requires = "changeset_out")]
    validate_sql: Vec<String>,
}

#[derive(Args)]
struct Destination {
    #[arg(long)]
    to: String,
    #[arg(long, default_value = "24h")]
    ttl: String,
}

#[derive(Subcommand)]
enum Worktree {
    Attach(Base),
    Status,
    Env,
    Reset,
    Diff(Capture),
    Push(Destination),
    /// Detach and preserve the delta in the worktree's private Git directory.
    Detach,
}

fn emit(value: impl Serialize) -> Result<u8> {
    println!("{}", serde_json::to_string_pretty(&value)?);
    Ok(0)
}

fn status(path: &Path, store: &OverlayStore) -> Result<u8> {
    emit(json!({
        "path": path.canonicalize()?,
        "database_url": OverlaySession::url_for(path,store.header())?,
        "header": store.header(),
        "db_size_pages": store.db_size_pages(),
        "dirty_pages": store.dirty_pages().len(),
        "overlay_bytes": store.file_size()?,
        "checkpoints": store.checkpoints(),
    }))
}

fn create(path: &Path, options: OverlayOptions) -> Result<u8> {
    drop(OverlaySession::create(path, options)?);
    status(path, &OverlaySession::store(path)?)
}

fn overlay(action: Overlay) -> Result<u8> {
    match action {
        Overlay::Create { base, out } => create(&out, base.options()?),
        Overlay::Diff { path, review } => {
            let session = OverlaySession::open(path)?;
            if let Some(out) = review.changeset_out {
                let changeset = freeze_overlay(&session, &review.validate_sql)?;
                publish(&out, &serde_json::to_vec_pretty(&changeset)?)?;
                emit(&changeset.diff)?;
                if changeset.validations.iter().any(|v| !v.passed) {
                    return Err("changeset failed SQL validation".into());
                }
                Ok(0)
            } else {
                emit(diff_overlay(&session)?)
            }
        }
        Overlay::Push { path, dest } => {
            let prefix = dest.to.strip_prefix("litebucket://").unwrap_or(&dest.to);
            let ttl = parse_ttl_duration_secs(&dest.ttl)?;
            OverlaySession::open(path)?.push(prefix, ttl)?;
            emit(json!({"database_url": format!("litebucket://{prefix}"), "ttl_secs": ttl}))
        }
        Overlay::Materialize { path, out } => {
            OverlaySession::open(path)?.materialize(&out)?;
            emit(json!({"path":out}))
        }
        Overlay::Fork {
            path,
            checkpoint,
            out,
        } => {
            let original = OverlaySession::store(path)?;
            OverlaySession::url_for(&out, original.header())?;
            let fork = original.fork(&out, checkpoint.as_deref())?;
            status(&out, &fork)
        }
        Overlay::Status { ref path }
        | Overlay::Verify { ref path }
        | Overlay::Reset { ref path }
        | Overlay::Checkpoint { ref path, .. }
        | Overlay::Rewind { ref path, .. }
        | Overlay::Gc { ref path } => {
            let mut store = OverlaySession::store(path)?;
            match &action {
                Overlay::Verify { .. } => {
                    store.verify()?;
                    return emit(json!({"ok":true, "path":path}));
                }
                Overlay::Reset { .. } => store.reset()?,
                Overlay::Checkpoint { name, .. } => store.checkpoint(name)?,
                Overlay::Rewind { name, .. } => store.rewind(name)?,
                Overlay::Gc { .. } => store.gc()?,
                _ => {}
            }
            status(path, &store)
        }
    }
}

fn git(args: &[&str]) -> Result<String> {
    let output = Command::new("git").args(args).output()?;
    if !output.status.success() {
        return Err(String::from_utf8_lossy(&output.stderr).into_owned().into());
    }
    Ok(String::from_utf8(output.stdout)?
        .trim_end_matches(['\r', '\n'])
        .to_owned())
}

fn worktree(action: Worktree) -> Result<u8> {
    // Each linked worktree has its own Git directory. Hash the full reference so
    // branch names never become paths, and switching branches cannot reuse a pin.
    let branch = git(&["symbolic-ref", "-q", "HEAD"])
        .or_else(|_| git(&["rev-parse", "--verify", "HEAD"]))?;
    let path = PathBuf::from(git(&["rev-parse", "--absolute-git-dir"])?)
        .join(format!("litebucket-{:x}.lbo", Sha256::digest(&branch)));
    match action {
        Worktree::Attach(base) => {
            let mut options = base.options()?;
            options.metadata.insert(
                "worktree_path".into(),
                git(&["rev-parse", "--show-toplevel"])?,
            );
            options.metadata.insert(
                "branch".into(),
                branch.trim_start_matches("refs/heads/").into(),
            );
            // New repositories may have an unborn branch.
            if let Ok(sha) = git(&["rev-parse", "--verify", "HEAD"]) {
                options.metadata.insert("git_sha".into(), sha);
            }
            create(&path, options)
        }
        Worktree::Status => overlay(Overlay::Status { path }),
        Worktree::Env => {
            let store = OverlaySession::store(&path)?;
            let url = OverlaySession::url_for(&path, store.header())?;
            println!("export DATABASE_URL='{}'", url.replace('\'', "'\\''"));
            println!("export LITEBUCKET_SPECULATIVE=1");
            Ok(0)
        }
        Worktree::Reset => overlay(Overlay::Reset { path }),
        Worktree::Diff(review) => overlay(Overlay::Diff { path, review }),
        Worktree::Push(dest) => overlay(Overlay::Push { path, dest }),
        Worktree::Detach => {
            let _lock = OverlaySession::store(&path)?;
            let detached = path.with_file_name(format!("detached-{}.lbo", uuid::Uuid::new_v4()));
            fs::rename(&path, &detached)?;
            emit(json!({"detached":detached}))
        }
    }
}

/// Never follow a symlink, truncate a live database, or expose a partially written changeset.
fn publish(path: &Path, bytes: &[u8]) -> Result<()> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let mut file = tempfile::NamedTempFile::new_in(parent)?;
    file.write_all(bytes)?;
    file.as_file().sync_all()?;
    file.persist_noclobber(path)?;
    #[cfg(unix)]
    fs::File::open(parent)?.sync_all()?;
    Ok(())
}

fn frozen(action: Frozen) -> Result<u8> {
    let path = match &action {
        Frozen::Inspect { changeset } | Frozen::Apply { changeset, .. } => changeset,
    };
    let changeset: OverlayChangeset =
        serde_json::from_reader(io::BufReader::new(fs::File::open(path)?))?;
    if !changeset.verify_digest() {
        return Err("changeset digest mismatch".into());
    }
    match action {
        Frozen::Inspect { .. } => emit(changeset),
        Frozen::Apply { to, .. } => emit(apply_overlay_changeset(&to, &changeset)?),
    }
}

// In the CLI process, the only child of repro/speculate/impact is the user command.
// These are OS-reported block operations. Remote request counters belong to review_vfs.
fn child_io() -> serde_json::Value {
    #[cfg(unix)]
    {
        let mut usage = std::mem::MaybeUninit::<libc::rusage>::uninit();
        // SAFETY: getrusage initializes the entire output on success.
        if unsafe { libc::getrusage(libc::RUSAGE_CHILDREN, usage.as_mut_ptr()) } == 0 {
            // SAFETY: checked the return code above.
            let usage = unsafe { usage.assume_init() };
            return json!({"input_blocks": usage.ru_inblock, "output_blocks": usage.ru_oublock});
        }
    }
    serde_json::Value::Null
}

#[derive(Default)]
struct Output {
    format: Format,
    path: Option<PathBuf>,
    explain: Vec<String>,
    apply: bool,
}

fn execute(kind: &str, run: Run, options: OverlayOptions, output: Output) -> Result<u8> {
    if run.command.is_empty() && kind != "repro" {
        return Err("provide an application command after --".into());
    }
    let temporary;
    let path = match &run.overlay {
        Some(path) => path.clone(),
        None => {
            temporary = tempfile::tempdir()?;
            temporary.path().join("working.lbo")
        }
    };
    let started = Instant::now();
    let session = OverlaySession::create(&path, options)?;
    let mount_us = started.elapsed().as_micros();
    let header = session.header();
    let started = Instant::now();
    let mut exit_code = 0;
    let session = if let Some((program, args)) = run.command.split_first() {
        let mut command = Command::new(program);
        // Keep stdout reserved for machine-readable reports.
        command.args(args).stdout(io::stderr());
        let result = SpeculativeRunner::new(session).run(&mut command)?;
        if !result.success() {
            eprintln!("application exited with {result}, reporting only");
            exit_code = crate::exit_status_to_code(result);
        }
        let reopened = OverlaySession::open(&path)?;
        if header != reopened.header() {
            return Err("overlay base changed while application ran".into());
        }
        reopened
    } else {
        session
    };
    let command_us = started.elapsed().as_micros();
    let started = Instant::now();
    let changeset = freeze_overlay(&session, &run.validate_sql)?;
    let freeze_us = started.elapsed().as_micros();
    let review = review::Review::new(
        kind,
        &session,
        &changeset,
        &output.explain,
        exit_code,
        json!({
            "path": run.overlay, "database_url": run.overlay.as_ref().map(|_| session.url()),
            "overlay_bytes":fs::metadata(&path)?.len(), "dirty_pages":session.dirty_pages().len(),
            "mount_us": mount_us, "application_and_reopen_us":command_us, "freeze_us":freeze_us,
            "child_io": (!run.command.is_empty()).then(child_io),
        }),
    )?;
    if exit_code == 0
        && let Some(path) = &run.changeset_out
    {
        publish(path, &serde_json::to_vec_pretty(&changeset)?)?;
    }
    if let Some(path) = &run.report_md {
        publish(path, review.render(Format::Md)?.as_bytes())?;
    }
    if let Some(path) = &run.report_html {
        publish(path, review.render(Format::Html)?.as_bytes())?;
    }
    let rendered = review.render(output.format)?;
    if let Some(path) = &output.path {
        publish(path, rendered.as_bytes())?;
    } else {
        println!("{rendered}");
    }
    if exit_code != 0 {
        return Ok(exit_code);
    }
    review.check_plans()?;
    if !changeset.validations.iter().all(|v| v.passed) {
        return Err("SQL validation failed, no changes applied".into());
    }
    if output.apply {
        drop(session);
        let applied = apply_overlay_changeset(&header.source, &changeset)?;
        eprintln!("Applied {}", serde_json::to_string(&applied)?);
    }
    Ok(0)
}

pub(super) fn dispatch(args: &[String]) -> Result<u8> {
    let workflow = match Workflow::try_parse_from(
        std::iter::once("litebucket").chain(args.iter().map(String::as_str)),
    ) {
        Ok(workflow) => workflow,
        Err(err) => {
            err.print()?;
            return Ok(err.exit_code() as u8);
        }
    };
    match workflow {
        Workflow::Overlay(action) => overlay(action),
        Workflow::Worktree(action) => worktree(action),
        Workflow::Speculate {
            action: Some(action),
            ..
        } => frozen(action),
        Workflow::Speculate {
            action: None,
            mut run,
            apply_if_clean,
        } => {
            let options = std::mem::take(&mut run.base).options()?;
            execute(
                "speculate",
                run,
                options,
                Output {
                    apply: apply_if_clean,
                    ..Output::default()
                },
            )
        }
        Workflow::Impact {
            mut run,
            format,
            explain_sql,
            out,
        } => {
            let options = std::mem::take(&mut run.base).options()?;
            execute(
                "impact",
                run,
                options,
                Output {
                    format,
                    path: out,
                    explain: explain_sql,
                    apply: false,
                },
            )
        }
        Workflow::Repro {
            base,
            sha,
            out,
            command,
        } => {
            if base.txid.is_none() && base.at.is_none() {
                return Err("repro requires --at or --txid".into());
            }
            let mut options = base.options()?;
            if let Some(sha) = sha {
                options.metadata.insert("git_sha".into(), sha);
            }
            if let Some(at) = &options.at {
                options.metadata.insert("repro_at".into(), at.clone());
            }
            let path =
                out.unwrap_or_else(|| PathBuf::from(format!("repro-{}.lbo", uuid::Uuid::new_v4())));
            execute(
                "repro",
                Run {
                    overlay: Some(path),
                    command,
                    ..Run::default()
                },
                options,
                Output::default(),
            )
        }
    }
}

pub(super) fn litebucket_scheme(url: &str) -> bool {
    url.trim()
        .split_once("://")
        .is_some_and(|(scheme, _)| scheme.eq_ignore_ascii_case("litebucket"))
}

// This is a routing guard, not the URI parser. Send case variants and malformed keys
// to the strict overlay parser so they can never degrade into a writable cloud prefix.
pub(super) fn is_overlay(url: &str) -> bool {
    litebucket_scheme(url)
        && url.split_once(['?', '#']).is_some_and(|(_, query)| {
            query.split(['&', ';', '?', '#']).any(|param| {
                let key = param.split('=').next().unwrap_or_default().trim();
                key.contains('%') || key.to_ascii_lowercase().starts_with("overlay")
            })
        })
}

pub(super) fn env_overlay() -> Option<String> {
    crate::env_non_empty("DATABASE_URL").filter(|url| is_overlay(url))
}
