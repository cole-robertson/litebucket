//! One typed review for JSON, Markdown and self-contained HTML.
//! Treat names, row values, DDL, plans and application errors as untrusted content.

use std::collections::BTreeSet;
use std::fmt::Write;

use litebucket_vfs::{OverlayChangeset, OverlayHeader, OverlaySession, VfsStats};
use rusqlite::Connection;
use serde::Serialize;
use serde_json::Value;

use super::{Format, Result};

#[derive(Serialize)]
struct Plan {
    steps: Vec<String>,
    error: Option<String>,
}

impl Plan {
    fn read(conn: &Connection, sql: &str) -> Self {
        let query = || -> Result<Vec<String>> {
            // EXPLAIN is prepared, never execute the user's query. Unbound parameters are NULL.
            let mut statement = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?;
            if !statement.readonly() || statement.is_explain() != 2 {
                return Err("expected a read-only query".into());
            }
            let mut rows = statement.raw_query();
            let mut steps = Vec::new();
            while let Some(row) = rows.next()? {
                steps.push(row.get(3)?);
            }
            Ok(steps)
        };
        match query() {
            Ok(steps) => Self { steps, error: None },
            Err(err) => Self {
                steps: vec![],
                error: Some(err.to_string()),
            },
        }
    }

    fn count(&self, prefix: &str) -> usize {
        self.steps.iter().filter(|s| s.starts_with(prefix)).count()
    }
}

#[derive(Serialize)]
struct Comparison<'a> {
    sql: &'a str,
    before: Plan,
    after: Plan,
    possible_regression: bool,
}

impl<'a> Comparison<'a> {
    fn new(session: &OverlaySession, sql: &'a str) -> Self {
        let before = Plan::read(session.base_conn(), sql);
        let after = Plan::read(session.conn(), sql);
        // Plan text is a signal for review, not measured execution time. Preserve every step.
        let possible_regression = before.error.is_none()
            && (after.error.is_some()
                || after.count("SCAN ") > before.count("SCAN ")
                || after.count("SEARCH ") < before.count("SEARCH ")
                || after.count("USE TEMP B-TREE") > before.count("USE TEMP B-TREE"));
        Self {
            sql,
            before,
            after,
            possible_regression,
        }
    }
}

fn escape(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

#[derive(Serialize)]
pub(super) struct Review<'a> {
    title: &'static str,
    base: OverlayHeader,
    overlay: Value,
    review_vfs: VfsStats,
    sha256: &'a str,
    application_exit_code: u8,
    apply_ready: bool,
    apply_blockers: &'a [String],
    validations_passed: bool,
    diff: &'a litebucket_vfs::OverlayDiff,
    validations: &'a [litebucket_vfs::ValidationResult],
    outbox: &'a [Value],
    query_plans: Vec<Comparison<'a>>,
}

impl<'a> Review<'a> {
    pub(super) fn new(
        kind: &str,
        session: &OverlaySession,
        changeset: &'a OverlayChangeset,
        explain: &'a [String],
        application_exit_code: u8,
        overlay: Value,
    ) -> Result<Self> {
        let mut query_plans = Vec::new();
        for sql in explain {
            // Reject PRAGMA even before prepare, since some pragmas take effect at prepare time.
            if !matches!(
                sql.split_whitespace()
                    .next()
                    .unwrap_or_default()
                    .to_ascii_uppercase()
                    .as_str(),
                "SELECT" | "WITH" | "VALUES"
            ) {
                return Err("--explain-sql expects a SELECT, WITH or VALUES query".into());
            }
            query_plans.push(Comparison::new(session, sql));
        }
        Ok(Self {
            title: match kind {
                "impact" => "PR Data Impact",
                "repro" => "Incident Reproduction",
                _ => "Blast Radius Report",
            },
            base: session.header(),
            overlay,
            review_vfs: session.stats(),
            sha256: &changeset.sha256,
            application_exit_code,
            apply_ready: application_exit_code == 0 && changeset.is_clean(),
            apply_blockers: &changeset.apply_blockers,
            validations_passed: changeset.validations.iter().all(|v| v.passed),
            diff: &changeset.diff,
            validations: &changeset.validations,
            outbox: &changeset.outbox,
            query_plans,
        })
    }

    pub(super) fn check_plans(&self) -> Result<()> {
        if self
            .query_plans
            .iter()
            .any(|p| p.before.error.is_some() && p.after.error.is_some())
        {
            return Err("query could not be planned on either database, see report".into());
        }
        Ok(())
    }

    pub(super) fn render(&self, format: Format) -> Result<String> {
        if matches!(format, Format::Json) {
            return Ok(serde_json::to_string_pretty(self)?);
        }
        let html = matches!(format, Format::Html);
        let mut body = if html {
            format!(
                r#"<!doctype html><html lang="en"><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta http-equiv="Content-Security-Policy" content="default-src 'none';style-src 'unsafe-inline'">
<title>{}</title><style>
:root{{color-scheme:light dark;font:16px/1.5 system-ui}}body{{max-width:62rem;margin:3rem auto;padding:0 1rem}}
pre{{padding:1em;background:rgba(127,127,127,.09);overflow:auto}}summary{{cursor:pointer;font-weight:600}}
details{{padding:1em 0;border-top:1px solid gray}}h1{{line-height:1.15}}
table{{border-collapse:collapse;width:100%;margin:1.5em 0}}th,td{{text-align:left;padding:.4em;border-bottom:1px solid #8887;overflow-wrap:anywhere}}
</style><body><h1>{}</h1>"#,
                self.title, self.title
            )
        } else {
            format!("# {}\n\n", self.title)
        };
        let rows = &self.diff.logical.row_diffs;
        let summary = format!(
            "Application exit code {}. {} inserted, {} updated, {} deleted. {} schema changes, {} queued effects, {} possible query plan regressions.\n\nSQL checks {}. {}.\n\n{} dirty pages, {} bytes on disk. Base transaction {}.",
            self.application_exit_code,
            rows.iter().map(|d| d.inserted).sum::<usize>(),
            rows.iter().map(|d| d.modified).sum::<usize>(),
            rows.iter().map(|d| d.deleted).sum::<usize>(),
            self.diff.schema.len(),
            self.outbox.len(),
            self.query_plans
                .iter()
                .filter(|p| p.possible_regression)
                .count(),
            if self.validations.is_empty() {
                "not requested"
            } else if self.validations_passed {
                "passed"
            } else {
                "failed"
            },
            if self.apply_ready {
                "Eligible for merge review"
            } else {
                "Automatic apply blocked"
            },
            self.overlay["dirty_pages"],
            self.overlay["overlay_bytes"],
            self.base.base_txid
        );
        if html {
            body.push_str(&format!("<p>{}</p>", summary.replace("\n\n", "</p><p>")));
        } else {
            body.push_str(&format!("{summary}\n\n"));
        }
        if !rows.is_empty() {
            body.push_str("<table><thead><tr><th>Table</th><th>Inserted</th><th>Updated</th><th>Deleted</th><th>Updated columns</th></tr></thead><tbody>\n");
            for row in rows {
                let columns = row
                    .changes
                    .iter()
                    .flat_map(|r| r.changed_columns.iter().map(String::as_str))
                    .collect::<BTreeSet<_>>()
                    .into_iter()
                    .collect::<Vec<_>>()
                    .join(", ");
                writeln!(
                    body,
                    "<tr><td>{}</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td></tr>",
                    escape(&row.table),
                    row.inserted,
                    row.modified,
                    row.deleted,
                    escape(&columns)
                )?;
            }
            body.push_str("</tbody></table>\n\n");
        }
        // GitHub and browsers both support disclosure widgets. HTML-escape every data field,
        // including Markdown terminators and tag-like values inside JSON strings.
        let mut section = |name: &str, text: String| {
            let safe = escape(&text);
            body.push_str(&format!(
                "<details><summary>{name}</summary>\n<pre>{safe}</pre>\n</details>\n\n"
            ));
        };
        section(
            "Tables",
            serde_json::to_string_pretty(&self.diff.logical.changed_tables)?,
        );
        section("Schema", serde_json::to_string_pretty(&self.diff.schema)?);
        section("Rows and columns", serde_json::to_string_pretty(rows)?);
        section(
            "SQL checks",
            serde_json::to_string_pretty(self.validations)?,
        );
        section(
            "Apply blockers",
            serde_json::to_string_pretty(self.apply_blockers)?,
        );
        section(
            "Deferred effects",
            serde_json::to_string_pretty(self.outbox)?,
        );
        section(
            "Query plans",
            serde_json::to_string_pretty(&self.query_plans)?,
        );
        section(
            "Base and changeset",
            serde_json::to_string_pretty(&(&self.base, self.sha256))?,
        );
        section(
            "Overlay and review I/O",
            serde_json::to_string_pretty(&(&self.overlay, &self.review_vfs))?,
        );
        if html {
            body.push_str("</body></html>");
        }
        Ok(body)
    }
}
