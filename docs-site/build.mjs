// Static site generator for litebucket.dev (sibling of tenanted.dev).
// Writes a single self-contained index.html (CSS, JS, search index inlined; code highlighted at
// build time with Shiki) plus favicon.svg, og-image.png and _headers into this directory.
//
// Usage:  npm install && npm run build      Deploy:  wrangler pages deploy docs-site
//
// Every API, flag, default and env var below was checked against:
//   laravel-rust-pkg/laravel-litebucket/src/lib.rs        (== laravel-litebucket 0.5.3 on crates.io)
//   crates/litebucket/src/bin/litebucket.rs               (litebucket CLI 0.3.2)
//   crates/litebucket-cas/src/client.rs, crates/litebucket-vfs/src/{vfs,crypto,ops,disk_cache}.rs

import { cpSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { createHighlighter } from 'shiki';

const here = dirname(fileURLToPath(import.meta.url));

const SITE = 'https://litebucket.dev';
const VERSION = '0.8.2'; // laravel-litebucket
const CLI_VERSION = '0.6.2'; // litebucket
const GEM_VERSION = '0.6.2'; // litebucket RubyGem
const NODE_VERSION = '0.6.2'; // litebucket for Node.js
const PYTHON_VERSION = '0.6.2'; // litebucket for Python
const LINKS = {
  demo: 'https://demo.litebucket.dev',
  github: 'https://github.com/cole-robertson/litebucket',
  crates: 'https://crates.io/crates/laravel-litebucket',
  cratesCli: 'https://crates.io/crates/litebucket',
  rubygems: 'https://rubygems.org/gems/litebucket',
  // Not on npm or PyPI yet: the files are attached to each release.
  releases: 'https://github.com/cole-robertson/litebucket/releases/latest',
  docsrs: 'https://docs.rs/laravel-litebucket',
  tenanted: 'https://tenanted.dev',
  laravelRust: 'https://github.com/laravel/rust-framework',
  blog: '/blog/why-litebucket/',
  playground: '/playground/',
  agents: '/agents/',
};

// ---------- helpers ----------
const esc = (s) => String(s).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
const strip = (s) => s.replace(/<[^>]+>/g, ' ').replace(/&lt;/g, '<').replace(/&gt;/g, '>').replace(/&amp;/g, '&').replace(/&quot;/g, '"').replace(/&nbsp;/g, ' ').replace(/\s+/g, ' ').trim();

const highlighter = await createHighlighter({
  themes: ['vitesse-dark'],
  langs: ['rust', 'bash', 'dotenv', 'yaml', 'toml', 'javascript', 'python', 'ruby'],
});
const LANG_LABEL = { rust: 'Rust', bash: 'Shell', dotenv: '.env', yaml: 'YAML', toml: 'TOML', javascript: 'JavaScript', python: 'Python', ruby: 'Ruby', text: 'Text' };

const ICON = {
  sun: '<svg viewBox="0 0 20 20" aria-hidden="true"><circle cx="10" cy="10" r="3.5"/><path d="M10 1.5v2M10 16.5v2M1.5 10h2M16.5 10h2M4 4l1.4 1.4M14.6 14.6 16 16M4 16l1.4-1.4M14.6 5.4 16 4"/></svg>',
  moon: '<svg viewBox="0 0 20 20" aria-hidden="true"><path d="M16.5 12.3A7 7 0 0 1 7.7 3.5a7 7 0 1 0 8.8 8.8Z"/></svg>',
  menu: '<svg viewBox="0 0 20 20" aria-hidden="true"><path d="M3 6h14M3 10h14M3 14h14"/></svg>',
  close: '<svg viewBox="0 0 20 20" aria-hidden="true"><path d="M5 5l10 10M15 5 5 15"/></svg>',
  search: '<svg viewBox="0 0 20 20" aria-hidden="true"><circle cx="9" cy="9" r="5.5"/><path d="m13 13 4 4"/></svg>',
  github: '<svg viewBox="0 0 16 16" aria-hidden="true" class="fill"><path d="M8 0C3.58 0 0 3.58 0 8c0 3.54 2.29 6.53 5.47 7.59.4.07.55-.17.55-.38 0-.19-.01-.82-.01-1.49-2.01.37-2.53-.49-2.69-.94-.09-.23-.48-.94-.82-1.13-.28-.15-.68-.52-.01-.53.63-.01 1.08.58 1.23.82.72 1.21 1.87.87 2.33.66.07-.52.28-.87.51-1.07-1.78-.2-3.64-.89-3.64-3.95 0-.87.31-1.59.82-2.15-.08-.2-.36-1.02.08-2.12 0 0 .67-.21 2.2.82.64-.18 1.32-.27 2-.27.68 0 1.36.09 2 .27 1.53-1.04 2.2-.82 2.2-.82.44 1.1.16 1.92.08 2.12.51.56.82 1.27.82 2.15 0 3.07-1.87 3.75-3.65 3.95.29.25.54.73.54 1.48 0 1.07-.01 1.93-.01 2.2 0 .21.15.46.55.38A8.013 8.013 0 0 0 16 8c0-4.42-3.58-8-8-8Z"/></svg>',
  arrow: '<svg viewBox="0 0 16 16" aria-hidden="true" class="arrow"><path d="M3 8h10M9 4l4 4-4 4"/></svg>',
  ext: '<svg viewBox="0 0 16 16" aria-hidden="true" class="ext"><path d="M6 3h7v7M13 3 4 12"/></svg>',
  crate: '<svg viewBox="0 0 20 20" aria-hidden="true"><path d="M10 2 3 5.5v9L10 18l7-3.5v-9L10 2Z"/><path d="M3 5.5 10 9l7-3.5M10 9v9"/></svg>',
};

// Three stacked "pages" narrowing into a bucket: accent = the live page cache, below = durable layers.
const LOGO = `<svg class="logo" viewBox="0 0 24 24" aria-hidden="true"><rect x="2" y="2.5" width="20" height="5.5" rx="2" fill="var(--accent)"/><rect x="3.75" y="9.75" width="16.5" height="5.5" rx="2" fill="currentColor" opacity=".9"/><rect x="5.5" y="17" width="13" height="5" rx="2" fill="currentColor" opacity=".38"/></svg>`;
const TENANTED_LOGO = `<svg viewBox="0 0 24 24" aria-hidden="true"><rect x="2" y="2" width="9" height="9" rx="2.2" fill="currentColor" opacity=".9"/><rect x="13" y="2" width="9" height="9" rx="2.2" fill="currentColor" opacity=".35"/><rect x="2" y="13" width="9" height="9" rx="2.2" fill="currentColor" opacity=".35"/><rect x="13" y="13" width="9" height="9" rx="2.2" fill="#dc2626"/></svg>`;

function code(src, lang = 'text', filename) {
  const text = src.replace(/^\n/, '').replace(/\s+$/, '');
  const l = lang;
  const known = highlighter.getLoadedLanguages().includes(l);
  const html = highlighter.codeToHtml(text, { lang: known ? l : 'text', theme: 'vitesse-dark' })
    .replace(/ style="[^"]*"/, ''); // drop inline bg; CSS owns the panel
  const label = filename || LANG_LABEL[l] || l;
  return `<figure class="code" data-lang="${esc(l)}"><figcaption><span class="name"><span class="dots" aria-hidden="true"><i></i><i></i><i></i></span>${esc(label)}</span><button class="copy" type="button" aria-label="Copy code"><svg viewBox="0 0 16 16" aria-hidden="true"><rect x="5" y="5" width="8.5" height="8.5" rx="1.5"/><path d="M10.5 5V3.5A1.5 1.5 0 0 0 9 2H3.5A1.5 1.5 0 0 0 2 3.5V9a1.5 1.5 0 0 0 1.5 1.5H5"/></svg><span>Copy</span></button></figcaption>${html}</figure>`;
}

let tabGroup = 0;
function tabs(items) {
  const g = ++tabGroup;
  const btns = items.map((t, i) => `<button type="button" role="tab" id="tab-${g}-${i}" aria-controls="panel-${g}-${i}" aria-selected="${i === 0}"${i ? ' tabindex="-1"' : ''}>${esc(t.label)}</button>`).join('');
  const panels = items.map((t, i) => `<div class="tab-panel" role="tabpanel" id="panel-${g}-${i}" aria-labelledby="tab-${g}-${i}"${i ? ' hidden' : ''}>${code(t.code, t.lang, t.file)}</div>`).join('');
  return `<div class="tabs" data-tabs><div class="tablist" role="tablist" aria-label="Example">${btns}</div>${panels}</div>`;
}

const h3 = (id, html) => `<h3 id="${id}"><a class="anchor" href="#${id}" aria-hidden="true" tabindex="-1">#</a>${html}</h3>`;
const table = (head, rows) => `<div class="table-wrap"><table><thead><tr>${head.map((h) => `<th>${h}</th>`).join('')}</tr></thead><tbody>${rows.map((r) => `<tr>${r.map((c, i) => `<td data-label="${esc(strip(head[i]))}">${c}</td>`).join('')}</tr>`).join('')}</tbody></table></div>`;
const callout = (title, html, kind = '') => `<aside class="callout ${kind}"><div class="callout-title">${title}</div>${html}</aside>`;
const ext = (href, label) => `<a href="${href}" rel="noopener">${label}</a>`;

// ---------- code samples (all symbols exist in laravel-litebucket 0.5.0) ----------
const SNIP_MAIN = `
use std::process::ExitCode;
use laravel_litebucket::prelude::*;

fn main() -> ExitCode {
    laravel::Application::configure()
        .with_litebucket()
        .with_routing(|routing, _| {
            routing.health("/up");
            routing.routes(|route| {
                route.get("/posts", list_posts);
                route.post("/posts", create_post);
            });
        })
        .run()
}`;

const SNIP_NODE_HERO = `
import { LocalBranchRepo } from 'litebucket';
import { withBranch, openScopedDatabase, deferSideEffect } from 'litebucket/adapters';

// Local Native Branching — ZERO S3 credentials, CoW reflinks, column-level 3-way SQL merge!
const { repo } = LocalBranchRepo.init('./app.sqlite3');
repo.branch('agent-a', { ttlSeconds: 3600 });
await withBranch('agent-a', async () => {
  const db = openScopedDatabase(repo);
  db.exec("UPDATE deals SET stage = 'won', amount = 1500 WHERE id = 1");
  deferSideEffect(db, 'send_receipt', { dealId: 1 }); // deferred until merge!
  db.close();
});
const pr = repo.createPr('agent-a', { title: 'Close deal #1', author: 'sales-bot' });
repo.mergePr(pr.id, { granularity: 'column', validateSql: ['SELECT COUNT(*) FROM deals WHERE amount <= 0'], shredAfter: true });`;

const SNIP_PYTHON_HERO = `
import litebucket
from litebucket.adapters import branch_context, open_scoped_database, defer_side_effect

# Local Native Branching (ZERO S3 creds!) — swap to AgentCheckpointStore("prod/main") for Cloud VFS
repo, _ = litebucket.LocalBranchRepo.init("./app.sqlite3")
repo.branch("agent-sales", ttl_seconds=3600)
with branch_context("agent-sales"):
    conn = open_scoped_database(repo)
    conn.execute("UPDATE deals SET stage = 'won', amount = 1500 WHERE id = 1")
    defer_side_effect(conn, "notify_crm", {"deal_id": 1})
    conn.commit()
    conn.close()
pr = repo.create_pr("agent-sales", title="Close deal #1", author="sales-agent")
repo.merge_pr(pr["id"], granularity="column", validate_sql=["SELECT COUNT(*) FROM deals WHERE amount <= 0"], shred_after=True)`;

const SNIP_RAILS_HERO = `
# Gemfile: gem "litebucket", "~> 0.6.2"
# 1. Local Native Branching (0 S3 creds): LiteBucket::LocalRepo.init("storage/app.sqlite3")
# 2. Optional S3/R2 WAL Replication (VPS/Kamal): cmd: bundle exec litebucket-replicate
# 3. Direct Cloud VFS (zero local SQLite files): DATABASE_URL=litebucket://...
production:
  primary:
    <<: *default
    database: <%= LiteBucket.database_uri_from_env("myapp/primary") %>
  cache:
    <<: *default
    database: <%= LiteBucket.cache_database_uri_from_env("myapp/cache") %>
    migrations_paths: db/cache_migrate
  queue:
    <<: *default
    database: <%= LiteBucket.queue_database_uri_from_env("myapp/queue") %>
    migrations_paths: db/queue_migrate
  cable:
    <<: *default
    database: <%= LiteBucket.cable_database_uri_from_env("myapp/cable") %>
    migrations_paths: db/cable_migrate`;

const SNIP_GIT_SQLITE_CLI = `
# Local Native Branching (ZERO S3 creds, CoW reflinks, immutable changesets, surgical recovery & MCP!)
litebucket init   ./app.sqlite3
litebucket branch ./app.sqlite3 --to billing-preview --ttl 1h
litebucket diff   ./app.sqlite3 --from main --to billing-preview --rows
litebucket changeset create   ./app.sqlite3 --from billing-preview --to main
litebucket changeset validate ./app.sqlite3 --id cs-... --validate-sql "SELECT COUNT(*) FROM deals WHERE amount <= 0"
litebucket changeset apply    ./app.sqlite3 --id cs-...
litebucket recover ./app.sqlite3 --from-rev rev-... --table railcars

# Scoped SQLite MCP Server (least-privilege profiles + real SQLite C authorizer)
litebucket mcp --stdio --root ./storage --profile sandbox --allow-db acme

# Or the EXACT same merge engine on S3/R2 Cloud VFS (zero-copy snapshot branching)
litebucket branch --from prod/main --to previews/pr-42 --ttl 24h
litebucket merge  --from agents/worker-b --to prod/main --granularity column --on-conflict fail`;

const SNIP_USING = `
use laravel_litebucket::prelude::*;

laravel::Application::configure()
    .with_litebucket_using(|b| {
        b.sync_mode(SyncMode::Batched)
            .ram_cache_mb(128)
            .warmup(WarmupMode::Auto)
            .write_lease(true)
            .compact_every(16);
    })
    .with_routing(|routing, _| { /* ... */ })
    .run()`;

const SNIP_ENV_QUICK = `
# Ephemeral Cloud VFS: set DATABASE_URL (dev/tests stay on sqlite://storage/dev.sqlite3)
DATABASE_URL=litebucket://prod/main

# 3 required bucket vars for AWS S3 (add AWS_ENDPOINT_URL for Cloudflare R2 / MinIO;
# on Laravel Cloud, attach an Object Storage bucket and set 0 S3 env vars).
# Already using AWS_* for SES/uploads? Set LITEBUCKET_ACCESS_KEY_ID / LITEBUCKET_SECRET_ACCESS_KEY
# instead — LITEBUCKET_* always takes precedence over AWS_*.
LITEBUCKET_BUCKET=my-app-sqlite
AWS_ACCESS_KEY_ID=<ACCESS_KEY_ID>
AWS_SECRET_ACCESS_KEY=<SECRET_ACCESS_KEY>`;

const SNIP_TENANCY = `
use laravel_litebucket::prelude::*;
use laravel_tenanted::WithTenancy;

laravel::Application::configure()
    .with_litebucket()
    .with_tenancy_using(|t| {
        t.litebucket()
            .subdomain("example.com");
    })
    .with_routing(|routing, _| { /* ... */ })
    .run()`;

const SNIP_METRICS = `
async fn metrics() -> ([(laravel::http::header::HeaderName, &'static str); 1], String) {
    (
        [(laravel::http::header::CONTENT_TYPE, "text/plain; version=0.0.4; charset=utf-8")],
        laravel_litebucket::metrics_prometheus(),
    )
}

// routing.routes(|route| { route.get("/metrics", metrics); });`;

const SNIP_FLUSH = `
use laravel::db;

db::query!("INSERT INTO payments (order_id, cents) VALUES ({order_id}, {cents})")
    .insert()
    .await?;

// Durable in the bucket before we respond. Everything else stays sub-millisecond.
laravel_litebucket::flush_db().await?;`;

const SNIP_RETRY = `
use laravel_litebucket::with_retry;

// Strict mode with several writers: on SQLITE_BUSY / 412 it catches up and retries.
// Setting a value may run twice, counting up may not.
with_retry(3, || async {
    db::query!("UPDATE orders SET status = 'paid' WHERE id = 1").statement().await
})
.await?;`;

// ---------- sections ----------
const SECTIONS = [];
const section = (id, nav, kicker, title, lede, body) => SECTIONS.push({ id, nav, kicker, title, lede, body });

section('quick-start', 'Quick start', 'Quick start', 'Up and running in <em>one line</em>.',
  'Add the crate, call <code>.with_litebucket()</code>, attach a bucket. Your existing queries, transactions and migrations now run on durable object storage.',
  `
${h3('install', 'Install')}
${code(`
cargo add laravel-litebucket

# Optional: the standalone ops CLI
cargo install litebucket

# Optional: coding-agent skill (version-matched docs + rules)
npx skills@latest add cole-robertson/litebucket --skill laravel-litebucket`, 'bash')}

${h3('enable', 'Enable it')}
<p>Import the <code>WithLiteBucket</code> trait and add one line to <code>Application::configure()</code>:</p>
${code(SNIP_MAIN, 'rust', 'src/main.rs')}
<p><code>.with_litebucket()</code> registers a service provider that:</p>
<ul>
  <li>Always registers <code>litebucket</code> as a named SQLite VFS, so explicit <code>?vfs=litebucket</code> URLs work next to a central Postgres or local database.</li>
  <li>Uses standard <strong><code>DATABASE_URL=litebucket://&lt;prefix&gt;</code></strong> (or <code>DB_CONNECTION=litebucket</code>) — zero custom mode flags, zero heuristics. Local <code>sqlite://...</code> URLs stay plain local SQLite with production WAL pragmas (safe for dev, tests, and apps with an <code>AWS_BUCKET</code> for file uploads). When <code>DATABASE_URL=litebucket://prod/main</code> is set, it translates the URL automatically, enables the in-process <strong>Cloud VFS</strong>, sets the default prefix for Artisan commands, and <strong>fails fast at boot</strong> if bucket credentials are missing. For persistent VPS disks, keep local SQLite and run <code>litebucket replicate</code>.</li>
  <li>Registers the <a href="#artisan">14 <code>sqlite:*</code> Artisan commands</a> (including <code>sqlite:branch</code>, <code>sqlite:repair</code>, and <code>sqlite:verify</code>).</li>
  <li>Uploads the staged commits and releases the write leases when the web server gets <code>SIGTERM</code> (up to v0.8.0, the last commits could still be lost). Give the container enough time for that.</li>
  <li>Prepends <a href="#write-forwarding"><code>WriteForwardingMiddleware</code></a> when <code>LITEBUCKET_ADVERTISE_ADDR</code> is set.</li>
</ul>
<p>Postgres and MySQL connections are never touched.</p>

${h3('customize', 'Customize fluently')}
<p>Prefer code over env vars? <code>.with_litebucket_using</code> hands you a <code>LiteBucketBuilder</code>. It starts from the environment, so anything you don't set keeps its env value or default.</p>
${code(SNIP_USING, 'rust', 'src/main.rs')}
${table(['Builder method', 'Default', 'What it controls'], [
  ['<code>sync_mode(SyncMode)</code>', '<code>Batched</code>', '<a href="#writes">Batched or Strict</a> commits. Env: <code>LITEBUCKET_SYNC_MODE</code>.'],
  ['<code>write_lease(bool)</code>', '<code>true</code>', 'Fenced single-writer lease in <code>write_lock.json</code>. Env: <code>LITEBUCKET_WRITE_LEASE</code>.'],
  ['<code>ram_cache_mb(usize)</code>', '<code>64</code>', 'Process-wide shared L1 RAM page cache budget across all open DBs/tenants; <code>0</code> disables. Env: <code>LITEBUCKET_RAM_CACHE_MB</code>.'],
  ['<code>disk_cache_mb(usize)</code>', '<code>0</code> cloud / <code>64</code> VPS', 'Process-wide shared L2 NVMe page cache budget across all open DBs, auto-clamped by <code>statvfs</code> headroom; <code>0</code> disables. Env: <code>LITEBUCKET_DISK_CACHE_MB</code>.'],
  ['<code>disk_cache_persistent(bool)</code>', '<code>false</code>', 'Keep the L2 NVMe cache across restarts on persistent volumes. Env: <code>LITEBUCKET_DISK_CACHE_PERSISTENT</code>.'],
  ['<code>warmup(WarmupMode)</code>', '<code>Auto</code>', '<code>Auto</code> (uses only <em>free</em> L1 headroom — full DB when it fits, else manifest <code>hot_page_ranges</code>, never evicting live pages from other DBs/tenants), <code>Full</code>, <code>Hotlist</code>, or <code>Off</code>. Env: <code>LITEBUCKET_WARMUP</code>.'],
  ['<code>hotlist(bool)</code>', '<code>true</code>', 'Persist page 1 + hottest L1 working-set pages (priority) + B-tree interior <code>hot_page_ranges</code> in <code>manifest.json</code> on compaction &amp; shutdown. Env: <code>LITEBUCKET_HOTLIST</code>.'],
  ['<code>refresh_interval_ms(u64)</code>', '<code>500</code>', 'Background catch-up interval for readers. Env: <code>LITEBUCKET_REFRESH_MS</code>.'],
  ['<code>compact_every(u64)</code>', '<code>16</code>', 'Auto-compact into snapshot chunks every N transactions; <code>0</code> disables. Env: <code>LITEBUCKET_COMPACT_EVERY</code>.'],
  ['<code>retain_hours(u64)</code> / <code>retain_txids(u64)</code>', '<code>32</code> txids (VFS)', 'How long commits stay in the bucket, by hours or transaction count. A restore usually reaches back only to the last compaction, see <a href="#restore">Known problem</a>. Env: <code>LITEBUCKET_RETAIN_HOURS</code> / <code>LITEBUCKET_RETAIN_TXIDS</code>.'],
  ['<code>shared_pool(bool)</code>', '<code>true</code>', 'Share L1/L2 caches across pooled connections in one process.'],
  ['<code>default_vfs(bool)</code>', '<code>litebucket://</code> URL', 'Force the process-default VFS on or off explicitly.'],
  ['<code>write_forwarding(bool)</code>', 'env', 'Force write forwarding on or off. On by default when <code>LITEBUCKET_ADVERTISE_ADDR</code> is set.'],
  ['<code>write_forwarding_prefix(..)</code>', '<code>LITEBUCKET_PREFIX</code>', 'Scope write forwarding to one database prefix.'],
  ['<code>without_shutdown_flush()</code>', 'flush on', 'Skip the <code>SIGTERM</code> flush listener.'],
])}

${h3('connect-a-bucket', 'Connect a bucket')}
${code(SNIP_ENV_QUICK, 'dotenv', '.env')}
<p>No provider flag is needed: omit the endpoint for <strong>AWS S3</strong> (defaults to <code>https://s3.&lt;region&gt;.amazonaws.com</code>, virtual-hosted style, <code>us-east-1</code>), or point it at <strong>Cloudflare R2</strong> (<code>*.r2.cloudflarestorage.com</code> → path-style, <code>auto</code> region) or any S3-compatible store (MinIO, Tigris, Backblaze B2). Public CDN variables (<code>AWS_URL</code>, <code>FILESYSTEM_URL</code>) are ignored, and AWS <code>301</code> redirects report the expected <code>x-amz-bucket-region</code>.</p>
<p><strong>Isolated credential groups:</strong> <code>LITEBUCKET_*</code> always takes strict precedence over <code>AWS_*</code>. Setting <code>LITEBUCKET_ACCESS_KEY_ID</code> + <code>LITEBUCKET_SECRET_ACCESS_KEY</code> (or <code>LITEBUCKET_ENDPOINT</code>) isolates LiteBucket from unrelated <code>AWS_SESSION_TOKEN</code>, <code>AWS_ENDPOINT_URL</code>, <code>AWS_REGION</code>, and <code>AWS_USE_PATH_STYLE_ENDPOINT</code> variables used by SES, Bedrock, or file-upload buckets:</p>
${table(['Setting', 'Looked up in order', 'Fallback'], [
  ['Endpoint', '<code>LITEBUCKET_ENDPOINT</code>, <code>S3_ENDPOINT</code>, <code>LITESTREAM_ENDPOINT</code>, <code>FILESYSTEM_ENDPOINT</code>, <code>AWS_ENDPOINT_URL</code>, <code>LARAVEL_CLOUD_DISK_CONFIG</code>', '<code>https://s3.&lt;region&gt;.amazonaws.com</code> (optional for AWS S3)'],
  ['Bucket', '<code>LITEBUCKET_BUCKET</code>, <code>S3_BUCKET</code>, <code>LITESTREAM_BUCKET</code>, <code>LITESTREAM_REPLICA_BUCKET</code>, <code>FILESYSTEM_BUCKET</code>, <code>AWS_BUCKET</code>, <code>LARAVEL_CLOUD_DISK_CONFIG</code>', 'required'],
  ['Region', '<code>LITEBUCKET_REGION</code>, <code>S3_REGION</code>, <code>LITESTREAM_REGION</code>, <code>LITESTREAM_REPLICA_REGION</code>, <code>FILESYSTEM_REGION</code>, <code>AWS_REGION</code>, <code>AWS_DEFAULT_REGION</code>, <code>LARAVEL_CLOUD_DISK_CONFIG</code>', '<code>us-east-1</code> (or <code>auto</code> on R2)'],
  ['Access key', '<code>LITEBUCKET_ACCESS_KEY_ID</code>, <code>S3_ACCESS_KEY_ID</code>, <code>LITESTREAM_ACCESS_KEY_ID</code>, <code>FILESYSTEM_ACCESS_KEY_ID</code>, <code>AWS_ACCESS_KEY_ID</code>, <code>LARAVEL_CLOUD_DISK_CONFIG</code>', 'required'],
  ['Secret key', '<code>LITEBUCKET_SECRET_ACCESS_KEY</code>, <code>S3_SECRET_ACCESS_KEY</code>, <code>LITESTREAM_SECRET_ACCESS_KEY</code>, <code>FILESYSTEM_SECRET_ACCESS_KEY</code>, <code>AWS_SECRET_ACCESS_KEY</code>, <code>LARAVEL_CLOUD_DISK_CONFIG</code>', 'required'],
  ['Session token', '<code>LITEBUCKET_SESSION_TOKEN</code>, <code>S3_SESSION_TOKEN</code>, <code>LITESTREAM_SESSION_TOKEN</code>, <code>FILESYSTEM_SESSION_TOKEN</code>, <code>AWS_SESSION_TOKEN</code>', 'optional (matched to the access key’s namespace)'],
  ['Path-style', '<code>LITEBUCKET_FORCE_PATH_STYLE</code>, <code>S3_FORCE_PATH_STYLE</code>, <code>FILESYSTEM_USE_PATH_STYLE_ENDPOINT</code>, <code>AWS_USE_PATH_STYLE_ENDPOINT</code>', 'on, except for non-dotted <code>*.amazonaws.com</code>'],
])}
<p>Then prove your bucket supports everything LiteBucket relies on: create-only writes, compare-and-swap, and range reads.</p>
${code(`cargo run -- sqlite:doctor`, 'bash')}

${h3('laravel-cloud', 'Laravel Cloud setup (zero Postgres, zero disk, zero manual S3 credentials)')}
<p>Deploying on <strong>Laravel Cloud</strong> takes <strong>1</strong> standard <code>DATABASE_URL</code> variable and <strong>0</strong> manual S3 credentials:</p>
<ol>
  <li><strong>Attach a Laravel Cloud Object Storage (R2) bucket</strong> to your environment. Laravel Cloud injects <code>LARAVEL_CLOUD_DISK_CONFIG</code> (or <code>FILESYSTEM_*</code>) automatically — LiteBucket discovers them with zero renaming (use <code>LITEBUCKET_DISK</code> to choose a non-default attached bucket).</li>
  <li><strong>Set <code>DATABASE_URL=litebucket://prod/main</code></strong> (and optionally client-side encryption):
${code(`DATABASE_URL=litebucket://prod/main
LITEBUCKET_ENCRYPTION_KEY=hex:<64-char-random-hex>`, 'dotenv', 'Laravel Cloud Environment')}
  </li>
  <li><strong>Wire hybrid strict-central + batched-tenant storage</strong> so local dev and <code>cargo test</code> stay on plain local SQLite while Laravel Cloud runs 100% durable on R2:
${code(`// src/config/database.rs — strict zero-RPO commits for central users & orgs
let central_url = if laravel_litebucket::is_cloud_mode() {
    laravel_litebucket::database_url_strict("central/main")
} else {
    "sqlite://storage/database/central.sqlite3?mode=rwc".to_owned()
};

// src/app.rs — 1-line R2 tenant DBs on cloud, local SQLite in dev/tests
laravel::Application::configure()
    .with_litebucket()
    .with_tenancy_using(|t| {
        t.litebucket_from_env()
            .central_connection("central")
            .auto_create(false);
    })`, 'rust', 'Real-world Laravel Cloud setup')}
  </li>
</ol>
<p>That exact setup powers <a href="${LINKS.demo}" rel="noopener">demo.litebucket.dev</a> on Laravel Cloud — zero database service, zero persistent volume, ~1 s cold-pod hydration from R2 after container stop/start.</p>

${h3('url-helpers', 'URL &amp; runtime helpers')}
${table(['Helper', 'What it returns / does'], [
  ['<code>is_cloud_mode()</code> / <code>translate_litebucket_url(url)</code>', 'True when <code>DATABASE_URL=litebucket://...</code> or <code>DB_CONNECTION=litebucket</code> is active; translates <code>litebucket://&lt;prefix&gt;[?params]</code> into a <code>sqlx-sqlite</code> matrix URL.'],
  ['<code>database_url("app/main")</code>', 'Builds a <code>sqlx-sqlite</code>-compatible LiteBucket URL using your configured defaults.'],
  ['<code>database_url_strict("central/main")</code>', 'Same, pinned to <code>sync=strict</code> so every commit is durable in the bucket before returning (ideal for auth/billing/central DBs).'],
  ['<code>tenanted_database_url("tenants/{tenant}/main")</code>', 'Per-tenant URL template with explicit prefix, write lease and <code>tenant_key_id={tenant}</code> (wired automatically by <code>t.litebucket()</code>).'],
  ['<code>with_durable_commit(prefix, || async { … })</code>', 'Runs an async write and immediately flushes staged frames for <code>prefix</code> to the bucket (RPO = 0) while keeping the active write lease hot in RAM.'],
  ['<code>flush_prefix(prefix)</code> / <code>flush_staged_dbs()</code>', 'Request-boundary flush of staged Batched commits without releasing distributed write leases.'],
  ['<code>flush_all_open_dbs()</code> / <code>begin_shutdown_drain()</code>', 'Graceful shutdown / <code>SIGTERM</code> handoff: drains up to 16 open DBs in parallel over HTTP/2 and releases every <code>write_lock.json</code> lease. <code>begin_shutdown_drain()</code> also engages the <code>is_draining()</code> write barrier so late in-flight writes flush synchronously.'],
  ['<code>is_draining()</code>', 'Returns <code>true</code> once <code>begin_shutdown_drain()</code> has been called. Laravel, Rails and the Puma plugin call it when they stop — wire into <code>/up</code> or <code>/ready</code> readiness probes to return <code>503</code> immediately during rolling deploys.'],
  ['<code>with_retry(3, || async { … })</code>', 'Retries transient <code>SQLITE_BUSY</code> / 412 contention errors in Strict multi-writer mode. Only for writes that may run twice.'],
  ['<code>encode_bookmark(prefix, txid)</code> / <code>decode_bookmark(token)</code> / <code>catch_up_to_bookmark(…)</code>', 'Opaque prefix-bound causal session bookmarks (<code>lb1:&lt;hash&gt;:&lt;txid&gt;</code>) for explicit cross-replica / API read-your-writes consistency.'],
  ['<code>write_owner_addr()</code> / <code>write_owner_addr_for(prefix)</code>', 'Returns the private URL of the replica holding the write lease (~50 ns in RAM), or <code>None</code> when local. Cold multi-tenant DBs automatically probe <code>write_lock.json</code> via a 3 s RAM cache.'],
])}
${callout('Tip', '<p>Set <code>LITEBUCKET_PREFIX</code> explicitly for single-DB apps. The CLI and Artisan commands default to <code>app/db</code>, so an explicit prefix keeps your app and your tooling pointed at the same database. Up to v0.8.1, look first whether you attach local files, see below.</p>')}
${callout('A local file next to a database in the bucket', `<p><strong>In <code>ATTACH</code> and <code>VACUUM INTO</code>, it needs <code>file:</code> in front and <code>?vfs=unix</code>:</strong> <code>ATTACH 'file:/data/import.db?vfs=unix' AS x</code>, <code>VACUUM INTO 'file:/data/copy.db?vfs=unix'</code>. Without them, a name that looks like a file is refused. <strong>Up to v0.8.1, it isn&rsquo;t:</strong> it opens a database in the bucket, or even your production database, and a <code>DELETE</code> meant for the file empties it. <a href="https://github.com/cole-robertson/litebucket/blob/main/docs/ATTACH.md">How to attach files and other databases</a>.</p>`, 'warn')}
`);

const DIAGRAM = `
<figure class="diagram" aria-labelledby="diagram-cap">
<svg class="wide" viewBox="0 0 960 400" role="img" aria-label="Your app calls SQLite, which reads through the litebucket VFS, an L1 RAM cache and an L2 NVMe cache, and writes immutable LTX objects to the bucket.">
  <defs>
    <marker id="ah-w" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="8" markerHeight="8" orient="auto-start-reverse"><path class="d-head" d="M0 0L8 4L0 8z"/></marker>
    <marker id="ahh-w" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="8" markerHeight="8" orient="auto-start-reverse"><path class="d-head hot" d="M0 0L8 4L0 8z"/></marker>
  </defs>
  <rect class="d-frame" x="16" y="16" width="604" height="368" rx="18"/>
  <text class="d-label" x="40" y="46">YOUR CONTAINER · ONE PROCESS</text>

  <rect class="d-box" x="36" y="68" width="196" height="88" rx="12"/>
  <text class="d-title" x="56" y="102">Your app</text>
  <text class="d-mono" x="56" y="126">query! · sqlx · rusqlite</text>

  <path class="d-line" d="M232 112H266" marker-end="url(#ah-w)"/>

  <rect class="d-box hot" x="272" y="68" width="200" height="88" rx="12"/>
  <text class="d-title" x="292" y="102">litebucket-vfs</text>
  <text class="d-sub" x="292" y="126">SQLite VFS, in-process (C ABI)</text>

  <path class="d-line" d="M372 156V190" marker-end="url(#ah-w)"/>
  <rect class="d-box" x="272" y="196" width="200" height="72" rx="12"/>
  <text class="d-label" x="292" y="222">L1 · RAM</text>
  <text class="d-sub" x="292" y="246">S3-FIFO · 4 KB pages</text>

  <path class="d-line" d="M372 268V290" marker-end="url(#ah-w)"/>
  <rect class="d-box" x="272" y="296" width="200" height="72" rx="12"/>
  <text class="d-label" x="292" y="322">L2 · NVMe</text>
  <text class="d-sub" x="292" y="346">CRC32C + key-hash per slot</text>

  <rect class="d-pill" x="36" y="196" width="196" height="160" rx="12"/>
  <text class="d-label" x="56" y="222">COMMIT PATH</text>
  <text class="d-mono" x="56" y="252">Batched → RAM, upload</text>
  <text class="d-mono" x="56" y="270">  at t = 0 by flusher</text>
  <text class="d-mono" x="56" y="298">Strict  → upload, then</text>
  <text class="d-mono" x="56" y="316">  COMMIT returns</text>
  <text class="d-mono" x="56" y="342">SIGTERM → drain + release</text>

  <path class="d-line hot" d="M472 100H652" marker-end="url(#ahh-w)"/>
  <text class="d-accent" x="490" y="88">PUT If-None-Match: *</text>
  <path class="d-line" d="M472 340H652" marker-end="url(#ah-w)"/>
  <text class="d-mono" x="490" y="328">Range GET · 4 KB</text>

  <rect class="d-bucket" x="660" y="16" width="284" height="368" rx="18"/>
  <text class="d-label" x="684" y="46">OBJECT STORAGE BUCKET</text>
  <text class="d-title" x="684" y="76">S3 · R2 · Laravel Cloud</text>
  <text class="d-key" x="684" y="130">ltx/{txid}.ltx</text>
  <text class="d-sub" x="684" y="150">one immutable frame per commit</text>
  <text class="d-key" x="684" y="194">snapshots/c{idx}-{txid}-{uniq}.ltx</text>
  <text class="d-sub" x="684" y="214">compacted page chunks</text>
  <text class="d-key" x="684" y="258">manifest.json</text>
  <text class="d-sub" x="684" y="278">current snapshot, CAS-updated</text>
  <text class="d-key" x="684" y="322">write_lock.json</text>
  <text class="d-sub" x="684" y="342">fenced write lease</text>
</svg>
<svg class="narrow" viewBox="0 0 400 760" role="img" aria-label="Your app calls SQLite, which reads through the litebucket VFS, an L1 RAM cache and an L2 NVMe cache, and writes immutable LTX objects to the bucket.">
  <defs>
    <marker id="ah-n" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="8" markerHeight="8" orient="auto-start-reverse"><path class="d-head" d="M0 0L8 4L0 8z"/></marker>
    <marker id="ahh-n" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="8" markerHeight="8" orient="auto-start-reverse"><path class="d-head hot" d="M0 0L8 4L0 8z"/></marker>
  </defs>
  <rect class="d-frame" x="8" y="8" width="384" height="420" rx="18"/>
  <text class="d-label" x="28" y="38">YOUR CONTAINER · ONE PROCESS</text>
  <rect class="d-box" x="28" y="56" width="300" height="68" rx="12"/>
  <text class="d-title" x="48" y="86">Your app</text>
  <text class="d-mono" x="48" y="108">query! · sqlx · rusqlite</text>
  <path class="d-line" d="M178 124V146" marker-end="url(#ah-n)"/>
  <rect class="d-box hot" x="28" y="152" width="300" height="68" rx="12"/>
  <text class="d-title" x="48" y="182">litebucket-vfs</text>
  <text class="d-sub" x="48" y="204">SQLite VFS, in-process (C ABI)</text>
  <path class="d-line" d="M178 220V242" marker-end="url(#ah-n)"/>
  <rect class="d-box" x="28" y="248" width="300" height="68" rx="12"/>
  <text class="d-label" x="48" y="274">L1 · RAM</text>
  <text class="d-sub" x="48" y="298">S3-FIFO · 4 KB pages</text>
  <path class="d-line" d="M178 316V338" marker-end="url(#ah-n)"/>
  <rect class="d-box" x="28" y="344" width="300" height="68" rx="12"/>
  <text class="d-label" x="48" y="370">L2 · NVMe</text>
  <text class="d-sub" x="48" y="394">CRC32C + key-hash per slot</text>
  <path class="d-line hot" d="M328 186H360V500" marker-end="url(#ahh-n)"/>
  <path class="d-line" d="M100 412V500" marker-end="url(#ah-n)"/>
  <text class="d-accent" x="346" y="470" text-anchor="end">PUT If-None-Match: *</text>
  <text class="d-mono" x="112" y="470">Range GET</text>
  <rect class="d-bucket" x="8" y="508" width="384" height="244" rx="18"/>
  <text class="d-label" x="28" y="538">OBJECT STORAGE BUCKET</text>
  <text class="d-title" x="28" y="566">S3 · R2 · Laravel Cloud</text>
  <text class="d-key" x="28" y="606">ltx/{txid}.ltx</text>
  <text class="d-sub" x="28" y="624">one immutable frame per commit</text>
  <text class="d-key" x="28" y="654">snapshots/c{idx}-{txid}-{uniq}.ltx</text>
  <text class="d-key" x="28" y="690">manifest.json</text>
  <text class="d-key" x="28" y="726">write_lock.json</text>
</svg>
<figcaption id="diagram-cap">Reads come from RAM, then NVMe, then 4 KB Range GETs. Each commit is uploaded as a new immutable object.</figcaption>
</figure>`;

section('how-it-works', 'How it works', 'How it works', 'SQLite, with the bucket as its <em>disk</em>.',
  'LiteBucket is a SQLite VFS that runs inside your process. SQLite asks for pages; LiteBucket serves them from memory, local NVMe, or the bucket, and ships every commit as an immutable object.',
  `
${DIAGRAM}

${h3('reads', 'Reads: RAM-first L1, 1-RTT boot packs &amp; manifest hotlist warmup')}
<p>Opening a database doesn't block on downloading it. LiteBucket multiplexes Wave 1 over a shared <strong>HTTP/2</strong> connection (with cold-open &amp; cold-page-fault singleflight deduplication so concurrent requests never thundering-herd S3/R2), fetches only the 4 KB pages SQLite actually touches, and uses a 4-stream bidirectional (forward &amp; <code>ORDER BY ... DESC</code>) coalesced readahead engine with pipelined HTTP/2 lookahead for large scans and <code>JOIN</code>s (<strong>205.6 ms</strong> for a 4 MB cold full scan at 40 ms WAN RTT). Small compacted databases (&le; 256 KB logical) carry an LZ4-compressed (and AES-256-GCM encrypted when enabled) inline chunk inside <code>manifest.json</code> so cold opens warm L1 in <strong>1 single RTT (42.0 ms at 40 ms WAN)</strong> with zero Range GETs; multi-chunk databases hydrate their compacted <strong>B-tree spine &amp; hot-set <code>.lbp</code> <code>boot_pack</code></strong> in 1 Wave 2 GET (<strong>81.2 ms</strong> for a 10 MB DB + first indexed query, 0 Range GETs), and multi-GB databases stay queryable after two round trips.</p>
<ul>
  <li><strong>L1 (scan-resistant S3-FIFO shared RAM, default 64 MB):</strong> a process-wide <code>RwLock</code> + 2-bit atomic-counter S3-FIFO cache (<code>LITEBUCKET_RAM_CACHE_MB</code>) shared across all open databases and tenants with parallel zero-allocation warm reads (<strong>1.12M–1.25M QPS</strong> across 16 threads, ~1 &mu;s p50). Sequential table scans churn only the 10% probationary queue, preserving 90% of hot B-tree roots, indexes, and other tenants' working sets.</li>
  <li><strong><code>WarmupMode::Auto</code> + 1-RTT <code>boot_pack</code> &amp; two-phase manifest <code>hot_page_ranges</code>:</strong> uses only <em>free</em> L1 headroom so opening a new tenant or DB never evicts live hot pages belonging to other active DBs. On multi-chunk DBs, Wave 2 hydrates the compacted <code>snapshots/boot-*.lbp</code> spine pack in 1 GET; when the full DB fits inside free L1, remaining pages stream over up to 8 parallel HTTP/2 Range GETs with zero duplicates (~0.5 s for ~100 MB on Laravel Cloud). When a large DB (1 GB – 50 GB+) exceeds free L1, LiteBucket opens in O(delta) time and selectively warms <em>only</em> its priority-ordered working set + B-tree interior pages.</li>
  <li><strong>Whole-DB cumulative XOR rolling <code>db_checksum</code>:</strong> every snapshot chunk and <code>manifest.json</code> carries a SplitMix64-mixed cumulative XOR page checksum verified end-to-end on <code>pull</code>, <code>litebucket verify</code>, and <code>sqlite:verify</code>.</li>
  <li><strong>L2 (optional NVMe ring):</strong> disabled by default (<code>0 MB</code>) on ephemeral cloud containers so <code>/tmp</code> never fills up, and <code>64 MB</code> on persistent hosts (auto-clamped by <code>statvfs</code> headroom). Every slot carries <code>key_hash · offset · CRC32C</code> so torn slots after <code>SIGKILL</code> are never served.</li>
  <li><strong>Non-blocking cold page faults:</strong> S3/R2 Range GETs and AES-GCM decryption run completely off-lock, so a cold page fault never stalls warm readers or writers on the same database.</li>
</ul>
${table(['Workload tier', 'Recommended config', 'Behavior'], [
  ['<strong>Multi-tenant SaaS</strong> (100s–50,000+ tenant DBs, TB total in R2)', 'Cloud VFS defaults (<code>ram_cache_mb=64</code>, <code>disk_cache_mb=0</code>, <code>warmup=auto</code>)', '1-RTT LZ4 inline boot for <code>&le;256 KB</code> DBs (~70–90 ms WAN), bounded shared L1 across tenants, zero cross-tenant warmup thrashing, 0 <code>/tmp</code> bloat.'],
  ['<strong>Single / few DBs &le; 500 MB</strong> (e.g. <code>flex-1gb</code> pod)', 'Cloud VFS <code>ram_cache_mb</code> &ge; DB size (<code>128–512</code>), <code>disk_cache_mb=0</code>, <code>warmup=auto</code>', 'Parallel HTTP/2 full-DB stream into L1 RAM (&lt;1 s cold start, &gt;99% L1 hit rate).'],
  ['<strong>Large DBs (1 GB – 50 GB+ indexed OLTP)</strong> on ephemeral pods', 'Cloud VFS <code>ram_cache_mb=256–1024</code>, <code>disk_cache_mb=0</code>, <code>warmup=auto</code>', '16 MB chunks (&lt;550 KB index RAM at 100 GB); warms active working set + B-tree into free L1; cold leaf miss = 1 &times; 4 KB Range GET (~20–40 ms). Avoid cold multi-GB scans or <code>VACUUM</code> on diskless pods.'],
  ['<strong>10 GB – 100 GB+ monolithic DBs (scans, <code>VACUUM</code>) or heavy multi-writer OLTP</strong>', '<strong>VPS / Kamal NVMe (<code>litebucket replicate</code>)</strong> or <strong>Postgres</strong>', 'Native local NVMe speed + 1 s O(delta) WAL replication + O(dirty-chunk) compaction; choose Postgres when concurrent multi-node write throughput exceeds single-primary SQLite.'],
])}

${h3('writes', 'Writes: Batched or Strict')}
<div class="duo">
  <div>
    <h4><code>SyncMode::Batched</code> <span class="tag">default</span></h4>
    <div class="big">~50–200<small> µs per commit</small></div>
    <p><code>COMMIT</code> lands in an in-memory staging buffer and wakes the background flusher immediately via a <code>Condvar</code>. Staged pages ship as one LTX frame. Flushes also happen at 64 staged pages, on <code>flush_db()</code>, on connection close, and when the process ends normally.</p>
  </div>
  <div>
    <h4><code>SyncMode::Strict</code></h4>
    <div class="big">RPO = 0<small> per commit</small></div>
    <p>Every <code>COMMIT</code> uploads its LTX frame with <code>If-None-Match: *</code> before returning, so a <code>SIGKILL</code> can't take back what it has confirmed. <a href="https://github.com/cole-robertson/litebucket/blob/main/docs/CORRECTNESS.md#3-all-writers-of-a-database-must-use-the-write-lease">The limits, above all without the write lease</a>. Set <code>LITEBUCKET_SYNC_MODE=strict</code>.</p>
  </div>
</div>
<p>Batched mode survives deploys, stops and hibernation if the process ends normally: then it uploads what is still in the buffer. <a href="#shutdown">Most servers do that on <code>SIGTERM</code>, some don't.</a> A hard <code>SIGKILL</code>, a power loss, or an end while the bucket can't be reached drops commits that were still staged. <strong>If the bucket has a fault at that moment, that is up to about 10 seconds of confirmed commits.</strong> After that time, <code>COMMIT</code> gives an error until uploads work again. If you can't accept that, use strict mode. When a single write must be durable before you respond, flush just that one:</p>
${code(SNIP_FLUSH, 'rust', 'src/http/checkout.rs')}

${h3('shutdown', 'Which servers upload the last commits on <code>SIGTERM</code>')}
<p>In Batched mode, a deploy only keeps the last commits if the process ends normally. Not every server does that on <code>SIGTERM</code>. We tested these with a slow bucket (250 ms per upload), in a release build.</p>
<p><strong>This is how v0.8.1 (Ruby gem 0.6.1) behaves.</strong> Up to v0.8.0, Laravel's web server, Solid Queue and Falcon without Rails can lose the last commits, too.</p>
${table(['Server', 'By itself', 'What you add'], [
  [`Laravel for Rust, web server`, `yes`, `&ndash;`],
  [`Puma, single and cluster`, `yes`, `&ndash;`],
  [`Falcon, with and without Rails`, `yes`, `Start <code>falcon serve</code> with <code>--graceful-stop 20</code>: by default it kills its worker after 1 second, even if an upload is still running. Without Rails, stop your own threads that write first.`],
  [`Solid Queue, <a href="#rails-ruby">inside a single Puma process</a>`, `yes, if its jobs end within 5 seconds`, `If a job is still running then, Solid Queue may end the process hard, and the newest commits can be missing without a message. Raise <code>config.solid_queue.shutdown_timeout</code> only if your container gets longer than that to stop. In Kamal, a role behind the proxy has 10 seconds unless you set its <code>stop_timeout</code>.`],
  [`Solid Queue with processes of its own (its default)`, `<strong>not always</strong>`, `Its processes wait for each other while they stop, and some are ended hard. In a new Rails app, the newest commits were missing in 3 of 60 stops, and in 41 of 56 if a job was still running.`],
  [`gunicorn with <code>sync</code> or <code>gthread</code> workers`, `yes`, `&ndash;`],
  [`uvicorn, and gunicorn with uvicorn workers`, `<strong>no</strong>`, `Stop your own threads that write first, then call <code>litebucket.flush_staged()</code> at the end of the app's lifespan (<a href="https://github.com/cole-robertson/litebucket/blob/main/python/litebucket/README.md#fastapi-upload-the-last-commits-at-shutdown">example</a>).`],
  [`Node.js`, `<strong>no</strong>`, `Handle <code>SIGTERM</code>: <code>server.close()</code> or <code>process.exit(0)</code>. Without a handler, Node ends at once.`],
  [`Your own Rust program`, `<strong>no</strong>`, `Handle <code>SIGTERM</code> and return from <code>main</code> or call <code>process::exit</code>.`],
  [`<code>litebucket replicate</code>, <code>litebucket-replicate</code>`, `yes`, `<a href="#stop-signal">The signal has to reach them</a>.`],
  [`Replicator started by your app`, `<strong>no</strong>`, `Handle <code>SIGTERM</code> and call <code>stop()</code>, in Ruby <code>stop!</code>. In a container, the replicator ends together with the app.`],
])}
<p><strong>Give the container enough time to stop,</strong> longer than your slowest upload takes. And don't deploy while the bucket has an outage: the commits that are still waiting are only in the old process's memory. Strict mode needs none of this.</p>

${h3('stop-signal', '<code>SIGTERM</code> has to reach <code>litebucket</code>')}
<p>At a stop, <code>litebucket run</code> and <code>litebucket replicate</code> let your app end, and upload what is left. If they don't hear of the stop, they're killed together with your app. With <code>run</code>, rows that said OK can be lost then. With <code>replicate</code>, the newest ones are only on the server's disk until it starts again. Some things get in the way:</p>
<ul>
  <li><strong>A shell in front of it.</strong> Behind <code>migrate &amp;&amp;</code> and in a start script, write <code>exec</code>: <code>migrate &amp;&amp; exec litebucket run -- ./your-app</code>. Without it, the shell gets the <code>SIGTERM</code> and doesn't pass it on.</li>
  <li><strong>systemd.</strong> Put <code>KillMode=mixed</code> into the unit. Without it, your app gets <code>SIGTERM</code> twice, from systemd and from <code>litebucket</code>. If it ends at once at the second one, as Node.js apps with <code>close-with-grace</code> do, <code>run</code> can lose rows that said OK.</li>
  <li><strong>An image that stops with another signal.</strong> <code>php:apache</code> does that with <code>SIGWINCH</code>, and <code>litebucket</code> doesn't hear it. Put <code>STOPSIGNAL SIGTERM</code> into your Dockerfile, or <code>stop_signal: SIGTERM</code> into <code>compose.yaml</code>. <strong>That has a price:</strong> at <code>SIGTERM</code>, Apache cuts off the requests that are under way. Without that line, they're cut off as well, only 10 seconds later, when Docker kills everything.</li>
  <li><strong>The images of <code>php-fpm</code> and nginx stop with <code>SIGQUIT</code>,</strong> and your app gets that one from <code>litebucket</code>, too. nginx finishes its requests then. <code>php-fpm</code> only does if you set <code>process_control_timeout</code>, for example to <code>8s</code>: by default it's 0, and they're cut off. <strong>Up to v0.8.3, <code>litebucket</code> doesn't hear <code>SIGQUIT</code>,</strong> so these images need the line from above as well.</li>
</ul>

${h3('fencing', 'Fencing: no split-brain')}
<p>Each commit is written to <code>ltx/{txid}.ltx</code> with <code>If-None-Match: *</code>. S3 lets exactly one writer create a given key, so two containers can never both commit transaction 42. The loser gets <code>412 Precondition Failed</code> and catches up. The write lease in <code>write_lock.json</code> moves with <code>If-Match</code> ETag compare-and-swap, so during a rolling deploy the old container drains, releases the lease, and the new one takes over.</p>
<p><code>sqlite:doctor</code> checks that your bucket really enforces both conditions before you trust it with data. With several Strict writers, <code>with_retry</code> repeats a write that was refused. In rare cases the first try was saved all the same, so use it only for writes that may run twice, like this one:</p>
${code(SNIP_RETRY, 'rust')}

${h3('bucket-layout', 'Bucket layout')}
<div class="tree" role="figure" aria-label="Objects stored under a database prefix"><span class="k">prod/main/</span>
├── <span class="k">ltx/0000000000000001.ltx</span>                    <span class="c">one immutable frame per commit (txid, 16 hex digits)</span>
├── <span class="k">snapshots/c00000000-0000000000000040-3f9a1c2e7b4d.ltx</span>  <span class="c">compacted chunk</span>
├── <span class="k">manifest.json</span>                               <span class="c">current snapshot + chunk map</span>
└── <span class="k">write_lock.json</span>                             <span class="c">fenced write lease + owner address</span></div>
<p>In Rails and Laravel, history is compacted into 16 MB snapshot chunks every 16 transactions (<code>compact_every</code>). Python, Node and the Rust library only do that if you set it. Untouched chunks are reused, small compacted databases (&le; 256 KB logical, &le; 64 KB LZ4-compressed) are embedded inside <code>manifest.json</code> (AES-256-GCM encrypted when enabled) for 1-RTT cold boots, unchanged lease/manifest polls use conditional <code>If-None-Match</code> (<code>304 Not Modified</code>, 0 bytes downloaded), and frames outside the retention window are garbage-collected. A fixed process-wide background scheduler (shared flush &amp; lease worker pools with activity-gated standby polling) handles thousands of open tenant databases without spawning per-database OS threads.</p>
`);

section('multi-tenancy', 'Multi-tenancy', 'Multi-tenancy', 'One database per tenant. <em>One bucket.</em>',
  `Pair LiteBucket with <a href="${LINKS.tenanted}" rel="noopener">laravel-tenanted</a> and every tenant gets its own SQLite database under its own prefix, with its own encryption key.`,
  `
${code(SNIP_TENANCY, 'rust', 'src/main.rs')}
<p><code>t.litebucket()</code> wires the tenant database URL, per-tenant HKDF encryption, existence check, discovery, and <a href="#offboarding">deletion</a> for <code>tenants/{tenant}/main</code> in one call:</p>
${table(['Method', 'Prefix', 'When to use'], [
  ['<code>t.litebucket()</code>', '<code>tenants/{tenant}/main</code>', 'Default production multi-tenancy on S3 / R2.'],
  ['<code>t.litebucket_prefix("orgs")</code>', '<code>orgs/{tenant}/main</code>', 'Custom root prefix inside your bucket.'],
  ['<code>t.litebucket_from_env()</code>', '<code>tenants/{tenant}/main</code>', 'Activates Cloud VFS when <code>DATABASE_URL=litebucket://...</code> or <code>DB_CONNECTION=litebucket</code> (<code>is_cloud_mode()</code>); falls back to local SQLite in dev/tests.'],
  ['<code>tenanted_database_url(…)</code> + <code>s3_*</code> hooks', 'Any template', 'Low-level building blocks if you need custom hook composition.'],
])}
<p>For tenant <code>acme</code>, the template renders to:</p>
${code('sqlite://tenants/acme/main;prefix=tenants/acme/main;tenant_key_id=acme?mode=rwc&vfs=litebucket', 'text', 'Rendered URL')}
<p>Tenant IDs are validated before they reach a URL or an object key: 1–63 characters of <code>[a-z0-9_-]</code>, starting with a letter or digit. <code>../evil</code> is rejected.</p>

${h3('tenant-keys', 'Per-tenant encryption keys')}
<p>Set one master key, <code>LITEBUCKET_ENCRYPTION_KEY</code>. Each tenant database derives its own 256-bit key with RFC 5869 HKDF-SHA256 (salt <code>litebucket-tenant-v1</code>, info <code>tenant:&lt;id&gt;</code>). Acme's key can't read Globex's pages, and neither can the raw master key. Rotating the master rotates every tenant, because the previous key is derived per tenant too.</p>
<p>To opt a deployment out of per-tenant derivation, use <code>tenanted_database_url_with_opts(template, false)</code>.</p>

${h3('tenant-migrations', 'Migrating across many tenant databases')}
<p>With <code>laravel-tenanted</code> + LiteBucket, deploys stay fast whether you have 10 tenants or 50,000:</p>
<ul>
  <li><strong>Lazy on first touch (default):</strong> Dormant tenant buckets are never downloaded on deploy. The first request for a tenant acquires a per-tenant lock, runs only pending transactional migrations, and caches the tenant as migrated. Fenced write leases + <code>If-None-Match: *</code> prevent two cold pods from racing.</li>
  <li><strong>Eager rollout:</strong> Run <code>cargo run -- tenant:migrate --all</code> (powered by <code>s3_discover_tenants</code>) to upgrade every discovered tenant bounded by <code>TENANT_MAX_OPEN</code>, or fan out jobs across a queue for 10,000+ tenants.</li>
</ul>
<p>See <a href="${LINKS.tenanted}/docs/models-migrations-and-central/#running-migrations-across-many-customer-databases" rel="noopener">Running migrations across many customer databases</a> for expand-and-contract rolling deploy guidelines.</p>

${h3('offboarding', 'Offboarding and erasure')}
${code(`
# Through laravel-tenanted (calls s3_shred_tenant)
cargo run -- tenant:delete acme --force

# Or any prefix directly
cargo run -- sqlite:shred --prefix tenants/acme/main --yes`, 'bash')}
${callout('Repeat it until it succeeds', '<p>Its branches below that name go as well. If other databases lie below it, nothing is deleted, and the error names them: with <code>--with-databases-below</code>, they go as well. An interrupted <code>shred</code> leaves objects behind, and nothing else removes them. For a legal deletion, repeat it until it reports success. To prove it, run it once more after the app has restarted everywhere: it then has to report <code>"deleted_objects": 0</code>.</p>', 'warn')}
${callout('Close it first, or it comes back', '<p><strong>An app that still has the database open can write all of the old rows into the bucket again.</strong> The deletion and the app\'s commits say OK, there is no message, and the database can be opened as before. So close it in every process on every server, and make sure that nothing opens it again. If you aren\'t sure, restart the app everywhere, and run <code>shred</code> again.</p>', 'warn')}
${callout('Before you delete or replace a database', `<p>Stop every app that has the database open before you <code>shred</code> it, let <code>gc-branches</code> delete it, or replace it with <code>--force</code>, also with a nightly <code>push --force</code>. Start them again afterwards. A running app doesn't notice in time. It can write its old database back over the new one, or show rows of both databases in one answer, and <code>integrity_check</code> doesn't find all of that. <strong>The replicator counts too</strong> (<code>litebucket replicate</code>, the gem's <code>litebucket-replicate</code>, or one that your app starts): if it runs while you <code>shred</code> its backup, it goes on and says OK, but the backup can't be restored any more. To get a good backup again <strong>as long as the live database file is there</strong>, stop it, run <code>shred</code> once more, and start it. <strong>If that file is gone, don't run <code>shred</code> again:</strong> it would delete the last copy. Try <code>litebucket pull</code> of v0.8.0 first (<code>cargo install litebucket --version 0.6.0 --root old</code>). <strong>As long as an app runs v0.8.0 or older, stop it before a <code>restore</code> too:</strong> it could write rows into the wrong table afterwards. With v0.8.1, a running app reads its tables again instead, and <code>PRAGMA schema_version</code> can then show it another number than the file has, also a negative one.</p>`, 'warn')}
${callout('What it doesn\'t delete', '<p><strong>Old versions of the files, if your bucket has versioning on:</strong> everything can be brought back from them. Add a lifecycle rule that lets them expire. <strong>Copies under other names:</strong> clones, branches made with <code>--copy</code>, files from <code>litebucket pull</code>, the backup that <code>litebucket replicate</code> makes of a local file, and backups of the whole bucket. <strong>The servers\' disk cache,</strong> if you use <code>disk_cache_persistent</code>. <a href="https://github.com/cole-robertson/litebucket#delete-a-database-for-good">How to find them</a>.</p>', 'warn')}
<a class="family" href="${LINKS.tenanted}" rel="noopener"><span class="fam-logo">${TENANTED_LOGO}</span><span><strong>tenanted.dev</strong><span>Database-per-tenant multi-tenancy for Laravel for Rust: resolution, fail-closed guards, tenant-scoped cache, queues and files.</span></span>${ICON.arrow}</a>
`);

section('encryption', 'Encryption', 'Encryption &amp; security', 'The bucket never sees <em>plaintext</em>.',
  'Set one key and every SQLite page is encrypted inside your process with AES-256-GCM before it is uploaded.',
  `
<div class="envelope" role="figure" aria-label="Encrypted page layout: 12-byte nonce, 4096-byte ciphertext, 16-byte tag">
  <div class="env-row">
    <div class="env-nonce">nonce<small>12 B · CSPRNG</small></div>
    <div class="env-ct">ciphertext<small>4,096 B · one SQLite page</small></div>
    <div class="env-tag">tag<small>16 B · GCM</small></div>
  </div>
  <div class="env-aad">LTX2 AAD binds <span>min_txid</span><span>max_txid</span><span>pgno</span><span>page_size</span><span>is_snapshot</span></div>
</div>
<p>Each page becomes <code>nonce ‖ ciphertext ‖ tag</code>, 4,124 bytes for a 4 KB page. The <strong>LTX2 associated data</strong> binds every page to its transaction range, page number, page size, and snapshot flag, so a page copied to another slot or replayed into another transaction fails authentication. Plaintext downgrade frames are rejected whenever an encryption key is configured. Every encryption draws a fresh 96-bit nonce from the OS CSPRNG, dirty-page spill files in <code>/tmp</code> are encrypted with AES-256-GCM (<code>0600</code> + <code>O_NOFOLLOW</code>), and secret key buffers are zeroized on drop.</p>
<p>Because encryption is per page, lazy Range GETs still fetch and decrypt single pages. You keep cold-boot speed and the object store only ever holds ciphertext.</p>

${h3('keys', 'Keys')}
${code(`
# 32 random bytes as 64 hex characters (recommended)
#   openssl rand -hex 32
LITEBUCKET_ENCRYPTION_KEY=hex:<64 hex characters>`, 'dotenv', '.env')}
${table(['Format', 'Example', 'Notes'], [
  ['64-character hex', '<code>hex:9f3c…</code>, <code>0x9f3c…</code> or bare', 'Recommended.'],
  ['32-byte base64', '<code>base64:n8x…=</code> or bare', 'Standard or URL-safe alphabet.'],
  ['Passphrase', '<code>pass:correct horse battery staple</code>', 'Stretched with PBKDF2-HMAC-SHA256, <strong>600,000 iterations</strong>. Fine for development; use a random key in production.'],
])}

${h3('key-rotation', 'Key rotation')}
<p>Changing the key needs no downtime, but three deploys. In a deploy, old and new processes run side by side for a while. Once somebody has written with the new key, a process that doesn't know it can't read anything any more, and every query there ends with <code>disk I/O error</code>. So first, every process has to know both keys.</p>
<ol class="steps">
  <li><strong>First deploy: everybody learns the new key.</strong> A process reads with both keys and writes with the one in <code>LITEBUCKET_ENCRYPTION_KEY</code>. That's still the old one. Go on when no process from before is running any more.
${code(`
LITEBUCKET_ENCRYPTION_KEY=<old key>
LITEBUCKET_PREVIOUS_ENCRYPTION_KEY=<new key>`, 'dotenv', '.env, first deploy')}</li>
  <li><strong>Second deploy: swap the two.</strong> From now on, new writes use the new key. If something goes wrong, you can go back to the first deploy, but no further.
${code(`
LITEBUCKET_ENCRYPTION_KEY=<new key>
LITEBUCKET_PREVIOUS_ENCRYPTION_KEY=<old key>`, 'dotenv', '.env, second deploy')}</li>
  <li><strong>Stop the writes, and re-encrypt.</strong> Go on when no process from the first deploy is running any more, and set both keys as in the second one. <code>rekey</code> checks <code>PRAGMA integrity_check</code>, re-encrypts every chunk under the new key at <code>head + 1</code>, and commits atomically. If others write meanwhile, it is refused. Add <code>--tenant-key-id acme</code> to both commands for tenant databases, and <code>--envelope</code> to <code>rekey</code> if the database has a key of its own. If you give it one that way for the first time, up to v0.8.3, restart the app right after it: a process that is running may not be able to read the database any more. Without the old key, <code>verify</code> has to end without an error. Then the app can write again.
${code(`
litebucket rekey --prefix prod/main
env -u LITEBUCKET_PREVIOUS_ENCRYPTION_KEY litebucket verify --prefix prod/main --deep`, 'bash')}</li>
  <li><strong>Third deploy: take the old key out of the app,</strong> but only once <code>verify</code> was fine. Before that, the app can't read what is still encrypted with the old key. If it happens all the same, set the old key again as in the second deploy, and everything is there. Keep the old key somewhere safe as long as you may want to go back to a point in time from before the rotation. Only a database with a key of its own doesn't need it for that.</li>
</ol>
<p>If you stop the old process before the new one starts, you can leave out the first deploy.</p>
<p><strong>If each customer has a key,</strong> run both commands for every customer, and look at each exit code. Run them for all again until each one was fine: whoever was refused still has the old key. Only then comes the third deploy.</p>
<p><strong>With <code>litebucket replicate</code>, do this instead.</strong> Your app doesn't read the backup, so it needs no deploy. Stop the replicator, and start it with only the new key and under a new name, for example with another <code>LITEBUCKET_PREFIX_ROOT</code> (<code>litebucket</code> by default). It uploads the whole database there.</p>
${code(`
LITEBUCKET_ENCRYPTION_KEY=<new key>
LITEBUCKET_PREFIX_ROOT=<new name>`, 'dotenv', '.env of the replicator')}
<p>Keep the old backup and the old key as long as you may want to go back to a point in time from before. If you run <code>rekey</code> on the backup all the same, stop the replicator first, and then start it with the new key. One that is still running says <code>SPLIT-BRAIN FENCED</code>, and backs up nothing more until you start it again. After <code>rekey --envelope</code>, nothing is uploaded under the old name any more.</p>

${h3('key-lost', 'If the key is lost')}
<p>Without the key, nobody can read the database, and nobody can make a new key for it. At the start, the app only says <code>disk I/O error</code> or <code>unable to open database file</code>. <code>litebucket inspect --prefix prod/main</code> needs no key and shows whether the database is encrypted.</p>
${callout('Don\'t restart or redeploy the app', '<p>As long as it runs, the key is still there. Once the last process with the key has ended, the rows are lost.</p>')}
<ol class="steps">
  <li><strong>Read the key out of the running process,</strong> as root or as the user that the app runs as. <code>&lt;pid&gt;</code> is its process number. It isn't there if the app reads the key from a file itself. Then look in that file.
${code(`
tr '\\0' '\\n' < /proc/<pid>/environ | grep ENCRYPTION_KEY`, 'bash')}</li>
  <li><strong>Save it in two places, and try it.</strong> With this key set, <code>litebucket verify --prefix prod/main --deep</code> has to end without an error. After that, you can restart the app.</li>
</ol>
<p><strong>If the key isn't there, but the app can still read,</strong> let the app itself make a copy with SQLite's backup function, from inside the running process. The copy isn't encrypted. Put it into the bucket under a new name and with a new key. What is saved after the copy isn't in it.</p>
<p><strong>With <code>litebucket replicate</code></strong>, your database is an ordinary file on the server, so nothing is lost while you have that file. Set a new key, and start the replicator under a new name. Nobody can read the old backup any more.</p>
<p><strong>If the app has ended,</strong> look for copies: files from <code>litebucket pull</code> aren't encrypted. If you have the key from before the last rotation, it still opens the points in time from before it, but not if the database has a key of its own.</p>
`);

section('pitr', 'PITR & cloning', 'Point-in-time recovery', 'Go back to an <em>earlier commit</em>.',
  'History lives in the bucket as immutable frames. Query it, roll back to it, or fork it without downloading the database.',
  `
${h3('time-travel', 'Time-travel queries')}
${code(`
litebucket history --prefix prod/main --limit 20
litebucket sql --prefix prod/main --at=-10m "SELECT count(*) FROM orders"
litebucket sql --prefix prod/main --txid 41 "SELECT * FROM orders WHERE id = 7"`, 'bash')}
<p><code>--at</code> accepts a relative offset (<code>-30s</code>, <code>-10m</code>, <code>-2h</code>, <code>-7d</code>), RFC 3339 (<code>2026-12-04T09:30:00Z</code>), a UTC datetime (<code>2026-12-04 09:30:00</code>), or a Unix timestamp. From your app binary, <code>sqlite:pitr</code> does the same:</p>
${code(`cargo run -- sqlite:pitr --at=-10m --sql "SELECT count(*) FROM orders"`, 'bash')}

${h3('restore', 'Non-destructive restore')}
${code(`
litebucket restore --prefix prod/main --at 2026-12-04T09:30:00Z

# Or take a copy to inspect locally
litebucket pull --prefix prod/main --at=-10m -o before-incident.sqlite3`, 'bash')}
<p>Restore never rewrites history. It reads the database as it was and commits that state as the next transaction, <code>head + 1</code>. Everything after it is still in the bucket, so a restore can itself be undone. <code>sqlite:restore</code> is the Artisan equivalent.</p>
<p><strong>Known problem: a restore usually reaches back only to the last compaction.</strong> <code>replicate</code> compacts after 64 uploads, the Cloud VFS after 16 commits. In a test of 12 days with the default 7 days of retention, a database with a write every two minutes could go back 1.5 hours at most, and one with a write every hour 32 hours at most. Older points are still listed, but restoring them stops with an error; none gave wrong data. A listed point can go away a moment later, when a cleanup merges it with its neighbours. Then the restore stops with an error that names the last point before it. The newest state is not affected. If you need older states, keep regular copies made with <code>litebucket pull</code>, and check them.</p>
<p><code>LITEBUCKET_RETAIN_HOURS</code> (<code>168</code> in Disk WAL replication, off in Cloud VFS mode) and <code>LITEBUCKET_RETAIN_TXIDS</code> (<code>32</code>) say how long commits stay in the bucket. In Disk WAL replication, L0 frames roll up into immutable <strong>5-minute L1</strong> and <strong>1-hour L2</strong> frames via <code>If-None-Match: *</code>.</p>

${h3('cloning', 'Zero-copy clones &amp; 1-PUT virtual CoW branches')}
${code(`
# 1-PUT virtual CoW branch (0 chunk copies, O(1) even on 50 GB+ DBs)
litebucket branch --from prod/main --to staging/pr-42

# Force independent server-side CopyObject clone, or branch from a point in time
litebucket branch --from prod/main --to staging/isolated --copy
litebucket branch --from prod/main --to debug/incident --at=-10m
litebucket clone --from prod/main --to dev/main --redact scrub.sql`, 'bash')}
<p><code>litebucket branch</code> (and <code>sqlite:branch</code>) creates an instant <strong>1-PUT virtual Copy-on-Write branch</strong> that references the parent's immutable snapshot chunks directly (0 bytes downloaded, 0 chunks copied — O(1) even for 50 GB+ databases). A fail-closed pin marker (<code>{parent}/branches/{hash}.json</code>) is written before publishing the branch manifest so parent compaction GC never reclaims chunks still needed by live branches; pins are released automatically when the branch is shredded or rewrites all inherited chunks. Pass <code>--copy</code> to materialize independent chunks via server-side <code>CopyObject</code>. Redacted clones, PITR branches (<code>--at</code>/<code>--txid</code>), or cross-key clones fall back automatically.</p>
<p><strong>Before you run <code>gc-branches</code>:</strong> Clones that v0.8.0 or an older release made of a branch with a TTL still have that TTL, and <code>gc-branches</code> deletes them when it runs out. Read <code>litebucket gc-branches --dry-run</code> before every real run, and run <code>litebucket ttl --prefix &lt;clone&gt; --clear</code> on each clone you want to keep. Stop the apps that have it open first, and start them again afterwards: up to v0.8.0, an app that is running writes the old TTL back.</p>
`);

section('scaling', 'Scaling & metrics', 'Horizontal scaling', 'Many replicas, <em>one writer</em>.',
  'Reads run locally on every replica. Writes are forwarded to whichever replica holds the lease.',
  `
${h3('write-forwarding', 'Write forwarding')}
${code(`
# This replica's private address, published in write_lock.json
LITEBUCKET_ADVERTISE_ADDR=http://10.0.1.42:8080`, 'dotenv', '.env')}
<p>With <code>LITEBUCKET_ADVERTISE_ADDR</code> set, <code>.with_litebucket()</code> prepends <code>WriteForwardingMiddleware</code>:</p>
<ul>
  <li><code>GET</code>, <code>HEAD</code> and <code>OPTIONS</code> always run locally at L1 RAM speed.</li>
  <li><code>POST</code>, <code>PUT</code>, <code>PATCH</code> and <code>DELETE</code> check, in memory (~50 ns), who holds the write lease — and for cold multi-tenant DBs not yet open locally, probe <code>write_lock.json</code> once (cached for 3 s) before opening locally to prevent lease ping-pong. If another replica owns the lease, the request is proxied there over a persistent HTTP/2 / keep-alive connection on your private network.</li>
  <li><strong>Sub-RTT Primary→Standby push invalidations + adaptive polling:</strong> when the primary commits, it pushes a debounced, HMAC-signed HTTP/2 <code>POST /_litebucket/notify</code> to known standby peers (discovered automatically from forwarded writes via signed <code>X-LiteBucket-Peer</code> headers, or configured via <code>LITEBUCKET_STANDBY_PEERS</code>), waking standbys immediately via <code>notify_remote_commit</code> instead of waiting for the next poll. Between commits, idle standby polling backs off exponentially (<code>1x</code> &rarr; <code>8x</code>, capped at 5 s), cutting idle bucket traffic even further.</li>
  <li><strong>Complete cross-replica read-your-writes (zero sticky sessions):</strong> forwarded writes flush on the primary and catch up the forwarding replica immediately, AND every <code>2xx</code>/<code>3xx</code> mutating response (including direct Primary writes at ~1–2 ms) stamps a short-lived HMAC-signed <code>_lb_txid</code> cookie (<code>Max-Age=10; HttpOnly; SameSite=Lax</code>). If the browser's next <code>GET</code> lands on any other standby replica, it checks its local txid in ~50 ns and catches up automatically if behind. Completely inert (zero cookies, zero probes) on single-replica setups where <code>LITEBUCKET_ADVERTISE_ADDR</code> is unset.</li>
  <li>Forwarded requests carry an HMAC-SHA256 loop-prevention token in <code>X-LiteBucket-Forwarded</code>, validate peer URLs against SSRF/metadata IPs, preserve <code>Host</code>, strip hop-by-hop headers, and never leak internal peer addresses to clients.</li>
  <li><strong>Zero-502 leader-kill failover:</strong> if the primary pod refuses connection before receiving a forwarded write (e.g. <code>SIGKILL</code> or restart), the replica evicts the stale peer entry, falls back to local execution, and claims the expired lease.</li>
  <li><strong>Parallel drain + readiness barrier:</strong> <code>begin_shutdown_drain()</code>, which Laravel, Rails and the Puma plugin call when they stop, flips <code>is_draining()</code> / <code>LiteBucket.draining?</code> to <code>true</code> (promoting any late in-flight batched commits to synchronous flushes) and drains up to 16 open tenant databases + leases in parallel over HTTP/2.</li>
</ul>
<p>With several LiteBucket databases in one process, scope forwarding with <code>b.write_forwarding_prefix("prod/main")</code>. <code>write_owner_addr()</code> returns the current lease holder, or <code>None</code> when it's this replica.</p>

${h3('write-lease', 'All writers must use the write lease')}
<p>If one process uses the write lease, <strong>every process that writes to the same database has to</strong>. Ruby and Laravel do by default. Python, Node and Rust don't. Otherwise the process with the lease can say OK to commits that are then lost, without an error.</p>
<ul>
  <li><strong>Python:</strong> <code>litebucket.open_database("myapp/primary", write_lease=True)</code></li>
  <li><strong>Node:</strong> <code>openDatabase('myapp/primary', { writeLease: true })</code>, then <code>PRAGMA busy_timeout = 5000</code></li>
  <li><strong>Rust:</strong> <code>opts.write_lease = true</code></li>
  <li><strong>Everything but Rust:</strong> <code>LITEBUCKET_WRITE_LEASE=1</code>, or <code>&amp;write_lease=1</code> in the URI</li>
</ul>
<p><strong>Several connections in one process, in strict mode:</strong> set <code>LITEBUCKET_SHARED_POOL=1</code> too, or <code>shared=1</code> in the URI. Without it, each connection has a lease of its own, and commits nearly stand still. Laravel does it by default, and batched mode always shares.</p>
<p><strong>Flush only after the <code>COMMIT</code>,</strong> never inside an open transaction: if another process has taken over, the flush can hang.</p>
<p><code>litebucket merge</code>, <code>changeset apply</code>, <code>restore</code>, <code>rekey</code>, <code>promote</code> and <code>push --force</code> write without the lease: stop the app's writes first. Don't suspend a machine with a process that writes. <a href="https://github.com/cole-robertson/litebucket/blob/main/docs/CORRECTNESS.md#3-all-writers-of-a-database-must-use-the-write-lease">What exactly happens, and every command</a>.</p>

${h3('metrics', 'Prometheus metrics &amp; cold-path diagnostics')}
${code(SNIP_METRICS, 'rust', 'src/http/metrics.rs')}
<p><code>metrics_prometheus()</code> renders live Prometheus exposition text for every open LiteBucket database in the process, including L1/L2 cache hits &amp; misses, hotlist pages warmed (<code>litebucket_hotlist_pages_warmed</code>), <code>PageIndex</code> footprint, singleflight-coalesced cold faults (<code>litebucket_singleflight_coalesced_total</code>), S3/R2 Range GET latency histograms (<code>litebucket_s3_range_get_duration_ms_{bucket,sum,count}</code> across <code>10..1000 ms</code> buckets), and cold random-scatter warnings (<code>litebucket_cold_scatter_warnings_total</code>, paired with a rate-limited <code>tracing::warn!</code> when &ge; 50 uncoalesced 1-page cold misses hit S3 within 1 s). A database that is busy at that moment, for example with a request to the bucket, has only <code>litebucket_database_busy 1</code>: its other numbers are missing until the next time, and the database is still there. So set an alert for <code>litebucket_database_busy</code> staying at 1, too: an alert on one of the other numbers says nothing while that number is missing. For structured access, use <code>all_open_dbs_stats()</code>, which waits for a busy database, or <code>all_open_dbs_stats_within(limit)</code>, which names it in <code>busy</code> instead.</p>
`);

section('cli', 'CLI & Artisan', 'Operations', 'Operate it from <em>anywhere</em>.',
  'The same operations ship twice: as the standalone <code>litebucket</code> CLI for laptops and CI, and as Artisan commands inside your app binary.',
  `
${h3('cli-commands', 'The <code>litebucket</code> CLI')}
${code(`cargo install litebucket`, 'bash')}
${table(['Command', 'What it does'], [
  ['<code>litebucket replicate [storage_dir]</code>', 'Zero-config WAL replicator &amp; supervisor (auto-discovers <code>production.sqlite3</code>, <code>tenants/</code>, and <code>litebucket.lock</code> with 1s sync + immutable L1/L2 rollups + <code>SIGTERM</code> zero-RPO final WAL drain). Ships directly in the Ruby gem as <code>bundle exec litebucket-replicate</code>.'],
  ['<code>litebucket doctor</code>', 'Proves the bucket enforces <code>If-None-Match: *</code> and <code>If-Match</code>, serves Range reads, and reports round-trip times.'],
  ['<code>litebucket push [--prefix p] [--force] app.sqlite3</code>', 'Uploads an existing SQLite file as a LiteBucket database.'],
  ['<code>litebucket pull [--prefix p] [--txid N | --at ts] -o out.sqlite3</code>', 'Downloads a consistent copy, optionally from the past.'],
  ['<code>litebucket inspect [--prefix p]</code>', 'Size, chunks, PITR window, encryption and the active lease.'],
  ['<code>litebucket history [--prefix p] [--limit N]</code>', 'Restorable transactions with timestamps.'],
  ['<code>litebucket sql [--prefix p] [--txid N | --at ts] "SQL"</code>', 'Queries live or historical state.'],
  ['<code>litebucket restore (--txid N | --at ts) [--prefix p]</code>', 'Non-destructive restore at <code>head + 1</code>.'],
  ['<code>litebucket clone --from a --to b [--redact f.sql] [--force]</code>', 'Zero-copy or redacted clone.'],
  ['<code>litebucket branch --from a --to b [--copy] [--at ts | --txid N] [--force]</code>', 'Instant 1-PUT virtual CoW branch (0 chunk copies) or PITR/materialized branch.'],
  ['<code>litebucket rekey [--prefix p] [--tenant-key-id t]</code>', 'Re-encrypts under the new key.'],
  ['<code>litebucket shred --prefix p --yes</code>', 'Deletes a database from the bucket. Its branches below that name go as well. If other databases lie below it, nothing is deleted, and the error names them: with <code>--with-databases-below</code>, they go as well. <a href="#offboarding">Close it in every process first, or it comes back</a>.'],
])}
<p>Also included: <code>run</code>, <code>init</code>, <code>bench</code>, <code>verify</code>, <code>compact</code>, <code>pitr</code>, <code>tail</code>, <code>forward</code>, <code>sync-local</code>, <code>replicate</code>, <code>serve-metrics</code> and <code>watch-compact</code>. Run <code>litebucket help</code> for usage.</p>

${h3('artisan', 'Artisan commands')}
<p>Registered automatically by <code>.with_litebucket()</code>. Run them with <code>cargo run -- &lt;command&gt;</code> locally, or <code>./your-app &lt;command&gt;</code> in production.</p>
${table(['Command', 'What it does'], [
  ['<code>sqlite:doctor</code>', 'Verifies bucket access, 412 fencing, <code>If-Match</code> CAS, Range reads and RTT.'],
  ['<code>sqlite:status [--prefix] [--lease-key]</code>', 'Live write-lease and LTX chain status.'],
  ['<code>sqlite:inspect [--prefix]</code>', 'Health, size, chunks, PITR window and encryption.'],
  ['<code>sqlite:verify [--prefix]</code>', 'Full multi-row <code>PRAGMA integrity_check</code> + CRC64 LTX chain + cumulative whole-DB rolling <code>db_checksum</code>. On a new cloud branch, it can report a fault that isn\'t one (<code>snapshot watermark LTX txid … was erroneously deleted by GC</code>): check the branch with <code>sqlite:pull</code> instead.'],
  ['<code>sqlite:repair [--prefix]</code>', 'Auto-repairs corrupt secondary indexes/freelists via <code>REINDEX</code> (+ fallback <code>VACUUM; REINDEX</code>) under write lease.'],
  ['<code>sqlite:compact [--prefix] [--retain 32]</code>', 'Compacts history into snapshot chunks &amp; <code>boot_pack</code> and garbage-collects old frames.'],
  ['<code>sqlite:history [--prefix]</code>', 'Restorable transactions and timestamps.'],
  ['<code>sqlite:pitr (--txid N | --at ts) [--sql "…"]</code>', 'Read-only time-travel query.'],
  ['<code>sqlite:restore (--txid N | --at ts)</code>', 'Non-destructive restore at <code>head + 1</code>.'],
  ['<code>sqlite:pull [--prefix] [--at ts] -o out.sqlite3</code>', 'Downloads a consistent local copy with <code>db_checksum</code> verification.'],
  ['<code>sqlite:rekey [--prefix]</code>', 'Re-encrypts under the new key. Stop the app\'s writes first.'],
  ['<code>sqlite:clone --from a --to b [--redact f.sql] [--force]</code>', 'Zero-copy or redacted clone.'],
  ['<code>sqlite:branch --from a --to b [--copy] [--at ts | --txid N] [--force]</code>', 'Instant 1-PUT virtual CoW branch (0 chunk copies) or PITR/materialized branch.'],
  ['<code>sqlite:shred --prefix p --yes</code>', 'Deletes a database from the bucket. Its branches below that name go as well. If other databases lie below it, nothing is deleted, and the error names them: with <code>--with-databases-below</code>, they go as well. <a href="#offboarding">Close it in every process first, or it comes back</a>.'],
])}
<p>Commands that open an encrypted database (<code>status</code>, <code>verify</code>, <code>compact</code>, <code>pitr</code>, <code>restore</code>, <code>rekey</code>, <code>clone</code>) also accept <code>--tenant-key-id &lt;tenant&gt;</code>, defaulting to <code>LITEBUCKET_TENANT_KEY_ID</code>. Relative times start with a dash, so write them as <code>--at=-10m</code>.</p>
`);

section('deploy', 'Deployment', 'Deployment', 'Deploy anywhere you can <em>attach a bucket</em>.',
  'No database server to provision. Containers stay stateless; the bucket is the source of truth.',
  `
${h3('laravel-cloud', 'Laravel Cloud')}
<ol class="steps">
  <li><strong>Attach an Object Storage bucket</strong> to your environment. Laravel Cloud injects <code>LARAVEL_CLOUD_DISK_CONFIG</code> (or <code>FILESYSTEM_*</code>) automatically — <strong>0</strong> manual S3 variables needed.</li>
  <li><strong>Set <code>DATABASE_URL=litebucket://prod/main</code></strong> (fails fast at boot if the bucket isn't attached). Optionally add <code>LITEBUCKET_ENCRYPTION_KEY</code>.</li>
  <li><strong>Deploy.</strong> On hibernation, stop or redeploy, <code>SIGTERM</code> drains staged commits and releases the lease. The next container cold-boots straight from the bucket. No Postgres.</li>
</ol>
${callout('Good to know', '<p>Laravel Cloud containers run on <code>aarch64</code> and route traffic over IPv6, so bind to <code>[::]:$PORT</code>. Start with one replica. To scale out, give each replica a <code>LITEBUCKET_ADVERTISE_ADDR</code> (see <a href="#write-forwarding">write forwarding</a>).</p>')}

${h3('r2-s3', 'AWS S3 and Cloudflare R2 (3 Env Vars)')}
${tabs([
  { label: 'AWS S3 (3 vars)', lang: 'dotenv', file: '.env', code: `
LITEBUCKET_BUCKET=my-app
AWS_ACCESS_KEY_ID=<ACCESS_KEY_ID>
AWS_SECRET_ACCESS_KEY=<SECRET_ACCESS_KEY>
# Endpoint defaults to https://s3.us-east-1.amazonaws.com (override with AWS_REGION).
# Virtual-hosted style is used automatically for *.amazonaws.com.` },
  { label: 'Cloudflare R2 (4 vars)', lang: 'dotenv', file: '.env', code: `
LITEBUCKET_BUCKET=my-app
AWS_ENDPOINT_URL=https://<ACCOUNT_ID>.r2.cloudflarestorage.com
AWS_ACCESS_KEY_ID=<R2_ACCESS_KEY_ID>
AWS_SECRET_ACCESS_KEY=<R2_SECRET_ACCESS_KEY>
# Region defaults to "auto" for R2; path-style enabled automatically.` },
])}

${h3('rails-ruby', 'Ruby on Rails (<code>litebucket</code> gem v' + GEM_VERSION + ')')}
<p>LiteBucket is published on <a href="${LINKS.rubygems}" rel="noopener">RubyGems.org</a> with prebuilt native binaries (<code>liblitebucket.so</code> / <code>.dylib</code>, ~1.7 MB) for <code>aarch64-linux</code>, <code>x86_64-linux</code>, <code>arm64-darwin</code> and <code>x86_64-darwin</code> — no Rust toolchain, no Dockerfile edits, and no external Litestream binary.</p>
<p><strong>Known problem on a Mac: the Ruby, Node.js and Python packages can't open a cloud database there</strong> (<code>no such vfs: litebucket</code>), and Ruby can't open overlays either. Develop with a local SQLite file. Local branches, replication and the <code>litebucket</code> command work.</p>
<p><strong>Persistent VPS / Kamal (recommended):</strong> keep local NVMe SQLite in <code>web</code> and <code>job</code> (<code>require: false</code>) and run the built-in <code>bundle exec litebucket-replicate</code> role — auto-discovers <code>production.sqlite3</code> + dynamic <code>tenants/*.sqlite3</code>, coordinates rolling deploys via <code>flock</code>, and drains with RPO = 0 on <code>SIGTERM</code>:</p>
${code(`# Gemfile
gem "litebucket", "~> ${GEM_VERSION}", require: false

# config/deploy.yml
servers:
  web:
    - 192.168.0.1
  replicator:
    hosts:
      - 192.168.0.1
    cmd: bundle exec litebucket-replicate
env:
  secret:
    - LITEBUCKET_BUCKET
    - AWS_ACCESS_KEY_ID
    - AWS_SECRET_ACCESS_KEY`, 'yaml', 'Kamal VPS (3 secrets)')}
<p><strong>Moving to a new server? Stop the old one first, and let the app on the new one fetch the backup before it creates its databases.</strong> Otherwise <code>db:prepare</code> creates empty ones there, and they can replace your backup for good: <a href="https://github.com/cole-robertson/litebucket/blob/main/ruby/litebucket/README.md#moving-to-a-new-server">all steps, and the lines for <code>bin/docker-entrypoint</code></a>.</p>
<p><strong>Ephemeral cloud containers (zero disk):</strong> set <code>DATABASE_URL=litebucket://myapp/primary</code>, also if you write down the databases yourself as below, and let the Rails Railtie mount the in-process Cloud VFS directly (with <code>DATABASE_URL</code>, the app doesn't start if the bucket's name is missing; without it, it writes to local files without a message; skips cleanly during <code>SECRET_KEY_BASE_DUMMY=1</code> Docker builds):</p>
${code(`# Gemfile
gem "litebucket", "~> ${GEM_VERSION}"

# config/database.yml (Solid Queue: only inside a single Puma process, see below)
production:
  primary:
    <<: *default
    database: <%= LiteBucket.database_uri_from_env("myapp/primary") %>
  cache:
    <<: *default
    database: <%= LiteBucket.cache_database_uri_from_env("myapp/cache") %>
    migrations_paths: db/cache_migrate
  queue:
    <<: *default
    database: <%= LiteBucket.queue_database_uri_from_env("myapp/queue") %>
    migrations_paths: db/queue_migrate
  cable:
    <<: *default
    database: <%= LiteBucket.cable_database_uri_from_env("myapp/cable") %>
    migrations_paths: db/cable_migrate

# config/puma.rb: Solid Queue in the same process. Replaces the generated line \`plugin :solid_queue if ENV["SOLID_QUEUE_IN_PUMA"]\`
if ENV["SOLID_QUEUE_IN_PUMA"]
  plugin :solid_queue
  solid_queue_mode :async
end

# config/routes.rb — Prometheus /metrics & draining-aware readiness check
# /metrics is open to everyone unless you set LITEBUCKET_METRICS_TOKEN
mount LiteBucket::MetricsEndpoint => "/metrics"
get "/ready" => ->(_env) { LiteBucket.draining? ? [503, {}, ["draining"]] : [200, {}, ["ok"]] }

# app/models/order.rb: for models that must not lose a row. Each commit then waits for the bucket
class Order < ApplicationRecord
  include LiteBucket::DurableCommits
end

# Instant 1-PUT virtual CoW database branches (zero chunk copies!)
LiteBucket.branch(from: "prod/main", to: "preview/pr-42")
# or from CLI: bin/rails "litebucket:branch[prod/main,preview/pr-42]"
# Multi-replica Primary->Standby push invalidations (POST /_litebucket/notify)
# auto-register standbys via signed X-LiteBucket-Peer (or LITEBUCKET_STANDBY_PEERS).`, 'ruby', 'Rails 8+ Cloud VFS setup')}
<p><strong>Solid Queue with its database in the bucket has to run inside the web server, in a single Puma process,</strong> as above (Solid Queue 1.3.1 or newer). By default, it starts several processes that share its database and keep waiting for each other: in our tests, a new Rails app got 7 to 12 jobs done per minute out of 106, and 35 to 46% of the attempts to enqueue a job failed. In one process, it kept up with 106 jobs per minute without an error. <strong>Use <code>async</code> only inside Puma, not in a job container of its own:</strong> there, the newest commits were missing in 12 of 12 stops with a running job.</p>
<ul>
  <li><strong>You have more than one process if</strong> <code>WEB_CONCURRENCY</code> is set (<code>1</code> is already one worker next to the main process), <code>config/puma.rb</code> contains <code>workers</code>, <code>config/deploy.yml</code> has a role that runs <code>bin/jobs</code>, or a second server is up all the time. You notice it by <code>database is locked</code> in the log and by pages that take many seconds. In a rolling deploy, two overlap for some seconds: no row was missing in our 16 test deploys, but pages can take several seconds then, and now and then one ends with an error.</li>
  <li><strong>Leave out <code>plugin :litebucket</code>, and remove it from <code>config/puma.rb</code> if you have it.</strong> With it, Puma ends with an error at every stop, and jobs that were interrupted don't run again by themselves.</li>
  <li><strong>Jobs that are still running after 5 seconds when the app stops:</strong> the newest commits can be missing without a message, in our tests in 7 to 58% of the stops with such jobs. Keep jobs shorter, or split long ones into short steps. With your app's own database in strict mode, no row was missing in 52 such stops, but each write then takes as long as two requests to the bucket.</li>
  <li><strong>To restart, stop Puma and start it again.</strong> Don't use <code>bin/rails restart</code>, <code>pumactl restart</code> or <code>SIGUSR2</code>: they replace the process without ending it.</li>
  <li><strong>A job that is running when the app stops runs a second time after the restart,</strong> even if it finished in time.</li>
</ul>
<p>Databases in local files with <code>litebucket-replicate</code> aren't affected. <a href="https://github.com/cole-robertson/litebucket/blob/main/ruby/litebucket/README.md#solid-queue-with-its-database-in-the-bucket">More about this</a> in the gem's README.</p>

${h3('node-python', 'Node.js 24+ (node:sqlite) & Python 3 (sqlite3)')}
<p>First-class prebuilt native packages ship for <strong>Node.js 24+</strong> (single dual-load N-API + <code>node:sqlite</code> VFS) and <strong>Python 3.9+</strong> (zero-dependency <code>ctypes</code> + stdlib <code>sqlite3</code>) — including Cloud VFS, in-process Gear 1 WAL replication, multi-replica write-forwarding middleware, Drizzle / SQLAlchemy adapters, and 1-PUT CoW branching for AI agent sandboxes. <a href="#rails-ruby">On a Mac, cloud databases don't open yet.</a></p>
${tabs([
  {
    label: 'Node.js 24 + Drizzle & AI Agents',
    lang: 'javascript',
    file: 'app.mjs',
    code: `import { openDatabase, branch, gcBranches } from 'litebucket';
import { createWriteForwardingMiddleware } from 'litebucket/middleware';
import { createDrizzleProxy, wrapBetterSqlite3, AgentStateBrancher } from 'litebucket/adapters';

// Cloud VFS (zero local disk, 1-PUT envelope encryption enabled)
const sqlite = openDatabase('myapp/primary', { sync: 'strict', envelope: true });

// Works directly with Drizzle ORM (drizzle-orm/sqlite-proxy) or better-sqlite3 ergonomics
const proxy = createDrizzleProxy(sqlite);
const compat = wrapBetterSqlite3(sqlite);

// 1-PUT CoW branch -> diff -> atomic CAS promote -> expired-branch reaper
const agent = new AgentStateBrancher('myapp/primary', { defaultTtlSeconds: 3600 });
const { prefix, report } = agent.fork('pr-42');
const diff = agent.diff(prefix, { includeTables: true });
agent.promote(prefix, { expectParentTxid: report.source_txid });
gcBranches('myapp/primary');`,
  },
  {
    label: 'Python 3 + SQLAlchemy & AI Agents',
    lang: 'python',
    file: 'app.py',
    code: `import litebucket
from litebucket.middleware import WriteForwardingMiddleware
from litebucket.adapters import sqlalchemy_creator, AgentCheckpointStore

# Cloud VFS (zero local disk, stdlib sqlite3)
conn = litebucket.connect("myapp/primary", sync="strict", envelope=True)

# Drop-in SQLAlchemy creator (zero extra deps)
# engine = create_engine("sqlite://", creator=sqlalchemy_creator("myapp/primary"))

# FastAPI / Starlette ASGI write-forwarding middleware
# app = WriteForwardingMiddleware(app, prefix="myapp/primary")

# AI Agent 1-PUT CoW Checkpointer (LangGraph / OpenAI Agents / CrewAI)
store = AgentCheckpointStore("myapp/primary", default_ttl_seconds=3600)
cp = store.save_checkpoint("step-1", ttl_seconds=3600)
with store.branch_sandbox("speculative-tool", keep_on_success=True) as (sconn, branch_prefix):
    sconn.execute("UPDATE state SET value = ?", ("candidate",))
    sconn.commit()
diff = store.diff(branch_prefix, include_tables=True)
store.promote(branch_prefix, expect_parent_txid=cp["report"]["source_txid"])
store.reap_expired()`,
  },
  {
    label: 'Ops: AWS IAM, verify --deep, Litestream & 1-PUT Rekey',
    lang: 'bash',
    file: 'Shell',
    code: `# Zero-secret AWS ECS/EKS/EC2 IAM (only LITEBUCKET_BUCKET needed!)
export LITEBUCKET_BUCKET=my-prod-sqlite

# Gear 1 WAL replicator with persisted WAL resume, lossless checkpoints & Prometheus /metrics
litebucket replicate /data --metrics-addr 127.0.0.1:9100 --max-lag-secs 30 -- ./your-app

# Zero-disk streaming deep verification (full or sampled)
litebucket verify --prefix prod/main --deep
litebucket verify --prefix prod/main --deep --sample-pages 64

# Zero-bloat migration from Litestream v0.5+ (local dir or s3://prefix)
litebucket import-litestream --from /var/backups/litestream --to prod/main

# Git-for-SQLite: 1-PUT CoW branch, diff, TTL refresh, atomic CAS promote & reaper
litebucket branch --from prod/main --to preview/pr-42 --ttl 24h
litebucket diff --from prod/main --to preview/pr-42 --tables
litebucket ttl --prefix preview/pr-42 --ttl 48h
litebucket promote --from preview/pr-42 --to prod/main --expect-txid 42
litebucket gc-branches --prefix prod/main

# 1-PUT O(1) Envelope KEK rotation (0 chunks rewritten even on 100 GB DBs!)
# Not for a backup that a replicator writes: afterwards, it can't be restored
LITEBUCKET_PREVIOUS_ENCRYPTION_KEY=$OLD_KEK LITEBUCKET_ENCRYPTION_KEY=$NEW_KEK \\
  litebucket rekey --prefix prod/main --envelope --kek-id kms-v2`,
  },
])}

${h3('kamal', 'Kamal or any VPS (CLI or Cloud VFS)')}
<p>For non-Ruby apps on a VPS, supervise your process with one command (auto-discovers <code>production.sqlite3</code> + <code>tenants/</code> + <code>litebucket.lock</code>). On a new server, it fetches <code>production.sqlite3</code> first and starts your app only then:</p>
${code(`litebucket replicate /data -- ./your-app`, 'bash')}
<p><strong>Behind <code>migrate &amp;&amp;</code> or in a start script, write <code>exec litebucket …</code>,</strong> or the newest rows can be missing in the bucket after a stop. In a systemd unit, set <code>KillMode=mixed</code>, or your app gets <code>SIGTERM</code> twice. An image of <code>php:apache</code> needs a line as well, and up to v0.8.3 also those of <code>php-fpm</code> and nginx: <a href="#stop-signal">all of it, and why</a>.</p>
<p>Or use Cloud VFS with a persistent L2 cache across restarts:</p>
${code(`
env:
  clear:
    DATABASE_URL: litebucket://prod/main
    LITEBUCKET_DISK_CACHE_PERSISTENT: 1
    LITEBUCKET_DISK_CACHE_DIR: /storage/litebucket-cache
  secret:
    - LITEBUCKET_BUCKET
    - AWS_ACCESS_KEY_ID
    - AWS_SECRET_ACCESS_KEY
    - LITEBUCKET_ENCRYPTION_KEY
volumes:
  - /var/lib/my-app/storage:/storage`, 'yaml', 'config/deploy.yml')}
<p>Whatever the platform, run <code>litebucket doctor</code> against the bucket once before the first deploy.</p>
`);

section('use-cases-and-physics', 'Use cases & physics', 'Architecture', 'Benchmarks, <em>honest physics</em>, and comparisons.',
  'Where LiteBucket wins decisively, measured 40 ms WAN performance, and where another database is the better tool.',
  `
${h3('git-for-sqlite', 'Git-for-SQLite on raw S3 &amp; R2')}
<p>Because LiteBucket stores compacted state in immutable 16 MB chunks behind a CAS-fenced <code>manifest.json</code>, every branch, schema/row diff, TTL extension, and atomic fast-forward promotion runs directly against object storage with zero database server:</p>
${code(SNIP_GIT_SQLITE_CLI, 'bash', 'Shell')}

${h3('wan-benchmarks', 'Measured 40 ms WAN performance &amp; tradeoffs')}
${table(['Workload', 'Measured (release, 40 ms WAN)', 'Network I/O'], [
  ['<strong>Small DB cold boot (144 KB LZ4 inline)</strong>', '<code>42.0 ms</code> (1.05 RTTs)', '1 GET, 0 Ranges, 10.4 KB'],
  ['<strong>10 MB DB cold boot + indexed query (<code>boot_pack</code>)</strong>', '<code>81.2 ms</code> (2.03 RTTs)', '2 GETs, 0 Ranges, 28.3 KB'],
  ['<strong>4 MB cold full table scan (pipelined HTTP/2)</strong>', '<code>205.6 ms</code>', '7 Ranges, 4,012 KB, 0 dup bytes'],
  ['<strong>Strict 1-thread commits (RPO = 0), measured with <code>v0.8.1</code></strong>', '<code>12.5 TPS</code> (2 round trips/commit)', '1 PUT/txn, with or without the write lease'],
  ['<strong>Batched 8-thread commits + flush (200 txns)</strong>', '<code>1,217.6 TPS</code> (<code>164.3 ms</code>)', '2 S3 PUTs'],
  ['<strong>Multi-core warm L1 reads (16 threads)</strong>', '<code>1.12M–1.25M QPS</code>', '0 S3 misses (lock-free S3-FIFO RAM)'],
  ['<strong>Instant CoW branch / Envelope KEK rotation</strong>', '<code>~50 ms</code> (1 S3 PUT)', '0 chunk copies / 0 chunks rewritten'],
])}
${callout('Honest physics: where NOT to use LiteBucket', '<p>SQLite is single-writer per database, and strict durable writes obey the speed of light (~40–180 ms S3 PUT RTT). LiteBucket is unbeatable for <strong>database-per-tenant SaaS</strong> (100–100,000+ DBs at $0 idle compute), <strong>AI agent sandboxes &amp; evals</strong>, <strong>PR previews</strong>, and <strong>read-heavy ephemeral apps</strong>. For high-contention single-database OLTP (&gt;500 strict writes/sec into one shared DB) or active-active multi-region writes to the same file, use Postgres or CockroachDB.</p>')}

${h3('compare-alternatives', 'LiteBucket vs Litestream, Turso, and Neon')}
${table(['Capability', 'LiteBucket', 'Litestream / sqlite-js-stream', 'Turso / libSQL', 'Neon / Postgres'], [
  ['<strong>Zero sidecar &amp; zero DB server</strong>', 'Yes (in-process VFS &amp; WAL)', 'Sidecar / local disk only', 'Managed vendor server', 'Managed compute proxy'],
  ['<strong>Persistent VPS + ephemeral Cloud VFS</strong>', 'Both gears, one format', 'Local disk + full restore', 'Cloud / embedded sync', 'Client-server TCP'],
  ['<strong>Cold boot on multi-GB DB</strong>', '1–2 RTTs + lazy 4 KB Ranges', 'Downloads full DB first', 'Remote RTT / sync', 'Compute wake'],
  ['<strong>Split-brain fencing</strong>', 'S3 <code>If-None-Match: *</code> CAS', 'None', 'Server primary', 'Primary server'],
  ['<strong>1-PUT CoW branch + diff + CAS promote</strong>', 'Built-in + <code>--ttl</code> reaper', 'No', 'Vendor API', 'Platform feature'],
  ['<strong>1-PUT Envelope KEK rotation</strong>', 'Built-in (<code>rekey --envelope</code>)', 'No', 'Vendor-managed', 'Vendor-managed'],
  ['<strong>Storage &amp; idle cost (1,000 DBs)</strong>', '$0 compute · $0.015/GB R2', 'Your bucket + VPS disk', 'Per-row read/write billing', 'Compute + storage'],
])}
<p>Read the full architecture &amp; Deterministic Simulation Testing deep dive on the <a class="textlink" href="${LINKS.blog}">LiteBucket Engineering Blog ${ICON.arrow}</a>.</p>
`);

section('configuration', 'Configuration', 'Reference', 'Environment <em>variables</em>.',
  'Everything has a production default. URL parameters override env vars, and env vars override builder defaults.',
  `
${table(['Variable', 'Default', 'Purpose'], [
  ['<code>DATABASE_URL</code>', '—', 'Set <code>litebucket://&lt;prefix&gt;</code> (e.g. <code>litebucket://prod/main?sync=strict</code>) for Cloud VFS; local <code>sqlite://...</code> stays plain local SQLite.'],
  ['<code>LITEBUCKET_DISK</code>', 'default attached bucket', 'Optional disk name selector when multiple buckets are attached via <code>LARAVEL_CLOUD_DISK_CONFIG</code>.'],
  ['<code>LITEBUCKET_PREFIX</code>', 'from <code>DATABASE_URL</code> or <code>app/db</code>', 'Optional override when not using <code>DATABASE_URL=litebucket://...</code>.'],
  ['<code>LITEBUCKET_SYNC_MODE</code>', '<code>batched</code>', '<code>batched</code> or <code>strict</code> (Cloud VFS).'],
  ['<code>LITEBUCKET_WRITE_LEASE</code>', '<code>1</code> (Ruby, Laravel)<br><code>0</code> (others)', 'Fenced single-writer lease (Cloud VFS). <a href="#write-lease">All writers of a database must use it</a>.'],
  ['<code>LITEBUCKET_FLUSH_INTERVAL_MS</code>', '<code>100</code>', 'Fallback flush timer in Batched mode.'],
  ['<code>LITEBUCKET_FLUSH_MAX_PAGES</code>', '<code>64</code>', 'Flush synchronously once this many pages are staged.'],
  ['<code>LITEBUCKET_RAM_CACHE_MB</code>', '<code>64</code>', 'Process-wide shared L1 RAM page cache budget across all open DBs/tenants; <code>0</code> disables.'],
  ['<code>LITEBUCKET_DISK_CACHE_MB</code>', '<code>0</code> cloud / <code>64</code> VPS', 'Process-wide shared L2 NVMe cache budget across all open DBs, auto-clamped by <code>statvfs</code> headroom; <code>0</code> disables.'],
  ['<code>LITEBUCKET_WARMUP</code>', '<code>auto</code>', 'Cold-open warmup strategy: <code>auto</code> (full DB when it fits in L1, else manifest <code>hot_page_ranges</code>), <code>full</code>, <code>hotlist</code>, or <code>off</code>.'],
  ['<code>LITEBUCKET_HOTLIST</code>', '<code>1</code>', 'Persist SQLite B-tree interior + hot L1 working-set <code>hot_page_ranges</code> in <code>manifest.json</code> on compaction and shutdown.'],
  ['<code>LITEBUCKET_CACHE_PAGES</code>', 'shared L1', 'Optional per-DB L1 override in 4 KB pages (normally use <code>LITEBUCKET_RAM_CACHE_MB</code>).'],
  ['<code>LITEBUCKET_DISK_CACHE_DIR</code>', 'OS temp dir', 'Where the L2 cache lives.'],
  ['<code>LITEBUCKET_DISK_CACHE_PERSISTENT</code>', 'off', 'Keep the L2 cache across restarts.'],
  ['<code>LITEBUCKET_REFRESH_MS</code>', '<code>500</code>', 'Background catch-up interval on active standbys.'],
  ['<code>LITEBUCKET_STANDBY_IDLE_SECS</code>', '<code>30</code>', 'Pause background standby polling after N idle seconds (<code>0</code> disables).'],
  ['<code>LITEBUCKET_COMPACT_EVERY</code>', '<code>16</code>', 'Auto-compact every N transactions.'],
  ['<code>LITEBUCKET_RETAIN_TXIDS</code>', '<code>32</code>', 'Transactions that cleanup always keeps.'],
  ['<code>LITEBUCKET_RETAIN_HOURS</code>', '<code>168</code> (Disk) / off (VFS)', 'Hours that commits stay in the bucket (<code>168</code> = 7 days). Restores usually reach back only to the last compaction, see <a href="#restore">Known problem</a>.'],
  ['<code>LITEBUCKET_ENCRYPTION_KEY</code>', 'off', 'AES-256-GCM key: 64-char hex, base64, or <code>pass:</code> (600k PBKDF2).'],
  ['<code>LITEBUCKET_ENCRYPTION_ENVELOPE</code>', 'off', 'Wrap a random per-DB DEK in <code>manifest.json</code> so future KEK rotations take 1 S3 PUT (<code>rekey --envelope</code>).'],
  ['<code>LITEBUCKET_AWS_IMDS</code>', 'off', 'Enable EC2 IMDSv2 dynamic IAM credentials (ECS Task Roles &amp; EKS IRSA auto-detect automatically).'],
  ['<code>LITEBUCKET_METRICS_ADDR</code>', 'off', 'Expose Gear 1 Prometheus <code>/metrics</code>, <code>/healthz</code>, and <code>/ready</code> HTTP endpoints in <code>litebucket replicate</code>. <code>/ready</code> answers 200 once the first pass was good, and 503 if the last good one is more than <code>--max-lag-secs</code> ago, also because <code>production.sqlite3</code> or a <code>--db</code> file was there and is gone. It stays at 200 if only one of several databases keeps failing: set an alert for <code>litebucket_wal_prefix_failing</code>, which says 1 for that one.'],
  ['<code>LITEBUCKET_PREVIOUS_ENCRYPTION_KEY</code>', '—', 'A second key, only for reading: the new one in the first deploy of a <a href="#key-rotation">rotation</a>, the old one after that.'],
  ['<code>LITEBUCKET_TENANT_KEY_ID</code>', '—', 'Default tenant for CLI and Artisan key derivation.'],
  ['<code>LITEBUCKET_ADVERTISE_ADDR</code>', '—', 'This replica\'s private URL; enables HMAC write forwarding, push invalidations &amp; RYW cookies.'],
  ['<code>LITEBUCKET_STANDBY_PEERS</code>', 'auto-discovered', 'Optional comma-separated private URLs of standby replicas for immediate Primary→Standby commit push invalidations (<code>POST /_litebucket/notify</code>).'],
  ['<code>LITEBUCKET_ALLOWED_PEERS</code>', '—', 'Optional comma-separated allowlist of peer host[:port] targets for write forwarding &amp; push notifications.'],
])}
<p>Bucket credentials are covered in <a href="#connect-a-bucket">Connect a bucket</a>. The full API is on <a href="${LINKS.docsrs}" rel="noopener">docs.rs</a>.</p>
`);

// ---------- page chrome ----------
const THEME_BOOT = `<script>(function(){try{var t=localStorage.getItem('theme');if(t!=='light'&&t!=='dark'){t=matchMedia('(prefers-color-scheme: dark)').matches?'dark':'light'}document.documentElement.dataset.theme=t}catch(e){document.documentElement.dataset.theme='light'}})()</script>`;

const sectionHtml = SECTIONS.map((s, i) => {
  const n = String(i + 1).padStart(2, '0');
  s.n = n;
  s.subs = [...s.body.matchAll(/<h3 id="([^"]+)">.*?<\/a>(.*?)<\/h3>/g)].map((m) => ({ id: m[1], html: m[2], text: strip(m[2]) }));
  return `<section class="doc-section" aria-labelledby="${s.id}">
  <div class="kicker"><span class="n">${n}</span>${s.kicker}</div>
  <h2 id="${s.id}"><a class="anchor" href="#${s.id}" aria-hidden="true" tabindex="-1">#</a>${s.title}</h2>
  <p class="lede">${s.lede}</p>
  <div class="prose">${s.body}</div>
</section>`;
}).join('\n');

// Search index: one entry per section and sub-section, with a text excerpt for matching.
const searchIndex = SECTIONS.flatMap((s) => {
  const parts = s.body.split(/(?=<h3 id=")/);
  const entries = [{ t: s.nav, g: s.nav, u: `#${s.id}`, k: 'h2', x: strip(s.lede + ' ' + parts[0]).slice(0, 400) }];
  parts.slice(1).forEach((p, j) => entries.push({ t: s.subs[j].text, g: s.nav, u: `#${s.subs[j].id}`, k: 'h3', x: strip(p).slice(0, 400) }));
  return entries;
});

const sideToc = SECTIONS.map((s) => `<li><a href="#${s.id}"><span class="num">${s.n}</span>${esc(s.nav)}</a>${s.subs.length ? `<ul>${s.subs.map((h) => `<li><a href="#${h.id}">${h.html}</a></li>`).join('')}</ul>` : ''}</li>`).join('');

const desc = 'Durable SQLite directly on S3, Cloudflare R2, and Laravel Cloud Object Storage for Rust, Ruby/Rails, Node.js 24, and Python 3. Git-for-SQLite branching, 1-PUT envelope KEK rotation, zero sidecar, zero proxy, zero Postgres.';
const css = readFileSync(join(here, 'src', 'site.css'), 'utf8');
const js = readFileSync(join(here, 'src', 'site.js'), 'utf8');
const json = JSON.stringify(searchIndex).replace(/</g, '\\u003c');

const html = `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
${THEME_BOOT}
<title>LiteBucket — Durable SQLite on S3, R2 &amp; Laravel Cloud</title>
<meta name="description" content="${esc(desc)}">
<link rel="canonical" href="${SITE}/">
<meta property="og:type" content="website">
<meta property="og:site_name" content="litebucket.dev">
<meta property="og:title" content="LiteBucket — SQLite on S3 or R2">
<meta property="og:description" content="${esc(desc)}">
<meta property="og:url" content="${SITE}/">
<meta property="og:image" content="${SITE}/og-image.png">
<meta property="og:image:width" content="1600">
<meta property="og:image:height" content="900">
<meta property="og:image:alt" content="LiteBucket — SQLite on S3 or R2 with zero persistent disk and no sidecar">
<meta name="twitter:card" content="summary_large_image">
<meta name="twitter:image" content="${SITE}/og-image.png">
<meta name="theme-color" content="#fafaf9" media="(prefers-color-scheme: light)">
<meta name="theme-color" content="#08090a" media="(prefers-color-scheme: dark)">
<link rel="icon" href="/favicon.svg" type="image/svg+xml">
<link rel="alternate" type="text/markdown" href="/llms.txt" title="LLM Documentation Index">
<link rel="preconnect" href="https://fonts.googleapis.com">
<link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
<link rel="stylesheet" href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700&family=Instrument+Serif:ital@1&family=JetBrains+Mono:wght@400;500;600&display=swap">
<style>
${css}
.wordmark .logo, .family .fam-logo svg { stroke: none; }
</style>
</head>
<body>
<a class="skip" href="#content">Skip to content</a>
<header class="topbar">
  <div class="topbar-inner">
    <button class="icon-btn menu-btn" type="button" aria-label="Open navigation" data-open-nav>${ICON.menu}</button>
    <a class="wordmark" href="/" aria-label="litebucket.dev home">${LOGO}<span>litebucket<span class="tld">.dev</span></span></a>
    <span class="ver">v0.7</span>
    <nav class="toplinks" aria-label="Primary">
      <a href="#quick-start">Docs</a>
      <a href="${LINKS.playground}">Playground</a>
      <a href="${LINKS.agents}">AI Agents</a>
      <a href="${LINKS.blog}">Blog</a>
      <a href="#use-cases-and-physics">Benchmarks</a>
      <a href="${LINKS.github}" rel="noopener">GitHub</a>
    </nav>
    <div class="topbar-actions">
      <button class="search-trigger" type="button" data-open-search aria-label="Search documentation">${ICON.search}<span>Search</span><kbd>⌘K</kbd></button>
      <a class="icon-btn" href="${LINKS.github}" rel="noopener" aria-label="GitHub repository">${ICON.github}</a>
      <button class="icon-btn" type="button" data-theme-toggle aria-label="Toggle dark mode"><span class="i-sun">${ICON.sun}</span><span class="i-moon">${ICON.moon}</span></button>
    </div>
  </div>
</header>

<main id="content">
  <section class="hero">
    <div class="wrap">
      <a class="eyebrow" href="${LINKS.playground}"><span class="dot"></span>Storage-Independent SQLite Branching + Column-Level 3-Way Merge + Data PRs — Try it live →</a>
      <h1>Branchable, durable SQLite — <em>local or&nbsp;cloud</em>.</h1>
      <ul class="nots" aria-label="What you don't need"><li>No sidecar.</li><li>No proxy.</li><li>No Postgres.</li><li>No bucket required.</li></ul>
      <p class="sub">Git-for-SQLite on any local <code>.sqlite3</code> file (CoW reflinks, column-level 3-way SQL merge, SQL invariant checks, Data PRs) — with optional S3/R2 WAL replication for VPS disks or zero-disk Cloud VFS for ephemeral containers and AI agent fleets.</p>
      <div class="cta">
        <a class="btn primary" href="${LINKS.playground}">Launch Playground ${ICON.arrow}</a>
        <a class="btn" href="${LINKS.agents}">For AI Agents</a>
        <a class="btn ghost" href="${LINKS.blog}">Engineering Deep Dive</a>
        <a class="btn ghost" href="${LINKS.github}" rel="noopener">${ICON.github}GitHub</a>
      </div>
      <button class="install" type="button" data-copy="curl -fsSL https://raw.githubusercontent.com/cole-robertson/litebucket/main/scripts/install.sh | sh" aria-label="Copy install command"><span class="prompt">$</span><code>curl -fsSL https://raw.githubusercontent.com/cole-robertson/litebucket/main/scripts/install.sh | sh</code><span class="copy-label">Copy</span></button>
    </div>
  </section>

  <section class="showcase" aria-label="Code examples">
    <div class="wrap showcase-grid">
      <div class="showcase-copy">
        <h2>Stock SQLite in your stack.<br><em>Branch locally or on&nbsp;S3</em>.</h2>
        <p>Use upstream SQLite in Rust (<code>laravel-litebucket</code> / <code>rusqlite</code>), Rails 8+, Node.js 24 (<code>node:sqlite</code> + Drizzle), or Python 3 (<code>sqlite3</code> + SQLAlchemy / AI agents) with zero sidecar and zero vendor per-row pricing.</p>
        <ul class="checks">
          <li>Local Native Branching (0 S3 creds, CoW reflinks, column-level 3-way merge &amp; Data PRs)</li>
          <li>Optional S3/R2 durability: in-process WAL replication OR zero-disk Cloud VFS (1-PUT CoW)</li>
          <li>Pairs with <a href="${LINKS.tenanted}" rel="noopener">tenanted.dev</a> for isolated database-per-tenant SaaS</li>
        </ul>
        <a class="textlink" href="#quick-start">Quick start ${ICON.arrow}</a>
      </div>
      ${tabs([
        { label: 'Rust', lang: 'rust', file: 'src/main.rs', code: SNIP_MAIN },
        { label: 'Node 24 + Drizzle', lang: 'javascript', file: 'app.mjs', code: SNIP_NODE_HERO },
        { label: 'Python + AI Agents', lang: 'python', file: 'agent.py', code: SNIP_PYTHON_HERO },
        { label: 'Rails 8', lang: 'yaml', file: 'config/database.yml', code: SNIP_RAILS_HERO },
        { label: 'Git-for-SQLite CLI', lang: 'bash', file: 'Shell', code: SNIP_GIT_SQLITE_CLI },
      ])}
    </div>
  </section>

  <section class="pillars" aria-label="Highlights">
    <div class="wrap pillars-grid">
      <div class="pillar"><span class="k">Cold boot &amp; reads</span><strong>1-RTT Boot &amp; 1.1M QPS</strong><p>42 ms 1-RTT inline boot, 81 ms 10 MB <code>boot_pack</code>, lazy 4 KB Range GETs, and lock-free S3-FIFO L1 RAM cache.</p></div>
      <div class="pillar"><span class="k">Git for SQLite</span><strong>Local or 1-PUT Cloud Branching</strong><p>Branch any local <code>.sqlite3</code> (0 S3 creds, CoW reflinks) or multi-GB S3 DB (0 chunks copied), with column-level 3-way SQL merge, <code>--validate-sql</code> invariants &amp; Data PRs.</p></div>
      <div class="pillar"><span class="k">Zero-trust crypto</span><strong>1-PUT Envelope KEK Rotation</strong><p>Per-page AES-256-GCM + per-tenant HKDF + <code>rekey --envelope</code> rotating master keys in 1 PUT (0 chunks rewritten).</p></div>
      <div class="pillar"><span class="k">Verified correctness</span><strong>9-World DST &amp; 19 Mutants</strong><p><code>If-None-Match: *</code> CAS fencing, ambiguous-503 CRC64 recovery, and OS <code>SIGKILL</code>/<code>SIGSTOP</code> chaos proofs.</p></div>
    </div>
  </section>

  <div class="docs-shell">
    <aside class="sidebar" id="sidebar" aria-label="Documentation">
      <div class="sidebar-head"><span class="wordmark">${LOGO}<span>litebucket<span class="tld">.dev</span></span></span><button class="icon-btn" type="button" aria-label="Close navigation" data-close-nav>${ICON.close}</button></div>
      <button class="sidebar-search" type="button" data-open-search>${ICON.search}<span>Quick search</span><kbd>⌘K</kbd></button>
      <div class="side-label">Documentation</div>
      <ol class="side-toc">${sideToc}</ol>
      <div class="side-label">Resources</div>
      <ul class="side-links">
        <li><a href="${LINKS.playground}">Interactive Playground</a></li>
        <li><a href="${LINKS.agents}">AI Agents Landing Page</a></li>
        <li><a href="${LINKS.blog}">Engineering blog</a></li>
        <li><a href="${LINKS.demo}" rel="noopener">Live demo</a></li>
        <li><a href="${LINKS.tenanted}" rel="noopener">tenanted.dev</a></li>
        <li><a href="${LINKS.docsrs}" rel="noopener">API reference (docs.rs)</a></li>
        <li><a href="${LINKS.crates}" rel="noopener">crates.io</a></li>
        <li><a href="${LINKS.rubygems}" rel="noopener">RubyGems</a></li>
        <li><a href="${LINKS.releases}" rel="noopener">Node 24 &amp; Python 3 (release files)</a></li>
        <li><a href="${LINKS.github}" rel="noopener">GitHub</a></li>
        <li><a href="/llms.txt">llms.txt</a></li>
      </ul>
    </aside>
    <div class="nav-scrim" data-close-nav></div>
    <div class="doc">
${sectionHtml}
    </div>
  </div>
</main>

<footer class="footer">
  <div class="footer-inner">
    <div class="footer-brand">
      <a class="wordmark" href="/">${LOGO}<span>litebucket<span class="tld">.dev</span></span></a>
      <p>Durable SQLite on S3, R2 &amp; Laravel Cloud for Rust, Rails 8, Node.js 24 &amp; Python 3. MIT licensed.</p>
    </div>
    <div class="footer-col"><h4>Docs</h4><ul>${SECTIONS.slice(0, 6).map((s) => `<li><a href="#${s.id}">${esc(s.nav)}</a></li>`).join('')}</ul></div>
    <div class="footer-col"><h4>Packages</h4><ul>
      <li><a href="${LINKS.crates}" rel="noopener">laravel-litebucket (crates.io)</a></li>
      <li><a href="${LINKS.cratesCli}" rel="noopener">litebucket CLI (crates.io)</a></li>
      <li><a href="${LINKS.rubygems}" rel="noopener">litebucket (RubyGems)</a></li>
      <li><a href="${LINKS.releases}" rel="noopener">Node.js &amp; Python (release files)</a></li>
      <li><a href="${LINKS.github}" rel="noopener">GitHub</a></li>
    </ul></div>
    <div class="footer-col"><h4>Resources</h4><ul>
      <li><a href="${LINKS.playground}">Interactive Playground</a></li>
      <li><a href="${LINKS.agents}">For AI Agents</a></li>
      <li><a href="${LINKS.blog}">Engineering Blog</a></li>
      <li><a href="${LINKS.tenanted}" rel="noopener">tenanted.dev</a></li>
      <li><a href="${LINKS.demo}" rel="noopener">Live demo</a></li>
      <li><a href="/llms.txt">llms.txt</a></li>
      <li><a href="/llms-full.txt">llms-full.txt</a></li>
    </ul></div>
  </div>
  <div class="footer-base"><span>laravel-litebucket v${VERSION} · litebucket CLI v${CLI_VERSION} · RubyGem v${GEM_VERSION} · Node.js v${NODE_VERSION} · Python v${PYTHON_VERSION}</span><span>Not an official Laravel project.</span></div>
</footer>

<div class="search-overlay" id="search" hidden>
  <div class="search-box" role="dialog" aria-modal="true" aria-label="Search documentation">
    <div class="search-input">${ICON.search}<input type="search" placeholder="Search the docs…" autocomplete="off" spellcheck="false" aria-label="Search"><kbd>Esc</kbd></div>
    <ul class="search-results" role="listbox"></ul>
    <div class="search-foot"><span><kbd>↑</kbd><kbd>↓</kbd> navigate</span><span><kbd>↵</kbd> open</span></div>
  </div>
</div>
<script type="application/json" id="search-index">${json}</script>
<script>
${js}
</script>
</body>
</html>
`;

// ---------- static assets ----------
const FAVICON = `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 24 24"><style>.i{fill:#141417}.a{fill:#0f766e}@media (prefers-color-scheme: dark){.i{fill:#f4f4f5}.a{fill:#2dd4bf}}</style><rect class="a" x="2" y="2.5" width="20" height="5.5" rx="2"/><rect class="i" x="3.75" y="9.75" width="16.5" height="5.5" rx="2" opacity=".9"/><rect class="i" x="5.5" y="17" width="13" height="5" rx="2" opacity=".38"/></svg>
`;

const OG = `<svg xmlns="http://www.w3.org/2000/svg" width="1200" height="630" viewBox="0 0 1200 630">
  <defs>
    <pattern id="g" width="32" height="32" patternUnits="userSpaceOnUse"><path d="M32 0H0V32" fill="none" stroke="#1c1d21" stroke-width="1"/></pattern>
    <radialGradient id="glow" cx="0.85" cy="0.15" r="0.6"><stop offset="0" stop-color="#2dd4bf" stop-opacity=".22"/><stop offset="1" stop-color="#2dd4bf" stop-opacity="0"/></radialGradient>
  </defs>
  <rect width="1200" height="630" fill="#08090a"/>
  <rect width="1200" height="630" fill="url(#g)"/>
  <rect width="1200" height="630" fill="url(#glow)"/>
  <g transform="translate(80 84) scale(2.4)">
    <rect x="2" y="2.5" width="20" height="5.5" rx="2" fill="#2dd4bf"/>
    <rect x="3.75" y="9.75" width="16.5" height="5.5" rx="2" fill="#f4f4f5" opacity=".9"/>
    <rect x="5.5" y="17" width="13" height="5" rx="2" fill="#f4f4f5" opacity=".38"/>
  </g>
  <text x="152" y="124" font-family="Inter, -apple-system, 'Segoe UI', Helvetica, Arial, sans-serif" font-size="34" font-weight="650" fill="#f4f4f5" letter-spacing="-0.5">litebucket<tspan fill="#a1a1aa" font-weight="500">.dev</tspan></text>
  <text font-family="Inter, -apple-system, 'Segoe UI', Helvetica, Arial, sans-serif" font-size="68" font-weight="700" fill="#f4f4f5" letter-spacing="-2.6">
    <tspan x="80" y="280">Durable SQLite directly on</tspan>
    <tspan x="80" y="362">S3, R2, and Laravel Cloud</tspan>
    <tspan x="80" y="444">Object Storage.</tspan>
  </text>
  <text x="80" y="528" font-family="'JetBrains Mono', ui-monospace, Menlo, Consolas, monospace" font-size="28" font-weight="500" fill="#5eead4">No sidecar.  No proxy.  No Postgres.</text>
  <text x="1120" y="584" text-anchor="end" font-family="'JetBrains Mono', ui-monospace, Menlo, Consolas, monospace" font-size="20" fill="#71717a">cargo add laravel-litebucket</text>
</svg>
`;

const HEADERS = `/*
  X-Content-Type-Options: nosniff
  Referrer-Policy: strict-origin-when-cross-origin
  X-Frame-Options: DENY
/favicon.svg
  Cache-Control: public, max-age=86400
/og-image.png
  Cache-Control: public, max-age=86400
`;

// ---------- blog page rendered from docs/blog/why-litebucket.md ----------
function renderMarkdownToHtml(md) {
  const inline = (txt) => esc(txt)
    .replace(/`([^`]+)`/g, '<code>$1</code>')
    .replace(/\*\*([^*]+)\*\*/g, '<strong>$1</strong>')
    .replace(/\*([^*]+)\*/g, '<em>$1</em>')
    .replace(/\[([^\]]+)\]\(([^)]+)\)/g, (_, label, href) => `<a href="${href}" rel="noopener">${label}</a>`);

  const lines = md.replace(/\r\n/g, '\n').split('\n');
  const outParts = [];
  let i = 0;
  let title = 'Why We Built LiteBucket';
  while (i < lines.length) {
    const line = lines[i];
    if (!line.trim()) { i++; continue; }
    if (line.startsWith('# ')) { title = line.slice(2).trim(); i++; continue; }
    if (line.trim() === '---') { outParts.push('<hr>'); i++; continue; }
    if (line.startsWith('```')) {
      const lang = line.slice(3).trim() || 'text';
      const buf = [];
      i++;
      while (i < lines.length && !lines[i].startsWith('```')) { buf.push(lines[i]); i++; }
      i++;
      const mapped = lang === 'js' ? 'javascript' : lang === 'sh' ? 'bash' : lang;
      outParts.push(code(buf.join('\n'), mapped));
      continue;
    }
    if (line.startsWith('## ')) {
      const text = line.slice(3).trim();
      const id = text.toLowerCase().replace(/[^a-z0-9]+/g, '-').replace(/^-|-$/g, '');
      outParts.push(`<h2 id="${id}"><a class="anchor" href="#${id}" aria-hidden="true" tabindex="-1">#</a>${inline(text)}</h2>`);
      i++; continue;
    }
    if (line.startsWith('### ')) {
      const text = line.slice(4).trim();
      const id = text.toLowerCase().replace(/[^a-z0-9]+/g, '-').replace(/^-|-$/g, '');
      outParts.push(`<h3 id="${id}"><a class="anchor" href="#${id}" aria-hidden="true" tabindex="-1">#</a>${inline(text)}</h3>`);
      i++; continue;
    }
    if (line.trim().startsWith('|') && i + 1 < lines.length && lines[i + 1].trim().startsWith('|---')) {
      const parseRow = (r) => r.trim().replace(/^\||\|$/g, '').split('|').map((c) => inline(c.trim()));
      const head = parseRow(line);
      i += 2;
      const rows = [];
      while (i < lines.length && lines[i].trim().startsWith('|')) { rows.push(parseRow(lines[i])); i++; }
      outParts.push(table(head, rows));
      continue;
    }
    if (/^\s*[-*]\s+/.test(line)) {
      const items = [];
      while (i < lines.length && /^\s*[-*]\s+/.test(lines[i])) {
        items.push(`<li>${inline(lines[i].replace(/^\s*[-*]\s+/, ''))}</li>`);
        i++;
      }
      outParts.push(`<ul>${items.join('')}</ul>`);
      continue;
    }
    if (/^\s*\d+\.\s+/.test(line)) {
      const items = [];
      while (i < lines.length && /^\s*\d+\.\s+/.test(lines[i])) {
        items.push(`<li>${inline(lines[i].replace(/^\s*\d+\.\s+/, ''))}</li>`);
        i++;
      }
      outParts.push(`<ol>${items.join('')}</ol>`);
      continue;
    }
    const para = [];
    while (i < lines.length && lines[i].trim() && !lines[i].startsWith('#') && !lines[i].startsWith('```') && lines[i].trim() !== '---' && !/^\s*([-*]|\d+\.)\s+/.test(lines[i]) && !lines[i].trim().startsWith('|')) {
      para.push(lines[i].trim());
      i++;
    }
    outParts.push(`<p>${inline(para.join(' '))}</p>`);
  }
  return { title, bodyHtml: outParts.join('\n') };
}

const blogMd = readFileSync(join(here, '..', 'docs', 'blog', 'why-litebucket.md'), 'utf8');
const { title: blogTitle, bodyHtml: blogBody } = renderMarkdownToHtml(blogMd);
const blogHtml = `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
${THEME_BOOT}
<title>${esc(blogTitle)} — litebucket.dev</title>
<meta name="description" content="Why we built LiteBucket: Git-for-SQLite, zero-disk Cloud VFS, 1-PUT envelope KEK rotation, and 9-world Deterministic Simulation Testing on raw S3 and Cloudflare R2.">
<link rel="canonical" href="${SITE}/blog/why-litebucket/">
<meta property="og:type" content="article">
<meta property="og:title" content="${esc(blogTitle)}">
<meta property="og:image" content="${SITE}/og-image.png">
<link rel="icon" href="/favicon.svg" type="image/svg+xml">
<link rel="preconnect" href="https://fonts.googleapis.com">
<link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
<link rel="stylesheet" href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700&family=Instrument+Serif:ital@1&family=JetBrains+Mono:wght@400;500;600&display=swap">
<style>
${css}
.wordmark .logo { stroke: none; }
.blog-shell { max-width: 780px; margin: 0 auto; padding: 3.5rem 1.5rem 6rem; }
.blog-kicker { font-family: var(--mono); font-size: .8rem; color: var(--accent); letter-spacing: .04em; text-transform: uppercase; margin-bottom: .75rem; }
.blog-shell h1 { font-size: clamp(2rem, 4vw, 2.75rem); line-height: 1.12; letter-spacing: -.03em; margin: 0 0 1.5rem; }
.blog-shell .prose h2 { margin-top: 2.75rem; padding-top: 1.5rem; border-top: 1px solid var(--border); }
.blog-shell .prose hr { border: 0; border-top: 1px solid var(--border); margin: 2rem 0; }
.blog-back { display: inline-flex; align-items: center; gap: .4rem; font-size: .9rem; color: var(--muted); text-decoration: none; margin-bottom: 2rem; }
.blog-back:hover { color: var(--fg); }
</style>
</head>
<body>
<header class="topbar">
  <div class="topbar-inner">
    <a class="wordmark" href="/" aria-label="litebucket.dev home">${LOGO}<span>litebucket<span class="tld">.dev</span></span></a>
    <span class="ver">Blog</span>
    <nav class="toplinks" aria-label="Primary">
      <a href="/#quick-start">Docs</a>
      <a href="${LINKS.playground}">Playground</a>
      <a href="${LINKS.agents}">AI Agents</a>
      <a href="/#use-cases-and-physics">Benchmarks</a>
      <a href="${LINKS.github}" rel="noopener">GitHub</a>
    </nav>
    <div class="topbar-actions">
      <a class="icon-btn" href="${LINKS.github}" rel="noopener" aria-label="GitHub repository">${ICON.github}</a>
      <button class="icon-btn" type="button" data-theme-toggle aria-label="Toggle dark mode"><span class="i-sun">${ICON.sun}</span><span class="i-moon">${ICON.moon}</span></button>
    </div>
  </div>
</header>
<main id="content" class="blog-shell">
  <a class="blog-back" href="/">← Back to litebucket.dev docs</a>
  <div class="blog-kicker">Engineering Deep Dive · LiteBucket v0.7</div>
  <h1>${esc(blogTitle)}</h1>
  <article class="prose">
${blogBody}
  </article>
</main>
<script>
${js}
</script>
</body>
</html>
`;

const out = (p, s) => writeFileSync(join(here, p), s);
const pkgDocs = join(here, '..', 'laravel-rust-pkg', 'laravel-litebucket', 'docs');
out('index.html', html);
out('favicon.svg', FAVICON);
out('og-image.svg', OG);
out('_headers', HEADERS);
out('llms.txt', readFileSync(join(pkgDocs, 'llms.txt'), 'utf8'));
out('llms-full.txt', `${readFileSync(join(pkgDocs, 'llms.txt'), 'utf8').trim()}\n\n---\n\n${readFileSync(join(pkgDocs, 'guide.md'), 'utf8').trim()}\n`);

mkdirSync(join(here, 'blog', 'why-litebucket'), { recursive: true });
out('blog/why-litebucket/index.html', blogHtml);
out('blog/index.html', '<!doctype html><meta http-equiv="refresh" content="0;url=/blog/why-litebucket/"><link rel="canonical" href="/blog/why-litebucket/">');

// ---------- Dedicated AI Agents landing page (/agents/) ----------
const agentsHtml = `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
${THEME_BOOT}
<title>LiteBucket for AI Agents — Give every agent its own fork of reality</title>
<meta name="description" content="Branch entire SQLite databases in 1 S3 PUT (~50 ms, 0 bytes copied). Give every AI agent isolated speculative state, row-level diffs, 3-way SQL merges, PITR time travel, and auto-expiring TTL sandboxes.">
<link rel="canonical" href="${SITE}/agents/">
<meta property="og:type" content="website">
<meta property="og:title" content="Give every AI agent its own fork of reality — LiteBucket">
<meta property="og:description" content="1-PUT Copy-on-Write SQLite branches, row-level diff, 3-way SQL merge, and TTL garbage collection directly on S3 and Cloudflare R2.">
<meta property="og:image" content="${SITE}/og-image.png">
<link rel="icon" href="/favicon.svg" type="image/svg+xml">
<link rel="preconnect" href="https://fonts.googleapis.com">
<link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
<link rel="stylesheet" href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700&family=Instrument+Serif:ital@1&family=JetBrains+Mono:wght@400;500;600&display=swap">
<style>
${css}
.wordmark .logo { stroke: none; }
.ag-hero { padding: 84px 0 48px; }
.ag-hero h1 { font-size: clamp(38px, 5.4vw, 66px); line-height: 1.04; letter-spacing: -0.045em; font-weight: 700; margin: 22px 0 0; max-width: 18ch; text-wrap: balance; }
.ag-hero h1 em { font-family: var(--serif); font-style: italic; font-weight: 400; color: var(--accent-ink); }
.ag-sub { font-size: clamp(17px, 1.6vw, 19.5px); color: var(--ink-2); max-width: 60ch; margin: 22px 0 0; line-height: 1.62; }
.ag-steps { display: grid; grid-template-columns: repeat(4, minmax(0, 1fr)); gap: 14px; margin: 44px 0 56px; }
.ag-step { background: var(--surface); border: 1px solid var(--line); border-radius: 14px; padding: 20px; box-shadow: var(--shadow); }
.ag-step-num { font: 600 11.5px/1 var(--mono); color: var(--accent-ink); text-transform: uppercase; letter-spacing: .05em; }
.ag-step h3 { margin: 10px 0 8px; font-size: 17px; letter-spacing: -0.02em; }
.ag-step p { margin: 0; font-size: 14px; color: var(--ink-2); line-height: 1.55; }
.ag-section { padding: 36px 0 64px; border-top: 1px solid var(--line); }
.ag-section h2 { font-size: clamp(26px, 3vw, 36px); letter-spacing: -0.03em; margin: 0 0 10px; }
.ag-section h2 em { font-family: var(--serif); font-style: italic; font-weight: 400; color: var(--accent-ink); }
.ag-lede { color: var(--ink-2); max-width: 64ch; margin: 0 0 28px; font-size: 16px; }
.ag-cta-card { background: var(--surface); border: 1px solid var(--accent-line); border-radius: 16px; padding: 32px; display: flex; flex-wrap: wrap; align-items: center; justify-content: space-between; gap: 20px; margin-top: 40px; }
.ag-cta-card h3 { margin: 0 0 6px; font-size: 22px; letter-spacing: -0.02em; }
.ag-cta-card p { margin: 0; color: var(--ink-2); max-width: 52ch; font-size: 15px; }
@media (max-width: 960px) { .ag-steps { grid-template-columns: repeat(2, minmax(0, 1fr)); } }
@media (max-width: 620px) { .ag-steps { grid-template-columns: 1fr; } }
</style>
</head>
<body>
<header class="topbar">
  <div class="topbar-inner">
    <a class="wordmark" href="/" aria-label="litebucket.dev home">${LOGO}<span>litebucket<span class="tld">.dev</span></span></a>
    <span class="ver">AI Agents</span>
    <nav class="toplinks" aria-label="Primary">
      <a href="/#quick-start">Docs</a>
      <a href="${LINKS.playground}">Playground</a>
      <a href="${LINKS.blog}">Blog</a>
      <a href="${LINKS.github}" rel="noopener">GitHub</a>
    </nav>
    <div class="topbar-actions">
      <a class="icon-btn" href="${LINKS.github}" rel="noopener" aria-label="GitHub repository">${ICON.github}</a>
      <button class="icon-btn" type="button" data-theme-toggle aria-label="Toggle dark mode"><span class="i-sun">${ICON.sun}</span><span class="i-moon">${ICON.moon}</span></button>
    </div>
  </div>
</header>
<main id="content" class="wrap">
  <section class="ag-hero">
    <a class="eyebrow" href="${LINKS.playground}"><span class="dot"></span>Branchable Application-State Infrastructure — Local Disk or S3/R2</a>
    <h1>Give every AI agent its own <em>fork of reality</em>.</h1>
    <p class="ag-sub">Branch entire SQLite databases instantly — locally with OS CoW reflinks (0 S3 creds) or in 1 S3 PUT (0 snapshot chunks copied). Let parallel agents experiment, defer external side effects, inspect row-level diffs, enforce SQL invariants, and column-merge back to production without running a database server.</p>
    <div class="cta">
      <a class="btn primary" href="${LINKS.playground}">Try the Interactive Playground ${ICON.arrow}</a>
      <a class="btn" href="${LINKS.blog}">Read the Architecture Deep Dive</a>
      <a class="btn ghost" href="/#quick-start">Full Docs</a>
    </div>
  </section>

  <section class="ag-steps" aria-label="Agent workflow">
    <div class="ag-step">
      <div class="ag-step-num">01 · Instant 1-PUT Fork</div>
      <h3>Zero-Copy Sandboxes</h3>
      <p>Fork a 10 GB database per tool call or sub-agent in ~50 ms with <code>--ttl 1h</code>. Untouched chunks stay shared on S3/R2 — 0 bytes duplicated.</p>
    </div>
    <div class="ag-step">
      <div class="ag-step-num">02 · Speculative Execution</div>
      <h3>Safe Hallucination Rollback</h3>
      <p>Run real SQL, migrations, or multi-step workflows inside the branch. If the agent hallucinates or fails tests, shred the branch — production never saw a byte.</p>
    </div>
    <div class="ag-step">
      <div class="ag-step-num">03 · Row-Level Diff</div>
      <h3>Human-in-the-Loop Review</h3>
      <p>Call <code>diff --rows</code> to inspect exact <code>+ inserted</code>, <code>~ modified</code>, and <code>- deleted</code> rows before approving an agent’s changes — with 0 full DB downloads.</p>
    </div>
    <div class="ag-step">
      <div class="ag-step-num">04 · Promote or 3-Way Merge</div>
      <h3>Parallel Swarm Fan-In</h3>
      <p>Use 0-download CAS <code>promote</code> for fast-forward state, or ACID logical SQL 3-way <code>merge</code> (using immutable <code>base@fork_txid</code>) when parallel agents edit concurrently.</p>
    </div>
  </section>

  <section class="ag-section">
    <h2>Drop straight into <em>Python, Node 24, or CLI</em>.</h2>
    <p class="ag-lede">Zero external database server. Zero per-branch vendor tax. Works identically in LangGraph, OpenAI Agents SDK, CrewAI, Drizzle, or any worker container with an S3/R2 bucket.</p>
    ${tabs([
      {
        label: 'Python 3 (AgentCheckpointStore)',
        lang: 'python',
        file: 'agent_swarm.py',
        code: `import litebucket
from litebucket.adapters import AgentCheckpointStore

store = AgentCheckpointStore("agents/workspace", default_ttl_seconds=3600)

# Fork two parallel agent realities in 1 S3 PUT each (0 bytes copied)
cp_a = store.save_checkpoint("agent-a")
cp_b = store.save_checkpoint("agent-b")

with store.open_branch(cp_a["prefix"]) as conn_a:
    conn_a.execute("UPDATE tasks SET status = 'done' WHERE id = 1")
    conn_a.commit()

with store.open_branch(cp_b["prefix"]) as conn_b:
    conn_b.execute("UPDATE tasks SET status = 'review' WHERE id = 2")
    conn_b.execute("INSERT INTO tasks VALUES (4, 'Audit R2', 'open')")
    conn_b.commit()

# Inspect exact row-level deltas before merging
print(store.diff(cp_b["prefix"], include_rows=True)["row_diffs"])

# Fast-forward promote Agent A, then ACID 3-way SQL merge Agent B!
store.merge(cp_a["prefix"], shred_after=True)            # mode: "fast_forward"
rep = store.merge(cp_b["prefix"], on_conflict="fail", shred_after=True)  # mode: "three_way"
assert rep["applied"] and not rep["conflicts"]`,
      },
      {
        label: 'Node.js 24 (AgentStateBrancher)',
        lang: 'javascript',
        file: 'swarm.mjs',
        code: `import { AgentStateBrancher } from 'litebucket/adapters';

const swarm = new AgentStateBrancher('agents/workspace', { defaultTtlSeconds: 3600 });

// Instant 1-PUT CoW branches for parallel sub-agents
const { prefix: branchA } = swarm.fork('agent-a');
const { prefix: branchB } = swarm.fork('agent-b');

const dbA = swarm.openBranch(branchA);
dbA.exec("UPDATE tasks SET status = 'done' WHERE id = 1");
dbA.close();

const dbB = swarm.openBranch(branchB);
dbB.exec("UPDATE tasks SET status = 'review' WHERE id = 2");
dbB.close();

// Row-level diff + fail-closed 3-way SQL merge
const diff = swarm.diff(branchB, { includeRows: true });
swarm.merge(branchA, { shredAfter: true }); // fast-forward CAS
const merged = swarm.merge(branchB, { onConflict: 'fail', shredAfter: true });
console.log(merged.mode, merged.rows_updated, diff.row_diffs);`,
      },
      {
        label: 'CLI & Local Playground',
        lang: 'bash',
        file: 'Shell',
        code: `# Fork two parallel agent sandboxes with automatic 1h TTL expiration
litebucket branch --from agents/main --to agents/worker-a --ttl 1h
litebucket branch --from agents/main --to agents/worker-b --ttl 1h

# Inspect exact row-level changes without downloading the database
litebucket diff --from agents/main --to agents/worker-b --rows

# Merge both back into main (fast-forward CAS first, then 3-way SQL merge)
litebucket merge --from agents/worker-a --to agents/main
litebucket merge --from agents/worker-b --to agents/main --on-conflict fail

# Reap any abandoned sandboxes whose TTL expired
litebucket gc-branches --prefix agents/main

# Or explore visually on your own machine with zero bucket creds:
litebucket playground --memory`,
      },
    ])}

    <div class="ag-cta-card">
      <div>
        <h3>See it happen live in your browser</h3>
        <p>Fork parallel branches, run real SQLite queries, scrub historical <code>txid</code>s, trigger a 3-way merge conflict, and watch every S3 request in real time.</p>
      </div>
      <a class="btn primary" href="${LINKS.playground}">Open Interactive Playground ${ICON.arrow}</a>
    </div>
  </section>
</main>
<script>
${js}
</script>
</body>
</html>
`;

mkdirSync(join(here, 'agents'), { recursive: true });
out('agents/index.html', agentsHtml);

// ---------- Interactive Playground (/playground/) ----------
const playgroundCss = readFileSync(join(here, 'src', 'playground.css'), 'utf8');
const playgroundJs = readFileSync(join(here, 'src', 'playground.js'), 'utf8');
const playgroundHtml = `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
${THEME_BOOT}
<title>Interactive Database Time Machine &amp; Branching Playground — litebucket.dev</title>
<meta name="description" content="Try LiteBucket right in your browser: run real SQLite queries, fork 1-PUT CoW branches, scrub historical txids, inspect row-level diffs, resolve 3-way SQL merges, and watch S3/R2 wire telemetry live.">
<link rel="canonical" href="${SITE}/playground/">
<meta property="og:type" content="website">
<meta property="og:title" content="LiteBucket Interactive Time Machine &amp; Branching Playground">
<meta property="og:image" content="${SITE}/og-image.png">
<link rel="icon" href="/favicon.svg" type="image/svg+xml">
<link rel="preconnect" href="https://fonts.googleapis.com">
<link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
<link rel="stylesheet" href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700&family=Instrument+Serif:ital@1&family=JetBrains+Mono:wght@400;500;600&display=swap">
<style>
${css}
${playgroundCss}
.wordmark .logo { stroke: none; }
</style>
<!-- LITEBUCKET_LIVE_BOOTSTRAP -->
</head>
<body>
<header class="topbar">
  <div class="topbar-inner">
    <a class="wordmark" href="/" aria-label="litebucket.dev home">${LOGO}<span>litebucket<span class="tld">.dev</span></span></a>
    <span class="ver">Playground</span>
    <nav class="toplinks" aria-label="Primary">
      <a href="/#quick-start">Docs</a>
      <a href="${LINKS.agents}">AI Agents</a>
      <a href="${LINKS.blog}">Blog</a>
      <a href="${LINKS.github}" rel="noopener">GitHub</a>
    </nav>
    <div class="topbar-actions">
      <a class="icon-btn" href="${LINKS.github}" rel="noopener" aria-label="GitHub repository">${ICON.github}</a>
      <button class="icon-btn" type="button" data-theme-toggle aria-label="Toggle dark mode"><span class="i-sun">${ICON.sun}</span><span class="i-moon">${ICON.moon}</span></button>
    </div>
  </div>
</header>
<main id="content" class="pg-shell">
  <div id="pg-app"><div class="pg-empty">Booting SQLite WASM &amp; LiteBucket Playground…</div></div>
</main>
<script src="./sql-wasm.js"></script>
<script>
${js}
</script>
<script>
${playgroundJs}
</script>
</body>
</html>
`;

mkdirSync(join(here, 'playground'), { recursive: true });
out('playground/index.html', playgroundHtml);
mkdirSync(join(here, '..', 'crates', 'litebucket', 'assets'), { recursive: true });
out('../crates/litebucket/assets/playground.html', playgroundHtml);
cpSync(join(here, 'node_modules', 'sql.js', 'dist', 'sql-wasm.js'), join(here, 'playground', 'sql-wasm.js'));
cpSync(join(here, 'node_modules', 'sql.js', 'dist', 'sql-wasm.wasm'), join(here, 'playground', 'sql-wasm.wasm'));

const dist = join(here, 'dist');
mkdirSync(dist, { recursive: true });
for (const file of ['index.html', 'favicon.svg', 'og-image.png', 'og-image.svg', '_headers', 'llms.txt', 'llms-full.txt']) {
  cpSync(join(here, file), join(dist, file));
}
cpSync(join(here, 'blog'), join(dist, 'blog'), { recursive: true });
cpSync(join(here, 'agents'), join(dist, 'agents'), { recursive: true });
cpSync(join(here, 'playground'), join(dist, 'playground'), { recursive: true });

console.log(`Built index.html (${(Buffer.byteLength(html) / 1024).toFixed(1)} KiB, ${SECTIONS.length} sections, ${searchIndex.length} search entries) + blog + agents + playground (${(Buffer.byteLength(playgroundHtml) / 1024).toFixed(1)} KiB) -> dist/`);
