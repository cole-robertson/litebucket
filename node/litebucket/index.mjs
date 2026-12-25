import fs from 'node:fs';
import { spawnSync } from 'node:child_process';
import path from 'node:path';
import { createRequire } from 'node:module';
import { fileURLToPath } from 'node:url';
import { DatabaseSync } from 'node:sqlite';

const require = createRequire(import.meta.url);
const __dirname = path.dirname(fileURLToPath(import.meta.url));

export const VFS_NAME = 'litebucket';

let cachedAddon = null;
let cachedPath = null;
let extensionRegistered = false;

function detectPlatformTag() {
  const { platform, arch } = process;
  if (platform === 'darwin') {
    return arch === 'arm64' ? 'darwin-arm64' : 'darwin-x64';
  }
  if (platform === 'linux') {
    const isMusl =
      typeof process.report?.getReport === 'function' &&
      !process.report.getReport()?.header?.glibcVersionRuntime;
    const libc = isMusl ? 'musl' : 'gnu';
    const cpu = arch === 'arm64' ? 'arm64' : 'x64';
    return `linux-${cpu}-${libc}`;
  }
  return `${platform}-${arch}`;
}

function nativeLibFilename() {
  return process.platform === 'darwin' ? 'liblitebucket_node.dylib' : 'liblitebucket_node.so';
}

/**
 * Resolve the path to the LiteBucket dual-load native library (`.node` / `.so` / `.dylib`).
 * @param {string} [explicitPath]
 * @returns {string}
 */
export function libraryPath(explicitPath) {
  const candidates = [];
  if (explicitPath) candidates.push(explicitPath);
  if (process.env.LITEBUCKET_NODE_PATH) candidates.push(process.env.LITEBUCKET_NODE_PATH);
  if (process.env.LITEBUCKET_EXT_PATH) candidates.push(process.env.LITEBUCKET_EXT_PATH);

  const tag = detectPlatformTag();
  try {
    candidates.push(require.resolve(`@litebucket/node-${tag}`));
  } catch {
    // Optional platform package not installed.
  }
  try {
    candidates.push(require.resolve(`@litebucket/node-${tag}/litebucket.${tag}.node`));
  } catch {
    // Optional platform package not installed.
  }

  candidates.push(path.join(__dirname, 'native', tag, `litebucket.${tag}.node`));
  candidates.push(path.join(__dirname, 'native', `litebucket.${tag}.node`));

  // Repo workspace build outputs (CARGO_TARGET_DIR or target/: release, dist, debug).
  const libName = nativeLibFilename();
  const repoRoot = path.resolve(__dirname, '..', '..');
  if (process.env.CARGO_TARGET_DIR) {
    candidates.push(path.join(process.env.CARGO_TARGET_DIR, 'release', libName));
    candidates.push(path.join(process.env.CARGO_TARGET_DIR, 'dist', libName));
    candidates.push(path.join(process.env.CARGO_TARGET_DIR, 'debug', libName));
  }
  candidates.push(path.join(repoRoot, 'target', 'release', libName));
  candidates.push(path.join(repoRoot, 'target', 'dist', libName));
  candidates.push(path.join(repoRoot, 'target', 'debug', libName));

  for (const candidate of candidates) {
    if (candidate && fs.existsSync(candidate)) {
      return fs.realpathSync(candidate);
    }
  }

  throw new Error(
    `Could not locate LiteBucket native Node addon for ${tag}. ` +
      `Build with \`cargo build --release -p litebucket-node\` or set LITEBUCKET_NODE_PATH.`
  );
}

function loadNativeAddon(resolvedPath) {
  if (cachedAddon && cachedPath === resolvedPath) {
    return cachedAddon;
  }
  const mod = { exports: {} };
  process.dlopen(mod, resolvedPath);
  cachedAddon = mod.exports;
  cachedPath = resolvedPath;
  return cachedAddon;
}

/**
 * Load the LiteBucket native library into both Node.js (N-API) and `node:sqlite`
 * (`DatabaseSync#loadExtension`), registering the `"litebucket"` VFS permanently for the
 * entire Node.js process (including worker threads). Idempotent.
 *
 * @param {string} [explicitPath]
 * @returns {string} Canonical path of the loaded native library.
 */
export function load(explicitPath) {
  const resolved = libraryPath(explicitPath);
  loadNativeAddon(resolved);

  if (!extensionRegistered) {
    const db = new DatabaseSync(':memory:', { allowExtension: true });
    try {
      db.loadExtension(resolved, 'sqlite3_extension_init');
      extensionRegistered = true;
    } finally {
      db.close();
    }
  }
  return resolved;
}

function addon() {
  if (!cachedAddon) {
    load();
  }
  return cachedAddon;
}

function sanitizePrefix(prefix) {
  const cleaned = String(prefix ?? '').trim().replace(/^\/+|\/+$/g, '');
  if (!cleaned) {
    throw new Error('LiteBucket prefix must be non-empty');
  }
  for (const ch of ['\0', '\\', '#', ';', '?', '&', '%']) {
    if (cleaned.includes(ch)) {
      throw new Error(`Invalid character ${JSON.stringify(ch)} in LiteBucket prefix`);
    }
  }
  const segs = cleaned.split('/');
  if (segs.some((s) => !s || s === '.' || s === '..')) {
    throw new Error(`Invalid path traversal segment in LiteBucket prefix: ${prefix}`);
  }
  return cleaned;
}

// Every URI key the VFS reads, plus SQLite's own. Anything else has no effect, so it gets a warning.
const URI_KEYS = new Set(
  `advertise_addr async_compact at auto_refresh base bucket cache_pages chunk_pages compact_every
  disk_cache_dir disk_cache_mb disk_cache_persistent endpoint envelope flush_max_pages flush_ms
  hotlist isolated max_unflushed_mb overlay overlay_create pin_txid prefix ram_cache_mb readahead
  refresh_ms retain_hours retain_txids shared spill_pages sync sync_mode tenant_key_id txid warmup
  write_lease write_lease_ttl_ms
  cache immutable mode modeof nolock psow vfs`.split(/\s+/)
);

// Names this package used to document. The VFS never read them.
const RENAMED_KEYS = {
  poll_interval_ms: 'refresh_ms',
  batch_interval_ms: 'flush_ms',
  batch_max_dirty_pages: 'flush_max_pages',
};

// A pinned or overlay database never changes under the reader, so it has nothing to refresh.
const FIXED_VIEW_KEYS = ['pin_txid', 'overlay', 'overlay_create', 'base', 'at', 'txid'];

// As in the Ruby and Laravel packages. Without it a strict read asks S3 for new commits every time.
const DEFAULT_REFRESH_MS = '500';

function finishUri(cleanPrefix, params) {
  for (const [old, name] of Object.entries(RENAMED_KEYS)) {
    if (!params.has(old)) continue;
    if (!params.has(name)) params.set(name, params.get(old)); // else the real name wins
    params.delete(old);
  }
  for (const k of new Set(params.keys())) {
    if (!URI_KEYS.has(k)) process.emitWarning(`LiteBucket has no option "${k}"; it is ignored`);
  }
  if (
    !params.has('refresh_ms') &&
    !process.env.LITEBUCKET_REFRESH_MS &&
    !FIXED_VIEW_KEYS.some((k) => params.has(k))
  ) {
    params.set('refresh_ms', DEFAULT_REFRESH_MS);
  }
  return `file:${cleanPrefix}?${params.toString()}`;
}

/**
 * Build a `node:sqlite` URI that opens `prefix` with the LiteBucket Cloud VFS.
 *
 * @param {string} prefix
 * @param {Record<string, string | number | boolean | undefined>} [options]
 * @returns {string}
 */
export function databaseUri(prefix, options = {}) {
  const cleanPrefix = sanitizePrefix(prefix);
  const params = new URLSearchParams();
  params.set('vfs', VFS_NAME);

  const keyMap = {
    sync: 'sync',
    ramCacheMb: 'ram_cache_mb',
    diskCacheMb: 'disk_cache_mb',
    warmup: 'warmup',
    hotlist: 'hotlist',
    readOnly: 'mode',
    pinTxid: 'pin_txid',
    overlayCreate: 'overlay_create',
    tenantKeyId: 'tenant_key_id',
    envelope: 'envelope',
    bucket: 'bucket',
    writeLease: 'write_lease',
    refreshMs: 'refresh_ms',
    flushMs: 'flush_ms',
    flushMaxPages: 'flush_max_pages',
    pollIntervalMs: 'poll_interval_ms',
    batchIntervalMs: 'batch_interval_ms',
    batchMaxDirtyPages: 'batch_max_dirty_pages',
  };

  for (const [k, raw] of Object.entries(options)) {
    if (raw === undefined || raw === null) continue;
    const mapped = keyMap[k] ?? k;
    if (k === 'readOnly') {
      if (raw) params.set('mode', 'ro');
      continue;
    }
    if (typeof raw === 'boolean') {
      params.set(mapped, raw ? '1' : '0');
    } else {
      params.set(mapped, String(raw));
    }
  }

  return finishUri(cleanPrefix, params);
}

/**
 * Parse a `litebucket://<prefix>[?key=val]` URL into a `node:sqlite` URI (`file:<prefix>?vfs=litebucket&...`).
 * Returns `null` if `url` is not a `litebucket://` URL.
 *
 * @param {string | undefined | null} url
 * @returns {string | null}
 */
export function parseDatabaseUrl(url) {
  if (!url) return null;
  const trimmed = String(url).trim();
  if (!trimmed.startsWith('litebucket://')) return null;

  const rest = trimmed.slice('litebucket://'.length);
  const qIdx = rest.indexOf('?');
  const rawPrefix = qIdx === -1 ? rest : rest.slice(0, qIdx);
  const rawQuery = qIdx === -1 ? '' : rest.slice(qIdx + 1).split('#')[0];

  const cleanPrefix = sanitizePrefix(rawPrefix);
  const params = new URLSearchParams();
  params.set('vfs', VFS_NAME);
  if (rawQuery) {
    // The overlay URL carries a literal filesystem path, not form data.
    const query = rawQuery.includes('overlay=') ? rawQuery.replaceAll('+', '%2B') : rawQuery;
    for (const [k, v] of new URLSearchParams(query)) {
      if (k !== 'vfs') params.append(k, v);
    }
  }
  return finishUri(cleanPrefix, params);
}

/**
 * Open a LiteBucket Cloud VFS database directly with Node 24's built-in `node:sqlite`.
 * Automatically loads & registers the LiteBucket VFS if not yet loaded.
 *
 * @param {string} prefixOrUrl Either a prefix (`"myapp/primary"`) or a `litebucket://...` URL.
 * @param {Record<string, any>} [options]
 * @returns {DatabaseSync}
 */
export function openDatabase(prefixOrUrl, options = {}) {
  load();
  const isUrl = String(prefixOrUrl).trim().startsWith('litebucket://');
  if (isUrl && Object.keys(options).length > 0) {
    process.emitWarning('options are ignored for a litebucket:// URL; put them in the URL');
  }
  const uri = isUrl ? parseDatabaseUrl(prefixOrUrl) : databaseUri(prefixOrUrl, options);
  // A write that finds a newer commit is retried by SQLite, but only if it may wait. Node's own
  // default is 0; this is the default of Python's sqlite3.
  return new DatabaseSync(uri, { timeout: 5000 });
}

export function effectiveTxid(prefix = null) {
  return addon().effectiveTxid(prefix);
}

export function catchUpToTxid(prefix, minTxid, maxWaitMs = 1000) {
  return addon().catchUpToTxid(prefix, minTxid, maxWaitMs);
}

export function catchUpPrefix(prefix = null) {
  return addon().catchUpPrefix(prefix);
}

export function flushStaged(prefix = null) {
  return addon().flushStaged(prefix);
}

export function writeOwnerAddr(prefix = null) {
  return addon().writeOwnerAddr(prefix);
}

export function writeOwnerAddrOrProbe(prefix) {
  return addon().writeOwnerAddrOrProbe(prefix);
}

export function invalidateCachedOwner(prefix) {
  addon().invalidateCachedOwner(prefix);
}

export function notifyRemoteCommit(prefix, minTxid) {
  return addon().notifyRemoteCommit(prefix, minTxid);
}

export function prefixExists(prefix) {
  return addon().prefixExists(prefix);
}

export function shredPrefix(prefix) {
  return JSON.parse(addon().shredPrefix(prefix));
}

export function branch(
  fromPrefix,
  toPrefix,
  { copy = false, force = false, ttlSeconds = null } = {}
) {
  const res = JSON.parse(addon().branch(fromPrefix, toPrefix, copy, force, ttlSeconds));
  if (res && res.ok === false) {
    throw new Error(res.error || 'LiteBucket branch failed');
  }
  return res;
}

export function gcBranches(parentPrefix = null, { dryRun = false } = {}) {
  const res = JSON.parse(addon().gcBranches(parentPrefix, dryRun));
  if (res && res.ok === false) {
    throw new Error(res.error || 'LiteBucket gcBranches failed');
  }
  return res;
}

export function diffPrefixes(
  basePrefix,
  branchPrefix,
  { includeTables = false, includeRows = false, maxRowsPerTable = 200 } = {}
) {
  const res = JSON.parse(
    addon().diffPrefixes(basePrefix, branchPrefix, includeTables, includeRows, maxRowsPerTable)
  );
  if (res && res.ok === false) {
    throw new Error(res.error || 'LiteBucket diffPrefixes failed');
  }
  return res;
}

export function mergeBranch(
  branchPrefix,
  targetPrefix,
  {
    baseTxid = null,
    expectBranchTxid = null,
    onConflict = 'fail',
    granularity = 'column',
    conflictOverrides = null,
    validateSql = null,
    dryRun = false,
  } = {}
) {
  const payload = {
    branch_prefix: branchPrefix,
    target_prefix: targetPrefix,
    on_conflict: onConflict,
    granularity,
    dry_run: dryRun,
  };
  if (baseTxid !== null && baseTxid !== undefined) payload.base_txid = baseTxid;
  if (expectBranchTxid !== null && expectBranchTxid !== undefined) {
    payload.expect_branch_txid = expectBranchTxid;
  }
  if (conflictOverrides) payload.conflict_overrides = conflictOverrides;
  if (validateSql && validateSql.length) payload.validate_sql = validateSql;
  const res = JSON.parse(addon().mergeBranchOpts(JSON.stringify(payload)));
  if (res && res.ok === false) {
    throw new Error(res.error || 'LiteBucket mergeBranch failed');
  }
  return res;
}

/**
 * Execute a raw storage-independent local branching operation (zero S3 credentials required).
 */
export function localOp(request) {
  const res = JSON.parse(addon().localOp(JSON.stringify(request)));
  if (!res || res.ok === false) {
    throw new Error((res && res.error) || 'LiteBucket localOp failed');
  }
  return res.data;
}

/** Close open SQLite connections before changing save states. */
export class OverlaySession {
  constructor(file) {
    this.path = path.resolve(file);
  }

  static create(file, source, { at = null, txid = null } = {}) {
    const session = new OverlaySession(file);
    if (txid !== null && !Number.isSafeInteger(txid)) throw new RangeError('Invalid txid');
    session.#op('create', { source, at, txid });
    return session;
  }

  #op(op, options = {}) {
    return localOp({ op: 'overlay_' + op, db_path: this.path, ...options });
  }

  get url() { return this.#op('url'); }
  connect() { return openDatabase(this.url); }
  checkpoint(name) { this.#op('checkpoint', { name }); }
  rewind(name) { this.#op('rewind', { name }); }
  reset() { this.#op('reset'); }
  diff() { return this.#op('diff'); }

  fork(file, checkpoint = null) {
    const child = new OverlaySession(file);
    this.#op('fork', { to: child.path, checkpoint });
    return child;
  }
}

/** Run a child against the overlay. Use deferSideEffect for external effects. */
export class SpeculativeRunner {
  constructor(session) {
    this.session = session;
  }

  run(command, ...args) {
    const result = spawnSync(command, args, {
      env: { ...process.env, DATABASE_URL: this.session.url, LITEBUCKET_SPECULATIVE: '1' },
      stdio: 'inherit',
    });
    if (result.error) throw result.error;
    if (result.status !== 0) throw new Error('Speculative command failed: ' + (result.signal ?? result.status));
  }
}

/**
 * Native Local SQLite Branching Repository — zero S3 credentials, zero sidecars, zero custom VFS.
 * Works directly on any stock `.sqlite3` file with CoW reflinks (or WAL-consistent online backup),
 * column-level 3-way SQL merge, SQL invariant validation, Data Pull Requests, and TTL GC.
 */
export class LocalBranchRepo {
  constructor(dbPath) {
    this.dbPath = path.resolve(String(dbPath));
  }

  static init(dbPath) {
    const repo = new LocalBranchRepo(dbPath);
    const report = localOp({ op: 'init', db_path: repo.dbPath });
    return { repo, report };
  }

  init() {
    return localOp({ op: 'init', db_path: this.dbPath });
  }

  checkpoint(branchName = 'main', { label = null } = {}) {
    return localOp({ op: 'checkpoint', db_path: this.dbPath, branch: branchName, label });
  }

  branch(newName, { from = 'main', fromRevId = null, ttlSeconds = null, force = false } = {}) {
    return localOp({
      op: 'branch',
      db_path: this.dbPath,
      from,
      to: newName,
      from_rev_id: fromRevId,
      ttl_secs: ttlSeconds,
      force,
    });
  }

  branches() {
    return localOp({ op: 'branches', db_path: this.dbPath });
  }

  branchPath(branchName = 'main') {
    return localOp({ op: 'branch_path', db_path: this.dbPath, branch: branchName }).path;
  }

  open(branchName = 'main', sqliteOptions = {}) {
    return new DatabaseSync(this.branchPath(branchName), sqliteOptions);
  }

  log({ branch = null, limit = 50 } = {}) {
    return localOp({ op: 'log', db_path: this.dbPath, branch, limit });
  }

  diff(
    branchName,
    { from = 'main', includeTables = true, includeRows = false, maxRowsPerTable = 200 } = {}
  ) {
    return localOp({
      op: 'diff',
      db_path: this.dbPath,
      from,
      to: branchName,
      include_tables: includeTables,
      include_rows: includeRows,
      max_rows_per_table: maxRowsPerTable,
    });
  }

  merge(
    branchName,
    {
      to = 'main',
      baseRevId = null,
      granularity = 'column',
      onConflict = 'fail',
      conflictOverrides = null,
      validateSql = null,
      dryRun = false,
    } = {}
  ) {
    return localOp({
      op: 'merge',
      db_path: this.dbPath,
      from: branchName,
      to,
      base_rev_id: baseRevId,
      granularity,
      on_conflict: onConflict,
      conflict_overrides: conflictOverrides,
      validate_sql: validateSql,
      dry_run: dryRun,
    });
  }

  setTtl(branchName, ttlSeconds = null) {
    return localOp({ op: 'ttl', db_path: this.dbPath, branch: branchName, ttl_secs: ttlSeconds });
  }

  shred(branchName) {
    return localOp({ op: 'shred', db_path: this.dbPath, branch: branchName });
  }

  gcBranches({ nowMs = null, dryRun = false } = {}) {
    return localOp({ op: 'gc_branches', db_path: this.dbPath, now_ms: nowMs, dry_run: dryRun });
  }

  createPr(branchName, { to = 'main', title = `Merge ${branchName} into ${to}`, author = 'node' } = {}) {
    return localOp({
      op: 'pr_create',
      db_path: this.dbPath,
      from: branchName,
      to,
      title,
      author,
    });
  }

  listPrs({ status = null } = {}) {
    return localOp({ op: 'pr_list', db_path: this.dbPath, status });
  }

  mergePr(
    prId,
    {
      granularity = 'column',
      onConflict = 'fail',
      conflictOverrides = null,
      validateSql = null,
      shredAfter = false,
      dryRun = false,
    } = {}
  ) {
    return localOp({
      op: 'pr_merge',
      db_path: this.dbPath,
      id: prId,
      granularity,
      on_conflict: onConflict,
      conflict_overrides: conflictOverrides,
      validate_sql: validateSql,
      shred_after: shredAfter,
      dry_run: dryRun,
    });
  }

  createChangeset(branchName, { to = 'main', baseRevId = null } = {}) {
    return localOp({
      op: 'changeset_create',
      db_path: this.dbPath,
      branch: branchName,
      target: to,
      base_rev_id: baseRevId,
    });
  }

  listChangesets({ status = null } = {}) {
    return localOp({ op: 'changeset_list', db_path: this.dbPath, status });
  }

  getChangeset(changesetId) {
    return localOp({ op: 'changeset_get', db_path: this.dbPath, id: changesetId });
  }

  validateChangeset(
    changesetId,
    { granularity = 'column', onConflict = 'fail', conflictOverrides = null, validateSql = null } = {}
  ) {
    return localOp({
      op: 'changeset_validate',
      db_path: this.dbPath,
      id: changesetId,
      granularity,
      on_conflict: onConflict,
      conflict_overrides: conflictOverrides,
      validate_sql: validateSql,
    });
  }

  invertChangeset(changesetId) {
    return localOp({ op: 'changeset_invert', db_path: this.dbPath, id: changesetId });
  }

  applyChangeset(
    changesetId,
    {
      granularity = 'column',
      onConflict = 'fail',
      conflictOverrides = null,
      validateSql = null,
      dryRun = false,
    } = {}
  ) {
    return localOp({
      op: 'changeset_apply',
      db_path: this.dbPath,
      id: changesetId,
      granularity,
      on_conflict: onConflict,
      conflict_overrides: conflictOverrides,
      validate_sql: validateSql,
      dry_run: dryRun,
    });
  }

  verify(target = 'main') {
    return localOp({ op: 'verify', db_path: this.dbPath, target });
  }

  queryReadonly(sql, { target = 'main', maxRows = 200, timeoutMs = 2000 } = {}) {
    return localOp({
      op: 'query_readonly',
      db_path: this.dbPath,
      target,
      sql,
      max_rows: maxRows,
      timeout_ms: timeoutMs,
    });
  }

  recoverSelective({
    fromRevId,
    target = 'main',
    repairBranchName = null,
    tables = [],
    includeModified = false,
    includeFkDependencies = true,
    validateSql = [],
    ttlSecs = null,
    actor = 'node',
  }) {
    return localOp({
      op: 'recover_selective',
      db_path: this.dbPath,
      from_rev_id: fromRevId,
      target_branch: target,
      repair_branch_name: repairBranchName,
      tables,
      include_modified: includeModified,
      include_fk_dependencies: includeFkDependencies,
      validate_sql: validateSql,
      ttl_secs: ttlSecs,
      actor,
    });
  }

  revertRevisions(
    fromRevId,
    toRevId,
    { target = 'main', granularity = 'column', onConflict = 'fail', validateSql = null, dryRun = false } = {}
  ) {
    return localOp({
      op: 'revert_revisions',
      db_path: this.dbPath,
      from_rev_id: fromRevId,
      to_rev_id: toRevId,
      target,
      granularity,
      on_conflict: onConflict,
      validate_sql: validateSql,
      dry_run: dryRun,
    });
  }

  restoreRevision(revId, { target = 'main' } = {}) {
    return localOp({ op: 'restore_revision', db_path: this.dbPath, rev_id: revId, target });
  }

  auditLog({ limit = 50 } = {}) {
    return localOp({ op: 'audit_log', db_path: this.dbPath, limit });
  }
}

/** Universal domain-neutral alias for `LocalBranchRepo` (RFC §5). */
export const BranchRepository = LocalBranchRepo;

export function promoteBranch(
  branchPrefix,
  targetPrefix,
  { expectTargetTxid = null, force = false } = {}
) {
  const res = JSON.parse(
    addon().promoteBranch(branchPrefix, targetPrefix, expectTargetTxid, force)
  );
  if (res && res.ok === false) {
    throw new Error(res.error || 'LiteBucket promoteBranch failed');
  }
  return res;
}

export function setBranchTtl(prefix, ttlSeconds = null) {
  const res = JSON.parse(addon().setBranchTtl(prefix, ttlSeconds));
  if (res && res.ok === false) {
    throw new Error(res.error || 'LiteBucket setBranchTtl failed');
  }
  return res;
}

export function prometheusMetrics() {
  return addon().prometheusMetrics();
}

export function doctor() {
  return JSON.parse(addon().doctor());
}

export function lastError() {
  return addon().lastError();
}

export function pullToFile(prefix, outputPath, { pinTxid = null, seedWal = true } = {}) {
  return JSON.parse(addon().pullToFile(prefix, outputPath, pinTxid, seedWal));
}

/**
 * Start an in-process Gear 1 WAL replicator (no sidecar process) for one or more local SQLite
 * databases + optional dynamic `tenants_dir` discovery.
 *
 * @param {object} config
 * @returns {{ handleId: number, status(): any, stop(): any }}
 */
export function startReplicator(config) {
  const handleId = addon().replicateStart(JSON.stringify(config));
  return {
    handleId,
    status() {
      const raw = addon().replicateStatus(handleId);
      return raw ? JSON.parse(raw) : null;
    },
    stop() {
      const raw = addon().replicateStop(handleId);
      return raw ? JSON.parse(raw) : null;
    },
  };
}
