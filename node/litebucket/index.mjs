import fs from 'node:fs';
import { spawnSync } from 'node:child_process';
import path from 'node:path';
import { createRequire } from 'node:module';
import { fileURLToPath, pathToFileURL } from 'node:url';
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

/**
 * A name in an error. S3 takes no key with more than 1,024 bytes, so nothing is lost if a line for a longer name is no use. An address can
 * have a password in it, and errors end up in logs.
 */
function shown(name, most = 1024) {
  const text = JSON.stringify(name.replace(/:\/\/[^]*/, '://...').replace(/(^|\/)([^/:]*):[^/]*@/g, '$1$2:...@'));
  return text.length <= most + 2 ? text : `${text.slice(0, most)}... (${text.length} characters)`;
}

/** @internal */
export function validText(name) {
  if (name.isWellFormed()) return name;
  refuse(
    "it isn't valid text",
    `Invalid LiteBucket name ${shown(name, 200)}: it isn't valid text. It was cut in the middle of a character. ` +
      'To go on with its database, write .toWellFormed() behind the name. Go on cutting the names as you do: in another way, others mean another database'
  );
}

// LiteBucket keeps files of its own under these names below a database. S3 compares exactly, and above the first part there is never a
// database. `x/branches/name` stays allowed: our playground makes such names.
const OUR_FOLDERS = ['ltx', 'snapshots'];
const OVERLAY_PINS = '_litebucket_overlay_pins';

/** The folder with LiteBucket's own files in which a database of this name would be. */
function ourFolder(name) {
  const parts = name.split('/');
  if (parts[0] === OVERLAY_PINS) return OVERLAY_PINS;
  const at = parts.findIndex((part, i) => i > 0 && (OUR_FOLDERS.includes(part) || (part === 'branches' && i === parts.length - 1)));
  return at === -1 ? null : parts.slice(0, at + 1).join('/');
}

/** Why a name was refused, without the name. For whoever only wants to say each reason once. */
const REFUSALS = new WeakMap();
/** @internal */
export const refusalOf = (error) => REFUSALS.get(error);
function refuse(kind, text) {
  const error = new Error(text);
  REFUSALS.set(error, kind);
  throw error;
}

const OURS = ['DATABASE_URL', 'LITEBUCKET_PREFIX', 'S3_PREFIX'];
/** @internal */
export const SEEN = new Set(OURS.map((v) => process.env[v]));
/**
 * Whoever runs the app writes these variables. A value that is passed on as a whole means the same database as it always has, also when the
 * app has taken the variable away in the meantime.
 */
function isOurVariable(value) {
  const text = String(value ?? '');
  if (text.trim() === '') return false;
  const now = OURS.some((v) => process.env[v] === text);
  if (now && SEEN.size < 100) SEEN.add(text);
  return now || SEEN.has(text);
}

// The library leaves out these parts.
/** @internal */
export const same = (name) => name.split('/').filter((part) => part !== '' && part !== '.').join('/');

/**
 * The one check for the name of a database. Every function that takes one comes here before it does anything.
 * A name is taken exactly as it is, or refused. In an `address`, SQLite reads some characters as something else. A space at either
 * end is a part of the name, except where it was taken off up to v0.8.1: in an address, and with `spaces: false`. A `target` is written.
 * `value` is the whole address, and `base` the base of a brancher.
 *
 * The value of one of our variables goes to the library exactly as it always has, so it can't move. Not where something is deleted or
 * replaced (`trust: false`): there, a name with an empty part of its own can be the same text by chance.
 *
 * @internal
 */
export function checkName(given, { address = false, target = false, deletes = false, base = false, spaces = base || !address, value = given, trust = !(target || deletes) } = {}) {
  // Up to v0.8.1, only an address took what isn't text.
  if (!address && !(given === null || given === undefined || typeof given === 'string' || given instanceof String)) {
    refuse("it isn't text", `Invalid LiteBucket name: it isn't text, but ${Array.isArray(given) ? 'array' : typeof given}`);
  }
  let name = String(given ?? '');
  if (trust && isOurVariable(value)) {
    if (!address) return name;
    name = (spaces ? name : name.trim()).replace(/^\/+|\/+$/g, '');
    if (base) return name.includes('://') ? name : name.split('/').filter(Boolean).join('/'); // each method checks it again, where it uses it
  }
  validText(name);
  const parts = name.split('/');
  let kind = '';
  let more = '';
  if (/^ *$/.test(name)) {
    kind = "it's empty";
    more = " Perhaps a variable isn't set.";
  } else if (name.includes('://')) {
    kind = "it's an address, and not the name of a database";
    if (name.startsWith('litebucket://')) more = ` The name in it is ${shown(same(name.slice('litebucket://'.length).split('?')[0]))}.`;
  } else if (/[\u0000-\u001f\u007f-\u009f]/.test(name)) {
    kind = 'it has a line break or another control character';
    more = ' If it comes from a file, take that off where you read it, with .trim().';
  } else if (['', '.', '..'].some((part) => parts.includes(part))) {
    kind = 'it begins or ends with a slash, or it has a part that is empty, `.` or `..` (path traversal)';
    if (same(name) && !parts.includes('.') && !parts.includes('..')) more = ` Without that, it's ${shown(same(name))}, the same database.`;
  } else if (!spaces && (address ? name !== name.trim() : /^\p{White_Space}|\p{White_Space}$/u.test(name))) {
    kind = 'it begins or ends with a space';
    more = ' If it comes from a file, take that off where you read it, with .trim().';
    if (name.trim()) more += ` Without that, it's ${shown(name.trim())}, the same database.`;
  } else {
    const c = [...(address ? '\\#;?&%' : '\\')].find((c) => name.includes(c));
    if (c) kind = `it has a ${JSON.stringify(c)}`;
  }
  if (kind) {
    refuse(kind, `Invalid LiteBucket prefix ${shown(name, 200)}: ${kind}.${more} If a customer or somebody else has chosen it, refuse it, and don't change it`);
  }
  const ours = ourFolder(name);
  if (ours && (address || target)) {
    refuse(
      'our folder',
      `Invalid LiteBucket prefix ${shown(name, 200)}: LiteBucket keeps files of its own under ${shown(ours, 200)}, so a database needs ` +
        `another name. If there is one already, copy it, with the same encryption variables: branch(${shown(name)}, "another/name", ` +
        '{ copy: true }). If its address has a tenant_key_id, set LITEBUCKET_TENANT_KEY_ID to it for that'
    );
  }
  if (deletes && parts.length > 1 && [...OUR_FOLDERS, 'branches'].includes(parts.at(-1))) {
    refuse(
      'our folder',
      `Invalid LiteBucket prefix ${shown(name, 200)}: nothing was deleted. LiteBucket keeps files of the database ` +
        `${shown(parts.slice(0, -1).join('/'), 200)} there, and they would be deleted, too. A later version can delete only the database with this name`
    );
  }
  return name;
}

/**
 * The name that the library makes of it, without a slash too many. For whoever only looks up the owner of a database: nothing is opened
 * with it, and the app may have built its address by hand.
 *
 * @internal
 */
export const librarysName = (given) => checkName(typeof given === 'string' || given instanceof String ? same(String(given)) : given, { value: given });

// Here an empty name has always meant that none is given, or that there is no such database.
/** v0.8.1 and older had this checkpoint or sandbox at another place, `older`. `deleted`: how many objects have been deleted at the new one. */
export class CheckpointMovedError extends Error {
  constructor(name, older, deleted = null) {
    const [at, was] = [shown(name), shown(older)];
    const [done, more] = deleted === null
      ? [`Nothing is saved under ${at}`, `copy them: branch(${was}, ${at}, { copy: true }). If they are another id's, this begins a new one: new DatabaseSync(databaseUri(${at}))`]
      : [`${deleted} objects were deleted under ${at}, so nothing is there any more`, 'delete them, too'];
    super(`${done}. But v0.8.1 and older had it at ${was}, and something is still there. Several ids could have the same name there, so look whose rows they are. ` +
      `Never let your app do this by itself for an id that somebody else has chosen. If they are its own, ${more}`);
    Object.assign(this, { name: 'CheckpointMovedError', older, deleted });
  }
}

// In front of the hash stands the name that Python gave it up to v0.8.1.
const olderPlace = (name) => name?.match(/^(.*\/(?:checkpoints|sandboxes)\/[^/]+)\.id-[0-9a-f]{32}$/s)?.[1];
/** The older place, if something is there and nothing at this one. */
const hidden = (name, older) => (older && !addon().prefixExists(name) && addon().prefixExists(older) ? older : null);

/**
 * For each function that needs a database that is there already. Nobody hears that all is well, or gets an empty one, while a checkpoint is
 * still at its older place. It may be another id's, so nothing goes there by itself.
 */
function there(name) {
  const older = hidden(name, olderPlace(name));
  if (older) throw new CheckpointMovedError(name, older);
  return name;
}

/**
 * The place that something writes. Something new there hides what is at the older place.
 *
 * @internal
 */
export function target(name, older = olderPlace(name)) {
  const at = hidden(name, older);
  if (at) sayOnce(`older ${name}`, `v0.8.1 and older had ${shown(name, 200)} at ${shown(at, 200)}, and something is still there. Look whose rows they are.`);
  return name;
}

const checkOptionalName = (name) => (name === null || name === undefined || name === '' ? name ?? null : checkName(name));

function fileUri(name, params, value) {
  // While one of the two variables is set, the library takes a name that ends like a file for the variable's database, except in an
  // old state or an overlay.
  const exact = [...params.keys()].some((key) => /^overlay/i.test(key) || ['base', 'txid', 'at'].includes(key)); // as the library has it
  if (!isOurVariable(value) && !exact && /\.(db|sqlite3?)$/i.test(name)) {
    const variable = ['LITEBUCKET_PREFIX', 'S3_PREFIX'].find((v) => process.env[v]?.trim());
    const itsValue = variable && process.env[variable].trim().replace(/^\/+|\/+$/g, '');
    const its = variable && same(itsValue);
    if (variable && name !== its) {
      // With a slash too many or a dot in it, only the library takes it, and no address.
      const line = its === itsValue ? `process.env.${variable} ?? ${shown(name)}` : shown(its);
      throw new Error(
        `Invalid LiteBucket prefix ${shown(name, 200)}: ${variable} is set, and then a name that ends like a file (.db, .sqlite, .sqlite3) ` +
          `opens the database in ${variable}, not one that is called like that. To go on with that one, write ` +
          `${its ? line : '"default"'}. If a customer or somebody else has chosen the name, refuse it`
      );
    }
  }
  const ourAddress = isOurVariable(value) && String(value).trimStart().startsWith('litebucket://');
  if (params.has('prefix') && !ourAddress) {
    const line = `litebucket://${shown(params.get('prefix').replaceAll(' ', '+')).replace(/^"|"$/g, '')}`; // the library leaves a + as it is
    throw new Error(`Invalid LiteBucket address: the name of the database can't stand behind the ?. Write ${line}, and the other options behind a ?`);
  }
  return `file:${name}?${params.toString()}`;
}

/**
 * Build a `node:sqlite` URI that opens `prefix` with the LiteBucket Cloud VFS.
 *
 * @param {string} prefix
 * @param {Record<string, string | number | boolean | undefined>} [options]
 * @returns {string}
 */
export function databaseUri(prefix, options = {}) {
  const name = checkName(prefix, { address: true });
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

  return fileUri(name, params, prefix);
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
  const trimmed = String(url).trimStart();
  if (!trimmed.startsWith('litebucket://')) return null;

  const rest = trimmed.slice('litebucket://'.length);
  const qIdx = rest.indexOf('?');
  const rawPrefix = qIdx === -1 ? rest : rest.slice(0, qIdx);
  const rawQuery = qIdx === -1 ? '' : rest.slice(qIdx + 1).trimEnd().split('#')[0];

  const name = checkName(rawPrefix, { address: true, value: url });
  const params = new URLSearchParams();
  params.set('vfs', VFS_NAME);
  if (rawQuery) {
    // The overlay URL carries a literal filesystem path, not form data.
    const query = rawQuery.includes('overlay=') ? rawQuery.replaceAll('+', '%2B') : rawQuery;
    for (const [k, v] of new URLSearchParams(query)) {
      if (k !== 'vfs') params.append(k, v);
    }
  }
  return fileUri(name, params, url);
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
  const uri =
    String(prefixOrUrl).trim().startsWith('litebucket://')
      ? parseDatabaseUrl(prefixOrUrl)
      : databaseUri(prefixOrUrl, options);
  if (!uri.includes('bucket=')) there(uri.slice('file:'.length).split('?')[0]); // another one can't be asked
  return new DatabaseSync(uri);
}

export function effectiveTxid(prefix = null) {
  return addon().effectiveTxid(checkOptionalName(prefix));
}

export function catchUpToTxid(prefix, minTxid, maxWaitMs = 1000) {
  return addon().catchUpToTxid(checkOptionalName(prefix), minTxid, maxWaitMs);
}

export function catchUpPrefix(prefix = null) {
  return addon().catchUpPrefix(checkOptionalName(prefix));
}

export function flushStaged(prefix = null) {
  return addon().flushStaged(checkOptionalName(prefix));
}

export function writeOwnerAddr(prefix = null) {
  return addon().writeOwnerAddr(checkOptionalName(prefix));
}

export function writeOwnerAddrOrProbe(prefix) {
  return addon().writeOwnerAddrOrProbe(checkOptionalName(prefix));
}

export function invalidateCachedOwner(prefix) {
  addon().invalidateCachedOwner(checkOptionalName(prefix));
}

export function notifyRemoteCommit(prefix, minTxid) {
  return addon().notifyRemoteCommit(checkOptionalName(prefix), minTxid);
}

export function prefixExists(prefix) {
  const name = checkOptionalName(prefix);
  const found = addon().prefixExists(name);
  if (!found) target(name); // it only says so
  return found;
}

export function shredPrefix(prefix, { withDatabasesBelow = false } = {}) {
  const name = there(checkName(prefix, { deletes: true }));
  const { ok, error, ...report } = JSON.parse(addon().shredPrefix(name, withDatabasesBelow));
  if (!ok) {
    const more = `. To delete them as well: shredPrefix(${JSON.stringify(name)}, { withDatabasesBelow: true })`;
    throw new Error(error + (report.databases_below ? more : ''));
  }
  if (report.deleted_objects === 0 && name !== name.trim()) {
    throw new Error(`Nothing was deleted: there is nothing under ${shown(name)}. The name begins or ends with a space`);
  }
  const older = olderPlace(name);
  if (older && addon().prefixExists(older)) throw new CheckpointMovedError(name, older, report.deleted_objects);
  return report;
}

export function branch(
  fromPrefix,
  toPrefix,
  { copy = false, force = false, ttlSeconds = null } = {}
) {
  const [from, to] = [checkName(fromPrefix), checkName(toPrefix, { target: true })];
  const res = JSON.parse(addon().branch(there(from), target(to), copy, force, ttlSeconds));
  if (res && res.ok === false) {
    throw new Error(res.error || 'LiteBucket branch failed');
  }
  return res;
}

export function gcBranches(parentPrefix = null, { dryRun = false } = {}) {
  if (parentPrefix === '') throw new Error('Invalid LiteBucket prefix "": it\'s empty. For the whole bucket, leave it out or pass null');
  const parent = parentPrefix === null || parentPrefix === undefined ? null : there(checkName(parentPrefix, { spaces: false, trust: false }));
  const res = JSON.parse(addon().gcBranches(parent, dryRun));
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
  const names = [checkName(basePrefix), checkName(branchPrefix)];
  const res = JSON.parse(
    addon().diffPrefixes(there(names[0]), there(names[1]), includeTables, includeRows, maxRowsPerTable)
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
    branch_prefix: checkName(branchPrefix),
    target_prefix: checkName(targetPrefix, { target: true }),
    on_conflict: onConflict,
    granularity,
    dry_run: dryRun,
  };
  there(payload.branch_prefix);
  target(payload.target_prefix);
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
    const url = String(source);
    // Otherwise it's a local file.
    const from = url.startsWith('litebucket://') ? `litebucket://${there(checkName(url.slice('litebucket://'.length), { value: url }))}` : source;
    session.#op('create', { source: from, at, txid });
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
    const file = this.branchPath(branchName);
    // `mode=rw`: if the branch's file is gone, fail instead of creating an empty database.
    const target = sqliteOptions.readOnly ? file : `${pathToFileURL(file).href}?mode=rw`;
    return new DatabaseSync(target, sqliteOptions);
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

  closeChangeset(changesetId) {
    return localOp({ op: 'changeset_close', db_path: this.dbPath, id: changesetId });
  }

  applyChangeset(
    changesetId,
    {
      granularity = 'column',
      onConflict = 'fail',
      conflictOverrides = null,
      validateSql = null,
      dryRun = false,
      noCopy = false,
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
      no_copy: noCopy,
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
    { target = 'main', granularity = 'column', onConflict = 'fail', conflictOverrides = null, validateSql = null, dryRun = false, again = false } = {}
  ) {
    return localOp({
      op: 'revert_revisions',
      again,
      db_path: this.dbPath,
      from_rev_id: fromRevId,
      to_rev_id: toRevId,
      target,
      granularity,
      on_conflict: onConflict,
      conflict_overrides: conflictOverrides,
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
  const [from, to] = [checkName(branchPrefix), checkName(targetPrefix, { target: true })];
  const res = JSON.parse(
    addon().promoteBranch(there(from), target(to), expectTargetTxid, force)
  );
  if (res && res.ok === false) {
    throw new Error(res.error || 'LiteBucket promoteBranch failed');
  }
  return res;
}

export function setBranchTtl(prefix, ttlSeconds = null) {
  const res = JSON.parse(addon().setBranchTtl(there(checkName(prefix, { trust: false })), ttlSeconds));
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
  return JSON.parse(addon().pullToFile(there(checkName(prefix)), outputPath, pinTxid, seedWal));
}

const SAID = new Set();
/**
 * A line on stderr, once for each kind. It never throws, and never fills a disk.
 *
 * @internal
 */
export function sayOnce(kind, line) {
  if (SAID.has(kind) || SAID.size >= 1000) return;
  SAID.add(kind);
  console.error(`LiteBucket: ${line}`);
}

// A backup goes on, but not without a word.
function sayIfItsAnothersFolder(name, ours) {
  if (ours) sayOnce(`backup ${name}`, `${name}: LiteBucket keeps files of another database under ${ours}. Give this backup another name.`);
}

/**
 * Start a Gear 1 WAL replicator, in a process of its own that ends with this one, for one or more local SQLite
 * databases + optional dynamic `tenants_dir` discovery.
 *
 * @param {object} config
 * @returns {{ handleId: number, status(): any, stop(): any }}
 */
export function startReplicator(config) {
  const checked = JSON.parse(JSON.stringify(config)); // as the library has always got it, also from an object with `toJSON`
  for (const db of checked.dbs ?? []) db.prefix = checkName(db.prefix);
  if (checked.prefix_root && checked.tenants_dir) { // no customer chooses it: it stays as it is
    const root = String(checked.prefix_root);
    if (/(^|\/)\.\.?(\/|$)/.test(root)) { // the library has always refused it, but the other databases go on
      sayOnce(`backup ${root}`, `no customer in tenants_dir is backed up, because prefix_root ${shown(root, 200)} has a part that is \`.\` or \`..\`. Write it without that.`);
    } else {
      sayIfItsAnothersFolder(root, ourFolder(same(`${root}/x`)));
    }
  }
  for (const { prefix } of checked.dbs ?? []) sayIfItsAnothersFolder(prefix, ourFolder(same(prefix)));
  const handleId = addon().replicateStart(JSON.stringify(checked));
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
