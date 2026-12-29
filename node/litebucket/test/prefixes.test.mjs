// The name of a database is taken exactly as it is, or refused, in every function that takes one.
import test from 'node:test';
import assert from 'node:assert/strict';
import crypto from 'node:crypto';
import fs from 'node:fs';
import http from 'node:http';
import net from 'node:net';
import { gunzipSync, gzipSync } from 'node:zlib';
import os from 'node:os';
import path from 'node:path';
import { PassThrough, Readable } from 'node:stream';

// Instead of the library: it notes what it gets.
class Reached extends Error {}
let got = [];
let library = null; // what answers instead
process.dlopen = (module) => {
  module.exports = new Proxy({}, {
    get: (_, name) => (...args) => {
      if (library) return library(name, args);
      got.push(args.filter((arg) => typeof arg === 'string').join(' '));
      throw new Reached(name);
    },
  });
};
const litebucket = await import('../index.mjs');
const { AgentStateBrancher } = await import('../adapters.mjs');
const { createWriteForwardingMiddleware, createFetchWriteForwarding } = await import('../middleware.mjs');
const { databaseUri, parseDatabaseUrl, startReplicator, OverlaySession } = litebucket;

// The same lists in Python, Node and Ruby. The variable counts only for names that end like a file, and only in an address.
const GO_ON = [
    "a", "a/b", "a b/c d", "A.b~c/d-e_f", "m\u00fcller/\u65e5\u672c", "a/b.db/c", "a/b.dbx", "...", "a/.b",
    "a/b:c@d+e"
];
const NOT_IN_AN_ADDRESS = [
    "a#", "a;b", "a/b?", "a&b", "a%", "a%62"
];
const END_LIKE_A_FILE = [
    "app.db", "data/app.db", "tenants/x.db", "tenants/X.SQLite", "a/.sqlite3"
];
const SPACES = [
    "a ", " a", " a/b "
];
const REFUSED = [
    "", " ", "/", "a/", "a//", "/a", "//a", "a//b", ".", "..", "./a", "./x.db", "../a", "a/.", "a/..",
    "a/./b", "a/../b", "/srv/app/db.sqlite3", "data/app.db/", "a\n", "\na", "a\r\n", "a\tb", "a\u0000",
    "a\u0000b", "a\u0085", "a\\b"
];
const OUR_FOLDER = [
    "a/ltx/b", "a/ltx", "a/b/ltx/c/main", "a/snapshots/b", "a/snapshots", "a/branches", "_litebucket_overlay_pins",
    "_litebucket_overlay_pins/a"
];
const NOT_OUR_FOLDER = [
    "ltx", "ltx/a", "snapshots", "snapshots/a", "branches", "branches/a", "tenants/branches/pr-7", "a/LTX/b", "a/ltx2/b", "a/x.ltx",
    "a/_litebucket_overlay_pins"
];
const FILES_OF_ANOTHER = [
    "a/ltx", "a/b/snapshots", "a/branches", "a/ltx/b/snapshots"
];
const NOT_TEXT = ['a\ud800', '\udc80', 'a/\udc80/b'];

const agent = () => new AgentStateBrancher('base');
// Every function that takes a name, with one name that is right for all others.
const EXACT = {
  effectiveTxid: litebucket.effectiveTxid,
  catchUpToTxid: (name) => litebucket.catchUpToTxid(name, 1),
  catchUpPrefix: litebucket.catchUpPrefix,
  flushStaged: litebucket.flushStaged,
  writeOwnerAddr: litebucket.writeOwnerAddr,
  writeOwnerAddrOrProbe: litebucket.writeOwnerAddrOrProbe,
  invalidateCachedOwner: litebucket.invalidateCachedOwner,
  notifyRemoteCommit: (name) => litebucket.notifyRemoteCommit(name, 1),
  prefixExists: litebucket.prefixExists,
  shredPrefix: litebucket.shredPrefix,
  branch: (name) => litebucket.branch(name, 'ok'),
  'branch, a copy of': (name) => litebucket.branch(name, 'ok', { copy: true }),
  'branch, to': (name) => litebucket.branch('ok', name, { force: true }),
  'branch, to a copy': (name) => litebucket.branch('ok', name, { copy: true }),
  gcBranches: litebucket.gcBranches,
  diffPrefixes: (name) => litebucket.diffPrefixes(name, 'ok'),
  'diffPrefixes, with': (name) => litebucket.diffPrefixes('ok', name),
  mergeBranch: (name) => litebucket.mergeBranch(name, 'ok'),
  'mergeBranch, into': (name) => litebucket.mergeBranch('ok', name),
  promoteBranch: (name) => litebucket.promoteBranch(name, 'ok'),
  'promoteBranch, onto': (name) => litebucket.promoteBranch('ok', name),
  setBranchTtl: litebucket.setBranchTtl,
  pullToFile: (name) => litebucket.pullToFile(name, '/tmp/copy.db'),
  startReplicator: (name) => startReplicator({ dbs: [{ path: 'a.db', prefix: 'ok' }, { path: 'b.db', prefix: name }] }),
  'startReplicator, prefix_root': (name) => startReplicator({ tenants_dir: 't', prefix_root: name }),
  'OverlaySession.create': (name) => OverlaySession.create('/tmp/x.lbo', `litebucket://${name}`),
  'AgentStateBrancher.diff': (name) => agent().diff(name),
  'AgentStateBrancher.promote': (name) => agent().promote(name),
  'AgentStateBrancher.merge': (name) => agent().merge(name),
  'AgentStateBrancher.setTtl': (name) => agent().setTtl(name),
};
const IN_AN_ADDRESS = {
  databaseUri,
  'databaseUri, pinTxid': (name) => databaseUri(name, { pinTxid: 1 }),
  parseDatabaseUrl: (name) => parseDatabaseUrl(`litebucket://${name}`),
  openDatabase: litebucket.openDatabase,
  AgentStateBrancher: (name) => new AgentStateBrancher(name).basePrefix,
  'AgentStateBrancher.openBranch': (name) => agent().openBranch(name),
};

// The base of a brancher isn't put into an address, only the places below it are. So it's `x/app.db` itself, whatever the variables say.
const { AgentStateBrancher: aBase, ...OPENS } = IN_AN_ADDRESS;

const OURS = ['DATABASE_URL', 'LITEBUCKET_PREFIX', 'S3_PREFIX'];
const withEnv = (given, run) => {
  const before = Object.fromEntries(OURS.map((name) => [name, process.env[name]]));
  for (const name of OURS) delete process.env[name];
  litebucket.SEEN.clear();
  Object.assign(process.env, given);
  try {
    return run();
  } finally {
    for (const name of OURS) if (before[name] === undefined) delete process.env[name]; else process.env[name] = before[name];
  }
};

// What the library or SQLite gets, or the error if the name is refused before that.
const outcome = (take, name, variables = {}) => withEnv(variables, () => {
  got = [];
  try {
    const answer = take(name);
    return got[0] ?? String(answer);
  } catch (e) {
    if (e instanceof Reached) return got[0];
    if (!/^Invalid LiteBucket/.test(e.message)) return name; // SQLite has no bucket here
    assert.deepEqual(got, [], 'refused before anything happens');
    return e;
  }
});
const goesOn = (functions, names, variables) => {
  for (const [what, take] of Object.entries(functions)) {
    for (const name of names) {
      const said = outcome(take, name, variables);
      assert.ok(typeof said === 'string' && (said.includes(name) || said.includes(JSON.stringify(name).slice(1, -1))), `${what}, ${JSON.stringify(name)}: ${said}`);
    }
  }
};
const isRefused = (functions, names, why, variables) => {
  for (const [what, take] of Object.entries(functions)) {
    for (const name of names) assert.match(String(outcome(take, name, variables).message), why, `${what}, ${JSON.stringify(name)}`);
  }
};

test('Every function takes a name exactly, or refuses it', () => {
  const all = { ...EXACT, ...IN_AN_ADDRESS };
  goesOn(all, [...GO_ON, ...END_LIKE_A_FILE]);
  goesOn(EXACT, NOT_IN_AN_ADDRESS);
  const { gcBranches, ...exact } = EXACT;
  goesOn(exact, SPACES);
  const refused = /^Invalid LiteBucket prefix .*refuse it, and don't change it$/;
  const { parseDatabaseUrl: url, AgentStateBrancher: base, ...addresses } = IN_AN_ADDRESS;
  isRefused(addresses, [...NOT_IN_AN_ADDRESS, ...SPACES], refused);
  isRefused({ base }, NOT_IN_AN_ADDRESS, refused);
  goesOn({ base }, SPACES);
  isRefused({ url }, [...NOT_IN_AN_ADDRESS.filter((name) => !name.includes('?')), ...SPACES], refused);
  const json = (take, name) => { const said = outcome(take, name); assert.equal(typeof said, 'string', String(said)); return JSON.parse(said); };
  // The folder for all customers. No customer chooses that, but an app can make a list of its customers for `dbs`.
  const { 'startReplicator, prefix_root': root, ...names } = all;
  isRefused(names, REFUSED.filter(Boolean), refused);
  for (const name of [...REFUSED, ...SPACES]) assert.equal(json(root, name).prefix_root, name);
  // Nobody reads it without the folder of the customers.
  assert.equal(json((name) => startReplicator({ dbs: [], prefix_root: name }), '../x').prefix_root, '../x');
  // Here an empty name has always meant that none is given, or that there is no such database.
  const mayBeEmpty = [
    'effectiveTxid', 'catchUpToTxid', 'catchUpPrefix', 'flushStaged', 'writeOwnerAddr', 'writeOwnerAddrOrProbe', 'invalidateCachedOwner',
    'notifyRemoteCommit', 'prefixExists', 'startReplicator, prefix_root',
  ];
  isRefused(Object.fromEntries(Object.entries(all).filter(([what]) => ![...mayBeEmpty, 'gcBranches'].includes(what))), [''], refused);
  isRefused({ gcBranches }, [''], /it's empty\. For the whole bucket, leave it out or pass null$/);
  for (const what of mayBeEmpty) assert.equal(typeof outcome(all[what], ''), 'string', what);
  isRefused(names, NOT_TEXT, /it isn't valid text.*To go on with its database, write .toWellFormed\(\) behind the name/);
});

test('A clean-up takes no space at either end', () => {
  // Here the library takes off every kind of space, and in no other function.
  const { gcBranches } = EXACT;
  for (const space of " \u00a0\u1680\u2000\u2001\u2002\u2003\u2004\u2005\u2006\u2007\u2008\u2009\u200a\u2028\u2029\u202f\u205f\u3000") {
    isRefused({ gcBranches }, [`a/b${space}`, `${space}a/b`, `${space}${space}a/b `], /begins or ends with a space\. .* it's "a\/b", the same database\. If a customer/);
    isRefused({ gcBranches }, [space], /it's empty\.|with \.trim\(\)\. If a customer/);
  }
  goesOn({ gcBranches }, ['a b', 'a\u3000b', 'a\ufeff', 'a\u200b']);
});

test("A part that is the library's own folder", () => {
  const { 'branch, to': to, 'branch, to a copy': copy, 'mergeBranch, into': into, 'promoteBranch, onto': onto, shredPrefix, ...others } = EXACT;
  for (const name of OUR_FOLDER) {
    const why = new RegExp(`^Invalid LiteBucket prefix "${name}": LiteBucket keeps files of its own under ".*", .* copy it, .* branch\\("${name}", "another/name", { copy: true }\\)`);
    isRefused({ to, copy, into, onto, ...IN_AN_ADDRESS }, [name], why);
  }
  // Copying from there and a backup go on.
  goesOn(others, OUR_FOLDER);
  goesOn({ ...EXACT, ...IN_AN_ADDRESS }, NOT_OUR_FOLDER);
  // Deleting takes everything below the name.
  isRefused({ shredPrefix }, FILES_OF_ANOTHER, /nothing was deleted\. LiteBucket keeps files of the database ".*" there/);
  goesOn({ shredPrefix }, ['a/ltx/b', 'a/snapshots/b', 'a/branches/b', 'ltx', 'snapshots', 'branches']);
});

const linesOf = async (run) => {
  const [before, lines] = [console.error, []];
  console.error = (line) => lines.push(line);
  try {
    await run();
  } finally {
    console.error = before;
  }
  return lines;
};

test("A backup among another database's files goes on, and says so once", async () => {
  const both = { one: EXACT.startReplicator, root: EXACT['startReplicator, prefix_root'] };
  const lines = await linesOf(() => { for (let i = 0; i < 2; i++) goesOn(both, ['x/ltx', 'x/ltx/b', 'x/branches/b', 'ltx']); goesOn({ root: both.root }, ['x/branches']); // below a root are the databases
    goesOn(both, ['/ltx/b'], { S3_PREFIX: '/ltx/b' }); // `ltx` is the first part here
  });
  assert.deepEqual(lines, ['x/ltx', 'x/ltx/b'].map((name) => `LiteBucket: ${name}: LiteBucket keeps files of another database under x/ltx. Give this backup another name.`));
});

test('What is not plain text', () => {
  // In an address it has always been `String()`. All other functions only took text, or an object of it.
  const { 'OverlaySession.create': addressOrFile, 'startReplicator, prefix_root': asItIs, ...names } = EXACT;
  for (const [what, take] of Object.entries(names)) {
    assert.match(String(outcome(take, new String('backup/main'))), /backup\/main/, what);
    for (const name of [7, ...(what.startsWith('startReplicator') ? [] : [7n]), true, ['backup/main'], { toString: () => 'backup/main' }, Buffer.from('backup/main'), Promise.resolve('backup/main')]) {
      assert.match(String(outcome(take, name).message), /it isn't text, but/, `${what}, ${typeof name}`);
    }
  }
  assert.equal(databaseUri(7), 'file:7?vfs=litebucket');
  assert.match(outcome((label) => agent().fork(label), new String('step-1')), /base\/sandboxes\/step-1$/);
});

// v0.8.1 and older had some checkpoints and sandboxes at another place. Python and Node make such names.
const PLACE = `base/checkpoints/a-b.id-${'a1'.repeat(16)}`;
const OLDER = 'base/checkpoints/a-b';
/** These places have something in the bucket. What does a function say, what is asked, and what stands on stderr? */
const withBucket = async (there, run) => {
  const asked = [];
  let error;
  const said = await linesOf(async () => {
    library = (name, args) => {
      if (name !== 'prefixExists') throw new Reached(name);
      asked.push(args[0]);
      return there.includes(args[0]);
    };
    try { run(); } catch (e) { error = e; } finally { library = null; }
  });
  return { error, asked, said };
};

test('A checkpoint that is still at its older place', async () => {
  const needs = [
    'shredPrefix', 'branch', 'branch, a copy of', 'gcBranches', 'diffPrefixes', 'diffPrefixes, with', 'mergeBranch', 'promoteBranch', 'setBranchTtl', 'pullToFile', 'OverlaySession.create',
    'AgentStateBrancher.diff', 'AgentStateBrancher.promote', 'AgentStateBrancher.merge', 'AgentStateBrancher.setTtl', 'openDatabase', 'AgentStateBrancher.openBranch',
  ];
  const targets = ['branch, to', 'branch, to a copy', 'mergeBranch, into', 'promoteBranch, onto'];
  const all = { ...EXACT, ...IN_AN_ADDRESS };
  assert.deepEqual([...needs, ...targets].filter((what) => !all[what]), []);
  for (const [what, take] of Object.entries(all)) {
    const { error, asked, said } = await withBucket([OLDER], () => take(PLACE));
    if (needs.includes(what)) {
      assert.ok(error instanceof litebucket.CheckpointMovedError, `${what}: ${error}`);
      assert.deepEqual([error.older, error.deleted, said], [OLDER, null, []], what);
    } else if (targets.includes(what) || what === 'prefixExists') {
      assert.equal(error instanceof litebucket.CheckpointMovedError, false, what);
      // It's said once for each place, so each function gets one of its own.
      const there = (place) => place.replace('base', `base-${what.replace(/\W/g, '')}`);
      const { said } = await withBucket([there(OLDER)], () => take(there(PLACE)));
      assert.deepEqual([said.length, said[0]?.includes(there(OLDER))], [1, true], what);
    } else assert.deepEqual([asked, said], [[], []], what);
    // Something is at the new place, or nothing at both. Deleting has a test of its own.
    if (what !== 'shredPrefix') for (const there of [[PLACE, OLDER], []]) assert.equal((await withBucket(there, () => take(PLACE))).error instanceof litebucket.CheckpointMovedError, false, what);
    // Nobody asks the bucket for other names.
    if (what !== 'prefixExists') for (const name of ['a/b', OLDER, 'base/checkpoints/-1', PLACE.replace('checkpoints', 'saved'), PLACE.slice(0, -1), `${PLACE}a1`, PLACE.replace('id-', ''), `${PLACE}/x`]) {
      assert.deepEqual((await withBucket([name], () => take(name))).asked, [], `${what}, ${name}`);
    }
  }
  const { said } = await withBucket([OLDER.replace('base', 'other')], () => { for (let i = 0; i < 2; i++) assert.equal(litebucket.prefixExists(PLACE.replace('base', 'other')), false); });
  assert.deepEqual(said.map((line) => line.replace(/"other.*?"/g, 'X')), ['LiteBucket: v0.8.1 and older had X at X, and something is still there. Look whose rows they are.']);
});

test("What Node's own fork finds at its older place", async () => {
  // Node only replaced what doesn't fit, and Python also took a - off at both ends.
  for (const [label, older] of [['(x)', '-x-'], ['a b', 'a-b'], ['/home/a/very/long/name/of/a/folder/and/a/file/in/it.py', '-home-a-very-long-name-of-a-folder-and-a-file-in']]) {
    const { said } = await withBucket([`base/sandboxes/${older}`], () => agent().fork(label));
    assert.match(said.join(), new RegExp(`at "base/sandboxes/${older}", and something`), label);
  }
  for (const label of ['-x-', 'step-1']) assert.deepEqual((await withBucket(['base/sandboxes/x'], () => agent().fork(label))).asked, []);
  // An id is taken exactly. These two were never meant.
  const { said } = await withBucket([], () => { for (const label of ['step-9\n', ' a', `x.id-${'a1'.repeat(16)}`]) try { agent().fork(label); } catch { /* the library */ } });
  assert.deepEqual(said.map((line) => line.match(/begins or ends with a space|looks like the last part/)?.[0]), ['begins or ends with a space', 'looks like the last part']);
});

test('A configuration with toJSON', () => {
  const db = { path: 'a.db', toJSON: () => ({ path: 'a.db', prefix: 'a/b' }) };
  assert.equal(outcome(() => startReplicator({ toJSON: () => ({ dbs: [db], once: true }) })), '{"dbs":[{"path":"a.db","prefix":"a/b"}],"once":true}');
  const list = { dbs: { toJSON: () => [{ path: 'a.db', prefix: { toJSON: () => 'a/b' } }] } };
  assert.equal(outcome(() => startReplicator(list)), '{"dbs":[{"path":"a.db","prefix":"a/b"}]}');
  isRefused({ dbs: (name) => startReplicator({ toJSON: () => ({ dbs: [{ path: 'a.db', prefix: name }] }) }) }, ['a//b'], /^Invalid LiteBucket prefix/);
});

test('A replicator keeps its options', () => {
  const dbs = [{ path: 'a.db', prefix: 'a', tenant_key_id: 'acme' }, { path: 'b.db', prefix: 'b', more: 1 }];
  const config = { dbs, interval_ms: 5, tenants_dir: 't', prefix_root: 'x', per_tenant_key: true, once: true };
  assert.deepEqual(JSON.parse(outcome(() => startReplicator(config))), config);
  assert.deepEqual(JSON.parse(outcome(() => startReplicator({ tenants_dir: 't' }))), { tenants_dir: 't' });
});

test("Only an address means the variable's database", () => {
  // Such a database can be there, for example from a branch. Whoever has one can still look at it and delete it.
  const given = { LITEBUCKET_PREFIX: 'shop/primary' };
  goesOn(EXACT, ['tenants/shop.db'], given);
  isRefused(OPENS, ['tenants/shop.db'], /opens the database in LITEBUCKET_PREFIX/, given);
});

test('The base of a brancher is the database of that name', () => {
  for (const base of [...END_LIKE_A_FILE, 'app/primary']) {
    const one = `${base}/sandboxes/one`;
    const uses = {
      [`${base} ${one}`]: (agent) => agent.fork('one'),
      [`${one} ${base}`]: (agent) => agent.promote(one),
      [`"target_prefix":"${base}"`]: (agent) => agent.merge(one),
      [base]: (agent) => agent.reapExpired(),
    };
    for (const variable of ['LITEBUCKET_PREFIX', 'S3_PREFIX']) {
      for (const [reached, use] of Object.entries(uses)) {
        const said = outcome((name) => use(new AgentStateBrancher(name)), base, { [variable]: 'shop/primary' });
        assert.ok(String(said).includes(reached), `${reached}: ${said}`);
      }
      assert.ok(outcome((name) => new AgentStateBrancher(name).diff(one), base, { [variable]: 'shop/primary' }).startsWith(`${base} ${one}`));
      assert.equal(aBase(base), base);
    }
  }
});

test('No function is missing here', () => {
  const parameters = (f) => String(f).match(/^(?:async )?(?:static )?(?:function )?\w*\(([^]*?)\)/)?.[1] ?? '';
  const takes = [];
  for (const [prefix, owner] of [['', litebucket], ['OverlaySession.', OverlaySession], ['AgentStateBrancher.', AgentStateBrancher.prototype]]) {
    for (const name of Object.getOwnPropertyNames(owner)) {
      const f = Object.getOwnPropertyDescriptor(owner, name).value;
      if (typeof f === 'function' && !String(f).startsWith('class') && /prefix|url|source|config\b/i.test(parameters(f))) takes.push(prefix + name);
    }
  }
  const have = new Set(Object.keys({ ...EXACT, ...IN_AN_ADDRESS }).map((name) => name.split(',')[0]));
  assert.deepEqual(takes.filter((name) => !have.has(name)), []);
  assert.ok(takes.length > 20, takes.join());
});

test('A name that ends like a file, and a variable', () => {
  for (const [given, meant] of [[{ LITEBUCKET_PREFIX: 'shop/primary' }, 'shop/primary'], [{ LITEBUCKET_PREFIX: ' ', S3_PREFIX: '/shop/app.db\n' }, 'shop/app.db']]) {
    const variable = Object.keys(given).find((name) => given[name].trim());
    isRefused(OPENS, END_LIKE_A_FILE, new RegExp(`${variable} is set, .* opens the database in ${variable}, not one`), given);
    goesOn(EXACT, END_LIKE_A_FILE, given);
    goesOn({ ...EXACT, ...IN_AN_ADDRESS }, GO_ON, given);
    for (const name of END_LIKE_A_FILE) {
      const line = outcome(databaseUri, name, given).message.match(/write (process\.env\..*)\. If/)[1];
      assert.equal(withEnv(given, () => databaseUri(new Function(`return ${line}`)())), `file:${meant}?vfs=litebucket`);
      assert.equal(withEnv({}, () => new Function(`return ${line}`)()), name);
    }
    isRefused({ databaseUri }, ['app.db'], /write "default"\. If/, { [variable]: '/' });
    // An old state or an overlay always means the name itself.
    for (const option of ['at', 'txid', 'base', 'overlay', 'overlay_create', 'OVERLAY']) goesOn({ [option]: (name) => databaseUri(name, { [option]: '1' }) }, ['a/b.db'], given);
  }
});

test('Both variables', () => { // the library takes the first one
  isRefused(OPENS, ['x.db'], /LITEBUCKET_PREFIX is set, .* write process\.env\.LITEBUCKET_PREFIX \?\? "x\.db"/, { LITEBUCKET_PREFIX: 'shop/primary', S3_PREFIX: 'uploads' });
});

test("The variable's own database", () => {
  for (const value of ['shop/app.db', 'shop//app.db', './shop/app.db', '/shop/./app.db/', ' shop/app.db\n']) goesOn(IN_AN_ADDRESS, ['shop/app.db'], { LITEBUCKET_PREFIX: value });
});

test('The errors lead to the same database', () => {
  const values = ['shop', 'shop/primary ', ' shop/primary\n', '/shop/primary', 'shop//app.db', ' ./shop/app.db', 'shop/app.db/', 'shop//app.db ', 'shop/\u00e4.db'];
  const names = ['tenants/acme', '//a/./b//', 'x.db', './x.db', 'data/app.db/', 'data//X.DB', '/srv/x.sqlite3', ' a.db', 'a.db ', 'shop/app.db', './shop/app.db', ' shop/app.db', 'shop/\u00e4.db'];
  const dots = (name) => name.trim().split('/').some((part) => part === '.' || part === '..');
  const before = (given, value) => { // what was opened up to v0.8.1
    const name = given.trim().replace(/^\/+|\/+$/g, '');
    const opened = value && /\.(db|sqlite3?)$/i.test(name) ? value.trim() : name;
    return opened.split('/').filter((part) => part !== '' && part !== '.').join('/');
  };
  for (const value of ['', ...values]) for (const name of [...values, ...names]) {
    const given = { LITEBUCKET_PREFIX: value }, steps = [];
    let now = name, answer;
    while ((answer = outcome(databaseUri, now, given)) instanceof Error && steps.length < 6) {
      steps.push(now);
      const line = answer.message.match(/write (process\.env\..*)\. If/), same = answer.message.match(/(?:it's|write) (".*")(?:, the same database\.|\. If)/);
      if (!line && !same && dots(name)) break; // as up to v0.8.1
      now = line ? withEnv(given, () => new Function(`return ${line[1]}`)()) : same ? JSON.parse(same[1]) : now.trim();
    }
    if (dots(name) && answer instanceof Error) {
      assert.doesNotMatch(answer.message, /same database/);
      continue;
    }
    assert.equal(typeof answer, 'string', JSON.stringify([value, name, steps]));
    assert.equal(before(answer.slice('file:'.length).split('?')[0], value), before(name, value), JSON.stringify([value, name, steps]));
  }
});

test('Local files stay local files', () => {
  const given = { LITEBUCKET_PREFIX: 'shop/primary' };
  goesOn({
    path: (file) => startReplicator({ dbs: [{ path: file, prefix: 'a' }] }),
    source: (file) => OverlaySession.create('/tmp/x.lbo', file),
    target: (file) => litebucket.pullToFile('a', file),
  }, ['app.db', 'data/app.db', '/srv/app/db.sqlite3', './x.db'], given);
});

// Each function gives the library exactly what it did up to v0.8.1: whoever runs an app that worked doesn't have to change a value.
// But not where something is deleted or replaced. A name with an empty part of its own can be the same text by chance.
test('Our own variables in every function', () => {
  const never = ['shredPrefix', 'gcBranches', 'branch, to', 'branch, to a copy', 'promoteBranch, onto', 'mergeBranch, into', 'setBranchTtl', 'AgentStateBrancher.setTtl'];
  const deletes = Object.fromEntries(never.map((what) => [what, EXACT[what]]));
  const { databaseUri: uri, parseDatabaseUrl: _, AgentStateBrancher: base, ...opens } = IN_AN_ADDRESS;
  const exact = Object.entries(EXACT).filter(([what]) => ![...never, 'OverlaySession.create'].includes(what));
  for (const variable of ['LITEBUCKET_PREFIX', 'S3_PREFIX']) {
    for (const value of ['a/b', 'a/b/', '/a/b', '//a/b//', 'a/b ', 'a/b\n', 'a//b', './a/b', 'x/a/b.db']) {
      const given = { [variable]: value };
      for (const [what, take] of exact) {
        const got = outcome(take, value, given);
        const found = typeof got === 'string' && (` ${got} `.includes(` ${value} `) || got.includes(JSON.stringify(value)));
        assert.ok(found, `${what}, ${JSON.stringify(given)}: ${got}`);
      }
      if (['a//b', './a/b'].includes(value)) { // as up to v0.8.1
        isRefused({ uri, ...opens }, [value], /it has a part that is empty/, given);
      } else {
        const place = value.trim().replace(/^\/+|\/+$/g, '');
        assert.equal(outcome(uri, value, given), `file:${place}?vfs=litebucket`);
        // SQLite has no bucket here, but it's asked.
        for (const [what, take] of Object.entries(opens)) assert.ok([value, `file:${place}?vfs=litebucket&pin_txid=1`].includes(outcome(take, value, given)), what);
      }
      // The base of a brancher has always worked with a slash too many. The places below it are put into an address, so it's taken off.
      if (!['./a/b', 'a/b\n'].includes(value)) assert.equal(outcome(base, value, given), value.split('/').filter(Boolean).join('/'));
      if (['a/b', 'x/a/b.db'].includes(value)) goesOn(deletes, [value], given);
      else isRefused(value === 'a/b ' ? { gc: EXACT.gcBranches } : deletes, [value], /^Invalid LiteBucket prefix/, given);
    }
  }
});

// Making such a brancher has never been an error. Each method checks the base where it uses it, so each of them is listed here.
test('Every method of a brancher whose base is a variable that no address takes', async () => {
  const methods = {
    fork: (s) => s.fork('one'),
    openBranch: (s) => s.openBranch(`${s.basePrefix}/sandboxes/one`),
    withSandbox: (s) => s.withSandbox('one', () => {}),
    reapExpired: (s) => s.reapExpired(),
    diff: (s) => s.diff('ok'),
    promote: (s) => s.promote('ok'),
    merge: (s) => s.merge('ok'),
    setTtl: (s) => s.setTtl(`${s.basePrefix}/sandboxes/one`),
  };
  const all = Object.keys(methods);
  assert.deepEqual(all.toSorted(), Object.getOwnPropertyNames(AgentStateBrancher.prototype).filter((name) => name !== 'constructor').sort(), 'a new method belongs into this list');
  const [opens, writes, allButDiff] = [['openBranch'], ['fork', 'withSandbox', 'promote', 'merge'], all.filter((name) => name !== 'diff')];
  const refused = {
    'x%': opens, 'x#1/': opens, 'x?': opens, '/x&y': opens, ' x': [...opens, 'reapExpired'], 'x/ltx': [...opens, ...writes], './x': allButDiff, 'x/../y': allButDiff, 'x\n': allButDiff, '/': all,
    'postgres://user:secret@host/x': allButDiff, '"litebucket://secret/x"': allButDiff,
  };
  // An async method runs up to the library at once, but its error comes later.
  const reached = async (take, base, variables) => {
    let answer;
    const said = outcome((name) => { answer = take(new AgentStateBrancher(name)); return answer; }, base, variables);
    return answer instanceof Promise ? answer.then(() => said, (error) => (error instanceof Reached ? said : error)) : said;
  };
  for (const [base, which] of Object.entries(refused)) for (const variable of OURS) for (const [method, take] of Object.entries(methods)) {
    const got = await reached(take, base, { [variable]: base }); const what = `${method}, ${variable}=${JSON.stringify(base)}: ${got}`;
    if (which.includes(method)) {
      assert.match(String(got.message), /^Invalid LiteBucket/, what);
      assert.doesNotMatch(got.message, /secret/);
    } else assert.ok(typeof got === 'string' && (got.includes(base.replace(/^\/+|\/+$/g, '')) || got.includes(JSON.stringify(base))), what);
    // Nobody else's base goes on, except for a space, which is a part of the name here.
    if (base !== ' x') assert.match(String((await reached(take, base)).message), /^Invalid LiteBucket/, what);
  }
});

test('A branch that stays after a promotion or a merge', async () => {
  const lines = await linesOf(async () => {
    library = () => '{"applied":true,"ok":true}';
    try {
      withEnv({ S3_PREFIX: '/left/b/' }, () => {
        for (let i = 0; i < 2; i++) for (const method of ['promote', 'merge']) assert.equal(agent()[method]('/left/b/', { shredAfter: true }).applied, true);
      });
    } finally {
      library = null;
    }
  });
  assert.equal(lines.length, 1);
  assert.match(lines[0], /^LiteBucket: a branch is still there after it was promoted or merged: Invalid LiteBucket prefix "\/left\/b\/": .* only said once\.$/);
});

test('A variable that the app takes away after its start', () => {
  const [url, base] = ['litebucket:///a/b/', '/a//b/'];
  let brancher;
  withEnv({ DATABASE_URL: url, S3_PREFIX: base }, () => {
    parseDatabaseUrl(url);
    brancher = new AgentStateBrancher(base);
    delete process.env.DATABASE_URL;
    delete process.env.S3_PREFIX;
    assert.equal(parseDatabaseUrl(url), 'file:a/b?vfs=litebucket');
    assert.throws(() => parseDatabaseUrl(`${url}/`), /^Error: Invalid LiteBucket/);
    assert.equal(outcome(() => brancher.fork('one'), ''), 'a/b a/b/sandboxes/one');
    // Not one after the other without end.
    for (let n = 0; n < 200; n++) { process.env.S3_PREFIX = `/${n}`; assert.equal(databaseUri(`/${n}`), `file:${n}?vfs=litebucket`); }
    assert.ok(litebucket.SEEN.size <= 100);
  });
});

/** Nobody listens there. The port of a server that has just ended is free again: our next server could get it, or a connection to it reaches itself. */
const CLOSED = 'http://127.0.0.1:1';

/** Runs with another server that answers as `answer` says. What it has heard is in `heard`. */
const withAnother = async (answer, run) => {
  const heard = [];
  const server = http.createServer(async (req, res) => {
    let body = '';
    for await (const part of req) body += part;
    heard.push({ url: req.url, headers: req.headers, body });
    answer(req, res);
  });
  await new Promise((ready) => { server.listen(0, '127.0.0.1', ready); });
  try {
    return await run(`http://127.0.0.1:${server.address().port}`, heard);
  } finally {
    server.closeAllConnections();
    await new Promise((closed) => { server.close(closed); });
  }
};

test('A cookie between two versions', async () => {
  // v0.8.1 and older signed the text that the app gave, and compared it exactly.
  const signed = (prefix, txid) => `_lb_txid=${encodeURIComponent(`${prefix}:${txid}`)}.${crypto.createHmac('sha256', 's').update(`lb-ryw:${prefix}:${txid}`).digest('hex').slice(0, 32)}`;
  for (const [kind, make] of Object.entries(makers)) {
    for (const [prefix, cookie, found] of [['/a/b', '/a/b', true], ['/a/b', 'a/b', true], ['a/b', 'a//b/', true], ['a/b', 'a/c', false], [undefined, '/a/b', true]]) {
      assert.deepEqual(await asking(() => make({ prefix })('GET', { headers: { cookie: signed(cookie, 5) } })), [200, new Set(found ? ['a/b'] : [])], `${kind}, ${prefix}, ${cookie}`);
    }
  }
  let txid = 0;
  library = () => ++txid;
  try {
    await withAnother((req, res) => {
      if (req.url === '/_litebucket/notify') res.writeHead(307, { location: '/elsewhere' });
      else res.setHeader('x-litebucket-txid', '70');
      res.end();
    }, async (other, heard) => {
      for (const owner of [null, other]) {
        const options = { forwardSecret: 's', prefix: '/a/b/', ownerResolver: () => owner, standbyPeers: [other] };
        const answer = await createFetchWriteForwarding(async () => new Response('app'), options)(new Request('http://x/', { method: 'POST' }));
        const said = [answer.headers.get('set-cookie')];
        const res = { setHeader(name, value) { if (name === 'set-cookie') said.push(value); }, end() {} };
        const req = Object.assign(Readable.from([]), { method: 'POST', url: '/', headers: {} });
        await createWriteForwardingMiddleware(options)(req, res, () => res.end());
        const at = owner ? [70, 70] : [2, 4];
        assert.deepEqual(said.map((cookie, i) => cookie?.startsWith(signed('/a/b/', at[i]))), [true, true], said.join());
      }
      // A notice to the standby follows no redirect. Nobody waits for it.
      for (let i = 0; i < 100 && !heard.some(({ url }) => url === '/_litebucket/notify'); i++) await new Promise((soon) => { setTimeout(soon, 20); });
      await new Promise((soon) => { setTimeout(soon, 100); });
      assert.deepEqual(heard.map(({ url }) => url).sort(), ['/', '/', '/_litebucket/notify']);
    });
  } finally {
    library = null;
  }
});

test("A name that is nearly the variable's", () => {
  const { 'startReplicator, prefix_root': root, parseDatabaseUrl: url, ...names } = { ...EXACT, ...IN_AN_ADDRESS };
  const refused = /^Invalid LiteBucket prefix/;
  for (const given of [{ LITEBUCKET_PREFIX: 'a/b' }, { S3_PREFIX: 'a/b/' }, { DATABASE_URL: 'a/b' }]) {
    isRefused(names, ['/a/b', 'a/b//', 'a//b', 'A/B/', 'a/b\n', 'a/b/\n', 'a/b\t', 'a/b/c/'], refused, given);
    isRefused(OPENS, ['a/b ', ' a/b'], refused, given);
  }
  isRefused(names, ['a/b/'], refused, { LITEBUCKET_PREFIX: 'a/b' });
  // An empty variable is no name.
  isRefused({ databaseUri, branch: EXACT.branch, shredPrefix: EXACT.shredPrefix }, [''], /it's empty/, { LITEBUCKET_PREFIX: '', DATABASE_URL: '' });
  isRefused(names, [' '], /it's empty/, { LITEBUCKET_PREFIX: ' ' });
});

test('An address of something else', () => {
  // An app with one of these has always stopped. A password in it doesn't belong in a log.
  for (const value of ['postgres://user:secret@host:5432/shop', 'sqlite:///secret/app.db', 'mysql2://root:secret@127.0.0.1/shop', '"litebucket://secret/production"', 'Litebucket://secret/x', 's3://bucket/secret']) {
    for (const variable of ['DATABASE_URL', 'LITEBUCKET_PREFIX', 'S3_PREFIX', 'ANOTHER']) {
      for (const [what, take] of Object.entries({ ...OPENS, parseDatabaseUrl: databaseUri })) {
        const { message } = outcome(take, value, { [variable]: value });
        assert.match(message, /it's an address, and not the name of a database/, what);
        assert.doesNotMatch(message, /secret/);
      }
    }
  }
  delete process.env.ANOTHER;
});

test('What an error shows', () => {
  // The name in an address of ours, but never a password.
  for (const name of ['litebucket://a/b', 'litebucket://a//b/?sync=strict']) assert.match(outcome(litebucket.effectiveTxid, name).message, /The name in it is "a\/b"\./);
  for (const name of ['postgres:/user:secret@host/db/', 'user:secret@host/db//x', 'litebucket://user:secret@host/x//y', 'a//user:se:cr@secret@host', 'a/x:secret@y/../b', 'postgres://user:secret@host/db\n']) {
    const middleware = (prefix) => createWriteForwardingMiddleware({ prefix }); // it leaves out a slash too many
    for (const take of [litebucket.effectiveTxid, litebucket.shredPrefix, databaseUri, ...(/^postgres:\/\/|\.\./.test(name) ? [middleware] : [])]) {
      const { message } = outcome(take, name);
      assert.match(message, /^Invalid LiteBucket/, name);
      assert.doesNotMatch(message, /secret/);
    }
  }
  assert.match(outcome(databaseUri, 'user@example.com/').message, /"user@example.com\/"/);
  assert.throws(() => parseDatabaseUrl(`litebucket://x?prefix=user:secret@h/${'a'.repeat(1_000_000)}`), (e) => e.message.length < 2_000 && !/secret/.test(e.message));
});

test('A name behind the question mark of our own variable', () => {
  const url = 'litebucket://x?prefix=other/primary&sync=strict';
  withEnv({ DATABASE_URL: url }, () => {
    assert.equal(parseDatabaseUrl(url), 'file:x?vfs=litebucket&prefix=other%2Fprimary&sync=strict');
    assert.throws(() => parseDatabaseUrl(`${url}&txid=1`), /can't stand behind the \?/);
  });
  // An option isn't a part of the variable.
  withEnv({ S3_PREFIX: 'shop' }, () => assert.throws(() => databaseUri('shop', { prefix: 'other' }), /can't stand behind the \?/));
});

test('Our own variables as an address', () => {
  for (const url of ['litebucket://a/b', 'litebucket:///a/b/', ' litebucket://a/b\n', 'litebucket://a/b ']) {
    withEnv({ DATABASE_URL: url }, () => assert.equal(parseDatabaseUrl(process.env.DATABASE_URL), 'file:a/b?vfs=litebucket', url));
  }
  withEnv({ DATABASE_URL: ' litebucket:///a/b/?sync=strict\n' }, () => assert.equal(parseDatabaseUrl(process.env.DATABASE_URL), 'file:a/b?vfs=litebucket&sync=strict'));
  // Only the whole value, and nothing that is put together from it.
  for (const [variable, scheme, take] of [['DATABASE_URL', 'litebucket://', parseDatabaseUrl], ['LITEBUCKET_PREFIX', '', databaseUri], ['S3_PREFIX', '', databaseUri]]) {
    withEnv({ [variable]: `${scheme}/x/a/b\n` }, () => {
      for (const given of ['a/b\n', '/x/a/b\n/c', '/x/a/b/']) assert.throws(() => take(scheme + given), /^Error: Invalid LiteBucket/, given);
    });
    // The library takes this address for the other variable's database, and always has.
    withEnv({ [variable]: `${scheme}x/app.db`, [variable === 'LITEBUCKET_PREFIX' ? 'S3_PREFIX' : 'LITEBUCKET_PREFIX']: 'shop' }, () => {
      assert.equal(take(process.env[variable]), 'file:x/app.db?vfs=litebucket');
      assert.throws(() => take(`${scheme}y/app.db`), /^Error: Invalid LiteBucket/);
    });
  }
  process.env.SOME_PREFIX = 'a/b\n';
  assert.throws(() => databaseUri(process.env.SOME_PREFIX), /take that off where you read it, with \.trim\(\)/);
  delete process.env.SOME_PREFIX;
});

test('A folder for customers with a dot says so once', async () => {
  // The library has always refused such a folder, but the other databases have a backup.
  const names = ['./dot', 'dot/.', 'dot/../b']; // no other test may have said it before
  const lines = await linesOf(async () => {
    for (const name of [...names, 'a/b', '/a//', ...names]) outcome(EXACT['startReplicator, prefix_root'], name);
    outcome((name) => startReplicator({ dbs: [], prefix_root: name }), '../dot');
  });
  assert.deepEqual(lines, names.map((name) => `LiteBucket: no customer in tenants_dir is backed up, because prefix_root "${name}" has a part that is \`.\` or \`..\`. Write it without that.`));
});

test('A file with a line break at its end', () => {
  const file = path.join(fs.mkdtempSync(path.join(os.tmpdir(), 'lb-')), 'secret');
  for (const [read, secret] of [[parseDatabaseUrl, 'litebucket://a/b\n'], [databaseUri, 'a/b\n']]) {
    fs.writeFileSync(file, secret);
    assert.throws(() => read(fs.readFileSync(file, 'utf8')), /where you read it, with \.trim\(\)/);
    assert.equal(read(fs.readFileSync(file, 'utf8').trim()), 'file:a/b?vfs=litebucket');
  }
});

test('A very long name makes no very long error', () => {
  const x = 'x'.repeat(60_000);
  for (const name of [`a//${x}`, `a/ltx/${x}`, `${x}.db`, `${x} `, `${x}?`]) {
    const { message } = outcome(databaseUri, name, { S3_PREFIX: 'uploads' });
    assert.match(message, /characters\)/);
    assert.ok(message.length < 3_000, message.length);
  }
  // Every name that can be in a bucket is there as a whole.
  assert.ok(outcome(databaseUri, `${'x'.repeat(1_000)}/`).message.includes(`it's "${'x'.repeat(1_000)}", the same`));
});

test('The error names the same database', () => {
  for (const name of ['./a/b', 'a/./b']) assert.doesNotMatch(outcome(databaseUri, name).message, /same database/); // there has never been one
  for (const name of ['/a/b', 'a/b/', 'a//b', '//a/b//']) {
    assert.equal(outcome(databaseUri, name).message.match(/it's "(.*)", the same database/)[1], 'a/b');
  }
});

test('No name behind the question mark', () => {
  for (const [name, meant] of [['a/b', 'a/b'], ['my shop', 'my+shop'], ['a%2Fb+c', 'a/b+c']]) { // the library leaves a + as it is
    assert.throws(() => parseDatabaseUrl(`litebucket://x?sync=strict&prefix=${name}`), (e) => e.message.includes(`Write litebucket://${meant}, and the other`));
  }
  assert.throws(() => databaseUri('x', { prefix: 'a/b' }), /Write litebucket:\/\/a\/b, and the other options behind a \?$/);
});

const REFUSED_NAMES = ['a/../secret', 'b/../secret', 'a\nsecret', 'a\\secret'];
const makers = {
  http: (options, asItIs) => {
    const middleware = createWriteForwardingMiddleware(asItIs ? options : { forwardSecret: 's', ...options });
    return async (method, more = {}) => {
      const [res, app] = [{ headers: {}, setHeader() {}, end(body) { this.body = body; } }, []];
      const req = Object.assign(Readable.from(more.body ? [Buffer.from(more.body)] : []), { method, url: more.url ?? '/', headers: more.headers ?? {}, ...more.req });
      await middleware(req, res, () => app.push(200));
      return app[0] ?? res.statusCode;
    };
  },
  fetch: (options, asItIs) => {
    const handler = createFetchWriteForwarding(async () => new Response('app'), asItIs ? options : { forwardSecret: 's', ...options });
    return async (method, more = {}) => (await handler(new Request(`http://x${more.url ?? '/'}`, { method, headers: more.headers, body: more.body }))).status;
  },
};
// The library answers, instead of throwing: which names is it asked for?
const asking = async (run) => {
  const names = new Set();
  library = (_, args) => { names.add(args[0]); return 0; };
  try {
    return [await run(), names];
  } finally {
    library = null;
  }
};

test('The middleware', async () => {
  for (const [kind, make] of Object.entries(makers)) {
    // Nothing is opened with this name, only the owner is looked up. The app may have built its address by hand, with a slash too many.
    for (const [given, meant] of [['a/b', 'a/b'], ['a/b/', 'a/b'], ['/a//b', 'a/b'], ['./a/b', 'a/b'], ['tenants/', 'tenants'], ['', null], [null, null], [undefined, null]]) {
      for (const prefix of [given, () => given]) {
        assert.deepEqual(await asking(() => make({ prefix })('POST')), [200, new Set([meant])], `${kind}, ${given}`);
      }
    }
    // A fixed one that is refused stops at the start.
    for (const prefix of ['a/../b', 'a\nb', 'a\\b', 7]) assert.throws(() => make({ prefix }), /^Error: Invalid LiteBucket/);
    // Another server, also one of an older version, says that it has committed.
    for (const [name, asked] of [['app/production', ['app/production']], ['/app/production/', ['app/production']], ['a/../b', []]]) {
      const now = Math.floor(Date.now() / 1000);
      const sign = `${now}.${crypto.createHmac('sha256', 's').update(`lb-notify:${name}:5:${now}`).digest('hex')}`;
      const more = { url: '/_litebucket/notify', body: JSON.stringify({ prefix: name, txid: 5 }), headers: { 'x-litebucket-notify-sig': sign } };
      assert.deepEqual(await asking(() => make({})('POST', more)), [200, new Set(asked)], `${kind}, ${name}`);
    }
  }
});

test('The path of a request that is forwarded', () => withAnother((req, res) => { res.statusCode = 201; res.end(); }, async (other, heard) => {
  const options = { ownerResolver: () => other };
  const ask = async (kind, url) => { heard.length = 0; return [await makers[kind](options)('POST', { url }), ...heard.map((one) => one.url)]; };
  for (const kind of Object.keys(makers)) {
    for (const url of ['/', '/a', '/a//b', '/a:b', '/@a', '/a?b=//c']) assert.deepEqual(await ask(kind, url), [201, url], kind);
    assert.deepEqual(await ask(kind, '//a'), [400]);
  }
  for (const url of ['', 'a', '*', '/\\a', 'a://b/c', '/a\nb', '/a\0b', '/a\x7fb']) {
    assert.deepEqual(await ask('http', url), [400], url);
    assert.equal(await makers.http({ ownerResolver: () => null })('POST', { url }), 200); // it isn't forwarded, so that's up to the app
  }
  const forward = createFetchWriteForwarding(() => assert.fail(), { forwardSecret: 's', ...options });
  assert.equal((await forward({ method: 'POST', url: 'a:b', headers: new Headers() })).status, 400);
}));

test('The whole body reaches whoever does the write', (t) => withAnother((req, res) => { res.statusCode = 201; res.end(); }, async (other, heard) => {
  const long = 'x'.repeat(300_000);
  const closed = CLOSED;
  // The app reads the body itself, with a body parser behind us. It could do that only if nobody was there and we had not touched it.
  const read = async (stream) => { let text = ''; for await (const part of stream) text += part; return text; };
  const ways = {
    http: (owner, before) => {
      const middleware = createWriteForwardingMiddleware({ forwardSecret: 's', ownerResolver: () => owner });
      return http.createServer(async (req, res) => { const made = before?.(req); req.body = made?.then ? await made : undefined; middleware(req, res, async () => res.end(`here: ${req.body ?? await read(req)}`)); });
    },
    fetch: (owner, before) => {
      const handler = createFetchWriteForwarding(async (request) => new Response(`here: ${request.parsed ?? await request.text()}`), { forwardSecret: 's', ownerResolver: () => owner });
      return http.createServer(async (req, res) => {
        const request = new Request(`http://x${req.url}`, { method: req.method, headers: req.headers, body: Readable.toWeb(req), duplex: 'half' });
        request.parsed = before && await request.text();
        const answer = await handler(request);
        res.writeHead(answer.status).end(await answer.text());
      });
    },
  };
  const start = async (server) => {
    await new Promise((ready) => { server.listen(0, '127.0.0.1', ready); });
    t.after(() => { server.closeAllConnections(); server.close(); }); // also after an error, or the file doesn't end
  };
  const ask = async (server, body, method = 'POST') => {
    await start(server);
    heard.length = 0;
    const answer = await fetch(`http://127.0.0.1:${server.address().port}/`, { method, body, duplex: 'half' });
    const got = [answer.status, await answer.text(), ...heard.map((one) => one.body)];
    server.closeAllConnections();
    await new Promise((done) => { server.close(done); });
    return got;
  };
  for (const [kind, way] of Object.entries(ways)) {
    for (const body of ['', 'name=ada', long]) {
      assert.deepEqual(await ask(way(other), body || undefined), [201, '', body], kind);
      assert.equal(heard[0].headers['content-length'], String(body.length), kind);
      assert.deepEqual(await ask(way(closed), body || undefined), [200, `here: ${body}`], kind);
    }
    // Without a length. Node doesn't say by itself that a DELETE has a body, so we count.
    for (const method of ['POST', 'PUT', 'PATCH', 'DELETE']) {
      for (const pieces of [['a', 'b', long], []]) {
        assert.deepEqual(await ask(way(other), Readable.toWeb(Readable.from(pieces)), method), [201, '', pieces.join('')], `${kind}, ${method}`);
        assert.deepEqual([Number(heard[0].headers['content-length'] ?? 0), heard[0].headers['transfer-encoding']], [pieces.join('').length, undefined], `${kind}, ${method}`);
      }
      assert.deepEqual(await ask(way(other), 'name=ada', method), [201, '', 'name=ada'], `${kind}, ${method}`);
    }
    // Somebody has read it before us. An error, and not an empty write.
    const [status, text, ...sent] = await ask(way(other, read), 'name=ada');
    assert.deepEqual([status, sent, /its body was read before/.test(text)], [500, [], true], kind);
    // If nobody is there, the app here still has what `express.json()` has read.
    assert.deepEqual(await ask(way(closed, read), 'name=ada'), [200, 'here: name=ada'], kind);
  }
  const empty = new Request('http://x/', { method: 'POST', headers: { 'content-length': '8' } });
  assert.equal((await createFetchWriteForwarding(() => assert.fail(), { forwardSecret: 's', ownerResolver: () => other })(empty)).status, 500);
  assert.equal(heard.length, 0);
  // Somebody has built a new one, with the old length.
  for (const body of ['name=ada&more=1', 'n=a']) {
    const old = new Request('http://x/', { method: 'POST', headers: { 'content-length': '8' }, body: 'name=ada' });
    heard.length = 0;
    const answer = await createFetchWriteForwarding(() => assert.fail(), { forwardSecret: 's', ownerResolver: () => other })(new Request(old, { body }));
    assert.deepEqual([answer.status, heard[0].body], [201, body]);
  }
  // What stands in front of us in Express: it reads along, has read it, or only prepares a place for it. Pieces end inside a character.
  const umlauts = Buffer.from('name=Grüße');
  const inFront = {
    'rawBody += c': [(req) => { req.rawBody = ''; req.on('data', (c) => { req.rawBody += c; }); }, 201],
    'the same after setEncoding': [(req) => { req.setEncoding('utf8'); req.rawBody = ''; req.on('data', (c) => { req.rawBody += c; }); }, 201],
    'setEncoding that loses something': [(req) => { req.setEncoding('ascii'); req.on('data', () => {}); }, 500],
    'an empty rawBody': [(req) => { req.rawBody = ''; }, 201],
    'pause': [(req) => { req.pause(); }, 201],
    'reads it too, and does not wait': [(req) => { (async () => { for await (const part of req) void part; })().catch(() => {}); }], // depends on who is first
    'has kept a Buffer': [async (req) => { const parts = []; for await (const part of req) parts.push(part); req.rawBody = Buffer.concat(parts); }, 201],
    'has kept a text': [async (req) => { req.rawBody = ''; for await (const part of req) req.rawBody += part; }, 500],
    'has kept something else': [async (req) => { for await (const part of req) req.rawBody = part; }, 500],
  };
  for (const [name, [before, status]] of Object.entries(inFront)) {
    for (const length of [umlauts.length, undefined]) {
      if (name === 'has kept something else' && !length) continue; // nobody can know that
      const server = ways.http(other, before);
      await start(server);
      heard.length = 0;
      const got = await new Promise((done, fail) => {
        const request = http.request({ port: server.address().port, host: '127.0.0.1', method: 'DELETE', headers: length ? { 'content-length': length } : { 'transfer-encoding': 'chunked' } }, (res) => { res.resume(); done(res.statusCode); });
        request.on('error', fail);
        request.write(umlauts.subarray(0, 8));
        setTimeout(() => request.end(umlauts.subarray(8)), 20);
      });
      const expected = status ?? (got === 500 ? 500 : 201);
      assert.deepEqual([got, ...heard.map((one) => one.body)], [expected, ...(expected === 201 ? ['name=Grüße'] : [])], `${name}, length: ${length}`);
      server.closeAllConnections();
      server.close();
    }
  }
  // Nobody is there: the app here gets all of it, although somebody has begun to read it. Or an error, if they have taken a part meanwhile.
  assert.deepEqual(await ask(ways.http(closed, inFront['rawBody += c'][0]), 'name=ada'), [200, 'here: name=ada']);
  const forward = createWriteForwardingMiddleware({ forwardSecret: 's', ownerResolver: () => closed });
  const waits = http.createServer((req, res) => { inFront['rawBody += c'][0](req); forward(req, res, () => req.on('end', () => res.end(req.rawBody))); });
  assert.deepEqual(await ask(waits, 'name=ada'), [200, 'name=ada']);
  assert.deepEqual(await ask(ways.http(closed, inFront['reads it too, and does not wait'][0]), 'name=ada').then(([status]) => status), 500);
  // Somebody pipes it into something that nobody reads. That mustn't hold us up.
  assert.deepEqual(await ask(ways.http(other, (req) => { req.pipe(new PassThrough()); }), long), [201, '', long]);
  // The client goes away in the middle.
  const server = ways.http(other);
  await start(server);
  heard.length = 0;
  const request = http.request({ port: server.address().port, host: '127.0.0.1', method: 'POST', headers: { 'content-length': 8 } });
  request.on('error', () => {});
  request.write('name');
  await new Promise((later) => { setTimeout(later, 50); });
  request.destroy();
  await new Promise((later) => { setTimeout(later, 50); });
  assert.deepEqual([heard, await new Promise((done) => { server.getConnections((_, n) => done(n)); })], [[], 0]);
  server.close();
}));

test('The app reads the body itself, and somebody in front of us reads along', async (t) => {
  // They get it piece by piece, whether we are ready or not. An empty write that says 200 is the one thing that must not come out of that.
  const along = (req) => req.on('data', () => {});
  const inFront = {
    'before us': (req, go) => { along(req); go(); },
    'after us': (req, go) => { go(); along(req); },
    'and has paused it': (req, go) => { along(req); req.pause(); go(); },
    'a pipe': (req, go) => { req.pipe(new PassThrough().resume()); go(); },
    'nobody': (req, go) => go(),
  };
  const reads = {
    'for await': async (req) => { let text = ''; for await (const part of req) text += part; return text; },
    data: (req) => new Promise((done, fail) => { let text = ''; req.on('data', (part) => { text += part; }).on('end', () => done(text)).on('error', fail); }),
  };
  const now = Math.floor(Date.now() / 1000);
  const forwarded = `x-litebucket-forwarded: ${now}.${crypto.createHmac('sha256', 's').update(`lb-fwd:${now}`).digest('hex')}\r\n`;
  const writes = { 'this server': [() => null, ''], 'this server, for another one': [() => CLOSED, forwarded], 'the other one is gone': [() => CLOSED, ''] };
  for (const [who, [ownerResolver, header]] of Object.entries(writes)) {
    for (const [front, begin] of Object.entries(inFront)) {
      for (const [how, read] of Object.entries(reads)) {
        if (front === 'and has paused it' && how === 'data') continue; // it stays paused, also without us
        const middleware = createWriteForwardingMiddleware({ forwardSecret: 's', ownerResolver });
        const server = http.createServer((req, res) => begin(req, () => middleware(req, res, async () => res.end(`here: ${await read(req)}`))));
        await new Promise((ready) => { server.listen(0, '127.0.0.1', ready); });
        t.after(() => { server.closeAllConnections(); server.close(); });
        for (const together of [true, false]) {
          const answer = await new Promise((done, fail) => {
            let text = '';
            const socket = net.connect(server.address().port, '127.0.0.1', () => {
              const head = `POST / HTTP/1.1\r\nhost: x\r\nconnection: close\r\ncontent-length: 8\r\n${header}\r\n`;
              socket.write(together ? `${head}name=ada` : head);
              if (!together) setTimeout(() => socket.write('name=ada'), 20);
            });
            socket.on('data', (part) => { text += part; }).on('error', fail).on('close', () => done(text));
          });
          const what = `${who} writes, ${front}, ${how}, ${together ? 'in one piece' : 'later'}`;
          // Nobody can hold it back for the app while we look for the other server.
          const isError = who === 'the other one is gone' && front === 'after us' && together;
          assert.match(answer, isError ? /^HTTP\/1\.1 500 [^]*its body was read before/ : /^HTTP\/1\.1 200 [^]*here: name=ada/, what);
        }
      }
    }
  }
});

test('The client is slower than the other server waits', async (t) => {
  // It closes a connection on which nothing comes. Nothing has been asked there, so a new one is safe.
  const heard = [];
  let connections = 0;
  const other = http.createServer(async (req, res) => {
    let body = '';
    for await (const part of req) body += part;
    heard.push(body);
    res.end('there');
  });
  other.on('connection', (socket) => { if (++connections === 1) setTimeout(() => socket.destroy(), 50); });
  await new Promise((ready) => { other.listen(0, '127.0.0.1', ready); });
  const middleware = createWriteForwardingMiddleware({ forwardSecret: 's', ownerResolver: () => `http://127.0.0.1:${other.address().port}` });
  const server = http.createServer((req, res) => middleware(req, res, () => res.end('here')));
  await new Promise((ready) => { server.listen(0, '127.0.0.1', ready); });
  t.after(() => { server.closeAllConnections(); server.close(); });
  const ask = (meanwhile) => new Promise((done, fail) => {
    const request = http.request({ port: server.address().port, host: '127.0.0.1', method: 'POST', headers: { 'content-length': 8 } }, async (res) => {
      let text = '';
      for await (const part of res) text += part;
      done([res.statusCode, text.slice(0, 5)]);
    });
    request.on('error', fail);
    request.write('name');
    setTimeout(() => { meanwhile?.(); request.end('=ada'); }, 200);
  });
  assert.deepEqual([await ask(), heard, connections], [[200, 'there'], ['name=ada'], 2]);
  // Nobody is there any more. We have read the body, so the app here can't do it, but it surely hasn't been done.
  connections = 0;
  assert.deepEqual([await ask(() => other.close()), heard.length], [[503, 'The s'], 1]);
});

test('A write is done once', () => withAnother((req, res) => {
  if (req.url === '/no-answer') return;
  if (req.url === '/half-an-answer') {
    res.writeHead(200, { 'content-length': 10 });
    res.write('half', () => req.socket.destroy());
  } else if (req.url === '/gone') req.socket.destroy();
  else res.writeHead(Number(req.url.slice(1))).end();
}, async (other, heard) => {
  // Nobody is there any more. It can't have been done, so it's done here.
  const closed = CLOSED;
  for (const [kind, make] of Object.entries(makers)) {
    const ask = (owner, url) => make({ ownerResolver: () => owner, timeoutMs: 300 })('POST', { url });
    for (const [url, status] of [['/no-answer', 504], ['/half-an-answer', 502], ['/gone', 502], ['/500', 500], ['/502', 502], ['/503', 503]]) {
      heard.length = 0;
      assert.deepEqual([await ask(other, url), heard.length], [status, 1], `${kind}, ${url}`);
    }
    assert.equal(await ask(closed, '/500'), 200, kind);
  }
}));

test('The time runs while the other server takes no more of the body, and not while the client sends none', async (t) => {
  const open = [];
  const deaf = net.createServer({ pauseOnConnect: true }, (socket) => open.push(socket.on('error', () => {})));
  await new Promise((ready) => { deaf.listen(0, '127.0.0.1', ready); });
  const middleware = (address) => createWriteForwardingMiddleware({ forwardSecret: 's', timeoutMs: 300, ownerResolver: () => address });
  const ask = async (address, body) => {
    const server = http.createServer((req, res) => middleware(address)(req, res, () => res.end('here')));
    await new Promise((ready) => { server.listen(0, '127.0.0.1', ready); });
    t.after(() => { server.closeAllConnections(); server.close(); });
    const answer = await fetch(`http://127.0.0.1:${server.address().port}/`, { method: 'POST', body, duplex: 'half' });
    return [answer.status, await answer.text()];
  };
  const part = 'x'.repeat(1_000_000);
  try {
    // It takes nothing, and there is more than fits on the way. The limit for that is 12 seconds here, so a tenth is enough.
    const later = globalThis.setTimeout;
    const only = (from, to, part) => t.mock.method(globalThis, 'setTimeout', (run, ms, ...more) => later(run, ms > from && ms < to ? ms / part : ms, ...more));
    const hurries = only(12_000, 13_000, 10);
    const asked = Date.now();
    const [status, text] = await ask(`http://127.0.0.1:${deaf.address().port}`, Buffer.alloc(40_000_000));
    assert.deepEqual([status, /may have been done or not/.test(text)], [504, true]);
    assert.ok(Date.now() - asked < 8000, `not only once the time for the whole body is over: ${Date.now() - asked} ms`);
    hurries.mock.restore();
    // It takes a piece now and then, for longer than the limit in all.
    const slow = http.createServer((req, res) => {
      let length = 0;
      req.on('error', () => {}); // the other side may give up
      req.on('data', (piece) => { length += piece.length; req.pause(); setTimeout(() => req.resume(), 10); });
      req.on('end', () => res.end(String(length)));
    });
    await new Promise((ready) => { slow.listen(0, '127.0.0.1', ready); });
    t.after(() => { slow.closeAllConnections(); slow.close(); });
    const started = Date.now();
    assert.deepEqual(await ask(`http://127.0.0.1:${slow.address().port}`, Buffer.alloc(9_000_000)), [200, '9000000']);
    assert.ok(Date.now() - started > 1000, 'or it says nothing about the limit');
    // But not without end: a hundredth of the time in all, which is 69 seconds.
    const sooner = only(60_000, 80_000, 100);
    assert.equal((await ask(`http://127.0.0.1:${slow.address().port}`, Buffer.alloc(9_000_000)))[0], 504);
    sooner.mock.restore();
    // It refuses a large body before it has read it.
    const refuses = http.createServer((req, res) => { res.statusCode = 413; res.end('too large'); });
    await new Promise((ready) => { refuses.listen(0, '127.0.0.1', ready); });
    t.after(() => { refuses.closeAllConnections(); refuses.close(); });
    const large = Buffer.alloc(9_000_000);
    const answers = await Promise.all(Array.from({ length: 16 }, () => ask(`http://127.0.0.1:${refuses.address().port}`, large))); // rarely lost if it's only one
    assert.deepEqual(new Set(answers.map(String)), new Set(['413,too large']));
    await withAnother((req, res) => res.end('there'), async (other, heard) => {
      const slowly = Readable.from((async function* () { for (const one of ['a', 'b', part, 'c']) { yield Buffer.from(one); await new Promise((later) => { setTimeout(later, 500); }); } })());
      assert.deepEqual(await ask(other, Readable.toWeb(slowly)), [200, 'there']);
      assert.equal(heard[0].body, `ab${part}c`);
    });
    // It has everything, which may still be on the way, and gives no answer: 128 KB are one second more.
    await withAnother(() => {}, async (other) => {
      const asked = Date.now();
      assert.equal((await ask(other, Buffer.alloc(128 * 1024)))[0], 504);
      assert.ok(Date.now() - asked > 1200 && Date.now() - asked < 10_000, `after ${Date.now() - asked} ms`);
    });
  } finally {
    open.forEach((socket) => socket.destroy());
    deaf.close();
  }
});

test("The other server's answer goes to the client as it is", async () => {
  const [heard, cookies] = [[], ['a=1; Path=/', 'b=2; Path=/']];
  const other = http.createServer((req, res) => {
    heard.push(`${req.method} ${req.url}`);
    const [, status, packed] = req.url.split('/');
    res.writeHead(Number(status), { location: '/elsewhere', 'keep-alive': 'timeout=77', 'set-cookie': cookies, ...(packed && { 'content-encoding': 'gzip' }) });
    res.end(['204', '205', '304'].includes(status) ? undefined : packed ? gzipSync('ok') : 'ok');
  });
  const start = (server) => new Promise((ready) => { server.listen(0, '127.0.0.1', () => ready(server.unref().address().port)); });
  const port = await start(other);
  const options = { forwardSecret: 's', ownerResolver: () => `http://127.0.0.1:${port}` };
  const middleware = createWriteForwardingMiddleware(options);
  const front = http.createServer((req, res) => middleware(req, res, () => res.end('done here')));
  const mine = await start(front);
  const handler = createFetchWriteForwarding(async () => new Response('done here'), options);
  const kinds = {
    http: (path) => new Promise((done, fail) => {
      http.request({ host: '127.0.0.1', port: mine, path, method: 'POST' }, async (res) => {
        const parts = [];
        for await (const part of res) parts.push(part);
        done([res.statusCode, res.headers['set-cookie'], res.headers.location, res.headers['content-encoding'], Buffer.concat(parts), res.headers['keep-alive']]);
      }).on('error', fail).end();
    }),
    fetch: async (path) => {
      const res = await handler(new Request(`http://x${path}`, { method: 'POST' }));
      return [res.status, res.headers.getSetCookie(), res.headers.get('location'), res.headers.get('content-encoding') ?? undefined, Buffer.from(await res.arrayBuffer()), res.headers.get('keep-alive')];
    },
  };
  for (const [kind, ask] of Object.entries(kinds)) {
    for (const status of [200, 201, 204, 205, 300, 301, 302, 303, 304, 307, 308]) {
      for (const packed of ['', '/packed']) {
        heard.length = 0;
        const empty = [204, 205, 304].includes(status);
        const [got, set, location, encoding, body, betweenThem] = await ask(`/${status}${packed}`);
        assert.deepEqual([got, set, location, heard], [status, cookies, '/elsewhere', [`POST /${status}${packed}`]], kind);
        assert.deepEqual([encoding, String(packed && body.length ? gunzipSync(body) : body)], [packed ? 'gzip' : undefined, empty ? '' : 'ok'], kind);
        assert.doesNotMatch(String(betweenThem), /77/);
      }
    }
  }
  for (const server of [front, other]) server.closeAllConnections();
});

test("A client's own headers of ours stay here", () => withAnother((req, res) => { res.statusCode = 201; res.end(); }, async (other, heard) => {
  const headers = { 'x-litebucket-peer': 'http://a', 'x-litebucket-forwarded': '1', 'x-litebucket-new': '1', 'x-app': '1', te: 'trailers' };
  for (const make of Object.values(makers)) assert.equal(await make({ ownerResolver: () => other })('POST', { headers }), 201);
  assert.equal(heard.length, 2);
  for (const one of heard) assert.deepEqual([Object.keys(one.headers).filter((name) => /^(x-|te$)/.test(name)), one.headers['x-litebucket-forwarded'] === '1'], [['x-app', 'x-litebucket-forwarded'], false]);
}));

test("The middleware's prefix can change", async () => {
  // v0.8.1 and older looked at it with each request.
  for (const [kind, make] of Object.entries(makers)) {
    const options = { prefix: 'a/one' };
    const send = make(options, true);
    assert.deepEqual(await asking(() => send('POST')), [200, new Set(['a/one'])], kind);
    options.prefix = 'a/two';
    assert.deepEqual(await asking(() => send('POST')), [200, new Set(['a/two'])], kind);
    options.prefix = () => '/a/three';
    assert.deepEqual(await asking(() => send('POST')), [200, new Set(['a/three'])], kind);
    // A getter may only know the customer during a request.
    let customer;
    const later = make({ get prefix() { return `customers/${customer.name}`; } }, true);
    customer = { name: 'acme' };
    assert.deepEqual(await asking(() => later('POST')), [200, new Set(['customers/acme'])], kind);
  }
});

test('The middleware with an owner from the app', async () => {
  // The app looks for what it has written itself, also if our functions leave that out.
  const names = [['a/b', ['a/b']], ['/a/b', ['a/b']], ['a//b/', ['a/b']], [' a', [' a']], ['/', []], ['a/../b', []], ['a\nb', []], [7, []], [null, []], ['', []]];
  for (const make of Object.values(makers)) {
    for (const [name, ours] of names) {
      for (const prefix of [name, () => name]) {
        const heard = [];
        const lines = await linesOf(async () => assert.deepEqual(await asking(() => make({ prefix, ownerResolver: (given) => { heard.push(given); } })('POST')), [200, new Set(ours)], name));
        assert.deepEqual([heard, lines], [[name], []]);
        if (ours[0]) await asking(() => make({ prefix, ownerResolver: assert.fail })('GET'));
      }
    }
  }
});

test('The middleware leaves out a request with a name that is refused', async () => {
  const lines = await linesOf(async () => {
    for (const make of Object.values(makers)) {
      for (const name of REFUSED_NAMES) for (const method of ['POST', 'GET']) assert.deepEqual(await asking(() => make({ prefix: () => name })(method)), [200, new Set()], name);
      assert.deepEqual(await asking(() => make({ prefix: () => 7 })('GET')), [200, new Set()]);
    }
  });
  assert.equal(lines.length, 4, lines.join('\n'));
  assert.doesNotMatch(lines.join(), /secret/);
});

test('No request ends the server', async () => {
  const broken = { throws: () => { throw new Error('from the app'); }, 'not text': () => 7, 'a promise': async () => 'a/b', refused: () => 'a/../b' };
  // Express calls it with a `next` that takes an error, plain `http` doesn't.
  for (const takesErrors of [false, true]) {
    let how;
    const middleware = createWriteForwardingMiddleware({ forwardSecret: 's', prefix: (req) => (how = req.headers['x-how']) ? broken[how](req) : 'a/b' });
    const server = http.createServer((req, res) => {
      const app = () => { res.end('app'); };
      middleware(req, res, takesErrors ? (error) => { if (error) { res.statusCode = 503; res.end(error.message); } else app(); } : app);
    });
    await new Promise((ready) => { server.listen(0, '127.0.0.1', ready); });
    server.unref();
    const send = async (how) => { const r = await fetch(`http://127.0.0.1:${server.address().port}/`, { method: 'POST', body: 'x', headers: how ? { 'x-how': how } : {}, signal: AbortSignal.timeout(5000) }); return [r.status, await r.text()]; };
    const answers = {};
    let lines;
    await asking(async () => { lines = await linesOf(async () => {
      for (const how of Object.keys(broken)) for (let i = 0; i < 2; i++) { answers[how] = await send(how); assert.deepEqual(await send(), [200, 'app'], `after ${how}`); }
    }); });
    assert.deepEqual(answers.refused, [200, 'app']);
    assert.deepEqual(answers.throws, takesErrors ? [503, 'from the app'] : [500, '']);
    assert.equal(answers['not text'][0], takesErrors ? 503 : 500);
    assert.equal(answers['a promise'][0], takesErrors ? 503 : 500);
    assert.ok(lines.length <= 2, lines.join('\n'));
    server.closeAllConnections();
    await new Promise((done) => { server.close(done); });
  }
});

// The last one, because nothing is said any more after it.
test('No line on stderr without end', async () => {
  const lines = await linesOf(async () => { for (let kind = 0; kind < 2_000; kind++) litebucket.sayOnce(`kind ${kind}`, 'a line'); });
  assert.ok(lines.length <= 1_000 && lines.length > 900, lines.length);
});
