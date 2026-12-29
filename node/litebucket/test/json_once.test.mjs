// Operations that answer in JSON run exactly once, also when the answer is over 4 KB. An answer that
// didn't fit the first buffer used to be thrown away, and the operation ran again.
import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { DatabaseSync } from 'node:sqlite';

import { LocalBranchRepo, branch, gcBranches, load, mergeBranch, openDatabase } from '../index.mjs';

const ROWS = 200;
const LONG = 'x'.repeat(5000);

function tempDb(t) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'lb-once-'));
  t.after(() => fs.rmSync(dir, { recursive: true, force: true }));
  return path.join(dir, 'app.db');
}

function exec(file, ...statements) {
  const db = new DatabaseSync(file);
  for (const sql of statements) db.exec(sql);
  db.close();
}

const numbers = `WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM n WHERE i < ${ROWS - 1}) SELECT i, 'base' FROM n`;
const update = (repo, name, value) => exec(repo.branchPath(name), `UPDATE t SET v = '${value}'`);

// A repo whose branch `b` and `main` changed the same rows.
function conflictingRepo(t) {
  const file = tempDb(t);
  exec(file, 'CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)', `INSERT INTO t ${numbers}`);
  const repo = new LocalBranchRepo(file);
  repo.init();
  repo.branch('b');
  for (const name of ['b', 'main']) update(repo, name, `from ${name}`);
  return repo;
}

// Runs the operation, checks that its answer was a long one, and counts its rows in the audit log.
function runsOnce(repo, action, op) {
  const count = () => repo.auditLog({ limit: 10_000 }).filter((entry) => entry.action === action).length;
  const before = count();
  const answer = op();
  assert.ok(JSON.stringify(answer).length > 4096, `${action} had a short answer`);
  assert.equal(count() - before, 1, `how often ${action} ran`);
  return answer;
}

test('every changing local operation runs once', (t) => {
  const repo = conflictingRepo(t);
  runsOnce(repo, 'checkpoint', () => repo.checkpoint('main', { label: LONG }));

  let merged = runsOnce(repo, 'merge', () => repo.merge('b', { onConflict: 'theirs' }));
  assert.deepEqual([merged.mode, merged.conflicts.length], ['three_way', ROWS]);

  update(repo, 'b', 'again');
  update(repo, 'main', 'again on main');
  const pr = runsOnce(repo, 'create_pr', () => repo.createPr('b', { title: LONG }));
  assert.equal(repo.listPrs().length, 1);
  merged = runsOnce(repo, 'merge_pr', () => repo.mergePr(pr.id, { onConflict: 'theirs' }));
  assert.equal(merged.conflicts.length, ROWS);

  repo.branch('c');
  const created = Array.from({ length: 120 }, (_, i) => `created_table_with_a_long_name_${i}`);
  exec(repo.branchPath('c'), ...created.map((name) => `CREATE TABLE ${name} (id INTEGER PRIMARY KEY)`));
  const change = runsOnce(repo, 'create_changeset', () => repo.createChangeset('c'));
  const applied = runsOnce(repo, 'merge', () => repo.applyChangeset(change.id));
  assert.deepEqual([applied.applied, applied.tables_created.length], [true, created.length]);

  const older = repo.checkpoint('main', { label: 'old' });
  update(repo, 'main', 'unwanted');
  const newer = repo.checkpoint('main', { label: 'new' });
  update(repo, 'main', 'even later');
  const look = (options) => repo.revertRevisions(older.rev_id, newer.rev_id, { ...options, dryRun: true }).conflicts;
  const key = look()[0].conflict_key;
  const decided = look({ conflictOverrides: { [key]: 'theirs' } }).filter((c) => c.resolution !== 'unresolved');
  assert.deepEqual(decided.map((c) => c.conflict_key), [key]);
  const reverted = runsOnce(repo, 'revert', () =>
    repo.revertRevisions(older.rev_id, newer.rev_id, { onConflict: 'theirs' })
  );
  assert.equal(reverted.conflicts.length, ROWS);
  update(repo, 'main', 'unwanted');
  const modes = [false, true].map((again) => repo.revertRevisions(older.rev_id, newer.rev_id, { again }).mode);
  assert.deepEqual(modes, ['set_again', 'revert']);
});

test('apply without a copy', (t) => {
  const repo = conflictingRepo(t);
  repo.branch('c');
  update(repo, 'c', 'new');
  const applied = repo.applyChangeset(repo.createChangeset('c').id, { noCopy: true });
  assert.deepEqual([applied.applied, applied.rows_updated, applied.new_target_rev_id], [true, ROWS, null]);
});

test('a typo makes no database', (t) => {
  const file = tempDb(t);
  const repo = new LocalBranchRepo(file);
  for (const command of [() => repo.checkpoint('main'), () => repo.branch('b')]) assert.throws(command, /there's no file '.*app.db'/);
  assert.equal(fs.existsSync(file), false);
});

test('close a changeset', (t) => {
  const repo = conflictingRepo(t);
  const { id } = repo.createChangeset('b');
  assert.deepEqual([repo.closeChangeset(id).status, repo.getChangeset(id).status], ['closed', 'closed']);
  assert.throws(() => repo.applyChangeset(id), /was closed/);
});

test('recoverSelective runs once', (t) => {
  const file = tempDb(t);
  const tables = Array.from({ length: 120 }, (_, i) => `recovered_table_with_a_long_name_${i}`);
  exec(file, ...tables.map((name) => `CREATE TABLE ${name} (id INTEGER PRIMARY KEY); INSERT INTO ${name} VALUES (1)`));
  const repo = new LocalBranchRepo(file);
  repo.init();
  const rev = repo.checkpoint('main');
  exec(file, ...tables.map((name) => `DELETE FROM ${name}`));

  const report = runsOnce(repo, 'recover_selective', () => repo.recoverSelective({ fromRevId: rev.rev_id, tables }));
  assert.equal(report.rows_recovered, tables.length);
});

test('gcBranches reports the branches it reaped', (t) => {
  const repo = conflictingRepo(t);
  const names = Array.from({ length: 50 }, (_, i) => `expired-${10 + i}-${'x'.repeat(80)}`);
  for (const name of names) repo.branch(name, { ttlSeconds: 1 });
  assert.deepEqual(repo.gcBranches({ nowMs: 2 ** 45 }).reaped_branches.sort(), names);
});

test('an error over 4 KB arrives whole', (t) => {
  const repo = conflictingRepo(t);
  const validateSql = [`SELECT '${LONG}' FROM missing_table`];
  assert.throws(() => repo.merge('b', { onConflict: 'theirs', validateSql }), /missing_table/);
});

test('cloud merge and gc report what they did', async (t) => {
  const s3 = spawn(process.execPath, [path.join(import.meta.dirname, 'mock_s3.mjs')]);
  t.after(() => s3.kill());
  const [ready] = await once(s3.stdout, 'data');
  Object.assign(process.env, {
    LITEBUCKET_BUCKET: 'node-once',
    AWS_ACCESS_KEY_ID: 'testkey',
    AWS_SECRET_ACCESS_KEY: 'testsecret',
    AWS_REGION: 'us-east-1',
    AWS_ENDPOINT_URL: String(ready).trim().slice('READY '.length),
    AWS_USE_PATH_STYLE_ENDPOINT: 'true',
  });
  load();
  const write = (prefix, ...statements) => {
    const db = openDatabase(prefix, { sync: 'strict', disk_cache_mb: 0 });
    for (const sql of statements) db.exec(sql);
    db.close();
  };
  write('once/main', 'CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)', `INSERT INTO t ${numbers}`);
  write('once/main', 'PRAGMA litebucket_compact'); // a branch keeps its fork point only then
  branch('once/main', 'once/b');
  for (const name of ['b', 'main']) write(`once/${name}`, `UPDATE t SET v = 'from ${name}'`);

  const merged = mergeBranch('once/b', 'once/main', { onConflict: 'theirs' });
  assert.equal(merged.conflicts.length, ROWS);

  const names = Array.from({ length: 80 }, (_, i) => `once/expired-branch-with-a-long-name-that-fills-the-answer-${i}`);
  for (const name of names) branch('once/main', name, { ttlSeconds: 1 });
  await new Promise((done) => setTimeout(done, 1500));
  const report = JSON.stringify(gcBranches('once/main'));
  assert.ok(report.length > 4096);
  assert.deepEqual(names.filter((name) => !report.includes(`"${name}"`)), []);
});
