import test from 'node:test';
import assert from 'node:assert/strict';
import path from 'node:path';
import crypto from 'node:crypto';
import { spawn } from 'node:child_process';
import { fileURLToPath } from 'node:url';

import fs from 'node:fs';
import os from 'node:os';
import { DatabaseSync } from 'node:sqlite';
import { openDatabase, branch, gcBranches, prefixExists, LocalBranchRepo } from '../index.mjs';
import {
  createDrizzleProxy,
  wrapBetterSqlite3,
  AgentStateBrancher,
  withBranch,
  currentBranch,
  openScopedDatabase,
  deferSideEffect,
} from '../adapters.mjs';

const __dirname = path.dirname(fileURLToPath(import.meta.url));

function startMockS3() {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, [path.join(__dirname, 'mock_s3.mjs')], {
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    let buf = '';
    child.stdout.on('data', (chunk) => {
      buf += chunk.toString();
      const line = buf.split('\n')[0];
      if (line.startsWith('READY ')) {
        resolve({
          endpoint: line.slice('READY '.length).trim(),
          close: () =>
            new Promise((r) => {
              child.once('exit', () => r());
              child.kill('SIGTERM');
            }),
        });
      }
    });
    child.stderr.on('data', (d) => process.stderr.write(d));
    child.once('error', reject);
  });
}

test('Drizzle sqlite-proxy, better-sqlite3 compat, AgentStateBrancher CoW sandboxes & TTL gcBranches', async () => {
  const mockS3 = await startMockS3();
  const prevEnv = { ...process.env };
  process.env.LITEBUCKET_BUCKET = 'node-adapters-bucket';
  process.env.AWS_ACCESS_KEY_ID = 'testkey';
  process.env.AWS_SECRET_ACCESS_KEY = 'testsecret';
  process.env.AWS_REGION = 'us-east-1';
  process.env.AWS_ENDPOINT_URL = mockS3.endpoint;
  process.env.AWS_USE_PATH_STYLE_ENDPOINT = 'true';

  const basePrefix = `adapters/${crypto.randomUUID()}`;
  try {
    const rawDb = openDatabase(basePrefix, { sync: 'strict', diskCacheMb: 0 });

    // 1. better-sqlite3 compatibility shim (exec, pragma, nested transactions & rollback)
    const bdb = wrapBetterSqlite3(rawDb);
    bdb.exec('CREATE TABLE tasks (id INTEGER PRIMARY KEY AUTOINCREMENT, title TEXT NOT NULL)');
    const insertMany = bdb.transaction((titles) => {
      const ins = bdb.prepare('INSERT INTO tasks (title) VALUES (?)');
      for (const t of titles) ins.run(t);
    });
    insertMany(['plan', 'build']);
    assert.equal(bdb.prepare('SELECT COUNT(*) AS c FROM tasks').get().c, 2);

    const failTx = bdb.transaction(() => {
      bdb.prepare('INSERT INTO tasks (title) VALUES (?)').run('rolled-back');
      throw new Error('boom');
    });
    assert.throws(() => failTx(), /boom/);
    assert.equal(bdb.prepare('SELECT COUNT(*) AS c FROM tasks').get().c, 2);
    // A COMMIT that fails: the deferred foreign key is only checked there. The wrapper goes on working.
    bdb.exec('PRAGMA foreign_keys = ON');
    bdb.exec('CREATE TABLE notes (task INTEGER REFERENCES tasks(id) DEFERRABLE INITIALLY DEFERRED)');
    const orphan = bdb.transaction(() => bdb.exec('INSERT INTO notes VALUES (999)'));
    assert.throws(() => orphan(), /FOREIGN KEY/);
    const nested = bdb.transaction(() => insertNote());
    const insertNote = bdb.transaction(() => bdb.exec('INSERT INTO notes VALUES (1)'));
    nested();
    insertNote();
    assert.equal(bdb.prepare('SELECT COUNT(*) AS c FROM notes').get().c, 2);
    bdb.exec('DROP TABLE notes');
    assert.ok(bdb.pragma('page_size', { simple: true }) >= 4096);

    // 2. Drizzle sqlite-proxy callback (`run`, `get`, `all`, `values`)
    const drizzleCb = createDrizzleProxy(rawDb);
    await drizzleCb('INSERT INTO tasks (title) VALUES (?)', ['ship'], 'run');
    const one = await drizzleCb('SELECT title FROM tasks WHERE title = ?', ['ship'], 'get');
    assert.deepEqual(one.rows, ['ship']);
    const all = await drizzleCb('SELECT title FROM tasks ORDER BY id', [], 'all');
    assert.deepEqual(all.rows, [['plan'], ['build'], ['ship']]);

    // Trigger compaction so virtual CoW branching creates parent pins
    rawDb.exec('PRAGMA litebucket_compact');
    rawDb.close();

    // 3. AgentStateBrancher: speculative sandbox auto-shreds on error & leaves base untouched!
    const agent = new AgentStateBrancher(basePrefix, { defaultTtlSeconds: 60 });
    await assert.rejects(
      agent.withSandbox('bad-tool-call', async (sdb) => {
        sdb.exec('DELETE FROM tasks');
        throw new Error('tool validation failed');
      }),
      /tool validation failed/
    );
    assert.equal(prefixExists(`${basePrefix}/sandboxes/bad-tool-call`), false);

    // Verify base DB is 100% intact!
    const verifyBase = openDatabase(basePrefix, { sync: 'strict', diskCacheMb: 0 });
    assert.equal(verifyBase.prepare('SELECT COUNT(*) AS c FROM tasks').get().c, 3);
    verifyBase.close();

    // 4. Branch with 1s TTL -> wait 1.15s -> gcBranches reaps it automatically!
    const ephemPrefix = `${basePrefix}/sandboxes/ephemeral-ttl`;
    const br = branch(basePrefix, ephemPrefix, { ttlSeconds: 1, force: true });
    assert.equal(br.ok, true);
    assert.equal(prefixExists(ephemPrefix), true);

    await new Promise((r) => setTimeout(r, 1150));
    const gc = gcBranches(basePrefix);
    assert.equal(gc.ok, true);
    assert.equal(gc.expired_branches, 1);
    assert.deepEqual(gc.reaped_prefixes, [ephemPrefix]);
    assert.equal(prefixExists(ephemPrefix), false);

    // 5. Git-for-SQLite workflow: fork -> speculative write -> diff(tables) -> setTtl(null) -> atomic promote!
    const { prefix: goodBranch, report: forkRep } = agent.fork('good-tool-call', { ttlSeconds: 60 });
    const goodDb = agent.openBranch(goodBranch);
    goodDb.exec("INSERT INTO tasks (title) VALUES ('promoted-from-agent')");
    goodDb.close();

    const persisted = agent.setTtl(goodBranch, null);
    assert.equal(persisted.persistent, true);

    const diffRep = agent.diff(goodBranch, { includeTables: true });
    assert.equal(diffRep.is_virtual_descendant, true);
    assert.equal(diffRep.changed_tables[0].table, 'tasks');
    assert.equal(diffRep.changed_tables[0].row_delta, 1);

    const promoRep = agent.promote(goodBranch, {
      expectParentTxid: forkRep.source_txid,
      shredAfter: true,
    });
    assert.equal(promoRep.new_target_txid, forkRep.source_txid + 1);
    assert.equal(prefixExists(goodBranch), false);

    const verifyPromoted = openDatabase(basePrefix, { sync: 'strict', diskCacheMb: 0 });
    assert.equal(verifyPromoted.prepare('SELECT COUNT(*) AS c FROM tasks').get().c, 4);
    verifyPromoted.close();

    // 6. Parallel agent 3-way merge + row-level diff!
    const { prefix: brA } = agent.fork('parallel-a', { ttlSeconds: 60 });
    const { prefix: brB } = agent.fork('parallel-b', { ttlSeconds: 60 });
    const dbA = agent.openBranch(brA);
    dbA.exec("INSERT INTO tasks (id, title) VALUES (10, 'agent-a-row')");
    dbA.close();
    const dbB = agent.openBranch(brB);
    dbB.exec("INSERT INTO tasks (id, title) VALUES (11, 'agent-b-row')");
    dbB.exec("UPDATE tasks SET title = 'plan-updated-by-b' WHERE id = 1");
    dbB.close();

    const rowDiff = agent.diff(brB, { includeTables: true, includeRows: true });
    assert.equal(rowDiff.row_diffs[0].inserted, 1);
    assert.equal(rowDiff.row_diffs[0].modified, 1);

    const mergeA = agent.merge(brA, { shredAfter: true });
    assert.equal(mergeA.mode, 'fast_forward');
    assert.equal(mergeA.applied, true);

    const mergeB = agent.merge(brB, { shredAfter: true });
    assert.equal(mergeB.mode, 'three_way');
    assert.equal(mergeB.applied, true);
    assert.deepEqual(mergeB.conflicts, []);

    const verifyMerged = openDatabase(basePrefix, { sync: 'strict', diskCacheMb: 0 });
    assert.equal(verifyMerged.prepare('SELECT COUNT(*) AS c FROM tasks').get().c, 6);
    assert.equal(verifyMerged.prepare('SELECT title FROM tasks WHERE id = 1').get().title, 'plan-updated-by-b');
    verifyMerged.close();
  } finally {
    for (const k of Object.keys(process.env)) {
      if (!(k in prevEnv)) delete process.env[k];
    }
    Object.assign(process.env, prevEnv);
    await mockS3.close();
  }
});

test('LocalBranchRepo + AsyncLocalStorage BranchContext + column merge + Data PRs (ZERO S3 creds)', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'litebucket-node-local-'));
  const dbPath = path.join(dir, 'app.sqlite3');
  try {
    const seed = new DatabaseSync(dbPath);
    seed.exec(`
      PRAGMA journal_mode = WAL;
      CREATE TABLE deals (id INTEGER PRIMARY KEY, stage TEXT NOT NULL, owner TEXT NOT NULL, amount INT NOT NULL);
      INSERT INTO deals VALUES (1, 'lead', 'alice', 500), (2, 'lead', 'bob', 1200);
    `);
    seed.close();

    const { repo } = LocalBranchRepo.init(dbPath);
    repo.branch('agent-a', { ttlSeconds: 3600 });
    repo.branch('agent-b', { ttlSeconds: 3600 });

    const [seenA, seenB] = await Promise.all([
      withBranch('agent-a', async () => {
        await new Promise((r) => setTimeout(r, 15));
        const db = openScopedDatabase(repo);
        try {
          db.exec("UPDATE deals SET stage = 'won', amount = 800 WHERE id = 1");
          deferSideEffect(db, 'send_receipt', { dealId: 1, amount: 800 });
          return currentBranch();
        } finally {
          db.close();
        }
      }),
      withBranch('agent-b', async () => {
        await new Promise((r) => setTimeout(r, 5));
        const db = openScopedDatabase(repo);
        try {
          db.exec("INSERT INTO deals VALUES (3, 'qualified', 'diana', 3000)");
          return currentBranch();
        } finally {
          db.close();
        }
      }),
    ]);
    assert.equal(seenA, 'agent-a');
    assert.equal(seenB, 'agent-b');
    assert.equal(currentBranch(), 'main');

    const mainDb = repo.open('main');
    mainDb.exec("UPDATE deals SET owner = 'carol' WHERE id = 1");
    mainDb.close();

    const pr = repo.createPr('agent-a', { title: 'Close deal #1', author: 'sales-bot' });
    assert.equal(pr.status, 'open');

    const mergeA = repo.mergePr(pr.id, {
      granularity: 'column',
      validateSql: ['SELECT COUNT(*) FROM deals WHERE amount <= 0'],
      shredAfter: true,
    });
    assert.equal(mergeA.applied, true);
    assert.equal(mergeA.columns_merged, 1);

    const mergeB = repo.merge('agent-b', { granularity: 'column' });
    assert.equal(mergeB.applied, true);

    const verify = repo.open('main');
    const row1 = verify.prepare('SELECT stage, owner, amount FROM deals WHERE id = 1').get();
    assert.deepEqual({ ...row1 }, { stage: 'won', owner: 'carol', amount: 800 });
    const count = verify.prepare('SELECT COUNT(*) AS c FROM deals').get().c;
    assert.equal(count, 3);
    const outbox = verify.prepare('SELECT kind, status FROM _litebucket_outbox').all();
    assert.equal(outbox.length, 1);
    assert.equal(outbox[0].kind, 'send_receipt');
    verify.close();
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test('LocalBranchRepo.open never creates a missing branch', () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'litebucket-node-missing-'));
  try {
    // A new plain path is still created, by init.
    const dbPath = path.join(dir, 'new #1 100%?.sqlite3');
    const { repo } = LocalBranchRepo.init(dbPath);
    assert.ok(fs.existsSync(dbPath));
    repo.branch('work');
    for (const name of ['work', 'main']) {
      const db = repo.open(name);
      db.exec(`CREATE TABLE t_${name} (id INTEGER)`);
      db.close();
      const ro = repo.open(name, { readOnly: true });
      assert.equal(ro.prepare('SELECT COUNT(*) AS n FROM sqlite_master').get().n, 1);
      ro.close();
      const file = repo.branchPath(name);
      assert.ok(fs.existsSync(file));
      fs.rmSync(file);
      assert.throws(() => repo.open(name));
      assert.ok(!fs.existsSync(file), `an empty ${name} was created`);
    }
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});
