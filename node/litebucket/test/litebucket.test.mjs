import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import crypto from 'node:crypto';
import { spawn, spawnSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { Worker } from 'node:worker_threads';
import { DatabaseSync } from 'node:sqlite';

import {
  VFS_NAME,
  OverlaySession,
  SpeculativeRunner,
  load,
  libraryPath,
  databaseUri,
  parseDatabaseUrl,
  openDatabase,
  effectiveTxid,
  catchUpPrefix,
  catchUpToTxid,
  flushStaged,
  notifyRemoteCommit,
  prefixExists,
  shredPrefix,
  branch,
  prometheusMetrics,
  doctor,
  pullToFile,
  startReplicator,
  LocalBranchRepo,
} from '../index.mjs';

const __dirname = path.dirname(fileURLToPath(import.meta.url));

/**
 * Spawn the mock S3 HTTP server in a separate Node child process so synchronous `DatabaseSync`
 * calls on the test runner's main thread never block the mock server's event loop.
 */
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
        const endpoint = line.slice('READY '.length).trim();
        resolve({
          endpoint,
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

let mockS3;

test.before(async () => {
  mockS3 = await startMockS3();
  process.env.LITEBUCKET_BUCKET = 'node-test-bucket';
  process.env.AWS_ACCESS_KEY_ID = 'testkey';
  process.env.AWS_SECRET_ACCESS_KEY = 'testsecret';
  process.env.AWS_REGION = 'us-east-1';
  process.env.AWS_ENDPOINT_URL = mockS3.endpoint;
  process.env.AWS_USE_PATH_STYLE_ENDPOINT = 'true';
  load();
});

test.after(async () => {
  if (mockS3) await mockS3.close();
});

test('URL parsing, URI builder, and dual-load extension idempotency', () => {
  assert.equal(VFS_NAME, 'litebucket');
  const p1 = load();
  const p2 = load();
  assert.equal(p1, p2);
  assert.equal(p1, libraryPath());

  assert.equal(databaseUri('myapp/primary', { sync: 'strict', ramCacheMb: 64 }), 'file:myapp/primary?vfs=litebucket&sync=strict&ram_cache_mb=64');
  assert.equal(
    parseDatabaseUrl('litebucket://prod/main?sync=strict&hotlist=1#frag'),
    'file:prod/main?vfs=litebucket&sync=strict&hotlist=1'
  );
  assert.equal(parseDatabaseUrl('sqlite://local.db'), null);
  assert.throws(() => databaseUri('../escape'), /traversal/i);
  assert.throws(() => parseDatabaseUrl('litebucket://a/../b'), /traversal/i);
});

test('Cloud VFS strict CRUD, cold reopen, CoW branching, metrics, doctor, and shred in node:sqlite', () => {
  const prefix = `node-vfs/${crypto.randomUUID()}`;
  assert.equal(prefixExists(prefix), false);

  const db = openDatabase(prefix, { sync: 'strict', diskCacheMb: 0 });
  db.exec('CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT NOT NULL)');
  const ins = db.prepare('INSERT INTO items (name) VALUES (?)');
  ins.run('alpha');
  ins.run('beta');
  ins.run('gamma');

  const tx1 = effectiveTxid(prefix);
  assert.ok(tx1 >= 3, `expected txid >= 3, got ${tx1}`);
  assert.equal(prefixExists(prefix), true);

  // Instant 1-PUT virtual CoW branch!
  const branchPrefix = `node-vfs/branch-${crypto.randomUUID()}`;
  const branchRes = branch(prefix, branchPrefix);
  assert.equal(branchRes.ok, true);

  // Mutate branch and parent independently -> verify strict isolation!
  const branchDb = openDatabase(branchPrefix, { sync: 'strict', diskCacheMb: 0 });
  assert.equal(branchDb.prepare('SELECT COUNT(*) AS c FROM items').get().c, 3);
  branchDb.prepare('INSERT INTO items (name) VALUES (?)').run('branch-only');
  assert.equal(branchDb.prepare('SELECT COUNT(*) AS c FROM items').get().c, 4);

  db.prepare('INSERT INTO items (name) VALUES (?)').run('parent-only');
  assert.equal(db.prepare('SELECT COUNT(*) AS c FROM items').get().c, 4);
  assert.equal(
    db.prepare("SELECT COUNT(*) AS c FROM items WHERE name = 'branch-only'").get().c,
    0
  );
  assert.equal(
    branchDb.prepare("SELECT COUNT(*) AS c FROM items WHERE name = 'parent-only'").get().c,
    0
  );

  // Prometheus metrics & doctor diagnostics
  const metrics = prometheusMetrics();
  assert.match(metrics, /litebucket_/);
  const doc = doctor();
  assert.equal(doc.ok, true);

  // Catch-up & notifyRemoteCommit
  assert.ok(catchUpPrefix(prefix) >= tx1);
  assert.ok(catchUpToTxid(prefix, tx1) >= tx1);
  assert.equal(typeof notifyRemoteCommit(prefix, tx1 + 1), 'boolean');

  branchDb.close();
  db.close();

  // Shred branch cleanly
  const shred = shredPrefix(branchPrefix);
  assert.ok(shred.deleted_objects >= 1);
});

test('Cloud VFS batched mode + flushStaged() durability barrier', () => {
  const prefix = `node-batched/${crypto.randomUUID()}`;
  const db = openDatabase(prefix, { sync: 'batched', batchIntervalMs: 60000, diskCacheMb: 0 });
  db.exec('CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)');
  const stmt = db.prepare('INSERT INTO t (v) VALUES (?)');
  for (let i = 0; i < 25; i++) {
    stmt.run(`row-${i}`);
  }
  const flushed = flushStaged(prefix);
  assert.ok(flushed >= 1, `expected >= 1 flushed DB, got ${flushed}`);
  db.close();

  // Verify fresh connection reads all 25 rows from S3!
  const reader = openDatabase(prefix, { readOnly: true, diskCacheMb: 0 });
  assert.equal(reader.prepare('SELECT COUNT(*) AS c FROM t').get().c, 25);
  reader.close();
});

test('A flush reports a lost commit as its own error, not as a conflict', () => {
  const prefix = `node-lost/${crypto.randomUUID()}`;
  const db = openDatabase(prefix, { sync: 'batched', batchIntervalMs: 60000, diskCacheMb: 0 });
  db.exec('CREATE TABLE t (id INTEGER PRIMARY KEY)');
  flushStaged(prefix);
  // Another process writes first, so this one's next commit can't be uploaded.
  const rival = `import { openDatabase } from ${JSON.stringify(new URL('../index.mjs', import.meta.url).href)};
    openDatabase(process.argv[1], { sync: 'strict', diskCacheMb: 0 }).exec('INSERT INTO t VALUES (1000)');`;
  const run = spawnSync(process.execPath, ['--input-type=module', '-e', rival, prefix], { encoding: 'utf8' });
  assert.equal(run.status, 0, run.stderr);
  db.exec('INSERT INTO t VALUES (1)');

  const lost = /^LITEBUCKET_LOST_COMMIT: (?!.*(busy|locked|412))/;
  assert.throws(() => flushStaged(prefix), { message: lost });
  assert.throws(() => db.exec('PRAGMA litebucket_flush'), { message: lost, errcode: 516 });
  db.close();
});

test('Single VFS registration works seamlessly across Node worker_threads', async () => {
  const prefix = `node-worker/${crypto.randomUUID()}`;
  const db = openDatabase(prefix, { sync: 'strict', diskCacheMb: 0 });
  db.exec('CREATE TABLE w (id INTEGER PRIMARY KEY, msg TEXT)');
  db.prepare('INSERT INTO w (msg) VALUES (?)').run('from-main');
  db.close();

  const uri = databaseUri(prefix, { readOnly: true, diskCacheMb: 0 });
  const workerResult = await new Promise((resolve, reject) => {
    const worker = new Worker(
      `
      import { parentPort, workerData } from 'node:worker_threads';
      import { DatabaseSync } from 'node:sqlite';
      const db = new DatabaseSync(workerData.uri);
      const row = db.prepare('SELECT msg FROM w WHERE id = 1').get();
      db.close();
      parentPort.postMessage(row.msg);
      `,
      { eval: true, workerData: { uri } }
    );
    worker.on('message', resolve);
    worker.on('error', reject);
  });

  assert.equal(workerResult, 'from-main');
});

test('Distributed multi-process Node.js load: Process A commits, Process B cold-boots & verifies', () => {
  const prefix = `node-multiproc/${crypto.randomUUID()}`;
  const indexUrl = new URL('../index.mjs', import.meta.url).href;

  // Child Process A: writes 50 rows in strict mode and prints timing
  const procA = spawnSync(
    process.execPath,
    [
      '--input-type=module',
      '-e',
      `
      import { openDatabase, effectiveTxid } from ${JSON.stringify(indexUrl)};
      const t0 = performance.now();
      const db = openDatabase(${JSON.stringify(prefix)}, { sync: 'strict', diskCacheMb: 0 });
      db.exec('CREATE TABLE dist (id INTEGER PRIMARY KEY, payload TEXT)');
      db.exec('BEGIN');
      const ins = db.prepare('INSERT INTO dist (payload) VALUES (?)');
      for (let i = 1; i <= 50; i++) ins.run('procA-' + i);
      db.exec('COMMIT');
      const txid = effectiveTxid(${JSON.stringify(prefix)});
      db.close();
      console.log(JSON.stringify({ txid, ms: performance.now() - t0 }));
      `,
    ],
    { encoding: 'utf8', env: process.env }
  );
  assert.equal(procA.status, 0, `Process A failed: ${procA.stderr}`);
  const resA = JSON.parse(procA.stdout.trim());
  assert.ok(resA.txid >= 2);

  // Child Process B: cold boots in a brand-new OS process with 0 local disk, reads all 50 rows,
  // appends 10 more rows, and measures cold-boot + warm L1 read QPS!
  const procB = spawnSync(
    process.execPath,
    [
      '--input-type=module',
      '-e',
      `
      import { openDatabase } from ${JSON.stringify(indexUrl)};
      const tBoot = performance.now();
      const db = openDatabase(${JSON.stringify(prefix)}, { sync: 'strict', diskCacheMb: 0 });
      const countBefore = db.prepare('SELECT COUNT(*) AS c FROM dist').get().c;
      const bootMs = performance.now() - tBoot;

      // Measure 2,000 warm L1 reads inside node:sqlite
      const stmt = db.prepare('SELECT payload FROM dist WHERE id = ?');
      const tRead = performance.now();
      for (let i = 0; i < 2000; i++) {
        const r = stmt.get((i % 50) + 1);
        if (!r || !r.payload.startsWith('procA-')) throw new Error('bad row');
      }
      const readMs = performance.now() - tRead;

      db.exec('BEGIN');
      const ins = db.prepare('INSERT INTO dist (payload) VALUES (?)');
      for (let i = 1; i <= 10; i++) ins.run('procB-' + i);
      db.exec('COMMIT');
      db.close();
      console.log(JSON.stringify({ countBefore, bootMs, readMs, qps: Math.round(2000 / (readMs / 1000)) }));
      `,
    ],
    { encoding: 'utf8', env: process.env }
  );
  assert.equal(procB.status, 0, `Process B failed: ${procB.stderr}`);
  const resB = JSON.parse(procB.stdout.trim());
  assert.equal(resB.countBefore, 50);
  assert.ok(resB.qps > 1000, `expected fast warm L1 reads, got ${resB.qps} QPS`);

  // Verify parent sees Process B's 60 rows on cold open
  const check = openDatabase(prefix, { readOnly: true, diskCacheMb: 0 });
  assert.equal(check.prepare('SELECT COUNT(*) AS c FROM dist').get().c, 60);
  check.close();
});

// A cold start can take a while.
async function firstSync(rep) {
  for (const end = Date.now() + 20_000; rep.status().total_syncs < 1; ) {
    assert.ok(Date.now() < end, `no sync yet: ${JSON.stringify(rep.status())}`);
    await new Promise((r) => setTimeout(r, 20));
  }
}

test('In-process Gear 1 WAL replicator from Node: zero-sidecar replication, restart resume, and post-restore pullToFile', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'lb-node-wal-'));
  const dbPath = path.join(dir, 'local.sqlite3');
  const drPath = path.join(dir, 'dr.sqlite3');
  const prefix = `node-wal/${crypto.randomUUID()}`;

  try {
    const db = new DatabaseSync(dbPath);
    db.exec('PRAGMA journal_mode = WAL; CREATE TABLE events (id INTEGER PRIMARY KEY, body TEXT)');
    const ins = db.prepare('INSERT INTO events (body) VALUES (?)');
    for (let i = 1; i <= 30; i++) ins.run(`init-${i}-${'A'.repeat(1000)}`);

    const rep1 = startReplicator({
      dbs: [{ path: dbPath, prefix }],
      interval_ms: 50,
    });
    await firstSync(rep1);
    const st1 = rep1.status();
    assert.ok(st1 && st1.total_syncs >= 1, `expected >= 1 sync, got ${JSON.stringify(st1)}`);

    // Write more rows and gracefully stop (RPO = 0 drain)
    ins.run('before-stop');
    const final1 = rep1.stop();
    assert.ok(final1 && final1.finished === true);

    // Persisted WAL position bookmark must exist next to local.sqlite3!
    assert.equal(fs.existsSync(`${dbPath}-litebucket-pos.json`), true);

    // Write while replicator is stopped, then start a fresh replicator (simulated deploy restart)
    ins.run('during-restart');
    const rep2 = startReplicator({
      dbs: [{ path: dbPath, prefix }],
      interval_ms: 50,
    });
    await firstSync(rep2);
    rep2.stop();
    db.close();

    // Pull to DR file with seedWal: true -> verifies all 32 rows + seeds WAL pos for delta resume
    const pullRep = pullToFile(prefix, drPath, { seedWal: true });
    assert.equal(pullRep.integrity_check, 'ok');
    assert.equal(fs.existsSync(`${drPath}-litebucket-pos.json`), true);

    const drDb = new DatabaseSync(drPath);
    assert.equal(drDb.prepare('SELECT COUNT(*) AS c FROM events').get().c, 32);
    drDb.prepare('INSERT INTO events (body) VALUES (?)').run('post-dr-node-delta');

    const rep3 = startReplicator({
      dbs: [{ path: drPath, prefix }],
      interval_ms: 50,
    });
    await firstSync(rep3);
    rep3.stop();
    drDb.close();

    // Verify S3 Cloud VFS sees all 33 rows (seamless Gear 1 -> Gear 2 interop!)
    const cloudCheck = openDatabase(prefix, { readOnly: true, diskCacheMb: 0 });
    assert.equal(cloudCheck.prepare('SELECT COUNT(*) AS c FROM events').get().c, 33);
    cloudCheck.close();
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

// The replicator is a process of its own, and Node closes its stderr for every program that it doesn't start itself.
test('What the replicator says on stderr arrives in Node, and an app without one goes on', () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'lb-node-stderr-'));
  // An app ends by itself once its code is through. None of them stops its replicator.
  const app = (code, { stderr = 'pipe', ...env } = {}) => {
    const prefix = `node-stderr/${crypto.randomUUID()}`;
    const head = `
      import fs from 'node:fs';
      import { DatabaseSync } from 'node:sqlite';
      import { startReplicator } from ${JSON.stringify(new URL('../index.mjs', import.meta.url).href)};
      const [file, prefix] = process.argv.slice(1);
      const replicate = (path) => startReplicator({ dbs: [{ path, prefix }], interval_ms: 50 });
      const until = async (ready) => { while (!ready()) await new Promise((r) => setTimeout(r, 20)); };
      const database = (path, rows) => {
        const db = new DatabaseSync(path);
        db.exec('PRAGMA journal_mode = WAL; CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)');
        for (let i = 0; i < rows; i++) db.exec("INSERT INTO t (v) VALUES (hex(zeroblob(1500)))");
        return db;
      };`;
    const args = ['--no-warnings', '--input-type=module', '-e', head + code, path.join(dir, crypto.randomUUID()), prefix];
    const run = spawnSync(process.execPath, args, {
      encoding: 'utf8', timeout: 120_000, stdio: ['ignore', 'pipe', stderr], env: { ...process.env, ...env },
    });
    assert.equal(run.status, 0, `${run.signal} ${run.stderr}`);
    return { ...run, prefix };
  };
  try {
    const failed = app(`
      const rep = replicate(file);
      await until(() => rep.status().finished);
      console.log(rep.status().last_error);`, { AWS_ENDPOINT_URL: 'http://127.0.0.1:9' }); // nobody is there
    assert.match(failed.stdout, /^auto-restore /);
    assert.equal(failed.stderr, `[litebucket-replicate] ${failed.stdout}`);

    const refused = app(`
      database(file, 100);
      const first = replicate(file);
      await until(() => first.status().total_syncs);
      first.stop();
      database(file + '-new', 0);
      const rep = replicate(file + '-new');
      await until(() => rep.status().last_error);
      console.log(rep.status().last_error);`);
    assert.match(refused.stdout, /refusing to overwrite populated remote DB/);
    assert.equal(refused.stderr, `[litebucket] ${refused.stdout}`);

    const shutOut = app(`
      const db = database(file, 1);
      const rep = replicate(file);
      await until(() => rep.status().total_syncs);
      db.exec(\`VACUUM INTO '\${file}-copy'\`);
      const other = replicate(file + '-copy');
      await until(() => other.status().total_syncs);
      db.exec('INSERT INTO t DEFAULT VALUES');
      await until(() => rep.status().fenced_prefixes.length);`);
    assert.match(shutOut.stderr, new RegExp(`^\\[litebucket\\] NOTHING IS BACKED UP ANY MORE for ${shutOut.prefix}: `));

    for (const [close, stderr] of [['fs.closeSync(2);', 'pipe'], ['', 'ignore']]) {
      // Closed after the database is open: SQLite puts /dev/null there if it finds number 2 closed.
      const quiet = app(`
        const db = database(file, 1);
        ${close}
        const rep = replicate(file);
        await until(() => rep.status().total_syncs);
        db.exec('INSERT INTO t DEFAULT VALUES');
        console.log(rep.stop().last_error);`, { stderr });
      assert.equal(quiet.stdout, 'null\n');
      const cloud = openDatabase(quiet.prefix, { readOnly: true, diskCacheMb: 0 });
      assert.equal(cloud.prepare('SELECT count(*) AS n FROM t').get().n, 2);
      cloud.close();
    }
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test('overlay session, checkpoints, fork and speculative runner', () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'lbo-js-'));
  try {
    const source = path.join(dir, 'base.sqlite3');
    const base = new DatabaseSync(source);
    base.exec('CREATE TABLE t (id INTEGER PRIMARY KEY)');
    base.close();
    const session = OverlaySession.create(path.join(dir, 'main+1.lbo'), source);
    session.checkpoint('empty');
    const db = session.connect();
    db.exec('INSERT INTO t VALUES (7)');
    db.close();
    assert.equal(session.diff().logical.row_diffs[0].table, 't');
    const child = session.fork(path.join(dir, 'child.lbo'));
    session.rewind('empty');
    const reopened = session.connect();
    assert.equal(reopened.prepare('SELECT COUNT(*) AS n FROM t').get().n, 0);
    reopened.close();
    const fork = child.connect();
    assert.equal(fork.prepare('SELECT id FROM t').get().id, 7);
    fork.close();
    new SpeculativeRunner(session).run(process.execPath, '-e',
      'if (process.env.DATABASE_URL !== process.argv[1] || process.env.LITEBUCKET_SPECULATIVE !== "1") process.exit(1)',
      session.url);
    const original = new DatabaseSync(source);
    assert.equal(original.prepare('SELECT COUNT(*) AS n FROM t').get().n, 0);
    original.close();
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

// SQLite's locks belong to the process. If LiteBucket opened the app's database in the app's process,
// closing it there would drop them, and other processes would overwrite the app's commits.
for (const beside of ['nothing', 'a replicator', 'a branch call']) {
  test(`The app keeps its locks beside ${beside}`, async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'lb-node-locks-'));
    const db = path.join(dir, 'app.sqlite3');
    const otherProcess = (code) => {
      const head = "const { DatabaseSync } = require('node:sqlite'); const c = new DatabaseSync(process.argv[1]);";
      const run = spawnSync(process.execPath, ['--no-warnings', '-e', head + code, db], { encoding: 'utf8' });
      assert.equal(run.status, 0, run.stderr);
      return run.stdout.trim();
    };
    const read = () => otherProcess("console.log(c.prepare('SELECT count(*) n FROM t').get().n); c.close();");
    const write = () => otherProcess("try { c.exec('BEGIN IMMEDIATE'); console.log('wrote'); } catch { console.log('refused'); }");
    const replicate = async () => {
      const rep = startReplicator({ dbs: [{ path: db, prefix: `node-locks/${crypto.randomUUID()}` }], interval_ms: 50 });
      await firstSync(rep);
      return rep;
    };
    try {
      const app = new DatabaseSync(db);
      app.exec('PRAGMA journal_mode = WAL; CREATE TABLE t (id INTEGER PRIMARY KEY)');
      if (beside === 'a replicator') (await replicate()).stop();
      if (beside === 'a branch call') LocalBranchRepo.init(db);
      // Another process comes and goes. It must not take itself for the last one.
      assert.equal(read(), '0');
      for (let i = 0; i < 5; i++) app.exec('INSERT INTO t DEFAULT VALUES');
      assert.equal(read(), '5', "the app's commits are lost");

      const rep = beside === 'a replicator' ? await replicate() : null;
      app.exec('BEGIN IMMEDIATE; INSERT INTO t DEFAULT VALUES');
      rep?.stop();
      assert.equal(write(), 'refused', 'two writers at the same time');
      app.exec('COMMIT');
      assert.equal(read(), '6');
      app.close();
    } finally {
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });
}
