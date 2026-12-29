import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import crypto from 'node:crypto';
import { spawn, spawnSync } from 'node:child_process';
import { once } from 'node:events';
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

test('a question without an answer says why', () => {
  const bucket = process.env.AWS_ENDPOINT_URL;
  try {
    for (const port of [7, 9]) { // nobody is there
      process.env.AWS_ENDPOINT_URL = `http://127.0.0.1:${port}`;
      assert.throws(() => prefixExists('tenants/acme/main'), new RegExp(`http://127\\.0\\.0\\.1:${port}/`));
    }
  } finally {
    process.env.AWS_ENDPOINT_URL = bucket;
  }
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

test('A process that ends without closing its databases keeps its last commits and its exit code', async () => {
  // Until its end, only this process has the commits.
  const app = `
    import { DatabaseSync } from 'node:sqlite';
    import { load } from ${JSON.stringify(new URL('../index.mjs', import.meta.url).href)};
    load();
    const [prefix, open] = process.argv.slice(-2);
    globalThis.all = Array.from({ length: +open }, (_, n) => {
      const db = new DatabaseSync(\`file:\${prefix}/\${n}?vfs=litebucket&sync=batched&write_lease=1&flush_ms=60000\`);
      db.exec('CREATE TABLE t (id INTEGER PRIMARY KEY); INSERT INTO t VALUES (1)');
      db.exec('INSERT INTO t VALUES (2)');
      return db;
    });
  `;
  const ends = [
    ['', 0],
    ['process.exit(7)', 7],
    ["throw new Error('stop')", 1],
    ["process.on('SIGTERM', () => process.exit(7)); setInterval(() => {}, 1000); process.kill(process.pid, 'SIGTERM')", 7],
  ];
  for (const [end, code] of ends) {
    for (const open of [1, 3]) {
      const what = `${end || 'nothing left to do'}, ${open} open`;
      const prefix = `node-exit/${crypto.randomUUID()}`;
      const args = ['--no-warnings', '--input-type=module', '-e', app + end, '--', prefix, String(open)];
      const { status, stderr } = spawnSync(process.execPath, args, { encoding: 'utf8', timeout: 60_000 });
      assert.equal(status, code, `${what}: ${stderr}`);
      assert.ok(!stderr.includes('[litebucket]'), stderr);
      for (let n = 0; n < open; n++) {
        const db = openDatabase(`${prefix}/${n}`, { readOnly: true, diskCacheMb: 0 });
        assert.equal(db.prepare('SELECT count(*) AS n FROM t').get().n, 2, `${what}: a commit that said OK is missing`);
        db.close();
        if (!end) continue; // Node has closed them itself
        const lease = await fetch(`${mockS3.endpoint}/node-test-bucket/${prefix}/${n}/write_lock.json`);
        assert.equal((await lease.json()).expires_at_ms, 0, `${what}: the next process has to wait`);
      }
    }
  }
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

test('A shared cache never mixes up databases', () => {
  const run = crypto.randomUUID();
  const connect = (tenant, more = '') =>
    new DatabaseSync(`file:main?vfs=litebucket&cache=shared&sync=strict&prefix=node-shared/${run}/${tenant}${more}`);
  const names = (db) => db.prepare('SELECT name FROM t ORDER BY 1').all().map((row) => row.name);
  const [a, b] = ['a', 'b'].map((tenant) => connect(tenant));
  a.exec("CREATE TABLE t (name); INSERT INTO t VALUES ('a')");
  b.exec("CREATE TABLE t (name); INSERT INTO t VALUES ('b')");
  assert.deepEqual([names(a), names(b)], [['a'], ['b']]);
  const old = connect('a', '&pin_txid=1');
  assert.throws(() => old.exec("INSERT INTO t VALUES ('into an old state')"));
  assert.deepEqual(names(a), ['a']);
  // With the same address, the cache is shared: this one sees a row that isn't committed.
  const same = connect('b');
  same.exec('PRAGMA read_uncommitted = 1');
  b.exec("BEGIN; INSERT INTO t VALUES ('open')");
  assert.deepEqual(names(same), ['b', 'open']);
  b.exec('ROLLBACK');
  for (const db of [a, b, old, same]) db.close();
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

    // Nobody heard of it: the app went on, and there was no backup.
    const typo = app(`
      const rep = replicate(file);
      await new Promise((r) => setTimeout(r, 12_000));
      console.log(rep.status().total_errors);
      rep.stop();`);
    assert.equal(typo.stdout, '0\n');
    assert.match(typo.stderr, /^\[litebucket\] NO BACKUP of '.+': there's no such file yet\. The backup begins by itself .+\n\[litebucket\] NO BACKUP of '.+': there's no such file, so nothing of it was backed up\. .+\n$/);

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

// An app with a replicator, in a process of its own, so that we can read what is said on stderr.
async function replicate(prefix, options, { entry = {}, rows = 1, commits = 0, pause = 0, env = {} } = {}) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'lb-node-options-'));
  const app = `
    import { DatabaseSync } from 'node:sqlite';
    import { setTimeout as sleep } from 'node:timers/promises';
    const [library, file, config, rows, commits, pause] = JSON.parse(process.argv[1]);
    const { startReplicator } = await import(library);
    const db = new DatabaseSync(file);
    db.exec('PRAGMA journal_mode = WAL; CREATE TABLE t (id INTEGER PRIMARY KEY, x TEXT)');
    db.prepare("WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < ?) INSERT INTO t (x) SELECT hex(zeroblob(1500)) FROM s").run(rows);
    const rep = startReplicator(config);
    const uploads = async (n) => {
      const end = Date.now() + 60_000;
      let status = rep.status();
      for (; status.total_syncs + status.total_errors < n; status = rep.status()) {
        if (Date.now() > end) throw new Error(JSON.stringify(status));
        await sleep(5);
      }
      return status;
    };
    await uploads(1);
    for (let i = 1; i <= commits; i++) {
      if (i === commits) await sleep(pause);
      const before = rep.status().total_syncs;
      db.exec('INSERT INTO t DEFAULT VALUES');
      await uploads(before + 1);
    }
    await sleep(300); // a compaction that is still running
    console.log(JSON.stringify(rep.stop()));
  `;
  const config = { dbs: [{ path: path.join(dir, 'app.sqlite3'), prefix, ...entry }], interval_ms: 10, ...options };
  const args = JSON.stringify([new URL('../index.mjs', import.meta.url).href, config.dbs[0].path, config, rows, commits, pause]);
  try {
    const run = spawn(process.execPath, ['--no-warnings', '--input-type=module', '-e', app, args], {
      env: { ...process.env, ...env },
      timeout: 120_000,
    });
    let [stdout, stderr] = ['', ''];
    run.stdout.on('data', (part) => (stdout += part));
    run.stderr.on('data', (part) => (stderr += part));
    const [status] = await once(run, 'close');
    assert.equal(status, 0, stderr);
    const list = await fetch(`${mockS3.endpoint}/node-test-bucket?list-type=2&prefix=${prefix}/ltx/`);
    const copy = path.join(dir, 'copy.sqlite3');
    pullToFile(prefix, copy);
    const backup = new DatabaseSync(copy);
    const saved = backup.prepare('SELECT count(*) AS n FROM t').get().n;
    backup.close();
    return {
      ...JSON.parse(stdout),
      said: stderr.split('\n').filter(Boolean),
      transactions: (await list.text()).split('<Key>').length - 1, // how far back the bucket goes
      saved,
    };
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
}

const newPrefix = () => `node-options/${crypto.randomUUID()}`;

test('A wrong address or number for /ready is no reason to have no backup', async () => {
  const nobody = 'nobody can ask for /metrics and /ready there: an address looks like 127.0.0.1:9100. The backup goes on, and this is tried again every second';
  await Promise.all([
    [{ metrics_addr: 9100 }, [`[litebucket] 9100: ${nobody}`]],
    [{ metrics_addr: false }, []],
    [{ metrics_addr: null, max_lag_secs: null }, []],
    [{ metrics_addr: '127.0.0.1:0', max_lag_secs: '30' }, []],
    [{ metrics_addr: '127.0.0.1:0', max_lag_secs: 'soon' }, ['[litebucket] "max_lag_secs" has no effect, because "soon" is no whole number of seconds. 60 counts']],
  ].map(async ([options, said]) => {
    const end = await replicate(newPrefix(), options, { commits: 3 });
    assert.deepEqual([end.transactions, end.said], [4, said], JSON.stringify(options));
  }));
});

// Apps may have them, and they have never done anything. An upgrade must not switch them on.
test('Three old names stay without effect, whatever else is set, and a line names the one that works', async () => {
  const works = { checkpoint_threshold_pages: 'checkpoint_pages', compact_every_txids: 'compact_every', retain_duration_secs: 'retain_hours' };
  const counts = (end) => [end.total_syncs, end.total_checkpoints, end.total_compactions, end.transactions];
  const lines = (options) =>
    Object.keys(works).filter((name) => options[name] != null).map((name) => {
      const value = name === 'retain_duration_secs' ? options[name] / 3600 : options[name];
      const same = Number.isInteger(value) && value >= 0 ? `: ${value}` : '';
      const instead = options[works[name]] == null ? `Use "${works[name]}"${same}` : `"${works[name]}" counts`;
      return `[litebucket] "${name}" has no effect, as before. ${instead}`;
    });
  const plain = await replicate(newPrefix(), {}, { commits: 12 });
  assert.deepEqual([counts(plain), plain.said], [[13, 0, 0, 13], []]);
  const same = async (options) => {
    const end = await replicate(newPrefix(), options, { commits: 12 });
    assert.deepEqual([counts(end), end.said], [counts(plain), lines(options)], JSON.stringify(options));
  };
  assert.deepEqual(lines({ retain_duration_secs: 2_592_000 }), ['[litebucket] "retain_duration_secs" has no effect, as before. Use "retain_hours": 720']);
  await Promise.all([
    { retain_duration_secs: 2_592_000 },
    { checkpoint_threshold_pages: 1 },
    { checkpoint_threshold_pages: 0 },
    { compact_every_txids: 1 },
    { retain_duration_secs: 0 },
    { checkpoint_threshold_pages: '1', compact_every_txids: 1.5, retain_duration_secs: -1 },
    { checkpoint_threshold_pages: 1, compact_every_txids: 1, retain_duration_secs: 0 },
    { checkpoint_threshold_pages: null, compact_every_txids: null, retain_duration_secs: null },
  ].map(same));

  // Beside the names that work, these count, and no line says to change them.
  const both = { checkpoint_pages: 1000, checkpoint_threshold_pages: 1, compact_every: 64, compact_every_txids: 1, retain_hours: 168, retain_duration_secs: 0 };
  const end = await replicate(newPrefix(), both, { commits: 12 });
  assert.deepEqual([counts(end), end.said], [counts(plain), [
    '[litebucket] "checkpoint_threshold_pages" has no effect, as before. "checkpoint_pages" counts',
    '[litebucket] "compact_every_txids" has no effect, as before. "compact_every" counts',
    '[litebucket] "retain_duration_secs" has no effect, as before. "retain_hours" counts',
  ]]);
  const working = async (options, counter) => {
    const end = await replicate(newPrefix(), options, { commits: 12 });
    assert.ok(end[counter] > 0, `${JSON.stringify(options)}: ${end[counter]} ${counter}`);
    assert.deepEqual(end.said, lines(options));
  };
  await Promise.all([
    working({ checkpoint_pages: 4, checkpoint_threshold_pages: 0 }, 'total_checkpoints'),
    working({ compact_every: 4, compact_every_txids: 0 }, 'total_compactions'),
  ]);
  // All commits but the last are 2 s old when the last compaction looks for what may go.
  const kept = async (options, env, all, instead, ...others) => {
    const often = { compact_every: 1, retain_txids: 1, ...options };
    const end = await replicate(newPrefix(), often, { commits: 8, pause: 2_000, env });
    const what = `${JSON.stringify(options)} ${JSON.stringify(env)}: ${end.transactions} of 9 transactions left`;
    assert.equal(end.transactions === 9, all, what);
    assert.equal(end.saved, 9, what);
    assert.deepEqual(end.said.toSorted(), [`[litebucket] "retain_duration_secs" has no effect, as before. ${instead}`, ...others].toSorted(), what);
  };
  await Promise.all([
    kept({ retain_duration_secs: 0 }, {}, true, 'Use "retain_hours": 0'), // 7 days
    // `retain_hours` would beat the variable, so no line may say to set it.
    kept({ retain_duration_secs: 86_400 }, { LITEBUCKET_RETAIN_HOURS: '2160' }, true, 'LITEBUCKET_RETAIN_HOURS counts'),
    kept({ retain_duration_secs: 600 }, { LITEBUCKET_RETAIN_HOURS: ' 0 ' }, false, 'LITEBUCKET_RETAIN_HOURS counts'),
    kept({ retain_duration_secs: 86_400 }, { LITEBUCKET_RETAIN_HOURS: '90 days' }, true, 'Use "retain_hours": 24', // 7 days
      "[litebucket] LITEBUCKET_RETAIN_HOURS is '90 days', and that isn't a whole number. So it counts as not set: `replicate` keeps 168 hours, and an app with its database in the bucket the last 32 commits"),
    kept({ retain_duration_secs: 600, retain_hours: 0 }, { LITEBUCKET_RETAIN_HOURS: '720' }, false, '"retain_hours" counts'),
  ]);
});

test('An option that the replicator does not know is named on stderr, and stops nothing', async () => {
  const known = { tenants_dir: null, prefix_root: 'tenants', per_tenant_key: false, lock_file: null, auto_restore: true, max_workers: 8, retain_txids: 32, once: false };
  assert.deepEqual((await replicate(newPrefix(), known, { entry: { tenant_key_id: null } })).said, []);

  const typos = { checkpoint_page: 'secret-1', 'a\nb': 'secret-2' };
  const end = await replicate(newPrefix(), typos, { entry: { tenant_key: 'secret-3' }, commits: 2 });
  assert.equal(end.saved, 3);
  assert.equal(end.said.length, 1, end.said.join('\n'));
  for (const name of ['"checkpoint_page"', '"a\\nb"', 'dbs[0]."tenant_key"']) assert.ok(end.said[0].includes(name), end.said[0]);
  assert.ok(!end.said[0].includes('secret'), end.said[0]);

  const many = Object.fromEntries(Array.from({ length: 5_000 }, (_, i) => [`option_${i}`, i]));
  const [line, ...more] = (await replicate(newPrefix(), many)).said;
  assert.ok(more.length === 0 && line.length < 4_000, `${line.length} characters`); // a pipe takes that in one piece
});

test('Only replace_larger_backup: true replaces a backup by a much smaller database', async () => {
  const prefix = newPrefix();
  assert.equal((await replicate(prefix, {}, { rows: 300 })).saved, 300);
  const off = (name) => `"${name}" has no effect, as before. "replace_larger_backup": true`;
  for (const [options, ...lines] of [
    [{}],
    [{ replace_larger_backup: false, force_overwrite: false, allow_destructive_shrink: false }],
    [{ replace_larger_backup: null, force_overwrite: null, allow_destructive_shrink: null }],
    [{ replace_larger_backup: 'true' }, `"replace_larger_backup" has no effect, because it isn't true`],
    [{ replace_larger_backup: 1 }, `"replace_larger_backup" has no effect, because it isn't true`],
    // These may be in a config, because they did nothing. An upgrade must not switch them on.
    [{ force_overwrite: true }, off('force_overwrite')],
    [{ allow_destructive_shrink: true, force_overwrite: true }, off('allow_destructive_shrink'), off('force_overwrite')],
  ]) {
    const { said, saved } = await replicate(prefix, options);
    const what = `${JSON.stringify(options)}: ${said.join('\n')}`;
    assert.equal(saved, 300, what);
    assert.equal(said.length, lines.length + 1, what);
    for (const [i, line] of [...lines, 'refusing to overwrite'].entries()) assert.ok(said[i].includes(line), what);
  }
  const { said, saved } = await replicate(prefix, { replace_larger_backup: true });
  assert.equal(saved, 1);
  assert.equal(said.length, 2, said.join('\n'));
  assert.ok(said[0].includes('"replace_larger_backup" (--force-overwrite) is on'), said[0]);
  assert.ok(said[1].includes('THIS BACKUP IS BEING REPLACED') && said[1].includes(`litebucket pull --prefix '${prefix}' --txid `), said[1]);
});

test('replace_larger_backup counts for every database of the start, and keeps the key of each tenant', () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'lb-node-force-'));
  const root = newPrefix();
  // Each in a process of its own, so that no page is still in memory.
  const node = (code, ...args) => {
    const head = `
      import fs from 'node:fs';
      import { DatabaseSync } from 'node:sqlite';
      import { openDatabase, startReplicator } from ${JSON.stringify(new URL('../index.mjs', import.meta.url).href)};
      const args = process.argv.slice(1).map((arg) => JSON.parse(arg));`;
    const run = spawnSync(process.execPath, ['--no-warnings', '--input-type=module', '-e', head + code, ...args.map((a) => JSON.stringify(a))], {
      encoding: 'utf8',
      env: { ...process.env, LITEBUCKET_ENCRYPTION_KEY: '7'.repeat(64) },
      timeout: 120_000,
    });
    assert.equal(run.status, 0, run.stderr);
    return JSON.parse(run.stdout);
  };
  // `path`, prefix and key: two in `dbs`, two in `tenants_dir`
  const all = [
    [path.join(dir, 'main.sqlite3'), `${root}/main`, undefined],
    [path.join(dir, 'shop.sqlite3'), `${root}/shop`, 'shop-key'],
    [path.join(dir, 'tenants', 'a.sqlite3'), `${root}/tenants/a`, 'a'],
    [path.join(dir, 'tenants', 'b.sqlite3'), `${root}/tenants/b`, 'b'],
  ];
  const dbs = all.slice(0, 2).map(([file, prefix, key]) => ({ path: file, prefix, tenant_key_id: key }));
  const config = { dbs, tenants_dir: path.join(dir, 'tenants'), prefix_root: `${root}/tenants`, per_tenant_key: true, once: true };
  const replicate = (rows, options = {}) => node(`
    const [files, rows, config] = args;
    for (const file of files) {
      if (rows) for (const end of ['', '-wal', '-shm', '-litebucket-pos.json']) fs.rmSync(file + end, { force: true });
      const db = new DatabaseSync(file);
      db.exec('PRAGMA journal_mode = WAL; CREATE TABLE IF NOT EXISTS t (id INTEGER PRIMARY KEY, x TEXT)');
      for (let i = 0; i < (rows || 1); i++) db.exec('INSERT INTO t (x) VALUES (hex(zeroblob(1500)))');
      db.close();
    }
    const rep = startReplicator(config);
    while (!rep.status().finished) await new Promise((r) => setTimeout(r, 20));
    console.log(JSON.stringify(rep.stop()));`, all.map(([file]) => file), rows, { ...config, ...options }).total_errors;
  const read = (key, pinTxid) => node(`
    console.log(JSON.stringify(args[0].map(([prefix, tenantKeyId]) => {
      try {
        const db = openDatabase(prefix, { readOnly: true, diskCacheMb: 0, tenantKeyId, pinTxid: args[1] ?? undefined });
        return db.prepare('SELECT count(*) AS n FROM t').get().n;
      } catch { return 'unreadable'; }
    })));`, all.map(([, prefix, own]) => [prefix, key(own)]), pinTxid ?? null);
  const own = (key) => key;
  try {
    fs.mkdirSync(path.join(dir, 'tenants'));
    assert.equal(replicate(100), 0);
    assert.equal(replicate(0), 0); // one more row
    assert.deepEqual(read(own), [101, 101, 101, 101]);
    assert.equal(replicate(1), 4);
    assert.deepEqual(read(own), [101, 101, 101, 101], 'refused');

    assert.equal(replicate(1, { replace_larger_backup: true }), 0);
    assert.deepEqual(read(own), [1, 1, 1, 1]);
    assert.deepEqual(read(own, 2), [101, 101, 101, 101], 'the state before');
    assert.deepEqual(read(() => undefined), [1, 'unreadable', 'unreadable', 'unreadable'], 'with the main key');
    assert.equal(replicate(0, { compact_every: 1 }), 0); // it goes on without the option, and compacts
    assert.deepEqual(read(own), [2, 2, 2, 2]);
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});
