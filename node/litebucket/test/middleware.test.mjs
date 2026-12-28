import test from 'node:test';
import assert from 'node:assert/strict';
import path from 'node:path';
import crypto from 'node:crypto';
import { spawn } from 'node:child_process';
import { fileURLToPath } from 'node:url';

import { createFetchWriteForwarding, createWriteForwardingMiddleware, validatePeerOrigin } from '../middleware.mjs';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const indexUrl = new URL('../index.mjs', import.meta.url).href;
const mwUrl = new URL('../middleware.mjs', import.meta.url).href;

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

function startReplicaProcess(envOverrides) {
  const script = `
    import http from 'node:http';
    import { openDatabase } from ${JSON.stringify(indexUrl)};
    import { createWriteForwardingMiddleware } from ${JSON.stringify(mwUrl)};

    const prefix = process.env.TEST_PREFIX;
    const db = openDatabase(prefix, { sync: 'strict', diskCacheMb: 0, writeLease: true });
    db.exec('PRAGMA busy_timeout = 10000');
    if (process.env.TEST_INIT_SCHEMA === '1') {
      db.exec('CREATE TABLE IF NOT EXISTS items (id INTEGER PRIMARY KEY AUTOINCREMENT, body TEXT NOT NULL)');
    }

    const server = http.createServer();
    server.listen(0, '127.0.0.1', () => {
      const { port } = server.address();
      const selfUrl = 'http://127.0.0.1:' + port;
      process.env.LITEBUCKET_ADVERTISE_ADDR = selfUrl;

      const mw = createWriteForwardingMiddleware({
        prefix,
        forwardSecret: 'test-cluster-secret',
        ownerResolver: () => process.env.TEST_PEER_OWNER || null,
        timeoutMs: 1500,
      });

      server.on('request', async (req, res) => {
        await mw(req, res, async () => {
          if (req.method === 'GET' && req.url === '/items') {
            const rows = db.prepare('SELECT id, body FROM items ORDER BY id').all();
            res.setHeader('content-type', 'application/json');
            res.end(JSON.stringify({ node: process.env.TEST_NODE_NAME, rows }));
            return;
          }
          if (req.method === 'POST' && req.url === '/items') {
            let raw = req.rawBody;
            if (!raw) {
              const chunks = [];
              for await (const c of req) chunks.push(c);
              raw = Buffer.concat(chunks);
            }
            const parsed = JSON.parse(raw.toString('utf8'));
            db.prepare('INSERT INTO items (body) VALUES (?)').run(parsed.body);
            if (process.env.TEST_NODE_NAME === 'primary' && parsed.body === 'too-slow') await new Promise((soon) => { setTimeout(soon, 2500); });
            if (process.env.TEST_NODE_NAME === 'primary' && parsed.body === 'dies-while-it-answers') {
              res.writeHead(201, { 'content-length': 100 });
              res.write('half', () => process.kill(process.pid, 'SIGKILL'));
              return;
            }
            res.statusCode = 201;
            res.setHeader('content-type', 'application/json');
            res.end(JSON.stringify({ writtenBy: process.env.TEST_NODE_NAME, body: parsed.body }));
            return;
          }
          res.statusCode = 404;
          res.end('not found');
        });
      });

      process.stdout.write('LISTENING ' + selfUrl + '\\n');
    });

    process.on('SIGTERM', () => {
      try { db.close(); } catch {}
      server.closeAllConnections?.();
      server.close(() => process.exit(0));
      setTimeout(() => process.exit(0), 200).unref();
    });
  `;

  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, ['--input-type=module', '-e', script], {
      env: { ...process.env, ...envOverrides },
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    let settled = false;
    let buf = '';
    let errBuf = '';
    child.stdout.on('data', (chunk) => {
      buf += chunk.toString();
      const line = buf.split('\n').find((l) => l.startsWith('LISTENING '));
      if (line && !settled) {
        settled = true;
        resolve({
          url: line.slice('LISTENING '.length).trim(),
          child,
          kill: (sig = 'SIGTERM') =>
            new Promise((r) => {
              if (child.exitCode !== null || child.signalCode !== null) return r();
              child.once('exit', () => r());
              child.kill(sig);
            }),
        });
      }
    });
    child.stderr.on('data', (d) => {
      errBuf += d.toString();
      process.stderr.write(d);
    });
    child.once('exit', (code, signal) => {
      if (!settled) {
        settled = true;
        reject(new Error(`replica exited prematurely (code=${code} signal=${signal}): ${errBuf}`));
      }
    });
    child.once('error', (err) => {
      if (!settled) {
        settled = true;
        reject(err);
      }
    });
  });
}

test('validatePeerOrigin blocks SSRF metadata hosts and userinfo injection', () => {
  assert.equal(validatePeerOrigin('http://127.0.0.1:3000'), 'http://127.0.0.1:3000');
  assert.equal(validatePeerOrigin('http://169.254.169.254/latest'), null);
  assert.equal(validatePeerOrigin('http://metadata.google.internal'), null);
  assert.equal(validatePeerOrigin('http://user:pass@127.0.0.1:3000'), null);
  assert.equal(validatePeerOrigin('file:///etc/passwd'), null);
});

test('Live 2-process Node Primary + Standby cluster: write forwarding, _lb_txid RYW, and zero-502 SIGKILL failover', async () => {
  const mockS3 = await startMockS3();
  const prefix = `node-mw/${crypto.randomUUID()}`;
  const commonEnv = {
    LITEBUCKET_BUCKET: 'node-mw-bucket',
    AWS_ACCESS_KEY_ID: 'testkey',
    AWS_SECRET_ACCESS_KEY: 'testsecret',
    AWS_REGION: 'us-east-1',
    AWS_ENDPOINT_URL: mockS3.endpoint,
    AWS_USE_PATH_STYLE_ENDPOINT: 'true',
    LITEBUCKET_WRITE_LEASE_TTL_MS: '1500',
    TEST_PREFIX: prefix,
  };

  let primary;
  let standby;
  try {
    primary = await startReplicaProcess({
      ...commonEnv,
      TEST_NODE_NAME: 'primary',
      TEST_INIT_SCHEMA: '1',
    });

    standby = await startReplicaProcess({
      ...commonEnv,
      TEST_NODE_NAME: 'standby',
      TEST_PEER_OWNER: primary.url,
    });

    // 1. POST directly to STANDBY -> transparently forwarded to PRIMARY!
    const postRes = await fetch(`${standby.url}/items`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ body: 'written-via-standby-forward' }),
      signal: AbortSignal.timeout(15000),
    });
    assert.equal(postRes.status, 201, `step 1 failed: ${await postRes.clone().text()}`);
    const postJson = await postRes.json();
    assert.equal(postJson.writtenBy, 'primary');
    const setCookie = postRes.headers.get('set-cookie') || '';
    assert.match(setCookie, /_lb_txid=/);

    // 2. Immediate GET on STANDBY with `_lb_txid` cookie -> instant read-your-writes!
    const cookieVal = setCookie.split(';')[0];
    const getRes = await fetch(`${standby.url}/items`, {
      headers: { cookie: cookieVal },
      signal: AbortSignal.timeout(15000),
    });
    assert.equal(getRes.status, 200);
    const getJson = await getRes.json();
    assert.equal(getJson.node, 'standby');
    assert.equal(getJson.rows.length, 1);
    assert.equal(getJson.rows[0].body, 'written-via-standby-forward');

    // 3. The primary has written, but its answer is missing. Written here as well, the row would be there twice.
    for (const [body, status] of [['too-slow', 504], ['dies-while-it-answers', 502]]) {
      const res = await fetch(`${standby.url}/items`, { method: 'POST', body: JSON.stringify({ body }), signal: AbortSignal.timeout(15000) });
      assert.deepEqual([res.status, (await res.text()).includes('may have been done')], [status, true], body);
    }

    // 4. The primary is dead now, so it can't be reached, and the next POST is done on the standby
    await primary.kill('SIGKILL');
    const failoverRes = await fetch(`${standby.url}/items`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ body: 'survived-primary-sigkill' }),
      signal: AbortSignal.timeout(25000),
    });
    assert.equal(failoverRes.status, 201, `step 4 failed: ${await failoverRes.clone().text()}`);
    const failoverJson = await failoverRes.json();
    assert.equal(failoverJson.writtenBy, 'standby');

    // 5. Each row is there once.
    const finalRes = await fetch(`${standby.url}/items`, { signal: AbortSignal.timeout(15000) });
    const finalJson = await finalRes.json();
    assert.deepEqual(finalJson.rows.map((row) => row.body), ['written-via-standby-forward', 'too-slow', 'dies-while-it-answers', 'survived-primary-sigkill']);
  } finally {
    if (standby) await standby.kill();
    if (primary) await primary.kill();
    await mockS3.close();
  }
});

test('overlay requests stay local in HTTP and Fetch middleware', async () => {
  const original = process.env.DATABASE_URL;
  try {
    process.env.DATABASE_URL = 'litebucket://prod/main?txid=9&overlay=/tmp/work.lbo';
    const options = { ownerResolver: () => assert.fail('unexpected production owner lookup') };
    const next = () => 'local';
    assert.equal(await createWriteForwardingMiddleware(options)({ method: 'POST' }, {}, next), 'local');
    assert.equal(await createFetchWriteForwarding(next, options)({ method: 'POST' }), 'local');
  } finally {
    if (original === undefined) delete process.env.DATABASE_URL;
    else process.env.DATABASE_URL = original;
  }
});
