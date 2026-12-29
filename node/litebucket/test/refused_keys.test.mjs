// With a wrong key, S3 sends back whose it was and the whole text that was signed, and the session token is in there. An app hands its
// errors on to an error tracker, so nothing of that may be in them.
import test from 'node:test';
import assert from 'node:assert/strict';
import path from 'node:path';
import os from 'node:os';
import { spawn } from 'node:child_process';
import { once } from 'node:events';

import { lastError, load, openDatabase, prefixExists, pullToFile } from '../index.mjs';

const KEY = 'AKIAMADEUPKEYID';
const TOKEN = 'FwoGZXIvYXdzEBYaDMADEUPmadeupTOKENmadeUPmade';

// In a process of its own: while SQLite waits, nothing else runs in this one.
const refuses = `require('node:http').createServer((req, res) => {
  req.resume().on('end', () => {
    res.statusCode = 403;
    res.end('<Error><Code>SignatureDoesNotMatch</Code><Message>S3 says no.</Message><AWSAccessKeyId>${KEY}</AWSAccessKeyId>'
      + '<Token-0>${TOKEN}</Token-0><CanonicalRequest>' + req.rawHeaders.join('\\n') + '</CanonicalRequest></Error>');
  });
}).listen(0, '127.0.0.1', function () { console.log(this.address().port); });`;

test('no key of ours is in an error', async (t) => {
  const server = spawn(process.execPath, ['-e', refuses], { stdio: ['ignore', 'pipe', 'inherit'] });
  t.after(() => server.kill('SIGKILL'));
  const [port] = await once(server.stdout, 'data');
  Object.assign(process.env, {
    AWS_ENDPOINT_URL: `http://127.0.0.1:${String(port).trim()}`, AWS_REGION: 'us-east-1', AWS_USE_PATH_STYLE_ENDPOINT: 'true',
    LITEBUCKET_BUCKET: 'bucket', AWS_ACCESS_KEY_ID: KEY, AWS_SECRET_ACCESS_KEY: 'made up', AWS_SESSION_TOKEN: TOKEN,
  });
  load();
  const fails = {
    'a question': () => prefixExists('shop'),
    'a copy': () => pullToFile('shop', path.join(os.tmpdir(), `lb-refused-${process.pid}.db`)),
    'a query': () => openDatabase('shop').exec('CREATE TABLE t (id)'),
  };
  for (const [what, run] of Object.entries(fails)) {
    let error;
    assert.throws(run, (thrown) => (error = thrown) instanceof Error, what);
    const text = `${error.stack} ${JSON.stringify(error)} ${what === 'a query' ? lastError() : ''}`;
    assert.ok(text.includes('<Code>SignatureDoesNotMatch</Code><Message>S3 says no.</Message>'), `${what}: ${text}`);
    for (const ours of [KEY, TOKEN, 'x-amz-', 'CanonicalRequest']) assert.ok(!text.includes(ours), `${what} has ${ours} in it: ${text}`);
  }
});
