import http from 'node:http';
import crypto from 'node:crypto';
import fs from 'node:fs';

const objects = new Map();
// A bucket whose name begins with "missing" isn't there until somebody creates it.
const created = new Set();
const PUT_MS = Number(process.env.MOCK_S3_PUT_MS || 0);

function makeEtag(buf) {
  return `"${crypto.createHash('md5').update(buf).digest('hex')}"`;
}

function xmlEscape(s) {
  return s.replaceAll('&', '&amp;').replaceAll('<', '&lt;').replaceAll('>', '&gt;');
}

// An outage: from one SIGUSR2 to the next, every request gets a 503.
let away = false;
process.on('SIGUSR2', () => { away = !away; });

const server = http.createServer(async (req, res) => {
  if (away) {
    res.writeHead(503);
    res.end();
    return;
  }
  const url = new URL(req.url, 'http://127.0.0.1');
  const pathname = decodeURIComponent(url.pathname).replace(/^\/+/, '');
  const slashIdx = pathname.indexOf('/');
  const bucket = slashIdx === -1 ? pathname : pathname.slice(0, slashIdx);
  const key = slashIdx === -1 ? '' : pathname.slice(slashIdx + 1);
  const fullKey = `${bucket}/${key}`;

  if (bucket.startsWith('missing') && !created.has(bucket)) {
    if (!key && req.method === 'PUT') {
      created.add(bucket);
    } else {
      req.resume();
      res.writeHead(404);
      res.end("<Error><Code>NoSuchBucket</Code><Message>It isn't there.</Message></Error>");
      return;
    }
  }

  if (!key) {
    if (req.method === 'PUT' || req.method === 'HEAD') {
      res.writeHead(200);
      res.end();
      return;
    }
    if (req.method === 'GET' && url.searchParams.get('list-type') === '2') {
      const prefix = url.searchParams.get('prefix') || '';
      const startAfter = url.searchParams.get('start-after') || '';
      const items = [];
      for (const [k, v] of objects.entries()) {
        if (!k.startsWith(`${bucket}/`)) continue;
        const rel = k.slice(bucket.length + 1);
        if (rel.startsWith(prefix) && (!startAfter || rel > startAfter)) {
          items.push({ key: rel, size: v.body.length, etag: v.etag, lm: v.lastModified });
        }
      }
      items.sort((a, b) => (a.key < b.key ? -1 : a.key > b.key ? 1 : 0));
      const contents = items
        .map(
          (i) =>
            `<Contents><Key>${xmlEscape(i.key)}</Key><LastModified>${i.lm}</LastModified><ETag>${xmlEscape(
              i.etag
            )}</ETag><Size>${i.size}</Size></Contents>`
        )
        .join('');
      const xml = `<?xml version="1.0" encoding="UTF-8"?><ListBucketResult><Name>${xmlEscape(
        bucket
      )}</Name><Prefix>${xmlEscape(prefix)}</Prefix><KeyCount>${items.length}</KeyCount><IsTruncated>false</IsTruncated>${contents}</ListBucketResult>`;
      res.writeHead(200, { 'Content-Type': 'application/xml' });
      res.end(xml);
      return;
    }
  }

  if (req.method === 'PUT') {
    const copySource = req.headers['x-amz-copy-source'];
    const chunks = [];
    for await (const c of req) chunks.push(c);
    let body = Buffer.concat(chunks);

    if (copySource) {
      const srcFull = decodeURIComponent(String(copySource)).replace(/^\/+/, '');
      const src = objects.get(srcFull);
      if (!src) {
        res.writeHead(404);
        res.end('<Error><Code>NoSuchKey</Code></Error>');
        return;
      }
      body = Buffer.from(src.body);
    }
    if (PUT_MS) await new Promise((done) => setTimeout(done, PUT_MS));
    // As long as this file is there, no commit gets in.
    if (process.env.MOCK_S3_REFUSES && key.includes('/ltx/') && fs.existsSync(process.env.MOCK_S3_REFUSES)) {
      res.writeHead(503);
      res.end('<Error><Code>SlowDown</Code></Error>');
      return;
    }

    const existing = objects.get(fullKey);
    const ifNoneMatch = req.headers['if-none-match'];
    const ifMatch = req.headers['if-match'];

    if (ifNoneMatch === '*' && existing) {
      res.writeHead(412);
      res.end('<Error><Code>PreconditionFailed</Code></Error>');
      return;
    }
    if (
      ifMatch &&
      (!existing || existing.etag.replaceAll('"', '') !== String(ifMatch).replaceAll('"', ''))
    ) {
      res.writeHead(412);
      res.end('<Error><Code>PreconditionFailed</Code></Error>');
      return;
    }

    const etag = makeEtag(body);
    const lastModified = new Date().toUTCString();
    objects.set(fullKey, { body, etag, lastModified });

    if (copySource) {
      res.writeHead(200, { 'Content-Type': 'application/xml', ETag: etag });
      res.end(
        `<?xml version="1.0" encoding="UTF-8"?><CopyObjectResult><ETag>${xmlEscape(etag)}</ETag></CopyObjectResult>`
      );
    } else {
      res.writeHead(200, { ETag: etag });
      res.end();
    }
    return;
  }

  if (req.method === 'GET' || req.method === 'HEAD') {
    const obj = objects.get(fullKey);
    if (!obj) {
      res.writeHead(404);
      res.end('<Error><Code>NoSuchKey</Code></Error>');
      return;
    }
    const inm = req.headers['if-none-match'];
    if (inm && inm.replaceAll('"', '') === obj.etag.replaceAll('"', '')) {
      res.writeHead(304, { ETag: obj.etag });
      res.end();
      return;
    }

    const range = req.headers.range;
    if (range && req.method === 'GET') {
      const m = /^bytes=(\d+)-(\d*)$/.exec(String(range));
      if (m) {
        const start = Number(m[1]);
        const end = m[2] ? Math.min(Number(m[2]), obj.body.length - 1) : obj.body.length - 1;
        const slice = obj.body.subarray(start, end + 1);
        res.writeHead(206, {
          ETag: obj.etag,
          'Content-Length': String(slice.length),
          'Content-Range': `bytes ${start}-${end}/${obj.body.length}`,
        });
        res.end(slice);
        return;
      }
    }

    res.writeHead(200, { ETag: obj.etag, 'Content-Length': String(obj.body.length) });
    if (req.method === 'HEAD') {
      res.end();
    } else {
      res.end(obj.body);
    }
    return;
  }

  if (req.method === 'DELETE') {
    objects.delete(fullKey);
    res.writeHead(204);
    res.end();
    return;
  }

  res.writeHead(405);
  res.end();
});

server.listen(0, '127.0.0.1', () => {
  const { port } = server.address();
  process.stdout.write(`READY http://127.0.0.1:${port}\n`);
});

process.on('SIGTERM', () => {
  server.closeAllConnections?.();
  server.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 200).unref();
});
