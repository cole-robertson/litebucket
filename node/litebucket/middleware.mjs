import crypto from 'node:crypto';
import http from 'node:http';
import https from 'node:https';
import net from 'node:net';
import tls from 'node:tls';
import {
  librarysName,
  same,
  refusalOf,
  sayOnce,
  effectiveTxid,
  catchUpToTxid,
  catchUpPrefix,
  writeOwnerAddr,
  writeOwnerAddrOrProbe,
  invalidateCachedOwner,
  notifyRemoteCommit,
} from './index.mjs';

// A speculative request must never be proxied to the live write owner.
function localExecution() {
  return process.env.LITEBUCKET_SPECULATIVE === '1' ||
    /^litebucket:\/\/[^?]+\?(?:[^&]*&)*overlay=/i.test(process.env.DATABASE_URL ?? '');
}

const MUTATING_METHODS = new Set(['POST', 'PUT', 'PATCH', 'DELETE']);
const HOP_BY_HOP = new Set([
  'connection',
  'keep-alive',
  'proxy-authenticate',
  'proxy-authorization',
  'te',
  'trailer',
  'trailers',
  'transfer-encoding',
  'upgrade',
  'content-length',
  'host',
]);
const METADATA_HOSTS = new Set([
  'metadata.google.internal',
  'metadata.goog',
  'metadata',
  '169.254.169.254',
  '169.254.170.2',
  'fd00:ec2::254',
]);
const FORWARD_SECRET_ENV_KEYS = [
  'LITEBUCKET_FORWARD_SECRET',
  'LITEBUCKET_ENCRYPTION_KEY',
  'LITEBUCKET_SECRET_ACCESS_KEY',
  'S3_SECRET_ACCESS_KEY',
  'LITESTREAM_SECRET_ACCESS_KEY',
  'FILESYSTEM_SECRET_ACCESS_KEY',
  'AWS_SECRET_ACCESS_KEY',
  'SECRET_KEY_BASE',
];
export const COMMIT_NOTIFY_PATH = '/_litebucket/notify';
const NO_ANSWER = 'The server that writes gave no answer. This may have been done or not, so look before you send it again.';

function resolveForwardSecret(explicit) {
  if (explicit && String(explicit).trim()) return String(explicit).trim();
  for (const key of FORWARD_SECRET_ENV_KEYS) {
    const v = process.env[key];
    if (v && v.trim()) return v.trim();
  }
  return '';
}

function hmacHex(secret, message) {
  return crypto.createHmac('sha256', secret).update(message).digest('hex');
}

function timingSafeHexEq(a, b) {
  if (typeof a !== 'string' || typeof b !== 'string' || a.length !== b.length) return false;
  try {
    return crypto.timingSafeEqual(Buffer.from(a, 'utf8'), Buffer.from(b, 'utf8'));
  } catch {
    return false;
  }
}

export function validatePeerOrigin(rawUrl) {
  let u;
  try {
    u = new URL(rawUrl);
  } catch {
    return null;
  }
  if (u.protocol !== 'http:' && u.protocol !== 'https:') return null;
  if (u.username || u.password) return null;
  const host = u.hostname.toLowerCase();
  if (METADATA_HOSTS.has(host)) return null;
  if (host.startsWith('::ffff:169.254.')) return null;

  const allowed = process.env.LITEBUCKET_ALLOWED_PEERS;
  if (allowed && allowed.trim()) {
    const entries = allowed
      .split(',')
      .map((s) => s.trim().toLowerCase())
      .filter(Boolean);
    const origin = u.origin.toLowerCase();
    const ok = entries.some((e) => e === host || e === origin || host.endsWith(`.${e}`));
    if (!ok) return null;
  }
  return u.origin;
}

function signLoopToken(secret, tsSec) {
  const payload = `lb-fwd:${tsSec}`;
  return `${tsSec}.${hmacHex(secret, payload)}`;
}

function verifyLoopToken(secret, token) {
  if (!token || !secret) return false;
  const parts = String(token).split('.');
  if (parts.length !== 2) return false;
  const ts = Number(parts[0]);
  if (!Number.isFinite(ts)) return false;
  if (Math.abs(Math.floor(Date.now() / 1000) - ts) > 60) return false;
  return timingSafeHexEq(parts[1], hmacHex(secret, `lb-fwd:${ts}`));
}

function signNotifyHeader(secret, prefix, txid, tsSec) {
  return `${tsSec}.${hmacHex(secret, `lb-notify:${prefix}:${txid}:${tsSec}`)}`;
}

function verifyNotifyHeader(secret, headerVal, prefix, txid) {
  if (!secret || !headerVal) return false;
  const parts = String(headerVal).split('.');
  if (parts.length !== 2) return false;
  const ts = Number(parts[0]);
  if (!Number.isFinite(ts)) return false;
  if (Math.abs(Math.floor(Date.now() / 1000) - ts) > 60) return false;
  return timingSafeHexEq(parts[1], hmacHex(secret, `lb-notify:${prefix}:${txid}:${ts}`));
}

function signRywCookie(secret, prefix, txid) {
  const payload = `${prefix}:${txid}`;
  return `${encodeURIComponent(payload)}.${hmacHex(secret, `lb-ryw:${payload}`).slice(0, 32)}`;
}

function parseRywCookie(secret, cookieHeader, expectedPrefix) {
  if (!cookieHeader || !secret) return null;
  for (const part of String(cookieHeader).split(';')) {
    const [k, ...rest] = part.trim().split('=');
    if (k !== '_lb_txid') continue;
    const raw = rest.join('=');
    const dot = raw.lastIndexOf('.');
    if (dot <= 0) continue;
    const encodedPayload = raw.slice(0, dot);
    const sig = raw.slice(dot + 1);
    let payload;
    try {
      payload = decodeURIComponent(encodedPayload);
    } catch {
      continue;
    }
    const expectedSig = hmacHex(secret, `lb-ryw:${payload}`).slice(0, 32);
    if (!timingSafeHexEq(sig, expectedSig)) continue;
    const colon = payload.lastIndexOf(':');
    if (colon <= 0) continue;
    const pfx = payload.slice(0, colon);
    const txid = Number(payload.slice(colon + 1));
    if (expectedPrefix && same(pfx) !== expectedPrefix) continue; // v0.8.1 and older signed the text that the app gave, and so do we
    if (Number.isFinite(txid) && txid > 0) return { prefix: same(pfx), txid };
  }
  return null;
}

function resolveOwner(given, prefix, customResolver) {
  if (typeof customResolver === 'function') return customResolver(given);
  const cached = writeOwnerAddr(prefix || null);
  if (cached) return cached;
  if (prefix) return writeOwnerAddrOrProbe(prefix);
  return null;
}

/** Another server says that it has committed. Up to v0.8.1, it may say so for a name with a slash too many. */
function notified(prefix, txid) {
  try {
    return notifyRemoteCommit(librarysName(prefix), txid);
  } catch (error) {
    if (refusalOf(error)) return false;
    throw error;
  }
}

/** Our own headers are only said by us. A client's could name another server as the one that wants to hear of commits. `:` is HTTP/2's. */
const notPassedOn = (header) => HOP_BY_HOP.has(header.toLowerCase()) || /^(:|x-litebucket-)/i.test(header);

const BODY_IS_GONE =
  "LiteBucket couldn't forward this request: its body was read before. Put LiteBucket's middleware in front of express.json() and " +
  'everything else that reads a body, or keep it in req.rawBody, as a Buffer.';

/** What may be asked of the other server: a path that begins with exactly one slash. */
const isPath = (path) => /^\/(?![/\\])/.test(path) && !/[\u0000-\u001f\u007f]/.test(path);

const plain = (status, text) => ({ status, headers: new Headers({ 'content-type': 'text/plain' }), body: Buffer.from(text) });

/** A connection to the other server, or `null`. It isn't asked anything yet, so the app here can still do the write. */
function connect(origin, timeoutMs) {
  return new Promise((done) => {
    const { protocol, hostname, port } = new URL(origin);
    const host = hostname.replace(/^\[|\]$/g, ''); // of an IPv6 address
    const secure = protocol === 'https:';
    const socket = secure
      ? tls.connect({ host, port: port || 443, servername: net.isIP(host) ? undefined : host })
      : net.connect({ host, port: port || 80 });
    socket.setNoDelay(true);
    const timer = setTimeout(() => socket.destroy(), timeoutMs);
    const end = (answer) => {
      clearTimeout(timer);
      done(answer);
    };
    socket.on('error', () => {});
    socket.once('close', () => end(null));
    socket.once(secure ? 'secureConnect' : 'connect', () => end(socket));
  });
}

/** All of the body, or `null` if that isn't sure, because somebody in front of us has read it. An error if the client goes away. */
async function wholeBody(req) {
  const { 'content-length': length, 'content-encoding': packed } = req.headers;
  const parts = [];
  const isAllOurs = !req.readableDidRead; // also if there is none
  req.on('data', (part) => parts.push(part)); // each piece, whoever takes it
  for await (const part of req) void part; // reads on, also if somebody else has paused it
  if (isAllOurs && !req.readableEncoding) return Buffer.concat(parts);
  if (isAllOurs) {
    const text = parts.join(''); // somebody has called `req.setEncoding`
    return !text || (/^utf-?8$/i.test(req.readableEncoding) && !text.includes('\uFFFD')) ? Buffer.from(text) : null;
  }
  // A text can be broken, and a copy can be unpacked.
  const copy = req.rawBody;
  const isWhole = copy instanceof Uint8Array && (length === undefined ? copy.length > 0 && packed === undefined : copy.length === Number(length));
  return isWhole ? Buffer.from(copy) : null;
}

const MS_PER_BYTE = 1000 / (128 * 1024);
/** Linux only says that there is room again once a third of its buffer is free. Until then, it looks as if nothing was taken. */
const UNTIL_ROOM = 1.5 * 1024 * 1024;

/** The other server's answer as it is, also if it's a redirect or an error. */
function ask(origin, socket, path, { method, headers, body }, timeoutMs) {
  return new Promise((done, fail) => {
    const length = body.length > 0 ? { 'content-length': String(body.length) } : {};
    // With `close`, a server that refuses a large body early closes at once, and its answer gets lost. So we close, after the answer. Not
    // always, because whoever closes first can't use the port for a minute.
    const connection = body.length > 65_536 ? 'keep-alive' : 'close';
    const options = { path, method, headers: { ...headers, ...length, connection }, createConnection: () => socket };
    const request = (origin.startsWith('https:') ? https : http).request(origin, options, async (res) => {
      try {
        const parts = [];
        for await (const part of res) parts.push(part);
        const outHeaders = new Headers();
        for (let i = 0; i < res.rawHeaders.length; i += 2) {
          if (!HOP_BY_HOP.has(res.rawHeaders[i].toLowerCase())) outHeaders.append(res.rawHeaders[i], res.rawHeaders[i + 1]);
        }
        done({ status: res.statusCode, headers: outHeaders, body: Buffer.concat(parts) });
      } catch (error) {
        fail(error);
      }
    });
    const late = () => {
      fail(Object.assign(new Error('no answer in time'), { isLate: true }));
      request.destroy();
    };
    // In all: the time for the body at 128 KB per second comes on top. Before that, it ends if nothing moves any more, so each piece has
    // a limit of its own. Once the kernel has all of them, nobody can see that: some MB can still be on their way.
    const inAll = setTimeout(late, timeoutMs + body.length * MS_PER_BYTE);
    let forPiece;
    const send = (start) => {
      clearTimeout(forPiece);
      if (start >= body.length) return request.end();
      forPiece = setTimeout(late, timeoutMs + Math.min(body.length, UNTIL_ROOM) * MS_PER_BYTE);
      request.write(body.subarray(start, start + 65_536), (error) => error || send(start + 65_536));
    };
    request.on('close', () => [inAll, forPiece].forEach(clearTimeout));
    request.on('error', fail);
    send(0);
  });
}

/**
 * `null` if the other server can't be reached, so the write is done here. After any later error, it may have done the write, and only its
 * answer is missing. Done here as well, it would be there twice, so the client gets a 504 if there was no answer in time, or else a 502.
 */
async function answerOf(origin, path, { method, headers, body }, timeoutMs, prefix) {
  let socket = await connect(origin, timeoutMs);
  if (!socket) {
    if (prefix) invalidateCachedOwner(prefix);
    return null;
  }
  try {
    const whole = await body().catch(() => undefined);
    if (!whole) return whole === null ? plain(500, BODY_IS_GONE) : plain(400, "The body didn't arrive whole.");
    // The client may have been slower than the other server waits. Nothing has been asked yet, so a new connection is safe.
    if (socket.destroyed || socket.readableLength > 0) {
      socket.destroy();
      socket = await connect(origin, timeoutMs);
      if (!socket) return plain(503, "The server that writes has just gone away. This hasn't been done, so send it again.");
    }
    return await ask(origin, socket, path, { method, headers, body: whole }, timeoutMs);
  } catch (error) {
    const status = error?.isLate ? 504 : 502;
    sayOnce(
      `no answer ${status}`,
      `a forwarded write was answered with ${status}, because ${origin} was reached and gave no whole answer (${error?.code ?? error?.message}). ` +
        "The write may have been done there, so it isn't done again. This is only said once."
    );
    if (prefix) invalidateCachedOwner(prefix);
    return plain(status, NO_ANSWER);
  } finally {
    socket?.destroy();
  }
}

/** A fixed name that is refused stops at the start, unless the app looks up the owner itself. The app can change it later, so nothing is kept. */
function checkFixed(options) {
  const prefix = Object.getOwnPropertyDescriptor(options, 'prefix')?.value; // not a getter: it may only know the customer during a request
  if (prefix && typeof prefix !== 'function' && typeof options.ownerResolver !== 'function') librarysName(prefix);
}

/**
 * What the app has given, for its own `ownerResolver`, and the name for our functions: `null` if there is none, and `undefined` if it's
 * refused. Our functions can't open that one either, so the request goes on without us, and the app hears it where it opens the database.
 * What isn't text is an error of the app.
 */
function prefixFor(request, { prefix, ownerResolver }, reads) {
  const given = typeof prefix === 'function' ? prefix(request) : prefix ?? null;
  if (!given) return [given, null];
  try {
    return [given, librarysName(given)];
  } catch (error) {
    const kind = refusalOf(error);
    if (!kind) throw error;
    if (reads || typeof ownerResolver !== 'function') {
      if (kind === "it isn't text" && !reads) throw error;
      sayOnce(`request ${kind}`, `write forwarding leaves out a request, because the name of its database was refused: ${kind}. Each reason is only said once.`);
    }
    return [given, undefined];
  }
}
/** Does the request go on without us? */
const leftOut = (name, { ownerResolver }, reads) => name === undefined && (reads || typeof ownerResolver !== 'function');

/**
 * Create an Express / Connect / raw Node `http` middleware providing transparent horizontal
 * write forwarding, HMAC-signed `_lb_txid` read-your-writes cookies, `POST /_litebucket/notify`
 * standby invalidation, and running a write here if the other server can't be reached.
 *
 * @param {object} [options]
 * @param {string | ((req: any) => string)} [options.prefix]
 * @param {string} [options.forwardSecret]
 * @param {number} [options.rywMaxWaitMs=500]
 * @param {number} [options.timeoutMs=15000]
 * @param {(prefix: string | null) => string | null} [options.ownerResolver]
 * @param {string[]} [options.standbyPeers]
 */
export function createWriteForwardingMiddleware(options = {}) {
  const secret = resolveForwardSecret(options.forwardSecret);
  const rywMaxWaitMs = options.rywMaxWaitMs ?? 500;
  checkFixed(options);
  const timeoutMs = options.timeoutMs ?? 15000;
  const knownStandbys = new Set(
    (options.standbyPeers ?? (process.env.LITEBUCKET_STANDBY_PEERS || '').split(','))
      .map((s) => validatePeerOrigin(s.trim()))
      .filter(Boolean)
  );

  function pushNotifyToStandbys(prefix, txid) {
    if (!secret || !prefix || txid <= 0 || knownStandbys.size === 0) return;
    const ts = Math.floor(Date.now() / 1000);
    const sig = signNotifyHeader(secret, prefix, txid, ts);
    const body = JSON.stringify({ prefix, txid });
    for (const origin of knownStandbys) {
      fetch(`${origin}${COMMIT_NOTIFY_PATH}`, {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          'x-litebucket-notify-sig': sig,
        },
        body,
        redirect: 'manual',
        signal: AbortSignal.timeout(1500),
      }).catch(() => {});
    }
  }

  // Nobody waits for the promise of a middleware in Express 4 or in plain `http`: an error in it would end the process.
  return async function litebucketWriteForwarding(req, res, next) {
    let goOn;
    try {
      goOn = localExecution() || before(req, res);
      // Only where we have to wait. Somebody in front of us may be reading along, and each step of ours would give them the body before the app.
      if (typeof goOn !== 'boolean') goOn = await goOn;
    } catch (error) {
      if (next?.length > 0) return next(error);
      sayOnce(`error ${error?.name}`, `a request was answered with 500: ${String(error?.message).slice(0, 300)}. Each kind of error is only said once.`);
      if (!res.headersSent) res.statusCode = 500;
      res.end();
      return;
    }
    if (goOn) return next();
  };

  /** Another server has committed. */
  async function hearNotice(req, res) {
    const chunks = [];
    for await (const c of req) chunks.push(c);
    try {
      const parsed = JSON.parse(Buffer.concat(chunks).toString('utf8'));
      const pfx = String(parsed.prefix || '');
      const txid = Number(parsed.txid || 0);
      const sig = req.headers['x-litebucket-notify-sig'];
      if (!verifyNotifyHeader(secret, sig, pfx, txid)) {
        res.statusCode = 403;
        res.end('forbidden');
        return false;
      }
      const woken = notified(pfx, txid);
      res.statusCode = 200;
      res.setHeader('content-type', 'application/json');
      res.end(JSON.stringify({ ok: true, woken }));
    } catch {
      res.statusCode = 400;
      res.end('bad request');
    }
    return false;
  }

  /** Whether the request goes on to the app. Otherwise it's answered. A promise only if that takes time. */
  function before(req, res) {
    const method = String(req.method || 'GET').toUpperCase();
    const urlPath = String(req.url || '/').split('?')[0];

    // 1. Primary -> Standby commit invalidation hook (`POST /_litebucket/notify`)
    if (method === 'POST' && urlPath === COMMIT_NOTIFY_PATH) return hearNotice(req, res);

    const reads = !MUTATING_METHODS.has(method);
    const [given, prefix] = prefixFor(req, options, reads);
    if (leftOut(prefix, options, reads)) return true;

    // Record standby peer for push invalidations when forwarded requests arrive at Primary
    const peerHdr = req.headers['x-litebucket-peer'];
    if (peerHdr && verifyLoopToken(secret, req.headers['x-litebucket-forwarded'])) {
      const validPeer = validatePeerOrigin(String(peerHdr));
      if (validPeer && knownStandbys.size < 32) knownStandbys.add(validPeer);
    }

    // 2. Read-your-writes cookie catch-up on GET/HEAD/OPTIONS
    if (!MUTATING_METHODS.has(method)) {
      const ryw = parseRywCookie(secret, req.headers.cookie, prefix);
      if (ryw) {
        try {
          catchUpToTxid(ryw.prefix, ryw.txid, rywMaxWaitMs);
        } catch {
          // Best-effort RYW catch-up; let handler run.
        }
      }
      return true;
    }

    // 3. Mutating request: check if another replica currently owns `write_lock.json`
    const alreadyForwarded = verifyLoopToken(secret, req.headers['x-litebucket-forwarded']);
    const rawOwner = alreadyForwarded ? null : resolveOwner(given, prefix, options.ownerResolver);
    const ownerOrigin = rawOwner ? validatePeerOrigin(rawOwner) : null;
    const selfOrigin = process.env.LITEBUCKET_ADVERTISE_ADDR
      ? validatePeerOrigin(process.env.LITEBUCKET_ADVERTISE_ADDR)
      : null;

    if (ownerOrigin && ownerOrigin !== selfOrigin) {
      const path = String(req.url);
      if (!isPath(path)) {
        res.statusCode = 400;
        res.end('Invalid request path');
        return false;
      }
      const headers = {};
      for (const [k, v] of Object.entries(req.headers)) {
        if (notPassedOn(k) || v === undefined) continue;
        headers[k] = Array.isArray(v) ? v.join(', ') : String(v);
      }
      if (secret) {
        headers['x-litebucket-forwarded'] = signLoopToken(secret, Math.floor(Date.now() / 1000));
      }
      if (selfOrigin) {
        headers['x-litebucket-peer'] = selfOrigin;
      }

      return passOn(req, res, { ownerOrigin, path, method, headers, given, prefix });
    }

    return writeHere(res, given, prefix);
  }

  /** To the server that writes. If nobody is there, the write is done here. */
  async function passOn(req, res, { ownerOrigin, path, method, headers, given, prefix }) {
    // Somebody in front of us may be reading the body already. Nothing gets past us, or past the app here, while we look.
    const [isBeingRead, wasRead] = [req.readableFlowing, req.readableDidRead];
    if (isBeingRead) req.pause();
    let answer = await answerOf(ownerOrigin, path, { method, headers, body: () => wholeBody(req) }, timeoutMs, prefix);
    if (!answer && isBeingRead) req.resume();
    // `for await` can't be paused. What it has taken meanwhile, the app here would miss.
    if (!answer && !wasRead && req.readableDidRead) answer = plain(500, BODY_IS_GONE);
    if (answer) {
      res.statusCode = answer.status;
      answer.headers.forEach((val, key) => key !== 'set-cookie' && res.setHeader(key, val));
      if (answer.headers.has('set-cookie')) res.setHeader('set-cookie', answer.headers.getSetCookie());
      // Sync local standby immediately if Primary stamped `X-LiteBucket-Txid`
      const committedTxid = Number(answer.headers.get('x-litebucket-txid') || 0);
      if (committedTxid > 0 && prefix) {
        try {
          catchUpToTxid(prefix, committedTxid, rywMaxWaitMs);
        } catch {
          try {
            catchUpPrefix(prefix);
          } catch {
            // ignore
          }
        }
        if (secret) {
          const cookie = `_lb_txid=${signRywCookie(secret, String(given), committedTxid)}; Path=/; Max-Age=15; HttpOnly; SameSite=Lax`;
          res.appendHeader
            ? res.appendHeader('set-cookie', cookie)
            : res.setHeader('set-cookie', cookie);
        }
      }
      res.end(answer.body);
      return false;
    }
    return writeHere(res, given, prefix);
  }

  /** The app here does the write (we are Primary or just failed over): stamp TXID header + RYW cookie + push notify. */
  function writeHere(res, given, prefix) {
    const origEnd = res.end.bind(res);
    const txBefore = prefix ? effectiveTxid(prefix) : 0;
    res.end = function patchedEnd(...endArgs) {
      if (prefix && !res.headersSent) {
        const txAfter = effectiveTxid(prefix);
        if (txAfter > txBefore) {
          res.setHeader('x-litebucket-txid', String(txAfter));
          if (secret) {
            const cookie = `_lb_txid=${signRywCookie(secret, String(given), txAfter)}; Path=/; Max-Age=15; HttpOnly; SameSite=Lax`;
            res.appendHeader
              ? res.appendHeader('set-cookie', cookie)
              : res.setHeader('set-cookie', cookie);
          }
          pushNotifyToStandbys(prefix, txAfter);
        }
      }
      return origEnd(...endArgs);
    };

    return true;
  }
}

/**
 * Web Fetch API (`(Request) => Promise<Response>`) wrapper for Hono, Remix, Next.js Route Handlers,
 * and standard wintercg servers.
 */
export function createFetchWriteForwarding(handler, options = {}) {
  const secret = resolveForwardSecret(options.forwardSecret);
  const rywMaxWaitMs = options.rywMaxWaitMs ?? 500;
  checkFixed(options);
  const timeoutMs = options.timeoutMs ?? 15000;

  return async function fetchHandler(request, ...rest) {
    if (localExecution()) return handler(request, ...rest);
    const method = request.method.toUpperCase();
    const url = new URL(request.url);

    if (method === 'POST' && url.pathname === COMMIT_NOTIFY_PATH) {
      const data = await request.json().catch(() => null);
      if (!data) return new Response('bad request', { status: 400 });
      const pfx = String(data.prefix || '');
      const txid = Number(data.txid || 0);
      if (!verifyNotifyHeader(secret, request.headers.get('x-litebucket-notify-sig'), pfx, txid)) {
        return new Response('forbidden', { status: 403 });
      }
      return Response.json({ ok: true, woken: notified(pfx, txid) });
    }

    const reads = !MUTATING_METHODS.has(method);
    const [given, prefix] = prefixFor(request, options, reads);
    if (leftOut(prefix, options, reads)) return handler(request, ...rest);

    if (!MUTATING_METHODS.has(method)) {
      const ryw = parseRywCookie(secret, request.headers.get('cookie'), prefix);
      if (ryw) {
        try {
          catchUpToTxid(ryw.prefix, ryw.txid, rywMaxWaitMs);
        } catch {
          // ignore
        }
      }
      return handler(request, ...rest);
    }

    const alreadyForwarded = verifyLoopToken(secret, request.headers.get('x-litebucket-forwarded'));
    const rawOwner = alreadyForwarded ? null : resolveOwner(given, prefix, options.ownerResolver);
    const ownerOrigin = rawOwner ? validatePeerOrigin(rawOwner) : null;
    const selfOrigin = process.env.LITEBUCKET_ADVERTISE_ADDR
      ? validatePeerOrigin(process.env.LITEBUCKET_ADVERTISE_ADDR)
      : null;

    if (ownerOrigin && ownerOrigin !== selfOrigin) {
      const path = url.pathname + url.search;
      if (!isPath(path)) return new Response('Invalid request path', { status: 400 });
      const body = async () => {
        if (request.bodyUsed || request.body?.locked) return null;
        const whole = Buffer.from(await request.arrayBuffer());
        return whole.length > 0 || !(Number(request.headers.get('content-length')) > 0) ? whole : null;
      };
      const fwdHeaders = new Headers();
      request.headers.forEach((v, k) => {
        if (!notPassedOn(k)) fwdHeaders.set(k, v);
      });
      if (secret) {
        fwdHeaders.set('x-litebucket-forwarded', signLoopToken(secret, Math.floor(Date.now() / 1000)));
      }
      if (selfOrigin) fwdHeaders.set('x-litebucket-peer', selfOrigin);

      const answer = await answerOf(ownerOrigin, path, { method, headers: Object.fromEntries(fwdHeaders), body }, timeoutMs, prefix);
      if (answer) {
        const committedTxid = Number(answer.headers.get('x-litebucket-txid') || 0);
        if (committedTxid > 0 && prefix) {
          try {
            catchUpToTxid(prefix, committedTxid, rywMaxWaitMs);
          } catch {
            // ignore
          }
          if (secret) {
            answer.headers.append(
              'set-cookie',
              `_lb_txid=${signRywCookie(secret, String(given), committedTxid)}; Path=/; Max-Age=15; HttpOnly; SameSite=Lax`
            );
          }
        }
        const body = answer.body.length > 0 ? answer.body : null; // a 204 can't have one, not even an empty one
        return new Response(body, { status: answer.status, headers: answer.headers });
      }
    }

    const txBefore = prefix ? effectiveTxid(prefix) : 0;
    const response = await handler(request, ...rest);
    if (prefix) {
      const txAfter = effectiveTxid(prefix);
      if (txAfter > txBefore) {
        const outHeaders = new Headers(response.headers);
        outHeaders.set('x-litebucket-txid', String(txAfter));
        if (secret) {
          outHeaders.append(
            'set-cookie',
            `_lb_txid=${signRywCookie(secret, String(given), txAfter)}; Path=/; Max-Age=15; HttpOnly; SameSite=Lax`
          );
        }
        return new Response(response.body, { status: response.status, headers: outHeaders });
      }
    }
    return response;
  };
}
