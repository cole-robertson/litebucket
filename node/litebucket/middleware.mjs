import crypto from 'node:crypto';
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

/** Our own headers are only said by us. A client's could name another server as the one that wants to hear of commits. */
const notPassedOn = (header) => HOP_BY_HOP.has(header.toLowerCase()) || header.toLowerCase().startsWith('x-litebucket-');

/** Where the request goes on the other server. Null if the path doesn't begin with exactly one slash, or if it could be another server. */
function forwardAddress(origin, path) {
  if (!/^\/(?![/\\])/.test(path) || /[\u0000-\u001f\u007f]/.test(path)) return null;
  const address = new URL(origin + path);
  return address.origin === origin ? address : null;
}

/** The headers of the other server's answer. `fetch` has unpacked its body. */
function answered({ headers }) {
  const out = new Headers(headers);
  for (const name of HOP_BY_HOP) out.delete(name);
  if (/^[\s,]*(x-gzip|gzip|deflate|br)\b/i.test(out.get('content-encoding') ?? '')) out.delete('content-encoding');
  return out;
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
 * standby invalidation, and zero-502 failover on leader crash.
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
      goOn = localExecution() || (await before(req, res));
    } catch (error) {
      if (next?.length > 0) return next(error);
      sayOnce(`error ${error?.name}`, `a request was answered with 500: ${String(error?.message).slice(0, 300)}. Each kind of error is only said once.`);
      if (!res.headersSent) res.statusCode = 500;
      res.end();
      return;
    }
    if (goOn) return next();
  };

  /** Whether the request goes on to the app. Otherwise it's answered. */
  async function before(req, res) {
    const method = String(req.method || 'GET').toUpperCase();
    const urlPath = String(req.url || '/').split('?')[0];

    // 1. Primary -> Standby commit invalidation hook (`POST /_litebucket/notify`)
    if (method === 'POST' && urlPath === COMMIT_NOTIFY_PATH) {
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
      const address = forwardAddress(ownerOrigin, String(req.url));
      if (!address) {
        res.statusCode = 400;
        res.end('Invalid request path');
        return false;
      }
      const chunks = [];
      for await (const c of req) chunks.push(c);
      const bodyBuf = Buffer.concat(chunks);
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

      try {
        const upstream = await fetch(address, {
          method,
          headers,
          body: bodyBuf.length > 0 ? bodyBuf : undefined,
          redirect: 'manual',
          signal: AbortSignal.timeout(timeoutMs),
        });
        if (upstream.status !== 502 && upstream.status !== 503) {
          const respBuf = Buffer.from(await upstream.arrayBuffer());
          res.statusCode = upstream.status;
          const outHeaders = answered(upstream);
          outHeaders.forEach((val, key) => key !== 'set-cookie' && res.setHeader(key, val));
          if (outHeaders.has('set-cookie')) res.setHeader('set-cookie', outHeaders.getSetCookie());
          // Sync local standby immediately if Primary stamped `X-LiteBucket-Txid`
          const committedTxid = Number(upstream.headers.get('x-litebucket-txid') || 0);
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
          res.end(respBuf);
          return false;
        }
      } catch {
        // Primary died or unreachable -> invalidate cached owner and execute locally (zero-502 failover)!
      }
      if (prefix) invalidateCachedOwner(prefix);
      req.rawBody = bodyBuf;
    }

    // 4. Local write execution (we are Primary or just failed over): stamp TXID header + RYW cookie + push notify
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

    let bufferedBody = null;
    if (ownerOrigin && ownerOrigin !== selfOrigin) {
      const address = forwardAddress(ownerOrigin, url.pathname + url.search);
      if (!address) return new Response('Invalid request path', { status: 400 });
      bufferedBody = await request.arrayBuffer();
      const fwdHeaders = new Headers();
      request.headers.forEach((v, k) => {
        if (!notPassedOn(k)) fwdHeaders.set(k, v);
      });
      if (secret) {
        fwdHeaders.set('x-litebucket-forwarded', signLoopToken(secret, Math.floor(Date.now() / 1000)));
      }
      if (selfOrigin) fwdHeaders.set('x-litebucket-peer', selfOrigin);

      try {
        const upstream = await fetch(address, {
          method,
          headers: fwdHeaders,
          body: bufferedBody.byteLength > 0 ? bufferedBody : undefined,
          redirect: 'manual',
          signal: AbortSignal.timeout(timeoutMs),
        });
        if (upstream.status !== 502 && upstream.status !== 503) {
          const outHeaders = answered(upstream);
          const committedTxid = Number(upstream.headers.get('x-litebucket-txid') || 0);
          if (committedTxid > 0 && prefix) {
            try {
              catchUpToTxid(prefix, committedTxid, rywMaxWaitMs);
            } catch {
              // ignore
            }
            if (secret) {
              outHeaders.append(
                'set-cookie',
                `_lb_txid=${signRywCookie(secret, String(given), committedTxid)}; Path=/; Max-Age=15; HttpOnly; SameSite=Lax`
              );
            }
          }
          return new Response(upstream.body && (await upstream.arrayBuffer()), { // a 204 can't have one, not even an empty one
            status: upstream.status,
            headers: outHeaders,
          });
        }
      } catch {
        // failover locally
      }
      if (prefix) invalidateCachedOwner(prefix);
    }

    const reqForLocal =
      bufferedBody !== null
        ? new Request(request.url, {
            method,
            headers: request.headers,
            body: bufferedBody.byteLength > 0 ? bufferedBody : undefined,
          })
        : request;

    const txBefore = prefix ? effectiveTxid(prefix) : 0;
    const response = await handler(reqForLocal, ...rest);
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
