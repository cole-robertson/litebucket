"""ASGI Write-Forwarding Middleware for FastAPI, Starlette, Litestar, and any ASGI 3 app."""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import http.client
import json
import os
import socket
import string
import time
import urllib.parse
from typing import Any, Callable, Iterator

from . import (
    _librarys_name,
    _same,
    _say_once,
    catch_up_to_txid,
    effective_txid,
    invalidate_cached_owner,
    notify_remote_commit,
    write_owner_addr,
    write_owner_addr_or_probe,
)

MUTATING_METHODS = {"POST", "PUT", "PATCH", "DELETE"}
HOP_BY_HOP = {
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailer",
    "trailers",
    "transfer-encoding",
    "upgrade",
    "content-length",
    "host",
}
METADATA_HOSTS = {
    "metadata.google.internal",
    "metadata.goog",
    "metadata",
    "169.254.169.254",
    "169.254.170.2",
    "fd00:ec2::254",
}
FORWARD_SECRET_ENV_KEYS = (
    "LITEBUCKET_FORWARD_SECRET",
    "LITEBUCKET_ENCRYPTION_KEY",
    "LITEBUCKET_SECRET_ACCESS_KEY",
    "S3_SECRET_ACCESS_KEY",
    "LITESTREAM_SECRET_ACCESS_KEY",
    "FILESYSTEM_SECRET_ACCESS_KEY",
    "AWS_SECRET_ACCESS_KEY",
    "SECRET_KEY_BASE",
)
COMMIT_NOTIFY_PATH = "/_litebucket/notify"
BODY_IS_GONE = (
    b"LiteBucket couldn't forward this request: its body was read before, or it isn't whole. Add WriteForwardingMiddleware after every middleware that "
    b"reads the body, so that it gets the request first."
)
NO_ANSWER = b"The server that writes gave no answer. This may have been done or not, so look before you send it again."


def _resolve_secret(explicit: str | None) -> str:
    if explicit and explicit.strip():
        return explicit.strip()
    for k in FORWARD_SECRET_ENV_KEYS:
        v = os.environ.get(k, "").strip()
        if v:
            return v
    return ""


def _hmac_hex(secret: str, msg: str) -> str:
    return hmac.new(secret.encode("utf-8"), msg.encode("utf-8"), hashlib.sha256).hexdigest()


def validate_peer_origin(raw_url: str) -> str | None:
    try:
        parsed = urllib.parse.urlparse(raw_url)
    except Exception:
        return None
    if parsed.scheme not in ("http", "https") or not parsed.hostname:
        return None
    if parsed.username or parsed.password:
        return None
    host = parsed.hostname.lower()
    if host in METADATA_HOSTS or host.startswith("::ffff:169.254."):
        return None
    port = f":{parsed.port}" if parsed.port else ""
    origin = f"{parsed.scheme}://{parsed.hostname}{port}"
    allowed = os.environ.get("LITEBUCKET_ALLOWED_PEERS", "").strip()
    if allowed:
        entries = [e.strip().lower() for e in allowed.split(",") if e.strip()]
        if not any(e == host or e == origin.lower() or host.endswith(f".{e}") for e in entries):
            return None
    return origin


def _sign_loop_token(secret: str, ts: int) -> str:
    return f"{ts}.{_hmac_hex(secret, f'lb-fwd:{ts}')}"


def _verify_loop_token(secret: str, token: str | None) -> bool:
    if not secret or not token or "." not in token:
        return False
    ts_s, sig = token.split(".", 1)
    try:
        ts = int(ts_s)
    except ValueError:
        return False
    if abs(int(time.time()) - ts) > 60:
        return False
    return hmac.compare_digest(sig, _hmac_hex(secret, f"lb-fwd:{ts}"))


def _verify_notify_sig(secret: str, header: str | None, prefix: str, txid: int) -> bool:
    if not secret or not header or "." not in header:
        return False
    ts_s, sig = header.split(".", 1)
    try:
        ts = int(ts_s)
    except ValueError:
        return False
    if abs(int(time.time()) - ts) > 60:
        return False
    return hmac.compare_digest(sig, _hmac_hex(secret, f"lb-notify:{prefix}:{txid}:{ts}"))


def _sign_ryw_cookie(secret: str, prefix: str, txid: int) -> str:
    payload = f"{prefix}:{txid}"
    sig = _hmac_hex(secret, f"lb-ryw:{payload}")[:32]
    return f"{urllib.parse.quote(payload, safe='')}.{sig}"


def _parse_ryw_cookie(secret: str, cookie_header: str | None, expected_prefix: str | None) -> tuple[str, int] | None:
    if not secret or not cookie_header:
        return None
    for part in cookie_header.split(";"):
        if "=" not in part:
            continue
        k, v = part.strip().split("=", 1)
        if k != "_lb_txid" or "." not in v:
            continue
        enc_payload, sig = v.rsplit(".", 1)
        payload = urllib.parse.unquote(enc_payload)
        expected_sig = _hmac_hex(secret, f"lb-ryw:{payload}")[:32]
        if not hmac.compare_digest(sig, expected_sig) or ":" not in payload:
            continue
        pfx, txid_s = payload.rsplit(":", 1)
        if expected_prefix and _same(pfx) != expected_prefix:  # v0.8.1 and older signed the text that the app gave, and so do we
            continue
        try:
            txid = int(txid_s)
        except ValueError:
            continue
        if txid > 0:
            return _same(pfx), txid
    return None


def _request_target(path: str, query: bytes) -> str | None:
    """What is asked of the other server. None if the path doesn't begin with exactly one slash."""
    if path[:1] != "/" or path[1:2] in ("/", "\\") or any(ord(c) < 32 or ord(c) == 127 for c in path + query.decode("latin-1")):
        return None
    target = urllib.parse.quote(path, safe="/:@!$&'()*+,;=")  # the server has decoded it
    return f"{target}?{urllib.parse.quote(query, safe=string.punctuation)}" if query else target


_BYTES_PER_SECOND = 128 * 1024
# Linux only says that there is room again once a third of its buffer is free. Until then, it looks as if nothing was taken.
_UNTIL_ROOM = 1.5 * 1024 * 1024


class _NotReached(Exception):
    """There was no connection, so the other server can't have heard the request."""


def _forward_http_sync(
    origin: str,
    target: str,
    method: str,
    headers: dict[str, str],
    body: bytes | None,
    timeout: float,
) -> tuple[int, list[tuple[bytes, bytes]], bytes]:
    """The other server's answer as it is, also if it's a redirect or an error. Without a `body`, it is reached, but not asked."""
    where = urllib.parse.urlsplit(origin)
    connection = (http.client.HTTPSConnection if where.scheme == "https" else http.client.HTTPConnection)(where.netloc, timeout=timeout)
    try:
        try:
            connection.connect()
        except OSError as error:
            raise _NotReached from error
        if body is None:
            return 500, [(b"content-type", b"text/plain")], BODY_IS_GONE
        # `timeout`, and the time for the body at 128 KB per second. Before that, it ends if nothing moves any more.
        until = time.monotonic() + timeout + len(body) / _BYTES_PER_SECOND
        at_most = timeout + min(len(body), _UNTIL_ROOM) / _BYTES_PER_SECOND

        def pieces() -> Iterator[bytes]:
            for start in range(0, len(body), 65_536):
                connection.sock.settimeout(max(0.001, min(at_most, until - time.monotonic())))
                yield body[start : start + 65_536]
            connection.sock.settimeout(max(0.001, until - time.monotonic()))

        length = {"content-length": str(len(body))} if body else {}
        if len(body) <= 65_536:
            # Whoever closes first keeps the port for a minute, and we only have some 28,000 of them. After a larger one, a server that
            # answers early and closes could take its answer back.
            length["connection"] = "close"
        try:
            connection.request(method, target, body=pieces() if body else None, headers=headers | length)
        except (BrokenPipeError, ConnectionResetError):
            pass  # It may have answered before it had everything, such as a 413, and closed.
        resp = connection.getresponse()
        resp_headers = [
            (k.lower().encode("latin-1"), v.encode("latin-1"))
            for k, v in resp.getheaders()
            if k.lower() not in HOP_BY_HOP
        ]
        return resp.status, resp_headers, resp.read()
    finally:
        connection.close()


class WriteForwardingMiddleware:
    """ASGI 3 middleware for horizontal multi-replica scaling on FastAPI / Starlette."""

    def __init__(
        self,
        app: Any,
        *,
        prefix: str | Callable[[dict[str, Any]], str | None] | None = None,
        forward_secret: str | None = None,
        ryw_max_wait_ms: int = 500,
        timeout_secs: float = 15.0,
        owner_resolver: Callable[[str | None], str | None] | None = None,
    ) -> None:
        self.app = app
        self.prefix = prefix
        if prefix and not callable(prefix) and owner_resolver is None:
            _librarys_name(prefix)  # one that is refused stops at the start. The app can change it later, so nothing is kept
        self.secret = _resolve_secret(forward_secret)
        self.ryw_max_wait_ms = ryw_max_wait_ms
        self.timeout_secs = timeout_secs
        self.owner_resolver = owner_resolver

    def _get_prefix(self, scope: dict[str, Any], reads: bool) -> tuple[Any, str | None]:
        """What the app has given, for its own `owner_resolver`, and the name for our functions. That one is empty if it's refused. Our
        functions can't open it either, so the request goes on without us, and the app hears it where it opens the database. What isn't
        text is an error of the app."""
        given = self.prefix(scope) if callable(self.prefix) else self.prefix
        if not given:
            return given, None
        try:
            return given, _librarys_name(given)
        except ValueError as error:
            kind = getattr(error, "kind", None) or type(error).__name__
            if self.owner_resolver is None or reads:
                if kind == "it isn't text" and not reads:
                    raise
                _say_once(f"request {kind}", f"write forwarding leaves out a request, because the name of its database was refused: {kind}. Each reason is only said once.")
            return given, ""

    def _resolve_owner(self, given: Any, prefix: str | None) -> str | None:
        if self.owner_resolver is not None:
            return self.owner_resolver(given)
        cached = write_owner_addr(prefix or None)
        if cached:
            return cached
        if prefix:
            return write_owner_addr_or_probe(prefix)
        return None

    async def __call__(self, scope: dict[str, Any], receive: Any, send: Any) -> None:
        url = os.environ.get("DATABASE_URL", "")
        overlay = url.startswith("litebucket://") and "overlay" in urllib.parse.parse_qs(
            url.partition("?")[2], keep_blank_values=True
        )
        if scope.get("type") != "http" or overlay or os.environ.get("LITEBUCKET_SPECULATIVE") == "1":
            await self.app(scope, receive, send)
            return

        method = str(scope.get("method", "GET")).upper()
        path = str(scope.get("path", "/"))
        headers_map = {
            k.decode("latin-1").lower(): v.decode("latin-1")
            for k, v in scope.get("headers", [])
        }

        # 1. Primary -> Standby push invalidation endpoint
        if method == "POST" and path == COMMIT_NOTIFY_PATH:
            body = await _read_asgi_body(receive)
            try:
                data = json.loads(body.decode("utf-8"))
                pfx = str(data.get("prefix", ""))
                txid = int(data.get("txid", 0))
            except Exception:
                await _send_plain(send, 400, b"bad request")
                return
            if not _verify_notify_sig(self.secret, headers_map.get("x-litebucket-notify-sig"), pfx, txid):
                await _send_plain(send, 403, b"forbidden")
                return
            try:
                woken = notify_remote_commit(_librarys_name(pfx), txid)
            except ValueError:
                woken = False
            await _send_json(send, 200, {"ok": True, "woken": woken})
            return

        given, prefix = self._get_prefix(scope, method not in MUTATING_METHODS)
        if prefix == "" and (self.owner_resolver is None or method not in MUTATING_METHODS):
            await self.app(scope, receive, send)
            return

        # 2. Read-your-writes cookie catch-up on read requests
        if method not in MUTATING_METHODS:
            ryw = _parse_ryw_cookie(self.secret, headers_map.get("cookie"), prefix)
            if ryw is not None:
                try:
                    await asyncio.to_thread(catch_up_to_txid, ryw[0], ryw[1], self.ryw_max_wait_ms)
                except Exception:
                    pass
            await self.app(scope, receive, send)
            return

        # 3. Mutating request: forward to active write-lease owner if not self
        already_forwarded = _verify_loop_token(self.secret, headers_map.get("x-litebucket-forwarded"))
        raw_owner = None if already_forwarded else self._resolve_owner(given, prefix)
        owner_origin = validate_peer_origin(raw_owner) if raw_owner else None
        self_origin = (
            validate_peer_origin(os.environ["LITEBUCKET_ADVERTISE_ADDR"])
            if os.environ.get("LITEBUCKET_ADVERTISE_ADDR")
            else None
        )

        replay_body: bytes | None = None
        is_whole = True
        if owner_origin and owner_origin != self_origin:
            target = _request_target(path, scope.get("query_string", b""))
            if target is None:
                await _send_plain(send, 400, b"Invalid request path")
                return
            replay_body = await _read_asgi_body(receive)
            if replay_body is None:
                return
            # Somebody in front of us may have read it. Then less arrives than was sent. In pieces, nothing says how much that was.
            is_whole = len(replay_body) >= int(headers_map.get("content-length") or 0) and (replay_body or "transfer-encoding" not in headers_map)
            fwd_headers = {k: v for k, v in headers_map.items() if k not in HOP_BY_HOP and not k.startswith("x-litebucket-")}
            if self.secret:
                fwd_headers["x-litebucket-forwarded"] = _sign_loop_token(self.secret, int(time.time()))
            if self_origin:
                fwd_headers["x-litebucket-peer"] = self_origin

            try:
                status, resp_headers, resp_body = await asyncio.to_thread(
                    _forward_http_sync, owner_origin, target, method, fwd_headers, replay_body if is_whole else None, self.timeout_secs
                )
            except _NotReached:
                status = 0  # so the write is done here
            except Exception as error:
                # The other server may have done the write, and only its answer is missing. Done here as well, it would be there twice.
                status = 504 if isinstance(error, (TimeoutError, socket.timeout)) else 502
                resp_headers, resp_body = [(b"content-type", b"text/plain")], NO_ANSWER
                _say_once(
                    f"no answer {status}",
                    f"a forwarded write was answered with {status}, because {owner_origin} was reached and gave no whole answer ({type(error).__name__}). "
                    "The write may have been done there, so it isn't done again. This is only said once.",
                )
                if prefix:
                    invalidate_cached_owner(prefix)
            if status:
                tx_hdr = next((v.decode("latin-1") for k, v in resp_headers if k == b"x-litebucket-txid"), None)
                if tx_hdr and prefix:
                    try:
                        committed_tx = int(tx_hdr)
                        if committed_tx > 0:
                            await asyncio.to_thread(
                                catch_up_to_txid, prefix, committed_tx, self.ryw_max_wait_ms
                            )
                            if self.secret:
                                cookie = f"_lb_txid={_sign_ryw_cookie(self.secret, str(given), committed_tx)}; Path=/; Max-Age=15; HttpOnly; SameSite=Lax"
                                resp_headers.append((b"set-cookie", cookie.encode("latin-1")))
                    except Exception:
                        pass
                await send({"type": "http.response.start", "status": status, "headers": resp_headers})
                await send({"type": "http.response.body", "body": resp_body})
                return
            if prefix:
                invalidate_cached_owner(prefix)

        # 4. Execute locally (Primary or failover), stamping `X-LiteBucket-Txid` + `_lb_txid` cookie
        tx_before = effective_txid(prefix) if prefix else 0
        body_sent = False

        async def replay_receive() -> dict[str, Any]:
            nonlocal body_sent
            if replay_body is None:
                return await receive()
            if not is_whole:
                return {"type": "http.disconnect"}  # an error for whoever reads it, and not an empty write
            if not body_sent:
                body_sent = True
                return {"type": "http.request", "body": replay_body, "more_body": False}
            return await receive()  # whether the client is still there. Django asks at once, and stops at any other answer

        async def wrapped_send(message: dict[str, Any]) -> None:
            if message.get("type") == "http.response.start" and prefix:
                tx_after = effective_txid(prefix)
                if tx_after > tx_before:
                    hdrs = list(message.get("headers", []))
                    hdrs.append((b"x-litebucket-txid", str(tx_after).encode("latin-1")))
                    if self.secret:
                        cookie = f"_lb_txid={_sign_ryw_cookie(self.secret, str(given), tx_after)}; Path=/; Max-Age=15; HttpOnly; SameSite=Lax"
                        hdrs.append((b"set-cookie", cookie.encode("latin-1")))
                    message = {**message, "headers": hdrs}
            await send(message)

        await self.app(scope, replay_receive, wrapped_send)


async def _read_asgi_body(receive: Any) -> bytes | None:
    """All of the body. None if the client has gone away in the middle: half a body looks like a whole one if it came in pieces."""
    chunks = []
    while True:
        msg = await receive()
        if msg["type"] == "http.disconnect":
            return None
        chunks.append(msg.get("body", b""))
        if not msg.get("more_body", False):
            break
    return b"".join(chunks)


async def _send_plain(send: Any, status: int, body: bytes) -> None:
    await send(
        {
            "type": "http.response.start",
            "status": status,
            "headers": [(b"content-type", b"text/plain")],
        }
    )
    await send({"type": "http.response.body", "body": body})


async def _send_json(send: Any, status: int, payload: Any) -> None:
    body = json.dumps(payload).encode("utf-8")
    await send(
        {
            "type": "http.response.start",
            "status": status,
            "headers": [(b"content-type", b"application/json")],
        }
    )
    await send({"type": "http.response.body", "body": body})
