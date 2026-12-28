"""LiteBucket for Python: Durable SQLite directly on S3 & Cloudflare R2.

Zero runtime dependencies (uses Python's built-in ``sqlite3`` + ``ctypes`` over ``liblitebucket``).
"""

from __future__ import annotations

import ctypes
import json
import mmap
import os
import platform
import sqlite3
import subprocess
import sys
from pathlib import Path
from typing import Any, Mapping
from urllib.parse import parse_qsl, urlencode

VFS_NAME = "litebucket"


class LostCommitError(RuntimeError):
    """A commit made since the last flush is gone, because another writer took over.

    It can be an earlier one than the last, so check what is there before you write again. ``PRAGMA
    litebucket_flush`` raises ``sqlite3.OperationalError`` with the same text.
    """


_LIB: ctypes.CDLL | None = None
_LOADED_PATH: str | None = None
_EXTENSION_REGISTERED = False

_DEFAULT_SEARCH_PATHS = (
    "/usr/local/lib/liblitebucket.so",
    "/usr/local/lib/liblitebucket.dylib",
    "/usr/lib/liblitebucket.so",
)

_KEY_MAP = {
    "sync": "sync",
    "ram_cache_mb": "ram_cache_mb",
    "disk_cache_mb": "disk_cache_mb",
    "warmup": "warmup",
    "hotlist": "hotlist",
    "pin_txid": "pin_txid",
    "tenant_key_id": "tenant_key_id",
    "bucket": "bucket",
    "write_lease": "write_lease",
    "poll_interval_ms": "poll_interval_ms",
    "batch_interval_ms": "batch_interval_ms",
    "batch_max_dirty_pages": "batch_max_dirty_pages",
}


def _native_lib_filename() -> str:
    return "liblitebucket.dylib" if sys.platform == "darwin" else "liblitebucket.so"


def _platform_tag() -> str:
    machine = platform.machine().lower()
    if machine in ("x86_64", "amd64"):
        cpu = "x86_64"
    elif machine in ("arm64", "aarch64"):
        cpu = "arm64" if sys.platform == "darwin" else "aarch64"
    else:
        cpu = machine
    os_name = "darwin" if sys.platform == "darwin" else "linux"
    return f"{cpu}-{os_name}"


def library_path(explicit_path: str | os.PathLike[str] | None = None) -> str:
    """Locate ``liblitebucket.so`` / ``liblitebucket.dylib``."""
    pkg_dir = Path(__file__).resolve().parent
    repo_root = pkg_dir.parent.parent.parent
    lib_name = _native_lib_filename()
    tag = _platform_tag()

    candidates: list[Path] = []
    if explicit_path:
        candidates.append(Path(explicit_path))
    if env_p := os.environ.get("LITEBUCKET_EXT_PATH"):
        candidates.append(Path(env_p))
    candidates.append(pkg_dir / "native" / tag / lib_name)
    candidates.append(pkg_dir / "native" / lib_name)
    if cargo_target := os.environ.get("CARGO_TARGET_DIR"):
        candidates.append(Path(cargo_target) / "release" / lib_name)
        candidates.append(Path(cargo_target) / "dist" / lib_name)
        candidates.append(Path(cargo_target) / "debug" / lib_name)
    candidates.append(repo_root / "target" / "release" / lib_name)
    candidates.append(repo_root / "target" / "dist" / lib_name)
    candidates.append(repo_root / "target" / "debug" / lib_name)
    for sys_p in _DEFAULT_SEARCH_PATHS:
        candidates.append(Path(sys_p))

    for cand in candidates:
        if cand.is_file():
            return str(cand.resolve())

    raise FileNotFoundError(
        f"Could not locate {lib_name} for {tag}. Build with `cargo build --release -p litebucket-ext` "
        "or set LITEBUCKET_EXT_PATH."
    )


def _configure_abi(lib: ctypes.CDLL) -> None:
    c_char_p = ctypes.c_char_p
    c_int = ctypes.c_int
    c_int64 = ctypes.c_int64
    c_uint64 = ctypes.c_uint64
    c_size_t = ctypes.c_size_t
    c_ssize_t = ctypes.c_ssize_t

    lib.litebucket_effective_txid.argtypes = [c_char_p]
    lib.litebucket_effective_txid.restype = c_int64

    lib.litebucket_catch_up_to_txid.argtypes = [c_char_p, c_uint64, c_uint64]
    lib.litebucket_catch_up_to_txid.restype = c_int64

    lib.litebucket_catch_up_prefix.argtypes = [c_char_p]
    lib.litebucket_catch_up_prefix.restype = c_int64

    lib.litebucket_flush_staged.argtypes = [c_char_p]
    lib.litebucket_flush_staged.restype = c_int64

    lib.litebucket_write_owner_addr.argtypes = [c_char_p, ctypes.c_void_p, c_size_t]
    lib.litebucket_write_owner_addr.restype = c_ssize_t

    lib.litebucket_write_owner_addr_or_probe.argtypes = [c_char_p, ctypes.c_void_p, c_size_t]
    lib.litebucket_write_owner_addr_or_probe.restype = c_ssize_t

    lib.litebucket_invalidate_cached_owner.argtypes = [c_char_p]
    lib.litebucket_invalidate_cached_owner.restype = None

    lib.litebucket_notify_remote_commit.argtypes = [c_char_p, c_uint64]
    lib.litebucket_notify_remote_commit.restype = c_int

    lib.litebucket_prefix_exists.argtypes = [c_char_p]
    lib.litebucket_prefix_exists.restype = c_int

    lib.litebucket_shred_prefix.argtypes = [c_char_p]
    lib.litebucket_shred_prefix.restype = c_ssize_t

    lib.litebucket_branch.argtypes = [c_char_p, c_char_p, c_int, c_int, ctypes.c_void_p, c_size_t]
    lib.litebucket_branch.restype = c_ssize_t

    lib.litebucket_branch_with_ttl.argtypes = [
        c_char_p,
        c_char_p,
        c_int,
        c_int,
        c_uint64,
        ctypes.c_void_p,
        c_size_t,
    ]
    lib.litebucket_branch_with_ttl.restype = c_ssize_t

    lib.litebucket_gc_branches.argtypes = [c_char_p, c_int, ctypes.c_void_p, c_size_t]
    lib.litebucket_gc_branches.restype = c_ssize_t

    lib.litebucket_diff_prefixes.argtypes = [c_char_p, c_char_p, c_int, ctypes.c_void_p, c_size_t]
    lib.litebucket_diff_prefixes.restype = c_ssize_t

    lib.litebucket_diff_prefixes_rows.argtypes = [
        c_char_p,
        c_char_p,
        c_int,
        c_int,
        c_size_t,
        ctypes.c_void_p,
        c_size_t,
    ]
    lib.litebucket_diff_prefixes_rows.restype = c_ssize_t

    lib.litebucket_merge_branch.argtypes = [
        c_char_p,
        c_char_p,
        c_int64,
        c_char_p,
        c_int,
        ctypes.c_void_p,
        c_size_t,
    ]
    lib.litebucket_merge_branch.restype = c_ssize_t

    lib.litebucket_merge_branch_opts.argtypes = [c_char_p, ctypes.c_void_p, c_size_t]
    lib.litebucket_merge_branch_opts.restype = c_ssize_t

    lib.litebucket_local_op.argtypes = [c_char_p, ctypes.c_void_p, c_size_t]
    lib.litebucket_local_op.restype = c_ssize_t

    lib.litebucket_promote_branch.argtypes = [
        c_char_p,
        c_char_p,
        c_int64,
        c_int,
        ctypes.c_void_p,
        c_size_t,
    ]
    lib.litebucket_promote_branch.restype = c_ssize_t

    lib.litebucket_set_branch_ttl.argtypes = [c_char_p, c_uint64, ctypes.c_void_p, c_size_t]
    lib.litebucket_set_branch_ttl.restype = c_ssize_t

    lib.litebucket_prometheus_metrics.argtypes = [ctypes.c_void_p, c_size_t]
    lib.litebucket_prometheus_metrics.restype = c_ssize_t

    lib.litebucket_doctor.argtypes = [ctypes.c_void_p, c_size_t]
    lib.litebucket_doctor.restype = c_ssize_t

    lib.litebucket_last_error.argtypes = [ctypes.c_void_p, c_size_t]
    lib.litebucket_last_error.restype = c_ssize_t

    lib.litebucket_replicate_start.argtypes = [c_char_p, ctypes.c_void_p, c_size_t]
    lib.litebucket_replicate_start.restype = c_int64

    lib.litebucket_replicate_status.argtypes = [c_int64, ctypes.c_void_p, c_size_t]
    lib.litebucket_replicate_status.restype = c_ssize_t

    lib.litebucket_replicate_stop.argtypes = [c_int64, ctypes.c_void_p, c_size_t]
    lib.litebucket_replicate_stop.restype = c_ssize_t


def load(explicit_path: str | os.PathLike[str] | None = None) -> str:
    """Load ``liblitebucket`` into both ``ctypes`` and Python's ``sqlite3`` permanently."""
    global _LIB, _LOADED_PATH, _EXTENSION_REGISTERED
    resolved = library_path(explicit_path)

    if _LIB is None or _LOADED_PATH != resolved:
        lib = ctypes.CDLL(resolved)
        _configure_abi(lib)
        _LIB = lib
        _LOADED_PATH = resolved

    if not _EXTENSION_REGISTERED:
        conn = sqlite3.connect(":memory:")
        try:
            conn.enable_load_extension(True)
            conn.load_extension(resolved)
            _EXTENSION_REGISTERED = True
        finally:
            conn.close()

    return resolved


def _lib() -> ctypes.CDLL:
    if _LIB is None:
        load()
    assert _LIB is not None
    return _LIB


def _c_opt_str(val: str | None) -> bytes | None:
    if val is None or val == "":
        return None
    return val.encode("utf-8")


def _read_c_buf(call_fn: Any, initial_cap: int = 4096) -> str:
    cap = initial_cap
    while True:
        buf = ctypes.create_string_buffer(cap)
        n = int(call_fn(ctypes.byref(buf), cap))
        if n >= 0:
            return buf.raw[:n].decode("utf-8")
        needed = -n
        if needed <= cap or needed > 64 * 1024 * 1024:
            raise RuntimeError(last_error() or "litebucket native call failed")
        cap = needed


_MAX_ANSWER = 64 * 1024 * 1024


def _run_json_op(call_fn: Any) -> str:
    """Run a native operation that answers in JSON, exactly once.

    An answer that doesn't fit is dropped, and calling again would run the operation again. So the
    buffer has room for any answer from the start. Memory that is never touched costs nothing.
    """
    buf = (ctypes.c_char * _MAX_ANSWER).from_buffer(mmap.mmap(-1, _MAX_ANSWER))
    n = int(call_fn(ctypes.byref(buf), _MAX_ANSWER))
    if n < -_MAX_ANSWER:
        raise RuntimeError("litebucket operation finished, but its answer is larger than 64 MB")
    if n < 0:
        raise RuntimeError(last_error() or "litebucket native call failed")
    return ctypes.string_at(buf, n).decode("utf-8")


def _sanitize_prefix(prefix: str) -> str:
    cleaned = str(prefix or "").strip().strip("/")
    if not cleaned:
        raise ValueError("LiteBucket prefix must be non-empty")
    for ch in ("\0", "\\", "#", ";", "?", "&", "%"):
        if ch in cleaned:
            raise ValueError(f"Invalid character {ch!r} in LiteBucket prefix")
    if any(seg in ("", ".", "..") for seg in cleaned.split("/")):
        raise ValueError(f"Invalid path traversal segment in LiteBucket prefix: {prefix!r}")
    return cleaned


def database_uri(
    prefix: str,
    *,
    read_only: bool = False,
    **options: Any,
) -> str:
    """Build a SQLite URI (`file:<prefix>?vfs=litebucket&...`) for ``sqlite3.connect(..., uri=True)``."""
    clean = _sanitize_prefix(prefix)
    params: list[tuple[str, str]] = [("vfs", VFS_NAME)]
    if read_only:
        params.append(("mode", "ro"))
    for k, raw in options.items():
        if raw is None:
            continue
        mapped = _KEY_MAP.get(k, k)
        if isinstance(raw, bool):
            params.append((mapped, "1" if raw else "0"))
        else:
            params.append((mapped, str(raw)))
    return f"file:{clean}?{urlencode(params)}"


def parse_database_url(url: str | None) -> str | None:
    """Convert ``litebucket://<prefix>[?k=v]`` to a SQLite URI, or return ``None`` if not LiteBucket."""
    if not url:
        return None
    trimmed = url.strip()
    if not trimmed.startswith("litebucket://"):
        return None
    rest = trimmed[len("litebucket://") :]
    if "?" in rest:
        raw_prefix, raw_query = rest.split("?", 1)
        raw_query = raw_query.split("#", 1)[0]
    else:
        raw_prefix, raw_query = rest, ""
    clean = _sanitize_prefix(raw_prefix)
    params: list[tuple[str, str]] = [("vfs", VFS_NAME)]
    if raw_query:
        # A native overlay URL contains a literal absolute path, not form data.
        if "overlay=" in raw_query:
            raw_query = raw_query.replace("+", "%2B")
        for k, v in parse_qsl(raw_query, keep_blank_values=True):
            if k != "vfs":
                params.append((k, v))
    return f"file:{clean}?{urlencode(params)}"


def open_database(
    prefix_or_url: str,
    *,
    read_only: bool = False,
    check_same_thread: bool = False,
    **options: Any,
) -> sqlite3.Connection:
    """Open a LiteBucket Cloud VFS database directly with Python's built-in ``sqlite3``."""
    load()
    if str(prefix_or_url).strip().startswith("litebucket://"):
        uri = parse_database_url(prefix_or_url)
        assert uri is not None
    else:
        uri = database_uri(prefix_or_url, read_only=read_only, **options)
    return sqlite3.connect(uri, uri=True, check_same_thread=check_same_thread)


# Python DB-API ergonomic alias (`litebucket.connect(...)` == `litebucket.open_database(...)`)
connect = open_database


def effective_txid(prefix: str | None = None) -> int:
    val = int(_lib().litebucket_effective_txid(_c_opt_str(prefix)))
    return max(val, 0)


def catch_up_to_txid(prefix: str | None, min_txid: int, max_wait_ms: int = 1000) -> int:
    if min_txid < 0:
        raise ValueError("min_txid must be >= 0")
    res = int(
        _lib().litebucket_catch_up_to_txid(
            _c_opt_str(prefix), int(min_txid), int(max(0, min(max_wait_ms, 2000)))
        )
    )
    if res < 0:
        raise RuntimeError(last_error() or "catch_up_to_txid failed")
    return res


def catch_up_prefix(prefix: str | None = None) -> int:
    res = int(_lib().litebucket_catch_up_prefix(_c_opt_str(prefix)))
    if res < 0:
        raise RuntimeError(last_error() or "catch_up_prefix failed")
    return res


def flush_staged(prefix: str | None = None) -> int:
    res = int(_lib().litebucket_flush_staged(_c_opt_str(prefix)))
    if res < 0:
        message = last_error() or "flush_staged failed"
        raise (LostCommitError if message.startswith("LITEBUCKET_LOST_COMMIT") else RuntimeError)(message)
    return res


def write_owner_addr(prefix: str | None = None) -> str | None:
    s = _read_c_buf(lambda ptr, cap: _lib().litebucket_write_owner_addr(_c_opt_str(prefix), ptr, cap))
    return s or None


def write_owner_addr_or_probe(prefix: str) -> str | None:
    if not prefix:
        return None
    s = _read_c_buf(
        lambda ptr, cap: _lib().litebucket_write_owner_addr_or_probe(prefix.encode("utf-8"), ptr, cap)
    )
    return s or None


def invalidate_cached_owner(prefix: str) -> None:
    if prefix:
        _lib().litebucket_invalidate_cached_owner(prefix.encode("utf-8"))


def notify_remote_commit(prefix: str, min_txid: int) -> bool:
    rc = int(_lib().litebucket_notify_remote_commit(prefix.encode("utf-8"), int(min_txid)))
    if rc < 0:
        raise ValueError("invalid arguments to notify_remote_commit")
    return rc == 1


def prefix_exists(prefix: str) -> bool:
    rc = int(_lib().litebucket_prefix_exists(prefix.encode("utf-8")))
    if rc < 0:
        raise RuntimeError(last_error() or "prefix_exists failed")
    return rc == 1


def shred_prefix(prefix: str) -> dict[str, int]:
    """Delete the database at ``prefix`` from the bucket, and every other one below it.

    Close it in every process first: an app that still has it open can write all of the old rows into the
    bucket again, without a message. Old versions that the bucket keeps, and copies, stay.
    """
    n = int(_lib().litebucket_shred_prefix(prefix.encode("utf-8")))
    if n < 0:
        raise RuntimeError(last_error() or "shred_prefix failed")
    return {"deleted_objects": n}


def branch(
    from_prefix: str,
    to_prefix: str,
    *,
    copy: bool = False,
    force: bool = False,
    ttl_seconds: int | None = None,
) -> dict[str, Any]:
    ttl_u64 = max(0, int(ttl_seconds)) if ttl_seconds is not None else 0
    raw = _run_json_op(
        lambda ptr, cap: _lib().litebucket_branch_with_ttl(
            from_prefix.encode("utf-8"),
            to_prefix.encode("utf-8"),
            1 if copy else 0,
            1 if force else 0,
            ttl_u64,
            ptr,
            cap,
        )
    )
    data = json.loads(raw)
    if data.get("ok") is False:
        raise RuntimeError(data.get("error") or "LiteBucket branch failed")
    return data


def gc_branches(
    parent_prefix: str | None = None,
    *,
    dry_run: bool = False,
) -> dict[str, Any]:
    """Reap expired ephemeral CoW branches (`branch(..., ttl_seconds=...)`)."""
    raw = _run_json_op(
        lambda ptr, cap: _lib().litebucket_gc_branches(
            _c_opt_str(parent_prefix),
            1 if dry_run else 0,
            ptr,
            cap,
        )
    )
    data = json.loads(raw)
    if data.get("ok") is False:
        raise RuntimeError(data.get("error") or "LiteBucket gc_branches failed")
    return data


def diff_prefixes(
    base_prefix: str,
    branch_prefix: str,
    *,
    include_tables: bool = False,
    include_rows: bool = False,
    max_rows_per_table: int = 200,
) -> dict[str, Any]:
    """Compare a base prefix and branch prefix directly in S3/R2 (chunk delta + optional table/row diff)."""
    raw = _run_json_op(
        lambda ptr, cap: _lib().litebucket_diff_prefixes_rows(
            base_prefix.encode("utf-8"),
            branch_prefix.encode("utf-8"),
            1 if include_tables else 0,
            1 if include_rows else 0,
            max(1, int(max_rows_per_table)),
            ptr,
            cap,
        )
    )
    data = json.loads(raw)
    if data.get("ok") is False:
        raise RuntimeError(data.get("error") or "LiteBucket diff_prefixes failed")
    return data


def merge_branch(
    branch_prefix: str,
    target_prefix: str,
    *,
    base_txid: int | None = None,
    expect_branch_txid: int | None = None,
    on_conflict: str = "fail",
    granularity: str = "column",
    conflict_overrides: Mapping[str, str] | None = None,
    validate_sql: list[str] | tuple[str, ...] | None = None,
    dry_run: bool = False,
) -> dict[str, Any]:
    """Logical SQL 3-way merge of a diverged branch back into ``target_prefix``."""
    payload: dict[str, Any] = {
        "branch_prefix": branch_prefix,
        "target_prefix": target_prefix,
        "on_conflict": on_conflict,
        "granularity": granularity,
        "dry_run": bool(dry_run),
    }
    if base_txid is not None:
        payload["base_txid"] = int(base_txid)
    if expect_branch_txid is not None:
        payload["expect_branch_txid"] = int(expect_branch_txid)
    if conflict_overrides:
        payload["conflict_overrides"] = dict(conflict_overrides)
    if validate_sql:
        payload["validate_sql"] = list(validate_sql)
    encoded = json.dumps(payload).encode("utf-8")
    raw = _run_json_op(lambda ptr, cap: _lib().litebucket_merge_branch_opts(encoded, ptr, cap))
    data = json.loads(raw)
    if data.get("ok") is False:
        raise RuntimeError(data.get("error") or "LiteBucket merge_branch failed")
    return data


def local_op(request: Mapping[str, Any]) -> Any:
    """Execute a storage-independent local branching operation (zero S3 credentials required)."""
    encoded = json.dumps(dict(request)).encode("utf-8")
    raw = _run_json_op(lambda ptr, cap: _lib().litebucket_local_op(encoded, ptr, cap))
    data = json.loads(raw)
    if not data or data.get("ok") is False:
        raise RuntimeError((data or {}).get("error") or "LiteBucket local_op failed")
    return data.get("data")


class OverlaySession:
    """Handle to a persistent overlay. Close SQLite connections before changing save states."""

    def __init__(self, path: str | os.PathLike[str]) -> None:
        self.path = os.path.abspath(path)

    @classmethod
    def create(
        cls, path: str | os.PathLike[str], source: str | os.PathLike[str], *,
        at: str | None = None, txid: int | None = None,
    ) -> "OverlaySession":
        session = cls(path)
        session._op("create", source=os.fspath(source), at=at, txid=txid)
        return session

    def _op(self, op: str, **args: Any) -> Any:
        return local_op({"op": f"overlay_{op}", "db_path": self.path, **args})

    @property
    def url(self) -> str:
        return self._op("url")

    def connect(self) -> sqlite3.Connection:
        return open_database(self.url)

    def checkpoint(self, name: str) -> None:
        self._op("checkpoint", name=name)

    def rewind(self, name: str) -> None:
        self._op("rewind", name=name)

    def reset(self) -> None:
        self._op("reset")

    def fork(self, path: str | os.PathLike[str], checkpoint: str | None = None) -> "OverlaySession":
        child = OverlaySession(path)
        self._op("fork", to=child.path, checkpoint=checkpoint)
        return child

    def diff(self) -> dict[str, Any]:
        return self._op("diff")


class SpeculativeRunner:
    """Run a child with an overlay URL. Route effects through adapters.defer_side_effect."""

    def __init__(self, session: OverlaySession) -> None:
        self.session = session

    def run(self, *argv: str) -> subprocess.CompletedProcess:
        if not argv:
            raise ValueError("a command is required")
        env = dict(os.environ, DATABASE_URL=self.session.url, LITEBUCKET_SPECULATIVE="1")
        return subprocess.run(argv, env=env, check=True)


class LocalBranchRepo:
    """Native Local SQLite Branching Repository (zero S3 credentials, zero custom VFS)."""

    def __init__(self, db_path: str | os.PathLike[str]) -> None:
        self.db_path = str(Path(db_path).resolve())

    @classmethod
    def init(cls, db_path: str | os.PathLike[str]) -> tuple["LocalBranchRepo", dict[str, Any]]:
        repo = cls(db_path)
        rep = local_op({"op": "init", "db_path": repo.db_path})
        return repo, rep

    def checkpoint(self, branch: str = "main", *, label: str | None = None) -> dict[str, Any]:
        return local_op({"op": "checkpoint", "db_path": self.db_path, "branch": branch, "label": label})

    def branch(
        self,
        new_name: str,
        *,
        from_branch: str = "main",
        from_rev_id: str | None = None,
        ttl_seconds: int | None = None,
        force: bool = False,
    ) -> dict[str, Any]:
        return local_op(
            {
                "op": "branch",
                "db_path": self.db_path,
                "from": from_branch,
                "to": new_name,
                "from_rev_id": from_rev_id,
                "ttl_secs": ttl_seconds,
                "force": bool(force),
            }
        )

    def branches(self) -> list[dict[str, Any]]:
        return local_op({"op": "branches", "db_path": self.db_path})

    def branch_path(self, branch_name: str = "main") -> str:
        return local_op({"op": "branch_path", "db_path": self.db_path, "branch": branch_name})["path"]

    def connect(self, branch_name: str = "main", **sqlite_kwargs: Any) -> sqlite3.Connection:
        # `mode=rw`: if the branch's file is gone, fail instead of creating an empty database.
        uri = f"{Path(self.branch_path(branch_name)).as_uri()}?mode=rw"
        return sqlite3.connect(uri, **{**sqlite_kwargs, "uri": True})

    def log(self, *, branch: str | None = None, limit: int = 50) -> list[dict[str, Any]]:
        return local_op({"op": "log", "db_path": self.db_path, "branch": branch, "limit": int(limit)})

    def diff(
        self,
        branch_name: str,
        *,
        from_branch: str = "main",
        include_tables: bool = True,
        include_rows: bool = False,
        max_rows_per_table: int = 200,
    ) -> dict[str, Any]:
        return local_op(
            {
                "op": "diff",
                "db_path": self.db_path,
                "from": from_branch,
                "to": branch_name,
                "include_tables": bool(include_tables),
                "include_rows": bool(include_rows),
                "max_rows_per_table": int(max_rows_per_table),
            }
        )

    def merge(
        self,
        branch_name: str,
        *,
        to: str = "main",
        base_rev_id: str | None = None,
        granularity: str = "column",
        on_conflict: str = "fail",
        conflict_overrides: Mapping[str, str] | None = None,
        validate_sql: list[str] | tuple[str, ...] | None = None,
        dry_run: bool = False,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "op": "merge",
            "db_path": self.db_path,
            "from": branch_name,
            "to": to,
            "base_rev_id": base_rev_id,
            "granularity": granularity,
            "on_conflict": on_conflict,
            "dry_run": bool(dry_run),
        }
        if conflict_overrides:
            payload["conflict_overrides"] = dict(conflict_overrides)
        if validate_sql:
            payload["validate_sql"] = list(validate_sql)
        return local_op(payload)

    def set_ttl(self, branch_name: str, ttl_seconds: int | None = None) -> dict[str, Any]:
        return local_op({"op": "ttl", "db_path": self.db_path, "branch": branch_name, "ttl_secs": ttl_seconds})

    def shred(self, branch_name: str) -> dict[str, Any]:
        return local_op({"op": "shred", "db_path": self.db_path, "branch": branch_name})

    def gc_branches(self, *, now_ms: int | None = None, dry_run: bool = False) -> dict[str, Any]:
        return local_op(
            {"op": "gc_branches", "db_path": self.db_path, "now_ms": now_ms, "dry_run": bool(dry_run)}
        )

    def create_pr(
        self,
        branch_name: str,
        *,
        to: str = "main",
        title: str | None = None,
        author: str = "python",
    ) -> dict[str, Any]:
        return local_op(
            {
                "op": "pr_create",
                "db_path": self.db_path,
                "from": branch_name,
                "to": to,
                "title": title or f"Merge {branch_name} into {to}",
                "author": author,
            }
        )

    def list_prs(self, *, status: str | None = None) -> list[dict[str, Any]]:
        return local_op({"op": "pr_list", "db_path": self.db_path, "status": status})

    def merge_pr(
        self,
        pr_id: str,
        *,
        granularity: str = "column",
        on_conflict: str = "fail",
        conflict_overrides: Mapping[str, str] | None = None,
        validate_sql: list[str] | tuple[str, ...] | None = None,
        shred_after: bool = False,
        dry_run: bool = False,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "op": "pr_merge",
            "db_path": self.db_path,
            "id": pr_id,
            "granularity": granularity,
            "on_conflict": on_conflict,
            "shred_after": bool(shred_after),
            "dry_run": bool(dry_run),
        }
        if conflict_overrides:
            payload["conflict_overrides"] = dict(conflict_overrides)
        if validate_sql:
            payload["validate_sql"] = list(validate_sql)
        return local_op(payload)

    def create_changeset(
        self,
        branch_name: str,
        *,
        to: str = "main",
        base_rev_id: str | None = None,
    ) -> dict[str, Any]:
        return local_op(
            {
                "op": "changeset_create",
                "db_path": self.db_path,
                "branch": branch_name,
                "target": to,
                "base_rev_id": base_rev_id,
            }
        )

    def list_changesets(self, *, status: str | None = None) -> list[dict[str, Any]]:
        return local_op({"op": "changeset_list", "db_path": self.db_path, "status": status})

    def get_changeset(self, changeset_id: str) -> dict[str, Any]:
        return local_op({"op": "changeset_get", "db_path": self.db_path, "id": changeset_id})

    def validate_changeset(
        self,
        changeset_id: str,
        *,
        granularity: str = "column",
        on_conflict: str = "fail",
        conflict_overrides: Mapping[str, str] | None = None,
        validate_sql: list[str] | tuple[str, ...] | None = None,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "op": "changeset_validate",
            "db_path": self.db_path,
            "id": changeset_id,
            "granularity": granularity,
            "on_conflict": on_conflict,
        }
        if conflict_overrides:
            payload["conflict_overrides"] = dict(conflict_overrides)
        if validate_sql:
            payload["validate_sql"] = list(validate_sql)
        return local_op(payload)

    def invert_changeset(self, changeset_id: str) -> dict[str, Any]:
        return local_op({"op": "changeset_invert", "db_path": self.db_path, "id": changeset_id})

    def apply_changeset(
        self,
        changeset_id: str,
        *,
        granularity: str = "column",
        on_conflict: str = "fail",
        conflict_overrides: Mapping[str, str] | None = None,
        validate_sql: list[str] | tuple[str, ...] | None = None,
        dry_run: bool = False,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "op": "changeset_apply",
            "db_path": self.db_path,
            "id": changeset_id,
            "granularity": granularity,
            "on_conflict": on_conflict,
            "dry_run": bool(dry_run),
        }
        if conflict_overrides:
            payload["conflict_overrides"] = dict(conflict_overrides)
        if validate_sql:
            payload["validate_sql"] = list(validate_sql)
        return local_op(payload)

    def verify(self, target: str = "main") -> dict[str, Any]:
        return local_op({"op": "verify", "db_path": self.db_path, "target": target})

    def query_readonly(
        self,
        sql: str,
        *,
        target: str = "main",
        max_rows: int = 200,
        timeout_ms: int = 2000,
    ) -> dict[str, Any]:
        return local_op(
            {
                "op": "query_readonly",
                "db_path": self.db_path,
                "target": target,
                "sql": sql,
                "max_rows": max_rows,
                "timeout_ms": timeout_ms,
            }
        )

    def recover_selective(
        self,
        from_rev_id: str,
        *,
        target: str = "main",
        repair_branch_name: str | None = None,
        tables: list[str] | tuple[str, ...] | None = None,
        include_modified: bool = False,
        include_fk_dependencies: bool = True,
        validate_sql: list[str] | tuple[str, ...] | None = None,
        ttl_seconds: int | None = None,
        actor: str = "python",
    ) -> dict[str, Any]:
        return local_op(
            {
                "op": "recover_selective",
                "db_path": self.db_path,
                "from_rev_id": from_rev_id,
                "target_branch": target,
                "repair_branch_name": repair_branch_name,
                "tables": list(tables or []),
                "include_modified": bool(include_modified),
                "include_fk_dependencies": bool(include_fk_dependencies),
                "validate_sql": list(validate_sql or []),
                "ttl_secs": ttl_seconds,
                "actor": actor,
            }
        )

    def revert_revisions(
        self,
        from_rev_id: str,
        to_rev_id: str,
        *,
        target: str = "main",
        granularity: str = "column",
        on_conflict: str = "fail",
        validate_sql: list[str] | tuple[str, ...] | None = None,
        dry_run: bool = False,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "op": "revert_revisions",
            "db_path": self.db_path,
            "from_rev_id": from_rev_id,
            "to_rev_id": to_rev_id,
            "target": target,
            "granularity": granularity,
            "on_conflict": on_conflict,
            "dry_run": bool(dry_run),
        }
        if validate_sql:
            payload["validate_sql"] = list(validate_sql)
        return local_op(payload)

    def restore_revision(self, rev_id: str, *, target: str = "main") -> dict[str, Any]:
        return local_op(
            {"op": "restore_revision", "db_path": self.db_path, "rev_id": rev_id, "target": target}
        )

    def audit_log(self, *, limit: int = 50) -> list[dict[str, Any]]:
        return local_op({"op": "audit_log", "db_path": self.db_path, "limit": limit})


# Universal domain-neutral alias (RFC §5)
BranchRepository = LocalBranchRepo


def promote_branch(
    branch_prefix: str,
    target_prefix: str,
    *,
    expect_target_txid: int | None = None,
    force: bool = False,
) -> dict[str, Any]:
    """Atomically CAS fast-forward promote a branch onto a target prefix."""
    exp = -1 if expect_target_txid is None else int(expect_target_txid)
    raw = _run_json_op(
        lambda ptr, cap: _lib().litebucket_promote_branch(
            branch_prefix.encode("utf-8"),
            target_prefix.encode("utf-8"),
            exp,
            1 if force else 0,
            ptr,
            cap,
        )
    )
    data = json.loads(raw)
    if data.get("ok") is False:
        raise RuntimeError(data.get("error") or "LiteBucket promote_branch failed")
    return data


def set_branch_ttl(
    prefix: str,
    ttl_seconds: int | None = None,
) -> dict[str, Any]:
    """Update or clear (`ttl_seconds=None`) a branch's TTL via 1-PUT `If-Match` CAS."""
    ttl_u64 = 0 if not ttl_seconds or ttl_seconds <= 0 else int(ttl_seconds)
    raw = _run_json_op(
        lambda ptr, cap: _lib().litebucket_set_branch_ttl(
            prefix.encode("utf-8"),
            ttl_u64,
            ptr,
            cap,
        )
    )
    data = json.loads(raw)
    if data.get("ok") is False:
        raise RuntimeError(data.get("error") or "LiteBucket set_branch_ttl failed")
    return data


def prometheus_metrics() -> str:
    return _read_c_buf(lambda ptr, cap: _lib().litebucket_prometheus_metrics(ptr, cap))


def doctor() -> dict[str, Any]:
    raw = _run_json_op(lambda ptr, cap: _lib().litebucket_doctor(ptr, cap))
    return json.loads(raw)


def last_error() -> str | None:
    s = _read_c_buf(lambda ptr, cap: _lib().litebucket_last_error(ptr, cap))
    return s or None


class ReplicatorHandle:
    """Gear 1 WAL replicator handle (supports `with start_replicator(...) as rep:`)."""

    def __init__(self, handle_id: int) -> None:
        self.handle_id = handle_id
        self._stopped = False

    def status(self) -> dict[str, Any] | None:
        probe = ctypes.create_string_buffer(1)
        rc = int(_lib().litebucket_replicate_status(self.handle_id, ctypes.byref(probe), 0))
        if rc == -1:
            return None
        raw = _read_c_buf(lambda ptr, cap: _lib().litebucket_replicate_status(self.handle_id, ptr, cap))
        return json.loads(raw)

    def stop(self) -> dict[str, Any] | None:
        if self._stopped:
            return None
        self._stopped = True
        buf = ctypes.create_string_buffer(4096)
        n = int(_lib().litebucket_replicate_stop(self.handle_id, ctypes.byref(buf), 4096))
        if n == -1:
            return None
        if n >= 0:
            return json.loads(buf.raw[:n].decode("utf-8"))
        needed = -n
        big = ctypes.create_string_buffer(needed)
        n2 = int(_lib().litebucket_replicate_stop(self.handle_id, ctypes.byref(big), needed))
        if n2 < 0:
            raise RuntimeError("replicate_stop failed")
        return json.loads(big.raw[:n2].decode("utf-8"))

    def __enter__(self) -> "ReplicatorHandle":
        return self

    def __exit__(self, *_: Any) -> None:
        self.stop()


def start_replicator(config: Mapping[str, Any]) -> ReplicatorHandle:
    """Start a Gear 1 WAL replicator pool. It runs in a process of its own, which ends with this one."""
    cfg_json = json.dumps(dict(config)).encode("utf-8")
    err_buf = ctypes.create_string_buffer(4096)
    hid = int(_lib().litebucket_replicate_start(cfg_json, ctypes.byref(err_buf), 4096))
    if hid <= 0:
        msg = err_buf.value.decode("utf-8", errors="replace").strip()
        raise RuntimeError(msg or "failed to start LiteBucket WAL replicator")
    return ReplicatorHandle(hid)


__all__ = [
    "VFS_NAME",
    "BranchRepository",
    "LocalBranchRepo",
    "LostCommitError",
    "OverlaySession",
    "SpeculativeRunner",
    "ReplicatorHandle",
    "branch",
    "catch_up_prefix",
    "catch_up_to_txid",
    "database_uri",
    "diff_prefixes",
    "doctor",
    "effective_txid",
    "flush_staged",
    "gc_branches",
    "invalidate_cached_owner",
    "last_error",
    "local_op",
    "merge_branch",
    "promote_branch",
    "set_branch_ttl",
    "library_path",
    "load",
    "notify_remote_commit",
    "open_database",
    "parse_database_url",
    "prefix_exists",
    "prometheus_metrics",
    "shred_prefix",
    "start_replicator",
    "write_owner_addr",
    "write_owner_addr_or_probe",
]
