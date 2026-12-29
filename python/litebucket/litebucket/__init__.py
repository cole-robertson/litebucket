"""LiteBucket for Python: Durable SQLite directly on S3 & Cloudflare R2.

Zero runtime dependencies (uses Python's built-in ``sqlite3`` + ``ctypes`` over ``liblitebucket``).
"""

from __future__ import annotations

import contextlib
import ctypes
import json
import mmap
import os
import platform
import re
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

    lib.litebucket_shred.argtypes = [c_char_p, c_int, ctypes.c_void_p, c_size_t]
    lib.litebucket_shred.restype = c_ssize_t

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


def _utf8(name: str) -> bytes:
    try:
        return name.encode("utf-8")
    except UnicodeEncodeError:
        raise _refused(
            "it isn't valid text",
            f"Invalid LiteBucket name {_shown(name, 200)}: it isn't valid text. It was cut in the middle of a character, or it isn't UTF-8. "
            "To go on with its database, write .encode('utf-8', 'surrogateescape').decode('utf-8', 'replace') behind the name. Go on cutting or "
            "reading the names as you do: in another way, others mean another database",
        ) from None


# LiteBucket keeps files of its own under these names below a database. S3 compares exactly, and above the first part there is never
# a database. `x/branches/name` stays allowed: our playground makes such names.
_OUR_FOLDERS = ("ltx", "snapshots")
_OVERLAY_PINS = "_litebucket_overlay_pins"


def _our_folder(name: str) -> str | None:
    """The folder with LiteBucket's own files in which a database of this name would be."""
    parts = name.split("/")
    if parts[0] == _OVERLAY_PINS:
        return _OVERLAY_PINS
    for i, part in enumerate(parts):
        if i and (part in _OUR_FOLDERS or part == "branches" and i == len(parts) - 1):
            return "/".join(parts[: i + 1])
    return None


def _shown(name: Any, most: int = 1024) -> str:
    """A name in an error. S3 takes no key with more than 1,024 bytes, so nothing is lost if a line for a longer name is no use. An address
    can have a password in it, and errors end up in logs."""
    if isinstance(name, str) and "://" in name:
        name = name.partition("://")[0] + "://..."
    text = repr(re.sub(r"(\A|/)([^/:]*):[^/]*@", r"\1\2:...@", name) if isinstance(name, str) else name)
    return text if len(text) <= most + 2 else f"{text[:most]}... ({len(text)} characters)"


def _refused(kind: str, text: str) -> ValueError:
    """`kind` is the reason without the name, for whoever only wants to say each reason once."""
    error = ValueError(text)
    error.kind = kind  # type: ignore[attr-defined]
    return error


def _text(given: Any, address: bool) -> str:
    """Up to v0.8.1, an address took `str(given)`, and every other function `given.encode()`. For an `Enum`, these aren't the same."""
    if address:
        return str(given or "")
    if issubclass(type(given), str):
        return str.__str__(given)
    if given is None:
        return ""
    if not hasattr(given, "encode"):  # Django's lazy text has it
        raise _refused("it isn't text", f"Invalid LiteBucket name {_shown(given, 200)}: it isn't text, but {type(given).__name__}")
    return given.encode("utf-8").decode("utf-8")


def _same(name: str) -> str:
    """The library leaves out these parts."""
    return "/".join(part for part in name.split("/") if part not in ("", "."))


def _librarys_name(given: Any) -> str:
    """The name that the library makes of it, without a slash too many. For whoever only looks up the owner of a database: nothing is opened
    with it, and the app may have built its address by hand."""
    name = _text(given, False)
    return _name(_same(name), value=name)


_OURS = ("DATABASE_URL", "LITEBUCKET_PREFIX", "S3_PREFIX")
_SEEN = set(map(os.environ.get, _OURS))


def _is_our_variable(value: Any) -> bool:
    """Whoever runs the app writes these variables. A value that is passed on as a whole means the same database as it always has, also when
    the app has taken the variable away in the meantime."""
    text = str(value or "")
    if not text.strip():
        return False
    now = text in map(os.environ.get, _OURS)
    if now and len(_SEEN) < 100:
        _SEEN.add(text)
    return now or text in _SEEN


def _name(
    given: Any,
    *,
    address: bool = False,
    target: bool = False,
    deletes: bool = False,
    spaces: bool = True,
    base: bool = False,
    value: str | None = None,
    trust: bool = True,
) -> str:
    """The one check for the name of a database. Every function that takes one comes here before it does anything.

    A name is taken exactly as it is, or refused. In an `address`, SQLite reads some characters as something else. A space at either
    end is a part of the name, except where it was taken off up to v0.8.1: in an address, and with `spaces=False`. A `target` is written.
    `value` is the whole address, and `base` the base of a store.

    The value of one of our variables goes to the library exactly as it always has, so it can't move. Not where something is deleted or
    replaced (`trust=False`): there, a name with an empty part of its own can be the same text by chance.
    """
    name = _text(given, address)
    if trust and not (target or deletes) and _is_our_variable(name if value is None else value):
        if not address:
            return name
        name = name.strip().strip("/")
        if base:  # each method of the store checks it again, where it uses it
            return name if "://" in name else "/".join(filter(None, name.split("/")))
    _utf8(name)
    parts, kind, more = name.split("/"), "", ""
    if not name.strip(" "):
        kind, more = "it's empty", " Perhaps a variable isn't set."
    elif "://" in name:
        kind = "it's an address, and not the name of a database"
        if name.startswith("litebucket://"):
            more = f" The name in it is {_shown(_same(name[len('litebucket://') :].partition('?')[0]))}."
    elif any(ord(c) < 32 or 127 <= ord(c) < 160 for c in name):
        kind = "it has a line break or another control character"
        more = " If it comes from a file, take that off where you read it, with .strip()."
    elif "" in parts or "." in parts or ".." in parts:
        kind = "it begins or ends with a slash, or it has a part that is empty, `.` or `..` (path traversal)"
        if _same(name) and not {".", ".."}.intersection(parts):  # with a dot, there has never been a database
            more = f" Without that, it's {_shown(_same(name))}, the same database."
    elif (address or not spaces) and name != name.strip():
        kind = "it begins or ends with a space"
        more = " If it comes from a file, take that off where you read it, with .strip()."
        if name.strip():
            more += f" Without that, it's {_shown(name.strip())}, the same database."
    else:
        kind = next((f"it has a {c!r}" for c in ("\\#;?&%" if address else "\\") if c in name), "")
    if kind:
        raise _refused(kind, f"Invalid LiteBucket prefix {_shown(name, 200)}: {kind}.{more} If a customer or somebody else has chosen it, refuse it, and don't change it")
    ours = _our_folder(name)
    if ours and (address or target):
        raise _refused(
            "our folder",
            f"Invalid LiteBucket prefix {_shown(name, 200)}: LiteBucket keeps files of its own under {_shown(ours, 200)}, so a database needs another name. If there is "
            f"one already, copy it, with the same encryption variables: litebucket.branch({_shown(name)}, 'another/name', copy=True). If its address "
            "has a tenant_key_id, set LITEBUCKET_TENANT_KEY_ID to it for that",
        )
    if deletes and len(parts) > 1 and parts[-1] in (*_OUR_FOLDERS, "branches"):
        raise _refused(
            "our folder",
            f"Invalid LiteBucket prefix {_shown(name, 200)}: nothing was deleted. LiteBucket keeps files of the database {_shown('/'.join(parts[:-1]), 200)} there, "
            "and they would be deleted, too. A later version can delete only the database with this name",
        )
    return name


def _refuse_the_variables_database(name: str, params: Any, value: Any) -> None:
    """While one of the two variables is set, the library takes a name that ends like a file for the variable's database, except in an
    old state or an overlay."""
    if _is_our_variable(value):
        return
    exact = any(key.lower().startswith("overlay") or key in ("base", "txid", "at") for key in params)  # as the library has it
    if name.lower().endswith((".db", ".sqlite", ".sqlite3")) and not exact:
        variable = next((v for v in ("LITEBUCKET_PREFIX", "S3_PREFIX") if os.environ.get(v, "").strip()), None)
        value = os.environ[variable].strip().strip("/") if variable else ""
        its = _same(value)
        if variable and name != its:
            # With a slash too many or a dot in it, only the library takes it, and no address.
            line = f"os.environ.get({variable!r}, {_shown(name)})" if its == value else _shown(its)
            line = line if its else "'default'"
            raise ValueError(
                f"Invalid LiteBucket prefix {_shown(name, 200)}: {variable} is set, and then a name that ends like a file (.db, .sqlite, .sqlite3) "
                f"opens the database in {variable}, not one that is called like that. To go on with that one, write "
                f"{line}. If a customer or somebody else has chosen the name, refuse it"
            )


def _exists(name: str) -> bool:
    rc = int(_lib().litebucket_prefix_exists(name.encode("utf-8")))
    if rc < 0:
        raise RuntimeError(last_error() or "prefix_exists failed")
    return rc == 1


class CheckpointMovedError(LookupError):
    """v0.8.1 and older had this checkpoint or sandbox at another place, `older`. `deleted`: how many objects have been deleted at the new one."""

    def __init__(self, name: str, older: str, deleted: int | None = None) -> None:
        super().__init__(name, older, deleted)
        self.name, self.older, self.deleted = name, older, deleted

    def __str__(self) -> str:
        name, older = _shown(self.name), _shown(self.older)
        done, more = f"{self.deleted} objects were deleted under {name}, so nothing is there any more", "delete them, too"
        if self.deleted is None:
            done, more = f"Nothing is saved under {name}", f"copy them: litebucket.branch({older}, {name}, copy=True). If they are another id's, this begins a new one: sqlite3.connect(litebucket.database_uri({name}), uri=True)"
        return f"{done}. But v0.8.1 and older had it at {older}, and something is still there. Several ids could have the same name there, so look whose rows they are. "\
            f"Never let your app do this by itself for an id that somebody else has chosen. If they are its own, {more}"


def _older_place(name: str) -> str | None:
    """Where v0.8.1 and older had the checkpoint or sandbox at this place, if that was another one."""
    folder, _, place = name.rpartition("/")
    if not folder.endswith(("/checkpoints", "/sandboxes")):
        return None
    older, sign, digest = place.rpartition(".id-")
    if not sign or len(digest) != 32 or digest.strip("0123456789abcdef"):
        older = place.strip("-")
    return f"{folder}/{older}" if older not in ("", place) else None


def _hidden(name: str) -> str | None:
    """The older place, if something is there and nothing at this one."""
    older = _older_place(name)
    return older if older and not _exists(name) and _exists(older) else None


def _there(name: str) -> str:
    """For each function that needs a database that is there already. Nobody hears that all is well, or gets an empty one, while a checkpoint
    is still at its older place."""
    if older := _hidden(name):
        raise CheckpointMovedError(name, older)
    return name


def _target(name: str) -> bytes:
    """The place that `branch`, `promote_branch` or `merge_branch` writes. Something new there hides what is at the older place."""
    if older := _hidden(name):
        _say_once(f"older {name}", f"v0.8.1 and older had {_shown(name, 200)} at {_shown(older, 200)}, and something is still there. Look whose rows they are.")
    return name.encode("utf-8")


def _c_str(name: str) -> bytes:
    return _name(name).encode("utf-8")


def _c_opt_str(name: str | None) -> bytes | None:
    return None if name is None or name == "" else _c_str(name)  # here, an empty name has always meant that none is given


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


def database_uri(
    prefix: str,
    *,
    read_only: bool = False,
    **options: Any,
) -> str:
    """Build a SQLite URI (`file:<prefix>?vfs=litebucket&...`) for ``sqlite3.connect(..., uri=True)``."""
    name = _name(prefix, address=True)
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
    _refuse_the_variables_database(name, dict(params), prefix)
    return f"file:{name}?{urlencode(params)}"


def parse_database_url(url: str | None) -> str | None:
    """Convert ``litebucket://<prefix>[?k=v]`` to a SQLite URI, or return ``None`` if not LiteBucket."""
    if not url:
        return None
    trimmed = url.lstrip()
    if not trimmed.startswith("litebucket://"):
        return None
    rest = trimmed[len("litebucket://") :]
    if "?" in rest:
        raw_prefix, raw_query = rest.split("?", 1)
        raw_query = raw_query.rstrip().split("#", 1)[0]
    else:
        raw_prefix, raw_query = rest, ""
    name = _name(raw_prefix, address=True, value=url)
    params: list[tuple[str, str]] = [("vfs", VFS_NAME)]
    if raw_query:
        # A native overlay URL contains a literal absolute path, not form data.
        if "overlay=" in raw_query:
            raw_query = raw_query.replace("+", "%2B")
        for k, v in parse_qsl(raw_query, keep_blank_values=True):
            if k == "prefix" and not _is_our_variable(url):
                line = "litebucket://" + _shown(v.replace(" ", "+")).strip("'\"")  # the library leaves a + as it is
                raise ValueError(f"Invalid LiteBucket address: the name of the database can't stand behind the ?. Write {line}, and the other options behind a ?")
            if k != "vfs":
                params.append((k, v))
    _refuse_the_variables_database(name, dict(params), url)
    return f"file:{name}?{urlencode(params)}"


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
    if "bucket=" not in uri:  # another one can't be asked
        _there(uri[len("file:") :].partition("?")[0])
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


def write_owner_addr_or_probe(prefix: str | None) -> str | None:
    if not prefix:
        return None
    s = _read_c_buf(
        lambda ptr, cap: _lib().litebucket_write_owner_addr_or_probe(_c_str(prefix), ptr, cap)
    )
    return s or None


def invalidate_cached_owner(prefix: str) -> None:
    if prefix:
        _lib().litebucket_invalidate_cached_owner(_c_str(prefix))


def notify_remote_commit(prefix: str, min_txid: int) -> bool:
    if prefix == "":
        return False
    rc = int(_lib().litebucket_notify_remote_commit(_c_str(prefix), int(min_txid)))
    if rc < 0:
        raise ValueError("invalid arguments to notify_remote_commit")
    return rc == 1


def prefix_exists(prefix: str) -> bool:
    if prefix == "":
        return False
    name = _name(prefix)
    found = _exists(name)
    if not found:
        _target(name)  # it only says so
    return found


def shred_prefix(prefix: str, *, with_databases_below: bool = False) -> dict[str, Any]:
    """Delete the database at ``prefix`` from the bucket, and its branches below that name.

    If other databases lie below it, nothing is deleted, and the error names them. With
    ``with_databases_below``, they go as well.

    Close it in every process first: an app that still has it open can write all of the old rows into the
    bucket again, without a message. Old versions that the bucket keeps, and copies, stay.
    """
    prefix = _there(_name(prefix, deletes=True))
    raw = _run_json_op(
        lambda ptr, cap: _lib().litebucket_shred(prefix.encode("utf-8"), 1 if with_databases_below else 0, ptr, cap)
    )
    report = json.loads(raw)
    if not report.pop("ok"):
        more = f". To delete them as well: litebucket.shred_prefix({prefix!r}, with_databases_below=True)"
        raise RuntimeError(report["error"] + (more if "databases_below" in report else ""))
    if report["deleted_objects"] == 0 and prefix != prefix.strip():
        raise ValueError(f"Nothing was deleted: there is nothing under {_shown(prefix)}. The name begins or ends with a space")
    older = _older_place(prefix)
    if older and _exists(older):
        raise CheckpointMovedError(prefix, older, report["deleted_objects"])
    return report


def branch(
    from_prefix: str,
    to_prefix: str,
    *,
    copy: bool = False,
    force: bool = False,
    ttl_seconds: int | None = None,
) -> dict[str, Any]:
    ttl_u64 = max(0, int(ttl_seconds)) if ttl_seconds is not None else 0
    source, to = _name(from_prefix), _name(to_prefix, target=True)
    source, target = _there(source).encode("utf-8"), _target(to)
    raw = _run_json_op(
        lambda ptr, cap: _lib().litebucket_branch_with_ttl(
            source,
            target,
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
    if parent_prefix == "":
        raise ValueError("Invalid LiteBucket prefix '': it's empty. For the whole bucket, leave it out or pass None")
    parent = None if parent_prefix is None else _there(_name(parent_prefix, spaces=False, trust=False)).encode("utf-8")
    raw = _run_json_op(
        lambda ptr, cap: _lib().litebucket_gc_branches(
            parent,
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
    names = [_name(base_prefix), _name(branch_prefix)]
    base, other = (_there(name).encode("utf-8") for name in names)
    raw = _run_json_op(
        lambda ptr, cap: _lib().litebucket_diff_prefixes_rows(
            base,
            other,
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
        "branch_prefix": _name(branch_prefix),
        "target_prefix": _name(target_prefix, target=True),
        "on_conflict": on_conflict,
        "granularity": granularity,
        "dry_run": bool(dry_run),
    }
    _there(payload["branch_prefix"])
    _target(payload["target_prefix"])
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
        source = os.fspath(source)
        if str(source).startswith("litebucket://"):  # otherwise it's a local file
            source = "litebucket://" + _there(_name(str(source)[len("litebucket://") :], value=str(source)))
        session._op("create", source=source, at=at, txid=txid)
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

    def close_changeset(self, changeset_id: str) -> dict[str, Any]:
        """For one that isn't meant to go live any more. Raises if it's live, or could be."""
        return local_op({"op": "changeset_close", "db_path": self.db_path, "id": changeset_id})

    def apply_changeset(
        self,
        changeset_id: str,
        *,
        granularity: str = "column",
        on_conflict: str = "fail",
        conflict_overrides: Mapping[str, str] | None = None,
        validate_sql: list[str] | tuple[str, ...] | None = None,
        dry_run: bool = False,
        no_copy: bool = False,
    ) -> dict[str, Any]:
        """``no_copy`` leaves out the copy of the whole database after the change. ``new_target_rev_id`` is ``None`` then."""
        payload: dict[str, Any] = {
            "op": "changeset_apply",
            "db_path": self.db_path,
            "id": changeset_id,
            "granularity": granularity,
            "on_conflict": on_conflict,
            "dry_run": bool(dry_run),
            "no_copy": bool(no_copy),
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
        conflict_overrides: Mapping[str, str] | None = None,
        validate_sql: list[str] | tuple[str, ...] | None = None,
        dry_run: bool = False,
        again: bool = False,
    ) -> dict[str, Any]:
        """Take a change back. If that was done before (``reverted_before_at_ms``) and somebody has set rows to the change again since, nothing is
        written, and ``mode`` is ``set_again``. ``again=True`` takes those back as well."""
        payload: dict[str, Any] = {
            "op": "revert_revisions",
            "again": bool(again),
            "db_path": self.db_path,
            "from_rev_id": from_rev_id,
            "to_rev_id": to_rev_id,
            "target": target,
            "granularity": granularity,
            "on_conflict": on_conflict,
            "dry_run": bool(dry_run),
        }
        if conflict_overrides:
            payload["conflict_overrides"] = dict(conflict_overrides)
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
    source, to = _name(branch_prefix), _name(target_prefix, target=True)
    source, target = _there(source).encode("utf-8"), _target(to)
    raw = _run_json_op(
        lambda ptr, cap: _lib().litebucket_promote_branch(
            source,
            target,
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
    name = _there(_name(prefix, trust=False)).encode("utf-8")
    raw = _run_json_op(
        lambda ptr, cap: _lib().litebucket_set_branch_ttl(
            name,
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


_SAID: set[str] = set()


def _say_once(kind: str, line: str) -> None:
    """A line on stderr, once for each kind. It never raises, and never fills a disk."""
    if kind not in _SAID and len(_SAID) < 1000:
        _SAID.add(kind)
        with contextlib.suppress(Exception):
            print(f"LiteBucket: {line}", file=sys.stderr, flush=True)


def _say_if_another_databases_files_are_there(name: str, ours: str | None) -> None:
    """A backup goes on, but not without a word."""
    if ours:
        _say_once(f"backup {name}", f"{name}: LiteBucket keeps files of another database under {ours}. Give this backup another name.")


def start_replicator(config: Mapping[str, Any]) -> ReplicatorHandle:
    """Start a Gear 1 WAL replicator pool. It runs in a process of its own, which ends with this one."""
    config = dict(config)
    if config.get("prefix_root") and config.get("tenants_dir"):  # no customer chooses it: it stays as it is
        root = str(config["prefix_root"])
        if {".", ".."}.intersection(root.split("/")):  # the library has always refused it, but the other databases go on
            _say_once(
                f"backup {root}",
                f"no customer in tenants_dir is backed up, because prefix_root {_shown(root, 200)} has a part that is `.` or `..`. Write it without that.",
            )
        else:
            _say_if_another_databases_files_are_there(root, _our_folder(_same(f"{root}/x")))
    if config.get("dbs"):
        config["dbs"] = [{**db, "prefix": _name(db.get("prefix"))} for db in config["dbs"]]
    for db in config.get("dbs") or []:
        _say_if_another_databases_files_are_there(db["prefix"], _our_folder(_same(db["prefix"])))
    cfg_json = json.dumps(config).encode("utf-8")
    err_buf = ctypes.create_string_buffer(4096)
    hid = int(_lib().litebucket_replicate_start(cfg_json, ctypes.byref(err_buf), 4096))
    if hid <= 0:
        msg = err_buf.value.decode("utf-8", errors="replace").strip()
        raise RuntimeError(msg or "failed to start LiteBucket WAL replicator")
    return ReplicatorHandle(hid)


__all__ = [
    "VFS_NAME",
    "BranchRepository",
    "CheckpointMovedError",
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
