"""Framework adapters & AI Agent 1-PUT CoW Checkpointer for LiteBucket Python.

Zero extra third-party dependencies — works cleanly with SQLAlchemy, Django, FastAPI,
LangGraph, OpenAI Agents, CrewAI, or plain stdlib `sqlite3`.
"""

from __future__ import annotations

import contextlib
import contextvars
import hashlib
import json
import re
import sqlite3
import time
import uuid
from typing import Any, Callable, Iterator, Mapping

from . import (
    LocalBranchRepo,
    _is_our_variable,
    _name,
    _say_once,
    _text,
    _utf8,
    branch,
    connect,
    database_uri,
    diff_prefixes,
    gc_branches,
    load,
    merge_branch,
    promote_branch,
    set_branch_ttl,
    shred_prefix,
)


def sqlalchemy_creator(
    prefix_or_url: str,
    *,
    check_same_thread: bool = False,
    **options: Any,
) -> Callable[[], sqlite3.Connection]:
    """Return a zero-dependency ``creator`` callable for SQLAlchemy::

        from sqlalchemy import create_engine
        from litebucket.adapters import sqlalchemy_creator

        engine = create_engine("sqlite://", creator=sqlalchemy_creator("myapp/primary", sync="strict"))
    """
    load()
    _is_our_variable(prefix_or_url)  # the app may take the variable away before the first connection

    def _create() -> sqlite3.Connection:
        return connect(prefix_or_url, check_same_thread=check_same_thread, **options)

    return _create


def django_database_config(
    prefix: str,
    *,
    read_only: bool = False,
    **options: Any,
) -> dict[str, Any]:
    """Return a ready-to-drop Django ``DATABASES['default']`` dict backed by LiteBucket Cloud VFS."""
    load()
    return {
        "ENGINE": "django.db.backends.sqlite3",
        "NAME": database_uri(prefix, read_only=read_only, **options),
        "OPTIONS": {"uri": True},
    }


def _place_of(given: str) -> str:
    """An id that fits is the name of its place. Every other one gets its name from v0.8.1 and older, and a hash behind it. It's the same in
    Node, and has to stay so."""
    if given is None:
        raise ValueError("Invalid LiteBucket name None: a checkpoint needs an id")
    given = _text(given, False)
    if given == "":
        return uuid.uuid4().hex[:8]
    if given != given.strip():
        _say_once("id with a space", "an id begins or ends with a space or a line break. That's a part of the id now.")
    if re.search(r"\.id-[0-9a-f]{32}\Z", given):
        _say_once("id like a place", "an id looks like the last part of a checkpoint's name, and is taken as a new id. For that checkpoint, give the whole name to open_branch.")
    name = re.sub(r"[^a-zA-Z0-9_-]", "-", given)
    return name if name == given and len(name) <= 48 else f"{name.strip('-')[:48]}.id-{hashlib.sha256(_utf8(given)).hexdigest()[:32]}"


def _delete_the_branch(prefix: str) -> None:
    """After a promotion or a merge. The rows are saved by then, so nothing may raise any more, but a branch that stays isn't silent."""
    try:
        shred_prefix(prefix)
    except Exception as error:
        kind = getattr(error, "kind", None) or type(error).__name__
        _say_once(f"left {kind}", f"a branch is still there after it was promoted or merged: {error}. Each reason is only said once.")


class AgentCheckpointStore:
    """1-PUT virtual Copy-on-Write SQLite checkpointer & sandbox manager for AI agent runs.

    Designed for LangGraph, OpenAI Agents, CrewAI, and custom tool-calling agents:
    - Each checkpoint or speculative tool sandbox forks the full SQLite state in **1 S3 PUT**
      (zero chunk copies, even on multi-GB databases).
    - Failed speculative tool calls are automatically shredded on exception while leaving the
      parent database untouched.
    - Abandoned sandboxes carry an explicit wall-clock TTL (`ttl_seconds`) and are cleaned up via
      :meth:`reap_expired` (`gc_branches`).
    """

    def __init__(
        self,
        base_prefix: str,
        *,
        default_ttl_seconds: int = 3600,
        open_options: dict[str, Any] | None = None,
    ) -> None:
        # Only the places below it are put into an address. The base itself can be `backups/app.db`, whatever the variables say.
        self.base_prefix = _name(base_prefix, address=True, base=True)
        self.default_ttl_seconds = int(default_ttl_seconds)
        self.open_options: dict[str, Any] = {
            "sync": "strict",
            "disk_cache_mb": 0,
            **(open_options or {}),
        }

    def checkpoint_prefix(self, step_id: str) -> str:
        return f"{self.base_prefix}/checkpoints/{_place_of(step_id)}"

    def sandbox_prefix(self, run_id: str | None = None) -> str:
        return f"{self.base_prefix}/sandboxes/{_place_of(run_id or '')}"

    def save_checkpoint(
        self,
        step_id: str,
        *,
        from_prefix: str | None = None,
        ttl_seconds: int | None = None,
        force: bool = True,
    ) -> dict[str, Any]:
        """Snapshot the current database state as a 1-PUT CoW branch checkpoint."""
        src = from_prefix or self.base_prefix
        dst = self.checkpoint_prefix(step_id)
        ttl = self.default_ttl_seconds if ttl_seconds is None else ttl_seconds
        rep = branch(src, dst, copy=False, force=force, ttl_seconds=ttl)
        return {"prefix": dst, "report": rep}

    def open_branch(
        self,
        branch_prefix: str,
        *,
        read_only: bool = False,
        **extra_options: Any,
    ) -> sqlite3.Connection:
        opts = {**self.open_options, **extra_options}
        return connect(branch_prefix, read_only=read_only, **opts)

    @contextlib.contextmanager
    def branch_sandbox(
        self,
        run_id: str | None = None,
        *,
        from_prefix: str | None = None,
        ttl_seconds: int | None = None,
        keep_on_success: bool = False,
    ) -> Iterator[tuple[sqlite3.Connection, str]]:
        """Context manager executing speculative agent tool calls on a 1-PUT CoW branch.

        Yields ``(sqlite3.Connection, branch_prefix)``. Automatically shreds the branch on
        any raised exception (or on exit when ``keep_on_success=False``).
        """
        src = from_prefix or self.base_prefix
        dst = self.sandbox_prefix(run_id)
        ttl = self.default_ttl_seconds if ttl_seconds is None else ttl_seconds
        branch(src, dst, copy=False, force=True, ttl_seconds=ttl)
        conn = self.open_branch(dst)
        failed = False
        try:
            yield conn, dst
        except BaseException:
            failed = True
            raise
        finally:
            try:
                conn.close()
            except Exception:
                pass
            if failed or not keep_on_success:
                try:
                    shred_prefix(dst)
                except Exception:
                    pass

    def reap_expired(self, *, dry_run: bool = False) -> dict[str, Any]:
        """Reap expired checkpoints & sandboxes under ``base_prefix``."""
        return gc_branches(self.base_prefix, dry_run=dry_run)

    def diff(
        self,
        branch_prefix: str,
        *,
        include_tables: bool = True,
        include_rows: bool = False,
        max_rows_per_table: int = 200,
    ) -> dict[str, Any]:
        """Compare ``base_prefix`` against ``branch_prefix`` directly in S3/R2."""
        return diff_prefixes(
            self.base_prefix,
            branch_prefix,
            include_tables=include_tables,
            include_rows=include_rows,
            max_rows_per_table=max_rows_per_table,
        )

    def promote(
        self,
        branch_prefix: str,
        *,
        expect_parent_txid: int | None = None,
        force: bool = False,
        shred_after: bool = True,
    ) -> dict[str, Any]:
        """Atomically CAS-promote a sandbox/checkpoint branch back onto ``base_prefix``."""
        rep = promote_branch(
            branch_prefix,
            self.base_prefix,
            expect_target_txid=expect_parent_txid,
            force=force,
        )
        if shred_after:
            _delete_the_branch(branch_prefix)
        return rep

    def merge(
        self,
        branch_prefix: str,
        *,
        base_txid: int | None = None,
        expect_branch_txid: int | None = None,
        on_conflict: str = "fail",
        granularity: str = "column",
        conflict_overrides: Mapping[str, str] | None = None,
        validate_sql: list[str] | tuple[str, ...] | None = None,
        dry_run: bool = False,
        shred_after: bool = False,
    ) -> dict[str, Any]:
        """Logical SQL 3-way merge of a diverged sandbox/checkpoint branch onto ``base_prefix``."""
        rep = merge_branch(
            branch_prefix,
            self.base_prefix,
            base_txid=base_txid,
            expect_branch_txid=expect_branch_txid,
            on_conflict=on_conflict,
            granularity=granularity,
            conflict_overrides=conflict_overrides,
            validate_sql=validate_sql,
            dry_run=dry_run,
        )
        if shred_after and rep.get("applied") and not dry_run:
            _delete_the_branch(branch_prefix)
        return rep

    def set_ttl(self, branch_prefix: str, ttl_seconds: int | None = None) -> dict[str, Any]:
        """Extend or clear (`ttl_seconds=None`) a branch's TTL via 1-PUT CAS."""
        return set_branch_ttl(branch_prefix, ttl_seconds)


_CURRENT_BRANCH: contextvars.ContextVar[str] = contextvars.ContextVar(
    "litebucket_current_branch", default="main"
)


def current_branch() -> str:
    """Return the active branch name in the current thread/asyncio task (defaults to ``'main'``)."""
    return _CURRENT_BRANCH.get()


@contextlib.contextmanager
def branch_context(branch_name: str) -> Iterator[str]:
    """Context manager scoping all nested ``current_branch()`` / ``open_scoped_database()`` calls
    to ``branch_name`` via Python ``contextvars`` (safe across async tasks and threads)."""
    clean = (branch_name or "main").strip() or "main"
    token = _CURRENT_BRANCH.set(clean)
    try:
        yield clean
    finally:
        _CURRENT_BRANCH.reset(token)


def open_scoped_database(
    repo_or_db_path: LocalBranchRepo | str, **sqlite_kwargs: Any
) -> sqlite3.Connection:
    """Open a native ``sqlite3.Connection`` for whichever branch is active in ``branch_context``."""
    repo = (
        repo_or_db_path
        if isinstance(repo_or_db_path, LocalBranchRepo)
        else LocalBranchRepo(repo_or_db_path)
    )
    return repo.connect(current_branch(), **sqlite_kwargs)


def defer_side_effect(
    conn: sqlite3.Connection, kind: str, payload: Mapping[str, Any] | str = ""
) -> str:
    """Record a deferred external side effect (email, webhook, payment) inside ``_litebucket_outbox``
    so speculative branches never execute real-world actions until merged to ``main``."""
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS _litebucket_outbox (
            id TEXT PRIMARY KEY,
            kind TEXT NOT NULL,
            payload_json TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'pending',
            created_at_ms INTEGER NOT NULL
        )
        """
    )
    fx_id = f"fx-{uuid.uuid4().hex[:12]}"
    payload_json = payload if isinstance(payload, str) else json.dumps(dict(payload))
    conn.execute(
        "INSERT INTO _litebucket_outbox (id, kind, payload_json, status, created_at_ms) VALUES (?, ?, ?, 'pending', ?)",
        (fx_id, str(kind), payload_json, int(time.time() * 1000)),
    )
    return fx_id
