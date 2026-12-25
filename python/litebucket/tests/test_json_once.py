"""Operations that answer in JSON run exactly once, also when the answer is over 4 KB.

An answer that didn't fit the first 4 KB buffer used to be thrown away, and the operation ran again.
"""

import ctypes
import json
import os
import shutil
import sqlite3
import sys
import tempfile
import threading
import unittest
import uuid
from collections import Counter
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))

import litebucket
from test_litebucket import MockS3Process

ROWS = 200
LONG = "x" * 5000


def conflicting_repo(tmp: str) -> litebucket.LocalBranchRepo:
    """A repo whose branch ``b`` and ``main`` changed the same rows."""
    path = os.path.join(tmp, "app.db")
    db = sqlite3.connect(path)
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
    db.executemany("INSERT INTO t VALUES (?, 'base')", ((i,) for i in range(ROWS)))
    db.commit()
    db.close()
    repo, _ = litebucket.LocalBranchRepo.init(path)
    repo.branch("b")
    for branch in ("b", "main"):
        update(repo, branch, "from " + branch)
    return repo


def update(repo: litebucket.LocalBranchRepo, branch: str, value: str) -> None:
    db = repo.connect(branch)
    db.execute("UPDATE t SET v = ?", (value,))
    db.commit()
    db.close()


class JsonOnceTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.mkdtemp(prefix="lb-once-")
        self.addCleanup(shutil.rmtree, self.tmp, ignore_errors=True)
        litebucket.load()

    def runs_once(self, repo, action, op):
        """Run ``op``, check that its answer was a long one, and count its rows in the audit log."""
        before = Counter(e["action"] for e in repo.audit_log(limit=10_000))
        answer = op()
        after = Counter(e["action"] for e in repo.audit_log(limit=10_000))
        self.assertGreater(len(json.dumps(answer)), 4096, action)
        self.assertEqual(after[action] - before[action], 1, f"{action} ran {after[action] - before[action]} times")
        return answer

    def test_every_changing_local_operation(self) -> None:
        repo = conflicting_repo(self.tmp)
        self.runs_once(repo, "checkpoint", lambda: repo.checkpoint(label=LONG))

        merged = self.runs_once(repo, "merge", lambda: repo.merge("b", on_conflict="theirs"))
        self.assertEqual((merged["mode"], len(merged["conflicts"])), ("three_way", ROWS))

        update(repo, "b", "again")
        update(repo, "main", "again on main")
        pr = self.runs_once(repo, "create_pr", lambda: repo.create_pr("b", title=LONG))
        self.assertEqual(len(repo.list_prs()), 1)
        merged = self.runs_once(repo, "merge_pr", lambda: repo.merge_pr(pr["id"], on_conflict="theirs"))
        self.assertEqual(len(merged["conflicts"]), ROWS)

        repo.branch("c")
        db = repo.connect("c")
        for i in range(120):
            db.execute(f"CREATE TABLE created_table_with_a_long_name_{i:03} (id INTEGER PRIMARY KEY)")
        db.close()
        change = self.runs_once(repo, "create_changeset", lambda: repo.create_changeset("c"))
        applied = self.runs_once(repo, "merge", lambda: repo.apply_changeset(change["id"]))
        self.assertEqual((applied["applied"], len(applied["tables_created"])), (True, 120))

        old = repo.checkpoint(label="old")
        update(repo, "main", "unwanted")
        new = repo.checkpoint(label="new")
        update(repo, "main", "even later")
        reverted = self.runs_once(
            repo, "revert", lambda: repo.revert_revisions(old["rev_id"], new["rev_id"], on_conflict="theirs")
        )
        self.assertEqual(len(reverted["conflicts"]), ROWS)

    def test_recover_selective(self) -> None:
        path = os.path.join(self.tmp, "app.db")
        tables = [f"recovered_table_with_a_long_name_{i:03}" for i in range(120)]
        db = sqlite3.connect(path)
        for t in tables:
            db.execute(f"CREATE TABLE {t} (id INTEGER PRIMARY KEY)")
            db.execute(f"INSERT INTO {t} VALUES (1)")
        db.commit()
        repo, _ = litebucket.LocalBranchRepo.init(path)
        rev = repo.checkpoint()
        for t in tables:
            db.execute(f"DELETE FROM {t}")
        db.commit()
        db.close()

        report = self.runs_once(
            repo, "recover_selective", lambda: repo.recover_selective(from_rev_id=rev["rev_id"], tables=tables)
        )
        self.assertEqual(report["rows_recovered"], len(tables))

    def test_gc_branches_reports_what_it_reaped(self) -> None:
        repo = conflicting_repo(self.tmp)
        names = [f"expired-{i:02}-" + "x" * 80 for i in range(50)]
        for name in names:
            repo.branch(name, ttl_seconds=1)
        report = repo.gc_branches(now_ms=2**45)
        self.assertEqual(sorted(report["reaped_branches"]), names)

    def test_long_error(self) -> None:
        repo = conflicting_repo(self.tmp)
        bad = f"SELECT '{LONG}' FROM missing_table"
        with self.assertRaisesRegex(RuntimeError, "missing_table"):
            repo.merge("b", on_conflict="theirs", validate_sql=[bad])

    def test_threads_get_their_own_answers(self) -> None:
        # One repo each: opening a repo sweeps temporary files, also those of a checkpoint in progress.
        repos = [conflicting_repo(tempfile.mkdtemp(dir=self.tmp)) for _ in range(8)]
        answers = {}

        def checkpoint(i: int) -> None:
            answers[i] = repos[i].checkpoint(label=f"{i}:{LONG}")["label"]

        threads = [threading.Thread(target=checkpoint, args=(i,)) for i in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(answers, {i: f"{i}:{LONG}" for i in range(8)})
        for i, repo in enumerate(repos):
            self.assertEqual([r["label"] for r in repo.log() if LONG in (r["label"] or "")], [f"{i}:{LONG}"])

    def test_answers_nobody_collects_are_dropped_oldest_first(self) -> None:
        lib = litebucket._lib()

        def abandon() -> ctypes.Array:
            ticket = ctypes.create_string_buffer(32)
            self.assertLess(lib.litebucket_local_op(b'{"op": "no such op", "db_path": "x"}', ticket, 32), -32)
            return ticket

        def collected(ticket: ctypes.Array) -> bool:
            return lib.litebucket_take_result(ticket, ctypes.create_string_buffer(4096), 4096) > 0

        tickets = [abandon() for _ in range(300)]
        self.assertEqual([collected(t) for t in tickets], [False] * 44 + [True] * 256)

    # --- other versions -------------------------------------------------------------------------

    def test_binding_from_before_take_result(self) -> None:
        """Older bindings make the same call again with a bigger buffer. They get the first answer."""
        repo = conflicting_repo(self.tmp)
        with mock.patch.object(litebucket, "_run_json_op", litebucket._read_c_buf):
            merged = self.runs_once(repo, "merge", lambda: repo.merge("b", on_conflict="theirs"))
            self.assertEqual((merged["mode"], len(merged["conflicts"])), ("three_way", ROWS))
            # The same request once more is a new call, not a retry of the last one.
            self.assertEqual(repo.merge("b", on_conflict="theirs")["mode"], "noop")

    def test_library_from_before_take_result(self) -> None:
        repo = conflicting_repo(self.tmp)

        class OldLibrary:
            def __getattr__(self, name):
                if name == "litebucket_take_result":
                    raise AttributeError(name)
                return getattr(real, name)

        real = litebucket._lib()
        with mock.patch.object(litebucket, "_LIB", OldLibrary()):
            merged = self.runs_once(repo, "merge", lambda: repo.merge("b", on_conflict="theirs"))
        self.assertEqual((merged["mode"], len(merged["conflicts"])), ("three_way", ROWS))


class CloudJsonOnceTest(unittest.TestCase):
    """The operations on S3 prefixes. Running one again would fail or report something else."""

    @classmethod
    def setUpClass(cls) -> None:
        cls.mock_s3 = MockS3Process()
        cls.addClassCleanup(cls.mock_s3.close)
        os.environ.update(
            LITEBUCKET_BUCKET="py-once",
            AWS_ACCESS_KEY_ID="testkey",
            AWS_SECRET_ACCESS_KEY="testsecret",
            AWS_REGION="us-east-1",
            AWS_ENDPOINT_URL=cls.mock_s3.endpoint,
            AWS_USE_PATH_STYLE_ENDPOINT="true",
        )
        litebucket.load()

    def setUp(self) -> None:
        self.main = f"once/{uuid.uuid4().hex}/main"
        self.write(self.main, "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
        self.write(self.main, f"INSERT INTO t SELECT value, 'base' FROM generate(0, {ROWS})")
        self.write(self.main, "PRAGMA litebucket_compact")  # a branch keeps its fork point only then

    def write(self, prefix: str, sql: str) -> None:
        db = litebucket.open_database(prefix, sync="strict", disk_cache_mb=0)
        numbers = "(WITH RECURSIVE n(value) AS (SELECT 0 UNION ALL SELECT value + 1 FROM n WHERE value < {} - 1) SELECT value FROM n)"
        db.execute(sql.replace(f"generate(0, {ROWS})", numbers.format(ROWS)))
        db.commit()
        db.close()

    def test_merge(self) -> None:
        branch = self.main.replace("main", "branch")
        litebucket.branch(self.main, branch)
        self.write(branch, "UPDATE t SET v = 'from branch'")
        self.write(self.main, "UPDATE t SET v = 'from main'")
        report = litebucket.merge_branch(branch, self.main, on_conflict="theirs")
        self.assertGreater(len(json.dumps(report)), 4096)
        self.assertEqual(len(report["conflicts"]), ROWS)

    def test_gc_branches(self) -> None:
        branches = [self.main.replace("main", f"expired-branch-with-a-long-name-{i:02}") for i in range(60)]
        for b in branches:
            litebucket.branch(self.main, b, ttl_seconds=1)
        threading.Event().wait(1.5)
        report = litebucket.gc_branches(self.main)
        self.assertGreater(len(json.dumps(report)), 4096)
        text = json.dumps(report)
        self.assertEqual([b for b in branches if b not in text], [])

    def test_a_buffer_too_small_for_any_answer(self) -> None:
        """branch, promote and ttl have short answers, so call them the way C would, with 32 bytes."""
        lib = litebucket._lib()
        branch = self.main.replace("main", "small").encode()
        main = self.main.encode()

        def collect(call):
            ticket = ctypes.create_string_buffer(32)
            needed = -call(ticket, 32)
            self.assertGreater(needed, 32)
            out = ctypes.create_string_buffer(needed)
            self.assertEqual(lib.litebucket_take_result(ticket, out, needed), needed - 1)
            self.assertEqual(lib.litebucket_take_result(ticket, out, needed), -1, "collected twice")
            return json.loads(out.value)

        # A second run would answer "already exists" and "target moved".
        made = collect(lambda buf, cap: lib.litebucket_branch_with_ttl(main, branch, 0, 0, 3600, buf, cap))
        self.assertTrue(made["ok"], made)
        self.assertTrue(collect(lambda buf, cap: lib.litebucket_set_branch_ttl(branch, 0, buf, cap))["ok"])
        self.write(branch.decode(), "UPDATE t SET v = 'promoted'")
        done = collect(lambda buf, cap: lib.litebucket_promote_branch(branch, main, made["source_txid"], 0, buf, cap))
        self.assertTrue(done["ok"], done)


if __name__ == "__main__":
    unittest.main()
