"""What a forked child may and may not do with a LiteBucket its parent has used.

This is what a Puma cluster with ``preload_app!``, ``gunicorn --preload`` and ``multiprocessing``
do to the library.
"""

import ctypes
import json
import multiprocessing
import os
import select
import signal
import sqlite3
import sys
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.parse
import urllib.request
import uuid
import warnings
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from test_litebucket import MockS3Process

import litebucket

BUCKET = "py-fork-bucket"
LEASED = {"write_lease": 1, "write_lease_ttl_ms": 2000, "refresh_ms": 50}
# No uploads in the background: commits stay staged until someone flushes.
STAGED = dict(LEASED, flush_ms=0)


class Child:
    """A forked child that runs ``work``."""

    def __init__(self, work):
        self.pipe, w = os.pipe()
        self.pid = os.fork()
        if self.pid == 0:
            os.close(self.pipe)
            try:
                out = {"result": work()}
            except BaseException as e:
                out = {"error": f"{type(e).__name__}: {e} ({litebucket.last_error()})"}
            os.write(w, json.dumps(out).encode())
            os._exit(0)
        os.close(w)

    def result(self, timeout=15):
        """What ``work`` returned. A child that hangs is killed, and fails the test."""
        ready, _, _ = select.select([self.pipe], [], [], timeout)
        if not ready:
            os.kill(self.pid, signal.SIGKILL)
        raw = os.read(self.pipe, 65536)
        os.close(self.pipe)
        _, status = os.waitpid(self.pid, 0)
        if not ready:
            raise AssertionError(f"the forked child was still blocked after {timeout} s")
        if os.WIFSIGNALED(status):
            raise AssertionError(f"the forked child died of signal {os.WTERMSIG(status)}")
        out = json.loads(raw)
        if "error" in out:
            raise AssertionError(f"the forked child raised {out['error']}")
        return out["result"]


def in_child(work, timeout=15):
    return Child(work).result(timeout)


class TestFork(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        # Python 3.12 warns about any fork with threads around, which is the point here.
        warnings.filterwarnings("ignore", message=".*multi-threaded.*fork", category=DeprecationWarning)
        cls.mock_s3 = MockS3Process()
        os.environ.update(
            LITEBUCKET_BUCKET=BUCKET,
            AWS_ACCESS_KEY_ID="testkey",
            AWS_SECRET_ACCESS_KEY="testsecret",
            AWS_REGION="us-east-1",
            AWS_ENDPOINT_URL=cls.mock_s3.endpoint,
            AWS_USE_PATH_STYLE_ENDPOINT="true",
        )
        litebucket.load()

    @classmethod
    def tearDownClass(cls):
        cls.mock_s3.close()

    def s3_get(self, path):
        with urllib.request.urlopen(f"{self.mock_s3.endpoint}/{BUCKET}{path}", timeout=5) as resp:
            return resp.read()

    def commits(self, prefix):
        """Keys of the uploaded transactions."""
        q = urllib.parse.urlencode({"list-type": "2", "prefix": f"{prefix}/ltx/"})
        return self.s3_get(f"?{q}").decode().split("<Key>")[1:]

    def lease(self, prefix):
        try:
            return json.loads(self.s3_get(f"/{prefix}/write_lock.json"))
        except urllib.error.HTTPError:
            return None

    def create(self, name, **options):
        """A database with an empty table, and a connection that has used it."""
        prefix = f"fork/{name}-{uuid.uuid4().hex[:8]}"
        c = litebucket.open_database(prefix, **options)
        c.execute("PRAGMA busy_timeout=8000")
        c.execute("CREATE TABLE t(who TEXT)")
        c.commit()
        litebucket.flush_staged(prefix)
        return prefix, c

    def write(self, prefix, who, **options):
        c = litebucket.open_database(prefix, **options)
        c.execute("PRAGMA busy_timeout=8000")
        c.execute("INSERT INTO t VALUES (?)", (who,))
        c.commit()
        rows = self.rows(c)
        c.close()
        return rows

    @staticmethod
    def rows(c):
        return [who for (who,) in c.execute("SELECT who FROM t ORDER BY rowid")]

    def test_a_child_can_use_a_database_its_parent_used(self):
        for sync, options in (("strict", {}), ("batched", LEASED)):
            with self.subTest(sync=sync):
                prefix, c = self.create("reuse", sync=sync, **options)
                c.close()
                started = time.monotonic()
                self.assertEqual(
                    in_child(lambda: self.write(prefix, "child", sync=sync, **options)), ["child"]
                )
                self.assertLess(time.monotonic() - started, 5)
                # A child of the child: Puma's fork_worker.
                grandchild = lambda: self.write(prefix, "grandchild", sync=sync, **options)
                self.assertEqual(in_child(lambda: in_child(grandchild)), ["child", "grandchild"])
                self.assertEqual(
                    self.write(prefix, "parent", sync=sync, **options),
                    ["child", "grandchild", "parent"],
                )

    def test_staged_commits_and_the_lease_stay_with_the_parent(self):
        options = dict(STAGED, sync="batched")
        prefix, c = self.create("staged", **options)
        for i in range(3):
            c.execute("INSERT INTO t VALUES (?)", (f"staged {i}",))
            c.commit()
        uploaded, lease = self.commits(prefix), self.lease(prefix)
        self.assertTrue(lease["owner"])

        def child():
            litebucket.flush_staged()
            litebucket.flush_staged(prefix)
            seen = litebucket.effective_txid(prefix)
            # The C exit handlers, which os._exit skips. One of them flushes all open databases.
            pid = os.fork()
            if pid == 0:
                ctypes.CDLL(None).exit(0)
            return [seen, os.waitpid(pid, 0)[1]]

        self.assertEqual(in_child(child), [0, 0], "the child has no open database")
        self.assertEqual(self.commits(prefix), uploaded, "the child uploaded commits of its parent")
        after = self.lease(prefix)
        self.assertEqual((after["owner"], after["epoch"]), (lease["owner"], lease["epoch"]))

        litebucket.flush_staged(prefix)
        self.assertEqual(len(self.commits(prefix)), len(uploaded) + 1, "one upload for all three")
        c.close()
        reader = litebucket.open_database(prefix, sync="strict")
        self.assertEqual(self.rows(reader), ["staged 0", "staged 1", "staged 2"])
        reader.close()

    def test_parent_and_child_take_turns_as_two_writers(self):
        options = dict(LEASED, sync="batched", flush_ms=20)
        prefix, c = self.create("turns", **options)
        c.execute("INSERT INTO t VALUES ('parent, staged at the fork')")
        c.commit()
        parent = self.lease(prefix)["owner"]

        def child():
            mine = litebucket.open_database(prefix, **options)
            mine.execute("PRAGMA busy_timeout=8000")
            for i in range(5):
                mine.execute("INSERT INTO t VALUES (?)", (f"child {i}",))
                mine.commit()
                time.sleep(0.03)
            owner = self.lease(prefix)["owner"]
            mine.close()
            return owner

        forked = Child(child)
        for i in range(5):
            c.execute("INSERT INTO t VALUES (?)", (f"parent {i}",))
            c.commit()
            time.sleep(0.03)
        self.assertNotEqual(forked.result(30), parent, "the child wrote under its parent's node id")
        c.close()
        reader = litebucket.open_database(prefix, sync="strict")
        self.assertEqual(
            sorted(self.rows(reader)),
            sorted(["parent, staged at the fork"] + [f"{w} {i}" for w in ("child", "parent") for i in range(5)]),
        )
        self.assertEqual(reader.execute("PRAGMA integrity_check").fetchone(), ("ok",))
        reader.close()

    def test_an_inherited_connection_fails_and_changes_nothing(self):
        for sync, options in (("strict", {}), ("batched", STAGED)):
            with self.subTest(sync=sync):
                prefix, idle = self.create("inherited", sync=sync, **options)
                busy = litebucket.open_database(prefix, sync=sync, **options)
                self.assertEqual(self.rows(busy), [])
                idle.execute("INSERT INTO t VALUES ('before')")
                idle.commit()
                busy.execute("BEGIN IMMEDIATE")
                busy.execute("INSERT INTO t VALUES ('open transaction')")
                uploaded, lease = self.commits(prefix), self.lease(prefix)

                def child():
                    failed = []
                    for c, sql in (
                        (idle, "SELECT who FROM t"),
                        (idle, "INSERT INTO t VALUES ('child')"),
                        (idle, "PRAGMA litebucket_flush"),
                        (busy, "COMMIT"),
                    ):
                        try:
                            c.execute(sql).fetchall()
                        except sqlite3.Error:
                            failed.append("before fork()" in (litebucket.last_error() or ""))
                    idle.close()
                    busy.close()
                    return failed

                self.assertEqual(in_child(child), [True] * 4)
                self.assertEqual(self.commits(prefix), uploaded)
                self.assertEqual(self.lease(prefix) and self.lease(prefix)["owner"], lease and lease["owner"])
                busy.commit()
                self.assertEqual(self.rows(idle), ["before", "open transaction"])
                busy.close()
                idle.close()

    def test_a_connection_inherited_in_the_middle_of_a_read_cannot_write(self):
        prefix, c = self.create("midread", sync="strict")
        c.executemany("INSERT INTO t VALUES (?)", [(f"{i:0>500}",) for i in range(2000)])
        c.commit()
        cursor = c.execute("SELECT who FROM t")
        cursor.fetchone()
        uploaded = self.commits(prefix)

        def child():
            try:
                cursor.fetchall()  # its parent's snapshot, or an error, but no wait
            except sqlite3.Error:
                pass
            try:
                c.execute("INSERT INTO t VALUES ('child')")
                c.commit()
            except sqlite3.Error:
                return "refused"

        self.assertEqual(in_child(child), "refused")
        self.assertEqual(self.commits(prefix), uploaded)
        self.assertEqual(len(cursor.fetchall()), 1999)
        c.close()

    def test_forking_while_the_parent_is_busy(self):
        """Any lock can be held, and any thread can wait for one, at the moment of the fork."""
        options = dict(LEASED, sync="batched", flush_ms=1)
        prefixes = [self.create(f"busy{i}", **options) for i in range(4)]
        stop, in_sqlite = threading.Event(), threading.Lock()

        def write(c):
            while not stop.is_set():
                # SQLite has global locks of its own. No fork can be safe while a thread is in it.
                with in_sqlite:
                    c.execute("INSERT INTO t VALUES ('parent')")
                    c.commit()

        def contend(prefix):
            while not stop.is_set():
                litebucket.effective_txid(prefix)
                litebucket.flush_staged(prefix)
                litebucket.prometheus_metrics()

        threads = [threading.Thread(target=write, args=(c,)) for _, c in prefixes]
        threads += [threading.Thread(target=contend, args=(p,)) for p, _ in prefixes for _ in range(3)]
        own = self.create("own", sync="strict")
        own[1].close()

        def child():
            # Enough new threads to make a global table of waiting threads grow.
            def read():
                c = litebucket.open_database(own[0], sync="batched", **LEASED)
                results.append(self.rows(c))
                c.close()

            results = []
            readers = [threading.Thread(target=read) for _ in range(8)]
            for t in readers:
                t.start()
            for t in readers:
                t.join()
            return results

        for t in threads:
            t.start()
        try:
            for _ in range(25):
                time.sleep(0.01)
                with in_sqlite:
                    forked = Child(child)
                self.assertEqual(forked.result(), [[]] * 8)
        finally:
            stop.set()
            for t in threads:
                t.join()
            for _, c in prefixes:
                c.close()

    def test_disk_cache_files_are_not_shared(self):
        with tempfile.TemporaryDirectory() as d:
            os.environ["LITEBUCKET_DISK_CACHE_DIR"] = d
            self.addCleanup(os.environ.pop, "LITEBUCKET_DISK_CACHE_DIR")
            for persistent in (False, True):
                with self.subTest(persistent=persistent):
                    options = {"sync": "strict", "disk_cache_mb": 8, "disk_cache_persistent": persistent}
                    prefix, c = self.create("disk", **options)
                    rings = lambda: {f for f in os.listdir(d) if f.endswith(".bin")}
                    mine = rings()
                    self.assertEqual(len(mine), 1)

                    def child():
                        c.close()  # must not delete the parent's file
                        other = litebucket.open_database(prefix, **options)
                        other.execute("INSERT INTO t VALUES ('child')")
                        other.commit()
                        both = rings()
                        other.close()
                        return sorted(both)

                    both = set(in_child(child))
                    self.assertEqual(len(both), 2, "the child has a ring of its own")
                    self.assertTrue(mine < both)
                    self.assertEqual(rings(), mine, "and removes only that one")
                    self.assertEqual(self.rows(c), ["child"])
                    c.close()

    def test_multiprocessing_workers(self):
        prefix, c = self.create("pool", sync="strict", **LEASED)
        c.close()
        with multiprocessing.get_context("fork").Pool(3) as pool:
            jobs = [pool.apply_async(_pool_job, (prefix, i)) for i in range(9)]
            done = [j.get(timeout=60) for j in jobs]
        self.assertEqual(sorted(done), list(range(9)))
        reader = litebucket.open_database(prefix, sync="strict")
        self.assertEqual(sorted(self.rows(reader)), [str(i) for i in range(9)])
        reader.close()

    def test_a_replicator_stays_with_the_parent(self):
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / "local.db"
            sqlite3.connect(path).executescript("PRAGMA journal_mode=WAL; CREATE TABLE t(x)")
            rep = litebucket.start_replicator(
                {"dbs": [{"path": str(path), "prefix": f"fork/rep-{uuid.uuid4().hex[:8]}"}], "interval_ms": 20}
            )
            self.assertEqual(in_child(lambda: [rep.status(), rep.stop()]), [None, None])
            self.assertTrue(rep.status()["running"])
            self.assertEqual(rep.stop()["total_errors"], 0)


def _pool_job(prefix, i):
    c = litebucket.open_database(prefix, sync="strict", **LEASED)
    c.execute("PRAGMA busy_timeout=20000")
    c.execute("INSERT INTO t VALUES (?)", (str(i),))
    c.commit()
    c.close()
    return i


if __name__ == "__main__":
    unittest.main()
