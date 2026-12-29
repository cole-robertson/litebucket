"""A process that ends without closing its databases: exit code, last commits, write lease."""

import json
import os
import subprocess
import sys
import unittest
import urllib.request
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from test_litebucket import PKG_ROOT, MockS3Process, litebucket  # noqa: E402

APP = """
import ctypes, os, sqlite3, sys
sys.path.insert(0, sys.argv[1])
import litebucket
litebucket.load()
def app(prefix):
    # Until the end, only this process has the commits.
    uri = f"file:{prefix}?vfs=litebucket&sync=batched&write_lease=1&flush_ms=60000"
    db = sqlite3.connect(uri, uri=True, isolation_level=None)
    for sql in ("CREATE TABLE t (id INTEGER PRIMARY KEY)", "INSERT INTO t VALUES (1)", "INSERT INTO t VALUES (2)"):
        db.execute(sql)
    return db
def exit_without_closing(code):  # Python would close them first
    ctypes.CDLL(None).exit(code)
"""


class TestExit(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.mock_s3 = MockS3Process()
        os.environ.update(
            LITEBUCKET_BUCKET="py-exit", AWS_ACCESS_KEY_ID="testkey", AWS_SECRET_ACCESS_KEY="testsecret",
            AWS_REGION="us-east-1", AWS_ENDPOINT_URL=cls.mock_s3.endpoint, AWS_USE_PATH_STYLE_ENDPOINT="true",
        )
        litebucket.load()

    @classmethod
    def tearDownClass(cls) -> None:
        cls.mock_s3.close()

    def setUp(self) -> None:
        self.prefix = f"py-exit/{uuid.uuid4()}"

    def run_app(self, end: str, code: int) -> None:
        args = [sys.executable, "-c", APP + end, str(PKG_ROOT), self.prefix]
        app = subprocess.run(args, capture_output=True, text=True, timeout=60)
        self.assertEqual(app.returncode, code, app.stderr)
        self.assertNotIn("[litebucket]", app.stderr)

    def assert_complete(self, name: str) -> None:
        db = litebucket.open_database(f"{self.prefix}/{name}", read_only=True, disk_cache_mb=0)
        self.assertEqual(db.execute("SELECT id FROM t").fetchall(), [(1,), (2,)], "a commit that said OK is missing")
        db.close()

    def lease(self, name: str) -> dict:
        url = f"{self.mock_s3.endpoint}/py-exit/{self.prefix}/{name}/write_lock.json"
        return json.load(urllib.request.urlopen(url))

    def test_every_way_to_end(self) -> None:
        for end, code in (("", 0), ("sys.exit(7)", 7), ("raise ValueError", 1), ("exit_without_closing(7)", 7)):
            for count in (1, 3):
                with self.subTest(end=end, open=count):
                    self.setUp()
                    self.run_app(f"\nall = [app(f'{{sys.argv[2]}}/{{n}}') for n in range({count})]\n{end}", code)
                    for n in range(count):
                        self.assert_complete(str(n))
                        if end == "exit_without_closing(7)":
                            self.assertEqual(self.lease(str(n))["expires_at_ms"], 0, "the next process has to wait")

    def test_a_forked_child_that_ends_touches_only_its_own_databases(self) -> None:
        self.run_app("""
import json, urllib.request
def lease():
    url = os.environ["AWS_ENDPOINT_URL"] + f"/py-exit/{sys.argv[2]}/parent/write_lock.json"
    return json.load(urllib.request.urlopen(url))
parent = app(sys.argv[2] + "/parent")
before = lease()
if os.fork() == 0:
    child = app(sys.argv[2] + "/child")
    exit_without_closing(0)
assert os.wait()[1] == 0, "the child did not end well"
assert lease() == before and before["expires_at_ms"] > 0, "the child gave back its parent's lease"
exit_without_closing(7)
""", 7)
        self.assert_complete("child")
        self.assert_complete("parent")


if __name__ == "__main__":
    unittest.main()
