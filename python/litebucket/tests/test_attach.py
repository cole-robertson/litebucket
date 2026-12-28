"""``ATTACH`` with a file on this machine, on a connection to the bucket."""

import os
import subprocess
import sys
import tempfile
import unittest

from test_litebucket import PKG_ROOT, MockS3Process

APP = """
import os, sqlite3
import litebucket

def rows(conn):
    return [name for (name,) in conn.execute("SELECT name FROM t ORDER BY 1")]

local = sqlite3.connect("import.db")
app = litebucket.open_database("shop/primary")
for conn, name in (local, "local"), (app, "the app's"):
    conn.execute("CREATE TABLE t (name)")
    conn.execute("INSERT INTO t VALUES (?)", (name,))
    conn.commit()
for name in ["import.db", os.path.abspath("import.db"), "file:import.db?vfs=litebucket"]:
    try:
        app.execute("ATTACH ? AS x", (name,))
    except sqlite3.OperationalError as error:
        assert "unable to open database" in str(error), error
    else:
        raise AssertionError(name)
assert 'Up to v0.8.1, that was the database "shop/primary"' in litebucket.last_error(), litebucket.last_error()
app.execute(f"ATTACH 'file:{os.path.abspath('import.db')}?vfs=unix' AS x")
app.execute("DELETE FROM x.t")
app.commit()
assert (rows(app), rows(local)) == (["the app's"], [])
# The app's own database opens by any name.
assert rows(sqlite3.connect("file:app.db?vfs=litebucket", uri=True)) == ["the app's"]
"""


class TestAttach(unittest.TestCase):
    def test_a_local_file_in_attach_stays_local(self) -> None:
        bucket = MockS3Process()
        self.addCleanup(bucket.close)
        env = {key: value for key, value in os.environ.items() if key != "S3_PREFIX"} | {
            "LITEBUCKET_PREFIX": "shop/primary", "LITEBUCKET_BUCKET": "attach", "AWS_ENDPOINT_URL": bucket.endpoint, "AWS_REGION": "us-east-1",
            "AWS_USE_PATH_STYLE_ENDPOINT": "true", "AWS_ACCESS_KEY_ID": "testkey", "AWS_SECRET_ACCESS_KEY": "testsecret", "PYTHONPATH": str(PKG_ROOT),
        }
        with tempfile.TemporaryDirectory() as folder:
            done = subprocess.run([sys.executable, "-c", APP], env=env, cwd=folder, capture_output=True, text=True, timeout=60)
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertIn('"import.db" for ATTACH or VACUUM INTO: it looks like a file on this machine', done.stderr)


if __name__ == "__main__":
    unittest.main()
