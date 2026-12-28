"""``shred_prefix`` with other databases below the name."""

import os
import subprocess
import sys
import unittest

from test_litebucket import PKG_ROOT, MockS3Process

APP = """
import litebucket
from litebucket.adapters import AgentCheckpointStore

def database(name):
    conn = litebucket.open_database(name, sync="strict", disk_cache_mb=0)
    conn.execute("CREATE TABLE t (v)")
    conn.execute("INSERT INTO t VALUES (?)", (name,))
    conn.execute("PRAGMA litebucket_compact")
    conn.commit()
    conn.close()

database("shop/production")
store = AgentCheckpointStore("shop/production")
checkpoint = store.save_checkpoint("step 1")["prefix"]
with store.branch_sandbox("run", from_prefix=checkpoint, keep_on_success=True) as (conn, sandbox):
    pass
for name in ["queue", "cache"]:
    database(f"shop/production/{name}")
try:
    litebucket.shred_prefix("shop/production")
except RuntimeError as error:
    said = str(error)
else:
    raise AssertionError("nothing stopped it")
assert "(2): 'shop/production/cache', 'shop/production/queue'" in said, said
assert all(map(litebucket.prefix_exists, ["shop/production", checkpoint, sandbox, "shop/production/queue"]))
# Exactly as it stands there.
report = eval(said.split("To delete them as well: ")[1])
assert report["deleted_objects"] > 8, report
assert not any(map(litebucket.prefix_exists, ["shop/production", checkpoint, sandbox]))
assert not litebucket.prefix_exists("shop/production/queue")

# What the store makes belongs to its database, so nobody needs the option for that.
database("agent/state")
store = AgentCheckpointStore("agent/state")
store.save_checkpoint("a")
with store.branch_sandbox(keep_on_success=True) as (conn, sandbox):
    conn.execute("INSERT INTO t VALUES (1)")
    conn.commit()
AgentCheckpointStore(sandbox).save_checkpoint("b")
litebucket.shred_prefix("agent/state")
assert not litebucket.prefix_exists(sandbox)
assert litebucket.shred_prefix("agent/stat")["deleted_objects"] == 0
"""


class TestShred(unittest.TestCase):
    def test_other_databases_below_the_name_stop_it(self) -> None:
        bucket = MockS3Process()
        self.addCleanup(bucket.close)
        env = {key: value for key, value in os.environ.items() if key not in ("S3_PREFIX", "LITEBUCKET_PREFIX")} | {
            "LITEBUCKET_BUCKET": "shred", "AWS_ENDPOINT_URL": bucket.endpoint, "AWS_REGION": "us-east-1",
            "AWS_USE_PATH_STYLE_ENDPOINT": "true", "AWS_ACCESS_KEY_ID": "testkey", "AWS_SECRET_ACCESS_KEY": "testsecret", "PYTHONPATH": str(PKG_ROOT),
        }
        done = subprocess.run([sys.executable, "-c", APP], env=env, capture_output=True, text=True, timeout=60)
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertIn("There is nothing named 'agent/stat' in this bucket", done.stderr)
        self.assertEqual(done.stderr.count("There is nothing named"), 1, done.stderr)


if __name__ == "__main__":
    unittest.main()
