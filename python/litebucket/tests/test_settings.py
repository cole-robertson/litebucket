"""A typo in a variable used to change what LiteBucket does without a word, and `on` turned the write lease off."""

from __future__ import annotations

import os
import subprocess
import sys
import unittest
import urllib.request
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from test_litebucket import PKG_ROOT, MockS3Process, litebucket  # noqa: E402


class TestSettings(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.mock_s3 = MockS3Process()

    @classmethod
    def tearDownClass(cls) -> None:
        cls.mock_s3.close()

    def app(self, *names: str, options: str = "", **settings: str) -> list[str]:
        """One process that writes to each database. What it says about our variables."""
        code = f"""
import sys
sys.path.insert(0, sys.argv[1])
import litebucket
for name in sys.argv[2:]:
    with litebucket.open_database(name{options}) as db:
        db.execute("CREATE TABLE t (v)")
    db.close()
"""
        env = {name: value for name, value in os.environ.items() if not name.startswith("LITEBUCKET_")} | {
            "LITEBUCKET_EXT_PATH": litebucket.library_path(), "LITEBUCKET_BUCKET": "py-settings", "AWS_ENDPOINT_URL": self.mock_s3.endpoint,
            "AWS_ACCESS_KEY_ID": "k", "AWS_SECRET_ACCESS_KEY": "s", "AWS_REGION": "us-east-1", "AWS_USE_PATH_STYLE_ENDPOINT": "true",
        }
        ran = subprocess.run([sys.executable, "-c", code, str(PKG_ROOT), *names], capture_output=True, text=True, env=env | settings, timeout=120)
        self.assertEqual(ran.returncode, 0, ran.stderr)
        return [line for line in ran.stderr.splitlines() if line.startswith("[litebucket] LITEBUCKET_")]

    def test_every_yes_turns_the_write_lease_on(self) -> None:
        for text, is_on in {"1": True, "on": True, "Enabled": True, "y": True, "off": False, "0": False}.items():
            name = f"lease/{uuid.uuid4()}"
            self.assertEqual(self.app(name, LITEBUCKET_SYNC_MODE="batched", LITEBUCKET_WRITE_LEASE=text), [])
            with urllib.request.urlopen(f"{self.mock_s3.endpoint}/py-settings?list-type=2&prefix={name}/") as listing:
                self.assertEqual(b"write_lock.json" in listing.read(), is_on, text)

    def test_a_typo_is_said_once_per_process(self) -> None:
        said = self.app(
            f"a/{uuid.uuid4()}", f"b/{uuid.uuid4()}",
            LITEBUCKET_SYNC="strict", LITEBUCKET_WRITE_LEASE="sure", LITEBUCKET_VFS="1", LITEBUCKET_SYNC_JOBS="4",
        )
        self.assertEqual(said, [
            "[litebucket] LITEBUCKET_SYNC: there's no such setting, so it does nothing. Did you mean LITEBUCKET_SYNC_MODE?",
            "[litebucket] LITEBUCKET_WRITE_LEASE is 'sure', and that's neither yes nor no. It can be 1, true, yes or on, or 0, false, no or off. "
            "So it counts as not set: the write lease is on with Ruby, Laravel and `litebucket run`, and off everywhere else",
        ])

    def test_no_time_for_the_upload_is_said_only_for_a_variable(self) -> None:
        zero = {"LITEBUCKET_FLUSH_INTERVAL_MS": "0"}
        for settings, options, times in (
            (zero | {"LITEBUCKET_SYNC_MODE": "batched"}, "", 1),
            (zero | {"LITEBUCKET_SYNC_MODE": "batched"}, ", flush_ms=50", 0),
            (zero, "", 0),  # strict
            ({}, ", sync='batched', flush_ms=0", 0),
        ):
            said = self.app(f"a/{uuid.uuid4()}", f"b/{uuid.uuid4()}", options=options, **settings)
            self.assertEqual(len(said), times, said)
            self.assertTrue(all(line.startswith("[litebucket] LITEBUCKET_FLUSH_INTERVAL_MS is 0, so commits only get into the bucket when") for line in said), said)

    def test_a_database_that_cannot_be_opened_says_why_once(self) -> None:
        """SQLite only says "unable to open database file", as if it were gone."""
        code = """
import sqlite3, sys
sys.path.insert(0, sys.argv[1])
import litebucket
for name in ("shop", "shop", "another"):
    try:
        litebucket.open_database(name).execute("SELECT 1")
    except sqlite3.OperationalError as e:
        print(e)
"""
        for settings, reason in (
            ({"LITEBUCKET_ENDPOINT": "127.0.0.1:9000"}, "invalid endpoint: 127.0.0.1:9000"),
            ({"LITEBUCKET_ENDPOINT": "https://me:s3cret/2@127.0.0.1:9000"}, "invalid endpoint port: https://…@127.0.0.1:9000"),
            ({"LITEBUCKET_ENCRYPTION_KEY": "s3cret"}, "LITEBUCKET_ENCRYPTION_KEY must be 64-char hex"),
            ({"LITEBUCKET_BUCKET": ""}, "missing S3 bucket: set LITEBUCKET_BUCKET"),
        ):
            env = {"PATH": os.environ["PATH"], "LITEBUCKET_EXT_PATH": litebucket.library_path(), "LITEBUCKET_BUCKET": "b", "LITEBUCKET_ENDPOINT": self.mock_s3.endpoint,
                   "LITEBUCKET_ACCESS_KEY_ID": "k", "LITEBUCKET_SECRET_ACCESS_KEY": "s", "LITEBUCKET_FORCE_PATH_STYLE": "1"}
            ran = subprocess.run([sys.executable, "-c", code, str(PKG_ROOT)], capture_output=True, text=True, env=env | settings, timeout=120)
            self.assertEqual(ran.stdout, "unable to open database file\n" * 3, ran.stderr)
            lines = [line for line in ran.stderr.splitlines() if line.startswith("[litebucket] 'shop' can't be opened: ")]
            self.assertEqual((len(lines), len(ran.stderr.splitlines())), (1, 1), ran.stderr)
            self.assertIn(reason, lines[0])
            self.assertNotIn("s3cret", ran.stderr)


if __name__ == "__main__":
    unittest.main()
