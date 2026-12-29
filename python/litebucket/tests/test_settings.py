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


if __name__ == "__main__":
    unittest.main()
