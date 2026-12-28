"""Several processes of one app, as under ``gunicorn -w 2``: each has to see what the others have saved."""

import os
import re
import subprocess
import sys
import tempfile
import time
import unittest
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from test_litebucket import PKG_ROOT, MockS3Process

# As much of FastAPI as the example needs, so that the tests need no package.
FASTAPI = '''
from types import SimpleNamespace


class FastAPI:
    def __init__(self, lifespan):
        self.lifespan, self.state = lifespan, SimpleNamespace()

    def post(self, path, status_code):
        return lambda f: f
'''

# Answers one line for each on stdin: `add <text>`, or `count`.
WORKER = '''
import asyncio, sys
from main import add_note, app, lifespan


async def work():
    async with lifespan(app):
        for line in iter(sys.stdin.readline, ""):
            what, _, text = line.strip().partition(" ")
            if what == "add":
                await add_note(text)
            print(app.state.db.execute("SELECT count(*) FROM notes").fetchone()[0], flush=True)


asyncio.run(work())
'''


class TestWorkers(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.mock_s3 = MockS3Process()

    @classmethod
    def tearDownClass(cls) -> None:
        cls.mock_s3.close()

    def two_workers(self, change=lambda code: code):
        """Two processes with the example from the README, word for word."""
        blocks = re.findall(r"```python\n(.*?)```", (PKG_ROOT / "README.md").read_text(), re.S)
        (code,) = [block for block in blocks if block.startswith("# main.py\n")]
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        for name, text in {"main": change(code), "fastapi": FASTAPI, "worker": WORKER}.items():
            Path(folder.name, f"{name}.py").write_text(text)
        env = dict(
            os.environ,
            PYTHONPATH=os.pathsep.join([folder.name, str(PKG_ROOT)]),
            LITEBUCKET_BUCKET=f"workers-{uuid.uuid4().hex[:8]}",
            AWS_ACCESS_KEY_ID="test-key",
            AWS_SECRET_ACCESS_KEY="test-secret",
            AWS_REGION="us-east-1",
            AWS_ENDPOINT_URL=self.mock_s3.endpoint,
            AWS_USE_PATH_STYLE_ENDPOINT="true",
        )

        def worker():
            argv = [sys.executable, os.path.join(folder.name, "worker.py")]
            p = subprocess.Popen(argv, env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)

            def ends():
                p.stdin.close()
                p.wait(30)
                p.stdout.close()

            self.addCleanup(ends)

            def ask(line):
                p.stdin.write(line + "\n")
                p.stdin.flush()
                return int(p.stdout.readline())

            ask("count")  # it's up
            return ask

        return worker(), worker()

    def sees(self, ask, notes, seconds=20) -> None:
        end = time.time() + seconds
        while (seen := ask("count")) != notes:
            self.assertLess(time.time(), end, f"it still shows {seen} of {notes} notes")
            time.sleep(0.05)

    def test_each_worker_sees_the_notes_of_the_other(self) -> None:
        a, b = self.two_workers()
        self.assertEqual(a("add one"), 1)
        self.sees(b, 1)
        self.assertEqual(b("add two"), 2)
        self.sees(a, 2)

    def test_with_refresh_ms_0_a_worker_that_only_reads_never_looks(self) -> None:
        a, b = self.two_workers(lambda code: code.replace('sync="batched"', 'sync="batched", refresh_ms=0'))
        self.assertEqual(a("add one"), 1)
        end = time.time() + 2
        while time.time() < end:
            self.assertEqual(b("count"), 0)
            time.sleep(0.05)


if __name__ == "__main__":
    unittest.main()
