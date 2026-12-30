"""The replicator and the branch calls run in `litebucket-worker`, a process of its own."""

import contextlib
import os
import re
import resource
import shutil
import signal
import sqlite3
import subprocess
import sys
import tempfile
import textwrap
import time
import unittest
import threading
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Callable
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
from test_litebucket import PKG_ROOT, MockS3Process, litebucket  # noqa: E402

HEAD = """
import os, signal, sqlite3, sys, time
sys.path.insert(0, sys.argv[1])
import litebucket
db, prefix = sys.argv[2:4]
signal.alarm(300)  # An app that hangs ends, so that its test fails.
app = sqlite3.connect(db, isolation_level=None)
app.execute("PRAGMA journal_mode = WAL")
app.execute("CREATE TABLE IF NOT EXISTS t (id INTEGER PRIMARY KEY)")
rep = litebucket.start_replicator({"dbs": [{"path": db, "prefix": prefix}], "interval_ms": 50})
def wait_for(ready):
    end = time.time() + 120
    while not ready(rep.status()):
        assert time.time() < end, rep.status()
        time.sleep(0.02)
"""


class TestWorker(unittest.TestCase):
    def test_a_path_with_a_typo_is_named(self) -> None:
        """Nobody heard of it: the app went on, and there was no backup."""
        code = HEAD + textwrap.dedent("""
            typo = litebucket.start_replicator({"dbs": [{"path": "ap.sqlite3", "prefix": prefix + "-typo"}], "interval_ms": 50})
            time.sleep(12)
            print(typo.status()["total_errors"])
            typo.stop()
            rep.stop()
        """)
        app = subprocess.run([sys.executable, "-c", code, str(PKG_ROOT), str(self.db), self.prefix], capture_output=True, text=True, cwd=self.tmp)
        line = f"NO BACKUP of '{os.path.realpath(self.tmp)}/ap.sqlite3': there's no such file"
        self.assertEqual((app.returncode, app.stdout), (0, "0\n"), app.stderr)
        self.assertEqual(
            re.findall("NO BACKUP of .*?(?:begins by itself|backed up)", app.stderr),
            [line + " yet. The backup begins by itself", line + ", so nothing of it was backed up"],
        )

    @classmethod
    def setUpClass(cls) -> None:
        cls.mock_s3 = MockS3Process()
        os.environ.update(
            LITEBUCKET_BUCKET="py-worker", AWS_ACCESS_KEY_ID="testkey", AWS_SECRET_ACCESS_KEY="top-secret-value",
            AWS_REGION="us-east-1", AWS_ENDPOINT_URL=cls.mock_s3.endpoint, AWS_USE_PATH_STYLE_ENDPOINT="true",
        )
        litebucket.load()

    @classmethod
    def tearDownClass(cls) -> None:
        cls.mock_s3.close()

    def setUp(self) -> None:
        self.tmp = Path(tempfile.mkdtemp(prefix="lb-worker-"))
        self.addCleanup(shutil.rmtree, self.tmp, ignore_errors=True)
        self.db, self.prefix = self.tmp / "app.sqlite3", f"py-worker/{uuid.uuid4()}"
        self.worker = self.tmp / "this-test"  # tells its workers from those of other tests
        self.worker.symlink_to(Path(litebucket.library_path()).absolute().with_name("litebucket-worker"))

    def app(self, code: str, **options: Any) -> subprocess.Popen[str]:
        args = [sys.executable, "-c", HEAD + textwrap.dedent(code), str(PKG_ROOT), str(self.db), self.prefix]
        env = os.environ | {"LITEBUCKET_WORKER_PATH": str(self.worker)}
        return subprocess.Popen(args, stdout=subprocess.PIPE, text=True, env=env, **options)

    def workers(self) -> dict[int, str]:
        listing = subprocess.run(["ps", "-A", "-ww", "-o", "pid=,stat=,args="], capture_output=True, text=True, check=True).stdout
        rows = (line.split(None, 2) for line in listing.splitlines())
        return {int(r[0]): r[2] for r in rows if len(r) == 3 and r[2].startswith(str(self.worker)) and "Z" not in r[1]}

    def assert_no_worker_is_left(self, seconds: float = 20) -> None:
        end = time.time() + seconds
        while left := self.workers():
            self.assertLess(time.time(), end, f"still running: {left}")
            time.sleep(0.05)

    def wait_until(self, ready: Callable[[], Any], otherwise: str) -> None:
        end = time.time() + 120  # only a limit for when it hangs: a busy machine may need long
        while not ready():
            self.assertLess(time.time(), end, otherwise)
            time.sleep(0.05)

    def written(self) -> int:
        local = sqlite3.connect(self.db)
        count = local.execute("SELECT count(*) FROM t").fetchone()[0]
        local.close()
        return count

    def rows(self) -> tuple[list, list]:
        local = sqlite3.connect(self.db)
        cloud = litebucket.open_database(self.prefix, read_only=True, disk_cache_mb=0)
        found = tuple(c.execute("SELECT id FROM t ORDER BY id").fetchall() for c in (local, cloud))
        local.close()
        cloud.close()
        return found

    def test_no_key_of_ours_gets_into_a_log_or_an_error(self) -> None:
        """With a wrong key, S3 sends back whose it was and the whole text that was signed, and the session token is in there."""
        key, token = "AKIAMADEUPKEYID", "FwoGZXIvYXdzEBYaDMADEUPmadeupTOKENmadeUPmade"

        class Refuses(BaseHTTPRequestHandler):
            def answer(self) -> None:
                self.rfile.read(int(self.headers.get("content-length") or 0))
                body = (
                    f"<Error><Code>SignatureDoesNotMatch</Code><Message>S3 says no.</Message><AWSAccessKeyId>{key}</AWSAccessKeyId>"
                    f"<Token-0>{token}</Token-0><CanonicalRequest>{self.headers}</CanonicalRequest></Error>"
                ).encode()
                self.send_response(403)
                self.send_header("content-length", str(len(body)))
                self.end_headers()
                self.wfile.write(b"" if self.command == "HEAD" else body)

            do_GET = do_PUT = do_POST = do_HEAD = do_DELETE = answer

            def log_message(self, *_: object) -> None:
                pass

        server = ThreadingHTTPServer(("127.0.0.1", 0), Refuses)
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        code = HEAD + textwrap.dedent("""
            wait_for(lambda status: status["last_error"])
            print("the backup:", rep.status()["last_error"])
            gone = litebucket.start_replicator({"dbs": [{"path": db + "-gone", "prefix": "gone"}]})
            rep.stop()
            rep = gone
            wait_for(lambda status: status["last_error"])
            print("the restore:", rep.status()["last_error"])
            try:
                litebucket.open_database("cloud").execute("CREATE TABLE t (id)")
            except sqlite3.OperationalError as error:
                print("the app:", error, litebucket.last_error())
            try:
                litebucket.prefix_exists("cloud")
            except RuntimeError as error:
                print("the exception:", repr(error))
        """)
        env = os.environ | {
            "AWS_ENDPOINT_URL": f"http://127.0.0.1:{server.server_address[1]}", "AWS_ACCESS_KEY_ID": key, "AWS_SESSION_TOKEN": token,
            "LITEBUCKET_WORKER_PATH": str(self.worker),
        }
        args = [sys.executable, "-c", code, str(PKG_ROOT), str(self.db), self.prefix]
        text = subprocess.run(args, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, env=env).stdout
        for who in ("the backup:", "the restore:", "the app:", "the exception:"):
            [line] = [line for line in text.splitlines() if line.startswith(who)]
            self.assertIn("<Code>SignatureDoesNotMatch</Code><Message>S3 says no.</Message>", line)
        for ours in (key, token, "x-amz-", "CanonicalRequest"):
            self.assertNotIn(ours, text)

    def test_a_line_says_that_the_bucket_is_new(self) -> None:
        """With a typo in its name, an app begins empty, and everybody else finds a bucket there afterwards."""
        for what, code in {
            "an app": "litebucket.open_database('shop').execute('CREATE TABLE IF NOT EXISTS t (id)')",
            "one that only reads": "litebucket.open_database('shop', read_only=True).execute('SELECT * FROM sqlite_master').fetchall()",
            "a replicator": "litebucket.start_replicator({'dbs': [{'path': sys.argv[2], 'prefix': 'shop'}]}); time.sleep(3)",
        }.items():
            bucket = f"missing-{uuid.uuid4()}"
            line = f"[litebucket] there was no bucket '{bucket}', so LiteBucket has made one, and nothing is in it."
            code = f"import sys, time; sys.path.insert(0, sys.argv[1]); import litebucket; {code}; print(litebucket.last_error())"
            env = os.environ | {"LITEBUCKET_BUCKET": bucket, "LITEBUCKET_WORKER_PATH": str(self.worker)}
            for is_new in (True, False):
                args = [sys.executable, "-c", code, str(PKG_ROOT), str(self.tmp / "gone.sqlite3")]
                ran = subprocess.run(args, capture_output=True, text=True, env=env)
                self.assertEqual((ran.returncode, ran.stdout, ran.stderr.count(line)), (0, "None\n", int(is_new)), f"{what}: {ran.stderr}")

    def test_it_uploads_the_last_commit_of_a_killed_app_and_ends(self) -> None:
        app = self.app("""
            wait_for(lambda s: s["total_syncs"] >= 1)
            print("ready", flush=True)
            time.sleep(0.5)
            app.execute("INSERT INTO t DEFAULT VALUES")
            os.kill(os.getpid(), signal.SIGKILL)
        """)
        assert app.stdout is not None
        self.assertEqual(app.stdout.readline(), "ready\n")
        [args] = self.workers().values()
        self.assertNotIn("top-secret-value", args)
        self.assertEqual(app.wait(), -signal.SIGKILL)
        app.stdout.close()
        self.assert_no_worker_is_left()
        local, cloud = self.rows()
        self.assertEqual((local, cloud), ([(1,)], [(1,)]))

    def test_it_uploads_the_last_commit_of_an_app_that_died_before_it_read_an_answer(self) -> None:
        for n in range(1, 6):
            app = self.app("""
                import threading
                wait_for(lambda s: s["total_syncs"] >= 1)
                print("ready", flush=True)
                sys.stdin.readline()
                app.execute("INSERT INTO t DEFAULT VALUES")
                threading.Thread(target=rep.status).start()
                time.sleep(0.3)
                os.kill(os.getpid(), signal.SIGKILL)
            """, stdin=subprocess.PIPE)
            assert app.stdout is not None
            app.stdout.readline()
            [pid] = self.workers()
            os.kill(pid, signal.SIGSTOP)
            self.addCleanup(subprocess.run, ["kill", "-CONT", str(pid)], stderr=subprocess.DEVNULL)
            app.communicate("go\n", timeout=30)
            os.kill(pid, signal.SIGCONT)  # Now it answers, and nobody is there.
            self.assert_no_worker_is_left()
            local, cloud = self.rows()
            self.assertEqual((len(local), local), (n, cloud))

    def test_it_says_on_stderr_that_another_replicator_has_shut_it_out(self) -> None:
        log = self.tmp / "stderr"
        with log.open("w") as stderr:
            app = self.app("""
                wait_for(lambda s: s["total_syncs"] >= 1)
                print("ready", flush=True)
                sys.stdin.readline()
                app.execute("INSERT INTO t DEFAULT VALUES")
                sys.stdin.readline()
            """, stderr=stderr, stdin=subprocess.PIPE)
            assert app.stdout is not None and app.stdin is not None
            app.stdout.readline()
            # The same database elsewhere, so the lock beside it does not help.
            copy = self.tmp / "copy.sqlite3"
            with sqlite3.connect(self.db) as source, sqlite3.connect(copy) as target:
                source.backup(target)
            other = litebucket.start_replicator({"dbs": [{"path": str(copy), "prefix": self.prefix}], "interval_ms": 50})
            self.wait_until(lambda: (other.status() or {})["total_syncs"] >= 1, "the other one did not start")
            app.stdin.write("write\n")
            app.stdin.flush()
            said = f"NOTHING IS BACKED UP ANY MORE for {self.prefix}: "  # without asking for the status
            self.wait_until(lambda: said in log.read_text(), "the app was not told")
            time.sleep(1)
            self.assertEqual(log.read_text().count(said), 1, "said again before a minute was over")
            self.assertIn("First make sure that no other one is running, and only then restart this app\n", log.read_text())
            other.stop()
            app.communicate("end\n", timeout=30)

    def full_pipe(self) -> int:
        """Nobody reads it. Afterwards, whatever still waits there gets an error."""
        reader, writer = os.pipe()
        self.addCleanup(os.close, reader)
        self.addCleanup(os.close, writer)
        os.set_blocking(writer, False)
        with contextlib.suppress(BlockingIOError):
            while True:
                os.write(writer, b"." * 4096)
        os.set_blocking(writer, True)
        return writer

    def test_beside_a_full_stderr_the_others_go_on_if_one_is_shut_out(self) -> None:
        """The line about it waited for a reader. The app's other databases had no backup any more, and `stop()` never returned."""
        app = self.app("""
            other = sqlite3.connect(db + "-2", isolation_level=None)
            other.execute("PRAGMA journal_mode = WAL")
            other.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)")
            rep.stop()
            rep = litebucket.start_replicator({"dbs": [{"path": db, "prefix": prefix}, {"path": db + "-2", "prefix": prefix + "-2"}], "interval_ms": 50})
            wait_for(lambda s: s["total_syncs"] >= 1)
            print("ready", flush=True)
            sys.stdin.readline()
            app.execute("INSERT INTO t DEFAULT VALUES")
            time.sleep(3)  # it's shut out by then
            other.execute("INSERT INTO t DEFAULT VALUES")
            rep.stop()
            print("stopped", flush=True)
        """, stderr=self.full_pipe(), stdin=subprocess.PIPE)
        self.addCleanup(app.kill)
        assert app.stdout is not None
        self.assertEqual(app.stdout.readline(), "ready\n")
        copy = self.tmp / "copy.sqlite3"
        with sqlite3.connect(self.db) as source, sqlite3.connect(copy) as target:
            source.backup(target)
        elsewhere = litebucket.start_replicator({"dbs": [{"path": str(copy), "prefix": self.prefix}], "interval_ms": 50})
        self.wait_until(lambda: (elsewhere.status() or {})["total_syncs"] >= 1, "the other one did not start")
        elsewhere.stop()
        self.assertEqual(app.communicate("write\n", timeout=60)[0], "stopped\n")
        cloud = litebucket.open_database(self.prefix + "-2", read_only=True, disk_cache_mb=0)
        self.assertEqual(cloud.execute("SELECT count(*) FROM t").fetchone(), (1,))
        cloud.close()

    def test_beside_a_full_stderr_a_worker_that_died_is_started_again(self) -> None:
        app = self.app("""
            wait_for(lambda s: s["total_syncs"] >= 1)
            print("ready", flush=True)
            sys.stdin.readline()
            app.execute("INSERT INTO t DEFAULT VALUES")
            wait_for(lambda s: s["running"])
            rep.stop()
            print("stopped", flush=True)
        """, stderr=self.full_pipe(), stdin=subprocess.PIPE)
        self.addCleanup(app.kill)
        assert app.stdout is not None
        self.assertEqual(app.stdout.readline(), "ready\n")
        [pid] = self.workers()
        os.kill(pid, signal.SIGKILL)
        self.assertEqual(app.communicate("write\n", timeout=60)[0], "stopped\n")
        local, cloud = self.rows()
        self.assertEqual((len(local), local), (1, cloud))

    def test_it_says_once_on_stderr_that_a_database_is_refused(self) -> None:
        """A new, small database where the backup is a large one. The app's other database goes on, whatever stderr is."""
        old = self.tmp / "old.sqlite3"
        large = sqlite3.connect(old, isolation_level=None)
        large.execute("PRAGMA journal_mode = WAL")
        large.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
        large.executemany("INSERT INTO t (v) VALUES (?)", [("x" * 3000,)] * 100)
        first = litebucket.start_replicator({"dbs": [{"path": str(old), "prefix": self.prefix}], "interval_ms": 50})
        self.wait_until(lambda: (first.status() or {})["total_syncs"] >= 1, "the backup was not made")
        first.stop()
        large.close()
        one = '"dbs": [{"path": db, "prefix": prefix}]'
        two = one[:-1] + ', {"path": db + "-2", "prefix": sys.argv[4]}]'
        head = HEAD.replace(one, two).replace("import litebucket", "import litebucket\nsignal.signal(signal.SIGPIPE, signal.SIG_DFL)")
        code = head + textwrap.dedent("""
            other = sqlite3.connect(db + "-2", isolation_level=None)
            other.execute("PRAGMA journal_mode = WAL")
            other.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)")
            wait_for(lambda s: s["total_syncs"] >= 1 and s["total_errors"] >= 3)
            before = rep.status()["total_syncs"]
            other.execute("INSERT INTO t DEFAULT VALUES")
            wait_for(lambda s: s["total_syncs"] > before)
            print(rep.status()["last_error"], flush=True)
            rep.stop()
        """)
        for kind in ("read", "full", "nobody reads"):
            with self.subTest(kind):
                other = f"{self.prefix}-{kind.split()[0]}"
                for file in self.tmp.glob("app.sqlite3*"):
                    file.unlink()
                log = self.tmp / "stderr"
                reader, stderr = os.pipe()
                if kind == "read":
                    os.close(stderr)
                    stderr = os.open(log, os.O_CREAT | os.O_WRONLY)
                elif kind == "full":
                    os.set_blocking(stderr, False)
                    with contextlib.suppress(BlockingIOError):
                        while True:
                            os.write(stderr, b"." * 4096)
                    os.set_blocking(stderr, True)
                else:
                    os.close(reader)
                app = subprocess.run(
                    [sys.executable, "-c", code, str(PKG_ROOT), str(self.db), self.prefix, other], stderr=stderr,
                    stdout=subprocess.PIPE, text=True, env=os.environ | {"LITEBUCKET_WORKER_PATH": str(self.worker)}, timeout=200,
                )
                os.close(stderr)
                if kind != "nobody reads":
                    os.close(reader)
                self.assertEqual(app.returncode, 0)
                self.assertIn(f"refusing to overwrite populated remote DB '{self.prefix}'", app.stdout)
                if kind == "read":
                    self.assertEqual(log.read_text(), f"[litebucket] {app.stdout}", "once, and the same as in last_error")
                cloud = litebucket.open_database(other, read_only=True, disk_cache_mb=0)
                self.assertEqual(cloud.execute("SELECT count(*) FROM t").fetchone(), (1,))
                cloud.close()

    def test_an_old_error_does_not_stay_in_the_status(self) -> None:
        """After one failed request, an app that logs its status said for hours that its backup is broken."""
        mock_s3 = MockS3Process()
        self.addCleanup(mock_s3.close)
        code = HEAD + textwrap.dedent("""
            def outage():  # it begins, or it ends
                os.kill(int(os.environ["MOCK_S3_PID"]), signal.SIGUSR2)
            def database(path, rows):
                new = sqlite3.connect(path, isolation_level=None)
                new.execute("PRAGMA journal_mode = WAL")
                new.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
                new.executemany("INSERT INTO t (v) VALUES (?)", [("x" * 3000,)] * rows)
                return new
            def says(what, rep, wanted):  # the last thing it says within 15 s, if it isn't that
                end = time.time() + 15
                while not wanted(said := rep.status()["last_error"]) and time.time() < end:
                    time.sleep(0.02)
                print(what, "|", said, flush=True)
            def backs_up(rep, n=1):
                while rep.status()["total_syncs"] < n:
                    time.sleep(0.02)
                return rep
            backs_up(rep)
            outage()
            app.execute("INSERT INTO t DEFAULT VALUES")
            says("in the outage", rep, lambda said: said)
            outage()
            says("after it", rep, lambda said: not said)
            end = rep.stop()
            print("at the end |", end["last_error"], end["total_errors"] > 0, flush=True)

            # One tenant is refused for good: there is a larger backup in its place. The other one only has the outage.
            tenants = db + "-tenants/"
            os.mkdir(tenants)
            large = database(db + "-large", 100)
            backs_up(litebucket.start_replicator({"dbs": [{"path": db + "-large", "prefix": prefix + "/t/refused"}]})).stop()
            good, _ = database(tenants + "good.sqlite3", 1), database(tenants + "refused.sqlite3", 0)
            rep = backs_up(litebucket.start_replicator({"tenants_dir": tenants, "prefix_root": prefix + "/t", "interval_ms": 50}))
            says("one is refused", rep, lambda said: said)
            outage()
            good.execute("INSERT INTO t DEFAULT VALUES")
            says("both fail", rep, lambda said: "503" in said)
            outage()
            says("one is still refused", rep, lambda said: "503" not in said)
            for end in ("", "-wal", "-shm"):
                os.remove(tenants + "refused.sqlite3" + end)
            says("that one is gone", rep, lambda said: not said)
            rep.stop()

            # Another replicator has written there. Nobody tries this one again, so it stays.
            shut_out = database(db + "-shut-out", 1)
            rep = backs_up(litebucket.start_replicator({"dbs": [{"path": db + "-shut-out", "prefix": prefix + "/s"}], "interval_ms": 50}))
            shut_out.execute("VACUUM INTO ?", (db + "-copy",))
            sqlite3.connect(db + "-copy").execute("PRAGMA journal_mode = WAL")
            backs_up(litebucket.start_replicator({"dbs": [{"path": db + "-copy", "prefix": prefix + "/s"}], "interval_ms": 50})).stop()
            shut_out.execute("INSERT INTO t DEFAULT VALUES")
            wait_for(lambda s: s["fenced_prefixes"])
            time.sleep(0.5)
            says("shut out", rep, lambda said: said)
            rep.stop()
        """)
        env = os.environ | {"AWS_ENDPOINT_URL": mock_s3.endpoint, "MOCK_S3_PID": str(mock_s3.proc.pid), "LITEBUCKET_WORKER_PATH": str(self.worker)}
        app = subprocess.run([sys.executable, "-c", code, str(PKG_ROOT), str(self.db), self.prefix], capture_output=True, text=True, env=env, timeout=280)
        self.assertEqual(app.returncode, 0, app.stderr)
        said = dict(line.split(" | ") for line in app.stdout.splitlines())
        wanted = {
            "in the outage": "503", "after it": "^None$", "at the end": "^None True$",
            "one is refused": "t/refused: .*refusing to overwrite", "both fail": "503", "one is still refused": "t/refused: .*refusing to overwrite", "that one is gone": "^None$",
            "shut out": "/s: ",
        }
        self.assertEqual({what: pattern for what, pattern in wanted.items() if not re.search(pattern, said.get(what, "nothing"))}, {}, app.stdout)

    def test_it_says_why_nothing_is_uploaded_without_the_right_key(self) -> None:
        """Whoever starts it with another key than the backup has would never hear of it otherwise."""
        keys = [{"LITEBUCKET_ENCRYPTION_KEY": key * 32} for key in ("11", "22")]
        code = HEAD + textwrap.dedent("""
            app.execute("INSERT INTO t DEFAULT VALUES")
            wait_for(lambda s: s["total_syncs"] >= 1 or s["total_errors"] >= 3)
            print(rep.status()["last_error"], flush=True)
            rep.stop()
        """)

        def start(**env: str) -> subprocess.CompletedProcess:
            env = os.environ | {"LITEBUCKET_WORKER_PATH": str(self.worker)} | env
            command = [sys.executable, "-c", code, str(PKG_ROOT), str(self.db), self.prefix]
            return subprocess.run(command, capture_output=True, text=True, env=env, timeout=60)

        for env, why in ((keys[0], None), ({}, "no key is set here"), (keys[1], "the key that is set here doesn't open it"), (keys[0], None)):
            app = start(**env)
            self.assertEqual(app.returncode, 0, app.stderr)
            if why is None:
                self.assertEqual((app.stdout, app.stderr), ("None\n", ""))
            else:
                self.assertIn(f"NOTHING IS UPLOADED for '{self.prefix}': this backup is encrypted, and {why}", app.stdout)
                self.assertEqual(app.stderr, f"[litebucket] {app.stdout}", "once, and the same as in last_error")

    def test_it_names_options_without_effect_and_a_stderr_that_nobody_reads_stops_nothing(self) -> None:
        options = '"checkpoint_page": "secret", "compact_every": 6, "compact_every_txids": 5, "force_overwrite": True, "replace_larger_backup": True, "interval_ms": 50'
        head = HEAD.replace('"interval_ms": 50', options).replace('"prefix": prefix', '"prefix": prefix, "tenant_key": "secret"')
        code = head.replace("import litebucket", "import litebucket\nsignal.signal(signal.SIGPIPE, signal.SIG_DFL)") + textwrap.dedent("""
            app.execute("INSERT INTO t DEFAULT VALUES")
            rep.stop()
        """)
        for kind in ("read", "full", "nobody reads"):
            with self.subTest(kind):
                self.db.unlink(missing_ok=True)
                self.prefix = f"py-worker/{uuid.uuid4()}"
                log = self.tmp / "stderr"
                reader, stderr = os.pipe()
                if kind == "read":
                    os.close(stderr)
                    stderr = os.open(log, os.O_CREAT | os.O_WRONLY)
                elif kind == "full":
                    os.set_blocking(stderr, False)
                    with contextlib.suppress(BlockingIOError):
                        while True:
                            os.write(stderr, b"." * 4096)
                    os.set_blocking(stderr, True)
                else:
                    os.close(reader)
                app = subprocess.run(
                    [sys.executable, "-c", code, str(PKG_ROOT), str(self.db), self.prefix], stderr=stderr, timeout=200,
                    env=os.environ | {"LITEBUCKET_WORKER_PATH": str(self.worker)},
                )
                os.close(stderr)
                if kind != "nobody reads":
                    os.close(reader)
                self.assertEqual(app.returncode, 0)
                self.assertEqual(self.rows(), ([(1,)], [(1,)]))
                if kind == "read":
                    said = log.read_text()
                    for part in ('"compact_every_txids" has no effect, as before. "compact_every" counts', '"force_overwrite" has no effect',
                                 '"replace_larger_backup" (--force-overwrite) is on', '"checkpoint_page", dbs[0]."tenant_key"'):
                        self.assertIn(part, said)
                    self.assertEqual((said.count("\n"), said.count("secret")), (4, 0), said)

    def test_it_ends_with_the_app_although_a_forked_child_lives_on(self) -> None:
        app = self.app("""
            wait_for(lambda s: s["total_syncs"] >= 1)
            if os.fork() == 0:
                rep.stop()  # What an exit hook does. The replicator is the parent's.
                os._exit(0)
            child = os.fork()
            if child == 0:
                time.sleep(60)  # It never touches the replicator, but it has the pipe.
                os._exit(0)
            time.sleep(0.5)
            assert rep.status()["running"], "a forked child stopped its parent's replicator"
            print(child, flush=True)
            os.kill(os.getpid(), signal.SIGKILL)
        """)
        assert app.stdout is not None
        child = int(app.stdout.readline())
        self.addCleanup(os.kill, child, signal.SIGKILL)
        app.wait()
        app.stdout.close()
        self.assert_no_worker_is_left()
        os.kill(child, 0)  # still there

    def test_a_second_one_waits_until_the_first_has_ended(self) -> None:
        first = self.app("""
            wait_for(lambda s: s["total_syncs"] >= 1)
            print("ready", flush=True)
            time.sleep(60)
        """)
        assert first.stdout is not None
        first.stdout.readline()
        real, self.db = self.db, self.tmp / "link.sqlite3"
        self.db.symlink_to(real)  # It's the same database.
        second = self.app("""
            time.sleep(0.5)
            print(rep.status()["waiting_for_lock"], flush=True)
            wait_for(lambda s: not s["waiting_for_lock"] and s["active_databases"] == 1)
            app.execute("INSERT INTO t DEFAULT VALUES")
            s = rep.stop()
            print(s["total_errors"], s["fenced_prefixes"], flush=True)
        """)
        assert second.stdout is not None
        self.assertEqual(second.stdout.readline(), "True\n")
        first.kill()
        first.wait()
        first.stdout.close()
        self.assertEqual(second.communicate(timeout=60)[0], "0 []\n")
        local, cloud = self.rows()
        self.assertEqual((local, cloud), ([(1,)], [(1,)]))

    def test_killed_and_started_again_at_once_there_are_never_two(self) -> None:
        for _ in range(10):
            app = self.app("""
                print("up", flush=True)
                while True:
                    app.execute("INSERT INTO t DEFAULT VALUES")
                    time.sleep(0.002)
            """)
            assert app.stdout is not None
            app.stdout.readline()
            time.sleep(0.15)
            app.kill()
            app.wait()
            app.stdout.close()
        app = self.app("""
            wait_for(lambda s: not s["waiting_for_lock"] and s["active_databases"] == 1)
            app.execute("INSERT INTO t DEFAULT VALUES")
            s = rep.stop()
            print(s["total_errors"], s["fenced_prefixes"], s["last_error"], flush=True)
        """)
        out, _ = app.communicate(timeout=60)
        self.assertEqual(out, "0 [] None\n")
        self.assert_no_worker_is_left()
        local, cloud = self.rows()
        self.assertGreater(len(local), 10)
        self.assertEqual(local, cloud)

    @unittest.skipUnless(sys.platform == "linux", "only Linux says which limit another process has")
    def test_the_worker_may_open_more_files_and_the_app_keeps_its_limit(self) -> None:
        app = self.app("""
            wait_for(lambda s: s["total_syncs"] >= 1)
            print("ready", flush=True)
            sys.stdin.readline()
            rep.stop()
        """, stdin=subprocess.PIPE, preexec_fn=lambda: resource.setrlimit(resource.RLIMIT_NOFILE, (256, 512)))
        assert app.stdout is not None
        self.assertEqual(app.stdout.readline(), "ready\n")
        [worker] = self.workers()
        limits = [resource.prlimit(pid, resource.RLIMIT_NOFILE) for pid in (app.pid, worker)]
        app.communicate("\n")
        self.assertEqual(limits, [(256, 512), (512, 512)])

    def test_a_killed_worker_is_started_again_without_being_asked(self) -> None:
        log = self.tmp / "stderr"
        with log.open("w") as stderr:
            app = self.app("""
                import threading
                app.execute("PRAGMA wal_autocheckpoint = 20")
                wait_for(lambda s: s["total_syncs"] >= 1)
                before = rep.status()
                go_on = True
                threading.Thread(target=lambda: (sys.stdin.readline(), globals().update(go_on=False))).start()
                print("writing", flush=True)
                while go_on:
                    app.execute("INSERT INTO t DEFAULT VALUES")
                    time.sleep(0.001)
                print(app.execute("SELECT count(*) FROM t").fetchone()[0], flush=True)
                sys.stdin.readline()
                s = rep.status()
                assert s["running"] and s["total_syncs"] >= before["total_syncs"], (before, s)
                wait_for(lambda s: not s["last_error"])
                s = rep.status()
                print(s["worker_restarts"], s["total_errors"], s["last_error"], flush=True)
                os.kill(os.getpid(), signal.SIGKILL)
            """, stderr=stderr, stdin=subprocess.PIPE)
            assert app.stdout is not None and app.stdin is not None
            self.assertEqual(app.stdout.readline(), "writing\n")
            for _ in range(3):
                time.sleep(0.3)
                before = self.written()
                self.wait_until(lambda: self.written() > before + 5, "the app doesn't write any more")
                [pid] = self.workers()
                os.kill(pid, signal.SIGKILL)
                self.wait_until(lambda: self.workers().keys() - {pid}, "nobody started it again")
            app.stdin.write("stop writing\n")
            app.stdin.flush()
            written = int(app.stdout.readline())
            # The app still hasn't asked, and is alive.
            self.wait_until(lambda: len(self.rows()[1]) == written, "acknowledged rows are not in the backup")
            self.assertEqual(app.communicate("status\n", timeout=120)[0], "3 3 None\n")
        self.assertEqual(log.read_text().count("litebucket-worker ended: signal: 9"), 3, log.read_text())
        self.assert_no_worker_is_left()
        local, cloud = self.rows()
        self.assertEqual(local, cloud)

    def test_a_worker_that_was_started_again_is_an_error_until_its_first_good_pass(self) -> None:
        mock_s3 = MockS3Process()
        self.addCleanup(mock_s3.close)
        self.addCleanup(mock_s3.proc.send_signal, signal.SIGCONT)
        with mock.patch.dict(os.environ, AWS_ENDPOINT_URL=mock_s3.endpoint):
            app = self.app("""
                wait_for(lambda s: s["total_syncs"] >= 1)
                print("ready", flush=True)
                sys.stdin.readline()
                wait_for(lambda s: s["worker_restarts"] == 1 and s["running"])
                print(rep.status()["last_error"], flush=True)
                sys.stdin.readline()
                wait_for(lambda s: not s["last_error"])
                s = rep.status()
                print(s["worker_restarts"], s["total_errors"], s["last_error"], flush=True)
                rep.stop()
            """, stdin=subprocess.PIPE)
        self.addCleanup(app.kill)
        assert app.stdout is not None and app.stdin is not None
        self.assertEqual(app.stdout.readline(), "ready\n")
        [pid] = self.workers()
        mock_s3.proc.send_signal(signal.SIGSTOP)  # the bucket falls silent
        os.kill(pid, signal.SIGKILL)
        app.stdin.write("ask\n")
        app.stdin.flush()
        self.assertEqual(app.stdout.readline(), "litebucket-worker died and was started again\n")
        mock_s3.proc.send_signal(signal.SIGCONT)
        self.assertEqual(app.communicate("ask again\n", timeout=120)[0], "1 1 None\n")

    def test_stopped_while_the_worker_is_dead_it_still_uploads_the_last_commit(self) -> None:
        for n in range(1, 6):
            app = self.app("""
                wait_for(lambda s: s["total_syncs"] >= 1)
                print("ready", flush=True)
                sys.stdin.readline()
                app.execute("INSERT INTO t DEFAULT VALUES")
                s = rep.stop()
                print(s["running"], s["finished"], flush=True)
                time.sleep(1.5)  # longer than the pause before it would be started again
                print("still here", flush=True)
                sys.stdin.readline()
            """, stdin=subprocess.PIPE)
            assert app.stdout is not None and app.stdin is not None
            app.stdout.readline()
            [pid] = self.workers()
            os.kill(pid, signal.SIGKILL)
            app.stdin.write("go\n")
            app.stdin.flush()
            self.assertEqual(app.stdout.readline(), "False True\n")
            local, cloud = self.rows()
            self.assertEqual((len(local), local), (n, cloud))
            self.assertEqual(app.stdout.readline(), "still here\n")
            self.assertEqual(self.workers(), {}, "started again after the app has stopped it")
            app.communicate("end\n")

    def test_a_worker_that_cannot_be_started_again_is_an_error_on_stderr(self) -> None:
        log = self.tmp / "stderr"
        with log.open("w") as stderr:
            app = self.app("""
                wait_for(lambda s: s["total_syncs"] >= 1)
                print("ready", flush=True)
                sys.stdin.readline()
                s = rep.status()
                print(s["running"], s["last_error"], flush=True)
                sys.stdin.readline()
                wait_for(lambda s: s["running"])
            """, stderr=stderr, stdin=subprocess.PIPE)
            assert app.stdout is not None and app.stdin is not None
            app.stdout.readline()
            self.worker.rename(self.tmp / "away")
            [pid] = self.workers()
            os.kill(pid, signal.SIGKILL)
            time.sleep(4)
            # After 0.5, 1.5 and 3.5 seconds, not in a tight loop.
            self.assertEqual(log.read_text().count("NOTHING IS BACKED UP: cannot start"), 3, log.read_text())
            app.stdin.write("status\n")
            app.stdin.flush()
            self.assertEqual(app.stdout.readline(), "False litebucket-worker died and is being started again\n")
            (self.tmp / "away").rename(self.worker)
            app.communicate("go\n", timeout=30)
        self.assertEqual(app.returncode, 0, log.read_text())

    def test_a_worker_that_hangs_blocks_no_status(self) -> None:
        app = self.app("""
            import threading
            wait_for(lambda s: s["total_syncs"] >= 1)
            before = rep.status()
            print("ready", flush=True)
            sys.stdin.readline()
            other_db = db + "-other"
            sqlite3.connect(other_db).execute("PRAGMA journal_mode = WAL").connection.close()
            other = litebucket.start_replicator({"dbs": [{"path": other_db, "prefix": prefix + "-other"}], "interval_ms": 50})
            def timed(call):
                start = time.time()
                return call(), time.time() - start
            first = []
            asking = threading.Thread(target=lambda: first.append(timed(rep.status)))
            asking.start()
            time.sleep(0.5)
            for call in (other.status, other.stop):
                s, took = timed(call)
                assert s["total_errors"] == 0 and took < 5, (s, took)
            assert asking.is_alive(), "the worker is frozen, but it answered"
            asking.join(20)
            assert first, "status waits for a worker that hangs"
            [(s, took)] = first
            assert 9 < took < 15 and s["last_error"] == "litebucket-worker does not answer", (s, took)
            assert s["total_syncs"] >= before["total_syncs"] and s["running"], (before, s)
            s, took = timed(rep.status)
            assert took < 5 and s["last_error"] == "litebucket-worker does not answer", (s, took)
            app.execute("INSERT INTO t DEFAULT VALUES")
            print("asked", flush=True)
            s = rep.stop()  # The worker goes on, and first answers the status from before.
            print(s["finished"], s["running"], s["last_error"], flush=True)
        """, stdin=subprocess.PIPE)
        assert app.stdout is not None and app.stdin is not None
        app.stdout.readline()
        [pid] = self.workers()
        os.kill(pid, signal.SIGSTOP)
        self.addCleanup(subprocess.run, ["kill", "-CONT", str(pid)], stderr=subprocess.DEVNULL)
        app.stdin.write("go\n")
        app.stdin.flush()
        line = app.stdout.readline()
        time.sleep(0.5)
        os.kill(pid, signal.SIGCONT)
        self.assertEqual((line, app.communicate(timeout=30)[0]), ("asked\n", "True False None\n"))
        local, cloud = self.rows()
        self.assertEqual((local, cloud), ([(1,)], [(1,)]))

    def test_a_child_forked_while_a_status_waits_does_not_wait(self) -> None:
        app = self.app("""
            import threading, warnings
            warnings.simplefilter("ignore")
            wait_for(lambda s: s["total_syncs"] >= 1)
            print("ready", flush=True)
            sys.stdin.readline()
            asking = threading.Thread(target=rep.status)
            asking.start()
            time.sleep(0.5)
            assert asking.is_alive(), "the worker is stopped, but it answered"
            child = os.fork()
            if child == 0:
                for call in (rep.status, rep.stop):
                    try: call()
                    except RuntimeError: pass  # it has no replicator
                os._exit(0)
            end = time.time() + 10
            while os.waitpid(child, os.WNOHANG) == (0, 0):
                if time.time() > end:
                    os.kill(child, signal.SIGKILL)
                    print("the child waits for its parent's status", flush=True)
                    os._exit(1)
                time.sleep(0.02)
            print("child ended", flush=True)
            asking.join()
            print(rep.status()["running"], flush=True)
        """, stdin=subprocess.PIPE)
        assert app.stdout is not None and app.stdin is not None
        app.stdout.readline()
        [pid] = self.workers()
        os.kill(pid, signal.SIGSTOP)
        self.addCleanup(subprocess.run, ["kill", "-CONT", str(pid)], stderr=subprocess.DEVNULL)
        app.stdin.write("go\n")
        app.stdin.flush()
        line = app.stdout.readline()
        os.kill(pid, signal.SIGCONT)
        self.assertEqual((line, app.communicate(timeout=30)[0]), ("child ended\n", "True\n"))

    def test_a_worker_that_cannot_start_is_an_error(self) -> None:
        app = sqlite3.connect(self.db)
        app.execute("PRAGMA journal_mode = WAL")
        config = {"dbs": [{"path": str(self.db), "prefix": self.prefix}]}
        os.environ["LITEBUCKET_WORKER_PATH"] = str(self.tmp / "missing")
        self.addCleanup(os.environ.pop, "LITEBUCKET_WORKER_PATH")
        with self.assertRaisesRegex(RuntimeError, "cannot start .*missing.*litebucket replicate"):
            litebucket.start_replicator(config)
        with self.assertRaisesRegex(RuntimeError, "cannot start .*missing"):
            litebucket.LocalBranchRepo.init(self.db)

        # Some installers drop the mode. That is repaired.
        worker = self.tmp / "litebucket-worker"
        shutil.copy(Path(litebucket.library_path()).with_name("litebucket-worker"), worker)
        worker.chmod(0o644)
        os.environ["LITEBUCKET_WORKER_PATH"] = str(worker)
        litebucket.LocalBranchRepo.init(self.db)
        app.close()

    @unittest.skipUnless(sys.platform == "linux", "Linux counts what a process reads")
    def test_a_check_reads_large_pieces(self) -> None:
        app = sqlite3.connect(self.db)
        app.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, x BLOB)")
        app.executemany("INSERT INTO t (x) VALUES (?)", [(bytes(1000),)] * 8000)
        app.commit()
        app.close()
        repo, _ = litebucket.LocalBranchRepo.init(self.db)
        rev = repo.checkpoint()["rev_id"]

        def reads() -> int:  # by this process and its children that have ended
            return int(re.search(r"syscr: (\d+)", Path("/proc/self/io").read_text())[1])

        before = reads()
        self.assertTrue(repo.verify(rev)["ok"])
        self.assertLess(reads() - before, 1000, f"for {self.db.stat().st_size // 4096} pages")

    def test_a_restored_database_is_backed_up_while_the_app_writes_without_a_pause(self) -> None:
        app = self.app("""
            wait_for(lambda s: s["total_syncs"] >= 1)
            rep.stop()
            new = db + "-new"
            rep = litebucket.start_replicator({"dbs": [{"path": new, "prefix": prefix}], "interval_ms": 50, "auto_restore": True})
            wait_for(lambda s: os.path.exists(new))
            app = sqlite3.connect(new, timeout=20, isolation_level=None)  # It never asks for WAL.
            print(app.execute("PRAGMA journal_mode").fetchone()[0], flush=True)
            while True: app.execute("INSERT INTO t DEFAULT VALUES")
        """)
        self.addCleanup(app.communicate)
        self.addCleanup(app.kill)
        assert app.stdout is not None
        mode = app.stdout.readline()

        def rows_in_the_backup() -> int:
            cloud = litebucket.open_database(self.prefix, read_only=True, disk_cache_mb=0)
            count = cloud.execute("SELECT count(*) FROM t").fetchone()[0]
            cloud.close()
            return count

        for _ in range(5):
            before, end = rows_in_the_backup(), time.time() + 5
            while rows_in_the_backup() == before:
                self.assertLess(time.time(), end, "the backup stands still while the app writes")
        self.assertIsNone(app.poll(), "the app has to be still writing")
        self.assertEqual(mode, "wal\n")

    def test_a_damaged_backup_is_not_restored(self) -> None:
        app = self.app("""
            app.execute("CREATE TABLE other (v)")
            wait_for(lambda s: s["total_syncs"] >= 1)
            time.sleep(0.5)
            app.execute("PRAGMA writable_schema = ON")  # Both tables in the same page.
            app.execute("UPDATE sqlite_schema SET rootpage = (SELECT rootpage FROM sqlite_schema WHERE name = 't')")
            rep.stop()
            new = db + "-new"
            rep = litebucket.start_replicator({"dbs": [{"path": new, "prefix": prefix}], "auto_restore": True})
            wait_for(lambda s: s["finished"])
            print(os.path.exists(new), os.path.exists(new + ".damaged"), rep.status()["last_error"], flush=True)
        """)
        out, _ = app.communicate(timeout=60)
        self.assertRegex(out, f"^False True auto-restore .*'{self.prefix}' is damaged.*litebucket pull --prefix {self.prefix} --txid")


if __name__ == "__main__":
    unittest.main()
