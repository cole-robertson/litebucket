import asyncio
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest import mock
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

PKG_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PKG_ROOT))

import litebucket
from litebucket.middleware import WriteForwardingMiddleware, validate_peer_origin


class MockS3Process:
    """Spawn the existing Node mock_s3.mjs HTTP server in a child process (zero extra test code)."""

    def __init__(self) -> None:
        mock_script = PKG_ROOT.parent.parent / "node" / "litebucket" / "test" / "mock_s3.mjs"
        self.proc = subprocess.Popen(
            ["node", str(mock_script)],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        assert self.proc.stdout is not None
        line = self.proc.stdout.readline().strip()
        if not line.startswith("READY "):
            raise RuntimeError(f"mock_s3.mjs failed to start: {line}")
        self.endpoint = line[len("READY ") :].strip()

    def close(self) -> None:
        self.proc.terminate()
        try:
            self.proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            self.proc.kill()


def first_sync(rep: litebucket.ReplicatorHandle) -> None:
    """A cold start can take a while."""
    end = time.time() + 20
    while (rep.status() or {})["total_syncs"] < 1:
        assert time.time() < end, rep.status()
        time.sleep(0.02)


class TestLiteBucketPython(unittest.TestCase):
    mock_s3: MockS3Process

    @classmethod
    def setUpClass(cls) -> None:
        cls.mock_s3 = MockS3Process()
        os.environ["LITEBUCKET_BUCKET"] = "py-test-bucket"
        os.environ["AWS_ACCESS_KEY_ID"] = "testkey"
        os.environ["AWS_SECRET_ACCESS_KEY"] = "testsecret"
        os.environ["AWS_REGION"] = "us-east-1"
        os.environ["AWS_ENDPOINT_URL"] = cls.mock_s3.endpoint
        os.environ["AWS_USE_PATH_STYLE_ENDPOINT"] = "true"
        litebucket.load()

    @classmethod
    def tearDownClass(cls) -> None:
        cls.mock_s3.close()

    def test_a_shared_cache_never_mixes_up_databases(self) -> None:
        run = uuid.uuid4()

        def connect(name: str, **options: object) -> sqlite3.Connection:
            options = {"vfs": "litebucket", "cache": "shared", "sync": "strict", **options}
            uri = f"file:{name}?" + "&".join(f"{key}={value}" for key, value in options.items())
            return sqlite3.connect(uri, uri=True, isolation_level=None)

        def names(conn: sqlite3.Connection) -> list[str]:
            return [name for (name,) in conn.execute("SELECT name FROM t ORDER BY 1")]

        a, b = (connect("main", prefix=f"py-shared/{run}/{tenant}") for tenant in "ab")
        for conn, tenant in ((a, "a"), (b, "b")):
            conn.execute("CREATE TABLE t (name)")
            conn.execute("INSERT INTO t VALUES (?)", (tenant,))
        self.assertEqual([names(a), names(b)], [["a"], ["b"]])
        a.execute(f"ATTACH 'file:main?vfs=litebucket&cache=shared&prefix=py-shared/{run}/b' AS other")
        self.assertEqual(a.execute("SELECT name FROM other.t").fetchall(), [("b",)])

        old = connect("main", prefix=f"py-shared/{run}/a", pin_txid=1)
        with self.assertRaises(sqlite3.OperationalError):
            old.execute("INSERT INTO t VALUES ('into an old state')")
        self.assertEqual(names(a), ["a"])

        # With the same address, the cache is shared: this one sees a row that isn't committed.
        same = connect("main", prefix=f"py-shared/{run}/b")
        same.execute("PRAGMA read_uncommitted = 1")
        b.execute("BEGIN")
        b.execute("INSERT INTO t VALUES ('open')")
        self.assertEqual(names(same), ["b", "open"])
        b.execute("ROLLBACK")
        for conn in (a, b, old, same):
            conn.close()

    def test_a_flush_reports_a_lost_commit_as_its_own_error(self) -> None:
        prefix = f"py-lost/{uuid.uuid4()}"
        options = {"sync": "batched", "batch_interval_ms": 60000, "disk_cache_mb": 0}
        conn = sqlite3.connect(litebucket.database_uri(prefix, **options), uri=True)
        conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)")
        conn.commit()
        litebucket.flush_staged(prefix)
        # Another process writes first, so this one's next commit can't be uploaded.
        rival = (
            "import litebucket, sqlite3, sys; litebucket.load(); "
            "c = sqlite3.connect(litebucket.database_uri(sys.argv[1], sync='strict', disk_cache_mb=0), uri=True); "
            "c.execute('INSERT INTO t VALUES (1000)'); c.commit()"
        )
        subprocess.run([sys.executable, "-c", rival, prefix], check=True, cwd=PKG_ROOT)
        conn.execute("INSERT INTO t VALUES (1)")
        conn.commit()

        with self.assertRaisesRegex(litebucket.LostCommitError, "^LITEBUCKET_LOST_COMMIT: "):
            litebucket.flush_staged(prefix)
        with self.assertRaisesRegex(sqlite3.OperationalError, "^LITEBUCKET_LOST_COMMIT: ") as raised:
            conn.execute("PRAGMA litebucket_flush")
        self.assertNotRegex(str(raised.exception), "(?i)busy|locked|412")
        conn.close()

    def test_a_writer_without_the_lease_is_told_when_somebody_has_one(self) -> None:
        prefix = f"py-lease/{uuid.uuid4()}"
        first = litebucket.open_database(prefix)
        first.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)")
        first.close()
        # Every connection reads, or commits twice. There is one warning per process at most.
        script = (
            "import litebucket, sys\n"
            "for _ in range(2):\n"
            "    c = litebucket.open_database(sys.argv[1], **eval(sys.argv[2]))\n"
            "    c.execute('SELECT count(*) FROM t').fetchone()\n"
            "    for _ in range(int(sys.argv[3])):\n"
            "        c.execute('INSERT INTO t DEFAULT VALUES'); c.commit()\n"
            "    c.close()\n"
        )

        args = [sys.executable, "-c", script, prefix]

        def warnings(commits: int, **options: object) -> int:
            command = [*args, repr(options), str(commits)]
            done = subprocess.run(command, check=True, cwd=PKG_ROOT, capture_output=True, text=True)
            return done.stderr.count("set LITEBUCKET_WRITE_LEASE=1 here too, or commits can be lost")

        self.assertEqual(warnings(2), 0, "nobody has the lease")
        app = litebucket.open_database(prefix, sync="batched", write_lease=True)
        app.execute("INSERT INTO t DEFAULT VALUES")
        app.commit()
        self.assertEqual(warnings(0), 0, "it only reads")
        self.assertEqual(warnings(2), 1)
        # Nobody reads its stderr any more. That must not fail the commit.
        read_end, write_end = os.pipe()
        os.close(read_end)
        subprocess.run([*args, "{}", "2"], check=True, cwd=PKG_ROOT, stderr=write_end)
        os.close(write_end)
        self.assertEqual(warnings(2, write_lease=True), 0)
        app.close()

    def test_uri_builder_and_url_parser(self) -> None:
        self.assertEqual(
            litebucket.database_uri("app/main", sync="strict", ram_cache_mb=64),
            "file:app/main?vfs=litebucket&sync=strict&ram_cache_mb=64",
        )
        self.assertEqual(
            litebucket.parse_database_url("litebucket://prod/main?sync=strict#frag"),
            "file:prod/main?vfs=litebucket&sync=strict",
        )
        self.assertIsNone(litebucket.parse_database_url("sqlite:///local.db"))
        with self.assertRaises(ValueError):
            litebucket.database_uri("../escape")

    def test_a_uri_opens_exactly_the_txid_it_names(self) -> None:
        prefix = f"py-pin/{uuid.uuid4()}"
        db = litebucket.open_database(prefix, sync="strict")
        db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)")
        for _ in range(3):
            db.execute("INSERT INTO t DEFAULT VALUES")
            db.commit()
        db.close()

        def rows(pin_txid: object) -> int:
            conn = litebucket.open_database(prefix, pin_txid=pin_txid)
            try:
                return conn.execute("SELECT count(*) FROM t").fetchone()[0]
            finally:
                conn.close()

        self.assertEqual([rows(txid) for txid in (2, 3, 4)], [1, 2, 3])
        # Not the newest version without a word: neither for a number that is too high nor for a typo.
        for wrong in (5, 999, "3x"):
            with self.assertRaises(Exception, msg=wrong):
                rows(wrong)

    def test_overlay_session_and_speculative_runner(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "base.sqlite3"
            base = sqlite3.connect(source)
            base.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)")
            base.close()
            session = litebucket.OverlaySession.create(root / "one+two.lbo", source)
            session.checkpoint("start")
            c = session.connect()
            c.execute("INSERT INTO t VALUES (1)")
            c.commit()
            c.close()
            self.assertEqual(session.diff()["logical"]["row_diffs"][0]["table"], "t")
            child = session.fork(root / "child.lbo")
            session.rewind("start")
            c = session.connect()
            self.assertEqual(c.execute("SELECT * FROM t").fetchall(), [])
            c.close()
            c = child.connect()
            self.assertEqual(c.execute("SELECT * FROM t").fetchall(), [(1,)])
            c.close()
            litebucket.SpeculativeRunner(session).run(
                sys.executable, "-c",
                "import sys, os; assert os.environ['DATABASE_URL'] == sys.argv[1]; "
                "assert os.environ['LITEBUCKET_SPECULATIVE'] == '1'", session.url,
            )
            base = sqlite3.connect(source)
            self.assertEqual(base.execute("SELECT * FROM t").fetchall(), [])
            base.close()

    def test_a_question_without_an_answer_says_why(self) -> None:
        for port in (7, 9):  # nobody is there
            with mock.patch.dict(os.environ, AWS_ENDPOINT_URL=f"http://127.0.0.1:{port}"):
                with self.assertRaisesRegex(RuntimeError, f"http://127.0.0.1:{port}/"):
                    litebucket.prefix_exists("tenants/acme/main")

    def test_cloud_vfs_strict_crud_cow_branch_metrics_doctor_shred(self) -> None:
        prefix = f"py-vfs/{uuid.uuid4()}"
        self.assertFalse(litebucket.prefix_exists(prefix))

        conn = litebucket.open_database(prefix, sync="strict", disk_cache_mb=0)
        conn.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT NOT NULL)")
        conn.executemany("INSERT INTO docs (body) VALUES (?)", [("a",), ("b",), ("c",)])
        conn.commit()

        tx1 = litebucket.effective_txid(prefix)
        self.assertGreaterEqual(tx1, 2)
        self.assertTrue(litebucket.prefix_exists(prefix))

        # 1-PUT virtual CoW branch + strict isolation
        branch_pfx = f"py-vfs/branch-{uuid.uuid4()}"
        br = litebucket.branch(prefix, branch_pfx)
        self.assertTrue(br.get("ok"))

        br_conn = litebucket.open_database(branch_pfx, sync="strict", disk_cache_mb=0)
        self.assertEqual(br_conn.execute("SELECT COUNT(*) FROM docs").fetchone()[0], 3)
        br_conn.execute("INSERT INTO docs (body) VALUES ('branch-only')")
        br_conn.commit()
        self.assertEqual(br_conn.execute("SELECT COUNT(*) FROM docs").fetchone()[0], 4)
        self.assertEqual(conn.execute("SELECT COUNT(*) FROM docs").fetchone()[0], 3)

        self.assertIn("litebucket_", litebucket.prometheus_metrics())
        self.assertTrue(litebucket.doctor().get("ok"))

        br_conn.close()
        conn.close()
        shred = litebucket.shred_prefix(branch_pfx)
        self.assertGreaterEqual(shred["deleted_objects"], 1)

    def test_multiprocess_python_distributed_load(self) -> None:
        prefix = f"py-mp/{uuid.uuid4()}"
        child_a = f"""
import sys
sys.path.insert(0, {str(PKG_ROOT)!r})
import litebucket
c = litebucket.open_database({prefix!r}, sync="strict", disk_cache_mb=0)
c.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
c.executemany("INSERT INTO t (v) VALUES (?)", [(f"a-{{i}}",) for i in range(40)])
c.commit()
c.close()
"""
        r_a = subprocess.run([sys.executable, "-c", child_a], capture_output=True, text=True, check=False)
        self.assertEqual(r_a.returncode, 0, r_a.stderr)

        child_b = f"""
import sys, json
sys.path.insert(0, {str(PKG_ROOT)!r})
import litebucket
c = litebucket.open_database({prefix!r}, sync="strict", disk_cache_mb=0)
before = c.execute("SELECT COUNT(*) FROM t").fetchone()[0]
c.executemany("INSERT INTO t (v) VALUES (?)", [(f"b-{{i}}",) for i in range(10)])
c.commit()
after = c.execute("SELECT COUNT(*) FROM t").fetchone()[0]
c.close()
print(json.dumps({{"before": before, "after": after}}))
"""
        r_b = subprocess.run([sys.executable, "-c", child_b], capture_output=True, text=True, check=False)
        self.assertEqual(r_b.returncode, 0, r_b.stderr)
        data = json.loads(r_b.stdout.strip())
        self.assertEqual(data["before"], 40)
        self.assertEqual(data["after"], 50)

    def test_a_failed_commit_never_becomes_ok_later(self) -> None:
        """Default options, two processes, and a program that does not roll back."""
        run = """
import sys, litebucket
conn = litebucket.open_database(sys.argv[1])
if sys.argv[2:]:
    conn.execute("INSERT INTO t VALUES (?)", (sys.argv[2],))
    conn.commit()
print(",".join(row[0] for row in conn.execute("SELECT v FROM t ORDER BY v")))
"""

        def other_process(*args: str) -> str:
            env = {**os.environ, "PYTHONPATH": str(PKG_ROOT)}
            res = subprocess.run([sys.executable, "-c", run, *args], capture_output=True, text=True, env=env)
            self.assertEqual(res.returncode, 0, res.stderr)
            return res.stdout.strip()

        for repeat_commit in (True, False):
            with self.subTest(repeat_commit=repeat_commit):
                prefix = f"failed-commit-{uuid.uuid4().hex}"
                conn = litebucket.open_database(prefix)
                conn.execute("CREATE TABLE t (v TEXT)")
                conn.commit()
                conn.execute("INSERT INTO t VALUES ('first')")
                other_process(prefix, "other")
                with self.assertRaisesRegex(sqlite3.OperationalError, "database is locked"):
                    conn.commit()
                if repeat_commit:
                    with self.assertRaises(sqlite3.OperationalError):
                        conn.commit()
                said_ok = ["other"]
                for value in ("second", "third"):
                    try:
                        conn.execute("INSERT INTO t VALUES (?)", (value,))
                        conn.commit()
                        said_ok.append(value)
                    except sqlite3.OperationalError:
                        pass
                self.assertEqual(other_process(prefix), ",".join(said_ok))
                self.assertIn("third", said_ok)
                conn.close()

    def test_in_process_gear1_wal_replicator_and_restart_resume(self) -> None:
        tmpdir = Path(tempfile.mkdtemp(prefix="lb-py-wal-"))
        try:
            db_path = tmpdir / "app.sqlite3"
            prefix = f"py-wal/{uuid.uuid4()}"
            local = sqlite3.connect(str(db_path))
            local.execute("PRAGMA journal_mode = WAL")
            local.execute("CREATE TABLE logs (id INTEGER PRIMARY KEY, msg TEXT)")
            local.executemany("INSERT INTO logs (msg) VALUES (?)", [(f"m-{i}",) for i in range(20)])
            local.commit()

            with litebucket.start_replicator(
                {"dbs": [{"path": str(db_path), "prefix": prefix}], "interval_ms": 50}
            ) as rep:
                first_sync(rep)
                st = rep.status()
                self.assertIsNotNone(st)
                assert st is not None
                self.assertGreaterEqual(st["total_syncs"], 1)
                local.execute("INSERT INTO logs (msg) VALUES ('final-before-stop')")
                local.commit()

            # Persisted WAL position bookmark must exist!
            self.assertTrue(Path(f"{db_path}-litebucket-pos.json").is_file())

            # Write while replicator stopped -> restart resumes incrementally!
            local.execute("INSERT INTO logs (msg) VALUES ('during-restart')")
            local.commit()
            with litebucket.start_replicator(
                {"dbs": [{"path": str(db_path), "prefix": prefix}], "interval_ms": 50}
            ) as rep:
                first_sync(rep)
            local.close()

            # Seamless Gear 1 -> Gear 2 Cloud VFS read verifies all 22 rows!
            cloud = litebucket.open_database(prefix, read_only=True, disk_cache_mb=0)
            self.assertEqual(cloud.execute("SELECT COUNT(*) FROM logs").fetchone()[0], 22)
            cloud.close()
        finally:
            shutil.rmtree(tmpdir, ignore_errors=True)

    def test_the_app_keeps_its_locks_beside_the_replicator_and_branch_calls(self) -> None:
        """SQLite's locks belong to the process. If LiteBucket opened the app's database in the app's
        process, closing it there would drop them, and other processes would overwrite its commits."""

        def other_process(db: Path, code: str) -> str:
            head = "import sqlite3, sys\nc = sqlite3.connect(sys.argv[1], timeout=0, isolation_level=None)\n"
            run = subprocess.run([sys.executable, "-c", head + code, str(db)], capture_output=True, text=True, check=True)
            return run.stdout.strip()

        read = "print(c.execute('SELECT count(*) FROM t').fetchone()[0]); c.close()"
        write = "try: c.execute('BEGIN IMMEDIATE'); print('wrote')\nexcept sqlite3.OperationalError: print('refused')"

        def replicate(db: Path) -> litebucket.ReplicatorHandle:
            rep = litebucket.start_replicator({"dbs": [{"path": str(db), "prefix": f"py-locks/{uuid.uuid4()}"}], "interval_ms": 50})
            first_sync(rep)
            return rep

        with tempfile.TemporaryDirectory(prefix="lb-py-locks-") as tmp:
            os.environ["LITEBUCKET_DISK_CACHE_DIR"] = str(Path(tmp) / "cache")
            self.addCleanup(os.environ.pop, "LITEBUCKET_DISK_CACHE_DIR")
            for beside in ("nothing", "a replicator", "a branch call", "an overlay on it"):
                with self.subTest(beside=beside):
                    db = Path(tmp) / f"{beside.replace(' ', '-')}.sqlite3"
                    app = sqlite3.connect(db, isolation_level=None)
                    app.execute("PRAGMA journal_mode = WAL")
                    app.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)")
                    if beside == "a replicator":
                        replicate(db).stop()
                    if beside == "a branch call":
                        litebucket.LocalBranchRepo.init(db)
                    if beside == "an overlay on it":
                        overlay = f"file:local?vfs=litebucket&overlay={tmp}/o.lbo&overlay_create=1&base={db}"
                        mounted = sqlite3.connect(overlay, uri=True)
                        self.assertEqual(mounted.execute("SELECT count(*) FROM t").fetchone()[0], 0)
                        mounted.close()
                    # Another process comes and goes. It must not take itself for the last one.
                    self.assertEqual(other_process(db, read), "0")
                    for _ in range(5):
                        app.execute("INSERT INTO t DEFAULT VALUES")
                    self.assertEqual(other_process(db, read), "5", "the app's commits are lost")

                    rep = replicate(db) if beside == "a replicator" else None
                    app.execute("BEGIN IMMEDIATE")
                    app.execute("INSERT INTO t DEFAULT VALUES")
                    if rep:
                        rep.stop()
                    self.assertEqual(other_process(db, write), "refused", "two writers at the same time")
                    app.execute("COMMIT")
                    self.assertEqual(other_process(db, read), "6")
                    app.close()

    def test_overlay_requests_stay_local(self) -> None:
        from unittest.mock import patch
        calls = []

        async def app(scope, receive, send):
            calls.append(scope["method"])

        middleware = WriteForwardingMiddleware(app, owner_resolver=lambda _: self.fail("unexpected owner lookup"))
        with patch.dict(os.environ, DATABASE_URL="litebucket://prod?overlay=/tmp/work.lbo"):
            asyncio.run(middleware({"type": "http", "method": "POST"}, None, None))
        self.assertEqual(calls, ["POST"])

    def test_asgi_write_forwarding_middleware_and_failover(self) -> None:
        self.assertIsNone(validate_peer_origin("http://169.254.169.254/latest"))
        self.assertEqual(validate_peer_origin("http://127.0.0.1:8000"), "http://127.0.0.1:8000")

        prefix = f"py-asgi/{uuid.uuid4()}"
        db = litebucket.open_database(prefix, sync="strict", disk_cache_mb=0)
        db.execute("CREATE TABLE notes (id INTEGER PRIMARY KEY, text TEXT)")
        db.commit()

        # Spin up a tiny HTTP Primary server that writes to the same S3 prefix
        class PrimaryHandler(BaseHTTPRequestHandler):
            def log_message(self, *_: object) -> None:
                pass

            def do_POST(self) -> None:
                length = int(self.headers.get("Content-Length", "0"))
                payload = json.loads(self.rfile.read(length).decode("utf-8"))
                pconn = litebucket.open_database(prefix, sync="strict", disk_cache_mb=0)
                pconn.execute("INSERT INTO notes (text) VALUES (?)", (payload["text"],))
                pconn.commit()
                tx = litebucket.effective_txid(prefix)
                pconn.close()
                if payload["text"] == "too slow":
                    time.sleep(2.5)
                    return  # Nobody waits for the answer any more. Sending it fails, and says so in the middle of a later test.
                if payload["text"] == "dies while it answers":
                    self.send_response(201)
                    self.send_header("Content-Length", "100")
                    self.end_headers()
                    self.wfile.write(b"half")
                    return
                resp = json.dumps({"writtenBy": "primary"}).encode("utf-8")
                self.send_response(201)
                self.send_header("Content-Type", "application/json")
                self.send_header("X-LiteBucket-Txid", str(tx))
                self.send_header("Content-Length", str(len(resp)))
                self.end_headers()
                self.wfile.write(resp)

        primary_srv = ThreadingHTTPServer(("127.0.0.1", 0), PrimaryHandler)
        primary_url = f"http://127.0.0.1:{primary_srv.server_address[1]}"
        t = threading.Thread(target=primary_srv.serve_forever, daemon=True)
        t.start()

        async def local_app(scope: dict, receive: object, send: object) -> None:
            if scope["method"] == "POST":
                msg = await receive()  # type: ignore[operator]
                payload = json.loads(msg["body"].decode("utf-8"))
                db.execute("INSERT INTO notes (text) VALUES (?)", (payload["text"],))
                db.commit()
                body = json.dumps({"writtenBy": "standby-failover"}).encode("utf-8")
                await send({"type": "http.response.start", "status": 201, "headers": []})  # type: ignore[operator]
                await send({"type": "http.response.body", "body": body})  # type: ignore[operator]
            else:
                cnt = db.execute("SELECT COUNT(*) FROM notes").fetchone()[0]
                body = json.dumps({"count": cnt}).encode("utf-8")
                await send({"type": "http.response.start", "status": 200, "headers": []})  # type: ignore[operator]
                await send({"type": "http.response.body", "body": body})  # type: ignore[operator]

        owner_box = [primary_url]
        mw = WriteForwardingMiddleware(
            local_app,
            prefix=prefix,
            forward_secret="py-cluster-secret",
            owner_resolver=lambda _: owner_box[0],
            timeout_secs=1.5,
        )

        async def run_asgi(method: str, path: str, body: bytes = b"", headers: list | None = None):
            sent = []
            body_delivered = False

            async def recv():
                nonlocal body_delivered
                if not body_delivered:
                    body_delivered = True
                    return {"type": "http.request", "body": body, "more_body": False}
                return {"type": "http.request", "body": b"", "more_body": False}

            async def send(msg):
                sent.append(msg)

            scope = {"type": "http", "method": method, "path": path, "query_string": b"", "headers": headers or []}
            await mw(scope, recv, send)
            status = sent[0]["status"]
            hdrs = sent[0]["headers"]
            resp_body = b"".join(m.get("body", b"") for m in sent[1:])
            return status, hdrs, resp_body

        # 1. POST to Standby forwards to Primary and stamps `_lb_txid` cookie
        st1, hdrs1, b1 = asyncio.run(run_asgi("POST", "/notes", json.dumps({"text": "via-primary"}).encode()))
        self.assertEqual(st1, 201)
        self.assertEqual(json.loads(b1)["writtenBy"], "primary")
        cookie_hdr = next(v for k, v in hdrs1 if k == b"set-cookie").decode("latin-1").split(";")[0]

        # 2. GET with `_lb_txid` cookie sees row immediately on Standby!
        st2, _, b2 = asyncio.run(run_asgi("GET", "/notes", headers=[(b"cookie", cookie_hdr.encode("latin-1"))]))
        self.assertEqual(st2, 200)
        self.assertEqual(json.loads(b2)["count"], 1)

        # 3. The Primary has written, but its answer is missing. Written here as well, the row would be there twice.
        for text, error in (("too slow", 504), ("dies while it answers", 502)):
            status, _, body = asyncio.run(run_asgi("POST", "/notes", json.dumps({"text": text}).encode()))
            self.assertEqual((status, b"may have been done" in body), (error, True), text)
            litebucket.catch_up_prefix(prefix)
            rows = db.execute("SELECT count(*) FROM notes WHERE text = ?", (text,)).fetchone()[0]
            self.assertEqual(rows, 1, text)
        db.execute("DELETE FROM notes WHERE id > 1")
        db.commit()

        # 4. Shut down Primary -> it can't be reached, so the next POST is done on the Standby
        primary_srv.shutdown()
        primary_srv.server_close()
        st3, _, b3 = asyncio.run(run_asgi("POST", "/notes", json.dumps({"text": "after-failover"}).encode()))
        self.assertEqual(st3, 201)
        self.assertEqual(json.loads(b3)["writtenBy"], "standby-failover")
        self.assertEqual(db.execute("SELECT COUNT(*) FROM notes").fetchone()[0], 2)
        db.close()

    def test_adapters_sqlalchemy_creator_agent_checkpoint_store_and_ttl_gc(self) -> None:
        from litebucket.adapters import (
            AgentCheckpointStore,
            django_database_config,
            sqlalchemy_creator,
        )

        base_prefix = f"py-adapters/{uuid.uuid4().hex[:8]}"

        # 1. SQLAlchemy creator & Django config helper
        creator = sqlalchemy_creator(base_prefix, sync="strict", disk_cache_mb=0)
        conn = creator()
        conn.execute("CREATE TABLE memory (id INTEGER PRIMARY KEY, fact TEXT NOT NULL)")
        conn.execute("INSERT INTO memory VALUES (1, 'sky is blue')")
        conn.commit()
        conn.execute("PRAGMA litebucket_compact")
        conn.close()

        dj = django_database_config(base_prefix, sync="strict")
        self.assertEqual(dj["ENGINE"], "django.db.backends.sqlite3")
        self.assertIn("vfs=litebucket", dj["NAME"])

        # 2. AgentCheckpointStore: speculative sandbox auto-shreds on exception & leaves base clean!
        store = AgentCheckpointStore(base_prefix, default_ttl_seconds=60)
        with self.assertRaises(RuntimeError):
            with store.branch_sandbox("bad-step") as (sconn, spfx):
                sconn.execute("DELETE FROM memory")
                sconn.commit()
                self.assertTrue(litebucket.prefix_exists(spfx))
                raise RuntimeError("hallucinated tool call")

        self.assertFalse(litebucket.prefix_exists(store.sandbox_prefix("bad-step")))

        # Verify base memory intact
        verify = litebucket.connect(base_prefix, sync="strict", disk_cache_mb=0)
        self.assertEqual(verify.execute("SELECT COUNT(*) FROM memory").fetchone()[0], 1)
        verify.close()

        # 3. 1-second TTL checkpoint -> wait 1.15s -> reap_expired() shreds it cleanly!
        cp = store.save_checkpoint("for one second", ttl_seconds=1)
        self.assertTrue(litebucket.prefix_exists(cp["prefix"]))
        time.sleep(1.15)
        gc = store.reap_expired()
        self.assertEqual(gc["expired_branches"], 1)
        self.assertEqual(gc["reaped_prefixes"], [cp["prefix"]])
        self.assertFalse(litebucket.prefix_exists(cp["prefix"]))

        # 4. Git-for-SQLite: save_checkpoint -> speculative write -> diff(tables) -> set_ttl(None) -> atomic promote!
        cp2 = store.save_checkpoint("a good step", ttl_seconds=60)
        parent_txid = cp2["report"]["source_txid"]
        bconn = store.open_branch(cp2["prefix"])
        bconn.execute("INSERT INTO memory VALUES (2, 'promoted')")
        bconn.commit()
        bconn.close()

        ttl_rep = store.set_ttl(cp2["prefix"], None)
        self.assertTrue(ttl_rep["persistent"])

        diff_rep = store.diff(cp2["prefix"], include_tables=True)
        self.assertTrue(diff_rep["is_virtual_descendant"])
        self.assertEqual(diff_rep["changed_tables"][0]["table"], "memory")
        self.assertEqual(diff_rep["changed_tables"][0]["row_delta"], 1)

        promo = store.promote(cp2["prefix"], expect_parent_txid=parent_txid, shred_after=True)
        self.assertEqual(promo["new_target_txid"], parent_txid + 1)
        self.assertFalse(litebucket.prefix_exists(cp2["prefix"]))

        verify2 = litebucket.connect(base_prefix, sync="strict", disk_cache_mb=0)
        self.assertEqual(verify2.execute("SELECT COUNT(*) FROM memory").fetchone()[0], 2)
        verify2.close()

        # 5. Parallel AI agent 3-way merge + row-level diff + conflict fail-closed & branch-wins!
        cp_a = store.save_checkpoint("parallel-a", ttl_seconds=60)
        cp_b = store.save_checkpoint("agent b", ttl_seconds=60)
        ca = store.open_branch(cp_a["prefix"])
        ca.execute("INSERT INTO memory VALUES (3, 'from-agent-a')")
        ca.commit()
        ca.close()
        cb = store.open_branch(cp_b["prefix"])
        cb.execute("INSERT INTO memory VALUES (4, 'from-agent-b')")
        cb.execute("UPDATE memory SET fact = 'updated-by-b' WHERE id = 1")
        cb.commit()
        cb.close()

        rdiff = store.diff(cp_b["prefix"], include_tables=True, include_rows=True)
        self.assertEqual(rdiff["row_diffs"][0]["inserted"], 1)
        self.assertEqual(rdiff["row_diffs"][0]["modified"], 1)

        m_a = store.merge(cp_a["prefix"], shred_after=True)
        self.assertEqual(m_a["mode"], "fast_forward")
        self.assertTrue(m_a["applied"])

        m_b = store.merge(cp_b["prefix"], shred_after=True)
        self.assertEqual(m_b["mode"], "three_way")
        self.assertTrue(m_b["applied"])
        self.assertEqual(m_b["conflicts"], [])

        verify3 = litebucket.connect(base_prefix, sync="strict", disk_cache_mb=0)
        rows = dict(verify3.execute("SELECT id, fact FROM memory ORDER BY id").fetchall())
        verify3.close()
        self.assertEqual(rows, {1: "updated-by-b", 2: "promoted", 3: "from-agent-a", 4: "from-agent-b"})

    def test_local_branch_repo_contextvars_column_merge_and_data_prs_offline(self) -> None:
        from litebucket.adapters import (
            branch_context,
            current_branch,
            defer_side_effect,
            open_scoped_database,
        )

        tmpdir = tempfile.mkdtemp(prefix="litebucket-py-local-")
        try:
            db_path = Path(tmpdir) / "app.sqlite3"
            seed = sqlite3.connect(str(db_path))
            seed.execute("PRAGMA journal_mode = WAL")
            seed.execute(
                "CREATE TABLE deals (id INTEGER PRIMARY KEY, stage TEXT NOT NULL, owner TEXT NOT NULL, amount INT NOT NULL)"
            )
            seed.execute("INSERT INTO deals VALUES (1, 'lead', 'alice', 500)")
            seed.commit()
            seed.close()

            repo, _ = litebucket.LocalBranchRepo.init(db_path)
            repo.branch("agent-sales", ttl_seconds=3600)

            with branch_context("agent-sales"):
                self.assertEqual(current_branch(), "agent-sales")
                bconn = open_scoped_database(repo)
                bconn.execute("UPDATE deals SET stage = 'won', amount = 900 WHERE id = 1")
                defer_side_effect(bconn, "notify_crm", {"deal_id": 1})
                bconn.commit()
                bconn.close()
            self.assertEqual(current_branch(), "main")

            # Disjoint column edit on main row id=1
            mconn = repo.connect("main")
            mconn.execute("UPDATE deals SET owner = 'carol' WHERE id = 1")
            mconn.commit()
            mconn.close()

            pr = repo.create_pr("agent-sales", title="Close deal #1", author="sales-agent")
            self.assertEqual(pr["status"], "open")

            merged = repo.merge_pr(
                pr["id"],
                granularity="column",
                validate_sql=["SELECT COUNT(*) FROM deals WHERE amount <= 0"],
                shred_after=True,
            )
            self.assertTrue(merged["applied"])
            self.assertEqual(merged["columns_merged"], 1)

            chk = repo.connect("main")
            self.assertEqual(
                chk.execute("SELECT stage, owner, amount FROM deals WHERE id = 1").fetchone(),
                ("won", "carol", 900),
            )
            self.assertEqual(
                chk.execute("SELECT kind FROM _litebucket_outbox").fetchall(),
                [("notify_crm",)],
            )
            chk.close()
        finally:
            shutil.rmtree(tmpdir, ignore_errors=True)

    def test_connect_never_creates_a_missing_branch(self) -> None:
        tmpdir = tempfile.mkdtemp(prefix="litebucket-py-missing-")
        try:
            db_path = Path(tmpdir) / "new #1 100%?.sqlite3"  # a new plain path is still created, by init
            repo, _ = litebucket.LocalBranchRepo.init(db_path)
            self.assertTrue(db_path.exists())
            repo.branch("work")
            for name in ("work", "main"):
                conn = repo.connect(name, timeout=1.0, isolation_level=None)
                conn.execute(f"CREATE TABLE t_{name} (id INTEGER)")
                conn.close()
                file = Path(repo.branch_path(name))
                self.assertTrue(file.exists())
                file.unlink()
                with self.assertRaises(sqlite3.OperationalError):
                    repo.connect(name)
                self.assertFalse(file.exists(), f"an empty {name} was created")
        finally:
            shutil.rmtree(tmpdir, ignore_errors=True)


if __name__ == "__main__":
    unittest.main()
