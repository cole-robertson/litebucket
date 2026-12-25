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
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest import mock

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

    def test_uri_builder_and_url_parser(self) -> None:
        self.assertEqual(
            litebucket.database_uri("app/main", sync="strict", ram_cache_mb=64),
            "file:app/main?vfs=litebucket&sync=strict&ram_cache_mb=64&shared=1",
        )
        self.assertEqual(
            litebucket.parse_database_url("litebucket://prod/main?sync=strict#frag"),
            "file:prod/main?vfs=litebucket&sync=strict&shared=1",
        )
        self.assertIsNone(litebucket.parse_database_url("sqlite:///local.db"))
        with self.assertRaises(ValueError):
            litebucket.database_uri("../escape")
        for own in ({"pin_txid": 7}, {"overlay": "/tmp/a.lbo"}, {"read_only": True}):
            self.assertNotIn("shared", litebucket.database_uri("a", **own))
        self.assertIn("shared=0", litebucket.database_uri("a", shared=False))
        with mock.patch.dict(os.environ, LITEBUCKET_SHARED_POOL="0"):
            self.assertNotIn("shared", litebucket.database_uri("a"))

    def test_strict_connections_share_a_view_only_with_the_same_guarantees(self) -> None:
        prefix = f"py-shared/{uuid.uuid4()}"

        def views(*option_sets: dict) -> int:
            conns = [litebucket.open_database(prefix, sync="strict", **o) for o in option_sets]
            try:
                for conn in conns:
                    conn.execute("SELECT count(*) FROM sqlite_master").fetchone()
                return litebucket.prometheus_metrics().count(f'litebucket_current_txid{{prefix="{prefix}"}}')
            finally:
                for conn in conns:
                    conn.close()

        seed = litebucket.open_database(prefix, sync="strict")
        seed.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
        seed.commit()
        seed.close()
        self.assertEqual(views({}, {}, {"disk_cache_mb": 0}), 1)
        self.assertEqual(views({}, {"isolated": 1}), 2)
        # One asked for current reads, one for a lease. Neither may silently get the other's view.
        now = {"refresh_ms": 0}
        self.assertEqual(
            views(now, {"refresh_ms": 50}, {**now, "write_lease": 1}, {**now, "auto_refresh": 0}), 4
        )

    def test_shared_strict_view_is_not_reachable_with_another_key(self) -> None:
        prefix = f"py-shared-key/{uuid.uuid4()}"
        with mock.patch.dict(os.environ, LITEBUCKET_ENCRYPTION_KEY="11" * 32):
            owner = litebucket.open_database(prefix, sync="strict")
            owner.execute("CREATE TABLE secret (v TEXT)")
            owner.execute("INSERT INTO secret VALUES ('x')")
            owner.commit()
        try:
            with mock.patch.dict(os.environ, LITEBUCKET_ENCRYPTION_KEY="22" * 32):
                with self.assertRaises(sqlite3.Error):
                    other = litebucket.open_database(prefix, sync="strict")
                    other.execute("SELECT v FROM secret").fetchone()
        finally:
            owner.close()

    def test_shared_strict_threads_readers_and_attach(self) -> None:
        prefix = f"py-shared-rw/{uuid.uuid4()}"
        first = litebucket.open_database(prefix, sync="strict")
        first.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, who INTEGER)")
        first.commit()
        errors: list[Exception] = []

        def write(who: int) -> None:
            try:
                conn = litebucket.open_database(prefix, sync="strict")
                conn.execute("PRAGMA busy_timeout = 120000")  # SQLite's wait is not fair
                for _ in range(10):
                    conn.execute("INSERT INTO t (who) VALUES (?)", (who,))
                    conn.commit()
                    mine = conn.execute("SELECT count(*) FROM t WHERE who = ?", (who,)).fetchone()[0]
                    if mine != _ + 1:
                        raise AssertionError(f"writer {who} saw {mine} of its own rows")
                conn.close()
            except Exception as exc:  # noqa: BLE001
                errors.append(exc)

        threads = [threading.Thread(target=write, args=(i,)) for i in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(errors, [])
        self.assertEqual(first.execute("SELECT count(*) FROM t").fetchone()[0], 40)
        # A read-only connection sees every commit at once and cannot write. It has its own view, so
        # its open read does not hold up a commit.
        ro = litebucket.open_database(prefix, sync="strict", read_only=True)
        first.execute("INSERT INTO t (who) VALUES (9)")
        first.commit()
        self.assertEqual(ro.execute("SELECT count(*) FROM t").fetchone()[0], 41)
        with self.assertRaises(sqlite3.OperationalError):
            ro.execute("INSERT INTO t (who) VALUES (1)")
        ro.rollback()  # leave the transaction Python opened for that INSERT
        reading = ro.execute("SELECT id FROM t")
        reading.fetchone()
        first.execute("INSERT INTO t (who) VALUES (9)")
        first.commit()  # in a shared view this would fail: the reader never lets go
        reading.close()
        # ATTACH opens a second database with its own view; one transaction can write to both.
        first.execute("ATTACH DATABASE ? AS other", (litebucket.database_uri(f"{prefix}-b", sync="strict"),))
        first.execute("CREATE TABLE other.log (n INTEGER)")
        first.execute("INSERT INTO other.log SELECT count(*) FROM main.t")
        first.commit()
        other = litebucket.open_database(f"{prefix}-b", sync="strict")
        self.assertEqual(other.execute("SELECT n FROM log").fetchone()[0], 42)
        # The connection that rolls back must not disturb what the others see.
        first.execute("DELETE FROM t")
        first.rollback()
        self.assertEqual(ro.execute("SELECT count(*) FROM t").fetchone()[0], 42)
        for conn in (other, ro, first):
            conn.close()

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
                time.sleep(0.25)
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
            ):
                time.sleep(0.2)
            local.close()

            # Seamless Gear 1 -> Gear 2 Cloud VFS read verifies all 22 rows!
            cloud = litebucket.open_database(prefix, read_only=True, disk_cache_mb=0)
            self.assertEqual(cloud.execute("SELECT COUNT(*) FROM logs").fetchone()[0], 22)
            cloud.close()
        finally:
            shutil.rmtree(tmpdir, ignore_errors=True)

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

        # 3. Shut down Primary -> next POST fails over to Standby locally with zero 502!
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
        cp = store.save_checkpoint("step-1", ttl_seconds=1)
        self.assertTrue(litebucket.prefix_exists(cp["prefix"]))
        time.sleep(1.15)
        gc = store.reap_expired()
        self.assertEqual(gc["expired_branches"], 1)
        self.assertEqual(gc["reaped_prefixes"], [cp["prefix"]])
        self.assertFalse(litebucket.prefix_exists(cp["prefix"]))

        # 4. Git-for-SQLite: save_checkpoint -> speculative write -> diff(tables) -> set_ttl(None) -> atomic promote!
        cp2 = store.save_checkpoint("step-2", ttl_seconds=60)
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
        cp_b = store.save_checkpoint("parallel-b", ttl_seconds=60)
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


if __name__ == "__main__":
    unittest.main()
