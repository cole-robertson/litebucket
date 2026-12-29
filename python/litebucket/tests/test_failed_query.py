"""A query in a transaction needs rows from the bucket, and gets an error. If the app catches it and goes on, all of its transaction is saved, or nothing.

SQLite ended the transaction. Python then began a new one before the next INSERT, so commit() said OK, and only the second half was saved."""

import contextlib
import os
import signal
import sqlite3
import sys
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import litebucket
from test_litebucket import MockS3Process

ALL = "SELECT id, length(x) FROM cold"


class TestFailedQuery(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.mock_s3 = MockS3Process()
        cls.addClassCleanup(cls.mock_s3.close)
        os.environ.update(
            LITEBUCKET_BUCKET="py-failed-query", AWS_ACCESS_KEY_ID="testkey", AWS_SECRET_ACCESS_KEY="testsecret",
            AWS_REGION="us-east-1", AWS_ENDPOINT_URL=cls.mock_s3.endpoint, AWS_USE_PATH_STYLE_ENDPOINT="true",
        )
        litebucket.load()

    def connect(self, name: str, isolation_level: "str | None", shared: bool = False, **options: int) -> sqlite3.Connection:
        uri = litebucket.database_uri(name, **{"sync": "strict", "disk_cache_mb": 0, "readahead": 8, "warmup": "off", **options})
        return sqlite3.connect(uri + ("&cache=shared" if shared else ""), uri=True, isolation_level=isolation_level)

    def is_away(self) -> bool:
        try:
            with urllib.request.urlopen(self.mock_s3.endpoint):
                return False
        except urllib.error.HTTPError as e:
            return e.code == 503

    def set_away(self, away: bool) -> None:
        self.mock_s3.proc.send_signal(signal.SIGUSR2)
        while self.is_away() != away:
            time.sleep(0.01)

    @contextlib.contextmanager
    def every_request_fails(self):
        self.set_away(True)
        try:
            yield
        finally:
            self.set_away(False)

    def a_large_table(self) -> str:
        name = f"py/{uuid.uuid4().hex[:12]}"
        db = self.connect(name, None)
        db.execute("CREATE TABLE log(id INTEGER PRIMARY KEY)")
        db.execute("CREATE TABLE cold(id INTEGER PRIMARY KEY, x)")
        db.execute("WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 500) INSERT INTO cold SELECT i, randomblob(3000) FROM n")
        db.close()
        return name

    def test_half_a_transaction_is_never_saved(self) -> None:
        # Python begins a transaction by itself, or the app does it.
        for isolation_level in ("", None):
            for end, saved in (("COMMIT", [1, 2]), ("ROLLBACK", [])):
                with self.subTest(isolation_level=isolation_level, end=end):
                    name = self.a_large_table()
                    db = self.connect(name, isolation_level)
                    if isolation_level is None:
                        db.execute("BEGIN")
                    db.execute("INSERT INTO log VALUES (1)")
                    with self.every_request_fails():
                        with self.assertRaisesRegex(sqlite3.OperationalError, "^interrupted$"):
                            db.execute(ALL).fetchall()
                        self.assertIn("503", litebucket.last_error() or "")
                    self.assertTrue(db.in_transaction)
                    self.assertEqual(len(db.execute(ALL).fetchall()), 500)
                    db.execute("INSERT INTO log VALUES (2)")
                    db.execute(end)
                    db.close()
                    other = self.connect(name, None)
                    self.assertEqual([id for (id,) in other.execute("SELECT id FROM log ORDER BY id")], saved)
                    other.close()

    def test_an_error_between_two_rows_is_never_the_end_of_them(self) -> None:
        name = self.a_large_table()
        for in_memory in (0, 250, 499):
            for how in ("fetchall", "for"):
                with self.subTest(in_memory=in_memory, how=how):
                    db = self.connect(name, None, readahead=1)
                    db.execute("BEGIN")
                    db.execute(f"SELECT sum(length(x)) FROM (SELECT x FROM cold LIMIT {in_memory})").fetchall()
                    rows = []
                    with self.every_request_fails():
                        with self.assertRaisesRegex(sqlite3.OperationalError, "^interrupted$"):
                            if how == "fetchall":
                                db.execute(ALL).fetchall()
                            for row in db.execute(ALL):
                                rows.append(row)
                    self.assertLess(len(rows), 500)
                    self.assertEqual(len(db.execute(ALL).fetchall()), 500)
                    db.close()

    def test_a_copy_beside_an_open_query_has_every_page_or_fails(self) -> None:
        # After "locked", Python's backup() goes on. SQLite had left out the page that was missing, and backup() said nothing.
        name = self.a_large_table()
        with tempfile.TemporaryDirectory() as folder, contextlib.closing(sqlite3.connect(f"file:{folder}/copy.db?vfs=unix", uri=True)) as copy:
            db = self.connect(name, None)
            db.backup(copy)  # yesterday's
            db.execute("UPDATE cold SET x = 'today ' || id")
            db.close()
            db = self.connect(name, None)
            db.execute("BEGIN")
            query = db.execute(ALL)
            query.fetchone()
            again = threading.Timer(1, self.set_away, [False])
            self.set_away(True)
            again.start()
            try:
                with self.assertRaisesRegex(sqlite3.OperationalError, "^interrupted$"):
                    db.backup(copy)
            finally:
                again.join()
            self.assertTrue(db.in_transaction)
            db.backup(copy)
            rows = "SELECT * FROM cold ORDER BY id"
            self.assertEqual(copy.execute(rows).fetchall(), db.execute(rows).fetchall())
            db.close()

    def test_only_a_query_in_a_transaction_leaves_it_open(self) -> None:
        """What the library asks the app's own SQLite, one case for each question."""
        name = self.a_large_table()
        db = self.connect(name, None)
        db.execute("CREATE INDEX by_x ON cold(x)")
        db.execute("CREATE VIRTUAL TABLE docs USING fts5(text)")
        db.executemany("INSERT INTO docs VALUES (?)", [(f"word{i} " * 2000,) for i in range(9)])
        db.close()
        half = "SELECT sum(length(x)) FROM cold WHERE id < 200"
        cases = (
            # It gives rows, but it writes, and some of its rows are written by then.
            ("a statement that writes", ["BEGIN", "INSERT INTO log VALUES (1)", half], "UPDATE cold SET x = 'half' RETURNING id", False),
            # For SQLite, this one only reads. It has to look first where each open query is, also one of another connection with the same cache.
            ("back to a savepoint", ["BEGIN", "INSERT INTO log VALUES (1)", "SAVEPOINT s", "INSERT INTO log VALUES (2)"], "ROLLBACK TO s", False),
            # These read with a second statement, and the one that failed can have been in the middle of a write.
            ("a search", ["SELECT rowid FROM docs", "BEGIN", "INSERT INTO log VALUES (1)"], "SELECT count(text) FROM docs WHERE docs MATCH 'word7'", False),
            ("a function that writes and reads", ["BEGIN", "INSERT INTO log VALUES (1)"], "SELECT transfer()", False),
            ("a query beside another one", ["BEGIN", "INSERT INTO log VALUES (1)"], ALL, False),
            ("a query alone", ["BEGIN", "INSERT INTO log VALUES (1)"], ALL, True),
            ("no transaction", [], ALL, None),
        )
        for what, before, sql, stays in cases:
            with self.subTest(what):
                writes = what == "a statement that writes"
                shared = what == "back to a savepoint"
                db = self.connect(name, None, shared, cache_pages=4096 if writes else 4)

                def transfer() -> None:
                    db.execute("INSERT INTO log VALUES (2)")
                    db.execute(ALL).fetchall()
                    db.execute("INSERT INTO log VALUES (3)")

                db.create_function("transfer", 0, transfer)
                for statement in before:
                    db.execute(statement).fetchall()
                if what in ("back to a savepoint", "a query beside another one"):
                    beside = self.connect(name, None, shared, cache_pages=4) if shared else db
                    query = beside.execute("SELECT x FROM cold INDEXED BY by_x WHERE x > '' ORDER BY x")
                    query.fetchmany(3)
                if not writes:
                    # Hardly anything of what comes next is in memory.
                    db.execute("SELECT sum(length(x)) FROM cold NOT INDEXED").fetchall()
                    db.execute("PRAGMA shrink_memory")
                with self.every_request_fails():
                    with self.assertRaisesRegex(sqlite3.OperationalError, "^interrupted$" if stays else "raised exception$" if "transfer" in sql else "^disk I/O error$"):
                        db.execute(sql).fetchall()
                self.assertEqual(db.in_transaction, bool(stays))
                with contextlib.suppress(sqlite3.OperationalError):
                    db.execute("COMMIT")
                db.close()
                other = self.connect(name, None)
                self.assertEqual(other.execute("SELECT count(*), (SELECT count(*) FROM cold WHERE length(x) = 3000) FROM log").fetchone(), (1 if stays else 0, 500))
                other.execute("DELETE FROM log")
                other.close()

    def test_a_write_that_fails_does_not_damage_a_full_text_index(self) -> None:
        # FTS5 reads how many texts and words there are, and gets an error. The next write of the connection saved "none".
        name = f"py/{uuid.uuid4().hex[:12]}"
        db = self.connect(name, None)
        db.execute("BEGIN")
        db.execute("CREATE TABLE cold(id INTEGER PRIMARY KEY, x)")
        db.execute("WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 500) INSERT INTO cold SELECT i, randomblob(3000) FROM n")
        db.execute("CREATE VIRTUAL TABLE docs USING fts5(text)")
        db.executemany("INSERT INTO docs VALUES (?)", [("some words",)] * 5)
        db.execute("COMMIT")
        db.close()
        db = self.connect(name, None, readahead=1, cache_pages=4)
        db.execute("PRAGMA cache_size = 5")
        # FTS5 has read its numbers when it opened the table. Now they aren't in memory any more, but the texts are.
        for sql in ("SELECT * FROM docs", "SELECT sum(length(x)) FROM cold", "SELECT * FROM docs_content", "BEGIN IMMEDIATE"):
            db.execute(sql).fetchall()
        with self.every_request_fails():
            with self.assertRaisesRegex(sqlite3.OperationalError, "^interrupted$"):
                db.execute("INSERT INTO docs VALUES ('one more')")
            self.assertIn("503", litebucket.last_error() or "")
        db.execute("INSERT INTO docs VALUES ('one more')")
        db.close()
        other = self.connect(name, None)
        self.assertEqual(other.execute("SELECT hex(block) FROM docs_data WHERE id = 1").fetchone(), ("060C",))  # 6 texts, 12 words
        other.execute("INSERT INTO docs(docs, rank) VALUES ('integrity-check', 1)")
        other.close()


if __name__ == "__main__":
    unittest.main()
