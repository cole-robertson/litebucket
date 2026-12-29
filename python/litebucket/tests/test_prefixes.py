"""The name of a database is taken exactly as it is, or refused, in every function that takes one."""

import asyncio
import contextlib
import enum
import hashlib
import hmac
import http.server
import inspect
import io
import itertools
import json
import os
import pathlib
import pickle
import re
import sqlite3
import sys
import tempfile
import socket
import threading
import time
import unittest
from unittest import mock

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))

import litebucket  # noqa: E402
from litebucket import adapters, database_uri, middleware, parse_database_url  # noqa: E402
from litebucket.adapters import AgentCheckpointStore  # noqa: E402

# The same lists in Python, Node and Ruby. The variable counts only for names that end like a file, and only in an address.
GO_ON = [
    "a", "a/b", "a b/c d", "A.b~c/d-e_f", "m\u00fcller/\u65e5\u672c", "a/b.db/c", "a/b.dbx", "...", "a/.b",
    "a/b:c@d+e"
]
NOT_IN_AN_ADDRESS = [
    "a#", "a;b", "a/b?", "a&b", "a%", "a%62"
]
END_LIKE_A_FILE = [
    "app.db", "data/app.db", "tenants/x.db", "tenants/X.SQLite", "a/.sqlite3"
]
SPACES = [
    "a ", " a", " a/b "
]
REFUSED = [
    "", " ", "/", "a/", "a//", "/a", "//a", "a//b", ".", "..", "./a", "./x.db", "../a", "a/.", "a/..",
    "a/./b", "a/../b", "/srv/app/db.sqlite3", "data/app.db/", "a\n", "\na", "a\r\n", "a\tb", "a\u0000",
    "a\u0000b", "a\u0085", "a\\b"
]
OUR_FOLDER = [
    "a/ltx/b", "a/ltx", "a/b/ltx/c/main", "a/snapshots/b", "a/snapshots", "a/branches", "_litebucket_overlay_pins",
    "_litebucket_overlay_pins/a"
]
NOT_OUR_FOLDER = [
    "ltx", "ltx/a", "snapshots", "snapshots/a", "branches", "branches/a", "tenants/branches/pr-7", "a/LTX/b", "a/ltx2/b", "a/x.ltx",
    "a/_litebucket_overlay_pins"
]
FILES_OF_ANOTHER = [
    "a/ltx", "a/b/snapshots", "a/branches", "a/ltx/b/snapshots"
]
NOT_TEXT = ["a\ud800", "\udc80", "a/\udc80/b"]
NONE = {name: "" for name in ("DATABASE_URL", "LITEBUCKET_PREFIX", "S3_PREFIX")}


class Reached(Exception):
    """The name has got as far as the library, or as SQLite."""


class Library:
    def __init__(self) -> None:
        self.got: list = []

    def __getattr__(self, function: str):
        def call(*args: object) -> int:
            self.got.append(b" ".join(arg for arg in args if isinstance(arg, bytes)))
            raise Reached(function)

        return call


def store() -> AgentCheckpointStore:
    return AgentCheckpointStore("base")


def local(name: str):
    return litebucket.OverlaySession.create("/tmp/x.lbo", name)


# Every function that takes a name, with one name that is right for all others.
EXACT = {
    "effective_txid": litebucket.effective_txid,
    "catch_up_to_txid": lambda name: litebucket.catch_up_to_txid(name, 1),
    "catch_up_prefix": litebucket.catch_up_prefix,
    "flush_staged": litebucket.flush_staged,
    "write_owner_addr": litebucket.write_owner_addr,
    "write_owner_addr_or_probe": litebucket.write_owner_addr_or_probe,
    "invalidate_cached_owner": litebucket.invalidate_cached_owner,
    "notify_remote_commit": lambda name: litebucket.notify_remote_commit(name, 1),
    "prefix_exists": litebucket.prefix_exists,
    "shred_prefix": litebucket.shred_prefix,
    "branch": lambda name: litebucket.branch(name, "ok"),
    "branch, a copy of": lambda name: litebucket.branch(name, "ok", copy=True),
    "branch, to": lambda name: litebucket.branch("ok", name, force=True),
    "branch, to a copy": lambda name: litebucket.branch("ok", name, copy=True),
    "gc_branches": litebucket.gc_branches,
    "diff_prefixes": lambda name: litebucket.diff_prefixes(name, "ok"),
    "diff_prefixes, with": lambda name: litebucket.diff_prefixes("ok", name),
    "merge_branch": lambda name: litebucket.merge_branch(name, "ok"),
    "merge_branch, into": lambda name: litebucket.merge_branch("ok", name),
    "promote_branch": lambda name: litebucket.promote_branch(name, "ok"),
    "promote_branch, onto": lambda name: litebucket.promote_branch("ok", name),
    "set_branch_ttl": litebucket.set_branch_ttl,
    "start_replicator": lambda name: litebucket.start_replicator({"dbs": [{"path": "a.db", "prefix": "ok"}, {"path": "b.db", "prefix": name}]}),
    "start_replicator, prefix_root": lambda name: litebucket.start_replicator({"tenants_dir": "t", "prefix_root": name}),
    "OverlaySession.create": lambda name: local("litebucket://" + name),
    "AgentCheckpointStore.save_checkpoint": lambda name: store().save_checkpoint("one", from_prefix=name),
    "AgentCheckpointStore.branch_sandbox": lambda name: store().branch_sandbox("one", from_prefix=name).__enter__(),
    "AgentCheckpointStore.diff": lambda name: store().diff(name),
    "AgentCheckpointStore.promote": lambda name: store().promote(name),
    "AgentCheckpointStore.merge": lambda name: store().merge(name),
    "AgentCheckpointStore.set_ttl": lambda name: store().set_ttl(name),
}
IN_AN_ADDRESS = {
    "database_uri": database_uri,
    "database_uri, pin_txid": lambda name: database_uri(name, pin_txid=1),
    "parse_database_url": lambda name: parse_database_url("litebucket://" + name),
    "open_database": litebucket.open_database,
    "sqlalchemy_creator": lambda name: adapters.sqlalchemy_creator(name)(),
    "django_database_config": lambda name: adapters.django_database_config(name)["NAME"],
    "AgentCheckpointStore": AgentCheckpointStore,
    "AgentCheckpointStore.open_branch": lambda name: store().open_branch(name),
}
# The base of a store isn't put into an address, only the places below it are. So it's `x/app.db` itself, whatever the variables say.
OPENS = {function: take for function, take in IN_AN_ADDRESS.items() if function != "AgentCheckpointStore"}
# Here an empty name has always meant that none is given, or that there is no such database.
MAY_BE_EMPTY = {
    "effective_txid", "catch_up_to_txid", "catch_up_prefix", "flush_staged", "write_owner_addr", "write_owner_addr_or_probe", "invalidate_cached_owner",
    "notify_remote_commit", "prefix_exists", "start_replicator, prefix_root", "AgentCheckpointStore.save_checkpoint", "AgentCheckpointStore.branch_sandbox",
}



def shreds(answer):
    """A library whose ``litebucket_shred`` gives this answer."""
    raw = json.dumps(answer).encode()

    def shred(_name, _others, buffer, _size):
        buffer._obj[: len(raw)] = raw
        return len(raw)

    return mock.Mock(**{"litebucket_shred.side_effect": shred})

class TestPrefixes(unittest.TestCase):
    def setUp(self) -> None:
        seen = mock.patch.object(litebucket, "_SEEN", set())
        seen.start()
        self.addCleanup(seen.stop)

    def outcome(self, take, name: str, variables: dict = {}):  # noqa: B006
        """What the library or SQLite gets, or the error if the name is refused before that."""
        library = Library()

        def opens(database: str, **_: object) -> None:
            library.got.append(database.encode())
            raise Reached(database)

        with (
            mock.patch.dict(os.environ, {**NONE, **variables}),
            mock.patch.object(litebucket, "_SEEN", set()),
            mock.patch("litebucket._lib", return_value=library),
            mock.patch("litebucket.load"),
            mock.patch("litebucket.adapters.load"),
            mock.patch("sqlite3.connect", opens),
        ):
            try:
                answer = take(name)
            except Reached:
                pass
            except ValueError as refused:
                self.assertEqual(library.got, [], "refused before anything happens")
                return refused
            else:
                library.got.append(str(getattr(answer, "base_prefix", answer)).encode())
        return library.got[0]

    def goes_on(self, functions: dict, names: list, variables: dict = {}) -> None:  # noqa: B006
        for (function, take), name in itertools.product(functions.items(), names):
            with self.subTest(function=function, name=name):
                got = self.outcome(take, name, variables)
                self.assertNotIsInstance(got, ValueError, str(got))
                self.assertTrue(name.encode() in got or json.dumps(name).encode()[1:-1] in got, got)

    def is_refused(self, functions: dict, names: list, why: str, variables: dict = {}) -> None:  # noqa: B006
        for (function, take), name in itertools.product(functions.items(), names):
            with self.subTest(function=function, name=ascii(name)):
                got = self.outcome(take, name, variables)
                self.assertIsInstance(got, ValueError, ascii(got))
                self.assertRegex(str(got), why)

    def test_every_function_takes_a_name_exactly_or_refuses_it(self) -> None:
        self.goes_on({**EXACT, **IN_AN_ADDRESS}, GO_ON + END_LIKE_A_FILE)
        self.goes_on(EXACT, NOT_IN_AN_ADDRESS)
        self.goes_on({function: take for function, take in EXACT.items() if function != "gc_branches"}, SPACES)
        refused = "^Invalid LiteBucket prefix .*refuse it, and don't change it$"
        address = {function: take for function, take in IN_AN_ADDRESS.items() if function != "parse_database_url"}
        self.is_refused(address, NOT_IN_AN_ADDRESS + SPACES, refused)
        for function, take in address.items():
            self.assertIsInstance(self.outcome(lambda _: take(None), ""), ValueError, function)
        self.is_refused({"parse_database_url": IN_AN_ADDRESS["parse_database_url"]}, ["a#", "a;b", "a&b", "a%", *SPACES], refused)
        root = "start_replicator, prefix_root"  # no customer chooses that
        names = {function: take for function, take in {**EXACT, **IN_AN_ADDRESS}.items() if function != root}
        self.is_refused(names, [name for name in REFUSED if name], refused)
        with contextlib.redirect_stderr(io.StringIO()):
            for name in [*REFUSED, *SPACES]:
                self.assertIn(f'"prefix_root": {json.dumps(name)}', self.outcome(EXACT[root], name).decode())
        # Nobody reads it without the folder of the customers.
        self.assertIn('"prefix_root": "../x"', self.outcome(lambda name: litebucket.start_replicator({"dbs": [], "prefix_root": name}), "../x").decode())
        self.is_refused({function: take for function, take in {**EXACT, **IN_AN_ADDRESS}.items() if function not in {*MAY_BE_EMPTY, "gc_branches"}}, [""], refused)
        self.is_refused({"gc_branches": litebucket.gc_branches}, [""], "it's empty. For the whole bucket, leave it out or pass None$")
        for function in MAY_BE_EMPTY:
            self.assertNotIsInstance(self.outcome(EXACT[function], ""), ValueError, function)
        self.assertIn(b"base", self.outcome(EXACT["AgentCheckpointStore.save_checkpoint"], ""))
        self.is_refused(names, NOT_TEXT, "it isn't valid text.*To go on with its database, write .encode")

    def test_a_clean_up_takes_no_space_at_either_end(self) -> None:
        # Here the library takes off every kind of space, and in no other function.
        clean_up = {"gc_branches": litebucket.gc_branches}
        for space in " \u00a0\u1680\u2000\u2001\u2002\u2003\u2004\u2005\u2006\u2007\u2008\u2009\u200a\u2028\u2029\u202f\u205f\u3000":
            self.is_refused(clean_up, [f"a/b{space}", f"{space}a/b", f"{space}{space}a/b "], r"begins or ends with a space\. .* it's 'a/b', the same database\. If a customer")
            self.is_refused(clean_up, [space], r"it's empty\.|with \.strip\(\)\. If a customer")
        self.goes_on(clean_up, ["a b", "a\u3000b", "a\ufeff", "a\u200b"])

    def test_a_part_that_is_the_librarys_own_folder(self) -> None:
        opens = {**{name: EXACT[name] for name in ("branch, to", "branch, to a copy", "merge_branch, into", "promote_branch, onto")}, **IN_AN_ADDRESS}
        for name in OUR_FOLDER:
            self.is_refused(opens, [name], f"^Invalid LiteBucket prefix '{name}': LiteBucket keeps files of its own under '.*', .* copy it, .* litebucket\\.branch\\('{name}', 'another/name', copy=True\\)")
        # Copying from there and a backup go on.
        self.goes_on({name: take for name, take in EXACT.items() if name not in {*opens, "shred_prefix"}}, OUR_FOLDER)
        self.goes_on({**EXACT, **IN_AN_ADDRESS}, NOT_OUR_FOLDER)
        # Deleting takes everything below the name.
        self.is_refused({"shred_prefix": litebucket.shred_prefix}, FILES_OF_ANOTHER, "nothing was deleted. LiteBucket keeps files of the database '.*' there")
        self.goes_on({"shred_prefix": litebucket.shred_prefix}, ["a/ltx/b", "a/snapshots/b", "a/branches/b", "ltx", "snapshots", "branches"])

    def test_a_backup_among_another_databases_files_goes_on_and_says_so_once(self) -> None:
        with mock.patch.object(litebucket, "_SAID", set()), contextlib.redirect_stderr(io.StringIO()) as said:
            for _ in range(2):
                self.goes_on({name: EXACT[name] for name in ("start_replicator", "start_replicator, prefix_root")}, ["a/ltx", "a/ltx/b", "a/branches/b", "ltx"])
                self.goes_on({"root": EXACT["start_replicator, prefix_root"]}, ["a/branches"])  # the databases are below it
            both = {name: EXACT[name] for name in ("start_replicator", "start_replicator, prefix_root")}
            self.goes_on(both, ["/ltx/b"], {"S3_PREFIX": "/ltx/b"})  # `ltx` is the first part here
        self.assertEqual(
            sorted(said.getvalue().splitlines()),
            [f"LiteBucket: {name}: LiteBucket keeps files of another database under a/ltx. Give this backup another name." for name in ("a/ltx/b", "a/ltx")],
        )

    def test_what_is_not_plain_text(self) -> None:
        # In an address it has always been `str()`, everywhere else its characters. For these two, that's not the same.
        class Db(str, enum.Enum):
            MAIN = "backup/main"

        class Own(str):
            def __str__(self) -> str:
                return "shown/otherwise"

        class Lazy:  # as in Django
            def encode(self, *args: str) -> bytes:
                return b"backup/main"

        for function, take in EXACT.items():
            if function in ("OverlaySession.create", "start_replicator, prefix_root"):
                continue  # the first one takes an address or a file, and the other goes to the library as it is
            for name in (Db.MAIN, Own("backup/main"), Lazy()):
                got = self.outcome(take, name)
                self.assertTrue(isinstance(got, bytes) and b"backup/main" in got, (function, type(name), got))
            for name in (b"backup/main", 7, 7.5, pathlib.PurePosixPath("backup/main"), ["backup/main"]):
                self.assertRegex(str(self.outcome(take, name)), "it isn't text, but", (function, name))
        for name, meant in ((Db.MAIN, "Db.MAIN"), (Own("backup/main"), "shown/otherwise"), (pathlib.PurePosixPath("backup/main"), "backup/main"), (7, "7")):
            for function in ("database_uri", "open_database", "AgentCheckpointStore.open_branch"):
                self.assertIn(f"file:{meant}?".encode(), self.outcome(IN_AN_ADDRESS[function], name))
        for place in (store().checkpoint_prefix, store().sandbox_prefix):
            self.assertEqual(place(Own("step-1")), place("step-1"))
        for id in (None, 7):
            self.assertRaises(ValueError, store().checkpoint_prefix, id)

    def test_a_replicator_keeps_its_options(self) -> None:
        dbs = [{"path": "a.db", "prefix": "a", "tenant_key_id": "acme"}, {"path": "b.db", "prefix": "b", "more": 1}]
        config = {"dbs": dbs, "interval_ms": 5, "tenants_dir": "t", "prefix_root": "x", "per_tenant_key": True, "once": True}
        self.assertEqual(json.loads(self.outcome(lambda _: litebucket.start_replicator(config), "")), config)
        self.assertEqual(json.loads(self.outcome(lambda _: litebucket.start_replicator({"tenants_dir": "t"}), "")), {"tenants_dir": "t"})

    def test_only_an_address_means_the_variables_database(self) -> None:
        # Such a database can be there, for example from a branch. Whoever has one can still look at it and delete it.
        given = {"LITEBUCKET_PREFIX": "shop/primary"}
        self.goes_on(EXACT, ["tenants/shop.db"], given)
        self.is_refused(OPENS, ["tenants/shop.db"], "opens the database in LITEBUCKET_PREFIX", given)

    def test_the_base_of_a_store_is_the_database_of_that_name(self) -> None:
        for base in [*END_LIKE_A_FILE, "app/primary"]:
            one = f"{base}/checkpoints/one"
            uses = {
                f"{base} {one}": lambda store: store.save_checkpoint("one"),
                f"{base} {base}/sandboxes/run": lambda store: store.branch_sandbox("run").__enter__(),
                f"{one} {base}": lambda store: store.promote(store.checkpoint_prefix("one")),
                f"{base} {one} ": lambda store: store.diff(store.checkpoint_prefix("one")),
                f'"target_prefix": "{base}"': lambda store: store.merge(one),
                base: lambda store: store.reap_expired(),
                f"file:{one}?": lambda store: store.open_branch(store.checkpoint_prefix("one")),
            }
            for variable, (reached, use) in itertools.product(("LITEBUCKET_PREFIX", "S3_PREFIX"), uses.items()):
                with self.subTest(base=base, reached=reached):
                    self.assertIn(reached.strip().encode(), self.outcome(lambda name: use(AgentCheckpointStore(name)), base, {variable: "shop/primary"}))

    def test_no_function_is_missing_here(self) -> None:
        takes = set()
        for module, prefix in ((litebucket, ""), (adapters, ""), (litebucket.OverlaySession, "OverlaySession."), (AgentCheckpointStore, "AgentCheckpointStore.")):
            for name, function in inspect.getmembers(module, callable):
                if name.startswith("_") or inspect.isclass(function) or not getattr(function, "__module__", "").startswith("litebucket"):
                    continue
                if re.search(r"prefix|url|source|config\b", " ".join(inspect.signature(function).parameters)):
                    takes.add(prefix + name)
        have = {function.split(",")[0] for function in {**EXACT, **IN_AN_ADDRESS}} | {"connect"}  # the same as open_database
        self.assertEqual(takes - have, set())

    def test_a_name_that_ends_like_a_file_and_a_variable(self) -> None:
        for given, meant in [({"LITEBUCKET_PREFIX": "shop/primary"}, "shop/primary"), ({"LITEBUCKET_PREFIX": " ", "S3_PREFIX": "/shop/app.db\n"}, "shop/app.db")]:
            variable = next(name for name, value in given.items() if value.strip())
            self.is_refused(OPENS, END_LIKE_A_FILE, f"{variable} is set, .* opens the database in {variable}, not one", given)
            self.goes_on(EXACT, END_LIKE_A_FILE, given)
            self.goes_on({**EXACT, **IN_AN_ADDRESS}, GO_ON, given)
            for name in END_LIKE_A_FILE:
                line = re.search(r"write (os\.environ\.get\(.*\))\. If", str(self.outcome(database_uri, name, given)))[1]
                with mock.patch.dict(os.environ, {**NONE, **given}):
                    self.assertEqual(database_uri(eval(line)), f"file:{meant}?vfs=litebucket")
                self.assertEqual(eval(line, {"os": mock.Mock(environ={})}), name)
            self.assertRegex(str(self.outcome(database_uri, "app.db", {variable: "/"})), "write 'default'\\. If")
            # An old state or an overlay always means the name itself.
            for option in ("at", "txid", "base", "overlay", "overlay_create", "OVERLAY"):  # as the library has it
                self.goes_on({option: lambda name: database_uri(name, **{option: "1"})}, ["a/b.db"], given)

    def test_both_variables(self) -> None:  # the library takes the first one
        both = {"LITEBUCKET_PREFIX": "shop/primary", "S3_PREFIX": "uploads"}
        self.is_refused(OPENS, ["x.db"], r"LITEBUCKET_PREFIX is set, .* write os\.environ\.get\('LITEBUCKET_PREFIX', 'x\.db'\)", both)

    def test_the_variables_own_database(self) -> None:
        for value in ["shop/app.db", "shop//app.db", "./shop/app.db", "/shop/./app.db/", " shop/app.db\n"]:
            self.goes_on(IN_AN_ADDRESS, ["shop/app.db"], {"LITEBUCKET_PREFIX": value})

    def test_the_errors_lead_to_the_same_database(self) -> None:
        values = ["shop", "shop/primary ", " shop/primary\n", "/shop/primary", "shop//app.db", " ./shop/app.db", "shop/app.db/", "shop//app.db ", "shop/\u00e4.db"]
        names = ["tenants/acme", "//a/./b//", "x.db", "./x.db", "data/app.db/", "data//X.DB", "/srv/x.sqlite3", " a.db", "a.db ", "shop/app.db", "./shop/app.db", " shop/app.db", "shop/\u00e4.db"]

        def before(name: str, value: str) -> str:  # what was opened up to v0.8.1
            name = name.strip().strip("/")
            opened = value.strip() if value and name.lower().endswith((".db", ".sqlite", ".sqlite3")) else name
            return "/".join(part for part in opened.split("/") if part not in ("", "."))

        for value in ["", *values]:
            given = {"LITEBUCKET_PREFIX": value}
            for name in values + names:
                now, steps = name, []
                while isinstance(answer := self.outcome(database_uri, now, given), ValueError) and len(steps) < 6:
                    steps.append(now)
                    if line := re.search(r"write (os\.environ\.get\(.*\))\. If", str(answer)):
                        with mock.patch.dict(os.environ, {**NONE, **given}):
                            now = eval(line[1]) if value else self.fail(name)
                    elif line := re.search(r"write ('.*')\. If|it's ('.*'), the same database\.", str(answer)):
                        now = eval(line[1] or line[2])
                    elif {".", ".."}.intersection(name.strip().split("/")):
                        break  # as up to v0.8.1
                    else:
                        now = now.strip()
                if {".", ".."}.intersection(name.strip().split("/")) and isinstance(answer, ValueError):
                    self.assertNotIn("same database", str(answer), (value, name, steps))
                    continue
                self.assertIsInstance(answer, bytes, (value, name, steps))
                self.assertEqual(before(answer.decode()[len("file:") :].split("?")[0], value), before(name, value), (value, name, steps))

    def test_local_files_stay_local_files(self) -> None:
        given = {"LITEBUCKET_PREFIX": "shop/primary"}
        files = ["app.db", "data/app.db", "/srv/app/db.sqlite3", "./x.db"]
        self.goes_on({"path": lambda path: litebucket.start_replicator({"dbs": [{"path": path, "prefix": "a"}]}), "source": local}, files, given)

    def test_our_own_variables_in_every_function(self) -> None:
        # Each function gives the library exactly what it did up to v0.8.1: whoever runs an app that worked doesn't have to change a value.
        # But not where something is deleted or replaced. A name with an empty part of its own can be the same text by chance.
        base = "AgentCheckpointStore"
        never = ["shred_prefix", "gc_branches", "branch, to", "branch, to a copy", "promote_branch, onto", "merge_branch, into", "set_branch_ttl", "AgentCheckpointStore.set_ttl"]
        exact = {function: take for function, take in EXACT.items() if function not in (*never, "OverlaySession.create")}
        addresses = {function: take for function, take in IN_AN_ADDRESS.items() if function not in ("parse_database_url", base)}
        for variable, value in itertools.product(("LITEBUCKET_PREFIX", "S3_PREFIX"), ["a/b", "a/b/", "/a/b", "//a/b//", "a/b ", "a/b\n", "a//b", "./a/b", "x/a/b.db"]):
            given = {variable: value}
            with self.subTest(given=given):
                for function, take in exact.items():
                    got = self.outcome(take, value, given)
                    self.assertNotIsInstance(got, ValueError, function)
                    self.assertTrue(re.search(rb'(?:\A|[ "])' + re.escape(value).encode() + rb'(?:\Z|[ "])', got) or json.dumps(value).encode() in got, (function, got))
                if value in ("a//b", "./a/b"):  # as up to v0.8.1
                    self.is_refused(addresses, [value], "it has a part that is empty", given)
                else:
                    for function, take in addresses.items():
                        self.assertRegex(self.outcome(take, value, given).decode(), rf"\A(?:file:)?{re.escape(value.strip().strip('/'))}(?:\?|\Z)", function)
                # The base of a store has always worked with a slash too many. The places below it are put into an address, so it's taken off.
                if value != "./a/b":
                    self.assertEqual(self.outcome(IN_AN_ADDRESS[base], value, given).decode(), "/".join(filter(None, value.strip().split("/"))))
                if value in ("a/b", "x/a/b.db"):
                    self.goes_on({function: EXACT[function] for function in never}, [value], given)
                else:
                    self.is_refused({function: EXACT[function] for function in never if value != "a/b " or function == "gc_branches"}, [value], "^Invalid LiteBucket prefix", given)

    def test_every_method_of_a_store_whose_base_is_a_variable_that_no_address_takes(self) -> None:
        # Making such a store has never been an error. Each method checks the base where it uses it, so each of them is listed here.
        methods = {
            "checkpoint_prefix": lambda s: s.checkpoint_prefix("one"),
            "sandbox_prefix": lambda s: s.sandbox_prefix("one"),
            "save_checkpoint": lambda s: s.save_checkpoint("one"),
            "open_branch": lambda s: s.open_branch(s.checkpoint_prefix("one")),
            "branch_sandbox": lambda s: s.branch_sandbox("one").__enter__(),
            "reap_expired": lambda s: s.reap_expired(),
            "diff": lambda s: s.diff("ok"),
            "promote": lambda s: s.promote("ok"),
            "merge": lambda s: s.merge("ok"),
            "set_ttl": lambda s: s.set_ttl(s.sandbox_prefix("one")),
        }
        self.assertEqual(set(methods), {name for name, f in vars(AgentCheckpointStore).items() if callable(f) and not name.startswith("_")}, "a new method belongs into this list")
        opens, writes, texts = {"open_branch"}, {"save_checkpoint", "branch_sandbox", "promote", "merge"}, {"checkpoint_prefix", "sandbox_prefix"}
        refused = {"x%": opens, "x#1/": opens, "x?": opens, "/x&y": opens, "x/ltx": opens | writes, "./x": set(methods) - texts - {"diff"}, "x/../y": set(methods) - texts - {"diff"}, "/": set(methods) - texts,
                   "postgres://user:secret@host/x": set(methods) - texts - {"diff"}, '"litebucket://secret/x"': set(methods) - texts - {"diff"}}
        for (base, which), variable, (method, take) in itertools.product(refused.items(), ("DATABASE_URL", "LITEBUCKET_PREFIX", "S3_PREFIX"), methods.items()):
            with self.subTest(base=base, variable=variable, method=method):
                got = self.outcome(lambda name: take(AgentCheckpointStore(name)), base, {variable: base})
                if method in which:
                    self.assertRegex(str(got), "^Invalid LiteBucket")
                    self.assertNotIn("secret", str(got))
                else:
                    self.assertIn(base.strip("/").encode(), got)
                # Nobody else's base goes on.
                self.assertIsInstance(self.outcome(lambda name: take(AgentCheckpointStore(name)), base), ValueError)

    def test_a_branch_that_stays_after_a_promotion_or_a_merge(self) -> None:
        for method, function in (("promote", "promote_branch"), ("merge", "merge_branch")):
            with mock.patch.object(litebucket, "_SAID", set()), contextlib.redirect_stderr(io.StringIO()) as said, mock.patch(f"litebucket.adapters.{function}", return_value={"applied": True}):
                with mock.patch.dict(os.environ, {**NONE, "S3_PREFIX": "/a/b/"}):
                    for _ in range(2):
                        self.assertEqual(getattr(store(), method)("/a/b/", shred_after=True), {"applied": True})
            self.assertRegex(said.getvalue(), "\\ALiteBucket: a branch is still there after it was promoted or merged: Invalid LiteBucket prefix '/a/b/': .* only said once\\.\n\\Z")

    def test_a_variable_that_the_app_takes_away_after_its_start(self) -> None:
        opened: list = []
        with mock.patch("litebucket.load"), mock.patch("litebucket.adapters.load"), mock.patch("sqlite3.connect", lambda given, **_: opened.append(given)):
            with mock.patch.dict(os.environ, {**NONE, "DATABASE_URL": "litebucket:///a/b/", "S3_PREFIX": "/a//b/"}):
                url, base = os.environ["DATABASE_URL"], os.environ["S3_PREFIX"]
                creator, made = adapters.sqlalchemy_creator(url), AgentCheckpointStore(base)
            with mock.patch.dict(os.environ, NONE):
                creator()
                litebucket.open_database(url)
                made.open_branch(made.checkpoint_prefix("one"))
                self.assertRaises(ValueError, litebucket.open_database, url + "/")
                self.assertEqual(made.base_prefix, "a/b")
        self.assertEqual(opened[:2], ["file:a/b?vfs=litebucket"] * 2)
        self.assertRegex(opened[2], r"\Afile:a/b/checkpoints/one\?")
        # Not one after the other without end.
        with mock.patch.object(litebucket, "_SEEN", set()) as seen:
            for n in range(200):
                with mock.patch.dict(os.environ, {"S3_PREFIX": f"/{n}"}):
                    self.assertTrue(litebucket._is_our_variable(f"/{n}"))
            self.assertLessEqual(len(seen), 100)

    def test_a_cookie_between_two_versions(self) -> None:
        # v0.8.1 and older signed the text that the app gave, and compared it exactly.
        caught = []
        for given, cookie, found in [("/a/b", "/a/b", True), ("/a/b", "a/b", True), ("a/b", "a//b/", True), ("a/b", "a/c", False), (None, "/a/b", True)]:
            value = middleware._sign_ryw_cookie("s", cookie, 5)
            with mock.patch.object(middleware, "catch_up_to_txid", lambda *args: caught.append(args[:2])):
                self.ask(given, "GET", headers=[(b"cookie", f"_lb_txid={value}".encode())])
            self.assertEqual(caught, [("a/b", 5)] if found else [], (given, cookie))
            caught.clear()
        sent, txids = [], iter((1, 2))

        async def app(scope, receive, send) -> None:
            await send({"type": "http.response.start", "status": 200, "headers": []})

        async def send(message: dict) -> None:
            sent.extend(value.decode() for name, value in message.get("headers", []) if name == b"set-cookie")

        with mock.patch.multiple(middleware, effective_txid=lambda name: next(txids), write_owner_addr=lambda name: None, write_owner_addr_or_probe=lambda name: None):
            asyncio.run(middleware.WriteForwardingMiddleware(app, prefix="/a/b/", forward_secret="s")({"type": "http", "method": "POST", "path": "/", "headers": []}, None, send))
        self.assertIn(middleware._sign_ryw_cookie("s", "/a/b/", 2), sent[0])
        sent.clear()
        with mock.patch.multiple(middleware, _forward_http_sync=lambda *_: (200, [(b"x-litebucket-txid", b"3")], b""), catch_up_to_txid=lambda *_: None):
            forwards = middleware.WriteForwardingMiddleware(app, prefix="/a/b/", forward_secret="s", owner_resolver=lambda name: "http://other")
            asyncio.run(forwards({"type": "http", "method": "POST", "path": "/", "headers": []}, self.no_body, send))
        self.assertIn(middleware._sign_ryw_cookie("s", "/a/b/", 3), sent[0])

    def test_a_name_that_is_nearly_the_variables(self) -> None:
        names = {function: take for function, take in {**EXACT, **IN_AN_ADDRESS}.items() if function not in ("start_replicator, prefix_root", "parse_database_url")}
        for given in ({"LITEBUCKET_PREFIX": "a/b"}, {"S3_PREFIX": "a/b/"}, {"DATABASE_URL": "a/b"}):
            self.is_refused(names, ["/a/b", "a/b//", "a//b", "A/B/", "a/b\n", "a/b/\n", "a/b\t", "a/b/c/"], "^Invalid LiteBucket prefix", given)
            self.is_refused(IN_AN_ADDRESS if "DATABASE_URL" not in given else {}, ["a/b ", " a/b"], "^Invalid LiteBucket prefix", given)
            self.is_refused(names, ["a/b/"], "^Invalid LiteBucket prefix", {"LITEBUCKET_PREFIX": "a/b"})
        # An empty variable is no name.
        may = {function: take for function, take in {**EXACT, **IN_AN_ADDRESS}.items() if function not in {*MAY_BE_EMPTY, "gc_branches"}}
        self.is_refused(may, [""], "it's empty", {"LITEBUCKET_PREFIX": "", "DATABASE_URL": ""})
        self.is_refused(names, [" "], "it's empty", {"LITEBUCKET_PREFIX": " "})

    def test_an_address_of_something_else(self) -> None:
        # An app with one of these has always stopped. A password in it doesn't belong in a log.
        for value in ("postgres://user:secret@host:5432/shop", "sqlite:///secret/app.db", "mysql2://root:secret@127.0.0.1/shop", '"litebucket://secret/production"', "Litebucket://secret/x",
                      "s3://bucket/secret"):
            for variable in ("DATABASE_URL", "LITEBUCKET_PREFIX", "S3_PREFIX", "ANOTHER"):
                for function, take in {**{f: t for f, t in OPENS.items() if f != "parse_database_url"}, "connect": litebucket.connect}.items():
                    with self.subTest(value=value, variable=variable, function=function):
                        got = str(self.outcome(take, value, {variable: value}))
                        self.assertRegex(got, "it's an address, and not the name of a database")
                        self.assertNotIn("secret", got)

    def test_what_an_error_shows(self) -> None:
        # The name in an address of ours, but never a password.
        for name in ("litebucket://a/b", "litebucket://a//b/?sync=strict"):
            self.assertIn("The name in it is 'a/b'.", str(self.outcome(litebucket.effective_txid, name)))
        for name in ("postgres:/user:secret@host/db/", "user:secret@host/db//x", "litebucket://user:secret@host/x//y", "a//user:se:cr@secret@host", "a/x:secret@y/../b", "postgres://user:secret@host/db\n"):
            forwards = lambda name: middleware.WriteForwardingMiddleware(None, prefix=name)  # it leaves out a slash too many
            for take in (litebucket.effective_txid, litebucket.shred_prefix, database_uri, *([forwards] if name.startswith("postgres://") or ".." in name else [])):
                error = self.outcome(take, name)
                self.assertIsInstance(error, ValueError)
                self.assertNotIn("secret", str(error))
        self.assertIn("'user@example.com/'", str(self.outcome(database_uri, "user@example.com/")))
        with self.assertRaises(ValueError) as error:
            parse_database_url("litebucket://x?prefix=user:secret@h/" + "a" * 1_000_000)
        self.assertLess(len(str(error.exception)), 2_000)
        self.assertNotIn("secret", str(error.exception))

    def test_a_name_behind_the_question_mark_of_our_own_variable(self) -> None:
        url = "litebucket://x?prefix=other/primary&sync=strict"
        with mock.patch.dict(os.environ, {**NONE, "DATABASE_URL": url}):
            self.assertEqual(parse_database_url(url), "file:x?vfs=litebucket&prefix=other%2Fprimary&sync=strict")
            self.assertRaises(ValueError, parse_database_url, url + "&txid=1")

    def test_our_own_variables_as_an_address(self) -> None:
        for url in ["litebucket://a/b", "litebucket:///a/b/", " litebucket://a/b\n", "litebucket://a/b "]:
            with self.subTest(url=url), mock.patch.dict(os.environ, {**NONE, "DATABASE_URL": url}):
                self.assertEqual(parse_database_url(os.environ["DATABASE_URL"]), "file:a/b?vfs=litebucket")
        with mock.patch.dict(os.environ, {**NONE, "DATABASE_URL": " litebucket:///a/b/?sync=strict\n"}):
            self.assertEqual(parse_database_url(os.environ["DATABASE_URL"]), "file:a/b?vfs=litebucket&sync=strict")
        # Only the whole value, and nothing that is put together from it.
        for variable, scheme, take in (("DATABASE_URL", "litebucket://", parse_database_url), ("LITEBUCKET_PREFIX", "", database_uri), ("S3_PREFIX", "", database_uri)):
            for given in ("a/b\n", "/x/a/b\n/c", "/x/a/b/"):
                with self.subTest(variable=variable, given=given), mock.patch.dict(os.environ, {**NONE, variable: scheme + "/x/a/b\n"}):
                    self.assertRaises(ValueError, take, scheme + given)
            # The library takes this address for the other variable's database, and always has.
            other = "S3_PREFIX" if variable == "LITEBUCKET_PREFIX" else "LITEBUCKET_PREFIX"
            with mock.patch.dict(os.environ, {**NONE, variable: scheme + "x/app.db", other: "shop"}):
                self.assertEqual(take(os.environ[variable]), "file:x/app.db?vfs=litebucket")
                self.assertRaises(ValueError, take, scheme + "y/app.db")
        with mock.patch.dict(os.environ, {**NONE, "SOME_PREFIX": "a/b\n"}), self.assertRaisesRegex(ValueError, r"take that off where you read it, with \.strip\(\)"):
            database_uri(os.environ["SOME_PREFIX"])

    def test_a_folder_for_customers_with_a_dot_says_so_once(self) -> None:
        # The library has always refused such a folder, but the other databases have a backup.
        with mock.patch.object(litebucket, "_SAID", set()), contextlib.redirect_stderr(io.StringIO()) as said:
            for name in ["./a", "a/.", "a/../b", "a/b", "/a//"] * 2:
                self.outcome(EXACT["start_replicator, prefix_root"], name)
            self.outcome(lambda name: litebucket.start_replicator({"dbs": [], "prefix_root": name}), "../x")
        lines = [f"LiteBucket: no customer in tenants_dir is backed up, because prefix_root {name!r} has a part that is `.` or `..`. Write it without that." for name in ("./a", "a/.", "a/../b")]
        self.assertEqual(said.getvalue().splitlines(), lines)

    def test_a_file_with_a_line_break_at_its_end(self) -> None:
        with tempfile.TemporaryDirectory() as folder:
            for read, secret in ((parse_database_url, "litebucket://a/b\n"), (database_uri, "a/b\n")):
                file = pathlib.Path(folder, "secret")
                file.write_text(secret)
                with self.assertRaisesRegex(ValueError, r"where you read it, with \.strip\(\)"):
                    read(file.read_text())
                self.assertEqual(read(file.read_text().strip()), "file:a/b?vfs=litebucket")

    def test_the_error_names_the_same_database(self) -> None:
        for name in ["./a/b", "a/./b"]:  # there has never been one
            self.assertNotIn("same database", str(self.outcome(database_uri, name)))
        for name in ["/a/b", "a/b/", "a//b", "//a/b//"]:
            line = re.search(r"it's ('.*'), the same database", str(self.outcome(database_uri, name)))
            self.assertEqual(eval(line[1]), "a/b")

    def test_no_name_behind_the_question_mark(self) -> None:
        for name, meant in [("a/b", "a/b"), ("my shop", "my+shop"), ("a%2Fb+c", "a/b+c")]:  # the library leaves a + as it is
            with self.assertRaisesRegex(ValueError, f"Write litebucket://{re.escape(meant)}, and the other options behind a"):
                parse_database_url(f"litebucket://x?sync=strict&prefix={name}")

    def test_a_name_with_a_space_at_its_end_that_is_deleted(self) -> None:
        for deleted, name, fine in [(1, "a/b ", True), (0, "a/b", True), (0, "a/b ", False)]:
            lib = shreds({"ok": True, "deleted_objects": deleted})
            with self.subTest(name=name, deleted=deleted), mock.patch("litebucket._lib", return_value=lib):
                if fine:
                    self.assertEqual(litebucket.shred_prefix(name), {"deleted_objects": deleted})
                else:
                    with self.assertRaisesRegex(ValueError, "^Nothing was deleted"):
                        litebucket.shred_prefix(name)
        lib = shreds({"ok": False, "error": "shred failed"})
        with mock.patch("litebucket._lib", return_value=lib), self.assertRaisesRegex(RuntimeError, "shred failed"):
            litebucket.shred_prefix("a/b")

    def test_a_very_long_name_makes_no_very_long_error(self) -> None:
        for name in ("a//" + "x" * 60_000, "a/ltx/" + "x" * 60_000, "x" * 60_000 + ".db", "x" * 60_000 + " ", "x" * 60_000 + "?"):
            said = str(self.outcome(database_uri, name, {"S3_PREFIX": "uploads"}))
            self.assertIn("characters)", said)
            self.assertLess(len(said), 3_000)
        # Every name that can be in a bucket is there as a whole.
        self.assertIn(f"it's {'x' * 1_000!r}, the same", str(self.outcome(database_uri, "x" * 1_000 + "/")))

    def test_no_line_on_stderr_without_end(self) -> None:
        with mock.patch.object(litebucket, "_SAID", set()), contextlib.redirect_stderr(io.StringIO()) as said:
            for kind in range(2_000):
                litebucket._say_once(str(kind), "a line")
        self.assertEqual(len(said.getvalue().splitlines()), 1_000)

    @staticmethod
    async def no_body() -> dict:
        return {"type": "http.request", "body": b""}

    def ask(self, prefix, method: str = "POST", owner=None, **more) -> tuple:
        """What the app and the library get if this comes from the middleware's `prefix`. The app always answers with 200."""
        asked, answers = [], []

        async def app(scope: dict, receive, send) -> None:
            await send({"type": "http.response.start", "status": 200, "headers": []})

        async def receive() -> dict:
            await asyncio.sleep(more.get("waits", 0))
            return {"type": "http.request", "body": more.get("body", b"")}

        async def send(message: dict) -> None:
            answers.append(message.get("status") or message["body"])

        note = lambda name, *_: asked.append(name) and None  # noqa: E731
        spied = {function: note for function in ("write_owner_addr", "write_owner_addr_or_probe", "notify_remote_commit")}
        with mock.patch.multiple(middleware, effective_txid=lambda name: asked.append(name) or 0, **spied):
            scope = {"type": "http", "method": method, "path": more.get("path", "/"), "query_string": more.get("query", b""), "headers": more.get("headers", [])}
            asyncio.run(middleware.WriteForwardingMiddleware(app, prefix=prefix, forward_secret="s", owner_resolver=owner, timeout_secs=more.get("timeout_secs", 15.0))(scope, receive, send))
        return answers, set(asked)

    def test_the_middleware(self) -> None:
        # Nothing is opened with this name, only the owner is looked up. The app may have built its address by hand, with a slash too many.
        for given, meant in {"a/b": "a/b", "a/b/": "a/b", "/a//b": "a/b", "./a/b": "a/b", "tenants/": "tenants"}.items():
            for prefix in (given, lambda _, given=given: given):
                self.assertEqual(self.ask(prefix), ([200], {meant}), given)
        for none in (None, ""):
            for prefix in (none, lambda _, none=none: none):
                self.assertEqual(self.ask(prefix), ([200], {None}))
        # A fixed one that is refused stops at the start.
        for name in ("a/../b", "a\nb", "a\\b", 7):
            self.assertRaises(ValueError, middleware.WriteForwardingMiddleware, None, prefix=name)

    def test_the_path_of_a_request_that_is_forwarded(self) -> None:
        def ask(path: str, query: bytes = b"") -> tuple:
            went: list = []
            with mock.patch.object(middleware, "_forward_http_sync", lambda origin, target, *_: went.append(origin + target) or (201, [], b"")):
                return self.ask(None, owner=lambda name: "http://other", path=path, query=query)[0][0], went

        for path in ("/", "/a", "/a//b", "/a:b", "/@a", "/a!$&'()*+,;=-._~b"):
            self.assertEqual(ask(path), (201, [f"http://other{path}"]))
        # The server has decoded the path, but not the query.
        for path, encoded in (("/a b", "/a%20b"), ("/\u00e4", "/%C3%A4"), ("/a?b", "/a%3Fb"), ("/a#b", "/a%23b"), ("/a%2Fb", "/a%252Fb"), ("/a\\b[1]", "/a%5Cb%5B1%5D")):
            self.assertEqual(ask(path, b"c=//d&e=%20[1]%23"), (201, [f"http://other{encoded}?c=//d&e=%20[1]%23"]))
        self.assertEqual(ask("/a", "b=\u00e4".encode()), (201, ["http://other/a?b=%C3%A4"]))
        for path in ("", "a", "*", "//a", "/\\a", "a://b/c", "/a\nb", "/a\rb", "/a\0b", "/a\x7fb"):
            self.assertEqual(ask(path), (400, []), repr(path))
            self.assertEqual(self.ask(None, path=path)[0], [200])  # it isn't forwarded, so that's up to the app
        self.assertEqual(ask("/a", b"b\nc"), (400, []))

    def test_a_clients_own_headers_of_ours_stay_here(self) -> None:
        sent: list = []
        with mock.patch.object(middleware, "_forward_http_sync", lambda origin, target, method, headers, *_: sent.append(headers) or (200, [], b"")):
            theirs = [(b"X-LiteBucket-Peer", b"http://a"), (b"x-litebucket-forwarded", b"1"), (b"x-litebucket-new", b"1"), (b"X-App", b"1"), (b"Host", b"a")]
            with mock.patch.dict(os.environ, NONE):
                self.ask(None, owner=lambda name: "http://other", headers=theirs)
        self.assertEqual(set(sent[0]), {"x-app", "x-litebucket-forwarded"})
        self.assertNotEqual(sent[0]["x-litebucket-forwarded"], "1")

    def test_a_redirect_of_the_other_server_goes_to_the_client(self) -> None:
        heard, places = [], ["/elsewhere", "", "a chain", "//localhost/a", "another host"]

        class Other(http.server.BaseHTTPRequestHandler):
            def do_POST(self) -> None:
                heard.append((self.command, self.path))
                status, place = self.path[1:].split("/")
                self.send_response(int(status))
                for name, value in (("Location", places[int(place)]), ("Set-Cookie", "a=1"), ("Set-Cookie", "b=2"), ("Keep-Alive", "timeout=5"), ("Content-Length", "2")):
                    self.send_header(name, value)
                self.end_headers()
                self.wfile.write(b"ok")

            do_GET = do_POST

            def log_message(self, *_) -> None:
                pass

        with http.server.HTTPServer(("127.0.0.1", 0), Other) as other:
            threading.Thread(target=other.serve_forever, daemon=True).start()
            places[2:] = [f"http://127.0.0.1:{other.server_port}/302/0", f"//localhost:{other.server_port}/200/0", f"http://localhost:{other.server_port}/200/0"]
            for status, place in itertools.product((200, 201, 300, 301, 302, 303, 305, 306, 307, 308), range(len(places))):
                got, headers, body = middleware._forward_http_sync(f"http://127.0.0.1:{other.server_port}", f"/{status}/{place}", "POST", {}, b"", 5)
                self.assertEqual((got, body, heard), (status, b"ok", [("POST", f"/{status}/{place}")]))
                self.assertEqual([value.decode() for name, value in headers if name in (b"location", b"set-cookie", b"keep-alive")], [places[place], "a=1", "b=2"])
                heard.clear()
            other.shutdown()

    def test_a_write_is_done_once(self) -> None:
        heard = []

        class Other(http.server.BaseHTTPRequestHandler):
            def do_POST(self) -> None:
                heard.append(self.path)
                if self.path == "/no-answer":
                    time.sleep(1)
                elif self.path == "/half-an-answer":
                    self.send_response(200)
                    self.send_header("Content-Length", "10")
                    self.end_headers()
                    self.wfile.write(b"half")
                elif self.path != "/gone":
                    self.send_response(int(self.path[1:]))
                    self.end_headers()
                self.close_connection = True

            def log_message(self, *_) -> None:
                pass

        def ask(path: str) -> int:
            heard.clear()
            with mock.patch.dict(os.environ, NONE):
                return self.ask(None, owner=lambda name: address, path=path, timeout_secs=0.3)[0][0]

        with http.server.ThreadingHTTPServer(("127.0.0.1", 0), Other) as other:
            threading.Thread(target=other.serve_forever, daemon=True).start()
            address = f"http://127.0.0.1:{other.server_port}"
            for path, status in (("/no-answer", 504), ("/half-an-answer", 502), ("/gone", 502), ("/500", 500), ("/502", 502), ("/503", 503)):
                self.assertEqual((ask(path), heard), (status, [path]), path)
            other.shutdown()
        # Nobody is there any more. It can't have been done, so it's done here.
        self.assertEqual((ask("/500"), heard), (200, []))

    def test_an_answer_before_the_end_of_the_upload(self) -> None:
        def refuses(listener: socket.socket) -> None:
            for _ in range(5):
                client = listener.accept()[0]
                client.recv(65_536)
                client.sendall(b"HTTP/1.1 413 X\r\nContent-Length: 9\r\nConnection: close\r\n\r\ntoo large")
                client.close()  # with a large part of the body unread, so the connection breaks

        with socket.create_server(("127.0.0.1", 0)) as listener:
            threading.Thread(target=refuses, args=(listener,), daemon=True).start()
            for _ in range(5):
                answer = middleware._forward_http_sync(f"http://127.0.0.1:{listener.getsockname()[1]}", "/", "POST", {}, bytes(9_000_000), 5)
                self.assertEqual((answer[0], answer[2]), (413, b"too large"))

    def test_the_other_server_closes_after_a_small_write(self) -> None:
        """Otherwise each write keeps one of our ports for a minute. The answer arrives all the same, also if nobody has read the body."""
        asked = []

        def refuses(listener: socket.socket) -> None:
            while True:
                try:
                    client = listener.accept()[0]
                except OSError:
                    return
                head = b""
                while b"\r\n\r\n" not in head:
                    head += client.recv(1024)
                closes = b"\r\nconnection: close\r\n" in head.lower()
                asked.append(closes)
                client.sendall(b"HTTP/1.1 401 X\r\nContent-Length: 4\r\n\r\nwho?")
                while not closes and client.recv(65_536):
                    pass
                client.close()

        with socket.create_server(("127.0.0.1", 0)) as listener:
            threading.Thread(target=refuses, args=(listener,), daemon=True).start()
            for size, closes in ((0, True), (500, True), (65_536, True), (65_537, False)):
                for _ in range(20):
                    answer = middleware._forward_http_sync(f"http://127.0.0.1:{listener.getsockname()[1]}", "/", "POST", {}, bytes(size), 5)
                    self.assertEqual((answer[0], answer[2], asked.pop()), (401, b"who?", closes), size)

    def test_the_time_runs_while_the_other_server_takes_no_more_of_the_body(self) -> None:
        got = []

        class Slow(http.server.BaseHTTPRequestHandler):
            def do_POST(self) -> None:
                left = int(self.headers["Content-Length"])
                while left > 0:
                    piece = self.rfile.read(min(left, 60_000))
                    if not piece:
                        return  # the other side has given up
                    left -= len(piece)
                    time.sleep(0.01)
                got.append((self.headers.get_all("Content-Length"), self.headers.get("Transfer-Encoding")))
                self.send_response(201)
                self.end_headers()

            def log_message(self, *_) -> None:
                pass

        def ask(port: int, body: bytes = b"x" * 9_000_000, **more) -> int:
            with mock.patch.dict(os.environ, NONE):
                return self.ask(None, owner=lambda name: f"http://127.0.0.1:{port}", body=body, timeout_secs=0.5, **more)[0][0]

        # The kernel says rarely that there is room again, so the limit is a little longer. Without that here, or it takes 12 seconds.
        with socket.create_server(("127.0.0.1", 0)) as deaf, mock.patch.object(middleware, "_UNTIL_ROOM", 0):
            started = time.monotonic()
            self.assertEqual(ask(deaf.getsockname()[1], bytes(40_000_000)), 504)
            self.assertLess(time.monotonic() - started, 6)
            self.assertEqual(middleware._forward_http_sync(f"http://127.0.0.1:{deaf.getsockname()[1]}", "/", "POST", {}, None, 1)[::2], (500, middleware.BODY_IS_GONE))
        with http.server.ThreadingHTTPServer(("127.0.0.1", 0), Slow) as other:
            threading.Thread(target=other.serve_forever, daemon=True).start()
            started = time.monotonic()
            self.assertEqual(ask(other.server_port), 201)
            self.assertGreater(time.monotonic() - started, 1, "or it says nothing about the limit")
            self.assertEqual(ask(other.server_port, b"abc", waits=1), 201)
            self.assertEqual(got, [(["9000000"], None), (["3"], None)])
            # But not without end, and not only once it has everything, which takes more than 6 seconds here.
            started = time.monotonic()
            with mock.patch.object(middleware, "_BYTES_PER_SECOND", 100_000_000):
                self.assertEqual(ask(other.server_port, bytes(40_000_000)), 504)
            self.assertLess(time.monotonic() - started, 4)
            other.shutdown()

    def test_the_whole_body_reaches_whoever_does_the_write(self) -> None:
        def run(messages: list, headers: dict, reached: bool) -> tuple:
            """The status, and what the app here and the other server get."""
            here, there, answers = [], [], []

            async def app(scope, receive, send) -> None:
                here.extend([await receive(), await receive()])
                await send({"type": "http.response.start", "status": 200, "headers": []})

            async def receive() -> dict:
                return messages.pop(0)

            async def send(message: dict) -> None:
                answers.append(message.get("status") or message["body"])

            def other(origin, target, method, headers, body, timeout) -> tuple:
                if not reached:
                    raise middleware._NotReached
                there.append(body)
                return (201, [], b"") if body is not None else (500, [], b"gone")

            scope = {"type": "http", "method": "POST", "path": "/", "headers": [(k.encode(), v.encode()) for k, v in headers.items()]}
            with mock.patch.object(middleware, "_forward_http_sync", other):
                asyncio.run(middleware.WriteForwardingMiddleware(app, owner_resolver=lambda name: "http://other")(scope, receive, send))
            return answers, here, there

        parts = lambda: [{"type": "http.request", "body": b"name", "more_body": True}, {"type": "http.request", "body": b"=ada"}, {"type": "http.disconnect"}]  # noqa: E731
        chunked = {"transfer-encoding": "chunked"}
        for headers in ({"content-length": "8"}, chunked):
            self.assertEqual(run(parts(), headers, True), ([201, b""], [], [b"name=ada"]))
        # Done here: the app gets the body, and after that whatever the server says.
        self.assertEqual(run(parts(), {"content-length": "8"}, False), ([200], [{"type": "http.request", "body": b"name=ada", "more_body": False}, {"type": "http.disconnect"}], []))
        # With Starlette, a middleware in front of us that has asked for the form leaves an empty body. An error, and not an empty write.
        empty = lambda: [{"type": "http.request", "body": b""}, {"type": "http.disconnect"}]  # noqa: E731
        for headers in ({"content-length": "8"}, chunked):
            self.assertEqual(run(empty(), headers, True), ([500, b"gone"], [], [None]))
            # Nobody else is there. The app hears that the body doesn't come. It can go on if it doesn't need it.
            self.assertEqual(run(empty(), headers, False), ([200], [{"type": "http.disconnect"}] * 2, []))
        for headers in ({}, {"content-length": "0"}):
            self.assertEqual(run(empty(), headers, True), ([201, b""], [], [b""]))
        # The client goes away in the middle.
        for headers in ({"content-length": "8"}, chunked):
            self.assertEqual(run([parts()[0], {"type": "http.disconnect"}], headers, True), ([], [], []))

    def test_the_middlewares_prefix_can_change(self) -> None:
        # v0.8.1 and older looked at it with each request.
        asked = []

        async def app(*_) -> None:
            pass

        with mock.patch.multiple(middleware, effective_txid=lambda name: 0, write_owner_addr=lambda name: asked.append(name), write_owner_addr_or_probe=lambda name: None):
            made = middleware.WriteForwardingMiddleware(app, prefix="a/one", forward_secret="s")
            for prefix in ("a/one", "a/two", lambda _: "/a/three"):
                made.prefix = prefix
                asyncio.run(made({"type": "http", "method": "POST", "path": "/", "headers": []}, None, None))
        self.assertEqual(asked, ["a/one", "a/two", "a/three"])

    def test_an_id_that_was_never_meant(self) -> None:
        with mock.patch.object(litebucket, "_SAID", set()), contextlib.redirect_stderr(io.StringIO()) as said:
            for id in ("step-9\n", " a", "a b", f"x.id-{'a1' * 16}", "report." + "a1" * 16, "step-1"):
                store().checkpoint_prefix(id)
        with mock.patch.object(litebucket, "_SAID", set()), contextlib.redirect_stderr(io.StringIO()) as nothing:
            for id in ("report." + "a1" * 16, "a1" * 16, "x.id-" + "a1" * 20, "step-1"):
                store().checkpoint_prefix(id)
        self.assertEqual(nothing.getvalue(), "")
        self.assertRegex(said.getvalue(), r"\ALiteBucket: an id begins or ends with a space or a line break\. .*\nLiteBucket: an id looks like the last part .*\n\Z")

    def test_an_error_can_be_pickled(self) -> None:
        error = pickle.loads(pickle.dumps(litebucket.CheckpointMovedError("a/checkpoints/x", "a/checkpoints/y", 3)))
        self.assertEqual((error.older, error.deleted, str(error)[:9]), ("a/checkpoints/y", 3, "3 objects"))

    def test_the_middleware_with_an_owner_from_the_app(self) -> None:
        # The app looks for what it has written itself, also if our functions leave that out.
        for name, ours in {"a/b": {"a/b"}, "/a/b": {"a/b"}, "a//b/": {"a/b"}, " a": {" a"}, "/": set(), "a/../b": set(), "a\nb": set(), 7: set(), None: set(), "": set()}.items():
            for prefix in (name, lambda _, name=name: name):
                heard = []
                with contextlib.redirect_stderr(io.StringIO()) as said:
                    self.assertEqual(self.ask(prefix, owner=heard.append), ([200], ours), name)
                self.assertEqual((heard, said.getvalue()), ([name], ""))
                if ours:
                    self.ask(prefix, "GET", owner=self.fail)

    def test_the_middleware_leaves_out_a_request_with_a_name_that_is_refused(self) -> None:
        with mock.patch.object(litebucket, "_SAID", set()), contextlib.redirect_stderr(io.StringIO()) as said:
            for name in ("a/../secret", "b/../secret", "a\nsecret", "a\\secret"):
                for method in ("POST", "GET"):
                    self.assertEqual(self.ask(lambda _, name=name: name, method), ([200], set()), name)
            self.assertEqual(self.ask(lambda _: 7, "GET"), ([200], set()))
            with self.assertRaisesRegex(ValueError, "it isn't text, but int"):
                self.ask(lambda _: 7)
        lines = said.getvalue().splitlines()
        self.assertEqual((len(lines), "secret" in said.getvalue()), (4, False), lines)

    def test_the_middleware_hears_a_server_of_an_older_version(self) -> None:
        for name, woken in (("app/production", True), ("/app/production/", True), ("a/../b", False)):
            now = int(time.time())
            sign = f"{now}." + hmac.new(b"s", f"lb-notify:{name}:5:{now}".encode(), hashlib.sha256).hexdigest()
            answers, asked = self.ask(None, body=json.dumps({"prefix": name, "txid": 5}).encode(), path=middleware.COMMIT_NOTIFY_PATH, headers=[(b"x-litebucket-notify-sig", sign.encode())])
            self.assertEqual((answers[0], asked), (200, {"app/production"} if woken else set()))

    @contextlib.contextmanager
    def bucket(self, *there: str):
        """These places have something in the bucket. Gives what was asked for, and what was said on stderr."""
        asked: list = []
        with (
            mock.patch("litebucket._exists", side_effect=lambda name: asked.append(name) or name in there),
            mock.patch.object(litebucket, "_SAID", set()),
            contextlib.redirect_stderr(io.StringIO()) as said,
        ):
            yield asked, said

    IDS = ["a b", "user@example.com", "-run-", "run-", "-1", "x" * 49, "\u00e91", "/home/user/a-very-long-name-of-a-folder/with-files", "<20261228.1.abcdef.0123456789@mail.example.com>", "x" * 47 + "-yz", " a", "a.b", "-" * 60 + "b"]
    # Each function needs a database that is there already, or it doesn't. Only the first ones raise, and the targets say so.
    THERE = {
        "shred_prefix", "branch", "branch, a copy of", "gc_branches", "diff_prefixes", "diff_prefixes, with", "merge_branch", "promote_branch", "set_branch_ttl", "OverlaySession.create",
        "AgentCheckpointStore.save_checkpoint", "AgentCheckpointStore.branch_sandbox", "AgentCheckpointStore.diff", "AgentCheckpointStore.promote", "AgentCheckpointStore.merge",
        "AgentCheckpointStore.set_ttl", "open_database", "sqlalchemy_creator", "AgentCheckpointStore.open_branch",
    }
    TARGETS = {"branch, to", "branch, to a copy", "merge_branch, into", "promote_branch, onto"}

    def test_the_older_place_of_an_id(self) -> None:
        for id, place in itertools.product(self.IDS, (store().checkpoint_prefix, store().sandbox_prefix)):
            before = re.sub(r"[^a-zA-Z0-9_-]", "-", id.strip()).strip("-")[:48]  # v0.8.1 and older
            self.assertEqual(litebucket._older_place(place(id)), f"{place('one')[:-3]}{before}", ascii(id))
        # These had a random place, or have never moved.
        for id in ("\u00e9", "\u65e5\u672c", "-", "--", "step-1", "a_b", "x" * 48, ""):
            self.assertIsNone(litebucket._older_place(store().checkpoint_prefix(id)), ascii(id))
        # Nobody can choose an id whose place is another one's.
        for id in self.IDS:
            place = store().checkpoint_prefix(id).rpartition("/")[2]
            for chosen in (place, f"{place}x", place.upper()):
                if chosen != id:
                    with contextlib.redirect_stderr(io.StringIO()):
                        self.assertNotEqual(store().checkpoint_prefix(chosen), store().checkpoint_prefix(id))
        # An ordinary database can have such a name by chance.
        for digits, folder in itertools.product((32, 40, 64), ("base", "base/checkpoints", "base/sandboxes", "base/checkpoints/x", "checkpoints", "base/mycheckpoints")):
            self.assertIsNone(litebucket._older_place(f"{folder}/v1.{'a1' * (digits // 2)}"))
            self.assertIsNone(litebucket._older_place(f"{folder}/v1.id-{'g1' * (digits // 2)}"))
            older = litebucket._older_place(f"{folder}/v1.id-{'a1' * (digits // 2)}")
            self.assertEqual(older, f"{folder}/v1" if digits == 32 and folder in ("base/checkpoints", "base/sandboxes") else None)

    def test_a_checkpoint_that_is_still_at_its_older_place(self) -> None:
        self.assertLessEqual(self.THERE | self.TARGETS, {*EXACT, *IN_AN_ADDRESS})
        for id, (function, take) in itertools.product(self.IDS, {**EXACT, **IN_AN_ADDRESS}.items()):
            place = store().checkpoint_prefix(id)
            older = litebucket._older_place(place)
            with self.subTest(function=function, id=ascii(id)), self.bucket(older) as (asked, said):
                if function in self.THERE:
                    with self.assertRaises(litebucket.CheckpointMovedError) as error:
                        self.outcome(take, place)
                    self.assertEqual((error.exception.older, error.exception.deleted, said.getvalue()), (older, None, ""))
                    self.assertIn(f"had it at {older!r}", str(error.exception))
                    # The line in it copies the rows to the new place.
                    line, begin = re.search(r"copy them: litebucket\.(branch\(.*?, copy=True\))\. If they are .* a new one: (sqlite3\.connect\(.*\))\Z", str(error.exception)).groups()
                    self.assertIn(f"file:{place}?".encode(), self.outcome(lambda _: eval(begin, {"sqlite3": sqlite3, "litebucket": litebucket}), ""))  # noqa: B023
                    self.assertEqual(self.outcome(lambda _: eval(line, {"branch": litebucket.branch}), ""), f"{older} {place}".encode())  # noqa: B023
                elif function == "prefix_exists":
                    self.assertFalse(take(place))
                    take(place)
                    self.assertEqual(said.getvalue().count("\n"), 1)
                    self.assertIn(f"at {older!r}", said.getvalue())
                else:
                    self.assertIn(place.encode(), self.outcome(take, place))
                    self.assertEqual((len(asked), said.getvalue().count(repr(older))), (2, 1) if function in self.TARGETS else (0, 0))
            # Something is at the new place, or nothing at both.
            for there in ((place, older), ()):
                if function not in ("shred_prefix", "prefix_exists"):
                    with self.subTest(function=function, id=ascii(id), there=there), self.bucket(*there) as (asked, said):
                        self.assertIn(place.encode(), self.outcome(take, place))
                        self.assertEqual(said.getvalue(), "")
            # The bucket doesn't answer.
            if function in self.THERE | self.TARGETS:
                with mock.patch("litebucket._exists", side_effect=RuntimeError("no answer")), self.assertRaisesRegex(RuntimeError, "no answer"):
                    self.outcome(take, place)

    def test_nobody_asks_the_bucket_for_other_names(self) -> None:
        names = ["a/b", "base/checkpoints/step-1", "base/sandboxes/run_7", "base/checkpoints/" + "x" * 48, "base/checkpoints/a/-b", "-a", "a/-b-", f"a/v1.{'a1' * 16}", f"a/v1.id-{'a1' * 16}"]
        for (function, take), name in itertools.product({**EXACT, **IN_AN_ADDRESS}.items(), names):
            if function != "prefix_exists":
                with self.subTest(function=function, name=name), self.bucket(name) as (asked, _):
                    self.outcome(take, name)
                    self.assertEqual(asked, [])

    def test_when_the_bucket_gives_no_answer(self) -> None:
        library = mock.Mock(**{"litebucket_prefix_exists.return_value": -1})
        with mock.patch("litebucket._lib", return_value=library), mock.patch("litebucket.last_error", return_value="no answer"), mock.patch("litebucket.load"):
            for take in (litebucket.prefix_exists, litebucket.open_database, litebucket.shred_prefix):
                with self.assertRaisesRegex(RuntimeError, "no answer"):
                    take(store().checkpoint_prefix("a b"))
        # Another bucket can't be asked.
        place = store().checkpoint_prefix("a b")
        with self.bucket("base/checkpoints/a-b") as (asked, _):
            self.outcome(lambda name: litebucket.open_database(name, bucket="other"), place)
        self.assertEqual(asked, [])

    def test_deleting_a_checkpoint_with_an_older_place(self) -> None:
        place, older = store().checkpoint_prefix("user@example.com"), "base/checkpoints/user-example-com"
        for there, deleted in (((place, older), 5), ((place,), 5), ((), 0)):
            library = shreds({"ok": True, "deleted_objects": deleted})
            with self.subTest(there=there), self.bucket(*there), mock.patch("litebucket._lib", return_value=library):
                if older in there:
                    with self.assertRaisesRegex(litebucket.CheckpointMovedError, f"\\A5 objects were deleted under '{re.escape(place)}'.*had it at '{older}', and something is still there") as error:
                        litebucket.shred_prefix(place)
                    self.assertEqual((error.exception.older, error.exception.deleted), (older, 5))
                else:
                    self.assertEqual(litebucket.shred_prefix(place), {"deleted_objects": deleted})
                self.assertEqual([call.args[:2] for call in library.litebucket_shred.call_args_list], [(place.encode(), 0)])
        # A deletion that has failed halfway says only that.
        library = shreds({"ok": False, "error": "halfway"})
        with self.bucket(place, older) as (asked, _), mock.patch("litebucket._lib", return_value=library), self.assertRaisesRegex(RuntimeError, "halfway"):
            litebucket.shred_prefix(place)
        self.assertNotIn(older, asked)

    def test_ids(self) -> None:
        store, long = AgentCheckpointStore("a"), "x" * 48
        characters = [chr(n) for n in range(32, 127)] + ["\0", "\n", "\u00e9", "e\u0301", "\U0001f600"]
        ids = {id for c in characters for id in (c, f"{c}a", f"a{c}", f"a{c}b")} | {long, long + "1", long + "2"}
        for place in (store.checkpoint_prefix, store.sandbox_prefix):
            places = {id: place(id) for id in ids}
            self.assertEqual(len(set(places.values())), len(ids))
            for id, there in places.items():
                name = there.rpartition("/")[2]
                self.assertEqual((there.count("/"), len(name) <= 48 + 4 + 32), (2, True), ascii(id))
                # An id that fits is the name of its place.
                fits = re.fullmatch("[a-zA-Z0-9_-]{1,48}", id) is not None
                self.assertEqual((name == id, place(name) == there), (fits, fits), ascii(id))
            self.assertNotEqual(place(""), place(""))
            if place == store.sandbox_prefix:
                self.assertRegex(place(), r"\Aa/sandboxes/[0-9a-f]{8}\Z")
            for id in ("a\ud800", "\udc80"):
                with self.assertRaisesRegex(ValueError, "it isn't valid text"):
                    place(id)

    def test_places_that_must_never_change(self) -> None:
        # The same list as in Node: node/litebucket/test/adapters.test.mjs
        for id, name in {
            "step-1": "step-1",
            "-Run_7-": "-Run_7-",
            "x" * 48: "x" * 48,
            "x" * 49: "x" * 48 + ".id-55bb9823e68e05f71c105395b87283af",
            "a b": "a-b.id-c8687a08aa5d6ed2044328fa6a697ab8",
            "Step 7: \u20ac 5": "Step-7----5.id-3104100b886e8fcbb1fdd3cff2cb63d6",
            "\u00e9": ".id-4a99557e4033c3539de2eb65472017ca",
            "\u65e5\u672c": ".id-cf2abf0c5be326cb922a70f8163f9107",
            "\U0001f600!": ".id-5fa5bf2cb48196ebb13a353253082934",
            "a\U0001f600b": "a-b.id-6fba5b2ea783ded096fc2444d540ffbd",
            "/home/user/projects/a-long-name/of-a-folder/and-its-file.py": "home-user-projects-a-long-name-of-a-folder-and-i.id-7609188254d25326d9f1139d7770164f",
            "-a b-": "a-b.id-430e5029b74d70b5cc39869ae32cda17",
            "x" * 47 + "-yz": "x" * 47 + "-.id-71d98d61b30ddab8d9def5cc6640c99a",
        }.items():
            store = AgentCheckpointStore("a")
            self.assertEqual((store.checkpoint_prefix(id), store.sandbox_prefix(id)), (f"a/checkpoints/{name}", f"a/sandboxes/{name}"), ascii(id))


if __name__ == "__main__":
    unittest.main()
