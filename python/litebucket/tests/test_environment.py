"""No thread of ours reads the environment: if the app changes it just then, `getenv` reads memory that is gone, and the process crashes."""

import os
import subprocess
import sys
import tempfile
import unittest
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from test_litebucket import PKG_ROOT, MockS3Process  # noqa: E402

# Takes the place of the C library's, and writes down which thread asks for which variable.
GETENV = r"""
#define _GNU_SOURCE
#include <fcntl.h>
#include <stdio.h>
#include <string.h>
#include <sys/prctl.h>
#include <sys/syscall.h>
#include <unistd.h>
extern char **environ;
static char *find(const char *name) {
  size_t n = strlen(name);
  for (char **e = environ; e && *e; e++) if (!strncmp(*e, name, n) && (*e)[n] == '=') return *e + n + 1;
  return 0;
}
static char *note(const char *name) {
  static int log = -1;
  if (log < 0 && find("GETENV_LOG")) log = open(find("GETENV_LOG"), O_CREAT | O_WRONLY | O_APPEND | O_CLOEXEC, 0600);
  char thread[17] = "", line[300];
  prctl(PR_GET_NAME, thread);
  int n = snprintf(line, sizeof line, "%s\t%s\n", syscall(SYS_gettid) == getpid() ? "the app" : thread, name);
  if (log >= 0 && write(log, line, n) < 0) {}
  return find(name);
}
char *getenv(const char *name) { return note(name); }
char *secure_getenv(const char *name) { return note(name); }
"""

APP = """
import ctypes, sys, time
sys.path.insert(0, sys.argv[1])
import litebucket

def database(name, **options):
    db = litebucket.open_database(f"py-environment/{name}", disk_cache_mb=0, **options)
    db.isolation_level = None
    db.execute("CREATE TABLE IF NOT EXISTS t (id INTEGER PRIMARY KEY, v)")
    return db

def write(db, size, times=1):
    for _ in range(times):
        db.execute("INSERT INTO t (v) VALUES (zeroblob(?))", (size,))
        db.execute("PRAGMA litebucket_flush")

# Only with batched commits does a thread look after the databases all the time.
batched = database("batched", sync="batched", write_lease=True)
ctypes.CDLL(None).getenv(b"IT IS OPEN")
strict = database("strict", refresh_ms=100)
for db in (batched, strict):
    write(db, 10, times=12)  # with three cleanups
    write(db, 3_000_000)
    write(db, 20_000_000)
for _ in range(5):
    time.sleep(0.15)
    strict.execute("SELECT count(*) FROM t").fetchone()
batched.close()
strict.close()
time.sleep(1)
batched = database("batched", sync="batched", write_lease=True)
write(batched, 10)
batched.close()
"""
# What the C library itself needs, for example to look up a name.
OF_THE_SYSTEM = {"RES_OPTIONS", "LOCALDOMAIN", "RESOLV_HOST_CONF", "GCONV_PATH", "LOCPATH"}


@unittest.skipUnless(sys.platform == "linux", "it takes the place of the C library's `getenv`")
class TestEnvironment(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.mock_s3 = MockS3Process()
        cls.folder = tempfile.TemporaryDirectory()
        cls.getenv = Path(cls.folder.name, "getenv.so")
        subprocess.run(["cc", "-shared", "-fPIC", "-x", "c", "-", "-o", str(cls.getenv)], input=GETENV, text=True, check=True)

    @classmethod
    def tearDownClass(cls) -> None:
        cls.mock_s3.close()
        cls.folder.cleanup()

    def test_only_the_app_reads_it(self) -> None:
        log = Path(self.folder.name, "log")
        env = os.environ | {
            "LITEBUCKET_BUCKET": "py-environment", "AWS_ACCESS_KEY_ID": "testkey", "AWS_SECRET_ACCESS_KEY": "testsecret",
            "AWS_REGION": "us-east-1", "AWS_ENDPOINT_URL": self.mock_s3.endpoint, "AWS_USE_PATH_STYLE_ENDPOINT": "true",
            "LITEBUCKET_COMPACT_EVERY": "4", "LD_PRELOAD": str(self.getenv), "GETENV_LOG": str(log),
        }
        app = subprocess.run([sys.executable, "-c", APP, str(PKG_ROOT)], env=env, capture_output=True, text=True, timeout=120)
        self.assertEqual(app.returncode, 0, app.stderr)
        reads = [tuple(line.split("\t")) for line in log.read_text().splitlines()]
        self.assertIn(("the app", "LITEBUCKET_BUCKET"), reads, "it notes nothing")
        after = reads[reads.index(("the app", "IT IS OPEN")) :]
        others = Counter(read for read in after if read[0] != "the app" and read[1] not in OF_THE_SYSTEM)
        self.assertEqual(others, Counter(), "which thread has read which variable, and how often")


if __name__ == "__main__":
    unittest.main()
