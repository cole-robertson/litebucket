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
import sys, time
sys.path.insert(0, sys.argv[1])
import litebucket

# Only with batched commits does a thread look after the databases all the time.
db = litebucket.open_database("py-environment/app", sync="batched", disk_cache_mb=0)
db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)")
db.commit()
time.sleep(1)
db.close()
time.sleep(1)
"""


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

    def reads(self) -> Counter:
        """Which thread has asked for which variable, and how often."""
        log = Path(self.folder.name, "log")
        env = os.environ | {
            "LITEBUCKET_BUCKET": "py-environment", "AWS_ACCESS_KEY_ID": "testkey", "AWS_SECRET_ACCESS_KEY": "testsecret",
            "AWS_REGION": "us-east-1", "AWS_ENDPOINT_URL": self.mock_s3.endpoint, "AWS_USE_PATH_STYLE_ENDPOINT": "true",
            "LD_PRELOAD": str(self.getenv), "GETENV_LOG": str(log),
        }
        app = subprocess.run([sys.executable, "-c", APP, str(PKG_ROOT)], env=env, capture_output=True, text=True, timeout=120)
        self.assertEqual(app.returncode, 0, app.stderr)
        return Counter(tuple(line.split("\t")) for line in log.read_text().splitlines())

    def test_the_thread_that_looks_after_the_databases(self) -> None:
        reads = self.reads()
        self.assertTrue(any(thread == "the app" and name == "LITEBUCKET_BUCKET" for thread, name in reads), "it notes nothing")
        self.assertEqual({read: n for read, n in reads.items() if read[0].startswith("litebucket-sche")}, {})


if __name__ == "__main__":
    unittest.main()
