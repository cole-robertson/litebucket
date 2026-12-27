#!/usr/bin/env python3
"""Fails if there is a test file or a package that no job of this CI run has run, or a test that was skipped.

    GH_TOKEN=... scripts/check-every-test-ran.py <owner/repository> <run id>
    scripts/check-every-test-ran.py <log file>...

It compares what is in the repository with what the logs of the jobs say has run, not with what ci.yml says should run.
Up to v0.8.1, CI was green although 16 test files and the unit tests of the program never ran: a `--lib` that was meant
for one package applied to four, and new files were missing in a list.
"""
import json
import os
import re
import subprocess
import sys

# What doesn't run, by name, and why. Everything else has to run. Whatever runs after all has to leave this list.
NOT_RUN = {
    "litebucket-ext src/bin/litebucket-worker.rs": "has no tests of its own, the languages' tests start it",
    "node/litebucket/test/mock_s3.mjs": "no test, but the bucket of the others",
    "without_a_piece_left_a_large_commit_is_not_made_twice": "a known fault that is still open",
    "random_deploys_with_failing_requests_lose_no_commit": "finds older faults now and then",
}


def output(*command):
    return subprocess.run(command, check=True, stdout=subprocess.PIPE, text=True, errors="replace").stdout


def known():
    """Every target that Cargo can test, as "<package> <file>", and every test file of the other languages."""
    files = output("git", "ls-files").splitlines()
    for manifest in files:
        if os.path.basename(manifest) != "Cargo.toml":
            continue
        for package in json.loads(output("cargo", "metadata", "--no-deps", "--format-version=1", "--manifest-path", manifest))["packages"]:
            for target in package["targets"]:
                if not {"example", "bench", "custom-build"} & set(target["kind"]):
                    yield f"{package['name']} {os.path.relpath(target['src_path'], os.path.dirname(package['manifest_path']))}"
    for file in files:
        if not file.endswith(".rs") and re.search(r"(^|/)(tests?|spec)/|(^|/)test_[^/]*$|[._](test|spec)\.\w+$", file):
            yield file


def read(log):
    """What a log says has run, and what it says was skipped."""
    ran, skipped, file = set(), set(), "?"
    for line in log.splitlines():
        line = re.sub(r"^\ufeff?\d{4}-\d\d-\d\dT[\d:.]+Z ", "", re.sub(r"\x1b\[[\d;]*m", "", line))
        if m := re.match(r" +Running (?:unittests )?(\S+) \(\S*/build/([^/]+)/", line):
            file = f"{m[2]} {m[1]}"
            ran.add(file)
        elif m := re.match(r"Running (\S+)$", line):
            file = m[1]
            ran.add(file)
        elif m := re.match(r"test (\S+)(?: - should panic)? \.\.\. (ok|ignored)", line):
            (ran if m[2] == "ok" else skipped).add(m[1].split("::")[-1])
        elif re.search(r"\b[1-9]\d* skips$|^ℹ skipped [1-9]|\bskipped=[1-9]", line):
            skipped.add(f"tests in {file}")
    return ran, skipped


def logs(arguments):
    if os.path.exists(arguments[0]):
        for file in arguments:
            yield file, open(file, errors="replace").read()
        return
    repository, run = arguments
    curl = ["curl", "-fsSL", "--retry", "8", "--retry-all-errors", "-H", f"Authorization: Bearer {os.environ['GH_TOKEN']}"]
    api = f"https://api.github.com/repos/{repository}/actions"
    for job in json.loads(output(*curl, f"{api}/runs/{run}/jobs?per_page=100"))["jobs"]:
        if job["conclusion"] == "success":
            yield job["name"], output(*curl, f"{api}/jobs/{job['id']}/logs")


def main():
    if len(sys.argv) < 2:
        sys.exit(__doc__)
    ran, skipped = set(), set()
    for name, log in logs(sys.argv[1:]):
        r, s = read(log)
        print(f"{name}: {sum(' ' in x or '/' in x for x in r)} test files")
        ran |= r
        skipped |= s
    wanted = set(known())
    bad = [f"no job runs {x}" for x in sorted(wanted - ran - set(NOT_RUN))]
    bad += [f"skipped: {x}" for x in sorted(skipped - ran - set(NOT_RUN))]
    bad += [f"{x} is in NOT_RUN, but it runs, or it's gone" for x in NOT_RUN if x in ran or x not in wanted | skipped]
    for x in bad:
        print(f"::error::{x}")
    if bad:
        sys.exit("Add it to a step of .github/workflows/ci.yml. If it can't run there, put it into NOT_RUN with the reason.")
    print(f"All {len(wanted - set(NOT_RUN))} test files and packages have run.")


if __name__ == "__main__":
    main()
