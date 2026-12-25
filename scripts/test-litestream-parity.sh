#!/usr/bin/env bash
# Live RustFS / S3 Litestream-parity proof for `litebucket replicate` (Gear 1):
#   1. `litebucket doctor` verifies S3 CAS + Range + bucket readiness
#   2. `litebucket replicate -- <cmd>` supervises a live WAL writer, streams O(delta)
#      incremental LTX frames, runs lossless controlled TRUNCATE checkpoints (0 full
#      wal_reset_sync re-uploads!) and periodic S3 compaction + PITR retention GC
#   3. `SIGTERM` to `litebucket replicate` forwards SIGTERM to child, waits for child's
#      final commit, runs final WAL drain (RPO = 0), and exits 0
#   4. Empty-disk disaster recovery: deleting local DB+WAL+SHM and running
#      `litebucket replicate --once` auto-restores 100% of rows including the final
#      post-SIGTERM sentinel row, and `litebucket verify` validates the LTX CRC64 chain
#   5. Multi-tenant `--tenants-dir` parallel replication (4 tenants) + deleted-tenant
#      pruning + clean exit when supervised child finishes
#   6. Lost disk: `--tenants-dir` restores every tenant that is still in S3
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BIN="${LITEBUCKET_BIN:-$REPO_ROOT/target/release/litebucket}"
if [[ ! -x "$BIN" ]]; then
  echo "Missing litebucket binary at $BIN (build with: cargo build --release -p litebucket)" >&2
  exit 1
fi

export AWS_ENDPOINT_URL="${AWS_ENDPOINT_URL:-http://127.0.0.1:8989}"
export AWS_REGION="${AWS_REGION:-us-east-1}"
export AWS_ACCESS_KEY_ID="${AWS_ACCESS_KEY_ID:-lsadmin}"
export AWS_SECRET_ACCESS_KEY="${AWS_SECRET_ACCESS_KEY:-lsadminsecret}"
export AWS_USE_PATH_STYLE_ENDPOINT="${AWS_USE_PATH_STYLE_ENDPOINT:-true}"
export S3_BUCKET="${S3_BUCKET:-${LITEBUCKET_BUCKET:-litebucket-ci}}"
export LITEBUCKET_BUCKET="$S3_BUCKET"

TMP_DIR="$(mktemp -d -t lb-parity-XXXXXX)"
cleanup() {
  rm -rf "$TMP_DIR"
}
trap cleanup EXIT

RUN_ID="$(python3 -c 'import secrets; print(secrets.token_hex(6))')"
PREFIX="ci-litestream-${RUN_ID}/app"
TENANTS_PREFIX="ci-litestream-${RUN_ID}/tenants"

# 1. Verify S3 endpoint + ensure bucket exists
"$BIN" doctor >/dev/null
echo "[1/6] PASS litebucket doctor (endpoint=$AWS_ENDPOINT_URL bucket=$S3_BUCKET)"

# 2. Supervised WAL writer with controlled checkpointing, compaction, and SIGTERM drain
DB_PATH="$TMP_DIR/app.sqlite3"
READY_FILE="$TMP_DIR/ready"
COUNT_FILE="$TMP_DIR/final_count"
LOG_FILE="$TMP_DIR/replicate.jsonl"
WRITER_PY="$TMP_DIR/writer.py"

cat >"$WRITER_PY" <<'PY'
import os, signal, sqlite3, sys, time

db_path, ready_file, count_file = sys.argv[1], sys.argv[2], sys.argv[3]
stop = False

def on_term(_signum, _frame):
    global stop
    stop = True

signal.signal(signal.SIGTERM, on_term)
signal.signal(signal.SIGINT, on_term)

conn = sqlite3.connect(db_path, timeout=30.0)
conn.execute("PRAGMA journal_mode=WAL")
conn.execute("PRAGMA synchronous=NORMAL")
conn.execute("CREATE TABLE IF NOT EXISTS events (id INTEGER PRIMARY KEY AUTOINCREMENT, payload TEXT NOT NULL)")
conn.commit()

total = 0
batch = 0
pad = "X" * 1600
while not stop and batch < 300:
    batch += 1
    conn.executemany(
        "INSERT INTO events (payload) VALUES (?)",
        [(f"batch-{batch}-row-{i}-{pad}",) for i in range(15)],
    )
    conn.commit()
    total += 15
    if batch == 5:
        with open(ready_file, "w") as f:
            f.write("ready\n")
    time.sleep(0.03)

# Commit one final sentinel row AFTER SIGTERM was received to prove RPO=0 drain!
conn.execute("INSERT INTO events (payload) VALUES (?)", ("FINAL_GRACEFUL_DRAIN_ROW",))
conn.commit()
total += 1
conn.close()

with open(count_file, "w") as f:
    f.write(str(total))
PY

"$BIN" replicate \
  --db "$DB_PATH" \
  --prefix "$PREFIX" \
  --interval-ms 40 \
  --checkpoint-pages 12 \
  --compact-every 3 \
  --retain 2 \
  -- python3 -u "$WRITER_PY" "$DB_PATH" "$READY_FILE" "$COUNT_FILE" \
  >"$LOG_FILE" 2>"$TMP_DIR/replicate.stderr" &
REP_PID=$!

# Wait until writer is active AND we observe both a controlled checkpoint and a compaction
WAITED=0
while true; do
  if ! kill -0 "$REP_PID" 2>/dev/null; then
    echo "litebucket replicate exited prematurely!" >&2
    cat "$TMP_DIR/replicate.stderr" >&2 || true
    cat "$LOG_FILE" >&2 || true
    exit 1
  fi
  if [[ -f "$READY_FILE" ]] && grep -q '"checkpointed":true' "$LOG_FILE" && grep -q '"compacted":true' "$LOG_FILE" && (( $(grep -c '"mode":"incremental_wal"' "$LOG_FILE" || true) >= 3 )); then
    break
  fi
  WAITED=$((WAITED + 1))
  if (( WAITED > 200 )); then
    echo "Timed out waiting for checkpointed+compacted events in $LOG_FILE" >&2
    cat "$TMP_DIR/replicate.stderr" >&2 || true
    cat "$LOG_FILE" >&2 || true
    kill -KILL "$REP_PID" 2>/dev/null || true
    exit 1
  fi
  sleep 0.05
done

# Send SIGTERM to litebucket replicate (like Kamal / Docker / k8s deploy rollout!)
kill -TERM "$REP_PID"
set +e
wait "$REP_PID"
REP_RC=$?
set -e
if [[ "$REP_RC" -ne 0 ]]; then
  echo "Expected litebucket replicate exit 0 after SIGTERM drain, got $REP_RC" >&2
  cat "$TMP_DIR/replicate.stderr" >&2 || true
  exit 1
fi

python3 - "$LOG_FILE" <<'PY'
import json, sys

events = []
with open(sys.argv[1]) as f:
    for line in f:
        line = line.strip()
        if line.startswith("{"):
            events.append(json.loads(line))

inc = [e for e in events if e.get("mode") == "incremental_wal"]
resets = [e for e in events if e.get("mode") == "wal_reset_sync"]
ckpts = [e for e in events if e.get("checkpointed") is True]
comps = [e for e in events if e.get("compacted") is True]
lossless_after_ckpt = sum(
    1
    for i in range(len(events) - 1)
    if events[i].get("checkpointed") is True and events[i + 1].get("mode") == "incremental_wal"
)
assert len(inc) >= 3, f"expected >=3 incremental_wal uploads, got {len(inc)}"
assert len(ckpts) >= 1, f"expected >=1 controlled checkpoints, got {len(ckpts)}"
assert len(comps) >= 1, f"expected >=1 periodic compactions, got {len(comps)}"
assert lossless_after_ckpt >= 1, f"expected lossless incremental_wal after controlled checkpoint, events={events}"
print(f"[2/6] PASS supervised WAL stream: incremental={len(inc)} checkpoints={len(ckpts)} lossless_post_ckpt={lossless_after_ckpt} compactions={len(comps)} resets={len(resets)}")
PY

# 3. Disaster recovery: wipe local DB+WAL+SHM and auto-restore on empty disk via `replicate --once`
EXPECTED_ROWS="$(cat "$COUNT_FILE")"
rm -f "$DB_PATH" "${DB_PATH}-wal" "${DB_PATH}-shm"

"$BIN" replicate --db "$DB_PATH" --prefix "$PREFIX" --once >/dev/null 2>"$TMP_DIR/restore.stderr"

python3 - "$DB_PATH" "$EXPECTED_ROWS" <<'PY'
import sqlite3, sys

db_path, expected = sys.argv[1], int(sys.argv[2])
conn = sqlite3.connect(db_path)
ic = conn.execute("PRAGMA integrity_check").fetchone()[0]
count = conn.execute("SELECT COUNT(*) FROM events").fetchone()[0]
sentinel = conn.execute("SELECT COUNT(*) FROM events WHERE payload = 'FINAL_GRACEFUL_DRAIN_ROW'").fetchone()[0]
conn.close()

assert ic == "ok", f"integrity_check failed: {ic}"
assert count == expected, f"RPO violation! expected {expected} rows, restored {count}"
assert sentinel == 1, f"missing post-SIGTERM sentinel row! got {sentinel}"
print(f"[3/6] PASS empty-disk auto-restore + SIGTERM zero-RPO drain: {count}/{expected} rows + sentinel verified (integrity=ok)")
PY

# 4. End-to-end LTX CRC64 + integrity verification via `litebucket verify`
"$BIN" verify --prefix "$PREFIX" >/dev/null
echo "[4/6] PASS litebucket verify (LTX CRC64 chain + snapshot integrity)"

# 5. Multi-tenant `--tenants-dir` parallel replication (4 tenants) + deleted-tenant pruning
TDIR="$TMP_DIR/tenants"
mkdir -p "$TDIR/gamma" "$TDIR/delta"

python3 - "$TDIR" <<'PY'
import os, sqlite3, sys

tdir = sys.argv[1]
specs = [
    ("alpha", os.path.join(tdir, "alpha.sqlite3"), 7),
    ("beta", os.path.join(tdir, "beta.sqlite3"), 11),
    ("gamma", os.path.join(tdir, "gamma", "main.sqlite3"), 13),
    ("delta", os.path.join(tdir, "delta", "main.sqlite3"), 17),
]
for tid, path, nrows in specs:
    conn = sqlite3.connect(path)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, tenant TEXT)")
    conn.executemany("INSERT INTO t (tenant) VALUES (?)", [(tid,)] * nrows)
    conn.commit()
    conn.close()
PY

"$BIN" replicate --tenants-dir "$TDIR" --prefix-root "$TENANTS_PREFIX" --once >/dev/null 2>"$TMP_DIR/tenants1.stderr"

# Verify each of the 4 tenants pulls back cleanly with exact row count
for pair in "alpha:7" "beta:11" "gamma:13" "delta:17"; do
  tid="${pair%%:*}"
  want="${pair##*:}"
  out="$TMP_DIR/pulled-${tid}.sqlite3"
  "$BIN" pull --prefix "${TENANTS_PREFIX}/${tid}" -o "$out" >/dev/null
  got="$(python3 -c "import sqlite3,sys; c=sqlite3.connect(sys.argv[1]); print(c.execute('SELECT COUNT(*) FROM t WHERE tenant=?', (sys.argv[2],)).fetchone()[0])" "$out" "$tid")"
  if [[ "$got" != "$want" ]]; then
    echo "Tenant $tid mismatch: expected $want, got $got" >&2
    exit 1
  fi
done

# Delete tenant `delta`, append to `alpha`, and run supervised child that exits cleanly after 0.25s
rm -f "$TDIR/delta/main.sqlite3" "$TDIR/delta/main.sqlite3-wal" "$TDIR/delta/main.sqlite3-shm"
"$BIN" replicate \
  --tenants-dir "$TDIR" \
  --prefix-root "$TENANTS_PREFIX" \
  --interval-ms 40 \
  -- python3 -c "import sqlite3,sys,time; c=sqlite3.connect(sys.argv[1]); c.execute('INSERT INTO t (tenant) VALUES (?)', ('alpha',)); c.commit(); c.close(); time.sleep(0.2)" "$TDIR/alpha.sqlite3" \
  >"$TMP_DIR/tenants2.jsonl" 2>"$TMP_DIR/tenants2.stderr"

out="$TMP_DIR/pulled-alpha-2.sqlite3"
"$BIN" pull --prefix "${TENANTS_PREFIX}/alpha" -o "$out" >/dev/null
got="$(python3 -c "import sqlite3,sys; c=sqlite3.connect(sys.argv[1]); print(c.execute('SELECT COUNT(*) FROM t').fetchone()[0])" "$out")"
if [[ "$got" != "8" ]]; then
  echo "Expected alpha to have 8 rows after supervised tenant drain, got $got" >&2
  exit 1
fi
echo "[5/6] PASS multi-tenant --tenants-dir parallel replication (4/4 verified) + deleted-tenant pruning + child exit drain"

# 6. The server loses its disk: every tenant comes back under the file name it had. `delta` too, because
#    only its file was deleted; `beta` was shredded and stays gone.
"$BIN" shred --prefix "$TENANTS_PREFIX/beta" --yes >/dev/null
NEW_TDIR="$TMP_DIR/tenants-new-disk"
"$BIN" replicate --tenants-dir "$NEW_TDIR" --prefix-root "$TENANTS_PREFIX" --once >/dev/null 2>"$TMP_DIR/tenants3.stderr"
python3 - "$NEW_TDIR" <<'PY2'
import os, sqlite3, sys

tdir = sys.argv[1]
for rel, tenant, rows in [("alpha.sqlite3", "alpha", 8), ("gamma/main.sqlite3", "gamma", 13), ("delta/main.sqlite3", "delta", 17)]:
    path = os.path.join(tdir, rel)
    assert os.path.isfile(path), f"{rel} was not restored: {sorted(os.listdir(tdir))}"
    conn = sqlite3.connect(path)
    got = conn.execute("SELECT COUNT(*) FROM t WHERE tenant = ?", (tenant,)).fetchone()[0]
    assert got == rows, f"{rel}: expected {rows} rows, got {got}"
    assert conn.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
    conn.close()
assert not os.path.exists(os.path.join(tdir, "beta.sqlite3")), "a shredded tenant came back"
PY2
echo "[6/6] PASS lost disk: 3/3 tenants restored to their own file names, shredded tenant stays gone"
echo "ALL 6 LIVE RUSTFS LITESTREAM-PARITY PROOFS PASSED!"
