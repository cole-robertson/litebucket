#!/usr/bin/env bash
# Disposable, loopback-only S3 server. No account or production credentials needed.
set -euo pipefail
cd "$(dirname "$0")/.."
root=$(mktemp -d)
cleanup() {
  if [[ -n ${pid:-} ]]; then kill "$pid" 2>/dev/null || true; wait "$pid" || true; fi
  rm -rf "$root"
}
trap cleanup EXIT
arch=$(uname -m)
case "$arch" in
  x86_64) digest=13774255d281bd54e0b8d44c63dc9e6923b64fe347eedfd23a2177733a108018 ;;
  aarch64) digest=5677ac0ffcfbdf25a43242194afbe9d0f5f36a3f9d834deb75f3571b60cde1c5 ;;
  *) echo "RustFS proof requires Linux x86_64 or aarch64" >&2; exit 1 ;;
esac
curl -fsSL --retry 3 "https://github.com/rustfs/rustfs/releases/download/1.1.0/rustfs-linux-$arch-musl-v1.1.0.zip" -o "$root/rustfs.zip"
echo "$digest  $root/rustfs.zip" | sha256sum -c -
python3 -m zipfile -e "$root/rustfs.zip" "$root"
chmod +x "$root/rustfs"
mkdir "$root/data"
export AWS_ENDPOINT_URL=http://127.0.0.1:18991 AWS_REGION=us-east-1 LITEBUCKET_BUCKET=overlay-test
export AWS_ACCESS_KEY_ID="$(python3 -c 'import secrets; print(secrets.token_hex(8))')"
export AWS_SECRET_ACCESS_KEY="$(python3 -c 'import secrets; print(secrets.token_hex(16))')"
export RUSTFS_ACCESS_KEY="$AWS_ACCESS_KEY_ID" RUSTFS_SECRET_KEY="$AWS_SECRET_ACCESS_KEY"
export LITEBUCKET_DISK_CACHE_DIR="$root/cache" LITEBUCKET_DISK_CACHE_MB=64
export RUSTFS_ADDRESS=127.0.0.1:18991 RUSTFS_CONSOLE_ENABLE=false
"$root/rustfs" "$root/data" >"$root/server.log" 2>&1 &
pid=$!
curl -sS --retry 15 --retry-delay 1 --retry-connrefused -o /dev/null "$AWS_ENDPOINT_URL/"
export LITEBUCKET_RUSTFS_PROOF=1
cargo test -p litebucket-vfs --test overlay_rustfs overlay_rustfs -- --exact --ignored --nocapture

# Run the real command in four separate checkout directories and processes.
# Each gets the same remote pin and ring, and executes mutually incompatible DDL.
cargo build -p litebucket --bin litebucket
cli="$(cargo metadata --no-deps --format-version=1 | jq -r .target_directory)/debug/litebucket"
export TOKIO_WORKER_THREADS=2
worker() (
  set -euo pipefail
  id=$1
  mkdir "$root/checkout-$id"
  cd "$root/checkout-$id"
  git init -q
  git -c user.email=fixture@example.invalid -c user.name=fixture -c commit.gpgsign=false commit --allow-empty -qm seed
  "$cli" worktree attach --from prod/db >attach.json
  export DATABASE_URL="$(jq -er .database_url attach.json)" LITEBUCKET_SPECULATIVE=1
  "$cli" sql --rw "BEGIN; ALTER TABLE items ADD COLUMN revision INTEGER; UPDATE items SET revision=$id WHERE id=1; COMMIT"
  "$cli" sql 'SELECT revision FROM items WHERE id=1' | jq -e ".rows[0].revision == $id"
  "$cli" worktree status | jq -e '.overlay_bytes | select(. < 65536)'
)
pids=()
for id in 1 2 3 4; do worker "$id" & pids+=("$!"); done
failed=0
for child in "${pids[@]}"; do wait "$child" || failed=1; done
(( failed == 0 ))
"$cli" sql --prefix prod/db "SELECT count(*) AS n FROM pragma_table_info('items') WHERE name='revision'" | jq -e '.rows[0].n == 0'
echo "Four independent checkouts isolated against RustFS"

# Capture a position strictly between two live transactions. Run the CLI in
# another process against that point and check both sides of its row review.
# A commit has the time of the machine that made it. GitHub's machines sometimes set their clock back by up to a second,
# and then the second one is no longer after t1. So look at the times first, and only then ask for the state.
for try in 1 2 3; do
  "$cli" sql --prefix prod/db --rw "UPDATE items SET value=17 WHERE id=1"
  t1=$(date +%s%3N)
  "$cli" sql --prefix prod/db --rw "UPDATE items SET value=-99 WHERE id=1"
  "$cli" history --prefix prod/db | jq -e --argjson t1 "$t1" '.[-2].timestamp_ms <= $t1 and .[-1].timestamp_ms > $t1' && break
  echo "the clock was set back between two commits (try $try)" >&2
  (( try < 3 ))
  sleep 2
done
"$cli" repro --from prod/db --at "$t1" --out "$root/repro.lbo" -- \
  "$cli" sql --rw 'UPDATE items SET value=value+1 WHERE id=1' >"$root/repro.json"
if ! jq -e '.diff.logical.row_diffs[0].changes[0] | .before.value == 17 and .after.value == 18' "$root/repro.json"; then
  echo "asked for the state at $t1, now it is $(date +%s%3N)" >&2
  cat "$root/repro.json" >&2
  "$cli" history --prefix prod/db >&2
  exit 1
fi
"$cli" sql --prefix prod/db 'SELECT value FROM items WHERE id=1' | jq -e '.rows[0].value == -99'
echo "Historical command and row review verified"

# A stock Python sqlite3 job, a moving Cloud VFS target, and one pending effect.
cargo build -p litebucket-ext
export LITEBUCKET_EXT_PATH="$(dirname "$cli")/liblitebucket.so" PYTHONPATH="$PWD/python/litebucket"
"$cli" sql --prefix prod/db --rw 'CREATE TABLE accounts(id INTEGER PRIMARY KEY, email TEXT, cents INTEGER)'
"$cli" sql --prefix prod/db --rw "INSERT INTO accounts VALUES(1, 'old', 100)"
cat >"$root/job.py" <<'PY'
import os
from contextlib import closing
import litebucket
from litebucket.adapters import defer_side_effect

assert os.environ["LITEBUCKET_SPECULATIVE"] == "1"
with closing(litebucket.connect(os.environ["DATABASE_URL"])) as db, db:
    db.execute("UPDATE accounts SET cents=cents-5 WHERE id=1")
    defer_side_effect(db, "receipt", {"account": 1})
PY
speculate() {
  "$cli" speculate --from prod/db --validate-sql 'SELECT count(*) FROM accounts WHERE cents<0' \
    --changeset-out "$root/$1.lbcs" --report-md "$root/$1.md" --report-html "$root/$1.html" -- \
    python3 "$root/job.py" >"$root/$1.json"
  jq -e '.apply_ready and .outbox[0].kind == "receipt"' "$root/$1.json"
}
speculate clean
"$cli" sql --prefix prod/db --rw "UPDATE accounts SET email='live' WHERE id=1"
"$cli" sql --prefix prod/db --rw "INSERT INTO accounts VALUES(2, 'new', 80)"
"$cli" speculate apply "$root/clean.lbcs" --to prod/db | jq -e '.applied and .outbox_released == 1'
"$cli" sql --prefix prod/db "SELECT email,cents,(SELECT count(*) FROM accounts) AS n FROM accounts WHERE id=1" \
  | jq -e '.rows[0] | .email == "live" and .cents == 95 and .n == 2'
speculate conflict
"$cli" sql --prefix prod/db --rw "UPDATE accounts SET cents=77 WHERE id=1"
if "$cli" speculate apply "$root/conflict.lbcs" --to prod/db 2>"$root/error"; then
  echo "conflicting apply unexpectedly succeeded" >&2
  exit 1
fi
grep -qi conflict "$root/error"
"$cli" sql --prefix prod/db "SELECT cents,(SELECT count(*) FROM _litebucket_outbox WHERE status='pending') AS effects FROM accounts WHERE id=1" \
  | jq -e '.rows[0] | .cents == 77 and .effects == 1'
echo "Python speculative execution, cloud reconciliation and conflict rollback verified"
