#!/usr/bin/env bash
# Multi-GB RustFS scale benchmark for LiteBucket OverlayFS + 3-way merge + L2 eviction.
# Usage: LITEBUCKET_SCALE_GB=2 ./scripts/bench-overlay-scale-rustfs.sh
set -euo pipefail
cd "$(dirname "$0")/.."

SCALE_GB="${LITEBUCKET_SCALE_GB:-2}"
CACHE_MB="${LITEBUCKET_DISK_CACHE_MB:-16}"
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
  *) echo "RustFS benchmark requires Linux x86_64 or aarch64" >&2; exit 1 ;;
esac

curl -fsSL --retry 3 "https://github.com/rustfs/rustfs/releases/download/1.1.0/rustfs-linux-$arch-musl-v1.1.0.zip" -o "$root/rustfs.zip"
echo "$digest  $root/rustfs.zip" | sha256sum -c -
python3 -m zipfile -e "$root/rustfs.zip" "$root"
chmod +x "$root/rustfs"
mkdir -p "$root/data" "$root/cache"

export AWS_ENDPOINT_URL=http://127.0.0.1:18993
export AWS_REGION=us-east-1
export LITEBUCKET_BUCKET="overlay-scale-${SCALE_GB}gb"
export AWS_ACCESS_KEY_ID="$(python3 -c 'import secrets; print(secrets.token_hex(8))')"
export AWS_SECRET_ACCESS_KEY="$(python3 -c 'import secrets; print(secrets.token_hex(16))')"
export RUSTFS_ACCESS_KEY="$AWS_ACCESS_KEY_ID"
export RUSTFS_SECRET_KEY="$AWS_SECRET_ACCESS_KEY"
export LITEBUCKET_DISK_CACHE_DIR="$root/cache"
export LITEBUCKET_DISK_CACHE_MB="$CACHE_MB"
export LITEBUCKET_RAM_CACHE_MB=32
export RUSTFS_ADDRESS=127.0.0.1:18993
export RUSTFS_CONSOLE_ENABLE=false
export LITEBUCKET_RUSTFS_SCALE=1
export LITEBUCKET_SCALE_GB="$SCALE_GB"

"$root/rustfs" "$root/data" >"$root/server.log" 2>&1 &
pid=$!
curl -sS --retry 15 --retry-delay 1 --retry-connrefused -o /dev/null "$AWS_ENDPOINT_URL/"

cargo test --release -p litebucket-vfs --test overlay_rustfs overlay_scale_rustfs -- --ignored --nocapture
