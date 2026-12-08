#!/usr/bin/env bash
# Sync publishable LiteBucket packages, Ruby gem, workflows, installer, docs-site & README
# from the monorepo to the public `cole-robertson/litebucket` checkout.
set -euo pipefail

SRC="$(cd "$(dirname "$0")/.." && pwd)"
DST="${1:-/tmp/litebucket-public-repo}"

if [ ! -d "$DST/.git" ]; then
  echo "Target public repo checkout not found at $DST" >&2
  echo "Clone first: git clone https://github.com/cole-robertson/litebucket.git $DST" >&2
  exit 1
fi

rsync -a --delete --exclude target "$SRC/crates/" "$DST/crates/"
rsync -a --delete --exclude target "$SRC/laravel-rust-pkg/laravel-litebucket/" "$DST/laravel-rust-pkg/laravel-litebucket/"
rsync -a --delete "$SRC/ruby/litebucket/" "$DST/ruby/litebucket/"
rsync -a --delete "$SRC/.github/workflows/" "$DST/.github/workflows/"
rsync -a --delete "$SRC/scripts/" "$DST/scripts/"
rsync -a --delete --exclude node_modules --exclude .wrangler --exclude dist "$SRC/docs-site/" "$DST/docs-site/"
cp "$SRC/Cargo.toml" "$DST/Cargo.toml"
cp "$SRC/README.md" "$DST/README.md"

# Public repo resolves `laravel-tenanted` from crates.io (not sibling monorepo path).
sed -i 's|, path = "../laravel-tenanted"||g' "$DST/laravel-rust-pkg/laravel-litebucket/Cargo.toml"
chmod +x "$DST/scripts/install.sh" "$DST/scripts/sync-public.sh" "$DST/ruby/litebucket/test/test_multireplica_s3.rb"

echo "Synced monorepo -> $DST cleanly."
git -C "$DST" status --short
