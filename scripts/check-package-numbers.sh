#!/usr/bin/env bash
# The release skips every package number that is already published. So a package whose code has changed
# since the last release needs a new number, or the change never reaches anybody (v0.7.6 to v0.7.8).
# Before a release (--release), that is an error. Otherwise only once somebody has started to change numbers.
set -euo pipefail
cd "$(dirname "$0")/.."
last=$(git describe --tags --abbrev=0 --match 'v*' HEAD^)
number() { grep -m1 -iE '^ *"?version"? *[:=]' | grep -oE '[0-9]+\.[0-9]+\.[0-9]+'; }
left="" new=${1:-}
while IFS='|' read -r name file code; do
  now=$(number < "$file")
  if [ "$now" != "$(git show "$last:$file" | number)" ]; then new=yes
  elif ! git diff --quiet "$last" -- $code; then left+="::error::$name still has the number of $last ($now), but its code has changed"$'\n'; fi
done <<'EOF'
litebucket-cas|crates/litebucket-cas/Cargo.toml|crates/litebucket-cas/src
litebucket-vfs|crates/litebucket-vfs/Cargo.toml|crates/litebucket-vfs/src
litebucket-handoff|crates/litebucket-handoff/Cargo.toml|crates/litebucket-handoff/src
litebucket|crates/litebucket/Cargo.toml|crates/litebucket/src crates/litebucket/assets
laravel-litebucket|laravel-rust-pkg/laravel-litebucket/Cargo.toml|laravel-rust-pkg/laravel-litebucket/src
the Ruby gem|ruby/litebucket/lib/litebucket/version.rb|ruby/litebucket/lib ruby/litebucket/exe crates
the npm package|node/litebucket/package.json|node/litebucket/*.mjs node/litebucket/*.ts crates
the Python wheel|python/litebucket/pyproject.toml|python/litebucket/litebucket crates
EOF
if [ -z "$left" ]; then echo "Every package whose code has changed since $last has a new number."
elif [ -n "$new" ]; then printf %s "$left"; exit 1
else echo "No package number has changed since $last, so nobody is preparing a release."; fi
