#!/bin/bash
# test-with-rails.sh VERSION: what depends on private methods of Rails, with that version. For example: '"~> 8.0.0"'
set -euo pipefail
cd "$(dirname "$0")/.."
gems=$(mktemp -d)
trap 'rm -rf "${gems:?}"' EXIT
printf 'source "https://rubygems.org"\ngem "rails", %s\ngem "sqlite3"\ngem "ffi"\ngem "minitest", "~> 5.0"\n' "$1" > "$gems/Gemfile"
export BUNDLE_GEMFILE="$gems/Gemfile"
bundle install --quiet
bundle exec ruby -e 'require "active_record"; puts "Rails #{ActiveRecord.version}"'
bundle exec ruby -Ilib test/test_cut_off_statements.rb
bundle exec ruby -Ilib test/test_failed_commits.rb
