# frozen_string_literal: true

# SQLite's locks belong to the process. If LiteBucket opened the app's database in the app's process,
# closing it there would drop them, and other processes would overwrite the app's commits.
# Needs `node`, for the in-memory S3 server.

require "minitest/autorun"
require "open3"
require "securerandom"
require "timeout"
require "tmpdir"
require_relative "../lib/litebucket"

EXT_PATH = ENV.fetch("LITEBUCKET_EXT_PATH") do
  File.expand_path("../../../target/release/#{LiteBucket.native_lib_filename}", __dir__)
end
raise "Missing liblitebucket shared library at #{EXT_PATH}" unless File.exist?(EXT_PATH)

MOCK_S3 = IO.popen(["node", File.expand_path("../../../node/litebucket/test/mock_s3.mjs", __dir__)])
ENDPOINT = MOCK_S3.gets.to_s[/\AREADY (\S+)/, 1] or raise "mock_s3.mjs failed to start"
Minitest.after_run { Process.kill("TERM", MOCK_S3.pid) }

ENV.update(
  "AWS_ENDPOINT_URL" => ENDPOINT, "AWS_REGION" => "us-east-1", "AWS_USE_PATH_STYLE_ENDPOINT" => "true",
  "AWS_ACCESS_KEY_ID" => "testkey", "AWS_SECRET_ACCESS_KEY" => "testsecret", "LITEBUCKET_BUCKET" => "rb-locks"
)
LiteBucket.register!(EXT_PATH, required: true)

class AppLocksTest < Minitest::Test
  READ = "puts c.execute('SELECT count(*) FROM t')[0][0]; c.close"
  WRITE = "begin; c.execute('BEGIN IMMEDIATE'); puts 'wrote'; rescue SQLite3::BusyException; puts 'refused'; end"

  def test_beside_nothing = check
  def test_beside_a_branch_call = check(before: -> { LiteBucket.local_op({ op: "init", db_path: @db }) })
  def test_beside_a_replicator = check(before: -> { replicate.stop! }, replicator: true)

  private

  def check(before: -> {}, replicator: false)
    Dir.mktmpdir("lb-rb-locks-") do |dir|
      @db = File.join(dir, "app.sqlite3")
      app = SQLite3::Database.new(@db)
      app.execute("PRAGMA journal_mode = WAL")
      app.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)")
      before.call
      # Another process comes and goes. It must not take itself for the last one.
      assert_equal "0", other_process(READ)
      5.times { app.execute("INSERT INTO t DEFAULT VALUES") }
      assert_equal "5", other_process(READ), "the app's commits are lost"

      rep = replicate if replicator
      app.execute("BEGIN IMMEDIATE")
      app.execute("INSERT INTO t DEFAULT VALUES")
      rep&.stop!
      assert_equal "refused", other_process(WRITE), "two writers at the same time"
      app.execute("COMMIT")
      assert_equal "6", other_process(READ)
      app.close
    end
  end

  def replicate
    LiteBucket.start_replicator(dbs: [{ path: @db, prefix: "rb-locks/#{SecureRandom.hex(4)}" }], interval_ms: 50).tap do |rep|
      Timeout.timeout(20) { sleep 0.02 until rep.status["total_syncs"] >= 1 } # a cold start can take a while
    end
  end

  def other_process(code)
    out, status = Open3.capture2e("ruby", "-e", "require 'sqlite3'; c = SQLite3::Database.new(ARGV[0]); #{code}", @db)
    assert status.success?, out
    out.strip
  end
end
