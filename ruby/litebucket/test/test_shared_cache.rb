# frozen_string_literal: true

# With `cache=shared`, SQLite decides by a name that LiteBucket gives it whether two connections use the same database. Needs
# `node`, for the in-memory S3 server.

require "minitest/autorun"
require "securerandom"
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
  "AWS_ACCESS_KEY_ID" => "testkey", "AWS_SECRET_ACCESS_KEY" => "testsecret", "LITEBUCKET_BUCKET" => "rb-shared"
)
LiteBucket.register!(EXT_PATH, required: true)

class SharedCacheTest < Minitest::Test
  FLAGS = SQLite3::Constants::Open::READWRITE | SQLite3::Constants::Open::CREATE | SQLite3::Constants::Open::URI

  def setup
    @run = SecureRandom.hex(4)
    @open = []
  end

  def teardown
    @open.each(&:close)
  end

  def test_a_shared_cache_never_mixes_up_databases
    connect = lambda do |tenant, more = ""|
      uri = "file:main?vfs=litebucket&cache=shared&sync=strict&prefix=#{@run}/#{tenant}#{more}"
      SQLite3::Database.new(uri, flags: FLAGS).tap { |db| @open << db }
    end
    a, b = %w[a b].map(&connect)
    { "a" => a, "b" => b }.each do |tenant, db|
      db.execute("CREATE TABLE t (name)")
      db.execute("INSERT INTO t VALUES (?)", [tenant])
    end
    assert_equal [[["a"]], [["b"]]], [names(a), names(b)]

    old = connect.call("a", "&pin_txid=1")
    assert_raises(SQLite3::Exception) { old.execute("INSERT INTO t VALUES ('into an old state')") }
    assert_equal [["a"]], names(a)

    # With the same address, the cache is shared: this one sees a row that isn't committed.
    same = connect.call("b")
    same.execute("PRAGMA read_uncommitted = 1")
    b.execute("BEGIN")
    b.execute("INSERT INTO t VALUES ('open')")
    assert_equal [["b"], ["open"]], names(same)
    b.execute("ROLLBACK")
  end

  private

  def names(db) = db.execute("SELECT name FROM t ORDER BY 1")
end
