# frozen_string_literal: true

# A commit that another writer fenced off is gone. Ruby's durable commits must raise for it, also when
# the connection has committed something else since. Needs `node`, for the in-memory S3 server.

require "minitest/autorun"
require "securerandom"
require "timeout"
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
  "AWS_ACCESS_KEY_ID" => "testkey", "AWS_SECRET_ACCESS_KEY" => "testsecret", "LITEBUCKET_BUCKET" => "rb-lost"
)
LiteBucket.register!(EXT_PATH, required: true)

class LostCommitsTest < Minitest::Test
  # What ActiveRecord does for a model that includes the concern: commit, then the after_commit hook.
  class Order
    class << self
      attr_accessor :connection

      def after_commit(hook) = @hook = hook

      def create(id)
        connection.execute("INSERT INTO t VALUES (?)", [id])
        new.send(@hook)
      end
    end
    include LiteBucket::DurableCommits
  end

  def setup
    @prefix = "t#{SecureRandom.hex(4)}/main"
    # Without a refresh in the background: it could load the other process's row before the next INSERT commits,
    # and then nothing gets lost.
    uri = LiteBucket.database_uri(@prefix, disk_cache_mb: 0, compact_every: 0, refresh_ms: nil, auto_refresh: false)
    @db = SQLite3::Database.new(uri)
    @db.busy_handler_timeout = 5000
    @db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)")
    LiteBucket.flush!(@db)
    Order.connection = @db
  end

  def teardown
    @db.close
  end

  def test_durable_commits_raise_for_their_own_lost_commit
    take_over
    assert_raises(LiteBucket::LostCommitError) { Order.create(1) }
  end

  def test_durable_commits_raise_for_an_earlier_lost_commit_of_the_connection
    lose_row(1)
    assert_raises(LiteBucket::LostCommitError) { Order.create(2) }
    assert_equal [2, 1000], rows_in_bucket
  end

  def test_with_durable_commit_raises_when_its_first_transaction_was_lost
    assert_raises(LiteBucket::LostCommitError) do
      LiteBucket.with_durable_commit(@db) do
        lose_row(1)
        @db.execute("INSERT INTO t VALUES (2)")
      end
    end
    assert_equal [2, 1000], rows_in_bucket
  end

  # What code that knows nothing about LiteBucket sees. "Busy" would invite it to repeat its last write.
  def test_the_raw_error_is_not_a_conflict
    lose_row(1)
    error = assert_raises(SQLite3::AbortException) { @db.execute("PRAGMA litebucket_flush") }
    assert_match(/\ALITEBUCKET_LOST_COMMIT: /, error.message)
    refute_match(/busy|locked|412/i, error.message)
  end

  # The loss is an earlier one. The block's own commit is safe, so running it again would write twice.
  def test_with_retry_does_not_repeat_a_block_because_of_an_earlier_loss
    lose_row(1)
    runs = 0
    assert_raises(LiteBucket::LostCommitError) do
      LiteBucket.with_retry(connection: @db) do
        LiteBucket.with_durable_commit(@db) { @db.execute("INSERT INTO t VALUES (?)", [1 + (runs += 1)]) }
      end
    end
    assert_equal 1, runs
    assert_equal [2, 1000], rows_in_bucket
  end

  def test_a_reported_loss_does_not_fail_the_next_durable_commit
    lose_row(1)
    assert_raises(LiteBucket::LostCommitError) { LiteBucket.flush!(@db) }
    Order.create(2)
    assert_equal [2, 1000], rows_in_bucket
  end

  private

  # Commits a row that nobody flushes, and waits until the background uploader has dropped it.
  def lose_row(id)
    take_over
    fences = batched_fences
    @db.execute("INSERT INTO t VALUES (?)", [id])
    Timeout.timeout(20) { sleep 0.005 until batched_fences > fences }
  end

  def batched_fences
    LiteBucket.prometheus_metrics[/^litebucket_batched_fences_total\{prefix="#{@prefix}"\} (\d+)/, 1].to_i
  end

  # Another process, which doesn't take the lease, publishes the transaction this one would publish next.
  def take_over
    script = <<~'RUBY'
      LiteBucket.register!(ENV.fetch("LITEBUCKET_EXT_PATH"), required: true)
      SQLite3::Database.new(ENV.fetch("DB_URI")).execute("INSERT INTO t VALUES (1000)")
    RUBY
    uri = LiteBucket.database_uri(@prefix, sync: :strict, write_lease: false, disk_cache_mb: 0, compact_every: 0)
    env = { "LITEBUCKET_EXT_PATH" => EXT_PATH, "DB_URI" => uri }
    assert system(env, RbConfig.ruby, "-I", File.expand_path("../lib", __dir__), "-rlitebucket", "-e", script)
  end

  def rows_in_bucket
    reader = SQLite3::Database.new(LiteBucket.database_uri(@prefix, sync: :strict, write_lease: nil, disk_cache_mb: 0))
    reader.execute("SELECT id FROM t ORDER BY id").flatten
  ensure
    reader&.close
  end
end
