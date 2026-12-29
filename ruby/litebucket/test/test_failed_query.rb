# frozen_string_literal: true

# A query in a transaction needs rows from the bucket, and gets an error. If the app catches it and goes on, all of its transaction is saved, or
# nothing. SQLite ended the transaction, and what the app wrote after that was saved by itself. Needs `node`, for the in-memory S3 server.

require "minitest/autorun"
require "net/http"
require "securerandom"
require_relative "../lib/litebucket"

MOCK_S3 = IO.popen(["node", File.expand_path("../../../node/litebucket/test/mock_s3.mjs", __dir__)])
ENDPOINT = MOCK_S3.gets.to_s[/\AREADY (\S+)/, 1] or raise "mock_s3.mjs failed to start"
Minitest.after_run { Process.kill(:TERM, MOCK_S3.pid) }

ENV["LITEBUCKET_EXT_PATH"] ||= File.expand_path("../../../target/release/#{LiteBucket.native_lib_filename}", __dir__)
ENV.update(
  "AWS_ENDPOINT_URL" => ENDPOINT, "AWS_REGION" => "us-east-1", "AWS_USE_PATH_STYLE_ENDPOINT" => "true",
  "AWS_ACCESS_KEY_ID" => "testkey", "AWS_SECRET_ACCESS_KEY" => "testsecret", "LITEBUCKET_BUCKET" => "rb-failed-query"
)
LiteBucket.register!

class FailedQueryTest < Minitest::Test
  FLAGS = SQLite3::Constants::Open::READWRITE | SQLite3::Constants::Open::CREATE | SQLite3::Constants::Open::URI
  ALL = "SELECT id, length(x) FROM cold"

  def test_half_a_transaction_is_never_saved
    [true, false].product([true, false]).each do |commits, savepoint|
      prefix = a_large_table
      db = open_db(prefix)
      result = begin
        db.transaction(:immediate) do
          db.execute("INSERT INTO log VALUES (1)")
          db.execute("SAVEPOINT s") if savepoint
          error = during_an_outage { assert_raises(SQLite3::InterruptException) { db.execute(ALL) } }
          assert_equal "interrupted", error.message
          assert_includes LiteBucket.last_error, "503"
          assert db.transaction_active?
          db.execute("ROLLBACK TO s") if savepoint
          assert_equal 500, db.execute(ALL).size
          db.execute("INSERT INTO log VALUES (2)")
          raise "the app takes it back" unless commits
        end
        "saved"
      rescue RuntimeError => e
        e.message
      end
      assert_equal commits ? "saved" : "the app takes it back", result
      LiteBucket.flush!(db)
      db.close
      assert_equal commits ? [[1], [2]] : [], open_db(prefix).execute("SELECT id FROM log ORDER BY id")
    end
  end

  def test_an_error_between_two_rows_is_never_the_end_of_them
    prefix = a_large_table
    [0, 250, 499].each do |in_memory|
      db = open_db(prefix, readahead: 1)
      db.execute("BEGIN")
      db.execute("SELECT sum(length(x)) FROM (SELECT x FROM cold LIMIT #{in_memory})")
      rows = []
      during_an_outage do
        assert_raises(SQLite3::InterruptException) { db.execute(ALL) }
        assert_raises(SQLite3::InterruptException) { db.prepare(ALL) { |query| query.each { |row| rows << row } } }
      end
      assert_operator rows.size, :<, 500
      assert_equal 500, db.execute(ALL).size
      db.close
    end
  end

  # The loop in the gem's own documentation only looks at what remains, so it asks again after an error. Here with whichever SQLite the gem brings: 3.55.0
  # went on behind the page that was missing, and said at the end that the copy is done.
  def test_a_backup_never_goes_on_behind_a_page_that_it_did_not_get
    [true, false].product([true, false]).each do |in_a_transaction, beside_a_query|
      db = open_db(a_large_table)
      db.execute("BEGIN") if in_a_transaction
      rows = db.prepare(ALL).tap { |query| query.execute.next } if beside_a_query
      copy = SQLite3::Database.new(":memory:")
      backup = SQLite3::Backup.new(copy, "main", db, "main")
      said = during_an_outage { 200.times.map { backup.step(5) }.find { |code| code != 0 } }
      missing = backup.remaining
      again = Array.new(3) { [backup.step(5), backup.remaining] }
      assert_equal [[said, missing]] * 3, again, "in a transaction: #{in_a_transaction}, beside an open query: #{beside_a_query}"
      assert_includes [9, 266], said # interrupted, I/O error
      assert_equal in_a_transaction, db.transaction_active?
      backup.finish
      rows&.close
    end
  end

  private

  def during_an_outage
    toggle = lambda do |away|
      Process.kill(:USR2, MOCK_S3.pid)
      sleep 0.01 until (Net::HTTP.get_response(URI(ENDPOINT)).code == "503") == away
    end
    toggle.call(true)
    yield
  ensure
    toggle.call(false)
  end

  def a_large_table
    prefix = "t#{SecureRandom.hex(4)}"
    db = open_db(prefix)
    db.execute("CREATE TABLE log(id INTEGER PRIMARY KEY)")
    db.execute("CREATE TABLE cold(id INTEGER PRIMARY KEY, x)")
    db.execute("WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 500) INSERT INTO cold SELECT i, randomblob(3000) FROM n")
    LiteBucket.flush!(db)
    db.close
    prefix
  end

  # A database that was closed just now can still be there, because something in the background uses it. Then the next connection gets its memory, and
  # needs nothing from the bucket. So LiteBucket keeps next to nothing here. SQLite has a memory of its own.
  def open_db(prefix, readahead: 8)
    SQLite3::Database.new("#{LiteBucket.database_uri(prefix, readahead:, disk_cache_mb: 0)}&warmup=off&cache_pages=4", flags: FLAGS)
  end
end
