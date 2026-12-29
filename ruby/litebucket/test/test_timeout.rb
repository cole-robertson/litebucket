# frozen_string_literal: true

# The bucket is away for 12 seconds, and somebody writes. With Rails' usual `timeout`, that fails, and soon at once. An app that wants to wait for
# longer waits, and its write gets through. Needs `node`, for the in-memory S3 server, and ActiveRecord.

require "minitest/autorun"
require "securerandom"
begin
  require "active_record"
rescue LoadError
  warn "ActiveRecord isn't installed, so nothing here is tested"
  exit
end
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
  "AWS_ACCESS_KEY_ID" => "testkey", "AWS_SECRET_ACCESS_KEY" => "testsecret", "LITEBUCKET_BUCKET" => "rb-timeout"
)
LiteBucket.register!(EXT_PATH, required: true)

class TimeoutTest < Minitest::Test
  class Usual < ActiveRecord::Base
    self.abstract_class = true
  end

  class Patient < ActiveRecord::Base
    self.abstract_class = true
  end

  def test_a_gap_of_twelve_seconds
    apps = { Usual => 5_000, Patient => "15000" }.map do |base, timeout|
      base.establish_connection(adapter: "sqlite3", database: LiteBucket.database_uri("t#{SecureRandom.hex(4)}/main"), timeout: timeout)
      base.connection.execute("CREATE TABLE orders (id INTEGER PRIMARY KEY)")
      base.connection.execute("INSERT INTO orders VALUES (1)")
      base
    end
    LiteBucket.flush_all!
    sleep 4 # their leases are over

    began = now
    Process.kill("USR2", MOCK_S3.pid)
    back = Thread.new { sleep(12 - (now - began)); Process.kill("USR2", MOCK_S3.pid) }
    patient = Thread.new { order(Patient); now - began }
    assert_equal "SQLite3::BusyException: database is locked", assert_raises(ActiveRecord::StatementTimeout) { order(Usual) }.message
    sleep 0.05 until now - began > 11
    before = now
    # What the README says to rescue
    error = assert_raises(ActiveRecord::StatementInvalid) { order(Usual) }
    assert_equal "SQLite3::LockedException: database table is locked", error.message
    assert_operator now - before, :<, 0.5
    assert_match(/\Athe bucket hasn't answered for 1\d s/, LiteBucket.last_error)

    assert_includes 11.5..14.5, patient.value
    back.join
    sleep 1
    order(Usual)
    assert_equal [2, 2], apps.map { |base| base.connection.select_value("SELECT count(*) FROM orders") }
  end

  private

  def order(base) = base.connection.execute("INSERT INTO orders DEFAULT VALUES")
  def now = Process.clock_gettime(Process::CLOCK_MONOTONIC)
end
