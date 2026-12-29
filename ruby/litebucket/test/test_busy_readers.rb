# frozen_string_literal: true

# Threads that share a connection, beside one with a connection of its own, while another process writes. If a reader waited
# for the other thread, the program would stand still for good. Needs `node`, for the in-memory S3 server.

if (mode = ENV["BUSY_READERS_TEST_MODE"])
  require_relative "../lib/litebucket"
  uri = LiteBucket.database_uri(ENV.fetch("BUSY_READERS_PREFIX"), disk_cache_mb: 0, compact_every: 0, refresh_ms: 200, auto_refresh: true)
  read = "SELECT n FROM a"

  case mode
  when "writer"
    LiteBucket.register!(required: true)
    db = SQLite3::Database.new(uri)
    db.busy_handler_timeout = 5000
    db.execute("CREATE TABLE a (n INT)")
    db.execute("INSERT INTO a VALUES (0)")
    LiteBucket.flush!(db)
    puts "READY"
    $stdout.flush
    loop do
      sleep 0.5
      db.execute("UPDATE a SET n = n + 1")
      LiteBucket.flush!(db)
    end
  else
    LiteBucket.register!(required: true)
    shared, other = Array.new(2) { SQLite3::Database.new(uri).tap { |db| db.busy_handler_timeout = 5000 } }
    begin_with, sql, open_for = { "reads for long" => ["BEGIN", read, 3], "reads" => ["BEGIN", read, 0.005],
                                  "writes" => ["BEGIN IMMEDIATE", "UPDATE a SET n = n + 1", 0.002] }.fetch(mode)
    Array.new(3) { Thread.new { loop { shared.execute(read) and sleep 0.002 } } }
    Thread.new do
      loop do
        other.execute(begin_with)
        other.execute(sql)
        sleep open_for
        other.execute("COMMIT")
        sleep 0.02 if mode == "writes"
      rescue SQLite3::Exception # the other process writes, too
        other.execute("ROLLBACK") if other.transaction_active?
      end
    end
    sleep 8
  end
  puts "GOES ON"
  $stdout.flush
  exit!(0) # its threads still read
end

require "minitest/autorun"
require "securerandom"
require "timeout"
require_relative "../lib/litebucket"

MOCK_S3 = IO.popen(["node", File.expand_path("../../../node/litebucket/test/mock_s3.mjs", __dir__)])
ENDPOINT = MOCK_S3.gets.to_s[/\AREADY (\S+)/, 1] or raise "mock_s3.mjs failed to start"
Minitest.after_run { Process.kill("TERM", MOCK_S3.pid) }

ENV["LITEBUCKET_EXT_PATH"] ||= File.expand_path("../../../target/release/#{LiteBucket.native_lib_filename}", __dir__)
ENV.update(
  "AWS_ENDPOINT_URL" => ENDPOINT, "AWS_REGION" => "us-east-1", "AWS_USE_PATH_STYLE_ENDPOINT" => "true",
  "AWS_ACCESS_KEY_ID" => "testkey", "AWS_SECRET_ACCESS_KEY" => "testsecret", "LITEBUCKET_BUCKET" => "rb-busy"
)

class BusyReadersTest < Minitest::Test
  KINDS = ["reads for long", "reads", "writes"].freeze

  def test_threads_that_share_a_connection_go_on
    env = { "BUSY_READERS_PREFIX" => "t#{SecureRandom.hex(4)}/main" }
    start = lambda do |mode|
      IO.popen(env.merge("BUSY_READERS_TEST_MODE" => mode), [RbConfig.ruby, File.expand_path(__FILE__), { err: %i[child out] }])
    end
    writer = start.call("writer")
    Timeout.timeout(60) { nil until writer.gets.then { |line| line.nil? ? flunk("the writer has ended") : line.start_with?("READY") } }
    programs = KINDS.to_h { |kind| [kind, start.call(kind)] }
    ends = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 60
    programs.each do |kind, program|
      left = [ends - Process.clock_gettime(Process::CLOCK_MONOTONIC), 0.1].max
      said = Timeout.timeout(left) { program.read } rescue flunk("the other thread #{kind}: it stands still")
      assert_match(/GOES ON/, said, "the other thread #{kind}")
    end
  ensure
    [writer, *programs&.values].compact.each { |process| Process.kill("KILL", process.pid) rescue nil }
  end
end
