# frozen_string_literal: true

# A real Puma with our plugin gets a SIGTERM while commits wait in memory for their upload. They have to
# be in the bucket afterwards, the write lease has to be free, and Puma has to end without an error.
# Needs `node`, for the in-memory S3 server, and the puma gem.

require "minitest/autorun"
require "net/http"
require "open3"
require "securerandom"
require "socket"
require "tmpdir"
require_relative "../lib/litebucket"

Encoding.default_external = Encoding::UTF_8 # Puma's log has a few emoji

EXT_PATH = ENV.fetch("LITEBUCKET_EXT_PATH") do
  File.expand_path("../../../target/release/#{LiteBucket.native_lib_filename}", __dir__)
end
raise "Missing liblitebucket shared library at #{EXT_PATH}" unless File.exist?(EXT_PATH)

# Slow uploads: a bucket that answers at once has everything before Puma ends, also without a drain.
MOCK_S3 = IO.popen({ "MOCK_S3_PUT_MS" => "250" }, ["node", File.expand_path("../../../node/litebucket/test/mock_s3.mjs", __dir__)])
ENDPOINT = MOCK_S3.gets.to_s[/\AREADY (\S+)/, 1] or raise "mock_s3.mjs failed to start"
Minitest.after_run { Process.kill("TERM", MOCK_S3.pid) }

ENV.update(
  "AWS_ENDPOINT_URL" => ENDPOINT, "AWS_REGION" => "us-east-1", "AWS_USE_PATH_STYLE_ENDPOINT" => "true",
  "AWS_ACCESS_KEY_ID" => "testkey", "AWS_SECRET_ACCESS_KEY" => "testsecret", "LITEBUCKET_BUCKET" => "rb-puma",
  "LITEBUCKET_EXT_PATH" => EXT_PATH
)
LiteBucket.register!(EXT_PATH, required: true)

class PumaShutdownTest < Minitest::Test
  ROWS = 20
  APP = <<~RUBY
    require "litebucket"
    LiteBucket.register!(required: true)
    DB = Hash.new do |h, pid|
      h[pid] = SQLite3::Database.new(LiteBucket.database_uri(ENV.fetch("PREFIX"), flush_ms: 60_000, disk_cache_mb: 0))
      h[pid].busy_handler_timeout = 5000
      h[pid]
    end
    WRITE = Mutex.new
    at_exit { exit!(true) } if ENV["ENDS_HARD"]
    run(lambda do |env|
      WRITE.synchronize { DB[Process.pid].execute("INSERT INTO t (v) VALUES (?)", [env["QUERY_STRING"]]) }
      [200, { "content-type" => "text/plain" }, ["ok"]]
    end)
  RUBY

  def setup
    @prefix = "p#{SecureRandom.hex(4)}/main"
    db = open_db
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
    LiteBucket.flush!(db)
    db.close
  end

  def test_single = assert_clean_shutdown("")

  def test_cluster = assert_clean_shutdown("workers 1\n")

  # Kamal and Docker images often run Puma with this off.
  def test_single_without_the_sigterm_exception = assert_clean_shutdown("raise_exception_on_sigterm false\n")

  # Solid Queue in `async` mode does that if a job doesn't stop in time. The handlers that upload at the end don't run
  # then, so only the plugin's stop hook can save the last commits.
  def test_an_app_that_ends_hard = assert_clean_shutdown("", "ENDS_HARD" => "1")

  private

  def assert_clean_shutdown(config, env = {})
    status, log = run_puma(config, env) { |http| ROWS.times { |i| assert_equal "200", http.get("/?#{i}").code } }

    started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
    db = open_db
    assert_equal ROWS, db.get_first_value("SELECT count(*) FROM t"), log
    db.execute("INSERT INTO t (v) VALUES ('next server')")
    waited = Process.clock_gettime(Process::CLOCK_MONOTONIC) - started
    db.close

    refute_match(/ThreadError|trap context|Error/, log)
    assert(status.success? || status.termsig == 15, "#{status}: #{log}")
    assert_operator waited, :<, 2, "the write lease was not given up"
  end

  def open_db
    db = SQLite3::Database.new(LiteBucket.database_uri(@prefix, sync: :strict, disk_cache_mb: 0))
    db.busy_handler_timeout = 10_000
    db
  end

  def run_puma(config, env)
    Dir.mktmpdir do |dir|
      port = TCPServer.open("127.0.0.1", 0) { |s| s.addr[1] }
      File.write("#{dir}/config.ru", APP)
      File.write("#{dir}/puma.rb", "plugin :litebucket\nbind 'tcp://127.0.0.1:#{port}'\nthreads 2, 2\n#{config}")
      env = { "PREFIX" => @prefix, "RUBYLIB" => File.expand_path("../lib", __dir__), **env }
      Open3.popen2e(env, "puma", "-C", "#{dir}/puma.rb", "#{dir}/config.ru") do |_in, out, wait|
        log = +""
        reader = Thread.new { out.each_line { |line| log << line } }
        http = Net::HTTP.new("127.0.0.1", port)
        connect(http, log)
        yield http
        http.finish
        Process.kill("TERM", wait.pid)
        assert wait.join(20), "Puma did not stop: #{log}"
        reader.join
        return [wait.value, log]
      end
    end
  end

  def connect(http, log)
    200.times do
      return http.start
    rescue Errno::ECONNREFUSED
      sleep 0.1
    end
    flunk "Puma did not start: #{log}"
  end
end
