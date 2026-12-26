# frozen_string_literal: true

# What a process has committed is uploaded while Ruby still runs its `at_exit` handlers. Once it has closed its pipes,
# a server like Falcon kills a worker within 0.1 s. Needs `node`, for the in-memory S3 server.

require "minitest/autorun"
require "securerandom"
require "socket"
require "timeout"
require_relative "../lib/litebucket"

MOCK_S3 = IO.popen({ "MOCK_S3_PUT_MS" => "250" }, ["node", File.expand_path("../../../node/litebucket/test/mock_s3.mjs", __dir__)])
ENDPOINT = MOCK_S3.gets.to_s[/\AREADY (\S+)/, 1] or raise "mock_s3.mjs failed to start"
Minitest.after_run { Process.kill("TERM", MOCK_S3.pid) }

ENV["LITEBUCKET_EXT_PATH"] ||= File.expand_path("../../../target/release/#{LiteBucket.native_lib_filename}", __dir__)
ENV.update(
  "AWS_ENDPOINT_URL" => ENDPOINT, "AWS_REGION" => "us-east-1", "AWS_USE_PATH_STYLE_ENDPOINT" => "true",
  "AWS_ACCESS_KEY_ID" => "testkey", "AWS_SECRET_ACCESS_KEY" => "testsecret", "LITEBUCKET_BUCKET" => "rb-process-end"
)

class ProcessEndTest < Minitest::Test
  FLAGS = SQLite3::Constants::Open::READWRITE | SQLite3::Constants::Open::CREATE | SQLite3::Constants::Open::URI
  # Its first handler is the last one to run, and kills the process.
  APP = <<~RUBY
    $app = Process.pid
    at_exit { $last&.call; Process.kill(:KILL, $app) if Process.pid == $app }
    require "litebucket"
    require "net/http"
    SQLite3::ForkSafety.suppress_warnings!
    def say(line) = ($stdout.puts(line); $stdout.flush)
    def open_db = SQLite3::Database.new(LiteBucket.database_uri(ENV["PREFIX"]), flags: #{FLAGS}).tap { |db| db.busy_handler_timeout = 5000 }
    def add(db, id) = db.execute("INSERT INTO t VALUES (?)", [id])
    def lease_owner = JSON.parse(Net::HTTP.get(URI("\#{ENV["AWS_ENDPOINT_URL"]}/rb-process-end/\#{ENV["PREFIX"]}/write_lock.json")))["owner"]
    def loaded? = File.read("/proc/self/maps").include?("liblitebucket")
    def threads = Dir.children("/proc/self/task").size
  RUBY

  def setup
    @prefix = "t#{SecureRandom.hex(4)}"
    db = open_strict
    db.execute("CREATE TABLE t(id INTEGER)")
    db.close
  end

  def test_the_last_commits_are_in_the_bucket_when_the_handlers_are_done
    run_app("LiteBucket.register!; add(open_db, 1); at_exit { add(open_db, 2) }")
    assert_equal [1, 2], rows
  end

  # The handler uploads what is there when it begins. Waiting until nothing is left to upload may take forever.
  def test_a_thread_that_goes_on_writing_does_not_keep_the_process_from_ending
    committed = run_app(<<~RUBY).first.to_i
      LiteBucket.register!
      db, n = open_db, 0
      Thread.new { loop { add(db, n + 1); n += 1; sleep 0.005 } }
      sleep 0.5
      at_exit { say n }
    RUBY
    assert_operator committed, :>, 0
    assert_empty (1..committed).to_a - rows
  end

  def test_after_process_daemon_too
    run_app("LiteBucket.register!; Process.daemon(true, true); $app = Process.pid; add(open_db, 1)")
    assert_equal [1], rows
  end

  # Minitest and Sinatra run the whole program in a handler that comes after ours.
  def test_a_program_in_an_earlier_handler_still_commits_from_memory
    said = run_app(<<~RUBY)
      at_exit { db = open_db; add(db, 0); t = Time.now; 20.times { |i| add(db, i) }; say Time.now - t < 2; say LiteBucket.draining? }
      LiteBucket.register!
    RUBY
    assert_equal %w[true false], said
  end

  def test_a_forked_child_leaves_the_commits_and_the_lease_of_its_parent_alone
    said = run_app(<<~RUBY)
      LiteBucket.register!
      db = open_db
      10.times do |i|
        add(db, i)
        Process.wait(fork {})
        say $?.success? && !lease_owner.empty?
      end
    RUBY
    assert_equal ["true"] * 10, said
    assert_equal (0...10).to_a, rows
  end

  def test_without_a_database_nothing_happens
    skip "needs /proc" unless File.exist?("/proc/self/maps")
    bucket = TCPServer.new("127.0.0.1", 0)
    env = { "AWS_ENDPOINT_URL" => "http://127.0.0.1:#{bucket.addr[1]}" }
    assert_equal %w[false], run_app("$last = -> { say loaded? }", env), "the gem alone loads the library"
    assert_equal %w[true true], run_app("LiteBucket.register!; n = threads; $last = -> { say loaded?; say threads == n }", env)
    assert_equal :wait_readable, bucket.accept_nonblock(exception: false), "a request to the bucket"
  end

  private

  def run_app(code, env = {})
    out, app = IO.pipe
    pid = Process.spawn({ "PREFIX" => @prefix, **env }, RbConfig.ruby, "-I#{File.expand_path("../lib", __dir__)}", "-e", APP + code, out: app)
    app.close
    Timeout.timeout(60) { out.readlines(chomp: true) }
  ensure
    Process.kill(:KILL, pid)
    Process.wait(pid)
  end

  def rows
    db = open_strict
    db.execute("SELECT id FROM t ORDER BY id").flatten
  ensure
    db&.close
  end

  def open_strict
    LiteBucket.register!(required: true)
    SQLite3::Database.new(LiteBucket.database_uri(@prefix, sync: :strict, write_lease: false), flags: FLAGS)
  end
end
