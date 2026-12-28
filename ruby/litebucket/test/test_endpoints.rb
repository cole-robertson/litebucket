# frozen_string_literal: true

# `/metrics`, `/healthz` and `/ready` of `litebucket-replicate`. Needs `node`, for the in-memory S3 server.

require "minitest/autorun"
require "net/http"
require "open3"
require "securerandom"
require "socket"
require "tmpdir"
require_relative "../lib/litebucket"

MOCK_S3 = IO.popen(["node", File.expand_path("../../../node/litebucket/test/mock_s3.mjs", __dir__)])
ENDPOINT = MOCK_S3.gets.to_s[/\AREADY (\S+)/, 1] or raise "mock_s3.mjs failed to start"
Minitest.after_run { Process.kill("TERM", MOCK_S3.pid) }

ENV["LITEBUCKET_EXT_PATH"] ||= File.expand_path("../../../target/release/#{LiteBucket.native_lib_filename}", __dir__)
ENV.update(
  "AWS_ENDPOINT_URL" => ENDPOINT, "AWS_REGION" => "us-east-1", "AWS_USE_PATH_STYLE_ENDPOINT" => "true",
  "AWS_ACCESS_KEY_ID" => "testkey", "AWS_SECRET_ACCESS_KEY" => "testsecret", "LITEBUCKET_BUCKET" => "rb-endpoints"
)
LiteBucket.register!(required: true)

class EndpointsTest < Minitest::Test
  LIB = File.expand_path("../lib", __dir__)
  EXE = File.expand_path("../exe/litebucket-replicate", __dir__)
  METRICS = "litebucket_wal_prefix_txid"

  def setup
    @dir = Dir.mktmpdir("lb-rb-endpoints-")
    @root = "endpoints/#{SecureRandom.hex(4)}"
    @tools = []
    @db = File.join(@dir, "app.sqlite3")
    SQLite3::Database.new(@db) { |db| db.execute_batch("PRAGMA journal_mode = WAL; CREATE TABLE t (x); INSERT INTO t VALUES (1)") }
    @port = TCPServer.open("127.0.0.1", 0) { |server| server.addr[1] }
  end

  def teardown
    @tools.each { |tool| stop(tool) }
    FileUtils.remove_entry(@dir)
  end

  def test_nothing_is_open_unless_somebody_names_an_address
    tool = start
    wait("the first upload") { said(tool).include?("acquired") }
    listening = Dir.children("/proc/#{tool[:pid]}/task").flat_map { |task| File.read("/proc/#{tool[:pid]}/task/#{task}/children").split }
    sockets = File.readlines("/proc/net/tcp").filter_map { |line| line.split[9] if line.split[3] == "0A" }
    [tool[:pid], *listening].each do |pid|
      own = Dir.glob("/proc/#{pid}/fd/*").filter_map { |fd| File.readlink(fd)[/\Asocket:\[(\d+)\]/, 1] rescue nil }
      assert_empty own & sockets, "a port is open"
    end
  end

  def test_it_answers_as_the_program_does
    tool = start("--metrics-addr", "127.0.0.1:#{@port}")
    wait("ready") { ask("/ready") == ["200", "ready\n"] }
    assert_equal ["200", "ok\n"], ask("/healthz")
    assert_equal ["404", ""], ask("/other")
    metrics = Net::HTTP.get_response("127.0.0.1", "/metrics", @port)
    assert_equal ["200", "text/plain; version=0.0.4; charset=utf-8"], [metrics.code, metrics["content-type"]]
    assert_includes metrics.body, "#{METRICS}{prefix=\"#{@root}/production\"} 1\n"
    assert_includes metrics.body, "litebucket_wal_standstills_total 0\n"
    Net::HTTP.start("127.0.0.1", @port) do |http|
      assert_equal [metrics.body.bytesize.to_s, nil], http.head("/metrics").then { |head| [head["content-length"], head.body] }
      assert_equal "405", http.post("/ready", "x").code
    end
    head = TCPSocket.open("127.0.0.1", @port) { |socket| socket.write("HEAD /ready HTTP/1.1\r\n\r\n") && socket.read }
    assert_match(/\AHTTP\/1\.1 200 .*content-length: 6\r\n.*\r\n\r\n\z/m, head)
    # Somebody who connects and says nothing keeps nobody waiting for long.
    silent = TCPSocket.new("127.0.0.1", @port)
    began = Process.clock_gettime(Process::CLOCK_MONOTONIC)
    assert_equal "200", ask("/ready").first
    assert_operator Process.clock_gettime(Process::CLOCK_MONOTONIC) - began, :<, 5
    silent.close
    # Nor is a request without an end kept in memory for a second.
    endless = "GET /ready HTTP/1.1\r\nx: ".ljust(1 << 16, "x")
    assert_match(/\AHTTP\/1\.1 200 /, TCPSocket.open("127.0.0.1", @port) { |socket| socket.write(endless) && socket.read })
    stop(tool)
    assert_nil ask("/ready"), "the port is still open"
  end

  # The metrics have the names of the customers.
  def test_the_metrics_need_the_token
    start(env: { "LITEBUCKET_METRICS_ADDR" => "127.0.0.1:#{@port}", "LITEBUCKET_METRICS_TOKEN" => "secret" })
    wait("ready") { ask("/ready") == ["200", "ready\n"] }
    [{}, { "Authorization" => "Bearer secreT" }, { "Authorization" => "Bearer secret2" }, { "Authorization" => "secret" }].each do |headers|
      assert_equal ["401", "unauthorized\n"], ask("/metrics", headers), headers.inspect
    end
    assert_includes ask("/metrics", { "authorization" => "Bearer secret" }).last, METRICS
    stop(@tools.last)
    # An empty one is none.
    start("--metrics-addr", "127.0.0.1:#{@port}", env: { "LITEBUCKET_METRICS_TOKEN" => " " })
    wait("ready") { ask("/ready") == ["200", "ready\n"] }
    [{}, { "Authorization" => "Bearer secret" }].each { |headers| assert_equal "200", ask("/metrics", headers).first, headers.inspect }
  end

  # Kamal ends the old container only once the new one is healthy, and the new one waits for the lock of the old one. Each container has a
  # network of its own, unless they share the server's: then the new one finds the port taken.
  def test_a_deploy_in_the_order_of_kamal
    replicate_once # While an app writes all the time, the very first upload can fail and is tried again.
    app = SQLite3::Database.new(@db)
    app.busy_timeout = 5000
    write = Thread.new { (2..).each { |x| break x if Thread.current[:ends]; app.execute("INSERT INTO t VALUES (?)", [x]); sleep 0.005 } }
    other = TCPServer.open("127.0.0.1", 0) { |server| server.addr[1] }
    [[@port, other], [other, other]].each do |before, port|
      @port = before
      old = start("--metrics-addr", "127.0.0.1:#{before}")
      wait("the old one is ready") { ask("/ready") == ["200", "ready\n"] }
      @port = port
      new = start("--metrics-addr", "127.0.0.1:#{port}")
      wait("it waits") { said(new).include?("waiting for previous container") }
      wait("the new one is healthy") { ask("/healthz") == ["200", "ok\n"] }
      if before != port
        code, why = ask("/ready")
        assert_equal "503", code
        assert_match(/\Awaits for another replicator, which has the lock, since \d{4}-\d\d-\d\d \d\d:\d\d:\d\d UTC\. Nothing is backed up here/, why)
        refute_includes why, "/", "a path can have the name of a customer"
      end
      stop(old)
      wait("the new one is ready") { said(new).include?("acquired") && ask("/ready") == ["200", "ready\n"] }
      refute_match(/ERROR|SPLIT-BRAIN|NOTHING IS BACKED UP/, said(old) + said(new))
      stop(new)
    end
    write[:ends] = true
    last = write.value
    replicate_once
    backup = SQLite3::Database.new(LiteBucket.database_uri("#{@root}/production", disk_cache_mb: 0), flags: SQLite3::Constants::Open::READONLY | SQLite3::Constants::Open::URI)
    assert_equal [last - 1, last - 1], backup.get_first_row("SELECT count(*), max(x) FROM t")
    backup.close
    app.close
  end

  def test_the_backup_goes_on_if_the_port_is_taken
    taken = TCPServer.new("127.0.0.1", @port)
    tool = start("--metrics-addr", "127.0.0.1:#{@port}")
    wait("it is said") { said(tool).include?("nobody can ask for /metrics") }
    wait("the backup") { LiteBucket.prefix_exists?("#{@root}/production") }
    sleep 2.5
    assert_equal 1, said(tool).lines.grep(/nobody can ask/).size, said(tool)
    stop(tool)
    refute_includes said(replicate_once("--metrics-addr", "127.0.0.1:#{@port}")), "nobody can ask", "a single pass opens nothing"
    tool = start("--metrics-addr", "127.0.0.1:#{@port}")
    wait("it is said") { said(tool).include?("nobody can ask for /metrics") }
    taken.close
    wait("ready") { ask("/ready") == ["200", "ready\n"] }
    assert_includes said(tool), "can be asked now"
  end

  # Somebody may have copied the whole address of a page.
  def test_an_address_that_is_none
    { "9100" => "9100: nobody can ask for /metrics and /ready there: an address looks like 127.0.0.1:9100. The backup goes on",
      "http://me:secret@127.0.0.1:9100" => "[litebucket] 127.0.0.1:9100: nobody can ask for /metrics and /ready there" }.each do |addr, line|
      tool = start("--metrics-addr", addr)
      wait("it is said") { said(tool).include?(line) }
      wait("the backup") { said(tool).include?("acquired") }
      refute_includes said(tool), "secret"
      stop(tool)
    end
  end

  # Rails has four databases, and an app often writes to only one. The other three find nothing to upload, and don't notice that the bucket is gone.
  def test_quiet_databases_do_not_hide_an_outage
    dbs = %w[a b c].map { |name| File.join(@dir, "#{name}.sqlite3") }
    dbs.each { |db| FileUtils.cp(@db, db) }
    env = { "LITEBUCKET_REPLICATE_DBS" => dbs.map { |db| "#{db}=#{@root}/#{File.basename(db, ".*")}" }.join(",") }
    start("--metrics-addr", "127.0.0.1:#{@port}", "--max-lag-secs", "1", env: env)
    wait("ready") { ask("/ready") == ["200", "ready\n"] }
    File.rename(dbs[0], "#{dbs[0]}-away")
    File.write(dbs[0], "this is no database " * 500)
    wait("one fails") { ask("/metrics").last.include?("litebucket_wal_prefix_failing{prefix=\"#{@root}/a\"} 1") && ask("/ready") == ["503", "unhealthy\n"] }
    sleep 1.5
    assert_equal ["503", "unhealthy\n"], ask("/ready"), "the others don't make up for it"
  end

  # In an app, the port is still there when the replicator has ended by itself.
  def test_it_says_so_if_it_has_ended_by_itself
    code = 'require "litebucket"; LiteBucket.start_replicator(dbs: [{ path: ARGV[0], prefix: ARGV[1] }], lock_file: ARGV[2], metrics_addr: ARGV[3]); sleep'
    out = File.join(@dir, "said-app")
    pid = Process.spawn(RbConfig.ruby, "-I#{LIB}", "-e", code, @db, @root, @dir, "127.0.0.1:#{@port}", %i[out err] => out)
    @tools << { pid: pid, out: out }
    wait("it says so") { ask("/ready") == ["503", "draining\n"] }
  end

  def test_a_bucket_that_is_gone_and_a_single_error
    tool = start("--metrics-addr", "127.0.0.1:#{@port}", "--max-lag-secs", "1")
    wait("ready") { ask("/ready") == ["200", "ready\n"] }
    Process.kill("STOP", MOCK_S3.pid)
    SQLite3::Database.new(@db) { |db| db.execute("INSERT INTO t VALUES (2)") }
    wait("an upload that hangs is noticed") { ask("/ready") == ["503", "unhealthy\n"] }
    assert_equal "200", ask("/healthz").first, "it is alive, and must not be restarted for this"
    Process.kill("CONT", MOCK_S3.pid)
    wait("ready again") { ask("/ready") == ["200", "ready\n"] }

    # It is told to end, but its last upload hangs.
    Process.kill("STOP", MOCK_S3.pid)
    SQLite3::Database.new(@db) { |db| db.execute("INSERT INTO t VALUES (3)") }
    Process.kill("TERM", tool[:pid])
    wait("it says so") { ask("/ready") == ["503", "draining\n"] }
  ensure
    Process.kill("CONT", MOCK_S3.pid)
  end

  # Whoever searches the log for errors has to find the ones that are new, and the ones that go on. All of this takes time, so it happens at once.
  def test_what_only_shows_after_a_while
    # Another server takes over one of two databases.
    names = %w[fenced fine].to_h { |name| [name, File.join(@dir, "#{name}.sqlite3")] }
    names.each_value { |db| FileUtils.cp(@db, db) }
    fenced = start("--lock-file", "#{names["fenced"]}.lock", env: { "LITEBUCKET_REPLICATE_DBS" => names.map { |name, db| "#{db}=#{@root}/#{name}" }.join(",") })
    wait("both") { names.keys.all? { |name| LiteBucket.prefix_exists?("#{@root}/#{name}") } }
    there = File.join(@dir, "there.sqlite3")
    other = start("--lock-file", "#{there}.lock", env: { "LITEBUCKET_REPLICATE_DBS" => "#{there}=#{@root}/fenced" })
    wait("the other server has it") { File.exist?(there) && said(other).include?("acquired") }
    [there, names["fenced"]].each do |db|
      SQLite3::Database.new(db) { |app| app.busy_timeout = 5000; app.execute("INSERT INTO t VALUES (2)") }
      sleep 0.5
    end
    wait("it is fenced") { said(fenced).include?("ERROR status") }

    # Nobody has said how long an outage may last: a minute.
    outage = File.join(@dir, "outage.sqlite3")
    FileUtils.cp(@db, outage)
    start("--metrics-addr", "127.0.0.1:#{@port}", "--lock-file", "#{outage}.lock", env: { "LITEBUCKET_REPLICATE_DBS" => "#{outage}=#{@root}/outage" })
    wait("ready") { ask("/ready") == ["200", "ready\n"] }
    File.rename(outage, "#{outage}-away")
    outage_began = Process.clock_gettime(Process::CLOCK_MONOTONIC)

    good = File.binread(@db)
    File.write(@db, "this is no database " * 500)
    tool = start
    wait("an error") { said(tool).include?("ERROR status") }
    File.binwrite("#{@db}.new", good)
    File.rename("#{@db}.new", @db)
    wait("the backup") { LiteBucket.prefix_exists?("#{@root}/production") }
    sleep 0.5
    before, before_fenced = [tool, fenced].map { |one| said(one).lines.grep(/ERROR/).size }
    sleep 11
    assert_equal before, said(tool).lines.grep(/ERROR/).size, said(tool)
    assert_operator said(fenced).lines.grep(/ERROR/).size, :>, before_fenced, said(fenced)

    assert_equal ["200", "ready\n"], ask("/ready")
    sleep [outage_began + 62 - Process.clock_gettime(Process::CLOCK_MONOTONIC), 0].max
    assert_equal ["503", "unhealthy\n"], ask("/ready")
  end

  private

  def start(*args, env: {})
    out = File.join(@dir, "said-#{@tools.size}")
    pid = Process.spawn(env, RbConfig.ruby, "-I#{LIB}", EXE, "--db", @db, "--prefix", @root, "--interval-ms", "50", *args, chdir: @dir, %i[out err] => out)
    { pid: pid, out: out }.tap { |tool| @tools << tool }
  end

  def replicate_once(*args)
    tool = start("--once", *args)
    Process.wait(tool[:pid])
    tool[:pid] = nil
    assert_predicate $?, :success?, said(tool)
    tool
  end

  def said(tool) = File.read(tool[:out])

  def stop(tool)
    return unless tool[:pid]

    Process.kill("TERM", tool[:pid])
    Process.wait(tool[:pid])
    tool[:pid] = nil
  end

  def ask(path, headers = {})
    answer = Net::HTTP.start("127.0.0.1", @port, open_timeout: 5, read_timeout: 5) { |http| http.get(path, headers) }
    [answer.code, answer.body.to_s]
  rescue Errno::ECONNREFUSED
    nil
  end

  def wait(what)
    until_when = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 30
    until yield
      flunk "never happened: #{what}\n#{@tools.map { |tool| said(tool) }.join("\n")}" if Process.clock_gettime(Process::CLOCK_MONOTONIC) > until_when
      sleep 0.05
    end
  end
end
