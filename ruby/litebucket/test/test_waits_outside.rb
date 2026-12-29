# frozen_string_literal: true

# While another process writes to the same database, a commit has to be in the bucket before the app may hear OK. Rails waits for that outside of
# SQLite, so Ruby's other threads go on. Needs the gem `rails` (it comes with `solid_queue`), and `node` for the in-memory S3 server.

require "json"
require "tmpdir"
require "timeout"
require "rails"
require "active_record/railtie"
require "active_job/railtie"
require_relative "../lib/litebucket"

LIB = ENV["LITEBUCKET_EXT_PATH"] ||= File.expand_path("../../../target/release/#{LiteBucket.native_lib_filename}", __dir__)

# The other process. It writes a row, or says which rows a server has that begins now.
if ENV["OTHER_PROCESS"]
  LiteBucket.register!(LIB, required: true)
  db = SQLite3::Database.new(LiteBucket.database_uri("app"))
  db.busy_handler_timeout = 20_000
  $stdout.sync = true
  while (line = $stdin.gets)
    if line.start_with?("write")
      db.execute("INSERT INTO orders (no) VALUES (?)", [line.split.last.to_i])
      db.execute("PRAGMA litebucket_flush")
      puts "ok"
    else
      now = SQLite3::Database.new(LiteBucket.database_uri("app", sync: :strict, write_lease: false, disk_cache_mb: 0))
      puts now.execute("SELECT no FROM orders").flatten.to_json
      now.close
    end
  end
  exit
end

DIR = Dir.mktmpdir("lb-waits-outside-")
MOCK_S3 = IO.popen({ "MOCK_S3_RULES" => "#{DIR}/rules" }, ["node", File.expand_path("../../../node/litebucket/test/mock_s3.mjs", __dir__)])
ENDPOINT = MOCK_S3.gets.to_s[/\AREADY (\S+)/, 1] or raise "mock_s3.mjs failed to start"
ENV.update(
  "AWS_ENDPOINT_URL" => ENDPOINT, "AWS_REGION" => "us-east-1", "AWS_USE_PATH_STYLE_ENDPOINT" => "true",
  "AWS_ACCESS_KEY_ID" => "testkey", "AWS_SECRET_ACCESS_KEY" => "testsecret", "LITEBUCKET_BUCKET" => "rb-waits-outside"
)
Dir.mkdir("#{DIR}/config")
File.write("#{DIR}/config/database.yml", { "production" => { "adapter" => "sqlite3", "pool" => 20, "timeout" => 20_000, "database" => LiteBucket.database_uri("app") } }.to_json)

class WaitsOutsideApp < Rails::Application
  config.load_defaults 8.0
  config.root = DIR
  config.eager_load = false
  config.logger = Logger.new($stdout, level: :fatal)
  config.active_record.logger = nil
  config.active_record.async_query_executor = :global_thread_pool
  config.secret_key_base = "test"
end
ENV["RAILS_ENV"] = Rails.env = "production"
WaitsOutsideApp.initialize!
require "minitest/autorun" # after Rails: what comes last runs first at the end, and once the gem's shutdown has begun, each commit uploads itself
ActiveRecord::Base.connection.create_table(:orders) { |t| t.integer :no }
LiteBucket.flush!

class Order < ActiveRecord::Base
  after_commit { Order.heard << no }
  after_commit { raise "the mail server is away" if no == 666 }
  class << self
    def heard = @heard ||= Queue.new
  end
end

class HeardAdapter
  def enqueue(_job) = Order.heard << "job"
  def enqueue_at(_job, _time) = Order.heard << "job"
  def enqueue_after_transaction_commit? = true
end

class Mail < ActiveJob::Base
  self.queue_adapter = HeardAdapter.new
  self.enqueue_after_transaction_commit = true
end

OTHER = IO.popen({ "OTHER_PROCESS" => "1" }, [RbConfig.ruby, File.expand_path(__FILE__)], "r+")
Minitest.after_run do
  OTHER.close
  Process.kill("TERM", MOCK_S3.pid)
  FileUtils.rm_rf(DIR)
end

class WaitsOutsideTest < Minitest::Test
  def setup
    rules
    Order.heard.clear
  end

  def teardown = rules

  def test_the_other_threads_go_on_while_a_commit_waits
    share
    rules put_ms: 600
    longest = standstill { assert_operator seconds { Order.create!(no: 1) }, :>=, 0.5, "it has to wait for its upload" }
    assert_operator longest, :<, 0.3, "Ruby stood still"
    assert_includes in_the_bucket, 1
  end

  def test_commits_of_several_threads_go_up_together
    share
    rules put_ms: 300
    all = seconds { 12.times.map { |i| Thread.new { Order.create!(no: 100 + i) } }.each(&:join) }
    assert_operator all, :<, 1.8, "one upload for each"
    assert_empty (100..111).to_a - in_the_bucket
  end

  # Fixtures go that way, and Rails gives no result for it.
  def test_a_batch_waits_too
    share
    rules put_ms: 600
    connection = Order.connection
    took = seconds { connection.send(:execute_batch, ["INSERT INTO orders (no) VALUES (150)", "INSERT INTO orders (no) VALUES (151)"]) }
    assert_operator took, :>=, 0.5, "it has to wait for its upload"
    assert_empty [150, 151] - in_the_bucket
    writer = Thread.new { Order.create!(no: 152) }
    sleep 0.1
    Order.transaction { connection.send(:execute_batch, ["INSERT INTO orders (no) VALUES (153)", "UPDATE orders SET no = 154 WHERE no = 153"]) }
    writer.join
    assert_empty [152, 154] - in_the_bucket
  end

  # Another thread that sends a mail about it has to know that it stays.
  def test_nobody_hears_of_a_row_that_is_not_in_the_bucket
    share
    rules put_ms: 600
    writer = Thread.new { Order.create!(no: 200) }
    Timeout.timeout(20) { sleep 0.01 until Order.exists?(no: 200) }
    assert_includes in_the_bucket, 200
    writer.join
  end

  def test_a_commit_whose_upload_fails_raises_and_its_row_is_gone
    share
    rules refuse: true
    longest = standstill do
      error = assert_raises(ActiveRecord::StatementInvalid) { Order.create!(no: 300) }
      assert_match(/disk I\/O error/, error.message) # and not what the `ROLLBACK` after it would say
    end
    assert_operator longest, :<, 0.3, "Ruby stood still"
    assert_empty Order.heard
    rules
    Timeout.timeout(20) { goes_on(301) }
    refute_includes in_the_bucket, 300
  end

  # It has seen that row, and nobody has got it yet. So it reads once more, and there is no error.
  def test_whoever_only_reads_hears_nothing_of_a_commit_that_fails
    share
    rules refuse: true, put_ms: 400
    writer = Thread.new { assert_raises(ActiveRecord::StatementInvalid) { Order.create!(no: 700) } }
    seen = []
    while writer.alive?
      seen << Order.where(no: 700).count
    end
    writer.join
    assert_equal [0], seen.uniq, "it heard of a row that is gone"
    rules
    Timeout.timeout(20) { goes_on(701) }
  end

  # Whatever comes after a transaction comes after its upload, or not at all.
  def test_nothing_that_follows_a_commit_runs_before_its_upload
    ways = {
      "after_commit" => ->(no) { Order.create!(no:) },
      "a job" => ->(no) { Order.transaction { Order.create!(no:); Mail.perform_later } },
      "a transaction inside another" => ->(no) { Order.transaction { Order.transaction(requires_new: true) { Order.create!(no:) }; Mail.perform_later } },
      "with_durable_commit" => ->(no) { LiteBucket.with_durable_commit { Order.create!(no:) }; Order.heard << "durable" },
    }
    ways.each_with_index do |(name, way), i|
      share
      rules put_ms: 400
      began = Process.clock_gettime(Process::CLOCK_MONOTONIC)
      heard = Thread.new { Order.heard.pop; Process.clock_gettime(Process::CLOCK_MONOTONIC) - began }
      way.(720 + i)
      assert_operator heard.value, :>=, 0.4, name
      share
      rules refuse: true
      assert_raises(ActiveRecord::StatementInvalid, name) { way.(730 + i) }
      assert_empty Order.heard, name
      rules
    end
    assert_empty (720..723).to_a - in_the_bucket
  end

  # In whatever way somebody reads such a row: once they have it, it's in the bucket.
  def test_every_way_to_read_waits
    where = ->(no) { "SELECT no FROM orders WHERE no = #{no}" }
    ways = {
      "exists?" => ->(no) { Order.exists?(no:) },
      "pluck" => ->(no) { Order.where(no:).pluck(:no).any? },
      "select_value" => ->(no) { Order.connection.select_value(where.(no)) },
      "select_rows" => ->(no) { Order.connection.select_rows(where.(no)).any? },
      "execute" => ->(no) { Order.connection.execute(where.(no)).any? },
      "find_by_sql" => ->(no) { Order.find_by_sql(where.(no)).any? },
      "the query cache" => ->(no) { Order.cache { 2.times.map { Order.where(no:).to_a.any? }.last } },
      "load_async" => ->(no) { Rails.application.executor.wrap { Order.where(no:).load_async.to_a.any? } },
      "inside a transaction" => ->(no) { Order.transaction { Order.where(no:).to_a.any? } },
      "past Rails" => ->(no) { Order.connection.raw_connection.execute(where.(no)).any? },
    }
    ways.each_with_index do |(name, way), i|
      share if (i % 5).zero?
      rules put_ms: 300
      writer = Thread.new { Order.create!(no: 740 + i) }
      Timeout.timeout(20) { sleep 0.005 until way.(740 + i) }
      assert_includes in_the_bucket, 740 + i, name
      writer.join
    end
  end

  # Its `COMMIT` has gone through SQLite, and can't be stopped any more. So the row is there, and the connection can be used.
  def test_a_request_that_is_cut_off_while_it_waits
    share
    rules put_ms: 600
    _, said = capture_io { assert_raises(Timeout::Error) { Timeout.timeout(0.2) { Order.create!(no: 760) } } }
    assert_match(/may have arrived: look for its rows/, said)
    assert_includes in_the_bucket, 760
    refute Order.connection.transaction_open?
    refute Order.connection.raw_connection.transaction_active?
    stopped = Thread.new { Order.create!(no: 761) }
    sleep 0.2
    stopped.kill.join
    assert_includes in_the_bucket, 761
    rules
    Order.create!(no: 762)
    assert_includes in_the_bucket, 762
  end

  # In Falcon, for example, many requests share a thread, and their statements could get mixed up. So there it stays as it was.
  def test_with_a_scheduler_for_fibers_the_commit_waits_itself
    share
    rules put_ms: 400
    Fiber.singleton_class.alias_method(:real_scheduler, :current_scheduler)
    Fiber.define_singleton_method(:current_scheduler) { Object.new }
    longest = standstill { Order.create!(no: 770) }
    assert_operator longest, :>=, 0.3, "it waited outside"
    assert_includes in_the_bucket, 770
  ensure
    Fiber.singleton_class.alias_method(:current_scheduler, :real_scheduler)
  end

  def test_it_only_hooks_into_a_rails_that_it_knows
    fits = LiteBucket::WaitsOutside.method(:fits?)
    now = Class.new { private def perform_query(raw_connection, sql, binds, batch: false) = 0; def configure_connection = 0; def exec_rollback_db_transaction = 0 }
    assert fits.(now)
    assert fits.(Class.new(now) { private def perform_query(raw_connection, intent) = 0 }) # Rails 8.2
    refute fits.(Class.new(now) { undef_method :configure_connection })
    refute fits.(Class.new(now) { def exec_rollback_db_transaction(reason) = 0 })
    refute fits.(Class.new(now) { def perform_query(sql, raw_connection) = 0 })
    hooked = ->(adapter) { adapter.include?(LiteBucket::WaitsOutside) }
    strange = Class.new(now) { undef_method :configure_connection }
    assert_output("", /doesn't know this version of Rails/) { LiteBucket::WaitsOutside.install!(strange) }
    refute hooked.(strange)
    ENV["LITEBUCKET_WAIT_OUTSIDE_SQLITE"] = "0"
    LiteBucket::WaitsOutside.install!(now)
    refute hooked.(now)
    ENV.delete("LITEBUCKET_WAIT_OUTSIDE_SQLITE")
    LiteBucket::WaitsOutside.install!(now)
    assert hooked.(now)
  ensure
    ENV.delete("LITEBUCKET_WAIT_OUTSIDE_SQLITE")
  end

  # What it does is up to the app. The row was saved before.
  def test_an_error_in_after_commit_comes_through_and_the_row_stays
    share
    assert_equal "the mail server is away", assert_raises(RuntimeError) { Order.create!(no: 666) }.message
    assert_includes in_the_bucket, 666
    Order.create!(no: 400)
    assert_includes in_the_bucket, 400
  end

  # Not taken back, unlike a `COMMIT` that raises: it had said OK before.
  def test_a_durable_commit_that_raises_stays_and_goes_up_later
    alone
    goes_on(-5)
    rules refuse: true, put_ms: 400
    longest = standstill { assert_raises(ActiveRecord::StatementInvalid) { LiteBucket.with_durable_commit { Order.create!(no: 500) } } }
    assert_operator longest, :<, 0.3, "Ruby stood still"
    rules
    LiteBucket.flush!
    assert_includes in_the_bucket, 500
  end

  def test_alone_nobody_waits
    alone
    goes_on(-4)
    rules put_ms: 300
    assert_operator seconds { Order.create!(no: 600) }, :<, 0.2
    rules
    LiteBucket.flush!
  end

  private

  def rules(**rules) = File.write("#{DIR}/rules", rules.to_json)

  def seconds
    from = Process.clock_gettime(Process::CLOCK_MONOTONIC)
    yield
    Process.clock_gettime(Process::CLOCK_MONOTONIC) - from
  end

  # The longest time in which another thread didn't get its turn.
  def standstill
    longest, stop = 0, false
    ticker = Thread.new { longest = [longest, seconds { sleep 0.005 }].max until stop }
    sleep 0.01 until longest.positive? # or it hasn't even begun when Ruby stands still
    yield
    stop = true
    ticker.join
    longest
  end

  def ask(what)
    OTHER.puts what
    Timeout.timeout(60) { OTHER.gets }.chomp
  end

  def in_the_bucket = JSON.parse(ask("rows"))

  # Both have written, so each commit has to be in the bucket before it says OK.
  def share
    goes_on(-1)
    assert_equal "ok", ask("write -2")
    goes_on(-3)
    @@shared_at = Process.clock_gettime(Process::CLOCK_MONOTONIC)
    Order.heard.clear
  end

  def goes_on(no)
    Order.create!(no:)
  rescue ActiveRecord::StatementInvalid
    sleep 0.1
    retry
  end

  # Ten seconds after the other one's last sign, commits say OK from memory again.
  @@shared_at = nil
  def alone
    sleep 0.2 while @@shared_at && Process.clock_gettime(Process::CLOCK_MONOTONIC) - @@shared_at < 12
  end
end
