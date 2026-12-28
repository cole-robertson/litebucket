# frozen_string_literal: true

# Solid Queue ends the processes that it forks with `exit!`, which skips `at_exit`. What their jobs have committed
# has to be in the bucket all the same. Needs the gem `solid_queue`, and `node` for the in-memory S3 server.

require "json"
KINDS = %w[worker dispatcher scheduler].freeze

# The app. It writes down each job that has committed, and which processes had drained when they ended.
if (mode = ENV["SOLID_QUEUE_TEST_MODE"])
  require "rails"
  require "active_record/railtie"
  require "active_job/railtie"
  require "solid_queue"
  require_relative "../lib/litebucket"

  def note(line) = File.write("notes", "#{line}\n", mode: "a")

  class TestApp < Rails::Application
    config.load_defaults 8.0
    config.root = Dir.pwd
    config.eager_load = false
    config.logger = Logger.new($stdout, level: :warn)
    config.secret_key_base = "test"
    config.active_job.queue_adapter = :solid_queue
    config.solid_queue.connects_to = { database: { writing: :queue } }
    config.solid_queue.shutdown_timeout = 30.seconds # its processes wait for each other's write lease
  end

  class Mark < ActiveJob::Base
    def perform
      sleep 0.05 until KINDS.all? { |kind| File.read("notes").include?("started #{kind}") }
      id = SecureRandom.uuid
      ActiveRecord::Base.connection.execute("INSERT INTO t VALUES ('#{id}')")
      note "committed #{id}"
    end
  end

  Rails.application.initialize!
  KINDS.each do |kind|
    SolidQueue.public_send(:"on_#{kind}_start") { note "started #{kind}" }
    SolidQueue.public_send(:"on_#{kind}_exit") { note "#{kind} #{LiteBucket.draining?}" }
  end

  ActiveRecord::Base.connection.execute("CREATE TABLE t(id TEXT)")
  schema = "#{Gem.loaded_specs["solid_queue"].full_gem_path}/lib/generators/solid_queue/install/templates/db/queue_schema.rb"
  SolidQueue::Record.transaction do
    SolidQueue::Record.connection.instance_eval(File.read(schema).sub(/^ActiveRecord::Schema.*do$/, "tap do"))
  end
  ActiveJob.perform_all_later(Array.new(300) { Mark.new })
  LiteBucket.before_fork!
  SolidQueue::Supervisor.start(mode:)
  exit
end

require "minitest/autorun"
require "timeout"
require "tmpdir"
require_relative "../lib/litebucket"

MOCK_S3 = IO.popen({ "MOCK_S3_PUT_MS" => "250" }, ["node", File.expand_path("../../../node/litebucket/test/mock_s3.mjs", __dir__)])
ENDPOINT = MOCK_S3.gets.to_s[/\AREADY (\S+)/, 1] or raise "mock_s3.mjs failed to start"
Minitest.after_run { Process.kill("TERM", MOCK_S3.pid) }

ENV["LITEBUCKET_EXT_PATH"] ||= File.expand_path("../../../target/release/#{LiteBucket.native_lib_filename}", __dir__)
ENV.update(
  "AWS_ENDPOINT_URL" => ENDPOINT, "AWS_REGION" => "us-east-1", "AWS_USE_PATH_STYLE_ENDPOINT" => "true",
  "AWS_ACCESS_KEY_ID" => "testkey", "AWS_SECRET_ACCESS_KEY" => "testsecret", "LITEBUCKET_BUCKET" => "rb-solid-queue"
)
LiteBucket.register!(required: true)

class SolidQueueTest < Minitest::Test
  def test_every_forked_process_drains_before_it_ends
    assert_equal KINDS.to_h { |kind| [kind, "true"] }, stop_in_the_middle("fork")
    assert_equal 1, @log.scan("Solid Queue runs in processes of its own").size, @log
  end

  # There they are threads of the app, which may go on after one of them has ended.
  def test_threads_leave_the_drain_to_their_process
    assert_equal KINDS.to_h { |kind| [kind, "false"] }, stop_in_the_middle("async")
    refute_match(/processes of its own/, @log)
  end

  def test_a_queue_that_is_not_in_the_bucket_may_run_as_it_likes
    ["storage/production_queue.sqlite3", "queue_production", nil].each do |database|
      assert_output("", "") { LiteBucket.say_that_solid_queue_forks(database) }
    end
    assert_output("", /processes of its own/) { LiteBucket.say_that_solid_queue_forks(LiteBucket.database_uri("queue")) }
  end

  private

  def stop_in_the_middle(mode)
    databases = { "primary" => mode, "queue" => "#{mode}-queue" }
    Dir.mktmpdir("lb-solid-queue-") do |dir|
      Dir.mkdir("#{dir}/config")
      config = databases.transform_values { |prefix| { "adapter" => "sqlite3", "pool" => 8, "timeout" => 30_000, "database" => LiteBucket.database_uri(prefix) } }
      File.write("#{dir}/config/database.yml", { "production" => config }.to_json)
      File.write("#{dir}/config/recurring.yml", { "production" => { "mark" => { "class" => "Mark", "schedule" => "every hour" } } }.to_json)
      notes = -> { File.exist?("#{dir}/notes") ? File.readlines("#{dir}/notes", chomp: true).map(&:split) : [] }

      env = { "SOLID_QUEUE_TEST_MODE" => mode, "RAILS_ENV" => "production" }
      app = Process.spawn(env, RbConfig.ruby, File.expand_path(__FILE__), chdir: dir, %i[out err] => "#{dir}/log")
      Timeout.timeout(120) do
        until notes.call.size > 20
          flunk "the app ended: #{File.read("#{dir}/log")}" if Process.wait(app, Process::WNOHANG)
          sleep 0.05
        end
      end
      Process.kill("TERM", app)
      assert Timeout.timeout(60) { Process.wait2(app) }.last.success?, -> { File.read("#{dir}/log") }
      @log = File.read("#{dir}/log")

      committed, ended = notes.call.reject { |what, _| what == "started" }.partition { |what, _| what == "committed" }
      db = SQLite3::Database.new(LiteBucket.database_uri(mode, sync: :strict), flags: SQLite3::Constants::Open::READWRITE | SQLite3::Constants::Open::URI)
      assert_empty committed.map(&:last) - db.execute("SELECT id FROM t").flatten, "commits that are not in the bucket"
      db.close
      # The next process can write. A write lease can stay behind, but it runs out after 4 seconds. The limit is that
      # plus time for a slow machine: don't shorten it.
      databases.each_value do |prefix|
        db = SQLite3::Database.new(LiteBucket.database_uri(prefix, sync: :strict), flags: SQLite3::Constants::Open::READWRITE | SQLite3::Constants::Open::URI)
        db.busy_handler_timeout = 8000
        db.execute("CREATE TABLE next_process(id)")
        db.close
      end
      ended.to_h
    end
  end
end
