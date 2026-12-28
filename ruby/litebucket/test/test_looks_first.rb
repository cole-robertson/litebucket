# frozen_string_literal: true

# Solid Queue and Solid Cable look for work before they open a write transaction, see lib/litebucket/looks_first.rb. Runs with every Solid
# Queue that is installed: CI has two old ones as well. Needs `node` for the in-memory S3 server.

require "json"

# The app. It prints what it saw as one line of JSON.
if (version = ENV["LOOKS_FIRST_QUEUE"])
  gem "solid_queue", version
  require "rails"
  require "active_record/railtie"
  require "active_job/railtie"
  require "action_cable/engine"
  require "solid_queue"
  require "solid_cable"
  require_relative "../lib/litebucket"

  class TestApp < Rails::Application
    config.load_defaults 8.0
    config.root = Dir.pwd
    config.eager_load = false
    config.logger = Logger.new(File::NULL)
    config.secret_key_base = "test"
    config.active_job.queue_adapter = :solid_queue
    config.solid_queue.connects_to = { database: { writing: :queue } }
  end
  class Mark < ActiveJob::Base; end
  Rails.application.initialize!

  load_schema = lambda do |record, gem, file|
    path = "#{Gem.loaded_specs[gem].full_gem_path}/lib/generators/#{gem}/install/templates/db/#{file}"
    record.transaction { record.connection.instance_eval(File.read(path).sub(/^ActiveRecord::Schema.*do$/, "tap do")) }
  end
  load_schema.call(SolidQueue::Record, "solid_queue", "queue_schema.rb")
  load_schema.call(SolidCable::Record, "solid_cable", "cable_schema.rb")

  begins = 0
  ActiveSupport::Notifications.subscribe("sql.active_record") { |*, sql| begins += 1 if sql[:sql].start_with?("BEGIN") }
  # What it returns (1.0 returned a list), and how many write transactions it took.
  ask = ->(&work) { begins = 0; [work.call, begins] }
  worker = -> { ask.call { SolidQueue::ReadyExecution.claim("*", 3, 1).size } }
  dispatcher = -> { ask.call { SolidQueue::ScheduledExecution.dispatch_next_batch(10).then { |jobs| jobs.is_a?(Array) ? jobs.size : jobs } } }
  trim = -> { ask.call { SolidCable::TrimJob.perform_now && nil } }
  places = { worker: SolidQueue::ReadyExecution.singleton_class, dispatcher: SolidQueue::ScheduledExecution.singleton_class, cable: SolidCable::TrimJob }
  looks = { worker: LiteBucket::LooksFirst::Worker, dispatcher: LiteBucket::LooksFirst::Dispatcher, cable: LiteBucket::LooksFirst::CableTrim }
  installed = -> { places.select { |what, place| place.include?(looks[what]) }.keys }
  saw = { installed: installed.call }

  case ENV.fetch("LOOKS_FIRST_CASE")
  when "polls"
    saw[:nothing_is] = SolidQueue::ScheduledExecution.dispatch_next_batch(10)
    saw[:nothing_is_without] = places[:dispatcher].instance_method(:dispatch_next_batch).then { |m| (m.owner == looks[:dispatcher] ? m.super_method : m).bind_call(SolidQueue::ScheduledExecution, 10) }
    # How long its dispatcher sleeps now. Up to 1.1.0 it said how many jobs there were, and slept if it was 0.
    saw[:sleeps] = SolidQueue::Dispatcher.new(polling_interval: 7, batch_size: 10).send(:poll).to_f
    saw[:nothing] = [worker.call, dispatcher.call, trim.call]
    2.times { Mark.perform_later }
    saw[:two_ready] = [worker.call, worker.call]
    Mark.set(wait: 1.second).perform_later
    saw[:not_due] = dispatcher.call
    sleep 1.1
    saw[:due] = [dispatcher.call, worker.call]
    SolidCable::Message.insert({ created_at: 3.days.ago, channel: "c", payload: "p", channel_hash: 1 })
    saw[:old_message] = [trim.call, SolidCable::Message.count]
    # As if the bucket or the lock got in the way of the look.
    Mark.perform_later
    [SolidQueue::ReadyExecution, SolidQueue::ScheduledExecution].each { |model| model.define_singleton_method(:uncached) { raise ActiveRecord::StatementTimeout } }
    saw[:look_fails] = [worker.call, worker.call, dispatcher.call]
  when "changed"
    warned = StringIO.new
    install = lambda do
      ENV.delete("LITEBUCKET_LOOKS_FIRST")
      $stderr = warned
      LiteBucket::LooksFirst.install!
    ensure
      $stderr = STDERR
    end
    SolidQueue::ReadyExecution.define_singleton_method(:select_and_lock) { |rows, limit| [rows, limit] }
    SolidQueue::ScheduledExecution.singleton_class.undef_method(:dispatch_next_batch)
    install.call
    saw[:after] = installed.call
    newer = Gem.loaded_specs["solid_cable"].dup.tap { |spec| spec.version = "5.0.0" }
    saw[:lines] = warned.string.lines
    another = Class.new(ActiveJob::Base) { def perform = nil }
    SolidCable.send(:remove_const, :TrimJob)
    SolidCable.const_set(:TrimJob, another)
    Gem.loaded_specs["solid_cable"] = newer
    warned.truncate(warned.rewind)
    install.call
    saw[:unknown] = [another.include?(looks[:cable]), warned.string.lines.grep(/solid_cable/)]
  end
  puts "SAW #{saw.to_json}"
  $stdout.flush
  exit
end

require "minitest/autorun"
require "open3"
require "tmpdir"
require_relative "../lib/litebucket"

MOCK_S3 = IO.popen(["node", File.expand_path("../../../node/litebucket/test/mock_s3.mjs", __dir__)])
ENDPOINT = MOCK_S3.gets.to_s[/\AREADY (\S+)/, 1] or raise "mock_s3.mjs failed to start"
Minitest.after_run { Process.kill("TERM", MOCK_S3.pid) }

class LooksFirstTest < Minitest::Test
  ALL = %w[worker dispatcher cable].freeze
  VERSIONS = Gem::Specification.find_all_by_name("solid_queue").map(&:version).sort.map(&:to_s)

  # 1.0.0 is the oldest one that we know. 1.1.2 is the last one whose dispatcher answers with a list if there is nothing to do.
  def test_ci_has_the_old_versions_too
    skip "only in CI" unless ENV["CI"]
    assert_empty %w[1.0.0 1.1.2] - VERSIONS
    assert_operator VERSIONS.size, :>, 2, "and the newest one"
  end

  VERSIONS.each do |version|
    name = version.tr(".", "_")
    old = version.match?(/\A1\.[01]\./) # its dispatcher can return a list, so it is left alone

    define_method("test_#{name}_only_what_would_find_nothing_is_skipped") do
      saw, err = app(version, "polls")
      assert_equal ALL - (old ? %w[dispatcher] : []), saw["installed"], err
      assert_equal saw["nothing_is_without"], saw["nothing_is"], "the dispatcher gets the same answer as without our look"
      assert_equal (Gem::Version.new(version) < Gem::Version.new("1.1.1") ? 0 : 7), saw["sleeps"], "it would poll without a pause, and keep a core busy"
      assert_equal [[0, 0], [0, old ? 1 : 0], [nil, 0]], saw["nothing"], "[found, write transactions] of the worker, the dispatcher, and Solid Cable"
      assert_equal [2, 0], saw["two_ready"].map(&:first)
      assert_equal 0, saw["two_ready"].last.last
      assert_equal [0, old ? 1 : 0], saw["not_due"]
      assert_equal [1, 1], saw["due"].map(&:first)
      assert_equal 0, saw["old_message"].last
      assert_equal [1, 0, 0], saw["look_fails"].map(&:first)
      assert(saw["look_fails"].all? { |_, begins| begins.positive? }, "without an answer, Solid Queue does what it always does: #{saw["look_fails"]}")
      assert_equal (old ? 1 : 0), err.scan("polls as it does").size, err
    end

    define_method("test_#{name}_a_queue_in_a_local_file_is_left_alone") do
      saw, err = app(version, "polls", local: true)
      assert_equal [0, 1], saw["nothing"].first
      assert_equal [0, 1], saw["nothing"][1]
      assert_equal [2, 0], saw["two_ready"].map(&:first)
    end

    define_method("test_#{name}_a_method_that_has_changed_is_left_alone") do
      saw, err = app(version, "changed", { "LITEBUCKET_LOOKS_FIRST" => "0" })
      assert_empty saw["installed"], "it can be turned off"
      refute_match(/polls as it does/, err)
      assert_equal %w[cable], saw["after"]
      assert_equal 2, saw["lines"].size
      assert_match(/solid_queue #{version} polls as it does.*`select_and_lock` has other arguments/, saw["lines"][0])
      assert_match(/solid_queue #{version} polls as it does.*dispatch_next_batch/, saw["lines"][1])
      assert_equal false, saw["unknown"].first
      assert_match(/solid_cable 5.0.0 polls as it does.*don't know this version/, saw["unknown"].last.join)
    end
  end

  private

  def app(version, what, more = {}, local: false)
    Dir.mktmpdir("lb-looks-first-") do |dir|
      Dir.mkdir("#{dir}/config")
      bucket = "looks-#{version.tr(".", "-")}-#{what}-#{local}"
      config = %w[primary queue cable].to_h do |db|
        database = local && db != "primary" ? "#{dir}/#{db}.sqlite3" : LiteBucket.database_uri(db)
        [db, { "adapter" => "sqlite3", "pool" => 5, "timeout" => 5_000, "database" => database }]
      end
      File.write("#{dir}/config/database.yml", { "production" => config }.to_json)
      File.write("#{dir}/config/cable.yml", { "production" => { "adapter" => "solid_cable", "connects_to" => { "database" => { "writing" => "cable" } } } }.to_json)
      env = {
        "LOOKS_FIRST_QUEUE" => version, "LOOKS_FIRST_CASE" => what, "RAILS_ENV" => "production", "AWS_ENDPOINT_URL" => ENDPOINT,
        "AWS_REGION" => "us-east-1", "AWS_USE_PATH_STYLE_ENDPOINT" => "true", "AWS_ACCESS_KEY_ID" => "testkey",
        "AWS_SECRET_ACCESS_KEY" => "testsecret", "LITEBUCKET_BUCKET" => bucket,
        "LITEBUCKET_EXT_PATH" => ENV["LITEBUCKET_EXT_PATH"] || File.expand_path("../../../target/release/#{LiteBucket.native_lib_filename}", __dir__)
      }.merge(more)
      out, err, status = Open3.capture3(env, RbConfig.ruby, File.expand_path(__FILE__), chdir: dir)
      assert status.success?, "#{out}\n#{err}"
      [JSON.parse(out[/^SAW (.*)/, 1]), err]
    end
  end
end
