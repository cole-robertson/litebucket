# frozen_string_literal: true

# A request is cut off in the middle of a long query. Rails keeps its prepared statement, and with it a read lock: nobody else in the process could
# save for minutes. Needs the gem `rails` (it comes with `solid_queue`), and `node` for the in-memory S3 server.

require "json"
require "tmpdir"
require "timeout"
require "rails"
require "active_record/railtie"
require_relative "../lib/litebucket"

ENV["LITEBUCKET_EXT_PATH"] ||= File.expand_path("../../../target/release/#{LiteBucket.native_lib_filename}", __dir__)
DIR = Dir.mktmpdir("lb-cut-off-")
MOCK_S3 = IO.popen(["node", File.expand_path("../../../node/litebucket/test/mock_s3.mjs", __dir__)])
ENDPOINT = MOCK_S3.gets.to_s[/\AREADY (\S+)/, 1] or raise "mock_s3.mjs failed to start"
ENV.update(
  "AWS_ENDPOINT_URL" => ENDPOINT, "AWS_REGION" => "us-east-1", "AWS_USE_PATH_STYLE_ENDPOINT" => "true",
  "AWS_ACCESS_KEY_ID" => "testkey", "AWS_SECRET_ACCESS_KEY" => "testsecret", "LITEBUCKET_BUCKET" => "rb-cut-off", "RAILS_ENV" => "production"
)
Dir.mkdir("#{DIR}/config")
File.write("#{DIR}/config/database.yml", { "production" => { "adapter" => "sqlite3", "pool" => 20, "timeout" => 300, "database" => LiteBucket.database_uri("app") } }.to_json)

class CutOffApp < Rails::Application
  config.load_defaults 7.2
  config.root = DIR
  config.eager_load = false
  config.logger = Logger.new($stdout, level: :fatal)
  config.active_record.logger = nil
  config.secret_key_base = "test"
end
Rails.env = "production"
CutOffApp.initialize!
require "minitest/autorun" # after Rails: what comes last runs first at the end
ActiveRecord::Base.connection.create_table(:orders) { |t| t.integer :no }
class Order < ActiveRecord::Base; end
100.times { |no| Order.create!(no:) }

# Stops after the third row, as an interrupt does it. And one can come while a statement is reset.
module Rows
  def to_a
    return super unless (stop = Thread.current[:stop])

    3.times { step }
    stop.call
  end

  def reset!
    Thread.current[:on_reset]&.call
    super
  end
end
SQLite3::Statement.prepend(Rows)

Minitest.after_run do
  Process.kill("TERM", MOCK_S3.pid)
  FileUtils.rm_rf(DIR)
end

class CutOffStatementsTest < Minitest::Test
  ENDLESS = "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n) SELECT i FROM n, orders"
  WAYS = {
    "Timeout" => -> { Timeout.timeout(0.2) { endless } },
    "Thread#kill" => -> { cut_off_by(:kill) { endless } },
    "Thread#raise" => -> { cut_off_by(:raise, "stop") { endless } },
    "an exception" => -> { stopped_by { raise "stop" } },
    "throw" => -> { catch(:out) { stopped_by { throw :out } } },
    "a second interrupt during the reset" => lambda do
      stopped_by do
        Thread.current[:on_reset] = -> { Thread.current[:on_reset] = nil; raise "stop at once" }
        raise "stop"
      end
    end,
  }.freeze

  def test_after_a_request_that_was_cut_off_others_can_save
    Order.create!(no: 1_000) # this thread's own connection
    WAYS.each do |name, way|
      came_to_its_end = false
      Thread.new do
        instance_exec(&way)
        came_to_its_end = name != "throw"
      rescue RuntimeError, Timeout::Error
        nil
      end.join
      refute came_to_its_end, name
      begin
        Order.create!(no: 1_000)
      rescue ActiveRecord::StatementInvalid => e
        flunk "#{name}: another request can't save: #{e.message}"
      end
    end
    assert_equal 107, all.size
  end

  # What the app has opened itself, it closes itself. An error elsewhere doesn't touch it.
  def test_a_cursor_of_the_app_stays_open
    raw = Order.connection.raw_connection
    cursor = raw.query("SELECT no FROM orders ORDER BY id")
    first = raw.prepare("SELECT no FROM orders ORDER BY id")
    seen = first.each { |row| break row }
    assert_raises(ActiveRecord::StatementInvalid) { Order.connection.execute("SELECT nothing") }
    assert_equal [0, 0, 1, 1], [seen, cursor.next, cursor.next, first.step].map { |row| row.is_a?(Hash) ? row.values[0] : row[0] }
  ensure
    cursor&.close
    first&.close
  end

  def test_only_for_databases_in_the_bucket
    adapter = Order.connection.class
    kept = lambda do |database|
      connection = adapter.new(adapter: "sqlite3", database:)
      connection.exec_query("SELECT 1", "SQL", [], prepare: true)
      statements = connection.instance_variable_get(:@statements).each.to_a
      connection.disconnect!
      refute_empty statements
      statements.map { |_sql, statement| statement.is_a?(LiteBucket::CutOffStatements::Statement) }.uniq
    end
    assert_equal [true], kept.(LiteBucket.database_uri("app"))
    assert_equal [false], kept.("#{DIR}/plain.sqlite3")
  end

  def test_it_only_hooks_into_a_rails_that_it_knows
    known = Class.new { private def build_statement_pool = 0 }
    known.const_set(:StatementPool, Class.new { def []=(sql, statement); end })
    LiteBucket::CutOffStatements.install!(known)
    assert_includes known.ancestors, LiteBucket::CutOffStatements
    strange = Class.new { def initialize(config) = @config = config; private def build_statement_pool(limit) = limit }
    strange.const_set(:StatementPool, known::StatementPool)
    LiteBucket::CutOffStatements.install!(strange)
    assert_output("", "") { strange.new({ database: "storage/production.sqlite3" }) } # it only uses `replicate`, or nothing of us yet
    assert_output("", /\A.*doesn't know this version of Rails .* `prepared_statements: false`.*\n\z/) { 2.times { strange.new({ database: LiteBucket.database_uri("app") }) } }
    refute_includes strange.ancestors, LiteBucket::CutOffStatements
  end

  private

  def all = Order.where("no >= ?", 0).pluck(:id, :no)

  def endless = Order.connection.exec_query(ENDLESS, "SQL", [], prepare: true)

  def stopped_by(&stop)
    Thread.current[:stop] = stop
    all
  end

  def cut_off_by(*how)
    here = Thread.current
    Thread.new { sleep 0.2; here.public_send(*how) }
    yield
  end
end
