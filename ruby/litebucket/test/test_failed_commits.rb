# frozen_string_literal: true

# The bucket refuses a commit. What does the app hear, and what does Rails remember of its records? Needs the gem `rails` (it comes with
# `solid_queue`), and `node` for the in-memory S3 server.

require "json"
require "net/http"
require "tmpdir"
require "rails"
require "active_record/railtie"
require_relative "../lib/litebucket"

ENV["LITEBUCKET_EXT_PATH"] ||= File.expand_path("../../../target/release/#{LiteBucket.native_lib_filename}", __dir__)
DIR = Dir.mktmpdir("lb-failed-commits-")
REFUSES = "#{DIR}/refuses"
MOCK_S3 = IO.popen({ "MOCK_S3_REFUSES" => REFUSES }, ["node", File.expand_path("../../../node/litebucket/test/mock_s3.mjs", __dir__)])
ENDPOINT = MOCK_S3.gets.to_s[/\AREADY (\S+)/, 1] or raise "mock_s3.mjs failed to start"
ENV.update(
  "AWS_ENDPOINT_URL" => ENDPOINT, "AWS_REGION" => "us-east-1", "AWS_USE_PATH_STYLE_ENDPOINT" => "true",
  "AWS_ACCESS_KEY_ID" => "testkey", "AWS_SECRET_ACCESS_KEY" => "testsecret", "LITEBUCKET_BUCKET" => "rb-failed-commits", "RAILS_ENV" => "production"
)
Dir.mkdir("#{DIR}/config")
database = LiteBucket.database_uri("app", sync: :strict) # each COMMIT uploads itself
File.write("#{DIR}/config/database.yml", { "production" => { "adapter" => "sqlite3", "pool" => 5, "timeout" => 1_000, "database" => database } }.to_json)

class FailedCommitsApp < Rails::Application
  config.load_defaults 7.2
  config.root = DIR
  config.eager_load = false
  config.logger = Logger.new($stdout, level: :fatal)
  config.active_record.logger = nil
  config.secret_key_base = "test"
end
Rails.env = "production"
FailedCommitsApp.initialize!
require "minitest/autorun" # after Rails: what comes last runs first at the end
ActiveRecord::Base.connection.create_table(:orders) { |t| t.integer :no }

class Order < ActiveRecord::Base
  after_commit { Order.heard << :saved }
  after_rollback { Order.heard << :taken_back }
  def self.heard = @heard ||= []
end

# Triggers keep its full-text index. Hardly anything of this database is in memory, so that pages can be missing.
class Doc < ActiveRecord::Base
  DATABASE = "#{LiteBucket.database_uri("docs", sync: :strict, disk_cache_mb: 0, readahead: 1, cache_pages: 4)}&warmup=off"
  SCHEMA = <<~SQL
    BEGIN;
    CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT);
    CREATE TABLE cold(id INTEGER PRIMARY KEY, x);
    WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 500) INSERT INTO cold SELECT i, randomblob(3000) FROM n;
    CREATE VIRTUAL TABLE words USING fts5(body, content='docs', content_rowid='id');
    CREATE TRIGGER adds AFTER INSERT ON docs BEGIN INSERT INTO words(rowid, body) VALUES (new.id, new.body); END;
    INSERT INTO docs(body) VALUES ('some words'), ('some words'), ('some words');
    COMMIT;
  SQL
  establish_connection(adapter: "sqlite3", pool: 1, default_transaction_mode: "immediate", database: DATABASE)
end

Minitest.after_run do
  Process.kill("TERM", MOCK_S3.pid)
  FileUtils.rm_rf(DIR)
end

class FailedCommitsTest < Minitest::Test
  def setup
    Order.delete_all
    Order.heard.clear
  end

  def test_a_new_record_is_still_new_and_can_be_saved
    order = Order.new(no: 1)
    refused { order.save! }
    assert_equal [true, nil], [order.new_record?, order.id]
    order.save!
    assert_equal [1], Order.pluck(:no)
  end

  def test_a_changed_record_is_still_changed_and_can_be_saved
    order = Order.create!(no: 1)
    refused { order.update!(no: 2) }
    assert_equal [1, 2], order.changes["no"]
    order.save!
    assert_equal [2], Order.pluck(:no)
  end

  def test_a_deleted_record_is_still_there
    order = Order.create!(no: 1)
    refused { order.destroy! }
    refute order.destroyed?
    assert_equal [1], Order.pluck(:no)
  end

  def test_every_record_of_the_transaction_is_taken_back
    orders = [Order.new(no: 1), Order.new(no: 2)]
    refused { Order.transaction { orders[0].save!; Order.transaction(requires_new: true) { orders[1].save! } } }
    assert_equal [true, true], orders.map(&:new_record?)
    Order.transaction { orders.each(&:save!) }
    assert_equal [1, 2], Order.order(:no).pluck(:no)
  end

  # Not the COMMIT fails here, but the write to the index. In older versions, the next one on this connection could damage it.
  def test_a_record_with_a_full_text_index_is_taken_back_and_can_be_saved
    Doc.connection.raw_connection.execute_batch(Doc::SCHEMA)
    Doc.connection_pool.disconnect!
    run = ->(sql) { Doc.connection.select_rows(sql) }
    run.call("PRAGMA cache_size = 5")
    doc = Doc.new(body: "fresh text")
    error = assert_raises(ActiveRecord::StatementInvalid) do
      Doc.transaction do
        # The texts are in memory now, and the index isn't.
        ["SELECT * FROM words", "SELECT sum(length(x)) FROM cold", "SELECT * FROM docs"].each(&run)
        during_an_outage { doc.save! }
      end
    end
    assert_match(/interrupted/, error.message)
    assert_includes LiteBucket.last_error, "503"
    assert_equal [true, nil], [doc.new_record?, doc.id]
    doc.save!
    Doc.connection.execute("INSERT INTO words(words, rank) VALUES ('integrity-check', 1)")
    assert_equal [[4]], run.call("SELECT rowid FROM words WHERE words MATCH 'fresh'")
    assert_equal [["0408"]], run.call("SELECT hex(block) FROM words_data WHERE id = 1"), "4 texts with 8 words"
  end

  def test_a_rollback_of_the_app_still_rolls_back
    Order.transaction { Order.create!(no: 1); raise ActiveRecord::Rollback }
    assert_equal 0, Order.count
    refute Order.connection.raw_connection.transaction_active?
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

  def refused(&)
    Order.heard.clear
    File.write(REFUSES, "")
    error = assert_raises(ActiveRecord::StatementInvalid, &)
    File.delete(REFUSES)
    assert_match(/disk I\/O error/, error.message)
    assert_equal [:taken_back], Order.heard.uniq
    refute Order.connection.transaction_open?
  end
end
