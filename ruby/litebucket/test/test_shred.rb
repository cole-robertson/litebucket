# frozen_string_literal: true

# `shred_prefix!` with the gem's other databases below the name. Needs `node`, for the in-memory S3 server.

require "minitest/autorun"
require "open3"
require "rbconfig"

class ShredTest < Minitest::Test
  APP = <<~'RUBY'
    require "litebucket"
    LiteBucket.register!(ENV["LITEBUCKET_EXT_PATH"], required: true)
    FLAGS = SQLite3::Constants::Open::READWRITE | SQLite3::Constants::Open::CREATE | SQLite3::Constants::Open::URI
    def database(uri)
      db = SQLite3::Database.new(uri, flags: FLAGS)
      db.execute_batch("CREATE TABLE t (v); INSERT INTO t VALUES (1); PRAGMA litebucket_compact;")
      db.close
    end
    ENV["DATABASE_URL"] = "litebucket://shop/production"
    database(LiteBucket.database_uri("shop/production", sync: :strict))
    LiteBucket.branch(from: "shop/production", to: "shop/production/preview")
    database(LiteBucket.queue_database_uri_from_env(sync: :strict))
    database(LiteBucket.cache_database_uri_from_env(sync: :strict))
    database(LiteBucket.cable_database_uri_from_env(sync: :strict))
    begin
      LiteBucket.shred_prefix!("shop/production")
      raise ScriptError, "nothing stopped it"
    rescue RuntimeError => e
      said = e.message
    end
    raise said unless said.include?("(3): 'shop/production/cable', 'shop/production/cache', 'shop/production/queue'")
    raise "something is gone" unless %w[shop/production shop/production/preview shop/production/queue].all? { |name| LiteBucket.prefix_exists?(name) }
    # Exactly as it stands there.
    deleted = eval(said.split("To delete them as well: ").last)
    raise deleted.inspect unless deleted.is_a?(Integer) && deleted > 8 && !LiteBucket.prefix_exists?("shop/production/queue")

    # A customer with a branch and with a database of their own.
    database(LiteBucket.database_uri("tenants/acme/main", sync: :strict))
    LiteBucket.branch(from: "tenants/acme/main", to: "tenants/acme/main/preview")
    LiteBucket.shred_tenant!("acme")
    database(LiteBucket.database_uri("tenants/acme/main", sync: :strict))
    database(LiteBucket.database_uri("tenants/acme/main/other", sync: :strict))
    begin
      LiteBucket.shred_tenant!("acme")
      raise ScriptError, "nothing stopped it"
    rescue RuntimeError
      LiteBucket.shred_tenant!("acme", with_databases_below: true)
    end
    raise "still there" if LiteBucket.prefix_exists?("tenants/acme/main/other")
    raise "nothing was there" unless LiteBucket.shred_prefix!("tenants/acne").zero?
  RUBY

  def test_other_databases_below_the_name_stop_it
    bucket = IO.popen(["node", File.expand_path("../../../node/litebucket/test/mock_s3.mjs", __dir__)])
    endpoint = bucket.gets.to_s[/\AREADY (\S+)/, 1] or raise "mock_s3.mjs failed to start"
    ext = ENV.fetch("LITEBUCKET_EXT_PATH") { Dir[File.expand_path("../../../target/release/liblitebucket.{so,dylib}", __dir__)].first }
    env = {
      "LITEBUCKET_EXT_PATH" => ext, "LITEBUCKET_PREFIX" => nil, "S3_PREFIX" => nil, "DATABASE_URL" => nil, "LITEBUCKET_BUCKET" => "shred",
      "AWS_ENDPOINT_URL" => endpoint, "AWS_REGION" => "us-east-1", "AWS_USE_PATH_STYLE_ENDPOINT" => "true",
      "AWS_ACCESS_KEY_ID" => "testkey", "AWS_SECRET_ACCESS_KEY" => "testsecret"
    }
    out, err, status = Open3.capture3(env, RbConfig.ruby, "-I", File.expand_path("../lib", __dir__), "-e", APP)
    assert status.success?, out + err
    assert_equal ["There is nothing named 'tenants/acne' in this bucket"], err.scan(/There is nothing named .* in this bucket/)
  ensure
    if bucket
      Process.kill("TERM", bucket.pid)
      bucket.close
    end
  end
end
