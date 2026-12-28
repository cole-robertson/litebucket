# frozen_string_literal: true

# `ATTACH` with a file on this machine, on a connection to the bucket. Needs `node`, for the in-memory S3 server.

require "minitest/autorun"
require "open3"
require "rbconfig"
require "tmpdir"

class AttachTest < Minitest::Test
  APP = <<~'RUBY'
    require "litebucket"
    LiteBucket.register!(ENV["LITEBUCKET_EXT_PATH"], required: true)
    FLAGS = SQLite3::Constants::Open::READWRITE | SQLite3::Constants::Open::CREATE | SQLite3::Constants::Open::URI
    def rows(db) = db.execute("SELECT name FROM t ORDER BY 1").flatten
    local = SQLite3::Database.new("import.db")
    app = SQLite3::Database.new(LiteBucket.database_uri("shop/primary", sync: :strict), flags: FLAGS)
    { local => "local", app => "the app" }.each do |db, name|
      db.execute("CREATE TABLE t (name)")
      db.execute("INSERT INTO t VALUES (?)", [name])
    end
    ["import.db", File.expand_path("import.db"), "file:import.db?vfs=litebucket"].each do |name|
      app.execute("ATTACH ? AS x", [name])
      raise "#{name} was attached"
    rescue SQLite3::CantOpenException
    end
    raise LiteBucket.last_error unless LiteBucket.last_error.include?('Up to v0.8.1, that was the database "shop/primary"')
    app.execute("ATTACH ? AS x", ["file:#{File.expand_path("import.db")}?vfs=unix"])
    app.execute("DELETE FROM x.t")
    raise [rows(app), rows(local)].inspect unless [rows(app), rows(local)] == [["the app"], []]
    # The app's own database opens by any name.
    own = rows(SQLite3::Database.new("file:app.db?vfs=litebucket", flags: FLAGS))
    raise own.inspect unless own == ["the app"]
  RUBY

  def test_a_local_file_in_attach_stays_local
    bucket = IO.popen(["node", File.expand_path("../../../node/litebucket/test/mock_s3.mjs", __dir__)])
    endpoint = bucket.gets.to_s[/\AREADY (\S+)/, 1] or raise "mock_s3.mjs failed to start"
    ext = ENV.fetch("LITEBUCKET_EXT_PATH") { Dir[File.expand_path("../../../target/release/liblitebucket.{so,dylib}", __dir__)].first }
    env = {
      "LITEBUCKET_EXT_PATH" => ext, "LITEBUCKET_PREFIX" => "shop/primary", "S3_PREFIX" => nil, "DATABASE_URL" => nil, "LITEBUCKET_BUCKET" => "attach",
      "AWS_ENDPOINT_URL" => endpoint, "AWS_REGION" => "us-east-1", "AWS_USE_PATH_STYLE_ENDPOINT" => "true",
      "AWS_ACCESS_KEY_ID" => "testkey", "AWS_SECRET_ACCESS_KEY" => "testsecret"
    }
    Dir.mktmpdir do |dir|
      out, err, status = Open3.capture3(env, RbConfig.ruby, "-I", File.expand_path("../lib", __dir__), "-e", APP, chdir: dir)
      assert status.success?, out + err
      assert_includes err, "\"import.db\" for ATTACH or VACUUM INTO: it looks like a file on this machine"
    end
  ensure
    Process.kill("TERM", bucket.pid) if bucket
  end
end
