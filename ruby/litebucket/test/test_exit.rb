# frozen_string_literal: true

# A process that ends without closing its databases: exit code, last commits, write lease.
# Needs `node`, for the in-memory S3 server.

require "minitest/autorun"
require "json"
require "net/http"
require "open3"
require "rbconfig"
require "securerandom"
require_relative "../lib/litebucket"

EXT_PATH = ENV.fetch("LITEBUCKET_EXT_PATH") do
  File.expand_path("../../../target/release/#{LiteBucket.native_lib_filename}", __dir__)
end
raise "Missing liblitebucket shared library at #{EXT_PATH}" unless File.exist?(EXT_PATH)

MOCK_S3 = IO.popen(["node", File.expand_path("../../../node/litebucket/test/mock_s3.mjs", __dir__)])
ENDPOINT = MOCK_S3.gets.to_s[/\AREADY (\S+)/, 1] or raise "mock_s3.mjs failed to start"
Minitest.after_run { Process.kill("TERM", MOCK_S3.pid) }

ENV.update(
  "AWS_ENDPOINT_URL" => ENDPOINT, "AWS_REGION" => "us-east-1", "AWS_USE_PATH_STYLE_ENDPOINT" => "true",
  "AWS_ACCESS_KEY_ID" => "testkey", "AWS_SECRET_ACCESS_KEY" => "testsecret", "LITEBUCKET_BUCKET" => "rb-exit"
)
LiteBucket.register!(EXT_PATH, required: true)

class ExitTest < Minitest::Test
  # Until its end, only this process has the commits.
  APP = <<~RUBY
    require "fiddle"
    require "litebucket"
    LiteBucket.register!(ARGV[0], required: true)
    $all = ARGV[2].to_i.times.map do |n|
      db = SQLite3::Database.new("file:\#{ARGV[1]}/\#{n}?vfs=litebucket&sync=batched&write_lease=1&flush_ms=60000")
      ["CREATE TABLE t (id INTEGER PRIMARY KEY)", "INSERT INTO t VALUES (1)", "INSERT INTO t VALUES (2)"].each { |sql| db.execute(sql) }
      db
    end
    # Ruby would close them first.
    def exit_without_closing(code) = Fiddle::Function.new(Fiddle.dlopen(nil)["exit"], [Fiddle::TYPE_INT], Fiddle::TYPE_VOID).call(code)
  RUBY

  { "" => 0, "exit 7" => 7, "raise 'stop'" => 1, "exit_without_closing 7" => 7 }.each do |last_line, code|
    [1, 3].each do |open|
      define_method("test_#{last_line.empty? ? 'nothing' : last_line} with #{open} open") do
        prefix = "t#{SecureRandom.hex(4)}"
        lib = File.expand_path("../lib", __dir__)
        _, stderr, status = Open3.capture3(RbConfig.ruby, "-I", lib, "-e", APP + last_line, EXT_PATH, prefix, open.to_s)
        assert_equal code, status.exitstatus, stderr
        refute_includes stderr, "[litebucket]"
        open.times do |n|
          db = SQLite3::Database.new(LiteBucket.database_uri("#{prefix}/#{n}", disk_cache_mb: 0))
          assert_equal [[1], [2]], db.execute("SELECT id FROM t"), "a commit that said OK is missing"
          db.close
          next unless last_line.start_with?("exit_without_closing")

          lease = JSON.parse(Net::HTTP.get(URI("#{ENDPOINT}/rb-exit/#{prefix}/#{n}/write_lock.json")))
          assert_equal 0, lease["expires_at_ms"], "the next process has to wait"
        end
      end
    end
  end
end
