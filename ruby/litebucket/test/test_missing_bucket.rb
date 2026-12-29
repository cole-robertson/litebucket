# frozen_string_literal: true

# With a typo in the bucket's name, an app begins empty, and everybody else finds a bucket there afterwards. So a line on stderr says that it's
# new. It isn't an error.

require "minitest/autorun"
require "socket"
require "sqlite3"
require_relative "../lib/litebucket"

EXT_PATH = ENV.fetch("LITEBUCKET_EXT_PATH") do
  File.expand_path("../../../target/release/#{LiteBucket.native_lib_filename}", __dir__)
end
raise "Missing liblitebucket shared library at #{EXT_PATH}" unless File.exist?(EXT_PATH)

class MissingBucketTest < Minitest::Test
  def test_a_line_says_that_the_bucket_is_new
    door = TCPServer.new("127.0.0.1", 0)
    server = fork { serve(door) } # in a process of its own: while SQLite waits, no other thread of this one runs
    ENV.update(
      "AWS_ENDPOINT_URL" => "http://127.0.0.1:#{door.addr[1]}", "AWS_REGION" => "us-east-1", "AWS_USE_PATH_STYLE_ENDPOINT" => "true",
      "LITEBUCKET_BUCKET" => "typo", "AWS_ACCESS_KEY_ID" => "k", "AWS_SECRET_ACCESS_KEY" => "s"
    )
    LiteBucket.register!(EXT_PATH, required: true)
    line = "[litebucket] there was no bucket 'typo', so LiteBucket has made one, and nothing is in it."
    [1, 0].each do |times|
      _, stderr = capture_subprocess_io do
        db = SQLite3::Database.new(LiteBucket.database_uri("shop#{times}", sync: :strict), flags: SQLite3::Constants::Open::READWRITE | SQLite3::Constants::Open::CREATE | SQLite3::Constants::Open::URI)
        assert_equal [[0]], db.execute("SELECT count(*) FROM sqlite_master")
        db.close
      end
      assert_equal times, stderr.scan(line).size, stderr
      assert_nil LiteBucket.last_error
    end
  ensure
    Process.kill(:KILL, server) && Process.wait(server) if server
  end

  private

  # A bucket that isn't there until somebody creates it, and stays empty.
  def serve(door)
    is_there = false
    loop do
      client = door.accept
      request = +""
      while (line = client.gets) && line != "\r\n" do request << line end
      client.read(request[/^content-length: (\d+)/i, 1].to_i)
      method, path = request.split
      is_there ||= method == "PUT" && path.delete("/") == "typo"
      status, body =
        if !is_there then [404, "<Error><Code>NoSuchBucket</Code></Error>"]
        elsif path.include?("list-type") then [200, "<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>"]
        elsif method == "GET" then [404, "<Error><Code>NoSuchKey</Code></Error>"]
        else [200, ""]
        end
      client.write("HTTP/1.1 #{status} X\r\ncontent-length: #{body.bytesize}\r\netag: \"e\"\r\nconnection: close\r\n\r\n#{body unless method == "HEAD"}")
      client.close
    end
  end
end
