# frozen_string_literal: true

# With a wrong key, S3 sends back whose it was and the whole text that was signed, and the session token is in there. An app hands its
# exceptions on to an error tracker, so nothing of that may be in them.

require "minitest/autorun"
require "socket"
require "sqlite3"
require_relative "../lib/litebucket"

EXT_PATH = ENV.fetch("LITEBUCKET_EXT_PATH") do
  File.expand_path("../../../target/release/#{LiteBucket.native_lib_filename}", __dir__)
end
raise "Missing liblitebucket shared library at #{EXT_PATH}" unless File.exist?(EXT_PATH)

class RefusedKeysTest < Minitest::Test
  KEY = "AKIAMADEUPKEYID"
  TOKEN = "FwoGZXIvYXdzEBYaDMADEUPmadeupTOKENmadeUPmade"

  def test_no_key_of_ours_is_in_an_exception
    door = TCPServer.new("127.0.0.1", 0)
    server = fork { refuse(door) } # in a process of its own: while SQLite waits, no other thread of this one runs
    ENV.update(
      "AWS_ENDPOINT_URL" => "http://127.0.0.1:#{door.addr[1]}", "AWS_REGION" => "us-east-1", "AWS_USE_PATH_STYLE_ENDPOINT" => "true",
      "LITEBUCKET_BUCKET" => "bucket", "AWS_ACCESS_KEY_ID" => KEY, "AWS_SECRET_ACCESS_KEY" => "made up", "AWS_SESSION_TOKEN" => TOKEN
    )
    LiteBucket.register!(EXT_PATH, required: true)
    flags = SQLite3::Constants::Open
    texts = [
      assert_raises(RuntimeError) { LiteBucket.prefix_exists?("shop") }.full_message,
      assert_raises(SQLite3::Exception) do
        db = SQLite3::Database.new(LiteBucket.database_uri("shop"), flags: flags::READWRITE | flags::CREATE | flags::URI)
        db.execute("CREATE TABLE t (id)")
      end.full_message + LiteBucket.last_error
    ]
    texts.each do |text|
      assert_includes text, "<Code>SignatureDoesNotMatch</Code><Message>S3 says no.</Message>"
      [KEY, TOKEN, "x-amz-", "CanonicalRequest"].each { |ours| refute_includes text, ours }
    end
  ensure
    Process.kill(:KILL, server) && Process.wait(server) if server
  end

  private

  def refuse(door)
    loop do
      client = door.accept
      request = +""
      while (line = client.gets) && line != "\r\n" do request << line end
      client.read(request[/^content-length: (\d+)/i, 1].to_i)
      body = "<Error><Code>SignatureDoesNotMatch</Code><Message>S3 says no.</Message><AWSAccessKeyId>#{KEY}</AWSAccessKeyId>" \
             "<Token-0>#{TOKEN}</Token-0><CanonicalRequest>#{request}</CanonicalRequest></Error>"
      client.write("HTTP/1.1 403 Forbidden\r\ncontent-length: #{body.bytesize}\r\nconnection: close\r\n\r\n#{body}")
      client.close
    end
  end
end
