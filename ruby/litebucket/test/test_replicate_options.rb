# frozen_string_literal: true

# What the replicator does with `replace_larger_backup`, and with keys in `dbs` that it doesn't know.
# Needs `node`, for the in-memory S3 server.

require "minitest/autorun"
require "open3"
require "securerandom"
require "tmpdir"
require_relative "../lib/litebucket"

MOCK_S3 = IO.popen(["node", File.expand_path("../../../node/litebucket/test/mock_s3.mjs", __dir__)])
ENDPOINT = MOCK_S3.gets.to_s[/\AREADY (\S+)/, 1] or raise "mock_s3.mjs failed to start"
Minitest.after_run { Process.kill("TERM", MOCK_S3.pid) }

ENV["LITEBUCKET_EXT_PATH"] ||= File.expand_path("../../../target/release/#{LiteBucket.native_lib_filename}", __dir__)
ENV.update(
  "AWS_ENDPOINT_URL" => ENDPOINT, "AWS_REGION" => "us-east-1", "AWS_USE_PATH_STYLE_ENDPOINT" => "true",
  "AWS_ACCESS_KEY_ID" => "testkey", "AWS_SECRET_ACCESS_KEY" => "testsecret", "LITEBUCKET_BUCKET" => "rb-options"
)
LiteBucket.register!(required: true)

class ReplicateOptionsTest < Minitest::Test
  LIB = File.expand_path("../lib", __dir__)
  EXE = File.expand_path("../exe/litebucket-replicate", __dir__)

  def setup
    @dir = Dir.mktmpdir("lb-rb-options-")
    @root = "options/#{SecureRandom.hex(4)}"
    @large, @small = database("large", 300), database("small", 1)
    assert_predicate replicate(@large).last, :success?
    assert_equal 300, saved
  end

  def teardown = FileUtils.remove_entry(@dir)

  def test_the_tool_replaces_a_backup_by_a_smaller_database_only_when_told_to
    said, status = replicate(@small)
    refute_predicate status, :success?
    assert_includes said, "refusing to overwrite"
    assert_equal 300, saved

    said, status = replicate(@small, "--force-overwrite")
    assert_predicate status, :success?, said
    assert_includes said, '"replace_larger_backup" (--force-overwrite) is on'
    assert_equal 1, saved
  end

  # OptionParser completes what is unique. For this one, only the full name may count.
  def test_no_short_form_of_force_overwrite_counts
    %w[-f --f --force --force-overwrit --force_overwrite --FORCE-OVERWRITE].each do |flag|
      said, status = replicate(@small, flag)
      assert_equal [2, 300], [status.exitstatus, saved], "#{flag}: #{said}"
      assert_includes said, "invalid option: #{flag}"
    end
    # After `--` comes the folder, whatever it is called.
    Dir.mkdir(File.join(@dir, "--force-overwrite"))
    args = ["--once", "--db", @small, "--prefix", @root, "-f", "--", "--force-overwrite"]
    said, status = Open3.capture2e(RbConfig.ruby, "-I#{LIB}", EXE, *args, chdir: @dir)
    assert_equal [2, 300], [status.exitstatus, saved], said

    said, status = replicate(@large, "--int", "20", "--retain", "24") # as before
    assert_predicate status, :success?, said
  end

  def test_only_true_counts_for_start_replicator
    ["\"true\"", "1", "false", "nil"].each do |value|
      assert_includes start(@small, "replace_larger_backup: #{value}"), "refusing to overwrite"
      assert_equal 300, saved, value
    end
    error = assert_raises(ArgumentError) { LiteBucket.start_replicator(dbs: [], force_overwrite: true) }
    assert_includes error.message, "unknown keyword"
    start(@small, "replace_larger_backup: true")
    assert_equal 1, saved
  end

  def test_a_key_in_dbs_that_nobody_reads_is_named
    said = start(@large, "", 'tenant_key: "secret \xFF"') # JSON can't take the value
    assert_includes said, 'dbs[0]."tenant_key"'
    refute_includes said, "secret"
    assert_empty start(@large, "", "tenant_key_id: nil")
  end

  def test_a_key_in_dbs_that_is_not_valid_utf_8_does_not_stop_the_start
    ['"note\xFF"', '"note\xFF".b', '"note\xE9".dup.force_encoding("ISO-8859-1")'].each_with_index do |key, i|
      SQLite3::Database.new(@large) { |db| db.execute("INSERT INTO t (x) VALUES ('one more')") }
      assert_includes start(@large, "", "#{key} => 1"), 'dbs[0]."note'
      assert_equal 301 + i, saved, key
    end
  end

  private

  def database(name, rows)
    path = File.join(@dir, "#{name}.sqlite3")
    db = SQLite3::Database.new(path)
    db.execute("PRAGMA journal_mode = WAL")
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, x TEXT)")
    db.transaction { rows.times { db.execute("INSERT INTO t (x) VALUES (?)", ["x" * 3000]) } }
    db.close
    path
  end

  def replicate(path, *flags)
    Open3.capture2e(RbConfig.ruby, "-I#{LIB}", EXE, "--once", "--db", path, "--prefix", @root, *flags, @dir)
  end

  # In a process of its own, to read what is said on stderr.
  def start(path, options, entry = "")
    code = <<~RUBY
      LiteBucket.register!(required: true)
      rep = LiteBucket.start_replicator(dbs: [{ path: #{path.inspect}, prefix: "#{@root}/production", #{entry} }], once: true, #{options})
      sleep 0.02 until rep.finished?
      rep.stop!
    RUBY
    _out, said, status = Open3.capture3(RbConfig.ruby, "-I#{LIB}", "-rlitebucket", "-e", code)
    assert_predicate status, :success?, said
    said
  end

  def saved
    flags = SQLite3::Constants::Open::READONLY | SQLite3::Constants::Open::URI
    db = SQLite3::Database.new(LiteBucket.database_uri("#{@root}/production", disk_cache_mb: 0), flags: flags)
    db.get_first_value("SELECT count(*) FROM t")
  ensure
    db&.close
  end
end
