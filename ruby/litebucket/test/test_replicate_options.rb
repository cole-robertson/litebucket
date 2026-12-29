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
    assert_includes said, "THIS BACKUP IS BEING REPLACED"
    assert_equal 1, saved
  end

  # Each pass counts as an error, and a refusal lasts until somebody acts.
  def test_the_tool_does_not_say_a_refusal_in_every_pass
    args = ["--db", @small, "--prefix", @root, "--interval-ms", "20"]
    said = Open3.popen2e(RbConfig.ruby, "-I#{LIB}", EXE, *args, chdir: @dir) do |_, out, tool|
      sleep 3
      Process.kill("TERM", tool.pid)
      out.read
    end
    refusals = said.lines.grep(/refusing to overwrite/)
    # At once, and in the last status when it ends.
    assert_operator refusals.size, :<=, 2, said
    assert refusals.first.to_s.start_with?("[litebucket] "), said
    assert_equal 300, saved
  end

  # The refusal has its own line, and the tool says nothing more about it. So the status has to name the other one, whichever comes first.
  def test_a_refusal_does_not_hide_the_error_of_another_database
    broken = File.join(@dir, "broken.sqlite3")
    File.write(broken, "this is no database " * 500)
    ["a", "z"].each do |name|
      dbs = "#{@small}=#{@root}/production,#{broken}=#{@root}/#{name}"
      said, status = Open3.capture2e({ "LITEBUCKET_REPLICATE_DBS" => dbs }, RbConfig.ruby, "-I#{LIB}", EXE, "--once", @dir)
      refute_predicate status, :success?
      assert_equal 1, said.lines.grep(/\A\[litebucket\] .*refusing to overwrite/).size, said
      last = said.lines.grep(/failing \(--once\)/).first.to_s
      assert_includes last, "errors=2"
      assert_includes last, "#{@root}/#{name}: ", "the other database isn't named: #{said}"
    end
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

  # Nobody heard of it: the app went on, and there was no backup.
  def test_a_path_with_a_typo_is_named
    code = <<~RUBY
      rep = LiteBucket.start_replicator(dbs: [{ path: "ap.sqlite3", prefix: "#{@root}/typo" }, { path: #{@small.inspect}, prefix: "#{@root}/right" }], interval_ms: 50)
      sleep 12
      puts rep.status["total_errors"], rep.stop!["active_databases"]
    RUBY
    out, said, status = Open3.capture3(RbConfig.ruby, "-I#{LIB}", "-rlitebucket", "-e", code, chdir: @dir)
    line = "NO BACKUP of '#{File.realpath(@dir)}/ap.sqlite3': there's no such file"
    assert_equal [true, "0\n1\n"], [status.success?, out], said
    assert_equal ["#{line} yet. The backup begins by itself", "#{line}, so nothing of it was backed up"], said.scan(/NO BACKUP of .*?(?:begins by itself|backed up)/)
  end

  # Without any name, the tool looks for the four databases of Rails 8. An app that has no Solid Queue doesn't miss that one.
  def test_the_tool_names_only_what_it_was_given_or_the_first_one_if_nothing_is_there
    Dir.mkdir(storage = File.join(File.realpath(@dir), "storage"))
    run = lambda do |*args|
      Open3.popen2e(RbConfig.ruby, "-I#{LIB}", EXE, "--interval-ms", "50", *args, chdir: @dir) do |_, out, tool|
        sleep 12
        Process.kill("TERM", tool.pid)
        out.read.scan(/NO BACKUP of '(.*?)'/).flatten
      end
    end
    empty, typo = [[storage], ["--db", "storage/ap.sqlite3", "--prefix", "#{@root}/new", "--lock-file", "another.lock"]].map { |args| Thread.new { run.call(*args) } }.map(&:value)
    assert_equal [File.join(storage, "production.sqlite3")] * 2, empty
    assert_equal [File.join(storage, "ap.sqlite3")] * 2, typo
    FileUtils.mv(@small, File.join(storage, "production.sqlite3"))
    assert_empty run.call(storage)
  end

  # Whoever gives a folder thinks that everything in it is backed up. What the line says is typed in a new shell and another folder.
  def test_the_tool_says_what_a_folder_leaves_out
    [["alone", []], ["beside", ["--db", "it's beside/jobs.sqlite3"]]].each do |name, options|
      root, folder = "#{@root}-#{name}", File.join(File.realpath(@dir), "it's #{name}")
      FileUtils.mkdir_p(File.join(folder, "tenants"))
      %w[production production_queue production_cache jobs tenants/acme].each { |file| FileUtils.cp(@small, File.join(folder, "#{file}.sqlite3")) }
      run = lambda do |line, from|
        tool = "#{RbConfig.ruby} '-I#{LIB}' '#{EXE}' --once --prefix #{root}"
        Open3.capture2e("sh", "-c", line.sub("TOOL", tool), chdir: from).tap { |said, status| assert_predicate status, :success?, said }.first
      end
      said = run.call("TOOL #{options.map { |o| %("#{o}") }.join(" ")} \"it's #{name}\"", @dir)
      line = said.lines.grep(/NO BACKUP/)
      assert_equal 1, line.size, said
      left_out = name == "alone" ? ["jobs"] : %w[production production_queue]
      assert_includes line[0], "NO BACKUP of #{left_out.map { |file| "'#{folder}/#{file}.sqlite3'" }.join(", ")}"
      refute_includes said.lines.grep(/NO BACKUP/)[0].split(". To back up")[0], "production_cache"
      assert_equal name == "beside", line[0].include?("1 database(s) in '#{folder}/tenants': beside given databases, the folder #{folder} has no effect")

      # The app goes on writing, and each new row has to get there.
      %w[production production_queue jobs tenants/acme].each { |file| SQLite3::Database.new(File.join(folder, "#{file}.sqlite3")) { |db| db.execute("INSERT INTO t (x) VALUES ('new')") } }
      said = run.call("#{line[0].split("leave the rest as it is: ")[1].chomp} TOOL \"#{folder}\"", "/")
      refute_includes said, "NO BACKUP"
      # `--db` alone always has the place `production`.
      places = name == "alone" ? %w[production production_queue jobs tenants/acme] : %w[production production-2 production_queue tenants/acme]
      assert_equal [2] * 4, places.map { |place| saved("#{root}/#{place}") }, said
    end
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

  # The values of these variables may have a slash too many. A backup doesn't stop because of that, and stays in its place.
  def test_the_tools_go_on_with_a_slash_too_many
    tool = ["-I#{LIB}", EXE, "--once", @dir]
    rake = ["-I#{LIB}", "-rrake", "-e", 'load "tasks/litebucket.rake"; Rake::Task["litebucket:replicate"].invoke']
    Dir.mkdir(tenants = File.join(@dir, "customers"))
    FileUtils.cp(@small, File.join(tenants, "acme.sqlite3"))
    { "LITEBUCKET_REPLICATE_DBS" => [tool, { "LITEBUCKET_REPLICATE_DBS" => "#{@small}=/#{@root}//a/" }, "a"],
      "LITEBUCKET_PREFIX_ROOT" => [tool, { "LITEBUCKET_PREFIX_ROOT" => "/#{@root}//b/", "LITEBUCKET_REPLICATE_DBS" => "#{@small}=" }, "b/small"],
      "LITEBUCKET_PREFIX" => [rake, { "LITEBUCKET_PREFIX" => "/#{@root}//c/", "LITEBUCKET_REPLICATE_DB" => @small }, "c"],
      "LITEBUCKET_REPLICATE_DBS, rake" => [rake, { "LITEBUCKET_REPLICATE_DBS" => "#{@small}=/#{@root}//d/" }, "d"],
      "LITEBUCKET_PREFIX, two databases" => [rake, { "LITEBUCKET_PREFIX" => "#{@root}/g/primary/", "LITEBUCKET_REPLICATE_DBS" => "#{@small},#{File.join(tenants, "acme.sqlite3")}" }, "g/primary/acme"],
      "LITEBUCKET_TENANTS_PREFIX" => [rake, { "LITEBUCKET_TENANTS_PREFIX" => "/#{@root}//e/", "LITEBUCKET_TENANTS_DIR" => tenants }, "e/acme"],
      "LITEBUCKET_TENANTS_PREFIX, without customers" => [rake, { "LITEBUCKET_TENANTS_PREFIX" => "../x", "LITEBUCKET_REPLICATE_DBS" => "#{@small}=#{@root}/f" }, "f"] }.each do |what, (command, env, place)|
      skip "without the gem rake, only the program is tested" if command == rake && Gem::Specification.find_all_by_name("rake").empty?
      said, status = Open3.capture2e({ "LITEBUCKET_REPLICATE_ONCE" => "1" }.merge(env), RbConfig.ruby, *command, chdir: @dir)
      assert_predicate status, :success?, "#{what}: #{said}"
      assert LiteBucket.prefix_exists?("#{@root}/#{place}"), "#{what}: #{said}"
      # The replicator knows a backup by the text of its name. In another form, the whole database would go up again.
      assert_includes said, " dbs=/#{@root}//a/(" if place == "a"
    end
    # A dot as a part has always been an error, and so have two databases with one name.
    { "#{@small}=/" => /invalid empty/i, "#{@small}=./#{@root}/h" => /path segments are forbidden/, "#{@small}=#{@root}/h/." => /path segments are forbidden/,
      "#{@small}=#{@root}/h,#{@large}=/#{@root}//h/" => /duplicate/i }.each do |dbs, why|
      [tool, rake].each do |command|
        said, status = Open3.capture2e({ "LITEBUCKET_REPLICATE_ONCE" => "1", "LITEBUCKET_REPLICATE_DBS" => dbs }, RbConfig.ruby, *command, chdir: @dir)
        refute_predicate status, :success?, dbs
        assert_match(why, said)
        refute LiteBucket.prefix_exists?("#{@root}/h"), dbs
      end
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

  def saved(place = "#{@root}/production")
    flags = SQLite3::Constants::Open::READONLY | SQLite3::Constants::Open::URI
    db = SQLite3::Database.new(LiteBucket.database_uri(place, disk_cache_mb: 0), flags: flags)
    db.get_first_value("SELECT count(*) FROM t")
  ensure
    db&.close
  end
end
