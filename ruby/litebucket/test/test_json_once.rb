# frozen_string_literal: true

# Operations that answer in JSON run exactly once, also when the answer is over 4 KB. An answer that
# didn't fit the first buffer used to be thrown away, and the operation ran again.

require "minitest/autorun"
require "tmpdir"
require_relative "../lib/litebucket"

EXT_PATH = ENV.fetch("LITEBUCKET_EXT_PATH") do
  File.expand_path("../../../target/release/#{LiteBucket.native_lib_filename}", __dir__)
end
raise "Missing liblitebucket shared library at #{EXT_PATH}" unless File.exist?(EXT_PATH)

LiteBucket.register!(EXT_PATH, required: true)

class JsonOnceTest < Minitest::Test
  ROWS = 200
  LONG = "x" * 5000

  def setup
    @dir = Dir.mktmpdir("lb-once-")
  end

  def teardown
    FileUtils.remove_entry(@dir)
  end

  def test_every_changing_local_operation
    repo = conflicting_repo
    runs_once(repo, "checkpoint") { repo.checkpoint(label: LONG) }

    merged = runs_once(repo, "merge") { repo.merge("b", on_conflict: "theirs") }
    assert_equal ["three_way", ROWS], [merged["mode"], merged["conflicts"].size]

    update(repo, "b", "again")
    update(repo, "main", "again on main")
    pr = runs_once(repo, "create_pr") { repo.create_pr("b", title: LONG) }
    assert_equal 1, repo.list_prs.size
    merged = runs_once(repo, "merge_pr") { repo.merge_pr(pr["id"], on_conflict: "theirs") }
    assert_equal ROWS, merged["conflicts"].size

    repo.branch("c")
    db = repo.open("c")
    120.times { |i| db.execute("CREATE TABLE created_table_with_a_long_name_#{i} (id INTEGER PRIMARY KEY)") }
    db.close
    change = runs_once(repo, "create_changeset") { repo.create_changeset("c") }
    applied = runs_once(repo, "merge") { repo.apply_changeset(change["id"]) }
    assert_equal [true, 120], [applied["applied"], applied["tables_created"].size]

    old = repo.checkpoint(label: "old")
    update(repo, "main", "unwanted")
    new = repo.checkpoint(label: "new")
    update(repo, "main", "even later")
    look = ->(**options) { repo.revert_revisions(from_rev_id: old["rev_id"], to_rev_id: new["rev_id"], dry_run: true, **options)["conflicts"] }
    key = look.call.first["conflict_key"]
    decided = look.call(conflict_overrides: { key => "theirs" }).reject { |c| c["resolution"] == "unresolved" }
    assert_equal [key], decided.map { |c| c["conflict_key"] }
    reverted = runs_once(repo, "revert") do
      repo.revert_revisions(from_rev_id: old["rev_id"], to_rev_id: new["rev_id"], on_conflict: "theirs")
    end
    assert_equal ROWS, reverted["conflicts"].size
    update(repo, "main", "unwanted")
    modes = [false, true].map { |again| repo.revert_revisions(from_rev_id: old["rev_id"], to_rev_id: new["rev_id"], again: again)["mode"] }
    assert_equal %w[set_again revert], modes
  end

  def test_a_typo_makes_no_database
    path = File.join(@dir, "typo.db")
    repo = LiteBucket::LocalRepo.new(path)
    [-> { repo.checkpoint }, -> { repo.branch("b") }].each do |command|
      assert_match(/there's no file '.*typo.db'/, assert_raises(StandardError) { command.call }.message)
    end
    refute File.exist?(path)
  end

  def test_apply_without_a_copy
    repo = conflicting_repo
    repo.branch("c")
    update(repo, "c", "new")
    applied = repo.apply_changeset(repo.create_changeset("c")["id"], no_copy: true)
    assert_equal [true, ROWS, nil], applied.values_at("applied", "rows_updated", "new_target_rev_id")
  end

  def test_close_a_changeset
    repo = conflicting_repo
    id = repo.create_changeset("b")["id"]
    assert_equal ["closed", "closed"], [repo.close_changeset(id)["status"], repo.get_changeset(id)["status"]]
    assert_match(/was closed/, assert_raises(StandardError) { repo.apply_changeset(id) }.message)
  end

  def test_recover_selective
    tables = Array.new(120) { |i| format("recovered_table_with_a_long_name_%03d", i) }
    db = SQLite3::Database.new(File.join(@dir, "app.db"))
    tables.each { |t| db.execute_batch("CREATE TABLE #{t} (id INTEGER PRIMARY KEY); INSERT INTO #{t} VALUES (1);") }
    repo, = LiteBucket::LocalRepo.init(File.join(@dir, "app.db"))
    rev = repo.checkpoint
    tables.each { |t| db.execute("DELETE FROM #{t}") }
    db.close

    report = runs_once(repo, "recover_selective") { repo.recover_selective(from_rev_id: rev["rev_id"], tables: tables) }

    assert_equal tables.size, report["rows_recovered"]
  end

  def test_gc_branches_reports_what_it_reaped
    repo = conflicting_repo
    names = Array.new(50) { |i| format("expired-%02d-", i) + "x" * 80 }
    names.each { |name| repo.branch(name, ttl_seconds: 1) }

    assert_equal names, repo.gc_branches(now_ms: 2**45)["reaped_branches"].sort
  end

  def test_long_error
    repo = conflicting_repo
    error = assert_raises(RuntimeError) do
      repo.merge("b", on_conflict: "theirs", validate_sql: ["SELECT '#{LONG}' FROM missing_table"])
    end
    assert_includes error.message, "missing_table"
  end

  def test_threads_get_their_own_answers
    # One repo each: opening a repo sweeps temporary files, also those of a checkpoint in progress.
    repos = Array.new(8) { |i| conflicting_repo("app#{i}.db") }
    labels = Array.new(8) { |i| "#{i}:#{LONG}" }

    answers = repos.zip(labels).map { |repo, label| Thread.new { repo.checkpoint(label: label)["label"] } }.map(&:value)

    assert_equal labels, answers
    assert_equal labels, repos.flat_map { |repo| repo.log.map { |r| r["label"] } }.select { |l| labels.include?(l) }
  end

  private

  # A repo whose branch `b` and `main` changed the same rows.
  def conflicting_repo(name = "app.db")
    path = File.join(@dir, name)
    db = SQLite3::Database.new(path)
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
    db.transaction { ROWS.times { |i| db.execute("INSERT INTO t VALUES (?, 'base')", [i]) } }
    db.close
    repo, = LiteBucket::LocalRepo.init(path)
    repo.branch("b")
    %w[b main].each { |branch| update(repo, branch, "from #{branch}") }
    repo
  end

  def update(repo, branch, value)
    db = repo.open(branch)
    db.execute("UPDATE t SET v = ?", [value])
    db.close
  end

  # Runs the operation, checks that its answer was a long one, and counts its rows in the audit log.
  def runs_once(repo, action)
    count = -> { repo.audit_log(limit: 10_000).count { |entry| entry["action"] == action } }
    before = count.call
    answer = yield
    assert_operator JSON.generate(answer).size, :>, 4096, action
    assert_equal 1, count.call - before, "how often #{action} ran"
    answer
  end
end
