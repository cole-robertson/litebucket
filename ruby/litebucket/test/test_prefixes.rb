# frozen_string_literal: true

# The name of a database is taken exactly as it is, or refused, in every function that takes one.

require "cgi"
require "erb"
require "json"
require "minitest/autorun"
require "pathname"
require "stringio"
require "open3"
require "rbconfig"
require "tmpdir"
require "uri"
require "zlib"
require_relative "../lib/litebucket"
require_relative "../lib/litebucket/write_forwarding_middleware"

class PrefixesTest < Minitest::Test
  # The name has got as far as the library. No function may swallow this.
  Reached = Class.new(Exception) # rubocop:disable Lint/InheritException

  # The same lists in Python, Node and Ruby. The variable counts only for names that end like a file, and only in an address.
  GO_ON = [
      "a", "a/b", "a b/c d", "A.b~c/d-e_f", "m\u00fcller/\u65e5\u672c", "a/b.db/c", "a/b.dbx", "...", "a/.b",
      "a/b:c@d+e"
  ].freeze
  NOT_IN_AN_ADDRESS = [
      "a#", "a;b", "a/b?", "a&b", "a%", "a%62"
  ].freeze
  END_LIKE_A_FILE = [
      "app.db", "data/app.db", "tenants/x.db", "tenants/X.SQLite", "a/.sqlite3"
  ].freeze
  SPACES = [
      "a ", " a", " a/b "
  ].freeze
  REFUSED = [
      "", " ", "/", "a/", "a//", "/a", "//a", "a//b", ".", "..", "./a", "./x.db", "../a", "a/.", "a/..",
      "a/./b", "a/../b", "/srv/app/db.sqlite3", "data/app.db/", "a\n", "\na", "a\r\n", "a\tb", "a\u0000",
      "a\u0000b", "a\u0085", "a\\b"
  ].freeze
  OUR_FOLDER = [
      "a/ltx/b", "a/ltx", "a/b/ltx/c/main", "a/snapshots/b", "a/snapshots", "a/branches", "_litebucket_overlay_pins",
      "_litebucket_overlay_pins/a"
  ].freeze
  NOT_OUR_FOLDER = [
      "ltx", "ltx/a", "snapshots", "snapshots/a", "branches", "branches/a", "tenants/branches/pr-7", "a/LTX/b", "a/ltx2/b", "a/x.ltx",
      "a/_litebucket_overlay_pins"
  ].freeze
  FILES_OF_ANOTHER = [
      "a/ltx", "a/b/snapshots", "a/branches", "a/ltx/b/snapshots"
  ].freeze
  EMPTY = ["", " "].freeze
  NOT_TEXT = ["a\xFF", "\xC3", "m\xFCller", "a/\xE2\x82/b"].freeze

  # Every function that takes a name, with one name that is right for all others.
  EXACT = {
    "effective_txid" => ->(name) { LiteBucket.effective_txid(name) },
    "catch_up_to_txid!" => ->(name) { LiteBucket.catch_up_to_txid!(name, 1) },
    "catch_up_prefix!" => ->(name) { LiteBucket.catch_up_prefix!(name) },
    "flush_staged!" => ->(name) { LiteBucket.flush_staged!(name) },
    "write_owner_addr" => ->(name) { LiteBucket.write_owner_addr(name) },
    "write_owner_addr_or_probe" => ->(name) { LiteBucket.write_owner_addr_or_probe(name) },
    "invalidate_cached_owner" => ->(name) { LiteBucket.invalidate_cached_owner(name) },
    "notify_remote_commit!" => ->(name) { LiteBucket.notify_remote_commit!(name, 1) },
    "prefix_exists?" => ->(name) { LiteBucket.prefix_exists?(name) },
    "shred_prefix!" => ->(name) { LiteBucket.shred_prefix!(name) },
    "branch" => ->(name) { LiteBucket.branch(from: name, to: "ok") },
    "branch, a copy of" => ->(name) { LiteBucket.branch(from: name, to: "ok", copy: true) },
    "branch, to" => ->(name) { LiteBucket.branch(from: "ok", to: name, force: true) },
    "branch, to a copy" => ->(name) { LiteBucket.branch(from: "ok", to: name, copy: true) },
    "start_replicator" => ->(name) { LiteBucket.start_replicator(dbs: [{ path: "a.db", prefix: "ok" }, { path: "b.db", prefix: name }]) },
    "start_replicator, prefix_root" => ->(name) { LiteBucket.start_replicator(tenants_dir: "t", prefix_root: name) },
    "OverlaySession.create" => ->(name) { LiteBucket::OverlaySession.create("/tmp/x.lbo", "litebucket://#{name}") }
  }.freeze
  IN_AN_ADDRESS = {
    "database_uri" => ->(name) { LiteBucket.database_uri(name) },
    "database_uri, pin_txid" => ->(name) { LiteBucket.database_uri(name, pin_txid: 1) },
    "database_uri_from_env" => ->(name) { LiteBucket.database_uri_from_env(name) },
    "queue_database_uri_from_env" => ->(name) { LiteBucket.queue_database_uri_from_env(name) },
    "cache_database_uri_from_env" => ->(name) { LiteBucket.cache_database_uri_from_env(name) },
    "cable_database_uri_from_env" => ->(name) { LiteBucket.cable_database_uri_from_env(name) }
  }.freeze
  # What isn't only for config/database.yml.
  OPENS = IN_AN_ADDRESS.reject { |function, _| function.end_with?("_from_env") }.freeze
  OURS = %w[DATABASE_URL LITEBUCKET_PREFIX S3_PREFIX].freeze

  def setup
    got = @got = []
    @before = [[LiteBucket, :bind_native], [LiteBucket, :register!], [LiteBucket::NativeABI, :bind]].map { |owner, name| [owner, name, owner.method(name)] }
    @loaded = %i[@loaded @loaded_path].to_h { |name| [name, LiteBucket.instance_variable_get(name)] }
    @loaded.each_key { |name| LiteBucket.instance_variable_set(name, "as if") }
    LiteBucket.define_singleton_method(:register!) { |*, **| true }
    [[LiteBucket, :bind_native], [LiteBucket::NativeABI, :bind]].each do |owner, name|
      owner.define_singleton_method(name) { |*, **| ->(*args) { got << args.grep(String).join(" ") and raise Reached } }
    end
  end

  def teardown
    @before.each { |owner, name, method| owner.define_singleton_method(name, method) }
    @loaded.each { |name, value| LiteBucket.instance_variable_set(name, value) }
  end

  # A stand-in for `litebucket_shred` that gives this answer.
  def shreds(answer)
    raw = JSON.generate(answer)
    lambda do |_name, _others, out, _size|
      out.arg.respond_to?(:put_bytes) ? out.arg.put_bytes(0, raw) : out.arg[0, raw.bytesize] = raw
      raw.bytesize
    end
  end

  def with_env(given)
    given = { "LITEBUCKET_BUCKET" => "bucket" }.merge(OURS.to_h { |name| [name, nil] }, given)
    before = given.to_h { |name, _| [name, ENV[name]] }
    given.each { |name, value| ENV[name] = value }
    yield
  ensure
    before.each { |name, value| ENV[name] = value }
  end

  # What the library or SQLite gets, or the error if the name is refused before that.
  def outcome(take, name, variables = {})
    @got.clear
    with_env(variables) { take.(name).to_s }
  rescue Reached
    @got.first
  rescue ArgumentError => e
    assert_empty @got, "refused before anything happens"
    e
  end

  # The database that the library opens for this address (`open_dynamic_uri_state` in vfs.rs). A name that ends like a file, or begins with
  # `./`, means the variable's, except beside these options.
  def place(uri, given = {})
    path, options = uri.delete_prefix("file:").split("?", 2)
    exact = options.split("&").any? { |option| option.match?(/\A(?:overlay\w*|base|txid|at)=/i) }
    its = given.values_at("LITEBUCKET_PREFIX", "S3_PREFIX").find { |value| !value.to_s.strip.empty? } unless exact
    path = its.strip if its && (path.start_with?("./") || path.match?(/\.(?:db|sqlite3?)\z/i))
    name = path.gsub(/%(\h\h)/) { $1.hex.chr }.split("/").reject { |part| ["", "."].include?(part) }.join("/")
    name.empty? ? "default" : name
  end

  def goes_on(functions, names, variables = {})
    functions.to_a.product(names).each do |(function, take), name|
      got = outcome(take, name, variables)
      assert_kind_of String, got, "#{function}, #{name.inspect}: #{got.inspect}"
      assert got.b.include?(name.b) || got.include?(JSON.generate(name)[1..-2]), "#{function}, #{name.inspect}: #{got}"
    end
  end

  def refused(functions, names, why, variables = {})
    functions.to_a.product(names).each do |(function, take), name|
      got = outcome(take, name, variables)
      assert_kind_of ArgumentError, got, "#{function}, #{name.inspect}: #{got.inspect}"
      assert_match why, got.message, "#{function}, #{name.inspect}"
    end
  end

  # In a container without `LANG`, that's how paths and names come from the environment.
  def test_names_and_paths_without_an_encoding_get_through
    takes = {
      "path" => ->(name) { LiteBucket.start_replicator(dbs: [{ path: name, prefix: "ok" }]) },
      "prefix" => ->(name) { LiteBucket.start_replicator(dbs: [{ path: "a.db", prefix: name }]) },
      "prefix_root" => ->(name) { LiteBucket.start_replicator(tenants_dir: "t", prefix_root: name) },
      "tenants_dir" => ->(name) { LiteBucket.start_replicator(tenants_dir: name, prefix_root: "ok") },
      "a branch" => ->(name) { LiteBucket.local_op(op: "checkpoint", db_path: name, branch: "main") }
    }
    takes.to_a.product(%w[BINARY US-ASCII UTF-8]) do |(what, take), encoding|
      got = outcome(take, (+"müller").force_encoding(encoding))
      assert_includes got.b, "müller".b, "#{what}, #{encoding}"
    end
  end

  def test_every_function_takes_a_name_exactly_or_refuses_it
    all = EXACT.merge(IN_AN_ADDRESS)
    goes_on(all, GO_ON + END_LIKE_A_FILE)
    # In Ruby, a space at the end has always been part of the name, also in an address. Only `_from_env` and `branch` took it off.
    from_env = IN_AN_ADDRESS.select { |function, _| function.end_with?("_from_env") }
    branches = all.select { |function, _| function.start_with?("branch") }
    goes_on(all.except(*from_env.keys, *branches.keys), SPACES)
    goes_on(EXACT, NOT_IN_AN_ADDRESS)
    refused(OPENS, NOT_IN_AN_ADDRESS, /must not contain/)
    why = /\Ainvalid LiteBucket prefix .*refuse it, and don't change it\z/
    refused(branches, SPACES, why)
    refused(branches, [" a/b", "a/b "], /begins or ends with a space\. .* it's "a\/b", the same database\./)
    # What stands in config/database.yml. No customer chooses that, so it goes to the library exactly as it always has.
    odd = ["a/b", "a/b/", "/a/b", "a//b", "./a/b", " a/b ", "a/b\n", "/a/./b/", "x/app.db", "./x.db", "x/app.db/", "%61cme/b", "my%20shop", "50%", "../a", "a\\b"]
    # Beside an address for the main database, the others have names of their own.
    [{}, { "S3_PREFIX" => "/shop/" }, { "DATABASE_URL" => "litebucket://main?sync=strict", "S3_PREFIX" => "uploads" }].product(from_env.to_a, odd).each do |given, (function, take), name|
      its = given["DATABASE_URL"] && function == "database_uri_from_env" ? "main" : name.strip
      assert_equal "file:#{its}", outcome(take, name, given)[/\A[^?]*/], [function, name, given].inspect
    end
    refused(from_env, ["a#", "a;b", "a/b?", "a&b", "a\nb"], /must not contain &, \?, #, ;, CR, LF, or NUL/)
    templates = { "tenanted_database_uri" => ->(name) { LiteBucket.tenanted_database_uri(name) }, "tenanted_database_uri_from_env" => ->(name) { LiteBucket.tenanted_database_uri_from_env(name) } }
    ["a/%{tenant}/b", "/a/%{tenant}/b/", "a//%{tenant}/b", "a%%/%{tenant}", "%61/%{tenant}"].product(templates.to_a) { |name, (function, take)| assert_equal "file:#{name}", outcome(take, name)[/\A[^?]*/], [function, name].inspect }
    refused(templates, ["./a/%{tenant}", "a/%{tenant}.db"], /one and the same database for every customer/, { "S3_PREFIX" => "shop" })
    # The folder for all customers. No customer chooses that either, but an app can make a list of its customers for `dbs`.
    root = "start_replicator, prefix_root"
    refused(all.except(root, *from_env.keys), REFUSED - EMPTY, why)
    capture_io { (REFUSED + SPACES).each { |name| assert_equal name, JSON.parse(outcome(all[root], name))["prefix_root"] } }
    # In these, an empty name has always meant that none is given, or that there is no such database.
    may_be_empty = from_env.keys + ["effective_txid", "catch_up_to_txid!", "catch_up_prefix!", "flush_staged!", "write_owner_addr", "write_owner_addr_or_probe", "invalidate_cached_owner", "notify_remote_commit!", "prefix_exists?", "start_replicator, prefix_root"]
    refused(all.except(*may_be_empty), EMPTY, /it's empty\. Perhaps a variable isn't set\./)
    all.slice(*may_be_empty).each { |function, take| assert_kind_of String, outcome(take, ""), function }
    ["", " ", nil].each do |none|
      from_env.each { |function, take| assert_equal "file:myapp#{{ "database" => "" }.fetch(function[/\A[a-z]+/]) { |name| "/#{name}" }}", outcome(take, none, { "LITEBUCKET_PREFIX" => "myapp" })[/\A[^?]*/], function }
    end
    refused(all.except(root), NOT_TEXT, /it isn't valid text.*refuse it, and don't change it\z/)
    goes_on(all, ["m\u00fcller".b])
    assert_equal "file:m\u00fcller", LiteBucket.database_uri("m\u00fcller".encode("ISO-8859-1"))[/\A[^?]*/]
  end

  def test_an_old_state_takes_a_name_exactly_or_refuses_it
    overlay = { "database_uri, at" => ->(name) { LiteBucket.database_uri(name, at: "-10m", overlay: "/tmp/x.lbo") } }
    goes_on(overlay, END_LIKE_A_FILE + %w[a tenants/acme], { "LITEBUCKET_PREFIX" => "shop/primary" })
    refused(overlay, REFUSED + NOT_TEXT, /\Ainvalid LiteBucket prefix .*refuse it, and don't change it\z/)
    refused(overlay, NOT_IN_AN_ADDRESS + SPACES, /\Ainvalid overlay URL\z/)
  end

  def test_a_part_that_is_the_librarys_own_folder
    writes = EXACT.slice("branch, to", "branch, to a copy")
    shred = EXACT.slice("shred_prefix!")
    at = { "database_uri, at" => ->(name) { LiteBucket.database_uri(name, at: "-10m", overlay: "/tmp/x.lbo") } }
    OUR_FOLDER.each do |name|
      why = /\Ainvalid LiteBucket prefix "#{name}": LiteBucket keeps files of its own under ".*", .* copy it, .* LiteBucket\.branch\(from: "#{name}", to: "another\/name", copy: true\)/
      refused({ **writes, **at, **IN_AN_ADDRESS }, [name], why)
      refused({ "DATABASE_URL" => ->(_) { LiteBucket.database_uri_from_env } }, [name], why, { "DATABASE_URL" => "litebucket://#{name}" })
    end
    # Copying from there and a backup go on.
    capture_io { goes_on(EXACT.except(*writes.keys, *shred.keys), OUR_FOLDER) }
    goes_on({ **EXACT, **at, **IN_AN_ADDRESS }, NOT_OUR_FOLDER)
    # Deleting takes everything below the name.
    refused(shred, FILES_OF_ANOTHER, /nothing was deleted\. LiteBucket keeps files of the database ".*" there/)
    goes_on(shred, ["a/ltx/b", "a/snapshots/b", "a/branches/b", "ltx", "snapshots", "branches"])
  end

  def test_a_backup_among_another_databases_files_goes_on_and_says_so_once
    _, said = capture_io do
      2.times { goes_on(EXACT.slice("start_replicator", "start_replicator, prefix_root"), ["x/ltx", "x/ltx/b", "x/branches/b", "ltx"]) }
      goes_on(EXACT.slice("start_replicator, prefix_root"), ["x/branches"]) # the databases are below it
      goes_on(EXACT.slice("start_replicator", "start_replicator, prefix_root"), ["/ltx/b"], { "S3_PREFIX" => "/ltx/b" }) # `ltx` is the first part here
    end
    assert_equal %w[x/ltx/b x/ltx].map { |name| "LiteBucket: #{name}: LiteBucket keeps files of another database under x/ltx. Give this backup another name." }, said.lines(chomp: true).sort
  end

  # The library has always refused such a folder, but the other databases have a backup.
  def test_a_folder_for_customers_with_a_dot_says_so_once
    _, said = capture_io { 2.times { ["./dot", "dot/.", "dot/../b", "a/b", "/a//"].each { |name| outcome(EXACT["start_replicator, prefix_root"], name) } } }
    assert_equal ["./dot", "dot/.", "dot/../b"].map { |name| "LiteBucket: no customer in tenants_dir is backed up, because prefix_root #{name.inspect} has a part that is `.` or `..`. Write it without that." }, said.lines(chomp: true)
    _, said = capture_io { outcome(->(name) { LiteBucket.start_replicator(prefix_root: name) }, "../x") }
    assert_empty said
  end

  def test_what_is_not_plain_text
    it = Class.new { def to_s = "backup/main" }.new
    [:"backup/main", Pathname("backup/main"), it].each do |name|
      EXACT.merge(IN_AN_ADDRESS).each { |function, take| assert_includes outcome(take, name).to_s, "backup/main", function }
    end
  end

  # Python and Node make such names. v0.8.1 and older had some of their checkpoints and sandboxes at another place.
  def test_a_checkpoint_that_is_still_at_its_older_place
    older = "base/checkpoints/a-b"
    name = "#{older}.id-#{"a1" * 16}"
    asked, there, deleted = [], [], 5
    before = %i[exists! fiddle_shred_fn].to_h { |function| [function, LiteBucket.method(function)] }
    LiteBucket.define_singleton_method(:exists!) { |place| asked << place and there.include?(place) }
    needs = ["shred_prefix!", "branch", "branch, a copy of", "OverlaySession.create"]
    all = EXACT.merge(IN_AN_ADDRESS).except("prefix_exists?")
    there.replace([older])
    all.each do |function, take|
      next assert_includes outcome(take, name), name, function unless needs.include?(function)

      error = assert_raises(LiteBucket::CheckpointMovedError, function) { with_env({}) { take.(name) } }
      assert_equal [older, nil], [error.older, error.deleted]
      # The line in it copies the rows to the new place.
      line = error.message[/copy them: (LiteBucket\.branch\(.*?copy: true\))\. If/, 1]
      assert_equal "#{older} #{name}", outcome(->(_) { eval(line) }, "")
    end
    [[name, older], []].each { |places| there.replace(places) and goes_on(all, [name]) }
    # Nobody asks the bucket for other names.
    asked.clear
    goes_on(all, ["a/b", older, "base/checkpoints/-1", name.sub("checkpoints", "saved"), name.chop, "#{name}a1", name.sub("id-", ""), "#{name}/x"])
    assert_empty asked
    # Deleting takes what is at the new place, and says if something is still at the older one.
    library = shreds(ok: true, deleted_objects: deleted)
    LiteBucket.define_singleton_method(:fiddle_shred_fn) { library }
    there.replace([name, older])
    error = assert_raises(LiteBucket::CheckpointMovedError) { LiteBucket.shred_prefix!(name) }
    assert_equal [older, 5], [error.older, error.deleted]
    assert_match(/\A5 objects were deleted under/, error.message)
    there.replace([name])
    assert_equal 5, LiteBucket.shred_prefix!(name)
  ensure
    before.each { |function, method| LiteBucket.define_singleton_method(function, method) }
    LiteBucket.singleton_class.send(:private, *before.keys)
  end

  def test_a_name_that_no_key_can_have
    refused(EXACT.except("start_replicator, prefix_root").merge(OPENS), ["\u00e4" * 513, "a/" * 600 + "b", "\xFF" * 1025], /it has \d+ bytes, and S3 takes no key with more than 1,024/)
    goes_on(EXACT.merge(OPENS), ["\u00e4" * 512])
  end

  def test_a_replicator_keeps_its_options
    sent = JSON.parse(outcome(->(_) { LiteBucket.start_replicator(dbs: [{ path: "a.db", prefix: "a", tenant_key_id: "acme" }], tenants_dir: "t", prefix_root: "x", per_tenant_key: true, once: true) }, ""))
    assert_equal [[{ "path" => "a.db", "prefix" => "a", "tenant_key_id" => "acme" }], "t", "x", true, true], sent.values_at("dbs", "tenants_dir", "prefix_root", "per_tenant_key", "once")
  end

  def test_only_an_address_means_the_variables_database
    # Such a database can be there, for example from a branch. Whoever has one can still look at it and delete it.
    given = { "LITEBUCKET_PREFIX" => "shop/primary" }
    goes_on(EXACT, ["tenants/shop.db"], given)
    refused(OPENS, ["tenants/shop.db"], /opens the database in LITEBUCKET_PREFIX/, given)
  end

  def test_no_function_is_missing_here
    takes = LiteBucket.singleton_methods(false).select do |name|
      LiteBucket.method(name).parameters.any? { |_, parameter| parameter.to_s.match?(/prefix|\A(from|to|dbs|source)\z/) }
    end
    have = EXACT.merge(IN_AN_ADDRESS).keys.map { |function| function.split(",").first.to_sym }
    # `parse_url` and `overlay_uri` only take an address apart or put one together.
    assert_empty takes - have - %i[overlay_uri]
    assert_operator takes.size, :>, 12
  end

  def test_a_name_that_ends_like_a_file_and_a_variable
    [[{ "LITEBUCKET_PREFIX" => "shop/primary" }, "shop/primary"], [{ "LITEBUCKET_PREFIX" => " ", "S3_PREFIX" => "/shop/app.db\n" }, "shop/app.db"]].each do |given, meant|
      variable = given.keys.find { |name| !given[name].strip.empty? }
      why = /#{variable} is set, .* opens the database in #{variable}, not one/
      refused(OPENS, END_LIKE_A_FILE, why, given)
      # Here all customers have always had one database.
      ["%{tenant}.db", "tenants/%{tenant}.db"].each do |template|
        line = with_env(given) { assert_raises(ArgumentError) { LiteBucket.tenanted_database_uri(template) } }.message[/one and the same database for every customer\. .*, write (LiteBucket\.database_uri\(.*\)) instead of the template, and take `tenanted` out of /, 1]
        assert_equal meant, place(with_env(given) { eval(line) }, given)
      end
      refused(IN_AN_ADDRESS.slice("database_uri"), ["./a", "./x.db", "data//x.db", "data/./x.db", "/srv/app/db.sqlite3"], why, given)
      goes_on(EXACT, END_LIKE_A_FILE, given)
      goes_on(EXACT.merge(IN_AN_ADDRESS), GO_ON + ["tenants/%{tenant}"], given)
      (END_LIKE_A_FILE + ["./x", "./data//x.db"]).each do |name|
        line = outcome(IN_AN_ADDRESS["database_uri"], name, given).message[/write (.*)\. If/, 1]
        assert_equal meant, place(with_env(given) { LiteBucket.database_uri(eval(line)) }, given)
        assert_match(/\AENV\.fetch\("LITEBUCKET_PREFIX", "/, line) if variable == "LITEBUCKET_PREFIX" # as in the notes
        # The value itself has always been an error there, because of the line break.
        assert_equal variable == "S3_PREFIX" ? meant : name.delete_prefix("./").sub("//", "/"), with_env({}) { eval(line) }
      end
      # A slash behind it has always kept the name from meaning the variable's database.
      line = outcome(IN_AN_ADDRESS["database_uri"], "data/app.db/", given).message[/It's the database "data\/app\.db", but while #{variable} is set, no address .* variables: (LiteBucket\.branch\(.*\))\. If/, 1]
      @got.clear
      assert_raises(Reached) { with_env(given) { eval(line.sub("another/name", "data/app-2")) } }
      assert_equal ["data/app.db data/app-2"], @got
      assert_includes outcome(IN_AN_ADDRESS["database_uri"], "shop//app.db", { variable => "shop/app.db" }).message, %(it's "shop/app.db", the same database.)
    end
  end

  # If both are set, the library takes the first one.
  def test_both_variables
    both = { "LITEBUCKET_PREFIX" => "shop/primary", "S3_PREFIX" => "uploads" }
    refused(IN_AN_ADDRESS.slice("database_uri"), ["x.db"], /LITEBUCKET_PREFIX is set, .* write ENV\.fetch\("LITEBUCKET_PREFIX", "x\.db"\)/, both)
    goes_on(IN_AN_ADDRESS.slice("database_uri"), ["shop/primary"], both)
    with_env(both) { assert_equal "shop/primary", LiteBucket.default_prefix_from_env }
  end

  def test_a_variable_without_a_name
    with_env("LITEBUCKET_BUCKET" => "b", "S3_PREFIX" => "/") do
      assert_includes assert_raises(ArgumentError) { LiteBucket.database_uri("x.db") }.message, 'write "default".'
    end
  end

  def test_the_variables_own_database
    ["shop/app.db", "shop//app.db", "./shop/app.db", "/shop/./app.db/", " shop/app.db\n"].each do |value|
      goes_on(IN_AN_ADDRESS.slice("database_uri"), ["shop/app.db"], { "LITEBUCKET_PREFIX" => value })
      next if value == "./shop/app.db" # then the name is the variable's whole value

      assert_includes outcome(IN_AN_ADDRESS["database_uri"], "./shop/app.db", { "LITEBUCKET_PREFIX" => value }).message, 'it\'s "shop/app.db", the same database.'
    end
  end

  # The answer is the one of v0.8.1 in both directions: the same database, or an error where there was one.
  def test_a_value_of_our_variables_that_was_an_error_or_no_name
    { "/" => "file:/?vfs", "." => "file:.?vfs", "a//b" => "file:a//b?vfs", "postgres://a/b" => "file:postgres://a/b?vfs", "a/b\n" => nil, "a?b" => nil, "a&b" => nil }.each do |value, uri|
      %w[LITEBUCKET_PREFIX S3_PREFIX DATABASE_URL].each do |name|
        got = outcome(->(given) { LiteBucket.database_uri(given) }, value, { name => value })
        uri ? assert_includes(got, uri) : assert_match(/must not contain/, got.message)
      end
    end
    ["a/b/", "/a/b", "a//b", "./a/b", "a/./b"].each do |value|
      with_env("LITEBUCKET_PREFIX" => value, "LITEBUCKET_BUCKET" => "b") do
        [-> { LiteBucket.database_uri(ENV["LITEBUCKET_PREFIX"], overlay: "/tmp/x.lbo") }, -> { LiteBucket.database_uri_from_env(overlay: "/tmp/x.lbo") }].each do |take|
          assert_equal "invalid overlay URL", assert_raises(ArgumentError, value, &take).message
        end
      end
    end
  end

  # A password in an address doesn't belong in a log.
  def test_an_address_in_an_error
    ["postgres:/user:secret@host/db/", "user:secret@host/db//x", "a//user:se:cr@secret@host", "a/x:secret@y/../b", "postgres://user:secret@host/db\n", "litebucket://user:secret@host/x//y"].each do |value|
      # The middleware leaves out a slash too many.
      middleware = ->(prefix) { LiteBucket::WriteForwardingMiddleware.new(nil, prefix: prefix) } if value.match?(%r{\Apostgres://|\.\.})
      [LiteBucket.method(:effective_txid), LiteBucket.method(:shred_prefix!), LiteBucket.method(:database_uri), *middleware].each do |take|
        refute_match(/secret/, outcome(take, value).tap { |error| assert_kind_of ArgumentError, error }.message)
      end
    end
    assert_includes outcome(LiteBucket.method(:database_uri), "user@example.com/").message, '"user@example.com/"'
    assert_includes outcome(LiteBucket.method(:effective_txid), "litebucket://a//b/?sync=strict").message, 'The name in it is "a/b".'
    %w[postgres://user:secret@host:5432/shop sqlite:///secret/app.db "litebucket://secret/production"].each do |value|
      [{}, { "S3_PREFIX" => "uploads" }].each do |given|
        message = outcome(IN_AN_ADDRESS["database_uri"], value, given).message
        why = given["S3_PREFIX"] && value.end_with?(".db") ? "While S3_PREFIX is set, it has always opened the database in S3_PREFIX" : "With one slash there, it's the same database as until now"
        assert_includes message, "it's an address, and not the name of a database. #{why}. If"
        refute_match(/secret/, message)
      end
    end
  end

  def test_the_errors_lead_to_the_same_database
    values = ["shop", "shop/primary ", " shop/primary\n", "/shop/primary", "shop//app.db", " ./shop/app.db", "shop/app.db/", "shop//app.db ", "shop/\u00e4.db"]
    names = ["tenants/acme", "//a/./b//", "x.db", "./x.db", "data/app.db/", "data//X.DB", "/srv/x.sqlite3", " a.db", "a.db ", "shop/app.db", "./shop/app.db", " shop/app.db", "shop/\u00e4.db", "./x", "a//b "]
    before = lambda do |name, value| # what was opened up to v0.8.1
      opened = value && (name.start_with?("./") || name.match?(/\.(db|sqlite3?)\z/i)) ? value.strip : name.chomp
      opened.split("/").reject { |part| ["", "."].include?(part) }.join("/")
    end
    [nil, *values].product(values + names).each do |value, name|
      now, set, steps = name, value, []
      while (answer = outcome(IN_AN_ADDRESS["database_uri"], now, { "LITEBUCKET_PREFIX" => set })).is_a?(ArgumentError) && steps.size < 6
        steps << now
        if (line = answer.message[/write (ENV.*|".*")\. If/, 1]) then now = with_env("LITEBUCKET_PREFIX" => set) { eval(line) }
        elsif (line = answer.message[/It's the database (".*"), but while/, 1]) then now, set = eval(line), nil # the one that the copy is made of
        elsif (line = answer.message[/it's (".*"), the same database\./, 1]) then now = eval(line)
        else now = now.chomp
        end
      end
      assert_kind_of String, answer, [value, name, steps].inspect
      assert_equal before.(name.chomp, value), before.(answer[/\Afile:([^?]*)/, 1], set), [value, name, steps].inspect
    end
  end

  def test_the_variables_own_name_without_a_locale
    uri = IO.popen([{ "LC_ALL" => "C", "S3_PREFIX" => nil, "LITEBUCKET_PREFIX" => "shop//\u00e4.db" }, RbConfig.ruby, "-Ilib", "-rlitebucket", "-e",
                    '$stdout.binmode.write LiteBucket.database_uri("shop/\xC3\xA4.db".b)'], &:read)
    assert_equal "file:shop/\u00e4.db", uri.force_encoding("UTF-8")[/\A[^?]*/]
  end

  def test_local_files_stay_local_files
    given = { "LITEBUCKET_PREFIX" => "shop/primary" }
    files = ["app.db", "data/app.db", "/srv/app/db.sqlite3", "./x.db"]
    goes_on({ "path" => ->(file) { LiteBucket.start_replicator(dbs: [{ path: file, prefix: "a" }]) },
              "source" => ->(file) { LiteBucket::OverlaySession.create("/tmp/x.lbo", file) },
              "the fallback without a bucket" => ->(file) { LiteBucket.database_uri_from_env("a", fallback: file) } },
            files, given.merge(LiteBucket::BUCKET_ENV_KEYS.to_h { |key| [key, nil] }))
  end

  # Each function gives the library exactly what it did up to v0.8.1: whoever runs an app that worked doesn't have to change a value.
  def test_our_own_variables_in_every_function
    strips = EXACT.select { |function, _| function.start_with?("branch") }.merge(IN_AN_ADDRESS.reject { |function, _| OPENS.key?(function) })
    exact = EXACT.reject { |function, _| function.start_with?("branch", "OverlaySession", "shred") }.merge(OPENS)
    # Something is deleted or replaced there. A name with an empty part of its own can be the same text by chance.
    never = EXACT.slice("shred_prefix!", "branch, to", "branch, to a copy")
    %w[LITEBUCKET_PREFIX S3_PREFIX].product(["a/b", "a/b/", "/a/b", "//a/b//", "a//b", "./a/b", "a/b ", "x/a/b.db"]).each do |variable, value|
      given = { variable => value }
      # Not a name that is only nearly the variable's.
      ["#{value}/", "/#{value}", "#{value} /", "#{value}\n", value.upcase + "/", *(value.upcase if value.start_with?("/", ".") || value.include?("//"))].each { |near| refused(EXACT.except("start_replicator, prefix_root").merge(IN_AN_ADDRESS.slice("database_uri")), [near], /\Ainvalid LiteBucket prefix/, given) }
      strips.except(*never.keys).each { |function, take| assert_includes [value.strip, "#{value.strip} ok"], outcome(take, value, given).sub(/\Afile:([^?]*).*/m, '\1'), [function, given].inspect }
      exact.each { |function, take| assert_includes outcome(take, value, given).then { |got| got.start_with?("{") ? JSON.parse(got).to_a.flatten.flat_map { |x| x.is_a?(Hash) ? x.values : x } : [got[/\A(?:file:)?([^?]*)/, 1]] }, value, [function, given].inspect }
      next goes_on(never, [value], given) if ["a/b", "x/a/b.db"].include?(value)

      refused(value == "a/b " ? never.except("shred_prefix!") : never, [value], /\Ainvalid LiteBucket prefix/, given)
    end
  end

  def test_only_the_whole_value_of_a_variable
    %w[LITEBUCKET_PREFIX S3_PREFIX].each do |name|
      with_env(name => "/x/a/b/") { ["a/b/", "/x/a/b/c"].each { |given| assert_raises(ArgumentError) { LiteBucket.database_uri(given) } } }
      with_env(name => "x/app.db", (%w[LITEBUCKET_PREFIX S3_PREFIX] - [name]).first => "shop") { assert_raises(ArgumentError) { LiteBucket.database_uri("y/app.db") } }
    end
  end

  # An option can make a name mean the database of that name, although a variable is set.
  def test_every_option_beside_a_name_that_ends_like_a_file
    values = Hash.new("1").merge(sync: :strict, overlay: "/tmp/x.lbo", at: "-10m", fallback: "local.db", preserve_prefix: true)
    options = LiteBucket.method(:database_uri).parameters.filter_map { |kind, name| name if kind == :key }
    assert_operator options.size, :>, 25
    [{ "S3_PREFIX" => "uploads" }, { "DATABASE_URL" => "litebucket://shop/app.db", "S3_PREFIX" => "uploads" }].product(options).each do |given, option|
      more = { option => values[option] }
      more[:overlay] = "/tmp/x.lbo" if %i[overlay_create base txid at].include?(option) # without the file, it's an error
      want = more.key?(:overlay) ? "shop/app.db" : "uploads"
      assert_equal want, place(with_env(given) { LiteBucket.database_uri_from_env("shop/app.db", **more) }, given), [given, option].inspect
      assert_equal more.key?(:overlay) ? "shop/queue.db" : "uploads", place(with_env(given) { LiteBucket.queue_database_uri_from_env("shop/queue.db", **more) }, given), [given, option].inspect
    end
  end

  # What these return is put together with other text in apps.
  def test_what_the_functions_for_the_variables_return
    with_env({}) { assert_equal ["app/primary", "x"], [LiteBucket.default_prefix_from_env, LiteBucket.default_prefix_from_env("x")] }
    [["myapp/", "myapp/"], [" /myapp/primary/\n", "/myapp/primary/"], ["./x.db", "./x.db"], ["/", "/"]].each do |value, text|
      with_env("LITEBUCKET_PREFIX" => value) { assert_equal text, LiteBucket.default_prefix_from_env }
    end
    with_env("DATABASE_URL" => " litebucket://a/b/ ") { assert_equal "litebucket://a/b/", LiteBucket.effective_database_url }
  end

  FOUR = %w[database queue cache cable].freeze

  def the_four(given)
    with_env(given) { FOUR.map { |name| place(LiteBucket.public_send("#{"#{name}_" if name != "database"}database_uri_from_env"), given) } }
  end

  # Where a Rails app has its four databases, for each value: the same as up to v0.8.1.
  def test_the_places_of_the_four_databases_for_a_variable
    { "myapp/primary" => %w[myapp/primary myapp], "myapp" => %w[myapp myapp], "/myapp/main\n" => %w[myapp/main myapp], "primary" => %w[primary primary], "/primary" => ["primary", nil],
      "/main" => ["main", nil], "myapp/primary/" => %w[myapp/primary myapp/primary], "myapp/main//" => %w[myapp/main myapp/main], "myapp/" => %w[myapp myapp], "myapp//primary" => %w[myapp/primary myapp],
      "/./myapp" => %w[myapp myapp], "/primary/" => %w[primary primary], "/" => ["default", nil], "/./" => ["default", nil], " a/primary " => %w[a/primary a], "a/app.db" => %w[a/app.db a/app.db],
      "a/app.db/" => %w[a/app.db a/app.db] }.each do |value, (main, others)|
      [{ "LITEBUCKET_PREFIX" => value }, { "S3_PREFIX" => value }, { "LITEBUCKET_PREFIX" => value, "S3_PREFIX" => "uploads/" }].each do |given|
        assert_equal [main, *%w[queue cache cable].map { |name| [others, name].compact.join("/") }], the_four(given), given.inspect
      end
    end
    # An address that begins like this means the variable's database itself, so all four are in one.
    { "./myapp" => "myapp", " ./myapp/primary/" => "myapp/primary", "./" => "default", "." => "default", "./a/app.db" => "a/app.db" }.each do |value, one|
      assert_equal [one] * 4, the_four("LITEBUCKET_PREFIX" => value), value
    end
  end

  def test_the_places_of_the_four_databases_for_an_address
    ["a/primary", "/a/primary", "a/primary/", "//a/primary//"].product(["", "?sync=strict"], ["", " ", "\n"], [{}, { "S3_PREFIX" => "uploads/" }]).each do |name, options, last, given|
      url = "litebucket://#{name}#{options}#{last}"
      assert_equal %w[a/primary a/queue a/cache a/cable], the_four(given.merge("DATABASE_URL" => url)), url
    end
    # The library takes such an address for the variable's database, but not those of the others.
    [["uploads/", "uploads"], ["/", "default"], [nil, "storage/production.sqlite3"]].each do |value, main|
      given = { "DATABASE_URL" => "litebucket://storage/production.sqlite3", "S3_PREFIX" => value }
      assert_equal [main, *%w[queue cache cable].map { |name| "storage/production.sqlite3/#{name}" }], the_four(given), given.inspect
    end
    # Beside an address, the name for the main database has never been used.
    with_env("DATABASE_URL" => "litebucket://a/primary") { assert_equal "file:a/primary", LiteBucket.database_uri_from_env("../x")[/\A[^?]*/] }
    assert_equal "a/primary", LiteBucket.parse_url(" litebucket:///a/primary/ ")[0]
    ["litebucket://a//b", "litebucket://a/../b", "litebucket://a b", "litebucket://"].each do |url|
      with_env("DATABASE_URL" => url) { assert_raises(ArgumentError, url) { LiteBucket.database_uri_from_env } }
    end
  end

  def test_the_error_names_the_same_database
    ["/a/b", "a/b/", "a//b", "./a/b", "//a/./b//"].each do |name|
      assert_equal "a/b", eval(outcome(IN_AN_ADDRESS["database_uri"], name).message[/it's (".*"), the same database\./, 1])
    end
    # Only an address leaves a dot out. In the other functions, there has never been a database with this name.
    ["./a/b", "a/./b"].each { |name| refute_includes outcome(EXACT["effective_txid"], name).message, "same database" }
    assert_includes outcome(EXACT["effective_txid"], "a//b").message, %(it's "a/b", the same database.)
  end

  def test_placeholders_for_format_may_stay
    goes_on(IN_AN_ADDRESS.slice("database_uri"), ["x/%{tenant}/main", "%{org}/%{tenant}", "x/%<org>s/main", "x/%<id>05d/main", "x/%s/main"])
    refused(IN_AN_ADDRESS.slice("database_uri"), ["x/a%/main", "%%", "x/%{ten ant}", "x/%d/main"], /must not contain %\. If a customer or somebody else has chosen it, refuse it, .* Only if your app has escaped the name itself, write URI\.decode_uri_component\(\.\.\.\)/)
  end

  def test_a_number_with_a_name_keeps_its_database
    named, number, call = outcome(IN_AN_ADDRESS["database_uri"], "x/%05d/main").message.match(/needs a name, too: (%<\w+>05d) for (%05d), with (format\(.*\))\z/).captures
    before, now = ["x/#{number}/main", LiteBucket.database_uri("x/#{named}/main")]
    [7, 70, 700].each { |id| assert_equal "file:#{format(before, id)}", eval(call.sub("...", "now").sub("7", id.to_s))[/\A[^?]*/] }
    assert_equal "file:x/7", format(LiteBucket.database_uri("x/#{named.sub("05", "")}"), name: 7)[/\A[^?]*/]
  end

  def test_escaped_names_keep_their_databases
    skip "URI.decode_uri_component comes with Ruby 3.2" unless URI.respond_to?(:decode_uri_component)

    names = ["acme", "two words", "m\u00fcller und s\u00f6hne", "a+b", "anna@example.com"]
    [ERB::Util.method(:url_encode), CGI.method(:escape), URI.method(:encode_www_form_component)].each do |escape|
      names.each do |name|
        # SQLite takes back every %XX in an address, and leaves each + as it is.
        same = escape.(name).b.gsub(/%\h\h/) { |code| code[1..].hex.chr }.force_encoding("UTF-8")
        assert_equal "file:#{same}/main", LiteBucket.database_uri("#{URI.decode_uri_component(escape.(name))}/main")[/\A[^?]*/]
      end
    end
  end

  def test_a_very_long_name_makes_no_very_long_error
    ["a//#{"x" * 60_000}", "a/ltx/#{"x" * 60_000}", "#{"x" * 60_000}.db", "#{"x" * 60_000}?", "#{"x" * 60_000}%"].each do |name|
      said = outcome(IN_AN_ADDRESS["database_uri"], name, { "S3_PREFIX" => "uploads" }).message
      assert_includes said, "characters)"
      assert_operator said.size, :<, 3_000
    end
    # Every name that can be in a bucket is there as a whole.
    assert_includes outcome(IN_AN_ADDRESS["database_uri"], "#{"x" * 1_000}/").message, %(it's "#{"x" * 1_000}", the same)
  end

  # Its length is looked at first: the pattern for placeholders took 9 seconds for a name of 100 KB.
  def test_a_template_that_no_key_can_have
    assert_match(/1,024 bytes/, assert_raises(ArgumentError) { LiteBucket.tenanted_database_uri("a/%{tenant}/" + "b" * 1024) }.message)
  end

  # A second one can come from a name that was put into the template.
  def test_a_template_has_its_placeholder_once
    reached = ->(name, **) { raise Reached, name }
    before = %i[prefix_exists? shred_prefix!].to_h { |name| [name, LiteBucket.method(name)] }
    before.each_key { |name| LiteBucket.define_singleton_method(name, &reached) }
    [LiteBucket.method(:shred_tenant!), LiteBucket.method(:tenant_exists?)].each do |take|
      ["a/%{tenant}/main", "a/{tenant}/main"].each { |template| assert_equal "a/x/main", assert_raises(Reached) { take.call("x", template: template) }.message }
      ["a/{tenant}/%{tenant}/main", "a/%{tenant}/%{tenant}/main", "a/b{tenant}/{tenant}", "a/main"].each do |template|
        assert_match(/only once/, assert_raises(ArgumentError, template) { take.call("x", template: template) }.message)
      end
    end
    [".", "..", "a/b"].each { |name| assert_match(/\Ainvalid LiteBucket tenant "/, assert_raises(ArgumentError) { LiteBucket.shred_tenant!(name) }.message) }
    # The gem asks `sprintf` to fill in the name, and that knows more forms.
    opens = { "tenanted_database_uri" => ->(name) { LiteBucket.tenanted_database_uri(name) }, "tenanted_database_uri_from_env" => ->(name) { LiteBucket.tenanted_database_uri_from_env(name) } }
    ["{tenant}", "%%", "%<org>s", "%{org}", "%<org>05d", "a%%{tenant}"].each do |company|
      template = "orgs/#{company}/%{tenant}/main"
      goes_on(opens, [template])
      assert_equal 1, format(template, tenant: "\x01", org: 7).count("\x01"), template
    end
    ["%{tenant}", "%<tenant>s", "%-5<tenant>s", "%<tenant>-5s", "%<tenant>.4s", "%<tenant>.0s", "%<tenant>p", "%<tenant>c", "% <tenant>s", "%<tenant>d", "%<tenant>x"].each do |company|
      refused(opens, ["orgs/#{company}/%{tenant}/main"], /must come only once/)
    end
    refused(opens, ["orgs/%<org>05d/%{tenant}/%{tenant}", "%<org>x/%<tenant>s/%{tenant}"], /must come only once/)
    # It's the same text as up to v0.8.1, also with a space or a slash too many.
    [" a/%{tenant}", "a/%{tenant} ", "/a/%{tenant}/", "a//%{tenant}", "./a/%{tenant}"].each do |template|
      with_env({}) do
        assert_equal template, LiteBucket.tenanted_database_uri(template)[/\Afile:([^?]*)/, 1]
        assert_equal template.strip, LiteBucket.tenanted_database_uri_from_env(template)[/\Afile:([^?]*)/, 1]
      end
    end
  ensure
    before.each { |name, method| LiteBucket.define_singleton_method(name, method) }
  end

  # No key can be that long, so it's refused, and nothing fills it in before.
  def test_a_placeholder_with_a_large_width
    filled = []
    LiteBucket.define_singleton_method(:format) { |*given| Kernel.format(*given).tap { |text| filled << text.size } }
    large = ["%<x>9000s", "%<x>.9000f", "%<x>09000d", "%9000<x>s", "%-9000<x>s", "%<x>- 9000s", "%9000{x}", "%<tenant>9000s", "%<tenant>.9000f", "%09000<tenant>d", "%<x>1025s", "%<a>%%9000{x}"]
    [LiteBucket.method(:database_uri), LiteBucket.method(:tenanted_database_uri), LiteBucket.method(:tenanted_database_uri_from_env)].product(large, ["", "/%{tenant}"]).each do |take, name, more|
      next if take.name != :database_uri && !(name + more).include?("%{tenant}")

      assert_match(/S3 takes no key with more than 1,024 bytes|must not contain %/, with_env({}) { assert_raises(ArgumentError, name) { take.call("tenants/#{name}#{more}/main") } }.message)
    end
    ["%9000s", "%1$9000s", "%9000d", "%*s", "%*9000s"].each { |name| assert_match(/must not contain %/, assert_raises(ArgumentError) { LiteBucket.database_uri("tenants/#{name}/main") }.message) }
    # The same without the check in front.
    [*large, "%9000s", "%1$9000s", "%*<x>9000s"].each { |name| LiteBucket.send(:customers_in, "#{name}/%{tenant}") }
    ["x" * 1016 + "%{tenant}", "%{tenant}" + "\u00e4" * 508, "%{tenant}\xFF" + "x" * 1016, "{tenant}" + "x" * 1017].each do |template|
      assert_match(/S3 takes no key/, assert_raises(ArgumentError) { LiteBucket.database_uri(template) }.message)
    end
    assert_operator filled.max, :<, 100
    filled.clear
    # Where a customer is looked up or deleted, only the name is put in.
    [*large, "%<tenant>s", "%s"].each { |name| assert_equal "#{name}/acme", LiteBucket.send(:render_tenant_prefix, "#{name}/{tenant}", "acme") }
    assert_empty filled
  ensure
    LiteBucket.singleton_class.send(:remove_method, :format)
  end

  def test_a_width_that_has_always_worked
    ["%<id>05d/%{tenant}", "%<id>1024d/%{tenant}", "x2025/%{tenant}", "%<a2025>s/%{tenant}", "x" * 1015 + "%{tenant}"].each do |template|
      assert_includes LiteBucket.tenanted_database_uri(template), "file:#{template}?"
    end
    ["%<tenant>5s", "%<tenant>.3s"].each do |one|
      assert_includes LiteBucket.database_uri("a/#{one}"), "file:a/#{one}?"
      assert_match(/only once/, assert_raises(ArgumentError) { LiteBucket.database_uri("a/#{one}/%{tenant}") }.message)
    end
    with_env({}) { ["a%202025", "a%202025s", "a%202025/{x}", "a%%2025/%{tenant}", "a%%2025{x}/%{tenant}"].each { |name| assert_includes LiteBucket.database_uri_from_env(name), "file:#{name}?" } }
  end

  # The count has to be the one of the real `format`, whatever stands in a placeholder.
  def test_the_count_is_the_one_of_format
    pieces = ["0", "5", "12", "<tenant>", ".", "-", " ", "*", "1$", "s", "d", "{tenant}"]
    count = 0
    (1..4).flat_map { |size| pieces.repeated_permutation(size).to_a }.each do |inside|
      template = "%#{inside.join}/%{tenant}"
      real = 0
      begin
        format(template, Hash.new { |_, name| name == :tenant ? (real += 1).to_s : "1" })
      rescue ArgumentError, TypeError
        next
      end
      count += 1
      assert_equal real, LiteBucket.send(:customers_in, template), template
    end
    assert_operator count, :>, 500
  end

  def test_a_name_with_a_space_at_its_end_that_is_deleted
    [[1, "a/b ", true], [0, "a/b", true], [0, "a/b ", false]].each do |deleted, name, fine|
      library = shreds(ok: true, deleted_objects: deleted)
      LiteBucket.define_singleton_method(:bind_native) { |*, **| library }
      next assert_equal(deleted, LiteBucket.shred_prefix!(name)) if fine

      assert_match(/\Anothing was deleted/, assert_raises(ArgumentError) { LiteBucket.shred_prefix!(name) }.message)
    end
  end

  # `database_uri("")` would open `default`.
  def test_an_empty_variable_is_no_name
    ["", " "].each do |empty|
      refused(EXACT.slice("branch", "shred_prefix!").merge(OPENS), [empty], /it's empty/, OURS.to_h { |name| [name, empty] })
    end
  end

  def test_the_middlewares_names_from_a_variable_or_without_one
    middleware = ->(**more) { with_env("LITEBUCKET_PREFIX" => "/a/b\n") { LiteBucket::WriteForwardingMiddleware.new(nil, **more) } }
    assert_equal "a/b\n", middleware.(prefix: "/a/b\n").instance_variable_get(:@prefix)
    assert_raises(ArgumentError) { middleware.(prefix: "/a/c\n") }
    [nil, ""].each { |none| assert_equal [none], [middleware.(prefix_template: none).instance_variable_get(:@prefix_template)] }
  end

  def test_a_name_of_the_middleware_that_was_cut
    ["a\xFF/b", "/a\xFF/"].each { |name| assert_match(/it isn't valid text/, assert_raises(ArgumentError) { LiteBucket.librarys_name(name) }.message) }
  end

  def test_the_middleware
    asked = []
    LiteBucket.define_singleton_method(:bind_native) { |*, **| ->(*args) { asked << args.first and 0 } }
    app = ->(_) { [200, {}, []] }
    ask = ->(**more) { asked.clear; [LiteBucket::WriteForwardingMiddleware.new(app, **more).call({ "REQUEST_METHOD" => "POST", "PATH_INFO" => "/", "rack.input" => StringIO.new }).first, asked.uniq] }
    # Nothing is opened with this name, only the owner is looked up. The app may have built its address by hand, with a slash too many.
    { "a/b" => ["a/b"], "a/b/" => ["a/b"], "/a//b" => ["a/b"], "./a/b" => ["a/b"], "" => [nil], nil => [nil] }.each do |given, meant|
      with_env({}) { assert_equal [200, meant], ask.(prefix: given), given.inspect }
    end
    ["tenants/%{tenant}/main", "/tenants//%{tenant}/main/"].each do |template|
      with_env({}) { assert_equal [200, ["tenants/Acme/main"]], ask.(prefix_template: template, tenant_resolver: ->(_) { "Acme" }) }
    end
    # One that is refused stops at the start.
    ["a/../b", "a\nb", "a\\b"].each do |name|
      assert_raises(ArgumentError, name) { LiteBucket::WriteForwardingMiddleware.new(app, prefix: name) }
      assert_raises(ArgumentError, name) { LiteBucket::WriteForwardingMiddleware.new(app, prefix_template: "#{name}/%{tenant}") }
    end
  end

  # If only the answer is missing, the other server may have done it. Half an answer went to the client as a whole one.
  def test_a_write_is_done_once
    LiteBucket.define_singleton_method(:bind_native) { |*, **| ->(*) { 0 } }
    heard = Queue.new
    other = TCPServer.new("127.0.0.1", 0)
    answer = ->(status, length, body, more = "") { "HTTP/1.1 #{status} X\r\n#{more}Content-Length: #{length}\r\nConnection: close\r\n\r\n".b + body }
    answers = {
      "/half" => answer.(201, 100, "half"),
      "/packed" => answer.(201, 22, Zlib.gzip("ok"), "Content-Encoding: gzip\r\n"),
      "/plain" => answer.(201, 2, "ok"),
      "/its-own" => answer.(503, 6, "theirs")
    }
    serving = Thread.new do
      loop do
        Thread.new(other.accept) do |client|
          head = +""
          head << client.readpartial(4096) until head.include?("\r\n\r\n")
          path = head[/\APOST (\S+)/, 1]
          heard << path
          path = "/plain" if path == "/packed" && head.match?(/^accept-encoding: identity\r$/i) # as `Rack::Deflater` does it
          path == "/slow" ? sleep : client.write(answers[path].to_s)
          client.close
        end
      end
    end
    there = other.addr[1]
    gone = TCPServer.new("127.0.0.1", 0).then { |server| server.addr[1].tap { server.close } }
    said = with_env("LITEBUCKET_ALLOWED_PEERS" => "127.0.0.1") do
      { "/slow" => there, "/cut" => there, "/half" => there, "/packed" => there, "/its-own" => there, "/nobody-listens" => gone }.map do |path, port|
        here = 0
        app = LiteBucket::WriteForwardingMiddleware.new(->(_) { here += 1 and [200, {}, ["here"]] }, forward_secret: "s", read_timeout: 0.5, owner_resolver: -> { "http://127.0.0.1:#{port}" })
        status, _, body = app.call({ "REQUEST_METHOD" => "POST", "PATH_INFO" => path, "rack.input" => StringIO.new("row") })
        [path, heard.size.times.map { heard.pop }.size, here, status, body.join[0, 44]]
      end
    end
    nobody_knows = "The server that writes gave no answer. This "
    assert_equal [["/slow", 1, 0, 504, nobody_knows], ["/cut", 1, 0, 502, nobody_knows], ["/half", 1, 0, 502, nobody_knows],
                  ["/packed", 1, 0, 201, "ok"], ["/its-own", 1, 0, 503, "theirs"], ["/nobody-listens", 0, 1, 200, "here"]], said
  ensure
    serving&.kill
    other&.close
  end

  # The row is saved before the other servers are told. An error there would be a 500 for a write that is saved.
  def test_a_write_is_no_error_because_of_a_variable_for_something_else
    LiteBucket.define_singleton_method(:bind_native) { |*, **| ->(*) { 5 } }
    ["uploads/", "/", " uploads", "a//b"].each do |value|
      with_env("S3_PREFIX" => value, "LITEBUCKET_ADVERTISE_ADDR" => "http://10.0.1.10:3000", "LITEBUCKET_FORWARD_SECRET" => "s") do
        saved = 0
        middleware = LiteBucket::WriteForwardingMiddleware.new(->(_) { saved += 1 and [201, {}, []] }, owner_resolver: ->(_) {})
        assert_equal [201, 1], [middleware.call({ "REQUEST_METHOD" => "POST", "PATH_INFO" => "/", "rack.input" => StringIO.new }).first, saved], value
      end
    end
  end

  # As if this gem had been loaded before Rails: there is no Railtie.
  def test_it_says_so_once_if_our_check_is_off
    said = %w[0.8.0 0.9.0 0.10.0 none].to_h do |version|
      tenanted = version == "none" ? "" : "module ActiveRecord; module Tenanted; VERSION = #{version.inspect}; end; end"
      code = <<~RUBY
        require "litebucket"
        #{tenanted}
        LiteBucket.database_uri("x/main")
        $stderr.puts "NOW"
        2.times { LiteBucket.tenanted_database_uri }
      RUBY
      _, err, status = Open3.capture3(RbConfig.ruby, "-I", File.expand_path("../lib", __dir__), "-e", code)
      assert status.success?, err
      [version, err.lines(chomp: true).drop_while { |line| line != "NOW" }.drop(1)]
    end
    assert_equal 1, said["0.8.0"].size, said.inspect
    assert_includes said["0.8.0"].first, "LiteBucket: its check of tenant names is off, because litebucket was loaded before Rails."
    assert_equal [[], [], []], said.values_at("0.9.0", "0.10.0", "none")
  end

  def test_with_a_railtie_nothing_is_said
    code = 'require "litebucket"; module LiteBucket; Railtie = Class.new; end; module ActiveRecord; module Tenanted; VERSION = "0.8.0"; end; end; LiteBucket.tenanted_database_uri'
    _, err, = Open3.capture3(RbConfig.ruby, "-I", File.expand_path("../lib", __dir__), "-e", code)
    refute_includes err, "check of tenant names"
  end
end
