# frozen_string_literal: true

# `shred_tenant!`, `tenant_exists?` and the middleware that forwards writes mean the customer whose database
# `tenanted_database_uri` opens, and nobody else. Most tests open the databases by that address first. Needs `node`, for the in-memory S3 server.

require "minitest/autorun"
require "net/http"
require "securerandom"
require "stringio"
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
  "AWS_ACCESS_KEY_ID" => "testkey", "AWS_SECRET_ACCESS_KEY" => "testsecret"
)
LiteBucket.register!(EXT_PATH, required: true)

class TenantsTest < Minitest::Test
  FLAGS = SQLite3::Constants::Open::READWRITE | SQLite3::Constants::Open::CREATE | SQLite3::Constants::Open::URI
  DEFAULT = "tenants/%{tenant}/main"

  def setup
    ENV["LITEBUCKET_BUCKET"] = "rb-tenants-#{SecureRandom.hex(4)}"
  end

  def test_two_customers_whose_names_differ_only_in_capitals
    %w[Acme acme].each { |name| create(name) }
    assert_equal [true, true, false], %w[Acme acme ACME].map { |name| LiteBucket.tenant_exists?(name) }

    assert_operator LiteBucket.shred_tenant!("Acme"), :>, 0
    assert_empty files("tenants/Acme/")
    assert_equal [false, true], %w[Acme acme].map { |name| LiteBucket.tenant_exists?(name) }
    assert_equal "acme", owner("acme")
  end

  def test_a_name_that_nobody_has_is_an_error_and_deletes_nothing
    create("Acme")
    before = files("")
    error = assert_raises(LiteBucket::TenantNotFoundError) { LiteBucket.shred_tenant!("acme") }
    assert_equal 'nothing of the customer "acme" is in the bucket under tenants/acme/main, and nothing was deleted. It was deleted ' \
                 "already, or never there: the name counts exactly, capitals too. tenants/Acme/main is there, but it may be another " \
                 "customer's, so it wasn't touched.", error.message
    refute LiteBucket.tenant_exists?("acme")

    error = assert_raises(LiteBucket::TenantNotFoundError) { LiteBucket.shred_tenant!("somebody") }
    assert error.message.end_with?("It was deleted already, or never there: the name counts exactly, capitals too."), error.message
    assert_equal before, files("")
    assert_equal "Acme", owner("Acme")
  end

  # All of them can be opened. `activerecord-tenanted` 0.9 allows the first ones, and older versions almost everything.
  def test_every_name_that_can_be_opened_can_be_deleted_and_no_other_one_is_touched
    names = ["shop.example.com", "a~b", "_x", "-x", "x" * 100, "a..b", "anna@example.com", "a+b", "Müller", "o'neil", "two words", " acme", "acme ", "acme"]
    names.each { |name| create(name) }
    names.each_with_index do |name, n|
      assert LiteBucket.tenant_exists?(name), name
      assert_operator LiteBucket.shred_tenant!(name), :>, 0, name
      assert_equal names[(n + 1)..], names.select { |other| LiteBucket.tenant_exists?(other) }, "after #{name.inspect}"
    end
    assert_empty files("")
  end

  def test_the_neighbours_stay
    others = %w[acme-2 acme.2 acm Acme]
    ["acme", *others].each { |name| create(name) }
    below = %w[tenants/acme/other tenants/acme/main-2 tenants/acme].each { |prefix| create("it", prefix) }

    LiteBucket.shred_tenant!("acme")
    assert_empty files("tenants/acme/main/")
    others.each { |name| assert_equal name, owner(name) }
    below.each { |prefix| assert_equal "it", owner("it", prefix), prefix }
  end

  def test_what_cannot_be_a_name_is_refused
    create("acme")
    before = files("")
    [nil, "", " ", ".", "..", "../acme", "acme/", "/acme", "acme/main", "x\\y", "a%63me", "acme?", "acme#", "a&b", "a;b", "acme\n", "a\0b"].each do |name|
      assert_raises(ArgumentError, name.inspect) { LiteBucket.shred_tenant!(name) }
      assert_raises(ArgumentError, name.inspect) { LiteBucket.tenant_exists?(name) }
    end
    assert_equal before, files("")
  end

  def test_the_error_looks_for_other_capitals_but_not_for_the_name_itself
    create("ACME")
    asked, look = [], LiteBucket.method(:prefix_exists?)
    LiteBucket.define_singleton_method(:prefix_exists?) { |prefix| asked.push(prefix) && look.call(prefix) }
    error = assert_raises(LiteBucket::TenantNotFoundError) { LiteBucket.shred_tenant!("acme") }
    assert_includes error.message, "tenants/ACME/main is there, but"
    assert_equal %w[tenants/Acme/main tenants/ACME/main], asked
  ensure
    LiteBucket.define_singleton_method(:prefix_exists?, look)
  end

  # The name is put in once, whatever is in it.
  def test_a_name_that_looks_like_the_placeholder
    ["a{tenant}", "a"].each { |name| create(name) }
    LiteBucket.shred_tenant!("a{tenant}")
    assert_equal [false, true], ["a{tenant}", "a"].map { |name| LiteBucket.tenant_exists?(name) }
    assert_equal %w[tenants/a/main], files("").map { |key| key.split("/").first(3).join("/") }.uniq
  end

  # `litebucket replicate` has the file Acme.sqlite3 there. Whoever deletes customers like that has to see where it is.
  def test_the_error_names_the_backup_that_replicate_has_made
    template = "litebucket/tenants/%{tenant}"
    create("acme", template)
    error = assert_raises(LiteBucket::TenantNotFoundError) { LiteBucket.shred_tenant!("Acme", template: template) }
    assert_includes error.message, "litebucket/tenants/acme is there, but it may be another customer's, so it wasn't touched. " \
                                   "(`litebucket replicate` writes names in small letters.)"
    assert_equal "acme", owner("acme", template)
  end

  # `shred` deletes manifest.json first, and then the commits, the oldest one first.
  def test_the_next_run_deletes_the_rest_of_one_that_broke_off
    many = create("Acme", rows: 40).size
    assert_operator many, :>, 20
    [1, 2, many / 2, many - 2].each do |gone|
      create("Acme", rows: 40) if files("tenants/Acme/").empty?
      files("tenants/Acme/").partition { |key| key.end_with?("/manifest.json") }.flatten.first(gone).each { |key| delete(key) }
      assert_operator LiteBucket.shred_tenant!("Acme"), :>, 0, "#{gone} of #{many} were gone"
      assert_empty files("tenants/Acme/")
    end
  end

  def test_the_next_run_also_ends_well_if_only_the_last_file_is_left
    keys = create("Acme", rows: 40)
    assert_equal %w[ltx manifest.json snapshots write_lock.json], keys.map { |key| key.split("/")[3] }.uniq.sort
    keys.group_by { |key| key.split("/")[3] }.each_value do |(last, *)|
      create("Acme", rows: 40) if files("tenants/Acme/").empty?
      last = files("tenants/Acme/").reverse.find { |key| key.split("/")[3] == last.split("/")[3] }
      (files("tenants/Acme/") - [last]).each { |key| delete(key) }
      assert_equal 1, LiteBucket.shred_tenant!("Acme"), last
      assert_empty files("tenants/Acme/")
    end
    # After that, nothing tells it from a customer that never existed.
    assert_raises(LiteBucket::TenantNotFoundError) { LiteBucket.shred_tenant!("Acme") }
  end

  # The job from the README, with the gem that Solid Queue brings along in CI.
  def test_a_repeated_job_ends_and_logs_what_it_did_not_find
    require "active_job"
    require "logger"
    Object.const_set(:ApplicationJob, Class.new(ActiveJob::Base))
    log = StringIO.new
    ActiveJob::Base.logger = Logger.new(log)
    ActiveJob::Base.queue_adapter = :inline
    readme = File.read(File.expand_path("../README.md", __dir__))
    Object.class_eval(readme[/^class DeleteCustomerJob.*?^end$/m])

    create("Acme")
    create("acme")
    DeleteCustomerJob.perform_later("Acme")
    refute_includes log.string, "nothing of the customer"
    refute LiteBucket.tenant_exists?("Acme")
    DeleteCustomerJob.perform_later("Acme")
    # Active Job writes a line of its own that has the message in brackets.
    assert_match(/ERROR -- : nothing of the customer "Acme" is in the bucket under tenants\/Acme\/main/, log.string)
    assert_equal "acme", owner("acme")
  end

  def test_other_templates
    template = "app/%{tenant}/db"
    %w[Acme acme].each { |name| create(name, template) }
    assert_raises(LiteBucket::TenantNotFoundError) { LiteBucket.shred_tenant!("Acme") }
    LiteBucket.shred_tenant!("Acme", template: template)
    assert_equal [false, true], %w[Acme acme].map { |name| LiteBucket.tenant_exists?(name, template: "app/{tenant}/db") }
  end

  # `WriteForwardingMiddleware`: a server that gets a write from another one uploads the customer's commit before it answers.
  def test_a_forwarded_write_is_uploaded_before_the_answer
    names = ["Acme", "acme", "shop.example.com"]
    names.each { |name| create(name) }
    uri = LiteBucket.tenanted_database_uri(per_tenant_key: false, flush_ms: 0) # nothing is uploaded by itself
    open = names.to_h { |name| [name, SQLite3::Database.new(format(uri, tenant: name), flags: FLAGS)] }
    commits = -> { names.to_h { |name| [name, files("tenants/#{name}/main/").grep(%r{/ltx/})] } }
    app = lambda do |env|
      before = commits.call
      open.fetch(env["tenant"]).execute("INSERT INTO who VALUES ('new')")
      assert_equal before, commits.call, "it was uploaded by itself"
      [200, {}, []]
    end
    middleware = LiteBucket::WriteForwardingMiddleware.new(app, tenant_resolver: ->(env) { env["tenant"] }, forward_secret: "secret")
    forwarded = middleware.send(:forward_loop_token)
    names.each do |name|
      before = commits.call
      middleware.call("REQUEST_METHOD" => "POST", "PATH_INFO" => "/", "tenant" => name, "HTTP_X_LITEBUCKET_FORWARDED" => forwarded)
      after = commits.call
      assert_equal [name], names.reject { |other| before[other] == after[other] }
    end
  ensure
    open&.each_value(&:close)
  end

  def test_a_write_goes_to_the_server_that_writes_this_customers_database
    asked = []
    replaced = %i[write_owner_addr effective_txid].to_h { |name| [name, LiteBucket.method(name)] }
    LiteBucket.define_singleton_method(:write_owner_addr) { |prefix = nil| asked << prefix && nil }
    LiteBucket.define_singleton_method(:effective_txid) { |_ = nil| 42 }
    middleware = LiteBucket::WriteForwardingMiddleware.new(
      ->(_) { [200, {}, []] }, prefix: "central", tenant_resolver: ->(env) { env["tenant"] }, forward_secret: "secret", ryw_cookie: true
    )
    cookies = ["Acme", "acme", "shop.example.com", "Müller", nil, ""].map do |name|
      _, headers, = middleware.call("REQUEST_METHOD" => "POST", "PATH_INFO" => "/", "tenant" => name)
      headers["set-cookie"]&.[](/@([^;]+)/, 1)
    end
    databases = ["tenants/Acme/main", "tenants/acme/main", "tenants/shop.example.com/main", "tenants/Müller/main", "central", "central"]
    assert_equal databases, asked
    # A cookie can't have every name. Then there is none, and the next page may show the write half a second later.
    assert_equal databases.map { |name| name if name.ascii_only? }, cookies
  ensure
    replaced&.each { |name, original| LiteBucket.define_singleton_method(name, original) }
  end

  private

  # What `activerecord-tenanted` does with the address in config/database.yml.
  def connect(tenant, template)
    uri = if template.include?("%{tenant}")
      format(LiteBucket.tenanted_database_uri(template, per_tenant_key: false, sync: :strict), tenant: tenant)
    else
      LiteBucket.database_uri(template, sync: :strict)
    end
    uri += "&async_compact=0" # so that nothing changes in the bucket after the last commit
    db = SQLite3::Database.new(uri, flags: FLAGS)
    yield db
  ensure
    db&.close
  end

  # With many rows, each in a commit of its own, there are a snapshot and a manifest, too. Returns the files.
  def create(tenant, template = DEFAULT, rows: 1)
    connect(tenant, template) do |db|
      db.execute("CREATE TABLE who (owner TEXT)")
      rows.times { db.execute("INSERT INTO who VALUES (?)", [tenant]) }
    end
    files(template.sub("%{tenant}", tenant))
  end

  def owner(tenant, template = DEFAULT) = connect(tenant, template) { |db| db.get_first_value("SELECT owner FROM who") }

  def files(prefix)
    query = URI.encode_www_form("list-type" => 2, "prefix" => prefix)
    Net::HTTP.get(URI("#{ENDPOINT}/#{ENV.fetch("LITEBUCKET_BUCKET")}?#{query}")).force_encoding("UTF-8").scan(%r{<Key>(.*?)</Key>}).flatten.sort
  end

  def delete(key)
    uri = URI("#{ENDPOINT}/#{ENV.fetch("LITEBUCKET_BUCKET")}/#{key}")
    Net::HTTP.start(uri.host, uri.port) { |http| http.delete(uri.path) }
  end
end
