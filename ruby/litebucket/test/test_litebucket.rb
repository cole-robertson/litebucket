require "minitest/autorun"
require "tmpdir"
require "fileutils"
require_relative "../lib/litebucket"

class LiteBucketTest < Minitest::Test
  def test_database_uri_defaults_and_options
    uri = LiteBucket.database_uri("app/primary")
    assert_equal(
      "file:app/primary?vfs=litebucket&sync=batched&flush_ms=100&write_lease=1&refresh_ms=500&disk_cache_mb=128&compact_every=16&retain_txids=32",
      uri
    )

    strict_uri = LiteBucket.database_uri(
      "app/strict",
      sync: :strict,
      disk_cache_mb: 64,
      readahead: 32,
      prefetch_mb: 16,
      pin_txid: 7
    )
    assert_includes strict_uri, "vfs=litebucket"
    assert_includes strict_uri, "sync=strict"
    assert_includes strict_uri, "disk_cache_mb=64"
    assert_includes strict_uri, "readahead=32"
    assert_includes strict_uri, "prefetch_mb=16"
    assert_includes strict_uri, "pin_txid=7"
    refute_includes strict_uri, "flush_ms="
    refute_includes strict_uri, "write_lease="
    refute_includes strict_uri, "refresh_ms="
  end

  def test_overlay_uri_from_env_preserves_pin_without_credentials
    prev = ENV["DATABASE_URL"]
    ENV["DATABASE_URL"] = "litebucket://local?overlay=/tmp/preview.lbo"
    assert_equal "file:local?vfs=litebucket&overlay=/tmp/preview.lbo", LiteBucket.database_uri_from_env
    app = LiteBucket::WriteForwardingMiddleware.new(->(_) { :local }, owner_resolver: ->(_) { flunk })
    assert_equal :local, app.call("REQUEST_METHOD" => "POST")
    assert_equal "file:prod/main?vfs=litebucket&overlay=/tmp/p.lbo&txid=9&overlay_create=1",
                 LiteBucket.database_uri("prod/main", overlay: "/tmp/p.lbo", txid: 9, overlay_create: true)
    ENV["DATABASE_URL"] = "litebucket://prod?overlay=relative"
    assert_raises(ArgumentError) { LiteBucket.database_uri_from_env }
  ensure
    ENV["DATABASE_URL"] = prev
  end

  def test_overlay_session_and_speculative_runner
    skip "native liblitebucket not built" unless LiteBucket.resolve_extension_path

    Dir.mktmpdir("lbo-rb") do |dir|
      path = File.join(dir, "app.sqlite3")
      SQLite3::Database.new(path) { |db| db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)") }
      session = LiteBucket::OverlaySession.create(File.join(dir, "a.lbo"), path)
      session.checkpoint("empty")
      session.open { |db| db.execute("INSERT INTO t VALUES (10)") }
      assert_equal "t", session.diff.dig("logical", "row_diffs", 0, "table")
      child = session.fork(File.join(dir, "b.lbo"))
      session.rewind("empty")
      session.open { |db| assert_equal [], db.execute("SELECT * FROM t") }
      child.open { |db| assert_equal [[10]], db.execute("SELECT * FROM t") }
      LiteBucket::SpeculativeRunner.new(session).run(RbConfig.ruby, "-e", <<~'SCRIPT', session.url)
        abort unless ENV.fetch("LITEBUCKET_SPECULATIVE") == "1" && ENV.fetch("DATABASE_URL") == ARGV[0]
      SCRIPT
      SQLite3::Database.new(path) { |db| assert_equal [], db.execute("SELECT * FROM t") }
    end
  end

  def test_native_platform_dir_and_lib_filename
    assert_equal "x86_64-linux", LiteBucket.native_platform_dir(host_cpu: "x86_64", host_os: "linux-gnu")
    assert_equal "aarch64-linux", LiteBucket.native_platform_dir(host_cpu: "aarch64", host_os: "linux-gnu")
    assert_equal "arm64-darwin", LiteBucket.native_platform_dir(host_cpu: "arm64", host_os: "darwin23")
    assert_equal "arm64-darwin", LiteBucket.native_platform_dir(host_cpu: "aarch64", host_os: "darwin23")
    assert_equal "liblitebucket.so", LiteBucket.native_lib_filename(host_os: "linux-gnu")
    assert_equal "liblitebucket.dylib", LiteBucket.native_lib_filename(host_os: "darwin23")
  end

  def test_bundled_extension_path_finds_native_library
    Dir.mktmpdir do |dir|
      plat = LiteBucket.native_platform_dir
      lib  = LiteBucket.native_lib_filename
      target = File.join(dir, plat, lib)
      FileUtils.mkdir_p(File.dirname(target))
      File.write(target, "stub")

      assert_equal target, LiteBucket.bundled_extension_path(root: dir)
    end
  end

  def test_with_retry_recovers_from_busy_and_412_and_runs_catch_up
    attempts = 0
    pragmas = []
    fake_conn = Object.new
    fake_conn.define_singleton_method(:execute) { |sql| pragmas << sql }

    val = LiteBucket.with_retry(max_retries: 4, connection: fake_conn) do
      attempts += 1
      raise SQLite3::BusyException, "database is locked" if attempts == 1
      raise StandardError, "S3 412 Precondition Failed" if attempts == 2

      :ok
    end

    assert_equal :ok, val
    assert_equal 3, attempts
    assert_equal ["PRAGMA litebucket_catch_up;", "PRAGMA litebucket_catch_up;"], pragmas
  end

  def test_with_retry_goes_on_when_catching_up_is_held_back
    attempts = 0
    fake_conn = Object.new
    fake_conn.define_singleton_method(:execute) { |_sql| raise SQLite3::BusyException, "database is locked" }

    val = LiteBucket.with_retry(max_retries: 4, connection: fake_conn) do
      attempts += 1
      raise SQLite3::BusyException, "database is locked" if attempts < 3

      :ok
    end

    assert_equal [:ok, 3], [val, attempts]

    broken = Object.new
    broken.define_singleton_method(:execute) { |_sql| raise SQLite3::IOException, "disk I/O error" }
    assert_raises(SQLite3::IOException) do
      LiteBucket.with_retry(connection: broken) { raise SQLite3::BusyException, "database is locked" }
    end
  end

  def test_with_retry_does_not_retry_non_retryable_errors
    attempts = 0
    assert_raises(ArgumentError) do
      LiteBucket.with_retry(max_retries: 5) do
        attempts += 1
        raise ArgumentError, "bad argument"
      end
    end
    assert_equal 1, attempts
  end

  def test_with_durable_commit_flushes_connection
    executed = []
    fake_conn = Object.new
    fake_conn.define_singleton_method(:execute) { |sql| executed << sql }

    result = LiteBucket.with_durable_commit(fake_conn) do |c|
      c.execute("INSERT INTO orders VALUES (1)")
      :done
    end

    assert_equal :done, result
    assert_equal ["INSERT INTO orders VALUES (1)", "PRAGMA litebucket_flush;"], executed
  end

  def test_write_forwarding_middleware_proxies_writes_and_keeps_reads_local
    require "socket"
    require "stringio"

    saved_dev = ENV["LITEBUCKET_DEV_DEFAULTS"]
    ENV["LITEBUCKET_DEV_DEFAULTS"] = "1"
    begin
      # Spin up a tiny mock primary HTTP server on loopback
      server = TCPServer.new("127.0.0.1", 0)
      port = server.addr[1]
      received = {}
      t = Thread.new do
        sock = server.accept
        req_line = sock.gets
        headers = {}
        while (line = sock.gets) && line != "\r\n"
          k, v = line.split(":", 2)
          headers[k.downcase] = v.strip if k && v
        end
        len = headers["content-length"].to_i
        body = len > 0 ? sock.read(len) : ""
        received[:req_line] = req_line.strip
        received[:forwarded] = headers["x-litebucket-forwarded"]
        received[:body] = body
        resp_body = '{"handled_by":"primary"}'
        sock.write("HTTP/1.1 201 Created\r\nContent-Type: application/json\r\nContent-Length: #{resp_body.bytesize}\r\nConnection: close\r\n\r\n#{resp_body}")
        sock.close
      end

      local_calls = 0
      inner_app = lambda do |_env|
        local_calls += 1
        [200, { "content-type" => "text/plain" }, ["local-ok"]]
      end

      owner = "http://127.0.0.1:#{port}"
      mw = LiteBucket::WriteForwardingMiddleware.new(inner_app, owner_resolver: -> { owner })

      # 1. GET stays local (never forwarded)
      status, _hdrs, body = mw.call("REQUEST_METHOD" => "GET", "PATH_INFO" => "/posts")
      assert_equal 200, status
      assert_equal ["local-ok"], body
      assert_equal 1, local_calls

      # 2. Already-forwarded POST stays local (loop protection)
      status, _hdrs, body = mw.call(
        "REQUEST_METHOD" => "POST",
        "PATH_INFO" => "/posts",
        "HTTP_X_LITEBUCKET_FORWARDED" => "1"
      )
      assert_equal 200, status
      assert_equal 2, local_calls

      # 3. Fresh POST forwards to primary over LAN!
      status, hdrs, body = mw.call(
        "REQUEST_METHOD" => "POST",
        "PATH_INFO" => "/posts",
        "QUERY_STRING" => "a=1",
        "CONTENT_TYPE" => "application/json",
        "rack.input" => StringIO.new('{"title":"hello"}')
      )
      t.join(5)
      server.close

      assert_equal 201, status
      assert_equal "1", hdrs["x-litebucket-forwarded"]
      assert_nil hdrs["x-litebucket-forwarded-to"]
      assert_nil hdrs["x-litebucket-txid"]
      assert_equal ['{"handled_by":"primary"}'], body
      assert_equal "POST /posts?a=1 HTTP/1.1", received[:req_line]
      assert_equal "1", received[:forwarded]
      assert_equal '{"title":"hello"}', received[:body]
      assert_equal 2, local_calls
    ensure
      saved_dev.nil? ? ENV.delete("LITEBUCKET_DEV_DEFAULTS") : ENV["LITEBUCKET_DEV_DEFAULTS"] = saved_dev
    end
  end

  def test_write_forwarding_security_hmac_ssrf_and_body_limit
    saved_dev = ENV["LITEBUCKET_DEV_DEFAULTS"]
    local_calls = 0
    inner_app = lambda do |_env|
      local_calls += 1
      [200, { "content-type" => "text/plain" }, ["local-ok"]]
    end

    begin
      ENV.delete("LITEBUCKET_DEV_DEFAULTS")

      # 1. SSRF metadata IP is rejected with 502!
      ssrf_mw = LiteBucket::WriteForwardingMiddleware.new(
        inner_app,
        owner_resolver: -> { "http://169.254.169.254" }
      )
      status, _h, _b = ssrf_mw.call("REQUEST_METHOD" => "POST", "PATH_INFO" => "/items")
      assert_equal 502, status
      assert_equal 0, local_calls

      # 2. Oversized request body is rejected with 413!
      ENV["LITEBUCKET_DEV_DEFAULTS"] = "1"
      limit_mw = LiteBucket::WriteForwardingMiddleware.new(
        inner_app,
        owner_resolver: -> { "http://127.0.0.1:9" },
        max_body_bytes: 16
      )
      status, _h, _b = limit_mw.call(
        "REQUEST_METHOD" => "POST",
        "PATH_INFO" => "/items",
        "rack.input" => StringIO.new("x" * 64)
      )
      assert_equal 413, status
      assert_equal 0, local_calls

      # 3. Spoofed `X-LiteBucket-Forwarded: 1` is NOT trusted when secret is configured!
      hmac_mw = LiteBucket::WriteForwardingMiddleware.new(
        inner_app,
        owner_resolver: -> { "http://169.254.169.254" },
        forward_secret: "super-secret-cluster-key"
      )
      status, _h, _b = hmac_mw.call(
        "REQUEST_METHOD" => "POST",
        "PATH_INFO" => "/items",
        "HTTP_X_LITEBUCKET_FORWARDED" => "1"
      )
      # Tried to forward (rejected by SSRF check as 502) instead of bypassing to local_calls!
      assert_equal 502, status
      assert_equal 0, local_calls

      # Valid HMAC token IS accepted as already-forwarded!
      valid_tok = hmac_mw.send(:forward_loop_token)
      status, _h, _b = hmac_mw.call(
        "REQUEST_METHOD" => "POST",
        "PATH_INFO" => "/items",
        "HTTP_X_LITEBUCKET_FORWARDED" => valid_tok
      )
      assert_equal 200, status
      assert_equal 1, local_calls

      # 4. Dead peer refusing connection falls back seamlessly to local execution (zero 502s during SIGKILL failover!)
      dead_srv = TCPServer.new("127.0.0.1", 0)
      dead_port = dead_srv.addr[1]
      dead_srv.close
      failover_mw = LiteBucket::WriteForwardingMiddleware.new(
        inner_app,
        owner_resolver: -> { "http://127.0.0.1:#{dead_port}" }
      )
      status, _h, body = failover_mw.call("REQUEST_METHOD" => "POST", "PATH_INFO" => "/items")
      assert_equal 200, status
      assert_equal ["local-ok"], body
      assert_equal 2, local_calls
    ensure
      saved_dev.nil? ? ENV.delete("LITEBUCKET_DEV_DEFAULTS") : ENV["LITEBUCKET_DEV_DEFAULTS"] = saved_dev
    end
  end

  def test_tenanted_database_uri_and_sanitize_tenant_id
    uri = LiteBucket.tenanted_database_uri(
      "tenants/%{tenant}/main",
      disk_cache_persistent: true,
      disk_cache_dir: "/storage/lv-cache",
      prefetch: :full,
      retain_hours: 168
    )
    assert_includes uri, "file:tenants/%{tenant}/main?"
    assert_includes uri, "vfs=litebucket"
    assert_includes uri, "tenant_key_id=%{tenant}"
    assert_includes uri, "disk_cache_persistent=1"
    assert_includes uri, "disk_cache_dir=/storage/lv-cache"
    assert_includes uri, "prefetch=full"
    assert_includes uri, "retain_hours=168"

    assert_equal "acme_corp-1", LiteBucket.sanitize_tenant_id("  Acme_Corp-1 ")
    assert_raises(ArgumentError) { LiteBucket.sanitize_tenant_id("../other") }
    assert_raises(ArgumentError) { LiteBucket.sanitize_tenant_id("acme/prod") }
    assert_raises(ArgumentError) { LiteBucket.tenanted_database_uri("no-placeholder") }
  end

  def test_database_uri_from_env_and_compact_every_default
    default_uri = LiteBucket.database_uri("app/primary")
    assert_includes default_uri, "compact_every=16"

    saved = %w[DATABASE_URL SECRET_KEY_BASE_DUMMY LITEBUCKET_BUCKET FILESYSTEM_BUCKET AWS_BUCKET S3_BUCKET LITEBUCKET_SYNC_MODE LITEBUCKET_COMPACT_EVERY].to_h { |k| [k, ENV[k]] }
    begin
      saved.each_key { |k| ENV.delete(k) }
      refute LiteBucket.bucket_configured?
      assert_equal "storage/production.sqlite3", LiteBucket.database_uri_from_env("app/primary")
      assert_equal "storage/tenants/%{tenant}/main.sqlite3", LiteBucket.tenanted_database_uri_from_env

      # Fail-fast: DATABASE_URL=litebucket://... without bucket creds must raise loudly!
      ENV["DATABASE_URL"] = "litebucket://rails-demo/primary?sync=strict"
      assert LiteBucket.cloud_mode?
      assert_raises(RuntimeError) { LiteBucket.database_uri_from_env }

      ENV["LITEBUCKET_BUCKET"] = "my-r2-bucket"
      assert LiteBucket.bucket_configured?
      uri = LiteBucket.database_uri_from_env
      assert_includes uri, "file:rails-demo/primary?"
      assert_includes uri, "sync=strict"
      assert_includes uri, "compact_every=16"

      t_uri = LiteBucket.tenanted_database_uri_from_env
      assert_includes t_uri, "tenant_key_id=%{tenant}"

      # Docker assets:precompile (SECRET_KEY_BASE_DUMMY=1) must always fall back cleanly!
      ENV["SECRET_KEY_BASE_DUMMY"] = "1"
      assert_equal "storage/production.sqlite3", LiteBucket.database_uri_from_env
    ensure
      saved.each { |k, v| v.nil? ? ENV.delete(k) : ENV[k] = v }
    end
  end

  def test_database_uri_from_env_respects_all_tuning_env_vars
    keys = %w[
      DATABASE_URL
      SECRET_KEY_BASE_DUMMY
      AWS_BUCKET
      LITEBUCKET_WRITE_LEASE
      LITEBUCKET_REFRESH_MS
      LITEBUCKET_FLUSH_MS
      LITEBUCKET_FLUSH_INTERVAL_MS
      LITEBUCKET_RETAIN_HOURS
      LITEBUCKET_DISK_CACHE_PERSISTENT
      LITEBUCKET_PREFETCH
      LITEBUCKET_PREFETCH_MB
    ]
    saved = keys.to_h { |k| [k, ENV[k]] }
    begin
      keys.each { |k| ENV.delete(k) }
      ENV["AWS_BUCKET"] = "my-r2-bucket"
      ENV["LITEBUCKET_WRITE_LEASE"] = "0"
      ENV["LITEBUCKET_REFRESH_MS"] = "2500"
      ENV["LITEBUCKET_FLUSH_INTERVAL_MS"] = "250"
      ENV["LITEBUCKET_RETAIN_HOURS"] = "168"
      ENV["LITEBUCKET_DISK_CACHE_PERSISTENT"] = "1"
      ENV["LITEBUCKET_PREFETCH"] = "full"

      uri = LiteBucket.database_uri_from_env("app/primary")
      assert_includes uri, "write_lease=0"
      assert_includes uri, "refresh_ms=2500"
      assert_includes uri, "flush_ms=250"
      assert_includes uri, "retain_hours=168"
      assert_includes uri, "disk_cache_persistent=1"
      assert_includes uri, "prefetch=full"

      ENV.delete("LITEBUCKET_PREFETCH")
      ENV["LITEBUCKET_PREFETCH_MB"] = "24"
      uri2 = LiteBucket.database_uri_from_env("app/primary")
      assert_includes uri2, "prefetch_mb=24"
    ensure
      saved.each { |k, v| v.nil? ? ENV.delete(k) : ENV[k] = v }
    end
  end

  # In its own process, with the real ActiveRecord: here it would stay loaded for the other tests.
  def test_with_durable_commit_takes_a_model_and_both_kinds_of_connection
    skip "ActiveRecord isn't installed" if Gem::Specification.find_all_by_name("activerecord").empty?
    Dir.mktmpdir do |dir|
      script = <<~RUBY
        require "active_record"
        require "sqlite3"
        require "litebucket"
        flushed = []
        LiteBucket.define_singleton_method(:flush!) { |conn = nil| flushed << conn }
        ActiveRecord::Base.establish_connection(adapter: "sqlite3", database: "#{dir}/ar.sqlite3")
        adapter = ActiveRecord::Base.connection
        adapter.execute("CREATE TABLE t (v)")
        plain = SQLite3::Database.new("#{dir}/plain.sqlite3")
        plain.execute("CREATE TABLE t (v)")
        LiteBucket.with_durable_commit(plain) { |c| c.execute("INSERT INTO t VALUES (1)") }
        LiteBucket.with_durable_commit(adapter) { adapter.execute("INSERT INTO t VALUES (2)") }
        LiteBucket.with_durable_commit(ActiveRecord::Base) { adapter.execute("INSERT INTO t VALUES (3)") }
        LiteBucket.with_durable_commit { adapter.execute("INSERT INTO t VALUES (4)") }
        LiteBucket.with_durable_commit(adapter) { adapter.execute("INSERT INTO t VALUES (5)"); raise ActiveRecord::Rollback }
        p flushed == [plain, adapter, adapter, adapter], plain.execute("SELECT v FROM t").flatten, adapter.select_values("SELECT v FROM t")
      RUBY
      out = IO.popen([RbConfig.ruby, "-I", File.expand_path("../lib", __dir__), "-e", script], err: [:child, :out], &:read)
      assert_equal "true\n[1]\n[2, 3, 4]\n", out
    end
  end

  def test_with_durable_commit_skips_flush_on_rollback
    flushes = 0
    fake_conn = Object.new
    fake_conn.define_singleton_method(:execute) { |sql| flushes += 1 if sql.include?("litebucket_flush") }

    fake_ar = Module.new
    fake_ar.const_set(:Rollback, Class.new(StandardError))
    fake_base = Object.new
    fake_base.define_singleton_method(:connection) { fake_conn }
    fake_base.define_singleton_method(:transaction) do |&blk|
      blk.call
    rescue fake_ar::Rollback
      nil
    end
    fake_ar.const_set(:Base, fake_base)

    Object.const_set(:ActiveRecord, fake_ar) unless defined?(ActiveRecord)
    begin
      # Rollback must NOT flush!
      LiteBucket.with_durable_commit(fake_base) { raise fake_ar::Rollback }
      assert_equal 0, flushes

      # Committed block MUST flush once!
      val = LiteBucket.with_durable_commit(fake_base) { :ok }
      assert_equal :ok, val
      assert_equal 1, flushes
    ensure
      Object.send(:remove_const, :ActiveRecord) if Object.const_get(:ActiveRecord) == fake_ar
    end
  end

  def test_tenant_exists_and_shred_tenant_validate_ids
    assert_raises(ArgumentError) { LiteBucket.tenant_exists?("../escape") }
    assert_raises(ArgumentError) { LiteBucket.shred_tenant?("../escape") } if LiteBucket.respond_to?(:shred_tenant?)
    assert_raises(ArgumentError) { LiteBucket.shred_tenant!("../escape") }
    assert_raises(ArgumentError) { LiteBucket.tenant_exists?("acme", template: "no-placeholder") }
    assert_raises(ArgumentError) { LiteBucket.shred_tenant!("acme", template: "no-placeholder") }
  end

  def test_rails8_solid_uri_helpers_and_gemspec_version
    saved = %w[DATABASE_URL SECRET_KEY_BASE_DUMMY AWS_BUCKET LITEBUCKET_PREFIX LITEBUCKET_BUCKET FILESYSTEM_BUCKET S3_BUCKET].to_h { |k| [k, ENV[k]] }
    begin
      saved.each_key { |k| ENV.delete(k) }
      assert_equal "storage/production_queue.sqlite3", LiteBucket.queue_database_uri_from_env
      assert_equal "storage/production_cable.sqlite3", LiteBucket.cable_database_uri_from_env
      assert_equal "storage/production_cache.sqlite3", LiteBucket.cache_database_uri_from_env

      ENV["AWS_BUCKET"] = "my-bucket"
      ENV["LITEBUCKET_PREFIX"] = "myapp/primary"
      assert_includes LiteBucket.queue_database_uri_from_env, "file:myapp/queue?"
      assert_includes LiteBucket.cable_database_uri_from_env, "file:myapp/cable?"
      assert_includes LiteBucket.cache_database_uri_from_env, "file:myapp/cache?"
    ensure
      saved.each { |k, v| v.nil? ? ENV.delete(k) : ENV[k] = v }
    end

    spec = Gem::Specification.load(File.expand_path("../litebucket.gemspec", __dir__))
    assert_equal LiteBucket::VERSION, spec.version.to_s
  end

  def test_metrics_endpoint_and_bearer_auth
    ep = LiteBucket::MetricsEndpoint.new(token: "top-secret-token")
    st, _h, _b = ep.call("REQUEST_METHOD" => "POST")
    assert_equal 405, st

    st, _h, _b = ep.call("REQUEST_METHOD" => "GET")
    assert_equal 401, st

    st, _h, _b = ep.call("REQUEST_METHOD" => "GET", "HTTP_AUTHORIZATION" => "Bearer wrong")
    assert_equal 401, st

    st, hdrs, _b = ep.call("REQUEST_METHOD" => "GET", "HTTP_AUTHORIZATION" => "Bearer top-secret-token")
    assert_equal 200, st
    assert_includes hdrs["content-type"], "text/plain"
  end

  # A database that stops being busy makes the page longer, also between two calls.
  def test_a_metrics_page_that_does_not_fit_is_never_answered_as_an_empty_one
    skip "native liblitebucket not built" unless LiteBucket.resolve_extension_path
    LiteBucket.register!(required: true)
    native = LiteBucket.method(:fiddle_metrics_fn)
    ask = -> { LiteBucket::MetricsEndpoint.new(token: nil).call("REQUEST_METHOD" => "GET") }
    size = 20_000
    LiteBucket.define_singleton_method(:fiddle_metrics_fn) { ->(_buf, cap) { (size += 500) < cap ? size : -(size + 1) } }
    status, _headers, body = ask.call
    assert_equal [200, size], [status, body.join.bytesize]

    [->(_buf, _cap) { -1 }, ->(_buf, cap) { -(cap + 1) }].each do |never|
      LiteBucket.define_singleton_method(:fiddle_metrics_fn) { never }
      assert_raises(RuntimeError) { ask.call }
    end
  ensure
    LiteBucket.define_singleton_method(:fiddle_metrics_fn, native) if native
  end

  def test_durable_commits_concern_hooks_after_commit
    hooked = []
    fake_model = Class.new do
      define_singleton_method(:after_commit) { |sym| hooked << sym }
      include LiteBucket::DurableCommits
    end
    assert_equal [:litebucket_flush_durable_commit], hooked
    assert fake_model.private_instance_methods.include?(:litebucket_flush_durable_commit)
  end

  def test_puma_plugin_does_not_eagerly_require_litebucket_before_rails_railtie
    src = File.read(File.expand_path("../lib/puma/plugin/litebucket.rb", __dir__))
    top_level_requires = src.lines.select { |l| l.match?(/\Arequire\s+["']litebucket["']/) }
    assert_empty top_level_requires,
                 "puma/plugin/litebucket.rb must not top-level require 'litebucket' before Rails::Railtie loads"
    assert_includes src, "on_worker_boot"
    assert_includes src, "LiteBucket.begin_shutdown_drain!"
  end

  def test_txid_ryw_cookie_is_inert_on_single_replica_and_works_horizontally
    saved_adv = ENV["LITEBUCKET_ADVERTISE_ADDR"]
    saved_sec = ENV["LITEBUCKET_FORWARD_SECRET"]
    orig_eff = LiteBucket.method(:effective_txid)
    orig_catch = LiteBucket.method(:catch_up_to_txid!)
    begin
      # 1. Single-replica mode (LITEBUCKET_ADVERTISE_ADDR unset): ZERO cookies emitted!
      ENV.delete("LITEBUCKET_ADVERTISE_ADDR")
      ENV["LITEBUCKET_FORWARD_SECRET"] = "cluster-hmac-secret"
      LiteBucket.define_singleton_method(:effective_txid) { |_p = nil| 42 }

      app = ->(_env) { [201, { "content-type" => "text/plain", "set-cookie" => "sid=abc; Path=/" }, ["ok"]] }
      mw = LiteBucket::WriteForwardingMiddleware.new(app, owner_resolver: -> { nil })
      st, hdrs, _body = mw.call("REQUEST_METHOD" => "POST", "PATH_INFO" => "/items")
      assert_equal 201, st
      assert_equal "sid=abc; Path=/", hdrs["set-cookie"], "single-replica mode must never emit _lb_txid cookie"

      # 2. Horizontal mode (LITEBUCKET_ADVERTISE_ADDR set): stamps signed _lb_txid & preserves existing Set-Cookie!
      ENV["LITEBUCKET_ADVERTISE_ADDR"] = "http://10.0.1.10:3000"
      st2, hdrs2, _b2 = mw.call("REQUEST_METHOD" => "POST", "PATH_INFO" => "/items")
      assert_equal 201, st2
      cookies = Array(hdrs2["set-cookie"])
      assert_equal 2, cookies.length
      assert_equal "sid=abc; Path=/", cookies[0]
      lb_cookie = cookies[1]
      assert_includes lb_cookie, "_lb_txid=42."
      assert_includes lb_cookie, "HttpOnly"
      assert_includes lb_cookie, "SameSite=Lax"
      cookie_pair = lb_cookie.split(";").first

      # 3. Standby behind (eff=41 < 42) catches up automatically on GET!
      catch_calls = []
      LiteBucket.define_singleton_method(:effective_txid) { |_p = nil| 41 }
      LiteBucket.define_singleton_method(:catch_up_to_txid!) do |prefix, target, max_wait_ms: 500|
        catch_calls << [prefix, target, max_wait_ms]
        target
      end
      mw.call("REQUEST_METHOD" => "GET", "PATH_INFO" => "/items", "HTTP_COOKIE" => "sid=abc; #{cookie_pair}")
      assert_equal [[nil, 42, 500]], catch_calls

      # 4. Standby already caught up (eff=42 >= 42): 0 catch_up_to_txid! calls!
      catch_calls.clear
      LiteBucket.define_singleton_method(:effective_txid) { |_p = nil| 42 }
      mw.call("REQUEST_METHOD" => "GET", "PATH_INFO" => "/items", "HTTP_COOKIE" => cookie_pair)
      assert_empty catch_calls

      # 5. Forged/tampered _lb_txid cookie MUST be rejected with 0 catch_up calls (anti-DoS)!
      LiteBucket.define_singleton_method(:effective_txid) { |_p = nil| 1 }
      mw.call("REQUEST_METHOD" => "GET", "PATH_INFO" => "/items", "HTTP_COOKIE" => "_lb_txid=999999999.deadbeefdeadbeef")
      assert_empty catch_calls
      mw.call("REQUEST_METHOD" => "GET", "PATH_INFO" => "/items", "HTTP_COOKIE" => "_lb_txid=999999999")
      assert_empty catch_calls

      assert_equal false, LiteBucket.draining?
    ensure
      saved_adv.nil? ? ENV.delete("LITEBUCKET_ADVERTISE_ADDR") : ENV["LITEBUCKET_ADVERTISE_ADDR"] = saved_adv
      saved_sec.nil? ? ENV.delete("LITEBUCKET_FORWARD_SECRET") : ENV["LITEBUCKET_FORWARD_SECRET"] = saved_sec
      LiteBucket.define_singleton_method(:effective_txid, orig_eff)
      LiteBucket.define_singleton_method(:catch_up_to_txid!, orig_catch)
    end
  end

  def test_security_ssrf_bypasses_and_allowed_peers_blocked
    app = ->(_env) { [200, { "content-type" => "text/plain" }, ["ok"]] }
    mw = LiteBucket::WriteForwardingMiddleware.new(app, owner_resolver: -> { nil })

    blocked_urls = [
      "http://169.254.169.254",
      "http://100.100.100.200",
      "http://0.0.0.0:8080",
      "http://[::]:8080",
      "http://[::ffff:169.254.169.254]",
      "http://[::ffff:100.100.100.200]",
      "http://[::ffff:0.0.0.0]",
      "http://[fe80::1]:8080",
      "http://[fd00:0ec2::254]",
      "http://[fd00:ec2:0:0:0:0:0:254]",
      "http://metadata.goog",
      "http://metadata.google.internal",
      "http://2852039166",
      "http://0xa9fea9fe",
      "http://0251.0376.0251.0376",
      "http://10.0.1.10:3000/admin",
      "http://10.0.1.10:3000/?evil=1",
      "http://user:pass@10.0.1.10:3000",
      "file:///etc/passwd"
    ]
    blocked_urls.each do |u|
      assert_raises(ArgumentError, "expected SSRF URL to be blocked: #{u}") do
        mw.send(:validate_peer_base_url, u)
      end
    end

    saved_allow = ENV["LITEBUCKET_ALLOWED_PEERS"]
    begin
      ENV["LITEBUCKET_ALLOWED_PEERS"] = "10.0.1.10:3000,peer-a.internal"
      assert_equal "10.0.1.10", mw.send(:validate_peer_base_url, "http://10.0.1.10:3000").host
      assert_equal "peer-a.internal", mw.send(:validate_peer_base_url, "https://peer-a.internal").host
      assert_raises(ArgumentError, "non-allowlisted peer must be blocked") do
        mw.send(:validate_peer_base_url, "http://10.0.1.99:3000")
      end
    ensure
      saved_allow.nil? ? ENV.delete("LITEBUCKET_ALLOWED_PEERS") : ENV["LITEBUCKET_ALLOWED_PEERS"] = saved_allow
    end
  end

  def test_security_txid_cookie_sets_secure_on_https
    saved_adv = ENV["LITEBUCKET_ADVERTISE_ADDR"]
    saved_sec = ENV["LITEBUCKET_FORWARD_SECRET"]
    orig_eff = LiteBucket.method(:effective_txid)
    begin
      ENV["LITEBUCKET_ADVERTISE_ADDR"] = "http://10.0.1.10:3000"
      ENV["LITEBUCKET_FORWARD_SECRET"] = "cluster-hmac-secret"
      LiteBucket.define_singleton_method(:effective_txid) { |_p = nil| 7 }
      app = ->(_env) { [201, { "content-type" => "text/plain" }, ["ok"]] }
      mw = LiteBucket::WriteForwardingMiddleware.new(app, owner_resolver: -> { nil })

      _st, hdrs, _b = mw.call("REQUEST_METHOD" => "POST", "PATH_INFO" => "/items", "rack.url_scheme" => "https")
      assert_includes hdrs["set-cookie"], "; Secure"

      _st2, hdrs2, _b2 = mw.call("REQUEST_METHOD" => "POST", "PATH_INFO" => "/items", "HTTP_X_FORWARDED_PROTO" => "https")
      assert_includes hdrs2["set-cookie"], "; Secure"
    ensure
      saved_adv.nil? ? ENV.delete("LITEBUCKET_ADVERTISE_ADDR") : ENV["LITEBUCKET_ADVERTISE_ADDR"] = saved_adv
      saved_sec.nil? ? ENV.delete("LITEBUCKET_FORWARD_SECRET") : ENV["LITEBUCKET_FORWARD_SECRET"] = saved_sec
      LiteBucket.define_singleton_method(:effective_txid, orig_eff)
    end
  end

  def test_litebucket_url_parsing_and_exe_present
    assert_nil LiteBucket.parse_url("sqlite://storage/dev.sqlite3")
    assert_nil LiteBucket.parse_url("litebucket://")
    assert_nil LiteBucket.parse_url("litebucket://../escape")
    assert_nil LiteBucket.parse_url("litebucket://prod//main")
    assert_nil LiteBucket.parse_url("litebucket://prod/main#frag")
    assert_nil LiteBucket.parse_url("litebucket://prod/main?sync=strict#frag")
    assert_nil LiteBucket.parse_url("litebucket://prod/main?sync=strict;evil=1")
    assert_nil LiteBucket.parse_url("litebucket://prod/main?sync=strict%20x")
    assert_nil LiteBucket.parse_url("litebucket://prod/main?sync=str ict")
    assert_equal ["prod/main", { "sync" => "strict" }],
                 LiteBucket.parse_url("litebucket://prod/main?sync=strict")
    assert_equal ["prod/main", { "sync" => "strict" }],
                 LiteBucket.parse_url("LITEBUCKET://prod/main?Sync=strict")

    exe = File.expand_path("../exe/litebucket-replicate", __dir__)
    assert File.executable?(exe), "exe/litebucket-replicate must be executable"
  end

  def test_rails_database_url_interception_prevents_adapter_not_found
    keys = %w[DATABASE_URL LITEBUCKET_BUCKET SECRET_KEY_BASE_DUMMY RAILS_ENV RACK_ENV]
    saved = keys.to_h { |k| [k, ENV[k]] }
    begin
      keys.each { |k| ENV.delete(k) }
      LiteBucket.reset_database_url_cache!

      # 1. Malformed DATABASE_URL=litebucket:// fails fast during interception
      ENV["DATABASE_URL"] = "litebucket://prod//main"
      assert_raises(ArgumentError) { LiteBucket.intercept_rails_database_url! }
      assert_nil LiteBucket.raw_database_url

      # 2. Valid DATABASE_URL=litebucket://... is cached & removed from ENV so Rails
      #    ConnectionUrlResolver never sees adapter: "litebucket" (no AdapterNotFound!)
      ENV["DATABASE_URL"] = "litebucket://myapp/prod?sync=strict"
      ENV["LITEBUCKET_BUCKET"] = "my-r2-bucket"
      intercepted = LiteBucket.intercept_rails_database_url!
      assert_equal "litebucket://myapp/prod?sync=strict", intercepted
      assert_nil ENV["DATABASE_URL"]
      assert_equal "litebucket://myapp/prod?sync=strict", LiteBucket.raw_database_url
      assert LiteBucket.cloud_mode?

      # database_uri_from_env STILL sees the intercepted URL and overrides default prefix!
      uri = LiteBucket.database_uri_from_env("app/primary")
      assert_includes uri, "file:myapp/prod?"
      assert_includes uri, "sync=strict"

      # Case A: unmodified config/database.yml (single DB) is rewritten cleanly
      unmodified = {
        "production" => { "adapter" => "sqlite3", "database" => "storage/production.sqlite3" }
      }
      patched = LiteBucket.apply_rails_database_configuration!(unmodified, env_name: "production")
      assert_equal "sqlite3", patched["production"]["adapter"]
      assert_includes patched["production"]["database"], "file:myapp/prod?"
      assert_includes patched["production"]["database"], "vfs=litebucket"

      # Case B: unmodified config/database.yml (multi-DB) rewrites primary AND Rails 8 Solid
      # SQLite entries (queue/cable/cache) while leaving non-SQLite secondary DBs untouched
      multi = {
        "production" => {
          "primary" => { "adapter" => "sqlite3", "database" => "storage/production.sqlite3", "url" => "litebucket://old" },
          "queue" => { "adapter" => "sqlite3", "database" => "storage/production_queue.sqlite3" },
          "cable" => { "adapter" => "sqlite3", "database" => "storage/production_cable.sqlite3" },
          "cache" => { "adapter" => "sqlite3", "database" => "storage/production_cache.sqlite3" },
          "analytics" => { "adapter" => "postgresql", "database" => "analytics_prod" }
        }
      }
      patched_multi = LiteBucket.apply_rails_database_configuration!(multi, env_name: "production")
      assert_includes patched_multi["production"]["primary"]["database"], "file:myapp/prod?"
      refute patched_multi["production"]["primary"].key?("url")
      assert_includes patched_multi["production"]["queue"]["database"], "file:myapp/prod/queue?"
      assert_includes patched_multi["production"]["cable"]["database"], "file:myapp/prod/cable?"
      assert_includes patched_multi["production"]["cache"]["database"], "file:myapp/prod/cache?"
      assert_equal "analytics_prod", patched_multi["production"]["analytics"]["database"]

      # Case C: already-configured database.yml keeps its custom LiteBucket URI intact
      already = {
        "production" => { "adapter" => "sqlite3", "database" => "file:custom/main?vfs=litebucket&sync=batched" }
      }
      patched_already = LiteBucket.apply_rails_database_configuration!(already, env_name: "production")
      assert_equal "file:custom/main?vfs=litebucket&sync=batched", patched_already["production"]["database"]

      # Case D: missing env entry creates adapter: sqlite3 + LiteBucket URI
      patched_empty = LiteBucket.apply_rails_database_configuration!({}, env_name: "production")
      assert_equal "sqlite3", patched_empty["production"]["adapter"]
      assert_includes patched_empty["production"]["database"], "file:myapp/prod?"
    ensure
      LiteBucket.reset_database_url_cache!
      saved.each { |k, v| v.nil? ? ENV.delete(k) : ENV[k] = v }
    end
  end

  def test_env_var_parity_empty_strings_and_all_url_params
    keys = %w[
      DATABASE_URL SECRET_KEY_BASE_DUMMY LITEBUCKET_BUCKET S3_BUCKET LITESTREAM_BUCKET
      LITESTREAM_REPLICA_BUCKET FILESYSTEM_BUCKET AWS_BUCKET LITEBUCKET_DEV_DEFAULTS
      LITEBUCKET_PREFIX S3_PREFIX LITEBUCKET_SYNC_MODE LITEBUCKET_DISK_CACHE_MB
      LITEBUCKET_COMPACT_EVERY LITEBUCKET_RETAIN_TXIDS LITEBUCKET_RETAIN_HOURS
    ]
    saved = keys.to_h { |k| [k, ENV[k]] }
    begin
      keys.each { |k| ENV.delete(k) }
      LiteBucket.reset_database_url_cache!

      # LITESTREAM_BUCKET and LITEBUCKET_DEV_DEFAULTS=1 activate bucket_configured?
      refute LiteBucket.bucket_configured?
      ENV["LITESTREAM_BUCKET"] = "ls-bucket"
      assert LiteBucket.bucket_configured?
      ENV.delete("LITESTREAM_BUCKET")
      ENV["LITEBUCKET_DEV_DEFAULTS"] = "1"
      assert LiteBucket.bucket_configured?

      # Empty strings must NEVER collapse into 0 or :""!
      ENV["LITEBUCKET_PREFIX"] = "   "
      ENV["S3_PREFIX"] = "s3app/primary"
      ENV["LITEBUCKET_SYNC_MODE"] = ""
      ENV["LITEBUCKET_DISK_CACHE_MB"] = ""
      ENV["LITEBUCKET_COMPACT_EVERY"] = "  "
      ENV["LITEBUCKET_RETAIN_TXIDS"] = ""
      ENV["LITEBUCKET_RETAIN_HOURS"] = ""

      uri = LiteBucket.database_uri_from_env
      assert_includes uri, "file:s3app/primary?"
      assert_includes uri, "sync=batched"
      assert_includes uri, "disk_cache_mb=64"
      assert_includes uri, "compact_every=16"
      assert_includes uri, "retain_txids=32"
      assert_includes uri, "retain_hours=168"

      # Fail fast on malformed litebucket:// URL instead of silent fallback
      ENV["DATABASE_URL"] = "LITEBUCKET://bad//prefix"
      assert_raises(ArgumentError) { LiteBucket.database_uri_from_env }
      assert_raises(ArgumentError) { LiteBucket.tenanted_database_uri_from_env }

      # Valid DATABASE_URL overrides default prefix, derives solid sub-prefixes, preserves %{tenant},
      # and passes through all supported query params!
      ENV["DATABASE_URL"] = "litebucket://app1/primary?sync=strict&disk_cache_dir=/tmp/lb&readahead=16&max_unflushed_mb=32&tenant_key_id=org1&pin_txid=9&shared=1&isolated=0&cache_pages=2048&flush_max_pages=128"
      primary_uri = LiteBucket.database_uri_from_env("custom/default")
      assert_includes primary_uri, "file:app1/primary?"
      assert_includes primary_uri, "sync=strict"
      assert_includes primary_uri, "disk_cache_dir=/tmp/lb"
      assert_includes primary_uri, "readahead=16"
      assert_includes primary_uri, "max_unflushed_mb=32"
      assert_includes primary_uri, "tenant_key_id=org1"
      assert_includes primary_uri, "pin_txid=9"
      assert_includes primary_uri, "shared=1"
      assert_includes primary_uri, "isolated=0"
      assert_includes primary_uri, "cache_pages=2048"
      assert_includes primary_uri, "flush_max_pages=128"

      # Solid Queue / Cable / Cache derive from app1/primary -> app1/{queue,cable,cache}
      assert_includes LiteBucket.queue_database_uri_from_env, "file:app1/queue?"
      assert_includes LiteBucket.cable_database_uri_from_env, "file:app1/cable?"
      assert_includes LiteBucket.cache_database_uri_from_env, "file:app1/cache?"

      # tenanted_database_uri_from_env preserves %{tenant} template!
      t_uri = LiteBucket.tenanted_database_uri_from_env
      assert_includes t_uri, "file:tenants/%{tenant}/main?"
      assert_includes t_uri, "tenant_key_id=%{tenant}"
    ensure
      LiteBucket.reset_database_url_cache!
      saved.each { |k, v| v.nil? ? ENV.delete(k) : ENV[k] = v }
    end
  end

  def test_write_forwarding_secret_parity_prod_fail_closed_script_name_and_https_headers
    require "socket"
    require "stringio"

    secret_keys = %w[
      LITEBUCKET_FORWARD_SECRET LITEBUCKET_ENCRYPTION_KEY LITEBUCKET_SECRET_ACCESS_KEY
      S3_SECRET_ACCESS_KEY LITESTREAM_SECRET_ACCESS_KEY FILESYSTEM_SECRET_ACCESS_KEY
      AWS_SECRET_ACCESS_KEY SECRET_KEY_BASE RAILS_ENV RACK_ENV LITEBUCKET_ADVERTISE_ADDR
      LITEBUCKET_ALLOWED_PEERS LITEBUCKET_DEV_DEFAULTS
    ]
    saved = secret_keys.to_h { |k| [k, ENV[k]] }
    orig_eff = LiteBucket.method(:effective_txid)
    begin
      secret_keys.each { |k| ENV.delete(k) }

      # 1. Fail closed in RAILS_ENV=production when no secret is configured
      ENV["RAILS_ENV"] = "production"
      ENV["LITEBUCKET_ADVERTISE_ADDR"] = "http://10.0.1.10:3000"
      LiteBucket.define_singleton_method(:effective_txid) { |_p = nil| 12 }
      app = ->(_env) { [201, { "content-type" => "text/plain" }, ["ok"]] }
      mw = LiteBucket::WriteForwardingMiddleware.new(app, owner_resolver: -> { "http://169.254.169.254" })

      # Unauthenticated X-LiteBucket-Forwarded: 1 must NOT bypass forwarding in production!
      st, _h, _b = mw.call("REQUEST_METHOD" => "POST", "PATH_INFO" => "/x", "HTTP_X_LITEBUCKET_FORWARDED" => "1")
      assert_equal 502, st

      # Unsigned _lb_txid cookie must NOT be emitted or trusted in production!
      mw_local = LiteBucket::WriteForwardingMiddleware.new(app, owner_resolver: -> { nil })
      _st, hdrs, _b = mw_local.call("REQUEST_METHOD" => "POST", "PATH_INFO" => "/x")
      assert_nil hdrs["set-cookie"]
      assert_nil mw_local.send(:parse_txid_cookie, "_lb_txid=99")

      # 2. Secret parity: S3_SECRET_ACCESS_KEY / SECRET_KEY_BASE / LITEBUCKET_SECRET_ACCESS_KEY
      ENV["SECRET_KEY_BASE"] = "  rails-secret-key-base  "
      assert_equal "rails-secret-key-base", mw_local.send(:forward_secret_value)
      ENV["LITESTREAM_SECRET_ACCESS_KEY"] = "ls-secret"
      assert_equal "ls-secret", mw_local.send(:forward_secret_value)
      ENV["S3_SECRET_ACCESS_KEY"] = "s3-secret"
      assert_equal "s3-secret", mw_local.send(:forward_secret_value)
      ENV["LITEBUCKET_SECRET_ACCESS_KEY"] = "lb-secret"
      assert_equal "lb-secret", mw_local.send(:forward_secret_value)

      # 3. https_request? recognizes Forwarded: proto="https" and X-Forwarded-Ssl: on
      assert mw_local.send(:https_request?, "HTTP_FORWARDED" => 'for=192.0.2.60;proto="https";by=203.0.113.43')
      assert mw_local.send(:https_request?, "HTTP_FORWARDED" => "for=192.0.2.60; proto=https")
      refute mw_local.send(:https_request?, "HTTP_FORWARDED" => "for=192.0.2.60; proto=http, proto=https")
      assert mw_local.send(:https_request?, "HTTP_X_FORWARDED_SSL" => "on")

      # 4. SCRIPT_NAME preserved & whitespace-padded owner_url trimmed when forwarding
      server = TCPServer.new("127.0.0.1", 0)
      port = server.addr[1]
      ENV["LITEBUCKET_ALLOWED_PEERS"] = "127.0.0.1:#{port}"
      req_line_seen = nil
      t = Thread.new do
        sock = server.accept
        req_line_seen = sock.gets.to_s.strip
        while (line = sock.gets) && line != "\r\n"; end
        sock.write("HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
        sock.close
      end
      mw_script = LiteBucket::WriteForwardingMiddleware.new(
        app,
        owner_resolver: -> { "  http://127.0.0.1:#{port}  " }
      )
      st_s, _hs, _bs = mw_script.call(
        "REQUEST_METHOD" => "POST",
        "SCRIPT_NAME" => "/api/v1",
        "PATH_INFO" => "/orders",
        "QUERY_STRING" => "x=1"
      )
      t.join(5)
      server.close
      assert_equal 200, st_s
      assert_equal "POST /api/v1/orders?x=1 HTTP/1.1", req_line_seen
    ensure
      saved.each { |k, v| v.nil? ? ENV.delete(k) : ENV[k] = v }
      LiteBucket.define_singleton_method(:effective_txid, orig_eff)
    end
  end

  def test_native_platform_musl_gnu_matching_and_build_script_version
    assert_equal "x86_64-linux-musl", LiteBucket.native_platform_dir(host_cpu: "x86_64", host_os: "linux-musl")
    assert_equal %w[x86_64-linux-gnu x86_64-linux],
                 LiteBucket.native_platform_dirs(host_cpu: "x86_64", host_os: "linux-gnu")
    assert_equal %w[x86_64-linux-musl x86_64-linux],
                 LiteBucket.native_platform_dirs(host_cpu: "x86_64", host_os: "linux-musl")

    Dir.mktmpdir do |dir|
      gnu_lib = File.join(dir, "x86_64-linux-gnu", "liblitebucket.so")
      musl_lib = File.join(dir, "x86_64-linux-musl", "liblitebucket.so")
      FileUtils.mkdir_p(File.dirname(gnu_lib))
      FileUtils.mkdir_p(File.dirname(musl_lib))
      File.write(gnu_lib, "gnu")
      File.write(musl_lib, "musl")

      assert_equal gnu_lib,
                   LiteBucket.bundled_extension_path(root: dir, host_cpu: "x86_64", host_os: "linux-gnu")
      assert_equal musl_lib,
                   LiteBucket.bundled_extension_path(root: dir, host_cpu: "x86_64", host_os: "linux-musl")
    end

    script = File.read(File.expand_path("../bin/build-native-gem", __dir__))
    refute_includes script, "litebucket-0.1.0-"
    assert_includes script, "LiteBucket::VERSION"
  end

  def test_exe_cli_flags_and_multi_db_discovery
    require "open3"
    exe = File.expand_path("../exe/litebucket-replicate", __dir__)
    lib_dir = File.expand_path("../lib", __dir__)

    # Unknown flag exits 2 cleanly
    _out, err, status = Open3.capture3(RbConfig.ruby, "-I#{lib_dir}", exe, "--no-such-flag")
    assert_equal 2, status.exitstatus
    assert_includes err, "invalid option"

    # --prefix foo /tmp/storage parses prefix=foo (NOT treating foo as storage_root) & discovers Rails 8 DBs
    clean_env = {
      "LITEBUCKET_BUCKET" => nil,
      "S3_BUCKET" => nil,
      "LITESTREAM_BUCKET" => nil,
      "LITESTREAM_REPLICA_BUCKET" => nil,
      "FILESYSTEM_BUCKET" => nil,
      "AWS_BUCKET" => nil,
      "LITEBUCKET_DEV_DEFAULTS" => nil,
      "LITEBUCKET_RETAIN_HOURS" => ""
    }
    out, _err, status2 = Open3.capture3(clean_env, RbConfig.ruby, "-I#{lib_dir}", exe, "--prefix", "myproj", "/tmp/lb-test-storage")
    refute status2.success?, "expected non-zero exit when credentials/ext are missing"
    assert_includes out, "dbs=myproj/production(production.sqlite3),myproj/production_queue(production_queue.sqlite3),myproj/production_cache(production_cache.sqlite3),myproj/production_cable(production_cable.sqlite3)"
    assert_includes out, "lock=/tmp/lb-test-storage/litebucket.lock"
  end

  def test_audit_high8_disk_cache_dir_env_not_injected_into_uri
    keys = %w[DATABASE_URL SECRET_KEY_BASE_DUMMY LITEBUCKET_BUCKET LITEBUCKET_DISK_CACHE_DIR]
    saved = keys.to_h { |k| [k, ENV[k]] }
    begin
      keys.each { |k| ENV.delete(k) }
      LiteBucket.reset_database_url_cache!
      ENV["LITEBUCKET_BUCKET"] = "my-bucket"
      ENV["LITEBUCKET_DISK_CACHE_DIR"] = "/data/litebucket-cache"

      uri = LiteBucket.database_uri_from_env("app/primary")
      refute_includes uri, "disk_cache_dir=",
                      "LITEBUCKET_DISK_CACHE_DIR env var must not be copied into SQLite URI (VFS reads it directly from env)"

      # Explicit opts[:disk_cache_dir] is still honored
      uri_opt = LiteBucket.database_uri_from_env("app/primary", disk_cache_dir: "/explicit/cache")
      assert_includes uri_opt, "disk_cache_dir=/explicit/cache"

      # Explicit DATABASE_URL query param is still honored
      ENV["DATABASE_URL"] = "litebucket://app/primary?disk_cache_dir=/from-url/cache"
      uri_url = LiteBucket.database_uri_from_env
      assert_includes uri_url, "disk_cache_dir=/from-url/cache"
    ensure
      LiteBucket.reset_database_url_cache!
      saved.each { |k, v| v.nil? ? ENV.delete(k) : ENV[k] = v }
    end
  end

  def test_audit_high1_ssrf_expanded_denylist_dns_resolution_and_ip_pinning
    saved_allow = ENV["LITEBUCKET_ALLOWED_PEERS"]
    saved_dev = ENV["LITEBUCKET_DEV_DEFAULTS"]
    begin
      ENV.delete("LITEBUCKET_ALLOWED_PEERS")
      ENV.delete("LITEBUCKET_DEV_DEFAULTS")

      app = ->(_env) { [200, { "content-type" => "text/plain" }, ["ok"]] }
      mw = LiteBucket::WriteForwardingMiddleware.new(app, owner_resolver: -> { nil })

      # Expanded IP denylist blocks 0.0.0.0/8, loopback, NAT64, SIIT, multicast, IMDSv2
      %w[
        http://0.0.0.1:8080
        http://127.0.0.1:8080
        http://127.0.0.2:8080
        http://[::1]:8080
        http://localhost:8080
        http://sub.localhost:8080
        http://[64:ff9b::169.254.169.254]
        http://[64:ff9b::a9fe:a9fe]
        http://[::ffff:10.0.1.5]:8080
        http://[::ffff:0:10.0.1.5]:8080
        http://224.0.0.1:8080
        http://[ff02::1]:8080
        http://[fd00:ec2::254]
      ].each do |bad|
        assert_raises(ArgumentError, "expected blocked peer URL: #{bad}") do
          mw.send(:validate_peer_base_url, bad)
        end
      end

      # DNS resolution checks EVERY resolved IP; a single bad IP in multi-record response rejects all!
      mw.define_singleton_method(:resolve_peer_addresses) { |_host| ["10.0.1.5", "169.254.169.254"] }
      uri = mw.send(:validate_peer_base_url, "http://peer-rebind.internal:3000")
      assert_raises(ArgumentError) do
        mw.send(:resolve_and_validate_peer_ip, uri, allow_loopback: false)
      end

      # DNS returning loopback is rejected when loopback is disallowed
      mw.define_singleton_method(:resolve_peer_addresses) { |_host| ["127.0.0.1"] }
      assert_raises(ArgumentError) do
        mw.send(:resolve_and_validate_peer_ip, uri, allow_loopback: false)
      end

      # DNS returning valid private LAN IP returns pinned IP
      mw.define_singleton_method(:resolve_peer_addresses) { |_host| ["10.0.1.5"] }
      assert_equal "10.0.1.5", mw.send(:resolve_and_validate_peer_ip, uri, allow_loopback: false)

      # Loopback allowed when explicitly in LITEBUCKET_ALLOWED_PEERS or LITEBUCKET_DEV_DEFAULTS=1
      ENV["LITEBUCKET_ALLOWED_PEERS"] = "127.0.0.1:3000,[::1]:3000"
      assert_equal "127.0.0.1", mw.send(:validate_peer_base_url, "http://127.0.0.1:3000").host
      assert_equal "[::1]", mw.send(:validate_peer_base_url, "http://[::1]:3000").host
      ENV.delete("LITEBUCKET_ALLOWED_PEERS")
      ENV["LITEBUCKET_DEV_DEFAULTS"] = "1"
      assert_equal "127.0.0.1", mw.send(:validate_peer_base_url, "http://127.0.0.1:3000").host
    ensure
      saved_allow.nil? ? ENV.delete("LITEBUCKET_ALLOWED_PEERS") : ENV["LITEBUCKET_ALLOWED_PEERS"] = saved_allow
      saved_dev.nil? ? ENV.delete("LITEBUCKET_DEV_DEFAULTS") : ENV["LITEBUCKET_DEV_DEFAULTS"] = saved_dev
    end
  end

  def test_audit_high2_txid_128bit_expiry_key_separation_exact_prefix_and_fail_closed
    keys = %w[
      LITEBUCKET_FORWARD_SECRET LITEBUCKET_ENCRYPTION_KEY LITEBUCKET_SECRET_ACCESS_KEY
      S3_SECRET_ACCESS_KEY LITESTREAM_SECRET_ACCESS_KEY FILESYSTEM_SECRET_ACCESS_KEY
      AWS_SECRET_ACCESS_KEY SECRET_KEY_BASE RAILS_ENV RACK_ENV LITEBUCKET_DEV_DEFAULTS
      LITEBUCKET_ADVERTISE_ADDR
    ]
    saved = keys.to_h { |k| [k, ENV[k]] }
    orig_eff = LiteBucket.method(:effective_txid)
    orig_catch = LiteBucket.method(:catch_up_to_txid!)
    begin
      keys.each { |k| ENV.delete(k) }
      app = ->(_env) { [200, { "content-type" => "text/plain" }, ["ok"]] }
      mw = LiteBucket::WriteForwardingMiddleware.new(app, owner_resolver: -> { nil })

      # 1. Fail-closed when secret is missing and RAILS_ENV/RACK_ENV is unset or custom ("live")
      refute mw.send(:valid_forwarded_header?, "1")
      assert_nil mw.send(:parse_txid_cookie, "_lb_txid=10.#{Time.now.to_i + 10}")

      ENV["RAILS_ENV"] = "live"
      refute mw.send(:valid_forwarded_header?, "1")
      assert_nil mw.send(:parse_txid_cookie, "_lb_txid=10.#{Time.now.to_i + 10}")

      # Allowed only in development/test or with LITEBUCKET_DEV_DEFAULTS=1
      ENV["RAILS_ENV"] = "development"
      assert mw.send(:valid_forwarded_header?, "1")
      ENV["RAILS_ENV"] = "live"
      ENV["LITEBUCKET_DEV_DEFAULTS"] = "1"
      assert mw.send(:valid_forwarded_header?, "1")
      ENV.delete("LITEBUCKET_DEV_DEFAULTS")

      # 2. Key separation & 32-hex-char (128-bit) HMAC & server-side expiry
      ENV["LITEBUCKET_FORWARD_SECRET"] = "root-cluster-secret"
      ENV["LITEBUCKET_ADVERTISE_ADDR"] = "http://10.0.1.5:3000"
      fwd_tok = mw.send(:forward_loop_token)
      cookie_key = mw.send(:txid_cookie_key)
      refute_equal fwd_tok, cookie_key
      refute_equal fwd_tok, cookie_key[0, 32]

      now = 1_700_000_000
      cookie_str = mw.send(:sign_txid_cookie, 88, "tenants/acme/main", now: now)
      pair = cookie_str.split(";").first
      # Verify 32-hex-char tag in {txid}.{exp}.{sig}@{prefix}
      head, pfx = pair.delete_prefix("_lb_txid=").split("@", 2)
      txid_s, exp_s, sig = head.split(".")
      assert_equal "88", txid_s
      assert_equal (now + 15).to_s, exp_s
      assert_equal 32, sig.length
      assert_equal "tenants/acme/main", pfx

      assert_equal [88, "tenants/acme/main"], mw.send(:parse_txid_cookie, pair, now: now + 15)
      assert_nil mw.send(:parse_txid_cookie, pair, now: now + 16), "expired cookie must be rejected server-side"

      # Forging cookie with wire header token must fail
      bad_sig = OpenSSL::HMAC.hexdigest("SHA256", fwd_tok, "lb-txid-v2:88:#{now + 15}@tenants/acme/main")[0, 32]
      assert_nil mw.send(:parse_txid_cookie, "_lb_txid=88.#{now + 15}.#{bad_sig}@tenants/acme/main", now: now + 1)

      # 3. Safe cookie prefix blocks `.` and `..`
      [".", "..", "tenants/./main", "tenants/../main", "a//b", ""].each do |bad_pfx|
        refute mw.send(:safe_cookie_prefix?, bad_pfx), "expected unsafe prefix rejected: #{bad_pfx.inspect}"
      end

      # 4. Exact prefix matching (rejects nil vs non-nil mismatches!)
      catch_calls = []
      LiteBucket.define_singleton_method(:effective_txid) { |_p = nil| 1 }
      LiteBucket.define_singleton_method(:catch_up_to_txid!) do |prefix, target, max_wait_ms: 500|
        catch_calls << [prefix, target, max_wait_ms]
        target
      end

      central_cookie = mw.send(:sign_txid_cookie, 50, nil).split(";").first
      tenant_a_cookie = mw.send(:sign_txid_cookie, 50, "tenants/a/main").split(";").first

      # Central cookie on tenant route -> MUST NOT catch up
      mw.send(:maybe_catch_up_from_txid_cookie, central_cookie, "tenants/b/main")
      assert_empty catch_calls

      # Tenant cookie on central route -> MUST NOT catch up
      mw.send(:maybe_catch_up_from_txid_cookie, tenant_a_cookie, nil)
      assert_empty catch_calls

      # Tenant A cookie on Tenant B route -> MUST NOT catch up
      mw.send(:maybe_catch_up_from_txid_cookie, tenant_a_cookie, "tenants/b/main")
      assert_empty catch_calls

      # Exact tenant A match -> DOES catch up
      mw.send(:maybe_catch_up_from_txid_cookie, tenant_a_cookie, "tenants/a/main")
      assert_equal [["tenants/a/main", 50, 500]], catch_calls
    ensure
      saved.each { |k, v| v.nil? ? ENV.delete(k) : ENV[k] = v }
      LiteBucket.define_singleton_method(:effective_txid, orig_eff)
      LiteBucket.define_singleton_method(:catch_up_to_txid!, orig_catch)
    end
  end

  def test_audit_med3_no_mutation_retry_utf8_paths_and_railtie_middleware_order
    require "socket"
    require "stringio"

    saved_dev = ENV["LITEBUCKET_DEV_DEFAULTS"]
    ENV["LITEBUCKET_DEV_DEFAULTS"] = "1"
    begin
      # 1. Non-idempotent POST must NOT retry on peer reset/EOFError (prevents duplicate writes!)
      accept_count = 0
      reset_server = TCPServer.new("127.0.0.1", 0)
      reset_port = reset_server.addr[1]
      t_reset = Thread.new do
        2.times do
          ready = IO.select([reset_server], nil, nil, 0.5)
          break unless ready

          sock = reset_server.accept
          accept_count += 1
          sock.gets # read request line then abruptly close to trigger EOFError
          sock.close
        end
      end

      app = ->(_env) { [200, { "content-type" => "text/plain" }, ["local"]] }
      mw_reset = LiteBucket::WriteForwardingMiddleware.new(
        app,
        owner_resolver: -> { "http://127.0.0.1:#{reset_port}" }
      )
      st, _h, _b = mw_reset.call(
        "REQUEST_METHOD" => "POST",
        "PATH_INFO" => "/charges",
        "rack.input" => StringIO.new('{"amount":100}')
      )
      t_reset.join(2)
      reset_server.close
      assert_equal 502, st
      assert_equal 1, accept_count, "non-idempotent POST must NEVER be retried after EOFError/reset"

      # 2. UTF-8 non-ASCII paths (e.g. /café) must forward cleanly instead of 502 URI::InvalidURIError
      utf8_server = TCPServer.new("127.0.0.1", 0)
      utf8_port = utf8_server.addr[1]
      seen_req_line = nil
      t_utf8 = Thread.new do
        sock = utf8_server.accept
        seen_req_line = sock.gets.to_s.strip
        while (line = sock.gets) && line != "\r\n"; end
        sock.write("HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
        sock.close
      end
      mw_utf8 = LiteBucket::WriteForwardingMiddleware.new(
        app,
        owner_resolver: -> { "http://127.0.0.1:#{utf8_port}" }
      )
      st_u, _hu, _bu = mw_utf8.call("REQUEST_METHOD" => "POST", "PATH_INFO" => "/caf\u00e9", "QUERY_STRING" => "q=cr\u00e8me")
      t_utf8.join(5)
      utf8_server.close
      assert_equal 200, st_u
      assert_equal "POST /caf%C3%A9?q=cr%C3%A8me HTTP/1.1", seen_req_line

      # 3. Railtie inserts WriteForwardingMiddleware AFTER ActionDispatch::HostAuthorization & ActionDispatch::SSL
      railtie_src = File.read(File.expand_path("../lib/litebucket/railtie.rb", __dir__))
      assert_includes railtie_src, "ActionDispatch::HostAuthorization"
      assert_includes railtie_src, "ActionDispatch::SSL"
      assert_includes railtie_src, "insert_after"
    ensure
      saved_dev.nil? ? ENV.delete("LITEBUCKET_DEV_DEFAULTS") : ENV["LITEBUCKET_DEV_DEFAULTS"] = saved_dev
    end
  end

  def test_audit_med6_parse_url_template_uri_injection_strict_ints_and_symbol_keys
    # 1. parse_url allows %{tenant} placeholder while still rejecting %20 / %2E%2E / delimiters
    assert_equal ["tenants/%{tenant}/main", { "tenant_key_id" => "%{tenant}" }],
                 LiteBucket.parse_url("litebucket://tenants/%{tenant}/main?tenant_key_id=%{tenant}")
    assert_nil LiteBucket.parse_url("litebucket://tenants/%2E%2E/victim")
    assert_nil LiteBucket.parse_url("litebucket://prod/main?sync=strict%20x")

    # 2. database_uri rejects URI parameter injection delimiters in prefix and option values
    ["app/main&sync=batched", "app/main?evil=1", "app/main#frag", "app/main;x=1", "app/main\r\n", "app/main\0"].each do |bad|
      assert_raises(ArgumentError, "expected URI injection rejected in prefix: #{bad.inspect}") do
        LiteBucket.database_uri(bad)
      end
      assert_raises(ArgumentError, "expected URI injection rejected in disk_cache_dir: #{bad.inspect}") do
        LiteBucket.database_uri("app/main", disk_cache_dir: bad)
      end
      assert_raises(ArgumentError, "expected URI injection rejected in tenant_key_id: #{bad.inspect}") do
        LiteBucket.database_uri("app/main", tenant_key_id: bad)
      end
    end

    # 3. Strict integer parsing rejects malformed values ("7d", "week") instead of silently coercing to 7 / 0
    saved = %w[LITEBUCKET_BUCKET LITEBUCKET_RETAIN_HOURS DATABASE_URL].to_h { |k| [k, ENV[k]] }
    begin
      saved.each_key { |k| ENV.delete(k) }
      LiteBucket.reset_database_url_cache!
      ENV["LITEBUCKET_BUCKET"] = "my-bucket"

      ENV["LITEBUCKET_RETAIN_HOURS"] = "week"
      assert_raises(ArgumentError) { LiteBucket.database_uri_from_env("app/primary") }

      ENV["LITEBUCKET_RETAIN_HOURS"] = "7d"
      assert_raises(ArgumentError) { LiteBucket.database_uri_from_env("app/primary") }

      # 4. Symbol-keyed config hash preserves symbol keys and deletes :url / "url"
      ENV.delete("LITEBUCKET_RETAIN_HOURS")
      ENV["DATABASE_URL"] = "litebucket://symapp/primary"
      LiteBucket.intercept_rails_database_url!
      sym_cfg = {
        production: {
          primary: { adapter: "sqlite3", database: "storage/production.sqlite3", url: "litebucket://stale" },
          queue: { adapter: "sqlite3", database: "storage/production_queue.sqlite3" }
        }
      }
      patched = LiteBucket.apply_rails_database_configuration!(sym_cfg, env_name: "production")
      refute patched[:production][:primary].key?(:url)
      refute patched[:production][:primary].key?("url")
      assert_equal "sqlite3", patched[:production][:primary][:adapter]
      assert_includes patched[:production][:primary][:database], "file:symapp/primary?"
      assert_includes patched[:production][:queue][:database], "file:symapp/queue?"
      refute patched[:production][:primary].key?("database"), "must preserve symbol key style"
    ensure
      LiteBucket.reset_database_url_cache!
      saved.each { |k, v| v.nil? ? ENV.delete(k) : ENV[k] = v }
    end
  end

  def test_audit_med7_duplicate_prefix_rejection_conditional_tenants_and_fence_exit
    require "open3"
    exe = File.expand_path("../exe/litebucket-replicate", __dir__)
    lib_dir = File.expand_path("../lib", __dir__)

    # 1. Duplicate target prefixes exit 2 immediately
    dup_env = { "LITEBUCKET_REPLICATE_DBS" => "a/main.sqlite3,b/main.sqlite3" }
    _out, err, st = Open3.capture3(dup_env, RbConfig.ruby, "-I#{lib_dir}", exe)
    assert_equal 2, st.exitstatus
    assert_includes err, "duplicate prefix"

    # 2. Explicit --db disables default storage/tenants unless LITEBUCKET_TENANTS_DIR is explicitly set
    explicit_env = {
      "LITEBUCKET_BUCKET" => nil,
      "S3_BUCKET" => nil,
      "LITESTREAM_BUCKET" => nil,
      "LITESTREAM_REPLICA_BUCKET" => nil,
      "FILESYSTEM_BUCKET" => nil,
      "AWS_BUCKET" => nil,
      "LITEBUCKET_DEV_DEFAULTS" => nil,
      "LITEBUCKET_TENANTS_DIR" => nil
    }
    out_ex, _err_ex, _st_ex = Open3.capture3(explicit_env, RbConfig.ruby, "-I#{lib_dir}", exe, "--db", "/tmp/one.sqlite3")
    assert_includes out_ex, "tenants=disabled"

    # 3. Continuous mode exits 75 when all explicit targets become 412-fenced (no zombie hang!)
    Dir.mktmpdir do |dir|
      stub_rb = File.join(dir, "stub_fenced.rb")
      File.write(stub_rb, <<~RUBY)
        require "litebucket"
        fake_handle = Object.new
        fake_handle.define_singleton_method(:finished?) { false }
        fake_handle.define_singleton_method(:status) do
          {
            "running" => true,
            "waiting_for_lock" => false,
            "finished" => false,
            "active_databases" => 1,
            "fenced_prefixes" => ["litebucket/production"],
            "total_syncs" => 0,
            "total_errors" => 1,
            "last_error" => "litebucket/production: fenced (412)"
          }
        end
        fake_handle.define_singleton_method(:stop!) { fake_handle.status.merge("running" => false, "finished" => true) }
        LiteBucket.define_singleton_method(:start_replicator) { |**_opts| fake_handle }
      RUBY
      _out_f, err_f, st_f = Open3.capture3(
        { "LITEBUCKET_DB" => "/tmp/only.sqlite3" },
        RbConfig.ruby, "-I#{lib_dir}", "-r#{stub_rb}", exe
      )
      assert_equal 75, st_f.exitstatus
      assert_includes err_f, "412-fenced"
    end

    # 4. litebucket.rake derives distinct prefixes for multi-DB LITEBUCKET_REPLICATE_DBS and rejects duplicates
    rake_src = File.read(File.expand_path("../lib/tasks/litebucket.rake", __dir__))
    assert_includes rake_src, "Duplicate LiteBucket replication prefix"
    assert_includes rake_src, "File.basename(path, File.extname(path))"
  end

  def test_audit_low4_with_durable_commit_nested_transaction_flushes_on_outer_commit
    flushes = 0
    fake_conn = Object.new
    open_tx = 0
    after_commit_hooks = []

    fake_tx = Object.new
    fake_tx.define_singleton_method(:after_commit) { |&blk| after_commit_hooks << blk }

    fake_conn.define_singleton_method(:execute) { |sql| flushes += 1 if sql.include?("litebucket_flush") }
    fake_conn.define_singleton_method(:open_transactions) { open_tx }
    fake_conn.define_singleton_method(:current_transaction) { fake_tx }

    fake_ar = Module.new
    fake_ar.const_set(:Rollback, Class.new(StandardError))
    fake_base = Object.new
    fake_base.define_singleton_method(:connection) { fake_conn }
    fake_base.define_singleton_method(:transaction) do |&blk|
      open_tx += 1
      rolled_back = false
      begin
        blk.call
      rescue fake_ar::Rollback
        rolled_back = true
        nil
      ensure
        open_tx -= 1
        if open_tx == 0
          hooks = after_commit_hooks.dup
          after_commit_hooks.clear
          hooks.each(&:call) unless rolled_back
        end
      end
    end
    fake_ar.const_set(:Base, fake_base)

    Object.const_set(:ActiveRecord, fake_ar) unless defined?(ActiveRecord)
    begin
      # 1. Nested inside outer transaction that commits -> flushes ONLY after outer commits!
      fake_base.transaction do
        LiteBucket.with_durable_commit(fake_base) { :inner_ok }
        assert_equal 0, flushes, "must NOT flush while outer transaction is still open"
      end
      assert_equal 1, flushes, "must flush via after_commit once outer transaction commits"

      # 2. Nested inside outer transaction that rolls back -> NEVER flushes!
      flushes = 0
      fake_base.transaction do
        LiteBucket.with_durable_commit(fake_base) { :inner_ok }
        assert_equal 0, flushes
        raise fake_ar::Rollback
      end
      assert_equal 0, flushes, "must NOT flush if outer transaction rolls back"
    ensure
      Object.send(:remove_const, :ActiveRecord) if Object.const_get(:ActiveRecord) == fake_ar
    end
  end

  def test_commit_notify_endpoint_hmac_verification_and_peer_discovery
    app = ->(_env) { [200, { "content-type" => "text/plain" }, ["app-ok"]] }
    mw = LiteBucket::WriteForwardingMiddleware.new(app, forward_secret: "cluster-secret-v1")
    with_env = lambda do |overrides, &blk|
      saved = {}
      overrides.each do |k, v|
        saved[k] = ENV[k]
        v.nil? ? ENV.delete(k) : ENV[k] = v
      end
      begin
        blk.call
      ensure
        saved.each { |k, v| v.nil? ? ENV.delete(k) : ENV[k] = v }
      end
    end

    with_env.call("LITEBUCKET_ADVERTISE_ADDR" => "http://10.0.1.10:3000", "LITEBUCKET_STANDBY_PEERS" => nil) do
      sig = mw.send(:sign_commit_notify, "prod/primary", 42)
      assert sig, "expected signed notify token"
      assert mw.send(:verify_commit_notify?, sig, "prod/primary", 42)
      refute mw.send(:verify_commit_notify?, sig, "prod/primary", 43), "tampered txid must fail"
      refute mw.send(:verify_commit_notify?, sig, "prod/other", 42), "tampered prefix must fail"
      refute mw.send(:verify_commit_notify?, sig, "../evil", 42), "traversal prefix must fail"

      stale = mw.send(:sign_commit_notify, "prod/primary", 42, now: Time.now.to_i - 120)
      refute mw.send(:verify_commit_notify?, stale, "prod/primary", 42), "replayed notify >60s must fail"

      # Live Rack dispatch to POST /_litebucket/notify with valid signature returns 204 and calls notify_remote_commit!
      woken = []
      orig_notify = LiteBucket.method(:notify_remote_commit!)
      LiteBucket.define_singleton_method(:notify_remote_commit!) do |pfx, tx|
        woken << [pfx, tx]
        true
      end
      begin
        status, _hdrs, _body = mw.call({
          "REQUEST_METHOD" => "POST",
          "PATH_INFO" => "/_litebucket/notify",
          "HTTP_X_LITEBUCKET_NOTIFY_SIG" => sig,
          "rack.input" => StringIO.new('{"prefix":"prod/primary","txid":42}')
        })
        assert_equal 204, status
        assert_equal [["prod/primary", 42]], woken

        # Invalid signature returns 403 and does NOT wake standbys.
        bad_status, = mw.call({
          "REQUEST_METHOD" => "POST",
          "PATH_INFO" => "/_litebucket/notify",
          "HTTP_X_LITEBUCKET_NOTIFY_SIG" => "0.00000000000000000000000000000000",
          "rack.input" => StringIO.new('{"prefix":"prod/primary","txid":42}')
        })
        assert_equal 403, bad_status
        assert_equal 1, woken.length
      ensure
        LiteBucket.define_singleton_method(:notify_remote_commit!, orig_notify)
      end

      # Signed X-LiteBucket-Peer header validates private LAN URLs and rejects SSRF metadata IPs.
      peer_hdr = mw.send(:sign_standby_peer_header, "http://10.0.1.11:3000/")
      assert_equal "http://10.0.1.11:3000", mw.send(:verify_and_extract_standby_peer, peer_hdr)
      mw.send(:record_standby_peer, "http://10.0.1.11:3000")
      assert_includes mw.send(:collect_standby_peers), "http://10.0.1.11:3000"

      ssrf_hdr = mw.send(:sign_standby_peer_header, "http://169.254.169.254")
      assert_nil mw.send(:verify_and_extract_standby_peer, ssrf_hdr), "metadata IP peer must be rejected"
    end

    # When LITEBUCKET_ADVERTISE_ADDR is unset, /_litebucket/notify passes through untouched.
    with_env.call("LITEBUCKET_ADVERTISE_ADDR" => nil) do
      status, _hdrs, body = mw.call({
        "REQUEST_METHOD" => "POST",
        "PATH_INFO" => "/_litebucket/notify",
        "rack.input" => StringIO.new("{}")
      })
      assert_equal 200, status
      assert_equal ["app-ok"], body
    end
  end

  def test_branch_validates_required_prefixes
    assert_raises(ArgumentError) { LiteBucket.branch(from: "", to: "staging/pr-1") }
    assert_raises(ArgumentError) { LiteBucket.branch(from: "prod/main", to: "   ") }
  end

  def test_local_repo_branch_context_column_merge_and_data_prs_offline
    skip "native liblitebucket not built" unless LiteBucket.resolve_extension_path

    Dir.mktmpdir("litebucket-rb-local-") do |dir|
      db_path = File.join(dir, "app.sqlite3")
      SQLite3::Database.new(db_path) do |db|
        db.execute("PRAGMA journal_mode = WAL")
        db.execute("CREATE TABLE deals (id INTEGER PRIMARY KEY, stage TEXT NOT NULL, owner TEXT NOT NULL, amount INT NOT NULL)")
        db.execute("INSERT INTO deals VALUES (1, 'lead', 'alice', 500)")
      end

      repo, _rep = LiteBucket::LocalRepo.init(db_path)
      repo.branch("agent-rb", ttl_seconds: 3600)

      LiteBucket.with_branch("agent-rb") do
        assert_equal "agent-rb", LiteBucket.current_branch
        repo.open do |bdb|
          bdb.execute("UPDATE deals SET stage = 'won', amount = 950 WHERE id = 1")
          LiteBucket.defer_side_effect(bdb, "send_invoice", deal_id: 1, amount: 950)
        end
      end
      assert_equal "main", LiteBucket.current_branch

      repo.open("main") do |mdb|
        mdb.execute("UPDATE deals SET owner = 'carol' WHERE id = 1")
      end

      pr = repo.create_pr("agent-rb", title: "Close deal #1", author: "rails-agent")
      assert_equal "open", pr["status"]

      merged = repo.merge_pr(
        pr["id"],
        granularity: "column",
        validate_sql: ["SELECT COUNT(*) FROM deals WHERE amount <= 0"],
        shred_after: true
      )
      assert_equal true, merged["applied"]
      assert_equal 1, merged["columns_merged"]

      repo.open("main") do |chk|
        assert_equal [["won", "carol", 950]], chk.execute("SELECT stage, owner, amount FROM deals WHERE id = 1")
        assert_equal [["send_invoice"]], chk.execute("SELECT kind FROM _litebucket_outbox")
      end
    end
  end

  def test_local_repo_open_never_creates_a_missing_branch
    skip "native liblitebucket not built" unless LiteBucket.resolve_extension_path

    Dir.mktmpdir do |dir|
      db_path = File.join(dir, "new #1.sqlite3") # a new plain path is still created, by init
      repo, _rep = LiteBucket::LocalRepo.init(db_path)
      assert File.exist?(db_path)
      repo.branch("work")
      %w[work main].each do |name|
        repo.open(name) { |db| db.execute("CREATE TABLE t_#{name} (id INTEGER)") }
        file = repo.branch_path(name)
        File.delete(file)
        assert_raises(SQLite3::CantOpenException) { repo.open(name) }
        refute File.exist?(file), "an empty #{name} was created"
      end
    end
  end

  def test_replicator_cli_passes_time_gated_compaction_defaults_and_overrides
    require "open3"
    exe = File.expand_path("../exe/litebucket-replicate", __dir__)
    lib_dir = File.expand_path("../lib", __dir__)

    Dir.mktmpdir do |dir|
      captured_path = File.join(dir, "captured.json")
      stub_rb = File.join(dir, "stub_capture.rb")
      File.write(stub_rb, <<~RUBY)
        require "json"
        require "litebucket"
        fake_handle = Object.new
        fake_handle.define_singleton_method(:finished?) { true }
        fake_handle.define_singleton_method(:status) { nil }
        fake_handle.define_singleton_method(:stop!) { { "total_errors" => 0, "fenced_prefixes" => [] } }
        LiteBucket.define_singleton_method(:start_replicator) do |**opts|
          File.write(#{captured_path.inspect}, JSON.generate(opts))
          fake_handle
        end
      RUBY

      _out, err, st = Open3.capture3(
        {
          "LITEBUCKET_DB" => "/tmp/only.sqlite3",
          "LITEBUCKET_COMPACT_EVERY" => nil,
          "LITEBUCKET_COMPACT_MIN_INTERVAL_SECS" => nil,
          "LITEBUCKET_COMPACT_MAX_TXIDS" => nil
        },
        RbConfig.ruby, "-I#{lib_dir}", "-r#{stub_rb}", exe, "--once"
      )
      assert_equal 0, st.exitstatus, "default run failed: #{err}"
      defaults = JSON.parse(File.read(captured_path))
      assert_equal 64, defaults["compact_every"]
      assert_equal 0, defaults["compact_min_interval_secs"]
      assert_equal 0, defaults["compact_max_txids"]

      _out2, err2, st2 = Open3.capture3(
        {
          "LITEBUCKET_DB" => "/tmp/only.sqlite3",
          "LITEBUCKET_COMPACT_EVERY" => "512",
          "LITEBUCKET_COMPACT_MIN_INTERVAL_SECS" => "7200",
          "LITEBUCKET_COMPACT_MAX_TXIDS" => "4096"
        },
        RbConfig.ruby, "-I#{lib_dir}", "-r#{stub_rb}", exe, "--once"
      )
      assert_equal 0, st2.exitstatus, "override run failed: #{err2}"
      overrides = JSON.parse(File.read(captured_path))
      assert_equal 512, overrides["compact_every"]
      assert_equal 7200, overrides["compact_min_interval_secs"]
      assert_equal 4096, overrides["compact_max_txids"]
    end
  end
end
