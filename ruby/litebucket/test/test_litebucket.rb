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
  end

  def test_write_forwarding_security_hmac_ssrf_and_body_limit
    local_calls = 0
    inner_app = lambda do |_env|
      local_calls += 1
      [200, { "content-type" => "text/plain" }, ["local-ok"]]
    end

    # 1. SSRF metadata IP is rejected with 502!
    ssrf_mw = LiteBucket::WriteForwardingMiddleware.new(
      inner_app,
      owner_resolver: -> { "http://169.254.169.254" }
    )
    status, _h, _b = ssrf_mw.call("REQUEST_METHOD" => "POST", "PATH_INFO" => "/items")
    assert_equal 502, status
    assert_equal 0, local_calls

    # 2. Oversized request body is rejected with 413!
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

      # Case B: unmodified config/database.yml (multi-DB) rewrites primary only
      multi = {
        "production" => {
          "primary" => { "adapter" => "sqlite3", "database" => "storage/production.sqlite3" },
          "queue" => { "adapter" => "sqlite3", "database" => "storage/production_queue.sqlite3" }
        }
      }
      patched_multi = LiteBucket.apply_rails_database_configuration!(multi, env_name: "production")
      assert_includes patched_multi["production"]["primary"]["database"], "file:myapp/prod?"
      assert_equal "storage/production_queue.sqlite3", patched_multi["production"]["queue"]["database"]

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
end
