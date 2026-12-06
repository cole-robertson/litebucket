require "json"
require "rbconfig"
begin
  require "fiddle"
rescue LoadError
  # Optional C-ABI helpers (write_owner_addr, prometheus_metrics, flush_all!) degrade gracefully if fiddle is unavailable.
end
require "sqlite3"
require_relative "litebucket/version"
require_relative "litebucket/write_forwarding_middleware"
require_relative "litebucket/metrics_endpoint"
require_relative "litebucket/durable_commits"

module LiteBucket
  DEFAULT_SEARCH_PATHS = [
    "/usr/local/lib/liblitebucket.so",
    "/usr/local/lib/liblitebucket.dylib",
    "/usr/lib/liblitebucket.so"
  ].freeze

  @loaded = false
  @loaded_path = nil

  class << self
    attr_reader :loaded_path

    def loaded?
      @loaded
    end

    # Normalized `<cpu>-<os>` directory name used for bundled platform-native gems
    # (e.g. `x86_64-linux`, `aarch64-linux`, `arm64-darwin`, `x86_64-darwin`).
    def native_platform_dir(host_cpu: RbConfig::CONFIG["host_cpu"], host_os: RbConfig::CONFIG["host_os"])
      cpu = case host_cpu.to_s.downcase
            when /x86_64|amd64|x64/ then "x86_64"
            when /aarch64|arm64/ then (host_os.to_s.downcase.include?("darwin") ? "arm64" : "aarch64")
            else host_cpu.to_s.downcase
            end
      os = case host_os.to_s.downcase
           when /darwin/ then "darwin"
           when /linux/ then "linux"
           else host_os.to_s.downcase
           end
      "#{cpu}-#{os}"
    end

    def native_lib_filename(host_os: RbConfig::CONFIG["host_os"])
      host_os.to_s.downcase.include?("darwin") ? "liblitebucket.dylib" : "liblitebucket.so"
    end

    # Path to the prebuilt liblitebucket shared library bundled inside a platform-native gem.
    def bundled_extension_path(root: File.expand_path("litebucket/native", __dir__))
      plat_path = File.join(root, native_platform_dir, native_lib_filename)
      return plat_path if File.exist?(plat_path)

      flat_path = File.join(root, native_lib_filename)
      return flat_path if File.exist?(flat_path)

      nil
    end

    # Locate liblitebucket shared library in priority order:
    #   1. Explicit path argument
    #   2. ENV["LITEBUCKET_EXT_PATH"] (or legacy S3LTX_EXT_PATH)
    #   3. Prebuilt native binary bundled inside this platform gem (zero-Dockerfile!)
    #   4. Standard system install paths (/usr/local/lib/liblitebucket.so, etc.)
    def resolve_extension_path(explicit_path = nil)
      candidates = [
        explicit_path,
        ENV["LITEBUCKET_EXT_PATH"],
        ENV["S3LTX_EXT_PATH"],
        bundled_extension_path
      ].compact.reject(&:empty?) + DEFAULT_SEARCH_PATHS
      candidates.find { |p| File.exist?(p) }
    end

    # Register the `litebucket` SQLite VFS permanently for this Ruby process.
    # Safe to call multiple times (idempotent).
    def register!(path = nil, required: false)
      return true if @loaded

      ext = resolve_extension_path(path)
      unless ext
        if required
          raise LoadError,
                "Could not locate liblitebucket (#{native_platform_dir}/#{native_lib_filename}). " \
                "Install the platform-native litebucket gem or set LITEBUCKET_EXT_PATH."
        end
        return false
      end

      boot = SQLite3::Database.new(":memory:")
      boot.enable_load_extension(true)
      boot.load_extension(ext)
      boot.close
      @loaded = true
      @loaded_path = ext
      true
    end

    # Strict InfoSec tenant ID validation matching LiteBucket's Rust `sanitize_tenant_id`:
    # 1..63 ASCII alphanumeric / `-` / `_`, starting with alphanumeric (blocks `..`, `/`, spaces).
    def sanitize_tenant_id(tenant)
      clean = tenant.to_s.strip.downcase
      unless clean.match?(/\A[a-z0-9][a-z0-9_-]{0,62}\z/)
        raise ArgumentError, "invalid LiteBucket tenant_id #{tenant.inspect}: must match /[a-z0-9][a-z0-9_-]{0,62}/"
      end

      clean
    end

    # Build a clean `file:` URI for config/database.yml or SQLite3::Database.new.
    #
    # Local-speed SQLite in RAM & ephemeral NVMe, backed durably by S3 & R2:
    #   - Use `sync: :strict` when running stock Rails/Puma behind `kamal-proxy` with zero
    #     Dockerfile changes (guarantees RPO = 0 across overlapping v1/v2 containers!).
    #   - Use `sync: :batched` for sub-millisecond local commits (~0.007 ms/insert), paired
    #     with `LiteBucket.with_durable_commit` on critical writes or `litebucket run --engine vfs`.
    def database_uri(
      prefix,
      sync: :batched,
      flush_ms: 100,
      write_lease: true,
      refresh_ms: 500,
      disk_cache_mb: 128,
      disk_cache_dir: nil,
      disk_cache_persistent: false,
      compact_every: 16,
      retain_txids: 32,
      retain_hours: nil,
      readahead: nil,
      prefetch_mb: nil,
      prefetch: nil,
      max_unflushed_mb: nil,
      tenant_key_id: nil,
      pin_txid: nil
    )
      params = ["vfs=litebucket", "sync=#{sync}"]
      params << "flush_ms=#{flush_ms}" if sync.to_s == "batched" && flush_ms
      params << "write_lease=#{write_lease ? 1 : 0}" if !pin_txid && !write_lease.nil?
      params << "refresh_ms=#{refresh_ms}" if refresh_ms && !pin_txid
      params << "disk_cache_mb=#{disk_cache_mb}" if disk_cache_mb
      params << "disk_cache_dir=#{disk_cache_dir}" if disk_cache_dir
      params << "disk_cache_persistent=1" if disk_cache_persistent
      params << "compact_every=#{compact_every}" if compact_every
      params << "retain_txids=#{retain_txids}" if retain_txids
      params << "retain_hours=#{retain_hours}" if retain_hours
      params << "readahead=#{readahead}" if readahead
      params << "prefetch_mb=#{prefetch_mb}" if prefetch_mb
      params << "prefetch=#{prefetch}" if prefetch
      params << "max_unflushed_mb=#{max_unflushed_mb}" if max_unflushed_mb
      params << "tenant_key_id=#{tenant_key_id}" if tenant_key_id
      params << "pin_txid=#{pin_txid}" if pin_txid
      "file:#{prefix}?#{params.join('&')}"
    end

    # Drop-in database URI template for Basecamp's `activerecord-tenanted` (`config/database.yml`):
    #
    #   production:
    #     adapter: sqlite3
    #     tenanted: true
    #     database: <%= LiteBucket.tenanted_database_uri("tenants/%{tenant}/main") %>
    #
    # When `per_tenant_key: true` (default) and `LITEBUCKET_ENCRYPTION_KEY` is set, LiteBucket derives
    # a cryptographically distinct AES-256-GCM key per tenant via RFC 5869 HKDF-SHA256 so customers
    # enjoy both physical database isolation and cryptographic ciphertext isolation!
    def tenanted_database_uri(
      template = "tenants/%{tenant}/main",
      per_tenant_key: true,
      **opts
    )
      unless template.include?("%{tenant}")
        raise ArgumentError, "tenanted_database_uri template must include `%{tenant}` placeholder"
      end

      opts = opts.dup
      opts[:tenant_key_id] = "%{tenant}" if per_tenant_key && !opts.key?(:tenant_key_id)
      database_uri(template, **opts)
    end

    # Return true when an S3/R2/Laravel Cloud Object Storage bucket env var is configured.
    def bucket_configured?
      %w[LITEBUCKET_BUCKET FILESYSTEM_BUCKET AWS_BUCKET S3_BUCKET].any? do |key|
        v = ENV[key]
        v && !v.strip.empty?
      end
    end

    # 1-line `config/database.yml` helper: returns a LiteBucket URI whenever bucket env vars are
    # present (reading `LITEBUCKET_SYNC_MODE`, `LITEBUCKET_FLUSH_MS` / `LITEBUCKET_FLUSH_INTERVAL_MS`,
    # `LITEBUCKET_WRITE_LEASE`, `LITEBUCKET_REFRESH_MS`, `LITEBUCKET_DISK_CACHE_MB`,
    # `LITEBUCKET_DISK_CACHE_PERSISTENT`, `LITEBUCKET_COMPACT_EVERY`, `LITEBUCKET_RETAIN_TXIDS`,
    # `LITEBUCKET_RETAIN_HOURS`, `LITEBUCKET_PREFETCH`, `LITEBUCKET_PREFETCH_MB`), or falls
    # back to a local SQLite path during build steps (`rails assets:precompile`) and local dev.
    def database_uri_from_env(prefix = ENV.fetch("LITEBUCKET_PREFIX", "app/primary"), fallback: "storage/production.sqlite3", **opts)
      return fallback unless bucket_configured?

      flush_raw = ENV["LITEBUCKET_FLUSH_MS"] || ENV["LITEBUCKET_FLUSH_INTERVAL_MS"]
      merged = {
        sync: ENV.fetch("LITEBUCKET_SYNC_MODE", "batched").to_sym,
        flush_ms: (flush_raw && !flush_raw.strip.empty? ? flush_raw : "100").to_i,
        disk_cache_mb: ENV.fetch("LITEBUCKET_DISK_CACHE_MB", "64").to_i,
        compact_every: ENV.fetch("LITEBUCKET_COMPACT_EVERY", "16").to_i,
        retain_txids: ENV.fetch("LITEBUCKET_RETAIN_TXIDS", "32").to_i
      }
      if ENV["LITEBUCKET_WRITE_LEASE"] && !ENV["LITEBUCKET_WRITE_LEASE"].strip.empty?
        merged[:write_lease] = %w[1 true yes].include?(ENV["LITEBUCKET_WRITE_LEASE"].strip.downcase)
      end
      if ENV["LITEBUCKET_REFRESH_MS"] && !ENV["LITEBUCKET_REFRESH_MS"].strip.empty?
        merged[:refresh_ms] = ENV["LITEBUCKET_REFRESH_MS"].to_i
      end
      retain_hours_raw = ENV["LITEBUCKET_RETAIN_HOURS"] || ENV["S3LTX_RETAIN_HOURS"]
      if retain_hours_raw && !retain_hours_raw.strip.empty?
        merged[:retain_hours] = retain_hours_raw.to_i
      end
      if %w[1 true yes].include?(ENV["LITEBUCKET_DISK_CACHE_PERSISTENT"].to_s.strip.downcase)
        merged[:disk_cache_persistent] = true
      end
      if ENV["LITEBUCKET_PREFETCH"] && !ENV["LITEBUCKET_PREFETCH"].strip.empty?
        merged[:prefetch] = ENV["LITEBUCKET_PREFETCH"].strip
      end
      if ENV["LITEBUCKET_PREFETCH_MB"] && !ENV["LITEBUCKET_PREFETCH_MB"].strip.empty?
        merged[:prefetch_mb] = ENV["LITEBUCKET_PREFETCH_MB"].to_i
      end
      database_uri(prefix, **merged.merge(opts))
    end

    # 1-line `activerecord-tenanted` helper that switches from local SQLite to LiteBucket R2/S3
    # automatically whenever bucket env vars are present.
    def tenanted_database_uri_from_env(
      template = "tenants/%{tenant}/main",
      fallback: "storage/tenants/%{tenant}/main.sqlite3",
      per_tenant_key: true,
      **opts
    )
      return fallback unless bucket_configured?

      opts = opts.dup
      opts[:tenant_key_id] = "%{tenant}" if per_tenant_key && !opts.key?(:tenant_key_id)
      database_uri_from_env(template, fallback: fallback, **opts)
    end

    # Rails 8 Solid Queue URI helper (stores `queue` DB cleanly under `<app>/queue` in S3/R2).
    def queue_database_uri_from_env(
      prefix = default_sub_prefix("queue"),
      fallback: "storage/production_queue.sqlite3",
      **opts
    )
      database_uri_from_env(prefix, fallback: fallback, **opts)
    end

    # Rails 8 Solid Cable URI helper (stores `cable` DB cleanly under `<app>/cable` in S3/R2).
    def cable_database_uri_from_env(
      prefix = default_sub_prefix("cable"),
      fallback: "storage/production_cable.sqlite3",
      **opts
    )
      database_uri_from_env(prefix, fallback: fallback, **opts)
    end

    # Rails 8 Solid Cache URI helper (stores `cache` DB cleanly under `<app>/cache` in S3/R2).
    def cache_database_uri_from_env(
      prefix = default_sub_prefix("cache"),
      fallback: "storage/production_cache.sqlite3",
      **opts
    )
      database_uri_from_env(prefix, fallback: fallback, **opts)
    end

    # Return the last actionable thread-local error from `liblitebucket.so` (e.g., why SQLite
    # raised `SQLite3::CantOpenException`: wrong encryption key, 403 AccessDenied, missing env).
    def last_error
      return nil unless @loaded_path

      fn = fiddle_last_error_fn
      return nil unless fn

      read_c_string_from_fn(fn, initial_cap: 1024)
    rescue StandardError
      nil
    end

    # Live bucket self-test verifying `ensure_bucket`, `If-None-Match: *` 412 fencing, `If-Match`
    # CAS, Range 206 reads, DELETE, and live RTTs using the current environment credentials.
    # Returns a parsed Hash (`{"ok" => true, "put_rtt_ms" => ..., "range_rtt_ms" => ..., ...}`).
    def doctor
      register!(required: true)
      fn = fiddle_doctor_fn
      raise "liblitebucket does not export litebucket_doctor (upgrade liblitebucket.so)" unless fn

      raw = read_c_string_from_fn(fn, initial_cap: 4096)
      raise "LiteBucket.doctor returned empty output" if raw.nil? || raw.empty?

      JSON.parse(raw)
    end

    # Handle returned by `LiteBucket.start_replicator` for non-blocking Gear 1 (local WAL -> S3/R2)
    # replication. Runs on a dedicated Rust OS thread so Ruby's GVL and `Signal.trap` stay responsive.
    class ReplicatorHandle
      attr_reader :id

      def initialize(id)
        @id = id
        @stopped = false
      end

      def status
        return @final_status if @stopped

        LiteBucket.replicator_status(@id)
      end

      def running?
        st = status
        st && st["running"] == true
      end

      def finished?
        st = status
        st.nil? || st["finished"] == true
      end

      def waiting_for_lock?
        st = status
        st && st["waiting_for_lock"] == true
      end

      # Signal the background replicator to run its final zero-RPO WAL drain, release any held
      # `lock_file` (`flock`), join its Rust thread, and return the final status Hash.
      def stop!
        return @final_status if @stopped

        @stopped = true
        @final_status = LiteBucket.stop_replicator!(@id)
      end
    end

    # Start a non-blocking Gear 1 incremental WAL replicator (local SQLite -> S3/R2 LTX) on a
    # dedicated Rust thread inside `liblitebucket.so`.
    #
    # Supports explicit `dbs` (e.g. `[{ path: "storage/production.sqlite3", prefix: "v2/primary" }]`)
    # AND dynamic `tenants_dir` (`"storage/tenants"`) in one parallel pool, plus an optional
    # `lock_file` (`flock`) for zero-overlap Kamal container handoffs.
    def start_replicator(
      dbs: [],
      tenants_dir: nil,
      prefix_root: "tenants",
      per_tenant_key: false,
      lock_file: nil,
      interval_ms: 100,
      auto_restore: true,
      max_workers: 8,
      checkpoint_pages: nil,
      compact_every: nil,
      retain_txids: nil,
      retain_hours: nil,
      once: false
    )
      register!(required: true)
      fn = fiddle_replicate_start_fn
      raise "liblitebucket does not export litebucket_replicate_start (upgrade liblitebucket.so)" unless fn

      normalized_dbs = Array(dbs).map do |entry|
        case entry
        when Hash
          h = entry.transform_keys(&:to_s)
          {
            "path" => h.fetch("path").to_s,
            "prefix" => h.fetch("prefix").to_s,
            "tenant_key_id" => h["tenant_key_id"]&.to_s
          }.compact
        else
          raise ArgumentError, "each dbs entry must be a Hash with :path and :prefix"
        end
      end

      payload = {
        "dbs" => normalized_dbs,
        "tenants_dir" => tenants_dir&.to_s,
        "prefix_root" => prefix_root.to_s,
        "per_tenant_key" => !!per_tenant_key,
        "lock_file" => lock_file&.to_s,
        "interval_ms" => interval_ms.to_i,
        "auto_restore" => !!auto_restore,
        "max_workers" => max_workers.to_i,
        "checkpoint_pages" => checkpoint_pages&.to_i,
        "compact_every" => compact_every&.to_i,
        "retain_txids" => retain_txids&.to_i,
        "retain_hours" => retain_hours&.to_i,
        "once" => !!once
      }.compact

      json = JSON.generate(payload)
      err_buf = +"\0" * 1024
      id = fn.call(Fiddle::Pointer[json], Fiddle::Pointer[err_buf], err_buf.bytesize)
      if id <= 0
        msg = err_buf.split("\0", 2).first.to_s.strip
        raise "LiteBucket.start_replicator failed: #{msg.empty? ? 'unknown error' : msg}"
      end

      ReplicatorHandle.new(id)
    end

    # Return live status Hash for a running Gear 1 replicator handle ID.
    def replicator_status(handle_id)
      fn = fiddle_replicate_status_fn
      return nil unless fn

      raw = read_c_string_from_handle_fn(fn, handle_id.to_i, initial_cap: 2048)
      return nil if raw.nil? || raw.empty?

      JSON.parse(raw)
    end

    # Stop a running Gear 1 replicator handle, running its final WAL drain and releasing `lock_file`.
    def stop_replicator!(handle_id)
      fn = fiddle_replicate_stop_fn
      return nil unless fn

      raw = read_c_string_from_handle_fn(fn, handle_id.to_i, initial_cap: 2048)
      return nil if raw.nil? || raw.empty?

      JSON.parse(raw)
    end

    # Run Gear 1 incremental WAL replication in the foreground with clean Ruby `SIGTERM`/`SIGINT`
    # handling, guaranteed final WAL drain (`RPO = 0`), and `lock_file` release on exit.
    def replicate(**opts)
      handle = start_replicator(**opts)
      stop_requested = false
      prev_handlers = {}
      %w[TERM INT].each do |sig|
        prev_handlers[sig] = Signal.trap(sig) { stop_requested = true }
      end

      begin
        until stop_requested || handle.finished?
          sleep(0.05)
        end
      ensure
        prev_handlers.each do |sig, prev|
          Signal.trap(sig, prev) if prev
        rescue ArgumentError
          nil
        end
        final = handle.stop!
      end
      final
    end

    # Safe hook for clustered Puma (`before_fork { LiteBucket.before_fork! }`):
    # flushes all staged writes, releases distributed write leases, and disconnects ActiveRecord
    # pools BEFORE `fork()` so child workers never inherit stale handles or dead background threads.
    def before_fork!
      flushed = flush_all!
      ActiveRecord::Base.connection_handler.clear_all_connections!(:all) if defined?(ActiveRecord::Base)
      flushed
    end

    # Check whether a LiteBucket database exists under `prefix` in S3/R2 (using the warm shared
    # Rust HTTP/TLS pool) and prefetch `manifest.json` + `ltx/` listing for a zero-RTT handoff
    # into the immediately-following SQLite open.
    def prefix_exists?(prefix)
      register!(required: true)
      fn = fiddle_prefix_exists_fn
      raise "liblitebucket does not export litebucket_prefix_exists (upgrade liblitebucket.so)" unless fn

      rc = fn.call(Fiddle::Pointer[prefix.to_s])
      raise "LiteBucket.prefix_exists?(#{prefix.inspect}) failed (check S3/R2 credentials)" if rc < 0

      rc == 1
    end

    # Check whether a tenant database exists under `template` (default `"tenants/%{tenant}/main"`),
    # enforcing `sanitize_tenant_id` first and prefetching its Wave 1 index for zero-RTT open.
    def tenant_exists?(tenant, template: "tenants/%{tenant}/main")
      clean = sanitize_tenant_id(tenant)
      prefix_exists?(render_tenant_prefix(template, clean))
    end

    # Permanently shred every LTX, snapshot, manifest, and write-lock object under `prefix` in
    # S3/R2 (GDPR tenant offboarding). Returns the number of deleted objects.
    def shred_prefix!(prefix)
      register!(required: true)
      fn = fiddle_shred_prefix_fn
      raise "liblitebucket does not export litebucket_shred_prefix (upgrade liblitebucket.so)" unless fn

      deleted = fn.call(Fiddle::Pointer[prefix.to_s])
      raise "LiteBucket.shred_prefix!(#{prefix.inspect}) failed" if deleted < 0

      deleted
    end

    # GDPR-shred a tenant database under `template` (default `"tenants/%{tenant}/main"`),
    # enforcing `sanitize_tenant_id` first. Returns the number of deleted S3/R2 objects.
    def shred_tenant!(tenant, template: "tenants/%{tenant}/main")
      clean = sanitize_tenant_id(tenant)
      shred_prefix!(render_tenant_prefix(template, clean))
    end

    # Force an immediate S3/R2 durability barrier (`PRAGMA litebucket_flush`) on the given connection.
    def flush!(connection = default_connection)
      exec_pragma(connection, "PRAGMA litebucket_flush;")
    end

    # Flush staged writes for `prefix` (or all open DBs when `nil`) WITHOUT releasing the
    # active write lease. When `connection:` is supplied, executes `PRAGMA litebucket_flush;`
    # through `sqlite3` (which releases Ruby's GVL during S3 I/O!).
    def flush_staged!(prefix = nil, connection: nil)
      return nil unless @loaded

      if connection
        exec_pragma(connection, "PRAGMA litebucket_flush;")
        return 0
      end

      fn = fiddle_flush_staged_fn
      return nil unless fn

      ptr = prefix ? Fiddle::Pointer[prefix.to_s] : Fiddle::NULL
      txid = fn.call(ptr)
      txid >= 0 ? txid : nil
    rescue StandardError
      nil
    end

    # Synchronously catch up open read-replica DB(s) matching `prefix` (or all open DBs when `nil`)
    # from S3/R2 so immediately-following reads see remote commits (read-your-writes after
    # horizontal write forwarding!). Pass `connection:` to execute via GVL-releasing SQLite PRAGMA.
    def catch_up_prefix!(prefix = nil, connection: nil)
      return nil unless @loaded

      if connection
        exec_pragma(connection, "PRAGMA litebucket_catch_up;")
        return 0
      end

      fn = fiddle_catch_up_prefix_fn
      return nil unless fn

      ptr = prefix ? Fiddle::Pointer[prefix.to_s] : Fiddle::NULL
      txid = fn.call(ptr)
      txid >= 0 ? txid : nil
    rescue StandardError
      nil
    end

    # Return the highest effective `txid` (including staged/in-flight batched commits) for open
    # DB(s) matching `prefix` (or all open DBs when `nil`), or `nil` if no matching DB is open.
    def effective_txid(prefix = nil)
      return nil unless @loaded

      fn = fiddle_effective_txid_fn
      return nil unless fn

      ptr = prefix ? Fiddle::Pointer[prefix.to_s] : Fiddle::NULL
      txid = fn.call(ptr)
      txid >= 0 ? txid : nil
    rescue StandardError
      nil
    end

    # Ensure open read-replica DB(s) matching `prefix` (or all open DBs when `nil`) are caught up
    # to at least `target_txid`, waiting up to `max_wait_ms` (default 500 ms) for Primary's
    # background batched flush to land in S3/R2. Fast-paths in ~50 ns with 0 S3 calls when warm.
    def catch_up_to_txid!(prefix, target_txid, max_wait_ms: 500)
      return nil unless @loaded

      fn = fiddle_catch_up_to_txid_fn
      return catch_up_prefix!(prefix) unless fn

      ptr = prefix ? Fiddle::Pointer[prefix.to_s] : Fiddle::NULL
      txid = fn.call(ptr, target_txid.to_i, max_wait_ms.to_i)
      txid >= 0 ? txid : nil
    rescue StandardError
      nil
    end

    # Returns `true` once `begin_shutdown_drain!` has been called (SIGTERM / worker shutdown).
    # Wire into `/up` or `/ready` health checks so load balancers drain traffic cleanly.
    def draining?
      return false unless @loaded

      fn = fiddle_is_draining_fn
      return false unless fn

      fn.call == 1
    rescue StandardError
      false
    end

    # Engage the process-wide `DRAINING` write barrier (promoting any late in-flight batched
    # commits to synchronous S3/R2 flushes) and drain all open DBs + release write leases in
    # parallel (up to 16 concurrent HTTP/2 workers). Falls back to `flush_all!` on older `.so`.
    def begin_shutdown_drain!
      return 0 unless @loaded

      if (fn = fiddle_begin_shutdown_drain_fn)
        return fn.call
      end

      flush_all!
    rescue StandardError
      flush_all!
    end

    # Flush all open LiteBucket DBs in-process AND release distributed write leases cleanly
    # (safe for at_exit / SIGTERM). Falls back to per-pool `PRAGMA litebucket_flush;` when
    # running against an older `liblitebucket.so` without `litebucket_flush_all`.
    def flush_all!
      return 0 unless @loaded

      if (fn = fiddle_flush_all_fn)
        return fn.call
      end

      flush_all_active_record_via_pragma!
    rescue StandardError
      flush_all_active_record_via_pragma!
    end

    # Flush all active ActiveRecord connections using the `litebucket` VFS (safe for at_exit / SIGTERM).
    def flush_all_active_record!
      return 0 unless @loaded

      if (fn = fiddle_flush_all_fn)
        return fn.call
      end

      flush_all_active_record_via_pragma!
    rescue StandardError
      flush_all_active_record_via_pragma!
    end

    # Trigger snapshot compaction + LTX garbage collection (`PRAGMA litebucket_compact`).
    def compact!(connection = default_connection)
      exec_pragma(connection, "PRAGMA litebucket_compact;")
    end

    # Fast (~50 ns) C-ABI lookup into `liblitebucket.so`: returns the private LAN URL of the
    # peer replica currently holding `write_lock.json`, or nil when this process owns writes locally.
    def write_owner_addr(prefix = nil)
      return nil unless @loaded_path

      fn = fiddle_write_owner_fn
      return nil unless fn

      buf = +"\0" * 512
      prefix_arg = prefix ? Fiddle::Pointer[prefix.to_s] : Fiddle::NULL
      n = fn.call(prefix_arg, buf, buf.bytesize)
      n > 0 ? buf.byteslice(0, n) : nil
    rescue StandardError
      nil
    end

    # Like `write_owner_addr`, but when `prefix` is not yet open locally (cold multi-tenant DB)
    # and `LITEBUCKET_ADVERTISE_ADDR` is configured, performs a cached (3s TTL) `write_lock.json`
    # probe via the shared HTTP/2 S3 client to prevent multi-tenant lease ping-pong.
    # Completely inert (returns `nil`) when `LITEBUCKET_ADVERTISE_ADDR` is unset.
    def write_owner_addr_or_probe(prefix)
      return nil unless @loaded_path && prefix && !prefix.to_s.empty?

      fn = fiddle_write_owner_or_probe_fn
      return write_owner_addr(prefix) unless fn

      buf = +"\0" * 512
      n = fn.call(Fiddle::Pointer[prefix.to_s], buf, buf.bytesize)
      n > 0 ? buf.byteslice(0, n) : nil
    rescue StandardError
      nil
    end

    # Evict the 3s cached cold-tenant write-owner entry for `prefix` after a dead-peer connect error.
    def invalidate_cached_owner(prefix)
      return nil unless @loaded_path && prefix && !prefix.to_s.empty?

      fn = fiddle_invalidate_cached_owner_fn
      fn&.call(Fiddle::Pointer[prefix.to_s])
      nil
    rescue StandardError
      nil
    end

    # Render Prometheus metrics (`text/plain; version=0.0.4`) for all open LiteBucket DBs in-process.
    def prometheus_metrics
      return "" unless @loaded_path

      fn = fiddle_metrics_fn
      return "" unless fn

      cap = 16_384
      2.times do
        buf = +"\0" * cap
        n = fn.call(buf, cap)
        return buf.byteslice(0, n) if n >= 0

        cap = (-n) + 16
      end
      ""
    rescue StandardError
      ""
    end

    # Execute a block inside a transaction and immediately flush to S3/R2 before returning
    # (gives RPO = 0 on critical operations like checkout/billing while keeping batched speed everywhere else!).
    # Skips the R2 flush automatically if the transaction rolls back (e.g. `raise ActiveRecord::Rollback`).
    def with_durable_commit(model_or_connection = nil, &block)
      if defined?(ActiveRecord::Base) && (model_or_connection.nil? || model_or_connection.respond_to?(:transaction))
        target = model_or_connection || ActiveRecord::Base
        committed = false
        result = target.transaction do
          val = block.call
          committed = true
          val
        end
        flush!(target.connection) if committed
        result
      else
        conn = model_or_connection || default_connection
        result = yield conn
        flush!(conn)
        result
      end
    end

    # Multi-writer optimistic concurrency helper for `sync: :strict` (ideal for Kamal rolling
    # overlaps and multi-replica Rails deployments): catches SQLite BUSY / 412 fencing conflicts,
    # runs `PRAGMA litebucket_catch_up;`, and retries cleanly with brief backoff.
    def with_retry(max_retries: 6, connection: nil)
      attempt = 0
      begin
        yield
      rescue StandardError => e
        msg = e.message.to_s.downcase
        retryable = e.is_a?(SQLite3::BusyException) ||
                    msg.include?("database is locked") ||
                    msg.include?("busy") ||
                    msg.include?("412")
        raise unless retryable && attempt < max_retries

        attempt += 1
        conn = connection || (defined?(ActiveRecord::Base) ? ActiveRecord::Base.connection : nil)
        exec_pragma(conn, "PRAGMA litebucket_catch_up;") if conn
        sleep(0.015 * attempt)
        retry
      end
    end

    private

    def fiddle_handle
      return nil unless defined?(Fiddle)

      @fiddle_handle ||= Fiddle.dlopen(@loaded_path)
    end

    def fiddle_write_owner_fn
      return nil unless fiddle_handle

      @fiddle_write_owner_fn ||= Fiddle::Function.new(
        fiddle_handle["litebucket_write_owner_addr"],
        [Fiddle::TYPE_VOIDP, Fiddle::TYPE_VOIDP, Fiddle::TYPE_SIZE_T],
        Fiddle::TYPE_SSIZE_T
      )
    end

    def fiddle_metrics_fn
      return nil unless fiddle_handle

      @fiddle_metrics_fn ||= Fiddle::Function.new(
        fiddle_handle["litebucket_prometheus_metrics"],
        [Fiddle::TYPE_VOIDP, Fiddle::TYPE_SIZE_T],
        Fiddle::TYPE_SSIZE_T
      )
    end

    def fiddle_flush_all_fn
      return @fiddle_flush_all_fn if defined?(@fiddle_flush_all_fn)

      @fiddle_flush_all_fn = begin
        return nil unless fiddle_handle

        sym = fiddle_handle["litebucket_flush_all"]
        Fiddle::Function.new(sym, [], Fiddle::TYPE_SIZE_T)
      rescue StandardError
        nil
      end
    end

    def fiddle_prefix_exists_fn
      return @fiddle_prefix_exists_fn if defined?(@fiddle_prefix_exists_fn)

      @fiddle_prefix_exists_fn = begin
        return nil unless fiddle_handle

        sym = fiddle_handle["litebucket_prefix_exists"]
        Fiddle::Function.new(sym, [Fiddle::TYPE_VOIDP], Fiddle::TYPE_INT)
      rescue StandardError
        nil
      end
    end

    def fiddle_shred_prefix_fn
      return @fiddle_shred_prefix_fn if defined?(@fiddle_shred_prefix_fn)

      @fiddle_shred_prefix_fn = begin
        return nil unless fiddle_handle

        sym = fiddle_handle["litebucket_shred_prefix"]
        Fiddle::Function.new(sym, [Fiddle::TYPE_VOIDP], Fiddle::TYPE_SSIZE_T)
      rescue StandardError
        nil
      end
    end

    def fiddle_flush_staged_fn
      return @fiddle_flush_staged_fn if defined?(@fiddle_flush_staged_fn)

      @fiddle_flush_staged_fn = begin
        return nil unless fiddle_handle

        sym = fiddle_handle["litebucket_flush_staged"]
        Fiddle::Function.new(sym, [Fiddle::TYPE_VOIDP], Fiddle::TYPE_LONG_LONG)
      rescue StandardError
        nil
      end
    end

    def fiddle_catch_up_prefix_fn
      return @fiddle_catch_up_prefix_fn if defined?(@fiddle_catch_up_prefix_fn)

      @fiddle_catch_up_prefix_fn = begin
        return nil unless fiddle_handle

        sym = fiddle_handle["litebucket_catch_up_prefix"]
        Fiddle::Function.new(sym, [Fiddle::TYPE_VOIDP], Fiddle::TYPE_LONG_LONG)
      rescue StandardError
        nil
      end
    end

    def fiddle_last_error_fn
      return @fiddle_last_error_fn if defined?(@fiddle_last_error_fn)

      @fiddle_last_error_fn = begin
        return nil unless fiddle_handle

        sym = fiddle_handle["litebucket_last_error"]
        Fiddle::Function.new(sym, [Fiddle::TYPE_VOIDP, Fiddle::TYPE_SIZE_T], Fiddle::TYPE_SSIZE_T)
      rescue StandardError
        nil
      end
    end

    def fiddle_doctor_fn
      return @fiddle_doctor_fn if defined?(@fiddle_doctor_fn)

      @fiddle_doctor_fn = begin
        return nil unless fiddle_handle

        sym = fiddle_handle["litebucket_doctor"]
        Fiddle::Function.new(sym, [Fiddle::TYPE_VOIDP, Fiddle::TYPE_SIZE_T], Fiddle::TYPE_SSIZE_T)
      rescue StandardError
        nil
      end
    end

    def fiddle_begin_shutdown_drain_fn
      return @fiddle_begin_shutdown_drain_fn if defined?(@fiddle_begin_shutdown_drain_fn)

      @fiddle_begin_shutdown_drain_fn = begin
        return nil unless fiddle_handle

        sym = fiddle_handle["litebucket_begin_shutdown_drain"]
        Fiddle::Function.new(sym, [], Fiddle::TYPE_SIZE_T)
      rescue StandardError
        nil
      end
    end

    def fiddle_is_draining_fn
      return @fiddle_is_draining_fn if defined?(@fiddle_is_draining_fn)

      @fiddle_is_draining_fn = begin
        return nil unless fiddle_handle

        sym = fiddle_handle["litebucket_is_draining"]
        Fiddle::Function.new(sym, [], Fiddle::TYPE_INT)
      rescue StandardError
        nil
      end
    end

    def fiddle_effective_txid_fn
      return @fiddle_effective_txid_fn if defined?(@fiddle_effective_txid_fn)

      @fiddle_effective_txid_fn = begin
        return nil unless fiddle_handle

        sym = fiddle_handle["litebucket_effective_txid"]
        Fiddle::Function.new(sym, [Fiddle::TYPE_VOIDP], Fiddle::TYPE_LONG_LONG)
      rescue StandardError
        nil
      end
    end

    def fiddle_catch_up_to_txid_fn
      return @fiddle_catch_up_to_txid_fn if defined?(@fiddle_catch_up_to_txid_fn)

      @fiddle_catch_up_to_txid_fn = begin
        return nil unless fiddle_handle

        sym = fiddle_handle["litebucket_catch_up_to_txid"]
        Fiddle::Function.new(
          sym,
          [Fiddle::TYPE_VOIDP, Fiddle::TYPE_LONG_LONG, Fiddle::TYPE_LONG_LONG],
          Fiddle::TYPE_LONG_LONG
        )
      rescue StandardError
        nil
      end
    end

    def fiddle_write_owner_or_probe_fn
      return @fiddle_write_owner_or_probe_fn if defined?(@fiddle_write_owner_or_probe_fn)

      @fiddle_write_owner_or_probe_fn = begin
        return nil unless fiddle_handle

        sym = fiddle_handle["litebucket_write_owner_addr_or_probe"]
        Fiddle::Function.new(
          sym,
          [Fiddle::TYPE_VOIDP, Fiddle::TYPE_VOIDP, Fiddle::TYPE_SIZE_T],
          Fiddle::TYPE_SSIZE_T
        )
      rescue StandardError
        nil
      end
    end

    def fiddle_invalidate_cached_owner_fn
      return @fiddle_invalidate_cached_owner_fn if defined?(@fiddle_invalidate_cached_owner_fn)

      @fiddle_invalidate_cached_owner_fn = begin
        return nil unless fiddle_handle

        sym = fiddle_handle["litebucket_invalidate_cached_owner"]
        Fiddle::Function.new(sym, [Fiddle::TYPE_VOIDP], Fiddle::TYPE_VOID)
      rescue StandardError
        nil
      end
    end

    def fiddle_replicate_start_fn
      return @fiddle_replicate_start_fn if defined?(@fiddle_replicate_start_fn)

      @fiddle_replicate_start_fn = begin
        return nil unless fiddle_handle

        sym = fiddle_handle["litebucket_replicate_start"]
        Fiddle::Function.new(
          sym,
          [Fiddle::TYPE_VOIDP, Fiddle::TYPE_VOIDP, Fiddle::TYPE_SIZE_T],
          Fiddle::TYPE_LONG_LONG
        )
      rescue StandardError
        nil
      end
    end

    def fiddle_replicate_status_fn
      return @fiddle_replicate_status_fn if defined?(@fiddle_replicate_status_fn)

      @fiddle_replicate_status_fn = begin
        return nil unless fiddle_handle

        sym = fiddle_handle["litebucket_replicate_status"]
        Fiddle::Function.new(
          sym,
          [Fiddle::TYPE_LONG_LONG, Fiddle::TYPE_VOIDP, Fiddle::TYPE_SIZE_T],
          Fiddle::TYPE_SSIZE_T
        )
      rescue StandardError
        nil
      end
    end

    def fiddle_replicate_stop_fn
      return @fiddle_replicate_stop_fn if defined?(@fiddle_replicate_stop_fn)

      @fiddle_replicate_stop_fn = begin
        return nil unless fiddle_handle

        sym = fiddle_handle["litebucket_replicate_stop"]
        Fiddle::Function.new(
          sym,
          [Fiddle::TYPE_LONG_LONG, Fiddle::TYPE_VOIDP, Fiddle::TYPE_SIZE_T],
          Fiddle::TYPE_SSIZE_T
        )
      rescue StandardError
        nil
      end
    end

    def read_c_string_from_handle_fn(fn, handle_id, initial_cap: 1024)
      buf = +"\0" * initial_cap
      len = fn.call(handle_id, Fiddle::Pointer[buf], buf.bytesize)
      return nil if len == -1

      if len < 0
        buf = +"\0" * (-len + 1)
        len = fn.call(handle_id, Fiddle::Pointer[buf], buf.bytesize)
      end
      return nil if len <= 0

      buf.byteslice(0, len)
    end

    def read_c_string_from_fn(fn, initial_cap: 1024)
      buf = +"\0" * initial_cap
      len = fn.call(Fiddle::Pointer[buf], buf.bytesize)
      if len < 0
        buf = +"\0" * (-len + 1)
        len = fn.call(Fiddle::Pointer[buf], buf.bytesize)
      end
      return nil if len <= 0

      buf.byteslice(0, len)
    end

    def default_sub_prefix(suffix)
      base = ENV.fetch("LITEBUCKET_PREFIX", "app/primary").to_s.strip
      base = "app/primary" if base.empty?
      root = base.sub(%r{/primary\z}, "")
      "#{root}/#{suffix}"
    end

    def render_tenant_prefix(template, clean_tenant)
      unless template.include?("%{tenant}") || template.include?("{tenant}")
        raise ArgumentError, "tenant prefix template must include `%{tenant}` or `{tenant}`"
      end

      template.gsub("%{tenant}", clean_tenant).gsub("{tenant}", clean_tenant)
    end

    def flush_all_active_record_via_pragma!
      return 0 unless defined?(ActiveRecord::Base) && @loaded

      flushed = 0
      ActiveRecord::Base.connection_handler.each_connection_pool do |pool|
        db_name = pool.db_config.database.to_s
        next unless db_name.include?("vfs=litebucket")

        pool.with_connection do |conn|
          conn.execute("PRAGMA litebucket_flush;")
          flushed += 1
        end
      rescue StandardError
        nil
      end
      flushed
    end

    def default_connection
      raise "No connection supplied and ActiveRecord::Base is not loaded" unless defined?(ActiveRecord::Base)

      ActiveRecord::Base.connection
    end

    def exec_pragma(connection, sql)
      if connection.respond_to?(:execute)
        connection.execute(sql)
      else
        raise ArgumentError, "unsupported connection object: #{connection.class}"
      end
    end
  end
end

require_relative "litebucket/railtie" if defined?(Rails::Railtie)
