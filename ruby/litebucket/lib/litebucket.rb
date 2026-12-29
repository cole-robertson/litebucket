require "json"
require "rbconfig"
require "sqlite3"
require_relative "litebucket/version"
require_relative "litebucket/native_abi"
require_relative "litebucket/write_forwarding_middleware"
require_relative "litebucket/metrics_endpoint"
require_relative "litebucket/durable_commits"
require_relative "litebucket/cut_off_statements"
require_relative "litebucket/waits_outside"
require_relative "litebucket/local_repo"
require_relative "litebucket/overlay"

module LiteBucket
  DEFAULT_SEARCH_PATHS = [
    "/usr/local/lib/liblitebucket.so",
    "/usr/local/lib/liblitebucket.dylib",
    "/usr/lib/liblitebucket.so"
  ].freeze

  BUCKET_ENV_KEYS = %w[
    LITEBUCKET_BUCKET
    S3_BUCKET
    LITESTREAM_BUCKET
    LITESTREAM_REPLICA_BUCKET
    FILESYSTEM_BUCKET
    AWS_BUCKET
  ].freeze

  # A flush found that a commit is gone, because another writer took over. It can be any commit of the
  # connection since its last flush. The last one may be safe, so check before you write it again.
  class LostCommitError < StandardError; end

  # `shred_tenant!` found nothing under exactly this name: it was deleted already, or never there.
  class TenantNotFoundError < StandardError; end

  # v0.8.1 and older had this checkpoint or sandbox at another place, `older`. `deleted`: how many objects have been deleted at the new one.
  class CheckpointMovedError < StandardError
    attr_reader :older, :deleted

    def initialize(name, older, deleted = nil)
      @older, @deleted = older, deleted
      done, more = deleted ? ["#{deleted} objects were deleted under", "delete them, too"] : ["nothing is saved under", "copy them: LiteBucket.branch(from: #{older.inspect}, to: #{name.inspect}, copy: true). If they are another id's, LiteBucket.database_uri begins a new one"]
      super("#{done} #{name.inspect}. But v0.8.1 and older had it at #{older.inspect}, and something is still there. Several ids could have the same name there, so " \
            "look whose rows they are. Never let your app do this by itself for an id that somebody else has chosen. If they are its own, #{more}")
    end
  end

  # Python and Node make such names. In front of the hash stands the one that Python gave it up to v0.8.1.
  MOVED = %r{\A(.*/(?:checkpoints|sandboxes)/[^/]+)\.id-[0-9a-f]{32}\z}m
  private_constant :MOVED

  # What the library takes for a file.
  FILE_ENDING = /\.(db|sqlite3?)\z/i

  # LiteBucket keeps files of its own under these names below a database. S3 compares exactly, and above the first part there is never
  # a database. `x/branches/name` stays allowed: our playground makes such names.
  OUR_FOLDERS = %w[ltx snapshots].freeze
  OVERLAY_PINS = "_litebucket_overlay_pins"

  # A placeholder for `format`: what stands in it, and what ends it. `%%` is none.
  PLACEHOLDER = /%(?:%|((?:[ #+\-.*$\d]|<[^>]*>)+)([%{]?))/
  private_constant :PLACEHOLDER

  # A name that no customer chooses, because it stands in config/database.yml.
  Trusted = Class.new(String)
  private_constant :Trusted

  @loaded = false
  @loaded_path = nil
  @raw_database_url = nil

  class << self
    attr_reader :loaded_path, :raw_database_url

    def loaded?
      @loaded
    end

    # Return trimmed non-empty ENV value, or `nil` when unset or blank/whitespace.
    def env_present(key)
      v = ENV[key]
      return nil if v.nil?

      trimmed = v.to_s.strip
      trimmed.empty? ? nil : trimmed
    end

    def truthy_env?(key)
      truthy_value?(env_present(key))
    end

    # The same words as in `settings.rs`. nil: neither.
    def yes_or_no(val)
      case val.to_s.strip.downcase
      when "1", "true", "yes", "y", "on", "enabled" then true
      when "0", "false", "no", "n", "off", "disabled" then false
      end
    end

    def dummy_build?
      !env_present("SECRET_KEY_BASE_DUMMY").nil?
    end

    def default_prefix_from_env(fallback = "app/primary")
      env_present("LITEBUCKET_PREFIX") || env_present("S3_PREFIX") || fallback
    end

    # The one that the library asks for the name of a database.
    def the_variable = %w[LITEBUCKET_PREFIX S3_PREFIX].find { |key| env_present(key) }
    private :the_variable

    # For the functions in which an empty name has always meant that none is given.
    def given?(name) = !name.to_s.b.strip.empty?
    private :given?

    # A name in an error. S3 takes no key with more than 1,024 bytes, so nothing is lost if a line for a longer name is no use. An address
    # can have a password in it, and errors end up in logs.
    def shown(name, most = 1024)
      name = name.sub(%r{://.*}m, "://...").gsub(%r{(\A|/)([^/:]*):[^/]*@}) { "#{$1}#{$2}:...@" } if name.valid_encoding?
      name.size > most ? "#{name[0, most].inspect}... (#{name.size} characters)" : name.inspect
    end
    private :shown

    # What the library makes of a name in an address.
    def same_name(name) = name.split("/").reject { |part| ["", "."].include?(part) }.join("/")

    # Only for LiteBucket's own tools: it lets every name through. A name that no customer chooses, from config/database.yml, a variable or
    # the command line, goes to the library as it is. The functions that end in `_from_env` have always taken a space off
    # (`spaces: false`), and a template hasn't.
    def as_it_is(name, spaces: true) # :nodoc:
      name = name.to_s
      return name unless name.valid_encoding?

      Trusted.new(spaces ? name : name.strip)
    end

    # Whoever runs the app writes these variables. A value that is passed on as a whole means the same database as it always has.
    def trusted?(name)
      name.is_a?(Trusted) || (given?(name) && %w[DATABASE_URL LITEBUCKET_PREFIX S3_PREFIX].any? { |key| ENV[key]&.b == name.to_s.b })
    end
    private :trusted?

    # The folder with LiteBucket's own files in which a database of this name would be.
    def our_folder(name)
      parts = name.split("/")
      return OVERLAY_PINS if parts.first == OVERLAY_PINS

      at = parts.each_index.find { |i| i.positive? && (OUR_FOLDERS.include?(parts[i]) || (parts[i] == "branches" && i == parts.size - 1)) }
      parts[0..at].join("/") if at
    end
    private :our_folder

    # The name that the library makes of it, without a slash too many. For whoever only looks up the owner of a database: nothing is opened
    # with it, and the app may have built its address by hand.
    def librarys_name(given)
      name = given.to_s
      check_name!(name.valid_encoding? ? same_name(name) : name, value: given)
    end

    # The one check for the name of a database. Every function that takes one comes here before it does anything. A name is taken
    # exactly as it is, or refused. A space at either end is a part of it, except where it was taken off until now (`spaces: false`).
    #
    # `variable`: for an address, if LITEBUCKET_PREFIX or S3_PREFIX is set. The library takes a name that ends like a file, or begins
    # with `./`, for the database in it. `opens`: a database is opened or made there. `address`: a part that is `.` is left out there.
    #
    # What no customer chooses goes to the library exactly as it always has, so it can't move. Not where something is deleted or replaced
    # (`trust: false`): there, a name with an empty part of its own can be the same text by chance.
    def check_name!(given, value: given, variable: nil, spaces: true, opens: false, deletes: false, trust: !deletes, address: false)
      name = given.to_s
      name = [Encoding::BINARY, Encoding::US_ASCII, Encoding::UTF_8].include?(name.encoding) ? name.b.force_encoding("UTF-8") : name.encode("UTF-8")
      valid = name.valid_encoding?
      if trust && valid && trusted?(value)
        # A template that means the variable's database would mean the same one for all customers.
        for_all = variable && name.include?("%{tenant}") && (name.start_with?("./") || name.match?(FILE_ENDING))
        return spaces ? name : name.strip unless for_all || (opens && our_folder(same_name(name)))
      end
      if name.bytesize > 1024
        raise ArgumentError, "invalid LiteBucket prefix #{shown(name, 200)}: it has #{name.bytesize} bytes, and S3 takes no key with more than 1,024. " \
                             "If a customer or somebody else has chosen it, refuse it, and don't change it"
      end
      parts = valid ? name.split("/", -1) : []
      same = valid ? same_name(name) : ""
      others = variable && same.b != same_name(ENV[variable].strip).b
      why = if !valid
              "it isn't valid text. It was cut in the middle of a character, or it isn't UTF-8."
            elsif name.strip.empty?
              "it's empty. Perhaps a variable isn't set."
            elsif name.include?("://")
              line = if others && (name.start_with?("./") || name.match?(FILE_ENDING)) then " While #{variable} is set, it has always opened the database in #{variable}."
                     elsif address && !parts.include?("..") then " With one slash there, it's the same database as until now."
                     elsif name.start_with?("litebucket://") then " The name in it is #{shown(same_name(name.delete_prefix("litebucket://").split("?").first.to_s))}."
                     end
              "it's an address, and not the name of a database.#{line}"
            elsif name.match?(/[[:cntrl:]]/)
              "it has a line break or another control character. If it comes from a file, take that off where you read it, with .strip."
            elsif others && (name.start_with?("./") || name.match?(FILE_ENDING))
              its = ENV[variable]
              text = its.strip
              line = "ENV.fetch(#{variable.inspect}, #{shown(same)})"
              line = same_name(text) == text ? "ENV[#{variable.inspect}]&.strip || #{shown(same)}" : shown(same_name(text)) if its != text
              line = '"default"' if same_name(text).empty?
              if name.include?("%{tenant}")
                "#{variable} is set, and then a name that ends like a file (.db, .sqlite, .sqlite3) opens the database in #{variable}. So this template " \
                "has meant one and the same database for every customer. To go on with that one, write LiteBucket.database_uri(#{line.sub(/\((".*?"), .*\)\z/, '(\1)')}) " \
                "instead of the template, and take `tenanted` out of config/database.yml and the model. To give each customer a database of their own, " \
                "take the ending off: they begin empty."
              else
                "#{variable} is set, and then a name that ends like a file (.db, .sqlite, .sqlite3) or begins with ./ opens the database in " \
                "#{variable}, not one that is called like that. To go on with that one, write #{line}."
              end
            elsif parts.intersect?(["", ".", ".."])
              line = " Without that, it's #{shown(same)}, the same database." unless same.empty? || parts.intersect?(address ? [".."] : [".", ".."])
              line = " It's the database #{shown(same)}, but while #{variable} is set, no address can mean that one. Copy it to another name, with the same " \
                     "encryption variables: LiteBucket.branch(from: #{shown(same)}, to: \"another/name\", copy: true)." if line && others && same.match?(FILE_ENDING)
              "it begins or ends with a slash, or it has a part that is empty, `.` or `..` (path traversal).#{line}"
            elsif !spaces && name != name.strip
              "it begins or ends with a space. If it comes from a file, take that off where you read it, with .strip. Without that, it's " \
              "#{shown(name.strip)}, the same database."
            elsif name.include?("\\")
              'it has a "\\".'
            end
      if !why && opens && (ours = our_folder(name))
        raise ArgumentError, "invalid LiteBucket prefix #{shown(name, 200)}: LiteBucket keeps files of its own under #{shown(ours, 200)}, so a database needs another " \
                             "name. If there is one already, copy it, with the same encryption variables: LiteBucket.branch(from: #{shown(name)}, " \
                             "to: \"another/name\", copy: true). If its address has a tenant_key_id, set LITEBUCKET_TENANT_KEY_ID to it for that"
      end
      if !why && deletes && parts.size > 1 && [*OUR_FOLDERS, "branches"].include?(parts.last)
        raise ArgumentError, "invalid LiteBucket prefix #{shown(name, 200)}: nothing was deleted. LiteBucket keeps files of the database " \
                             "#{shown(parts[..-2].join("/"), 200)} there, and they would be deleted, too. A later version can delete only the database with this name"
      end
      return name unless why

      raise ArgumentError, "invalid LiteBucket prefix #{shown(name, 200)}: #{why} If a customer or somebody else has chosen it, refuse it, and don't change it"
    end

    # Normalized `<cpu>-<os>` directory name used for bundled platform-native gems
    # (e.g. `x86_64-linux`, `x86_64-linux-musl`, `aarch64-linux`, `arm64-darwin`, `x86_64-darwin`).
    def native_platform_dir(host_cpu: RbConfig::CONFIG["host_cpu"], host_os: RbConfig::CONFIG["host_os"])
      cpu = normalized_host_cpu(host_cpu, host_os)
      os_str = host_os.to_s.downcase
      os = case os_str
           when /darwin/ then "darwin"
           when /linux.*musl/ then "linux-musl"
           when /linux/ then "linux"
           else os_str
           end
      "#{cpu}-#{os}"
    end

    # Candidate platform directories in priority order for bundled native gem lookup.
    # Matches `-gnu` and `-musl` RubyGems platform builds without cross-loading incompatible libc binaries.
    def native_platform_dirs(host_cpu: RbConfig::CONFIG["host_cpu"], host_os: RbConfig::CONFIG["host_os"])
      cpu = normalized_host_cpu(host_cpu, host_os)
      os_str = host_os.to_s.downcase
      if os_str.include?("linux")
        if os_str.include?("musl")
          ["#{cpu}-linux-musl", "#{cpu}-linux"]
        else
          ["#{cpu}-linux-gnu", "#{cpu}-linux"]
        end
      else
        [native_platform_dir(host_cpu: host_cpu, host_os: host_os)]
      end
    end

    def native_lib_filename(host_os: RbConfig::CONFIG["host_os"])
      host_os.to_s.downcase.include?("darwin") ? "liblitebucket.dylib" : "liblitebucket.so"
    end

    # Path to the prebuilt liblitebucket shared library bundled inside a platform-native gem.
    def bundled_extension_path(
      root: File.expand_path("litebucket/native", __dir__),
      host_cpu: RbConfig::CONFIG["host_cpu"],
      host_os: RbConfig::CONFIG["host_os"]
    )
      lib_name = native_lib_filename(host_os: host_os)
      native_platform_dirs(host_cpu: host_cpu, host_os: host_os).each do |dir_name|
        plat_path = File.join(root, dir_name, lib_name)
        return plat_path if File.exist?(plat_path)
      end

      flat_path = File.join(root, lib_name)
      return flat_path if File.exist?(flat_path)

      nil
    end

    # Locate liblitebucket shared library in priority order:
    #   1. Explicit path argument
    #   2. ENV["LITEBUCKET_EXT_PATH"]
    #   3. Prebuilt native binary bundled inside this platform gem (zero-Dockerfile!)
    #   4. Standard system install paths (/usr/local/lib/liblitebucket.so, etc.)
    def resolve_extension_path(explicit_path = nil)
      candidates = [
        present_value(explicit_path),
        env_present("LITEBUCKET_EXT_PATH"),
        bundled_extension_path
      ].compact + DEFAULT_SEARCH_PATHS
      candidates.find { |p| File.exist?(p) }
    end

    # True when `url` starts with `litebucket://` (case-insensitive).
    def litebucket_url_scheme?(url)
      raw = url.to_s.strip
      raw.length >= 13 && raw[0, 13].downcase == "litebucket://"
    end

    # Parse a standard `litebucket://<prefix>[?sync=strict&...]` URL into `[prefix, params_hash]`.
    # Returns `nil` if `url` does not start with `litebucket://` or contains invalid traversal,
    # fragments (`#`), query/matrix delimiters (`;`, `&`), disallowed `%` escapes, or whitespace.
    # Preserves `%{tenant}` placeholders for `activerecord-tenanted` templates.
    def parse_url(url)
      raw = url.to_s.strip
      return nil unless litebucket_url_scheme?(raw)
      return nil if raw.include?("#") || raw.match?(/[\x00-\x1f\x7f\s]/)

      rest = raw[13..]
      raw_prefix, raw_query = rest.split("?", 2)
      return nil if raw_prefix.nil?

      prefix = raw_prefix.gsub(%r{\A/+|/+\z}, "")
      prefix_check = prefix.gsub("%{tenant}", "tenant")
      return nil if prefix.empty? || prefix_check.match?(/[\0\\#;&%\s]/)
      return nil if prefix.split("/", -1).any? { |seg| seg.empty? || seg == "." || seg == ".." }

      params = {}
      if raw_query && !raw_query.empty?
        return nil if raw_query.include?("?")

        raw_query.split("&").each do |pair|
          next if pair.empty?

          k, v = pair.split("=", 2)
          k_clean = k.to_s.strip.downcase
          next if k_clean.empty?
          return nil if k_clean.match?(/[\0\\#;&%\s]/)

          val = (v.nil? ? "1" : v).strip
          val_check = val.gsub("%{tenant}", "tenant")
          return nil if val_check.match?(/[\0\\#;&%\s]/)

          return nil if params.key?(k_clean) && %w[overlay overlay_create base txid pin_txid at].include?(k_clean)

          params[k_clean] = val
        end
      end
      [prefix, params]
    end

    # Preserve the exact overlay pin. Never drop it while normalizing a Rails URL.
    def overlay_uri(prefix, params)
      allowed = %w[overlay overlay_create at txid pin_txid base]
      unless params["overlay"]&.start_with?("/") && (params.keys - allowed).empty?
        raise ArgumentError, "expected an absolute overlay path and only overlay options"
      end

      query = params.map { |key, value| "#{key}=#{value}" }.join("&")
      raise ArgumentError, "invalid overlay URL" unless parse_url("litebucket://#{prefix}?#{query}") == [prefix, params]

      "file:#{prefix}?vfs=litebucket&#{query}"
    end

    def overlay?
      parse_url(effective_database_url)&.last&.key?("overlay") || false
    end

    # Active `DATABASE_URL` (falls back to `@raw_database_url` after Rails Railtie interception).
    def effective_database_url
      env_present("DATABASE_URL") || @raw_database_url
    end

    def invalid_database_url(raw)
      why = begin
        check_name!(raw[13..].split("?", 2).first.to_s.gsub(%r{\A/+|/+\z}, "")) && nil
      rescue ArgumentError => e
        ". #{e.message}"
      end
      why ||= ". It can't have a space" if raw.match?(/ /)
      ArgumentError.new("Invalid DATABASE_URL #{raw.inspect}: expected litebucket://<prefix>[?params]#{why}")
    end
    private :invalid_database_url

    # Clear cached `raw_database_url` (used in tests).
    def reset_database_url_cache!
      @raw_database_url = nil
    end

    # Intercept `DATABASE_URL=litebucket://...` before Rails' `ActiveRecord::DatabaseConfigurations`
    # parses it with `ConnectionUrlResolver` (which would otherwise crash with
    # `ActiveRecord::AdapterNotFound` for the `"litebucket"` scheme).
    # Caches the raw value in `LiteBucket.raw_database_url` and removes `ENV["DATABASE_URL"]`.
    def intercept_rails_database_url!
      raw = env_present("DATABASE_URL")
      return nil unless raw && litebucket_url_scheme?(raw)

      unless dummy_build? || !parse_url(raw).nil?
        raise invalid_database_url(raw)
      end

      @raw_database_url = raw
      ENV.delete("DATABASE_URL")
      raw
    end

    # Ensure Rails `database_configuration` resolves an intercepted `DATABASE_URL=litebucket://...`
    # cleanly even when `config/database.yml` was NOT edited to call `LiteBucket.database_uri_from_env`.
    def apply_rails_database_configuration!(configs, env_name: nil)
      return configs unless @raw_database_url && !dummy_build?
      return configs unless configs.is_a?(Hash)

      target_env = (env_name || (defined?(Rails) && Rails.respond_to?(:env) ? Rails.env.to_s : nil) ||
                    env_present("RAILS_ENV") || env_present("RACK_ENV") || "development").to_s
      out = configs.dup
      env_key = if out.key?(target_env)
                  target_env
                elsif out.key?(target_env.to_sym)
                  target_env.to_sym
                else
                  target_env
                end
      env_cfg = out[env_key]

      if env_cfg.nil?
        out[env_key] = {
          "adapter" => "sqlite3",
          "database" => database_uri_from_env
        }
        return out
      end

      return out unless env_cfg.is_a?(Hash)

      env_copy = env_cfg.dup
      if single_db_config_hash?(env_copy)
        out[env_key] = normalize_rails_db_entry(env_copy)
      else
        primary_key = if env_copy.key?("primary")
                        "primary"
                      elsif env_copy.key?(:primary)
                        :primary
                      else
                        env_copy.keys.first
                      end
        if primary_key && env_copy[primary_key].is_a?(Hash)
          env_copy[primary_key] = normalize_rails_db_entry(env_copy[primary_key].dup)
        end

        # Also normalize Rails 8 Solid Queue / Cable / Cache entries when they still point
        # to local ephemeral SQLite paths under `DATABASE_URL=litebucket://...`.
        {
          "queue" => :queue_database_uri_from_env,
          "cable" => :cable_database_uri_from_env,
          "cache" => :cache_database_uri_from_env
        }.each do |sub_name, helper_method|
          sub_key = if env_copy.key?(sub_name)
                      sub_name
                    elsif env_copy.key?(sub_name.to_sym)
                      sub_name.to_sym
                    end
          next if sub_key.nil? || sub_key == primary_key || overlay?

          sub_entry = env_copy[sub_key]
          next unless sub_entry.is_a?(Hash)
          next unless local_sqlite_rails_db_entry?(sub_entry)

          env_copy[sub_key] = normalize_rails_db_entry(sub_entry.dup, uri: public_send(helper_method))
        end

        out[env_key] = env_copy
      end
      out
    end

    # Inspect Rails `app.config.database_configuration` to determine if any configured DB uses `vfs=litebucket`.
    def rails_config_uses_litebucket?(app)
      return false unless app.respond_to?(:config) && app.config.respond_to?(:database_configuration)

      configs = app.config.database_configuration
      return false unless configs.is_a?(Hash)

      env_name = (defined?(Rails) && Rails.respond_to?(:env) ? Rails.env.to_s : nil) ||
                 env_present("RAILS_ENV") || env_present("RACK_ENV")
      scope = env_name && configs.key?(env_name) ? configs[env_name] : configs
      hash_uses_litebucket_vfs?(scope)
    rescue StandardError
      false
    end

    # Default tenant resolver for `ActiveRecord::Tenanted` when auto-registering `WriteForwardingMiddleware`.
    def default_rails_tenant_resolver
      lambda do |_env|
        if defined?(ActiveRecord::Tenanted) && ActiveRecord::Tenanted.respond_to?(:current_tenant)
          ActiveRecord::Tenanted.current_tenant
        elsif defined?(ApplicationRecord) && ApplicationRecord.respond_to?(:current_tenant)
          ApplicationRecord.current_tenant
        end
      end
    end

    # True when `DATABASE_URL` uses the `litebucket://` scheme.
    def cloud_mode?
      !parse_url(effective_database_url).nil?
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
      # The library's own hook runs after Ruby has closed its pipes, and Falcon kills a worker 0.1 s after that.
      # Without `begin_shutdown_drain!`, because Minitest and Sinatra run a whole program in a later `at_exit`.
      at_exit { flush_all! }
      true
    end

    # Strict InfoSec tenant ID validation matching LiteBucket's Rust `sanitize_tenant_id`:
    # 1..63 ASCII alphanumeric / `-` / `_`, starting with alphanumeric (blocks `..`, `/`, spaces).
    def sanitize_tenant_id(tenant)
      clean = tenant.to_s.strip.downcase
      unless clean.match?(/\A[a-z0-9][a-z0-9_-]{0,62}\z/)
        raise ArgumentError, "invalid LiteBucket tenant_id #{shown(tenant.to_s, 200)}: must match /[a-z0-9][a-z0-9_-]{0,62}/"
      end

      clean
    end

    # Build a clean `file:` URI for config/database.yml or SQLite3::Database.new.
    #
    # Local-speed SQLite in RAM & ephemeral NVMe, backed durably by S3 & R2:
    #   - Use `sync: :strict` when running stock Rails/Puma behind `kamal-proxy` with zero
    #     Dockerfile changes (guarantees RPO = 0 across overlapping v1/v2 containers!).
    #   - Use `sync: :batched` for sub-millisecond local commits (~0.007 ms/insert), paired
    #     with `LiteBucket.with_durable_commit` on critical writes or `litebucket run --mode cloud`.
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
      pin_txid: nil,
      shared: nil,
      isolated: nil,
      cache_pages: nil,
      flush_max_pages: nil,
      auto_refresh: nil,
      overlay: nil,
      overlay_create: nil,
      base: nil,
      txid: nil,
      at: nil
    )
      check_template!(prefix)
      if overlay || overlay_create || base || txid || at
        params = { "overlay" => overlay, "base" => base, "at" => at, "txid" => txid, "pin_txid" => pin_txid }.compact
        params["overlay_create"] = "1" if overlay_create
        return overlay_uri(check_name!(prefix, opens: true), params.transform_values(&:to_s))
      end

      name = validate_uri_component!("prefix", check_name!(prefix, variable: the_variable, opens: true, address: true))

      # Placeholders for `format` may stay, such as `%{tenant}` and `%s`.
      if !trusted?(prefix) && name.gsub(/%(\{\w+\}|<\w+>|s)/, "").include?("%")
        raise ArgumentError, "invalid LiteBucket URI prefix #{shown(prefix.to_s, 200)}: must not contain %. If a customer or somebody else has chosen it, refuse " \
                             "it, and don't change it. Only if your app has escaped the name itself, write URI.decode_uri_component(...) around it, and " \
                             "each name keeps its database. A placeholder for a customer is %{name}. In a template for `format`, a number needs a name, " \
                             "too: %<name>05d for %05d, with format(..., name: 7)"
      end

      if customers_in(name) > 1
        raise ArgumentError, "invalid LiteBucket template #{shown(name, 200)}: the customer's name must come only once in it, also as `%<tenant>s`"
      end

      say_if_our_check_is_off if name.include?("%{tenant}")

      params = ["vfs=litebucket", "sync=#{validate_uri_component!('sync', sync)}"]
      params << "flush_ms=#{validate_uri_component!('flush_ms', flush_ms)}" if sync.to_s == "batched" && flush_ms
      params << "write_lease=#{write_lease ? 1 : 0}" if !pin_txid && !write_lease.nil?
      params << "refresh_ms=#{validate_uri_component!('refresh_ms', refresh_ms)}" if refresh_ms && !pin_txid
      params << "disk_cache_mb=#{validate_uri_component!('disk_cache_mb', disk_cache_mb)}" if disk_cache_mb
      params << "disk_cache_dir=#{validate_uri_component!('disk_cache_dir', disk_cache_dir)}" if disk_cache_dir
      params << "disk_cache_persistent=1" if disk_cache_persistent
      params << "compact_every=#{validate_uri_component!('compact_every', compact_every)}" if compact_every
      params << "retain_txids=#{validate_uri_component!('retain_txids', retain_txids)}" if retain_txids
      params << "retain_hours=#{validate_uri_component!('retain_hours', retain_hours)}" if retain_hours
      params << "readahead=#{validate_uri_component!('readahead', readahead)}" if readahead
      params << "prefetch_mb=#{validate_uri_component!('prefetch_mb', prefetch_mb)}" if prefetch_mb
      params << "prefetch=#{validate_uri_component!('prefetch', prefetch)}" if prefetch
      params << "max_unflushed_mb=#{validate_uri_component!('max_unflushed_mb', max_unflushed_mb)}" if max_unflushed_mb
      params << "tenant_key_id=#{validate_uri_component!('tenant_key_id', tenant_key_id)}" if tenant_key_id
      params << "pin_txid=#{validate_uri_component!('pin_txid', pin_txid)}" if pin_txid
      params << "shared=#{truthy_value?(shared) ? 1 : 0}" unless shared.nil?
      params << "isolated=#{truthy_value?(isolated) ? 1 : 0}" unless isolated.nil?
      params << "cache_pages=#{validate_uri_component!('cache_pages', cache_pages)}" if cache_pages
      params << "flush_max_pages=#{validate_uri_component!('flush_max_pages', flush_max_pages)}" if flush_max_pages
      params << "auto_refresh=#{truthy_value?(auto_refresh) ? 1 : 0}" unless auto_refresh.nil?
      "file:#{name}?#{params.join('&')}"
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
      database_uri(as_it_is(template), **opts)
    end

    # A backup goes on, but not without a word. Once for each name.
    def say_if_another_databases_files_are_there(name, ours)
      say_once(name, "#{name}: LiteBucket keeps files of another database under #{ours}. Give this backup another name.") if ours
    end
    private :say_if_another_databases_files_are_there

    def say_once(name, line)
      return if (@said_ours ||= {})[name]

      @said_ours[name] = true
      $stderr.puts "LiteBucket: #{line}"
    rescue IOError, SystemCallError
      nil
    end
    private :say_once

    # The Railtie turns our check on. Without it, say so once.
    def say_if_our_check_is_off
      return if @said_that_our_check_is_off || defined?(LiteBucket::Railtie) || !defined?(ActiveRecord::Tenanted::VERSION)
      return if Gem::Version.new(ActiveRecord::Tenanted::VERSION) >= Gem::Version.new("0.9")

      @said_that_our_check_is_off = true
      $stderr.puts "LiteBucket: its check of tenant names is off, because litebucket was loaded before Rails. Remove " \
                   "`require \"litebucket\"` from config/boot.rb and load it through the Gemfile, or update activerecord-tenanted " \
                   "to 0.9."
    end
    private :say_if_our_check_is_off

    # A worker of Solid Queue has started in a process of its own. If its database is in the bucket, all these processes wait for each other.
    def say_that_solid_queue_forks(database = SolidQueue::Record.connection_db_config.database)
      return if !database.to_s.include?("vfs=litebucket") || overlay?

      $stderr.puts "LiteBucket: Solid Queue runs in processes of its own, and its database is in the bucket. They keep waiting for each " \
                   "other: in our tests, 2.2 orders a second instead of 68. Run it inside a single Puma process, with " \
                   "`solid_queue_mode :async`: https://github.com/cole-robertson/litebucket/blob/main/ruby/litebucket/README.md" \
                   "#solid-queue-with-its-database-in-the-bucket"
    end

    # Return true when an S3/R2/Laravel Cloud Object Storage bucket env var (or dev defaults) is configured.
    def bucket_configured?
      return true if truthy_env?("LITEBUCKET_DEV_DEFAULTS")

      BUCKET_ENV_KEYS.any? { |key| !env_present(key).nil? }
    end

    # 1-line `config/database.yml` helper for ephemeral cloud deployments:
    # - During Docker build (`SECRET_KEY_BASE_DUMMY=1`), returns `fallback` cleanly.
    # - When `DATABASE_URL=litebucket://<prefix>[?sync=strict&...]` is set, uses that prefix/params
    #   and FAILS FAST if the URL is malformed or bucket credentials are missing (never silently
    #   writes to disposable disk).
    # - Otherwise, if `LITEBUCKET_BUCKET` / `S3_BUCKET` / `LITESTREAM_BUCKET` / `FILESYSTEM_BUCKET` /
    #   `AWS_BUCKET` (or `LITEBUCKET_DEV_DEFAULTS=1`) is configured inside your `production:` block,
    #   returns a LiteBucket VFS URI for `prefix`; else returns `fallback`.
    def database_uri_from_env(prefix = nil, fallback: "storage/production.sqlite3", preserve_prefix: false, **opts)
      return fallback if dummy_build?

      raw_db_url = effective_database_url
      if raw_db_url && litebucket_url_scheme?(raw_db_url)
        parsed = parse_url(raw_db_url)
        unless parsed
          raise invalid_database_url(raw_db_url)
        end
        url_prefix, url_params = parsed
        if url_params.key?("overlay") || url_params.key?("overlay_create")
          if preserve_prefix || prefix.to_s.include?("%{tenant}")
            raise ArgumentError, "secondary and tenant databases need their own isolated overlay"
          end
          return overlay_uri(url_prefix, url_params)
        end
        unless bucket_configured?
          raise "DATABASE_URL=litebucket://... requires a bucket env var (set LITEBUCKET_BUCKET, S3_BUCKET, LITESTREAM_BUCKET, FILESYSTEM_BUCKET, or AWS_BUCKET)"
        end

        resolved_prefix = if given?(prefix) && (preserve_prefix || prefix.to_s.include?("%{tenant}"))
                            as_it_is(prefix, spaces: false)
                          else
                            Trusted.new(url_prefix)
                          end
      else
        return fallback unless bucket_configured?

        url_params = {}
        resolved_prefix = as_it_is(given?(prefix) ? prefix : default_prefix_from_env("app/primary"), spaces: false)
      end

      sync_raw = present_value(url_params["sync"]) ||
                 present_value(url_params["sync_mode"]) ||
                 env_present("LITEBUCKET_SYNC_MODE") ||
                 "batched"
      flush_raw = present_value(url_params["flush_ms"]) ||
                  env_present("LITEBUCKET_FLUSH_MS") ||
                  env_present("LITEBUCKET_FLUSH_INTERVAL_MS") ||
                  "100"
      disk_cache_raw = present_value(url_params["disk_cache_mb"]) ||
                       env_present("LITEBUCKET_DISK_CACHE_MB") ||
                       "64"
      compact_raw = present_value(url_params["compact_every"]) ||
                    env_present("LITEBUCKET_COMPACT_EVERY") ||
                    "16"
      retain_txids_raw = present_value(url_params["retain_txids"]) ||
                         env_present("LITEBUCKET_RETAIN_TXIDS") ||
                         "32"
      retain_hours_raw = present_value(url_params["retain_hours"]) ||
                         env_present("LITEBUCKET_RETAIN_HOURS") ||
                         "168"

      merged = {
        sync: sync_raw.downcase.to_sym,
        flush_ms: parse_strict_int("flush_ms", flush_raw),
        disk_cache_mb: parse_strict_int("disk_cache_mb", disk_cache_raw),
        compact_every: parse_strict_int("compact_every", compact_raw),
        retain_txids: parse_strict_int("retain_txids", retain_txids_raw),
        retain_hours: parse_strict_int("retain_hours", retain_hours_raw)
      }
      if (wl = present_value(url_params["write_lease"]) || env_present("LITEBUCKET_WRITE_LEASE"))
        # With a typo, the lease stays on. The library says what is wrong.
        merged[:write_lease] = yes_or_no(wl) != false
      end
      if (rm = present_value(url_params["refresh_ms"]) || env_present("LITEBUCKET_REFRESH_MS"))
        merged[:refresh_ms] = parse_strict_int("refresh_ms", rm)
      end
      # Do NOT copy LITEBUCKET_DISK_CACHE_DIR from ENV into the SQLite URI: the Rust VFS reads
      # LITEBUCKET_DISK_CACHE_DIR directly from ENV and rejects URI `disk_cache_dir` overrides
      # unless LITEBUCKET_ALLOW_URI_CONFIG_OVERRIDE=1. Only include it when explicitly in DATABASE_URL
      # query params or explicitly passed via `opts[:disk_cache_dir]`.
      if (dcd = present_value(url_params["disk_cache_dir"]))
        merged[:disk_cache_dir] = dcd
      end
      if (dcp = present_value(url_params["disk_cache_persistent"]) || env_present("LITEBUCKET_DISK_CACHE_PERSISTENT"))
        merged[:disk_cache_persistent] = truthy_value?(dcp)
      end
      if (pf = present_value(url_params["prefetch"]) || env_present("LITEBUCKET_PREFETCH"))
        merged[:prefetch] = pf
      end
      if (pfm = present_value(url_params["prefetch_mb"]) || env_present("LITEBUCKET_PREFETCH_MB"))
        merged[:prefetch_mb] = parse_strict_int("prefetch_mb", pfm)
      end
      if (ra = present_value(url_params["readahead"]) || env_present("LITEBUCKET_READAHEAD"))
        merged[:readahead] = parse_strict_int("readahead", ra)
      end
      if (muf = present_value(url_params["max_unflushed_mb"]) || env_present("LITEBUCKET_MAX_UNFLUSHED_MB"))
        merged[:max_unflushed_mb] = parse_strict_int("max_unflushed_mb", muf)
      end
      if (tk = present_value(url_params["tenant_key_id"]) || env_present("LITEBUCKET_TENANT_KEY_ID"))
        merged[:tenant_key_id] = tk
      end
      if (ptx = present_value(url_params["pin_txid"]))
        merged[:pin_txid] = parse_strict_int("pin_txid", ptx)
      end
      if (sh = present_value(url_params["shared"]) || env_present("LITEBUCKET_SHARED_POOL"))
        merged[:shared] = truthy_value?(sh)
      end
      if (iso = present_value(url_params["isolated"]))
        merged[:isolated] = truthy_value?(iso)
      end
      if (cp = present_value(url_params["cache_pages"]) || env_present("LITEBUCKET_CACHE_PAGES"))
        merged[:cache_pages] = parse_strict_int("cache_pages", cp)
      end
      if (fmp = present_value(url_params["flush_max_pages"]) || env_present("LITEBUCKET_FLUSH_MAX_PAGES"))
        merged[:flush_max_pages] = parse_strict_int("flush_max_pages", fmp)
      end
      if (ar = present_value(url_params["auto_refresh"]))
        merged[:auto_refresh] = truthy_value?(ar)
      end

      database_uri(resolved_prefix, **merged.merge(opts))
    end

    # 1-line `activerecord-tenanted` helper for `config/database.yml` (`production:`):
    # switches to LiteBucket Cloud VFS when `DATABASE_URL=litebucket://...` or bucket env vars are
    # configured, and falls back cleanly during `SECRET_KEY_BASE_DUMMY=1` builds or local dev/tests.
    def tenanted_database_uri_from_env(
      template = "tenants/%{tenant}/main",
      fallback: "storage/tenants/%{tenant}/main.sqlite3",
      per_tenant_key: true,
      **opts
    )
      return fallback if dummy_build?

      raw_db_url = effective_database_url
      has_lb_scheme = raw_db_url && litebucket_url_scheme?(raw_db_url)
      return fallback unless has_lb_scheme || bucket_configured?

      opts = opts.dup
      opts[:tenant_key_id] = "%{tenant}" if per_tenant_key && !opts.key?(:tenant_key_id)
      database_uri_from_env(template, fallback: fallback, **opts)
    end

    # Rails 8 Solid Queue URI helper (stores `queue` DB cleanly under `<app>/queue` in S3/R2).
    def queue_database_uri_from_env(
      prefix = nil,
      fallback: "storage/production_queue.sqlite3",
      **opts
    )
      return fallback if dummy_build?

      resolved = given?(prefix) ? prefix : default_sub_prefix("queue")
      database_uri_from_env(resolved, fallback: fallback, preserve_prefix: true, **opts)
    end

    # Rails 8 Solid Cable URI helper (stores `cable` DB cleanly under `<app>/cable` in S3/R2).
    def cable_database_uri_from_env(
      prefix = nil,
      fallback: "storage/production_cable.sqlite3",
      **opts
    )
      return fallback if dummy_build?

      resolved = given?(prefix) ? prefix : default_sub_prefix("cable")
      database_uri_from_env(resolved, fallback: fallback, preserve_prefix: true, **opts)
    end

    # Rails 8 Solid Cache URI helper (stores `cache` DB cleanly under `<app>/cache` in S3/R2).
    def cache_database_uri_from_env(
      prefix = nil,
      fallback: "storage/production_cache.sqlite3",
      **opts
    )
      return fallback if dummy_build?

      resolved = given?(prefix) ? prefix : default_sub_prefix("cache")
      database_uri_from_env(resolved, fallback: fallback, preserve_prefix: true, **opts)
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

      JSON.parse(run_json_op { |buf, cap| fn.call(buf, cap) })
    end

    # Handle returned by `LiteBucket.start_replicator` for non-blocking Disk-mode (local WAL -> S3/R2)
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

    # Start a non-blocking Disk-mode incremental WAL replicator (local SQLite -> S3/R2 LTX) on a
    # dedicated Rust thread inside `liblitebucket.so`.
    #
    # Supports explicit `dbs` (e.g. `[{ path: "storage/production.sqlite3", prefix: "v2/primary" }]`)
    # AND dynamic `tenants_dir` (`"storage/tenants"`) in one parallel pool, plus an optional
    # `lock_file` (`flock`) for zero-overlap Kamal container handoffs.
    #
    # `metrics_addr: "127.0.0.1:9100"` opens `/metrics`, `/healthz` and `/ready` there. `/ready` says 503 if the last good pass was
    # more than `max_lag_secs` ago (60 by default).
    #
    # `replace_larger_backup: true` lets a database replace its backup although it is much smaller. It counts
    # for ALL databases and tenants until it ends, also for a new, empty one. So set it for one start only.
    def start_replicator(
      dbs: [],
      tenants_dir: nil,
      prefix_root: "tenants",
      per_tenant_key: false,
      lock_file: nil,
      interval_ms: 1000,
      auto_restore: true,
      max_workers: 8,
      checkpoint_pages: nil,
      compact_every: nil,
      retain_txids: nil,
      retain_hours: nil,
      metrics_addr: nil,
      max_lag_secs: nil,
      once: false,
      replace_larger_backup: false,
      dbs_are_a_guess: false # for `litebucket-replicate`: it hands over names that an app may not have
    )
      register!(required: true)
      fn = fiddle_replicate_start_fn
      raise "liblitebucket does not export litebucket_replicate_start (upgrade liblitebucket.so)" unless fn

      normalized_dbs = Array(dbs).map do |entry|
        case entry
        when Hash
          h = entry.transform_keys(&:to_s)
          # The replicator names the keys that it doesn't know. JSON can't take one that isn't valid UTF-8.
          names = h.keys.map { |key| key.encode("UTF-8", invalid: :replace, undef: :replace).scrub }
          names.to_h { |name| [name, nil] }.merge({
            "path" => h.fetch("path").to_s,
            "prefix" => check_name!(h.fetch("prefix")),
            "tenant_key_id" => h["tenant_key_id"]&.to_s
          }.compact)
        else
          raise ArgumentError, "each dbs entry must be a Hash with :path and :prefix"
        end
      end

      normalized_dbs.each { |db| say_if_another_databases_files_are_there(db["prefix"], our_folder(same_name(db["prefix"]))) }
      root = prefix_root.to_s
      if tenants_dir && root.b.split("/").intersect?([".", ".."]) # the library has always refused it, but the other databases go on
        say_once(root, "no customer in tenants_dir is backed up, because prefix_root #{shown(root, 200)} has a part that is `.` or `..`. Write it without that.")
      elsif tenants_dir
        say_if_another_databases_files_are_there(root, our_folder(same_name("#{root}/x")))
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
        "metrics_addr" => metrics_addr&.to_s,
        "max_lag_secs" => max_lag_secs&.to_i,
        "once" => !!once,
        "dbs_are_a_guess" => !!dbs_are_a_guess,
        "replace_larger_backup" => replace_larger_backup # not `!!`: only `true` may destroy
      }.compact

      json = JSON.generate(as_utf8(payload))
      err_buf = NativeABI::OutBuf.new(1024)
      id = fn.call(json, err_buf, err_buf.size)
      if id <= 0
        msg = err_buf.read_c_string.strip
        raise "LiteBucket.start_replicator failed: #{msg.empty? ? 'unknown error' : msg}"
      end

      ReplicatorHandle.new(id)
    end

    # Return live status Hash for a running Disk-mode replicator handle ID.
    def replicator_status(handle_id)
      fn = fiddle_replicate_status_fn
      return nil unless fn

      raw = read_c_string_from_handle_fn(fn, handle_id.to_i, initial_cap: 2048)
      return nil if raw.nil? || raw.empty?

      JSON.parse(raw)
    end

    # Stop a running Disk-mode replicator handle, running its final WAL drain and releasing `lock_file`.
    def stop_replicator!(handle_id)
      fn = fiddle_replicate_stop_fn
      return nil unless fn

      raw = read_c_string_from_handle_fn(fn, handle_id.to_i, initial_cap: 2048)
      return nil if raw.nil? || raw.empty?

      JSON.parse(raw)
    end

    # Run Disk-mode incremental WAL replication in the foreground with clean Ruby `SIGTERM`/`SIGINT`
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
        # Drain & release flock BEFORE restoring default TERM/INT traps so a second
        # SIGTERM cannot terminate Ruby mid-upload during RPO=0 shutdown drain!
        begin
          final = handle.stop!
        ensure
          prev_handlers.each do |sig, prev|
            Signal.trap(sig, prev) if prev
          rescue ArgumentError
            nil
          end
        end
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
      return false unless given?(prefix)

      exists!(check_name!(prefix))
    end

    def exists!(prefix)
      register!(required: true)
      fn = fiddle_prefix_exists_fn
      raise "liblitebucket does not export litebucket_prefix_exists (upgrade liblitebucket.so)" unless fn

      rc = fn.call(prefix.to_s)
      raise "LiteBucket.prefix_exists?(#{prefix.inspect}) failed: #{last_error}" if rc < 0

      rc == 1
    end
    private :exists!

    # For what needs a database that is there already: nobody hears that all is well while a checkpoint is still at its older place. It may be
    # another id's, so nothing goes there by itself.
    def there!(name)
      older = name[MOVED, 1]
      raise CheckpointMovedError.new(name, older) if older && !exists!(name) && exists!(older)

      name
    end

    # Check whether a tenant database exists under `template` (default `"tenants/%{tenant}/main"`), and
    # prefetch its Wave 1 index for zero-RTT open. The name counts exactly as `tenanted_database_uri`
    # opens it: `Acme` and `acme` are two customers.
    def tenant_exists?(tenant, template: "tenants/%{tenant}/main")
      prefix_exists?(render_tenant_prefix(template, tenant))
    end

    # Delete the database at `prefix` from the bucket, and its branches below that name. Returns the number of
    # deleted objects. If other databases lie below it, nothing is deleted, and the error names them: with
    # `with_databases_below: true`, they go as well. Close the database in every process first: one that still
    # has it open can write all of the old rows into the bucket again, without a message. Old versions that the
    # bucket keeps, and copies, stay.
    def shred_prefix!(prefix, with_databases_below: false)
      prefix = there!(check_name!(prefix, deletes: true))
      register!(required: true)
      fn = fiddle_shred_fn
      raise "liblitebucket does not export litebucket_shred (upgrade liblitebucket.so)" unless fn

      report = JSON.parse(run_json_op { |buf, cap| fn.call(prefix, with_databases_below ? 1 : 0, buf, cap) })
      unless report["ok"]
        more = ". To delete them as well: LiteBucket.shred_prefix!(#{prefix.inspect}, with_databases_below: true)"
        raise "LiteBucket.shred_prefix!(#{prefix.inspect}) failed. #{report['error']}#{more if report['databases_below']}"
      end

      deleted = report["deleted_objects"]
      if deleted.zero? && prefix != prefix.strip
        raise ArgumentError, "nothing was deleted: there is nothing under #{prefix.inspect}. The name begins or ends with a space"
      end
      older = prefix[MOVED, 1]
      raise CheckpointMovedError.new(prefix, older, deleted) if older && exists!(older)

      deleted
    end

    # Delete a tenant database under `template` (default `"tenants/%{tenant}/main"`) from the bucket, and its
    # branches below that place. Other databases below it stop the deletion, unless you say
    # `with_databases_below: true`. The name counts exactly as `tenanted_database_uri` opens it: `Acme` and `acme` are
    # two customers. Returns the number of deleted S3/R2 objects. If a run breaks off, the next one deletes
    # the rest.
    #
    # Close the customer's connections first, in every process. One that still has the database open writes the
    # old rows into the bucket again, without a message, and the name can be opened as before.
    #
    # It doesn't delete old versions that the bucket keeps, copies under other names, the backup of
    # `litebucket-replicate`, or a persistent disk cache. The README says how to find them.
    #
    # Raises TenantNotFoundError if nothing is there: it was deleted already, or never there. The bucket
    # doesn't show which of the two it is. A job that may be repeated says:
    #
    #   discard_on(LiteBucket::TenantNotFoundError) { |_job, error| logger.error(error.message) }
    #   def perform(name) = LiteBucket.shred_tenant!(name)
    #
    # Then it also ends quietly for a wrong name, so it has to log it.
    def shred_tenant!(tenant, template: "tenants/%{tenant}/main", with_databases_below: false)
      prefix = render_tenant_prefix(template, tenant)
      deleted = shred_prefix!(prefix, with_databases_below: with_databases_below)
      return deleted if deleted.positive?

      name = tenant.to_s
      other = [name.downcase, name.capitalize, name.upcase].find do |spelling|
        spelling != name && prefix_exists?(render_tenant_prefix(template, spelling))
      end
      if other
        hint = " #{render_tenant_prefix(template, other)} is there, but it may be another customer's, so it wasn't touched."
        hint += " (`litebucket replicate` writes names in small letters.)" if other == name.downcase
      end
      raise TenantNotFoundError,
            "nothing of the customer #{name.inspect} is in the bucket under #{prefix}, and nothing was deleted. " \
            "It was deleted already, or never there: the name counts exactly, capitals too.#{hint}"
    end

    # Force an immediate S3/R2 durability barrier (`PRAGMA litebucket_flush`) on the given connection.
    # Raises LostCommitError if a commit that the connection made since its last flush is gone.
    #
    # If it raises because the bucket doesn't answer, the commit is still there and gets uploaded later. (A `COMMIT` that raises is taken back.)
    def flush!(connection = default_connection)
      upload_own_commits(connection)
      exec_pragma(connection, "PRAGMA litebucket_flush;")
    end

    # See {WaitsOutside}. Only if other threads can go on during the wait: `fiddle` can't do that.
    def waits_outside?
      return false unless @loaded && NativeABI::BACKEND == :ffi

      [fiddle_statement_begins_fn, fiddle_statement_ends_fn, fiddle_wait_for_commit_fn, fiddle_wait_for_the_one_before_fn].all?
    end

    def statement_begins(writes) = fiddle_statement_begins_fn.call(writes ? 1 : 0)

    # The statement is over. If it has committed and the upload isn't confirmed yet, this waits for it, and returns SQLite's code: 0, or 5 if another
    # process was faster, or 10 if nobody can tell. Otherwise `nil`.
    #
    # Nobody can cut that short, as with a `COMMIT` that waits itself. `Timeout` and others only come through once it's over.
    def statement_ends(result)
      Thread.handle_interrupt(NO_INTERRUPTS) do
        next unless fiddle_statement_ends_fn.call == 1

        code = fiddle_wait_for_commit_fn.call
        if !result || Thread.pending_interrupt?
          warn "LiteBucket: a request was cut off while its COMMIT waited for the upload. It may have arrived: look for its rows before you write " \
               "them again, both in one transaction."
        end
        code
      end
    end
    NO_INTERRUPTS = { Object => :never }.freeze
    private_constant :NO_INTERRUPTS

    # The PRAGMA after it runs inside SQLite, where it would keep Ruby's lock during the upload. Now it has nothing left to do, and says what has
    # become of the commits, as always.
    def upload_own_commits(connection)
      return unless waits_outside? && fiddle_upload_own_commits_fn && connection.respond_to?(:pool)
      return unless (name = connection.pool.db_config.database.to_s[/\Afile:([^?]+)\?(?=.*vfs=litebucket)/, 1])
      return if fiddle_upload_own_commits_fn.call(URI.decode_uri_component(name)).zero?

      begin
        raise SQLite3::IOException, "disk I/O error"
      rescue SQLite3::IOException => e
        raise ActiveRecord::StatementInvalid, "#{e.class}: #{e.message}"
      end
    end
    private :upload_own_commits

    # Whether a statement hasn't begun because of another thread's commit. Then it can begin again now. `Timeout` and others can cut that short.
    def wait_for_the_one_before
      code = fiddle_wait_for_the_one_before_fn.call(50) until [0, 1].include?(code)
      code == 1
    end

    # Flush staged writes for `prefix` (or all open DBs when `nil`) WITHOUT releasing the
    # active write lease. When `connection:` is supplied, executes `PRAGMA litebucket_flush;`
    # through `sqlite3`, which keeps Ruby's lock during the upload: every other thread waits, too.
    def flush_staged!(prefix = nil, connection: nil)
      prefix = check_name!(prefix) unless prefix.nil? || prefix.to_s.empty? # empty has always meant that none is given
      return nil unless @loaded

      if connection
        exec_pragma(connection, "PRAGMA litebucket_flush;")
        return 0
      end

      fn = fiddle_flush_staged_fn
      return nil unless fn

      txid = fn.call(prefix&.to_s)
      txid >= 0 ? txid : nil
    rescue ArgumentError
      raise # the name
    rescue StandardError
      nil
    end

    # Synchronously catch up open read-replica DB(s) matching `prefix` (or all open DBs when `nil`)
    # from S3/R2 so immediately-following reads see remote commits (read-your-writes after
    # horizontal write forwarding!). Pass `connection:` to ask on that connection. `sqlite3` keeps Ruby's lock meanwhile.
    # Returns `nil` when it has not caught up. With `connection:` that includes an open transaction, and
    # batched commits that wait for their upload: `flush!` first.
    def catch_up_prefix!(prefix = nil, connection: nil)
      prefix = check_name!(prefix) unless prefix.nil? || prefix.to_s.empty? # empty has always meant that none is given
      return nil unless @loaded

      if connection
        exec_pragma(connection, "PRAGMA litebucket_catch_up;")
        return 0
      end

      fn = fiddle_catch_up_prefix_fn
      return nil unless fn

      txid = fn.call(prefix&.to_s)
      txid >= 0 ? txid : nil
    rescue ArgumentError
      raise # the name
    rescue StandardError
      nil
    end

    # Wake any open standby LiteBucket database matching `prefix` immediately (resetting
    # adaptive polling backoff) when notified that a remote primary committed `min_txid`.
    # Returns `true` if a standby was woken, `false` otherwise.
    def notify_remote_commit!(prefix, min_txid = 0)
      return false unless given?(prefix)

      prefix = check_name!(prefix)
      return false unless @loaded

      fn = fiddle_notify_remote_commit_fn
      return false unless fn

      fn.call(prefix.to_s, min_txid.to_i) == 1
    rescue ArgumentError
      raise # the name
    rescue StandardError
      false
    end

    # Create an instant 1-PUT virtual Copy-on-Write database branch (`copy: false`, 0 chunk
    # copies, fail-closed parent GC pins) or a materialized server-side `CopyObject` clone
    # (`copy: true`) from `from` to `to`. Returns the parsed JSON report Hash.
    def branch(from:, to:, copy: false, force: false)
      from_s = check_name!(from, spaces: false)
      to_s = check_name!(to, spaces: false, opens: true, trust: false)
      there!(from_s)

      register!(required: true)
      fn = fiddle_branch_fn
      raise "liblitebucket does not export litebucket_branch (upgrade liblitebucket)" unless fn

      copy_i = copy ? 1 : 0
      force_i = force ? 1 : 0
      parsed = JSON.parse(run_json_op { |buf, cap| fn.call(from_s, to_s, copy_i, force_i, buf, cap) })
      unless parsed["ok"]
        raise "LiteBucket.branch(#{from_s.inspect} -> #{to_s.inspect}) failed: #{parsed['error'] || 'unknown error'}"
      end

      parsed
    end

    # Return the highest effective `txid` (including staged/in-flight batched commits) for open
    # DB(s) matching `prefix` (or all open DBs when `nil`), or `nil` if no matching DB is open.
    def effective_txid(prefix = nil)
      prefix = check_name!(prefix) unless prefix.nil? || prefix.to_s.empty? # empty has always meant that none is given
      return nil unless @loaded

      fn = fiddle_effective_txid_fn
      return nil unless fn

      txid = fn.call(prefix&.to_s)
      txid >= 0 ? txid : nil
    rescue ArgumentError
      raise # the name
    rescue StandardError
      nil
    end

    # Ensure open read-replica DB(s) matching `prefix` (or all open DBs when `nil`) are caught up
    # to at least `target_txid`, waiting up to `max_wait_ms` (default 500 ms) for Primary's
    # background batched flush to land in S3/R2. Fast-paths in ~50 ns with 0 S3 calls when warm.
    def catch_up_to_txid!(prefix, target_txid, max_wait_ms: 500)
      prefix = check_name!(prefix) unless prefix.nil? || prefix.to_s.empty? # empty has always meant that none is given
      return nil unless @loaded

      fn = fiddle_catch_up_to_txid_fn
      return catch_up_prefix!(prefix) unless fn

      txid = fn.call(prefix&.to_s, target_txid.to_i, max_wait_ms.to_i)
      txid >= 0 ? txid : nil
    rescue ArgumentError
      raise # the name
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
      prefix = check_name!(prefix) unless prefix.nil? || prefix.to_s.empty? # empty has always meant that none is given
      return nil unless @loaded_path

      fn = fiddle_write_owner_fn
      return nil unless fn

      buf = NativeABI::OutBuf.new(512)
      n = fn.call(prefix&.to_s, buf, buf.size)
      n > 0 ? buf.read_bytes(n) : nil
    rescue ArgumentError
      raise # the name
    rescue StandardError
      nil
    end

    # Like `write_owner_addr`, but when `prefix` is not yet open locally (cold multi-tenant DB)
    # and `LITEBUCKET_ADVERTISE_ADDR` is configured, performs a cached (3s TTL) `write_lock.json`
    # probe via the shared HTTP/2 S3 client to prevent multi-tenant lease ping-pong.
    # Completely inert (returns `nil`) when `LITEBUCKET_ADVERTISE_ADDR` is unset.
    def write_owner_addr_or_probe(prefix)
      prefix = check_name!(prefix) if prefix && !prefix.to_s.empty?
      return nil unless @loaded_path && prefix && !prefix.to_s.empty?

      fn = fiddle_write_owner_or_probe_fn
      return write_owner_addr(prefix) unless fn

      buf = NativeABI::OutBuf.new(512)
      n = fn.call(prefix.to_s, buf, buf.size)
      n > 0 ? buf.read_bytes(n) : nil
    rescue ArgumentError
      raise # the name
    rescue StandardError
      nil
    end

    # Evict the 3s cached cold-tenant write-owner entry for `prefix` after a dead-peer connect error.
    def invalidate_cached_owner(prefix)
      prefix = check_name!(prefix) if prefix && !prefix.to_s.empty?
      return nil unless @loaded_path && prefix && !prefix.to_s.empty?

      fn = fiddle_invalidate_cached_owner_fn
      fn&.call(prefix.to_s)
      nil
    rescue ArgumentError
      raise # the name
    rescue StandardError
      nil
    end

    # Render Prometheus metrics (`text/plain; version=0.0.4`) for all open LiteBucket DBs in-process.
    def prometheus_metrics
      return "" unless @loaded_path

      fn = fiddle_metrics_fn
      return "" unless fn

      cap = 16_384
      8.times do
        buf = NativeABI::OutBuf.new(cap)
        n = fn.call(buf, cap)
        return buf.read_bytes(n) if n >= 0
        break if -n <= cap # an error, and not "too small"

        cap = -n * 2 # by the next try, the page can be longer: a database that was busy has all its numbers again
      end
      raise "LiteBucket could not read its metrics" # an empty page would look as if all was well
    end

    # Execute a block inside a transaction and immediately flush to S3/R2 before returning
    # (gives RPO = 0 on critical operations like checkout/billing while keeping batched speed everywhere else!).
    # Skips the R2 flush automatically if the transaction rolls back (e.g. `raise ActiveRecord::Rollback`).
    def with_durable_commit(model_or_connection = nil, &block)
      plain = defined?(SQLite3::Database) && model_or_connection.is_a?(SQLite3::Database)
      if defined?(ActiveRecord::Base) && !plain && (model_or_connection.nil? || model_or_connection.respond_to?(:transaction))
        target = model_or_connection || ActiveRecord::Base
        conn = target.respond_to?(:connection) ? target.connection : target # a model, or a connection itself
        nested = conn.respond_to?(:open_transactions) && conn.open_transactions.to_i > 0
        committed = false
        hooked_after_commit = false
        result = target.transaction do
          val = block.call
          if nested
            current_tx = conn.respond_to?(:current_transaction) ? conn.current_transaction : nil
            if current_tx && current_tx.respond_to?(:after_commit)
              current_tx.after_commit { LiteBucket.flush!(conn) }
              hooked_after_commit = true
            elsif conn.respond_to?(:add_transaction_record)
              flush_hook = Object.new
              flush_hook.define_singleton_method(:committed!) { |**| LiteBucket.flush!(conn) }
              flush_hook.define_singleton_method(:rolledback!) { |**| nil }
              flush_hook.define_singleton_method(:before_committed!) { |**| nil }
              flush_hook.define_singleton_method(:trigger_transactional_callbacks?) { true }
              conn.add_transaction_record(flush_hook)
              hooked_after_commit = true
            end
          end
          committed = true
          val
        end
        if committed && !hooked_after_commit
          open_tx = conn.respond_to?(:open_transactions) ? conn.open_transactions.to_i : 0
          flush!(conn) if open_tx == 0
        end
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
    # runs `PRAGMA litebucket_catch_up;`, and retries cleanly with brief backoff. LostCommitError is no
    # conflict: the block may have been saved, so it is not repeated. Very rarely, a commit that was "busy" was
    # saved all the same, so use this only for writes that may run twice.
    def with_retry(max_retries: 6, connection: nil)
      attempt = 0
      retryable = lambda do |error|
        msg = error.message.to_s.downcase
        error.is_a?(SQLite3::BusyException) ||
          msg.include?("database is locked") ||
          msg.include?("busy") ||
          msg.include?("412")
      end
      begin
        yield
      rescue StandardError => e
        raise unless retryable.call(e) && attempt < max_retries

        attempt += 1
        conn = connection || (defined?(ActiveRecord::Base) ? ActiveRecord::Base.connection : nil)
        begin
          exec_pragma(conn, "PRAGMA litebucket_catch_up;") if conn
        rescue StandardError => e
          # "Busy" means that it has not caught up yet. The next attempt then fails the same way, and
          # is retried the same way.
          raise unless retryable.call(e)
        end
        sleep(0.015 * attempt)
        retry
      end
    end

    private

    def bind_native(ivar, sym, arg_types, ret_type, blocking: false)
      return instance_variable_get(ivar) if instance_variable_defined?(ivar)

      fn = NativeABI.bind(@loaded_path, sym, arg_types, ret_type, blocking: blocking)
      instance_variable_set(ivar, fn)
    end

    def fiddle_write_owner_fn
      bind_native(:@fiddle_write_owner_fn, "litebucket_write_owner_addr", %i[string out_buf size_t], :ssize_t)
    end

    def fiddle_metrics_fn
      bind_native(:@fiddle_metrics_fn, "litebucket_prometheus_metrics", %i[out_buf size_t], :ssize_t)
    end

    def fiddle_flush_all_fn
      bind_native(:@fiddle_flush_all_fn, "litebucket_flush_all", [], :size_t, blocking: true)
    end

    def fiddle_prefix_exists_fn
      bind_native(:@fiddle_prefix_exists_fn, "litebucket_prefix_exists", %i[string], :int, blocking: true)
    end

    def fiddle_shred_fn
      bind_native(:@fiddle_shred_fn, "litebucket_shred", %i[string int out_buf size_t], :ssize_t, blocking: true)
    end

    def fiddle_flush_staged_fn
      bind_native(:@fiddle_flush_staged_fn, "litebucket_flush_staged", %i[string], :int64, blocking: true)
    end

    def fiddle_statement_begins_fn
      bind_native(:@fiddle_statement_begins_fn, "litebucket_statement_begins", %i[int], :void)
    end

    def fiddle_statement_ends_fn
      bind_native(:@fiddle_statement_ends_fn, "litebucket_statement_ends", [], :int)
    end

    def fiddle_wait_for_commit_fn
      bind_native(:@fiddle_wait_for_commit_fn, "litebucket_wait_for_commit", [], :int, blocking: true)
    end

    def fiddle_wait_for_the_one_before_fn
      bind_native(:@fiddle_wait_for_the_one_before_fn, "litebucket_wait_for_the_one_before", %i[int], :int, blocking: true)
    end

    def fiddle_upload_own_commits_fn
      bind_native(:@fiddle_upload_own_commits_fn, "litebucket_upload_own_commits", %i[string], :int, blocking: true)
    end

    def fiddle_catch_up_prefix_fn
      bind_native(:@fiddle_catch_up_prefix_fn, "litebucket_catch_up_prefix", %i[string], :int64, blocking: true)
    end

    def fiddle_last_error_fn
      bind_native(:@fiddle_last_error_fn, "litebucket_last_error", %i[out_buf size_t], :ssize_t)
    end

    def fiddle_doctor_fn
      bind_native(:@fiddle_doctor_fn, "litebucket_doctor", %i[out_buf size_t], :ssize_t, blocking: true)
    end

    def fiddle_begin_shutdown_drain_fn
      bind_native(:@fiddle_begin_shutdown_drain_fn, "litebucket_begin_shutdown_drain", [], :size_t, blocking: true)
    end

    def fiddle_is_draining_fn
      bind_native(:@fiddle_is_draining_fn, "litebucket_is_draining", [], :int)
    end

    def fiddle_effective_txid_fn
      bind_native(:@fiddle_effective_txid_fn, "litebucket_effective_txid", %i[string], :int64)
    end

    def fiddle_catch_up_to_txid_fn
      bind_native(:@fiddle_catch_up_to_txid_fn, "litebucket_catch_up_to_txid", %i[string int64 int64], :int64, blocking: true)
    end

    def fiddle_write_owner_or_probe_fn
      bind_native(:@fiddle_write_owner_or_probe_fn, "litebucket_write_owner_addr_or_probe", %i[string out_buf size_t], :ssize_t, blocking: true)
    end

    def fiddle_invalidate_cached_owner_fn
      bind_native(:@fiddle_invalidate_cached_owner_fn, "litebucket_invalidate_cached_owner", %i[string], :void)
    end

    def fiddle_replicate_start_fn
      bind_native(:@fiddle_replicate_start_fn, "litebucket_replicate_start", %i[string out_buf size_t], :int64, blocking: true)
    end

    def fiddle_replicate_status_fn
      bind_native(:@fiddle_replicate_status_fn, "litebucket_replicate_status", %i[int64 out_buf size_t], :ssize_t)
    end

    def fiddle_replicate_stop_fn
      bind_native(:@fiddle_replicate_stop_fn, "litebucket_replicate_stop", %i[int64 out_buf size_t], :ssize_t, blocking: true)
    end

    def fiddle_notify_remote_commit_fn
      bind_native(:@fiddle_notify_remote_commit_fn, "litebucket_notify_remote_commit", %i[string int64], :int)
    end

    def fiddle_branch_fn
      bind_native(:@fiddle_branch_fn, "litebucket_branch", %i[string string int int out_buf size_t], :ssize_t, blocking: true)
    end

    MAX_ANSWER = 64 * 1024 * 1024

    # Run a native operation that answers in JSON, exactly once. Yields an output buffer and its size.
    #
    # An answer that doesn't fit is dropped, and calling again would run the operation again. So the
    # buffer has room for any answer from the start.
    def run_json_op
      buf = NativeABI::OutBuf.uninitialized(MAX_ANSWER)
      len = yield buf, MAX_ANSWER
      raise "LiteBucket operation finished, but its answer is larger than 64 MB" if len < -MAX_ANSWER
      raise "LiteBucket native call failed" if len <= 0

      buf.read_bytes(len)
    end

    def read_c_string_from_handle_fn(fn, handle_id, initial_cap: 1024)
      buf = NativeABI::OutBuf.new(initial_cap)
      len = fn.call(handle_id, buf, buf.size)
      return nil if len == -1

      if len < 0
        buf = NativeABI::OutBuf.new(-len + 1)
        len = fn.call(handle_id, buf, buf.size)
      end
      return nil if len <= 0

      buf.read_bytes(len)
    end

    def read_c_string_from_fn(fn, initial_cap: 1024)
      buf = NativeABI::OutBuf.new(initial_cap)
      len = fn.call(buf, buf.size)
      if len < 0
        buf = NativeABI::OutBuf.new(-len + 1)
        len = fn.call(buf, buf.size)
      end
      return nil if len <= 0

      buf.read_bytes(len)
    end

    def default_sub_prefix(suffix)
      raw_url = effective_database_url
      base = if raw_url && litebucket_url_scheme?(raw_url)
               parsed = parse_url(raw_url)
               unless parsed
                 raise invalid_database_url(raw_url)
               end

               parsed[0]
             else
               default_prefix_from_env("app/primary")
             end
      root = base.sub(%r{/(?:primary|main)\z}, "")
      "#{root}/#{suffix}"
    end

    def normalized_host_cpu(host_cpu, host_os)
      case host_cpu.to_s.downcase
      when /x86_64|amd64|x64/ then "x86_64"
      when /aarch64|arm64/ then (host_os.to_s.downcase.include?("darwin") ? "arm64" : "aarch64")
      else host_cpu.to_s.downcase
      end
    end

    def present_value(val)
      return nil if val.nil?

      s = val.to_s.strip
      s.empty? ? nil : s
    end

    # Without `LANG`, Ruby doesn't know the encoding of what comes from the environment or the disk, and then JSON refuses an umlaut in it: the gem
    # `json` from 3.0 on, and older ones in some cases. What isn't UTF-8 at all is still refused.
    def as_utf8(value)
      case value
      when Hash then value.transform_values { |one| as_utf8(one) }
      when Array then value.map { |one| as_utf8(one) }
      when String then [Encoding::BINARY, Encoding::US_ASCII].include?(value.encoding) ? value.b.force_encoding("UTF-8") : value
      else value
      end
    end

    def truthy_value?(val)
      return val if val == true || val == false

      yes_or_no(val) == true
    end

    def parse_strict_int(name, raw)
      Integer(raw.to_s.strip, 10)
    rescue ArgumentError
      raise ArgumentError, "invalid integer for #{name}: #{raw.inspect}"
    end

    def validate_uri_component!(name, value)
      str = value.to_s
      if str.match?(/[&?#;\r\n\0]/)
        raise ArgumentError,
              "invalid LiteBucket URI #{name} #{shown(value.to_s, 200)}: must not contain &, ?, #, ;, CR, LF, or NUL"
      end

      str
    end

    def single_db_config_hash?(hash)
      hash.key?("adapter") || hash.key?("database") || hash.key?(:adapter) || hash.key?(:database) ||
        hash.values.none? { |v| v.is_a?(Hash) }
    end

    def local_sqlite_rails_db_entry?(entry)
      adapter = (entry["adapter"] || entry[:adapter]).to_s.strip.downcase
      return false unless adapter.empty? || adapter == "sqlite3" || adapter == "litebucket"

      db_val = (entry["database"] || entry[:database]).to_s.strip
      return false if db_val.include?("vfs=litebucket") || db_val == ":memory:"

      !db_val.empty? || !(entry["url"] || entry[:url]).to_s.strip.empty?
    end

    def normalize_rails_db_entry(entry, uri: nil)
      entry.delete("url")
      entry.delete(:url)
      sym_keys = entry.keys.any? { |k| k.is_a?(Symbol) } && entry.keys.none? { |k| k.is_a?(String) }
      adapter_key = sym_keys ? :adapter : "adapter"
      database_key = sym_keys ? :database : "database"

      db_val = entry["database"] || entry[:database]
      if db_val.to_s.include?("vfs=litebucket")
        existing_adapter = entry[adapter_key] || entry["adapter"] || entry[:adapter]
        if existing_adapter.nil? || existing_adapter.to_s.downcase == "litebucket"
          entry[adapter_key] = "sqlite3"
        end
        return entry
      end

      entry[adapter_key] = "sqlite3"
      entry[database_key] = uri || database_uri_from_env
      entry
    end

    def hash_uses_litebucket_vfs?(obj)
      return false unless obj.is_a?(Hash)

      obj.each do |k, v|
        return true if k.to_s == "database" && v.to_s.include?("vfs=litebucket")
        return true if v.is_a?(Hash) && hash_uses_litebucket_vfs?(v)
      end
      false
    end

    # `format` fills a placeholder up to its width. S3 takes no key with more than 1,024 bytes, so a larger width has never worked. It's
    # refused before anything fills it in.
    def check_template!(given)
      template = given.to_s.b
      return unless template.match?(/[<{]/)

      large = template.bytesize > 1024 || template.scan(PLACEHOLDER).any? do |inside, last| # the length first: the pattern takes seconds for 100 KB
        inside && (last == "{" || inside.include?("<")) && inside.gsub(/<[^>]*>/, " ").scan(/\d+/).any? { |number| number.to_i > 1024 }
      end
      raise ArgumentError, "invalid LiteBucket template #{shown(given.to_s, 200)}: S3 takes no key with more than 1,024 bytes" if large
    end
    private :check_template!

    # How often `sprintf` asks for the customer's name in this template. The gem fills it in with that, and it knows more than `%{tenant}`.
    # The widths don't matter for that, so each number is a small one here. A `0` in front of it is a flag, and has to stay.
    def customers_in(template)
      asked = 0
      format(template.gsub(/[1-9]\d*/, "1"), Hash.new { |_, name| name == :tenant ? (asked += 1).to_s : "1" })
      asked
    rescue ArgumentError, TypeError
      asked # it can't be filled in, so nobody opens it
    end

    # Where `tenanted_database_uri` puts the database of this customer: the name stays as it is. Refused is what
    # can't be a name there, because it would lead somewhere else, or because SQLite reads it as a part of the address.
    def render_tenant_prefix(template, tenant)
      # A second one can come from a name that was put into the template, and would lead to another database.
      unless template.scan(/%?\{tenant\}/).one?
        raise ArgumentError, "tenant prefix template must include `%{tenant}` or `{tenant}`, and only once"
      end

      name = tenant.to_s
      if name.strip.empty? || %w[. ..].include?(name) || name.match?(%r{[/\\%?#&;[:cntrl:]]})
        raise ArgumentError,
              "invalid LiteBucket tenant #{shown(name, 200)}: must not be empty, `.` or `..`, " \
              "nor contain / \\ % ? # & ; or control characters"
      end

      template.gsub(/%?\{tenant\}/) { name }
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
    rescue StandardError => e
      lost = e.message[/LITEBUCKET_LOST_COMMIT.*/m] or raise
      raise LostCommitError, lost
    end
  end
end

require_relative "litebucket/railtie" if defined?(Rails::Railtie)
