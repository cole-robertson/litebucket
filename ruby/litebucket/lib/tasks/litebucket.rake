namespace :litebucket do
  desc "Verify S3/R2 bucket access, If-None-Match 412 fencing, If-Match CAS, Range reads, and RTT"
  task doctor: :environment do
    report = LiteBucket.doctor
    puts JSON.pretty_generate(report)
    abort("LiteBucket doctor check FAILED: #{report['error'] || 'unknown error'}") unless report["ok"]
  end

  desc "Show loaded LiteBucket VFS binary, SQLite integrity check, and open DB metrics"
  task status: :environment do
    LiteBucket.register!(required: true)
    conn = ActiveRecord::Base.connection
    integrity = conn.select_value("PRAGMA integrity_check;")
    puts "LiteBucket v#{LiteBucket::VERSION} (#{LiteBucket.loaded_path})"
    puts "Database:        #{ActiveRecord::Base.connection_db_config.database}"
    puts "Integrity check: #{integrity}"
    puts "Write owner:     #{LiteBucket.write_owner_addr || '(local / primary)'}"
    puts "--- Prometheus metrics ---"
    puts LiteBucket.prometheus_metrics
  end

  desc "Run PRAGMA integrity_check on the active LiteBucket database"
  task verify: :environment do
    LiteBucket.register!(required: true)
    res = ActiveRecord::Base.connection.select_value("PRAGMA integrity_check;")
    puts "PRAGMA integrity_check => #{res}"
    abort("Integrity check failed: #{res}") unless res.to_s == "ok"
  end

  desc "Trigger snapshot compaction + LTX garbage collection on the active database"
  task compact: :environment do
    LiteBucket.register!(required: true)
    LiteBucket.compact!
    puts "LiteBucket compaction + GC complete."
  end

  desc "Flush all staged LiteBucket writes to S3/R2 and release distributed write leases"
  task flush: :environment do
    count = LiteBucket.flush_all!
    puts "Flushed #{count} LiteBucket database(s)."
  end

  desc "Delete the database at PREFIX and its branches below that name (close it everywhere first, requires CONFIRM=1). With WITH_DATABASES_BELOW=1, every other database below it as well"
  task :shred, [:prefix] => :environment do |_t, args|
    prefix = args[:prefix].to_s.strip
    abort("Usage: bin/rails 'litebucket:shred[tenants/acme/main]' CONFIRM=1") if prefix.empty?
    abort("Refusing to shred #{prefix.inspect} without CONFIRM=1") unless ENV["CONFIRM"] == "1"

    begin
      deleted = LiteBucket.shred_prefix!(prefix, with_databases_below: LiteBucket.truthy_env?("WITH_DATABASES_BELOW"))
    rescue StandardError => e
      in_ruby = "LiteBucket.shred_prefix!(#{prefix.inspect}, with_databases_below: true)"
      abort(e.message.sub(in_ruby) { "bin/rails 'litebucket:shred[#{prefix}]' CONFIRM=1 WITH_DATABASES_BELOW=1" })
    end
    puts "Shredded #{deleted} object(s) under #{prefix.inspect}."
  end

  desc "Create an instant 1-PUT virtual CoW branch (or COPY=1 materialized clone) from FROM to TO"
  task :branch, [:from, :to] => :environment do |_t, args|
    from = args[:from].to_s.strip
    to = args[:to].to_s.strip
    abort("Usage: bin/rails 'litebucket:branch[prod/primary,staging/pr-42]' [COPY=1] [FORCE=1]") if from.empty? || to.empty?

    report = LiteBucket.branch(
      from: from,
      to: to,
      copy: LiteBucket.truthy_env?("COPY"),
      force: LiteBucket.truthy_env?("FORCE")
    )
    puts JSON.pretty_generate(report)
  end

  desc "Stream local WAL SQLite DB(s) & tenants directory to S3/R2 (no Rails boot)"
  task :replicate do
    require "json"
    require "litebucket"

    default_prefix = LiteBucket.default_prefix_from_env("app/primary")
    prefix_root = default_prefix.sub(%r{/(?:primary|main)\z}, "").gsub(%r{\A/+|/+\z}, "")
    dbs = []
    if (raw = LiteBucket.env_present("LITEBUCKET_REPLICATE_DBS"))
      items = raw.split(",").map(&:strip).reject(&:empty?)
      items.each do |item|
        path, prefix = item.split("=", 2)
        path = path.to_s.strip
        next if path.empty?

        prefix = prefix.to_s.strip
        if prefix.empty?
          if items.length == 1
            prefix = default_prefix
          else
            stem = File.basename(path, File.extname(path))
            prefix = prefix_root.empty? ? stem : "#{prefix_root}/#{stem}"
          end
        end
        dbs << { path: path, prefix: prefix }
      end
    elsif (single = LiteBucket.env_present("LITEBUCKET_REPLICATE_DB"))
      dbs << { path: single, prefix: default_prefix }
    elsif LiteBucket.env_present("LITEBUCKET_TENANTS_DIR").nil? && File.exist?("storage/production.sqlite3")
      dbs << { path: "storage/production.sqlite3", prefix: default_prefix }
    end

    seen_prefixes = {}
    dbs.each do |entry|
      # From a variable or the command line: it goes to the library as it is, so the backup stays where it is.
      entry[:prefix] = LiteBucket.as_it_is(entry[:prefix])
      norm = entry[:prefix].to_s.gsub(%r{\A/+|/+\z}, "")
      abort("Invalid empty LiteBucket replication prefix for #{entry[:path].inspect}") if norm.empty?
      if seen_prefixes.key?(norm)
        abort("Duplicate LiteBucket replication prefix #{norm.inspect} for #{seen_prefixes[norm].inspect} and #{entry[:path].inspect}; specify explicit path=prefix mappings")
      end
      seen_prefixes[norm] = entry[:path]
    end

    tenants_dir = LiteBucket.env_present("LITEBUCKET_TENANTS_DIR")
    lock_file = LiteBucket.env_present("LITEBUCKET_LOCK_FILE")

    if dbs.empty? && tenants_dir.nil?
      abort("Set LITEBUCKET_REPLICATE_DBS='storage/production.sqlite3=v2/primary' and/or LITEBUCKET_TENANTS_DIR='storage/tenants'")
    end

    parse_int = lambda do |key, val|
      Integer(val.to_s.strip, 10)
    rescue ArgumentError
      abort("Invalid integer for #{key}=#{val.inspect}")
    end

    opts = {
      dbs: dbs,
      tenants_dir: tenants_dir,
      prefix_root: LiteBucket.env_present("LITEBUCKET_TENANTS_PREFIX") || "tenants",
      per_tenant_key: LiteBucket.truthy_env?("LITEBUCKET_PER_TENANT_KEY"),
      lock_file: lock_file,
      interval_ms: parse_int.call("LITEBUCKET_REPLICATE_INTERVAL_MS", LiteBucket.env_present("LITEBUCKET_REPLICATE_INTERVAL_MS") || "1000"),
      once: LiteBucket.truthy_env?("LITEBUCKET_REPLICATE_ONCE")
    }
    if (v = LiteBucket.env_present("LITEBUCKET_CHECKPOINT_PAGES"))
      opts[:checkpoint_pages] = parse_int.call("LITEBUCKET_CHECKPOINT_PAGES", v)
    end
    if (v = LiteBucket.env_present("LITEBUCKET_COMPACT_EVERY"))
      opts[:compact_every] = parse_int.call("LITEBUCKET_COMPACT_EVERY", v)
    end
    if (v = LiteBucket.env_present("LITEBUCKET_RETAIN_TXIDS"))
      opts[:retain_txids] = parse_int.call("LITEBUCKET_RETAIN_TXIDS", v)
    end
    if (v = LiteBucket.env_present("LITEBUCKET_RETAIN_HOURS"))
      opts[:retain_hours] = parse_int.call("LITEBUCKET_RETAIN_HOURS", v)
    end

    final = LiteBucket.replicate(**opts)
    puts JSON.pretty_generate(final) if final
  end
end
