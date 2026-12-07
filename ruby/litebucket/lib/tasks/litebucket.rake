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

  desc "Permanently GDPR-shred every S3/R2 object under PREFIX (requires CONFIRM=1)"
  task :shred, [:prefix] => :environment do |_t, args|
    prefix = args[:prefix].to_s.strip
    abort("Usage: bin/rails 'litebucket:shred[tenants/acme/main]' CONFIRM=1") if prefix.empty?
    abort("Refusing to shred #{prefix.inspect} without CONFIRM=1") unless ENV["CONFIRM"] == "1"

    deleted = LiteBucket.shred_prefix!(prefix)
    puts "Shredded #{deleted} object(s) under #{prefix.inspect}."
  end

  desc "Stream local WAL SQLite DB(s) & tenants directory to S3/R2 (no Rails boot)"
  task :replicate do
    require "json"
    require "litebucket"

    default_prefix = LiteBucket.default_prefix_from_env("app/primary")
    dbs = []
    if (raw = LiteBucket.env_present("LITEBUCKET_REPLICATE_DBS"))
      raw.split(",").each do |item|
        path, prefix = item.strip.split("=", 2)
        next if path.to_s.strip.empty?

        prefix = default_prefix if prefix.to_s.strip.empty?
        dbs << { path: path.strip, prefix: prefix.strip }
      end
    elsif (single = LiteBucket.env_present("LITEBUCKET_REPLICATE_DB"))
      dbs << { path: single, prefix: default_prefix }
    elsif LiteBucket.env_present("LITEBUCKET_TENANTS_DIR").nil? && File.exist?("storage/production.sqlite3")
      dbs << { path: "storage/production.sqlite3", prefix: default_prefix }
    end

    tenants_dir = LiteBucket.env_present("LITEBUCKET_TENANTS_DIR")
    lock_file = LiteBucket.env_present("LITEBUCKET_LOCK_FILE")

    if dbs.empty? && tenants_dir.nil?
      abort("Set LITEBUCKET_REPLICATE_DBS='storage/production.sqlite3=v2/primary' and/or LITEBUCKET_TENANTS_DIR='storage/tenants'")
    end

    opts = {
      dbs: dbs,
      tenants_dir: tenants_dir,
      prefix_root: LiteBucket.env_present("LITEBUCKET_TENANTS_PREFIX") || "tenants",
      per_tenant_key: LiteBucket.truthy_env?("LITEBUCKET_PER_TENANT_KEY"),
      lock_file: lock_file,
      interval_ms: (LiteBucket.env_present("LITEBUCKET_REPLICATE_INTERVAL_MS") || "1000").to_i,
      once: LiteBucket.truthy_env?("LITEBUCKET_REPLICATE_ONCE")
    }
    if (v = LiteBucket.env_present("LITEBUCKET_CHECKPOINT_PAGES"))
      opts[:checkpoint_pages] = v.to_i
    end
    if (v = LiteBucket.env_present("LITEBUCKET_COMPACT_EVERY"))
      opts[:compact_every] = v.to_i
    end
    if (v = LiteBucket.env_present("LITEBUCKET_RETAIN_TXIDS"))
      opts[:retain_txids] = v.to_i
    end
    if (v = LiteBucket.env_present("LITEBUCKET_RETAIN_HOURS"))
      opts[:retain_hours] = v.to_i
    end

    final = LiteBucket.replicate(**opts)
    puts JSON.pretty_generate(final) if final
  end
end
