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

  desc "Stream local WAL SQLite DB(s) & tenants directory to S3/R2 (Litestream-parity Gear 1, no Rails boot)"
  task :replicate do
    require "json"
    require "litebucket"

    dbs = []
    if (raw = ENV["LITEBUCKET_REPLICATE_DBS"].to_s.strip) && !raw.empty?
      raw.split(",").each do |item|
        path, prefix = item.strip.split("=", 2)
        next if path.to_s.empty?

        prefix = ENV.fetch("LITEBUCKET_PREFIX", "app/primary") if prefix.to_s.empty?
        dbs << { path: path.strip, prefix: prefix.strip }
      end
    elsif (single = ENV["LITEBUCKET_REPLICATE_DB"].to_s.strip) && !single.empty?
      dbs << { path: single, prefix: ENV.fetch("LITEBUCKET_PREFIX", "app/primary") }
    elsif ENV["LITEBUCKET_TENANTS_DIR"].to_s.strip.empty? && File.exist?("storage/production.sqlite3")
      dbs << { path: "storage/production.sqlite3", prefix: ENV.fetch("LITEBUCKET_PREFIX", "app/primary") }
    end

    tenants_dir = ENV["LITEBUCKET_TENANTS_DIR"].to_s.strip
    tenants_dir = nil if tenants_dir.empty?
    lock_file = ENV["LITEBUCKET_LOCK_FILE"].to_s.strip
    lock_file = nil if lock_file.empty?

    if dbs.empty? && tenants_dir.nil?
      abort("Set LITEBUCKET_REPLICATE_DBS='storage/production.sqlite3=v2/primary' and/or LITEBUCKET_TENANTS_DIR='storage/tenants'")
    end

    opts = {
      dbs: dbs,
      tenants_dir: tenants_dir,
      prefix_root: ENV.fetch("LITEBUCKET_TENANTS_PREFIX", "tenants"),
      per_tenant_key: %w[1 true yes].include?(ENV["LITEBUCKET_PER_TENANT_KEY"].to_s.downcase),
      lock_file: lock_file,
      interval_ms: ENV.fetch("LITEBUCKET_REPLICATE_INTERVAL_MS", "100").to_i,
      once: %w[1 true yes].include?(ENV["LITEBUCKET_REPLICATE_ONCE"].to_s.downcase)
    }
    opts[:checkpoint_pages] = ENV["LITEBUCKET_CHECKPOINT_PAGES"].to_i if ENV["LITEBUCKET_CHECKPOINT_PAGES"]
    opts[:compact_every] = ENV["LITEBUCKET_COMPACT_EVERY"].to_i if ENV["LITEBUCKET_COMPACT_EVERY"]
    opts[:retain_txids] = ENV["LITEBUCKET_RETAIN_TXIDS"].to_i if ENV["LITEBUCKET_RETAIN_TXIDS"]
    opts[:retain_hours] = ENV["LITEBUCKET_RETAIN_HOURS"].to_i if ENV["LITEBUCKET_RETAIN_HOURS"]

    final = LiteBucket.replicate(**opts)
    puts JSON.pretty_generate(final) if final
  end
end
