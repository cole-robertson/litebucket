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
end
