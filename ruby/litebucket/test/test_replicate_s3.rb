#!/usr/bin/env ruby
# frozen_string_literal: true

# Live RustFS integration test for `LiteBucket.replicate` / `LiteBucket.start_replicator`
# inside `liblitebucket.so` (Gear 1 Litestream-parity mode inside the Ruby gem — no CLI needed!):
#   1. Combined explicit `dbs` (production.sqlite3) + dynamic `tenants_dir` in one pool
#   2. Dynamic tenant discovery (`beta.sqlite3` created live -> replicated with ZERO restart)
#   3. Real 2-process Kamal deploy overlap via `lock_file` (`flock`):
#      - Container A holds lock & replicates
#      - Container B boots, waits cleanly (`waiting_for_lock: true`) with ZERO 412 split-brain
#      - SIGTERM to Container A -> Ruby Signal.trap fires immediately (zero GVL blocking),
#        runs final RPO=0 WAL drain, releases flock, exits 0
#      - Container B acquires lock seamlessly and ships post-handoff commits with ZERO 412s
#   4. Instant Gear 1 -> Gear 2 VFS interoperability: opens replicated `v2/primary`, `acme`,
#      and `beta` directly via `LiteBucket.database_uri` and verifies 100% of rows!

require "fileutils"
require "json"
require "securerandom"
require "sqlite3"
require "tmpdir"
require "litebucket"

EXT_PATH = ENV.fetch("LITEBUCKET_EXT_PATH") do
  File.expand_path("../../../target/release/#{LiteBucket.native_lib_filename}", __dir__)
end
raise "Missing liblitebucket shared library at #{EXT_PATH}" unless File.exist?(EXT_PATH)

ENV["AWS_ENDPOINT_URL"] ||= "http://127.0.0.1:8989"
ENV["AWS_REGION"] ||= "us-east-1"
ENV["AWS_ACCESS_KEY_ID"] ||= "lsadmin"
ENV["AWS_SECRET_ACCESS_KEY"] ||= "lsadminsecret"
ENV["AWS_USE_PATH_STYLE_ENDPOINT"] ||= "true"
ENV["LITEBUCKET_BUCKET"] ||= "litebucket-demo"
ENV["LITEBUCKET_EXT_PATH"] = EXT_PATH

LiteBucket.register!(EXT_PATH, required: true)
doctor = LiteBucket.doctor
raise "LiteBucket.doctor failed: #{doctor.inspect}" unless doctor["ok"] == true

RUN_ID = SecureRandom.hex(6)
ROOT_PREFIX = "ci-gem-rep-#{RUN_ID}"
PRIMARY_PREFIX = "#{ROOT_PREFIX}/primary"
TENANTS_ROOT = "#{ROOT_PREFIX}/tenants"

def create_wal_db(path, value)
  db = SQLite3::Database.new(path)
  db.execute("PRAGMA journal_mode=WAL;")
  db.execute("CREATE TABLE IF NOT EXISTS records (id INTEGER PRIMARY KEY AUTOINCREMENT, val TEXT NOT NULL);")
  db.execute("INSERT INTO records (val) VALUES (?);", [value])
  db.close
end

def append_wal_row(path, value)
  db = SQLite3::Database.new(path)
  db.busy_timeout = 5000
  db.execute("INSERT INTO records (val) VALUES (?);", [value])
  db.close
end

WORKER_SCRIPT = <<~RUBY
  require "json"
  require "litebucket"

  $stdout.sync = true
  LiteBucket.register!(ENV.fetch("LITEBUCKET_EXT_PATH"), required: true)
  cfg = JSON.parse(ENV.fetch("REP_CFG"))
  status_file = ENV.fetch("STATUS_FILE")

  handle = LiteBucket.start_replicator(
    dbs: cfg["dbs"],
    tenants_dir: cfg["tenants_dir"],
    prefix_root: cfg["prefix_root"],
    lock_file: cfg["lock_file"],
    interval_ms: 40,
    checkpoint_pages: 100,
    compact_every: 0
  )

  stop = false
  %w[TERM INT].each { |sig| Signal.trap(sig) { stop = true } }

  until stop || handle.finished?
    st = handle.status
    File.write(status_file, JSON.generate(st)) if st
    sleep(0.03)
  end

  final = handle.stop!
  File.write(status_file, JSON.generate(final)) if final
RUBY

Dir.mktmpdir("lb-gem-rep-") do |dir|
  tenants_dir = File.join(dir, "tenants")
  FileUtils.mkdir_p(tenants_dir)

  primary_path = File.join(dir, "production.sqlite3")
  acme_path = File.join(tenants_dir, "acme.sqlite3")
  beta_path = File.join(tenants_dir, "beta.sqlite3")
  lock_path = File.join(dir, "litebucket.lock")

  create_wal_db(primary_path, "primary-boot")
  create_wal_db(acme_path, "acme-boot")

  cfg_json = JSON.generate({
    dbs: [{ path: primary_path, prefix: PRIMARY_PREFIX }],
    tenants_dir: tenants_dir,
    prefix_root: TENANTS_ROOT,
    lock_file: lock_path
  })

  status_a = File.join(dir, "status_a.json")
  status_b = File.join(dir, "status_b.json")
  worker_rb = File.join(dir, "worker.rb")
  File.write(worker_rb, WORKER_SCRIPT)

  env_base = {
    "LITEBUCKET_EXT_PATH" => EXT_PATH,
    "REP_CFG" => cfg_json
  }

  # 1. Start Container A (acquires flock & replicates primary + acme)
  pid_a = Process.spawn(env_base.merge("STATUS_FILE" => status_a), RbConfig.ruby, "-I#{File.expand_path('../lib', __dir__)}", worker_rb)

  st_a = nil
  150.times do
    if File.exist?(status_a)
      st_a = JSON.parse(File.read(status_a)) rescue nil
      break if st_a && st_a["waiting_for_lock"] == false && st_a["active_databases"] == 2 && st_a["total_syncs"].to_i >= 2
    end
    sleep(0.05)
  end
  raise "Container A failed to acquire lock & sync 2 DBs: #{st_a.inspect}" unless st_a && st_a["active_databases"] == 2
  puts "[1/5] PASS Container A acquired flock & synced primary + acme (syncs=#{st_a['total_syncs']})"

  # 2. Dynamically create tenant `beta.sqlite3` while Container A is running (zero restart!)
  create_wal_db(beta_path, "beta-dynamic")
  150.times do
    st_a = JSON.parse(File.read(status_a)) rescue nil
    break if st_a && st_a["active_databases"] == 3 && st_a["total_syncs"].to_i >= 3
    sleep(0.05)
  end
  raise "Container A did not dynamically discover beta.sqlite3: #{st_a.inspect}" unless st_a && st_a["active_databases"] == 3
  puts "[2/5] PASS dynamic tenant discovery: beta.sqlite3 replicated with ZERO restart (active=#{st_a['active_databases']})"

  # 3. Boot Container B during Kamal deploy overlap -> must wait cleanly on flock!
  pid_b = Process.spawn(env_base.merge("STATUS_FILE" => status_b), RbConfig.ruby, "-I#{File.expand_path('../lib', __dir__)}", worker_rb)

  st_b = nil
  100.times do
    if File.exist?(status_b)
      st_b = JSON.parse(File.read(status_b)) rescue nil
      break if st_b && st_b["waiting_for_lock"] == true
    end
    sleep(0.05)
  end
  raise "Expected Container B to wait on flock, got: #{st_b.inspect}" unless st_b && st_b["waiting_for_lock"] == true

  # Write pre-shutdown rows, then SIGTERM Container A -> triggers instant Ruby trap + final drain + flock release!
  append_wal_row(primary_path, "primary-pre-sigterm-drain")
  append_wal_row(acme_path, "acme-pre-sigterm-drain")
  Process.kill("TERM", pid_a)
  _, exit_a = Process.wait2(pid_a)
  raise "Container A exited non-zero on SIGTERM: #{exit_a.inspect}" unless exit_a.success?

  final_a = JSON.parse(File.read(status_a))
  raise "Container A had fenced prefixes: #{final_a.inspect}" unless final_a["fenced_prefixes"].empty?

  # Container B must now acquire flock seamlessly and sync post-handoff commits with ZERO 412s!
  150.times do
    st_b = JSON.parse(File.read(status_b)) rescue nil
    break if st_b && st_b["waiting_for_lock"] == false && st_b["active_databases"] == 3
    sleep(0.05)
  end
  raise "Container B did not take over flock cleanly: #{st_b.inspect}" unless st_b && st_b["waiting_for_lock"] == false && st_b["active_databases"] == 3

  append_wal_row(primary_path, "primary-post-handoff-b")
  append_wal_row(beta_path, "beta-post-handoff-b")
  sleep(0.15)
  Process.kill("TERM", pid_b)
  _, exit_b = Process.wait2(pid_b)
  raise "Container B exited non-zero on SIGTERM: #{exit_b.inspect}" unless exit_b.success?

  final_b = JSON.parse(File.read(status_b))
  raise "Container B hit 412 split-brain after handoff: #{final_b.inspect}" unless final_b["fenced_prefixes"].empty?
  puts "[3/5] PASS 2-process Kamal flock handoff + SIGTERM drain (0 fenced prefixes, B syncs=#{final_b['total_syncs']})"

  # 4. Gear 1 -> Gear 2 instant interoperability: read all 3 DBs directly from S3 via LiteBucket VFS!
  flags = SQLite3::Constants::Open::READONLY | SQLite3::Constants::Open::URI
  {
    PRIMARY_PREFIX => %w[primary-boot primary-pre-sigterm-drain primary-post-handoff-b],
    "#{TENANTS_ROOT}/acme" => %w[acme-boot acme-pre-sigterm-drain],
    "#{TENANTS_ROOT}/beta" => %w[beta-dynamic beta-post-handoff-b]
  }.each do |pfx, expected|
    uri = LiteBucket.database_uri(pfx, sync: :strict, disk_cache_mb: 0)
    db = SQLite3::Database.new(uri, flags: flags)
    rows = db.execute("SELECT val FROM records ORDER BY id ASC").flatten
    db.close
    raise "Gear 2 VFS mismatch for #{pfx}: expected #{expected.inspect}, got #{rows.inspect}" unless rows == expected
  end
  puts "[4/5] PASS Gear 1 -> Gear 2 VFS interop: primary + acme + beta 100% verified directly from S3!"

  # 5. The server loses its disk: the tenants come back, and the next pass has nothing to upload.
  new_disk = File.join(dir, "tenants-new-disk")
  handle = LiteBucket.start_replicator(tenants_dir: new_disk, prefix_root: TENANTS_ROOT, once: true)
  600.times { handle.finished? ? break : sleep(0.05) }
  final = handle.stop!
  raise "tenant restore failed: #{final.inspect}" unless final["finished"] && final["total_errors"].zero? && final["not_restored"].empty?
  raise "restored tenants were uploaded again: #{final.inspect}" unless final["total_syncs"].zero?
  { "acme" => 2, "beta" => 2 }.each do |tenant, count|
    path = File.join(new_disk, "#{tenant}.sqlite3")
    raise "#{tenant} was not restored" unless File.file?(path)
    db = SQLite3::Database.new(path)
    rows = db.execute("SELECT COUNT(*) FROM records").flatten.first
    db.close
    raise "#{tenant}: expected #{count} rows, got #{rows}" unless rows == count
  end
  puts "[5/5] PASS lost disk: acme + beta restored, nothing uploaded again"
  puts "ALL 5 RUBY GEM GEAR-1 REPLICATOR PROOFS PASSED!"
ensure
  [pid_a, pid_b].compact.each do |pid|
    Process.kill("KILL", pid) rescue nil
    Process.wait2(pid) rescue nil
  end
end
