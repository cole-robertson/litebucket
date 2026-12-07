#!/usr/bin/env ruby
# frozen_string_literal: true

# Live 2-process multi-replica integration test against a real S3-compatible server (MinIO / RustFS).
# Proves:
#   1. LiteBucket.doctor passes against live S3 (If-None-Match: *, If-Match CAS, Range 206)
#   2. Direct Primary POST -> HMAC-signed `_lb_txid` cookie -> 0ms Standby GET (refresh_ms=60s) RYW
#   3. Forwarded Standby POST -> Primary flush -> instant Standby GET RYW (no internal URL leaked)
#   4. Forged `_lb_txid` cookie is rejected in RAM with zero hang (anti-DoS)
#   5. Cold multi-tenant POST on Standby B -> `write_owner_addr_or_probe` forwards to Primary A
#   6. Zero-502 SIGKILL Primary failover + `begin_shutdown_drain!` readiness probe (200 -> 503)

require "json"
require "net/http"
require "securerandom"
require "socket"
require "stringio"
require "uri"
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
ENV["LITEBUCKET_FORWARD_SECRET"] ||= "ci-multireplica-hmac-secret"

# 1. Verify live S3 doctor check
LiteBucket.register!(EXT_PATH, required: true)
doctor = LiteBucket.doctor
raise "LiteBucket.doctor failed: #{doctor.inspect}" unless doctor["ok"] == true

puts "[1/6] PASS LiteBucket.doctor: bucket=#{doctor["bucket"]} put_rtt=#{doctor["put_rtt_ms"]}ms range_rtt=#{doctor["range_rtt_ms"]}ms"

RUN_ID = SecureRandom.hex(6)
MAIN_PREFIX = "ci-mr-#{RUN_ID}/main"
COLD_TENANT = "cold#{RUN_ID}"

def free_port
  s = TCPServer.new("127.0.0.1", 0)
  p = s.addr[1]
  s.close
  p
end

port_a = free_port
port_b = free_port
url_a = "http://127.0.0.1:#{port_a}"
url_b = "http://127.0.0.1:#{port_b}"
ENV["LITEBUCKET_ALLOWED_PEERS"] ||= "#{url_a},#{url_b}"

WORKER_CODE = <<~RUBY
  require "json"
  require "stringio"
  require "webrick"
  require "sqlite3"
  require "litebucket"

  $stdout.sync = true
  port = ENV.fetch("PORT").to_i
  role = ENV.fetch("ROLE")
  main_prefix = ENV.fetch("MAIN_PREFIX")

  LiteBucket.register!(ENV.fetch("LITEBUCKET_EXT_PATH"), required: true)
  flags = SQLite3::Constants::Open::READWRITE | SQLite3::Constants::Open::CREATE | SQLite3::Constants::Open::URI
  main_uri = LiteBucket.database_uri(
    main_prefix,
    sync: :batched,
    flush_ms: 50,
    write_lease: true,
    refresh_ms: 60_000,
    disk_cache_mb: 0
  )
  db = SQLite3::Database.new(main_uri, flags: flags)
  db.busy_timeout = 12_000

  if role == "A"
    db.execute("CREATE TABLE IF NOT EXISTS items (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL)")
    db.execute("INSERT INTO items (name) VALUES (?)", ["seed-a"])
    LiteBucket.flush_staged!(main_prefix)
  else
    db.execute("SELECT COUNT(*) FROM items")
  end

  cold_dbs = {}
  open_cold = lambda do |pfx|
    cold_dbs[pfx] ||= begin
      c = SQLite3::Database.new(
        LiteBucket.database_uri(pfx, sync: :batched, flush_ms: 50, write_lease: true, refresh_ms: 60_000, disk_cache_mb: 0),
        flags: flags
      )
      c.busy_timeout = 12_000
      c
    end
  end

  rack_app = lambda do |env|
    path = env["PATH_INFO"]
    method = env["REQUEST_METHOD"]
    if path == "/health"
      code = LiteBucket.draining? ? 503 : 200
      [code, { "content-type" => "application/json" }, [JSON.generate(role: role, draining: LiteBucket.draining?)]]
    elsif path == "/drain" && method == "POST"
      flushed = LiteBucket.begin_shutdown_drain!
      [200, { "content-type" => "application/json" }, [JSON.generate(draining: LiteBucket.draining?, flushed: flushed)]]
    elsif path == "/items" && method == "GET"
      rows = db.execute("SELECT id, name FROM items ORDER BY id")
      [200, { "content-type" => "application/json" }, [JSON.generate(role: role, items: rows)]]
    elsif path == "/items" && method == "POST"
      body = JSON.parse(env["rack.input"].read)
      db.execute("INSERT INTO items (name) VALUES (?)", [body["name"]])
      [201, { "content-type" => "application/json" }, [JSON.generate(written_by: role, name: body["name"])]]
    elsif path.start_with?("/t/") && method == "POST"
      tid = path.split("/")[2]
      pfx = "tenants/\#{tid}/main"
      cdb = open_cold.call(pfx)
      cdb.execute("CREATE TABLE IF NOT EXISTS notes (id INTEGER PRIMARY KEY AUTOINCREMENT, text TEXT)")
      body = JSON.parse(env["rack.input"].read)
      cdb.execute("INSERT INTO notes (text) VALUES (?)", [body["text"]])
      [201, { "content-type" => "application/json" }, [JSON.generate(written_by: role, tenant: tid, text: body["text"])]]
    else
      [404, { "content-type" => "text/plain" }, ["not found"]]
    end
  end

  mw = LiteBucket::WriteForwardingMiddleware.new(
    rack_app,
    prefix: main_prefix,
    tenant_resolver: ->(env) { env["PATH_INFO"].start_with?("/t/") ? env["PATH_INFO"].split("/")[2] : nil }
  )

  server = WEBrick::HTTPServer.new(
    Port: port,
    BindAddress: "127.0.0.1",
    Logger: WEBrick::Log.new("/dev/null"),
    AccessLog: []
  )
  server.mount_proc("/") do |req, res|
    env = {
      "REQUEST_METHOD" => req.request_method,
      "PATH_INFO" => req.path,
      "QUERY_STRING" => req.query_string.to_s,
      "CONTENT_TYPE" => req.content_type.to_s,
      "rack.input" => StringIO.new(req.body.to_s)
    }
    req.header.each do |k, vals|
      env["HTTP_\#{k.upcase.tr("-", "_")}"] = vals.join(", ")
    end
    status, headers, body = mw.call(env)
    res.status = status
    headers.each do |k, v|
      if k.downcase == "set-cookie"
        Array(v).each { |c| res.cookies << c }
      else
        res[k] = v
      end
    end
    res.body = body.join
  end
  trap("TERM") { server.shutdown }
  server.start
RUBY

lib_dir = File.expand_path("../lib", __dir__)
base_env = ENV.to_h.merge("MAIN_PREFIX" => MAIN_PREFIX)

pid_a = spawn(base_env.merge("PORT" => port_a.to_s, "ROLE" => "A", "LITEBUCKET_ADVERTISE_ADDR" => url_a),
              RbConfig.ruby, "-I#{lib_dir}", "-e", WORKER_CODE)

def wait_ready(url)
  50.times do
    res = Net::HTTP.get_response(URI("#{url}/health")) rescue nil
    return if res && res.code == "200"
    sleep 0.1
  end
  raise "Worker at #{url} did not become ready in time"
end

pid_b = nil
begin
  wait_ready(url_a)
  pid_b = spawn(base_env.merge("PORT" => port_b.to_s, "ROLE" => "B", "LITEBUCKET_ADVERTISE_ADDR" => url_b),
                RbConfig.ruby, "-I#{lib_dir}", "-e", WORKER_CODE)
  wait_ready(url_b)

  # 2. Direct Primary A POST -> signed _lb_txid cookie -> 0ms Standby B GET (refresh_ms=60s!)
  t0 = Process.clock_gettime(Process::CLOCK_MONOTONIC)
  post_a = Net::HTTP.post(URI("#{url_a}/items"), JSON.generate(name: "direct-primary"), "Content-Type" => "application/json")
  post_a_ms = ((Process.clock_gettime(Process::CLOCK_MONOTONIC) - t0) * 1000).round(2)
  raise "Direct POST A failed: #{post_a.code} #{post_a.body}" unless post_a.code == "201"
  set_cookie = post_a.get_fields("set-cookie")&.find { |c| c.start_with?("_lb_txid=") }
  raise "Missing _lb_txid Set-Cookie on direct Primary A POST" unless set_cookie
  cookie_pair = set_cookie.split(";").first

  t1 = Process.clock_gettime(Process::CLOCK_MONOTONIC)
  get_req = Net::HTTP::Get.new("/items")
  get_req["Cookie"] = cookie_pair
  get_b = Net::HTTP.start("127.0.0.1", port_b) { |h| h.request(get_req) }
  ryw_ms = ((Process.clock_gettime(Process::CLOCK_MONOTONIC) - t1) * 1000).round(2)
  items_b = JSON.parse(get_b.body)["items"].map(&:last)
  raise "Direct Primary -> Standby RYW failed! Got #{items_b.inspect}" unless items_b.include?("direct-primary")
  puts "[2/6] PASS Direct Primary -> Standby RYW: primary_post=#{post_a_ms}ms standby_ryw_get=#{ryw_ms}ms"

  # 3. Forwarded Standby B POST -> Primary A flush -> instant Standby B GET RYW
  post_b = Net::HTTP.post(URI("#{url_b}/items"), JSON.generate(name: "forwarded-via-b"), "Content-Type" => "application/json")
  raise "Forwarded POST B failed: #{post_b.code} #{post_b.body}" unless post_b.code == "201"
  raise "Expected x-litebucket-forwarded=1" unless post_b["x-litebucket-forwarded"] == "1"
  raise "Internal peer URL leaked!" if post_b["x-litebucket-forwarded-to"]
  raise "Expected written_by=A" unless JSON.parse(post_b.body)["written_by"] == "A"
  get_b2 = Net::HTTP.get_response(URI("#{url_b}/items"))
  items_b2 = JSON.parse(get_b2.body)["items"].map(&:last)
  raise "Forwarded Standby RYW failed! Got #{items_b2.inspect}" unless items_b2.include?("forwarded-via-b")
  puts "[3/6] PASS Forwarded Standby POST -> Primary -> Standby RYW: items=#{items_b2.inspect}"

  # 4. Forged `_lb_txid` cookie rejected immediately in RAM (must not wait 500ms!)
  tf = Process.clock_gettime(Process::CLOCK_MONOTONIC)
  forged_req = Net::HTTP::Get.new("/items")
  forged_req["Cookie"] = "_lb_txid=999999999.deadbeefdeadbeef"
  forged_res = Net::HTTP.start("127.0.0.1", port_b) { |h| h.request(forged_req) }
  forged_ms = ((Process.clock_gettime(Process::CLOCK_MONOTONIC) - tf) * 1000).round(2)
  raise "Forged cookie request failed: #{forged_res.code}" unless forged_res.code == "200"
  raise "Forged cookie caused unexpected delay (#{forged_ms}ms >= 200ms)!" if forged_ms >= 200
  puts "[4/6] PASS Forged `_lb_txid` anti-DoS rejection: #{forged_ms}ms"

  # 5. Cold multi-tenant owner probe: Primary A owns COLD_TENANT, Standby B NEVER opened it
  cold_a = Net::HTTP.post(URI("#{url_a}/t/#{COLD_TENANT}"), JSON.generate(text: "cold-seed"), "Content-Type" => "application/json")
  raise "Cold A failed: #{cold_a.code}" unless cold_a.code == "201"
  sleep 0.15
  cold_b = Net::HTTP.post(URI("#{url_b}/t/#{COLD_TENANT}"), JSON.generate(text: "cold-forwarded"), "Content-Type" => "application/json")
  raise "Cold B failed: #{cold_b.code} #{cold_b.body}" unless cold_b.code == "201"
  cold_json = JSON.parse(cold_b.body)
  unless cold_json["written_by"] == "A" && cold_b["x-litebucket-forwarded"] == "1"
    raise "Expected cold tenant POST on B to forward to A! Got #{cold_json.inspect}"
  end
  puts "[5/6] PASS Cold multi-tenant owner probe: written_by=#{cold_json["written_by"]} forwarded=1"

  # 6. Zero-502 SIGKILL Primary failover + graceful shutdown drain barrier
  Process.kill("KILL", pid_a)
  Process.wait(pid_a) rescue nil
  pid_a = nil

  failover_res = Net::HTTP.post(URI("#{url_b}/items"), JSON.generate(name: "post-sigkill-failover"), "Content-Type" => "application/json")
  raise "SIGKILL failover returned #{failover_res.code} #{failover_res.body} (expected 201, zero 502s!)" unless failover_res.code == "201"
  raise "Expected B to take over write after A SIGKILL" unless JSON.parse(failover_res.body)["written_by"] == "B"

  h_before = Net::HTTP.get_response(URI("#{url_b}/health"))
  raise "Expected 200 before drain" unless h_before.code == "200"
  drain_res = Net::HTTP.post(URI("#{url_b}/drain"), "", "Content-Type" => "application/json")
  raise "Drain failed: #{drain_res.code}" unless drain_res.code == "200"
  h_after = Net::HTTP.get_response(URI("#{url_b}/health"))
  raise "Expected 503 after drain, got #{h_after.code}" unless h_after.code == "503"
  puts "[6/6] PASS Zero-502 SIGKILL failover (written_by=B) + Drain readiness barrier (200 -> 503)"
ensure
  if pid_a
    Process.kill("TERM", pid_a) rescue nil
    Process.wait(pid_a) rescue nil
  end
  if pid_b
    Process.kill("TERM", pid_b) rescue nil
    Process.wait(pid_b) rescue nil
  end
end
