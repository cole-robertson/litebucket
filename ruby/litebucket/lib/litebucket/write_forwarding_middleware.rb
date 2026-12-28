require "ipaddr"
require "net/http"
require "openssl"
require "resolv"
require "socket"
require "stringio"
require "uri"

module LiteBucket
  # Native in-process Rack middleware for horizontal multi-replica scaling on Rails, Sinatra,
  # or any Rack app!
  #
  # - GET / HEAD / OPTIONS always execute locally at L1 RAM speed (< 1 ms).
  # - POST / PUT / PATCH / DELETE check `LiteBucket.write_owner_addr` (~50 ns C-ABI lookup
  #   into `liblitebucket.so`, zero SQL or network round-trip).
  # - If another replica currently holds `write_lock.json` and advertised its LAN URL via
  #   `LITEBUCKET_ADVERTISE_ADDR`, the request is transparently proxied over a persistent
  #   keep-alive HTTP pool with HMAC-SHA256 loop protection, SSRF peer validation, and
  #   deterministic read-your-writes catch-up right after the primary commits!
  #
  # Usage in `config/application.rb`:
  #   config.middleware.use LiteBucket::WriteForwardingMiddleware
  class WriteForwardingMiddleware
    MUTATING_METHODS = %w[POST PUT PATCH DELETE].freeze
    HOP_BY_HOP_HEADERS = %w[
      connection keep-alive proxy-authenticate proxy-authorization
      te trailer trailers transfer-encoding upgrade content-length
    ].freeze
    DEFAULT_MAX_BODY_BYTES = 10 * 1024 * 1024 # 10 MiB
    TXID_COOKIE_TTL_SECS = 15
    POOL_IDLE_TTL_SECS = 5.0
    COMMIT_NOTIFY_PATH = "/_litebucket/notify".freeze
    NO_ANSWER = "The server that writes gave no answer. This may have been done or not, so look before you send it again.".freeze
    COMMIT_NOTIFY_REPLAY_WINDOW_SECS = 60
    COMMIT_PUSH_DEBOUNCE_SECS = 0.025
    STANDBY_PEER_TTL_SECS = 300
    MAX_KNOWN_STANDBY_PEERS = 32
    METADATA_HOSTS = %w[
      metadata.google.internal
      metadata.goog
      metadata
      169.254.169.254
      169.254.170.2
      fd00:ec2::254
    ].freeze

    FORWARD_SECRET_ENV_KEYS = %w[
      LITEBUCKET_FORWARD_SECRET
      LITEBUCKET_ENCRYPTION_KEY
      LITEBUCKET_SECRET_ACCESS_KEY
      S3_SECRET_ACCESS_KEY
      LITESTREAM_SECRET_ACCESS_KEY
      FILESYSTEM_SECRET_ACCESS_KEY
      AWS_SECRET_ACCESS_KEY
      SECRET_KEY_BASE
    ].freeze

    def initialize(
      app,
      prefix: nil,
      prefix_template: "tenants/%{tenant}/main",
      tenant_resolver: nil,
      owner_resolver: nil,
      open_timeout: 3,
      read_timeout: 30,
      max_body_bytes: DEFAULT_MAX_BODY_BYTES,
      forward_secret: nil,
      ryw_cookie: nil,
      ryw_max_wait_ms: 500
    )
      @app = app
      @prefix = prefix.to_s.empty? ? nil : LiteBucket.librarys_name(prefix)
      @prefix_template = prefix_template.to_s.empty? ? prefix_template : LiteBucket.librarys_name(prefix_template)
      @tenant_resolver = tenant_resolver
      # Said now, and not with every request.
      LiteBucket.send(:render_tenant_prefix, @prefix_template, "a") if tenant_resolver && !@prefix_template.to_s.empty?
      @owner_resolver = owner_resolver
      @open_timeout = open_timeout
      @read_timeout = read_timeout
      @max_body_bytes = max_body_bytes.to_i
      @forward_secret = forward_secret
      @ryw_cookie = ryw_cookie
      @ryw_max_wait_ms = ryw_max_wait_ms.to_i
      @pool_mutex = Mutex.new
      @http_pools = {}
      @peers_mutex = Mutex.new
      @known_standby_peers = {}
      @last_push_by_prefix = {}
    end

    def call(env)
      return @app.call(env) if ENV["LITEBUCKET_SPECULATIVE"] == "1" || LiteBucket.overlay?

      method = env["REQUEST_METHOD"].to_s.upcase
      path_info = env["PATH_INFO"].to_s

      # Intercept signed Primary -> Standby commit push invalidations for sub-RTT freshness.
      # Completely inert when `LITEBUCKET_ADVERTISE_ADDR` is unset.
      if horizontal_mode_enabled? && method == "POST" && path_info == COMMIT_NOTIFY_PATH
        return handle_commit_notify(env)
      end

      is_mut = MUTATING_METHODS.include?(method)
      is_read = (method == "GET" || method == "HEAD")
      is_forwarded_in = valid_forwarded_header?(env["HTTP_X_LITEBUCKET_FORWARDED"])
      if is_forwarded_in
        peer = verify_and_extract_standby_peer(env["HTTP_X_LITEBUCKET_PEER"])
        record_standby_peer(peer) if peer
      end
      target_prefix = (is_mut || is_read) ? resolve_target_prefix(env) : nil

      # Cross-replica read-your-writes: when a browser writes directly to Primary A and its
      # follow-up GET lands on Standby B milliseconds later, the signed `_lb_txid` watermark
      # cookie lets Standby B catch up cleanly (and is 100% inert when LITEBUCKET_ADVERTISE_ADDR
      # is unset, and ~50 ns RAM fast-path when already caught up!).
      if is_read && ryw_cookie_enabled?
        maybe_catch_up_from_txid_cookie(env["HTTP_COOKIE"], target_prefix)
      end

      if is_mut && !is_forwarded_in
        owner_url = resolve_owner_url(env, target_prefix).to_s.strip
        unless owner_url.empty?
          result = forward_request(env, owner_url)
          if result != :peer_unreachable
            status, headers, body, upstream_txid = result
            if status >= 200 && status < 400
              # Read-your-writes across horizontally scaled replicas: pull the freshly committed
              # LTX frame from S3/R2 into local L1 RAM right before returning so an immediate
              # browser `302 -> GET` on this replica sees the write in < 1 ms!
              caught = LiteBucket.catch_up_prefix!(target_prefix)
              if ryw_cookie_enabled?
                mark = [upstream_txid.to_i, caught.to_i].max
                append_txid_cookie(headers, mark, target_prefix, secure: https_request?(env)) if mark > 0
              end
            end
            return [status, headers, body]
          end
          # Peer refused connection before receiving the request (e.g. primary pod SIGKILLed or
          # restarting): evict any cached cold-owner entry and fall through to local execution so
          # SQLite's write-lease takeover claims the expired lease seamlessly with zero 502 errors!
          LiteBucket.invalidate_cached_owner(target_prefix) if target_prefix && !target_prefix.empty?
        end
      end

      status, headers, body = @app.call(env)
      if is_mut && status >= 200 && status < 400
        if is_forwarded_in
          # Primary handling a forwarded write: flush staged frames to S3/R2 (keeping our write
          # lease hot!) so the forwarding replica's catch-up observes the new LTX immediately.
          # If that fails, the answer stays OK, as for every batched write: the commit goes on waiting for its
          # upload, and an error would make people write twice.
          txid = LiteBucket.flush_staged!(target_prefix)
          if txid && txid > 0
            headers = headers.dup
            headers["x-litebucket-txid"] = txid.to_s
            notify_standby_peers_async(target_prefix, txid)
          end
        elsif ryw_cookie_enabled?
          # Direct Primary write in multi-replica mode: stamp effective txid (~50 ns RAM, zero R2
          # blocking!) so a follow-up GET hitting ANY Standby replica catches up automatically,
          # and push an async invalidation to known standby peers for sub-RTT freshness.
          eff = LiteBucket.effective_txid(target_prefix)
          if eff && eff > 0
            headers = headers.dup
            append_txid_cookie(headers, eff, target_prefix, secure: https_request?(env))
            notify_standby_peers_async(target_prefix, eff)
          end
        end
      end
      [status, headers, body]
    end

    private

    # The customer's name goes in as it is, as in `tenanted_database_uri`: `Acme` and `acme` are two customers.
    def resolve_target_prefix(env)
      tenant = @tenant_resolver&.call(env)
      return @prefix if !tenant || tenant.to_s.empty? || @prefix_template.to_s.empty?

      LiteBucket.send(:render_tenant_prefix, @prefix_template, tenant)
    end

    def resolve_owner_url(env, target_prefix)
      if @owner_resolver
        return @owner_resolver.arity == 0 ? @owner_resolver.call : @owner_resolver.call(env)
      end

      addr = LiteBucket.write_owner_addr(target_prefix)
      return addr if addr && !addr.empty?

      # Cold multi-tenant DB not yet open locally: probe write_lock.json via 3s RAM cache
      # (completely inert when LITEBUCKET_ADVERTISE_ADDR is unset).
      if horizontal_mode_enabled? && target_prefix && !target_prefix.empty? &&
         LiteBucket.effective_txid(target_prefix).nil?
        return LiteBucket.write_owner_addr_or_probe(target_prefix)
      end

      nil
    end

    def horizontal_mode_enabled?
      !LiteBucket.env_present("LITEBUCKET_ADVERTISE_ADDR").nil?
    end

    def ryw_cookie_enabled?
      return @ryw_cookie unless @ryw_cookie.nil?

      horizontal_mode_enabled?
    end

    def dev_defaults_enabled?
      LiteBucket.truthy_env?("LITEBUCKET_DEV_DEFAULTS")
    end

    def allow_unsigned_cluster_tokens?
      return true if dev_defaults_enabled?

      env_name = (LiteBucket.env_present("RAILS_ENV") || LiteBucket.env_present("RACK_ENV") || "").downcase
      %w[development test].include?(env_name)
    end

    def forward_secret_value
      explicit = @forward_secret.to_s.strip
      return explicit unless explicit.empty?

      FORWARD_SECRET_ENV_KEYS.each do |k|
        v = LiteBucket.env_present(k)
        return v if v
      end
      nil
    end

    def txid_cookie_key
      secret = forward_secret_value
      return nil if secret.nil? || secret.empty?

      OpenSSL::HMAC.hexdigest("SHA256", secret, "litebucket-txid-cookie-key-v1")
    end

    def safe_cookie_prefix?(prefix)
      return false if prefix.nil? || prefix.empty? || prefix.bytesize > 192
      return false unless prefix.match?(/\A[A-Za-z0-9._\/-]+\z/)

      !prefix.split("/", -1).any? { |seg| seg.empty? || seg == "." || seg == ".." }
    end

    def https_request?(env)
      return true if env["rack.url_scheme"].to_s.strip.downcase == "https"
      return true if env["HTTPS"].to_s.strip.downcase == "on"
      return true if env["HTTP_X_FORWARDED_SSL"].to_s.strip.downcase == "on"
      return true if env["HTTP_X_FORWARDED_PROTO"].to_s.split(",").first.to_s.strip.downcase == "https"

      forwarded = env["HTTP_FORWARDED"].to_s
      unless forwarded.empty?
        first_hop = forwarded.split(",").first.to_s
        return true if first_hop.match?(/(?:\A|[;\s])proto\s*=\s*"?https"?(?:\z|[;\s])/i)
      end
      false
    end

    def sign_txid_cookie(txid, prefix, secure: false, now: Time.now.to_i)
      key = txid_cookie_key
      exp = now.to_i + TXID_COOKIE_TTL_SECS
      clean_p = prefix ? prefix.to_s.gsub(%r{\A/+|/+\z}, "") : nil
      clean_p = nil unless safe_cookie_prefix?(clean_p)
      payload = clean_p ? "#{txid}:#{exp}@#{clean_p}" : "#{txid}:#{exp}"
      val = if key
              sig = OpenSSL::HMAC.hexdigest("SHA256", key, "lb-txid-v2:#{payload}")[0, 32]
              clean_p ? "#{txid}.#{exp}.#{sig}@#{clean_p}" : "#{txid}.#{exp}.#{sig}"
            else
              clean_p ? "#{txid}.#{exp}@#{clean_p}" : "#{txid}.#{exp}"
            end
      cookie = "_lb_txid=#{val}; Path=/; Max-Age=10; HttpOnly; SameSite=Lax"
      secure ? "#{cookie}; Secure" : cookie
    end

    def parse_txid_cookie(cookie_header, now: Time.now.to_i)
      return nil if cookie_header.nil? || cookie_header.empty?

      key = txid_cookie_key
      return nil if key.nil? && !allow_unsigned_cluster_tokens?

      now_i = now.to_i
      cookie_header.split(";").each do |part|
        trimmed = part.strip
        next unless trimmed.start_with?("_lb_txid=")

        raw = trimmed.delete_prefix("_lb_txid=")
        head, raw_prefix = raw.split("@", 2)
        clean_p = nil
        if raw_prefix
          clean_p = raw_prefix.gsub(%r{\A/+|/+\z}, "")
          return nil unless safe_cookie_prefix?(clean_p)
        end

        fields = head.split(".", -1)
        return nil if fields.length < 2 || fields.length > 3

        txid_str, exp_str, sig = fields
        return nil unless txid_str && txid_str.match?(/\A[0-9]+\z/)
        return nil unless exp_str && exp_str.match?(/\A[0-9]+\z/)

        txid = txid_str.to_i
        exp = exp_str.to_i
        return nil if txid <= 0 || exp <= 0 || now_i > exp

        if key
          return nil if sig.nil? || sig.bytesize != 32

          payload = clean_p ? "#{txid}:#{exp}@#{clean_p}" : "#{txid}:#{exp}"
          expected = OpenSSL::HMAC.hexdigest("SHA256", key, "lb-txid-v2:#{payload}")[0, 32]
          return nil unless sig.bytesize == expected.bytesize &&
                            OpenSSL.fixed_length_secure_compare(sig, expected)
        elsif exp > now_i + TXID_COOKIE_TTL_SECS + 5
          return nil
        end

        return [txid, clean_p]
      end
      nil
    end

    def append_txid_cookie(headers, txid, prefix, secure: false)
      return if txid.nil? || txid <= 0
      return if txid_cookie_key.nil? && !allow_unsigned_cluster_tokens?
      # Without its database, the cookie would make pages of others wait.
      return unless prefix.to_s.empty? || safe_cookie_prefix?(prefix.to_s.gsub(%r{\A/+|/+\z}, ""))

      cookie_str = sign_txid_cookie(txid, prefix, secure: secure)
      existing_key = headers.keys.find { |k| k.to_s.downcase == "set-cookie" } || "set-cookie"
      existing = headers[existing_key]
      headers[existing_key] = if existing.nil?
                                cookie_str
                              elsif existing.is_a?(Array)
                                existing + [cookie_str]
                              else
                                [existing, cookie_str]
                              end
    end

    def maybe_catch_up_from_txid_cookie(cookie_header, target_prefix)
      parsed = parse_txid_cookie(cookie_header)
      return unless parsed

      target_txid, cookie_prefix = parsed
      norm_target = target_prefix && !target_prefix.empty? ? target_prefix.gsub(%r{\A/+|/+\z}, "") : nil
      norm_target = nil if norm_target && norm_target.empty?
      norm_cookie = cookie_prefix && !cookie_prefix.empty? ? cookie_prefix.gsub(%r{\A/+|/+\z}, "") : nil
      norm_cookie = nil if norm_cookie && norm_cookie.empty?
      return unless norm_target == norm_cookie

      lookup_prefix = norm_target
      eff = LiteBucket.effective_txid(lookup_prefix)
      return unless eff && eff < target_txid

      LiteBucket.catch_up_to_txid!(lookup_prefix, target_txid, max_wait_ms: @ryw_max_wait_ms)
    end

    def forward_loop_token
      secret = forward_secret_value
      return nil if secret.nil? || secret.empty?

      OpenSSL::HMAC.hexdigest("SHA256", secret, "litebucket-forward-header-v1")[0, 32]
    end

    def valid_forwarded_header?(header_value)
      val = header_value.to_s.strip
      return false if val.empty?

      expected = forward_loop_token
      if expected
        return false unless val.bytesize == expected.bytesize

        OpenSSL.fixed_length_secure_compare(val, expected)
      elsif allow_unsigned_cluster_tokens?
        val == "1"
      else
        false
      end
    end

    def blocked_ipv4?(ip, allow_loopback: false)
      IPAddr.new("0.0.0.0/8").include?(ip) ||
        (!allow_loopback && IPAddr.new("127.0.0.0/8").include?(ip)) ||
        IPAddr.new("169.254.0.0/16").include?(ip) ||
        ip == IPAddr.new("100.100.100.200") ||
        IPAddr.new("224.0.0.0/4").include?(ip) ||
        ip == IPAddr.new("255.255.255.255")
    end

    def blocked_ipv6?(ip, allow_loopback: false)
      return true if ip == IPAddr.new("::")
      return true if !allow_loopback && ip == IPAddr.new("::1")
      return true if IPAddr.new("fe80::/10").include?(ip)
      return true if IPAddr.new("ff00::/8").include?(ip)
      return true if ip == IPAddr.new("fd00:ec2::254")
      # NAT64 well-known prefix 64:ff9b::/96
      return true if IPAddr.new("64:ff9b::/96").include?(ip)
      # SIIT IPv4-mapped ::ffff:0:0/96 and IPv4-translated ::ffff:0:0:0/96
      return true if IPAddr.new("::ffff:0:0/96").include?(ip)
      return true if IPAddr.new("::ffff:0:0:0/96").include?(ip)
      return true if ip.ipv4_compat? && blocked_ipv4?(ip.native, allow_loopback: allow_loopback)

      false
    end

    def blocked_ip?(ip, allow_loopback: false)
      if ip.ipv4?
        blocked_ipv4?(ip, allow_loopback: allow_loopback)
      elsif ip.ipv6?
        blocked_ipv6?(ip, allow_loopback: allow_loopback)
      else
        true
      end
    end

    def validate_peer_base_url_with_policy(raw_url)
      str = raw_url.to_s.strip
      raise ArgumentError, "invalid peer URL" if str.empty? || str.match?(/[\x00-\x1f\s\\]/)

      uri = URI.parse(str)
      unless %w[http https].include?(uri.scheme) && uri.host && !uri.host.empty?
        raise ArgumentError, "invalid peer scheme or host"
      end
      raise ArgumentError, "peer URL must not contain credentials" if uri.userinfo
      if !uri.path.nil? && !uri.path.empty? && uri.path != "/"
        raise ArgumentError, "peer URL must not contain a non-empty path"
      end
      raise ArgumentError, "peer URL must not contain query or fragment" if uri.query || uri.fragment

      host_down = uri.host.downcase.delete_prefix("[").delete_suffix("]").sub(/\.+\z/, "")
      if METADATA_HOSTS.include?(host_down) ||
         %w[metadata.goog instance-data 100.100.100.200 fd00:ec2::254].include?(host_down)
        raise ArgumentError, "blocked metadata peer host"
      end

      is_ip = false
      parsed_ip = nil
      begin
        parsed_ip = IPAddr.new(host_down)
        is_ip = true
      rescue IPAddr::InvalidAddressError
        # Reject obfuscated numeric IPv4 literals (decimal/octal/hex/short dotted).
        last_label = host_down.split(".").last.to_s
        if last_label.match?(/\A[0-9]+\z/) || last_label.match?(/\A0x[0-9a-f]+\z/)
          raise ArgumentError, "blocked numeric/obfuscated IP peer host"
        end
      end

      explicitly_allowed = false
      allow_env = LiteBucket.env_present("LITEBUCKET_ALLOWED_PEERS")
      if allow_env
        allowed = allow_env.split(",").map { |e| e.strip.sub(%r{/\z}, "").downcase }.reject(&:empty?)
        unless allowed.empty?
          formatted_host = is_ip && host_down.include?(":") ? "[#{host_down}]" : host_down
          explicit_port = uri.port && !((uri.scheme == "http" && uri.port == 80) || (uri.scheme == "https" && uri.port == 443))
          origin = explicit_port ? "#{uri.scheme}://#{formatted_host}:#{uri.port}" : "#{uri.scheme}://#{formatted_host}"
          candidates = [
            host_down,
            formatted_host,
            "#{formatted_host}:#{uri.port}",
            "#{host_down}:#{uri.port}",
            origin
          ]
          unless candidates.any? { |c| allowed.include?(c) }
            raise ArgumentError, "peer URL host is not in LITEBUCKET_ALLOWED_PEERS"
          end
          explicitly_allowed = true
        end
      end

      allow_loopback = explicitly_allowed || dev_defaults_enabled?
      if parsed_ip
        if blocked_ip?(parsed_ip, allow_loopback: allow_loopback)
          raise ArgumentError, "blocked peer IP address"
        end
      elsif !allow_loopback && (host_down == "localhost" || host_down.end_with?(".localhost"))
        raise ArgumentError, "blocked loopback peer host"
      end

      [uri, allow_loopback]
    end

    def validate_peer_base_url(raw_url)
      uri, _allow_loopback = validate_peer_base_url_with_policy(raw_url)
      uri
    end

    def resolve_peer_addresses(host)
      addrs = Resolv.getaddresses(host)
      if addrs.empty?
        addrs = Addrinfo.getaddrinfo(host, nil, nil, :STREAM).map(&:ip_address).uniq
      end
      addrs
    rescue SocketError, Resolv::ResolvError
      []
    end

    def resolve_and_validate_peer_ip(uri, allow_loopback: false)
      host_down = uri.host.downcase.delete_prefix("[").delete_suffix("]").sub(/\.+\z/, "")
      begin
        ip = IPAddr.new(host_down)
        raise ArgumentError, "blocked peer IP address" if blocked_ip?(ip, allow_loopback: allow_loopback)

        return ip.to_s
      rescue IPAddr::InvalidAddressError
        # Domain name: resolve DNS and verify EVERY returned IP before pinning.
      end

      addrs = resolve_peer_addresses(host_down)
      raise ArgumentError, "peer DNS returned no addresses" if addrs.empty?

      validated = addrs.map do |raw_ip|
        ip = IPAddr.new(raw_ip)
        raise ArgumentError, "peer DNS resolved to blocked IP address" if blocked_ip?(ip, allow_loopback: allow_loopback)

        ip.to_s
      end
      validated.first
    end

    def checkout_http(uri, pinned_ip)
      key = "#{uri.scheme}://#{uri.host}:#{uri.port}@#{pinned_ip}"
      now = Process.clock_gettime(Process::CLOCK_MONOTONIC)
      conn = nil
      @pool_mutex.synchronize do
        pool = (@http_pools[key] ||= [])
        while (entry = pool.pop)
          candidate, checked_in_at = entry
          if candidate && candidate.started? && (now - checked_in_at) <= POOL_IDLE_TTL_SECS
            conn = candidate
            break
          else
            candidate.finish rescue nil
          end
        end
      end
      return [key, conn] if conn

      conn = Net::HTTP.new(uri.host, uri.port)
      conn.ipaddr = pinned_ip
      conn.use_ssl = (uri.scheme == "https")
      conn.open_timeout = @open_timeout
      conn.read_timeout = @read_timeout
      conn.keep_alive_timeout = 30
      conn.max_retries = 0 # Net::HTTP sends a PUT or DELETE without an answer again by itself, and it may have been done
      conn.start
      [key, conn]
    end

    def checkin_http(key, conn)
      return unless conn && conn.started?

      now = Process.clock_gettime(Process::CLOCK_MONOTONIC)
      @pool_mutex.synchronize do
        pool = (@http_pools[key] ||= [])
        if pool.length < 16
          pool.push([conn, now])
        else
          conn.finish rescue nil
        end
      end
    end

    def percent_encode_non_ascii(str)
      str.b.gsub(/[^[:ascii:]]| /) { |ch| format("%%%02X", ch.getbyte(0)) }
    end

    def build_forward_request_target(env)
      req_uri = env["REQUEST_URI"].to_s
      if req_uri.start_with?("/") && !req_uri.start_with?("//") && !req_uri.match?(/[\x00-\x1f\x7f]/)
        return percent_encode_non_ascii(req_uri)
      end

      script_name = env["SCRIPT_NAME"].to_s
      path_info = env["PATH_INFO"].to_s
      path = if !script_name.empty? && !path_info.empty? &&
                script_name.end_with?("/") && path_info.start_with?("/")
               "#{script_name.sub(%r{/+\z}, '')}#{path_info}"
             else
               "#{script_name}#{path_info}"
             end
      path = "/" if path.empty?
      return nil if !path.start_with?("/") || path.start_with?("//") || path.match?(/[\x00-\x1f\x7f]/)

      encoded_path = percent_encode_non_ascii(path)
      query = env["QUERY_STRING"].to_s
      return nil if query.match?(/[\x00-\x1f\x7f]/)

      query.empty? ? encoded_path : "#{encoded_path}?#{percent_encode_non_ascii(query)}"
    end

    # From its beginning: `Rack::MethodOverride` and others have often read it before us. Afterwards, the app can read it, too.
    # `:gone` if it can't be read a second time, which Rack 3 allows. Without that, the other server would save an empty form.
    def read_bounded_body(env)
      input = env["rack.input"]
      return nil unless input

      again = begin
        input.rewind
        true
      rescue StandardError # NoMethodError, too
        false
      end
      chunks = []
      total = 0
      limit = @max_body_bytes
      while (chunk = input.read(65_536))
        total += chunk.bytesize
        return :too_large if limit > 0 && total > limit

        chunks << chunk
      end
      input.rewind if again
      # Without a length, only what others have found in it says that there was something.
      return :gone if total < env["CONTENT_LENGTH"].to_i || (total.zero? && env["rack.request.form_hash"]&.any?)

      body = chunks.join
      env["rack.input"] = StringIO.new(body) unless again
      body.empty? ? nil : body
    end

    def forward_request(env, owner_url)
      base_uri, pinned_ip = begin
        u, allow_loopback = validate_peer_base_url_with_policy(owner_url)
        ip = resolve_and_validate_peer_ip(u, allow_loopback: allow_loopback)
        [u, ip]
      rescue ArgumentError
        return [502, { "content-type" => "text/plain" }, ["LiteBucket write-forwarding rejected invalid peer address"]]
      end

      base = base_uri.to_s.sub(%r{/\z}, "")
      request_target = build_forward_request_target(env)
      if request_target.nil?
        return [400, { "content-type" => "text/plain" }, ["Invalid request path"]]
      end

      target = "#{base}#{request_target}"
      uri = begin
        URI.parse(target)
      rescue URI::InvalidURIError
        return [400, { "content-type" => "text/plain" }, ["Invalid forwarded target URL"]]
      end
      unless uri.scheme == base_uri.scheme && uri.host == base_uri.host && uri.port == base_uri.port
        return [400, { "content-type" => "text/plain" }, ["Invalid forwarded target URL"]]
      end

      body = read_bounded_body(env)
      if body == :too_large
        return [413, { "content-type" => "text/plain" }, ["Request body exceeds LiteBucket forward limit"]]
      end

      method_str = env["REQUEST_METHOD"].to_s.upcase
      idempotent = !MUTATING_METHODS.include?(method_str)
      req_class = case method_str
                  when "POST" then Net::HTTP::Post
                  when "PUT" then Net::HTTP::Put
                  when "PATCH" then Net::HTTP::Patch
                  when "DELETE" then Net::HTTP::Delete
                  else Net::HTTP::Post
                  end

      req = req_class.new(uri.request_uri)
      env.each do |k, v|
        next unless k.start_with?("HTTP_")

        header = k.sub(/\AHTTP_/, "").split("_").map(&:capitalize).join("-")
        lower = header.downcase
        next if HOP_BY_HOP_HEADERS.include?(lower) || lower == "x-litebucket-forwarded"

        req[header] = v
      end
      req["Content-Type"] = env["CONTENT_TYPE"] if env["CONTENT_TYPE"] && !env["CONTENT_TYPE"].empty?
      req["X-LiteBucket-Forwarded"] = forward_loop_token || "1"
      if (my_addr = LiteBucket.env_present("LITEBUCKET_ADVERTISE_ADDR")) &&
         (peer_hdr = sign_standby_peer_header(my_addr))
        req["X-LiteBucket-Peer"] = peer_hdr
      end
      req.body = body unless [nil, "", :gone].include?(body)
      req["Accept-Encoding"] = "identity" if req.decode_content # or Net::HTTP unpacks the answer, and its length says nothing

      pool_key, http = begin
        checkout_http(uri, pinned_ip)
      rescue Errno::ECONNREFUSED, Errno::EHOSTUNREACH, Errno::ENETUNREACH, SocketError, Net::OpenTimeout
        return :peer_unreachable
      end
      # Not before: if nobody is there, that's no harm. The app here has what others have found in the form.
      if body == :gone
        checkin_http(pool_key, http)
        return [500, { "content-type" => "text/plain" }, ["LiteBucket couldn't forward this request: its body was read before, and can't be read again. " \
                                                          "Put Rack::RewindableInput::Middleware first in the middleware stack"]]
      end
      res = begin
        http.request(req)
      rescue Errno::ECONNREFUSED, Errno::EHOSTUNREACH, Errno::ENETUNREACH, SocketError, Net::OpenTimeout
        http.finish rescue nil
        return :peer_unreachable
      rescue EOFError, Errno::EPIPE, Errno::ECONNRESET
        http.finish rescue nil
        # NEVER retry non-idempotent mutations (POST/PUT/PATCH/DELETE) once request bytes may
        # have been transmitted to the primary (prevents duplicate writes on mid-response crash).
        unless idempotent
          return [502, { "content-type" => "text/plain" }, [NO_ANSWER]]
        end

        http = Net::HTTP.new(uri.host, uri.port)
        http.ipaddr = pinned_ip
        http.use_ssl = (uri.scheme == "https")
        http.open_timeout = @open_timeout
        http.read_timeout = @read_timeout
        http.keep_alive_timeout = 30
        begin
          http.start
        rescue Errno::ECONNREFUSED, Errno::EHOSTUNREACH, Errno::ENETUNREACH, SocketError, Net::OpenTimeout
          return :peer_unreachable
        end
        http.request(req)
      end
      raise EOFError, "half an answer" if res.body && res.body.bytesize < res.content_length.to_i

      checkin_http(pool_key, http)

      upstream_txid = nil
      headers = {}
      res.each_capitalized_name do |k|
        lower = k.downcase
        vals = res.get_fields(k)
        next if vals.nil? || vals.empty?

        if lower == "x-litebucket-txid"
          v = vals.last
          upstream_txid = v.to_i if v.to_s.match?(/\A[0-9]+\z/)
          next
        end
        next if HOP_BY_HOP_HEADERS.include?(lower)

        if lower == "set-cookie"
          headers[lower] = vals.length == 1 ? vals.first : vals
        else
          headers[lower] = vals.join(", ")
        end
      end
      # Signal forwarding occurred without leaking internal peer pod IP/URL to public clients.
      headers["x-litebucket-forwarded"] = "1"
      [res.code.to_i, headers, [res.body.to_s], upstream_txid]
    rescue StandardError => e
      http.finish rescue nil
      [e.is_a?(Timeout::Error) ? 504 : 502, { "content-type" => "text/plain" }, [NO_ANSWER]]
    end

    def notify_hmac_key
      secret = forward_secret_value
      return nil if secret.nil? || secret.empty?

      OpenSSL::HMAC.hexdigest("SHA256", secret, "litebucket-notify-v1")
    end

    def sign_standby_peer_header(peer_url)
      key = notify_hmac_key
      return nil unless key

      trimmed = peer_url.to_s.strip.sub(%r{/+\z}, "")
      return nil if trimmed.empty?

      mac = OpenSSL::HMAC.hexdigest("SHA256", key, "peer:#{trimmed}")[0, 32]
      "#{trimmed}|#{mac}"
    end

    def verify_and_extract_standby_peer(raw_header)
      raw = raw_header.to_s.strip
      return nil if raw.empty?

      idx = raw.rindex("|")
      return nil unless idx

      url = raw[0...idx]
      sig = raw[(idx + 1)..]
      key = notify_hmac_key
      return nil unless key && sig && sig.bytesize == 32

      expected = OpenSSL::HMAC.hexdigest("SHA256", key, "peer:#{url}")[0, 32]
      return nil unless OpenSSL.fixed_length_secure_compare(sig, expected)

      uri, _allow_loopback = validate_peer_base_url_with_policy(url)
      uri.to_s.sub(%r{/+\z}, "")
    rescue ArgumentError
      nil
    end

    def record_standby_peer(peer_url)
      my_addr = LiteBucket.env_present("LITEBUCKET_ADVERTISE_ADDR")&.sub(%r{/+\z}, "")
      return if my_addr && my_addr.casecmp?(peer_url)

      now = Process.clock_gettime(Process::CLOCK_MONOTONIC)
      @peers_mutex.synchronize do
        @known_standby_peers.delete_if { |_k, seen| (now - seen) >= STANDBY_PEER_TTL_SECS }
        if @known_standby_peers.length >= MAX_KNOWN_STANDBY_PEERS && !@known_standby_peers.key?(peer_url)
          oldest = @known_standby_peers.min_by { |_k, seen| seen }&.first
          @known_standby_peers.delete(oldest) if oldest
        end
        @known_standby_peers[peer_url] = now
      end
    end

    def collect_standby_peers
      my_addr = LiteBucket.env_present("LITEBUCKET_ADVERTISE_ADDR")&.sub(%r{/+\z}, "")
      out = []
      if (raw = LiteBucket.env_present("LITEBUCKET_STANDBY_PEERS"))
        raw.split(",").each do |part|
          trimmed = part.strip.sub(%r{/+\z}, "")
          next if trimmed.empty?
          next if my_addr && my_addr.casecmp?(trimmed)

          begin
            validate_peer_base_url_with_policy(trimmed)
            out << trimmed unless out.any? { |x| x.casecmp?(trimmed) }
          rescue ArgumentError
            next
          end
        end
      end
      now = Process.clock_gettime(Process::CLOCK_MONOTONIC)
      @peers_mutex.synchronize do
        @known_standby_peers.delete_if { |_k, seen| (now - seen) >= STANDBY_PEER_TTL_SECS }
        @known_standby_peers.each_key do |k|
          out << k unless out.any? { |x| x.casecmp?(k) }
        end
      end
      out
    end

    def sign_commit_notify(prefix, txid, now: Time.now.to_i)
      key = notify_hmac_key
      return nil unless key

      ts = now.to_i
      mac = OpenSSL::HMAC.hexdigest("SHA256", key, "notify:#{ts}:#{txid.to_i}:#{prefix}")[0, 32]
      "#{ts}.#{mac}"
    end

    def verify_commit_notify?(sig_header, prefix, txid, now: Time.now.to_i)
      return false unless safe_cookie_prefix?(prefix) && txid.to_i > 0

      key = notify_hmac_key
      return false unless key

      ts_str, mac = sig_header.to_s.strip.split(".", 2)
      return false unless ts_str&.match?(/\A[0-9]+\z/) && mac && mac.bytesize == 32

      ts = ts_str.to_i
      return false if (now.to_i - ts).abs > COMMIT_NOTIFY_REPLAY_WINDOW_SECS

      expected = OpenSSL::HMAC.hexdigest("SHA256", key, "notify:#{ts}:#{txid.to_i}:#{prefix}")[0, 32]
      OpenSSL.fixed_length_secure_compare(mac, expected)
    end

    def handle_commit_notify(env)
      sig = env["HTTP_X_LITEBUCKET_NOTIFY_SIG"].to_s
      raw_body = read_bounded_body(env)
      return [413, { "content-type" => "text/plain" }, ["Notify body too large"]] if raw_body == :too_large

      parsed = begin
        JSON.parse(raw_body.to_s)
      rescue JSON::ParserError
        nil
      end
      unless parsed.is_a?(Hash)
        return [400, { "content-type" => "text/plain" }, ["Invalid notify payload"]]
      end

      prefix = parsed["prefix"].to_s.gsub(%r{\A/+|/+\z}, "")
      txid = parsed["txid"].to_i
      unless verify_commit_notify?(sig, prefix, txid)
        return [403, { "content-type" => "text/plain" }, ["Forbidden"]]
      end

      LiteBucket.notify_remote_commit!(prefix, txid)
      [204, {}, []]
    end

    def notify_standby_peers_async(prefix, txid)
      return unless horizontal_mode_enabled?

      clean_prefix = (prefix || LiteBucket.default_prefix_from_env("app/primary")).to_s.gsub(%r{\A/+|/+\z}, "")
      return unless safe_cookie_prefix?(clean_prefix) && txid.to_i > 0

      peers = collect_standby_peers
      return if peers.empty?

      sig = sign_commit_notify(clean_prefix, txid)
      return unless sig

      now = Process.clock_gettime(Process::CLOCK_MONOTONIC)
      should_send = @peers_mutex.synchronize do
        last = @last_push_by_prefix[clean_prefix]
        if last && (now - last) < COMMIT_PUSH_DEBOUNCE_SECS
          false
        else
          @last_push_by_prefix[clean_prefix] = now
          true
        end
      end
      return unless should_send

      payload = JSON.generate({ "prefix" => clean_prefix, "txid" => txid.to_i })
      Thread.new do
        peers.each do |peer|
          begin
            base_uri, allow_loopback = validate_peer_base_url_with_policy(peer)
            pinned_ip = resolve_and_validate_peer_ip(base_uri, allow_loopback: allow_loopback)
            http = Net::HTTP.new(base_uri.host, base_uri.port)
            http.ipaddr = pinned_ip
            http.use_ssl = (base_uri.scheme == "https")
            http.open_timeout = 0.5
            http.read_timeout = 0.5
            req = Net::HTTP::Post.new(COMMIT_NOTIFY_PATH)
            req["Content-Type"] = "application/json"
            req["X-LiteBucket-Notify-Sig"] = sig
            req.body = payload
            http.request(req)
          rescue StandardError
            next
          end
        end
      end
    end
  end
end
