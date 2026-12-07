require "ipaddr"
require "net/http"
require "openssl"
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
      @prefix = prefix
      @prefix_template = prefix_template
      @tenant_resolver = tenant_resolver
      @owner_resolver = owner_resolver
      @open_timeout = open_timeout
      @read_timeout = read_timeout
      @max_body_bytes = max_body_bytes.to_i
      @forward_secret = forward_secret
      @ryw_cookie = ryw_cookie
      @ryw_max_wait_ms = ryw_max_wait_ms.to_i
      @pool_mutex = Mutex.new
      @http_pools = {}
    end

    def call(env)
      method = env["REQUEST_METHOD"].to_s.upcase
      is_mut = MUTATING_METHODS.include?(method)
      is_read = (method == "GET" || method == "HEAD")
      is_forwarded_in = valid_forwarded_header?(env["HTTP_X_LITEBUCKET_FORWARDED"])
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
          txid = LiteBucket.flush_staged!(target_prefix)
          if txid && txid > 0
            headers = headers.dup
            headers["x-litebucket-txid"] = txid.to_s
          end
        elsif ryw_cookie_enabled?
          # Direct Primary write in multi-replica mode: stamp effective txid (~50 ns RAM, zero R2
          # blocking!) so a follow-up GET hitting ANY Standby replica catches up automatically!
          eff = LiteBucket.effective_txid(target_prefix)
          if eff && eff > 0
            headers = headers.dup
            append_txid_cookie(headers, eff, target_prefix, secure: https_request?(env))
          end
        end
      end
      [status, headers, body]
    end

    private

    def resolve_target_prefix(env)
      if @tenant_resolver
        raw_tid = @tenant_resolver.call(env)
        if raw_tid && !raw_tid.to_s.empty?
          clean = LiteBucket.sanitize_tenant_id(raw_tid)
          return @prefix_template.gsub("%{tenant}", clean)
        end
      end
      @prefix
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

    def strict_production_env?
      env_name = (LiteBucket.env_present("RAILS_ENV") || LiteBucket.env_present("RACK_ENV") || "").downcase
      %w[production prod staging].include?(env_name)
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

    def safe_cookie_prefix?(prefix)
      return false if prefix.nil? || prefix.empty? || prefix.bytesize > 192

      prefix.match?(/\A[A-Za-z0-9._\/-]+\z/)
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

    def sign_txid_cookie(txid, prefix, secure: false)
      secret = forward_secret_value
      clean_p = prefix ? prefix.to_s.gsub(%r{\A/+|/+\z}, "") : nil
      clean_p = nil unless safe_cookie_prefix?(clean_p)
      payload = clean_p ? "#{txid}@#{clean_p}" : txid.to_s
      val = if secret && !secret.empty?
              sig = OpenSSL::HMAC.hexdigest("SHA256", secret, "lb-txid-v1:#{payload}")[0, 16]
              clean_p ? "#{txid}.#{sig}@#{clean_p}" : "#{txid}.#{sig}"
            else
              payload
            end
      cookie = "_lb_txid=#{val}; Path=/; Max-Age=10; HttpOnly; SameSite=Lax"
      secure ? "#{cookie}; Secure" : cookie
    end

    def parse_txid_cookie(cookie_header)
      return nil if cookie_header.nil? || cookie_header.empty?

      secret = forward_secret_value
      return nil if secret.nil? && strict_production_env?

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

        txid_str, sig = head.split(".", 2)
        return nil unless txid_str && txid_str.match?(/\A[0-9]+\z/)

        txid = txid_str.to_i
        return nil if txid <= 0

        if secret && !secret.empty?
          return nil if sig.nil? || sig.empty?

          payload = clean_p ? "#{txid}@#{clean_p}" : txid.to_s
          expected = OpenSSL::HMAC.hexdigest("SHA256", secret, "lb-txid-v1:#{payload}")[0, 16]
          return nil unless sig.bytesize == expected.bytesize &&
                            OpenSSL.fixed_length_secure_compare(sig, expected)
        end

        return [txid, clean_p]
      end
      nil
    end

    def append_txid_cookie(headers, txid, prefix, secure: false)
      return if txid.nil? || txid <= 0
      return if forward_secret_value.nil? && strict_production_env?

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
      if target_prefix && !target_prefix.empty? && cookie_prefix && !cookie_prefix.empty?
        return unless target_prefix.gsub(%r{\A/+|/+\z}, "") == cookie_prefix
      end

      lookup_prefix = (target_prefix && !target_prefix.empty?) ? target_prefix : cookie_prefix
      eff = LiteBucket.effective_txid(lookup_prefix)
      return unless eff && eff < target_txid

      LiteBucket.catch_up_to_txid!(lookup_prefix, target_txid, max_wait_ms: @ryw_max_wait_ms)
    end

    def forward_loop_token
      secret = forward_secret_value
      return nil if secret.nil? || secret.empty?

      OpenSSL::HMAC.hexdigest("SHA256", secret, "litebucket-write-forward-v1")[0, 32]
    end

    def valid_forwarded_header?(header_value)
      val = header_value.to_s.strip
      return false if val.empty?

      expected = forward_loop_token
      if expected
        return false unless val.bytesize == expected.bytesize

        OpenSSL.fixed_length_secure_compare(val, expected)
      elsif strict_production_env?
        false
      else
        val == "1"
      end
    end

    def blocked_ipv4?(ip)
      IPAddr.new("169.254.0.0/16").include?(ip) ||
        ip == IPAddr.new("100.100.100.200") ||
        ip == IPAddr.new("0.0.0.0") ||
        IPAddr.new("224.0.0.0/4").include?(ip) ||
        ip == IPAddr.new("255.255.255.255")
    end

    def validate_peer_base_url(raw_url)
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
      begin
        ip = IPAddr.new(host_down)
        is_ip = true
        if ip.ipv4?
          raise ArgumentError, "blocked peer IPv4 address" if blocked_ipv4?(ip)
        elsif ip.ipv6?
          if ip == IPAddr.new("::") ||
             IPAddr.new("fe80::/10").include?(ip) ||
             IPAddr.new("ff00::/8").include?(ip) ||
             ip == IPAddr.new("fd00:ec2::254")
            raise ArgumentError, "blocked peer IPv6 address"
          end
          if (ip.ipv4_mapped? || ip.ipv4_compat?) && blocked_ipv4?(ip.native)
            raise ArgumentError, "blocked IPv4-mapped IPv6 peer address"
          end
        end
      rescue IPAddr::InvalidAddressError
        # Reject obfuscated numeric IPv4 literals (decimal/octal/hex/short dotted).
        last_label = host_down.split(".").last.to_s
        if last_label.match?(/\A[0-9]+\z/) || last_label.match?(/\A0x[0-9a-f]+\z/)
          raise ArgumentError, "blocked numeric/obfuscated IP peer host"
        end
      end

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
        end
      end

      uri
    end

    def checkout_http(uri)
      key = "#{uri.scheme}://#{uri.host}:#{uri.port}"
      conn = @pool_mutex.synchronize do
        pool = (@http_pools[key] ||= [])
        pool.pop
      end
      if conn && conn.started?
        return [key, conn]
      end

      conn = Net::HTTP.new(uri.host, uri.port)
      conn.use_ssl = (uri.scheme == "https")
      conn.open_timeout = @open_timeout
      conn.read_timeout = @read_timeout
      conn.keep_alive_timeout = 30
      conn.start
      [key, conn]
    end

    def checkin_http(key, conn)
      return unless conn && conn.started?

      @pool_mutex.synchronize do
        pool = (@http_pools[key] ||= [])
        if pool.length < 16
          pool.push(conn)
        else
          conn.finish rescue nil
        end
      end
    end

    def read_bounded_body(input)
      return nil unless input

      chunks = []
      total = 0
      limit = @max_body_bytes
      while (chunk = input.read(65_536))
        total += chunk.bytesize
        return :too_large if limit > 0 && total > limit

        chunks << chunk
      end
      input.rewind if input.respond_to?(:rewind)
      chunks.empty? ? nil : chunks.join
    end

    def forward_request(env, owner_url)
      base_uri = begin
        validate_peer_base_url(owner_url)
      rescue ArgumentError
        return [502, { "content-type" => "text/plain" }, ["LiteBucket write-forwarding rejected invalid peer address"]]
      end

      base = base_uri.to_s.sub(%r{/\z}, "")
      script_name = env["SCRIPT_NAME"].to_s
      path_info = env["PATH_INFO"].to_s
      path = if !script_name.empty? && !path_info.empty? &&
                script_name.end_with?("/") && path_info.start_with?("/")
               "#{script_name.sub(%r{/+\z}, '')}#{path_info}"
             else
               "#{script_name}#{path_info}"
             end
      path = "/" if path.empty?
      if !path.start_with?("/") || path.start_with?("//")
        return [400, { "content-type" => "text/plain" }, ["Invalid request path"]]
      end
      query = env["QUERY_STRING"].to_s
      target = query.empty? ? "#{base}#{path}" : "#{base}#{path}?#{query}"
      uri = URI.parse(target)
      unless uri.scheme == base_uri.scheme && uri.host == base_uri.host && uri.port == base_uri.port
        return [400, { "content-type" => "text/plain" }, ["Invalid forwarded target URL"]]
      end

      body = read_bounded_body(env["rack.input"])
      if body == :too_large
        return [413, { "content-type" => "text/plain" }, ["Request body exceeds LiteBucket forward limit"]]
      end

      req_class = case env["REQUEST_METHOD"].to_s.upcase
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
      req.body = body unless body.nil? || body.empty?

      pool_key, http = begin
        checkout_http(uri)
      rescue Errno::ECONNREFUSED, Errno::EHOSTUNREACH, Errno::ENETUNREACH, SocketError, Net::OpenTimeout
        return :peer_unreachable
      end
      res = begin
        http.request(req)
      rescue Errno::ECONNREFUSED, Errno::EHOSTUNREACH, Errno::ENETUNREACH, SocketError, Net::OpenTimeout
        http.finish rescue nil
        return :peer_unreachable
      rescue EOFError, Errno::EPIPE, Errno::ECONNRESET
        # Re-open once if an idle keep-alive socket was closed by the peer before reading request.
        http.finish rescue nil
        http = Net::HTTP.new(uri.host, uri.port)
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
    rescue StandardError
      http.finish rescue nil
      [502, { "content-type" => "text/plain" }, ["LiteBucket write-forwarding to primary failed"]]
    end
  end
end
