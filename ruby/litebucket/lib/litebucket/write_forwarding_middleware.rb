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

    def initialize(
      app,
      prefix: nil,
      prefix_template: "tenants/%{tenant}/main",
      tenant_resolver: nil,
      owner_resolver: nil,
      open_timeout: 3,
      read_timeout: 30,
      max_body_bytes: DEFAULT_MAX_BODY_BYTES,
      forward_secret: nil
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
      @pool_mutex = Mutex.new
      @http_pools = {}
    end

    def call(env)
      method = env["REQUEST_METHOD"].to_s.upcase
      is_mut = MUTATING_METHODS.include?(method)
      is_forwarded_in = valid_forwarded_header?(env["HTTP_X_LITEBUCKET_FORWARDED"])

      if is_mut && !is_forwarded_in
        target_prefix = resolve_target_prefix(env)
        owner_url = resolve_owner_url(env, target_prefix)
        if owner_url && !owner_url.empty?
          result = forward_request(env, owner_url)
          if result != :peer_unreachable
            status, headers, body = result
            if status >= 200 && status < 400
              # Read-your-writes across horizontally scaled replicas: pull the freshly committed
              # LTX frame from S3/R2 into local L1 RAM right before returning so an immediate
              # browser `302 -> GET` on this replica sees the write in < 1 ms!
              LiteBucket.catch_up_prefix!(target_prefix)
            end
            return [status, headers, body]
          end
          # Peer refused connection before receiving the request (e.g. primary pod SIGKILLed or
          # restarting): fall through to local execution so SQLite's write-lease takeover claims
          # the expired lease seamlessly with zero 502 errors!
        end
      end

      status, headers, body = @app.call(env)
      if is_mut && is_forwarded_in && status >= 200 && status < 400
        # Primary handling a forwarded write: flush staged frames to S3/R2 (keeping our write
        # lease hot!) so the forwarding replica's catch-up observes the new LTX immediately.
        target_prefix = resolve_target_prefix(env)
        txid = LiteBucket.flush_staged!(target_prefix)
        if txid && txid > 0
          headers = headers.dup
          headers["x-litebucket-txid"] = txid.to_s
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

      LiteBucket.write_owner_addr(target_prefix)
    end

    def forward_loop_token
      secret = @forward_secret || %w[
        LITEBUCKET_FORWARD_SECRET
        LITEBUCKET_ENCRYPTION_KEY
        AWS_SECRET_ACCESS_KEY
        FILESYSTEM_SECRET_ACCESS_KEY
      ].map { |k| ENV[k] }.find { |v| v && !v.strip.empty? }
      return nil if secret.nil? || secret.empty?

      OpenSSL::HMAC.hexdigest("SHA256", secret, "litebucket-write-forward-v1")[0, 32]
    end

    def valid_forwarded_header?(header_value)
      return false if header_value.nil? || header_value.empty?

      expected = forward_loop_token
      if expected
        return false unless header_value.bytesize == expected.bytesize

        OpenSSL.fixed_length_secure_compare(header_value, expected)
      else
        header_value == "1"
      end
    end

    def validate_peer_base_url(raw_url)
      uri = URI.parse(raw_url.to_s.strip)
      unless %w[http https].include?(uri.scheme) && uri.host && !uri.host.empty?
        raise ArgumentError, "invalid peer scheme or host"
      end
      raise ArgumentError, "peer URL must not contain credentials" if uri.userinfo

      host_down = uri.host.downcase.delete_prefix("[").delete_suffix("]")
      raise ArgumentError, "blocked metadata peer host" if METADATA_HOSTS.include?(host_down)

      begin
        ip = IPAddr.new(host_down)
        # Reject AWS/GCP/Azure link-local metadata range 169.254.0.0/16 and unspecified 0.0.0.0/::.
        if IPAddr.new("169.254.0.0/16").include?(ip) || ip == IPAddr.new("0.0.0.0") || ip == IPAddr.new("::")
          raise ArgumentError, "blocked link-local or unspecified peer IP"
        end
      rescue IPAddr::InvalidAddressError
        # Hostname (already checked against METADATA_HOSTS above)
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

      base = owner_url.sub(%r{/\z}, "")
      path = env["PATH_INFO"].to_s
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

      headers = {}
      res.each_header do |k, v|
        lower = k.downcase
        next if HOP_BY_HOP_HEADERS.include?(lower) || lower == "x-litebucket-txid"

        headers[k] = v
      end
      # Signal forwarding occurred without leaking internal peer pod IP/URL to public clients.
      headers["x-litebucket-forwarded"] = "1"
      [res.code.to_i, headers, [res.body.to_s]]
    rescue StandardError
      http.finish rescue nil
      [502, { "content-type" => "text/plain" }, ["LiteBucket write-forwarding to primary failed"]]
    end
  end
end
