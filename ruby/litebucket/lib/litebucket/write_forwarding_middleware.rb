require "net/http"
require "uri"

module LiteBucket
  # Native in-process Rack middleware for horizontal multi-replica scaling on Rails, Sinatra,
  # or any Rack app!
  #
  # - GET / HEAD / OPTIONS always execute locally at L1 RAM speed (< 1 ms).
  # - POST / PUT / PATCH / DELETE check `LiteBucket.write_owner_addr` (~50 ns C-ABI lookup
  #   into `liblitebucket.so`, zero SQL or network round-trip).
  # - If another replica currently holds `write_lock.json` and advertised its LAN URL via
  #   `LITEBUCKET_ADVERTISE_ADDR`, the request is transparently proxied over the private LAN
  #   with `X-LiteBucket-Forwarded: 1` loop protection!
  #
  # Usage in `config/application.rb`:
  #   config.middleware.use LiteBucket::WriteForwardingMiddleware
  class WriteForwardingMiddleware
    MUTATING_METHODS = %w[POST PUT PATCH DELETE].freeze
    HOP_BY_HOP_HEADERS = %w[
      connection keep-alive proxy-authenticate proxy-authorization
      te trailers transfer-encoding upgrade content-length
    ].freeze

    def initialize(
      app,
      prefix: nil,
      prefix_template: "tenants/%{tenant}/main",
      tenant_resolver: nil,
      owner_resolver: nil,
      open_timeout: 3,
      read_timeout: 30
    )
      @app = app
      @prefix = prefix
      @prefix_template = prefix_template
      @tenant_resolver = tenant_resolver
      @owner_resolver = owner_resolver
      @open_timeout = open_timeout
      @read_timeout = read_timeout
    end

    def call(env)
      method = env["REQUEST_METHOD"].to_s.upcase
      if MUTATING_METHODS.include?(method) && env["HTTP_X_LITEBUCKET_FORWARDED"].nil?
        owner_url = resolve_owner_url(env)
        return forward_request(env, owner_url) if owner_url && !owner_url.empty?
      end
      @app.call(env)
    end

    private

    def resolve_owner_url(env)
      if @owner_resolver
        return @owner_resolver.arity == 0 ? @owner_resolver.call : @owner_resolver.call(env)
      end

      target_prefix = if @tenant_resolver
                        raw_tid = @tenant_resolver.call(env)
                        if raw_tid && !raw_tid.to_s.empty?
                          clean = LiteBucket.sanitize_tenant_id(raw_tid)
                          @prefix_template.gsub("%{tenant}", clean)
                        end
                      else
                        @prefix
                      end
      LiteBucket.write_owner_addr(target_prefix)
    end

    def forward_request(env, owner_url)
      base = owner_url.sub(%r{/\z}, "")
      path = env["PATH_INFO"].to_s
      path = "/" if path.empty?
      query = env["QUERY_STRING"].to_s
      target = query.empty? ? "#{base}#{path}" : "#{base}#{path}?#{query}"
      uri = URI.parse(target)

      http = Net::HTTP.new(uri.host, uri.port)
      http.use_ssl = (uri.scheme == "https")
      http.open_timeout = @open_timeout
      http.read_timeout = @read_timeout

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
        next if HOP_BY_HOP_HEADERS.include?(header.downcase)

        req[header] = v
      end
      req["Content-Type"] = env["CONTENT_TYPE"] if env["CONTENT_TYPE"] && !env["CONTENT_TYPE"].empty?
      req["X-LiteBucket-Forwarded"] = "1"

      if env["rack.input"]
        body = env["rack.input"].read
        env["rack.input"].rewind if env["rack.input"].respond_to?(:rewind)
        req.body = body unless body.nil? || body.empty?
      end

      res = http.request(req)
      headers = {}
      res.each_header do |k, v|
        next if HOP_BY_HOP_HEADERS.include?(k.downcase)

        headers[k] = v
      end
      headers["x-litebucket-forwarded-to"] = owner_url
      [res.code.to_i, headers, [res.body.to_s]]
    rescue StandardError => e
      [502, { "content-type" => "text/plain" }, ["LiteBucket write-forwarding to #{owner_url} failed: #{e.message}"]]
    end
  end
end
