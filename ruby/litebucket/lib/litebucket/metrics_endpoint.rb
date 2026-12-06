require "openssl"

module LiteBucket
  # Zero-dependency Rack endpoint exposing LiteBucket's Prometheus metrics (`0.0.4`).
  #
  # Usage in `config/routes.rb`:
  #   mount LiteBucket::MetricsEndpoint => "/metrics"
  #
  # Or with optional Bearer token protection:
  #   mount LiteBucket::MetricsEndpoint.new(token: ENV["METRICS_TOKEN"]) => "/metrics"
  class MetricsEndpoint
    CONTENT_TYPE = "text/plain; version=0.0.4; charset=utf-8".freeze

    def self.call(env)
      new.call(env)
    end

    def initialize(token: ENV["LITEBUCKET_METRICS_TOKEN"])
      @token = token && !token.strip.empty? ? token.strip : nil
    end

    def call(env)
      return [405, { "content-type" => "text/plain" }, ["Method Not Allowed\n"]] unless %w[GET HEAD].include?(env["REQUEST_METHOD"].to_s.upcase)

      if @token && !authorized?(env["HTTP_AUTHORIZATION"])
        return [401, { "content-type" => "text/plain" }, ["Unauthorized\n"]]
      end

      body = LiteBucket.prometheus_metrics.to_s
      [200, { "content-type" => CONTENT_TYPE }, [env["REQUEST_METHOD"].to_s.upcase == "HEAD" ? "" : body]]
    end

    private

    def authorized?(auth_header)
      return false unless auth_header.is_a?(String) && auth_header.start_with?("Bearer ")

      supplied = auth_header.delete_prefix("Bearer ").strip
      return false unless supplied.bytesize == @token.bytesize

      OpenSSL.fixed_length_secure_compare(supplied, @token)
    end
  end
end
