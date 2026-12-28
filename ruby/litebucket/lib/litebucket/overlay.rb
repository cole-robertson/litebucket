# frozen_string_literal: true

module LiteBucket
  # A path handle. Close open databases before changing save states.
  class OverlaySession
    attr_reader :path

    def initialize(path)
      @path = File.expand_path(path)
    end

    def self.create(path, source, at: nil, txid: nil)
      session = new(path)
      source = source.to_s
      # Otherwise it's a local file.
      source = "litebucket://#{LiteBucket.there!(LiteBucket.check_name!(source.delete_prefix("litebucket://"), value: source))}" if source.start_with?("litebucket://")
      LiteBucket.local_op(op: "overlay_create", db_path: session.path, source: source, at: at, txid: txid)
      session
    end

    def url
      operation("url")
    end

    def open(&block)
      LiteBucket.register!(required: true)
      prefix, params = LiteBucket.parse_url(url)
      flags = SQLite3::Constants::Open
      SQLite3::Database.new(LiteBucket.overlay_uri(prefix, params),
                            flags: flags::READWRITE | flags::CREATE | flags::URI, &block)
    end

    def checkpoint(name)
      operation("checkpoint", name: name)
    end

    def rewind(name)
      operation("rewind", name: name)
    end

    def reset
      operation("reset")
    end

    def fork(path, checkpoint: nil)
      child = self.class.new(path)
      operation("fork", to: child.path, checkpoint: checkpoint)
      child
    end

    def diff
      operation("diff")
    end

    private

    def operation(action, **args)
      LiteBucket.local_op(op: "overlay_#{action}", db_path: path, **args)
    end
  end

  # Use LiteBucket.defer_side_effect in the application for external effects.
  class SpeculativeRunner
    def initialize(session)
      @session = session
    end

    def run(command, *args)
      env = { "DATABASE_URL" => @session.url, "LITEBUCKET_SPECULATIVE" => "1" }
      system(env, [command, command], *args, exception: true)
    end
  end
end
