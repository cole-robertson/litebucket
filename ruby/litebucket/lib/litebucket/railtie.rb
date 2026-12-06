module LiteBucket
  class Railtie < Rails::Railtie
    # Register `litebucket` SQLite VFS as early as possible (before `db:prepare`/`db:create`
    # AND before ActiveRecord initializes its connection pool!).
    config.before_configuration do
      LiteBucket.register!
    end

    # Zero-config horizontal scaling: automatically prepend `WriteForwardingMiddleware` whenever
    # `LITEBUCKET_ADVERTISE_ADDR` is configured (unless disabled via `LITEBUCKET_WRITE_FORWARDING=0`).
    initializer "litebucket.write_forwarding" do |app|
      adv = ENV["LITEBUCKET_ADVERTISE_ADDR"].to_s.strip
      enabled = !%w[0 false no].include?(ENV["LITEBUCKET_WRITE_FORWARDING"].to_s.strip.downcase)
      if !adv.empty? && enabled
        app.middleware.insert_before(0, LiteBucket::WriteForwardingMiddleware)
      end
    end

    initializer "litebucket.register_vfs", before: "active_record.initialize_database" do
      LiteBucket.register!
      at_exit { LiteBucket.flush_all_active_record! }
    end

    rake_tasks do
      load File.expand_path("../tasks/litebucket.rake", __dir__)
    end
  end
end
