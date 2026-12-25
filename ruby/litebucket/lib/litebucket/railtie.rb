module LiteBucket
  module RailsDatabaseConfigPatch
    def database_configuration
      LiteBucket.apply_rails_database_configuration!(super)
    end
  end

  # ActiveRecord 7 waits for a busy database inside SQLite, holding Ruby's global lock. When the
  # writer it waits for is another thread here, that thread can't run to finish its commit. Wait in
  # Ruby instead, as ActiveRecord 8 does.
  module RubyBusyWait
    def configure_connection
      super
      timeout = @config[:timeout]
      return unless timeout && @config[:database].to_s.include?("vfs=litebucket")

      seconds = Integer(timeout).fdiv(1000)
      deadline = nil
      (@raw_connection || @connection).busy_handler do |count|
        now = Process.clock_gettime(Process::CLOCK_MONOTONIC)
        deadline = now + seconds if count.zero?
        next false if now > deadline

        sleep(0.001)
        true
      end
    end
  end

  class Railtie < Rails::Railtie
    # Intercept `DATABASE_URL=litebucket://...` before Rails parses `config/database.yml` or
    # merges `ENV["DATABASE_URL"]` via `ConnectionUrlResolver` (which would otherwise raise
    # `ActiveRecord::AdapterNotFound`), and register the `litebucket` SQLite VFS early.
    config.before_configuration do |app|
      LiteBucket.intercept_rails_database_url!
      if LiteBucket.raw_database_url && app&.respond_to?(:config) &&
         app.config.respond_to?(:database_configuration) &&
         !app.config.singleton_class.ancestors.include?(LiteBucket::RailsDatabaseConfigPatch)
        app.config.singleton_class.prepend(LiteBucket::RailsDatabaseConfigPatch)
      end
      LiteBucket.register!(required: LiteBucket.cloud_mode? && !LiteBucket.dummy_build?)
    end

    # Zero-config horizontal scaling: automatically register `WriteForwardingMiddleware` whenever
    # `LITEBUCKET_ADVERTISE_ADDR` is configured (unless disabled via `LITEBUCKET_WRITE_FORWARDING=0`).
    # When `ActiveRecord::Tenanted` is active, append with the tenant resolver so tenant middleware
    # resolves the active tenant before write-forwarding runs.
    initializer "litebucket.write_forwarding" do |app|
      adv = LiteBucket.env_present("LITEBUCKET_ADVERTISE_ADDR")
      wf_raw = LiteBucket.env_present("LITEBUCKET_WRITE_FORWARDING")
      enabled = !%w[0 false no].include?(wf_raw&.downcase)
      if adv && enabled && !LiteBucket.overlay?
        already_added = app.middleware.respond_to?(:include?) &&
                        app.middleware.include?(LiteBucket::WriteForwardingMiddleware)
        unless already_added
          if defined?(ActiveRecord::Tenanted)
            app.middleware.use(
              LiteBucket::WriteForwardingMiddleware,
              tenant_resolver: LiteBucket.default_rails_tenant_resolver
            )
          else
            # Insert AFTER local host/TLS security middleware (`ActionDispatch::HostAuthorization`
            # and `ActionDispatch::SSL`) when present so blocked hosts or unencrypted requests are
            # rejected locally before write-forwarding proxies them to the primary peer.
            anchor = nil
            security_middlewares = []
            security_middlewares << ActionDispatch::HostAuthorization if defined?(ActionDispatch::HostAuthorization)
            security_middlewares << ActionDispatch::SSL if defined?(ActionDispatch::SSL)

            if app.middleware.respond_to?(:index) && !security_middlewares.empty?
              anchor = security_middlewares
                       .map { |klass| [app.middleware.index(klass), klass] }
                       .reject { |idx, _| idx.nil? }
                       .max_by(&:first)&.last
            elsif app.middleware.respond_to?(:include?)
              if defined?(ActionDispatch::SSL) && app.middleware.include?(ActionDispatch::SSL)
                anchor = ActionDispatch::SSL
              elsif defined?(ActionDispatch::HostAuthorization) &&
                    app.middleware.include?(ActionDispatch::HostAuthorization)
                anchor = ActionDispatch::HostAuthorization
              end
            end

            if anchor && app.middleware.respond_to?(:insert_after)
              app.middleware.insert_after(anchor, LiteBucket::WriteForwardingMiddleware)
            else
              app.middleware.insert_before(0, LiteBucket::WriteForwardingMiddleware)
            end
          end
        end
      end
    end

    initializer "litebucket.register_vfs", before: "active_record.initialize_database" do |app|
      need_vfs = !LiteBucket.dummy_build? && (
        LiteBucket.cloud_mode? || LiteBucket.rails_config_uses_litebucket?(app)
      )
      LiteBucket.register!(required: need_vfs)
      at_exit { LiteBucket.begin_shutdown_drain! }
    end

    initializer "litebucket.busy_wait" do
      ActiveSupport.on_load(:active_record_sqlite3adapter) do
        prepend LiteBucket::RubyBusyWait if ActiveRecord::VERSION::MAJOR < 8
      end
    end

    rake_tasks do
      load File.expand_path("../tasks/litebucket.rake", __dir__)
    end
  end
end
