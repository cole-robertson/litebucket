module LiteBucket
  module RailsDatabaseConfigPatch
    def database_configuration
      LiteBucket.apply_rails_database_configuration!(super)
    end
  end

  # `activerecord-tenanted` puts the customer's name into our address. Names that would change the address are refused here,
  # as its own version 0.9 does. `*` and `(.+)` come from the gem itself, when it lists the customers.
  module TenantNames
    def database_for(name)
      if database.to_s.include?("vfs=litebucket") && LiteBucket.changes_the_address?(database.to_s, name.to_s)
        raise ActiveRecord::Tenanted::BadTenantNameError,
              "invalid tenant name #{name.to_s.inspect}: it can't be empty, `.` or `..`, begin or end with `/`, contain " \
              "; % ? # & or a control character, or end like a file (.db, .sqlite, .sqlite3) at the end of the address"
      end
      super
    end
  end

  def self.changes_the_address?(address, name)
    return true if name.match?(%r{\A\.{0,2}\z|\A/|/\z|[;%?#&[:cntrl:]]})

    # With one of these variables, a name that looks like a file means the database that the variable names.
    variable = env_present("LITEBUCKET_PREFIX") || env_present("S3_PREFIX")
    !variable.nil? && address.include?("%{tenant}?") && name.match?(/\.(db|sqlite3?)\z/i)
  end

  def self.check_tenant_names!
    return unless defined?(ActiveRecord::Tenanted::DatabaseConfigurations::BaseConfig)

    ActiveRecord::Tenanted::DatabaseConfigurations::BaseConfig.prepend(TenantNames)
  end

  class Railtie < Rails::Railtie
    config.before_configuration do
      ActiveSupport.on_load(:active_record_database_configurations) { LiteBucket.check_tenant_names! }
    end
    # Again, for an app that loads the tenant gem late: then its class isn't there yet when the first one runs.
    config.before_initialize { LiteBucket.check_tenant_names! }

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
      enabled = LiteBucket.yes_or_no(wf_raw) != false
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
      ActiveSupport.on_load(:active_record_sqlite3adapter) { LiteBucket::CutOffStatements.install!(self) }
      ActiveSupport.on_load(:active_record_sqlite3adapter) { LiteBucket::FailedCommits.install!(self) }
      at_exit { LiteBucket.begin_shutdown_drain! }
    end

    # Solid Queue ends the processes that it forks with `exit!`, which skips `at_exit`.
    # In `async` mode they are threads of this process, which drains when it ends itself.
    config.after_initialize do
      app = Process.pid
      drain = proc { LiteBucket.begin_shutdown_drain! unless Process.pid == app }
      %i[on_exit on_worker_exit on_dispatcher_exit on_scheduler_exit].each do |hook|
        ::SolidQueue.public_send(hook, &drain) if defined?(::SolidQueue) && ::SolidQueue.respond_to?(hook)
      end
      if defined?(::SolidQueue) && ::SolidQueue.respond_to?(:on_worker_start)
        ::SolidQueue.on_worker_start { LiteBucket.say_that_solid_queue_forks unless Process.pid == app }
      end
    end

    rake_tasks do
      load File.expand_path("../tasks/litebucket.rake", __dir__)
    end
  end
end
