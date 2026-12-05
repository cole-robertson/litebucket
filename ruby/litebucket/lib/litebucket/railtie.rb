module LiteBucket
  class Railtie < Rails::Railtie
    # Register `litebucket` SQLite VFS as early as possible (before `db:prepare`/`db:create`
    # AND before ActiveRecord initializes its connection pool!).
    config.before_configuration do
      LiteBucket.register!
    end

    initializer "litebucket.register_vfs", before: "active_record.initialize_database" do
      LiteBucket.register!
      at_exit { LiteBucket.flush_all_active_record! }
    end
  end
end
