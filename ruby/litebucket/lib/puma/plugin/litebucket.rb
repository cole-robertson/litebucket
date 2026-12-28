require "puma/plugin"

# Built-in Puma plugin for zero-boilerplate clustered Puma & graceful container deploys.
#
# Usage in `config/puma.rb`:
#   plugin :litebucket
#
# NOTE: Deliberately does NOT `require "litebucket"` at top-level! Puma evaluates `config/puma.rb`
# BEFORE Rails loads `Rails::Railtie`; requiring `litebucket` eagerly here would mark it loaded in
# `$LOADED_FEATURES` before `Bundler.require(*Rails.groups)` runs and silently prevent
# `LiteBucket::Railtie` from registering the SQLite VFS or `WriteForwardingMiddleware`!
#
# Automatically:
#   - Flushes staged writes, releases distributed write leases, and clears ActiveRecord pools
#     in `before_fork` so forked workers never inherit pre-fork background threads.
#   - Ensures the `litebucket` SQLite VFS is registered in every forked worker (`on_worker_boot`).
#   - Engages the `DRAINING` write barrier and drains all open DBs + write leases on shutdown (`SIGTERM`).
Puma::Plugin.create do
  def config(c)
    c.before_fork do
      require "litebucket"
      LiteBucket.before_fork!
    end

    if c.respond_to?(:on_worker_boot)
      c.on_worker_boot do
        require "litebucket"
        LiteBucket.register!
      end
    end

    if c.respond_to?(:on_worker_shutdown)
      c.on_worker_shutdown do
        require "litebucket"
        LiteBucket.begin_shutdown_drain!
      end
    elsif c.respond_to?(:before_worker_shutdown)
      c.before_worker_shutdown do
        require "litebucket"
        LiteBucket.begin_shutdown_drain!
      end
    end
  end

  def start(launcher)
    if launcher.respond_to?(:events) && launcher.events.respond_to?(:on_stopped)
      launcher.events.on_stopped do
        # On SIGTERM, Puma calls this in its signal handler, where Ruby allows no locks. In a thread of its own it does.
        # Without `require`: if the app is still loading, that could wait for the thread that waits here.
        Thread.new { LiteBucket.begin_shutdown_drain! if defined?(LiteBucket.begin_shutdown_drain!) }.join
      end
    end
  end
end
