require "puma/plugin"
require "litebucket"

# Built-in Puma plugin for zero-boilerplate clustered Puma & graceful container deploys.
#
# Usage in `config/puma.rb`:
#   plugin :litebucket
#
# Automatically:
#   - Flushes staged writes, releases distributed write leases, and clears ActiveRecord pools
#     in `before_fork` so forked workers never inherit pre-fork background threads.
#   - Drains staged writes and releases write leases on worker/server shutdown (`SIGTERM`).
Puma::Plugin.create do
  def config(c)
    c.before_fork do
      LiteBucket.before_fork!
    end

    if c.respond_to?(:on_worker_shutdown)
      c.on_worker_shutdown do
        LiteBucket.begin_shutdown_drain!
      end
    elsif c.respond_to?(:before_worker_shutdown)
      c.before_worker_shutdown do
        LiteBucket.begin_shutdown_drain!
      end
    end
  end

  def start(launcher)
    if launcher.respond_to?(:events) && launcher.events.respond_to?(:on_stopped)
      launcher.events.on_stopped do
        LiteBucket.begin_shutdown_drain!
      end
    end
  end
end
