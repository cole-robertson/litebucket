module LiteBucket
  # ActiveRecord concern that guarantees `RPO = 0` S3/R2 durability on every committed
  # create/update/destroy for critical models (e.g. `Order`, `Payment`, `User`) while keeping
  # all other models at ~2 us `SyncMode::Batched` speed.
  #
  # Automatically skips flushing when a transaction rolls back, and keeps the active distributed
  # write lease hot in RAM (1 RTT flush, no lease release/re-acquire).
  #
  # Usage:
  #   class Order < ApplicationRecord
  #     include LiteBucket::DurableCommits
  #   end
  module DurableCommits
    def self.included(base)
      base.after_commit(:litebucket_flush_durable_commit) if base.respond_to?(:after_commit)
    end

    private

    def litebucket_flush_durable_commit
      return unless LiteBucket.loaded?

      LiteBucket.flush!(self.class.connection)
    end
  end
end
