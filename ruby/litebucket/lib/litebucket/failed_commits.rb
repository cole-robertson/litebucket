# frozen_string_literal: true

module LiteBucket
  # If the upload of a commit fails, SQLite has ended the transaction by the time that `COMMIT` says so. Rails sends a `ROLLBACK` all the same, and
  # up to Rails 8.1, the error of that one ("cannot rollback - no transaction is active") hides the real one. Worse, Rails stops there: its records
  # count as saved, so the next `save` writes nothing, or changes a row that isn't there. Without that `ROLLBACK`, it goes on and takes them back.
  module FailedCommits
    def self.install!(adapter)
      adapter.prepend(self) if adapter.method_defined?(:exec_rollback_db_transaction) && adapter.instance_method(:exec_rollback_db_transaction).arity.zero?
    end

    def exec_rollback_db_transaction
      super unless @config[:database].to_s.include?("vfs=litebucket") && @raw_connection && !@raw_connection.transaction_active?
    end
  end
end
