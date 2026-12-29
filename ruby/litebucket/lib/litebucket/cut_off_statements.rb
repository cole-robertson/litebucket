# frozen_string_literal: true

module LiteBucket
  # Rails keeps its prepared statements. If `Timeout`, `rack-timeout` or `Thread#kill` cuts one off in the middle of its rows, it stays there and
  # keeps its read lock. Then no other connection of the process can save, until the same query runs again on that one, or it's closed. So a
  # statement that doesn't come to its end is reset. Only what Rails keeps: a cursor that the app has opened itself is its own affair.
  module CutOffStatements
    def self.install!(adapter) = adapter.prepend(fits?(adapter) ? self : UnknownRails)

    # Rails' own, and they can change with any version.
    def self.fits?(adapter)
      adapter::StatementPool.instance_method(:[]=).arity == 2 && adapter.instance_method(:build_statement_pool).arity.zero?
    rescue NameError
      false
    end

    # Only who has a database in the bucket hears of it.
    module UnknownRails
      def initialize(...)
        super
        return unless @config.to_h[:database].to_s.include?("vfs=litebucket") # there may be none in that version

        LiteBucket.send(:say_once, "cut off", "it doesn't know this version of Rails (#{ActiveRecord.version}) well enough. If a request is cut off in " \
          "the middle of a long query, others can hear \"database is locked\" for minutes. `prepared_statements: false` in config/database.yml " \
          "prevents that. Is there a newer version of the gem?")
      end
    end

    module Pool
      def []=(sql, statement)
        super(sql, statement.extend(Statement))
      end
    end

    module Statement
      def to_a
        rows = super
      ensure
        begin
          reset! unless rows
        ensure
          reset! unless rows # another interrupt came meanwhile
        end
      end
    end

    private

    def build_statement_pool
      super.tap { |pool| pool.extend(Pool) if @config[:database].to_s.include?("vfs=litebucket") }
    end
  end
end
