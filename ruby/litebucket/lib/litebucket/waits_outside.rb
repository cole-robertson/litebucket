# frozen_string_literal: true

module LiteBucket
  # While another process writes to the same database, a commit has to be in the bucket before the app may hear OK. Inside SQLite, that wait
  # would keep Ruby's lock, and the whole process would stand still. So it comes after the statement, and other threads go on. In front of
  # ActiveRecord's adapter for SQLite, for databases in the bucket.
  #
  # Until then, nobody else gets to see that commit: it can still be refused. Whoever wants to use the database waits before the statement
  # begins, outside of SQLite, too.
  module WaitsOutside
    ERRORS = { 5 => ["BusyException", "database is locked"], 10 => ["IOException", "disk I/O error"] }.freeze
    WRITES = /\A\s*(?:BEGIN IMMEDIATE|BEGIN EXCLUSIVE|INSERT|UPDATE|DELETE|REPLACE)\b/i

    # From Rails 8.0 on. `LITEBUCKET_WAIT_OUTSIDE_SQLITE=0` turns it off.
    def self.install!(adapter)
      return if ActiveRecord.version < Gem::Version.new("8.0") || !LiteBucket.waits_outside?
      # Ruby moves its threads between those of the system then, and the engine tells threads apart by the system's.
      return if ENV["RUBY_MN_THREADS"].to_i.positive?
      return if %w[0 false no off].include?(ENV["LITEBUCKET_WAIT_OUTSIDE_SQLITE"].to_s.strip.downcase)

      adapter.prepend(fits?(adapter) ? self : UnknownRails)
    end

    # They are private methods of Rails, and can change with any version.
    def self.fits?(adapter)
      takes = ->(name) { adapter.instance_method(name).parameters }
      [%i[req sql], %i[req intent]].include?(takes.(:perform_query)[1]) && takes.(:perform_query)[0] == %i[req raw_connection] &&
        takes.(:configure_connection).empty? && takes.(:exec_rollback_db_transaction).empty?
    rescue NameError
      false
    end

    # Only who has a database in the bucket hears of it.
    module UnknownRails
      def initialize(...)
        super
        return unless @config.to_h[:database].to_s.include?("vfs=litebucket") # there may be none in that version

        LiteBucket.send(:say_once, "waits outside", "it doesn't know this version of Rails (#{ActiveRecord.version}) well enough. So all of Ruby " \
          "stands still while a COMMIT waits for its upload, as up to v0.8.3. Everything else works. Is there a newer version of the gem?")
      end
    end

    private

    # `query`: the SQL, and from Rails 8.2 on an object that has it.
    def perform_query(raw_connection, query, *, **options)
      sql, batch = query.respond_to?(:processed_sql) ? [query.processed_sql, query.batch] : [query, options[:batch]]
      # A batch can't begin again once its first statement is saved. And with a scheduler for fibers (Falcon), the next fiber of this thread can
      # come in between. There, everything waits inside SQLite.
      return super if batch || !can_wait_outside? || Fiber.current_scheduler

      LiteBucket.statement_begins(sql.byteslice(0, 40).b.match?(WRITES))
      begin
        result = super
      rescue SQLite3::LockedException
        LiteBucket.wait_for_the_one_before ? retry : raise
      ensure
        code = LiteBucket.statement_ends(result)
      end
      kind, message = ERRORS[code]
      raise SQLite3.const_get(kind), message if kind

      result
    end

    # A new connection reads the database for its settings, past `perform_query`. SQLite remembers what it needs for that from its first look. So
    # that one waits outside, and the settings are made once, also if the app has some of its own.
    def configure_connection
      if can_wait_outside? && !Fiber.current_scheduler
        LiteBucket.statement_begins(false)
        begin
          @raw_connection.execute("SELECT 1 FROM sqlite_master LIMIT 1")
        rescue SQLite3::LockedException
          retry if LiteBucket.wait_for_the_one_before
        rescue SQLite3::Exception
          nil # whatever it is, the settings hear it, too
        ensure
          LiteBucket.statement_ends(true)
        end
      end
      super
    end

    # After such an error the transaction is over already. SQLite would say so, and Rails would show that error instead of ours.
    def exec_rollback_db_transaction
      super unless can_wait_outside? && @raw_connection && !@raw_connection.transaction_active?
    end

    # With a shared cache, SQLite doesn't ask us before another connection reads.
    def can_wait_outside?
      return @can_wait_outside if defined?(@can_wait_outside)

      name = @config[:database].to_s
      shared = name.include?("cache=shared") || @config.fetch(:flags, 0).anybits?(SQLite3::Constants::Open::SHAREDCACHE)
      @can_wait_outside = name.include?("vfs=litebucket") && !shared
    end
  end
end
