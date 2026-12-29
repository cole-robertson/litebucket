# frozen_string_literal: true

module LiteBucket
  # While another process writes to the same database, a commit has to be in the bucket before the app may hear OK. Inside SQLite, that wait
  # would keep Ruby's lock, and the whole process would stand still. So it comes after the statement: other threads go on, and what they
  # commit meanwhile goes up together. In front of ActiveRecord's adapter for SQLite, for databases in the bucket.
  #
  # Whoever has read rows of such a commit waits, too: they can still be gone, and the app would have acted on them.
  module WaitsOutside
    ERRORS = { 5 => ["BusyException", "database is locked"], 10 => ["IOException", "disk I/O error"] }.freeze

    # From Rails 8.0 on. `LITEBUCKET_WAIT_OUTSIDE_SQLITE=0` turns it off.
    def self.install!(adapter)
      return if ActiveRecord.version < Gem::Version.new("8.0") || !LiteBucket.waits_outside?
      return if %w[0 false no off].include?(ENV["LITEBUCKET_WAIT_OUTSIDE_SQLITE"].to_s.strip.downcase)
      return adapter.prepend(self) if fits?(adapter)

      LiteBucket.send(:say_once, "waits outside", "it doesn't know this version of Rails (#{ActiveRecord.version}) well enough. So all of Ruby stands " \
        "still while a COMMIT waits for its upload, as up to v0.8.3. Everything else works. Is there a newer version of the gem?")
    end

    # They are private methods of Rails, and can change with any version.
    def self.fits?(adapter)
      takes = ->(name) { adapter.instance_method(name).parameters }
      [%i[req sql], %i[req intent]].include?(takes.(:perform_query)[1]) && takes.(:perform_query)[0] == %i[req raw_connection] &&
        takes.(:configure_connection).empty? && takes.(:exec_rollback_db_transaction).empty?
    rescue NameError
      false
    end

    private

    # `query`: the SQL, and from Rails 8.2 on an object that has it.
    def perform_query(raw_connection, query, ...)
      # With a scheduler for fibers (Falcon), the next fiber of this thread can come in between. There, `COMMIT` waits itself.
      return super if !in_the_bucket? || Fiber.current_scheduler

      LiteBucket.statement_begins
      begin
        result = super # `nil` for a batch
        done = true
      ensure
        open = raw_connection.transaction_active?
        waits = LiteBucket.statement_ends(!done && !open)
      end
      rows = result&.columns&.any?
      # Inside a transaction, what only writes needn't wait: its own COMMIT stands on the same commits. Rails asks each INSERT for its id.
      sql = query.respond_to?(:processed_sql) ? query.processed_sql : query
      if waits && (!open || rows && !sql.match?(/\A\s*INSERT\b.*\bRETURNING "id"\s*\z/im))
        code = wait_for_commits
        # Only rows are gone that it has read, and nobody has got them yet. So it reads again. A `ROLLBACK` has none.
        return rows ? perform_query(raw_connection, query, ...) : result if code.negative? && !open

        kind, message = ERRORS[code.abs]
        raise SQLite3.const_get(kind), message if kind
      end
      result
    end

    # Nobody can cut that short, as with a `COMMIT` that waits itself. `Timeout` and others only come through once it's over.
    def wait_for_commits
      code = LiteBucket.wait_for_commits
    ensure
      code || warn("LiteBucket: a request was cut off while its COMMIT waited for the upload. It may have arrived: look for its rows before " \
                   "you write them again, both in one transaction.")
    end

    # A new connection reads the database for its settings, past `perform_query`. The app gets no rows from that, so it needn't wait at all.
    def configure_connection
      return super unless in_the_bucket?

      LiteBucket.statement_begins
      begin
        super
      ensure
        LiteBucket.statement_ends(true)
      end
    end

    # After such an error the transaction is over already. SQLite would say so, and Rails would show that error instead of ours.
    def exec_rollback_db_transaction
      super unless in_the_bucket? && @raw_connection && !@raw_connection.transaction_active?
    end

    def in_the_bucket?
      return @in_the_bucket if defined?(@in_the_bucket)

      @in_the_bucket = @config[:database].to_s.include?("vfs=litebucket")
    end
  end
end
