# frozen_string_literal: true

module LiteBucket
  # `timeout` in `config/database.yml`: in Rails, the sqlite3 gem does the waiting, and SQLite never hears of it. After ten seconds without the
  # bucket, LiteBucket lets writes fail at once, because waiting doesn't help. Whoever wants to wait for longer has to tell it.
  module TellsTheTimeout
    private

    def configure_connection
      super
      # Any other database ignores this.
      (@raw_connection || @connection).execute("PRAGMA litebucket_timeout = #{@config[:timeout].to_i}") if @config[:timeout]
    end
  end
end
