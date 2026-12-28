# frozen_string_literal: true

module LiteBucket
  # Solid Queue asks for work in a write transaction: each worker, and each dispatcher, once a second or more often. In one of our databases,
  # that takes the write lease from the process that has it, although there is mostly nothing to do. So look first, which takes no lease.
  # Only if there is something, Solid Queue's own code runs, unchanged. It also runs if the look fails.
  module LooksFirst
    module Worker
      private

      def select_and_lock(rows, *) = LooksFirst.nothing?(self) { rows } ? [] : super
    end

    # Up to 1.1 it can be a list, and with a 0 there it wouldn't sleep between its polls.
    module Dispatcher
      def dispatch_next_batch(*) = LooksFirst.nothing?(self) { due } ? 0 : super
    end

    module CableTrim
      def perform(...) = LooksFirst.nothing?(SolidCable::Message) { SolidCable::Message.trimmable } ? nil : super
    end

    # Which gem, the versions we know (from, and below), the class that has the method, the method, its arguments (nil: they don't
    # matter), and what goes in front of it.
    PLACES = [
      ["solid_queue", "1.0", "2", -> { SolidQueue::ReadyExecution.singleton_class }, :select_and_lock, %i[req req req], Worker],
      ["solid_queue", "1.2", "2", -> { SolidQueue::ScheduledExecution.singleton_class }, :dispatch_next_batch, %i[req], Dispatcher],
      ["solid_cable", "3.0", "5", -> { SolidCable::TrimJob }, :perform, nil, CableTrim]
    ].freeze

    class << self
      def install!
        return if %w[0 false no].include?(LiteBucket.env_present("LITEBUCKET_LOOKS_FIRST")&.downcase)

        PLACES.each do |gem, from, below, owner, name, arguments, look|
          next unless (version = Gem.loaded_specs[gem]&.version)

          why = begin
            place = owner.call
            next if place.include?(look)

            method = place.instance_method(name)
            if version < Gem::Version.new(from) || version >= Gem::Version.new(below)
              "we don't know this version"
            elsif arguments && method.parameters.map(&:first) != arguments
              "`#{name}` has other arguments"
            end
          rescue StandardError, LoadError => e
            "#{e.class}: #{e.message.lines.first.to_s.strip}"
          end
          next place.prepend(look) unless why

          warn "[litebucket] #{gem} #{version} polls as it does without LiteBucket, in a write transaction each time (#{why}). With " \
               "several processes on one database, that slows all of them down. LITEBUCKET_LOOKS_FIRST=0 turns this line off."
        end
      end

      # True only if it's certain. The query cache would give the answer of the last look.
      def nothing?(model)
        model.connection_db_config.database.to_s.include?("vfs=litebucket") && model.uncached { !yield.exists? }
      rescue StandardError
        false
      end
    end
  end
end
