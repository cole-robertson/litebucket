require "minitest/autorun"
require_relative "../lib/litebucket"

# As much of Rails and `activerecord-tenanted` 0.8 as the check needs. The file with the check only loads with a Railtie.
module Rails
  class Railtie
    Config = Class.new { def method_missing(*) = nil; def respond_to_missing?(*) = true }
    def self.config = @config ||= Config.new
    def self.initializer(*, **) = nil
    def self.rake_tasks = nil
  end
end

module ActiveRecord
  module Tenanted
    class BadTenantNameError < StandardError; end

    BaseConfig = Struct.new(:database) do
      def database_for(name) = format(database, tenant: name.to_s)
    end
  end
end

require_relative "../lib/litebucket/railtie"

class TenantNamesTest < Minitest::Test
  Checked = Class.new(ActiveRecord::Tenanted::BaseConfig) { prepend LiteBucket::TenantNames }

  def test_a_name_that_would_change_the_address_is_refused
    ours = Checked.new(LiteBucket.tenanted_database_uri)
    ["", ".", "..", "/a", "a/", "a;b", "a%41", "a?b", "a#b", "a&b", "a\nb", "a\0b"].each do |name|
      assert_raises(ActiveRecord::Tenanted::BadTenantNameError, name.inspect) { ours.database_for(name) }
    end
  end

  def test_every_other_name_works_as_before
    ours = Checked.new(LiteBucket.tenanted_database_uri)
    ["acme", "Acme", "shop.example.com", "a~b", "a_b-1", "müller", "o'neil", "a b", "...", ".a", 42, "*", "(.+)"].each do |name|
      assert_equal format(ours.database, tenant: name.to_s), ours.database_for(name)
    end
  end

  def test_a_name_that_looks_like_a_file_is_refused_where_a_variable_would_replace_it
    last, inside = ["tenants/%{tenant}", "tenants/%{tenant}/main"].map { |t| Checked.new(LiteBucket.tenanted_database_uri(t)) }
    saved = %w[LITEBUCKET_PREFIX S3_PREFIX].to_h { |k| [k, ENV.delete(k)] }
    assert_includes last.database_for("shop.db"), "tenants/shop.db?"
    %w[LITEBUCKET_PREFIX S3_PREFIX].each do |variable|
      ENV[variable] = "app/primary"
      %w[shop.db shop.Db shop.sqlite shop.sqlite3].each do |name|
        assert_raises(ActiveRecord::Tenanted::BadTenantNameError, name) { last.database_for(name) }
        assert_includes inside.database_for(name), "tenants/#{name}/main?"
      end
      assert_includes last.database_for("shop.dbx"), "tenants/shop.dbx?"
      ENV.delete(variable)
    end
  ensure
    saved.each { |k, v| ENV[k] = v }
  end

  def test_other_databases_are_none_of_our_business
    local = Checked.new("storage/tenants/%{tenant}/main.sqlite3")
    assert_equal "storage/tenants/a;b/main.sqlite3", local.database_for("a;b")
  end
end
