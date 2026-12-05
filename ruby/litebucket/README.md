# `litebucket` (Ruby Gem + Rails Railtie)

Zero-thought Rails 8+ integration for S3/R2-backed SQLite (`liblitebucket.so` VFS).

## Install (1 line in `Gemfile`)

```ruby
gem "litebucket"
```

The built-in `Railtie` automatically registers `liblitebucket.so` (from `ENV["LITEBUCKET_EXT_PATH"]` or `/usr/local/lib/liblitebucket.so`) before ActiveRecord opens its connection pool.

## `config/database.yml`

```yaml
production:
  primary:
    <<: *default
    database: <%= LiteBucket.database_uri("myapp/primary", sync: :batched) %>
  queue:
    <<: *default
    database: <%= LiteBucket.database_uri("myapp/queue", sync: :batched) %>
    migrations_paths: db/queue_migrate
```

## On-Demand `RPO = 0` Barrier on Critical Writes

```ruby
LiteBucket.with_durable_commit do
  order.update!(paid_at: Time.current)
  LedgerEntry.create!(order: order, amount_cents: order.total_cents)
end
# Guaranteed persisted to R2/S3 before this line returns!
```
