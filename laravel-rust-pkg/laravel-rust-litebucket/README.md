# ⚠️ Moved to `laravel-litebucket`

This crate has been renamed to **[`laravel-litebucket`](https://crates.io/crates/laravel-litebucket)** (matching `laravel-tenanted`, `laravel-sanctum`, `laravel-fortify`, etc.).

Update your `Cargo.toml`:

```toml
[dependencies]
laravel-litebucket = "0.2"
```

```rust,ignore
use laravel_litebucket::prelude::*;
use laravel_tenanted::WithTenancy;

laravel::Application::configure()
    .with_litebucket()
    .with_tenancy_using(|t| {
        t.litebucket()
            .subdomain("example.com");
    })
    .with_routing(...)
    .run();
```

Docs: [https://litebucket.dev](https://litebucket.dev) · GitHub: [https://github.com/cole-robertson/litebucket](https://github.com/cole-robertson/litebucket)
