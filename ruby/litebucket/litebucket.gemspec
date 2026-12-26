require_relative "lib/litebucket/version"

Gem::Specification.new do |spec|
  spec.name          = "litebucket"
  spec.version       = LiteBucket::VERSION
  spec.authors       = ["Cole Robertson", "LiteBucket Contributors"]
  spec.summary       = "Durable SQLite on S3 & Cloudflare R2 — local disk replication or ephemeral cloud VFS, automatically."
  spec.description   = "Zero-Dockerfile Ruby & Rails integration for LiteBucket: bundles liblitebucket and `bundle exec litebucket-replicate` for single-server/Kamal WAL replication with If-None-Match fencing, wall-clock 5m/1h PITR, dynamic tenant discovery, and ephemeral cloud VFS mode with write-forwarding."
  spec.homepage      = "https://litebucket.dev"
  spec.license       = "MIT"
  spec.required_ruby_version = ">= 3.2.0"

  spec.metadata = {
    "homepage_uri" => "https://litebucket.dev",
    "source_code_uri" => "https://github.com/cole-robertson/litebucket",
    "documentation_uri" => "https://litebucket.dev"
  }

  base_files = Dir["exe/*", "lib/**/*.rb", "lib/tasks/*.rake", "README.md"]
  native_platform = ENV["LITEBUCKET_PLATFORM"].to_s.strip
  if !native_platform.empty?
    spec.platform = Gem::Platform.new(native_platform)
    native_files  = Dir["lib/litebucket/native/#{native_platform}/{liblitebucket.{so,dylib},litebucket-worker}"]
    raise "Missing prebuilt liblitebucket or litebucket-worker for platform #{native_platform}" if native_files.size < 2

    spec.files = base_files + native_files
  else
    spec.files = base_files
  end

  spec.bindir        = "exe"
  spec.executables   = ["litebucket-replicate"]
  spec.require_paths = ["lib"]
  # Before 2.10.2, a process never ends if one of its threads is waiting for a locked database.
  spec.add_dependency "sqlite3", ">= 2.10.2"
  spec.add_dependency "ffi", "~> 1.17"
end
