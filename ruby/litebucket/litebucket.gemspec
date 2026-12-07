require_relative "lib/litebucket/version"

Gem::Specification.new do |spec|
  spec.name          = "litebucket"
  spec.version       = LiteBucket::VERSION
  spec.authors       = ["Cole Robertson", "LiteBucket Contributors"]
  spec.summary       = "Local-speed SQLite in RAM & ephemeral NVMe, backed durably by S3 & R2."
  spec.description   = "Zero-Dockerfile Rails & Ruby integration for LiteBucket: bundles liblitebucket and auto-registers the litebucket SQLite VFS via a Rails Railtie before ActiveRecord connects, giving local RAM/NVMe read/write speed with atomic S3/R2 durability, zero persistent volumes, write-forwarding with read-your-writes, Puma plugin, Rake ops tasks, and PITR."
  spec.homepage      = "https://litebucket.dev"
  spec.license       = "MIT"
  spec.required_ruby_version = ">= 3.2.0"

  spec.metadata = {
    "homepage_uri" => "https://litebucket.dev",
    "source_code_uri" => "https://github.com/cole-robertson/litebucket",
    "documentation_uri" => "https://litebucket.dev"
  }

  base_files = Dir["lib/**/*.rb", "lib/tasks/*.rake", "README.md"]
  native_platform = ENV["LITEBUCKET_PLATFORM"].to_s.strip
  if !native_platform.empty?
    spec.platform = Gem::Platform.new(native_platform)
    native_files  = Dir["lib/litebucket/native/#{native_platform}/liblitebucket.{so,dylib}"]
    raise "Missing prebuilt liblitebucket binary for platform #{native_platform}" if native_files.empty?

    spec.files = base_files + native_files
  else
    spec.files = base_files
  end

  spec.require_paths = ["lib"]
  spec.add_dependency "sqlite3", ">= 2.0"
  spec.add_dependency "ffi", "~> 1.17"
end
