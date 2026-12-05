Gem::Specification.new do |spec|
  spec.name          = "litebucket"
  spec.version       = "0.1.0"
  spec.authors       = ["LiteBucket Contributors"]
  spec.summary       = "Local-speed SQLite in RAM & ephemeral NVMe, backed durably by S3 & R2."
  spec.description   = "Zero-Dockerfile Rails & Ruby integration for LiteBucket: bundles liblitebucket and auto-registers the litebucket SQLite VFS via a Rails Railtie before ActiveRecord connects, giving local RAM/NVMe read/write speed with atomic S3/R2 durability, zero persistent volumes, multi-writer retry, and PITR."
  spec.license       = "MIT"
  spec.required_ruby_version = ">= 3.1.0"

  native_platform = ENV["LITEBUCKET_PLATFORM"].to_s.strip
  if !native_platform.empty?
    spec.platform = Gem::Platform.new(native_platform)
    native_files  = Dir["lib/litebucket/native/#{native_platform}/liblitebucket.{so,dylib}"]
    raise "Missing prebuilt liblitebucket binary for platform #{native_platform}" if native_files.empty?

    spec.files = Dir["lib/**/*.rb", "README.md"] + native_files
  else
    spec.files = Dir["lib/**/*.rb", "README.md"]
  end

  spec.require_paths = ["lib"]
  spec.add_dependency "sqlite3", ">= 2.0"
  spec.add_dependency "fiddle"
end
