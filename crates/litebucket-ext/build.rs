fn main() {
    println!("cargo:rerun-if-changed=csrc/register_shim.c");
    let mut build = cc::Build::new();
    // The header of the SQLite in this library. The system's can be older, and then it doesn't have every function that the app's SQLite may have.
    if let Some(include) = std::env::var_os("DEP_SQLITE3_INCLUDE") {
        build.include(include);
    }
    build.file("csrc/register_shim.c").compile("s3ltx_register_shim");
}
