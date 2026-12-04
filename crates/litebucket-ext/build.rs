fn main() {
    println!("cargo:rerun-if-changed=csrc/register_shim.c");
    cc::Build::new()
        .file("csrc/register_shim.c")
        .compile("s3ltx_register_shim");
}
