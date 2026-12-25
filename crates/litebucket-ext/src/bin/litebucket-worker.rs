//! Loads the LiteBucket library in a process of its own. See `worker.rs` for why.
#![no_main]

use std::ffi::{c_char, c_int, c_void};

unsafe extern "C" {
    fn dprintf(fd: c_int, format: *const c_char, ...) -> c_int;
}

/// # Safety
/// The C runtime calls this.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn main(argc: c_int, argv: *const *const c_char) -> c_int {
    // SAFETY: `argv` holds `argc` C strings. The library declares `litebucket_worker_main` like this.
    unsafe {
        let library = if argc == 2 { libc::dlopen(*argv.add(1), libc::RTLD_NOW) } else { std::ptr::null_mut() };
        let run = if library.is_null() { library } else { libc::dlsym(library, c"litebucket_worker_main".as_ptr()) };
        if run.is_null() {
            let why = if argc == 2 { libc::dlerror().cast_const() } else { c"it is started by the LiteBucket library".as_ptr() };
            dprintf(2, c"litebucket-worker: %s\n".as_ptr(), why);
            return 1;
        }
        std::mem::transmute::<*mut c_void, unsafe extern "C" fn() -> c_int>(run)()
    }
}
