//! How much freed memory glibc keeps.

/// glibc keeps most of what a program frees, in stores of its own ("arenas"). A thread that finds none free gets a new one, up to eight for each core, and they stay. A
/// cleanup of many databases starts many threads at once: with 300 databases, there were 256 stores after it.
///
/// As many as glibc allows on a single core. With 2 or 4, there's hardly less memory, but 300 busy databases need 13 or 7 % more CPU.
#[cfg(all(target_os = "linux", target_env = "gnu"))]
const MOST: libc::c_int = 8;

/// Only for a process that does nothing but replicate, never for an app that has loaded us, and before its first thread. Whoever has set a limit from outside knows better.
/// A command that we start doesn't get this one.
pub fn keep_little() {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    {
        let is_set = std::env::var_os("MALLOC_ARENA_MAX").is_some()
            || std::env::var_os("GLIBC_TUNABLES").is_some_and(|all| all.to_string_lossy().contains("glibc.malloc.arena_max"));
        if !is_set {
            // SAFETY: it only changes a number. If glibc doesn't take it, everything stays as it is.
            unsafe { libc::mallopt(libc::M_ARENA_MAX, MOST) };
        }
    }
}
