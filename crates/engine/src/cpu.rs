//! Pinning threads to CPUs. See `doc/threads.md`.

use std::io;

use tracing::{info, warn};

/// Pins the calling thread to one CPU: the scheduler doesn't move it to another, so it keeps its caches. Give a thread
/// that spins a CPU that nothing else uses (`isolcpus` or a cgroup on Linux).
///
/// Only Linux can pin a thread. macOS has no call for it (its affinity tags are a hint, which Apple Silicon ignores):
/// there this returns an error of kind `Unsupported`, and the thread runs where the scheduler puts it.
///
/// # Errors
///
/// `Unsupported` where threads can't be pinned, `InvalidInput` for a CPU number that no set can hold, or the error of
/// the system: `EINVAL` (os error 22) for a CPU that is not online.
pub fn pin_thread(cpu: usize) -> io::Result<()> {
    pin(cpu)
}

/// The CPU that runs the calling thread now, where the system tells it (Linux); `None` elsewhere.
pub fn current_cpu() -> Option<usize> {
    current()
}

/// Pins the thread of the engine named `thread`, or logs why it runs unpinned
pub(crate) fn pin_or_warn(thread: &str, cpu: usize) {
    match pin_thread(cpu) {
        Ok(()) => info!("thread {thread} pinned to cpu {cpu}"),
        Err(error) => warn!("thread {thread} runs unpinned: cpu {cpu}: {error}"),
    }
}

#[cfg(target_os = "linux")]
fn pin(cpu: usize) -> io::Result<()> {
    let size = usize::try_from(libc::CPU_SETSIZE).expect("a positive constant");
    if cpu >= size {
        let error = format!("a set holds CPUs 0 to {}", size - 1);
        return Err(io::Error::new(io::ErrorKind::InvalidInput, error));
    }
    // SAFETY: a `cpu_set_t` is an array of integers, for which all zeros is a valid value. `CPU_SET` writes the bit of
    // `cpu` inside it, which is below `CPU_SETSIZE`. `sched_setaffinity` reads `size_of::<cpu_set_t>()` bytes of the
    // set, which lives until it returns; pid 0 is the calling thread.
    let result = unsafe {
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        libc::CPU_SET(cpu, &mut set);
        libc::sched_setaffinity(0, size_of::<libc::cpu_set_t>(), &raw const set)
    };
    if result == 0 { Ok(()) } else { Err(io::Error::last_os_error()) }
}

#[cfg(not(target_os = "linux"))]
fn pin(_cpu: usize) -> io::Result<()> {
    Err(io::Error::new(io::ErrorKind::Unsupported, "only Linux can pin a thread"))
}

#[cfg(target_os = "linux")]
fn current() -> Option<usize> {
    // SAFETY: `sched_getcpu` takes no argument and only returns a number, -1 on an error.
    let cpu = unsafe { libc::sched_getcpu() };
    usize::try_from(cpu).ok()
}

#[cfg(not(target_os = "linux"))]
fn current() -> Option<usize> {
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[cfg(target_os = "linux")]
    fn pins_on_linux() {
        std::thread::spawn(|| {
            pin_thread(0).unwrap();
            if !cfg!(miri) {
                assert_eq!(current_cpu(), Some(0));
            }
            let error = pin_thread(1 << 20).unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
            assert_eq!(error.to_string(), "a set holds CPUs 0 to 1023");
        })
        .join()
        .unwrap();
    }

    #[test]
    #[cfg(not(target_os = "linux"))]
    fn unsupported_elsewhere() {
        let error = pin_thread(0).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::Unsupported);
        assert_eq!(error.to_string(), "only Linux can pin a thread");
        assert_eq!(current_cpu(), None);
    }
}
