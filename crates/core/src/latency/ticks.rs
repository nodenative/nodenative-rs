//! The clock of the CPU, for short durations

use std::sync::OnceLock;
use std::time::{Duration, Instant};

/// The fastest clock of the CPU, for measuring short durations: the time stamp counter (`rdtsc`) on x86-64, the virtual
/// counter (`cntvct_el0`) on arm64, else (and under Miri) a monotonic clock in nanoseconds. A read costs about 6 ns on
/// an x86-64 of 2019 (`Instant::now()`: about 32 ns). The ticks count at a fixed rate ([`ticks_per_second`]) whatever the frequency of
/// the core, if the CPU has an invariant counter ([`ticks_invariant`], all x86-64 since 2008), which the cores share: a
/// difference of two reads on two threads is a duration.
///
/// Not ordered with the instructions around it: the CPU may read it a few cycles early or late, which matters only for
/// durations of a few nanoseconds.
#[inline(always)]
pub fn cpu_ticks() -> u64 {
    #[cfg(all(target_arch = "x86_64", not(miri)))]
    {
        // SAFETY: rdtsc reads a counter: no memory, no precondition
        unsafe { std::arch::x86_64::_rdtsc() }
    }
    #[cfg(all(target_arch = "aarch64", not(miri)))]
    {
        let ticks: u64;
        // SAFETY: reads the virtual counter, which user space may read: no memory, no stack
        unsafe {
            std::arch::asm!("mrs {}, cntvct_el0", out(reg) ticks, options(nomem, nostack, preserves_flags))
        };
        ticks
    }
    #[cfg(any(miri, not(any(target_arch = "x86_64", target_arch = "aarch64"))))]
    {
        monotonic_nanos()
    }
}

/// Nanoseconds since the first call, from `Instant`
#[cfg(any(miri, not(any(target_arch = "x86_64", target_arch = "aarch64"))))]
fn monotonic_nanos() -> u64 {
    static EPOCH: OnceLock<Instant> = OnceLock::new();
    EPOCH.get_or_init(Instant::now).elapsed().as_nanos() as u64
}

/// `"rdtsc"`, `"cntvct_el0"` or `"monotonic"`
pub fn ticks_source() -> &'static str {
    if cfg!(all(target_arch = "x86_64", not(miri))) {
        "rdtsc"
    } else if cfg!(all(target_arch = "aarch64", not(miri))) {
        "cntvct_el0"
    } else {
        "monotonic"
    }
}

/// The ticks of [`cpu_ticks`] in a second: from the system (macOS: `machdep.tsc.frequency`, arm64: `cntfrq_el0`), or
/// measured once against `Instant`, for 10 ms, at the first call (Linux on x86-64): call it at the start.
pub fn ticks_per_second() -> f64 {
    static PER_SECOND: OnceLock<f64> = OnceLock::new();
    *PER_SECOND.get_or_init(|| system_ticks_per_second().unwrap_or_else(measure_ticks_per_second))
}

#[cfg(all(target_arch = "aarch64", not(miri)))]
fn system_ticks_per_second() -> Option<f64> {
    let frequency: u64;
    // SAFETY: reads the frequency of the virtual counter, which user space may read
    unsafe {
        std::arch::asm!("mrs {}, cntfrq_el0", out(reg) frequency, options(nomem, nostack, preserves_flags))
    };
    (frequency != 0).then_some(frequency as f64)
}

#[cfg(all(target_arch = "x86_64", target_os = "macos", not(miri)))]
fn system_ticks_per_second() -> Option<f64> {
    let mut frequency = 0u64;
    let mut size = size_of::<u64>();
    // SAFETY: a name with its 0, and a buffer of `size` bytes for the value
    let status = unsafe {
        libc::sysctlbyname(
            c"machdep.tsc.frequency".as_ptr(),
            (&raw mut frequency).cast(),
            &mut size,
            std::ptr::null_mut(),
            0,
        )
    };
    (status == 0 && frequency != 0).then_some(frequency as f64)
}

#[cfg(all(target_arch = "x86_64", not(target_os = "macos"), not(miri)))]
fn system_ticks_per_second() -> Option<f64> {
    None
}

#[cfg(any(miri, not(any(target_arch = "x86_64", target_arch = "aarch64"))))]
fn system_ticks_per_second() -> Option<f64> {
    Some(1e9) // nanoseconds
}

/// The ticks in a second, against `Instant`: two reads of the counter around each read of the clock, so the error is
/// that of one pair of reads over 10 ms
fn measure_ticks_per_second() -> f64 {
    let sample = || {
        let before = cpu_ticks();
        let now = Instant::now();
        (before + (cpu_ticks() - before) / 2, now)
    };
    let (ticks0, start) = sample();
    loop {
        std::thread::yield_now();
        let (ticks1, now) = sample();
        let elapsed = now - start;
        if elapsed >= Duration::from_millis(10) {
            return (ticks1 - ticks0) as f64 / elapsed.as_secs_f64();
        }
    }
}

/// Whether the ticks count at a fixed rate on every core: false only on an x86-64 without an invariant counter
pub fn ticks_invariant() -> bool {
    #[cfg(all(target_arch = "x86_64", not(miri)))]
    {
        use std::arch::x86_64::__cpuid;
        // Leaf 0x80000000 says which extended leaves there are
        __cpuid(0x8000_0000).eax >= 0x8000_0007 && __cpuid(0x8000_0007).edx & (1 << 8) != 0
    }
    #[cfg(any(miri, not(target_arch = "x86_64")))]
    {
        true
    }
}

/// Ticks of [`cpu_ticks`] as a duration, with the rate of [`ticks_per_second`]
pub fn ticks_to_duration(ticks: u64) -> Duration {
    Duration::from_secs_f64(ticks as f64 / ticks_per_second())
}
