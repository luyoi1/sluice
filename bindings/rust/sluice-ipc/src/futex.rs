//! Cross-process non-private Linux futex Dekker wakeup handshake, monotonic
//! clock helper, and zero-background-thread OS peer liveness probe.
//!
//! Mirrors `modules/ipc/src/shm_ring.cc` without external crate dependencies.

#[cfg(unix)]
use core::sync::atomic::{fence, AtomicU32, Ordering};
#[cfg(unix)]
use std::time::Duration;

#[cfg(unix)]
use std::os::unix::io::RawFd;

#[cfg(target_os = "linux")]
mod linux_sys {
    #[repr(C)]
    pub(super) struct TimeSpec {
        pub tv_sec: isize,
        pub tv_nsec: isize,
    }

    #[repr(C)]
    pub(super) struct PollFd {
        pub fd: i32,
        pub events: i16,
        pub revents: i16,
    }

    pub(super) const FUTEX_WAIT: i32 = 0;
    pub(super) const FUTEX_WAKE: i32 = 1;
    pub(super) const POLLIN: i16 = 0x0001;
    pub(super) const CLOCK_MONOTONIC: i32 = 1;

    #[cfg(target_arch = "x86_64")]
    pub(super) const SYS_FUTEX: isize = 202;
    #[cfg(any(target_arch = "aarch64", target_arch = "riscv64"))]
    pub(super) const SYS_FUTEX: isize = 98;
    #[cfg(any(target_arch = "x86", target_arch = "arm"))]
    pub(super) const SYS_FUTEX: isize = 240;
    #[cfg(target_arch = "powerpc64")]
    pub(super) const SYS_FUTEX: isize = 221;
    #[cfg(target_arch = "s390x")]
    pub(super) const SYS_FUTEX: isize = 238;

    // Universal across all Linux architectures since kernel 5.3.
    pub(super) const SYS_PIDFD_OPEN: isize = 434;

    extern "C" {
        pub(super) fn syscall(num: isize, ...) -> isize;
        pub(super) fn clock_gettime(clk_id: i32, tp: *mut TimeSpec) -> i32;
        pub(super) fn poll(fds: *mut PollFd, nfds: usize, timeout: i32) -> i32;
        pub(super) fn kill(pid: i32, sig: i32) -> i32;
        pub(super) fn close(fd: i32) -> i32;
    }
}

#[cfg(all(unix, not(target_os = "linux")))]
mod unix_sys {
    #[repr(C)]
    pub(super) struct TimeSpec {
        pub tv_sec: isize,
        pub tv_nsec: isize,
    }

    #[cfg(any(target_os = "macos", target_os = "ios"))]
    pub(super) const CLOCK_MONOTONIC: i32 = 6;
    #[cfg(not(any(target_os = "macos", target_os = "ios")))]
    pub(super) const CLOCK_MONOTONIC: i32 = 1;

    extern "C" {
        pub(super) fn clock_gettime(clk_id: i32, tp: *mut TimeSpec) -> i32;
        pub(super) fn kill(pid: i32, sig: i32) -> i32;
    }
}

/// Returns current `CLOCK_MONOTONIC` timestamp in nanoseconds (matching C++ `slc_monotonic_now_ns()`).
#[inline]
pub fn monotonic_now_ns() -> u64 {
    #[cfg(target_os = "linux")]
    {
        let mut ts = linux_sys::TimeSpec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        if unsafe { linux_sys::clock_gettime(linux_sys::CLOCK_MONOTONIC, &mut ts) } == 0 {
            return (ts.tv_sec as u64)
                .saturating_mul(1_000_000_000)
                .saturating_add(ts.tv_nsec as u64);
        }
        0
    }
    #[cfg(all(unix, not(target_os = "linux")))]
    {
        let mut ts = unix_sys::TimeSpec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        if unsafe { unix_sys::clock_gettime(unix_sys::CLOCK_MONOTONIC, &mut ts) } == 0 {
            return (ts.tv_sec as u64)
                .saturating_mul(1_000_000_000)
                .saturating_add(ts.tv_nsec as u64);
        }
        0
    }
    #[cfg(not(unix))]
    {
        use std::sync::OnceLock;
        use std::time::Instant;
        static EPOCH: OnceLock<Instant> = OnceLock::new();
        let start = EPOCH.get_or_init(Instant::now);
        start.elapsed().as_nanos().min(u64::MAX as u128) as u64
    }
}

/// Issues a cross-process non-private `FUTEX_WAKE` on Linux.
#[cfg(unix)]
#[inline]
pub(crate) fn futex_wake_shared(word: &AtomicU32, count: i32) {
    #[cfg(all(
        target_os = "linux",
        any(
            target_arch = "x86_64",
            target_arch = "aarch64",
            target_arch = "riscv64",
            target_arch = "x86",
            target_arch = "arm",
            target_arch = "powerpc64",
            target_arch = "s390x"
        )
    ))]
    {
        // Deliberately use FUTEX_WAKE (NOT FUTEX_WAKE_PRIVATE) for cross-process shared memory.
        unsafe {
            let _ = linux_sys::syscall(
                linux_sys::SYS_FUTEX,
                word as *const AtomicU32 as *const u32,
                linux_sys::FUTEX_WAKE,
                count,
                core::ptr::null::<core::ffi::c_void>(),
                core::ptr::null::<core::ffi::c_void>(),
                0i32,
            );
        }
    }
    #[cfg(not(all(
        target_os = "linux",
        any(
            target_arch = "x86_64",
            target_arch = "aarch64",
            target_arch = "riscv64",
            target_arch = "x86",
            target_arch = "arm",
            target_arch = "powerpc64",
            target_arch = "s390x"
        )
    )))]
    {
        let _ = (word, count);
    }
}

/// Issues a cross-process non-private `FUTEX_WAIT` on Linux with a relative timeout.
#[cfg(unix)]
#[inline]
pub(crate) fn futex_wait_shared(word: &AtomicU32, expected: u32, rel_timeout_ns: u64) -> bool {
    #[cfg(all(
        target_os = "linux",
        any(
            target_arch = "x86_64",
            target_arch = "aarch64",
            target_arch = "riscv64",
            target_arch = "x86",
            target_arch = "arm",
            target_arch = "powerpc64",
            target_arch = "s390x"
        )
    ))]
    {
        const MAX_SAFE_SEC: u64 = 0x7FFF_FFFF;
        let sec = rel_timeout_ns / 1_000_000_000;
        let ts = if sec >= MAX_SAFE_SEC {
            linux_sys::TimeSpec {
                tv_sec: MAX_SAFE_SEC as isize,
                tv_nsec: 0,
            }
        } else {
            linux_sys::TimeSpec {
                tv_sec: sec as isize,
                tv_nsec: (rel_timeout_ns % 1_000_000_000) as isize,
            }
        };
        // Deliberately use FUTEX_WAIT (NOT FUTEX_WAIT_PRIVATE) for cross-process shared memory.
        unsafe {
            let _ = linux_sys::syscall(
                linux_sys::SYS_FUTEX,
                word as *const AtomicU32 as *const u32,
                linux_sys::FUTEX_WAIT,
                expected,
                &ts as *const linux_sys::TimeSpec,
                core::ptr::null::<core::ffi::c_void>(),
                0i32,
            );
        }
        true
    }
    #[cfg(not(all(
        target_os = "linux",
        any(
            target_arch = "x86_64",
            target_arch = "aarch64",
            target_arch = "riscv64",
            target_arch = "x86",
            target_arch = "arm",
            target_arch = "powerpc64",
            target_arch = "s390x"
        )
    )))]
    {
        let _ = (word, expected, rel_timeout_ns);
        false
    }
}

/// Clears the odd waiter-armed bit on `word` and wakes one cross-process waiter.
#[cfg(unix)]
#[inline]
pub(crate) fn wake_seq_word(word: &AtomicU32) {
    let mut seq = word.load(Ordering::Relaxed);
    while (seq & 1) != 0 {
        match word.compare_exchange_weak(
            seq,
            seq.wrapping_add(1),
            Ordering::Release,
            Ordering::Relaxed,
        ) {
            Ok(_) => {
                futex_wake_shared(word, 1);
                return;
            }
            Err(actual) => seq = actual,
        }
    }
}

/// Dekker producer/consumer side notification: issues a `SeqCst` fence and
/// wakes the peer only if the odd waiter-armed bit is currently set.
#[cfg(unix)]
#[inline]
pub(crate) fn notify_if_waiting(word: &AtomicU32) {
    fence(Ordering::SeqCst);
    if (word.load(Ordering::Relaxed) & 1) != 0 {
        wake_seq_word(word);
    }
}

/// Dekker waiter-side arming: ensures the odd bit is set with a `SeqCst`
/// fence-to-fence barrier before re-checking ring state and entering `FUTEX_WAIT`.
#[cfg(unix)]
#[inline]
pub(crate) fn arm_waiter_bit(word: &AtomicU32) -> u32 {
    let mut seq = word.load(Ordering::Acquire);
    loop {
        if (seq & 1) != 0 {
            fence(Ordering::SeqCst);
            return seq;
        }
        let armed = seq.wrapping_add(1);
        match word.compare_exchange_weak(seq, armed, Ordering::SeqCst, Ordering::Acquire) {
            Ok(_) => {
                // Portable fence-to-fence Dekker barrier matching C++20 [atomics.order] p4.4.
                fence(Ordering::SeqCst);
                return armed;
            }
            Err(actual) => seq = actual,
        }
    }
}

/// Short sleep used on non-Linux targets or when `shared_futex` is disabled.
#[cfg(unix)]
#[inline]
pub(crate) fn sleep_short_ns(ns: u64) {
    std::thread::sleep(Duration::from_nanos(ns.max(1)));
}

/// Zero-background-thread RAII OS peer liveness probe.
///
/// - On Linux 5.3+, opens a `pidfd` via `SYS_pidfd_open` (immune to PID reuse
///   races once opened) and exposes [`PeerLivenessProbe::native_fd`] for direct
///   event-loop registration (`POLLIN` on peer exit).
/// - On older Linux kernels or non-Linux Unix targets, falls back cleanly to
///   non-blocking `kill(pid, 0)`.
pub struct PeerLivenessProbe {
    pid: u32,
    #[cfg(target_os = "linux")]
    pidfd: RawFd,
}

impl PeerLivenessProbe {
    /// Creates a new liveness probe for OS process `pid`.
    /// Returns `None` if `pid == 0` or `pid > i32::MAX as u32` (prevents negative-PID
    /// `kill(-1, 0)` / process-group probing on untrusted shared-memory values).
    pub fn open(pid: u32) -> Option<Self> {
        if pid == 0 || pid > i32::MAX as u32 {
            return None;
        }
        #[cfg(target_os = "linux")]
        {
            let fd = unsafe { linux_sys::syscall(linux_sys::SYS_PIDFD_OPEN, pid as i32, 0u32) };
            let pidfd = if fd >= 0 { fd as RawFd } else { -1 };
            Some(Self { pid, pidfd })
        }
        #[cfg(not(target_os = "linux"))]
        {
            Some(Self { pid })
        }
    }

    /// Returns the probed OS PID.
    #[inline]
    pub fn pid(&self) -> u32 {
        self.pid
    }

    /// Returns the underlying `pidfd` on Linux when supported (`>= 0`), or `None`.
    #[cfg(unix)]
    #[inline]
    pub fn native_fd(&self) -> Option<RawFd> {
        #[cfg(target_os = "linux")]
        {
            if self.pidfd >= 0 {
                Some(self.pidfd)
            } else {
                None
            }
        }
        #[cfg(not(target_os = "linux"))]
        {
            None
        }
    }

    /// Non-blocking liveness poll. Returns `true` if the peer process still exists,
    /// `false` if the peer has exited.
    pub fn poll_alive(&self) -> bool {
        #[cfg(target_os = "linux")]
        {
            if self.pidfd >= 0 {
                let mut pfd = linux_sys::PollFd {
                    fd: self.pidfd,
                    events: linux_sys::POLLIN,
                    revents: 0,
                };
                let rc = unsafe { linux_sys::poll(&mut pfd, 1, 0) };
                if rc > 0 && (pfd.revents & linux_sys::POLLIN) != 0 {
                    return false;
                }
                return true;
            }
            let rc = unsafe { linux_sys::kill(self.pid as i32, 0) };
            if rc == 0 {
                return true;
            }
            // EPERM (1) means the process exists under another UID.
            std::io::Error::last_os_error().raw_os_error() == Some(1)
        }
        #[cfg(all(unix, not(target_os = "linux")))]
        {
            let rc = unsafe { unix_sys::kill(self.pid as i32, 0) };
            if rc == 0 {
                return true;
            }
            std::io::Error::last_os_error().raw_os_error() == Some(1)
        }
        #[cfg(not(unix))]
        {
            let _ = self.pid;
            true
        }
    }
}

impl Drop for PeerLivenessProbe {
    fn drop(&mut self) {
        #[cfg(target_os = "linux")]
        {
            if self.pidfd >= 0 {
                unsafe {
                    let _ = linux_sys::close(self.pidfd);
                }
                self.pidfd = -1;
            }
        }
    }
}
