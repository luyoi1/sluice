//! Cross-process shared-memory Dekker wakeup handshake (Linux `FUTEX_WAIT`/`FUTEX_WAKE`,
//! macOS 14.4+ `os_sync_wait_on_address_with_timeout`/`os_sync_wake_by_address_any`,
//! Windows named auto-reset `CreateEventW`), monotonic clock helper, and
//! zero-background-thread OS peer liveness probe.
//!
//! Mirrors `modules/ipc/src/shm_ring.cc` and `modules/ipc/src/peer_liveness.cc`
//! with zero external crate dependencies.

use core::sync::atomic::{fence, AtomicU32, Ordering};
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

#[cfg(target_os = "macos")]
mod macos_futex {
    use core::ffi::{c_char, c_void};
    use core::sync::atomic::AtomicU32;
    use std::sync::OnceLock;

    // Exact XNU 14.4+ shared-memory futex ABI constants (MUST be _SHARED, never _NONE).
    pub(super) const OS_SYNC_WAIT_ON_ADDRESS_SHARED: u32 = 0x0000_0001;
    pub(super) const OS_SYNC_WAKE_BY_ADDRESS_SHARED: u32 = 0x0000_0001;
    pub(super) const OS_CLOCK_MACH_ABSOLUTE_TIME: u32 = 32;

    const RTLD_DEFAULT: *mut c_void = (-2isize) as *mut c_void;

    type WaitFn = unsafe extern "C" fn(*mut c_void, u64, usize, u32, u32, u64) -> i32;
    type WakeFn = unsafe extern "C" fn(*mut c_void, usize, u32) -> i32;

    extern "C" {
        fn dlsym(handle: *mut c_void, symbol: *const c_char) -> *mut c_void;
    }

    struct SyncFns {
        wait: Option<WaitFn>,
        wake: Option<WakeFn>,
    }

    static FNS: OnceLock<SyncFns> = OnceLock::new();

    fn resolve() -> &'static SyncFns {
        FNS.get_or_init(|| unsafe {
            let wait_ptr = dlsym(
                RTLD_DEFAULT,
                b"os_sync_wait_on_address_with_timeout\0"
                    .as_ptr()
                    .cast::<c_char>(),
            );
            let wake_ptr = dlsym(
                RTLD_DEFAULT,
                b"os_sync_wake_by_address_any\0".as_ptr().cast::<c_char>(),
            );
            if !wait_ptr.is_null() && !wake_ptr.is_null() {
                SyncFns {
                    wait: Some(core::mem::transmute::<*mut c_void, WaitFn>(wait_ptr)),
                    wake: Some(core::mem::transmute::<*mut c_void, WakeFn>(wake_ptr)),
                }
            } else {
                SyncFns {
                    wait: None,
                    wake: None,
                }
            }
        })
    }

    #[inline]
    pub(super) fn wake_shared(word: &AtomicU32) {
        if let Some(wake) = resolve().wake {
            unsafe {
                let _ = wake(
                    (word as *const AtomicU32).cast::<c_void>() as *mut c_void,
                    4,
                    OS_SYNC_WAKE_BY_ADDRESS_SHARED,
                );
            }
        }
    }

    #[inline]
    pub(super) fn wait_shared(word: &AtomicU32, expected: u32, rel_timeout_ns: u64) -> bool {
        if let Some(wait) = resolve().wait {
            // Clamp per-call relative timeout to 1 hour to avoid XNU arm64
            // nanoseconds_to_absolutetime overflow on extreme durations; outer loop
            // re-checks deadline_ns.
            const MAX_APPLE_TIMEOUT_NS: u64 = 3_600_000_000_000;
            let clamped = rel_timeout_ns.min(MAX_APPLE_TIMEOUT_NS);
            unsafe {
                let _ = wait(
                    (word as *const AtomicU32).cast::<c_void>() as *mut c_void,
                    expected as u64,
                    4,
                    OS_SYNC_WAIT_ON_ADDRESS_SHARED,
                    OS_CLOCK_MACH_ABSOLUTE_TIME,
                    clamped,
                );
            }
            true
        } else {
            false
        }
    }
}

#[cfg(windows)]
pub(crate) mod win32_ipc {
    use core::ffi::c_void;
    use core::ptr;
    use core::sync::atomic::{fence, AtomicU32, Ordering};

    pub(crate) const SYNCHRONIZE: u32 = 0x0010_0000;
    pub(crate) const ERROR_INVALID_PARAMETER: u32 = 87;
    pub(crate) const WAIT_OBJECT_0: u32 = 0x0000_0000;
    pub(crate) const WAIT_TIMEOUT: u32 = 0x0000_0102;
    pub(crate) const MAX_BASE_NAME_LEN: usize = 230;

    extern "system" {
        pub(crate) fn CreateEventW(
            lp_event_attributes: *const c_void,
            b_manual_reset: i32,
            b_initial_state: i32,
            lp_name: *const u16,
        ) -> *mut c_void;
        pub(crate) fn SetEvent(h_event: *mut c_void) -> i32;
        pub(crate) fn WaitForSingleObject(h_handle: *mut c_void, dw_milliseconds: u32) -> u32;
        pub(crate) fn OpenProcess(
            dw_desired_access: u32,
            b_inherit_handle: i32,
            dw_process_id: u32,
        ) -> *mut c_void;
        pub(crate) fn CloseHandle(h_object: *mut c_void) -> i32;
        pub(crate) fn GetLastError() -> u32;
    }

    /// Normalizes a shared-memory base name per the cross-platform Win32 IPC contract:
    /// - Strips at most one leading `'/'`.
    /// - Rejects empty names or lengths `> 230` bytes.
    /// - Rejects control chars (`< 0x20`), non-ASCII (`>= 0x80`), `'\\'`, `'/'`, and `".."`.
    #[inline]
    pub(crate) fn normalize_win_ipc_base(raw_name: &str) -> Option<&str> {
        let trimmed = raw_name.strip_prefix('/').unwrap_or(raw_name);
        let bytes = trimmed.as_bytes();
        if bytes.is_empty() || bytes.len() > MAX_BASE_NAME_LEN {
            return None;
        }
        if trimmed.contains("..") || trimmed.ends_with('.') {
            return None;
        }
        for &c in bytes {
            if !(0x20..0x80).contains(&c) || c == b'\\' || c == b'/' {
                return None;
            }
        }
        Some(trimmed)
    }

    /// Encodes `L"Local\\<trimmed><suffix>\0"` as a NUL-terminated UTF-16 vector.
    pub(crate) fn encode_win32_local_wide(trimmed: &str, suffix: &str) -> Vec<u16> {
        let mut out = Vec::with_capacity(6 + trimmed.len() + suffix.len() + 1);
        for &b in b"Local\\" {
            out.push(b as u16);
        }
        for &b in trimmed.as_bytes() {
            out.push(b as u16);
        }
        for &b in suffix.as_bytes() {
            out.push(b as u16);
        }
        out.push(0);
        out
    }

    /// Converts remaining nanoseconds to a Win32 `WaitForSingleObject` timeout in ms,
    /// rounding up any non-zero duration to `>= 1 ms` and clamping `<= 0xFFFF_FFFE`
    /// (NEVER `INFINITE = 0xFFFF_FFFF`).
    #[inline]
    pub(crate) fn clamp_ceil_ms(rem_ns: u64) -> u32 {
        if rem_ns == 0 {
            return 0;
        }
        let ms = rem_ns.saturating_add(999_999) / 1_000_000;
        ms.clamp(1, 0xFFFF_FFFE) as u32
    }

    /// RAII wrapper around a Win32 named auto-reset event (`CreateEventW(Local\...)`).
    ///
    /// Used strictly with the Dekker waiter-bit protocol on `producer_wake_seq` /
    /// `consumer_wake_seq` for cross-process wakeups (zero hidden threads).
    pub(crate) struct Win32WakeEvent {
        handle: *mut c_void,
    }

    unsafe impl Send for Win32WakeEvent {}
    unsafe impl Sync for Win32WakeEvent {}

    impl Win32WakeEvent {
        /// Creates or opens the auto-reset kernel event `Local\<trimmed><suffix>`.
        pub(crate) fn open_named(trimmed_base: &str, suffix: &str) -> core::result::Result<Self, i32> {
            let wname = encode_win32_local_wide(trimmed_base, suffix);
            // bManualReset = FALSE (auto-reset), bInitialState = FALSE.
            // ERROR_ALREADY_EXISTS with non-null handle is normal peer-open success.
            let h = unsafe { CreateEventW(ptr::null(), 0, 0, wname.as_ptr()) };
            if h.is_null() {
                return Err(unsafe { GetLastError() as i32 });
            }
            Ok(Self { handle: h })
        }

        #[inline]
        pub(crate) fn signal(&self) {
            if !self.handle.is_null() {
                unsafe {
                    let _ = SetEvent(self.handle);
                }
            }
        }

        #[inline]
        pub(crate) fn wait_ns(&self, rem_ns: u64) {
            if !self.handle.is_null() {
                let ms = clamp_ceil_ms(rem_ns);
                unsafe {
                    let _ = WaitForSingleObject(self.handle, ms);
                }
            }
        }
    }

    impl Drop for Win32WakeEvent {
        fn drop(&mut self) {
            if !self.handle.is_null() {
                unsafe {
                    let _ = CloseHandle(self.handle);
                }
                self.handle = ptr::null_mut();
            }
        }
    }

    /// Win32 Dekker notifier: issues `SeqCst` fence, fast-exits with 0 syscalls
    /// when `(wake_seq & 1) == 0`, otherwise clears odd->even via CAS and only
    /// the CAS winner calls `SetEvent`.
    #[inline]
    pub(crate) fn notify_if_waiting_win32(word: &AtomicU32, ev: Option<&Win32WakeEvent>) {
        fence(Ordering::SeqCst);
        let mut seq = word.load(Ordering::Relaxed);
        if (seq & 1) == 0 {
            return;
        }
        while (seq & 1) != 0 {
            match word.compare_exchange_weak(
                seq,
                seq.wrapping_add(1),
                Ordering::Release,
                Ordering::Relaxed,
            ) {
                Ok(_) => {
                    if let Some(e) = ev {
                        e.signal();
                    }
                    return;
                }
                Err(actual) => seq = actual,
            }
        }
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

/// Issues a cross-process shared futex wake on Linux (`FUTEX_WAKE`) or macOS 14.4+
/// (`os_sync_wake_by_address_any(..., OS_SYNC_WAKE_BY_ADDRESS_SHARED)`).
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
    #[cfg(target_os = "macos")]
    {
        let _ = count;
        macos_futex::wake_shared(word);
    }
    #[cfg(not(any(
        target_os = "macos",
        all(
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
        )
    )))]
    {
        let _ = (word, count);
    }
}

/// Issues a cross-process shared futex wait with a relative timeout on Linux
/// (`FUTEX_WAIT`) or macOS 14.4+ (`os_sync_wait_on_address_with_timeout`).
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
    #[cfg(target_os = "macos")]
    {
        macos_futex::wait_shared(word, expected, rel_timeout_ns)
    }
    #[cfg(not(any(
        target_os = "macos",
        all(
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
/// fence-to-fence barrier before re-checking ring state and entering wait.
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

/// Short sleep fallback when native shared wait is unavailable or disabled.
#[inline]
pub(crate) fn sleep_short_ns(ns: u64) {
    std::thread::sleep(Duration::from_nanos(ns.max(1)));
}

/// Zero-background-thread RAII OS peer liveness probe.
///
/// - On Linux 5.3+, opens a `pidfd` via `SYS_pidfd_open` (immune to PID reuse
///   races once opened) and exposes [`PeerLivenessProbe::native_fd`] for direct
///   event-loop registration (`POLLIN` on peer exit).
/// - On Windows, opens a `SYNCHRONIZE` process handle via `OpenProcess` and
///   polls non-blocking via `WaitForSingleObject(handle, 0)`.
/// - On older Linux kernels or other Unix targets, falls back cleanly to
///   non-blocking `kill(pid, 0)`.
pub struct PeerLivenessProbe {
    pid: u32,
    #[cfg(target_os = "linux")]
    pidfd: RawFd,
    #[cfg(windows)]
    handle: *mut core::ffi::c_void,
    #[cfg(windows)]
    already_dead: bool,
}

#[cfg(windows)]
unsafe impl Send for PeerLivenessProbe {}
#[cfg(windows)]
unsafe impl Sync for PeerLivenessProbe {}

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
        #[cfg(windows)]
        {
            let h = unsafe { win32_ipc::OpenProcess(win32_ipc::SYNCHRONIZE, 0, pid) };
            if !h.is_null() {
                Some(Self {
                    pid,
                    handle: h,
                    already_dead: false,
                })
            } else {
                let err = unsafe { win32_ipc::GetLastError() };
                if err == win32_ipc::ERROR_INVALID_PARAMETER {
                    Some(Self {
                        pid,
                        handle: core::ptr::null_mut(),
                        already_dead: true,
                    })
                } else {
                    None
                }
            }
        }
        #[cfg(all(not(target_os = "linux"), not(windows)))]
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
        #[cfg(windows)]
        {
            if self.already_dead || self.handle.is_null() {
                return false;
            }
            let rc = unsafe { win32_ipc::WaitForSingleObject(self.handle, 0) };
            if rc == win32_ipc::WAIT_OBJECT_0 {
                return false;
            }
            rc == win32_ipc::WAIT_TIMEOUT
        }
        #[cfg(all(not(unix), not(windows)))]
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
        #[cfg(windows)]
        {
            if !self.handle.is_null() {
                unsafe {
                    let _ = win32_ipc::CloseHandle(self.handle);
                }
                self.handle = core::ptr::null_mut();
            }
        }
    }
}
