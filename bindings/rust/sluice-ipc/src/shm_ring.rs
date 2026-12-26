//! Zero-copy cross-process SPSC shared-memory ring buffer (`ShmRing`),
//! OS shared-memory mapping (`ShmRegion`), and optional Tokio `AsyncShmRing`.
//!
//! Binary-compatible byte-for-byte with C++ `sluice::ipc::ShmRing` (`v1` wire
//! protocol + v1.2 Line 3 liveness extension).

use core::ffi::c_void;
use core::fmt;
use core::ptr;
use core::slice;
#[cfg(unix)]
use core::sync::atomic::{AtomicI32, AtomicU64};
use core::sync::atomic::{AtomicBool, Ordering};
#[cfg(unix)]
use std::ffi::CString;
#[cfg(unix)]
use std::os::unix::io::{AsRawFd, RawFd};
use std::sync::Arc;
#[cfg(windows)]
use std::sync::Mutex;
use std::time::Duration;

use crate::futex;
use crate::header::{
    aligned_frame_total, is_power_of_two_u64, required_bytes, FrameHeader, ShmRingHeader,
    FRAME_FLAG_SKIP_WRAP, FRAME_HEADER_BYTES, IPC_FLAG_EVENTFD_WAKE, IPC_FLAG_INITIALIZED,
    IPC_FLAG_PEER_LIVENESS, IPC_FLAG_SHARED_FUTEX, IPC_FLAG_URING_FUTEX, IPC_HEADER_BYTES,
    IPC_MAGIC, IPC_MAX_CAPACITY, IPC_MIN_CAPACITY, IPC_VERSION, LIVENESS_CONSUMER_DEAD,
    LIVENESS_CONSUMER_REGISTERED, LIVENESS_PRODUCER_DEAD, LIVENESS_PRODUCER_REGISTERED,
};

/// Typed error for `sluice-ipc` operations, mirroring Sluice's core error codes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum IpcError {
    /// Invalid argument, alignment, capacity, or malformed shm name.
    InvalidArg,
    /// Out of memory, file descriptors, or mapping space.
    NoMem,
    /// Ring full (`try_reserve`), ring empty (`try_peek`), or `O_EXCL` exists.
    Busy,
    /// Blocking wait timed out.
    Timeout,
    /// Peer closed the ring (`producer_closed` / `consumer_closed` / dead peer).
    EngineClosing,
    /// Protocol corruption or untrusted-peer bounds/alignment violation.
    Internal,
    /// Ancillary fd count exceeded limit or `MSG_CTRUNC` truncation occurred.
    OverBudget,
    /// Raw OS errno returned by an underlying syscall.
    Io(i32),
}

impl fmt::Display for IpcError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidArg => f.write_str("invalid argument"),
            Self::NoMem => f.write_str("out of memory or descriptors"),
            Self::Busy => f.write_str("resource busy"),
            Self::Timeout => f.write_str("operation timed out"),
            Self::EngineClosing => f.write_str("peer closed"),
            Self::Internal => f.write_str("internal or wire-protocol error"),
            Self::OverBudget => f.write_str("over budget or truncated control message"),
            Self::Io(errno) => write!(f, "OS error (errno={errno})"),
        }
    }
}

impl std::error::Error for IpcError {}

/// Convenience result alias for `sluice-ipc`.
pub type Result<T> = core::result::Result<T, IpcError>;

/// Mode for opening a named POSIX shared-memory object.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ShmMode {
    /// `O_CREAT | O_EXCL` (returns [`IpcError::Busy`] if already exists).
    CreateExclusive = 0,
    /// `O_CREAT` (creates if missing, otherwise opens existing).
    CreateOrOpen = 1,
    /// Open an existing named shared-memory object only.
    OpenExisting = 2,
}

/// Endpoint role in an SPSC [`ShmRing`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum PeerRole {
    Producer = 0,
    Consumer = 1,
}

/// Configuration for initializing a fresh [`ShmRing`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct IpcConfig {
    /// Ring data capacity in bytes (power of two in `[64, 1 << 30]`).
    pub data_capacity: u64,
    /// Enable cross-process shared wakeup (Linux futex, macOS 14.4+ shared futex, Windows named event).
    pub enable_shared_futex: bool,
    /// Enable v1.2 Line 3 peer liveness fields.
    pub enable_peer_liveness: bool,
    /// Advertise external `eventfd`/pipe wake support in header flags.
    pub enable_eventfd_wake: bool,
    /// Advertise Linux `io_uring` futex wakeup support (`IPC_FLAG_URING_FUTEX`).
    pub enable_uring_futex: bool,
}

impl Default for IpcConfig {
    fn default() -> Self {
        Self {
            data_capacity: 65_536,
            enable_shared_futex: true,
            enable_peer_liveness: true,
            enable_eventfd_wake: false,
            enable_uring_futex: false,
        }
    }
}

/// Point-in-time snapshot of [`ShmRing`] counters and Line 3 liveness state.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct IpcStats {
    pub data_capacity: u64,
    pub write_pos: u64,
    pub read_pos: u64,
    pub used_bytes: u64,
    pub frames_committed: u64,
    pub bytes_committed: u64,
    pub frames_consumed: u64,
    pub bytes_consumed: u64,
    pub epoch: u64,
    pub reset_gen: u32,
    pub producer_pid: u32,
    pub consumer_pid: u32,
    pub producer_heartbeat_ns: u64,
    pub consumer_heartbeat_ns: u64,
    pub liveness_flags: u32,
    pub producer_closed: bool,
    pub consumer_closed: bool,
}

#[cfg(unix)]
mod posix_shm {
    use super::*;
    use core::ffi::c_char;

    pub(super) const PROT_READ: i32 = 1;
    pub(super) const PROT_WRITE: i32 = 2;
    pub(super) const MAP_SHARED: i32 = 1;
    pub(super) const MAP_FAILED: *mut c_void = !0usize as *mut c_void;

    pub(super) const O_RDWR: i32 = 2;
    #[cfg(target_os = "linux")]
    pub(super) const O_CREAT: i32 = 0o100;
    #[cfg(target_os = "linux")]
    pub(super) const O_EXCL: i32 = 0o200;
    #[cfg(not(target_os = "linux"))]
    pub(super) const O_CREAT: i32 = 0x0200;
    #[cfg(not(target_os = "linux"))]
    pub(super) const O_EXCL: i32 = 0x0800;

    pub(super) const F_SETFD: i32 = 2;
    pub(super) const FD_CLOEXEC: i32 = 1;

    #[cfg(target_os = "linux")]
    pub(super) const SC_PAGESIZE: i32 = 30;
    #[cfg(any(target_os = "macos", target_os = "ios"))]
    pub(super) const SC_PAGESIZE: i32 = 29;
    #[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "ios")))]
    pub(super) const SC_PAGESIZE: i32 = 30;

    #[cfg(target_os = "linux")]
    pub(super) const MFD_CLOEXEC: u32 = 1;

    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    pub(super) const SYS_MEMFD_CREATE: isize = 319;
    #[cfg(all(target_os = "linux", any(target_arch = "aarch64", target_arch = "riscv64")))]
    pub(super) const SYS_MEMFD_CREATE: isize = 279;
    #[cfg(all(target_os = "linux", target_arch = "x86"))]
    pub(super) const SYS_MEMFD_CREATE: isize = 356;
    #[cfg(all(target_os = "linux", target_arch = "arm"))]
    pub(super) const SYS_MEMFD_CREATE: isize = 385;

    pub(super) const EINTR: i32 = 4;

    #[cfg(any(target_os = "macos", target_os = "ios"))]
    extern "C" {
        pub(super) fn shm_open(name: *const c_char, oflag: i32, ...) -> i32;
        pub(super) fn shm_unlink(name: *const c_char) -> i32;
    }

    #[cfg(not(any(target_os = "macos", target_os = "ios")))]
    #[cfg_attr(all(target_os = "linux", target_env = "gnu"), link(name = "rt"))]
    extern "C" {
        pub(super) fn shm_open(name: *const c_char, oflag: i32, mode: u32) -> i32;
        pub(super) fn shm_unlink(name: *const c_char) -> i32;
    }

    extern "C" {
        pub(super) fn mmap(
            addr: *mut c_void,
            len: usize,
            prot: i32,
            flags: i32,
            fd: i32,
            offset: isize,
        ) -> *mut c_void;
        pub(super) fn munmap(addr: *mut c_void, len: usize) -> i32;
        pub(super) fn ftruncate(fd: i32, length: isize) -> i32;
        pub(super) fn close(fd: i32) -> i32;
        pub(super) fn fcntl(fd: i32, cmd: i32, ...) -> i32;
        pub(super) fn sysconf(name: i32) -> isize;
        pub(super) fn write(fd: i32, buf: *const c_void, count: usize) -> isize;
        #[cfg(feature = "tokio")]
        pub(super) fn read(fd: i32, buf: *mut c_void, count: usize) -> isize;
        #[cfg(target_os = "linux")]
        pub(super) fn syscall(num: isize, ...) -> isize;
        #[cfg(target_os = "linux")]
        pub(super) fn eventfd(initval: u32, flags: i32) -> i32;
    }

    #[cfg(target_os = "linux")]
    pub(super) const EFD_NONBLOCK: i32 = 0o4000;
    #[cfg(target_os = "linux")]
    pub(super) const EFD_CLOEXEC: i32 = 0o2000000;

    pub(super) fn map_last_errno() -> IpcError {
        let err = std::io::Error::last_os_error().raw_os_error().unwrap_or(0);
        map_errno(err)
    }

    pub(super) fn map_errno(err: i32) -> IpcError {
        #[cfg(target_os = "linux")]
        const EAGAIN: i32 = 11;
        #[cfg(not(target_os = "linux"))]
        const EAGAIN: i32 = 35;

        #[cfg(target_os = "linux")]
        const ENAMETOOLONG: i32 = 36;
        #[cfg(not(target_os = "linux"))]
        const ENAMETOOLONG: i32 = 63;

        match err {
            2 | 9 | 22 => IpcError::InvalidArg, // ENOENT, EBADF, EINVAL
            e if e == ENAMETOOLONG => IpcError::InvalidArg,
            12 | 23 | 24 | 28 => IpcError::NoMem, // ENOMEM, ENFILE, EMFILE, ENOSPC
            17 => IpcError::Busy,                 // EEXIST
            e if e == EAGAIN => IpcError::Busy,
            other => IpcError::Io(other),
        }
    }

    pub(super) fn align_up_page(bytes: usize) -> Option<usize> {
        if bytes == 0 {
            return None;
        }
        let ps = unsafe { sysconf(SC_PAGESIZE) };
        let page = if ps > 0 { ps as usize } else { 4096 };
        if !page.is_power_of_two() {
            return None;
        }
        let mask = page - 1;
        let aligned = bytes.checked_add(mask)? & !mask;
        if aligned > isize::MAX as usize {
            return None;
        }
        Some(aligned)
    }

    pub(super) fn ftruncate_retry(fd: RawFd, size: usize) -> core::result::Result<(), IpcError> {
        loop {
            let rc = unsafe { ftruncate(fd, size as isize) };
            if rc == 0 {
                return Ok(());
            }
            let err = std::io::Error::last_os_error().raw_os_error().unwrap_or(0);
            if err != EINTR {
                return Err(map_errno(err));
            }
        }
    }

    pub(super) fn validate_posix_shm_name(name: &str) -> Result<CString> {
        let b = name.as_bytes();
        if b.len() < 2 || b.len() > 250 || b[0] != b'/' {
            return Err(IpcError::InvalidArg);
        }
        if name == "/." || name == "/.." || b[1..].contains(&b'/') {
            return Err(IpcError::InvalidArg);
        }
        CString::new(name).map_err(|_| IpcError::InvalidArg)
    }

    /// Writes a non-blocking wake signal to an external `eventfd` or pipe write fd.
    /// Retries on `EINTR` and ignores `EAGAIN`/`EWOULDBLOCK` (Contract 1.3).
    #[inline]
    pub(super) fn signal_wake_fd(fd: RawFd) {
        if fd < 0 {
            return;
        }
        #[cfg(target_os = "linux")]
        {
            let val: u64 = 1;
            loop {
                let n = unsafe { write(fd, (&val as *const u64).cast::<c_void>(), 8) };
                if n < 0 {
                    let err = std::io::Error::last_os_error().raw_os_error().unwrap_or(0);
                    if err == EINTR {
                        continue;
                    }
                }
                break;
            }
        }
        #[cfg(not(target_os = "linux"))]
        {
            let val: u8 = 1;
            loop {
                let n = unsafe { write(fd, (&val as *const u8).cast::<c_void>(), 1) };
                if n < 0 {
                    let err = std::io::Error::last_os_error().raw_os_error().unwrap_or(0);
                    if err == EINTR {
                        continue;
                    }
                }
                break;
            }
        }
    }

    /// Drains any pending bytes from a non-blocking `eventfd` or pipe read fd,
    /// retrying on `EINTR` until `EAGAIN`/`EWOULDBLOCK` or short read.
    #[cfg(feature = "tokio")]
    #[inline]
    pub(super) fn drain_wake_fd(fd: RawFd) {
        if fd < 0 {
            return;
        }
        let mut buf = [0u8; 64];
        loop {
            let n = unsafe { read(fd, buf.as_mut_ptr().cast::<c_void>(), buf.len()) };
            if n < 0 {
                let err = std::io::Error::last_os_error().raw_os_error().unwrap_or(0);
                if err == EINTR {
                    continue;
                }
                break;
            }
            if n == 0 || (n as usize) < buf.len() {
                break;
            }
        }
    }
}

/// Creates a non-blocking `EFD_NONBLOCK | EFD_CLOEXEC` Linux `eventfd` suitable
/// for cross-process [`ShmRing::set_wake_fds`] and `AsyncShmRing` (with
/// `feature = "tokio"`).
#[cfg(target_os = "linux")]
pub fn create_wake_eventfd() -> Result<RawFd> {
    let fd = unsafe {
        posix_shm::eventfd(0, posix_shm::EFD_NONBLOCK | posix_shm::EFD_CLOEXEC)
    };
    if fd < 0 {
        return Err(posix_shm::map_last_errno());
    }
    Ok(fd)
}

#[cfg(windows)]
mod win32_shm {
    use super::*;

    pub(super) const INVALID_HANDLE_VALUE: *mut c_void = (-1isize) as *mut c_void;
    pub(super) const PAGE_READWRITE: u32 = 0x04;
    pub(super) const FILE_MAP_ALL_ACCESS: u32 = 0x000F_001F;
    pub(super) const ERROR_ALREADY_EXISTS: u32 = 183;
    pub(super) const ERROR_NOT_ENOUGH_MEMORY: u32 = 8;
    pub(super) const ERROR_OUTOFMEMORY: u32 = 14;

    #[repr(C)]
    pub(super) struct SystemInfo {
        pub dw_oem_id: u32,
        pub dw_page_size: u32,
        pub lp_minimum_application_address: *mut c_void,
        pub lp_maximum_application_address: *mut c_void,
        pub dw_active_processor_mask: usize,
        pub dw_number_of_processors: u32,
        pub dw_processor_type: u32,
        pub dw_allocation_granularity: u32,
        pub w_processor_level: u16,
        pub w_processor_revision: u16,
    }

    extern "system" {
        pub(super) fn GetSystemInfo(lp_system_info: *mut SystemInfo);
        pub(super) fn CreateFileMappingW(
            h_file: *mut c_void,
            lp_file_mapping_attributes: *const c_void,
            fl_protect: u32,
            dw_maximum_size_high: u32,
            dw_maximum_size_low: u32,
            lp_name: *const u16,
        ) -> *mut c_void;
        pub(super) fn OpenFileMappingW(
            dw_desired_access: u32,
            b_inherit_handle: i32,
            lp_name: *const u16,
        ) -> *mut c_void;
        pub(super) fn MapViewOfFile(
            h_file_mapping_object: *mut c_void,
            dw_desired_access: u32,
            dw_file_offset_high: u32,
            dw_file_offset_low: u32,
            dw_number_of_bytes_to_map: usize,
        ) -> *mut c_void;
        pub(super) fn UnmapViewOfFile(lp_base_address: *const c_void) -> i32;
        pub(super) fn CloseHandle(h_object: *mut c_void) -> i32;
        pub(super) fn GetLastError() -> u32;
    }

    pub(super) fn align_up_page(bytes: usize) -> Option<usize> {
        if bytes == 0 {
            return None;
        }
        let mut si: SystemInfo = unsafe { core::mem::zeroed() };
        unsafe {
            GetSystemInfo(&mut si);
        }
        let page = if si.dw_page_size > 0 {
            si.dw_page_size as usize
        } else {
            4096
        };
        if !page.is_power_of_two() {
            return None;
        }
        let mask = page - 1;
        let aligned = bytes.checked_add(mask)? & !mask;
        if aligned > isize::MAX as usize {
            return None;
        }
        Some(aligned)
    }
}

/// RAII cross-process shared-memory mapping (`memfd_create`/`shm_open` on Unix,
/// `CreateFileMappingW`/`OpenFileMappingW` + `MapViewOfFile` on Windows).
pub struct ShmRegion {
    ptr: *mut u8,
    len: usize,
    #[cfg(unix)]
    fd: RawFd,
    #[cfg(unix)]
    owns_fd: bool,
    #[cfg(windows)]
    handle: *mut c_void,
    #[cfg(windows)]
    win32_shm_name: Option<String>,
}

unsafe impl Send for ShmRegion {}
unsafe impl Sync for ShmRegion {}

impl ShmRegion {
    /// Creates an anonymous page-aligned shared-memory region.
    pub fn create_anonymous(bytes: usize, debug_name: &str) -> Result<Self> {
        #[cfg(unix)]
        {
            let _ = debug_name;
            let mapped_size = posix_shm::align_up_page(bytes).ok_or(IpcError::InvalidArg)?;
            let mut fd: RawFd = -1;

            #[cfg(all(
                target_os = "linux",
                any(
                    target_arch = "x86_64",
                    target_arch = "aarch64",
                    target_arch = "riscv64",
                    target_arch = "x86",
                    target_arch = "arm"
                )
            ))]
            {
                let name_str = if debug_name.is_empty() {
                    "sluice_ipc"
                } else {
                    debug_name
                };
                if let Ok(cname) = CString::new(name_str) {
                    let rc = unsafe {
                        posix_shm::syscall(
                            posix_shm::SYS_MEMFD_CREATE,
                            cname.as_ptr(),
                            posix_shm::MFD_CLOEXEC,
                        )
                    };
                    if rc >= 0 {
                        fd = rc as RawFd;
                    }
                }
            }

            if fd < 0 {
                static ANON_SEQ: AtomicU64 = AtomicU64::new(0);
                let seq = ANON_SEQ.fetch_add(1, Ordering::Relaxed);
                let pid = std::process::id();
                let tmp_name = format!("/slc_a_{pid}_{seq}");
                let cname = CString::new(tmp_name).map_err(|_| IpcError::InvalidArg)?;
                fd = unsafe {
                    posix_shm::shm_open(
                        cname.as_ptr(),
                        posix_shm::O_RDWR | posix_shm::O_CREAT | posix_shm::O_EXCL,
                        0o600 as core::ffi::c_uint,
                    )
                };
                if fd < 0 {
                    return Err(posix_shm::map_last_errno());
                }
                unsafe {
                    let _ = posix_shm::shm_unlink(cname.as_ptr());
                    let _ = posix_shm::fcntl(fd, posix_shm::F_SETFD, posix_shm::FD_CLOEXEC);
                }
            }

            if let Err(e) = posix_shm::ftruncate_retry(fd, mapped_size) {
                unsafe {
                    let _ = posix_shm::close(fd);
                }
                return Err(e);
            }

            let ptr = unsafe {
                posix_shm::mmap(
                    ptr::null_mut(),
                    mapped_size,
                    posix_shm::PROT_READ | posix_shm::PROT_WRITE,
                    posix_shm::MAP_SHARED,
                    fd,
                    0,
                )
            };
            if ptr == posix_shm::MAP_FAILED {
                let err = posix_shm::map_last_errno();
                unsafe {
                    let _ = posix_shm::close(fd);
                }
                return Err(err);
            }

            Ok(Self {
                ptr: ptr.cast::<u8>(),
                len: mapped_size,
                fd,
                owns_fd: true,
            })
        }
        #[cfg(windows)]
        {
            let _ = debug_name;
            let mapped_size = win32_shm::align_up_page(bytes).ok_or(IpcError::InvalidArg)?;
            let sz64 = mapped_size as u64;
            let hi = (sz64 >> 32) as u32;
            let lo = (sz64 & 0xFFFF_FFFF) as u32;
            let h = unsafe {
                win32_shm::CreateFileMappingW(
                    win32_shm::INVALID_HANDLE_VALUE,
                    ptr::null(),
                    win32_shm::PAGE_READWRITE,
                    hi,
                    lo,
                    ptr::null(),
                )
            };
            if h.is_null() {
                let err = unsafe { win32_shm::GetLastError() };
                return Err(
                    if err == win32_shm::ERROR_NOT_ENOUGH_MEMORY
                        || err == win32_shm::ERROR_OUTOFMEMORY
                    {
                        IpcError::NoMem
                    } else {
                        IpcError::Internal
                    },
                );
            }
            let view = unsafe {
                win32_shm::MapViewOfFile(h, win32_shm::FILE_MAP_ALL_ACCESS, 0, 0, mapped_size)
            };
            if view.is_null() {
                unsafe {
                    let _ = win32_shm::CloseHandle(h);
                }
                return Err(IpcError::NoMem);
            }
            Ok(Self {
                ptr: view.cast::<u8>(),
                len: mapped_size,
                handle: h,
                win32_shm_name: None,
            })
        }
    }

    /// Maps an existing POSIX file descriptor (e.g. received via `SCM_RIGHTS`).
    /// On error, the caller retains ownership of `fd`.
    #[cfg(unix)]
    pub fn from_fd(fd: RawFd, bytes: usize, take_ownership: bool) -> Result<Self> {
        if fd < 0 || bytes == 0 {
            return Err(IpcError::InvalidArg);
        }
        let mapped_size = posix_shm::align_up_page(bytes).ok_or(IpcError::InvalidArg)?;
        let ptr = unsafe {
            posix_shm::mmap(
                ptr::null_mut(),
                mapped_size,
                posix_shm::PROT_READ | posix_shm::PROT_WRITE,
                posix_shm::MAP_SHARED,
                fd,
                0,
            )
        };
        if ptr == posix_shm::MAP_FAILED {
            return Err(posix_shm::map_last_errno());
        }
        Ok(Self {
            ptr: ptr.cast::<u8>(),
            len: mapped_size,
            fd,
            owns_fd: take_ownership,
        })
    }

    /// Creates or opens a named cross-process shared-memory region
    /// (`shm_open` on Unix; `Local\<trimmed>` file mapping on Windows).
    pub fn open_named(name: &str, bytes: usize, mode: ShmMode) -> Result<Self> {
        #[cfg(unix)]
        {
            let cname = posix_shm::validate_posix_shm_name(name)?;
            let mapped_size = posix_shm::align_up_page(bytes).ok_or(IpcError::InvalidArg)?;
            let oflags = match mode {
                ShmMode::CreateExclusive => {
                    posix_shm::O_RDWR | posix_shm::O_CREAT | posix_shm::O_EXCL
                }
                ShmMode::CreateOrOpen => posix_shm::O_RDWR | posix_shm::O_CREAT,
                ShmMode::OpenExisting => posix_shm::O_RDWR,
            };
            let fd = unsafe {
                posix_shm::shm_open(cname.as_ptr(), oflags, 0o600 as core::ffi::c_uint)
            };
            if fd < 0 {
                return Err(posix_shm::map_last_errno());
            }
            unsafe {
                let _ = posix_shm::fcntl(fd, posix_shm::F_SETFD, posix_shm::FD_CLOEXEC);
            }
            if mode != ShmMode::OpenExisting {
                if let Err(e) = posix_shm::ftruncate_retry(fd, mapped_size) {
                    unsafe {
                        let _ = posix_shm::close(fd);
                    }
                    return Err(e);
                }
            }
            let ptr = unsafe {
                posix_shm::mmap(
                    ptr::null_mut(),
                    mapped_size,
                    posix_shm::PROT_READ | posix_shm::PROT_WRITE,
                    posix_shm::MAP_SHARED,
                    fd,
                    0,
                )
            };
            if ptr == posix_shm::MAP_FAILED {
                let err = posix_shm::map_last_errno();
                unsafe {
                    let _ = posix_shm::close(fd);
                }
                return Err(err);
            }
            Ok(Self {
                ptr: ptr.cast::<u8>(),
                len: mapped_size,
                fd,
                owns_fd: true,
            })
        }
        #[cfg(windows)]
        {
            let trimmed = futex::win32_ipc::normalize_win_ipc_base(name)
                .ok_or(IpcError::InvalidArg)?;
            let mapped_size = win32_shm::align_up_page(bytes).ok_or(IpcError::InvalidArg)?;
            let wname = futex::win32_ipc::encode_win32_local_wide(trimmed, "");
            let h = if mode == ShmMode::OpenExisting {
                let handle = unsafe {
                    win32_shm::OpenFileMappingW(win32_shm::FILE_MAP_ALL_ACCESS, 0, wname.as_ptr())
                };
                if handle.is_null() {
                    return Err(IpcError::InvalidArg);
                }
                handle
            } else {
                let sz64 = mapped_size as u64;
                let hi = (sz64 >> 32) as u32;
                let lo = (sz64 & 0xFFFF_FFFF) as u32;
                let handle = unsafe {
                    win32_shm::CreateFileMappingW(
                        win32_shm::INVALID_HANDLE_VALUE,
                        ptr::null(),
                        win32_shm::PAGE_READWRITE,
                        hi,
                        lo,
                        wname.as_ptr(),
                    )
                };
                if handle.is_null() {
                    let err = unsafe { win32_shm::GetLastError() };
                    return Err(
                        if err == win32_shm::ERROR_NOT_ENOUGH_MEMORY
                            || err == win32_shm::ERROR_OUTOFMEMORY
                        {
                            IpcError::NoMem
                        } else {
                            IpcError::Internal
                        },
                    );
                }
                if mode == ShmMode::CreateExclusive
                    && unsafe { win32_shm::GetLastError() } == win32_shm::ERROR_ALREADY_EXISTS
                {
                    unsafe {
                        let _ = win32_shm::CloseHandle(handle);
                    }
                    return Err(IpcError::Busy);
                }
                handle
            };
            let view = unsafe {
                win32_shm::MapViewOfFile(h, win32_shm::FILE_MAP_ALL_ACCESS, 0, 0, mapped_size)
            };
            if view.is_null() {
                unsafe {
                    let _ = win32_shm::CloseHandle(h);
                }
                return Err(IpcError::NoMem);
            }
            Ok(Self {
                ptr: view.cast::<u8>(),
                len: mapped_size,
                handle: h,
                win32_shm_name: Some(trimmed.to_string()),
            })
        }
    }

    /// Unlinks a named shared-memory object (`shm_unlink` on Unix; validates name
    /// and returns `Ok(())` on Windows since kernel section objects are reference-counted).
    pub fn unlink_named(name: &str) -> Result<()> {
        #[cfg(unix)]
        {
            let cname = posix_shm::validate_posix_shm_name(name)?;
            if unsafe { posix_shm::shm_unlink(cname.as_ptr()) } != 0 {
                return Err(posix_shm::map_last_errno());
            }
            Ok(())
        }
        #[cfg(windows)]
        {
            let _ = futex::win32_ipc::normalize_win_ipc_base(name).ok_or(IpcError::InvalidArg)?;
            Ok(())
        }
    }

    #[cfg(windows)]
    #[inline]
    pub(crate) fn win32_shm_base_name(&self) -> Option<&str> {
        self.win32_shm_name.as_deref()
    }

    #[inline]
    pub fn as_ptr(&self) -> *const u8 {
        self.ptr
    }

    #[inline]
    pub fn as_mut_ptr(&self) -> *mut u8 {
        self.ptr
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.len
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
}

#[cfg(unix)]
impl AsRawFd for ShmRegion {
    #[inline]
    fn as_raw_fd(&self) -> RawFd {
        self.fd
    }
}

impl Drop for ShmRegion {
    fn drop(&mut self) {
        #[cfg(unix)]
        {
            if !self.ptr.is_null() && self.len > 0 {
                unsafe {
                    let _ = posix_shm::munmap(self.ptr.cast::<c_void>(), self.len);
                }
                self.ptr = ptr::null_mut();
                self.len = 0;
            }
            if self.owns_fd && self.fd >= 0 {
                unsafe {
                    let _ = posix_shm::close(self.fd);
                }
                self.fd = -1;
                self.owns_fd = false;
            }
        }
        #[cfg(windows)]
        {
            if !self.ptr.is_null() {
                unsafe {
                    let _ = win32_shm::UnmapViewOfFile(self.ptr.cast::<c_void>());
                }
                self.ptr = ptr::null_mut();
                self.len = 0;
            }
            if !self.handle.is_null() {
                unsafe {
                    let _ = win32_shm::CloseHandle(self.handle);
                }
                self.handle = ptr::null_mut();
            }
        }
    }
}

/// Zero-copy producer reservation into a [`ShmRing`].
///
/// Must be finalized via [`Reservation::commit`] (or [`ShmRing::commit`]).
/// Dropping without committing safely aborts the reservation without advancing `write_pos`.
#[must_use = "Reservation must be committed via .commit() to publish the frame"]
pub struct Reservation<'a> {
    ring: &'a ShmRing,
    payload_ptr: *mut u8,
    start_w: u64,
    frame_offset: u64,
    next_write_pos: u64,
    payload_len: u32,
    user_flags: u32,
    skip_bytes: u32,
    has_skip: bool,
}

impl<'a> Reservation<'a> {
    /// Mutable zero-copy slice into the shared-memory ring payload slot.
    #[inline]
    pub fn payload_mut(&mut self) -> &mut [u8] {
        unsafe { slice::from_raw_parts_mut(self.payload_ptr, self.payload_len as usize) }
    }

    /// Immutable view of the reserved payload slot.
    #[inline]
    pub fn payload(&self) -> &[u8] {
        unsafe { slice::from_raw_parts(self.payload_ptr, self.payload_len as usize) }
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.payload_len as usize
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.payload_len == 0
    }

    #[inline]
    pub fn user_flags(&self) -> u32 {
        self.user_flags
    }

    /// Atomically publishes this frame to the consumer and wakes any waiter.
    #[inline]
    pub fn commit(self) {
        self.ring.commit(self);
    }
}

// SAFETY: `ShmRing: Sync`, `reserve_active` guarantees exclusive access to the
// reserved slice, and `payload_ptr` points into the mmap kept alive for `'a`.
unsafe impl Send for Reservation<'_> {}

impl Drop for Reservation<'_> {
    #[inline]
    fn drop(&mut self) {
        self.ring.reserve_active.store(false, Ordering::Release);
    }
}

/// Zero-copy consumer frame view into a [`ShmRing`].
///
/// Must be released via [`FrameView::consume`] (or [`ShmRing::consume`]).
/// Dropping without consuming leaves `read_pos` unchanged.
#[must_use = "FrameView must be consumed via .consume() to advance read_pos"]
pub struct FrameView<'a> {
    ring: &'a ShmRing,
    payload_ptr: *const u8,
    next_read_pos: u64,
    payload_len: u32,
    user_flags: u32,
}

// SAFETY: `ShmRing: Sync`, `peek_active` guarantees exclusive view ownership
// until consume/drop, and `payload_ptr` points into the mmap kept alive for `'a`.
unsafe impl Send for FrameView<'_> {}

impl<'a> FrameView<'a> {
    /// Immutable zero-copy slice of the received frame payload.
    #[inline]
    pub fn payload(&self) -> &[u8] {
        unsafe { slice::from_raw_parts(self.payload_ptr, self.payload_len as usize) }
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.payload_len as usize
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.payload_len == 0
    }

    #[inline]
    pub fn user_flags(&self) -> u32 {
        self.user_flags
    }

    /// Releases this frame, advances `read_pos`, and wakes any blocked producer.
    #[inline]
    pub fn consume(self) {
        self.ring.consume(self);
    }
}

impl Drop for FrameView<'_> {
    #[inline]
    fn drop(&mut self) {
        self.ring.peek_active.store(false, Ordering::Release);
    }
}

/// Zero-copy lock-free SPSC variable-length framed ring buffer over shared memory.
///
/// Cold/hot isolation invariant: `try_reserve`, `commit`, `try_peek`, and `consume`
/// never read or write Line 3 `[192..256)` of [`ShmRingHeader`].
pub struct ShmRing {
    region: Arc<ShmRegion>,
    hdr: *const ShmRingHeader,
    data: *mut u8,
    capacity: u64,
    mask: u64,
    shared_futex: bool,
    peer_liveness: bool,
    eventfd_wake: bool,
    #[cfg(unix)]
    wake_write_fd: AtomicI32,
    #[cfg(unix)]
    wake_read_fd: AtomicI32,
    #[cfg(windows)]
    win32_events: Mutex<
        Option<(
            Arc<futex::win32_ipc::Win32WakeEvent>,
            Arc<futex::win32_ipc::Win32WakeEvent>,
        )>,
    >,
    reserve_active: AtomicBool,
    peek_active: AtomicBool,
}

unsafe impl Send for ShmRing {}
unsafe impl Sync for ShmRing {}

impl ShmRing {
    /// Computes total shared-memory bytes required for a power-of-two `data_capacity`.
    #[inline]
    pub const fn required_bytes(data_capacity: u64) -> Option<u64> {
        required_bytes(data_capacity)
    }

    /// Creates a new anonymous [`ShmRegion`] and initializes a fresh [`ShmRing`] inside it.
    pub fn create_anonymous(cfg: IpcConfig) -> Result<Self> {
        let req = required_bytes(cfg.data_capacity).ok_or(IpcError::InvalidArg)?;
        let region = Arc::new(ShmRegion::create_anonymous(req as usize, "sluice_ipc")?);
        Self::init(region, cfg)
    }

    /// Initializes a fresh [`ShmRing`] inside an already-mapped [`ShmRegion`].
    pub fn init(region: Arc<ShmRegion>, cfg: IpcConfig) -> Result<Self> {
        let req = required_bytes(cfg.data_capacity).ok_or(IpcError::InvalidArg)?;
        let base = region.as_mut_ptr();
        if base.is_null() || ((base as usize) & 63) != 0 || (region.len() as u64) < req {
            return Err(IpcError::InvalidArg);
        }

        unsafe {
            ptr::write_bytes(base, 0, IPC_HEADER_BYTES as usize);
            let hdr = base.cast::<ShmRingHeader>();
            (*hdr).magic = IPC_MAGIC;
            (*hdr).version = IPC_VERSION;
            (*hdr).header_bytes = IPC_HEADER_BYTES;
            (*hdr).data_capacity = cfg.data_capacity;
            (*hdr).data_mask = cfg.data_capacity - 1;
            let mut flags = IPC_FLAG_INITIALIZED;
            if cfg.enable_shared_futex {
                flags |= IPC_FLAG_SHARED_FUTEX;
            }
            if cfg.enable_peer_liveness {
                flags |= IPC_FLAG_PEER_LIVENESS;
            }
            if cfg.enable_eventfd_wake {
                flags |= IPC_FLAG_EVENTFD_WAKE;
            }
            if cfg.enable_uring_futex {
                flags |= IPC_FLAG_URING_FUTEX;
            }
            (*hdr).flags = flags;
            (*hdr).reserved0 = 0;

            (*hdr).write_pos.store(0, Ordering::Relaxed);
            (*hdr).producer_closed.store(0, Ordering::Relaxed);
            (*hdr).producer_wake_seq.store(0, Ordering::Relaxed);
            (*hdr).frames_committed.store(0, Ordering::Relaxed);
            (*hdr).bytes_committed.store(0, Ordering::Relaxed);

            (*hdr).read_pos.store(0, Ordering::Relaxed);
            (*hdr).consumer_closed.store(0, Ordering::Relaxed);
            (*hdr).consumer_wake_seq.store(0, Ordering::Relaxed);
            (*hdr).frames_consumed.store(0, Ordering::Relaxed);
            (*hdr).bytes_consumed.store(0, Ordering::Relaxed);

            (*hdr).producer_pid.store(0, Ordering::Relaxed);
            (*hdr).consumer_pid.store(0, Ordering::Relaxed);
            (*hdr).producer_heartbeat_ns.store(0, Ordering::Relaxed);
            (*hdr).consumer_heartbeat_ns.store(0, Ordering::Relaxed);
            (*hdr).reset_gen.store(0, Ordering::Relaxed);
            (*hdr).liveness_flags.store(0, Ordering::Relaxed);

            // Publish initialized header with Release store on epoch.
            (*hdr).epoch.store(1, Ordering::Release);
        }

        let shared_futex = cfg.enable_shared_futex || cfg.enable_uring_futex;
        #[cfg(windows)]
        let win32_events = if shared_futex {
            if let Some(trimmed) = region.win32_shm_base_name() {
                let prod = futex::win32_ipc::Win32WakeEvent::open_named(trimmed, ".prod")
                    .map_err(IpcError::Io)?;
                let cons = futex::win32_ipc::Win32WakeEvent::open_named(trimmed, ".cons")
                    .map_err(IpcError::Io)?;
                Mutex::new(Some((Arc::new(prod), Arc::new(cons))))
            } else {
                Mutex::new(None)
            }
        } else {
            Mutex::new(None)
        };

        let data = unsafe { base.add(IPC_HEADER_BYTES as usize) };
        Ok(Self {
            region,
            hdr: base.cast::<ShmRingHeader>(),
            data,
            capacity: cfg.data_capacity,
            mask: cfg.data_capacity - 1,
            shared_futex,
            peer_liveness: cfg.enable_peer_liveness,
            eventfd_wake: cfg.enable_eventfd_wake,
            #[cfg(unix)]
            wake_write_fd: AtomicI32::new(-1),
            #[cfg(unix)]
            wake_read_fd: AtomicI32::new(-1),
            #[cfg(windows)]
            win32_events,
            reserve_active: AtomicBool::new(false),
            peek_active: AtomicBool::new(false),
        })
    }

    /// Attaches to an already-initialized [`ShmRing`] in shared memory.
    /// Validates magic, version, header size, initialized flag, capacity, mask, and region size.
    pub fn attach(region: Arc<ShmRegion>) -> Result<Self> {
        let base = region.as_mut_ptr();
        if base.is_null()
            || ((base as usize) & 63) != 0
            || region.len() < (IPC_HEADER_BYTES as usize) + (IPC_MIN_CAPACITY as usize)
        {
            return Err(IpcError::InvalidArg);
        }

        let hdr = base.cast::<ShmRingHeader>();
        // Synchronize with init()'s release store on epoch.
        let ep = unsafe { (*hdr).epoch.load(Ordering::Acquire) };
        if ep == 0 {
            return Err(IpcError::InvalidArg);
        }

        let (magic, version, header_bytes, data_capacity, data_mask, flags) = unsafe {
            (
                ptr::read(&(*hdr).magic),
                ptr::read(&(*hdr).version),
                ptr::read(&(*hdr).header_bytes),
                ptr::read(&(*hdr).data_capacity),
                ptr::read(&(*hdr).data_mask),
                ptr::read(&(*hdr).flags),
            )
        };

        if magic != IPC_MAGIC
            || version != IPC_VERSION
            || header_bytes != IPC_HEADER_BYTES
            || (flags & IPC_FLAG_INITIALIZED) == 0
            || !is_power_of_two_u64(data_capacity)
            || !(IPC_MIN_CAPACITY..=IPC_MAX_CAPACITY).contains(&data_capacity)
            || data_mask != data_capacity - 1
        {
            return Err(IpcError::Internal);
        }
        if (region.len() as u64) < (IPC_HEADER_BYTES as u64) + data_capacity {
            return Err(IpcError::InvalidArg);
        }

        let shared_futex = (flags & (IPC_FLAG_SHARED_FUTEX | IPC_FLAG_URING_FUTEX)) != 0;
        #[cfg(windows)]
        let win32_events = if shared_futex {
            if let Some(trimmed) = region.win32_shm_base_name() {
                let prod = futex::win32_ipc::Win32WakeEvent::open_named(trimmed, ".prod")
                    .map_err(IpcError::Io)?;
                let cons = futex::win32_ipc::Win32WakeEvent::open_named(trimmed, ".cons")
                    .map_err(IpcError::Io)?;
                Mutex::new(Some((Arc::new(prod), Arc::new(cons))))
            } else {
                Mutex::new(None)
            }
        } else {
            Mutex::new(None)
        };

        let data = unsafe { base.add(IPC_HEADER_BYTES as usize) };
        Ok(Self {
            region,
            hdr,
            data,
            capacity: data_capacity,
            mask: data_mask,
            shared_futex,
            peer_liveness: (flags & IPC_FLAG_PEER_LIVENESS) != 0,
            eventfd_wake: (flags & IPC_FLAG_EVENTFD_WAKE) != 0,
            #[cfg(unix)]
            wake_write_fd: AtomicI32::new(-1),
            #[cfg(unix)]
            wake_read_fd: AtomicI32::new(-1),
            #[cfg(windows)]
            win32_events,
            reserve_active: AtomicBool::new(false),
            peek_active: AtomicBool::new(false),
        })
    }

    #[inline]
    pub fn region(&self) -> &Arc<ShmRegion> {
        &self.region
    }

    #[inline]
    pub fn capacity(&self) -> u64 {
        self.capacity
    }

    #[inline]
    pub fn max_payload_bytes(&self) -> u64 {
        if self.capacity >= IPC_MIN_CAPACITY {
            (self.capacity / 2) - (FRAME_HEADER_BYTES as u64)
        } else {
            0
        }
    }

    #[inline]
    pub fn shared_futex_enabled(&self) -> bool {
        self.shared_futex
    }

    #[inline]
    pub fn peer_liveness_enabled(&self) -> bool {
        self.peer_liveness
    }

    #[inline]
    pub fn eventfd_wake_enabled(&self) -> bool {
        self.eventfd_wake
    }

    /// Configures optional non-owning external wake fds (`eventfd` or pipe).
    /// Pass `None` to clear a wake fd.
    #[cfg(unix)]
    #[inline]
    pub fn set_wake_fds(&self, wake_write_fd: Option<RawFd>, wake_read_fd: Option<RawFd>) {
        self.wake_write_fd
            .store(wake_write_fd.unwrap_or(-1), Ordering::Release);
        self.wake_read_fd
            .store(wake_read_fd.unwrap_or(-1), Ordering::Release);
    }

    /// Returns the currently configured `(wake_write_fd, wake_read_fd)` pair.
    #[cfg(unix)]
    #[inline]
    pub fn wake_fds(&self) -> (Option<RawFd>, Option<RawFd>) {
        let w = self.wake_write_fd.load(Ordering::Acquire);
        let r = self.wake_read_fd.load(Ordering::Acquire);
        (if w >= 0 { Some(w) } else { None }, if r >= 0 { Some(r) } else { None })
    }

    /// Explicitly opens and attaches the paired Win32 named auto-reset wake events
    /// (`Local\<trimmed>.prod` and `Local\<trimmed>.cons`) for `shm_name`.
    ///
    /// Rings created or attached over [`ShmRegion::open_named`] automatically
    /// attach these events when `shared_futex` is enabled.
    #[cfg(windows)]
    pub fn attach_win32_wake_events_for_shm(&self, shm_name: &str) -> Result<()> {
        let trimmed = futex::win32_ipc::normalize_win_ipc_base(shm_name)
            .ok_or(IpcError::InvalidArg)?;
        let prod = futex::win32_ipc::Win32WakeEvent::open_named(trimmed, ".prod")
            .map_err(IpcError::Io)?;
        let cons = futex::win32_ipc::Win32WakeEvent::open_named(trimmed, ".cons")
            .map_err(IpcError::Io)?;
        let mut guard = self.win32_events.lock().unwrap_or_else(|e| e.into_inner());
        *guard = Some((Arc::new(prod), Arc::new(cons)));
        Ok(())
    }

    #[inline]
    fn header(&self) -> &ShmRingHeader {
        unsafe { &*self.hdr }
    }

    #[inline]
    fn notify_producer_wake(&self) {
        if !self.shared_futex {
            return;
        }
        let hdr = self.header();
        #[cfg(unix)]
        {
            futex::notify_if_waiting(&hdr.producer_wake_seq);
        }
        #[cfg(windows)]
        {
            core::sync::atomic::fence(Ordering::SeqCst);
            if (hdr.producer_wake_seq.load(Ordering::Relaxed) & 1) == 0 {
                return;
            }
            let ev = {
                let guard = self.win32_events.lock().unwrap_or_else(|e| e.into_inner());
                guard.as_ref().map(|(prod, _)| Arc::clone(prod))
            };
            futex::win32_ipc::notify_if_waiting_win32(&hdr.producer_wake_seq, ev.as_deref());
        }
    }

    #[inline]
    fn notify_consumer_wake(&self) {
        if !self.shared_futex {
            return;
        }
        let hdr = self.header();
        #[cfg(unix)]
        {
            futex::notify_if_waiting(&hdr.consumer_wake_seq);
        }
        #[cfg(windows)]
        {
            core::sync::atomic::fence(Ordering::SeqCst);
            if (hdr.consumer_wake_seq.load(Ordering::Relaxed) & 1) == 0 {
                return;
            }
            let ev = {
                let guard = self.win32_events.lock().unwrap_or_else(|e| e.into_inner());
                guard.as_ref().map(|(_, cons)| Arc::clone(cons))
            };
            futex::win32_ipc::notify_if_waiting_win32(&hdr.consumer_wake_seq, ev.as_deref());
        }
    }

    #[inline]
    fn signal_external_wake(&self) {
        #[cfg(unix)]
        {
            let fd = self.wake_write_fd.load(Ordering::Acquire);
            if fd >= 0 {
                posix_shm::signal_wake_fd(fd);
            }
        }
    }

    /// Producer: reserve a contiguous zero-copy payload slice of `len` bytes.
    ///
    /// Returns `Err(IpcError::Busy)` if another [`Reservation`] is already active
    /// on this handle (prevents `&mut [u8]` aliasing in safe Rust).
    pub fn try_reserve(&self, len: u32, user_flags: u32) -> Result<Reservation<'_>> {
        if self
            .reserve_active
            .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
            .is_err()
        {
            return Err(IpcError::Busy);
        }
        struct ReserveGuard<'a>(&'a AtomicBool);
        impl Drop for ReserveGuard<'_> {
            #[inline]
            fn drop(&mut self) {
                self.0.store(false, Ordering::Release);
            }
        }
        let guard = ReserveGuard(&self.reserve_active);

        let hdr = self.header();
        if hdr.consumer_closed.load(Ordering::Acquire) != 0 {
            return Err(IpcError::EngineClosing);
        }
        let total = aligned_frame_total(len);
        if (user_flags & FRAME_FLAG_SKIP_WRAP) != 0 || total > (self.capacity / 2) {
            return Err(IpcError::InvalidArg);
        }

        let w = hdr.write_pos.load(Ordering::Relaxed);
        let r = hdr.read_pos.load(Ordering::Acquire);
        if w < r
            || (w - r) > self.capacity
            || (w & 7) != 0
            || (r & 7) != 0
            || w > (u64::MAX - self.capacity)
        {
            return Err(IpcError::Internal);
        }

        let offset = w & self.mask;
        let tail = self.capacity - offset;
        let free_bytes = self.capacity - (w - r);

        if total <= tail {
            if free_bytes < total {
                return Err(IpcError::Busy);
            }
            let payload_ptr = unsafe {
                self.data
                    .add((offset + FRAME_HEADER_BYTES as u64) as usize)
            };
            core::mem::forget(guard);
            Ok(Reservation {
                ring: self,
                payload_ptr,
                start_w: w,
                frame_offset: offset,
                next_write_pos: w + total,
                payload_len: len,
                user_flags,
                skip_bytes: 0,
                has_skip: false,
            })
        } else {
            let skip_bytes = tail;
            if free_bytes < skip_bytes + total {
                return Err(IpcError::Busy);
            }
            let payload_ptr = unsafe { self.data.add(FRAME_HEADER_BYTES as usize) };
            core::mem::forget(guard);
            Ok(Reservation {
                ring: self,
                payload_ptr,
                start_w: w,
                frame_offset: 0,
                next_write_pos: w + skip_bytes + total,
                payload_len: len,
                user_flags,
                skip_bytes: skip_bytes as u32,
                has_skip: true,
            })
        }
    }

    /// Producer: atomically publish a previously reserved frame (and optional skip marker).
    ///
    /// # Panics
    /// Panics if `res` was reserved from a different [`ShmRing`] instance.
    pub fn commit(&self, res: Reservation<'_>) {
        assert!(
            core::ptr::eq(self.hdr, res.ring.hdr),
            "Reservation does not belong to this ShmRing"
        );
        let hdr = self.header();
        unsafe {
            if res.has_skip {
                let skip_hdr = FrameHeader {
                    payload_len: res.skip_bytes - FRAME_HEADER_BYTES,
                    frame_flags: FRAME_FLAG_SKIP_WRAP,
                };
                let dst = self.data.add((res.start_w & self.mask) as usize);
                ptr::copy_nonoverlapping(
                    (&skip_hdr as *const FrameHeader).cast::<u8>(),
                    dst,
                    core::mem::size_of::<FrameHeader>(),
                );
            }
            let fh = FrameHeader {
                payload_len: res.payload_len,
                frame_flags: res.user_flags,
            };
            let dst = self.data.add(res.frame_offset as usize);
            ptr::copy_nonoverlapping(
                (&fh as *const FrameHeader).cast::<u8>(),
                dst,
                core::mem::size_of::<FrameHeader>(),
            );
        }

        hdr.frames_committed.store(
            hdr.frames_committed.load(Ordering::Relaxed).wrapping_add(1),
            Ordering::Relaxed,
        );
        hdr.bytes_committed.store(
            hdr.bytes_committed
                .load(Ordering::Relaxed)
                .wrapping_add(res.payload_len as u64),
            Ordering::Relaxed,
        );
        hdr.write_pos.store(res.next_write_pos, Ordering::Release);
        drop(res);

        self.notify_producer_wake();
        self.signal_external_wake();
    }

    /// Consumer: peek the next contiguous frame without copying.
    /// Automatically skips at most one valid `FRAME_FLAG_SKIP_WRAP` marker.
    ///
    /// Returns `Err(IpcError::Busy)` if another [`FrameView`] is already active
    /// on this handle or if the ring is empty.
    pub fn try_peek(&self) -> Result<FrameView<'_>> {
        if self
            .peek_active
            .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
            .is_err()
        {
            return Err(IpcError::Busy);
        }
        struct PeekGuard<'a>(&'a AtomicBool);
        impl Drop for PeekGuard<'_> {
            #[inline]
            fn drop(&mut self) {
                self.0.store(false, Ordering::Release);
            }
        }
        let guard = PeekGuard(&self.peek_active);

        let hdr = self.header();
        let mut r = hdr.read_pos.load(Ordering::Relaxed);
        let mut w = hdr.write_pos.load(Ordering::Acquire);
        if w < r || (w - r) > self.capacity || (w & 7) != 0 || (r & 7) != 0 {
            return Err(IpcError::Internal);
        }

        for attempt in 0..2u32 {
            if r == w {
                if attempt > 0 {
                    // Skip marker committed without a trailing frame (protocol violation).
                    return Err(IpcError::Internal);
                }
                if hdr.producer_closed.load(Ordering::Acquire) != 0 {
                    // Re-load write_pos after observing producer_closed (synchronized-with
                    // close_producer()'s release, which happens-after the final commit()).
                    w = hdr.write_pos.load(Ordering::Acquire);
                    if w < r || (w - r) > self.capacity || (w & 7) != 0 {
                        return Err(IpcError::Internal);
                    }
                    if r == w {
                        return Err(IpcError::EngineClosing);
                    }
                } else {
                    return Err(IpcError::Busy);
                }
            }

            let avail = w - r;
            if avail < FRAME_HEADER_BYTES as u64 {
                return Err(IpcError::Internal);
            }

            let offset = r & self.mask;
            let tail = self.capacity - offset;
            let mut fh = FrameHeader::default();
            unsafe {
                let src = self.data.add(offset as usize);
                ptr::copy_nonoverlapping(
                    src,
                    (&mut fh as *mut FrameHeader).cast::<u8>(),
                    core::mem::size_of::<FrameHeader>(),
                );
            }

            if (fh.frame_flags & FRAME_FLAG_SKIP_WRAP) != 0 {
                if attempt > 0 {
                    // Two consecutive skip markers are illegal.
                    return Err(IpcError::Internal);
                }
                let skip_total = (FRAME_HEADER_BYTES as u64) + (fh.payload_len as u64);
                if skip_total != tail || skip_total > avail {
                    return Err(IpcError::Internal);
                }
                r += skip_total;
                continue;
            }

            let total = aligned_frame_total(fh.payload_len);
            if total > tail || total > avail {
                return Err(IpcError::Internal);
            }

            let payload_ptr = unsafe {
                self.data
                    .add((offset + FRAME_HEADER_BYTES as u64) as usize)
            };
            core::mem::forget(guard);
            return Ok(FrameView {
                ring: self,
                payload_ptr,
                next_read_pos: r + total,
                payload_len: fh.payload_len,
                user_flags: fh.frame_flags,
            });
        }
        Err(IpcError::Internal)
    }

    /// Consumer: release a peeked frame and advance `read_pos` atomically.
    ///
    /// # Panics
    /// Panics if `fv` was peeked from a different [`ShmRing`] instance.
    pub fn consume(&self, fv: FrameView<'_>) {
        assert!(
            core::ptr::eq(self.hdr, fv.ring.hdr),
            "FrameView does not belong to this ShmRing"
        );
        let hdr = self.header();
        hdr.frames_consumed.store(
            hdr.frames_consumed.load(Ordering::Relaxed).wrapping_add(1),
            Ordering::Relaxed,
        );
        hdr.bytes_consumed.store(
            hdr.bytes_consumed
                .load(Ordering::Relaxed)
                .wrapping_add(fv.payload_len as u64),
            Ordering::Relaxed,
        );
        hdr.read_pos.store(fv.next_read_pos, Ordering::Release);
        drop(fv);

        self.notify_consumer_wake();
        self.signal_external_wake();
    }

    /// Producer: signal EOF to consumer and wake any blocked waiter.
    pub fn close_producer(&self) {
        let hdr = self.header();
        hdr.producer_closed.store(1, Ordering::Release);
        self.notify_producer_wake();
        self.signal_external_wake();
    }

    /// Consumer: signal disconnect to producer and wake any blocked waiter.
    pub fn close_consumer(&self) {
        let hdr = self.header();
        hdr.consumer_closed.store(1, Ordering::Release);
        self.notify_consumer_wake();
        self.signal_external_wake();
    }

    #[inline]
    pub(crate) fn is_readable_or_closed(&self) -> bool {
        let hdr = self.header();
        let r = hdr.read_pos.load(Ordering::Relaxed);
        let w = hdr.write_pos.load(Ordering::Acquire);
        (w != r) || (hdr.producer_closed.load(Ordering::Acquire) != 0)
    }

    #[inline]
    pub(crate) fn is_writable_or_closed(&self, min_free_bytes: u64) -> bool {
        let hdr = self.header();
        if hdr.consumer_closed.load(Ordering::Acquire) != 0 {
            return true;
        }
        let w = hdr.write_pos.load(Ordering::Relaxed);
        let r = hdr.read_pos.load(Ordering::Acquire);
        if w < r
            || (w - r) > self.capacity
            || (w & 7) != 0
            || (r & 7) != 0
            || w > (u64::MAX - self.capacity)
        {
            return true; // Let try_reserve surface IpcError::Internal immediately.
        }
        let free_bytes = self.capacity - (w - r);
        let tail = self.capacity - (w & self.mask);
        let needed = if min_free_bytes <= tail {
            min_free_bytes
        } else {
            tail + min_free_bytes
        };
        free_bytes >= needed
    }

    /// Consumer: block until ring is readable, producer closes, or `timeout` elapses.
    pub fn wait_readable(&self, timeout: Duration) -> Result<()> {
        if self.is_readable_or_closed() {
            return Ok(());
        }
        let timeout_ns = timeout.as_nanos().min(u64::MAX as u128) as u64;
        if timeout_ns == 0 {
            return Err(IpcError::Timeout);
        }

        let start_ns = futex::monotonic_now_ns();
        let deadline_ns = start_ns.saturating_add(timeout_ns);

        // Short spin phase matching C++ ShmRing: 64 CPU relax spins + 4 yields.
        for _ in 0..64 {
            if self.is_readable_or_closed() {
                return Ok(());
            }
            core::hint::spin_loop();
        }
        for _ in 0..4 {
            if self.is_readable_or_closed() {
                return Ok(());
            }
            std::thread::yield_now();
        }

        let hdr = self.header();
        #[cfg(windows)]
        let win32_prod_ev = if self.shared_futex {
            let guard = self.win32_events.lock().unwrap_or_else(|e| e.into_inner());
            guard.as_ref().map(|(prod, _)| Arc::clone(prod))
        } else {
            None
        };
        loop {
            let now = futex::monotonic_now_ns();
            if now >= deadline_ns {
                return if self.is_readable_or_closed() {
                    Ok(())
                } else {
                    Err(IpcError::Timeout)
                };
            }
            let rem = deadline_ns - now;

            if self.shared_futex {
                #[cfg(unix)]
                {
                    let armed_seq = futex::arm_waiter_bit(&hdr.producer_wake_seq);
                    if self.is_readable_or_closed() {
                        return Ok(());
                    }
                    if futex::futex_wait_shared(&hdr.producer_wake_seq, armed_seq, rem) {
                        if self.is_readable_or_closed() {
                            return Ok(());
                        }
                        continue;
                    }
                }
                #[cfg(windows)]
                if let Some(ref ev) = win32_prod_ev {
                    let _ = futex::arm_waiter_bit(&hdr.producer_wake_seq);
                    if self.is_readable_or_closed() {
                        return Ok(());
                    }
                    ev.wait_ns(rem);
                    if self.is_readable_or_closed() {
                        return Ok(());
                    }
                    continue;
                }
            }

            if self.is_readable_or_closed() {
                return Ok(());
            }
            futex::sleep_short_ns(rem.min(50_000));
        }
    }

    /// Producer: block until ring has at least `min_free_bytes` available,
    /// consumer closes, or `timeout` elapses.
    pub fn wait_writable(&self, min_free_bytes: u64, timeout: Duration) -> Result<()> {
        if min_free_bytes > (self.capacity / 2) {
            return Err(IpcError::InvalidArg);
        }
        if self.is_writable_or_closed(min_free_bytes) {
            return Ok(());
        }
        let timeout_ns = timeout.as_nanos().min(u64::MAX as u128) as u64;
        if timeout_ns == 0 {
            return Err(IpcError::Timeout);
        }

        let start_ns = futex::monotonic_now_ns();
        let deadline_ns = start_ns.saturating_add(timeout_ns);

        for _ in 0..64 {
            if self.is_writable_or_closed(min_free_bytes) {
                return Ok(());
            }
            core::hint::spin_loop();
        }
        for _ in 0..4 {
            if self.is_writable_or_closed(min_free_bytes) {
                return Ok(());
            }
            std::thread::yield_now();
        }

        let hdr = self.header();
        #[cfg(windows)]
        let win32_cons_ev = if self.shared_futex {
            let guard = self.win32_events.lock().unwrap_or_else(|e| e.into_inner());
            guard.as_ref().map(|(_, cons)| Arc::clone(cons))
        } else {
            None
        };
        loop {
            let now = futex::monotonic_now_ns();
            if now >= deadline_ns {
                return if self.is_writable_or_closed(min_free_bytes) {
                    Ok(())
                } else {
                    Err(IpcError::Timeout)
                };
            }
            let rem = deadline_ns - now;

            if self.shared_futex {
                #[cfg(unix)]
                {
                    let armed_seq = futex::arm_waiter_bit(&hdr.consumer_wake_seq);
                    if self.is_writable_or_closed(min_free_bytes) {
                        return Ok(());
                    }
                    if futex::futex_wait_shared(&hdr.consumer_wake_seq, armed_seq, rem) {
                        if self.is_writable_or_closed(min_free_bytes) {
                            return Ok(());
                        }
                        continue;
                    }
                }
                #[cfg(windows)]
                if let Some(ref ev) = win32_cons_ev {
                    let _ = futex::arm_waiter_bit(&hdr.consumer_wake_seq);
                    if self.is_writable_or_closed(min_free_bytes) {
                        return Ok(());
                    }
                    ev.wait_ns(rem);
                    if self.is_writable_or_closed(min_free_bytes) {
                        return Ok(());
                    }
                    continue;
                }
            }

            if self.is_writable_or_closed(min_free_bytes) {
                return Ok(());
            }
            futex::sleep_short_ns(rem.min(50_000));
        }
    }

    /* ----------------------------------------------------------------------
     * Cold Line 3 [192..256): Peer Liveness & Orphan-Ring Epoch Recovery
     * ---------------------------------------------------------------------- */

    /// Registers an OS PID on Line 3 for `role` and sets the corresponding registered bit.
    pub fn register_peer(&self, role: PeerRole, pid: u32) {
        let hdr = self.header();
        match role {
            PeerRole::Producer => {
                hdr.producer_pid.store(pid, Ordering::Release);
                hdr.liveness_flags
                    .fetch_or(LIVENESS_PRODUCER_REGISTERED, Ordering::Release);
            }
            PeerRole::Consumer => {
                hdr.consumer_pid.store(pid, Ordering::Release);
                hdr.liveness_flags
                    .fetch_or(LIVENESS_CONSUMER_REGISTERED, Ordering::Release);
            }
        }
    }

    /// Updates the on-demand monotonic heartbeat timestamp (ns) on Line 3 for `role`.
    pub fn touch_heartbeat(&self, role: PeerRole, now_ns: u64) {
        let hdr = self.header();
        match role {
            PeerRole::Producer => hdr.producer_heartbeat_ns.store(now_ns, Ordering::Release),
            PeerRole::Consumer => hdr.consumer_heartbeat_ns.store(now_ns, Ordering::Release),
        }
    }

    /// Marks `role` as dead in `liveness_flags` and closes its side of the ring so
    /// any blocked peer wakes immediately with [`IpcError::EngineClosing`].
    pub fn mark_peer_dead(&self, role: PeerRole) {
        let hdr = self.header();
        match role {
            PeerRole::Producer => {
                hdr.liveness_flags
                    .fetch_or(LIVENESS_PRODUCER_DEAD, Ordering::Release);
                self.close_producer();
            }
            PeerRole::Consumer => {
                hdr.liveness_flags
                    .fetch_or(LIVENESS_CONSUMER_DEAD, Ordering::Release);
                self.close_consumer();
            }
        }
    }

    /// Resets an orphaned/quiesced ring in place so the same [`ShmRegion`] can be reused.
    ///
    /// Caller must ensure no concurrent producer or consumer is accessing the ring.
    /// Zeroes ring indices, closed flags, wake seqs, counters, and Line 3 peer
    /// liveness fields (`producer_pid`, `consumer_pid`, heartbeats, `liveness_flags`),
    /// then increments `reset_gen` and publishes with `epoch.fetch_add(1, Release)`.
    pub fn reset_epoch(&self) {
        let hdr = self.header();
        hdr.write_pos.store(0, Ordering::Relaxed);
        hdr.read_pos.store(0, Ordering::Relaxed);
        hdr.producer_closed.store(0, Ordering::Relaxed);
        hdr.consumer_closed.store(0, Ordering::Relaxed);
        hdr.producer_wake_seq.store(0, Ordering::Relaxed);
        hdr.consumer_wake_seq.store(0, Ordering::Relaxed);
        hdr.frames_committed.store(0, Ordering::Relaxed);
        hdr.bytes_committed.store(0, Ordering::Relaxed);
        hdr.frames_consumed.store(0, Ordering::Relaxed);
        hdr.bytes_consumed.store(0, Ordering::Relaxed);
        hdr.producer_pid.store(0, Ordering::Relaxed);
        hdr.consumer_pid.store(0, Ordering::Relaxed);
        hdr.producer_heartbeat_ns.store(0, Ordering::Relaxed);
        hdr.consumer_heartbeat_ns.store(0, Ordering::Relaxed);
        hdr.liveness_flags.store(0, Ordering::Relaxed);
        hdr.reset_gen.fetch_add(1, Ordering::Relaxed);
        hdr.epoch.fetch_add(1, Ordering::Release);
    }

    /// Captures a point-in-time snapshot of ring counters and Line 3 liveness state.
    pub fn stats(&self) -> IpcStats {
        let hdr = self.header();
        let write_pos = hdr.write_pos.load(Ordering::Acquire);
        let read_pos = hdr.read_pos.load(Ordering::Acquire);
        let used_bytes = if write_pos >= read_pos && (write_pos - read_pos) <= self.capacity {
            write_pos - read_pos
        } else {
            0
        };
        IpcStats {
            data_capacity: self.capacity,
            write_pos,
            read_pos,
            used_bytes,
            frames_committed: hdr.frames_committed.load(Ordering::Relaxed),
            bytes_committed: hdr.bytes_committed.load(Ordering::Relaxed),
            frames_consumed: hdr.frames_consumed.load(Ordering::Relaxed),
            bytes_consumed: hdr.bytes_consumed.load(Ordering::Relaxed),
            epoch: hdr.epoch.load(Ordering::Acquire),
            reset_gen: hdr.reset_gen.load(Ordering::Acquire),
            producer_pid: hdr.producer_pid.load(Ordering::Acquire),
            consumer_pid: hdr.consumer_pid.load(Ordering::Acquire),
            producer_heartbeat_ns: hdr.producer_heartbeat_ns.load(Ordering::Acquire),
            consumer_heartbeat_ns: hdr.consumer_heartbeat_ns.load(Ordering::Acquire),
            liveness_flags: hdr.liveness_flags.load(Ordering::Acquire),
            producer_closed: hdr.producer_closed.load(Ordering::Acquire) != 0,
            consumer_closed: hdr.consumer_closed.load(Ordering::Acquire) != 0,
        }
    }
}

/* --------------------------------------------------------------------------
 * Optional Tokio AsyncShmRing Adapter (`feature = "tokio"`)
 * -------------------------------------------------------------------------- */
#[cfg(all(unix, feature = "tokio"))]
mod tokio_async {
    use super::*;
    use tokio::io::unix::AsyncFd;

    struct OwnedWakeFd {
        fd: RawFd,
        owns: bool,
    }

    impl AsRawFd for OwnedWakeFd {
        #[inline]
        fn as_raw_fd(&self) -> RawFd {
            self.fd
        }
    }

    impl Drop for OwnedWakeFd {
        fn drop(&mut self) {
            if self.owns && self.fd >= 0 {
                unsafe {
                    let _ = posix_shm::close(self.fd);
                }
                self.fd = -1;
            }
        }
    }

    /// Tokio asynchronous wrapper around [`ShmRing`].
    ///
    /// When constructed with an external non-blocking `eventfd`/pipe wake fd
    /// (`with_wake_fd`), awaits readiness directly on Tokio's reactor via
    /// `AsyncFd` with zero blocking threads. Without an external wake fd, falls
    /// back to cooperative short-interval polling so Tokio worker threads are
    /// never blocked by synchronous futex waits.
    pub struct AsyncShmRing {
        ring: ShmRing,
        async_wake_fd: Option<AsyncFd<OwnedWakeFd>>,
    }

    impl AsyncShmRing {
        /// Wraps `ring` without an external wake fd (cooperative async polling).
        pub fn new(ring: ShmRing) -> Self {
            Self {
                ring,
                async_wake_fd: None,
            }
        }

        /// Wraps `ring` and registers a non-blocking `wake_read_fd` (e.g. Linux
        /// `eventfd` or pipe read end) with Tokio's `AsyncFd` reactor.
        /// Also configures `wake_write_fd` on `ring` if provided.
        pub fn with_wake_fds(
            ring: ShmRing,
            wake_read_fd: RawFd,
            wake_write_fd: Option<RawFd>,
            take_read_fd_ownership: bool,
        ) -> Result<Self> {
            if wake_read_fd < 0 {
                return Err(IpcError::InvalidArg);
            }
            ring.set_wake_fds(wake_write_fd, Some(wake_read_fd));
            let wrapper = OwnedWakeFd {
                fd: wake_read_fd,
                owns: take_read_fd_ownership,
            };
            #[allow(deprecated)]
            let async_fd = AsyncFd::new(wrapper).map_err(|e| {
                IpcError::Io(e.raw_os_error().unwrap_or(0))
            })?;
            Ok(Self {
                ring,
                async_wake_fd: Some(async_fd),
            })
        }

        #[inline]
        pub fn inner(&self) -> &ShmRing {
            &self.ring
        }

        /// Consumes this async wrapper and returns the underlying [`ShmRing`].
        ///
        /// If this wrapper owns its wake fd (`take_read_fd_ownership = true`),
        /// any matching `wake_read_fd` / `wake_write_fd` on the returned ring is
        /// atomically detached (`-1`) before the fd is closed, preventing writes
        /// to a closed or OS-reused file descriptor.
        #[inline]
        pub fn into_inner(mut self) -> ShmRing {
            if let Some(afd) = self.async_wake_fd.take() {
                if afd.get_ref().owns {
                    let fd = afd.get_ref().fd;
                    let _ = self.ring.wake_read_fd.compare_exchange(
                        fd,
                        -1,
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    );
                    let _ = self.ring.wake_write_fd.compare_exchange(
                        fd,
                        -1,
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    );
                }
                drop(afd);
            }
            self.ring
        }

        /// Asynchronously waits until the ring has a frame available or the producer closes.
        pub async fn wait_readable(&self) -> Result<()> {
            if self.ring.is_readable_or_closed() {
                return Ok(());
            }
            if let Some(ref afd) = self.async_wake_fd {
                loop {
                    if self.ring.is_readable_or_closed() {
                        return Ok(());
                    }
                    let mut guard = afd.readable().await.map_err(|e| {
                        IpcError::Io(e.raw_os_error().unwrap_or(0))
                    })?;
                    // Clear readiness and drain fd BEFORE re-checking ring state (Dekker discipline).
                    guard.clear_ready();
                    posix_shm::drain_wake_fd(afd.get_ref().fd);
                    if self.ring.is_readable_or_closed() {
                        return Ok(());
                    }
                }
            } else {
                let mut backoff_us = 25u64;
                loop {
                    if self.ring.is_readable_or_closed() {
                        return Ok(());
                    }
                    tokio::time::sleep(Duration::from_micros(backoff_us)).await;
                    backoff_us = (backoff_us * 2).min(1_000);
                }
            }
        }

        /// Asynchronously waits until the ring has at least `min_free_bytes` available
        /// or the consumer closes.
        pub async fn wait_writable(&self, min_free_bytes: u64) -> Result<()> {
            if min_free_bytes > (self.ring.capacity() / 2) {
                return Err(IpcError::InvalidArg);
            }
            if self.ring.is_writable_or_closed(min_free_bytes) {
                return Ok(());
            }
            if let Some(ref afd) = self.async_wake_fd {
                loop {
                    if self.ring.is_writable_or_closed(min_free_bytes) {
                        return Ok(());
                    }
                    let mut guard = afd.readable().await.map_err(|e| {
                        IpcError::Io(e.raw_os_error().unwrap_or(0))
                    })?;
                    guard.clear_ready();
                    posix_shm::drain_wake_fd(afd.get_ref().fd);
                    if self.ring.is_writable_or_closed(min_free_bytes) {
                        return Ok(());
                    }
                }
            } else {
                let mut backoff_us = 25u64;
                loop {
                    if self.ring.is_writable_or_closed(min_free_bytes) {
                        return Ok(());
                    }
                    tokio::time::sleep(Duration::from_micros(backoff_us)).await;
                    backoff_us = (backoff_us * 2).min(1_000);
                }
            }
        }

        /// Zero-copy async producer reservation.
        pub async fn reserve(&self, len: u32, user_flags: u32) -> Result<Reservation<'_>> {
            let needed = aligned_frame_total(len);
            loop {
                match self.ring.try_reserve(len, user_flags) {
                    Ok(res) => return Ok(res),
                    Err(IpcError::Busy) => self.wait_writable(needed).await?,
                    Err(e) => return Err(e),
                }
            }
        }

        /// Zero-copy async consumer frame peek.
        pub async fn peek(&self) -> Result<FrameView<'_>> {
            loop {
                match self.ring.try_peek() {
                    Ok(fv) => return Ok(fv),
                    Err(IpcError::Busy) => self.wait_readable().await?,
                    Err(e) => return Err(e),
                }
            }
        }

        /// Convenience async frame send (copies `data` into the zero-copy reservation and commits).
        pub async fn send_frame(&self, data: &[u8], user_flags: u32) -> Result<()> {
            let len = u32::try_from(data.len()).map_err(|_| IpcError::InvalidArg)?;
            let mut res = self.reserve(len, user_flags).await?;
            res.payload_mut().copy_from_slice(data);
            res.commit();
            Ok(())
        }

        /// Convenience async frame receive (copies payload out and consumes the frame).
        pub async fn recv_frame(&self) -> Result<(Vec<u8>, u32)> {
            let fv = self.peek().await?;
            let flags = fv.user_flags();
            let data = fv.payload().to_vec();
            fv.consume();
            Ok((data, flags))
        }
    }
}

#[cfg(all(unix, feature = "tokio"))]
pub use tokio_async::AsyncShmRing;
