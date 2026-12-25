//! Cross-language 48-byte `ShmHandshake` over Unix domain sockets (`SCM_RIGHTS`).
//!
//! Wire-protocol invariants (Contract 3):
//! - Payload is an exact 48-byte [`ShmHandshakeMsg`] (`magic = "SLCHSHM1"`).
//! - Ancillary file descriptors are passed in canonical ascending order of the
//!   low 4 bits of `flags`: `[req_shm_fd?, resp_shm_fd?, req_wake_fd?, resp_wake_fd?]`.
//! - `send_handshake` attaches `SCM_RIGHTS` ONLY on the first `sendmsg`; any
//!   remaining payload bytes are written with plain `send`, never duplicating fds.
//! - `recv_handshake` uses `MSG_CMSG_CLOEXEC` on Linux (or `FD_CLOEXEC` on
//!   non-Linux Unix) and enforces fail-closed `MSG_CTRUNC` / overflow protection:
//!   on any truncation, overflow, or protocol error, ALL received fds are closed
//!   immediately and [`IpcError::OverBudget`] (or [`IpcError::Internal`]) is returned.

#[cfg(unix)]
use core::ffi::c_void;
#[cfg(unix)]
use core::mem::{align_of, size_of};
#[cfg(unix)]
use core::ptr;
#[cfg(unix)]
use std::os::unix::io::{FromRawFd, OwnedFd, RawFd};

#[cfg(unix)]
use crate::header::{
    ShmHandshakeMsg, HANDSHAKE_FLAG_LIVENESS, HANDSHAKE_FLAG_REQ_SHM, HANDSHAKE_FLAG_REQ_WAKE_FD,
    HANDSHAKE_FLAG_RESP_SHM, HANDSHAKE_FLAG_RESP_WAKE_FD, HANDSHAKE_MAGIC, HANDSHAKE_MSG_BYTES,
    HANDSHAKE_VERSION, MAX_HANDSHAKE_FDS,
};
#[cfg(unix)]
use crate::shm_ring::{IpcError, Result};

/// Outgoing handshake descriptor set (non-owning raw fds).
#[cfg(unix)]
#[derive(Clone, Copy, Debug, Default)]
pub struct HandshakeSendRequest {
    pub req_shm_fd: Option<RawFd>,
    pub req_region_bytes: u64,
    pub resp_shm_fd: Option<RawFd>,
    pub resp_region_bytes: u64,
    pub req_wake_fd: Option<RawFd>,
    pub resp_wake_fd: Option<RawFd>,
    pub enable_liveness: bool,
    pub sender_pid: u32,
}

#[cfg(unix)]
impl HandshakeSendRequest {
    /// Builds the 48-byte [`ShmHandshakeMsg`] and canonical fd list `[req_shm?, resp_shm?, req_wake?, resp_wake?]`.
    pub fn build(&self) -> Result<(ShmHandshakeMsg, [RawFd; MAX_HANDSHAKE_FDS], usize)> {
        let mut flags = 0u32;
        let mut fds = [-1i32; MAX_HANDSHAKE_FDS];
        let mut count = 0usize;

        if let Some(fd) = self.req_shm_fd {
            if fd < 0 || self.req_region_bytes == 0 {
                return Err(IpcError::InvalidArg);
            }
            flags |= HANDSHAKE_FLAG_REQ_SHM;
            fds[count] = fd;
            count += 1;
        } else if self.req_region_bytes != 0 {
            return Err(IpcError::InvalidArg);
        }

        if let Some(fd) = self.resp_shm_fd {
            if fd < 0 || self.resp_region_bytes == 0 {
                return Err(IpcError::InvalidArg);
            }
            flags |= HANDSHAKE_FLAG_RESP_SHM;
            fds[count] = fd;
            count += 1;
        } else if self.resp_region_bytes != 0 {
            return Err(IpcError::InvalidArg);
        }

        if let Some(fd) = self.req_wake_fd {
            if fd < 0 {
                return Err(IpcError::InvalidArg);
            }
            flags |= HANDSHAKE_FLAG_REQ_WAKE_FD;
            fds[count] = fd;
            count += 1;
        }

        if let Some(fd) = self.resp_wake_fd {
            if fd < 0 {
                return Err(IpcError::InvalidArg);
            }
            flags |= HANDSHAKE_FLAG_RESP_WAKE_FD;
            fds[count] = fd;
            count += 1;
        }

        if count == 0 {
            return Err(IpcError::InvalidArg);
        }

        if self.enable_liveness {
            flags |= HANDSHAKE_FLAG_LIVENESS;
        }

        let pid = if self.sender_pid != 0 {
            self.sender_pid
        } else {
            std::process::id()
        };

        let msg = ShmHandshakeMsg {
            magic: HANDSHAKE_MAGIC,
            version: HANDSHAKE_VERSION,
            msg_bytes: HANDSHAKE_MSG_BYTES,
            flags,
            fd_count: count as u32,
            req_region_bytes: self.req_region_bytes,
            resp_region_bytes: self.resp_region_bytes,
            sender_pid: pid,
            reserved: 0,
        };
        Ok((msg, fds, count))
    }
}

/// Received handshake message with RAII-owned file descriptors (`FD_CLOEXEC` set).
#[cfg(unix)]
#[derive(Debug)]
pub struct HandshakePayload {
    pub msg: ShmHandshakeMsg,
    pub req_shm_fd: Option<OwnedFd>,
    pub resp_shm_fd: Option<OwnedFd>,
    pub req_wake_fd: Option<OwnedFd>,
    pub resp_wake_fd: Option<OwnedFd>,
}

#[cfg(unix)]
mod unix_cmsg {
    use super::*;

    #[repr(C)]
    pub(super) struct IoVec {
        pub iov_base: *mut c_void,
        pub iov_len: usize,
    }

    #[cfg(target_os = "linux")]
    #[repr(C)]
    pub(super) struct MsgHdr {
        pub msg_name: *mut c_void,
        pub msg_namelen: u32,
        #[cfg(target_pointer_width = "64")]
        pub _pad0: u32,
        pub msg_iov: *mut IoVec,
        pub msg_iovlen: usize,
        pub msg_control: *mut c_void,
        pub msg_controllen: usize,
        pub msg_flags: i32,
        #[cfg(target_pointer_width = "64")]
        pub _pad1: i32,
    }

    #[cfg(not(target_os = "linux"))]
    #[repr(C)]
    pub(super) struct MsgHdr {
        pub msg_name: *mut c_void,
        pub msg_namelen: u32,
        #[cfg(target_pointer_width = "64")]
        pub _pad0: u32,
        pub msg_iov: *mut IoVec,
        pub msg_iovlen: i32,
        #[cfg(target_pointer_width = "64")]
        pub _pad1: i32,
        pub msg_control: *mut c_void,
        pub msg_controllen: u32,
        pub msg_flags: i32,
    }

    #[cfg(target_os = "linux")]
    #[repr(C)]
    pub(super) struct CmsgHdr {
        pub cmsg_len: usize,
        pub cmsg_level: i32,
        pub cmsg_type: i32,
    }

    #[cfg(not(target_os = "linux"))]
    #[repr(C)]
    pub(super) struct CmsgHdr {
        pub cmsg_len: u32,
        pub cmsg_level: i32,
        pub cmsg_type: i32,
    }

    #[cfg(target_os = "linux")]
    pub(super) const SOL_SOCKET: i32 = 1;
    #[cfg(not(target_os = "linux"))]
    pub(super) const SOL_SOCKET: i32 = 0xffff;

    pub(super) const SCM_RIGHTS: i32 = 1;

    #[cfg(target_os = "linux")]
    pub(super) const MSG_NOSIGNAL: i32 = 0x4000;
    #[cfg(not(target_os = "linux"))]
    pub(super) const MSG_NOSIGNAL: i32 = 0;

    #[cfg(target_os = "linux")]
    pub(super) const MSG_CMSG_CLOEXEC: i32 = 0x4000_0000;
    #[cfg(not(target_os = "linux"))]
    pub(super) const MSG_CMSG_CLOEXEC: i32 = 0;

    #[cfg(target_os = "linux")]
    pub(super) const MSG_CTRUNC: i32 = 0x8;
    #[cfg(not(target_os = "linux"))]
    pub(super) const MSG_CTRUNC: i32 = 0x20;

    pub(super) const EINTR: i32 = 4;
    #[cfg(not(target_os = "linux"))]
    pub(super) const F_SETFD: i32 = 2;
    #[cfg(not(target_os = "linux"))]
    pub(super) const FD_CLOEXEC: i32 = 1;

    #[inline]
    pub(super) const fn cmsg_align(len: usize) -> usize {
        #[cfg(target_os = "linux")]
        const ALIGN: usize = size_of::<usize>();
        #[cfg(not(target_os = "linux"))]
        const ALIGN: usize = 4;
        (len + ALIGN - 1) & !(ALIGN - 1)
    }

    #[inline]
    pub(super) const fn cmsg_space(data_len: usize) -> usize {
        cmsg_align(size_of::<CmsgHdr>()) + cmsg_align(data_len)
    }

    #[inline]
    pub(super) const fn cmsg_len(data_len: usize) -> usize {
        cmsg_align(size_of::<CmsgHdr>()) + data_len
    }

    /// Stack-allocated aligned control buffer large enough for up to 8 fds (0 heap allocs).
    pub(super) const MAX_RECV_CMSG_FDS: usize = 8;
    pub(super) const CMSG_BUF_BYTES: usize = cmsg_space(MAX_RECV_CMSG_FDS * size_of::<RawFd>());

    #[repr(C, align(8))]
    pub(super) struct AlignedCmsgBuf {
        pub data: [u8; CMSG_BUF_BYTES],
    }

    #[cfg(target_os = "linux")]
    #[repr(C)]
    struct UCred {
        pid: i32,
        uid: u32,
        gid: u32,
    }

    #[cfg(target_os = "linux")]
    const SO_PEERCRED: i32 = 17;

    #[cfg(any(target_os = "macos", target_os = "ios"))]
    const SOL_LOCAL: i32 = 0;
    #[cfg(any(target_os = "macos", target_os = "ios"))]
    const LOCAL_PEERPID: i32 = 0x002;

    extern "C" {
        pub(super) fn sendmsg(sockfd: i32, msg: *const MsgHdr, flags: i32) -> isize;
        pub(super) fn recvmsg(sockfd: i32, msg: *mut MsgHdr, flags: i32) -> isize;
        pub(super) fn send(sockfd: i32, buf: *const c_void, len: usize, flags: i32) -> isize;
        pub(super) fn recv(sockfd: i32, buf: *mut c_void, len: usize, flags: i32) -> isize;
        pub(super) fn getsockopt(
            sockfd: i32,
            level: i32,
            optname: i32,
            optval: *mut c_void,
            optlen: *mut u32,
        ) -> i32;
        pub(super) fn close(fd: i32) -> i32;
        #[cfg(not(target_os = "linux"))]
        pub(super) fn fcntl(fd: i32, cmd: i32, ...) -> i32;
    }

    /// Queries the kernel-authenticated peer PID on a connected Unix domain socket
    /// (`SO_PEERCRED` on Linux, `LOCAL_PEERPID` on Darwin). Returns `None` if unavailable.
    pub(super) fn peer_pid(sock_fd: RawFd) -> Option<u32> {
        #[cfg(target_os = "linux")]
        {
            let mut cred = UCred {
                pid: 0,
                uid: 0,
                gid: 0,
            };
            let mut len = size_of::<UCred>() as u32;
            let rc = unsafe {
                getsockopt(
                    sock_fd,
                    SOL_SOCKET,
                    SO_PEERCRED,
                    (&mut cred as *mut UCred).cast::<c_void>(),
                    &mut len,
                )
            };
            if rc == 0 && len as usize >= size_of::<UCred>() && cred.pid > 0 {
                return Some(cred.pid as u32);
            }
            None
        }
        #[cfg(any(target_os = "macos", target_os = "ios"))]
        {
            let mut pid: i32 = 0;
            let mut len = size_of::<i32>() as u32;
            let rc = unsafe {
                getsockopt(
                    sock_fd,
                    SOL_LOCAL,
                    LOCAL_PEERPID,
                    (&mut pid as *mut i32).cast::<c_void>(),
                    &mut len,
                )
            };
            if rc == 0 && len as usize >= size_of::<i32>() && pid > 0 {
                return Some(pid as u32);
            }
            None
        }
        #[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "ios")))]
        {
            let _ = sock_fd;
            None
        }
    }

    const _: () = {
        assert!(align_of::<AlignedCmsgBuf>() >= align_of::<CmsgHdr>());
    };
}

/// Sends a 48-byte [`ShmHandshakeMsg`] and its canonical `SCM_RIGHTS` file
/// descriptors over a connected Unix domain stream socket `sock_fd`.
///
/// Attaches ancillary fds ONLY on the first `sendmsg`; if a partial payload
/// write occurs, remaining bytes are sent with plain `send`.
#[cfg(unix)]
pub fn send_handshake(sock_fd: RawFd, req: &HandshakeSendRequest) -> Result<()> {
    if sock_fd < 0 {
        return Err(IpcError::InvalidArg);
    }
    let (msg, fds, fd_count) = req.build()?;
    let payload = msg.to_ne_bytes();

    let fds_bytes = fd_count * size_of::<RawFd>();
    let mut cmsg_buf = unix_cmsg::AlignedCmsgBuf {
        data: [0u8; unix_cmsg::CMSG_BUF_BYTES],
    };

    let cmsg_hdr_len = unix_cmsg::cmsg_len(fds_bytes);
    let cmsg_total_space = unix_cmsg::cmsg_space(fds_bytes);

    unsafe {
        let chdr = cmsg_buf.data.as_mut_ptr().cast::<unix_cmsg::CmsgHdr>();
        #[cfg(target_os = "linux")]
        {
            (*chdr).cmsg_len = cmsg_hdr_len;
        }
        #[cfg(not(target_os = "linux"))]
        {
            (*chdr).cmsg_len = cmsg_hdr_len as u32;
        }
        (*chdr).cmsg_level = unix_cmsg::SOL_SOCKET;
        (*chdr).cmsg_type = unix_cmsg::SCM_RIGHTS;

        let data_dst = cmsg_buf
            .data
            .as_mut_ptr()
            .add(unix_cmsg::cmsg_align(size_of::<unix_cmsg::CmsgHdr>()));
        ptr::copy_nonoverlapping(fds.as_ptr().cast::<u8>(), data_dst, fds_bytes);
    }

    let mut iov = unix_cmsg::IoVec {
        iov_base: payload.as_ptr() as *mut c_void,
        iov_len: payload.len(),
    };

    #[cfg(target_os = "linux")]
    let mhdr = unix_cmsg::MsgHdr {
        msg_name: ptr::null_mut(),
        msg_namelen: 0,
        #[cfg(target_pointer_width = "64")]
        _pad0: 0,
        msg_iov: &mut iov,
        msg_iovlen: 1,
        msg_control: cmsg_buf.data.as_mut_ptr().cast::<c_void>(),
        msg_controllen: cmsg_total_space,
        msg_flags: 0,
        #[cfg(target_pointer_width = "64")]
        _pad1: 0,
    };

    #[cfg(not(target_os = "linux"))]
    let mhdr = unix_cmsg::MsgHdr {
        msg_name: ptr::null_mut(),
        msg_namelen: 0,
        #[cfg(target_pointer_width = "64")]
        _pad0: 0,
        msg_iov: &mut iov,
        msg_iovlen: 1,
        #[cfg(target_pointer_width = "64")]
        _pad1: 0,
        msg_control: cmsg_buf.data.as_mut_ptr().cast::<c_void>(),
        msg_controllen: cmsg_total_space as u32,
        msg_flags: 0,
    };

    let mut sent = loop {
        let n = unsafe { unix_cmsg::sendmsg(sock_fd, &mhdr, unix_cmsg::MSG_NOSIGNAL) };
        if n > 0 {
            break n as usize;
        }
        if n == 0 {
            return Err(IpcError::EngineClosing);
        }
        let err = std::io::Error::last_os_error().raw_os_error().unwrap_or(0);
        if err == unix_cmsg::EINTR {
            continue;
        }
        return Err(IpcError::Io(err));
    };

    // Send any remaining payload bytes without re-attaching SCM_RIGHTS fds.
    while sent < payload.len() {
        let n = unsafe {
            unix_cmsg::send(
                sock_fd,
                payload[sent..].as_ptr().cast::<c_void>(),
                payload.len() - sent,
                unix_cmsg::MSG_NOSIGNAL,
            )
        };
        if n > 0 {
            sent += n as usize;
        } else if n == 0 {
            return Err(IpcError::EngineClosing);
        } else {
            let err = std::io::Error::last_os_error().raw_os_error().unwrap_or(0);
            if err == unix_cmsg::EINTR {
                continue;
            }
            return Err(IpcError::Io(err));
        }
    }

    Ok(())
}

/// Receives a 48-byte [`ShmHandshakeMsg`] and its canonical `SCM_RIGHTS` file
/// descriptors from a connected Unix domain stream socket `sock_fd`.
///
/// Enforces fail-closed `MSG_CTRUNC` / fd-count overflow handling: if any error
/// or truncation occurs, every received fd is closed immediately before returning.
#[cfg(unix)]
pub fn recv_handshake(sock_fd: RawFd) -> Result<HandshakePayload> {
    if sock_fd < 0 {
        return Err(IpcError::InvalidArg);
    }

    let mut payload = [0u8; HANDSHAKE_MSG_BYTES as usize];
    let mut cmsg_buf = unix_cmsg::AlignedCmsgBuf {
        data: [0u8; unix_cmsg::CMSG_BUF_BYTES],
    };

    let mut iov = unix_cmsg::IoVec {
        iov_base: payload.as_mut_ptr().cast::<c_void>(),
        iov_len: payload.len(),
    };

    #[cfg(target_os = "linux")]
    let mut mhdr = unix_cmsg::MsgHdr {
        msg_name: ptr::null_mut(),
        msg_namelen: 0,
        #[cfg(target_pointer_width = "64")]
        _pad0: 0,
        msg_iov: &mut iov,
        msg_iovlen: 1,
        msg_control: cmsg_buf.data.as_mut_ptr().cast::<c_void>(),
        msg_controllen: unix_cmsg::CMSG_BUF_BYTES,
        msg_flags: 0,
        #[cfg(target_pointer_width = "64")]
        _pad1: 0,
    };

    #[cfg(not(target_os = "linux"))]
    let mut mhdr = unix_cmsg::MsgHdr {
        msg_name: ptr::null_mut(),
        msg_namelen: 0,
        #[cfg(target_pointer_width = "64")]
        _pad0: 0,
        msg_iov: &mut iov,
        msg_iovlen: 1,
        #[cfg(target_pointer_width = "64")]
        _pad1: 0,
        msg_control: cmsg_buf.data.as_mut_ptr().cast::<c_void>(),
        msg_controllen: unix_cmsg::CMSG_BUF_BYTES as u32,
        msg_flags: 0,
    };

    let mut read_bytes = loop {
        let n = unsafe { unix_cmsg::recvmsg(sock_fd, &mut mhdr, unix_cmsg::MSG_CMSG_CLOEXEC) };
        if n > 0 {
            break n as usize;
        }
        if n == 0 {
            return Err(IpcError::EngineClosing);
        }
        let err = std::io::Error::last_os_error().raw_os_error().unwrap_or(0);
        if err == unix_cmsg::EINTR {
            continue;
        }
        return Err(IpcError::Io(err));
    };

    // Extract ALL received SCM_RIGHTS fds first so we can close them on any failure.
    let mut received_fds: Vec<RawFd> = Vec::with_capacity(MAX_HANDSHAKE_FDS);
    #[allow(clippy::unnecessary_cast)]
    let controllen = mhdr.msg_controllen as usize;
    let hdr_aligned = unix_cmsg::cmsg_align(size_of::<unix_cmsg::CmsgHdr>());
    let mut offset = 0usize;
    while offset + size_of::<unix_cmsg::CmsgHdr>() <= controllen {
        let chdr = unsafe {
            &*(cmsg_buf
                .data
                .as_ptr()
                .add(offset)
                .cast::<unix_cmsg::CmsgHdr>())
        };
        #[allow(clippy::unnecessary_cast)]
        let clen = chdr.cmsg_len as usize;
        if clen < hdr_aligned || offset + clen > controllen {
            break;
        }
        if chdr.cmsg_level == unix_cmsg::SOL_SOCKET && chdr.cmsg_type == unix_cmsg::SCM_RIGHTS {
            let data_len = clen - hdr_aligned;
            let n_fds = data_len / size_of::<RawFd>();
            let data_ptr = unsafe { cmsg_buf.data.as_ptr().add(offset + hdr_aligned) };
            for i in 0..n_fds {
                let mut rfd: RawFd = -1;
                unsafe {
                    ptr::copy_nonoverlapping(
                        data_ptr.add(i * size_of::<RawFd>()),
                        (&mut rfd as *mut RawFd).cast::<u8>(),
                        size_of::<RawFd>(),
                    );
                }
                if rfd >= 0 {
                    received_fds.push(rfd);
                }
            }
        }
        let step = unix_cmsg::cmsg_align(clen);
        if step == 0 {
            break;
        }
        offset += step;
    }

    let close_all = |fds: &[RawFd]| {
        for &fd in fds {
            if fd >= 0 {
                unsafe {
                    let _ = unix_cmsg::close(fd);
                }
            }
        }
    };

    // Fail-closed truncation & overflow guard (Contract 3.1).
    if (mhdr.msg_flags & unix_cmsg::MSG_CTRUNC) != 0 || received_fds.len() > MAX_HANDSHAKE_FDS {
        close_all(&received_fds);
        return Err(IpcError::OverBudget);
    }

    // Ensure FD_CLOEXEC on non-Linux Unix targets where MSG_CMSG_CLOEXEC is unavailable.
    #[cfg(not(target_os = "linux"))]
    for &rfd in &received_fds {
        if unsafe { unix_cmsg::fcntl(rfd, unix_cmsg::F_SETFD, unix_cmsg::FD_CLOEXEC) } < 0 {
            let err = std::io::Error::last_os_error().raw_os_error().unwrap_or(0);
            close_all(&received_fds);
            return Err(IpcError::Io(err));
        }
    }

    // Read any remaining bytes of the 48-byte ShmHandshakeMsg.
    while read_bytes < payload.len() {
        let n = unsafe {
            unix_cmsg::recv(
                sock_fd,
                payload[read_bytes..].as_mut_ptr().cast::<c_void>(),
                payload.len() - read_bytes,
                0,
            )
        };
        if n > 0 {
            read_bytes += n as usize;
        } else if n == 0 {
            close_all(&received_fds);
            return Err(IpcError::EngineClosing);
        } else {
            let err = std::io::Error::last_os_error().raw_os_error().unwrap_or(0);
            if err == unix_cmsg::EINTR {
                continue;
            }
            close_all(&received_fds);
            return Err(IpcError::Io(err));
        }
    }

    let msg = ShmHandshakeMsg::from_ne_bytes(&payload);
    if !msg.is_valid() || received_fds.len() != msg.fd_count as usize {
        close_all(&received_fds);
        return Err(IpcError::Internal);
    }
    if msg.sender_pid != 0 {
        if let Some(auth_pid) = unix_cmsg::peer_pid(sock_fd) {
            if auth_pid != msg.sender_pid {
                close_all(&received_fds);
                return Err(IpcError::Internal);
            }
        }
    }

    // Map fds strictly in ascending bit order: [req_shm?, resp_shm?, req_wake?, resp_wake?].
    let mut cursor = 0usize;
    let mut take_fd = || -> OwnedFd {
        let raw = received_fds[cursor];
        cursor += 1;
        unsafe { OwnedFd::from_raw_fd(raw) }
    };

    let req_shm_fd = if (msg.flags & HANDSHAKE_FLAG_REQ_SHM) != 0 {
        Some(take_fd())
    } else {
        None
    };
    let resp_shm_fd = if (msg.flags & HANDSHAKE_FLAG_RESP_SHM) != 0 {
        Some(take_fd())
    } else {
        None
    };
    let req_wake_fd = if (msg.flags & HANDSHAKE_FLAG_REQ_WAKE_FD) != 0 {
        Some(take_fd())
    } else {
        None
    };
    let resp_wake_fd = if (msg.flags & HANDSHAKE_FLAG_RESP_WAKE_FD) != 0 {
        Some(take_fd())
    } else {
        None
    };

    Ok(HandshakePayload {
        msg,
        req_shm_fd,
        resp_shm_fd,
        req_wake_fd,
        resp_wake_fd,
    })
}
