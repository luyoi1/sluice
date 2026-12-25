# sluice-ipc

Pure-Rust, zero-C++-dependency, zero-copy cross-process SPSC shared-memory ring buffer and `SCM_RIGHTS` handshake crate, binary-compatible byte-for-byte with Sluice's C++ `sluice::ipc::ShmRing` and Python `sluice.ipc` wire protocol (`v1`).

## Highlights

- **Zero C++ / Zero Third-Party Runtime Dependencies**: Pure Rust (`std` + minimal OS syscalls), no `cc`, no `libc`, no CMake required.
- **Byte-Exact Wire Compatibility**:
  - 256-byte `#[repr(C, align(64))]` `ShmRingHeader` with 4 cache lines (immutable metadata, producer hot line, consumer hot line, and v1.2 Line 3 liveness/epoch extension).
  - 8-byte `FrameHeader` with deterministic `FRAME_FLAG_SKIP_WRAP` contiguous wraparound and untrusted-peer bounds validation.
  - 48-byte `ShmHandshakeMsg` over Unix domain sockets (`SCM_RIGHTS`) with canonical fd ordering and fail-closed `MSG_CTRUNC` leak protection.
- **Cross-Process Wakeup Without Hidden Threads**:
  - Linux non-private `FUTEX_WAIT` / `FUTEX_WAKE` with Dekker memory-fence handshake.
  - Optional external `eventfd`/pipe wake transport and `AsyncShmRing` (behind the `tokio` feature).
  - On-demand OS peer liveness probe (`pidfd_open` on Linux with `kill(pid, 0)` fallback) and `reset_epoch()` orphan-ring recovery.

## Feature Flags

- `tokio`: Enables `AsyncShmRing` (`tokio::io::unix::AsyncFd` wake integration + async `reserve`/`peek`/`send_frame`/`recv_frame`).

## License

MIT
