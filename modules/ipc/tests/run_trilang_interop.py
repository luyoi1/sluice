#!/usr/bin/env python3
"""Seam 3 Cross-Language Zero-Copy IPC Integration Harness (C++ <-> Python <-> Rust).

Exercises all three bidirectional pairs over real POSIX AF_UNIX SCM_RIGHTS
48-byte ShmHandshake + zero-copy ShmRing:
  1. C++ (test_ipc_trilang_driver) <-> Python (sluice.ipc + _ipc_ext memoryview + UAF guard)
  2. C++ (test_ipc_trilang_driver) <-> Rust   (sluice-ipc test_cross_language_interop_echo_peer)
  3. Python (sluice.ipc)           <-> Rust   (sluice-ipc test_cross_language_interop_echo_peer)
"""

from __future__ import annotations

import argparse
import os
import pathlib
import socket
import subprocess
import sys
import tempfile
import threading
import time


def wait_for_ready_line(proc: subprocess.Popen[str], timeout_s: float = 10.0) -> None:
    deadline = time.monotonic() + timeout_s
    assert proc.stdout is not None
    while time.monotonic() < deadline:
        line = proc.stdout.readline()
        if line.startswith("READY "):
            return
        if proc.poll() is not None:
            raise RuntimeError(f"C++ driver exited early with rc={proc.returncode}")
        time.sleep(0.01)
    raise TimeoutError("Timed out waiting for C++ trilang driver READY")


def run_python_echo_peer(uds_path: str) -> None:
    from sluice import SluiceEngineClosingError
    from sluice.ipc import (
        HandshakeFlag,
        ShmRegion,
        ShmRing,
        recv_shm_handshake,
    )

    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        sock.connect(uds_path)
        hs = recv_shm_handshake(sock, verify_peer_pid=True)
    finally:
        sock.close()

    assert hs.msg.flags & HandshakeFlag.REQ_SHM
    assert hs.msg.flags & HandshakeFlag.RESP_SHM
    assert hs.req_shm_fd is not None and hs.resp_shm_fd is not None

    req_fd = hs.req_shm_fd
    resp_fd = hs.resp_shm_fd
    hs.req_shm_fd = None
    hs.resp_shm_fd = None
    hs.close_fds()

    req_reg = ShmRegion.from_fd(req_fd, hs.msg.req_region_bytes, take_ownership=True)
    resp_reg = ShmRegion.from_fd(resp_fd, hs.msg.resp_region_bytes, take_ownership=True)
    req_ring = ShmRing.attach(req_reg)
    resp_ring = ShmRing.attach(resp_reg)

    try:
        uaf_guard_verified = False
        while True:
            try:
                fv = req_ring.try_peek()
            except SluiceEngineClosingError:
                break
            if fv is None:
                req_ring.wait_readable(5_000_000_000)
                continue

            with memoryview(fv) as rx_view:
                # Verify export_view_count > 0 refuses consume() (zero-UAF guard)
                if not uaf_guard_verified:
                    try:
                        fv.consume()
                    except BufferError:
                        pass
                    else:
                        raise AssertionError("Expected BufferError on consume() while memoryview active")

                nbytes = len(rx_view)
                uflags = fv.user_flags
                while True:
                    res = resp_ring.try_reserve(nbytes, uflags)
                    if res is not None:
                        break
                    resp_ring.wait_writable(nbytes + 16, 5_000_000_000)

                with memoryview(res) as tx_view:
                    if not uaf_guard_verified:
                        try:
                            res.commit()
                        except BufferError:
                            uaf_guard_verified = True
                        else:
                            raise AssertionError("Expected BufferError on commit() while memoryview active")
                    tx_view[:] = rx_view
                res.commit()
            fv.consume()

        assert uaf_guard_verified, "export_view_count BufferError guard was never exercised"
        resp_ring.close_producer()
    finally:
        resp_ring.close()
        req_ring.close()
        resp_reg.close()
        req_reg.close()


def run_cpp_python_pair(cpp_driver: pathlib.Path, num_frames: int) -> None:
    with tempfile.TemporaryDirectory(prefix="slc_trilang_cp_") as td:
        uds_path = str(pathlib.Path(td) / "cpp_py.sock")
        proc = subprocess.Popen(
            [str(cpp_driver), uds_path, str(num_frames)],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        try:
            wait_for_ready_line(proc)
            run_python_echo_peer(uds_path)
            out, err = proc.communicate(timeout=15)
            if proc.returncode != 0:
                raise RuntimeError(f"C++<->Python failed rc={proc.returncode}:\n{out}\n{err}")
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait()
    print(f"  [PASS] Seam 3 Pair 1: C++ <-> Python ({num_frames} zero-copy frames + UAF BufferError guard)")


def run_rust_echo_client(
    repo_root: pathlib.Path,
    uds_path: str,
    cargo_target_dir: str | None,
) -> subprocess.CompletedProcess[str]:
    env = os.environ.copy()
    env["SLUICE_IPC_INTEROP_UDS"] = uds_path
    if cargo_target_dir:
        env["CARGO_TARGET_DIR"] = cargo_target_dir
    cmd = [
        "cargo",
        "test",
        "--manifest-path",
        str(repo_root / "bindings/rust/Cargo.toml"),
        "-p",
        "sluice-ipc",
        "--test",
        "ipc_wire_and_interop",
        "test_cross_language_interop_echo_peer",
        "--",
        "--ignored",
        "--nocapture",
    ]
    return subprocess.run(cmd, env=env, capture_output=True, text=True, timeout=120, check=False)


def run_cpp_rust_pair(
    repo_root: pathlib.Path,
    cpp_driver: pathlib.Path,
    num_frames: int,
    cargo_target_dir: str | None,
) -> None:
    with tempfile.TemporaryDirectory(prefix="slc_trilang_cr_") as td:
        uds_path = str(pathlib.Path(td) / "cpp_rs.sock")
        proc = subprocess.Popen(
            [str(cpp_driver), uds_path, str(num_frames)],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        try:
            wait_for_ready_line(proc)
            rs = run_rust_echo_client(repo_root, uds_path, cargo_target_dir)
            out, err = proc.communicate(timeout=15)
            if rs.returncode != 0:
                raise RuntimeError(f"Rust peer failed rc={rs.returncode}:\n{rs.stdout}\n{rs.stderr}")
            if proc.returncode != 0:
                raise RuntimeError(f"C++ driver failed rc={proc.returncode}:\n{out}\n{err}")
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait()
    print(f"  [PASS] Seam 3 Pair 2: C++ <-> Rust   ({num_frames} zero-copy frames via SLUICE_IPC_INTEROP_UDS)")


def run_python_rust_pair(
    repo_root: pathlib.Path,
    num_frames: int,
    cargo_target_dir: str | None,
) -> None:
    from sluice.ipc import (
        ShmRegion,
        ShmRing,
        ipc_required_bytes,
        send_shm_handshake,
    )

    with tempfile.TemporaryDirectory(prefix="slc_trilang_pr_") as td:
        uds_path = str(pathlib.Path(td) / "py_rs.sock")
        cap = 16384
        req_bytes = ipc_required_bytes(cap)
        req_reg = ShmRegion.create_anonymous(req_bytes, "py_rs_req")
        resp_reg = ShmRegion.create_anonymous(req_bytes, "py_rs_resp")
        req_ring = ShmRing.init(req_reg, data_capacity=cap)
        resp_ring = ShmRing.init(resp_reg, data_capacity=cap)

        srv = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        srv.bind(uds_path)
        srv.listen(2)

        rust_result: dict[str, subprocess.CompletedProcess[str]] = {}

        def _spawn_rust() -> None:
            rust_result["proc"] = run_rust_echo_client(repo_root, uds_path, cargo_target_dir)

        t = threading.Thread(target=_spawn_rust, daemon=True)
        t.start()
        try:
            conn, _ = srv.accept()
            try:
                send_shm_handshake(
                    conn,
                    req_shm_fd=req_reg.native_fd,
                    req_region_bytes=req_reg.size,
                    resp_shm_fd=resp_reg.native_fd,
                    resp_region_bytes=resp_reg.size,
                )
            finally:
                conn.close()

            for i in range(num_frames):
                payload = bytes((i + b * 5) & 0xFF for b in range(24 + (i * 41) % 256))
                uflags = (i << 1) & 0xFFFE
                while True:
                    res = req_ring.try_reserve(len(payload), uflags)
                    if res is not None:
                        break
                    req_ring.wait_writable(len(payload) + 16, 5_000_000_000)
                with memoryview(res) as mv:
                    mv[:] = payload
                res.commit()

                while True:
                    fv = resp_ring.try_peek()
                    if fv is not None:
                        break
                    resp_ring.wait_readable(5_000_000_000)
                with memoryview(fv) as mv:
                    assert bytes(mv) == payload, f"payload mismatch on frame {i}"
                    assert fv.user_flags == uflags, f"user_flags mismatch on frame {i}"
                fv.consume()

            req_ring.close_producer()
            while not resp_ring.stats()["producer_closed"]:
                resp_ring.wait_readable(5_000_000_000)
        finally:
            srv.close()
            t.join(timeout=120)
            resp_ring.close()
            req_ring.close()
            resp_reg.close()
            req_reg.close()

        rs = rust_result.get("proc")
        if rs is None or rs.returncode != 0:
            raise RuntimeError(
                f"Python<->Rust failed: rc={rs.returncode if rs else 'None'}\n"
                f"{rs.stdout if rs else ''}\n{rs.stderr if rs else ''}"
            )
    print(f"  [PASS] Seam 3 Pair 3: Python <-> Rust ({num_frames} zero-copy frames via SLUICE_IPC_INTEROP_UDS)")


def run_rust_win32_named_echo_client(
    repo_root: pathlib.Path,
    prefix: str,
    region_bytes: int,
    cargo_target_dir: str | None,
) -> subprocess.CompletedProcess[str]:
    env = os.environ.copy()
    env["SLUICE_IPC_INTEROP_WIN32_NAME"] = prefix
    env["SLUICE_IPC_INTEROP_REGION_BYTES"] = str(region_bytes)
    if cargo_target_dir:
        env["CARGO_TARGET_DIR"] = cargo_target_dir
    cmd = [
        "cargo",
        "test",
        "--offline",
        "--locked",
        "--manifest-path",
        str(repo_root / "bindings/rust/Cargo.toml"),
        "-p",
        "sluice-ipc",
        "--test",
        "ipc_wire_and_interop",
        "test_cross_language_interop_win32_named_echo_peer",
        "--",
        "--ignored",
        "--nocapture",
    ]
    return subprocess.run(cmd, env=env, capture_output=True, text=True, timeout=120, check=False)


def run_win32_cpp_rust_pair(
    repo_root: pathlib.Path,
    cpp_driver: pathlib.Path,
    num_frames: int,
    cargo_target_dir: str | None,
) -> None:
    prefix = f"slc_trilang_w32_{os.getpid()}_{int(time.time() * 1000) % 100000}"
    proc = subprocess.Popen(
        [str(cpp_driver), "--named", prefix, str(num_frames)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        assert proc.stdout is not None
        deadline = time.monotonic() + 10.0
        region_bytes = 256 + 16384
        ready = False
        while time.monotonic() < deadline:
            line = proc.stdout.readline()
            if line.startswith("READY "):
                parts = line.strip().split()
                if len(parts) >= 3:
                    region_bytes = int(parts[2])
                ready = True
                break
            if proc.poll() is not None:
                raise RuntimeError(f"Win32 C++ driver exited early with rc={proc.returncode}")
            time.sleep(0.01)
        if not ready:
            raise TimeoutError("Timed out waiting for Win32 C++ trilang driver READY")

        rs = run_rust_win32_named_echo_client(repo_root, prefix, region_bytes, cargo_target_dir)
        out, err = proc.communicate(timeout=15)
        if rs.returncode != 0:
            raise RuntimeError(f"Win32 Rust peer failed rc={rs.returncode}:\n{rs.stdout}\n{rs.stderr}")
        if proc.returncode != 0:
            raise RuntimeError(f"Win32 C++ driver failed rc={proc.returncode}:\n{out}\n{err}")
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait()
    print(f"  [PASS] Seam 3 Win32 Pair: C++ <-> Rust ({num_frames} zero-copy frames via Local\\{prefix}_{{req,resp}})")


def main() -> int:
    parser = argparse.ArgumentParser(description="Seam 3 C++ <-> Python <-> Rust zero-copy IPC interop")
    parser.add_argument("--cpp-driver", required=True, type=pathlib.Path)
    parser.add_argument("--repo-root", type=pathlib.Path, default=pathlib.Path(__file__).resolve().parents[3])
    parser.add_argument("--python-path", type=str, default=None, help="Extra PYTHONPATH for built sluice._ipc_ext")
    parser.add_argument("--cargo-target-dir", type=str, default=os.environ.get("CARGO_TARGET_DIR"))
    parser.add_argument("--frames", type=int, default=64)
    parser.add_argument("--skip-python", action="store_true")
    parser.add_argument("--skip-rust", action="store_true")
    args = parser.parse_args()

    if args.python_path:
        for p in reversed(args.python_path.split(os.pathsep)):
            if p and p not in sys.path:
                sys.path.insert(0, p)

    if sys.platform == "win32":
        if not args.skip_rust:
            run_win32_cpp_rust_pair(args.repo_root, args.cpp_driver, args.frames, args.cargo_target_dir)
        print("PASS: Seam 3 Windows named-SHM zero-copy IPC interop complete.")
        return 0

    if not args.skip_python:
        run_cpp_python_pair(args.cpp_driver, args.frames)
    if not args.skip_rust:
        run_cpp_rust_pair(args.repo_root, args.cpp_driver, args.frames, args.cargo_target_dir)
    if not args.skip_python and not args.skip_rust:
        run_python_rust_pair(args.repo_root, args.frames, args.cargo_target_dir)

    print("PASS: Seam 3 three-language zero-copy IPC interop complete.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
