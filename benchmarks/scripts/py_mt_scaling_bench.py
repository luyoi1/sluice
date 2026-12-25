#!/usr/bin/env python3
"""Python multi-thread scaling (1T/2T/4T/8T) & cross-process IPC benchmark.

Compatible with both standard CPython (3.12+) and free-threaded CPython (3.13t/3.14t).
Always records sys.version, Py_GIL_DISABLED, and sys._is_gil_enabled() in output JSON.
Zero third-party dependencies (stdlib + sluice).
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import socket
import sys
import sysconfig
import threading
import time
from pathlib import Path
from typing import Any


def _gil_info() -> dict[str, Any]:
    py_gil_disabled = sysconfig.get_config_var("Py_GIL_DISABLED")
    is_gil_enabled_fn = getattr(sys, "_is_gil_enabled", None)
    gil_enabled = bool(is_gil_enabled_fn()) if callable(is_gil_enabled_fn) else True
    return {
        "python_version": sys.version,
        "python_short": f"{sys.version_info.major}.{sys.version_info.minor}.{sys.version_info.micro}",
        "py_gil_disabled_build": bool(py_gil_disabled),
        "gil_enabled_runtime": gil_enabled,
        "free_threaded_active": bool(py_gil_disabled) and (not gil_enabled),
    }


def _bench_bytegate_mt(thread_counts: list[int], ops_per_thread: int) -> list[dict[str, Any]]:
    from sluice import ByteGate, Engine

    rows: list[dict[str, Any]] = []
    base_ops_s = 0.0
    for tc in thread_counts:
        with Engine(compute_threads=1) as eng, ByteGate(eng, total_bytes=1 << 30) as gate:
            barrier = threading.Barrier(tc)

            def worker() -> None:
                barrier.wait()
                for _ in range(ops_per_thread):
                    lease = gate.try_acquire(64)
                    while lease is None:
                        lease = gate.try_acquire(64)
                    lease.release()

            ths = [threading.Thread(target=worker) for _ in range(tc)]
            t0 = time.perf_counter()
            for th in ths:
                th.start()
            for th in ths:
                th.join()
            dt = max(1e-9, time.perf_counter() - t0)
            total_ops = tc * ops_per_thread
            ops_s = total_ops / dt
            if tc == 1:
                base_ops_s = ops_s
            rows.append({
                "component": "ByteGate.try_acquire",
                "threads": tc,
                "total_ops": total_ops,
                "elapsed_ms": round(dt * 1000.0, 2),
                "ops_per_s": round(ops_s, 1),
                "us_per_op": round((dt * 1e6) / total_ops, 3),
                "speedup_vs_1t": round(ops_s / base_ops_s, 3) if base_ops_s > 0.0 else 1.0,
            })
    return rows


def _bench_gcra_mt(thread_counts: list[int], ops_per_thread: int) -> list[dict[str, Any]]:
    import sluice

    if not getattr(sluice, "HAS_CONTROL_EXT", False) or getattr(sluice, "_control_ext", None) is None:
        return []
    GcraRateLimiter = sluice._control_ext.GcraRateLimiter

    rows: list[dict[str, Any]] = []
    base_ops_s = 0.0
    for tc in thread_counts:
        rl = GcraRateLimiter(rate_per_sec=1e12, burst=1_000_000_000.0)
        barrier = threading.Barrier(tc)

        def worker() -> None:
            barrier.wait()
            for _ in range(ops_per_thread):
                rl.try_acquire(1.0)

        ths = [threading.Thread(target=worker) for _ in range(tc)]
        t0 = time.perf_counter()
        for th in ths:
            th.start()
        for th in ths:
            th.join()
        dt = max(1e-9, time.perf_counter() - t0)
        total_ops = tc * ops_per_thread
        ops_s = total_ops / dt
        if tc == 1:
            base_ops_s = ops_s
        rows.append({
            "component": "GcraRateLimiter.try_acquire",
            "threads": tc,
            "total_ops": total_ops,
            "elapsed_ms": round(dt * 1000.0, 2),
            "ops_per_s": round(ops_s, 1),
            "us_per_op": round((dt * 1e6) / total_ops, 3),
            "speedup_vs_1t": round(ops_s / base_ops_s, 3) if base_ops_s > 0.0 else 1.0,
        })
    return rows


def _read_exact_fd(fd: int, n: int) -> bytes:
    chunks: list[bytes] = []
    rem = n
    while rem > 0:
        b = os.read(fd, rem)
        if not b:
            raise EOFError("unexpected EOF on fd")
        chunks.append(b)
        rem -= len(b)
    return b"".join(chunks)


def _write_all_fd(fd: int, data: bytes) -> None:
    mv = memoryview(data)
    off = 0
    total = len(data)
    while off < total:
        w = os.write(fd, mv[off:])
        if w <= 0:
            raise OSError("short write on fd")
        off += w


def _bench_py_ipc_shm_stream(payload_bytes: int, frames: int) -> dict[str, Any]:
    from sluice.ipc import ShmRegion, ShmRing, ipc_required_bytes

    cap = 1 << 20
    reg = ShmRegion.create_anonymous(ipc_required_bytes(cap))
    prod = ShmRing.init(reg, data_capacity=cap)
    r_sync, w_sync = os.pipe()
    sys.stdout.flush()
    sys.stderr.flush()
    pid = os.fork()
    if pid == 0:
        os.close(r_sync)
        cons = ShmRing.attach(reg)
        os.write(w_sync, b"1")
        os.close(w_sync)
        got = 0
        while got < frames:
            fv = cons.try_peek()
            if fv is None:
                continue
            fv.consume()
            got += 1
        os._exit(0)

    os.close(w_sync)
    _read_exact_fd(r_sync, 1)
    os.close(r_sync)

    t0 = time.perf_counter_ns()
    for _ in range(frames):
        while True:
            res = prod.try_reserve(payload_bytes)
            if res is not None:
                res.commit()
                break
    _, status = os.waitpid(pid, 0)
    t1 = time.perf_counter_ns()
    prod.close()
    reg.close()

    secs = max(1e-9, (t1 - t0) / 1e9)
    mops = (frames / secs) / 1e6
    gib_s = (frames * payload_bytes) / secs / (1024.0 * 1024.0 * 1024.0)
    return {
        "transport": "sluice_shm_ring_python",
        "payload_bytes": payload_bytes,
        "frames": frames,
        "elapsed_ms": round(secs * 1000.0, 3),
        "mops": round(mops, 4),
        "gib_s": round(gib_s, 3),
        "ok": os.WIFEXITED(status) and os.WEXITSTATUS(status) == 0,
    }


def _bench_py_ipc_fd_stream(name: str, use_uds: bool, payload_bytes: int, frames: int) -> dict[str, Any]:
    if use_uds:
        s0, s1 = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        rfd, wfd = s0.fileno(), s1.fileno()
    else:
        s0 = s1 = None
        rfd, wfd = os.pipe()

    sys.stdout.flush()
    sys.stderr.flush()
    pid = os.fork()
    if pid == 0:
        if use_uds:
            assert s1 is not None and s0 is not None
            s1.close()
            for _ in range(frames):
                _read_exact_fd(rfd, payload_bytes)
            s0.close()
        else:
            os.close(wfd)
            for _ in range(frames):
                _read_exact_fd(rfd, payload_bytes)
            os.close(rfd)
        os._exit(0)

    payload = b"A" * payload_bytes
    if use_uds:
        assert s0 is not None and s1 is not None
        s0.close()
    else:
        os.close(rfd)

    t0 = time.perf_counter_ns()
    for _ in range(frames):
        _write_all_fd(wfd, payload)
    if use_uds:
        assert s1 is not None
        s1.close()
    else:
        os.close(wfd)
    _, status = os.waitpid(pid, 0)
    t1 = time.perf_counter_ns()

    secs = max(1e-9, (t1 - t0) / 1e9)
    mops = (frames / secs) / 1e6
    gib_s = (frames * payload_bytes) / secs / (1024.0 * 1024.0 * 1024.0)
    return {
        "transport": name,
        "payload_bytes": payload_bytes,
        "frames": frames,
        "elapsed_ms": round(secs * 1000.0, 3),
        "mops": round(mops, 4),
        "gib_s": round(gib_s, 3),
        "ok": os.WIFEXITED(status) and os.WEXITSTATUS(status) == 0,
    }


def _bench_py_ipc_shm_rtt(payload_bytes: int, iters: int) -> dict[str, Any]:
    from sluice.ipc import ShmRegion, ShmRing, ipc_required_bytes

    cap = 262_144
    req = ipc_required_bytes(cap)
    reg_ab = ShmRegion.create_anonymous(req)
    reg_ba = ShmRegion.create_anonymous(req)
    ab_prod = ShmRing.init(reg_ab, data_capacity=cap)
    ba_prod = ShmRing.init(reg_ba, data_capacity=cap)
    ba_cons = ShmRing.attach(reg_ba)

    r_sync, w_sync = os.pipe()
    sys.stdout.flush()
    sys.stderr.flush()
    pid = os.fork()
    if pid == 0:
        os.close(r_sync)
        ab_cons = ShmRing.attach(reg_ab)
        os.write(w_sync, b"1")
        os.close(w_sync)
        for _ in range(iters):
            while True:
                fv = ab_cons.try_peek()
                if fv is not None:
                    fv.consume()
                    break
            while True:
                res = ba_prod.try_reserve(payload_bytes)
                if res is not None:
                    res.commit()
                    break
        os._exit(0)

    os.close(w_sync)
    _read_exact_fd(r_sync, 1)
    os.close(r_sync)

    rtts: list[int] = [0] * iters
    for i in range(iters):
        t0 = time.perf_counter_ns()
        while True:
            res = ab_prod.try_reserve(payload_bytes)
            if res is not None:
                res.commit()
                break
        while True:
            fv = ba_cons.try_peek()
            if fv is not None:
                fv.consume()
                break
        rtts[i] = time.perf_counter_ns() - t0

    _, status = os.waitpid(pid, 0)
    ab_prod.close()
    ba_prod.close()
    ba_cons.close()
    reg_ab.close()
    reg_ba.close()
    rtts.sort()
    n = len(rtts)
    return {
        "transport": "sluice_shm_ring_python",
        "payload_bytes": payload_bytes,
        "iters": iters,
        "p50_ns": float(rtts[n // 2]),
        "p99_ns": float(rtts[(n * 99) // 100]),
        "p999_ns": float(rtts[(n * 999) // 1000]),
        "ok": os.WIFEXITED(status) and os.WEXITSTATUS(status) == 0,
    }


def _run_self_test() -> int:
    gi = _gil_info()
    assert isinstance(gi["python_short"], str) and "." in gi["python_short"]
    assert isinstance(gi["gil_enabled_runtime"], bool)
    print(f"py_mt_scaling_bench.py --self-test PASS (python={gi['python_short']}, gil={gi['gil_enabled_runtime']})")
    return 0


def main() -> int:
    ap = argparse.ArgumentParser(description="Sluice v1.2.0 Python MT scaling & cross-process IPC bench")
    ap.add_argument("--python-dir", default="", help="Optional PYTHONPATH directory containing built sluice package")
    ap.add_argument("--out-json", default="", help="Optional output JSON path")
    ap.add_argument("--smoke", action="store_true")
    ap.add_argument("--self-test", action="store_true")
    args = ap.parse_args()

    if args.self_test:
        return _run_self_test()

    if args.python_dir and args.python_dir not in sys.path:
        sys.path.insert(0, args.python_dir)

    thread_counts = [1, 2, 4] if args.smoke else [1, 2, 4, 8]
    ops_per_thread = 10_000 if args.smoke else 50_000

    report: dict[str, Any] = {
        "meta": {
            "platform": platform.platform(),
            "cpu_count": os.cpu_count(),
            "smoke": args.smoke,
            **_gil_info(),
        },
        "mt_scaling": [],
        "ipc_python": {"available": False, "stream": [], "rtt": []},
    }

    report["mt_scaling"].extend(_bench_bytegate_mt(thread_counts, ops_per_thread))
    report["mt_scaling"].extend(_bench_gcra_mt(thread_counts, ops_per_thread))

    try:
        import sluice.ipc as sipc
        has_ipc = bool(getattr(sipc, "HAS_IPC_EXT", False))
    except Exception:
        has_ipc = False

    if has_ipc and hasattr(os, "fork"):
        n64 = 2_000 if args.smoke else 50_000
        n4k = 1_000 if args.smoke else 20_000
        n64k = 200 if args.smoke else 5_000
        rtt64 = 500 if args.smoke else 5_000
        rtt4k = 200 if args.smoke else 2_000
        report["ipc_python"] = {
            "available": True,
            "stream": [
                _bench_py_ipc_shm_stream(64, n64),
                _bench_py_ipc_fd_stream("python_os_pipe", False, 64, n64),
                _bench_py_ipc_fd_stream("python_unix_uds", True, 64, n64),
                _bench_py_ipc_shm_stream(4096, n4k),
                _bench_py_ipc_fd_stream("python_os_pipe", False, 4096, n4k),
                _bench_py_ipc_fd_stream("python_unix_uds", True, 4096, n4k),
                _bench_py_ipc_shm_stream(65536, n64k),
                _bench_py_ipc_fd_stream("python_os_pipe", False, 65536, n64k),
                _bench_py_ipc_fd_stream("python_unix_uds", True, 65536, n64k),
            ],
            "rtt": [
                _bench_py_ipc_shm_rtt(64, rtt64),
                _bench_py_ipc_shm_rtt(4096, rtt4k),
            ],
        }

    text = json.dumps(report, indent=2)
    if args.out_json:
        Path(args.out_json).parent.mkdir(parents=True, exist_ok=True)
        Path(args.out_json).write_text(text, encoding="utf-8")
    else:
        print(text)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
