#!/usr/bin/env python3
"""PEP 734 subinterpreter zero-copy ShmRing example (Python 3.14+ concurrent.interpreters).

Demonstrates true per-interpreter GIL parallelism across isolated Python subinterpreters
sharing zero-copy memory through ``sluice.ipc.ShmRegion`` + ``ShmRing`` (exercising
``Py_MOD_PER_INTERPRETER_GIL_SUPPORTED`` and ``Py_MOD_GIL_NOT_USED``).
"""

from __future__ import annotations

import sys

from sluice import ipc as sipc

_CONSUMER_SCRIPT = """
from sluice import ipc as sipc

with sipc.ShmRegion.from_fd(ring_fd, ring_bytes, take_ownership=False) as reg:
    with sipc.ShmRing.attach(reg) as ring:
        received = 0
        while received < frame_count:
            fv = ring.try_peek()
            if fv is None:
                ring.wait_readable(1_000_000_000)
                continue
            with fv:
                mv = memoryview(fv)
                assert len(mv) == 64
                assert mv[0] == (received & 0xFF)
            received += 1
"""


def main() -> int:
    if not sipc.HAS_IPC_EXT:
        print("SKIP: sluice._ipc_ext is not built")
        return 0

    try:
        from concurrent import interpreters  # type: ignore[attr-defined]
    except ImportError:
        print(
            f"SKIP: PEP 734 concurrent.interpreters requires Python 3.14+ "
            f"(found {sys.version.split()[0]})"
        )
        return 0

    cap = 65536
    ring_bytes = sipc.ipc_required_bytes(cap)
    frame_count = 64

    with sipc.ShmRegion.create_anonymous(ring_bytes, "py_subinterp_ring") as reg:
        with sipc.ShmRing.init(reg) as ring:
            for i in range(frame_count):
                buf = ring.try_reserve(64)
                assert buf is not None
                with buf:
                    mv = memoryview(buf)
                    mv[0] = i & 0xFF
                    mv[1:64] = bytes([0xA5]) * 63

            interp = interpreters.create()
            try:
                interp.exec(
                    _CONSUMER_SCRIPT,
                    shared={
                        "ring_fd": reg.native_fd,
                        "ring_bytes": ring_bytes,
                        "frame_count": frame_count,
                    },
                )
            finally:
                interp.close()
            st = ring.stats()
            assert st["frames_consumed"] == frame_count
            print(f"PEP 734 subinterpreter ShmRing OK: {frame_count} frames transferred zero-copy")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
