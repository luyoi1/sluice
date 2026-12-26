# Sluice Python Binding (`bindings/python`)

Zero-dependency pure C11 CPython C-API extension (`_sluice_ext`) wrapping Sluice's
C99 ABI (`SLUICE_1.0..1.10`, 102 symbols), plus optional native extensions
(`_ipc_ext` for zero-copy `ShmRing` / `ShmSlabPool` / Arrow / DLPack IPC,
`_control_ext` for adaptive `CircuitBreaker` / `PriorityLoadShedder` / `CodelShedder`,
and `_telemetry_ext` for Prometheus / Perfetto / OTLP export & `LiveTraceAnalyzer`),
an `asyncio` / `anyio` `CompletionQueue` bridge, and a `TraceRing` JSONL helper
compatible with `tools/sluice_trace_analyze.py`.

## Requirements

- Python 3.10+ (supports PEP 489 multi-phase init, PEP 734 subinterpreters, and
  3.13t/3.14t free-threaded builds via `Py_MOD_GIL_NOT_USED` and atomic handle guards).
- CMake 3.20+, C11 + C++17 compiler (Clang, GCC, or MSVC).
- Zero external Python dependencies (stdlib only).

## Build & Test

### Local Wheel (`pip install` / `pip wheel`, bundles all 4 extensions + `libsluice` & `libsluice_ipc`)

```bash
pip install ./bindings/python
# Or build a standalone wheel and verify in a clean venv:
python3 -m pip wheel --no-deps --wheel-dir dist ./bindings/python
```

### Standalone (against an existing `build/libsluice`)

```bash
cmake -S bindings/python -B build_py -G Ninja \
    -DCMAKE_BUILD_TYPE=Release \
    -DSLUICE_ROOT=/path/to/sluice \
    -DSLUICE_LIB_DIR=/path/to/sluice/build
cmake --build build_py -j 8
ctest --test-dir build_py --output-on-failure
```

### In-tree (with all 4 Python extensions enabled)

```bash
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release \
    -DSLUICE_BUILD_MODULE_IPC=ON -DSLUICE_BUILD_MODULE_CONTROL=ON -DSLUICE_BUILD_MODULE_TELEMETRY=ON \
    -DSLUICE_BUILD_PYTHON=ON -DSLUICE_BUILD_PYTHON_IPC=ON \
    -DSLUICE_BUILD_PYTHON_CONTROL=ON -DSLUICE_BUILD_PYTHON_TELEMETRY=ON
cmake --build build --target _sluice_ext _ipc_ext _control_ext _telemetry_ext -j 8
ctest --test-dir build -L binding_python --output-on-failure
```

## Quick Start

```python
import asyncio
import sluice
from sluice.asyncio import AsyncCompletionQueue
from sluice.ipc import ShmRegion, ShmRing, ipc_required_bytes

async def main() -> None:
    assert sluice.HAS_IPC_EXT and sluice.HAS_CONTROL_EXT and sluice.HAS_TELEMETRY_EXT
    with sluice.Engine(compute_threads=2) as eng:
        gate = sluice.ByteGate(eng, total_bytes=64 * 1024, fast_reserve_bytes=16 * 1024)
        cq = AsyncCompletionQueue()
        try:
            async with cq.lease(gate, 4096, cls=sluice.LaneClass.FAST) as lease:
                assert lease.active
            with ShmRegion.create_anonymous(ipc_required_bytes(4096)) as region:
                with ShmRing.init(region, 4096) as ring:
                    payload = b"sluice-zero-copy"
                    res = ring.try_reserve(len(payload))
                    assert res is not None
                    with res:
                        memoryview(res)[:] = payload
                        res.commit()
                    frame = ring.try_peek()
                    assert frame is not None
                    with frame:
                        assert bytes(memoryview(frame)) == payload
                        frame.consume()
        finally:
            cq.close()
            gate.close()

asyncio.run(main())
```

## Safety Guarantees

- **Zero Python C-API on Sluice threads**: No `PyGILState_Ensure`, no `Py_INCREF`/`Py_DECREF`,
  and no Python callbacks ever execute on Sluice worker, timer, or `wake_fn` threads.
- **3.13t / Free-threaded safe**: Does not define `Py_LIMITED_API`. Pairs short leaf-level
  `Py_BEGIN_CRITICAL_SECTION` regions (non-detaching) with a 64-bit lock-free atomic handle
  guard (`CLOSING | CLOSED | active_calls`) around GIL-released C calls.
- **`OrderedCommitter` (`MANUAL_PULL`)**: Uses `destroy_artifact = NULL` and a 1-based slot
  array (`1..window`); all `Py_DECREF` calls happen strictly on calling Python threads.
  Persistent `ready_node` storage is heap-boxed and retired via a Lifetime A FIFO fence
  (`slc_cq_post`) or after `slc_cq_destroy() == SLC_OK` (Lifetime C).
- **`CompletionQueue` + `asyncio`**: Non-blocking `FD_CLOEXEC`/`O_NONBLOCK` wake transport
  (`eventfd` on Linux, `pipe2`/`pipe` on macOS/BSD, loopback `socketpair` on Windows) with 3-step
  `seq_cst` edge coalescing, C-heap refcounted `py_op_pin_t` holding `slc_op_storage_t` until
  both `slc_cq_drain()` and all `slc_op_cancel()` calls complete (auto-cancelling if `_OpBox` is
  GC'd while pending), immediate release on cancel-vs-grant races and drain OOM, refcounted C
  handle control blocks preventing wrapper dealloc UAF/leaks, Lifetime C teardown, and
  `owner_pid` `fork()` protection.
