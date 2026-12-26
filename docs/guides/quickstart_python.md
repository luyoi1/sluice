# Python 5-Minute Quickstart

Add deterministic byte-budgeted backpressure, Fast/Slow lane isolation, zero-copy shared-memory IPC (multi-dimensional DLPack & Arrow), and OTLP/HdrHistogram telemetry to Python 3.10–3.14 (and free-threaded 3.13t/3.14t) with zero third-party runtime dependencies.

---

## 1. 30-Second Extension Overview

Installing `./bindings/python` bundles **4 pure C11/C++ native extensions** with PEP 561 `.pyi` type stubs and zero runtime dependencies (`numpy`, `torch`, `pyarrow`, `anyio`, `trio` are never required at install time):

| Module | Native Extension | Capabilities |
| :--- | :--- | :--- |
| `sluice` / `sluice.asyncio` | `_sluice_ext` | `Engine`, `ByteGate`, `ResourceLane`, `OrderedCommitter`, `TaskGroup`, `CompletionQueue`, `AsyncCompletionQueue` (`lease()` / `permit()` / `sleep_ms()` / `watch_committer_window()`) |
| `sluice.anyio` | *(pure Python bridge)* | `AnyioCompletionQueue` & `AnyioShmRing` (works on both `asyncio` and `trio` backends) |
| `sluice.ipc` | `_ipc_ext` | Cross-process `ShmRegion`, `ShmRing`, `ShmShardedChannel`, `ShmSlabPool` (`try_alloc_owned` / `reclaim_owner` via `libsluice_ipc 1.2`), `SlabBuffer.tensor_view(...)` (zero-copy multi-D DLPack) & Arrow C Data Interface |
| `sluice._control_ext` | `_control_ext` | `CircuitBreaker`, `GcraRateLimiter`, `CodelShedder`, `RetryBudget`, `PriorityLoadShedder` |
| `sluice._telemetry_ext` | `_telemetry_ext` | `HdrHistogram` (with `encode_otlp_exponential`), `otlp_wall_clock_offset_ns()`, Prometheus & OTLP export |

---

## 2. 2-Minute Local Source Install (Offline-Safe)

Sluice Python wheels are currently built from the local repository source (not yet published on PyPI):

```bash
# Standard local install (builds all 4 extensions via scikit-build-core + CMake)
pip install ./bindings/python

# Offline / pre-provisioned environment (zero network access)
pip install --no-build-isolation --no-deps ./bindings/python
```

Verify that all 4 native extensions are loaded:

```bash
python3 -c "import sluice; print(sluice.__version__, sluice.HAS_IPC_EXT, sluice.HAS_CONTROL_EXT, sluice.HAS_TELEMETRY_EXT)"
```

For CMake-integrated builds, configure the root repository with `-DSLUICE_BUILD_PYTHON=ON`. See [`bindings/python/README.md`](../../bindings/python/README.md) for wheel staging (`bindings/python/stage_sdist.py`) and PEP 803/793 `abi3t` options.

---

## 3. 2-Minute Before/After Demo (`<= 120` Lines)

[`examples/demo_before_after_python.py`](../../examples/demo_before_after_python.py) uses only Python's standard library `asyncio` + `sluice` (no FastAPI/Uvicorn required) and runs offline in `< 2 s`:

```bash
python3 examples/demo_before_after_python.py
```

### What It Compares

1. **Before (unbounded `asyncio.gather`)**: 24 slow streaming tasks (`64 KiB` each) enter simultaneously, spiking in-flight memory to `1,536 KiB` (`6×` the `256 KiB` budget) with zero admission control.
2. **After (`ByteGate` + `AsyncCompletionQueue`)**:
   - `ByteGate(total_bytes=256 KiB, fast_reserve_bytes=64 KiB, max_waiters_total=4, deadline_mode=DeadlineMode.ACTIVE)` caps total in-flight memory strictly at `<= 256 KiB`.
   - Excess slow tasks shed cleanly with `SluiceOverloadedError` / `SluiceDeadlineExceededError` instead of exhausting memory.
   - Fast `64 B` requests acquire immediately from `fast_reserve_bytes`, completing with low P99 latency and `0` rejections.

---

## 4. Minimal `asyncio` + Zero-Copy DLPack Snippets

### Async Admission Control (`AsyncCompletionQueue`)

```python
import asyncio
from sluice import (
    ByteGate, DeadlineMode, Engine, LaneClass,
    SluiceDeadlineExceededError, SluiceOverloadedError,
)
from sluice.asyncio import AsyncCompletionQueue

async def main() -> None:
    with Engine(compute_threads=2) as eng:
        with ByteGate(
            eng,
            total_bytes=256 * 1024,
            fast_reserve_bytes=64 * 1024,
            max_waiters_total=8,
            deadline_mode=DeadlineMode.ACTIVE,
        ) as gate:
            async with AsyncCompletionQueue() as ac:
                try:
                    async with ac.lease(gate, 64, cls=LaneClass.FAST, queue_deadline_ms=100):
                        print("Fast request admitted; used_bytes =", gate.stats()["used_bytes"])
                except (SluiceOverloadedError, SluiceDeadlineExceededError):
                    print("Shed cleanly under overload")

asyncio.run(main())
```

### Zero-Copy Multi-Dimensional DLPack (`SlabBuffer.tensor_view`)

```python
from sluice.ipc import ShmRegion, ShmSlabPool, ipc_slab_required_bytes

# Create an anonymous shared-memory slab pool and expose a 2D float32 tensor view (0 copies):
nbytes = ipc_slab_required_bytes(4096, 8)
with ShmRegion.create_anonymous(nbytes, "sluice_qs_slab") as reg:
    with ShmSlabPool.init(reg, slot_bytes=4096, slot_count=8) as pool:
        buf = pool.try_alloc_owned(length=4 * 8 * 4, owner_id=1)
        assert buf is not None
        view = buf.tensor_view(dtype="float32", shape=(4, 8))
        # Pass `view` directly to `numpy.from_dlpack(view)` or `torch.from_dlpack(view)` — zero copy!
        print("DLPack view:", view.dtype, view.shape, view.strides, view.nbytes)
        buf.release()
```

---

## 5. Next Steps

- **ASGI / FastAPI & Subinterpreters**: [`examples/python_fastapi_backpressure.py`](../../examples/python_fastapi_backpressure.py), [`examples/python_subinterp_shm.py`](../../examples/python_subinterp_shm.py).
- **Full Python Binding Reference**: [`bindings/python/README.md`](../../bindings/python/README.md).
- **Component Selection & Tuning**: [Component Selection Decision Tree](component_selection.md) · [Troubleshooting & Tuning Handbook](troubleshooting.md).
