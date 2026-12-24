# Sluice Python Binding (`bindings/python`)

Zero-dependency pure C11 CPython C-API extension (`_sluice_ext`) wrapping Sluice's
C99 ABI (`SLUICE_1.0..1.8`), plus an `asyncio` `CompletionQueue` bridge and
`TraceRing` JSONL helper compatible with `tools/sluice_trace_analyze.py`.

## Requirements

- Python 3.10+ (supports PEP 489 multi-phase init, subinterpreters, and 3.13t/3.14t
  free-threaded builds via `Py_MOD_GIL_NOT_USED` and atomic handle guards).
- CMake 3.20+, C11 compiler (Clang, GCC, or MSVC).
- Zero external Python dependencies (stdlib only).

## Build & Test

### Standalone (against an existing `build/libsluice`)

```bash
cmake -S bindings/python -B build_py -G Ninja \
    -DCMAKE_BUILD_TYPE=Release \
    -DSLUICE_ROOT=/path/to/sluice \
    -DSLUICE_LIB_DIR=/path/to/sluice/build
cmake --build build_py -j 8
ctest --test-dir build_py --output-on-failure
```

### In-tree (when wired with `SLUICE_BUILD_PYTHON=ON`)

```bash
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release -DSLUICE_BUILD_PYTHON=ON
cmake --build build --target _sluice_ext -j 8
ctest --test-dir build -L binding_python --output-on-failure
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
