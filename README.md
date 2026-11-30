# Sluice

**Sluice** is a zero-dependency C99 black-box thread-pool and deterministic concurrency library (`libsluice`), paired with a header-only C++17/20 RAII wrapper (`sluice/sluice.hpp`) and an optional header-only Standalone Asio executor/coroutine adapter (`sluice/asio.hpp`).

## Key Capabilities

- **Cgroup-aware fixed-stack worker pool**: Auto-detects concurrency via `min(sched_getaffinity, cgroup cpu.max ancestor chain)` and runs workers with configurable large stacks (default 8 MiB, page-aligned with >=64 KiB guard pages) and fork generation protection.
- **Intrusive priority & fast/slow scheduling**: `P0_Egress > P1_Compute > P2_Ingress` with Fast/Slow weighted deficit scheduling and epoch aging.
- **Aligned reusable worker slots (`WorkerSlot`)**: `alignas(128)` per-worker scratch workspaces with runtime `type_tag` checks, engine-isolated POD TLS, and ASan region poisoning outside borrow scopes.
- **Structured `TaskGroup`**: Monotonic `Open -> Sealed -> Drained` lifecycle, suffix pruning cancellation, and `MinOrdinalError` tracking.
- **Three-layer public headers**:
  - `sluice/sluice_c.h`: Pure C99 ABI (`-std=c99 -Werror` clean, zero STL/Asio).
  - `sluice/sluice.hpp`: Zero-dependency C++17/20 RAII wrappers.
  - `sluice/asio.hpp`: Optional header-only Standalone Asio adapter.

## Build & Test

```bash
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build build -j 6
ctest --test-dir build --output-on-failure
```

To enable Standalone Asio executor tests:

```bash
cmake -S . -B build -G Ninja -DSLUICE_BUILD_ASIO_TESTS=ON -DCMAKE_PREFIX_PATH=/path/to/asio_prefix
cmake --build build -j 6
ctest --test-dir build --output-on-failure
```

## License

MIT License. See [LICENSE](LICENSE).
