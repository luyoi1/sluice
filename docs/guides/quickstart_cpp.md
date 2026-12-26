# C / C++ 5-Minute Quickstart

Get deterministic memory-budgeted backpressure and Fast/Slow lane isolation running in C++17/20 (or pure C99) with zero third-party runtime dependencies.

---

## 1. 30-Second Target Selection

| Need | Header | CMake Target | Notes |
| :--- | :--- | :--- | :--- |
| **Pure C99 ABI** | `<sluice/sluice_c.h>` | `Sluice::c` | `-std=c99 -Werror` clean, 102 versioned `SLUICE_1.0..1.10` exports |
| **First-Class C++17/20/23** | `<sluice/cxx.hpp>` | `Sluice::cxx` | `-fno-exceptions -fno-rtti` clean; opt-in `<sluice/cxx/exceptions.hpp>` |
| **C++20 Coroutines** | `<sluice/cxx/coro.hpp>` | `Sluice::cxx_coro` | Inline zero-alloc awaiters, `CoroFrameArena`, `CoroScope` |
| **P2300 Senders** | `<sluice/execution.hpp>` | `Sluice::execution` | Zero-alloc senders/receivers + `stdexec` interop |
| **Opt-in System Modules** | `<sluice/{telemetry,micro,net,coro_ext,control,ipc}.hpp>` | `Sluice::{telemetry,micro,net,coro_ext,control,ipc}` | Default `OFF`; enable via `-DSLUICE_BUILD_MODULE_<NAME>=ON` |

For detailed primitive trade-offs (`ByteGate` vs `ResourceLane` vs `OrderedCommitter` vs `Sluice::micro`), see [Component Selection Decision Tree](component_selection.md).

---

## 2. 2-Minute Build & Integration (Source / Offline)

### Option A — Build Directly From a Local Clone

```bash
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release -DSLUICE_BUILD_EXAMPLES=ON
cmake --build build -j 8
ctest --test-dir build -R example_demo_before_after_cpp --output-on-failure
```

To enable optional modules (for example `ipc`, `control`, and `telemetry`), add `-DSLUICE_BUILD_MODULE_IPC=ON -DSLUICE_BUILD_MODULE_CONTROL=ON -DSLUICE_BUILD_MODULE_TELEMETRY=ON`. For C++20 Named Modules (Clang 18+ / Ninja), add `-DSLUICE_BUILD_CXX_MODULES=ON`.

### Option B — Consume via CMake `FetchContent`

```cmake
include(FetchContent)
FetchContent_Declare(
    sluice
    GIT_REPOSITORY https://github.com/luyoi1/sluice.git
    GIT_TAG v1.4.1
)
set(SLUICE_BUILD_TESTS OFF CACHE BOOL "" FORCE)
FetchContent_MakeAvailable(sluice)

add_executable(my_service main.cc)
target_link_libraries(my_service PRIVATE Sluice::cxx)
```

### Option C — Consume an Installed Prefix

```bash
cmake --install build --prefix /opt/sluice
```

```cmake
find_package(Sluice 1.4 CONFIG REQUIRED)
target_link_libraries(my_service PRIVATE Sluice::cxx)
```

Local overlay recipes are also maintained in-repo under [`packaging/vcpkg/`](../../packaging/vcpkg/), [`packaging/conan/`](../../packaging/conan/), [`packaging/homebrew/sluice.rb`](../../packaging/homebrew/sluice.rb), [`MODULE.bazel`](../../MODULE.bazel), and root [`flake.nix`](../../flake.nix).

---

## 3. 2-Minute Before/After Demo (`<= 120` Lines)

[`examples/demo_before_after_cpp.cc`](../../examples/demo_before_after_cpp.cc) compiles with `-std=c++17 -fno-exceptions -fno-rtti` and runs offline in `< 1 s` with zero network sockets:

```bash
./build/example_demo_before_after_cpp
```

### What It Compares

1. **Before (ungated FIFO pool)**: 24 Slow `64 KiB` tasks enter immediately and allocate `1,536 KiB` concurrently across all 4 workers; 24 Fast `64 B` burst requests queue behind them, causing high peak memory and high Fast P99 latency.
2. **After (`Engine` + `ByteGate` `fast_reserve_bytes` + `Priority`)**:
   - `ByteGate` enforces a hard `256 KiB` total budget with `64 KiB` reserved exclusively for `LaneClass::fast`.
   - Slow `64 KiB` tasks are capped at `192 KiB` (`3` concurrent slow leases), preventing memory blow-up and leaving worker headroom.
   - Fast `64 B` requests acquire immediately from `fast_reserve_bytes` and execute at `Priority::p1_compute` / `LaneClass::fast`, cutting Fast P99 latency dramatically while asserting `after_peak <= 256 KiB` and `after_fast_p99 < before_fast_p99`.

---

## 4. Minimal C++17 Zero-Exception Snippet

```cpp
#include <sluice/cxx.hpp>
#include <cstdio>

int main() {
    using namespace sluice::cxx;

    EngineConfig ecfg{};
    ecfg.compute_threads = 4u;
    auto eng = Engine::create(ecfg);
    if (!eng) return 1;

    GateConfig gcfg{};
    gcfg.total_bytes = 256 * 1024;
    gcfg.fast_reserve_bytes = 64 * 1024;
    auto gate = ByteGate::create_ex(*eng, gcfg);
    if (!gate) return 1;

    // Fast request acquires from reserved budget without waiting on slow saturation.
    auto lease = gate->acquire_sync(LaneClass::fast, 64);
    if (!lease) return 1;

    auto st = gate->stats();
    if (st) {
        std::printf("used_bytes=%lld active_leases=%llu\n",
                    static_cast<long long>(st->used_bytes),
                    static_cast<unsigned long long>(st->active_leases));
    }
    lease->reset(); // RAII also releases automatically on scope exit
    return (gate->close() && eng->close()) ? 0 : 1;
}
```

Compile with `-fno-exceptions -fno-rtti -DSLUICE_CXX_FORBID_HEAP_ALLOC=1` to statically forbid any boxed heap allocation in the C++ wrapper layer. If your application prefers exceptions at boundaries, `#include <sluice/cxx/exceptions.hpp>` and unwrap with `.or_throw(...)`.

---

## 5. Next Steps

- **More C/C++ examples**: [`examples/c99_gate_lane_committer.c`](../../examples/c99_gate_lane_committer.c), [`examples/cxx_zero_alloc_cq.cc`](../../examples/cxx_zero_alloc_cq.cc), [`examples/cxx20_coro_pipeline.cc`](../../examples/cxx20_coro_pipeline.cc), [`examples/ai_streaming_gateway_demo.cc`](../../examples/ai_streaming_gateway_demo.cc).
- **Diagnostics & Tuning**: [Troubleshooting & Tuning Handbook](troubleshooting.md).
- **ABI & Formal Invariants**: [Architecture & ABI Stability Guide](../architecture_and_abi_stability.md).
