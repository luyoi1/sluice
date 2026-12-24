# Contributing to Sluice

Thank you for your interest in contributing to **Sluice**! Sluice is a zero-dependency, deterministic concurrency and admission-control runtime built around strict ABI, zero-allocation, and formal verification guarantees.

## Engineering Invariants

All contributions must preserve the following core invariants:

1. **Zero third-party runtime dependencies**: Core (`libsluice`) and all opt-in modules (`telemetry`, `micro`, `net`, `coro_ext`, `control`) link solely against standard OS/C++ libraries. Optional adapters (`Sluice::asio`) and language bindings (`bindings/python`, `bindings/rust`) remain opt-in (`OFF` by default) and link strictly against the public C99 ABI (`Sluice::c`).
2. **Strict forward ABI stability (`SLUICE_1.0..1.8`)**:
   - Never modify or remove published `SLUICE_1.0..1.8` function signatures, struct layouts, or semantics.
   - Any new C99 API must be strictly additive under a new ELF version node in `cmake/sluice.lds`, synchronized across `cmake/exports_whitelist.txt`, `cmake/sluice.def`, `include/sluice/sluice_c.h`, `tests/test_abi_layout_golden.c`, and frozen ABI compatibility tests.
   - Zero `SLUICE_1.0` symbol-version creep for legacy `<sluice/sluice.hpp>`, `<sluice/cxx.hpp>`, and `<sluice/asio.hpp>` paths.
3. **Exception-free / RTTI-free / Zero-allocation hot paths**:
   - Core C++ headers (`include/sluice/cxx/*.hpp`, `include/sluice/execution.hpp`) and opt-in modules must compile cleanly under `-fno-exceptions -fno-rtti -Wall -Wextra -Wpedantic -Werror` and `-DSLUICE_CXX_FORBID_HEAP_ALLOC=1`.
   - Public headers in `modules/net/include/` must stay 100% free of OS headers (`<sys/socket.h>`, `<winsock2.h>`, `<windows.h>`, etc.).
4. **Universal Non-Blocking Callback Law & `fork()` safety**:
   - Never perform blocking waits, destroy calls, or Python/Rust runtime callbacks inside Sluice `wake_fn`, `TimerHeap`, or worker callbacks.

## Local Development & Verification

### Core Build & Tests

```bash
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release -DSLUICE_BUILD_EXAMPLES=ON
cmake --build build -j
ctest --test-dir build --output-on-failure
```

### Opt-In Modules & Language Bindings

```bash
cmake -S . -B build-all -G Ninja -DCMAKE_BUILD_TYPE=Release \
  -DSLUICE_BUILD_MODULE_TELEMETRY=ON \
  -DSLUICE_BUILD_MODULE_MICRO=ON \
  -DSLUICE_BUILD_MODULE_NET=ON \
  -DSLUICE_BUILD_MODULE_CORO_EXT=ON \
  -DSLUICE_BUILD_MODULE_CONTROL=ON \
  -DSLUICE_BUILD_PYTHON=ON
cmake --build build-all -j
ctest --test-dir build-all --output-on-failure

# Rust workspace (requires Rust >= 1.77)
SLUICE_LIB_DIR="$(pwd)/build-all" cargo test --manifest-path bindings/rust/Cargo.toml --features tokio
cargo test --manifest-path bindings/rust/Cargo.toml --features vendored
```

### Required Hygiene, ABI & Formal Checks

Before opening a PR, run the checks relevant to your change:

```bash
# ABI & symbol audit (Linux shared build)
bash tests/scripts/audit_symbols.sh build/libsluice.so.1 cmake/exports_whitelist.txt
bash tests/scripts/test_abi_1_0_compat.sh build/libsluice.so.1
bash tests/scripts/check_abidiff.sh build/libsluice.so.1

# Header DAG, doc metrics & repo hygiene
python3 tests/scripts/check_cxx_includes.py
python3 tests/scripts/hygiene_scan.py
python3 tests/scripts/check_doc_metrics.py --self-test && python3 tests/scripts/check_doc_metrics.py

# Formal BFS checkers (run any checker touched by your state-machine change + --self-test)
python3 formal/check_committer_lifecycle.py && python3 formal/check_committer_lifecycle.py --self-test
```

## Pull Request Process

1. Fork the repository and create a topic branch from `main`.
2. Keep commits focused and descriptive; do not commit build artifacts (`build/`, `target/`, `*.o`, `*.so`).
3. Include unit/regression tests covering new behavior and edge cases (and update formal BFS models if modifying concurrent state machines).
4. Fill out the Pull Request template with verification evidence.

## Code of Conduct

All contributors are expected to abide by our [Code of Conduct](CODE_OF_CONDUCT.md).
