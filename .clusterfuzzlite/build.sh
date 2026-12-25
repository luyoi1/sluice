#!/bin/bash -eu

BUILD_DIR="$WORK/sluice-build"
cmake -S "$SRC/sluice" -B "$BUILD_DIR" -G Ninja \
    -DCMAKE_BUILD_TYPE=RelWithDebInfo \
    -DSLUICE_BUILD_SHARED=OFF \
    -DSLUICE_BUILD_TESTS=OFF \
    -DSLUICE_BUILD_EXAMPLES=OFF \
    -DSLUICE_INSTALL=OFF \
    -DSLUICE_ENABLE_ASSERTS=ON \
    -DSLUICE_BUILD_MODULE_IPC=ON \
    -DCMAKE_C_COMPILER="$CC" \
    -DCMAKE_CXX_COMPILER="$CXX" \
    -DCMAKE_C_FLAGS="$CFLAGS" \
    -DCMAKE_CXX_FLAGS="$CXXFLAGS"
cmake --build "$BUILD_DIR" -j "${CMAKE_BUILD_PARALLEL_LEVEL:-$(nproc)}"

LIB_SLUICE="$BUILD_DIR/libsluice.a"
LIB_SLUICE_IPC="$BUILD_DIR/modules/ipc/libsluice_ipc.a"
CORE_TARGETS=(
    fuzz_ordered_committer
    fuzz_gate_lane
    fuzz_trace_ring
    fuzz_cgroup_topology
    fuzz_abi_negotiation
    fuzz_timer_core
    fuzz_group_core
    fuzz_priority_pool
)

for target in "${CORE_TARGETS[@]}"; do
    src="$SRC/sluice/tests/fuzz/${target}.cc"
    $CXX $CXXFLAGS -std=c++17 -DSLUICE_LIBFUZZER=1 \
        -I"$SRC/sluice/include" \
        -I"$SRC/sluice/src" \
        -I"$SRC/sluice/tests/fuzz" \
        "$src" "$LIB_SLUICE" $LIB_FUZZING_ENGINE -pthread \
        -o "$OUT/$target"
done

$CXX $CXXFLAGS -std=c++20 -DSLUICE_LIBFUZZER=1 \
    -I"$SRC/sluice/include" \
    -I"$SRC/sluice/src" \
    -I"$SRC/sluice/tests/fuzz" \
    -I"$SRC/sluice/modules/telemetry/include" \
    "$SRC/sluice/modules/telemetry/fuzz/fuzz_pftrace_otlp.cc" \
    "$LIB_SLUICE" $LIB_FUZZING_ENGINE -pthread \
    -o "$OUT/fuzz_pftrace_otlp"

$CXX $CXXFLAGS -std=c++20 -fno-exceptions -fno-rtti -DSLUICE_LIBFUZZER=1 \
    -I"$SRC/sluice/include" \
    -I"$SRC/sluice/src" \
    -I"$SRC/sluice/tests/fuzz" \
    -I"$SRC/sluice/modules/net/include" \
    "$SRC/sluice/modules/net/fuzz/fuzz_http_framed_parser.cc" \
    "$LIB_SLUICE" $LIB_FUZZING_ENGINE -pthread \
    -o "$OUT/fuzz_http_framed_parser"

$CXX $CXXFLAGS -std=c++17 -fno-exceptions -fno-rtti -DSLUICE_LIBFUZZER=1 -DSLUICE_IPC_STATIC=1 \
    -I"$SRC/sluice/include" \
    -I"$SRC/sluice/src" \
    -I"$SRC/sluice/tests/fuzz" \
    -I"$SRC/sluice/modules/ipc/include" \
    "$SRC/sluice/modules/ipc/fuzz/fuzz_shm_ring_untrusted.cc" \
    "$LIB_SLUICE_IPC" "$LIB_SLUICE" $LIB_FUZZING_ENGINE -pthread -lrt \
    -o "$OUT/fuzz_shm_ring_untrusted"
