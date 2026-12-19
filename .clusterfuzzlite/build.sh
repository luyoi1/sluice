#!/bin/bash -eu

BUILD_DIR="$WORK/sluice-build"
cmake -S "$SRC/sluice" -B "$BUILD_DIR" -G Ninja \
    -DCMAKE_BUILD_TYPE=RelWithDebInfo \
    -DSLUICE_BUILD_SHARED=OFF \
    -DSLUICE_BUILD_TESTS=OFF \
    -DSLUICE_BUILD_EXAMPLES=OFF \
    -DSLUICE_INSTALL=OFF \
    -DSLUICE_ENABLE_ASSERTS=ON \
    -DCMAKE_C_COMPILER="$CC" \
    -DCMAKE_CXX_COMPILER="$CXX" \
    -DCMAKE_C_FLAGS="$CFLAGS" \
    -DCMAKE_CXX_FLAGS="$CXXFLAGS"
cmake --build "$BUILD_DIR" -j "$(nproc)"

LIB_SLUICE="$BUILD_DIR/libsluice.a"
TARGETS=(
    fuzz_ordered_committer
    fuzz_gate_lane
    fuzz_trace_ring
    fuzz_cgroup_topology
)

for target in "${TARGETS[@]}"; do
    src="$SRC/sluice/tests/fuzz/${target}.cc"
    $CXX $CXXFLAGS -std=c++17 -DSLUICE_LIBFUZZER=1 \
        -I"$SRC/sluice/include" \
        -I"$SRC/sluice/src" \
        -I"$SRC/sluice/tests/fuzz" \
        "$src" "$LIB_SLUICE" $LIB_FUZZING_ENGINE -pthread \
        -o "$OUT/$target"
done
