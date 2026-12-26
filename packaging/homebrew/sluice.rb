class Sluice < Formula
  desc "Deterministic concurrency, hard memory backpressure, and lock-free CQ runtime"
  homepage "https://github.com/luyoi1/sluice"
  url "https://github.com/luyoi1/sluice/archive/refs/tags/v1.6.0.tar.gz"
  # Pending v1.6.0 tag: replace with the exact SHA-256 of the immutable v1.6.0 release tarball when cutting tag v1.6.0 (currently holds the v1.5.0 tarball hash).
  sha256 "28ccbfc6759f9bca3b8d08d9924571cb48d349e40ed4a79ff87a8b62739dfecf"
  license "MIT"
  head "https://github.com/luyoi1/sluice.git", branch: "main"

  depends_on "cmake" => :build
  depends_on "ninja" => :build

  def install
    args = %W[
      -G Ninja
      -DSLUICE_BUILD_SHARED=ON
      -DSLUICE_BUILD_TESTS=OFF
      -DSLUICE_BUILD_EXAMPLES=OFF
      -DSLUICE_BUILD_BENCHMARKS=OFF
      -DSLUICE_ENABLE_TEST_HOOKS=OFF
      -DSLUICE_INSTALL=ON
      -DSLUICE_BUILD_MODULE_TELEMETRY=ON
      -DSLUICE_BUILD_MODULE_MICRO=ON
      -DSLUICE_BUILD_MODULE_NET=ON
      -DSLUICE_BUILD_MODULE_CORO_EXT=ON
      -DSLUICE_BUILD_MODULE_CONTROL=ON
      -DSLUICE_BUILD_MODULE_IPC=ON
    ]

    system "cmake", "-S", ".", "-B", "build", *args, *std_cmake_args
    system "cmake", "--build", "build"
    system "cmake", "--install", "build"
  end

  test do
    (testpath/"smoke.c").write <<~EOS
      #include <sluice/sluice_c.h>
      #include <sluice/ipc/ipc_c.h>
      #include <assert.h>

      int main(void) {
        assert(slc_abi_version() >= SLC_ABI_VERSION_1_10);
        assert(slc_ipc_abi_version() >= SLC_IPC_ABI_VERSION_1_2);
        return 0;
      }
    EOS

    system ENV.cc, "smoke.c",
           "-I#{include}",
           "-L#{lib}",
           "-lsluice",
           "-lsluice_ipc",
           "-o", "smoke"
    system "./smoke"
  end
end
