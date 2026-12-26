class Sluice < Formula
  desc "Deterministic concurrency, hard memory backpressure, and lock-free CQ runtime"
  homepage "https://github.com/luyoi1/sluice"
  url "https://github.com/luyoi1/sluice/archive/refs/tags/v1.4.1.tar.gz"
  # Pending v1.4.1 tag: replace with the exact SHA-256 of the immutable v1.4.1 release tarball when cutting tag v1.4.1 (currently holds the v1.4.0 tarball hash).
  sha256 "8a452b87e2f6fed1ae8d6d8c0b05dc10be1c13fcd3864d9dd7d90555cf38a97e"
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
        assert(slc_ipc_abi_version() >= SLC_IPC_ABI_VERSION_1_1);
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
