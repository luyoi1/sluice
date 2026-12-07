#include <sluice/cxx/coro_exceptions.hpp>

#include <cstdio>
#include <cstdlib>
#include <memory>

using namespace sluice::cxx;
using namespace sluice::cxx::coro;

namespace {

using Pool = CoroFramePool<2048u, 4u>;

// P3-02 positive control: ThrowingTask<int> WITH (std::allocator_arg_t, Pool&) compiles and runs
// cleanly under exceptions-enabled + SLUICE_CXX_FORBID_HEAP_ALLOC=1.
ThrowingTask<int> pooled_throwing_task(std::allocator_arg_t, Pool&, int x) {
    co_return x + 1;
}

} // namespace

int main() {
    Pool pool;
    const int v = coro::sync_wait(pooled_throwing_task(std::allocator_arg, pool, 41));
    if (v != 42 || pool.in_use() != 0u) {
        std::fprintf(stderr, "forbid_heap_throwing_pos failed: v=%d in_use=%zu\n", v, pool.in_use());
        std::abort();
    }
    std::printf("test_cxx_coro_forbid_heap_throwing_pos passed\n");
    return 0;
}
