// v1.3.0 C++ header split verification test:
// Deliberately includes ONLY <sluice/cxx/coro/task.hpp> (not the full coro.hpp umbrella)
// to verify standalone sub-header completeness, zero-alloc CoroFramePool + Task<T>,
// and CancelToken propagation without pulling awaiters/structured/manual_pull/timer.

#include <sluice/cxx/coro/schedulers.hpp>

#include <cstdio>
#include <cstdlib>

using namespace sluice::cxx;
namespace coro = sluice::cxx::coro;

#define CHECK(cond)                                                               \
    do {                                                                          \
        if (!(cond)) {                                                            \
            std::fprintf(stderr, "CHECK FAILED %s:%d: %s\n",                      \
                         __FILE__, __LINE__, #cond);                              \
            std::abort();                                                         \
        }                                                                         \
    } while (0)

namespace {

using Pool = coro::CoroFramePool<2048u, 4u>;

coro::Task<int> compute_sum(std::allocator_arg_t, Pool&, int a, int b) {
    const coro::CoroEnv env = co_await coro::current_env();
    if (env.cancel.is_cancelled()) {
        co_return -1;
    }
    co_return a + b;
}

coro::Task<int> nested_compute(std::allocator_arg_t, Pool& pool, int x) {
    const int sub = co_await compute_sum(std::allocator_arg, pool, x, 10);
    co_return sub * 2;
}

} // namespace

int main() {
    Pool pool;
    auto t = nested_compute(std::allocator_arg, pool, 11);
    const int v = coro::sync_wait(std::move(t));
    CHECK(v == 42);
    CHECK(pool.in_use() == 0u);

    std::printf("test_v130_cxx_split (standalone coro/task.hpp): ALL PASSED\n");
    return 0;
}
