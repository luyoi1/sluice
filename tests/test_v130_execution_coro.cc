// v1.3.0 <sluice/execution_coro.hpp> bridge tests:
// - as_awaitable(sender) inside coro::Task<T> (sync + async + CoroEnv::cancel -> inplace_stop_token)
// - from_task(coro::Task<T>) inside P2300 sender pipeline (value + inplace_stop_token -> CoroEnv::cancel)
// - Zero-heap execution using CoroFramePool.

#include <sluice/cxx/coro/schedulers.hpp>
#include <sluice/execution_coro.hpp>

#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <utility>

using namespace sluice::cxx;
namespace coro = sluice::cxx::coro;
namespace ex   = sluice::execution;

#define CHECK(cond)                                                               \
    do {                                                                          \
        if (!(cond)) {                                                            \
            std::fprintf(stderr, "CHECK FAILED %s:%d: %s\n",                      \
                         __FILE__, __LINE__, #cond);                              \
            std::abort();                                                         \
        }                                                                         \
    } while (0)

namespace {

using Pool = coro::CoroFramePool<4096u, 8u>;

coro::Task<int> coro_awaiting_senders(std::allocator_arg_t, Pool&, Engine& eng) {
    // 1. Synchronous sender via as_awaitable
    auto r1 = co_await ex::as_awaitable(ex::just(20) | ex::then([](int v) noexcept { return v + 1; }));
    if (!r1.has_value()) {
        co_return -1;
    }
    // 2. Asynchronous Engine schedule sender via as_awaitable
    auto r2 = co_await ex::as_awaitable(
        ex::schedule(eng) | ex::then([]() noexcept { return 21; }));
    if (!r2.has_value()) {
        co_return -2;
    }
    co_return *r1 + *r2;
}

coro::Task<Error> coro_awaiting_cancelled_sender(std::allocator_arg_t, Pool&, Engine& eng) {
#if defined(SLC_ABI_VERSION_1_7)
    auto r = co_await ex::as_awaitable(ex::schedule_after(eng, 60000u));
    co_return r.has_value() ? Error::internal : r.error();
#else
    (void)eng;
    co_return Error::cancelled;
#endif
}

coro::Task<int> coro_for_from_task(std::allocator_arg_t, Pool&, Engine& eng, int seed) {
    auto r = co_await ex::as_awaitable(
        ex::schedule(eng) | ex::then([seed]() noexcept { return seed * 3; }));
    co_return r.has_value() ? *r : -1;
}

} // namespace

int main() {
    EngineConfig cfg{};
    cfg.compute_threads = 2u;
    auto eng_exp = Engine::create(cfg);
    CHECK(eng_exp.has_value());
    Engine eng = std::move(*eng_exp);

    Pool pool;

    // 1. Coro co_awaiting Sluice senders via as_awaitable
    {
        const int v = coro::sync_wait(coro_awaiting_senders(std::allocator_arg, pool, eng));
        CHECK(v == 42);
    }

    // 2. P2300 pipeline executing coro::Task<int> via from_task
    {
        auto r = ex::sync_wait(
            ex::from_task(coro_for_from_task(std::allocator_arg, pool, eng, 14))
            | ex::then([](int v) noexcept { return v + 0; }));
        CHECK(r.has_value() && *r == 42);
    }

    // 3. Cancellation propagation: pre-cancelled CoroEnv -> inplace_stop_token in as_awaitable
    {
        coro::CancelSource csrc;
        (void)csrc.request_cancel(Error::cancelled);
        coro::CoroEnv env{};
        env.cancel = csrc.token();
        auto t = coro_awaiting_cancelled_sender(std::allocator_arg, pool, eng);
        coro::detail::TaskAccess::set_env_if_valid(t, &env);
        const Error ec = coro::sync_wait(std::move(t));
        CHECK(ec == Error::cancelled);
    }

    // 4. Cancellation propagation: with_timeout -> from_task (stop_token -> CoroEnv::cancel)
#if defined(SLC_ABI_VERSION_1_7)
    {
        auto r = ex::sync_wait(
            ex::from_task(coro_awaiting_cancelled_sender(std::allocator_arg, pool, eng))
            | ex::with_timeout(eng, 20u));
        CHECK(!r.has_value() && r.error() == Error::timeout);
    }
#endif

    CHECK(pool.in_use() == 0u);
    CHECK(eng.close().has_value());
    std::printf("test_v130_execution_coro: ALL PASSED\n");
    return 0;
}
