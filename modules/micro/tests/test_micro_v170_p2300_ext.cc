// v1.7.0 W1-EXEC-SPLIT MicroScheduler P2300 extensions test:
//   - Piped operator| micro_bulk (2-arg via completion scheduler & 3-arg explicit pool)
//   - Per-iteration cooperative cancellation in micro_bulk
//   - Zero-extra-thread schedule_after / schedule_at reusing Core slc-timer thread
//   - Concurrent cancellation stress & thread-count verification (0 extra threads)

#include <sluice/micro/execution_scheduler.hpp>
#include <sluice/execution/combinators.hpp>
#include <sluice/execution/algorithms.hpp>

#include <atomic>
#include <cstdlib>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <thread>
#include <utility>

namespace ex = sluice::execution;
namespace micro = sluice::micro;
using sluice::cxx::Engine;
using sluice::cxx::EngineConfig;
using sluice::cxx::Error;

#define CHECK(cond)                                                               \
    do {                                                                          \
        if (!(cond)) {                                                            \
            std::fprintf(stderr, "CHECK FAILED %s:%d: %s\n",                      \
                         __FILE__, __LINE__, #cond);                              \
            std::abort();                                                         \
        }                                                                         \
    } while (0)

namespace {

#if defined(__linux__)
int read_process_thread_count() noexcept {
    std::FILE* f = std::fopen("/proc/self/status", "r");
    if (f == nullptr) {
        return -1;
    }
    char line[256];
    int threads = -1;
    while (std::fgets(line, sizeof(line), f) != nullptr) {
        if (std::strncmp(line, "Threads:", 8u) == 0) {
            int val = 0;
            if (std::sscanf(line + 8, "%d", &val) == 1) {
                threads = val;
            }
            break;
        }
    }
    std::fclose(f);
    return threads;
}
#endif

struct StopCaptureReceiver {
    using receiver_concept = ex::receiver_t;

    ex::inplace_stop_token tok;
    std::atomic<int>* state; // 0=pending, 1=value, 2=stopped, 3=error
    std::atomic<uint32_t>* thread_ctx_flags = nullptr;

    [[nodiscard]] constexpr auto get_env() const noexcept {
        return ex::prop{ex::get_stop_token, tok};
    }

    void set_value() && noexcept {
        if (thread_ctx_flags != nullptr) {
            thread_ctx_flags->store(slc_thread_context_flags(), std::memory_order_relaxed);
        }
        state->store(1, std::memory_order_release);
    }

    void set_error(Error) && noexcept {
        state->store(3, std::memory_order_release);
    }

    void set_stopped() && noexcept {
        state->store(2, std::memory_order_release);
    }
};

void wait_done(const std::atomic<int>& state) noexcept {
    while (state.load(std::memory_order_acquire) == 0) {
        std::this_thread::yield();
    }
}

void test_piped_micro_bulk(micro::MicroPool& pool) {
    micro::MicroScheduler sched(pool);

    // 1. 2-arg piped micro_bulk extracting MicroPoolRef from MicroScheduler completion env
    constexpr std::size_t kN = 1024u;
    std::atomic<uint64_t> sum{0u};
    auto r1 = ex::sync_wait(
        sched.schedule() |
        micro::micro_bulk<4u>(kN, [&sum](std::size_t idx) noexcept {
            sum.fetch_add(static_cast<uint64_t>(idx + 1u), std::memory_order_relaxed);
        }));
    CHECK(r1.has_value());
    CHECK(sum.load(std::memory_order_relaxed) == (kN * (kN + 1u)) / 2u);

    // 2. 3-arg explicit-pool piped micro_bulk with value forwarding from upstream just(10)
    std::atomic<uint64_t> weighted{0u};
    auto r2 = ex::sync_wait(
        ex::just(10) |
        micro::micro_bulk<4u>(pool.ref(), 100u, [&weighted](std::size_t idx, int mult) noexcept {
            weighted.fetch_add(static_cast<uint64_t>(idx) * static_cast<uint64_t>(mult),
                               std::memory_order_relaxed);
        }));
    CHECK(r2.has_value() && *r2 == 10);
    CHECK(weighted.load(std::memory_order_relaxed) == 4950u * 10u);

    // 3. Existing 3-arg standalone micro_bulk 100% compatibility + shape == 0
    std::atomic<std::size_t> count{0u};
    auto r3 = ex::sync_wait(micro::micro_bulk<4u>(pool.ref(), 64u, [&count](std::size_t) noexcept {
        count.fetch_add(1u, std::memory_order_relaxed);
    }));
    CHECK(r3.has_value());
    CHECK(count.load(std::memory_order_relaxed) == 64u);

    auto r4 = ex::sync_wait(
        sched.schedule() |
        micro::micro_bulk<4u>(0u, [&count](std::size_t) noexcept {
            count.fetch_add(1u, std::memory_order_relaxed);
        }));
    CHECK(r4.has_value());
    CHECK(count.load(std::memory_order_relaxed) == 64u);
}

void test_micro_bulk_cooperative_cancel(micro::MicroPool& pool) {
    // 1. Mid-shard cooperative cancellation on 3-arg micro_bulk
    {
        ex::inplace_stop_source src;
        std::atomic<std::size_t> executed{0u};
        std::atomic<int> state{0};
        constexpr std::size_t kHuge = 200000u;

        auto sndr = micro::micro_bulk<4u>(pool.ref(), kHuge, [&src, &executed](std::size_t) noexcept {
            const std::size_t n = executed.fetch_add(1u, std::memory_order_relaxed) + 1u;
            if (n >= 64u) {
                (void)src.request_stop();
            }
        });
        auto op = ex::connect(std::move(sndr), StopCaptureReceiver{src.get_token(), &state});
        ex::start(op);
        wait_done(state);
        CHECK(state.load(std::memory_order_acquire) == 2); // set_stopped
        CHECK(executed.load(std::memory_order_relaxed) < kHuge / 4u);
    }

    // 2. Mid-shard cooperative cancellation on piped 2-arg micro_bulk
    {
        micro::MicroScheduler sched(pool);
        ex::inplace_stop_source src;
        std::atomic<std::size_t> executed{0u};
        std::atomic<int> state{0};
        constexpr std::size_t kHuge = 200000u;

        auto sndr = sched.schedule() |
                    micro::micro_bulk<4u>(kHuge, [&src, &executed](std::size_t) noexcept {
                        const std::size_t n = executed.fetch_add(1u, std::memory_order_relaxed) + 1u;
                        if (n >= 64u) {
                            (void)src.request_stop();
                        }
                    });
        auto op = ex::connect(std::move(sndr), StopCaptureReceiver{src.get_token(), &state});
        ex::start(op);
        wait_done(state);
        CHECK(state.load(std::memory_order_acquire) == 2); // set_stopped
        CHECK(executed.load(std::memory_order_relaxed) < kHuge / 4u);
    }

    // 3. Pre-cancelled stop token executes 0 iterations
    {
        ex::inplace_stop_source src;
        (void)src.request_stop();
        std::atomic<std::size_t> executed{0u};
        std::atomic<int> state{0};

        auto sndr = micro::micro_bulk<4u>(pool.ref(), 1024u, [&executed](std::size_t) noexcept {
            executed.fetch_add(1u, std::memory_order_relaxed);
        });
        auto op = ex::connect(std::move(sndr), StopCaptureReceiver{src.get_token(), &state});
        ex::start(op);
        wait_done(state);
        CHECK(state.load(std::memory_order_acquire) == 2);
        CHECK(executed.load(std::memory_order_relaxed) == 0u);
    }
}

void test_schedule_after_at_zero_extra_threads(micro::MicroPool& pool, Engine& eng) {
    micro::MicroScheduler sched(pool);

    // Warm up timer thread once so slc-timer is already running before thread-count baseline
    {
        auto warm = ex::sync_wait(sched.schedule_after(eng.ref(), 1u));
        CHECK(warm.has_value());
    }

#if defined(__linux__)
    const int threads_before = read_process_thread_count();
    CHECK(threads_before > 0);
#endif

    // 1. schedule_after completes on MicroPool worker (NOT slc-timer, NOT Core Engine worker)
    {
        ex::inplace_stop_source src;
        std::atomic<int> state{0};
        std::atomic<uint32_t> ctx_flags{0xFFFFFFFFu};
        auto op = ex::connect(
            sched.schedule_after(eng.ref(), 2u),
            StopCaptureReceiver{src.get_token(), &state, &ctx_flags});
        ex::start(op);
        wait_done(state);
        CHECK(state.load(std::memory_order_acquire) == 1);
        CHECK(ctx_flags.load(std::memory_order_relaxed) == 0u);
    }

    // 2. delay_ms == 0 fast path still completes cleanly on MicroPool worker
    {
        ex::inplace_stop_source src;
        std::atomic<int> state{0};
        std::atomic<uint32_t> ctx_flags{0xFFFFFFFFu};
        auto op = ex::connect(
            sched.schedule_after(eng.ref(), 0u),
            StopCaptureReceiver{src.get_token(), &state, &ctx_flags});
        ex::start(op);
        wait_done(state);
        CHECK(state.load(std::memory_order_acquire) == 1);
        CHECK(ctx_flags.load(std::memory_order_relaxed) == 0u);
    }

    // 3. schedule_at absolute deadline (now + 3 ms)
    {
        const uint64_t now_ns = slc_monotonic_now_ns();
        auto r = ex::sync_wait(sched.schedule_at(eng.ref(), now_ns + 3'000'000ull));
        CHECK(r.has_value());
    }

    // 4. schedule_after chained directly into piped 2-arg micro_bulk
    {
        std::atomic<std::size_t> done_items{0u};
        auto r = ex::sync_wait(
            sched.schedule_after(eng.ref(), 1u) |
            micro::micro_bulk<4u>(128u, [&done_items](std::size_t) noexcept {
                done_items.fetch_add(1u, std::memory_order_relaxed);
            }));
        CHECK(r.has_value());
        CHECK(done_items.load(std::memory_order_relaxed) == 128u);
    }

    // 5. Concurrent cancellation stress (100 rounds, racing timer fire & request_stop)
    for (int i = 0; i < 100; ++i) {
        ex::inplace_stop_source src;
        std::atomic<int> state{0};
        const uint64_t delay_ms = (i % 3 == 0) ? 1u : 200u;
        auto op = ex::connect(
            sched.schedule_after(eng.ref(), delay_ms),
            StopCaptureReceiver{src.get_token(), &state});
        std::thread canceller([&src, i]() noexcept {
            if ((i % 4) == 1) {
                std::this_thread::yield();
            }
            (void)src.request_stop();
        });
        ex::start(op);
        wait_done(state);
        canceller.join();
        const int s = state.load(std::memory_order_acquire);
        CHECK(s == 1 || s == 2); // value or stopped; never error
    }

#if defined(__linux__)
    const int threads_after = read_process_thread_count();
    CHECK(threads_after == threads_before);
#endif
}

} // namespace

int main() {
    micro::MicroPoolConfig mcfg{};
    mcfg.worker_count = 2u;
    auto pool_exp = micro::MicroPool::create(mcfg);
    CHECK(pool_exp.has_value());
    micro::MicroPool pool = std::move(*pool_exp);

    EngineConfig ecfg{};
    ecfg.compute_threads = 1u;
    auto eng_exp = Engine::create(ecfg);
    CHECK(eng_exp.has_value());
    Engine eng = std::move(*eng_exp);

    test_piped_micro_bulk(pool);
    test_micro_bulk_cooperative_cancel(pool);
    test_schedule_after_at_zero_extra_threads(pool, eng);

    CHECK(pool.drain().has_value());
    std::puts("PASS: test_micro_v170_p2300_ext");
    return 0;
}
