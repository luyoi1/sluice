// v1.3.0 modules/coro_ext test suite:
//   - stream_ops.hpp: DriverFrameBytes, operator|, batch_with_timeout, timeout_each,
//                     true concurrent buffered_ordered<MaxInflight> & buffer_unordered<MaxInflight>,
//                     merge
//   - resilience.hpp: with_circuit_breaker, retry_with_backoff, true 2-way hedged (allow + deny)
//   - bridges/: committer_branch.hpp, net_branch.hpp, ipc_branch.hpp (SelectBranchTraits)

#include <array>
#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <utility>

#include <sluice/coro_ext.hpp>
#include <sluice/coro_ext/bridges/committer_branch.hpp>
#include <sluice/coro_ext/bridges/ipc_branch.hpp>
#include <sluice/coro_ext/bridges/net_branch.hpp>

using namespace sluice::cxx;
using namespace sluice::cxx::coro;
using namespace sluice::coro_ext;

namespace {

int g_failures = 0;

#define CHECK(expr)                                                              \
    do {                                                                         \
        if (!(expr)) {                                                           \
            std::fprintf(stderr, "FAIL %s:%d: %s\n", __FILE__, __LINE__, #expr); \
            ++g_failures;                                                        \
        }                                                                        \
    } while (0)

using TestPool = CoroFramePool<65536u, 32u>;

struct MockCounterStream {
    using value_type = int;
    int cur = 0;
    int end = 0;

    struct NextAwaiter {
        MockCounterStream* owner = nullptr;
        [[nodiscard]] bool await_ready() const noexcept { return true; }
        void await_suspend(std::coroutine_handle<>) const noexcept {}
        [[nodiscard]] PullResult<int> await_resume() noexcept {
            if (owner->cur >= owner->end) {
                return PullResult<int>::from_end();
            }
            return PullResult<int>::from_item(owner->cur++);
        }
    };

    [[nodiscard]] NextAwaiter next() noexcept { return NextAwaiter{this}; }
};

Task<int> delayed_concurrent_task(
    std::allocator_arg_t,
    TestPool&,
    EngineScheduler sched,
    int item,
    uint64_t delay_ms,
    std::atomic<int>* cur_inflight,
    std::atomic<int>* peak_inflight) noexcept {
    const int now = cur_inflight->fetch_add(1, std::memory_order_acq_rel) + 1;
    int prev = peak_inflight->load(std::memory_order_acquire);
    while (now > prev &&
           !peak_inflight->compare_exchange_weak(
               prev, now, std::memory_order_acq_rel, std::memory_order_acquire)) {}
    const auto& env = co_await current_env();
    (void)co_await sleep_for(sched, delay_ms, env.cancel);
    cur_inflight->fetch_sub(1, std::memory_order_acq_rel);
    co_return item * 10;
}

void test_pipe_and_concurrent_buffered_and_merge() {
    auto pool = std::make_unique<TestPool>();
    EngineConfig ecfg{};
    ecfg.compute_threads = 4u;
    auto eng_res = Engine::create(ecfg);
    CHECK(static_cast<bool>(eng_res));
    auto& eng = *eng_res;
    EngineScheduler sched{eng.native_handle()};

    auto driver = [&](std::allocator_arg_t, TestPool&) -> Task<Status> {
        // 1) operator| pipe: take + filter + transform
        {
            MockCounterStream src{0, 10};
            auto s1 = src | pipe::take(6u);
            auto s2 = s1 | pipe::filter([](const int& v) noexcept { return (v % 2) == 0; });
            auto s3 = s2 | pipe::transform([](int v) noexcept { return v * 10; });

            int sum = 0;
            int cnt = 0;
            for (;;) {
                auto r = co_await s3.next();
                if (!r.has_item()) {
                    CHECK(r.is_end());
                    break;
                }
                sum += r.value();
                ++cnt;
            }
            CHECK(cnt == 3);
            CHECK(sum == 60);
        }

        // 2) True concurrent buffered_ordered<2>: item 0 sleeps 45ms, item 1 sleeps 2ms
        //    -> peak concurrency == 2, delivered strictly in order [0, 10]
        {
            std::atomic<int> cur{0};
            std::atomic<int> peak{0};
            MockCounterStream src{0, 2};
            auto bs = buffered_ordered<2u>(
                src,
                [&](int v) noexcept {
                    const uint64_t ms = (v == 0) ? 45u : 2u;
                    return delayed_concurrent_task(
                        std::allocator_arg, *pool, sched, v, ms, &cur, &peak);
                },
                sched);

            auto r0 = co_await bs.next();
            auto r1 = co_await bs.next();
            auto r2 = co_await bs.next();
            CHECK(r0.has_item() && r0.value() == 0);
            CHECK(r1.has_item() && r1.value() == 10);
            CHECK(r2.is_end());
            CHECK(peak.load(std::memory_order_acquire) == 2);
        }

        // 3) True concurrent buffer_unordered<2>: item 0 sleeps 60ms, item 1 sleeps 2ms
        //    -> peak concurrency == 2, fast item 1 delivered FIRST [10, 0]
        {
            std::atomic<int> cur{0};
            std::atomic<int> peak{0};
            MockCounterStream src{0, 2};
            auto bu = buffer_unordered<2u>(
                src,
                [&](int v) noexcept {
                    const uint64_t ms = (v == 0) ? 60u : 2u;
                    return delayed_concurrent_task(
                        std::allocator_arg, *pool, sched, v, ms, &cur, &peak);
                },
                sched);

            auto r0 = co_await bu.next();
            auto r1 = co_await bu.next();
            auto r2 = co_await bu.next();
            CHECK(r0.has_item() && r0.value() == 10);
            CHECK(r1.has_item() && r1.value() == 0);
            CHECK(r2.is_end());
            CHECK(peak.load(std::memory_order_acquire) == 2);
        }

        // 4) merge(a, b)
        {
            MockCounterStream a{0, 3};
            MockCounterStream b{10, 13};
            auto m = merge(a, b);
            int sum = 0;
            int cnt = 0;
            for (;;) {
                auto r = co_await m.next();
                if (!r.has_item()) {
                    CHECK(r.is_end());
                    break;
                }
                sum += r.value();
                ++cnt;
            }
            CHECK(cnt == 6);
            CHECK(sum == 36);
        }

        // 5) RB-EXT-2 regression: explicit sched + external with_timeout cancellation
        //    must bridge parent_env_->cancel -> pool_cancel_, cancel in-flight tasks,
        //    drain cleanly without busy-spin livelock or UAF.
        {
            std::atomic<int> cancelled_children{0};
            auto slow_pull = [&](std::allocator_arg_t, TestPool&) -> Task<int> {
                MockCounterStream src{0, 4};
                auto bs = buffered_ordered<2u>(
                    src,
                    [&](int v) noexcept -> Task<int> {
                        auto child = [](std::allocator_arg_t, TestPool&, EngineScheduler s,
                                        int val, std::atomic<int>* cc) noexcept -> Task<int> {
                            const auto& env = co_await current_env();
                            const Status st = co_await sleep_for(s, 5000u, env.cancel);
                            if (!st) {
                                cc->fetch_add(1, std::memory_order_acq_rel);
                                co_return -1;
                            }
                            co_return val;
                        };
                        return child(std::allocator_arg, *pool, sched, v, &cancelled_children);
                    },
                    sched);
                auto r = co_await bs.next();
                co_return r.has_item() ? r.value() : -2;
            };
            auto timed = co_await with_timeout(
                slow_pull(std::allocator_arg, *pool), eng.ref(), 25u);
            CHECK(!timed.has_value() && timed.error() == Error::timeout);
            CHECK(cancelled_children.load(std::memory_order_acquire) >= 1);
        }

        co_return Status::ok();
    };

    const Status st = sync_wait(driver(std::allocator_arg, *pool));
    CHECK(static_cast<bool>(st));

    // 6) RB-EXT-2 regression: 1-worker Engine early break + co_await bs.close()
    //    respects Non-Blocking Worker Law (zero deadlock on worker thread).
    //    Engine lives on main thread outside any worker coroutine.
    {
        EngineConfig e1cfg{};
        e1cfg.compute_threads = 1u;
        auto eng1 = Engine::create(e1cfg);
        CHECK(static_cast<bool>(eng1));
        EngineScheduler sched1{eng1->native_handle()};

        auto on_worker = [&](std::allocator_arg_t, TestPool&) -> Task<Status> {
            const Status sr = co_await schedule_on(sched1);
            CHECK(static_cast<bool>(sr));
            MockCounterStream src{0, 4};
            std::atomic<int> cur{0};
            std::atomic<int> peak{0};
            auto bs = buffered_ordered<2u>(
                src,
                [&](int v) noexcept {
                    const uint64_t ms = (v == 0) ? 1u : 5000u;
                    return delayed_concurrent_task(
                        std::allocator_arg, *pool, sched1, v, ms, &cur, &peak);
                },
                sched1);
            // Pull item 0 while item 1 (5000ms) is in-flight, then abort early via non-blocking close()
            auto r0 = co_await bs.next();
            CHECK(r0.has_item() && r0.value() == 0);
            co_await bs.close();
            co_return Status::ok();
        };
        const Status st1 = sync_wait(on_worker(std::allocator_arg, *pool));
        CHECK(static_cast<bool>(st1));
    }
}

struct MockBreaker {
    struct Permit {
        bool ok = true;
        [[nodiscard]] bool allowed() const noexcept { return ok; }
    };
    bool allow_next = true;
    int successes = 0;
    int failures = 0;

    [[nodiscard]] Permit try_acquire(uint64_t) noexcept { return Permit{allow_next}; }
    void on_success(Permit, uint64_t) noexcept { ++successes; }
    void on_failure(Permit, uint64_t) noexcept { ++failures; }
};

struct MockBackoff {
    [[nodiscard]] uint64_t next_delay_ns(uint32_t, uint64_t) noexcept { return 1'000'000ULL; }
};

struct MockHedgeCtrl {
    bool allow_hedge = true;
    uint64_t delay_ns = 15'000'000ULL;
    std::atomic<int> primaries{0};
    std::atomic<int> hedges_checked{0};
    void record_primary(uint64_t) noexcept { primaries.fetch_add(1, std::memory_order_relaxed); }
    [[nodiscard]] bool try_acquire_hedge(uint64_t) noexcept {
        hedges_checked.fetch_add(1, std::memory_order_relaxed);
        return allow_hedge;
    }
    [[nodiscard]] uint64_t hedge_delay_ns() const noexcept { return delay_ns; }
};

Task<Expected<int, Error>> ok_val_task(std::allocator_arg_t, TestPool&, int v) noexcept {
    co_return v;
}

Task<Expected<int, Error>> fail_then_ok_task(
    std::allocator_arg_t, TestPool&, int* attempts) noexcept {
    ++(*attempts);
    if (*attempts < 2) {
        co_return Error::busy;
    }
    co_return 99;
}

Task<Expected<int, Error>> hedged_probe_task(
    std::allocator_arg_t,
    TestPool&,
    EngineScheduler sched,
    int call_id,
    uint64_t delay_ms,
    std::atomic<bool>* primary_cancelled) noexcept {
    const auto& env = co_await current_env();
    const Status st = co_await sleep_for(sched, delay_ms, env.cancel);
    if (!st) {
        if (call_id == 1 && primary_cancelled != nullptr) {
            primary_cancelled->store(true, std::memory_order_release);
        }
        co_return st.error();
    }
    co_return call_id * 100;
}

void test_resilience_combinators() {
    auto pool = std::make_unique<TestPool>();
    EngineConfig ecfg{};
    ecfg.compute_threads = 4u;
    auto eng_res = Engine::create(ecfg);
    CHECK(static_cast<bool>(eng_res));
    auto& eng = *eng_res;
    EngineScheduler sched{eng.native_handle()};

    auto driver = [&](std::allocator_arg_t, TestPool&) -> Task<Status> {
        // 1) with_circuit_breaker
        MockBreaker brk{};
        auto r_ok = co_await with_circuit_breaker(
            std::allocator_arg, *pool, brk, [&]() noexcept {
                return ok_val_task(std::allocator_arg, *pool, 7);
            });
        CHECK(r_ok.has_value() && *r_ok == 7);
        CHECK(brk.successes == 1 && brk.failures == 0);

        brk.allow_next = false;
        auto r_open = co_await with_circuit_breaker(
            std::allocator_arg, *pool, brk, [&]() noexcept {
                return ok_val_task(std::allocator_arg, *pool, 7);
            });
        CHECK(!r_open.has_value() && r_open.error() == Error::overloaded);

        // 2) retry_with_backoff
        MockBackoff bo{};
        int attempts = 0;
        auto r_retry = co_await retry_with_backoff(
            std::allocator_arg, *pool, bo, sched, 3u,
            [&]() noexcept { return fail_then_ok_task(std::allocator_arg, *pool, &attempts); },
            [](const Expected<int, Error>& r) noexcept { return !r.has_value(); });
        CHECK(r_retry.has_value() && *r_retry == 99);
        CHECK(attempts == 2);

        // 3a) hedged (slow primary=150ms, delay=10ms, budget ALLOWED -> backup=2ms wins, calls==2)
        {
            MockHedgeCtrl hc{};
            hc.allow_hedge = true;
            hc.delay_ns = 10'000'000ULL;
            std::atomic<int> calls{0};
            auto r_allow = co_await hedged(
                std::allocator_arg, *pool, hc, sched, [&]() noexcept {
                    const int id = calls.fetch_add(1, std::memory_order_acq_rel) + 1;
                    const uint64_t ms = (id == 1) ? 150u : 2u;
                    return hedged_probe_task(
                        std::allocator_arg, *pool, sched, id, ms, nullptr);
                });
            CHECK(r_allow.has_value() && *r_allow == 200);
            CHECK(calls.load(std::memory_order_acquire) == 2);
            CHECK(hc.primaries.load() == 1 && hc.hedges_checked.load() == 1);
        }

        // 3b) hedged (slow primary=40ms, delay=10ms, budget REJECTED -> primary finishes, calls==1, NOT cancelled!)
        {
            MockHedgeCtrl hc{};
            hc.allow_hedge = false;
            hc.delay_ns = 10'000'000ULL;
            std::atomic<int> calls{0};
            std::atomic<bool> primary_cancelled{false};
            auto r_deny = co_await hedged(
                std::allocator_arg, *pool, hc, sched, [&]() noexcept {
                    const int id = calls.fetch_add(1, std::memory_order_acq_rel) + 1;
                    return hedged_probe_task(
                        std::allocator_arg, *pool, sched, id, 40u, &primary_cancelled);
                });
            CHECK(r_deny.has_value() && *r_deny == 100);
            CHECK(calls.load(std::memory_order_acquire) == 1);
            CHECK(!primary_cancelled.load(std::memory_order_acquire));
            CHECK(hc.primaries.load() == 1 && hc.hedges_checked.load() == 1);
        }

        // 4) batch_with_timeout + timeout_each
        MockCounterStream src{1, 4};
        std::array<int, 2> buf{};
        auto bwt = batch_with_timeout(src, Span<int>(buf.data(), buf.size()), eng.ref(), 200u);
        auto b1 = co_await bwt.next();
        CHECK(b1.has_item() && b1.value().size() == 2u && b1.value()[0] == 1 && b1.value()[1] == 2);
        auto b2 = co_await bwt.next();
        CHECK(b2.has_item() && b2.value().size() == 1u && b2.value()[0] == 3);
        auto b3 = co_await bwt.next();
        CHECK(b3.is_end());

        MockCounterStream src2{42, 43};
        auto te = timeout_each(src2, eng.ref(), 200u);
        auto t1 = co_await te.next();
        CHECK(t1.has_item() && t1.value() == 42);

        co_return Status::ok();
    };

    const Status st = sync_wait(driver(std::allocator_arg, *pool));
    CHECK(static_cast<bool>(st));
}

struct MockNetAdapter {
    [[nodiscard]] bool valid() const noexcept { return true; }
    [[nodiscard]] bool try_poll_ready(uint32_t mask, uint32_t& out_ev, slc_err_t& out_ec) noexcept {
        out_ev = mask;
        out_ec = SLC_OK;
        return true;
    }
    [[nodiscard]] slc_err_t arm_select(
        uint32_t, void (*)(void*, uint32_t, slc_err_t) noexcept, void*, uint64_t&) noexcept {
        return SLC_OK;
    }
    [[nodiscard]] bool cancel_select(uint64_t) noexcept { return false; }
};

struct MockIpcAdapter {
    [[nodiscard]] bool valid() const noexcept { return true; }
    [[nodiscard]] bool try_recv_into(void*, std::size_t, std::size_t& out_len, slc_err_t& out_ec) noexcept {
        out_len = 16u;
        out_ec = SLC_OK;
        return true;
    }
    [[nodiscard]] slc_err_t arm_recv_select(
        void*, std::size_t, void (*)(void*, std::size_t, slc_err_t) noexcept, void*, uint64_t&) noexcept {
        return SLC_OK;
    }
    [[nodiscard]] bool cancel_recv_select(uint64_t) noexcept { return false; }
};

void test_select_bridges() {
    auto pool = std::make_unique<TestPool>();
    EngineConfig ecfg{};
    ecfg.compute_threads = 1u;
    auto eng_res = Engine::create(ecfg);
    CHECK(static_cast<bool>(eng_res));
    EngineScheduler sched{eng_res->native_handle()};

    auto driver = [&](std::allocator_arg_t, TestPool&) -> Task<Status> {
        MockNetAdapter net{};
        MockIpcAdapter ipc{};
        char buf[32]{};
        auto sel = co_await select(
            sched,
            bridges::net_io_ready(net, 0x1u),
            bridges::ipc_ring_recv(ipc, buf, sizeof(buf)));
        CHECK(sel.has_winner());
        CHECK(sel.is<0u>() && sel.get<0u>().has_value() && *sel.get<0u>() == 0x1u);
        co_return Status::ok();
    };
    const Status st = sync_wait(driver(std::allocator_arg, *pool));
    CHECK(static_cast<bool>(st));
}

} // namespace

int main() {
    test_pipe_and_concurrent_buffered_and_merge();
    test_resilience_combinators();
    test_select_bridges();

    if (g_failures != 0) {
        std::fprintf(stderr, "test_v130_coro_ext: %d failure(s)\n", g_failures);
        return 1;
    }
    std::printf("test_v130_coro_ext: ALL PASS\n");
    return 0;
}
