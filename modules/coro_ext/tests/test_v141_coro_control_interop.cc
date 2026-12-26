// v1.4.1 cross-module integration test suite (`coro_ext` x `control`):
//   - Real sluice::control::CircuitBreaker + with_circuit_breaker (normal success,
//     failure-rate trip -> Error::overloaded, slow-call-rate trip -> slow_call_trips >= 1,
//     HalfOpen recovery -> Closed, suspended coroutine destruction -> probes_aborted >= 1
//     without HalfOpen deadlock).
//   - Real sluice::control::BackoffPolicy + retry_with_backoff.
//   - Real sluice::control::HedgeController / AdaptiveHedgeController + latency-recording
//     wrappers (1-arg and 2-arg record_latency) + hedged() (winner, delay_ms==0 fast path,
//     and external cancel with no winner).

#include <atomic>
#include <cstdint>
#include <cstdio>
#include <memory>
#include <utility>

#include <sluice/control.hpp>
#include <sluice/coro_ext.hpp>

using namespace sluice::cxx;
using namespace sluice::cxx::coro;
using namespace sluice::coro_ext;
using namespace sluice::control;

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

struct LatencyRecordingHedge1 {
    AdaptiveHedgeController* inner = nullptr;
    uint64_t override_delay_ns = 0u;
    bool use_override_delay = false;
    std::atomic<uint32_t> latency_calls{0u};
    std::atomic<uint64_t> last_duration_ns{0u};

    void record_primary(uint64_t now_ns) noexcept { inner->record_primary(now_ns); }
    [[nodiscard]] bool try_acquire_hedge(uint64_t now_ns) noexcept {
        return inner->try_acquire_hedge(now_ns);
    }
    [[nodiscard]] uint64_t hedge_delay_ns() const noexcept {
        return use_override_delay ? override_delay_ns : inner->hedge_delay_ns();
    }
    void record_latency(uint64_t duration_ns) noexcept {
        last_duration_ns.store(duration_ns, std::memory_order_release);
        latency_calls.fetch_add(1u, std::memory_order_acq_rel);
    }
};

struct LatencyRecordingHedge2 {
    HedgeController* inner = nullptr;
    std::atomic<uint32_t> latency_calls{0u};
    std::atomic<uint64_t> last_duration_ns{0u};
    std::atomic<uint64_t> last_end_ns{0u};

    void record_primary(uint64_t now_ns) noexcept { inner->record_primary(now_ns); }
    [[nodiscard]] bool try_acquire_hedge(uint64_t now_ns) noexcept {
        return inner->try_acquire_hedge(now_ns);
    }
    [[nodiscard]] uint64_t hedge_delay_ns() const noexcept { return inner->hedge_delay_ns(); }
    void record_latency(uint64_t duration_ns, uint64_t end_ns) noexcept {
        last_duration_ns.store(duration_ns, std::memory_order_release);
        last_end_ns.store(end_ns, std::memory_order_release);
        latency_calls.fetch_add(1u, std::memory_order_acq_rel);
    }
};

AsyncGenerator<int> hold_half_open_probe_and_yield(
    std::allocator_arg_t,
    TestPool&,
    CircuitBreaker* cb) noexcept {
    auto permit = cb->try_enter(slc_monotonic_now_ns());
    if (!permit.allowed()) {
        co_yield 0;
        co_return;
    }
    co_yield 1;
    permit.record_success(slc_monotonic_now_ns());
    co_return;
}

void test_circuit_breaker_interop() {
    auto pool = std::make_unique<TestPool>();
    EngineConfig ecfg{};
    ecfg.compute_threads = 2u;
    auto eng_res = Engine::create(ecfg);
    CHECK(static_cast<bool>(eng_res));
    EngineScheduler sched{eng_res->native_handle()};

    auto driver = [&](std::allocator_arg_t, TestPool&) -> Task<Status> {
        // 1) Normal success + failure-rate trip -> Error::overloaded + HalfOpen recovery
        {
            CircuitBreakerConfig cfg{};
            cfg.bucket_duration_ns = 100'000'000ULL;
            cfg.bucket_count = 4u;
            cfg.min_requests = 3u;
            cfg.failure_rate_permille = 500u;
            cfg.open_duration_ns = 15'000'000ULL; // 15 ms
            cfg.max_half_open_probes = 1u;
            cfg.half_open_success_threshold = 1u;

            CircuitBreaker cb;
            CHECK(static_cast<bool>(cb.init(cfg)));

            // Normal success
            auto ok_res = co_await with_circuit_breaker(
                std::allocator_arg, *pool, cb, [&]() noexcept -> Task<Expected<int, Error>> {
                    auto inner = [](std::allocator_arg_t, TestPool&) noexcept -> Task<Expected<int, Error>> {
                        co_return 123;
                    };
                    return inner(std::allocator_arg, *pool);
                });
            CHECK(ok_res.has_value() && *ok_res == 123);
            CHECK(cb.state() == BreakerState::closed);

            // Failure-rate trip: 2 failures in window of 3 (66.7% >= 50%) -> Open
            for (int i = 0; i < 2; ++i) {
                auto fail_res = co_await with_circuit_breaker(
                    std::allocator_arg, *pool, cb, [&]() noexcept -> Task<Expected<int, Error>> {
                        auto inner = [](std::allocator_arg_t, TestPool&) noexcept -> Task<Expected<int, Error>> {
                            co_return Error::busy;
                        };
                        return inner(std::allocator_arg, *pool);
                    });
                CHECK(!fail_res.has_value() && fail_res.error() == Error::busy);
            }
            CHECK(cb.state() == BreakerState::open);

            // Subsequent call rejected with Error::overloaded without invoking make_task
            int factory_invocations = 0;
            auto rej_res = co_await with_circuit_breaker(
                std::allocator_arg, *pool, cb, [&]() noexcept -> Task<Expected<int, Error>> {
                    ++factory_invocations;
                    auto inner = [](std::allocator_arg_t, TestPool&) noexcept -> Task<Expected<int, Error>> {
                        co_return 999;
                    };
                    return inner(std::allocator_arg, *pool);
                });
            CHECK(!rej_res.has_value() && rej_res.error() == Error::overloaded);
            CHECK(factory_invocations == 0);

            // Wait past open_duration_ns -> HalfOpen probe succeeds -> Closed
            CHECK(static_cast<bool>(co_await sleep_for(sched, 30u)));
            auto recover_res = co_await with_circuit_breaker(
                std::allocator_arg, *pool, cb, [&]() noexcept -> Task<Expected<int, Error>> {
                    auto inner = [](std::allocator_arg_t, TestPool&) noexcept -> Task<Expected<int, Error>> {
                        co_return 777;
                    };
                    return inner(std::allocator_arg, *pool);
                });
            CHECK(recover_res.has_value() && *recover_res == 777);
            CHECK(cb.state() == BreakerState::closed);
        }

        // 2) Slow-call-rate trip via duration_ns reporting
        {
            CircuitBreakerConfig cfg{};
            cfg.bucket_duration_ns = 100'000'000ULL;
            cfg.bucket_count = 4u;
            cfg.min_requests = 2u;
            cfg.failure_rate_permille = 1000u;
            cfg.slow_call_duration_ns = 1'000'000ULL; // 1 ms
            cfg.slow_call_rate_permille = 500u;
            cfg.open_duration_ns = 50'000'000ULL;
            cfg.max_half_open_probes = 1u;
            cfg.half_open_success_threshold = 1u;

            CircuitBreaker cb;
            CHECK(static_cast<bool>(cb.init(cfg)));

            for (int i = 0; i < 2; ++i) {
                auto slow_res = co_await with_circuit_breaker(
                    std::allocator_arg, *pool, cb, [&]() noexcept -> Task<Status> {
                        auto inner = [](std::allocator_arg_t, TestPool&, EngineScheduler s) noexcept -> Task<Status> {
                            (void)co_await sleep_for(s, 5u);
                            co_return Status::ok();
                        };
                        return inner(std::allocator_arg, *pool, sched);
                    });
                CHECK(static_cast<bool>(slow_res));
            }
            const auto st = cb.stats();
            CHECK(st.state == BreakerState::open);
            CHECK(st.slow_call_trips >= 1u);

            auto rej = co_await with_circuit_breaker(
                std::allocator_arg, *pool, cb, [&]() noexcept -> Task<Status> {
                    auto inner = [](std::allocator_arg_t, TestPool&) noexcept -> Task<Status> {
                        co_return Status::ok();
                    };
                    return inner(std::allocator_arg, *pool);
                });
            CHECK(!rej && rej.error() == Error::overloaded);
        }

        // 3) Suspended coroutine cancelled/destroyed in HalfOpen -> probes_aborted >= 1,
        //    no HalfOpen deadlock, subsequent with_circuit_breaker recovers to Closed.
        {
            CircuitBreakerConfig cfg{};
            cfg.bucket_duration_ns = 100'000'000ULL;
            cfg.bucket_count = 4u;
            cfg.min_requests = 1u;
            cfg.failure_rate_permille = 500u;
            cfg.open_duration_ns = 15'000'000ULL;
            cfg.max_half_open_probes = 1u;
            cfg.half_open_success_threshold = 1u;

            CircuitBreaker cb;
            CHECK(static_cast<bool>(cb.init(cfg)));

            cb.force_open(slc_monotonic_now_ns());
            CHECK(cb.state() == BreakerState::open);
            CHECK(static_cast<bool>(co_await sleep_for(sched, 30u)));

            {
                auto gen = hold_half_open_probe_and_yield(std::allocator_arg, *pool, &cb);
                auto item = co_await gen.next();
                CHECK(item.has_item() && item.value() == 1);
                CHECK(cb.state() == BreakerState::half_open);
                CHECK(cb.stats().half_open_inflight == 1u);

                // While probe slot is held, another with_circuit_breaker is rejected.
                auto busy_res = co_await with_circuit_breaker(
                    std::allocator_arg, *pool, cb, [&]() noexcept -> Task<Status> {
                        auto inner = [](std::allocator_arg_t, TestPool&) noexcept -> Task<Status> {
                            co_return Status::ok();
                        };
                        return inner(std::allocator_arg, *pool);
                    });
                CHECK(!busy_res && busy_res.error() == Error::overloaded);
                // `gen` is destroyed here while suspended -> ~BreakerPermit() calls release_neutral().
            }

            const auto after_abort = cb.stats();
            CHECK(after_abort.probes_aborted >= 1u);
            CHECK(after_abort.half_open_inflight == 0u);
            CHECK(after_abort.state == BreakerState::half_open);

            // HalfOpen is NOT deadlocked: next probe enters, succeeds, and closes the breaker.
            auto final_res = co_await with_circuit_breaker(
                std::allocator_arg, *pool, cb, [&]() noexcept -> Task<Status> {
                    auto inner = [](std::allocator_arg_t, TestPool&) noexcept -> Task<Status> {
                        co_return Status::ok();
                    };
                    return inner(std::allocator_arg, *pool);
                });
            CHECK(static_cast<bool>(final_res));
            CHECK(cb.state() == BreakerState::closed);
        }

#if !defined(SLUICE_CXX_FORBID_HEAP_ALLOC) || !SLUICE_CXX_FORBID_HEAP_ALLOC
        // 4) Heap-default with_circuit_breaker overload parity with real CircuitBreaker
        {
            CircuitBreakerConfig cfg{};
            cfg.bucket_duration_ns = 100'000'000ULL;
            cfg.bucket_count = 4u;
            cfg.min_requests = 1u;
            cfg.failure_rate_permille = 500u;
            cfg.open_duration_ns = 50'000'000ULL;
            cfg.max_half_open_probes = 1u;
            cfg.half_open_success_threshold = 1u;

            CircuitBreaker cb;
            CHECK(static_cast<bool>(cb.init(cfg)));

            auto fail_res = co_await with_circuit_breaker(
                cb, []() noexcept -> Task<Status> {
                    co_return Error::busy;
                });
            CHECK(!fail_res && fail_res.error() == Error::busy);
            CHECK(cb.state() == BreakerState::open);

            auto rej_res = co_await with_circuit_breaker(
                cb, []() noexcept -> Task<Status> {
                    co_return Status::ok();
                });
            CHECK(!rej_res && rej_res.error() == Error::overloaded);
        }
#endif

        co_return Status::ok();
    };

    CHECK(static_cast<bool>(sync_wait(driver(std::allocator_arg, *pool))));
}

void test_backoff_and_hedged_interop() {
    auto pool = std::make_unique<TestPool>();
    EngineConfig ecfg{};
    ecfg.compute_threads = 2u;
    auto eng_res = Engine::create(ecfg);
    CHECK(static_cast<bool>(eng_res));
    EngineScheduler sched{eng_res->native_handle()};

    auto driver = [&](std::allocator_arg_t, TestPool&) -> Task<Status> {
        // 1) Real BackoffPolicy + retry_with_backoff
        {
            BackoffConfig bcfg{};
            bcfg.base_ns = 1'000'000ULL;
            bcfg.cap_ns = 4'000'000ULL;
            bcfg.mode = JitterMode::decorrelated;
            bcfg.seed = 42u;

            BackoffPolicy backoff;
            CHECK(static_cast<bool>(backoff.init(bcfg)));

            std::atomic<int> attempts{0};
            auto res = co_await retry_with_backoff(
                std::allocator_arg,
                *pool,
                backoff,
                sched,
                4u,
                [&]() noexcept -> Task<Expected<int, Error>> {
                    auto inner = [](std::allocator_arg_t, TestPool&,
                                    std::atomic<int>* att) noexcept -> Task<Expected<int, Error>> {
                        const int n = att->fetch_add(1, std::memory_order_acq_rel) + 1;
                        if (n < 3) {
                            co_return Error::busy;
                        }
                        co_return 42;
                    };
                    return inner(std::allocator_arg, *pool, &attempts);
                },
                [](const Expected<int, Error>& r) noexcept {
                    return !r.has_value() && r.error() == Error::busy;
                });
            CHECK(res.has_value() && *res == 42);
            CHECK(attempts.load(std::memory_order_acquire) == 3);
        }

        // 2) Real HedgeController + hedged() (backup wins when primary is slow)
        {
            HedgeConfig hcfg{};
            hcfg.hedge_delay_ns = 5'000'000ULL;
            hcfg.max_hedges_per_req = 1u;
            hcfg.max_hedge_ratio = 1.0;
            hcfg.min_hedges_per_window = 10u;
            hcfg.window_ns = 1'000'000'000ULL;

            HedgeController hc;
            CHECK(static_cast<bool>(hc.init(hcfg)));

            std::atomic<int> copy_idx{0};
            auto res = co_await hedged(
                std::allocator_arg,
                *pool,
                hc,
                sched,
                [&]() noexcept -> Task<Expected<int, Error>> {
                    auto inner = [](std::allocator_arg_t, TestPool&, EngineScheduler s,
                                    std::atomic<int>* idx) noexcept -> Task<Expected<int, Error>> {
                        const int me = idx->fetch_add(1, std::memory_order_acq_rel);
                        const auto& env = co_await current_env();
                        if (me == 0) {
                            const auto st = co_await sleep_for(s, 80u, env.cancel);
                            if (!st) {
                                co_return st.error();
                            }
                            co_return 100;
                        }
                        (void)co_await sleep_for(s, 1u, env.cancel);
                        co_return 200;
                    };
                    return inner(std::allocator_arg, *pool, sched, &copy_idx);
                });
            CHECK(res.has_value() && *res == 200);
            const auto hs = hc.stats();
            CHECK(hs.primary_recorded == 1u);
            CHECK((hs.hedges_allowed_budget + hs.hedges_allowed_floor) >= 1u);
        }

        // 3) Real AdaptiveHedgeController (no record_latency) + hedged()
        {
            AdaptiveHedgeConfig acfg{};
            acfg.base.hedge_delay_ns = 20'000'000ULL;
            acfg.base.max_hedge_ratio = 0.5;
            acfg.min_hedge_delay_ns = 1'000'000ULL;
            acfg.max_hedge_delay_ns = 100'000'000ULL;

            AdaptiveHedgeController ahc;
            CHECK(static_cast<bool>(ahc.init(acfg)));

            auto res = co_await hedged(
                std::allocator_arg,
                *pool,
                ahc,
                sched,
                [&]() noexcept -> Task<Expected<int, Error>> {
                    auto inner = [](std::allocator_arg_t, TestPool&) noexcept -> Task<Expected<int, Error>> {
                        co_return 55;
                    };
                    return inner(std::allocator_arg, *pool);
                });
            CHECK(res.has_value() && *res == 55);
            CHECK(ahc.stats().primary_recorded == 1u);

            // 4) 1-arg record_latency(duration_ns) wrapper: when_any path, delay_ms==0 fast path,
            //    and external cancel (must NOT report latency).
            LatencyRecordingHedge1 wrap1{};
            wrap1.inner = &ahc;

            auto r_race = co_await hedged(
                std::allocator_arg,
                *pool,
                wrap1,
                sched,
                [&]() noexcept -> Task<Expected<int, Error>> {
                    auto inner = [](std::allocator_arg_t, TestPool&, EngineScheduler s) noexcept
                        -> Task<Expected<int, Error>> {
                        (void)co_await sleep_for(s, 2u);
                        co_return 71;
                    };
                    return inner(std::allocator_arg, *pool, sched);
                });
            CHECK(r_race.has_value() && *r_race == 71);
            CHECK(wrap1.latency_calls.load(std::memory_order_acquire) == 1u);
            CHECK(wrap1.last_duration_ns.load(std::memory_order_acquire) > 0u);

            // delay_ms == 0u fast path
            wrap1.use_override_delay = true;
            wrap1.override_delay_ns = 0u;
            auto r_fast = co_await hedged(
                std::allocator_arg,
                *pool,
                wrap1,
                sched,
                [&]() noexcept -> Task<Expected<int, Error>> {
                    auto inner = [](std::allocator_arg_t, TestPool&) noexcept -> Task<Expected<int, Error>> {
                        co_return 72;
                    };
                    return inner(std::allocator_arg, *pool);
                });
            CHECK(r_fast.has_value() && *r_fast == 72);
            CHECK(wrap1.latency_calls.load(std::memory_order_acquire) == 2u);

            // External pre-cancel -> no winner -> must NOT call record_latency
            CancelSource csrc;
            (void)csrc.request_cancel(Error::cancelled);
            wrap1.use_override_delay = false;
            auto r_cancel = co_await hedged(
                std::allocator_arg,
                *pool,
                wrap1,
                sched,
                [&]() noexcept -> Task<Expected<int, Error>> {
                    auto inner = [](std::allocator_arg_t, TestPool&) noexcept -> Task<Expected<int, Error>> {
                        co_return 73;
                    };
                    return inner(std::allocator_arg, *pool);
                },
                csrc.token());
            CHECK(!r_cancel.has_value() && r_cancel.error() == Error::cancelled);
            CHECK(wrap1.latency_calls.load(std::memory_order_acquire) == 2u);
        }

        // 5) 2-arg record_latency(duration_ns, end_ns) wrapper
        {
            HedgeConfig hcfg{};
            hcfg.hedge_delay_ns = 20'000'000ULL;
            hcfg.max_hedge_ratio = 0.5;
            HedgeController hc;
            CHECK(static_cast<bool>(hc.init(hcfg)));

            LatencyRecordingHedge2 wrap2{};
            wrap2.inner = &hc;

            auto res = co_await hedged(
                std::allocator_arg,
                *pool,
                wrap2,
                sched,
                [&]() noexcept -> Task<Expected<int, Error>> {
                    auto inner = [](std::allocator_arg_t, TestPool&) noexcept -> Task<Expected<int, Error>> {
                        co_return 88;
                    };
                    return inner(std::allocator_arg, *pool);
                });
            CHECK(res.has_value() && *res == 88);
            CHECK(wrap2.latency_calls.load(std::memory_order_acquire) == 1u);
            CHECK(wrap2.last_end_ns.load(std::memory_order_acquire) > 0u);

#if !defined(SLUICE_CXX_FORBID_HEAP_ALLOC) || !SLUICE_CXX_FORBID_HEAP_ALLOC
            auto res_heap = co_await hedged(
                wrap2,
                sched,
                []() noexcept -> Task<Expected<int, Error>> {
                    co_return 89;
                });
            CHECK(res_heap.has_value() && *res_heap == 89);
            CHECK(wrap2.latency_calls.load(std::memory_order_acquire) == 2u);
#endif
        }

        co_return Status::ok();
    };

    CHECK(static_cast<bool>(sync_wait(driver(std::allocator_arg, *pool))));
}

} // namespace

int main() {
    test_circuit_breaker_interop();
    test_backoff_and_hedged_interop();
    if (g_failures != 0) {
        std::fprintf(stderr, "test_v141_coro_control_interop FAILED (%d failures)\n", g_failures);
        return 1;
    }
    std::printf("test_v141_coro_control_interop PASS\n");
    return 0;
}
