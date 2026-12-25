// v1.3.0 <sluice/execution.hpp> expansion tests:
// - just / just_error / just_stopped
// - let_error / let_stopped / stopped_as_expected
// - bulk / bulk_chunked (-> slc_engine_post_batch zero-heap fan-out)
// - with_timeout (normal completion + timeout firing + cancel quiesce)
// - when_any (first-winner wins + cancels slower sibling)
// - P3149 counting_scope::token::associate()

#include <sluice/execution.hpp>

#include <array>
#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <utility>

using namespace sluice::cxx;
namespace ex = sluice::execution;

#define CHECK(cond)                                                               \
    do {                                                                          \
        if (!(cond)) {                                                            \
            std::fprintf(stderr, "CHECK FAILED %s:%d: %s\n",                      \
                         __FILE__, __LINE__, #cond);                              \
            std::abort();                                                         \
        }                                                                         \
    } while (0)

namespace {

void test_just_and_let_combinators() {
    // 1. just(v) + then
    {
        auto r = ex::sync_wait(ex::just(21) | ex::then([](int v) noexcept { return v * 2; }));
        CHECK(r.has_value() && *r == 42);
    }

    // 2. just_error(Error) | let_error(...)
    {
        const auto recover = ex::let_error([](Error& e) noexcept {
            return ex::just(e == Error::timeout ? 77 : -1);
        });
        auto r1 = ex::sync_wait(ex::just_error(Error::timeout) | recover);
        auto r2 = ex::sync_wait(ex::just_error(Error::busy) | recover);
        CHECK(r1.has_value() && *r1 == 77);
        CHECK(r2.has_value() && *r2 == -1);
    }

    // 3. just_stopped() | let_stopped(...)
    {
        const auto fallback = ex::let_stopped([]() noexcept { return ex::just(99); });
        auto r = ex::sync_wait(ex::just_stopped() | fallback);
        CHECK(r.has_value() && *r == 99);
    }

    // 4. stopped_as_expected()
    {
        auto r = ex::sync_wait(ex::just_stopped() | ex::stopped_as_expected());
        CHECK(r.has_value());
        CHECK(!r->has_value() && r->error() == Error::cancelled);

        auto ok = ex::sync_wait(ex::just(123) | ex::stopped_as_expected());
        CHECK(ok.has_value() && ok->has_value() && **ok == 123);
    }
}

void test_bulk_and_bulk_chunked(Engine& eng) {
    // 1. bulk(eng, shape, fn) -> slc_engine_post_batch
    {
        constexpr std::size_t kN = 128u;
        std::array<std::atomic<uint32_t>, kN> hits{};
        for (auto& h : hits) h.store(0u, std::memory_order_relaxed);

        auto r = ex::sync_wait(
            ex::just(10)
            | ex::bulk(eng, kN, [&hits](std::size_t i, int base) noexcept {
                  hits[i].fetch_add(static_cast<uint32_t>(base) + static_cast<uint32_t>(i),
                                    std::memory_order_relaxed);
              }, 4u));
        CHECK(r.has_value() && *r == 10);
        for (std::size_t i = 0u; i < kN; ++i) {
            CHECK(hits[i].load(std::memory_order_acquire) == static_cast<uint32_t>(10u + i));
        }
    }

    // 2. bulk_chunked(eng, shape, fn)
    {
        constexpr std::size_t kN = 100u;
        std::atomic<uint64_t> total{0u};
        auto r = ex::sync_wait(
            ex::just()
            | ex::bulk_chunked(eng, kN, [&total](std::size_t b, std::size_t e) noexcept {
                  uint64_t local = 0u;
                  for (std::size_t i = b; i < e; ++i) {
                      local += static_cast<uint64_t>(i + 1u);
                  }
                  total.fetch_add(local, std::memory_order_relaxed);
              }, 4u));
        CHECK(r.has_value());
        CHECK(total.load(std::memory_order_acquire) == (kN * (kN + 1u)) / 2u);
    }
}

void test_with_timeout_and_when_any(Engine& eng) {
#if defined(SLC_ABI_VERSION_1_7)
    // 1. with_timeout: fast sender completes before deadline
    {
        auto r = ex::sync_wait(
            ex::schedule(eng)
            | ex::then([]() noexcept { return 55; })
            | ex::with_timeout(eng, 5000u));
        CHECK(r.has_value() && *r == 55);
    }

    // 2. with_timeout: slow timer sender times out and cancels child cleanly
    {
        auto r = ex::sync_wait(
            ex::schedule_after(eng, 60000u)
            | ex::then([]() noexcept { return 1; })
            | ex::with_timeout(eng, 15u));
        CHECK(!r.has_value() && r.error() == Error::timeout);
    }

    // 3. when_any: fast branch wins and cancels slow sibling
    {
        auto r = ex::sync_wait(ex::when_any(
            ex::schedule_after(eng, 60000u) | ex::then([]() noexcept { return 1; }),
            ex::schedule(eng) | ex::then([]() noexcept { return 2; })));
        CHECK(r.has_value() && *r == 2);
    }

    // 4. RB-EXT-1 C: Same-thread external cancel of when_any(async_acquire, async_acquire)
    //    and with_timeout(async_acquire) with inline Op destruction inside set_stopped().
    {
        auto g1_exp = ByteGate::create(eng, 64, 0);
        auto g2_exp = ByteGate::create(eng, 64, 0);
        CHECK(g1_exp.has_value() && g2_exp.has_value());
        ByteGate g1 = std::move(*g1_exp);
        ByteGate g2 = std::move(*g2_exp);
        auto l1 = g1.try_acquire(LaneClass::fast, 64);
        auto l2 = g2.try_acquire(LaneClass::fast, 64);
        CHECK(l1.has_value() && l2.has_value());

        struct DestroyingStopRcvr {
            using receiver_concept [[maybe_unused]] = ex::receiver_t;
            ex::inplace_stop_token tok;
            bool* out_stopped;
            void (*destroy_op)(void*) noexcept;
            void* op_slot;

            [[nodiscard]] ex::prop<ex::get_stop_token_t, ex::inplace_stop_token> get_env() const noexcept {
                return {ex::get_stop_token, tok};
            }
            void set_value(Lease l) && noexcept {
                (void)l.reset();
                destroy_op(op_slot);
            }
            void set_error(Error) && noexcept {
                destroy_op(op_slot);
            }
            void set_stopped() && noexcept {
                *out_stopped = true;
                destroy_op(op_slot);
            }
        };

        // 4a. when_any(async_acquire(g1), async_acquire(g2))
        {
            ex::inplace_stop_source stop_src;
            bool stopped = false;
            using SndrT = decltype(ex::when_any(ex::async_acquire(g1, 64), ex::async_acquire(g2, 64)));
            using OpT = decltype(ex::connect(std::declval<SndrT>(), std::declval<DestroyingStopRcvr>()));
            ex::detail::SlotStorage<OpT> op_slot;
            auto destroy_fn = [](void* p) noexcept {
                static_cast<ex::detail::SlotStorage<OpT>*>(p)->reset();
            };
            op_slot.emplace_with([&]() noexcept {
                return ex::connect(
                    ex::when_any(ex::async_acquire(g1, 64), ex::async_acquire(g2, 64)),
                    DestroyingStopRcvr{stop_src.get_token(), &stopped, destroy_fn, &op_slot});
            });
            ex::start(op_slot.get());
            CHECK(!stopped);
            CHECK(stop_src.request_stop());
            CHECK(stopped);
        }

        // 4b. with_timeout(async_acquire(g1), eng, 60000ms) with resume_on_engine=false
        {
            ex::inplace_stop_source stop_src;
            bool stopped = false;
            ex::TimerScheduleOpts topts{};
            topts.resume_on_engine = false;
            using SndrT = decltype(ex::with_timeout(ex::async_acquire(g1, 64), eng, 60000u, topts));
            using OpT = decltype(ex::connect(std::declval<SndrT>(), std::declval<DestroyingStopRcvr>()));
            ex::detail::SlotStorage<OpT> op_slot;
            auto destroy_fn = [](void* p) noexcept {
                static_cast<ex::detail::SlotStorage<OpT>*>(p)->reset();
            };
            op_slot.emplace_with([&]() noexcept {
                return ex::connect(
                    ex::with_timeout(ex::async_acquire(g1, 64), eng, 60000u, topts),
                    DestroyingStopRcvr{stop_src.get_token(), &stopped, destroy_fn, &op_slot});
            });
            ex::start(op_slot.get());
            CHECK(!stopped);
            CHECK(stop_src.request_stop());
            CHECK(stopped);
        }

        CHECK(l1->reset().has_value());
        CHECK(l2->reset().has_value());
        CHECK(g1.close().has_value());
        CHECK(g2.close().has_value());
    }
#else
    (void)eng;
#endif
}

void test_counting_scope_associate(Engine& eng) {
    ex::counting_scope scope;
    auto tok = scope.get_token();

    // 1. Associate holds count before start and releases on completion
    {
        auto assoc = tok.associate(
            ex::schedule(eng) | ex::then([]() noexcept { return 88; }));
        CHECK(assoc.associated());
        auto r = ex::sync_wait(std::move(assoc));
        CHECK(r.has_value() && *r == 88);
    }

    // 2. Dropping unstarted AssociateSender cleanly disassociates (join succeeds)
    {
        auto dropped = tok.associate(ex::just(1));
        CHECK(dropped.associated());
    }

    // 3. After close(), associate() returns unassociated sender that completes stopped
    scope.close();
    auto j = ex::sync_wait(scope.join());
    CHECK(j.has_value());

    auto after_close = tok.associate(ex::just(7));
    CHECK(!after_close.associated());
    auto stopped_r = ex::sync_wait(std::move(after_close));
    CHECK(!stopped_r.has_value() && stopped_r.error() == Error::cancelled);
}

} // namespace

int main() {
    EngineConfig cfg{};
    cfg.compute_threads = 2u;
    auto eng_exp = Engine::create(cfg);
    CHECK(eng_exp.has_value());
    Engine eng = std::move(*eng_exp);

    test_just_and_let_combinators();
    test_bulk_and_bulk_chunked(eng);
    test_with_timeout_and_when_any(eng);
    test_counting_scope_associate(eng);

    CHECK(eng.close().has_value());
    std::printf("test_v130_execution_ext: ALL PASSED\n");
    return 0;
}
