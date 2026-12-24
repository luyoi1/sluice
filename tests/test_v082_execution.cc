// Track 3B (v0.8.2) tests: Zero-alloc P2300-aligned Sender/Receiver adapter (<sluice/execution.hpp>).
// Verified in BOTH:
//   -std=c++20 -fno-exceptions -fno-rtti -DSLUICE_CXX_FORBID_HEAP_ALLOC=1 -Wall -Wextra -Werror
//   and exceptions-enabled mode.

#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <new>
#include <thread>
#include <type_traits>
#include <utility>

#include <sluice/execution.hpp>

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

#if !defined(__SANITIZE_ADDRESS__) && !defined(__SANITIZE_THREAD__)
#  if defined(__has_feature)
#    if !__has_feature(address_sanitizer) && !__has_feature(thread_sanitizer)
#      define SLUICE_TEST_COUNT_NEW 1
#    endif
#  else
#    define SLUICE_TEST_COUNT_NEW 1
#  endif
#endif

// Global operator new interposer to assert strictly 0 heap allocations on
// connect / start / completion / sync_wait hot paths.
#if defined(SLUICE_TEST_COUNT_NEW)
namespace {
std::atomic<uint64_t> g_alloc_count{0u};
std::atomic<uint8_t>  g_track_alloc{0u};
} // namespace

void* operator new(std::size_t sz) {
    if (g_track_alloc.load(std::memory_order_relaxed) != 0u) {
        g_alloc_count.fetch_add(1u, std::memory_order_relaxed);
    }
    void* p = std::malloc(sz ? sz : 1u);
    if (!p) {
        std::abort();
    }
    return p;
}

void operator delete(void* p) noexcept {
    std::free(p);
}

void operator delete(void* p, std::size_t) noexcept {
    std::free(p);
}
#endif

namespace {

struct AllocScope {
    AllocScope() noexcept {
#if defined(SLUICE_TEST_COUNT_NEW)
        g_alloc_count.store(0u, std::memory_order_relaxed);
        g_track_alloc.store(1u, std::memory_order_release);
#endif
    }
    ~AllocScope() noexcept {
#if defined(SLUICE_TEST_COUNT_NEW)
        g_track_alloc.store(0u, std::memory_order_release);
#endif
    }
    [[nodiscard]] uint64_t count() const noexcept {
#if defined(SLUICE_TEST_COUNT_NEW)
        return g_alloc_count.load(std::memory_order_acquire);
#else
        return 0u;
#endif
    }
};

struct PauseAllocScope {
#if defined(SLUICE_TEST_COUNT_NEW)
    uint8_t prev = 0u;
    PauseAllocScope() noexcept : prev(g_track_alloc.exchange(0u, std::memory_order_acq_rel)) {}
    ~PauseAllocScope() noexcept { g_track_alloc.store(prev, std::memory_order_release); }
#else
    PauseAllocScope() noexcept {}
    ~PauseAllocScope() noexcept {}
#endif
};

void wait_gate_waiter(ByteGate& gate) noexcept {
    for (;;) {
        const auto st = gate.stats();
        if (st.has_value() && (st->queued_fast + st->queued_slow) > 0u) {
            return;
        }
        std::this_thread::yield();
    }
}

void wait_lane_waiter(TokenResourceLane& lane) noexcept {
    for (;;) {
        const auto st = lane.stats();
        if (st.has_value() && (st->queued_fast + st->queued_slow) > 0u) {
            return;
        }
        std::this_thread::yield();
    }
}

struct TestPermitPayload {
    int id = 1337;
};

// Compile-time concept checks
static_assert(ex::scheduler<ex::EngineScheduler>);
static_assert(ex::sender<ex::ScheduleSender>);
static_assert(ex::sender<ex::GateAcquireSender>);
static_assert(ex::sender<ex::PermitAcquireSender<PermitGuard>>);
static_assert(ex::sender<ex::PermitAcquireSender<TypedPermitGuard<TestPermitPayload>>>);

// Verify async_acquire_permit rejects callback-mode ResourceLane& via = delete
template <typename L>
concept HasAsyncAcquirePermit = requires(L& lane, ex::ExecutionCqDispatcher& cq) {
    ex::async_acquire_permit(lane, cq);
};
static_assert(HasAsyncAcquirePermit<TokenResourceLane>);
static_assert(HasAsyncAcquirePermit<TokenLaneRef>);
static_assert(HasAsyncAcquirePermit<TypedTokenResourceLane<TestPermitPayload>>);
static_assert(!HasAsyncAcquirePermit<ResourceLane>);

// Synthetic sender to test upon_error & set_stopped mapping
struct FailingSender {
    using sender_concept = ex::sender_t;
    Error err = Error::invalid_arg;
    bool  stopped = false;

    template <typename Env>
    static constexpr auto get_completion_signatures(Env&&) noexcept
        -> ex::completion_signatures<ex::set_value_t(int), ex::set_error_t(Error), ex::set_stopped_t()> {
        return {};
    }

    template <ex::receiver R>
    struct Op {
        using operation_state_concept = ex::operation_state_t;
        Error err;
        bool  stopped;
        R     rcvr;
        Op(Error e, bool st, R&& r) noexcept : err(e), stopped(st), rcvr(std::move(r)) {}
        Op(const Op&) = delete;
        Op& operator=(const Op&) = delete;
        Op(Op&&) = delete;
        Op& operator=(Op&&) = delete;
        void start() noexcept {
            if (stopped) {
                ex::set_stopped(std::move(rcvr));
            } else {
                ex::set_error(std::move(rcvr), err);
            }
        }
    };

    template <ex::receiver R>
    auto connect(R&& r) const noexcept -> Op<std::remove_cvref_t<R>> {
        return Op<std::remove_cvref_t<R>>(err, stopped, std::forward<R>(r));
    }
};
static_assert(ex::sender<FailingSender>);

void test_schedule_and_combinators(Engine& eng) {
    AllocScope alloc;

    // 1. schedule(eng) -> verify runs on Engine worker thread
    std::atomic<uint32_t> saw_flags{0u};
    auto s1 = ex::schedule(eng) | ex::then([&saw_flags]() noexcept -> int {
        saw_flags.store(slc_thread_context_flags(), std::memory_order_relaxed);
        return 21;
    }) | ex::then([](int v) noexcept -> int {
        return v * 2;
    });
    auto r1 = ex::sync_wait(std::move(s1));
    CHECK(r1.has_value() && *r1 == 42);
    CHECK((saw_flags.load(std::memory_order_relaxed) & SLC_THREAD_CTX_IN_WORKER) != 0u);

    // 2. EngineScheduler overload + void then
    int void_hit = 0;
    ex::EngineScheduler sched(eng, ex::ScheduleOpts{Priority::p0_egress});
    auto s2 = ex::schedule(sched) | ex::then([&void_hit]() noexcept {
        void_hit = 7;
    });
    const Status r2 = ex::sync_wait(std::move(s2));
    CHECK(r2.has_value());
    CHECK(void_hit == 7);

    // 3. upon_error recovery
    auto s3 = FailingSender{Error::timeout, false}
        | ex::upon_error([](Error e) noexcept -> int {
              return (e == Error::timeout) ? 99 : -1;
          });
    auto r3 = ex::sync_wait(std::move(s3));
    CHECK(r3.has_value() && *r3 == 99);

    // 4. set_stopped maps to Error::cancelled
    auto r4 = ex::sync_wait(FailingSender{Error::invalid_arg, true});
    CHECK(!r4.has_value() && r4.error() == Error::cancelled);

    CHECK(alloc.count() == 0u);
}

void test_gate_acquire(Engine& eng, ex::ExecutionCqDispatcher& cq_disp) {
    auto gate_exp = ByteGate::create(eng, 128, 0);
    CHECK(gate_exp.has_value());
    ByteGate gate = std::move(*gate_exp);

    AllocScope alloc;

    // 1. Fast-path callback mode
    {
        auto res = ex::sync_wait(ex::async_acquire(gate, 64));
        CHECK(res.has_value() && res->valid());
        CHECK(res->reset().has_value());
    }

    // 2. Contended callback mode (with resume_engine so downstream runs with IN_CALLBACK == 0)
    {
        auto held_exp = gate.try_acquire(LaneClass::fast, 128);
        CHECK(held_exp.has_value());
        Lease held = std::move(*held_exp);

        std::thread releaser;
        {
            PauseAllocScope pause;
            releaser = std::thread([&]() {
                wait_gate_waiter(gate);
                CHECK(held.reset().has_value());
            });
        }

        ex::GateAcquireOpts opts{};
        opts.try_fast_path = false;
        opts.resume_engine = &eng;
        std::atomic<uint32_t> cb_flags{0u};
        auto sndr = ex::async_acquire(gate, 64, opts)
            | ex::then([&cb_flags](Lease l) noexcept -> bool {
                  cb_flags.store(slc_thread_context_flags(), std::memory_order_relaxed);
                  const bool ok = l.valid();
                  (void)l.reset();
                  return ok;
              });
        auto res = ex::sync_wait(std::move(sndr));
        releaser.join();
        CHECK(res.has_value() && *res);
        CHECK((cb_flags.load(std::memory_order_relaxed) & SLC_THREAD_CTX_IN_CALLBACK) == 0u);
        CHECK((cb_flags.load(std::memory_order_relaxed) & SLC_THREAD_CTX_IN_WORKER) != 0u);
    }

    // 3. Contended CQ mode (ExecutionCqDispatcher)
    {
        auto held_exp = gate.try_acquire(LaneClass::fast, 128);
        CHECK(held_exp.has_value());
        Lease held = std::move(*held_exp);

        std::thread releaser;
        {
            PauseAllocScope pause;
            releaser = std::thread([&]() {
                wait_gate_waiter(gate);
                CHECK(held.reset().has_value());
            });
        }

        ex::GateAcquireOpts opts{};
        opts.try_fast_path = false;
        auto res = ex::sync_wait(ex::async_acquire(gate.ref(), 64, cq_disp, opts), cq_disp);
        releaser.join();
        CHECK(res.has_value() && res->valid());
        CHECK(res->reset().has_value());
    }

    CHECK(alloc.count() == 0u);
    CHECK(gate.close().has_value());
}

void test_permit_acquire(Engine& eng, ex::ExecutionCqDispatcher& cq_disp) {
    // 1. TokenResourceLane (fast-path & contended CQ)
    LaneConfig lcfg{};
    lcfg.capacity_k = 1u;
    auto lane_exp = TokenResourceLane::create_ex(eng, lcfg);
    CHECK(lane_exp.has_value());
    TokenResourceLane lane = std::move(*lane_exp);

    AllocScope alloc;

    {
        auto res = ex::sync_wait(ex::async_acquire_permit(lane, cq_disp), cq_disp);
        CHECK(res.has_value() && res->valid());
        CHECK(res->reset().has_value());
    }
    {
        auto held_exp = lane.try_acquire_permit(LaneClass::fast);
        CHECK(held_exp.has_value());
        PermitGuard held = std::move(*held_exp);

        std::thread releaser;
        {
            PauseAllocScope pause;
            releaser = std::thread([&]() {
                wait_lane_waiter(lane);
                CHECK(held.reset().has_value());
            });
        }

        ex::PermitAcquireOpts opts{};
        opts.try_fast_path = false;
        auto res = ex::sync_wait(ex::async_acquire_permit(lane.ref(), cq_disp, opts), cq_disp);
        releaser.join();
        CHECK(res.has_value() && res->valid());
        CHECK(res->reset().has_value());
    }

    CHECK(alloc.count() == 0u);
    CHECK(lane.close().has_value());

    // 2. TypedTokenResourceLane<TestPermitPayload> yielding TypedPermitGuard<TestPermitPayload>
    auto typed_ops = LaneOps::for_permit<TestPermitPayload>(0x5045524Du);
    auto tlane_exp = TypedTokenResourceLane<TestPermitPayload>::create_ex(eng, lcfg, typed_ops);
    CHECK(tlane_exp.has_value());
    TypedTokenResourceLane<TestPermitPayload> tlane = std::move(*tlane_exp);

    AllocScope alloc2;
    {
        auto res = ex::sync_wait(ex::async_acquire_permit(tlane, cq_disp), cq_disp);
        CHECK(res.has_value() && res->valid());
        CHECK(res->get() != nullptr && res->get()->id == 1337);
        CHECK(res->reset().has_value());
    }
    CHECK(alloc2.count() == 0u);
    CHECK(tlane.close().has_value());
}

void test_deadlock_guards(Engine& eng, ex::ExecutionCqDispatcher& cq_disp) {
    // 1. From Engine worker thread (SLC_THREAD_CTX_IN_WORKER)
    {
        std::atomic<int> got_err{0};
        auto st = ex::sync_wait(ex::schedule(eng) | ex::then([&eng, &got_err]() noexcept {
            const Status inner = ex::sync_wait(ex::schedule(eng));
            if (!inner.has_value() && inner.error() == Error::would_deadlock) {
                got_err.store(1, std::memory_order_release);
            }
        }));
        CHECK(st.has_value());
        CHECK(got_err.load(std::memory_order_acquire) == 1);
    }

    // 2. From Gate callback (SLC_THREAD_CTX_IN_CALLBACK)
    {
        auto gate_exp = ByteGate::create(eng, 64, 0);
        CHECK(gate_exp.has_value());
        ByteGate gate = std::move(*gate_exp);

        auto held_exp = gate.try_acquire(LaneClass::fast, 64);
        CHECK(held_exp.has_value());
        Lease held = std::move(*held_exp);

        std::atomic<int> got_err{0};
        std::atomic<bool> start_done{false};
        std::atomic<bool> done{false};
        std::atomic<int> result_status{0};
        ex::GateAcquireOpts opts{};
        opts.try_fast_path = false;
        opts.resume_engine = nullptr; // run downstream directly inside IN_CALLBACK

        auto sndr = ex::async_acquire(gate, 64, opts)
            | ex::then([&eng, &got_err](Lease l) noexcept {
                  CHECK((slc_thread_context_flags() & SLC_THREAD_CTX_IN_CALLBACK) != 0u);
                  const Status inner = ex::sync_wait(ex::schedule(eng));
                  if (!inner.has_value() && inner.error() == Error::would_deadlock) {
                      got_err.store(1, std::memory_order_release);
                  }
                  (void)l.reset();
              });

        struct DirectRcvr {
            std::atomic<bool>* done_flag;
            std::atomic<int>*  status;

            void set_value() noexcept {
                status->store(1, std::memory_order_relaxed);
                done_flag->store(true, std::memory_order_release);
            }
            void set_stopped() noexcept {
                status->store(2, std::memory_order_relaxed);
                done_flag->store(true, std::memory_order_release);
            }
            void set_error(Error) noexcept {
                status->store(3, std::memory_order_relaxed);
                done_flag->store(true, std::memory_order_release);
            }
            [[nodiscard]] ex::empty_env get_env() const noexcept { return {}; }
        };

        std::thread releaser([&]() {
            wait_gate_waiter(gate);
            // Wait until ex::start(op) returns (past T3 commit_pending_and_release_initiator)
            // so held.reset() deterministically exercises direct IN_CALLBACK (T7), not T8.
            while (!start_done.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            CHECK(held.reset().has_value());
        });

        auto op = ex::connect(std::move(sndr), DirectRcvr{&done, &result_status});
        ex::start(op);
        start_done.store(true, std::memory_order_release);
        while (!done.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
        releaser.join();
        CHECK(result_status.load(std::memory_order_acquire) == 1);
        CHECK(got_err.load(std::memory_order_acquire) == 1);
        CHECK(gate.close().has_value());
    }

    // 3. From inside ExecutionCqDispatcher::drain_once() (tls_exec_cq_drain_depth() > 0)
    {
        auto gate_exp = ByteGate::create(eng, 64, 0);
        CHECK(gate_exp.has_value());
        ByteGate gate = std::move(*gate_exp);

        auto held_exp = gate.try_acquire(LaneClass::fast, 64);
        CHECK(held_exp.has_value());
        Lease held = std::move(*held_exp);

        std::atomic<int> got_err{0};
        ex::GateAcquireOpts opts{};
        opts.try_fast_path = false;

        auto sndr = ex::async_acquire(gate, 64, cq_disp, opts)
            | ex::then([&eng, &cq_disp, &got_err](Lease l) noexcept {
                  const Status inner = ex::sync_wait(ex::schedule(eng), cq_disp);
                  if (!inner.has_value() && inner.error() == Error::would_deadlock) {
                      got_err.store(1, std::memory_order_release);
                  }
                  (void)l.reset();
              });

        std::thread releaser([&]() {
            wait_gate_waiter(gate);
            CHECK(held.reset().has_value());
        });

        const Status st = ex::sync_wait(std::move(sndr), cq_disp);
        releaser.join();
        CHECK(st.has_value());
        CHECK(got_err.load(std::memory_order_acquire) == 1);
        CHECK(gate.close().has_value());
    }
}

} // namespace

int main() {
    EngineConfig cfg{};
    cfg.compute_threads = 2u;
    auto eng_exp = Engine::create(cfg);
    CHECK(eng_exp.has_value());
    Engine eng = std::move(*eng_exp);

    ex::ExecutionCqDispatcher cq_disp;
    CHECK(cq_disp.init().has_value());

    test_schedule_and_combinators(eng);
    test_gate_acquire(eng, cq_disp);
    test_permit_acquire(eng, cq_disp);
    test_deadlock_guards(eng, cq_disp);

    CHECK(cq_disp.shutdown().has_value());
    CHECK(eng.close().has_value());

    std::printf("test_v082_execution: ALL PASSED\n");
    return 0;
}
