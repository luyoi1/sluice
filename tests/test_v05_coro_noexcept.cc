// C++20 -fno-exceptions -fno-rtti -DSLUICE_CXX_FORBID_HEAP_ALLOC=1 -Werror
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <new>
#include <thread>
#include <type_traits>

// I-02 + Integ-F6: Non-blocking test hooks distinguishing await_ready() cancel, T1b cancel, and T3 armed.
namespace sluice_noexcept_test_hooks {
inline std::atomic<int> g_op_armed_count{0};
inline std::atomic<int> g_await_ready_cancel_count{0};
inline std::atomic<int> g_suspend_t1b_cancel_count{0};
} // namespace sluice_noexcept_test_hooks

#define SLUICE_CORO_TEST_AFTER_OP_ARMED() \
    ::sluice_noexcept_test_hooks::g_op_armed_count.fetch_add(1, std::memory_order_release)
#define SLUICE_CORO_TEST_ON_AWAIT_READY_CANCEL() \
    ::sluice_noexcept_test_hooks::g_await_ready_cancel_count.fetch_add(1, std::memory_order_release)
#define SLUICE_CORO_TEST_ON_SUSPEND_T1B_CANCEL() \
    ::sluice_noexcept_test_hooks::g_suspend_t1b_cancel_count.fetch_add(1, std::memory_order_release)

#include <sluice/cxx/coro.hpp>

using namespace sluice::cxx;
using namespace sluice::cxx::coro;

#define CHECK(cond)                                                               \
    do {                                                                          \
        if (!(cond)) {                                                            \
            std::fprintf(stderr, "CHECK FAILED %s:%d: %s\n",                      \
                         __FILE__, __LINE__, #cond);                              \
            std::abort();                                                         \
        }                                                                         \
    } while (0)

namespace {

// Sharded CoroCqDispatcher (~1664B, alignas(64)) held across co_await in
// test_prelaunch_abort_and_a7 pushes MSVC coroutine frames past 8 KiB (~8.9 KiB).
using TestPool = CoroFramePool<16384u, 32u>;

struct alignas(64) Align64 {
    uint64_t a = 0u;
    uint64_t b = 0u;
};

struct ThrowingMove {
    int v = 0;
    ThrowingMove(int x) noexcept : v(x) {}
    ThrowingMove(const ThrowingMove&) = default;
    ThrowingMove(ThrowingMove&& o) noexcept(false) : v(o.v) {}
    ThrowingMove& operator=(ThrowingMove&& o) noexcept(false) {
        v = o.v;
        return *this;
    }
};

enum class AppErr : int {
    bad_input = 1,
    io_fail   = 2,
};

struct AccelPermit {
    uint32_t id = 0u;
    uint32_t count = 0u;
    explicit AccelPermit(uint32_t pid) noexcept : id(pid) {}
};

// --- 1. Compile-time checks: UnwrapAwaiter types & conditional noexcept (B08 + B08-R2-02 + F4) ---
static void test_compile_time_contracts() {
    using PInt = coro::detail::TaskPromise<Expected<int, Error>>;
    using RvalAw = coro::detail::UnwrapAwaiter<Expected<int, Error>, PInt>;
    using LvalAw = coro::detail::UnwrapAwaiter<Expected<int, Error>&, PInt>;
    using CLvalAw = coro::detail::UnwrapAwaiter<const Expected<int, Error>&, PInt>;
    using StatAw = coro::detail::UnwrapAwaiter<Status, coro::detail::TaskPromise<Status>>;

    static_assert(std::is_same_v<decltype(std::declval<RvalAw&>().await_resume()), int>);
    static_assert(std::is_same_v<decltype(std::declval<LvalAw&>().await_resume()), int&>);
    static_assert(std::is_same_v<decltype(std::declval<CLvalAw&>().await_resume()), const int&>);
    static_assert(std::is_same_v<decltype(std::declval<StatAw&>().await_resume()), void>);

    // B08-R2-02 + F4: ThrowingMove conditional noexcept checks
    static_assert(!noexcept(coro::unwrap(std::declval<Expected<ThrowingMove, Error>&&>())));
    static_assert(noexcept(coro::unwrap(std::declval<Expected<ThrowingMove, Error>&>())));
    static_assert(noexcept(coro::unwrap(std::declval<const Expected<ThrowingMove, Error>&>())));
    static_assert(!std::is_nothrow_constructible_v<
                  coro::detail::UnwrapAwaiter<Expected<ThrowingMove, Error>,
                                              coro::detail::TaskPromise<Expected<ThrowingMove, Error>>>,
                  Expected<ThrowingMove, Error>&&>);
    static_assert(std::is_nothrow_constructible_v<
                  coro::detail::UnwrapAwaiter<Expected<ThrowingMove, Error>&,
                                              coro::detail::TaskPromise<Expected<ThrowingMove, Error>>>,
                  Expected<ThrowingMove, Error>&>);
    static_assert(!noexcept(std::declval<coro::detail::TaskAwaiter<ThrowingMove>&>().await_resume()));
    static_assert(noexcept(std::declval<coro::detail::TaskAwaiter<int>&>().await_resume()));
    static_assert(noexcept(std::declval<coro::detail::TaskAwaiter<void>&>().await_resume()));
}

// --- 2. Pool 64B alignment (return value + cross-suspend local) (B10-R2-01) ---
static ExpectedTask<Align64, Error> align64_pool_coro(std::allocator_arg_t,
                                                      TestPool&,
                                                      Engine& eng,
                                                      Align64 param) {
    Align64 local{param.a + 1u, param.b + 2u};
    CHECK((reinterpret_cast<std::uintptr_t>(&param) % 64u) == 0u);
    CHECK((reinterpret_cast<std::uintptr_t>(&local) % 64u) == 0u);
    Status sched_st = co_await coro::schedule_on(eng);
    co_await coro::unwrap(std::move(sched_st));
    CHECK((reinterpret_cast<std::uintptr_t>(&local) % 64u) == 0u);
    co_return Align64{local.a + 10u, local.b + 20u};
}

// --- 3. Custom error domain ExpectedTask<int, AppErr> (M06-R2-01) ---
static ExpectedTask<int, AppErr> custom_err_coro(std::allocator_arg_t, TestPool&, bool fail) {
    Expected<int, AppErr> inner = fail ? Expected<int, AppErr>(unexpect, AppErr::bad_input)
                                       : Expected<int, AppErr>(77);
    int v = co_await coro::unwrap(std::move(inner));
    co_return v + 1;
}

// --- 4. Nested Task current_env() propagation (M05-R2-02 + F6) ---
static ExpectedTask<uint32_t, Error> nested_env_child(std::allocator_arg_t, TestPool&) {
    const CoroEnv& env = co_await coro::current_env();
    CHECK(env.ordinal == 5u);
    CHECK(env.cancel.valid());
    co_return env.ordinal * 10u;
}

static StatusTask nested_env_parent(std::allocator_arg_t,
                                    TestPool& pool,
                                    std::atomic<uint32_t>* out_val) {
    const CoroEnv& env = co_await coro::current_env();
    CHECK(env.ordinal == 5u);
    CHECK(env.cancel.valid());
    auto child_task = nested_env_child(std::allocator_arg, pool);
    auto child_res = co_await std::move(child_task);
    uint32_t v = co_await coro::unwrap(std::move(child_res));
    out_val->store(v, std::memory_order_release);
    co_return Status::ok();
}

// --- 5. Empty / moved-from Task Release-safe co_await (F7) ---
static ExpectedTask<int, Error> await_empty_task_coro(std::allocator_arg_t, TestPool&) {
    ExpectedTask<int, Error> empty_task{};
    auto res = co_await std::move(empty_task);
    CHECK(!res.has_value() && res.error() == Error::invalid_arg);
    co_return 99;
}

// --- 6. OOM via small CoroFramePool ---
using TinyPool = CoroFramePool<2048u, 1u>;
static ExpectedTask<int, Error> tiny_coro(std::allocator_arg_t, TinyPool&, int x) {
    co_return x;
}

// --- 7. Symmetric Transfer stack depth (100,000 optimized / 4,000 -O0) ---
static ExpectedTask<int, Error> sym_step(std::allocator_arg_t, TestPool&, int v) {
    co_return v + 1;
}

static ExpectedTask<int, Error> sym_loop(std::allocator_arg_t, TestPool& pool, int iters) {
    int acc = 0;
    for (int i = 0; i < iters; ++i) {
        auto step_task = sym_step(std::allocator_arg, pool, acc);
        auto step_res = co_await std::move(step_task);
        acc = co_await coro::unwrap(std::move(step_res));
    }
    co_return acc;
}

// --- 8. Five Awaiters (Gate Engine/CQ, TokenPermit, LaneRun Engine/CQ, schedule_on, wait_drained/wait_done) ---
static StatusTask all_awaiters_coro(std::allocator_arg_t,
                                    TestPool&,
                                    Engine& eng,
                                    ByteGate& gate,
                                    TypedTokenResourceLane<AccelPermit>& tlane,
                                    ResourceLane& rlane,
                                    CoroCqDispatcher& disp) {
    // Gate Engine fast & slow
    auto l1_res = co_await coro::acquire(gate, LaneClass::fast, 256, EngineScheduler(eng));
    Lease l1 = co_await coro::unwrap(std::move(l1_res));
    CHECK(l1.valid());
    Status s1 = l1.shrink(128);
    co_await coro::unwrap(std::move(s1));

    // Gate CQ
    auto l2_res = co_await coro::acquire(gate, LaneClass::fast, 128, disp);
    Lease l2 = co_await coro::unwrap(std::move(l2_res));
    CHECK(l2.valid());

    // T0a: invalid args & pre-cancelled
    {
        auto bad = co_await coro::acquire(GateRef{}, LaneClass::fast, 64, EngineScheduler(eng));
        CHECK(!bad && bad.error() == Error::invalid_arg);
        auto bad_cq = co_await coro::acquire(GateRef{}, LaneClass::fast, 64, disp);
        CHECK(!bad_cq && bad_cq.error() == Error::invalid_arg);
        CancelSource cs;
        (void)cs.request_cancel(Error::timeout);
        auto cancelled = co_await coro::acquire(
            gate, LaneClass::fast, 64, EngineScheduler(eng), OpAttrs{}, cs.token());
        CHECK(!cancelled && cancelled.error() == Error::timeout);
        // T1b: pre-cancelled with try_fast_path=false
        auto cancelled_slow = co_await coro::acquire(
            gate, LaneClass::fast, 64, EngineScheduler(eng), OpAttrs{}, cs.token(), 0u, {}, false);
        CHECK(!cancelled_slow && cancelled_slow.error() == Error::timeout);
    }

    // TokenPermit CQ
    {
        auto perm_res = co_await coro::acquire_permit(tlane, disp, LaneClass::fast);
        auto perm = co_await coro::unwrap(std::move(perm_res));
        CHECK(perm.valid());
        ++perm->count;
    }

    // LaneRun Engine & CQ
    {
        std::atomic<int> leaf_runs{0};
        auto r1_res = co_await coro::run_on_lane(
            rlane,
            LaneClass::fast,
            [&leaf_runs](uint32_t, void*) noexcept -> Status {
                leaf_runs.fetch_add(1, std::memory_order_relaxed);
                return Status::ok();
            },
            EngineScheduler(eng));
        auto r1 = co_await coro::unwrap(std::move(r1_res));
        CHECK(r1.leaf_ok());

        auto r2_res = co_await coro::run_on_lane(
            rlane,
            LaneClass::fast,
            [&leaf_runs](uint32_t, void*) noexcept -> slc_err_t {
                leaf_runs.fetch_add(1, std::memory_order_relaxed);
                return SLC_OK;
            },
            disp);
        auto r2 = co_await coro::unwrap(std::move(r2_res));
        CHECK(r2.leaf_ok());
        CHECK(leaf_runs.load(std::memory_order_relaxed) == 2);
    }

    // schedule_on / yield_on
    Status yst = co_await coro::yield_on(eng);
    co_await coro::unwrap(std::move(yst));
    CHECK(eng.in_worker_thread());

    co_return Status::ok();
}

// --- 9. M06 worker deadlock detection & A6 reentrant CQ sync_wait ---
static StatusTask worker_deadlock_probe(std::allocator_arg_t, TestPool& pool, Engine& eng) {
    Status sst = co_await coro::schedule_on(eng);
    co_await coro::unwrap(std::move(sst));
    auto res = coro::sync_wait(eng, sym_step(std::allocator_arg, pool, 1));
    CHECK(!res.has_value() && res.error() == Error::would_deadlock);
    co_return Status::ok();
}

static StatusTask reentrant_cq_via_group_probe(std::allocator_arg_t,
                                               TestPool& pool,
                                               Engine& eng,
                                               CoroCqDispatcher& disp) {
    auto grp_r = TaskGroup::create(eng, LaneClass::fast);
    CHECK(grp_r.has_value());
    TaskGroup grp = std::move(*grp_r);
    CHECK(grp.seal().has_value());
    // wait_drained ALWAYS suspends and resumes inside disp.drain_once()!
    Status dst = co_await coro::wait_drained(grp, disp);
    co_await coro::unwrap(std::move(dst));
    CHECK(disp.in_drain());
    // A6: sync_wait(..., disp) inside drain_once() must return Error::would_deadlock
    auto res = coro::sync_wait(sym_step(std::allocator_arg, pool, 1), disp);
    CHECK(!res.has_value() && res.error() == Error::would_deadlock);
    co_return Status::ok();
}

// --- 10. fail_fast primary (7, no_mem) must NOT overwrite or mis-prune sibling 3 (M05-R2-01 + B07-R2-01 + I-02) ---
// Split into two distinct tests per I-02:
//  (10a) Queued-then-cancelled: sibling 0 is GUARANTEED to reach SLC_PENDING + Armed (T3) via
//        SLUICE_CORO_TEST_AFTER_OP_ARMED before ordinal 7 fails with no_mem.
//  (10b) Pre-cancelled: cancel token already cancelled before sibling 0 calls co_await acquire().
static StatusTask fail_fast_child(std::allocator_arg_t,
                                  TestPool&,
                                  ByteGate& gate,
                                  Engine& eng,
                                  int target_armed_count,
                                  bool is_failing_7) {
    const CoroEnv& env = co_await coro::current_env();
    if (is_failing_7) {
        // I-02 + P1-R3-N01: Wait until sibling 0 has actually entered SLC_PENDING + Armed (T3),
        // with an explicit deadline so a regression in T3 fails fast with diagnostics.
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
        int observed = sluice_noexcept_test_hooks::g_op_armed_count.load(std::memory_order_acquire);
        while (observed < target_armed_count) {
            if (std::chrono::steady_clock::now() >= deadline) {
                std::fprintf(stderr,
                             "10a fail_fast_child timed out waiting for T3 armed: expected>=%d observed=%d\n",
                             target_armed_count,
                             observed);
                std::abort();
            }
            std::this_thread::yield();
            observed = sluice_noexcept_test_hooks::g_op_armed_count.load(std::memory_order_acquire);
        }
        co_return Error::no_mem;
    }
    // Block on saturated gate with env.cancel so sibling 7's fail_fast cancels us with Error::cancelled
    auto res = co_await coro::acquire(
        gate, LaneClass::fast, 256, EngineScheduler(eng), OpAttrs{}, env.cancel, env.ordinal, env.group);
    if (!res) {
        co_return res.error();
    }
    co_return Status::ok();
}

static StatusTask test_fail_fast_primary_isolation(std::allocator_arg_t,
                                                   TestPool& pool,
                                                   Engine& eng,
                                                   ByteGate& gate,
                                                   CoroCqDispatcher& disp) {
    // 10a: Queued-then-cancelled (I-02)
    {
        auto blocker = gate.try_acquire(LaneClass::fast, 512);
        CHECK(blocker.has_value());

        auto grp_r = TaskGroup::create(eng, LaneClass::fast);
        CHECK(grp_r.has_value());
        TaskGroup grp = std::move(*grp_r);

        const int armed_before =
            sluice_noexcept_test_hooks::g_op_armed_count.load(std::memory_order_acquire);
        const int armed_target = armed_before + 1;

        ScopeSlot<Status> slots[2];
        CoroScope<Status> scope(
            Span<ScopeSlot<Status>>(slots, 2u),
            disp,
            EngineScheduler(eng),
            GroupPolicy::fail_fast,
            CancelToken{},
            &grp);

        CHECK(scope.spawn(0u, fail_fast_child(std::allocator_arg, pool, gate, eng, armed_target, false)).has_value());
        CHECK(scope.spawn(7u, fail_fast_child(std::allocator_arg, pool, gate, eng, armed_target, true)).has_value());

        // 10a runs sequentially in main() with only 2 children in `scope`: child 7 issues no L0
        // awaiter, so child 0's coro::acquire is the sole L0 awaiter in the entire process window.
        const Status jst = co_await scope.join();
        CHECK(sluice_noexcept_test_hooks::g_op_armed_count.load(std::memory_order_acquire) == armed_target);
        CHECK(!jst && jst.error() == Error::no_mem);
        CHECK(scope.first_error().ordinal == 7u);
        CHECK(scope.first_error().error() == Error::no_mem);
        CHECK(!slots[0].result().has_value() && slots[0].result().error() == Error::cancelled);
        CHECK(!slots[1].result().has_value() && slots[1].result().error() == Error::no_mem);

        auto me = grp.min_error();
        CHECK(me.has_value());
        CHECK(me->has_error());
        CHECK(me->ordinal == 7u);
        CHECK(me->error() == Error::no_mem);

        std::atomic<int> ord3_ran{0};
        TaskNode ord3_node;
        auto sub_st = grp.submit_node_raw(
            ord3_node,
            3u,
            Priority::p1_compute,
            [](uint32_t, void*, void* ctx) noexcept {
                static_cast<std::atomic<int>*>(ctx)->store(1, std::memory_order_release);
            },
            &ord3_ran);
        CHECK(sub_st.has_value());

        CHECK(grp.seal().has_value());
        const Status drain_st = co_await coro::wait_drained(grp, disp);
        CHECK(!drain_st && drain_st.error() == Error::no_mem);
        CHECK(ord3_ran.load(std::memory_order_acquire) == 1);
    }

    // 10b (Integ-F6): Explicitly distinguish await_ready() fast-return vs await_suspend() T1b
    // cancellation using independent entry counters; neither path arms an L0 op.
    {
        auto blocker = gate.try_acquire(LaneClass::fast, 512);
        CHECK(blocker.has_value());

        // 10b-1: Pre-cancelled BEFORE await_ready() -> hits await_ready() fast-return only.
        CancelSource pre_cs;
        (void)pre_cs.request_cancel(Error::cancelled);
        const int armed_before =
            sluice_noexcept_test_hooks::g_op_armed_count.load(std::memory_order_acquire);
        const int ready_before =
            sluice_noexcept_test_hooks::g_await_ready_cancel_count.load(std::memory_order_acquire);
        const int t1b_before =
            sluice_noexcept_test_hooks::g_suspend_t1b_cancel_count.load(std::memory_order_acquire);
        auto pre_res = co_await coro::acquire(
            gate, LaneClass::fast, 256, EngineScheduler(eng), OpAttrs{}, pre_cs.token());
        CHECK(!pre_res.has_value() && pre_res.error() == Error::cancelled);
        CHECK(sluice_noexcept_test_hooks::g_await_ready_cancel_count.load(std::memory_order_acquire) ==
              ready_before + 1);
        CHECK(sluice_noexcept_test_hooks::g_suspend_t1b_cancel_count.load(std::memory_order_acquire) ==
              t1b_before);
        CHECK(sluice_noexcept_test_hooks::g_op_armed_count.load(std::memory_order_acquire) == armed_before);

        // 10b-2: Cancelled AFTER await_ready() returns false, BEFORE await_suspend() -> hits T1b only.
        CancelSource t1b_cs;
        const int armed_before_t1b =
            sluice_noexcept_test_hooks::g_op_armed_count.load(std::memory_order_acquire);
        const int ready_before_t1b =
            sluice_noexcept_test_hooks::g_await_ready_cancel_count.load(std::memory_order_acquire);
        const int t1b_before_t1b =
            sluice_noexcept_test_hooks::g_suspend_t1b_cancel_count.load(std::memory_order_acquire);
        auto aw = coro::acquire(
            gate, LaneClass::fast, 256, EngineScheduler(eng), OpAttrs{}, t1b_cs.token());
        CHECK(!aw.await_ready());
        (void)t1b_cs.request_cancel(Error::cancelled);
        CHECK(!aw.await_suspend(std::noop_coroutine()));
        auto t1b_res = aw.await_resume();
        CHECK(!t1b_res.has_value() && t1b_res.error() == Error::cancelled);
        CHECK(sluice_noexcept_test_hooks::g_await_ready_cancel_count.load(std::memory_order_acquire) ==
              ready_before_t1b);
        CHECK(sluice_noexcept_test_hooks::g_suspend_t1b_cancel_count.load(std::memory_order_acquire) ==
              t1b_before_t1b + 1);
        CHECK(sluice_noexcept_test_hooks::g_op_armed_count.load(std::memory_order_acquire) ==
              armed_before_t1b);
    }
    co_return Status::ok();
}

// --- 11. Pre-launch abort on invalid scheduler & closed dispatcher (B07-R2-02 + A7 + A8) ---
static StatusTask test_prelaunch_abort_and_a7(std::allocator_arg_t,
                                              TestPool& pool,
                                              Engine& eng) {
    // Invalid EngineScheduler -> when_all aborts all children cleanly without triggering fail_fast
    auto res_tuple = co_await coro::when_all(
        EngineScheduler{},
        GroupPolicy::fail_fast,
        CancelToken{},
        sym_step(std::allocator_arg, pool, 1),
        sym_step(std::allocator_arg, pool, 2));
    CHECK(!std::get<0>(res_tuple).has_value() && std::get<0>(res_tuple).error() == Error::invalid_arg);
    CHECK(!std::get<1>(res_tuple).has_value() && std::get<1>(res_tuple).error() == Error::invalid_arg);

    // Closed CoroCqDispatcher -> CoroScope records init_err_ and rejects spawn
    CoroCqDispatcher closed_disp;
    CHECK(closed_disp.init().has_value());
    CHECK(closed_disp.shutdown().has_value());
    {
        ScopeSlot<Expected<int, Error>> slots[2];
        CoroScope<Expected<int, Error>> scope(
            Span<ScopeSlot<Expected<int, Error>>>(slots, 2u), closed_disp, EngineScheduler(eng));
        Status sp = scope.spawn(0u, sym_step(std::allocator_arg, pool, 10));
        CHECK(!sp && sp.error() == Error::engine_closing);
        CHECK(scope.spawned_count() == 0u);
        Status j = co_await scope.join();
        CHECK(!j && j.error() == Error::engine_closing);
    }

    // A7: CoroScope constructed while open, then disp.begin_shutdown() before spawn()
    CoroCqDispatcher closing_disp;
    CHECK(closing_disp.init().has_value());
    {
        ScopeSlot<Expected<int, Error>> slots[2];
        CoroScope<Expected<int, Error>> scope(
            Span<ScopeSlot<Expected<int, Error>>>(slots, 2u), closing_disp, EngineScheduler(eng));
        closing_disp.begin_shutdown();
        Status sp = scope.spawn(0u, sym_step(std::allocator_arg, pool, 10));
        CHECK(!sp && sp.error() == Error::engine_closing);
        CHECK(scope.spawned_count() == 0u);
        Status j = co_await scope.join();
        CHECK(j.has_value()); // 0 spawned, scope releases parent_cq_usage_
    }
    CHECK(closing_disp.shutdown().has_value());

    // F2: sealed group rejects spawn cleanly (A1)
    {
        auto grp_r = TaskGroup::create(eng, LaneClass::fast);
        CHECK(grp_r.has_value());
        TaskGroup grp = std::move(*grp_r);
        CHECK(grp.seal().has_value());
        ScopeSlot<Status> slots[2];
        CoroScope<Status> scope(Span<ScopeSlot<Status>>(slots, 2u),
                                EngineScheduler(eng),
                                GroupPolicy::fail_fast,
                                CancelToken{},
                                &grp);
        Status sp = scope.spawn(0u, [](std::allocator_arg_t, TestPool&) -> StatusTask {
            co_return Status::ok();
        }(std::allocator_arg, pool));
        CHECK(!sp);
        Status jst_sealed = co_await scope.join();
        CHECK(jst_sealed == sp);
        CHECK(grp.wait_sync().has_value());
    }

    co_return Status::ok();
}

// --- 12. R1 BLOCK + MAJOR targeted regression suite (P1-B1..B5, P1-M2, P2-B1..B2, P2-M1..M2, P3-04) ---

struct TrackedDtorValue {
    std::atomic<int>* dtor_counter = nullptr;
    int value = 0;

    TrackedDtorValue(std::atomic<int>* c, int v) noexcept : dtor_counter(c), value(v) {}
    TrackedDtorValue(const TrackedDtorValue&) = delete;
    TrackedDtorValue& operator=(const TrackedDtorValue&) = delete;
    TrackedDtorValue(TrackedDtorValue&& other) noexcept
        : dtor_counter(std::exchange(other.dtor_counter, nullptr)), value(other.value) {}
    TrackedDtorValue& operator=(TrackedDtorValue&& other) noexcept {
        if (this != &other) {
            if (dtor_counter != nullptr) {
                dtor_counter->fetch_add(1, std::memory_order_relaxed);
            }
            dtor_counter = std::exchange(other.dtor_counter, nullptr);
            value = other.value;
        }
        return *this;
    }
    ~TrackedDtorValue() noexcept {
        if (dtor_counter != nullptr) {
            dtor_counter->fetch_add(1, std::memory_order_relaxed);
        }
    }
};

// P1-M2: Custom arena returning an intentionally misaligned pointer (offset +8) without kAlignment.
struct MisalignedArena {
    alignas(64) unsigned char buf[4096]{};
    int alloc_calls = 0;
    int dealloc_calls = 0;
    void* last_alloc = nullptr;
    void* last_dealloc = nullptr;

    void* allocate(std::size_t) noexcept {
        ++alloc_calls;
        last_alloc = buf + 8u; // Intentionally NOT 64B-aligned!
        return last_alloc;
    }
    void deallocate(void* ptr, std::size_t) noexcept {
        ++dealloc_calls;
        last_dealloc = ptr;
    }
};

static StatusTask misaligned_arena_coro(std::allocator_arg_t, MisalignedArena&) {
    co_return Status::ok();
}

static void test_r1_blocks_and_majors(Engine& eng, ByteGate& gate, CoroCqDispatcher& disp, TestPool& pool) {
    // P1-B1: External CQ with host events (bogus non-null pointer + nullptr + OrderedCommitter)
    // alongside coroutine CQ events — drain_once() must NEVER dereference unknown user_ctx!
    {
        auto cq_r = CompletionQueue::create({});
        CHECK(cq_r.has_value());
        CompletionQueue ext_cq = std::move(*cq_r);

        struct HostDemuxState {
            int non_null_hits = 0;
            int null_hits = 0;
            int committer_hits = 0;
            void* bogus_ptr = reinterpret_cast<void*>(static_cast<std::uintptr_t>(0x1234u));
            int comm_tag_marker = 77;
        } host_state;

        auto on_ext_event = [](void* ctx, const slc_cq_event_t* ev) noexcept {
            auto* st = static_cast<HostDemuxState*>(ctx);
            if (ev->user_ctx == st->bogus_ptr) {
                ++st->non_null_hits;
            } else if (ev->user_ctx == nullptr) {
                ++st->null_hits;
            } else if (ev->user_ctx == &st->comm_tag_marker) {
                ++st->committer_hits;
            }
        };

        CoroCqDispatcher ext_disp;
        CHECK(ext_disp.bind_external(ext_cq.ref(), nullptr, nullptr, on_ext_event, &host_state).has_value());

        CqNode host_node1;
        CqNode host_node2;
        CHECK(slc_cq_post(ext_cq.native_handle(), host_node1.raw(), host_state.bogus_ptr, 1u, SLC_OK) == SLC_OK);
        CHECK(slc_cq_post(ext_cq.native_handle(), host_node2.raw(), nullptr, 2u, SLC_OK) == SLC_OK);

        auto comm_r = OrderedCommitter::create(
            eng, 1u, 1u,
            [](uint32_t, void*, void*) noexcept -> slc_err_t { return SLC_OK; },
            nullptr, nullptr);
        CHECK(comm_r.has_value());
        OrderedCommitter comm = std::move(*comm_r);
        CqNode comm_node;
        CHECK(comm.notify_on_done(ext_cq, comm_node, &host_state.comm_tag_marker, 3u).has_value());
        int dummy_art = 1;
        CHECK(comm.submit(0u, &dummy_art).has_value());

        // Also run a real coroutine awaiting on the same external CQ!
        std::atomic<int> coro_done{0};
        auto coro_task = [](std::allocator_arg_t,
                            TestPool&,
                            Engine& e,
                            CoroCqDispatcher& d,
                            std::atomic<int>* done) -> StatusTask {
            auto g_r = TaskGroup::create(e, LaneClass::fast);
            CHECK(g_r.has_value());
            TaskGroup g = std::move(*g_r);
            CHECK(g.seal().has_value());
            Status st = co_await coro::wait_drained(g, d);
            CHECK(st.has_value());
            done->store(1, std::memory_order_release);
            co_return Status::ok();
        }(std::allocator_arg, pool, eng, ext_disp, &coro_done);

        // Drive external CQ manually
        auto aw = std::move(coro_task).operator co_await();
        auto h = aw.await_suspend(std::noop_coroutine());
        h.resume();
        while (coro_done.load(std::memory_order_acquire) == 0 ||
               host_state.committer_hits == 0) {
            (void)ext_disp.drain_once();
            std::this_thread::yield();
        }
        CHECK(aw.await_resume().has_value());
        CHECK(host_state.non_null_hits == 1);
        CHECK(host_state.null_hits == 1);
        CHECK(host_state.committer_hits == 1);
        CHECK(ext_disp.shutdown().has_value());
        CHECK(comm.close().has_value());

        // Also verify bind_external with nullptr external_event_fn safely ignores host events without crash
        CoroCqDispatcher ext_disp2;
        CHECK(ext_disp2.bind_external(ext_cq.ref()).has_value());
        CqNode host_node3;
        CHECK(slc_cq_post(ext_cq.native_handle(), host_node3.raw(), host_state.bogus_ptr, 4u, SLC_OK) == SLC_OK);
        (void)ext_disp2.drain_once();
        CHECK(ext_disp2.shutdown().has_value());
        CHECK(ext_cq.close().has_value());
        CHECK(ext_cq.destroy().has_value());
    }

    // P1-B3: Outer CancelCallbackNode outliving inner CancelSource after request_cancel()
    {
        CancelCallbackNode outer_node1;
        CancelCallbackNode outer_node2;
        int cb1_hits = 0;
        int cb2_hits = 0;
        struct SelfUnregCtx {
            CancelCallbackNode* node;
            int* hits;
        } self_ctx{&outer_node2, &cb2_hits};
        {
            CancelSource inner_src;
            CHECK(outer_node1.try_register(
                inner_src.token(),
                [](void* p) noexcept { ++(*static_cast<int*>(p)); },
                &cb1_hits));
            CHECK(outer_node2.try_register(
                inner_src.token(),
                [](void* p) noexcept {
                    auto* c = static_cast<SelfUnregCtx*>(p);
                    ++(*c->hits);
                    c->node->unregister(); // Self-unregister inside callback!
                },
                &self_ctx));
            CHECK(inner_src.request_cancel());
            CHECK(cb1_hits == 1 && cb2_hits == 1);
        } // inner_src destroyed while outer_node1 and outer_node2 are still alive!
        // outer_node1 & outer_node2 destructors run here -> MUST NOT UAF inner_src!
    }

    // P1-M-01: Zero-heap placement-storage test for CancelCallbackNode self-destruction
    // (is_dtor == true) directly inside its own cancel callback, with sibling nodes on both sides.
    {
        CancelCallbackNode sibling_a;
        CancelCallbackNode sibling_b;
        alignas(CancelCallbackNode) unsigned char node_storage[sizeof(CancelCallbackNode)];
        int a_hits = 0;
        int self_hits = 0;
        int b_hits = 0;
        {
            CancelSource cs;
            CHECK(sibling_a.try_register(
                cs.token(),
                [](void* p) noexcept { ++(*static_cast<int*>(p)); },
                &a_hits));

            auto* placed_node = ::new (static_cast<void*>(node_storage)) CancelCallbackNode();
            struct SelfDtorCtx {
                CancelCallbackNode* node;
                unsigned char*      storage;
                int*                hits;
            } sctx{placed_node, node_storage, &self_hits};
            CHECK(placed_node->try_register(
                cs.token(),
                [](void* p) noexcept {
                    auto* c = static_cast<SelfDtorCtx*>(p);
                    ++(*c->hits);
                    // Directly invoke destructor (is_dtor = true) inside callback & poison storage!
                    c->node->~CancelCallbackNode();
                    std::memset(c->storage, 0xDD, sizeof(CancelCallbackNode));
                },
                &sctx));

            CHECK(sibling_b.try_register(
                cs.token(),
                [](void* p) noexcept { ++(*static_cast<int*>(p)); },
                &b_hits));

            CHECK(cs.request_cancel());
            CHECK(!cs.request_cancel()); // Second cancel is a no-op; must not touch poisoned storage
            CHECK(a_hits == 1 && self_hits == 1 && b_hits == 1);
        } // ~CancelSource() runs here -> must not dereference destroyed/poisoned placed_node!
        // sibling_a & sibling_b destructors run cleanly here with no double-unlink.
    }

    // P1-B4: Default-constructed CoroCqDispatcher rejects try_acquire_user() until init()/bind_external()
    {
        CoroCqDispatcher d;
        CHECK(!d.try_acquire_user());
        // Failed bind_external keeps dispatcher closed
        CHECK(!d.bind_external(CqRef{}).has_value());
        CHECK(!d.try_acquire_user());
        // Successful init opens user acquisition
        CHECK(d.init().has_value());
        CHECK(d.try_acquire_user());
        d.release_user();
        CHECK(d.shutdown().has_value());
        CHECK(!d.try_acquire_user());
        // Re-init after clean shutdown works and re-opens
        CHECK(d.init().has_value());
        CHECK(d.try_acquire_user());
        d.release_user();
        CHECK(d.shutdown().has_value());
    }

    // P1-B5: ALL sync_wait overloads (including no-disp sync_wait(task) and sync_wait(eng, task))
    // detect reentrant drain_once() consumer stack and return Error::would_deadlock immediately!
    {
        auto probe = [](std::allocator_arg_t,
                        TestPool& p,
                        Engine& e,
                        CoroCqDispatcher& d) -> StatusTask {
            auto g_r = TaskGroup::create(e, LaneClass::fast);
            CHECK(g_r.has_value());
            TaskGroup g = std::move(*g_r);
            CHECK(g.seal().has_value());
            Status dst = co_await coro::wait_drained(g, d);
            CHECK(dst.has_value());
            CHECK(d.in_drain());

            auto st1 = coro::sync_wait(sym_step(std::allocator_arg, p, 1));
            CHECK(!st1.has_value() && st1.error() == Error::would_deadlock);
            auto st2 = coro::sync_wait(e, sym_step(std::allocator_arg, p, 2));
            CHECK(!st2.has_value() && st2.error() == Error::would_deadlock);
            co_return Status::ok();
        };
        CHECK(coro::sync_wait(eng, probe(std::allocator_arg, pool, eng, disp), disp).has_value());
    }

    // P1-M2: Misaligned custom Arena pointer rejected in BOTH Debug and Release, returned to Arena
    {
        MisalignedArena bad_arena;
        auto t = misaligned_arena_coro(std::allocator_arg, bad_arena);
        CHECK(t.alloc_failed());
        CHECK(bad_arena.alloc_calls == 1);
        CHECK(bad_arena.dealloc_calls == 1);
        CHECK(bad_arena.last_dealloc == bad_arena.last_alloc);
        Status st = coro::sync_wait(std::move(t));
        CHECK(!st && st.error() == Error::no_mem);
        // P3-03 noexcept symmetry: second sync_wait on consumed OOM task returns invalid_arg
        CHECK(!t.alloc_failed());
        Status st2 = coro::sync_wait(std::move(t));
        CHECK(!st2 && st2.error() == Error::invalid_arg);
    }

    // P2-B1: Overlapping second join() & spawn() during active join() on same thread
    {
        auto blocker = gate.try_acquire(LaneClass::fast, 512);
        CHECK(blocker.has_value());

        ScopeSlot<Status> slots[2];
        CoroScope<Status> scope(
            Span<ScopeSlot<Status>>(slots, 2u), disp, EngineScheduler(eng));

        auto child_waiter = [](std::allocator_arg_t, TestPool&, ByteGate& g, Engine& e) -> StatusTask {
            auto l = co_await coro::acquire(g, LaneClass::fast, 256, EngineScheduler(e));
            co_return l.has_value() ? Status::ok() : Status(l.error());
        };
        CHECK(scope.spawn(0u, child_waiter(std::allocator_arg, pool, gate, eng)).has_value());

        // Start first joiner A manually so it suspends in kScopeJoining state
        std::atomic<int> join_a_done{0};
        auto joiner_a = [](std::allocator_arg_t,
                           TestPool&,
                           CoroScope<Status>& sc,
                           std::atomic<int>* done) -> StatusTask {
            Status j = co_await sc.join();
            done->store(1, std::memory_order_release);
            co_return j;
        }(std::allocator_arg, pool, scope, &join_a_done);

        auto aw_a = std::move(joiner_a).operator co_await();
        auto h_a = aw_a.await_suspend(std::noop_coroutine());
        h_a.resume(); // Suspends inside scope.join()!

        // While joiner A is suspended:
        // 1. Overlapping joiner B MUST immediately return Error::busy without clobbering A!
        auto join_b_st = coro::sync_wait(
            [](std::allocator_arg_t, TestPool&, CoroScope<Status>& sc) -> StatusTask {
                const Status j = co_await sc.join();
                co_return j;
            }(std::allocator_arg, pool, scope));
        CHECK(!join_b_st && join_b_st.error() == Error::busy);

        // 2. Spawning while kScopeJoining MUST return Error::overloaded!
        Status sp_during_join = scope.spawn(
            1u, [](std::allocator_arg_t, TestPool&) -> StatusTask { co_return Status::ok(); }(
                    std::allocator_arg, pool));
        CHECK(!sp_during_join && sp_during_join.error() == Error::overloaded);

        // Now release gate so child finishes and wakes joiner A cleanly!
        {
            Lease release_blocker = std::move(*blocker);
            (void)release_blocker;
        }
        while (join_a_done.load(std::memory_order_acquire) == 0) {
            (void)disp.drain_once();
            std::this_thread::yield();
        }
        CHECK(aw_a.await_resume().has_value());
    }

    // P2-B2: Sequential ScopeSlot reuse without reset() returns Error::busy & preserves old result;
    // explicit slot.reset() invokes old result's destructor before reuse!
    {
        std::atomic<int> dtor_count{0};
        ScopeSlot<TrackedDtorValue> slots[1];
        {
            CoroScope<TrackedDtorValue> s1(
                Span<ScopeSlot<TrackedDtorValue>>(slots, 1u), EngineScheduler(eng));
            CHECK(s1.spawn(
                0u,
                [](std::allocator_arg_t, TestPool&, std::atomic<int>* c) -> Task<TrackedDtorValue> {
                    co_return TrackedDtorValue(c, 11);
                }(std::allocator_arg, pool, &dtor_count)).has_value());
            CHECK(coro::sync_wait(
                eng,
                [](std::allocator_arg_t, TestPool&, CoroScope<TrackedDtorValue>& sc) -> StatusTask {
                    const Status j = co_await sc.join();
                    co_return j;
                }(std::allocator_arg, pool, s1)).has_value());
        }
        CHECK(slots[0].occupied() && slots[0].result().has_value() && slots[0].result()->value == 11);
        CHECK(dtor_count.load(std::memory_order_acquire) == 0);

        // Reusing slots[0] WITHOUT reset() MUST fail with Error::busy and keep old object alive!
        {
            CoroScope<TrackedDtorValue> s2(
                Span<ScopeSlot<TrackedDtorValue>>(slots, 1u), EngineScheduler(eng));
            Status sp = s2.spawn(
                0u,
                [](std::allocator_arg_t, TestPool&, std::atomic<int>* c) -> Task<TrackedDtorValue> {
                    co_return TrackedDtorValue(c, 22);
                }(std::allocator_arg, pool, &dtor_count));
            CHECK(!sp && sp.error() == Error::busy);
            CHECK(s2.spawned_count() == 0u);
            CHECK(dtor_count.load(std::memory_order_acquire) == 0);
            CHECK(slots[0].result()->value == 11);
        }

        // Explicit reset() destroys old TrackedDtorValue (dtor_count == 1) and permits clean reuse!
        slots[0].reset();
        CHECK(!slots[0].occupied());
        CHECK(dtor_count.load(std::memory_order_acquire) == 1);
        {
            CoroScope<TrackedDtorValue> s3(
                Span<ScopeSlot<TrackedDtorValue>>(slots, 1u), EngineScheduler(eng));
            CHECK(s3.spawn(
                0u,
                [](std::allocator_arg_t, TestPool&, std::atomic<int>* c) -> Task<TrackedDtorValue> {
                    co_return TrackedDtorValue(c, 33);
                }(std::allocator_arg, pool, &dtor_count)).has_value());
            CHECK(coro::sync_wait(
                eng,
                [](std::allocator_arg_t, TestPool&, CoroScope<TrackedDtorValue>& sc) -> StatusTask {
                    const Status j = co_await sc.join();
                    co_return j;
                }(std::allocator_arg, pool, s3)).has_value());
            CHECK(slots[0].result().has_value() && slots[0].result()->value == 33);
        }
    }

    // P2-M1: Duplicate ordinal in ungrouped CoroScope tie-breaks deterministically by slot_idx
    for (int order = 0; order < 2; ++order) {
        std::atomic<int> gate_flag{0};
        ScopeSlot<Status> slots[2];
        CoroScope<Status> scope(
            Span<ScopeSlot<Status>>(slots, 2u), EngineScheduler(eng), GroupPolicy::collect_all);
        auto make_dup = [](std::allocator_arg_t,
                           TestPool&,
                           std::atomic<int>* flag,
                           bool wait_first,
                           Error err) -> StatusTask {
            if (wait_first) {
                while (flag->load(std::memory_order_acquire) == 0) {
                    std::this_thread::yield();
                }
            } else {
                flag->store(1, std::memory_order_release);
            }
            co_return err;
        };
        // Same ordinal (5) for both slot 0 (no_mem) and slot 1 (timeout); reverse completion order!
        CHECK(scope.spawn(5u, make_dup(std::allocator_arg, pool, &gate_flag, order == 1, Error::no_mem)).has_value());
        CHECK(scope.spawn(5u, make_dup(std::allocator_arg, pool, &gate_flag, order == 0, Error::timeout)).has_value());
        const Status jst = coro::sync_wait(
            eng,
            [](std::allocator_arg_t, TestPool&, CoroScope<Status>& sc) -> StatusTask {
                const Status j = co_await sc.join();
                co_return j;
            }(std::allocator_arg, pool, scope));
        CHECK(!jst && jst.error() == Error::no_mem);
        CHECK(scope.first_error().ordinal == 5u && scope.first_error().error() == Error::no_mem);
    }

    // P2-M2: Non-null default-constructed (invalid) TaskGroup* fails with invalid_arg, never degrades
    {
        TaskGroup invalid_grp{};
        CHECK(!invalid_grp.valid());
        std::atomic<int> child_ran{0};
        ScopeSlot<Status> slots[1];
        CoroScope<Status> scope(Span<ScopeSlot<Status>>(slots, 1u),
                                EngineScheduler(eng),
                                GroupPolicy::fail_fast,
                                CancelToken{},
                                &invalid_grp);
        Status sp = scope.spawn(
            0u,
            [](std::allocator_arg_t, TestPool&, std::atomic<int>* ran) -> StatusTask {
                ran->store(1, std::memory_order_release);
                co_return Status::ok();
            }(std::allocator_arg, pool, &child_ran));
        CHECK(!sp && sp.error() == Error::invalid_arg);
        CHECK(scope.spawned_count() == 0u);
        const Status jst = coro::sync_wait(
            eng,
            [](std::allocator_arg_t, TestPool&, CoroScope<Status>& sc) -> StatusTask {
                const Status j = co_await sc.join();
                co_return j;
            }(std::allocator_arg, pool, scope));
        CHECK(!jst && jst.error() == Error::invalid_arg);
        CHECK(child_ran.load(std::memory_order_acquire) == 0);
    }

    // P3-04: Mid-loop spawn rejection (k-th spawn rejected) preserves original error without hanging
    {
        auto grp_r = TaskGroup::create(eng, LaneClass::fast);
        CHECK(grp_r.has_value());
        TaskGroup grp = std::move(*grp_r);

        auto comm_r = OrderedCommitter::create(
            eng, 4u, 4u,
            [](uint32_t, void*, void*) noexcept -> slc_err_t { return SLC_OK; },
            nullptr, nullptr);
        CHECK(comm_r.has_value());
        OrderedCommitter comm = std::move(*comm_r);

        auto pipeline_reject_root = [](std::allocator_arg_t,
                                       TestPool& p,
                                       Engine& e,
                                       TaskGroup& g,
                                       OrderedCommitter& cm,
                                       CoroCqDispatcher& d) -> StatusTask {
            // Only 2 slots for 4 items -> 3rd spawn fails with Error::overloaded!
            ScopeSlot<Status> slots[2];
            CoroScope<Status> scope(Span<ScopeSlot<Status>>(slots, 2u),
                                    d,
                                    EngineScheduler(e),
                                    GroupPolicy::fail_fast,
                                    CancelToken{},
                                    &g);
            Status first_spawn_err = Status::ok();
            for (uint32_t i = 0u; i < 4u; ++i) {
                Status sp = scope.spawn(
                    i,
                    [](std::allocator_arg_t, TestPool&) -> StatusTask {
                        co_return Status::ok();
                    }(std::allocator_arg, p));
                if (!sp) {
                    first_spawn_err = sp;
                    break;
                }
            }
            const Status join_st = co_await scope.join();
            const Status seal_st = g.seal();
            if (!seal_st) {
                co_return !first_spawn_err ? first_spawn_err : (!join_st ? join_st : seal_st);
            }
            const Status drain_st = co_await coro::wait_drained(g, d);
            if (!first_spawn_err) {
                co_return first_spawn_err;
            }
            if (!join_st) {
                co_return join_st;
            }
            if (!drain_st) {
                co_return drain_st;
            }
            const Status done_st = co_await coro::wait_done(cm, d);
            co_return done_st;
        };

        const auto t0 = std::chrono::steady_clock::now();
        const Status st = coro::sync_wait(
            eng,
            pipeline_reject_root(std::allocator_arg, pool, eng, grp, comm, disp),
            disp);
        const auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                            std::chrono::steady_clock::now() - t0)
                            .count();
        CHECK(!st && st.error() == Error::overloaded);
        CHECK(ms < 5000);
        CHECK(comm.close().has_value());
    }

    // I-03 + Integ-F3: Two-phase deterministic observation proving ordinal 4 reports
    // (4, over_budget) to TaskGroup FIRST, and ordinal 2 subsequently overrides min_error()
    // to (2, timeout); verifies both slot results and post-seal/wait_sync min_error().
    {
        auto grp_r = TaskGroup::create(eng, LaneClass::fast);
        CHECK(grp_r.has_value());
        TaskGroup grp = std::move(*grp_r);
        std::atomic<int> allow_ord2{0};
        ScopeSlot<Status> slots[2];
        CoroScope<Status> scope(Span<ScopeSlot<Status>>(slots, 2u),
                                EngineScheduler(eng),
                                GroupPolicy::collect_all,
                                CancelToken{},
                                &grp);
        CHECK(scope.spawn(4u, [](std::allocator_arg_t, TestPool&) -> StatusTask {
            co_return Error::over_budget;
        }(std::allocator_arg, pool)).has_value());
        CHECK(scope.spawn(2u, [](std::allocator_arg_t, TestPool&, std::atomic<int>* gate_flag) -> StatusTask {
            while (gate_flag->load(std::memory_order_acquire) == 0) {
                std::this_thread::yield();
            }
            co_return Error::timeout;
        }(std::allocator_arg, pool, &allow_ord2)).has_value());

        // Phase 1: Deterministically observe TaskGroup receiving (4, over_budget) before allowing ordinal 2.
        const auto phase1_deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
        bool observed_ord4 = false;
        while (std::chrono::steady_clock::now() < phase1_deadline) {
            auto me1 = grp.min_error();
            if (me1.has_value() && me1->has_error()) {
                CHECK(me1->ordinal == 4u && me1->error() == Error::over_budget);
                observed_ord4 = true;
                break;
            }
            std::this_thread::yield();
        }
        CHECK(observed_ord4);

        // Phase 2: Release ordinal 2 so it reports (2, timeout) and overrides min_error().
        allow_ord2.store(1, std::memory_order_release);

        const Status jst = coro::sync_wait(
            eng,
            [](std::allocator_arg_t, TestPool&, CoroScope<Status>& sc) -> StatusTask {
                const Status j = co_await sc.join();
                co_return j;
            }(std::allocator_arg, pool, scope));
        CHECK(!jst && jst.error() == Error::timeout);
        CHECK(!slots[0].result().has_value() && slots[0].result().error() == Error::over_budget);
        CHECK(!slots[1].result().has_value() && slots[1].result().error() == Error::timeout);
        CHECK(scope.first_error().ordinal == 2u && scope.first_error().error() == Error::timeout);
        auto me2 = grp.min_error();
        CHECK(me2.has_value() && me2->has_error());
        CHECK(me2->ordinal == 2u && me2->error() == Error::timeout);
        CHECK(grp.seal().has_value());
        CHECK(grp.wait_sync().has_value());
        auto me_final = grp.min_error();
        CHECK(me_final.has_value() && me_final->has_error());
        CHECK(me_final->ordinal == 2u && me_final->error() == Error::timeout);
    }

    // P2-M-01: GroupDrainAwaiter / CommitterDoneAwaiter must return Error::invalid_arg (not
    // Error::engine_closing) when cq_disp_ is null or local group_/committer_ is invalid.
    {
        auto grp_r = TaskGroup::create(eng, LaneClass::fast);
        CHECK(grp_r.has_value());
        TaskGroup grp = std::move(*grp_r);
        CHECK(grp.seal().has_value());

        GroupDrainAwaiter gd_null_disp(grp.ref(), nullptr, CancelToken{}, 0u);
        CHECK(gd_null_disp.await_ready());
        const Status gd_st = gd_null_disp.await_resume();
        CHECK(!gd_st && gd_st.error() == Error::invalid_arg);

        auto comm_r = OrderedCommitter::create(
            eng, 1u, 1u,
            [](uint32_t, void*, void*) noexcept -> slc_err_t { return SLC_OK; },
            nullptr, nullptr);
        CHECK(comm_r.has_value());
        OrderedCommitter comm = std::move(*comm_r);
        CommitterDoneAwaiter cd_null_disp(comm.native_handle(), nullptr, 0u);
        CHECK(cd_null_disp.await_ready());
        const Status cd_st = cd_null_disp.await_resume();
        CHECK(!cd_st && cd_st.error() == Error::invalid_arg);
        CHECK(comm.close().has_value());
    }
}

} // namespace

// v0.5.1 R1 B2 & B3 regression types: immovable awaitables (member & ADL operator co_await)
// + immovable direct awaiter with poisoned operator& and explicit operator bool() await_ready().
struct ExplicitBoolFlag {
    bool v;
    explicit operator bool() const noexcept { return v; }
};

struct PoisonedAddrExplicitBoolAwaiter {
    int val = 0;
    PoisonedAddrExplicitBoolAwaiter(int v) noexcept : val(v) {}
    PoisonedAddrExplicitBoolAwaiter(const PoisonedAddrExplicitBoolAwaiter&) = delete;
    PoisonedAddrExplicitBoolAwaiter(PoisonedAddrExplicitBoolAwaiter&&) = delete;
    void operator&() const = delete;
    ExplicitBoolFlag await_ready() const noexcept { return ExplicitBoolFlag{true}; }
    void await_suspend(std::coroutine_handle<>) const noexcept {}
    int await_resume() const noexcept { return val; }
};

struct MemberCoAwaitImmovable {
    int val = 0;
    explicit MemberCoAwaitImmovable(int v) noexcept : val(v) {}
    MemberCoAwaitImmovable(const MemberCoAwaitImmovable&) = delete;
    MemberCoAwaitImmovable(MemberCoAwaitImmovable&&) = delete;
    struct Awaiter {
        int val;
        bool await_ready() const noexcept { return true; }
        void await_suspend(std::coroutine_handle<>) const noexcept {}
        int await_resume() const noexcept { return val; }
    };
    Awaiter operator co_await() & noexcept { return Awaiter{val + 10}; }
};

namespace adl_coawait_ns {
struct AdlCoAwaitImmovable {
    int val = 0;
    explicit AdlCoAwaitImmovable(int v) noexcept : val(v) {}
    AdlCoAwaitImmovable(const AdlCoAwaitImmovable&) = delete;
    AdlCoAwaitImmovable(AdlCoAwaitImmovable&&) = delete;
};
struct AdlAwaiter {
    int val;
    bool await_ready() const noexcept { return true; }
    void await_suspend(std::coroutine_handle<>) const noexcept {}
    int await_resume() const noexcept { return val; }
};
inline AdlAwaiter operator co_await(AdlCoAwaitImmovable& x) noexcept {
    return AdlAwaiter{x.val + 20};
}
} // namespace adl_coawait_ns

// R2 P1-F4: immovable awaiter whose await_suspend only accepts rvalue coroutine_handle&& and returns false.
struct RvalueHandleFalseAwaiter {
    int val = 0;
    explicit RvalueHandleFalseAwaiter(int v) noexcept : val(v) {}
    RvalueHandleFalseAwaiter(const RvalueHandleFalseAwaiter&) = delete;
    RvalueHandleFalseAwaiter(RvalueHandleFalseAwaiter&&) = delete;
    bool await_ready() const noexcept { return false; }
    bool await_suspend(std::coroutine_handle<>&&) const noexcept { return false; }
    int await_resume() const noexcept { return val; }
};

coro::Task<int> test_v051_immovable_awaitables(std::allocator_arg_t, TestPool&) {
    MemberCoAwaitImmovable mem_aw{100};
    adl_coawait_ns::AdlCoAwaitImmovable adl_aw{200};
    int a = co_await mem_aw;
    int b = co_await adl_aw;
    int c = co_await PoisonedAddrExplicitBoolAwaiter{300};
    int d = co_await RvalueHandleFalseAwaiter{400};
    co_return a + b + c + d;
}

coro::Task<void> test_v051_immovable_awaitables_void(std::allocator_arg_t, TestPool&, int* out) {
    MemberCoAwaitImmovable mem_aw{1};
    adl_coawait_ns::AdlCoAwaitImmovable adl_aw{2};
    int a = co_await mem_aw;
    int b = co_await adl_aw;
    int c = co_await PoisonedAddrExplicitBoolAwaiter{3};
    *out = a + b + c;
    co_return;
}

int main() {
    test_compile_time_contracts();

    auto eng_r = Engine::create({.compute_threads = 3});
    CHECK(eng_r.has_value());
    Engine eng = std::move(*eng_r);

    auto gate_r = ByteGate::create_ex(eng, {.total_bytes = 512, .fast_reserve_bytes = 128, .prealloc_lease_slots = 32});
    CHECK(gate_r.has_value());
    ByteGate gate = std::move(*gate_r);

    auto lane_ops = LaneOps::for_permit_with_id<AccelPermit>();
    LaneConfig lcfg{};
    lcfg.capacity_k = 2u;
    lcfg.fast_reserve_k = 1u;
    auto tlane_r = TypedTokenResourceLane<AccelPermit>::create_ex(eng, lcfg, lane_ops);
    CHECK(tlane_r.has_value());
    TypedTokenResourceLane<AccelPermit> tlane = std::move(*tlane_r);

    auto rlane_r = ResourceLane::create(eng, 2u, 1u);
    CHECK(rlane_r.has_value());
    ResourceLane rlane = std::move(*rlane_r);

    CoroCqDispatcher disp;
    CHECK(disp.init().has_value());

    static TestPool pool;

    // 2. Pool 64B alignment
    {
        auto r = coro::sync_wait(eng, align64_pool_coro(std::allocator_arg, pool, eng, Align64{3u, 4u}));
        CHECK(r.has_value() && r->a == 14u && r->b == 26u);
    }

    // 3. Custom error domain ExpectedTask<int, AppErr>
    {
        auto ok = coro::sync_wait(custom_err_coro(std::allocator_arg, pool, false));
        CHECK(ok.has_value() && *ok == 78);
        auto err = coro::sync_wait(custom_err_coro(std::allocator_arg, pool, true));
        CHECK(!err.has_value() && err.error() == AppErr::bad_input);
    }

    // 4. Nested Task current_env()
    {
        std::atomic<uint32_t> out_val{0u};
        auto wrapper = [](std::allocator_arg_t, TestPool& p, Engine& e, std::atomic<uint32_t>* out) -> StatusTask {
            ScopeSlot<Status> s[1];
            CoroScope<Status> scope(Span<ScopeSlot<Status>>(s, 1u), EngineScheduler(e));
            CHECK(scope.spawn(5u, nested_env_parent(std::allocator_arg, p, out)).has_value());
            Status jst = co_await scope.join();
            co_return jst;
        };
        CHECK(coro::sync_wait(eng, wrapper(std::allocator_arg, pool, eng, &out_val)).has_value());
        CHECK(out_val.load(std::memory_order_acquire) == 50u);
    }

    // 5. Empty/moved-from Task (F7)
    {
        auto r = coro::sync_wait(await_empty_task_coro(std::allocator_arg, pool));
        CHECK(r.has_value() && *r == 99);
        ExpectedTask<int, Error> empty{};
        auto r2 = coro::sync_wait(std::move(empty));
        CHECK(!r2.has_value() && r2.error() == Error::invalid_arg);
    }

    // 6. Pool OOM
    {
        TinyPool tpool;
        auto t1 = tiny_coro(std::allocator_arg, tpool, 1);
        auto t2 = tiny_coro(std::allocator_arg, tpool, 2);
        CHECK(t1.valid() && !t1.alloc_failed());
        CHECK(!t2.valid() && t2.alloc_failed());
        auto r2 = coro::sync_wait(std::move(t2));
        CHECK(!r2.has_value() && r2.error() == Error::no_mem);
        auto r1 = coro::sync_wait(std::move(t1));
        CHECK(r1.has_value() && *r1 == 1);
        CHECK(tpool.in_use() == 0u);
    }

    // 7. Symmetric Transfer stack depth
    {
#if defined(__GNUC__) && !defined(__clang__) && (defined(__SANITIZE_ADDRESS__) || defined(__SANITIZE_THREAD__))
        // GCC Bug 100897: sanitizer instrumentation disables sibling-call tail recursion
        // on C++20 coroutine symmetric transfer and adds stack redzones/epilogues per frame.
        constexpr int kSteps = 2'000;
#elif defined(__OPTIMIZE__)
        constexpr int kSteps = 100000;
#else
        constexpr int kSteps = 4000;
#endif
        auto r = coro::sync_wait(sym_loop(std::allocator_arg, pool, kSteps));
        CHECK(r.has_value() && *r == kSteps);
    }

    // 8. All 5 awaiters
    {
        CHECK(coro::sync_wait(
                  eng,
                  all_awaiters_coro(std::allocator_arg, pool, eng, gate, tlane, rlane, disp),
                  disp)
                  .has_value());
    }

    // 9. Worker deadlock probe & A6 reentrant CQ sync_wait probe
    {
        CHECK(coro::sync_wait(eng, worker_deadlock_probe(std::allocator_arg, pool, eng)).has_value());
        CHECK(coro::sync_wait(eng, reentrant_cq_via_group_probe(std::allocator_arg, pool, eng, disp), disp).has_value());
    }

    // 10. fail_fast primary isolation (M05-R2-01)
    {
        CHECK(coro::sync_wait(
                  eng,
                  test_fail_fast_primary_isolation(std::allocator_arg, pool, eng, gate, disp),
                  disp)
                  .has_value());
    }

    // 10b. v0.5.1 R1 B2 & B3 + R2 P1-F4: immovable member/ADL operator co_await + poisoned & + explicit bool + rvalue await_suspend
    {
        int r = coro::sync_wait(test_v051_immovable_awaitables(std::allocator_arg, pool));
        CHECK(r == (110 + 220 + 300 + 400));
        int void_sum = 0;
        coro::sync_wait(test_v051_immovable_awaitables_void(std::allocator_arg, pool, &void_sum));
        CHECK(void_sum == (11 + 22 + 3));
    }

    // 11. Prelaunch abort, A1, A7, A8, F2 + I-03
    {
        CHECK(coro::sync_wait(eng, test_prelaunch_abort_and_a7(std::allocator_arg, pool, eng)).has_value());
    }

    // 12. R1 BLOCK + MAJOR targeted regressions (P1-B1..B5, P1-M2, P2-B1..B2, P2-M1..M2, P3-04)
    test_r1_blocks_and_majors(eng, gate, disp, pool);

    CHECK(pool.in_use() == 0u);
    CHECK(disp.shutdown().has_value());
    std::printf("test_v05_coro_noexcept passed\n");
    return 0;
}
