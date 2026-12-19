// C++20 M2 modernization tests: Bug #5, Concepts, when_any, CoroManualPullBridge.
// Verified in BOTH:
//   -fno-exceptions -fno-rtti -DSLUICE_CXX_FORBID_HEAP_ALLOC=1 -Wall -Wextra -Werror
//   and exceptions-enabled mode (coro_exceptions.hpp).

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <new>
#include <thread>
#include <type_traits>
#include <utility>

#include <sluice/cxx/coro.hpp>

#if defined(__cpp_exceptions) || defined(__EXCEPTIONS) || defined(_CPPUNWIND)
#  include <sluice/cxx/coro_exceptions.hpp>
#  define SLUICE_TEST_M2_HAS_EXCEPTIONS 1
#else
#  define SLUICE_TEST_M2_HAS_EXCEPTIONS 0
#endif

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

using TestPool = CoroFramePool<8192u, 32u>;

struct ExplicitBool {
    bool v = false;
    explicit operator bool() const noexcept { return v; }
};

struct ValidDirectAwaiter {
    int v = 0;
    bool await_ready() const noexcept { return true; }
    void await_suspend(std::coroutine_handle<>) const noexcept {}
    int await_resume() const noexcept { return v; }
};

struct ValidBoolSuspendAwaiter {
    bool await_ready() const noexcept { return false; }
    bool await_suspend(std::coroutine_handle<>) const noexcept { return false; }
    void await_resume() const noexcept {}
};

struct ValidSymSuspendAwaiter {
    bool await_ready() const noexcept { return false; }
    std::coroutine_handle<> await_suspend(std::coroutine_handle<>) const noexcept {
        return std::noop_coroutine();
    }
    int await_resume() const noexcept { return 7; }
};

struct ValidRvalueHandleAwaiter {
    ValidRvalueHandleAwaiter() noexcept = default;
    ValidRvalueHandleAwaiter(const ValidRvalueHandleAwaiter&) = delete;
    ValidRvalueHandleAwaiter(ValidRvalueHandleAwaiter&&) = delete;
    void operator&() const = delete;
    ExplicitBool await_ready() const noexcept { return ExplicitBool{true}; }
    bool await_suspend(std::coroutine_handle<>&&) const noexcept { return false; }
    int await_resume() const noexcept { return 42; }
};

struct BadEmpty {};

struct BadAwaitReadyVoid {
    void await_ready() const noexcept {}
    void await_suspend(std::coroutine_handle<>) const noexcept {}
    void await_resume() const noexcept {}
};

struct BadAwaitReadyEmpty {
    BadEmpty await_ready() const noexcept { return {}; }
    void await_suspend(std::coroutine_handle<>) const noexcept {}
    void await_resume() const noexcept {}
};

struct BadAwaitSuspendRet {
    bool await_ready() const noexcept { return true; }
    int await_suspend(std::coroutine_handle<>) const noexcept { return 0; }
    void await_resume() const noexcept {}
};

struct BadMissingAwaitResume {
    bool await_ready() const noexcept { return true; }
    void await_suspend(std::coroutine_handle<>) const noexcept {}
};

struct MemberAwaitable {
    MemberAwaitable() noexcept = default;
    MemberAwaitable(const MemberAwaitable&) = delete;
    MemberAwaitable(MemberAwaitable&&) = delete;
    ValidDirectAwaiter operator co_await() & noexcept { return ValidDirectAwaiter{11}; }
};

struct BadMemberAwaitable {
    int operator co_await() const noexcept { return 0; }
};

namespace adl_ns {
struct AdlAwaitable {
    int v = 0;
    explicit AdlAwaitable(int x) noexcept : v(x) {}
    AdlAwaitable(const AdlAwaitable&) = delete;
    AdlAwaitable(AdlAwaitable&&) = delete;
};
inline ValidDirectAwaiter operator co_await(AdlAwaitable& x) noexcept {
    return ValidDirectAwaiter{x.v + 5};
}
} // namespace adl_ns

struct CustomNoexceptArena {
    void* allocate(std::size_t) noexcept { return nullptr; }
    void deallocate(void*, std::size_t) noexcept {}
};

struct BadThrowingArena {
    void* allocate(std::size_t) { return nullptr; }
    void deallocate(void*, std::size_t) noexcept {}
};

struct BadRetArena {
    int* allocate(std::size_t) noexcept { return nullptr; }
    void deallocate(void*, std::size_t) noexcept {}
};

struct BadMissingDeallocArena {
    void* allocate(std::size_t) noexcept { return nullptr; }
};

struct CustomErr {
    int code = 0;
};

struct alignas(128) OverAlignedVal {
    uint64_t x = 0u;
};

struct ThrowingMoveVal {
    int v = 0;
    ThrowingMoveVal(int x) noexcept : v(x) {}
    ThrowingMoveVal(ThrowingMoveVal&& o) noexcept(false) : v(o.v) {}
    ThrowingMoveVal& operator=(ThrowingMoveVal&& o) noexcept(false) {
        v = o.v;
        return *this;
    }
};

struct MoveOnlyNothrowVal {
    int v = 0;
    explicit MoveOnlyNothrowVal(int x) noexcept : v(x) {}
    MoveOnlyNothrowVal(const MoveOnlyNothrowVal&) = delete;
    MoveOnlyNothrowVal& operator=(const MoveOnlyNothrowVal&) = delete;
    MoveOnlyNothrowVal(MoveOnlyNothrowVal&& o) noexcept : v(o.v) { o.v = -1; }
    MoveOnlyNothrowVal& operator=(MoveOnlyNothrowVal&& o) noexcept {
        v = o.v;
        o.v = -1;
        return *this;
    }
};

struct NothrowLeafFn {
    Status operator()(uint32_t, void*) noexcept { return Status::ok(); }
};

struct ThrowingLeafFn {
    Status operator()(uint32_t, void*) { return Status::ok(); }
};

static_assert(SLUICE_CXX_HAS_CONCEPTS == 1, "M2 test expects C++20 concepts");

// --- 1. Compile-time tests: Bug #5 + Concepts positive/negative cases ---
static void test_compile_time_bug5_and_concepts() {
    // Bug #5: UnwrapAwaiter must yield void (NOT const void) for const Status&
    using PStat = coro::detail::TaskPromise<Status>;
    using ConstStatAw = coro::detail::UnwrapAwaiter<const Status&, PStat>;
    using MutStatAw = coro::detail::UnwrapAwaiter<Status&, PStat>;
    using RvalStatAw = coro::detail::UnwrapAwaiter<Status, PStat>;
    static_assert(std::is_same_v<decltype(std::declval<ConstStatAw&>().await_resume()), void>);
    static_assert(std::is_same_v<decltype(std::declval<MutStatAw&>().await_resume()), void>);
    static_assert(std::is_same_v<decltype(std::declval<RvalStatAw&>().await_resume()), void>);

    // Awaiter positive & negative
    static_assert(Awaiter<ValidDirectAwaiter>);
    static_assert(Awaiter<ValidBoolSuspendAwaiter>);
    static_assert(Awaiter<ValidSymSuspendAwaiter>);
    static_assert(Awaiter<ValidRvalueHandleAwaiter>);
    static_assert(Awaiter<EngineScheduleAwaiter>);
    static_assert(Awaiter<YieldOnCqAwaiter>);
    static_assert(Awaiter<CommitterReadyAwaiter>);
    static_assert(Awaiter<WhenAnyAwaiter<EngineScheduler, int>>);
    static_assert(!Awaiter<void>);
    static_assert(!Awaiter<int>);
    static_assert(!Awaiter<BadAwaitReadyVoid>);
    static_assert(!Awaiter<BadAwaitReadyEmpty>);
    static_assert(!Awaiter<BadAwaitSuspendRet>);
    static_assert(!Awaiter<BadMissingAwaitResume>);
    static_assert(!Awaiter<MemberAwaitable>); // has co_await, not direct awaiter

    // Awaitable positive & negative
    static_assert(Awaitable<ValidDirectAwaiter>);
    static_assert(Awaitable<ValidRvalueHandleAwaiter&&>);
    static_assert(Awaitable<MemberAwaitable&>);
    static_assert(Awaitable<adl_ns::AdlAwaitable&>);
    static_assert(Awaitable<Task<int>&&>);
    static_assert(!Awaitable<Task<int>&>); // operator co_await() & is deleted
    static_assert(!Awaitable<void>);
    static_assert(!Awaitable<int>);
    static_assert(!Awaitable<BadMemberAwaitable>);
    static_assert(!Awaitable<MemberAwaitable&&>); // operator co_await() is &-qualified

    // CoroFrameArena positive & negative
    static_assert(CoroFrameArena<TestPool>);
    static_assert(CoroFrameArena<CustomNoexceptArena>);
    static_assert(!CoroFrameArena<void>);
    static_assert(!CoroFrameArena<const TestPool>);
    static_assert(!CoroFrameArena<BadThrowingArena>);
    static_assert(!CoroFrameArena<BadRetArena>);
    static_assert(!CoroFrameArena<BadMissingDeallocArena>);

    // NothrowCallable positive & negative
    auto nt_fn = [](int x) noexcept { return x + 1; };
    auto th_fn = [](int x) { return x + 1; };
    static_assert(NothrowCallable<decltype(nt_fn), int>);
    static_assert(!NothrowCallable<decltype(th_fn), int>);
    static_assert(!NothrowCallable<decltype(nt_fn)>);
    static_assert(NothrowLeafCallable<NothrowLeafFn>);
    static_assert(!NothrowLeafCallable<ThrowingLeafFn>);

    // RaceableTaskValue positive & negative
    static_assert(RaceableTaskValue<int>);
    static_assert(RaceableTaskValue<void>);
    static_assert(RaceableTaskValue<Expected<int, Error>>);
    static_assert(RaceableTaskValue<Status>);
    static_assert(RaceableTaskValue<MoveOnlyNothrowVal>);
    static_assert(!RaceableTaskValue<Expected<int, CustomErr>>);
    static_assert(!RaceableTaskValue<int&>);
    static_assert(!RaceableTaskValue<const int>);
    static_assert(!RaceableTaskValue<int[4]>);
    static_assert(!RaceableTaskValue<OverAlignedVal>);
    static_assert(!RaceableTaskValue<ThrowingMoveVal>);

    // Verify SFINAE/concept rejection on when_any, when_all, and run_on_lane via dependent probes
    static_assert(std::is_same_v<
                  decltype(when_any(std::declval<EngineScheduler>(), std::declval<Task<int>&&>())),
                  WhenAnyAwaiter<EngineScheduler, int>>);
    auto check_when_any_empty = []<typename S>() consteval {
        return requires(S s) { when_any(s); };
    };
    auto check_when_any_custom = []<typename S, typename E>() consteval {
        return requires(S s, Task<Expected<int, E>>&& t) { when_any(s, std::move(t)); };
    };
    auto check_when_all_custom = []<typename S, typename E>() consteval {
        return requires(S s, Task<Expected<int, E>>&& t) { when_all(s, std::move(t)); };
    };
    auto check_run_on_lane = []<typename L, typename S, typename Fn>() consteval {
        return requires(L l, S s, Fn fn) { run_on_lane(l, LaneClass::fast, fn, s); };
    };
    static_assert(!check_when_any_empty.template operator()<EngineScheduler>());
    static_assert(!check_when_any_custom.template operator()<EngineScheduler, CustomErr>());
    static_assert(!check_when_all_custom.template operator()<EngineScheduler, CustomErr>());
    static_assert(check_run_on_lane.template operator()<LaneRef, EngineScheduler, NothrowLeafFn>());
    static_assert(!check_run_on_lane.template operator()<LaneRef, EngineScheduler, ThrowingLeafFn>());

    // WhenAnyResult constexpr helpers
    {
        WhenAnyResult<int, Expected<int, Error>, void> r{};
        static_assert(WhenAnyResult<int, Expected<int, Error>, void>::kNoWinner ==
                      static_cast<std::size_t>(-1));
        CHECK(!r.has_winner());
        r.winner_index = 1u;
        CHECK(r.has_winner());
        CHECK(!r.winner_is<0>());
        CHECK(r.winner_is<1>());
        CHECK(!r.winner_is<2>());
    }
}

// --- 2. Runtime Bug #5 + Concepts compatibility (CurrentEnvTag, ImmovableAwaiterProxy) ---
static StatusTask bug5_unwrap_const_status(std::allocator_arg_t, TestPool&, const Status& st) {
    co_await coro::unwrap(st);
    const CoroEnv& env = co_await coro::current_env();
    (void)env;
    MemberAwaitable mem{};
    adl_ns::AdlAwaitable adl{10};
    const int a = co_await mem;
    const int b = co_await adl;
    const int c = co_await ValidRvalueHandleAwaiter{};
    CHECK(a == 11 && b == 15 && c == 42);
    co_return Status::ok();
}

static void test_runtime_bug5_and_compat(TestPool& pool) {
    const Status ok = Status::ok();
    const Status bad = Error::timeout;
    CHECK(sync_wait(bug5_unwrap_const_status(std::allocator_arg, pool, ok)).has_value());
    const Status r = sync_wait(bug5_unwrap_const_status(std::allocator_arg, pool, bad));
    CHECK(!r && r.error() == Error::timeout);
    CHECK(pool.in_use() == 0u);
}

// --- 3. when_any helpers & scenarios ---
static Task<int> make_int_task(std::allocator_arg_t, TestPool&, int value) {
    co_return value;
}

static Task<void> make_void_task(std::allocator_arg_t, TestPool&, std::atomic<int>* flag) {
    flag->store(1, std::memory_order_release);
    co_return;
}

static ExpectedTask<int, Error> make_err_task(std::allocator_arg_t, TestPool&, Error err) {
    co_return err;
}

static ExpectedTask<int, Error> make_wait_cancel_task(
    std::allocator_arg_t,
    TestPool&,
    std::atomic<bool>* started,
    std::atomic<bool>* saw_cancel,
    std::atomic<bool>* finished) {
    const CoroEnv& env = co_await coro::current_env();
    started->store(true, std::memory_order_release);
    // Bounded wait until cancellation arrives (verifies losing branch receives cancel signal).
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (!env.cancel.is_cancelled() && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::yield();
    }
    saw_cancel->store(env.cancel.is_cancelled(), std::memory_order_release);
    finished->store(true, std::memory_order_release);
    if (env.cancel.is_cancelled()) {
        co_return env.cancel.reason();
    }
    co_return 999;
}

static ExpectedTask<int, Error> make_delayed_ok_task(
    std::allocator_arg_t,
    TestPool&,
    std::atomic<bool>* gate,
    int value) {
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (!gate->load(std::memory_order_acquire) && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::yield();
    }
    co_return value;
}

static ExpectedTask<int, Error> make_fail_and_open_gate(
    std::allocator_arg_t,
    TestPool&,
    Error err,
    std::atomic<bool>* gate) {
    gate->store(true, std::memory_order_release);
    co_return err;
}

static ExpectedTask<int, Error> make_wait_started_then_succeed(
    std::allocator_arg_t,
    TestPool&,
    std::atomic<bool>* started,
    int value) {
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (!started->load(std::memory_order_acquire) && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::yield();
    }
    co_return value;
}

static StatusTask test_when_any_engine_heterogeneous(
    std::allocator_arg_t, TestPool& pool, EngineScheduler sched) {
    std::atomic<int> void_flag{0};
    auto res = co_await when_any(
        sched,
        make_int_task(std::allocator_arg, pool, 123),
        make_err_task(std::allocator_arg, pool, Error::timeout),
        make_void_task(std::allocator_arg, pool, &void_flag));
    CHECK(res.has_winner());
    CHECK(res.winner_index < 3u);
    CHECK(void_flag.load(std::memory_order_acquire) == 1);
    CHECK(res.get<0>().has_value() && *res.get<0>() == 123);
    CHECK(!res.get<1>().has_value() && res.get<1>().error() == Error::timeout);
    CHECK(res.get<2>().has_value());
    co_return Status::ok();
}

static StatusTask test_when_any_cancel_and_quiesce(
    std::allocator_arg_t, TestPool& pool, EngineScheduler sched) {
    std::atomic<bool> started{false};
    std::atomic<bool> saw_cancel{false};
    std::atomic<bool> finished{false};

    auto res = co_await when_any(
        sched,
        RacePolicy::first_settled,
        make_wait_cancel_task(std::allocator_arg, pool, &started, &saw_cancel, &finished),
        make_wait_started_then_succeed(std::allocator_arg, pool, &started, 77));
    // Structured concurrency invariant: losing branch finished & destroyed before parent resumes!
    CHECK(finished.load(std::memory_order_acquire));
    CHECK(saw_cancel.load(std::memory_order_acquire));
    CHECK(res.has_winner());
    CHECK(res.winner_is<1>());
    CHECK(res.get<1>().has_value() && *res.get<1>() == 77);
    CHECK(!res.get<0>().has_value() && res.get<0>().error() == Error::cancelled);
    co_return Status::ok();
}

static StatusTask test_when_any_first_settled_vs_first_success(
    std::allocator_arg_t, TestPool& pool, EngineScheduler sched) {
    // (a) first_success ignores fast failure and waits for healthy slow branch.
    {
        std::atomic<bool> gate{false};
        auto res = co_await when_any(
            sched,
            RacePolicy::first_success,
            make_fail_and_open_gate(std::allocator_arg, pool, Error::timeout, &gate),
            make_delayed_ok_task(std::allocator_arg, pool, &gate, 55));
        CHECK(res.has_winner());
        CHECK(res.winner_is<1>());
        CHECK(!res.get<0>().has_value() && res.get<0>().error() == Error::timeout);
        CHECK(res.get<1>().has_value() && *res.get<1>() == 55);
    }

    // (b) first_settled accepts fast failure as winner.
    {
        std::atomic<bool> started{false};
        std::atomic<bool> saw_cancel{false};
        std::atomic<bool> finished{false};
        auto fail_fast = [](std::allocator_arg_t, TestPool&, std::atomic<bool>* st)
            -> ExpectedTask<int, Error> {
            const auto dl = std::chrono::steady_clock::now() + std::chrono::seconds(2);
            while (!st->load(std::memory_order_acquire) && std::chrono::steady_clock::now() < dl) {
                std::this_thread::yield();
            }
            co_return Error::overloaded;
        };
        auto res = co_await when_any(
            sched,
            RacePolicy::first_settled,
            make_wait_cancel_task(std::allocator_arg, pool, &started, &saw_cancel, &finished),
            fail_fast(std::allocator_arg, pool, &started));
        CHECK(finished.load(std::memory_order_acquire));
        CHECK(saw_cancel.load(std::memory_order_acquire));
        CHECK(res.has_winner());
        CHECK(res.winner_is<1>());
        CHECK(!res.get<1>().has_value() && res.get<1>().error() == Error::overloaded);
    }

    // (c) first_success all-fail: kNoWinner + TwoTier primary error attribution.
    {
        auto res = co_await when_any(
            sched,
            RacePolicy::first_success,
            make_err_task(std::allocator_arg, pool, Error::cancelled),
            make_err_task(std::allocator_arg, pool, Error::deadline_exceeded),
            make_err_task(std::allocator_arg, pool, Error::timeout));
        CHECK(!res.has_winner());
        CHECK(res.winner_index == decltype(res)::kNoWinner);
        const MinError me = res.first_error();
        CHECK(!me.status.has_value());
        CHECK(me.ordinal == 1u);
        CHECK(me.status.error() == Error::deadline_exceeded);
    }

    // (d) parent_cancel propagation
    {
        CancelSource parent_cs;
        std::atomic<bool> started{false};
        std::atomic<bool> saw_cancel{false};
        std::atomic<bool> finished{false};
        std::thread canceller([&]() {
            const auto dl = std::chrono::steady_clock::now() + std::chrono::seconds(2);
            while (!started.load(std::memory_order_acquire) && std::chrono::steady_clock::now() < dl) {
                std::this_thread::yield();
            }
            (void)parent_cs.request_cancel(Error::cancelled);
        });
        auto res = co_await when_any(
            sched,
            RacePolicy::first_success,
            parent_cs.token(),
            make_wait_cancel_task(std::allocator_arg, pool, &started, &saw_cancel, &finished));
        canceller.join();
        CHECK(finished.load(std::memory_order_acquire));
        CHECK(saw_cancel.load(std::memory_order_acquire));
        CHECK(!res.has_winner());
        CHECK(res.first_error().status.error() == Error::cancelled);
    }

    // (e) invalid scheduler cleanly aborts unstarted children
    {
        EngineScheduler bad_sched{};
        auto res = co_await when_any(
            bad_sched,
            make_int_task(std::allocator_arg, pool, 1),
            make_int_task(std::allocator_arg, pool, 2));
        CHECK(!res.has_winner());
        CHECK(!res.get<0>().has_value() && res.get<0>().error() == Error::invalid_arg);
        CHECK(!res.get<1>().has_value() && res.get<1>().error() == Error::invalid_arg);
    }

    co_return Status::ok();
}

#if defined(_MSC_VER)
#  define M2_NOINLINE __declspec(noinline)
#else
#  define M2_NOINLINE __attribute__((noinline))
#endif

// Prevent C++20 coroutine HALO (CoroElide) under -O3 -DNDEBUG -fno-exceptions from eliding
// TaskPromise::operator new and bypassing tiny_pool exhaustion.
M2_NOINLINE static Task<int> make_tiny_int_noinline(
    std::allocator_arg_t, CoroFramePool<256u, 1u>&, int v) {
    co_return v;
}

static StatusTask test_when_any_oom_inputs(
    std::allocator_arg_t, TestPool& pool, EngineScheduler sched) {
    // Tiny 1-slot pool that fails the 2nd allocation
    CoroFramePool<256u, 1u> tiny_pool;
    auto make_tiny_int = &make_tiny_int_noinline;
    auto held = make_tiny_int(std::allocator_arg, tiny_pool, 10);
    CHECK(held.valid() && !held.alloc_failed());
    auto oom_task = make_tiny_int(std::allocator_arg, tiny_pool, 20);
    CHECK(!oom_task.valid() && oom_task.alloc_failed());

    // Under first_success, OOM task does NOT win; healthy sibling wins.
    auto r1 = co_await when_any(
        sched,
        RacePolicy::first_success,
        std::move(oom_task),
        make_int_task(std::allocator_arg, pool, 88));
    CHECK(r1.has_winner() && r1.winner_is<1>());
    CHECK(!r1.get<0>().has_value() && r1.get<0>().error() == Error::no_mem);
    CHECK(r1.get<1>().has_value() && *r1.get<1>() == 88);

    // Under first_settled, OOM task wins immediately with Error::no_mem.
    auto oom_task2 = make_tiny_int(std::allocator_arg, tiny_pool, 30);
    CHECK(oom_task2.alloc_failed());
    auto r2 = co_await when_any(
        sched,
        RacePolicy::first_settled,
        std::move(oom_task2),
        make_int_task(std::allocator_arg, pool, 99));
    CHECK(r2.has_winner() && r2.winner_is<0>());
    CHECK(!r2.get<0>().has_value() && r2.get<0>().error() == Error::no_mem);

    co_return Status::ok();
}

static StatusTask test_when_any_cq_resume(
    std::allocator_arg_t,
    TestPool& pool,
    CoroCqDispatcher& disp,
    EngineScheduler sched,
    std::thread::id consumer_tid) {
    auto res = co_await when_any(
        disp,
        sched,
        RacePolicy::first_success,
        make_err_task(std::allocator_arg, pool, Error::busy),
        make_int_task(std::allocator_arg, pool, 314));
    CHECK(std::this_thread::get_id() == consumer_tid);
    CHECK(res.has_winner() && res.winner_is<1>());
    CHECK(!res.get<0>().has_value() && res.get<0>().error() == Error::busy);
    CHECK(res.get<1>().has_value() && *res.get<1>() == 314);
    co_return Status::ok();
}

// --- 4. CoroManualPullBridge<T, Deleter> tests (zero heap alloc via fixed pool) ---
struct StreamItem {
    uint64_t id = 0u;
    int      payload = 0;
};

struct StreamPoolDeleter {
    static inline std::atomic<int> retired_count{0};
    void operator()(StreamItem* p) const noexcept {
        if (p != nullptr) {
            retired_count.fetch_add(1, std::memory_order_relaxed);
        }
    }
};

using StreamBridge = CoroManualPullBridge<StreamItem, StreamPoolDeleter>;

struct BridgeSinkCtx {
    uint64_t expected_next = 0u;
    uint64_t sum = 0u;
    int      put_back_tested = 0;
    int      taken_count = 0;
};

static Status nttp_bridge_ctx_sink(
    uint64_t ord, ArtifactHandoff<StreamItem, StreamPoolDeleter>& h, BridgeSinkCtx* ctx) noexcept {
    CHECK(ord == ctx->expected_next);
    ++ctx->expected_next;
    CHECK(h.has_value() && !h.was_taken());

    // Exercise take() + put_back() on ord == 0, and true ownership transfer take() on even ordinals.
    if (ord == 0u) {
        auto taken = h.take();
        CHECK(taken != nullptr && !h.has_value() && h.was_taken());
        CHECK(h.put_back(std::move(taken)));
        CHECK(h.has_value() && !h.was_taken());
        ++ctx->put_back_tested;
        ctx->sum += static_cast<uint64_t>(h.value().payload);
        return Status::ok();
    }
    auto taken = h.take();
    CHECK(taken != nullptr && h.was_taken());
    ctx->sum += static_cast<uint64_t>(taken->payload);
    ++ctx->taken_count;
    // `taken` destructor runs StreamPoolDeleter when leaving scope.
    return Status::ok();
}

static Status nttp_bridge_2arg_sink(
    uint64_t, ArtifactHandoff<StreamItem, StreamPoolDeleter>& h) noexcept {
    auto taken = h.take();
    (void)taken;
    return Status::ok();
}

static StatusTask bridge_consumer_coro(
    std::allocator_arg_t,
    TestPool&,
    StreamBridge& bridge,
    CoroCqDispatcher& disp,
    uint64_t expected_total,
    bool wait_for_done,
    uint32_t* out_drained) {
    uint32_t total = 0u;
    for (;;) {
        const CommitterDrainResult dr = bridge.drain_ready(8u);
        CHECK(dr.status.has_value());
        total += dr.drained;
        if (total >= expected_total && (!wait_for_done || bridge.is_done())) {
            break;
        }
        const auto w = co_await bridge.wait_ready(disp, bridge.done_token());
        if (!w) {
            CHECK(w.error() == Error::cancelled);
            break;
        }
        if (w->is_done) {
            CHECK(w->done_status.has_value());
            break;
        }
    }
    // Final drain to be sure nothing remains buffered.
    const CommitterDrainResult tail = bridge.drain_ready(16u);
    CHECK(tail.status.has_value());
    total += tail.drained;
    *out_drained = total;
    co_return Status::ok();
}

static void drain_until_retired(StreamBridge& bridge, CoroCqDispatcher& ready_disp, CoroCqDispatcher& done_disp) {
    const auto dl = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (!bridge.is_retired() && std::chrono::steady_clock::now() < dl) {
        (void)ready_disp.drain_once();
        (void)done_disp.drain_once();
        if (!bridge.is_retired()) {
            std::this_thread::yield();
        }
    }
    CHECK(bridge.is_retired());
}

static void test_coro_manual_pull_bridge(Engine& eng, TestPool& pool) {
    constexpr uint64_t kItems = 6u;
    StreamItem items[kItems]{};
    for (uint64_t i = 0u; i < kItems; ++i) {
        items[i] = StreamItem{i, static_cast<int>((i + 1u) * 10)};
    }

    CoroCqDispatcher ready_disp;
    CoroCqDispatcher done_disp;
    CHECK(ready_disp.init().has_value());
    CHECK(done_disp.init().has_value());

    // (a) End-to-end NTTP + Ctx* bridge with out-of-order submit, take()/put_back(), and retirement.
    {
        StreamPoolDeleter::retired_count.store(0, std::memory_order_relaxed);
        BridgeSinkCtx sink_ctx{};
        StreamBridge bridge;
        ManualPullConfig cfg{};
        cfg.total_items = 0u; // unbounded, sealed by finish()
        cfg.max_reorder_window = 6u;

        CHECK(bridge.start<nttp_bridge_ctx_sink>(
                  eng, ready_disp, done_disp, cfg, &sink_ctx, 1001u, 2002u)
                  .has_value());

        // Reject out-of-window ordinal and restore unique_ptr ownership cleanly.
        StreamItem oow_item{99u, 999};
        StreamBridge::pointer_type oow_ptr(&oow_item);
        const Status oow_st = bridge.try_submit(99u, oow_ptr);
        CHECK(!oow_st);
        CHECK(oow_ptr.get() == &oow_item);
        (void)oow_ptr.release();

        // Submit items out of order (1, 0, 3, 2, 5, 4) from a producer thread while consumer runs.
        std::thread producer([&]() {
            const uint64_t order[kItems] = {1u, 0u, 3u, 2u, 5u, 4u};
            for (uint64_t ord : order) {
                StreamBridge::pointer_type p(&items[ord]);
                CHECK(bridge.try_submit(ord, p).has_value());
                CHECK(p == nullptr);
            }
            CHECK(bridge.finish(kItems).has_value());
        });

        uint32_t drained = 0u;
        auto consumer_task = bridge_consumer_coro(
            std::allocator_arg, pool, bridge, ready_disp, kItems, false, &drained);
        producer.join();
        CHECK(sync_wait(eng, std::move(consumer_task), ready_disp).has_value());
        const auto done_dl = std::chrono::steady_clock::now() + std::chrono::seconds(2);
        while (!bridge.is_done() && std::chrono::steady_clock::now() < done_dl) {
            (void)done_disp.drain_once();
            if (!bridge.is_done()) {
                std::this_thread::yield();
            }
        }
        CHECK(drained == kItems);
        CHECK(sink_ctx.expected_next == kItems);
        CHECK(sink_ctx.sum == 210u);
        CHECK(sink_ctx.put_back_tested == 1);
        CHECK(sink_ctx.taken_count == static_cast<int>(kItems - 1u));
        CHECK(StreamPoolDeleter::retired_count.load(std::memory_order_relaxed) == static_cast<int>(kItems));
        CHECK(bridge.is_done() && bridge.done_status().has_value());
        CHECK(bridge.close_and_begin_retire().has_value());
        drain_until_retired(bridge, ready_disp, done_disp);
    }

    // (b) Shared single dispatcher + lvalue functor start() overload + done_token() cancellation.
    {
        StreamPoolDeleter::retired_count.store(0, std::memory_order_relaxed);
        int seen = 0;
        auto lvalue_sink = [&](uint64_t, ArtifactHandoff<StreamItem, StreamPoolDeleter>& h) noexcept -> Status {
            ++seen;
            auto p = h.take();
            CHECK(p != nullptr);
            return Status::ok();
        };
        StreamBridge bridge;
        ManualPullConfig cfg{};
        cfg.total_items = 2u;
        cfg.max_reorder_window = 2u;
        CHECK(bridge.start(eng, ready_disp, ready_disp, cfg, lvalue_sink, 3003u, 4004u).has_value());

        StreamItem a{0u, 1}, b{1u, 2};
        std::atomic<bool> producer_done{false};
        std::thread delayed_prod([&]() {
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
            CHECK(bridge.try_submit(1u, StreamBridge::pointer_type(&b)).has_value());
            CHECK(bridge.try_submit(0u, StreamBridge::pointer_type(&a)).has_value());
            producer_done.store(true, std::memory_order_release);
        });

        uint32_t drained = 0u;
        CHECK(sync_wait(
                  eng,
                  bridge_consumer_coro(std::allocator_arg, pool, bridge, ready_disp, 2u, true, &drained),
                  ready_disp)
                  .has_value());
        delayed_prod.join();
        CHECK(producer_done.load(std::memory_order_acquire));
        CHECK(drained == 2u && seen == 2);
        CHECK(bridge.done_token().is_cancelled());
        CHECK(StreamPoolDeleter::retired_count.load(std::memory_order_relaxed) == 2);
        CHECK(bridge.close_and_begin_retire().has_value());
        drain_until_retired(bridge, ready_disp, ready_disp);
    }

    // (c) NTTP 2-arg overload + preflight failure on closed done_disp leaves zero dirty state.
    {
        CoroCqDispatcher closed_disp;
        CHECK(closed_disp.init().has_value());
        CHECK(closed_disp.shutdown().has_value());

        StreamBridge bridge;
        ManualPullConfig cfg{};
        cfg.total_items = 1u;
        cfg.max_reorder_window = 1u;
        const Status bad_st = bridge.start<nttp_bridge_2arg_sink>(eng, ready_disp, closed_disp, cfg);
        CHECK(!bad_st && bad_st.error() == Error::engine_closing);
        CHECK(!bridge.committer().valid());
    }

    CHECK(ready_disp.shutdown().has_value());
    CHECK(done_disp.shutdown().has_value());
}

#if SLUICE_TEST_M2_HAS_EXCEPTIONS
struct ValidExpAwaiter {
    Expected<int, Error> res{55};
    bool await_ready() const noexcept { return true; }
    void await_suspend(std::coroutine_handle<>) const noexcept {}
    Expected<int, Error> await_resume() const noexcept { return res; }
};

struct ValidCustomErrAwaiter {
    Expected<int, CustomErr> res{unexpect, CustomErr{9}};
    bool await_ready() const noexcept { return true; }
    void await_suspend(std::coroutine_handle<>) const noexcept {}
    Expected<int, CustomErr> await_resume() const noexcept { return res; }
};

static ThrowingTask<int> test_exceptions_modern(std::allocator_arg_t, TestPool&) {
    // Bug #5: ThrowOnErrorAwaiter on const Status& must yield void (not const void).
    using ConstThrowAw = coro::detail::ThrowOnErrorAwaiter<const Status&>;
    static_assert(std::is_same_v<decltype(std::declval<ConstThrowAw&>().await_resume()), void>);

    // ExpectedAwaiterFactory positive & negative checks.
    auto ok_fac = []() noexcept { return ValidExpAwaiter{Expected<int, Error>(12)}; };
    auto bad_non_aw = []() noexcept { return 42; };
    auto bad_plain_aw = []() noexcept { return ValidDirectAwaiter{7}; };
    auto bad_custom_err = []() noexcept { return ValidCustomErrAwaiter{}; };
    static_assert(ExpectedAwaiterFactory<decltype(ok_fac)>);
    static_assert(!ExpectedAwaiterFactory<decltype(bad_non_aw)>);
    static_assert(!ExpectedAwaiterFactory<decltype(bad_plain_aw)>);
    static_assert(!ExpectedAwaiterFactory<decltype(bad_custom_err)>);
    auto check_or_throw = []<typename F>() consteval {
        return requires(F f) { or_throw_with(f); };
    };
    static_assert(check_or_throw.template operator()<decltype(ok_fac)>());
    static_assert(!check_or_throw.template operator()<decltype(bad_plain_aw)>());

    const Status ok = Status::ok();
    co_await coro::throw_on_error(ok);

    auto aw = coro::or_throw_with(ok_fac, "m2_ok_fac");
    const int v = co_await aw;
    CHECK(v == 12);

    const Status err = Error::timeout;
    bool caught = false;
    try {
        co_await coro::throw_on_error(err, "m2_const_status");
    } catch (const SluiceError& e) {
        caught = (e.error() == Error::timeout);
    }
    CHECK(caught);

    const CoroEnv& env = co_await coro::current_env();
    (void)env;
    co_return v;
}
#endif

} // namespace

int main() {
    test_compile_time_bug5_and_concepts();

    TestPool pool;
    test_runtime_bug5_and_compat(pool);

    EngineConfig ecfg{};
    ecfg.compute_threads = 4u;
    auto eng_r = Engine::create(ecfg);
    CHECK(eng_r.has_value());
    Engine& eng = *eng_r;
    EngineScheduler sched(eng, Priority::p1_compute, LaneClass::fast);

    CHECK(sync_wait(test_when_any_engine_heterogeneous(std::allocator_arg, pool, sched)).has_value());
    CHECK(pool.in_use() == 0u);

    CHECK(sync_wait(test_when_any_cancel_and_quiesce(std::allocator_arg, pool, sched)).has_value());
    CHECK(pool.in_use() == 0u);

    CHECK(sync_wait(test_when_any_first_settled_vs_first_success(std::allocator_arg, pool, sched)).has_value());
    CHECK(pool.in_use() == 0u);

    CHECK(sync_wait(test_when_any_oom_inputs(std::allocator_arg, pool, sched)).has_value());
    CHECK(pool.in_use() == 0u);

    {
        CoroCqDispatcher disp;
        CHECK(disp.init().has_value());
        CHECK(sync_wait(
                  eng,
                  test_when_any_cq_resume(
                      std::allocator_arg, pool, disp, sched, std::this_thread::get_id()),
                  disp)
                  .has_value());
        CHECK(disp.shutdown().has_value());
        CHECK(pool.in_use() == 0u);
    }

    test_coro_manual_pull_bridge(eng, pool);
    CHECK(pool.in_use() == 0u);

#if SLUICE_TEST_M2_HAS_EXCEPTIONS
    CHECK(sync_wait(test_exceptions_modern(std::allocator_arg, pool)) == 12);
    CHECK(pool.in_use() == 0u);
#endif

    CHECK(eng.close().has_value());
    std::printf("test_v08_m2_coro_modern PASSED (exceptions=%d)\n", SLUICE_TEST_M2_HAS_EXCEPTIONS);
    return 0;
}
