// C++20 exceptions enabled: ThrowingTask, throw_on_error, or_throw, or_throw_with, worker catch, F3/F6/F7/A6
#include <sluice/cxx/coro_exceptions.hpp>

#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <stdexcept>
#include <string>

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

struct NonDefault {
    static inline std::atomic<int> live_count{0};
    static inline std::atomic<int> ctor_count{0};
    int val;
    explicit NonDefault(int v) noexcept : val(v) {
        live_count.fetch_add(1, std::memory_order_relaxed);
        ctor_count.fetch_add(1, std::memory_order_relaxed);
    }
    NonDefault(NonDefault&& o) noexcept : val(o.val) {
        o.val = -1;
        live_count.fetch_add(1, std::memory_order_relaxed);
        ctor_count.fetch_add(1, std::memory_order_relaxed);
    }
    NonDefault(const NonDefault&) = delete;
    ~NonDefault() noexcept {
        live_count.fetch_sub(1, std::memory_order_relaxed);
    }
};

struct ThrowingMoveObj {
    static inline std::atomic<int> live_count{0};
    int val = 0;
    bool throw_on_move = false;

    ThrowingMoveObj(int v, bool fail_move) noexcept : val(v), throw_on_move(fail_move) {
        live_count.fetch_add(1, std::memory_order_relaxed);
    }
    ThrowingMoveObj(ThrowingMoveObj&& o) : val(o.val), throw_on_move(o.throw_on_move) {
        if (o.throw_on_move) {
            throw std::runtime_error("move_boom");
        }
        live_count.fetch_add(1, std::memory_order_relaxed);
    }
    ThrowingMoveObj(const ThrowingMoveObj&) = delete;
    ~ThrowingMoveObj() noexcept {
        live_count.fetch_sub(1, std::memory_order_relaxed);
    }
};

static ThrowingTask<NonDefault> early_throw_nondefault() {
    throw std::runtime_error("early_boom");
    co_return NonDefault(123);
}

using SmallPool = CoroFramePool<2048u, 4u>;

static ThrowingTask<ThrowingMoveObj> throwing_move_coro(std::allocator_arg_t, SmallPool&) {
    co_return ThrowingMoveObj(7, true);
}

static std::string make_dynamic_label(int id) {
    return std::string("dyn_ctx_tag_") + std::to_string(id);
}

static ThrowingTask<int> test_throw_on_error_dynamic_ctx(Engine& eng, ByteGate& gate) {
    // F3: dynamic temporary std::string destroyed right after full expression;
    // verify SluiceError owns its message copy and survives after temp destruction!
    try {
        auto acq_res = co_await coro::acquire(gate, LaneClass::fast, 999999, EngineScheduler(eng));
        (void)co_await coro::throw_on_error(std::move(acq_res), make_dynamic_label(42).c_str());
        std::fprintf(stderr, "CHECK failed: expected throw\n");
        std::abort();
    } catch (const SluiceError& ex) {
        CHECK(ex.error() == Error::over_budget);
        CHECK(std::strstr(ex.what(), "dyn_ctx_tag_42") != nullptr);
    }
    co_return 1;
}

static ExpectedTask<int, Error> failing_expected_task(Engine& eng) {
    Status sst = co_await coro::schedule_on(eng);
    co_await coro::unwrap(std::move(sst));
    co_return Error::timeout;
}

static ThrowingTask<int> child_throws_on_worker(Engine& eng) {
    Status sst = co_await coro::schedule_on(eng);
    co_await coro::throw_on_error(std::move(sst), "child_sched");
    CHECK(eng.in_worker_thread());
    throw SluiceError(Error::overloaded, "worker_child_boom");
    co_return 0;
}

// B09-R2-01: Parent ThrowingTask catches child exception ON WORKER THREAD and recovers cleanly!
static ThrowingTask<int> parent_catches_on_worker(Engine& eng, ByteGate& gate) {
    // F6: verify current_env() works inside ThrowingTask
    const CoroEnv& env = co_await coro::current_env();
    CHECK(env.ordinal == 0u);

    Status pst = co_await coro::schedule_on(eng);
    co_await coro::throw_on_error(std::move(pst), "parent_sched");
    CHECK(eng.in_worker_thread());

    bool caught_child = false;
    try {
        (void)co_await child_throws_on_worker(eng);
    } catch (const SluiceError& ex) {
        CHECK(eng.in_worker_thread());
        CHECK(ex.error() == Error::overloaded);
        CHECK(std::strstr(ex.what(), "worker_child_boom") != nullptr);
        caught_child = true;
    }
    CHECK(caught_child);

    // or_throw(ExpectedTask&&, literal)
    bool caught_expected = false;
    try {
        auto aw = coro::or_throw(failing_expected_task(eng), "expected_task_ctx");
        (void)co_await std::move(aw);
    } catch (const SluiceError& ex) {
        CHECK(ex.error() == Error::timeout);
        CHECK(std::strstr(ex.what(), "expected_task_ctx") != nullptr);
        caught_expected = true;
    }
    CHECK(caught_expected);

    // or_throw_with (in-place pinned awaiter construction)
    auto in_place_aw = coro::or_throw_with(
        [&]() noexcept { return coro::acquire(gate, LaneClass::fast, 64, EngineScheduler(eng)); },
        "in_place_acquire");
    Lease l = co_await in_place_aw;
    CHECK(l.valid());

    // F7: co_await empty ThrowingTask throws SluiceError(Error::invalid_arg)
    bool caught_empty = false;
    try {
        ThrowingTask<int> empty_t{};
        (void)co_await std::move(empty_t);
    } catch (const SluiceError& ex) {
        CHECK(ex.error() == Error::invalid_arg);
        caught_empty = true;
    }
    CHECK(caught_empty);

    co_return 777;
}

static ThrowingTask<void> void_throwing_coro(Engine& eng, bool should_throw) {
    Status vst = co_await coro::schedule_on(eng);
    co_await coro::throw_on_error(std::move(vst), "void_sched");
    if (should_throw) {
        throw SluiceError(Error::cancelled, "void_boom");
    }
}

static ThrowingTask<void> reentrant_cq_throwing(Engine& eng, CoroCqDispatcher& disp) {
    auto grp = or_throw(TaskGroup::create(eng, LaneClass::fast));
    or_throw(grp.seal());
    Status dst = co_await coro::wait_drained(grp, disp);
    co_await coro::throw_on_error(std::move(dst), "wait_drained");
    CHECK(disp.in_drain());
    // A6 + P1-B5: reentrant sync_wait(ThrowingTask, disp), sync_wait(ThrowingTask), and
    // sync_wait(eng, ThrowingTask) MUST all throw would_deadlock inside drain_once()!
    {
        bool caught = false;
        try {
            coro::sync_wait(void_throwing_coro(eng, false), disp);
        } catch (const SluiceError& ex) {
            CHECK(ex.error() == Error::would_deadlock);
            caught = true;
        }
        CHECK(caught);
    }
    {
        bool caught = false;
        try {
            coro::sync_wait(void_throwing_coro(eng, false));
        } catch (const SluiceError& ex) {
            CHECK(ex.error() == Error::would_deadlock);
            caught = true;
        }
        CHECK(caught);
    }
    {
        bool caught = false;
        try {
            coro::sync_wait(eng, void_throwing_coro(eng, false));
        } catch (const SluiceError& ex) {
            CHECK(ex.error() == Error::would_deadlock);
            caught = true;
        }
        CHECK(caught);
    }
}

// P3-01: Constructs cleanly in-place inside promise via Seed{}, throws ONLY on move-out in take_result()!
struct TakeThrowSeed {
    int val = 0;
};

struct ThrowingTakeObj {
    int val = 0;
    static inline std::atomic<int> live_count{0};
    static inline std::atomic<int> take_move_entered{0};

    explicit ThrowingTakeObj(TakeThrowSeed s) noexcept : val(s.val) {
        live_count.fetch_add(1, std::memory_order_relaxed);
    }
    ThrowingTakeObj(ThrowingTakeObj&&) {
        take_move_entered.fetch_add(1, std::memory_order_relaxed);
        throw std::runtime_error("take_result_move_boom");
    }
    ThrowingTakeObj(const ThrowingTakeObj&) = delete;
    ThrowingTakeObj& operator=(const ThrowingTakeObj&) = delete;
    ~ThrowingTakeObj() noexcept {
        live_count.fetch_sub(1, std::memory_order_relaxed);
    }
};

static ThrowingTask<ThrowingTakeObj> throwing_take_coro(std::allocator_arg_t, SmallPool&) {
    co_return TakeThrowSeed{99};
}

static ThrowingTask<int> cq_child_throws(Engine& eng, CoroCqDispatcher& disp) {
    auto grp = or_throw(TaskGroup::create(eng, LaneClass::fast));
    or_throw(grp.seal());
    Status dst = co_await coro::wait_drained(grp, disp);
    co_await coro::throw_on_error(std::move(dst), "cq_child_drain");
    CHECK(disp.in_drain());
    throw SluiceError(Error::timeout, "cq_child_boom");
    co_return 0;
}

static ThrowingTask<int> cq_parent_catches(Engine& eng, CoroCqDispatcher& disp) {
    bool caught = false;
    try {
        (void)co_await cq_child_throws(eng, disp);
    } catch (const SluiceError& ex) {
        CHECK(ex.error() == Error::timeout);
        CHECK(std::strstr(ex.what(), "cq_child_boom") != nullptr);
        CHECK(disp.in_drain());
        caught = true;
    }
    CHECK(caught);
    co_return 888;
}

struct ThrowingBoolFlag {
    operator bool() const { throw std::runtime_error("await_ready_bool_boom"); }
};

struct ThrowingBoolImmovableAwaiter {
    ThrowingBoolImmovableAwaiter() noexcept = default;
    ThrowingBoolImmovableAwaiter(const ThrowingBoolImmovableAwaiter&) = delete;
    ThrowingBoolImmovableAwaiter(ThrowingBoolImmovableAwaiter&&) = delete;
    void operator&() const = delete;
    ThrowingBoolFlag await_ready() const noexcept { return ThrowingBoolFlag{}; }
    void await_suspend(std::coroutine_handle<>) const noexcept {}
    int await_resume() const noexcept { return 42; }
};

coro::ThrowingTask<int> test_v051_b3_throwing_bool_coro() {
    try {
        int v = co_await ThrowingBoolImmovableAwaiter{};
        co_return v;
    } catch (const std::runtime_error& ex) {
        if (std::strcmp(ex.what(), "await_ready_bool_boom") == 0) {
            co_return 999;
        }
        throw;
    }
}

} // namespace

int main() {
    auto eng = or_throw(Engine::create({.compute_threads = 2}));
    auto gate = or_throw(ByteGate::create_ex(eng, {.total_bytes = 512, .prealloc_lease_slots = 16}));
    CoroCqDispatcher disp;
    or_throw(disp.init());

    // 1. NonDefault early throw: 0 constructions of NonDefault
    {
        NonDefault::ctor_count.store(0);
        bool caught = false;
        try {
            (void)coro::sync_wait(early_throw_nondefault());
        } catch (const std::runtime_error& ex) {
            CHECK(std::strcmp(ex.what(), "early_boom") == 0);
            caught = true;
        }
        CHECK(caught);
        CHECK(NonDefault::ctor_count.load() == 0);
        CHECK(NonDefault::live_count.load() == 0);
    }

    // 2. ThrowingMoveObj (write-stage throw) + P3-01 ThrowingTakeObj (take_result() move-out throw)
    {
        SmallPool pool;
        bool caught = false;
        try {
            auto t = throwing_move_coro(std::allocator_arg, pool);
            CHECK(pool.in_use() == 1u);
            (void)coro::sync_wait(std::move(t));
        } catch (const std::runtime_error& ex) {
            CHECK(std::strcmp(ex.what(), "move_boom") == 0);
            caught = true;
        }
        CHECK(caught);
        CHECK(pool.in_use() == 0u);
        CHECK(ThrowingMoveObj::live_count.load() == 0);
    }
    {
        SmallPool pool;
        ThrowingTakeObj::live_count.store(0);
        ThrowingTakeObj::take_move_entered.store(0);
        bool caught = false;
        try {
            auto t = throwing_take_coro(std::allocator_arg, pool);
            CHECK(pool.in_use() == 1u);
            (void)coro::sync_wait(std::move(t));
        } catch (const std::runtime_error& ex) {
            CHECK(std::strcmp(ex.what(), "take_result_move_boom") == 0);
            caught = true;
        }
        CHECK(caught);
        CHECK(ThrowingTakeObj::take_move_entered.load() == 1);
        CHECK(ThrowingTakeObj::live_count.load() == 0);
        CHECK(pool.in_use() == 0u);
    }

    // 2b. P3-03: OOM ThrowingTask consumed via sync_wait clears oom_ consistently with co_await
    {
        using TinyPool = CoroFramePool<2048u, 1u>;
        TinyPool tp;
        auto make_t = [](std::allocator_arg_t, TinyPool&) -> ThrowingTask<int> {
            co_return 7;
        };
        auto hold = make_t(std::allocator_arg, tp);
        auto oom_t = make_t(std::allocator_arg, tp);
        CHECK(oom_t.alloc_failed());
        bool first_no_mem = false;
        try {
            (void)coro::sync_wait(std::move(oom_t));
        } catch (const SluiceError& ex) {
            CHECK(ex.error() == Error::no_mem);
            first_no_mem = true;
        }
        CHECK(first_no_mem);
        CHECK(!oom_t.alloc_failed());
        bool second_invalid = false;
        try {
            (void)coro::sync_wait(std::move(oom_t));
        } catch (const SluiceError& ex) {
            CHECK(ex.error() == Error::invalid_arg);
            second_invalid = true;
        }
        CHECK(second_invalid);
        CHECK(coro::sync_wait(std::move(hold)) == 7);
    }

    // 3. F3 dynamic temporary ctx
    {
        CHECK(coro::sync_wait(eng, test_throw_on_error_dynamic_ctx(eng, gate)) == 1);
    }

    // 4. B09-R2-01 worker try/catch + or_throw + or_throw_with + F7
    {
        CHECK(coro::sync_wait(eng, parent_catches_on_worker(eng, gate)) == 777);
    }

    // 5. ThrowingTask<void> success & root rethrow
    {
        coro::sync_wait(eng, void_throwing_coro(eng, false));
        bool caught = false;
        try {
            coro::sync_wait(eng, void_throwing_coro(eng, true));
        } catch (const SluiceError& ex) {
            CHECK(ex.error() == Error::cancelled);
            CHECK(std::strstr(ex.what(), "void_boom") != nullptr);
            caught = true;
        }
        CHECK(caught);
    }

    // 6. A6 + P1-B5 reentrant CQ sync_wait (with & without disp) + CQ child exception catch
    {
        coro::sync_wait(eng, reentrant_cq_throwing(eng, disp), disp);
        CHECK(coro::sync_wait(eng, cq_parent_catches(eng, disp), disp) == 888);
    }

    // 7. v0.5.1 R1 B3: ImmovableAwaiterProxy::await_ready() decltype(auto) must NOT terminate
    //    when awaiting a noexcept await_ready() returning a type with throwing operator bool().
    {
        CHECK(coro::sync_wait(test_v051_b3_throwing_bool_coro()) == 999);
    }

    or_throw(disp.shutdown());
    std::printf("test_v05_coro_exceptions passed\n");
    return 0;
}
