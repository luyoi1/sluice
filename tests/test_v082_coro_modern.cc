// Track 3A (v0.8.2) tests: when_all CQ/tuple/WhenAllResult, to_task,
// ScopedCancelLink/CancelScope/with_cancel, with_group, TimerBackendTraits/sleep_for/with_timeout.
// Verified in BOTH:
//   -std=c++20 -fno-exceptions -fno-rtti -DSLUICE_CXX_FORBID_HEAP_ALLOC=1 -Wall -Wextra -Werror
//   and exceptions-enabled mode.

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <thread>
#include <tuple>
#include <type_traits>
#include <utility>

#include <sluice/cxx/coro.hpp>

using namespace sluice::cxx;
using namespace sluice::cxx::coro;

#if defined(SLC_ABI_VERSION_1_7)
static_assert(SLUICE_CXX_HAS_V17_TIMER == 1,
              "SLUICE_1.7 header must advertise SLUICE_CXX_HAS_V17_TIMER == 1");
#else
static_assert(SLUICE_CXX_HAS_V17_TIMER == 0,
              "v0.8.2 must not expose SLUICE_1.7 native timer symbols yet");
#endif

#define CHECK(cond)                                                               \
    do {                                                                          \
        if (!(cond)) {                                                            \
            std::fprintf(stderr, "CHECK FAILED %s:%d: %s\n",                      \
                         __FILE__, __LINE__, #cond);                              \
            std::abort();                                                         \
        }                                                                         \
    } while (0)

namespace {

using TestPool = CoroFramePool<32768u, 64u>;

struct MockTimerBackend {
    struct Slot {
        void (*cb)(void*, slc_err_t) noexcept = nullptr;
        void* ctx = nullptr;
        std::atomic<uint8_t> active{0u};
        std::atomic<uint8_t> fired{0u};
        std::atomic<uint8_t> cancelled{0u};
    };

    std::atomic<uint64_t> arm_count{0u};
    std::atomic<uint64_t> cancel_count{0u};
    std::atomic<Slot*>    last_slot{nullptr};
    bool                  auto_fire = false;
    bool                  fail_arm = false;
    slc_err_t             fail_ec = SLC_ERR_BUSY;
    uint32_t              auto_fire_delay_ms = 0u;
    std::atomic<uint8_t>  auto_thread_busy{0u};

    std::atomic<Slot*>    pending[16]{};

    bool fire_one(Slot* s, slc_err_t ec = SLC_OK) noexcept {
        if (s == nullptr) {
            return false;
        }
        uint8_t expected = 1u;
        if (!s->active.compare_exchange_strong(expected, 0u, std::memory_order_acq_rel)) {
            return false;
        }
        s->fired.store(1u, std::memory_order_release);
        auto fn = s->cb;
        void* ctx = s->ctx;
        fn(ctx, ec);
        return true;
    }

    bool fire_last(slc_err_t ec = SLC_OK) noexcept {
        return fire_one(last_slot.load(std::memory_order_acquire), ec);
    }

    void wait_last_armed() const noexcept {
        while (last_slot.load(std::memory_order_acquire) == nullptr) {
            std::this_thread::yield();
        }
    }

    void reset_last() noexcept {
        last_slot.store(nullptr, std::memory_order_release);
    }
};

} // namespace

namespace sluice {
namespace cxx {
namespace coro {

template <>
struct TimerBackendTraits<MockTimerBackend> {
    using storage_type = MockTimerBackend::Slot;
    using handle_type  = MockTimerBackend::Slot*;

    static slc_err_t arm(MockTimerBackend& backend,
                         uint64_t /*delay_ms*/,
                         storage_type& storage,
                         void (*cb)(void*, slc_err_t) noexcept,
                         void* ctx,
                         handle_type& out_h) noexcept {
        if (backend.fail_arm) {
            return backend.fail_ec;
        }
        backend.arm_count.fetch_add(1u, std::memory_order_relaxed);
        storage.cb = cb;
        storage.ctx = ctx;
        storage.fired.store(0u, std::memory_order_relaxed);
        storage.cancelled.store(0u, std::memory_order_relaxed);
        storage.active.store(1u, std::memory_order_release);
        out_h = &storage;
        backend.last_slot.store(&storage, std::memory_order_release);
        return SLC_OK;
    }

    static bool cancel(MockTimerBackend& backend, handle_type h) noexcept {
        if (h == nullptr) {
            return false;
        }
        uint8_t expected = 1u;
        if (h->active.compare_exchange_strong(expected, 0u, std::memory_order_acq_rel)) {
            h->cancelled.store(1u, std::memory_order_release);
            backend.cancel_count.fetch_add(1u, std::memory_order_relaxed);
            return true;
        }
        return false;
    }
};

} // namespace coro
} // namespace cxx
} // namespace sluice

namespace {

static_assert(TimerBackend<MockTimerBackend>, "MockTimerBackend must satisfy TimerBackend");

struct CustomAwaitable {
    int value = 0;
    [[nodiscard]] bool await_ready() const noexcept { return true; }
    void await_suspend(std::coroutine_handle<>) const noexcept {}
    [[nodiscard]] int await_resume() const noexcept { return value; }
};

struct CustomVoidAwaitable {
    int* counter = nullptr;
    [[nodiscard]] bool await_ready() const noexcept { return true; }
    void await_suspend(std::coroutine_handle<>) const noexcept {}
    void await_resume() const noexcept {
        if (counter != nullptr) {
            ++(*counter);
        }
    }
};

Task<int> make_int_task(std::allocator_arg_t, TestPool&, int v) noexcept {
    co_return v;
}

Task<void> make_void_task(std::allocator_arg_t, TestPool&, std::atomic<int>& hit) noexcept {
    hit.fetch_add(1, std::memory_order_relaxed);
    co_return;
}

Task<Expected<int, Error>> make_exp_task(
    std::allocator_arg_t, TestPool&, Expected<int, Error> r) noexcept {
    co_return r;
}

Task<int> make_env_thread_task(
    std::allocator_arg_t, TestPool&, int v, std::atomic<uint32_t>& saw_worker) noexcept {
    saw_worker.fetch_or(slc_thread_context_flags(), std::memory_order_relaxed);
    co_return v;
}

Task<Expected<int, Error>> wait_cancel_task(
    std::allocator_arg_t, TestPool&, MockTimerBackend& tb,
    EngineScheduler sched,
    std::atomic<uint8_t>& child_entered,
    std::atomic<uint8_t>& child_saw_cancel) noexcept {
    const CoroEnv& env = co_await current_env();
    child_entered.store(1u, std::memory_order_release);
    const Status st = co_await sleep_for(tb, 500u, sched);
    if (!st.has_value()) {
        child_saw_cancel.store(1u, std::memory_order_release);
        co_return Expected<int, Error>(unexpect, env.cancel.is_cancelled() ? env.cancel.reason() : st.error());
    }
    co_return Expected<int, Error>(in_place, 99);
}

// 1. Test when_all ungrouped CQ overload + tuple overloads + when_all_settled + to_task
Task<Status> coro_when_all_suite(
    std::allocator_arg_t, TestPool& pool, Engine& eng, CoroCqDispatcher& cq_disp) noexcept {
    EngineScheduler sched(eng.native_handle(), Priority::p1_compute);
    std::atomic<int> void_hits{0};
    std::atomic<uint32_t> worker_flags{0u};

    // 1a. Ungrouped CQ overload (variadic)
    {
        auto [r0, r1, r2] = co_await when_all(
            cq_disp, sched,
            make_env_thread_task(std::allocator_arg, pool, 10, worker_flags),
            make_void_task(std::allocator_arg, pool, void_hits),
            make_exp_task(std::allocator_arg, pool, Expected<int, Error>(in_place, 32)));
        CHECK((slc_thread_context_flags() & SLC_THREAD_CTX_IN_WORKER) == 0u);
        CHECK((worker_flags.load(std::memory_order_relaxed) & SLC_THREAD_CTX_IN_WORKER) != 0u);
        CHECK(r0.has_value() && *r0 == 10);
        CHECK(r1.has_value());
        CHECK(r2.has_value() && *r2 == 32);
        CHECK(void_hits.load(std::memory_order_relaxed) == 1);
    }

    // 1b. Tuple overloads across all 4 dispatch modes
    {
        auto t_eng = std::make_tuple(
            make_int_task(std::allocator_arg, pool, 1),
            make_int_task(std::allocator_arg, pool, 2));
        auto [a, b] = co_await when_all(sched, std::move(t_eng));
        CHECK(a.has_value() && *a == 1);
        CHECK(b.has_value() && *b == 2);
    }
    {
        auto t_cq = std::make_tuple(
            make_int_task(std::allocator_arg, pool, 3),
            make_int_task(std::allocator_arg, pool, 4));
        auto [a, b] = co_await when_all(cq_disp, sched, std::move(t_cq));
        CHECK(a.has_value() && *a == 3);
        CHECK(b.has_value() && *b == 4);
    }
    {
        auto grp_exp = TaskGroup::create(eng, LaneClass::fast);
        CHECK(grp_exp.has_value());
        TaskGroup grp = std::move(*grp_exp);
        auto t_grp_eng = std::make_tuple(
            make_int_task(std::allocator_arg, pool, 5),
            make_int_task(std::allocator_arg, pool, 6));
        auto [a, b] = co_await when_all(grp, Priority::p1_compute, sched, std::move(t_grp_eng));
        CHECK(a.has_value() && *a == 5);
        CHECK(b.has_value() && *b == 6);
        CHECK(grp.seal().has_value());
        CHECK((co_await wait_drained(grp.ref(), cq_disp)).has_value());
        CHECK(grp.close().has_value());
    }
    {
        auto grp_exp = TaskGroup::create(eng, LaneClass::fast);
        CHECK(grp_exp.has_value());
        TaskGroup grp = std::move(*grp_exp);
        auto t_grp_cq = std::make_tuple(
            make_int_task(std::allocator_arg, pool, 7),
            make_int_task(std::allocator_arg, pool, 8));
        auto [a, b] = co_await when_all(grp, Priority::p1_compute, cq_disp, std::move(t_grp_cq));
        CHECK(a.has_value() && *a == 7);
        CHECK(b.has_value() && *b == 8);
        CHECK(grp.seal().has_value());
        CHECK((co_await wait_drained(grp.ref(), cq_disp)).has_value());
        CHECK(grp.close().has_value());
    }

    // 1c. when_all_settled returning WhenAllResult<Ts...> (all ok & partial error)
    {
        WhenAllResult<int, int> ok_res = co_await when_all_settled(
            cq_disp, sched,
            make_int_task(std::allocator_arg, pool, 11),
            make_int_task(std::allocator_arg, pool, 22));
        CHECK(ok_res.all_ok());
        CHECK(!ok_res.first_error().has_error());
        CHECK(ok_res.get<0>().has_value() && *ok_res.get<0>() == 11);
        CHECK(ok_res.get<1>().has_value() && *ok_res.get<1>() == 22);
    }
    {
        auto tup = std::make_tuple(
            make_exp_task(std::allocator_arg, pool, Expected<int, Error>(in_place, 5)),
            make_exp_task(std::allocator_arg, pool, Expected<int, Error>(unexpect, Error::invalid_arg)),
            make_exp_task(std::allocator_arg, pool, Expected<int, Error>(unexpect, Error::timeout)));
        WhenAllResult<Expected<int, Error>, Expected<int, Error>, Expected<int, Error>> err_res =
            co_await when_all_settled(sched, std::move(tup));
        CHECK(!err_res.all_ok());
        CHECK(err_res.first_error().has_error());
        CHECK(err_res.first_error().ordinal == 1u);
        CHECK(err_res.first_error().error() == Error::invalid_arg);
        CHECK(err_res.get<0>().has_value() && *err_res.get<0>() == 5);
        CHECK(!err_res.get<1>().has_value() && err_res.get<1>().error() == Error::invalid_arg);
        CHECK(!err_res.get<2>().has_value() && err_res.get<2>().error() == Error::timeout);
    }

    // 1d. Zero-alloc to_task arena lifting inside when_all
    {
        int lifted_void_cnt = 0;
        auto [v0, v1] = co_await when_all(
            cq_disp, sched,
            to_task(std::allocator_arg, pool, CustomAwaitable{77}),
            to_task(std::allocator_arg, pool, CustomVoidAwaitable{&lifted_void_cnt}));
        CHECK(v0.has_value() && *v0 == 77);
        CHECK(v1.has_value());
        CHECK(lifted_void_cnt == 1);
    }

    co_return Status::ok();
}

// 2. Test ScopedCancelLink, CancelScope, with_cancel, and CoroEnv auto-inheritance
Task<Status> coro_with_cancel_body(
    std::allocator_arg_t, TestPool&, CancelSource& parent_src, bool trigger_parent) noexcept {
    const CoroEnv& env = co_await current_env();
    CHECK(env.cancel.valid());
    if (trigger_parent) {
        parent_src.request_cancel(Error::timeout);
        CHECK(env.cancel.is_cancelled());
        CHECK(env.cancel.reason() == Error::timeout);
    } else {
        CHECK(!env.cancel.is_cancelled());
    }
    co_return Status::ok();
}

Task<Status> coro_with_cancel_nested(
    std::allocator_arg_t, TestPool& pool, CancelSource& inner, CancelSource& trigger_src) noexcept {
    co_return co_await with_cancel(
        inner, coro_with_cancel_body(std::allocator_arg, pool, trigger_src, true));
}

Task<Status> coro_with_cancel_suite(std::allocator_arg_t, TestPool& pool) noexcept {
    // 2a. ScopedCancelLink isolation & propagation
    {
        CancelSource parent;
        CancelSource child;
        {
            ScopedCancelLink link(parent.token(), child);
            child.request_cancel(Error::cancelled);
            CHECK(child.is_cancelled());
            CHECK(!parent.is_cancelled()); // child never cancels parent
        }
        parent.request_cancel(Error::timeout);
    }
    {
        CancelSource parent;
        CancelSource child;
        parent.request_cancel(Error::timeout);
        ScopedCancelLink link(parent.token(), child);
        CHECK(child.is_cancelled());
        CHECK(child.reason() == Error::timeout);
    }

    // 2b. CancelScope member-order safety & isolation
    {
        CancelSource parent;
        CancelScope scope(parent.token());
        CHECK(!scope.is_cancelled());
        scope.request_cancel(Error::cancelled);
        CHECK(scope.is_cancelled());
        CHECK(!parent.is_cancelled());
    }
    {
        CancelSource parent;
        CancelScope scope(parent.token());
        parent.request_cancel(Error::invalid_arg);
        CHECK(scope.is_cancelled());
        CHECK(scope.reason() == Error::invalid_arg);
    }

    // 2c. with_cancel(CancelToken, Task) inherits parent CoroEnv & isolates child
    {
        CancelSource outer;
        CancelSource inner;
        const Status s1 = co_await with_cancel(
            outer.token(),
            coro_with_cancel_nested(std::allocator_arg, pool, inner, outer));
        CHECK(s1.has_value());
        CHECK(inner.is_cancelled());
        CHECK(inner.reason() == Error::timeout);
    }
    {
        CancelSource outer;
        CancelSource inner;
        const Status s2 = co_await with_cancel(
            outer.token(),
            coro_with_cancel_nested(std::allocator_arg, pool, inner, inner));
        CHECK(s2.has_value());
        CHECK(inner.is_cancelled());
        CHECK(!outer.is_cancelled());
    }

    co_return Status::ok();
}

// 3. Test with_group (TaskGroup& and TaskGroup&&) across exit policies
Task<Expected<int, Error>> coro_group_body(
    std::allocator_arg_t, TestPool&, std::atomic<int>& sum, int retval, bool fail_body) noexcept {
    const CoroEnv& env = co_await current_env();
    CHECK(env.group.valid());
    const slc_err_t rc = slc_group_submit(
        env.group.native_handle(), 1u, to_raw_priority(Priority::p1_compute),
        nullptr, 0u,
        [](uint32_t, void*, void* ctx) noexcept {
            static_cast<std::atomic<int>*>(ctx)->fetch_add(10, std::memory_order_relaxed);
        },
        &sum, nullptr);
    CHECK(rc == SLC_OK);
    if (fail_body) {
        co_return Expected<int, Error>(unexpect, Error::invalid_arg);
    }
    co_return Expected<int, Error>(in_place, retval);
}

Task<void> coro_group_void_body(std::allocator_arg_t, TestPool&) noexcept {
    const CoroEnv& env = co_await current_env();
    CHECK(env.group.valid());
    co_return;
}

Task<Status> coro_with_group_suite(
    std::allocator_arg_t, TestPool& pool, Engine& eng, CoroCqDispatcher& cq_disp) noexcept {
    // 3a. Borrowed TaskGroup&, seal_and_drain
    {
        auto g_exp = TaskGroup::create(eng, LaneClass::fast);
        CHECK(g_exp.has_value());
        TaskGroup grp = std::move(*g_exp);
        std::atomic<int> sum{0};
        auto res = co_await with_group(
            grp, cq_disp, CoroGroupExitPolicy::seal_and_drain,
            coro_group_body(std::allocator_arg, pool, sum, 42, false));
        CHECK(res.drain_status.has_value());
        CHECK(!res.min_error.has_error());
        CHECK(res.value.has_value() && *res.value == 42);
        CHECK(sum.load(std::memory_order_acquire) == 10);
        CHECK(grp.close().has_value());
    }
    // 3b. Owned TaskGroup&&, cancel_on_error with failing body
    {
        auto g_exp = TaskGroup::create(eng, LaneClass::fast);
        CHECK(g_exp.has_value());
        std::atomic<int> sum{0};
        auto res = co_await with_group(
            std::move(*g_exp), cq_disp, CoroGroupExitPolicy::cancel_on_error,
            coro_group_body(std::allocator_arg, pool, sum, 0, true));
        CHECK(!res.drain_status.has_value() && res.drain_status.error() == Error::invalid_arg);
        CHECK(!res.value.has_value() && res.value.error() == Error::invalid_arg);
        CHECK(res.min_error.has_error());
        CHECK(res.min_error.error() == Error::invalid_arg);
    }
    // 3c. Owned TaskGroup&&, void body, cancel_and_drain
    {
        auto g_exp = TaskGroup::create(eng, LaneClass::fast);
        CHECK(g_exp.has_value());
        WithGroupResult<void> res = co_await with_group(
            std::move(*g_exp), cq_disp, CoroGroupExitPolicy::cancel_and_drain,
            coro_group_void_body(std::allocator_arg, pool));
        CHECK(!res.drain_status.has_value() && res.drain_status.error() == Error::cancelled);
        CHECK(res.min_error.has_error() && res.min_error.error() == Error::cancelled);
    }
    co_return Status::ok();
}

// 4. Test TimerBackendTraits / sleep_for / with_timeout
Task<Status> coro_sleep_sched_task(
    std::allocator_arg_t, TestPool&, MockTimerBackend& tb, EngineScheduler sched,
    uint64_t ms, CancelToken c) noexcept {
    co_return co_await sleep_for(tb, DurationMs::from_ms(ms), sched, c);
}

Task<Status> coro_sleep_cq_task(
    std::allocator_arg_t, TestPool&, MockTimerBackend& tb, CoroCqDispatcher& cq, uint64_t ms) noexcept {
    co_return co_await sleep_for(tb, ms, cq);
}

Task<Status> coro_sleep_env_inherit_task(
    std::allocator_arg_t, TestPool&, MockTimerBackend& tb, CoroCqDispatcher& cq) noexcept {
    // Omits explicit CancelToken — must inherit CoroEnv::cancel via EnvAwareTag!
    co_return co_await sleep_for(tb, 100u, cq);
}

Task<Status> coro_sleep_env_with_cancel_wrapper(
    std::allocator_arg_t, TestPool& pool, MockTimerBackend& tb,
    CoroCqDispatcher& cq, CancelToken tok) noexcept {
    co_return co_await with_cancel(tok, coro_sleep_env_inherit_task(std::allocator_arg, pool, tb, cq));
}

Task<Status> coro_timer_suite(
    std::allocator_arg_t, TestPool& pool, Engine& eng, CoroCqDispatcher& cq_disp) noexcept {
    EngineScheduler sched(eng.native_handle(), Priority::p1_compute);

    // 4a. delay_ms == 0 completes ready without arming backend
    {
        MockTimerBackend tb;
        const Status st = co_await sleep_for(tb, 0u, sched);
        CHECK(st.has_value());
        CHECK(tb.arm_count.load() == 0u);
    }

    // 4b. Pre-cancelled sleep_for completes ready without arming
    {
        MockTimerBackend tb;
        CancelSource cs;
        cs.request_cancel(Error::timeout);
        const Status st = co_await sleep_for(tb, 50u, sched, cs.token());
        CHECK(!st.has_value() && st.error() == Error::timeout);
        CHECK(tb.arm_count.load() == 0u);
    }

    // 4c. with_timeout where delay_ms == 0 immediately returns Error::timeout
    {
        MockTimerBackend tb;
        auto res = co_await with_timeout(
            tb, 0u, sched, make_int_task(std::allocator_arg, pool, 123));
        CHECK(!res.has_value() && res.error() == Error::timeout);
        CHECK(tb.arm_count.load() == 0u);
    }

    // 4d. with_timeout where child succeeds before timer fires (cancels timer!)
    {
        MockTimerBackend tb;
        auto res = co_await with_timeout(
            tb, DurationMs::from_ms(500u), cq_disp, sched,
            make_int_task(std::allocator_arg, pool, 55));
        CHECK(res.has_value() && *res == 55);
        CHECK(tb.arm_count.load() == 1u);
        CHECK(tb.cancel_count.load() == 1u);
    }

    co_return Status::ok();
}

Task<WhenAllSlotResult<Expected<int, Error>>> coro_timeout_expire_task(
    std::allocator_arg_t, TestPool& pool, MockTimerBackend& timeout_tb,
    MockTimerBackend& child_tb,
    EngineScheduler sched,
    std::atomic<uint8_t>& child_entered,
    std::atomic<uint8_t>& child_saw_cancel) noexcept {
    co_return co_await with_timeout(
        timeout_tb, 200u, sched,
        wait_cancel_task(std::allocator_arg, pool, child_tb, sched, child_entered, child_saw_cancel));
}

void test_timer_async_cancel_and_timeout(TestPool& pool, Engine& eng, CoroCqDispatcher& cq_disp) {
    EngineScheduler sched(eng.native_handle(), Priority::p1_compute);

    // A. sleep_for cancelled mid-flight cancels MockTimerBackend
    {
        MockTimerBackend tb;
        CancelSource cs;
        auto task = coro_sleep_sched_task(std::allocator_arg, pool, tb, sched, 100u, cs.token());
        // Drive manually via thread firing/cancelling after arm.
        std::atomic<uint8_t> done{0u};
        Status got = Status::ok();
        std::thread driver([&]() {
            tb.wait_last_armed();
            cs.request_cancel(Error::cancelled);
            done.store(1u, std::memory_order_release);
        });
        got = sync_wait(std::move(task));
        driver.join();
        CHECK(!got.has_value() && got.error() == Error::cancelled);
        CHECK(tb.arm_count.load() == 1u);
        CHECK(tb.cancel_count.load() == 1u);
        CHECK(done.load() == 1u);
    }

    // B. sleep_for inheriting CoroEnv::cancel via with_cancel
    {
        MockTimerBackend tb;
        CancelSource cs;
        std::thread driver([&]() {
            tb.wait_last_armed();
            cs.request_cancel(Error::invalid_arg);
        });
        const Status got = sync_wait(
            coro_sleep_env_with_cancel_wrapper(std::allocator_arg, pool, tb, cq_disp, cs.token()),
            cq_disp);
        driver.join();
        CHECK(!got.has_value() && got.error() == Error::invalid_arg);
        CHECK(tb.cancel_count.load() == 1u);
    }

    // C. sleep_for with CQ resume
    {
        MockTimerBackend tb;
        std::thread driver([&]() {
            tb.wait_last_armed();
            CHECK(tb.fire_last(SLC_OK));
        });
        const Status got = sync_wait(
            coro_sleep_cq_task(std::allocator_arg, pool, tb, cq_disp, 50u), cq_disp);
        driver.join();
        CHECK(got.has_value());
        CHECK(tb.arm_count.load() == 1u);
    }

    // D. with_timeout where timer expires while child is suspended on cancel
    {
        MockTimerBackend tb;
        MockTimerBackend child_tb;
        EngineScheduler expire_sched(eng.native_handle(), Priority::p1_compute);
        std::atomic<uint8_t> child_entered{0u};
        std::atomic<uint8_t> child_saw_cancel{0u};

        std::thread driver([&]() {
            tb.wait_last_armed();
            child_tb.wait_last_armed();
            CHECK(tb.fire_last(SLC_OK));
        });

        auto res = sync_wait(coro_timeout_expire_task(
            std::allocator_arg, pool, tb, child_tb, expire_sched, child_entered, child_saw_cancel));
        driver.join();
        CHECK(!res.has_value());
        CHECK(res.error() == Error::timeout);
        CHECK(child_saw_cancel.load(std::memory_order_acquire) == 1u);
    }

    // E. arm() failure surfaces cleanly
    {
        MockTimerBackend tb;
        tb.fail_arm = true;
        tb.fail_ec = SLC_ERR_NO_MEM;
        const Status got = sync_wait(
            coro_sleep_sched_task(std::allocator_arg, pool, tb, sched, 100u, CancelToken{}));
        CHECK(!got.has_value() && got.error() == Error::no_mem);
    }
}

} // namespace

int main() {
    static TestPool pool;

    EngineConfig cfg{};
    cfg.compute_threads = 2u;
    auto eng_exp = Engine::create(cfg);
    CHECK(eng_exp.has_value());
    Engine eng = std::move(*eng_exp);

    CoroCqDispatcher cq_disp;
    CHECK(cq_disp.init().has_value());

    CHECK(sync_wait(coro_when_all_suite(std::allocator_arg, pool, eng, cq_disp), cq_disp).has_value());
    CHECK(sync_wait(coro_with_cancel_suite(std::allocator_arg, pool)).has_value());
    CHECK(sync_wait(coro_with_group_suite(std::allocator_arg, pool, eng, cq_disp), cq_disp).has_value());
    CHECK(sync_wait(coro_timer_suite(std::allocator_arg, pool, eng, cq_disp), cq_disp).has_value());
    test_timer_async_cancel_and_timeout(pool, eng, cq_disp);

    CHECK(cq_disp.shutdown().has_value());
    CHECK(eng.close().has_value());
    CHECK(pool.in_use() == 0u);

    std::printf("test_v082_coro_modern: ALL PASSED\n");
    return 0;
}
