// v0.11.0 modules/coro_ext test suite: AsyncChannel, TimedChannelAwaiter, GateAsyncChannel.
// Compiled in both no-exceptions/no-RTTI/forbid-heap-alloc and _exc parity modes.

#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <new>
#include <thread>
#include <type_traits>
#include <utility>

#define SLUICE_CXX_ON_DTOR_ERROR(handle_name, err) \
    std::fprintf(stderr, "DTOR ERROR [%s]: %s (%d)\n", \
                 (handle_name), sluice::cxx::error_string(err), sluice::cxx::to_raw(err))

#include <sluice/coro_ext.hpp>

using namespace sluice::cxx;
using namespace sluice::cxx::coro;
using namespace sluice::coro_ext;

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

#if defined(SLUICE_TEST_COUNT_NEW)
namespace {

std::atomic<uint64_t> g_alloc_count{0u};
std::atomic<uint8_t>  g_track_alloc{0u};

inline void* aligned_alloc_raw(std::size_t align, std::size_t sz) noexcept {
    const std::size_t actual_sz = sz ? sz : 1u;
#if defined(_WIN32)
    return _aligned_malloc(actual_sz, align);
#else
    void* p = nullptr;
    const std::size_t eff_align = (align < sizeof(void*)) ? sizeof(void*) : align;
    if (posix_memalign(&p, eff_align, actual_sz) != 0) {
        return nullptr;
    }
    return p;
#endif
}

inline void aligned_free_raw(void* p) noexcept {
#if defined(_WIN32)
    _aligned_free(p);
#else
    std::free(p);
#endif
}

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

#if defined(__cpp_aligned_new) && (__cpp_aligned_new >= 201606L)
void* operator new(std::size_t sz, std::align_val_t align) {
    if (g_track_alloc.load(std::memory_order_relaxed) != 0u) {
        g_alloc_count.fetch_add(1u, std::memory_order_relaxed);
    }
    void* p = aligned_alloc_raw(static_cast<std::size_t>(align), sz);
    if (!p) {
        std::abort();
    }
    return p;
}

void* operator new(std::size_t sz, std::align_val_t align, const std::nothrow_t&) noexcept {
    if (g_track_alloc.load(std::memory_order_relaxed) != 0u) {
        g_alloc_count.fetch_add(1u, std::memory_order_relaxed);
    }
    return aligned_alloc_raw(static_cast<std::size_t>(align), sz);
}

void operator delete(void* p, std::align_val_t) noexcept {
    aligned_free_raw(p);
}

void operator delete(void* p, std::size_t, std::align_val_t) noexcept {
    aligned_free_raw(p);
}

void operator delete(void* p, std::align_val_t, const std::nothrow_t&) noexcept {
    aligned_free_raw(p);
}
#endif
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

// Mandatory >= 64 KiB/slot for -O0 ASan/UBSan builds.
using TestPool = CoroFramePool<65536u, 32u>;
static TestPool g_pool;

struct DoneFlag {
    std::atomic<bool> done{false};
    void signal() noexcept { done.store(true, std::memory_order_release); }
    void wait() const noexcept {
        while (!done.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
    }
};

void wait_ns(uint64_t ns) noexcept {
    const uint64_t start = monotonic_now_ns();
    while (monotonic_now_ns() - start < ns) {
        std::this_thread::yield();
    }
}

struct AsyncWorkerTask {
    TaskNode node{};
    DoneFlag done{};
    void (*fn)(void*) noexcept = nullptr;
    void* user = nullptr;

    template <typename F>
    void launch(Engine& eng, F& f) noexcept {
        user = &f;
        fn = [](void* p) noexcept { (*static_cast<F*>(p))(); };
        auto work = [](uint32_t, void*, void* p) noexcept {
            auto* self = static_cast<AsyncWorkerTask*>(p);
            self->fn(self->user);
        };
        auto dtor = [](void* p) noexcept {
            static_cast<AsyncWorkerTask*>(p)->done.signal();
        };
        CHECK(eng.post_node_raw(
            node, Priority::p1_compute, LaneClass::fast, work, this, dtor).has_value());
    }

    void wait() const noexcept { done.wait(); }
};

// Tracks live RAII instances & detects unintended moves.
struct TrackedMoveOnly {
    static inline std::atomic<int64_t> live{0};
    int val = -1;
    bool moved = false;

    explicit TrackedMoveOnly(int v = 0) noexcept : val(v) {
        live.fetch_add(1, std::memory_order_relaxed);
    }
    TrackedMoveOnly(const TrackedMoveOnly&) = delete;
    TrackedMoveOnly& operator=(const TrackedMoveOnly&) = delete;
    TrackedMoveOnly(TrackedMoveOnly&& o) noexcept : val(o.val), moved(false) {
        o.val = -1;
        o.moved = true;
        live.fetch_add(1, std::memory_order_relaxed);
    }
    TrackedMoveOnly& operator=(TrackedMoveOnly&& o) noexcept {
        if (this != &o) {
            val = o.val;
            moved = false;
            o.val = -1;
            o.moved = true;
        }
        return *this;
    }
    ~TrackedMoveOnly() noexcept {
        live.fetch_sub(1, std::memory_order_relaxed);
    }
};

// Mock timer backend for deterministic TimedChannelAwaiter & C-1 re-entrancy testing.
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
    std::atomic<uint64_t> reentrant_cancel_count{0u};
    std::atomic<Slot*>    last_slot{nullptr};
    std::atomic<uint8_t>  in_timer_cb{0u};
    bool                  fail_arm = false;
    slc_err_t             fail_ec = SLC_ERR_BUSY;
    bool                  cancel_returns_true_on_reentry = false;

    bool fire_last(slc_err_t ec = SLC_OK) noexcept {
        Slot* s = last_slot.load(std::memory_order_acquire);
        if (s == nullptr) {
            return false;
        }
        uint8_t expected = 1u;
        if (!s->active.compare_exchange_strong(expected, 0u, std::memory_order_acq_rel)) {
            return false;
        }
        s->fired.store(1u, std::memory_order_release);
        in_timer_cb.store(1u, std::memory_order_release);
        s->cb(s->ctx, ec);
        in_timer_cb.store(0u, std::memory_order_release);
        return true;
    }

    void wait_armed() const noexcept {
        while (last_slot.load(std::memory_order_acquire) == nullptr) {
            std::this_thread::yield();
        }
    }

    void reset() noexcept {
        last_slot.store(nullptr, std::memory_order_release);
        arm_count.store(0u, std::memory_order_relaxed);
        cancel_count.store(0u, std::memory_order_relaxed);
        reentrant_cancel_count.store(0u, std::memory_order_relaxed);
        fail_arm = false;
        cancel_returns_true_on_reentry = false;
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
        backend.cancel_count.fetch_add(1u, std::memory_order_relaxed);
        if (backend.in_timer_cb.load(std::memory_order_acquire) != 0u) {
            backend.reentrant_cancel_count.fetch_add(1u, std::memory_order_relaxed);
            if (backend.cancel_returns_true_on_reentry) {
                return true;
            }
        }
        if (h == nullptr) {
            return false;
        }
        uint8_t expected = 1u;
        if (h->active.compare_exchange_strong(expected, 0u, std::memory_order_acq_rel)) {
            h->cancelled.store(1u, std::memory_order_release);
            return true;
        }
        return false;
    }
};

} // namespace coro
} // namespace cxx
} // namespace sluice

namespace {

// ============================================================================
// 1. Bounded Ring (Cap 1, 4, 16) + Non-Moving try_send + Close Semantics
// ============================================================================
template <std::size_t Cap>
void test_ring_basic() noexcept {
    AsyncChannel<int, Cap> ch;
    CHECK(ch.capacity() == Cap);
    CHECK(ch.empty());
    CHECK(!ch.full());
    CHECK(ch.size() == 0u);
    CHECK(!ch.is_closed());

    for (std::size_t i = 0u; i < Cap; ++i) {
        CHECK(ch.try_send(static_cast<int>(i)).has_value());
    }
    CHECK(ch.full());
    CHECK(ch.size() == Cap);
    const Status full_st = ch.try_send(999);
    CHECK(!full_st.has_value());
    CHECK(full_st.error() == Error::busy);

    for (std::size_t i = 0u; i < Cap; ++i) {
        auto r = ch.try_recv();
        CHECK(r.has_value());
        CHECK(*r == static_cast<int>(i));
    }
    CHECK(ch.empty());
    auto empty_r = ch.try_recv();
    CHECK(!empty_r.has_value());
    CHECK(empty_r.error() == Error::busy);

    // Closed-draining -> closed-empty
    CHECK(ch.try_send(123).has_value());
    ch.close();
    ch.close(); // idempotent
    CHECK(ch.is_closed());

    const Status closed_send = ch.try_send(456);
    CHECK(!closed_send.has_value());
    CHECK(closed_send.error() == Error::engine_closing);

    auto drain_r = ch.try_recv();
    CHECK(drain_r.has_value());
    CHECK(*drain_r == 123);

    auto closed_empty_r = ch.try_recv();
    CHECK(!closed_empty_r.has_value());
    CHECK(closed_empty_r.error() == Error::engine_closing);
}

void test_ring_and_raii_cleanup() noexcept {
    test_ring_basic<1u>();
    test_ring_basic<4u>();
    test_ring_basic<16u>();

    // try_send must NOT move from caller arg when full or closed.
    TrackedMoveOnly::live.store(0, std::memory_order_relaxed);
    {
        AsyncChannel<TrackedMoveOnly, 1u> ch;
        CHECK(ch.try_send(TrackedMoveOnly(10)).has_value());

        TrackedMoveOnly extra(20);
        const Status st = ch.try_send(std::move(extra));
        CHECK(!st.has_value());
        CHECK(st.error() == Error::busy);
        CHECK(!extra.moved);
        CHECK(extra.val == 20);

        ch.close();
        const Status st2 = ch.try_send(std::move(extra));
        CHECK(!st2.has_value());
        CHECK(st2.error() == Error::engine_closing);
        CHECK(!extra.moved);
        CHECK(extra.val == 20);
        // Leave item(10) unread; ~AsyncChannel must destroy it outside lock.
    }
    CHECK(TrackedMoveOnly::live.load(std::memory_order_relaxed) == 0);

    std::printf("  [PASS] test_ring_and_raii_cleanup\n");
}

// ============================================================================
// 2. FIFO Wake Fairness, Close Wakes Blocked Waiters, Hetero Engine <-> CQ
// ============================================================================
Task<Status> coro_send_one(std::allocator_arg_t, TestPool&,
                           AsyncChannel<int, 2u>& ch, EngineScheduler sched, int v) noexcept {
    co_return co_await ch.send(sched, v);
}

Task<Expected<int, Error>> coro_recv_cq(std::allocator_arg_t, TestPool&,
                                        AsyncChannel<int, 2u>& ch, CoroCqDispatcher& cq) noexcept {
    co_return co_await ch.recv(cq);
}

Task<Expected<int, Error>> coro_recv_env(std::allocator_arg_t, TestPool&,
                                         AsyncChannel<int, 2u>& ch) noexcept {
    co_return co_await ch.recv();
}

Task<Status> coro_send_env(std::allocator_arg_t, TestPool&,
                           AsyncChannel<int, 2u>& ch, int v) noexcept {
    co_return co_await ch.send(v);
}

Task<Expected<int, Error>> coro_hetero_cq_producer_engine_consumer(
    std::allocator_arg_t, TestPool&,
    AsyncChannel<int, 2u>& ch, CoroCqDispatcher& cq, EngineScheduler sched) noexcept {
    int sum = 0;
    for (int i = 1; i <= 16; ++i) {
        const Status st = co_await ch.send(cq, i);
        if (!st) {
            co_return st.error();
        }
        auto r = co_await ch.recv(sched);
        if (!r) {
            co_return r.error();
        }
        sum += *r;
    }
    co_return Expected<int, Error>(sum);
}

Task<Status> coro_close_wakes_blocked_send(
    std::allocator_arg_t, TestPool&,
    AsyncChannel<int, 1u>& ch, EngineScheduler sched, std::atomic<bool>* armed) noexcept {
    armed->store(true, std::memory_order_release);
    co_return co_await ch.send(sched, 42);
}

Task<Expected<int, Error>> coro_close_wakes_blocked_recv(
    std::allocator_arg_t, TestPool&,
    AsyncChannel<int, 1u>& ch, EngineScheduler sched, std::atomic<bool>* armed) noexcept {
    armed->store(true, std::memory_order_release);
    co_return co_await ch.recv(sched);
}

void test_hetero_and_close_wake(Engine& eng, CoroCqDispatcher& cq) noexcept {
    const EngineScheduler sched(eng);

    // Warmup Engine & CQ
    {
        AsyncChannel<int, 2u> ch;
        auto wr = coro::sync_wait(
            coro_hetero_cq_producer_engine_consumer(
                std::allocator_arg, g_pool, ch, cq, sched), cq);
        CHECK(wr.has_value());
        CHECK(*wr == 136);
    }

    // Zero-alloc heterogeneous Engine <-> CQ
    {
        AsyncChannel<int, 2u> ch;
        AllocScope alloc;
        auto res = coro::sync_wait(
            coro_hetero_cq_producer_engine_consumer(
                std::allocator_arg, g_pool, ch, cq, sched), cq);
        CHECK(alloc.count() == 0u);
        CHECK(res.has_value());
        CHECK(*res == 136);
    }

    // Close wakes blocked sender
    {
        AsyncChannel<int, 1u> ch;
        CHECK(ch.try_send(1).has_value());
        std::atomic<bool> armed{false};
        auto closer = [&ch, &armed]() noexcept {
            while (!armed.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            wait_ns(2'000'000ULL);
            ch.close();
        };
        AsyncWorkerTask t;
        t.launch(eng, closer);
        const Status st = coro::sync_wait(
            coro_close_wakes_blocked_send(std::allocator_arg, g_pool, ch, sched, &armed));
        t.wait();
        CHECK(!st.has_value());
        CHECK(st.error() == Error::engine_closing);
    }

    // Close wakes blocked receiver
    {
        AsyncChannel<int, 1u> ch;
        std::atomic<bool> armed{false};
        auto closer = [&ch, &armed]() noexcept {
            while (!armed.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            wait_ns(2'000'000ULL);
            ch.close();
        };
        AsyncWorkerTask t;
        t.launch(eng, closer);
        auto r = coro::sync_wait(
            coro_close_wakes_blocked_recv(std::allocator_arg, g_pool, ch, sched, &armed));
        t.wait();
        CHECK(!r.has_value());
        CHECK(r.error() == Error::engine_closing);
    }

    // EnvResumeTarget with no CoroEnv fails deterministically with invalid_arg
    {
        AsyncChannel<int, 2u> ch;
        auto r = coro::sync_wait(coro_recv_env(std::allocator_arg, g_pool, ch));
        CHECK(!r.has_value());
        CHECK(r.error() == Error::invalid_arg);

        const Status st = coro::sync_wait(coro_send_env(std::allocator_arg, g_pool, ch, 7));
        CHECK(!st.has_value());
        CHECK(st.error() == Error::invalid_arg);
    }

    // FIFO ordering across bounded channel with cross-thread Engine <-> CQ handoff
    {
        AsyncChannel<int, 2u> ch;
        std::atomic<bool> sender_done{false};
        auto sender = [&ch, &sched, &sender_done]() noexcept {
            for (int i = 0; i < 64; ++i) {
                const Status st = coro::sync_wait(
                    coro_send_one(std::allocator_arg, g_pool, ch, sched, i));
                CHECK(st.has_value());
            }
            sender_done.store(true, std::memory_order_release);
        };
        std::thread st_thr(sender);
        for (int i = 0; i < 64; ++i) {
            auto r = coro::sync_wait(
                coro_recv_cq(std::allocator_arg, g_pool, ch, cq), cq);
            CHECK(r.has_value());
            CHECK(*r == i);
        }
        st_thr.join();
        CHECK(sender_done.load(std::memory_order_acquire));
    }

    CHECK(g_pool.in_use() == 0u);
    std::printf("  [PASS] test_hetero_and_close_wake\n");
}

// ============================================================================
// 3. GateAsyncChannel (ByteGate accounting, rollback, Stage1/2 backpressure, timeout)
// ============================================================================
struct PayloadItem {
    int id = 0;
    int64_t bytes = 0;
};

struct PayloadSizeFn {
    [[nodiscard]] constexpr int64_t operator()(const PayloadItem& p) const noexcept {
        return p.bytes;
    }
};

Task<Expected<int, Error>> coro_gate_send_task(
    std::allocator_arg_t, TestPool&,
    GateAsyncChannel<PayloadItem, 2u, PayloadSizeFn>& gch,
    EngineScheduler sched,
    PayloadItem item) noexcept {
    const Status st = co_await gch.send(std::allocator_arg, g_pool, sched, std::move(item));
    if (!st) {
        co_return st.error();
    }
    co_return Expected<int, Error>(0);
}

Task<Expected<int, Error>> coro_gate_send_timeout_task(
    std::allocator_arg_t, TestPool&,
    GateAsyncChannel<PayloadItem, 2u, PayloadSizeFn>& gch,
    EngineScheduler sched,
    PayloadItem item,
    uint64_t timeout_ms) noexcept {
    co_return co_await with_timeout(
        sched,
        DurationMs::from_ms(timeout_ms),
        coro_gate_send_task(std::allocator_arg, g_pool, gch, sched, std::move(item)));
}

Task<Expected<int, Error>> coro_gate_send_cq_timeout_task(
    std::allocator_arg_t, TestPool&,
    GateAsyncChannel<PayloadItem, 2u, PayloadSizeFn>& gch,
    CoroCqDispatcher& cq,
    EngineScheduler sched,
    PayloadItem item,
    uint64_t timeout_ms) noexcept {
    co_return co_await with_timeout(
        cq,
        sched,
        DurationMs::from_ms(timeout_ms),
        coro_gate_send_task(std::allocator_arg, g_pool, gch, sched, std::move(item)));
}

Task<Expected<int, Error>> coro_gate_send_cq_direct(
    std::allocator_arg_t, TestPool&,
    GateAsyncChannel<PayloadItem, 2u, PayloadSizeFn>& gch,
    CoroCqDispatcher& cq,
    PayloadItem item) noexcept {
    const Status st = co_await gch.send(std::allocator_arg, g_pool, cq, std::move(item));
    if (!st) {
        co_return st.error();
    }
    co_return Expected<int, Error>(0);
}

void test_gate_async_channel(Engine& eng, CoroCqDispatcher& cq) noexcept {
    const EngineScheduler sched(eng);

    auto gate_r = ByteGate::create(eng, 100, 100, false);
    CHECK(gate_r.has_value());
    ByteGate& gate = *gate_r;

    {
        GateAsyncChannel<PayloadItem, 2u, PayloadSizeFn> gch(gate, LaneClass::fast);

        // try_send exact accounting
        PayloadItem a{1, 40};
        CHECK(gch.try_send(std::move(a)).has_value());
        PayloadItem b{2, 40};
        CHECK(gch.try_send(std::move(b)).has_value());
        auto s1 = gate.stats();
        CHECK(s1.has_value());
        CHECK(s1->used_bytes == 80);
        CHECK(s1->active_leases == 2u);

        // try_send when channel is FULL rolls back lease & preserves item
        PayloadItem c{3, 10};
        const Status full_st = gch.try_send(std::move(c));
        CHECK(!full_st.has_value());
        CHECK(full_st.error() == Error::busy);
        CHECK(c.id == 3);
        CHECK(c.bytes == 10);
        auto s2 = gate.stats();
        CHECK(s2.has_value());
        CHECK(s2->used_bytes == 80);
        CHECK(s2->active_leases == 2u);

        // recv_leased keeps lease alive until dropped
        auto l1 = gch.try_recv_leased();
        CHECK(l1.has_value());
        CHECK(l1->value.id == 1);
        auto s3 = gate.stats();
        CHECK(s3.has_value());
        CHECK(s3->used_bytes == 80);
        CHECK(s3->active_leases == 2u);
        l1->lease = Lease{}; // release
        auto s4 = gate.stats();
        CHECK(s4.has_value());
        CHECK(s4->used_bytes == 40);
        CHECK(s4->active_leases == 1u);

        // recv drops lease automatically
        auto v2 = gch.try_recv();
        CHECK(v2.has_value());
        CHECK(v2->id == 2);
        auto s5 = gate.stats();
        CHECK(s5.has_value());
        CHECK(s5->used_bytes == 0);
        CHECK(s5->active_leases == 0u);

        // Stage 1 (ByteGate) backpressure cancelled by with_timeout -> 0 leaked leases
        auto big_hold = gate.try_acquire(LaneClass::fast, 90);
        CHECK(big_hold.has_value());
        auto t1 = coro::sync_wait(
            coro_gate_send_timeout_task(
                std::allocator_arg, g_pool, gch, sched, PayloadItem{10, 50}, 15u));
        CHECK(!t1.has_value());
        CHECK(t1.error() == Error::timeout);
        auto t1_cq = coro::sync_wait(
            coro_gate_send_cq_timeout_task(
                std::allocator_arg, g_pool, gch, cq, sched, PayloadItem{11, 50}, 15u),
            cq);
        CHECK(!t1_cq.has_value());
        CHECK(t1_cq.error() == Error::timeout);
        CHECK(big_hold->reset().has_value());
        auto s6 = gate.stats();
        CHECK(s6.has_value());
        CHECK(s6->used_bytes == 0);
        CHECK(s6->active_leases == 0u);

        // Stage 2 (AsyncChannel full) backpressure cancelled by with_timeout -> lease auto-released
        CHECK(gch.try_send(PayloadItem{20, 10}).has_value());
        CHECK(gch.try_send(PayloadItem{21, 10}).has_value());
        auto t2 = coro::sync_wait(
            coro_gate_send_timeout_task(
                std::allocator_arg, g_pool, gch, sched, PayloadItem{22, 10}, 15u));
        CHECK(!t2.has_value());
        CHECK(t2.error() == Error::timeout);
        auto s7 = gate.stats();
        CHECK(s7.has_value());
        CHECK(s7->used_bytes == 20);
        CHECK(s7->active_leases == 2u);

        // CQ send overload (Erratum C3: coro::acquire takes CoroCqDispatcher&)
        CHECK(gch.try_recv().has_value());
        auto cq_s = coro::sync_wait(
            coro_gate_send_cq_direct(
                std::allocator_arg, g_pool, gch, cq, PayloadItem{30, 15}), cq);
        CHECK(cq_s.has_value());
        auto s8 = gate.stats();
        CHECK(s8.has_value());
        CHECK(s8->used_bytes == 25);
        CHECK(s8->active_leases == 2u);

        // Leave items unread: ~GateAsyncChannel must drain & release all leases!
    }

    auto s_final = gate.stats();
    CHECK(s_final.has_value());
    CHECK(s_final->used_bytes == 0);
    CHECK(s_final->active_leases == 0u);
    CHECK(g_pool.in_use() == 0u);

    std::printf("  [PASS] test_gate_async_channel\n");
}

// ============================================================================
// 4. Timeouts: with_timeout + zero-extra-frame send_for / recv_for + C-1 test
// ============================================================================
Task<Expected<int, Error>> coro_with_timeout_recv(
    std::allocator_arg_t, TestPool&,
    AsyncChannel<int, 2u>& ch, EngineScheduler sched, uint64_t ms) noexcept {
    co_return co_await with_timeout(
        sched, DurationMs::from_ms(ms),
        coro_recv_env(std::allocator_arg, g_pool, ch));
}

Task<Expected<int, Error>> coro_recv_for_engine(
    std::allocator_arg_t, TestPool&,
    AsyncChannel<int, 2u>& ch, EngineScheduler sched, uint64_t ms) noexcept {
    co_return co_await ch.recv_for(sched, DurationMs::from_ms(ms));
}

Task<Status> coro_send_for_engine(
    std::allocator_arg_t, TestPool&,
    AsyncChannel<int, 1u>& ch, EngineScheduler sched, uint64_t ms, int v) noexcept {
    co_return co_await ch.send_for(sched, DurationMs::from_ms(ms), v);
}

Task<Expected<int, Error>> coro_recv_for_timer(
    std::allocator_arg_t, TestPool&,
    AsyncChannel<int, 2u>& ch, Timer& timer, EngineScheduler sched, uint64_t ms) noexcept {
    co_return co_await ch.recv_for(timer, DurationMs::from_ms(ms), sched);
}

Task<Expected<int, Error>> coro_recv_for_mock(
    std::allocator_arg_t, TestPool&,
    AsyncChannel<int, 2u>& ch, MockTimerBackend& mock,
    EngineScheduler sched, uint64_t ms, CancelToken cancel = {}) noexcept {
    co_return co_await ch.recv_for(mock, ms, sched, cancel);
}

Task<Expected<int, Error>> coro_recv_for_mock_cq(
    std::allocator_arg_t, TestPool&,
    AsyncChannel<int, 2u>& ch, MockTimerBackend& mock,
    CoroCqDispatcher& cq, uint64_t ms, CancelToken cancel = {}) noexcept {
    co_return co_await ch.recv_for(mock, ms, cq, cancel);
}

void test_timeouts(Engine& eng, CoroCqDispatcher& cq) noexcept {
    const EngineScheduler sched(eng);

    // Warmup engine timer
    {
        AsyncChannel<int, 2u> ch;
        auto r = coro::sync_wait(
            coro_recv_for_engine(std::allocator_arg, g_pool, ch, sched, 5u));
        CHECK(!r.has_value());
        CHECK(r.error() == Error::timeout);
    }

    // 4a. SLUICE_1.7 with_timeout wrapping EnvResumeTarget ch.recv()
    {
        AsyncChannel<int, 2u> ch;
        auto r = coro::sync_wait(
            coro_with_timeout_recv(std::allocator_arg, g_pool, ch, sched, 15u));
        CHECK(!r.has_value());
        CHECK(r.error() == Error::timeout);
    }

    // 4b. Zero-alloc send_for / recv_for on Engine backend
    {
        AsyncChannel<int, 2u> ch;
        AllocScope alloc;
        auto r = coro::sync_wait(
            coro_recv_for_engine(std::allocator_arg, g_pool, ch, sched, 10u));
        CHECK(alloc.count() == 0u);
        CHECK(!r.has_value());
        CHECK(r.error() == Error::timeout);

        AsyncChannel<int, 1u> ch_full;
        CHECK(ch_full.try_send(1).has_value());
        AllocScope alloc2;
        const Status st = coro::sync_wait(
            coro_send_for_engine(std::allocator_arg, g_pool, ch_full, sched, 10u, 2));
        CHECK(alloc2.count() == 0u);
        CHECK(!st.has_value());
        CHECK(st.error() == Error::timeout);
    }

    // 4c. Timer backend recv_for
    {
        auto tr = Timer::create_coro(eng);
        CHECK(tr.has_value());
        Timer timer = std::move(*tr);
        AsyncChannel<int, 2u> ch;
        auto r = coro::sync_wait(
            coro_recv_for_timer(std::allocator_arg, g_pool, ch, timer, sched, 10u));
        CHECK(!r.has_value());
        CHECK(r.error() == Error::timeout);
        CHECK(timer.close_and_destroy().has_value());
    }

    // 4d. MockTimerBackend: fast path 0-arm, delay_ms == 0, C-1 re-entrancy, peer-wins, ext-cancel, arm-fail
    {
        MockTimerBackend mock;
        AsyncChannel<int, 2u> ch;

        // Fast path: 0 timer arms even with delay_ms == 0
        CHECK(ch.try_send(77).has_value());
        auto fp = coro::sync_wait(
            coro_recv_for_mock(std::allocator_arg, g_pool, ch, mock, sched, 0u));
        CHECK(fp.has_value());
        CHECK(*fp == 77);
        CHECK(mock.arm_count.load() == 0u);

        // Empty + delay_ms == 0 -> immediate timeout, 0 timer arms
        auto z = coro::sync_wait(
            coro_recv_for_mock(std::allocator_arg, g_pool, ch, mock, sched, 0u));
        CHECK(!z.has_value());
        CHECK(z.error() == Error::timeout);
        CHECK(mock.arm_count.load() == 0u);

        // C-1 regression: timer firing MUST NOT re-entrantly invoke TimerBackend::cancel()
        mock.reset();
        mock.cancel_returns_true_on_reentry = true;
        auto fire_fn = [&mock]() noexcept {
            mock.wait_armed();
            CHECK(mock.fire_last(SLC_OK));
        };
        AsyncWorkerTask ft;
        ft.launch(eng, fire_fn);
        auto r_to = coro::sync_wait(
            coro_recv_for_mock(std::allocator_arg, g_pool, ch, mock, sched, 5000u));
        ft.wait();
        CHECK(!r_to.has_value());
        CHECK(r_to.error() == Error::timeout);
        CHECK(mock.reentrant_cancel_count.load() == 0u);

        // Peer wins & cancels timer cleanly (CQ target)
        mock.reset();
        auto peer_fn = [&ch, &mock]() noexcept {
            mock.wait_armed();
            CHECK(ch.try_send(88).has_value());
        };
        AsyncWorkerTask pt;
        pt.launch(eng, peer_fn);
        auto r_peer = coro::sync_wait(
            coro_recv_for_mock_cq(std::allocator_arg, g_pool, ch, mock, cq, 5000u), cq);
        pt.wait();
        CHECK(r_peer.has_value());
        CHECK(*r_peer == 88);
        CHECK(mock.cancel_count.load() == 1u);

        // External cancel wins
        mock.reset();
        CancelSource cs;
        auto cancel_fn = [&cs, &mock]() noexcept {
            mock.wait_armed();
            (void)cs.request_cancel(Error::cancelled);
        };
        AsyncWorkerTask ct;
        ct.launch(eng, cancel_fn);
        auto r_c = coro::sync_wait(
            coro_recv_for_mock(std::allocator_arg, g_pool, ch, mock, sched, 5000u, cs.token()));
        ct.wait();
        CHECK(!r_c.has_value());
        CHECK(r_c.error() == Error::cancelled);
        CHECK(mock.cancel_count.load() == 1u);

        // Timer arm failure
        mock.reset();
        mock.fail_arm = true;
        mock.fail_ec = SLC_ERR_BUSY;
        auto r_af = coro::sync_wait(
            coro_recv_for_mock(std::allocator_arg, g_pool, ch, mock, sched, 5000u));
        CHECK(!r_af.has_value());
        CHECK(r_af.error() == Error::busy);
        CHECK(mock.cancel_count.load() == 0u);
    }

    CHECK(g_pool.in_use() == 0u);
    std::printf("  [PASS] test_timeouts\n");
}

// ============================================================================
// 5. Cancel / Close Race Stress (5,000 + 2,000 iterations on 4-thread Engine)
// ============================================================================
Task<Status> coro_race_send(std::allocator_arg_t, TestPool&,
                            AsyncChannel<int, 1u>& ch, EngineScheduler sched,
                            int v, CancelToken tok, std::atomic<int>* done_cnt) noexcept {
    const Status st = co_await ch.send(sched, v, tok);
    done_cnt->fetch_add(1, std::memory_order_acq_rel);
    co_return st;
}

Task<Expected<int, Error>> coro_race_recv(std::allocator_arg_t, TestPool&,
                                          AsyncChannel<int, 1u>& ch, EngineScheduler sched,
                                          CancelToken tok, std::atomic<int>* done_cnt) noexcept {
    auto r = co_await ch.recv(sched, tok);
    done_cnt->fetch_add(1, std::memory_order_acq_rel);
    co_return r;
}

void test_cancel_close_race_stress() noexcept {
    EngineConfig cfg{};
    cfg.compute_threads = 4u;
    auto eng_r = Engine::create(cfg);
    CHECK(eng_r.has_value());
    Engine& eng = *eng_r;
    const EngineScheduler sched(eng);

    // 5,000-iter concurrent MPMC send/recv vs CancelSource::request_cancel
    {
        std::atomic<uint64_t> sent_ok{0u};
        std::atomic<uint64_t> recv_ok{0u};
        for (int iter = 0; iter < 5000; ++iter) {
            AsyncChannel<int, 1u> ch;
            CancelSource cs;
            std::atomic<int> done_cnt{0};

            auto cancel_fn = [&cs, iter]() noexcept {
                if ((iter & 1) == 0) {
                    std::this_thread::yield();
                }
                (void)cs.request_cancel(Error::cancelled);
            };
            auto peer_fn = [&ch, iter, &sent_ok]() noexcept {
                if ((iter & 3) != 0) {
                    if (ch.try_send(iter).has_value()) {
                        sent_ok.fetch_add(1u, std::memory_order_relaxed);
                    }
                }
            };
            AsyncWorkerTask t1;
            AsyncWorkerTask t2;
            t1.launch(eng, cancel_fn);
            t2.launch(eng, peer_fn);

            auto r = coro::sync_wait(
                coro_race_recv(std::allocator_arg, g_pool, ch, sched, cs.token(), &done_cnt));
            t1.wait();
            t2.wait();
            CHECK(done_cnt.load(std::memory_order_acquire) == 1); // exact-once resume
            if (r.has_value()) {
                CHECK(*r == iter);
                recv_ok.fetch_add(1u, std::memory_order_relaxed);
            } else {
                CHECK(r.error() == Error::cancelled);
            }
            // Drain any remaining item so sent_ok == recv_ok
            while (ch.try_recv().has_value()) {
                recv_ok.fetch_add(1u, std::memory_order_relaxed);
            }
        }
        CHECK(sent_ok.load() == recv_ok.load());
    }

    // 2,000-iter concurrent send/recv vs close() vs request_cancel
    {
        for (int iter = 0; iter < 2000; ++iter) {
            AsyncChannel<int, 1u> ch;
            if ((iter & 1) != 0) {
                CHECK(ch.try_send(iter).has_value());
            }
            CancelSource cs;
            std::atomic<int> done_cnt{0};

            auto close_fn = [&ch]() noexcept { ch.close(); };
            auto cancel_fn = [&cs]() noexcept { (void)cs.request_cancel(Error::cancelled); };
            AsyncWorkerTask t1;
            AsyncWorkerTask t2;
            t1.launch(eng, close_fn);
            t2.launch(eng, cancel_fn);

            if ((iter & 1) != 0) {
                const Status st = coro::sync_wait(
                    coro_race_send(std::allocator_arg, g_pool, ch, sched, iter, cs.token(), &done_cnt));
                CHECK(done_cnt.load(std::memory_order_acquire) == 1);
                CHECK(!st.has_value());
                CHECK(st.error() == Error::engine_closing || st.error() == Error::cancelled);
            } else {
                auto r = coro::sync_wait(
                    coro_race_recv(std::allocator_arg, g_pool, ch, sched, cs.token(), &done_cnt));
                CHECK(done_cnt.load(std::memory_order_acquire) == 1);
                CHECK(!r.has_value());
                CHECK(r.error() == Error::engine_closing || r.error() == Error::cancelled);
            }
            t1.wait();
            t2.wait();
        }
    }

    CHECK(g_pool.in_use() == 0u);
    std::printf("  [PASS] test_cancel_close_race_stress\n");
}

// ============================================================================
// 6. Regression (#73-7 & #73-2): TimedChannelAwaiter timer ec propagation
//    (SLC_ERR_ENGINE_CLOSING != timeout) & timed cancel-vs-peer conservation
// ============================================================================
Task<Status> coro_send_for_mock(
    std::allocator_arg_t, TestPool&,
    AsyncChannel<int, 1u>& ch, MockTimerBackend& mock,
    EngineScheduler sched, uint64_t ms, int v, CancelToken cancel = {}) noexcept {
    co_return co_await ch.send_for(mock, ms, sched, v, cancel);
}

void test_timed_closing_and_cancel_conservation(Engine& eng) noexcept {
    const EngineScheduler sched(eng);

    // 6a (#73-7): recv_for & send_for must report Error::engine_closing when timer
    // callback fires with SLC_ERR_ENGINE_CLOSING (not Error::timeout).
    {
        MockTimerBackend mock;
        AsyncChannel<int, 2u> ch;
        auto fire_closing = [&mock]() noexcept {
            mock.wait_armed();
            CHECK(mock.fire_last(SLC_ERR_ENGINE_CLOSING));
        };
        AsyncWorkerTask wt;
        wt.launch(eng, fire_closing);
        auto r = coro::sync_wait(
            coro_recv_for_mock(std::allocator_arg, g_pool, ch, mock, sched, 5000u));
        wt.wait();
        CHECK(!r.has_value());
        CHECK(r.error() == Error::engine_closing);
    }
    {
        MockTimerBackend mock;
        AsyncChannel<int, 1u> ch_full;
        CHECK(ch_full.try_send(1).has_value());
        auto fire_closing = [&mock]() noexcept {
            mock.wait_armed();
            CHECK(mock.fire_last(SLC_ERR_ENGINE_CLOSING));
        };
        AsyncWorkerTask wt;
        wt.launch(eng, fire_closing);
        const Status st = coro::sync_wait(
            coro_send_for_mock(std::allocator_arg, g_pool, ch_full, mock, sched, 5000u, 2));
        wt.wait();
        CHECK(!st.has_value());
        CHECK(st.error() == Error::engine_closing);
    }

    // 6b (#73-2): TimedChannelAwaiter recv_for cancel-vs-peer conservation (1000 iters)
    {
        std::atomic<uint64_t> sent_ok{0u};
        std::atomic<uint64_t> recv_ok{0u};
        for (int iter = 0; iter < 1000; ++iter) {
            MockTimerBackend mock;
            AsyncChannel<int, 2u> ch;
            CancelSource cs;

            auto cancel_fn = [&cs, iter]() noexcept {
                if ((iter & 1) == 0) {
                    std::this_thread::yield();
                }
                (void)cs.request_cancel(Error::cancelled);
            };
            auto peer_fn = [&ch, iter, &sent_ok]() noexcept {
                if (ch.try_send(iter).has_value()) {
                    sent_ok.fetch_add(1u, std::memory_order_relaxed);
                }
            };
            AsyncWorkerTask t1;
            AsyncWorkerTask t2;
            t1.launch(eng, cancel_fn);
            t2.launch(eng, peer_fn);

            auto r = coro::sync_wait(coro_recv_for_mock(
                std::allocator_arg, g_pool, ch, mock, sched, 5000u, cs.token()));
            t1.wait();
            t2.wait();
            if (r.has_value()) {
                CHECK(*r == iter);
                recv_ok.fetch_add(1u, std::memory_order_relaxed);
            } else {
                CHECK(r.error() == Error::cancelled);
            }
            while (ch.try_recv().has_value()) {
                recv_ok.fetch_add(1u, std::memory_order_relaxed);
            }
        }
        CHECK(sent_ok.load() == recv_ok.load());
    }

    CHECK(g_pool.in_use() == 0u);
    std::printf("  [PASS] test_timed_closing_and_cancel_conservation\n");
}

} // namespace

int main() {
    test_ring_and_raii_cleanup();

    EngineConfig cfg{};
    cfg.compute_threads = 2u;
    auto eng_r = Engine::create(cfg);
    CHECK(eng_r.has_value());
    Engine& eng = *eng_r;

    CoroCqDispatcher cq;
    CHECK(cq.init().has_value());

    test_hetero_and_close_wake(eng, cq);
    test_gate_async_channel(eng, cq);
    test_timeouts(eng, cq);
    test_timed_closing_and_cancel_conservation(eng);

    CHECK(cq.shutdown().has_value());

    test_cancel_close_race_stress();
    CHECK(g_pool.in_use() == 0u);
    std::printf("ALL test_v011_coro_channel PASSED\n");
    return 0;
}
