// v0.12.0 modules/coro_ext Phase 2 test suite: zero-alloc select, SelectResult,
// Claim-Before-Pop conservation law, duplicate/opposite-direction same-channel races,
// C-1 timer re-entrancy guard, cancel/default/watch branches, and custom SelectBranchTraits.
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

void operator delete(void* p) noexcept { std::free(p); }
void operator delete(void* p, std::size_t) noexcept { std::free(p); }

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

void operator delete(void* p, std::align_val_t) noexcept { aligned_free_raw(p); }
void operator delete(void* p, std::size_t, std::align_val_t) noexcept { aligned_free_raw(p); }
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

// >= 128 KiB slots for multi-branch select under -O0 ASan/UBSan builds.
using TestPool = CoroFramePool<131072u, 32u>;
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
    }
};

// Mock external readiness branch specializing SelectBranchTraits
// (mirrors how modules/net plugs in non-destructive readiness awaiters).
struct MockReadinessSource {
    std::atomic<bool> ready{false};
    SelectContext     ctx{};
    std::atomic<uint8_t> armed{0u};
    std::atomic<uint8_t> settled{0u};

    void trigger() noexcept {
        ready.store(true, std::memory_order_release);
        if (armed.load(std::memory_order_acquire) != 0u &&
            settled.exchange(1u, std::memory_order_acq_rel) == 0u) {
            if (ctx.try_claim_win()) {
                ctx.notify_won();
            } else {
                ctx.notify_lost();
            }
        }
    }
};

struct MockReadinessBranch {
    MockReadinessSource* src = nullptr;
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

namespace coro_ext {

template <>
struct SelectBranchTraits<MockReadinessBranch> {
    using result_type = ::sluice::cxx::Status;
    struct state_type {};
    static constexpr bool kIsDefaultBranch = false;

    static bool validate(const MockReadinessBranch& b, slc_err_t& out_ec) noexcept {
        if (b.src == nullptr) {
            out_ec = SLC_ERR_INVALID_ARG;
            return false;
        }
        return true;
    }
    static bool try_poll_ready(MockReadinessBranch& b, state_type&) noexcept {
        return b.src->ready.load(std::memory_order_acquire);
    }
    static SelectArmStatus arm(MockReadinessBranch& b, state_type&, SelectContext ctx) noexcept {
        b.src->ctx = ctx;
        b.src->settled.store(0u, std::memory_order_relaxed);
        b.src->armed.store(1u, std::memory_order_release);
        if (b.src->ready.load(std::memory_order_acquire)) {
            if (b.src->settled.exchange(1u, std::memory_order_acq_rel) == 0u) {
                if (ctx.try_claim_win()) {
                    return SelectArmStatus::completed_won;
                }
                return SelectArmStatus::aborted_lost;
            }
        }
        return SelectArmStatus::armed;
    }
    static bool try_cancel(MockReadinessBranch& b, state_type&) noexcept {
        return b.src->settled.exchange(1u, std::memory_order_acq_rel) == 0u;
    }
    static void retire(MockReadinessBranch& b, state_type&) noexcept {
        b.src->armed.store(0u, std::memory_order_release);
    }
    static result_type take_result(state_type&) noexcept {
        return ::sluice::cxx::Status::ok();
    }
};

} // namespace coro_ext
} // namespace sluice

namespace {

// ============================================================================
// 1. Biased vs Round-Robin Fairness & select_default Ordering
// ============================================================================
Task<void> coro_biased_and_fair(std::allocator_arg_t, TestPool&, EngineScheduler sched) noexcept {
    AsyncChannel<int, 4u> ch0;
    AsyncChannel<int, 4u> ch1;

    // Biased: always picks index 0 when both ready.
    int b0_wins = 0;
    for (int i = 0; i < 64; ++i) {
        CHECK(ch0.try_send(100 + i).has_value());
        CHECK(ch1.try_send(200 + i).has_value());
        auto r = co_await select(sched, channel_recv(ch0), channel_recv(ch1));
        CHECK(r.has_winner());
        CHECK(r.index() == 0u);
        CHECK(r.get<0>().has_value());
        CHECK(*r.get<0>() == 100 + i);
        ++b0_wins;
        // Drain ch1 so it stays bounded.
        auto d = ch1.try_recv();
        CHECK(d.has_value());
        CHECK(*d == 200 + i);
    }
    CHECK(b0_wins == 64);

    // Round-robin: balanced split across 1000 always-ready probes.
    int rr0 = 0;
    int rr1 = 0;
    for (int i = 0; i < 1000; ++i) {
        CHECK(ch0.try_send(i).has_value());
        CHECK(ch1.try_send(i).has_value());
        auto r = co_await select_fair(sched, channel_recv(ch0), channel_recv(ch1));
        CHECK(r.has_winner());
        r.visit([&](auto idx, auto& val) noexcept {
            if constexpr (decltype(idx)::value == 0u) {
                CHECK(val.has_value());
                ++rr0;
                CHECK(ch1.try_recv().has_value());
            } else {
                CHECK(val.has_value());
                ++rr1;
                CHECK(ch0.try_recv().has_value());
            }
        });
    }
    CHECK(rr0 == 500);
    CHECK(rr1 == 500);

    // select_default() always probed strictly LAST even under round_robin.
    for (int i = 0; i < 20; ++i) {
        auto r_def = co_await select(sched,
                                     SelectPolicy::round_robin,
                                     CancelToken{},
                                     select_default(),
                                     channel_recv(ch0));
        CHECK(r_def.has_winner());
        CHECK(r_def.index() == 0u);
        CHECK(r_def.get<0>().has_value());

        CHECK(ch0.try_send(777).has_value());
        auto r_ch = co_await select(sched,
                                    SelectPolicy::round_robin,
                                    CancelToken{},
                                    select_default(),
                                    channel_recv(ch0));
        CHECK(r_ch.has_winner());
        CHECK(r_ch.index() == 1u);
        CHECK(r_ch.get<1>().has_value());
        CHECK(*r_ch.get<1>() == 777);
    }
    co_return;
}

// ============================================================================
// 2. Simultaneous-Ready Conservation Law (0 lost items across 2,000+ iterations)
// ============================================================================
constexpr int kTotalPerChannel = 600; // 4 * 600 = 2400 tracked items (> 2000)

Task<void> coro_conservation_consumer(std::allocator_arg_t, TestPool&,
                                      AsyncChannel<TrackedMoveOnly, 8u>& ch0,
                                      AsyncChannel<TrackedMoveOnly, 8u>& ch1,
                                      AsyncChannel<TrackedMoveOnly, 8u>& ch2,
                                      AsyncChannel<TrackedMoveOnly, 8u>& ch3,
                                      EngineScheduler sched,
                                      std::atomic<uint8_t>* seen,
                                      std::atomic<int>* received) noexcept {
    bool open[4] = {true, true, true, true};
    while (open[0] || open[1] || open[2] || open[3]) {
        auto r = co_await select_fair(sched,
                                      channel_recv(ch0),
                                      channel_recv(ch1),
                                      channel_recv(ch2),
                                      channel_recv(ch3));
        CHECK(r.has_winner());
        const auto record = [&](std::size_t ch_idx, Expected<TrackedMoveOnly, Error>& v) noexcept {
            if (!v) {
                CHECK(v.error() == Error::engine_closing);
                open[ch_idx] = false;
                return;
            }
            const int id = v->val;
            CHECK(id >= 0 && id < 4 * kTotalPerChannel);
            const uint8_t prev = seen[id].exchange(1u, std::memory_order_acq_rel);
            CHECK(prev == 0u); // No duplicate delivery!
            received->fetch_add(1, std::memory_order_relaxed);
        };
        if (r.is<0>()) {
            record(0u, r.get<0>());
        } else if (r.is<1>()) {
            record(1u, r.get<1>());
        } else if (r.is<2>()) {
            record(2u, r.get<2>());
        } else {
            record(3u, r.get<3>());
        }
    }
    co_return;
}

void test_simultaneous_ready_conservation(Engine& eng) noexcept {
    const EngineScheduler sched(eng);
    AsyncChannel<TrackedMoveOnly, 8u> ch0, ch1, ch2, ch3;
    std::atomic<uint8_t> seen[4 * kTotalPerChannel]{};
    std::atomic<int> received{0};

    auto make_producer = [](AsyncChannel<TrackedMoveOnly, 8u>* ch, int base) noexcept {
        return [ch, base]() noexcept {
            for (int i = 0; i < kTotalPerChannel; ++i) {
                TrackedMoveOnly item(base + i);
                while (!ch->try_send(std::move(item)).has_value()) {
                    std::this_thread::yield();
                }
            }
            ch->close();
        };
    };

    auto p0_fn = make_producer(&ch0, 0 * kTotalPerChannel);
    auto p1_fn = make_producer(&ch1, 1 * kTotalPerChannel);
    auto p2_fn = make_producer(&ch2, 2 * kTotalPerChannel);
    auto p3_fn = make_producer(&ch3, 3 * kTotalPerChannel);

    std::thread t0(p0_fn);
    std::thread t1(p1_fn);
    std::thread t2(p2_fn);
    std::thread t3(p3_fn);

    coro::sync_wait(coro_conservation_consumer(
        std::allocator_arg, g_pool, ch0, ch1, ch2, ch3, sched, seen, &received));

    t0.join();
    t1.join();
    t2.join();
    t3.join();

    // Drain any residual items left in channels after close.
    auto drain = [&](AsyncChannel<TrackedMoveOnly, 8u>& ch) noexcept {
        while (auto v = ch.try_recv()) {
            const int id = v->val;
            CHECK(id >= 0 && id < 4 * kTotalPerChannel);
            CHECK(seen[id].exchange(1u, std::memory_order_acq_rel) == 0u);
            received.fetch_add(1, std::memory_order_relaxed);
        }
    };
    drain(ch0);
    drain(ch1);
    drain(ch2);
    drain(ch3);

    CHECK(received.load(std::memory_order_acquire) == 4 * kTotalPerChannel);
    for (int i = 0; i < 4 * kTotalPerChannel; ++i) {
        CHECK(seen[i].load(std::memory_order_relaxed) == 1u);
    }
    CHECK(TrackedMoveOnly::live.load(std::memory_order_acquire) == 0);
    std::printf("  [PASS] test_simultaneous_ready_conservation (2400 items, 0 lost)\n");
    std::fflush(stdout);
}

// ============================================================================
// 3. Duplicate & Opposite-Direction Same-Channel Races (AB-BA Deadlock Free)
// ============================================================================
Task<void> coro_same_channel_cases(std::allocator_arg_t, TestPool&, EngineScheduler sched) noexcept {
    // 3a. select(recv(ch), send(ch, val)) when ch is empty -> send wins, recv unlinked cleanly.
    {
        AsyncChannel<int, 2u> ch;
        auto r = co_await select(sched, channel_recv(ch), channel_send(ch, 42));
        CHECK(r.has_winner());
        CHECK(r.is<1>());
        CHECK(r.get<1>().has_value());
        auto d = ch.try_recv();
        CHECK(d.has_value());
        CHECK(*d == 42);
        CHECK(ch.empty());
    }

    // 3b. select(send(ch, val), recv(ch)) when ch is full -> recv wins, val NOT consumed.
    {
        AsyncChannel<TrackedMoveOnly, 1u> ch;
        CHECK(ch.try_send(TrackedMoveOnly(99)).has_value());
        TrackedMoveOnly unsent(123);
        auto r = co_await select(sched, channel_send_ref(ch, unsent), channel_recv(ch));
        CHECK(r.has_winner());
        CHECK(r.is<1>());
        CHECK(r.get<1>().has_value());
        CHECK(r.get<1>()->val == 99);
        CHECK(!unsent.moved);
        CHECK(unsent.val == 123);
        CHECK(ch.empty());
    }

    co_return;
}

Task<void> coro_dup_recv_waiter(std::allocator_arg_t, TestPool&,
                                AsyncChannel<int, 2u>& ch, EngineScheduler sched) noexcept {
    auto r = co_await select(sched, channel_recv(ch), channel_recv(ch));
    CHECK(r.has_winner());
    if (r.is<0>()) {
        CHECK(r.get<0>().has_value());
        CHECK(*r.get<0>() == 555);
    } else {
        CHECK(r.get<1>().has_value());
        CHECK(*r.get<1>() == 555);
    }
    co_return;
}

Task<void> coro_abba_pair(std::allocator_arg_t, TestPool&,
                          AsyncChannel<int, 2u>& a, AsyncChannel<int, 2u>& b,
                          EngineScheduler sched, std::atomic<int>* count) noexcept {
    for (int i = 0; i < 200; ++i) {
        auto r = co_await select(sched, channel_recv(a), channel_recv(b));
        CHECK(r.has_winner());
        if (r.is<0>() && r.get<0>().has_value()) {
            count->fetch_add(1, std::memory_order_relaxed);
        } else if (r.is<1>() && r.get<1>().has_value()) {
            count->fetch_add(1, std::memory_order_relaxed);
        }
    }
    co_return;
}

Task<void> coro_run_abba(std::allocator_arg_t, TestPool&,
                         AsyncChannel<int, 2u>& chA, AsyncChannel<int, 2u>& chB,
                         EngineScheduler sched,
                         std::atomic<int>* countA,
                         std::atomic<int>* countB) noexcept {
    auto t1 = coro_abba_pair(std::allocator_arg, g_pool, chA, chB, sched, countA);
    auto t2 = coro_abba_pair(std::allocator_arg, g_pool, chB, chA, sched, countB);
    (void)co_await coro::when_all(sched, std::move(t1), std::move(t2));
    co_return;
}

void test_same_channel_and_abba(Engine& eng) noexcept {
    const EngineScheduler sched(eng);
    coro::sync_wait(coro_same_channel_cases(std::allocator_arg, g_pool, sched));
    CHECK(TrackedMoveOnly::live.load(std::memory_order_acquire) == 0);

    {
        AsyncChannel<int, 2u> ch;
        auto send_fn = [&ch]() noexcept {
            std::this_thread::yield();
            CHECK(ch.try_send(555).has_value());
            CHECK(ch.try_send(666).has_value());
        };
        AsyncWorkerTask wt;
        wt.launch(eng, send_fn);
        coro::sync_wait(coro_dup_recv_waiter(std::allocator_arg, g_pool, ch, sched));
        wt.wait();
        auto rem = ch.try_recv();
        CHECK(rem.has_value());
        CHECK(*rem == 666);
        CHECK(ch.empty());
    }

    // Opposite-order AB-BA race across two channels
    {
        AsyncChannel<int, 2u> chA, chB;
        std::atomic<int> countA{0}, countB{0};
        auto feeder = [&chA, &chB]() noexcept {
            for (int i = 0; i < 200; ++i) {
                while (!chA.try_send(i).has_value()) {
                    std::this_thread::yield();
                }
                while (!chB.try_send(i).has_value()) {
                    std::this_thread::yield();
                }
            }
        };
        AsyncWorkerTask ft;
        ft.launch(eng, feeder);

        coro::sync_wait(coro_run_abba(
            std::allocator_arg, g_pool, chA, chB, sched, &countA, &countB));
        ft.wait();
        CHECK(countA.load() + countB.load() == 400);
    }

    std::printf("  [PASS] test_same_channel_and_abba\n");
    std::fflush(stdout);
}

// ============================================================================
// 4. Send/SendRef Recovery, Timer C-1 Re-Entrancy, Cancel, Watch, Custom Trait
// ============================================================================
Task<void> coro_send_ref_timeout(std::allocator_arg_t, TestPool&,
                                 AsyncChannel<TrackedMoveOnly, 1u>& full_ch,
                                 EngineScheduler sched,
                                 MockTimerBackend& mock) noexcept {
    TrackedMoveOnly item(314);
    auto r = co_await select(sched, channel_send_ref(full_ch, item), timer_after(mock, 5000u));
    CHECK(r.has_winner());
    CHECK(r.is<1>());
    CHECK(r.get<1>().has_value());
    CHECK(!item.moved);
    CHECK(item.val == 314);
    co_return;
}

Task<void> coro_leased_send_loses(std::allocator_arg_t, TestPool&,
                                  AsyncChannel<LeasedItem<int>, 1u>& full_ch,
                                  AsyncChannel<int, 1u>& ready_ch,
                                  EngineScheduler sched) noexcept {
    auto r = co_await select(
        sched,
        channel_send(full_ch, LeasedItem<int>{10, Lease{}}),
        channel_recv(ready_ch));
    CHECK(r.has_winner());
    CHECK(r.is<1>());
    CHECK(r.get<1>().has_value());
    CHECK(*r.get<1>() == 99);
    co_return;
}

Task<void> coro_on_cancel_and_watch(std::allocator_arg_t, TestPool&,
                                    AsyncChannel<int, 2u>& ch,
                                    WatchReceiver<int>& rx,
                                    CancelToken tok,
                                    CancelToken empty_tok,
                                    EngineScheduler sched) noexcept {
    auto r = co_await select(sched,
                             channel_recv(ch),
                             on_cancel(empty_tok),
                             on_cancel(tok),
                             watch_changed(rx));
    CHECK(r.has_winner());
    CHECK(r.is<2>());
    CHECK(!r.get<2>().has_value());
    CHECK(r.get<2>().error() == Error::cancelled);
    co_return;
}

Task<void> coro_watch_wins_select(std::allocator_arg_t, TestPool&,
                                  AsyncChannel<int, 2u>& ch,
                                  WatchReceiver<int>& rx,
                                  CoroCqDispatcher& cq) noexcept {
    auto r = co_await select(cq, channel_recv(ch), watch_changed(rx));
    CHECK(r.has_winner());
    CHECK(r.is<1>());
    CHECK(r.get<1>().has_value());
    CHECK(rx.get() == 77);
    co_return;
}

Task<void> coro_custom_trait_select(std::allocator_arg_t, TestPool&,
                                    AsyncChannel<int, 2u>& ch,
                                    MockReadinessSource& src,
                                    EngineScheduler sched) noexcept {
    auto r = co_await select(sched, channel_recv(ch), MockReadinessBranch{&src});
    CHECK(r.has_winner());
    CHECK(r.is<1>());
    CHECK(r.get<1>().has_value());
    co_return;
}

Task<void> coro_env_select(std::allocator_arg_t, TestPool&,
                           AsyncChannel<int, 2u>& ch) noexcept {
    auto r = co_await select(EnvResumeTarget{}, channel_recv(ch));
    CHECK(!r.has_winner());
    CHECK(r.error() == Error::invalid_arg);
    co_return;
}

Task<void> coro_engine_timer_select(std::allocator_arg_t, TestPool&,
                                    AsyncChannel<int, 2u>& ch,
                                    EngineScheduler sched) noexcept {
    auto r = co_await select(
        sched, channel_recv(ch), timer_after(EngineRef::from_native(sched.engine), 10u));
    CHECK(r.has_winner());
    CHECK(r.is<1>());
    CHECK(r.get<1>().has_value());
    co_return;
}

void test_branches_and_zero_alloc(Engine& eng, CoroCqDispatcher& cq) noexcept {
    const EngineScheduler sched(eng);

    // Warm up engine timer
    coro::sync_wait(coro_biased_and_fair(std::allocator_arg, g_pool, sched));

    // Zero-alloc check on fast-path biased + round_robin + default
    {
        AllocScope alloc;
        coro::sync_wait(coro_biased_and_fair(std::allocator_arg, g_pool, sched));
        CHECK(alloc.count() == 0u);
    }

    // channel_send_ref + MockTimerBackend C-1 re-entrancy
    {
        AsyncChannel<TrackedMoveOnly, 1u> full_ch;
        CHECK(full_ch.try_send(TrackedMoveOnly(1)).has_value());
        MockTimerBackend mock;
        auto fire = [&mock]() noexcept {
            mock.wait_armed();
            CHECK(mock.fire_last(SLC_OK));
        };
        AsyncWorkerTask ft;
        ft.launch(eng, fire);
        coro::sync_wait(coro_send_ref_timeout(std::allocator_arg, g_pool, full_ch, sched, mock));
        ft.wait();
        CHECK(mock.reentrant_cancel_count.load() == 0u);
        CHECK(full_ch.try_recv().has_value());
        CHECK(TrackedMoveOnly::live.load(std::memory_order_acquire) == 0);
    }

    // Owning channel_send with ByteGate::Lease cleanly destroyed on loss
    {
        auto gate_r = ByteGate::create(eng, 100, 100, false);
        CHECK(gate_r.has_value());
        ByteGate& gate = *gate_r;
        AsyncChannel<LeasedItem<int>, 1u> full_ch;
        AsyncChannel<int, 1u> ready_ch;
        auto l1 = gate.try_acquire(LaneClass::fast, 40, 0u, {});
        CHECK(l1.has_value());
        CHECK(full_ch.try_send(LeasedItem<int>{1, std::move(*l1)}).has_value());
        CHECK(ready_ch.try_send(99).has_value());
        coro::sync_wait(coro_leased_send_loses(std::allocator_arg, g_pool, full_ch, ready_ch, sched));
        CHECK(full_ch.try_recv().has_value());
        auto st = gate.stats();
        CHECK(st.has_value());
        CHECK(st->active_leases == 0u);
    }

    // on_cancel (with empty/invalid CancelToken) + watch_changed
    {
        AsyncChannel<int, 2u> ch;
        Watch<int> w(10);
        WatchReceiver<int> rx = w.subscribe();
        CancelSource cs;
        auto cancel_fn = [&cs]() noexcept {
            std::this_thread::yield();
            (void)cs.request_cancel(Error::cancelled);
        };
        AsyncWorkerTask ct;
        ct.launch(eng, cancel_fn);
        coro::sync_wait(coro_on_cancel_and_watch(
            std::allocator_arg, g_pool, ch, rx, cs.token(), CancelToken{}, sched));
        ct.wait();
    }

    // watch_changed wins under CoroCqDispatcher&
    {
        AsyncChannel<int, 2u> ch;
        Watch<int> w(10);
        WatchReceiver<int> rx = w.subscribe();
        auto pub_fn = [&w]() noexcept {
            std::this_thread::yield();
            CHECK(w.send(77).has_value());
        };
        AsyncWorkerTask pt;
        pt.launch(eng, pub_fn);
        coro::sync_wait(coro_watch_wins_select(std::allocator_arg, g_pool, ch, rx, cq), cq);
        pt.wait();
    }

    // Custom SelectBranchTraits plugin
    {
        AsyncChannel<int, 2u> ch;
        MockReadinessSource src;
        auto trig = [&src]() noexcept {
            while (src.armed.load(std::memory_order_acquire) == 0u) {
                std::this_thread::yield();
            }
            src.trigger();
        };
        AsyncWorkerTask tt;
        tt.launch(eng, trig);
        coro::sync_wait(coro_custom_trait_select(std::allocator_arg, g_pool, ch, src, sched));
        tt.wait();
    }

    // EnvResumeTarget with no CoroEnv returns invalid_arg
    {
        AsyncChannel<int, 2u> dummy_ch;
        coro::sync_wait(coro_env_select(std::allocator_arg, g_pool, dummy_ch));
    }

#if SLUICE_CXX_HAS_V17_TIMER
    // Native SLUICE_1.7 EngineRef timer_after (warmup lazily initializes TimerCore)
    {
        AsyncChannel<int, 2u> ch;
        coro::sync_wait(coro_engine_timer_select(std::allocator_arg, g_pool, ch, sched));
        AllocScope alloc;
        coro::sync_wait(coro_engine_timer_select(std::allocator_arg, g_pool, ch, sched));
        CHECK(alloc.count() == 0u);
    }
#endif

    CHECK(g_pool.in_use() == 0u);
    std::printf("  [PASS] test_branches_and_zero_alloc\n");
    std::fflush(stdout);
}

// ============================================================================
// 5. Regression (#73-5): Multi-coroutine lockstep select_fair must not starve
//    a branch due to shared static cursor; explicit SelectCursor also verified.
// ============================================================================
Task<void> coro_lockstep_select_fair(std::allocator_arg_t, TestPool&,
                                     int my_id,
                                     int iters,
                                     std::atomic<int>* turn,
                                     EngineScheduler sched,
                                     int* wins0,
                                     int* wins1) noexcept {
    AsyncChannel<int, 2u> ch0;
    AsyncChannel<int, 2u> ch1;
    for (int i = 0; i < iters; ++i) {
        while (turn->load(std::memory_order_acquire) != my_id) {
            std::this_thread::yield();
        }
        CHECK(ch0.try_send(i).has_value());
        CHECK(ch1.try_send(i).has_value());
        auto r = co_await select_fair(sched, channel_recv(ch0), channel_recv(ch1));
        CHECK(r.has_winner());
        if (r.is<0>()) {
            CHECK(r.get<0>().has_value());
            ++(*wins0);
            CHECK(ch1.try_recv().has_value());
        } else {
            CHECK(r.get<1>().has_value());
            ++(*wins1);
            CHECK(ch0.try_recv().has_value());
        }
        turn->store(1 - my_id, std::memory_order_release);
    }
    co_return;
}

Task<void> coro_lockstep_select_cursor(std::allocator_arg_t, TestPool&,
                                       int my_id,
                                       int iters,
                                       std::atomic<int>* turn,
                                       EngineScheduler sched,
                                       int* wins0,
                                       int* wins1) noexcept {
    AsyncChannel<int, 2u> ch0;
    AsyncChannel<int, 2u> ch1;
    SelectCursor cursor{};
    for (int i = 0; i < iters; ++i) {
        while (turn->load(std::memory_order_acquire) != my_id) {
            std::this_thread::yield();
        }
        CHECK(ch0.try_send(i).has_value());
        CHECK(ch1.try_send(i).has_value());
        auto r = co_await select_fair(sched, cursor, channel_recv(ch0), channel_recv(ch1));
        CHECK(r.has_winner());
        if (r.is<0>()) {
            CHECK(r.get<0>().has_value());
            ++(*wins0);
            CHECK(ch1.try_recv().has_value());
        } else {
            CHECK(r.get<1>().has_value());
            ++(*wins1);
            CHECK(ch0.try_recv().has_value());
        }
        turn->store(1 - my_id, std::memory_order_release);
    }
    co_return;
}

void test_select_fair_no_lockstep_starvation(Engine& eng) noexcept {
    const EngineScheduler sched(eng);
    constexpr int kIters = 100;

    // 5a. Implicit select_fair with two lockstep coroutines sharing identical template args
    {
        std::atomic<int> turn{0};
        int a0 = 0, a1 = 0, b0 = 0, b1 = 0;
        auto run_a = [&]() noexcept {
            coro::sync_wait(coro_lockstep_select_fair(
                std::allocator_arg, g_pool, 0, kIters, &turn, sched, &a0, &a1));
        };
        auto run_b = [&]() noexcept {
            coro::sync_wait(coro_lockstep_select_fair(
                std::allocator_arg, g_pool, 1, kIters, &turn, sched, &b0, &b1));
        };
        std::thread ta(run_a);
        std::thread tb(run_b);
        ta.join();
        tb.join();
        CHECK(a0 == kIters / 2 && a1 == kIters / 2);
        CHECK(b0 == kIters / 2 && b1 == kIters / 2);
    }

    // 5b. Explicit per-coroutine SelectCursor
    {
        std::atomic<int> turn{0};
        int a0 = 0, a1 = 0, b0 = 0, b1 = 0;
        auto run_a = [&]() noexcept {
            coro::sync_wait(coro_lockstep_select_cursor(
                std::allocator_arg, g_pool, 0, kIters, &turn, sched, &a0, &a1));
        };
        auto run_b = [&]() noexcept {
            coro::sync_wait(coro_lockstep_select_cursor(
                std::allocator_arg, g_pool, 1, kIters, &turn, sched, &b0, &b1));
        };
        std::thread ta(run_a);
        std::thread tb(run_b);
        ta.join();
        tb.join();
        CHECK(a0 == kIters / 2 && a1 == kIters / 2);
        CHECK(b0 == kIters / 2 && b1 == kIters / 2);
    }

    CHECK(g_pool.in_use() == 0u);
    std::printf("  [PASS] test_select_fair_no_lockstep_starvation\n");
    std::fflush(stdout);
}

} // namespace

int main() {
    EngineConfig cfg{};
    cfg.compute_threads = 4u;
    auto eng_r = Engine::create(cfg);
    CHECK(eng_r.has_value());
    Engine& eng = *eng_r;

    CoroCqDispatcher cq;
    CHECK(cq.init().has_value());

    test_branches_and_zero_alloc(eng, cq);
    test_simultaneous_ready_conservation(eng);
    test_same_channel_and_abba(eng);
    test_select_fair_no_lockstep_starvation(eng);

    CHECK(cq.shutdown().has_value());
    CHECK(g_pool.in_use() == 0u);
    std::printf("ALL test_v012_coro_select PASSED\n");
    return 0;
}
