// v0.12.0 modules/coro_ext Phase 2 test suite: Watch<T> latest-value broadcast
// (multi-reader, ByteGate::set_budget dynamic reload, final-update-before-close drain)
// and batch_channel_recv (Span<T> & InlineBatch<T, MaxK>, persistent batch_accept_fn,
// single timer arm, partial batch preservation, LeasedItem, C-1 re-entrancy).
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

// >= 64 KiB slots for -O0 ASan/UBSan builds.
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
} // namespace sluice

namespace {

// ============================================================================
// 1. Watch<T>: Version, Conflation, Final-Update-Before-Close, Move-Only modify
// ============================================================================
struct RuntimeConfig {
    int64_t total_bytes;
    int64_t fast_reserve_bytes;
    bool    draining;
};

Task<void> coro_watch_final_drain(std::allocator_arg_t, TestPool&,
                                  WatchReceiver<int>& rx,
                                  EngineScheduler sched) noexcept {
    const Status s1 = co_await rx.changed(sched);
    CHECK(s1.has_value());
    CHECK(rx.get() == 999);
    const Status s2 = co_await rx.changed(sched);
    CHECK(!s2.has_value());
    CHECK(s2.error() == Error::engine_closing);
    co_return;
}

Task<void> coro_watch_multi_waiter(std::allocator_arg_t, TestPool&,
                                   WatchReceiver<int> rx,
                                   EngineScheduler sched,
                                   std::atomic<int>* woken_sum) noexcept {
    const Status s = co_await rx.changed(sched);
    CHECK(s.has_value());
    woken_sum->fetch_add(rx.get(), std::memory_order_relaxed);
    co_return;
}

Task<void> coro_run_watch_multi(std::allocator_arg_t, TestPool&,
                                WatchReceiver<int> rx1,
                                WatchReceiver<int> rx2,
                                WatchReceiver<int> rx3,
                                EngineScheduler sched,
                                std::atomic<int>* woken_sum) noexcept {
    auto t1 = coro_watch_multi_waiter(std::allocator_arg, g_pool, rx1, sched, woken_sum);
    auto t2 = coro_watch_multi_waiter(std::allocator_arg, g_pool, rx2, sched, woken_sum);
    auto t3 = coro_watch_multi_waiter(std::allocator_arg, g_pool, rx3, sched, woken_sum);
    (void)co_await coro::when_all(sched, std::move(t1), std::move(t2), std::move(t3));
    co_return;
}

Task<Status> coro_budget_reloader(std::allocator_arg_t, TestPool&,
                                  ByteGate& gate,
                                  WatchReceiver<RuntimeConfig> cfg_rx,
                                  AsyncChannel<int, 8u>& work_ch,
                                  EngineScheduler sched,
                                  int* applied_count) noexcept {
    for (;;) {
        auto sel = co_await select(sched, watch_changed(cfg_rx), channel_recv(work_ch));
        if (!sel) {
            co_return Status(sel.error());
        }
        if (sel.is<0>()) {
            if (!sel.get<0>()) {
                break;
            }
            const RuntimeConfig cfg = cfg_rx.get();
            CHECK(gate.set_budget(cfg.total_bytes, cfg.fast_reserve_bytes).has_value());
            ++(*applied_count);
            if (cfg.draining) {
                break;
            }
        } else {
            auto& item = sel.get<1>();
            if (!item) {
                break;
            }
        }
    }
    co_return Status::ok();
}

void test_watch_basics_and_reload(Engine& eng) noexcept {
    const EngineScheduler sched(eng);

    std::fprintf(stderr, "[watch_batch] 1a basics\n");
    // 1a. Initial version, subscribe vs subscribe_initial, conflation, has_changed/mark_seen/mark_changed
    {
        Watch<int> w(10);
        CHECK(w.version() == 1u);
        CHECK(!w.is_closed());
        CHECK(w.get() == 10);

        auto rx = w.subscribe();
        auto rx0 = w.subscribe_initial();
        CHECK(rx.seen_version() == 1u);
        CHECK(rx0.seen_version() == 0u);
        auto hc0 = rx0.has_changed();
        CHECK(hc0.has_value() && *hc0);
        auto hc1 = rx.has_changed();
        CHECK(hc1.has_value() && !*hc1);

        // Conflate 200 rapid updates
        for (int i = 1; i <= 200; ++i) {
            CHECK(w.send(i).has_value());
        }
        CHECK(w.version() == 201u);
        CHECK(rx.get_and_update() == 200);
        CHECK(rx.seen_version() == 201u);
        rx.mark_changed();
        CHECK(rx.seen_version() == 0u);
        rx.mark_seen();
        CHECK(rx.seen_version() == 201u);
    }

    std::fprintf(stderr, "[watch_batch] 1b move-only modify\n");
    // 1b. Non-copyable move-only T via borrow() & modify()
    {
        Watch<TrackedMoveOnly> w(std::in_place, 5);
        CHECK(w.version() == 1u);
        // modify returning false -> no version bump
        CHECK(w.modify([](TrackedMoveOnly& v) noexcept -> bool {
            CHECK(v.val == 5);
            return false;
        }).has_value());
        CHECK(w.version() == 1u);
        // modify returning true -> bumps version
        CHECK(w.modify([](TrackedMoveOnly& v) noexcept -> bool {
            v.val = 42;
            return true;
        }).has_value());
        CHECK(w.version() == 2u);
        {
            auto g = w.borrow();
            CHECK(g->val == 42);
            CHECK(g.version() == 2u);
        }
        // After close(), send() leaves value untouched
        w.close();
        TrackedMoveOnly after(777);
        const Status st = w.send(std::move(after));
        CHECK(!st.has_value());
        CHECK(st.error() == Error::engine_closing);
        CHECK(!after.moved);
        CHECK(after.val == 777);
    }
    CHECK(TrackedMoveOnly::live.load(std::memory_order_acquire) == 0);

    std::fprintf(stderr, "[watch_batch] 1c final-update-before-close\n");
    // 1c. Final-update-before-close drain
    {
        Watch<int> w(1);
        auto rx = w.subscribe();
        CHECK(w.send(999).has_value());
        w.close();
        AllocScope alloc;
        coro::sync_wait(coro_watch_final_drain(std::allocator_arg, g_pool, rx, sched));
        CHECK(alloc.count() == 0u);
    }

    std::fprintf(stderr, "[watch_batch] 1d multi-waiter\n");
    // 1d. Multi-waiter broadcast + concurrent readers
    {
        Watch<int> w(0);
        auto rx1 = w.subscribe();
        auto rx2 = w.subscribe();
        auto rx3 = w.subscribe();
        std::atomic<int> woken_sum{0};
        auto pub_fn = [&w]() noexcept {
            while (w.active_waiters() < 3u) {
                std::this_thread::yield();
            }
            CHECK(w.send(10).has_value());
        };
        std::thread pt(pub_fn);
        coro::sync_wait(coro_run_watch_multi(
            std::allocator_arg, g_pool, rx1, rx2, rx3, sched, &woken_sum));
        pt.join();
        CHECK(woken_sum.load() == 30);
    }

    std::fprintf(stderr, "[watch_batch] 1e budget reloader\n");
    // 1e. Dynamic ByteGate::set_budget reloader + select(watch_changed, channel_recv)
    {
        auto gate_r = ByteGate::create(eng, 100, 100, false);
        CHECK(gate_r.has_value());
        ByteGate& gate = *gate_r;
        Watch<RuntimeConfig> cfg_w(RuntimeConfig{100, 100, false});
        AsyncChannel<int, 8u> work_ch;
        int applied = 0;

        auto updater = [&cfg_w, &work_ch]() noexcept {
            CHECK(work_ch.try_send(1).has_value());
            CHECK(cfg_w.send(RuntimeConfig{500, 200, false}).has_value());
            std::this_thread::yield();
            CHECK(cfg_w.send(RuntimeConfig{800, 400, true}).has_value());
        };
        auto cfg_rx = cfg_w.subscribe();
        AsyncWorkerTask ut;
        ut.launch(eng, updater);
        const Status st = coro::sync_wait(coro_budget_reloader(
            std::allocator_arg, g_pool, gate, std::move(cfg_rx), work_ch, sched, &applied));
        ut.wait();
        CHECK(st.has_value());
        CHECK(applied >= 1);
    }

    std::printf("  [PASS] test_watch_basics_and_reload\n");
    std::fflush(stdout);
}

// ============================================================================
// 2. batch_channel_recv: Fast Path, Partial Timeout/Close/Cancel, InlineBatch, C-1
// ============================================================================
Task<BatchResult> coro_batch_span_mock(std::allocator_arg_t, TestPool&,
                                       AsyncChannel<int, 8u>& ch,
                                       Span<int> out,
                                       MockTimerBackend& mock,
                                       EngineScheduler sched,
                                       uint64_t ms,
                                       CancelToken tok = {}) noexcept {
    co_return co_await batch_channel_recv(ch, out, mock, ms, sched, tok);
}

Task<BatchResult> coro_batch_span_cq(std::allocator_arg_t, TestPool&,
                                     AsyncChannel<int, 8u>& ch,
                                     Span<int> out,
                                     MockTimerBackend& mock,
                                     CoroCqDispatcher& cq,
                                     uint64_t ms) noexcept {
    co_return co_await batch_channel_recv(ch, out, mock, ms, cq);
}

Task<BatchResult> coro_batch_inline_leased(std::allocator_arg_t, TestPool&,
                                           GateAsyncChannel<int, 16u>& gch,
                                           InlineBatch<LeasedItem<int>, 4u>& out,
                                           MockTimerBackend& mock,
                                           EngineScheduler sched,
                                           uint64_t ms) noexcept {
    co_return co_await batch_channel_recv(gch.channel(), out, mock, ms, sched);
}

Task<BatchResult> coro_batch_from_first(std::allocator_arg_t, TestPool&,
                                        AsyncChannel<int, 8u>& ch,
                                        Span<int> out,
                                        MockTimerBackend& mock,
                                        EngineScheduler sched,
                                        DurationMs window) noexcept {
    co_return co_await batch_channel_recv_from_first(
        std::allocator_arg, g_pool, ch, out, mock, window, sched);
}

#if SLUICE_CXX_HAS_V17_TIMER
Task<void> coro_batch_fan_in_conservation(std::allocator_arg_t, TestPool&,
                                          AsyncChannel<TrackedMoveOnly, 32u>& ch,
                                          InlineBatch<TrackedMoveOnly, 16u>& batch,
                                          EngineScheduler sched,
                                          std::atomic<uint8_t>* seen,
                                          int* total_got,
                                          int total_expected) noexcept {
    while (*total_got < total_expected) {
        batch.clear();
        const BatchResult br = co_await batch_channel_recv(
            ch, batch, sched, DurationMs{50u});
        for (std::size_t i = 0u; i < br.count; ++i) {
            const int id = batch[i].val;
            CHECK(id >= 0 && id < total_expected);
            CHECK(seen[id].exchange(1u, std::memory_order_acq_rel) == 0u);
            ++(*total_got);
        }
        batch.clear();
        if (br.is_closed()) {
            break;
        }
    }
    co_return;
}
#endif

void test_batch_channel_recv(Engine& eng, CoroCqDispatcher& cq) noexcept {
    const EngineScheduler sched(eng);
    MockTimerBackend mock;

    std::fprintf(stderr, "[watch_batch] 2a fast-path drain\n");
    // 2a. Fast-path bulk drain (0 timer arms, 0 heap allocs)
    {
        AsyncChannel<int, 8u> ch;
        for (int i = 0; i < 6; ++i) {
            CHECK(ch.try_send(10 + i).has_value());
        }
        int buf[4]{};
        AllocScope alloc;
        const BatchResult br = coro::sync_wait(coro_batch_span_mock(
            std::allocator_arg, g_pool, ch, Span<int>(buf, 4u), mock, sched, 5000u));
        CHECK(alloc.count() == 0u);
        CHECK(br.is_full());
        CHECK(!br.has_error());
        CHECK(br.count == 4u);
        CHECK(mock.arm_count.load() == 0u);
        for (int i = 0; i < 4; ++i) {
            CHECK(buf[i] == 10 + i);
        }

        // Remaining 2 items with delay_ms == 0 -> partial timeout (has_error() == false!)
        const BatchResult br2 = coro::sync_wait(coro_batch_span_mock(
            std::allocator_arg, g_pool, ch, Span<int>(buf, 4u), mock, sched, 0u));
        CHECK(br2.timed_out());
        CHECK(br2.count == 2u);
        CHECK(!br2.has_error());
        CHECK(buf[0] == 14 && buf[1] == 15);

        // Empty with delay_ms == 0 -> empty timeout (has_error() == true)
        const BatchResult br3 = coro::sync_wait(coro_batch_span_mock(
            std::allocator_arg, g_pool, ch, Span<int>(buf, 4u), mock, sched, 0u));
        CHECK(br3.timed_out());
        CHECK(br3.count == 0u);
        CHECK(br3.has_error());
    }

    std::fprintf(stderr, "[watch_batch] 2b partial timeout\n");
    // 2b. Partial batch preserved on timeout (C-1 re-entrancy verified)
    {
        mock.reset();
        AsyncChannel<int, 8u> ch;
        int buf[4]{};
        auto prod_and_to = [&ch, &mock]() noexcept {
            mock.wait_armed();
            CHECK(ch.try_send(101).has_value());
            CHECK(ch.try_send(102).has_value());
            CHECK(mock.fire_last(SLC_OK));
        };
        AsyncWorkerTask wt;
        wt.launch(eng, prod_and_to);
        const BatchResult br = coro::sync_wait(coro_batch_span_mock(
            std::allocator_arg, g_pool, ch, Span<int>(buf, 4u), mock, sched, 5000u));
        wt.wait();
        CHECK(br.timed_out());
        CHECK(br.count == 2u);
        CHECK(!br.has_error());
        CHECK(buf[0] == 101 && buf[1] == 102);
        CHECK(mock.arm_count.load() == 1u);
        CHECK(mock.reentrant_cancel_count.load() == 0u);
    }

    std::fprintf(stderr, "[watch_batch] 2c partial close cq\n");
    // 2c. Partial batch preserved on close() (CQ dispatcher)
    {
        mock.reset();
        AsyncChannel<int, 8u> ch;
        int buf[4]{};
        auto prod_and_close = [&ch, &mock]() noexcept {
            mock.wait_armed();
            CHECK(ch.try_send(201).has_value());
            ch.close();
        };
        AsyncWorkerTask wt;
        wt.launch(eng, prod_and_close);
        const BatchResult br = coro::sync_wait(coro_batch_span_cq(
            std::allocator_arg, g_pool, ch, Span<int>(buf, 4u), mock, cq, 5000u), cq);
        wt.wait();
        CHECK(br.is_closed());
        CHECK(br.count == 1u);
        CHECK(br.has_error());
        CHECK(buf[0] == 201);
        CHECK(mock.cancel_count.load() == 1u);
    }

    std::fprintf(stderr, "[watch_batch] 2d partial cancel\n");
    // 2d. Partial batch preserved on CancelToken
    {
        mock.reset();
        AsyncChannel<int, 8u> ch;
        int buf[4]{};
        CancelSource cs;
        auto prod_and_cancel = [&ch, &mock, &cs]() noexcept {
            mock.wait_armed();
            CHECK(ch.try_send(301).has_value());
            (void)cs.request_cancel(Error::cancelled);
        };
        AsyncWorkerTask wt;
        wt.launch(eng, prod_and_cancel);
        const BatchResult br = coro::sync_wait(coro_batch_span_mock(
            std::allocator_arg, g_pool, ch, Span<int>(buf, 4u), mock, sched, 5000u, cs.token()));
        wt.wait();
        CHECK(br.is_cancelled());
        CHECK(br.count == 1u);
        CHECK(buf[0] == 301);
        CHECK(mock.cancel_count.load() == 1u);
    }

    std::fprintf(stderr, "[watch_batch] 2e inline leased\n");
    // 2e. InlineBatch<LeasedItem<int>, 4> coupled to GateAsyncChannel
    {
        mock.reset();
        auto gate_r = ByteGate::create(eng, 100, 100, false);
        CHECK(gate_r.has_value());
        ByteGate& gate = *gate_r;
        GateAsyncChannel<int, 16u> gch(gate, LaneClass::fast);
        for (int i = 0; i < 4; ++i) {
            CHECK(gch.try_send(10 + i).has_value());
        }
        InlineBatch<LeasedItem<int>, 4u> batch;
        const BatchResult br = coro::sync_wait(coro_batch_inline_leased(
            std::allocator_arg, g_pool, gch, batch, mock, sched, 5000u));
        CHECK(br.is_full());
        CHECK(br.count == 4u);
        CHECK(batch.size() == 4u);
        auto s_held = gate.stats();
        CHECK(s_held.has_value());
        CHECK(s_held->active_leases == 4u);
        batch.clear();
        auto s_rel = gate.stats();
        CHECK(s_rel.has_value());
        CHECK(s_rel->active_leases == 0u);
    }

    std::fprintf(stderr, "[watch_batch] 2f from_first\n");
    // 2f. batch_channel_recv_from_first coalescing
    {
        mock.reset();
        AsyncChannel<int, 8u> ch;
        int buf[4]{};
        auto feeder = [&ch, &mock]() noexcept {
            while (ch.try_send(500).has_value()) {
                break;
            }
            mock.wait_armed();
            CHECK(ch.try_send(501).has_value());
            CHECK(mock.fire_last(SLC_OK));
        };
        AsyncWorkerTask wt;
        wt.launch(eng, feeder);
        const BatchResult br = coro::sync_wait(coro_batch_from_first(
            std::allocator_arg, g_pool, ch, Span<int>(buf, 4u), mock, sched, DurationMs{5000u}));
        wt.wait();
        CHECK(br.timed_out());
        CHECK(br.count == 2u);
        CHECK(buf[0] == 500 && buf[1] == 501);
        CHECK(mock.arm_count.load() == 1u);
    }

#if SLUICE_CXX_HAS_V17_TIMER
    std::fprintf(stderr, "[watch_batch] 2g fan-in conservation\n");
    // 2g. Fan-in conservation law with persistent batch_accept_fn (2000 TrackedMoveOnly items)
    {
        constexpr int kProducers = 4;
        constexpr int kPerProd = 500;
        constexpr int kTotal = kProducers * kPerProd;
        AsyncChannel<TrackedMoveOnly, 32u> ch;
        InlineBatch<TrackedMoveOnly, 16u> batch;
        std::atomic<uint8_t> seen[kTotal]{};
        int total_got = 0;

        auto make_prod = [&](int base) noexcept {
            return [&ch, base]() noexcept {
                for (int i = 0; i < kPerProd; ++i) {
                    TrackedMoveOnly item(base + i);
                    while (!ch.try_send(std::move(item)).has_value()) {
                        std::this_thread::yield();
                    }
                }
            };
        };
        auto f0 = make_prod(0 * kPerProd);
        auto f1 = make_prod(1 * kPerProd);
        auto f2 = make_prod(2 * kPerProd);
        auto f3 = make_prod(3 * kPerProd);
        std::thread p0(f0);
        std::thread p1(f1);
        std::thread p2(f2);
        std::thread p3(f3);

        coro::sync_wait(coro_batch_fan_in_conservation(
            std::allocator_arg, g_pool, ch, batch, sched, seen, &total_got, kTotal));

        p0.join();
        p1.join();
        p2.join();
        p3.join();
        batch.clear();
        CHECK(total_got == kTotal);
        for (int i = 0; i < kTotal; ++i) {
            CHECK(seen[i].load(std::memory_order_relaxed) == 1u);
        }
        CHECK(TrackedMoveOnly::live.load(std::memory_order_acquire) == 0);
    }
#endif

    CHECK(g_pool.in_use() == 0u);
    std::printf("  [PASS] test_batch_channel_recv\n");
    std::fflush(stdout);
}

// ============================================================================
// 3. Issue #73 Regressions:
//    - #73-3: SpanBatchSink::accept_raw with nothrow_copy_constructible +
//             nothrow_move_assignable, non-copy-assignable type (Release-safe)
//    - #73-4: InlineBatch::take_at compacts slots and decrements count_
//    - #73-6: Watch same-thread nested borrow()/get() while writer is waiting
//    - #73-7: BatchRecvAwaiter::on_timer_cb preserves SLC_ERR_ENGINE_CLOSING
//    - #73-2: BatchRecvAwaiter & WatchChangedAwaiter cancel-vs-peer races
// ============================================================================
struct CopyCtorMoveAssignOnly {
    int val = -1;

    constexpr CopyCtorMoveAssignOnly() noexcept = default;
    constexpr explicit CopyCtorMoveAssignOnly(int v) noexcept : val(v) {}
    constexpr CopyCtorMoveAssignOnly(const CopyCtorMoveAssignOnly&) noexcept = default;
    CopyCtorMoveAssignOnly& operator=(const CopyCtorMoveAssignOnly&) = delete;
    constexpr CopyCtorMoveAssignOnly(CopyCtorMoveAssignOnly&& other) noexcept
        : val(other.val) {
        other.val = -2;
    }
    constexpr CopyCtorMoveAssignOnly& operator=(CopyCtorMoveAssignOnly&& other) noexcept {
        if (this != &other) {
            val = other.val;
            other.val = -2;
        }
        return *this;
    }
    ~CopyCtorMoveAssignOnly() noexcept = default;
};

static_assert(std::is_nothrow_copy_constructible_v<CopyCtorMoveAssignOnly>);
static_assert(std::is_nothrow_move_assignable_v<CopyCtorMoveAssignOnly>);
static_assert(!std::is_copy_assignable_v<CopyCtorMoveAssignOnly>);

Task<BatchResult> coro_batch_copy_ctor_only(
    std::allocator_arg_t, TestPool&,
    AsyncChannel<CopyCtorMoveAssignOnly, 4u>& ch,
    Span<CopyCtorMoveAssignOnly> out,
    MockTimerBackend& mock,
    EngineScheduler sched,
    DurationMs timeout) noexcept {
    co_return co_await batch_channel_recv(ch, out, mock, timeout, sched);
}

Task<BatchResult> coro_batch_span_mock4(
    std::allocator_arg_t, TestPool&,
    AsyncChannel<int, 4u>& ch,
    Span<int> out,
    MockTimerBackend& mock,
    EngineScheduler sched,
    DurationMs timeout,
    CancelToken cancel = {}) noexcept {
    co_return co_await batch_channel_recv(ch, out, mock, timeout, sched, cancel);
}

Task<Status> coro_watch_changed_cancel(
    std::allocator_arg_t, TestPool&,
    WatchReceiver<int>& rx,
    EngineScheduler sched,
    CancelToken tok) noexcept {
    co_return co_await rx.changed(sched, tok);
}

void test_issue73_regressions(Engine& eng) noexcept {
    const EngineScheduler sched(eng);

    // 3a (#73-3): SpanBatchSink::accept_raw with CopyCtorMoveAssignOnly via
    // try_send(const T&) direct handoff to suspended BatchRecvAwaiter (Release-safe!).
    {
        MockTimerBackend mock;
        AsyncChannel<CopyCtorMoveAssignOnly, 4u> ch;
        CopyCtorMoveAssignOnly out[4]{};
        const CopyCtorMoveAssignOnly items[4] = {
            CopyCtorMoveAssignOnly(11),
            CopyCtorMoveAssignOnly(22),
            CopyCtorMoveAssignOnly(33),
            CopyCtorMoveAssignOnly(44),
        };

        auto feeder = [&ch, &mock, &items]() noexcept {
            mock.wait_armed();
            for (int i = 0; i < 4; ++i) {
                // Const lvalue forces try_send(const T&) -> is_copy = true
                CHECK(ch.try_send(items[i]).has_value());
            }
        };
        AsyncWorkerTask wt;
        wt.launch(eng, feeder);
        const BatchResult br = coro::sync_wait(coro_batch_copy_ctor_only(
            std::allocator_arg, g_pool, ch,
            Span<CopyCtorMoveAssignOnly>(out, 4u),
            mock, sched, DurationMs{5000u}));
        wt.wait();
        CHECK(br.is_full());
        CHECK(br.count == 4u);
        CHECK(out[0].val == 11);
        CHECK(out[1].val == 22);
        CHECK(out[2].val == 33);
        CHECK(out[3].val == 44);
        // Source const items untouched
        CHECK(items[0].val == 11 && items[3].val == 44);
    }

    // 3b (#73-4): InlineBatch::take_at compacts slots and updates count_
    {
        CHECK(TrackedMoveOnly::live.load(std::memory_order_acquire) == 0);
        InlineBatch<TrackedMoveOnly, 4u> batch;
        batch.emplace_back(10);
        batch.emplace_back(20);
        batch.emplace_back(30);
        batch.emplace_back(40);
        CHECK(batch.size() == 4u);
        CHECK(batch.full());

        TrackedMoveOnly v1 = batch.take_at(1u);
        CHECK(v1.val == 20);
        CHECK(batch.size() == 3u);
        CHECK(!batch.full());
        CHECK(batch[0].val == 10 && batch[1].val == 30 && batch[2].val == 40);

        TrackedMoveOnly v0 = batch.take_at(0u);
        CHECK(v0.val == 10);
        CHECK(batch.size() == 2u);
        CHECK(batch[0].val == 30 && batch[1].val == 40);

        batch.emplace_back(50);
        CHECK(batch.size() == 3u);
        CHECK(batch[0].val == 30 && batch[1].val == 40 && batch[2].val == 50);

        TrackedMoveOnly v_back = batch.take_at(2u);
        CHECK(v_back.val == 50);
        CHECK(batch.size() == 2u);

        TrackedMoveOnly v_a = batch.take_at(0u);
        TrackedMoveOnly v_b = batch.take_at(0u);
        CHECK(v_a.val == 30 && v_b.val == 40);
        CHECK(batch.empty());
        CHECK(batch.size() == 0u);
    }
    CHECK(TrackedMoveOnly::live.load(std::memory_order_acquire) == 0);

    // 3c (#73-6): Watch same-thread nested borrow()/get() while a writer is waiting
    {
        Watch<int> w(7);
        WatchReceiver<int> rx = w.subscribe_initial();
        std::atomic<bool> reader_holding{false};
        std::atomic<bool> writer_started{false};
        std::atomic<bool> writer_done{false};

        std::thread writer([&]() noexcept {
            while (!reader_holding.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            writer_started.store(true, std::memory_order_release);
            CHECK(w.send(99).has_value());
            writer_done.store(true, std::memory_order_release);
        });

        {
            auto g1 = w.borrow();
            CHECK(*g1 == 7);
            reader_holding.store(true, std::memory_order_release);
            while (!writer_started.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            // Give writer time to enter lock_exclusive() and increment pending_writers_.
            std::this_thread::sleep_for(std::chrono::milliseconds(5));

            // Nested reads on the same thread MUST NOT deadlock!
            auto g2 = w.borrow();
            CHECK(*g2 == 7);
            CHECK(w.get() == 7);
            auto g3 = rx.borrow_and_update();
            CHECK(*g3 == 7);
            CHECK(rx.get_and_update() == 7);
            CHECK(!writer_done.load(std::memory_order_acquire));
        }

        writer.join();
        CHECK(writer_done.load(std::memory_order_acquire));
        CHECK(w.get() == 99);
    }

    // 3d (#73-7): BatchRecvAwaiter::on_timer_cb preserves SLC_ERR_ENGINE_CLOSING
    {
        MockTimerBackend mock;
        AsyncChannel<int, 4u> ch;
        int buf[4]{};
        auto fire_closing = [&mock]() noexcept {
            mock.wait_armed();
            CHECK(mock.fire_last(SLC_ERR_ENGINE_CLOSING));
        };
        AsyncWorkerTask wt;
        wt.launch(eng, fire_closing);
        const BatchResult br = coro::sync_wait(coro_batch_span_mock4(
            std::allocator_arg, g_pool, ch, Span<int>(buf, 4u),
            mock, sched, DurationMs{5000u}));
        wt.wait();
        CHECK(br.is_closed());
        CHECK(!br.timed_out());
        CHECK(br.err == Error::engine_closing);
        CHECK(br.count == 0u);
    }

    // 3e (#73-2): BatchRecvAwaiter cancel-vs-send conservation (500 iters)
    {
        std::atomic<uint64_t> sent_ok{0u};
        std::atomic<uint64_t> recv_ok{0u};
        for (int iter = 0; iter < 500; ++iter) {
            MockTimerBackend mock;
            AsyncChannel<int, 4u> ch;
            CancelSource cs;
            int buf[4]{};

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

            const BatchResult br = coro::sync_wait(coro_batch_span_mock4(
                std::allocator_arg, g_pool, ch, Span<int>(buf, 4u),
                mock, sched, DurationMs{5000u}, cs.token()));
            t1.wait();
            t2.wait();
            recv_ok.fetch_add(br.count, std::memory_order_relaxed);
            while (ch.try_recv().has_value()) {
                recv_ok.fetch_add(1u, std::memory_order_relaxed);
            }
        }
        CHECK(sent_ok.load() == recv_ok.load());
    }

    // 3f (#73-2): WatchChangedAwaiter cancel-vs-send never advances seen_version on cancel
    {
        for (int iter = 0; iter < 500; ++iter) {
            Watch<int> w(0);
            WatchReceiver<int> rx = w.subscribe();
            const uint64_t ver_before = rx.seen_version();
            CancelSource cs;

            auto cancel_fn = [&cs, iter]() noexcept {
                if ((iter & 1) == 0) {
                    std::this_thread::yield();
                }
                (void)cs.request_cancel(Error::cancelled);
            };
            auto pub_fn = [&w, iter]() noexcept {
                CHECK(w.send(iter + 1).has_value());
            };
            AsyncWorkerTask t1;
            AsyncWorkerTask t2;
            t1.launch(eng, cancel_fn);
            t2.launch(eng, pub_fn);

            const Status st = coro::sync_wait(coro_watch_changed_cancel(
                std::allocator_arg, g_pool, rx, sched, cs.token()));
            t1.wait();
            t2.wait();

            if (!st.has_value()) {
                CHECK(st.error() == Error::cancelled);
                // Cancelled op MUST NOT advance rx.seen_version()
                CHECK(rx.seen_version() == ver_before);
                auto hc = rx.has_changed();
                CHECK(hc.has_value() && *hc == true);
            } else {
                CHECK(rx.seen_version() > ver_before);
            }
        }
    }

    CHECK(g_pool.in_use() == 0u);
    std::printf("  [PASS] test_issue73_regressions\n");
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

    test_watch_basics_and_reload(eng);
    test_batch_channel_recv(eng, cq);
    test_issue73_regressions(eng);

    CHECK(cq.shutdown().has_value());
    CHECK(g_pool.in_use() == 0u);
    std::printf("ALL test_v012_coro_watch_batch PASSED\n");
    return 0;
}
