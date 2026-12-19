// M3 offline mock regression & SLUICE_1.5 parity verification suite.
// Covers:
//   - Bug #1 (Critical): BatchWaitPools::alloc_waiter overflow path UAF on pooled BatchCancelState
//   - Bug #2 (High): PendingBatchWaiterImpl::destroy_via_handler_alloc use-after-destroy UB
//                    and nothrow HandlerAlloc constraint
//   - SLUICE_1.5 thread_context_flags() and 4 predicates
//   - SLUICE_1.5 set_budget(), try_resize_lease(), set_limit() (cxx + legacy overloads, deleted rvalues)
//   - SLUICE_1.5 ManualPullBatchSummary and basic_manual_pull_committer<T, Deleter> end-to-end
//     (including shared CQ foreign event passthrough and C++20 co_await use_awaitable)

#include <sluice/asio.hpp>
#include <sluice/cxx.hpp>
#include <sluice/sluice.hpp>

#include <asio/bind_allocator.hpp>
#include <asio/bind_cancellation_slot.hpp>
#include <asio/bind_executor.hpp>
#include <asio/cancellation_signal.hpp>
#include <asio/io_context.hpp>
#if defined(ASIO_HAS_CO_AWAIT)
#  include <asio/as_tuple.hpp>
#  include <asio/co_spawn.hpp>
#  include <asio/redirect_error.hpp>
#  include <asio/use_awaitable.hpp>
#endif

#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <new>
#include <optional>
#include <system_error>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

#define M3_CHECK(cond)                                                               \
    do {                                                                             \
        if (!(cond)) {                                                               \
            std::fprintf(stderr, "test_v08_m3_asio_v15_mock FAILED at %d: %s\n",     \
                         __LINE__, #cond);                                           \
            std::abort();                                                            \
        }                                                                            \
    } while (0)

namespace {

using namespace std::chrono_literals;
namespace sa = sluice::asio;
namespace sc = sluice::cxx;

template <typename BridgeT>
static void shutdown_bridge(BridgeT& br, ::asio::io_context& ioc) {
    std::atomic<bool> done{false};
    std::error_code ec{};
    br.async_shutdown([&](std::error_code e) {
        ec = e;
        done.store(true, std::memory_order_release);
    });
    for (int i = 0; i < 500 && !done.load(std::memory_order_acquire); ++i) {
        ioc.restart();
        ioc.poll();
        if (!done.load(std::memory_order_acquire)) {
            std::this_thread::sleep_for(1ms);
        }
    }
    M3_CHECK(done.load(std::memory_order_acquire));
    M3_CHECK(!ec);
}

// ---------------------------------------------------------------------------
// Custom allocators for Bug #1 and Bug #2 regression tests
// ---------------------------------------------------------------------------

struct AllocStats {
    std::atomic<uint64_t> allocs{0u};
    std::atomic<uint64_t> deallocs{0u};
    std::atomic<uint64_t> ptr_to_calls{0u};
    std::atomic<uint64_t> destroys{0u};
    std::atomic<bool> destroyed_seen{false};
    std::atomic<bool> ptr_to_before_destroy_ok{true};
    std::atomic<bool> dealloc_after_destroy_ok{true};
    std::atomic<std::size_t> max_elem_size{0u};
};

template <typename T>
struct CountingAlloc {
    using value_type = T;
    AllocStats* stats = nullptr;

    CountingAlloc() noexcept = default;
    explicit CountingAlloc(AllocStats* s) noexcept : stats(s) {}
    template <typename U>
    CountingAlloc(const CountingAlloc<U>& o) noexcept : stats(o.stats) {}

    T* allocate(std::size_t n) {
        if (stats != nullptr) {
            stats->allocs.fetch_add(1u, std::memory_order_relaxed);
            std::size_t prev = stats->max_elem_size.load(std::memory_order_relaxed);
            while (sizeof(T) > prev &&
                   !stats->max_elem_size.compare_exchange_weak(
                       prev, sizeof(T), std::memory_order_relaxed)) {}
        }
        return std::allocator<T>{}.allocate(n);
    }

    void deallocate(T* p, std::size_t n) noexcept {
        if (stats != nullptr) {
            stats->deallocs.fetch_add(1u, std::memory_order_relaxed);
        }
        std::allocator<T>{}.deallocate(p, n);
    }

    template <typename U>
    bool operator==(const CountingAlloc<U>& o) const noexcept {
        return stats == o.stats;
    }
    template <typename U>
    bool operator!=(const CountingAlloc<U>& o) const noexcept {
        return !(*this == o);
    }
};

// Tracks whether pointer_to(*impl) is invoked strictly BEFORE destroy(impl).
// Using a thread_local pointer avoids changing pointer size/ABI while asserting ordering.
inline AllocStats*& tls_strict_fancy_stats() noexcept {
    thread_local AllocStats* s = nullptr;
    return s;
}

template <typename T>
struct StrictFancyPtr {
    T* raw = nullptr;
    uint64_t origin_tag = 0u;

    using element_type = T;
    using difference_type = std::ptrdiff_t;
    using value_type = T;
    using pointer = StrictFancyPtr;
    using reference = T&;
    using iterator_category = std::random_access_iterator_tag;

    StrictFancyPtr() noexcept = default;
    explicit StrictFancyPtr(T* p, uint64_t tag = 0xCAFEBABEu) noexcept
        : raw(p), origin_tag(tag) {}
    T& operator*() const noexcept { return *raw; }
    T* operator->() const noexcept { return raw; }
    explicit operator bool() const noexcept { return raw != nullptr; }

    static StrictFancyPtr pointer_to(T& r) noexcept {
        if (AllocStats* s = tls_strict_fancy_stats(); s != nullptr) {
            s->ptr_to_calls.fetch_add(1u, std::memory_order_relaxed);
            if (s->destroyed_seen.load(std::memory_order_acquire)) {
                s->ptr_to_before_destroy_ok.store(false, std::memory_order_release);
            }
        }
        return StrictFancyPtr(&r, 0x51A1C0DEu);
    }
};

template <typename T>
struct StrictFancyAlloc {
    using value_type = T;
    using pointer = StrictFancyPtr<T>;
    AllocStats* stats = nullptr;

    StrictFancyAlloc() noexcept = default;
    explicit StrictFancyAlloc(AllocStats* s) noexcept : stats(s) {}
    template <typename U>
    StrictFancyAlloc(const StrictFancyAlloc<U>& o) noexcept : stats(o.stats) {}

    pointer allocate(std::size_t n) {
        if (stats != nullptr) {
            stats->allocs.fetch_add(1u, std::memory_order_relaxed);
            stats->destroyed_seen.store(false, std::memory_order_release);
            tls_strict_fancy_stats() = stats;
        }
        return pointer(std::allocator<T>{}.allocate(n), 0xA110C0DEu);
    }

    template <typename U>
    void destroy(U* p) noexcept {
        if (stats != nullptr) {
            tls_strict_fancy_stats() = stats;
            stats->destroys.fetch_add(1u, std::memory_order_relaxed);
        }
        p->~U();
        if (stats != nullptr) {
            stats->destroyed_seen.store(true, std::memory_order_release);
        }
    }

    void deallocate(pointer p, std::size_t n) noexcept {
        if (stats != nullptr) {
            if (!stats->destroyed_seen.load(std::memory_order_acquire) ||
                p.origin_tag != 0x51A1C0DEu) {
                stats->dealloc_after_destroy_ok.store(false, std::memory_order_release);
            }
            stats->deallocs.fetch_add(1u, std::memory_order_relaxed);
        }
        std::allocator<T>{}.deallocate(p.raw, n);
    }

    template <typename U>
    bool operator==(const StrictFancyAlloc<U>& o) const noexcept {
        return stats == o.stats;
    }
    template <typename U>
    bool operator!=(const StrictFancyAlloc<U>& o) const noexcept {
        return !(*this == o);
    }
};

template <typename T>
struct ThrowingDestroyAlloc {
    using value_type = T;
    AllocStats* stats = nullptr;

    ThrowingDestroyAlloc() noexcept = default;
    explicit ThrowingDestroyAlloc(AllocStats* s) noexcept : stats(s) {}
    template <typename U>
    ThrowingDestroyAlloc(const ThrowingDestroyAlloc<U>& o) noexcept : stats(o.stats) {}

    T* allocate(std::size_t n) {
        if (stats != nullptr) {
            stats->allocs.fetch_add(1u, std::memory_order_relaxed);
            std::size_t prev = stats->max_elem_size.load(std::memory_order_relaxed);
            while (sizeof(T) > prev &&
                   !stats->max_elem_size.compare_exchange_weak(
                       prev, sizeof(T), std::memory_order_relaxed)) {}
        }
        return std::allocator<T>{}.allocate(n);
    }

    template <typename U>
    void destroy(U* p) noexcept(false) {
        if (stats != nullptr) {
            stats->destroys.fetch_add(1u, std::memory_order_relaxed);
        }
        p->~U();
    }

    void deallocate(T* p, std::size_t n) noexcept {
        if (stats != nullptr) {
            stats->deallocs.fetch_add(1u, std::memory_order_relaxed);
        }
        std::allocator<T>{}.deallocate(p, n);
    }

    template <typename U>
    bool operator==(const ThrowingDestroyAlloc<U>& o) const noexcept {
        return stats == o.stats;
    }
    template <typename U>
    bool operator!=(const ThrowingDestroyAlloc<U>& o) const noexcept {
        return !(*this == o);
    }
};

struct LargePayload {
    std::array<unsigned char, 1280u> pad{};
    std::atomic<bool>* done = nullptr;
    std::error_code* out_ec = nullptr;

    void operator()(std::error_code ec, sc::CqDrainResult) const noexcept {
        if (out_ec != nullptr) {
            *out_ec = ec;
        }
        if (done != nullptr) {
            done->store(true, std::memory_order_release);
        }
    }
};

struct SmallPayload {
    std::atomic<bool>* done = nullptr;
    std::error_code* out_ec = nullptr;

    void operator()(std::error_code ec, sc::CqDrainResult) const noexcept {
        if (out_ec != nullptr) {
            *out_ec = ec;
        }
        if (done != nullptr) {
            done->store(true, std::memory_order_release);
        }
    }
};

static void test_bug1_overflow_cancel_uaf(bool execute_err_closure) {
    AllocStats astats{};
    std::atomic<bool> done{false};
    std::error_code got_ec{};

    {
        ::asio::io_context ioc_bridge;
        ::asio::io_context ioc_cb;

        sa::CqBridgeConfig cfg{};
        cfg.mode = sa::CqBridgeMode::batch_wait;
        auto br_exp = sa::make_cq_bridge(ioc_bridge, cfg);
        M3_CHECK(br_exp.has_value());
        auto bridge = std::move(*br_exp);

        std::array<sc::CqEvent, 4u> buf{};
        CountingAlloc<char> calloc(&astats);
        ::asio::cancellation_signal sig;

        // Large handler (> 1024B) forces HandlerAlloc overflow in alloc_waiter()
        // while connected cancellation slot hits pooled cancel_slots[0] (from_pool == true).
        LargePayload hp{};
        hp.pad[0] = 0x5Au;
        hp.done = &done;
        hp.out_ec = &got_ec;

        bridge.async_wait_batch(
            sc::Span<sc::CqEvent>(buf.data(), buf.size()),
            ::asio::bind_executor(
                ioc_cb.get_executor(),
                ::asio::bind_cancellation_slot(
                    sig.slot(),
                    ::asio::bind_allocator(calloc, hp))));

        // Register waiter on bridge strand.
        ioc_bridge.poll();

        // Cancel waiter -> queues ErrClosure onto paused ioc_cb (does NOT run yet).
        sig.emit(::asio::cancellation_type::terminal);
        ioc_bridge.poll();

        // Detach cancellation slot proxy so BatchCancelProxy no longer pins BridgeState.
        sig.slot().clear();

        // Close and destroy bridge completely BEFORE ErrClosure executes/destructs.
        shutdown_bridge(bridge, ioc_bridge);
        ioc_bridge.poll();
        {
            auto drop = std::move(bridge);
            (void)drop;
        }
        ioc_bridge.poll();

        if (execute_err_closure) {
            // ErrClosure::operator() calls clear_owned_slot() and ~BatchCancelRef()
            // against pooled BatchCancelState inside BatchWaitPools.
            ioc_cb.poll();
            M3_CHECK(done.load(std::memory_order_acquire));
            M3_CHECK(got_ec.value() == static_cast<int>(SLC_ERR_CANCELLED));
        } else {
            // Leave scope without running ioc_cb: ~io_context() destroys queued ErrClosure/WaiterPtr.
            ioc_cb.stop();
        }
    }

    M3_CHECK(astats.allocs.load(std::memory_order_acquire) >= 1u);
    M3_CHECK(astats.deallocs.load(std::memory_order_acquire) ==
             astats.allocs.load(std::memory_order_acquire));
}

static void test_bug1_pool_exhaustion_third_waiter_overflow() {
    ::asio::io_context ioc_bridge;
    ::asio::io_context ioc_cb;

    sa::CqBridgeConfig cfg{};
    cfg.mode = sa::CqBridgeMode::batch_wait;
    auto br_exp = sa::make_cq_bridge(ioc_bridge, cfg);
    M3_CHECK(br_exp.has_value());
    auto bridge = std::move(*br_exp);

    std::array<sc::CqEvent, 4u> buf{};
    AllocStats s1{}, s2{}, s3{};
    std::atomic<bool> d1{false}, d2{false}, d3{false};
    std::error_code e1{}, e2{}, e3{};

    // Hold waiter_pool slot 0 in paused ioc_cb via ErrClosure (cancel triggered).
    ::asio::cancellation_signal sig1;
    bridge.async_wait_batch(
        sc::Span<sc::CqEvent>(buf.data(), buf.size()),
        ::asio::bind_executor(
            ioc_cb.get_executor(),
            ::asio::bind_cancellation_slot(
                sig1.slot(),
                ::asio::bind_allocator(CountingAlloc<char>(&s1), SmallPayload{&d1, &e1}))));
    ioc_bridge.poll();
    sig1.emit(::asio::cancellation_type::terminal);
    ioc_bridge.poll();
    sig1.slot().clear();

    // Hold waiter_pool slot 1 in paused ioc_cb via ErrClosure.
    ::asio::cancellation_signal sig2;
    bridge.async_wait_batch(
        sc::Span<sc::CqEvent>(buf.data(), buf.size()),
        ::asio::bind_executor(
            ioc_cb.get_executor(),
            ::asio::bind_cancellation_slot(
                sig2.slot(),
                ::asio::bind_allocator(CountingAlloc<char>(&s2), SmallPayload{&d2, &e2}))));
    ioc_bridge.poll();
    sig2.emit(::asio::cancellation_type::terminal);
    ioc_bridge.poll();
    sig2.slot().clear();

    // Submit 3rd SMALL waiter while slots 0..1 are both occupied -> overflows to HandlerAlloc
    // while acquiring pooled cancel_slots[0].
    ::asio::cancellation_signal sig3;
    bridge.async_wait_batch(
        sc::Span<sc::CqEvent>(buf.data(), buf.size()),
        ::asio::bind_executor(
            ioc_cb.get_executor(),
            ::asio::bind_cancellation_slot(
                sig3.slot(),
                ::asio::bind_allocator(CountingAlloc<char>(&s3), SmallPayload{&d3, &e3}))));
    ioc_bridge.poll();
    sig3.emit(::asio::cancellation_type::terminal);
    ioc_bridge.poll();
    sig3.slot().clear();

    // Destroy bridge before ANY of the 3 ErrClosures execute.
    shutdown_bridge(bridge, ioc_bridge);
    ioc_bridge.poll();
    {
        auto drop = std::move(bridge);
        (void)drop;
    }
    ioc_bridge.poll();

    ioc_cb.poll();
    M3_CHECK(d1.load(std::memory_order_acquire));
    M3_CHECK(d2.load(std::memory_order_acquire));
    M3_CHECK(d3.load(std::memory_order_acquire));
    M3_CHECK(s3.allocs.load(std::memory_order_acquire) >= 1u);
    M3_CHECK(s3.deallocs.load(std::memory_order_acquire) ==
             s3.allocs.load(std::memory_order_acquire));
}

static void test_bug2_fancy_pointer_order_and_throwing_alloc() {
    // 2a: Fancy pointer allocator on overflow path must invoke pointer_to(*impl)
    //     strictly BEFORE Traits::destroy(rebound, impl).
    {
        ::asio::io_context ioc;
        sa::CqBridgeConfig cfg{};
        cfg.mode = sa::CqBridgeMode::batch_wait;
        auto br_exp = sa::make_cq_bridge(ioc, cfg);
        M3_CHECK(br_exp.has_value());
        auto bridge = std::move(*br_exp);

        std::array<sc::CqEvent, 4u> buf{};
        AllocStats fstats{};
        StrictFancyAlloc<char> falloc(&fstats);
        std::atomic<bool> done{false};
        std::error_code got_ec{};
        ::asio::cancellation_signal sig;

        LargePayload hp{};
        hp.pad[0] = 0x33u;
        hp.done = &done;
        hp.out_ec = &got_ec;

        bridge.async_wait_batch(
            sc::Span<sc::CqEvent>(buf.data(), buf.size()),
            ::asio::bind_cancellation_slot(
                sig.slot(),
                ::asio::bind_allocator(falloc, hp)));
        ioc.poll();
        sig.emit(::asio::cancellation_type::terminal);
        for (int i = 0; i < 500 && !done.load(std::memory_order_acquire); ++i) {
            ioc.poll();
            std::this_thread::sleep_for(1ms);
        }

        M3_CHECK(done.load(std::memory_order_acquire));
        M3_CHECK(got_ec.value() == static_cast<int>(SLC_ERR_CANCELLED));
        M3_CHECK(fstats.allocs.load(std::memory_order_acquire) == 1u);
        M3_CHECK(fstats.ptr_to_calls.load(std::memory_order_acquire) == 1u);
        M3_CHECK(fstats.destroys.load(std::memory_order_acquire) == 1u);
        M3_CHECK(fstats.deallocs.load(std::memory_order_acquire) == 1u);
        M3_CHECK(fstats.ptr_to_before_destroy_ok.load(std::memory_order_acquire));
        M3_CHECK(fstats.dealloc_after_destroy_ok.load(std::memory_order_acquire));

        shutdown_bridge(bridge, ioc);
        tls_strict_fancy_stats() = nullptr;
    }

    // 2b: Throwing destroy HandlerAlloc must fall back to global new/delete safely
    //     without invoking ThrowingDestroyAlloc::destroy/deallocate.
    {
        ::asio::io_context ioc;
        sa::CqBridgeConfig cfg{};
        cfg.mode = sa::CqBridgeMode::batch_wait;
        auto br_exp = sa::make_cq_bridge(ioc, cfg);
        M3_CHECK(br_exp.has_value());
        auto bridge = std::move(*br_exp);

        std::array<sc::CqEvent, 4u> buf{};
        AllocStats tstats{};
        ThrowingDestroyAlloc<char> talloc(&tstats);
        std::atomic<bool> done{false};
        std::error_code got_ec{};
        ::asio::cancellation_signal sig;

        LargePayload hp{};
        hp.pad[0] = 0x77u;
        hp.done = &done;
        hp.out_ec = &got_ec;

        bridge.async_wait_batch(
            sc::Span<sc::CqEvent>(buf.data(), buf.size()),
            ::asio::bind_cancellation_slot(
                sig.slot(),
                ::asio::bind_allocator(talloc, hp)));
        ioc.poll();
        sig.emit(::asio::cancellation_type::terminal);
        for (int i = 0; i < 500 && !done.load(std::memory_order_acquire); ++i) {
            ioc.poll();
            std::this_thread::sleep_for(1ms);
        }

        M3_CHECK(done.load(std::memory_order_acquire));
        M3_CHECK(got_ec.value() == static_cast<int>(SLC_ERR_CANCELLED));
        M3_CHECK(tstats.max_elem_size.load(std::memory_order_acquire) < 1024u);
        M3_CHECK(tstats.deallocs.load(std::memory_order_acquire) ==
                 tstats.allocs.load(std::memory_order_acquire));

        shutdown_bridge(bridge, ioc);
    }
}

// ---------------------------------------------------------------------------
// SLUICE_1.5 Parity APIs
// ---------------------------------------------------------------------------

// Deleted rvalue compile-time checks
template <typename T, typename = void>
struct can_set_budget : std::false_type {};
template <typename T>
struct can_set_budget<T, std::void_t<decltype(sa::set_budget(std::declval<T>(), int64_t{1}))>>
    : std::true_type {};

template <typename T, typename = void>
struct can_set_limit : std::false_type {};
template <typename T>
struct can_set_limit<T, std::void_t<decltype(sa::set_limit(std::declval<T>(), uint32_t{1}))>>
    : std::true_type {};

static_assert(!can_set_budget<const sc::ByteGate&&>::value, "rvalue cxx::ByteGate must be deleted");
static_assert(!can_set_budget<sluice::ByteGate&&>::value, "rvalue sluice::ByteGate must be deleted");
static_assert(!can_set_limit<const sc::ResourceLane&&>::value, "rvalue cxx::ResourceLane must be deleted");
static_assert(!can_set_limit<const sc::TokenResourceLane&&>::value, "rvalue cxx::TokenResourceLane must be deleted");
static_assert(!can_set_limit<const sc::TypedTokenResourceLane<int>&&>::value, "rvalue TypedTokenResourceLane must be deleted");
static_assert(!can_set_limit<sluice::ResourceLane&&>::value, "rvalue sluice::ResourceLane must be deleted");

static_assert(!std::is_copy_constructible_v<sa::basic_manual_pull_committer<int>>);
static_assert(!std::is_copy_assignable_v<sa::basic_manual_pull_committer<int>>);
static_assert(!std::is_move_constructible_v<sa::basic_manual_pull_committer<int>>);
static_assert(!std::is_move_assignable_v<sa::basic_manual_pull_committer<int>>);

struct Artifact {
    uint64_t seq = 0u;
    int value = 0;
};

struct ArtifactDeleteCounter {
    static inline std::atomic<uint64_t> deleted_count{0u};
};

struct CountingArtifactDeleter {
    void operator()(Artifact* p) const noexcept {
        ArtifactDeleteCounter::deleted_count.fetch_add(1u, std::memory_order_relaxed);
        delete p;
    }
};

using ArtifactCommitter = sa::basic_manual_pull_committer<Artifact, CountingArtifactDeleter>;
using ArtifactHandoff = ArtifactCommitter::handoff_type;

static sc::Status nttp_sink_take_all(uint64_t ord, ArtifactHandoff& item) noexcept {
    if (!sa::in_committer_callback_context() || !sa::in_callback_context()) {
        return sc::Error::internal;
    }
    auto ptr = item.take();
    if (!ptr || ptr->seq != ord) {
        return sc::Error::internal;
    }
    return sc::Status::ok();
}

struct SinkCtx {
    std::vector<uint64_t> seen{};
    bool saw_cb_ctx = false;
    bool take_even_only = false;
};

static sc::Status nttp_ctx_sink(uint64_t ord, ArtifactHandoff& item, SinkCtx* ctx) noexcept {
    ctx->saw_cb_ctx = sa::in_committer_callback_context() && sa::in_callback_context();
    ctx->seen.push_back(ord);
    if (!ctx->take_even_only || (ord % 2u) == 0u) {
        auto ptr = item.take();
        if (!ptr || ptr->seq != ord) {
            return sc::Error::internal;
        }
    }
    return sc::Status::ok();
}

struct FunctorSink {
    std::vector<uint64_t> seen{};
    bool saw_cb_ctx = false;

    sc::Status operator()(uint64_t ord, ArtifactHandoff& item) noexcept {
        saw_cb_ctx = sa::in_committer_callback_context() && sa::in_callback_context();
        seen.push_back(ord);
        auto ptr = item.take();
        if (!ptr || ptr->seq != ord) {
            return sc::Error::internal;
        }
        return sc::Status::ok();
    }
};

static void test_thread_context_flags_and_predicates() {
    // External thread
    M3_CHECK(sa::thread_context_flags() == sc::ThreadContextFlags::none);
    M3_CHECK(!sa::in_worker_context());
    M3_CHECK(!sa::in_callback_context());
    M3_CHECK(!sa::in_wake_fn_context());
    M3_CHECK(!sa::in_committer_callback_context());

    // Inside basic_executor worker thread
    sc::EngineConfig ecfg{};
    ecfg.compute_threads = 2u;
    auto eng_exp = sc::Engine::create(ecfg);
    M3_CHECK(eng_exp.has_value());
    auto eng = std::move(*eng_exp);

    sa::basic_executor<> ex(eng, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST);
    std::atomic<bool> worker_ran{false};
    std::atomic<bool> worker_flag_ok{false};
    ::asio::post(ex, [&]() {
        worker_flag_ok.store(
            sa::in_worker_context() &&
                !sa::in_wake_fn_context() &&
                !sa::in_committer_callback_context(),
            std::memory_order_release);
        worker_ran.store(true, std::memory_order_release);
    });
    for (int i = 0; i < 200 && !worker_ran.load(std::memory_order_acquire); ++i) {
        std::this_thread::sleep_for(1ms);
    }
    M3_CHECK(worker_ran.load(std::memory_order_acquire));
    M3_CHECK(worker_flag_ok.load(std::memory_order_acquire));

    // Inside custom CQ wake_fn
    std::atomic<bool> wake_ran{false};
    std::atomic<bool> wake_flag_ok{false};
    auto wake_cb = [](void* ctx) noexcept {
        auto* pair = static_cast<std::pair<std::atomic<bool>*, std::atomic<bool>*>*>(ctx);
        pair->second->store(
            sa::in_wake_fn_context() && sa::in_callback_context(),
            std::memory_order_release);
        pair->first->store(true, std::memory_order_release);
    };
    std::pair<std::atomic<bool>*, std::atomic<bool>*> wake_ctx{&wake_ran, &wake_flag_ok};
    slc_cq_options_t cq_opts{};
    M3_CHECK(slc_cq_options_init(&cq_opts, sizeof(cq_opts)) == SLC_OK);
    cq_opts.wake_fn = wake_cb;
    cq_opts.wake_ctx = &wake_ctx;
    slc_cq_t raw_cq = nullptr;
    M3_CHECK(slc_cq_create(&cq_opts, &raw_cq) == SLC_OK);
    slc_cq_node_t node{};
    M3_CHECK(slc_cq_node_init(&node, sizeof(node)) == SLC_OK);
    M3_CHECK(slc_cq_post(raw_cq, &node, nullptr, 1u, SLC_OK) == SLC_OK);
    M3_CHECK(wake_ran.load(std::memory_order_acquire));
    M3_CHECK(wake_flag_ok.load(std::memory_order_acquire));
    slc_cq_event_t ev{};
    uint32_t fl = 0u;
    M3_CHECK(slc_cq_drain(raw_cq, &ev, 1u, &fl) == 1u);
    M3_CHECK(slc_cq_destroy(raw_cq) == SLC_OK);

    M3_CHECK(eng.close());
}

static void test_set_budget_and_try_resize_lease() {
    sc::EngineConfig ecfg{};
    ecfg.compute_threads = 2u;
    auto eng_exp = sc::Engine::create(ecfg);
    M3_CHECK(eng_exp.has_value());
    auto eng = std::move(*eng_exp);

    // cxx::ByteGate + cxx::GateRef + cxx::Lease
    auto gate_exp = sc::ByteGate::create(eng, 100, 20);
    M3_CHECK(gate_exp.has_value());
    auto gate = std::move(*gate_exp);

    auto lease_exp = gate.try_acquire(sc::LaneClass::slow, 40);
    M3_CHECK(lease_exp.has_value());
    sc::Lease lease = std::move(*lease_exp);

    // Shrink & grow within budget (SLC_LANE_KEEP)
    M3_CHECK(!sa::try_resize_lease(lease, 30));
    M3_CHECK(!sa::try_resize_lease(lease, 70));

    // Grow beyond budget fails and preserves original 70B lease
    auto fail_ec = sa::try_resize_lease(lease, 200);
    M3_CHECK(fail_ec);

    // Explicit class migration SLOW -> FAST
    M3_CHECK(!sa::try_resize_lease(lease, sc::LaneClass::fast, 50));

    // Empty lease fails with invalid_arg
    sc::Lease empty_lease{};
    M3_CHECK(sa::try_resize_lease(empty_lease, 10).value() ==
             static_cast<int>(SLC_ERR_INVALID_ARG));

    // set_budget via GateRef and ByteGate&
    M3_CHECK(!sa::set_budget(gate.ref(), 240, 40));
    M3_CHECK(!sa::try_resize_lease(lease, 180));
    M3_CHECK(!sa::set_budget(gate, 200, 20));
    M3_CHECK(lease.reset());

    // Legacy sluice::ByteGate & sluice::LeaseGuard
    sluice::ByteGate null_legacy_gate{};
    M3_CHECK(sa::set_budget(null_legacy_gate, 100, 0).value() ==
             static_cast<int>(SLC_ERR_INVALID_ARG));
    sluice::LeaseGuard empty_legacy_lease{};
    M3_CHECK(sa::try_resize_lease(empty_legacy_lease, 10).value() ==
             static_cast<int>(SLC_ERR_INVALID_ARG));

    slc_gate_t raw_g = nullptr;
    M3_CHECK(slc_gate_create(eng.native_handle(), 100, 10, false, &raw_g) == SLC_OK);
    sluice::ByteGate legacy_gate(raw_g);

    slc_lease_token_t tok = 0u;
    M3_CHECK(slc_gate_try_acquire(raw_g, nullptr, 0u, SLC_LANE_SLOW, 30, &tok) == SLC_OK);
    sluice::LeaseGuard legacy_lease(raw_g, tok);

    M3_CHECK(!sa::try_resize_lease(legacy_lease, 60));
    M3_CHECK(!sa::try_resize_lease(legacy_lease, SLC_LANE_FAST, 40));
    M3_CHECK(!sa::set_budget(legacy_gate, 300, 50));
    M3_CHECK(!sa::try_resize_lease(legacy_lease, 220));

    // Dynamic expand wakes waiting async acquire
    ::asio::io_context ioc;
    sa::CqBridgeConfig bcfg{};
    bcfg.mode = sa::CqBridgeMode::op_dispatch;
    auto br_exp = sa::make_cq_bridge(ioc, bcfg);
    M3_CHECK(br_exp.has_value());
    auto bridge = std::move(*br_exp);

    sa::AcquireExOptions aopts{};

    // Hold 120B so a 100B slow request queues (120 + 100 > 200 total budget),
    // then verify set_budget() expand wakes it.
    auto hold_exp = gate.try_acquire(sc::LaneClass::slow, 120);
    M3_CHECK(hold_exp.has_value());
    sc::Lease hold_lease = std::move(*hold_exp);

    std::atomic<bool> wake_acq_done{false};
    std::error_code wake_acq_ec{};
    sc::Lease woken_lease{};
    sa::async_acquire_ex(
        gate, bridge, sc::LaneClass::slow, 100, aopts,
        [&](std::error_code ec, sc::Lease l) {
            wake_acq_ec = ec;
            woken_lease = std::move(l);
            wake_acq_done.store(true, std::memory_order_release);
        });
    std::this_thread::sleep_for(10ms);
    ioc.poll();
    M3_CHECK(!wake_acq_done.load(std::memory_order_acquire));
    M3_CHECK(!sa::set_budget(gate, 400, 20));
    for (int i = 0; i < 200 && !wake_acq_done.load(std::memory_order_acquire); ++i) {
        ioc.poll();
        std::this_thread::sleep_for(1ms);
    }
    M3_CHECK(wake_acq_done.load(std::memory_order_acquire));
    M3_CHECK(!wake_acq_ec);
    M3_CHECK(woken_lease.valid());
    M3_CHECK(woken_lease.reset());
    M3_CHECK(hold_lease.reset());
    shutdown_bridge(bridge, ioc);
    ioc.run();

    legacy_lease.reset();
    M3_CHECK(legacy_gate.close() == SLC_OK);
    M3_CHECK(gate.close());
    M3_CHECK(eng.close());
}

static void test_set_limit_all_overloads() {
    sc::EngineConfig ecfg{};
    ecfg.compute_threads = 2u;
    auto eng_exp = sc::Engine::create(ecfg);
    M3_CHECK(eng_exp.has_value());
    auto eng = std::move(*eng_exp);

    // cxx::ResourceLane + LaneRef
    auto lane_exp = sc::ResourceLane::create(eng, 4u, 1u, nullptr);
    M3_CHECK(lane_exp.has_value());
    auto lane = std::move(*lane_exp);
    M3_CHECK(!sa::set_limit(lane.ref(), 2u, 0u));
    M3_CHECK(!sa::set_limit(lane, 4u, 1u));

    // cxx::TokenResourceLane + TokenLaneRef (test raise wakes waiter)
    sc::LaneConfig tlcfg{};
    tlcfg.capacity_k = 3u;
    tlcfg.fast_reserve_k = 0u;
    auto tlane_exp = sc::TokenResourceLane::create_ex(eng, tlcfg);
    M3_CHECK(tlane_exp.has_value());
    auto tlane = std::move(*tlane_exp);
    M3_CHECK(!sa::set_limit(tlane.ref(), 1u, 0u));
    auto p1 = sa::try_acquire_permit(tlane, sc::LaneClass::slow);
    M3_CHECK(p1.has_value());
    auto p2_fail = sa::try_acquire_permit(tlane, sc::LaneClass::slow);
    M3_CHECK(!p2_fail.has_value());
    M3_CHECK(!sa::set_limit(tlane, 2u, 0u));
    auto p2_ok = sa::try_acquire_permit(tlane, sc::LaneClass::slow);
    M3_CHECK(p2_ok.has_value());
    M3_CHECK(p2_ok->reset());
    M3_CHECK(p1->reset());

    // cxx::TypedTokenResourceLane<Permit> + TypedTokenLaneRef<Permit>
    struct DummyPermit {
        int id = 0;
    };
    sc::LaneConfig ttlcfg{};
    ttlcfg.capacity_k = 2u;
    ttlcfg.fast_reserve_k = 0u;
    auto ttlane_exp = sc::TypedTokenResourceLane<DummyPermit>::create_ex(
        eng, ttlcfg, sc::LaneOps::for_permit<DummyPermit>());
    M3_CHECK(ttlane_exp.has_value());
    auto ttlane = std::move(*ttlane_exp);
    M3_CHECK(!sa::set_limit(ttlane.ref(), 1u, 0u));
    M3_CHECK(!sa::set_limit(ttlane, 2u, 0u));

    // Legacy sluice::ResourceLane
    sluice::ResourceLane null_legacy_lane{};
    M3_CHECK(sa::set_limit(null_legacy_lane, 1u, 0u).value() ==
             static_cast<int>(SLC_ERR_INVALID_ARG));
    slc_lane_t raw_l = nullptr;
    M3_CHECK(slc_lane_create(eng.native_handle(), 3u, 0u, nullptr, &raw_l) == SLC_OK);
    sluice::ResourceLane legacy_lane(raw_l);
    M3_CHECK(!sa::set_limit(legacy_lane, 2u, 1u));

    M3_CHECK(legacy_lane.close() == SLC_OK);
    M3_CHECK(ttlane.close());
    M3_CHECK(tlane.close());
    M3_CHECK(lane.close());
    M3_CHECK(eng.close());
}

static void test_manual_pull_committer_end_to_end() {
    sc::EngineConfig ecfg{};
    ecfg.compute_threads = 2u;
    auto eng_exp = sc::Engine::create(ecfg);
    M3_CHECK(eng_exp.has_value());
    auto eng = std::move(*eng_exp);

    ::asio::io_context ioc;

    // 1. Reject op_dispatch bridge
    {
        sa::CqBridgeConfig bad_cfg{};
        bad_cfg.mode = sa::CqBridgeMode::op_dispatch;
        auto bad_br_exp = sa::make_cq_bridge(ioc, bad_cfg);
        M3_CHECK(bad_br_exp.has_value());
        auto bad_br = std::move(*bad_br_exp);
        ArtifactCommitter comm;
        sc::ManualPullConfig mcfg{};
        mcfg.max_reorder_window = 4u;
        M3_CHECK(comm.start<nttp_sink_take_all>(eng, bad_br, mcfg).value() ==
                 static_cast<int>(SLC_ERR_INVALID_ARG));
        shutdown_bridge(bad_br, ioc);
    }

    // 2. Reject stopped/closed batch_wait bridge
    {
        sa::CqBridgeConfig cfg{};
        cfg.mode = sa::CqBridgeMode::batch_wait;
        auto br_exp = sa::make_cq_bridge(ioc, cfg);
        M3_CHECK(br_exp.has_value());
        auto br = std::move(*br_exp);
        shutdown_bridge(br, ioc);
        ArtifactCommitter comm;
        sc::ManualPullConfig mcfg{};
        mcfg.max_reorder_window = 4u;
        M3_CHECK(comm.start<nttp_sink_take_all>(eng, br, mcfg).value() ==
                 static_cast<int>(SLC_ERR_INVALID_ARG));
    }

    // 3. Full streaming lifecycle with NTTP + Ctx*, out-of-order submit, mixed take/default-delete,
    //    shared CQ foreign event passthrough, cancellation slot, finish, begin_retire, reset_if_retired.
    {
        ArtifactDeleteCounter::deleted_count.store(0u, std::memory_order_relaxed);
        sa::CqBridgeConfig cfg{};
        cfg.mode = sa::CqBridgeMode::batch_wait;
        auto br_exp = sa::make_cq_bridge(ioc, cfg);
        M3_CHECK(br_exp.has_value());
        auto br = std::move(*br_exp);

        ArtifactCommitter comm;
        sc::ManualPullConfig mcfg{};
        mcfg.total_items = 0u; // unbounded until finish()
        mcfg.max_reorder_window = 4u;
        SinkCtx ctx{};
        ctx.take_even_only = true;
        M3_CHECK(!comm.start<nttp_ctx_sink>(eng, br, mcfg, &ctx));
        M3_CHECK(comm.state() == sc::ManualPullSessionState::active);

        // Submit out of order: 1, 2, 0 (both lvalue ref and rvalue unique_ptr overloads)
        auto a1 = ArtifactCommitter::pointer_type(new Artifact{1u, 11}, CountingArtifactDeleter{});
        auto a2 = ArtifactCommitter::pointer_type(new Artifact{2u, 22}, CountingArtifactDeleter{});
        auto a0 = ArtifactCommitter::pointer_type(new Artifact{0u, 0}, CountingArtifactDeleter{});
        M3_CHECK(!comm.try_submit(1u, a1));
        M3_CHECK(!a1);
        M3_CHECK(!comm.try_submit(2u, std::move(a2)));
        M3_CHECK(!comm.try_submit(0u, std::move(a0)));

        // Post a foreign user_node event onto the shared CQ
        slc_cq_node_t foreign_node{};
        M3_CHECK(slc_cq_node_init(&foreign_node, sizeof(foreign_node)) == SLC_OK);
        M3_CHECK(slc_cq_post(br.cq_ref().native_handle(), &foreign_node, nullptr, 0xBEEFu, SLC_OK) == SLC_OK);

        std::array<sc::CqEvent, 8u> scratch{};
        sa::ManualPullBatchSummary sum{};
        std::error_code wait_ec{};
        bool wait_done = false;
        ::asio::cancellation_signal sig;
        comm.async_wait_step(
            br,
            sc::Span<sc::CqEvent>(scratch.data(), scratch.size()),
            ::asio::bind_cancellation_slot(
                sig.slot(),
                [&](std::error_code ec, sa::ManualPullBatchSummary s) {
                    wait_ec = ec;
                    sum = s;
                    wait_done = true;
                }));
        ioc.restart();
        for (int i = 0; i < 500 && !wait_done; ++i) {
            ioc.poll();
            std::this_thread::sleep_for(1ms);
        }
        M3_CHECK(wait_done);
        M3_CHECK(!wait_ec);
        M3_CHECK(sum.foreign_events == 1u);

        // Wait until ready arrives if foreign event came first in its own batch
        if (!sum.ready_seen) {
            wait_done = false;
            comm.async_wait_step(
                br,
                sc::Span<sc::CqEvent>(scratch.data(), scratch.size()),
                [&](std::error_code ec, sa::ManualPullBatchSummary s) {
                    wait_ec = ec;
                    sum = s;
                    wait_done = true;
                });
            ioc.restart();
            for (int i = 0; i < 500 && !wait_done; ++i) {
                ioc.poll();
                std::this_thread::sleep_for(1ms);
            }
            M3_CHECK(wait_done && !wait_ec && sum.ready_seen);
        }

        // Drain all 3 ready artifacts (0 and 2 taken, 1 destroyed by CountingArtifactDeleter)
        auto dres = comm.drain_ready(8u);
        M3_CHECK(dres.status.has_value());
        M3_CHECK(dres.drained == 3u);
        M3_CHECK(ctx.saw_cb_ctx);
        M3_CHECK(ctx.seen.size() == 3u && ctx.seen[0] == 0u && ctx.seen[1] == 1u && ctx.seen[2] == 2u);
        M3_CHECK(ArtifactDeleteCounter::deleted_count.load(std::memory_order_relaxed) == 3u);

        auto st_exp = comm.stats();
        M3_CHECK(st_exp.has_value());
        M3_CHECK(st_exp->next_commit_ord_64 == 3u);

        // Finish and retire via async_wait_step loop
        M3_CHECK(!comm.finish(3u));
        M3_CHECK(!comm.begin_retire());
        for (int iter = 0; iter < 8 && !comm.is_retired(); ++iter) {
            wait_done = false;
            comm.async_wait_step(
                br,
                sc::Span<sc::CqEvent>(scratch.data(), scratch.size()),
                [&](std::error_code ec, sa::ManualPullBatchSummary s) {
                    wait_ec = ec;
                    sum = s;
                    wait_done = true;
                });
            ioc.restart();
            for (int i = 0; i < 500 && !wait_done; ++i) {
                ioc.poll();
                std::this_thread::sleep_for(1ms);
            }
            M3_CHECK(wait_done && !wait_ec);
        }
        M3_CHECK(comm.is_retired());
        M3_CHECK(comm.is_done());
        M3_CHECK(!comm.done_error());
        M3_CHECK(!comm.reset_if_retired());
        shutdown_bridge(br, ioc);
    }

    // 4. Lvalue functor sink start form
    {
        sa::CqBridgeConfig cfg{};
        cfg.mode = sa::CqBridgeMode::batch_wait;
        auto br_exp = sa::make_cq_bridge(ioc, cfg);
        M3_CHECK(br_exp.has_value());
        auto br = std::move(*br_exp);

        ArtifactCommitter comm;
        sc::ManualPullConfig mcfg{};
        mcfg.total_items = 1u;
        mcfg.max_reorder_window = 2u;
        FunctorSink fsink{};
        M3_CHECK(!comm.start(eng, br, mcfg, fsink));
        auto a0 = ArtifactCommitter::pointer_type(new Artifact{0u, 99}, CountingArtifactDeleter{});
        M3_CHECK(!comm.try_submit(0u, std::move(a0)));

        std::array<sc::CqEvent, 4u> scratch{};
        bool step_done = false;
        comm.async_wait_step(
            br,
            sc::Span<sc::CqEvent>(scratch.data(), scratch.size()),
            [&](std::error_code ec, sa::ManualPullBatchSummary) {
                M3_CHECK(!ec);
                step_done = true;
            });
        ioc.restart();
        for (int i = 0; i < 500 && !step_done; ++i) {
            ioc.poll();
            std::this_thread::sleep_for(1ms);
        }
        M3_CHECK(step_done);
        auto dres = comm.drain_ready(4u);
        M3_CHECK(dres.status.has_value() && dres.drained == 1u && fsink.saw_cb_ctx);
        M3_CHECK(!comm.begin_retire());
        while (!comm.is_retired()) {
            step_done = false;
            comm.async_wait_step(
                br,
                sc::Span<sc::CqEvent>(scratch.data(), scratch.size()),
                [&](std::error_code ec, sa::ManualPullBatchSummary) {
                    M3_CHECK(!ec);
                    step_done = true;
                });
            ioc.restart();
            for (int i = 0; i < 500 && !step_done; ++i) {
                ioc.poll();
                std::this_thread::sleep_for(1ms);
            }
            M3_CHECK(step_done);
        }
        M3_CHECK(comm.is_retired());
        shutdown_bridge(br, ioc);
    }

#if defined(ASIO_HAS_CO_AWAIT)
    // 5. C++20 co_await use_awaitable + as_tuple + redirect_error with async_wait_step
    {
        sa::CqBridgeConfig cfg{};
        cfg.mode = sa::CqBridgeMode::batch_wait;
        auto br_exp = sa::make_cq_bridge(ioc, cfg);
        M3_CHECK(br_exp.has_value());
        auto br = std::move(*br_exp);

        ArtifactCommitter comm;
        sc::ManualPullConfig mcfg{};
        mcfg.total_items = 1u;
        mcfg.max_reorder_window = 2u;
        M3_CHECK(!comm.start<nttp_sink_take_all>(eng, br, mcfg));
        auto a0 = ArtifactCommitter::pointer_type(new Artifact{0u, 42}, CountingArtifactDeleter{});
        M3_CHECK(!comm.try_submit(0u, std::move(a0)));

        std::atomic<bool> coro_done{false};
        std::array<sc::CqEvent, 4u> scratch{};
        ::asio::co_spawn(
            ioc,
            [&]() -> ::asio::awaitable<void> {
#if SLUICE_ASIO_CAN_USE_TYPEID != 0
                auto [ec, s] = co_await comm.async_wait_step(
                    br,
                    sc::Span<sc::CqEvent>(scratch.data(), scratch.size()),
                    ::asio::as_tuple(::asio::use_awaitable));
                M3_CHECK(!ec);
                M3_CHECK(s.ready_seen);
                auto dres = comm.drain_ready(4u);
                M3_CHECK(dres.status.has_value() && dres.drained == 1u);
                M3_CHECK(!comm.begin_retire());
                while (!comm.is_retired()) {
                    std::error_code rec{};
                    auto s2 = co_await comm.async_wait_step(
                        br,
                        sc::Span<sc::CqEvent>(scratch.data(), scratch.size()),
                        ::asio::redirect_error(::asio::use_awaitable, rec));
                    M3_CHECK(!rec);
                    (void)s2;
                }
                M3_CHECK(comm.is_retired());
#else
                // Under -fno-rtti (SLUICE_ASIO_CAN_USE_TYPEID == 0), erased any_io_executor
                // from default use_awaitable fails closed with SLC_ERR_INVALID_ARG.
                bool threw_inv = false;
                try {
                    (void)co_await comm.async_wait_step(
                        br,
                        sc::Span<sc::CqEvent>(scratch.data(), scratch.size()),
                        ::asio::as_tuple(::asio::use_awaitable));
                } catch (const ::asio::system_error& ex) {
                    M3_CHECK(sa::to_slc_err(ex.code()) == SLC_ERR_INVALID_ARG);
                    threw_inv = true;
                }
                M3_CHECK(threw_inv);

                // Explicit concrete external executor succeeds under -fno-rtti.
                auto [ec, s] = co_await comm.async_wait_step(
                    br,
                    sc::Span<sc::CqEvent>(scratch.data(), scratch.size()),
                    ::asio::bind_executor(ioc.get_executor(),
                                          ::asio::as_tuple(::asio::use_awaitable)));
                M3_CHECK(!ec);
                M3_CHECK(s.ready_seen);
                auto dres = comm.drain_ready(4u);
                M3_CHECK(dres.status.has_value() && dres.drained == 1u);
                M3_CHECK(!comm.begin_retire());
                while (!comm.is_retired()) {
                    std::error_code rec{};
                    auto s2 = co_await comm.async_wait_step(
                        br,
                        sc::Span<sc::CqEvent>(scratch.data(), scratch.size()),
                        ::asio::bind_executor(ioc.get_executor(),
                                              ::asio::redirect_error(::asio::use_awaitable, rec)));
                    M3_CHECK(!rec);
                    (void)s2;
                }
                M3_CHECK(comm.is_retired());
#endif
                coro_done.store(true, std::memory_order_release);
            },
            [](std::exception_ptr ep) {
                if (ep) {
                    std::abort();
                }
            });
        ioc.restart();
        for (int i = 0; i < 500 && !coro_done.load(std::memory_order_acquire); ++i) {
            ioc.poll();
            std::this_thread::sleep_for(1ms);
        }
        M3_CHECK(coro_done.load(std::memory_order_acquire));
        shutdown_bridge(br, ioc);
    }
#endif

    M3_CHECK(eng.close());
}

} // namespace

int main() {
    test_bug1_overflow_cancel_uaf(/*execute_err_closure=*/true);
    test_bug1_overflow_cancel_uaf(/*execute_err_closure=*/false);
    test_bug1_pool_exhaustion_third_waiter_overflow();
    test_bug2_fancy_pointer_order_and_throwing_alloc();
    test_thread_context_flags_and_predicates();
    test_set_budget_and_try_resize_lease();
    test_set_limit_all_overloads();
    test_manual_pull_committer_end_to_end();
    std::printf("[PASS] test_v08_m3_asio_v15_mock\n");
    return 0;
}
