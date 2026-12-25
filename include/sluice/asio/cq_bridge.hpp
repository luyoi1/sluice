#ifndef SLUICE_ASIO_CQ_BRIDGE_HPP
#define SLUICE_ASIO_CQ_BRIDGE_HPP

#include <sluice/asio/executor.hpp>
#include <sluice/cxx/cq.hpp>

#include <asio/steady_timer.hpp>
#include <asio/strand.hpp>
#include <future>

namespace sluice {
namespace asio {

// ============================================================================
// SLUICE_1.3 / 1.4 coroutine preflight & rejection delivery helpers (0 ::asio::detail::)
// ============================================================================

namespace detail {

#if defined(ASIO_HAS_CO_AWAIT)
template <typename T>
struct is_as_tuple_token : std::false_type {};
template <typename Inner>
struct is_as_tuple_token<::asio::as_tuple_t<Inner>> : std::true_type {};

template <typename T>
struct is_redirect_error_token : std::false_type {};
template <typename Inner>
struct is_redirect_error_token<::asio::redirect_error_t<Inner>> : std::true_type {};

template <typename Token, typename = void>
struct token_rejection_traits {
    static constexpr bool is_as_tuple = false;
    static constexpr bool is_redirect_error = false;
    static void set_ec(Token&, const std::error_code&) noexcept {}
};

template <typename Inner>
struct token_rejection_traits<::asio::as_tuple_t<Inner>> {
    static constexpr bool is_as_tuple = true;
    static constexpr bool is_redirect_error = false;
    static void set_ec(::asio::as_tuple_t<Inner>&, const std::error_code&) noexcept {}
};

template <typename Inner>
struct token_rejection_traits<::asio::redirect_error_t<Inner>> {
    static constexpr bool is_as_tuple = false;
    static constexpr bool is_redirect_error = true;
    static void set_ec(::asio::redirect_error_t<Inner>& t, const std::error_code& ec) noexcept {
        t.ec_ = ec;
    }
};

template <typename Inner, typename Ex>
struct token_rejection_traits<::asio::executor_binder<Inner, Ex>> {
    static constexpr bool is_as_tuple = token_rejection_traits<Inner>::is_as_tuple;
    static constexpr bool is_redirect_error = token_rejection_traits<Inner>::is_redirect_error;
    static void set_ec(::asio::executor_binder<Inner, Ex>& t, const std::error_code& ec) noexcept {
        token_rejection_traits<Inner>::set_ec(t.get(), ec);
    }
};

// Integ-M-02 + Integ-R3-B03: Construct coroutine preflight rejections from the raw completion
// signature via ::asio::async_initiate so ALL Asio token adapters (as_tuple, redirect_error,
// append, prepend, consign, cancel_after, etc.) apply their authentic result transformation,
// AND ALWAYS dispatch asynchronously onto the handler's associated executor (when valid) or
// the healthy fallback executor (never synchronously on the initiation stack!).
template <typename Signature, typename FallbackEx>
struct ImmediateRejectionInitiation;

template <typename FallbackEx, typename... ExtraArgs>
struct ImmediateRejectionInitiation<void(std::error_code, ExtraArgs...), FallbackEx> {
    std::error_code ec;
    FallbackEx fallback_ex;
    bool use_bound_ex = true;

    template <typename Handler>
    void operator()(Handler&& handler) const {
        using HandlerT = std::decay_t<Handler>;
        auto alloc = to_asio_post_alloc(::asio::get_associated_allocator(handler));
        struct RejClosure {
            using allocator_type = decltype(alloc);
            std::error_code ec;
            HandlerT h;
            allocator_type a;
            allocator_type get_allocator() const noexcept { return a; }
            void operator()() {
                std::move(h)(ec, ExtraArgs{}...);
            }
        };
        if (use_bound_ex) {
            using BoundEx = ::asio::associated_executor_t<HandlerT, NoBoundExecutorTag>;
            if constexpr (!std::is_same_v<BoundEx, NoBoundExecutorTag> &&
                          is_non_inline_postable_executor_v<BoundEx, RejClosure>) {
                auto bound_ex = ::asio::get_associated_executor(handler, NoBoundExecutorTag{});
                bool bound_valid = true;
                if constexpr (std::is_constructible_v<bool, const BoundEx&>) {
                    bound_valid = static_cast<bool>(bound_ex);
                }
                if (bound_valid) {
                    const ClassifiedDomain dom = classify_executor_domain(bound_ex, nullptr, false);
                    bound_valid = (dom.rc == SLC_OK);
                }
                if (bound_valid) {
                    ::sluice::asio::detail::post_or_execute(
                        std::move(bound_ex),
                        RejClosure{ec, std::forward<Handler>(handler), std::move(alloc)});
                    return;
                }
            }
        }
        ::sluice::asio::detail::post_or_execute(
            fallback_ex,
            RejClosure{ec, std::forward<Handler>(handler), std::move(alloc)});
    }
};

template <typename InitRet, typename Signature, typename Token, typename FallbackEx>
InitRet make_coro_rejection_result(Token& tok, slc_err_t rc,
                                   FallbackEx fallback_ex,
                                   bool use_bound_ex = true) {
    const std::error_code ec = ::sluice::asio::make_error_code(rc);
    return ::asio::async_initiate<Token, Signature>(
        ImmediateRejectionInitiation<Signature, std::decay_t<FallbackEx>>{
            ec, std::move(fallback_ex), use_bound_ex},
        tok);
}

// Generic coroutine preflight driver for all SLUICE_1.3/1.4 async operations.
// - Resolves final executor (bound executor on token, or current coroutine executor).
// - Runs 3-state executor classification & nothrow-movable VerifiedEx gate BEFORE track_op_begin.
// - Performs track_op_begin + make_tracked_ex + verify_tracked_sluice_work BEFORE suspending.
// - Constructs awaitable in a non-coroutine IIFE BEFORE co_await (GCC 12.2 P0 fix).
template <typename InitRet, typename Signature, typename MakeOneShotFn, typename Token, typename FallbackEx>
InitRet awaitable_ex_coro(slc_err_t precheck_rc,
                          slc_engine_t explicit_engine,
                          bool assume_external,
                          FallbackEx fallback_ex,
                          MakeOneShotFn make_one_shot,
                          Token tok) {
    using RetVal = typename awaitable_traits<InitRet>::value_type;

    if (precheck_rc != SLC_OK) {
        auto cur_ex = co_await ::asio::this_coro::executor;
        auto rej_aw = make_coro_rejection_result<InitRet, Signature>(
            tok, precheck_rc, std::move(cur_ex), /*use_bound_ex=*/true);
        if constexpr (std::is_void_v<RetVal>) {
            co_await std::move(rej_aw);
            co_return;
        } else {
            auto r = co_await std::move(rej_aw);
            co_return std::move(r);
        }
    }

    auto reject_invalid_ex = [&](slc_err_t rc, auto safe_ex) -> InitRet {
        return make_coro_rejection_result<InitRet, Signature>(
            tok, rc, std::move(safe_ex), /*use_bound_ex=*/false);
    };

    using BoundEx = ::asio::associated_executor_t<Token, NoBoundExecutorTag>;
    auto run_with_ex = [&](auto final_ex, auto safe_rej_ex) -> InitRet {
        using FinalEx = std::decay_t<decltype(final_ex)>;
        const ClassifiedDomain dom =
            classify_executor_domain(final_ex, explicit_engine, assume_external);
        if (dom.rc != SLC_OK) {
            auto rej_aw = reject_invalid_ex(dom.rc, std::move(safe_rej_ex));
            if constexpr (std::is_void_v<RetVal>) {
                co_await std::move(rej_aw);
                co_return;
            } else {
                auto r = co_await std::move(rej_aw);
                co_return std::move(r);
            }
        }

        if (dom.is_sluice) {
            using VerifiedEx = std::decay_t<decltype(make_tracked_ex(
                std::move(final_ex), std::declval<slc_engine_t>(), std::declval<bool*>()))>;
            if constexpr (!std::is_nothrow_move_constructible_v<FinalEx> ||
                          !std::is_nothrow_move_constructible_v<VerifiedEx>) {
                auto rej_aw = reject_invalid_ex(SLC_ERR_INVALID_ARG, std::move(safe_rej_ex));
                if constexpr (std::is_void_v<RetVal>) {
                    co_await std::move(rej_aw);
                    co_return;
                } else {
                    auto r = co_await std::move(rej_aw);
                    co_return std::move(r);
                }
            } else {
                const slc_err_t trc = slc_engine_track_op_begin(dom.engine);
                if (trc != SLC_OK) {
                    auto rej_aw = reject_invalid_ex(trc, std::move(safe_rej_ex));
                    if constexpr (std::is_void_v<RetVal>) {
                        co_await std::move(rej_aw);
                        co_return;
                    } else {
                        auto r = co_await std::move(rej_aw);
                        co_return std::move(r);
                    }
                }
                TrackedOpGuard pre_guard(dom.engine);
#if defined(SLUICE_ENABLE_TEST_HOOKS)
                if (auto hook = test_before_clone_hook().load(std::memory_order_acquire)) {
                    hook();
                }
#endif
                bool cloned = false;
                VerifiedEx verified_tracked_ex =
                    make_tracked_ex(std::move(final_ex), dom.engine, &cloned);
                if (!verify_tracked_sluice_work(verified_tracked_ex, dom.engine, cloned)) {
                    pre_guard.reset();
                    auto rej_aw = reject_invalid_ex(SLC_ERR_ENGINE_CLOSING, std::move(safe_rej_ex));
                    if constexpr (std::is_void_v<RetVal>) {
                        co_await std::move(rej_aw);
                        co_return;
                    } else {
                        auto r = co_await std::move(rej_aw);
                        co_return std::move(r);
                    }
                }
                auto aw = [&]() {
                    return ::asio::async_initiate<Token, Signature>(
                        make_one_shot(std::move(pre_guard), std::move(verified_tracked_ex)), tok);
                }();
                if constexpr (std::is_void_v<RetVal>) {
                    co_await std::move(aw);
                    co_return;
                } else {
                    auto res = co_await std::move(aw);
                    co_return std::move(res);
                }
            }
        } else {
            using VerifiedEx = std::decay_t<decltype(::sluice::asio::detail::prefer_tracked_or_identity(std::move(final_ex)))>;
            if constexpr (!std::is_nothrow_move_constructible_v<FinalEx> ||
                          !std::is_nothrow_move_constructible_v<VerifiedEx>) {
                auto rej_aw = reject_invalid_ex(SLC_ERR_INVALID_ARG, std::move(safe_rej_ex));
                if constexpr (std::is_void_v<RetVal>) {
                    co_await std::move(rej_aw);
                    co_return;
                } else {
                    auto r = co_await std::move(rej_aw);
                    co_return std::move(r);
                }
            } else {
                TrackedOpGuard pre_guard{};
                VerifiedEx verified_tracked_ex = ::sluice::asio::detail::prefer_tracked_or_identity(std::move(final_ex));
                auto aw = [&]() {
                    return ::asio::async_initiate<Token, Signature>(
                        make_one_shot(std::move(pre_guard), std::move(verified_tracked_ex)), tok);
                }();
                if constexpr (std::is_void_v<RetVal>) {
                    co_await std::move(aw);
                    co_return;
                } else {
                    auto res = co_await std::move(aw);
                    co_return std::move(res);
                }
            }
        }
    };

    if constexpr (!std::is_same_v<BoundEx, NoBoundExecutorTag>) {
        auto bound_ex = ::asio::get_associated_executor(tok, NoBoundExecutorTag{});
        auto cur_ex = co_await ::asio::this_coro::executor;
        auto inner_aw = run_with_ex(std::move(bound_ex), std::move(cur_ex));
        if constexpr (std::is_void_v<RetVal>) {
            co_await std::move(inner_aw);
            co_return;
        } else {
            auto r = co_await std::move(inner_aw);
            co_return std::move(r);
        }
    } else if constexpr (!std::is_same_v<FallbackEx, NoBoundExecutorTag>) {
        auto cur_ex = co_await ::asio::this_coro::executor;
        auto inner_aw = run_with_ex(std::move(fallback_ex), std::move(cur_ex));
        if constexpr (std::is_void_v<RetVal>) {
            co_await std::move(inner_aw);
            co_return;
        } else {
            auto r = co_await std::move(inner_aw);
            co_return std::move(r);
        }
    } else {
        auto cur_ex = co_await ::asio::this_coro::executor;
        auto cur_ex_copy = cur_ex;
        auto inner_aw = run_with_ex(std::move(cur_ex), std::move(cur_ex_copy));
        if constexpr (std::is_void_v<RetVal>) {
            co_await std::move(inner_aw);
            co_return;
        } else {
            auto r = co_await std::move(inner_aw);
            co_return std::move(r);
        }
    }
}
#endif // ASIO_HAS_CO_AWAIT

// Type-erased CQ completion header shared by op_dispatch operations (strictly @SLUICE_1.3 clean:
// CqAsioBridge never mentions PermitGuard or @SLUICE_1.4 symbols).
struct CqOpHeader {
    void (*complete_fn)(CqOpHeader* self, const slc_cq_event_t& ev) noexcept = nullptr;
};

// Fixed 2-slot inline allocator pool for steady_timer arm/re-arm & Level-2 recovery tasks.
template <std::size_t NumSlots, std::size_t SlotBytes>
struct TimerSlotPool {
    struct alignas(std::max_align_t) Slot {
        unsigned char storage[SlotBytes];
        std::atomic<bool> in_use{false};
    };

    std::array<Slot, NumSlots> slots{};

    void* try_allocate(std::size_t preferred_slot, std::size_t bytes, std::size_t align) noexcept {
        if (bytes <= SlotBytes && align <= alignof(std::max_align_t)) {
            if (preferred_slot < NumSlots) {
                bool expected = false;
                if (slots[preferred_slot].in_use.compare_exchange_strong(
                        expected, true, std::memory_order_acq_rel)) {
                    return slots[preferred_slot].storage;
                }
            }
            for (std::size_t i = 0u; i < NumSlots; ++i) {
                bool expected = false;
                if (slots[i].in_use.compare_exchange_strong(
                        expected, true, std::memory_order_acq_rel)) {
                    return slots[i].storage;
                }
            }
        }
        return nullptr;
    }

    void* allocate(std::size_t preferred_slot, std::size_t bytes, std::size_t align) {
        if (void* p = try_allocate(preferred_slot, bytes, align)) {
            return p;
        }
        return ::operator new(bytes, std::align_val_t{align});
    }

    void deallocate(void* p, std::size_t /*bytes*/, std::size_t align) noexcept {
        for (std::size_t i = 0u; i < NumSlots; ++i) {
            if (p == static_cast<void*>(slots[i].storage)) {
                slots[i].in_use.store(false, std::memory_order_release);
                return;
            }
        }
        ::operator delete(p, std::align_val_t{align});
    }
};

template <typename T, std::size_t NumSlots = 2u, std::size_t SlotBytes = 512u>
class TimerSlotAlloc {
public:
    using value_type = T;

    template <typename U>
    struct rebind {
        using other = TimerSlotAlloc<U, NumSlots, SlotBytes>;
    };

    TimerSlotPool<NumSlots, SlotBytes>* pool = nullptr;
    std::size_t preferred_slot = 0u;

    TimerSlotAlloc() noexcept = default;
    TimerSlotAlloc(TimerSlotPool<NumSlots, SlotBytes>* p, std::size_t slot) noexcept
        : pool(p), preferred_slot(slot) {}

    template <typename U>
    TimerSlotAlloc(const TimerSlotAlloc<U, NumSlots, SlotBytes>& other) noexcept
        : pool(other.pool), preferred_slot(other.preferred_slot) {}

    T* allocate(std::size_t n) {
        if (pool == nullptr) {
            return static_cast<T*>(::operator new(n * sizeof(T), std::align_val_t{alignof(T)}));
        }
        return static_cast<T*>(pool->allocate(preferred_slot, n * sizeof(T), alignof(T)));
    }

    void deallocate(T* p, std::size_t n) noexcept {
        if (pool == nullptr) {
            ::operator delete(p, std::align_val_t{alignof(T)});
            return;
        }
        pool->deallocate(p, n * sizeof(T), alignof(T));
    }

    template <typename U>
    bool operator==(const TimerSlotAlloc<U, NumSlots, SlotBytes>& other) const noexcept {
        return pool == other.pool;
    }

    template <typename U>
    bool operator!=(const TimerSlotAlloc<U, NumSlots, SlotBytes>& other) const noexcept {
        return pool != other.pool;
    }
};

static constexpr std::size_t kMaxDispatchBatch = 256u;

struct StagedBatch {
    StagedBatch* next = nullptr;
    std::size_t  cursor = 0u;
    std::size_t  count = 0u;
    std::size_t  cap = 0u;
    uint32_t     drain_flags = 0u;
    std::array<slc_cq_event_t, kMaxDispatchBatch> events{};

    StagedBatch() noexcept {
#if defined(SLUICE_ENABLE_TEST_HOOKS)
        test_cq_bridge_live_staged_batches().fetch_add(1, std::memory_order_relaxed);
#endif
    }

    ~StagedBatch() noexcept {
#if defined(SLUICE_ENABLE_TEST_HOOKS)
        test_cq_bridge_live_staged_batches().fetch_sub(1, std::memory_order_relaxed);
#endif
    }

    StagedBatch(const StagedBatch&) = delete;
    StagedBatch& operator=(const StagedBatch&) = delete;
};

[[noreturn]] inline void fatal_bridge_dtor_error(const char* msg) noexcept {
    std::fprintf(stderr, "sluice::asio::basic_cq_asio_bridge fatal destructor error: %s\n", msg);
    std::fflush(stderr);
    std::abort();
}

template <typename BridgeEx>
struct CqBridgeAccess;

} // namespace detail

// ============================================================================
// basic_cq_asio_bridge<Executor> / CqAsioBridge (@SLUICE_1.3, 0 @SLUICE_1.4)
// ============================================================================

enum class CqBridgeMode : uint8_t {
    op_dispatch = 0u,
    batch_wait  = 1u,
};

using CqEventReclaimFn = void (*)(void* ctx, const slc_cq_event_t& ev) noexcept;
using CqWakeNotifierFn = void (*)(void* ctx) noexcept;

struct CqBridgeConfig {
    CqBridgeMode mode = CqBridgeMode::op_dispatch;
    std::chrono::milliseconds fallback_poll_interval{5};
    std::size_t dispatch_batch_size = 64u;
    CqEventReclaimFn undelivered_reclaim_fn = nullptr;
    void* undelivered_reclaim_ctx = nullptr;
    CqWakeNotifierFn external_wake_notifier = nullptr;
    void* external_wake_notifier_ctx = nullptr;
};
static_assert(std::is_aggregate_v<CqBridgeConfig>, "CqBridgeConfig must remain an aggregate");

namespace detail {
struct CqStatsAccess;
} // namespace detail

template <typename Executor = ::asio::io_context::executor_type>
class basic_cq_asio_bridge {
    friend struct detail::CqStatsAccess;
    static_assert(detail::is_supported_bridge_executor<Executor>::value,
                  "basic_cq_asio_bridge only binds an external asio::io_context executor or its asio::strand; "
                  "Sluice executors and type-erased any_io_executor are rejected at compile time. "
                  "For pure Sluice-worker CQ consumption, use <sluice/cxx/coro.hpp> CoroCqDispatcher.");

public:
    using executor_type = Executor;
    using strand_type   = typename detail::bridge_strand_type<Executor>::type;

    enum class BridgePhase : uint8_t {
        kOpen       = 0u,
        kDraining   = 1u,
        kStopped    = 2u,
        kDestroying = 3u,
        kDestroyed  = 4u,
    };

    enum class PumpCaller : uint8_t {
        timer_cb = 0u,
        external_pump = 1u,
        recovery_task = 2u,
    };

private:
    struct BridgeState;
    struct BatchWaitPools;

    struct BatchCancelState {
        std::atomic<bool> cancelled{false};
        std::atomic<uint32_t> refs{0u};
        std::atomic<bool> slot_installed{false};
        bool from_pool = false;
    };

    struct BatchCancelRef {
        BatchCancelState* ptr = nullptr;

        BatchCancelRef() noexcept = default;
        explicit BatchCancelRef(BatchCancelState* p, bool adopt = false) noexcept : ptr(p) {
            if (ptr != nullptr && !adopt) {
                ptr->refs.fetch_add(1u, std::memory_order_relaxed);
            }
        }
        BatchCancelRef(const BatchCancelRef& o) noexcept : ptr(o.ptr) {
            if (ptr != nullptr) {
                ptr->refs.fetch_add(1u, std::memory_order_relaxed);
            }
        }
        BatchCancelRef(BatchCancelRef&& o) noexcept : ptr(o.ptr) { o.ptr = nullptr; }
        BatchCancelRef& operator=(const BatchCancelRef& o) noexcept {
            if (this != &o) {
                reset();
                ptr = o.ptr;
                if (ptr != nullptr) {
                    ptr->refs.fetch_add(1u, std::memory_order_relaxed);
                }
            }
            return *this;
        }
        BatchCancelRef& operator=(BatchCancelRef&& o) noexcept {
            if (this != &o) {
                reset();
                ptr = o.ptr;
                o.ptr = nullptr;
            }
            return *this;
        }
        ~BatchCancelRef() noexcept { reset(); }

        explicit operator bool() const noexcept { return ptr != nullptr; }
        BatchCancelState* operator->() const noexcept { return ptr; }

        void reset() noexcept {
            if (ptr != nullptr) {
                BatchCancelState* p = ptr;
                ptr = nullptr;
#if defined(SLUICE_ENABLE_TEST_HOOKS)
                const uint32_t refs_before = p->refs.load(std::memory_order_acquire);
                if (refs_before == 1u) {
                    if (auto hook = detail::test_batch_cancel_ref_before_release_hook().load(
                            std::memory_order_acquire)) {
                        hook(static_cast<const void*>(p), refs_before);
                    }
                }
#endif
                // P1-R2-B05: read immutable from_pool BEFORE releasing refs to 0
                // so no concurrent alloc_cancel_state() CAS can race with this load.
                const bool is_from_pool = p->from_pool;
                if (p->refs.fetch_sub(1u, std::memory_order_acq_rel) == 1u) {
                    if (!is_from_pool) {
                        delete p;
                    }
                }
            }
        }
    };

    struct StagedBatchDeleter {
        std::shared_ptr<BatchWaitPools> pools{};
        void operator()(detail::StagedBatch* p) const noexcept;
    };
    using StagedBatchPtr = std::unique_ptr<detail::StagedBatch, StagedBatchDeleter>;

    struct PendingBatchWaiterBase;
    struct WaiterDeleter {
        std::shared_ptr<BatchWaitPools> pools{};
        std::size_t bytes = 0u;
        std::size_t align = alignof(std::max_align_t);
        void (*custom_destroy_fn)(PendingBatchWaiterBase*) noexcept = nullptr;
        void operator()(PendingBatchWaiterBase* p) const noexcept;
    };
    using WaiterPtr = std::unique_ptr<PendingBatchWaiterBase, WaiterDeleter>;

    // P2-B07: pre-allocated reusable pools for consecutive zero-allocation batch_wait.
    struct BatchWaitPools : std::enable_shared_from_this<BatchWaitPools> {
        struct StagedSlot {
            alignas(detail::StagedBatch) unsigned char storage[sizeof(detail::StagedBatch)];
            std::atomic<bool> in_use{false};
        };
        std::array<StagedSlot, 2u> staged_slots{};
        std::array<BatchCancelState, 2u> cancel_slots{};
        detail::TimerSlotPool<2u, 1024u> waiter_pool{};
        detail::TimerSlotPool<2u, 512u> register_post_pool{};

        BatchWaitPools() noexcept {
            // P1-R2-B05: initialize immutable from_pool once before publishing pool slots.
            for (auto& cs : cancel_slots) {
                cs.from_pool = true;
            }
        }

        StagedBatchPtr alloc_staged_batch() {
            for (std::size_t i = 0u; i < staged_slots.size(); ++i) {
                bool expected = false;
                if (staged_slots[i].in_use.compare_exchange_strong(
                        expected, true, std::memory_order_acq_rel)) {
                    auto* p = ::new (static_cast<void*>(staged_slots[i].storage)) detail::StagedBatch();
                    return StagedBatchPtr(p, StagedBatchDeleter{this->shared_from_this()});
                }
            }
            return StagedBatchPtr(new detail::StagedBatch(), StagedBatchDeleter{nullptr});
        }

        void free_staged_batch(detail::StagedBatch* p) noexcept {
            if (p == nullptr) {
                return;
            }
            for (std::size_t i = 0u; i < staged_slots.size(); ++i) {
                if (static_cast<void*>(p) == static_cast<void*>(staged_slots[i].storage)) {
                    p->~StagedBatch();
                    staged_slots[i].in_use.store(false, std::memory_order_release);
                    return;
                }
            }
            delete p;
        }

        BatchCancelRef alloc_cancel_state() {
            for (std::size_t i = 0u; i < cancel_slots.size(); ++i) {
                uint32_t expected = 0u;
                if (cancel_slots[i].refs.compare_exchange_strong(
                        expected, 1u, std::memory_order_acq_rel)) {
                    cancel_slots[i].cancelled.store(false, std::memory_order_relaxed);
                    cancel_slots[i].slot_installed.store(false, std::memory_order_relaxed);
                    // from_pool is initialized once to true in BatchWaitPools() and never written again.
#if defined(SLUICE_ENABLE_TEST_HOOKS)
                    if (auto hook = detail::test_batch_cancel_state_allocated_hook().load(
                            std::memory_order_acquire)) {
                        hook(static_cast<const void*>(&cancel_slots[i]));
                    }
#endif
                    return BatchCancelRef(&cancel_slots[i], /*adopt=*/true);
                }
            }
            auto* cs = new BatchCancelState();
            cs->refs.store(1u, std::memory_order_relaxed);
            cs->slot_installed.store(false, std::memory_order_relaxed);
            cs->from_pool = false;
#if defined(SLUICE_ENABLE_TEST_HOOKS)
            if (auto hook = detail::test_batch_cancel_state_allocated_hook().load(
                    std::memory_order_acquire)) {
                hook(static_cast<const void*>(cs));
            }
#endif
            return BatchCancelRef(cs, /*adopt=*/true);
        }

        // P1b-R3-M1: Inline 1024B pool slots for zero-alloc hot path; oversized (>1024B)
        // or overflow waiters route through the handler's associated allocator (HandlerAlloc)
        // instead of bypassing it via raw ::operator new.
        template <typename Impl, typename HandlerAlloc, typename... Args>
        WaiterPtr alloc_waiter(const HandlerAlloc& h_alloc, Args&&... args) {
            void* raw = waiter_pool.try_allocate(0u, sizeof(Impl), alignof(Impl));
            if (raw != nullptr) {
                try {
                    Impl* obj = ::new (raw) Impl(std::forward<Args>(args)...);
                    return WaiterPtr(obj, WaiterDeleter{this->shared_from_this(), sizeof(Impl), alignof(Impl), nullptr});
                } catch (...) {
                    waiter_pool.deallocate(raw, sizeof(Impl), alignof(Impl));
                    throw;
                }
            }
            if constexpr (Impl::use_assoc_alloc()) {
                using Rebound = typename std::allocator_traits<HandlerAlloc>::template rebind_alloc<Impl>;
                using Traits = std::allocator_traits<Rebound>;
                Rebound rebound(h_alloc);
                typename Traits::pointer p = Traits::allocate(rebound, 1u);
                Impl* raw_impl = detail::to_raw_address(p);
                try {
                    Traits::construct(rebound, raw_impl, std::forward<Args>(args)...);
                } catch (...) {
                    Traits::deallocate(rebound, p, 1u);
                    throw;
                }
                // Keep BatchWaitPools alive until after custom_destroy_fn runs so pooled
                // BatchCancelState slots referenced by BatchCancelRef cannot UAF.
                return WaiterPtr(raw_impl, WaiterDeleter{this->shared_from_this(), sizeof(Impl), alignof(Impl),
                                                         &Impl::destroy_via_handler_alloc});
            } else {
                Impl* raw_impl = new Impl(std::forward<Args>(args)...);
                return WaiterPtr(raw_impl, WaiterDeleter{this->shared_from_this(), sizeof(Impl), alignof(Impl),
                                                         &Impl::destroy_via_global_new});
            }
        }
    };

    struct PendingBatchWaiterBase {
        std::size_t out_cap = 0u;
        uint64_t waiter_gen = 0u;
        bool slot_armed = false;
        BatchCancelRef cancel_state;
        StagedBatchPtr pre_batch;

        virtual ~PendingBatchWaiterBase() = default;
        virtual void deliver_batch(WaiterPtr self,
                                   std::shared_ptr<BridgeState> st,
                                   StagedBatchPtr batch) noexcept = 0;
        virtual void deliver_error(WaiterPtr self,
                                   const std::error_code& ec) noexcept = 0;

        static void dispatch_batch(WaiterPtr self,
                                   std::shared_ptr<BridgeState> st,
                                   StagedBatchPtr batch) noexcept {
            if (!self) {
                return;
            }
            PendingBatchWaiterBase* raw = self.get();
            raw->deliver_batch(std::move(self), std::move(st), std::move(batch));
        }

        static void dispatch_error(WaiterPtr self,
                                   const std::error_code& ec) noexcept {
            if (!self) {
                return;
            }
            PendingBatchWaiterBase* raw = self.get();
            raw->deliver_error(std::move(self), ec);
        }
    };

    static PendingBatchWaiterBase*& tls_batch_post_active_waiter() noexcept {
        thread_local PendingBatchWaiterBase* active = nullptr;
        return active;
    }

    static WaiterPtr*& tls_batch_post_rollback_slot() noexcept {
        thread_local WaiterPtr* slot = nullptr;
        return slot;
    }

    struct ScopedBatchPostRollback {
        PendingBatchWaiterBase* prev_active = nullptr;
        WaiterPtr* prev_slot = nullptr;

        ScopedBatchPostRollback(PendingBatchWaiterBase* cur, WaiterPtr* out_slot) noexcept
            : prev_active(tls_batch_post_active_waiter()),
              prev_slot(tls_batch_post_rollback_slot()) {
            tls_batch_post_active_waiter() = cur;
            tls_batch_post_rollback_slot() = out_slot;
        }
        ~ScopedBatchPostRollback() noexcept {
            tls_batch_post_active_waiter() = prev_active;
            tls_batch_post_rollback_slot() = prev_slot;
        }
    };

    struct BridgeState : std::enable_shared_from_this<BridgeState> {
        std::atomic<slc_cq_t> cq_{nullptr};
        CqBridgeMode mode_ = CqBridgeMode::op_dispatch;
        std::chrono::milliseconds fallback_interval_{5};
        std::size_t dispatch_batch_size_ = 64u;
        CqEventReclaimFn undelivered_reclaim_fn_ = nullptr;
        void* undelivered_reclaim_ctx_ = nullptr;
        CqWakeNotifierFn external_wake_notifier_ = nullptr;
        void* external_wake_notifier_ctx_ = nullptr;

        // P2-B07: declared BEFORE undelivered_list_ / pending_batch_waiter_ so pools outlive them.
        std::shared_ptr<BatchWaitPools> batch_pools_;

        // Leaf lock protecting optional ex_ and strand_ (never nested with timer_mu_).
        mutable std::mutex io_mu_;
        std::optional<executor_type> ex_;
        std::optional<strand_type> strand_;

        // integ-B1 + integ-B2: single atomic state word packing BridgePhase (low 3 bits) and
        // native_cq_exposed bit (bit 7) so batch_wait first native_cq()/cq_ref() exposure and
        // non-finalizing kDraining -> kStopped commit linearize on a single atomic CAS.
        static constexpr uint8_t kPhaseMask  = 0x07u;
        static constexpr uint8_t kExposedBit = 0x80u;

        static constexpr BridgePhase phase_of(uint8_t w) noexcept {
            return static_cast<BridgePhase>(w & kPhaseMask);
        }
        static constexpr bool exposed_of(uint8_t w) noexcept {
            return (w & kExposedBit) != 0u;
        }
        static constexpr uint8_t pack_phase(BridgePhase ph, bool exposed) noexcept {
            return static_cast<uint8_t>(static_cast<uint8_t>(ph) | (exposed ? kExposedBit : 0u));
        }

        std::atomic<uint8_t> phase_word_{pack_phase(BridgePhase::kOpen, false)};
        std::atomic<bool> allow_cq_access_{true};
        std::atomic<bool> ever_armed_or_posted_{false};
        std::atomic<bool> wake_flag_{false};
        // p1b-R4-02: authoritative "L0 wake occurred since last slc_cq_drain proved empty" flag.
        // NEVER pre-cleared before calling slc_cq_drain(); only cleared after slc_cq_drain proves empty.
        std::atomic<bool> cq_wake_dirty_{false};

        BridgePhase load_phase(std::memory_order mo = std::memory_order_seq_cst) const noexcept {
            return phase_of(phase_word_.load(mo));
        }
        bool is_native_cq_exposed(std::memory_order mo = std::memory_order_seq_cst) const noexcept {
            return exposed_of(phase_word_.load(mo));
        }
        bool transition_open_to_draining() noexcept {
            uint8_t cur = phase_word_.load(std::memory_order_seq_cst);
            while (phase_of(cur) == BridgePhase::kOpen) {
                const uint8_t next = pack_phase(BridgePhase::kDraining, exposed_of(cur));
                if (phase_word_.compare_exchange_weak(cur, next, std::memory_order_seq_cst)) {
                    return true;
                }
            }
            return false;
        }
        void store_phase_preserve_exposed(BridgePhase target) noexcept {
            uint8_t cur = phase_word_.load(std::memory_order_seq_cst);
            for (;;) {
                const uint8_t next = pack_phase(target, exposed_of(cur));
                if (phase_word_.compare_exchange_weak(cur, next, std::memory_order_seq_cst)) {
                    return;
                }
            }
        }
        std::atomic<uint64_t> wake_seq_{0u};
        std::atomic<bool> pump_posted_{false};
        std::atomic<bool> destroy_in_progress_{false};

        std::atomic<uint64_t> admitting_calls_{0u};
        std::atomic<uint64_t> bound_ops_{0u};
        std::atomic<uint64_t> undelivered_count_{0u};
        std::atomic<bool> pending_batch_waiter_active_{false};

        std::atomic<bool> heartbeat_degraded_{false};
        std::atomic<bool> pump_stalled_{false};

        std::atomic<uint64_t> wake_fn_calls_{0u};
        std::atomic<uint64_t> cq_drain_calls_{0u};
        std::atomic<uint64_t> timer_rearm_attempts_{0u};
        std::atomic<uint64_t> timer_rearm_failures_{0u};
        std::atomic<uint64_t> pump_stall_events_{0u};
        std::atomic<uint64_t> close_delivery_failures_{0u};

        std::mutex timer_mu_;
#if defined(SLUICE_INTERNAL_ASIO_MOCK)
        using fallback_timer_type = ::asio::steady_timer;
#else
        using fallback_timer_type = ::asio::basic_waitable_timer<
            std::chrono::steady_clock,
            ::asio::wait_traits<std::chrono::steady_clock>,
            strand_type>;
#endif
        std::optional<fallback_timer_type> fallback_timer_;
        bool timer_armed_ = false;
        uint64_t timer_gen_ = 0u;
        detail::TimerSlotPool<4u, 512u> timer_pool_{};

        // Strand-only state for batch_wait mode.
        std::optional<WaiterPtr> pending_batch_waiter_;
        bool pending_more_ = false;
        std::atomic<uint64_t> next_waiter_gen_{1u};

        // Protected by undelivered_mu_.
        std::mutex undelivered_mu_;
        detail::StagedBatch* undelivered_list_ = nullptr;

        BridgeState(executor_type ex, CqBridgeConfig cfg)
            : mode_(cfg.mode),
              fallback_interval_(cfg.fallback_poll_interval),
              dispatch_batch_size_(std::clamp<std::size_t>(cfg.dispatch_batch_size, 1u, detail::kMaxDispatchBatch)),
              undelivered_reclaim_fn_(cfg.undelivered_reclaim_fn),
              undelivered_reclaim_ctx_(cfg.undelivered_reclaim_ctx),
              external_wake_notifier_(cfg.external_wake_notifier),
              external_wake_notifier_ctx_(cfg.external_wake_notifier_ctx),
              batch_pools_(cfg.mode == CqBridgeMode::batch_wait
                               ? std::make_shared<BatchWaitPools>()
                               : nullptr),
              ex_(std::in_place, ex),
              strand_(std::in_place, make_strand_from_ex(ex)) {}

        ~BridgeState() noexcept {
            pending_batch_waiter_.reset();
            detail::StagedBatch* node = nullptr;
            {
                std::lock_guard<std::mutex> lk(undelivered_mu_);
                node = undelivered_list_;
                undelivered_list_ = nullptr;
            }
            while (node != nullptr) {
                detail::StagedBatch* nxt = node->next;
                node->next = nullptr;
                release_staged_node(node);
                node = nxt;
            }
        }

        void release_staged_node(detail::StagedBatch* p) noexcept {
            if (batch_pools_) {
                batch_pools_->free_staged_batch(p);
            } else {
                delete p;
            }
        }

        StagedBatchPtr alloc_staged_batch() {
            if (batch_pools_) {
                return batch_pools_->alloc_staged_batch();
            }
            return StagedBatchPtr(new detail::StagedBatch(), StagedBatchDeleter{nullptr});
        }

        StagedBatchPtr adopt_staged_node(detail::StagedBatch* p) noexcept {
            return StagedBatchPtr(p, StagedBatchDeleter{batch_pools_});
        }

        static strand_type make_strand_from_ex(const executor_type& ex) {
            if constexpr (detail::is_asio_strand<executor_type>::value) {
                return ex;
            } else {
                return strand_type(ex);
            }
        }

        std::optional<executor_type> copy_ex() const noexcept {
            std::lock_guard<std::mutex> lk(io_mu_);
            return ex_;
        }

        std::optional<strand_type> copy_strand() const noexcept {
            std::lock_guard<std::mutex> lk(io_mu_);
            return strand_;
        }

        static void cq_wake_trampoline(void* raw_ctx) noexcept {
            auto* st = static_cast<BridgeState*>(raw_ctx);
            st->wake_fn_calls_.fetch_add(1u, std::memory_order_relaxed);
            if (!st->allow_cq_access_.load(std::memory_order_acquire)) {
                return;
            }
            st->wake_seq_.fetch_add(1u, std::memory_order_seq_cst);
            st->wake_flag_.store(true, std::memory_order_seq_cst);
            st->cq_wake_dirty_.store(true, std::memory_order_seq_cst);
            if (st->external_wake_notifier_ != nullptr) {
                st->external_wake_notifier_(st->external_wake_notifier_ctx_);
            }
        }

        void commit_fresh_l0_batch(detail::StagedBatch& batch, std::size_t n, uint32_t fl) noexcept {
            batch.cursor = 0u;
            batch.count = n;
            batch.drain_flags = fl;
            undelivered_count_.fetch_add(n, std::memory_order_seq_cst);
        }

        void push_undelivered_front(StagedBatchPtr batch) noexcept {
            if (!batch) {
                return;
            }
            std::lock_guard<std::mutex> lk(undelivered_mu_);
            detail::StagedBatch* raw = batch.release();
            raw->next = undelivered_list_;
            undelivered_list_ = raw;
        }

        void disarm_to_healthy_idle_locked() noexcept {
            if (timer_armed_ && fallback_timer_.has_value()) {
                fallback_timer_->cancel();
            }
            ++timer_gen_;
            timer_armed_ = false;
            heartbeat_degraded_.store(false, std::memory_order_seq_cst);
            pump_stalled_.store(false, std::memory_order_seq_cst);
        }

        void arm_timer_once_locked(const strand_type& strand_copy, bool is_initial_arm) {
            if (!fallback_timer_.has_value()) {
                fallback_timer_.emplace(strand_copy);
            }
            timer_rearm_attempts_.fetch_add(1u, std::memory_order_relaxed);
#if defined(SLUICE_ENABLE_TEST_HOOKS)
            if (is_initial_arm) {
                if (detail::test_cq_bridge_fail_next_timer_arm().exchange(false, std::memory_order_acq_rel)) {
                    throw std::bad_alloc();
                }
            } else {
                int cur = detail::test_cq_bridge_fail_timer_rearm_remaining().load(std::memory_order_acquire);
                while (cur > 0) {
                    if (detail::test_cq_bridge_fail_timer_rearm_remaining().compare_exchange_weak(
                            cur, cur - 1, std::memory_order_acq_rel)) {
                        throw std::bad_alloc();
                    }
                }
            }
#else
            (void)is_initial_arm;
#endif
            const uint64_t gen = ++timer_gen_;
            fallback_timer_->expires_after(fallback_interval_);
            auto self = this->shared_from_this();
            fallback_timer_->async_wait(
                ::asio::bind_allocator(
                    detail::TimerSlotAlloc<char, 4u, 512u>(&timer_pool_, 0u),
                    [self = std::move(self), gen](const std::error_code& ec) {
                        self->ever_armed_or_posted_.store(true, std::memory_order_seq_cst);
                        self->on_fallback_timer(ec, gen);
                    }));
            ever_armed_or_posted_.store(true, std::memory_order_seq_cst);
            timer_armed_ = true;
        }

        void on_fallback_timer(const std::error_code& /*ec*/, uint64_t gen) {
            {
                std::lock_guard<std::mutex> lk(timer_mu_);
                if (gen != timer_gen_) {
                    return;
                }
            }
            const BridgePhase ph = load_phase(std::memory_order_seq_cst);
            if (!allow_cq_access_.load(std::memory_order_acquire) ||
                ph == BridgePhase::kStopped || ph == BridgePhase::kDestroying ||
                ph == BridgePhase::kDestroyed) {
                std::lock_guard<std::mutex> lk(timer_mu_);
                if (gen == timer_gen_) {
                    timer_armed_ = false;
                }
                return;
            }
            wake_flag_.store(false, std::memory_order_seq_cst);
            drain_on_strand();
            reconcile_pump_after_drain_on_strand(PumpCaller::timer_cb, gen);
        }

        void on_external_pump_on_strand() {
            const BridgePhase ph = load_phase(std::memory_order_seq_cst);
            if (!allow_cq_access_.load(std::memory_order_acquire) ||
                ph == BridgePhase::kStopped || ph == BridgePhase::kDestroying ||
                ph == BridgePhase::kDestroyed) {
                return;
            }
            wake_flag_.store(false, std::memory_order_seq_cst);
            drain_on_strand();
            reconcile_pump_after_drain_on_strand(PumpCaller::external_pump, 0u);
        }

        void on_recovery_task_on_strand() {
            const BridgePhase ph = load_phase(std::memory_order_seq_cst);
            if (!allow_cq_access_.load(std::memory_order_acquire) ||
                ph == BridgePhase::kStopped || ph == BridgePhase::kDestroying ||
                ph == BridgePhase::kDestroyed) {
                return;
            }
            wake_flag_.store(false, std::memory_order_seq_cst);
            drain_on_strand();
            reconcile_pump_after_drain_on_strand(PumpCaller::recovery_task, 0u);
        }

        void drain_on_strand() {
            slc_cq_t cq_h = cq_.load(std::memory_order_acquire);
            if (!allow_cq_access_.load(std::memory_order_acquire) || cq_h == nullptr) {
                return;
            }
            if (mode_ == CqBridgeMode::op_dispatch) {
                std::array<slc_cq_event_t, detail::kMaxDispatchBatch> evs{};
                for (;;) {
                    uint32_t fl = 0u;
                    cq_drain_calls_.fetch_add(1u, std::memory_order_relaxed);
                    const std::size_t n = slc_cq_drain(cq_h, evs.data(), dispatch_batch_size_, &fl);
                    for (std::size_t i = 0u; i < n; ++i) {
                        auto* hdr = static_cast<detail::CqOpHeader*>(evs[i].user_ctx);
                        if (hdr != nullptr && hdr->complete_fn != nullptr) {
                            hdr->complete_fn(hdr, evs[i]);
                        }
                    }
                    if ((fl & SLC_CQ_FLAG_MORE) == 0u) {
                        break;
                    }
                }
                return;
            }

            // batch_wait mode: NEVER drain if no pending waiter! (P2-B01)
            if (!pending_batch_waiter_.has_value()) {
                return;
            }

            WaiterPtr& w_ref = *pending_batch_waiter_;

            // P2-M02: always check cancel_state even if BatchCancelProxy's post failed!
            if (w_ref->cancel_state && w_ref->cancel_state->cancelled.load(std::memory_order_acquire)) {
                auto waiter = std::move(*pending_batch_waiter_);
                pending_batch_waiter_.reset();
                pending_batch_waiter_active_.store(false, std::memory_order_seq_cst);
                PendingBatchWaiterBase::dispatch_error(
                    std::move(waiter), ::sluice::asio::make_error_code(SLC_ERR_CANCELLED));
                return;
            }

            StagedBatchPtr delivery_batch{nullptr, StagedBatchDeleter{batch_pools_}};

            // 1. Check undelivered_list_ first (0 change to undelivered_count_).
            {
                std::lock_guard<std::mutex> lk(undelivered_mu_);
                if (detail::StagedBatch* node_raw = undelivered_list_) {
                    const std::size_t rem = node_raw->count - node_raw->cursor;
                    if (rem <= w_ref->pre_batch->cap) {
                        undelivered_list_ = node_raw->next;
                        StagedBatchPtr node = adopt_staged_node(node_raw);
                        node->next = nullptr;
                        const bool has_more = (undelivered_list_ != nullptr) || pending_more_;
                        if (has_more) {
                            node->drain_flags |= SLC_CQ_FLAG_MORE;
                        }
                        delivery_batch = std::move(node);
                    } else {
                        const std::size_t k = w_ref->pre_batch->cap;
                        for (std::size_t i = 0u; i < k; ++i) {
                            w_ref->pre_batch->events[i] = node_raw->events[node_raw->cursor + i];
                        }
                        w_ref->pre_batch->cursor = 0u;
                        w_ref->pre_batch->count = k;
                        w_ref->pre_batch->drain_flags = SLC_CQ_FLAG_MORE;
                        node_raw->cursor += k;
                        delivery_batch = std::move(w_ref->pre_batch);
                    }
                }
            }

            // 2. If undelivered_list_ was empty, perform single bounded slc_cq_drain.
            if (!delivery_batch) {
#if defined(SLUICE_ENABLE_TEST_HOOKS)
                if (auto hook = detail::test_cq_bridge_before_batch_drain_hook().exchange(
                        nullptr, std::memory_order_acq_rel)) {
                    hook();
                }
#endif
                const uint64_t seq_before = wake_seq_.load(std::memory_order_seq_cst);
                uint32_t fl = 0u;
                cq_drain_calls_.fetch_add(1u, std::memory_order_relaxed);
                const std::size_t n = slc_cq_drain(
                    cq_h, w_ref->pre_batch->events.data(), w_ref->pre_batch->cap, &fl);
                pending_more_ = ((fl & (SLC_CQ_FLAG_MORE | SLC_CQ_FLAG_TRANSIENT_EMPTY)) != 0u);
                // P1b-R3-B3 + p1b-R4-02: only after slc_cq_drain() actually runs and proves the CQ
                // empty (neither MORE nor TRANSIENT_EMPTY, and n < cap) with unchanged wake_seq_,
                // clear wake_flag_ and cq_wake_dirty_ (with Dekker re-check).
                if (!pending_more_ && n < w_ref->pre_batch->cap &&
                    wake_seq_.load(std::memory_order_seq_cst) == seq_before) {
                    wake_flag_.store(false, std::memory_order_seq_cst);
                    cq_wake_dirty_.store(false, std::memory_order_seq_cst);
                    if (wake_seq_.load(std::memory_order_seq_cst) != seq_before) {
                        wake_flag_.store(true, std::memory_order_seq_cst);
                        cq_wake_dirty_.store(true, std::memory_order_seq_cst);
                    }
                }
                if (n == 0u) {
                    return; // Keep waiter armed.
                }
                commit_fresh_l0_batch(*w_ref->pre_batch, n, fl);
                delivery_batch = std::move(w_ref->pre_batch);
            }

            // 3. Clear waiter slot BEFORE posting completion closure!
            auto waiter = std::move(*pending_batch_waiter_);
            pending_batch_waiter_.reset();
            pending_batch_waiter_active_.store(false, std::memory_order_seq_cst);

            PendingBatchWaiterBase::dispatch_batch(
                std::move(waiter), this->shared_from_this(), std::move(delivery_batch));
        }

        void reconcile_pump_after_drain_on_strand(PumpCaller caller, uint64_t gen) {
            auto strand_opt = copy_strand();
            bool notify_external = false;
            WaiterPtr evicted_waiter{nullptr, WaiterDeleter{}};
            bool need_batch_idle_reconcile = false;

            {
                std::lock_guard<std::mutex> lk(timer_mu_);
                if (caller == PumpCaller::timer_cb && gen != timer_gen_) {
                    return;
                }
                const BridgePhase ph2 = load_phase(std::memory_order_seq_cst);
                if (!allow_cq_access_.load(std::memory_order_seq_cst) ||
                    ph2 == BridgePhase::kStopped || ph2 == BridgePhase::kDestroying ||
                    ph2 == BridgePhase::kDestroyed || !strand_opt.has_value()) {
                    if (caller == PumpCaller::timer_cb) {
                        timer_armed_ = false;
                    }
                    return;
                }

                // Single authoritative active-work predicate (Dekker order: admitting_calls_ before bound_ops_).
                const bool has_work =
                    (admitting_calls_.load(std::memory_order_seq_cst) > 0u) ||
                    (bound_ops_.load(std::memory_order_seq_cst) > 0u) ||
                    pending_batch_waiter_active_.load(std::memory_order_seq_cst) ||
                    (mode_ == CqBridgeMode::op_dispatch && wake_flag_.load(std::memory_order_seq_cst));

                if (!has_work) {
                    disarm_to_healthy_idle_locked();
                    return;
                }

                if (caller != PumpCaller::timer_cb && timer_armed_) {
                    heartbeat_degraded_.store(false, std::memory_order_seq_cst);
                    pump_stalled_.store(false, std::memory_order_seq_cst);
                    return;
                }

                // Attempt to re-arm timer.
                try {
                    arm_timer_once_locked(*strand_opt, /*is_initial_arm=*/false);
                    heartbeat_degraded_.store(false, std::memory_order_seq_cst);
                    pump_stalled_.store(false, std::memory_order_seq_cst);
                    return;
                } catch (...) {
                    timer_armed_ = false;
                    timer_rearm_failures_.fetch_add(1u, std::memory_order_relaxed);
                }

                if (caller == PumpCaller::timer_cb) {
                    // Level 1: synchronous immediate retry once.
                    try {
                        arm_timer_once_locked(*strand_opt, /*is_initial_arm=*/false);
                        heartbeat_degraded_.store(false, std::memory_order_seq_cst);
                        pump_stalled_.store(false, std::memory_order_seq_cst);
                        return;
                    } catch (...) {
                        timer_armed_ = false;
                        timer_rearm_failures_.fetch_add(1u, std::memory_order_relaxed);
                    }

                    // Level 2: consecutive re-arm failures -> degraded.
                    heartbeat_degraded_.store(true, std::memory_order_seq_cst);
                    if (mode_ == CqBridgeMode::batch_wait) {
                        if (pending_batch_waiter_.has_value()) {
                            evicted_waiter = std::move(*pending_batch_waiter_);
                            pending_batch_waiter_.reset();
                            pending_batch_waiter_active_.store(false, std::memory_order_seq_cst);
                        }
                        need_batch_idle_reconcile = true;
                    } else {
                        // op_dispatch: post recovery_task via slot 1 (integ-B3: detect silent rejection).
                        struct RecoveryClosure {
                            using allocator_type = detail::TimerSlotAlloc<char, 4u, 512u>;
                            std::shared_ptr<BridgeState> st;
                            allocator_type alloc;
                            bool armed = true;

                            RecoveryClosure(std::shared_ptr<BridgeState> s, allocator_type a) noexcept
                                : st(std::move(s)), alloc(a), armed(true) {}
                            RecoveryClosure(RecoveryClosure&& o) noexcept
                                : st(std::move(o.st)), alloc(o.alloc), armed(std::exchange(o.armed, false)) {}
                            RecoveryClosure(const RecoveryClosure&) = delete;
                            RecoveryClosure& operator=(const RecoveryClosure&) = delete;
                            RecoveryClosure& operator=(RecoveryClosure&&) = delete;
                            ~RecoveryClosure() noexcept {
                                if (armed && st &&
                                    detail::tls_post_active_op() == static_cast<void*>(st.get()) &&
                                    detail::tls_post_rollback_slot() != nullptr) {
                                    *(detail::tls_post_rollback_slot()) = static_cast<void*>(st.get());
                                }
                            }
                            allocator_type get_allocator() const noexcept { return alloc; }
                            void operator()() {
                                armed = false;
                                auto local_st = std::move(st);
                                local_st->ever_armed_or_posted_.store(true, std::memory_order_seq_cst);
                                local_st->on_recovery_task_on_strand();
                            }
                        };
                        void* rec_rb = nullptr;
                        bool recovery_posted = false;
                        {
                            detail::ScopedPostRollback rb_scope(static_cast<void*>(this), &rec_rb);
                            try {
#if defined(SLUICE_ENABLE_TEST_HOOKS)
                                if (detail::test_cq_bridge_fail_next_recovery_post().exchange(
                                        false, std::memory_order_acq_rel)) {
                                    throw std::bad_alloc();
                                }
#endif
                                ::sluice::asio::detail::post_or_execute(
                                    *strand_opt,
                                    RecoveryClosure(
                                        this->shared_from_this(),
                                        detail::TimerSlotAlloc<char, 4u, 512u>(&timer_pool_, 1u)));
                                recovery_posted = (rec_rb == nullptr);
                            } catch (...) {
                                recovery_posted = false;
                            }
                        }
                        if (recovery_posted) {
                            ever_armed_or_posted_.store(true, std::memory_order_seq_cst);
                        } else {
                            pump_stalled_.store(true, std::memory_order_seq_cst);
                            pump_stall_events_.fetch_add(1u, std::memory_order_relaxed);
                            notify_external = (external_wake_notifier_ != nullptr);
                        }
                    }
                } else if (caller == PumpCaller::recovery_task) {
                    // Level 3: explicit pump_stalled_.
                    heartbeat_degraded_.store(true, std::memory_order_seq_cst);
                    pump_stalled_.store(true, std::memory_order_seq_cst);
                    pump_stall_events_.fetch_add(1u, std::memory_order_relaxed);
                    notify_external = (external_wake_notifier_ != nullptr);
                } else {
                    // external_pump with remaining work and failed re-arm.
                    heartbeat_degraded_.store(true, std::memory_order_seq_cst);
                    const bool was_stalled = pump_stalled_.exchange(true, std::memory_order_seq_cst);
                    if (!was_stalled) {
                        pump_stall_events_.fetch_add(1u, std::memory_order_relaxed);
                        notify_external = (external_wake_notifier_ != nullptr);
                    }
                }
            } // unlock timer_mu_

            if (need_batch_idle_reconcile) {
                reconcile_pump_after_drain_on_strand(PumpCaller::recovery_task, 0u);
            }
            if (evicted_waiter) {
                PendingBatchWaiterBase::dispatch_error(
                    std::move(evicted_waiter), ::sluice::asio::make_error_code(SLC_ERR_NO_MEM));
            }
            if (notify_external && external_wake_notifier_ != nullptr) {
                external_wake_notifier_(external_wake_notifier_ctx_);
            }
        }
    };

    struct BatchDeliveryGuard {
        std::shared_ptr<BridgeState> st;
        StagedBatchPtr batch;
        bool committed = false;

        BatchDeliveryGuard(std::shared_ptr<BridgeState> s,
                           StagedBatchPtr b) noexcept
            : st(std::move(s)), batch(std::move(b)), committed(false) {}

        BatchDeliveryGuard(const BatchDeliveryGuard&) = delete;
        BatchDeliveryGuard& operator=(const BatchDeliveryGuard&) = delete;

        BatchDeliveryGuard(BatchDeliveryGuard&& other) noexcept
            : st(std::move(other.st)),
              batch(std::move(other.batch)),
              committed(other.committed) {
            other.committed = true;
        }

        BatchDeliveryGuard& operator=(BatchDeliveryGuard&&) = delete;

        ~BatchDeliveryGuard() noexcept {
            if (batch && !committed && st) {
                const std::size_t rem = batch->count - batch->cursor;
                if (st->undelivered_reclaim_fn_ != nullptr) {
                    for (std::size_t i = batch->cursor; i < batch->count; ++i) {
                        st->undelivered_reclaim_fn_(st->undelivered_reclaim_ctx_, batch->events[i]);
                    }
                    st->undelivered_count_.fetch_sub(rem, std::memory_order_acq_rel);
                    batch.reset();
                } else {
                    st->push_undelivered_front(std::move(batch));
                }
            }
        }
    };

    template <typename OutElem, typename ResultT, typename HandlerT, typename TrackedEx>
    struct PendingBatchWaiterImpl final : PendingBatchWaiterBase {
        using CancSlot = ::asio::associated_cancellation_slot_t<HandlerT>;
        using HandlerAlloc = ::asio::associated_allocator_t<HandlerT>;
        using PostEx = std::decay_t<decltype(
            ::sluice::asio::detail::pre_resolve_post_ex(std::declval<const TrackedEx&>()))>;

        ::sluice::cxx::Span<OutElem> out_buf;
        TrackedEx tracked_ex;
        std::optional<PostEx> post_ex;
        detail::TrackedOpGuard op_guard;
        CancSlot slot;
        HandlerAlloc h_alloc;
        HandlerT handler;

        PendingBatchWaiterImpl(::sluice::cxx::Span<OutElem> buf,
                               uint64_t gen,
                               bool armed,
                               BatchCancelRef cs,
                               StagedBatchPtr pb,
                               TrackedEx tex,
                               PostEx pex,
                               detail::TrackedOpGuard guard,
                               CancSlot s,
                               HandlerAlloc ha,
                               HandlerT h)
            : out_buf(buf),
              tracked_ex(std::move(tex)),
              post_ex(std::move(pex)),
              op_guard(std::move(guard)),
              slot(std::move(s)),
              h_alloc(std::move(ha)),
              handler(std::move(h)) {
            this->out_cap = buf.size();
            this->waiter_gen = gen;
            this->slot_armed = armed;
            this->cancel_state = std::move(cs);
            this->pre_batch = std::move(pb);
        }

        static constexpr bool ptr_to_nothrow() noexcept {
            using Rebound = typename std::allocator_traits<HandlerAlloc>::template rebind_alloc<PendingBatchWaiterImpl>;
            using Ptr = typename std::allocator_traits<Rebound>::pointer;
            if constexpr (std::is_same_v<Ptr, PendingBatchWaiterImpl*>) {
                return true;
            } else if constexpr (detail::has_member_pointer_to<Ptr, PendingBatchWaiterImpl>::value) {
                // libc++'s std::pointer_traits<Ptr>::pointer_to wrapper lacks noexcept in C++17/20,
                // so inspect Ptr::pointer_to directly.
                return noexcept(Ptr::pointer_to(std::declval<PendingBatchWaiterImpl&>()));
            } else {
                return noexcept(std::pointer_traits<Ptr>::pointer_to(
                    std::declval<PendingBatchWaiterImpl&>()));
            }
        }

        static constexpr bool use_assoc_alloc() noexcept {
            using Rebound = typename std::allocator_traits<HandlerAlloc>::template rebind_alloc<PendingBatchWaiterImpl>;
            using Traits = std::allocator_traits<Rebound>;
            using Ptr = typename Traits::pointer;
            return std::is_nothrow_copy_constructible_v<HandlerAlloc> &&
                   std::is_nothrow_move_constructible_v<HandlerAlloc> &&
                   std::is_nothrow_destructible_v<HandlerAlloc> &&
                   std::is_nothrow_constructible_v<Rebound, const HandlerAlloc&> &&
                   std::is_nothrow_move_constructible_v<Rebound> &&
                   std::is_nothrow_destructible_v<Rebound> &&
                   std::is_nothrow_destructible_v<PendingBatchWaiterImpl> &&
                   detail::is_alloc_destroy_nothrow<Rebound, PendingBatchWaiterImpl>() &&
                   detail::is_alloc_deallocate_nothrow<Rebound, PendingBatchWaiterImpl>() &&
                   (std::is_same_v<Ptr, PendingBatchWaiterImpl*> ||
                    (std::is_nothrow_copy_constructible_v<Ptr> &&
                     std::is_nothrow_move_constructible_v<Ptr> &&
                     std::is_nothrow_destructible_v<Ptr> &&
                     noexcept(detail::to_raw_address(std::declval<const Ptr&>())) &&
                     ptr_to_nothrow()));
        }

        static void destroy_via_handler_alloc(PendingBatchWaiterBase* base) noexcept {
            auto* impl = static_cast<PendingBatchWaiterImpl*>(base);
            using Rebound = typename std::allocator_traits<HandlerAlloc>::template rebind_alloc<PendingBatchWaiterImpl>;
            using Traits = std::allocator_traits<Rebound>;
            // Rebind from impl->h_alloc and obtain any fancy pointer BEFORE Traits::destroy
            // ends *impl's lifetime (avoids use-after-destroy UB under [basic.life]).
            Rebound rebound(static_cast<const HandlerAlloc&>(impl->h_alloc));
            if constexpr (std::is_same_v<typename Traits::pointer, PendingBatchWaiterImpl*>) {
                Traits::destroy(rebound, impl);
                Traits::deallocate(rebound, impl, 1u);
            } else {
                typename Traits::pointer ptr =
                    std::pointer_traits<typename Traits::pointer>::pointer_to(*impl);
                Traits::destroy(rebound, impl);
                Traits::deallocate(rebound, ptr, 1u);
            }
        }

        static void destroy_via_global_new(PendingBatchWaiterBase* base) noexcept {
            delete static_cast<PendingBatchWaiterImpl*>(base);
        }

        void clear_owned_slot() noexcept {
            if (this->slot_armed &&
                this->cancel_state &&
                this->cancel_state->slot_installed.exchange(false, std::memory_order_acq_rel) &&
                slot.is_connected()) {
                slot.clear();
            }
        }

        // p1a-B05 / p1b-R4-01: NEVER call clear_owned_slot() in destructor (which may run on
        // the bridge strand or a torn-down io_context thread outside the completion domain).
        // Slot cleanup runs strictly inside DeliveryClosure/ErrClosure operator() on the target
        // completion domain, or via initiating-thread rollback guard if submission fails.
        ~PendingBatchWaiterImpl() noexcept override = default;

        void deliver_batch(WaiterPtr self,
                           std::shared_ptr<BridgeState> st,
                           StagedBatchPtr batch) noexcept override {
            struct DeliveryClosure {
                using allocator_type = detail::asio_post_alloc_t<HandlerAlloc>;

                BatchDeliveryGuard guard;
                WaiterPtr waiter;
                allocator_type alloc;

                DeliveryClosure(BatchDeliveryGuard g, WaiterPtr w, const HandlerAlloc& a) noexcept
                    : guard(std::move(g)), waiter(std::move(w)), alloc(detail::to_asio_post_alloc(a)) {}
                DeliveryClosure(DeliveryClosure&&) noexcept = default;
                DeliveryClosure(const DeliveryClosure&) = delete;
                DeliveryClosure& operator=(const DeliveryClosure&) = delete;
                DeliveryClosure& operator=(DeliveryClosure&&) = delete;

                ~DeliveryClosure() noexcept {
                    // P1-R2-B04: if ::asio::post threw, recover intact waiter (with unmoved
                    // handler/tracked_ex/op_guard/slot) before guard returns batch to undelivered_list_.
                    if (waiter &&
                        tls_batch_post_active_waiter() == waiter.get() &&
                        tls_batch_post_rollback_slot() != nullptr) {
                        *(tls_batch_post_rollback_slot()) = std::move(waiter);
                    }
                }

                allocator_type get_allocator() const noexcept { return alloc; }

                void operator()() {
                    WaiterPtr local_w = std::move(waiter);
                    auto* impl = static_cast<PendingBatchWaiterImpl*>(local_w.get());
                    auto local_tex = std::move(impl->tracked_ex);
                    auto local_guard_op = std::move(impl->op_guard);
                    auto local_h = std::move(impl->handler);
                    auto local_buf = impl->out_buf;
                    impl->clear_owned_slot();
                    // Free waiter_pool slot BEFORE invoking user handler so re-entrant
                    // async_wait_batch() gets 0 heap allocations.
                    local_w.reset();

                    const std::size_t cursor = guard.batch->cursor;
                    const std::size_t count = guard.batch->count;
                    const std::size_t k = count - cursor;
                    const uint32_t fl = guard.batch->drain_flags;
                    for (std::size_t i = 0u; i < k; ++i) {
                        if constexpr (std::is_same_v<OutElem, ::sluice::cxx::CqEvent>) {
                            local_buf[i] = ::sluice::cxx::CqEvent::adopt_raw(guard.batch->events[cursor + i]);
                        } else {
                            local_buf[i] = guard.batch->events[cursor + i];
                        }
                    }
                    guard.committed = true;
                    guard.st->undelivered_count_.fetch_sub(k, std::memory_order_acq_rel);
                    guard.batch.reset();
                    ResultT res{local_buf.subspan(0u, k), static_cast<::sluice::cxx::CqDrainFlags>(fl)};
                    std::move(local_h)(std::error_code{}, std::move(res));
                    (void)local_tex;
                    (void)local_guard_op;
                }
            };
            bool post_failed = false;
            PendingBatchWaiterBase* raw_w = self.get();
            WaiterPtr recovered{nullptr, self.get_deleter()};
            if (!post_ex.has_value()) {
                return;
            }
            auto ex = std::move(*post_ex);
            post_ex.reset();
            {
                BatchDeliveryGuard guard(st, std::move(batch));
                ScopedBatchPostRollback rb_scope(raw_w, &recovered);
                try {
#if defined(SLUICE_ENABLE_TEST_HOOKS)
                    if (detail::test_cq_bridge_fail_next_batch_post().exchange(
                            false, std::memory_order_acq_rel)) {
                        throw std::bad_alloc();
                    }
#endif
                    auto alloc_copy = h_alloc;
                    ::sluice::asio::detail::post_resolved_ex(
                        ex,
                        DeliveryClosure(
                            std::move(guard),
                            std::move(self),
                            std::move(alloc_copy)));
                } catch (...) {
                    post_failed = true;
                }
                // guard destructor here reclaims or pushes batch back to undelivered_list_
                // BEFORE delivering SLC_ERR_NO_MEM (P2-M03 / P1-R2-B04).
            }
            if (post_failed || recovered || self) {
                WaiterPtr retry_w = self ? std::move(self) : std::move(recovered);
                if (retry_w) {
                    static_cast<PendingBatchWaiterImpl*>(retry_w.get())->post_ex.emplace(std::move(ex));
                    PendingBatchWaiterBase::dispatch_error(
                        std::move(retry_w), ::sluice::asio::make_error_code(SLC_ERR_NO_MEM));
                }
            }
        }

        void deliver_error(WaiterPtr self, const std::error_code& ec) noexcept override {
            struct ErrClosure {
                using allocator_type = detail::asio_post_alloc_t<HandlerAlloc>;

                std::error_code ec;
                WaiterPtr waiter;
                allocator_type alloc;

                ErrClosure(std::error_code e, WaiterPtr w, const HandlerAlloc& a) noexcept
                    : ec(e), waiter(std::move(w)), alloc(detail::to_asio_post_alloc(a)) {}
                ErrClosure(ErrClosure&&) noexcept = default;
                ErrClosure(const ErrClosure&) = delete;
                ErrClosure& operator=(const ErrClosure&) = delete;
                ErrClosure& operator=(ErrClosure&&) = delete;

                ~ErrClosure() noexcept {
                    if (waiter &&
                        tls_batch_post_active_waiter() == waiter.get() &&
                        tls_batch_post_rollback_slot() != nullptr) {
                        *(tls_batch_post_rollback_slot()) = std::move(waiter);
                    }
                }

                allocator_type get_allocator() const noexcept { return alloc; }

                void operator()() {
                    WaiterPtr local_w = std::move(waiter);
                    auto* impl = static_cast<PendingBatchWaiterImpl*>(local_w.get());
                    auto local_tex = std::move(impl->tracked_ex);
                    auto local_guard_op = std::move(impl->op_guard);
                    auto local_h = std::move(impl->handler);
                    impl->clear_owned_slot();
                    local_w.reset();
                    std::move(local_h)(ec, ResultT{});
                    (void)local_tex;
                    (void)local_guard_op;
                }
            };
            struct ErrClosureDefaultAlloc {
                using allocator_type = std::allocator<void>;

                std::error_code ec;
                WaiterPtr waiter;

                ErrClosureDefaultAlloc(std::error_code e, WaiterPtr w) noexcept
                    : ec(e), waiter(std::move(w)) {}
                ErrClosureDefaultAlloc(ErrClosureDefaultAlloc&&) noexcept = default;
                ErrClosureDefaultAlloc(const ErrClosureDefaultAlloc&) = delete;
                ErrClosureDefaultAlloc& operator=(const ErrClosureDefaultAlloc&) = delete;
                ErrClosureDefaultAlloc& operator=(ErrClosureDefaultAlloc&&) = delete;

                ~ErrClosureDefaultAlloc() noexcept {
                    if (waiter &&
                        tls_batch_post_active_waiter() == waiter.get() &&
                        tls_batch_post_rollback_slot() != nullptr) {
                        *(tls_batch_post_rollback_slot()) = std::move(waiter);
                    }
                }

                allocator_type get_allocator() const noexcept { return {}; }

                void operator()() {
                    WaiterPtr local_w = std::move(waiter);
                    auto* impl = static_cast<PendingBatchWaiterImpl*>(local_w.get());
                    auto local_tex = std::move(impl->tracked_ex);
                    auto local_guard_op = std::move(impl->op_guard);
                    auto local_h = std::move(impl->handler);
                    impl->clear_owned_slot();
                    local_w.reset();
                    std::move(local_h)(ec, ResultT{});
                    (void)local_tex;
                    (void)local_guard_op;
                }
            };

            PendingBatchWaiterBase* raw_w = self.get();
            WaiterPtr recovered{nullptr, self.get_deleter()};
            if (!post_ex.has_value()) {
                self.reset();
                return;
            }
            auto ex = std::move(*post_ex);
            post_ex.reset();
            bool posted = false;
            {
                ScopedBatchPostRollback rb_scope(raw_w, &recovered);
                try {
                    auto alloc_copy = h_alloc;
                    ::sluice::asio::detail::post_resolved_ex(
                        ex,
                        ErrClosure(ec, std::move(self), std::move(alloc_copy)));
                    posted = true;
                } catch (...) {
                    posted = false;
                }
            }
            if (posted && !recovered && !self) {
                return;
            }
            // P1b-R3-B1 + p1b-R4-01: HandlerAlloc post threw or was silently rejected; retry ONCE
            // on the SAME target executor with std::allocator<void> (stripping custom allocator),
            // guarded by ScopedBatchPostRollback. On double failure (custom + default allocator OOM
            // or permanent rejection), release waiter/op_guard/pre_batch safely WITHOUT cross-strand
            // slot.clear() (see KNOWN_LIMITATIONS.md).
            WaiterPtr retry_w = self ? std::move(self) : std::move(recovered);
            if (!retry_w) {
                return;
            }
            PendingBatchWaiterBase* retry_raw = retry_w.get();
            WaiterPtr retry_recovered{nullptr, retry_w.get_deleter()};
            bool retry_posted = false;
            {
                ScopedBatchPostRollback rb_scope2(retry_raw, &retry_recovered);
                try {
                    if constexpr (::asio::can_prefer_v<const decltype(ex.ex)&, ::asio::execution::allocator_t<void>>) {
                        auto ex_default = ::asio::prefer(ex.ex, ::asio::execution::allocator);
                        ::sluice::asio::detail::execute_resolved_non_inline(
                            std::move(ex_default),
                            ErrClosureDefaultAlloc(ec, std::move(retry_w)),
                            std::bool_constant<PostEx::kIsP0443>{});
                    } else {
                        ::sluice::asio::detail::post_resolved_ex(
                            std::move(ex),
                            ErrClosureDefaultAlloc(ec, std::move(retry_w)));
                    }
                    retry_posted = true;
                } catch (...) {
                    retry_posted = false;
                }
            }
            if (retry_posted && !retry_recovered && !retry_w) {
                return;
            }
            WaiterPtr final_w = retry_w ? std::move(retry_w) : std::move(retry_recovered);
            final_w.reset();
        }
    };

    explicit basic_cq_asio_bridge(std::shared_ptr<BridgeState> st) noexcept
        : state_(std::move(st)) {}

    std::shared_ptr<BridgeState> state_;

    // Internal hooks for op_dispatch async_acquire_ex / async_acquire_permit.
    template <typename>
    friend struct detail::CqBridgeAccess;

public:
    basic_cq_asio_bridge() noexcept = default;
    basic_cq_asio_bridge(const basic_cq_asio_bridge&) = delete;
    basic_cq_asio_bridge& operator=(const basic_cq_asio_bridge&) = delete;
    basic_cq_asio_bridge(basic_cq_asio_bridge&&) noexcept = default;
    basic_cq_asio_bridge& operator=(basic_cq_asio_bridge&&) = delete;

    ~basic_cq_asio_bridge() noexcept {
        if (!state_) {
            return;
        }
        const BridgePhase ph = state_->load_phase(std::memory_order_seq_cst);
        if (ph == BridgePhase::kDestroyed) {
            return;
        }
        if (ph == BridgePhase::kStopped) {
            auto st = finalize_destroy();
            if (!st.has_value()) {
                detail::fatal_bridge_dtor_error("finalize_destroy() failed from kStopped in destructor");
            }
            return;
        }
        if (ph == BridgePhase::kDestroying) {
            detail::fatal_bridge_dtor_error("bridge destroyed while finalize_destroy is in progress");
        }
        // kOpen or kDraining: fast path ONLY if never armed/posted and all counters are 0.
        const bool never_used =
            !state_->ever_armed_or_posted_.load(std::memory_order_seq_cst) &&
            state_->admitting_calls_.load(std::memory_order_seq_cst) == 0u &&
            state_->bound_ops_.load(std::memory_order_seq_cst) == 0u &&
            state_->undelivered_count_.load(std::memory_order_seq_cst) == 0u &&
            !state_->pending_batch_waiter_active_.load(std::memory_order_seq_cst);
        if (!never_used) {
            detail::fatal_bridge_dtor_error(
                "bridge destroyed while active or after closures were posted; call async_close_and_quiesce()/finalize_destroy() or shutdown() first");
        }
        state_->allow_cq_access_.store(false, std::memory_order_seq_cst);
        slc_cq_t cq_h = state_->cq_.load(std::memory_order_acquire);
        if (cq_h != nullptr) {
            (void)slc_cq_close(cq_h);
            const slc_err_t rc = slc_cq_destroy(cq_h);
            if (rc != SLC_OK) {
                detail::fatal_bridge_dtor_error("slc_cq_destroy() failed on unused bridge in destructor");
            }
            state_->cq_.store(nullptr, std::memory_order_release);
        }
        state_->store_phase_preserve_exposed(BridgePhase::kDestroyed);
    }

    [[nodiscard]] static ::sluice::cxx::Expected<basic_cq_asio_bridge, ::sluice::cxx::Error>
    create(Executor ex, CqBridgeConfig cfg = {}) {
        if (cfg.fallback_poll_interval < std::chrono::milliseconds{1}) {
            return ::sluice::cxx::Unexpected<::sluice::cxx::Error>{::sluice::cxx::Error::invalid_arg};
        }
        std::shared_ptr<BridgeState> st;
        try {
            st = std::make_shared<BridgeState>(ex, cfg);
        } catch (...) {
            return ::sluice::cxx::Unexpected<::sluice::cxx::Error>{::sluice::cxx::Error::no_mem};
        }
        slc_cq_options_t cq_opts{};
        const slc_err_t init_rc = slc_cq_options_init(&cq_opts, sizeof(cq_opts));
        if (init_rc != SLC_OK) {
            return ::sluice::cxx::Unexpected<::sluice::cxx::Error>{::sluice::cxx::from_raw_error(init_rc)};
        }
        cq_opts.wake_fn = &BridgeState::cq_wake_trampoline;
        cq_opts.wake_ctx = st.get();
        slc_cq_t raw_cq = nullptr;
        const slc_err_t crc = slc_cq_create(&cq_opts, &raw_cq);
        if (crc != SLC_OK) {
            return ::sluice::cxx::Unexpected<::sluice::cxx::Error>{::sluice::cxx::from_raw_error(crc)};
        }
        st->cq_.store(raw_cq, std::memory_order_release);
        return basic_cq_asio_bridge(std::move(st));
    }

    [[nodiscard]] bool valid() const noexcept { return static_cast<bool>(state_); }
    [[nodiscard]] explicit operator bool() const noexcept { return valid(); }
    [[nodiscard]] CqBridgeMode mode() const noexcept {
        return state_ ? state_->mode_ : CqBridgeMode::op_dispatch;
    }

    [[nodiscard]] executor_type get_executor() const {
        if (!state_) {
            throw ::asio::system_error(::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG),
                                       "sluice::asio::basic_cq_asio_bridge: empty bridge");
        }
        auto ex_opt = state_->copy_ex();
        if (!ex_opt.has_value()) {
            throw ::asio::system_error(::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG),
                                       "sluice::asio::basic_cq_asio_bridge: bridge already destroyed");
        }
        return *ex_opt;
    }

    [[nodiscard]] strand_type strand() const {
        if (!state_) {
            throw ::asio::system_error(::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG),
                                       "sluice::asio::basic_cq_asio_bridge: empty bridge");
        }
        auto st_opt = state_->copy_strand();
        if (!st_opt.has_value()) {
            throw ::asio::system_error(::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG),
                                       "sluice::asio::basic_cq_asio_bridge: bridge already destroyed");
        }
        return *st_opt;
    }

    [[nodiscard]] uint64_t admitting_calls() const noexcept {
        return state_ ? state_->admitting_calls_.load(std::memory_order_acquire) : 0u;
    }
    [[nodiscard]] uint64_t bound_ops() const noexcept {
        return state_ ? state_->bound_ops_.load(std::memory_order_acquire) : 0u;
    }
    [[nodiscard]] uint64_t in_flight_ops() const noexcept {
        return admitting_calls() + bound_ops();
    }
    [[nodiscard]] uint64_t undelivered_events() const noexcept {
        return state_ ? state_->undelivered_count_.load(std::memory_order_acquire) : 0u;
    }
    [[nodiscard]] bool is_degraded() const noexcept {
        return state_ ? state_->heartbeat_degraded_.load(std::memory_order_acquire) : false;
    }
    [[nodiscard]] bool is_pump_stalled() const noexcept {
        return state_ ? state_->pump_stalled_.load(std::memory_order_acquire) : false;
    }

    // integ-M01: Per sluice_c.h slc_cq_destroy() contract, callers MUST stop issuing and drain
    // any direct or indirect external raw CQ calls (slc_cq_drain / slc_cq_close / new *_async_ex
    // submissions referencing this handle) before finalizing bridge destruction.
    [[nodiscard]] ::sluice::cxx::CqRef cq_ref() const noexcept {
        slc_cq_t h = native_cq();
        return h != nullptr ? ::sluice::cxx::CqRef::from_native(h) : ::sluice::cxx::CqRef{};
    }

    [[nodiscard]] slc_cq_t native_cq() const noexcept {
        if (!state_ || state_->mode_ != CqBridgeMode::batch_wait) {
            return nullptr;
        }
        // integ-B1: single atomic CAS on phase_word_ linearizes first external exposure
        // against non-finalizing kDraining -> kStopped commit AND blocks kDestroying/kDestroyed.
        uint8_t cur = state_->phase_word_.load(std::memory_order_seq_cst);
        for (;;) {
            const BridgePhase ph = BridgeState::phase_of(cur);
            if (ph == BridgePhase::kStopped ||
                ph == BridgePhase::kDestroying ||
                ph == BridgePhase::kDestroyed) {
                return nullptr;
            }
            if (BridgeState::exposed_of(cur)) {
                break;
            }
            const uint8_t next = static_cast<uint8_t>(cur | BridgeState::kExposedBit);
            if (state_->phase_word_.compare_exchange_weak(cur, next, std::memory_order_seq_cst)) {
                break;
            }
        }
        return state_->cq_.load(std::memory_order_acquire);
    }

#if defined(SLUICE_ENABLE_TEST_HOOKS)
    [[nodiscard]] slc_cq_t test_raw_cq_without_exposing() const noexcept {
        return state_ ? state_->cq_.load(std::memory_order_acquire) : nullptr;
    }
    [[nodiscard]] bool test_cq_wake_dirty() const noexcept {
        return state_ ? state_->cq_wake_dirty_.load(std::memory_order_seq_cst) : false;
    }
    [[nodiscard]] bool test_native_cq_exposed() const noexcept {
        return state_ ? state_->is_native_cq_exposed(std::memory_order_seq_cst) : false;
    }
#endif

    // Returns true if a pump was posted (or coalesced/not needed), false if posting failed
    // or was silently rejected by the bridge strand/executor (integ-I-M01 + integ-B3).
    bool trigger_pump() noexcept {
        if (!state_) {
            return true;
        }
        auto st = state_;
        if (!st->allow_cq_access_.load(std::memory_order_acquire)) {
            return true;
        }
        const BridgePhase ph = st->load_phase(std::memory_order_seq_cst);
        if (ph == BridgePhase::kStopped || ph == BridgePhase::kDestroying ||
            ph == BridgePhase::kDestroyed) {
            return true;
        }
        if (st->pump_posted_.exchange(true, std::memory_order_seq_cst)) {
            return true;
        }
        auto strand_opt = st->copy_strand();
        if (!strand_opt.has_value()) {
            st->pump_posted_.store(false, std::memory_order_seq_cst);
            return false;
        }
        struct PumpClosure {
            using allocator_type = detail::TimerSlotAlloc<char, 4u, 512u>;
            std::shared_ptr<BridgeState> st;
            allocator_type alloc;
            bool armed = true;

            PumpClosure(std::shared_ptr<BridgeState> s, allocator_type a) noexcept
                : st(std::move(s)), alloc(a), armed(true) {}
            PumpClosure(PumpClosure&& o) noexcept
                : st(std::move(o.st)), alloc(o.alloc), armed(std::exchange(o.armed, false)) {}
            PumpClosure(const PumpClosure&) = delete;
            PumpClosure& operator=(const PumpClosure&) = delete;
            PumpClosure& operator=(PumpClosure&&) = delete;
            ~PumpClosure() noexcept {
                if (armed && st &&
                    detail::tls_post_active_op() == static_cast<void*>(st.get()) &&
                    detail::tls_post_rollback_slot() != nullptr) {
                    *(detail::tls_post_rollback_slot()) = static_cast<void*>(st.get());
                }
            }
            allocator_type get_allocator() const noexcept { return alloc; }
            void operator()() {
                armed = false;
                auto local_st = std::move(st);
                local_st->ever_armed_or_posted_.store(true, std::memory_order_seq_cst);
                local_st->pump_posted_.store(false, std::memory_order_seq_cst);
                local_st->on_external_pump_on_strand();
            }
        };
        void* pump_rb = nullptr;
        try {
            detail::ScopedPostRollback rb_scope(static_cast<void*>(st.get()), &pump_rb);
            ::sluice::asio::detail::post_or_execute(
                *strand_opt,
                PumpClosure(st, detail::TimerSlotAlloc<char, 4u, 512u>(&st->timer_pool_, 2u)));
        } catch (...) {
            st->pump_posted_.store(false, std::memory_order_seq_cst);
            return false;
        }
        if (pump_rb != nullptr) {
            st->pump_posted_.store(false, std::memory_order_seq_cst);
            return false;
        }
        st->ever_armed_or_posted_.store(true, std::memory_order_seq_cst);
        return true;
    }

    [[nodiscard]] std::size_t drain_undelivered(::sluice::cxx::Span<::sluice::cxx::CqEvent> out_buf) noexcept {
        return drain_undelivered_impl<::sluice::cxx::CqEvent>(out_buf);
    }

    [[nodiscard]] std::size_t drain_undelivered(::sluice::cxx::Span<slc_cq_event_t> out_buf) noexcept {
        return drain_undelivered_impl<slc_cq_event_t>(out_buf);
    }

    [[nodiscard]] std::size_t reclaim_undelivered(CqEventReclaimFn fn, void* ctx = nullptr) noexcept {
        if (!state_ || state_->mode_ != CqBridgeMode::batch_wait || fn == nullptr) {
            return 0u;
        }
        auto st = state_;
        struct ReclaimGuard {
            std::shared_ptr<BridgeState> st;
            detail::StagedBatch* head = nullptr;
            std::size_t remaining_count = 0u;

            ~ReclaimGuard() noexcept {
                while (head != nullptr) {
                    detail::StagedBatch* cur = head;
                    head = cur->next;
                    cur->next = nullptr;
                    st->release_staged_node(cur);
                }
            }
        } rg{st, nullptr, 0u};

        {
            std::lock_guard<std::mutex> lk(st->undelivered_mu_);
            rg.head = st->undelivered_list_;
            st->undelivered_list_ = nullptr;
            for (detail::StagedBatch* p = rg.head; p != nullptr; p = p->next) {
                rg.remaining_count += (p->count - p->cursor);
            }
        }

        std::size_t reclaimed = 0u;
        while (rg.head != nullptr) {
            StagedBatchPtr node = st->adopt_staged_node(rg.head);
            rg.head = node->next;
            node->next = nullptr;
            for (std::size_t i = node->cursor; i < node->count; ++i) {
                fn(ctx, node->events[i]);
                --rg.remaining_count;
                st->undelivered_count_.fetch_sub(1u, std::memory_order_acq_rel);
                ++reclaimed;
            }
        }
        return reclaimed;
    }

    template <typename CompletionToken>
    auto async_wait_batch(::sluice::cxx::Span<::sluice::cxx::CqEvent> out_buf,
                          CompletionToken&& token) {
        return async_wait_batch_impl<::sluice::cxx::CqEvent, ::sluice::cxx::CqDrainResult>(
            out_buf, std::forward<CompletionToken>(token));
    }

    template <typename CompletionToken>
    auto async_wait_batch(::sluice::cxx::Span<slc_cq_event_t> out_buf,
                          CompletionToken&& token) {
        return async_wait_batch_impl<slc_cq_event_t, ::sluice::cxx::CqRawDrainResult>(
            out_buf, std::forward<CompletionToken>(token));
    }

    void stop_accepting() noexcept {
        if (!state_) {
            return;
        }
        (void)state_->transition_open_to_draining();
    }

    template <typename CompletionToken>
    auto async_close_and_quiesce(CompletionToken&& token) {
        // Integ-R3-B01: Do NOT call stop_accepting() before initiation actually starts
        // and pre-allocates CloseCompletionState (discarding an un-awaited awaitable or
        // hitting an initiation OOM must leave phase_ == kOpen).
        return async_close_and_quiesce_impl<false>(std::forward<CompletionToken>(token));
    }

    static ::sluice::cxx::Status finalize_destroy_state(const std::shared_ptr<BridgeState>& keep,
                                                        bool allow_from_draining = false) noexcept {
        if (!keep) {
            return ::sluice::cxx::Status::ok();
        }
        if (keep->destroy_in_progress_.exchange(true, std::memory_order_acq_rel)) {
            return ::sluice::cxx::Status{::sluice::cxx::Error::busy};
        }
        struct DestroyLockGuard {
            std::atomic<bool>& flag;
            ~DestroyLockGuard() noexcept {
                flag.store(false, std::memory_order_release);
            }
        } lock_guard{keep->destroy_in_progress_};

        // integ-B2: Atomically enter kDestroying BEFORE invoking slc_cq_destroy(), NEVER
        // publishing kStopped prior to authoritative L0 confirmation.
        BridgePhase prev_phase = BridgePhase::kStopped;
        uint8_t cur = keep->phase_word_.load(std::memory_order_seq_cst);
        for (;;) {
            const BridgePhase ph = BridgeState::phase_of(cur);
            if (ph == BridgePhase::kDestroyed) {
                return ::sluice::cxx::Status::ok();
            }
            if (ph == BridgePhase::kDestroying) {
                return ::sluice::cxx::Status{::sluice::cxx::Error::busy};
            }
            const bool can_enter =
                (ph == BridgePhase::kStopped) ||
                (allow_from_draining && ph == BridgePhase::kDraining);
            if (!can_enter) {
                return ::sluice::cxx::Status{::sluice::cxx::Error::busy};
            }
            const uint8_t next = BridgeState::pack_phase(
                BridgePhase::kDestroying, BridgeState::exposed_of(cur));
            if (keep->phase_word_.compare_exchange_weak(cur, next, std::memory_order_seq_cst)) {
                prev_phase = ph;
                break;
            }
        }

        if (prev_phase == BridgePhase::kDraining) {
            if (keep->admitting_calls_.load(std::memory_order_seq_cst) > 0u ||
                keep->bound_ops_.load(std::memory_order_seq_cst) > 0u ||
                keep->undelivered_count_.load(std::memory_order_seq_cst) > 0u ||
                keep->pending_batch_waiter_active_.load(std::memory_order_seq_cst)) {
                keep->store_phase_preserve_exposed(BridgePhase::kDraining);
                return ::sluice::cxx::Status{::sluice::cxx::Error::busy};
            }
            {
                std::lock_guard<std::mutex> tlk(keep->timer_mu_);
                keep->disarm_to_healthy_idle_locked();
            }
            keep->allow_cq_access_.store(false, std::memory_order_seq_cst);
        }

#if defined(SLUICE_ENABLE_TEST_HOOKS)
        if (auto hook = detail::test_cq_bridge_in_destroying_hook().exchange(
                nullptr, std::memory_order_acq_rel)) {
            hook();
        }
#endif

        slc_cq_t cq_h = keep->cq_.load(std::memory_order_acquire);
        const slc_err_t rc = slc_cq_destroy(cq_h);
        if (rc == SLC_OK) {
            keep->cq_.store(nullptr, std::memory_order_release);
            {
                std::lock_guard<std::mutex> tlk(keep->timer_mu_);
                keep->fallback_timer_.reset();
            }
            {
                std::lock_guard<std::mutex> ilk(keep->io_mu_);
                keep->strand_.reset();
                keep->ex_.reset();
            }
            // integ-M04: publish kDestroyed ONLY AFTER timer/strand/ex are cleared so
            // concurrent unbound close/shutdown cannot see kDestroyed with a still-live ex_.
            keep->store_phase_preserve_exposed(BridgePhase::kDestroyed);
            return ::sluice::cxx::Status::ok();
        }
        // integ-B2 + integ-R6-B02: On ANY non-SLC_OK (including SLC_ERR_BUSY and
        // SLC_ERR_WOULD_DEADLOCK), unconditionally roll back kDestroying -> kDraining
        // and restore allow_cq_access_ = true regardless of prev_phase (kDraining or kStopped),
        // so callers can drain/retry and no kStopped inconsistency can persist.
        (void)prev_phase;
        keep->allow_cq_access_.store(true, std::memory_order_seq_cst);
        keep->store_phase_preserve_exposed(BridgePhase::kDraining);
        return ::sluice::cxx::status_from_raw(rc);
    }

    [[nodiscard]] ::sluice::cxx::Status finalize_destroy() noexcept {
        return finalize_destroy_state(state_);
    }

    template <typename CompletionToken>
    auto async_shutdown(CompletionToken&& token) {
        // Integ-R3-B01: phase transition kOpen -> kDraining happens inside run_close_and_quiesce
        // only after CloseCompletionState allocation & strand post succeed.
        return async_close_and_quiesce_impl<true>(std::forward<CompletionToken>(token));
    }

    [[nodiscard]] ::sluice::cxx::Status shutdown() noexcept {
        if (!state_) {
            return ::sluice::cxx::Status::ok();
        }
        // P2-B04: detect same-strand re-entry BEFORE blocking on fut.get()!
        auto strand_opt = state_->copy_strand();
        if (strand_opt.has_value() && strand_opt->running_in_this_thread()) {
            return ::sluice::cxx::Status{::sluice::cxx::Error::would_deadlock};
        }
        const BridgePhase ph0 = state_->load_phase(std::memory_order_seq_cst);
        if (ph0 == BridgePhase::kDestroyed) {
            return ::sluice::cxx::Status::ok();
        }
        if (ph0 == BridgePhase::kDestroying) {
            return ::sluice::cxx::Status{::sluice::cxx::Error::busy};
        }
        if (ph0 != BridgePhase::kStopped) {
            try {
                auto prom = std::make_shared<std::promise<std::error_code>>();
                auto fut = prom->get_future();
                // P1-R2-B01: non-copyable PromiseGuard constructed directly in-place via
                // make_shared<PromiseGuard>(prom) so no temporary destructs and sets NO_MEM.
                struct PromiseGuard {
                    std::shared_ptr<std::promise<std::error_code>> p;
                    std::atomic<bool> done{false};
                    explicit PromiseGuard(std::shared_ptr<std::promise<std::error_code>> pr) noexcept
                        : p(std::move(pr)) {}
                    PromiseGuard(const PromiseGuard&) = delete;
                    PromiseGuard& operator=(const PromiseGuard&) = delete;
                    PromiseGuard(PromiseGuard&&) = delete;
                    PromiseGuard& operator=(PromiseGuard&&) = delete;
                    void fulfill(std::error_code ec) noexcept {
                        if (!done.exchange(true, std::memory_order_acq_rel) && p) {
                            try {
                                p->set_value(ec);
                            } catch (...) {
                            }
                        }
                    }
                    ~PromiseGuard() noexcept {
                        if (!done.exchange(true, std::memory_order_acq_rel) && p) {
                            try {
                                p->set_value(::sluice::asio::make_error_code(SLC_ERR_NO_MEM));
                            } catch (...) {
                            }
                        }
                    }
                };
                auto pg = std::make_shared<PromiseGuard>(prom);
                async_close_and_quiesce_impl<true>(
                    [pg = std::move(pg)](std::error_code ec) mutable {
                        pg->fulfill(ec);
                    });
                const std::error_code ec = fut.get();
                if (!ec) {
                    return ::sluice::cxx::Status::ok();
                }
                // integ-R6-B01: NEVER call finalize_destroy_state(state_, true) from an
                // external thread while phase is open kDraining (could race with a concurrent
                // async_shutdown() close_body holding cq_h on the strand). Return the exact
                // error (including SLC_ERR_WOULD_DEADLOCK) directly.
                return ::sluice::cxx::status_from_raw(to_slc_err(ec));
            } catch (const ::asio::system_error& e) {
                // integ-M02: preserve first-hop silent-drop SLC_ERR_INTERNAL (do not report NO_MEM);
                // if bridge concurrently reached kDestroyed before initiation read ex_, return OK.
                if (state_->load_phase(std::memory_order_seq_cst) == BridgePhase::kDestroyed) {
                    return ::sluice::cxx::Status::ok();
                }
                const slc_err_t rc = to_slc_err(e.code());
                return ::sluice::cxx::status_from_raw(rc != SLC_OK ? rc : SLC_ERR_INTERNAL);
            } catch (const std::bad_alloc&) {
                return ::sluice::cxx::Status{::sluice::cxx::Error::no_mem};
            } catch (...) {
                return ::sluice::cxx::Status{::sluice::cxx::Error::internal};
            }
        }
        return finalize_destroy_state(state_);
    }

    [[nodiscard]] uint64_t wake_fn_calls() const noexcept {
        return state_ ? state_->wake_fn_calls_.load(std::memory_order_relaxed) : 0u;
    }
    [[nodiscard]] uint64_t cq_drain_calls() const noexcept {
        return state_ ? state_->cq_drain_calls_.load(std::memory_order_relaxed) : 0u;
    }
    [[nodiscard]] uint64_t timer_rearm_attempts() const noexcept {
        return state_ ? state_->timer_rearm_attempts_.load(std::memory_order_relaxed) : 0u;
    }
    [[nodiscard]] uint64_t timer_rearm_failures() const noexcept {
        return state_ ? state_->timer_rearm_failures_.load(std::memory_order_relaxed) : 0u;
    }
    [[nodiscard]] uint64_t pump_stall_events() const noexcept {
        return state_ ? state_->pump_stall_events_.load(std::memory_order_relaxed) : 0u;
    }
    [[nodiscard]] uint64_t close_delivery_failures() const noexcept {
        return state_ ? state_->close_delivery_failures_.load(std::memory_order_relaxed) : 0u;
    }

private:
    template <typename OutElem>
    std::size_t drain_undelivered_impl(::sluice::cxx::Span<OutElem> out_buf) noexcept {
        if (!state_ || state_->mode_ != CqBridgeMode::batch_wait || out_buf.empty()) {
            return 0u;
        }
        auto st = state_;
        std::size_t copied = 0u;
        std::lock_guard<std::mutex> lk(st->undelivered_mu_);
        while (copied < out_buf.size() && st->undelivered_list_ != nullptr) {
            detail::StagedBatch* node = st->undelivered_list_;
            while (copied < out_buf.size() && node->cursor < node->count) {
                if constexpr (std::is_same_v<OutElem, ::sluice::cxx::CqEvent>) {
                    out_buf[copied++] = ::sluice::cxx::CqEvent::adopt_raw(node->events[node->cursor++]);
                } else {
                    out_buf[copied++] = node->events[node->cursor++];
                }
            }
            if (node->cursor == node->count) {
                st->undelivered_list_ = node->next;
                node->next = nullptr;
                st->release_staged_node(node);
            }
        }
        if (copied > 0u) {
            st->undelivered_count_.fetch_sub(copied, std::memory_order_acq_rel);
        }
        return copied;
    }

    template <typename OutElem, typename ResultT, typename Handler, typename TrackedEx>
    static void run_wait_batch(std::shared_ptr<BridgeState> st,
                               ::sluice::cxx::Span<OutElem> out_buf,
                               Handler&& handler,
                               TrackedEx tracked_ex,
                               detail::TrackedOpGuard op_guard) {
        using HandlerT = std::decay_t<Handler>;
        using WaiterImpl = PendingBatchWaiterImpl<OutElem, ResultT, HandlerT, TrackedEx>;
        auto post_ex = ::sluice::asio::detail::pre_resolve_post_ex(tracked_ex);
        auto slot = ::asio::get_associated_cancellation_slot(handler);
        auto h_alloc = ::asio::get_associated_allocator(handler);

        if (out_buf.empty()) {
            auto w = st->batch_pools_->template alloc_waiter<WaiterImpl>(
                h_alloc,
                out_buf, 0u, /*armed=*/false, BatchCancelRef{},
                StagedBatchPtr{nullptr, StagedBatchDeleter{st->batch_pools_}},
                std::move(tracked_ex), std::move(post_ex), std::move(op_guard),
                std::move(slot), h_alloc, std::forward<Handler>(handler));
            PendingBatchWaiterBase::dispatch_error(
                std::move(w), ::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG));
            return;
        }

        // P2-B07: allocate StagedBatch, BatchCancelState, and PendingBatchWaiterImpl from
        // pre-allocated BridgeState pools (0 heap allocs in steady-state consecutive batch_wait
        // for waiters <= 1024 bytes; oversized waiters route through HandlerAlloc).
        StagedBatchPtr pre_batch = st->alloc_staged_batch();
        pre_batch->cap = std::min<std::size_t>(st->dispatch_batch_size_, out_buf.size());

        const uint64_t wgen = st->next_waiter_gen_.fetch_add(1u, std::memory_order_relaxed);
        BatchCancelRef cancel_state{};
        bool slot_armed = false;

        // P1-R2-M02: rollback guard ensures that if alloc_waiter or ::asio::post throws,
        // our newly installed BatchCancelProxy is removed so BridgeState/pool slot is never pinned.
        struct BatchSlotRollbackGuard {
            decltype(slot)* slot_ptr = nullptr;
            BatchCancelRef* cs_ptr = nullptr;
            bool active = false;
            ~BatchSlotRollbackGuard() noexcept {
                if (active && slot_ptr != nullptr && cs_ptr != nullptr && *cs_ptr &&
                    (*cs_ptr)->slot_installed.load(std::memory_order_acquire) &&
                    slot_ptr->is_connected()) {
                    slot_ptr->clear();
                }
            }
        } slot_rb{&slot, &cancel_state, false};

        if (slot.is_connected()) {
            cancel_state = st->batch_pools_->alloc_cancel_state();
            struct BatchCancelProxy {
                std::shared_ptr<BridgeState> st;
                BatchCancelRef cs;
                uint64_t wgen;
                bool is_slot_owner = false;

                BatchCancelProxy(std::shared_ptr<BridgeState> s, BatchCancelRef c, uint64_t g) noexcept
                    : st(std::move(s)), cs(std::move(c)), wgen(g), is_slot_owner(static_cast<bool>(cs)) {
                    if (cs) {
                        cs->slot_installed.store(true, std::memory_order_release);
                    }
                }
                BatchCancelProxy(const BatchCancelProxy& o) noexcept
                    : st(o.st), cs(o.cs), wgen(o.wgen), is_slot_owner(false) {}
                BatchCancelProxy(BatchCancelProxy&& o) noexcept
                    : st(std::move(o.st)), cs(std::move(o.cs)), wgen(o.wgen),
                      is_slot_owner(std::exchange(o.is_slot_owner, false)) {}
                BatchCancelProxy& operator=(const BatchCancelProxy&) = delete;
                BatchCancelProxy& operator=(BatchCancelProxy&&) = delete;
                ~BatchCancelProxy() noexcept {
                    if (is_slot_owner && cs) {
                        cs->slot_installed.store(false, std::memory_order_release);
                    }
                }

                void operator()(::asio::cancellation_type_t type) const noexcept {
                    if (type == ::asio::cancellation_type::none || !cs) {
                        return;
                    }
                    // P1b-R3-B2: snapshot members into locals BEFORE publishing cancelled=true
                    // so `this` is never read after another thread can observe cancellation.
                    auto local_st = st;
                    auto local_cs = cs;
                    const uint64_t local_wgen = wgen;
                    local_cs->cancelled.store(true, std::memory_order_release);
                    auto strand_opt = local_st->copy_strand();
                    if (!strand_opt.has_value()) {
                        return;
                    }
                    try {
#if defined(SLUICE_ENABLE_TEST_HOOKS)
                        if (detail::test_cq_bridge_fail_next_cancel_post().exchange(
                                false, std::memory_order_acq_rel)) {
                            throw std::bad_alloc();
                        }
#endif
                        auto st_for_flag = local_st;
                        ::sluice::asio::detail::post_or_execute(*strand_opt, [st = std::move(local_st), wgen = local_wgen]() {
                            st->ever_armed_or_posted_.store(true, std::memory_order_seq_cst);
                            if (st->pending_batch_waiter_.has_value() &&
                                (*st->pending_batch_waiter_)->waiter_gen == wgen) {
                                auto waiter = std::move(*st->pending_batch_waiter_);
                                st->pending_batch_waiter_.reset();
                                st->pending_batch_waiter_active_.store(false, std::memory_order_seq_cst);
                                st->reconcile_pump_after_drain_on_strand(PumpCaller::external_pump, 0u);
                                PendingBatchWaiterBase::dispatch_error(
                                    std::move(waiter), ::sluice::asio::make_error_code(SLC_ERR_CANCELLED));
                            }
                        });
                        st_for_flag->ever_armed_or_posted_.store(true, std::memory_order_seq_cst);
                    } catch (...) {
                        // P2-M02: drain_on_strand() checks cancel_state->cancelled on next
                        // timer tick or trigger_pump() so the waiter is never stranded.
                    }
                }
            };
            slot.assign(BatchCancelProxy{st, cancel_state, wgen});
            slot_armed = true;
            slot_rb.active = true;
        }

        WaiterPtr waiter_ptr = st->batch_pools_->template alloc_waiter<WaiterImpl>(
            h_alloc,
            out_buf, wgen, slot_armed, cancel_state, std::move(pre_batch),
            std::move(tracked_ex), std::move(post_ex), std::move(op_guard),
            slot, h_alloc, std::forward<Handler>(handler));

        auto strand_opt = st->copy_strand();
        if (!strand_opt.has_value()) {
            slot_rb.active = false;
            PendingBatchWaiterBase::dispatch_error(
                std::move(waiter_ptr), ::sluice::asio::make_error_code(SLC_ERR_ENGINE_CLOSING));
            return;
        }

        struct RegisterClosure {
            using allocator_type = detail::TimerSlotAlloc<char, 2u, 512u>;

            std::shared_ptr<BridgeState> st;
            WaiterPtr waiter;
            allocator_type alloc;

            RegisterClosure(std::shared_ptr<BridgeState> s, WaiterPtr w, allocator_type a) noexcept
                : st(std::move(s)), waiter(std::move(w)), alloc(a) {}
            RegisterClosure(RegisterClosure&&) noexcept = default;
            RegisterClosure(const RegisterClosure&) = delete;
            RegisterClosure& operator=(const RegisterClosure&) = delete;
            RegisterClosure& operator=(RegisterClosure&&) = delete;

            ~RegisterClosure() noexcept {
                if (waiter && st &&
                    detail::tls_post_active_op() == static_cast<void*>(st.get()) &&
                    detail::tls_post_rollback_slot() != nullptr) {
                    *(detail::tls_post_rollback_slot()) = static_cast<void*>(st.get());
                }
            }

            allocator_type get_allocator() const noexcept { return alloc; }

            void operator()() {
                st->ever_armed_or_posted_.store(true, std::memory_order_seq_cst);
                // Step 1: check closing/stopped BEFORE touching CQ, undelivered_list_, drain, or timer!
                const BridgePhase ph = st->load_phase(std::memory_order_seq_cst);
                if (!st->allow_cq_access_.load(std::memory_order_acquire) ||
                    ph == BridgePhase::kStopped || ph == BridgePhase::kDestroying ||
                    ph == BridgePhase::kDestroyed) {
                    PendingBatchWaiterBase::dispatch_error(
                        std::move(waiter), ::sluice::asio::make_error_code(SLC_ERR_ENGINE_CLOSING));
                    return;
                }
                if (waiter->cancel_state && waiter->cancel_state->cancelled.load(std::memory_order_acquire)) {
                    PendingBatchWaiterBase::dispatch_error(
                        std::move(waiter), ::sluice::asio::make_error_code(SLC_ERR_CANCELLED));
                    return;
                }
                if (st->pending_batch_waiter_.has_value()) {
                    PendingBatchWaiterBase::dispatch_error(
                        std::move(waiter), ::sluice::asio::make_error_code(SLC_ERR_BUSY));
                    return;
                }

                // Step 2: check undelivered_list_ first (no L0 slc_cq_drain).
                StagedBatchPtr delivery_batch{nullptr, StagedBatchDeleter{st->batch_pools_}};
                {
                    std::lock_guard<std::mutex> lk(st->undelivered_mu_);
                    if (detail::StagedBatch* node_raw = st->undelivered_list_) {
                        const std::size_t rem = node_raw->count - node_raw->cursor;
                        if (rem <= waiter->pre_batch->cap) {
                            st->undelivered_list_ = node_raw->next;
                            StagedBatchPtr node = st->adopt_staged_node(node_raw);
                            node->next = nullptr;
                            const bool has_more = (st->undelivered_list_ != nullptr) || st->pending_more_;
                            if (has_more) {
                                node->drain_flags |= SLC_CQ_FLAG_MORE;
                            }
                            delivery_batch = std::move(node);
                        } else {
                            const std::size_t k = waiter->pre_batch->cap;
                            for (std::size_t i = 0u; i < k; ++i) {
                                waiter->pre_batch->events[i] = node_raw->events[node_raw->cursor + i];
                            }
                            waiter->pre_batch->cursor = 0u;
                            waiter->pre_batch->count = k;
                            waiter->pre_batch->drain_flags = SLC_CQ_FLAG_MORE;
                            node_raw->cursor += k;
                            delivery_batch = std::move(waiter->pre_batch);
                        }
                    }
                }
                if (delivery_batch) {
                    PendingBatchWaiterBase::dispatch_batch(
                        std::move(waiter), st, std::move(delivery_batch));
                    return;
                }

                // Step 3 (P2-B01): park waiter FIRST so slc_cq_drain NEVER runs without an active waiter!
                st->pending_batch_waiter_.emplace(std::move(waiter));
                st->pending_batch_waiter_active_.store(true, std::memory_order_seq_cst);
                st->wake_flag_.store(false, std::memory_order_seq_cst);
                st->drain_on_strand();
                if (!st->pending_batch_waiter_.has_value()) {
                    return; // Immediately satisfied and delivered!
                }

                // Step 4: still parked -> arm fallback_timer_ synchronously.
                auto strand_opt2 = st->copy_strand();
                if (!strand_opt2.has_value()) {
                    auto w = std::move(*st->pending_batch_waiter_);
                    st->pending_batch_waiter_.reset();
                    st->pending_batch_waiter_active_.store(false, std::memory_order_seq_cst);
                    PendingBatchWaiterBase::dispatch_error(
                        std::move(w), ::sluice::asio::make_error_code(SLC_ERR_ENGINE_CLOSING));
                    return;
                }
                WaiterPtr arm_fail_waiter{nullptr, WaiterDeleter{}};
                {
                    std::lock_guard<std::mutex> lk(st->timer_mu_);
                    if (!st->timer_armed_) {
                        try {
                            st->arm_timer_once_locked(*strand_opt2, /*is_initial_arm=*/true);
                        } catch (...) {
                            arm_fail_waiter = std::move(*st->pending_batch_waiter_);
                            st->pending_batch_waiter_.reset();
                            st->pending_batch_waiter_active_.store(false, std::memory_order_seq_cst);
                        }
                    }
                }
                if (arm_fail_waiter) {
                    // P1-R2-N01: deliver outside timer_mu_.
                    PendingBatchWaiterBase::dispatch_error(
                        std::move(arm_fail_waiter), ::sluice::asio::make_error_code(SLC_ERR_NO_MEM));
                    return;
                }
                if (st->wake_flag_.load(std::memory_order_seq_cst)) {
                    st->drain_on_strand();
                }
            }
        };

        auto reg_alloc = detail::TimerSlotAlloc<char, 2u, 512u>(&st->batch_pools_->register_post_pool, 0u);
        void* reg_rb = nullptr;
        {
            detail::ScopedPostRollback rb_scope(static_cast<void*>(st.get()), &reg_rb);
            ::sluice::asio::detail::post_or_execute(*strand_opt, RegisterClosure(st, std::move(waiter_ptr), reg_alloc));
        }
        if (reg_rb != nullptr) {
            throw ::asio::system_error(
                ::sluice::asio::make_error_code(SLC_ERR_INTERNAL),
                "sluice::asio::basic_cq_asio_bridge: bridge strand silently rejected batch wait post");
        }
        slot_rb.active = false;
        st->ever_armed_or_posted_.store(true, std::memory_order_seq_cst);
    }

    template <typename OutElem, typename ResultT>
    struct WaitBatchInitiation {
        std::shared_ptr<BridgeState> st;
        ::sluice::cxx::Span<OutElem> out_buf;

        template <typename Handler>
        void operator()(Handler&& handler) const {
            if (!st || st->mode_ != CqBridgeMode::batch_wait) {
                throw ::asio::system_error(::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG),
                                           "sluice::asio::basic_cq_asio_bridge: async_wait_batch requires valid batch_wait bridge");
            }
            using BoundEx = ::asio::associated_executor_t<std::decay_t<Handler>, detail::NoBoundExecutorTag>;
            if constexpr (!std::is_same_v<BoundEx, detail::NoBoundExecutorTag>) {
                auto assoc_ex = ::asio::get_associated_executor(handler, detail::NoBoundExecutorTag{});
                const auto dom = detail::classify_executor_domain(assoc_ex, nullptr, false);
                if (dom.rc != SLC_OK) {
                    throw ::asio::system_error(::sluice::asio::make_error_code(dom.rc),
                                               "sluice::asio::basic_cq_asio_bridge: invalid bound executor");
                }
                if (dom.is_sluice) {
                    using VerifiedEx = std::decay_t<decltype(detail::make_tracked_ex(
                        std::move(assoc_ex), std::declval<slc_engine_t>(), std::declval<bool*>()))>;
                    using PostEx = std::decay_t<decltype(
                        ::sluice::asio::detail::pre_resolve_post_ex(std::declval<const VerifiedEx&>()))>;
                    if constexpr (!std::is_nothrow_move_constructible_v<BoundEx> ||
                                  !std::is_nothrow_move_constructible_v<VerifiedEx> ||
                                  !std::is_nothrow_move_constructible_v<PostEx>) {
                        throw ::asio::system_error(::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG),
                                                   "sluice::asio: executor must be nothrow movable");
                    } else {
                        const slc_err_t trc = slc_engine_track_op_begin(dom.engine);
                        if (trc != SLC_OK) {
                            throw ::asio::system_error(::sluice::asio::make_error_code(trc),
                                                       "sluice::asio: target engine closing");
                        }
                        detail::TrackedOpGuard guard(dom.engine);
                        bool cloned = false;
                        VerifiedEx tex = detail::make_tracked_ex(std::move(assoc_ex), dom.engine, &cloned);
                        if (!detail::verify_tracked_sluice_work(tex, dom.engine, cloned)) {
                            guard.reset();
                            throw ::asio::system_error(::sluice::asio::make_error_code(SLC_ERR_ENGINE_CLOSING),
                                                       "sluice::asio: tracked work clone failed");
                        }
                        run_wait_batch<OutElem, ResultT>(
                            st, out_buf, std::forward<Handler>(handler), std::move(tex), std::move(guard));
                    }
                } else {
                    using VerifiedEx = std::decay_t<decltype(::sluice::asio::detail::prefer_tracked_or_identity(std::move(assoc_ex)))>;
                    using PostEx = std::decay_t<decltype(
                        ::sluice::asio::detail::pre_resolve_post_ex(std::declval<const VerifiedEx&>()))>;
                    if constexpr (!std::is_nothrow_move_constructible_v<BoundEx> ||
                                  !std::is_nothrow_move_constructible_v<VerifiedEx> ||
                                  !std::is_nothrow_move_constructible_v<PostEx>) {
                        throw ::asio::system_error(::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG),
                                                   "sluice::asio: executor must be nothrow movable");
                    } else {
                        VerifiedEx tex = ::sluice::asio::detail::prefer_tracked_or_identity(std::move(assoc_ex));
                        run_wait_batch<OutElem, ResultT>(
                            st, out_buf, std::forward<Handler>(handler), std::move(tex), detail::TrackedOpGuard{});
                    }
                }
            } else {
                auto ex_opt = st->copy_ex();
                if (!ex_opt.has_value()) {
                    throw ::asio::system_error(::sluice::asio::make_error_code(SLC_ERR_ENGINE_CLOSING),
                                               "sluice::asio::basic_cq_asio_bridge: bridge destroyed");
                }
                auto tex = ::sluice::asio::detail::prefer_tracked_or_identity(std::move(*ex_opt));
                run_wait_batch<OutElem, ResultT>(
                    st, out_buf, std::forward<Handler>(handler), std::move(tex), detail::TrackedOpGuard{});
            }
        }
    };

    template <typename OutElem, typename ResultT, typename VerifiedEx>
    struct OneShotBridgeBatchInitiation {
        std::shared_ptr<BridgeState> st;
        ::sluice::cxx::Span<OutElem> out_buf;
        detail::TrackedOpGuard pre_guard;
        VerifiedEx pre_tracked_ex;

        OneShotBridgeBatchInitiation(std::shared_ptr<BridgeState> s,
                                     ::sluice::cxx::Span<OutElem> buf,
                                     detail::TrackedOpGuard g,
                                     VerifiedEx tex)
            : st(std::move(s)),
              out_buf(buf),
              pre_guard(std::move(g)),
              pre_tracked_ex(std::move(tex)) {}

        OneShotBridgeBatchInitiation(const OneShotBridgeBatchInitiation&) = delete;
        OneShotBridgeBatchInitiation& operator=(const OneShotBridgeBatchInitiation&) = delete;
        OneShotBridgeBatchInitiation(OneShotBridgeBatchInitiation&&) = default;
        OneShotBridgeBatchInitiation& operator=(OneShotBridgeBatchInitiation&&) = default;

        template <typename Handler>
        void operator()(Handler&& handler) && {
            run_wait_batch<OutElem, ResultT>(
                std::move(st), out_buf, std::forward<Handler>(handler),
                std::move(pre_tracked_ex), std::move(pre_guard));
        }
    };

    template <typename OutElem, typename ResultT, typename CompletionToken>
    auto async_wait_batch_impl(::sluice::cxx::Span<OutElem> out_buf, CompletionToken&& token) {
        using Sig = void(std::error_code, ResultT);
#if defined(ASIO_HAS_CO_AWAIT)
        using InitRet = decltype(::asio::async_initiate<CompletionToken, Sig>(
            std::declval<WaitBatchInitiation<OutElem, ResultT>>(), token));
        if constexpr (detail::is_asio_awaitable<InitRet>::value) {
            slc_err_t pre_rc = SLC_OK;
            if (!state_ || state_->mode_ != CqBridgeMode::batch_wait) {
                pre_rc = SLC_ERR_INVALID_ARG;
            } else if (!state_->copy_ex().has_value()) {
                pre_rc = SLC_ERR_ENGINE_CLOSING;
            }
            auto st = state_;
            auto make_os = [st = std::move(st), out_buf](detail::TrackedOpGuard g, auto tex) {
                using VEx = std::decay_t<decltype(tex)>;
                return OneShotBridgeBatchInitiation<OutElem, ResultT, VEx>(
                    st, out_buf, std::move(g), std::move(tex));
            };
            // P2-B05 & P2-B06: pass NoBoundExecutorTag (no default-constructed executor_type,
            // and unbound coroutines resume on this_coro::executor).
            return detail::awaitable_ex_coro<InitRet, Sig>(
                pre_rc, nullptr, false, detail::NoBoundExecutorTag{},
                std::move(make_os), std::forward<CompletionToken>(token));
        } else {
            return ::asio::async_initiate<CompletionToken, Sig>(
                WaitBatchInitiation<OutElem, ResultT>{state_, out_buf}, token);
        }
#else
        return ::asio::async_initiate<CompletionToken, Sig>(
            WaitBatchInitiation<OutElem, ResultT>{state_, out_buf}, token);
#endif
    }

    template <bool DoFinalize, typename Handler, typename TrackedEx>
    static void run_close_and_quiesce(std::shared_ptr<BridgeState> st,
                                      Handler&& handler,
                                      TrackedEx tracked_ex,
                                      detail::TrackedOpGuard op_guard) {
        constexpr bool do_finalize = DoFinalize;
        using HandlerT = std::decay_t<Handler>;
        using HandlerAlloc = ::asio::associated_allocator_t<HandlerT>;
        auto h_alloc = ::asio::get_associated_allocator(handler);

        // Integ-M-01 + Integ-R3-B01 + integ-I-B01:
        // Pre-allocate close completion state BEFORE transitioning phase_ kOpen -> kDraining.
        // If allocation or strand post throws, phase_ stays kOpen and ever_armed_or_posted_ is
        // NOT set (p1b-R4-03). Once accepted, deliver_err uses two-level delivery on the SAME
        // target executor (HandlerAlloc -> std::allocator<void> fallback), both guarded against
        // silent execute() rejection; if both fail (double OOM / permanently rejecting executor),
        // records close_delivery_failures_ and safely releases resources without blocking threads
        // (see KNOWN_LIMITATIONS.md).
#if defined(SLUICE_ENABLE_TEST_HOOKS)
        if (detail::test_cq_bridge_fail_next_close_alloc().exchange(false, std::memory_order_acq_rel)) {
            throw std::bad_alloc();
        }
#endif
        struct CloseCompletionState {
            TrackedEx tex;
            detail::TrackedOpGuard guard;
            HandlerAlloc alloc;
            HandlerT h;
            CloseCompletionState(TrackedEx t, detail::TrackedOpGuard g,
                                 HandlerAlloc a, HandlerT fn)
                : tex(std::move(t)), guard(std::move(g)),
                  alloc(std::move(a)), h(std::move(fn)) {}
        };
        auto cstate = std::make_shared<CloseCompletionState>(
            std::move(tracked_ex), std::move(op_guard),
            std::move(h_alloc), std::forward<Handler>(handler));

        struct CloseDone {
            using allocator_type = detail::asio_post_alloc_t<HandlerAlloc>;
            std::shared_ptr<CloseCompletionState> cs;
            std::error_code ec;
            CloseDone(std::shared_ptr<CloseCompletionState> c, std::error_code e) noexcept
                : cs(std::move(c)), ec(e) {}
            CloseDone(CloseDone&&) noexcept = default;
            CloseDone(const CloseDone&) = delete;
            CloseDone& operator=(const CloseDone&) = delete;
            CloseDone& operator=(CloseDone&&) = delete;
            ~CloseDone() noexcept {
                if (cs &&
                    detail::tls_post_active_op() == static_cast<void*>(cs.get()) &&
                    detail::tls_post_rollback_slot() != nullptr) {
                    *(detail::tls_post_rollback_slot()) = static_cast<void*>(cs.get());
                }
            }
            allocator_type get_allocator() const noexcept { return detail::to_asio_post_alloc(cs->alloc); }
            void operator()() {
                auto local_cs = std::move(cs);
                auto ltex = std::move(local_cs->tex);
                auto lguard = std::move(local_cs->guard);
                auto lh = std::move(local_cs->h);
                local_cs.reset();
                std::move(lh)(ec);
                (void)ltex;
                (void)lguard;
            }
        };

        // integ-R6-B03: Immediate completions with no strand first-hop (!st, kDestroyed,
        // kDestroying, kStopped, !strand_opt) follow §8 immediate contract: propagate any
        // first-attempt post exception or synchronous silent rejection (SLC_ERR_INTERNAL)
        // directly to the caller without retrying or swallowing via noexcept pending delivery.
        auto deliver_immediate = [&](const std::error_code& ec) {
            void* rb = nullptr;
            {
                detail::ScopedPostRollback rb_scope(static_cast<void*>(cstate.get()), &rb);
#if defined(SLUICE_ENABLE_TEST_HOOKS)
                if (detail::consume_test_fail_next_op_post() ||
                    detail::consume_test_fail_close_delivery()) {
                    throw std::bad_alloc();
                }
#endif
                auto ex = cstate->tex;
                ::sluice::asio::detail::post_or_execute(std::move(ex), CloseDone{cstate, ec});
            }
            if (rb != nullptr) {
                throw ::asio::system_error(
                    ::sluice::asio::make_error_code(SLC_ERR_INTERNAL),
                    "sluice::asio::basic_cq_asio_bridge: target executor silently rejected immediate close post");
            }
            cstate.reset();
        };

        if (!st) {
            deliver_immediate(std::error_code{});
            return;
        }
        const BridgePhase ph0 = st->load_phase(std::memory_order_seq_cst);
        if (ph0 == BridgePhase::kDestroyed) {
            deliver_immediate(std::error_code{});
            return;
        }
        if (ph0 == BridgePhase::kDestroying) {
            deliver_immediate(::sluice::asio::make_error_code(SLC_ERR_BUSY));
            return;
        }
        if (ph0 == BridgePhase::kStopped) {
            if (do_finalize) {
                auto fst = finalize_destroy_state(st);
                deliver_immediate(fst.has_value() ? std::error_code{}
                                                  : ::sluice::asio::make_error_code(fst.error()));
            } else {
                deliver_immediate(std::error_code{});
            }
            return;
        }

        auto strand_opt = st->copy_strand();
        if (!strand_opt.has_value()) {
            deliver_immediate(std::error_code{});
            return;
        }

        auto deliver_err = [st, cstate = std::move(cstate)](const std::error_code& ec) mutable noexcept {
            if (!cstate) {
                return;
            }
            struct CloseDoneDefaultAlloc {
                using allocator_type = std::allocator<void>;
                std::shared_ptr<CloseCompletionState> cs;
                std::error_code ec;
                CloseDoneDefaultAlloc(std::shared_ptr<CloseCompletionState> c, std::error_code e) noexcept
                    : cs(std::move(c)), ec(e) {}
                CloseDoneDefaultAlloc(CloseDoneDefaultAlloc&&) noexcept = default;
                CloseDoneDefaultAlloc(const CloseDoneDefaultAlloc&) = delete;
                CloseDoneDefaultAlloc& operator=(const CloseDoneDefaultAlloc&) = delete;
                CloseDoneDefaultAlloc& operator=(CloseDoneDefaultAlloc&&) = delete;
                ~CloseDoneDefaultAlloc() noexcept {
                    if (cs &&
                        detail::tls_post_active_op() == static_cast<void*>(cs.get()) &&
                        detail::tls_post_rollback_slot() != nullptr) {
                        *(detail::tls_post_rollback_slot()) = static_cast<void*>(cs.get());
                    }
                }
                allocator_type get_allocator() const noexcept { return {}; }
                void operator()() {
                    auto local_cs = std::move(cs);
                    auto ltex = std::move(local_cs->tex);
                    auto lguard = std::move(local_cs->guard);
                    auto lh = std::move(local_cs->h);
                    local_cs.reset();
                    std::move(lh)(ec);
                    (void)ltex;
                    (void)lguard;
                }
            };

            void* rb1 = nullptr;
            bool posted = false;
            {
                detail::ScopedPostRollback rb_scope(static_cast<void*>(cstate.get()), &rb1);
                try {
#if defined(SLUICE_ENABLE_TEST_HOOKS)
                    if (detail::consume_test_fail_next_op_post() ||
                        detail::consume_test_fail_close_delivery()) {
                        throw std::bad_alloc();
                    }
#endif
                    auto ex = cstate->tex;
                    ::sluice::asio::detail::post_or_execute(std::move(ex), CloseDone{cstate, ec});
                    posted = true;
                } catch (...) {
                    posted = false;
                }
            }
            if (posted && rb1 == nullptr) {
                cstate.reset();
                return;
            }

            void* rb2 = nullptr;
            bool retry_posted = false;
            {
                detail::ScopedPostRollback rb_scope2(static_cast<void*>(cstate.get()), &rb2);
                try {
#if defined(SLUICE_ENABLE_TEST_HOOKS)
                    if (detail::consume_test_fail_close_delivery()) {
                        throw std::bad_alloc();
                    }
#endif
                    if constexpr (::asio::can_prefer_v<const TrackedEx&, ::asio::execution::allocator_t<void>>) {
                        auto ex_def = ::asio::prefer(cstate->tex, ::asio::execution::allocator);
                        ::sluice::asio::detail::post_or_execute(std::move(ex_def), CloseDoneDefaultAlloc{cstate, ec});
                    } else {
                        auto ex2 = cstate->tex;
                        ::sluice::asio::detail::post_or_execute(std::move(ex2), CloseDoneDefaultAlloc{cstate, ec});
                    }
                    retry_posted = true;
                } catch (...) {
                    retry_posted = false;
                }
            }
            if (!retry_posted || rb2 != nullptr) {
                if (st) {
                    st->close_delivery_failures_.fetch_add(1u, std::memory_order_relaxed);
                }
            }
            cstate.reset();
        };

        // P2-B02 + integ-B3: capture std::shared_ptr<BridgeState> st by value, NEVER raw `this`,
        // and guard first-hop strand post against silent execute() rejection.
        auto close_body = [st, deliver = std::move(deliver_err)]() mutable {
            st->ever_armed_or_posted_.store(true, std::memory_order_seq_cst);
            // Integ-R3-B01: commit kOpen -> kDraining once close is actually accepted on strand.
            (void)st->transition_open_to_draining();

            const BridgePhase ph = st->load_phase(std::memory_order_seq_cst);
            if (ph == BridgePhase::kDestroyed) {
                deliver(std::error_code{});
                return;
            }
            if (ph == BridgePhase::kDestroying) {
                deliver(::sluice::asio::make_error_code(SLC_ERR_BUSY));
                return;
            }
            if (ph == BridgePhase::kStopped) {
                if (do_finalize) {
                    auto fst = finalize_destroy_state(st);
                    deliver(fst.has_value() ? std::error_code{}
                                            : ::sluice::asio::make_error_code(fst.error()));
                } else {
                    deliver(std::error_code{});
                }
                return;
            }

            // Step 1: drain op_dispatch or check batch_wait active waiter / undelivered / pending_more_.
            if (st->mode_ == CqBridgeMode::op_dispatch) {
                st->drain_on_strand();
                st->reconcile_pump_after_drain_on_strand(PumpCaller::external_pump, 0u);
            } else {
                if (st->pending_batch_waiter_.has_value()) {
                    st->drain_on_strand();
                }
                // p1b-R4-02 + SLUICE_1.9 exact quiesce:
                // - Always honor undelivered_count_.
                // - For non-finalizing quiesce (!do_finalize), check pending_more_ and cq_wake_dirty_
                //   (never pre-cleared before slc_cq_drain). External L0 bindings attached via native_cq()
                //   are verified exactly by slc_cq_close_and_quiesce() in Step 5.
                if (st->undelivered_count_.load(std::memory_order_seq_cst) > 0u ||
                    (!do_finalize && (st->pending_more_ ||
                                      st->cq_wake_dirty_.load(std::memory_order_seq_cst)))) {
                    deliver(::sluice::asio::make_error_code(SLC_ERR_BUSY));
                    return;
                }
            }

            // Step 2: check all counters == 0.
            if (st->admitting_calls_.load(std::memory_order_seq_cst) > 0u ||
                st->bound_ops_.load(std::memory_order_seq_cst) > 0u ||
                st->undelivered_count_.load(std::memory_order_seq_cst) > 0u) {
                deliver(::sluice::asio::make_error_code(SLC_ERR_BUSY));
                return;
            }

            slc_cq_t cq_h = st->cq_.load(std::memory_order_acquire);

            // Step 3: pre-close drain probe (op_dispatch only; batch_wait NEVER drains without waiter: P2-B01).
            auto probe_op_dispatch = [&]() -> slc_err_t {
                std::array<slc_cq_event_t, detail::kMaxDispatchBatch> evs{};
                uint32_t fl = 0u;
                st->cq_drain_calls_.fetch_add(1u, std::memory_order_relaxed);
                const std::size_t n = slc_cq_drain(cq_h, evs.data(), st->dispatch_batch_size_, &fl);
                for (std::size_t i = 0u; i < n; ++i) {
                    auto* hdr = static_cast<detail::CqOpHeader*>(evs[i].user_ctx);
                    if (hdr != nullptr && hdr->complete_fn != nullptr) {
                        hdr->complete_fn(hdr, evs[i]);
                    }
                }
                if (n > 0u || (fl & (SLC_CQ_FLAG_MORE | SLC_CQ_FLAG_TRANSIENT_EMPTY)) != 0u) {
                    return SLC_ERR_BUSY;
                }
                return SLC_OK;
            };

            if (st->mode_ == CqBridgeMode::op_dispatch) {
                const slc_err_t pre_probe_rc = probe_op_dispatch();
                if (pre_probe_rc != SLC_OK) {
                    deliver(::sluice::asio::make_error_code(pre_probe_rc));
                    return;
                }
            } else {
                // Step 4: complete any pending batch waiter on empty queue with ENGINE_CLOSING.
                if (st->pending_batch_waiter_.has_value()) {
                    auto waiter = std::move(*st->pending_batch_waiter_);
                    st->pending_batch_waiter_.reset();
                    st->pending_batch_waiter_active_.store(false, std::memory_order_seq_cst);
                    PendingBatchWaiterBase::dispatch_error(
                        std::move(waiter), ::sluice::asio::make_error_code(SLC_ERR_ENGINE_CLOSING));
                }
            }

            // Step 5: slc_cq_close (or SLUICE_1.9 exact slc_cq_close_and_quiesce when native_cq exposed).
            const bool native_exposed = st->is_native_cq_exposed(std::memory_order_seq_cst);
            slc_err_t close_rc = SLC_OK;
            if constexpr (!DoFinalize) {
#if defined(SLC_ABI_VERSION_1_9)
                close_rc = native_exposed
                    ? slc_cq_close_and_quiesce(cq_h, nullptr)
                    : slc_cq_close(cq_h);
#else
                close_rc = native_exposed
                    ? SLC_ERR_BUSY
                    : slc_cq_close(cq_h);
#endif
            } else {
                close_rc = slc_cq_close(cq_h);
            }
            if (close_rc != SLC_OK) {
                deliver(::sluice::asio::make_error_code(close_rc));
                return;
            }

            // Step 6: post-close verification.
            if (st->mode_ == CqBridgeMode::op_dispatch) {
                const slc_err_t post_probe_rc = probe_op_dispatch();
                if (post_probe_rc != SLC_OK) {
                    deliver(::sluice::asio::make_error_code(post_probe_rc));
                    return;
                }
            } else if (!do_finalize && (st->pending_more_ ||
                                        st->cq_wake_dirty_.load(std::memory_order_seq_cst))) {
                deliver(::sluice::asio::make_error_code(SLC_ERR_BUSY));
                return;
            }

            // Step 7:
            // - Finalizing close (do_finalize): NEVER publish kStopped before slc_cq_destroy()
            //   succeeds (integ-B2). Transition kDraining -> kDestroying -> (kDestroyed | kDraining).
            // - Non-finalizing close (!do_finalize): linearize kDraining -> kStopped in a SINGLE
            //   atomic CAS on phase_word_ (preserving kExposedBit if exact quiesce succeeded above).
            if (do_finalize) {
                auto fst = finalize_destroy_state(st, /*allow_from_draining=*/true);
                deliver(fst.has_value() ? std::error_code{}
                                        : ::sluice::asio::make_error_code(fst.error()));
                return;
            }

#if defined(SLUICE_ENABLE_TEST_HOOKS)
            if (auto hook = detail::test_cq_bridge_before_stop_cas_hook().exchange(
                    nullptr, std::memory_order_acq_rel)) {
                hook();
            }
#endif
            uint8_t exp_stop = BridgeState::pack_phase(BridgePhase::kDraining, native_exposed);
            const uint8_t dst_stop = BridgeState::pack_phase(BridgePhase::kStopped, native_exposed);
            if (!st->phase_word_.compare_exchange_strong(
                    exp_stop, dst_stop, std::memory_order_seq_cst)) {
                const BridgePhase actual = BridgeState::phase_of(exp_stop);
                if (actual == BridgePhase::kStopped || actual == BridgePhase::kDestroyed) {
                    deliver(std::error_code{});
                } else {
                    // Concurrent native_cq()/cq_ref() won the CAS (set kExposedBit), or
                    // another destroy is active: stay kDraining and report BUSY.
                    deliver(::sluice::asio::make_error_code(SLC_ERR_BUSY));
                }
                return;
            }

            {
                std::lock_guard<std::mutex> lk(st->timer_mu_);
                st->disarm_to_healthy_idle_locked();
                st->fallback_timer_.reset();
            }
            st->allow_cq_access_.store(false, std::memory_order_seq_cst);
            deliver(std::error_code{});
        };

        using BodyT = decltype(close_body);
        struct CloseHopClosure {
            void* tag = nullptr;
            BodyT body;
            bool armed = true;

            CloseHopClosure(void* t, BodyT b) noexcept
                : tag(t), body(std::move(b)), armed(true) {}
            CloseHopClosure(CloseHopClosure&& o) noexcept
                : tag(o.tag), body(std::move(o.body)), armed(std::exchange(o.armed, false)) {}
            CloseHopClosure(const CloseHopClosure&) = delete;
            CloseHopClosure& operator=(const CloseHopClosure&) = delete;
            CloseHopClosure& operator=(CloseHopClosure&&) = delete;
            ~CloseHopClosure() noexcept {
                if (armed && tag != nullptr &&
                    detail::tls_post_active_op() == tag &&
                    detail::tls_post_rollback_slot() != nullptr) {
                    *(detail::tls_post_rollback_slot()) = tag;
                }
            }
            void operator()() {
                armed = false;
                body();
            }
        };

        void* hop_rb = nullptr;
        {
            detail::ScopedPostRollback hop_scope(static_cast<void*>(st.get()), &hop_rb);
            ::sluice::asio::detail::post_or_execute(*strand_opt, CloseHopClosure(static_cast<void*>(st.get()), std::move(close_body)));
        }
        if (hop_rb != nullptr) {
            // integ-B3: bridge strand silently rejected close first-hop post -> do NOT mark
            // ever_armed_or_posted_ or transition kOpen -> kDraining.
            throw ::asio::system_error(
                ::sluice::asio::make_error_code(SLC_ERR_INTERNAL),
                "sluice::asio::basic_cq_asio_bridge: bridge strand silently rejected close post");
        }
        // p1b-R4-03 + Integ-R3-B01: set ever_armed_or_posted_ and kOpen -> kDraining ONLY AFTER
        // strand post succeeds and is accepted.
        st->ever_armed_or_posted_.store(true, std::memory_order_seq_cst);
        (void)st->transition_open_to_draining();
    }

    template <bool DoFinalize>
    struct CloseQuiesceInitiation {
        std::shared_ptr<BridgeState> st;

        template <typename Handler>
        void operator()(Handler&& handler) const {
            using BoundEx = ::asio::associated_executor_t<std::decay_t<Handler>, detail::NoBoundExecutorTag>;
            if constexpr (!std::is_same_v<BoundEx, detail::NoBoundExecutorTag>) {
                auto assoc_ex = ::asio::get_associated_executor(handler, detail::NoBoundExecutorTag{});
                const auto dom = detail::classify_executor_domain(assoc_ex, nullptr, false);
                if (dom.rc != SLC_OK) {
                    throw ::asio::system_error(::sluice::asio::make_error_code(dom.rc),
                                               "sluice::asio::basic_cq_asio_bridge: invalid bound executor");
                }
                if (dom.is_sluice) {
                    using VerifiedEx = std::decay_t<decltype(detail::make_tracked_ex(
                        std::move(assoc_ex), std::declval<slc_engine_t>(), std::declval<bool*>()))>;
                    if constexpr (!std::is_nothrow_move_constructible_v<BoundEx> ||
                                  !std::is_nothrow_move_constructible_v<VerifiedEx>) {
                        throw ::asio::system_error(::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG),
                                                   "sluice::asio: executor must be nothrow movable");
                    } else {
                        const slc_err_t trc = slc_engine_track_op_begin(dom.engine);
                        if (trc != SLC_OK) {
                            throw ::asio::system_error(::sluice::asio::make_error_code(trc),
                                                       "sluice::asio: target engine closing");
                        }
                        detail::TrackedOpGuard guard(dom.engine);
                        bool cloned = false;
                        VerifiedEx tex = detail::make_tracked_ex(std::move(assoc_ex), dom.engine, &cloned);
                        if (!detail::verify_tracked_sluice_work(tex, dom.engine, cloned)) {
                            guard.reset();
                            throw ::asio::system_error(::sluice::asio::make_error_code(SLC_ERR_ENGINE_CLOSING),
                                                       "sluice::asio: tracked work clone failed");
                        }
                        run_close_and_quiesce<DoFinalize>(
                            st, std::forward<Handler>(handler), std::move(tex), std::move(guard));
                    }
                } else {
                    using VerifiedEx = std::decay_t<decltype(::sluice::asio::detail::prefer_tracked_or_identity(std::move(assoc_ex)))>;
                    if constexpr (!std::is_nothrow_move_constructible_v<BoundEx> ||
                                  !std::is_nothrow_move_constructible_v<VerifiedEx>) {
                        throw ::asio::system_error(::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG),
                                                   "sluice::asio: executor must be nothrow movable");
                    } else {
                        VerifiedEx tex = ::sluice::asio::detail::prefer_tracked_or_identity(std::move(assoc_ex));
                        run_close_and_quiesce<DoFinalize>(
                            st, std::forward<Handler>(handler), std::move(tex), detail::TrackedOpGuard{});
                    }
                }
            } else {
                // integ-B4: NEVER implicitly fall back to Asio's system thread-pool executor.
                // If neither a live bridge executor nor a bound caller executor is available,
                // fail explicitly at initiation.
                if (!st) {
                    throw ::asio::system_error(
                        ::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG),
                        "sluice::asio::basic_cq_asio_bridge: async_close_and_quiesce/async_shutdown on empty bridge requires a bound executor");
                }
                auto ex_opt = st->copy_ex();
                if (!ex_opt.has_value()) {
                    throw ::asio::system_error(
                        ::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG),
                        "sluice::asio::basic_cq_asio_bridge: async_close_and_quiesce/async_shutdown on destroyed bridge requires a bound executor");
                }
                auto tex = ::sluice::asio::detail::prefer_tracked_or_identity(std::move(*ex_opt));
                run_close_and_quiesce<DoFinalize>(
                    st, std::forward<Handler>(handler), std::move(tex), detail::TrackedOpGuard{});
            }
        }
    };

    template <bool DoFinalize, typename VerifiedEx>
    struct OneShotBridgeCloseInitiation {
        std::shared_ptr<BridgeState> st;
        detail::TrackedOpGuard pre_guard;
        VerifiedEx pre_tracked_ex;

        OneShotBridgeCloseInitiation(std::shared_ptr<BridgeState> s,
                                     detail::TrackedOpGuard g,
                                     VerifiedEx tex)
            : st(std::move(s)),
              pre_guard(std::move(g)),
              pre_tracked_ex(std::move(tex)) {}

        OneShotBridgeCloseInitiation(const OneShotBridgeCloseInitiation&) = delete;
        OneShotBridgeCloseInitiation& operator=(const OneShotBridgeCloseInitiation&) = delete;
        OneShotBridgeCloseInitiation(OneShotBridgeCloseInitiation&&) = default;
        OneShotBridgeCloseInitiation& operator=(OneShotBridgeCloseInitiation&&) = default;

        template <typename Handler>
        void operator()(Handler&& handler) && {
            run_close_and_quiesce<DoFinalize>(
                std::move(st), std::forward<Handler>(handler),
                std::move(pre_tracked_ex), std::move(pre_guard));
        }
    };

    template <bool DoFinalize, typename CompletionToken>
    auto async_close_and_quiesce_impl(CompletionToken&& token) {
        using Sig = void(std::error_code);
#if defined(ASIO_HAS_CO_AWAIT)
        using InitRet = decltype(::asio::async_initiate<CompletionToken, Sig>(
            std::declval<CloseQuiesceInitiation<DoFinalize>>(), token));
        if constexpr (detail::is_asio_awaitable<InitRet>::value) {
            auto st = state_;
            auto make_os = [st = std::move(st)](detail::TrackedOpGuard g, auto tex) {
                using VEx = std::decay_t<decltype(tex)>;
                return OneShotBridgeCloseInitiation<DoFinalize, VEx>(
                    st, std::move(g), std::move(tex));
            };
            // P2-B02, P2-B05, P2-B06: pass shared_ptr<BridgeState> + NoBoundExecutorTag.
            return detail::awaitable_ex_coro<InitRet, Sig>(
                SLC_OK, nullptr, false, detail::NoBoundExecutorTag{},
                std::move(make_os), std::forward<CompletionToken>(token));
        } else {
            return ::asio::async_initiate<CompletionToken, Sig>(
                CloseQuiesceInitiation<DoFinalize>{state_}, token);
        }
#else
        return ::asio::async_initiate<CompletionToken, Sig>(
            CloseQuiesceInitiation<DoFinalize>{state_}, token);
#endif
    }
};

template <typename Executor>
inline void basic_cq_asio_bridge<Executor>::StagedBatchDeleter::operator()(
    detail::StagedBatch* p) const noexcept {
    if (p == nullptr) {
        return;
    }
    if (pools != nullptr) {
        pools->free_staged_batch(p);
    } else {
        delete p;
    }
}

template <typename Executor>
inline void basic_cq_asio_bridge<Executor>::WaiterDeleter::operator()(
    PendingBatchWaiterBase* p) const noexcept {
    if (p == nullptr) {
        return;
    }
    if (custom_destroy_fn != nullptr) {
        custom_destroy_fn(p);
        return;
    }
    p->~PendingBatchWaiterBase();
    if (pools != nullptr) {
        pools->waiter_pool.deallocate(p, bytes, align);
    } else {
        ::operator delete(p, std::align_val_t{align});
    }
}

using CqAsioBridge = basic_cq_asio_bridge<::asio::io_context::executor_type>;

[[nodiscard]] inline ::sluice::cxx::Expected<CqAsioBridge, ::sluice::cxx::Error>
make_cq_bridge(::asio::io_context& ioc, CqBridgeConfig cfg = {}) {
    return CqAsioBridge::create(ioc.get_executor(), cfg);
}

template <typename Executor,
          typename = typename std::enable_if<detail::is_supported_bridge_executor<Executor>::value>::type>
[[nodiscard]] inline ::sluice::cxx::Expected<basic_cq_asio_bridge<Executor>, ::sluice::cxx::Error>
make_cq_bridge(Executor ex, CqBridgeConfig cfg = {}) {
    return basic_cq_asio_bridge<Executor>::create(std::move(ex), cfg);
}


} // namespace asio
} // namespace sluice

#endif // SLUICE_ASIO_CQ_BRIDGE_HPP
