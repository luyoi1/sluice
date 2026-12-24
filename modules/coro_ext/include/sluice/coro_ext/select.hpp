#ifndef SLUICE_CORO_EXT_SELECT_HPP
#define SLUICE_CORO_EXT_SELECT_HPP

#include <atomic>
#include <cassert>
#include <coroutine>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <new>
#include <tuple>
#include <type_traits>
#include <utility>

#include <sluice/coro_ext/channel.hpp>
#include <sluice/coro_ext/detail.hpp>
#include <sluice/coro_ext/watch.hpp>
#include <sluice/cxx/coro.hpp>

namespace sluice {
namespace coro_ext {

enum class SelectPolicy : uint8_t {
    biased      = 0u, // Strict left-to-right declaration order (deterministic priority)
    round_robin = 1u, // Rotating start offset (starvation-free fairness across repeated loops)
};

// Optional caller-owned per-coroutine cursor for deterministic round-robin fairness
// without sharing state across coroutines.
struct SelectCursor {
    uint32_t value = 0u;
};

// ============================================================================
// Extensibility Hook: SelectContext & SelectBranchTraits<Branch>
// ============================================================================

struct SelectContext {
    std::atomic<uint32_t>* winner     = nullptr;
    uint32_t               branch_idx = 0u;
    void (*on_won)(void* select_ptr, uint32_t branch_idx) noexcept  = nullptr;
    void (*on_lost)(void* select_ptr, uint32_t branch_idx) noexcept = nullptr;
    void*                  select_ptr = nullptr;

    [[nodiscard]] bool try_claim_win() const noexcept {
        uint32_t expected = detail::kSelectUnclaimed;
        return winner->compare_exchange_strong(
            expected,
            branch_idx,
            std::memory_order_acq_rel,
            std::memory_order_acquire);
    }

    [[nodiscard]] bool is_already_claimed() const noexcept {
        return winner->load(std::memory_order_acquire) != detail::kSelectUnclaimed;
    }

    void notify_won() const noexcept  { on_won(select_ptr, branch_idx); }
    void notify_lost() const noexcept { on_lost(select_ptr, branch_idx); }
};

template <typename Branch, typename Enable = void>
struct SelectBranchTraits;

// ============================================================================
// Discriminated Result Union: SelectResult<ResultTs...> (ZERO <variant>)
// ============================================================================

namespace detail {

template <typename... Ts>
struct SelectMaxSize;

template <>
struct SelectMaxSize<> {
    static constexpr std::size_t value = 1u;
};

template <typename T, typename... Rest>
struct SelectMaxSize<T, Rest...> {
    static constexpr std::size_t kRest = SelectMaxSize<Rest...>::value;
    static constexpr std::size_t value = (sizeof(T) > kRest) ? sizeof(T) : kRest;
};

template <typename... Ts>
struct SelectMaxAlign;

template <>
struct SelectMaxAlign<> {
    static constexpr std::size_t value = 1u;
};

template <typename T, typename... Rest>
struct SelectMaxAlign<T, Rest...> {
    static constexpr std::size_t kRest = SelectMaxAlign<Rest...>::value;
    static constexpr std::size_t value = (alignof(T) > kRest) ? alignof(T) : kRest;
};

template <typename T>
inline void destroy_in_storage(void* p) noexcept {
    std::launder(static_cast<T*>(p))->~T();
}

template <typename T>
inline void move_construct_in_storage(void* dst, void* src) noexcept {
    ::new (dst) T(std::move(*std::launder(static_cast<T*>(src))));
}

template <std::size_t I, typename... Ts>
using SelectNthType = std::tuple_element_t<I, std::tuple<Ts...>>;

template <typename ResumeTarget, typename... Branches>
class SelectAwaiter;

template <typename Visitor, typename ResultTuple, typename IndexSeq>
struct SelectVisitNoexceptLValue;

template <typename Visitor, typename... Ts, std::size_t... Is>
struct SelectVisitNoexceptLValue<Visitor, std::tuple<Ts...>, std::index_sequence<Is...>>
    : std::bool_constant<
          (std::is_nothrow_invocable_v<Visitor,
                                       std::integral_constant<std::size_t, Is>,
                                       Ts&> && ...)> {};

template <typename Visitor, typename ResultTuple, typename IndexSeq>
struct SelectVisitNoexceptRValue;

template <typename Visitor, typename... Ts, std::size_t... Is>
struct SelectVisitNoexceptRValue<Visitor, std::tuple<Ts...>, std::index_sequence<Is...>>
    : std::bool_constant<
          (std::is_nothrow_invocable_v<Visitor,
                                       std::integral_constant<std::size_t, Is>,
                                       Ts&&> && ...)> {};

struct SelectResultAccess;

} // namespace detail

template <typename... ResultTs>
class [[nodiscard]] SelectResult {
    static_assert(sizeof...(ResultTs) >= 1u, "SelectResult requires at least one branch result type");
    static_assert(((std::is_nothrow_move_constructible_v<ResultTs> &&
                    std::is_nothrow_destructible_v<ResultTs>) && ...),
                  "SelectResult branch result types must be nothrow move-constructible and destructible");

    static constexpr std::size_t kMaxSize  = detail::SelectMaxSize<ResultTs...>::value;
    static constexpr std::size_t kMaxAlign = detail::SelectMaxAlign<ResultTs...>::value;

    static_assert(kMaxAlign <= ::sluice::cxx::coro::kMaxFrameAlignment,
                  "SelectResult alignment exceeds kMaxFrameAlignment (64B)");

    template <typename Target, typename... Bs>
    friend class detail::SelectAwaiter;

    friend struct detail::SelectResultAccess;

public:
    static constexpr std::size_t kBranchCount = sizeof...(ResultTs);
    static constexpr std::size_t kErrorIndex  = static_cast<std::size_t>(-1);

    SelectResult() noexcept = default;
    SelectResult(const SelectResult&) = delete;
    SelectResult& operator=(const SelectResult&) = delete;

    SelectResult(SelectResult&& other) noexcept
        : index_(other.index_), error_(other.error_) {
        if (other.index_ != kErrorIndex) {
            move_construct_from(other, std::make_index_sequence<kBranchCount>{});
            other.destroy_active(std::make_index_sequence<kBranchCount>{});
            other.index_ = kErrorIndex;
        }
    }

    SelectResult& operator=(SelectResult&& other) noexcept {
        if (this != &other) {
            destroy_active(std::make_index_sequence<kBranchCount>{});
            index_ = other.index_;
            error_ = other.error_;
            if (other.index_ != kErrorIndex) {
                move_construct_from(other, std::make_index_sequence<kBranchCount>{});
                other.destroy_active(std::make_index_sequence<kBranchCount>{});
                other.index_ = kErrorIndex;
            }
        }
        return *this;
    }

    ~SelectResult() noexcept {
        destroy_active(std::make_index_sequence<kBranchCount>{});
    }

    [[nodiscard]] constexpr std::size_t index() const noexcept { return index_; }
    [[nodiscard]] constexpr bool has_winner() const noexcept { return index_ != kErrorIndex; }
    [[nodiscard]] constexpr explicit operator bool() const noexcept { return has_winner(); }

    template <std::size_t I>
    [[nodiscard]] constexpr bool is() const noexcept {
        static_assert(I < kBranchCount, "SelectResult::is index out of range");
        return index_ == I;
    }

    template <std::size_t I>
    [[nodiscard]] detail::SelectNthType<I, ResultTs...>& get() & noexcept {
        static_assert(I < kBranchCount, "SelectResult::get index out of range");
        assert(index_ == I && "SelectResult::get index mismatch");
        using T = detail::SelectNthType<I, ResultTs...>;
        return *std::launder(reinterpret_cast<T*>(storage_));
    }

    template <std::size_t I>
    [[nodiscard]] const detail::SelectNthType<I, ResultTs...>& get() const& noexcept {
        static_assert(I < kBranchCount, "SelectResult::get index out of range");
        assert(index_ == I && "SelectResult::get index mismatch");
        using T = detail::SelectNthType<I, ResultTs...>;
        return *std::launder(reinterpret_cast<const T*>(storage_));
    }

    template <std::size_t I>
    [[nodiscard]] detail::SelectNthType<I, ResultTs...>&& get() && noexcept {
        static_assert(I < kBranchCount, "SelectResult::get index out of range");
        assert(index_ == I && "SelectResult::get index mismatch");
        using T = detail::SelectNthType<I, ResultTs...>;
        return std::move(*std::launder(reinterpret_cast<T*>(storage_)));
    }

    [[nodiscard]] constexpr ::sluice::cxx::Error error() const noexcept {
        return ::sluice::cxx::from_raw_error(error_);
    }

    template <typename Visitor>
    void visit(Visitor&& vis) & noexcept(
        detail::SelectVisitNoexceptLValue<
            Visitor&&,
            std::tuple<ResultTs...>,
            std::make_index_sequence<kBranchCount>>::value) {
        visit_lvalue(std::forward<Visitor>(vis), std::make_index_sequence<kBranchCount>{});
    }

    template <typename Visitor>
    void visit(Visitor&& vis) && noexcept(
        detail::SelectVisitNoexceptRValue<
            Visitor&&,
            std::tuple<ResultTs...>,
            std::make_index_sequence<kBranchCount>>::value) {
        visit_rvalue(std::forward<Visitor>(vis), std::make_index_sequence<kBranchCount>{});
    }

    template <typename I>
    static constexpr std::size_t branch_index() noexcept {
        return I::value;
    }

private:
    template <std::size_t I, typename... Args>
    void emplace_result(Args&&... args) noexcept {
        static_assert(I < kBranchCount);
        using T = detail::SelectNthType<I, ResultTs...>;
        destroy_active(std::make_index_sequence<kBranchCount>{});
        ::new (static_cast<void*>(storage_)) T(std::forward<Args>(args)...);
        index_ = I;
        error_ = SLC_OK;
    }

    void set_error(slc_err_t ec) noexcept {
        destroy_active(std::make_index_sequence<kBranchCount>{});
        index_ = kErrorIndex;
        error_ = ec;
    }

    template <std::size_t... Is>
    void move_construct_from(SelectResult& other, std::index_sequence<Is...>) noexcept {
        const bool matched =
            ((other.index_ == Is
                  ? (detail::move_construct_in_storage<detail::SelectNthType<Is, ResultTs...>>(
                         static_cast<void*>(storage_), static_cast<void*>(other.storage_)),
                     true)
                  : false) || ...);
        (void)matched;
    }

    template <std::size_t... Is>
    void destroy_active(std::index_sequence<Is...>) noexcept {
        if (index_ == kErrorIndex) {
            return;
        }
        const bool matched =
            ((index_ == Is
                  ? (detail::destroy_in_storage<detail::SelectNthType<Is, ResultTs...>>(
                         static_cast<void*>(storage_)),
                     true)
                  : false) || ...);
        (void)matched;
        index_ = kErrorIndex;
    }

    template <typename Visitor, std::size_t... Is>
    void visit_lvalue(Visitor&& vis, std::index_sequence<Is...>) noexcept(
        (std::is_nothrow_invocable_v<Visitor&&,
                                      std::integral_constant<std::size_t, Is>,
                                      detail::SelectNthType<Is, ResultTs...>&> && ...)) {
        if (index_ == kErrorIndex) {
            return;
        }
        const bool matched =
            ((index_ == Is
                  ? (static_cast<void>(std::forward<Visitor>(vis)(
                         std::integral_constant<std::size_t, Is>{},
                         *std::launder(reinterpret_cast<detail::SelectNthType<Is, ResultTs...>*>(
                             storage_)))),
                     true)
                  : false) || ...);
        (void)matched;
    }

    template <typename Visitor, std::size_t... Is>
    void visit_rvalue(Visitor&& vis, std::index_sequence<Is...>) noexcept(
        (std::is_nothrow_invocable_v<Visitor&&,
                                      std::integral_constant<std::size_t, Is>,
                                      detail::SelectNthType<Is, ResultTs...>&&> && ...)) {
        if (index_ == kErrorIndex) {
            return;
        }
        const bool matched =
            ((index_ == Is
                  ? (static_cast<void>(std::forward<Visitor>(vis)(
                         std::integral_constant<std::size_t, Is>{},
                         std::move(*std::launder(
                             reinterpret_cast<detail::SelectNthType<Is, ResultTs...>*>(
                                 storage_))))),
                     true)
                  : false) || ...);
        (void)matched;
    }

    alignas(kMaxAlign) unsigned char storage_[kMaxSize]{};
    std::size_t index_ = kErrorIndex;
    slc_err_t   error_ = SLC_OK;
};

namespace detail {

struct SelectResultAccess {
    template <std::size_t I, typename... ResultTs, typename... Args>
    static void emplace_result(SelectResult<ResultTs...>& r, Args&&... args) noexcept {
        r.template emplace_result<I>(std::forward<Args>(args)...);
    }

    template <typename... ResultTs>
    static void set_error(SelectResult<ResultTs...>& r, slc_err_t ec) noexcept {
        r.set_error(ec);
    }
};

} // namespace detail

// ============================================================================
// Built-in Branch Descriptors
// ============================================================================

template <typename T, std::size_t Capacity>
struct ChannelRecvBranch {
    AsyncChannel<T, Capacity>* channel = nullptr;
};

template <typename T, std::size_t Capacity>
struct ChannelSendBranch {
    AsyncChannel<T, Capacity>* channel = nullptr;
    detail::SlotStorage<T>     slot{};

    ChannelSendBranch(AsyncChannel<T, Capacity>* ch, T&& item) noexcept : channel(ch) {
        slot.emplace(std::move(item));
    }

    template <bool Copy = std::is_nothrow_copy_constructible_v<T>,
              std::enable_if_t<Copy, int> = 0>
    ChannelSendBranch(AsyncChannel<T, Capacity>* ch, const T& item) noexcept : channel(ch) {
        slot.emplace(item);
    }

    ChannelSendBranch(const ChannelSendBranch&) = delete;
    ChannelSendBranch& operator=(const ChannelSendBranch&) = delete;

    ChannelSendBranch(ChannelSendBranch&& other) noexcept : channel(other.channel) {
        if (other.slot.has_value()) {
            slot.emplace(other.slot.take());
        }
    }

    ChannelSendBranch& operator=(ChannelSendBranch&&) = delete;
};

template <typename T, std::size_t Capacity>
struct ChannelSendRefBranch {
    AsyncChannel<T, Capacity>* channel  = nullptr;
    T*                         item_ptr = nullptr;
};

template <typename Backend>
struct TimerAfterBranch {
    detail::ExtTimerBackendHolder<Backend> backend;
    uint64_t                               delay_ms = 0u;

    TimerAfterBranch(Backend& b, uint64_t ms) noexcept : backend(b), delay_ms(ms) {}
};

template <>
struct TimerAfterBranch<::sluice::cxx::EngineRef> {
    detail::ExtTimerBackendHolder<::sluice::cxx::EngineRef> backend;
    uint64_t                                                delay_ms = 0u;

    TimerAfterBranch(::sluice::cxx::EngineRef eng, uint64_t ms) noexcept
        : backend(eng), delay_ms(ms) {}
};

struct OnCancelBranch {
    ::sluice::cxx::coro::CancelToken token{};
};

template <typename T>
struct WatchChangedBranch {
    WatchReceiver<T>* rx = nullptr;
};

struct SelectDefaultBranch {};

// --- Branch Factory Functions ---

template <typename T, std::size_t Capacity>
[[nodiscard]] constexpr ChannelRecvBranch<T, Capacity>
channel_recv(AsyncChannel<T, Capacity>& ch) noexcept {
    return ChannelRecvBranch<T, Capacity>{&ch};
}

template <typename T, std::size_t Capacity>
[[nodiscard]] ChannelSendBranch<T, Capacity>
channel_send(AsyncChannel<T, Capacity>& ch, T&& item) noexcept {
    return ChannelSendBranch<T, Capacity>(&ch, std::move(item));
}

template <typename T, std::size_t Capacity,
          std::enable_if_t<std::is_nothrow_copy_constructible_v<T>, int> = 0>
[[nodiscard]] ChannelSendBranch<T, Capacity>
channel_send(AsyncChannel<T, Capacity>& ch, const T& item) noexcept {
    return ChannelSendBranch<T, Capacity>(&ch, item);
}

template <typename T, std::size_t Capacity>
[[nodiscard]] constexpr ChannelSendRefBranch<T, Capacity>
channel_send_ref(AsyncChannel<T, Capacity>& ch, T& item) noexcept {
    return ChannelSendRefBranch<T, Capacity>{&ch, &item};
}

template <typename Backend,
          std::enable_if_t<!std::is_same_v<std::decay_t<Backend>, ::sluice::cxx::EngineRef>,
                           int> = 0>
[[nodiscard]] TimerAfterBranch<Backend>
timer_after(Backend& backend, uint64_t delay_ms) noexcept {
    return TimerAfterBranch<Backend>(backend, delay_ms);
}

template <typename Backend,
          std::enable_if_t<!std::is_same_v<std::decay_t<Backend>, ::sluice::cxx::EngineRef>,
                           int> = 0>
[[nodiscard]] TimerAfterBranch<Backend>
timer_after(Backend& backend, ::sluice::cxx::coro::DurationMs delay) noexcept {
    return TimerAfterBranch<Backend>(backend, delay.ms);
}

#if SLUICE_CXX_HAS_V17_TIMER
[[nodiscard]] inline TimerAfterBranch<::sluice::cxx::EngineRef>
timer_after(::sluice::cxx::EngineRef eng, uint64_t delay_ms) noexcept {
    return TimerAfterBranch<::sluice::cxx::EngineRef>(eng, delay_ms);
}

[[nodiscard]] inline TimerAfterBranch<::sluice::cxx::EngineRef>
timer_after(::sluice::cxx::EngineRef eng, ::sluice::cxx::coro::DurationMs delay) noexcept {
    return TimerAfterBranch<::sluice::cxx::EngineRef>(eng, delay.ms);
}
#endif

[[nodiscard]] constexpr OnCancelBranch
on_cancel(::sluice::cxx::coro::CancelToken token) noexcept {
    return OnCancelBranch{token};
}

template <typename T>
[[nodiscard]] constexpr WatchChangedBranch<T>
watch_changed(WatchReceiver<T>& rx) noexcept {
    return WatchChangedBranch<T>{&rx};
}

[[nodiscard]] constexpr SelectDefaultBranch select_default() noexcept {
    return SelectDefaultBranch{};
}

// ============================================================================
// Built-in SelectBranchTraits Specializations
// ============================================================================

template <typename T, std::size_t Capacity>
struct SelectBranchTraits<ChannelRecvBranch<T, Capacity>> {
    using Branch = ChannelRecvBranch<T, Capacity>;
    using Access = detail::ChannelAccess<T>;
    using result_type = ::sluice::cxx::Expected<T, ::sluice::cxx::Error>;
    static constexpr bool kIsDefaultBranch = false;

    struct state_type {
        detail::SlotStorage<T>      slot{};
        detail::IntrusiveWaiterBase waiter{};
        SelectContext               ctx{};
        slc_err_t                   result_ec = SLC_OK;
        bool                        active_counted = false;
    };

    static void dispatch_trampoline(detail::IntrusiveWaiterBase* base) noexcept {
        auto* st = static_cast<state_type*>(base->owner);
        st->result_ec = base->result_ec;
        if (base->state.load(std::memory_order_acquire) ==
            static_cast<uint8_t>(detail::WaiterState::claimed_peer)) {
            st->ctx.notify_won();
        } else {
            st->ctx.notify_lost();
        }
    }

    static bool validate(const Branch& b, slc_err_t& out_ec) noexcept {
        if (b.channel == nullptr) {
            out_ec = SLC_ERR_INVALID_ARG;
            return false;
        }
        return true;
    }

    static bool try_poll_ready(Branch& b, state_type& st) noexcept {
        detail::IntrusiveWaiterBase* wake_head = nullptr;
        detail::IntrusiveWaiterBase* wake_tail = nullptr;
        slc_err_t op_ec = SLC_OK;
        bool done = false;
        {
            detail::SpinLockGuard lk(Access::lock_of(*b.channel));
            done = Access::try_recv_locked(*b.channel, st.slot, wake_head, wake_tail, op_ec);
        }
        detail::dispatch_detached_list(wake_head);
        if (done) {
            st.result_ec = op_ec;
            return true;
        }
        return false;
    }

    static SelectArmStatus arm(Branch& b, state_type& st, SelectContext ctx) noexcept {
        st.ctx = ctx;
        st.waiter.prev = nullptr;
        st.waiter.next = nullptr;
        st.waiter.dispatch_fn = &dispatch_trampoline;
        st.waiter.batch_accept_fn = nullptr;
        st.waiter.item_slot = &st.slot;
        st.waiter.owner = &st;
        st.waiter.select_winner = ctx.winner;
        st.waiter.select_branch = ctx.branch_idx;
        st.waiter.result_ec = SLC_OK;
        st.waiter.state.store(static_cast<uint8_t>(detail::WaiterState::idle),
                              std::memory_order_relaxed);
        st.waiter.in_queue = false;
        st.waiter.item_is_raw = false;

        Access::active_waiters_of(*b.channel).fetch_add(1u, std::memory_order_acq_rel);
        st.active_counted = true;

        detail::IntrusiveWaiterBase* wake_head = nullptr;
        detail::IntrusiveWaiterBase* wake_tail = nullptr;
        slc_err_t op_ec = SLC_OK;
        SelectArmStatus res = SelectArmStatus::aborted_lost;
        {
            detail::SpinLockGuard lk(Access::lock_of(*b.channel));
            res = Access::try_select_arm_recv_locked(
                *b.channel, st.slot, &st.waiter, ctx.winner, ctx.branch_idx,
                wake_head, wake_tail, op_ec);
        }
        detail::dispatch_detached_list(wake_head);

        if (res != SelectArmStatus::armed) {
            st.active_counted = false;
            Access::active_waiters_of(*b.channel).fetch_sub(1u, std::memory_order_acq_rel);
            if (res == SelectArmStatus::completed_won) {
                st.result_ec = op_ec;
            }
        }
        return res;
    }

    static bool try_cancel(Branch& b, state_type& st) noexcept {
        detail::SpinLockGuard lk(Access::lock_of(*b.channel));
        if (st.waiter.in_queue &&
            st.waiter.state.load(std::memory_order_acquire) ==
                static_cast<uint8_t>(detail::WaiterState::queued)) {
            st.waiter.state.store(static_cast<uint8_t>(detail::WaiterState::claimed_cancel),
                                  std::memory_order_release);
            Access::unlink_waiter_locked(*b.channel, &st.waiter);
            st.waiter.result_ec = SLC_ERR_CANCELLED;
            return true;
        }
        return false;
    }

    static void retire(Branch& b, state_type& st) noexcept {
        if (st.active_counted && b.channel != nullptr) {
            st.active_counted = false;
            Access::active_waiters_of(*b.channel).fetch_sub(1u, std::memory_order_acq_rel);
        }
    }

    static result_type take_result(state_type& st) noexcept {
        if (st.result_ec == SLC_OK) {
            return result_type(::sluice::cxx::in_place, st.slot.take());
        }
        return result_type(::sluice::cxx::unexpect, ::sluice::cxx::from_raw_error(st.result_ec));
    }
};

template <typename T, std::size_t Capacity>
struct SelectBranchTraits<ChannelSendBranch<T, Capacity>> {
    using Branch = ChannelSendBranch<T, Capacity>;
    using Access = detail::ChannelAccess<T>;
    using result_type = ::sluice::cxx::Status;
    static constexpr bool kIsDefaultBranch = false;

    struct state_type {
        detail::IntrusiveWaiterBase waiter{};
        SelectContext               ctx{};
        slc_err_t                   result_ec = SLC_OK;
        bool                        active_counted = false;
    };

    static void dispatch_trampoline(detail::IntrusiveWaiterBase* base) noexcept {
        auto* st = static_cast<state_type*>(base->owner);
        st->result_ec = base->result_ec;
        if (base->state.load(std::memory_order_acquire) ==
            static_cast<uint8_t>(detail::WaiterState::claimed_peer)) {
            st->ctx.notify_won();
        } else {
            st->ctx.notify_lost();
        }
    }

    static bool validate(const Branch& b, slc_err_t& out_ec) noexcept {
        if (b.channel == nullptr) {
            out_ec = SLC_ERR_INVALID_ARG;
            return false;
        }
        return true;
    }

    static bool try_poll_ready(Branch& b, state_type& st) noexcept {
        detail::IntrusiveWaiterBase* wake_head = nullptr;
        detail::IntrusiveWaiterBase* wake_tail = nullptr;
        slc_err_t op_ec = SLC_OK;
        bool done = false;
        {
            detail::SpinLockGuard lk(Access::lock_of(*b.channel));
            done = Access::try_send_locked(*b.channel, b.slot, wake_head, wake_tail, op_ec);
        }
        detail::dispatch_detached_list(wake_head);
        if (done) {
            st.result_ec = op_ec;
            return true;
        }
        return false;
    }

    static SelectArmStatus arm(Branch& b, state_type& st, SelectContext ctx) noexcept {
        st.ctx = ctx;
        st.waiter.prev = nullptr;
        st.waiter.next = nullptr;
        st.waiter.dispatch_fn = &dispatch_trampoline;
        st.waiter.batch_accept_fn = nullptr;
        st.waiter.item_slot = &b.slot;
        st.waiter.owner = &st;
        st.waiter.select_winner = ctx.winner;
        st.waiter.select_branch = ctx.branch_idx;
        st.waiter.result_ec = SLC_OK;
        st.waiter.state.store(static_cast<uint8_t>(detail::WaiterState::idle),
                              std::memory_order_relaxed);
        st.waiter.in_queue = false;
        st.waiter.item_is_raw = false;

        Access::active_waiters_of(*b.channel).fetch_add(1u, std::memory_order_acq_rel);
        st.active_counted = true;

        detail::IntrusiveWaiterBase* wake_head = nullptr;
        detail::IntrusiveWaiterBase* wake_tail = nullptr;
        slc_err_t op_ec = SLC_OK;
        SelectArmStatus res = SelectArmStatus::aborted_lost;
        {
            detail::SpinLockGuard lk(Access::lock_of(*b.channel));
            res = Access::try_select_arm_send_locked(
                *b.channel, static_cast<void*>(&b.slot), /*src_is_slot=*/true,
                &st.waiter, ctx.winner, ctx.branch_idx, wake_head, wake_tail, op_ec);
        }
        detail::dispatch_detached_list(wake_head);

        if (res != SelectArmStatus::armed) {
            st.active_counted = false;
            Access::active_waiters_of(*b.channel).fetch_sub(1u, std::memory_order_acq_rel);
            if (res == SelectArmStatus::completed_won) {
                st.result_ec = op_ec;
            }
        }
        return res;
    }

    static bool try_cancel(Branch& b, state_type& st) noexcept {
        detail::SpinLockGuard lk(Access::lock_of(*b.channel));
        if (st.waiter.in_queue &&
            st.waiter.state.load(std::memory_order_acquire) ==
                static_cast<uint8_t>(detail::WaiterState::queued)) {
            st.waiter.state.store(static_cast<uint8_t>(detail::WaiterState::claimed_cancel),
                                  std::memory_order_release);
            Access::unlink_waiter_locked(*b.channel, &st.waiter);
            st.waiter.result_ec = SLC_ERR_CANCELLED;
            return true;
        }
        return false;
    }

    static void retire(Branch& b, state_type& st) noexcept {
        if (st.active_counted && b.channel != nullptr) {
            st.active_counted = false;
            Access::active_waiters_of(*b.channel).fetch_sub(1u, std::memory_order_acq_rel);
        }
    }

    static result_type take_result(state_type& st) noexcept {
        return (st.result_ec == SLC_OK)
            ? result_type::ok()
            : result_type(::sluice::cxx::from_raw_error(st.result_ec));
    }
};

template <typename T, std::size_t Capacity>
struct SelectBranchTraits<ChannelSendRefBranch<T, Capacity>> {
    using Branch = ChannelSendRefBranch<T, Capacity>;
    using Access = detail::ChannelAccess<T>;
    using result_type = ::sluice::cxx::Status;
    static constexpr bool kIsDefaultBranch = false;

    struct state_type {
        detail::IntrusiveWaiterBase waiter{};
        SelectContext               ctx{};
        slc_err_t                   result_ec = SLC_OK;
        bool                        active_counted = false;
    };

    static void dispatch_trampoline(detail::IntrusiveWaiterBase* base) noexcept {
        auto* st = static_cast<state_type*>(base->owner);
        st->result_ec = base->result_ec;
        if (base->state.load(std::memory_order_acquire) ==
            static_cast<uint8_t>(detail::WaiterState::claimed_peer)) {
            st->ctx.notify_won();
        } else {
            st->ctx.notify_lost();
        }
    }

    static bool validate(const Branch& b, slc_err_t& out_ec) noexcept {
        if (b.channel == nullptr || b.item_ptr == nullptr) {
            out_ec = SLC_ERR_INVALID_ARG;
            return false;
        }
        return true;
    }

    static bool try_poll_ready(Branch& b, state_type& st) noexcept {
        ::sluice::cxx::Status sr = b.channel->try_send(std::move(*b.item_ptr));
        if (sr) {
            st.result_ec = SLC_OK;
            return true;
        }
        if (sr.error() == ::sluice::cxx::Error::engine_closing) {
            st.result_ec = SLC_ERR_ENGINE_CLOSING;
            return true;
        }
        return false;
    }

    static SelectArmStatus arm(Branch& b, state_type& st, SelectContext ctx) noexcept {
        st.ctx = ctx;
        st.waiter.prev = nullptr;
        st.waiter.next = nullptr;
        st.waiter.dispatch_fn = &dispatch_trampoline;
        st.waiter.batch_accept_fn = nullptr;
        st.waiter.item_slot = static_cast<void*>(b.item_ptr);
        st.waiter.owner = &st;
        st.waiter.select_winner = ctx.winner;
        st.waiter.select_branch = ctx.branch_idx;
        st.waiter.result_ec = SLC_OK;
        st.waiter.state.store(static_cast<uint8_t>(detail::WaiterState::idle),
                              std::memory_order_relaxed);
        st.waiter.in_queue = false;
        st.waiter.item_is_raw = true;

        Access::active_waiters_of(*b.channel).fetch_add(1u, std::memory_order_acq_rel);
        st.active_counted = true;

        detail::IntrusiveWaiterBase* wake_head = nullptr;
        detail::IntrusiveWaiterBase* wake_tail = nullptr;
        slc_err_t op_ec = SLC_OK;
        SelectArmStatus res = SelectArmStatus::aborted_lost;
        {
            detail::SpinLockGuard lk(Access::lock_of(*b.channel));
            res = Access::try_select_arm_send_locked(
                *b.channel, static_cast<void*>(b.item_ptr), /*src_is_slot=*/false,
                &st.waiter, ctx.winner, ctx.branch_idx, wake_head, wake_tail, op_ec);
        }
        detail::dispatch_detached_list(wake_head);

        if (res != SelectArmStatus::armed) {
            st.active_counted = false;
            Access::active_waiters_of(*b.channel).fetch_sub(1u, std::memory_order_acq_rel);
            if (res == SelectArmStatus::completed_won) {
                st.result_ec = op_ec;
            }
        }
        return res;
    }

    static bool try_cancel(Branch& b, state_type& st) noexcept {
        detail::SpinLockGuard lk(Access::lock_of(*b.channel));
        if (st.waiter.in_queue &&
            st.waiter.state.load(std::memory_order_acquire) ==
                static_cast<uint8_t>(detail::WaiterState::queued)) {
            st.waiter.state.store(static_cast<uint8_t>(detail::WaiterState::claimed_cancel),
                                  std::memory_order_release);
            Access::unlink_waiter_locked(*b.channel, &st.waiter);
            st.waiter.result_ec = SLC_ERR_CANCELLED;
            return true;
        }
        return false;
    }

    static void retire(Branch& b, state_type& st) noexcept {
        if (st.active_counted && b.channel != nullptr) {
            st.active_counted = false;
            Access::active_waiters_of(*b.channel).fetch_sub(1u, std::memory_order_acq_rel);
        }
    }

    static result_type take_result(state_type& st) noexcept {
        return (st.result_ec == SLC_OK)
            ? result_type::ok()
            : result_type(::sluice::cxx::from_raw_error(st.result_ec));
    }
};

template <typename Backend>
struct SelectBranchTraits<TimerAfterBranch<Backend>> {
    using Branch = TimerAfterBranch<Backend>;
    using StorageT = typename ::sluice::cxx::coro::TimerBackendTraits<Backend>::storage_type;
    using HandleT  = typename ::sluice::cxx::coro::TimerBackendTraits<Backend>::handle_type;
    using result_type = ::sluice::cxx::Status;
    static constexpr bool kIsDefaultBranch = false;

    static_assert(alignof(StorageT) <= ::sluice::cxx::coro::kMaxFrameAlignment,
                  "TimerBackendTraits::storage_type alignment exceeds kMaxFrameAlignment (64B)");

    struct state_type {
        StorageT             timer_storage{};
        HandleT              timer_handle{};
        SelectContext        ctx{};
        std::atomic<uint8_t> timer_cancel_claimed{0u};
        slc_err_t            result_ec = SLC_OK;
    };

    static void on_timer_cb(void* raw, slc_err_t ec) noexcept {
        auto* st = static_cast<state_type*>(raw);
        // C-1 FIX: Claim timer_cancel_claimed BEFORE try_claim_win / notify_won so
        // TimerBackendTraits::cancel() can never be re-entered inside SLC_THREAD_CTX_IN_TIMER.
        (void)st->timer_cancel_claimed.exchange(1u, std::memory_order_acq_rel);
        if (st->ctx.try_claim_win()) {
            st->result_ec = ec;
            st->ctx.notify_won();
        } else {
            st->ctx.notify_lost();
        }
    }

    static bool validate(const Branch& b, slc_err_t& out_ec) noexcept {
        if (!b.backend.valid()) {
            out_ec = SLC_ERR_INVALID_ARG;
            return false;
        }
        return true;
    }

    static bool try_poll_ready(Branch& b, state_type& st) noexcept {
        if (b.delay_ms == 0u) {
            st.result_ec = SLC_OK;
            return true;
        }
        return false;
    }

    static SelectArmStatus arm(Branch& b, state_type& st, SelectContext ctx) noexcept {
        st.ctx = ctx;
        st.timer_cancel_claimed.store(0u, std::memory_order_relaxed);
        st.result_ec = SLC_OK;

        if (ctx.is_already_claimed()) {
            return SelectArmStatus::aborted_lost;
        }
        if (b.delay_ms == 0u) {
            if (ctx.try_claim_win()) {
                st.result_ec = SLC_OK;
                return SelectArmStatus::completed_won;
            }
            return SelectArmStatus::aborted_lost;
        }

        const slc_err_t arm_rc = ::sluice::cxx::coro::TimerBackendTraits<Backend>::arm(
            *b.backend.get(),
            b.delay_ms,
            st.timer_storage,
            &on_timer_cb,
            &st,
            st.timer_handle);
        if (arm_rc != SLC_OK) {
            (void)st.timer_cancel_claimed.exchange(1u, std::memory_order_acq_rel);
            if (ctx.try_claim_win()) {
                st.result_ec = arm_rc;
                return SelectArmStatus::completed_won;
            }
            return SelectArmStatus::aborted_lost;
        }
        return SelectArmStatus::armed;
    }

    static bool try_cancel(Branch& b, state_type& st) noexcept {
        if (st.timer_cancel_claimed.exchange(1u, std::memory_order_acq_rel) == 0u) {
            return ::sluice::cxx::coro::TimerBackendTraits<Backend>::cancel(
                *b.backend.get(), st.timer_handle);
        }
        return false;
    }

    static void retire(Branch&, state_type&) noexcept {}

    static result_type take_result(state_type& st) noexcept {
        return (st.result_ec == SLC_OK)
            ? result_type::ok()
            : result_type(::sluice::cxx::from_raw_error(st.result_ec));
    }
};

template <>
struct SelectBranchTraits<OnCancelBranch> {
    using Branch = OnCancelBranch;
    using result_type = ::sluice::cxx::Status;
    static constexpr bool kIsDefaultBranch = false;

    struct state_type {
        ::sluice::cxx::coro::CancelCallbackNode cancel_node{};
        ::sluice::cxx::coro::CancelToken        token{};
        SelectContext                           ctx{};
        std::atomic<uint8_t>                    done{0u};
        slc_err_t                               result_ec = SLC_ERR_CANCELLED;
    };

    static void on_cancel_cb(void* raw) noexcept {
        auto* st = static_cast<state_type*>(raw);
        if (st->done.exchange(1u, std::memory_order_acq_rel) == 0u) {
            if (st->ctx.try_claim_win()) {
                st->result_ec = ::sluice::cxx::to_raw(st->token.reason());
                st->ctx.notify_won();
            } else {
                st->ctx.notify_lost();
            }
        }
    }

    static bool validate(const Branch&, slc_err_t&) noexcept {
        return true;
    }

    static bool try_poll_ready(Branch& b, state_type& st) noexcept {
        if (b.token.valid() && b.token.is_cancelled()) {
            st.result_ec = ::sluice::cxx::to_raw(b.token.reason());
            return true;
        }
        return false;
    }

    static SelectArmStatus arm(Branch& b, state_type& st, SelectContext ctx) noexcept {
        st.ctx = ctx;
        st.token = b.token;
        st.done.store(0u, std::memory_order_relaxed);
        st.result_ec = SLC_ERR_CANCELLED;

        if (ctx.is_already_claimed()) {
            return SelectArmStatus::aborted_lost;
        }
        if (!b.token.valid()) {
            return SelectArmStatus::armed;
        }
        if (!st.cancel_node.try_register(b.token, &on_cancel_cb, &st)) {
            if (ctx.try_claim_win()) {
                st.result_ec = ::sluice::cxx::to_raw(b.token.reason());
                return SelectArmStatus::completed_won;
            }
            return SelectArmStatus::aborted_lost;
        }
        return SelectArmStatus::armed;
    }

    static bool try_cancel(Branch&, state_type& st) noexcept {
        return st.done.exchange(1u, std::memory_order_acq_rel) == 0u;
    }

    static void retire(Branch&, state_type& st) noexcept {
        st.cancel_node.unregister();
    }

    static result_type take_result(state_type& st) noexcept {
        return result_type(::sluice::cxx::from_raw_error(st.result_ec));
    }
};

template <typename T>
struct SelectBranchTraits<WatchChangedBranch<T>> {
    using Branch = WatchChangedBranch<T>;
    using Access = detail::WatchAccess<T>;
    using result_type = ::sluice::cxx::Status;
    static constexpr bool kIsDefaultBranch = false;

    struct state_type {
        WatchReceiver<T>*           rx = nullptr;
        detail::IntrusiveWaiterBase waiter{};
        SelectContext               ctx{};
        uint64_t                    observed_version = 0u;
        slc_err_t                   result_ec = SLC_OK;
        bool                        active_counted = false;
    };

    static void dispatch_trampoline(detail::IntrusiveWaiterBase* base) noexcept {
        auto* st = static_cast<state_type*>(base->owner);
        st->result_ec = base->result_ec;
        if (base->state.load(std::memory_order_acquire) ==
            static_cast<uint8_t>(detail::WaiterState::claimed_peer)) {
            st->ctx.notify_won();
        } else {
            st->ctx.notify_lost();
        }
    }

    static bool validate(const Branch& b, slc_err_t& out_ec) noexcept {
        if (b.rx == nullptr || !b.rx->valid()) {
            out_ec = SLC_ERR_INVALID_ARG;
            return false;
        }
        return true;
    }

    static bool try_poll_ready(Branch& b, state_type& st) noexcept {
        const Watch<T>* const w = Access::watch_of(*b.rx);
        const uint64_t seen = Access::seen_of(*b.rx);
        uint64_t new_ver = seen;
        slc_err_t op_ec = SLC_OK;
        bool done = false;
        {
            detail::SpinLockGuard lk(Access::waiter_lock_of(*w));
            done = Access::try_poll_changed_locked(*w, seen, new_ver, op_ec);
        }
        if (done) {
            st.rx = b.rx;
            st.observed_version = new_ver;
            st.result_ec = op_ec;
            return true;
        }
        return false;
    }

    static SelectArmStatus arm(Branch& b, state_type& st, SelectContext ctx) noexcept {
        const Watch<T>* const w = Access::watch_of(*b.rx);
        const uint64_t seen = Access::seen_of(*b.rx);
        st.rx = b.rx;
        st.ctx = ctx;
        st.observed_version = seen;
        st.waiter.prev = nullptr;
        st.waiter.next = nullptr;
        st.waiter.dispatch_fn = &dispatch_trampoline;
        st.waiter.batch_accept_fn = nullptr;
        st.waiter.item_slot = &st.observed_version;
        st.waiter.owner = &st;
        st.waiter.select_winner = ctx.winner;
        st.waiter.select_branch = ctx.branch_idx;
        st.waiter.result_ec = SLC_OK;
        st.waiter.state.store(static_cast<uint8_t>(detail::WaiterState::idle),
                              std::memory_order_relaxed);
        st.waiter.in_queue = false;
        st.waiter.item_is_raw = false;

        Access::active_waiters_of(*w).fetch_add(1u, std::memory_order_acq_rel);
        st.active_counted = true;

        slc_err_t op_ec = SLC_OK;
        SelectArmStatus res = SelectArmStatus::aborted_lost;
        {
            detail::SpinLockGuard lk(Access::waiter_lock_of(*w));
            res = Access::try_select_arm_changed_locked(
                *w, seen, st.observed_version, &st.waiter, ctx.winner, ctx.branch_idx, op_ec);
        }

        if (res != SelectArmStatus::armed) {
            st.active_counted = false;
            Access::active_waiters_of(*w).fetch_sub(1u, std::memory_order_acq_rel);
            if (res == SelectArmStatus::completed_won) {
                st.result_ec = op_ec;
            }
        }
        return res;
    }

    static bool try_cancel(Branch& b, state_type& st) noexcept {
        const Watch<T>* const w = Access::watch_of(*b.rx);
        detail::SpinLockGuard lk(Access::waiter_lock_of(*w));
        if (st.waiter.in_queue &&
            st.waiter.state.load(std::memory_order_acquire) ==
                static_cast<uint8_t>(detail::WaiterState::queued)) {
            st.waiter.state.store(static_cast<uint8_t>(detail::WaiterState::claimed_cancel),
                                  std::memory_order_release);
            Access::unlink_waiter_locked(*w, &st.waiter);
            st.waiter.result_ec = SLC_ERR_CANCELLED;
            return true;
        }
        return false;
    }

    static void retire(Branch& b, state_type& st) noexcept {
        if (st.active_counted && b.rx != nullptr && b.rx->valid()) {
            st.active_counted = false;
            Access::active_waiters_of(*Access::watch_of(*b.rx))
                .fetch_sub(1u, std::memory_order_acq_rel);
        }
    }

    static result_type take_result(state_type& st) noexcept {
        if (st.result_ec == SLC_OK) {
            if (st.rx != nullptr) {
                Access::set_seen(*st.rx, st.observed_version);
            }
            return result_type::ok();
        }
        return result_type(::sluice::cxx::from_raw_error(st.result_ec));
    }
};

template <>
struct SelectBranchTraits<SelectDefaultBranch> {
    using Branch = SelectDefaultBranch;
    using result_type = ::sluice::cxx::Status;
    struct state_type {};
    static constexpr bool kIsDefaultBranch = true;

    static bool validate(const Branch&, slc_err_t&) noexcept { return true; }
    static bool try_poll_ready(Branch&, state_type&) noexcept { return false; }
    static SelectArmStatus arm(Branch&, state_type&, SelectContext) noexcept {
        return SelectArmStatus::aborted_lost;
    }
    static bool try_cancel(Branch&, state_type&) noexcept { return false; }
    static void retire(Branch&, state_type&) noexcept {}
    static result_type take_result(state_type&) noexcept { return result_type::ok(); }
};

// ============================================================================
// SelectAwaiter (Claim-Before-Pop, Lock Depth <= 1, seq_cst Dekker, 0 Heap)
// ============================================================================

namespace detail {

template <typename... Branches>
constexpr std::size_t count_default_branches() noexcept {
    return (0u + ... +
            (SelectBranchTraits<std::decay_t<Branches>>::kIsDefaultBranch ? 1u : 0u));
}

template <typename... Branches>
constexpr std::size_t find_default_branch_index() noexcept {
    constexpr std::size_t N = sizeof...(Branches);
    constexpr bool is_def[N] = {
        SelectBranchTraits<std::decay_t<Branches>>::kIsDefaultBranch...
    };
    for (std::size_t i = 0u; i < N; ++i) {
        if (is_def[i]) {
            return i;
        }
    }
    return static_cast<std::size_t>(-1);
}

inline uint32_t next_select_rr_cursor(const void* awaiter_addr) noexcept {
    constexpr std::size_t kSlots = 256u;
    constexpr std::size_t kProbeLen = 8u;
    constexpr uint64_t kCntBits = 24u;
    constexpr uint64_t kCntMask = (uint64_t{1u} << kCntBits) - 1u;
    constexpr uint64_t kTagMask = (uint64_t{1u} << (64u - kCntBits)) - 1u;
    static std::atomic<uint64_t> s_rr_slots[kSlots]{};

    // Pack a 40-bit address tag with a 24-bit monotonic counter and probe up to
    // kProbeLen slots so two coroutines hashing to the same primary bucket under
    // ASLR never share a counter and starve branches in lockstep.
    const uint64_t addr = static_cast<uint64_t>(reinterpret_cast<std::uintptr_t>(awaiter_addr));
    const uint64_t raw_tag = addr >> 2u; // SelectAwaiter is at least 4-byte aligned.
    uint64_t tag = (raw_tag ^ (raw_tag >> (64u - kCntBits))) & kTagMask;
    if (tag == 0u) {
        tag = 1u;
    }

    // Mix awaiter frame address (SplitMix64 finalizer) so coroutines allocated
    // at power-of-2 pool strides spread across independent primary buckets.
    uint64_t h = addr;
    h ^= h >> 16u;
    h *= 0xbf58476d1ce4e5b9ULL;
    h ^= h >> 27u;
    h *= 0x94d049bb133111ebULL;
    h ^= h >> 31u;
    const std::size_t base = static_cast<std::size_t>(h) & (kSlots - 1u);

    for (std::size_t p = 0u; p < kProbeLen; ++p) {
        std::atomic<uint64_t>& slot = s_rr_slots[(base + p) & (kSlots - 1u)];
        uint64_t cur = slot.load(std::memory_order_relaxed);
        for (int attempt = 0; attempt < 4; ++attempt) {
            const uint64_t cur_tag = cur >> kCntBits;
            if (cur_tag == tag) {
                const uint32_t cnt = static_cast<uint32_t>(cur & kCntMask);
                const uint64_t next =
                    (tag << kCntBits) | ((static_cast<uint64_t>(cnt) + 1u) & kCntMask);
                if (slot.compare_exchange_weak(
                        cur, next, std::memory_order_relaxed, std::memory_order_relaxed)) {
                    return cnt;
                }
                continue;
            }
            if (cur_tag == 0u) {
                const uint64_t init = (tag << kCntBits) | 1u;
                if (slot.compare_exchange_strong(
                        cur, init, std::memory_order_relaxed, std::memory_order_relaxed)) {
                    return 0u;
                }
                continue;
            }
            break; // Occupied by a different awaiter address; probe next slot.
        }
    }

    // All kProbeLen slots in this window are occupied by other awaiters; claim a
    // deterministic victim slot while preserving monotonic rotation.
    std::atomic<uint64_t>& victim =
        s_rr_slots[(base + (static_cast<std::size_t>(tag) & (kProbeLen - 1u))) & (kSlots - 1u)];
    uint64_t cur = victim.load(std::memory_order_relaxed);
    for (int attempt = 0; attempt < 4; ++attempt) {
        const uint32_t cnt = static_cast<uint32_t>(cur & kCntMask);
        const uint64_t next =
            (tag << kCntBits) | ((static_cast<uint64_t>(cnt) + 1u) & kCntMask);
        if (victim.compare_exchange_weak(
                cur, next, std::memory_order_relaxed, std::memory_order_relaxed)) {
            return cnt;
        }
    }
    const uint32_t cnt = static_cast<uint32_t>(cur & kCntMask);
    victim.store((tag << kCntBits) | ((static_cast<uint64_t>(cnt) + 1u) & kCntMask),
                 std::memory_order_relaxed);
    return cnt;
}

template <typename ResumeTarget, typename... Branches>
class [[nodiscard]] SelectAwaiter : public ::sluice::cxx::coro::detail::EnvAwareTag {
    static constexpr std::size_t kCount = sizeof...(Branches);
    static constexpr std::size_t kArrayCount = (kCount > 0u) ? kCount : 1u;
    static constexpr std::size_t kDefaultCount = count_default_branches<Branches...>();
    static constexpr std::size_t kDefaultIndex = find_default_branch_index<Branches...>();
    static constexpr bool kHasDefault = (kDefaultCount == 1u);

    static_assert(kCount >= 1u, "select requires at least one branch");
    static_assert(kDefaultCount <= 1u, "select allows at most one select_default() branch");

    using Self = SelectAwaiter<ResumeTarget, Branches...>;
    using TargetState = ChannelTargetState<Self, ResumeTarget>;
    using ResultT = SelectResult<typename SelectBranchTraits<std::decay_t<Branches>>::result_type...>;
    using BranchTuple = std::tuple<std::decay_t<Branches>...>;
    using StateTuple  = std::tuple<typename SelectBranchTraits<std::decay_t<Branches>>::state_type...>;

    static_assert(((alignof(std::decay_t<Branches>) <=
                    ::sluice::cxx::coro::kMaxFrameAlignment) && ...),
                  "Select branch alignment exceeds kMaxFrameAlignment (64B)");
    static_assert(((alignof(typename SelectBranchTraits<std::decay_t<Branches>>::state_type) <=
                    ::sluice::cxx::coro::kMaxFrameAlignment) && ...),
                  "SelectBranchTraits::state_type alignment exceeds kMaxFrameAlignment (64B)");

    friend struct ChannelTargetState<Self, ResumeTarget>;

    template <std::size_t I>
    using TraitsAt = SelectBranchTraits<std::decay_t<std::tuple_element_t<I, BranchTuple>>>;

public:
    SelectAwaiter(ResumeTarget target,
                  SelectPolicy policy,
                  ::sluice::cxx::coro::CancelToken cancel,
                  uint32_t* external_cursor,
                  Branches&&... branches) noexcept
        : target_(target),
          policy_(policy),
          external_cursor_(external_cursor),
          parent_cancel_(cancel),
          branches_(std::forward<Branches>(branches)...) {}

    SelectAwaiter(const SelectAwaiter&) = delete;
    SelectAwaiter& operator=(const SelectAwaiter&) = delete;
    SelectAwaiter(SelectAwaiter&&) = delete;
    SelectAwaiter& operator=(SelectAwaiter&&) = delete;

    ~SelectAwaiter() noexcept {
        if (suspend_entered_ && remaining_.load(std::memory_order_acquire) != 0u) {
            ::sluice::cxx::detail::fatal_dtor_error("SelectAwaiter", ::sluice::cxx::Error::busy);
        }
        retire_all();
    }

    void bind_parent_env(const ::sluice::cxx::coro::CoroEnv* env) noexcept {
        if (env != nullptr && env->cancel.valid()) {
            env_cancel_ = env->cancel;
        }
        target_.bind_env(env);
    }

    [[nodiscard]] bool await_ready() noexcept {
        slc_err_t val_ec = SLC_OK;
        if (!validate_all(val_ec, std::make_index_sequence<kCount>{})) {
            ambient_cancel_ec_.store(val_ec, std::memory_order_relaxed);
            winner_.store(kSelectWinnerCancelled, std::memory_order_relaxed);
            return true;
        }

        if constexpr (!kHasDefault) {
            slc_err_t guard_ec = SLC_OK;
            if (!target_.acquire_ready_guard(guard_ec)) {
                ambient_cancel_ec_.store(guard_ec, std::memory_order_relaxed);
                winner_.store(kSelectWinnerCancelled, std::memory_order_relaxed);
                return true;
            }
            if (!target_.target_valid()) {
                target_.release_guard();
                ambient_cancel_ec_.store(SLC_ERR_INVALID_ARG, std::memory_order_relaxed);
                winner_.store(kSelectWinnerCancelled, std::memory_order_relaxed);
                return true;
            }
        }

        if (parent_cancel_.valid() && parent_cancel_.is_cancelled()) {
            if constexpr (!kHasDefault) {
                target_.release_guard();
            }
            ambient_cancel_ec_.store(
                ::sluice::cxx::to_raw(parent_cancel_.reason()), std::memory_order_relaxed);
            winner_.store(kSelectWinnerCancelled, std::memory_order_relaxed);
            return true;
        }
        if (env_cancel_.valid() && env_cancel_.is_cancelled()) {
            if constexpr (!kHasDefault) {
                target_.release_guard();
            }
            ambient_cancel_ec_.store(
                ::sluice::cxx::to_raw(env_cancel_.reason()), std::memory_order_relaxed);
            winner_.store(kSelectWinnerCancelled, std::memory_order_relaxed);
            return true;
        }

        start_idx_ = compute_start_index();

        for (std::size_t step = 0u; step < kCount; ++step) {
            const std::size_t idx = (start_idx_ + step) % kCount;
            if constexpr (kHasDefault) {
                if (idx == kDefaultIndex) {
                    continue;
                }
            }
            if (try_poll_at(idx, std::make_index_sequence<kCount>{})) {
                if constexpr (!kHasDefault) {
                    target_.release_guard();
                }
                winner_.store(static_cast<uint32_t>(idx), std::memory_order_relaxed);
                return true;
            }
        }

        if constexpr (kHasDefault) {
            winner_.store(static_cast<uint32_t>(kDefaultIndex), std::memory_order_relaxed);
            return true;
        } else {
            return false;
        }
    }

    [[nodiscard]] bool await_suspend(std::coroutine_handle<> caller) noexcept {
        if constexpr (kHasDefault) {
            // Unreachable: await_ready() always returns true when select_default() is present.
            (void)caller;
            return false;
        } else {

        const slc_err_t g_ec = target_.begin_suspend_guard();
        if (g_ec != SLC_OK) {
            target_.release_guard();
            ambient_cancel_ec_.store(g_ec, std::memory_order_relaxed);
            winner_.store(kSelectWinnerCancelled, std::memory_order_relaxed);
            return false;
        }

        coro_ = caller;
        winner_.store(kSelectUnclaimed, std::memory_order_relaxed);
        remaining_.store(1u, std::memory_order_release); // Initiator unit
        cancel_broadcast_.store(0u, std::memory_order_relaxed);
        ambient_cancel_ec_.store(0, std::memory_order_relaxed);
        for (std::size_t i = 0u; i < kCount; ++i) {
            branch_armed_[i].store(0u, std::memory_order_relaxed);
            branch_cancel_claimed_[i].store(0u, std::memory_order_relaxed);
        }
        suspend_entered_ = true;

        // Register ambient cancellation strictly outside all channel/watch locks.
        if (parent_cancel_.valid()) {
            if (!parent_link_.try_register(parent_cancel_, &Self::on_parent_cancel, this)) {
                on_ambient_cancel(parent_cancel_.reason());
            }
        }
        if (env_cancel_.valid()) {
            if (!env_link_.try_register(env_cancel_, &Self::on_env_cancel, this)) {
                on_ambient_cancel(env_cancel_.reason());
            }
        }

        // Arm branches one at a time in policy order (strict lock depth <= 1).
        for (std::size_t step = 0u; step < kCount; ++step) {
            const std::size_t idx = (start_idx_ + step) % kCount;
            if (winner_.load(std::memory_order_acquire) != kSelectUnclaimed) {
                break;
            }
            // Optimistically reserve branch unit before exposing waiter/callback.
            remaining_.fetch_add(1u, std::memory_order_acq_rel);
            const SelectArmStatus st = arm_at(idx, std::make_index_sequence<kCount>{});
            if (st == SelectArmStatus::aborted_lost) {
                (void)remaining_.fetch_sub(1u, std::memory_order_acq_rel);
                break;
            }
            if (st == SelectArmStatus::completed_won) {
                (void)remaining_.fetch_sub(1u, std::memory_order_acq_rel);
                broadcast_cancel_except(static_cast<uint32_t>(idx));
                break;
            }
            // st == SelectArmStatus::armed: Dekker StoreLoad barrier.
            branch_armed_[idx].store(1u, std::memory_order_seq_cst);
            if (cancel_broadcast_.load(std::memory_order_seq_cst) != 0u) {
                if (winner_.load(std::memory_order_acquire) != static_cast<uint32_t>(idx)) {
                    cancel_branch_once(idx);
                }
            }
        }

        // Drop Initiator unit.
        const uint32_t prev = remaining_.fetch_sub(1u, std::memory_order_acq_rel);
        if (prev == 1u) {
            retire_all();
            suspend_entered_ = false;
            target_.release_guard();
            return false;
        }
        // Suspended: NEVER touch `this` after returning true.
        return true;
        }
    }

    [[nodiscard]] ResultT await_resume() noexcept {
        retire_all();
        suspend_entered_ = false;

        ResultT out{};
        const uint32_t w = winner_.load(std::memory_order_acquire);
        if (w == kSelectWinnerCancelled || w == kSelectUnclaimed) {
            const slc_err_t ec = static_cast<slc_err_t>(
                ambient_cancel_ec_.load(std::memory_order_acquire));
            out.set_error(ec != SLC_OK ? ec : SLC_ERR_CANCELLED);
            return out;
        }
        take_winner_result(static_cast<std::size_t>(w), out, std::make_index_sequence<kCount>{});
        return out;
    }

private:
    std::size_t compute_start_index() const noexcept {
        constexpr std::size_t kRealCount = kHasDefault ? (kCount - 1u) : kCount;
        if (policy_ == SelectPolicy::round_robin && kRealCount > 1u) {
            const uint32_t step = (external_cursor_ != nullptr)
                ? (*external_cursor_)++
                : next_select_rr_cursor(this);
            const std::size_t r = static_cast<std::size_t>(step) % kRealCount;
            if constexpr (kHasDefault) {
                return (r >= kDefaultIndex) ? (r + 1u) : r;
            } else {
                return r;
            }
        }
        return 0u;
    }

    template <std::size_t... Is>
    bool validate_all(slc_err_t& out_ec, std::index_sequence<Is...>) noexcept {
        return (TraitsAt<Is>::validate(std::get<Is>(branches_), out_ec) && ...);
    }

    template <std::size_t... Is>
    bool try_poll_at(std::size_t idx, std::index_sequence<Is...>) noexcept {
        bool ready = false;
        const bool matched =
            ((idx == Is
                  ? (ready = TraitsAt<Is>::kIsDefaultBranch
                         ? false
                         : TraitsAt<Is>::try_poll_ready(
                               std::get<Is>(branches_), std::get<Is>(states_)),
                     true)
                  : false) || ...);
        (void)matched;
        return ready;
    }

    template <std::size_t... Is>
    SelectArmStatus arm_at(std::size_t idx, std::index_sequence<Is...>) noexcept {
        SelectArmStatus res = SelectArmStatus::aborted_lost;
        const SelectContext ctx{
            &winner_,
            static_cast<uint32_t>(idx),
            &Self::on_won_trampoline,
            &Self::on_lost_trampoline,
            this,
        };
        const bool matched =
            ((idx == Is
                  ? (res = TraitsAt<Is>::arm(
                         std::get<Is>(branches_), std::get<Is>(states_), ctx),
                     true)
                  : false) || ...);
        (void)matched;
        return res;
    }

    template <std::size_t... Is>
    bool try_cancel_at(std::size_t idx, std::index_sequence<Is...>) noexcept {
        bool cancelled = false;
        const bool matched =
            ((idx == Is
                  ? (cancelled = TraitsAt<Is>::try_cancel(
                         std::get<Is>(branches_), std::get<Is>(states_)),
                     true)
                  : false) || ...);
        (void)matched;
        return cancelled;
    }

    template <std::size_t... Is>
    void retire_all_branches(std::index_sequence<Is...>) noexcept {
        (TraitsAt<Is>::retire(std::get<Is>(branches_), std::get<Is>(states_)), ...);
    }

    template <std::size_t... Is>
    void take_winner_result(std::size_t idx, ResultT& out, std::index_sequence<Is...>) noexcept {
        const bool matched =
            ((idx == Is
                  ? (out.template emplace_result<Is>(
                         TraitsAt<Is>::take_result(std::get<Is>(states_))),
                     true)
                  : false) || ...);
        (void)matched;
    }

    void retire_all() noexcept {
        // Strict reverse order: external cancel links -> branch retire (on_cancel unreg + active_waiters--).
        parent_link_.unregister();
        env_link_.unregister();
        retire_all_branches(std::make_index_sequence<kCount>{});
    }

    void release_unit_and_maybe_resume() noexcept {
        const uint32_t prev = remaining_.fetch_sub(1u, std::memory_order_acq_rel);
        if (prev == 1u) {
            target_.dispatch_resume(this, coro_);
        }
    }

    void cancel_branch_once(std::size_t j) noexcept {
        if (branch_cancel_claimed_[j].exchange(1u, std::memory_order_acq_rel) == 0u) {
            if (try_cancel_at(j, std::make_index_sequence<kCount>{})) {
                release_unit_and_maybe_resume();
            }
        }
    }

    void broadcast_cancel_except(uint32_t winner_idx) noexcept {
        cancel_broadcast_.store(1u, std::memory_order_seq_cst);
        for (std::size_t j = 0u; j < kCount; ++j) {
            if (static_cast<uint32_t>(j) == winner_idx) {
                continue;
            }
            if (branch_armed_[j].load(std::memory_order_seq_cst) != 0u) {
                cancel_branch_once(j);
            }
        }
    }

    static void on_won_trampoline(void* self_ptr, uint32_t branch_idx) noexcept {
        auto* self = static_cast<Self*>(self_ptr);
        self->broadcast_cancel_except(branch_idx);
        self->release_unit_and_maybe_resume();
    }

    static void on_lost_trampoline(void* self_ptr, uint32_t /*branch_idx*/) noexcept {
        auto* self = static_cast<Self*>(self_ptr);
        self->release_unit_and_maybe_resume();
    }

    void on_ambient_cancel(::sluice::cxx::Error err) noexcept {
        int32_t zero = 0;
        (void)ambient_cancel_ec_.compare_exchange_strong(
            zero, ::sluice::cxx::to_raw(err), std::memory_order_acq_rel);
        uint32_t exp = kSelectUnclaimed;
        if (winner_.compare_exchange_strong(
                exp, kSelectWinnerCancelled, std::memory_order_acq_rel, std::memory_order_acquire)) {
            broadcast_cancel_except(kSelectWinnerCancelled);
        }
    }

    static void on_parent_cancel(void* ctx) noexcept {
        auto* self = static_cast<Self*>(ctx);
        self->on_ambient_cancel(self->parent_cancel_.reason());
    }

    static void on_env_cancel(void* ctx) noexcept {
        auto* self = static_cast<Self*>(ctx);
        self->on_ambient_cancel(self->env_cancel_.reason());
    }

    TargetState                             target_;
    SelectPolicy                            policy_ = SelectPolicy::biased;
    uint32_t*                               external_cursor_ = nullptr;
    ::sluice::cxx::coro::CancelToken        parent_cancel_{};
    ::sluice::cxx::coro::CancelToken        env_cancel_{};
    ::sluice::cxx::coro::CancelCallbackNode parent_link_{};
    ::sluice::cxx::coro::CancelCallbackNode env_link_{};
    BranchTuple                             branches_;
    StateTuple                              states_{};
    std::coroutine_handle<>                 coro_{};
    std::size_t                             start_idx_ = 0u;
    std::atomic<uint32_t>                   winner_{kSelectUnclaimed};
    std::atomic<uint32_t>                   remaining_{0u};
    std::atomic<uint8_t>                    cancel_broadcast_{0u};
    std::atomic<uint8_t>                    branch_armed_[kArrayCount]{};
    std::atomic<uint8_t>                    branch_cancel_claimed_[kArrayCount]{};
    std::atomic<int32_t>                    ambient_cancel_ec_{0};
    bool                                    suspend_entered_ = false;
};

template <typename ResumeTarget, typename... Branches>
[[nodiscard]] auto make_select_awaiter(ResumeTarget target,
                                       SelectPolicy policy,
                                       ::sluice::cxx::coro::CancelToken cancel,
                                       Branches&&... branches) noexcept {
    static_assert(sizeof...(Branches) >= 1u, "select requires at least one branch");
    return SelectAwaiter<ResumeTarget, std::decay_t<Branches>...>(
        target, policy, cancel, nullptr, std::forward<Branches>(branches)...);
}

template <typename ResumeTarget, typename... Branches>
[[nodiscard]] auto make_select_awaiter_with_cursor(ResumeTarget target,
                                                   uint32_t* cursor,
                                                   ::sluice::cxx::coro::CancelToken cancel,
                                                   Branches&&... branches) noexcept {
    static_assert(sizeof...(Branches) >= 1u, "select requires at least one branch");
    return SelectAwaiter<ResumeTarget, std::decay_t<Branches>...>(
        target, SelectPolicy::round_robin, cancel, cursor, std::forward<Branches>(branches)...);
}

template <typename... Args>
struct FirstIsSelectPolicy : std::false_type {};

template <typename First, typename... Rest>
struct FirstIsSelectPolicy<First, Rest...>
    : std::is_same<std::decay_t<First>, SelectPolicy> {};

template <typename... Args>
struct FirstIsSelectCursor : std::false_type {};

template <typename First, typename... Rest>
struct FirstIsSelectCursor<First, Rest...>
    : std::is_same<std::decay_t<First>, SelectCursor> {};

template <typename... Args>
struct FirstIsChannelTarget : std::false_type {};

template <typename First, typename... Rest>
struct FirstIsChannelTarget<First, Rest...>
    : std::bool_constant<kIsChannelTargetType<First>> {};

} // namespace detail

// ============================================================================
// Public Entry Points: select / select_fair
// ============================================================================

// 1. Explicit EngineScheduler
template <typename... Branches,
          std::enable_if_t<!detail::FirstIsSelectPolicy<Branches...>::value &&
                               !detail::FirstIsSelectCursor<Branches...>::value,
                           int> = 0>
[[nodiscard]] auto select(::sluice::cxx::coro::EngineScheduler sched,
                          Branches&&... branches) noexcept {
    static_assert(sizeof...(Branches) >= 1u, "select requires at least one branch");
    if constexpr (sizeof...(Branches) >= 1u) {
        return detail::make_select_awaiter(
            sched, SelectPolicy::biased, {}, std::forward<Branches>(branches)...);
    }
}

template <typename... Branches>
[[nodiscard]] auto select(::sluice::cxx::coro::EngineScheduler sched,
                          SelectPolicy policy,
                          ::sluice::cxx::coro::CancelToken cancel,
                          Branches&&... branches) noexcept {
    static_assert(sizeof...(Branches) >= 1u, "select requires at least one branch");
    if constexpr (sizeof...(Branches) >= 1u) {
        return detail::make_select_awaiter(
            sched, policy, cancel, std::forward<Branches>(branches)...);
    }
}

template <typename... Branches>
[[nodiscard]] auto select(::sluice::cxx::coro::EngineScheduler sched,
                          SelectCursor& cursor,
                          ::sluice::cxx::coro::CancelToken cancel,
                          Branches&&... branches) noexcept {
    static_assert(sizeof...(Branches) >= 1u, "select requires at least one branch");
    if constexpr (sizeof...(Branches) >= 1u) {
        return detail::make_select_awaiter_with_cursor(
            sched, &cursor.value, cancel, std::forward<Branches>(branches)...);
    }
}

// 2. Explicit CoroCqDispatcher&
template <typename... Branches,
          std::enable_if_t<!detail::FirstIsSelectPolicy<Branches...>::value &&
                               !detail::FirstIsSelectCursor<Branches...>::value,
                           int> = 0>
[[nodiscard]] auto select(::sluice::cxx::coro::CoroCqDispatcher& cq_disp,
                          Branches&&... branches) noexcept {
    static_assert(sizeof...(Branches) >= 1u, "select requires at least one branch");
    if constexpr (sizeof...(Branches) >= 1u) {
        return detail::make_select_awaiter(
            &cq_disp, SelectPolicy::biased, {}, std::forward<Branches>(branches)...);
    }
}

template <typename... Branches>
[[nodiscard]] auto select(::sluice::cxx::coro::CoroCqDispatcher& cq_disp,
                          SelectPolicy policy,
                          ::sluice::cxx::coro::CancelToken cancel,
                          Branches&&... branches) noexcept {
    static_assert(sizeof...(Branches) >= 1u, "select requires at least one branch");
    if constexpr (sizeof...(Branches) >= 1u) {
        return detail::make_select_awaiter(
            &cq_disp, policy, cancel, std::forward<Branches>(branches)...);
    }
}

template <typename... Branches>
[[nodiscard]] auto select(::sluice::cxx::coro::CoroCqDispatcher& cq_disp,
                          SelectCursor& cursor,
                          ::sluice::cxx::coro::CancelToken cancel,
                          Branches&&... branches) noexcept {
    static_assert(sizeof...(Branches) >= 1u, "select requires at least one branch");
    if constexpr (sizeof...(Branches) >= 1u) {
        return detail::make_select_awaiter_with_cursor(
            &cq_disp, &cursor.value, cancel, std::forward<Branches>(branches)...);
    }
}

// 3. EnvResumeTarget
template <typename... Branches,
          std::enable_if_t<!detail::FirstIsSelectPolicy<Branches...>::value &&
                               !detail::FirstIsSelectCursor<Branches...>::value,
                           int> = 0>
[[nodiscard]] auto select(EnvResumeTarget target,
                          Branches&&... branches) noexcept {
    static_assert(sizeof...(Branches) >= 1u, "select requires at least one branch");
    if constexpr (sizeof...(Branches) >= 1u) {
        return detail::make_select_awaiter(
            target, SelectPolicy::biased, {}, std::forward<Branches>(branches)...);
    }
}

template <typename... Branches>
[[nodiscard]] auto select(EnvResumeTarget target,
                          SelectPolicy policy,
                          ::sluice::cxx::coro::CancelToken cancel,
                          Branches&&... branches) noexcept {
    static_assert(sizeof...(Branches) >= 1u, "select requires at least one branch");
    if constexpr (sizeof...(Branches) >= 1u) {
        return detail::make_select_awaiter(
            target, policy, cancel, std::forward<Branches>(branches)...);
    }
}

template <typename... Branches>
[[nodiscard]] auto select(EnvResumeTarget target,
                          SelectCursor& cursor,
                          ::sluice::cxx::coro::CancelToken cancel,
                          Branches&&... branches) noexcept {
    static_assert(sizeof...(Branches) >= 1u, "select requires at least one branch");
    if constexpr (sizeof...(Branches) >= 1u) {
        return detail::make_select_awaiter_with_cursor(
            target, &cursor.value, cancel, std::forward<Branches>(branches)...);
    }
}

// 4. Shorthand using CoroEnv resume target
template <typename... Branches,
          std::enable_if_t<sizeof...(Branches) >= 1u &&
                               !detail::FirstIsChannelTarget<Branches...>::value &&
                               !detail::FirstIsSelectPolicy<Branches...>::value &&
                               !detail::FirstIsSelectCursor<Branches...>::value,
                           int> = 0>
[[nodiscard]] auto select(Branches&&... branches) noexcept {
    return detail::make_select_awaiter(
        EnvResumeTarget{}, SelectPolicy::biased, {}, std::forward<Branches>(branches)...);
}

// Convenience shorthand for SelectPolicy::round_robin
template <typename Target, typename... Branches,
          std::enable_if_t<detail::kIsChannelTargetType<Target> &&
                               !detail::FirstIsSelectCursor<Branches...>::value,
                           int> = 0>
[[nodiscard]] auto select_fair(Target&& target, Branches&&... branches) noexcept {
    static_assert(sizeof...(Branches) >= 1u, "select requires at least one branch");
    if constexpr (sizeof...(Branches) >= 1u) {
        return detail::make_select_awaiter(
            detail::normalize_resume_target(std::forward<Target>(target)),
            SelectPolicy::round_robin,
            {},
            std::forward<Branches>(branches)...);
    }
}

template <typename Target, typename... Branches,
          std::enable_if_t<detail::kIsChannelTargetType<Target>, int> = 0>
[[nodiscard]] auto select_fair(Target&& target,
                               SelectCursor& cursor,
                               Branches&&... branches) noexcept {
    static_assert(sizeof...(Branches) >= 1u, "select requires at least one branch");
    if constexpr (sizeof...(Branches) >= 1u) {
        return detail::make_select_awaiter_with_cursor(
            detail::normalize_resume_target(std::forward<Target>(target)),
            &cursor.value,
            {},
            std::forward<Branches>(branches)...);
    }
}

} // namespace coro_ext
} // namespace sluice

#endif // SLUICE_CORO_EXT_SELECT_HPP
