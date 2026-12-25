#ifndef SLUICE_CXX_CORO_STRUCTURED_HPP
#define SLUICE_CXX_CORO_STRUCTURED_HPP

#include <sluice/cxx/coro/awaiters.hpp>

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

namespace sluice {
namespace cxx {
namespace coro {

// ============================================================================
// 8. Structured Concurrency: when_all & CoroScope
// ============================================================================

enum class GroupPolicy : uint8_t {
    fail_fast   = 0u,
    collect_all = 1u,
};

namespace detail {

template <typename T>
struct WhenAllSlotResultImpl {
    using type = Expected<T, Error>;
};

template <>
struct WhenAllSlotResultImpl<void> {
    using type = Status;
};

template <typename U>
struct WhenAllSlotResultImpl<Expected<U, Error>> {
    using type = Expected<U, Error>;
};

template <typename U, typename CustomE>
struct WhenAllSlotResultImpl<Expected<U, CustomE>> {
    static_assert(std::is_same_v<CustomE, Error>,
                  "when_all / CoroScope only supports Expected<U, sluice::cxx::Error> (not custom error types)");
};

enum class ErrorReportPolicy : uint8_t {
    primary_reportable = 0u,
    derived_local_only = 1u,
};

template <typename R>
class SlotStorage {
public:
    SlotStorage() noexcept = default;
    SlotStorage(const SlotStorage&) = delete;
    SlotStorage& operator=(const SlotStorage&) = delete;
    SlotStorage(SlotStorage&&) = delete;
    SlotStorage& operator=(SlotStorage&&) = delete;

    ~SlotStorage() noexcept {
        reset();
    }

    void reset() noexcept {
        if (constructed_) {
            std::launder(reinterpret_cast<R*>(raw_))->~R();
            constructed_ = false;
        }
    }

    template <typename... Args>
    void emplace(Args&&... args) noexcept(std::is_nothrow_constructible_v<R, Args&&...>) {
        assert(!constructed_ && "SlotStorage::emplace called twice");
        ::new (static_cast<void*>(raw_)) R(std::forward<Args>(args)...);
        constructed_ = true;
    }

    [[nodiscard]] bool constructed() const noexcept { return constructed_; }

    [[nodiscard]] R& get() noexcept {
        assert(constructed_ && "SlotStorage::get called when unconstructed");
        return *std::launder(reinterpret_cast<R*>(raw_));
    }

    [[nodiscard]] const R& get() const noexcept {
        assert(constructed_ && "SlotStorage::get called when unconstructed");
        return *std::launder(reinterpret_cast<const R*>(raw_));
    }

    [[nodiscard]] R take() noexcept(std::is_nothrow_move_constructible_v<R>) {
        assert(constructed_ && "SlotStorage::take called when unconstructed");
        return std::move(*std::launder(reinterpret_cast<R*>(raw_)));
    }

private:
    alignas(R) unsigned char raw_[sizeof(R)]{};
    bool                     constructed_ = false;
};

struct TwoTierErrorTracker {
    // P2-m1: mutable so first_error() const never needs const_cast.
    mutable std::atomic_flag lock = ATOMIC_FLAG_INIT;
    bool                     has_primary = false;
    uint32_t                 primary_ord = 0u;
    std::size_t              primary_slot = 0u;
    Error                    primary_err = Error::internal;
    bool                     has_derived = false;
    uint32_t                 derived_ord = 0u;
    std::size_t              derived_slot = 0u;
    Error                    derived_err = Error::cancelled;

    // F1 + P2-M1: Update only under lock; caller invokes group_.report_error / local_cancel_ AFTER unlock!
    // Tie-breaks duplicate ordinals deterministically by (ordinal, slot_idx).
    void record(uint32_t ord, std::size_t slot_idx, Error err, ErrorReportPolicy rp) noexcept {
        SpinLockGuard lk(lock);
        if (rp == ErrorReportPolicy::primary_reportable) {
            if (!has_primary || ord < primary_ord ||
                (ord == primary_ord && slot_idx < primary_slot)) {
                has_primary = true;
                primary_ord = ord;
                primary_slot = slot_idx;
                primary_err = err;
            }
        } else {
            if (!has_derived || ord < derived_ord ||
                (ord == derived_ord && slot_idx < derived_slot)) {
                has_derived = true;
                derived_ord = ord;
                derived_slot = slot_idx;
                derived_err = err;
            }
        }
    }

    [[nodiscard]] MinError first_error() const noexcept {
        SpinLockGuard lk(lock);
        if (has_primary) {
            return MinError{primary_ord, Status(primary_err)};
        }
        if (has_derived) {
            return MinError{derived_ord, Status(derived_err)};
        }
        return MinError{0u, Status::ok()};
    }
};

[[nodiscard]] inline ErrorReportPolicy classify_child_error(Error err) noexcept {
    if (err == Error::cancelled || err == Error::engine_closing) {
        return ErrorReportPolicy::derived_local_only;
    }
    return ErrorReportPolicy::primary_reportable;
}

// F2: Handle [[nodiscard]] Status from group.report_error(ord, err) explicitly.
inline void report_primary_to_group(GroupRef group, uint32_t ord, Error err) noexcept {
    if (!group.valid()) {
        return;
    }
    const Status report_st = group.report_error(ord, err);
    if (!report_st) {
        // Group may already be sealed/cancelled, or fork-poisoned in a child process.
        // Slot and TwoTierErrorTracker already recorded the primary error; nothing further to abort.
        (void)report_st.error();
    }
}

} // namespace detail

template <typename T>
using WhenAllSlotResult = typename detail::WhenAllSlotResultImpl<T>::type;

template <typename... Ts>
struct WhenAllResult {
    std::tuple<WhenAllSlotResult<Ts>...> results{};
    MinError                             first_err{};

    [[nodiscard]] constexpr bool all_ok() const noexcept { return !first_err.has_error(); }
    [[nodiscard]] constexpr MinError first_error() const noexcept { return first_err; }

    template <std::size_t I>
    [[nodiscard]] constexpr auto& get() & noexcept {
        static_assert(I < sizeof...(Ts), "WhenAllResult::get index out of range");
        return std::get<I>(results);
    }

    template <std::size_t I>
    [[nodiscard]] constexpr const auto& get() const& noexcept {
        static_assert(I < sizeof...(Ts), "WhenAllResult::get index out of range");
        return std::get<I>(results);
    }

    template <std::size_t I>
    [[nodiscard]] constexpr auto&& get() && noexcept {
        static_assert(I < sizeof...(Ts), "WhenAllResult::get index out of range");
        return std::get<I>(std::move(results));
    }
};

// --- 8.1 WhenAllAwaiter ---

template <typename ResumeTarget, bool HasGroup, typename... Ts>
class [[nodiscard]] WhenAllAwaiter : public detail::EnvAwareTag {
    static constexpr std::size_t kCount = sizeof...(Ts);
    static constexpr bool kIsCq = std::is_same_v<ResumeTarget, CoroCqDispatcher*>;

    struct SlotMeta {
        TaskNode                            launch_node{};
        detail::OwnedCqRecord<SlotMeta>     cleanup_rec{};
        CoroEnv                             env{};
        WhenAllAwaiter*         parent = nullptr;
        std::coroutine_handle<> child_handle{};
        uint32_t                index = 0u;
        uint32_t                ordinal = 0u;
        bool                    started = false;
        std::atomic<uint8_t>    settled{0u};
    };

public:
    WhenAllAwaiter(ResumeTarget resume_target,
                   GroupRef group,
                   Priority group_prio,
                   GroupPolicy policy,
                   CancelToken parent_cancel,
                   Task<Ts>&&... tasks) noexcept
        : resume_target_(resume_target),
          launch_sched_(default_launch_sched(resume_target)),
          group_(group),
          group_prio_(group_prio),
          policy_(policy),
          parent_cancel_(parent_cancel),
          tasks_(std::move(tasks)...) {}

    WhenAllAwaiter(ResumeTarget resume_target,
                   EngineScheduler launch_sched,
                   GroupRef group,
                   Priority group_prio,
                   GroupPolicy policy,
                   CancelToken parent_cancel,
                   Task<Ts>&&... tasks) noexcept
        : resume_target_(resume_target),
          launch_sched_(launch_sched),
          group_(group),
          group_prio_(group_prio),
          policy_(policy),
          parent_cancel_(parent_cancel),
          tasks_(std::move(tasks)...) {}

    WhenAllAwaiter(const WhenAllAwaiter&) = delete;
    WhenAllAwaiter& operator=(const WhenAllAwaiter&) = delete;
    WhenAllAwaiter(WhenAllAwaiter&&) = delete;
    WhenAllAwaiter& operator=(WhenAllAwaiter&&) = delete;

    ~WhenAllAwaiter() noexcept {
        if (remaining_.load(std::memory_order_acquire) != 0u) {
            ::sluice::cxx::detail::fatal_dtor_error("WhenAllAwaiter", Error::busy);
        }
    }

    void bind_parent_env(const CoroEnv* parent_env) noexcept {
        if (parent_env != nullptr && !parent_cancel_.valid()) {
            parent_cancel_ = parent_env->cancel;
        }
    }

    [[nodiscard]] constexpr bool await_ready() const noexcept { return kCount == 0u; }

    [[nodiscard]] bool await_suspend(std::coroutine_handle<> caller) noexcept {
        if constexpr (kCount == 0u) {
            return false;
        } else {
            parent_coro_ = caller;
            if constexpr (kIsCq) {
                if (!parent_cq_usage_.try_acquire(resume_target_)) {
                    abort_unstarted_children(Error::engine_closing);
                    return false;
                }
                if (resume_target_ == nullptr || !resume_target_->valid() ||
                    (!HasGroup && !launch_sched_.valid())) {
                    parent_cq_usage_.release();
                    abort_unstarted_children(Error::invalid_arg);
                    return false;
                }
            } else {
                if (!resume_target_.valid()) {
                    abort_unstarted_children(Error::invalid_arg);
                    return false;
                }
                auto g = TrackedOpGuard::begin(resume_target_.engine);
                if (!g) {
                    abort_unstarted_children(g.error());
                    return false;
                }
                parent_tracked_ = std::move(*g);
            }
            if constexpr (HasGroup) {
                if (!group_.valid()) {
                    release_parent_guard();
                    abort_unstarted_children(Error::invalid_arg);
                    return false;
                }
            }

            if (parent_cancel_.valid()) {
                if (!parent_cancel_reg_.try_register(
                        parent_cancel_, &WhenAllAwaiter::on_parent_cancel_trampoline, this)) {
                    (void)local_cancel_.request_cancel(Error::cancelled);
                    if constexpr (HasGroup) {
                        (void)group_.request_cancel(0u, Error::cancelled);
                    }
                }
            }

            remaining_.store(1u, std::memory_order_relaxed);
            launch_all(std::make_index_sequence<kCount>{});

            // Release the initiator guard.
            const uint32_t prev = remaining_.fetch_sub(1u, std::memory_order_acq_rel);
            if (prev == 1u) {
                parent_cancel_reg_.unregister();
                release_parent_guard();
                return false;
            }
            return true;
        }
    }

    [[nodiscard]] std::tuple<WhenAllSlotResult<Ts>...> await_resume() noexcept {
        if constexpr (kCount == 0u) {
            return std::tuple<>{};
        } else {
            parent_cancel_reg_.unregister();
            return take_all_results(std::make_index_sequence<kCount>{});
        }
    }

    [[nodiscard]] WhenAllResult<Ts...> await_resume_summary() noexcept {
        if constexpr (kCount == 0u) {
            return WhenAllResult<Ts...>{};
        } else {
            parent_cancel_reg_.unregister();
            return WhenAllResult<Ts...>{
                take_all_results(std::make_index_sequence<kCount>{}),
                err_tracker_.first_error()};
        }
    }

private:
    static constexpr EngineScheduler default_launch_sched(ResumeTarget rt) noexcept {
        if constexpr (kIsCq) {
            (void)rt;
            return EngineScheduler{};
        } else {
            return rt;
        }
    }

    void release_parent_guard() noexcept {
        if constexpr (kIsCq) {
            parent_cq_usage_.release();
        } else {
            (void)parent_tracked_.end();
        }
    }

    static void on_parent_cancel_trampoline(void* ctx) noexcept {
        auto* self = static_cast<WhenAllAwaiter*>(ctx);
        (void)self->local_cancel_.request_cancel(Error::cancelled);
        if constexpr (HasGroup) {
            if (self->group_.valid()) {
                (void)self->group_.request_cancel(0u, Error::cancelled);
            }
        }
    }

    // A2 + F1 + F2 + A8: Unconditional settled.exchange outside assert; unlock before external calls.
    template <std::size_t I, typename Val>
    void finalize_child_success(Val&& val) noexcept {
        const uint8_t old = slots_[I].settled.exchange(1u, std::memory_order_acq_rel);
        assert(old == 0u && "WhenAllAwaiter child settled twice");
        if (old != 0u) {
            ::sluice::cxx::detail::fatal_dtor_error("WhenAllAwaiter::double_settle", Error::internal);
        }
        std::get<I>(results_).emplace(std::forward<Val>(val));
    }

    template <std::size_t I>
    void finalize_child_error(Error err,
                              detail::ErrorReportPolicy report_policy,
                              bool allow_cancel_broadcast = true) noexcept {
        const uint8_t old = slots_[I].settled.exchange(1u, std::memory_order_acq_rel);
        assert(old == 0u && "WhenAllAwaiter child settled twice");
        if (old != 0u) {
            ::sluice::cxx::detail::fatal_dtor_error("WhenAllAwaiter::double_settle", Error::internal);
        }
        std::get<I>(results_).emplace(unexpect, err);
        const uint32_t ord = static_cast<uint32_t>(I);
        // F1 + P2-M1: err_tracker_.record acquires & releases lock before any external call.
        err_tracker_.record(ord, I, err, report_policy);
        if (report_policy == detail::ErrorReportPolicy::primary_reportable) {
            if constexpr (HasGroup) {
                detail::report_primary_to_group(group_, ord, err);
            }
        }
        if (allow_cancel_broadcast && policy_ == GroupPolicy::fail_fast) {
            (void)local_cancel_.request_cancel(Error::cancelled);
        }
    }

    template <std::size_t I>
    void abort_one_unstarted(Error err) noexcept {
        if (auto h = detail::TaskAccess::release_handle(std::get<I>(tasks_))) {
            h.destroy();
        }
        // A8: Skip local_cancel_ broadcast when 0 children were started.
        finalize_child_error<I>(err, detail::ErrorReportPolicy::derived_local_only, false);
    }

    template <std::size_t... Is>
    void abort_unstarted_impl(Error err, std::index_sequence<Is...>) noexcept {
        (abort_one_unstarted<Is>(err), ...);
    }

    void abort_unstarted_children(Error err) noexcept {
        abort_unstarted_impl(err, std::make_index_sequence<kCount>{});
    }

    static void parent_resume_cq_dispatch(CoroCqRecord* rec,
                                          const slc_cq_event_t* /*ev*/) noexcept {
        if constexpr (kIsCq) {
            auto* self = static_cast<detail::OwnedCqRecord<WhenAllAwaiter>*>(rec)->owner;
            const std::coroutine_handle<> h = self->parent_coro_;
            self->parent_cq_usage_.release();
            h.resume();
        } else {
            (void)rec;
        }
    }

    // Unified unit release (used by Unit A, normal Unit B, and pruned Unit B per A3).
    uint32_t release_unit_and_maybe_resume_parent(bool in_cq_drain_context = false) noexcept {
        const uint32_t prev = remaining_.fetch_sub(1u, std::memory_order_acq_rel);
        if (prev != 1u) {
            return prev;
        }
        if constexpr (kIsCq) {
            if (in_cq_drain_context) {
                const std::coroutine_handle<> h = parent_coro_;
                parent_cq_usage_.release();
                h.resume();
            } else {
                parent_resume_rec_.owner = this;
                parent_resume_rec_.dispatch_fn = &WhenAllAwaiter::parent_resume_cq_dispatch;
                resume_target_->enqueue_deferred(&parent_resume_rec_);
            }
        } else {
            const slc_engine_t eng = parent_tracked_.release();
            void* const coro_addr = parent_coro_.address();
            slc_task_node_t* const node_raw = parent_resume_node_.raw();
            const slc_priority_t raw_prio = to_raw_priority(
                resume_target_.priority,
                resume_target_.flags | PriorityFlags::completion_drain | PriorityFlags::scoped_slot);
            const slc_lane_class_t raw_cls =
                static_cast<slc_lane_class_t>(resume_target_.lane_class);

            const slc_err_t post_rc = slc_engine_post_node(
                eng, node_raw, raw_prio, raw_cls, &detail::resume_coro_trampoline, coro_addr, nullptr);
            (void)slc_engine_track_op_end(eng);
            if (post_rc != SLC_OK && post_rc != SLC_ERR_FORK_POISONED) {
                ::sluice::cxx::detail::fatal_dtor_error(
                    "coro::when_all_resume", from_raw_error(post_rc));
            }
        }
        return prev;
    }

    template <std::size_t I>
    static std::coroutine_handle<> child_finish_fn(void* slot_ctx,
                                                   std::coroutine_handle<> self_erased) noexcept {
        using Ti = std::tuple_element_t<I, std::tuple<Ts...>>;
        using HandleT = typename Task<Ti>::handle_type;
        auto* slot = static_cast<SlotMeta*>(slot_ctx);
        WhenAllAwaiter* const parent = slot->parent;
        HandleT h = HandleT::from_address(self_erased.address());

        // B07-R2-01: Move result to stack local, destroy child frame immediately, then single-construct slot.
        if constexpr (std::is_void_v<Ti>) {
            h.destroy();
            parent->template finalize_child_success<I>(Status::ok());
        } else if constexpr (detail::is_sluice_error_expected_v<Ti>) {
            Ti local_res = h.promise().take_result();
            h.destroy();
            if (local_res.has_value()) {
                parent->template finalize_child_success<I>(std::move(local_res));
            } else {
                const Error err = local_res.error();
                parent->template finalize_child_error<I>(err, detail::classify_child_error(err));
            }
        } else {
            Ti local_val = h.promise().take_result();
            h.destroy();
            parent->template finalize_child_success<I>(
                WhenAllSlotResult<Ti>(in_place, std::move(local_val)));
        }

        parent->release_unit_and_maybe_resume_parent(false);
        return std::noop_coroutine();
    }

    static void launch_trampoline(uint32_t, void*, void* ctx) noexcept {
        auto* slot = static_cast<SlotMeta*>(ctx);
        slot->started = true;
        auto h = std::exchange(slot->child_handle, {});
        if (h != nullptr) {
            h.resume();
        }
        SLUICE_CORO_TEST_AFTER_LAUNCH_RESUME();
    }

    template <std::size_t I>
    static void pruned_cleanup_work(uint32_t, void*, void* ctx) noexcept {
        auto* slot = static_cast<SlotMeta*>(ctx);
        WhenAllAwaiter* const parent = slot->parent;
        if (auto h = std::exchange(slot->child_handle, {})) {
            h.destroy();
        }
        parent->template finalize_child_error<I>(
            Error::cancelled, detail::ErrorReportPolicy::derived_local_only);
        SLUICE_CORO_TEST_ON_PRUNED_A_RELEASE();
        (void)parent->release_unit_and_maybe_resume_parent(false);
    }

    template <std::size_t I>
    static void pruned_cleanup_cq_dispatch(CoroCqRecord* rec,
                                           const slc_cq_event_t* /*ev*/) noexcept {
        auto* slot = static_cast<detail::OwnedCqRecord<SlotMeta>*>(rec)->owner;
        WhenAllAwaiter* const parent = slot->parent;
        if (auto h = std::exchange(slot->child_handle, {})) {
            h.destroy();
        }
        parent->template finalize_child_error<I>(
            Error::cancelled, detail::ErrorReportPolicy::derived_local_only);
        // B04-R2-05: Never release parent_cq_usage_ per-child; only final 1->0 releases it.
        SLUICE_CORO_TEST_ON_PRUNED_A_RELEASE();
        (void)parent->release_unit_and_maybe_resume_parent(true);
    }

    // I-01: priority_pool.cc invokes destroy_ctx on BOTH normal (after launch_trampoline returns)
    // and pruned paths. Unit B (the 2nd remaining_ unit per grouped child) keeps `slot` and `parent`
    // alive until this callback finishes releasing Unit B.
    template <std::size_t I>
    static void launch_destroy_ctx(void* ctx) noexcept {
        auto* slot = static_cast<SlotMeta*>(ctx);
        WhenAllAwaiter* const parent = slot->parent;
        if (slot->started) {
            // Normal path: release Unit B.
            (void)parent->release_unit_and_maybe_resume_parent(false);
            return;
        }
        // Pruned path: defer child_handle destruction out of TlsCallbackScope.
        if constexpr (kIsCq) {
            slot->cleanup_rec.owner = slot;
            slot->cleanup_rec.dispatch_fn = &WhenAllAwaiter::pruned_cleanup_cq_dispatch<I>;
            parent->resume_target_->enqueue_deferred(&slot->cleanup_rec);
        } else {
            const slc_priority_t raw_prio = to_raw_priority(
                parent->resume_target_.priority,
                parent->resume_target_.flags | PriorityFlags::completion_drain |
                    PriorityFlags::scoped_slot);
            const slc_lane_class_t raw_cls =
                static_cast<slc_lane_class_t>(parent->resume_target_.lane_class);
            const slc_err_t rc = slc_engine_post_node(
                parent->resume_target_.engine,
                slot->launch_node.raw(),
                raw_prio,
                raw_cls,
                &WhenAllAwaiter::pruned_cleanup_work<I>,
                slot,
                nullptr);
            if (rc == SLC_ERR_FORK_POISONED) {
                return;
            }
            if (rc != SLC_OK) {
                ::sluice::cxx::detail::fatal_dtor_error(
                    "coro::pruned_cleanup_post", from_raw_error(rc));
            }
        }
        SLUICE_CORO_TEST_BEFORE_PRUNED_B_RELEASE();
        // A3: Unit B MUST use release_unit_and_maybe_resume_parent() in case cleanup already ran!
        const uint32_t prev = parent->release_unit_and_maybe_resume_parent(false);
        SLUICE_CORO_TEST_AFTER_PRUNED_B_RELEASE(prev);
    }

    template <std::size_t I>
    void launch_one() noexcept {
        auto& task = std::get<I>(tasks_);
        const bool oom = detail::TaskAccess::alloc_failed(task);
        auto child_h = detail::TaskAccess::release_handle(task);
        SlotMeta& slot = slots_[I];
        slot.parent = this;
        slot.index = static_cast<uint32_t>(I);
        slot.ordinal = static_cast<uint32_t>(I);

        if (oom || child_h == nullptr) {
            finalize_child_error<I>(
                oom ? Error::no_mem : Error::invalid_arg,
                detail::ErrorReportPolicy::primary_reportable);
            return;
        }

        slot.env.group = HasGroup ? group_ : GroupRef{};
        slot.env.ordinal = static_cast<uint32_t>(I);
        slot.env.cancel = local_cancel_.token();
        if constexpr (kIsCq) {
            slot.env.cq_disp = resume_target_;
            if constexpr (!HasGroup) {
                slot.env.engine_sched = &launch_sched_;
            }
        } else {
            slot.env.engine_sched = &resume_target_;
        }
        child_h.promise().set_env(&slot.env);
        child_h.promise().bind_group_child(
            detail::GroupChildHook{&WhenAllAwaiter::child_finish_fn<I>, &slot});

        if constexpr (!HasGroup) {
            remaining_.fetch_add(1u, std::memory_order_acq_rel);
            const slc_priority_t raw_prio = to_raw_priority(
                launch_sched_.priority,
                launch_sched_.flags | PriorityFlags::scoped_slot);
            const slc_lane_class_t raw_cls =
                static_cast<slc_lane_class_t>(launch_sched_.lane_class);
            const slc_err_t rc = slc_engine_post_node(
                launch_sched_.engine,
                slot.launch_node.raw(),
                raw_prio,
                raw_cls,
                &detail::resume_coro_trampoline,
                child_h.address(),
                nullptr);
            if (rc < 0) {
                child_h.destroy();
                const Error err = from_raw_error(rc);
                finalize_child_error<I>(err, detail::classify_child_error(err));
                remaining_.fetch_sub(1u, std::memory_order_acq_rel);
            }
        } else {
            remaining_.fetch_add(2u, std::memory_order_acq_rel);
            slot.child_handle = std::exchange(child_h, {});
            slot.started = false;
            const slc_priority_t raw_prio =
                to_raw_priority(group_prio_, PriorityFlags::scoped_slot);
            const slc_err_t rc = slc_group_submit_node(
                group_.native_handle(),
                slot.launch_node.raw(),
                static_cast<uint32_t>(I),
                raw_prio,
                nullptr,
                0u,
                &WhenAllAwaiter::launch_trampoline,
                &slot,
                &WhenAllAwaiter::launch_destroy_ctx<I>);
            if (rc < 0) {
                if (auto h = std::exchange(slot.child_handle, {})) {
                    h.destroy();
                }
                const Error err = from_raw_error(rc);
                finalize_child_error<I>(err, detail::classify_child_error(err));
                remaining_.fetch_sub(2u, std::memory_order_acq_rel);
            }
        }
    }

    template <std::size_t... Is>
    void launch_all(std::index_sequence<Is...>) noexcept {
        (launch_one<Is>(), ...);
    }

    template <std::size_t... Is>
    std::tuple<WhenAllSlotResult<Ts>...> take_all_results(std::index_sequence<Is...>) noexcept {
        return std::tuple<WhenAllSlotResult<Ts>...>(std::get<Is>(results_).take()...);
    }

    ResumeTarget                                   resume_target_{};
    EngineScheduler                                launch_sched_{};
    GroupRef                                       group_{};
    Priority                                       group_prio_ = Priority::p1_compute;
    GroupPolicy                                    policy_ = GroupPolicy::fail_fast;
    CancelToken                                    parent_cancel_{};
    std::tuple<Task<Ts>...>                        tasks_;
    std::tuple<detail::SlotStorage<WhenAllSlotResult<Ts>>...> results_{};
    SlotMeta                                       slots_[kCount > 0u ? kCount : 1u]{};
    CancelSource                                   local_cancel_{};
    CancelCallbackNode                             parent_cancel_reg_{};
    TaskNode                                       parent_resume_node_{};
    detail::OwnedCqRecord<WhenAllAwaiter>          parent_resume_rec_{};
    TrackedOpGuard                                 parent_tracked_{};
    detail::CoroCqUsageGuard                       parent_cq_usage_{};
    std::coroutine_handle<>                        parent_coro_{};
    std::atomic<uint32_t>                          remaining_{0u};
    detail::TwoTierErrorTracker                    err_tracker_{};
};

// Independent Engine fan-out overloads
template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (RaceableTaskValue<Ts> && ...)
#endif
[[nodiscard]] inline WhenAllAwaiter<EngineScheduler, false, Ts...> when_all(
    EngineScheduler sched,
    GroupPolicy policy,
    CancelToken parent_cancel,
    Task<Ts>&&... tasks) noexcept {
    return WhenAllAwaiter<EngineScheduler, false, Ts...>(
        sched, GroupRef{}, sched.priority, policy, parent_cancel, std::move(tasks)...);
}

template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (RaceableTaskValue<Ts> && ...)
#endif
[[nodiscard]] inline WhenAllAwaiter<EngineScheduler, false, Ts...> when_all(
    EngineScheduler sched,
    Task<Ts>&&... tasks) noexcept {
    return when_all(sched, GroupPolicy::fail_fast, CancelToken{}, std::move(tasks)...);
}

// TaskGroup-coordinated fan-out overloads (Engine resume)
template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (RaceableTaskValue<Ts> && ...)
#endif
[[nodiscard]] inline WhenAllAwaiter<EngineScheduler, true, Ts...> when_all(
    TaskGroup& group,
    Priority prio,
    EngineScheduler resume_sched,
    GroupPolicy policy,
    CancelToken parent_cancel,
    Task<Ts>&&... tasks) noexcept {
    return WhenAllAwaiter<EngineScheduler, true, Ts...>(
        resume_sched, group.ref(), prio, policy, parent_cancel, std::move(tasks)...);
}

template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (RaceableTaskValue<Ts> && ...)
#endif
[[nodiscard]] inline WhenAllAwaiter<EngineScheduler, true, Ts...> when_all(
    TaskGroup& group,
    Priority prio,
    EngineScheduler resume_sched,
    Task<Ts>&&... tasks) noexcept {
    return when_all(group, prio, resume_sched, GroupPolicy::fail_fast, CancelToken{}, std::move(tasks)...);
}

// TaskGroup-coordinated fan-out overloads (CQ resume)
template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (RaceableTaskValue<Ts> && ...)
#endif
[[nodiscard]] inline WhenAllAwaiter<CoroCqDispatcher*, true, Ts...> when_all(
    TaskGroup& group,
    Priority prio,
    CoroCqDispatcher& resume_cq_disp,
    GroupPolicy policy,
    CancelToken parent_cancel,
    Task<Ts>&&... tasks) noexcept {
    return WhenAllAwaiter<CoroCqDispatcher*, true, Ts...>(
        &resume_cq_disp, group.ref(), prio, policy, parent_cancel, std::move(tasks)...);
}

template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (RaceableTaskValue<Ts> && ...)
#endif
[[nodiscard]] inline WhenAllAwaiter<CoroCqDispatcher*, true, Ts...> when_all(
    TaskGroup& group,
    Priority prio,
    CoroCqDispatcher& resume_cq_disp,
    Task<Ts>&&... tasks) noexcept {
    return when_all(group, prio, resume_cq_disp, GroupPolicy::fail_fast, CancelToken{}, std::move(tasks)...);
}

// Track 3A (v0.8.2): Independent Engine fan-out with CQ resume (ungrouped CQ parity)
template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (RaceableTaskValue<Ts> && ...)
#endif
[[nodiscard]] inline WhenAllAwaiter<CoroCqDispatcher*, false, Ts...> when_all(
    CoroCqDispatcher& resume_cq_disp,
    EngineScheduler launch_sched,
    GroupPolicy policy,
    CancelToken parent_cancel,
    Task<Ts>&&... tasks) noexcept {
    return WhenAllAwaiter<CoroCqDispatcher*, false, Ts...>(
        &resume_cq_disp, launch_sched, GroupRef{}, launch_sched.priority,
        policy, parent_cancel, std::move(tasks)...);
}

template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (RaceableTaskValue<Ts> && ...)
#endif
[[nodiscard]] inline WhenAllAwaiter<CoroCqDispatcher*, false, Ts...> when_all(
    CoroCqDispatcher& resume_cq_disp,
    EngineScheduler launch_sched,
    Task<Ts>&&... tasks) noexcept {
    return when_all(
        resume_cq_disp, launch_sched, GroupPolicy::fail_fast, CancelToken{}, std::move(tasks)...);
}

namespace detail {

template <typename ResumeTarget, bool HasGroup, typename... Ts, std::size_t... Is>
[[nodiscard]] inline WhenAllAwaiter<ResumeTarget, HasGroup, Ts...> make_when_all_from_tuple(
    ResumeTarget resume_target,
    EngineScheduler launch_sched,
    GroupRef group,
    Priority prio,
    GroupPolicy policy,
    CancelToken parent_cancel,
    std::tuple<Task<Ts>...>&& tasks,
    std::index_sequence<Is...>) noexcept {
    return WhenAllAwaiter<ResumeTarget, HasGroup, Ts...>(
        resume_target, launch_sched, group, prio, policy, parent_cancel,
        std::move(std::get<Is>(tasks))...);
}

} // namespace detail

// Track 3A (v0.8.2): Tuple-unpacking when_all overloads for all 4 dispatch modes
template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (RaceableTaskValue<Ts> && ...)
#endif
[[nodiscard]] inline WhenAllAwaiter<EngineScheduler, false, Ts...> when_all(
    EngineScheduler sched,
    GroupPolicy policy,
    CancelToken parent_cancel,
    std::tuple<Task<Ts>...>&& tasks) noexcept {
    return detail::make_when_all_from_tuple<EngineScheduler, false>(
        sched, sched, GroupRef{}, sched.priority, policy, parent_cancel,
        std::move(tasks), std::make_index_sequence<sizeof...(Ts)>{});
}

template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (RaceableTaskValue<Ts> && ...)
#endif
[[nodiscard]] inline WhenAllAwaiter<EngineScheduler, false, Ts...> when_all(
    EngineScheduler sched,
    std::tuple<Task<Ts>...>&& tasks) noexcept {
    return when_all(sched, GroupPolicy::fail_fast, CancelToken{}, std::move(tasks));
}

template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (RaceableTaskValue<Ts> && ...)
#endif
[[nodiscard]] inline WhenAllAwaiter<EngineScheduler, true, Ts...> when_all(
    TaskGroup& group,
    Priority prio,
    EngineScheduler resume_sched,
    GroupPolicy policy,
    CancelToken parent_cancel,
    std::tuple<Task<Ts>...>&& tasks) noexcept {
    return detail::make_when_all_from_tuple<EngineScheduler, true>(
        resume_sched, resume_sched, group.ref(), prio, policy, parent_cancel,
        std::move(tasks), std::make_index_sequence<sizeof...(Ts)>{});
}

template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (RaceableTaskValue<Ts> && ...)
#endif
[[nodiscard]] inline WhenAllAwaiter<EngineScheduler, true, Ts...> when_all(
    TaskGroup& group,
    Priority prio,
    EngineScheduler resume_sched,
    std::tuple<Task<Ts>...>&& tasks) noexcept {
    return when_all(group, prio, resume_sched, GroupPolicy::fail_fast, CancelToken{}, std::move(tasks));
}

template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (RaceableTaskValue<Ts> && ...)
#endif
[[nodiscard]] inline WhenAllAwaiter<CoroCqDispatcher*, false, Ts...> when_all(
    CoroCqDispatcher& resume_cq_disp,
    EngineScheduler launch_sched,
    GroupPolicy policy,
    CancelToken parent_cancel,
    std::tuple<Task<Ts>...>&& tasks) noexcept {
    return detail::make_when_all_from_tuple<CoroCqDispatcher*, false>(
        &resume_cq_disp, launch_sched, GroupRef{}, launch_sched.priority, policy, parent_cancel,
        std::move(tasks), std::make_index_sequence<sizeof...(Ts)>{});
}

template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (RaceableTaskValue<Ts> && ...)
#endif
[[nodiscard]] inline WhenAllAwaiter<CoroCqDispatcher*, false, Ts...> when_all(
    CoroCqDispatcher& resume_cq_disp,
    EngineScheduler launch_sched,
    std::tuple<Task<Ts>...>&& tasks) noexcept {
    return when_all(
        resume_cq_disp, launch_sched, GroupPolicy::fail_fast, CancelToken{}, std::move(tasks));
}

template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (RaceableTaskValue<Ts> && ...)
#endif
[[nodiscard]] inline WhenAllAwaiter<CoroCqDispatcher*, true, Ts...> when_all(
    TaskGroup& group,
    Priority prio,
    CoroCqDispatcher& resume_cq_disp,
    GroupPolicy policy,
    CancelToken parent_cancel,
    std::tuple<Task<Ts>...>&& tasks) noexcept {
    return detail::make_when_all_from_tuple<CoroCqDispatcher*, true>(
        &resume_cq_disp, EngineScheduler{}, group.ref(), prio, policy, parent_cancel,
        std::move(tasks), std::make_index_sequence<sizeof...(Ts)>{});
}

template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (RaceableTaskValue<Ts> && ...)
#endif
[[nodiscard]] inline WhenAllAwaiter<CoroCqDispatcher*, true, Ts...> when_all(
    TaskGroup& group,
    Priority prio,
    CoroCqDispatcher& resume_cq_disp,
    std::tuple<Task<Ts>...>&& tasks) noexcept {
    return when_all(group, prio, resume_cq_disp, GroupPolicy::fail_fast, CancelToken{}, std::move(tasks));
}

// Track 3A (v0.8.2): WhenAllSettledAwaiter & when_all_settled returning WhenAllResult<Ts...>
template <typename ResumeTarget, bool HasGroup, typename... Ts>
class [[nodiscard]] WhenAllSettledAwaiter : public detail::EnvAwareTag {
public:
    WhenAllSettledAwaiter(ResumeTarget resume_target,
                          EngineScheduler launch_sched,
                          GroupRef group,
                          Priority group_prio,
                          GroupPolicy policy,
                          CancelToken parent_cancel,
                          Task<Ts>&&... tasks) noexcept
        : inner_(resume_target, launch_sched, group, group_prio, policy, parent_cancel,
                 std::move(tasks)...) {}

    WhenAllSettledAwaiter(const WhenAllSettledAwaiter&) = delete;
    WhenAllSettledAwaiter& operator=(const WhenAllSettledAwaiter&) = delete;
    WhenAllSettledAwaiter(WhenAllSettledAwaiter&&) = delete;
    WhenAllSettledAwaiter& operator=(WhenAllSettledAwaiter&&) = delete;

    void bind_parent_env(const CoroEnv* parent_env) noexcept {
        inner_.bind_parent_env(parent_env);
    }

    [[nodiscard]] constexpr bool await_ready() const noexcept { return inner_.await_ready(); }
    [[nodiscard]] bool await_suspend(std::coroutine_handle<> caller) noexcept {
        return inner_.await_suspend(caller);
    }
    [[nodiscard]] WhenAllResult<Ts...> await_resume() noexcept {
        return inner_.await_resume_summary();
    }

private:
    WhenAllAwaiter<ResumeTarget, HasGroup, Ts...> inner_;
};

namespace detail {

template <typename ResumeTarget, bool HasGroup, typename... Ts, std::size_t... Is>
[[nodiscard]] inline WhenAllSettledAwaiter<ResumeTarget, HasGroup, Ts...>
make_when_all_settled_from_tuple(
    ResumeTarget resume_target,
    EngineScheduler launch_sched,
    GroupRef group,
    Priority prio,
    GroupPolicy policy,
    CancelToken parent_cancel,
    std::tuple<Task<Ts>...>&& tasks,
    std::index_sequence<Is...>) noexcept {
    return WhenAllSettledAwaiter<ResumeTarget, HasGroup, Ts...>(
        resume_target, launch_sched, group, prio, policy, parent_cancel,
        std::move(std::get<Is>(tasks))...);
}

} // namespace detail

template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (RaceableTaskValue<Ts> && ...)
#endif
[[nodiscard]] inline WhenAllSettledAwaiter<EngineScheduler, false, Ts...> when_all_settled(
    EngineScheduler sched,
    GroupPolicy policy,
    CancelToken parent_cancel,
    Task<Ts>&&... tasks) noexcept {
    return WhenAllSettledAwaiter<EngineScheduler, false, Ts...>(
        sched, sched, GroupRef{}, sched.priority, policy, parent_cancel, std::move(tasks)...);
}

template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (RaceableTaskValue<Ts> && ...)
#endif
[[nodiscard]] inline WhenAllSettledAwaiter<EngineScheduler, false, Ts...> when_all_settled(
    EngineScheduler sched,
    Task<Ts>&&... tasks) noexcept {
    return when_all_settled(sched, GroupPolicy::collect_all, CancelToken{}, std::move(tasks)...);
}

template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (RaceableTaskValue<Ts> && ...)
#endif
[[nodiscard]] inline WhenAllSettledAwaiter<EngineScheduler, true, Ts...> when_all_settled(
    TaskGroup& group,
    Priority prio,
    EngineScheduler resume_sched,
    GroupPolicy policy,
    CancelToken parent_cancel,
    Task<Ts>&&... tasks) noexcept {
    return WhenAllSettledAwaiter<EngineScheduler, true, Ts...>(
        resume_sched, resume_sched, group.ref(), prio, policy, parent_cancel, std::move(tasks)...);
}

template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (RaceableTaskValue<Ts> && ...)
#endif
[[nodiscard]] inline WhenAllSettledAwaiter<EngineScheduler, true, Ts...> when_all_settled(
    TaskGroup& group,
    Priority prio,
    EngineScheduler resume_sched,
    Task<Ts>&&... tasks) noexcept {
    return when_all_settled(
        group, prio, resume_sched, GroupPolicy::collect_all, CancelToken{}, std::move(tasks)...);
}

template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (RaceableTaskValue<Ts> && ...)
#endif
[[nodiscard]] inline WhenAllSettledAwaiter<CoroCqDispatcher*, false, Ts...> when_all_settled(
    CoroCqDispatcher& resume_cq_disp,
    EngineScheduler launch_sched,
    GroupPolicy policy,
    CancelToken parent_cancel,
    Task<Ts>&&... tasks) noexcept {
    return WhenAllSettledAwaiter<CoroCqDispatcher*, false, Ts...>(
        &resume_cq_disp, launch_sched, GroupRef{}, launch_sched.priority,
        policy, parent_cancel, std::move(tasks)...);
}

template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (RaceableTaskValue<Ts> && ...)
#endif
[[nodiscard]] inline WhenAllSettledAwaiter<CoroCqDispatcher*, false, Ts...> when_all_settled(
    CoroCqDispatcher& resume_cq_disp,
    EngineScheduler launch_sched,
    Task<Ts>&&... tasks) noexcept {
    return when_all_settled(
        resume_cq_disp, launch_sched, GroupPolicy::collect_all, CancelToken{}, std::move(tasks)...);
}

template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (RaceableTaskValue<Ts> && ...)
#endif
[[nodiscard]] inline WhenAllSettledAwaiter<CoroCqDispatcher*, true, Ts...> when_all_settled(
    TaskGroup& group,
    Priority prio,
    CoroCqDispatcher& resume_cq_disp,
    GroupPolicy policy,
    CancelToken parent_cancel,
    Task<Ts>&&... tasks) noexcept {
    return WhenAllSettledAwaiter<CoroCqDispatcher*, true, Ts...>(
        &resume_cq_disp, EngineScheduler{}, group.ref(), prio, policy, parent_cancel, std::move(tasks)...);
}

template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (RaceableTaskValue<Ts> && ...)
#endif
[[nodiscard]] inline WhenAllSettledAwaiter<CoroCqDispatcher*, true, Ts...> when_all_settled(
    TaskGroup& group,
    Priority prio,
    CoroCqDispatcher& resume_cq_disp,
    Task<Ts>&&... tasks) noexcept {
    return when_all_settled(
        group, prio, resume_cq_disp, GroupPolicy::collect_all, CancelToken{}, std::move(tasks)...);
}

// Tuple overloads for when_all_settled
template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (RaceableTaskValue<Ts> && ...)
#endif
[[nodiscard]] inline WhenAllSettledAwaiter<EngineScheduler, false, Ts...> when_all_settled(
    EngineScheduler sched,
    GroupPolicy policy,
    CancelToken parent_cancel,
    std::tuple<Task<Ts>...>&& tasks) noexcept {
    return detail::make_when_all_settled_from_tuple<EngineScheduler, false>(
        sched, sched, GroupRef{}, sched.priority, policy, parent_cancel,
        std::move(tasks), std::make_index_sequence<sizeof...(Ts)>{});
}

template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (RaceableTaskValue<Ts> && ...)
#endif
[[nodiscard]] inline WhenAllSettledAwaiter<EngineScheduler, false, Ts...> when_all_settled(
    EngineScheduler sched,
    std::tuple<Task<Ts>...>&& tasks) noexcept {
    return when_all_settled(sched, GroupPolicy::collect_all, CancelToken{}, std::move(tasks));
}

template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (RaceableTaskValue<Ts> && ...)
#endif
[[nodiscard]] inline WhenAllSettledAwaiter<CoroCqDispatcher*, false, Ts...> when_all_settled(
    CoroCqDispatcher& resume_cq_disp,
    EngineScheduler launch_sched,
    GroupPolicy policy,
    CancelToken parent_cancel,
    std::tuple<Task<Ts>...>&& tasks) noexcept {
    return detail::make_when_all_settled_from_tuple<CoroCqDispatcher*, false>(
        &resume_cq_disp, launch_sched, GroupRef{}, launch_sched.priority, policy, parent_cancel,
        std::move(tasks), std::make_index_sequence<sizeof...(Ts)>{});
}

template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (RaceableTaskValue<Ts> && ...)
#endif
[[nodiscard]] inline WhenAllSettledAwaiter<CoroCqDispatcher*, false, Ts...> when_all_settled(
    CoroCqDispatcher& resume_cq_disp,
    EngineScheduler launch_sched,
    std::tuple<Task<Ts>...>&& tasks) noexcept {
    return when_all_settled(
        resume_cq_disp, launch_sched, GroupPolicy::collect_all, CancelToken{}, std::move(tasks));
}

// Track 3A (v0.8.2): Zero-alloc awaitable lifting (to_task)
namespace detail {

template <typename A>
[[nodiscard]] auto resolve_lift_awaiter(A&& a) noexcept {
    if constexpr (requires { std::forward<A>(a).operator co_await(); }) {
        return std::forward<A>(a).operator co_await();
    } else if constexpr (requires { operator co_await(std::forward<A>(a)); }) {
        return operator co_await(std::forward<A>(a));
    } else {
        return std::forward<A>(a);
    }
}

template <typename A>
using LiftAwaiterResumeT =
    std::decay_t<decltype(resolve_lift_awaiter(std::declval<A&&>()).await_resume())>;

} // namespace detail

template <typename Arena, typename Aw>
#if SLUICE_CXX_HAS_CONCEPTS
    requires CoroFrameArena<Arena>
#endif
[[nodiscard]] inline Task<detail::LiftAwaiterResumeT<std::decay_t<Aw>>> to_task(
    std::allocator_arg_t, Arena& /*arena*/, Aw aw) noexcept {
    co_return co_await std::move(aw);
}

#if SLUICE_CXX_CORO_DEFAULT_HEAP_ENABLED
template <typename Aw>
[[nodiscard]] inline Task<detail::LiftAwaiterResumeT<std::decay_t<Aw>>> to_task(Aw aw) noexcept {
    co_return co_await std::move(aw);
}
#endif

// --- 8.1b Zero-Allocation Structured Concurrency: when_any ---

enum class RacePolicy : uint8_t {
    first_settled = 0u,
    first_success = 1u,
};

template <typename... Ts>
struct WhenAnyResult {
    static constexpr std::size_t kNoWinner = static_cast<std::size_t>(-1);

    std::size_t winner_index = kNoWinner;
    std::tuple<WhenAllSlotResult<Ts>...> results{};

    [[nodiscard]] constexpr bool has_winner() const noexcept {
        return winner_index != kNoWinner;
    }

    template <std::size_t I>
    [[nodiscard]] constexpr bool winner_is() const noexcept {
        static_assert(I < sizeof...(Ts), "WhenAnyResult::winner_is index out of range");
        return winner_index == I;
    }

    template <std::size_t I>
    [[nodiscard]] constexpr auto& get() & noexcept {
        static_assert(I < sizeof...(Ts), "WhenAnyResult::get index out of range");
        return std::get<I>(results);
    }

    template <std::size_t I>
    [[nodiscard]] constexpr const auto& get() const& noexcept {
        static_assert(I < sizeof...(Ts), "WhenAnyResult::get index out of range");
        return std::get<I>(results);
    }

    template <std::size_t I>
    [[nodiscard]] constexpr auto&& get() && noexcept {
        static_assert(I < sizeof...(Ts), "WhenAnyResult::get index out of range");
        return std::get<I>(std::move(results));
    }

    [[nodiscard]] MinError first_error() const noexcept {
        bool has_primary = false;
        uint32_t primary_ord = 0u;
        Error primary_err = Error::internal;
        bool has_derived = false;
        uint32_t derived_ord = 0u;
        Error derived_err = Error::cancelled;
        scan_errors(std::make_index_sequence<sizeof...(Ts)>{},
                    has_primary, primary_ord, primary_err,
                    has_derived, derived_ord, derived_err);
        if (has_primary) {
            return MinError{primary_ord, Status(primary_err)};
        }
        if (has_derived) {
            return MinError{derived_ord, Status(derived_err)};
        }
        return MinError{0u, Status::ok()};
    }

private:
    template <std::size_t I>
    void inspect_one_error(bool& has_primary, uint32_t& primary_ord, Error& primary_err,
                           bool& has_derived, uint32_t& derived_ord, Error& derived_err) const noexcept {
        const auto& slot = std::get<I>(results);
        if (!slot.has_value()) {
            const Error err = slot.error();
            if (detail::classify_child_error(err) == detail::ErrorReportPolicy::primary_reportable) {
                if (!has_primary) {
                    has_primary = true;
                    primary_ord = static_cast<uint32_t>(I);
                    primary_err = err;
                }
            } else if (!has_derived) {
                has_derived = true;
                derived_ord = static_cast<uint32_t>(I);
                derived_err = err;
            }
        }
    }

    template <std::size_t... Is>
    void scan_errors(std::index_sequence<Is...>,
                     bool& has_primary, uint32_t& primary_ord, Error& primary_err,
                     bool& has_derived, uint32_t& derived_ord, Error& derived_err) const noexcept {
        (inspect_one_error<Is>(has_primary, primary_ord, primary_err,
                               has_derived, derived_ord, derived_err), ...);
    }
};

template <typename ResumeTarget, typename... Ts>
class [[nodiscard]] WhenAnyAwaiter {
    static_assert(sizeof...(Ts) >= 1u, "when_any requires at least one Task");
    static constexpr std::size_t kCount = sizeof...(Ts);
    static constexpr std::size_t kNoWinner = WhenAnyResult<Ts...>::kNoWinner;
    static constexpr bool kIsCq = std::is_same_v<ResumeTarget, CoroCqDispatcher*>;

    struct SlotMeta {
        TaskNode                launch_node{};
        CoroEnv                 env{};
        WhenAnyAwaiter*         parent = nullptr;
        uint32_t                index = 0u;
        std::atomic<uint8_t>    settled{0u};
    };

public:
    WhenAnyAwaiter(ResumeTarget resume_target,
                   EngineScheduler launch_sched,
                   RacePolicy policy,
                   CancelToken parent_cancel,
                   Task<Ts>&&... tasks) noexcept
        : resume_target_(resume_target),
          launch_sched_(launch_sched),
          policy_(policy),
          parent_cancel_(parent_cancel),
          tasks_(std::move(tasks)...) {}

    WhenAnyAwaiter(const WhenAnyAwaiter&) = delete;
    WhenAnyAwaiter& operator=(const WhenAnyAwaiter&) = delete;
    WhenAnyAwaiter(WhenAnyAwaiter&&) = delete;
    WhenAnyAwaiter& operator=(WhenAnyAwaiter&&) = delete;

    ~WhenAnyAwaiter() noexcept {
        if (remaining_.load(std::memory_order_acquire) != 0u) {
            ::sluice::cxx::detail::fatal_dtor_error("WhenAnyAwaiter", Error::busy);
        }
    }

    [[nodiscard]] constexpr bool await_ready() const noexcept { return false; }

    [[nodiscard]] bool await_suspend(std::coroutine_handle<> caller) noexcept {
        parent_coro_ = caller;
        if constexpr (kIsCq) {
            if (!parent_cq_usage_.try_acquire(resume_target_)) {
                abort_unstarted_children(Error::engine_closing);
                return false;
            }
            if (resume_target_ == nullptr || !resume_target_->valid() || !launch_sched_.valid()) {
                parent_cq_usage_.release();
                abort_unstarted_children(Error::invalid_arg);
                return false;
            }
        } else {
            if (!launch_sched_.valid()) {
                abort_unstarted_children(Error::invalid_arg);
                return false;
            }
            auto g = TrackedOpGuard::begin(launch_sched_.engine);
            if (!g) {
                abort_unstarted_children(g.error());
                return false;
            }
            parent_tracked_ = std::move(*g);
        }

        if (parent_cancel_.valid()) {
            if (!parent_cancel_reg_.try_register(
                    parent_cancel_, &WhenAnyAwaiter::on_parent_cancel_trampoline, this)) {
                (void)local_cancel_.request_cancel(Error::cancelled);
            }
        }

        remaining_.store(1u, std::memory_order_relaxed);
        launch_all(std::make_index_sequence<kCount>{});

        const uint32_t prev = remaining_.fetch_sub(1u, std::memory_order_acq_rel);
        if (prev == 1u) {
            parent_cancel_reg_.unregister();
            release_parent_guard();
            return false;
        }
        return true;
    }

    [[nodiscard]] WhenAnyResult<Ts...> await_resume() noexcept {
        parent_cancel_reg_.unregister();
        return WhenAnyResult<Ts...>{
            winner_index_.load(std::memory_order_acquire),
            take_all_results(std::make_index_sequence<kCount>{})};
    }

private:
    void release_parent_guard() noexcept {
        if constexpr (kIsCq) {
            parent_cq_usage_.release();
        } else {
            (void)parent_tracked_.end();
        }
    }

    static void on_parent_cancel_trampoline(void* ctx) noexcept {
        auto* self = static_cast<WhenAnyAwaiter*>(ctx);
        (void)self->local_cancel_.request_cancel(Error::cancelled);
    }

    template <std::size_t I>
    void try_claim_winner() noexcept {
        std::size_t expected = kNoWinner;
        if (winner_index_.compare_exchange_strong(
                expected, I, std::memory_order_acq_rel, std::memory_order_acquire)) {
            (void)local_cancel_.request_cancel(Error::cancelled);
        }
    }

    template <std::size_t I, typename Val>
    void finalize_child_success(Val&& val) noexcept {
        const uint8_t old = slots_[I].settled.exchange(1u, std::memory_order_acq_rel);
        assert(old == 0u && "WhenAnyAwaiter child settled twice");
        if (old != 0u) {
            ::sluice::cxx::detail::fatal_dtor_error("WhenAnyAwaiter::double_settle", Error::internal);
        }
        std::get<I>(results_).emplace(std::forward<Val>(val));
    }

    template <std::size_t I>
    void finalize_child_error(Error err, detail::ErrorReportPolicy report_policy) noexcept {
        const uint8_t old = slots_[I].settled.exchange(1u, std::memory_order_acq_rel);
        assert(old == 0u && "WhenAnyAwaiter child settled twice");
        if (old != 0u) {
            ::sluice::cxx::detail::fatal_dtor_error("WhenAnyAwaiter::double_settle", Error::internal);
        }
        std::get<I>(results_).emplace(unexpect, err);
        err_tracker_.record(static_cast<uint32_t>(I), I, err, report_policy);
    }

    template <std::size_t I>
    void abort_one_unstarted(Error err) noexcept {
        if (auto h = detail::TaskAccess::release_handle(std::get<I>(tasks_))) {
            h.destroy();
        }
        finalize_child_error<I>(err, detail::ErrorReportPolicy::derived_local_only);
    }

    template <std::size_t... Is>
    void abort_unstarted_impl(Error err, std::index_sequence<Is...>) noexcept {
        (abort_one_unstarted<Is>(err), ...);
    }

    void abort_unstarted_children(Error err) noexcept {
        abort_unstarted_impl(err, std::make_index_sequence<kCount>{});
    }

    static void parent_resume_cq_dispatch(CoroCqRecord* rec,
                                          const slc_cq_event_t* /*ev*/) noexcept {
        if constexpr (kIsCq) {
            auto* self = static_cast<detail::OwnedCqRecord<WhenAnyAwaiter>*>(rec)->owner;
            const std::coroutine_handle<> h = self->parent_coro_;
            self->parent_cq_usage_.release();
            h.resume();
        } else {
            (void)rec;
        }
    }

    uint32_t release_unit_and_maybe_resume_parent() noexcept {
        const uint32_t prev = remaining_.fetch_sub(1u, std::memory_order_acq_rel);
        if (prev != 1u) {
            return prev;
        }
        if constexpr (kIsCq) {
            parent_resume_rec_.owner = this;
            parent_resume_rec_.dispatch_fn = &WhenAnyAwaiter::parent_resume_cq_dispatch;
            resume_target_->enqueue_deferred(&parent_resume_rec_);
        } else {
            const slc_engine_t eng = parent_tracked_.release();
            void* const coro_addr = parent_coro_.address();
            slc_task_node_t* const node_raw = parent_resume_node_.raw();
            const slc_priority_t raw_prio = to_raw_priority(
                launch_sched_.priority,
                launch_sched_.flags | PriorityFlags::completion_drain | PriorityFlags::scoped_slot);
            const slc_lane_class_t raw_cls =
                static_cast<slc_lane_class_t>(launch_sched_.lane_class);

            const slc_err_t post_rc = slc_engine_post_node(
                eng, node_raw, raw_prio, raw_cls, &detail::resume_coro_trampoline, coro_addr, nullptr);
            (void)slc_engine_track_op_end(eng);
            if (post_rc != SLC_OK && post_rc != SLC_ERR_FORK_POISONED) {
                ::sluice::cxx::detail::fatal_dtor_error(
                    "coro::when_any_resume", from_raw_error(post_rc));
            }
        }
        return prev;
    }

    template <std::size_t I>
    static std::coroutine_handle<> child_finish_fn(void* slot_ctx,
                                                   std::coroutine_handle<> self_erased) noexcept {
        using Ti = std::tuple_element_t<I, std::tuple<Ts...>>;
        using HandleT = typename Task<Ti>::handle_type;
        auto* slot = static_cast<SlotMeta*>(slot_ctx);
        WhenAnyAwaiter* const parent = slot->parent;
        HandleT h = HandleT::from_address(self_erased.address());
        bool is_success = false;

        // Move result to stack local and destroy child frame immediately before publishing/resuming.
        if constexpr (std::is_void_v<Ti>) {
            h.destroy();
            parent->template finalize_child_success<I>(Status::ok());
            is_success = true;
        } else if constexpr (detail::is_sluice_error_expected_v<Ti>) {
            Ti local_res = h.promise().take_result();
            h.destroy();
            if (local_res.has_value()) {
                parent->template finalize_child_success<I>(std::move(local_res));
                is_success = true;
            } else {
                const Error err = local_res.error();
                parent->template finalize_child_error<I>(err, detail::classify_child_error(err));
            }
        } else {
            Ti local_val = h.promise().take_result();
            h.destroy();
            parent->template finalize_child_success<I>(
                WhenAllSlotResult<Ti>(in_place, std::move(local_val)));
            is_success = true;
        }

        if (parent->policy_ == RacePolicy::first_settled || is_success) {
            parent->template try_claim_winner<I>();
        }

        (void)parent->release_unit_and_maybe_resume_parent();
        return std::noop_coroutine();
    }

    template <std::size_t I>
    void launch_one() noexcept {
        auto& task = std::get<I>(tasks_);
        const bool oom = detail::TaskAccess::alloc_failed(task);
        auto child_h = detail::TaskAccess::release_handle(task);
        SlotMeta& slot = slots_[I];
        slot.parent = this;
        slot.index = static_cast<uint32_t>(I);

        if (oom || child_h == nullptr) {
            finalize_child_error<I>(
                oom ? Error::no_mem : Error::invalid_arg,
                detail::ErrorReportPolicy::primary_reportable);
            if (policy_ == RacePolicy::first_settled) {
                try_claim_winner<I>();
            }
            return;
        }

        slot.env.group = GroupRef{};
        slot.env.ordinal = static_cast<uint32_t>(I);
        slot.env.cancel = local_cancel_.token();
        if constexpr (kIsCq) {
            slot.env.cq_disp = resume_target_;
        } else {
            slot.env.engine_sched = &launch_sched_;
        }
        child_h.promise().set_env(&slot.env);
        child_h.promise().bind_group_child(
            detail::GroupChildHook{&WhenAnyAwaiter::child_finish_fn<I>, &slot});

        remaining_.fetch_add(1u, std::memory_order_acq_rel);
        const slc_priority_t raw_prio = to_raw_priority(
            launch_sched_.priority,
            launch_sched_.flags | PriorityFlags::scoped_slot);
        const slc_lane_class_t raw_cls =
            static_cast<slc_lane_class_t>(launch_sched_.lane_class);
        const slc_err_t rc = slc_engine_post_node(
            launch_sched_.engine,
            slot.launch_node.raw(),
            raw_prio,
            raw_cls,
            &detail::resume_coro_trampoline,
            child_h.address(),
            nullptr);
        if (rc < 0) {
            child_h.destroy();
            const Error err = from_raw_error(rc);
            finalize_child_error<I>(err, detail::classify_child_error(err));
            if (policy_ == RacePolicy::first_settled) {
                try_claim_winner<I>();
            }
            remaining_.fetch_sub(1u, std::memory_order_acq_rel);
        }
    }

    template <std::size_t... Is>
    void launch_all(std::index_sequence<Is...>) noexcept {
        (launch_one<Is>(), ...);
    }

    template <std::size_t... Is>
    std::tuple<WhenAllSlotResult<Ts>...> take_all_results(std::index_sequence<Is...>) noexcept {
        return std::tuple<WhenAllSlotResult<Ts>...>(std::get<Is>(results_).take()...);
    }

    ResumeTarget                                              resume_target_{};
    EngineScheduler                                           launch_sched_{};
    RacePolicy                                                policy_ = RacePolicy::first_settled;
    CancelToken                                               parent_cancel_{};
    std::tuple<Task<Ts>...>                                   tasks_;
    std::tuple<detail::SlotStorage<WhenAllSlotResult<Ts>>...> results_{};
    SlotMeta                                                  slots_[kCount]{};
    CancelSource                                              local_cancel_{};
    CancelCallbackNode                                        parent_cancel_reg_{};
    TaskNode                                                  parent_resume_node_{};
    detail::OwnedCqRecord<WhenAnyAwaiter>                     parent_resume_rec_{};
    TrackedOpGuard                                            parent_tracked_{};
    detail::CoroCqUsageGuard                                  parent_cq_usage_{};
    std::coroutine_handle<>                                   parent_coro_{};
    std::atomic<uint32_t>                                     remaining_{0u};
    std::atomic<std::size_t>                                  winner_index_{kNoWinner};
    detail::TwoTierErrorTracker                               err_tracker_{};
};

// Engine-resume when_any overloads
template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (sizeof...(Ts) >= 1u && (RaceableTaskValue<Ts> && ...))
#endif
[[nodiscard]] inline WhenAnyAwaiter<EngineScheduler, Ts...> when_any(
    EngineScheduler sched,
    RacePolicy policy,
    CancelToken parent_cancel,
    Task<Ts>&&... tasks) noexcept {
    return WhenAnyAwaiter<EngineScheduler, Ts...>(
        sched, sched, policy, parent_cancel, std::move(tasks)...);
}

template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (sizeof...(Ts) >= 1u && (RaceableTaskValue<Ts> && ...))
#endif
[[nodiscard]] inline WhenAnyAwaiter<EngineScheduler, Ts...> when_any(
    EngineScheduler sched,
    RacePolicy policy,
    Task<Ts>&&... tasks) noexcept {
    return when_any(sched, policy, CancelToken{}, std::move(tasks)...);
}

template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (sizeof...(Ts) >= 1u && (RaceableTaskValue<Ts> && ...))
#endif
[[nodiscard]] inline WhenAnyAwaiter<EngineScheduler, Ts...> when_any(
    EngineScheduler sched,
    Task<Ts>&&... tasks) noexcept {
    return when_any(sched, RacePolicy::first_settled, CancelToken{}, std::move(tasks)...);
}

// CQ-resume when_any overloads (children launch on launch_sched, parent resumes on resume_cq_disp)
template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (sizeof...(Ts) >= 1u && (RaceableTaskValue<Ts> && ...))
#endif
[[nodiscard]] inline WhenAnyAwaiter<CoroCqDispatcher*, Ts...> when_any(
    CoroCqDispatcher& resume_cq_disp,
    EngineScheduler launch_sched,
    RacePolicy policy,
    CancelToken parent_cancel,
    Task<Ts>&&... tasks) noexcept {
    return WhenAnyAwaiter<CoroCqDispatcher*, Ts...>(
        &resume_cq_disp, launch_sched, policy, parent_cancel, std::move(tasks)...);
}

template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (sizeof...(Ts) >= 1u && (RaceableTaskValue<Ts> && ...))
#endif
[[nodiscard]] inline WhenAnyAwaiter<CoroCqDispatcher*, Ts...> when_any(
    CoroCqDispatcher& resume_cq_disp,
    EngineScheduler launch_sched,
    RacePolicy policy,
    Task<Ts>&&... tasks) noexcept {
    return when_any(resume_cq_disp, launch_sched, policy, CancelToken{}, std::move(tasks)...);
}

template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (sizeof...(Ts) >= 1u && (RaceableTaskValue<Ts> && ...))
#endif
[[nodiscard]] inline WhenAnyAwaiter<CoroCqDispatcher*, Ts...> when_any(
    CoroCqDispatcher& resume_cq_disp,
    EngineScheduler launch_sched,
    Task<Ts>&&... tasks) noexcept {
    return when_any(resume_cq_disp, launch_sched, RacePolicy::first_settled, CancelToken{}, std::move(tasks)...);
}

// --- 8.2 ScopeSlot<T> & CoroScope<T> ---

template <typename T>
class CoroScope;

template <typename T>
struct ScopeSlot {
    using ResultT = WhenAllSlotResult<T>;

    ScopeSlot() noexcept = default;
    ScopeSlot(const ScopeSlot&) = delete;
    ScopeSlot& operator=(const ScopeSlot&) = delete;
    ScopeSlot(ScopeSlot&&) = delete;
    ScopeSlot& operator=(ScopeSlot&&) = delete;
    ~ScopeSlot() noexcept = default;

    [[nodiscard]] bool occupied() const noexcept { return occupied_; }
    [[nodiscard]] uint32_t ordinal() const noexcept { return ordinal_; }
    [[nodiscard]] ResultT& result() noexcept { return result_storage_.get(); }
    [[nodiscard]] const ResultT& result() const noexcept { return result_storage_.get(); }

    // P2-B2: Explicit reset required before reusing a ScopeSlot across sequential CoroScope
    // instances. Destroys any previously stored result (e.g., Lease) and clears slot state.
    // Caller must only invoke reset() after the owning CoroScope has completed join().
    void reset() noexcept {
        result_storage_.reset();
        scope_ = nullptr;
        child_handle_ = {};
        ordinal_ = 0u;
        slot_idx_ = 0u;
        occupied_ = false;
        started_ = false;
        settled_.store(0u, std::memory_order_relaxed);
    }

private:
    friend class CoroScope<T>;

    TaskNode                             launch_node{};
    detail::OwnedCqRecord<ScopeSlot<T>>  cleanup_rec{};
    CoroEnv                              env{};
    detail::SlotStorage<ResultT> result_storage_{};
    CoroScope<T>*                scope_ = nullptr;
    std::coroutine_handle<>      child_handle_{};
    std::size_t                  slot_idx_ = 0u;
    uint32_t                     ordinal_ = 0u;
    bool                         occupied_ = false;
    bool                         started_ = false;
    std::atomic<uint8_t>         settled_{0u};
};

// A7 Contract: A CQ-bound CoroScope holds parent_cq_usage_ from construction until join() or
// destruction (even when spawned_count() == 0). The consumer thread MUST join() or destroy any
// self-held CoroScope BEFORE calling blocking disp.shutdown() on the same thread.
template <typename T>
class CoroScope {
public:
    CoroScope(Span<ScopeSlot<T>> slots,
              EngineScheduler sched,
              GroupPolicy policy = GroupPolicy::fail_fast,
              CancelToken parent_cancel = {},
              TaskGroup* optional_group = nullptr) noexcept
        : slots_(slots),
          engine_sched_(sched),
          cq_disp_(nullptr),
          group_(optional_group != nullptr ? optional_group->ref() : GroupRef{}),
          group_provided_(optional_group != nullptr),
          policy_(policy),
          parent_cancel_(parent_cancel),
          use_cq_resume_(false) {
        init_common();
    }

    CoroScope(Span<ScopeSlot<T>> slots,
              CoroCqDispatcher& cq_disp,
              EngineScheduler child_launch_sched,
              GroupPolicy policy = GroupPolicy::fail_fast,
              CancelToken parent_cancel = {},
              TaskGroup* optional_group = nullptr) noexcept
        : slots_(slots),
          engine_sched_(child_launch_sched),
          cq_disp_(&cq_disp),
          group_(optional_group != nullptr ? optional_group->ref() : GroupRef{}),
          group_provided_(optional_group != nullptr),
          policy_(policy),
          parent_cancel_(parent_cancel),
          use_cq_resume_(true) {
        init_common();
    }

    CoroScope(const CoroScope&) = delete;
    CoroScope& operator=(const CoroScope&) = delete;
    CoroScope(CoroScope&&) = delete;
    CoroScope& operator=(CoroScope&&) = delete;

    ~CoroScope() noexcept {
        bool unjoined = false;
        {
            detail::SpinLockGuard lk(scope_lock_);
            unjoined = (spawned_ > 0u &&
                        join_state_.load(std::memory_order_acquire) != kScopeJoined);
        }
        if (unjoined) {
            ::sluice::cxx::detail::fatal_dtor_error("CoroScope", Error::busy);
        }
        parent_cancel_reg_.unregister();
        release_parent_guard();
    }

    [[nodiscard]] CancelToken token() noexcept { return local_cancel_.token(); }
    [[nodiscard]] std::size_t spawned_count() const noexcept {
        detail::SpinLockGuard lk(scope_lock_);
        return spawned_;
    }
    [[nodiscard]] MinError first_error() const noexcept { return err_tracker_.first_error(); }

    [[nodiscard]] Status spawn(uint32_t ordinal, Task<T>&& task) noexcept {
        // B01-R2-01: Atomically release handle on entry so source Task::handle_ is always cleared.
        const bool oom = detail::TaskAccess::alloc_failed(task);
        auto child_h = detail::TaskAccess::release_handle(task);
        const bool bad_task = (oom || child_h == nullptr);
        const uint32_t reserved_units = bad_task ? 1u : (group_.valid() ? 2u : 1u);

        // P1-B-01: Serialize join_state_ == kScopeOpen check, slot reservation, spawned_++ and
        // remaining_ pre-claim under scope_lock_ (lightweight <atomic> spinlock, never held across
        // L0 submission or callbacks) so concurrent spawn() vs join() / spawn() has zero TOCTOU.
        Status reject_status = Status::ok();
        std::size_t idx = 0u;
        {
            detail::SpinLockGuard lk(scope_lock_);
            if (join_state_.load(std::memory_order_relaxed) != kScopeOpen ||
                spawned_ >= slots_.size()) {
                reject_status = Error::overloaded;
            } else if (!init_err_) {
                reject_status = init_err_;
            } else if (use_cq_resume_ && cq_disp_ != nullptr && cq_disp_->is_closing()) {
                // A7: Also reject spawns if CQ dispatcher entered shutdown after scope construction.
                reject_status = Error::engine_closing;
            } else {
                // P2-B2: Reject already-occupied / un-reset slots BEFORE incrementing spawned_ or
                // mutating slot state, preventing placement-new over an undestroyed prior result.
                ScopeSlot<T>& slot = slots_[spawned_];
                if (slot.occupied_ || slot.result_storage_.constructed()) {
                    reject_status = Error::busy;
                } else {
                    idx = spawned_++;
                    slot.scope_ = this;
                    slot.slot_idx_ = idx;
                    slot.ordinal_ = ordinal;
                    slot.occupied_ = true;
                    slot.started_ = false;
                    slot.settled_.store(0u, std::memory_order_relaxed);
                    remaining_.fetch_add(reserved_units, std::memory_order_acq_rel);
                }
            }
        }

        if (!reject_status) {
            if (child_h != nullptr) {
                child_h.destroy();
            }
            return reject_status;
        }

        ScopeSlot<T>& slot = slots_[idx];

        if (bad_task) {
            const Error err = oom ? Error::no_mem : Error::invalid_arg;
            finalize_child_error(slot, err, detail::ErrorReportPolicy::primary_reportable);
            (void)release_unit_and_maybe_resume_parent(false);
            return err;
        }

        slot.env.group = group_;
        slot.env.ordinal = ordinal;
        slot.env.cancel = local_cancel_.token();
        slot.env.engine_sched = &engine_sched_;
        slot.env.cq_disp = cq_disp_;

        child_h.promise().set_env(&slot.env);
        child_h.promise().bind_group_child(
            detail::GroupChildHook{&CoroScope::child_finish_fn, &slot});

        if (!group_.valid()) {
            const slc_priority_t raw_prio = to_raw_priority(
                engine_sched_.priority,
                engine_sched_.flags | PriorityFlags::scoped_slot);
            const slc_lane_class_t raw_cls =
                static_cast<slc_lane_class_t>(engine_sched_.lane_class);
            const slc_err_t rc = slc_engine_post_node(
                engine_sched_.engine,
                slot.launch_node.raw(),
                raw_prio,
                raw_cls,
                &detail::resume_coro_trampoline,
                child_h.address(),
                nullptr);
            if (rc < 0) {
                // A1: Destroy actual owner (ungrouped branch owns local child_h).
                child_h.destroy();
                const Error err = from_raw_error(rc);
                finalize_child_error(slot, err, detail::classify_child_error(err));
                // P1-B-01: Release pre-claimed unit via release_unit_and_maybe_resume_parent()
                // so a concurrently suspended join() is woken cleanly on submit rollback.
                (void)release_unit_and_maybe_resume_parent(false);
                return err;
            }
            return Status::ok();
        } else {
            slot.child_handle_ = std::exchange(child_h, {});
            const slc_priority_t raw_prio =
                to_raw_priority(engine_sched_.priority, PriorityFlags::scoped_slot);
            const slc_err_t rc = slc_group_submit_node(
                group_.native_handle(),
                slot.launch_node.raw(),
                ordinal,
                raw_prio,
                nullptr,
                0u,
                &CoroScope::launch_trampoline,
                &slot,
                &CoroScope::launch_destroy_ctx);
            if (rc < 0) {
                // A1: Destroy actual owner (grouped branch moved handle into slot.child_handle_!).
                if (auto h = std::exchange(slot.child_handle_, {})) {
                    h.destroy();
                }
                const Error err = from_raw_error(rc);
                finalize_child_error(slot, err, detail::classify_child_error(err));
                // P1-B-01: Drop Unit A first (remaining_ >= 1 since we still hold Unit B), then
                // release Unit B via release_unit_and_maybe_resume_parent() to wake any joiner.
                remaining_.fetch_sub(1u, std::memory_order_acq_rel);
                (void)release_unit_and_maybe_resume_parent(false);
                return err;
            }
            return Status::ok();
        }
    }

    class [[nodiscard]] JoinAwaiter {
    public:
        explicit JoinAwaiter(CoroScope& scope) noexcept : scope_(scope) {}
        JoinAwaiter(const JoinAwaiter&) = delete;
        JoinAwaiter& operator=(const JoinAwaiter&) = delete;
        JoinAwaiter(JoinAwaiter&&) = delete;
        JoinAwaiter& operator=(JoinAwaiter&&) = delete;

        [[nodiscard]] bool await_ready() noexcept {
            // P2-B1 + P1-B-01: Serialize open -> joining/joined transition and spawned_ == 0
            // check under scope_lock_ so spawn() cannot race with zero-child join() completion.
            bool zero_spawned = false;
            {
                detail::SpinLockGuard lk(scope_.scope_lock_);
                const uint8_t cur = scope_.join_state_.load(std::memory_order_relaxed);
                if (cur != kScopeOpen) {
                    if (cur == kScopeJoining) {
                        rejected_ = true;
                    }
                    return true;
                }
                if (scope_.spawned_ == 0u) {
                    scope_.join_state_.store(kScopeJoined, std::memory_order_release);
                    zero_spawned = true;
                } else {
                    scope_.join_state_.store(kScopeJoining, std::memory_order_release);
                }
            }
            if (zero_spawned) {
                scope_.parent_cancel_reg_.unregister();
                scope_.release_parent_guard();
                return true;
            }
            return false;
        }

        [[nodiscard]] bool await_suspend(std::coroutine_handle<> caller) noexcept {
            scope_.parent_coro_ = caller;
            const uint32_t prev = scope_.remaining_.fetch_sub(1u, std::memory_order_acq_rel);
            if (prev == 1u) {
                scope_.join_state_.store(kScopeJoined, std::memory_order_release);
                scope_.parent_cancel_reg_.unregister();
                scope_.release_parent_guard();
                return false;
            }
            return true;
        }

        [[nodiscard]] Status await_resume() noexcept {
            if (rejected_) {
                return Error::busy;
            }
            scope_.join_state_.store(kScopeJoined, std::memory_order_release);
            scope_.parent_cancel_reg_.unregister();
            if (scope_.spawned_ == 0u) {
                return scope_.init_err_;
            }
            return scope_.first_error().status;
        }

    private:
        CoroScope& scope_;
        bool       rejected_ = false;
    };

    [[nodiscard]] JoinAwaiter join() noexcept {
        return JoinAwaiter(*this);
    }

private:
    static constexpr uint8_t kScopeOpen    = 0u;
    static constexpr uint8_t kScopeJoining = 1u;
    static constexpr uint8_t kScopeJoined  = 2u;

    void init_common() noexcept {
        remaining_.store(1u, std::memory_order_relaxed);
        // P2-M2: Explicit non-null TaskGroup* that yields an invalid GroupRef must NOT silently
        // degrade to ungrouped execution.
        if (group_provided_ && !group_.valid()) {
            init_err_ = Error::invalid_arg;
            return;
        }
        if (use_cq_resume_) {
            if (!parent_cq_usage_.try_acquire(cq_disp_)) {
                init_err_ = Error::engine_closing;
                return;
            }
            if (cq_disp_ == nullptr || !cq_disp_->valid() || !engine_sched_.valid()) {
                parent_cq_usage_.release();
                init_err_ = Error::invalid_arg;
                return;
            }
        } else {
            if (!engine_sched_.valid()) {
                init_err_ = Error::invalid_arg;
                return;
            }
            auto g = TrackedOpGuard::begin(engine_sched_.engine);
            if (!g) {
                init_err_ = g.error();
                return;
            }
            parent_tracked_ = std::move(*g);
        }

        if (parent_cancel_.valid()) {
            if (!parent_cancel_reg_.try_register(
                    parent_cancel_, &CoroScope::on_parent_cancel_trampoline, this)) {
                (void)local_cancel_.request_cancel(Error::cancelled);
                if (group_.valid()) {
                    (void)group_.request_cancel(0u, Error::cancelled);
                }
            }
        }
    }

    void release_parent_guard() noexcept {
        if (use_cq_resume_) {
            parent_cq_usage_.release();
        } else {
            (void)parent_tracked_.end();
        }
    }

    static void on_parent_cancel_trampoline(void* ctx) noexcept {
        auto* self = static_cast<CoroScope*>(ctx);
        (void)self->local_cancel_.request_cancel(Error::cancelled);
        if (self->group_.valid()) {
            (void)self->group_.request_cancel(0u, Error::cancelled);
        }
    }

    template <typename Val>
    void finalize_child_success(ScopeSlot<T>& slot, Val&& val) noexcept {
        const uint8_t old = slot.settled_.exchange(1u, std::memory_order_acq_rel);
        assert(old == 0u && "CoroScope child settled twice");
        if (old != 0u) {
            ::sluice::cxx::detail::fatal_dtor_error("CoroScope::double_settle", Error::internal);
        }
        slot.result_storage_.emplace(std::forward<Val>(val));
    }

    void finalize_child_error(ScopeSlot<T>& slot,
                              Error err,
                              detail::ErrorReportPolicy report_policy) noexcept {
        const uint8_t old = slot.settled_.exchange(1u, std::memory_order_acq_rel);
        assert(old == 0u && "CoroScope child settled twice");
        if (old != 0u) {
            ::sluice::cxx::detail::fatal_dtor_error("CoroScope::double_settle", Error::internal);
        }
        slot.result_storage_.emplace(unexpect, err);
        const uint32_t ord = slot.ordinal_;
        // F1 + P2-M1: Unlock err_tracker_ before external group_/cancel calls; tie-break by slot_idx_.
        err_tracker_.record(ord, slot.slot_idx_, err, report_policy);
        if (report_policy == detail::ErrorReportPolicy::primary_reportable && group_.valid()) {
            detail::report_primary_to_group(group_, ord, err);
        }
        if (policy_ == GroupPolicy::fail_fast) {
            (void)local_cancel_.request_cancel(Error::cancelled);
        }
    }

    static void parent_resume_cq_dispatch(CoroCqRecord* rec,
                                          const slc_cq_event_t* /*ev*/) noexcept {
        auto* self = static_cast<detail::OwnedCqRecord<CoroScope>*>(rec)->owner;
        const std::coroutine_handle<> h = self->parent_coro_;
        self->parent_cq_usage_.release();
        h.resume();
    }

    uint32_t release_unit_and_maybe_resume_parent(bool in_cq_drain_context = false) noexcept {
        const uint32_t prev = remaining_.fetch_sub(1u, std::memory_order_acq_rel);
        if (prev != 1u) {
            return prev;
        }
        if (use_cq_resume_) {
            if (in_cq_drain_context) {
                const std::coroutine_handle<> h = parent_coro_;
                parent_cq_usage_.release();
                h.resume();
            } else {
                parent_resume_rec_.owner = this;
                parent_resume_rec_.dispatch_fn = &CoroScope::parent_resume_cq_dispatch;
                cq_disp_->enqueue_deferred(&parent_resume_rec_);
            }
        } else {
            const slc_engine_t eng = parent_tracked_.release();
            void* const coro_addr = parent_coro_.address();
            slc_task_node_t* const node_raw = parent_resume_node_.raw();
            const slc_priority_t raw_prio = to_raw_priority(
                engine_sched_.priority,
                engine_sched_.flags | PriorityFlags::completion_drain | PriorityFlags::scoped_slot);
            const slc_lane_class_t raw_cls =
                static_cast<slc_lane_class_t>(engine_sched_.lane_class);

            const slc_err_t post_rc = slc_engine_post_node(
                eng, node_raw, raw_prio, raw_cls, &detail::resume_coro_trampoline, coro_addr, nullptr);
            (void)slc_engine_track_op_end(eng);
            if (post_rc != SLC_OK && post_rc != SLC_ERR_FORK_POISONED) {
                ::sluice::cxx::detail::fatal_dtor_error(
                    "coro::scope_resume", from_raw_error(post_rc));
            }
        }
        return prev;
    }

    static std::coroutine_handle<> child_finish_fn(void* slot_ctx,
                                                   std::coroutine_handle<> self_erased) noexcept {
        using HandleT = typename Task<T>::handle_type;
        auto* slot = static_cast<ScopeSlot<T>*>(slot_ctx);
        CoroScope* const scope = slot->scope_;
        HandleT h = HandleT::from_address(self_erased.address());

        if constexpr (std::is_void_v<T>) {
            h.destroy();
            scope->finalize_child_success(*slot, Status::ok());
        } else if constexpr (detail::is_sluice_error_expected_v<T>) {
            T local_res = h.promise().take_result();
            h.destroy();
            if (local_res.has_value()) {
                scope->finalize_child_success(*slot, std::move(local_res));
            } else {
                const Error err = local_res.error();
                scope->finalize_child_error(*slot, err, detail::classify_child_error(err));
            }
        } else {
            T local_val = h.promise().take_result();
            h.destroy();
            scope->finalize_child_success(
                *slot, WhenAllSlotResult<T>(in_place, std::move(local_val)));
        }

        scope->release_unit_and_maybe_resume_parent(false);
        return std::noop_coroutine();
    }

    static void launch_trampoline(uint32_t, void*, void* ctx) noexcept {
        auto* slot = static_cast<ScopeSlot<T>*>(ctx);
        slot->started_ = true;
        auto h = std::exchange(slot->child_handle_, {});
        if (h != nullptr) {
            h.resume();
        }
        SLUICE_CORO_TEST_AFTER_LAUNCH_RESUME();
    }

    static void pruned_cleanup_work(uint32_t, void*, void* ctx) noexcept {
        auto* slot = static_cast<ScopeSlot<T>*>(ctx);
        CoroScope* const scope = slot->scope_;
        if (auto h = std::exchange(slot->child_handle_, {})) {
            h.destroy();
        }
        scope->finalize_child_error(
            *slot, Error::cancelled, detail::ErrorReportPolicy::derived_local_only);
        SLUICE_CORO_TEST_ON_PRUNED_A_RELEASE();
        (void)scope->release_unit_and_maybe_resume_parent(false);
    }

    static void pruned_cleanup_cq_dispatch(CoroCqRecord* rec,
                                           const slc_cq_event_t* /*ev*/) noexcept {
        auto* slot = static_cast<detail::OwnedCqRecord<ScopeSlot<T>>*>(rec)->owner;
        CoroScope* const scope = slot->scope_;
        if (auto h = std::exchange(slot->child_handle_, {})) {
            h.destroy();
        }
        scope->finalize_child_error(
            *slot, Error::cancelled, detail::ErrorReportPolicy::derived_local_only);
        SLUICE_CORO_TEST_ON_PRUNED_A_RELEASE();
        (void)scope->release_unit_and_maybe_resume_parent(true);
    }

    // I-01: priority_pool.cc invokes destroy_ctx on BOTH normal (after launch_trampoline returns)
    // and pruned paths. Unit B (the 2nd remaining_ unit per grouped child) keeps `slot` and `scope`
    // alive until this callback finishes releasing Unit B.
    static void launch_destroy_ctx(void* ctx) noexcept {
        auto* slot = static_cast<ScopeSlot<T>*>(ctx);
        CoroScope* const scope = slot->scope_;
        if (slot->started_) {
            (void)scope->release_unit_and_maybe_resume_parent(false);
            return;
        }
        if (scope->use_cq_resume_) {
            slot->cleanup_rec.owner = slot;
            slot->cleanup_rec.dispatch_fn = &CoroScope::pruned_cleanup_cq_dispatch;
            scope->cq_disp_->enqueue_deferred(&slot->cleanup_rec);
        } else {
            const slc_priority_t raw_prio = to_raw_priority(
                scope->engine_sched_.priority,
                scope->engine_sched_.flags | PriorityFlags::completion_drain |
                    PriorityFlags::scoped_slot);
            const slc_lane_class_t raw_cls =
                static_cast<slc_lane_class_t>(scope->engine_sched_.lane_class);
            const slc_err_t rc = slc_engine_post_node(
                scope->engine_sched_.engine,
                slot->launch_node.raw(),
                raw_prio,
                raw_cls,
                &CoroScope::pruned_cleanup_work,
                slot,
                nullptr);
            if (rc == SLC_ERR_FORK_POISONED) {
                return;
            }
            if (rc != SLC_OK) {
                ::sluice::cxx::detail::fatal_dtor_error(
                    "coro::scope_pruned_cleanup_post", from_raw_error(rc));
            }
        }
        SLUICE_CORO_TEST_BEFORE_PRUNED_B_RELEASE();
        // A3: Unit B MUST go through release_unit_and_maybe_resume_parent().
        const uint32_t prev = scope->release_unit_and_maybe_resume_parent(false);
        SLUICE_CORO_TEST_AFTER_PRUNED_B_RELEASE(prev);
    }

    Span<ScopeSlot<T>>          slots_{};
    EngineScheduler             engine_sched_{};
    CoroCqDispatcher*           cq_disp_ = nullptr;
    GroupRef                    group_{};
    bool                        group_provided_ = false;
    GroupPolicy                 policy_ = GroupPolicy::fail_fast;
    CancelToken                 parent_cancel_{};
    bool                        use_cq_resume_ = false;
    Status                      init_err_ = Status::ok();
    mutable std::atomic_flag    scope_lock_ = ATOMIC_FLAG_INIT;
    std::size_t                 spawned_ = 0u;
    std::atomic<uint8_t>        join_state_{kScopeOpen};
    CancelSource                local_cancel_{};
    CancelCallbackNode          parent_cancel_reg_{};
    TaskNode                         parent_resume_node_{};
    detail::OwnedCqRecord<CoroScope> parent_resume_rec_{};
    TrackedOpGuard                   parent_tracked_{};
    detail::CoroCqUsageGuard    parent_cq_usage_{};
    std::coroutine_handle<>     parent_coro_{};
    std::atomic<uint32_t>       remaining_{0u};
    detail::TwoTierErrorTracker err_tracker_{};
};


// ============================================================================
// 11. Track 3A (v0.8.2): Structured CancelScope, with_cancel, with_group &
//     TimerBackendTraits / sleep_for / with_timeout Preview Hooks (0-ABI)
// ============================================================================

// 11.1 ScopedCancelLink: Immovable RAII guard propagating parent CancelToken -> child CancelSource.
class ScopedCancelLink {
public:
    ScopedCancelLink() noexcept = default;

    ScopedCancelLink(CancelToken parent, CancelSource& child) noexcept
        : parent_(parent), child_(&child) {
        if (parent_.valid()) {
            if (!node_.try_register(parent_, &ScopedCancelLink::on_parent_cancel, this)) {
                (void)child_->request_cancel(parent_.reason());
            }
        }
    }

    ScopedCancelLink(const ScopedCancelLink&) = delete;
    ScopedCancelLink& operator=(const ScopedCancelLink&) = delete;
    ScopedCancelLink(ScopedCancelLink&&) = delete;
    ScopedCancelLink& operator=(ScopedCancelLink&&) = delete;

    ~ScopedCancelLink() noexcept {
        node_.unregister();
    }

    void unlink() noexcept {
        node_.unregister();
    }

private:
    static void on_parent_cancel(void* ctx) noexcept {
        auto* self = static_cast<ScopedCancelLink*>(ctx);
        if (self->child_ != nullptr) {
            (void)self->child_->request_cancel(self->parent_.reason());
        }
    }

    CancelToken        parent_{};
    CancelSource*      child_ = nullptr;
    CancelCallbackNode node_{};
};

static_assert(sizeof(ScopedCancelLink) <= 64u || sizeof(void*) != 8u,
              "ScopedCancelLink must fit within 64B on 64-bit platforms");

// 11.2 CancelScope: Frame-embedded isolated child cancellation scope (zero heap alloc).
// Critical member order: local_src_ is declared BEFORE parent_link_ so ~CancelScope()
// unregisters parent_link_ (synchronizing any concurrent callback) BEFORE ~CancelSource().
class CancelScope {
public:
    explicit CancelScope(CancelToken parent = {}) noexcept
        : parent_(parent) {
        if (parent_.valid()) {
            if (!parent_link_.try_register(parent_, &CancelScope::on_parent_cancel, this)) {
                (void)local_src_.request_cancel(parent_.reason());
            }
        }
    }

    CancelScope(const CancelScope&) = delete;
    CancelScope& operator=(const CancelScope&) = delete;
    CancelScope(CancelScope&&) = delete;
    CancelScope& operator=(CancelScope&&) = delete;

    ~CancelScope() noexcept = default;

    [[nodiscard]] CancelToken token() noexcept { return local_src_.token(); }
    bool request_cancel(Error reason = Error::cancelled) noexcept {
        return local_src_.request_cancel(reason);
    }
    [[nodiscard]] bool is_cancelled() const noexcept { return local_src_.is_cancelled(); }
    [[nodiscard]] Error reason() const noexcept { return local_src_.reason(); }

private:
    static void on_parent_cancel(void* ctx) noexcept {
        auto* self = static_cast<CancelScope*>(ctx);
        (void)self->local_src_.request_cancel(self->parent_.reason());
    }

    CancelSource       local_src_{};
    CancelToken        parent_{};
    CancelCallbackNode parent_link_{};
};

// 11.3 with_cancel: Zero-extra-frame symmetric-transfer cancellation scope awaiter.
template <typename T>
class [[nodiscard]] WithCancelAwaiter : public detail::EnvAwareTag {
    using handle_type = typename Task<T>::handle_type;

public:
    WithCancelAwaiter(CancelToken explicit_cancel, Task<T>&& body) noexcept
        : explicit_cancel_(explicit_cancel),
          body_(std::move(body)) {}

    WithCancelAwaiter(CancelSource& external_src, Task<T>&& body) noexcept
        : external_src_(&external_src),
          body_(std::move(body)) {}

    WithCancelAwaiter(const WithCancelAwaiter&) = delete;
    WithCancelAwaiter& operator=(const WithCancelAwaiter&) = delete;
    WithCancelAwaiter(WithCancelAwaiter&&) = delete;
    WithCancelAwaiter& operator=(WithCancelAwaiter&&) = delete;

    ~WithCancelAwaiter() noexcept {
        if (body_h_ != nullptr) {
            if (body_h_.promise().lifecycle() == detail::kCoroRunning) {
                ::sluice::cxx::detail::fatal_dtor_error("WithCancelAwaiter", Error::busy);
            }
            body_h_.destroy();
            body_h_ = nullptr;
        }
        explicit_link_.unregister();
        parent_env_link_.unregister();
    }

    void bind_parent_env(const CoroEnv* env) noexcept {
        if (env != nullptr) {
            child_env_ = *env;
            parent_env_cancel_ = env->cancel;
        }
    }

    [[nodiscard]] bool await_ready() noexcept {
        if (detail::TaskAccess::alloc_failed(body_)) {
            alloc_failed_ = true;
            return true;
        }
        if (!body_.valid()) {
            invalid_ = true;
            return true;
        }
        return false;
    }

    [[nodiscard]] std::coroutine_handle<> await_suspend(std::coroutine_handle<> caller) noexcept {
        CancelSource* const target_src = (external_src_ != nullptr) ? external_src_ : &local_src_;
        child_env_.cancel = target_src->token();

        if (parent_env_cancel_.valid()) {
            if (!parent_env_link_.try_register(
                    parent_env_cancel_, &WithCancelAwaiter::on_env_cancel, this)) {
                (void)target_src->request_cancel(parent_env_cancel_.reason());
            }
        }
        if (explicit_cancel_.valid()) {
            if (!explicit_link_.try_register(
                    explicit_cancel_, &WithCancelAwaiter::on_explicit_cancel, this)) {
                (void)target_src->request_cancel(explicit_cancel_.reason());
            }
        }

        body_h_ = detail::TaskAccess::release_handle(body_);
        body_h_.promise().set_env(&child_env_);
        body_h_.promise().bind_continuation(caller);
        return body_h_;
    }

    [[nodiscard]] T await_resume() noexcept(
        std::is_void_v<T> || std::is_nothrow_move_constructible_v<T>) {
        if (alloc_failed_) {
            explicit_link_.unregister();
            parent_env_link_.unregister();
            return detail::return_coro_lib_error<T>("with_cancel::oom", Error::no_mem);
        }
        if (invalid_) {
            explicit_link_.unregister();
            parent_env_link_.unregister();
            return detail::return_coro_lib_error<T>("with_cancel::empty", Error::invalid_arg);
        }
        handle_type h = std::exchange(body_h_, {});
        if constexpr (std::is_void_v<T>) {
            h.destroy();
            explicit_link_.unregister();
            parent_env_link_.unregister();
            return;
        } else {
            T val = h.promise().take_result();
            h.destroy();
            explicit_link_.unregister();
            parent_env_link_.unregister();
            return val;
        }
    }

private:
    static void on_env_cancel(void* ctx) noexcept {
        auto* self = static_cast<WithCancelAwaiter*>(ctx);
        CancelSource* const target =
            (self->external_src_ != nullptr) ? self->external_src_ : &self->local_src_;
        (void)target->request_cancel(self->parent_env_cancel_.reason());
    }

    static void on_explicit_cancel(void* ctx) noexcept {
        auto* self = static_cast<WithCancelAwaiter*>(ctx);
        CancelSource* const target =
            (self->external_src_ != nullptr) ? self->external_src_ : &self->local_src_;
        (void)target->request_cancel(self->explicit_cancel_.reason());
    }

    // Declaration order ensures destruction order: body_h_ / body_ -> links -> local_src_.
    CancelSource       local_src_{};
    CancelSource*      external_src_ = nullptr;
    CancelToken        parent_env_cancel_{};
    CancelToken        explicit_cancel_{};
    CancelCallbackNode parent_env_link_{};
    CancelCallbackNode explicit_link_{};
    CoroEnv            child_env_{};
    Task<T>            body_{};
    handle_type        body_h_{};
    bool               alloc_failed_ = false;
    bool               invalid_ = false;
};

template <typename T>
[[nodiscard]] inline WithCancelAwaiter<T> with_cancel(
    CancelToken parent_or_extra,
    Task<T>&& body) noexcept {
    return WithCancelAwaiter<T>(parent_or_extra, std::move(body));
}

template <typename T>
[[nodiscard]] inline WithCancelAwaiter<T> with_cancel(
    CancelSource& external_src,
    Task<T>&& body) noexcept {
    return WithCancelAwaiter<T>(external_src, std::move(body));
}

// 11.4 with_group: Coroutine-safe counterpart to Wave 1 ScopedTaskGroup (zero extra frame).
enum class CoroGroupExitPolicy : uint8_t {
    seal_and_drain   = 0u,
    cancel_on_error  = 1u,
    cancel_and_drain = 2u,
};

template <typename T>
struct WithGroupResult {
    T        value;
    MinError min_error{};
    Status   drain_status = Status::ok();
};

template <>
struct WithGroupResult<void> {
    MinError min_error{};
    Status   drain_status = Status::ok();
};

template <typename T, bool OwnGroup>
class [[nodiscard]] WithGroupAwaiter : public detail::EnvAwareTag {
    using BodyHandle = typename Task<T>::handle_type;
    using StoredResult = std::conditional_t<std::is_void_v<T>, Status, T>;

public:
    WithGroupAwaiter(TaskGroup& grp,
                     CoroCqDispatcher& cq_disp,
                     CoroGroupExitPolicy policy,
                     Task<T>&& body,
                     CancelToken parent_cancel) noexcept
        : group_ref_(grp.ref()),
          parent_cancel_(parent_cancel),
          cq_disp_(&cq_disp),
          policy_(policy),
          body_(std::move(body)) {}

    WithGroupAwaiter(TaskGroup&& grp,
                     CoroCqDispatcher& cq_disp,
                     CoroGroupExitPolicy policy,
                     Task<T>&& body,
                     CancelToken parent_cancel) noexcept
        : owned_group_(std::move(grp)),
          group_ref_(owned_group_.ref()),
          parent_cancel_(parent_cancel),
          cq_disp_(&cq_disp),
          policy_(policy),
          body_(std::move(body)) {}

    WithGroupAwaiter(const WithGroupAwaiter&) = delete;
    WithGroupAwaiter& operator=(const WithGroupAwaiter&) = delete;
    WithGroupAwaiter(WithGroupAwaiter&&) = delete;
    WithGroupAwaiter& operator=(WithGroupAwaiter&&) = delete;

    ~WithGroupAwaiter() noexcept {
        if (in_flight_.load(std::memory_order_acquire) != 0u) {
            ::sluice::cxx::detail::fatal_dtor_error("WithGroupAwaiter", Error::busy);
        }
        env_link_.unregister();
        parent_link_.unregister();
    }

    void bind_parent_env(const CoroEnv* env) noexcept {
        if (env != nullptr) {
            child_env_ = *env;
            parent_env_cancel_ = env->cancel;
        }
    }

    [[nodiscard]] bool await_ready() noexcept {
        if (!group_ref_.valid() || cq_disp_ == nullptr) {
            drain_status_ = Status(Error::invalid_arg);
            has_early_error_ = true;
            return true;
        }
        if (detail::TaskAccess::alloc_failed(body_)) {
            drain_status_ = Status(Error::no_mem);
            has_early_error_ = true;
            return true;
        }
        if (!body_.valid()) {
            drain_status_ = Status(Error::invalid_arg);
            has_early_error_ = true;
            return true;
        }
        if (!cq_usage_.try_acquire(cq_disp_)) {
            drain_status_ = Status(Error::engine_closing);
            has_early_error_ = true;
            return true;
        }
        if (!cq_disp_->valid()) {
            cq_usage_.release();
            drain_status_ = Status(Error::invalid_arg);
            has_early_error_ = true;
            return true;
        }
        return false;
    }

    [[nodiscard]] std::coroutine_handle<> await_suspend(std::coroutine_handle<> caller) noexcept {
        caller_ = caller;
        child_env_.group = group_ref_;
        child_env_.cancel = local_cancel_.token();
        child_env_.cq_disp = cq_disp_;

        if (parent_env_cancel_.valid()) {
            if (!env_link_.try_register(
                    parent_env_cancel_, &WithGroupAwaiter::on_env_cancel, this)) {
                const Error r = parent_env_cancel_.reason();
                (void)local_cancel_.request_cancel(r);
                (void)slc_group_request_cancel(group_ref_.native_handle(), 0u, to_raw(r));
            }
        }
        if (parent_cancel_.valid()) {
            if (!parent_link_.try_register(
                    parent_cancel_, &WithGroupAwaiter::on_parent_cancel, this)) {
                const Error r = parent_cancel_.reason();
                (void)local_cancel_.request_cancel(r);
                (void)slc_group_request_cancel(group_ref_.native_handle(), 0u, to_raw(r));
            }
        }

        BodyHandle child_h = detail::TaskAccess::release_handle(body_);
        child_h.promise().set_env(&child_env_);
        child_h.promise().bind_group_child(
            detail::GroupChildHook{&WithGroupAwaiter::on_body_done, this});
        return child_h;
    }

    [[nodiscard]] WithGroupResult<T> await_resume() noexcept {
        env_link_.unregister();
        parent_link_.unregister();

        if constexpr (OwnGroup) {
            if (owned_group_.valid()) {
                const uint32_t ctx_flags = slc_thread_context_flags();
                constexpr uint32_t kForbidden =
                    SLC_THREAD_CTX_IN_WORKER | SLC_THREAD_CTX_IN_CALLBACK | SLC_THREAD_CTX_IN_TIMER;
                if ((ctx_flags & kForbidden) != 0u) {
                    drain_status_ = Status(Error::would_deadlock);
                } else {
                    const Status close_st = owned_group_.close();
                    if (!close_st && drain_status_.has_value()) {
                        drain_status_ = close_st;
                    }
                }
            }
        }

        if constexpr (std::is_void_v<T>) {
            return WithGroupResult<void>{min_error_, drain_status_};
        } else if (body_result_.constructed()) {
            return WithGroupResult<T>{body_result_.take(), min_error_, drain_status_};
        } else if constexpr (detail::is_sluice_error_expected_v<T>) {
            const Error e = drain_status_.has_value() ? Error::internal : drain_status_.error();
            return WithGroupResult<T>{T(unexpect, e), min_error_, drain_status_};
        } else if constexpr (std::is_default_constructible_v<T>) {
            return WithGroupResult<T>{T{}, min_error_, drain_status_};
        } else {
            ::sluice::cxx::detail::fatal_dtor_error("WithGroupAwaiter::early_error",
                                                    drain_status_.error());
        }
    }

private:
    static void on_env_cancel(void* ctx) noexcept {
        auto* self = static_cast<WithGroupAwaiter*>(ctx);
        const Error r = self->parent_env_cancel_.reason();
        (void)self->local_cancel_.request_cancel(r);
        if (self->group_ref_.valid()) {
            (void)slc_group_request_cancel(self->group_ref_.native_handle(), 0u, to_raw(r));
        }
    }

    static void on_parent_cancel(void* ctx) noexcept {
        auto* self = static_cast<WithGroupAwaiter*>(ctx);
        const Error r = self->parent_cancel_.reason();
        (void)self->local_cancel_.request_cancel(r);
        if (self->group_ref_.valid()) {
            (void)slc_group_request_cancel(self->group_ref_.native_handle(), 0u, to_raw(r));
        }
    }

    static std::coroutine_handle<> on_body_done(void* ctx,
                                                std::coroutine_handle<> self_erased) noexcept {
        auto* self = static_cast<WithGroupAwaiter*>(ctx);
        BodyHandle h = BodyHandle::from_address(self_erased.address());
        bool body_failed = false;
        Error body_err = Error::internal;

        if constexpr (std::is_void_v<T>) {
            h.destroy();
            self->body_result_.emplace(Status::ok());
        } else {
            T local_val = h.promise().take_result();
            h.destroy();
            if constexpr (detail::is_sluice_error_expected_v<T>) {
                if (!local_val.has_value()) {
                    body_failed = true;
                    body_err = local_val.error();
                }
            }
            self->body_result_.emplace(std::move(local_val));
        }

        if (self->policy_ == CoroGroupExitPolicy::cancel_and_drain) {
            (void)slc_group_request_cancel(
                self->group_ref_.native_handle(), 0u, SLC_ERR_CANCELLED);
        } else if (self->policy_ == CoroGroupExitPolicy::cancel_on_error && body_failed) {
            (void)slc_group_report_error(
                self->group_ref_.native_handle(), 0u, to_raw(body_err));
        }

        const slc_err_t seal_rc = slc_group_seal(self->group_ref_.native_handle());
        if (seal_rc != SLC_OK) {
            self->drain_status_ = status_from_raw(seal_rc);
            self->cq_usage_.release();
            return self->caller_;
        }

        self->cq_rec_.owner = self;
        self->cq_rec_.dispatch_fn = &WithGroupAwaiter::on_drained_cq;
        self->in_flight_.store(1u, std::memory_order_release);

        detail::CoroCqUsageGuard reg_guard;
        reg_guard.acquire_additional_unchecked(self->cq_disp_);
        self->cq_disp_->register_cq_record(&self->cq_rec_);

        const slc_err_t notify_rc = slc_group_notify_on_drained(
            self->group_ref_.native_handle(),
            self->cq_disp_->cq_ref().native_handle(),
            self->cq_node_.raw(),
            &self->cq_rec_,
            0u);
        if (notify_rc != SLC_OK) {
            self->cq_disp_->unregister_cq_record(&self->cq_rec_);
            self->in_flight_.store(0u, std::memory_order_release);
            self->drain_status_ = status_from_raw(notify_rc);
            reg_guard.release();
            self->cq_usage_.release();
            return self->caller_;
        }
        return std::noop_coroutine();
    }

    static void on_drained_cq(CoroCqRecord* rec, const slc_cq_event_t* ev) noexcept {
        auto* self = static_cast<detail::OwnedCqRecord<WithGroupAwaiter>*>(rec)->owner;
        assert(ev != nullptr);
        self->drain_status_ = status_from_raw(ev->op_ec);
        const Expected<MinError, Error> me = self->group_ref_.min_error();
        if (me.has_value()) {
            self->min_error_ = *me;
        }
        self->in_flight_.store(0u, std::memory_order_release);
        const std::coroutine_handle<> h = self->caller_;
        self->cq_usage_.release();
        h.resume();
    }

    TaskGroup                                     owned_group_{};
    GroupRef                                      group_ref_{};
    CancelSource                                  local_cancel_{};
    CancelToken                                   parent_cancel_{};
    CancelToken                                   parent_env_cancel_{};
    CancelCallbackNode                            parent_link_{};
    CancelCallbackNode                            env_link_{};
    CoroCqDispatcher*                             cq_disp_ = nullptr;
    detail::CoroCqUsageGuard                      cq_usage_{};
    CqNode                                        cq_node_{};
    detail::OwnedCqRecord<WithGroupAwaiter>       cq_rec_{};
    CoroEnv                                       child_env_{};
    CoroGroupExitPolicy                           policy_ = CoroGroupExitPolicy::seal_and_drain;
    Task<T>                                       body_{};
    std::coroutine_handle<>                       caller_{};
    detail::SlotStorage<StoredResult>             body_result_{};
    MinError                                      min_error_{};
    Status                                        drain_status_ = Status::ok();
    bool                                          has_early_error_ = false;
    std::atomic<uint8_t>                          in_flight_{0u};
};

template <typename T>
[[nodiscard]] inline WithGroupAwaiter<T, false> with_group(
    TaskGroup& grp,
    CoroCqDispatcher& cq_disp,
    CoroGroupExitPolicy policy,
    Task<T>&& body,
    CancelToken parent_cancel = {}) noexcept {
    return WithGroupAwaiter<T, false>(grp, cq_disp, policy, std::move(body), parent_cancel);
}

template <typename T>
[[nodiscard]] inline WithGroupAwaiter<T, true> with_group(
    TaskGroup&& grp,
    CoroCqDispatcher& cq_disp,
    CoroGroupExitPolicy policy,
    Task<T>&& body,
    CancelToken parent_cancel = {}) noexcept {
    return WithGroupAwaiter<T, true>(std::move(grp), cq_disp, policy, std::move(body), parent_cancel);
}


} // namespace coro
} // namespace cxx
} // namespace sluice

#endif // SLUICE_CXX_CORO_STRUCTURED_HPP
