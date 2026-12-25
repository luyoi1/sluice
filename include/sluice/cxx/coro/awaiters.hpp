#ifndef SLUICE_CXX_CORO_AWAITERS_HPP
#define SLUICE_CXX_CORO_AWAITERS_HPP

#include <sluice/cxx/coro/schedulers.hpp>
#include <sluice/cxx/committer.hpp>
#include <sluice/cxx/gate.hpp>
#include <sluice/cxx/group.hpp>
#include <sluice/cxx/lane.hpp>

#include <atomic>
#include <cassert>
#include <coroutine>
#include <cstddef>
#include <cstdint>
#include <type_traits>
#include <utility>

namespace sluice {
namespace cxx {
namespace coro {

// ============================================================================
// 7. Five Frame-Embedded Zero-Alloc Awaiters & Single-Atomic state_refs_ Protocol
// ============================================================================

namespace detail {

template <typename ResumeTarget>
class OpAwaiterBase;

template <>
class OpAwaiterBase<EngineScheduler> {
protected:
    static constexpr uint32_t kPhaseMask     = 3u;
    static constexpr uint32_t kInit          = 0u;
    static constexpr uint32_t kArmed         = 1u;
    static constexpr uint32_t kCancelClaimed = 2u;
    static constexpr uint32_t kCompleted     = 3u;
    static constexpr uint32_t kRefOne        = 4u;

    OpAwaiterBase(EngineScheduler sched, CancelToken cancel) noexcept
        : sched_(sched), cancel_(cancel) {}

    OpAwaiterBase(const OpAwaiterBase&) = delete;
    OpAwaiterBase& operator=(const OpAwaiterBase&) = delete;
    OpAwaiterBase(OpAwaiterBase&&) = delete;
    OpAwaiterBase& operator=(OpAwaiterBase&&) = delete;

    ~OpAwaiterBase() noexcept {
        const uint32_t s = state_refs_.load(std::memory_order_acquire);
        if ((s != 0u && s != kCompleted) ||
            resume_dispatched_.load(std::memory_order_acquire) != 0u) {
            ::sluice::cxx::detail::fatal_dtor_error("OpAwaiterBase", Error::busy);
        }
    }

    [[nodiscard]] bool acquire_ready_target_guard() noexcept { return true; }
    void release_target_guard() noexcept { (void)tracked_.end(); }
    [[nodiscard]] bool target_valid() const noexcept { return sched_.valid(); }

    [[nodiscard]] Status begin_suspend_target_guard() noexcept {
        auto g = TrackedOpGuard::begin(sched_.engine);
        if (!g) {
            return g.error();
        }
        tracked_ = std::move(*g);
        return Status::ok();
    }

    // T6 / T7-zero: Dispatch resume via 7-arg slc_engine_post_node with zero Awaiter borrowing.
    void dispatch_resume_async() noexcept {
        const slc_engine_t eng = tracked_.release();
        void* const coro_addr = coro_.address();
        slc_task_node_t* const node_raw = resume_node_.raw();
        const slc_priority_t raw_prio = to_raw_priority(
            sched_.priority,
            sched_.flags | PriorityFlags::completion_drain | PriorityFlags::scoped_slot);
        const slc_lane_class_t raw_cls = static_cast<slc_lane_class_t>(sched_.lane_class);
        resume_dispatched_.store(1u, std::memory_order_release);

        const slc_err_t post_rc = slc_engine_post_node(
            eng, node_raw, raw_prio, raw_cls, &resume_coro_trampoline, coro_addr, nullptr);
        // Hard rule: never touch `this` after slc_engine_post_node!
        (void)slc_engine_track_op_end(eng);
        if (post_rc != SLC_OK && post_rc != SLC_ERR_FORK_POISONED) {
            ::sluice::cxx::detail::fatal_dtor_error(
                "coro::dispatch_resume", from_raw_error(post_rc));
        }
    }

    static void on_cancel_trampoline(void* ctx) noexcept {
        auto* self = static_cast<OpAwaiterBase*>(ctx);
        self->on_cancel();
    }

    void on_cancel() noexcept {
        uint32_t cur = state_refs_.load(std::memory_order_acquire);
        for (;;) {
            const uint32_t phase = cur & kPhaseMask;
            const uint32_t refs = cur & ~kPhaseMask;
            if (phase >= kCancelClaimed || refs == 0u) {
                return; // T9
            }
            if (phase == kInit) {
                // T4: Early cancel before T2/T2b/T3; delegate to await_suspend.
                const uint32_t next = refs | kCancelClaimed;
                if (state_refs_.compare_exchange_weak(
                        cur, next, std::memory_order_acq_rel, std::memory_order_acquire)) {
                    return;
                }
            } else {
                // T6: Armed; pin with Ref#3 and call slc_op_cancel.
                const uint32_t next = (refs + kRefOne) | kCancelClaimed;
                if (state_refs_.compare_exchange_weak(
                        cur, next, std::memory_order_acq_rel, std::memory_order_acquire)) {
                    (void)slc_op_cancel(op_handle_);
                    const uint32_t prev = state_refs_.fetch_sub(kRefOne, std::memory_order_acq_rel);
                    if ((prev & ~kPhaseMask) == kRefOne) {
                        assert((prev & kPhaseMask) == kCompleted);
                        dispatch_resume_async();
                    }
                    return;
                }
            }
        }
    }

    // P2-M3: OpAwaiterBase supports three distinct resume paths:
    //  1. Caller-inline return (`await_suspend` returns false on T0b/T1b/T2/T2b/T5/T8).
    //  2. CQ-consumer direct `h.resume()` inside `drain_once()` (`on_l0_completed_in_cq_drain`,
    //     after releasing `cq_usage_` so the frame may safely self-destroy).
    //  3. Async resume via `dispatch_resume_async()` (`slc_engine_post_node` or `enqueue_deferred`).
    // T7: Called by L0 completion callback after writing result fields.
    void on_l0_completed_callback() noexcept {
        uint32_t cur = state_refs_.load(std::memory_order_acquire);
        for (;;) {
            assert((cur & kPhaseMask) != kCompleted);
            const uint32_t next = ((cur & ~kPhaseMask) - kRefOne) | kCompleted;
            if (state_refs_.compare_exchange_weak(
                    cur, next, std::memory_order_acq_rel, std::memory_order_acquire)) {
                if ((next & ~kPhaseMask) == 0u) {
                    dispatch_resume_async();
                }
                return;
            }
        }
    }

    // Common T1 / T1b / T2 / T2b / T3 / T5 / T8 state machine for await_suspend.
    template <typename IssueFn>
    [[nodiscard]] bool suspend_with_l0(std::coroutine_handle<> caller, IssueFn&& issue_fn) noexcept {
        const Status guard_st = begin_suspend_target_guard();
        if (!guard_st) {
            // T0b: guard failed before T1; state_refs_ remains (0, kInit).
            result_ec_ = to_raw(guard_st.error());
            return false;
        }

        // T1
        coro_ = caller;
        op_handle_ = nullptr;
        state_refs_.store((2u * kRefOne) | kInit, std::memory_order_release);

        if (cancel_.valid()) {
            if (!cancel_reg_.try_register(cancel_, &OpAwaiterBase::on_cancel_trampoline, this)) {
                // T1b: Already cancelled before L0 issue.
                SLUICE_CORO_TEST_ON_SUSPEND_T1B_CANCEL();
                result_ec_ = to_raw(cancel_.reason());
                state_refs_.store(kCompleted, std::memory_order_release);
                release_target_guard();
                return false;
            }
        }

        slc_op_t out_op = nullptr;
        const slc_err_t rc = issue_fn(out_op);
        if (rc != SLC_PENDING) {
            // T2 / T2b: Synchronous completion or error; L0 emitted no callback and unused op_storage_.
            (void)state_refs_.exchange(kCompleted, std::memory_order_acq_rel);
            cancel_reg_.unregister();
            release_target_guard();
            return false;
        }

        // L0 returned SLC_PENDING. Publish op_handle_ and release Ref#1 (T3 / T5 / T8).
        op_handle_ = out_op;
        uint32_t cur = state_refs_.load(std::memory_order_acquire);
        for (;;) {
            const uint32_t phase = cur & kPhaseMask;
            if (phase == kInit) {
                // T3: Normal arming + release Ref#1.
                const uint32_t next = ((cur & ~kPhaseMask) - kRefOne) | kArmed;
                if (state_refs_.compare_exchange_weak(
                        cur, next, std::memory_order_acq_rel, std::memory_order_acquire)) {
                    SLUICE_CORO_TEST_AFTER_OP_ARMED();
                    return true; // Suspended; never touch `this` again!
                }
            } else if (phase == kCancelClaimed) {
                // T5: Early cancel claimed; hold Ref#1 while calling slc_op_cancel.
                (void)slc_op_cancel(op_handle_);
                const uint32_t prev = state_refs_.fetch_sub(kRefOne, std::memory_order_acq_rel);
                if ((prev & ~kPhaseMask) == kRefOne) {
                    assert((prev & kPhaseMask) == kCompleted);
                    cancel_reg_.unregister();
                    release_target_guard();
                    return false;
                }
                return true; // T7 will wake us; never touch `this` again!
            } else {
                // T8: phase == kCompleted; L0 completed before we released Ref#1.
                assert(phase == kCompleted);
                const uint32_t prev = state_refs_.fetch_sub(kRefOne, std::memory_order_acq_rel);
                assert((prev & ~kPhaseMask) == kRefOne);
                (void)prev;
                cancel_reg_.unregister();
                release_target_guard();
                return false;
            }
        }
    }

    void finish_resume_common() noexcept {
        const uint32_t s = state_refs_.load(std::memory_order_acquire);
        assert(s == 0u || s == kCompleted);
        (void)s;
        resume_dispatched_.store(0u, std::memory_order_release);
        cancel_reg_.unregister();
    }

    OpStorage               op_storage_{};
    TaskNode                resume_node_{};
    CancelCallbackNode      cancel_reg_{};
    EngineScheduler         sched_{};
    TrackedOpGuard          tracked_{};
    CancelToken             cancel_{};
    std::coroutine_handle<> coro_{};
    slc_op_t                op_handle_ = nullptr;
    std::atomic<uint32_t>   state_refs_{0u};
    slc_err_t               result_ec_ = SLC_OK;
    std::atomic<uint8_t>    resume_dispatched_{0u};
};

template <>
class OpAwaiterBase<CoroCqDispatcher*> {
protected:
    static constexpr uint32_t kPhaseMask     = 3u;
    static constexpr uint32_t kInit          = 0u;
    static constexpr uint32_t kArmed         = 1u;
    static constexpr uint32_t kCancelClaimed = 2u;
    static constexpr uint32_t kCompleted     = 3u;
    static constexpr uint32_t kRefOne        = 4u;

    OpAwaiterBase(CoroCqDispatcher* disp, CancelToken cancel) noexcept
        : cq_disp_(disp), cancel_(cancel) {}

    OpAwaiterBase(const OpAwaiterBase&) = delete;
    OpAwaiterBase& operator=(const OpAwaiterBase&) = delete;
    OpAwaiterBase(OpAwaiterBase&&) = delete;
    OpAwaiterBase& operator=(OpAwaiterBase&&) = delete;

    ~OpAwaiterBase() noexcept {
        const uint32_t s = state_refs_.load(std::memory_order_acquire);
        if ((s != 0u && s != kCompleted) ||
            resume_dispatched_.load(std::memory_order_acquire) != 0u) {
            ::sluice::cxx::detail::fatal_dtor_error("OpAwaiterBase", Error::busy);
        }
    }

    // B04-R2-02: Acquire CQ user guard BEFORE any valid()/cq_ref()/fast-path probe!
    [[nodiscard]] bool acquire_ready_target_guard() noexcept {
        return cq_usage_.try_acquire(cq_disp_);
    }

    void release_target_guard() noexcept { cq_usage_.release(); }
    [[nodiscard]] bool target_valid() const noexcept {
        return cq_disp_ != nullptr && cq_disp_->valid();
    }
    [[nodiscard]] Status begin_suspend_target_guard() noexcept {
        // Reuse the cq_usage_ already acquired in await_ready().
        return cq_usage_.active() ? Status::ok() : Status(Error::engine_closing);
    }

    static void deferred_resume_dispatch(CoroCqRecord* rec,
                                         const slc_cq_event_t* /*ev*/) noexcept {
        auto* self = static_cast<OwnedCqRecord<OpAwaiterBase>*>(rec)->owner;
        const std::coroutine_handle<> h = self->coro_;
        // B04-R2-05: Release exclusive cq_usage_ before resuming coroutine.
        self->cq_usage_.release();
        h.resume();
    }

    void dispatch_resume_deferred() noexcept {
        cq_rec_.owner = this;
        cq_rec_.dispatch_fn = &OpAwaiterBase::deferred_resume_dispatch;
        resume_dispatched_.store(1u, std::memory_order_release);
        cq_disp_->enqueue_deferred(&cq_rec_);
    }

    static void on_cancel_trampoline(void* ctx) noexcept {
        auto* self = static_cast<OpAwaiterBase*>(ctx);
        self->on_cancel();
    }

    void on_cancel() noexcept {
        uint32_t cur = state_refs_.load(std::memory_order_acquire);
        for (;;) {
            const uint32_t phase = cur & kPhaseMask;
            const uint32_t refs = cur & ~kPhaseMask;
            if (phase >= kCancelClaimed || refs == 0u) {
                return; // T9
            }
            if (phase == kInit) {
                const uint32_t next = refs | kCancelClaimed;
                if (state_refs_.compare_exchange_weak(
                        cur, next, std::memory_order_acq_rel, std::memory_order_acquire)) {
                    return;
                }
            } else {
                const uint32_t next = (refs + kRefOne) | kCancelClaimed;
                if (state_refs_.compare_exchange_weak(
                        cur, next, std::memory_order_acq_rel, std::memory_order_acquire)) {
                    (void)slc_op_cancel(op_handle_);
                    const uint32_t prev = state_refs_.fetch_sub(kRefOne, std::memory_order_acq_rel);
                    if ((prev & ~kPhaseMask) == kRefOne) {
                        assert((prev & kPhaseMask) == kCompleted);
                        dispatch_resume_deferred();
                    }
                    return;
                }
            }
        }
    }

    // T7 in CQ drain_once() non-callback context: if refs drops to 0, resume directly on consumer.
    void on_l0_completed_in_cq_drain() noexcept {
        uint32_t cur = state_refs_.load(std::memory_order_acquire);
        for (;;) {
            assert((cur & kPhaseMask) != kCompleted);
            const uint32_t next = ((cur & ~kPhaseMask) - kRefOne) | kCompleted;
            if (state_refs_.compare_exchange_weak(
                    cur, next, std::memory_order_acq_rel, std::memory_order_acquire)) {
                if ((next & ~kPhaseMask) == 0u) {
                    const std::coroutine_handle<> h = coro_;
                    cq_usage_.release();
                    h.resume();
                }
                return;
            }
        }
    }

    template <typename IssueFn>
    [[nodiscard]] bool suspend_with_l0(std::coroutine_handle<> caller, IssueFn&& issue_fn) noexcept {
        const Status guard_st = begin_suspend_target_guard();
        if (!guard_st) {
            result_ec_ = to_raw(guard_st.error());
            return false;
        }

        coro_ = caller;
        op_handle_ = nullptr;
        state_refs_.store((2u * kRefOne) | kInit, std::memory_order_release);

        if (cancel_.valid()) {
            if (!cancel_reg_.try_register(cancel_, &OpAwaiterBase::on_cancel_trampoline, this)) {
                result_ec_ = to_raw(cancel_.reason());
                state_refs_.store(kCompleted, std::memory_order_release);
                release_target_guard();
                return false;
            }
        }

        slc_op_t out_op = nullptr;
        const slc_err_t rc = issue_fn(out_op);
        if (rc != SLC_PENDING) {
            (void)state_refs_.exchange(kCompleted, std::memory_order_acq_rel);
            cancel_reg_.unregister();
            release_target_guard();
            return false;
        }

        op_handle_ = out_op;
        uint32_t cur = state_refs_.load(std::memory_order_acquire);
        for (;;) {
            const uint32_t phase = cur & kPhaseMask;
            if (phase == kInit) {
                const uint32_t next = ((cur & ~kPhaseMask) - kRefOne) | kArmed;
                if (state_refs_.compare_exchange_weak(
                        cur, next, std::memory_order_acq_rel, std::memory_order_acquire)) {
                    return true;
                }
            } else if (phase == kCancelClaimed) {
                (void)slc_op_cancel(op_handle_);
                const uint32_t prev = state_refs_.fetch_sub(kRefOne, std::memory_order_acq_rel);
                if ((prev & ~kPhaseMask) == kRefOne) {
                    assert((prev & kPhaseMask) == kCompleted);
                    cancel_reg_.unregister();
                    release_target_guard();
                    return false;
                }
                return true;
            } else {
                assert(phase == kCompleted);
                const uint32_t prev = state_refs_.fetch_sub(kRefOne, std::memory_order_acq_rel);
                assert((prev & ~kPhaseMask) == kRefOne);
                (void)prev;
                cancel_reg_.unregister();
                release_target_guard();
                return false;
            }
        }
    }

    void finish_resume_common() noexcept {
        const uint32_t s = state_refs_.load(std::memory_order_acquire);
        assert(s == 0u || s == kCompleted);
        (void)s;
        resume_dispatched_.store(0u, std::memory_order_release);
        cancel_reg_.unregister();
    }

    OpStorage                      op_storage_{};
    CancelCallbackNode             cancel_reg_{};
    OwnedCqRecord<OpAwaiterBase>   cq_rec_{};
    CoroCqDispatcher*              cq_disp_ = nullptr;
    CoroCqUsageGuard        cq_usage_{};
    CancelToken             cancel_{};
    std::coroutine_handle<> coro_{};
    slc_op_t                op_handle_ = nullptr;
    std::atomic<uint32_t>   state_refs_{0u};
    slc_err_t               result_ec_ = SLC_OK;
    std::atomic<uint8_t>    resume_dispatched_{0u};
};

} // namespace detail

// --- (1) GateAcquireAwaiter<ResumeTarget> ---

template <typename ResumeTarget>
class [[nodiscard]] GateAcquireAwaiter : private detail::OpAwaiterBase<ResumeTarget> {
    using Base = detail::OpAwaiterBase<ResumeTarget>;
    static constexpr bool kIsCq = std::is_same_v<ResumeTarget, CoroCqDispatcher*>;

public:
    GateAcquireAwaiter(GateRef gate,
                       LaneClass cls,
                       int64_t est_bytes,
                       ResumeTarget target,
                       OpAttrs attrs,
                       CancelToken cancel,
                       uint32_t ordinal,
                       GroupRef group,
                       bool try_fast_path) noexcept
        : Base(target, cancel),
          gate_(gate),
          attrs_(attrs),
          group_(group),
          est_bytes_(est_bytes),
          ordinal_(ordinal),
          cls_(cls),
          try_fast_path_(try_fast_path) {}

    GateAcquireAwaiter(const GateAcquireAwaiter&) = delete;
    GateAcquireAwaiter& operator=(const GateAcquireAwaiter&) = delete;
    GateAcquireAwaiter(GateAcquireAwaiter&&) = delete;
    GateAcquireAwaiter& operator=(GateAcquireAwaiter&&) = delete;

    ~GateAcquireAwaiter() noexcept {
        if (result_lease_ != 0u && gate_.valid()) {
            (void)slc_gate_release(gate_.native_handle(), result_lease_);
            result_lease_ = 0u;
        }
    }

    [[nodiscard]] bool await_ready() noexcept {
        // B04-R2-02: In CQ mode, acquire user guard BEFORE valid()/cq_ref()/fast-path!
        if constexpr (kIsCq) {
            if (!this->acquire_ready_target_guard()) {
                this->result_ec_ = SLC_ERR_ENGINE_CLOSING;
                return true;
            }
        }
        if (!gate_.valid() || !this->target_valid()) {
            this->result_ec_ = SLC_ERR_INVALID_ARG;
            this->release_target_guard();
            return true;
        }
        if constexpr (kIsCq) {
            const CqRef disp_cq = this->cq_disp_->cq_ref();
            if (attrs_.cq.valid() && attrs_.cq != disp_cq) {
                this->result_ec_ = SLC_ERR_INVALID_ARG;
                this->release_target_guard();
                return true;
            }
            attrs_.cq = disp_cq;
        } else {
            if (attrs_.cq.valid()) {
                this->result_ec_ = SLC_ERR_INVALID_ARG;
                return true;
            }
        }
        if (this->cancel_.is_cancelled()) {
            SLUICE_CORO_TEST_ON_AWAIT_READY_CANCEL();
            this->result_ec_ = to_raw(this->cancel_.reason());
            this->release_target_guard();
            return true;
        }
        if (try_fast_path_) {
            slc_lease_token_t tok = 0u;
            const slc_err_t rc = slc_gate_try_acquire(
                gate_.native_handle(),
                group_.native_handle(),
                ordinal_,
                static_cast<slc_lane_class_t>(cls_),
                est_bytes_,
                &tok);
            if (rc == SLC_OK) {
                this->result_ec_ = SLC_OK;
                result_lease_ = tok;
                this->release_target_guard();
                return true;
            }
            if (rc != SLC_ERR_BUSY) {
                this->result_ec_ = rc;
                this->release_target_guard();
                return true;
            }
        }
        return false;
    }

    [[nodiscard]] bool await_suspend(std::coroutine_handle<> caller) noexcept {
        return this->suspend_with_l0(caller, [this](slc_op_t& out_op) noexcept -> slc_err_t {
            slc_op_attrs_t raw_attrs{};
            const Status as = attrs_.to_raw(raw_attrs);
            if (!as) {
                this->result_ec_ = to_raw(as.error());
                return this->result_ec_;
            }
            slc_lease_token_t sync_lease = 0u;
            slc_err_t rc = SLC_OK;
            if constexpr (kIsCq) {
                this->cq_rec_.owner = this;
                this->cq_rec_.dispatch_fn = &GateAcquireAwaiter::cq_dispatch_trampoline;
                this->cq_disp_->register_cq_record(&this->cq_rec_);
                rc = slc_gate_acquire_async_ex(
                    gate_.native_handle(),
                    group_.native_handle(),
                    ordinal_,
                    static_cast<slc_lane_class_t>(cls_),
                    est_bytes_,
                    &raw_attrs,
                    this->op_storage_.raw(),
                    nullptr,
                    &this->cq_rec_,
                    &sync_lease,
                    &out_op);
                if (rc != SLC_PENDING) {
                    this->cq_disp_->unregister_cq_record(&this->cq_rec_);
                }
            } else {
                rc = slc_gate_acquire_async_ex(
                    gate_.native_handle(),
                    group_.native_handle(),
                    ordinal_,
                    static_cast<slc_lane_class_t>(cls_),
                    est_bytes_,
                    &raw_attrs,
                    this->op_storage_.raw(),
                    &GateAcquireAwaiter::complete_trampoline,
                    this,
                    &sync_lease,
                    &out_op);
            }
            if (rc == SLC_OK) {
                this->result_ec_ = SLC_OK;
                result_lease_ = sync_lease;
            } else if (rc != SLC_PENDING) {
                this->result_ec_ = rc;
            }
            return rc;
        });
    }

    [[nodiscard]] Expected<Lease, Error> await_resume() noexcept {
        this->finish_resume_common();
        if (this->result_ec_ != SLC_OK) {
            return from_raw_error(this->result_ec_);
        }
        const slc_lease_token_t tok = std::exchange(result_lease_, 0u);
        return Lease::from_native(gate_.native_handle(), tok);
    }

private:
    static void complete_trampoline(void* ctx, slc_err_t ec, slc_lease_token_t lease) noexcept {
        auto* self = static_cast<GateAcquireAwaiter*>(ctx);
        self->result_ec_ = ec;
        self->result_lease_ = (ec == SLC_OK) ? lease : 0u;
        self->on_l0_completed_callback();
    }

    static void cq_dispatch_trampoline(CoroCqRecord* rec, const slc_cq_event_t* ev) noexcept {
        if constexpr (kIsCq) {
            auto* base = static_cast<detail::OwnedCqRecord<Base>*>(rec)->owner;
            auto* self = static_cast<GateAcquireAwaiter*>(base);
            assert(ev != nullptr);
            self->result_ec_ = ev->op_ec;
            self->result_lease_ = (ev->op_ec == SLC_OK) ? ev->lease : 0u;
            self->on_l0_completed_in_cq_drain();
        } else {
            (void)rec;
            (void)ev;
        }
    }

    GateRef           gate_{};
    OpAttrs           attrs_{};
    GroupRef          group_{};
    int64_t           est_bytes_ = 0;
    slc_lease_token_t result_lease_ = 0u;
    uint32_t          ordinal_ = 0u;
    LaneClass         cls_ = LaneClass::fast;
    bool              try_fast_path_ = true;
};

static_assert(sizeof(GateAcquireAwaiter<EngineScheduler>) <= 640u,
              "GateAcquireAwaiter<EngineScheduler> exceeds 640B bound");
static_assert(sizeof(GateAcquireAwaiter<CoroCqDispatcher*>) <= 512u,
              "GateAcquireAwaiter<CoroCqDispatcher*> exceeds 512B bound");

[[nodiscard]] inline GateAcquireAwaiter<EngineScheduler> acquire(
    GateRef gate,
    LaneClass cls,
    int64_t est_bytes,
    EngineScheduler sched,
    OpAttrs attrs = {},
    CancelToken cancel = {},
    uint32_t ordinal = 0u,
    GroupRef group = {},
    bool try_fast_path = true) noexcept {
    return GateAcquireAwaiter<EngineScheduler>(
        gate, cls, est_bytes, sched, attrs, cancel, ordinal, group, try_fast_path);
}

[[nodiscard]] inline GateAcquireAwaiter<EngineScheduler> acquire(
    ByteGate& gate,
    LaneClass cls,
    int64_t est_bytes,
    EngineScheduler sched,
    OpAttrs attrs = {},
    CancelToken cancel = {},
    uint32_t ordinal = 0u,
    GroupRef group = {},
    bool try_fast_path = true) noexcept {
    return acquire(gate.ref(), cls, est_bytes, sched, attrs, cancel, ordinal, group, try_fast_path);
}

[[nodiscard]] inline GateAcquireAwaiter<CoroCqDispatcher*> acquire(
    GateRef gate,
    LaneClass cls,
    int64_t est_bytes,
    CoroCqDispatcher& cq_disp,
    OpAttrs attrs = {},
    CancelToken cancel = {},
    uint32_t ordinal = 0u,
    GroupRef group = {},
    bool try_fast_path = true) noexcept {
    return GateAcquireAwaiter<CoroCqDispatcher*>(
        gate, cls, est_bytes, &cq_disp, attrs, cancel, ordinal, group, try_fast_path);
}

[[nodiscard]] inline GateAcquireAwaiter<CoroCqDispatcher*> acquire(
    ByteGate& gate,
    LaneClass cls,
    int64_t est_bytes,
    CoroCqDispatcher& cq_disp,
    OpAttrs attrs = {},
    CancelToken cancel = {},
    uint32_t ordinal = 0u,
    GroupRef group = {},
    bool try_fast_path = true) noexcept {
    return acquire(gate.ref(), cls, est_bytes, cq_disp, attrs, cancel, ordinal, group, try_fast_path);
}

// --- (2) TokenPermitAwaiter<PermitT> (SLUICE_1.4 Token Mode, CQ-only) ---

template <typename PermitT = void>
class [[nodiscard]] TokenPermitAwaiter : private detail::OpAwaiterBase<CoroCqDispatcher*> {
    using Base = detail::OpAwaiterBase<CoroCqDispatcher*>;
    using GuardT = std::conditional_t<std::is_void_v<PermitT>, PermitGuard, TypedPermitGuard<PermitT>>;

public:
    TokenPermitAwaiter(slc_lane_t lane,
                       CoroCqDispatcher* cq_disp,
                       LaneClass cls,
                       OpAttrs attrs,
                       CancelToken cancel,
                       uint32_t ordinal,
                       GroupRef group,
                       bool try_fast_path) noexcept
        : Base(cq_disp, cancel),
          lane_(lane),
          attrs_(attrs),
          group_(group),
          ordinal_(ordinal),
          cls_(cls),
          try_fast_path_(try_fast_path) {}

    TokenPermitAwaiter(const TokenPermitAwaiter&) = delete;
    TokenPermitAwaiter& operator=(const TokenPermitAwaiter&) = delete;
    TokenPermitAwaiter(TokenPermitAwaiter&&) = delete;
    TokenPermitAwaiter& operator=(TokenPermitAwaiter&&) = delete;

    ~TokenPermitAwaiter() noexcept {
        if (result_permit_.token != 0u && lane_ != nullptr) {
            (void)slc_lane_release_permit(lane_, result_permit_.token);
            result_permit_.token = 0u;
        }
    }

    [[nodiscard]] bool await_ready() noexcept {
        if (!this->acquire_ready_target_guard()) {
            this->result_ec_ = SLC_ERR_ENGINE_CLOSING;
            return true;
        }
        if (lane_ == nullptr || !this->target_valid()) {
            this->result_ec_ = SLC_ERR_INVALID_ARG;
            this->release_target_guard();
            return true;
        }
        const CqRef disp_cq = this->cq_disp_->cq_ref();
        if (attrs_.cq.valid() && attrs_.cq != disp_cq) {
            this->result_ec_ = SLC_ERR_INVALID_ARG;
            this->release_target_guard();
            return true;
        }
        attrs_.cq = disp_cq;

        if (this->cancel_.is_cancelled()) {
            SLUICE_CORO_TEST_ON_AWAIT_READY_CANCEL();
            this->result_ec_ = to_raw(this->cancel_.reason());
            this->release_target_guard();
            return true;
        }
        if (try_fast_path_) {
            slc_lane_permit_t p{};
            const slc_err_t rc = slc_lane_try_acquire_permit(
                lane_, group_.native_handle(), ordinal_, static_cast<slc_lane_class_t>(cls_), &p);
            if (rc == SLC_OK) {
                this->result_ec_ = SLC_OK;
                result_permit_ = p;
                this->release_target_guard();
                return true;
            }
            if (rc != SLC_ERR_BUSY) {
                this->result_ec_ = rc;
                this->release_target_guard();
                return true;
            }
        }
        return false;
    }

    [[nodiscard]] bool await_suspend(std::coroutine_handle<> caller) noexcept {
        return this->suspend_with_l0(caller, [this](slc_op_t& out_op) noexcept -> slc_err_t {
            slc_op_attrs_t raw_attrs{};
            const Status as = attrs_.to_raw(raw_attrs);
            if (!as) {
                this->result_ec_ = to_raw(as.error());
                return this->result_ec_;
            }
            this->cq_rec_.owner = this;
            this->cq_rec_.dispatch_fn = &TokenPermitAwaiter::cq_dispatch_trampoline;
            this->cq_disp_->register_cq_record(&this->cq_rec_);
            slc_lane_permit_t sync_p{};
            const slc_err_t rc = slc_lane_acquire_permit_async(
                lane_,
                group_.native_handle(),
                ordinal_,
                static_cast<slc_lane_class_t>(cls_),
                &raw_attrs,
                this->op_storage_.raw(),
                &this->cq_rec_,
                &sync_p,
                &out_op);
            if (rc != SLC_PENDING) {
                this->cq_disp_->unregister_cq_record(&this->cq_rec_);
            }
            if (rc == SLC_OK) {
                this->result_ec_ = SLC_OK;
                result_permit_ = sync_p;
            } else if (rc != SLC_PENDING) {
                this->result_ec_ = rc;
            }
            return rc;
        });
    }

    [[nodiscard]] Expected<GuardT, Error> await_resume() noexcept {
        this->finish_resume_common();
        if (this->result_ec_ != SLC_OK) {
            return from_raw_error(this->result_ec_);
        }
        const slc_lane_permit_t p = std::exchange(result_permit_, slc_lane_permit_t{});
        if constexpr (std::is_void_v<PermitT>) {
            return PermitGuard::from_native(lane_, p);
        } else {
            auto guard = TypedPermitGuard<PermitT>::adopt_native_unchecked(lane_, p);
            if (!guard.valid()) {
                if (p.token != 0u) {
                    (void)slc_lane_release_permit(lane_, p.token);
                }
                return Error::type_mismatch;
            }
            return guard;
        }
    }

private:
    static void cq_dispatch_trampoline(CoroCqRecord* rec, const slc_cq_event_t* ev) noexcept {
        auto* base = static_cast<detail::OwnedCqRecord<Base>*>(rec)->owner;
        auto* self = static_cast<TokenPermitAwaiter*>(base);
        assert(ev != nullptr);
        slc_lane_permit_t p{};
        const slc_err_t rc = slc_cq_event_extract_permit(ev, &p);
        self->result_ec_ = rc;
        self->result_permit_ = (rc == SLC_OK) ? p : slc_lane_permit_t{};
        self->on_l0_completed_in_cq_drain();
    }

    slc_lane_t        lane_ = nullptr;
    OpAttrs           attrs_{};
    GroupRef          group_{};
    slc_lane_permit_t result_permit_{};
    uint32_t          ordinal_ = 0u;
    LaneClass         cls_ = LaneClass::fast;
    bool              try_fast_path_ = true;
};

static_assert(sizeof(TokenPermitAwaiter<void>) <= 512u,
              "TokenPermitAwaiter<void> exceeds 512B bound");

[[nodiscard]] inline TokenPermitAwaiter<void> acquire_permit(
    TokenLaneRef lane,
    CoroCqDispatcher& cq_disp,
    LaneClass cls,
    OpAttrs attrs = {},
    CancelToken cancel = {},
    uint32_t ordinal = 0u,
    GroupRef group = {},
    bool try_fast_path = true) noexcept {
    return TokenPermitAwaiter<void>(
        lane.native_handle(), &cq_disp, cls, attrs, cancel, ordinal, group, try_fast_path);
}

[[nodiscard]] inline TokenPermitAwaiter<void> acquire_permit(
    TokenResourceLane& lane,
    CoroCqDispatcher& cq_disp,
    LaneClass cls,
    OpAttrs attrs = {},
    CancelToken cancel = {},
    uint32_t ordinal = 0u,
    GroupRef group = {},
    bool try_fast_path = true) noexcept {
    return acquire_permit(lane.ref(), cq_disp, cls, attrs, cancel, ordinal, group, try_fast_path);
}

template <typename PermitT>
[[nodiscard]] inline TokenPermitAwaiter<PermitT> acquire_permit(
    TypedTokenLaneRef<PermitT> lane,
    CoroCqDispatcher& cq_disp,
    LaneClass cls,
    OpAttrs attrs = {},
    CancelToken cancel = {},
    uint32_t ordinal = 0u,
    GroupRef group = {},
    bool try_fast_path = true) noexcept {
    return TokenPermitAwaiter<PermitT>(
        lane.native_handle(), &cq_disp, cls, attrs, cancel, ordinal, group, try_fast_path);
}

template <typename PermitT>
[[nodiscard]] inline TokenPermitAwaiter<PermitT> acquire_permit(
    TypedTokenResourceLane<PermitT>& lane,
    CoroCqDispatcher& cq_disp,
    LaneClass cls,
    OpAttrs attrs = {},
    CancelToken cancel = {},
    uint32_t ordinal = 0u,
    GroupRef group = {},
    bool try_fast_path = true) noexcept {
    return acquire_permit(lane.ref(), cq_disp, cls, attrs, cancel, ordinal, group, try_fast_path);
}

// --- (3) LaneRunAwaiter<LeafFn, ResumeTarget, PermitT> ---

template <typename LeafFn, typename ResumeTarget, typename PermitT = void>
class [[nodiscard]] LaneRunAwaiter : private detail::OpAwaiterBase<ResumeTarget> {
    using Base = detail::OpAwaiterBase<ResumeTarget>;
    static constexpr bool kIsCq = std::is_same_v<ResumeTarget, CoroCqDispatcher*>;

    static_assert(std::is_void_v<PermitT>
                      ? is_nothrow_leaf_callable_v<LeafFn>
                      : is_nothrow_typed_leaf_callable_v<LeafFn, PermitT>,
                  "LaneRunAwaiter requires a noexcept leaf callable returning Status or slc_err_t");

public:
    template <typename Fn>
    LaneRunAwaiter(slc_lane_t lane,
                   LaneClass cls,
                   Fn&& leaf_fn,
                   ResumeTarget target,
                   OpAttrs attrs,
                   CancelToken cancel,
                   uint32_t ordinal,
                   GroupRef group) noexcept
        : Base(target, cancel),
          lane_(lane),
          attrs_(attrs),
          group_(group),
          leaf_fn_(std::forward<Fn>(leaf_fn)),
          ordinal_(ordinal),
          cls_(cls) {}

    LaneRunAwaiter(const LaneRunAwaiter&) = delete;
    LaneRunAwaiter& operator=(const LaneRunAwaiter&) = delete;
    LaneRunAwaiter(LaneRunAwaiter&&) = delete;
    LaneRunAwaiter& operator=(LaneRunAwaiter&&) = delete;

    [[nodiscard]] bool await_ready() noexcept {
        if constexpr (kIsCq) {
            if (!this->acquire_ready_target_guard()) {
                this->result_ec_ = SLC_ERR_ENGINE_CLOSING;
                return true;
            }
        }
        if (lane_ == nullptr || !this->target_valid()) {
            this->result_ec_ = SLC_ERR_INVALID_ARG;
            this->release_target_guard();
            return true;
        }
        if constexpr (kIsCq) {
            const CqRef disp_cq = this->cq_disp_->cq_ref();
            if (attrs_.cq.valid() && attrs_.cq != disp_cq) {
                this->result_ec_ = SLC_ERR_INVALID_ARG;
                this->release_target_guard();
                return true;
            }
            attrs_.cq = disp_cq;
        } else {
            if (attrs_.cq.valid()) {
                this->result_ec_ = SLC_ERR_INVALID_ARG;
                return true;
            }
        }
        if (this->cancel_.is_cancelled()) {
            SLUICE_CORO_TEST_ON_AWAIT_READY_CANCEL();
            this->result_ec_ = to_raw(this->cancel_.reason());
            this->release_target_guard();
            return true;
        }
        return false;
    }

    [[nodiscard]] bool await_suspend(std::coroutine_handle<> caller) noexcept {
        return this->suspend_with_l0(caller, [this](slc_op_t& out_op) noexcept -> slc_err_t {
            slc_op_attrs_t raw_attrs{};
            const Status as = attrs_.to_raw(raw_attrs);
            if (!as) {
                this->result_ec_ = to_raw(as.error());
                return this->result_ec_;
            }
            slc_err_t sync_leaf_rc = SLC_OK;
            slc_err_t rc = SLC_OK;
            if constexpr (kIsCq) {
                this->cq_rec_.owner = this;
                this->cq_rec_.dispatch_fn = &LaneRunAwaiter::cq_dispatch_trampoline;
                this->cq_disp_->register_cq_record(&this->cq_rec_);
                rc = slc_lane_run_async_ex(
                    lane_,
                    group_.native_handle(),
                    ordinal_,
                    static_cast<slc_lane_class_t>(cls_),
                    &raw_attrs,
                    this->op_storage_.raw(),
                    &LaneRunAwaiter::leaf_trampoline,
                    this,
                    nullptr,
                    &this->cq_rec_,
                    &sync_leaf_rc,
                    &out_op);
                if (rc != SLC_PENDING) {
                    this->cq_disp_->unregister_cq_record(&this->cq_rec_);
                }
            } else {
                rc = slc_lane_run_async_ex(
                    lane_,
                    group_.native_handle(),
                    ordinal_,
                    static_cast<slc_lane_class_t>(cls_),
                    &raw_attrs,
                    this->op_storage_.raw(),
                    &LaneRunAwaiter::leaf_trampoline,
                    this,
                    &LaneRunAwaiter::done_trampoline,
                    this,
                    &sync_leaf_rc,
                    &out_op);
            }
            if (rc == SLC_OK) {
                this->result_ec_ = SLC_OK;
                leaf_rc_ = sync_leaf_rc;
            } else if (rc != SLC_PENDING) {
                this->result_ec_ = rc;
            }
            return rc;
        });
    }

    [[nodiscard]] Expected<LaneSyncResult, Error> await_resume() noexcept {
        this->finish_resume_common();
        if (this->result_ec_ != SLC_OK) {
            return from_raw_error(this->result_ec_);
        }
        return LaneSyncResult{leaf_rc_};
    }

private:
    static slc_err_t leaf_trampoline(uint32_t permit_id, void* permit_ctx, void* leaf_ctx) noexcept {
        auto* self = static_cast<LaneRunAwaiter*>(leaf_ctx);
        if constexpr (std::is_void_v<PermitT>) {
            if constexpr (::sluice::cxx::detail::is_nothrow_invocable_exact_v<
                              Status, LeafFn&, uint32_t, void*>) {
                return self->leaf_fn_(permit_id, permit_ctx).raw_code();
            } else {
                return self->leaf_fn_(permit_id, permit_ctx);
            }
        } else {
            PermitT* const p = permit_cast_unchecked<PermitT>(permit_ctx);
            if (p == nullptr) {
                return SLC_ERR_TYPE_MISMATCH;
            }
            if constexpr (::sluice::cxx::detail::is_nothrow_invocable_exact_v<
                              Status, LeafFn&, uint32_t, PermitT&>) {
                return self->leaf_fn_(permit_id, *p).raw_code();
            } else {
                return self->leaf_fn_(permit_id, *p);
            }
        }
    }

    static void done_trampoline(void* ctx, slc_err_t op_ec, slc_err_t leaf_rc) noexcept {
        auto* self = static_cast<LaneRunAwaiter*>(ctx);
        self->result_ec_ = op_ec;
        self->leaf_rc_ = leaf_rc;
        self->on_l0_completed_callback();
    }

    static void cq_dispatch_trampoline(CoroCqRecord* rec, const slc_cq_event_t* ev) noexcept {
        if constexpr (kIsCq) {
            auto* base = static_cast<detail::OwnedCqRecord<Base>*>(rec)->owner;
            auto* self = static_cast<LaneRunAwaiter*>(base);
            assert(ev != nullptr);
            self->result_ec_ = ev->op_ec;
            self->leaf_rc_ = ev->leaf_rc;
            self->on_l0_completed_in_cq_drain();
        } else {
            (void)rec;
            (void)ev;
        }
    }

    slc_lane_t lane_ = nullptr;
    OpAttrs    attrs_{};
    GroupRef   group_{};
    LeafFn     leaf_fn_;
    slc_err_t  leaf_rc_ = SLC_OK;
    uint32_t   ordinal_ = 0u;
    LaneClass  cls_ = LaneClass::fast;
};

template <typename LeafFn>
#if SLUICE_CXX_HAS_CONCEPTS
    requires NothrowLeafCallable<std::decay_t<LeafFn>>
#endif
[[nodiscard]] inline LaneRunAwaiter<std::decay_t<LeafFn>, EngineScheduler, void> run_on_lane(
    LaneRef lane,
    LaneClass cls,
    LeafFn&& leaf_fn,
    EngineScheduler sched,
    OpAttrs attrs = {},
    CancelToken cancel = {},
    uint32_t ordinal = 0u,
    GroupRef group = {}) noexcept {
    return LaneRunAwaiter<std::decay_t<LeafFn>, EngineScheduler, void>(
        lane.native_handle(), cls, std::forward<LeafFn>(leaf_fn), sched, attrs, cancel, ordinal, group);
}

template <typename LeafFn>
#if SLUICE_CXX_HAS_CONCEPTS
    requires NothrowLeafCallable<std::decay_t<LeafFn>>
#endif
[[nodiscard]] inline LaneRunAwaiter<std::decay_t<LeafFn>, EngineScheduler, void> run_on_lane(
    ResourceLane& lane,
    LaneClass cls,
    LeafFn&& leaf_fn,
    EngineScheduler sched,
    OpAttrs attrs = {},
    CancelToken cancel = {},
    uint32_t ordinal = 0u,
    GroupRef group = {}) noexcept {
    return run_on_lane(lane.ref(), cls, std::forward<LeafFn>(leaf_fn), sched, attrs, cancel, ordinal, group);
}

template <typename LeafFn>
#if SLUICE_CXX_HAS_CONCEPTS
    requires NothrowLeafCallable<std::decay_t<LeafFn>>
#endif
[[nodiscard]] inline LaneRunAwaiter<std::decay_t<LeafFn>, CoroCqDispatcher*, void> run_on_lane(
    LaneRef lane,
    LaneClass cls,
    LeafFn&& leaf_fn,
    CoroCqDispatcher& cq_disp,
    OpAttrs attrs = {},
    CancelToken cancel = {},
    uint32_t ordinal = 0u,
    GroupRef group = {}) noexcept {
    return LaneRunAwaiter<std::decay_t<LeafFn>, CoroCqDispatcher*, void>(
        lane.native_handle(), cls, std::forward<LeafFn>(leaf_fn), &cq_disp, attrs, cancel, ordinal, group);
}

template <typename LeafFn>
#if SLUICE_CXX_HAS_CONCEPTS
    requires NothrowLeafCallable<std::decay_t<LeafFn>>
#endif
[[nodiscard]] inline LaneRunAwaiter<std::decay_t<LeafFn>, CoroCqDispatcher*, void> run_on_lane(
    ResourceLane& lane,
    LaneClass cls,
    LeafFn&& leaf_fn,
    CoroCqDispatcher& cq_disp,
    OpAttrs attrs = {},
    CancelToken cancel = {},
    uint32_t ordinal = 0u,
    GroupRef group = {}) noexcept {
    return run_on_lane(lane.ref(), cls, std::forward<LeafFn>(leaf_fn), cq_disp, attrs, cancel, ordinal, group);
}

template <typename PermitT, typename LeafFn>
#if SLUICE_CXX_HAS_CONCEPTS
    requires NothrowTypedLeafCallable<std::decay_t<LeafFn>, PermitT>
#endif
[[nodiscard]] inline LaneRunAwaiter<std::decay_t<LeafFn>, EngineScheduler, PermitT> run_on_lane(
    TypedLaneRef<PermitT> lane,
    LaneClass cls,
    LeafFn&& leaf_fn,
    EngineScheduler sched,
    OpAttrs attrs = {},
    CancelToken cancel = {},
    uint32_t ordinal = 0u,
    GroupRef group = {}) noexcept {
    return LaneRunAwaiter<std::decay_t<LeafFn>, EngineScheduler, PermitT>(
        lane.native_handle(), cls, std::forward<LeafFn>(leaf_fn), sched, attrs, cancel, ordinal, group);
}

template <typename PermitT, typename LeafFn>
#if SLUICE_CXX_HAS_CONCEPTS
    requires NothrowTypedLeafCallable<std::decay_t<LeafFn>, PermitT>
#endif
[[nodiscard]] inline LaneRunAwaiter<std::decay_t<LeafFn>, EngineScheduler, PermitT> run_on_lane(
    TypedResourceLane<PermitT>& lane,
    LaneClass cls,
    LeafFn&& leaf_fn,
    EngineScheduler sched,
    OpAttrs attrs = {},
    CancelToken cancel = {},
    uint32_t ordinal = 0u,
    GroupRef group = {}) noexcept {
    return run_on_lane(lane.ref(), cls, std::forward<LeafFn>(leaf_fn), sched, attrs, cancel, ordinal, group);
}

template <typename PermitT, typename LeafFn>
#if SLUICE_CXX_HAS_CONCEPTS
    requires NothrowTypedLeafCallable<std::decay_t<LeafFn>, PermitT>
#endif
[[nodiscard]] inline LaneRunAwaiter<std::decay_t<LeafFn>, CoroCqDispatcher*, PermitT> run_on_lane(
    TypedLaneRef<PermitT> lane,
    LaneClass cls,
    LeafFn&& leaf_fn,
    CoroCqDispatcher& cq_disp,
    OpAttrs attrs = {},
    CancelToken cancel = {},
    uint32_t ordinal = 0u,
    GroupRef group = {}) noexcept {
    return LaneRunAwaiter<std::decay_t<LeafFn>, CoroCqDispatcher*, PermitT>(
        lane.native_handle(), cls, std::forward<LeafFn>(leaf_fn), &cq_disp, attrs, cancel, ordinal, group);
}

template <typename PermitT, typename LeafFn>
#if SLUICE_CXX_HAS_CONCEPTS
    requires NothrowTypedLeafCallable<std::decay_t<LeafFn>, PermitT>
#endif
[[nodiscard]] inline LaneRunAwaiter<std::decay_t<LeafFn>, CoroCqDispatcher*, PermitT> run_on_lane(
    TypedResourceLane<PermitT>& lane,
    LaneClass cls,
    LeafFn&& leaf_fn,
    CoroCqDispatcher& cq_disp,
    OpAttrs attrs = {},
    CancelToken cancel = {},
    uint32_t ordinal = 0u,
    GroupRef group = {}) noexcept {
    return run_on_lane(lane.ref(), cls, std::forward<LeafFn>(leaf_fn), cq_disp, attrs, cancel, ordinal, group);
}

// --- (4) EngineScheduleAwaiter (schedule_on / yield_on) ---

class [[nodiscard]] EngineScheduleAwaiter {
public:
    EngineScheduleAwaiter(EngineScheduler sched, CancelToken cancel) noexcept
        : sched_(sched), cancel_(cancel) {}

    EngineScheduleAwaiter(const EngineScheduleAwaiter&) = delete;
    EngineScheduleAwaiter& operator=(const EngineScheduleAwaiter&) = delete;
    EngineScheduleAwaiter(EngineScheduleAwaiter&&) = delete;
    EngineScheduleAwaiter& operator=(EngineScheduleAwaiter&&) = delete;

    ~EngineScheduleAwaiter() noexcept {
        if (in_flight_.load(std::memory_order_acquire) != 0u) {
            ::sluice::cxx::detail::fatal_dtor_error("EngineScheduleAwaiter", Error::busy);
        }
    }

    [[nodiscard]] bool await_ready() noexcept {
        if (!sched_.valid()) {
            result_ec_ = SLC_ERR_INVALID_ARG;
            return true;
        }
        if (cancel_.is_cancelled()) {
            result_ec_ = to_raw(cancel_.reason());
            return true;
        }
        return false;
    }

    [[nodiscard]] bool await_suspend(std::coroutine_handle<> caller) noexcept {
        in_flight_.store(1u, std::memory_order_release);
        const slc_priority_t raw_prio =
            to_raw_priority(sched_.priority, sched_.flags | PriorityFlags::scoped_slot);
        const slc_lane_class_t raw_cls = static_cast<slc_lane_class_t>(sched_.lane_class);
        const slc_err_t rc = slc_engine_post_node(
            sched_.engine,
            node_.raw(),
            raw_prio,
            raw_cls,
            &detail::resume_coro_trampoline,
            caller.address(),
            nullptr);
        if (rc != SLC_OK) {
            in_flight_.store(0u, std::memory_order_release);
            result_ec_ = rc;
            return false;
        }
        return true; // Never touch `this` again!
    }

    [[nodiscard]] Status await_resume() noexcept {
        in_flight_.store(0u, std::memory_order_release);
        return status_from_raw(result_ec_);
    }

private:
    TaskNode             node_{};
    EngineScheduler      sched_{};
    CancelToken          cancel_{};
    slc_err_t            result_ec_ = SLC_OK;
    std::atomic<uint8_t> in_flight_{0u};
};

static_assert(sizeof(EngineScheduleAwaiter) <= 192u,
              "EngineScheduleAwaiter exceeds 192B bound");

[[nodiscard]] inline EngineScheduleAwaiter schedule_on(
    slc_engine_t eng,
    Priority prio = Priority::p1_compute,
    LaneClass cls = LaneClass::fast,
    CancelToken cancel = {},
    PriorityFlags flags = PriorityFlags::none) noexcept {
    return EngineScheduleAwaiter(EngineScheduler(eng, prio, cls, flags), cancel);
}

[[nodiscard]] inline EngineScheduleAwaiter schedule_on(
    Engine& eng,
    Priority prio = Priority::p1_compute,
    LaneClass cls = LaneClass::fast,
    CancelToken cancel = {},
    PriorityFlags flags = PriorityFlags::none) noexcept {
    return EngineScheduleAwaiter(EngineScheduler(eng, prio, cls, flags), cancel);
}

[[nodiscard]] inline EngineScheduleAwaiter schedule_on(
    EngineScheduler sched,
    CancelToken cancel = {}) noexcept {
    return EngineScheduleAwaiter(sched, cancel);
}

[[nodiscard]] inline EngineScheduleAwaiter yield_on(
    Engine& eng,
    Priority prio = Priority::p1_compute,
    LaneClass cls = LaneClass::fast,
    CancelToken cancel = {}) noexcept {
    return schedule_on(eng, prio, cls, cancel);
}

// --- (5a) GroupDrainAwaiter (coro::wait_drained) ---

class [[nodiscard]] GroupDrainAwaiter {
public:
    GroupDrainAwaiter(GroupRef group,
                      CoroCqDispatcher* cq_disp,
                      CancelToken cancel,
                      uint64_t user_tag) noexcept
        : group_(group), cq_disp_(cq_disp), cancel_(cancel), user_tag_(user_tag) {}

    GroupDrainAwaiter(const GroupDrainAwaiter&) = delete;
    GroupDrainAwaiter& operator=(const GroupDrainAwaiter&) = delete;
    GroupDrainAwaiter(GroupDrainAwaiter&&) = delete;
    GroupDrainAwaiter& operator=(GroupDrainAwaiter&&) = delete;

    ~GroupDrainAwaiter() noexcept {
        if (in_flight_.load(std::memory_order_acquire) != 0u) {
            ::sluice::cxx::detail::fatal_dtor_error("GroupDrainAwaiter", Error::busy);
        }
    }

    [[nodiscard]] bool await_ready() noexcept {
        if (!group_.valid() || cq_disp_ == nullptr) {
            result_ec_ = SLC_ERR_INVALID_ARG;
            return true;
        }
        if (!cq_usage_.try_acquire(cq_disp_)) {
            result_ec_ = SLC_ERR_ENGINE_CLOSING;
            return true;
        }
        if (!cq_disp_->valid()) {
            result_ec_ = SLC_ERR_INVALID_ARG;
            cq_usage_.release();
            return true;
        }
        return false;
    }

    [[nodiscard]] bool await_suspend(std::coroutine_handle<> caller) noexcept {
        coro_ = caller;
        cq_rec_.owner = this;
        cq_rec_.dispatch_fn = &GroupDrainAwaiter::cq_dispatch_trampoline;
        in_flight_.store(1u, std::memory_order_release);

        if (cancel_.valid()) {
            if (!cancel_reg_.try_register(cancel_, &GroupDrainAwaiter::on_cancel_trampoline, this)) {
                (void)slc_group_request_cancel(group_.native_handle(), 0u, to_raw(cancel_.reason()));
            }
        }

        // A4: Keep an extra local registration ref alive until slc_group_notify_on_drained returns,
        // preventing CQ shutdown/destroy while C wake_fn is still unwinding on an already-drained group.
        detail::CoroCqUsageGuard reg_guard;
        reg_guard.acquire_additional_unchecked(cq_disp_);
        cq_disp_->register_cq_record(&cq_rec_);

        const slc_err_t rc = slc_group_notify_on_drained(
            group_.native_handle(),
            cq_disp_->cq_ref().native_handle(),
            cq_node_.raw(),
            &cq_rec_,
            user_tag_);
        if (rc != SLC_OK) {
            cq_disp_->unregister_cq_record(&cq_rec_);
            in_flight_.store(0u, std::memory_order_release);
            cancel_reg_.unregister();
            result_ec_ = rc;
            reg_guard.release();
            cq_usage_.release();
            return false;
        }
        // Success: reg_guard destructor releases the extra registration ref now that C returned.
        return true;
    }

    [[nodiscard]] Status await_resume() noexcept {
        cancel_reg_.unregister();
        return status_from_raw(result_ec_);
    }

private:
    static void on_cancel_trampoline(void* ctx) noexcept {
        auto* self = static_cast<GroupDrainAwaiter*>(ctx);
        (void)slc_group_request_cancel(
            self->group_.native_handle(), 0u, to_raw(self->cancel_.reason()));
    }

    static void cq_dispatch_trampoline(CoroCqRecord* rec, const slc_cq_event_t* ev) noexcept {
        auto* self = static_cast<detail::OwnedCqRecord<GroupDrainAwaiter>*>(rec)->owner;
        assert(ev != nullptr);
        self->result_ec_ = ev->op_ec;
        self->in_flight_.store(0u, std::memory_order_release);
        const std::coroutine_handle<> h = self->coro_;
        self->cq_usage_.release();
        h.resume();
    }

    CqNode                                      cq_node_{};
    CancelCallbackNode                          cancel_reg_{};
    detail::OwnedCqRecord<GroupDrainAwaiter>    cq_rec_{};
    GroupRef                                    group_{};
    CoroCqDispatcher*        cq_disp_ = nullptr;
    detail::CoroCqUsageGuard cq_usage_{};
    CancelToken              cancel_{};
    std::coroutine_handle<>  coro_{};
    uint64_t                 user_tag_ = 0u;
    slc_err_t                result_ec_ = SLC_OK;
    std::atomic<uint8_t>     in_flight_{0u};
};

static_assert(sizeof(GroupDrainAwaiter) <= 192u, "GroupDrainAwaiter exceeds 192B bound");

[[nodiscard]] inline GroupDrainAwaiter wait_drained(
    GroupRef group,
    CoroCqDispatcher& cq_disp,
    CancelToken cancel = {},
    uint64_t user_tag = 0u) noexcept {
    return GroupDrainAwaiter(group, &cq_disp, cancel, user_tag);
}

[[nodiscard]] inline GroupDrainAwaiter wait_drained(
    TaskGroup& group,
    CoroCqDispatcher& cq_disp,
    CancelToken cancel = {},
    uint64_t user_tag = 0u) noexcept {
    return wait_drained(group.ref(), cq_disp, cancel, user_tag);
}

// --- (5b) CommitterDoneAwaiter (coro::wait_done) ---

class [[nodiscard]] CommitterDoneAwaiter {
public:
    CommitterDoneAwaiter(slc_committer_t committer,
                         CoroCqDispatcher* cq_disp,
                         uint64_t user_tag) noexcept
        : committer_(committer), cq_disp_(cq_disp), user_tag_(user_tag) {}

    CommitterDoneAwaiter(const CommitterDoneAwaiter&) = delete;
    CommitterDoneAwaiter& operator=(const CommitterDoneAwaiter&) = delete;
    CommitterDoneAwaiter(CommitterDoneAwaiter&&) = delete;
    CommitterDoneAwaiter& operator=(CommitterDoneAwaiter&&) = delete;

    ~CommitterDoneAwaiter() noexcept {
        if (in_flight_.load(std::memory_order_acquire) != 0u) {
            ::sluice::cxx::detail::fatal_dtor_error("CommitterDoneAwaiter", Error::busy);
        }
    }

    [[nodiscard]] bool await_ready() noexcept {
        if (committer_ == nullptr || cq_disp_ == nullptr) {
            result_ec_ = SLC_ERR_INVALID_ARG;
            return true;
        }
        if (!cq_usage_.try_acquire(cq_disp_)) {
            result_ec_ = SLC_ERR_ENGINE_CLOSING;
            return true;
        }
        if (!cq_disp_->valid()) {
            result_ec_ = SLC_ERR_INVALID_ARG;
            cq_usage_.release();
            return true;
        }
        return false;
    }

    [[nodiscard]] bool await_suspend(std::coroutine_handle<> caller) noexcept {
        coro_ = caller;
        cq_rec_.owner = this;
        cq_rec_.dispatch_fn = &CommitterDoneAwaiter::cq_dispatch_trampoline;
        in_flight_.store(1u, std::memory_order_release);

        // A4: Keep registration ref alive until slc_committer_notify_on_done returns.
        detail::CoroCqUsageGuard reg_guard;
        reg_guard.acquire_additional_unchecked(cq_disp_);
        cq_disp_->register_cq_record(&cq_rec_);

        const slc_err_t rc = slc_committer_notify_on_done(
            committer_,
            cq_disp_->cq_ref().native_handle(),
            cq_node_.raw(),
            &cq_rec_,
            user_tag_);
        if (rc != SLC_OK) {
            cq_disp_->unregister_cq_record(&cq_rec_);
            in_flight_.store(0u, std::memory_order_release);
            result_ec_ = rc;
            reg_guard.release();
            cq_usage_.release();
            return false;
        }
        return true;
    }

    [[nodiscard]] Status await_resume() noexcept {
        return status_from_raw(result_ec_);
    }

private:
    static void cq_dispatch_trampoline(CoroCqRecord* rec, const slc_cq_event_t* ev) noexcept {
        auto* self = static_cast<detail::OwnedCqRecord<CommitterDoneAwaiter>*>(rec)->owner;
        assert(ev != nullptr);
        self->result_ec_ = ev->op_ec;
        self->in_flight_.store(0u, std::memory_order_release);
        const std::coroutine_handle<> h = self->coro_;
        self->cq_usage_.release();
        h.resume();
    }

    CqNode                                      cq_node_{};
    detail::OwnedCqRecord<CommitterDoneAwaiter> cq_rec_{};
    slc_committer_t                             committer_ = nullptr;
    CoroCqDispatcher*        cq_disp_ = nullptr;
    detail::CoroCqUsageGuard cq_usage_{};
    std::coroutine_handle<>  coro_{};
    uint64_t                 user_tag_ = 0u;
    slc_err_t                result_ec_ = SLC_OK;
    std::atomic<uint8_t>     in_flight_{0u};
};

static_assert(sizeof(CommitterDoneAwaiter) <= 136u, "CommitterDoneAwaiter exceeds 136B bound");

[[nodiscard]] inline CommitterDoneAwaiter wait_done(
    slc_committer_t committer,
    CoroCqDispatcher& cq_disp,
    uint64_t user_tag = 0u) noexcept {
    return CommitterDoneAwaiter(committer, &cq_disp, user_tag);
}

[[nodiscard]] inline CommitterDoneAwaiter wait_done(
    OrderedCommitter& committer,
    CoroCqDispatcher& cq_disp,
    uint64_t user_tag = 0u) noexcept {
    return wait_done(committer.native_handle(), cq_disp, user_tag);
}

template <typename T, typename Deleter>
[[nodiscard]] inline CommitterDoneAwaiter wait_done(
    TypedOrderedCommitter<T, Deleter>& committer,
    CoroCqDispatcher& cq_disp,
    uint64_t user_tag = 0u) noexcept {
    return wait_done(committer.native_handle(), cq_disp, user_tag);
}

template <typename T>
[[nodiscard]] inline CommitterDoneAwaiter wait_done(
    ValueOrderedCommitter<T>& committer,
    CoroCqDispatcher& cq_disp,
    uint64_t user_tag = 0u) noexcept {
    return wait_done(committer.native_handle(), cq_disp, user_tag);
}


} // namespace coro
} // namespace cxx
} // namespace sluice

#endif // SLUICE_CXX_CORO_AWAITERS_HPP
