#ifndef SLUICE_EXECUTION_SENDERS_HPP
#define SLUICE_EXECUTION_SENDERS_HPP

// Sluice P2300 Senders: EngineScheduler, schedule, schedule_after, schedule_at,
// async_acquire, and async_acquire_permit.

#include <cstddef>
#include <cstdint>
#include <type_traits>
#include <utility>

#include <sluice/cxx/engine.hpp>
#include <sluice/cxx/gate.hpp>
#include <sluice/cxx/lane.hpp>
#include <sluice/cxx/timer.hpp>
#include <sluice/execution/core.hpp>
#include <sluice/execution/cq_dispatcher.hpp>

namespace sluice {
namespace execution {

using ::sluice::cxx::ByteGate;
using ::sluice::cxx::Engine;
using ::sluice::cxx::GateRef;
using ::sluice::cxx::Lease;
using ::sluice::cxx::OpAttrs;
using ::sluice::cxx::OpStorage;
using ::sluice::cxx::PermitGuard;
using ::sluice::cxx::ResourceLane;
using ::sluice::cxx::TaskNode;
using ::sluice::cxx::TokenLaneRef;
using ::sluice::cxx::TokenResourceLane;
using ::sluice::cxx::TrackedOpGuard;
using ::sluice::cxx::TypedPermitGuard;
using ::sluice::cxx::TypedTokenResourceLane;

// ============================================================================
// 5. Sluice Senders: schedule, schedule_after/at, async_acquire, async_acquire_permit
// ============================================================================

struct ScheduleOpts {
    Priority      priority   = Priority::p1_compute;
    LaneClass     lane_class = LaneClass::fast;
    PriorityFlags flags      = PriorityFlags::none;
};

template <typename Rcvr>
class ScheduleOp {
public:
    using operation_state_concept = operation_state_t;

    ScheduleOp(slc_engine_t eng, ScheduleOpts opts, Rcvr&& rcvr) noexcept
        : eng_(eng), opts_(opts), rcvr_(std::move(rcvr)) {}

    ScheduleOp(const ScheduleOp&) = delete;
    ScheduleOp& operator=(const ScheduleOp&) = delete;
    ScheduleOp(ScheduleOp&&) = delete;
    ScheduleOp& operator=(ScheduleOp&&) = delete;

    void start() noexcept {
        if (eng_ == nullptr) {
            set_error(std::move(rcvr_), Error::invalid_arg);
            return;
        }
        if (get_stop_token(get_env(rcvr_)).stop_requested()) {
            set_stopped(std::move(rcvr_));
            return;
        }
        const slc_priority_t raw_prio = to_raw_priority(
            opts_.priority, opts_.flags | PriorityFlags::scoped_slot);
        const slc_lane_class_t raw_cls = static_cast<slc_lane_class_t>(opts_.lane_class);
        const slc_err_t rc = slc_engine_post_node(
            eng_, node_.raw(), raw_prio, raw_cls, &ScheduleOp::work_trampoline, this, nullptr);
        if (rc != SLC_OK) {
            if (rc == SLC_ERR_CANCELLED) {
                set_stopped(std::move(rcvr_));
            } else {
                set_error(std::move(rcvr_), from_raw_error(rc));
            }
        }
    }

private:
    static void work_trampoline(uint32_t, void*, void* ctx) noexcept {
        auto* self = static_cast<ScheduleOp*>(ctx);
        if (get_stop_token(get_env(self->rcvr_)).stop_requested()) {
            set_stopped(std::move(self->rcvr_));
        } else {
            set_value(std::move(self->rcvr_));
        }
    }

    TaskNode     node_{};
    slc_engine_t eng_ = nullptr;
    ScheduleOpts opts_{};
    Rcvr         rcvr_;
};

class ScheduleSender;

class EngineScheduler {
public:
    using scheduler_concept = scheduler_t;

    constexpr EngineScheduler() noexcept = default;
    constexpr explicit EngineScheduler(slc_engine_t eng, ScheduleOpts opts = {}) noexcept
        : eng_(eng), opts_(opts) {}
    explicit EngineScheduler(Engine& eng, ScheduleOpts opts = {}) noexcept
        : eng_(eng.native_handle()), opts_(opts) {}

    [[nodiscard]] inline constexpr ScheduleSender schedule() const noexcept;

    [[nodiscard]] constexpr forward_progress_guarantee query(
        get_forward_progress_guarantee_t) const noexcept {
        return forward_progress_guarantee::parallel;
    }

    [[nodiscard]] constexpr bool valid() const noexcept { return eng_ != nullptr; }
    [[nodiscard]] constexpr slc_engine_t native_handle() const noexcept { return eng_; }
    [[nodiscard]] constexpr ScheduleOpts opts() const noexcept { return opts_; }

    [[nodiscard]] constexpr bool operator==(const EngineScheduler& other) const noexcept {
        return eng_ == other.eng_ &&
               opts_.priority == other.opts_.priority &&
               opts_.lane_class == other.opts_.lane_class &&
               opts_.flags == other.opts_.flags;
    }

private:
    slc_engine_t eng_ = nullptr;
    ScheduleOpts opts_{};
};

class ScheduleSender {
public:
    using sender_concept = sender_t;

    constexpr ScheduleSender(slc_engine_t eng, ScheduleOpts opts) noexcept
        : eng_(eng), opts_(opts) {}

    [[nodiscard]] constexpr auto get_env() const noexcept {
        return prop{get_completion_scheduler<set_value_t>, EngineScheduler{eng_, opts_}};
    }

    [[nodiscard]] static constexpr auto get_completion_signatures() noexcept
        -> completion_signatures<set_value_t(), set_error_t(Error), set_stopped_t()> {
        return {};
    }

    template <typename Env>
    [[nodiscard]] static constexpr auto get_completion_signatures(Env&&) noexcept
        -> completion_signatures<set_value_t(), set_error_t(Error), set_stopped_t()> {
        return {};
    }

    template <receiver R>
    [[nodiscard]] ScheduleOp<std::remove_cvref_t<R>> connect(R&& r) const noexcept {
        return ScheduleOp<std::remove_cvref_t<R>>(eng_, opts_, std::forward<R>(r));
    }

private:
    slc_engine_t eng_ = nullptr;
    ScheduleOpts opts_{};
};

inline constexpr ScheduleSender EngineScheduler::schedule() const noexcept {
    return ScheduleSender(eng_, opts_);
}

[[nodiscard]] inline ScheduleSender schedule(Engine& eng, ScheduleOpts opts = {}) noexcept {
    return ScheduleSender(eng.native_handle(), opts);
}

[[nodiscard]] inline ScheduleSender schedule(EngineScheduler sched) noexcept {
    return sched.schedule();
}

#if defined(SLC_ABI_VERSION_1_7)

// --- schedule_after / schedule_at (SLUICE_1.7 zero-alloc P2300 timer senders) ---

struct TimerScheduleOpts {
    Priority      priority         = Priority::p1_compute;
    LaneClass     lane_class       = LaneClass::fast;
    PriorityFlags flags            = PriorityFlags::none;
    OpAttrs       attrs{};
    // Contract: applies only to completions that enter SLC_PENDING (including
    // T5a/T8 races), hopping out of timer callback context onto an Engine worker.
    // Synchronous returns, immediate errors, and pre-cancel (T0/T1b/T2) deliver
    // inline on the initiator thread without an additional Engine post or thread
    // hop (preserving the caller's thread context). If slc_engine_post_node()
    // fails, the error is delivered inline in the current thread context.
    bool          resume_on_engine = true;
};

template <typename Rcvr>
class ScheduleAfterOp
    : private detail::ExecOpLifecycle<stop_token_of_t<env_of_t<Rcvr>>, ScheduleAfterOp<Rcvr>> {
    using Lifecycle =
        detail::ExecOpLifecycle<stop_token_of_t<env_of_t<Rcvr>>, ScheduleAfterOp<Rcvr>>;
    friend Lifecycle;

public:
    using operation_state_concept = operation_state_t;

    ScheduleAfterOp(slc_engine_t eng,
                    uint64_t target_value,
                    uint32_t arm_mode,
                    TimerScheduleOpts opts,
                    Rcvr&& rcvr) noexcept
        : eng_(eng),
          target_value_(target_value),
          arm_mode_(arm_mode),
          opts_(opts),
          rcvr_(std::move(rcvr)) {}

    ScheduleAfterOp(const ScheduleAfterOp&) = delete;
    ScheduleAfterOp& operator=(const ScheduleAfterOp&) = delete;
    ScheduleAfterOp(ScheduleAfterOp&&) = delete;
    ScheduleAfterOp& operator=(ScheduleAfterOp&&) = delete;

    void start() noexcept {
        if (eng_ == nullptr) {
            set_error(std::move(rcvr_), Error::invalid_arg);
            return;
        }
        // T0: Pre-start stop check (zero L0 / guard touch).
        const auto st = get_stop_token(get_env(rcvr_));
        if (this->precheck_stop(st)) {
            set_stopped(std::move(rcvr_));
            return;
        }
        slc_op_attrs_t raw_attrs{};
        const Status attr_st = opts_.attrs.to_raw(raw_attrs);
        if (!attr_st) {
            set_error(std::move(rcvr_), attr_st.error());
            return;
        }
        if (raw_attrs.cq_or_null != nullptr) {
            set_error(std::move(rcvr_), Error::invalid_arg);
            return;
        }
        if (opts_.resume_on_engine) {
            auto g = TrackedOpGuard::begin(eng_);
            if (!g) {
                set_error(std::move(rcvr_), g.error());
                return;
            }
            resume_guard_ = std::move(*g);
        }
        // T1 / T1b: Arm lifecycle & register stop callback.
        if (!this->arm_and_register_stop(st)) {
            if (resume_guard_.valid()) {
                (void)resume_guard_.end();
            }
            set_stopped(std::move(rcvr_));
            return;
        }
        slc_op_t raw_op = nullptr;
        const slc_err_t rc = slc_timer_arm_op(
            eng_,
            target_value_,
            arm_mode_,
            &raw_attrs,
            op_storage_.raw(),
            &ScheduleAfterOp::on_timer_fire,
            this,
            &raw_op);
        if (rc != SLC_PENDING) {
            // T2: Synchronous return.
            this->finish_sync_l0();
            if (resume_guard_.valid()) {
                (void)resume_guard_.end();
            }
            deliver(rc);
            return;
        }
        // T3 / T5 / T8.
        if (this->commit_pending_and_release_initiator(raw_op)) {
            this->dispatch_finalize();
        }
    }

private:
    void deliver(slc_err_t rc) noexcept {
        if (rc == SLC_OK) {
            set_value(std::move(rcvr_));
        } else if (rc == SLC_ERR_CANCELLED) {
            set_stopped(std::move(rcvr_));
        } else {
            set_error(std::move(rcvr_), from_raw_error(rc));
        }
    }

    static void resume_work(uint32_t, void*, void* ctx) noexcept {
        auto* self = static_cast<ScheduleAfterOp*>(ctx);
        // Safe: runs on Engine worker outside IN_TIMER/IN_CALLBACK.
        self->reset_stop_cb();
        self->deliver(self->pending_ec_);
    }

    void dispatch_finalize() noexcept {
        if (resume_guard_.valid()) {
            const slc_engine_t eng = resume_guard_.release();
            const slc_priority_t raw_prio = to_raw_priority(
                opts_.priority,
                opts_.flags | PriorityFlags::completion_drain | PriorityFlags::scoped_slot);
            const slc_lane_class_t raw_cls = static_cast<slc_lane_class_t>(opts_.lane_class);
            const slc_err_t post_rc = slc_engine_post_node(
                eng,
                resume_node_.raw(),
                raw_prio,
                raw_cls,
                &ScheduleAfterOp::resume_work,
                this,
                nullptr);
            (void)slc_engine_track_op_end(eng);
            if (post_rc != SLC_OK) {
                this->reset_stop_cb();
                deliver(post_rc);
            }
            return;
        }
        // Direct callback mode (resume_on_engine == false).
        this->reset_stop_cb();
        deliver(pending_ec_);
    }

    void dispatch_finalize_from_cancel() noexcept {
        dispatch_finalize();
    }

    static void on_timer_fire(void* ctx, slc_err_t ec, uint64_t /*user_tag*/) noexcept {
        auto* self = static_cast<ScheduleAfterOp*>(ctx);
        self->pending_ec_ = ec;
        if (self->complete_from_l0()) {
            self->dispatch_finalize();
        }
    }

    OpStorage         op_storage_{};
    TaskNode          resume_node_{};
    TrackedOpGuard    resume_guard_{};
    slc_engine_t      eng_ = nullptr;
    uint64_t          target_value_ = 0u;
    uint32_t          arm_mode_ = SLC_TIMER_ARM_RELATIVE_MS;
    TimerScheduleOpts opts_{};
    slc_err_t         pending_ec_ = SLC_OK;
    Rcvr              rcvr_;
};

class ScheduleAfterSender {
public:
    using sender_concept = sender_t;

    constexpr ScheduleAfterSender(slc_engine_t eng,
                                  uint64_t target_value,
                                  uint32_t arm_mode,
                                  TimerScheduleOpts opts) noexcept
        : eng_(eng), target_value_(target_value), arm_mode_(arm_mode), opts_(opts) {}

    [[nodiscard]] constexpr auto get_env() const noexcept {
        const ScheduleOpts sch_opts{opts_.priority, opts_.lane_class, opts_.flags};
        return prop{
            get_completion_scheduler<set_value_t>,
            EngineScheduler{opts_.resume_on_engine ? eng_ : nullptr, sch_opts}};
    }

    [[nodiscard]] static constexpr auto get_completion_signatures() noexcept
        -> completion_signatures<set_value_t(), set_error_t(Error), set_stopped_t()> {
        return {};
    }

    template <typename Env>
    [[nodiscard]] static constexpr auto get_completion_signatures(Env&&) noexcept
        -> completion_signatures<set_value_t(), set_error_t(Error), set_stopped_t()> {
        return {};
    }

    template <receiver R>
    [[nodiscard]] ScheduleAfterOp<std::remove_cvref_t<R>> connect(R&& r) const noexcept {
        return ScheduleAfterOp<std::remove_cvref_t<R>>(
            eng_, target_value_, arm_mode_, opts_, std::forward<R>(r));
    }

private:
    slc_engine_t      eng_ = nullptr;
    uint64_t          target_value_ = 0u;
    uint32_t          arm_mode_ = SLC_TIMER_ARM_RELATIVE_MS;
    TimerScheduleOpts opts_{};
};

[[nodiscard]] inline ScheduleAfterSender schedule_after(
    Engine& eng, uint64_t delay_ms, TimerScheduleOpts opts = {}) noexcept {
    return ScheduleAfterSender(eng.native_handle(), delay_ms, SLC_TIMER_ARM_RELATIVE_MS, opts);
}

[[nodiscard]] inline ScheduleAfterSender schedule_after(
    cxx::EngineRef eng, uint64_t delay_ms, TimerScheduleOpts opts = {}) noexcept {
    return ScheduleAfterSender(eng.native_handle(), delay_ms, SLC_TIMER_ARM_RELATIVE_MS, opts);
}

[[nodiscard]] inline ScheduleAfterSender schedule_at(
    Engine& eng, uint64_t deadline_abs_ns, TimerScheduleOpts opts = {}) noexcept {
    return ScheduleAfterSender(eng.native_handle(), deadline_abs_ns, SLC_TIMER_ARM_ABSOLUTE_NS, opts);
}

[[nodiscard]] inline ScheduleAfterSender schedule_at(
    cxx::EngineRef eng, uint64_t deadline_abs_ns, TimerScheduleOpts opts = {}) noexcept {
    return ScheduleAfterSender(eng.native_handle(), deadline_abs_ns, SLC_TIMER_ARM_ABSOLUTE_NS, opts);
}

#endif // defined(SLC_ABI_VERSION_1_7)

// --- async_acquire(ByteGate& / GateRef) ---

struct GateAcquireOpts {
    LaneClass lane_class    = LaneClass::fast;
    OpAttrs   attrs{};
    uint32_t  ordinal       = 0u;
    GroupRef  group{};
    bool      try_fast_path = true;
    // Contract: callback mode only (ignored in CQ mode); applies only to
    // completions that enter SLC_PENDING (including T5a/T8 races), hopping out
    // of gate callback context onto an Engine worker. Synchronous fast paths,
    // immediate errors, and pre-cancel (T0/T0b/T1b/T2) deliver inline on the
    // initiator thread without an additional Engine post or thread hop
    // (preserving the caller's thread context). If slc_engine_post_node() fails,
    // any acquired lease is released and the error is delivered inline in the
    // current thread context.
    Engine*   resume_engine = nullptr;
    Priority  resume_prio   = Priority::p1_compute;
};

template <typename Rcvr>
class GateAcquireOp
    : private detail::ExecOpLifecycle<stop_token_of_t<env_of_t<Rcvr>>, GateAcquireOp<Rcvr>> {
    using Lifecycle =
        detail::ExecOpLifecycle<stop_token_of_t<env_of_t<Rcvr>>, GateAcquireOp<Rcvr>>;
    friend Lifecycle;

public:
    using operation_state_concept = operation_state_t;

    GateAcquireOp(slc_gate_t gate,
                  int64_t est_bytes,
                  GateAcquireOpts opts,
                  ExecutionCqDispatcher* cq_disp,
                  Rcvr&& rcvr) noexcept
        : gate_(gate),
          est_bytes_(est_bytes),
          opts_(opts),
          cq_disp_(cq_disp),
          rcvr_(std::move(rcvr)) {}

    GateAcquireOp(const GateAcquireOp&) = delete;
    GateAcquireOp& operator=(const GateAcquireOp&) = delete;
    GateAcquireOp(GateAcquireOp&&) = delete;
    GateAcquireOp& operator=(GateAcquireOp&&) = delete;

    void start() noexcept {
        if (gate_ == nullptr) {
            set_error(std::move(rcvr_), Error::invalid_arg);
            return;
        }

        // T0: Pre-start stop check (zero L0 / guard / fast-path touch).
        const auto st = get_stop_token(get_env(rcvr_));
        if (this->precheck_stop(st)) {
            set_stopped(std::move(rcvr_));
            return;
        }

        // T0b: Fast path (zero atomics, zero stop callback registration).
        if (opts_.try_fast_path) {
            slc_lease_token_t tok = 0u;
            const slc_err_t try_rc = slc_gate_try_acquire(
                gate_,
                opts_.group.native_handle(),
                opts_.ordinal,
                static_cast<slc_lane_class_t>(opts_.lane_class),
                est_bytes_,
                &tok);
            if (try_rc == SLC_OK) {
                set_value(std::move(rcvr_), Lease::from_native(gate_, tok));
                return;
            }
            if (try_rc == SLC_ERR_CANCELLED) {
                set_stopped(std::move(rcvr_));
                return;
            }
            if (try_rc != SLC_ERR_BUSY) {
                set_error(std::move(rcvr_), from_raw_error(try_rc));
                return;
            }
        }

        slc_op_attrs_t raw_attrs{};
        const Status attr_st = opts_.attrs.to_raw(raw_attrs);
        if (!attr_st) {
            set_error(std::move(rcvr_), attr_st.error());
            return;
        }
        if (cq_disp_ != nullptr) {
            if (!cq_usage_.try_acquire(cq_disp_)) {
                set_error(std::move(rcvr_), Error::engine_closing);
                return;
            }
            if (!cq_disp_->valid()) {
                cq_usage_.release();
                set_error(std::move(rcvr_), Error::invalid_arg);
                return;
            }
            raw_attrs.cq_or_null = cq_disp_->cq_ref().native_handle();
            cq_rec_.owner = this;
            cq_rec_.dispatch_fn = &GateAcquireOp::cq_dispatch;

            detail::ExecCqUsageGuard reg_guard;
            reg_guard.acquire_additional_unchecked(cq_disp_);
            cq_disp_->register_cq_record(&cq_rec_);

            // T1 / T1b: Arm lifecycle & register stop callback.
            if (!this->arm_and_register_stop(st)) {
                cq_disp_->unregister_cq_record(&cq_rec_);
                reg_guard.release();
                cq_usage_.release();
                set_stopped(std::move(rcvr_));
                return;
            }

            slc_lease_token_t tok = 0u;
            slc_op_t op = nullptr;
            const slc_err_t rc = slc_gate_acquire_async_ex(
                gate_,
                opts_.group.native_handle(),
                opts_.ordinal,
                static_cast<slc_lane_class_t>(opts_.lane_class),
                est_bytes_,
                &raw_attrs,
                storage_.raw(),
                nullptr,
                &cq_rec_,
                &tok,
                &op);
            if (rc != SLC_PENDING) {
                // T2: Synchronous completion/error.
                this->finish_sync_l0();
                cq_disp_->unregister_cq_record(&cq_rec_);
                reg_guard.release();
                cq_usage_.release();
                deliver_result(rc, tok);
                return;
            }
            // T3 / T5 / T8.
            if (this->commit_pending_and_release_initiator(op)) {
                reg_guard.release();
                cq_usage_.release();
                deliver_result(pending_ec_, pending_tok_);
            }
            return;
        }

        // Callback mode (optional resume_engine hop out of IN_CALLBACK)
        if (opts_.resume_engine != nullptr) {
            auto g = TrackedOpGuard::begin(opts_.resume_engine->native_handle());
            if (!g) {
                set_error(std::move(rcvr_), g.error());
                return;
            }
            resume_guard_ = std::move(*g);
        }

        // T1 / T1b: Arm lifecycle & register stop callback.
        if (!this->arm_and_register_stop(st)) {
            if (resume_guard_.valid()) {
                (void)resume_guard_.end();
            }
            set_stopped(std::move(rcvr_));
            return;
        }

        slc_lease_token_t tok = 0u;
        slc_op_t op = nullptr;
        const slc_err_t rc = slc_gate_acquire_async_ex(
            gate_,
            opts_.group.native_handle(),
            opts_.ordinal,
            static_cast<slc_lane_class_t>(opts_.lane_class),
            est_bytes_,
            &raw_attrs,
            storage_.raw(),
            &GateAcquireOp::on_gate_complete,
            this,
            &tok,
            &op);
        if (rc != SLC_PENDING) {
            // T2: Synchronous completion/error.
            this->finish_sync_l0();
            if (resume_guard_.valid()) {
                (void)resume_guard_.end();
            }
            deliver_result(rc, tok);
            return;
        }
        // T3 / T5 / T8.
        if (this->commit_pending_and_release_initiator(op)) {
            this->dispatch_finalize_cb();
        }
    }

private:
    void deliver_result(slc_err_t rc, slc_lease_token_t tok) noexcept {
        if (rc == SLC_OK) {
            set_value(std::move(rcvr_), Lease::from_native(gate_, tok));
        } else if (rc == SLC_ERR_CANCELLED) {
            set_stopped(std::move(rcvr_));
        } else {
            set_error(std::move(rcvr_), from_raw_error(rc));
        }
    }

    static void resume_work(uint32_t, void*, void* ctx) noexcept {
        auto* self = static_cast<GateAcquireOp*>(ctx);
        // Safe: runs on Engine worker outside IN_CALLBACK.
        self->reset_stop_cb();
        self->deliver_result(self->pending_ec_, self->pending_tok_);
    }

    void dispatch_finalize_cb() noexcept {
        if (resume_guard_.valid()) {
            const slc_engine_t eng = resume_guard_.release();
            const slc_priority_t raw_prio = to_raw_priority(
                opts_.resume_prio,
                PriorityFlags::completion_drain | PriorityFlags::scoped_slot);
            const slc_err_t post_rc = slc_engine_post_node(
                eng,
                resume_node_.raw(),
                raw_prio,
                static_cast<slc_lane_class_t>(opts_.lane_class),
                &GateAcquireOp::resume_work,
                this,
                nullptr);
            (void)slc_engine_track_op_end(eng);
            if (post_rc != SLC_OK) {
                if (pending_ec_ == SLC_OK && pending_tok_ != 0u) {
                    (void)slc_gate_release(gate_, pending_tok_);
                    pending_tok_ = 0u;
                }
                this->reset_stop_cb();
                deliver_result(post_rc, 0u);
            }
            return;
        }
        // Direct callback mode (resume_engine == nullptr).
        this->reset_stop_cb();
        deliver_result(pending_ec_, pending_tok_);
    }

    void dispatch_finalize_from_cancel() noexcept {
        if (cq_disp_ != nullptr) {
            cq_disp_->enqueue_deferred(&cq_rec_);
            return;
        }
        dispatch_finalize_cb();
    }

    static void on_gate_complete(void* ctx, slc_err_t ec, slc_lease_token_t tok) noexcept {
        auto* self = static_cast<GateAcquireOp*>(ctx);
        self->pending_ec_ = ec;
        self->pending_tok_ = tok;
        if (self->complete_from_l0()) {
            self->dispatch_finalize_cb();
        }
    }

    static void cq_dispatch(ExecCqRecord* rec, const slc_cq_event_t* ev) noexcept {
        auto* self = static_cast<detail::OwnedExecCqRecord<GateAcquireOp>*>(rec)->owner;
        if (ev == nullptr) {
            // Deferred completion from T6 on cancelling thread.
            self->reset_stop_cb();
            self->cq_usage_.release();
            self->deliver_result(self->pending_ec_, self->pending_tok_);
            return;
        }
        const slc_err_t ec = ev->op_ec;
        self->pending_ec_ = ec;
        self->pending_tok_ = (ec == SLC_OK) ? ev->lease : 0u;
        if (self->complete_from_l0()) {
            self->reset_stop_cb();
            self->cq_usage_.release();
            self->deliver_result(self->pending_ec_, self->pending_tok_);
        }
    }

    OpStorage                                  storage_{};
    TaskNode                                   resume_node_{};
    TrackedOpGuard                             resume_guard_{};
    detail::OwnedExecCqRecord<GateAcquireOp>   cq_rec_{};
    detail::ExecCqUsageGuard                   cq_usage_{};
    slc_gate_t                                 gate_ = nullptr;
    int64_t                                    est_bytes_ = 0;
    GateAcquireOpts                            opts_{};
    ExecutionCqDispatcher*                     cq_disp_ = nullptr;
    slc_err_t                                  pending_ec_ = SLC_OK;
    slc_lease_token_t                          pending_tok_ = 0u;
    Rcvr                                       rcvr_;
};

class GateAcquireSender {
public:
    using sender_concept = sender_t;

    GateAcquireSender(slc_gate_t gate,
                      int64_t est_bytes,
                      GateAcquireOpts opts,
                      ExecutionCqDispatcher* cq_disp = nullptr) noexcept
        : gate_(gate), est_bytes_(est_bytes), opts_(opts), cq_disp_(cq_disp) {}

    [[nodiscard]] auto get_env() const noexcept {
        const ScheduleOpts sch_opts{opts_.resume_prio, opts_.lane_class, PriorityFlags::none};
        const slc_engine_t eng =
            (opts_.resume_engine != nullptr) ? opts_.resume_engine->native_handle() : nullptr;
        return prop{get_completion_scheduler<set_value_t>, EngineScheduler{eng, sch_opts}};
    }

    [[nodiscard]] static constexpr auto get_completion_signatures() noexcept
        -> completion_signatures<set_value_t(Lease), set_error_t(Error), set_stopped_t()> {
        return {};
    }

    template <typename Env>
    [[nodiscard]] static constexpr auto get_completion_signatures(Env&&) noexcept
        -> completion_signatures<set_value_t(Lease), set_error_t(Error), set_stopped_t()> {
        return {};
    }

    template <receiver R>
    [[nodiscard]] GateAcquireOp<std::remove_cvref_t<R>> connect(R&& r) const noexcept {
        return GateAcquireOp<std::remove_cvref_t<R>>(
            gate_, est_bytes_, opts_, cq_disp_, std::forward<R>(r));
    }

private:
    slc_gate_t             gate_ = nullptr;
    int64_t                est_bytes_ = 0;
    GateAcquireOpts        opts_{};
    ExecutionCqDispatcher* cq_disp_ = nullptr;
};

[[nodiscard]] inline GateAcquireSender async_acquire(
    GateRef gate, int64_t est_bytes, GateAcquireOpts opts = {}) noexcept {
    return GateAcquireSender(gate.native_handle(), est_bytes, opts, nullptr);
}

[[nodiscard]] inline GateAcquireSender async_acquire(
    ByteGate& gate, int64_t est_bytes, GateAcquireOpts opts = {}) noexcept {
    return GateAcquireSender(gate.native_handle(), est_bytes, opts, nullptr);
}

[[nodiscard]] inline GateAcquireSender async_acquire(
    GateRef gate,
    int64_t est_bytes,
    ExecutionCqDispatcher& cq_disp,
    GateAcquireOpts opts = {}) noexcept {
    return GateAcquireSender(gate.native_handle(), est_bytes, opts, &cq_disp);
}

[[nodiscard]] inline GateAcquireSender async_acquire(
    ByteGate& gate,
    int64_t est_bytes,
    ExecutionCqDispatcher& cq_disp,
    GateAcquireOpts opts = {}) noexcept {
    return GateAcquireSender(gate.native_handle(), est_bytes, opts, &cq_disp);
}

// --- async_acquire_permit(TokenResourceLane& / TokenLaneRef / TypedTokenResourceLane&) ---

struct PermitAcquireOpts {
    LaneClass lane_class    = LaneClass::fast;
    OpAttrs   attrs{};
    uint32_t  ordinal       = 0u;
    GroupRef  group{};
    bool      try_fast_path = true;
};

template <typename GuardT, typename Rcvr>
class PermitAcquireOp
    : private detail::ExecOpLifecycle<stop_token_of_t<env_of_t<Rcvr>>, PermitAcquireOp<GuardT, Rcvr>> {
    using Lifecycle =
        detail::ExecOpLifecycle<stop_token_of_t<env_of_t<Rcvr>>, PermitAcquireOp<GuardT, Rcvr>>;
    friend Lifecycle;

public:
    using operation_state_concept = operation_state_t;

    PermitAcquireOp(slc_lane_t lane,
                    ExecutionCqDispatcher* cq_disp,
                    PermitAcquireOpts opts,
                    Rcvr&& rcvr) noexcept
        : lane_(lane), cq_disp_(cq_disp), opts_(opts), rcvr_(std::move(rcvr)) {}

    PermitAcquireOp(const PermitAcquireOp&) = delete;
    PermitAcquireOp& operator=(const PermitAcquireOp&) = delete;
    PermitAcquireOp(PermitAcquireOp&&) = delete;
    PermitAcquireOp& operator=(PermitAcquireOp&&) = delete;

    void start() noexcept {
        if (lane_ == nullptr || cq_disp_ == nullptr) {
            set_error(std::move(rcvr_), Error::invalid_arg);
            return;
        }

        // T0: Pre-start stop check (zero L0 / guard / fast-path touch).
        const auto st = get_stop_token(get_env(rcvr_));
        if (this->precheck_stop(st)) {
            set_stopped(std::move(rcvr_));
            return;
        }

        // T0b: Fast path (zero atomics, zero stop callback registration).
        if (opts_.try_fast_path) {
            slc_lane_permit_t p{};
            const slc_err_t try_rc = slc_lane_try_acquire_permit(
                lane_,
                opts_.group.native_handle(),
                opts_.ordinal,
                static_cast<slc_lane_class_t>(opts_.lane_class),
                &p);
            if (try_rc == SLC_OK) {
                set_value(std::move(rcvr_), make_guard(p));
                return;
            }
            if (try_rc == SLC_ERR_CANCELLED) {
                set_stopped(std::move(rcvr_));
                return;
            }
            if (try_rc != SLC_ERR_BUSY) {
                set_error(std::move(rcvr_), from_raw_error(try_rc));
                return;
            }
        }

        if (!cq_usage_.try_acquire(cq_disp_)) {
            set_error(std::move(rcvr_), Error::engine_closing);
            return;
        }
        if (!cq_disp_->valid()) {
            cq_usage_.release();
            set_error(std::move(rcvr_), Error::invalid_arg);
            return;
        }

        slc_op_attrs_t raw_attrs{};
        const Status attr_st = opts_.attrs.to_raw(raw_attrs);
        if (!attr_st) {
            cq_usage_.release();
            set_error(std::move(rcvr_), attr_st.error());
            return;
        }
        raw_attrs.cq_or_null = cq_disp_->cq_ref().native_handle();
        cq_rec_.owner = this;
        cq_rec_.dispatch_fn = &PermitAcquireOp::cq_dispatch;

        detail::ExecCqUsageGuard reg_guard;
        reg_guard.acquire_additional_unchecked(cq_disp_);
        cq_disp_->register_cq_record(&cq_rec_);

        // T1 / T1b: Arm lifecycle & register stop callback.
        if (!this->arm_and_register_stop(st)) {
            cq_disp_->unregister_cq_record(&cq_rec_);
            reg_guard.release();
            cq_usage_.release();
            set_stopped(std::move(rcvr_));
            return;
        }

        slc_lane_permit_t p{};
        slc_op_t op = nullptr;
        const slc_err_t rc = slc_lane_acquire_permit_async(
            lane_,
            opts_.group.native_handle(),
            opts_.ordinal,
            static_cast<slc_lane_class_t>(opts_.lane_class),
            &raw_attrs,
            storage_.raw(),
            &cq_rec_,
            &p,
            &op);
        if (rc != SLC_PENDING) {
            // T2: Synchronous completion/error.
            this->finish_sync_l0();
            cq_disp_->unregister_cq_record(&cq_rec_);
            reg_guard.release();
            cq_usage_.release();
            deliver_result(rc, p);
            return;
        }
        // T3 / T5 / T8.
        if (this->commit_pending_and_release_initiator(op)) {
            reg_guard.release();
            cq_usage_.release();
            deliver_result(pending_ec_, pending_permit_);
        }
    }

private:
    [[nodiscard]] GuardT make_guard(const slc_lane_permit_t& p) const noexcept {
        if constexpr (std::is_same_v<GuardT, PermitGuard>) {
            return PermitGuard::from_native(lane_, p);
        } else {
            return GuardT::adopt_native_unchecked(lane_, p);
        }
    }

    void deliver_result(slc_err_t rc, const slc_lane_permit_t& p) noexcept {
        if (rc == SLC_OK) {
            set_value(std::move(rcvr_), make_guard(p));
        } else if (rc == SLC_ERR_CANCELLED) {
            set_stopped(std::move(rcvr_));
        } else {
            set_error(std::move(rcvr_), from_raw_error(rc));
        }
    }

    void dispatch_finalize_from_cancel() noexcept {
        cq_disp_->enqueue_deferred(&cq_rec_);
    }

    static void cq_dispatch(ExecCqRecord* rec, const slc_cq_event_t* ev) noexcept {
        auto* self = static_cast<detail::OwnedExecCqRecord<PermitAcquireOp>*>(rec)->owner;
        if (ev == nullptr) {
            // Deferred completion from T6 on cancelling thread.
            self->reset_stop_cb();
            self->cq_usage_.release();
            self->deliver_result(self->pending_ec_, self->pending_permit_);
            return;
        }
        const slc_err_t ec = ev->op_ec;
        slc_lane_permit_t p{};
        slc_err_t decode_rc = SLC_OK;
        if (ec == SLC_OK) {
            decode_rc = slc_cq_event_extract_permit(ev, &p);
        }
        self->pending_ec_ = (ec == SLC_OK && decode_rc != SLC_OK) ? decode_rc : ec;
        self->pending_permit_ = p;
        if (self->complete_from_l0()) {
            self->reset_stop_cb();
            self->cq_usage_.release();
            self->deliver_result(self->pending_ec_, self->pending_permit_);
        }
    }

    OpStorage                                   storage_{};
    detail::OwnedExecCqRecord<PermitAcquireOp>  cq_rec_{};
    detail::ExecCqUsageGuard                    cq_usage_{};
    slc_lane_t                                  lane_ = nullptr;
    ExecutionCqDispatcher*                      cq_disp_ = nullptr;
    PermitAcquireOpts                           opts_{};
    slc_err_t                                   pending_ec_ = SLC_OK;
    slc_lane_permit_t                           pending_permit_{};
    Rcvr                                        rcvr_;
};

template <typename GuardT>
class PermitAcquireSender {
public:
    using sender_concept = sender_t;

    PermitAcquireSender(slc_lane_t lane,
                        ExecutionCqDispatcher* cq_disp,
                        PermitAcquireOpts opts) noexcept
        : lane_(lane), cq_disp_(cq_disp), opts_(opts) {}

    [[nodiscard]] static constexpr auto get_completion_signatures() noexcept
        -> completion_signatures<set_value_t(GuardT), set_error_t(Error), set_stopped_t()> {
        return {};
    }

    template <typename Env>
    [[nodiscard]] static constexpr auto get_completion_signatures(Env&&) noexcept
        -> completion_signatures<set_value_t(GuardT), set_error_t(Error), set_stopped_t()> {
        return {};
    }

    template <receiver R>
    [[nodiscard]] PermitAcquireOp<GuardT, std::remove_cvref_t<R>> connect(R&& r) const noexcept {
        return PermitAcquireOp<GuardT, std::remove_cvref_t<R>>(
            lane_, cq_disp_, opts_, std::forward<R>(r));
    }

private:
    slc_lane_t             lane_ = nullptr;
    ExecutionCqDispatcher* cq_disp_ = nullptr;
    PermitAcquireOpts      opts_{};
};

[[nodiscard]] inline PermitAcquireSender<PermitGuard> async_acquire_permit(
    TokenLaneRef lane,
    ExecutionCqDispatcher& cq_disp,
    PermitAcquireOpts opts = {}) noexcept {
    return PermitAcquireSender<PermitGuard>(lane.native_handle(), &cq_disp, opts);
}

[[nodiscard]] inline PermitAcquireSender<PermitGuard> async_acquire_permit(
    TokenResourceLane& lane,
    ExecutionCqDispatcher& cq_disp,
    PermitAcquireOpts opts = {}) noexcept {
    return PermitAcquireSender<PermitGuard>(lane.native_handle(), &cq_disp, opts);
}

template <typename PermitT>
[[nodiscard]] inline PermitAcquireSender<TypedPermitGuard<PermitT>> async_acquire_permit(
    TypedTokenResourceLane<PermitT>& lane,
    ExecutionCqDispatcher& cq_disp,
    PermitAcquireOpts opts = {}) noexcept {
    return PermitAcquireSender<TypedPermitGuard<PermitT>>(lane.native_handle(), &cq_disp, opts);
}

// Compile-time guidance: slc_lane_acquire_permit_async is strictly Token-Mode (CQ-only).
// Use TokenResourceLane / TokenLaneRef / TypedTokenResourceLane<T> instead of ResourceLane.
inline void async_acquire_permit(
    ResourceLane&, ExecutionCqDispatcher&, PermitAcquireOpts = {}) = delete;


} // namespace execution
} // namespace sluice

#endif // SLUICE_EXECUTION_SENDERS_HPP
