#ifndef SLUICE_CXX_CORO_MANUAL_PULL_HPP
#define SLUICE_CXX_CORO_MANUAL_PULL_HPP

#include <sluice/cxx/coro/awaiters.hpp>
#include <sluice/cxx/committer.hpp>

#include <atomic>
#include <cassert>
#include <coroutine>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <type_traits>
#include <utility>

namespace sluice {
namespace cxx {
namespace coro {

// ============================================================================
// 11. SLUICE_1.5 MANUAL_PULL CommitterReadyWaitState, CommitterReadyAwaiter &
//     Zero-Alloc Cooperative YieldOnCqAwaiter (R3-B1 / R3-M9 / R3-M10 / R3-m1 / MC-D8)
// ============================================================================

struct CommitterWakeResult {
    bool   is_done = false;
    Status done_status = Status::ok();
};

class CommitterReadyAwaiter;

/**
 * Non-movable long-lived wait/retirement state block for SLUICE_1.5 MANUAL_PULL OrderedCommitter.
 * Supports same OR distinct ready_disp / done_disp (arbitrary thread concurrency via SpinLockGuard).
 *
 * Lifecycle ownership contract (M8):
 *   Setup/teardown methods (bind_config, abort_bind_before_create, register_done, begin_retire)
 *   are intended to be called serially by a single lifecycle owner (and handed off before retire);
 *   their state checks and in-progress reservations are additionally guarded by lock_.
 *
 * Safe destruction condition (enforced in ~CommitterReadyWaitState):
 *   1. All concurrent committer calls, pump coroutines, every CommitterReadyAwaiter, AND every
 *      host awaiter borrowing done_token() (e.g. wait_host_writable) MUST have completed their
 *      CancelCallbackNode::unregister() and exited/joined BEFORE calling begin_retire()
 *      (active_awaiters_ == 0 && !reg_in_progress_ && 0 remaining callbacks in done_cancel_src_);
 *   2. comm.close() returned Status::ok() (releases persistent ready_cq binding; Lifetime A/B boundary);
 *   3. begin_retire() was called BEFORE slc_cq_close(ready_cq) and returned Status::ok() (posts FIFO
 *      retire_fence_node_ registered as one-shot in ready_disp; on error, failure is latched in
 *      retire_post_rc_ with kRetireFailed so repeated calls never mask it);
 *   4. ready_disp and done_disp have been drained (each by its own single consumer) until
 *      is_retired() == true:
 *      (a) retire_state_ == kRetireStarted && active_awaiters_ == 0;
 *      (b) on_retire_fence_dispatch ran -> unregistered persistent ready_rec_, released
 *          ready_disp_guard_, and stored ready_fenced_ = true;
 *      (c) on_done_dispatch ran (if done_registered_) -> ran done_cancel_src_.request_cancel(),
 *          released done_disp_guard_, and stored done_dispatched_ = true.
 */
class CommitterReadyWaitState {
public:
    CommitterReadyWaitState() noexcept = default;
    CommitterReadyWaitState(const CommitterReadyWaitState&) = delete;
    CommitterReadyWaitState& operator=(const CommitterReadyWaitState&) = delete;
    CommitterReadyWaitState(CommitterReadyWaitState&&) = delete;
    CommitterReadyWaitState& operator=(CommitterReadyWaitState&&) = delete;

    ~CommitterReadyWaitState() noexcept {
        if ((ready_bound_ || done_registered_) && !is_retired()) {
            ::sluice::cxx::detail::fatal_dtor_error("CommitterReadyWaitState", Error::busy);
        }
        if (active_awaiters_.load(std::memory_order_acquire) != 0u) {
            ::sluice::cxx::detail::fatal_dtor_error("CommitterReadyWaitState", Error::busy);
        }
        // done_cancel_src_ destructor also enforces zero remaining CancelCallbackNode/active callbacks.
    }

    // R2-B1 / F4: The persistent READY record is routed by the exact tuple
    // `(ready_user_ctx, SLC_CQ_EVENT_COMMITTER_READY, ready_user_tag)`.
    // `bind_config` binds this CommitterReadyWaitState's routing key `(ready_user_ctx, ready_user_tag)`
    // exclusively to this instance. If a caller copies `cfg` to create another committer on the
    // same shared CQ, the caller MUST either bind the copy with its own CommitterReadyWaitState or
    // replace `ready_node` and `(ready_user_ctx, ready_user_tag)` so no two committers share the
    // same `(ready_user_ctx, ready_user_tag)` pair.
    [[nodiscard]] Status bind_config(CommitterConfig& cfg, CoroCqDispatcher& ready_disp,
                                     uint64_t ready_tag = 0u) noexcept {
        {
            detail::SpinLockGuard lk(lock_);
            if (ready_bound_ || bind_in_progress_ ||
                retire_state_.load(std::memory_order_relaxed) != kRetireIdle) {
                return Error::busy;
            }
            bind_in_progress_ = true;
        }
        // MC-D8 (MC7): Acquire dispatcher user guard BEFORE inspecting ready_disp.valid() / cq_ref().
        if (!ready_disp_guard_.try_acquire(&ready_disp)) {
            detail::SpinLockGuard lk(lock_);
            bind_in_progress_ = false;
            return Error::engine_closing;
        }
        if (!ready_disp.valid()) {
            ready_disp_guard_.release();
            detail::SpinLockGuard lk(lock_);
            bind_in_progress_ = false;
            return Error::invalid_arg;
        }
        saved_ready_cq_ = cfg.ready_cq;
        saved_ready_node_ = cfg.ready_node;
        saved_ready_user_ctx_ = cfg.ready_user_ctx;
        saved_ready_user_tag_ = cfg.ready_user_tag;

        ready_disp_ = &ready_disp;
        ready_rec_.owner = this;
        ready_rec_.dispatch_fn = &CommitterReadyWaitState::on_ready_dispatch;
        ready_rec_.expected_tag = ready_tag;
        // R3-B1 + R2-B1: Register persistent READY record BEFORE exposing cfg.ready_user_ctx!
        ready_disp.register_persistent_cq_record(&ready_rec_);
        cfg.ready_cq = ready_disp.cq_ref();
        cfg.ready_node = ready_node_.raw();
        cfg.ready_user_ctx = static_cast<CoroCqRecord*>(&ready_rec_);
        cfg.ready_user_tag = ready_tag;
        {
            detail::SpinLockGuard lk(lock_);
            ready_bound_ = true;
            bind_in_progress_ = false;
        }
        return Status::ok();
    }

    // D-M10 + M3 + F4: Call if create_ex() failed before publishing committer handle.
    // Restores the 4 READY fields of `cfg` ONLY when `cfg` matches this binding (ready_cq,
    // ready_node, ready_user_ctx, and ready_user_tag); returns Error::invalid_arg on mismatch
    // WITHOUT mutating `cfg`, unregistering ready_rec_, or releasing ready_disp_guard_.
    [[nodiscard]] Status abort_bind_before_create(CommitterConfig& cfg) noexcept {
        CoroCqDispatcher* disp = nullptr;
        {
            detail::SpinLockGuard lk(lock_);
            if (bind_in_progress_ || done_registered_ || done_reg_in_progress_ ||
                retire_state_.load(std::memory_order_relaxed) != kRetireIdle) {
                return Error::busy;
            }
            if (!ready_bound_) {
                return Error::invalid_arg;
            }
            if (cfg.ready_user_ctx != static_cast<CoroCqRecord*>(&ready_rec_) ||
                cfg.ready_node != ready_node_.raw() ||
                cfg.ready_cq != ready_disp_->cq_ref() ||
                cfg.ready_user_tag != ready_rec_.expected_tag) {
                return Error::invalid_arg;
            }
            cfg.ready_cq = saved_ready_cq_;
            cfg.ready_node = saved_ready_node_;
            cfg.ready_user_ctx = saved_ready_user_ctx_;
            cfg.ready_user_tag = saved_ready_user_tag_;
            saved_ready_cq_ = CqRef{};
            saved_ready_node_ = nullptr;
            saved_ready_user_ctx_ = nullptr;
            saved_ready_user_tag_ = 0u;
            disp = ready_disp_;
            ready_bound_ = false;
            ready_disp_ = nullptr;
            bind_in_progress_ = true;
        }
        disp->unregister_cq_record(&ready_rec_); // R3-B1 rollback
        ready_disp_guard_.release();
        {
            detail::SpinLockGuard lk(lock_);
            bind_in_progress_ = false;
        }
        return Status::ok();
    }

    [[nodiscard]] Status register_done(slc_committer_t comm, CoroCqDispatcher& done_disp,
                                       uint64_t done_tag = 0u) noexcept {
        if (comm == nullptr) {
            return Error::invalid_arg;
        }
        {
            detail::SpinLockGuard lk(lock_);
            if (done_registered_ || done_reg_in_progress_ ||
                retire_state_.load(std::memory_order_relaxed) != kRetireIdle) {
                return Error::busy;
            }
            done_reg_in_progress_ = true;
        }
        // MC-D8 (MC7): Acquire dispatcher user guard BEFORE inspecting done_disp.valid() / cq_ref().
        if (!done_disp_guard_.try_acquire(&done_disp)) {
            detail::SpinLockGuard lk(lock_);
            done_reg_in_progress_ = false;
            return Error::engine_closing;
        }
        if (!done_disp.valid()) {
            done_disp_guard_.release();
            detail::SpinLockGuard lk(lock_);
            done_reg_in_progress_ = false;
            return Error::invalid_arg;
        }
        done_disp_ = &done_disp;
        done_rec_.owner = this;
        done_rec_.dispatch_fn = &CommitterReadyWaitState::on_done_dispatch;
        // R3-B1: Register one-shot DONE record BEFORE slc_committer_notify_on_done so a concurrent
        // consumer draining an immediate DONE event always matches &done_rec_ in active_buckets_!
        done_disp.register_cq_record(&done_rec_);

        // A4: Extra registration ref keeps done_disp alive until slc_committer_notify_on_done returns.
        detail::CoroCqUsageGuard reg_guard;
        reg_guard.acquire_additional_unchecked(&done_disp);
        const slc_err_t rc = slc_committer_notify_on_done(
            comm, done_disp.cq_ref().native_handle(), done_node_.raw(), &done_rec_, done_tag);
        if (rc != SLC_OK) {
            if (rc != SLC_ERR_FORK_POISONED) {
                done_disp.unregister_cq_record(&done_rec_); // R3-B1 rollback on non-fork error
            }
            done_disp_ = nullptr;
            reg_guard.release();
            done_disp_guard_.release();
            detail::SpinLockGuard lk(lock_);
            done_reg_in_progress_ = false;
            return from_raw_error(rc);
        }
        {
            detail::SpinLockGuard lk(lock_);
            done_registered_ = true;
            done_reg_in_progress_ = false;
        }
        return Status::ok();
    }

    // Step 3 initiator: call ONLY AFTER all committer calls, pump coroutines, and host awaiters
    // borrowing done_token() have exited AND comm.close()==ok, and BEFORE slc_cq_close(ready_cq).
    // Rejects Error::busy if any awaiter is still active/unregistering (R3-M9).
    // Latches any slc_cq_post failure so repeated begin_retire() calls re-report it (R3-m1).
    [[nodiscard]] Status begin_retire() noexcept {
        bool post_fence = false;
        {
            detail::SpinLockGuard lk(lock_);
            if (waiter_ != nullptr || reg_in_progress_ ||
                bind_in_progress_ || done_reg_in_progress_ ||
                active_awaiters_.load(std::memory_order_acquire) != 0u) {
                return Error::busy;
            }
            const uint8_t st = retire_state_.load(std::memory_order_relaxed);
            if (st == kRetireStarted) {
                return Status::ok();
            }
            if (st == kRetireFailed) {
                return from_raw_error(retire_post_rc_);
            }
            if (st == kRetirePosting) {
                return Error::busy;
            }
            post_fence = ready_bound_;
            retire_state_.store(kRetirePosting, std::memory_order_release);
        }
        if (!post_fence) {
            // M5: Publish kRetireStarted AFTER releasing lock_ so it is the strict last access to `this`.
            retire_state_.store(kRetireStarted, std::memory_order_release);
            return Status::ok();
        }
        retire_fence_rec_.owner = this;
        retire_fence_rec_.dispatch_fn = &CommitterReadyWaitState::on_retire_fence_dispatch;
        // R3-B1: Register one-shot fence record BEFORE slc_cq_post!
        ready_disp_->register_cq_record(&retire_fence_rec_);
        // B2: Hold a local dispatcher usage guard across slc_cq_post() (and any rollback) so a
        // concurrent consumer handling the fence and releasing ready_disp_guard_ cannot allow
        // ready_disp_->shutdown() to quiesce and destroy the CQ before slc_cq_post() returns.
        detail::CoroCqUsageGuard post_guard;
        post_guard.acquire_additional_unchecked(ready_disp_);
        const slc_err_t rc = slc_cq_post(
            ready_disp_->cq_ref().native_handle(), retire_fence_node_.raw(),
            &retire_fence_rec_, 0u, SLC_OK);
        if (rc != SLC_OK) {
            if (rc != SLC_ERR_FORK_POISONED) {
                ready_disp_->unregister_cq_record(&retire_fence_rec_);
            }
            post_guard.release();
            detail::SpinLockGuard lk(lock_);
            retire_post_rc_ = rc;
            retire_state_.store(kRetireFailed, std::memory_order_release);
            return from_raw_error(rc);
        }
        post_guard.release();
        // Hard rule: retire_state_.store(kRetireStarted, release) MUST be the last access to `this`
        // so a concurrent consumer finishing on_retire_fence_dispatch cannot observe is_retired()==true
        // and destroy `this` before begin_retire() finishes!
        retire_state_.store(kRetireStarted, std::memory_order_release);
        return Status::ok();
    }

    [[nodiscard]] bool is_retired() const noexcept {
        if (retire_state_.load(std::memory_order_acquire) != kRetireStarted) {
            return false;
        }
        if (active_awaiters_.load(std::memory_order_acquire) != 0u) {
            return false;
        }
        if (ready_bound_ && !ready_fenced_.load(std::memory_order_acquire)) {
            return false;
        }
        if (done_registered_ && !done_dispatched_.load(std::memory_order_acquire)) {
            return false;
        }
        return true;
    }

    [[nodiscard]] bool is_done() const noexcept {
        detail::SpinLockGuard lk(lock_);
        return done_received_;
    }

    [[nodiscard]] Status done_status() const noexcept {
        detail::SpinLockGuard lk(lock_);
        return status_from_raw(done_ec_);
    }

    [[nodiscard]] CancelToken done_token() noexcept { return done_cancel_src_.token(); }

private:
    friend class CommitterReadyAwaiter;

    static constexpr uint8_t kRetireIdle    = 0u;
    static constexpr uint8_t kRetirePosting = 1u;
    static constexpr uint8_t kRetireStarted = 2u;
    static constexpr uint8_t kRetireFailed  = 3u;

    static void on_ready_dispatch(CoroCqRecord* rec, const slc_cq_event_t* ev) noexcept;
    static void on_done_dispatch(CoroCqRecord* rec, const slc_cq_event_t* ev) noexcept;
    static void on_retire_fence_dispatch(CoroCqRecord* rec, const slc_cq_event_t* /*ev*/) noexcept {
        auto* self = static_cast<detail::OwnedCqRecord<CommitterReadyWaitState>*>(rec)->owner;
        // R3-B1: retire_fence_rec_ was one-shot (already unlinked by take_active_cq_record);
        // unregister persistent ready_rec_ safely while ready_disp_guard_ is held!
        self->ready_disp_->unregister_cq_record(&self->ready_rec_);
        self->ready_disp_guard_.release();
        // Hard rule: ready_fenced_.store(true, release) MUST be the last access to `self`!
        self->ready_fenced_.store(true, std::memory_order_release);
    }

    mutable std::atomic_flag                           lock_ = ATOMIC_FLAG_INIT;
    CqNode                                             ready_node_{};
    CqNode                                             done_node_{};
    CqNode                                             retire_fence_node_{};
    detail::OwnedPersistentCqRecord<CommitterReadyWaitState> ready_rec_{};
    detail::OwnedCqRecord<CommitterReadyWaitState>     done_rec_{};
    detail::OwnedCqRecord<CommitterReadyWaitState>     retire_fence_rec_{};
    CoroCqDispatcher*                                  ready_disp_ = nullptr;
    CoroCqDispatcher*                                  done_disp_ = nullptr;
    detail::CoroCqUsageGuard                           ready_disp_guard_{};
    detail::CoroCqUsageGuard                           done_disp_guard_{};
    CancelSource                                       done_cancel_src_{};
    CqRef                                              saved_ready_cq_{};
    slc_cq_node_t*                                     saved_ready_node_ = nullptr;
    void*                                              saved_ready_user_ctx_ = nullptr;
    uint64_t                                           saved_ready_user_tag_ = 0u;
    CommitterReadyAwaiter*                             waiter_ = nullptr;
    bool                                               reg_in_progress_ = false;
    bool                                               bind_in_progress_ = false;
    bool                                               done_reg_in_progress_ = false;
    bool                                               ready_bound_ = false;
    bool                                               done_registered_ = false;
    bool                                               ready_pending_ = false;
    bool                                               done_received_ = false;
    slc_err_t                                          done_ec_ = SLC_OK;
    slc_err_t                                          retire_post_rc_ = SLC_OK;
    std::atomic<uint32_t>                              active_awaiters_{0u};
    std::atomic<uint8_t>                               retire_state_{kRetireIdle};
    std::atomic<bool>                                  ready_fenced_{false};
    std::atomic<bool>                                  done_dispatched_{false};
};

class [[nodiscard]] CommitterReadyAwaiter {
public:
    CommitterReadyAwaiter(CoroCqDispatcher* resume_disp,
                          CommitterReadyWaitState* state,
                          CancelToken cancel) noexcept
        : resume_disp_(resume_disp), state_(state), cancel_(cancel) {}

    CommitterReadyAwaiter(const CommitterReadyAwaiter&) = delete;
    CommitterReadyAwaiter& operator=(const CommitterReadyAwaiter&) = delete;
    CommitterReadyAwaiter(CommitterReadyAwaiter&&) = delete;
    CommitterReadyAwaiter& operator=(CommitterReadyAwaiter&&) = delete;

    ~CommitterReadyAwaiter() noexcept {
        if (in_flight_.load(std::memory_order_acquire) != 0u || awaiter_pinned_) {
            ::sluice::cxx::detail::fatal_dtor_error("CommitterReadyAwaiter", Error::busy);
        }
    }

    [[nodiscard]] bool await_ready() noexcept {
        if (resume_disp_ == nullptr || state_ == nullptr) {
            result_ = Unexpected<Error>(Error::invalid_arg);
            return true;
        }
        // MC-D8 (MC7): Acquire dispatcher user guard BEFORE reading resume_disp_->valid() / CQ!
        if (!cq_usage_.try_acquire(resume_disp_)) {
            result_ = Unexpected<Error>(Error::engine_closing);
            return true;
        }
        if (!resume_disp_->valid()) {
            cq_usage_.release();
            result_ = Unexpected<Error>(Error::invalid_arg);
            return true;
        }
        return false;
    }

    [[nodiscard]] bool await_suspend(std::coroutine_handle<> caller) noexcept {
        coro_ = caller;
        resume_rec_.owner = this;
        resume_rec_.dispatch_fn = &CommitterReadyAwaiter::resume_dispatch_trampoline;

        // R3-M9 Step 0: Pin `state_` under state_->lock_ BEFORE touching cancel_reg_!
        // Rejects retiring/busy states immediately and prevents begin_retire()/destruction until
        // this awaiter finishes cancel_reg_.unregister() and calls release_state_pin()!
        {
            detail::SpinLockGuard lk(state_->lock_);
            if (state_->done_received_) {
                result_ = CommitterWakeResult{true, status_from_raw(state_->done_ec_)};
                cq_usage_.release();
                return false;
            }
            if (state_->retire_state_.load(std::memory_order_relaxed) !=
                    CommitterReadyWaitState::kRetireIdle ||
                state_->waiter_ != nullptr || state_->reg_in_progress_) {
                result_ = Unexpected<Error>(Error::busy);
                cq_usage_.release();
                return false;
            }
            state_->reg_in_progress_ = true;
            state_->active_awaiters_.fetch_add(1u, std::memory_order_acq_rel);
        }
        awaiter_pinned_ = true;
        in_flight_.store(1u, std::memory_order_release);

        // Step 1: Register cancel callback while `state_` is pinned (0 UAF against begin_retire!).
        if (cancel_.valid()) {
            if (!cancel_reg_.try_register(cancel_, &CommitterReadyAwaiter::on_cancel_trampoline, this)) {
                {
                    detail::SpinLockGuard lk(state_->lock_);
                    state_->reg_in_progress_ = false;
                    if (state_->done_received_) {
                        result_ = CommitterWakeResult{true, status_from_raw(state_->done_ec_)};
                    } else {
                        result_ = Unexpected<Error>(cancel_.reason());
                    }
                }
                in_flight_.store(0u, std::memory_order_release);
                release_state_pin(); // LAST access to state_!
                cq_usage_.release();
                return false;
            }
        }

        // Step 2: Re-acquire state_->lock_, clear reg_in_progress_, and check DONE / early_cancelled_ / READY!
        bool suspend = false;
        {
            detail::SpinLockGuard lk(state_->lock_);
            state_->reg_in_progress_ = false;
            if (state_->done_received_) {
                result_ = CommitterWakeResult{true, status_from_raw(state_->done_ec_)};
            } else if (early_cancelled_) {
                result_ = Unexpected<Error>(early_cancel_err_);
            } else if (state_->ready_pending_) {
                state_->ready_pending_ = false;
                result_ = CommitterWakeResult{false, Status::ok()};
            } else if (state_->retire_state_.load(std::memory_order_relaxed) !=
                           CommitterReadyWaitState::kRetireIdle ||
                       state_->waiter_ != nullptr) {
                result_ = Unexpected<Error>(Error::busy);
            } else {
                armed_in_state_ = true;
                state_->waiter_ = this;
                suspend = true;
            }
        }
        if (suspend) {
            return true; // Suspended; NEVER access `this` after unlocking state_->lock_!
        }
        // Synchronous return path: wait for any concurrent on_cancel_trampoline FIRST!
        cancel_reg_.unregister();
        in_flight_.store(0u, std::memory_order_release);
        release_state_pin(); // LAST access to state_!
        cq_usage_.release();
        return false;
    }

    [[nodiscard]] Expected<CommitterWakeResult, Error> await_resume() noexcept {
        // R3-M9: Synchronizes with any in-flight on_cancel_trampoline BEFORE releasing state_ pin,
        // clearing in_flight_, and returning to pop the coroutine frame!
        cancel_reg_.unregister();
        in_flight_.store(0u, std::memory_order_release);
        release_state_pin(); // No-op if already released on sync return path
        return std::move(result_);
    }

private:
    friend class CommitterReadyWaitState;

    void release_state_pin() noexcept {
        if (awaiter_pinned_) {
            awaiter_pinned_ = false;
            state_->active_awaiters_.fetch_sub(1u, std::memory_order_acq_rel);
        }
    }

    static void on_cancel_trampoline(void* ctx) noexcept {
        auto* self = static_cast<CommitterReadyAwaiter*>(ctx);
        bool won = false;
        {
            // Safe because active_awaiters_ >= 1 until cancel_reg_.unregister() completes!
            detail::SpinLockGuard lk(self->state_->lock_);
            if (!self->armed_in_state_) {
                self->early_cancelled_ = true;
                self->early_cancel_err_ = self->cancel_.reason();
                return; // await_suspend Step 2 will observe early_cancelled_ and return false
            }
            if (self->state_->waiter_ == self) {
                self->state_->waiter_ = nullptr;
                self->result_ = Unexpected<Error>(self->cancel_.reason());
                won = true;
            }
        }
        if (won) {
            self->resume_disp_->enqueue_deferred(&self->resume_rec_);
        }
    }

    static void resume_dispatch_trampoline(CoroCqRecord* rec, const slc_cq_event_t* /*ev*/) noexcept {
        auto* self = static_cast<detail::OwnedCqRecord<CommitterReadyAwaiter>*>(rec)->owner;
        const std::coroutine_handle<> h = self->coro_;
        // Mirrors Wave A: release cq_usage_ before h.resume(); in_flight_ &
        // state_ pin remain active until await_resume() completes cancel_reg_.unregister()!
        self->cq_usage_.release();
        h.resume();
    }

    CoroCqDispatcher*                              resume_disp_ = nullptr;
    CommitterReadyWaitState*                       state_ = nullptr;
    CancelToken                                    cancel_{};
    CancelCallbackNode                             cancel_reg_{};
    detail::OwnedCqRecord<CommitterReadyAwaiter>   resume_rec_{};
    detail::CoroCqUsageGuard                       cq_usage_{};
    std::coroutine_handle<>                        coro_{};
    Expected<CommitterWakeResult, Error>           result_{CommitterWakeResult{}};
    bool                                           armed_in_state_ = false;
    bool                                           early_cancelled_ = false;
    bool                                           awaiter_pinned_ = false;
    Error                                          early_cancel_err_ = Error::cancelled;
    std::atomic<uint8_t>                           in_flight_{0u};
};

[[nodiscard]] inline CommitterReadyAwaiter wait_committer_ready(
    CoroCqDispatcher& resume_disp,
    CommitterReadyWaitState& state,
    CancelToken cancel = {}) noexcept {
    return CommitterReadyAwaiter(&resume_disp, &state, cancel);
}

// R3-M10 + m4: Zero-allocation cooperative yield onto CoroCqDispatcher's deferred queue (does NOT
// wait on a new READY edge). Each drain_once() takes a single deferred_head_ snapshot in Step 2
// after Step 1 C-level CQ events (COMMITTER_DONE / cancel / host I/O); an enqueue before that
// exchange may resume in the same drain_once() turn, and never spins endlessly within one snapshot.
class [[nodiscard]] YieldOnCqAwaiter {
public:
    explicit YieldOnCqAwaiter(CoroCqDispatcher* disp) noexcept : disp_(disp) {}
    YieldOnCqAwaiter(const YieldOnCqAwaiter&) = delete;
    YieldOnCqAwaiter& operator=(const YieldOnCqAwaiter&) = delete;
    YieldOnCqAwaiter(YieldOnCqAwaiter&&) = delete;
    YieldOnCqAwaiter& operator=(YieldOnCqAwaiter&&) = delete;

    ~YieldOnCqAwaiter() noexcept {
        if (in_flight_.load(std::memory_order_acquire) != 0u) {
            ::sluice::cxx::detail::fatal_dtor_error("YieldOnCqAwaiter", Error::busy);
        }
    }

    [[nodiscard]] bool await_ready() noexcept {
        if (disp_ == nullptr) {
            result_ = Error::invalid_arg;
            return true;
        }
        // MC-D8 (MC7): Acquire dispatcher user guard BEFORE reading disp_->valid() / CQ!
        if (!cq_usage_.try_acquire(disp_)) {
            result_ = Error::engine_closing;
            return true;
        }
        if (!disp_->valid()) {
            cq_usage_.release();
            result_ = Error::invalid_arg;
            return true;
        }
        return false;
    }

    [[nodiscard]] bool await_suspend(std::coroutine_handle<> caller) noexcept {
        coro_ = caller;
        rec_.owner = this;
        rec_.dispatch_fn = &YieldOnCqAwaiter::resume_dispatch;
        in_flight_.store(1u, std::memory_order_release);
        disp_->enqueue_deferred(&rec_);
        return true; // Never touch `this` after enqueue_deferred!
    }

    [[nodiscard]] Status await_resume() noexcept {
        in_flight_.store(0u, std::memory_order_release);
        return result_;
    }

private:
    static void resume_dispatch(CoroCqRecord* rec, const slc_cq_event_t* /*ev*/) noexcept {
        auto* self = static_cast<detail::OwnedCqRecord<YieldOnCqAwaiter>*>(rec)->owner;
        const std::coroutine_handle<> h = self->coro_;
        self->cq_usage_.release();
        h.resume();
    }

    CoroCqDispatcher*                        disp_ = nullptr;
    detail::OwnedCqRecord<YieldOnCqAwaiter>  rec_{};
    detail::CoroCqUsageGuard                 cq_usage_{};
    std::coroutine_handle<>                  coro_{};
    Status                                   result_ = Status::ok();
    std::atomic<uint8_t>                     in_flight_{0u};
};

[[nodiscard]] inline YieldOnCqAwaiter yield_on(CoroCqDispatcher& disp) noexcept {
    return YieldOnCqAwaiter(&disp);
}

inline void CommitterReadyWaitState::on_ready_dispatch(
    CoroCqRecord* rec, const slc_cq_event_t* ev) noexcept {
    auto* prec = static_cast<detail::OwnedPersistentCqRecord<CommitterReadyWaitState>*>(rec);
    auto* self = prec->owner;
    assert(ev != nullptr && ev->kind == SLC_CQ_EVENT_COMMITTER_READY &&
           ev->user_tag == prec->expected_tag);
    (void)ev;
    CommitterReadyAwaiter* w = nullptr;
    {
        detail::SpinLockGuard lk(self->lock_);
        if (self->done_received_) {
            return; // Authoritative DONE already won
        }
        if (self->waiter_ != nullptr) {
            w = self->waiter_;
            self->waiter_ = nullptr;
            w->result_ = CommitterWakeResult{false, Status::ok()};
        } else {
            self->ready_pending_ = true;
        }
    }
    if (w != nullptr) {
        w->resume_disp_->enqueue_deferred(&w->resume_rec_);
    }
}

inline void CommitterReadyWaitState::on_done_dispatch(
    CoroCqRecord* rec, const slc_cq_event_t* ev) noexcept {
    auto* self = static_cast<detail::OwnedCqRecord<CommitterReadyWaitState>*>(rec)->owner;
    assert(ev != nullptr && ev->kind == SLC_CQ_EVENT_COMMITTER_DONE);
    const slc_err_t ec = ev->op_ec;
    CommitterReadyAwaiter* w = nullptr;
    {
        detail::SpinLockGuard lk(self->lock_);
        self->done_received_ = true;
        self->done_ec_ = ec;
        if (self->waiter_ != nullptr) {
            w = self->waiter_;
            self->waiter_ = nullptr;
            w->result_ = CommitterWakeResult{true, status_from_raw(ec)};
        }
    }
    if (w != nullptr) {
        w->resume_disp_->enqueue_deferred(&w->resume_rec_);
    }
    const Error cancel_reason = (ec < 0) ? from_raw_error(ec) : Error::cancelled;
    (void)self->done_cancel_src_.request_cancel(cancel_reason);
    self->done_disp_guard_.release();
    // Hard rule: done_dispatched_.store(true, release) MUST be the last access to `self`!
    self->done_dispatched_.store(true, std::memory_order_release);
}

// ============================================================================
// 10. Lightweight Pinned CoroManualPullBridge<T, Deleter>
// ============================================================================

/**
 * Zero-allocation pinned bridge combining OrderedCommitter + CommitterReadyWaitState +
 * Wave 1 ArtifactHandoff<T, Deleter> for single-consumer coroutine MANUAL_PULL streaming.
 *
 * Destruction & retirement contract:
 *   All pump coroutines, wait_ready() awaiters, and host awaiters borrowing done_token()
 *   MUST exit/unregister before calling close_and_begin_retire(), and both ready_disp and
 *   done_disp must be drained until is_retired() == true before destroying this bridge.
 */
template <typename T, typename Deleter = std::default_delete<T>>
class CoroManualPullBridge {
    static_assert(::sluice::cxx::detail::is_valid_typed_object_v<T>,
                  "CoroManualPullBridge requires an unqualified non-void, non-reference, non-array object type T");
    static_assert(!std::is_reference_v<Deleter> &&
                      std::is_empty_v<Deleter> &&
                      std::is_nothrow_default_constructible_v<Deleter> &&
                      std::is_nothrow_destructible_v<Deleter>,
                  "CoroManualPullBridge requires an empty, nothrow default-constructible/destructible Deleter");
    static_assert(std::is_same_v<typename std::unique_ptr<T, Deleter>::pointer, T*>,
                  "CoroManualPullBridge requires std::unique_ptr<T, Deleter>::pointer == T*");
    static_assert(::sluice::cxx::detail::is_valid_committer_deleter_v<T, Deleter>,
                  "CoroManualPullBridge requires nothrow T destruction (default_delete) or nothrow Deleter&(T*)");

public:
    using element_type = T;
    using deleter_type = Deleter;
    using pointer_type = std::unique_ptr<T, Deleter>;
    using handoff_type = ArtifactHandoff<T, Deleter>;

    CoroManualPullBridge() noexcept = default;
    CoroManualPullBridge(const CoroManualPullBridge&) = delete;
    CoroManualPullBridge& operator=(const CoroManualPullBridge&) = delete;
    CoroManualPullBridge(CoroManualPullBridge&&) = delete;
    CoroManualPullBridge& operator=(CoroManualPullBridge&&) = delete;
    ~CoroManualPullBridge() noexcept = default;

    // 1. Non-null function-pointer NTTP start (2-arg or 3-arg with void* nullptr)
    template <auto SinkFn,
              std::enable_if_t<
                  ::sluice::cxx::detail::is_nonnull_fn_nttp_v<SinkFn> &&
                  (::sluice::cxx::detail::is_nothrow_manual_pull_sink_v<decltype(SinkFn), T, Deleter> ||
                   ::sluice::cxx::detail::is_nothrow_manual_pull_sink_ctx_v<decltype(SinkFn), T, Deleter, void>),
                  int> = 0>
    [[nodiscard]] Status start(Engine& eng,
                               CoroCqDispatcher& ready_disp,
                               CoroCqDispatcher& done_disp,
                               const ManualPullConfig& cfg,
                               uint64_t ready_tag = 0u,
                               uint64_t done_tag = 0u) noexcept {
        return start_impl(
            eng,
            ready_disp,
            done_disp,
            cfg,
            &CoroManualPullBridge::template nttp_sink_trampoline<SinkFn>,
            nullptr,
            ready_tag,
            done_tag);
    }

    // 2. Non-null function-pointer NTTP start with typed Ctx*
    template <auto SinkFn,
              typename Ctx,
              std::enable_if_t<
                  (std::is_object_v<Ctx> || std::is_void_v<Ctx>) &&
                  !std::is_volatile_v<Ctx> &&
                  ::sluice::cxx::detail::is_nonnull_fn_nttp_v<SinkFn> &&
                  ::sluice::cxx::detail::is_nothrow_manual_pull_sink_ctx_v<decltype(SinkFn), T, Deleter, Ctx>,
                  int> = 0>
    [[nodiscard]] Status start(Engine& eng,
                               CoroCqDispatcher& ready_disp,
                               CoroCqDispatcher& done_disp,
                               const ManualPullConfig& cfg,
                               Ctx* sink_ctx,
                               uint64_t ready_tag = 0u,
                               uint64_t done_tag = 0u) noexcept {
        return start_impl(
            eng,
            ready_disp,
            done_disp,
            cfg,
            &CoroManualPullBridge::template nttp_ctx_sink_trampoline<SinkFn, Ctx>,
            const_cast<void*>(static_cast<const void*>(sink_ctx)),
            ready_tag,
            done_tag);
    }

    // 3. Caller-owned class-type lvalue callable start (forbids rvalues, volatile, & local fn-ptr vars)
    template <typename SinkFn,
              std::enable_if_t<
                  !std::is_volatile_v<SinkFn> &&
                  std::is_class_v<std::remove_cv_t<SinkFn>> &&
                  ::sluice::cxx::detail::is_nothrow_manual_pull_sink_v<SinkFn, T, Deleter>,
                  int> = 0>
    [[nodiscard]] Status start(Engine& eng,
                               CoroCqDispatcher& ready_disp,
                               CoroCqDispatcher& done_disp,
                               const ManualPullConfig& cfg,
                               SinkFn& sink,
                               uint64_t ready_tag = 0u,
                               uint64_t done_tag = 0u) noexcept {
        return start_impl(
            eng,
            ready_disp,
            done_disp,
            cfg,
            &CoroManualPullBridge::template lvalue_sink_trampoline<SinkFn>,
            const_cast<void*>(static_cast<const void*>(std::addressof(sink))),
            ready_tag,
            done_tag);
    }

    template <typename SinkFn,
              std::enable_if_t<!std::is_lvalue_reference_v<SinkFn>, int> = 0>
    Status start(Engine&,
                 CoroCqDispatcher&,
                 CoroCqDispatcher&,
                 const ManualPullConfig&,
                 SinkFn&&,
                 uint64_t = 0u,
                 uint64_t = 0u) = delete;

    [[nodiscard]] Status try_submit(uint64_t ordinal, pointer_type& artifact) noexcept {
        T* const ptr = artifact.get();
        if (ptr == nullptr) {
            return Error::invalid_arg;
        }
        (void)artifact.release();
        const Status st = comm_.try_submit(ordinal, static_cast<void*>(ptr));
        if (!st && st.error() != Error::fork_poisoned) {
            artifact.reset(ptr);
        }
        return st;
    }

    [[nodiscard]] Status try_submit(uint64_t ordinal, pointer_type&& artifact) noexcept {
        return try_submit(ordinal, artifact);
    }

    template <typename U, typename D2,
              std::enable_if_t<!std::is_same_v<std::unique_ptr<U, D2>, pointer_type>, int> = 0>
    Status try_submit(uint64_t, std::unique_ptr<U, D2>&&) = delete;

    template <typename U, typename D2,
              std::enable_if_t<!std::is_same_v<std::unique_ptr<U, D2>, pointer_type>, int> = 0>
    Status try_submit(uint64_t, std::unique_ptr<U, D2>&) = delete;

    template <typename U, typename D2,
              std::enable_if_t<!std::is_same_v<std::unique_ptr<U, D2>, pointer_type>, int> = 0>
    Status try_submit(uint64_t, const std::unique_ptr<U, D2>&) = delete;

    Status try_submit(uint64_t, std::nullptr_t) = delete;

    [[nodiscard]] Status try_submit_raw(uint64_t ordinal, T* artifact) noexcept {
        if (artifact == nullptr) {
            return Error::invalid_arg;
        }
        return comm_.try_submit(ordinal, static_cast<void*>(artifact));
    }

    [[nodiscard]] Status finish(uint64_t final_total_items) noexcept {
        return comm_.finish(final_total_items);
    }

    [[nodiscard]] CommitterDrainResult drain_ready(uint32_t max_items) noexcept {
        return comm_.drain_ready(max_items);
    }

    [[nodiscard]] CommitterReadyAwaiter wait_ready(
        CoroCqDispatcher& resume_disp, CancelToken cancel = {}) noexcept {
        return wait_committer_ready(resume_disp, wait_state_, cancel);
    }

    [[nodiscard]] CancelToken done_token() noexcept {
        return wait_state_.done_token();
    }

    [[nodiscard]] Status close_and_begin_retire() noexcept {
        if (comm_.valid()) {
            const Status cst = comm_.close();
            if (!cst) {
                if (cst.error() == Error::fork_poisoned) {
                    (void)comm_.release();
                }
                return cst;
            }
        }
        return wait_state_.begin_retire();
    }

    [[nodiscard]] bool is_retired() const noexcept {
        return !comm_.valid() && wait_state_.is_retired();
    }

    [[nodiscard]] bool is_done() const noexcept { return wait_state_.is_done(); }
    [[nodiscard]] Status done_status() const noexcept { return wait_state_.done_status(); }
    [[nodiscard]] Expected<CommitterStats, Error> stats() const noexcept { return comm_.stats(); }
    [[nodiscard]] OrderedCommitter& committer() noexcept { return comm_; }
    [[nodiscard]] const OrderedCommitter& committer() const noexcept { return comm_; }
    [[nodiscard]] CommitterReadyWaitState& wait_state() noexcept { return wait_state_; }
    [[nodiscard]] const CommitterReadyWaitState& wait_state() const noexcept { return wait_state_; }
    [[nodiscard]] slc_committer_t native_handle() const noexcept { return comm_.native_handle(); }

private:
    [[nodiscard]] Status start_impl(Engine& eng,
                                    CoroCqDispatcher& ready_disp,
                                    CoroCqDispatcher& done_disp,
                                    const ManualPullConfig& cfg,
                                    OrderedCommitter::nothrow_sink64_fn_t trampoline,
                                    void* trampoline_ctx,
                                    uint64_t ready_tag,
                                    uint64_t done_tag) noexcept {
        if (comm_.valid()) {
            return Error::busy;
        }
        // MC-D8 preflight: validate done_disp before binding ready_disp so invalid done_disp
        // leaves zero half-initialized state.
        detail::CoroCqUsageGuard done_preflight;
        if (!done_preflight.try_acquire(&done_disp)) {
            return Error::engine_closing;
        }
        if (!done_disp.valid()) {
            return Error::invalid_arg;
        }
        done_preflight.release();

        CommitterConfig ccfg{};
        ccfg.total_items = cfg.total_items;
        ccfg.max_reorder_window = cfg.max_reorder_window;
        ccfg.drain_mode = CommitterDrainMode::manual_pull;
        ccfg.flags = cfg.flags;

        const Status bst = wait_state_.bind_config(ccfg, ready_disp, ready_tag);
        if (!bst) {
            return bst;
        }
        auto r = OrderedCommitter::create_ex(
            eng, ccfg, trampoline, &CoroManualPullBridge::destroy_trampoline, trampoline_ctx);
        if (!r) {
            (void)wait_state_.abort_bind_before_create(ccfg);
            return r.error();
        }
        const Status dst = wait_state_.register_done(r->native_handle(), done_disp, done_tag);
        if (!dst) {
            if (dst.error() == Error::fork_poisoned) {
                (void)r->release();
                return dst;
            }
            comm_ = std::move(*r);
            return dst;
        }
        comm_ = std::move(*r);
        return Status::ok();
    }

    template <typename HandoffFn>
    static slc_err_t invoke_handoff(uint64_t ordinal, void* artifact, HandoffFn&& fn) noexcept {
        if (artifact == nullptr) {
            return SLC_ERR_INVALID_ARG;
        }
        handoff_type handoff(static_cast<T*>(artifact));
        const Status st = fn(uint64_t{ordinal}, handoff);
        if (handoff.was_taken()) {
            if (st.has_value()) {
                return SLC_COMMIT_OWNERSHIP_TAKEN;
            }
            ::sluice::cxx::detail::fatal_dtor_error(
                "CoroManualPullBridge::sink_taken_with_error", st.error());
        }
        return st.raw_code();
    }

    template <auto SinkFn>
    static slc_err_t nttp_sink_trampoline(
        uint64_t ordinal, void* artifact, void* sink_ctx) noexcept {
        (void)sink_ctx;
        using Fn = decltype(SinkFn);
        if constexpr (::sluice::cxx::detail::is_nothrow_manual_pull_sink_v<Fn, T, Deleter>) {
            return invoke_handoff(
                ordinal,
                artifact,
                [](uint64_t ord, handoff_type& h) noexcept -> Status {
                    return SinkFn(ord, h);
                });
        } else {
            return invoke_handoff(
                ordinal,
                artifact,
                [](uint64_t ord, handoff_type& h) noexcept -> Status {
                    return SinkFn(ord, h, static_cast<void*>(nullptr));
                });
        }
    }

    template <auto SinkFn, typename Ctx>
    static slc_err_t nttp_ctx_sink_trampoline(
        uint64_t ordinal, void* artifact, void* sink_ctx) noexcept {
        return invoke_handoff(
            ordinal,
            artifact,
            [sink_ctx](uint64_t ord, handoff_type& h) noexcept -> Status {
                return SinkFn(ord, h, static_cast<Ctx*>(sink_ctx));
            });
    }

    template <typename SinkFn>
    static slc_err_t lvalue_sink_trampoline(
        uint64_t ordinal, void* artifact, void* sink_ctx) noexcept {
        auto* fn = static_cast<SinkFn*>(sink_ctx);
        return invoke_handoff(
            ordinal,
            artifact,
            [fn](uint64_t ord, handoff_type& h) noexcept -> Status {
                return (*fn)(ord, h);
            });
    }

    static void destroy_trampoline(void* art) noexcept {
        if (art == nullptr) {
            return;
        }
        if constexpr (std::is_same_v<Deleter, std::default_delete<T>>) {
            delete static_cast<T*>(art);
        } else {
            Deleter d{};
            d(static_cast<T*>(art));
        }
    }

    // Declaration order ensures comm_ is destroyed before wait_state_.
    CommitterReadyWaitState wait_state_{};
    OrderedCommitter        comm_{};
};


} // namespace coro
} // namespace cxx
} // namespace sluice

#endif // SLUICE_CXX_CORO_MANUAL_PULL_HPP
