#ifndef SLUICE_NET_NET_LOOP_HPP
#define SLUICE_NET_NET_LOOP_HPP

#include <sluice/cxx/coro.hpp>
#include <sluice/net/config.hpp>
#include <sluice/net/drain.hpp>
#include <sluice/net/reactor.hpp>

#include <atomic>
#include <cstddef>
#include <cstdint>

namespace sluice {
namespace net {

/**
 * Single-owner caller-driven networking event loop bridging Reactor and
 * Sluice's CoroCqDispatcher via the backend wake primitive.
 *
 * Member declaration order is MANDATORY for Lifetime C teardown:
 *   reactor_ is constructed FIRST and destroyed LAST.
 *   cq_disp_ is constructed SECOND and destroyed FIRST.
 */
class NetLoop {
public:
    NetLoop() noexcept = default;
    NetLoop(const NetLoop&) = delete;
    NetLoop& operator=(const NetLoop&) = delete;
    NetLoop(NetLoop&&) = delete;
    NetLoop& operator=(NetLoop&&) = delete;

    ~NetLoop() noexcept {
        if (initialized_.load(std::memory_order_acquire) &&
            !shutdown_done_.load(std::memory_order_acquire)) {
            const cxx::Status st = shutdown();
            if (!st && st.error() != cxx::Error::fork_poisoned) {
                cxx::detail::fatal_dtor_error("NetLoop", st.error());
            }
        }
    }

    [[nodiscard]] cxx::Status init(const NetLoopConfig& cfg = {}) noexcept {
        if (initialized_.load(std::memory_order_acquire)) {
            return cxx::Error::busy;
        }
        cfg_ = cfg;
        if (cfg_.cq_drain_batch == 0u) {
            cfg_.cq_drain_batch = 64u;
        }
        const cxx::Status rst = reactor_.init(cfg_);
        if (!rst) {
            return rst;
        }
        const cxx::Status cst = cq_disp_.init(&Reactor::wake_trampoline, &reactor_);
        if (!cst) {
            (void)reactor_.shutdown();
            return cst;
        }
        stop_requested_.store(false, std::memory_order_release);
        shutdown_done_.store(false, std::memory_order_release);
        initialized_.store(true, std::memory_order_release);
        return cxx::Status::ok();
    }

    // Lifetime C teardown order (sluice_c.h:1054-1065):
    //   1. Thread-context & reentrancy check
    //   2. Fork-poisoned fast-exit (no close on inherited kq_fd or slc_cq_destroy)
    //   2.5. Publish closing state so drain callbacks cannot register new FDs
    //   3. Drain pending queues once & verify active_fds == 0 && active_ops == 0
    //   4. cq_disp_.shutdown() (slc_cq_close + slc_cq_destroy == SLC_OK) BEFORE closing kq_fd
    //   5. Spin-drain resume_head_ until inflight_external_refs_ == 0 and re-verify active_fds == 0
    //   6. Close kq_fd (after draining inflight cross-thread API refs) and release owned slot table
    [[nodiscard]] cxx::Status shutdown() noexcept {
        if (!initialized_.load(std::memory_order_acquire) ||
            shutdown_done_.load(std::memory_order_acquire)) {
            return cxx::Status::ok();
        }
        // Step 1: Context & reentrancy guard
        const uint32_t ctx_flags = slc_thread_context_flags();
        if ((ctx_flags & (SLC_THREAD_CTX_IN_WORKER | SLC_THREAD_CTX_IN_CALLBACK |
                          SLC_THREAD_CTX_IN_TIMER | SLC_THREAD_CTX_IN_WAKE_FN)) != 0u) {
            return cxx::Error::would_deadlock;
        }
        if (reactor_.in_poll()) {
            return cxx::Error::busy;
        }
        // Step 2: Fork-poisoned fast exit (cold PID check; never close inherited descriptors)
        if (reactor_.is_fork_poisoned_cold()) {
            reactor_.mark_fork_closed();
            initialized_.store(false, std::memory_order_release);
            shutdown_done_.store(true, std::memory_order_release);
            return cxx::Error::fork_poisoned;
        }
        // Step 2.5: Publish closing state BEFORE draining queues / CQ / external refs
        reactor_.set_closing(true);

        // Step 3: Drain local/cross-thread queues once; if a proactor backend has
        // closed slots awaiting aborted kernel completion packets, run non-blocking
        // drain polls while making progress before failing with Error::busy.
        drain_for_shutdown();
        reactor_.recycle_deferred_slots();
        if (reactor_.active_fds() != 0u || reactor_.active_ops() != 0u ||
            reactor_.has_draining_slots()) {
            reactor_.set_closing(false);
            return cxx::Error::busy;
        }
        // Step 4: Destroy CQ strictly BEFORE closing backend handle (Lifetime C!)
        // Use non-blocking try_shutdown() so active external bindings return Error::busy
        // immediately without deadlocking T_reactor or closing kq_fd.
        const cxx::Status cq_st = cq_disp_.try_shutdown();
        if (!cq_st) {
            if (cq_st.error() == cxx::Error::fork_poisoned) {
                reactor_.mark_fork_closed();
                initialized_.store(false, std::memory_order_release);
                shutdown_done_.store(true, std::memory_order_release);
            } else {
                reactor_.set_closing(false);
            }
            return cq_st;
        }
        // Step 5: Wait for all external timer callbacks to exit notify_wake()
        reactor_.spin_drain_external_refs();
        // Re-drain residual queues and re-verify active_fds == 0 before closing backend descriptors
        drain_for_shutdown();
        reactor_.recycle_deferred_slots();
        if (reactor_.active_fds() != 0u || reactor_.active_ops() != 0u ||
            reactor_.has_draining_slots()) {
            return cxx::Error::busy;
        }
        // Step 6: Close backend handle (draining inflight cross-thread API refs) and free owned slot storage
        reactor_.finalize_close_kq();
        initialized_.store(false, std::memory_order_release);
        shutdown_done_.store(true, std::memory_order_release);
        return cxx::Status::ok();
    }

    // Single-owner poll with Dekker StoreLoad wakeup barrier (0 hidden threads).
    // timeout_ms < 0: block indefinitely; == 0: non-blocking; > 0: bounded wait in ms.
    [[nodiscard]] cxx::Expected<std::size_t, cxx::Error> poll_once(int64_t timeout_ms = 0) noexcept {
        if (!initialized_.load(std::memory_order_acquire) ||
            shutdown_done_.load(std::memory_order_acquire) ||
            reactor_.is_closing()) {
            return cxx::Error::invalid_arg;
        }
        if (reactor_.is_fork_poisoned()) {
            return cxx::Error::fork_poisoned;
        }
        if (reactor_.in_poll()) {
            return cxx::Error::busy;
        }
        struct PollGuard {
            Reactor& r;
            explicit PollGuard(Reactor& rx) noexcept : r(rx) { r.set_in_poll(true); }
            ~PollGuard() noexcept { r.set_in_poll(false); }
        } guard(reactor_);

        // Step 0.5: Clear wake_pending_ BEFORE draining queues (especially C slc_cq_t,
        // whose lock-free head is not inspected by has_more_or_deferred()).
        // Any producer posting after this seq_cst store observes wake_pending_ == false
        // and triggers EVFILT_USER (edge-latched via EV_CLEAR), preventing lost wakeups.
        reactor_.clear_wake_pending_seq_cst();

        // Step 1: Pre-sleep drain
        std::size_t n = 0u;
        n += reactor_.drain_local_ready_queue();
        n += reactor_.drain_cancel_queue();
        n += reactor_.drain_resume_queue();
        const std::size_t cq_pre = cq_disp_.drain_once(cfg_.cq_drain_batch);
        reactor_.record_cq_events_drained(cq_pre);
        n += cq_pre;

        // Step 2: Dekker StoreLoad barrier
        const bool has_pending =
            reactor_.has_local_ready() ||
            reactor_.has_pending_cross_thread_work() ||
            cq_disp_.has_more_or_deferred() ||
            reactor_.is_wake_pending_seq_cst() ||
            stop_requested_.load(std::memory_order_seq_cst);

        int64_t eff_timeout_ms = timeout_ms;
        if (n > 0u || has_pending || timeout_ms == 0) {
            eff_timeout_ms = 0;
        } else if (timeout_ms < 0) {
            eff_timeout_ms = -1;
        }

        // Step 3 & 4: Flush changelist and dispatch kevent readiness
        auto ev_res = reactor_.wait_and_dispatch(eff_timeout_ms);
        if (!ev_res) {
            reactor_.recycle_deferred_slots();
            return ev_res.error();
        }
        n += *ev_res;

        // Step 5: Post-kevent drain pass
        n += reactor_.drain_cancel_queue();
        n += reactor_.drain_resume_queue();
        const std::size_t cq_post = cq_disp_.drain_once(cfg_.cq_drain_batch);
        reactor_.record_cq_events_drained(cq_post);
        n += cq_post;
        n += reactor_.drain_local_ready_queue();

        // Step 6: Recycle deferred closed fd slots
        reactor_.recycle_deferred_slots();
        return n;
    }

    // Drive loop until stop_flag becomes true (or request_stop() is called).
    [[nodiscard]] cxx::Status run_until(const std::atomic<bool>& stop_flag,
                                        int64_t poll_timeout_ms = 50) noexcept {
        if (!initialized_.load(std::memory_order_acquire) ||
            shutdown_done_.load(std::memory_order_acquire)) {
            return cxx::Error::invalid_arg;
        }
        while (!stop_flag.load(std::memory_order_acquire) &&
               !stop_requested_.load(std::memory_order_acquire)) {
            auto r = poll_once(poll_timeout_ms);
            if (!r) {
                return r.error();
            }
        }
        return cxx::Status::ok();
    }

    // Bounded caller-driven graceful drain helper (0 hidden threads, 0 heap alloc).
    // Pumps poll_once() until active_fds() == 0, active_ops() == 0, no draining slots,
    // no queued local/cross-thread/CQ completions remain, and (if provided)
    // drain->inflight() == 0, or until timeout_ms elapses (returning Error::timeout).
    [[nodiscard]] cxx::Status drain_until_idle(uint64_t timeout_ms,
                                               const DrainCoordinator* drain = nullptr,
                                               int64_t poll_slice_ms = 5) noexcept {
        if (!initialized_.load(std::memory_order_acquire) ||
            shutdown_done_.load(std::memory_order_acquire) ||
            reactor_.is_closing()) {
            return cxx::Error::invalid_arg;
        }
        if (reactor_.is_fork_poisoned()) {
            return cxx::Error::fork_poisoned;
        }
        if (reactor_.in_poll()) {
            return cxx::Error::busy;
        }
        if (poll_slice_ms <= 0) {
            poll_slice_ms = 1;
        }
        constexpr uint64_t kNsPerMs = 1000000ULL;
        constexpr uint64_t kMaxU64 = ~static_cast<uint64_t>(0u);
        const uint64_t start_ns = cxx::monotonic_now_ns();
        const uint64_t deadline_ns =
            (timeout_ms >= kMaxU64 / kNsPerMs)
                ? kMaxU64
                : ((start_ns > kMaxU64 - timeout_ms * kNsPerMs) ? kMaxU64
                                                               : (start_ns + timeout_ms * kNsPerMs));
        for (;;) {
            if (is_drain_idle(drain)) {
                return cxx::Status::ok();
            }
            const uint64_t now_ns = cxx::monotonic_now_ns();
            if (now_ns >= deadline_ns) {
                auto final_poll = poll_once(0);
                if (!final_poll) {
                    return final_poll.error();
                }
                return is_drain_idle(drain) ? cxx::Status::ok() : cxx::Error::timeout;
            }
            const uint64_t rem_ns = deadline_ns - now_ns;
            const uint64_t rem_ms = 1u + (rem_ns - 1u) / 1000000ULL;
            const int64_t slice = (rem_ms < static_cast<uint64_t>(poll_slice_ms))
                                      ? static_cast<int64_t>(rem_ms)
                                      : poll_slice_ms;
            auto r = poll_once(slice);
            if (!r) {
                return r.error();
            }
        }
    }

    // Cross-thread safe wakeup requesting run_until() / poll_once() to exit.
    void request_stop() noexcept {
        stop_requested_.store(true, std::memory_order_seq_cst);
        reactor_.notify_wake();
    }

    void clear_stop() noexcept {
        stop_requested_.store(false, std::memory_order_seq_cst);
    }

    [[nodiscard]] bool stop_requested() const noexcept {
        return stop_requested_.load(std::memory_order_acquire);
    }

    [[nodiscard]] bool valid() const noexcept {
        return initialized_.load(std::memory_order_acquire) &&
               !shutdown_done_.load(std::memory_order_acquire) &&
               reactor_.valid();
    }

    [[nodiscard]] bool is_fork_poisoned() const noexcept {
        return reactor_.is_fork_poisoned();
    }

    [[nodiscard]] Reactor& reactor() noexcept { return reactor_; }
    [[nodiscard]] const Reactor& reactor() const noexcept { return reactor_; }
    [[nodiscard]] cxx::coro::CoroCqDispatcher& cq_dispatcher() noexcept { return cq_disp_; }
    [[nodiscard]] const cxx::coro::CoroCqDispatcher& cq_dispatcher() const noexcept { return cq_disp_; }

    [[nodiscard]] cxx::Expected<NetLoopStats, cxx::Error> stats() const noexcept {
        if (!initialized_.load(std::memory_order_acquire) ||
            shutdown_done_.load(std::memory_order_acquire)) {
            return cxx::Error::invalid_arg;
        }
        if (reactor_.is_fork_poisoned()) {
            return cxx::Error::fork_poisoned;
        }
        NetLoopStats out{};
        if (!reactor_.try_stats(out)) {
            return cxx::Error::invalid_arg;
        }
        return out;
    }

    [[nodiscard]] uint32_t active_fds() const noexcept { return reactor_.active_fds(); }
    [[nodiscard]] uint32_t active_ops() const noexcept { return reactor_.active_ops(); }
    [[nodiscard]] uint64_t kevent_wake_count() const noexcept { return reactor_.kevent_wake_count(); }

private:
    [[nodiscard]] bool is_cq_idle() const noexcept {
        if (!cq_disp_.is_adapter_idle()) {
            return false;
        }
        const cxx::CqRef cq = cq_disp_.cq_ref();
        if (!cq.valid()) {
            return true;
        }
        const auto st = cq.stats();
        if (!st) {
            return false;
        }
        return st->pending_events == 0u && st->active_bindings == 0u;
    }

    [[nodiscard]] bool is_drain_idle(const DrainCoordinator* drain) noexcept {
        return reactor_.active_fds() == 0u &&
               reactor_.active_ops() == 0u &&
               !reactor_.has_draining_slots() &&
               !reactor_.has_local_ready() &&
               !reactor_.has_pending_cross_thread_work() &&
               reactor_.inflight_external_refs() == 0u &&
               !reactor_.is_wake_pending_seq_cst() &&
               is_cq_idle() &&
               (drain == nullptr || drain->inflight() == 0u);
    }

    void drain_for_shutdown() noexcept {
        (void)reactor_.drain_cancel_queue();
        (void)reactor_.drain_resume_queue();
        (void)reactor_.drain_local_ready_queue();
        while (reactor_.has_draining_slots()) {
            const auto dr = reactor_.wait_and_dispatch(0);
            const std::size_t d = dr.has_value() ? *dr : 0u;
            const std::size_t c = reactor_.drain_cancel_queue();
            const std::size_t r = reactor_.drain_resume_queue();
            const std::size_t l = reactor_.drain_local_ready_queue();
            if (d == 0u && c == 0u && r == 0u && l == 0u) {
                break;
            }
        }
    }

    NetLoopConfig               cfg_{};
    Reactor                     reactor_{};  // Constructed FIRST, destroyed LAST
    cxx::coro::CoroCqDispatcher cq_disp_{};  // Constructed SECOND, destroyed FIRST
    std::atomic<bool>           stop_requested_{false};
    std::atomic<bool>           initialized_{false};
    std::atomic<bool>           shutdown_done_{false};
};

} // namespace net
} // namespace sluice

#endif // SLUICE_NET_NET_LOOP_HPP
