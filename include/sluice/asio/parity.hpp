#ifndef SLUICE_ASIO_PARITY_HPP
#define SLUICE_ASIO_PARITY_HPP

#include <sluice/asio/ops.hpp>
#include <sluice/cxx/timer.hpp>

namespace sluice {
namespace asio {

// ============================================================================
// SLUICE_1.5 Parity Wrappers (0-ABI, inline/template only, 0 SLUICE_1.0 drift)
// ============================================================================

namespace detail {

[[nodiscard]] inline std::error_code status_to_ec(const ::sluice::cxx::Status& st) noexcept {
    return st.has_value() ? std::error_code{} : ::sluice::asio::make_error_code(st.error());
}

[[nodiscard]] inline std::error_code rc_to_ec(slc_err_t rc) noexcept {
    return rc == SLC_OK ? std::error_code{} : ::sluice::asio::make_error_code(rc);
}

template <typename HandlerT,
          bool HasBoundEx = !std::is_same_v<
              ::asio::associated_executor_t<HandlerT, detail::NoBoundExecutorTag>,
              detail::NoBoundExecutorTag>>
struct ManualPullStepHandlerExBase {
    HandlerT handler;

    explicit ManualPullStepHandlerExBase(HandlerT&& h) noexcept(
        std::is_nothrow_move_constructible_v<HandlerT>)
        : handler(std::move(h)) {}
    explicit ManualPullStepHandlerExBase(const HandlerT& h) noexcept(
        std::is_nothrow_copy_constructible_v<HandlerT>)
        : handler(h) {}
};

template <typename HandlerT>
struct ManualPullStepHandlerExBase<HandlerT, true> {
    HandlerT handler;

    using executor_type = ::asio::associated_executor_t<HandlerT, detail::NoBoundExecutorTag>;

    explicit ManualPullStepHandlerExBase(HandlerT&& h) noexcept(
        std::is_nothrow_move_constructible_v<HandlerT>)
        : handler(std::move(h)) {}
    explicit ManualPullStepHandlerExBase(const HandlerT& h) noexcept(
        std::is_nothrow_copy_constructible_v<HandlerT>)
        : handler(h) {}

    executor_type get_executor() const noexcept {
        return ::asio::get_associated_executor(handler, detail::NoBoundExecutorTag{});
    }
};

template <typename CommitterT, typename HandlerT>
struct ManualPullStepHandler : ManualPullStepHandlerExBase<HandlerT> {
    using Base = ManualPullStepHandlerExBase<HandlerT>;
    using allocator_type = ::asio::associated_allocator_t<HandlerT>;
    using cancellation_slot_type = ::asio::associated_cancellation_slot_t<HandlerT>;

    CommitterT* self;

    template <typename H>
    ManualPullStepHandler(CommitterT* s, H&& h) noexcept(
        std::is_nothrow_constructible_v<Base, H&&>)
        : Base(std::forward<H>(h)), self(s) {}

    allocator_type get_allocator() const noexcept {
        return ::asio::get_associated_allocator(this->handler);
    }

    cancellation_slot_type get_cancellation_slot() const noexcept {
        return ::asio::get_associated_cancellation_slot(this->handler);
    }

    template <typename SummaryT = typename CommitterT::summary_type>
    void operator()(std::error_code ec, ::sluice::cxx::CqDrainResult res) {
        SummaryT summary{};
        if (!ec) {
            summary = self->on_cq_batch(res.events);
        }
        std::move(this->handler)(ec, std::move(summary));
    }
};

template <typename CommitterT, typename BridgeT>
struct ManualPullWaitStepInitiation {
    CommitterT* self;
    BridgeT* bridge;
    ::sluice::cxx::Span<::sluice::cxx::CqEvent> scratch;

    template <typename Handler>
    void operator()(Handler&& handler) const {
        using HandlerT = std::decay_t<Handler>;
        bridge->async_wait_batch(
            scratch,
            ManualPullStepHandler<CommitterT, HandlerT>(self, std::forward<Handler>(handler)));
    }
};

} // namespace detail

// --- 1. Read-only thread context query (@SLUICE_1.5) ---

[[nodiscard]] inline ::sluice::cxx::ThreadContextFlags thread_context_flags() noexcept {
    return ::sluice::cxx::current_thread_context();
}

[[nodiscard]] inline bool in_worker_context() noexcept {
    return ::sluice::cxx::has_flag(
        thread_context_flags(), ::sluice::cxx::ThreadContextFlags::in_worker);
}

[[nodiscard]] inline bool in_callback_context() noexcept {
    return ::sluice::cxx::has_flag(
        thread_context_flags(), ::sluice::cxx::ThreadContextFlags::in_callback);
}

[[nodiscard]] inline bool in_wake_fn_context() noexcept {
    return ::sluice::cxx::has_flag(
        thread_context_flags(), ::sluice::cxx::ThreadContextFlags::in_wake_fn);
}

[[nodiscard]] inline bool in_committer_callback_context() noexcept {
    return ::sluice::cxx::has_flag(
        thread_context_flags(), ::sluice::cxx::ThreadContextFlags::in_committer_cb);
}

// --- 2. ByteGate dynamic budget reconfiguration (@SLUICE_1.5) ---

[[nodiscard]] inline std::error_code set_budget(
    ::sluice::cxx::GateRef gate,
    int64_t new_total_bytes,
    int64_t new_fast_reserve_bytes = 0) noexcept {
    return detail::status_to_ec(gate.set_budget(new_total_bytes, new_fast_reserve_bytes));
}

[[nodiscard]] inline std::error_code set_budget(
    const ::sluice::cxx::ByteGate& gate,
    int64_t new_total_bytes,
    int64_t new_fast_reserve_bytes = 0) noexcept {
    return set_budget(gate.ref(), new_total_bytes, new_fast_reserve_bytes);
}

std::error_code set_budget(
    const ::sluice::cxx::ByteGate&&, int64_t, int64_t = 0) = delete;

[[nodiscard]] inline std::error_code set_budget(
    ::sluice::ByteGate& gate,
    int64_t new_total_bytes,
    int64_t new_fast_reserve_bytes = 0) noexcept {
    if (gate.native_handle() == nullptr) {
        return ::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG);
    }
    return detail::rc_to_ec(
        slc_gate_set_budget(gate.native_handle(), new_total_bytes, new_fast_reserve_bytes));
}

std::error_code set_budget(
    ::sluice::ByteGate&&, int64_t, int64_t = 0) = delete;

// --- 3. Atomic in-place lease resize (@SLUICE_1.5) ---

[[nodiscard]] inline std::error_code try_resize_lease(
    ::sluice::cxx::Lease& lease,
    int64_t new_bytes) noexcept {
    return detail::status_to_ec(lease.try_resize(new_bytes));
}

[[nodiscard]] inline std::error_code try_resize_lease(
    ::sluice::cxx::Lease& lease,
    ::sluice::cxx::LaneClass new_cls,
    int64_t new_bytes) noexcept {
    return detail::status_to_ec(lease.try_resize(new_cls, new_bytes));
}

[[nodiscard]] inline std::error_code try_resize_lease(
    ::sluice::LeaseGuard& lease,
    int64_t new_bytes) noexcept {
    if (lease.gate() == nullptr || lease.token() == 0u) {
        return ::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG);
    }
    return detail::rc_to_ec(
        slc_gate_try_resize_lease(lease.gate(), lease.token(), SLC_LANE_KEEP, new_bytes));
}

[[nodiscard]] inline std::error_code try_resize_lease(
    ::sluice::LeaseGuard& lease,
    slc_lane_class_t new_cls,
    int64_t new_bytes) noexcept {
    if (lease.gate() == nullptr || lease.token() == 0u) {
        return ::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG);
    }
    return detail::rc_to_ec(
        slc_gate_try_resize_lease(lease.gate(), lease.token(), new_cls, new_bytes));
}

// --- 4. ResourceLane dynamic concurrency limit (@SLUICE_1.5) ---

[[nodiscard]] inline std::error_code set_limit(
    ::sluice::cxx::LaneRef lane,
    uint32_t new_active_limit,
    uint32_t new_fast_reserve_k = 0u) noexcept {
    return detail::status_to_ec(lane.set_limit(new_active_limit, new_fast_reserve_k));
}

[[nodiscard]] inline std::error_code set_limit(
    ::sluice::cxx::TokenLaneRef lane,
    uint32_t new_active_limit,
    uint32_t new_fast_reserve_k = 0u) noexcept {
    return detail::status_to_ec(lane.set_limit(new_active_limit, new_fast_reserve_k));
}

template <typename PermitT>
[[nodiscard]] inline std::error_code set_limit(
    ::sluice::cxx::TypedTokenLaneRef<PermitT> lane,
    uint32_t new_active_limit,
    uint32_t new_fast_reserve_k = 0u) noexcept {
    return detail::status_to_ec(lane.set_limit(new_active_limit, new_fast_reserve_k));
}

[[nodiscard]] inline std::error_code set_limit(
    const ::sluice::cxx::ResourceLane& lane,
    uint32_t new_active_limit,
    uint32_t new_fast_reserve_k = 0u) noexcept {
    return set_limit(lane.ref(), new_active_limit, new_fast_reserve_k);
}

std::error_code set_limit(
    const ::sluice::cxx::ResourceLane&&, uint32_t, uint32_t = 0u) = delete;

[[nodiscard]] inline std::error_code set_limit(
    const ::sluice::cxx::TokenResourceLane& lane,
    uint32_t new_active_limit,
    uint32_t new_fast_reserve_k = 0u) noexcept {
    return set_limit(lane.ref(), new_active_limit, new_fast_reserve_k);
}

std::error_code set_limit(
    const ::sluice::cxx::TokenResourceLane&&, uint32_t, uint32_t = 0u) = delete;

template <typename PermitT>
[[nodiscard]] inline std::error_code set_limit(
    const ::sluice::cxx::TypedTokenResourceLane<PermitT>& lane,
    uint32_t new_active_limit,
    uint32_t new_fast_reserve_k = 0u) noexcept {
    return set_limit(lane.ref(), new_active_limit, new_fast_reserve_k);
}

template <typename PermitT>
std::error_code set_limit(
    const ::sluice::cxx::TypedTokenResourceLane<PermitT>&&, uint32_t, uint32_t = 0u) = delete;

[[nodiscard]] inline std::error_code set_limit(
    ::sluice::ResourceLane& lane,
    uint32_t new_active_limit,
    uint32_t new_fast_reserve_k = 0u) noexcept {
    if (lane.native_handle() == nullptr) {
        return ::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG);
    }
    return detail::rc_to_ec(
        slc_lane_set_limit(lane.native_handle(), new_active_limit, new_fast_reserve_k));
}

std::error_code set_limit(
    ::sluice::ResourceLane&&, uint32_t, uint32_t = 0u) = delete;

// --- 5. Streaming MANUAL_PULL OrderedCommitter adapter (@SLUICE_1.5) ---

struct ManualPullBatchSummary {
    bool ready_seen = false;
    bool done_seen = false;
    bool retired = false;
    std::error_code done_ec{};
    std::size_t foreign_events = 0u;
};

template <typename T, typename Deleter = std::default_delete<T>>
class basic_manual_pull_committer {
public:
    using session_type = ::sluice::cxx::ManualPullSession<T, Deleter>;
    using summary_type = ManualPullBatchSummary;
    using element_type = T;
    using deleter_type = Deleter;
    using pointer_type = typename session_type::pointer_type;
    using handoff_type = typename session_type::handoff_type;

    basic_manual_pull_committer() noexcept = default;
    basic_manual_pull_committer(const basic_manual_pull_committer&) = delete;
    basic_manual_pull_committer& operator=(const basic_manual_pull_committer&) = delete;
    basic_manual_pull_committer(basic_manual_pull_committer&&) = delete;
    basic_manual_pull_committer& operator=(basic_manual_pull_committer&&) = delete;
    ~basic_manual_pull_committer() noexcept = default;

    // 1. Non-null function-pointer NTTP start
    template <auto SinkFn,
              typename BridgeEx,
              typename = decltype(std::declval<session_type&>().template start<SinkFn>(
                  std::declval<::sluice::cxx::Engine&>(),
                  std::declval<::sluice::cxx::CqRef>(),
                  std::declval<const ::sluice::cxx::ManualPullConfig&>()))>
    [[nodiscard]] std::error_code start(
        ::sluice::cxx::Engine& eng,
        basic_cq_asio_bridge<BridgeEx>& bridge,
        const ::sluice::cxx::ManualPullConfig& cfg) noexcept {
        if (bridge.mode() != CqBridgeMode::batch_wait) {
            return ::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG);
        }
        const ::sluice::cxx::CqRef cq = bridge.cq_ref();
        if (!cq.valid()) {
            return ::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG);
        }
        return detail::status_to_ec(session_.template start<SinkFn>(eng, cq, cfg));
    }

    // 2. Non-null function-pointer NTTP start with typed Ctx*
    template <auto SinkFn,
              typename Ctx,
              typename BridgeEx,
              typename = decltype(std::declval<session_type&>().template start<SinkFn, Ctx>(
                  std::declval<::sluice::cxx::Engine&>(),
                  std::declval<::sluice::cxx::CqRef>(),
                  std::declval<const ::sluice::cxx::ManualPullConfig&>(),
                  std::declval<Ctx*>()))>
    [[nodiscard]] std::error_code start(
        ::sluice::cxx::Engine& eng,
        basic_cq_asio_bridge<BridgeEx>& bridge,
        const ::sluice::cxx::ManualPullConfig& cfg,
        Ctx* sink_ctx) noexcept {
        if (bridge.mode() != CqBridgeMode::batch_wait) {
            return ::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG);
        }
        const ::sluice::cxx::CqRef cq = bridge.cq_ref();
        if (!cq.valid()) {
            return ::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG);
        }
        return detail::status_to_ec(session_.template start<SinkFn, Ctx>(eng, cq, cfg, sink_ctx));
    }

    // 3. Caller-owned class-type lvalue callable start
    template <typename SinkFn,
              typename BridgeEx,
              typename = decltype(std::declval<session_type&>().start(
                  std::declval<::sluice::cxx::Engine&>(),
                  std::declval<::sluice::cxx::CqRef>(),
                  std::declval<const ::sluice::cxx::ManualPullConfig&>(),
                  std::declval<SinkFn&>()))>
    [[nodiscard]] std::error_code start(
        ::sluice::cxx::Engine& eng,
        basic_cq_asio_bridge<BridgeEx>& bridge,
        const ::sluice::cxx::ManualPullConfig& cfg,
        SinkFn& sink) noexcept {
        if (bridge.mode() != CqBridgeMode::batch_wait) {
            return ::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG);
        }
        const ::sluice::cxx::CqRef cq = bridge.cq_ref();
        if (!cq.valid()) {
            return ::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG);
        }
        return detail::status_to_ec(session_.start(eng, cq, cfg, sink));
    }

    template <typename SinkFn,
              typename BridgeEx,
              std::enable_if_t<!std::is_lvalue_reference_v<SinkFn>, int> = 0>
    std::error_code start(
        ::sluice::cxx::Engine&,
        basic_cq_asio_bridge<BridgeEx>&,
        const ::sluice::cxx::ManualPullConfig&,
        SinkFn&&) = delete;

    [[nodiscard]] std::error_code try_submit(uint64_t ordinal, pointer_type& artifact) noexcept {
        return detail::status_to_ec(session_.try_submit(ordinal, artifact));
    }

    [[nodiscard]] std::error_code try_submit(uint64_t ordinal, pointer_type&& artifact) noexcept {
        return detail::status_to_ec(session_.try_submit(ordinal, std::move(artifact)));
    }

    template <typename U, typename D2,
              std::enable_if_t<!std::is_same_v<std::unique_ptr<U, D2>, pointer_type>, int> = 0>
    std::error_code try_submit(uint64_t, std::unique_ptr<U, D2>&&) = delete;

    template <typename U, typename D2,
              std::enable_if_t<!std::is_same_v<std::unique_ptr<U, D2>, pointer_type>, int> = 0>
    std::error_code try_submit(uint64_t, std::unique_ptr<U, D2>&) = delete;

    template <typename U, typename D2,
              std::enable_if_t<!std::is_same_v<std::unique_ptr<U, D2>, pointer_type>, int> = 0>
    std::error_code try_submit(uint64_t, const std::unique_ptr<U, D2>&) = delete;

    std::error_code try_submit(uint64_t, std::nullptr_t) = delete;

    [[nodiscard]] std::error_code try_submit_raw(uint64_t ordinal, T* artifact) noexcept {
        return detail::status_to_ec(session_.try_submit_raw(ordinal, artifact));
    }

    [[nodiscard]] std::error_code finish(uint64_t final_total_items) noexcept {
        return detail::status_to_ec(session_.finish(final_total_items));
    }

    [[nodiscard]] ::sluice::cxx::CommitterDrainResult drain_ready(uint32_t max_items) noexcept {
        return session_.drain_ready(max_items);
    }

    [[nodiscard]] ::sluice::cxx::Expected<::sluice::cxx::CommitterStats, ::sluice::cxx::Error>
    stats() const noexcept {
        return session_.stats();
    }

    [[nodiscard]] bool is_done() const noexcept { return session_.is_done(); }

    [[nodiscard]] std::error_code done_error() const noexcept {
        return detail::status_to_ec(session_.done_status());
    }

    [[nodiscard]] bool has_ready_pending() const noexcept { return session_.has_ready_pending(); }

    [[nodiscard]] bool is_retired() const noexcept { return session_.is_retired(); }

    [[nodiscard]] ::sluice::cxx::ManualPullSessionState state() const noexcept {
        return session_.state();
    }

    [[nodiscard]] slc_committer_t native_handle() const noexcept {
        return session_.native_handle();
    }

    [[nodiscard]] ::sluice::cxx::ManualPullEventAction on_cq_event(
        const ::sluice::cxx::CqEvent& ev) noexcept {
        return session_.on_cq_event(ev);
    }

    [[nodiscard]] ManualPullBatchSummary on_cq_batch(
        ::sluice::cxx::Span<const ::sluice::cxx::CqEvent> events) noexcept {
        ManualPullBatchSummary summary{};
        for (std::size_t i = 0u; i < events.size(); ++i) {
            const auto action = session_.on_cq_event(events[i]);
            switch (action) {
                case ::sluice::cxx::ManualPullEventAction::ready:
                    summary.ready_seen = true;
                    break;
                case ::sluice::cxx::ManualPullEventAction::done:
                    summary.done_seen = true;
                    summary.done_ec = detail::status_to_ec(session_.done_status());
                    break;
                case ::sluice::cxx::ManualPullEventAction::retired:
                    summary.retired = true;
                    if (session_.is_done()) {
                        summary.done_seen = true;
                        summary.done_ec = detail::status_to_ec(session_.done_status());
                    }
                    break;
                case ::sluice::cxx::ManualPullEventAction::not_mine:
                    ++summary.foreign_events;
                    break;
                case ::sluice::cxx::ManualPullEventAction::stale_consumed:
                    break;
            }
        }
        if (session_.is_retired()) {
            summary.retired = true;
        }
        return summary;
    }

    [[nodiscard]] std::error_code begin_retire() noexcept {
        return detail::status_to_ec(session_.begin_retire());
    }

    [[nodiscard]] std::error_code mark_dedicated_cq_destroyed() noexcept {
        return detail::status_to_ec(session_.mark_dedicated_cq_destroyed());
    }

    [[nodiscard]] std::error_code reset_if_retired() noexcept {
        return detail::status_to_ec(session_.reset_if_retired());
    }

    template <typename BridgeEx, typename CompletionToken>
    auto async_wait_step(basic_cq_asio_bridge<BridgeEx>& bridge,
                         ::sluice::cxx::Span<::sluice::cxx::CqEvent> scratch,
                         CompletionToken&& token) {
        using Sig = void(std::error_code, ManualPullBatchSummary);
        using Init = detail::ManualPullWaitStepInitiation<
            basic_manual_pull_committer, basic_cq_asio_bridge<BridgeEx>>;
        return ::asio::async_initiate<CompletionToken, Sig>(
            Init{this, &bridge, scratch}, token);
    }

    [[nodiscard]] session_type& session() noexcept { return session_; }
    [[nodiscard]] const session_type& session() const noexcept { return session_; }

private:
    session_type session_{};
};

// --- 6. SLUICE_1.6 TraceRing control & drain wrappers (@SLUICE_1.6) ---

[[nodiscard]] inline std::error_code set_trace_mask(
    ::sluice::cxx::EngineRef eng,
    ::sluice::cxx::TraceMask mask) noexcept {
    if (!eng.valid()) {
        return ::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG);
    }
    return detail::rc_to_ec(
        slc_engine_set_trace_mask(eng.native_handle(), static_cast<uint32_t>(mask)));
}

[[nodiscard]] inline std::error_code set_trace_mask(
    const ::sluice::cxx::Engine& eng,
    ::sluice::cxx::TraceMask mask) noexcept {
    return set_trace_mask(eng.ref(), mask);
}

std::error_code set_trace_mask(
    const ::sluice::cxx::Engine&&, ::sluice::cxx::TraceMask) = delete;

[[nodiscard]] inline std::error_code set_trace_mask(
    ::sluice::Engine& eng,
    uint32_t mask) noexcept {
    if (eng.native_handle() == nullptr) {
        return ::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG);
    }
    return detail::rc_to_ec(slc_engine_set_trace_mask(eng.native_handle(), mask));
}

std::error_code set_trace_mask(
    ::sluice::Engine&&, uint32_t) = delete;

[[nodiscard]] inline std::error_code get_trace_mask(
    ::sluice::cxx::EngineRef eng,
    ::sluice::cxx::TraceMask& out_mask) noexcept {
    if (!eng.valid()) {
        return ::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG);
    }
    uint32_t raw_mask = 0u;
    const slc_err_t rc = slc_engine_get_trace_mask(eng.native_handle(), &raw_mask);
    if (rc == SLC_OK) {
        out_mask = static_cast<::sluice::cxx::TraceMask>(raw_mask);
    }
    return detail::rc_to_ec(rc);
}

[[nodiscard]] inline std::error_code get_trace_mask(
    const ::sluice::cxx::Engine& eng,
    ::sluice::cxx::TraceMask& out_mask) noexcept {
    return get_trace_mask(eng.ref(), out_mask);
}

std::error_code get_trace_mask(
    const ::sluice::cxx::Engine&&, ::sluice::cxx::TraceMask&) = delete;

[[nodiscard]] inline std::error_code get_trace_mask(
    const ::sluice::Engine& eng,
    uint32_t& out_mask) noexcept {
    if (eng.native_handle() == nullptr) {
        return ::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG);
    }
    return detail::rc_to_ec(slc_engine_get_trace_mask(eng.native_handle(), &out_mask));
}

std::error_code get_trace_mask(
    const ::sluice::Engine&&, uint32_t&) = delete;

[[nodiscard]] inline std::error_code drain_trace(
    ::sluice::cxx::EngineRef eng,
    ::sluice::cxx::Span<slc_trace_event_t> out,
    ::sluice::cxx::TraceDrainResult& out_result) noexcept {
    if (!eng.valid()) {
        return ::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG);
    }
    ::sluice::cxx::TraceDrainResult res{};
    uint32_t raw_flags = 0u;
    const slc_err_t rc = slc_engine_drain_trace(
        eng.native_handle(),
        out.empty() ? nullptr : out.data(),
        out.size(),
        &res.count,
        &res.dropped_total,
        &raw_flags);
    if (rc == SLC_OK) {
        res.flags = static_cast<::sluice::cxx::TraceDrainFlags>(raw_flags);
        out_result = res;
    }
    return detail::rc_to_ec(rc);
}

[[nodiscard]] inline std::error_code drain_trace(
    const ::sluice::cxx::Engine& eng,
    ::sluice::cxx::Span<slc_trace_event_t> out,
    ::sluice::cxx::TraceDrainResult& out_result) noexcept {
    return drain_trace(eng.ref(), out, out_result);
}

std::error_code drain_trace(
    const ::sluice::cxx::Engine&&,
    ::sluice::cxx::Span<slc_trace_event_t>,
    ::sluice::cxx::TraceDrainResult&) = delete;

[[nodiscard]] inline std::error_code drain_trace(
    ::sluice::Engine& eng,
    slc_trace_event_t* out_events,
    std::size_t max_events,
    std::size_t* out_count,
    uint64_t* out_dropped_total = nullptr,
    uint32_t* out_flags = nullptr) noexcept {
    if (eng.native_handle() == nullptr) {
        return ::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG);
    }
    return detail::rc_to_ec(slc_engine_drain_trace(
        eng.native_handle(), out_events, max_events, out_count, out_dropped_total, out_flags));
}

std::error_code drain_trace(
    ::sluice::Engine&&,
    slc_trace_event_t*,
    std::size_t,
    std::size_t*,
    uint64_t* = nullptr,
    uint32_t* = nullptr) = delete;

// --- 7. SLUICE_1.7 Non-exposing CQ stats & Engine latency wrappers (@SLUICE_1.7) ---

#if defined(SLC_ABI_VERSION_1_7)

namespace detail {

struct CqStatsAccess {
    template <typename Ex>
    [[nodiscard]] static ::sluice::cxx::Expected<::sluice::cxx::CqStats, ::sluice::cxx::Error>
    read(const basic_cq_asio_bridge<Ex>& bridge) noexcept {
        if (!bridge.state_) {
            return ::sluice::cxx::Error::invalid_arg;
        }
        const auto ph = bridge.state_->load_phase(std::memory_order_seq_cst);
        if (ph == basic_cq_asio_bridge<Ex>::BridgePhase::kDestroying ||
            ph == basic_cq_asio_bridge<Ex>::BridgePhase::kDestroyed) {
            return ::sluice::cxx::Error::invalid_arg;
        }
        slc_cq_t cq_h = bridge.state_->cq_.load(std::memory_order_acquire);
        if (cq_h == nullptr) {
            return ::sluice::cxx::Error::invalid_arg;
        }
        slc_cq_stats_t raw{};
        raw.struct_size = static_cast<uint32_t>(sizeof(raw));
        raw.abi_version = SLC_CQ_STATS_ABI_VERSION;
        const slc_err_t rc = slc_cq_get_stats(cq_h, &raw);
        if (rc != SLC_OK) {
            return ::sluice::cxx::from_raw_error(rc);
        }
        ::sluice::cxx::CqStats out{};
        out.abi_version = raw.abi_version;
        out.closed = raw.closed != 0u;
        out.active_bindings = raw.active_bindings;
        out.pending_events = raw.pending_events;
        out.posted_events = raw.posted_events;
        out.popped_events = raw.popped_events;
        out.dropped_events = raw.dropped_events;
        out.wake_count = raw.wake_count;
        out.transient_empty_count = raw.transient_empty_count;
        return out;
    }
};

} // namespace detail

// Reads state_->cq_ directly WITHOUT setting BridgeState::kExposedBit, avoiding
// native_cq()/cq_ref()'s batch_wait close-lockout side effect. Works for both
// op_dispatch and batch_wait bridges. Caller must stop calling before bridge destroy.
template <typename Ex>
[[nodiscard]] inline ::sluice::cxx::Expected<::sluice::cxx::CqStats, ::sluice::cxx::Error>
cq_stats(const basic_cq_asio_bridge<Ex>& bridge) noexcept {
    return detail::CqStatsAccess::read(bridge);
}

[[nodiscard]] inline std::error_code engine_latency(
    ::sluice::cxx::EngineRef eng,
    ::sluice::cxx::EngineLatency& out) noexcept {
    if (!eng.valid()) {
        return ::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG);
    }
    return detail::rc_to_ec(
        slc_engine_get_latency(eng.native_handle(), out.queue_wait.raw(), out.exec.raw()));
}

[[nodiscard]] inline std::error_code engine_latency(
    const ::sluice::cxx::Engine& eng,
    ::sluice::cxx::EngineLatency& out) noexcept {
    return engine_latency(eng.ref(), out);
}

std::error_code engine_latency(
    const ::sluice::cxx::Engine&&, ::sluice::cxx::EngineLatency&) = delete;

[[nodiscard]] inline std::error_code engine_latency(
    const ::sluice::Engine& eng,
    slc_latency_hist_t* out_queue_wait,
    slc_latency_hist_t* out_exec) noexcept {
    if (eng.native_handle() == nullptr) {
        return ::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG);
    }
    return detail::rc_to_ec(
        slc_engine_get_latency(eng.native_handle(), out_queue_wait, out_exec));
}

std::error_code engine_latency(
    const ::sluice::Engine&&, slc_latency_hist_t*, slc_latency_hist_t*) = delete;

#endif // SLC_ABI_VERSION_1_7


} // namespace asio
} // namespace sluice

#endif // SLUICE_ASIO_PARITY_HPP
