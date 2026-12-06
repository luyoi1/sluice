#ifndef SLUICE_CXX_CONFIG_HPP
#define SLUICE_CXX_CONFIG_HPP

#include <sluice/cxx/types.hpp>

#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <type_traits>

namespace sluice {
namespace cxx {

/**
 * Aggregate configuration for Engine::create (SLUICE_1.0).
 */
struct EngineConfig {
    uint32_t compute_threads = 0u;
    std::size_t worker_stack_bytes = 0u;
    uint32_t fast_slow_weight_ratio = 3u;
    uint32_t aging_threshold_seq = 64u;
    Span<const int32_t> pin_cpus{};
    const slc_slot_workspace_ops_t* workspace_ops = nullptr;

    [[nodiscard]] Status to_raw(slc_engine_options_t& out) const noexcept {
        if (pin_cpus.size() > static_cast<std::size_t>(UINT32_MAX)) {
            return Error::invalid_arg;
        }
        const slc_err_t rc = slc_engine_options_init(&out, sizeof(out));
        if (rc != SLC_OK) {
            return from_raw_error(rc);
        }
        out.compute_threads = compute_threads;
        out.worker_stack_bytes = worker_stack_bytes;
        out.fast_slow_weight_ratio = fast_slow_weight_ratio;
        out.aging_threshold_seq = aging_threshold_seq;
        out.pin_cpu_ids = pin_cpus.empty() ? nullptr : pin_cpus.data();
        out.pin_cpu_count = pin_cpus.empty() ? 0u : static_cast<uint32_t>(pin_cpus.size());
        out.workspace_ops = workspace_ops;
        return Status::ok();
    }
};

static_assert(std::is_aggregate_v<EngineConfig>, "EngineConfig must remain an aggregate");

/**
 * Aggregate configuration for ByteGate::create_ex (SLUICE_1.3).
 */
struct GateConfig {
    int64_t total_bytes = 0;
    int64_t fast_reserve_bytes = 0;
    bool clamp_oversized = false;
    uint32_t max_waiters_total = 0u;
    uint32_t max_waiters_slow = 0u;
    DeadlineMode deadline_mode = DeadlineMode::lazy;
    int64_t max_queued_bytes = 0;
    bool enable_latency_hist = false;

    [[nodiscard]] Status to_raw(slc_gate_options_t& out) const noexcept {
        const slc_err_t rc = slc_gate_options_init(&out, sizeof(out));
        if (rc != SLC_OK) {
            return from_raw_error(rc);
        }
        out.total_bytes = total_bytes;
        out.fast_reserve_bytes = fast_reserve_bytes;
        out.clamp_oversized = clamp_oversized ? 1u : 0u;
        out.max_waiters_total = max_waiters_total;
        out.max_waiters_slow = max_waiters_slow;
        out.deadline_mode = static_cast<uint32_t>(deadline_mode);
        out.max_queued_bytes = max_queued_bytes;
        out.flags = enable_latency_hist ? SLC_FLAG_LATENCY_HIST : 0u;
        return Status::ok();
    }
};

static_assert(std::is_aggregate_v<GateConfig>, "GateConfig must remain an aggregate");

/**
 * Aggregate configuration for ResourceLane::create_ex (SLUICE_1.3).
 */
struct LaneConfig {
    uint32_t capacity_k = 0u;
    uint32_t fast_reserve_k = 0u;
    const slc_lane_ops_t* ops = nullptr;
    uint32_t max_waiters_total = 0u;
    uint32_t max_waiters_slow = 0u;
    DeadlineMode deadline_mode = DeadlineMode::lazy;
    bool enable_latency_hist = false;

    [[nodiscard]] Status to_raw(slc_lane_options_t& out) const noexcept {
        const slc_err_t rc = slc_lane_options_init(&out, sizeof(out));
        if (rc != SLC_OK) {
            return from_raw_error(rc);
        }
        out.capacity_k = capacity_k;
        out.fast_reserve_k = fast_reserve_k;
        out.ops = ops;
        out.max_waiters_total = max_waiters_total;
        out.max_waiters_slow = max_waiters_slow;
        out.deadline_mode = static_cast<uint32_t>(deadline_mode);
        out.flags = enable_latency_hist ? SLC_FLAG_LATENCY_HIST : 0u;
        return Status::ok();
    }
};

static_assert(std::is_aggregate_v<LaneConfig>, "LaneConfig must remain an aggregate");

/**
 * Aggregate configuration for CompletionQueue::create (SLUICE_1.3).
 */
struct CqConfig {
    using nothrow_wake_fn_t = void (*)(void*) noexcept;

    nothrow_wake_fn_t wake_fn = nullptr;
    void* wake_ctx = nullptr;
    uint32_t flags = 0u;
    slc_cq_wake_fn_t raw_wake_fn = nullptr;

    CqConfig& set_wake_fn_raw(slc_cq_wake_fn_t fn, void* ctx = nullptr) noexcept {
        wake_fn = nullptr;
        raw_wake_fn = fn;
        wake_ctx = ctx;
        return *this;
    }

    [[nodiscard]] Status to_raw(slc_cq_options_t& out) const noexcept {
        const slc_err_t rc = slc_cq_options_init(&out, sizeof(out));
        if (rc != SLC_OK) {
            return from_raw_error(rc);
        }
        out.wake_fn = (wake_fn != nullptr)
                          ? reinterpret_cast<slc_cq_wake_fn_t>(wake_fn)
                          : raw_wake_fn;
        out.wake_ctx = wake_ctx;
        out.flags = flags;
        return Status::ok();
    }
};

static_assert(std::is_aggregate_v<CqConfig>, "CqConfig must remain an aggregate");

/**
 * Aggregate attributes for *_async_ex operations (SLUICE_1.3).
 */
struct OpAttrs {
    uint64_t priority_key = kDefaultLanePriority;
    uint64_t queue_deadline_ms = 0u;
    CqRef cq{};
    uint64_t user_tag = 0u;

    [[nodiscard]] Status to_raw(slc_op_attrs_t& out) const noexcept {
        const slc_err_t rc = slc_op_attrs_init(&out, sizeof(out));
        if (rc != SLC_OK) {
            return from_raw_error(rc);
        }
        out.priority_key = priority_key;
        out.queue_deadline_ms = queue_deadline_ms;
        out.cq_or_null = cq.native_handle();
        out.user_tag = user_tag;
        return Status::ok();
    }
};

static_assert(std::is_aggregate_v<OpAttrs>, "OpAttrs must remain an aggregate");

/**
 * Non-template wrapper for slc_slot_workspace_ops_t (SLUICE_1.0).
 * Reserved non-template name for Phase 2 static factory extension.
 */
class SlotWorkspaceOps {
public:
    using init_fn_t = slc_err_t (*)(uint32_t slot_id, void* user_ctx, void** out_workspace) noexcept;
    using destroy_fn_t = void (*)(uint32_t slot_id, void* user_ctx, void* workspace) noexcept;
    using task_hook_fn_t = void (*)(uint32_t slot_id, void* user_ctx, void* workspace) noexcept;

    using raw_init_fn_t = slc_err_t (*)(uint32_t slot_id, void* user_ctx, void** out_workspace);
    using raw_destroy_fn_t = void (*)(uint32_t slot_id, void* user_ctx, void* workspace);
    using raw_task_hook_fn_t = void (*)(uint32_t slot_id, void* user_ctx, void* workspace);

    SlotWorkspaceOps() noexcept {
        const slc_err_t rc = slc_slot_workspace_ops_init(&raw_, sizeof(raw_));
        assert(rc == SLC_OK && "slc_slot_workspace_ops_init failed");
        (void)rc;
    }

    [[nodiscard]] Status reset() noexcept {
        return status_from_raw(slc_slot_workspace_ops_init(&raw_, sizeof(raw_)));
    }

    SlotWorkspaceOps& type_tag(uint64_t tag) noexcept {
        raw_.type_tag = tag;
        return *this;
    }

    SlotWorkspaceOps& workspace_bytes(std::size_t bytes) noexcept {
        raw_.workspace_bytes = bytes;
        return *this;
    }

    SlotWorkspaceOps& user_ctx(void* ctx) noexcept {
        raw_.user_ctx = ctx;
        return *this;
    }

    SlotWorkspaceOps& init(init_fn_t fn) noexcept {
        raw_.init = reinterpret_cast<raw_init_fn_t>(fn);
        return *this;
    }

    SlotWorkspaceOps& destroy(destroy_fn_t fn) noexcept {
        raw_.destroy = reinterpret_cast<raw_destroy_fn_t>(fn);
        return *this;
    }

    SlotWorkspaceOps& on_task_enter(task_hook_fn_t fn) noexcept {
        raw_.on_task_enter = reinterpret_cast<raw_task_hook_fn_t>(fn);
        return *this;
    }

    SlotWorkspaceOps& on_task_leave(task_hook_fn_t fn) noexcept {
        raw_.on_task_leave = reinterpret_cast<raw_task_hook_fn_t>(fn);
        return *this;
    }

    /// Raw C pointer setters: caller guarantees callback is noexcept.
    SlotWorkspaceOps& init_raw(raw_init_fn_t fn) noexcept {
        raw_.init = fn;
        return *this;
    }

    SlotWorkspaceOps& destroy_raw(raw_destroy_fn_t fn) noexcept {
        raw_.destroy = fn;
        return *this;
    }

    SlotWorkspaceOps& on_task_enter_raw(raw_task_hook_fn_t fn) noexcept {
        raw_.on_task_enter = fn;
        return *this;
    }

    SlotWorkspaceOps& on_task_leave_raw(raw_task_hook_fn_t fn) noexcept {
        raw_.on_task_leave = fn;
        return *this;
    }

    [[nodiscard]] const slc_slot_workspace_ops_t* raw() const noexcept { return &raw_; }
    [[nodiscard]] slc_slot_workspace_ops_t* raw() noexcept { return &raw_; }

private:
    slc_slot_workspace_ops_t raw_{};
};

/**
 * Non-template wrapper for slc_lane_ops_t (SLUICE_1.0).
 * Reserved non-template name for Phase 2 static factory extension.
 */
class LaneOps {
public:
    using init_permit_fn_t = slc_err_t (*)(uint32_t permit_id, void* user_ctx, void** out_permit_ctx) noexcept;
    using destroy_permit_fn_t = void (*)(uint32_t permit_id, void* user_ctx, void* permit_ctx) noexcept;

    using raw_init_permit_fn_t = slc_err_t (*)(uint32_t permit_id, void* user_ctx, void** out_permit_ctx);
    using raw_destroy_permit_fn_t = void (*)(uint32_t permit_id, void* user_ctx, void* permit_ctx);

    LaneOps() noexcept {
        const slc_err_t rc = slc_lane_ops_init(&raw_, sizeof(raw_));
        assert(rc == SLC_OK && "slc_lane_ops_init failed");
        (void)rc;
    }

    [[nodiscard]] Status reset() noexcept {
        return status_from_raw(slc_lane_ops_init(&raw_, sizeof(raw_)));
    }

    LaneOps& type_tag(uint64_t tag) noexcept {
        raw_.type_tag = tag;
        return *this;
    }

    LaneOps& user_ctx(void* ctx) noexcept {
        raw_.user_ctx = ctx;
        return *this;
    }

    LaneOps& init_permit(init_permit_fn_t fn) noexcept {
        raw_.init_permit = reinterpret_cast<raw_init_permit_fn_t>(fn);
        return *this;
    }

    LaneOps& destroy_permit(destroy_permit_fn_t fn) noexcept {
        raw_.destroy_permit = reinterpret_cast<raw_destroy_permit_fn_t>(fn);
        return *this;
    }

    /// Raw C pointer setters: caller guarantees callback is noexcept.
    LaneOps& init_permit_raw(raw_init_permit_fn_t fn) noexcept {
        raw_.init_permit = fn;
        return *this;
    }

    LaneOps& destroy_permit_raw(raw_destroy_permit_fn_t fn) noexcept {
        raw_.destroy_permit = fn;
        return *this;
    }

    [[nodiscard]] const slc_lane_ops_t* raw() const noexcept { return &raw_; }
    [[nodiscard]] slc_lane_ops_t* raw() noexcept { return &raw_; }

private:
    slc_lane_ops_t raw_{};
};

/**
 * Value-initialized latency histogram snapshot wrapper (0 C calls on construction).
 */
class LatencyHist {
public:
    LatencyHist() noexcept {
        std::memset(&raw_, 0, sizeof(raw_));
        raw_.struct_size = static_cast<uint32_t>(sizeof(raw_));
        raw_.abi_version = SLC_LATENCY_HIST_ABI_VERSION;
    }

    [[nodiscard]] uint32_t abi_version() const noexcept { return raw_.abi_version; }
    [[nodiscard]] uint64_t total_samples() const noexcept { return raw_.total_samples; }
    [[nodiscard]] uint64_t sum_us() const noexcept { return raw_.sum_us; }
    [[nodiscard]] uint64_t max_us() const noexcept { return raw_.max_us; }

    [[nodiscard]] Span<const uint64_t, kLatencyBuckets> buckets() const noexcept {
        return Span<const uint64_t, kLatencyBuckets>(raw_.buckets, kLatencyBuckets);
    }

    [[nodiscard]] uint64_t bucket(std::size_t idx) const noexcept {
        return (idx < kLatencyBuckets) ? raw_.buckets[idx] : 0u;
    }

    [[nodiscard]] const slc_latency_hist_t* raw() const noexcept { return &raw_; }
    [[nodiscard]] slc_latency_hist_t* raw() noexcept { return &raw_; }

private:
    slc_latency_hist_t raw_{};
};

} // namespace cxx
} // namespace sluice

#endif // SLUICE_CXX_CONFIG_HPP
