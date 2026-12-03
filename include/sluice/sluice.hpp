#ifndef SLUICE_SLUICE_HPP
#define SLUICE_SLUICE_HPP

#include <sluice/sluice_c.h>

#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <memory>
#include <new>
#include <type_traits>
#include <utility>

namespace sluice {

class EngineOptions {
public:
    EngineOptions() noexcept {
        (void)slc_engine_options_init(&raw_, sizeof(raw_));
    }

    EngineOptions& compute_threads(uint32_t n) noexcept {
        raw_.compute_threads = n;
        return *this;
    }

    EngineOptions& worker_stack_bytes(size_t bytes) noexcept {
        raw_.worker_stack_bytes = bytes;
        return *this;
    }

    EngineOptions& fast_slow_weight_ratio(uint32_t ratio) noexcept {
        raw_.fast_slow_weight_ratio = ratio;
        return *this;
    }

    EngineOptions& aging_threshold_seq(uint32_t seq) noexcept {
        raw_.aging_threshold_seq = seq;
        return *this;
    }

    EngineOptions& pin_cpus(const int32_t* cpu_ids, uint32_t count) noexcept {
        raw_.pin_cpu_ids = cpu_ids;
        raw_.pin_cpu_count = count;
        return *this;
    }

    EngineOptions& workspace_ops(const slc_slot_workspace_ops_t* ops) noexcept {
        raw_.workspace_ops = ops;
        return *this;
    }

    const slc_engine_options_t* raw() const noexcept { return &raw_; }
    slc_engine_options_t* raw() noexcept { return &raw_; }

private:
    slc_engine_options_t raw_{};
};

/*
 * RAII wrapper for slc_engine_t.
 * - Immediate precondition rejections on close() / slc_engine_destroy() (SLC_ERR_SELF_DESTROY from a
 *   same-engine worker thread, or immediate SLC_ERR_BUSY while child handles are open) do NOT set the
 *   closing state; the handle stays valid and normal posts remain accepted.
 * - Quiesce-timeout SLC_ERR_BUSY (after preconditions pass) leaves the engine in the closing state
 *   (new plain posts and slc_engine_track_op_begin rejected; once tracked_ops_ == 0, all new posts
 *   including completion-drain posts are rejected) and keeps the handle valid until a subsequent close() succeeds.
 * - Move-assignment preserves both handles if closing the old handle fails.
 * - Destructor asserts close success in non-NDEBUG builds.
 */
class Engine {
public:
    Engine() noexcept = default;
    explicit Engine(slc_engine_t h) noexcept : handle_(h) {}

    Engine(const Engine&) = delete;
    Engine& operator=(const Engine&) = delete;

    Engine(Engine&& other) noexcept : handle_(other.handle_) {
        other.handle_ = nullptr;
    }

    Engine& operator=(Engine&& other) noexcept {
        if (this != &other) {
            if (handle_ != nullptr) {
                slc_err_t rc = slc_engine_destroy(handle_, 5000);
                if (rc != SLC_OK) {
                    return *this;
                }
                handle_ = nullptr;
            }
            handle_ = other.handle_;
            other.handle_ = nullptr;
        }
        return *this;
    }

    /*
     * Precondition: Engine MUST be destroyed on a normal (non-worker, non-callback, non-timer)
     * thread after all child handles are destroyed (or callers should invoke explicit close()
     * to destroy the engine, or release() to transfer handle ownership). Violating this
     * precondition in Release builds fails fast via std::abort() rather than silently leaking
     * the handle.
     * Note: slc_engine_destroy() performs context/children checks before entering closing state,
     * so we do not call slc_engine_request_close() beforehand.
     */
    ~Engine() noexcept {
        if (handle_ != nullptr) {
            const slc_err_t rc = slc_engine_destroy(handle_, 5000);
            assert((rc == SLC_OK || rc == SLC_ERR_FORK_POISONED) &&
                   "Failed to destroy Sluice Engine in destructor");
            if (rc != SLC_OK && rc != SLC_ERR_FORK_POISONED) {
                std::abort();
            }
            handle_ = nullptr;
        }
    }

    [[nodiscard]] static slc_err_t create(const EngineOptions& opts, Engine& out) noexcept {
        if (out.handle_ != nullptr) {
            return SLC_ERR_BUSY;
        }
        slc_engine_t h = nullptr;
        slc_err_t rc = slc_engine_create(opts.raw(), &h);
        if (rc == SLC_OK) {
            out.handle_ = h;
        }
        return rc;
    }

    [[nodiscard]] static slc_err_t create(Engine& out) noexcept {
        EngineOptions opts;
        return create(opts, out);
    }

    [[nodiscard]] slc_err_t request_close() noexcept {
        if (handle_ == nullptr) {
            return SLC_OK;
        }
        return slc_engine_request_close(handle_);
    }

    [[nodiscard]] slc_err_t close(uint64_t quiesce_timeout_ms = 5000) noexcept {
        if (handle_ == nullptr) {
            return SLC_OK;
        }
        slc_err_t rc = slc_engine_destroy(handle_, quiesce_timeout_ms);
        if (rc == SLC_OK) {
            handle_ = nullptr;
        }
        return rc;
    }

    [[nodiscard]] slc_err_t post(slc_priority_t prio, slc_lane_class_t lane_cls,
                                   slc_work_fn_t fn, void* task_ctx,
                                   void (*destroy_ctx)(void*)) noexcept {
        return slc_engine_post(handle_, prio, lane_cls, fn, task_ctx, destroy_ctx);
    }

    template <typename Fn>
    [[nodiscard]] slc_err_t post(slc_priority_t prio, slc_lane_class_t lane_cls, Fn&& fn) noexcept {
        using DecayFn = typename std::decay<Fn>::type;
        struct Box {
            DecayFn fn;
        };
        Box* box = new (std::nothrow) Box{std::forward<Fn>(fn)};
        if (box == nullptr) {
            return SLC_ERR_NO_MEM;
        }
        auto invoke = [](uint32_t /*slot_id*/, void* /*slot_ws*/, void* ctx) noexcept {
            static_cast<Box*>(ctx)->fn();
        };
        auto destroy = [](void* ctx) noexcept {
            delete static_cast<Box*>(ctx);
        };
        const slc_priority_t scoped_prio = static_cast<slc_priority_t>(prio | SLC_PRIO_FLAG_SCOPED_SLOT);
        slc_err_t rc = slc_engine_post(handle_, scoped_prio, lane_cls, invoke, box, destroy);
        if (rc != SLC_OK) {
            delete box;
        }
        return rc;
    }

    uint32_t worker_count() const noexcept {
        return slc_engine_worker_count(handle_);
    }

    bool in_worker_thread() const noexcept {
        return slc_engine_in_worker_thread(handle_);
    }

    [[nodiscard]] slc_err_t stats(slc_engine_stats_t& out) const noexcept {
        out = {};
        out.struct_size = static_cast<uint32_t>(sizeof(out));
        out.abi_version = SLC_ENGINE_STATS_ABI_VERSION;
        return slc_engine_get_stats(handle_, &out);
    }

    bool valid() const noexcept { return handle_ != nullptr; }
    explicit operator bool() const noexcept { return handle_ != nullptr; }
    slc_engine_t native_handle() const noexcept { return handle_; }

    slc_engine_t release() noexcept {
        slc_engine_t tmp = handle_;
        handle_ = nullptr;
        return tmp;
    }

private:
    slc_engine_t handle_ = nullptr;
};

class CqOptions {
public:
    CqOptions() noexcept {
        (void)slc_cq_options_init(&raw_, sizeof(raw_));
    }

    CqOptions& wake_fn(slc_cq_wake_fn_t fn, void* ctx = nullptr) noexcept {
        raw_.wake_fn = fn;
        raw_.wake_ctx = ctx;
        return *this;
    }

    CqOptions& flags(uint32_t f) noexcept {
        raw_.flags = f;
        return *this;
    }

    const slc_cq_options_t* raw() const noexcept { return &raw_; }
    slc_cq_options_t* raw() noexcept { return &raw_; }

private:
    slc_cq_options_t raw_{};
};

class CqNode {
public:
    CqNode() noexcept {
        (void)slc_cq_node_init(&raw_, sizeof(raw_));
    }

    CqNode(const CqNode&) = delete;
    CqNode& operator=(const CqNode&) = delete;
    CqNode(CqNode&&) = delete;
    CqNode& operator=(CqNode&&) = delete;

    slc_cq_node_t* raw() noexcept { return &raw_; }
    const slc_cq_node_t* raw() const noexcept { return &raw_; }

private:
    slc_cq_node_t raw_{};
};

class CompletionQueue {
public:
    CompletionQueue() noexcept = default;
    explicit CompletionQueue(slc_cq_t h) noexcept : handle_(h) {}

    CompletionQueue(const CompletionQueue&) = delete;
    CompletionQueue& operator=(const CompletionQueue&) = delete;

    CompletionQueue(CompletionQueue&& other) noexcept : handle_(other.handle_) {
        other.handle_ = nullptr;
    }

    CompletionQueue& operator=(CompletionQueue&& other) noexcept {
        if (this != &other) {
            if (handle_ != nullptr) {
                slc_err_t rc = destroy();
                if (rc != SLC_OK) {
                    return *this;
                }
            }
            handle_ = other.handle_;
            other.handle_ = nullptr;
        }
        return *this;
    }

    /*
     * Precondition: CompletionQueue MUST be destroyed on a normal (non-worker, non-callback,
     * non-timer) thread after all bound pending operations/events are drained (or callers should
     * invoke explicit destroy() / release() to transfer ownership). Violating this precondition
     * in Release builds fails fast via std::abort() rather than silently leaking the CQ handle
     * and any granted Gate leases queued inside it.
     */
    ~CompletionQueue() noexcept {
        if (handle_ != nullptr) {
            const slc_err_t rc = slc_cq_destroy(handle_);
            assert((rc == SLC_OK || rc == SLC_ERR_FORK_POISONED) &&
                   "Failed to destroy Sluice CompletionQueue in destructor");
            if (rc != SLC_OK && rc != SLC_ERR_FORK_POISONED) {
                std::abort();
            }
            handle_ = nullptr;
        }
    }

    [[nodiscard]] static slc_err_t create(const CqOptions& opts, CompletionQueue& out) noexcept {
        if (out.handle_ != nullptr) {
            return SLC_ERR_BUSY;
        }
        slc_cq_t h = nullptr;
        slc_err_t rc = slc_cq_create(opts.raw(), &h);
        if (rc == SLC_OK) {
            out.handle_ = h;
        }
        return rc;
    }

    [[nodiscard]] static slc_err_t create(CompletionQueue& out) noexcept {
        if (out.handle_ != nullptr) {
            return SLC_ERR_BUSY;
        }
        slc_cq_t h = nullptr;
        slc_err_t rc = slc_cq_create(nullptr, &h);
        if (rc == SLC_OK) {
            out.handle_ = h;
        }
        return rc;
    }

    [[nodiscard]] slc_err_t post(slc_cq_node_t* node, void* user_ctx,
                                 uint64_t user_tag, slc_err_t op_ec = SLC_OK) noexcept {
        return slc_cq_post(handle_, node, user_ctx, user_tag, op_ec);
    }

    [[nodiscard]] slc_err_t post(CqNode& node, void* user_ctx,
                                 uint64_t user_tag, slc_err_t op_ec = SLC_OK) noexcept {
        return slc_cq_post(handle_, node.raw(), user_ctx, user_tag, op_ec);
    }

    size_t drain(slc_cq_event_t* out_events, size_t max_events,
                 uint32_t* out_flags = nullptr) noexcept {
        return slc_cq_drain(handle_, out_events, max_events, out_flags);
    }

    [[nodiscard]] slc_err_t close() noexcept {
        if (handle_ == nullptr) {
            return SLC_OK;
        }
        return slc_cq_close(handle_);
    }

    [[nodiscard]] slc_err_t destroy() noexcept {
        if (handle_ == nullptr) {
            return SLC_OK;
        }
        slc_err_t rc = slc_cq_destroy(handle_);
        if (rc == SLC_OK) {
            handle_ = nullptr;
        }
        return rc;
    }

    slc_cq_t native_handle() const noexcept { return handle_; }
    explicit operator bool() const noexcept { return handle_ != nullptr; }

    slc_cq_t release() noexcept {
        slc_cq_t tmp = handle_;
        handle_ = nullptr;
        return tmp;
    }

private:
    slc_cq_t handle_ = nullptr;
};

class OpAttrs {
public:
    OpAttrs() noexcept {
        (void)slc_op_attrs_init(&raw_, sizeof(raw_));
    }

    OpAttrs& priority_key(uint64_t key) noexcept {
        raw_.priority_key = key;
        return *this;
    }

    OpAttrs& queue_deadline_ms(uint64_t ms) noexcept {
        raw_.queue_deadline_ms = ms;
        return *this;
    }

    OpAttrs& cq(slc_cq_t c) noexcept {
        raw_.cq_or_null = c;
        return *this;
    }

    OpAttrs& cq(CompletionQueue& c) noexcept {
        raw_.cq_or_null = c.native_handle();
        return *this;
    }

    OpAttrs& user_tag(uint64_t tag) noexcept {
        raw_.user_tag = tag;
        return *this;
    }

    const slc_op_attrs_t* raw() const noexcept { return &raw_; }
    slc_op_attrs_t* raw() noexcept { return &raw_; }

private:
    slc_op_attrs_t raw_{};
};

class GateOptions {
public:
    GateOptions() noexcept {
        (void)slc_gate_options_init(&raw_, sizeof(raw_));
    }

    GateOptions& total_bytes(int64_t bytes) noexcept {
        raw_.total_bytes = bytes;
        return *this;
    }

    GateOptions& fast_reserve_bytes(int64_t bytes) noexcept {
        raw_.fast_reserve_bytes = bytes;
        return *this;
    }

    GateOptions& clamp_oversized(bool clamp) noexcept {
        raw_.clamp_oversized = clamp ? 1u : 0u;
        return *this;
    }

    GateOptions& max_waiters_total(uint32_t n) noexcept {
        raw_.max_waiters_total = n;
        return *this;
    }

    GateOptions& max_waiters_slow(uint32_t n) noexcept {
        raw_.max_waiters_slow = n;
        return *this;
    }

    GateOptions& deadline_mode(uint32_t mode) noexcept {
        raw_.deadline_mode = mode;
        return *this;
    }

    GateOptions& max_queued_bytes(int64_t bytes) noexcept {
        raw_.max_queued_bytes = bytes;
        return *this;
    }

    GateOptions& flags(uint32_t f) noexcept {
        raw_.flags = f;
        return *this;
    }

    const slc_gate_options_t* raw() const noexcept { return &raw_; }
    slc_gate_options_t* raw() noexcept { return &raw_; }

private:
    slc_gate_options_t raw_{};
};

class LaneOptions {
public:
    LaneOptions() noexcept {
        (void)slc_lane_options_init(&raw_, sizeof(raw_));
    }

    LaneOptions& capacity_k(uint32_t k) noexcept {
        raw_.capacity_k = k;
        return *this;
    }

    LaneOptions& fast_reserve_k(uint32_t k) noexcept {
        raw_.fast_reserve_k = k;
        return *this;
    }

    LaneOptions& ops(const slc_lane_ops_t* lane_ops) noexcept {
        raw_.ops = lane_ops;
        return *this;
    }

    LaneOptions& max_waiters_total(uint32_t n) noexcept {
        raw_.max_waiters_total = n;
        return *this;
    }

    LaneOptions& max_waiters_slow(uint32_t n) noexcept {
        raw_.max_waiters_slow = n;
        return *this;
    }

    LaneOptions& deadline_mode(uint32_t mode) noexcept {
        raw_.deadline_mode = mode;
        return *this;
    }

    LaneOptions& flags(uint32_t f) noexcept {
        raw_.flags = f;
        return *this;
    }

    const slc_lane_options_t* raw() const noexcept { return &raw_; }
    slc_lane_options_t* raw() noexcept { return &raw_; }

private:
    slc_lane_options_t raw_{};
};

class LatencyHist {
public:
    LatencyHist() noexcept {
        raw_.struct_size = static_cast<uint32_t>(sizeof(raw_));
        raw_.abi_version = SLC_LATENCY_HIST_ABI_VERSION;
    }

    slc_latency_hist_t* raw() noexcept { return &raw_; }
    const slc_latency_hist_t* raw() const noexcept { return &raw_; }

    uint64_t total_samples() const noexcept { return raw_.total_samples; }
    uint64_t sum_us() const noexcept { return raw_.sum_us; }
    uint64_t max_us() const noexcept { return raw_.max_us; }
    uint64_t bucket(size_t idx) const noexcept {
        return (idx < SLC_LATENCY_BUCKETS) ? raw_.buckets[idx] : 0u;
    }

private:
    slc_latency_hist_t raw_{};
};

class LeaseGuard {
public:
    LeaseGuard() noexcept = default;
    LeaseGuard(slc_gate_t gate, slc_lease_token_t token) noexcept
        : gate_(gate), token_(token) {}

    LeaseGuard(const LeaseGuard&) = delete;
    LeaseGuard& operator=(const LeaseGuard&) = delete;

    LeaseGuard(LeaseGuard&& other) noexcept
        : gate_(other.gate_), token_(other.token_) {
        other.gate_ = nullptr;
        other.token_ = 0;
    }

    LeaseGuard& operator=(LeaseGuard&& other) noexcept {
        if (this != &other) {
            reset();
            gate_ = other.gate_;
            token_ = other.token_;
            other.gate_ = nullptr;
            other.token_ = 0;
        }
        return *this;
    }

    ~LeaseGuard() noexcept {
        reset();
    }

    void reset() noexcept {
        if (gate_ != nullptr && token_ != 0) {
            (void)slc_gate_release(gate_, token_);
            token_ = 0;
            gate_ = nullptr;
        }
    }

    [[nodiscard]] slc_err_t shrink(int64_t new_bytes) noexcept {
        if (gate_ == nullptr || token_ == 0) {
            return SLC_ERR_INVALID_ARG;
        }
        return slc_gate_shrink_lease(gate_, token_, new_bytes);
    }

    slc_lease_token_t release() noexcept {
        slc_lease_token_t tok = token_;
        token_ = 0;
        gate_ = nullptr;
        return tok;
    }

    slc_gate_t gate() const noexcept { return gate_; }
    slc_lease_token_t token() const noexcept { return token_; }
    explicit operator bool() const noexcept { return gate_ != nullptr && token_ != 0; }

private:
    slc_gate_t gate_ = nullptr;
    slc_lease_token_t token_ = 0;
};

/*
 * RAII wrapper for slc_gate_t.
 * Move-assignment preserves both handles if close() fails; destructor asserts in non-NDEBUG builds.
 */
class ByteGate {
public:
    ByteGate() noexcept = default;
    explicit ByteGate(slc_gate_t h) noexcept : handle_(h) {}

    ByteGate(const ByteGate&) = delete;
    ByteGate& operator=(const ByteGate&) = delete;

    ByteGate(ByteGate&& other) noexcept : handle_(other.handle_) {
        other.handle_ = nullptr;
    }

    ByteGate& operator=(ByteGate&& other) noexcept {
        if (this != &other) {
            if (handle_ != nullptr) {
                slc_err_t rc = close();
                if (rc != SLC_OK) {
                    return *this;
                }
            }
            handle_ = other.handle_;
            other.handle_ = nullptr;
        }
        return *this;
    }

    /*
     * Precondition: ByteGate MUST be closed/destroyed on a normal (non-worker, non-callback,
     * non-timer) thread once idle (or moved / release()'d to a normal thread). Violating this
     * precondition in Release builds fails fast via std::abort() rather than silently dropping
     * the handle and permanently pinning the parent Engine's live_children_ count.
     */
    ~ByteGate() noexcept {
        if (handle_ != nullptr) {
            const slc_err_t rc = close();
            assert((rc == SLC_OK || rc == SLC_ERR_FORK_POISONED) &&
                   "Failed to close Sluice ByteGate in destructor");
            if (rc != SLC_OK && rc != SLC_ERR_FORK_POISONED) {
                std::abort();
            }
            handle_ = nullptr;
        }
    }

    slc_gate_t release() noexcept {
        slc_gate_t h = handle_;
        handle_ = nullptr;
        return h;
    }

    [[nodiscard]] static slc_err_t create(Engine& eng, int64_t total_bytes, int64_t fast_reserve_bytes,
                                            bool clamp_oversized, ByteGate& out) noexcept {
        if (out.handle_ != nullptr) {
            return SLC_ERR_BUSY;
        }
        slc_gate_t h = nullptr;
        slc_err_t rc = slc_gate_create(eng.native_handle(), total_bytes, fast_reserve_bytes,
                                       clamp_oversized, &h);
        if (rc == SLC_OK) {
            out.handle_ = h;
        }
        return rc;
    }

    [[nodiscard]] static slc_err_t create_ex(Engine& eng, const GateOptions& opts,
                                             ByteGate& out) noexcept {
        if (out.handle_ != nullptr) {
            return SLC_ERR_BUSY;
        }
        slc_gate_t h = nullptr;
        slc_err_t rc = slc_gate_create_ex(eng.native_handle(), opts.raw(), &h);
        if (rc == SLC_OK) {
            out.handle_ = h;
        }
        return rc;
    }

    [[nodiscard]] slc_err_t acquire_async_ex(slc_group_t grp_or_null, uint32_t ordinal,
                                             slc_lane_class_t cls, int64_t est_bytes,
                                             const slc_op_attrs_t* attrs_or_null,
                                             slc_op_storage_t* storage,
                                             slc_gate_complete_fn_t cb_or_null, void* cb_or_cq_ctx,
                                             slc_lease_token_t* out_lease_if_ok,
                                             slc_op_t* out_op) noexcept {
        return slc_gate_acquire_async_ex(handle_, grp_or_null, ordinal, cls, est_bytes,
                                         attrs_or_null, storage, cb_or_null, cb_or_cq_ctx,
                                         out_lease_if_ok, out_op);
    }

    [[nodiscard]] slc_err_t close() noexcept {
        if (handle_ == nullptr) {
            return SLC_OK;
        }
        slc_err_t rc = slc_gate_destroy(handle_);
        if (rc == SLC_OK) {
            handle_ = nullptr;
        }
        return rc;
    }

    slc_gate_t native_handle() const noexcept { return handle_; }
    explicit operator bool() const noexcept { return handle_ != nullptr; }

    [[nodiscard]] slc_err_t stats(slc_gate_stats_t& out) const noexcept {
        out = {};
        out.struct_size = static_cast<uint32_t>(sizeof(out));
        out.abi_version = SLC_GATE_STATS_ABI_VERSION;
        return slc_gate_get_stats(handle_, &out);
    }

    [[nodiscard]] slc_err_t latency(slc_latency_hist_t& out_wait) const noexcept {
        out_wait = {};
        out_wait.struct_size = static_cast<uint32_t>(sizeof(out_wait));
        out_wait.abi_version = SLC_LATENCY_HIST_ABI_VERSION;
        return slc_gate_get_latency(handle_, &out_wait);
    }

private:
    slc_gate_t handle_ = nullptr;
};

/*
 * RAII wrapper for slc_lane_t.
 * Move-assignment preserves both handles if close() fails; destructor asserts in non-NDEBUG builds.
 */
class ResourceLane {
public:
    ResourceLane() noexcept = default;
    explicit ResourceLane(slc_lane_t h) noexcept : handle_(h) {}

    ResourceLane(const ResourceLane&) = delete;
    ResourceLane& operator=(const ResourceLane&) = delete;

    ResourceLane(ResourceLane&& other) noexcept : handle_(other.handle_) {
        other.handle_ = nullptr;
    }

    ResourceLane& operator=(ResourceLane&& other) noexcept {
        if (this != &other) {
            if (handle_ != nullptr) {
                slc_err_t rc = close();
                if (rc != SLC_OK) {
                    return *this;
                }
            }
            handle_ = other.handle_;
            other.handle_ = nullptr;
        }
        return *this;
    }

    /*
     * Precondition: ResourceLane MUST be closed/destroyed on a normal (non-worker, non-callback,
     * non-timer) thread once idle (or moved / release()'d to a normal thread). Violating this
     * precondition in Release builds fails fast via std::abort() rather than silently dropping
     * the handle and permanently pinning the parent Engine's live_children_ count.
     */
    ~ResourceLane() noexcept {
        if (handle_ != nullptr) {
            const slc_err_t rc = close();
            assert((rc == SLC_OK || rc == SLC_ERR_FORK_POISONED) &&
                   "Failed to close Sluice ResourceLane in destructor");
            if (rc != SLC_OK && rc != SLC_ERR_FORK_POISONED) {
                std::abort();
            }
            handle_ = nullptr;
        }
    }

    slc_lane_t release() noexcept {
        slc_lane_t h = handle_;
        handle_ = nullptr;
        return h;
    }

    [[nodiscard]] static slc_err_t create(Engine& eng, uint32_t capacity_k, uint32_t fast_reserve_k,
                                            const slc_lane_ops_t* ops, ResourceLane& out) noexcept {
        if (out.handle_ != nullptr) {
            return SLC_ERR_BUSY;
        }
        slc_lane_t h = nullptr;
        slc_err_t rc = slc_lane_create(eng.native_handle(), capacity_k, fast_reserve_k, ops, &h);
        if (rc == SLC_OK) {
            out.handle_ = h;
        }
        return rc;
    }

    [[nodiscard]] static slc_err_t create_ex(Engine& eng, const LaneOptions& opts,
                                             ResourceLane& out) noexcept {
        if (out.handle_ != nullptr) {
            return SLC_ERR_BUSY;
        }
        slc_lane_t h = nullptr;
        slc_err_t rc = slc_lane_create_ex(eng.native_handle(), opts.raw(), &h);
        if (rc == SLC_OK) {
            out.handle_ = h;
        }
        return rc;
    }

    [[nodiscard]] slc_err_t close() noexcept {
        if (handle_ == nullptr) {
            return SLC_OK;
        }
        slc_err_t rc = slc_lane_destroy(handle_);
        if (rc == SLC_OK) {
            handle_ = nullptr;
        }
        return rc;
    }

    slc_lane_t native_handle() const noexcept { return handle_; }
    explicit operator bool() const noexcept { return handle_ != nullptr; }

    [[nodiscard]] slc_err_t run_sync(slc_group_t grp_or_null, uint32_t ordinal,
                                     slc_lane_class_t cls, slc_lane_leaf_fn_t leaf_fn,
                                     void* leaf_ctx, slc_err_t* out_leaf_rc) noexcept {
        return slc_lane_run_sync(handle_, grp_or_null, ordinal, cls, leaf_fn, leaf_ctx, out_leaf_rc);
    }

    [[nodiscard]] slc_err_t run_async(slc_group_t grp_or_null, uint32_t ordinal,
                                      slc_lane_class_t cls, slc_op_storage_t* storage,
                                      slc_lane_leaf_fn_t leaf_fn, void* leaf_ctx,
                                      slc_lane_done_fn_t done_cb, void* done_ctx,
                                      slc_err_t* out_leaf_rc_if_ok, slc_op_t* out_op) noexcept {
        return slc_lane_run_async(handle_, grp_or_null, ordinal, cls, storage, leaf_fn, leaf_ctx,
                                  done_cb, done_ctx, out_leaf_rc_if_ok, out_op);
    }

    [[nodiscard]] slc_err_t run_sync_prio(slc_group_t grp_or_null, uint32_t ordinal,
                                          slc_lane_class_t cls, uint64_t priority_key,
                                          slc_lane_leaf_fn_t leaf_fn, void* leaf_ctx,
                                          slc_err_t* out_leaf_rc) noexcept {
        return slc_lane_run_sync_prio(handle_, grp_or_null, ordinal, cls, priority_key,
                                      leaf_fn, leaf_ctx, out_leaf_rc);
    }

    [[nodiscard]] slc_err_t run_async_prio(slc_group_t grp_or_null, uint32_t ordinal,
                                           slc_lane_class_t cls, uint64_t priority_key,
                                           slc_op_storage_t* storage, slc_lane_leaf_fn_t leaf_fn,
                                           void* leaf_ctx, slc_lane_done_fn_t done_cb,
                                           void* done_ctx, slc_err_t* out_leaf_rc_if_ok,
                                           slc_op_t* out_op) noexcept {
        return slc_lane_run_async_prio(handle_, grp_or_null, ordinal, cls, priority_key, storage,
                                       leaf_fn, leaf_ctx, done_cb, done_ctx, out_leaf_rc_if_ok,
                                       out_op);
    }

    [[nodiscard]] slc_err_t run_async_ex(slc_group_t grp_or_null, uint32_t ordinal,
                                         slc_lane_class_t cls, const slc_op_attrs_t* attrs_or_null,
                                         slc_op_storage_t* storage, slc_lane_leaf_fn_t leaf_fn,
                                         void* leaf_ctx, slc_lane_done_fn_t done_cb_or_null,
                                         void* done_or_cq_ctx, slc_err_t* out_leaf_rc_if_ok,
                                         slc_op_t* out_op) noexcept {
        return slc_lane_run_async_ex(handle_, grp_or_null, ordinal, cls, attrs_or_null, storage,
                                     leaf_fn, leaf_ctx, done_cb_or_null, done_or_cq_ctx,
                                     out_leaf_rc_if_ok, out_op);
    }

    [[nodiscard]] slc_err_t stats(slc_lane_stats_t& out) const noexcept {
        out = {};
        out.struct_size = static_cast<uint32_t>(sizeof(out));
        out.abi_version = SLC_LANE_STATS_ABI_VERSION;
        return slc_lane_get_stats(handle_, &out);
    }

    [[nodiscard]] slc_err_t latency(slc_latency_hist_t* out_wait,
                                    slc_latency_hist_t* out_exec) const noexcept {
        if (out_wait != nullptr) {
            *out_wait = {};
            out_wait->struct_size = static_cast<uint32_t>(sizeof(*out_wait));
            out_wait->abi_version = SLC_LATENCY_HIST_ABI_VERSION;
        }
        if (out_exec != nullptr) {
            *out_exec = {};
            out_exec->struct_size = static_cast<uint32_t>(sizeof(*out_exec));
            out_exec->abi_version = SLC_LATENCY_HIST_ABI_VERSION;
        }
        return slc_lane_get_latency(handle_, out_wait, out_exec);
    }

private:
    slc_lane_t handle_ = nullptr;
};

/*
 * RAII wrapper for slc_committer_t.
 * Move-assignment preserves both handles if close() fails; destructor asserts in non-NDEBUG builds.
 */
class OrderedCommitter {
public:
    OrderedCommitter() noexcept = default;
    explicit OrderedCommitter(slc_committer_t h) noexcept : handle_(h) {}

    OrderedCommitter(const OrderedCommitter&) = delete;
    OrderedCommitter& operator=(const OrderedCommitter&) = delete;

    OrderedCommitter(OrderedCommitter&& other) noexcept : handle_(other.handle_) {
        other.handle_ = nullptr;
    }

    OrderedCommitter& operator=(OrderedCommitter&& other) noexcept {
        if (this != &other) {
            if (handle_ != nullptr) {
                slc_err_t rc = close();
                if (rc != SLC_OK) {
                    return *this;
                }
            }
            handle_ = other.handle_;
            other.handle_ = nullptr;
        }
        return *this;
    }

    /*
     * Precondition: OrderedCommitter MUST be closed/destroyed on a normal (non-worker,
     * non-callback, non-timer) thread (or moved / release()'d to a normal thread). Violating
     * this precondition in Release builds fails fast via std::abort() rather than silently
     * dropping the handle and permanently pinning the parent Engine's live_children_ count.
     */
    ~OrderedCommitter() noexcept {
        if (handle_ != nullptr) {
            const slc_err_t rc = close();
            assert((rc == SLC_OK || rc == SLC_ERR_FORK_POISONED) &&
                   "Failed to close Sluice OrderedCommitter in destructor");
            if (rc != SLC_OK && rc != SLC_ERR_FORK_POISONED) {
                std::abort();
            }
            handle_ = nullptr;
        }
    }

    slc_committer_t release() noexcept {
        slc_committer_t h = handle_;
        handle_ = nullptr;
        return h;
    }

    [[nodiscard]] static slc_err_t create(Engine& eng, uint32_t total_items, uint32_t max_reorder_window,
                                            slc_commit_sink_fn_t sink_fn, void (*destroy_artifact)(void*),
                                            void* sink_ctx, OrderedCommitter& out) noexcept {
        if (out.handle_ != nullptr) {
            return SLC_ERR_BUSY;
        }
        slc_committer_t h = nullptr;
        slc_err_t rc = slc_committer_create(eng.native_handle(), total_items, max_reorder_window,
                                            sink_fn, destroy_artifact, sink_ctx, &h);
        if (rc == SLC_OK) {
            out.handle_ = h;
        }
        return rc;
    }

    [[nodiscard]] slc_err_t submit(uint32_t ordinal, void* artifact) noexcept {
        return slc_committer_submit(handle_, ordinal, artifact);
    }

    [[nodiscard]] slc_err_t wait_all(uint32_t* out_err_ord = nullptr, slc_err_t* out_err = nullptr) noexcept {
        return slc_committer_wait_all(handle_, out_err_ord, out_err);
    }

    [[nodiscard]] slc_err_t close() noexcept {
        if (handle_ == nullptr) {
            return SLC_OK;
        }
        slc_err_t rc = slc_committer_destroy(handle_);
        if (rc == SLC_OK) {
            handle_ = nullptr;
        }
        return rc;
    }

    slc_committer_t native_handle() const noexcept { return handle_; }
    explicit operator bool() const noexcept { return handle_ != nullptr; }

    [[nodiscard]] slc_err_t notify_on_done(slc_cq_t cq, slc_cq_node_t* node,
                                           void* user_ctx, uint64_t user_tag) noexcept {
        return slc_committer_notify_on_done(handle_, cq, node, user_ctx, user_tag);
    }

    [[nodiscard]] slc_err_t notify_on_done(CompletionQueue& cq, CqNode& node,
                                           void* user_ctx, uint64_t user_tag) noexcept {
        return slc_committer_notify_on_done(handle_, cq.native_handle(), node.raw(),
                                            user_ctx, user_tag);
    }

    [[nodiscard]] slc_err_t stats(slc_committer_stats_t& out) const noexcept {
        out = {};
        out.struct_size = static_cast<uint32_t>(sizeof(out));
        out.abi_version = SLC_COMMITTER_STATS_ABI_VERSION;
        return slc_committer_get_stats(handle_, &out);
    }

private:
    slc_committer_t handle_ = nullptr;
};

/*
 * RAII wrapper for slc_group_t.
 * - TaskGroup MUST be closed/destroyed on a normal (non-worker, non-callback, non-timer)
 *   thread (or moved / release()'d to a normal thread); calling close/destroy from any worker
 *   thread or Sluice callback returns SLC_ERR_WOULD_DEADLOCK.
 * - Move-assignment preserves both handles if close() fails; destructor fails fast via
 *   std::abort() in Release if close() fails (other than SLC_ERR_FORK_POISONED).
 */
class TaskGroup {
public:
    TaskGroup() noexcept = default;
    explicit TaskGroup(slc_group_t h) noexcept : handle_(h) {}

    TaskGroup(const TaskGroup&) = delete;
    TaskGroup& operator=(const TaskGroup&) = delete;

    TaskGroup(TaskGroup&& other) noexcept : handle_(other.handle_) {
        other.handle_ = nullptr;
    }

    TaskGroup& operator=(TaskGroup&& other) noexcept {
        if (this != &other) {
            if (handle_ != nullptr) {
                slc_err_t rc = close();
                if (rc != SLC_OK) {
                    return *this;
                }
            }
            handle_ = other.handle_;
            other.handle_ = nullptr;
        }
        return *this;
    }

    ~TaskGroup() noexcept {
        if (handle_ != nullptr) {
            const slc_err_t rc = close();
            assert((rc == SLC_OK || rc == SLC_ERR_FORK_POISONED) &&
                   "Failed to close Sluice TaskGroup in destructor");
            if (rc != SLC_OK && rc != SLC_ERR_FORK_POISONED) {
                std::abort();
            }
            handle_ = nullptr;
        }
    }

    slc_group_t release() noexcept {
        slc_group_t h = handle_;
        handle_ = nullptr;
        return h;
    }

    [[nodiscard]] static slc_err_t create(Engine& eng, slc_lane_class_t cls, uint64_t soft_deadline_ms,
                                            TaskGroup& out) noexcept {
        if (out.handle_ != nullptr) {
            return SLC_ERR_BUSY;
        }
        slc_group_t h = nullptr;
        slc_err_t rc = slc_group_create(eng.native_handle(), cls, soft_deadline_ms, &h);
        if (rc == SLC_OK) {
            out.handle_ = h;
        }
        return rc;
    }

    [[nodiscard]] slc_err_t submit(uint32_t ordinal, slc_priority_t prio,
                                     slc_work_fn_t fn, void* task_ctx,
                                     void (*destroy_ctx)(void*)) noexcept {
        return slc_group_submit(handle_, ordinal, prio, nullptr, 0, fn, task_ctx, destroy_ctx);
    }

    [[nodiscard]] slc_err_t submit(uint32_t ordinal, slc_priority_t prio,
                                     LeaseGuard& lease_to_release,
                                     slc_work_fn_t fn, void* task_ctx,
                                     void (*destroy_ctx)(void*)) noexcept {
        slc_gate_t g = lease_to_release.gate();
        slc_lease_token_t tok = lease_to_release.token();
        slc_err_t rc = slc_group_submit(handle_, ordinal, prio, g, tok, fn, task_ctx, destroy_ctx);
        if (rc == SLC_OK || rc == SLC_PENDING) {
            (void)lease_to_release.release();
        }
        return rc;
    }

    template <typename Fn>
    [[nodiscard]] slc_err_t submit(uint32_t ordinal, slc_priority_t prio, Fn&& fn) noexcept {
        using DecayFn = typename std::decay<Fn>::type;
        struct Box {
            DecayFn fn;
        };
        Box* box = new (std::nothrow) Box{std::forward<Fn>(fn)};
        if (box == nullptr) {
            return SLC_ERR_NO_MEM;
        }
        auto invoke = [](uint32_t /*slot_id*/, void* /*slot_ws*/, void* ctx) noexcept {
            static_cast<Box*>(ctx)->fn();
        };
        auto destroy = [](void* ctx) noexcept {
            delete static_cast<Box*>(ctx);
        };
        const slc_priority_t scoped_prio = static_cast<slc_priority_t>(prio | SLC_PRIO_FLAG_SCOPED_SLOT);
        slc_err_t rc = slc_group_submit(handle_, ordinal, scoped_prio, nullptr, 0, invoke, box, destroy);
        if (rc != SLC_OK && rc != SLC_PENDING) {
            delete box;
        }
        return rc;
    }

    [[nodiscard]] slc_err_t seal() noexcept {
        return slc_group_seal(handle_);
    }

    [[nodiscard]] slc_err_t wait_sync(slc_caller_poll_fn_t poll_or_null = nullptr,
                                        void* poll_ctx = nullptr) noexcept {
        return slc_group_wait_sync(handle_, poll_or_null, poll_ctx);
    }

    [[nodiscard]] slc_err_t request_cancel(uint32_t from_ordinal, slc_err_t reason) noexcept {
        return slc_group_request_cancel(handle_, from_ordinal, reason);
    }

    [[nodiscard]] slc_err_t report_error(uint32_t failing_ordinal, slc_err_t err) noexcept {
        return slc_group_report_error(handle_, failing_ordinal, err);
    }

    [[nodiscard]] slc_err_t min_error(uint32_t* out_ord, slc_err_t* out_err) const noexcept {
        return slc_group_min_error(handle_, out_ord, out_err);
    }

    [[nodiscard]] slc_err_t close() noexcept {
        if (handle_ == nullptr) {
            return SLC_OK;
        }
        slc_err_t rc = slc_group_destroy(handle_);
        if (rc == SLC_OK) {
            handle_ = nullptr;
        }
        return rc;
    }

    slc_group_t native_handle() const noexcept { return handle_; }
    explicit operator bool() const noexcept { return handle_ != nullptr; }

    [[nodiscard]] slc_err_t notify_on_drained(slc_cq_t cq, slc_cq_node_t* node,
                                              void* user_ctx, uint64_t user_tag) noexcept {
        return slc_group_notify_on_drained(handle_, cq, node, user_ctx, user_tag);
    }

    [[nodiscard]] slc_err_t notify_on_drained(CompletionQueue& cq, CqNode& node,
                                              void* user_ctx, uint64_t user_tag) noexcept {
        return slc_group_notify_on_drained(handle_, cq.native_handle(), node.raw(),
                                           user_ctx, user_tag);
    }

    [[nodiscard]] slc_err_t stats(slc_group_stats_t& out) const noexcept {
        out = {};
        out.struct_size = static_cast<uint32_t>(sizeof(out));
        out.abi_version = SLC_GROUP_STATS_ABI_VERSION;
        return slc_group_get_stats(handle_, &out);
    }

private:
    slc_group_t handle_ = nullptr;
};

namespace detail {

class SlotBorrowGuard {
public:
    explicit SlotBorrowGuard(slc_engine_t eng) noexcept : eng_(eng) {}
    SlotBorrowGuard(const SlotBorrowGuard&) = delete;
    SlotBorrowGuard& operator=(const SlotBorrowGuard&) = delete;
    ~SlotBorrowGuard() noexcept {
        if (eng_ != nullptr) {
            (void)slc_slot_unborrow(eng_);
        }
    }

private:
    slc_engine_t eng_;
};

} // namespace detail

template <typename T, typename = void>
struct slot_type_tag {
    static constexpr uint64_t value = 0;
};

/*
 * Dynamic scoped borrow of the current worker thread's WorkerSlot.
 * Enforces runtime type_tag check, engine isolation, and ASan region unpoison/poison
 * around the borrow scope (not a compile-time borrow checker).
 */
template <typename T, typename Fn>
[[nodiscard]] slc_err_t with_current_slot(slc_engine_t engine, uint64_t expected_type_tag, Fn&& fn) noexcept {
    static_assert(std::is_nothrow_invocable<Fn&, uint32_t, T&>::value,
                  "with_current_slot callback must be noexcept invocable with (uint32_t, T&)");
    static_assert(std::is_void<typename std::invoke_result<Fn&, uint32_t, T&>::type>::value,
                  "with_current_slot callback must return void");
    if (expected_type_tag == 0) {
        return SLC_ERR_INVALID_ARG;
    }
    uint32_t slot_id = 0;
    void* ws = nullptr;
    slc_err_t rc = slc_slot_borrow(engine, expected_type_tag, &slot_id, &ws);
    if (rc != SLC_OK) {
        return rc;
    }
    detail::SlotBorrowGuard guard(engine);
    if (ws == nullptr) {
        return SLC_ERR_INTERNAL;
    }
    fn(slot_id, *static_cast<T*>(ws));
    return SLC_OK;
}

template <typename T, typename Fn>
[[nodiscard]] slc_err_t with_current_slot(Engine& engine, uint64_t expected_type_tag, Fn&& fn) noexcept {
    return with_current_slot<T>(engine.native_handle(), expected_type_tag, std::forward<Fn>(fn));
}

template <typename T, typename Fn>
[[nodiscard]] slc_err_t with_current_slot(Engine& engine, Fn&& fn) noexcept {
    static_assert(slot_type_tag<T>::value != 0,
                  "Specialize sluice::slot_type_tag<T>::value (non-zero) or pass expected_type_tag explicitly");
    return with_current_slot<T>(engine.native_handle(), slot_type_tag<T>::value, std::forward<Fn>(fn));
}

} // namespace sluice

#endif // SLUICE_SLUICE_HPP
