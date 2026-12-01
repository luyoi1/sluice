#ifndef SLUICE_SLUICE_HPP
#define SLUICE_SLUICE_HPP

#include <sluice/sluice_c.h>

#include <cassert>
#include <cstddef>
#include <cstdint>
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

    ~Engine() noexcept {
        if (handle_ != nullptr) {
            (void)slc_engine_request_close(handle_);
            const slc_err_t rc = slc_engine_destroy(handle_, 5000);
            assert(rc == SLC_OK && "Failed to destroy Sluice Engine in destructor");
            (void)rc;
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
        out.abi_version = SLC_STATS_ABI_VERSION;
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

    ~ByteGate() noexcept {
        if (handle_ != nullptr) {
            const slc_err_t rc = close();
            assert(rc == SLC_OK && "Failed to close Sluice ByteGate in destructor");
            (void)rc;
            handle_ = nullptr;
        }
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
        out.abi_version = SLC_STATS_ABI_VERSION;
        return slc_gate_get_stats(handle_, &out);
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

    ~ResourceLane() noexcept {
        if (handle_ != nullptr) {
            const slc_err_t rc = close();
            assert(rc == SLC_OK && "Failed to close Sluice ResourceLane in destructor");
            (void)rc;
            handle_ = nullptr;
        }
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

    [[nodiscard]] slc_err_t stats(slc_lane_stats_t& out) const noexcept {
        out = {};
        out.struct_size = static_cast<uint32_t>(sizeof(out));
        out.abi_version = SLC_STATS_ABI_VERSION;
        return slc_lane_get_stats(handle_, &out);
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

    ~OrderedCommitter() noexcept {
        if (handle_ != nullptr) {
            const slc_err_t rc = close();
            assert(rc == SLC_OK && "Failed to close Sluice OrderedCommitter in destructor");
            (void)rc;
            handle_ = nullptr;
        }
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

    [[nodiscard]] slc_err_t stats(slc_committer_stats_t& out) const noexcept {
        out = {};
        out.struct_size = static_cast<uint32_t>(sizeof(out));
        out.abi_version = SLC_STATS_ABI_VERSION;
        return slc_committer_get_stats(handle_, &out);
    }

private:
    slc_committer_t handle_ = nullptr;
};

/*
 * RAII wrapper for slc_group_t.
 * - A non-drained TaskGroup MUST NOT be closed/destroyed from within a worker thread of the same
 *   Engine (returns SLC_ERR_WOULD_DEADLOCK).
 * - Move-assignment preserves both handles if close() fails; destructor asserts in non-NDEBUG builds.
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
            assert(rc == SLC_OK && "Failed to close Sluice TaskGroup in destructor");
            (void)rc;
            handle_ = nullptr;
        }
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

    [[nodiscard]] slc_err_t stats(slc_group_stats_t& out) const noexcept {
        out = {};
        out.struct_size = static_cast<uint32_t>(sizeof(out));
        out.abi_version = SLC_STATS_ABI_VERSION;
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
