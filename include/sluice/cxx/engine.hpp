#ifndef SLUICE_CXX_ENGINE_HPP
#define SLUICE_CXX_ENGINE_HPP

#include <sluice/cxx/config.hpp>
#include <sluice/cxx/op.hpp>
#include <sluice/cxx/types.hpp>

#include <cassert>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <new>
#include <type_traits>
#include <utility>

namespace sluice {
namespace cxx {

class Engine;

struct EngineStats {
    uint32_t abi_version = 0u;
    uint32_t worker_count = 0u;
    bool closing = false;
    uint64_t active_tasks = 0u;
    uint64_t tracked_ops = 0u;
    uint64_t queued_p0 = 0u;
    uint64_t queued_p1_fast = 0u;
    uint64_t queued_p1_slow = 0u;
    uint64_t queued_p2_fast = 0u;
    uint64_t queued_p2_slow = 0u;
    uint64_t completed_tasks = 0u;
};

#if defined(SLC_ABI_VERSION_1_7)
/// @SLUICE_1.7 Lock-free Engine queue-wait and task-execution latency histograms.
struct EngineLatency {
    LatencyHist queue_wait{};
    LatencyHist exec{};
};
using EngineLatencyStats = EngineLatency;
#endif

/**
 * 8-byte trivially copyable non-owning view of slc_engine_t.
 */
class EngineRef {
public:
    constexpr EngineRef() noexcept = default;
    constexpr EngineRef(std::nullptr_t) noexcept {}

    [[nodiscard]] static constexpr EngineRef from_native(slc_engine_t h) noexcept {
        return EngineRef(h);
    }

    [[nodiscard]] constexpr slc_engine_t native_handle() const noexcept { return handle_; }
    [[nodiscard]] constexpr bool valid() const noexcept { return handle_ != nullptr; }
    [[nodiscard]] constexpr explicit operator bool() const noexcept { return handle_ != nullptr; }

#if defined(SLC_ABI_VERSION_1_7)
    /// @SLUICE_1.7 Lock-free Engine queue-wait and task-execution latency histograms.
    [[nodiscard]] Expected<EngineLatency, Error> latency() const noexcept {
        EngineLatency out{};
        const slc_err_t rc = slc_engine_get_latency(
            handle_, out.queue_wait.raw(), out.exec.raw());
        if (rc != SLC_OK) {
            return from_raw_error(rc);
        }
        return out;
    }

    [[nodiscard]] Expected<LatencyHist, Error> queue_wait_latency() const noexcept {
        LatencyHist out{};
        const slc_err_t rc = slc_engine_get_latency(handle_, out.raw(), nullptr);
        if (rc != SLC_OK) {
            return from_raw_error(rc);
        }
        return out;
    }

    [[nodiscard]] Expected<LatencyHist, Error> exec_latency() const noexcept {
        LatencyHist out{};
        const slc_err_t rc = slc_engine_get_latency(handle_, nullptr, out.raw());
        if (rc != SLC_OK) {
            return from_raw_error(rc);
        }
        return out;
    }
#endif

private:
    constexpr explicit EngineRef(slc_engine_t h) noexcept : handle_(h) {}

    slc_engine_t handle_ = nullptr;
};

[[nodiscard]] constexpr bool operator==(EngineRef lhs, EngineRef rhs) noexcept {
    return lhs.native_handle() == rhs.native_handle();
}

[[nodiscard]] constexpr bool operator!=(EngineRef lhs, EngineRef rhs) noexcept {
    return !(lhs == rhs);
}

static_assert(sizeof(EngineRef) == sizeof(slc_engine_t), "EngineRef must be pointer-sized");
static_assert(std::is_trivially_copyable_v<EngineRef>, "EngineRef must be trivially copyable");

struct BorrowedSlot {
    uint32_t slot_id = 0u;
    void* workspace = nullptr;
};

/**
 * RAII guard for slc_engine_track_op_{begin,clone,end} (SLUICE_1.0).
 */
class TrackedOpGuard {
public:
    constexpr TrackedOpGuard() noexcept = default;

    TrackedOpGuard(const TrackedOpGuard&) = delete;
    TrackedOpGuard& operator=(const TrackedOpGuard&) = delete;

    TrackedOpGuard(TrackedOpGuard&& other) noexcept : eng_(other.eng_) {
        other.eng_ = nullptr;
    }

    TrackedOpGuard& operator=(TrackedOpGuard&& other) noexcept {
        if (this != &other) {
            if (eng_ != nullptr) {
                const slc_err_t rc = slc_engine_track_op_end(eng_);
                if (rc != SLC_OK && rc != SLC_ERR_FORK_POISONED) {
                    detail::fatal_dtor_error("TrackedOpGuard::operator=", from_raw_error(rc));
                }
                eng_ = nullptr;
            }
            eng_ = other.eng_;
            other.eng_ = nullptr;
        }
        return *this;
    }

    ~TrackedOpGuard() noexcept {
        if (eng_ != nullptr) {
            const slc_err_t rc = slc_engine_track_op_end(eng_);
            if (rc != SLC_OK && rc != SLC_ERR_FORK_POISONED) {
                detail::fatal_dtor_error("TrackedOpGuard", from_raw_error(rc));
            }
            eng_ = nullptr;
        }
    }

    [[nodiscard]] static Expected<TrackedOpGuard, Error> begin(slc_engine_t eng) noexcept {
        const slc_err_t rc = slc_engine_track_op_begin(eng);
        if (rc != SLC_OK) {
            return from_raw_error(rc);
        }
        return TrackedOpGuard(eng);
    }

    [[nodiscard]] static Expected<TrackedOpGuard, Error> begin(Engine& eng) noexcept;

    [[nodiscard]] static TrackedOpGuard adopt_native(slc_engine_t eng) noexcept {
        return TrackedOpGuard(eng);
    }

    [[nodiscard]] Expected<TrackedOpGuard, Error> clone() const noexcept {
        const slc_err_t rc = slc_engine_track_op_clone(eng_);
        if (rc != SLC_OK) {
            return from_raw_error(rc);
        }
        return TrackedOpGuard(eng_);
    }

    [[nodiscard]] Status end() noexcept {
        if (eng_ == nullptr) {
            return Status::ok();
        }
        const slc_err_t rc = slc_engine_track_op_end(eng_);
        if (rc == SLC_OK) {
            eng_ = nullptr;
        }
        return status_from_raw(rc);
    }

    [[nodiscard]] Status replace(TrackedOpGuard&& other) noexcept {
        if (this == &other) {
            return Status::ok();
        }
        if (eng_ != nullptr) {
            const Status s = end();
            if (!s) {
                return s;
            }
        }
        eng_ = other.eng_;
        other.eng_ = nullptr;
        return Status::ok();
    }

    [[nodiscard]] bool valid() const noexcept { return eng_ != nullptr; }
    [[nodiscard]] explicit operator bool() const noexcept { return eng_ != nullptr; }
    [[nodiscard]] slc_engine_t native_handle() const noexcept { return eng_; }

    slc_engine_t release() noexcept {
        const slc_engine_t tmp = eng_;
        eng_ = nullptr;
        return tmp;
    }

private:
    constexpr explicit TrackedOpGuard(slc_engine_t eng) noexcept : eng_(eng) {}

    slc_engine_t eng_ = nullptr;
};

static_assert(sizeof(TrackedOpGuard) == sizeof(slc_engine_t),
              "TrackedOpGuard must be pointer-sized");

namespace detail {

class ScopedSlotUnborrow {
public:
    explicit ScopedSlotUnborrow(slc_engine_t eng) noexcept : eng_(eng) {}
    ScopedSlotUnborrow(const ScopedSlotUnborrow&) = delete;
    ScopedSlotUnborrow& operator=(const ScopedSlotUnborrow&) = delete;
    ScopedSlotUnborrow(ScopedSlotUnborrow&&) = delete;
    ScopedSlotUnborrow& operator=(ScopedSlotUnborrow&&) = delete;

    ~ScopedSlotUnborrow() noexcept {
        if (eng_ != nullptr) {
            (void)slc_slot_unborrow(eng_);
        }
    }

private:
    slc_engine_t eng_;
};

template <typename DecayFn>
struct BoxedWorkNode {
    DecayFn fn;

    static void trampoline_invoke(uint32_t slot_id, void* slot_ws, void* ctx) noexcept {
        auto* box = static_cast<BoxedWorkNode*>(ctx);
        detail::dispatch_work_callable(box->fn, slot_id, slot_ws);
    }

    static void trampoline_destroy(void* ctx) noexcept {
        delete static_cast<BoxedWorkNode*>(ctx);
    }
};

} // namespace detail

/**
 * RAII owner for slc_engine_t with configurable default close timeout and safe replace().
 */
class Engine {
public:
    static constexpr uint64_t kDefaultCloseTimeoutMs = 5000u;

    Engine() noexcept = default;
    Engine(const Engine&) = delete;
    Engine& operator=(const Engine&) = delete;

    Engine(Engine&& other) noexcept
        : handle_(other.handle_),
          default_close_timeout_ms_(other.default_close_timeout_ms_) {
        other.handle_ = nullptr;
    }

    Engine& operator=(Engine&& other) noexcept {
        if (this != &other) {
            if (handle_ != nullptr) {
                const slc_err_t rc = slc_engine_destroy(handle_, default_close_timeout_ms_);
                if (rc != SLC_OK && rc != SLC_ERR_FORK_POISONED) {
                    detail::fatal_dtor_error("Engine::operator=", from_raw_error(rc));
                }
                handle_ = nullptr;
            }
            handle_ = other.handle_;
            default_close_timeout_ms_ = other.default_close_timeout_ms_;
            other.handle_ = nullptr;
        }
        return *this;
    }

    ~Engine() noexcept {
        if (handle_ != nullptr) {
            const slc_err_t rc = slc_engine_destroy(handle_, default_close_timeout_ms_);
            if (rc != SLC_OK && rc != SLC_ERR_FORK_POISONED) {
                detail::fatal_dtor_error("Engine", from_raw_error(rc));
            }
            handle_ = nullptr;
        }
    }

    [[nodiscard]] static Expected<Engine, Error> create(const EngineConfig& cfg = {}) noexcept {
        slc_engine_options_t raw_opts{};
        const Status st = cfg.to_raw(raw_opts);
        if (!st) {
            return st.error();
        }
        return create_raw(&raw_opts);
    }

    [[nodiscard]] static Expected<Engine, Error> create(
        const EngineConfig& cfg, const SlotWorkspaceOps& ops) noexcept {
        if (cfg.workspace_ops != nullptr) {
            return Error::invalid_arg;
        }
        EngineConfig copy = cfg;
        copy.workspace_ops = ops.raw();
        return create(copy);
    }

    template <typename T, typename Ctx>
    [[nodiscard]] static Expected<Engine, Error> create(
        const EngineConfig& cfg, const TypedSlotWorkspaceOps<T, Ctx>& ops) noexcept {
        return create(cfg, ops.ops());
    }

    [[nodiscard]] static Expected<Engine, Error> create_raw(const slc_engine_options_t* opts) noexcept {
        slc_engine_t h = nullptr;
        const slc_err_t rc = slc_engine_create(opts, &h);
        if (rc != SLC_OK) {
            return from_raw_error(rc);
        }
        return Engine(h);
    }

    [[nodiscard]] static Engine from_native(slc_engine_t h) noexcept {
        return Engine(h);
    }

    void set_default_close_timeout_ms(uint64_t ms) noexcept {
        default_close_timeout_ms_ = ms;
    }

    [[nodiscard]] uint64_t default_close_timeout_ms() const noexcept {
        return default_close_timeout_ms_;
    }

    [[nodiscard]] Status request_close() noexcept {
        if (handle_ == nullptr) {
            return Status::ok();
        }
        return status_from_raw(slc_engine_request_close(handle_));
    }

    [[nodiscard]] Status close() noexcept {
        return close(default_close_timeout_ms_);
    }

    [[nodiscard]] Status close(uint64_t quiesce_timeout_ms) noexcept {
        if (handle_ == nullptr) {
            return Status::ok();
        }
        const slc_err_t rc = slc_engine_destroy(handle_, quiesce_timeout_ms);
        if (rc == SLC_OK) {
            handle_ = nullptr;
        }
        return status_from_raw(rc);
    }

    /// Replaces the owned handle; on failure, preserves ownership of both handles
    /// (does not roll back underlying closing state if quiesce timed out).
    [[nodiscard]] Status replace(Engine&& other) noexcept {
        return replace(std::move(other), default_close_timeout_ms_);
    }

    [[nodiscard]] Status replace(Engine&& other, uint64_t quiesce_timeout_ms) noexcept {
        if (this == &other) {
            return Status::ok();
        }
        if (handle_ != nullptr) {
            const Status st = close(quiesce_timeout_ms);
            if (!st) {
                return st;
            }
        }
        handle_ = other.handle_;
        default_close_timeout_ms_ = other.default_close_timeout_ms_;
        other.handle_ = nullptr;
        return Status::ok();
    }

    [[nodiscard]] uint32_t worker_count() const noexcept {
        return slc_engine_worker_count(handle_);
    }

    [[nodiscard]] bool in_worker_thread() const noexcept {
        return slc_engine_in_worker_thread(handle_);
    }

    [[nodiscard]] Expected<TrackedOpGuard, Error> track_op() noexcept {
        return TrackedOpGuard::begin(handle_);
    }

    [[nodiscard]] Status post_raw(Priority prio,
                                  LaneClass cls,
                                  slc_work_fn_t fn,
                                  void* task_ctx = nullptr,
                                  void (*destroy_ctx)(void*) = nullptr,
                                  PriorityFlags flags = PriorityFlags::none) noexcept {
        return status_from_raw(slc_engine_post(
            handle_,
            to_raw_priority(prio, flags),
            static_cast<slc_lane_class_t>(cls),
            fn,
            task_ctx,
            destroy_ctx));
    }

    /// @SLUICE_1.4 zero-allocation intrusive task posting (available under SLUICE_CXX_FORBID_HEAP_ALLOC).
    [[nodiscard]] Status post_node_raw(TaskNode& node,
                                       Priority prio,
                                       LaneClass cls,
                                       slc_work_fn_t fn,
                                       void* task_ctx = nullptr,
                                       void (*destroy_ctx)(void*) = nullptr,
                                       PriorityFlags flags = PriorityFlags::none) noexcept {
        return status_from_raw(slc_engine_post_node(
            handle_,
            node.raw(),
            to_raw_priority(prio, flags),
            static_cast<slc_lane_class_t>(cls),
            fn,
            task_ctx,
            destroy_ctx));
    }

    template <typename Fn>
    [[nodiscard]] Status post_node(TaskNode& node,
                                   Priority prio,
                                   LaneClass cls,
                                   InPlaceTask<Fn>& task,
                                   PriorityFlags flags = PriorityFlags::none) noexcept {
        return task.dispatch_with(
            prio,
            flags,
            [this, &node, cls](slc_priority_t raw_prio,
                               slc_work_fn_t fn,
                               void* ctx,
                               void (*destroy_fn)(void*)) noexcept -> slc_err_t {
                return slc_engine_post_node(
                    handle_, node.raw(), raw_prio, static_cast<slc_lane_class_t>(cls),
                    fn, ctx, destroy_fn);
            });
    }

    template <std::size_t Cap,
              std::size_t Align,
              typename Fn,
              std::enable_if_t<is_storable_work_callable_v<Fn, Cap, Align>, int> = 0>
#if SLUICE_CXX_HAS_CONCEPTS
        requires NothrowWorkCallable<Fn> &&
                 (sizeof(std::decay_t<Fn>) <= Cap) &&
                 (alignof(std::decay_t<Fn>) <= Align)
#endif
    [[nodiscard]] Status post_node(TaskNode& node,
                                   InPlaceTaskStorage<Cap, Align>& slot,
                                   Priority prio,
                                   LaneClass cls,
                                   Fn&& fn,
                                   PriorityFlags flags = PriorityFlags::none) noexcept {
        return slot.dispatch_with(
            prio,
            flags,
            std::forward<Fn>(fn),
            [this, &node, cls](slc_priority_t raw_prio,
                               slc_work_fn_t invoke_fn,
                               void* ctx,
                               void (*destroy_fn)(void*)) noexcept -> slc_err_t {
                return slc_engine_post_node(
                    handle_, node.raw(), raw_prio, static_cast<slc_lane_class_t>(cls),
                    invoke_fn, ctx, destroy_fn);
            });
    }

    template <typename Fn>
    [[nodiscard]] Status post_in_place(Priority prio,
                                       LaneClass cls,
                                       InPlaceTask<Fn>& task,
                                       PriorityFlags flags = PriorityFlags::none) noexcept {
        return task.dispatch_with(
            prio,
            flags,
            [this, cls](slc_priority_t raw_prio,
                        slc_work_fn_t fn,
                        void* ctx,
                        void (*destroy_fn)(void*)) noexcept -> slc_err_t {
                return slc_engine_post(
                    handle_, raw_prio, static_cast<slc_lane_class_t>(cls), fn, ctx, destroy_fn);
            });
    }

    template <std::size_t Cap,
              std::size_t Align,
              typename Fn,
              std::enable_if_t<is_storable_work_callable_v<Fn, Cap, Align>, int> = 0>
#if SLUICE_CXX_HAS_CONCEPTS
        requires NothrowWorkCallable<Fn> &&
                 (sizeof(std::decay_t<Fn>) <= Cap) &&
                 (alignof(std::decay_t<Fn>) <= Align)
#endif
    [[nodiscard]] Status post_in_place(InPlaceTaskStorage<Cap, Align>& slot,
                                       Priority prio,
                                       LaneClass cls,
                                       Fn&& fn,
                                       PriorityFlags flags = PriorityFlags::none) noexcept {
        return slot.dispatch_with(
            prio,
            flags,
            std::forward<Fn>(fn),
            [this, cls](slc_priority_t raw_prio,
                        slc_work_fn_t invoke_fn,
                        void* ctx,
                        void (*destroy_fn)(void*)) noexcept -> slc_err_t {
                return slc_engine_post(
                    handle_, raw_prio, static_cast<slc_lane_class_t>(cls), invoke_fn, ctx, destroy_fn);
            });
    }

#if SLUICE_CXX_HEAP_ALLOC_FORBIDDEN
    template <typename Fn>
    Status post_boxed(Priority, LaneClass, Fn&&, PriorityFlags = PriorityFlags::none) noexcept = delete;
#else
    template <typename Fn>
#if SLUICE_CXX_HAS_CONCEPTS
        requires NothrowWorkCallable<Fn>
#endif
    [[nodiscard]] Status post_boxed(Priority prio,
                                    LaneClass cls,
                                    Fn&& fn,
                                    PriorityFlags flags = PriorityFlags::none) noexcept {
        using DecayFn = std::decay_t<Fn>;
        static_assert(is_nothrow_work_callable_v<Fn>,
                      "Engine::post_boxed callable must be noexcept and return void");
        static_assert(std::is_nothrow_constructible_v<DecayFn, Fn&&>,
                      "Engine::post_boxed callable must be nothrow constructible");
        using Box = detail::BoxedWorkNode<DecayFn>;
        Box* box = new (std::nothrow) Box{std::forward<Fn>(fn)};
        if (box == nullptr) {
            return Error::no_mem;
        }
        const slc_priority_t raw_prio = detail::effective_work_priority<DecayFn>(prio, flags);
        const slc_err_t rc = slc_engine_post(
            handle_,
            raw_prio,
            static_cast<slc_lane_class_t>(cls),
            &Box::trampoline_invoke,
            box,
            &Box::trampoline_destroy);
        if (rc < 0) {
            delete box;
            return from_raw_error(rc);
        }
        return Status::ok();
    }
#endif

#if defined(SLC_ABI_VERSION_1_9)
    /// @SLUICE_1.9 Batched task submission with amortized lock and wakeup.
    [[nodiscard]] Status post_batch(Span<const slc_engine_batch_item_t> items,
                                    std::size_t& out_submitted) noexcept {
        out_submitted = 0u;
        return status_from_raw(
            slc_engine_post_batch(handle_, items.data(), items.size(), &out_submitted));
    }
#endif

    [[nodiscard]] Expected<BorrowedSlot, Error> borrow_slot_raw(uint64_t expected_type_tag) noexcept {
        BorrowedSlot out{};
        const slc_err_t rc = slc_slot_borrow(handle_, expected_type_tag, &out.slot_id, &out.workspace);
        if (rc != SLC_OK) {
            return from_raw_error(rc);
        }
        return out;
    }

    [[nodiscard]] Status unborrow_slot_raw() noexcept {
        return status_from_raw(slc_slot_unborrow(handle_));
    }

    [[nodiscard]] Expected<EngineStats, Error> stats() const noexcept {
        slc_engine_stats_t raw{};
        raw.struct_size = static_cast<uint32_t>(sizeof(raw));
        raw.abi_version = SLC_ENGINE_STATS_ABI_VERSION;
        const slc_err_t rc = slc_engine_get_stats(handle_, &raw);
        if (rc != SLC_OK) {
            return from_raw_error(rc);
        }
        EngineStats out{};
        out.abi_version = raw.abi_version;
        out.worker_count = raw.worker_count;
        out.closing = raw.closing != 0u;
        out.active_tasks = raw.active_tasks;
        out.tracked_ops = raw.tracked_ops;
        out.queued_p0 = raw.queued_p0;
        out.queued_p1_fast = raw.queued_p1_fast;
        out.queued_p1_slow = raw.queued_p1_slow;
        out.queued_p2_fast = raw.queued_p2_fast;
        out.queued_p2_slow = raw.queued_p2_slow;
        out.completed_tasks = raw.completed_tasks;
        return out;
    }

    /// @SLUICE_1.6 Dynamically updates the TraceRing category bitmask.
    [[nodiscard]] Status set_trace_mask(TraceMask mask) noexcept {
        return status_from_raw(
            slc_engine_set_trace_mask(handle_, static_cast<uint32_t>(mask)));
    }

    /// @SLUICE_1.6 Queries the active TraceRing category bitmask.
    [[nodiscard]] Expected<TraceMask, Error> trace_mask() const noexcept {
        uint32_t raw_mask = 0u;
        const slc_err_t rc = slc_engine_get_trace_mask(handle_, &raw_mask);
        if (rc != SLC_OK) {
            return from_raw_error(rc);
        }
        return static_cast<TraceMask>(raw_mask);
    }

    /// @SLUICE_1.6 Single-consumer lock-free drain of buffered trace events.
    [[nodiscard]] Expected<TraceDrainResult, Error> drain_trace(
        Span<slc_trace_event_t> out) noexcept {
        TraceDrainResult res{};
        uint32_t raw_flags = 0u;
        const slc_err_t rc = slc_engine_drain_trace(
            handle_,
            out.empty() ? nullptr : out.data(),
            out.size(),
            &res.count,
            &res.dropped_total,
            &raw_flags);
        if (rc != SLC_OK) {
            return from_raw_error(rc);
        }
        res.flags = static_cast<TraceDrainFlags>(raw_flags);
        return res;
    }

    /// @SLUICE_1.6 Non-destructive query of TraceRing dropped_total and MORE flag.
    [[nodiscard]] Expected<TraceDrainResult, Error> query_trace_status() const noexcept {
        TraceDrainResult res{};
        uint32_t raw_flags = 0u;
        const slc_err_t rc = slc_engine_drain_trace(
            handle_,
            nullptr,
            0u,
            &res.count,
            &res.dropped_total,
            &raw_flags);
        if (rc != SLC_OK) {
            return from_raw_error(rc);
        }
        res.flags = static_cast<TraceDrainFlags>(raw_flags);
        return res;
    }

    /// @SLUICE_1.6 Zero-allocation single-batch trace drain and filter.
    /// Uses `scratch` as a staging buffer, invokes `on_match(TraceEventView)` for each
    /// matching event, and returns a TraceDrainResult whose `count` is the matched count
    /// (while `dropped_total` and `flags` reflect the underlying ring drain).
    template <typename Fn>
    [[nodiscard]] Expected<TraceDrainResult, Error> drain_trace_filtered(
        Span<slc_trace_event_t> scratch,
        const TraceFilter& filter,
        Fn&& on_match) noexcept {
        static_assert(detail::is_nothrow_invocable_exact_v<void, Fn&, TraceEventView>,
                      "Engine::drain_trace_filtered callback must be noexcept and return void(TraceEventView)");
        auto drained = drain_trace(scratch);
        if (!drained) {
            return drained.error();
        }
        const Span<const slc_trace_event_t> batch(
            drained->count == 0u ? nullptr : scratch.data(), drained->count);
        drained->count = for_each_trace_event(batch, filter, on_match);
        return drained;
    }

#if defined(SLC_ABI_VERSION_1_7)
    /// @SLUICE_1.7 Lock-free Engine queue-wait and task-execution latency histograms.
    [[nodiscard]] Expected<EngineLatency, Error> latency() const noexcept {
        return ref().latency();
    }

    [[nodiscard]] Expected<LatencyHist, Error> queue_wait_latency() const noexcept {
        return ref().queue_wait_latency();
    }

    [[nodiscard]] Expected<LatencyHist, Error> exec_latency() const noexcept {
        return ref().exec_latency();
    }
#endif

    [[nodiscard]] EngineRef ref() const noexcept { return EngineRef::from_native(handle_); }
    [[nodiscard]] operator EngineRef() const noexcept { return ref(); }

    [[nodiscard]] bool valid() const noexcept { return handle_ != nullptr; }
    [[nodiscard]] explicit operator bool() const noexcept { return handle_ != nullptr; }
    [[nodiscard]] slc_engine_t native_handle() const noexcept { return handle_; }

    slc_engine_t release() noexcept {
        const slc_engine_t tmp = handle_;
        handle_ = nullptr;
        return tmp;
    }

private:
    explicit Engine(slc_engine_t h) noexcept : handle_(h) {}

    slc_engine_t handle_ = nullptr;
    uint64_t default_close_timeout_ms_ = kDefaultCloseTimeoutMs;
};

namespace detail {
struct EngineLayoutCheck {
    slc_engine_t handle;
    uint64_t timeout_ms;
};
} // namespace detail

static_assert(sizeof(Engine) == sizeof(detail::EngineLayoutCheck),
              "Engine size must match {slc_engine_t, uint64_t} layout");

inline Expected<TrackedOpGuard, Error> TrackedOpGuard::begin(Engine& eng) noexcept {
    return begin(eng.native_handle());
}

template <typename T, typename Fn>
#if SLUICE_CXX_HAS_CONCEPTS
    requires NothrowSlotCallable<Fn, T>
#endif
[[nodiscard]] inline Status with_current_slot(
    slc_engine_t eng, uint64_t expected_type_tag, Fn&& fn) noexcept {
    static_assert(is_nothrow_slot_callable_v<Fn, T>,
                  "with_current_slot callback must be noexcept and return void or Status");
    if (expected_type_tag == 0u) {
        return Error::invalid_arg;
    }
    uint32_t slot_id = 0u;
    void* ws = nullptr;
    const slc_err_t rc = slc_slot_borrow(eng, expected_type_tag, &slot_id, &ws);
    if (rc != SLC_OK) {
        return from_raw_error(rc);
    }
    detail::ScopedSlotUnborrow guard(eng);
    if (ws == nullptr) {
        return Error::internal;
    }
    if ((reinterpret_cast<std::uintptr_t>(ws) % alignof(T)) != 0u) {
        return Error::type_mismatch;
    }
    if constexpr (detail::is_nothrow_invocable_exact_v<Status, Fn&, uint32_t, T&>) {
        return fn(static_cast<uint32_t&&>(slot_id), *static_cast<T*>(ws));
    } else {
        fn(static_cast<uint32_t&&>(slot_id), *static_cast<T*>(ws));
        return Status::ok();
    }
}

template <typename T, typename Fn>
#if SLUICE_CXX_HAS_CONCEPTS
    requires NothrowSlotCallable<Fn, T>
#endif
[[nodiscard]] inline Status with_current_slot(
    Engine& eng, uint64_t expected_type_tag, Fn&& fn) noexcept {
    return with_current_slot<T>(eng.native_handle(), expected_type_tag, std::forward<Fn>(fn));
}

template <typename T, typename Fn>
#if SLUICE_CXX_HAS_CONCEPTS
    requires NothrowSlotCallable<Fn, T>
#endif
[[nodiscard]] inline Status with_current_slot(Engine& eng, Fn&& fn) noexcept {
    static_assert(slot_type_tag<T>::value != 0u,
                  "Specialize sluice::cxx::slot_type_tag<T>::value (non-zero) or pass expected_type_tag");
    return with_current_slot<T>(eng.native_handle(), slot_type_tag<T>::value, std::forward<Fn>(fn));
}

} // namespace cxx
} // namespace sluice

#endif // SLUICE_CXX_ENGINE_HPP
