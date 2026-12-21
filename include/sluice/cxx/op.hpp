#ifndef SLUICE_CXX_OP_HPP
#define SLUICE_CXX_OP_HPP

#include <sluice/cxx/types.hpp>

#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <new>
#include <type_traits>
#include <utility>

namespace sluice {
namespace cxx {

class ByteGate;
class GateRef;
class ResourceLane;
class LaneRef;
class TokenLaneRef;
class Engine;
class TaskGroup;

template <typename Fn, std::size_t Capacity, std::size_t Alignment>
inline constexpr bool is_storable_work_callable_v =
    is_nothrow_work_callable_v<Fn> &&
    std::is_nothrow_constructible_v<std::decay_t<Fn>, Fn&&> &&
    (sizeof(std::decay_t<Fn>) <= Capacity) &&
    (alignof(std::decay_t<Fn>) <= Alignment);

namespace detail {

template <typename DecayFn>
[[nodiscard]] constexpr slc_priority_t effective_work_priority(
    Priority prio, PriorityFlags flags) noexcept {
    if constexpr (is_nothrow_nullary_work_v<DecayFn>) {
        return to_raw_priority(prio, flags | PriorityFlags::scoped_slot);
    } else {
        return to_raw_priority(prio, flags);
    }
}

template <typename DecayFn>
inline void dispatch_work_callable(DecayFn& fn, uint32_t slot_id, void* slot_ws) noexcept {
    if constexpr (is_nothrow_nullary_work_v<DecayFn>) {
        (void)slot_id;
        (void)slot_ws;
        fn();
    } else {
        fn(static_cast<uint32_t&&>(slot_id), static_cast<void*>(slot_ws));
    }
}

} // namespace detail

/**
 * Non-movable pinned inline storage (invariant 256B across Debug and Release) for zero-malloc async Gate/Lane ops.
 * External Retirement Protocol (see sluice_c.h L0 Storage Lifetime Contract):
 * 1. Stop issuing new OpHandle::cancel() calls.
 * 2. Confirm completion callback has entered OR the corresponding CQ event has been drained
 *    (neither ResourceLane leaf_fn nor CompletionQueue wake_fn is a retirement point).
 * 3. Wait for all already-entered concurrent OpHandle::cancel() calls to return.
 * 4. Retire/reuse only after real inter-thread synchronization happens-after steps 1-3.
 */
class OpStorage {
public:
    OpStorage() noexcept = default;
    OpStorage(const OpStorage&) = delete;
    OpStorage& operator=(const OpStorage&) = delete;
    OpStorage(OpStorage&&) = delete;
    OpStorage& operator=(OpStorage&&) = delete;
    ~OpStorage() noexcept = default;

    [[nodiscard]] slc_op_storage_t* raw() noexcept { return &raw_; }
    [[nodiscard]] const slc_op_storage_t* raw() const noexcept { return &raw_; }

private:
    slc_op_storage_t raw_{};
};

static_assert(sizeof(OpStorage) == 256u, "OpStorage must always be 256 bytes");
static_assert(alignof(OpStorage) >= 8u, "OpStorage must be at least 8-byte aligned");

/**
 * Separate checked OpStorage wrapper with invariant layout across Debug and Release.
 * Diagnostic guard only: caller must still satisfy the external retirement protocol
 * (with real inter-thread synchronization) before calling mark_retired() or destroying.
 */
class CheckedOpStorage {
public:
    CheckedOpStorage() noexcept = default;
    CheckedOpStorage(const CheckedOpStorage&) = delete;
    CheckedOpStorage& operator=(const CheckedOpStorage&) = delete;
    CheckedOpStorage(CheckedOpStorage&&) = delete;
    CheckedOpStorage& operator=(CheckedOpStorage&&) = delete;

    ~CheckedOpStorage() noexcept {
        if (in_flight_.load(std::memory_order_acquire) != 0u) {
            detail::fatal_dtor_error("CheckedOpStorage", Error::busy);
        }
    }

    void mark_retired() noexcept {
        in_flight_.store(0u, std::memory_order_release);
    }

    [[nodiscard]] bool is_in_flight() const noexcept {
        return in_flight_.load(std::memory_order_acquire) != 0u;
    }

    [[nodiscard]] OpStorage& storage() noexcept { return storage_; }
    [[nodiscard]] const OpStorage& storage() const noexcept { return storage_; }
    [[nodiscard]] slc_op_storage_t* raw() noexcept { return storage_.raw(); }
    [[nodiscard]] const slc_op_storage_t* raw() const noexcept { return storage_.raw(); }

private:
    friend class ByteGate;
    friend class GateRef;
    friend class ResourceLane;
    friend class LaneRef;
    friend class TokenLaneRef;

    void debug_arm() noexcept {
        const uint8_t prev = in_flight_.exchange(1u, std::memory_order_acq_rel);
        assert(prev == 0u && "CheckedOpStorage reused while still in-flight");
        if (prev != 0u) {
            detail::fatal_dtor_error("CheckedOpStorage::reuse", Error::busy);
        }
    }

    void debug_disarm() noexcept {
        in_flight_.store(0u, std::memory_order_release);
    }

    OpStorage storage_{};
    std::atomic<uint8_t> in_flight_{0u};
};

/**
 * 8-byte trivially copyable non-owning handle to an in-flight async operation (no generation tag).
 * Note: cancel() may invoke the completion callback inline on the calling thread; a callback
 * must never wait for its own cancel() call to return, and callers must prevent stale reuse
 * before external retirement completes.
 */
class OpHandle {
public:
    constexpr OpHandle() noexcept = default;
    constexpr OpHandle(std::nullptr_t) noexcept {}

    [[nodiscard]] static constexpr OpHandle from_native(slc_op_t h) noexcept {
        return OpHandle(h);
    }

    [[nodiscard]] constexpr slc_op_t native_handle() const noexcept { return handle_; }
    [[nodiscard]] constexpr bool valid() const noexcept { return handle_ != nullptr; }
    [[nodiscard]] constexpr explicit operator bool() const noexcept { return handle_ != nullptr; }

    bool cancel() const noexcept {
        return slc_op_cancel(handle_);
    }

private:
    constexpr explicit OpHandle(slc_op_t h) noexcept : handle_(h) {}

    slc_op_t handle_ = nullptr;
};

[[nodiscard]] constexpr bool operator==(OpHandle lhs, OpHandle rhs) noexcept {
    return lhs.native_handle() == rhs.native_handle();
}

[[nodiscard]] constexpr bool operator!=(OpHandle lhs, OpHandle rhs) noexcept {
    return !(lhs == rhs);
}

static_assert(sizeof(OpHandle) == sizeof(slc_op_t), "OpHandle must be pointer-sized");
static_assert(std::is_trivially_copyable_v<OpHandle>, "OpHandle must be trivially copyable");

/**
 * Non-copyable, non-movable pinned inline intrusive task node (128B, align >= 8) for
 * zero-malloc Engine::post_node* / TaskGroup::submit_node* (SLUICE_1.4).
 *
 * Retirement & Failure Contract (mirrors sluice_c.h):
 * - On successful submission, the node storage itself is retired when a worker dequeues the task
 *   (before fn or destroy_ctx runs) and is reusable without re-initializing.
 * - Receiving Error::busy (or any negative error) NEVER proves an earlier submission of the same
 *   node has retired; observe retirement ONLY via worker entry into fn/destroy_ctx or a later
 *   synchronized completion point.
 * - task_ctx / InPlaceTask / InPlaceTaskStorage must remain alive until fn and destroy_ctx finish.
 */
class TaskNode {
public:
    TaskNode() noexcept {
        const slc_err_t rc = slc_task_node_init(&raw_, sizeof(raw_));
        assert(rc == SLC_OK && "slc_task_node_init failed");
        (void)rc;
    }

    TaskNode(const TaskNode&) = delete;
    TaskNode& operator=(const TaskNode&) = delete;
    TaskNode(TaskNode&&) = delete;
    TaskNode& operator=(TaskNode&&) = delete;
    ~TaskNode() noexcept = default;

    [[nodiscard]] slc_task_node_t* raw() noexcept { return &raw_; }
    [[nodiscard]] const slc_task_node_t* raw() const noexcept { return &raw_; }

private:
    slc_task_node_t raw_{};
};

static_assert(sizeof(TaskNode) == 128u, "TaskNode must always be 128 bytes");
static_assert(alignof(TaskNode) >= 8u, "TaskNode must be at least 8-byte aligned");

/**
 * Typed zero-allocation pinned task slot (Empty / Ready / InFlight / Busy-emplacing).
 */
template <typename Fn>
class InPlaceTask {
    static_assert(!std::is_reference_v<Fn> && !std::is_const_v<Fn> && !std::is_volatile_v<Fn>,
                  "InPlaceTask<Fn> requires an unqualified object type Fn");
    static_assert(is_nothrow_work_callable_v<Fn>,
                  "InPlaceTask<Fn> requires a noexcept work callable returning void");
    static_assert(std::is_nothrow_destructible_v<Fn>,
                  "InPlaceTask<Fn> requires Fn to be nothrow destructible");

    static constexpr uint8_t kEmpty = 0u;
    static constexpr uint8_t kReady = 1u;
    static constexpr uint8_t kInFlight = 2u;
    static constexpr uint8_t kBusy = 3u;

public:
    InPlaceTask() noexcept = default;

    template <typename... Args,
              std::enable_if_t<
                  !(sizeof...(Args) == 1 &&
                    std::disjunction_v<std::is_same<std::decay_t<Args>, InPlaceTask>...>) &&
                  std::is_nothrow_constructible_v<Fn, Args&&...>,
                  int> = 0>
    explicit InPlaceTask(Args&&... args) noexcept {
        ::new (static_cast<void*>(storage_)) Fn(std::forward<Args>(args)...);
        state_.store(kReady, std::memory_order_release);
    }

    InPlaceTask(const InPlaceTask&) = delete;
    InPlaceTask& operator=(const InPlaceTask&) = delete;
    InPlaceTask(InPlaceTask&&) = delete;
    InPlaceTask& operator=(InPlaceTask&&) = delete;

    ~InPlaceTask() noexcept {
        const uint8_t s = state_.load(std::memory_order_acquire);
        if (s == kReady) {
            std::launder(reinterpret_cast<Fn*>(storage_))->~Fn();
            state_.store(kEmpty, std::memory_order_relaxed);
        } else if (s == kInFlight || s == kBusy) {
            detail::fatal_dtor_error("InPlaceTask", Error::busy);
        }
    }

    template <typename... Args>
    [[nodiscard]] Status emplace(Args&&... args) noexcept {
        static_assert(std::is_nothrow_constructible_v<Fn, Args&&...>,
                      "InPlaceTask::emplace requires Fn to be nothrow constructible from Args");
        uint8_t cur = state_.load(std::memory_order_acquire);
        for (;;) {
            if (cur == kInFlight || cur == kBusy) {
                return Error::busy;
            }
            if (state_.compare_exchange_weak(
                    cur, kBusy, std::memory_order_acq_rel, std::memory_order_acquire)) {
                break;
            }
        }
        if (cur == kReady) {
            std::launder(reinterpret_cast<Fn*>(storage_))->~Fn();
        }
        ::new (static_cast<void*>(storage_)) Fn(std::forward<Args>(args)...);
        state_.store(kReady, std::memory_order_release);
        return Status::ok();
    }

    [[nodiscard]] bool is_in_flight() const noexcept {
        return state_.load(std::memory_order_acquire) == kInFlight;
    }

    [[nodiscard]] bool is_ready() const noexcept {
        return state_.load(std::memory_order_acquire) == kReady;
    }

    [[nodiscard]] bool is_retired() const noexcept {
        return state_.load(std::memory_order_acquire) == kEmpty;
    }

private:
    friend class Engine;
    friend class TaskGroup;

    static void trampoline_invoke(uint32_t slot_id, void* slot_ws, void* task_ctx) noexcept {
        auto* self = static_cast<InPlaceTask*>(task_ctx);
        Fn* fn = std::launder(reinterpret_cast<Fn*>(self->storage_));
        detail::dispatch_work_callable(*fn, slot_id, slot_ws);
    }

    static void trampoline_destroy(void* task_ctx) noexcept {
        auto* self = static_cast<InPlaceTask*>(task_ctx);
        std::launder(reinterpret_cast<Fn*>(self->storage_))->~Fn();
        self->state_.store(kEmpty, std::memory_order_release);
    }

    template <typename SubmitFn>
    [[nodiscard]] Status dispatch_with(Priority prio, PriorityFlags flags, SubmitFn&& submit_fn) noexcept {
        uint8_t expected = kReady;
        if (!state_.compare_exchange_strong(
                expected, kInFlight, std::memory_order_acq_rel, std::memory_order_acquire)) {
            return (expected == kEmpty) ? Error::invalid_arg : Error::busy;
        }
        const slc_priority_t raw_prio = detail::effective_work_priority<Fn>(prio, flags);
        const slc_err_t rc = submit_fn(
            raw_prio, &InPlaceTask::trampoline_invoke, this, &InPlaceTask::trampoline_destroy);
        if (rc < 0) {
            state_.store(kReady, std::memory_order_release);
            return from_raw_error(rc);
        }
        return Status::ok();
    }

    alignas(Fn) unsigned char storage_[sizeof(Fn)]{};
    std::atomic<uint8_t> state_{kEmpty};
};

template <typename Fn>
InPlaceTask(Fn) -> InPlaceTask<std::decay_t<Fn>>;

/**
 * Type-erased inline pinned slot (Empty / InFlight) for zero-allocation unnamed lambdas.
 */
template <std::size_t Capacity = 64u, std::size_t Alignment = alignof(std::max_align_t)>
class InPlaceTaskStorage {
    static constexpr uint8_t kEmpty = 0u;
    static constexpr uint8_t kInFlight = 1u;

public:
    static constexpr std::size_t capacity = Capacity;
    static constexpr std::size_t alignment = Alignment;

    InPlaceTaskStorage() noexcept = default;
    InPlaceTaskStorage(const InPlaceTaskStorage&) = delete;
    InPlaceTaskStorage& operator=(const InPlaceTaskStorage&) = delete;
    InPlaceTaskStorage(InPlaceTaskStorage&&) = delete;
    InPlaceTaskStorage& operator=(InPlaceTaskStorage&&) = delete;

    ~InPlaceTaskStorage() noexcept {
        if (state_.load(std::memory_order_acquire) != kEmpty) {
            detail::fatal_dtor_error("InPlaceTaskStorage", Error::busy);
        }
    }

    [[nodiscard]] bool is_in_flight() const noexcept {
        return state_.load(std::memory_order_acquire) == kInFlight;
    }

    [[nodiscard]] bool is_retired() const noexcept {
        return state_.load(std::memory_order_acquire) == kEmpty;
    }

private:
    friend class Engine;
    friend class TaskGroup;

    template <typename DecayFn>
    static void trampoline_invoke(uint32_t slot_id, void* slot_ws, void* task_ctx) noexcept {
        auto* self = static_cast<InPlaceTaskStorage*>(task_ctx);
        DecayFn* fn = std::launder(reinterpret_cast<DecayFn*>(self->storage_));
        detail::dispatch_work_callable(*fn, slot_id, slot_ws);
    }

    template <typename DecayFn>
    static void trampoline_destroy(void* task_ctx) noexcept {
        auto* self = static_cast<InPlaceTaskStorage*>(task_ctx);
        std::launder(reinterpret_cast<DecayFn*>(self->storage_))->~DecayFn();
        self->state_.store(kEmpty, std::memory_order_release);
    }

    template <typename Fn, typename SubmitFn>
    [[nodiscard]] Status dispatch_with(
        Priority prio, PriorityFlags flags, Fn&& fn, SubmitFn&& submit_fn) noexcept {
        using DecayFn = std::decay_t<Fn>;
        static_assert(is_nothrow_work_callable_v<Fn>,
                      "InPlaceTaskStorage callable must be noexcept and return void");
        static_assert(std::is_nothrow_constructible_v<DecayFn, Fn&&>,
                      "InPlaceTaskStorage callable must be nothrow constructible");
        static_assert(sizeof(DecayFn) <= Capacity,
                      "Callable size exceeds InPlaceTaskStorage Capacity");
        static_assert(alignof(DecayFn) <= Alignment,
                      "Callable alignment exceeds InPlaceTaskStorage Alignment");

        uint8_t expected = kEmpty;
        if (!state_.compare_exchange_strong(
                expected, kInFlight, std::memory_order_acq_rel, std::memory_order_acquire)) {
            return Error::busy;
        }
        ::new (static_cast<void*>(storage_)) DecayFn(std::forward<Fn>(fn));
        const slc_priority_t raw_prio = detail::effective_work_priority<DecayFn>(prio, flags);
        const slc_err_t rc = submit_fn(
            raw_prio,
            &InPlaceTaskStorage::template trampoline_invoke<DecayFn>,
            this,
            &InPlaceTaskStorage::template trampoline_destroy<DecayFn>);
        if (rc < 0) {
            std::launder(reinterpret_cast<DecayFn*>(storage_))->~DecayFn();
            state_.store(kEmpty, std::memory_order_release);
            return from_raw_error(rc);
        }
        return Status::ok();
    }

    alignas(Alignment) unsigned char storage_[Capacity]{};
    std::atomic<uint8_t> state_{kEmpty};
};

} // namespace cxx
} // namespace sluice

#endif // SLUICE_CXX_OP_HPP
