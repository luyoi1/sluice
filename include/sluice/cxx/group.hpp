#ifndef SLUICE_CXX_GROUP_HPP
#define SLUICE_CXX_GROUP_HPP

#include <sluice/cxx/cq.hpp>
#include <sluice/cxx/engine.hpp>
#include <sluice/cxx/gate.hpp>
#include <sluice/cxx/op.hpp>

#include <cassert>
#include <cstdint>
#include <memory>
#include <new>
#include <type_traits>
#include <utility>

namespace sluice {
namespace cxx {

struct GroupStats {
    uint32_t abi_version = 0u;
    GroupState state = GroupState::open;
    bool cancel_active = false;
    uint32_t cancel_from_ordinal = 0u;
    bool has_task_err = false;
    uint64_t active_tickets = 0u;
    uint64_t pending_ops = 0u;
    uint64_t submitted_tasks = 0u;
    uint64_t completed_tasks = 0u;
    // SLUICE_1.5 tail extensions (valid when has_v15_details == true)
    bool has_v15_details = false;
    uint64_t reported_error_count = 0u;
    uint64_t skipped_cancelled_tasks = 0u;
    Status min_task_status = Status::ok();
    uint32_t min_task_err_ord = 0u;
    Status first_task_status = Status::ok();
    uint32_t first_task_err_ord = 0u;
    Status term_status = Status::ok();
    uint32_t term_ord = 0u;
};

/**
 * RAII owner for slc_group_t (Open -> Sealed -> Drained structured task group).
 * Note: GroupCore::submit only strips SLC_PRIO_FLAG_SCOPED_SLOT (unlike Engine::post,
 * TaskGroup submissions do not support SLC_PRIO_FLAG_COMPLETION_DRAIN semantics).
 * Destroy requires C exclusive-ownership and non-callback thread preconditions.
 */
class TaskGroup {
public:
    TaskGroup() noexcept = default;
    TaskGroup(const TaskGroup&) = delete;
    TaskGroup& operator=(const TaskGroup&) = delete;

    TaskGroup(TaskGroup&& other) noexcept : handle_(other.handle_) {
        other.handle_ = nullptr;
    }

    TaskGroup& operator=(TaskGroup&& other) noexcept {
        if (this != &other) {
            if (handle_ != nullptr) {
                const slc_err_t rc = slc_group_destroy(handle_);
                if (rc != SLC_OK && rc != SLC_ERR_FORK_POISONED) {
                    detail::fatal_dtor_error("TaskGroup::operator=", from_raw_error(rc));
                }
                handle_ = nullptr;
            }
            handle_ = other.handle_;
            other.handle_ = nullptr;
        }
        return *this;
    }

    ~TaskGroup() noexcept {
        if (handle_ != nullptr) {
            const slc_err_t rc = slc_group_destroy(handle_);
            if (rc != SLC_OK && rc != SLC_ERR_FORK_POISONED) {
                detail::fatal_dtor_error("TaskGroup", from_raw_error(rc));
            }
            handle_ = nullptr;
        }
    }

    [[nodiscard]] static Expected<TaskGroup, Error> create(
        Engine& eng, LaneClass cls, uint64_t soft_deadline_ms = 0u) noexcept {
        slc_group_t h = nullptr;
        const slc_err_t rc = slc_group_create(
            eng.native_handle(), static_cast<slc_lane_class_t>(cls), soft_deadline_ms, &h);
        if (rc != SLC_OK) {
            return from_raw_error(rc);
        }
        return TaskGroup(h);
    }

    [[nodiscard]] static TaskGroup from_native(slc_group_t h) noexcept {
        return TaskGroup(h);
    }

    /// Raw C callback entry: caller guarantees fn and destroy_ctx are noexcept.
    [[nodiscard]] Status submit_raw(uint32_t ordinal,
                                    Priority prio,
                                    slc_work_fn_t fn,
                                    void* task_ctx = nullptr,
                                    void (*destroy_ctx)(void*) = nullptr,
                                    PriorityFlags flags = PriorityFlags::none) noexcept {
        return status_from_raw(slc_group_submit(
            handle_,
            ordinal,
            to_raw_priority(prio, flags),
            nullptr,
            0u,
            fn,
            task_ctx,
            destroy_ctx));
    }

    /// Raw C callback entry with lease release: moves (gate, token) out of lease_to_release
    /// before entering C, and only restores it on negative return (no access on success).
    [[nodiscard]] Status submit_raw(uint32_t ordinal,
                                    Priority prio,
                                    Lease& lease_to_release,
                                    slc_work_fn_t fn,
                                    void* task_ctx = nullptr,
                                    void (*destroy_ctx)(void*) = nullptr,
                                    PriorityFlags flags = PriorityFlags::none) noexcept {
        const slc_gate_t g = lease_to_release.gate();
        const slc_lease_token_t tok = lease_to_release.detach();
        const slc_err_t rc = slc_group_submit(
            handle_,
            ordinal,
            to_raw_priority(prio, flags),
            g,
            tok,
            fn,
            task_ctx,
            destroy_ctx);
        if (rc < 0) {
            lease_to_release = Lease::from_native(g, tok);
        }
        return status_from_raw(rc);
    }

    template <typename Fn>
    [[nodiscard]] Status submit_in_place(uint32_t ordinal,
                                         Priority prio,
                                         InPlaceTask<Fn>& task,
                                         PriorityFlags flags = PriorityFlags::none) noexcept {
        return task.dispatch_with(
            prio,
            flags,
            [this, ordinal](slc_priority_t raw_prio,
                            slc_work_fn_t fn,
                            void* ctx,
                            void (*destroy_fn)(void*)) noexcept -> slc_err_t {
                return slc_group_submit(
                    handle_, ordinal, raw_prio, nullptr, 0u, fn, ctx, destroy_fn);
            });
    }

    template <typename Fn>
    [[nodiscard]] Status submit_in_place(uint32_t ordinal,
                                         Priority prio,
                                         Lease& lease_to_release,
                                         InPlaceTask<Fn>& task,
                                         PriorityFlags flags = PriorityFlags::none) noexcept {
        const slc_gate_t g = lease_to_release.gate();
        const slc_lease_token_t tok = lease_to_release.detach();
        const Status st = task.dispatch_with(
            prio,
            flags,
            [this, ordinal, g, tok](
                slc_priority_t raw_prio,
                slc_work_fn_t fn,
                void* ctx,
                void (*destroy_fn)(void*)) noexcept -> slc_err_t {
                return slc_group_submit(
                    handle_, ordinal, raw_prio, g, tok, fn, ctx, destroy_fn);
            });
        if (!st) {
            lease_to_release = Lease::from_native(g, tok);
        }
        return st;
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
    [[nodiscard]] Status submit_in_place(InPlaceTaskStorage<Cap, Align>& slot,
                                         uint32_t ordinal,
                                         Priority prio,
                                         Fn&& fn,
                                         PriorityFlags flags = PriorityFlags::none) noexcept {
        return slot.dispatch_with(
            prio,
            flags,
            std::forward<Fn>(fn),
            [this, ordinal](slc_priority_t raw_prio,
                            slc_work_fn_t invoke_fn,
                            void* ctx,
                            void (*destroy_fn)(void*)) noexcept -> slc_err_t {
                return slc_group_submit(
                    handle_, ordinal, raw_prio, nullptr, 0u, invoke_fn, ctx, destroy_fn);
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
    [[nodiscard]] Status submit_in_place(InPlaceTaskStorage<Cap, Align>& slot,
                                         uint32_t ordinal,
                                         Priority prio,
                                         Lease& lease_to_release,
                                         Fn&& fn,
                                         PriorityFlags flags = PriorityFlags::none) noexcept {
        const slc_gate_t g = lease_to_release.gate();
        const slc_lease_token_t tok = lease_to_release.detach();
        const Status st = slot.dispatch_with(
            prio,
            flags,
            std::forward<Fn>(fn),
            [this, ordinal, g, tok](
                slc_priority_t raw_prio,
                slc_work_fn_t invoke_fn,
                void* ctx,
                void (*destroy_fn)(void*)) noexcept -> slc_err_t {
                return slc_group_submit(
                    handle_, ordinal, raw_prio, g, tok, invoke_fn, ctx, destroy_fn);
            });
        if (!st) {
            lease_to_release = Lease::from_native(g, tok);
        }
        return st;
    }

    /// @SLUICE_1.4 zero-allocation intrusive TaskGroup submission (available under SLUICE_CXX_FORBID_HEAP_ALLOC).
    [[nodiscard]] Status submit_node_raw(TaskNode& node,
                                         uint32_t ordinal,
                                         Priority prio,
                                         slc_work_fn_t fn,
                                         void* task_ctx = nullptr,
                                         void (*destroy_ctx)(void*) = nullptr,
                                         PriorityFlags flags = PriorityFlags::none) noexcept {
        return status_from_raw(slc_group_submit_node(
            handle_,
            node.raw(),
            ordinal,
            to_raw_priority(prio, flags),
            nullptr,
            0u,
            fn,
            task_ctx,
            destroy_ctx));
    }

    [[nodiscard]] Status submit_node_raw(TaskNode& node,
                                         uint32_t ordinal,
                                         Priority prio,
                                         Lease& lease_to_release,
                                         slc_work_fn_t fn,
                                         void* task_ctx = nullptr,
                                         void (*destroy_ctx)(void*) = nullptr,
                                         PriorityFlags flags = PriorityFlags::none) noexcept {
        const slc_gate_t g = lease_to_release.gate();
        const slc_lease_token_t tok = lease_to_release.detach();
        const slc_err_t rc = slc_group_submit_node(
            handle_,
            node.raw(),
            ordinal,
            to_raw_priority(prio, flags),
            g,
            tok,
            fn,
            task_ctx,
            destroy_ctx);
        if (rc < 0) {
            lease_to_release = Lease::from_native(g, tok);
        }
        return status_from_raw(rc);
    }

    template <typename Fn>
    [[nodiscard]] Status submit_node(TaskNode& node,
                                     uint32_t ordinal,
                                     Priority prio,
                                     InPlaceTask<Fn>& task,
                                     PriorityFlags flags = PriorityFlags::none) noexcept {
        return task.dispatch_with(
            prio,
            flags,
            [this, &node, ordinal](slc_priority_t raw_prio,
                                   slc_work_fn_t fn,
                                   void* ctx,
                                   void (*destroy_fn)(void*)) noexcept -> slc_err_t {
                return slc_group_submit_node(
                    handle_, node.raw(), ordinal, raw_prio, nullptr, 0u, fn, ctx, destroy_fn);
            });
    }

    template <typename Fn>
    [[nodiscard]] Status submit_node(TaskNode& node,
                                     uint32_t ordinal,
                                     Priority prio,
                                     Lease& lease_to_release,
                                     InPlaceTask<Fn>& task,
                                     PriorityFlags flags = PriorityFlags::none) noexcept {
        const slc_gate_t g = lease_to_release.gate();
        const slc_lease_token_t tok = lease_to_release.detach();
        const Status st = task.dispatch_with(
            prio,
            flags,
            [this, &node, ordinal, g, tok](slc_priority_t raw_prio,
                                           slc_work_fn_t fn,
                                           void* ctx,
                                           void (*destroy_fn)(void*)) noexcept -> slc_err_t {
                return slc_group_submit_node(
                    handle_, node.raw(), ordinal, raw_prio, g, tok, fn, ctx, destroy_fn);
            });
        if (!st) {
            lease_to_release = Lease::from_native(g, tok);
        }
        return st;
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
    [[nodiscard]] Status submit_node(TaskNode& node,
                                     InPlaceTaskStorage<Cap, Align>& slot,
                                     uint32_t ordinal,
                                     Priority prio,
                                     Fn&& fn,
                                     PriorityFlags flags = PriorityFlags::none) noexcept {
        return slot.dispatch_with(
            prio,
            flags,
            std::forward<Fn>(fn),
            [this, &node, ordinal](slc_priority_t raw_prio,
                                   slc_work_fn_t invoke_fn,
                                   void* ctx,
                                   void (*destroy_fn)(void*)) noexcept -> slc_err_t {
                return slc_group_submit_node(
                    handle_, node.raw(), ordinal, raw_prio, nullptr, 0u,
                    invoke_fn, ctx, destroy_fn);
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
    [[nodiscard]] Status submit_node(TaskNode& node,
                                     InPlaceTaskStorage<Cap, Align>& slot,
                                     uint32_t ordinal,
                                     Priority prio,
                                     Lease& lease_to_release,
                                     Fn&& fn,
                                     PriorityFlags flags = PriorityFlags::none) noexcept {
        const slc_gate_t g = lease_to_release.gate();
        const slc_lease_token_t tok = lease_to_release.detach();
        const Status st = slot.dispatch_with(
            prio,
            flags,
            std::forward<Fn>(fn),
            [this, &node, ordinal, g, tok](slc_priority_t raw_prio,
                                           slc_work_fn_t invoke_fn,
                                           void* ctx,
                                           void (*destroy_fn)(void*)) noexcept -> slc_err_t {
                return slc_group_submit_node(
                    handle_, node.raw(), ordinal, raw_prio, g, tok,
                    invoke_fn, ctx, destroy_fn);
            });
        if (!st) {
            lease_to_release = Lease::from_native(g, tok);
        }
        return st;
    }

#if SLUICE_CXX_HEAP_ALLOC_FORBIDDEN
    template <typename Fn>
    Status submit_boxed(uint32_t, Priority, Fn&&, PriorityFlags = PriorityFlags::none) noexcept = delete;

    template <typename Fn>
    Status submit_boxed(uint32_t, Priority, Lease&, Fn&&, PriorityFlags = PriorityFlags::none) noexcept = delete;
#else
    template <typename Fn>
#if SLUICE_CXX_HAS_CONCEPTS
        requires NothrowWorkCallable<Fn>
#endif
    [[nodiscard]] Status submit_boxed(uint32_t ordinal,
                                      Priority prio,
                                      Fn&& fn,
                                      PriorityFlags flags = PriorityFlags::none) noexcept {
        return submit_boxed_impl(ordinal, prio, nullptr, std::forward<Fn>(fn), flags);
    }

    template <typename Fn>
#if SLUICE_CXX_HAS_CONCEPTS
        requires NothrowWorkCallable<Fn>
#endif
    [[nodiscard]] Status submit_boxed(uint32_t ordinal,
                                      Priority prio,
                                      Lease& lease_to_release,
                                      Fn&& fn,
                                      PriorityFlags flags = PriorityFlags::none) noexcept {
        return submit_boxed_impl(
            ordinal, prio, &lease_to_release, std::forward<Fn>(fn), flags);
    }
#endif

    [[nodiscard]] Status seal() noexcept {
        return status_from_raw(slc_group_seal(handle_));
    }

    [[nodiscard]] Status wait_sync() noexcept {
        return status_from_raw(slc_group_wait_sync(handle_, nullptr, nullptr));
    }

    /// Raw C callback entry: caller guarantees poll_fn is noexcept.
    [[nodiscard]] Status wait_sync_raw(
        slc_caller_poll_fn_t poll_fn, void* poll_ctx = nullptr) noexcept {
        return status_from_raw(slc_group_wait_sync(handle_, poll_fn, poll_ctx));
    }

    template <typename PollFn>
#if SLUICE_CXX_HAS_CONCEPTS
        requires NothrowPollCallable<PollFn>
#endif
    [[nodiscard]] Status wait_sync(PollFn&& poll_fn) noexcept {
        static_assert(is_nothrow_poll_callable_v<PollFn>,
                      "TaskGroup::wait_sync poll callable must be noexcept and return Status or slc_err_t");
        struct PollBridge {
            PollFn& fn;
        } bridge{poll_fn};
        return wait_sync_raw(&TaskGroup::poll_trampoline<PollBridge, PollFn>, &bridge);
    }

    [[nodiscard]] Status request_cancel(
        uint32_t from_ordinal, Error reason = Error::cancelled) noexcept {
        return status_from_raw(slc_group_request_cancel(handle_, from_ordinal, to_raw(reason)));
    }

    [[nodiscard]] Status report_error(uint32_t failing_ordinal, Error err) noexcept {
        return status_from_raw(slc_group_report_error(handle_, failing_ordinal, to_raw(err)));
    }

    [[nodiscard]] Expected<MinError, Error> min_error() const noexcept {
        return ref().min_error();
    }

    [[nodiscard]] Status notify_on_drained(CompletionQueue& cq,
                                           CqNode& node,
                                           void* user_ctx = nullptr,
                                           uint64_t user_tag = 0u) noexcept {
        return notify_on_drained_raw(cq.ref(), node.raw(), user_ctx, user_tag);
    }

    [[nodiscard]] Status notify_on_drained(CompletionQueue& cq,
                                           CheckedCqNode& node,
                                           void* user_ctx = nullptr,
                                           uint64_t user_tag = 0u) noexcept {
        node.debug_arm();
        const slc_err_t rc = slc_group_notify_on_drained(
            handle_, cq.native_handle(), node.raw(), user_ctx, user_tag);
        if (rc != SLC_OK) {
            node.debug_disarm();
        }
        return status_from_raw(rc);
    }

    [[nodiscard]] Status notify_on_drained_raw(CqRef cq,
                                               slc_cq_node_t* node,
                                               void* user_ctx = nullptr,
                                               uint64_t user_tag = 0u) noexcept {
        return status_from_raw(
            slc_group_notify_on_drained(handle_, cq.native_handle(), node, user_ctx, user_tag));
    }

    [[nodiscard]] Expected<GroupStats, Error> stats() const noexcept {
        slc_group_stats_t raw{};
        raw.struct_size = static_cast<uint32_t>(sizeof(raw));
        raw.abi_version = SLC_GROUP_STATS_ABI_VERSION;
        const slc_err_t rc = slc_group_get_stats(handle_, &raw);
        if (rc != SLC_OK) {
            return from_raw_error(rc);
        }
        GroupStats out{};
        out.abi_version = raw.abi_version;
        out.state = static_cast<GroupState>(raw.state);
        out.cancel_active = raw.cancel_active != 0u;
        out.cancel_from_ordinal = raw.cancel_from_ordinal;
        out.has_task_err = raw.has_task_err != 0u;
        out.active_tickets = raw.active_tickets;
        out.pending_ops = raw.pending_ops;
        out.submitted_tasks = raw.submitted_tasks;
        out.completed_tasks = raw.completed_tasks;
        if (raw.abi_version >= SLC_ABI_VERSION_1_5) {
            out.has_v15_details = true;
            out.reported_error_count = raw.reported_error_count;
            out.skipped_cancelled_tasks = raw.skipped_cancelled_tasks;
            out.min_task_status = status_from_raw(raw.min_task_err);
            out.min_task_err_ord = raw.min_task_err_ord;
            out.first_task_status = status_from_raw(raw.first_task_err);
            out.first_task_err_ord = raw.first_task_err_ord;
            out.term_status = status_from_raw(raw.term_reason);
            out.term_ord = raw.term_ord;
        } else {
            // Legacy 1.1/1.3/1.4 DSO wrote 56B prefix & SLC_ABI_VERSION_1_1
            out.has_v15_details = false;
        }
        return out;
    }

    [[nodiscard]] Status close() noexcept {
        if (handle_ == nullptr) {
            return Status::ok();
        }
        const slc_err_t rc = slc_group_destroy(handle_);
        if (rc == SLC_OK) {
            handle_ = nullptr;
        }
        return status_from_raw(rc);
    }

    /// Replaces the owned handle; on failure, preserves ownership of both handles.
    [[nodiscard]] Status replace(TaskGroup&& other) noexcept {
        if (this == &other) {
            return Status::ok();
        }
        if (handle_ != nullptr) {
            const Status st = close();
            if (!st) {
                return st;
            }
        }
        handle_ = other.handle_;
        other.handle_ = nullptr;
        return Status::ok();
    }

    [[nodiscard]] GroupRef ref() const noexcept { return GroupRef::from_native(handle_); }
    [[nodiscard]] operator GroupRef() const noexcept { return ref(); }

    [[nodiscard]] bool valid() const noexcept { return handle_ != nullptr; }
    [[nodiscard]] explicit operator bool() const noexcept { return handle_ != nullptr; }
    [[nodiscard]] slc_group_t native_handle() const noexcept { return handle_; }

    slc_group_t release() noexcept {
        const slc_group_t tmp = handle_;
        handle_ = nullptr;
        return tmp;
    }

private:
    explicit TaskGroup(slc_group_t h) noexcept : handle_(h) {}

    template <typename Bridge, typename PollFn>
    static slc_err_t poll_trampoline(void* poll_ctx) noexcept {
        auto* bridge = static_cast<Bridge*>(poll_ctx);
        if constexpr (detail::is_nothrow_invocable_exact_v<Status, PollFn&>) {
            return bridge->fn().raw_code();
        } else {
            return bridge->fn();
        }
    }

#if !SLUICE_CXX_HEAP_ALLOC_FORBIDDEN
    template <typename Fn>
    [[nodiscard]] Status submit_boxed_impl(uint32_t ordinal,
                                           Priority prio,
                                           Lease* lease_or_null,
                                           Fn&& fn,
                                           PriorityFlags flags) noexcept {
        using DecayFn = std::decay_t<Fn>;
        static_assert(is_nothrow_work_callable_v<Fn>,
                      "TaskGroup::submit_boxed callable must be noexcept and return void");
        static_assert(std::is_nothrow_constructible_v<DecayFn, Fn&&>,
                      "TaskGroup::submit_boxed callable must be nothrow constructible");
        using Box = detail::BoxedWorkNode<DecayFn>;
        Box* box = new (std::nothrow) Box{std::forward<Fn>(fn)};
        if (box == nullptr) {
            return Error::no_mem;
        }
        const slc_priority_t raw_prio = detail::effective_work_priority<DecayFn>(prio, flags);
        slc_gate_t g = nullptr;
        slc_lease_token_t tok = 0u;
        if (lease_or_null != nullptr) {
            g = lease_or_null->gate();
            tok = lease_or_null->detach();
        }
        const slc_err_t rc = slc_group_submit(
            handle_,
            ordinal,
            raw_prio,
            g,
            tok,
            &Box::trampoline_invoke,
            box,
            &Box::trampoline_destroy);
        if (rc == SLC_OK || rc == SLC_PENDING) {
            return Status::ok();
        }
        if (lease_or_null != nullptr) {
            *lease_or_null = Lease::from_native(g, tok);
        }
        delete box;
        return from_raw_error(rc);
    }
#endif

    slc_group_t handle_ = nullptr;
};

static_assert(sizeof(TaskGroup) == sizeof(slc_group_t), "TaskGroup must be pointer-sized");

enum class ScopedGroupExitPolicy : uint8_t {
    cancel_and_drain = 0u,
    seal_and_drain   = 1u,
};

/**
 * Move-only (no copy, no move-assignment) structured scope guard for TaskGroup.
 * On scope exit without explicit finish(), cancels (when policy == cancel_and_drain),
 * seals, waits synchronously, reads MinError, and closes the underlying TaskGroup.
 */
class ScopedTaskGroup {
public:
    explicit ScopedTaskGroup(TaskGroup&& grp,
                             ScopedGroupExitPolicy policy = ScopedGroupExitPolicy::cancel_and_drain,
                             Error cancel_reason = Error::cancelled) noexcept
        : group_(std::move(grp)), policy_(policy), cancel_reason_(cancel_reason) {}

    ScopedTaskGroup(const ScopedTaskGroup&) = delete;
    ScopedTaskGroup& operator=(const ScopedTaskGroup&) = delete;
    ScopedTaskGroup& operator=(ScopedTaskGroup&&) = delete;

    ScopedTaskGroup(ScopedTaskGroup&& other) noexcept
        : group_(std::move(other.group_)),
          policy_(other.policy_),
          cancel_reason_(other.cancel_reason_) {}

    ~ScopedTaskGroup() noexcept {
        if (!group_.valid()) {
            return;
        }
        constexpr uint32_t kForbiddenFlags =
            SLC_THREAD_CTX_IN_WORKER | SLC_THREAD_CTX_IN_CALLBACK | SLC_THREAD_CTX_IN_TIMER;
        if ((slc_thread_context_flags() & kForbiddenFlags) != 0u) {
            detail::fatal_dtor_error("ScopedTaskGroup", Error::would_deadlock);
        }
        const Expected<MinError, Error> res =
            (policy_ == ScopedGroupExitPolicy::cancel_and_drain)
                ? cancel_and_finish(0u, cancel_reason_)
                : finish();
        if (!res && res.error() != Error::fork_poisoned) {
            detail::fatal_dtor_error("ScopedTaskGroup", res.error());
        }
    }

    [[nodiscard]] static Expected<ScopedTaskGroup, Error> create(
        Engine& eng,
        LaneClass cls,
        uint64_t soft_deadline_ms = 0u,
        ScopedGroupExitPolicy policy = ScopedGroupExitPolicy::cancel_and_drain,
        Error cancel_reason = Error::cancelled) noexcept {
        auto r = TaskGroup::create(eng, cls, soft_deadline_ms);
        if (!r) {
            return r.error();
        }
        return ScopedTaskGroup(std::move(*r), policy, cancel_reason);
    }

    [[nodiscard]] TaskGroup& group() noexcept { return group_; }
    [[nodiscard]] const TaskGroup& group() const noexcept { return group_; }
    [[nodiscard]] TaskGroup* operator->() noexcept { return &group_; }
    [[nodiscard]] const TaskGroup* operator->() const noexcept { return &group_; }
    [[nodiscard]] GroupRef ref() const noexcept { return group_.ref(); }
    [[nodiscard]] bool valid() const noexcept { return group_.valid(); }
    [[nodiscard]] explicit operator bool() const noexcept { return group_.valid(); }
    [[nodiscard]] ScopedGroupExitPolicy policy() const noexcept { return policy_; }

    [[nodiscard]] TaskGroup release() noexcept { return std::move(group_); }

    [[nodiscard]] Expected<MinError, Error> finish() noexcept {
        return finish_impl(false, 0u, Error::cancelled, nullptr, nullptr);
    }

    template <typename PollFn>
#if SLUICE_CXX_HAS_CONCEPTS
        requires NothrowPollCallable<PollFn>
#endif
    [[nodiscard]] Expected<MinError, Error> finish(PollFn&& poll_fn) noexcept {
        static_assert(is_nothrow_poll_callable_v<PollFn>,
                      "ScopedTaskGroup::finish poll callable must be noexcept and return Status or slc_err_t");
        struct PollBridge {
            PollFn& fn;
        } bridge{poll_fn};
        return finish_impl(
            false,
            0u,
            Error::cancelled,
            &ScopedTaskGroup::poll_trampoline<PollBridge, PollFn>,
            &bridge);
    }

    [[nodiscard]] Expected<MinError, Error> cancel_and_finish(
        uint32_t from_ordinal = 0u, Error reason = Error::cancelled) noexcept {
        return finish_impl(true, from_ordinal, reason, nullptr, nullptr);
    }

private:
    template <typename Bridge, typename PollFn>
    static slc_err_t poll_trampoline(void* poll_ctx) noexcept {
        auto* bridge = static_cast<Bridge*>(poll_ctx);
        if constexpr (detail::is_nothrow_invocable_exact_v<Status, PollFn&>) {
            return bridge->fn().raw_code();
        } else {
            return bridge->fn();
        }
    }

    [[nodiscard]] Expected<MinError, Error> finish_impl(bool do_cancel,
                                                        uint32_t from_ordinal,
                                                        Error reason,
                                                        slc_caller_poll_fn_t poll_fn,
                                                        void* poll_ctx) noexcept {
        if (!group_.valid()) {
            return MinError{};
        }
        constexpr uint32_t kForbiddenFlags =
            SLC_THREAD_CTX_IN_WORKER | SLC_THREAD_CTX_IN_CALLBACK | SLC_THREAD_CTX_IN_TIMER;
        if ((slc_thread_context_flags() & kForbiddenFlags) != 0u) {
            return Error::would_deadlock;
        }
        if (do_cancel) {
            const Status cr = group_.request_cancel(from_ordinal, reason);
            if (!cr) {
                if (cr.error() == Error::fork_poisoned) {
                    (void)group_.release();
                }
                return cr.error();
            }
        }
        const Status sr = group_.seal();
        if (!sr) {
            if (sr.error() == Error::fork_poisoned) {
                (void)group_.release();
            }
            return sr.error();
        }
        const Status wr = group_.wait_sync_raw(poll_fn, poll_ctx);
        if (!wr) {
            if (wr.error() == Error::fork_poisoned) {
                (void)group_.release();
            }
            return wr.error();
        }
        const Expected<MinError, Error> me = group_.min_error();
        if (!me) {
            if (me.error() == Error::fork_poisoned) {
                (void)group_.release();
            }
            return me.error();
        }
        const Status cst = group_.close();
        if (!cst) {
            if (cst.error() == Error::fork_poisoned) {
                (void)group_.release();
            }
            return cst.error();
        }
        return *me;
    }

    TaskGroup group_{};
    ScopedGroupExitPolicy policy_ = ScopedGroupExitPolicy::cancel_and_drain;
    Error cancel_reason_ = Error::cancelled;
};

} // namespace cxx
} // namespace sluice

#endif // SLUICE_CXX_GROUP_HPP
