#ifndef SLUICE_CXX_COMMITTER_HPP
#define SLUICE_CXX_COMMITTER_HPP

#include <sluice/cxx/cq.hpp>
#include <sluice/cxx/engine.hpp>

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

struct CommitterWaitFailure {
    Error error = Error::internal;
    uint32_t failed_ordinal = 0u;
    bool has_ordinal = false;
};

struct CommitterStats {
    uint32_t abi_version = 0u;
    uint32_t total_items = 0u;
    uint32_t window_size = 0u;
    uint32_t next_commit_ord = 0u;
    uint32_t buffered_items = 0u;
    bool failed = false;
    bool done = false;
    // SLUICE_1.5 tail extensions
    uint64_t total_items_64 = 0u;
    uint64_t next_commit_ord_64 = 0u;
    bool finished = false;
    CommitterDrainMode drain_mode = CommitterDrainMode::engine_p0;
};

struct CommitterDrainResult {
    uint32_t drained = 0u;
    Status   status  = Status::ok();
};

#if defined(SLC_ABI_VERSION_1_9)
using WindowWatchToken = slc_window_watch_token_t;
inline constexpr uint64_t kCommitterWatchNextAdvance = SLC_COMMITTER_WATCH_NEXT_ADVANCE;

struct WindowWatchResult {
    bool             ready_now = false;
    WindowWatchToken token = 0u;
};
#endif

/**
 * RAII owner for slc_committer_t (requires C exclusive-ownership and non-callback thread on destroy).
 */
class OrderedCommitter {
public:
    using nothrow_sink_fn_t = slc_err_t (*)(uint32_t ordinal, void* artifact, void* sink_ctx) noexcept;
    using nothrow_sink64_fn_t = slc_err_t (*)(uint64_t ordinal, void* artifact, void* sink_ctx) noexcept;
    using nothrow_destroy_fn_t = void (*)(void* artifact) noexcept;

    OrderedCommitter() noexcept = default;
    OrderedCommitter(const OrderedCommitter&) = delete;
    OrderedCommitter& operator=(const OrderedCommitter&) = delete;

    OrderedCommitter(OrderedCommitter&& other) noexcept : handle_(other.handle_) {
        other.handle_ = nullptr;
    }

    OrderedCommitter& operator=(OrderedCommitter&& other) noexcept {
        if (this != &other) {
            if (handle_ != nullptr) {
                const slc_err_t rc = slc_committer_destroy(handle_);
                if (rc != SLC_OK && rc != SLC_ERR_FORK_POISONED) {
                    detail::fatal_dtor_error("OrderedCommitter::operator=", from_raw_error(rc));
                }
                handle_ = nullptr;
            }
            handle_ = other.handle_;
            other.handle_ = nullptr;
        }
        return *this;
    }

    ~OrderedCommitter() noexcept {
        if (handle_ != nullptr) {
            const slc_err_t rc = slc_committer_destroy(handle_);
            if (rc != SLC_OK && rc != SLC_ERR_FORK_POISONED) {
                detail::fatal_dtor_error("OrderedCommitter", from_raw_error(rc));
            }
            handle_ = nullptr;
        }
    }

    [[nodiscard]] static Expected<OrderedCommitter, Error> create(
        Engine& eng,
        uint32_t total_items,
        uint32_t max_reorder_window,
        nothrow_sink_fn_t sink_fn,
        nothrow_destroy_fn_t destroy_artifact = nullptr,
        void* sink_ctx = nullptr) noexcept {
        return create_raw(
            eng,
            total_items,
            max_reorder_window,
            reinterpret_cast<slc_commit_sink_fn_t>(sink_fn),
            reinterpret_cast<void (*)(void*)>(destroy_artifact),
            sink_ctx);
    }

    /// Raw C callback entry: caller guarantees sink_fn and destroy_artifact are noexcept.
    [[nodiscard]] static Expected<OrderedCommitter, Error> create_raw(
        Engine& eng,
        uint32_t total_items,
        uint32_t max_reorder_window,
        slc_commit_sink_fn_t sink_fn,
        void (*destroy_artifact)(void*) = nullptr,
        void* sink_ctx = nullptr) noexcept {
        slc_committer_t h = nullptr;
        const slc_err_t rc = slc_committer_create(
            eng.native_handle(),
            total_items,
            max_reorder_window,
            sink_fn,
            destroy_artifact,
            sink_ctx,
            &h);
        if (rc != SLC_OK) {
            return from_raw_error(rc);
        }
        return OrderedCommitter(h);
    }

    [[nodiscard]] static OrderedCommitter from_native(slc_committer_t h) noexcept {
        return OrderedCommitter(h);
    }

    /// @SLUICE_1.5 extended streaming / MANUAL_PULL committer creation (nothrow callbacks).
    [[nodiscard]] static Expected<OrderedCommitter, Error> create_ex(
        Engine& eng,
        const CommitterConfig& cfg,
        nothrow_sink64_fn_t sink_fn,
        nothrow_destroy_fn_t destroy_artifact = nullptr,
        void* sink_ctx = nullptr) noexcept {
        return create_ex_raw(
            eng,
            cfg,
            reinterpret_cast<slc_commit_sink64_fn_t>(sink_fn),
            reinterpret_cast<void (*)(void*)>(destroy_artifact),
            sink_ctx);
    }

    /// @SLUICE_1.5 raw C callback entry: caller guarantees sink_fn and destroy_artifact are noexcept.
    [[nodiscard]] static Expected<OrderedCommitter, Error> create_ex_raw(
        Engine& eng,
        const CommitterConfig& cfg,
        slc_commit_sink64_fn_t sink_fn,
        void (*destroy_artifact)(void*) = nullptr,
        void* sink_ctx = nullptr) noexcept {
        slc_committer_options_t raw_opts{};
        const Status st = cfg.to_raw(raw_opts);
        if (!st) {
            return st.error();
        }
        raw_opts.sink_fn = sink_fn;
        raw_opts.destroy_artifact = destroy_artifact;
        raw_opts.sink_ctx = sink_ctx;
        slc_committer_t h = nullptr;
        const slc_err_t rc = slc_committer_create_ex(eng.native_handle(), &raw_opts, &h);
        if (rc != SLC_OK) {
            return from_raw_error(rc);
        }
        return OrderedCommitter(h);
    }

    [[nodiscard]] Status submit(uint32_t ordinal, void* artifact) noexcept {
        return status_from_raw(slc_committer_submit(handle_, ordinal, artifact));
    }

    /// @SLUICE_1.5 zero-allocation, no-capacity-wait 64-bit submission.
    [[nodiscard]] Status try_submit(uint64_t ordinal, void* artifact) noexcept {
        return status_from_raw(slc_committer_try_submit(handle_, ordinal, artifact));
    }

    /// @SLUICE_1.5 seals an unbounded (total_items == 0) committer with final_total_items.
    [[nodiscard]] Status finish(uint64_t final_total_items) noexcept {
        return status_from_raw(slc_committer_finish(handle_, final_total_items));
    }

    /// @SLUICE_1.5 strictly single-consumer MANUAL_PULL drain (max_items >= 1).
    [[nodiscard]] CommitterDrainResult drain_ready(uint32_t max_items) noexcept {
        uint32_t drained = 0u;
        const slc_err_t rc = slc_committer_drain_ready(handle_, max_items, &drained);
        return CommitterDrainResult{drained, status_from_raw(rc)};
    }

    [[nodiscard]] Status wait_all() noexcept {
        return status_from_raw(slc_committer_wait_all(handle_, nullptr, nullptr));
    }

    [[nodiscard]] Expected<void, CommitterWaitFailure> wait_all_detailed() noexcept {
        uint32_t err_ord = 0u;
        slc_err_t out_err = SLC_OK;
        const slc_err_t rc = slc_committer_wait_all(handle_, &err_ord, &out_err);
        if (rc == SLC_OK) {
            return {};
        }
        return Unexpected<CommitterWaitFailure>(CommitterWaitFailure{
            from_raw_error(rc), err_ord, out_err != SLC_OK});
    }

    [[nodiscard]] Status notify_on_done(CompletionQueue& cq,
                                        CqNode& node,
                                        void* user_ctx = nullptr,
                                        uint64_t user_tag = 0u) noexcept {
        return notify_on_done_raw(cq.ref(), node.raw(), user_ctx, user_tag);
    }

    [[nodiscard]] Status notify_on_done(CompletionQueue& cq,
                                        CheckedCqNode& node,
                                        void* user_ctx = nullptr,
                                        uint64_t user_tag = 0u) noexcept {
        node.debug_arm();
        const slc_err_t rc = slc_committer_notify_on_done(
            handle_, cq.native_handle(), node.raw(), user_ctx, user_tag);
        if (rc != SLC_OK) {
            node.debug_disarm();
        }
        return status_from_raw(rc);
    }

    [[nodiscard]] Status notify_on_done_raw(CqRef cq,
                                            slc_cq_node_t* node,
                                            void* user_ctx = nullptr,
                                            uint64_t user_tag = 0u) noexcept {
        return status_from_raw(
            slc_committer_notify_on_done(handle_, cq.native_handle(), node, user_ctx, user_tag));
    }

#if defined(SLC_ABI_VERSION_1_8)
    /// @SLUICE_1.8 one-shot CQ watch for `target_ordinal` entering the logical reorder window.
    [[nodiscard]] Expected<WindowWatchStatus, Error> watch_window(
        uint64_t target_ordinal,
        CompletionQueue& cq,
        CqNode& node,
        void* user_ctx = nullptr,
        uint64_t user_tag = 0u) noexcept {
        return watch_window_raw(target_ordinal, cq.ref(), node.raw(), user_ctx, user_tag);
    }

    [[nodiscard]] Expected<WindowWatchStatus, Error> watch_window(
        uint64_t target_ordinal,
        CompletionQueue& cq,
        CheckedCqNode& node,
        void* user_ctx = nullptr,
        uint64_t user_tag = 0u) noexcept {
        node.debug_arm();
        const slc_err_t rc = slc_committer_watch_window(
            handle_, target_ordinal, cq.native_handle(), node.raw(), user_ctx, user_tag);
        if (rc == SLC_PENDING) {
            return WindowWatchStatus::armed;
        }
        node.debug_disarm();
        if (rc == SLC_OK) {
            return WindowWatchStatus::in_window;
        }
        return from_raw_error(rc);
    }

    [[nodiscard]] Expected<WindowWatchStatus, Error> watch_window_raw(
        uint64_t target_ordinal,
        CqRef cq,
        slc_cq_node_t* node,
        void* user_ctx = nullptr,
        uint64_t user_tag = 0u) noexcept {
        const slc_err_t rc = slc_committer_watch_window(
            handle_, target_ordinal, cq.native_handle(), node, user_ctx, user_tag);
        if (rc == SLC_OK) {
            return WindowWatchStatus::in_window;
        }
        if (rc == SLC_PENDING) {
            return WindowWatchStatus::armed;
        }
        return from_raw_error(rc);
    }

    /// @SLUICE_1.8 disarms an armed window watch; returns true if disarmed before firing.
    /// Precondition: caller must hold externally serialized ownership of the single committer
    /// watch slot through retirement. If armed with CheckedCqNode, prefer the CheckedCqNode
    /// overload (or call `node.mark_retired()` when this returns `true`).
    [[nodiscard]] Expected<bool, Error> disarm_window_watch() noexcept {
        bool disarmed = false;
        const slc_err_t rc = slc_committer_disarm_window_watch(handle_, &disarmed);
        if (rc != SLC_OK) {
            return from_raw_error(rc);
        }
        return disarmed;
    }

    /// @SLUICE_1.8 disarms an armed window watch owned by `node` and retires `node` when
    /// disarmed before firing (serialized single-slot ownership required).
    [[nodiscard]] Expected<bool, Error> disarm_window_watch(CheckedCqNode& node) noexcept {
        if (handle_ == nullptr) {
            return Error::invalid_arg;
        }
        if ((slc_thread_context_flags() & SLC_THREAD_CTX_IN_WAKE_FN) != 0u) {
            return Error::would_deadlock;
        }
        if (!node.is_in_flight()) {
            return false;
        }
        bool disarmed = false;
        const slc_err_t rc = slc_committer_disarm_window_watch(handle_, &disarmed);
        if (rc != SLC_OK) {
            return from_raw_error(rc);
        }
        if (disarmed) {
            node.mark_retired();
        }
        return disarmed;
    }
#endif

#if defined(SLC_ABI_VERSION_1_9)
    /// @SLUICE_1.9 multi-slot generational-token window watch.
    [[nodiscard]] Expected<WindowWatchResult, Error> watch_window_ex(
        uint64_t target_ordinal,
        CqRef cq,
        CqNode& node,
        void* user_ctx = nullptr,
        uint64_t user_tag = 0u) noexcept {
        return watch_window_ex_raw(target_ordinal, cq, node.raw(), user_ctx, user_tag);
    }

    [[nodiscard]] Expected<WindowWatchResult, Error> watch_window_ex(
        uint64_t target_ordinal,
        CompletionQueue& cq,
        CqNode& node,
        void* user_ctx = nullptr,
        uint64_t user_tag = 0u) noexcept {
        return watch_window_ex_raw(target_ordinal, cq.ref(), node.raw(), user_ctx, user_tag);
    }

    [[nodiscard]] Expected<WindowWatchResult, Error> watch_window_ex_raw(
        uint64_t target_ordinal,
        CqRef cq,
        slc_cq_node_t* node,
        void* user_ctx = nullptr,
        uint64_t user_tag = 0u) noexcept {
        WindowWatchToken tok = 0u;
        const slc_err_t rc = slc_committer_watch_window_ex(
            handle_, target_ordinal, cq.native_handle(), node, user_ctx, user_tag, &tok);
        if (rc == SLC_OK) {
            return WindowWatchResult{true, 0u};
        }
        if (rc == SLC_PENDING) {
            return WindowWatchResult{false, tok};
        }
        return from_raw_error(rc);
    }

    /// @SLUICE_1.9 cancels a specific multi-slot window watch by token (ABA-safe, idempotent).
    [[nodiscard]] Expected<bool, Error> cancel_window_watch(WindowWatchToken token) noexcept {
        bool cancelled = false;
        const slc_err_t rc = slc_committer_cancel_window_watch(handle_, token, &cancelled);
        if (rc != SLC_OK) {
            return from_raw_error(rc);
        }
        return cancelled;
    }

    /// @SLUICE_1.9 batched non-blocking 64-bit submission (preserves exact prefix count on partial error).
    [[nodiscard]] Status complete_batch(Span<const slc_committer_batch_item_t> items,
                                        std::size_t& out_submitted) noexcept {
        out_submitted = 0u;
        return status_from_raw(
            slc_committer_complete_batch(handle_, items.data(), items.size(), &out_submitted));
    }

    /// @SLUICE_1.9 convenience overload of `complete_batch(items, out_submitted)`.
    /// @warning On partial failure (e.g. a later item in the batch fails after an earlier
    ///          prefix was already accepted), this overload returns only the `Error` and
    ///          does NOT report how many leading items were handed over to the committer.
    ///          Callers whose batch payloads carry heap or resource ownership (and must
    ///          reclaim only the unsubmitted tail `[out_submitted, items.size())`) MUST use
    ///          the two-argument overload `complete_batch(items, out_submitted)` instead.
    [[nodiscard]] Expected<std::size_t, Error> complete_batch(
        Span<const slc_committer_batch_item_t> items) noexcept {
        std::size_t submitted = 0u;
        const Status st = complete_batch(items, submitted);
        if (!st) {
            return st.error();
        }
        return submitted;
    }
#endif

    [[nodiscard]] Expected<CommitterStats, Error> stats() const noexcept {
        slc_committer_stats_t raw{};
        raw.struct_size = static_cast<uint32_t>(sizeof(raw));
        raw.abi_version = SLC_COMMITTER_STATS_ABI_VERSION;
        const slc_err_t rc = slc_committer_get_stats(handle_, &raw);
        if (rc != SLC_OK) {
            return from_raw_error(rc);
        }
        CommitterStats out{};
        out.abi_version = raw.abi_version;
        out.total_items = raw.total_items;
        out.window_size = raw.window_size;
        out.next_commit_ord = raw.next_commit_ord;
        out.buffered_items = raw.buffered_items;
        out.failed = raw.failed != 0u;
        out.done = raw.done != 0u;
        if (raw.abi_version >= SLC_ABI_VERSION_1_5) {
            out.total_items_64 = raw.total_items_64;
            out.next_commit_ord_64 = raw.next_commit_ord_64;
            out.finished = raw.finished != 0u;
            out.drain_mode = static_cast<CommitterDrainMode>(raw.drain_mode);
        } else {
            // Legacy 1.1/1.3/1.4 DSO wrote 32B prefix & SLC_ABI_VERSION_1_1
            out.total_items_64 = static_cast<uint64_t>(raw.total_items);
            out.next_commit_ord_64 = static_cast<uint64_t>(raw.next_commit_ord);
            out.finished = true;
            out.drain_mode = CommitterDrainMode::engine_p0;
        }
        return out;
    }

    [[nodiscard]] Status close() noexcept {
        if (handle_ == nullptr) {
            return Status::ok();
        }
        const slc_err_t rc = slc_committer_destroy(handle_);
        if (rc == SLC_OK) {
            handle_ = nullptr;
        }
        return status_from_raw(rc);
    }

    /// Replaces the owned handle; on failure, preserves ownership of both handles.
    [[nodiscard]] Status replace(OrderedCommitter&& other) noexcept {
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

    [[nodiscard]] bool valid() const noexcept { return handle_ != nullptr; }
    [[nodiscard]] explicit operator bool() const noexcept { return handle_ != nullptr; }
    [[nodiscard]] slc_committer_t native_handle() const noexcept { return handle_; }

    slc_committer_t release() noexcept {
        const slc_committer_t tmp = handle_;
        handle_ = nullptr;
        return tmp;
    }

private:
    explicit OrderedCommitter(slc_committer_t h) noexcept : handle_(h) {}

    slc_committer_t handle_ = nullptr;
};

static_assert(sizeof(OrderedCommitter) == sizeof(slc_committer_t),
              "OrderedCommitter must be pointer-sized");

/**
 * Stateless no-op deleter for external object pools used with TypedOrderedCommitter<T, NoopDeleter<T>>.
 * Note: Pool reclamation/destruction MUST wait until the actual native slc_committer_t
 * receiving the submissions completes wait_all() == ok or close() == ok (not submit() == ok,
 * and not close() on a moved-from/released wrapper).
 */
template <typename T>
struct NoopDeleter {
    constexpr void operator()(T*) const noexcept {}
};

namespace detail {

template <typename T, typename Deleter, bool IsDefault = std::is_same_v<Deleter, std::default_delete<T>>>
struct is_valid_committer_deleter_impl : std::is_nothrow_invocable<Deleter&, T*> {};

template <typename T, typename Deleter>
struct is_valid_committer_deleter_impl<T, Deleter, true> : std::is_nothrow_destructible<T> {};

template <typename T, typename Deleter>
inline constexpr bool is_valid_committer_deleter_v =
    is_valid_committer_deleter_impl<T, Deleter>::value;

template <typename Fn, typename T>
inline slc_err_t dispatch_typed_sink(Fn&& fn, uint32_t ordinal, T* ptr) noexcept {
    using F = std::remove_reference_t<Fn>;
    if constexpr (is_nothrow_invocable_exact_v<Status, F&, uint32_t, T&>) {
        return fn(static_cast<uint32_t&&>(ordinal), *ptr).raw_code();
    } else if constexpr (is_nothrow_invocable_exact_v<slc_err_t, F&, uint32_t, T&>) {
        return fn(static_cast<uint32_t&&>(ordinal), *ptr);
    } else if constexpr (is_nothrow_invocable_exact_v<Status, F&, uint32_t, T*>) {
        return fn(static_cast<uint32_t&&>(ordinal), static_cast<T*>(ptr)).raw_code();
    } else {
        return fn(static_cast<uint32_t&&>(ordinal), static_cast<T*>(ptr));
    }
}

template <typename Fn, typename T, typename Ctx>
inline slc_err_t dispatch_typed_sink_ctx(Fn&& fn, uint32_t ordinal, T* ptr, Ctx* ctx) noexcept {
    using F = std::remove_reference_t<Fn>;
    if constexpr (is_nothrow_invocable_exact_v<Status, F&, uint32_t, T&, Ctx*>) {
        return fn(static_cast<uint32_t&&>(ordinal), *ptr, static_cast<Ctx*>(ctx)).raw_code();
    } else if constexpr (is_nothrow_invocable_exact_v<slc_err_t, F&, uint32_t, T&, Ctx*>) {
        return fn(static_cast<uint32_t&&>(ordinal), *ptr, static_cast<Ctx*>(ctx));
    } else if constexpr (is_nothrow_invocable_exact_v<Status, F&, uint32_t, T*, Ctx*>) {
        return fn(static_cast<uint32_t&&>(ordinal), static_cast<T*>(ptr), static_cast<Ctx*>(ctx)).raw_code();
    } else {
        return fn(static_cast<uint32_t&&>(ordinal), static_cast<T*>(ptr), static_cast<Ctx*>(ctx));
    }
}

template <typename T>
struct ValueArtifactNode {
    static constexpr uint8_t kEmpty    = 0u;
    static constexpr uint8_t kInFlight = 1u;
    static constexpr uint8_t kBoxed    = 2u;

    alignas(T) unsigned char storage[sizeof(T)]{};
    std::atomic<uint8_t> state{kEmpty};
};

} // namespace detail

/**
 * Strongly typed RAII OrderedCommitter<T, Deleter> (fixed 8B, 0 wrapper heap allocations).
 * Enforces pre-C detach on submit() and exact pointer_type& / pointer_type&& ownership transfer.
 * Note: Any borrowed lvalue sink or sink_ctx MUST remain alive and address-stable until the
 * actual native slc_committer_t handle completes slc_committer_destroy() == SLC_OK.
 */
template <typename T, typename Deleter = std::default_delete<T>>
class TypedOrderedCommitter {
    static_assert(detail::is_valid_typed_object_v<T>,
                  "TypedOrderedCommitter requires an unqualified non-void, non-reference, non-array object type T");
    static_assert(!std::is_reference_v<Deleter> &&
                      std::is_empty_v<Deleter> &&
                      std::is_nothrow_default_constructible_v<Deleter> &&
                      std::is_nothrow_destructible_v<Deleter>,
                  "TypedOrderedCommitter requires an empty, nothrow default-constructible/destructible Deleter");
    static_assert(std::is_same_v<typename std::unique_ptr<T, Deleter>::pointer, T*>,
                  "TypedOrderedCommitter requires std::unique_ptr<T, Deleter>::pointer == T*");
    static_assert(detail::is_valid_committer_deleter_v<T, Deleter>,
                  "TypedOrderedCommitter requires nothrow T destruction (default_delete) or nothrow Deleter&(T*)");

public:
    using element_type = T;
    using deleter_type = Deleter;
    using pointer_type = std::unique_ptr<T, Deleter>;

    TypedOrderedCommitter() noexcept = default;
    TypedOrderedCommitter(const TypedOrderedCommitter&) = delete;
    TypedOrderedCommitter& operator=(const TypedOrderedCommitter&) = delete;
    TypedOrderedCommitter(TypedOrderedCommitter&&) noexcept = default;
    TypedOrderedCommitter& operator=(TypedOrderedCommitter&&) noexcept = default;
    ~TypedOrderedCommitter() noexcept = default;

    // 1. Non-null function-pointer NTTP factory (2-arg or 3-arg with void* nullptr)
    template <auto SinkFn,
              std::enable_if_t<detail::is_nonnull_fn_nttp_v<SinkFn> &&
                               (is_nothrow_typed_sink_v<decltype(SinkFn), T> ||
                                detail::is_nothrow_typed_sink_ctx_v<decltype(SinkFn), T, void>),
                               int> = 0>
#if SLUICE_CXX_HAS_CONCEPTS
        requires (detail::is_nonnull_fn_nttp_v<SinkFn> &&
                  (NothrowTypedSink<decltype(SinkFn), T> ||
                   detail::is_nothrow_typed_sink_ctx_v<decltype(SinkFn), T, void>))
#endif
    [[nodiscard]] static Expected<TypedOrderedCommitter, Error> create(
        Engine& eng, uint32_t total_items, uint32_t max_reorder_window) noexcept {
        auto r = OrderedCommitter::create(
            eng,
            total_items,
            max_reorder_window,
            &TypedOrderedCommitter::template nttp_sink_trampoline<SinkFn>,
            &TypedOrderedCommitter::destroy_trampoline,
            nullptr);
        if (!r) {
            return r.error();
        }
        return TypedOrderedCommitter(std::move(*r));
    }

    // 2. Non-null function-pointer NTTP factory with typed Ctx*
    //    Caller MUST keep *sink_ctx alive and address-stable until actual native committer close() == ok.
    template <auto SinkFn,
              typename Ctx,
              std::enable_if_t<detail::is_nonnull_fn_nttp_v<SinkFn> &&
                               detail::is_nothrow_typed_sink_ctx_v<decltype(SinkFn), T, Ctx>,
                               int> = 0>
#if SLUICE_CXX_HAS_CONCEPTS
        requires (detail::is_nonnull_fn_nttp_v<SinkFn> &&
                  detail::is_nothrow_typed_sink_ctx_v<decltype(SinkFn), T, Ctx>)
#endif
    [[nodiscard]] static Expected<TypedOrderedCommitter, Error> create(
        Engine& eng, uint32_t total_items, uint32_t max_reorder_window, Ctx* sink_ctx) noexcept {
        auto r = OrderedCommitter::create(
            eng,
            total_items,
            max_reorder_window,
            &TypedOrderedCommitter::template nttp_ctx_sink_trampoline<SinkFn, Ctx>,
            &TypedOrderedCommitter::destroy_trampoline,
            const_cast<void*>(static_cast<const void*>(sink_ctx)));
        if (!r) {
            return r.error();
        }
        return TypedOrderedCommitter(std::move(*r));
    }

    // 3. Caller-owned class-type lvalue callable factory (forbids rvalues & local fn-ptr vars).
    //    Caller MUST keep `sink` (and its captured references/objects) alive and address-stable until
    //    the ACTUAL native slc_committer_t handle completes close() == ok / destroy == SLC_OK
    //    (moved-from/released wrapper close() == ok does NOT end this lifetime).
    template <typename SinkFn,
              std::enable_if_t<std::is_class_v<std::remove_cv_t<SinkFn>> &&
                               is_nothrow_typed_sink_v<SinkFn, T>,
                               int> = 0>
#if SLUICE_CXX_HAS_CONCEPTS
        requires std::is_class_v<std::remove_cv_t<SinkFn>> && NothrowTypedSink<SinkFn, T>
#endif
    [[nodiscard]] static Expected<TypedOrderedCommitter, Error> create(
        Engine& eng, uint32_t total_items, uint32_t max_reorder_window, SinkFn& sink) noexcept {
        auto r = OrderedCommitter::create(
            eng,
            total_items,
            max_reorder_window,
            &TypedOrderedCommitter::template lvalue_sink_trampoline<SinkFn>,
            &TypedOrderedCommitter::destroy_trampoline,
            const_cast<void*>(static_cast<const void*>(std::addressof(sink))));
        if (!r) {
            return r.error();
        }
        return TypedOrderedCommitter(std::move(*r));
    }

    template <typename SinkFn,
              std::enable_if_t<!std::is_lvalue_reference_v<SinkFn>, int> = 0>
    static Expected<TypedOrderedCommitter, Error> create(
        Engine&, uint32_t, uint32_t, SinkFn&&) = delete;

    /// Adopts an existing native handle ONLY if created by a matching TypedOrderedCommitter<T, Deleter>.
    [[nodiscard]] static TypedOrderedCommitter from_native(slc_committer_t h) noexcept {
        return TypedOrderedCommitter(OrderedCommitter::from_native(h));
    }

    // Pre-C release() on lvalue pointer_type; restores via reset(ptr) only on failure.
    [[nodiscard]] Status submit(uint32_t ordinal, pointer_type& artifact) noexcept {
        T* const ptr = artifact.get();
        if (ptr == nullptr) {
            return Error::invalid_arg;
        }
        (void)artifact.release();
        const Status st = comm_.submit(ordinal, static_cast<void*>(ptr));
        if (!st) {
            artifact.reset(ptr);
        }
        return st;
    }

    [[nodiscard]] Status submit(uint32_t ordinal, pointer_type&& artifact) noexcept {
        return submit(ordinal, artifact);
    }

    // Reject heterogeneous unique_ptr<U, D2> to prevent temporary conversion losing ownership on rejection.
    template <typename U, typename D2,
              std::enable_if_t<!std::is_same_v<std::unique_ptr<U, D2>, pointer_type>, int> = 0>
    Status submit(uint32_t, std::unique_ptr<U, D2>&&) = delete;

    template <typename U, typename D2,
              std::enable_if_t<!std::is_same_v<std::unique_ptr<U, D2>, pointer_type>, int> = 0>
    Status submit(uint32_t, std::unique_ptr<U, D2>&) = delete;

    template <typename U, typename D2,
              std::enable_if_t<!std::is_same_v<std::unique_ptr<U, D2>, pointer_type>, int> = 0>
    Status submit(uint32_t, const std::unique_ptr<U, D2>&) = delete;

    Status submit(uint32_t, std::nullptr_t) = delete;

    [[nodiscard]] Status submit_raw(uint32_t ordinal, T* artifact) noexcept {
        if (artifact == nullptr) {
            return Error::invalid_arg;
        }
        return comm_.submit(ordinal, static_cast<void*>(artifact));
    }

    [[nodiscard]] Status wait_all() noexcept { return comm_.wait_all(); }

    [[nodiscard]] Expected<void, CommitterWaitFailure> wait_all_detailed() noexcept {
        return comm_.wait_all_detailed();
    }

    [[nodiscard]] Status notify_on_done(CompletionQueue& cq,
                                        CqNode& node,
                                        void* user_ctx = nullptr,
                                        uint64_t user_tag = 0u) noexcept {
        return comm_.notify_on_done(cq, node, user_ctx, user_tag);
    }

    [[nodiscard]] Status notify_on_done(CompletionQueue& cq,
                                        CheckedCqNode& node,
                                        void* user_ctx = nullptr,
                                        uint64_t user_tag = 0u) noexcept {
        return comm_.notify_on_done(cq, node, user_ctx, user_tag);
    }

    [[nodiscard]] Status notify_on_done_raw(CqRef cq,
                                            slc_cq_node_t* node,
                                            void* user_ctx = nullptr,
                                            uint64_t user_tag = 0u) noexcept {
        return comm_.notify_on_done_raw(cq, node, user_ctx, user_tag);
    }

    [[nodiscard]] Expected<CommitterStats, Error> stats() const noexcept { return comm_.stats(); }
    [[nodiscard]] Status close() noexcept { return comm_.close(); }

    [[nodiscard]] Status replace(TypedOrderedCommitter&& other) noexcept {
        return comm_.replace(std::move(other.comm_));
    }

    [[nodiscard]] bool valid() const noexcept { return comm_.valid(); }
    [[nodiscard]] explicit operator bool() const noexcept { return comm_.valid(); }
    [[nodiscard]] slc_committer_t native_handle() const noexcept { return comm_.native_handle(); }
    slc_committer_t release() noexcept { return comm_.release(); }

private:
    explicit TypedOrderedCommitter(OrderedCommitter&& comm) noexcept : comm_(std::move(comm)) {}

    template <auto SinkFn>
    static slc_err_t nttp_sink_trampoline(
        uint32_t ordinal, void* artifact, void* sink_ctx) noexcept {
        (void)sink_ctx;
        if (artifact == nullptr) {
            return SLC_ERR_INVALID_ARG;
        }
        T* const ptr = static_cast<T*>(artifact);
        using Fn = decltype(SinkFn);
        if constexpr (is_nothrow_typed_sink_v<Fn, T>) {
            return detail::dispatch_typed_sink(SinkFn, ordinal, ptr);
        } else {
            return detail::dispatch_typed_sink_ctx(SinkFn, ordinal, ptr, static_cast<void*>(nullptr));
        }
    }

    template <auto SinkFn, typename Ctx>
    static slc_err_t nttp_ctx_sink_trampoline(
        uint32_t ordinal, void* artifact, void* sink_ctx) noexcept {
        if (artifact == nullptr) {
            return SLC_ERR_INVALID_ARG;
        }
        return detail::dispatch_typed_sink_ctx(
            SinkFn, ordinal, static_cast<T*>(artifact), static_cast<Ctx*>(sink_ctx));
    }

    template <typename SinkFn>
    static slc_err_t lvalue_sink_trampoline(
        uint32_t ordinal, void* artifact, void* sink_ctx) noexcept {
        if (artifact == nullptr) {
            return SLC_ERR_INVALID_ARG;
        }
        auto* fn = static_cast<SinkFn*>(sink_ctx);
        return detail::dispatch_typed_sink(*fn, ordinal, static_cast<T*>(artifact));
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

    OrderedCommitter comm_{};
};

static_assert(sizeof(TypedOrderedCommitter<int>) == sizeof(slc_committer_t),
              "TypedOrderedCommitter must be pointer-sized");

template <typename T>
class ValueOrderedCommitter;

/**
 * Non-movable pinned inline value slot (Debug/Release invariant layout) for zero-alloc
 * ValueOrderedCommitter<T>::submit_in_place().
 * Destroying an in-flight slot triggers fatal_dtor_error("ValueSlot", Error::busy) -> std::abort().
 *
 * Destruction & Reuse Pre-Protocol (bound to the actual native slc_committer_t):
 * - is_retired() is an instantaneous observation (`state == kEmpty`), NOT a destruction permit
 *   or mutex: an initially empty slot also returns `is_retired() == true`, and observing `true`
 *   does not prevent concurrent producers from claiming the slot via submit_in_place().
 * - Reuse authority rests strictly on the atomic CAS (`kEmpty -> kInFlight`) inside
 *   submit_in_place(), which deterministically returns Error::busy while in flight.
 * - Before destroying ValueSlot<T>, the caller MUST:
 *   (a) Stop and synchronize with (happens-after) all potential producers so no new
 *       submit_in_place() calls can start; AND
 *   (b) On the ACTUAL ValueOrderedCommitter / native slc_committer_t handle receiving the
 *       submissions, complete `wait_all() == Status::ok()` or `close() == Status::ok()`
 *       (calling close() on a moved-from or release()'d wrapper returns Status::ok() without
 *       waiting and does NOT satisfy this requirement), OR directly observe `slot.is_retired()`
 *       after step (a) (which synchronizes with destroy_trampoline's release store after `~T()`).
 */
template <typename T>
class ValueSlot {
    static_assert(detail::is_valid_typed_object_v<T>,
                  "ValueSlot requires an unqualified non-void, non-reference, non-array object type T");
    static_assert(std::is_nothrow_destructible_v<T>,
                  "ValueSlot requires T to be nothrow destructible");

public:
    ValueSlot() noexcept = default;
    ValueSlot(const ValueSlot&) = delete;
    ValueSlot& operator=(const ValueSlot&) = delete;
    ValueSlot(ValueSlot&&) = delete;
    ValueSlot& operator=(ValueSlot&&) = delete;

    ~ValueSlot() noexcept {
        if (node_.state.load(std::memory_order_acquire) != detail::ValueArtifactNode<T>::kEmpty) {
            detail::fatal_dtor_error("ValueSlot", Error::busy);
        }
    }

    /// Instantaneous point-in-time check (`state != kEmpty`); not a thread-safe destruction permit.
    [[nodiscard]] bool is_in_flight() const noexcept {
        return node_.state.load(std::memory_order_acquire) != detail::ValueArtifactNode<T>::kEmpty;
    }

    /// Instantaneous point-in-time check (`state == kEmpty`).
    /// Initial empty slots also return true; callers must still stop/sync all producers and
    /// drain/close the actual native committer (or observe is_retired() after producer sync)
    /// before destroying this slot.
    [[nodiscard]] bool is_retired() const noexcept {
        return node_.state.load(std::memory_order_acquire) == detail::ValueArtifactNode<T>::kEmpty;
    }

private:
    friend class ValueOrderedCommitter<T>;

    detail::ValueArtifactNode<T> node_{};
};

/**
 * Value-semantics RAII OrderedCommitter<T> (fixed 8B) supporting zero-alloc submit_in_place(ValueSlot<T>&)
 * and optional boxed submit_boxed() (deleted when SLUICE_CXX_FORBID_HEAP_ALLOC=1).
 * Note: Any borrowed lvalue sink (including captured objects) or sink_ctx MUST remain alive and
 * address-stable until the ACTUAL native slc_committer_t handle completes slc_committer_destroy() == SLC_OK
 * (close() on a moved-from/released wrapper or submit_*() == ok does NOT terminate this lifetime).
 */
template <typename T>
class ValueOrderedCommitter {
    static_assert(detail::is_valid_typed_object_v<T>,
                  "ValueOrderedCommitter requires an unqualified non-void, non-reference, non-array object type T");
    static_assert(std::is_nothrow_destructible_v<T>,
                  "ValueOrderedCommitter requires T to be nothrow destructible");

public:
    ValueOrderedCommitter() noexcept = default;
    ValueOrderedCommitter(const ValueOrderedCommitter&) = delete;
    ValueOrderedCommitter& operator=(const ValueOrderedCommitter&) = delete;
    ValueOrderedCommitter(ValueOrderedCommitter&&) noexcept = default;
    ValueOrderedCommitter& operator=(ValueOrderedCommitter&&) noexcept = default;
    ~ValueOrderedCommitter() noexcept = default;

    // 1. Non-null function-pointer NTTP factory (2-arg or 3-arg with void* nullptr)
    template <auto SinkFn,
              std::enable_if_t<detail::is_nonnull_fn_nttp_v<SinkFn> &&
                               (is_nothrow_typed_sink_ref_v<decltype(SinkFn), T> ||
                                detail::is_nothrow_typed_sink_ref_ctx_v<decltype(SinkFn), T, void>),
                               int> = 0>
#if SLUICE_CXX_HAS_CONCEPTS
        requires (detail::is_nonnull_fn_nttp_v<SinkFn> &&
                  (NothrowValueSink<decltype(SinkFn), T> ||
                   detail::is_nothrow_typed_sink_ref_ctx_v<decltype(SinkFn), T, void>))
#endif
    [[nodiscard]] static Expected<ValueOrderedCommitter, Error> create(
        Engine& eng, uint32_t total_items, uint32_t max_reorder_window) noexcept {
        auto r = OrderedCommitter::create(
            eng,
            total_items,
            max_reorder_window,
            &ValueOrderedCommitter::template nttp_sink_trampoline<SinkFn>,
            &ValueOrderedCommitter::destroy_trampoline,
            nullptr);
        if (!r) {
            return r.error();
        }
        return ValueOrderedCommitter(std::move(*r));
    }

    // 2. Non-null function-pointer NTTP factory with typed Ctx*
    //    Caller MUST keep *sink_ctx alive and address-stable until actual native committer close() == ok.
    template <auto SinkFn,
              typename Ctx,
              std::enable_if_t<detail::is_nonnull_fn_nttp_v<SinkFn> &&
                               detail::is_nothrow_typed_sink_ref_ctx_v<decltype(SinkFn), T, Ctx>,
                               int> = 0>
#if SLUICE_CXX_HAS_CONCEPTS
        requires (detail::is_nonnull_fn_nttp_v<SinkFn> &&
                  detail::is_nothrow_typed_sink_ref_ctx_v<decltype(SinkFn), T, Ctx>)
#endif
    [[nodiscard]] static Expected<ValueOrderedCommitter, Error> create(
        Engine& eng, uint32_t total_items, uint32_t max_reorder_window, Ctx* sink_ctx) noexcept {
        auto r = OrderedCommitter::create(
            eng,
            total_items,
            max_reorder_window,
            &ValueOrderedCommitter::template nttp_ctx_sink_trampoline<SinkFn, Ctx>,
            &ValueOrderedCommitter::destroy_trampoline,
            const_cast<void*>(static_cast<const void*>(sink_ctx)));
        if (!r) {
            return r.error();
        }
        return ValueOrderedCommitter(std::move(*r));
    }

    // 3. Caller-owned class-type lvalue callable factory (forbids rvalues & local fn-ptr vars).
    //    Caller MUST keep `sink` (and its captured references/objects) alive and address-stable until
    //    the ACTUAL native slc_committer_t handle completes close() == ok / destroy == SLC_OK
    //    (moved-from/released wrapper close() == ok does NOT end this lifetime).
    template <typename SinkFn,
              std::enable_if_t<std::is_class_v<std::remove_cv_t<SinkFn>> &&
                               is_nothrow_typed_sink_ref_v<SinkFn, T>,
                               int> = 0>
#if SLUICE_CXX_HAS_CONCEPTS
        requires std::is_class_v<std::remove_cv_t<SinkFn>> && NothrowValueSink<SinkFn, T>
#endif
    [[nodiscard]] static Expected<ValueOrderedCommitter, Error> create(
        Engine& eng, uint32_t total_items, uint32_t max_reorder_window, SinkFn& sink) noexcept {
        auto r = OrderedCommitter::create(
            eng,
            total_items,
            max_reorder_window,
            &ValueOrderedCommitter::template lvalue_sink_trampoline<SinkFn>,
            &ValueOrderedCommitter::destroy_trampoline,
            const_cast<void*>(static_cast<const void*>(std::addressof(sink))));
        if (!r) {
            return r.error();
        }
        return ValueOrderedCommitter(std::move(*r));
    }

    template <typename SinkFn,
              std::enable_if_t<!std::is_lvalue_reference_v<SinkFn>, int> = 0>
    static Expected<ValueOrderedCommitter, Error> create(
        Engine&, uint32_t, uint32_t, SinkFn&&) = delete;

    /// Adopts an existing native handle ONLY if created by a matching ValueOrderedCommitter<T>.
    [[nodiscard]] static ValueOrderedCommitter from_native(slc_committer_t h) noexcept {
        return ValueOrderedCommitter(OrderedCommitter::from_native(h));
    }

    template <typename... Args,
              std::enable_if_t<std::is_nothrow_constructible_v<T, Args&&...>, int> = 0>
#if SLUICE_CXX_HAS_CONCEPTS
        requires std::is_nothrow_constructible_v<T, Args&&...>
#endif
    [[nodiscard]] Status submit_in_place(ValueSlot<T>& slot, uint32_t ordinal, Args&&... args) noexcept {
        uint8_t expected = detail::ValueArtifactNode<T>::kEmpty;
        if (!slot.node_.state.compare_exchange_strong(
                expected, detail::ValueArtifactNode<T>::kInFlight,
                std::memory_order_acq_rel, std::memory_order_acquire)) {
            return Error::busy;
        }
        ::new (static_cast<void*>(slot.node_.storage)) T(std::forward<Args>(args)...);
        const Status st = comm_.submit(ordinal, static_cast<void*>(&slot.node_));
        if (!st) {
            std::launder(reinterpret_cast<T*>(slot.node_.storage))->~T();
            slot.node_.state.store(detail::ValueArtifactNode<T>::kEmpty, std::memory_order_release);
            return st;
        }
        // Ownership transferred to L0: never touch slot again on success path.
        return Status::ok();
    }

#if SLUICE_CXX_HEAP_ALLOC_FORBIDDEN
    template <typename... Args>
    Status submit_boxed(uint32_t, Args&&...) noexcept = delete;
#else
    template <typename... Args,
              std::enable_if_t<std::is_nothrow_constructible_v<T, Args&&...>, int> = 0>
#  if SLUICE_CXX_HAS_CONCEPTS
        requires std::is_nothrow_constructible_v<T, Args&&...>
#  endif
    [[nodiscard]] Status submit_boxed(uint32_t ordinal, Args&&... args) noexcept {
#  if !defined(__cpp_aligned_new)
        static_assert(alignof(detail::ValueArtifactNode<T>) <= detail::kDefaultNewAlignment,
                      "Over-aligned ValueOrderedCommitter::submit_boxed requires C++17 aligned new");
#  endif
        auto* node = ::new (std::nothrow) detail::ValueArtifactNode<T>();
        if (node == nullptr) {
            return Error::no_mem;
        }
        node->state.store(detail::ValueArtifactNode<T>::kBoxed, std::memory_order_relaxed);
        ::new (static_cast<void*>(node->storage)) T(std::forward<Args>(args)...);
        const Status st = comm_.submit(ordinal, static_cast<void*>(node));
        if (!st) {
            std::launder(reinterpret_cast<T*>(node->storage))->~T();
            ::delete node;
            return st;
        }
        return Status::ok();
    }
#endif

    [[nodiscard]] Status wait_all() noexcept { return comm_.wait_all(); }

    [[nodiscard]] Expected<void, CommitterWaitFailure> wait_all_detailed() noexcept {
        return comm_.wait_all_detailed();
    }

    [[nodiscard]] Status notify_on_done(CompletionQueue& cq,
                                        CqNode& node,
                                        void* user_ctx = nullptr,
                                        uint64_t user_tag = 0u) noexcept {
        return comm_.notify_on_done(cq, node, user_ctx, user_tag);
    }

    [[nodiscard]] Status notify_on_done(CompletionQueue& cq,
                                        CheckedCqNode& node,
                                        void* user_ctx = nullptr,
                                        uint64_t user_tag = 0u) noexcept {
        return comm_.notify_on_done(cq, node, user_ctx, user_tag);
    }

    [[nodiscard]] Status notify_on_done_raw(CqRef cq,
                                            slc_cq_node_t* node,
                                            void* user_ctx = nullptr,
                                            uint64_t user_tag = 0u) noexcept {
        return comm_.notify_on_done_raw(cq, node, user_ctx, user_tag);
    }

    [[nodiscard]] Expected<CommitterStats, Error> stats() const noexcept { return comm_.stats(); }
    [[nodiscard]] Status close() noexcept { return comm_.close(); }

    [[nodiscard]] Status replace(ValueOrderedCommitter&& other) noexcept {
        return comm_.replace(std::move(other.comm_));
    }

    [[nodiscard]] bool valid() const noexcept { return comm_.valid(); }
    [[nodiscard]] explicit operator bool() const noexcept { return comm_.valid(); }
    [[nodiscard]] slc_committer_t native_handle() const noexcept { return comm_.native_handle(); }
    slc_committer_t release() noexcept { return comm_.release(); }

private:
    explicit ValueOrderedCommitter(OrderedCommitter&& comm) noexcept : comm_(std::move(comm)) {}

    template <auto SinkFn>
    static slc_err_t nttp_sink_trampoline(
        uint32_t ordinal, void* artifact, void* sink_ctx) noexcept {
        (void)sink_ctx;
        if (artifact == nullptr) {
            return SLC_ERR_INVALID_ARG;
        }
        auto* node = static_cast<detail::ValueArtifactNode<T>*>(artifact);
        T* const val = std::launder(reinterpret_cast<T*>(node->storage));
        using Fn = decltype(SinkFn);
        if constexpr (is_nothrow_typed_sink_ref_v<Fn, T>) {
            if constexpr (detail::is_nothrow_invocable_exact_v<Status, Fn&, uint32_t, T&>) {
                return SinkFn(static_cast<uint32_t&&>(ordinal), *val).raw_code();
            } else {
                return SinkFn(static_cast<uint32_t&&>(ordinal), *val);
            }
        } else {
            if constexpr (detail::is_nothrow_invocable_exact_v<Status, Fn&, uint32_t, T&, void*>) {
                return SinkFn(static_cast<uint32_t&&>(ordinal), *val, static_cast<void*>(nullptr)).raw_code();
            } else {
                return SinkFn(static_cast<uint32_t&&>(ordinal), *val, static_cast<void*>(nullptr));
            }
        }
    }

    template <auto SinkFn, typename Ctx>
    static slc_err_t nttp_ctx_sink_trampoline(
        uint32_t ordinal, void* artifact, void* sink_ctx) noexcept {
        if (artifact == nullptr) {
            return SLC_ERR_INVALID_ARG;
        }
        auto* node = static_cast<detail::ValueArtifactNode<T>*>(artifact);
        T* const val = std::launder(reinterpret_cast<T*>(node->storage));
        using Fn = decltype(SinkFn);
        if constexpr (detail::is_nothrow_invocable_exact_v<Status, Fn&, uint32_t, T&, Ctx*>) {
            return SinkFn(static_cast<uint32_t&&>(ordinal), *val, static_cast<Ctx*>(sink_ctx)).raw_code();
        } else {
            return SinkFn(static_cast<uint32_t&&>(ordinal), *val, static_cast<Ctx*>(sink_ctx));
        }
    }

    template <typename SinkFn>
    static slc_err_t lvalue_sink_trampoline(
        uint32_t ordinal, void* artifact, void* sink_ctx) noexcept {
        if (artifact == nullptr) {
            return SLC_ERR_INVALID_ARG;
        }
        auto* node = static_cast<detail::ValueArtifactNode<T>*>(artifact);
        T* const val = std::launder(reinterpret_cast<T*>(node->storage));
        auto* fn = static_cast<SinkFn*>(sink_ctx);
        if constexpr (detail::is_nothrow_invocable_exact_v<Status, SinkFn&, uint32_t, T&>) {
            return (*fn)(static_cast<uint32_t&&>(ordinal), *val).raw_code();
        } else {
            return (*fn)(static_cast<uint32_t&&>(ordinal), *val);
        }
    }

    static void destroy_trampoline(void* art) noexcept {
        if (art == nullptr) {
            return;
        }
        auto* node = static_cast<detail::ValueArtifactNode<T>*>(art);
        std::launder(reinterpret_cast<T*>(node->storage))->~T();
        const uint8_t kind = node->state.load(std::memory_order_relaxed);
        if (kind == detail::ValueArtifactNode<T>::kBoxed) {
            ::delete node;
            return;
        }
        node->state.store(detail::ValueArtifactNode<T>::kEmpty, std::memory_order_release);
    }

    OrderedCommitter comm_{};
};

static_assert(sizeof(ValueOrderedCommitter<int>) == sizeof(slc_committer_t),
              "ValueOrderedCommitter must be pointer-sized");

namespace detail {

template <typename Fn, typename T>
inline slc_err_t dispatch_streaming_sink(Fn&& fn, uint64_t ordinal, T* ptr) noexcept {
    using F = std::remove_reference_t<Fn>;
    if constexpr (is_nothrow_streaming_invocable_exact_impl<CommitPullResult, F&, T&>::value) {
        return fn(uint64_t{ordinal}, *ptr).raw_code();
    } else if constexpr (is_nothrow_streaming_invocable_exact_impl<Status, F&, T&>::value) {
        return fn(uint64_t{ordinal}, *ptr).raw_code();
    } else if constexpr (is_nothrow_streaming_invocable_exact_impl<slc_err_t, F&, T&>::value) {
        return fn(uint64_t{ordinal}, *ptr);
    } else if constexpr (is_nothrow_streaming_invocable_exact_impl<CommitPullResult, F&, T*>::value) {
        return fn(uint64_t{ordinal}, static_cast<T*>(ptr)).raw_code();
    } else if constexpr (is_nothrow_streaming_invocable_exact_impl<Status, F&, T*>::value) {
        return fn(uint64_t{ordinal}, static_cast<T*>(ptr)).raw_code();
    } else if constexpr (is_nothrow_streaming_invocable_exact_impl<slc_err_t, F&, T*>::value) {
        return fn(uint64_t{ordinal}, static_cast<T*>(ptr));
    } else {
        static_assert(!std::is_same_v<F, F>,
                      "dispatch_streaming_sink requires an exact 64-bit streaming sink");
        return SLC_ERR_INVALID_ARG;
    }
}

template <typename Fn, typename T, typename Ctx>
inline slc_err_t dispatch_streaming_sink_ctx(
    Fn&& fn, uint64_t ordinal, T* ptr, Ctx* ctx) noexcept {
    using F = std::remove_reference_t<Fn>;
    if constexpr (is_nothrow_streaming_invocable_exact_impl<CommitPullResult, F&, T&, Ctx*>::value) {
        return fn(uint64_t{ordinal}, *ptr, static_cast<Ctx*>(ctx)).raw_code();
    } else if constexpr (is_nothrow_streaming_invocable_exact_impl<Status, F&, T&, Ctx*>::value) {
        return fn(uint64_t{ordinal}, *ptr, static_cast<Ctx*>(ctx)).raw_code();
    } else if constexpr (is_nothrow_streaming_invocable_exact_impl<slc_err_t, F&, T&, Ctx*>::value) {
        return fn(uint64_t{ordinal}, *ptr, static_cast<Ctx*>(ctx));
    } else if constexpr (is_nothrow_streaming_invocable_exact_impl<CommitPullResult, F&, T*, Ctx*>::value) {
        return fn(uint64_t{ordinal}, static_cast<T*>(ptr), static_cast<Ctx*>(ctx)).raw_code();
    } else if constexpr (is_nothrow_streaming_invocable_exact_impl<Status, F&, T*, Ctx*>::value) {
        return fn(uint64_t{ordinal}, static_cast<T*>(ptr), static_cast<Ctx*>(ctx)).raw_code();
    } else if constexpr (is_nothrow_streaming_invocable_exact_impl<slc_err_t, F&, T*, Ctx*>::value) {
        return fn(uint64_t{ordinal}, static_cast<T*>(ptr), static_cast<Ctx*>(ctx));
    } else {
        static_assert(!std::is_same_v<F, F>,
                      "dispatch_streaming_sink_ctx requires an exact 64-bit streaming ctx sink");
        return SLC_ERR_INVALID_ARG;
    }
}

} // namespace detail

/**
 * 8-byte RAII owner for SLUICE_1.5 streaming / MANUAL_PULL OrderedCommitter (untyped void* artifacts).
 * Exposes 64-bit try_submit / finish / drain_ready with zero wrapper heap allocations.
 */
class StreamingOrderedCommitter {
public:
    using nothrow_sink64_fn_t = OrderedCommitter::nothrow_sink64_fn_t;
    using nothrow_destroy_fn_t = OrderedCommitter::nothrow_destroy_fn_t;

    StreamingOrderedCommitter() noexcept = default;
    StreamingOrderedCommitter(const StreamingOrderedCommitter&) = delete;
    StreamingOrderedCommitter& operator=(const StreamingOrderedCommitter&) = delete;
    StreamingOrderedCommitter(StreamingOrderedCommitter&&) noexcept = default;
    StreamingOrderedCommitter& operator=(StreamingOrderedCommitter&&) noexcept = default;
    ~StreamingOrderedCommitter() noexcept = default;

    [[nodiscard]] static Expected<StreamingOrderedCommitter, Error> create(
        Engine& eng,
        const CommitterConfig& cfg,
        nothrow_sink64_fn_t sink_fn,
        nothrow_destroy_fn_t destroy_artifact = nullptr,
        void* sink_ctx = nullptr) noexcept {
        auto r = OrderedCommitter::create_ex(eng, cfg, sink_fn, destroy_artifact, sink_ctx);
        if (!r) {
            return r.error();
        }
        return StreamingOrderedCommitter(std::move(*r));
    }

    [[nodiscard]] static Expected<StreamingOrderedCommitter, Error> create_raw(
        Engine& eng,
        const CommitterConfig& cfg,
        slc_commit_sink64_fn_t sink_fn,
        void (*destroy_artifact)(void*) = nullptr,
        void* sink_ctx = nullptr) noexcept {
        auto r = OrderedCommitter::create_ex_raw(eng, cfg, sink_fn, destroy_artifact, sink_ctx);
        if (!r) {
            return r.error();
        }
        return StreamingOrderedCommitter(std::move(*r));
    }

    [[nodiscard]] static StreamingOrderedCommitter from_native(slc_committer_t h) noexcept {
        return StreamingOrderedCommitter(OrderedCommitter::from_native(h));
    }

    [[nodiscard]] Status try_submit(uint64_t ordinal, void* artifact) noexcept {
        return comm_.try_submit(ordinal, artifact);
    }

    [[nodiscard]] Status finish(uint64_t final_total_items) noexcept {
        return comm_.finish(final_total_items);
    }

    [[nodiscard]] CommitterDrainResult drain_ready(uint32_t max_items) noexcept {
        return comm_.drain_ready(max_items);
    }

    [[nodiscard]] Status wait_all() noexcept { return comm_.wait_all(); }

    [[nodiscard]] Expected<void, CommitterWaitFailure> wait_all_detailed() noexcept {
        return comm_.wait_all_detailed();
    }

    [[nodiscard]] Status notify_on_done(CompletionQueue& cq,
                                        CqNode& node,
                                        void* user_ctx = nullptr,
                                        uint64_t user_tag = 0u) noexcept {
        return comm_.notify_on_done(cq, node, user_ctx, user_tag);
    }

    [[nodiscard]] Status notify_on_done(CompletionQueue& cq,
                                        CheckedCqNode& node,
                                        void* user_ctx = nullptr,
                                        uint64_t user_tag = 0u) noexcept {
        return comm_.notify_on_done(cq, node, user_ctx, user_tag);
    }

    [[nodiscard]] Status notify_on_done_raw(CqRef cq,
                                            slc_cq_node_t* node,
                                            void* user_ctx = nullptr,
                                            uint64_t user_tag = 0u) noexcept {
        return comm_.notify_on_done_raw(cq, node, user_ctx, user_tag);
    }

#if defined(SLC_ABI_VERSION_1_8)
    [[nodiscard]] Expected<WindowWatchStatus, Error> watch_window(
        uint64_t target_ordinal,
        CompletionQueue& cq,
        CqNode& node,
        void* user_ctx = nullptr,
        uint64_t user_tag = 0u) noexcept {
        return comm_.watch_window(target_ordinal, cq, node, user_ctx, user_tag);
    }

    [[nodiscard]] Expected<WindowWatchStatus, Error> watch_window(
        uint64_t target_ordinal,
        CompletionQueue& cq,
        CheckedCqNode& node,
        void* user_ctx = nullptr,
        uint64_t user_tag = 0u) noexcept {
        return comm_.watch_window(target_ordinal, cq, node, user_ctx, user_tag);
    }

    [[nodiscard]] Expected<WindowWatchStatus, Error> watch_window_raw(
        uint64_t target_ordinal,
        CqRef cq,
        slc_cq_node_t* node,
        void* user_ctx = nullptr,
        uint64_t user_tag = 0u) noexcept {
        return comm_.watch_window_raw(target_ordinal, cq, node, user_ctx, user_tag);
    }

    [[nodiscard]] Expected<bool, Error> disarm_window_watch() noexcept {
        return comm_.disarm_window_watch();
    }

    [[nodiscard]] Expected<bool, Error> disarm_window_watch(CheckedCqNode& node) noexcept {
        return comm_.disarm_window_watch(node);
    }
#endif

    [[nodiscard]] Expected<CommitterStats, Error> stats() const noexcept { return comm_.stats(); }
    [[nodiscard]] Status close() noexcept { return comm_.close(); }

    [[nodiscard]] Status replace(StreamingOrderedCommitter&& other) noexcept {
        return comm_.replace(std::move(other.comm_));
    }

    [[nodiscard]] bool valid() const noexcept { return comm_.valid(); }
    [[nodiscard]] explicit operator bool() const noexcept { return comm_.valid(); }
    [[nodiscard]] slc_committer_t native_handle() const noexcept { return comm_.native_handle(); }
    slc_committer_t release() noexcept { return comm_.release(); }

private:
    explicit StreamingOrderedCommitter(OrderedCommitter&& comm) noexcept
        : comm_(std::move(comm)) {}

    OrderedCommitter comm_{};
};

static_assert(sizeof(StreamingOrderedCommitter) == sizeof(slc_committer_t),
              "StreamingOrderedCommitter must be pointer-sized");

/**
 * Strongly typed 8-byte RAII owner for SLUICE_1.5 streaming / MANUAL_PULL OrderedCommitter<T, Deleter>.
 * Supports 64-bit ordinals, unbounded streams (finish()), MANUAL_PULL drain_ready(), and
 * CommitPullResult::ownership_taken() (SLC_COMMIT_OWNERSHIP_TAKEN) with zero wrapper heap allocations.
 * Note (M4): `CommitPullResult::ownership_taken()` is ONLY supported when
 * `cfg.drain_mode == CommitterDrainMode::manual_pull`; in `engine_p0` mode the library still
 * destroys the artifact via `Deleter`.
 * Note: Any borrowed lvalue sink or sink_ctx MUST remain alive and address-stable until the
 * actual native slc_committer_t handle completes slc_committer_destroy() == SLC_OK.
 */
namespace detail {
struct TypedStreamingCommitterTestAccess;
} // namespace detail

template <typename T, typename Deleter = std::default_delete<T>>
class TypedStreamingCommitter {
    static_assert(detail::is_valid_typed_object_v<T>,
                  "TypedStreamingCommitter requires an unqualified non-void, non-reference, non-array object type T");
    static_assert(!std::is_reference_v<Deleter> &&
                      std::is_empty_v<Deleter> &&
                      std::is_nothrow_default_constructible_v<Deleter> &&
                      std::is_nothrow_destructible_v<Deleter>,
                  "TypedStreamingCommitter requires an empty, nothrow default-constructible/destructible Deleter");
    static_assert(std::is_same_v<typename std::unique_ptr<T, Deleter>::pointer, T*>,
                  "TypedStreamingCommitter requires std::unique_ptr<T, Deleter>::pointer == T*");
    static_assert(detail::is_valid_committer_deleter_v<T, Deleter>,
                  "TypedStreamingCommitter requires nothrow T destruction (default_delete) or nothrow Deleter&(T*)");

public:
    using element_type = T;
    using deleter_type = Deleter;
    using pointer_type = std::unique_ptr<T, Deleter>;

    TypedStreamingCommitter() noexcept = default;
    TypedStreamingCommitter(const TypedStreamingCommitter&) = delete;
    TypedStreamingCommitter& operator=(const TypedStreamingCommitter&) = delete;
    TypedStreamingCommitter(TypedStreamingCommitter&&) noexcept = default;
    TypedStreamingCommitter& operator=(TypedStreamingCommitter&&) noexcept = default;
    ~TypedStreamingCommitter() noexcept = default;

    // 1. Non-null function-pointer NTTP factory (2-arg or 3-arg with void* nullptr)
    template <auto SinkFn,
              std::enable_if_t<detail::is_nonnull_fn_nttp_v<SinkFn> &&
                               (is_nothrow_streaming_sink_v<decltype(SinkFn), T> ||
                                detail::is_nothrow_streaming_sink_ctx_v<decltype(SinkFn), T, void>),
                               int> = 0>
#if SLUICE_CXX_HAS_CONCEPTS
        requires (detail::is_nonnull_fn_nttp_v<SinkFn> &&
                  (NothrowStreamingSink<decltype(SinkFn), T> ||
                   detail::is_nothrow_streaming_sink_ctx_v<decltype(SinkFn), T, void>))
#endif
    [[nodiscard]] static Expected<TypedStreamingCommitter, Error> create(
        Engine& eng, const CommitterConfig& cfg) noexcept {
        auto r = OrderedCommitter::create_ex(
            eng,
            cfg,
            &TypedStreamingCommitter::template nttp_sink_trampoline<SinkFn>,
            &TypedStreamingCommitter::destroy_trampoline,
            nullptr);
        if (!r) {
            return r.error();
        }
        return TypedStreamingCommitter(std::move(*r));
    }

    // 2. Non-null function-pointer NTTP factory with typed Ctx* (rejects volatile & function Ctx)
    template <auto SinkFn,
              typename Ctx,
              std::enable_if_t<(std::is_object_v<Ctx> || std::is_void_v<Ctx>) &&
                               !std::is_volatile_v<Ctx> &&
                               detail::is_nonnull_fn_nttp_v<SinkFn> &&
                               detail::is_nothrow_streaming_sink_ctx_v<decltype(SinkFn), T, Ctx>,
                               int> = 0>
#if SLUICE_CXX_HAS_CONCEPTS
        requires ((std::is_object_v<Ctx> || std::is_void_v<Ctx>) &&
                  !std::is_volatile_v<Ctx> &&
                  detail::is_nonnull_fn_nttp_v<SinkFn> &&
                  detail::is_nothrow_streaming_sink_ctx_v<decltype(SinkFn), T, Ctx>)
#endif
    [[nodiscard]] static Expected<TypedStreamingCommitter, Error> create(
        Engine& eng, const CommitterConfig& cfg, Ctx* sink_ctx) noexcept {
        auto r = OrderedCommitter::create_ex(
            eng,
            cfg,
            &TypedStreamingCommitter::template nttp_ctx_sink_trampoline<SinkFn, Ctx>,
            &TypedStreamingCommitter::destroy_trampoline,
            const_cast<void*>(static_cast<const void*>(sink_ctx)));
        if (!r) {
            return r.error();
        }
        return TypedStreamingCommitter(std::move(*r));
    }

    // 3. Caller-owned class-type lvalue callable factory (forbids rvalues, volatile, & local fn-ptr vars).
    template <typename SinkFn,
              std::enable_if_t<!std::is_volatile_v<SinkFn> &&
                               std::is_class_v<std::remove_cv_t<SinkFn>> &&
                               is_nothrow_streaming_sink_v<SinkFn, T>,
                               int> = 0>
#if SLUICE_CXX_HAS_CONCEPTS
        requires (!std::is_volatile_v<SinkFn> &&
                  std::is_class_v<std::remove_cv_t<SinkFn>> &&
                  NothrowStreamingSink<SinkFn, T>)
#endif
    [[nodiscard]] static Expected<TypedStreamingCommitter, Error> create(
        Engine& eng, const CommitterConfig& cfg, SinkFn& sink) noexcept {
        auto r = OrderedCommitter::create_ex(
            eng,
            cfg,
            &TypedStreamingCommitter::template lvalue_sink_trampoline<SinkFn>,
            &TypedStreamingCommitter::destroy_trampoline,
            const_cast<void*>(static_cast<const void*>(std::addressof(sink))));
        if (!r) {
            return r.error();
        }
        return TypedStreamingCommitter(std::move(*r));
    }

    template <typename SinkFn,
              std::enable_if_t<!std::is_lvalue_reference_v<SinkFn>, int> = 0>
    static Expected<TypedStreamingCommitter, Error> create(
        Engine&, const CommitterConfig&, SinkFn&&) = delete;

    /// Adopts an existing native handle ONLY if created by a matching TypedStreamingCommitter<T, Deleter>.
    [[nodiscard]] static TypedStreamingCommitter from_native(slc_committer_t h) noexcept {
        return TypedStreamingCommitter(OrderedCommitter::from_native(h));
    }

    [[nodiscard]] Status try_submit(uint64_t ordinal, pointer_type& artifact) noexcept {
        T* const ptr = artifact.get();
        if (ptr == nullptr) {
            return Error::invalid_arg;
        }
        (void)artifact.release(); // Pre-C detach: safe even if concurrent drain destroys `ptr`
        const Status st = comm_.try_submit(ordinal, static_cast<void*>(ptr));
        /* R3-B2 + P1-m4 exact ownership boundary:
         *   - L0 slc_committer_try_submit specifically remaps a cached SLC_ERR_FORK_POISONED
         *     returned by a buggy sink_fn in the parent (non-forked) process to SLC_ERR_INTERNAL
         *     without taking ownership, and returns any other cached fatal sink error as-is
         *     without taking ownership. In all non-fork failure cases, st.error() !=
         *     Error::fork_poisoned, so `artifact.reset(ptr)` restores ownership cleanly (0 leak).
         *   - Therefore, st.error() == Error::fork_poisoned occurs ONLY after a real POSIX fork();
         *     the forked child MUST NOT re-adopt or destroy inherited `ptr` (must exec/_exit). */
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

    [[nodiscard]] Status wait_all() noexcept { return comm_.wait_all(); }

    [[nodiscard]] Expected<void, CommitterWaitFailure> wait_all_detailed() noexcept {
        return comm_.wait_all_detailed();
    }

    [[nodiscard]] Status notify_on_done(CompletionQueue& cq,
                                        CqNode& node,
                                        void* user_ctx = nullptr,
                                        uint64_t user_tag = 0u) noexcept {
        return comm_.notify_on_done(cq, node, user_ctx, user_tag);
    }

    [[nodiscard]] Status notify_on_done(CompletionQueue& cq,
                                        CheckedCqNode& node,
                                        void* user_ctx = nullptr,
                                        uint64_t user_tag = 0u) noexcept {
        return comm_.notify_on_done(cq, node, user_ctx, user_tag);
    }

    [[nodiscard]] Status notify_on_done_raw(CqRef cq,
                                            slc_cq_node_t* node,
                                            void* user_ctx = nullptr,
                                            uint64_t user_tag = 0u) noexcept {
        return comm_.notify_on_done_raw(cq, node, user_ctx, user_tag);
    }

#if defined(SLC_ABI_VERSION_1_8)
    [[nodiscard]] Expected<WindowWatchStatus, Error> watch_window(
        uint64_t target_ordinal,
        CompletionQueue& cq,
        CqNode& node,
        void* user_ctx = nullptr,
        uint64_t user_tag = 0u) noexcept {
        return comm_.watch_window(target_ordinal, cq, node, user_ctx, user_tag);
    }

    [[nodiscard]] Expected<WindowWatchStatus, Error> watch_window(
        uint64_t target_ordinal,
        CompletionQueue& cq,
        CheckedCqNode& node,
        void* user_ctx = nullptr,
        uint64_t user_tag = 0u) noexcept {
        return comm_.watch_window(target_ordinal, cq, node, user_ctx, user_tag);
    }

    [[nodiscard]] Expected<WindowWatchStatus, Error> watch_window_raw(
        uint64_t target_ordinal,
        CqRef cq,
        slc_cq_node_t* node,
        void* user_ctx = nullptr,
        uint64_t user_tag = 0u) noexcept {
        return comm_.watch_window_raw(target_ordinal, cq, node, user_ctx, user_tag);
    }

    [[nodiscard]] Expected<bool, Error> disarm_window_watch() noexcept {
        return comm_.disarm_window_watch();
    }

    [[nodiscard]] Expected<bool, Error> disarm_window_watch(CheckedCqNode& node) noexcept {
        return comm_.disarm_window_watch(node);
    }
#endif

    [[nodiscard]] Expected<CommitterStats, Error> stats() const noexcept { return comm_.stats(); }
    [[nodiscard]] Status close() noexcept { return comm_.close(); }

    [[nodiscard]] Status replace(TypedStreamingCommitter&& other) noexcept {
        return comm_.replace(std::move(other.comm_));
    }

    [[nodiscard]] bool valid() const noexcept { return comm_.valid(); }
    [[nodiscard]] explicit operator bool() const noexcept { return comm_.valid(); }
    [[nodiscard]] slc_committer_t native_handle() const noexcept { return comm_.native_handle(); }
    slc_committer_t release() noexcept { return comm_.release(); }

private:
    friend struct detail::TypedStreamingCommitterTestAccess;

    explicit TypedStreamingCommitter(OrderedCommitter&& comm) noexcept
        : comm_(std::move(comm)) {}

    template <auto SinkFn>
    static slc_err_t nttp_sink_trampoline(
        uint64_t ordinal, void* artifact, void* sink_ctx) noexcept {
        (void)sink_ctx;
        if (artifact == nullptr) {
            return SLC_ERR_INVALID_ARG;
        }
        T* const ptr = static_cast<T*>(artifact);
        using Fn = decltype(SinkFn);
        if constexpr (is_nothrow_streaming_sink_v<Fn, T>) {
            return detail::dispatch_streaming_sink(SinkFn, ordinal, ptr);
        } else {
            return detail::dispatch_streaming_sink_ctx(
                SinkFn, ordinal, ptr, static_cast<void*>(nullptr));
        }
    }

    template <auto SinkFn, typename Ctx>
    static slc_err_t nttp_ctx_sink_trampoline(
        uint64_t ordinal, void* artifact, void* sink_ctx) noexcept {
        if (artifact == nullptr) {
            return SLC_ERR_INVALID_ARG;
        }
        return detail::dispatch_streaming_sink_ctx(
            SinkFn, ordinal, static_cast<T*>(artifact), static_cast<Ctx*>(sink_ctx));
    }

    template <typename SinkFn>
    static slc_err_t lvalue_sink_trampoline(
        uint64_t ordinal, void* artifact, void* sink_ctx) noexcept {
        if (artifact == nullptr) {
            return SLC_ERR_INVALID_ARG;
        }
        auto* fn = static_cast<SinkFn*>(sink_ctx);
        return detail::dispatch_streaming_sink(*fn, ordinal, static_cast<T*>(artifact));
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

    OrderedCommitter comm_{};
};

static_assert(sizeof(TypedStreamingCommitter<int>) == sizeof(slc_committer_t),
              "TypedStreamingCommitter must be pointer-sized");

/**
 * Dedicated aggregate configuration for ManualPullSession / RawManualPullSession.
 * Eliminates misconfiguring drain_mode or conflicting ready_* fields.
 */
struct ManualPullConfig {
    uint64_t total_items = 0u;        // 0 = unbounded stream until finish()
    uint32_t max_reorder_window = 0u; // MUST be >= 1
    uint32_t flags = 0u;              // MUST be 0 in SLUICE_1.5
};

static_assert(std::is_aggregate_v<ManualPullConfig>, "ManualPullConfig must remain an aggregate");

enum class ManualPullSessionState : uint8_t {
    idle = 0u,
    active = 1u,
    committer_closed = 2u,
    fenced = 3u,
    retired = 4u,
    fork_poisoned = 5u,
};

enum class ManualPullEventAction : uint8_t {
    not_mine = 0u,
    ready = 1u,
    done = 2u,
    stale_consumed = 3u,
    retired = 4u,
};

class RawManualPullSession;

template <typename T, typename Deleter>
class ManualPullSession;

namespace coro {
template <typename T, typename Deleter>
class CoroManualPullBridge;
} // namespace coro

/**
 * Non-copyable, non-movable ownership handoff token for RawManualPullSession sinks.
 * The sink MUST return Status; calling take() automatically translates Status::ok() into
 * SLC_COMMIT_OWNERSHIP_TAKEN, and returning an error after take() traps deterministically.
 */
class RawArtifactHandoff {
public:
    RawArtifactHandoff(const RawArtifactHandoff&) = delete;
    RawArtifactHandoff& operator=(const RawArtifactHandoff&) = delete;
    RawArtifactHandoff(RawArtifactHandoff&&) = delete;
    RawArtifactHandoff& operator=(RawArtifactHandoff&&) = delete;
    ~RawArtifactHandoff() noexcept = default;

    [[nodiscard]] bool has_value() const noexcept { return ptr_ != nullptr; }
    [[nodiscard]] bool was_taken() const noexcept { return taken_; }
    [[nodiscard]] void* get() const noexcept { return ptr_; }

    [[nodiscard]] void* take() noexcept {
        void* const p = ptr_;
        if (p != nullptr) {
            ptr_ = nullptr;
            taken_ = true;
        }
        return p;
    }

    [[nodiscard]] bool put_back(void* p) noexcept {
        if (!taken_ || p != orig_ptr_) {
            return false;
        }
        ptr_ = p;
        taken_ = false;
        return true;
    }

private:
    friend class RawManualPullSession;

    explicit RawArtifactHandoff(void* p) noexcept : orig_ptr_(p), ptr_(p), taken_(false) {}

    void* orig_ptr_ = nullptr;
    void* ptr_ = nullptr;
    bool taken_ = false;
};

/**
 * Non-copyable, non-movable typed ownership handoff token for ManualPullSession<T, Deleter>.
 */
template <typename T, typename Deleter = std::default_delete<T>>
class ArtifactHandoff {
public:
    using element_type = T;
    using deleter_type = Deleter;
    using pointer_type = std::unique_ptr<T, Deleter>;

    ArtifactHandoff(const ArtifactHandoff&) = delete;
    ArtifactHandoff& operator=(const ArtifactHandoff&) = delete;
    ArtifactHandoff(ArtifactHandoff&&) = delete;
    ArtifactHandoff& operator=(ArtifactHandoff&&) = delete;
    ~ArtifactHandoff() noexcept = default;

    [[nodiscard]] bool has_value() const noexcept { return ptr_ != nullptr; }
    [[nodiscard]] bool was_taken() const noexcept { return taken_; }
    [[nodiscard]] T* get() const noexcept { return ptr_; }
    [[nodiscard]] T& value() const noexcept { return *ptr_; }

    [[nodiscard]] pointer_type take() noexcept {
        T* const p = ptr_;
        if (p == nullptr) {
            return pointer_type{};
        }
        ptr_ = nullptr;
        taken_ = true;
        return pointer_type(p, Deleter{});
    }

    [[nodiscard]] bool put_back(pointer_type&& p) noexcept {
        if (!taken_ || p.get() != orig_ptr_) {
            return false;
        }
        ptr_ = p.release();
        taken_ = false;
        return true;
    }

private:
    template <typename, typename>
    friend class ManualPullSession;
    template <typename, typename>
    friend class coro::CoroManualPullBridge;

    explicit ArtifactHandoff(T* p) noexcept : orig_ptr_(p), ptr_(p), taken_(false) {}

    T* orig_ptr_ = nullptr;
    T* ptr_ = nullptr;
    bool taken_ = false;
};

namespace detail {

template <typename Fn, typename T, typename Deleter, bool Valid = is_valid_typed_object_v<T>>
struct is_nothrow_manual_pull_sink_impl : std::false_type {};

template <typename Fn, typename T, typename Deleter>
struct is_nothrow_manual_pull_sink_impl<Fn, T, Deleter, true>
    : is_nothrow_streaming_invocable_exact_impl<Status, Fn&, ArtifactHandoff<T, Deleter>&> {};

template <typename Fn, typename T, typename Deleter, typename Ctx, bool Valid = is_valid_typed_object_v<T>>
struct is_nothrow_manual_pull_sink_ctx_impl : std::false_type {};

template <typename Fn, typename T, typename Deleter, typename Ctx>
struct is_nothrow_manual_pull_sink_ctx_impl<Fn, T, Deleter, Ctx, true>
    : is_nothrow_streaming_invocable_exact_impl<Status, Fn&, ArtifactHandoff<T, Deleter>&, Ctx*> {};

template <typename Fn, typename T, typename Deleter>
inline constexpr bool is_nothrow_manual_pull_sink_v =
    is_nothrow_manual_pull_sink_impl<Fn, T, Deleter>::value;

template <typename Fn, typename T, typename Deleter, typename Ctx>
inline constexpr bool is_nothrow_manual_pull_sink_ctx_v =
    is_nothrow_manual_pull_sink_ctx_impl<Fn, T, Deleter, Ctx>::value;

} // namespace detail

/**
 * Pinned (non-copyable, non-movable) lock-free MANUAL_PULL session managing
 * OrderedCommitter + inline READY/DONE/retire-fence CqNodes + Lifetime A retirement.
 * Destroying an active or unfenced session triggers fatal_dtor_error("ManualPullSession", Error::busy).
 */
class RawManualPullSession {
public:
    using nothrow_handoff_sink_fn_t =
        Status (*)(uint64_t ordinal, RawArtifactHandoff& item, void* sink_ctx) noexcept;
    using nothrow_destroy_fn_t = OrderedCommitter::nothrow_destroy_fn_t;

    RawManualPullSession() noexcept = default;
    RawManualPullSession(const RawManualPullSession&) = delete;
    RawManualPullSession& operator=(const RawManualPullSession&) = delete;
    RawManualPullSession(RawManualPullSession&&) = delete;
    RawManualPullSession& operator=(RawManualPullSession&&) = delete;

    ~RawManualPullSession() noexcept {
        const uint8_t phase = host_phase_.load(std::memory_order_acquire);
        if (phase == kIdle || phase == kForkPoisoned || is_retired()) {
            return;
        }
        detail::fatal_dtor_error("ManualPullSession", Error::busy);
    }

    [[nodiscard]] Status start(Engine& eng,
                               CqRef cq,
                               const ManualPullConfig& cfg,
                               nothrow_handoff_sink_fn_t sink_fn,
                               nothrow_destroy_fn_t destroy_artifact = nullptr,
                               void* sink_ctx = nullptr) noexcept {
        if (sink_fn == nullptr) {
            return Error::invalid_arg;
        }
        if (host_phase_.load(std::memory_order_acquire) != kIdle) {
            return Error::busy;
        }
        raw_sink_ = sink_fn;
        raw_sink_ctx_ = sink_ctx;
        const Status st = start_with_trampoline(
            eng, cq, cfg, &RawManualPullSession::raw_sink_trampoline, destroy_artifact, this);
        if (!st && host_phase_.load(std::memory_order_acquire) == kIdle) {
            raw_sink_ = nullptr;
            raw_sink_ctx_ = nullptr;
        }
        return st;
    }

    [[nodiscard]] Status try_submit(uint64_t ordinal, void* artifact) noexcept {
        return comm_.try_submit(ordinal, artifact);
    }

    [[nodiscard]] Status finish(uint64_t final_total_items) noexcept {
        return comm_.finish(final_total_items);
    }

    [[nodiscard]] CommitterDrainResult drain_ready(uint32_t max_items) noexcept {
        ready_pending_.store(false, std::memory_order_release);
        return comm_.drain_ready(max_items);
    }

    [[nodiscard]] Expected<CommitterStats, Error> stats() const noexcept { return comm_.stats(); }

    [[nodiscard]] bool is_done() const noexcept {
        return done_received_.load(std::memory_order_acquire);
    }

    [[nodiscard]] Status done_status() const noexcept {
        if (!done_received_.load(std::memory_order_acquire)) {
            return Status::ok();
        }
        return status_from_raw(done_ec_.load(std::memory_order_relaxed));
    }

    [[nodiscard]] bool has_ready_pending() const noexcept {
        return ready_pending_.load(std::memory_order_acquire);
    }

    [[nodiscard]] bool is_retired() const noexcept {
        return host_phase_.load(std::memory_order_acquire) == kRetirePosted &&
               fence_received_.load(std::memory_order_acquire) &&
               (!done_registered_ || done_received_.load(std::memory_order_acquire));
    }

    [[nodiscard]] ManualPullSessionState state() const noexcept {
        const uint8_t phase = host_phase_.load(std::memory_order_acquire);
        switch (phase) {
            case kIdle:
                return ManualPullSessionState::idle;
            case kActive:
                return ManualPullSessionState::active;
            case kCommitterClosed:
                return ManualPullSessionState::committer_closed;
            case kRetirePosted: {
                const bool f = fence_received_.load(std::memory_order_acquire);
                const bool d = !done_registered_ || done_received_.load(std::memory_order_acquire);
                return (f && d) ? ManualPullSessionState::retired
                                : ManualPullSessionState::fenced;
            }
            case kForkPoisoned:
                return ManualPullSessionState::fork_poisoned;
            default:
                return ManualPullSessionState::fork_poisoned;
        }
    }

    [[nodiscard]] slc_committer_t native_handle() const noexcept { return comm_.native_handle(); }

    /**
     * Single-consumer CQ event router matching exact (kind, inline node address, private tag).
     * Returns ManualPullEventAction::not_mine for events belonging to other objects on a shared CQ.
     */
    [[nodiscard]] ManualPullEventAction on_cq_event(const CqEvent& ev) noexcept {
        const CqEventKind kind = ev.kind();
        if (kind == CqEventKind::committer_ready &&
            ev.user_ctx() == static_cast<const void*>(&ready_node_) &&
            ev.user_tag() == kReadyTag) {
            const uint8_t phase = host_phase_.load(std::memory_order_acquire);
            if (!done_received_.load(std::memory_order_relaxed) && phase == kActive) {
                ready_pending_.store(true, std::memory_order_release);
                return ManualPullEventAction::ready;
            }
            return ManualPullEventAction::stale_consumed;
        }
        if (kind == CqEventKind::committer_done &&
            ev.user_ctx() == static_cast<const void*>(&done_node_) &&
            ev.user_tag() == kDoneTag) {
            done_ec_.store(ev.raw_op_ec(), std::memory_order_relaxed);
            done_received_.store(true, std::memory_order_release);
            ready_pending_.store(false, std::memory_order_release);
            if (host_phase_.load(std::memory_order_acquire) == kRetirePosted &&
                fence_received_.load(std::memory_order_acquire)) {
                return ManualPullEventAction::retired;
            }
            return ManualPullEventAction::done;
        }
        if (kind == CqEventKind::user_node &&
            ev.user_ctx() == static_cast<const void*>(&retire_fence_node_) &&
            ev.user_tag() == kFenceTag) {
            fence_received_.store(true, std::memory_order_release);
            if (host_phase_.load(std::memory_order_acquire) == kRetirePosted &&
                (!done_registered_ || done_received_.load(std::memory_order_acquire))) {
                return ManualPullEventAction::retired;
            }
            return ManualPullEventAction::stale_consumed;
        }
        return ManualPullEventAction::not_mine;
    }

    /**
     * Non-blocking Lifetime A retirement initiator safe for shared or dedicated CQs.
     * Publishes kRetirePosted BEFORE posting retire_fence_node_ and never touches `this`
     * after slc_cq_post() returns SLC_OK.
     */
    [[nodiscard]] Status begin_retire() noexcept {
        uint8_t phase = host_phase_.load(std::memory_order_acquire);
        if (phase == kIdle || phase == kRetirePosted) {
            return Status::ok();
        }
        if (phase == kForkPoisoned) {
            return Error::fork_poisoned;
        }
        constexpr uint32_t kForbiddenFlags =
            SLC_THREAD_CTX_IN_WORKER | SLC_THREAD_CTX_IN_CALLBACK | SLC_THREAD_CTX_IN_TIMER;
        if ((slc_thread_context_flags() & kForbiddenFlags) != 0u) {
            return Error::would_deadlock;
        }
        if (phase == kActive) {
            const Status cst = comm_.close();
            if (!cst) {
                if (cst.error() == Error::fork_poisoned) {
                    (void)comm_.release();
                    host_phase_.store(kForkPoisoned, std::memory_order_release);
                    return Error::fork_poisoned;
                }
                return cst;
            }
            phase = kCommitterClosed;
            host_phase_.store(kCommitterClosed, std::memory_order_release);
        }
        if (phase == kCommitterClosed) {
            slc_cq_t const raw_cq = cq_.native_handle();
            slc_cq_node_t* const fence = retire_fence_node_.raw();
            void* const fence_ctx = static_cast<void*>(&retire_fence_node_);
            host_phase_.store(kRetirePosted, std::memory_order_release);
            const slc_err_t rc = slc_cq_post(raw_cq, fence, fence_ctx, kFenceTag, SLC_OK);
            if (rc == SLC_OK) {
                return Status::ok();
            }
            if (rc == SLC_ERR_FORK_POISONED) {
                host_phase_.store(kForkPoisoned, std::memory_order_release);
                return Error::fork_poisoned;
            }
            host_phase_.store(kCommitterClosed, std::memory_order_release);
            return from_raw_error(rc);
        }
        return Error::internal;
    }

    template <typename OtherHandler>
    [[nodiscard]] Status retire_and_drain(CompletionQueue& cq, OtherHandler&& on_other) noexcept {
        static_assert(
            detail::is_nothrow_invocable_exact_v<void, std::remove_reference_t<OtherHandler>&, CqEvent&>,
            "RawManualPullSession::retire_and_drain on_other must be noexcept and callable as void(CqEvent&)");
        return retire_and_drain(
            cq, std::forward<OtherHandler>(on_other), []() noexcept {});
    }

    template <typename OtherHandler, typename IdleFn>
    [[nodiscard]] Status retire_and_drain(CompletionQueue& cq,
                                          OtherHandler&& on_other,
                                          IdleFn&& on_idle) noexcept {
        static_assert(
            detail::is_nothrow_invocable_exact_v<void, std::remove_reference_t<OtherHandler>&, CqEvent&>,
            "RawManualPullSession::retire_and_drain on_other must be noexcept and callable as void(CqEvent&)");
        static_assert(
            detail::is_nothrow_invocable_exact_v<void, std::remove_reference_t<IdleFn>&>,
            "RawManualPullSession::retire_and_drain on_idle must be noexcept and callable as void()");
        const uint8_t phase = host_phase_.load(std::memory_order_acquire);
        if (phase == kIdle) {
            return Status::ok();
        }
        if (phase == kForkPoisoned) {
            return Error::fork_poisoned;
        }
        if (cq.ref() != cq_) {
            return Error::invalid_arg;
        }
        const Status br = begin_retire();
        if (!br) {
            return br;
        }
        CqEvent buf[64]{};
        for (;;) {
            if (is_retired()) {
                return Status::ok();
            }
            const CqDrainResult r = cq.drain(Span<CqEvent>(buf, 64u));
            for (std::size_t i = 0u; i < r.size(); ++i) {
                CqEvent& ev = r.events[i];
                if (on_cq_event(ev) == ManualPullEventAction::not_mine) {
                    on_other(ev);
                }
            }
            if (is_retired()) {
                return Status::ok();
            }
            if (r.empty()) {
                on_idle();
            }
        }
    }

    /**
     * Completes retirement when the caller used a dedicated CQ and already observed
     * slc_cq_destroy() == SLC_OK after committer close and DONE consumption.
     */
    [[nodiscard]] Status mark_dedicated_cq_destroyed() noexcept {
        if (is_retired()) {
            return Status::ok();
        }
        const uint8_t phase = host_phase_.load(std::memory_order_acquire);
        if (phase != kCommitterClosed ||
            (done_registered_ && !done_received_.load(std::memory_order_acquire))) {
            return Error::busy;
        }
        fence_received_.store(true, std::memory_order_release);
        host_phase_.store(kRetirePosted, std::memory_order_release);
        return Status::ok();
    }

    /// Resets a retired session back to idle for in-place reuse.
    [[nodiscard]] Status reset_if_retired() noexcept {
        const uint8_t phase = host_phase_.load(std::memory_order_acquire);
        if (phase == kIdle) {
            return Status::ok();
        }
        if (phase == kForkPoisoned) {
            return Error::fork_poisoned;
        }
        if (!is_retired()) {
            return Error::busy;
        }
        cq_ = CqRef{};
        done_registered_ = false;
        raw_sink_ = nullptr;
        raw_sink_ctx_ = nullptr;
        ready_pending_.store(false, std::memory_order_relaxed);
        done_received_.store(false, std::memory_order_relaxed);
        fence_received_.store(false, std::memory_order_relaxed);
        done_ec_.store(SLC_OK, std::memory_order_relaxed);
        host_phase_.store(kIdle, std::memory_order_release);
        return Status::ok();
    }

private:
    template <typename, typename>
    friend class ManualPullSession;

    static constexpr uint8_t kIdle            = 0u;
    static constexpr uint8_t kActive          = 1u;
    static constexpr uint8_t kCommitterClosed = 2u;
    static constexpr uint8_t kRetirePosted    = 3u;
    static constexpr uint8_t kForkPoisoned    = 4u;

    static constexpr uint64_t kReadyTag = UINT64_C(0x534C435F4D505F52);
    static constexpr uint64_t kDoneTag  = UINT64_C(0x534C435F4D505F44);
    static constexpr uint64_t kFenceTag = UINT64_C(0x534C435F4D505F46);

    static slc_err_t raw_sink_trampoline(
        uint64_t ordinal, void* artifact, void* ctx) noexcept {
        auto* self = static_cast<RawManualPullSession*>(ctx);
        RawArtifactHandoff handoff(artifact);
        const Status st = self->raw_sink_(ordinal, handoff, self->raw_sink_ctx_);
        if (handoff.was_taken()) {
            if (st.has_value()) {
                return SLC_COMMIT_OWNERSHIP_TAKEN;
            }
            detail::fatal_dtor_error("ManualPullSession::sink_taken_with_error", st.error());
        }
        return st.raw_code();
    }

    [[nodiscard]] Status start_with_trampoline(Engine& eng,
                                               CqRef cq,
                                               const ManualPullConfig& cfg,
                                               OrderedCommitter::nothrow_sink64_fn_t trampoline,
                                               OrderedCommitter::nothrow_destroy_fn_t destroy_artifact,
                                               void* trampoline_ctx) noexcept {
        if (host_phase_.load(std::memory_order_acquire) != kIdle) {
            return Error::busy;
        }
        if (!cq.valid()) {
            return Error::invalid_arg;
        }
        ready_pending_.store(false, std::memory_order_relaxed);
        done_received_.store(false, std::memory_order_relaxed);
        fence_received_.store(false, std::memory_order_relaxed);
        done_ec_.store(SLC_OK, std::memory_order_relaxed);

        CommitterConfig ccfg{};
        ccfg.total_items = cfg.total_items;
        ccfg.max_reorder_window = cfg.max_reorder_window;
        ccfg.drain_mode = CommitterDrainMode::manual_pull;
        ccfg.ready_cq = cq;
        ccfg.ready_node = ready_node_.raw();
        ccfg.ready_user_ctx = static_cast<void*>(&ready_node_);
        ccfg.ready_user_tag = kReadyTag;
        ccfg.flags = cfg.flags;

        auto r = OrderedCommitter::create_ex(eng, ccfg, trampoline, destroy_artifact, trampoline_ctx);
        if (!r) {
            return r.error();
        }
        comm_ = std::move(*r);

        const slc_err_t rc = slc_committer_notify_on_done(
            comm_.native_handle(),
            cq.native_handle(),
            done_node_.raw(),
            static_cast<void*>(&done_node_),
            kDoneTag);
        if (rc == SLC_OK) {
            done_registered_ = true;
            cq_ = cq;
            host_phase_.store(kActive, std::memory_order_release);
            return Status::ok();
        }
        if (rc == SLC_ERR_FORK_POISONED) {
            (void)comm_.release();
            host_phase_.store(kForkPoisoned, std::memory_order_release);
            return Error::fork_poisoned;
        }
        const Status cst = comm_.close();
        if (cst.has_value()) {
            return from_raw_error(rc);
        }
        if (cst.error() == Error::fork_poisoned) {
            (void)comm_.release();
            host_phase_.store(kForkPoisoned, std::memory_order_release);
            return Error::fork_poisoned;
        }
        // e.g. start() called from worker thread so rollback close() returned would_deadlock
        done_registered_ = false;
        cq_ = cq;
        host_phase_.store(kActive, std::memory_order_release);
        return from_raw_error(rc);
    }

    OrderedCommitter comm_{};
    CqNode ready_node_{};
    CqNode done_node_{};
    CqNode retire_fence_node_{};
    CqRef cq_{};
    bool done_registered_ = false;
    nothrow_handoff_sink_fn_t raw_sink_ = nullptr;
    void* raw_sink_ctx_ = nullptr;
    std::atomic<uint8_t> host_phase_{kIdle};
    std::atomic<bool> ready_pending_{false};
    std::atomic<bool> done_received_{false};
    std::atomic<bool> fence_received_{false};
    std::atomic<slc_err_t> done_ec_{SLC_OK};
};

/**
 * Strongly typed, pinned (non-copyable, non-movable) MANUAL_PULL session enforcing
 * 1-to-1 artifact ownership handoff via ArtifactHandoff<T, Deleter> and Status-only sinks.
 */
template <typename T, typename Deleter = std::default_delete<T>>
class ManualPullSession {
    static_assert(detail::is_valid_typed_object_v<T>,
                  "ManualPullSession requires an unqualified non-void, non-reference, non-array object type T");
    static_assert(!std::is_reference_v<Deleter> &&
                      std::is_empty_v<Deleter> &&
                      std::is_nothrow_default_constructible_v<Deleter> &&
                      std::is_nothrow_destructible_v<Deleter>,
                  "ManualPullSession requires an empty, nothrow default-constructible/destructible Deleter");
    static_assert(std::is_same_v<typename std::unique_ptr<T, Deleter>::pointer, T*>,
                  "ManualPullSession requires std::unique_ptr<T, Deleter>::pointer == T*");
    static_assert(detail::is_valid_committer_deleter_v<T, Deleter>,
                  "ManualPullSession requires nothrow T destruction (default_delete) or nothrow Deleter&(T*)");

public:
    using element_type = T;
    using deleter_type = Deleter;
    using pointer_type = std::unique_ptr<T, Deleter>;
    using handoff_type = ArtifactHandoff<T, Deleter>;

    ManualPullSession() noexcept = default;
    ManualPullSession(const ManualPullSession&) = delete;
    ManualPullSession& operator=(const ManualPullSession&) = delete;
    ManualPullSession(ManualPullSession&&) = delete;
    ManualPullSession& operator=(ManualPullSession&&) = delete;
    ~ManualPullSession() noexcept = default;

    // 1. Non-null function-pointer NTTP start (2-arg or 3-arg with void* nullptr)
    template <auto SinkFn,
              std::enable_if_t<detail::is_nonnull_fn_nttp_v<SinkFn> &&
                               (detail::is_nothrow_manual_pull_sink_v<decltype(SinkFn), T, Deleter> ||
                                detail::is_nothrow_manual_pull_sink_ctx_v<decltype(SinkFn), T, Deleter, void>),
                               int> = 0>
    [[nodiscard]] Status start(Engine& eng, CqRef cq, const ManualPullConfig& cfg) noexcept {
        return session_.start_with_trampoline(
            eng,
            cq,
            cfg,
            &ManualPullSession::template nttp_sink_trampoline<SinkFn>,
            &ManualPullSession::destroy_trampoline,
            nullptr);
    }

    // 2. Non-null function-pointer NTTP start with typed Ctx*
    template <auto SinkFn,
              typename Ctx,
              std::enable_if_t<(std::is_object_v<Ctx> || std::is_void_v<Ctx>) &&
                               !std::is_volatile_v<Ctx> &&
                               detail::is_nonnull_fn_nttp_v<SinkFn> &&
                               detail::is_nothrow_manual_pull_sink_ctx_v<decltype(SinkFn), T, Deleter, Ctx>,
                               int> = 0>
    [[nodiscard]] Status start(Engine& eng,
                               CqRef cq,
                               const ManualPullConfig& cfg,
                               Ctx* sink_ctx) noexcept {
        return session_.start_with_trampoline(
            eng,
            cq,
            cfg,
            &ManualPullSession::template nttp_ctx_sink_trampoline<SinkFn, Ctx>,
            &ManualPullSession::destroy_trampoline,
            const_cast<void*>(static_cast<const void*>(sink_ctx)));
    }

    // 3. Caller-owned class-type lvalue callable start (forbids rvalues, volatile, & local fn-ptr vars)
    template <typename SinkFn,
              std::enable_if_t<!std::is_volatile_v<SinkFn> &&
                               std::is_class_v<std::remove_cv_t<SinkFn>> &&
                               detail::is_nothrow_manual_pull_sink_v<SinkFn, T, Deleter>,
                               int> = 0>
    [[nodiscard]] Status start(Engine& eng,
                               CqRef cq,
                               const ManualPullConfig& cfg,
                               SinkFn& sink) noexcept {
        return session_.start_with_trampoline(
            eng,
            cq,
            cfg,
            &ManualPullSession::template lvalue_sink_trampoline<SinkFn>,
            &ManualPullSession::destroy_trampoline,
            const_cast<void*>(static_cast<const void*>(std::addressof(sink))));
    }

    template <typename SinkFn,
              std::enable_if_t<!std::is_lvalue_reference_v<SinkFn>, int> = 0>
    Status start(Engine&, CqRef, const ManualPullConfig&, SinkFn&&) = delete;

    [[nodiscard]] Status try_submit(uint64_t ordinal, pointer_type& artifact) noexcept {
        T* const ptr = artifact.get();
        if (ptr == nullptr) {
            return Error::invalid_arg;
        }
        (void)artifact.release();
        const Status st = session_.try_submit(ordinal, static_cast<void*>(ptr));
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
        return session_.try_submit(ordinal, static_cast<void*>(artifact));
    }

    [[nodiscard]] Status finish(uint64_t final_total_items) noexcept {
        return session_.finish(final_total_items);
    }

    [[nodiscard]] CommitterDrainResult drain_ready(uint32_t max_items) noexcept {
        return session_.drain_ready(max_items);
    }

    [[nodiscard]] Expected<CommitterStats, Error> stats() const noexcept {
        return session_.stats();
    }

    [[nodiscard]] bool is_done() const noexcept { return session_.is_done(); }
    [[nodiscard]] Status done_status() const noexcept { return session_.done_status(); }
    [[nodiscard]] bool has_ready_pending() const noexcept { return session_.has_ready_pending(); }
    [[nodiscard]] bool is_retired() const noexcept { return session_.is_retired(); }
    [[nodiscard]] ManualPullSessionState state() const noexcept { return session_.state(); }
    [[nodiscard]] slc_committer_t native_handle() const noexcept { return session_.native_handle(); }

    [[nodiscard]] ManualPullEventAction on_cq_event(const CqEvent& ev) noexcept {
        return session_.on_cq_event(ev);
    }

    [[nodiscard]] Status begin_retire() noexcept { return session_.begin_retire(); }

    template <typename OtherHandler>
    [[nodiscard]] Status retire_and_drain(CompletionQueue& cq, OtherHandler&& on_other) noexcept {
        return session_.retire_and_drain(cq, std::forward<OtherHandler>(on_other));
    }

    template <typename OtherHandler, typename IdleFn>
    [[nodiscard]] Status retire_and_drain(CompletionQueue& cq,
                                          OtherHandler&& on_other,
                                          IdleFn&& on_idle) noexcept {
        return session_.retire_and_drain(
            cq, std::forward<OtherHandler>(on_other), std::forward<IdleFn>(on_idle));
    }

    [[nodiscard]] Status mark_dedicated_cq_destroyed() noexcept {
        return session_.mark_dedicated_cq_destroyed();
    }

    [[nodiscard]] Status reset_if_retired() noexcept { return session_.reset_if_retired(); }

    [[nodiscard]] RawManualPullSession& raw() noexcept { return session_; }
    [[nodiscard]] const RawManualPullSession& raw() const noexcept { return session_; }

private:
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
            detail::fatal_dtor_error("ManualPullSession::sink_taken_with_error", st.error());
        }
        return st.raw_code();
    }

    template <auto SinkFn>
    static slc_err_t nttp_sink_trampoline(
        uint64_t ordinal, void* artifact, void* sink_ctx) noexcept {
        (void)sink_ctx;
        using Fn = decltype(SinkFn);
        if constexpr (detail::is_nothrow_manual_pull_sink_v<Fn, T, Deleter>) {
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

    RawManualPullSession session_{};
};

} // namespace cxx
} // namespace sluice

#endif // SLUICE_CXX_COMMITTER_HPP
