#ifndef SLUICE_CXX_COMMITTER_HPP
#define SLUICE_CXX_COMMITTER_HPP

#include <sluice/cxx/cq.hpp>
#include <sluice/cxx/engine.hpp>

#include <cassert>
#include <cstdint>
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
};

/**
 * RAII owner for slc_committer_t (requires C exclusive-ownership and non-callback thread on destroy).
 */
class OrderedCommitter {
public:
    using nothrow_sink_fn_t = slc_err_t (*)(uint32_t ordinal, void* artifact, void* sink_ctx) noexcept;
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

    [[nodiscard]] Status submit(uint32_t ordinal, void* artifact) noexcept {
        return status_from_raw(slc_committer_submit(handle_, ordinal, artifact));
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

} // namespace cxx
} // namespace sluice

#endif // SLUICE_CXX_COMMITTER_HPP
