#ifndef SLUICE_CORE_COMPLETION_QUEUE_H
#define SLUICE_CORE_COMPLETION_QUEUE_H

#include "core/cacheline.h"
#include "core/fork_guard.h"
#include "core/platform_thread.h"

#include <sluice/sluice_c.h>

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <new>
#include <type_traits>

namespace sluice {
namespace core {

struct CqLink {
    std::atomic<CqLink*> next{nullptr};
    uint32_t             kind = 0;
    std::atomic<uint32_t> state{0};
};

struct CqNode {
    CqLink   link;
    int32_t  op_ec = 0;
    int32_t  leaf_rc = 0;
    void*    user_ctx = nullptr;
    uint64_t user_tag = 0;
    void*    aux_ptr = nullptr;
};

static_assert(std::atomic<CqLink*>::is_always_lock_free,
              "atomic<CqLink*> must be lock-free");
static_assert(std::atomic<uint32_t>::is_always_lock_free,
              "atomic<uint32_t> must be lock-free");
static_assert(std::atomic<uint64_t>::is_always_lock_free,
              "atomic<uint64_t> must be lock-free");
static_assert(std::atomic<bool>::is_always_lock_free,
              "atomic<bool> must be lock-free");
static_assert(sizeof(std::atomic<uint32_t>) == 4u,
              "atomic<uint32_t> must be 4 bytes");
static_assert(sizeof(std::atomic<CqLink*>) == sizeof(void*),
              "atomic<CqLink*> must match pointer size");
static_assert((sizeof(void*) == 8u && sizeof(CqLink) == 16u) ||
              (sizeof(void*) == 4u && sizeof(CqLink) == 12u),
              "CqLink must be 16 bytes (64-bit) or 12 bytes (32-bit)");
static_assert((sizeof(void*) == 8u && sizeof(CqNode) == 48u) ||
              (sizeof(void*) == 4u && sizeof(CqNode) <= sizeof(slc_cq_node_t)),
              "CqNode must be 48 bytes (64-bit) and fit in slc_cq_node_t (32-bit)");
static_assert(alignof(CqNode) <= 8u,
              "CqNode alignment must not exceed 8 bytes");
static_assert(offsetof(CqNode, link) == 0u,
              "CqNode::link must be at offset 0");
static_assert(std::is_standard_layout<CqNode>::value &&
              std::is_trivially_destructible<CqNode>::value,
              "CqNode must be standard-layout and trivially destructible");

class CompletionQueueCore {
public:
    static constexpr uint64_t kClosed = 1ULL << 63;
    static constexpr uint64_t kWait   = 1ULL << 63;
    static constexpr uint32_t kIdle   = 0x534C4944u;
    static constexpr uint32_t kArmed  = 0x534C4152u;

    static slc_err_t node_init(slc_cq_node_t* raw, size_t node_size) noexcept;
    static slc_err_t arm_cq_node(slc_cq_node_t* raw, CqNode** out) noexcept;
    static slc_err_t create(const slc_cq_options_t* opts, CompletionQueueCore** out) noexcept;

    CompletionQueueCore(const CompletionQueueCore&) = delete;
    CompletionQueueCore& operator=(const CompletionQueueCore&) = delete;

    bool is_fork_poisoned() const noexcept {
        return fork_guard_generation() != create_fork_gen_;
    }

    bool is_closed() const noexcept {
        return (bs_.load(std::memory_order_acquire) & kClosed) != 0u;
    }

    bool try_add_binding() noexcept {
        for (uint64_t c = bs_.load(std::memory_order_acquire);;) {
            if ((c & kClosed) != 0u) {
                return false;
            }
            if (bs_.compare_exchange_weak(
                    c, c + 1u, std::memory_order_acq_rel, std::memory_order_acquire)) {
                return true;
            }
        }
    }

    /* NEVER access `this` after release_binding()! */
    void release_binding() noexcept {
        bs_.fetch_sub(1u, std::memory_order_acq_rel);
    }

    /* Must be called outside L0-L2 locks; NEVER access `n` or `this` after! */
    [[nodiscard]] bool enqueue_link(CqLink* n) noexcept;

    /* Must be called outside L0-L2 locks; NEVER access nodes or `this` after!
     * Precondition: batch_head..batch_tail is an intrusive chain of `count >= 1`
     * CqLink nodes with batch_tail->next == nullptr. */
    [[nodiscard]] bool enqueue_link_batch(CqLink* batch_head, CqLink* batch_tail,
                                          size_t count) noexcept;

    slc_err_t post(slc_cq_node_t* raw, void* user_ctx, uint64_t user_tag, slc_err_t op_ec) noexcept;
    size_t    drain(slc_cq_event_t* out_events, size_t max_events, uint32_t* out_flags) noexcept;
    slc_err_t get_stats(slc_cq_stats_t& out) const noexcept;
    slc_err_t close() noexcept;
    slc_err_t close_and_quiesce(uint64_t* out_active_bindings) noexcept;
    slc_err_t destroy() noexcept;

private:
    CompletionQueueCore(uint64_t fork_gen, slc_cq_wake_fn_t wake_fn, void* wake_ctx) noexcept
        : create_fork_gen_(fork_gen),
          wake_fn_(wake_fn),
          wake_ctx_(wake_ctx) {}
    ~CompletionQueueCore() noexcept = default;

    static void fill_event_and_detach(CqLink* pop, slc_cq_event_t& out_ev) noexcept;

    /* Z0: Read-only configuration */
    const uint64_t         create_fork_gen_;
    const slc_cq_wake_fn_t wake_fn_;
    void* const            wake_ctx_;

    /* Z1a: Producer MPSC head exchange line (16B <= 64B) */
    alignas(kCacheLineBytes) std::atomic<CqLink*> head_{&stub_};
    std::atomic<uint64_t>                         stat_posted_events_{0};

    /* Z1b: Producer wake-window fence line (16B <= 64B, isolated from head_ exchange) */
    alignas(kCacheLineBytes) std::atomic<uint64_t> ww_{0};
    std::atomic<uint64_t>                          stat_wake_count_{0};

    /* Z2: Producer/consumer shared line (F-02: stub_.next is written by producer on empty-queue push) */
    alignas(kCacheLineBytes) std::atomic<uint64_t> bs_{0};
    std::atomic<bool>                              wp_{false};
    CqLink                                         stub_{};

    /* Z3: Consumer-exclusive line (25B <= 64B) */
    alignas(kCacheLineBytes) CqLink* tail_{&stub_};
    std::atomic<uint64_t>            stat_popped_events_{0};
    std::atomic<uint64_t>            stat_transient_empty_count_{0};
    std::atomic<bool>                draining_guard_{false};

    /* Z4: Cold destroy synchronization */
    alignas(kCacheLineBytes) Mutex dmu_;
    CondVar                        dcv_;
};

} // namespace core
} // namespace sluice

#endif // SLUICE_CORE_COMPLETION_QUEUE_H
