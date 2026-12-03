#ifndef SLUICE_CORE_WORKER_SLOT_H
#define SLUICE_CORE_WORKER_SLOT_H

#include <sluice/sluice_c.h>

#include <cstddef>
#include <cstdint>
#include <type_traits>

namespace sluice {
namespace core {

struct alignas(32) TlsSlotState {
    void*    engine;
    void*    timer_heap;
    uint32_t slot_id;
    uint16_t borrowed;
    uint8_t  pass_raw_ws;
    uint8_t  flags; /* bit 0: in_timer_thread */
    uint32_t callback_depth;
    uint32_t reserved_u32;
};

static_assert(sizeof(TlsSlotState) == 32, "TLS slot state must be 32 bytes");
static_assert(std::is_trivial<TlsSlotState>::value, "TLS slot state must be trivial POD");

#if defined(_WIN32)
extern thread_local TlsSlotState g_tls_slot;
#else
extern __thread TlsSlotState g_tls_slot;
#endif

inline TlsSlotState& current_tls_slot() noexcept {
    return g_tls_slot;
}

inline const TlsSlotState* try_current_tls_slot() noexcept {
    return &g_tls_slot;
}

inline constexpr uint8_t kTlsFlagInTimerThread = 0x01u;

inline bool tls_in_any_timer_thread() noexcept {
    return (g_tls_slot.flags & kTlsFlagInTimerThread) != 0u;
}

inline bool tls_is_timer_heap(const void* heap) noexcept {
    return heap != nullptr && g_tls_slot.timer_heap == heap;
}

inline void tls_set_timer_heap(void* heap) noexcept {
    g_tls_slot.timer_heap = heap;
    if (heap != nullptr) {
        g_tls_slot.flags = static_cast<uint8_t>(g_tls_slot.flags | kTlsFlagInTimerThread);
    } else {
        g_tls_slot.flags = static_cast<uint8_t>(g_tls_slot.flags & ~kTlsFlagInTimerThread);
    }
}

/*
 * Universal Non-Blocking Callback Law: true while executing ANY Sluice-dispatched user callback
 * (WorkerSlot ops.init/destroy/on_task_enter/on_task_leave, task destroy_ctx, Gate complete_fn,
 * Lane leaf_fn/done_cb/init_permit/destroy_permit, Committer sink_fn/destroy_artifact,
 * Group poll_fn, CQ wake_fn, Engine broadcast_closing_to_children, or ANY TimerHeap thread).
 */
inline bool tls_in_any_sluice_callback() noexcept {
    return g_tls_slot.callback_depth != 0u || tls_in_any_timer_thread();
}

struct TlsCallbackScope {
    TlsCallbackScope() noexcept {
        ++g_tls_slot.callback_depth;
    }

    ~TlsCallbackScope() noexcept {
        if (g_tls_slot.callback_depth > 0u) {
            --g_tls_slot.callback_depth;
        }
    }

    TlsCallbackScope(const TlsCallbackScope&) = delete;
    TlsCallbackScope& operator=(const TlsCallbackScope&) = delete;
};

struct alignas(128) WorkerSlot {
    uint32_t slot_id = 0;
    bool initialized = false;
    bool has_ops = false;
    slc_slot_workspace_ops_t ops{};
    void* workspace = nullptr;

    slc_err_t init(uint32_t id, const slc_slot_workspace_ops_t* in_ops) noexcept;
    void destroy() noexcept;

    bool on_task_enter(bool pass_raw_slot_ws, uint64_t expected_fork_gen) noexcept;
    bool on_task_leave(uint64_t expected_fork_gen) noexcept;

    slc_err_t borrow(uint64_t expected_type_tag, uint32_t* out_slot_id, void** out_ws) noexcept;
    slc_err_t unborrow() noexcept;
};

static_assert(alignof(WorkerSlot) == 128, "WorkerSlot must be 128-byte aligned");

} // namespace core
} // namespace sluice

#endif // SLUICE_CORE_WORKER_SLOT_H
