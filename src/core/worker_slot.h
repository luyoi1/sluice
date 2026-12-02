#ifndef SLUICE_CORE_WORKER_SLOT_H
#define SLUICE_CORE_WORKER_SLOT_H

#include <sluice/sluice_c.h>

#include <cstddef>
#include <cstdint>
#include <type_traits>

namespace sluice {
namespace core {

struct alignas(16) TlsSlotState {
    void*    engine;
    uint32_t slot_id;
    uint16_t borrowed;
    uint8_t  pass_raw_ws;
    uint8_t  reserved;
};

static_assert(sizeof(TlsSlotState) == 16, "TLS slot state must be 16 bytes");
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
