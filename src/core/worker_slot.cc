#include "core/worker_slot.h"

#include "core/abi_utils.h"
#include "core/fork_guard.h"

#include <algorithm>
#include <cstddef>
#include <cstring>

#if defined(__SANITIZE_ADDRESS__)
#  define SLC_HAS_ASAN 1
#elif defined(__has_feature)
#  if __has_feature(address_sanitizer)
#    define SLC_HAS_ASAN 1
#  endif
#endif

#if defined(SLC_HAS_ASAN)
#  include <sanitizer/asan_interface.h>
#endif

namespace sluice {
namespace core {

#if defined(_WIN32)
thread_local TlsSlotState g_tls_slot = {nullptr, nullptr, 0u, 0u, 0u, 0u, 0u, 0u};
#else
__thread TlsSlotState g_tls_slot = {nullptr, nullptr, 0u, 0u, 0u, 0u, 0u, 0u};
#endif

namespace {

constexpr size_t kWorkspaceOpsBoundaries[] = {
    offsetof(slc_slot_workspace_ops_t, abi_version) + sizeof(uint32_t),
    offsetof(slc_slot_workspace_ops_t, type_tag) + sizeof(uint64_t),
    offsetof(slc_slot_workspace_ops_t, workspace_bytes) + sizeof(size_t),
    offsetof(slc_slot_workspace_ops_t, user_ctx) + sizeof(void*),
    offsetof(slc_slot_workspace_ops_t, init) + sizeof(slc_err_t (*)(uint32_t, void*, void**)),
    offsetof(slc_slot_workspace_ops_t, destroy) + sizeof(void (*)(uint32_t, void*, void*)),
    offsetof(slc_slot_workspace_ops_t, on_task_enter) + sizeof(void (*)(uint32_t, void*, void*)),
    sizeof(slc_slot_workspace_ops_t),
};

inline void poison_region(void* ptr, size_t bytes) noexcept {
#if defined(SLC_HAS_ASAN)
    if (ptr != nullptr && bytes > 0) {
        __asan_poison_memory_region(ptr, bytes);
    }
#else
    (void)ptr;
    (void)bytes;
#endif
}

inline void unpoison_region(void* ptr, size_t bytes) noexcept {
#if defined(SLC_HAS_ASAN)
    if (ptr != nullptr && bytes > 0) {
        __asan_unpoison_memory_region(ptr, bytes);
    }
#else
    (void)ptr;
    (void)bytes;
#endif
}

} // namespace

slc_err_t WorkerSlot::init(uint32_t id, const slc_slot_workspace_ops_t* in_ops) noexcept {
    slot_id = id;
    initialized = false;
    has_ops = false;
    workspace = nullptr;
    std::memset(&ops, 0, sizeof(ops));

    if (in_ops == nullptr) {
        initialized = true;
        return SLC_OK;
    }

    if (in_ops->struct_size < kMinStructHeaderBytes ||
        !is_major_abi_compatible(in_ops->abi_version)) {
        return SLC_ERR_ABI_MISMATCH;
    }

    const size_t copy_bytes = floor_struct_size(
        static_cast<size_t>(in_ops->struct_size), sizeof(ops), kWorkspaceOpsBoundaries);
    std::memcpy(&ops, in_ops, copy_bytes);
    has_ops = true;

    if (ops.init != nullptr) {
        slc_err_t rc = SLC_OK;
        {
            TlsCallbackScope cb_scope;
            rc = ops.init(slot_id, ops.user_ctx, &workspace);
        }
        if (rc != SLC_OK) {
            workspace = nullptr;
            return rc;
        }
    }

    initialized = true;
    poison_region(workspace, ops.workspace_bytes);
    return SLC_OK;
}

void WorkerSlot::destroy() noexcept {
    if (!initialized) {
        return;
    }
    unpoison_region(workspace, ops.workspace_bytes);
    if (has_ops && ops.destroy != nullptr) {
        TlsCallbackScope cb_scope;
        ops.destroy(slot_id, ops.user_ctx, workspace);
    }
    workspace = nullptr;
    initialized = false;
    has_ops = false;
    std::memset(&ops, 0, sizeof(ops));
}

bool WorkerSlot::on_task_enter(bool pass_raw_slot_ws, uint64_t expected_fork_gen) noexcept {
    if (!initialized) {
        return fork_guard_generation() == expected_fork_gen;
    }
    if (has_ops && ops.on_task_enter != nullptr) {
        TlsSlotState& tls = current_tls_slot();
        const uint8_t prev_pass_raw = tls.pass_raw_ws;
        /* Hooks receive raw workspace access regardless of whether the task itself is scoped. */
        tls.pass_raw_ws = 1u;
        unpoison_region(workspace, ops.workspace_bytes);
        {
            TlsCallbackScope cb_scope;
            ops.on_task_enter(slot_id, ops.user_ctx, workspace);
        }
        if (fork_guard_generation() != expected_fork_gen) {
            return false;
        }
        if (tls.borrowed != 0) {
            (void)unborrow();
        }
        tls.pass_raw_ws = prev_pass_raw;
        if (!pass_raw_slot_ws) {
            poison_region(workspace, ops.workspace_bytes);
        }
    } else if (pass_raw_slot_ws) {
        unpoison_region(workspace, ops.workspace_bytes);
    } else {
        poison_region(workspace, ops.workspace_bytes);
    }
    return fork_guard_generation() == expected_fork_gen;
}

bool WorkerSlot::on_task_leave(uint64_t expected_fork_gen) noexcept {
    if (!initialized) {
        return fork_guard_generation() == expected_fork_gen;
    }
    if (has_ops && ops.on_task_leave != nullptr) {
        TlsSlotState& tls = current_tls_slot();
        const uint8_t prev_pass_raw = tls.pass_raw_ws;
        tls.pass_raw_ws = 1u;
        unpoison_region(workspace, ops.workspace_bytes);
        {
            TlsCallbackScope cb_scope;
            ops.on_task_leave(slot_id, ops.user_ctx, workspace);
        }
        if (fork_guard_generation() != expected_fork_gen) {
            return false;
        }
        if (tls.borrowed != 0) {
            (void)unborrow();
        }
        tls.pass_raw_ws = prev_pass_raw;
    }
    poison_region(workspace, ops.workspace_bytes);
    return fork_guard_generation() == expected_fork_gen;
}

slc_err_t WorkerSlot::borrow(uint64_t expected_type_tag,
                             uint32_t* out_slot_id,
                             void** out_ws) noexcept {
    if (!initialized || out_slot_id == nullptr || out_ws == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    if (expected_type_tag != 0 && (!has_ops || ops.type_tag != expected_type_tag)) {
        return SLC_ERR_TYPE_MISMATCH;
    }
    TlsSlotState& tls = current_tls_slot();
    if (tls.borrowed != 0) {
        return SLC_ERR_BUSY;
    }
    tls.borrowed = 1u;
    unpoison_region(workspace, ops.workspace_bytes);
    *out_slot_id = slot_id;
    *out_ws = workspace;
    return SLC_OK;
}

slc_err_t WorkerSlot::unborrow() noexcept {
    TlsSlotState& tls = current_tls_slot();
    if (tls.borrowed == 0) {
        return SLC_ERR_INVALID_ARG;
    }
    tls.borrowed = 0u;
    if (tls.pass_raw_ws == 0u) {
        poison_region(workspace, ops.workspace_bytes);
    }
    return SLC_OK;
}

} // namespace core
} // namespace sluice
