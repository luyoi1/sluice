#include <sluice/ipc/ipc_c.h>
#include <sluice/ipc/peer_liveness.hpp>
#include <sluice/ipc/shm_region.hpp>
#include <sluice/ipc/shm_ring.hpp>
#include <sluice/ipc/shm_slab.hpp>

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <new>
#include <utility>

struct slc_ipc_region_s {
    sluice::ipc::ShmRegion region;
};

struct slc_ipc_ring_s {
    sluice::ipc::ShmRing ring;
};

struct slc_ipc_slab_s {
    sluice::ipc::ShmSlabPool pool;
};

static_assert(sizeof(slc_ipc_buf_desc_t) == sizeof(sluice::ipc::ShmBufDesc),
              "slc_ipc_buf_desc_t must match ShmBufDesc (24B)");

namespace {

constexpr uint32_t kKnownConfigFlags =
    SLC_IPC_FLAG_SHARED_FUTEX |
    SLC_IPC_FLAG_PEER_LIVENESS |
    SLC_IPC_FLAG_EVENTFD_WAKE |
    SLC_IPC_FLAG_URING_FUTEX;

[[nodiscard]] inline bool decode_role(uint32_t role, sluice::ipc::PeerRole& out) noexcept {
    if (role == SLC_IPC_ROLE_PRODUCER) {
        out = sluice::ipc::PeerRole::producer;
        return true;
    }
    if (role == SLC_IPC_ROLE_CONSUMER) {
        out = sluice::ipc::PeerRole::consumer;
        return true;
    }
    return false;
}

[[nodiscard]] inline sluice::ipc::ShmBufDesc from_c_desc(const slc_ipc_buf_desc_t& c) noexcept {
    sluice::ipc::ShmBufDesc d{};
    d.pool_id = c.pool_id;
    d.slot_idx = c.slot_idx;
    d.generation = c.generation;
    d.flags = c.flags;
    d.offset = c.offset;
    d.length = c.length;
    return d;
}

[[nodiscard]] inline bool decode_shm_mode(uint32_t mode, sluice::ipc::ShmMode& out) noexcept {
    switch (mode) {
        case SLC_IPC_SHM_CREATE_EXCL:
            out = sluice::ipc::ShmMode::create_exclusive;
            return true;
        case SLC_IPC_SHM_CREATE_OR_OPEN:
            out = sluice::ipc::ShmMode::create_or_open;
            return true;
        case SLC_IPC_SHM_OPEN_EXISTING:
            out = sluice::ipc::ShmMode::open_existing;
            return true;
        default:
            return false;
    }
}

[[nodiscard]] inline slc_err_t map_status(sluice::cxx::Status st) noexcept {
    return st ? SLC_OK : sluice::cxx::to_raw(st.error());
}

} // namespace

extern "C" {

uint32_t slc_ipc_abi_version(void) {
    return SLC_IPC_ABI_VERSION_1_2;
}

uint64_t slc_ipc_required_bytes(uint64_t data_capacity) {
    return sluice::ipc::ShmRing::required_bytes(data_capacity);
}

slc_err_t slc_ipc_region_create_anonymous(
    size_t bytes, const char* debug_name, slc_ipc_region_t* out) {
    if (out == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    *out = nullptr;
    auto exp = sluice::ipc::ShmRegion::create_anonymous(bytes, debug_name);
    if (!exp.has_value()) {
        return sluice::cxx::to_raw(exp.error());
    }
    auto* handle = new (std::nothrow) slc_ipc_region_s{std::move(*exp)};
    if (handle == nullptr) {
        return SLC_ERR_NO_MEM;
    }
    *out = handle;
    return SLC_OK;
}

slc_err_t slc_ipc_region_from_fd(
    int fd, size_t bytes, bool take_ownership, slc_ipc_region_t* out) {
    if (out == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    *out = nullptr;
    auto exp = sluice::ipc::ShmRegion::from_fd(fd, bytes, take_ownership);
    if (!exp.has_value()) {
        return sluice::cxx::to_raw(exp.error());
    }
    auto* handle = new (std::nothrow) slc_ipc_region_s{std::move(*exp)};
    if (handle == nullptr) {
        return SLC_ERR_NO_MEM;
    }
    *out = handle;
    return SLC_OK;
}

slc_err_t slc_ipc_region_open_named(
    const char* name, size_t bytes, uint32_t mode, slc_ipc_region_t* out) {
    if (out == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    *out = nullptr;
    sluice::ipc::ShmMode shm_mode = sluice::ipc::ShmMode::open_existing;
    if (!decode_shm_mode(mode, shm_mode)) {
        return SLC_ERR_INVALID_ARG;
    }
    auto exp = sluice::ipc::ShmRegion::open_named(name, bytes, shm_mode);
    if (!exp.has_value()) {
        return sluice::cxx::to_raw(exp.error());
    }
    auto* handle = new (std::nothrow) slc_ipc_region_s{std::move(*exp)};
    if (handle == nullptr) {
        return SLC_ERR_NO_MEM;
    }
    *out = handle;
    return SLC_OK;
}

slc_err_t slc_ipc_region_unlink_named(const char* name) {
    return map_status(sluice::ipc::ShmRegion::unlink_named(name));
}

void* slc_ipc_region_data(slc_ipc_region_t region) {
    if (region == nullptr || !region->region.valid()) {
        return nullptr;
    }
    return static_cast<void*>(region->region.data());
}

size_t slc_ipc_region_size(slc_ipc_region_t region) {
    if (region == nullptr || !region->region.valid()) {
        return 0u;
    }
    return region->region.size();
}

int slc_ipc_region_native_fd(slc_ipc_region_t region) {
    if (region == nullptr) {
        return -1;
    }
    return region->region.native_fd();
}

void slc_ipc_region_destroy(slc_ipc_region_t region) {
    delete region;
}

slc_err_t slc_ipc_ring_init(
    void* base, size_t bytes, const slc_ipc_config_t* cfg, slc_ipc_ring_t* out) {
    if (out == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    *out = nullptr;
    if (base == nullptr || cfg == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    if (cfg->struct_size != sizeof(slc_ipc_config_t)) {
        return SLC_ERR_ABI_MISMATCH;
    }
    if ((cfg->flags & ~kKnownConfigFlags) != 0u) {
        return SLC_ERR_INVALID_ARG;
    }

    sluice::ipc::IpcConfig cpp_cfg{};
    cpp_cfg.data_capacity = cfg->data_capacity;
    cpp_cfg.enable_shared_futex = (cfg->flags & SLC_IPC_FLAG_SHARED_FUTEX) != 0u;
    cpp_cfg.enable_peer_liveness = (cfg->flags & SLC_IPC_FLAG_PEER_LIVENESS) != 0u;
    cpp_cfg.enable_eventfd_wake = (cfg->flags & SLC_IPC_FLAG_EVENTFD_WAKE) != 0u;
    cpp_cfg.enable_uring_futex = (cfg->flags & SLC_IPC_FLAG_URING_FUTEX) != 0u;

    auto exp = sluice::ipc::ShmRing::init(static_cast<std::byte*>(base), bytes, cpp_cfg);
    if (!exp.has_value()) {
        return sluice::cxx::to_raw(exp.error());
    }
    auto* handle = new (std::nothrow) slc_ipc_ring_s{std::move(*exp)};
    if (handle == nullptr) {
        return SLC_ERR_NO_MEM;
    }
    *out = handle;
    return SLC_OK;
}

slc_err_t slc_ipc_ring_attach(
    void* base, size_t bytes, slc_ipc_ring_t* out) {
    if (out == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    *out = nullptr;
    if (base == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    auto exp = sluice::ipc::ShmRing::attach(static_cast<std::byte*>(base), bytes);
    if (!exp.has_value()) {
        return sluice::cxx::to_raw(exp.error());
    }
    auto* handle = new (std::nothrow) slc_ipc_ring_s{std::move(*exp)};
    if (handle == nullptr) {
        return SLC_ERR_NO_MEM;
    }
    *out = handle;
    return SLC_OK;
}

void slc_ipc_ring_destroy(slc_ipc_ring_t ring) {
    delete ring;
}

uint64_t slc_ipc_ring_capacity(slc_ipc_ring_t ring) {
    if (ring == nullptr) {
        return 0u;
    }
    return ring->ring.capacity();
}

uint64_t slc_ipc_ring_max_payload_bytes(slc_ipc_ring_t ring) {
    if (ring == nullptr) {
        return 0u;
    }
    return ring->ring.max_payload_bytes();
}

slc_err_t slc_ipc_ring_try_reserve(
    slc_ipc_ring_t ring, uint32_t len, uint32_t user_flags, slc_ipc_reservation_t* out) {
    if (ring == nullptr || out == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    std::memset(out, 0, sizeof(*out));
    auto exp = ring->ring.try_reserve(len, user_flags);
    if (!exp.has_value()) {
        return sluice::cxx::to_raw(exp.error());
    }
    const auto& r = *exp;
    out->payload = static_cast<void*>(r.payload.data());
    out->start_w = r.start_w;
    out->frame_offset = r.frame_offset;
    out->next_write_pos = r.next_write_pos;
    out->payload_len = r.payload_len;
    out->user_flags = r.user_flags;
    out->skip_bytes = r.skip_bytes;
    out->has_skip = r.has_skip ? 1u : 0u;
    out->active = r.active ? 1u : 0u;
    out->reserved[0] = 0u;
    out->reserved[1] = 0u;
    return SLC_OK;
}

slc_err_t slc_ipc_ring_commit(
    slc_ipc_ring_t ring, slc_ipc_reservation_t* res) {
    if (ring == nullptr || res == nullptr || res->active == 0u) {
        return SLC_ERR_INVALID_ARG;
    }
    sluice::ipc::ShmRing::Reservation r{};
    r.payload = sluice::cxx::Span<std::byte>(
        static_cast<std::byte*>(res->payload), res->payload_len);
    r.start_w = res->start_w;
    r.frame_offset = res->frame_offset;
    r.next_write_pos = res->next_write_pos;
    r.payload_len = res->payload_len;
    r.user_flags = res->user_flags;
    r.skip_bytes = res->skip_bytes;
    r.has_skip = (res->has_skip != 0u);
    r.active = true;

    ring->ring.commit(r);
    res->active = 0u;
    res->payload = nullptr;
    return SLC_OK;
}

slc_err_t slc_ipc_ring_try_peek(
    slc_ipc_ring_t ring, slc_ipc_frame_view_t* out) {
    if (ring == nullptr || out == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    std::memset(out, 0, sizeof(*out));
    auto exp = ring->ring.try_peek();
    if (!exp.has_value()) {
        return sluice::cxx::to_raw(exp.error());
    }
    const auto& fv = *exp;
    out->payload = static_cast<const void*>(fv.payload.data());
    out->next_read_pos = fv.next_read_pos;
    out->payload_len = fv.payload_len;
    out->user_flags = fv.user_flags;
    out->active = fv.active ? 1u : 0u;
    return SLC_OK;
}

slc_err_t slc_ipc_ring_consume(
    slc_ipc_ring_t ring, slc_ipc_frame_view_t* fv) {
    if (ring == nullptr || fv == nullptr || fv->active == 0u) {
        return SLC_ERR_INVALID_ARG;
    }
    sluice::ipc::ShmRing::FrameView view{};
    view.payload = sluice::cxx::Span<const std::byte>(
        static_cast<const std::byte*>(fv->payload), fv->payload_len);
    view.next_read_pos = fv->next_read_pos;
    view.payload_len = fv->payload_len;
    view.user_flags = fv->user_flags;
    view.active = true;

    ring->ring.consume(view);
    fv->active = 0u;
    fv->payload = nullptr;
    return SLC_OK;
}

slc_err_t slc_ipc_ring_close_producer(slc_ipc_ring_t ring) {
    if (ring == nullptr || !ring->ring.valid()) {
        return SLC_ERR_INVALID_ARG;
    }
    ring->ring.close_producer();
    return SLC_OK;
}

slc_err_t slc_ipc_ring_close_consumer(slc_ipc_ring_t ring) {
    if (ring == nullptr || !ring->ring.valid()) {
        return SLC_ERR_INVALID_ARG;
    }
    ring->ring.close_consumer();
    return SLC_OK;
}

slc_err_t slc_ipc_ring_wait_readable(slc_ipc_ring_t ring, uint64_t timeout_ns) {
    if (ring == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    return map_status(ring->ring.wait_readable(timeout_ns));
}

slc_err_t slc_ipc_ring_wait_writable(
    slc_ipc_ring_t ring, uint64_t min_free_bytes, uint64_t timeout_ns) {
    if (ring == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    return map_status(ring->ring.wait_writable(min_free_bytes, timeout_ns));
}

slc_err_t slc_ipc_ring_set_wake_fds(
    slc_ipc_ring_t ring, int wake_write_fd, int wake_read_fd) {
    if (ring == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    return map_status(ring->ring.set_wake_fds(wake_write_fd, wake_read_fd));
}

slc_err_t slc_ipc_ring_stats(slc_ipc_ring_t ring, slc_ipc_stats_t* out) {
    if (ring == nullptr || out == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    if (out->struct_size != sizeof(slc_ipc_stats_t)) {
        return SLC_ERR_ABI_MISMATCH;
    }
    auto exp = ring->ring.stats();
    if (!exp.has_value()) {
        return sluice::cxx::to_raw(exp.error());
    }
    const auto& s = *exp;
    std::memset(out, 0, sizeof(*out));
    out->struct_size = sizeof(slc_ipc_stats_t);
    out->reset_gen = s.reset_gen;
    out->data_capacity = s.data_capacity;
    out->write_pos = s.write_pos;
    out->read_pos = s.read_pos;
    out->used_bytes = s.used_bytes;
    out->frames_committed = s.frames_committed;
    out->bytes_committed = s.bytes_committed;
    out->frames_consumed = s.frames_consumed;
    out->bytes_consumed = s.bytes_consumed;
    out->epoch = s.epoch;
    out->producer_heartbeat_ns = s.producer_heartbeat_ns;
    out->consumer_heartbeat_ns = s.consumer_heartbeat_ns;
    out->producer_pid = s.producer_pid;
    out->consumer_pid = s.consumer_pid;
    out->liveness_flags = s.liveness_flags;
    out->producer_closed = s.producer_closed ? 1u : 0u;
    out->consumer_closed = s.consumer_closed ? 1u : 0u;
    out->reserved[0] = 0u;
    out->reserved[1] = 0u;
    return SLC_OK;
}

slc_err_t slc_ipc_ring_register_peer(
    slc_ipc_ring_t ring, uint32_t role, uint32_t pid) {
    if (ring == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    sluice::ipc::PeerRole r = sluice::ipc::PeerRole::producer;
    if (!decode_role(role, r)) {
        return SLC_ERR_INVALID_ARG;
    }
    return map_status(ring->ring.register_peer(r, pid));
}

slc_err_t slc_ipc_ring_touch_heartbeat(
    slc_ipc_ring_t ring, uint32_t role, uint64_t now_ns) {
    if (ring == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    sluice::ipc::PeerRole r = sluice::ipc::PeerRole::producer;
    if (!decode_role(role, r)) {
        return SLC_ERR_INVALID_ARG;
    }
    return map_status(ring->ring.touch_heartbeat(r, now_ns));
}

slc_err_t slc_ipc_ring_mark_peer_dead(slc_ipc_ring_t ring, uint32_t role) {
    if (ring == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    sluice::ipc::PeerRole r = sluice::ipc::PeerRole::producer;
    if (!decode_role(role, r)) {
        return SLC_ERR_INVALID_ARG;
    }
    return map_status(ring->ring.mark_peer_dead(r));
}

slc_err_t slc_ipc_ring_reset_epoch(slc_ipc_ring_t ring) {
    if (ring == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    return map_status(ring->ring.reset_epoch());
}

/* ---- SLUICE_IPC_1.1 Shared-Memory Slab Pool (10 symbols) ---- */

uint64_t slc_ipc_slab_required_bytes(uint32_t slot_bytes, uint32_t slot_count) {
    return sluice::ipc::ShmSlabPool::required_bytes(slot_bytes, slot_count);
}

slc_err_t slc_ipc_slab_init(
    void* base, size_t bytes, const slc_ipc_slab_config_t* cfg, slc_ipc_slab_t* out) {
    if (out == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    *out = nullptr;
    if (base == nullptr || cfg == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    if (cfg->struct_size != sizeof(slc_ipc_slab_config_t)) {
        return SLC_ERR_ABI_MISMATCH;
    }
    if (cfg->reserved != 0u) {
        return SLC_ERR_INVALID_ARG;
    }
    sluice::ipc::ShmSlabConfig cpp_cfg{};
    cpp_cfg.pool_id = cfg->pool_id;
    cpp_cfg.slot_bytes = cfg->slot_bytes;
    cpp_cfg.slot_count = cfg->slot_count;
    cpp_cfg.flags = cfg->flags;
    auto exp = sluice::ipc::ShmSlabPool::init(static_cast<std::byte*>(base), bytes, cpp_cfg);
    if (!exp.has_value()) {
        return sluice::cxx::to_raw(exp.error());
    }
    auto* handle = new (std::nothrow) slc_ipc_slab_s{std::move(*exp)};
    if (handle == nullptr) {
        return SLC_ERR_NO_MEM;
    }
    *out = handle;
    return SLC_OK;
}

slc_err_t slc_ipc_slab_attach(void* base, size_t bytes, slc_ipc_slab_t* out) {
    if (out == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    *out = nullptr;
    if (base == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    auto exp = sluice::ipc::ShmSlabPool::attach(static_cast<std::byte*>(base), bytes);
    if (!exp.has_value()) {
        return sluice::cxx::to_raw(exp.error());
    }
    auto* handle = new (std::nothrow) slc_ipc_slab_s{std::move(*exp)};
    if (handle == nullptr) {
        return SLC_ERR_NO_MEM;
    }
    *out = handle;
    return SLC_OK;
}

void slc_ipc_slab_destroy(slc_ipc_slab_t slab) {
    delete slab;
}

slc_err_t slc_ipc_slab_try_alloc(
    slc_ipc_slab_t slab,
    uint32_t owner_role,
    uint32_t length,
    uint32_t flags,
    slc_ipc_buf_desc_t* out_desc,
    void** out_ptr) {
    if (slab == nullptr || out_desc == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    sluice::ipc::PeerRole role = sluice::ipc::PeerRole::producer;
    if (!decode_role(owner_role, role)) {
        return SLC_ERR_INVALID_ARG;
    }
    std::memset(out_desc, 0, sizeof(*out_desc));
    if (out_ptr != nullptr) {
        *out_ptr = nullptr;
    }
    sluice::cxx::Span<std::byte> slice{};
    auto exp = slab->pool.try_alloc(role, length, flags, slice, 0u);
    if (!exp.has_value()) {
        return sluice::cxx::to_raw(exp.error());
    }
    out_desc->pool_id = exp->pool_id;
    out_desc->slot_idx = exp->slot_idx;
    out_desc->generation = exp->generation;
    out_desc->flags = exp->flags;
    out_desc->offset = exp->offset;
    out_desc->length = exp->length;
    if (out_ptr != nullptr) {
        *out_ptr = static_cast<void*>(slice.data());
    }
    return SLC_OK;
}

slc_err_t slc_ipc_slab_resolve(
    slc_ipc_slab_t slab, const slc_ipc_buf_desc_t* desc, void** out_ptr) {
    if (slab == nullptr || desc == nullptr || out_ptr == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    *out_ptr = nullptr;
    auto exp = slab->pool.resolve(from_c_desc(*desc));
    if (!exp.has_value()) {
        return sluice::cxx::to_raw(exp.error());
    }
    *out_ptr = static_cast<void*>(exp->data());
    return SLC_OK;
}

slc_err_t slc_ipc_slab_retain(slc_ipc_slab_t slab, const slc_ipc_buf_desc_t* desc) {
    if (slab == nullptr || desc == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    return map_status(slab->pool.retain(from_c_desc(*desc)));
}

slc_err_t slc_ipc_slab_release(slc_ipc_slab_t slab, const slc_ipc_buf_desc_t* desc) {
    if (slab == nullptr || desc == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    return map_status(slab->pool.release(from_c_desc(*desc)));
}

slc_err_t slc_ipc_slab_reclaim_dead_peer(
    slc_ipc_slab_t slab, uint32_t dead_role, uint32_t* out_reclaimed) {
    if (slab == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    sluice::ipc::PeerRole role = sluice::ipc::PeerRole::producer;
    if (!decode_role(dead_role, role)) {
        return SLC_ERR_INVALID_ARG;
    }
    auto exp = slab->pool.reclaim_dead_peer_slots(role);
    if (!exp.has_value()) {
        return sluice::cxx::to_raw(exp.error());
    }
    if (out_reclaimed != nullptr) {
        *out_reclaimed = *exp;
    }
    return SLC_OK;
}

slc_err_t slc_ipc_slab_stats(slc_ipc_slab_t slab, slc_ipc_slab_stats_t* out) {
    if (slab == nullptr || out == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    if (out->struct_size != sizeof(slc_ipc_slab_stats_t)) {
        return SLC_ERR_ABI_MISMATCH;
    }
    auto exp = slab->pool.stats();
    if (!exp.has_value()) {
        return sluice::cxx::to_raw(exp.error());
    }
    std::memset(out, 0, sizeof(*out));
    out->struct_size = sizeof(slc_ipc_slab_stats_t);
    out->pool_id = exp->pool_id;
    out->slot_bytes = exp->slot_bytes;
    out->slot_count = exp->slot_count;
    out->active_slots = exp->active_slots;
    out->epoch = exp->epoch;
    out->alloc_count = exp->alloc_count;
    out->release_count = exp->release_count;
    out->reclaim_count = exp->reclaim_count;
    return SLC_OK;
}

/* ---- SLUICE_IPC_1.2 Per-Worker Owner Isolation (2 symbols -> 41 total) ---- */

slc_err_t slc_ipc_slab_try_alloc_owned(
    slc_ipc_slab_t slab,
    uint8_t owner_id,
    uint32_t length,
    uint32_t flags,
    slc_ipc_buf_desc_t* out_desc,
    void** out_ptr) {
    if (out_desc != nullptr) {
        std::memset(out_desc, 0, sizeof(*out_desc));
    }
    if (out_ptr != nullptr) {
        *out_ptr = nullptr;
    }
    if (slab == nullptr || out_desc == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    sluice::cxx::Span<std::byte> slice{};
    auto exp = slab->pool.try_alloc_owned(owner_id, length, flags, slice, 0u);
    if (!exp.has_value()) {
        return sluice::cxx::to_raw(exp.error());
    }
    out_desc->pool_id = exp->pool_id;
    out_desc->slot_idx = exp->slot_idx;
    out_desc->generation = exp->generation;
    out_desc->flags = exp->flags;
    out_desc->offset = exp->offset;
    out_desc->length = exp->length;
    if (out_ptr != nullptr) {
        *out_ptr = static_cast<void*>(slice.data());
    }
    return SLC_OK;
}

slc_err_t slc_ipc_slab_reclaim_owner(
    slc_ipc_slab_t slab, uint8_t owner_id, uint32_t* out_reclaimed) {
    if (out_reclaimed != nullptr) {
        *out_reclaimed = 0u;
    }
    if (slab == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    auto exp = slab->pool.reclaim_owner_slots(owner_id);
    if (!exp.has_value()) {
        return sluice::cxx::to_raw(exp.error());
    }
    if (out_reclaimed != nullptr) {
        *out_reclaimed = *exp;
    }
    return SLC_OK;
}

} /* extern "C" */
