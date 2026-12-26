SLUICE_IPC_1.0 {
  global:
    slc_ipc_abi_version;
    slc_ipc_required_bytes;
    slc_ipc_region_create_anonymous;
    slc_ipc_region_from_fd;
    slc_ipc_region_open_named;
    slc_ipc_region_unlink_named;
    slc_ipc_region_data;
    slc_ipc_region_size;
    slc_ipc_region_native_fd;
    slc_ipc_region_destroy;
    slc_ipc_ring_init;
    slc_ipc_ring_attach;
    slc_ipc_ring_destroy;
    slc_ipc_ring_capacity;
    slc_ipc_ring_max_payload_bytes;
    slc_ipc_ring_try_reserve;
    slc_ipc_ring_commit;
    slc_ipc_ring_try_peek;
    slc_ipc_ring_consume;
    slc_ipc_ring_close_producer;
    slc_ipc_ring_close_consumer;
    slc_ipc_ring_wait_readable;
    slc_ipc_ring_wait_writable;
    slc_ipc_ring_set_wake_fds;
    slc_ipc_ring_stats;
    slc_ipc_ring_register_peer;
    slc_ipc_ring_touch_heartbeat;
    slc_ipc_ring_mark_peer_dead;
    slc_ipc_ring_reset_epoch;
    extern "C++" {
      sluice::ipc::*;
    };
  local:
    *;
};

SLUICE_IPC_1.1 {
  global:
    slc_ipc_slab_required_bytes;
    slc_ipc_slab_init;
    slc_ipc_slab_attach;
    slc_ipc_slab_destroy;
    slc_ipc_slab_try_alloc;
    slc_ipc_slab_resolve;
    slc_ipc_slab_retain;
    slc_ipc_slab_release;
    slc_ipc_slab_reclaim_dead_peer;
    slc_ipc_slab_stats;
} SLUICE_IPC_1.0;

SLUICE_IPC_1.2 {
  global:
    slc_ipc_slab_try_alloc_owned;
    slc_ipc_slab_reclaim_owner;
} SLUICE_IPC_1.1;
