#ifndef SLUICE_TELEMETRY_MODULE_USDT_HPP
#define SLUICE_TELEMETRY_MODULE_USDT_HPP

// Opt-in, zero-writable-global USDT probe macros for Sluice optional modules
// (`Sluice::net`, `Sluice::ipc`, `Sluice::control`, `Sluice::micro`, `Sluice::coro_ext`).
//
// Invariants:
//   - Compile switch `SLUICE_ENABLE_USDT` defaults to OFF (0).
//   - Strictly ZERO writable global state and ZERO USDT semaphore symbols:
//     probes expand directly to single-NOP `.note.stapsdt` ELF notes via
//     `STAP_PROBE*` (never `*_ENABLED` / semaphore globals) when
//     `-DSLUICE_ENABLE_USDT=1` on Linux with `<sys/sdt.h>`, and to zero-cost
//     no-op statements `(void)(...)` everywhere else.
//   - Strictly `-fno-exceptions -fno-rtti`, 0 heap allocations, 0 hidden threads,
//     0 Core ABI / `libsluice.so` symbol impact.

#include <cstdint>

#if defined(SLUICE_ENABLE_USDT) && (SLUICE_ENABLE_USDT) && defined(__linux__) && defined(__has_include)
#  if __has_include(<sys/sdt.h>)
#    include <sys/sdt.h>
#    define SLUICE_MODULE_USDT_ACTIVE 1
#  else
#    define SLUICE_MODULE_USDT_ACTIVE 0
#  endif
#else
#  define SLUICE_MODULE_USDT_ACTIVE 0
#endif

#if SLUICE_MODULE_USDT_ACTIVE

#if defined(__clang__)
#  define SLUICE_MODULE_USDT_DIAG_PUSH                                      \
      _Pragma("clang diagnostic push")                                       \
      _Pragma("clang diagnostic ignored \"-Wc++20-extensions\"")             \
      _Pragma("clang diagnostic ignored \"-Wgnu-zero-variadic-macro-arguments\"")
#  define SLUICE_MODULE_USDT_DIAG_POP _Pragma("clang diagnostic pop")
#else
#  define SLUICE_MODULE_USDT_DIAG_PUSH
#  define SLUICE_MODULE_USDT_DIAG_POP
#endif

#define SLUICE_MODULE_USDT_PROBE0(provider, name) \
    do {                                          \
        SLUICE_MODULE_USDT_DIAG_PUSH              \
        STAP_PROBE(provider, name);               \
        SLUICE_MODULE_USDT_DIAG_POP               \
    } while (0)

#define SLUICE_MODULE_USDT_PROBE1(provider, name, a1) \
    do {                                              \
        SLUICE_MODULE_USDT_DIAG_PUSH                  \
        STAP_PROBE1(provider, name, (a1));            \
        SLUICE_MODULE_USDT_DIAG_POP                   \
    } while (0)

#define SLUICE_MODULE_USDT_PROBE2(provider, name, a1, a2) \
    do {                                                  \
        SLUICE_MODULE_USDT_DIAG_PUSH                      \
        STAP_PROBE2(provider, name, (a1), (a2));          \
        SLUICE_MODULE_USDT_DIAG_POP                       \
    } while (0)

#define SLUICE_MODULE_USDT_PROBE3(provider, name, a1, a2, a3) \
    do {                                                      \
        SLUICE_MODULE_USDT_DIAG_PUSH                          \
        STAP_PROBE3(provider, name, (a1), (a2), (a3));        \
        SLUICE_MODULE_USDT_DIAG_POP                           \
    } while (0)

#define SLUICE_MODULE_USDT_PROBE4(provider, name, a1, a2, a3, a4) \
    do {                                                          \
        SLUICE_MODULE_USDT_DIAG_PUSH                              \
        STAP_PROBE4(provider, name, (a1), (a2), (a3), (a4));      \
        SLUICE_MODULE_USDT_DIAG_POP                               \
    } while (0)

#else

#define SLUICE_MODULE_USDT_PROBE0(provider, name) \
    do {                                          \
    } while (0)

#define SLUICE_MODULE_USDT_PROBE1(provider, name, a1) \
    do {                                              \
        (void)(a1);                                   \
    } while (0)

#define SLUICE_MODULE_USDT_PROBE2(provider, name, a1, a2) \
    do {                                                  \
        (void)(a1);                                       \
        (void)(a2);                                       \
    } while (0)

#define SLUICE_MODULE_USDT_PROBE3(provider, name, a1, a2, a3) \
    do {                                                      \
        (void)(a1);                                           \
        (void)(a2);                                           \
        (void)(a3);                                           \
    } while (0)

#define SLUICE_MODULE_USDT_PROBE4(provider, name, a1, a2, a3, a4) \
    do {                                                          \
        (void)(a1);                                               \
        (void)(a2);                                               \
        (void)(a3);                                               \
        (void)(a4);                                               \
    } while (0)

#endif // SLUICE_MODULE_USDT_ACTIVE

// ============================================================================
// Canonical Module USDT Probe Macros (aligned with tools/ebpf/*.bt)
// ============================================================================

// Provider `sluice_net` (aligned with tools/ebpf/uring_enobufs.bt):
#ifndef SLUICE_NET_USDT_PBUF_ENOBUFS
#define SLUICE_NET_USDT_PBUF_ENOBUFS(ring_id, bgid, inflight_ops) \
    SLUICE_MODULE_USDT_PROBE3(sluice_net, pbuf_enobufs,           \
        static_cast<std::uint64_t>(ring_id),                      \
        static_cast<std::uint32_t>(bgid),                         \
        static_cast<std::uint32_t>(inflight_ops))
#endif

#ifndef SLUICE_NET_USDT_MULTISHOT_FALLBACK
#define SLUICE_NET_USDT_MULTISHOT_FALLBACK(fd, err_code, global_flag) \
    SLUICE_MODULE_USDT_PROBE3(sluice_net, multishot_fallback,         \
        static_cast<std::int32_t>(fd),                                \
        static_cast<std::int32_t>(err_code),                          \
        static_cast<std::uint32_t>(global_flag))
#endif

#ifndef SLUICE_NET_USDT_SEND_ZC_NOTIF
#define SLUICE_NET_USDT_SEND_ZC_NOTIF(fd, bytes, notif_flags) \
    SLUICE_MODULE_USDT_PROBE3(sluice_net, send_zc_notif,      \
        static_cast<std::int32_t>(fd),                        \
        static_cast<std::uint64_t>(bytes),                    \
        static_cast<std::uint32_t>(notif_flags))
#endif

#ifndef SLUICE_NET_USDT_TCP_POOL_EXHAUSTED
#define SLUICE_NET_USDT_TCP_POOL_EXHAUSTED(max_conns, active_conns, idle_conns) \
    SLUICE_MODULE_USDT_PROBE3(sluice_net, tcp_pool_exhausted,                   \
        static_cast<std::uint32_t>(max_conns),                                  \
        static_cast<std::uint32_t>(active_conns),                               \
        static_cast<std::uint32_t>(idle_conns))
#endif

// Provider `sluice_ipc`:
#ifndef SLUICE_IPC_USDT_SLAB_ALLOC_EXHAUSTED
#define SLUICE_IPC_USDT_SLAB_ALLOC_EXHAUSTED(pool_id, slot_count, active_slots) \
    SLUICE_MODULE_USDT_PROBE3(sluice_ipc, slab_alloc_exhausted,                 \
        static_cast<std::uint32_t>(pool_id),                                    \
        static_cast<std::uint32_t>(slot_count),                                 \
        static_cast<std::uint32_t>(active_slots))
#endif

#ifndef SLUICE_IPC_USDT_SLAB_ORPHAN_RECLAIMED
#define SLUICE_IPC_USDT_SLAB_ORPHAN_RECLAIMED(pool_id, dead_role, reclaimed_count) \
    SLUICE_MODULE_USDT_PROBE3(sluice_ipc, slab_orphan_reclaimed,                   \
        static_cast<std::uint32_t>(pool_id),                                       \
        static_cast<std::uint32_t>(dead_role),                                     \
        static_cast<std::uint32_t>(reclaimed_count))
#endif

#ifndef SLUICE_IPC_USDT_RING_PEER_DEAD
#define SLUICE_IPC_USDT_RING_PEER_DEAD(epoch, dead_role, used_bytes) \
    SLUICE_MODULE_USDT_PROBE3(sluice_ipc, ring_peer_dead,            \
        static_cast<std::uint64_t>(epoch),                           \
        static_cast<std::uint32_t>(dead_role),                       \
        static_cast<std::uint64_t>(used_bytes))
#endif

// Provider `sluice_control`:
#ifndef SLUICE_CONTROL_USDT_BREAKER_TRIPPED
#define SLUICE_CONTROL_USDT_BREAKER_TRIPPED(open_gen, reason_code, rate_permille) \
    SLUICE_MODULE_USDT_PROBE3(sluice_control, breaker_tripped,                    \
        static_cast<std::uint64_t>(open_gen),                                     \
        static_cast<std::uint32_t>(reason_code),                                  \
        static_cast<std::uint32_t>(rate_permille))
#endif

#ifndef SLUICE_CONTROL_USDT_CODEL_SHED
#define SLUICE_CONTROL_USDT_CODEL_SHED(priority_level, sojourn_ns, drop_count) \
    SLUICE_MODULE_USDT_PROBE3(sluice_control, codel_shed,                      \
        static_cast<std::uint32_t>(priority_level),                            \
        static_cast<std::uint64_t>(sojourn_ns),                                \
        static_cast<std::uint32_t>(drop_count))
#endif

// Provider `sluice_micro`:
#ifndef SLUICE_MICRO_USDT_POST_OVERLOADED
#define SLUICE_MICRO_USDT_POST_OVERLOADED(worker_count, inbox_cap, batch_size) \
    SLUICE_MODULE_USDT_PROBE3(sluice_micro, post_overloaded,                   \
        static_cast<std::uint32_t>(worker_count),                              \
        static_cast<std::uint32_t>(inbox_cap),                                 \
        static_cast<std::uint32_t>(batch_size))
#endif

#ifndef SLUICE_MICRO_USDT_EXTERNAL_HELP
#define SLUICE_MICRO_USDT_EXTERNAL_HELP(worker_count, active_searchers, parked_workers) \
    SLUICE_MODULE_USDT_PROBE3(sluice_micro, external_help,                              \
        static_cast<std::uint32_t>(worker_count),                                       \
        static_cast<std::uint32_t>(active_searchers),                                   \
        static_cast<std::uint32_t>(parked_workers))
#endif

// Provider `sluice_coro_ext`:
#ifndef SLUICE_CORO_EXT_USDT_CHANNEL_FULL_REJECT
#define SLUICE_CORO_EXT_USDT_CHANNEL_FULL_REJECT(capacity, size, is_closed) \
    SLUICE_MODULE_USDT_PROBE3(sluice_coro_ext, channel_full_reject,         \
        static_cast<std::uint64_t>(capacity),                               \
        static_cast<std::uint64_t>(size),                                   \
        static_cast<std::uint32_t>(is_closed))
#endif

#ifndef SLUICE_CORO_EXT_USDT_SCOPE_CANCEL_CASCADE
#define SLUICE_CORO_EXT_USDT_SCOPE_CANCEL_CASCADE(active_tasks, reason_code, scope_state) \
    SLUICE_MODULE_USDT_PROBE3(sluice_coro_ext, scope_cancel_cascade,                      \
        static_cast<std::uint64_t>(active_tasks),                                         \
        static_cast<std::int32_t>(reason_code),                                           \
        static_cast<std::uint64_t>(scope_state))
#endif

#endif // SLUICE_TELEMETRY_MODULE_USDT_HPP
