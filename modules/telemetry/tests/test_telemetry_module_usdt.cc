#include <sluice/telemetry/module_usdt.hpp>

#ifdef SLUICE_TELEMETRY_TEST_HAS_CONTROL
#include <sluice/control/circuit_breaker.hpp>
#include <sluice/control/priority_shedder.hpp>
#endif

#include <cstdint>
#include <cstdio>

#if defined(__GNUC__) || defined(__clang__)
#  define SLUICE_TEST_NOINLINE __attribute__((noinline))
#elif defined(_MSC_VER)
#  define SLUICE_TEST_NOINLINE __declspec(noinline)
#else
#  define SLUICE_TEST_NOINLINE
#endif

// Verify compile-time activation invariant:
//   - Default build (SLUICE_ENABLE_USDT unset or 0) MUST leave SLUICE_MODULE_USDT_ACTIVE == 0.
//   - Linux build with SLUICE_ENABLE_USDT=1 and <sys/sdt.h> MUST activate SLUICE_MODULE_USDT_ACTIVE == 1.
#if defined(SLUICE_ENABLE_USDT) && (SLUICE_ENABLE_USDT) && defined(__linux__) && defined(__has_include)
#  if __has_include(<sys/sdt.h>)
static_assert(SLUICE_MODULE_USDT_ACTIVE == 1,
              "SLUICE_MODULE_USDT_ACTIVE must be 1 when SLUICE_ENABLE_USDT=1 on Linux with <sys/sdt.h>");
#  else
static_assert(SLUICE_MODULE_USDT_ACTIVE == 0,
              "SLUICE_MODULE_USDT_ACTIVE must be 0 when <sys/sdt.h> is absent");
#  endif
#else
static_assert(SLUICE_MODULE_USDT_ACTIVE == 0,
              "SLUICE_MODULE_USDT_ACTIVE must default to 0");
#endif

namespace {

SLUICE_TEST_NOINLINE void emit_generic_probes(std::uint64_t a1,
                                              std::uint32_t a2,
                                              std::int32_t a3,
                                              std::uint64_t a4) noexcept {
    SLUICE_MODULE_USDT_PROBE0(sluice_test, probe0);
    SLUICE_MODULE_USDT_PROBE1(sluice_test, probe1, a1);
    SLUICE_MODULE_USDT_PROBE2(sluice_test, probe2, a1, a2);
    SLUICE_MODULE_USDT_PROBE3(sluice_test, probe3, a1, a2, a3);
    SLUICE_MODULE_USDT_PROBE4(sluice_test, probe4, a1, a2, a3, a4);
}

SLUICE_TEST_NOINLINE void emit_net_probes(std::uint64_t ring_id,
                                          std::uint32_t bgid,
                                          std::uint32_t inflight_ops,
                                          std::int32_t fd,
                                          std::int32_t err_code,
                                          std::uint32_t global_flag,
                                          std::uint64_t bytes,
                                          std::uint32_t notif_flags,
                                          std::uint32_t max_conns,
                                          std::uint32_t active_conns,
                                          std::uint32_t idle_conns) noexcept {
    SLUICE_NET_USDT_PBUF_ENOBUFS(ring_id, bgid, inflight_ops);
    SLUICE_NET_USDT_MULTISHOT_FALLBACK(fd, err_code, global_flag);
    SLUICE_NET_USDT_SEND_ZC_NOTIF(fd, bytes, notif_flags);
    SLUICE_NET_USDT_TCP_POOL_EXHAUSTED(max_conns, active_conns, idle_conns);
}

SLUICE_TEST_NOINLINE void emit_ipc_probes(std::uint32_t pool_id,
                                          std::uint32_t slot_count,
                                          std::uint32_t active_slots,
                                          std::uint32_t dead_role,
                                          std::uint32_t reclaimed_count,
                                          std::uint64_t epoch,
                                          std::uint64_t used_bytes) noexcept {
    SLUICE_IPC_USDT_SLAB_ALLOC_EXHAUSTED(pool_id, slot_count, active_slots);
    SLUICE_IPC_USDT_SLAB_ORPHAN_RECLAIMED(pool_id, dead_role, reclaimed_count);
    SLUICE_IPC_USDT_RING_PEER_DEAD(epoch, dead_role, used_bytes);
}

SLUICE_TEST_NOINLINE void emit_control_probes(std::uint64_t open_gen,
                                              std::uint32_t reason_code,
                                              std::uint32_t rate_permille,
                                              std::uint32_t priority_level,
                                              std::uint64_t sojourn_ns,
                                              std::uint32_t drop_count) noexcept {
    SLUICE_CONTROL_USDT_BREAKER_TRIPPED(open_gen, reason_code, rate_permille);
    SLUICE_CONTROL_USDT_CODEL_SHED(priority_level, sojourn_ns, drop_count);
}

SLUICE_TEST_NOINLINE void emit_micro_probes(std::uint32_t worker_count,
                                            std::uint32_t inbox_cap,
                                            std::uint32_t batch_size,
                                            std::uint32_t active_searchers,
                                            std::uint32_t parked_workers) noexcept {
    SLUICE_MICRO_USDT_POST_OVERLOADED(worker_count, inbox_cap, batch_size);
    SLUICE_MICRO_USDT_EXTERNAL_HELP(worker_count, active_searchers, parked_workers);
}

SLUICE_TEST_NOINLINE void emit_coro_ext_probes(std::uint64_t capacity,
                                               std::uint64_t size,
                                               std::uint32_t is_closed,
                                               std::uint64_t active_tasks,
                                               std::int32_t reason_code,
                                               std::uint64_t scope_state) noexcept {
    SLUICE_CORO_EXT_USDT_CHANNEL_FULL_REJECT(capacity, size, is_closed);
    SLUICE_CORO_EXT_USDT_SCOPE_CANCEL_CASCADE(active_tasks, reason_code, scope_state);
}

#ifdef SLUICE_TELEMETRY_TEST_HAS_CONTROL
// Exercise real header-only `modules/control` USDT hook sites (`breaker_tripped` + `codel_shed`).
SLUICE_TEST_NOINLINE int exercise_real_control_usdt_hooks() noexcept {
    // 1. CircuitBreaker failure-rate trip (reason_code = 1)
    sluice::control::CircuitBreakerConfig fail_cfg{};
    fail_cfg.bucket_duration_ns = 10'000'000ULL;
    fail_cfg.bucket_count = 4u;
    fail_cfg.min_requests = 2u;
    fail_cfg.failure_rate_permille = 500u;
    fail_cfg.open_duration_ns = 100'000'000ULL;
    fail_cfg.max_half_open_probes = 1u;
    fail_cfg.half_open_success_threshold = 1u;

    sluice::control::CircuitBreaker cb_fail;
    if (!cb_fail.init(fail_cfg)) {
        std::fprintf(stderr, "FAIL: cb_fail.init failed\n");
        return 1;
    }
    const std::uint64_t t0 = 1'000'000'000ULL;
    for (int i = 0; i < 2; ++i) {
        auto p = cb_fail.try_enter(t0);
        if (!p.allowed()) {
            std::fprintf(stderr, "FAIL: cb_fail.try_enter rejected\n");
            return 1;
        }
        p.record_failure(t0);
    }
    if (cb_fail.stats().state != sluice::control::BreakerState::open) {
        std::fprintf(stderr, "FAIL: cb_fail did not trip to Open\n");
        return 1;
    }

    // 2. CircuitBreaker slow-call-rate trip (reason_code = 2)
    sluice::control::CircuitBreakerConfig slow_cfg = fail_cfg;
    slow_cfg.slow_call_duration_ns = 1'000'000ULL;
    slow_cfg.slow_call_rate_permille = 500u;

    sluice::control::CircuitBreaker cb_slow;
    if (!cb_slow.init(slow_cfg)) {
        std::fprintf(stderr, "FAIL: cb_slow.init failed\n");
        return 1;
    }
    for (int i = 0; i < 2; ++i) {
        auto p = cb_slow.try_enter(t0);
        if (!p.allowed()) {
            std::fprintf(stderr, "FAIL: cb_slow.try_enter rejected\n");
            return 1;
        }
        p.record_success_with_duration(2'000'000ULL, t0);
    }
    if (cb_slow.stats().state != sluice::control::BreakerState::open) {
        std::fprintf(stderr, "FAIL: cb_slow did not trip to Open\n");
        return 1;
    }

    // 3. PriorityLoadShedder CoDel shed (codel_shed)
    sluice::control::PriorityLoadShedderConfig shed_cfg{};
    shed_cfg.num_levels = 2u;
    shed_cfg.target_ns = 1'000'000ULL;
    shed_cfg.interval_ns = 10'000'000ULL;
    shed_cfg.enable_adaptive_lifo = true;

    sluice::control::PriorityLoadShedder shedder;
    if (!shedder.init(shed_cfg)) {
        std::fprintf(stderr, "FAIL: shedder.init failed\n");
        return 1;
    }
    bool saw_shed = false;
    for (std::uint64_t step = 0u; step < 6u; ++step) {
        const auto dec = shedder.on_dequeue(
            1u, 5'000'000ULL, t0 + step * 5'000'000ULL);
        if (dec.action == sluice::control::ShedAction::shed) {
            saw_shed = true;
        }
    }
    if (!saw_shed) {
        std::fprintf(stderr, "FAIL: PriorityLoadShedder did not trigger ShedAction::shed\n");
        return 1;
    }
    return 0;
}
#endif

// Verify macro expansion hygiene in unbraced if/else statements and unused-variable suppression.
SLUICE_TEST_NOINLINE int test_statement_hygiene(bool cond) noexcept {
    const std::uint32_t local_pool = 7u;
    const std::uint32_t local_slots = 64u;
    const std::uint32_t local_active = 64u;
    if (cond)
        SLUICE_IPC_USDT_SLAB_ALLOC_EXHAUSTED(local_pool, local_slots, local_active);
    else
        SLUICE_MODULE_USDT_PROBE0(sluice_test, probe_else);
    return cond ? 1 : 0;
}

} // namespace

int main() {
    emit_generic_probes(1u, 2u, -3, 4u);
    emit_net_probes(10u, 1u, 32u, 42, -95, 1u, 65536u, 0x2u, 16u, 16u, 0u);
    emit_ipc_probes(3u, 128u, 128u, 2u, 5u, 7u, 4096u);
    emit_control_probes(9u, 2u, 550u, 1u, 1250000u, 3u);
    emit_micro_probes(4u, 256u, 8u, 1u, 2u);
    emit_coro_ext_probes(16u, 16u, 0u, 4u, -125, 0x4u);

#ifdef SLUICE_TELEMETRY_TEST_HAS_CONTROL
    if (exercise_real_control_usdt_hooks() != 0) {
        return 1;
    }
#endif

    const int h1 = test_statement_hygiene(true);
    const int h0 = test_statement_hygiene(false);
    if (h1 != 1 || h0 != 0) {
        std::fprintf(stderr, "FAIL: statement hygiene returned unexpected values\n");
        return 1;
    }

    std::printf("test_telemetry_module_usdt PASS (SLUICE_MODULE_USDT_ACTIVE=%d)\n",
                SLUICE_MODULE_USDT_ACTIVE);
    return 0;
}
