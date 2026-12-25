#include <sluice/telemetry/module_usdt.hpp>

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
                                          std::uint32_t notif_flags) noexcept {
    SLUICE_NET_USDT_PBUF_ENOBUFS(ring_id, bgid, inflight_ops);
    SLUICE_NET_USDT_MULTISHOT_FALLBACK(fd, err_code, global_flag);
    SLUICE_NET_USDT_SEND_ZC_NOTIF(fd, bytes, notif_flags);
}

SLUICE_TEST_NOINLINE void emit_ipc_probes(std::uint32_t pool_id,
                                          std::uint32_t slot_count,
                                          std::uint32_t active_slots,
                                          std::uint32_t dead_role,
                                          std::uint32_t reclaimed_count) noexcept {
    SLUICE_IPC_USDT_SLAB_ALLOC_EXHAUSTED(pool_id, slot_count, active_slots);
    SLUICE_IPC_USDT_SLAB_ORPHAN_RECLAIMED(pool_id, dead_role, reclaimed_count);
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
    emit_net_probes(10u, 1u, 32u, 42, -95, 1u, 65536u, 0x2u);
    emit_ipc_probes(3u, 128u, 128u, 2u, 5u);
    emit_control_probes(9u, 2u, 550u, 1u, 1250000u, 3u);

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
