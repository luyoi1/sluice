// Regression test for include-order-independent USDT probes across header-only
// Sluice::control and template-bearing Sluice::ipc headers.
//
// Deliberately includes control and ipc headers BEFORE <sluice/telemetry/module_usdt.hpp>
// to verify:
//   1. Zero -Wmacro-redefined warnings under -Wall -Wextra -Wpedantic -Werror.
//   2. All 3 header-only USDT probe sites (breaker_tripped, codel_shed,
//      slab_orphan_reclaimed) emit real .note.stapsdt notes when SLUICE_ENABLE_USDT=1
//      even when module_usdt.hpp is included last.
//   3. Zero writable global state and zero USDT semaphores.

#ifdef SLUICE_TELEMETRY_TEST_HAS_CONTROL
#include <sluice/control/circuit_breaker.hpp>
#include <sluice/control/priority_shedder.hpp>
#endif

#ifdef SLUICE_TELEMETRY_TEST_HAS_IPC
#include <sluice/ipc/shm_slab.hpp>
#endif

#if (defined(__cpp_impl_coroutine) || (defined(__cplusplus) && __cplusplus >= 202002L) || \
     (defined(_MSVC_LANG) && _MSVC_LANG >= 202002L)) && defined(__has_include)
#  if __has_include(<sluice/coro_ext/channel.hpp>) && __has_include(<sluice/coro_ext/scope.hpp>)
#    include <sluice/coro_ext/channel.hpp>
#    include <sluice/coro_ext/scope.hpp>
#    define SLUICE_TELEMETRY_TEST_HAS_CORO_EXT 1
#  endif
#  if __has_include(<sluice/net/tcp_pool.hpp>)
#    include <sluice/net/tcp_pool.hpp>
#    define SLUICE_TELEMETRY_TEST_HAS_NET_POOL 1
#  endif
#endif

#include <sluice/telemetry/module_usdt.hpp>

#include <cstddef>
#include <cstdint>
#include <cstdio>

#if defined(__GNUC__) || defined(__clang__)
#  define SLUICE_TEST_NOINLINE __attribute__((noinline))
#elif defined(_MSC_VER)
#  define SLUICE_TEST_NOINLINE __declspec(noinline)
#else
#  define SLUICE_TEST_NOINLINE
#endif

#ifdef SLUICE_TELEMETRY_TEST_HAS_CONTROL
static_assert(SLUICE_CONTROL_USDT_ACTIVE == SLUICE_MODULE_USDT_ACTIVE,
              "SLUICE_CONTROL_USDT_ACTIVE must match SLUICE_MODULE_USDT_ACTIVE");
#endif

#ifdef SLUICE_TELEMETRY_TEST_HAS_IPC
static_assert(SLUICE_IPC_USDT_ACTIVE == SLUICE_MODULE_USDT_ACTIVE,
              "SLUICE_IPC_USDT_ACTIVE must match SLUICE_MODULE_USDT_ACTIVE");
#endif

#ifdef SLUICE_TELEMETRY_TEST_HAS_CORO_EXT
static_assert(SLUICE_CORO_EXT_USDT_ACTIVE == SLUICE_MODULE_USDT_ACTIVE,
              "SLUICE_CORO_EXT_USDT_ACTIVE must match SLUICE_MODULE_USDT_ACTIVE");
#endif

#ifdef SLUICE_TELEMETRY_TEST_HAS_NET_POOL
static_assert(SLUICE_NET_USDT_ACTIVE == SLUICE_MODULE_USDT_ACTIVE,
              "SLUICE_NET_USDT_ACTIVE must match SLUICE_MODULE_USDT_ACTIVE");
#endif

namespace {

#ifdef SLUICE_TELEMETRY_TEST_HAS_CONTROL
SLUICE_TEST_NOINLINE int exercise_control_probes() noexcept {
    const std::uint64_t t0 = 1'000'000'000ULL;

    // 1. CircuitBreaker failure-rate trip (sluice_control:breaker_tripped)
    sluice::control::CircuitBreakerConfig fail_cfg{};
    fail_cfg.bucket_duration_ns = 10'000'000ULL;
    fail_cfg.bucket_count = 4u;
    fail_cfg.min_requests = 2u;
    fail_cfg.failure_rate_permille = 500u;
    fail_cfg.open_duration_ns = 100'000'000ULL;
    fail_cfg.max_half_open_probes = 1u;
    fail_cfg.half_open_success_threshold = 1u;

    sluice::control::CircuitBreaker cb;
    if (!cb.init(fail_cfg)) {
        std::fprintf(stderr, "FAIL: cb.init failed\n");
        return 1;
    }
    for (int i = 0; i < 2; ++i) {
        auto p = cb.try_enter(t0);
        if (!p.allowed()) {
            std::fprintf(stderr, "FAIL: cb.try_enter rejected\n");
            return 1;
        }
        p.record_failure(t0);
    }
    if (cb.stats().state != sluice::control::BreakerState::open) {
        std::fprintf(stderr, "FAIL: cb did not trip to Open\n");
        return 1;
    }

    // 2. PriorityLoadShedder CoDel shed (sluice_control:codel_shed)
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
        std::fprintf(stderr, "FAIL: shedder did not trigger ShedAction::shed\n");
        return 1;
    }
    return 0;
}
#endif

#ifdef SLUICE_TELEMETRY_TEST_HAS_IPC
SLUICE_TEST_NOINLINE int exercise_ipc_probe() noexcept {
    constexpr std::uint32_t kSlotBytes = 256u;
    constexpr std::uint32_t kSlotCount = 4u;
    constexpr std::size_t kRegionBytes =
        static_cast<std::size_t>(sluice::ipc::ShmSlabPool::required_bytes(kSlotBytes, kSlotCount));

    alignas(64) std::byte region[kRegionBytes]{};
    sluice::ipc::ShmSlabConfig cfg{};
    cfg.pool_id = 17u;
    cfg.slot_bytes = kSlotBytes;
    cfg.slot_count = kSlotCount;

    auto pool_exp = sluice::ipc::ShmSlabPool::init(region, kRegionBytes, cfg);
    if (!pool_exp.has_value()) {
        std::fprintf(stderr, "FAIL: ShmSlabPool::init failed\n");
        return 1;
    }
    auto& pool = *pool_exp;

    sluice::cxx::Span<std::byte> slice{};
    auto desc_exp = pool.try_alloc(sluice::ipc::PeerRole::producer, 64u, 0u, slice);
    if (!desc_exp.has_value()) {
        std::fprintf(stderr, "FAIL: ShmSlabPool::try_alloc failed\n");
        return 1;
    }

    // Trigger header-only template method emitting sluice_ipc:slab_orphan_reclaimed
    std::uint32_t callback_hits = 0u;
    auto rec_exp = pool.reclaim_dead_peer_slots(
        sluice::ipc::PeerRole::producer,
        [&callback_hits](std::uint32_t) noexcept { ++callback_hits; });
    if (!rec_exp.has_value() || *rec_exp != 1u || callback_hits != 1u) {
        std::fprintf(stderr, "FAIL: ShmSlabPool::reclaim_dead_peer_slots failed\n");
        return 1;
    }

    // Also emit slab_alloc_exhausted and ring_peer_dead from module_usdt.hpp (included last) so
    // check_module_usdt_binary.py --provider sluice_ipc verifies all 3 sluice_ipc probes.
    SLUICE_IPC_USDT_SLAB_ALLOC_EXHAUSTED(cfg.pool_id, cfg.slot_count, cfg.slot_count);
    SLUICE_IPC_USDT_RING_PEER_DEAD(1u, static_cast<std::uint32_t>(sluice::ipc::PeerRole::producer), 64u);
    return 0;
}
#endif

#ifdef SLUICE_TELEMETRY_TEST_HAS_CORO_EXT
SLUICE_TEST_NOINLINE int exercise_coro_ext_probes() noexcept {
    sluice::coro_ext::AsyncChannel<int, 1u> ch;
    if (!ch.try_send(1).ok()) {
        std::fprintf(stderr, "FAIL: AsyncChannel::try_send first item failed\n");
        return 1;
    }
    if (ch.try_send(2).ok()) {
        std::fprintf(stderr, "FAIL: AsyncChannel::try_send expected busy on full channel\n");
        return 1;
    }
    sluice::coro_ext::AsyncScope scope;
    if (!scope.request_stop(sluice::cxx::Error::cancelled)) {
        std::fprintf(stderr, "FAIL: AsyncScope::request_stop failed\n");
        return 1;
    }
    return 0;
}
#endif

#ifdef SLUICE_TELEMETRY_TEST_HAS_NET_POOL
SLUICE_TEST_NOINLINE int exercise_net_pool_probe() noexcept {
    SLUICE_NET_USDT_TCP_POOL_EXHAUSTED(16u, 16u, 0u);
    return 0;
}
#endif

} // namespace

int main() {
#ifdef SLUICE_TELEMETRY_TEST_HAS_CONTROL
    if (exercise_control_probes() != 0) {
        return 1;
    }
#endif

#ifdef SLUICE_TELEMETRY_TEST_HAS_IPC
    if (exercise_ipc_probe() != 0) {
        return 1;
    }
#endif

#ifdef SLUICE_TELEMETRY_TEST_HAS_CORO_EXT
    if (exercise_coro_ext_probes() != 0) {
        return 1;
    }
#endif

#ifdef SLUICE_TELEMETRY_TEST_HAS_NET_POOL
    if (exercise_net_pool_probe() != 0) {
        return 1;
    }
#endif

    std::printf("test_telemetry_usdt_order PASS (SLUICE_MODULE_USDT_ACTIVE=%d)\n",
                SLUICE_MODULE_USDT_ACTIVE);
    return 0;
}
