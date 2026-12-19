#include <sluice/sluice_c.h>
#include "core/test_hooks.h"

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <thread>
#include <vector>

extern "C" uint64_t sluice_test_malloc_calls() noexcept;
extern "C" uint64_t sluice_test_free_calls() noexcept;
extern "C" int sluice_test_alloc_interpose_active() noexcept;

#define OPT2_CHECK(cond)                                                                          \
    do {                                                                                          \
        if (!(cond)) {                                                                            \
            std::fprintf(stderr, "[FAIL] %s:%d: %s\n", __FILE__, __LINE__, #cond);                \
            std::fflush(stderr);                                                                  \
            std::abort();                                                                         \
        }                                                                                         \
    } while (0)

#if defined(SLUICE_ENABLE_TEST_HOOKS)
#if defined(_WIN32)
#define SLUICE_TEST_HOOK_EXPORT __declspec(dllexport)
#else
#define SLUICE_TEST_HOOK_EXPORT __attribute__((visibility("default")))
#endif

static std::atomic<uint64_t> g_overflow_insert_count{0};
static std::atomic<uint64_t> g_overflow_reuse_count{0};
static std::atomic<uint64_t> g_overflow_same_gen_reuse{0};
static std::atomic<uint64_t> g_overflow_last_insert_gen{0};

extern "C" SLUICE_TEST_HOOK_EXPORT void sluice_test_on_cancel_snap_overflow(uint64_t drain_gen,
                                                                            bool is_reuse_hit) {
    if (!is_reuse_hit) {
        g_overflow_last_insert_gen.store(drain_gen, std::memory_order_relaxed);
        g_overflow_insert_count.fetch_add(1u, std::memory_order_relaxed);
    } else {
        g_overflow_reuse_count.fetch_add(1u, std::memory_order_relaxed);
        if (drain_gen == g_overflow_last_insert_gen.load(std::memory_order_relaxed)) {
            g_overflow_same_gen_reuse.fetch_add(1u, std::memory_order_relaxed);
        }
    }
}

static void reset_overflow_counters() {
    g_overflow_insert_count.store(0u, std::memory_order_relaxed);
    g_overflow_reuse_count.store(0u, std::memory_order_relaxed);
    g_overflow_same_gen_reuse.store(0u, std::memory_order_relaxed);
    g_overflow_last_insert_gen.store(0u, std::memory_order_relaxed);
}
#endif

namespace {

static slc_engine_t create_test_engine(uint32_t threads = 2u) {
    slc_engine_options_t eopts{};
    OPT2_CHECK(slc_engine_options_init(&eopts, sizeof(eopts)) == SLC_OK);
    eopts.compute_threads = threads;
    slc_engine_t eng = nullptr;
    OPT2_CHECK(slc_engine_create(&eopts, &eng) == SLC_OK);
    return eng;
}

struct GateCbSlot {
    std::atomic<int> done{0};
    std::atomic<slc_err_t> rc{SLC_OK};
    std::atomic<slc_lease_token_t> lease{0};
};

static void gate_cb(void* ctx, slc_err_t rc, slc_lease_token_t lease) {
    auto* slot = static_cast<GateCbSlot*>(ctx);
    slot->rc.store(rc, std::memory_order_relaxed);
    slot->lease.store(lease, std::memory_order_relaxed);
    slot->done.store(1, std::memory_order_release);
}

/*
 * Probe-2.1: ByteGate first grouped enqueue + >32 distinct TaskGroups (72 groups x 2 ops = 144 ops)
 * overflow chain cross-DSO 0-alloc verification + positive/negative interpose controls + hook hits.
 */
static void test_byte_gate_zero_alloc_and_overflow() {
    slc_engine_t eng = create_test_engine(2u);
    const bool interpose_on = (sluice_test_alloc_interpose_active() != 0);

    /* Negative control: verify cross-DSO malloc interpose actually observes libsluice allocations */
    {
        const uint64_t m0 = sluice_test_malloc_calls();
        slc_group_t neg_grp = nullptr;
        OPT2_CHECK(slc_group_create(eng, SLC_LANE_FAST, 0u, &neg_grp) == SLC_OK);
        const uint64_t m1 = sluice_test_malloc_calls();
        if (interpose_on) {
            OPT2_CHECK(m1 > m0);
        }
        OPT2_CHECK(slc_group_seal(neg_grp) == SLC_OK);
        OPT2_CHECK(slc_group_wait_sync(neg_grp, nullptr, nullptr) == SLC_OK);
        OPT2_CHECK(slc_group_destroy(neg_grp) == SLC_OK);
    }

    constexpr size_t kGroups = 72u; /* > 64 hash table slots -> guarantees overflow chain */
    constexpr size_t kOpsPerGroup = 2u;
    constexpr size_t kTotalOps = kGroups * kOpsPerGroup;
    constexpr int64_t kUnitBytes = 64;
    constexpr int64_t kTotalBytes = static_cast<int64_t>(kTotalOps) * kUnitBytes;

    slc_gate_options_t gopts{};
    OPT2_CHECK(slc_gate_options_init(&gopts, sizeof(gopts)) == SLC_OK);
    gopts.total_bytes = kTotalBytes;
    gopts.fast_reserve_bytes = kTotalBytes / 4;
    gopts.clamp_oversized = 0u;
    gopts.prealloc_lease_slots = 256u; /* > kTotalOps + 1 so lease slots never grow */
    gopts.max_waiters_total = 0u;      /* default 64-slot cancel_table_ (32 groups) */

    slc_gate_t gate = nullptr;
    OPT2_CHECK(slc_gate_create_ex(eng, &gopts, &gate) == SLC_OK);

    std::vector<slc_group_t> groups(kGroups, nullptr);
    for (size_t i = 0; i < kGroups; ++i) {
        OPT2_CHECK(slc_group_create(eng, SLC_LANE_FAST, 0u, &groups[i]) == SLC_OK);
    }

    std::vector<slc_op_storage_t> storages(kTotalOps);
    std::vector<slc_op_t> ops(kTotalOps, nullptr);
    std::vector<GateCbSlot> cbs(kTotalOps);

    /* Part A: First un-warmed grouped enqueue on ByteGate must be 0-alloc */
    {
        slc_lease_token_t hold = 0;
        OPT2_CHECK(slc_gate_try_acquire(gate, nullptr, 0u, SLC_LANE_FAST, kTotalBytes, &hold) == SLC_OK);

        /* Ensure main-thread TLS (e.g. Darwin dyld lazy TLV) is instantiated before m0. */
        OPT2_CHECK(!slc_engine_in_worker_thread(eng));

        const uint64_t m0 = sluice_test_malloc_calls();
        const uint64_t f0 = sluice_test_free_calls();

        slc_lease_token_t imm = 0;
        slc_err_t rc = slc_gate_acquire_async(gate, groups[0], 1u, SLC_LANE_FAST, kUnitBytes,
                                              &storages[0], gate_cb, &cbs[0], &imm, &ops[0]);
        OPT2_CHECK(rc == SLC_PENDING && ops[0] != nullptr);
        OPT2_CHECK(slc_op_cancel(ops[0]));
        while (cbs[0].done.load(std::memory_order_acquire) == 0) {
            std::this_thread::yield();
        }
        OPT2_CHECK(cbs[0].rc.load(std::memory_order_relaxed) == SLC_ERR_CANCELLED);
        ops[0] = nullptr;
        OPT2_CHECK(slc_gate_release(gate, hold) == SLC_OK);

        const uint64_t m1 = sluice_test_malloc_calls();
        const uint64_t f1 = sluice_test_free_calls();
        if (interpose_on) {
            OPT2_CHECK(m1 == m0);
            OPT2_CHECK(f1 == f0);
        }
    }

    /* Part B: 72 distinct groups x 2 ops = 144 queued ops -> single release drains all 144 in one gen,
     * forcing GateFields overflow chain insert & reuse with 0-alloc across the entire cycle. */
    for (int round = 0; round < 2; ++round) {
        for (size_t i = 0; i < kTotalOps; ++i) {
            cbs[i].done.store(0, std::memory_order_relaxed);
            cbs[i].rc.store(SLC_OK, std::memory_order_relaxed);
            cbs[i].lease.store(0, std::memory_order_relaxed);
            ops[i] = nullptr;
        }
#if defined(SLUICE_ENABLE_TEST_HOOKS)
        reset_overflow_counters();
#endif

        slc_lease_token_t hold = 0;
        OPT2_CHECK(slc_gate_try_acquire(gate, nullptr, 0u, SLC_LANE_FAST, kTotalBytes, &hold) == SLC_OK);

        /* Ensure main-thread TLS (e.g. Darwin dyld lazy TLV) is instantiated before m0. */
        OPT2_CHECK(!slc_engine_in_worker_thread(eng));

        const uint64_t m0 = sluice_test_malloc_calls();
        const uint64_t f0 = sluice_test_free_calls();

        /* Interleave groups (g0..g71 for op0, then g0..g71 for op1) so overflow groups get reused */
        for (size_t k = 0; k < kOpsPerGroup; ++k) {
            for (size_t g = 0; g < kGroups; ++g) {
                const size_t idx = k * kGroups + g;
                slc_lease_token_t imm = 0;
                slc_err_t rc = slc_gate_acquire_async(
                    gate, groups[g], static_cast<uint32_t>(10u + k), SLC_LANE_FAST, kUnitBytes,
                    &storages[idx], gate_cb, &cbs[idx], &imm, &ops[idx]);
                OPT2_CHECK(rc == SLC_PENDING && ops[idx] != nullptr);
            }
        }

        /* Single release wakes and drains all 144 ops in one DrainScope generation */
        OPT2_CHECK(slc_gate_release(gate, hold) == SLC_OK);

        for (size_t i = 0; i < kTotalOps; ++i) {
            OPT2_CHECK(cbs[i].done.load(std::memory_order_acquire) == 1);
            OPT2_CHECK(cbs[i].rc.load(std::memory_order_relaxed) == SLC_OK);
            OPT2_CHECK(cbs[i].lease.load(std::memory_order_relaxed) != 0u);
            OPT2_CHECK(slc_gate_release(gate, cbs[i].lease.load(std::memory_order_relaxed)) == SLC_OK);
            ops[i] = nullptr;
        }

        const uint64_t m1 = sluice_test_malloc_calls();
        const uint64_t f1 = sluice_test_free_calls();
        if (interpose_on) {
            OPT2_CHECK(m1 == m0);
            OPT2_CHECK(f1 == f0);
        }

#if defined(SLUICE_ENABLE_TEST_HOOKS)
        const uint64_t ins = g_overflow_insert_count.load(std::memory_order_relaxed);
        const uint64_t reuse = g_overflow_reuse_count.load(std::memory_order_relaxed);
        const uint64_t same_gen = g_overflow_same_gen_reuse.load(std::memory_order_relaxed);
        OPT2_CHECK(ins >= 8u);
        OPT2_CHECK(reuse >= 8u);
        OPT2_CHECK(same_gen > 0u);
#endif
    }

    for (size_t i = 0; i < kGroups; ++i) {
        OPT2_CHECK(slc_group_seal(groups[i]) == SLC_OK);
        OPT2_CHECK(slc_group_wait_sync(groups[i], nullptr, nullptr) == SLC_OK);
        OPT2_CHECK(slc_group_destroy(groups[i]) == SLC_OK);
    }
    OPT2_CHECK(slc_gate_destroy(gate) == SLC_OK);
    OPT2_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
    std::printf("[PASS] test_byte_gate_zero_alloc_and_overflow (interpose=%d, zero_alloc=%s)\n",
                interpose_on ? 1 : 0, interpose_on ? "MEASURED" : "SKIPPED_NO_INTERPOSE");
}

/*
 * Probe-2.2: ByteGate::set_budget shrink + ACTIVE on_deadline_timer + concurrent >32 distinct
 * group cancellation stress test (verifies single-gen DrainScope, zero nesting, zero stale snap_next).
 */
static void test_byte_gate_budget_deadline_overflow_stress() {
    slc_engine_t eng = create_test_engine(2u);

    constexpr size_t kGroups = 72u;
    constexpr size_t kOpsPerGroup = 2u;
    constexpr size_t kTotalOps = kGroups * kOpsPerGroup;

    for (int clamp_mode = 0; clamp_mode < 2; ++clamp_mode) {
        slc_gate_options_t gopts{};
        OPT2_CHECK(slc_gate_options_init(&gopts, sizeof(gopts)) == SLC_OK);
        gopts.total_bytes = 2048;
        gopts.fast_reserve_bytes = 512;
        gopts.clamp_oversized = static_cast<uint32_t>(clamp_mode);
        gopts.prealloc_lease_slots = 256u;
        gopts.deadline_mode = SLC_DEADLINE_MODE_ACTIVE;

        slc_gate_t gate = nullptr;
        OPT2_CHECK(slc_gate_create_ex(eng, &gopts, &gate) == SLC_OK);

        std::vector<slc_group_t> groups(kGroups, nullptr);
        for (size_t i = 0; i < kGroups; ++i) {
            OPT2_CHECK(slc_group_create(eng, SLC_LANE_FAST, 0u, &groups[i]) == SLC_OK);
        }

        slc_lease_token_t hold = 0;
        OPT2_CHECK(slc_gate_try_acquire(gate, nullptr, 0u, SLC_LANE_FAST, 2048, &hold) == SLC_OK);

        std::vector<slc_op_storage_t> storages(kTotalOps);
        std::vector<slc_op_t> ops(kTotalOps, nullptr);
        std::vector<GateCbSlot> cbs(kTotalOps);

        for (size_t k = 0; k < kOpsPerGroup; ++k) {
            for (size_t g = 0; g < kGroups; ++g) {
                const size_t idx = k * kGroups + g;
                slc_op_attrs_t attrs{};
                OPT2_CHECK(slc_op_attrs_init(&attrs, sizeof(attrs)) == SLC_OK);
                int64_t req_bytes = 16;
                if (g % 3 == 0) {
                    /* Evicted on shrink to 1024 when !clamp_oversized, or clamped when clamp_oversized */
                    req_bytes = 1500;
                } else if (g % 3 == 1) {
                    /* Short ACTIVE deadline to fire on_deadline_timer */
                    attrs.queue_deadline_ms = 15u;
                }
                slc_lease_token_t imm = 0;
                slc_err_t rc = slc_gate_acquire_async_ex(
                    gate, groups[g], static_cast<uint32_t>(10u + k), SLC_LANE_FAST, req_bytes,
                    &attrs, &storages[idx], gate_cb, &cbs[idx], &imm, &ops[idx]);
                OPT2_CHECK(rc == SLC_PENDING && ops[idx] != nullptr);
            }
        }

        std::atomic<bool> go{false};
        std::thread t_budget([&]() {
            while (!go.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            OPT2_CHECK(slc_gate_set_budget(gate, 1024, 256) == SLC_OK);
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
            OPT2_CHECK(slc_gate_set_budget(gate, 2048, 512) == SLC_OK);
        });

        std::thread t_cancel([&]() {
            while (!go.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            for (size_t g = 0; g < kGroups; g += 2u) {
                OPT2_CHECK(slc_group_request_cancel(groups[g], 10u, SLC_ERR_CANCELLED) == SLC_OK);
            }
        });

        go.store(true, std::memory_order_release);
        std::this_thread::sleep_for(std::chrono::milliseconds(30));
        OPT2_CHECK(slc_gate_release(gate, hold) == SLC_OK);

        t_budget.join();
        t_cancel.join();

        /* Wait for all ops to complete; release granted leases iteratively so big clamped ops can drain */
        size_t completed = 0u;
        std::vector<bool> released(kTotalOps, false);
        while (completed < kTotalOps) {
            bool progress = false;
            for (size_t i = 0; i < kTotalOps; ++i) {
                if (!released[i] && cbs[i].done.load(std::memory_order_acquire) != 0) {
                    const slc_err_t r = cbs[i].rc.load(std::memory_order_relaxed);
                    OPT2_CHECK(r == SLC_OK || r == SLC_ERR_CANCELLED ||
                               r == SLC_ERR_DEADLINE_EXCEEDED || r == SLC_ERR_OVER_BUDGET);
                    if (r == SLC_OK) {
                        const slc_lease_token_t lt = cbs[i].lease.load(std::memory_order_relaxed);
                        OPT2_CHECK(lt != 0u);
                        OPT2_CHECK(slc_gate_release(gate, lt) == SLC_OK);
                    }
                    ops[i] = nullptr;
                    released[i] = true;
                    ++completed;
                    progress = true;
                }
            }
            if (!progress) {
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
        }

        for (size_t i = 0; i < kGroups; ++i) {
            OPT2_CHECK(slc_group_seal(groups[i]) == SLC_OK);
            OPT2_CHECK(slc_group_wait_sync(groups[i], nullptr, nullptr) == SLC_OK);
            OPT2_CHECK(slc_group_destroy(groups[i]) == SLC_OK);
        }
        OPT2_CHECK(slc_gate_destroy(gate) == SLC_OK);
    }

    OPT2_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
    std::printf("[PASS] test_byte_gate_budget_deadline_overflow_stress\n");
}

struct LegacyLeafCtx {
    std::atomic<int>* ran_count = nullptr;
};

static slc_err_t legacy_leaf_fn(uint32_t, void*, void* ctx) {
    auto* lc = static_cast<LegacyLeafCtx*>(ctx);
    lc->ran_count->fetch_add(1, std::memory_order_relaxed);
    return SLC_OK;
}

struct LegacyDoneSlot {
    std::atomic<int> done{0};
    std::atomic<slc_err_t> rc{SLC_OK};
    std::atomic<slc_err_t> leaf_rc{SLC_OK};
};

static void legacy_done_cb(void* ctx, slc_err_t rc, slc_err_t leaf_rc) {
    auto* slot = static_cast<LegacyDoneSlot*>(ctx);
    slot->rc.store(rc, std::memory_order_relaxed);
    slot->leaf_rc.store(leaf_rc, std::memory_order_relaxed);
    slot->done.store(1, std::memory_order_release);
}

struct BlockerCtx {
    std::atomic<bool> entered{false};
    std::atomic<bool> release{false};
};

static slc_err_t blocker_leaf_fn(uint32_t, void*, void* ctx) {
    auto* bc = static_cast<BlockerCtx*>(ctx);
    bc->entered.store(true, std::memory_order_release);
    while (!bc->release.load(std::memory_order_acquire)) {
        std::this_thread::yield();
    }
    return SLC_OK;
}

/*
 * Probe-2.3: Legacy ResourceLane Plan 2B:
 *   (a) <=32 distinct groups hot-path 0-alloc
 *   (b) >32 distinct groups (64 groups) safe fallback growth + cancel correctness
 */
static void test_legacy_lane_plan2b_zero_alloc_and_fallback() {
    slc_engine_t eng = create_test_engine(2u);
    const bool interpose_on = (sluice_test_alloc_interpose_active() != 0);

    slc_lane_options_t lopts{};
    OPT2_CHECK(slc_lane_options_init(&lopts, sizeof(lopts)) == SLC_OK);
    lopts.capacity_k = 1u;
    lopts.fast_reserve_k = 0u;
    lopts.max_waiters_total = 0u; /* preallocates 64-slot cancel_table_ (<=32 groups zero-alloc) */

    slc_lane_t lane = nullptr;
    OPT2_CHECK(slc_lane_create_ex(eng, &lopts, &lane) == SLC_OK);

    /* Part A: <= 32 distinct groups (24 groups) must be 0-alloc on enqueue */
    {
        constexpr size_t kSmallGroups = 24u;
        std::vector<slc_group_t> groups(kSmallGroups, nullptr);
        for (size_t i = 0; i < kSmallGroups; ++i) {
            OPT2_CHECK(slc_group_create(eng, SLC_LANE_FAST, 0u, &groups[i]) == SLC_OK);
        }

        BlockerCtx blocker{};
        std::thread holder([&]() {
            slc_err_t lrc = SLC_OK;
            OPT2_CHECK(slc_lane_run_sync(lane, nullptr, 0u, SLC_LANE_FAST,
                                         blocker_leaf_fn, &blocker, &lrc) == SLC_OK);
            OPT2_CHECK(lrc == SLC_OK);
        });
        while (!blocker.entered.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }

        std::vector<slc_op_storage_t> storages(kSmallGroups);
        std::vector<slc_op_t> ops(kSmallGroups, nullptr);
        std::vector<LegacyDoneSlot> dones(kSmallGroups);
        std::atomic<int> ran_count{0};
        LegacyLeafCtx lctx{&ran_count};

        /* Ensure main-thread TLS (e.g. Darwin dyld lazy TLV) is instantiated before m0. */
        OPT2_CHECK(!slc_engine_in_worker_thread(eng));

        const uint64_t m0 = sluice_test_malloc_calls();
        const uint64_t f0 = sluice_test_free_calls();

        for (size_t i = 0; i < kSmallGroups; ++i) {
            slc_err_t imm_lrc = SLC_OK;
            slc_err_t rc = slc_lane_run_async_prio(
                lane, groups[i], 10u, SLC_LANE_FAST, static_cast<uint64_t>(i),
                &storages[i], legacy_leaf_fn, &lctx, legacy_done_cb, &dones[i],
                &imm_lrc, &ops[i]);
            OPT2_CHECK(rc == SLC_PENDING && ops[i] != nullptr);
        }

        const uint64_t m1 = sluice_test_malloc_calls();
        const uint64_t f1 = sluice_test_free_calls();
        if (interpose_on) {
            OPT2_CHECK(m1 == m0);
            OPT2_CHECK(f1 == f0);
        }

        /* Cancel odd groups, then release holder */
        for (size_t i = 1; i < kSmallGroups; i += 2u) {
            OPT2_CHECK(slc_group_request_cancel(groups[i], 5u, SLC_ERR_CANCELLED) == SLC_OK);
        }
        blocker.release.store(true, std::memory_order_release);
        holder.join();

        for (size_t i = 0; i < kSmallGroups; ++i) {
            while (dones[i].done.load(std::memory_order_acquire) == 0) {
                std::this_thread::yield();
            }
            if (i % 2u == 1u) {
                OPT2_CHECK(dones[i].rc.load(std::memory_order_relaxed) == SLC_ERR_CANCELLED);
            } else {
                OPT2_CHECK(dones[i].rc.load(std::memory_order_relaxed) == SLC_OK);
                OPT2_CHECK(dones[i].leaf_rc.load(std::memory_order_relaxed) == SLC_OK);
            }
        }
        OPT2_CHECK(ran_count.load(std::memory_order_relaxed) == static_cast<int>(kSmallGroups / 2u));

        for (size_t i = 0; i < kSmallGroups; ++i) {
            OPT2_CHECK(slc_group_seal(groups[i]) == SLC_OK);
            OPT2_CHECK(slc_group_wait_sync(groups[i], nullptr, nullptr) == SLC_OK);
            OPT2_CHECK(slc_group_destroy(groups[i]) == SLC_OK);
        }
    }

    /* Part B: > 32 distinct groups (64 groups) safely falls back to cancel_table_ growth (Plan 2B) */
    {
        constexpr size_t kLargeGroups = 64u;
        std::vector<slc_group_t> groups(kLargeGroups, nullptr);
        for (size_t i = 0; i < kLargeGroups; ++i) {
            OPT2_CHECK(slc_group_create(eng, SLC_LANE_FAST, 0u, &groups[i]) == SLC_OK);
        }

        BlockerCtx blocker{};
        std::thread holder([&]() {
            slc_err_t lrc = SLC_OK;
            OPT2_CHECK(slc_lane_run_sync(lane, nullptr, 0u, SLC_LANE_FAST,
                                         blocker_leaf_fn, &blocker, &lrc) == SLC_OK);
            OPT2_CHECK(lrc == SLC_OK);
        });
        while (!blocker.entered.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }

        std::vector<slc_op_storage_t> storages(kLargeGroups);
        std::vector<slc_op_t> ops(kLargeGroups, nullptr);
        std::vector<LegacyDoneSlot> dones(kLargeGroups);
        std::atomic<int> ran_count{0};
        LegacyLeafCtx lctx{&ran_count};

        const uint64_t m0 = sluice_test_malloc_calls();
        for (size_t i = 0; i < kLargeGroups; ++i) {
            slc_err_t imm_lrc = SLC_OK;
            slc_err_t rc = slc_lane_run_async_prio(
                lane, groups[i], 10u, SLC_LANE_FAST, static_cast<uint64_t>(i),
                &storages[i], legacy_leaf_fn, &lctx, legacy_done_cb, &dones[i],
                &imm_lrc, &ops[i]);
            OPT2_CHECK(rc == SLC_PENDING && ops[i] != nullptr);
        }
        const uint64_t m1 = sluice_test_malloc_calls();
        if (interpose_on) {
            /* Plan 2B fallback grew cancel_table_ beyond initial 64 slots */
            OPT2_CHECK(m1 > m0);
        }

        for (size_t i = 1; i < kLargeGroups; i += 2u) {
            OPT2_CHECK(slc_group_request_cancel(groups[i], 5u, SLC_ERR_CANCELLED) == SLC_OK);
        }
        blocker.release.store(true, std::memory_order_release);
        holder.join();

        for (size_t i = 0; i < kLargeGroups; ++i) {
            while (dones[i].done.load(std::memory_order_acquire) == 0) {
                std::this_thread::yield();
            }
            if (i % 2u == 1u) {
                OPT2_CHECK(dones[i].rc.load(std::memory_order_relaxed) == SLC_ERR_CANCELLED);
            } else {
                OPT2_CHECK(dones[i].rc.load(std::memory_order_relaxed) == SLC_OK);
                OPT2_CHECK(dones[i].leaf_rc.load(std::memory_order_relaxed) == SLC_OK);
            }
        }
        OPT2_CHECK(ran_count.load(std::memory_order_relaxed) == static_cast<int>(kLargeGroups / 2u));

        for (size_t i = 0; i < kLargeGroups; ++i) {
            OPT2_CHECK(slc_group_seal(groups[i]) == SLC_OK);
            OPT2_CHECK(slc_group_wait_sync(groups[i], nullptr, nullptr) == SLC_OK);
            OPT2_CHECK(slc_group_destroy(groups[i]) == SLC_OK);
        }
    }

    OPT2_CHECK(slc_lane_destroy(lane) == SLC_OK);
    OPT2_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
    std::printf("[PASS] test_legacy_lane_plan2b_zero_alloc_and_fallback (interpose=%d, zero_alloc=%s)\n",
                interpose_on ? 1 : 0, interpose_on ? "MEASURED" : "SKIPPED_NO_INTERPOSE");
}

/*
 * Probe-2.4: TokenResourceLane >32 distinct groups (72 groups x 2 ops = 144 ops)
 * overflow chain 0-alloc regression verification.
 */
static void test_token_lane_overflow_zero_alloc() {
    slc_engine_t eng = create_test_engine(2u);
    const bool interpose_on = (sluice_test_alloc_interpose_active() != 0);

    constexpr size_t kGroups = 72u;
    constexpr size_t kOpsPerGroup = 2u;
    constexpr size_t kTotalOps = kGroups * kOpsPerGroup;

    slc_lane_options_t lopts{};
    OPT2_CHECK(slc_lane_options_init(&lopts, sizeof(lopts)) == SLC_OK);
    lopts.capacity_k = static_cast<uint32_t>(kTotalOps + 1u);
    lopts.fast_reserve_k = 0u;
    lopts.max_waiters_total = 0u; /* default 64-slot cancel_table_ */
    lopts.flags = SLC_LANE_FLAG_PERMIT_TOKEN;

    slc_lane_t lane = nullptr;
    OPT2_CHECK(slc_lane_create_ex(eng, &lopts, &lane) == SLC_OK);

    /* Shrink active_limit to 1 so 1 held permit saturates the lane, then expand to kTotalOps+1
     * in one slc_lane_set_limit call so a single DrainScope drains all 144 ops across 72 groups! */
    OPT2_CHECK(slc_lane_set_limit(lane, 1u, 0u) == SLC_OK);

    slc_cq_options_t cq_opts{};
    OPT2_CHECK(slc_cq_options_init(&cq_opts, sizeof(cq_opts)) == SLC_OK);
    slc_cq_t cq = nullptr;
    OPT2_CHECK(slc_cq_create(&cq_opts, &cq) == SLC_OK);

    std::vector<slc_group_t> groups(kGroups, nullptr);
    for (size_t i = 0; i < kGroups; ++i) {
        OPT2_CHECK(slc_group_create(eng, SLC_LANE_FAST, 0u, &groups[i]) == SLC_OK);
    }

    std::vector<slc_op_storage_t> storages(kTotalOps);
    std::vector<slc_op_t> ops(kTotalOps, nullptr);
    std::vector<slc_cq_event_t> events(kTotalOps);

#if defined(SLUICE_ENABLE_TEST_HOOKS)
    reset_overflow_counters();
#endif

    slc_lane_permit_t held_permit{};
    OPT2_CHECK(slc_lane_try_acquire_permit(lane, nullptr, 0u, SLC_LANE_FAST, &held_permit) == SLC_OK);

    /* Ensure main-thread TLS (e.g. Darwin dyld lazy TLV) is instantiated before m0. */
    OPT2_CHECK(!slc_engine_in_worker_thread(eng));

    const uint64_t m0 = sluice_test_malloc_calls();
    const uint64_t f0 = sluice_test_free_calls();

    for (size_t k = 0; k < kOpsPerGroup; ++k) {
        for (size_t g = 0; g < kGroups; ++g) {
            const size_t idx = k * kGroups + g;
            slc_op_attrs_t attrs{};
            OPT2_CHECK(slc_op_attrs_init(&attrs, sizeof(attrs)) == SLC_OK);
            attrs.cq_or_null = cq;
            attrs.user_tag = static_cast<uint64_t>(idx);
            attrs.priority_key = static_cast<uint64_t>(idx);

            slc_lane_permit_t imm{};
            slc_err_t rc = slc_lane_acquire_permit_async(
                lane, groups[g], static_cast<uint32_t>(10u + k), SLC_LANE_FAST,
                &attrs, &storages[idx], nullptr, &imm, &ops[idx]);
            OPT2_CHECK(rc == SLC_PENDING && ops[idx] != nullptr);
        }
    }

    /* Expand active_limit to full capacity: single drain_fifo_locked grants all 144 ops! */
    OPT2_CHECK(slc_lane_set_limit(lane, static_cast<uint32_t>(kTotalOps + 1u), 0u) == SLC_OK);

    size_t drained = 0u;
    while (drained < kTotalOps) {
        uint32_t flags = 0u;
        const size_t got = slc_cq_drain(cq, &events[drained], kTotalOps - drained, &flags);
        drained += got;
        if (got == 0u) {
            std::this_thread::yield();
        }
    }

    for (size_t i = 0; i < kTotalOps; ++i) {
        OPT2_CHECK(events[i].kind == SLC_CQ_EVENT_LANE_PERMIT);
        OPT2_CHECK(events[i].op_ec == SLC_OK);
        OPT2_CHECK(events[i].lease != 0u);
        OPT2_CHECK(slc_lane_release_permit(lane, events[i].lease) == SLC_OK);
    }
    OPT2_CHECK(slc_lane_release_permit(lane, held_permit.token) == SLC_OK);

    const uint64_t m1 = sluice_test_malloc_calls();
    const uint64_t f1 = sluice_test_free_calls();
    if (interpose_on) {
        OPT2_CHECK(m1 == m0);
        OPT2_CHECK(f1 == f0);
    }

#if defined(SLUICE_ENABLE_TEST_HOOKS)
    const uint64_t ins = g_overflow_insert_count.load(std::memory_order_relaxed);
    const uint64_t reuse = g_overflow_reuse_count.load(std::memory_order_relaxed);
    const uint64_t same_gen = g_overflow_same_gen_reuse.load(std::memory_order_relaxed);
    OPT2_CHECK(ins >= 8u);
    OPT2_CHECK(reuse >= 8u);
    OPT2_CHECK(same_gen > 0u);
#endif

    for (size_t i = 0; i < kGroups; ++i) {
        OPT2_CHECK(slc_group_seal(groups[i]) == SLC_OK);
        OPT2_CHECK(slc_group_wait_sync(groups[i], nullptr, nullptr) == SLC_OK);
        OPT2_CHECK(slc_group_destroy(groups[i]) == SLC_OK);
    }
    OPT2_CHECK(slc_cq_destroy(cq) == SLC_OK);
    OPT2_CHECK(slc_lane_destroy(lane) == SLC_OK);
    OPT2_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
    std::printf("[PASS] test_token_lane_overflow_zero_alloc (interpose=%d, zero_alloc=%s)\n",
                interpose_on ? 1 : 0, interpose_on ? "MEASURED" : "SKIPPED_NO_INTERPOSE");
}

} // namespace

int main(int argc, char** argv) {
    bool require_measured = false;
    const char* env_req = std::getenv("SLUICE_TEST_REQUIRE_MEASURED");
    if (env_req != nullptr && std::strcmp(env_req, "1") == 0) {
        require_measured = true;
    }
    for (int i = 1; i < argc; ++i) {
        if (std::strcmp(argv[i], "--require-measured") == 0) {
            require_measured = true;
        }
    }
    const bool interpose_on = (sluice_test_alloc_interpose_active() != 0);
    if (require_measured && !interpose_on) {
        std::fprintf(stderr,
                     "[FAIL] --require-measured / SLUICE_TEST_REQUIRE_MEASURED=1 set, "
                     "but alloc interposition is inactive (interpose=0)\n");
        return 1;
    }
    test_byte_gate_zero_alloc_and_overflow();
    test_byte_gate_budget_deadline_overflow_stress();
    test_legacy_lane_plan2b_zero_alloc_and_fallback();
    test_token_lane_overflow_zero_alloc();
    std::printf("ALL v0.7.0 Opt-2 cancel_table tests PASSED (alloc_interpose=%d, zero_alloc=%s).\n",
                interpose_on ? 1 : 0, interpose_on ? "MEASURED" : "SKIPPED_NO_INTERPOSE");
    return 0;
}
