#include <sluice/sluice_c.h>

#include "core/byte_gate.h"
#include "core/priority_pool.h"
#include "core/test_hooks.h"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <mutex>
#include <thread>
#include <vector>

extern "C" uint64_t sluice_test_malloc_calls() noexcept;
extern "C" uint64_t sluice_test_free_calls() noexcept;
extern "C" int sluice_test_alloc_interpose_active() noexcept;

#define W1_CHECK(cond)                                                          \
    do {                                                                        \
        if (!(cond)) {                                                          \
            std::fprintf(stderr, "W1 CHECK FAILED at %s:%d: %s\n",              \
                         __FILE__, __LINE__, #cond);                            \
            std::abort();                                                       \
        }                                                                       \
    } while (0)

#if defined(SLUICE_ENABLE_TEST_HOOKS)
#if defined(_WIN32)
#define SLUICE_TEST_HOOK_EXPORT __declspec(dllexport)
#else
#define SLUICE_TEST_HOOK_EXPORT __attribute__((visibility("default")))
#endif
namespace {
std::atomic<bool> g_gate_timer_hook_armed{false};
std::atomic<bool> g_gate_timer_hook_entered{false};
std::atomic<bool> g_gate_timer_hook_release{false};

std::atomic<bool> g_lane_timer_hook_armed{false};
std::atomic<bool> g_lane_timer_hook_entered{false};
std::atomic<bool> g_lane_timer_hook_release{false};

std::atomic<bool>     g_overflow_hook_armed{false};
std::atomic<void*>    g_overflow_target_grp{nullptr};
std::atomic<uint32_t> g_overflow_target_ord{UINT32_MAX};
std::atomic<bool>     g_overflow_trigger_cancel{false};
std::atomic<bool>     g_overflow_wm_published{false};
std::atomic<uint64_t> g_overflow_insert_gen{0u};
std::atomic<uint64_t> g_overflow_insert_count{0u};
std::atomic<uint64_t> g_overflow_reuse_count{0u};
std::atomic<uint64_t> g_overflow_same_gen_reuse{0u};
} // namespace

extern "C" SLUICE_TEST_HOOK_EXPORT void sluice_test_on_gate_deadline_timer_locked(void*) {
    if (g_gate_timer_hook_armed.exchange(false, std::memory_order_acq_rel)) {
        g_gate_timer_hook_entered.store(true, std::memory_order_release);
        while (!g_gate_timer_hook_release.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
    }
}

extern "C" SLUICE_TEST_HOOK_EXPORT void sluice_test_on_lane_deadline_timer_locked(void*) {
    if (g_lane_timer_hook_armed.exchange(false, std::memory_order_acq_rel)) {
        g_lane_timer_hook_entered.store(true, std::memory_order_release);
        while (!g_lane_timer_hook_release.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
    }
}

extern "C" SLUICE_TEST_HOOK_EXPORT void sluice_test_on_drain_before_op_check(void* grp, uint32_t ordinal) {
    if (g_overflow_hook_armed.load(std::memory_order_acquire) &&
        grp == g_overflow_target_grp.load(std::memory_order_relaxed) &&
        ordinal == g_overflow_target_ord.load(std::memory_order_relaxed)) {
        g_overflow_hook_armed.store(false, std::memory_order_release);
        g_overflow_trigger_cancel.store(true, std::memory_order_release);
        while (!g_overflow_wm_published.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
    }
}

extern "C" SLUICE_TEST_HOOK_EXPORT void sluice_test_on_group_cancel_watermark_published(void* grp, uint64_t) {
    if (grp == g_overflow_target_grp.load(std::memory_order_relaxed)) {
        g_overflow_wm_published.store(true, std::memory_order_release);
    }
}

extern "C" SLUICE_TEST_HOOK_EXPORT void sluice_test_on_cancel_snap_overflow(uint64_t drain_gen, bool is_reuse_hit) {
    if (!is_reuse_hit) {
        g_overflow_insert_gen.store(drain_gen, std::memory_order_relaxed);
        g_overflow_insert_count.fetch_add(1u, std::memory_order_relaxed);
    } else {
        g_overflow_reuse_count.fetch_add(1u, std::memory_order_relaxed);
        if (drain_gen == g_overflow_insert_gen.load(std::memory_order_relaxed)) {
            g_overflow_same_gen_reuse.fetch_add(1u, std::memory_order_relaxed);
        }
    }
}
#endif

namespace {

static bool gate_stats_equal(const slc_gate_stats_t& a, const slc_gate_stats_t& b) {
    return a.used_bytes == b.used_bytes &&
           a.active_leases == b.active_leases &&
           a.queued_fast == b.queued_fast &&
           a.queued_slow == b.queued_slow &&
           a.total_grants == b.total_grants &&
           a.total_cancellations == b.total_cancellations &&
           a.fast_skips_observed == b.fast_skips_observed &&
           a.used_slow_bytes == b.used_slow_bytes &&
           a.queued_bytes == b.queued_bytes &&
           a.total_overloaded == b.total_overloaded &&
           a.total_deadline_expired == b.total_deadline_expired;
}

static slc_gate_stats_t read_gate_stats(slc_gate_t g) {
    slc_gate_stats_t s{};
    s.struct_size = sizeof(s);
    s.abi_version = SLC_GATE_STATS_ABI_VERSION;
    W1_CHECK(slc_gate_get_stats(g, &s) == SLC_OK);
    return s;
}

static slc_lane_stats_t read_lane_stats(slc_lane_t l) {
    slc_lane_stats_t s{};
    s.struct_size = sizeof(s);
    s.abi_version = SLC_LANE_STATS_ABI_VERSION;
    W1_CHECK(slc_lane_get_stats(l, &s) == SLC_OK);
    return s;
}

static void noop_gate_cb(void*, slc_err_t, slc_lease_token_t) {}

static slc_err_t fail_if_called_leaf(uint32_t, void*, void* ctx) {
    auto* cnt = static_cast<std::atomic<int>*>(ctx);
    if (cnt != nullptr) {
        cnt->fetch_add(1, std::memory_order_relaxed);
    }
    return SLC_OK;
}

static void fail_if_called_done(void* ctx, slc_err_t, slc_err_t) {
    auto* cnt = static_cast<std::atomic<int>*>(ctx);
    if (cnt != nullptr) {
        cnt->fetch_add(1, std::memory_order_relaxed);
    }
}

static slc_err_t permit_init_ctx(uint32_t pid, void* user_ctx, void** out_ctx) {
    auto* base = static_cast<uintptr_t*>(user_ctx);
    *out_ctx = reinterpret_cast<void*>(base[pid]);
    return SLC_OK;
}

// ============================================================================
// Gate #1: ByteGate prealloc_lease_slots & try_acquire
// ============================================================================
void test_gate1_try_acquire_and_prealloc() {
    // Direct production helper unit tests (m1)
    using sluice::core::ByteGateCore;
    W1_CHECK(ByteGateCore::compute_next_lease_slots_cap(0u, 3u) == 3u);
    W1_CHECK(ByteGateCore::compute_next_lease_slots_cap(0u, 16u) == 16u);
    W1_CHECK(ByteGateCore::compute_next_lease_slots_cap(0u, 64u) == 64u);
    W1_CHECK(ByteGateCore::compute_next_lease_slots_cap(700000u, 700001u) == ByteGateCore::kMaxLeaseSlots);
    W1_CHECK(ByteGateCore::compute_next_lease_slots_cap(ByteGateCore::kMaxLeaseSlots,
                                                        ByteGateCore::kMaxLeaseSlots + 1u) == 0u);

    slc_engine_options_t eopts{};
    W1_CHECK(slc_engine_options_init(&eopts, sizeof(eopts)) == SLC_OK);
    eopts.compute_threads = 2u;
    slc_engine_t eng = nullptr;
    W1_CHECK(slc_engine_create(&eopts, &eng) == SLC_OK);

    // Invalid prealloc_lease_slots and reserved1
    {
        slc_gate_options_t bad{};
        W1_CHECK(slc_gate_options_init(&bad, sizeof(bad)) == SLC_OK);
        W1_CHECK(bad.abi_version == SLC_ABI_VERSION_1_4);
        bad.total_bytes = 1024;
        bad.prealloc_lease_slots = (1u << 20u) + 1u;
        slc_gate_t g = nullptr;
        W1_CHECK(slc_gate_create_ex(eng, &bad, &g) == SLC_ERR_INVALID_ARG);

        bad.prealloc_lease_slots = 16u;
        bad.reserved1 = 1u;
        W1_CHECK(slc_gate_create_ex(eng, &bad, &g) == SLC_ERR_INVALID_ARG);
    }

    // Non-power-of-two exact prealloc_lease_slots = 3
    {
        slc_gate_options_t gopts{};
        W1_CHECK(slc_gate_options_init(&gopts, sizeof(gopts)) == SLC_OK);
        gopts.total_bytes = 1000;
        gopts.prealloc_lease_slots = 3u;
        slc_gate_t gate = nullptr;
        W1_CHECK(slc_gate_create_ex(eng, &gopts, &gate) == SLC_OK);

        slc_lease_token_t l[4]{};
        /* Warm up main-thread TLS (GCC emutls / macOS dyld lazy TLV) before sampling m0 */
        {
            slc_lease_token_t warm = 0u;
            W1_CHECK(slc_gate_try_acquire(gate, nullptr, 0u, SLC_LANE_FAST, 100, &warm) == SLC_OK);
            W1_CHECK(slc_gate_release(gate, warm) == SLC_OK);
        }
        const int interpose = sluice_test_alloc_interpose_active();
        const uint64_t m0 = sluice_test_malloc_calls();
        const uint64_t f0 = sluice_test_free_calls();
        W1_CHECK(slc_gate_try_acquire(gate, nullptr, 0u, SLC_LANE_FAST, 100, &l[0]) == SLC_OK);
        W1_CHECK(slc_gate_try_acquire(gate, nullptr, 1u, SLC_LANE_FAST, 100, &l[1]) == SLC_OK);
        W1_CHECK(slc_gate_try_acquire(gate, nullptr, 2u, SLC_LANE_FAST, 100, &l[2]) == SLC_OK);
        const slc_gate_stats_t before_nomem = read_gate_stats(gate);
        W1_CHECK(slc_gate_try_acquire(gate, nullptr, 3u, SLC_LANE_FAST, 100, &l[3]) == SLC_ERR_NO_MEM);
        W1_CHECK(l[3] == 0u);
        const slc_gate_stats_t after_nomem = read_gate_stats(gate);
        W1_CHECK(gate_stats_equal(before_nomem, after_nomem));
        const uint64_t m1 = sluice_test_malloc_calls();
        const uint64_t f1 = sluice_test_free_calls();
        if (interpose) {
            W1_CHECK(m1 == m0 && f1 == f0);
        }
        for (int i = 0; i < 3; ++i) {
            W1_CHECK(slc_gate_release(gate, l[i]) == SLC_OK);
        }
        W1_CHECK(slc_gate_destroy(gate) == SLC_OK);
    }

    // Negative control (b): active_leases == 64, queued_ops == 0 AND active_leases == 1, queued_ops == 63 -> NO_MEM
    {
        slc_gate_options_t gopts{};
        W1_CHECK(slc_gate_options_init(&gopts, sizeof(gopts)) == SLC_OK);
        gopts.total_bytes = 1000;
        gopts.fast_reserve_bytes = 200;
        gopts.prealloc_lease_slots = 64u;
        slc_gate_t gate = nullptr;
        W1_CHECK(slc_gate_create_ex(eng, &gopts, &gate) == SLC_OK);

        // Case (b1): 64 active, 0 queued
        slc_lease_token_t active64[64]{};
        for (int i = 0; i < 64; ++i) {
            W1_CHECK(slc_gate_try_acquire(gate, nullptr, static_cast<uint32_t>(i), SLC_LANE_FAST, 10, &active64[i]) == SLC_OK);
        }
        slc_lease_token_t extra = 0u;
        const slc_gate_stats_t b1_pre = read_gate_stats(gate);
        W1_CHECK(slc_gate_try_acquire(gate, nullptr, 64u, SLC_LANE_FAST, 10, &extra) == SLC_ERR_NO_MEM);
        W1_CHECK(extra == 0u);
        W1_CHECK(gate_stats_equal(b1_pre, read_gate_stats(gate)));
        for (int i = 0; i < 64; ++i) {
            W1_CHECK(slc_gate_release(gate, active64[i]) == SLC_OK);
        }

        // Case (b2): 1 active (700B SLOW), 63 queued (200B SLOW each); fast_q empty -> 100B FAST would be grantable -> NO_MEM!
        slc_lease_token_t slow_held = 0u;
        W1_CHECK(slc_gate_try_acquire(gate, nullptr, 0u, SLC_LANE_SLOW, 700, &slow_held) == SLC_OK);
        std::vector<slc_op_storage_t> qstor(63);
        std::vector<slc_op_t> qops(63, nullptr);
        for (int i = 0; i < 63; ++i) {
            slc_lease_token_t dummy = 0u;
            W1_CHECK(slc_gate_acquire_async(
                gate, nullptr, static_cast<uint32_t>(i + 1), SLC_LANE_SLOW, 200,
                &qstor[i], noop_gate_cb, nullptr, &dummy, &qops[i]) == SLC_PENDING);
        }
        const slc_gate_stats_t b2_pre = read_gate_stats(gate);
        const int interpose = sluice_test_alloc_interpose_active();
        const uint64_t m0 = sluice_test_malloc_calls();
        const uint64_t f0 = sluice_test_free_calls();
        W1_CHECK(slc_gate_try_acquire(gate, nullptr, 100u, SLC_LANE_FAST, 100, &extra) == SLC_ERR_NO_MEM);
        const uint64_t m1 = sluice_test_malloc_calls();
        const uint64_t f1 = sluice_test_free_calls();
        if (interpose) {
            W1_CHECK(m1 == m0 && f1 == f0);
        }
        W1_CHECK(gate_stats_equal(b2_pre, read_gate_stats(gate)));

        for (int i = 0; i < 63; ++i) {
            W1_CHECK(slc_op_cancel(qops[i]));
        }
        W1_CHECK(slc_gate_release(gate, slow_held) == SLC_OK);
        W1_CHECK(slc_gate_destroy(gate) == SLC_OK);
    }

    // Negative control (c): expired soft_deadline_ms group
    {
        slc_gate_options_t gopts{};
        W1_CHECK(slc_gate_options_init(&gopts, sizeof(gopts)) == SLC_OK);
        gopts.total_bytes = 1024;
        slc_gate_t gate = nullptr;
        W1_CHECK(slc_gate_create_ex(eng, &gopts, &gate) == SLC_OK);

        slc_group_t grp = nullptr;
        W1_CHECK(slc_group_create(eng, SLC_LANE_FAST, 5u, &grp) == SLC_OK);
        std::this_thread::sleep_for(std::chrono::milliseconds(20));

        const slc_gate_stats_t pre = read_gate_stats(gate);
        slc_lease_token_t tok = 0u;
        W1_CHECK(slc_gate_try_acquire(gate, grp, 0u, SLC_LANE_FAST, 64, &tok) == SLC_ERR_TIMEOUT);
        W1_CHECK(tok == 0u);
        W1_CHECK(gate_stats_equal(pre, read_gate_stats(gate)));

        slc_group_stats_t gs{};
        gs.struct_size = sizeof(gs);
        gs.abi_version = SLC_GROUP_STATS_ABI_VERSION;
        W1_CHECK(slc_group_get_stats(grp, &gs) == SLC_OK);
        W1_CHECK(gs.cancel_active == 1u);
        uint32_t mord = 99u;
        slc_err_t merr = SLC_OK;
        W1_CHECK(slc_group_min_error(grp, &mord, &merr) == SLC_OK);
        W1_CHECK(merr == SLC_ERR_TIMEOUT);

        W1_CHECK(slc_group_seal(grp) == SLC_OK);
        W1_CHECK(slc_group_wait_sync(grp, nullptr, nullptr) == SLC_OK);
        W1_CHECK(slc_group_destroy(grp) == SLC_OK);
        W1_CHECK(slc_gate_destroy(gate) == SLC_OK);
    }

#if defined(SLUICE_ENABLE_TEST_HOOKS)
    // Negative control (a): ACTIVE timer holding ByteGateCore::mu_ -> try_acquire returns BUSY immediately
    {
        slc_gate_options_t gopts{};
        W1_CHECK(slc_gate_options_init(&gopts, sizeof(gopts)) == SLC_OK);
        gopts.total_bytes = 1024;
        gopts.deadline_mode = SLC_DEADLINE_MODE_ACTIVE;
        slc_gate_t gate = nullptr;
        W1_CHECK(slc_gate_create_ex(eng, &gopts, &gate) == SLC_OK);

        slc_lease_token_t hold = 0u;
        W1_CHECK(slc_gate_try_acquire(gate, nullptr, 0u, SLC_LANE_FAST, 1024, &hold) == SLC_OK);

        g_gate_timer_hook_entered.store(false, std::memory_order_relaxed);
        g_gate_timer_hook_release.store(false, std::memory_order_relaxed);
        g_gate_timer_hook_armed.store(true, std::memory_order_release);

        slc_op_attrs_t attrs{};
        W1_CHECK(slc_op_attrs_init(&attrs, sizeof(attrs)) == SLC_OK);
        attrs.queue_deadline_ms = 5u;
        slc_op_storage_t st{};
        slc_lease_token_t dummy = 0u;
        slc_op_t op = nullptr;
        W1_CHECK(slc_gate_acquire_async_ex(
            gate, nullptr, 1u, SLC_LANE_FAST, 128, &attrs, &st, noop_gate_cb, nullptr, &dummy, &op) == SLC_PENDING);

        while (!g_gate_timer_hook_entered.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
        // Timer thread holds ByteGateCore::mu_ right now -> try_acquire MUST return BUSY without blocking!
        slc_lease_token_t probe = 0u;
        W1_CHECK(slc_gate_try_acquire(gate, nullptr, 2u, SLC_LANE_FAST, 64, &probe) == SLC_ERR_BUSY);
        W1_CHECK(probe == 0u);

        g_gate_timer_hook_release.store(true, std::memory_order_release);
        std::this_thread::sleep_for(std::chrono::milliseconds(15));
        W1_CHECK(slc_gate_release(gate, hold) == SLC_OK);
        while (read_gate_stats(gate).queued_fast > 0u) {
            std::this_thread::yield();
        }
        W1_CHECK(slc_gate_destroy(gate) == SLC_OK);
    }
#endif

    // R7-M09: Multi-threaded staged + chaos test (pre-saturated PENDING probes for release-grant,
    // op_cancel, and ACTIVE deadline, followed by concurrent try_acquire/shrink/release/async/cancel)
    {
        slc_gate_options_t gopts{};
        W1_CHECK(slc_gate_options_init(&gopts, sizeof(gopts)) == SLC_OK);
        gopts.total_bytes = 512;
        gopts.fast_reserve_bytes = 128;
        gopts.prealloc_lease_slots = 64u;
        gopts.deadline_mode = SLC_DEADLINE_MODE_ACTIVE;
        slc_gate_t gate = nullptr;
        W1_CHECK(slc_gate_create_ex(eng, &gopts, &gate) == SLC_OK);

        slc_cq_t gcq = nullptr;
        W1_CHECK(slc_cq_create(nullptr, &gcq) == SLC_OK);

        constexpr int kProbeCount = 3; // 0=release/shrink grant, 1=op_cancel, 2=ACTIVE deadline
        constexpr int kAsyncPerThread = 40;
        constexpr int kAsyncThreads = 2;
        constexpr int kTotalAsync = kProbeCount + kAsyncPerThread * kAsyncThreads;
        struct GateSlot {
            slc_op_storage_t stor{};
            std::atomic<slc_op_t> op{nullptr};
            std::atomic<int> terminals{0};
            std::atomic<int> terminal_ec{0};
            std::atomic<bool> pending{false};
        };
        std::vector<GateSlot> gslots(kTotalAsync);

        // Phase 0: Saturate gate completely so all 3 designated probe ops are guaranteed SLC_PENDING
        slc_lease_token_t hold_tok = 0u;
        W1_CHECK(slc_gate_try_acquire(gate, nullptr, 0u, SLC_LANE_FAST, 512, &hold_tok) == SLC_OK);
        W1_CHECK(hold_tok != 0u);

        std::atomic<int> ready{0};
        std::atomic<bool> go{false};
        std::atomic<bool> probes_phase1_done{false};
        std::atomic<bool> chaos_go{false};
        std::atomic<bool> producers_done{false};
        std::atomic<int> pending_submitted{0};
        std::atomic<int> cq_terminals{0};
        std::atomic<int> async_direct_grants{0};
        std::atomic<int> async_cq_grants{0};
        std::atomic<int> async_cq_cancelled{0};
        std::atomic<int> async_cq_expired{0};

        for (int p = 0; p < kProbeCount; ++p) {
            slc_op_attrs_t attrs{};
            W1_CHECK(slc_op_attrs_init(&attrs, sizeof(attrs)) == SLC_OK);
            attrs.cq_or_null = gcq;
            attrs.user_tag = static_cast<uint64_t>(p);
            if (p == 2) {
                attrs.queue_deadline_ms = 5u;
            }
            slc_lease_token_t tok = 0u;
            slc_op_t op = nullptr;
            slc_err_t rc = slc_gate_acquire_async_ex(
                gate, nullptr, static_cast<uint32_t>(p), SLC_LANE_FAST, 256,
                &attrs, &gslots[p].stor, nullptr, nullptr, &tok, &op);
            W1_CHECK(rc == SLC_PENDING);
            W1_CHECK(op != nullptr);
            gslots[p].op.store(op, std::memory_order_release);
            gslots[p].pending.store(true, std::memory_order_release);
            pending_submitted.fetch_add(1, std::memory_order_release);
        }

        // Single-consumer CQ drainer thread
        std::thread drainer([&]() {
            ready.fetch_add(1, std::memory_order_release);
            while (!go.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            slc_cq_event_t evs[8]{};
            uint32_t fl = 0u;
            for (;;) {
                size_t n = slc_cq_drain(gcq, evs, 8u, &fl);
                for (size_t i = 0u; i < n; ++i) {
                    W1_CHECK(evs[i].kind == SLC_CQ_EVENT_GATE);
                    const size_t idx = static_cast<size_t>(evs[i].user_tag);
                    W1_CHECK(idx < gslots.size());
                    gslots[idx].terminal_ec.store(static_cast<int>(evs[i].op_ec), std::memory_order_release);
                    W1_CHECK(gslots[idx].terminals.fetch_add(1, std::memory_order_acq_rel) == 0);
                    if (evs[i].op_ec == SLC_OK) {
                        W1_CHECK(evs[i].lease != 0u);
                        W1_CHECK(slc_gate_release(gate, evs[i].lease) == SLC_OK);
                        async_cq_grants.fetch_add(1, std::memory_order_relaxed);
                    } else if (evs[i].op_ec == SLC_ERR_CANCELLED) {
                        async_cq_cancelled.fetch_add(1, std::memory_order_relaxed);
                    } else if (evs[i].op_ec == SLC_ERR_DEADLINE_EXCEEDED) {
                        async_cq_expired.fetch_add(1, std::memory_order_relaxed);
                    } else {
                        W1_CHECK(false);
                    }
                    cq_terminals.fetch_add(1, std::memory_order_release);
                }
                if (n == 0u && producers_done.load(std::memory_order_acquire) &&
                    cq_terminals.load(std::memory_order_acquire) == pending_submitted.load(std::memory_order_acquire)) {
                    break;
                }
                if (n == 0u) {
                    std::this_thread::yield();
                }
            }
        });

        std::vector<std::thread> threads;
        // 2 try_acquire + shrink + release threads (thread 0 also drives staged probe release)
        for (int t = 0; t < 2; ++t) {
            threads.emplace_back([&, t]() {
                ready.fetch_add(1, std::memory_order_release);
                while (!go.load(std::memory_order_acquire)) {
                    std::this_thread::yield();
                }
                if (t == 0) {
                    // Cancel probe 1 while gate is saturated; wait for probe 1 (cancel) and probe 2 (ACTIVE deadline)
                    W1_CHECK(slc_op_cancel(gslots[1].op.load(std::memory_order_acquire)) != 0);
                    while (gslots[1].terminals.load(std::memory_order_acquire) == 0 ||
                           gslots[2].terminals.load(std::memory_order_acquire) == 0) {
                        std::this_thread::yield();
                    }
                    // Shrink hold_tok from 512 -> 256 to grant probe 0 (needs 256 bytes), then release hold_tok
                    W1_CHECK(slc_gate_shrink_lease(gate, hold_tok, 256) == SLC_OK);
                    while (gslots[0].terminals.load(std::memory_order_acquire) == 0) {
                        std::this_thread::yield();
                    }
                    W1_CHECK(slc_gate_release(gate, hold_tok) == SLC_OK);
                    probes_phase1_done.store(true, std::memory_order_release);
                    chaos_go.store(true, std::memory_order_release);
                } else {
                    while (!chaos_go.load(std::memory_order_acquire)) {
                        std::this_thread::yield();
                    }
                }
                for (int i = 0; i < 200; ++i) {
                    slc_lease_token_t tok = 0u;
                    slc_lane_class_t cls = ((t + i) & 1) ? SLC_LANE_SLOW : SLC_LANE_FAST;
                    if (slc_gate_try_acquire(gate, nullptr, 0u, cls, 128, &tok) == SLC_OK) {
                        (void)slc_gate_shrink_lease(gate, tok, 64);
                        W1_CHECK(slc_gate_release(gate, tok) == SLC_OK);
                    }
                }
            });
        }
        // 2 acquire_async_ex (+ occasional cancel) threads
        for (int at = 0; at < kAsyncThreads; ++at) {
            threads.emplace_back([&, at]() {
                ready.fetch_add(1, std::memory_order_release);
                while (!go.load(std::memory_order_acquire)) {
                    std::this_thread::yield();
                }
                while (!chaos_go.load(std::memory_order_acquire)) {
                    std::this_thread::yield();
                }
                for (int i = 0; i < kAsyncPerThread; ++i) {
                    const int idx = kProbeCount + at * kAsyncPerThread + i;
                    slc_op_attrs_t attrs{};
                    W1_CHECK(slc_op_attrs_init(&attrs, sizeof(attrs)) == SLC_OK);
                    attrs.cq_or_null = gcq;
                    attrs.user_tag = static_cast<uint64_t>(idx);
                    slc_lane_class_t cls = ((at + i) & 1) ? SLC_LANE_SLOW : SLC_LANE_FAST;
                    slc_lease_token_t tok = 0u;
                    slc_op_t op = nullptr;
                    slc_err_t rc = slc_gate_acquire_async_ex(
                        gate, nullptr, static_cast<uint32_t>(idx), cls, 256,
                        &attrs, &gslots[idx].stor, nullptr, nullptr, &tok, &op);
                    if (rc == SLC_OK) {
                        W1_CHECK(tok != 0u);
                        (void)slc_gate_shrink_lease(gate, tok, 128);
                        W1_CHECK(slc_gate_release(gate, tok) == SLC_OK);
                        async_direct_grants.fetch_add(1, std::memory_order_relaxed);
                    } else if (rc == SLC_PENDING) {
                        gslots[idx].pending.store(true, std::memory_order_release);
                        pending_submitted.fetch_add(1, std::memory_order_release);
                        if ((i % 5) == 0 && op != nullptr) {
                            (void)slc_op_cancel(op);
                        }
                    } else {
                        W1_CHECK(false);
                    }
                }
            });
        }

        while (ready.load(std::memory_order_acquire) < 5) {
            std::this_thread::yield();
        }
        go.store(true, std::memory_order_release);

        for (auto& th : threads) {
            th.join();
        }
        producers_done.store(true, std::memory_order_release);
        drainer.join();

        W1_CHECK(probes_phase1_done.load());
        W1_CHECK(pending_submitted.load() >= kProbeCount);
        W1_CHECK(cq_terminals.load() == pending_submitted.load());
        // M09: Every predetermined outcome MUST be hit >= 1 time with distinct tags (no 0==0 vacuous pass)
        W1_CHECK(gslots[0].terminals.load() == 1 && gslots[0].terminal_ec.load() == SLC_OK);
        W1_CHECK(gslots[1].terminals.load() == 1 && gslots[1].terminal_ec.load() == SLC_ERR_CANCELLED);
        W1_CHECK(gslots[2].terminals.load() == 1 && gslots[2].terminal_ec.load() == SLC_ERR_DEADLINE_EXCEEDED);
        W1_CHECK(async_cq_grants.load() >= 1);
        W1_CHECK(async_cq_cancelled.load() >= 1);
        W1_CHECK(async_cq_expired.load() >= 1);
        for (int idx = 0; idx < kTotalAsync; ++idx) {
            if (gslots[idx].pending.load()) {
                W1_CHECK(gslots[idx].terminals.load() == 1);
            } else {
                W1_CHECK(gslots[idx].terminals.load() == 0);
            }
        }
        W1_CHECK(read_gate_stats(gate).active_leases == 0u);
        W1_CHECK(read_gate_stats(gate).used_bytes == 0);
        W1_CHECK(slc_cq_destroy(gcq) == SLC_OK);
        W1_CHECK(slc_gate_destroy(gate) == SLC_OK);
    }

    W1_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
    std::printf("  [PASS] Gate #1: try_acquire & prealloc_lease_slots\n");
}

// ============================================================================
// Gate #2 & #3: Token Mode Lane linearization, group admission, overflow, chaos, isolation
// ============================================================================
void test_gate2_and_gate3_token_mode() {
    slc_engine_options_t eopts{};
    W1_CHECK(slc_engine_options_init(&eopts, sizeof(eopts)) == SLC_OK);
    eopts.compute_threads = 2u;
    slc_engine_t eng = nullptr;
    W1_CHECK(slc_engine_create(&eopts, &eng) == SLC_OK);

    // m4: next_lane_tag_from_atomic full 2^20 - 1 cycle
    {
        std::atomic<uint32_t> seq{1u};
        constexpr uint32_t kPeriod = (1u << 20u) - 1u;
        std::vector<uint8_t> seen(1u << 20u, 0u);
        uint32_t first = 0u;
        for (uint32_t i = 0u; i < kPeriod; ++i) {
            const uint32_t tag = sluice::core::EngineCore::next_lane_tag_from_atomic(seq);
            W1_CHECK(tag != 0u && tag < (1u << 20u));
            W1_CHECK(seen[tag] == 0u);
            seen[tag] = 1u;
            if (i == 0u) {
                first = tag;
            }
        }
        const uint32_t wrapped = sluice::core::EngineCore::next_lane_tag_from_atomic(seq);
        W1_CHECK(wrapped == first);
    }

    // Gate #3: Cross-mode mutual exclusion & capacity_k > (1u<<20)
    {
        slc_lane_options_t lopts{};
        W1_CHECK(slc_lane_options_init(&lopts, sizeof(lopts)) == SLC_OK);
        lopts.capacity_k = (1u << 20u) + 1u;
        lopts.flags = SLC_LANE_FLAG_PERMIT_TOKEN;
        slc_lane_t bad_lane = nullptr;
        W1_CHECK(slc_lane_create_ex(eng, &lopts, &bad_lane) == SLC_ERR_INVALID_ARG);

        // Create Token Lane and Legacy Lane
        lopts.capacity_k = 1u;
        lopts.flags = SLC_LANE_FLAG_PERMIT_TOKEN;
        slc_lane_t tlane = nullptr;
        W1_CHECK(slc_lane_create_ex(eng, &lopts, &tlane) == SLC_OK);

        lopts.flags = 0u;
        slc_lane_t llane = nullptr;
        W1_CHECK(slc_lane_create_ex(eng, &lopts, &llane) == SLC_OK);

        slc_cq_t cq = nullptr;
        W1_CHECK(slc_cq_create(nullptr, &cq) == SLC_OK);

        std::atomic<int> forbidden_calls{0};
        slc_err_t lrc = SLC_ERR_INTERNAL;
        slc_op_storage_t st{};
        slc_op_t op = nullptr;
        slc_op_attrs_t attrs{};
        W1_CHECK(slc_op_attrs_init(&attrs, sizeof(attrs)) == SLC_OK);
        attrs.cq_or_null = cq;

        // 5 legacy APIs on Token Lane -> INVALID_ARG
        W1_CHECK(slc_lane_run_sync(tlane, nullptr, 0u, SLC_LANE_FAST, fail_if_called_leaf, &forbidden_calls, &lrc) == SLC_ERR_INVALID_ARG);
        W1_CHECK(lrc == SLC_OK);
        W1_CHECK(slc_lane_run_sync_prio(tlane, nullptr, 0u, SLC_LANE_FAST, 1u, fail_if_called_leaf, &forbidden_calls, &lrc) == SLC_ERR_INVALID_ARG);
        W1_CHECK(slc_lane_run_async(tlane, nullptr, 0u, SLC_LANE_FAST, &st, fail_if_called_leaf, &forbidden_calls, fail_if_called_done, &forbidden_calls, &lrc, &op) == SLC_ERR_INVALID_ARG);
        W1_CHECK(slc_lane_run_async_prio(tlane, nullptr, 0u, SLC_LANE_FAST, 1u, &st, fail_if_called_leaf, &forbidden_calls, fail_if_called_done, &forbidden_calls, &lrc, &op) == SLC_ERR_INVALID_ARG);
        W1_CHECK(slc_lane_run_async_ex(tlane, nullptr, 0u, SLC_LANE_FAST, &attrs, &st, fail_if_called_leaf, &forbidden_calls, nullptr, nullptr, &lrc, &op) == SLC_ERR_INVALID_ARG);
        W1_CHECK(forbidden_calls.load() == 0);

        // 3 token APIs on Legacy Lane -> INVALID_ARG
        slc_lane_permit_t perm{};
        W1_CHECK(slc_lane_try_acquire_permit(llane, nullptr, 0u, SLC_LANE_FAST, &perm) == SLC_ERR_INVALID_ARG);
        W1_CHECK(slc_lane_acquire_permit_async(llane, nullptr, 0u, SLC_LANE_FAST, &attrs, &st, nullptr, &perm, &op) == SLC_ERR_INVALID_ARG);
        W1_CHECK(slc_lane_release_permit(llane, 1u) == SLC_ERR_INVALID_ARG);

        // Token Lane acquire_permit_async rejects NULL attrs or NULL cq_or_null
        W1_CHECK(slc_lane_acquire_permit_async(tlane, nullptr, 0u, SLC_LANE_FAST, nullptr, &st, nullptr, &perm, &op) == SLC_ERR_INVALID_ARG);
        slc_op_attrs_t no_cq_attrs{};
        W1_CHECK(slc_op_attrs_init(&no_cq_attrs, sizeof(no_cq_attrs)) == SLC_OK);
        W1_CHECK(slc_lane_acquire_permit_async(tlane, nullptr, 0u, SLC_LANE_FAST, &no_cq_attrs, &st, nullptr, &perm, &op) == SLC_ERR_INVALID_ARG);

        W1_CHECK(slc_cq_destroy(cq) == SLC_OK);
        W1_CHECK(slc_lane_destroy(tlane) == SLC_OK);
        W1_CHECK(slc_lane_destroy(llane) == SLC_OK);
    }

    // Gate #2 (2a) & (2b): Queued grant full retirement (no deadline + with deadline) & unified fast-path accounting
    for (int with_deadline = 0; with_deadline < 2; ++with_deadline) {
        uintptr_t slot_ctxs[1] = {0x12345678ULL};
        slc_lane_ops_t lops{};
        W1_CHECK(slc_lane_ops_init(&lops, sizeof(lops)) == SLC_OK);
        lops.user_ctx = slot_ctxs;
        lops.init_permit = permit_init_ctx;

        slc_lane_options_t opts{};
        W1_CHECK(slc_lane_options_init(&opts, sizeof(opts)) == SLC_OK);
        opts.capacity_k = 1u;
        opts.deadline_mode = with_deadline ? SLC_DEADLINE_MODE_ACTIVE : SLC_DEADLINE_MODE_LAZY;
        opts.flags = SLC_LANE_FLAG_PERMIT_TOKEN | SLC_FLAG_LATENCY_HIST;
        opts.ops = &lops;
        slc_lane_t lane = nullptr;
        W1_CHECK(slc_lane_create_ex(eng, &opts, &lane) == SLC_OK);

        slc_cq_t cq = nullptr;
        W1_CHECK(slc_cq_create(nullptr, &cq) == SLC_OK);

        // (2b) Fast-path try_acquire_permit + acquire_permit_async accounting check
        if (!with_deadline) {
            slc_lane_permit_t p1{};
            W1_CHECK(slc_lane_try_acquire_permit(lane, nullptr, 0u, SLC_LANE_FAST, &p1) == SLC_OK);
            W1_CHECK(p1.token != 0u && p1.permit_ctx == reinterpret_cast<void*>(slot_ctxs[0]));
            slc_latency_hist_t wh{};
            wh.struct_size = sizeof(wh);
            wh.abi_version = SLC_LATENCY_HIST_ABI_VERSION;
            W1_CHECK(read_lane_stats(lane).total_runs == 1u);
            W1_CHECK(slc_lane_get_latency(lane, &wh, nullptr) == SLC_OK);
            W1_CHECK(wh.total_samples == 1u);
            W1_CHECK(slc_lane_release_permit(lane, p1.token) == SLC_OK);

            slc_op_attrs_t attrs{};
            W1_CHECK(slc_op_attrs_init(&attrs, sizeof(attrs)) == SLC_OK);
            attrs.cq_or_null = cq;
            slc_op_storage_t st{};
            slc_lane_permit_t p2{};
            slc_op_t op = nullptr;
            W1_CHECK(slc_lane_acquire_permit_async(lane, nullptr, 1u, SLC_LANE_FAST, &attrs, &st, nullptr, &p2, &op) == SLC_OK);
            W1_CHECK(op == nullptr && p2.token != 0u && p2.token != p1.token);
            W1_CHECK(read_lane_stats(lane).total_runs == 2u);
            W1_CHECK(slc_lane_get_latency(lane, &wh, nullptr) == SLC_OK);
            W1_CHECK(wh.total_samples == 2u);
            W1_CHECK(slc_lane_release_permit(lane, p2.token) == SLC_OK);
        }

        // (2a) Queued grant full retirement
        const uint64_t base_runs = read_lane_stats(lane).total_runs;
        slc_lane_permit_t permA{};
        W1_CHECK(slc_lane_try_acquire_permit(lane, nullptr, 0u, SLC_LANE_FAST, &permA) == SLC_OK);

        slc_op_attrs_t attrs{};
        W1_CHECK(slc_op_attrs_init(&attrs, sizeof(attrs)) == SLC_OK);
        attrs.cq_or_null = cq;
        attrs.queue_deadline_ms = with_deadline ? 5000u : 0u;
        slc_op_storage_t stB{};
        slc_lane_permit_t permB_fast{};
        slc_op_t opB = nullptr;
        W1_CHECK(slc_lane_acquire_permit_async(lane, nullptr, 1u, SLC_LANE_FAST, &attrs, &stB, nullptr, &permB_fast, &opB) == SLC_PENDING);
        W1_CHECK(opB != nullptr && permB_fast.token == 0u);

        W1_CHECK(slc_lane_release_permit(lane, permA.token) == SLC_OK);

        slc_cq_event_t evs[4]{};
        uint32_t fl = 0u;
        W1_CHECK(slc_cq_drain(cq, evs, 4u, &fl) == 1u);
        W1_CHECK(slc_cq_drain(cq, evs + 1, 3u, &fl) == 0u);
        W1_CHECK(evs[0].kind == SLC_CQ_EVENT_LANE_PERMIT && evs[0].op_ec == SLC_OK && evs[0].lease != 0u);

        slc_lane_permit_t permB{};
        W1_CHECK(slc_cq_event_extract_permit(&evs[0], &permB) == SLC_OK);
        W1_CHECK(permB.token != 0u && permB.token != permA.token &&
                 permB.permit_id == 0u && permB.permit_ctx == reinterpret_cast<void*>(slot_ctxs[0]));

        W1_CHECK(slc_lane_release_permit(lane, permB.token) == SLC_OK);
        W1_CHECK(slc_lane_release_permit(lane, permB.token) == SLC_ERR_INVALID_ARG);

        const slc_lane_stats_t final_st = read_lane_stats(lane);
        W1_CHECK(final_st.active_permits == 0u && final_st.queued_fast == 0u &&
                 final_st.queued_slow == 0u && final_st.total_runs == base_runs + 2u);
        W1_CHECK(slc_lane_destroy(lane) == SLC_OK);
        W1_CHECK(slc_cq_destroy(cq) == SLC_OK);
    }

    // Gate #2 (3): Group admission & pending registration (B2)
    {
        slc_lane_options_t opts{};
        W1_CHECK(slc_lane_options_init(&opts, sizeof(opts)) == SLC_OK);
        opts.capacity_k = 1u;
        opts.flags = SLC_LANE_FLAG_PERMIT_TOKEN;
        slc_lane_t lane = nullptr;
        W1_CHECK(slc_lane_create_ex(eng, &opts, &lane) == SLC_OK);

        slc_cq_t cq = nullptr;
        W1_CHECK(slc_cq_create(nullptr, &cq) == SLC_OK);

        // (3a) Cancelled group rejects ordinal >= from, admits lower ordinal; Drained returns BUSY
        slc_group_t grp = nullptr;
        W1_CHECK(slc_group_create(eng, SLC_LANE_FAST, 0u, &grp) == SLC_OK);
        W1_CHECK(slc_group_request_cancel(grp, 5u, SLC_ERR_CANCELLED) == SLC_OK);

        slc_lane_permit_t p{};
        W1_CHECK(slc_lane_try_acquire_permit(lane, grp, 5u, SLC_LANE_FAST, &p) == SLC_ERR_CANCELLED);
        slc_op_attrs_t attrs{};
        W1_CHECK(slc_op_attrs_init(&attrs, sizeof(attrs)) == SLC_OK);
        attrs.cq_or_null = cq;
        slc_op_storage_t st{};
        slc_op_t op = nullptr;
        W1_CHECK(slc_lane_acquire_permit_async(lane, grp, 5u, SLC_LANE_FAST, &attrs, &st, nullptr, &p, &op) == SLC_ERR_CANCELLED);
        W1_CHECK(read_lane_stats(lane).active_permits == 0u);

        // Lower ordinal (4 < 5) still admitted!
        W1_CHECK(slc_lane_try_acquire_permit(lane, grp, 4u, SLC_LANE_FAST, &p) == SLC_OK);
        W1_CHECK(slc_lane_release_permit(lane, p.token) == SLC_OK);

        W1_CHECK(slc_group_seal(grp) == SLC_OK);
        W1_CHECK(slc_group_wait_sync(grp, nullptr, nullptr) == SLC_OK);
        W1_CHECK(slc_lane_try_acquire_permit(lane, grp, 0u, SLC_LANE_FAST, &p) == SLC_ERR_BUSY);
        W1_CHECK(slc_group_destroy(grp) == SLC_OK);

        // (3b) Queued grouped op + seal + notify_on_drained -> CANCELLED event strictly before GROUP_DRAINED
        slc_group_t grp2 = nullptr;
        W1_CHECK(slc_group_create(eng, SLC_LANE_FAST, 0u, &grp2) == SLC_OK);
        slc_lane_permit_t hold{};
        W1_CHECK(slc_lane_try_acquire_permit(lane, nullptr, 0u, SLC_LANE_FAST, &hold) == SLC_OK);
        W1_CHECK(slc_lane_acquire_permit_async(lane, grp2, 2u, SLC_LANE_FAST, &attrs, &st, nullptr, &p, &op) == SLC_PENDING);
        slc_cq_node_t gnode{};
        W1_CHECK(slc_cq_node_init(&gnode, sizeof(gnode)) == SLC_OK);
        W1_CHECK(slc_group_notify_on_drained(grp2, cq, &gnode, nullptr, 999u) == SLC_OK);
        W1_CHECK(slc_group_seal(grp2) == SLC_OK);
        W1_CHECK(slc_group_request_cancel(grp2, 0u, SLC_ERR_CANCELLED) == SLC_OK);

        slc_cq_event_t evs[4]{};
        uint32_t fl = 0u;
        W1_CHECK(slc_cq_drain(cq, evs, 4u, &fl) == 2u);
        W1_CHECK(evs[0].kind == SLC_CQ_EVENT_LANE_PERMIT && evs[0].op_ec == SLC_ERR_CANCELLED && evs[0].lease == 0u);
        W1_CHECK(evs[1].kind == SLC_CQ_EVENT_GROUP_DRAINED && evs[1].user_tag == 999u);

        W1_CHECK(slc_lane_release_permit(lane, hold.token) == SLC_OK);
        W1_CHECK(slc_group_destroy(grp2) == SLC_OK);
        W1_CHECK(slc_cq_destroy(cq) == SLC_OK);
        W1_CHECK(slc_lane_destroy(lane) == SLC_OK);
    }

    // Gate #2 (4a) & (4b): Zero-warmup first grouped SLC_PENDING & single-round 65-group overflow chain
    {
        slc_lane_options_t opts{};
        W1_CHECK(slc_lane_options_init(&opts, sizeof(opts)) == SLC_OK);
        opts.capacity_k = 1u;
        opts.deadline_mode = SLC_DEADLINE_MODE_LAZY;
        opts.flags = SLC_LANE_FLAG_PERMIT_TOKEN;
        slc_lane_t lane = nullptr;
        W1_CHECK(slc_lane_create_ex(eng, &opts, &lane) == SLC_OK);

        slc_cq_t cq = nullptr;
        W1_CHECK(slc_cq_create(nullptr, &cq) == SLC_OK);

        std::vector<slc_group_t> groups(65, nullptr);
        for (size_t i = 0; i < 65; ++i) {
            W1_CHECK(slc_group_create(eng, SLC_LANE_FAST, 0u, &groups[i]) == SLC_OK);
        }
        std::vector<slc_op_storage_t> stors(66);
        std::vector<slc_op_t> ops(66, nullptr);
        slc_lane_permit_t hold{};
        W1_CHECK(slc_lane_try_acquire_permit(lane, nullptr, 0u, SLC_LANE_FAST, &hold) == SLC_OK);

#if defined(SLUICE_ENABLE_TEST_HOOKS)
        g_overflow_target_grp.store(groups[64], std::memory_order_relaxed);
        g_overflow_target_ord.store(1u, std::memory_order_relaxed);
        g_overflow_trigger_cancel.store(false, std::memory_order_relaxed);
        g_overflow_wm_published.store(false, std::memory_order_relaxed);
        g_overflow_insert_gen.store(0u, std::memory_order_relaxed);
        g_overflow_insert_count.store(0u, std::memory_order_relaxed);
        g_overflow_reuse_count.store(0u, std::memory_order_relaxed);
        g_overflow_same_gen_reuse.store(0u, std::memory_order_relaxed);
        g_overflow_hook_armed.store(true, std::memory_order_release);

        std::atomic<bool> helper_ready{false};
        std::atomic<bool> helper_can_exit{false};
        std::thread cancel_helper([grp64 = groups[64], eng, &helper_ready, &helper_can_exit]() {
            (void)slc_engine_in_worker_thread(eng);
            helper_ready.store(true, std::memory_order_release);
            while (!g_overflow_trigger_cancel.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            (void)slc_group_request_cancel(grp64, 0u, SLC_ERR_CANCELLED);
            while (!helper_can_exit.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
        });
        while (!helper_ready.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
#endif

        slc_op_attrs_t attrs{};
        W1_CHECK(slc_op_attrs_init(&attrs, sizeof(attrs)) == SLC_OK);
        attrs.cq_or_null = cq;
        attrs.priority_key = 0u;
        attrs.queue_deadline_ms = 20u;

        const int interpose = sluice_test_alloc_interpose_active();
        const uint64_t m0 = sluice_test_malloc_calls();
        const uint64_t f0 = sluice_test_free_calls();

        for (size_t i = 0; i < 64; ++i) {
            slc_lane_permit_t pf{};
            attrs.user_tag = i;
            W1_CHECK(slc_lane_acquire_permit_async(
                lane, groups[i], 0u, SLC_LANE_FAST, &attrs, &stors[i], nullptr, &pf, &ops[i]) == SLC_PENDING);
        }
        // Group 64: 2 ops (ordinal 0 and 1)
        for (uint32_t k = 0u; k < 2u; ++k) {
            slc_lane_permit_t pf{};
            attrs.user_tag = 64u + k;
            W1_CHECK(slc_lane_acquire_permit_async(
                lane, groups[64], k, SLC_LANE_FAST, &attrs, &stors[64u + k], nullptr, &pf, &ops[64u + k]) == SLC_PENDING);
        }

        // Non-allocating wait until all 66 LAZY deadlines expire
        auto deadline_t = std::chrono::steady_clock::now() + std::chrono::milliseconds(40);
        while (std::chrono::steady_clock::now() < deadline_t) {
            std::this_thread::yield();
        }

        // Single release_permit sweeps all 66 ops in one drain_gen
        W1_CHECK(slc_lane_release_permit(lane, hold.token) == SLC_OK);

        const uint64_t m1 = sluice_test_malloc_calls();
        const uint64_t f1 = sluice_test_free_calls();
        if (interpose) {
            W1_CHECK(m1 == m0 && f1 == f0);
        }

#if defined(SLUICE_ENABLE_TEST_HOOKS)
        helper_can_exit.store(true, std::memory_order_release);
        cancel_helper.join();
        W1_CHECK(g_overflow_insert_count.load() > 0u);
        W1_CHECK(g_overflow_same_gen_reuse.load() > 0u);
#endif

        slc_cq_event_t evs[70]{};
        uint32_t fl = 0u;
        size_t total_ev = 0u;
        for (;;) {
            size_t n = slc_cq_drain(cq, evs + total_ev, 70u - total_ev, &fl);
            total_ev += n;
            if ((fl & SLC_CQ_FLAG_MORE) == 0u || n == 0u) {
                break;
            }
        }
        W1_CHECK(total_ev == 66u);
        for (size_t i = 0; i < 66; ++i) {
            W1_CHECK(evs[i].kind == SLC_CQ_EVENT_LANE_PERMIT);
            W1_CHECK(evs[i].op_ec == SLC_ERR_DEADLINE_EXCEEDED);
            W1_CHECK(evs[i].lease == 0u);
        }

        for (size_t i = 0; i < 65; ++i) {
            W1_CHECK(slc_group_seal(groups[i]) == SLC_OK);
            W1_CHECK(slc_group_wait_sync(groups[i], nullptr, nullptr) == SLC_OK);
            W1_CHECK(slc_group_destroy(groups[i]) == SLC_OK);
        }
        W1_CHECK(slc_cq_destroy(cq) == SLC_OK);
        W1_CHECK(slc_lane_destroy(lane) == SLC_OK);
    }

#if defined(SLUICE_ENABLE_TEST_HOOKS)
    // ACTIVE timer holding ResourceLaneCore::mu_ -> try_acquire_permit returns BUSY immediately
    {
        slc_lane_options_t opts{};
        W1_CHECK(slc_lane_options_init(&opts, sizeof(opts)) == SLC_OK);
        opts.capacity_k = 1u;
        opts.deadline_mode = SLC_DEADLINE_MODE_ACTIVE;
        opts.flags = SLC_LANE_FLAG_PERMIT_TOKEN;
        slc_lane_t lane = nullptr;
        W1_CHECK(slc_lane_create_ex(eng, &opts, &lane) == SLC_OK);

        slc_cq_t cq = nullptr;
        W1_CHECK(slc_cq_create(nullptr, &cq) == SLC_OK);

        slc_lane_permit_t hold{};
        W1_CHECK(slc_lane_try_acquire_permit(lane, nullptr, 0u, SLC_LANE_FAST, &hold) == SLC_OK);

        g_lane_timer_hook_entered.store(false, std::memory_order_relaxed);
        g_lane_timer_hook_release.store(false, std::memory_order_relaxed);
        g_lane_timer_hook_armed.store(true, std::memory_order_release);

        slc_op_attrs_t attrs{};
        W1_CHECK(slc_op_attrs_init(&attrs, sizeof(attrs)) == SLC_OK);
        attrs.cq_or_null = cq;
        attrs.queue_deadline_ms = 5u;
        slc_op_storage_t st{};
        slc_lane_permit_t pf{};
        slc_op_t op = nullptr;
        W1_CHECK(slc_lane_acquire_permit_async(lane, nullptr, 1u, SLC_LANE_FAST, &attrs, &st, nullptr, &pf, &op) == SLC_PENDING);

        while (!g_lane_timer_hook_entered.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
        slc_lane_permit_t probe{};
        W1_CHECK(slc_lane_try_acquire_permit(lane, nullptr, 2u, SLC_LANE_FAST, &probe) == SLC_ERR_BUSY);
        W1_CHECK(probe.token == 0u);

        g_lane_timer_hook_release.store(true, std::memory_order_release);
        slc_cq_event_t ev{};
        uint32_t fl = 0u;
        while (slc_cq_drain(cq, &ev, 1u, &fl) == 0u) {
            std::this_thread::yield();
        }
        W1_CHECK(ev.kind == SLC_CQ_EVENT_LANE_PERMIT && ev.op_ec == SLC_ERR_DEADLINE_EXCEEDED);
        W1_CHECK(slc_lane_release_permit(lane, hold.token) == SLC_OK);
        W1_CHECK(slc_cq_destroy(cq) == SLC_OK);
        W1_CHECK(slc_lane_destroy(lane) == SLC_OK);
    }
#endif

    // Gate #2 (5): R7-M09 Barrier-Synchronized Token Mode Chaos Stress (3 rounds)
    // Concurrently interleaves: acquire_permit_async (pending) + try_acquire_permit + release_permit +
    // stale_release + slc_op_cancel + slc_group_request_cancel + ACTIVE deadline + slc_engine_request_close.
    for (int round = 0; round < 3; ++round) {
        slc_engine_options_t ceopts{};
        W1_CHECK(slc_engine_options_init(&ceopts, sizeof(ceopts)) == SLC_OK);
        ceopts.compute_threads = 2u;
        slc_engine_t ceng = nullptr;
        W1_CHECK(slc_engine_create(&ceopts, &ceng) == SLC_OK);

        slc_lane_options_t lopts{};
        W1_CHECK(slc_lane_options_init(&lopts, sizeof(lopts)) == SLC_OK);
        lopts.capacity_k = 2u;
        lopts.fast_reserve_k = 1u;
        lopts.deadline_mode = SLC_DEADLINE_MODE_ACTIVE;
        lopts.flags = SLC_LANE_FLAG_PERMIT_TOKEN;
        slc_lane_t lane = nullptr;
        W1_CHECK(slc_lane_create_ex(ceng, &lopts, &lane) == SLC_OK);

        slc_cq_t cq = nullptr;
        W1_CHECK(slc_cq_create(nullptr, &cq) == SLC_OK);

        slc_group_t grp = nullptr;
        W1_CHECK(slc_group_create(ceng, SLC_LANE_FAST, 0u, &grp) == SLC_OK);
        slc_group_t grp_probe = nullptr;
        W1_CHECK(slc_group_create(ceng, SLC_LANE_FAST, 0u, &grp_probe) == SLC_OK);

        // Slots 0..3: pre-saturated staged probes (0=release grant, 1=op_cancel, 2=group_cancel, 3=ACTIVE deadline)
        // Slots 4..kAsyncOps-2: concurrent chaos batch
        // Slot kAsyncOps-1: pre-saturated engine_close probe
        constexpr int kStage1Probes = 4;
        constexpr int kChaosCount = 48;
        constexpr int kCloseProbeIdx = kStage1Probes + kChaosCount;
        constexpr int kTotalSlots = kCloseProbeIdx + 1;
        struct TokenSlot {
            slc_op_storage_t stor{};
            std::atomic<slc_op_t> op{nullptr};
            std::atomic<int> terminal_count{0};
            std::atomic<int> terminal_ec{0};
            std::atomic<bool> was_pending{false};
        };
        std::vector<TokenSlot> slots(kTotalSlots);

        // Phase 0: Saturate capacity_k=2 so all 4 Stage-1 probes are guaranteed SLC_PENDING
        slc_lane_permit_t hold0{}, hold1{};
        W1_CHECK(slc_lane_try_acquire_permit(lane, nullptr, 0u, SLC_LANE_FAST, &hold0) == SLC_OK);
        W1_CHECK(slc_lane_try_acquire_permit(lane, nullptr, 1u, SLC_LANE_FAST, &hold1) == SLC_OK);

        std::atomic<int> ready{0};
        std::atomic<bool> go{false};
        std::atomic<bool> chaos_go{false};
        std::atomic<bool> stop_try{false};
        std::atomic<bool> chaos_async_done{false};
        std::atomic<bool> close_probe_armed{false};
        std::atomic<bool> close_triggered{false};
        std::atomic<bool> producers_done{false};
        std::atomic<int> pending_submitted{0};
        std::atomic<int> cq_terminals{0};
        std::atomic<int> direct_grants{2};
        std::atomic<int> direct_releases{0};
        std::atomic<int> cq_grants{0};
        std::atomic<int> cq_releases{0};
        std::atomic<int> cq_cancelled{0};
        std::atomic<int> cq_expired{0};
        std::atomic<int> cq_closing{0};

        for (int p = 0; p < kStage1Probes; ++p) {
            slc_op_attrs_t attrs{};
            W1_CHECK(slc_op_attrs_init(&attrs, sizeof(attrs)) == SLC_OK);
            attrs.cq_or_null = cq;
            attrs.user_tag = static_cast<uint64_t>(p);
            if (p == 3) {
                attrs.queue_deadline_ms = 5u; // Guaranteed ACTIVE deadline probe
            }
            slc_group_t g = (p == 2) ? grp_probe : nullptr;
            slc_lane_permit_t perm{};
            slc_op_t op = nullptr;
            slc_err_t rc = slc_lane_acquire_permit_async(
                lane, g, static_cast<uint32_t>(p), SLC_LANE_FAST, &attrs, &slots[p].stor, nullptr, &perm, &op);
            W1_CHECK(rc == SLC_PENDING);
            W1_CHECK(op != nullptr);
            slots[p].op.store(op, std::memory_order_release);
            slots[p].was_pending.store(true, std::memory_order_release);
            pending_submitted.fetch_add(1, std::memory_order_release);
        }

        // Single-consumer CQ drainer
        std::thread drainer([&]() {
            ready.fetch_add(1, std::memory_order_release);
            while (!go.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            slc_cq_event_t evs[8]{};
            uint32_t fl = 0u;
            for (;;) {
                size_t n = slc_cq_drain(cq, evs, 8u, &fl);
                for (size_t i = 0u; i < n; ++i) {
                    W1_CHECK(evs[i].kind == SLC_CQ_EVENT_LANE_PERMIT);
                    const size_t idx = static_cast<size_t>(evs[i].user_tag);
                    W1_CHECK(idx < slots.size());
                    slots[idx].terminal_ec.store(static_cast<int>(evs[i].op_ec), std::memory_order_release);
                    // Every pending op MUST receive exactly 1 terminal event
                    W1_CHECK(slots[idx].terminal_count.fetch_add(1, std::memory_order_acq_rel) == 0);
                    if (evs[i].op_ec == SLC_OK) {
                        slc_lane_permit_t perm{};
                        W1_CHECK(slc_cq_event_extract_permit(&evs[i], &perm) == SLC_OK);
                        cq_grants.fetch_add(1, std::memory_order_relaxed);
                        W1_CHECK(slc_lane_release_permit(lane, perm.token) == SLC_OK);
                        cq_releases.fetch_add(1, std::memory_order_relaxed);
                        // Stale release must fail
                        W1_CHECK(slc_lane_release_permit(lane, perm.token) == SLC_ERR_INVALID_ARG);
                    } else if (evs[i].op_ec == SLC_ERR_CANCELLED) {
                        cq_cancelled.fetch_add(1, std::memory_order_relaxed);
                    } else if (evs[i].op_ec == SLC_ERR_DEADLINE_EXCEEDED) {
                        cq_expired.fetch_add(1, std::memory_order_relaxed);
                    } else if (evs[i].op_ec == SLC_ERR_ENGINE_CLOSING) {
                        cq_closing.fetch_add(1, std::memory_order_relaxed);
                    } else {
                        W1_CHECK(false);
                    }
                    cq_terminals.fetch_add(1, std::memory_order_release);
                }
                if (n == 0u && producers_done.load(std::memory_order_acquire) &&
                    cq_terminals.load(std::memory_order_acquire) == pending_submitted.load(std::memory_order_acquire)) {
                    break;
                }
                if (n == 0u) {
                    std::this_thread::yield();
                }
            }
        });

        // 2 threads: try_acquire_permit + release_permit + stale_release
        std::vector<std::thread> try_threads;
        for (int t = 0; t < 2; ++t) {
            try_threads.emplace_back([&, t]() {
                ready.fetch_add(1, std::memory_order_release);
                while (!go.load(std::memory_order_acquire)) {
                    std::this_thread::yield();
                }
                while (!chaos_go.load(std::memory_order_acquire)) {
                    std::this_thread::yield();
                }
                while (!stop_try.load(std::memory_order_acquire)) {
                    slc_lane_permit_t p{};
                    slc_lane_class_t cls = (t == 0) ? SLC_LANE_SLOW : SLC_LANE_FAST;
                    slc_err_t rc = slc_lane_try_acquire_permit(lane, nullptr, 0u, cls, &p);
                    if (rc == SLC_OK) {
                        direct_grants.fetch_add(1, std::memory_order_relaxed);
                        W1_CHECK(slc_lane_release_permit(lane, p.token) == SLC_OK);
                        direct_releases.fetch_add(1, std::memory_order_relaxed);
                        W1_CHECK(slc_lane_release_permit(lane, p.token) == SLC_ERR_INVALID_ARG);
                    } else if (rc == SLC_ERR_ENGINE_CLOSING) {
                        break;
                    }
                }
            });
        }

        // 1 thread: acquire_permit_async (mixing group-attached, ACTIVE deadlines, FAST/SLOW)
        std::thread async_prod([&]() {
            ready.fetch_add(1, std::memory_order_release);
            while (!go.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            while (!chaos_go.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            for (int k = 0; k < kChaosCount; ++k) {
                const int i = kStage1Probes + k;
                slc_op_attrs_t attrs{};
                W1_CHECK(slc_op_attrs_init(&attrs, sizeof(attrs)) == SLC_OK);
                attrs.cq_or_null = cq;
                attrs.user_tag = static_cast<uint64_t>(i);
                if ((k % 3) == 0) {
                    attrs.queue_deadline_ms = 2u; // Exercise ACTIVE deadline concurrently
                }
                slc_group_t g = ((k & 1) == 0) ? grp : nullptr;
                slc_lane_class_t cls = ((k % 4) == 0) ? SLC_LANE_SLOW : SLC_LANE_FAST;
                slc_lane_permit_t p{};
                slc_op_t op = nullptr;
                slc_err_t rc = slc_lane_acquire_permit_async(
                    lane, g, static_cast<uint32_t>(i), cls, &attrs, &slots[i].stor, nullptr, &p, &op);
                if (rc == SLC_OK) {
                    direct_grants.fetch_add(1, std::memory_order_relaxed);
                    W1_CHECK(slc_lane_release_permit(lane, p.token) == SLC_OK);
                    direct_releases.fetch_add(1, std::memory_order_relaxed);
                } else if (rc == SLC_PENDING) {
                    slots[i].was_pending.store(true, std::memory_order_release);
                    slots[i].op.store(op, std::memory_order_release);
                    pending_submitted.fetch_add(1, std::memory_order_release);
                } else {
                    W1_CHECK(rc == SLC_ERR_ENGINE_CLOSING || rc == SLC_ERR_CANCELLED || rc == SLC_ERR_BUSY);
                }
                if ((k % 8) == 7) {
                    std::this_thread::sleep_for(std::chrono::milliseconds(1));
                }
            }
            chaos_async_done.store(true, std::memory_order_release);
        });

        // 1 thread: staged probe triggers (op_cancel, group_cancel, release) -> chaos cancel -> staged close
        std::thread disruptor([&]() {
            ready.fetch_add(1, std::memory_order_release);
            while (!go.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            // Stage 1: while hold0/hold1 saturate the lane, trigger op_cancel (slot 1) & group_cancel (slot 2)
            // and let slot 3 expire via ACTIVE deadline
            W1_CHECK(slc_op_cancel(slots[1].op.load(std::memory_order_acquire)) != 0);
            W1_CHECK(slc_group_request_cancel(grp_probe, 0u, SLC_ERR_CANCELLED) == SLC_OK);
            while (slots[1].terminal_count.load(std::memory_order_acquire) == 0 ||
                   slots[2].terminal_count.load(std::memory_order_acquire) == 0 ||
                   slots[3].terminal_count.load(std::memory_order_acquire) == 0) {
                std::this_thread::yield();
            }
            // Release hold0 & hold1 so slot 0 is granted via release
            W1_CHECK(slc_lane_release_permit(lane, hold0.token) == SLC_OK);
            direct_releases.fetch_add(1, std::memory_order_relaxed);
            W1_CHECK(slc_lane_release_permit(lane, hold1.token) == SLC_OK);
            direct_releases.fetch_add(1, std::memory_order_relaxed);
            while (slots[0].terminal_count.load(std::memory_order_acquire) == 0) {
                std::this_thread::yield();
            }

            // Stage 2: release full concurrent chaos
            chaos_go.store(true, std::memory_order_release);
            for (int pass = 0; pass < 3; ++pass) {
                for (int k = 0; k < kChaosCount; ++k) {
                    const int i = kStage1Probes + k;
                    if ((k % 4) == 1) {
                        slc_op_t op = slots[i].op.load(std::memory_order_acquire);
                        if (op != nullptr) {
                            (void)slc_op_cancel(op);
                        }
                    }
                }
                if (pass == 1) {
                    (void)slc_group_request_cancel(grp, 0u, SLC_ERR_CANCELLED);
                }
                std::this_thread::sleep_for(std::chrono::milliseconds(2));
            }
            // Stage 3: wait until main thread arms the saturated close probe, then trigger engine_close
            while (!close_probe_armed.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            W1_CHECK(slc_engine_request_close(ceng) == SLC_OK);
            close_triggered.store(true, std::memory_order_release);
        });

        while (ready.load(std::memory_order_acquire) < 5) {
            std::this_thread::yield();
        }
        go.store(true, std::memory_order_release);

        async_prod.join();
        stop_try.store(true, std::memory_order_release);
        for (auto& th : try_threads) {
            th.join();
        }
        // Wait for any in-flight Stage-2 pending ops to drain so we can cleanly saturate capacity_k=2
        while (cq_terminals.load(std::memory_order_acquire) < pending_submitted.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
        // Stage 3: Saturate lane with 2 permits, confirm close-probe returns SLC_PENDING, then let disruptor close
        slc_lane_permit_t close_h0{}, close_h1{};
        W1_CHECK(slc_lane_try_acquire_permit(lane, nullptr, 100u, SLC_LANE_FAST, &close_h0) == SLC_OK);
        W1_CHECK(slc_lane_try_acquire_permit(lane, nullptr, 101u, SLC_LANE_FAST, &close_h1) == SLC_OK);
        direct_grants.fetch_add(2, std::memory_order_relaxed);
        {
            slc_op_attrs_t attrs{};
            W1_CHECK(slc_op_attrs_init(&attrs, sizeof(attrs)) == SLC_OK);
            attrs.cq_or_null = cq;
            attrs.user_tag = static_cast<uint64_t>(kCloseProbeIdx);
            slc_lane_permit_t perm{};
            slc_op_t op = nullptr;
            slc_err_t rc = slc_lane_acquire_permit_async(
                lane, nullptr, static_cast<uint32_t>(kCloseProbeIdx), SLC_LANE_FAST,
                &attrs, &slots[kCloseProbeIdx].stor, nullptr, &perm, &op);
            W1_CHECK(rc == SLC_PENDING);
            W1_CHECK(op != nullptr);
            slots[kCloseProbeIdx].op.store(op, std::memory_order_release);
            slots[kCloseProbeIdx].was_pending.store(true, std::memory_order_release);
            pending_submitted.fetch_add(1, std::memory_order_release);
        }
        close_probe_armed.store(true, std::memory_order_release);
        disruptor.join();
        W1_CHECK(close_triggered.load(std::memory_order_acquire));
        // Release close-held permits during closing (must succeed and keep active permits intact until released)
        W1_CHECK(slc_lane_release_permit(lane, close_h0.token) == SLC_OK);
        W1_CHECK(slc_lane_release_permit(lane, close_h1.token) == SLC_OK);
        direct_releases.fetch_add(2, std::memory_order_relaxed);

        producers_done.store(true, std::memory_order_release);
        drainer.join();

        // All bare-handle callers have exited; verify exact accounting & mandatory per-outcome hits
        W1_CHECK(pending_submitted.load() >= kStage1Probes + 1);
        W1_CHECK(cq_terminals.load() == pending_submitted.load());
        W1_CHECK(direct_grants.load() == direct_releases.load());
        W1_CHECK(cq_grants.load() == cq_releases.load());
        // M09: Every predetermined outcome hit >= 1 with distinct tags (zero vacuous 0==0 passes)
        W1_CHECK(slots[0].terminal_count.load() == 1 && slots[0].terminal_ec.load() == SLC_OK);
        W1_CHECK(slots[1].terminal_count.load() == 1 && slots[1].terminal_ec.load() == SLC_ERR_CANCELLED);
        W1_CHECK(slots[2].terminal_count.load() == 1 && slots[2].terminal_ec.load() == SLC_ERR_CANCELLED);
        W1_CHECK(slots[3].terminal_count.load() == 1 && slots[3].terminal_ec.load() == SLC_ERR_DEADLINE_EXCEEDED);
        W1_CHECK(slots[kCloseProbeIdx].terminal_count.load() == 1 &&
                 slots[kCloseProbeIdx].terminal_ec.load() == SLC_ERR_ENGINE_CLOSING);
        W1_CHECK(cq_grants.load() >= 1);
        W1_CHECK(cq_cancelled.load() >= 2);
        W1_CHECK(cq_expired.load() >= 1);
        W1_CHECK(cq_closing.load() >= 1);
        for (int i = 0; i < kTotalSlots; ++i) {
            if (slots[i].was_pending.load()) {
                W1_CHECK(slots[i].terminal_count.load() == 1);
            } else {
                W1_CHECK(slots[i].terminal_count.load() == 0);
            }
        }
        const slc_lane_stats_t lst = read_lane_stats(lane);
        W1_CHECK(lst.active_permits == 0u && lst.queued_fast == 0u && lst.queued_slow == 0u);

        W1_CHECK(slc_group_seal(grp_probe) == SLC_OK);
        W1_CHECK(slc_group_wait_sync(grp_probe, nullptr, nullptr) == SLC_OK);
        W1_CHECK(slc_group_destroy(grp_probe) == SLC_OK);
        W1_CHECK(slc_group_seal(grp) == SLC_OK);
        W1_CHECK(slc_group_wait_sync(grp, nullptr, nullptr) == SLC_OK);
        W1_CHECK(slc_group_destroy(grp) == SLC_OK);
        W1_CHECK(slc_lane_destroy(lane) == SLC_OK);
        W1_CHECK(slc_cq_destroy(cq) == SLC_OK);
        W1_CHECK(slc_engine_destroy(ceng, 5000u) == SLC_OK);
    }

    // M09: True concurrent cross-close race (unjoined release_permit / acquire_permit_async /
    // try_acquire_permit / op_cancel threads racing across a start barrier against slc_engine_request_close)
    for (int round = 0; round < 8; ++round) {
        slc_engine_options_t ceopts{};
        W1_CHECK(slc_engine_options_init(&ceopts, sizeof(ceopts)) == SLC_OK);
        ceopts.compute_threads = 2u;
        slc_engine_t ceng = nullptr;
        W1_CHECK(slc_engine_create(&ceopts, &ceng) == SLC_OK);

        slc_lane_options_t lopts{};
        W1_CHECK(slc_lane_options_init(&lopts, sizeof(lopts)) == SLC_OK);
        lopts.capacity_k = 2u;
        lopts.fast_reserve_k = 1u;
        lopts.deadline_mode = SLC_DEADLINE_MODE_ACTIVE;
        lopts.flags = SLC_LANE_FLAG_PERMIT_TOKEN;
        slc_lane_t lane = nullptr;
        W1_CHECK(slc_lane_create_ex(ceng, &lopts, &lane) == SLC_OK);

        slc_cq_options_t cqopts{};
        W1_CHECK(slc_cq_options_init(&cqopts, sizeof(cqopts)) == SLC_OK);
        slc_cq_t cq = nullptr;
        W1_CHECK(slc_cq_create(&cqopts, &cq) == SLC_OK);

        constexpr int kPrePending = 8;
        constexpr int kExtraAsync = 16;
        constexpr int kRaceSlots = kPrePending + kExtraAsync;
        struct RaceSlot {
            slc_op_storage_t stor{};
            std::atomic<slc_op_t> op{nullptr};
            std::atomic<int> terminal_count{0};
            std::atomic<int> terminal_ec{0};
            std::atomic<bool> was_pending{false};
            bool has_deadline{false};
            bool is_cancel_target{false};
        };
        std::vector<RaceSlot> rslots(kRaceSlots);
        auto is_allowed_terminal_ec = [](const RaceSlot& s, int ec) -> bool {
            if (ec == SLC_OK || ec == SLC_ERR_ENGINE_CLOSING) {
                return true;
            }
            if (ec == SLC_ERR_DEADLINE_EXCEEDED) {
                return s.has_deadline;
            }
            if (ec == SLC_ERR_CANCELLED) {
                return s.is_cancel_target;
            }
            return false;
        };

        // Pre-saturate capacity_k=2 and confirm kPrePending ops are SLC_PENDING
        slc_lane_permit_t hold0{}, hold1{};
        W1_CHECK(slc_lane_try_acquire_permit(lane, nullptr, 0u, SLC_LANE_FAST, &hold0) == SLC_OK);
        W1_CHECK(slc_lane_try_acquire_permit(lane, nullptr, 1u, SLC_LANE_FAST, &hold1) == SLC_OK);

        std::atomic<int> direct_grants{2};
        std::atomic<int> direct_releases{0};
        std::atomic<int> cq_grants{0};
        std::atomic<int> cq_releases{0};
        std::atomic<int> pending_submitted{0};
        std::atomic<int> cq_terminals{0};
        std::atomic<bool> producers_done{false};

        for (int i = 0; i < kPrePending; ++i) {
            rslots[i].has_deadline = ((i % 4) == 3);
            rslots[i].is_cancel_target = ((i % 2) == 0);
            slc_op_attrs_t attrs{};
            W1_CHECK(slc_op_attrs_init(&attrs, sizeof(attrs)) == SLC_OK);
            attrs.cq_or_null = cq;
            attrs.user_tag = static_cast<uint64_t>(i);
            if (rslots[i].has_deadline) {
                attrs.queue_deadline_ms = 2u;
            }
            slc_lane_permit_t perm{};
            slc_op_t op = nullptr;
            slc_err_t rc = slc_lane_acquire_permit_async(
                lane, nullptr, static_cast<uint32_t>(i),
                ((i & 1) == 0) ? SLC_LANE_FAST : SLC_LANE_SLOW,
                &attrs, &rslots[i].stor, nullptr, &perm, &op);
            W1_CHECK(rc == SLC_PENDING);
            W1_CHECK(op != nullptr);
            rslots[i].op.store(op, std::memory_order_release);
            rslots[i].was_pending.store(true, std::memory_order_release);
            pending_submitted.fetch_add(1, std::memory_order_release);
        }

        std::atomic<int> race_ready{0};
        std::atomic<bool> race_go{false};

        // Single-consumer CQ drainer active throughout the cross-close race
        std::thread drainer([&]() {
            slc_cq_event_t evs[8]{};
            uint32_t fl = 0u;
            for (;;) {
                size_t n = slc_cq_drain(cq, evs, 8u, &fl);
                for (size_t i = 0u; i < n; ++i) {
                    W1_CHECK(evs[i].kind == SLC_CQ_EVENT_LANE_PERMIT);
                    const size_t idx = static_cast<size_t>(evs[i].user_tag);
                    W1_CHECK(idx < rslots.size());
                    rslots[idx].terminal_ec.store(static_cast<int>(evs[i].op_ec), std::memory_order_release);
                    W1_CHECK(rslots[idx].terminal_count.fetch_add(1, std::memory_order_acq_rel) == 0);
                    if (evs[i].op_ec == SLC_OK) {
                        slc_lane_permit_t perm{};
                        W1_CHECK(slc_cq_event_extract_permit(&evs[i], &perm) == SLC_OK);
                        cq_grants.fetch_add(1, std::memory_order_relaxed);
                        W1_CHECK(slc_lane_release_permit(lane, perm.token) == SLC_OK);
                        cq_releases.fetch_add(1, std::memory_order_relaxed);
                    } else {
                        W1_CHECK(is_allowed_terminal_ec(rslots[idx], static_cast<int>(evs[i].op_ec)));
                    }
                    cq_terminals.fetch_add(1, std::memory_order_release);
                }
                if (n == 0u && producers_done.load(std::memory_order_acquire) &&
                    cq_terminals.load(std::memory_order_acquire) == pending_submitted.load(std::memory_order_acquire)) {
                    break;
                }
                if (n == 0u) {
                    std::this_thread::yield();
                }
            }
        });

        // 5 racing threads cross race_go simultaneously without prior join:
        // closer vs releaser vs canceller vs acquirer_async vs acquirer_try
        std::thread closer([&]() {
            race_ready.fetch_add(1, std::memory_order_release);
            while (!race_go.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            W1_CHECK(slc_engine_request_close(ceng) == SLC_OK);
        });

        std::thread releaser([&]() {
            race_ready.fetch_add(1, std::memory_order_release);
            while (!race_go.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            W1_CHECK(slc_lane_release_permit(lane, hold0.token) == SLC_OK);
            direct_releases.fetch_add(1, std::memory_order_relaxed);
            W1_CHECK(slc_lane_release_permit(lane, hold1.token) == SLC_OK);
            direct_releases.fetch_add(1, std::memory_order_relaxed);
        });

        std::thread canceller([&]() {
            race_ready.fetch_add(1, std::memory_order_release);
            while (!race_go.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            for (int i = 0; i < kPrePending; ++i) {
                if (!rslots[i].is_cancel_target) {
                    continue;
                }
                slc_op_t op = rslots[i].op.load(std::memory_order_acquire);
                if (op != nullptr) {
                    (void)slc_op_cancel(op);
                }
            }
        });

        std::thread acquirer_async([&]() {
            race_ready.fetch_add(1, std::memory_order_release);
            while (!race_go.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            for (int k = 0; k < kExtraAsync; ++k) {
                const int idx = kPrePending + k;
                slc_op_attrs_t attrs{};
                W1_CHECK(slc_op_attrs_init(&attrs, sizeof(attrs)) == SLC_OK);
                attrs.cq_or_null = cq;
                attrs.user_tag = static_cast<uint64_t>(idx);
                slc_lane_permit_t perm{};
                slc_op_t op = nullptr;
                slc_err_t rc = slc_lane_acquire_permit_async(
                    lane, nullptr, static_cast<uint32_t>(idx),
                    ((k & 1) == 0) ? SLC_LANE_FAST : SLC_LANE_SLOW,
                    &attrs, &rslots[idx].stor, nullptr, &perm, &op);
                if (rc == SLC_OK) {
                    direct_grants.fetch_add(1, std::memory_order_relaxed);
                    W1_CHECK(slc_lane_release_permit(lane, perm.token) == SLC_OK);
                    direct_releases.fetch_add(1, std::memory_order_relaxed);
                } else if (rc == SLC_PENDING) {
                    rslots[idx].was_pending.store(true, std::memory_order_release);
                    rslots[idx].op.store(op, std::memory_order_release);
                    pending_submitted.fetch_add(1, std::memory_order_release);
                } else {
                    W1_CHECK(rc == SLC_ERR_ENGINE_CLOSING || rc == SLC_ERR_CANCELLED || rc == SLC_ERR_BUSY);
                }
            }
        });

        std::thread acquirer_try([&]() {
            race_ready.fetch_add(1, std::memory_order_release);
            while (!race_go.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            for (int iter = 0; iter < 64; ++iter) {
                slc_lane_permit_t perm{};
                slc_err_t rc = slc_lane_try_acquire_permit(
                    lane, nullptr, static_cast<uint32_t>(iter),
                    ((iter & 1) == 0) ? SLC_LANE_FAST : SLC_LANE_SLOW, &perm);
                if (rc == SLC_OK) {
                    direct_grants.fetch_add(1, std::memory_order_relaxed);
                    W1_CHECK(slc_lane_release_permit(lane, perm.token) == SLC_OK);
                    direct_releases.fetch_add(1, std::memory_order_relaxed);
                } else if (rc == SLC_ERR_ENGINE_CLOSING) {
                    break;
                } else {
                    W1_CHECK(rc == SLC_ERR_BUSY);
                }
            }
        });

        while (race_ready.load(std::memory_order_acquire) < 5) {
            std::this_thread::yield();
        }
        race_go.store(true, std::memory_order_release);

        closer.join();
        releaser.join();
        canceller.join();
        acquirer_async.join();
        acquirer_try.join();
        producers_done.store(true, std::memory_order_release);
        drainer.join();

        // All concurrent callers have exited; verify exact once-only terminal accounting and permit conservation
        W1_CHECK(cq_terminals.load() == pending_submitted.load());
        W1_CHECK(direct_grants.load() == direct_releases.load());
        W1_CHECK(cq_grants.load() == cq_releases.load());
        for (int i = 0; i < kRaceSlots; ++i) {
            if (rslots[i].was_pending.load()) {
                W1_CHECK(rslots[i].terminal_count.load() == 1);
                const int ec = rslots[i].terminal_ec.load();
                W1_CHECK(is_allowed_terminal_ec(rslots[i], ec));
            } else {
                W1_CHECK(rslots[i].terminal_count.load() == 0);
            }
        }
        const slc_lane_stats_t rlst = read_lane_stats(lane);
        W1_CHECK(rlst.active_permits == 0u && rlst.queued_fast == 0u && rlst.queued_slow == 0u);

        W1_CHECK(slc_lane_destroy(lane) == SLC_OK);
        W1_CHECK(slc_cq_destroy(cq) == SLC_OK);
        W1_CHECK(slc_engine_destroy(ceng, 5000u) == SLC_OK);
    }

    // Deterministic post-close undrained-OK & active-permit destroy == BUSY preservation check
    {
        slc_engine_options_t ceopts{};
        W1_CHECK(slc_engine_options_init(&ceopts, sizeof(ceopts)) == SLC_OK);
        ceopts.compute_threads = 2u;
        slc_engine_t ceng = nullptr;
        W1_CHECK(slc_engine_create(&ceopts, &ceng) == SLC_OK);

        slc_lane_options_t lopts{};
        W1_CHECK(slc_lane_options_init(&lopts, sizeof(lopts)) == SLC_OK);
        lopts.capacity_k = 2u;
        lopts.fast_reserve_k = 1u;
        lopts.deadline_mode = SLC_DEADLINE_MODE_ACTIVE;
        lopts.flags = SLC_LANE_FLAG_PERMIT_TOKEN;
        slc_lane_t lane = nullptr;
        W1_CHECK(slc_lane_create_ex(ceng, &lopts, &lane) == SLC_OK);

        slc_cq_t cq = nullptr;
        W1_CHECK(slc_cq_create(nullptr, &cq) == SLC_OK);

        slc_lane_permit_t h0{}, h1{};
        W1_CHECK(slc_lane_try_acquire_permit(lane, nullptr, 0u, SLC_LANE_FAST, &h0) == SLC_OK);
        W1_CHECK(slc_lane_try_acquire_permit(lane, nullptr, 1u, SLC_LANE_FAST, &h1) == SLC_OK);
        slc_op_attrs_t attrs{};
        W1_CHECK(slc_op_attrs_init(&attrs, sizeof(attrs)) == SLC_OK);
        attrs.cq_or_null = cq;
        slc_op_storage_t qst{};
        slc_lane_permit_t pf{};
        slc_op_t qop = nullptr;
        W1_CHECK(slc_lane_acquire_permit_async(lane, nullptr, 2u, SLC_LANE_FAST, &attrs, &qst, nullptr, &pf, &qop) == SLC_PENDING);
        W1_CHECK(read_lane_stats(lane).queued_fast == 1u);
        W1_CHECK(slc_lane_destroy(lane) == SLC_ERR_BUSY);

        // Release h0 -> grants qop into CQ (undrained SLC_OK); keep h1 active
        W1_CHECK(slc_lane_release_permit(lane, h0.token) == SLC_OK);
        W1_CHECK(slc_engine_request_close(ceng) == SLC_OK);
        W1_CHECK(slc_lane_destroy(lane) == SLC_ERR_BUSY);
        W1_CHECK(slc_lane_release_permit(lane, h1.token) == SLC_OK);
        W1_CHECK(slc_lane_destroy(lane) == SLC_ERR_BUSY);

        slc_cq_event_t ev{};
        uint32_t fl = 0u;
        W1_CHECK(slc_cq_drain(cq, &ev, 1u, &fl) == 1u);
        slc_lane_permit_t qperm{};
        W1_CHECK(slc_cq_event_extract_permit(&ev, &qperm) == SLC_OK);
        W1_CHECK(slc_lane_release_permit(lane, qperm.token) == SLC_OK);
        W1_CHECK(slc_lane_destroy(lane) == SLC_OK);
        W1_CHECK(slc_cq_destroy(cq) == SLC_OK);
        W1_CHECK(slc_engine_destroy(ceng, 5000u) == SLC_OK);
    }

    W1_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
    std::printf("  [PASS] Gate #2 & #3: Token Mode, overflow chain, chaos & isolation\n");
}

// ============================================================================
// Gate #5(2)(3) & Gate #6(3): Intrusive TaskNode, Single-Worker Regression & Zero-Alloc Burst
// ============================================================================
struct BarrierCtx {
    std::mutex mu;
    std::condition_variable cv;
    int entered = 0;
    bool go = false;
    int expected = 1;
};

static void barrier_work(uint32_t, void*, void* raw) {
    auto* b = static_cast<BarrierCtx*>(raw);
    std::unique_lock<std::mutex> lk(b->mu);
    b->entered += 1;
    b->cv.notify_all();
    b->cv.wait(lk, [b]() { return b->go; });
}

struct CountCtx {
    std::atomic<int> runs{0};
    std::atomic<int> destroys{0};
};

static void count_work(uint32_t, void*, void* raw) {
    static_cast<CountCtx*>(raw)->runs.fetch_add(1, std::memory_order_relaxed);
}

static void count_destroy(void* raw) {
    static_cast<CountCtx*>(raw)->destroys.fetch_add(1, std::memory_order_relaxed);
}

void test_gate5_and_gate6_task_nodes() {
    // 1. Single-worker engine: {0} reject, duplicate BUSY, P0 intrusive -> pooled -> group-cancelled -> reused
    {
        slc_engine_options_t eopts{};
        W1_CHECK(slc_engine_options_init(&eopts, sizeof(eopts)) == SLC_OK);
        eopts.compute_threads = 1u;
        slc_engine_t eng = nullptr;
        W1_CHECK(slc_engine_create(&eopts, &eng) == SLC_OK);

        // Zero-initialized {0} node safely rejected
        slc_task_node_t zero_node{};
        CountCtx zero_ctx{};
        W1_CHECK(slc_engine_post_node(eng, &zero_node, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST, count_work, &zero_ctx, count_destroy) == SLC_ERR_INVALID_ARG);
        W1_CHECK(zero_ctx.runs.load() == 0 && zero_ctx.destroys.load() == 0);

        // Lock single worker with barrier task, then post node #1 + duplicate #2 -> BUSY
        BarrierCtx bctx{};
        bctx.expected = 1;
        W1_CHECK(slc_engine_post(eng, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST, barrier_work, &bctx, nullptr) == SLC_OK);
        {
            std::unique_lock<std::mutex> lk(bctx.mu);
            bctx.cv.wait(lk, [&bctx]() { return bctx.entered == 1; });
        }

        slc_task_node_t node{};
        W1_CHECK(slc_task_node_init(&node, sizeof(node)) == SLC_OK);
        CountCtx c1{}, c2{};
        W1_CHECK(slc_engine_post_node(eng, &node, SLC_PRIO_P0_EGRESS, SLC_LANE_FAST, count_work, &c1, count_destroy) == SLC_OK);
        W1_CHECK(slc_engine_post_node(eng, &node, SLC_PRIO_P0_EGRESS, SLC_LANE_FAST, count_work, &c2, count_destroy) == SLC_ERR_BUSY);
        W1_CHECK(c2.runs.load() == 0 && c2.destroys.load() == 0);

        // Release barrier -> #1 runs and retires node; single worker MUST stay alive!
        {
            std::lock_guard<std::mutex> lk(bctx.mu);
            bctx.go = true;
            bctx.cv.notify_all();
        }
        while (c1.destroys.load(std::memory_order_acquire) == 0) {
            std::this_thread::yield();
        }
        W1_CHECK(c1.runs.load() == 1 && c1.destroys.load() == 1);

        // Pooled task runs on same single worker (proves worker did NOT exit on intrusive task!)
        CountCtx pooled_ctx{};
        W1_CHECK(slc_engine_post(eng, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST, count_work, &pooled_ctx, count_destroy) == SLC_OK);
        while (pooled_ctx.destroys.load(std::memory_order_acquire) == 0) {
            std::this_thread::yield();
        }
        W1_CHECK(pooled_ctx.runs.load() == 1);

        // Group-cancelled intrusive task with release_lease + destroy_ctx
        slc_gate_t gate = nullptr;
        W1_CHECK(slc_gate_create(eng, 1024, 256, true, &gate) == SLC_OK);
        slc_lease_token_t lease = 0u;
        W1_CHECK(slc_gate_try_acquire(gate, nullptr, 0u, SLC_LANE_FAST, 512, &lease) == SLC_OK);

        slc_group_t grp = nullptr;
        W1_CHECK(slc_group_create(eng, SLC_LANE_FAST, 0u, &grp) == SLC_OK);

        BarrierCtx bctx2{};
        bctx2.expected = 1;
        W1_CHECK(slc_engine_post(eng, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST, barrier_work, &bctx2, nullptr) == SLC_OK);
        {
            std::unique_lock<std::mutex> lk(bctx2.mu);
            bctx2.cv.wait(lk, [&bctx2]() { return bctx2.entered == 1; });
        }

        CountCtx gctx{}, gdup{};
        W1_CHECK(slc_group_submit_node(grp, &node, 0u, SLC_PRIO_P1_COMPUTE, gate, lease, count_work, &gctx, count_destroy) == SLC_OK);
        W1_CHECK(slc_group_submit_node(grp, &node, 1u, SLC_PRIO_P1_COMPUTE, nullptr, 0u, count_work, &gdup, count_destroy) == SLC_ERR_BUSY);
        W1_CHECK(slc_group_request_cancel(grp, 0u, SLC_ERR_CANCELLED) == SLC_OK);
        W1_CHECK(slc_group_seal(grp) == SLC_OK);
        {
            std::lock_guard<std::mutex> lk(bctx2.mu);
            bctx2.go = true;
            bctx2.cv.notify_all();
        }
        W1_CHECK(slc_group_wait_sync(grp, nullptr, nullptr) == SLC_OK);
        W1_CHECK(gctx.runs.load() == 0 && gctx.destroys.load() == 1);
        W1_CHECK(gdup.runs.load() == 0 && gdup.destroys.load() == 0);
        W1_CHECK(read_gate_stats(gate).active_leases == 0u);

        // Reuse retired intrusive node one more time
        CountCtx c3{};
        W1_CHECK(slc_engine_post_node(eng, &node, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST, count_work, &c3, count_destroy) == SLC_OK);
        while (c3.destroys.load(std::memory_order_acquire) == 0) {
            std::this_thread::yield();
        }
        W1_CHECK(c3.runs.load() == 1);

        W1_CHECK(slc_group_destroy(grp) == SLC_OK);
        W1_CHECK(slc_gate_destroy(gate) == SLC_OK);
        W1_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
    }

    // 2. Gate #6(3): 4-worker barrier burst B=2048 zero-alloc post_node vs positive-alloc post negative control
    {
        slc_engine_options_t eopts{};
        W1_CHECK(slc_engine_options_init(&eopts, sizeof(eopts)) == SLC_OK);
        eopts.compute_threads = 4u;
        slc_engine_t eng = nullptr;
        W1_CHECK(slc_engine_create(&eopts, &eng) == SLC_OK);

        constexpr size_t kBurst = 2048u;
        std::vector<slc_task_node_t> nodes(kBurst);
        for (size_t i = 0; i < kBurst; ++i) {
            W1_CHECK(slc_task_node_init(&nodes[i], sizeof(nodes[i])) == SLC_OK);
        }

        BarrierCtx bctx{};
        bctx.expected = 4;
        slc_task_node_t bnodes[4];
        for (int i = 0; i < 4; ++i) {
            W1_CHECK(slc_task_node_init(&bnodes[i], sizeof(bnodes[i])) == SLC_OK);
            W1_CHECK(slc_engine_post_node(eng, &bnodes[i], SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST, barrier_work, &bctx, nullptr) == SLC_OK);
        }
        {
            std::unique_lock<std::mutex> lk(bctx.mu);
            bctx.cv.wait(lk, [&bctx]() { return bctx.entered == 4; });
        }

        CountCtx burst_ctx{};
        const int interpose = sluice_test_alloc_interpose_active();
        const uint64_t m0 = sluice_test_malloc_calls();
        const uint64_t f0 = sluice_test_free_calls();
        for (size_t i = 0; i < kBurst; ++i) {
            W1_CHECK(slc_engine_post_node(eng, &nodes[i], SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST, count_work, &burst_ctx, nullptr) == SLC_OK);
        }
        const uint64_t m1 = sluice_test_malloc_calls();
        const uint64_t f1 = sluice_test_free_calls();
        if (interpose) {
            W1_CHECK(m1 == m0 && f1 == f0);
        }

        {
            std::lock_guard<std::mutex> lk(bctx.mu);
            bctx.go = true;
            bctx.cv.notify_all();
        }
        while (burst_ctx.runs.load(std::memory_order_acquire) < static_cast<int>(kBurst)) {
            std::this_thread::yield();
        }

        // Negative control: 2048 burst with legacy slc_engine_post MUST allocate
        BarrierCtx bctx2{};
        bctx2.expected = 4;
        for (int i = 0; i < 4; ++i) {
            W1_CHECK(slc_engine_post_node(eng, &bnodes[i], SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST, barrier_work, &bctx2, nullptr) == SLC_OK);
        }
        {
            std::unique_lock<std::mutex> lk(bctx2.mu);
            bctx2.cv.wait(lk, [&bctx2]() { return bctx2.entered == 4; });
        }
        CountCtx neg_ctx{};
        const uint64_t nm0 = sluice_test_malloc_calls();
        for (size_t i = 0; i < kBurst; ++i) {
            W1_CHECK(slc_engine_post(eng, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST, count_work, &neg_ctx, nullptr) == SLC_OK);
        }
        const uint64_t nm1 = sluice_test_malloc_calls();
        if (interpose) {
            W1_CHECK(nm1 > nm0);
        }
        {
            std::lock_guard<std::mutex> lk(bctx2.mu);
            bctx2.go = true;
            bctx2.cv.notify_all();
        }
        while (neg_ctx.runs.load(std::memory_order_acquire) < static_cast<int>(kBurst)) {
            std::this_thread::yield();
        }

        W1_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
    }

    std::printf("  [PASS] Gate #5 & #6: TaskNode retirement, single-worker & zero-alloc burst\n");
}

} // namespace

int main() {
    test_gate1_try_acquire_and_prealloc();
    test_gate2_and_gate3_token_mode();
    test_gate5_and_gate6_task_nodes();
    std::printf("test_v04_wave1_core passed (interpose=%d)\n",
                sluice_test_alloc_interpose_active());
    return 0;
}
