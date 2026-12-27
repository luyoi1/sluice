/*
 * v1.7.0 W1-CORE-TIMER (C6-Core) regression & stress tests for 0-ABI
 * TimerHeap / timer_op_mu_ lock optimizations:
 *   1. 10K concurrent short-timeout slc_timer_arm_op across 4 deadline patterns
 *      (ascending, descending, equal-deadline tie, pseudo-random)
 *   2. High-concurrency cancel of both min (shifted & equal-deadline tie & last-disarm)
 *      and non-min timer ops with exact single-completion verification
 *   3. Unconditional re-arm in EngineCore::on_timer_op_deadline() under concurrent
 *      non-min arm and cancel races
 *   4. Multi-threaded TimerHeap::cancel() & cancel_target_sync() colliding with
 *      firing_id_ / firing_target_ (validating cancel_waiters_ 0-hang & 0-lost-wake)
 *      plus zero-waiter fast-path firing
 */

#include <sluice/sluice_c.h>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <thread>
#include <vector>

#define T170_CHECK(cond)                                                          \
    do {                                                                          \
        if (!(cond)) {                                                            \
            std::fprintf(stderr, "test_v170_timer_heap_opt FAILED %s:%d: %s\n",   \
                         __FILE__, __LINE__, #cond);                              \
            std::abort();                                                         \
        }                                                                         \
    } while (0)

namespace {

slc_engine_t create_test_engine(uint32_t threads = 2u) {
    slc_engine_options_t opts{};
    T170_CHECK(slc_engine_options_init(&opts, sizeof(opts)) == SLC_OK);
    opts.compute_threads = threads;
    slc_engine_t eng = nullptr;
    T170_CHECK(slc_engine_create(&opts, &eng) == SLC_OK);
    return eng;
}

void wait_until_u32(const std::atomic<uint32_t>& counter, uint32_t expected, int timeout_ms = 10000) {
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
    while (counter.load(std::memory_order_acquire) < expected) {
        if (std::chrono::steady_clock::now() >= deadline) {
            std::fprintf(stderr, "wait_until_u32 timed out (got=%u expected=%u)\n",
                         counter.load(std::memory_order_relaxed), expected);
            std::abort();
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
}

uint64_t xorshift64(uint64_t& state) noexcept {
    uint64_t x = state;
    x ^= x << 13u;
    x ^= x >> 7u;
    x ^= x << 17u;
    state = x;
    return x;
}

struct OpSlot {
    slc_op_storage_t storage{};
    slc_op_t op = nullptr;
    std::atomic<uint32_t> completions{0u};
    std::atomic<int32_t> last_ec{-1};
    std::atomic<uint32_t>* global_done = nullptr;
    std::atomic<uint32_t>* global_ok = nullptr;
    std::atomic<uint32_t>* global_cancelled = nullptr;
};

void timer_op_cb(void* ctx, slc_err_t ec, uint64_t /*tag*/) {
    auto* slot = static_cast<OpSlot*>(ctx);
    const uint32_t prev = slot->completions.fetch_add(1u, std::memory_order_acq_rel);
    T170_CHECK(prev == 0u);
    slot->last_ec.store(static_cast<int32_t>(ec), std::memory_order_release);
    if (ec == SLC_OK && slot->global_ok != nullptr) {
        slot->global_ok->fetch_add(1u, std::memory_order_relaxed);
    } else if (ec == SLC_ERR_CANCELLED && slot->global_cancelled != nullptr) {
        slot->global_cancelled->fetch_add(1u, std::memory_order_relaxed);
    }
    if (slot->global_done != nullptr) {
        slot->global_done->fetch_add(1u, std::memory_order_release);
    }
}

enum class DeadlinePattern : uint8_t {
    Ascending = 0,
    Descending = 1,
    Equal = 2,
    Random = 3,
};

void run_10k_pattern(slc_engine_t eng, DeadlinePattern pattern) {
    static constexpr uint32_t kThreads = 4u;
    static constexpr uint32_t kOpsPerThread = 2500u;
    static constexpr uint32_t kTotalOps = kThreads * kOpsPerThread;

    auto slots = std::make_unique<OpSlot[]>(kTotalOps);
    std::atomic<uint32_t> done_count{0u};
    std::atomic<uint32_t> ok_count{0u};
    std::atomic<uint32_t> cancel_count{0u};

    for (uint32_t i = 0u; i < kTotalOps; ++i) {
        slots[i].global_done = &done_count;
        slots[i].global_ok = &ok_count;
        slots[i].global_cancelled = &cancel_count;
    }

    const uint64_t base_ns = slc_monotonic_now_ns();
    static constexpr uint64_t kMsNs = UINT64_C(1000000);
    std::atomic<uint32_t> start_gate{0u};
    std::vector<std::thread> workers;
    workers.reserve(kThreads);

    for (uint32_t t = 0u; t < kThreads; ++t) {
        workers.emplace_back([eng, pattern, base_ns, t, &slots, &start_gate]() {
            uint64_t rng = UINT64_C(0x9E3779B97F4A7C15) ^ (static_cast<uint64_t>(t + 1u) * 0x10001u);
            while (start_gate.load(std::memory_order_acquire) == 0u) {
                std::this_thread::yield();
            }
            const uint32_t begin = t * kOpsPerThread;
            for (uint32_t j = 0u; j < kOpsPerThread; ++j) {
                const uint32_t idx = begin + j;
                uint64_t dl_ns = base_ns;
                switch (pattern) {
                    case DeadlinePattern::Ascending:
                        dl_ns = base_ns + (UINT64_C(2) + (j % 20u)) * kMsNs + idx * UINT64_C(100);
                        break;
                    case DeadlinePattern::Descending:
                        dl_ns = base_ns + (UINT64_C(22) - (j % 20u)) * kMsNs +
                                (kTotalOps - idx) * UINT64_C(100);
                        break;
                    case DeadlinePattern::Equal:
                        dl_ns = base_ns + UINT64_C(15) * kMsNs;
                        break;
                    case DeadlinePattern::Random:
                        dl_ns = base_ns + (UINT64_C(1) + (xorshift64(rng) % 25u)) * kMsNs;
                        break;
                }
                slc_op_attrs_t attrs{};
                T170_CHECK(slc_op_attrs_init(&attrs, sizeof(attrs)) == SLC_OK);
                attrs.user_tag = idx;
                const slc_err_t rc = slc_timer_arm_op(
                    eng, dl_ns, SLC_TIMER_ARM_ABSOLUTE_NS, &attrs,
                    &slots[idx].storage, &timer_op_cb, &slots[idx], &slots[idx].op);
                T170_CHECK(rc == SLC_PENDING);
            }
        });
    }

    start_gate.store(1u, std::memory_order_release);
    for (auto& w : workers) {
        w.join();
    }

    wait_until_u32(done_count, kTotalOps, 15000);
    T170_CHECK(done_count.load(std::memory_order_acquire) == kTotalOps);
    T170_CHECK(ok_count.load(std::memory_order_acquire) == kTotalOps);
    T170_CHECK(cancel_count.load(std::memory_order_acquire) == 0u);
    for (uint32_t i = 0u; i < kTotalOps; ++i) {
        T170_CHECK(slots[i].completions.load(std::memory_order_acquire) == 1u);
        T170_CHECK(slots[i].last_ec.load(std::memory_order_acquire) == static_cast<int32_t>(SLC_OK));
    }
}

void test_10k_concurrent_timer_ops_patterns() {
    slc_engine_t eng = create_test_engine(2u);
    run_10k_pattern(eng, DeadlinePattern::Ascending);
    run_10k_pattern(eng, DeadlinePattern::Descending);
    run_10k_pattern(eng, DeadlinePattern::Equal);
    run_10k_pattern(eng, DeadlinePattern::Random);
    T170_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
    std::printf("[PASS] test_10k_concurrent_timer_ops_patterns (40,000 ops across 4 patterns)\n");
}

void test_high_concurrency_cancel_min_and_non_min() {
    slc_engine_t eng = create_test_engine(2u);
    static constexpr uint32_t kTotalOps = 10000u;
    static constexpr uint32_t kThreads = 4u;
    static constexpr uint32_t kPerThread = kTotalOps / kThreads;
    static constexpr uint64_t kMsNs = UINT64_C(1000000);

    auto slots = std::make_unique<OpSlot[]>(kTotalOps);
    std::atomic<uint32_t> done_count{0u};
    std::atomic<uint32_t> ok_count{0u};
    std::atomic<uint32_t> cancel_count{0u};
    for (uint32_t i = 0u; i < kTotalOps; ++i) {
        slots[i].global_done = &done_count;
        slots[i].global_ok = &ok_count;
        slots[i].global_cancelled = &cancel_count;
    }

    const uint64_t base_ns = slc_monotonic_now_ns();
    // Phase 1: arm 10K ops with mix of equal-min, shifted-min, short, and long deadlines.
    // Indices 0..999: equal min deadline (base + 40ms)
    // Indices 1000..1999: shifted min deadlines (base + 41..60ms)
    // Indices 2000..5999: short deadlines (base + 5..30ms) that race with cancel
    // Indices 6000..9999: long deadlines (base + 60s) that MUST be cancelled
    std::vector<std::thread> armers;
    armers.reserve(kThreads);
    for (uint32_t t = 0u; t < kThreads; ++t) {
        armers.emplace_back([eng, base_ns, t, &slots]() {
            const uint32_t begin = t * kPerThread;
            for (uint32_t idx = begin; idx < begin + kPerThread; ++idx) {
                uint64_t dl_ns = base_ns;
                if (idx < 1000u) {
                    dl_ns = base_ns + UINT64_C(40) * kMsNs;
                } else if (idx < 2000u) {
                    dl_ns = base_ns + (UINT64_C(41) + (idx % 20u)) * kMsNs;
                } else if (idx < 6000u) {
                    dl_ns = base_ns + (UINT64_C(5) + (idx % 25u)) * kMsNs;
                } else {
                    dl_ns = base_ns + UINT64_C(60000) * kMsNs + idx * UINT64_C(100);
                }
                slc_op_attrs_t attrs{};
                T170_CHECK(slc_op_attrs_init(&attrs, sizeof(attrs)) == SLC_OK);
                attrs.user_tag = idx;
                const slc_err_t rc = slc_timer_arm_op(
                    eng, dl_ns, SLC_TIMER_ARM_ABSOLUTE_NS, &attrs,
                    &slots[idx].storage, &timer_op_cb, &slots[idx], &slots[idx].op);
                T170_CHECK(rc == SLC_PENDING);
            }
        });
    }
    for (auto& w : armers) {
        w.join();
    }

    // Phase 2: concurrently cancel non-min long ops, equal-min ops, shifted-min ops,
    // and half of the short racing ops.
    std::vector<std::thread> cancellers;
    cancellers.reserve(kThreads);
    for (uint32_t t = 0u; t < kThreads; ++t) {
        cancellers.emplace_back([t, &slots]() {
            for (uint32_t idx = t; idx < kTotalOps; idx += kThreads) {
                const bool should_cancel =
                    (idx >= 6000u) ||           // non-min long ops (all cancelled)
                    (idx < 1500u) ||            // equal-min + shifted-min ops
                    ((idx >= 2000u && idx < 6000u) && ((idx & 1u) == 0u)); // racing short ops
                if (should_cancel) {
                    (void)slc_op_cancel(slots[idx].op);
                }
            }
        });
    }
    for (auto& w : cancellers) {
        w.join();
    }

    wait_until_u32(done_count, kTotalOps, 15000);
    T170_CHECK(done_count.load(std::memory_order_acquire) == kTotalOps);
    const uint32_t n_ok = ok_count.load(std::memory_order_acquire);
    const uint32_t n_can = cancel_count.load(std::memory_order_acquire);
    T170_CHECK(n_ok + n_can == kTotalOps);
    T170_CHECK(n_can >= 4000u); // all 4000 long ops must have been cancelled
    T170_CHECK(n_ok >= 500u);   // remaining uncancelled short/shifted ops must have fired
    for (uint32_t i = 0u; i < kTotalOps; ++i) {
        T170_CHECK(slots[i].completions.load(std::memory_order_acquire) == 1u);
        const int32_t ec = slots[i].last_ec.load(std::memory_order_acquire);
        T170_CHECK(ec == static_cast<int32_t>(SLC_OK) ||
                   ec == static_cast<int32_t>(SLC_ERR_CANCELLED));
    }

    T170_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
    std::printf("[PASS] test_high_concurrency_cancel_min_and_non_min (ok=%u cancelled=%u)\n",
                n_ok, n_can);
}

void test_on_timer_op_deadline_unconditional_rearm() {
    slc_engine_t eng = create_test_engine(2u);
    static constexpr uint32_t kStages = 20u;
    static constexpr uint32_t kPerStage = 100u;
    static constexpr uint32_t kTotalOps = kStages * kPerStage;
    static constexpr uint64_t kMsNs = UINT64_C(1000000);

    auto slots = std::make_unique<OpSlot[]>(kTotalOps);
    std::atomic<uint32_t> done_count{0u};
    std::atomic<uint32_t> ok_count{0u};
    std::atomic<uint32_t> cancel_count{0u};
    for (uint32_t i = 0u; i < kTotalOps; ++i) {
        slots[i].global_done = &done_count;
        slots[i].global_ok = &ok_count;
        slots[i].global_cancelled = &cancel_count;
    }

    const uint64_t base_ns = slc_monotonic_now_ns();
    // Arm stage 0 (earliest) first, then concurrently arm later non-min stages while
    // stage 0..kStages-1 are firing so on_timer_op_deadline() MUST unconditionally re-arm.
    for (uint32_t j = 0u; j < kPerStage; ++j) {
        const uint64_t dl_ns = base_ns + UINT64_C(2) * kMsNs;
        const slc_err_t rc = slc_timer_arm_op(
            eng, dl_ns, SLC_TIMER_ARM_ABSOLUTE_NS, nullptr,
            &slots[j].storage, &timer_op_cb, &slots[j], &slots[j].op);
        T170_CHECK(rc == SLC_PENDING);
    }

    std::thread late_armer([eng, base_ns, &slots]() {
        for (uint32_t s = 1u; s < kStages; ++s) {
            const uint64_t dl_ns = base_ns + static_cast<uint64_t>(2u + s * 2u) * kMsNs;
            for (uint32_t j = 0u; j < kPerStage; ++j) {
                const uint32_t idx = s * kPerStage + j;
                const slc_err_t rc = slc_timer_arm_op(
                    eng, dl_ns, SLC_TIMER_ARM_ABSOLUTE_NS, nullptr,
                    &slots[idx].storage, &timer_op_cb, &slots[idx], &slots[idx].op);
                T170_CHECK(rc == SLC_PENDING);
            }
        }
    });

    late_armer.join();
    wait_until_u32(done_count, kTotalOps, 15000);
    T170_CHECK(ok_count.load(std::memory_order_acquire) == kTotalOps);
    T170_CHECK(cancel_count.load(std::memory_order_acquire) == 0u);

    T170_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
    std::printf("[PASS] test_on_timer_op_deadline_unconditional_rearm (%u ops)\n", kTotalOps);
}

struct HandleTimerCtx {
    std::atomic<uint32_t> fires{0u};
};

void handle_timer_cb(void* ctx, slc_err_t /*ec*/, uint64_t /*tag*/) {
    auto* hc = static_cast<HandleTimerCtx*>(ctx);
    hc->fires.fetch_add(1u, std::memory_order_relaxed);
}

void test_multithread_cancel_and_cancel_target_sync_vs_firing() {
    slc_engine_t eng = create_test_engine(2u);

    // Part A: Multi-threaded collision with firing_target_ (TimerCore -> cancel_target_sync)
    // and firing_id_ (GroupCore -> TimerHeap::cancel).
    static constexpr uint32_t kThreads = 4u;
    static constexpr uint32_t kItersPerThread = 150u;
    std::atomic<uint32_t> total_timer_fires{0u};

    std::vector<std::thread> workers;
    workers.reserve(kThreads);
    for (uint32_t t = 0u; t < kThreads; ++t) {
        workers.emplace_back([eng, t, &total_timer_fires]() {
            HandleTimerCtx hctx{};
            for (uint32_t i = 0u; i < kItersPerThread; ++i) {
                // 1) UserTimer arm(0..1ms) + immediate cancel/destroy racing with on_timer_fire
                slc_timer_options_t topts{};
                T170_CHECK(slc_timer_options_init(&topts, sizeof(topts)) == SLC_OK);
                topts.cb_or_null = &handle_timer_cb;
                slc_timer_t timer = nullptr;
                T170_CHECK(slc_timer_create(eng, &topts, &timer) == SLC_OK);

                const uint64_t delay_ms = ((i + t) & 1u); // 0ms or 1ms
                T170_CHECK(slc_timer_arm_after_ms(timer, delay_ms, &hctx, i) == SLC_OK);
                if ((i & 3u) == 0u) {
                    std::this_thread::yield();
                }
                if ((i & 1u) == 0u) {
                    bool was_armed = false;
                    T170_CHECK(slc_timer_cancel(timer, &was_armed) == SLC_OK);
                }
                for (;;) {
                    const slc_err_t drc = slc_timer_destroy(timer);
                    if (drc == SLC_OK) {
                        break;
                    }
                    T170_CHECK(drc == SLC_ERR_BUSY);
                    std::this_thread::yield();
                }

                // 2) TaskGroup with 1ms soft deadline + immediate destroy racing with on_soft_timeout
                slc_group_t grp = nullptr;
                T170_CHECK(slc_group_create(eng, SLC_LANE_FAST, 1u, &grp) == SLC_OK);
                if ((i & 3u) == 1u) {
                    std::this_thread::yield();
                }
                T170_CHECK(slc_group_destroy(grp) == SLC_OK);
            }
            total_timer_fires.fetch_add(hctx.fires.load(std::memory_order_relaxed),
                                        std::memory_order_relaxed);
        });
    }
    for (auto& w : workers) {
        w.join();
    }

    // Part B: Zero-waiter fast path (2,000 rapid 0ms timer_arm_op fires with cancel_waiters_ == 0)
    constexpr uint32_t kFastOps = 2000u;
    auto fast_slots = std::make_unique<OpSlot[]>(kFastOps);
    std::atomic<uint32_t> fast_done{0u};
    std::atomic<uint32_t> fast_ok{0u};
    for (uint32_t i = 0u; i < kFastOps; ++i) {
        fast_slots[i].global_done = &fast_done;
        fast_slots[i].global_ok = &fast_ok;
        const slc_err_t rc = slc_timer_arm_op(
            eng, 0u, SLC_TIMER_ARM_RELATIVE_MS, nullptr,
            &fast_slots[i].storage, &timer_op_cb, &fast_slots[i], &fast_slots[i].op);
        T170_CHECK(rc == SLC_PENDING);
    }
    wait_until_u32(fast_done, kFastOps, 10000);
    T170_CHECK(fast_ok.load(std::memory_order_acquire) == kFastOps);

    T170_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
    std::printf("[PASS] test_multithread_cancel_and_cancel_target_sync_vs_firing "
                "(handle_fires=%u, fast_ops=%u)\n",
                total_timer_fires.load(std::memory_order_relaxed), kFastOps);
}

} // namespace

int main() {
    test_10k_concurrent_timer_ops_patterns();
    test_high_concurrency_cancel_min_and_non_min();
    test_on_timer_op_deadline_unconditional_rearm();
    test_multithread_cancel_and_cancel_target_sync_vs_firing();
    std::printf("ALL test_v170_timer_heap_opt PASSED\n");
    return 0;
}
