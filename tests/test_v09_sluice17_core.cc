/*
 * Comprehensive C++ test suite for SLUICE_1.7:
 * - slc_monotonic_now_ns() monotonicity
 * - slc_timer_* handle API: callback & CQ modes, zero-delay async fire,
 *   re-arm inside callback, arm-while-armed BUSY, cancel races,
 *   destroy BUSY (undrained CQ event) / auto-disarm / Callback-Law,
 *   request_close() SLC_ERR_ENGINE_CLOSING delivery (callback & CQ),
 *   zero heap alloc on arm/cancel/fire
 * - slc_timer_arm_op() inline OpState API: relative ms & absolute ns,
 *   callback & CQ modes, concurrent sleeps, slc_op_cancel() racing with fire,
 *   Engine close delivery
 * - slc_cq_get_stats(): struct_size negotiation, concurrent producer/consumer/observer
 *   posted >= popped invariant, wake_count, active_bindings, closed
 * - slc_engine_get_latency(): disabled (0-alloc/0-count) vs SLC_FLAG_LATENCY_HIST
 *   enabled queue_wait & exec histograms, NULL validation, legacy 64B/72B options
 * - POSIX fork() poisoning across all SLUICE_1.7 APIs
 */

#include <sluice/sluice_c.h>

extern "C" uint64_t sluice_test_malloc_calls() noexcept;
extern "C" int sluice_test_alloc_interpose_active() noexcept;

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <thread>
#include <vector>

#if !defined(_WIN32)
#include <sys/wait.h>
#include <unistd.h>
#endif

#define T17_CHECK(cond)                                                          \
    do {                                                                         \
        if (!(cond)) {                                                           \
            std::fprintf(stderr, "test_v09_sluice17_core FAILED %s:%d: %s\n",    \
                         __FILE__, __LINE__, #cond);                             \
            std::abort();                                                        \
        }                                                                        \
    } while (0)

namespace {

void wait_until_atomic(const std::atomic<int>& flag, int expected, int timeout_ms = 5000) {
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
    while (flag.load(std::memory_order_acquire) != expected) {
        if (std::chrono::steady_clock::now() >= deadline) {
            std::fprintf(stderr, "wait_until_atomic timed out (got=%d expected=%d)\n",
                         flag.load(std::memory_order_relaxed), expected);
            std::abort();
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
}

void test_monotonic_and_option_validation() {
    const uint64_t t0 = slc_monotonic_now_ns();
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
    const uint64_t t1 = slc_monotonic_now_ns();
    T17_CHECK(t1 >= t0);
    T17_CHECK(slc_abi_version() >= SLC_ABI_VERSION_1_7);

    /* slc_engine_options_init 3-tier version selection */
    slc_engine_options_t eopts{};
    constexpr size_t kV10Size = offsetof(slc_engine_options_t, trace_ring_capacity);
    constexpr size_t kV16Size = offsetof(slc_engine_options_t, flags);
    T17_CHECK(slc_engine_options_init(&eopts, kV10Size) == SLC_OK);
    T17_CHECK(eopts.abi_version == SLC_ABI_VERSION_1);
    T17_CHECK(slc_engine_options_init(&eopts, kV16Size) == SLC_OK);
    T17_CHECK(eopts.abi_version == SLC_ABI_VERSION_1_6);
    T17_CHECK(slc_engine_options_init(&eopts, sizeof(eopts)) == SLC_OK);
    T17_CHECK(eopts.abi_version == SLC_ABI_VERSION_1_7);
    T17_CHECK(eopts.flags == 0u && eopts.reserved0 == 0u);

    /* reserved_flags MUST stay rejected */
    slc_engine_t eng = nullptr;
    eopts.reserved_flags = 1u;
    T17_CHECK(slc_engine_create(&eopts, &eng) == SLC_ERR_INVALID_ARG);
    eopts.reserved_flags = 0u;
    eopts.flags = (1u << 1);
    T17_CHECK(slc_engine_create(&eopts, &eng) == SLC_ERR_INVALID_ARG);
    eopts.flags = 0u;
    eopts.reserved0 = 1u;
    T17_CHECK(slc_engine_create(&eopts, &eng) == SLC_ERR_INVALID_ARG);

    /* Legacy 64B and 72B engine options create cleanly with latency disabled */
    T17_CHECK(slc_engine_options_init(&eopts, kV16Size) == SLC_OK);
    eopts.compute_threads = 2u;
    T17_CHECK(slc_engine_create(&eopts, &eng) == SLC_OK);
    slc_latency_hist_t qw{}, ex{};
    qw.struct_size = static_cast<uint32_t>(sizeof(qw));
    qw.abi_version = SLC_LATENCY_HIST_ABI_VERSION;
    ex.struct_size = static_cast<uint32_t>(sizeof(ex));
    ex.abi_version = SLC_LATENCY_HIST_ABI_VERSION;
    T17_CHECK(slc_engine_get_latency(eng, &qw, &ex) == SLC_OK);
    T17_CHECK(qw.total_samples == 0u && ex.total_samples == 0u);
    T17_CHECK(slc_engine_destroy(eng, 2000u) == SLC_OK);

    /* Timer options validation */
    slc_timer_options_t topts{};
    T17_CHECK(slc_timer_options_init(nullptr, sizeof(topts)) == SLC_ERR_INVALID_ARG);
    T17_CHECK(slc_timer_options_init(&topts, 4u) == SLC_ERR_ABI_MISMATCH);
    T17_CHECK(slc_timer_options_init(&topts, sizeof(topts)) == SLC_OK);
    T17_CHECK(topts.abi_version == SLC_ABI_VERSION_1_7);
    T17_CHECK(topts.flags == 0u && topts.reserved0 == 0u);
}

struct ReArmCtx {
    slc_timer_t timer = nullptr;
    std::atomic<int> fires{0};
    std::atomic<int> ctx_flags_ok{1};
    std::atomic<int> destroy_rc{0};
    std::atomic<int> rearm_rc{0};
    std::atomic<uint64_t> last_tag{0};
};

void rearm_cb(void* ctx, slc_err_t ec, uint64_t tag) {
    auto* c = static_cast<ReArmCtx*>(ctx);
    const uint32_t f = slc_thread_context_flags();
    if ((f & (SLC_THREAD_CTX_IN_TIMER | SLC_THREAD_CTX_IN_CALLBACK)) !=
        (SLC_THREAD_CTX_IN_TIMER | SLC_THREAD_CTX_IN_CALLBACK)) {
        c->ctx_flags_ok.store(0, std::memory_order_relaxed);
    }
    if (ec != SLC_OK) {
        c->ctx_flags_ok.store(0, std::memory_order_relaxed);
    }
    c->last_tag.store(tag, std::memory_order_relaxed);
    const int n = c->fires.fetch_add(1, std::memory_order_acq_rel) + 1;
    if (n == 1) {
        /* Callback-Law: destroy inside timer callback MUST return WOULD_DEADLOCK */
        c->destroy_rc.store(slc_timer_destroy(c->timer), std::memory_order_relaxed);
        /* Re-arm inside callback MUST succeed with zero allocations */
        c->rearm_rc.store(slc_timer_arm_after_ms(c->timer, 1u, c, 200u),
                          std::memory_order_relaxed);
    }
}

void noop_timer_cb(void*, slc_err_t, uint64_t) {}

void test_timer_handle_callback_and_zero_alloc() {
    slc_engine_options_t eopts{};
    T17_CHECK(slc_engine_options_init(&eopts, sizeof(eopts)) == SLC_OK);
    eopts.compute_threads = 2u;
    slc_engine_t eng = nullptr;
    T17_CHECK(slc_engine_create(&eopts, &eng) == SLC_OK);

    /* Mutually exclusive cb / cq validation */
    slc_cq_options_t cq_opts{};
    T17_CHECK(slc_cq_options_init(&cq_opts, sizeof(cq_opts)) == SLC_OK);
    slc_cq_t cq = nullptr;
    T17_CHECK(slc_cq_create(&cq_opts, &cq) == SLC_OK);

    slc_timer_options_t topts{};
    T17_CHECK(slc_timer_options_init(&topts, sizeof(topts)) == SLC_OK);
    slc_timer_t t = nullptr;
    T17_CHECK(slc_timer_create(eng, &topts, &t) == SLC_ERR_INVALID_ARG);
    topts.cb_or_null = noop_timer_cb;
    topts.cq_or_null = cq;
    T17_CHECK(slc_timer_create(eng, &topts, &t) == SLC_ERR_INVALID_ARG);
    topts.cq_or_null = nullptr;
    topts.flags = 1u;
    T17_CHECK(slc_timer_create(eng, &topts, &t) == SLC_ERR_INVALID_ARG);
    topts.flags = 0u;

    /* Valid callback timer + Callback-Law + re-arm inside callback */
    ReArmCtx rctx;
    topts.cb_or_null = rearm_cb;
    T17_CHECK(slc_timer_create(eng, &topts, &t) == SLC_OK);
    rctx.timer = t;

    /* Engine destroy MUST return BUSY while timer handle is alive */
    T17_CHECK(slc_engine_destroy(eng, 0u) == SLC_ERR_BUSY);

    /* delay == 0 must fire asynchronously, never synchronously inline */
    T17_CHECK(slc_timer_arm_after_ms(t, 0u, &rctx, 100u) == SLC_OK);
    wait_until_atomic(rctx.fires, 2);
    T17_CHECK(rctx.ctx_flags_ok.load() == 1);
    T17_CHECK(rctx.destroy_rc.load() == SLC_ERR_WOULD_DEADLOCK);
    T17_CHECK(rctx.rearm_rc.load() == SLC_OK);
    T17_CHECK(rctx.last_tag.load() == 200u);

    /* Arm-while-armed returns BUSY; cancel disarms cleanly */
    bool was_armed = false;
    T17_CHECK(slc_timer_arm_after_ms(t, 60000u, &rctx, 300u) == SLC_OK);
    T17_CHECK(slc_timer_arm_after_ms(t, 10u, &rctx, 301u) == SLC_ERR_BUSY);
    T17_CHECK(slc_timer_cancel(t, &was_armed) == SLC_OK);
    T17_CHECK(was_armed);
    T17_CHECK(slc_timer_cancel(t, &was_armed) == SLC_OK);
    T17_CHECK(!was_armed);

    /* Zero-alloc check across arm/cancel/fire cycles */
    if (sluice_test_alloc_interpose_active()) {
        const uint64_t m0 = sluice_test_malloc_calls();
        for (uint64_t i = 0u; i < 64u; ++i) {
            bool wa = false;
            T17_CHECK(slc_timer_arm_after_ms(t, 60000u, &rctx, i) == SLC_OK);
            T17_CHECK(slc_timer_cancel(t, &wa) == SLC_OK);
            T17_CHECK(wa);
        }
        T17_CHECK(sluice_test_malloc_calls() == m0);
    }

    /* Auto-disarm on destroy while armed */
    T17_CHECK(slc_timer_arm_after_ms(t, 60000u, &rctx, 999u) == SLC_OK);
    T17_CHECK(slc_timer_destroy(t) == SLC_OK);
    T17_CHECK(slc_cq_destroy(cq) == SLC_OK);
    T17_CHECK(slc_engine_destroy(eng, 2000u) == SLC_OK);
}

void test_timer_handle_cq_and_close() {
    slc_engine_options_t eopts{};
    T17_CHECK(slc_engine_options_init(&eopts, sizeof(eopts)) == SLC_OK);
    eopts.compute_threads = 2u;
    slc_engine_t eng = nullptr;
    T17_CHECK(slc_engine_create(&eopts, &eng) == SLC_OK);

    slc_cq_options_t cq_opts{};
    T17_CHECK(slc_cq_options_init(&cq_opts, sizeof(cq_opts)) == SLC_OK);
    slc_cq_t cq = nullptr;
    T17_CHECK(slc_cq_create(&cq_opts, &cq) == SLC_OK);

    slc_timer_options_t topts{};
    T17_CHECK(slc_timer_options_init(&topts, sizeof(topts)) == SLC_OK);
    topts.cq_or_null = cq;
    slc_timer_t t_cq = nullptr;
    T17_CHECK(slc_timer_create(eng, &topts, &t_cq) == SLC_OK);

    /* Arm with nanosecond deadline in near future */
    int sentinel = 42;
    const uint64_t target_ns = slc_monotonic_now_ns() + UINT64_C(5000000); /* +5ms */
    T17_CHECK(slc_timer_arm_at_ns(t_cq, target_ns, &sentinel, 777u) == SLC_OK);

    slc_cq_event_t ev{};
    size_t n = 0u;
    const auto dl = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (n == 0u && std::chrono::steady_clock::now() < dl) {
        n = slc_cq_drain(cq, &ev, 1u, nullptr);
        if (n == 0u) {
            /* While event is undrained/armed, destroy must return BUSY */
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
    }
    T17_CHECK(n == 1u);
    T17_CHECK(ev.kind == SLC_CQ_EVENT_TIMER);
    T17_CHECK(ev.op_ec == SLC_OK);
    T17_CHECK(ev.leaf_rc == SLC_OK);
    T17_CHECK(ev.lease == 0u);
    T17_CHECK(ev.user_ctx == &sentinel);
    T17_CHECK(ev.user_tag == 777u);

    /* Re-arm and verify BUSY while undrained event sits in CQ */
    T17_CHECK(slc_timer_arm_after_ms(t_cq, 0u, &sentinel, 888u) == SLC_OK);
    slc_cq_stats_t cqs{};
    cqs.struct_size = static_cast<uint32_t>(sizeof(cqs));
    cqs.abi_version = SLC_ABI_VERSION_1_7;
    const auto dl2 = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (std::chrono::steady_clock::now() < dl2) {
        T17_CHECK(slc_cq_get_stats(cq, &cqs) == SLC_OK);
        if (cqs.pending_events >= 1u) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    T17_CHECK(cqs.pending_events >= 1u);
    /* Destroy MUST reject BUSY while fired CQ event is undrained */
    T17_CHECK(slc_timer_destroy(t_cq) == SLC_ERR_BUSY);
    T17_CHECK(slc_timer_arm_after_ms(t_cq, 10u, &sentinel, 889u) == SLC_ERR_BUSY);
    T17_CHECK(slc_cq_drain(cq, &ev, 1u, nullptr) == 1u);
    T17_CHECK(ev.kind == SLC_CQ_EVENT_TIMER && ev.user_tag == 888u);

    /* Verify request_close() delivers SLC_ERR_ENGINE_CLOSING to both callback and CQ timers */
    struct CloseCtx {
        std::atomic<int> called{0};
        std::atomic<int> ec{0};
    } cctx;
    slc_timer_options_t cbopts{};
    T17_CHECK(slc_timer_options_init(&cbopts, sizeof(cbopts)) == SLC_OK);
    cbopts.cb_or_null = [](void* ctx, slc_err_t ec, uint64_t) {
        auto* c = static_cast<CloseCtx*>(ctx);
        c->ec.store(ec, std::memory_order_relaxed);
        c->called.store(1, std::memory_order_release);
    };
    slc_timer_t t_cb = nullptr;
    T17_CHECK(slc_timer_create(eng, &cbopts, &t_cb) == SLC_OK);

    T17_CHECK(slc_timer_arm_after_ms(t_cq, 60000u, &sentinel, 991u) == SLC_OK);
    T17_CHECK(slc_timer_arm_after_ms(t_cb, 60000u, &cctx, 992u) == SLC_OK);

    T17_CHECK(slc_engine_request_close(eng) == SLC_OK);
    wait_until_atomic(cctx.called, 1);
    T17_CHECK(cctx.ec.load() == SLC_ERR_ENGINE_CLOSING);
    T17_CHECK(slc_cq_drain(cq, &ev, 1u, nullptr) == 1u);
    T17_CHECK(ev.kind == SLC_CQ_EVENT_TIMER && ev.op_ec == SLC_ERR_ENGINE_CLOSING && ev.user_tag == 991u);

    T17_CHECK(slc_timer_destroy(t_cb) == SLC_OK);
    T17_CHECK(slc_timer_destroy(t_cq) == SLC_OK);
    T17_CHECK(slc_cq_destroy(cq) == SLC_OK);
    T17_CHECK(slc_engine_destroy(eng, 2000u) == SLC_OK);
}

void test_timer_arm_op_and_cancel() {
    slc_engine_options_t eopts{};
    T17_CHECK(slc_engine_options_init(&eopts, sizeof(eopts)) == SLC_OK);
    eopts.compute_threads = 2u;
    slc_engine_t eng = nullptr;
    T17_CHECK(slc_engine_create(&eopts, &eng) == SLC_OK);

    slc_cq_options_t cq_opts{};
    T17_CHECK(slc_cq_options_init(&cq_opts, sizeof(cq_opts)) == SLC_OK);
    slc_cq_t cq = nullptr;
    T17_CHECK(slc_cq_create(&cq_opts, &cq) == SLC_OK);

    struct OpCtx {
        std::atomic<int> called{0};
        std::atomic<int> ec{0};
        std::atomic<uint64_t> tag{0};
    } c1, c2;
    auto cb = [](void* ctx, slc_err_t ec, uint64_t tag) {
        auto* c = static_cast<OpCtx*>(ctx);
        c->ec.store(ec, std::memory_order_relaxed);
        c->tag.store(tag, std::memory_order_relaxed);
        c->called.store(1, std::memory_order_release);
    };

    slc_op_attrs_t attrs{};
    T17_CHECK(slc_op_attrs_init(&attrs, sizeof(attrs)) == SLC_OK);
    attrs.user_tag = 42u;

    slc_op_storage_t s1{}, s2{}, s3{};
    slc_op_t op1 = nullptr, op2 = nullptr, op3 = nullptr;

    /* Invalid arm_mode rejected */
    T17_CHECK(slc_timer_arm_op(eng, 1u, 99u, nullptr, &s1, cb, &c1, &op1) == SLC_ERR_INVALID_ARG);
    /* Both cb and cq rejected */
    attrs.cq_or_null = cq;
    T17_CHECK(slc_timer_arm_op(eng, 1u, SLC_TIMER_ARM_RELATIVE_MS, &attrs, &s1, cb, &c1, &op1) == SLC_ERR_INVALID_ARG);
    attrs.cq_or_null = nullptr;

    /* Op 1: relative ms fires SLC_OK */
    T17_CHECK(slc_timer_arm_op(eng, 5u, SLC_TIMER_ARM_RELATIVE_MS, &attrs, &s1, cb, &c1, &op1) == SLC_PENDING);
    T17_CHECK(op1 != nullptr);
    /* Op 2: long deadline cancelled via slc_op_cancel -> SLC_ERR_CANCELLED */
    attrs.user_tag = 43u;
    T17_CHECK(slc_timer_arm_op(eng, 60000u, SLC_TIMER_ARM_RELATIVE_MS, &attrs, &s2, cb, &c2, &op2) == SLC_PENDING);
    T17_CHECK(slc_op_cancel(op2));
    T17_CHECK(c2.called.load(std::memory_order_acquire) == 1);
    T17_CHECK(c2.ec.load() == SLC_ERR_CANCELLED);
    T17_CHECK(c2.tag.load() == 43u);
    T17_CHECK(!slc_op_cancel(op2));

    /* Op 3: CQ mode with absolute ns */
    attrs.cq_or_null = cq;
    attrs.user_tag = 44u;
    const uint64_t abs_ns = slc_monotonic_now_ns() + UINT64_C(4000000);
    int ctx3 = 3;
    T17_CHECK(slc_timer_arm_op(eng, abs_ns, SLC_TIMER_ARM_ABSOLUTE_NS, &attrs, &s3, nullptr, &ctx3, &op3) == SLC_PENDING);

    wait_until_atomic(c1.called, 1);
    T17_CHECK(c1.ec.load() == SLC_OK && c1.tag.load() == 42u);

    slc_cq_event_t ev{};
    size_t n = 0u;
    const auto dl = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (n == 0u && std::chrono::steady_clock::now() < dl) {
        n = slc_cq_drain(cq, &ev, 1u, nullptr);
        if (n == 0u) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
    }
    T17_CHECK(n == 1u);
    T17_CHECK(ev.kind == SLC_CQ_EVENT_TIMER);
    T17_CHECK(ev.op_ec == SLC_OK);
    T17_CHECK(ev.leaf_rc == SLC_OK);
    T17_CHECK(ev.lease == 0u);
    T17_CHECK(ev.user_ctx == &ctx3);
    T17_CHECK(ev.user_tag == 44u);

    /* Op 4: pending op receives SLC_ERR_ENGINE_CLOSING on Engine close */
    slc_op_storage_t s4{};
    slc_op_t op4 = nullptr;
    OpCtx c4;
    T17_CHECK(slc_timer_arm_op(eng, 60000u, SLC_TIMER_ARM_RELATIVE_MS, nullptr, &s4, cb, &c4, &op4) == SLC_PENDING);
    T17_CHECK(slc_engine_request_close(eng) == SLC_OK);
    wait_until_atomic(c4.called, 1);
    T17_CHECK(c4.ec.load() == SLC_ERR_ENGINE_CLOSING);

    T17_CHECK(slc_cq_destroy(cq) == SLC_OK);
    T17_CHECK(slc_engine_destroy(eng, 2000u) == SLC_OK);
}

void test_cq_stats_concurrent() {
    std::atomic<uint64_t> wakes{0u};
    slc_cq_options_t opts{};
    T17_CHECK(slc_cq_options_init(&opts, sizeof(opts)) == SLC_OK);
    opts.wake_fn = [](void* ctx) {
        static_cast<std::atomic<uint64_t>*>(ctx)->fetch_add(1u, std::memory_order_relaxed);
    };
    opts.wake_ctx = &wakes;

    slc_cq_t cq = nullptr;
    T17_CHECK(slc_cq_create(&opts, &cq) == SLC_OK);

    /* Header validation & partial struct_size negotiation */
    slc_cq_stats_t bad{};
    T17_CHECK(slc_cq_get_stats(nullptr, &bad) == SLC_ERR_INVALID_ARG);
    T17_CHECK(slc_cq_get_stats(cq, nullptr) == SLC_ERR_INVALID_ARG);
    T17_CHECK(slc_cq_get_stats(cq, &bad) == SLC_ERR_ABI_MISMATCH);
    constexpr size_t kPartialSz = offsetof(slc_cq_stats_t, posted_events);
    unsigned char buf[sizeof(slc_cq_stats_t)];
    std::memset(buf, 0xCC, sizeof(buf));
    uint32_t ps = static_cast<uint32_t>(kPartialSz);
    uint32_t pv = SLC_ABI_VERSION_1_7;
    std::memcpy(buf, &ps, sizeof(ps));
    std::memcpy(buf + 4u, &pv, sizeof(pv));
    T17_CHECK(slc_cq_get_stats(cq, reinterpret_cast<slc_cq_stats_t*>(buf)) == SLC_OK);
    for (size_t i = kPartialSz; i < sizeof(buf); ++i) {
        T17_CHECK(buf[i] == 0xCC);
    }

    constexpr int kProducers = 3;
    constexpr int kPerProducer = 200;
    const int kTotal = kProducers * kPerProducer;

    std::atomic<bool> done{false};
    std::atomic<uint64_t> obs_checks{0u};

    std::thread observer([&]() {
        slc_cq_stats_t st{};
        st.struct_size = static_cast<uint32_t>(sizeof(st));
        st.abi_version = SLC_ABI_VERSION_1_7;
        while (!done.load(std::memory_order_acquire)) {
            T17_CHECK(slc_cq_get_stats(cq, &st) == SLC_OK);
            T17_CHECK(st.posted_events >= st.popped_events);
            T17_CHECK(st.dropped_events == 0u);
            T17_CHECK(st.closed == 0u);
            T17_CHECK(st.reserved0 == 0u);
            obs_checks.fetch_add(1u, std::memory_order_relaxed);
        }
    });

    std::thread consumer([&]() {
        slc_cq_event_t evs[16];
        int got = 0;
        while (got < kTotal) {
            const size_t n = slc_cq_drain(cq, evs, 16u, nullptr);
            got += static_cast<int>(n);
            if (n == 0u) {
                std::this_thread::yield();
            }
        }
    });

    std::vector<slc_cq_node_t> prod_nodes(static_cast<size_t>(kProducers));
    for (int p = 0; p < kProducers; ++p) {
        T17_CHECK(slc_cq_node_init(&prod_nodes[static_cast<size_t>(p)], sizeof(slc_cq_node_t)) == SLC_OK);
    }

    std::vector<std::thread> producers;
    producers.reserve(kProducers);
    for (int p = 0; p < kProducers; ++p) {
        producers.emplace_back([&, p]() {
            slc_cq_node_t& node = prod_nodes[static_cast<size_t>(p)];
            for (int i = 0; i < kPerProducer; ++i) {
                while (slc_cq_post(cq, &node, nullptr, static_cast<uint64_t>(p * 1000 + i), SLC_OK) ==
                       SLC_ERR_BUSY) {
                    std::this_thread::yield();
                }
            }
        });
    }
    for (auto& th : producers) {
        th.join();
    }
    consumer.join();
    done.store(true, std::memory_order_release);
    observer.join();

    slc_cq_stats_t final_st{};
    final_st.struct_size = static_cast<uint32_t>(sizeof(final_st));
    final_st.abi_version = SLC_ABI_VERSION_1_7;
    T17_CHECK(slc_cq_get_stats(cq, &final_st) == SLC_OK);
    T17_CHECK(final_st.posted_events == static_cast<uint64_t>(kTotal));
    T17_CHECK(final_st.popped_events == static_cast<uint64_t>(kTotal));
    T17_CHECK(final_st.pending_events == 0u);
    T17_CHECK(final_st.active_bindings == 0u);
    T17_CHECK(final_st.dropped_events == 0u);
    T17_CHECK(final_st.wake_count >= 1u);
    T17_CHECK(final_st.wake_count == wakes.load(std::memory_order_relaxed));
    T17_CHECK(obs_checks.load() > 0u);

    T17_CHECK(slc_cq_close(cq) == SLC_OK);
    T17_CHECK(slc_cq_get_stats(cq, &final_st) == SLC_OK);
    T17_CHECK(final_st.closed == 1u);
    T17_CHECK(slc_cq_destroy(cq) == SLC_OK);
}

void test_engine_latency_hist() {
    /* 1. Disabled by default: 0 samples */
    slc_engine_options_t eopts{};
    T17_CHECK(slc_engine_options_init(&eopts, sizeof(eopts)) == SLC_OK);
    eopts.compute_threads = 2u;
    slc_engine_t eng = nullptr;
    T17_CHECK(slc_engine_create(&eopts, &eng) == SLC_OK);

    T17_CHECK(slc_engine_get_latency(eng, nullptr, nullptr) == SLC_ERR_INVALID_ARG);
    slc_latency_hist_t qw{}, ex{};
    qw.struct_size = static_cast<uint32_t>(sizeof(qw));
    qw.abi_version = SLC_LATENCY_HIST_ABI_VERSION;
    ex.struct_size = static_cast<uint32_t>(sizeof(ex));
    ex.abi_version = SLC_LATENCY_HIST_ABI_VERSION;

    std::atomic<int> done{0};
    auto work = [](uint32_t, void*, void* ctx) {
        static_cast<std::atomic<int>*>(ctx)->fetch_add(1, std::memory_order_release);
    };
    for (int i = 0; i < 16; ++i) {
        T17_CHECK(slc_engine_post(eng, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST, work, &done, nullptr) == SLC_OK);
    }
    wait_until_atomic(done, 16);
    T17_CHECK(slc_engine_get_latency(eng, &qw, &ex) == SLC_OK);
    T17_CHECK(qw.total_samples == 0u && ex.total_samples == 0u);
    T17_CHECK(slc_engine_destroy(eng, 2000u) == SLC_OK);

    /* 2. Enabled with SLC_FLAG_LATENCY_HIST: records both queue_wait and exec */
    T17_CHECK(slc_engine_options_init(&eopts, sizeof(eopts)) == SLC_OK);
    eopts.compute_threads = 2u;
    eopts.flags = SLC_FLAG_LATENCY_HIST;
    T17_CHECK(slc_engine_create(&eopts, &eng) == SLC_OK);
    done.store(0, std::memory_order_relaxed);

    auto timed_work = [](uint32_t, void*, void* ctx) {
        const auto start = std::chrono::steady_clock::now();
        while (std::chrono::steady_clock::now() - start < std::chrono::microseconds(250)) {
            std::this_thread::yield();
        }
        static_cast<std::atomic<int>*>(ctx)->fetch_add(1, std::memory_order_release);
    };
    constexpr int kTasks = 24;
    for (int i = 0; i < kTasks; ++i) {
        T17_CHECK(slc_engine_post(eng, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST, timed_work, &done, nullptr) == SLC_OK);
    }
    wait_until_atomic(done, kTasks);
    /* Wait briefly for final shard exec record after atomic increment inside work */
    std::this_thread::sleep_for(std::chrono::milliseconds(5));

    T17_CHECK(slc_engine_get_latency(eng, &qw, nullptr) == SLC_OK);
    T17_CHECK(slc_engine_get_latency(eng, nullptr, &ex) == SLC_OK);
    T17_CHECK(qw.abi_version == SLC_LATENCY_HIST_ABI_VERSION);
    T17_CHECK(ex.abi_version == SLC_LATENCY_HIST_ABI_VERSION);
    T17_CHECK(qw.total_samples == static_cast<uint64_t>(kTasks));
    T17_CHECK(ex.total_samples == static_cast<uint64_t>(kTasks));
    T17_CHECK(ex.sum_us > 0u && ex.max_us > 0u);
    uint64_t qw_buckets = 0u, ex_buckets = 0u;
    for (uint32_t i = 0u; i < SLC_LATENCY_BUCKETS; ++i) {
        qw_buckets += qw.buckets[i];
        ex_buckets += ex.buckets[i];
    }
    T17_CHECK(qw_buckets == qw.total_samples);
    T17_CHECK(ex_buckets == ex.total_samples);

    /* Partial struct_size check */
    unsigned char bad_hdr[8]{};
    T17_CHECK(slc_engine_get_latency(eng, reinterpret_cast<slc_latency_hist_t*>(bad_hdr), nullptr) ==
              SLC_ERR_ABI_MISMATCH);

    T17_CHECK(slc_engine_destroy(eng, 2000u) == SLC_OK);
}

#if !defined(_WIN32)
void test_fork_poisoning() {
    slc_engine_options_t eopts{};
    T17_CHECK(slc_engine_options_init(&eopts, sizeof(eopts)) == SLC_OK);
    eopts.compute_threads = 1u;
    eopts.flags = SLC_FLAG_LATENCY_HIST;
    slc_engine_t eng = nullptr;
    T17_CHECK(slc_engine_create(&eopts, &eng) == SLC_OK);

    slc_cq_options_t cq_opts{};
    T17_CHECK(slc_cq_options_init(&cq_opts, sizeof(cq_opts)) == SLC_OK);
    slc_cq_t cq = nullptr;
    T17_CHECK(slc_cq_create(&cq_opts, &cq) == SLC_OK);

    slc_timer_options_t topts{};
    T17_CHECK(slc_timer_options_init(&topts, sizeof(topts)) == SLC_OK);
    topts.cb_or_null = noop_timer_cb;
    slc_timer_t t = nullptr;
    T17_CHECK(slc_timer_create(eng, &topts, &t) == SLC_OK);

    const pid_t pid = ::fork();
    T17_CHECK(pid >= 0);
    if (pid == 0) {
        bool wa = false;
        slc_op_storage_t st{};
        slc_op_t op = nullptr;
        slc_cq_stats_t cqs{};
        cqs.struct_size = static_cast<uint32_t>(sizeof(cqs));
        cqs.abi_version = SLC_ABI_VERSION_1_7;
        slc_latency_hist_t h{};
        h.struct_size = static_cast<uint32_t>(sizeof(h));
        h.abi_version = SLC_LATENCY_HIST_ABI_VERSION;

        int ok = 1;
        ok = ok && (slc_timer_arm_after_ms(t, 10u, nullptr, 1u) == SLC_ERR_FORK_POISONED);
        ok = ok && (slc_timer_arm_at_ns(t, slc_monotonic_now_ns(), nullptr, 1u) == SLC_ERR_FORK_POISONED);
        ok = ok && (slc_timer_cancel(t, &wa) == SLC_ERR_FORK_POISONED);
        ok = ok && (slc_timer_destroy(t) == SLC_ERR_FORK_POISONED);
        ok = ok && (slc_timer_arm_op(eng, 10u, SLC_TIMER_ARM_RELATIVE_MS, nullptr, &st, noop_timer_cb, nullptr, &op) == SLC_ERR_FORK_POISONED);
        ok = ok && (slc_cq_get_stats(cq, &cqs) == SLC_ERR_FORK_POISONED);
        ok = ok && (slc_engine_get_latency(eng, &h, nullptr) == SLC_ERR_FORK_POISONED);
        ::_exit(ok ? 0 : 1);
    }
    int status = 0;
    T17_CHECK(::waitpid(pid, &status, 0) == pid);
    T17_CHECK(WIFEXITED(status) && WEXITSTATUS(status) == 0);

    T17_CHECK(slc_timer_destroy(t) == SLC_OK);
    T17_CHECK(slc_cq_destroy(cq) == SLC_OK);
    T17_CHECK(slc_engine_destroy(eng, 2000u) == SLC_OK);
}
#endif

void test_issue69_timer_destroy_during_callback_and_rearm() {
    slc_engine_options_t eopts{};
    T17_CHECK(slc_engine_options_init(&eopts, sizeof(eopts)) == SLC_OK);
    eopts.compute_threads = 2u;
    slc_engine_t eng = nullptr;
    T17_CHECK(slc_engine_create(&eopts, &eng) == SLC_OK);

    /* 1. Deterministic destroy-during-callback MUST return SLC_ERR_BUSY and keep TimerCore alive */
    {
        struct BlockCtx {
            std::atomic<int> entered{0};
            std::atomic<int> allow_exit{0};
            std::atomic<int> exited{0};
        } bctx;

        slc_timer_options_t topts{};
        T17_CHECK(slc_timer_options_init(&topts, sizeof(topts)) == SLC_OK);
        topts.cb_or_null = [](void* raw, slc_err_t ec, uint64_t) {
            auto* c = static_cast<BlockCtx*>(raw);
            T17_CHECK(ec == SLC_OK);
            c->entered.store(1, std::memory_order_release);
            wait_until_atomic(c->allow_exit, 1);
            c->exited.store(1, std::memory_order_release);
        };
        slc_timer_t t = nullptr;
        T17_CHECK(slc_timer_create(eng, &topts, &t) == SLC_OK);
        T17_CHECK(slc_timer_arm_after_ms(t, 0u, &bctx, 11u) == SLC_OK);

        wait_until_atomic(bctx.entered, 1);
        for (int i = 0; i < 8; ++i) {
            T17_CHECK(slc_timer_destroy(t) == SLC_ERR_BUSY);
        }

        /* Concurrent cancel + destroy while callback is in flight: cancel succeeds (not armed),
         * destroy MUST consistently return SLC_ERR_BUSY without freeing TimerCore. */
        std::atomic<int> cancel_ok{1};
        std::atomic<int> destroy_busy_ok{1};
        std::thread t_cancel([t, &cancel_ok]() {
            for (int i = 0; i < 32; ++i) {
                bool wa = true;
                if (slc_timer_cancel(t, &wa) != SLC_OK || wa) {
                    cancel_ok.store(0, std::memory_order_relaxed);
                }
            }
        });
        std::thread t_destroy([t, &destroy_busy_ok]() {
            for (int i = 0; i < 32; ++i) {
                if (slc_timer_destroy(t) != SLC_ERR_BUSY) {
                    destroy_busy_ok.store(0, std::memory_order_relaxed);
                }
            }
        });
        t_cancel.join();
        t_destroy.join();
        T17_CHECK(cancel_ok.load() == 1);
        T17_CHECK(destroy_busy_ok.load() == 1);

        bctx.allow_exit.store(1, std::memory_order_release);
        wait_until_atomic(bctx.exited, 1);

        const auto dl = std::chrono::steady_clock::now() + std::chrono::seconds(5);
        slc_err_t drc = SLC_ERR_BUSY;
        while ((drc = slc_timer_destroy(t)) == SLC_ERR_BUSY &&
               std::chrono::steady_clock::now() < dl) {
            std::this_thread::yield();
        }
        T17_CHECK(drc == SLC_OK);
    }

    /* 2. Deterministic callback self-rearm + concurrent destroy:
     *    destroy() during callback MUST return SLC_ERR_BUSY, MUST NOT disarm the re-armed timer,
     *    and the second fire MUST still deliver with generation safety. */
    {
        struct SelfRearmCtx {
            slc_timer_t timer = nullptr;
            std::atomic<int> entered1{0};
            std::atomic<int> allow_rearm{0};
            std::atomic<int> rearmed{0};
            std::atomic<int> allow_exit1{0};
            std::atomic<int> fires{0};
            std::atomic<int> rearm_rc{SLC_ERR_INTERNAL};
            std::atomic<uint64_t> last_tag{0u};
        } rctx;

        slc_timer_options_t topts{};
        T17_CHECK(slc_timer_options_init(&topts, sizeof(topts)) == SLC_OK);
        topts.cb_or_null = [](void* raw, slc_err_t ec, uint64_t tag) {
            auto* c = static_cast<SelfRearmCtx*>(raw);
            T17_CHECK(ec == SLC_OK);
            c->last_tag.store(tag, std::memory_order_relaxed);
            const int n = c->fires.fetch_add(1, std::memory_order_acq_rel) + 1;
            if (n == 1) {
                c->entered1.store(1, std::memory_order_release);
                wait_until_atomic(c->allow_rearm, 1);
                c->rearm_rc.store(slc_timer_arm_after_ms(c->timer, 1u, c, 202u),
                                  std::memory_order_relaxed);
                c->rearmed.store(1, std::memory_order_release);
                wait_until_atomic(c->allow_exit1, 1);
            }
        };
        slc_timer_t t = nullptr;
        T17_CHECK(slc_timer_create(eng, &topts, &t) == SLC_OK);
        rctx.timer = t;
        T17_CHECK(slc_timer_arm_after_ms(t, 0u, &rctx, 101u) == SLC_OK);

        wait_until_atomic(rctx.entered1, 1);
        T17_CHECK(slc_timer_destroy(t) == SLC_ERR_BUSY);
        rctx.allow_rearm.store(1, std::memory_order_release);
        wait_until_atomic(rctx.rearmed, 1);
        T17_CHECK(rctx.rearm_rc.load() == SLC_OK);
        /* Still in flight after self-rearm: destroy MUST return BUSY and leave re-armed timer intact. */
        T17_CHECK(slc_timer_destroy(t) == SLC_ERR_BUSY);
        rctx.allow_exit1.store(1, std::memory_order_release);

        wait_until_atomic(rctx.fires, 2);
        T17_CHECK(rctx.last_tag.load() == 202u);

        const auto dl = std::chrono::steady_clock::now() + std::chrono::seconds(5);
        slc_err_t drc = SLC_ERR_BUSY;
        while ((drc = slc_timer_destroy(t)) == SLC_ERR_BUSY &&
               std::chrono::steady_clock::now() < dl) {
            std::this_thread::yield();
        }
        T17_CHECK(drc == SLC_OK);
    }

    /* 3. Multi-round chaos: concurrent fire + self-rearm + cancel + destroy */
    for (int round = 0; round < 64; ++round) {
        struct ChaosCtx {
            slc_timer_t timer = nullptr;
            std::atomic<int> fires{0};
            std::atomic<int> stop_rearm{0};
        } cctx;

        slc_timer_options_t topts{};
        T17_CHECK(slc_timer_options_init(&topts, sizeof(topts)) == SLC_OK);
        topts.cb_or_null = [](void* raw, slc_err_t ec, uint64_t tag) {
            auto* c = static_cast<ChaosCtx*>(raw);
            if (ec != SLC_OK) {
                return;
            }
            const int n = c->fires.fetch_add(1, std::memory_order_acq_rel) + 1;
            if (n < 3 && c->stop_rearm.load(std::memory_order_acquire) == 0) {
                const slc_err_t rc = slc_timer_arm_after_ms(c->timer, 0u, c, tag + 1u);
                T17_CHECK(rc == SLC_OK || rc == SLC_ERR_ENGINE_CLOSING);
            }
        };
        slc_timer_t t = nullptr;
        T17_CHECK(slc_timer_create(eng, &topts, &t) == SLC_OK);
        cctx.timer = t;
        T17_CHECK(slc_timer_arm_after_ms(t, 0u, &cctx, static_cast<uint64_t>(round * 10)) == SLC_OK);

        if ((round & 1) == 0) {
            bool wa = false;
            T17_CHECK(slc_timer_cancel(t, &wa) == SLC_OK);
        }
        cctx.stop_rearm.store(1, std::memory_order_release);

        const auto dl = std::chrono::steady_clock::now() + std::chrono::seconds(5);
        slc_err_t drc = SLC_ERR_BUSY;
        while ((drc = slc_timer_destroy(t)) == SLC_ERR_BUSY &&
               std::chrono::steady_clock::now() < dl) {
            std::this_thread::yield();
        }
        T17_CHECK(drc == SLC_OK);
    }

    T17_CHECK(slc_engine_destroy(eng, 2000u) == SLC_OK);
}

#if defined(NDEBUG)
void test_issue69_cq_release_concurrent_drain_guard() {
    slc_cq_options_t opts{};
    T17_CHECK(slc_cq_options_init(&opts, sizeof(opts)) == SLC_OK);
    slc_cq_t cq = nullptr;
    T17_CHECK(slc_cq_create(&opts, &cq) == SLC_OK);

    static constexpr size_t kTotal = 2048u;
    std::vector<slc_cq_node_t> nodes(kTotal);
    for (size_t i = 0u; i < kTotal; ++i) {
        T17_CHECK(slc_cq_node_init(&nodes[i], sizeof(nodes[i])) == SLC_OK);
        T17_CHECK(slc_cq_post(cq, &nodes[i], nullptr, static_cast<uint64_t>(i + 1u), SLC_OK) == SLC_OK);
    }

    std::vector<std::atomic<int>> seen(kTotal);
    for (size_t i = 0u; i < kTotal; ++i) {
        seen[i].store(0, std::memory_order_relaxed);
    }
    std::atomic<size_t> total_drained{0u};
    std::atomic<uint64_t> transient_rejects{0u};
    std::atomic<int> start_go{0};

    constexpr int kConsumers = 4;
    std::vector<std::thread> consumers;
    consumers.reserve(kConsumers);
    for (int tid = 0; tid < kConsumers; ++tid) {
        consumers.emplace_back([cq, &seen, &total_drained, &transient_rejects, &start_go]() {
            while (start_go.load(std::memory_order_acquire) == 0) {
                std::this_thread::yield();
            }
            slc_cq_event_t evs[4];
            while (total_drained.load(std::memory_order_acquire) < kTotal) {
                uint32_t fl = 0u;
                const size_t n = slc_cq_drain(cq, evs, 4u, &fl);
                if (n == 0u) {
                    if ((fl & SLC_CQ_FLAG_TRANSIENT_EMPTY) != 0u) {
                        transient_rejects.fetch_add(1u, std::memory_order_relaxed);
                    }
                    std::this_thread::yield();
                    continue;
                }
                for (size_t j = 0u; j < n; ++j) {
                    const uint64_t tag = evs[j].user_tag;
                    T17_CHECK(tag >= 1u && tag <= kTotal);
                    const int prev = seen[static_cast<size_t>(tag - 1u)].fetch_add(1, std::memory_order_relaxed);
                    T17_CHECK(prev == 0);
                }
                total_drained.fetch_add(n, std::memory_order_acq_rel);
            }
        });
    }

    start_go.store(1, std::memory_order_release);
    for (auto& th : consumers) {
        th.join();
    }

    T17_CHECK(total_drained.load(std::memory_order_acquire) == kTotal);
    for (size_t i = 0u; i < kTotal; ++i) {
        T17_CHECK(seen[i].load(std::memory_order_relaxed) == 1);
    }
    /* Verify stats and clean destruction after concurrent misuse */
    slc_cq_stats_t st{};
    st.struct_size = static_cast<uint32_t>(sizeof(st));
    st.abi_version = SLC_ABI_VERSION_1_7;
    T17_CHECK(slc_cq_get_stats(cq, &st) == SLC_OK);
    T17_CHECK(st.posted_events == kTotal);
    T17_CHECK(st.popped_events == kTotal);
    T17_CHECK(st.active_bindings == 0u);
    T17_CHECK(slc_cq_destroy(cq) == SLC_OK);
}
#endif

} // namespace

int main() {
    test_monotonic_and_option_validation();
    test_timer_handle_callback_and_zero_alloc();
    test_timer_handle_cq_and_close();
    test_timer_arm_op_and_cancel();
    test_cq_stats_concurrent();
    test_engine_latency_hist();
    test_issue69_timer_destroy_during_callback_and_rearm();
#if defined(NDEBUG)
    test_issue69_cq_release_concurrent_drain_guard();
#endif
#if !defined(_WIN32)
    test_fork_poisoning();
#endif
    std::printf("[PASS] test_v09_sluice17_core\n");
    return 0;
}
