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

#if !defined(_WIN32)
#include <spawn.h>
#include <sys/wait.h>
#include <unistd.h>
extern char** environ;
#endif

extern "C" uint64_t sluice_test_malloc_calls() noexcept;
extern "C" uint64_t sluice_test_free_calls() noexcept;
extern "C" int sluice_test_alloc_interpose_active() noexcept;

#define V06_CHECK(cond)                                                          \
    do {                                                                         \
        if (!(cond)) {                                                           \
            std::fprintf(stderr, "V06 CHECK FAILED at %s:%d: %s\n",              \
                         __FILE__, __LINE__, #cond);                             \
            std::abort();                                                        \
        }                                                                        \
    } while (0)

#if defined(SLUICE_ENABLE_TEST_HOOKS)
#if defined(_WIN32)
#define SLUICE_TEST_HOOK_EXPORT __declspec(dllexport)
#else
#define SLUICE_TEST_HOOK_EXPORT __attribute__((visibility("default")))
#endif

namespace {
std::atomic<int>  g_fail_atfork{0};
std::atomic<bool> g_after_arm_armed{false};
std::atomic<int>  g_after_arm_hits{0};
std::atomic<slc_engine_t> g_after_arm_eng{nullptr};

std::atomic<bool> g_wait_enter_armed{false};
std::atomic<bool> g_wait_enter_hit{false};

std::atomic<bool> g_grp_between_armed{false};
std::atomic<slc_group_t> g_grp_between_target{nullptr};
std::atomic<int>  g_grp_between_checks{0};

std::atomic<bool> g_stats_mid_armed{false};
std::atomic<int>  g_stats_mid_calls{0};
std::atomic<bool> g_stats_mid_entered{false};
std::atomic<bool> g_stats_mid_release{false};

std::atomic<bool> g_wcm2_before_sink_armed{false};
std::atomic<bool> g_wcm2_before_sink_entered{false};
std::atomic<bool> g_wcm2_before_sink_release{false};
std::atomic<bool> g_wcm2_close_armed{false};
std::atomic<bool> g_wcm2_close_release{false};

std::atomic<bool> g_budget_pub_armed{false};
std::atomic<bool> g_budget_pub_entered{false};
std::atomic<bool> g_budget_pub_release{false};

std::atomic<bool> g_wm_pub_armed{false};
std::atomic<void*> g_wm_pub_target{nullptr};
std::atomic<bool> g_wm_pub_entered{false};
std::atomic<bool> g_wm_pub_release{false};
std::atomic<bool> g_wm_pub_no_block{false};

std::atomic<bool> g_drain_cache_probe_armed{false};
std::atomic<void*> g_drain_cache_probe_target{nullptr};
std::atomic<bool> g_drain_cache_trigger_cancel{false};
} // namespace

extern "C" SLUICE_TEST_HOOK_EXPORT int sluice_test_should_fail_atfork(void) {
    return g_fail_atfork.load(std::memory_order_acquire);
}

extern "C" SLUICE_TEST_HOOK_EXPORT void sluice_test_on_committer_after_arm_before_post(void) {
    if (!g_after_arm_armed.load(std::memory_order_acquire)) {
        return;
    }
    g_after_arm_hits.fetch_add(1, std::memory_order_acq_rel);
    slc_engine_t eng = g_after_arm_eng.load(std::memory_order_acquire);
    if (eng == nullptr) {
        return;
    }
    /* Natural deadlock-free witness (OrderedCommitterCore::mu_ < EngineCore::mu_):
     * poll slc_engine_track_op_begin until leaf-lock closing_==true returns ENGINE_CLOSING. */
    for (int i = 0; i < 20000; ++i) {
        const slc_err_t rc = slc_engine_track_op_begin(eng);
        if (rc == SLC_ERR_ENGINE_CLOSING) {
            break;
        }
        if (rc == SLC_OK) {
            (void)slc_engine_track_op_end(eng);
        }
        std::this_thread::sleep_for(std::chrono::microseconds(50));
    }
}

extern "C" SLUICE_TEST_HOOK_EXPORT void sluice_test_on_engine_close_before_broadcast(void) {
    if (!g_wcm2_close_armed.load(std::memory_order_acquire)) {
        return;
    }
    /* Engine atomic_closing_/closing_ are now true, BEFORE broadcast_closing_to_children()
     * reaches the committer. Release drain_ready() so its non-blocking sink returns BUSY and
     * MUST resample engine_->is_closing() on re-lock; hold broadcast until assertions finish. */
    g_wcm2_before_sink_release.store(true, std::memory_order_release);
    while (!g_wcm2_close_release.load(std::memory_order_acquire)) {
        std::this_thread::yield();
    }
}

extern "C" SLUICE_TEST_HOOK_EXPORT void sluice_test_on_committer_wait_enter(void) {
    if (g_wait_enter_armed.load(std::memory_order_acquire)) {
        g_wait_enter_hit.store(true, std::memory_order_release);
    }
}

extern "C" SLUICE_TEST_HOOK_EXPORT void sluice_test_on_gate_set_budget_after_publish(void) {
    if (g_budget_pub_armed.load(std::memory_order_acquire)) {
        g_budget_pub_entered.store(true, std::memory_order_release);
        while (!g_budget_pub_release.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
    }
}

extern "C" SLUICE_TEST_HOOK_EXPORT void sluice_test_on_group_finish_between_counters(void) {
    if (!g_grp_between_armed.load(std::memory_order_acquire)) {
        return;
    }
    slc_group_t grp = g_grp_between_target.load(std::memory_order_acquire);
    if (grp == nullptr) {
        return;
    }
    slc_group_stats_t st{};
    st.struct_size = static_cast<uint32_t>(sizeof(st));
    st.abi_version = SLC_GROUP_STATS_ABI_VERSION;
    if (slc_group_get_stats(grp, &st) == SLC_OK) {
        V06_CHECK(st.skipped_cancelled_tasks <= st.completed_tasks);
        g_grp_between_checks.fetch_add(1, std::memory_order_acq_rel);
    }
}

extern "C" SLUICE_TEST_HOOK_EXPORT void sluice_test_on_committer_drain_ready_before_sink(void) {
    if (g_wcm2_before_sink_armed.load(std::memory_order_acquire)) {
        g_wcm2_before_sink_entered.store(true, std::memory_order_release);
        while (!g_wcm2_before_sink_release.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
    }
}

extern "C" SLUICE_TEST_HOOK_EXPORT void sluice_test_on_gate_get_stats_mid_read(void) {
    if (!g_stats_mid_armed.load(std::memory_order_acquire)) {
        return;
    }
    const int n = g_stats_mid_calls.fetch_add(1, std::memory_order_acq_rel);
    if (n == 0) {
        g_stats_mid_entered.store(true, std::memory_order_release);
        while (!g_stats_mid_release.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
    }
}

extern "C" SLUICE_TEST_HOOK_EXPORT void sluice_test_on_group_cancel_watermark_published(void* grp, uint64_t /*wm*/) {
    if (!g_wm_pub_armed.load(std::memory_order_acquire)) {
        return;
    }
    if (grp != g_wm_pub_target.load(std::memory_order_acquire)) {
        return;
    }
    g_wm_pub_entered.store(true, std::memory_order_release);
    if (g_wm_pub_no_block.load(std::memory_order_acquire)) {
        return;
    }
    while (!g_wm_pub_release.load(std::memory_order_acquire)) {
        std::this_thread::yield();
    }
}

extern "C" SLUICE_TEST_HOOK_EXPORT void sluice_test_on_drain_before_op_check(void* grp, uint32_t ordinal) {
    if (g_drain_cache_probe_armed.load(std::memory_order_acquire) &&
        grp == g_drain_cache_probe_target.load(std::memory_order_acquire) &&
        ordinal == 0u) {
        /* F-4 eviction has already cached g3's uncancelled snapshot under drain_gen.
         * Trigger concurrent slc_group_request_cancel(g3, 0, TIMEOUT) and wait until its
         * watermark=0 is published BEFORE FIFO checks op_b(g3, ord=0). Single-drain_gen
         * cache reuse ignores the post-F4 watermark and grants op_b; a double-gen mutation
         * reloads watermark=0 and cancels op_b! */
        g_drain_cache_trigger_cancel.store(true, std::memory_order_release);
        while (!g_wm_pub_entered.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
        return;
    }
    if (g_wm_pub_armed.load(std::memory_order_acquire) &&
        grp == g_wm_pub_target.load(std::memory_order_acquire) &&
        ordinal == 0u) {
        /* F-4 eviction has already consumed g1's cancel snapshot for op1 (g1) and evicted op2 (g2)
         * while op1 was still queued; release canceller now so dispatch_op_batch acquires g1->mu_ deadlock-free. */
        g_wm_pub_release.store(true, std::memory_order_release);
    }
}
#endif /* SLUICE_ENABLE_TEST_HOOKS */

namespace {

slc_engine_t make_engine(uint32_t threads = 2u) {
    slc_engine_options_t eopts{};
    V06_CHECK(slc_engine_options_init(&eopts, sizeof(eopts)) == SLC_OK);
    eopts.compute_threads = threads;
    slc_engine_t eng = nullptr;
    V06_CHECK(slc_engine_create(&eopts, &eng) == SLC_OK);
    return eng;
}

struct Artifact {
    uint64_t ord = 0;
    uint32_t write_offset = 0;
    std::atomic<uint32_t>* destroy_count = nullptr;
};

void destroy_artifact_cb(void* p) {
    auto* a = static_cast<Artifact*>(p);
    if (a != nullptr) {
        const uint32_t flags = slc_thread_context_flags();
        V06_CHECK((flags & SLC_THREAD_CTX_IN_CALLBACK) != 0u);
        V06_CHECK((flags & SLC_THREAD_CTX_IN_COMMITTER_CB) != 0u);
        if (a->destroy_count != nullptr) {
            a->destroy_count->fetch_add(1u, std::memory_order_acq_rel);
        }
        delete a;
    }
}

/* ============================================================================
 * 1. C-1: OrderedCommitter create_ex, MANUAL_PULL, 4-state sink, D-M6, D-M2, D-B2
 * ============================================================================ */
void test_committer_manual_pull_and_4state() {
    slc_engine_t eng = make_engine(2u);

    slc_cq_options_t cq_opts{};
    V06_CHECK(slc_cq_options_init(&cq_opts, sizeof(cq_opts)) == SLC_OK);
    struct WakeCtx {
        std::atomic<uint32_t> hits{0};
        std::atomic<uint32_t> flags_seen{0};
    } wctx;
    cq_opts.wake_fn = [](void* raw) {
        auto* w = static_cast<WakeCtx*>(raw);
        w->flags_seen.store(slc_thread_context_flags(), std::memory_order_release);
        w->hits.fetch_add(1u, std::memory_order_acq_rel);
    };
    cq_opts.wake_ctx = &wctx;
    slc_cq_t cq = nullptr;
    V06_CHECK(slc_cq_create(&cq_opts, &cq) == SLC_OK);

    slc_cq_node_t ready_node{};
    slc_cq_node_t done_node{};
    slc_cq_node_t fence_node{};
    V06_CHECK(slc_cq_node_init(&ready_node, sizeof(ready_node)) == SLC_OK);
    V06_CHECK(slc_cq_node_init(&done_node, sizeof(done_node)) == SLC_OK);
    V06_CHECK(slc_cq_node_init(&fence_node, sizeof(fence_node)) == SLC_OK);

    struct SinkCtx {
        bool return_busy_once = true;
        std::vector<uint64_t> committed;
        std::vector<Artifact*> host_owned;
        uint32_t flags_seen = 0u;
    } sctx;

    slc_committer_options_t copts{};
    V06_CHECK(slc_committer_options_init(&copts, sizeof(copts)) == SLC_OK);
    copts.total_items = 0u; /* unbounded */
    copts.max_reorder_window = 3u;
    copts.drain_mode = SLC_COMMITTER_DRAIN_MANUAL_PULL;
    copts.sink_fn = [](uint64_t ord, void* art, void* ctx) -> slc_err_t {
        auto* s = static_cast<SinkCtx*>(ctx);
        auto* a = static_cast<Artifact*>(art);
        s->flags_seen = slc_thread_context_flags();
        if (ord == 0u && s->return_busy_once) {
            s->return_busy_once = false;
            a->write_offset = 64u; /* partial write persisted */
            return SLC_ERR_BUSY;
        }
        if (ord == 0u) {
            V06_CHECK(a->write_offset == 64u);
            s->committed.push_back(ord);
            return SLC_OK;
        }
        if (ord == 1u) {
            s->committed.push_back(ord);
            s->host_owned.push_back(a);
            return SLC_COMMIT_OWNERSHIP_TAKEN;
        }
        s->committed.push_back(ord);
        return SLC_OK;
    };
    copts.destroy_artifact = destroy_artifact_cb;
    copts.sink_ctx = &sctx;
    copts.ready_cq_or_null = cq;
    copts.ready_node_or_null = &ready_node;
    copts.ready_user_ctx = &sctx;
    copts.ready_user_tag = 0x1111u;

    slc_committer_t comm = nullptr;
    V06_CHECK(slc_committer_create_ex(eng, &copts, &comm) == SLC_OK);

    /* Child handle pin & ready_cq persistent binding */
    V06_CHECK(slc_engine_destroy(eng, 0u) == SLC_ERR_BUSY);
    V06_CHECK(slc_cq_destroy(cq) == SLC_ERR_BUSY);
    /* Aliasing ready_node_or_null in notify_on_done -> INVALID_ARG */
    V06_CHECK(slc_committer_notify_on_done(comm, cq, &ready_node, nullptr, 0u) == SLC_ERR_INVALID_ARG);
    V06_CHECK(slc_committer_notify_on_done(comm, cq, &done_node, &sctx, 0x2222u) == SLC_OK);

    std::atomic<uint32_t> dst_cnt{0};
    /* Out-of-order submit: 1, 2, then 0 (head) -> triggers READY edge */
    V06_CHECK(slc_committer_try_submit(comm, 1u, new Artifact{1u, 0u, &dst_cnt}) == SLC_OK);
    V06_CHECK(slc_committer_try_submit(comm, 2u, new Artifact{2u, 0u, &dst_cnt}) == SLC_OK);
    /* Window=3 full for ord 3 -> BUSY, 0 ownership transfer */
    Artifact* extra = new Artifact{3u, 0u, &dst_cnt};
    V06_CHECK(slc_committer_try_submit(comm, 3u, extra) == SLC_ERR_BUSY);
    delete extra;

    /* Invalid finish(2) when max_accepted_total==3 -> INVALID_ARG, 0 mutation */
    V06_CHECK(slc_committer_finish(comm, 2u) == SLC_ERR_INVALID_ARG);

    /* Submit head ord=0 -> emits READY */
    V06_CHECK(slc_committer_try_submit(comm, 0u, new Artifact{0u, 0u, &dst_cnt}) == SLC_OK);
    V06_CHECK((wctx.flags_seen.load(std::memory_order_acquire) &
               (SLC_THREAD_CTX_IN_CALLBACK | SLC_THREAD_CTX_IN_WAKE_FN)) ==
              (SLC_THREAD_CTX_IN_CALLBACK | SLC_THREAD_CTX_IN_WAKE_FN));

    slc_cq_event_t evs[4]{};
    uint32_t flags = 0u;
    size_t n = slc_cq_drain(cq, evs, 4u, &flags);
    V06_CHECK(n == 1u && evs[0].kind == SLC_CQ_EVENT_COMMITTER_READY && evs[0].user_tag == 0x1111u);

    /* D-M6: sink_fn returns BUSY -> slot retained, 0 destroy, NO READY re-armed! */
    uint32_t drained = 99u;
    V06_CHECK(slc_committer_drain_ready(comm, 2u, &drained) == SLC_ERR_BUSY);
    V06_CHECK(drained == 0u);
    V06_CHECK(dst_cnt.load(std::memory_order_acquire) == 0u);
    V06_CHECK((sctx.flags_seen & (SLC_THREAD_CTX_IN_CALLBACK | SLC_THREAD_CTX_IN_COMMITTER_CB)) ==
              (SLC_THREAD_CTX_IN_CALLBACK | SLC_THREAD_CTX_IN_COMMITTER_CB));
    n = slc_cq_drain(cq, evs, 4u, &flags);
    V06_CHECK(n == 0u); /* D-M6: confirmed NO READY re-armed after BUSY */

    /* Host re-calls drain_ready(1) after downstream writable: commits ord 0 (OK) & re-arms READY for ord 1 */
    V06_CHECK(slc_committer_drain_ready(comm, 1u, &drained) == SLC_OK);
    V06_CHECK(drained == 1u);
    V06_CHECK(dst_cnt.load(std::memory_order_acquire) == 1u);
    n = slc_cq_drain(cq, evs, 4u, &flags);
    V06_CHECK(n == 1u && evs[0].kind == SLC_CQ_EVENT_COMMITTER_READY);

    /* max_items=1 + OWNERSHIP_TAKEN on ord 1: *out_drained==1, 0 library destroy, re-arms READY for ord 2! */
    V06_CHECK(slc_committer_drain_ready(comm, 1u, &drained) == SLC_OK);
    V06_CHECK(drained == 1u);
    V06_CHECK(dst_cnt.load(std::memory_order_acquire) == 1u); /* ord 1 NOT destroyed by library */
    V06_CHECK(sctx.host_owned.size() == 1u && sctx.host_owned[0]->ord == 1u);
    n = slc_cq_drain(cq, evs, 4u, &flags);
    V06_CHECK(n == 1u && evs[0].kind == SLC_CQ_EVENT_COMMITTER_READY);

    /* Seal stream at 3, drain ord 2 -> DONE(SLC_OK) */
    V06_CHECK(slc_committer_finish(comm, 3u) == SLC_OK);
    V06_CHECK(slc_committer_finish(comm, 3u) == SLC_OK); /* idempotent */
    V06_CHECK(slc_committer_finish(comm, 4u) == SLC_ERR_INVALID_ARG);
    V06_CHECK(slc_committer_drain_ready(comm, 4u, &drained) == SLC_OK);
    V06_CHECK(drained == 1u);
    V06_CHECK(dst_cnt.load(std::memory_order_acquire) == 2u); /* ord 0 & 2 destroyed by library */

    /* Verify 56B stats */
    slc_committer_stats_t cs{};
    cs.struct_size = static_cast<uint32_t>(sizeof(cs));
    cs.abi_version = SLC_COMMITTER_STATS_ABI_VERSION;
    V06_CHECK(slc_committer_get_stats(comm, &cs) == SLC_OK);
    V06_CHECK(cs.abi_version == SLC_ABI_VERSION_1_5);
    V06_CHECK(cs.total_items_64 == 3u && cs.next_commit_ord_64 == 3u);
    V06_CHECK(cs.finished == 1u && cs.drain_mode == SLC_COMMITTER_DRAIN_MANUAL_PULL && cs.done == 1u);

    /* D-M2 Three-Lifetime Retirement: destroy committer -> post FIFO fence -> drain DONE & fence -> close -> destroy CQ */
    V06_CHECK(slc_committer_destroy(comm) == SLC_OK);
    V06_CHECK(slc_cq_destroy(cq) == SLC_ERR_BUSY); /* DONE event still queued -> bs_ != 0 -> BUSY */
    V06_CHECK(slc_cq_post(cq, &fence_node, nullptr, 0x3333u, SLC_OK) == SLC_OK);
    n = slc_cq_drain(cq, evs, 4u, &flags);
    V06_CHECK(n == 2u);
    V06_CHECK(evs[0].kind == SLC_CQ_EVENT_COMMITTER_DONE && evs[0].op_ec == SLC_OK && evs[0].user_tag == 0x2222u);
    V06_CHECK(evs[1].kind == SLC_CQ_EVENT_USER_NODE && evs[1].user_tag == 0x3333u);

    for (Artifact* a : sctx.host_owned) {
        delete a;
    }
    V06_CHECK(slc_cq_close(cq) == SLC_OK);
    V06_CHECK(slc_cq_destroy(cq) == SLC_OK);
    V06_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
}

/* ============================================================================
 * 2. D-B2: Two coexisting MANUAL_PULL committers closed simultaneously
 * ============================================================================ */
void test_two_manual_pull_committers_concurrent_close() {
    slc_engine_t eng = make_engine(2u);
    slc_cq_t cq = nullptr;
    V06_CHECK(slc_cq_create(nullptr, &cq) == SLC_OK);

    slc_cq_node_t done_n1{}, done_n2{};
    V06_CHECK(slc_cq_node_init(&done_n1, sizeof(done_n1)) == SLC_OK);
    V06_CHECK(slc_cq_node_init(&done_n2, sizeof(done_n2)) == SLC_OK);

    std::atomic<uint32_t> dst1{0}, dst2{0};
    slc_committer_options_t copts{};
    V06_CHECK(slc_committer_options_init(&copts, sizeof(copts)) == SLC_OK);
    copts.total_items = 0u;
    copts.max_reorder_window = 4u;
    copts.drain_mode = SLC_COMMITTER_DRAIN_MANUAL_PULL;
    copts.sink_fn = [](uint64_t, void*, void*) -> slc_err_t { return SLC_OK; };
    copts.destroy_artifact = destroy_artifact_cb;

    slc_committer_t c1 = nullptr, c2 = nullptr;
    V06_CHECK(slc_committer_create_ex(eng, &copts, &c1) == SLC_OK);
    V06_CHECK(slc_committer_create_ex(eng, &copts, &c2) == SLC_OK);
    V06_CHECK(slc_committer_notify_on_done(c1, cq, &done_n1, nullptr, 1u) == SLC_OK);
    V06_CHECK(slc_committer_notify_on_done(c2, cq, &done_n2, nullptr, 2u) == SLC_OK);

    V06_CHECK(slc_committer_try_submit(c1, 0u, new Artifact{0u, 0u, &dst1}) == SLC_OK);
    V06_CHECK(slc_committer_try_submit(c1, 1u, new Artifact{1u, 0u, &dst1}) == SLC_OK);
    V06_CHECK(slc_committer_try_submit(c2, 0u, new Artifact{0u, 0u, &dst2}) == SLC_OK);
    V06_CHECK(slc_committer_try_submit(c2, 2u, new Artifact{2u, 0u, &dst2}) == SLC_OK);

    /* Close engine: broadcast_closing_to_children MUST claim & clean BOTH committers! */
    V06_CHECK(slc_engine_request_close(eng) == SLC_OK);
    V06_CHECK(dst1.load(std::memory_order_acquire) == 2u);
    V06_CHECK(dst2.load(std::memory_order_acquire) == 2u);

    slc_cq_event_t evs[4]{};
    uint32_t flags = 0u;
    size_t n = slc_cq_drain(cq, evs, 4u, &flags);
    V06_CHECK(n == 2u);
    V06_CHECK(evs[0].kind == SLC_CQ_EVENT_COMMITTER_DONE && evs[0].op_ec == SLC_ERR_ENGINE_CLOSING);
    V06_CHECK(evs[1].kind == SLC_CQ_EVENT_COMMITTER_DONE && evs[1].op_ec == SLC_ERR_ENGINE_CLOSING);

    V06_CHECK(slc_committer_destroy(c1) == SLC_OK);
    V06_CHECK(slc_committer_destroy(c2) == SLC_OK);
    V06_CHECK(slc_cq_close(cq) == SLC_OK);
    V06_CHECK(slc_cq_destroy(cq) == SLC_OK);
    V06_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
}

/* ============================================================================
 * 3. Non-fork cached FORK_POISONED -> INTERNAL in try_submit; empty finish(0);
 *    ENGINE_P0 TAKEN normalized to INTERNAL; after_arm_before_post & wait_enter
 * ============================================================================ */
void test_committer_edge_cases_and_hooks() {
    slc_engine_t eng = make_engine(2u);
    slc_cq_t cq = nullptr;
    V06_CHECK(slc_cq_create(nullptr, &cq) == SLC_OK);

    /* 3a. Non-fork sink returning SLC_ERR_FORK_POISONED -> try_submit maps to INTERNAL */
    {
        slc_committer_options_t copts{};
        V06_CHECK(slc_committer_options_init(&copts, sizeof(copts)) == SLC_OK);
        copts.total_items = 0u;
        copts.max_reorder_window = 2u;
        copts.drain_mode = SLC_COMMITTER_DRAIN_MANUAL_PULL;
        copts.sink_fn = [](uint64_t, void*, void*) -> slc_err_t { return SLC_ERR_FORK_POISONED; };
        copts.destroy_artifact = destroy_artifact_cb;

        slc_committer_t comm = nullptr;
        V06_CHECK(slc_committer_create_ex(eng, &copts, &comm) == SLC_OK);
        slc_cq_node_t dn{};
        V06_CHECK(slc_cq_node_init(&dn, sizeof(dn)) == SLC_OK);
        V06_CHECK(slc_committer_notify_on_done(comm, cq, &dn, nullptr, 42u) == SLC_OK);

        std::atomic<uint32_t> dst{0};
        V06_CHECK(slc_committer_try_submit(comm, 0u, new Artifact{0u, 0u, &dst}) == SLC_OK);
        uint32_t dr = 0u;
        V06_CHECK(slc_committer_drain_ready(comm, 1u, &dr) == SLC_ERR_FORK_POISONED);
        V06_CHECK(dst.load(std::memory_order_acquire) == 1u);

        Artifact* b = new Artifact{1u, 0u, &dst};
        V06_CHECK(slc_committer_try_submit(comm, 1u, b) == SLC_ERR_INTERNAL);
        V06_CHECK(dst.load(std::memory_order_acquire) == 1u); /* b not owned by library */
        delete b;

        uint32_t eord = 99u;
        slc_err_t ecode = SLC_OK;
        V06_CHECK(slc_committer_wait_all(comm, &eord, &ecode) == SLC_ERR_FORK_POISONED);
        V06_CHECK(eord == 0u && ecode == SLC_ERR_FORK_POISONED);

        slc_cq_event_t ev{};
        V06_CHECK(slc_cq_drain(cq, &ev, 1u, nullptr) == 1u);
        V06_CHECK(ev.kind == SLC_CQ_EVENT_COMMITTER_DONE && ev.op_ec == SLC_ERR_FORK_POISONED);
        V06_CHECK(slc_committer_destroy(comm) == SLC_OK);
    }

    /* 3b. Empty unbounded stream finish(0) -> immediate DONE(SLC_OK) */
    {
        slc_committer_options_t copts{};
        V06_CHECK(slc_committer_options_init(&copts, sizeof(copts)) == SLC_OK);
        copts.total_items = 0u;
        copts.max_reorder_window = 2u;
        copts.drain_mode = SLC_COMMITTER_DRAIN_MANUAL_PULL;
        copts.sink_fn = [](uint64_t, void*, void*) -> slc_err_t { return SLC_OK; };

        slc_committer_t comm = nullptr;
        V06_CHECK(slc_committer_create_ex(eng, &copts, &comm) == SLC_OK);
        slc_cq_node_t dn{};
        V06_CHECK(slc_cq_node_init(&dn, sizeof(dn)) == SLC_OK);
        V06_CHECK(slc_committer_notify_on_done(comm, cq, &dn, nullptr, 99u) == SLC_OK);
        V06_CHECK(slc_committer_finish(comm, 0u) == SLC_OK);

        slc_cq_event_t ev{};
        V06_CHECK(slc_cq_drain(cq, &ev, 1u, nullptr) == 1u);
        V06_CHECK(ev.kind == SLC_CQ_EVENT_COMMITTER_DONE && ev.op_ec == SLC_OK);
        V06_CHECK(slc_committer_wait_all(comm, nullptr, nullptr) == SLC_OK);
        V06_CHECK(slc_committer_destroy(comm) == SLC_OK);

        /* WC-M3 regression: finish(0) with NO prior DONE subscription enters done;
         * subsequent slc_committer_notify_on_done() immediately enqueues COMMITTER_DONE. */
        slc_committer_t comm2 = nullptr;
        V06_CHECK(slc_committer_create_ex(eng, &copts, &comm2) == SLC_OK);
        V06_CHECK(slc_committer_finish(comm2, 0u) == SLC_OK);
        V06_CHECK(slc_cq_drain(cq, &ev, 1u, nullptr) == 0u);
        slc_committer_stats_t cst{};
        cst.struct_size = static_cast<uint32_t>(sizeof(cst));
        cst.abi_version = SLC_COMMITTER_STATS_ABI_VERSION;
        V06_CHECK(slc_committer_get_stats(comm2, &cst) == SLC_OK);
        V06_CHECK(cst.done == 1u && cst.finished == 1u);
        slc_cq_node_t dn2{};
        V06_CHECK(slc_cq_node_init(&dn2, sizeof(dn2)) == SLC_OK);
        V06_CHECK(slc_committer_notify_on_done(comm2, cq, &dn2, nullptr, 100u) == SLC_OK);
        V06_CHECK(slc_cq_drain(cq, &ev, 1u, nullptr) == 1u);
        V06_CHECK(ev.kind == SLC_CQ_EVENT_COMMITTER_DONE && ev.op_ec == SLC_OK && ev.user_tag == 100u);
        V06_CHECK(slc_committer_destroy(comm2) == SLC_OK);
    }

    /* 3b2. R2-B1 / WC-M2 regression: pure non-blocking sink_fn returns BUSY immediately;
     *      under test hooks, deterministically pin the exact window where engine closing_ is set
     *      and broadcast_closing_to_children() has NOT yet reached committer. */
    {
        slc_engine_t eng_c = make_engine(1u);
        slc_cq_t cq_c = nullptr;
        V06_CHECK(slc_cq_create(nullptr, &cq_c) == SLC_OK);

        slc_committer_options_t copts{};
        V06_CHECK(slc_committer_options_init(&copts, sizeof(copts)) == SLC_OK);
        copts.total_items = 0u;
        copts.max_reorder_window = 2u;
        copts.drain_mode = SLC_COMMITTER_DRAIN_MANUAL_PULL;
        /* Strictly non-blocking L0 sink_fn (Universal Non-Blocking Callback Law). */
        copts.sink_fn = [](uint64_t, void*, void*) -> slc_err_t { return SLC_ERR_BUSY; };
        copts.sink_ctx = nullptr;
        copts.destroy_artifact = destroy_artifact_cb;

        slc_committer_t comm_c = nullptr;
        V06_CHECK(slc_committer_create_ex(eng_c, &copts, &comm_c) == SLC_OK);
        slc_cq_node_t dn_c{};
        V06_CHECK(slc_cq_node_init(&dn_c, sizeof(dn_c)) == SLC_OK);
        V06_CHECK(slc_committer_notify_on_done(comm_c, cq_c, &dn_c, nullptr, 303u) == SLC_OK);

        std::atomic<uint32_t> dst_c{0};
        V06_CHECK(slc_committer_try_submit(comm_c, 0u, new Artifact{0u, 0u, &dst_c}) == SLC_OK);

#if defined(SLUICE_ENABLE_TEST_HOOKS)
        g_wcm2_before_sink_entered.store(false, std::memory_order_release);
        g_wcm2_before_sink_release.store(false, std::memory_order_release);
        g_wcm2_close_release.store(false, std::memory_order_release);
        g_wcm2_before_sink_armed.store(true, std::memory_order_release);
        g_wcm2_close_armed.store(true, std::memory_order_release);

        std::thread closer([eng_c]() {
            while (!g_wcm2_before_sink_entered.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            V06_CHECK(slc_engine_request_close(eng_c) == SLC_OK);
        });

        uint32_t drained_c = 99u;
        const slc_err_t drc = slc_committer_drain_ready(comm_c, 1u, &drained_c);
        /* Assert BEFORE releasing broadcast: without engine_->is_closing() resampling on re-lock,
         * committer->closing_ is still false here and drain_ready() would return SLC_ERR_BUSY! */
        V06_CHECK(drc == SLC_ERR_ENGINE_CLOSING);
        V06_CHECK(drained_c == 0u);
        V06_CHECK(dst_c.load(std::memory_order_acquire) == 1u);

        slc_cq_event_t ev_c{};
        V06_CHECK(slc_cq_drain(cq_c, &ev_c, 1u, nullptr) == 1u);
        V06_CHECK(ev_c.kind == SLC_CQ_EVENT_COMMITTER_DONE &&
                  ev_c.op_ec == SLC_ERR_ENGINE_CLOSING &&
                  ev_c.user_tag == 303u);

        g_wcm2_close_release.store(true, std::memory_order_release);
        closer.join();
        g_wcm2_before_sink_armed.store(false, std::memory_order_release);
        g_wcm2_close_armed.store(false, std::memory_order_release);

        /* Broadcast completion must NOT emit a duplicate COMMITTER_DONE event. */
        slc_cq_event_t ev_extra{};
        V06_CHECK(slc_cq_drain(cq_c, &ev_extra, 1u, nullptr) == 0u);
#else
        uint32_t drained_c = 99u;
        V06_CHECK(slc_committer_drain_ready(comm_c, 1u, &drained_c) == SLC_ERR_BUSY);
        V06_CHECK(drained_c == 0u && dst_c.load(std::memory_order_acquire) == 0u);
        V06_CHECK(slc_engine_request_close(eng_c) == SLC_OK);
        V06_CHECK(slc_committer_drain_ready(comm_c, 1u, &drained_c) == SLC_ERR_ENGINE_CLOSING);
        V06_CHECK(drained_c == 0u && dst_c.load(std::memory_order_acquire) == 1u);

        slc_cq_event_t ev_c{};
        V06_CHECK(slc_cq_drain(cq_c, &ev_c, 1u, nullptr) == 1u);
        V06_CHECK(ev_c.kind == SLC_CQ_EVENT_COMMITTER_DONE &&
                  ev_c.op_ec == SLC_ERR_ENGINE_CLOSING &&
                  ev_c.user_tag == 303u);
#endif

        V06_CHECK(slc_committer_destroy(comm_c) == SLC_OK);
        V06_CHECK(slc_cq_close(cq_c) == SLC_OK);
        V06_CHECK(slc_cq_destroy(cq_c) == SLC_OK);
        V06_CHECK(slc_engine_destroy(eng_c, 5000u) == SLC_OK);
    }

    /* 3c. ENGINE_P0 sink returning OWNERSHIP_TAKEN normalized to INTERNAL & destroys artifact */
    {
        std::atomic<uint32_t> dst{0};
        slc_committer_options_t copts{};
        V06_CHECK(slc_committer_options_init(&copts, sizeof(copts)) == SLC_OK);
        copts.total_items = 1u;
        copts.max_reorder_window = 1u;
        copts.drain_mode = SLC_COMMITTER_DRAIN_ENGINE_P0;
        copts.sink_fn = [](uint64_t, void*, void*) -> slc_err_t { return SLC_COMMIT_OWNERSHIP_TAKEN; };
        copts.destroy_artifact = destroy_artifact_cb;

        slc_committer_t comm = nullptr;
        V06_CHECK(slc_committer_create_ex(eng, &copts, &comm) == SLC_OK);
        V06_CHECK(slc_committer_try_submit(comm, 0u, new Artifact{0u, 0u, &dst}) == SLC_OK);
        slc_err_t ecode = SLC_OK;
        V06_CHECK(slc_committer_wait_all(comm, nullptr, &ecode) == SLC_ERR_INTERNAL);
        V06_CHECK(ecode == SLC_ERR_INTERNAL);
        V06_CHECK(dst.load(std::memory_order_acquire) == 1u);
        V06_CHECK(slc_committer_destroy(comm) == SLC_OK);
    }

    /* 3d. Single-worker engine MANUAL_PULL full-window blocking submit -> WOULD_DEADLOCK */
    {
        slc_engine_t eng1 = make_engine(1u);
        slc_committer_options_t copts{};
        V06_CHECK(slc_committer_options_init(&copts, sizeof(copts)) == SLC_OK);
        copts.total_items = 0u;
        copts.max_reorder_window = 1u;
        copts.drain_mode = SLC_COMMITTER_DRAIN_MANUAL_PULL;
        copts.sink_fn = [](uint64_t, void*, void*) -> slc_err_t { return SLC_OK; };
        slc_committer_t comm = nullptr;
        V06_CHECK(slc_committer_create_ex(eng1, &copts, &comm) == SLC_OK);
        V06_CHECK(slc_committer_try_submit(comm, 0u, nullptr) == SLC_OK);

        struct WorkerCtx {
            slc_committer_t comm;
            std::atomic<slc_err_t> rc{SLC_OK};
            std::atomic<bool> done{false};
        } wctx{comm, {SLC_OK}, {false}};

        V06_CHECK(slc_engine_post(
                      eng1, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST,
                      [](uint32_t, void*, void* raw) {
                          auto* w = static_cast<WorkerCtx*>(raw);
                          w->rc.store(slc_committer_submit(w->comm, 1u, nullptr),
                                      std::memory_order_release);
                          w->done.store(true, std::memory_order_release);
                      },
                      &wctx, nullptr) == SLC_OK);
        while (!wctx.done.load(std::memory_order_acquire)) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        V06_CHECK(wctx.rc.load(std::memory_order_acquire) == SLC_ERR_WOULD_DEADLOCK);
        V06_CHECK(slc_committer_destroy(comm) == SLC_OK);
        V06_CHECK(slc_engine_destroy(eng1, 5000u) == SLC_OK);
    }

#if defined(SLUICE_ENABLE_TEST_HOOKS)
    /* 3e. after_arm_before_post natural deadlock-free leaf-lock reset witness */
    {
        slc_engine_t eng2 = make_engine(2u);
        std::atomic<uint32_t> dst{0};
        slc_committer_options_t copts{};
        V06_CHECK(slc_committer_options_init(&copts, sizeof(copts)) == SLC_OK);
        copts.total_items = 0u;
        copts.max_reorder_window = 2u;
        copts.drain_mode = SLC_COMMITTER_DRAIN_ENGINE_P0;
        copts.sink_fn = [](uint64_t, void*, void*) -> slc_err_t { return SLC_OK; };
        copts.destroy_artifact = destroy_artifact_cb;

        slc_committer_t comm = nullptr;
        V06_CHECK(slc_committer_create_ex(eng2, &copts, &comm) == SLC_OK);
        V06_CHECK(slc_committer_try_submit(comm, 1u, new Artifact{1u, 0u, &dst}) == SLC_OK);

        g_after_arm_hits.store(0, std::memory_order_release);
        g_after_arm_eng.store(eng2, std::memory_order_release);
        g_after_arm_armed.store(true, std::memory_order_release);

        std::thread closer([eng2]() {
            while (g_after_arm_hits.load(std::memory_order_acquire) == 0) {
                std::this_thread::yield();
            }
            V06_CHECK(slc_engine_request_close(eng2) == SLC_OK);
        });

        Artifact* a0 = new Artifact{0u, 0u, &dst};
        const slc_err_t rc = slc_committer_try_submit(comm, 0u, a0);
        g_after_arm_armed.store(false, std::memory_order_release);
        closer.join();

        V06_CHECK(g_after_arm_hits.load(std::memory_order_acquire) == 1);
        V06_CHECK(rc == SLC_ERR_ENGINE_CLOSING);
        delete a0;
        V06_CHECK(dst.load(std::memory_order_acquire) == 1u); /* a1 destroyed once, a0 0 times by lib */
        V06_CHECK(slc_committer_destroy(comm) == SLC_OK);
        V06_CHECK(slc_engine_destroy(eng2, 5000u) == SLC_OK);
    }

    /* 3f. wait_all() sleeps then finish(0) wakes it immediately */
    {
        slc_committer_options_t copts{};
        V06_CHECK(slc_committer_options_init(&copts, sizeof(copts)) == SLC_OK);
        copts.total_items = 0u;
        copts.max_reorder_window = 1u;
        copts.drain_mode = SLC_COMMITTER_DRAIN_MANUAL_PULL;
        copts.sink_fn = [](uint64_t, void*, void*) -> slc_err_t { return SLC_OK; };

        slc_committer_t comm = nullptr;
        V06_CHECK(slc_committer_create_ex(eng, &copts, &comm) == SLC_OK);
        g_wait_enter_hit.store(false, std::memory_order_release);
        g_wait_enter_armed.store(true, std::memory_order_release);

        std::atomic<slc_err_t> wrc{SLC_ERR_INTERNAL};
        std::thread waiter([comm, &wrc]() {
            wrc.store(slc_committer_wait_all(comm, nullptr, nullptr), std::memory_order_release);
        });
        while (!g_wait_enter_hit.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
        g_wait_enter_armed.store(false, std::memory_order_release);
        V06_CHECK(slc_committer_finish(comm, 0u) == SLC_OK);
        waiter.join();
        V06_CHECK(wrc.load(std::memory_order_acquire) == SLC_OK);
        V06_CHECK(slc_committer_destroy(comm) == SLC_OK);
    }
#endif

    V06_CHECK(slc_cq_close(cq) == SLC_OK);
    V06_CHECK(slc_cq_destroy(cq) == SLC_OK);
    V06_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
}

/* ============================================================================
 * 4. C-2 try_resize_lease (F-3) & C-4A set_budget (F-4, D-B3, D-B5, D-M8, D-M7)
 * ============================================================================ */
void test_gate_resize_and_budget() {
    slc_engine_t eng = make_engine(2u);

    /* 4a. try_resize_lease: FAST<->SLOW, SLC_LANE_KEEP, FIFO, reserve, OVER_BUDGET */
    {
        slc_gate_t gate = nullptr;
        V06_CHECK(slc_gate_create(eng, 100, 30, false, &gate) == SLC_OK);
        slc_lease_token_t l1 = 0u;
        V06_CHECK(slc_gate_try_acquire(gate, nullptr, 0u, SLC_LANE_FAST, 40, &l1) == SLC_OK);
        /* Idempotent & SLC_LANE_KEEP grow */
        V06_CHECK(slc_gate_try_resize_lease(gate, l1, SLC_LANE_KEEP, 40) == SLC_OK);
        V06_CHECK(slc_gate_try_resize_lease(gate, l1, SLC_LANE_KEEP, 60) == SLC_OK);
        /* OVER_BUDGET never silently clamps */
        V06_CHECK(slc_gate_try_resize_lease(gate, l1, SLC_LANE_KEEP, 101) == SLC_ERR_OVER_BUDGET);
        /* FAST(60) -> SLOW(60) fits within slow_limit = 70 */
        V06_CHECK(slc_gate_try_resize_lease(gate, l1, SLC_LANE_SLOW, 60) == SLC_OK);
        /* SLOW(60) -> SLOW(80) blocked by fast_reserve? Wait: sole giant-slow exemption applies when fast_q_ empty! */
        V06_CHECK(slc_gate_try_resize_lease(gate, l1, SLC_LANE_SLOW, 80) == SLC_OK);
        /* Add a second FAST lease(10): now not sole -> SLOW(80)->SLOW(90) blocked by fast_reserve */
        slc_lease_token_t l2 = 0u;
        V06_CHECK(slc_gate_try_acquire(gate, nullptr, 1u, SLC_LANE_FAST, 10, &l2) == SLC_OK);
        V06_CHECK(slc_gate_try_resize_lease(gate, l1, SLC_LANE_SLOW, 85) == SLC_ERR_BUSY);
        /* SLOW(80) -> FAST(80) succeeds (pure release of slow quota) */
        V06_CHECK(slc_gate_try_resize_lease(gate, l1, SLC_LANE_FAST, 80) == SLC_OK);
        V06_CHECK(slc_gate_release(gate, l2) == SLC_OK);
        V06_CHECK(slc_gate_release(gate, l1) == SLC_OK);
        V06_CHECK(slc_gate_destroy(gate) == SLC_OK);
    }

    /* 4b. D-B3: set_budget shrink evicts oversized head and unblocks smaller queued op WITHOUT release!
     *     Also verifies total_cancellations == 0 for pure OVER_BUDGET eviction. */
    {
        slc_gate_t gate = nullptr;
        V06_CHECK(slc_gate_create(eng, 100, 20, false, &gate) == SLC_OK);
        slc_lease_token_t holder = 0u;
        V06_CHECK(slc_gate_try_acquire(gate, nullptr, 0u, SLC_LANE_FAST, 20, &holder) == SLC_OK);

        struct OpRes {
            std::atomic<bool> done{false};
            slc_err_t ec = SLC_ERR_INTERNAL;
            slc_lease_token_t tok = 0u;
        } r1, r2;
        auto cb = [](void* raw, slc_err_t ec, slc_lease_token_t tok) {
            auto* r = static_cast<OpRes*>(raw);
            r->ec = ec;
            r->tok = tok;
            r->done.store(true, std::memory_order_release);
        };
        slc_op_storage_t st1{}, st2{};
        slc_lease_token_t l_ok1 = 0u, l_ok2 = 0u;
        slc_op_t op1 = nullptr, op2 = nullptr;
        /* Queue oversized head (90B) and smaller successor (30B) */
        V06_CHECK(slc_gate_acquire_async(gate, nullptr, 1u, SLC_LANE_FAST, 90, &st1, cb, &r1, &l_ok1, &op1) == SLC_PENDING);
        V06_CHECK(slc_gate_acquire_async(gate, nullptr, 2u, SLC_LANE_FAST, 30, &st2, cb, &r2, &l_ok2, &op2) == SLC_PENDING);

        /* Shrink budget 100 -> 60: evicts op1 (90 > 60) with OVER_BUDGET and immediately grants op2 (20+30<=60)! */
        V06_CHECK(slc_gate_set_budget(gate, 60, 10) == SLC_OK);
        V06_CHECK(r1.done.load(std::memory_order_acquire) && r1.ec == SLC_ERR_OVER_BUDGET && r1.tok == 0u);
        V06_CHECK(r2.done.load(std::memory_order_acquire) && r2.ec == SLC_OK && r2.tok != 0u);

        slc_gate_stats_t gs{};
        gs.struct_size = static_cast<uint32_t>(sizeof(gs));
        gs.abi_version = SLC_GATE_STATS_ABI_VERSION;
        V06_CHECK(slc_gate_get_stats(gate, &gs) == SLC_OK);
        V06_CHECK(gs.total_cancellations == 0u); /* Pure OVER_BUDGET eviction does NOT inflate total_cancellations */
        V06_CHECK(gs.queued_fast == 0u && gs.queued_bytes == 0);

        V06_CHECK(slc_gate_release(gate, r2.tok) == SLC_OK);
        V06_CHECK(slc_gate_release(gate, holder) == SLC_OK);
        V06_CHECK(slc_gate_destroy(gate) == SLC_OK);
    }

    /* 4c. clamp_oversized=true shrink clamps queued eff_bytes & queued_bytes */
    {
        slc_gate_t gate = nullptr;
        V06_CHECK(slc_gate_create(eng, 100, 20, true, &gate) == SLC_OK);
        slc_lease_token_t holder = 0u;
        V06_CHECK(slc_gate_try_acquire(gate, nullptr, 0u, SLC_LANE_FAST, 100, &holder) == SLC_OK);

        struct OpRes {
            std::atomic<bool> done{false};
            slc_err_t ec = SLC_ERR_INTERNAL;
            slc_lease_token_t tok = 0u;
        } r1;
        auto cb = [](void* raw, slc_err_t ec, slc_lease_token_t tok) {
            auto* r = static_cast<OpRes*>(raw);
            r->ec = ec;
            r->tok = tok;
            r->done.store(true, std::memory_order_release);
        };
        slc_op_storage_t st1{};
        slc_lease_token_t l_ok1 = 0u;
        slc_op_t op1 = nullptr;
        V06_CHECK(slc_gate_acquire_async(gate, nullptr, 1u, SLC_LANE_FAST, 90, &st1, cb, &r1, &l_ok1, &op1) == SLC_PENDING);
        V06_CHECK(slc_gate_set_budget(gate, 50, 10) == SLC_OK);
        V06_CHECK(!r1.done.load(std::memory_order_acquire));

        slc_gate_stats_t gs{};
        gs.struct_size = static_cast<uint32_t>(sizeof(gs));
        gs.abi_version = SLC_GATE_STATS_ABI_VERSION;
        V06_CHECK(slc_gate_get_stats(gate, &gs) == SLC_OK);
        V06_CHECK(gs.queued_bytes == 50);

        V06_CHECK(slc_gate_release(gate, holder) == SLC_OK);
        V06_CHECK(r1.done.load(std::memory_order_acquire) && r1.ec == SLC_OK && r1.tok != 0u);
        V06_CHECK(slc_gate_release(gate, r1.tok) == SLC_OK);
        V06_CHECK(slc_gate_destroy(gate) == SLC_OK);
    }

    /* 4d. WC-M6 & WC-M7 (D-B5 & D-M8): 3-pair {(2,1),(5,4),(9,7)} double-buffered lock-free get_stats()
     *     + deterministic mid-read cross-generation retry & publish-before-unlock expand consistency */
    {
        slc_gate_options_t gopts{};
        V06_CHECK(slc_gate_options_init(&gopts, sizeof(gopts)) == SLC_OK);
        gopts.total_bytes = 2;
        gopts.fast_reserve_bytes = 1;
        gopts.clamp_oversized = 0u;
        gopts.prealloc_lease_slots = 4u;
        slc_gate_t gate = nullptr;
        V06_CHECK(slc_gate_create_ex(eng, &gopts, &gate) == SLC_OK);
        std::atomic<bool> stop{false};
        std::atomic<uint64_t> reader_samples{0};
        std::atomic<uint64_t> reader_non_init_samples{0};

        std::thread writer([gate, &stop, &reader_samples, &reader_non_init_samples]() {
            while (reader_samples.load(std::memory_order_acquire) == 0u) {
                std::this_thread::yield();
            }
            /* P1-F3: Guarantee reader observes at least one non-initial pair outside any lock before racing. */
            V06_CHECK(slc_gate_set_budget(gate, 5, 4) == SLC_OK);
            while (reader_non_init_samples.load(std::memory_order_acquire) == 0u) {
                std::this_thread::yield();
            }
            for (int i = 0; i < 3000; ++i) {
                V06_CHECK(slc_gate_set_budget(gate, 5, 4) == SLC_OK);
                V06_CHECK(slc_gate_set_budget(gate, 9, 7) == SLC_OK);
                V06_CHECK(slc_gate_set_budget(gate, 2, 1) == SLC_OK);
            }
            stop.store(true, std::memory_order_release);
        });

        std::thread reader([gate, &stop, &reader_samples, &reader_non_init_samples]() {
            while (!stop.load(std::memory_order_acquire)) {
                slc_gate_stats_t gs{};
                gs.struct_size = static_cast<uint32_t>(sizeof(gs));
                gs.abi_version = SLC_GATE_STATS_ABI_VERSION;
                V06_CHECK(slc_gate_get_stats(gate, &gs) == SLC_OK);
                V06_CHECK(gs.fast_reserve_bytes >= 0 && gs.fast_reserve_bytes <= gs.total_bytes);
                const bool pair_ok =
                    (gs.total_bytes == 2 && gs.fast_reserve_bytes == 1) ||
                    (gs.total_bytes == 5 && gs.fast_reserve_bytes == 4) ||
                    (gs.total_bytes == 9 && gs.fast_reserve_bytes == 7);
                V06_CHECK(pair_ok);
                if (!(gs.total_bytes == 2 && gs.fast_reserve_bytes == 1)) {
                    reader_non_init_samples.fetch_add(1u, std::memory_order_release);
                }
                reader_samples.fetch_add(1u, std::memory_order_release);
            }
        });

        writer.join();
        reader.join();
        V06_CHECK(reader_samples.load(std::memory_order_acquire) > 1u);
        V06_CHECK(reader_non_init_samples.load(std::memory_order_acquire) > 0u);

        /* R2-M4: Monotonic expand publish-order race (stat_total_bytes_ MUST be release-published
         * BEFORE stat_budget_ver_): reader observing total_bytes=T must never get OVER_BUDGET on try_acquire(T). */
        {
            V06_CHECK(slc_gate_set_budget(gate, 2, 1) == SLC_OK);
            slc_lease_token_t pre_tok = 0u;
            V06_CHECK(slc_gate_try_acquire(gate, nullptr, 0u, SLC_LANE_FAST, 100, &pre_tok) == SLC_ERR_OVER_BUDGET);
            V06_CHECK(pre_tok == 0u);

            std::atomic<bool> mono_stop{false};
            std::atomic<uint64_t> mono_samples{0};
            std::atomic<uint64_t> mono_expanded_samples{0};
            std::thread mono_writer([gate, &mono_stop, &mono_samples, &mono_expanded_samples]() {
                while (mono_samples.load(std::memory_order_acquire) == 0u) {
                    std::this_thread::yield();
                }
                /* P1-F3: Expand to 3 and wait outside locks until reader checks try_acquire(T) for T > 2. */
                V06_CHECK(slc_gate_set_budget(gate, 3, 1) == SLC_OK);
                while (mono_expanded_samples.load(std::memory_order_acquire) == 0u) {
                    std::this_thread::yield();
                }
                for (int64_t b = 4; b <= 502; ++b) {
                    V06_CHECK(slc_gate_set_budget(gate, b, 1) == SLC_OK);
                }
                mono_stop.store(true, std::memory_order_release);
            });
            std::thread mono_reader([gate, &mono_stop, &mono_samples, &mono_expanded_samples]() {
                while (!mono_stop.load(std::memory_order_acquire)) {
                    slc_gate_stats_t gs{};
                    gs.struct_size = static_cast<uint32_t>(sizeof(gs));
                    gs.abi_version = SLC_GATE_STATS_ABI_VERSION;
                    V06_CHECK(slc_gate_get_stats(gate, &gs) == SLC_OK);
                    slc_lease_token_t tok = 0u;
                    const slc_err_t rc = slc_gate_try_acquire(
                        gate, nullptr, 0u, SLC_LANE_FAST, gs.total_bytes, &tok);
                    V06_CHECK(rc != SLC_ERR_OVER_BUDGET);
                    if (rc == SLC_OK) {
                        V06_CHECK(tok != 0u);
                        V06_CHECK(slc_gate_release(gate, tok) == SLC_OK);
                    } else {
                        V06_CHECK(rc == SLC_ERR_BUSY && tok == 0u);
                    }
                    if (gs.total_bytes > 2) {
                        mono_expanded_samples.fetch_add(1u, std::memory_order_release);
                    }
                    mono_samples.fetch_add(1u, std::memory_order_release);
                }
            });
            mono_writer.join();
            mono_reader.join();
            V06_CHECK(mono_samples.load(std::memory_order_acquire) > 1u);
            V06_CHECK(mono_expanded_samples.load(std::memory_order_acquire) > 0u);
        }

#if defined(SLUICE_ENABLE_TEST_HOOKS)
        /* WC-M6 deterministic hook: pause get_stats() after loading total=2 from slot0,
         * advance writer (2,1)->(5,4)->(9,7) overwriting slot0, then resume reader.
         * Without v2 recheck this would return torn (2,7); with v2 recheck it retries -> (9,7). */
        V06_CHECK(slc_gate_set_budget(gate, 2, 1) == SLC_OK);
        g_stats_mid_calls.store(0, std::memory_order_release);
        g_stats_mid_entered.store(false, std::memory_order_release);
        g_stats_mid_release.store(false, std::memory_order_release);
        g_stats_mid_armed.store(true, std::memory_order_release);

        slc_gate_stats_t gs_det{};
        gs_det.struct_size = static_cast<uint32_t>(sizeof(gs_det));
        gs_det.abi_version = SLC_GATE_STATS_ABI_VERSION;
        std::thread det_reader([gate, &gs_det]() {
            V06_CHECK(slc_gate_get_stats(gate, &gs_det) == SLC_OK);
        });
        while (!g_stats_mid_entered.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
        V06_CHECK(slc_gate_set_budget(gate, 5, 4) == SLC_OK);
        V06_CHECK(slc_gate_set_budget(gate, 9, 7) == SLC_OK);
        g_stats_mid_release.store(true, std::memory_order_release);
        det_reader.join();
        g_stats_mid_armed.store(false, std::memory_order_release);
        V06_CHECK(g_stats_mid_calls.load(std::memory_order_acquire) >= 2);
        V06_CHECK(gs_det.total_bytes == 9 && gs_det.fast_reserve_bytes == 7);

        /* WC-M7 deterministic D-M8 hook: first verify old budget (2,1) rejects 100 with OVER_BUDGET,
         * then pause writer after stat_budget_ver_ publish while still holding mu_; observe
         * total_bytes==100 via get_stats(), then immediately call try_acquire(100) and verify
         * it never spuriously returns OVER_BUDGET. */
        V06_CHECK(slc_gate_set_budget(gate, 2, 1) == SLC_OK);
        {
            slc_lease_token_t old_tok = 0u;
            V06_CHECK(slc_gate_try_acquire(gate, nullptr, 0u, SLC_LANE_FAST, 100, &old_tok) == SLC_ERR_OVER_BUDGET);
            V06_CHECK(old_tok == 0u);
        }
        g_budget_pub_entered.store(false, std::memory_order_release);
        g_budget_pub_release.store(false, std::memory_order_release);
        g_budget_pub_armed.store(true, std::memory_order_release);

        std::thread det_writer([gate]() {
            V06_CHECK(slc_gate_set_budget(gate, 100, 10) == SLC_OK);
        });
        while (!g_budget_pub_entered.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
        slc_gate_stats_t gs_pub{};
        gs_pub.struct_size = static_cast<uint32_t>(sizeof(gs_pub));
        gs_pub.abi_version = SLC_GATE_STATS_ABI_VERSION;
        V06_CHECK(slc_gate_get_stats(gate, &gs_pub) == SLC_OK);
        V06_CHECK(gs_pub.total_bytes == 100 && gs_pub.fast_reserve_bytes == 10);

        /* While det_writer is still paused holding mu_, try_acquire(100) MUST pass the
         * lock-free early-reject check (stat_total_bytes_ == 100) and hit mu_.try_lock()
         * returning SLC_ERR_BUSY — NEVER a spurious SLC_ERR_OVER_BUDGET! */
        slc_lease_token_t acq_tok = 0u;
        const slc_err_t mid_rc = slc_gate_try_acquire(gate, nullptr, 0u, SLC_LANE_FAST, 100, &acq_tok);
        V06_CHECK(mid_rc == SLC_ERR_BUSY && acq_tok == 0u);

        g_budget_pub_release.store(true, std::memory_order_release);
        det_writer.join();
        g_budget_pub_armed.store(false, std::memory_order_release);

        /* Once writer unlocks mu_, try_acquire(100) succeeds immediately. */
        const slc_err_t acq_rc = slc_gate_try_acquire(gate, nullptr, 0u, SLC_LANE_FAST, 100, &acq_tok);
        V06_CHECK(acq_rc == SLC_OK && acq_tok != 0u);
        V06_CHECK(slc_gate_release(gate, acq_tok) == SLC_OK);
#else
        /* P1-F2 / D-M8 non-hook fallback: Restore (2, 1) after mono_writer expanded to 502,
         * verify 100 is rejected with OVER_BUDGET, then expand 2 -> 100 and acquire/release. */
        V06_CHECK(slc_gate_set_budget(gate, 2, 1) == SLC_OK);
        {
            slc_lease_token_t old_tok = 0u;
            V06_CHECK(slc_gate_try_acquire(gate, nullptr, 0u, SLC_LANE_FAST, 100, &old_tok) == SLC_ERR_OVER_BUDGET);
            V06_CHECK(old_tok == 0u);
        }
        V06_CHECK(slc_gate_set_budget(gate, 100, 10) == SLC_OK);
        slc_gate_stats_t gs{};
        gs.struct_size = static_cast<uint32_t>(sizeof(gs));
        gs.abi_version = SLC_GATE_STATS_ABI_VERSION;
        V06_CHECK(slc_gate_get_stats(gate, &gs) == SLC_OK);
        V06_CHECK(gs.total_bytes == 100);
        slc_lease_token_t l = 0u;
        V06_CHECK(slc_gate_try_acquire(gate, nullptr, 0u, SLC_LANE_FAST, 100, &l) == SLC_OK);
        V06_CHECK(slc_gate_release(gate, l) == SLC_OK);
#endif
        V06_CHECK(slc_gate_destroy(gate) == SLC_OK);
    }

    /* 4e. WC-M8 (D-M7): Dual-group cancel snapshot isolation during single F-4 shrink drain */
    {
        slc_gate_t gate = nullptr;
        V06_CHECK(slc_gate_create(eng, 100, 10, false, &gate) == SLC_OK);
        slc_group_t g1 = nullptr, g2 = nullptr;
        V06_CHECK(slc_group_create(eng, SLC_LANE_FAST, 0u, &g1) == SLC_OK);
        V06_CHECK(slc_group_create(eng, SLC_LANE_FAST, 0u, &g2) == SLC_OK);

        slc_lease_token_t holder = 0u;
        V06_CHECK(slc_gate_try_acquire(gate, nullptr, 0u, SLC_LANE_FAST, 50, &holder) == SLC_OK);

        struct OpRes {
            std::atomic<bool> done{false};
            slc_err_t ec = SLC_OK;
            slc_lease_token_t tok = 0u;
        } r1, r2, r3;
        auto cb = [](void* raw, slc_err_t ec, slc_lease_token_t tok) {
            auto* r = static_cast<OpRes*>(raw);
            r->ec = ec;
            r->tok = tok;
            r->done.store(true, std::memory_order_release);
        };
        slc_op_storage_t st1{}, st2{}, st3{};
        slc_lease_token_t l_ok1 = 0u, l_ok2 = 0u, l_ok3 = 0u;
        slc_op_t op1 = nullptr, op2 = nullptr, op3 = nullptr;
        V06_CHECK(slc_gate_acquire_async(gate, g1, 1u, SLC_LANE_FAST, 80, &st1, cb, &r1, &l_ok1, &op1) == SLC_PENDING);
        V06_CHECK(slc_gate_acquire_async(gate, g2, 1u, SLC_LANE_FAST, 80, &st2, cb, &r2, &l_ok2, &op2) == SLC_PENDING);
        V06_CHECK(slc_gate_acquire_async(gate, g1, 0u, SLC_LANE_FAST, 40, &st3, cb, &r3, &l_ok3, &op3) == SLC_PENDING);

#if defined(SLUICE_ENABLE_TEST_HOOKS)
        /* Pause g1's request_cancel right after cancel_snapshot_ publish, BEFORE Pass 1 unlinks op1.
         * Then set_budget(60, 10) must classify op1(g1,ord=1)=TIMEOUT, op2(g2,ord=1)=OVER_BUDGET,
         * and keep op3(g1,ord=0) queued in the same drain_gen! */
        g_wm_pub_target.store(g1, std::memory_order_release);
        g_wm_pub_entered.store(false, std::memory_order_release);
        g_wm_pub_release.store(false, std::memory_order_release);
        g_wm_pub_armed.store(true, std::memory_order_release);

        std::thread canceller([g1]() {
            V06_CHECK(slc_group_request_cancel(g1, 1u, SLC_ERR_TIMEOUT) == SLC_OK);
        });
        while (!g_wm_pub_entered.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
        /* op1 is still queued in gate while g1's watermark=1/TIMEOUT is published!
         * sluice_test_on_drain_before_op_check(g1, 0) releases canceller right after F-4 eviction
         * so dispatch_op_batch acquires g1->mu_ without deadlock. */
        V06_CHECK(slc_gate_set_budget(gate, 60, 10) == SLC_OK);
        V06_CHECK(g_wm_pub_release.load(std::memory_order_acquire));
        canceller.join();
        g_wm_pub_armed.store(false, std::memory_order_release);
        V06_CHECK(r1.done.load(std::memory_order_acquire) && r1.ec == SLC_ERR_TIMEOUT);
        V06_CHECK(r2.done.load(std::memory_order_acquire) && r2.ec == SLC_ERR_OVER_BUDGET);
        V06_CHECK(!r3.done.load(std::memory_order_acquire));
#else
        /* Non-hook fallback: cancel g1 with TIMEOUT (from_ord=1), leave g2 uncancelled */
        V06_CHECK(slc_group_request_cancel(g1, 1u, SLC_ERR_TIMEOUT) == SLC_OK);
        V06_CHECK(r1.done.load(std::memory_order_acquire) && r1.ec == SLC_ERR_TIMEOUT);
        V06_CHECK(slc_gate_set_budget(gate, 60, 10) == SLC_OK);
        V06_CHECK(r2.done.load(std::memory_order_acquire) && r2.ec == SLC_ERR_OVER_BUDGET);
        V06_CHECK(!r3.done.load(std::memory_order_acquire));
#endif

        V06_CHECK(slc_gate_release(gate, holder) == SLC_OK);
        V06_CHECK(r3.done.load(std::memory_order_acquire) && r3.ec == SLC_OK && r3.tok != 0u);
        V06_CHECK(slc_gate_release(gate, r3.tok) == SLC_OK);

#if defined(SLUICE_ENABLE_TEST_HOOKS)
        /* R2-M3 / WC-M8 single-drain_gen mutation killer:
         * F-4 evicts op_a(g3, ord=1, 80B > 60B) and caches g3's uncancelled snapshot under drain_gen.
         * Inside sluice_test_on_drain_before_op_check(g3, 0), canceller_g3 publishes watermark=0/TIMEOUT.
         * Real single-drain_gen FIFO reuses F-4's cached snapshot and GRANTS op_b(g3, ord=0, 20B);
         * a double-gen mutation (drain_fifo_locked) reloads watermark=0 and cancels op_b! */
        {
            V06_CHECK(slc_gate_set_budget(gate, 100, 10) == SLC_OK);
            slc_group_t g3 = nullptr;
            V06_CHECK(slc_group_create(eng, SLC_LANE_FAST, 0u, &g3) == SLC_OK);

            slc_lease_token_t h3 = 0u;
            V06_CHECK(slc_gate_try_acquire(gate, nullptr, 0u, SLC_LANE_FAST, 30, &h3) == SLC_OK);

            OpRes ra, rb;
            slc_op_storage_t sta{}, stb{};
            slc_lease_token_t la = 0u, lb = 0u;
            slc_op_t opa = nullptr, opb = nullptr;
            V06_CHECK(slc_gate_acquire_async(gate, g3, 1u, SLC_LANE_FAST, 80, &sta, cb, &ra, &la, &opa) == SLC_PENDING);
            V06_CHECK(slc_gate_acquire_async(gate, g3, 0u, SLC_LANE_FAST, 20, &stb, cb, &rb, &lb, &opb) == SLC_PENDING);

            g_wm_pub_target.store(g3, std::memory_order_release);
            g_wm_pub_entered.store(false, std::memory_order_release);
            g_wm_pub_no_block.store(true, std::memory_order_release);
            g_wm_pub_armed.store(true, std::memory_order_release);
            g_drain_cache_probe_target.store(g3, std::memory_order_release);
            g_drain_cache_trigger_cancel.store(false, std::memory_order_release);
            g_drain_cache_probe_armed.store(true, std::memory_order_release);

            std::thread canceller_g3([g3]() {
                while (!g_drain_cache_trigger_cancel.load(std::memory_order_acquire)) {
                    std::this_thread::yield();
                }
                V06_CHECK(slc_group_request_cancel(g3, 0u, SLC_ERR_TIMEOUT) == SLC_OK);
            });

            V06_CHECK(slc_gate_set_budget(gate, 60, 10) == SLC_OK);
            canceller_g3.join();
            g_drain_cache_probe_armed.store(false, std::memory_order_release);
            g_wm_pub_armed.store(false, std::memory_order_release);
            g_wm_pub_no_block.store(false, std::memory_order_release);

            V06_CHECK(g_wm_pub_entered.load(std::memory_order_acquire));
            V06_CHECK(ra.done.load(std::memory_order_acquire) && ra.ec == SLC_ERR_OVER_BUDGET);
            V06_CHECK(rb.done.load(std::memory_order_acquire) && rb.ec == SLC_OK && rb.tok != 0u);
            V06_CHECK(slc_gate_release(gate, rb.tok) == SLC_OK);
            V06_CHECK(slc_gate_release(gate, h3) == SLC_OK);
            V06_CHECK(slc_group_destroy(g3) == SLC_OK);
        }
#endif

        V06_CHECK(slc_group_destroy(g1) == SLC_OK);
        V06_CHECK(slc_group_destroy(g2) == SLC_OK);
        V06_CHECK(slc_gate_destroy(gate) == SLC_OK);
    }

    /* 4f. v0.4.0 error priority regression: closed engine + est_bytes > total -> OVER_BUDGET */
    {
        slc_engine_t eng2 = make_engine(1u);
        slc_gate_t gate = nullptr;
        V06_CHECK(slc_gate_create(eng2, 100, 10, false, &gate) == SLC_OK);
        V06_CHECK(slc_engine_request_close(eng2) == SLC_OK);
        slc_lease_token_t l = 0u;
        V06_CHECK(slc_gate_try_acquire(gate, nullptr, 0u, SLC_LANE_FAST, 200, &l) == SLC_ERR_OVER_BUDGET);
        V06_CHECK(slc_gate_destroy(gate) == SLC_OK);
        V06_CHECK(slc_engine_destroy(eng2, 5000u) == SLC_OK);
    }

    V06_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
}

/* ============================================================================
 * 5. C-4B: ResourceLane set_limit (Token Mode) & 80B stats
 * ============================================================================ */
void test_lane_set_limit() {
    slc_engine_t eng = make_engine(2u);
    slc_cq_t cq = nullptr;
    V06_CHECK(slc_cq_create(nullptr, &cq) == SLC_OK);

    slc_lane_options_t lopts{};
    V06_CHECK(slc_lane_options_init(&lopts, sizeof(lopts)) == SLC_OK);
    lopts.capacity_k = 3u;
    lopts.fast_reserve_k = 1u;
    lopts.flags = SLC_LANE_FLAG_PERMIT_TOKEN;
    slc_lane_t lane = nullptr;
    V06_CHECK(slc_lane_create_ex(eng, &lopts, &lane) == SLC_OK);

    /* Acquire 3 permits (pids 0,1,2) */
    slc_lane_permit_t p0{}, p1{}, p2{};
    V06_CHECK(slc_lane_try_acquire_permit(lane, nullptr, 0u, SLC_LANE_FAST, &p0) == SLC_OK);
    V06_CHECK(slc_lane_try_acquire_permit(lane, nullptr, 1u, SLC_LANE_FAST, &p1) == SLC_OK);
    V06_CHECK(slc_lane_try_acquire_permit(lane, nullptr, 2u, SLC_LANE_FAST, &p2) == SLC_OK);

    /* Soft-throttle active_limit_k from 3 -> 1 (reserve 0) */
    V06_CHECK(slc_lane_set_limit(lane, 0u, 0u) == SLC_ERR_INVALID_ARG);
    V06_CHECK(slc_lane_set_limit(lane, 4u, 0u) == SLC_ERR_INVALID_ARG);
    V06_CHECK(slc_lane_set_limit(lane, 1u, 2u) == SLC_ERR_INVALID_ARG);
    V06_CHECK(slc_lane_set_limit(lane, 1u, 0u) == SLC_OK);

    /* Check 80B stats */
    slc_lane_stats_t ls{};
    ls.struct_size = static_cast<uint32_t>(sizeof(ls));
    ls.abi_version = SLC_LANE_STATS_ABI_VERSION;
    V06_CHECK(slc_lane_get_stats(lane, &ls) == SLC_OK);
    V06_CHECK(ls.abi_version == SLC_ABI_VERSION_1_5);
    V06_CHECK(ls.capacity_k == 3u && ls.active_limit_k == 1u && ls.fast_reserve_k == 0u && ls.reserved1 == 0u);

    /* Queue an async token waiter */
    slc_op_attrs_t attrs{};
    V06_CHECK(slc_op_attrs_init(&attrs, sizeof(attrs)) == SLC_OK);
    attrs.cq_or_null = cq;
    attrs.user_tag = 777u;
    slc_op_storage_t st{};
    slc_lane_permit_t p_ok{};
    slc_op_t op = nullptr;
    V06_CHECK(slc_lane_acquire_permit_async(lane, nullptr, 3u, SLC_LANE_SLOW, &attrs, &st, nullptr, &p_ok, &op) == SLC_PENDING);

    /* Release pid >= new active_limit_k (p2, p1): active_permits drops 3->1, waiter still queued */
    V06_CHECK(slc_lane_release_permit(lane, p2.token) == SLC_OK);
    V06_CHECK(slc_lane_release_permit(lane, p1.token) == SLC_OK);
    slc_cq_event_t ev{};
    V06_CHECK(slc_cq_drain(cq, &ev, 1u, nullptr) == 0u);

    /* Raise active_limit_k 1 -> 2 (reserve 1): SLOW still blocked by reserve (active=1 >= 2-1=1) */
    V06_CHECK(slc_lane_set_limit(lane, 2u, 1u) == SLC_OK);
    V06_CHECK(slc_cq_drain(cq, &ev, 1u, nullptr) == 0u);

    /* Drop reserve 1 -> 0 at active_limit_k=2: wakes SLOW waiter in single step! */
    V06_CHECK(slc_lane_set_limit(lane, 2u, 0u) == SLC_OK);
    V06_CHECK(slc_cq_drain(cq, &ev, 1u, nullptr) == 1u);
    V06_CHECK(ev.kind == SLC_CQ_EVENT_LANE_PERMIT && ev.op_ec == SLC_OK && ev.user_tag == 777u);
    slc_lane_permit_t p3{};
    V06_CHECK(slc_cq_event_extract_permit(&ev, &p3) == SLC_OK);

    V06_CHECK(slc_lane_release_permit(lane, p3.token) == SLC_OK);
    V06_CHECK(slc_lane_release_permit(lane, p0.token) == SLC_OK);
    V06_CHECK(slc_lane_destroy(lane) == SLC_OK);
    V06_CHECK(slc_cq_close(cq) == SLC_OK);
    V06_CHECK(slc_cq_destroy(cq) == SLC_OK);
    V06_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
}

/* ============================================================================
 * 6. C-5: slc_thread_context_flags & GroupCore 56B+96B dual-read (D-M9)
 * ============================================================================ */
void test_thread_context_and_group_stats() {
    /* Main thread: 0 */
    V06_CHECK(slc_thread_context_flags() == 0u);

    slc_engine_t eng = make_engine(2u);
    slc_gate_t gate = nullptr;
    V06_CHECK(slc_gate_create(eng, 1024, 256, false, &gate) == SLC_OK);

    /* Normal worker exec.fn: IN_WORKER only, IN_CALLBACK==0, Class B acquire_sync succeeds */
    struct WorkerProbe {
        slc_gate_t gate;
        std::atomic<uint32_t> flags{0xFFFFFFFFu};
        std::atomic<slc_err_t> acq_rc{SLC_ERR_INTERNAL};
        std::atomic<bool> done{false};
    } wp{gate, {0xFFFFFFFFu}, {SLC_ERR_INTERNAL}, {false}};

    V06_CHECK(slc_engine_post(
                  eng, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST,
                  [](uint32_t, void*, void* raw) {
                      auto* p = static_cast<WorkerProbe*>(raw);
                      p->flags.store(slc_thread_context_flags(), std::memory_order_release);
                      slc_lease_token_t tok = 0u;
                      const slc_err_t rc = slc_gate_acquire_sync(p->gate, nullptr, 0u, SLC_LANE_FAST, 64, &tok);
                      if (rc == SLC_OK) {
                          (void)slc_gate_release(p->gate, tok);
                      }
                      p->acq_rc.store(rc, std::memory_order_release);
                      p->done.store(true, std::memory_order_release);
                  },
                  &wp, nullptr) == SLC_OK);
    while (!wp.done.load(std::memory_order_acquire)) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    V06_CHECK(wp.flags.load(std::memory_order_acquire) == SLC_THREAD_CTX_IN_WORKER);
    V06_CHECK(wp.acq_rc.load(std::memory_order_acquire) == SLC_OK);

    /* D-M9: Group 56B + 96B dual-read with non-zero prefill, independent executed counter,
     *       min_task_err vs first_task_err, and independent term_reason/term_ord */
    slc_group_t grp = nullptr;
    V06_CHECK(slc_group_create(eng, SLC_LANE_FAST, 0u, &grp) == SLC_OK);
#if defined(SLUICE_ENABLE_TEST_HOOKS)
    g_grp_between_target.store(grp, std::memory_order_release);
    g_grp_between_checks.store(0, std::memory_order_release);
    g_grp_between_armed.store(true, std::memory_order_release);
#endif

    std::atomic<uint64_t> executed{0};
    struct TaskCtx {
        slc_group_t grp;
        uint32_t ord;
        std::atomic<uint64_t>* executed;
    };
    /* Report error on ord=5 first, then ord=2 (first_task_err != min_task_err), plus external cancel */
    V06_CHECK(slc_group_report_error(grp, 5u, SLC_ERR_NO_MEM) == SLC_OK);
    V06_CHECK(slc_group_report_error(grp, 2u, SLC_ERR_BUSY) == SLC_OK);
    V06_CHECK(slc_group_report_error(grp, 2u, SLC_ERR_INTERNAL) == SLC_OK); /* tie: first winner BUSY kept */
    V06_CHECK(slc_group_request_cancel(grp, 10u, SLC_ERR_CANCELLED) == SLC_OK);
    V06_CHECK(slc_group_request_cancel(grp, 8u, SLC_ERR_TIMEOUT) == SLC_OK); /* TIMEOUT wins over CANCELLED */

    /* Submit tasks 0, 1, 2 (accepted before cancel_from_ordinal==3) */
    for (uint32_t o = 0u; o < 3u; ++o) {
        auto* tc = new TaskCtx{grp, o, &executed};
        V06_CHECK(slc_group_submit(
                      grp, o, SLC_PRIO_P1_COMPUTE, nullptr, 0u,
                      [](uint32_t, void*, void* raw) {
                          auto* t = static_cast<TaskCtx*>(raw);
                          t->executed->fetch_add(1u, std::memory_order_acq_rel);
                      },
                      tc, [](void* raw) { delete static_cast<TaskCtx*>(raw); }) == SLC_OK);
    }
    /* Synchronize all submits -> wait_sync -> dual read 56B & 96B */
    V06_CHECK(slc_group_seal(grp) == SLC_OK);
    V06_CHECK(slc_group_wait_sync(grp, nullptr, nullptr) == SLC_OK);
#if defined(SLUICE_ENABLE_TEST_HOOKS)
    g_grp_between_armed.store(false, std::memory_order_release);
#endif

    /* R2-m1 / WC-m1 / D-M9: Full sizeof(slc_group_stats_t) (96B) backing buffer;
     * verify 56B read leaves every byte in [56, sizeof(slc_group_stats_t)) untouched. */
    static_assert(sizeof(slc_group_stats_t) == 96u, "expected 96B slc_group_stats_t");
    alignas(slc_group_stats_t) unsigned char buf56_backing[sizeof(slc_group_stats_t)];
    std::memset(buf56_backing, 0xCC, 56u);
    std::memset(buf56_backing + 56u, 0xEE, sizeof(slc_group_stats_t) - 56u);
    const uint32_t sz56 = 56u;
    const uint32_t ver11 = SLC_ABI_VERSION_1_1;
    std::memcpy(buf56_backing + 0, &sz56, 4u);
    std::memcpy(buf56_backing + 4, &ver11, 4u);
    V06_CHECK(slc_group_get_stats(grp, reinterpret_cast<slc_group_stats_t*>(buf56_backing)) == SLC_OK);
    uint32_t out_ver56 = 0u;
    std::memcpy(&out_ver56, buf56_backing + 4, 4u);
    V06_CHECK(out_ver56 == SLC_ABI_VERSION_1_1);
    for (size_t i = 56u; i < sizeof(slc_group_stats_t); ++i) {
        V06_CHECK(buf56_backing[i] == 0xEEu);
    }

    slc_group_stats_t st96{};
    std::memset(&st96, 0xDD, sizeof(st96));
    st96.struct_size = static_cast<uint32_t>(sizeof(st96));
    st96.abi_version = SLC_GROUP_STATS_ABI_VERSION;
    V06_CHECK(slc_group_get_stats(grp, &st96) == SLC_OK);
    V06_CHECK(st96.abi_version == SLC_ABI_VERSION_1_5);

    /* Compare [8, 56) byte-for-byte between 56B and 96B reads */
    V06_CHECK(std::memcmp(buf56_backing + 8, reinterpret_cast<const unsigned char*>(&st96) + 8, 48u) == 0);
    V06_CHECK(st96.state == SLC_GROUP_STATE_DRAINED);
    V06_CHECK(st96.submitted_tasks == 3u && st96.completed_tasks == 3u);
    V06_CHECK(executed.load(std::memory_order_acquire) + st96.skipped_cancelled_tasks == st96.completed_tasks);
    V06_CHECK(st96.reported_error_count == 3u);
    V06_CHECK(st96.first_task_err == SLC_ERR_NO_MEM && st96.first_task_err_ord == 5u);
    V06_CHECK(st96.min_task_err == SLC_ERR_BUSY && st96.min_task_err_ord == 2u);
    V06_CHECK(st96.term_reason == SLC_ERR_TIMEOUT && st96.term_ord == 8u);

    V06_CHECK(slc_group_destroy(grp) == SLC_OK);

    /* WC-B1 bidirectional regression:
     *   (a) CANCELLED@2 -> TIMEOUT@8: 1.5 stats=(TIMEOUT, 8), F-08 min_error=(TIMEOUT, 2), cancel_from_ordinal=2
     *   (b) TIMEOUT@8 -> CANCELLED@2: 1.5 stats=(TIMEOUT, 8), F-08 min_error=(TIMEOUT, 2), cancel_from_ordinal=2
     *   (c) Same-reason tightening TIMEOUT@8 -> TIMEOUT@5: 1.5 stats=(TIMEOUT, 5) */
    {
        slc_group_t g_a = nullptr, g_b = nullptr;
        V06_CHECK(slc_group_create(eng, SLC_LANE_FAST, 0u, &g_a) == SLC_OK);
        V06_CHECK(slc_group_request_cancel(g_a, 2u, SLC_ERR_CANCELLED) == SLC_OK);
        V06_CHECK(slc_group_request_cancel(g_a, 8u, SLC_ERR_TIMEOUT) == SLC_OK);
        slc_group_stats_t sa{};
        sa.struct_size = static_cast<uint32_t>(sizeof(sa));
        sa.abi_version = SLC_GROUP_STATS_ABI_VERSION;
        V06_CHECK(slc_group_get_stats(g_a, &sa) == SLC_OK);
        V06_CHECK(sa.term_reason == SLC_ERR_TIMEOUT && sa.term_ord == 8u);
        V06_CHECK(sa.cancel_active == 1u && sa.cancel_from_ordinal == 2u);
        uint32_t mo_a = 99u;
        slc_err_t me_a = SLC_OK;
        V06_CHECK(slc_group_min_error(g_a, &mo_a, &me_a) == SLC_OK);
        V06_CHECK(me_a == SLC_ERR_TIMEOUT && mo_a == 2u);
        V06_CHECK(slc_group_destroy(g_a) == SLC_OK);

        V06_CHECK(slc_group_create(eng, SLC_LANE_FAST, 0u, &g_b) == SLC_OK);
        V06_CHECK(slc_group_request_cancel(g_b, 8u, SLC_ERR_TIMEOUT) == SLC_OK);
        V06_CHECK(slc_group_request_cancel(g_b, 2u, SLC_ERR_CANCELLED) == SLC_OK);
        slc_group_stats_t sb{};
        sb.struct_size = static_cast<uint32_t>(sizeof(sb));
        sb.abi_version = SLC_GROUP_STATS_ABI_VERSION;
        V06_CHECK(slc_group_get_stats(g_b, &sb) == SLC_OK);
        V06_CHECK(sb.term_reason == SLC_ERR_TIMEOUT && sb.term_ord == 8u);
        V06_CHECK(sb.cancel_active == 1u && sb.cancel_from_ordinal == 2u);
        uint32_t mo_b = 99u;
        slc_err_t me_b = SLC_OK;
        V06_CHECK(slc_group_min_error(g_b, &mo_b, &me_b) == SLC_OK);
        V06_CHECK(me_b == SLC_ERR_TIMEOUT && mo_b == 2u);
        /* Same winning reason (TIMEOUT) at smaller ordinal 5 tightens stat term_ord to 5 */
        V06_CHECK(slc_group_request_cancel(g_b, 5u, SLC_ERR_TIMEOUT) == SLC_OK);
        V06_CHECK(slc_group_get_stats(g_b, &sb) == SLC_OK);
        V06_CHECK(sb.term_reason == SLC_ERR_TIMEOUT && sb.term_ord == 5u);
        V06_CHECK(slc_group_destroy(g_b) == SLC_OK);
    }

    /* WC-m1 positive skipped_cancelled_tasks > 0 regression:
     * block 1-worker engine -> submit 3 tasks -> cancel from ord=1 -> release worker -> skipped==2 */
    {
        slc_engine_t eng1 = make_engine(1u);
        slc_group_t g_skip = nullptr;
        V06_CHECK(slc_group_create(eng1, SLC_LANE_FAST, 0u, &g_skip) == SLC_OK);

        struct Blocker {
            std::atomic<bool> entered{false};
            std::atomic<bool> release{false};
            std::atomic<uint32_t> exited{0};
        } blk;
        V06_CHECK(slc_engine_post(
                      eng1, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST,
                      [](uint32_t, void*, void* raw) {
                          auto* b = static_cast<Blocker*>(raw);
                          b->entered.store(true, std::memory_order_release);
                          while (!b->release.load(std::memory_order_acquire)) {
                              std::this_thread::yield();
                          }
                          b->exited.fetch_add(1u, std::memory_order_release);
                      },
                      &blk, nullptr) == SLC_OK);
        while (!blk.entered.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }

        struct SkipTaskCtx {
            std::atomic<uint64_t> exec{0};
            std::atomic<uint32_t> exited{0};
        } skip_ctx;
        for (uint32_t o = 0u; o < 3u; ++o) {
            V06_CHECK(slc_group_submit(
                          g_skip, o, SLC_PRIO_P1_COMPUTE, nullptr, 0u,
                          [](uint32_t, void*, void* raw) {
                              auto* sc = static_cast<SkipTaskCtx*>(raw);
                              sc->exec.fetch_add(1u, std::memory_order_acq_rel);
                              sc->exited.fetch_add(1u, std::memory_order_release);
                          },
                          &skip_ctx, nullptr) == SLC_OK);
        }
        V06_CHECK(slc_group_request_cancel(g_skip, 1u, SLC_ERR_CANCELLED) == SLC_OK);
        V06_CHECK(slc_group_seal(g_skip) == SLC_OK);
        blk.release.store(true, std::memory_order_release);
        V06_CHECK(slc_group_wait_sync(g_skip, nullptr, nullptr) == SLC_OK);
        /* R2-m2 / P1-F4 / AGENTS.md stack-frame barrier: bounded wait with immediate break on overshoot. */
        const auto barrier_deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (blk.exited.load(std::memory_order_acquire) < 1u ||
               skip_ctx.exited.load(std::memory_order_acquire) < 1u) {
            if (blk.exited.load(std::memory_order_acquire) > 1u ||
                skip_ctx.exited.load(std::memory_order_acquire) > 1u ||
                std::chrono::steady_clock::now() >= barrier_deadline) {
                break;
            }
            std::this_thread::yield();
        }
        V06_CHECK(blk.exited.load(std::memory_order_acquire) == 1u);
        V06_CHECK(skip_ctx.exited.load(std::memory_order_acquire) == 1u);

        slc_group_stats_t ss{};
        ss.struct_size = static_cast<uint32_t>(sizeof(ss));
        ss.abi_version = SLC_GROUP_STATS_ABI_VERSION;
        V06_CHECK(slc_group_get_stats(g_skip, &ss) == SLC_OK);
        V06_CHECK(ss.submitted_tasks == 3u && ss.completed_tasks == 3u);
        V06_CHECK(ss.skipped_cancelled_tasks == 2u);
        V06_CHECK(skip_ctx.exec.load(std::memory_order_acquire) == 1u);
        V06_CHECK(skip_ctx.exec.load(std::memory_order_acquire) + ss.skipped_cancelled_tasks == ss.completed_tasks);

        V06_CHECK(slc_group_destroy(g_skip) == SLC_OK);
        V06_CHECK(slc_engine_destroy(eng1, 5000u) == SLC_OK);
    }

    V06_CHECK(slc_gate_destroy(gate) == SLC_OK);
    V06_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
}

#if !defined(_WIN32) && defined(SLUICE_ENABLE_TEST_HOOKS)
/* ============================================================================
 * 7. D-m2: atfork permanent latch test via posix_spawn fresh process (fresh pthread_once!)
 * ============================================================================ */
int run_child_atfork_fail_mode() {
    g_fail_atfork.store(1, std::memory_order_release);
    slc_engine_options_t eopts{};
    V06_CHECK(slc_engine_options_init(&eopts, sizeof(eopts)) == SLC_OK);
    eopts.compute_threads = 1u;
    slc_engine_t eng = nullptr;
    V06_CHECK(slc_engine_create(&eopts, &eng) == SLC_ERR_NO_MEM);
    V06_CHECK(eng == nullptr);

    /* Disable fault injection: latch inside pthread_once MUST remain permanently latched! */
    g_fail_atfork.store(0, std::memory_order_release);
    V06_CHECK(slc_engine_create(&eopts, &eng) == SLC_ERR_NO_MEM);
    V06_CHECK(eng == nullptr);

    slc_cq_t cq = nullptr;
    V06_CHECK(slc_cq_create(nullptr, &cq) == SLC_ERR_NO_MEM);
    V06_CHECK(cq == nullptr);
    return 0;
}

void test_atfork_permanent_latch_fresh_process(const char* self_argv0) {
    char arg0[1024];
    char arg1[] = "--child-atfork-fail";
    std::snprintf(arg0, sizeof(arg0), "%s", self_argv0);
    char* spawn_argv[] = {arg0, arg1, nullptr};
    pid_t pid = -1;
    const int sp_rc = ::posix_spawn(&pid, self_argv0, nullptr, nullptr, spawn_argv, environ);
    V06_CHECK(sp_rc == 0 && pid > 0);
    int status = 0;
    V06_CHECK(::waitpid(pid, &status, 0) == pid);
    V06_CHECK(WIFEXITED(status) && WEXITSTATUS(status) == 0);
}
#endif

} // namespace

int main(int argc, char** argv) {
#if !defined(_WIN32) && defined(SLUICE_ENABLE_TEST_HOOKS)
    if (argc >= 2 && std::strcmp(argv[1], "--child-atfork-fail") == 0) {
        return run_child_atfork_fail_mode();
    }
#else
    (void)argc;
    (void)argv;
#endif

    test_committer_manual_pull_and_4state();
    test_two_manual_pull_committers_concurrent_close();
    test_committer_edge_cases_and_hooks();
    test_gate_resize_and_budget();
    test_lane_set_limit();
    test_thread_context_and_group_stats();
#if !defined(_WIN32) && defined(SLUICE_ENABLE_TEST_HOOKS)
    test_atfork_permanent_latch_fresh_process(argv[0]);
#endif

    std::printf("test_v06_sluice15_core passed\n");
    return 0;
}
