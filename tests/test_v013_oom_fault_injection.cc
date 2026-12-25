#include <sluice/sluice_c.h>

#include <atomic>
#include <condition_variable>
#include <cinttypes>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <mutex>
#include <new>
#include <thread>
#include <vector>

struct sluice_test_oom_report_t {
    uint64_t alloc_ok_count;
    uint64_t alloc_fail_count;
    uint64_t free_count;
    uint64_t live_count;
    uint64_t live_bytes;
    uint64_t double_free_count;
    uint64_t table_overflow;
};

extern "C" {
int      sluice_test_oom_injection_supported() noexcept;
void     sluice_test_oom_arm(uint64_t fail_nth, int persistent) noexcept;
void     sluice_test_oom_disarm() noexcept;
uint64_t sluice_test_oom_injected_failures() noexcept;
void     sluice_test_oom_track_begin() noexcept;
void     sluice_test_oom_track_end(sluice_test_oom_report_t* out) noexcept;
}

namespace {

#define OOM_CHECK(cond)                                                               \
    do {                                                                              \
        if (!(cond)) {                                                                \
            sluice_test_oom_disarm();                                                 \
            std::fprintf(stderr, "[OOM_FAIL] %s:%d: %s\n", __FILE__, __LINE__, #cond); \
            std::abort();                                                             \
        }                                                                             \
    } while (0)

#define OOM_CHECK_MSG(cond, ...)                                                       \
    do {                                                                               \
        if (!(cond)) {                                                                 \
            sluice_test_oom_disarm();                                                  \
            std::fprintf(stderr, "[OOM_FAIL] %s:%d: %s :: ", __FILE__, __LINE__, #cond); \
            std::fprintf(stderr, __VA_ARGS__);                                         \
            std::fprintf(stderr, "\n");                                                \
            std::abort();                                                              \
        }                                                                              \
    } while (0)

void check_clean_report(const char* label, uint64_t step, int persistent,
                        const sluice_test_oom_report_t& r) {
    OOM_CHECK_MSG(r.table_overflow == 0u,
                  "%s (fail_nth=%" PRIu64 " pers=%d): tracking table overflowed",
                  label, step, persistent);
    OOM_CHECK_MSG(r.double_free_count == 0u,
                  "%s (fail_nth=%" PRIu64 " pers=%d): double_free_count=%" PRIu64,
                  label, step, persistent, r.double_free_count);
    OOM_CHECK_MSG(r.live_count == 0u && r.live_bytes == 0u,
                  "%s (fail_nth=%" PRIu64 " pers=%d): leaked live_count=%" PRIu64
                  " live_bytes=%" PRIu64 " (ok=%" PRIu64 " free=%" PRIu64 " fail=%" PRIu64 ")",
                  label, step, persistent, r.live_count, r.live_bytes,
                  r.alloc_ok_count, r.free_count, r.alloc_fail_count);
}

/* Indirect wrappers invoked through volatile function pointers so optimizing
 * compilers (e.g. Clang -O2 builtin allocation elision / C++17 [expr.new]/10)
 * cannot fold away unescaped allocation calls in test_interposer_primitives(). */
void* call_malloc_raw(std::size_t sz) noexcept {
    return std::malloc(sz);
}
void* call_calloc_raw(std::size_t n, std::size_t sz) noexcept {
    return std::calloc(n, sz);
}
void* call_realloc_raw(void* ptr, std::size_t sz) noexcept {
    return std::realloc(ptr, sz);
}
void call_free_raw(void* ptr) noexcept {
    std::free(ptr);
}
void* call_aligned_new_nothrow(std::size_t sz, std::size_t al) noexcept {
    return ::operator new(sz, std::align_val_t(al), std::nothrow);
}

/* 1. Self-test the interposer across malloc/calloc/realloc/aligned/nothrow new */
void test_interposer_primitives() {
    void* (*const volatile p_malloc)(std::size_t) noexcept = &call_malloc_raw;
    void* (*const volatile p_calloc)(std::size_t, std::size_t) noexcept = &call_calloc_raw;
    void* (*const volatile p_realloc)(void*, std::size_t) noexcept = &call_realloc_raw;
    void (*const volatile p_free)(void*) noexcept = &call_free_raw;
    void* (*const volatile p_aligned_new)(std::size_t, std::size_t) noexcept =
        &call_aligned_new_nothrow;

    /* malloc */
    sluice_test_oom_track_begin();
    sluice_test_oom_arm(1u, 0);
    void* p = p_malloc(64u);
    sluice_test_oom_disarm();
    sluice_test_oom_report_t rep{};
    sluice_test_oom_track_end(&rep);
    OOM_CHECK(p == nullptr);
    OOM_CHECK(rep.alloc_fail_count == 1u);
    check_clean_report("self_malloc", 1u, 0, rep);

    /* calloc */
    sluice_test_oom_track_begin();
    sluice_test_oom_arm(1u, 0);
    p = p_calloc(4u, 16u);
    sluice_test_oom_disarm();
    sluice_test_oom_track_end(&rep);
    OOM_CHECK(p == nullptr);
    OOM_CHECK(rep.alloc_fail_count == 1u);
    check_clean_report("self_calloc", 1u, 0, rep);

    /* realloc failure preserves original pointer */
    sluice_test_oom_track_begin();
    void* base = p_malloc(32u);
    OOM_CHECK(base != nullptr);
    sluice_test_oom_arm(1u, 0);
    void* grown = p_realloc(base, 128u);
    sluice_test_oom_disarm();
    OOM_CHECK(grown == nullptr);
    p_free(base);
    sluice_test_oom_track_end(&rep);
    OOM_CHECK(rep.alloc_fail_count == 1u);
    check_clean_report("self_realloc", 1u, 0, rep);

    /* over-aligned ::operator new(..., std::align_val_t, std::nothrow) (64B and 128B) */
    for (std::size_t al : {static_cast<std::size_t>(64u), static_cast<std::size_t>(128u)}) {
        sluice_test_oom_track_begin();
        sluice_test_oom_arm(1u, 0);
        void* ap = p_aligned_new(256u, al);
        sluice_test_oom_disarm();
        sluice_test_oom_track_end(&rep);
        OOM_CHECK(ap == nullptr);
        OOM_CHECK(rep.alloc_fail_count >= 1u);
        check_clean_report("self_aligned_new", al, 0, rep);
    }

    std::printf("[OOM_PASS] interposer primitives (malloc/calloc/realloc/aligned-new)\n");
}

/* Workspace ops that allocate per-slot heap memory to test rollback on EngineCore::create */
struct WsTracker {
    std::atomic<uint32_t> inits{0u};
    std::atomic<uint32_t> destroys{0u};
};

slc_err_t ws_init_fn(uint32_t /*slot_id*/, void* user_ctx, void** out_ws) {
    auto* t = static_cast<WsTracker*>(user_ctx);
    void* mem = std::malloc(64u);
    if (mem == nullptr) {
        return SLC_ERR_NO_MEM;
    }
    t->inits.fetch_add(1u, std::memory_order_relaxed);
    *out_ws = mem;
    return SLC_OK;
}

void ws_destroy_fn(uint32_t /*slot_id*/, void* user_ctx, void* ws) {
    auto* t = static_cast<WsTracker*>(user_ctx);
    if (ws != nullptr) {
        std::free(ws);
        t->destroys.fetch_add(1u, std::memory_order_relaxed);
    }
}

void noop_work_fn(uint32_t /*slot_id*/, void* /*ws*/, void* ctx) {
    auto* done = static_cast<std::atomic<int>*>(ctx);
    done->store(1, std::memory_order_release);
}

/* 2. EngineCore + TraceRing + LatencyHist + PinCPUs + WorkspaceOps sweep */
void test_engine_and_trace_ring_oom() {
    const int32_t pin_ids[2] = {0, 0};

    uint64_t max_k_seen = 0u;
    for (int persistent : {0, 1}) {
        uint64_t fail_nth = 1u;
        bool succeeded = false;
        for (; fail_nth <= 128u; ++fail_nth) {
            WsTracker ws_trk;
            slc_slot_workspace_ops_t ws_ops{};
            OOM_CHECK(slc_slot_workspace_ops_init(&ws_ops, sizeof(ws_ops)) == SLC_OK);
            ws_ops.type_tag = UINT64_C(0x51C001122334455);
            ws_ops.workspace_bytes = 64u;
            ws_ops.user_ctx = &ws_trk;
            ws_ops.init = &ws_init_fn;
            ws_ops.destroy = &ws_destroy_fn;

            slc_engine_options_t opts{};
            OOM_CHECK(slc_engine_options_init(&opts, sizeof(opts)) == SLC_OK);
            opts.compute_threads = 2u;
            opts.pin_cpu_ids = pin_ids;
            opts.pin_cpu_count = 2u;
            opts.workspace_ops = &ws_ops;
            opts.trace_ring_capacity = 64u;
            opts.trace_init_mask = SLC_TRACE_MASK_ALL;
            opts.flags = SLC_FLAG_LATENCY_HIST;

            slc_engine_t eng = reinterpret_cast<slc_engine_t>(static_cast<uintptr_t>(0x1));

            sluice_test_oom_track_begin();
            sluice_test_oom_arm(fail_nth, persistent);
            const slc_err_t rc = slc_engine_create(&opts, &eng);
            sluice_test_oom_disarm();
            const uint64_t injected = sluice_test_oom_injected_failures();

            if (rc != SLC_OK) {
                sluice_test_oom_report_t rep{};
                sluice_test_oom_track_end(&rep);
                OOM_CHECK_MSG(rc == SLC_ERR_NO_MEM || rc == SLC_ERR_THREAD_CREATE,
                              "EngineCore::create fail_nth=%" PRIu64 " pers=%d unexpected rc=%d",
                              fail_nth, persistent, static_cast<int>(rc));
                OOM_CHECK(eng == nullptr);
                OOM_CHECK(injected >= 1u);
                OOM_CHECK_MSG(ws_trk.inits.load() == ws_trk.destroys.load(),
                              "Workspace rollback mismatch: inits=%u destroys=%u",
                              ws_trk.inits.load(), ws_trk.destroys.load());
                check_clean_report("EngineCore::create_rollback", fail_nth, persistent, rep);
            } else {
                OOM_CHECK(eng != nullptr);
                OOM_CHECK(injected == 0u);
                OOM_CHECK(slc_engine_worker_count(eng) == 2u);
                std::atomic<int> ran{0};
                OOM_CHECK(slc_engine_post(eng, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST,
                                          &noop_work_fn, &ran, nullptr) == SLC_OK);
                OOM_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
                OOM_CHECK(ran.load(std::memory_order_acquire) == 1);
                OOM_CHECK(ws_trk.inits.load() == 2u && ws_trk.destroys.load() == 2u);
                sluice_test_oom_report_t rep{};
                sluice_test_oom_track_end(&rep);
                check_clean_report("EngineCore::create_success_destroy", fail_nth, persistent, rep);
                max_k_seen = fail_nth - 1u;
                succeeded = true;
                break;
            }
        }
        OOM_CHECK(succeeded);
        OOM_CHECK(max_k_seen >= 40u); /* 1 Engine + 2 TraceRing + 2 Hist + 1 Pin + 1 Slots + 2 Threads/Args + 2 WS + 32 Prewarm */
    }
    std::printf("[OOM_PASS] EngineCore + TraceRing + LatencyHist + PinCPUs + WS sweep: 1..%" PRIu64
                " (single & persistent, 0 leaks)\n",
                max_k_seen);
}

/* 3. EngineCore::post_task cache-miss slow path OOM (priority_pool.cc:1098) */
struct BlockGate {
    std::mutex mu;
    std::condition_variable cv;
    bool entered = false;
    bool release = false;
};

void blocking_work_fn(uint32_t /*slot_id*/, void* /*ws*/, void* ctx) {
    auto* bg = static_cast<BlockGate*>(ctx);
    std::unique_lock<std::mutex> lk(bg->mu);
    bg->entered = true;
    bg->cv.notify_all();
    bg->cv.wait(lk, [bg]() { return bg->release; });
}

void counting_work_fn(uint32_t /*slot_id*/, void* /*ws*/, void* ctx) {
    static_cast<std::atomic<int>*>(ctx)->fetch_add(1, std::memory_order_relaxed);
}

void fail_if_called_destroy(void* /*ctx*/) {
    OOM_CHECK_MSG(false, "destroy_ctx must NOT be called when slc_engine_post returns SLC_ERR_NO_MEM");
}

void test_engine_post_slow_path_oom() {
    slc_engine_options_t opts{};
    OOM_CHECK(slc_engine_options_init(&opts, sizeof(opts)) == SLC_OK);
    opts.compute_threads = 1u;
    slc_engine_t eng = nullptr;
    OOM_CHECK(slc_engine_create(&opts, &eng) == SLC_OK);

    BlockGate bg;
    OOM_CHECK(slc_engine_post(eng, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST,
                              &blocking_work_fn, &bg, nullptr) == SLC_OK);
    {
        std::unique_lock<std::mutex> lk(bg.mu);
        bg.cv.wait(lk, [&bg]() { return bg.entered; });
    }

    /* Drain all 16 prewarmed free_nodes_ (1 worker * 16 prewarm nodes) */
    std::atomic<int> done_cnt{0};
    for (int i = 0; i < 16; ++i) {
        OOM_CHECK(slc_engine_post(eng, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST,
                                  &counting_work_fn, &done_cnt, nullptr) == SLC_OK);
    }

    /* 17th post must allocate a fresh TaskNode (cache-miss slow path) -> inject OOM */
    sluice_test_oom_track_begin();
    sluice_test_oom_arm(1u, 0);
    const slc_err_t rc = slc_engine_post(eng, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST,
                                         &counting_work_fn, &done_cnt, &fail_if_called_destroy);
    sluice_test_oom_disarm();
    sluice_test_oom_report_t rep{};
    sluice_test_oom_track_end(&rep);

    OOM_CHECK(rc == SLC_ERR_NO_MEM);
    OOM_CHECK(rep.alloc_fail_count == 1u);
    check_clean_report("EngineCore::post_slow_path", 1u, 0, rep);

    {
        std::lock_guard<std::mutex> lk(bg.mu);
        bg.release = true;
    }
    bg.cv.notify_all();
    OOM_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
    OOM_CHECK(done_cnt.load(std::memory_order_acquire) == 16);
    std::printf("[OOM_PASS] EngineCore::post_task cache-miss slow path OOM (0 leaks)\n");
}

/* 4. CompletionQueueCore creation OOM sweep */
void test_cq_oom() {
    uint64_t k_seen = 0u;
    for (int persistent : {0, 1}) {
        bool succeeded = false;
        for (uint64_t fail_nth = 1u; fail_nth <= 16u; ++fail_nth) {
            slc_cq_options_t opts{};
            OOM_CHECK(slc_cq_options_init(&opts, sizeof(opts)) == SLC_OK);
            slc_cq_t cq = reinterpret_cast<slc_cq_t>(static_cast<uintptr_t>(0x1));

            sluice_test_oom_track_begin();
            sluice_test_oom_arm(fail_nth, persistent);
            const slc_err_t rc = slc_cq_create(&opts, &cq);
            sluice_test_oom_disarm();

            if (rc != SLC_OK) {
                sluice_test_oom_report_t rep{};
                sluice_test_oom_track_end(&rep);
                OOM_CHECK(rc == SLC_ERR_NO_MEM);
                OOM_CHECK(cq == nullptr);
                check_clean_report("CQ::create_rollback", fail_nth, persistent, rep);
            } else {
                OOM_CHECK(cq != nullptr);
                OOM_CHECK(slc_cq_close(cq) == SLC_OK);
                OOM_CHECK(slc_cq_destroy(cq) == SLC_OK);
                sluice_test_oom_report_t rep{};
                sluice_test_oom_track_end(&rep);
                check_clean_report("CQ::create_success_destroy", fail_nth, persistent, rep);
                k_seen = fail_nth - 1u;
                succeeded = true;
                break;
            }
        }
        OOM_CHECK(succeeded);
        OOM_CHECK(k_seen >= 1u);
    }
    std::printf("[OOM_PASS] CompletionQueueCore::create sweep: 1..%" PRIu64 " (0 leaks)\n", k_seen);
}

slc_engine_t make_clean_engine(uint32_t threads = 1u) {
    slc_engine_options_t opts{};
    OOM_CHECK(slc_engine_options_init(&opts, sizeof(opts)) == SLC_OK);
    opts.compute_threads = threads;
    slc_engine_t eng = nullptr;
    OOM_CHECK(slc_engine_create(&opts, &eng) == SLC_OK);
    return eng;
}

void dummy_gate_cb(void* /*ctx*/, slc_err_t /*ec*/, slc_lease_token_t /*lease*/) {}
void dummy_timer_cb(void* /*ctx*/, slc_err_t /*ec*/, uint64_t /*tag*/) {}
slc_err_t dummy_lane_leaf(uint32_t /*pid*/, void* /*pctx*/, void* /*lctx*/) { return SLC_OK; }
void dummy_lane_done(void* /*ctx*/, slc_err_t /*op_ec*/, slc_err_t /*leaf_rc*/) {}
slc_err_t dummy_sink32(uint32_t /*ord*/, void* /*art*/, void* /*ctx*/) { return SLC_OK; }
slc_err_t dummy_sink64(uint64_t /*ord*/, void* /*art*/, void* /*ctx*/) { return SLC_OK; }

/* 5. ByteGateCore creation (ACTIVE + 9th RawPtrList grow) & LeaseSlot resize OOM */
void test_byte_gate_oom() {
    /* 5a. Fresh engine + ACTIVE ByteGate create sweep (covers TimerHeap 0->16, ByteGate, LeaseSlot, cancel_table, RawPtrList 0->8) */
    uint64_t k_create = 0u;
    for (int persistent : {0, 1}) {
        bool succeeded = false;
        for (uint64_t fail_nth = 1u; fail_nth <= 32u; ++fail_nth) {
            slc_engine_t eng = make_clean_engine(1u);
            slc_gate_options_t gopts{};
            OOM_CHECK(slc_gate_options_init(&gopts, sizeof(gopts)) == SLC_OK);
            gopts.total_bytes = 4096;
            gopts.fast_reserve_bytes = 1024;
            gopts.deadline_mode = SLC_DEADLINE_MODE_ACTIVE;
            gopts.prealloc_lease_slots = 4u;

            slc_gate_t gate = reinterpret_cast<slc_gate_t>(static_cast<uintptr_t>(0x1));

            sluice_test_oom_track_begin();
            sluice_test_oom_arm(fail_nth, persistent);
            const slc_err_t rc = slc_gate_create_ex(eng, &gopts, &gate);
            sluice_test_oom_disarm();

            if (rc != SLC_OK) {
                OOM_CHECK(rc == SLC_ERR_NO_MEM || rc == SLC_ERR_THREAD_CREATE);
                OOM_CHECK(gate == nullptr);
                /* Engine teardown frees any TimerHeap capacity cached before later child OOM */
                OOM_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
                sluice_test_oom_report_t rep{};
                sluice_test_oom_track_end(&rep);
                check_clean_report("ByteGate::create_ex_rollback", fail_nth, persistent, rep);
            } else {
                OOM_CHECK(gate != nullptr);
                OOM_CHECK(slc_gate_destroy(gate) == SLC_OK);
                OOM_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
                sluice_test_oom_report_t rep{};
                sluice_test_oom_track_end(&rep);
                check_clean_report("ByteGate::create_ex_success", fail_nth, persistent, rep);
                k_create = fail_nth - 1u;
                succeeded = true;
                break;
            }
        }
        OOM_CHECK(succeeded);
        OOM_CHECK(k_create >= 5u);
    }

    /* 5b. 9th ByteGate creation hitting RawPtrList::add 8->16 growth OOM */
    {
        slc_engine_t eng = make_clean_engine(1u);
        std::vector<slc_gate_t> existing;
        for (int i = 0; i < 8; ++i) {
            slc_gate_t g = nullptr;
            OOM_CHECK(slc_gate_create(eng, 1024, 256, true, &g) == SLC_OK);
            existing.push_back(g);
        }
        bool succeeded = false;
        for (uint64_t fail_nth = 1u; fail_nth <= 16u; ++fail_nth) {
            slc_gate_t g9 = nullptr;
            sluice_test_oom_track_begin();
            sluice_test_oom_arm(fail_nth, 0);
            const slc_err_t rc = slc_gate_create(eng, 1024, 256, true, &g9);
            sluice_test_oom_disarm();
            if (rc != SLC_OK) {
                sluice_test_oom_report_t rep{};
                sluice_test_oom_track_end(&rep);
                OOM_CHECK(rc == SLC_ERR_NO_MEM);
                OOM_CHECK(g9 == nullptr);
                check_clean_report("ByteGate::9th_RawPtrList_grow", fail_nth, 0, rep);
            } else {
                OOM_CHECK(g9 != nullptr);
                OOM_CHECK(slc_gate_destroy(g9) == SLC_OK);
                sluice_test_oom_report_t rep{};
                sluice_test_oom_track_end(&rep);
                /* Note: RawPtrList's grown array (16 ptrs) is owned by eng; freed on eng destroy */
                OOM_CHECK(rep.double_free_count == 0u);
                OOM_CHECK(rep.live_count <= 1u);
                succeeded = true;
                break;
            }
        }
        OOM_CHECK(succeeded);
        for (slc_gate_t g : existing) {
            OOM_CHECK(slc_gate_destroy(g) == SLC_OK);
        }
        OOM_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
    }

    /* 5c. Runtime ByteGate LeaseSlot resize OOM: fast-path (byte_gate.cc:952) & slow-path (byte_gate.cc:1024) */
    {
        slc_engine_t eng = make_clean_engine(1u);
        slc_gate_options_t gopts{};
        OOM_CHECK(slc_gate_options_init(&gopts, sizeof(gopts)) == SLC_OK);
        gopts.total_bytes = 100;
        gopts.fast_reserve_bytes = 20;
        gopts.prealloc_lease_slots = 4u;
        slc_gate_t gate = nullptr;
        OOM_CHECK(slc_gate_create_ex(eng, &gopts, &gate) == SLC_OK);

        /* Fill all 4 preallocated lease slots */
        slc_lease_token_t leases[4] = {};
        for (int i = 0; i < 4; ++i) {
            slc_op_storage_t st{};
            slc_op_t op = nullptr;
            OOM_CHECK(slc_gate_acquire_async(gate, nullptr, static_cast<uint32_t>(i),
                                             SLC_LANE_FAST, 10, &st, &dummy_gate_cb, nullptr,
                                             &leases[i], &op) == SLC_OK);
            OOM_CHECK(leases[i] != 0u && op == nullptr);
        }

        /* 5th fast-path acquire must grow LeaseSlot[4 -> 8]: inject OOM */
        {
            slc_op_storage_t st{};
            slc_lease_token_t l5 = 99u;
            slc_op_t op5 = reinterpret_cast<slc_op_t>(static_cast<uintptr_t>(0x1));
            sluice_test_oom_track_begin();
            sluice_test_oom_arm(1u, 0);
            const slc_err_t rc = slc_gate_acquire_async(gate, nullptr, 4u, SLC_LANE_FAST, 10,
                                                        &st, &dummy_gate_cb, nullptr, &l5, &op5);
            sluice_test_oom_disarm();
            sluice_test_oom_report_t rep{};
            sluice_test_oom_track_end(&rep);
            OOM_CHECK(rc == SLC_ERR_NO_MEM);
            OOM_CHECK(l5 == 0u && op5 == nullptr);
            OOM_CHECK(rep.alloc_fail_count == 1u);
            check_clean_report("ByteGate::fast_path_slot_resize", 1u, 0, rep);
        }

        /* Now fill budget so next acquire takes slow path while active+queued == 4 */
        for (int i = 0; i < 4; ++i) {
            OOM_CHECK(slc_gate_release(gate, leases[i]) == SLC_OK);
        }
        slc_lease_token_t full_lease = 0u;
        {
            slc_op_storage_t st{};
            slc_op_t op = nullptr;
            OOM_CHECK(slc_gate_acquire_async(gate, nullptr, 0u, SLC_LANE_FAST, 100,
                                             &st, &dummy_gate_cb, nullptr,
                                             &full_lease, &op) == SLC_OK);
        }
        slc_op_storage_t qst[3]{};
        slc_op_t qop[3] = {};
        for (int i = 0; i < 3; ++i) {
            slc_lease_token_t l = 0u;
            OOM_CHECK(slc_gate_acquire_async(gate, nullptr, static_cast<uint32_t>(i + 1),
                                             SLC_LANE_FAST, 10, &qst[i], &dummy_gate_cb, nullptr,
                                             &l, &qop[i]) == SLC_PENDING);
        }
        /* active_leases_(1) + queued_ops_(3) == 4 == slots_cap_: 4th waiter triggers slow-path slot grow! */
        {
            slc_op_storage_t st{};
            slc_lease_token_t l = 99u;
            slc_op_t op = reinterpret_cast<slc_op_t>(static_cast<uintptr_t>(0x1));
            sluice_test_oom_track_begin();
            sluice_test_oom_arm(1u, 0);
            const slc_err_t rc = slc_gate_acquire_async(gate, nullptr, 99u, SLC_LANE_FAST, 10,
                                                        &st, &dummy_gate_cb, nullptr, &l, &op);
            sluice_test_oom_disarm();
            sluice_test_oom_report_t rep{};
            sluice_test_oom_track_end(&rep);
            OOM_CHECK(rc == SLC_ERR_NO_MEM);
            OOM_CHECK(l == 0u && op == nullptr);
            OOM_CHECK(rep.alloc_fail_count == 1u);
            check_clean_report("ByteGate::slow_path_slot_resize", 1u, 0, rep);
        }
        for (int i = 0; i < 3; ++i) {
            OOM_CHECK(slc_op_cancel(qop[i]));
        }
        OOM_CHECK(slc_gate_release(gate, full_lease) == SLC_OK);
        OOM_CHECK(slc_gate_destroy(gate) == SLC_OK);
        OOM_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
    }

    std::printf("[OOM_PASS] ByteGateCore create (1..%" PRIu64 "), RawPtrList grow & fast/slow LeaseSlot resize (0 leaks)\n",
                k_create);
}

/* 6. ResourceLaneCore creation (ACTIVE + LATENCY_HIST + init/destroy_permit) & runtime cancel_table grow OOM */
struct PermitTracker {
    std::atomic<uint32_t> inits{0u};
    std::atomic<uint32_t> destroys{0u};
};

slc_err_t permit_init_fn(uint32_t /*pid*/, void* uctx, void** out_pctx) {
    auto* pt = static_cast<PermitTracker*>(uctx);
    void* mem = std::malloc(32u);
    if (mem == nullptr) {
        return SLC_ERR_NO_MEM;
    }
    pt->inits.fetch_add(1u, std::memory_order_relaxed);
    *out_pctx = mem;
    return SLC_OK;
}

void permit_destroy_fn(uint32_t /*pid*/, void* uctx, void* pctx) {
    auto* pt = static_cast<PermitTracker*>(uctx);
    if (pctx != nullptr) {
        std::free(pctx);
        pt->destroys.fetch_add(1u, std::memory_order_relaxed);
    }
}

slc_err_t blocking_lane_leaf(uint32_t /*pid*/, void* /*pctx*/, void* lctx) {
    auto* bg = static_cast<BlockGate*>(lctx);
    std::unique_lock<std::mutex> lk(bg->mu);
    bg->entered = true;
    bg->cv.notify_all();
    bg->cv.wait(lk, [bg]() { return bg->release; });
    return SLC_OK;
}

void test_resource_lane_oom() {
    uint64_t k_create = 0u;
    for (int persistent : {0, 1}) {
        bool succeeded = false;
        for (uint64_t fail_nth = 1u; fail_nth <= 32u; ++fail_nth) {
            slc_engine_t eng = make_clean_engine(1u);
            PermitTracker pt;
            slc_lane_ops_t lops{};
            OOM_CHECK(slc_lane_ops_init(&lops, sizeof(lops)) == SLC_OK);
            lops.user_ctx = &pt;
            lops.init_permit = &permit_init_fn;
            lops.destroy_permit = &permit_destroy_fn;

            slc_lane_options_t opts{};
            OOM_CHECK(slc_lane_options_init(&opts, sizeof(opts)) == SLC_OK);
            opts.capacity_k = 3u;
            opts.fast_reserve_k = 1u;
            opts.ops = &lops;
            opts.deadline_mode = SLC_DEADLINE_MODE_ACTIVE;
            opts.flags = SLC_FLAG_LATENCY_HIST;

            slc_lane_t lane = reinterpret_cast<slc_lane_t>(static_cast<uintptr_t>(0x1));

            sluice_test_oom_track_begin();
            sluice_test_oom_arm(fail_nth, persistent);
            const slc_err_t rc = slc_lane_create_ex(eng, &opts, &lane);
            sluice_test_oom_disarm();

            if (rc != SLC_OK) {
                OOM_CHECK(rc == SLC_ERR_NO_MEM || rc == SLC_ERR_THREAD_CREATE);
                OOM_CHECK(lane == nullptr);
                OOM_CHECK_MSG(pt.inits.load() == pt.destroys.load(),
                              "Permit rollback mismatch: inits=%u destroys=%u",
                              pt.inits.load(), pt.destroys.load());
                OOM_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
                sluice_test_oom_report_t rep{};
                sluice_test_oom_track_end(&rep);
                check_clean_report("ResourceLane::create_ex_rollback", fail_nth, persistent, rep);
            } else {
                OOM_CHECK(lane != nullptr);
                OOM_CHECK(slc_lane_destroy(lane) == SLC_OK);
                OOM_CHECK(pt.inits.load() == 3u && pt.destroys.load() == 3u);
                OOM_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
                sluice_test_oom_report_t rep{};
                sluice_test_oom_track_end(&rep);
                check_clean_report("ResourceLane::create_ex_success", fail_nth, persistent, rep);
                k_create = fail_nth - 1u;
                succeeded = true;
                break;
            }
        }
        OOM_CHECK(succeeded);
        OOM_CHECK(k_create >= 8u); /* TimerHeap + Lane + Permits + cancel_table + ExecHistShards + 3*permit_init + RawPtrList */
    }

    /* 6b. Runtime GroupCancelSnapshotTable growth OOM in ResourceLaneCore::acquire_async (resource_lane.cc:1153) */
    {
        slc_engine_t eng = make_clean_engine(1u);
        slc_lane_options_t lopts{};
        OOM_CHECK(slc_lane_options_init(&lopts, sizeof(lopts)) == SLC_OK);
        lopts.capacity_k = 1u;
        lopts.fast_reserve_k = 0u;
        lopts.max_waiters_total = 0u; /* preallocates cancel_table cap=64 -> cap/2 == 32 */
        slc_lane_t lane = nullptr;
        OOM_CHECK(slc_lane_create_ex(eng, &lopts, &lane) == SLC_OK);

        slc_group_t grp = nullptr;
        OOM_CHECK(slc_group_create(eng, SLC_LANE_FAST, 0u, &grp) == SLC_OK);

        /* Hold permit 0 on a helper thread */
        BlockGate bg;
        slc_err_t holder_rc = SLC_ERR_INTERNAL;
        slc_err_t holder_leaf_rc = SLC_ERR_INTERNAL;
        std::thread holder([&]() {
            holder_rc = slc_lane_run_sync(lane, nullptr, 0u, SLC_LANE_FAST,
                                          &blocking_lane_leaf, &bg, &holder_leaf_rc);
        });
        {
            std::unique_lock<std::mutex> lk(bg.mu);
            bg.cv.wait(lk, [&bg]() { return bg.entered; });
        }

        /* Queue 32 group ops so queued_ops_ == 32 == cancel_table.cap / 2 */
        std::vector<slc_op_storage_t> storages(33u);
        std::vector<slc_op_t> ops(32u, nullptr);
        for (size_t i = 0u; i < 32u; ++i) {
            slc_err_t lrc = SLC_OK;
            OOM_CHECK(slc_lane_run_async(lane, grp, static_cast<uint32_t>(i), SLC_LANE_FAST,
                                         &storages[i], &dummy_lane_leaf, nullptr,
                                         &dummy_lane_done, nullptr, &lrc, &ops[i]) == SLC_PENDING);
        }

        /* 33rd group op forces cancel_table_.ensure_capacity_for_locked(33) -> inject OOM */
        {
            slc_err_t lrc = SLC_OK;
            slc_op_t op33 = reinterpret_cast<slc_op_t>(static_cast<uintptr_t>(0x1));
            sluice_test_oom_track_begin();
            sluice_test_oom_arm(1u, 0);
            const slc_err_t rc = slc_lane_run_async(lane, grp, 32u, SLC_LANE_FAST,
                                                    &storages[32], &dummy_lane_leaf, nullptr,
                                                    &dummy_lane_done, nullptr, &lrc, &op33);
            sluice_test_oom_disarm();
            sluice_test_oom_report_t rep{};
            sluice_test_oom_track_end(&rep);
            OOM_CHECK(rc == SLC_ERR_NO_MEM);
            OOM_CHECK(op33 == nullptr);
            OOM_CHECK(rep.alloc_fail_count == 1u);
            check_clean_report("ResourceLane::cancel_table_grow", 1u, 0, rep);
        }

        for (slc_op_t op : ops) {
            OOM_CHECK(slc_op_cancel(op));
        }
        {
            std::lock_guard<std::mutex> lk(bg.mu);
            bg.release = true;
        }
        bg.cv.notify_all();
        holder.join();
        OOM_CHECK(holder_rc == SLC_OK && holder_leaf_rc == SLC_OK);

        OOM_CHECK(slc_group_seal(grp) == SLC_OK);
        OOM_CHECK(slc_group_wait_sync(grp, nullptr, nullptr) == SLC_OK);
        OOM_CHECK(slc_group_destroy(grp) == SLC_OK);
        OOM_CHECK(slc_lane_destroy(lane) == SLC_OK);
        OOM_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
    }

    std::printf("[OOM_PASS] ResourceLaneCore create (1..%" PRIu64 ") & runtime cancel_table grow (0 leaks)\n",
                k_create);
}

/* 7. GroupCore creation OOM sweep (both soft_deadline_ms == 0 and > 0) */
void test_group_oom() {
    uint64_t k_seen = 0u;
    for (uint64_t soft_dl : {UINT64_C(0), UINT64_C(60000)}) {
        for (int persistent : {0, 1}) {
            bool succeeded = false;
            for (uint64_t fail_nth = 1u; fail_nth <= 16u; ++fail_nth) {
                slc_engine_t eng = make_clean_engine(1u);
                slc_group_t grp = reinterpret_cast<slc_group_t>(static_cast<uintptr_t>(0x1));

                sluice_test_oom_track_begin();
                sluice_test_oom_arm(fail_nth, persistent);
                const slc_err_t rc = slc_group_create(eng, SLC_LANE_FAST, soft_dl, &grp);
                sluice_test_oom_disarm();

                if (rc != SLC_OK) {
                    OOM_CHECK(rc == SLC_ERR_NO_MEM || rc == SLC_ERR_THREAD_CREATE);
                    OOM_CHECK(grp == nullptr);
                    OOM_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
                    sluice_test_oom_report_t rep{};
                    sluice_test_oom_track_end(&rep);
                    check_clean_report("GroupCore::create_rollback", fail_nth, persistent, rep);
                } else {
                    OOM_CHECK(grp != nullptr);
                    OOM_CHECK(slc_group_seal(grp) == SLC_OK);
                    OOM_CHECK(slc_group_wait_sync(grp, nullptr, nullptr) == SLC_OK);
                    OOM_CHECK(slc_group_destroy(grp) == SLC_OK);
                    OOM_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
                    sluice_test_oom_report_t rep{};
                    sluice_test_oom_track_end(&rep);
                    check_clean_report("GroupCore::create_success", fail_nth, persistent, rep);
                    if (fail_nth - 1u > k_seen) {
                        k_seen = fail_nth - 1u;
                    }
                    succeeded = true;
                    break;
                }
            }
            OOM_CHECK(succeeded);
        }
    }
    OOM_CHECK(k_seen >= 3u); /* GroupCore + RawPtrList + TimerHeap::Entry[] */
    std::printf("[OOM_PASS] GroupCore::create (deadline=0 & deadline>0) sweep: 1..%" PRIu64 " (0 leaks)\n",
                k_seen);
}

/* 8. OrderedCommitterCore creation OOM sweep: legacy create() & streaming create_ex() with ready_cq */
void test_committer_oom() {
    uint64_t k_legacy = 0u;
    uint64_t k_stream = 0u;

    /* 8a. Legacy slc_committer_create */
    for (int persistent : {0, 1}) {
        bool succeeded = false;
        for (uint64_t fail_nth = 1u; fail_nth <= 16u; ++fail_nth) {
            slc_engine_t eng = make_clean_engine(1u);
            slc_committer_t comm = reinterpret_cast<slc_committer_t>(static_cast<uintptr_t>(0x1));

            sluice_test_oom_track_begin();
            sluice_test_oom_arm(fail_nth, persistent);
            const slc_err_t rc = slc_committer_create(eng, 16u, 8u, &dummy_sink32, nullptr, nullptr, &comm);
            sluice_test_oom_disarm();

            if (rc != SLC_OK) {
                OOM_CHECK(rc == SLC_ERR_NO_MEM);
                OOM_CHECK(comm == nullptr);
                OOM_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
                sluice_test_oom_report_t rep{};
                sluice_test_oom_track_end(&rep);
                check_clean_report("Committer::create_rollback", fail_nth, persistent, rep);
            } else {
                OOM_CHECK(comm != nullptr);
                OOM_CHECK(slc_committer_destroy(comm) == SLC_OK);
                OOM_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
                sluice_test_oom_report_t rep{};
                sluice_test_oom_track_end(&rep);
                check_clean_report("Committer::create_success", fail_nth, persistent, rep);
                k_legacy = fail_nth - 1u;
                succeeded = true;
                break;
            }
        }
        OOM_CHECK(succeeded);
        OOM_CHECK(k_legacy >= 3u); /* Committer + Slot[] + RawPtrList */
    }

    /* 8b. Streaming slc_committer_create_ex with MANUAL_PULL + ready_cq (verifies ready_cq binding rollback!) */
    for (int persistent : {0, 1}) {
        bool succeeded = false;
        for (uint64_t fail_nth = 1u; fail_nth <= 16u; ++fail_nth) {
            slc_engine_t eng = make_clean_engine(1u);
            slc_cq_options_t cq_opts{};
            OOM_CHECK(slc_cq_options_init(&cq_opts, sizeof(cq_opts)) == SLC_OK);
            slc_cq_t cq = nullptr;
            OOM_CHECK(slc_cq_create(&cq_opts, &cq) == SLC_OK);
            slc_cq_node_t ready_node{};
            OOM_CHECK(slc_cq_node_init(&ready_node, sizeof(ready_node)) == SLC_OK);

            slc_committer_options_t copts{};
            OOM_CHECK(slc_committer_options_init(&copts, sizeof(copts)) == SLC_OK);
            copts.total_items = 0u; /* unbounded streaming */
            copts.max_reorder_window = 8u;
            copts.drain_mode = SLC_COMMITTER_DRAIN_MANUAL_PULL;
            copts.sink_fn = &dummy_sink64;
            copts.ready_cq_or_null = cq;
            copts.ready_node_or_null = &ready_node;

            slc_committer_t comm = reinterpret_cast<slc_committer_t>(static_cast<uintptr_t>(0x1));

            sluice_test_oom_track_begin();
            sluice_test_oom_arm(fail_nth, persistent);
            const slc_err_t rc = slc_committer_create_ex(eng, &copts, &comm);
            sluice_test_oom_disarm();

            if (rc != SLC_OK) {
                OOM_CHECK(rc == SLC_ERR_NO_MEM);
                OOM_CHECK(comm == nullptr);
                /* Must be able to destroy CQ immediately (proves ready_cq binding was rolled back!) */
                OOM_CHECK(slc_cq_close(cq) == SLC_OK);
                OOM_CHECK(slc_cq_destroy(cq) == SLC_OK);
                OOM_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
                sluice_test_oom_report_t rep{};
                sluice_test_oom_track_end(&rep);
                check_clean_report("Committer::create_ex_rollback", fail_nth, persistent, rep);
            } else {
                OOM_CHECK(comm != nullptr);
                OOM_CHECK(slc_committer_destroy(comm) == SLC_OK);
                OOM_CHECK(slc_cq_close(cq) == SLC_OK);
                OOM_CHECK(slc_cq_destroy(cq) == SLC_OK);
                OOM_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
                sluice_test_oom_report_t rep{};
                sluice_test_oom_track_end(&rep);
                check_clean_report("Committer::create_ex_success", fail_nth, persistent, rep);
                k_stream = fail_nth - 1u;
                succeeded = true;
                break;
            }
        }
        OOM_CHECK(succeeded);
        OOM_CHECK(k_stream >= 3u); /* Committer + Slot[] + RawPtrList */
    }

    std::printf("[OOM_PASS] OrderedCommitterCore legacy (1..%" PRIu64 ") & streaming create_ex (1..%" PRIu64
                ") sweeps (0 leaks)\n",
                k_legacy, k_stream);
}

/* 9. TimerCore creation OOM sweep + 17th timer hitting TimerHeap::Entry[] 16->32 growth OOM */
void test_timer_core_oom() {
    uint64_t k_create = 0u;
    for (int persistent : {0, 1}) {
        bool succeeded = false;
        for (uint64_t fail_nth = 1u; fail_nth <= 16u; ++fail_nth) {
            slc_engine_t eng = make_clean_engine(1u);
            slc_timer_options_t topts{};
            OOM_CHECK(slc_timer_options_init(&topts, sizeof(topts)) == SLC_OK);
            topts.cb_or_null = &dummy_timer_cb;
            slc_timer_t timer = reinterpret_cast<slc_timer_t>(static_cast<uintptr_t>(0x1));

            sluice_test_oom_track_begin();
            sluice_test_oom_arm(fail_nth, persistent);
            const slc_err_t rc = slc_timer_create(eng, &topts, &timer);
            sluice_test_oom_disarm();

            if (rc != SLC_OK) {
                OOM_CHECK(rc == SLC_ERR_NO_MEM || rc == SLC_ERR_THREAD_CREATE);
                OOM_CHECK(timer == nullptr);
                OOM_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
                sluice_test_oom_report_t rep{};
                sluice_test_oom_track_end(&rep);
                check_clean_report("TimerCore::create_rollback", fail_nth, persistent, rep);
            } else {
                OOM_CHECK(timer != nullptr);
                OOM_CHECK(slc_timer_destroy(timer) == SLC_OK);
                OOM_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
                sluice_test_oom_report_t rep{};
                sluice_test_oom_track_end(&rep);
                check_clean_report("TimerCore::create_success", fail_nth, persistent, rep);
                k_create = fail_nth - 1u;
                succeeded = true;
                break;
            }
        }
        OOM_CHECK(succeeded);
        OOM_CHECK(k_create >= 3u); /* TimerCore + TimerHeap::Entry[] + RawPtrList */
    }

    /* 9b. 17th TimerCore creation hits TimerHeap::ensure_capacity_locked (16->32) & RawPtrList (16->32) OOM */
    {
        slc_engine_t eng = make_clean_engine(1u);
        slc_timer_options_t topts{};
        OOM_CHECK(slc_timer_options_init(&topts, sizeof(topts)) == SLC_OK);
        topts.cb_or_null = &dummy_timer_cb;
        std::vector<slc_timer_t> timers;
        for (int i = 0; i < 16; ++i) {
            slc_timer_t t = nullptr;
            OOM_CHECK(slc_timer_create(eng, &topts, &t) == SLC_OK);
            timers.push_back(t);
        }

        bool succeeded = false;
        uint64_t k_grow = 0u;
        for (uint64_t fail_nth = 1u; fail_nth <= 16u; ++fail_nth) {
            slc_timer_t t17 = nullptr;
            sluice_test_oom_track_begin();
            sluice_test_oom_arm(fail_nth, 0);
            const slc_err_t rc = slc_timer_create(eng, &topts, &t17);
            sluice_test_oom_disarm();
            if (rc != SLC_OK) {
                OOM_CHECK(rc == SLC_ERR_NO_MEM);
                OOM_CHECK(t17 == nullptr);
                sluice_test_oom_report_t rep{};
                sluice_test_oom_track_end(&rep);
                OOM_CHECK(rep.double_free_count == 0u);
                OOM_CHECK(rep.table_overflow == 0u);
                /* At most 1 engine-retained TimerHeap::Entry[32] buffer if reserve_slot succeeded before register_timer failed */
                OOM_CHECK(rep.live_count <= 1u);
            } else {
                OOM_CHECK(t17 != nullptr);
                OOM_CHECK(slc_timer_destroy(t17) == SLC_OK);
                sluice_test_oom_report_t rep{};
                sluice_test_oom_track_end(&rep);
                OOM_CHECK(rep.double_free_count == 0u);
                k_grow = fail_nth - 1u;
                succeeded = true;
                break;
            }
        }
        OOM_CHECK(succeeded);
        OOM_CHECK(k_grow >= 2u);
        for (slc_timer_t t : timers) {
            OOM_CHECK(slc_timer_destroy(t) == SLC_OK);
        }
        OOM_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
    }

    /* 9c. EngineCore::timer_arm_op lazy slot reservation OOM on fresh Engine */
    {
        bool succeeded = false;
        for (uint64_t fail_nth = 1u; fail_nth <= 8u; ++fail_nth) {
            slc_engine_t eng = make_clean_engine(1u);
            slc_op_storage_t st{};
            slc_op_t op = reinterpret_cast<slc_op_t>(static_cast<uintptr_t>(0x1));

            sluice_test_oom_track_begin();
            sluice_test_oom_arm(fail_nth, 0);
            const slc_err_t rc = slc_timer_arm_op(eng, 60000u, SLC_TIMER_ARM_RELATIVE_MS,
                                                  nullptr, &st, &dummy_timer_cb, nullptr, &op);
            sluice_test_oom_disarm();

            if (rc != SLC_PENDING) {
                OOM_CHECK(rc == SLC_ERR_NO_MEM || rc == SLC_ERR_THREAD_CREATE);
                OOM_CHECK(op == nullptr);
                OOM_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
                sluice_test_oom_report_t rep{};
                sluice_test_oom_track_end(&rep);
                check_clean_report("Engine::timer_arm_op_slot_oom", fail_nth, 0, rep);
            } else {
                OOM_CHECK(op != nullptr);
                OOM_CHECK(slc_op_cancel(op));
                OOM_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
                sluice_test_oom_report_t rep{};
                sluice_test_oom_track_end(&rep);
                check_clean_report("Engine::timer_arm_op_success", fail_nth, 0, rep);
                succeeded = true;
                break;
            }
        }
        OOM_CHECK(succeeded);
    }

    std::printf("[OOM_PASS] TimerCore create (1..%" PRIu64 "), 17th TimerHeap grow & timer_arm_op slot OOM (0 leaks)\n",
                k_create);
}

/* 10. SLUICE_1.9 std::nothrow sites: max_window_watches > 16, max_cancel_groups, post_batch Phase 3 OOM */
void test_sluice_1_9_oom() {
    /* 10a. OrderedCommitterCore::create_ex with max_window_watches = 64 (> 16 inline slots -> heap WatchSlot[]) */
    uint64_t k_comm_w = 0u;
    for (int persistent : {0, 1}) {
        bool succeeded = false;
        for (uint64_t fail_nth = 1u; fail_nth <= 16u; ++fail_nth) {
            slc_engine_t eng = make_clean_engine(1u);
            slc_committer_options_t copts{};
            OOM_CHECK(slc_committer_options_init(&copts, sizeof(copts)) == SLC_OK);
            copts.total_items = 0u;
            copts.max_reorder_window = 8u;
            copts.drain_mode = SLC_COMMITTER_DRAIN_MANUAL_PULL;
            copts.sink_fn = &dummy_sink64;
            copts.max_window_watches = 64u;
            slc_committer_t comm = reinterpret_cast<slc_committer_t>(static_cast<uintptr_t>(0x1));

            sluice_test_oom_track_begin();
            sluice_test_oom_arm(fail_nth, persistent);
            const slc_err_t rc = slc_committer_create_ex(eng, &copts, &comm);
            sluice_test_oom_disarm();

            if (rc != SLC_OK) {
                OOM_CHECK(rc == SLC_ERR_NO_MEM);
                OOM_CHECK(comm == nullptr);
                OOM_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
                sluice_test_oom_report_t rep{};
                sluice_test_oom_track_end(&rep);
                check_clean_report("SLUICE_1.9::Committer_watch_slots_rollback", fail_nth, persistent, rep);
            } else {
                OOM_CHECK(comm != nullptr);
                OOM_CHECK(slc_committer_destroy(comm) == SLC_OK);
                OOM_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
                sluice_test_oom_report_t rep{};
                sluice_test_oom_track_end(&rep);
                check_clean_report("SLUICE_1.9::Committer_watch_slots_success", fail_nth, persistent, rep);
                k_comm_w = fail_nth - 1u;
                succeeded = true;
                break;
            }
        }
        OOM_CHECK(succeeded);
        OOM_CHECK(k_comm_w >= 4u); /* Committer + Slot[] + WatchSlot[64] + RawPtrList */
    }

    /* 10b. ByteGateCore & ResourceLaneCore create_ex with explicit max_cancel_groups = 128 */
    uint64_t k_gate_cg = 0u;
    uint64_t k_lane_cg = 0u;
    for (int persistent : {0, 1}) {
        bool gate_ok = false;
        for (uint64_t fail_nth = 1u; fail_nth <= 24u; ++fail_nth) {
            slc_engine_t eng = make_clean_engine(1u);
            slc_gate_options_t gopts{};
            OOM_CHECK(slc_gate_options_init(&gopts, sizeof(gopts)) == SLC_OK);
            gopts.total_bytes = 4096;
            gopts.fast_reserve_bytes = 1024;
            gopts.max_cancel_groups = 128u;
            slc_gate_t gate = reinterpret_cast<slc_gate_t>(static_cast<uintptr_t>(0x1));

            sluice_test_oom_track_begin();
            sluice_test_oom_arm(fail_nth, persistent);
            const slc_err_t rc = slc_gate_create_ex(eng, &gopts, &gate);
            sluice_test_oom_disarm();

            if (rc != SLC_OK) {
                OOM_CHECK(rc == SLC_ERR_NO_MEM);
                OOM_CHECK(gate == nullptr);
                OOM_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
                sluice_test_oom_report_t rep{};
                sluice_test_oom_track_end(&rep);
                check_clean_report("SLUICE_1.9::ByteGate_max_cancel_groups_rollback", fail_nth, persistent, rep);
            } else {
                OOM_CHECK(gate != nullptr);
                OOM_CHECK(slc_gate_destroy(gate) == SLC_OK);
                OOM_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
                sluice_test_oom_report_t rep{};
                sluice_test_oom_track_end(&rep);
                check_clean_report("SLUICE_1.9::ByteGate_max_cancel_groups_success", fail_nth, persistent, rep);
                k_gate_cg = fail_nth - 1u;
                gate_ok = true;
                break;
            }
        }
        OOM_CHECK(gate_ok);
        OOM_CHECK(k_gate_cg >= 4u);

        bool lane_ok = false;
        for (uint64_t fail_nth = 1u; fail_nth <= 24u; ++fail_nth) {
            slc_engine_t eng = make_clean_engine(1u);
            slc_lane_options_t lopts{};
            OOM_CHECK(slc_lane_options_init(&lopts, sizeof(lopts)) == SLC_OK);
            lopts.capacity_k = 2u;
            lopts.fast_reserve_k = 1u;
            lopts.max_cancel_groups = 128u;
            slc_lane_t lane = reinterpret_cast<slc_lane_t>(static_cast<uintptr_t>(0x1));

            sluice_test_oom_track_begin();
            sluice_test_oom_arm(fail_nth, persistent);
            const slc_err_t rc = slc_lane_create_ex(eng, &lopts, &lane);
            sluice_test_oom_disarm();

            if (rc != SLC_OK) {
                OOM_CHECK(rc == SLC_ERR_NO_MEM);
                OOM_CHECK(lane == nullptr);
                OOM_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
                sluice_test_oom_report_t rep{};
                sluice_test_oom_track_end(&rep);
                check_clean_report("SLUICE_1.9::ResourceLane_max_cancel_groups_rollback", fail_nth, persistent, rep);
            } else {
                OOM_CHECK(lane != nullptr);
                OOM_CHECK(slc_lane_destroy(lane) == SLC_OK);
                OOM_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
                sluice_test_oom_report_t rep{};
                sluice_test_oom_track_end(&rep);
                check_clean_report("SLUICE_1.9::ResourceLane_max_cancel_groups_success", fail_nth, persistent, rep);
                k_lane_cg = fail_nth - 1u;
                lane_ok = true;
                break;
            }
        }
        OOM_CHECK(lane_ok);
        OOM_CHECK(k_lane_cg >= 4u);
    }

    /* 10c. slc_engine_post_batch Phase 3 partial allocation failure:
     * exact prefix commit + suffix rollback (intrusive nodes returned to Idle, pooled destroy_ctx NOT called). */
    {
        slc_engine_t eng = make_clean_engine(1u);
        BlockGate bg;
        OOM_CHECK(slc_engine_post(eng, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST,
                                  &blocking_work_fn, &bg, nullptr) == SLC_OK);
        {
            std::unique_lock<std::mutex> lk(bg.mu);
            bg.cv.wait(lk, [&bg]() { return bg.entered; });
        }

        /* Drain all 16 prewarmed free_nodes_ so every pooled item in post_batch allocates via nothrow */
        std::atomic<int> done_cnt{0};
        for (int i = 0; i < 16; ++i) {
            OOM_CHECK(slc_engine_post(eng, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST,
                                      &counting_work_fn, &done_cnt, nullptr) == SLC_OK);
        }

        slc_task_node_t nodes[3];
        for (int i = 0; i < 3; ++i) {
            OOM_CHECK(slc_task_node_init(&nodes[i], sizeof(nodes[i])) == SLC_OK);
        }

        /* Mixed batch: [0]=intrusive, [1]=pooled(alloc #1 OK), [2]=intrusive,
         *              [3]=pooled(alloc #2 OOM!), [4]=intrusive(must roll back to Idle) */
        slc_engine_batch_item_t items[5]{};
        items[0].node_or_null = &nodes[0];
        items[0].fn = &counting_work_fn;
        items[0].task_ctx = &done_cnt;
        items[0].prio = SLC_PRIO_P1_COMPUTE;
        items[0].lane_cls = SLC_LANE_FAST;

        items[1].node_or_null = nullptr;
        items[1].fn = &counting_work_fn;
        items[1].task_ctx = &done_cnt;
        items[1].destroy_ctx = &fail_if_called_destroy;
        items[1].prio = SLC_PRIO_P1_COMPUTE;
        items[1].lane_cls = SLC_LANE_FAST;

        items[2].node_or_null = &nodes[1];
        items[2].fn = &counting_work_fn;
        items[2].task_ctx = &done_cnt;
        items[2].prio = SLC_PRIO_P1_COMPUTE;
        items[2].lane_cls = SLC_LANE_FAST;

        items[3].node_or_null = nullptr;
        items[3].fn = &counting_work_fn;
        items[3].task_ctx = &done_cnt;
        items[3].destroy_ctx = &fail_if_called_destroy;
        items[3].prio = SLC_PRIO_P1_COMPUTE;
        items[3].lane_cls = SLC_LANE_FAST;

        items[4].node_or_null = &nodes[2];
        items[4].fn = &counting_work_fn;
        items[4].task_ctx = &done_cnt;
        items[4].prio = SLC_PRIO_P1_COMPUTE;
        items[4].lane_cls = SLC_LANE_FAST;

        size_t submitted = 99u;
        sluice_test_oom_track_begin();
        sluice_test_oom_arm(2u, 0); /* Phase 3: 1st pooled alloc succeeds, 2nd fails -> frees 1st & rolls back [1..4] */
        const slc_err_t rc = slc_engine_post_batch(eng, items, 5u, &submitted);
        sluice_test_oom_disarm();
        sluice_test_oom_report_t rep{};
        sluice_test_oom_track_end(&rep);

        OOM_CHECK(rc == SLC_ERR_NO_MEM);
        /* Phase 2 committed [0] (intrusive); Phase 3 OOM rolled back [1..4] with 0 leaks */
        OOM_CHECK_MSG(submitted == 1u, "post_batch Phase 3 OOM expected Phase 2 prefix submitted=1, got %zu", submitted);
        OOM_CHECK(rep.alloc_fail_count == 1u);
        check_clean_report("SLUICE_1.9::Engine_post_batch_phase3_oom", 2u, 0, rep);

        /* Verify both suffix intrusive nodes (nodes[1], nodes[2]) were rolled back to Idle */
        OOM_CHECK(slc_engine_post_node(eng, &nodes[1], SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST,
                                       &counting_work_fn, &done_cnt, nullptr) == SLC_OK);
        OOM_CHECK(slc_engine_post_node(eng, &nodes[2], SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST,
                                       &counting_work_fn, &done_cnt, nullptr) == SLC_OK);

        {
            std::lock_guard<std::mutex> lk(bg.mu);
            bg.release = true;
        }
        bg.cv.notify_all();
        OOM_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
        OOM_CHECK_MSG(done_cnt.load(std::memory_order_acquire) == 19,
                      "expected 16 + 1 prefix + 2 reposted = 19 tasks, got %d",
                      done_cnt.load(std::memory_order_acquire));
    }

    std::printf("[OOM_PASS] SLUICE_1.9 WatchSlot[64] (1..%" PRIu64 "), max_cancel_groups (gate 1..%" PRIu64
                ", lane 1..%" PRIu64 ") & post_batch Phase 3 partial OOM (0 leaks)\n",
                k_comm_w, k_gate_cg, k_lane_cg);
}

/* Pre-warm glibc NPTL stack_cache (2 worker threads + 1 timer thread) so glibc's
 * internal DTV/TCB cache is already populated and never false-positives as a Sluice leak. */
void warm_glibc_pthread_stack_cache() {
    slc_engine_t eng = make_clean_engine(2u);
    slc_timer_options_t topts{};
    OOM_CHECK(slc_timer_options_init(&topts, sizeof(topts)) == SLC_OK);
    topts.cb_or_null = &dummy_timer_cb;
    slc_timer_t timer = nullptr;
    OOM_CHECK(slc_timer_create(eng, &topts, &timer) == SLC_OK);
    OOM_CHECK(slc_timer_destroy(timer) == SLC_OK);
    OOM_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
}

} // namespace

int main() {
    if (sluice_test_oom_injection_supported() == 0) {
        std::printf("[OOM_SKIP] malloc OOM interposition inactive on this platform/sanitizer build.\n");
        return 0;
    }

    warm_glibc_pthread_stack_cache();
    test_interposer_primitives();
    test_engine_and_trace_ring_oom();
    test_engine_post_slow_path_oom();
    test_cq_oom();
    test_byte_gate_oom();
    test_resource_lane_oom();
    test_group_oom();
    test_committer_oom();
    test_timer_core_oom();
    test_sluice_1_9_oom();

    std::printf("ALL OOM FAULT-INJECTION SWEEPS PASSED (all src/ std::nothrow sites including SLUICE_1.9 exercised, 0 crashes, 0 double-frees, 0 leaks).\n");
    return 0;
}
