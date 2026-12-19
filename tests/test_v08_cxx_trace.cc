/*
 * First-class C++17/20 (-fno-exceptions -fno-rtti -DSLUICE_CXX_FORBID_HEAP_ALLOC=1)
 * test for SLUICE_1.6 TraceRing wrappers.
 */

#include <sluice/cxx.hpp>

extern "C" uint64_t sluice_test_malloc_calls() noexcept;
extern "C" int sluice_test_alloc_interpose_active() noexcept;

#include <array>
#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <thread>

using namespace sluice::cxx;

#define CXX_TR_CHECK(cond)                                                 \
    do {                                                                   \
        if (!(cond)) {                                                     \
            std::fprintf(stderr, "test_v08_cxx_trace FAILED %s:%d: %s\n",  \
                         __FILE__, __LINE__, #cond);                       \
            std::abort();                                                  \
        }                                                                  \
    } while (0)

static void noop_gate_cb(void* ctx, slc_err_t ec, slc_lease_token_t lease) noexcept {
    auto* out = static_cast<slc_err_t*>(ctx);
    (void)lease;
    if (out != nullptr) {
        *out = ec;
    }
}

static void noop_work(uint32_t, void*, void*) noexcept {}

int main(int argc, char** argv) {
    bool require_measured = false;
    for (int i = 1; i < argc; ++i) {
        if (std::strcmp(argv[i], "--require-measured") == 0) {
            require_measured = true;
        }
    }

    static_assert(std::is_aggregate_v<EngineConfig>);
    static_assert(std::is_aggregate_v<OpAttrs>);
    static_assert(sizeof(slc_trace_event_t) == 64u);
    static_assert(has_flag(TraceMask::wait_diag, TraceMask::gate));
    static_assert(has_flag(TraceMask::all, TraceMask::fast_path));
    static_assert(!has_flag(TraceMask::wait_diag, TraceMask::fast_path));

    const bool interpose_active = sluice_test_alloc_interpose_active() != 0;
    if (require_measured) {
        CXX_TR_CHECK(interpose_active);
    }

    EngineConfig ecfg{};
    ecfg.compute_threads = 2u;
    ecfg.trace_ring_capacity = 256u;
    ecfg.trace_init_mask = TraceMask::wait_diag;
    auto eng_r = Engine::create(ecfg);
    CXX_TR_CHECK(eng_r.has_value());
    Engine eng = std::move(*eng_r);

    auto m0 = eng.trace_mask();
    CXX_TR_CHECK(m0.has_value() && *m0 == TraceMask::wait_diag);

    auto g_r = ByteGate::create(eng, 100, 0, false);
    CXX_TR_CHECK(g_r.has_value());
    ByteGate gate = std::move(*g_r);

    auto g_hold = gate.try_acquire(LaneClass::fast, 100);
    CXX_TR_CHECK(g_hold.has_value());

    std::array<slc_trace_event_t, 64> evbuf{};
    TaskNode node{};

    /* Warm up both Engine workers (cold Darwin TLV init) and main-thread TLS before measuring */
    {
        (void)current_thread_context();
        std::atomic<int> ready{0};
        std::atomic<bool> go{false};
        struct BarrierCtx { std::atomic<int>* r; std::atomic<bool>* g; } bctx{&ready, &go};
        auto barrier_fn = [](uint32_t, void*, void* raw) noexcept {
            auto* b = static_cast<BarrierCtx*>(raw);
            b->r->fetch_add(1, std::memory_order_release);
            while (!b->g->load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
        };
        auto wg_r = TaskGroup::create(eng, LaneClass::fast, 0u);
        CXX_TR_CHECK(wg_r.has_value());
        CXX_TR_CHECK(wg_r->submit_raw(0u, Priority::p1_compute, +barrier_fn, &bctx, nullptr).has_value());
        CXX_TR_CHECK(wg_r->submit_raw(1u, Priority::p1_compute, +barrier_fn, &bctx, nullptr).has_value());
        while (ready.load(std::memory_order_acquire) < 2) {
            std::this_thread::yield();
        }
        go.store(true, std::memory_order_release);
        CXX_TR_CHECK(wg_r->seal().has_value());
        CXX_TR_CHECK(wg_r->wait_sync().has_value());
        CXX_TR_CHECK(wg_r->close().has_value());
        (void)eng.drain_trace(Span<slc_trace_event_t>(evbuf.data(), evbuf.size()));
    }

    const uint64_t allocs_before = sluice_test_malloc_calls();

    CXX_TR_CHECK(eng.post_node_raw(node, Priority::p1_compute, LaneClass::fast,
                                   &noop_work, nullptr, nullptr).has_value());

    OpAttrs attrs{};
    attrs.trace_id = UINT64_C(0xCAFEBABE00001234);
    slc_op_storage_t storage{};
    slc_err_t cb_ec = SLC_OK;
    slc_lease_token_t lease2 = 0u;
    slc_op_t op = nullptr;
    slc_op_attrs_t raw_attrs{};
    CXX_TR_CHECK(attrs.to_raw(raw_attrs).has_value());
    CXX_TR_CHECK(slc_gate_acquire_async_ex(gate.native_handle(), nullptr, 7u,
                                           SLC_LANE_FAST, 50, &raw_attrs, &storage,
                                           &noop_gate_cb, &cb_ec, &lease2, &op) == SLC_PENDING);
    CXX_TR_CHECK(slc_op_cancel(op));
    CXX_TR_CHECK(cb_ec == SLC_ERR_CANCELLED);

    CXX_TR_CHECK(eng.set_trace_mask(TraceMask::all).has_value());
    auto m1 = eng.trace_mask();
    CXX_TR_CHECK(m1.has_value() && *m1 == TraceMask::all);

    auto drained = eng.drain_trace(Span<slc_trace_event_t>(evbuf.data(), evbuf.size()));
    CXX_TR_CHECK(drained.has_value());
    CXX_TR_CHECK(drained->count > 0u);
    CXX_TR_CHECK(drained->dropped_total == 0u);

    const uint64_t allocs_after = sluice_test_malloc_calls();
    if (interpose_active) {
        CXX_TR_CHECK(allocs_after == allocs_before);
    }

    bool saw_trace_id = false;
    bool saw_cancel_link = false;
    uint64_t trig_cid = 0u;
    for (std::size_t i = 0; i < drained->count; ++i) {
        const auto& ev = evbuf[i];
        if (ev.trace_id == UINT64_C(0xCAFEBABE00001234) &&
            static_cast<TraceEventKind>(ev.kind) == TraceEventKind::waiting &&
            static_cast<WaitReason>(ev.wait_reason) == WaitReason::gate_budget) {
            saw_trace_id = true;
        }
        if (static_cast<TraceEventKind>(ev.kind) == TraceEventKind::cancel_trigger &&
            static_cast<TraceCancelSource>(ev.cancel_source) == TraceCancelSource::op_cancel_api) {
            trig_cid = ev.cause_id;
        }
        if (static_cast<TraceEventKind>(ev.kind) == TraceEventKind::cancelled &&
            trig_cid != 0u && ev.cause_id == trig_cid &&
            ev.trace_id == UINT64_C(0xCAFEBABE00001234)) {
            saw_cancel_link = true;
        }
    }
    CXX_TR_CHECK(saw_trace_id);
    CXX_TR_CHECK(saw_cancel_link);

    CXX_TR_CHECK(g_hold->reset().has_value());
    CXX_TR_CHECK(gate.close().has_value());
    CXX_TR_CHECK(eng.close().has_value());

    std::printf("test_v08_cxx_trace passed (alloc_interpose=%d, drained=%zu, zero_alloc=%s)\n",
                interpose_active ? 1 : 0, drained->count,
                interpose_active ? "MEASURED" : "SKIP");
    return 0;
}
