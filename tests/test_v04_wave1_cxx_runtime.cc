#include <sluice/cxx.hpp>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <mutex>
#include <thread>
#include <vector>

extern "C" uint64_t sluice_test_malloc_calls() noexcept;
extern "C" uint64_t sluice_test_free_calls() noexcept;
extern "C" int sluice_test_alloc_interpose_active() noexcept;

#define RT_CHECK(cond)                                                          \
    do {                                                                        \
        if (!(cond)) {                                                          \
            std::fprintf(stderr, "RT CHECK FAILED at %s:%d: %s\n",              \
                         __FILE__, __LINE__, #cond);                            \
            std::abort();                                                       \
        }                                                                       \
    } while (0)

int main() {
    using namespace sluice::cxx;

    const int interpose = sluice_test_alloc_interpose_active();

    EngineConfig ecfg{};
    ecfg.compute_threads = 4u;
    auto eng_r = Engine::create(ecfg);
    RT_CHECK(eng_r.has_value());
    Engine eng = std::move(*eng_r);

    // 1. C++ ByteGate::try_acquire zero-alloc
    {
        GateConfig gcfg{};
        gcfg.total_bytes = 4096;
        gcfg.prealloc_lease_slots = 32u;
        auto gate_r = ByteGate::create_ex(eng, gcfg);
        RT_CHECK(gate_r.has_value());
        ByteGate gate = std::move(*gate_r);

        /* Warm up main-thread TLS (GCC emutls / macOS dyld lazy TLV) before sampling m0.
         * try_acquire() alone does not touch g_tls_slot, so query in_worker_thread(). */
        RT_CHECK(!eng.in_worker_thread());
        {
            auto warm = gate.try_acquire(LaneClass::fast, 256);
            RT_CHECK(warm.has_value());
            RT_CHECK(warm->reset().has_value());
        }

        const uint64_t m0 = sluice_test_malloc_calls();
        const uint64_t f0 = sluice_test_free_calls();
        for (int i = 0; i < 128; ++i) {
            auto l = gate.try_acquire(LaneClass::fast, 256);
            RT_CHECK(l.has_value());
            RT_CHECK(l->reset().has_value());
        }
        const uint64_t m1 = sluice_test_malloc_calls();
        const uint64_t f1 = sluice_test_free_calls();
        if (interpose) {
            RT_CHECK(m1 == m0 && f1 == f0);
        }
    }

    // 2. C++ Engine::post_node 2048 burst zero-alloc + negative control
    {
        constexpr std::size_t kBurst = 2048u;
        std::vector<TaskNode> nodes(kBurst);
        std::vector<InPlaceTaskStorage<32u>> slots(kBurst);

        std::mutex mu;
        std::condition_variable cv;
        int entered = 0;
        bool go = false;
        TaskNode bnodes[4];
        InPlaceTaskStorage<64u> bslots[4];
        for (int i = 0; i < 4; ++i) {
            RT_CHECK(eng.post_node(bnodes[i], bslots[i], Priority::p1_compute, LaneClass::fast,
                                   [&]() noexcept {
                                       std::unique_lock<std::mutex> lk(mu);
                                       entered += 1;
                                       cv.notify_all();
                                       cv.wait(lk, [&]() { return go; });
                                   }).has_value());
        }
        {
            std::unique_lock<std::mutex> lk(mu);
            cv.wait(lk, [&]() { return entered == 4; });
        }

        std::atomic<int> done{0};
        const uint64_t m0 = sluice_test_malloc_calls();
        const uint64_t f0 = sluice_test_free_calls();
        for (std::size_t i = 0; i < kBurst; ++i) {
            RT_CHECK(eng.post_node(nodes[i], slots[i], Priority::p1_compute, LaneClass::fast,
                                   [&done]() noexcept { done.fetch_add(1, std::memory_order_relaxed); }).has_value());
        }
        const uint64_t m1 = sluice_test_malloc_calls();
        const uint64_t f1 = sluice_test_free_calls();
        if (interpose) {
            RT_CHECK(m1 == m0 && f1 == f0);
        }

        {
            std::lock_guard<std::mutex> lk(mu);
            go = true;
            cv.notify_all();
        }
        while (done.load(std::memory_order_acquire) < static_cast<int>(kBurst)) {
            std::this_thread::yield();
        }
        for (auto& s : slots) {
            while (!s.is_retired()) {
                std::this_thread::yield();
            }
        }
        for (auto& s : bslots) {
            while (!s.is_retired()) {
                std::this_thread::yield();
            }
        }

        // Negative control: post_boxed MUST allocate
        std::atomic<int> neg_done{0};
        const uint64_t nm0 = sluice_test_malloc_calls();
        RT_CHECK(eng.post_boxed(Priority::p1_compute, LaneClass::fast,
                                [&neg_done]() noexcept { neg_done.fetch_add(1, std::memory_order_release); }).has_value());
        const uint64_t nm1 = sluice_test_malloc_calls();
        if (interpose) {
            RT_CHECK(nm1 > nm0);
        }
        while (neg_done.load(std::memory_order_acquire) == 0) {
            std::this_thread::yield();
        }
    }

    // 3. C++ TokenResourceLane 65-group LAZY expiry overflow chain zero-alloc
    {
        auto cq_r = CompletionQueue::create();
        RT_CHECK(cq_r.has_value());
        CompletionQueue cq = std::move(*cq_r);

        LaneConfig lcfg{};
        lcfg.capacity_k = 1u;
        lcfg.deadline_mode = DeadlineMode::lazy;
        auto lane_r = TokenResourceLane::create_ex(eng, lcfg);
        RT_CHECK(lane_r.has_value());
        TokenResourceLane lane = std::move(*lane_r);

        std::vector<TaskGroup> groups;
        groups.reserve(65);
        for (int i = 0; i < 65; ++i) {
            auto gr = TaskGroup::create(eng, LaneClass::fast);
            RT_CHECK(gr.has_value());
            groups.push_back(std::move(*gr));
        }
        std::vector<OpStorage> stors(66);
        auto hold = lane.try_acquire_permit(LaneClass::fast);
        RT_CHECK(hold.has_value());

        OpAttrs attrs{};
        attrs.cq = cq.ref();
        attrs.priority_key = 0u;
        attrs.queue_deadline_ms = 20u;

        const uint64_t m0 = sluice_test_malloc_calls();
        const uint64_t f0 = sluice_test_free_calls();
        for (int i = 0; i < 64; ++i) {
            auto out = lane.acquire_permit_async(LaneClass::fast, attrs, stors[i], nullptr, 0u, groups[i].ref());
            RT_CHECK(out.has_value() && out->is_pending());
        }
        for (uint32_t k = 0u; k < 2u; ++k) {
            auto out = lane.acquire_permit_async(LaneClass::fast, attrs, stors[64u + k], nullptr, k, groups[64].ref());
            RT_CHECK(out.has_value() && out->is_pending());
        }
        auto wait_until = std::chrono::steady_clock::now() + std::chrono::milliseconds(40);
        while (std::chrono::steady_clock::now() < wait_until) {
            std::this_thread::yield();
        }
        RT_CHECK(hold->reset().has_value());
        const uint64_t m1 = sluice_test_malloc_calls();
        const uint64_t f1 = sluice_test_free_calls();
        if (interpose) {
            RT_CHECK(m1 == m0 && f1 == f0);
        }

        CqEvent evs[70];
        std::size_t total = 0u;
        for (;;) {
            auto dr = cq.drain(Span<CqEvent>(evs + total, 70u - total));
            total += dr.size();
            if (!dr.has_more() || dr.size() == 0u) {
                break;
            }
        }
        RT_CHECK(total == 66u);
        for (auto& g : groups) {
            RT_CHECK(g.seal().has_value());
            RT_CHECK(g.wait_sync().has_value());
        }
    }

    // 4. R7-M01 regression: CqEvent::leaf_status() is Status::ok() for lane_permit with non-null permit_ctx
    {
        auto cq_r = CompletionQueue::create();
        RT_CHECK(cq_r.has_value());
        CompletionQueue cq = std::move(*cq_r);

        struct NonNullCtxOps {
            static slc_err_t init_permit(uint32_t /*id*/, void* /*u*/, void** out) noexcept {
                *out = reinterpret_cast<void*>(static_cast<std::uintptr_t>(0x12345678u));
                return SLC_OK;
            }
            static void destroy_permit(uint32_t /*id*/, void* /*u*/, void* /*p*/) noexcept {}
        };
        LaneOps ops{};
        ops.init_permit(&NonNullCtxOps::init_permit)
           .destroy_permit(&NonNullCtxOps::destroy_permit);

        LaneConfig lcfg{};
        lcfg.capacity_k = 1u;
        auto lane_r = TokenResourceLane::create_ex(eng, lcfg, ops);
        RT_CHECK(lane_r.has_value());
        TokenResourceLane lane = std::move(*lane_r);

        auto hold = lane.try_acquire_permit(LaneClass::fast);
        RT_CHECK(hold.has_value());

        OpStorage stor{};
        OpAttrs attrs{};
        attrs.cq = cq.ref();
        auto pend = lane.acquire_permit_async(LaneClass::fast, attrs, stor);
        RT_CHECK(pend.has_value() && pend->is_pending());

        // Release holder -> pending receives lane_permit CQ event with permit_ctx=0x12345678
        RT_CHECK(hold->reset().has_value());

        CqEvent ev{};
        while (cq.drain(Span<CqEvent>(&ev, 1u)).size() == 0u) {
            std::this_thread::yield();
        }
        RT_CHECK(ev.kind() == CqEventKind::lane_permit);
        RT_CHECK(ev.ok());
        RT_CHECK(ev.op_status().has_value());
        RT_CHECK(ev.leaf_status().has_value());
        RT_CHECK(static_cast<uint32_t>(ev.raw_leaf_rc()) == 0x12345678u);
        auto guard = ev.take_permit(lane);
        RT_CHECK(guard.valid());
        RT_CHECK(guard.permit_ctx() == reinterpret_cast<void*>(static_cast<std::uintptr_t>(0x12345678u)));
        RT_CHECK(guard.reset().has_value());

        // Error lane_permit event (cancelled): op_status() carries real error, leaf_status() stays Status::ok()
        auto hold2 = lane.try_acquire_permit(LaneClass::fast);
        RT_CHECK(hold2.has_value());
        OpStorage stor2{};
        auto pend2 = lane.acquire_permit_async(LaneClass::fast, attrs, stor2);
        RT_CHECK(pend2.has_value() && pend2->is_pending());
        RT_CHECK(pend2->op().cancel());
        CqEvent ev2{};
        while (cq.drain(Span<CqEvent>(&ev2, 1u)).size() == 0u) {
            std::this_thread::yield();
        }
        RT_CHECK(ev2.kind() == CqEventKind::lane_permit);
        RT_CHECK(!ev2.ok());
        RT_CHECK(!ev2.op_status().has_value() && ev2.op_status().error() == Error::cancelled);
        RT_CHECK(ev2.leaf_status().has_value());
        RT_CHECK(hold2->reset().has_value());
    }

    RT_CHECK(eng.close(5000u).has_value());
    if (interpose) {
        std::printf("test_v04_wave1_cxx_runtime passed (interpose=1, zero-alloc verified)\n");
    } else {
        std::printf("test_v04_wave1_cxx_runtime passed [SKIP: no interposer]\n");
    }
    return 0;
}
