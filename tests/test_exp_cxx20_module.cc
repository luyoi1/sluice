// Experimental C++20 Named Module consumer test: PURE `import sluice;`
// (zero `#include <sluice/...>` directives).
// Exercises Engine + post_batch, ByteGate, TokenResourceLane, OrderedCommitter
// (SLUICE_1.9 watch_window_ex + complete_batch), CompletionQueue::close_and_quiesce,
// and sluice::exec operator| pipelines.

#include <array>
#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <thread>
#include <utility>

import sluice;

using namespace sluice::cxx;
namespace ex = sluice::exec;

#define CHECK(cond)                                                               \
    do {                                                                          \
        if (!(cond)) {                                                            \
            std::fprintf(stderr, "CHECK FAILED %s:%d: %s\n",                      \
                         __FILE__, __LINE__, #cond);                              \
            std::abort();                                                         \
        }                                                                         \
    } while (0)

namespace {

struct BatchCounter {
    std::atomic<uint32_t> done{0u};
    std::atomic<uint32_t> worker_hits{0u};
};

void batch_work_fn(uint32_t /*slot*/, void* /*ws*/, void* ctx) noexcept {
    auto* c = static_cast<BatchCounter*>(ctx);
    if ((slc_thread_context_flags() & kThreadCtxInWorker) != 0u) {
        c->worker_hits.fetch_add(1u, std::memory_order_relaxed);
    }
    c->done.fetch_add(1u, std::memory_order_release);
}

} // namespace

int main() {
    EngineConfig ecfg{};
    ecfg.compute_threads = 2u;
    auto eng_exp = Engine::create(ecfg);
    CHECK(eng_exp.has_value());
    Engine eng = std::move(*eng_exp);

    // 1. SLUICE_1.9 Engine::post_batch via pure `import sluice;`
    {
        BatchCounter counter{};
        std::array<TaskNode, 4> nodes{};
        std::array<slc_engine_batch_item_t, 4> items{};
        for (std::size_t i = 0u; i < items.size(); ++i) {
            items[i].node_or_null = nodes[i].raw();
            items[i].fn = &batch_work_fn;
            items[i].task_ctx = &counter;
            items[i].destroy_ctx = nullptr;
            items[i].prio = to_raw_priority(Priority::p1_compute, PriorityFlags::scoped_slot);
            items[i].lane_cls = static_cast<slc_lane_class_t>(LaneClass::fast);
        }
        std::size_t submitted = 0u;
        CHECK(eng.post_batch(Span<const slc_engine_batch_item_t>(items), submitted).has_value());
        CHECK(submitted == 4u);
        while (counter.done.load(std::memory_order_acquire) < 4u) {
            std::this_thread::yield();
        }
        CHECK(counter.worker_hits.load(std::memory_order_relaxed) == 4u);
    }

    // 2. ByteGate & TokenResourceLane
    {
        auto gate_exp = ByteGate::create(eng, 256, 0);
        CHECK(gate_exp.has_value());
        ByteGate gate = std::move(*gate_exp);

        auto lease = gate.try_acquire(LaneClass::fast, 64);
        CHECK(lease.has_value() && lease->valid());
        CHECK(lease->reset().has_value());
        CHECK(gate.close().has_value());

        LaneConfig lcfg{};
        lcfg.capacity_k = 2u;
        auto lane_exp = TokenResourceLane::create_ex(eng, lcfg);
        CHECK(lane_exp.has_value());
        TokenResourceLane lane = std::move(*lane_exp);

        auto permit = lane.try_acquire_permit(LaneClass::fast);
        CHECK(permit.has_value() && permit->valid());
        CHECK(permit->reset().has_value());
        CHECK(lane.close().has_value());
    }

    // 3. SLUICE_1.9 OrderedCommitter (watch_window_ex + complete_batch) + CQ close_and_quiesce
    {
        CqConfig cq_cfg{};
        auto cq_exp = CompletionQueue::create(cq_cfg);
        CHECK(cq_exp.has_value());
        CompletionQueue cq = std::move(*cq_exp);

        struct SinkState {
            uint64_t seen_count = 0u;
            uint64_t last_ord = 0u;
        } sink_state{};

        auto sink_fn = [](uint64_t ord, void* /*artifact*/, void* ctx) noexcept -> slc_err_t {
            auto* st = static_cast<SinkState*>(ctx);
            st->seen_count += 1u;
            st->last_ord = ord;
            return 0;
        };

        CommitterConfig ccfg{};
        ccfg.max_reorder_window = 8u;
        ccfg.drain_mode = CommitterDrainMode::manual_pull;
        ccfg.max_window_watches = 4u;
        auto comm_exp = OrderedCommitter::create_ex(eng, ccfg, +sink_fn, nullptr, &sink_state);
        CHECK(comm_exp.has_value());
        OrderedCommitter comm = std::move(*comm_exp);

        CqNode watch_node{};
        auto watch_res = comm.watch_window_ex(
            kCommitterWatchNextAdvance, cq, watch_node, nullptr, 0xABCDu);
        CHECK(watch_res.has_value());
        CHECK(!watch_res->ready_now);
        CHECK(watch_res->token != 0u);

        int payloads[2] = {101, 202};
        std::array<slc_committer_batch_item_t, 2> batch{};
        batch[0].ordinal = 0u;
        batch[0].artifact = &payloads[0];
        batch[1].ordinal = 1u;
        batch[1].artifact = &payloads[1];

        auto sub = comm.complete_batch(Span<const slc_committer_batch_item_t>(batch));
        CHECK(sub.has_value() && *sub == 2u);

        auto dr = comm.drain_ready(4u);
        CHECK(dr.status.has_value() && dr.drained == 2u);
        CHECK(sink_state.seen_count == 2u && sink_state.last_ord == 1u);

        std::array<CqEvent, 4> cq_evs{};
        auto cq_dr = cq.drain(Span<CqEvent>(cq_evs));
        CHECK(cq_dr.size() == 1u);
        CHECK(cq_dr.events[0].kind() == CqEventKind::committer_window);
        CHECK(cq_dr.events[0].user_tag() == 0xABCDu);

        CHECK(comm.close().has_value());

        uint64_t active_bindings = 99u;
        CHECK(cq.close_and_quiesce(&active_bindings).has_value());
        CHECK(active_bindings == 0u);
        CHECK(cq.destroy().has_value());
    }

    // 4. sluice::exec operator| pipeline via pure `import sluice;`
    {
        ex::EngineScheduler sch(eng);
        auto pipe = ex::schedule(sch)
            | ex::then([]() noexcept -> int { return 21; })
            | ex::then([](int v) noexcept -> int { return v * 2; })
            | ex::as_expected();
        auto res = ex::sync_wait(std::move(pipe));
        CHECK(res.has_value() && res->has_value() && **res == 42);
    }

    CHECK(eng.close().has_value());
    std::printf("test_exp_cxx20_module (pure import sluice): ALL PASSED\n");
    return 0;
}
