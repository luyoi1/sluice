// End-to-end SLUICE_1.5 example:
//   - Unbounded MANUAL_PULL TypedStreamingCommitter<FrameChunk> with CommitPullResult
//   - CommitterReadyWaitState + coro::wait_committer_ready + coro::yield_on fairness (D-M11)
//   - Atomic Lease::try_resize & ByteGate::set_budget & ResourceLane::set_limit
//   - Clean Three-Lifetime Retirement Protocol (comm.close -> begin_retire -> drain until is_retired)

#include <sluice/cxx/coro.hpp>

#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <thread>

#define EX_CHECK(cond)                                                          \
    do {                                                                        \
        if (!(cond)) {                                                          \
            std::fprintf(stderr, "EXAMPLE CHECK FAILED at %s:%d: %s\n",         \
                         __FILE__, __LINE__, #cond);                            \
            std::abort();                                                       \
        }                                                                       \
    } while (0)

namespace {

using namespace sluice::cxx;
using namespace sluice::cxx::coro;

struct FrameChunk {
    uint64_t seq = 0u;
    uint32_t payload_bytes = 64u;
};

struct EgressSink {
    uint64_t expected_seq = 0u;
    uint64_t committed = 0u;
    bool inject_busy_once = true;

    CommitPullResult operator()(uint64_t ord, FrameChunk& chunk) noexcept {
        if (inject_busy_once && ord == 10u) {
            inject_busy_once = false;
            return CommitPullResult::busy();
        }
        if (ord != expected_seq || chunk.seq != ord) {
            return CommitPullResult::error(Error::internal);
        }
        expected_seq += 1u;
        committed += 1u;
        return CommitPullResult::ok();
    }
};

StatusTask pump_stream_egress(TypedStreamingCommitter<FrameChunk>& comm,
                              CoroCqDispatcher& cq_disp,
                              CommitterReadyWaitState& wait_state,
                              CancelToken cancel) {
    constexpr uint32_t kDrainBatch = 64u;
    constexpr uint32_t kMaxConsecutiveBatches = 4u;
    uint32_t consecutive_batches = 0u;
    for (;;) {
        if (wait_state.is_done()) {
            co_return wait_state.done_status();
        }
        if (cancel.is_cancelled()) {
            co_return cancel.reason();
        }
        CommitterDrainResult r = comm.drain_ready(kDrainBatch);
        if (r.status.has_value()) {
            if (r.drained == kDrainBatch) {
                if (++consecutive_batches >= kMaxConsecutiveBatches) {
                    consecutive_batches = 0u;
                    const Status yst = co_await coro::yield_on(cq_disp);
                    if (!yst) {
                        co_return yst.error();
                    }
                }
                continue;
            }
            consecutive_batches = 0u;
            CommitterWakeResult wake = co_await coro::unwrap(
                co_await coro::wait_committer_ready(cq_disp, wait_state, cancel));
            if (wake.is_done) {
                co_return wake.done_status;
            }
            continue;
        }
        if (r.status.error() == Error::busy) {
            // m5: Transient downstream backpressure: reset the full-batch streak and yield one
            // CQ turn unconditionally before retrying drain_ready().
            consecutive_batches = 0u;
            const Status yst = co_await coro::yield_on(cq_disp);
            if (!yst) {
                co_return yst.error();
            }
            continue;
        }
        co_return r.status.error();
    }
}

} // namespace

int main() {
    EngineConfig ecfg{};
    ecfg.compute_threads = 2u;
    auto eng_r = Engine::create(ecfg);
    EX_CHECK(eng_r.has_value());
    Engine eng = std::move(*eng_r);

    // 1. Dynamic ByteGate budget + atomic Lease resize + ResourceLane soft limit
    {
        GateConfig gcfg{};
        gcfg.total_bytes = 4096;
        gcfg.fast_reserve_bytes = 1024;
        auto gate_r = ByteGate::create_ex(eng, gcfg);
        EX_CHECK(gate_r.has_value());
        ByteGate gate = std::move(*gate_r);

        auto lease_r = gate.try_acquire(LaneClass::slow, 512);
        EX_CHECK(lease_r.has_value());
        Lease lease = std::move(*lease_r);
        EX_CHECK(lease.try_resize(1024).has_value());
        EX_CHECK(lease.try_resize(LaneClass::fast, 768).has_value());
        EX_CHECK(gate.set_budget(8192, 2048).has_value());
        EX_CHECK(lease.reset().has_value());
        EX_CHECK(gate.close().has_value());

        LaneConfig lcfg{};
        lcfg.capacity_k = 4u;
        lcfg.fast_reserve_k = 1u;
        auto lane_r = ResourceLane::create_ex(eng, lcfg);
        EX_CHECK(lane_r.has_value());
        ResourceLane lane = std::move(*lane_r);
        EX_CHECK(lane.set_limit(2u, 1u).has_value());
        auto lst = lane.stats();
        EX_CHECK(lst.has_value() && lst->active_limit_k == 2u);
        EX_CHECK(lane.close().has_value());
    }

    // 2. Streaming MANUAL_PULL OrderedCommitter with C++20 coroutine pump & clean retirement
    {
        CoroCqDispatcher cq_disp;
        EX_CHECK(cq_disp.init().has_value());

        CommitterReadyWaitState wait_state;
        CommitterConfig ccfg{};
        ccfg.total_items = 0u; // unbounded
        ccfg.max_reorder_window = 128u;
        ccfg.drain_mode = CommitterDrainMode::manual_pull;
        EX_CHECK(wait_state.bind_config(ccfg, cq_disp).has_value());

        EgressSink sink{};
        auto comm_r = TypedStreamingCommitter<FrameChunk>::create(eng, ccfg, sink);
        if (!comm_r) {
            (void)wait_state.abort_bind_before_create(ccfg);
            return 1;
        }
        auto comm = std::move(*comm_r);
        EX_CHECK(wait_state.register_done(comm.native_handle(), cq_disp).has_value());

        constexpr uint64_t kTotal = 200u;
        std::atomic<bool> stop_producing{false};
        std::atomic<int> producer_exited{0};
        std::thread producer([&comm, &stop_producing, &producer_exited]() {
            bool stopped_early = false;
            for (uint64_t i = 0u; i < kTotal; ++i) {
                if (stop_producing.load(std::memory_order_acquire)) {
                    stopped_early = true;
                    break;
                }
                auto chunk = std::make_unique<FrameChunk>(FrameChunk{i, 64u});
                for (;;) {
                    if (stop_producing.load(std::memory_order_acquire)) {
                        stopped_early = true;
                        break;
                    }
                    Status st = comm.try_submit(i, chunk);
                    if (st.has_value()) {
                        break;
                    }
                    EX_CHECK(st.error() == Error::busy);
                    std::this_thread::yield();
                }
                if (stopped_early) {
                    break;
                }
            }
            if (!stopped_early && !stop_producing.load(std::memory_order_acquire)) {
                EX_CHECK(comm.finish(kTotal).has_value());
            }
            producer_exited.store(1, std::memory_order_release);
        });

        Status pump_st = coro::sync_wait_checked(
            eng, pump_stream_egress(comm, cq_disp, wait_state, CancelToken{}), cq_disp);
        // B5: Signal producer to exit before join() so an early pump exit (cancel/error)
        // cannot deadlock a producer spinning on BUSY against a full reorder window.
        stop_producing.store(true, std::memory_order_release);
        producer.join();
        EX_CHECK(producer_exited.load(std::memory_order_acquire) == 1);
        EX_CHECK(pump_st.has_value());
        EX_CHECK(sink.committed == kTotal);

        // Clean Three-Lifetime Retirement Protocol
        EX_CHECK(comm.close().has_value());
        EX_CHECK(wait_state.begin_retire().has_value());
        while (!wait_state.is_retired()) {
            (void)cq_disp.drain_once();
        }
        EX_CHECK(cq_disp.shutdown().has_value());
    }

    EX_CHECK(eng.close().has_value());
    std::printf("example_cxx_streaming_committer_resize passed!\n");
    return 0;
}
