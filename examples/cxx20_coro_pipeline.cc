#include <sluice/cxx/coro.hpp>

#include <atomic>
#include <cstdio>
#include <cstdlib>

using namespace sluice::cxx;
using namespace sluice::cxx::coro;

namespace {

struct AccelSlot {
    uint32_t id = 0u;
    uint32_t uses = 0u;
    explicit AccelSlot(uint32_t pid) noexcept : id(pid) {}
};

struct PipelineArtifact {
    uint32_t ordinal = 0u;
    uint32_t slot_id = 0u;
};

struct SinkState {
    uint32_t expected_next = 0u;
    uint32_t committed = 0u;
    bool     order_ok = true;
};

static slc_err_t commit_sink(uint32_t ordinal, void* artifact, void* sink_ctx) noexcept {
    auto* st = static_cast<SinkState*>(sink_ctx);
    auto* art = static_cast<PipelineArtifact*>(artifact);
    if (ordinal != st->expected_next || art == nullptr || art->ordinal != ordinal) {
        st->order_ok = false;
        return SLC_ERR_INTERNAL;
    }
    ++st->expected_next;
    ++st->committed;
    return SLC_OK;
}

using Pool = CoroFramePool<8192u, 16u>;

static StatusTask stage_worker(std::allocator_arg_t,
                               Pool&,
                               Engine& eng,
                               ByteGate& gate,
                               TypedTokenResourceLane<AccelSlot>& lane,
                               OrderedCommitter& committer,
                               CoroCqDispatcher& cq_disp,
                               PipelineArtifact* artifact_slot) {
    const CoroEnv& env = co_await coro::current_env();

    auto lease_res = co_await coro::acquire(
        gate, LaneClass::fast, 256, cq_disp, OpAttrs{}, env.cancel, env.ordinal, env.group);
    Lease lease = co_await coro::unwrap(std::move(lease_res));

    Status sched_st = co_await coro::schedule_on(eng, Priority::p1_compute, LaneClass::fast, env.cancel);
    co_await coro::unwrap(std::move(sched_st));

    Status shrink_st = lease.shrink(128);
    co_await coro::unwrap(std::move(shrink_st));

    auto permit_res = co_await coro::acquire_permit(
        lane, cq_disp, LaneClass::fast, OpAttrs{}, env.cancel, env.ordinal, env.group);
    auto permit = co_await coro::unwrap(std::move(permit_res));

    artifact_slot->ordinal = env.ordinal;
    artifact_slot->slot_id = permit.permit_id();
    ++permit->uses;

    Status sub_st = committer.submit(env.ordinal, artifact_slot);
    co_await coro::unwrap(std::move(sub_st));
    co_return Status::ok();
}

static StatusTask pipeline_root(std::allocator_arg_t,
                                Pool& pool,
                                Engine& eng,
                                ByteGate& gate,
                                TypedTokenResourceLane<AccelSlot>& lane,
                                OrderedCommitter& committer,
                                TaskGroup& group,
                                CoroCqDispatcher& cq_disp,
                                CancelToken root_cancel,
                                PipelineArtifact (&artifacts)[8]) {
    ScopeSlot<Status> slots[8];
    CoroScope<Status> scope(
        Span<ScopeSlot<Status>>(slots, 8u),
        cq_disp,
        EngineScheduler(eng, Priority::p1_compute, LaneClass::fast),
        GroupPolicy::fail_fast,
        root_cancel,
        &group);

    // P3-04: Preserve first synchronous spawn error, join & drain accepted children, and check
    // seal_st BEFORE waiting for wait_drained() or committer wait_done().
    Status first_spawn_err = Status::ok();
    for (uint32_t i = 0u; i < 8u; ++i) {
        const Status sp = scope.spawn(
            i,
            stage_worker(std::allocator_arg,
                         pool,
                         eng,
                         gate,
                         lane,
                         committer,
                         cq_disp,
                         &artifacts[i]));
        if (!sp) {
            first_spawn_err = sp;
            break;
        }
    }

    const Status join_st = co_await scope.join();
    const Status seal_st = group.seal();
    if (!seal_st) {
        co_return !first_spawn_err ? first_spawn_err : (!join_st ? join_st : seal_st);
    }
    const Status drain_st = co_await coro::wait_drained(group, cq_disp);
    if (!first_spawn_err) {
        co_return first_spawn_err;
    }
    if (!join_st) {
        co_return join_st;
    }
    if (!drain_st) {
        co_return drain_st;
    }
    Status done_st = co_await coro::wait_done(committer, cq_disp);
    co_await coro::unwrap(std::move(done_st));
    co_return Status::ok();
}

} // namespace

int main() {
    auto eng_res = Engine::create({.compute_threads = 3});
    if (!eng_res) {
        std::fprintf(stderr, "Engine::create failed\n");
        std::abort();
    }
    Engine eng = std::move(*eng_res);

    auto gate_res = ByteGate::create_ex(
        eng, {.total_bytes = 1024, .fast_reserve_bytes = 256, .prealloc_lease_slots = 64});
    if (!gate_res) {
        std::fprintf(stderr, "ByteGate::create_ex failed\n");
        std::abort();
    }
    ByteGate gate = std::move(*gate_res);

    auto lane_ops = LaneOps::for_permit_with_id<AccelSlot>();
    LaneConfig lcfg{};
    lcfg.capacity_k = 2u;
    lcfg.fast_reserve_k = 1u;
    auto lane_res = TypedTokenResourceLane<AccelSlot>::create_ex(eng, lcfg, lane_ops);
    if (!lane_res) {
        std::fprintf(stderr, "TypedTokenResourceLane::create_ex failed\n");
        std::abort();
    }
    TypedTokenResourceLane<AccelSlot> lane = std::move(*lane_res);

    SinkState sink_state{};
    auto comm_res = OrderedCommitter::create(eng, 8u, 8u, &commit_sink, nullptr, &sink_state);
    if (!comm_res) {
        std::fprintf(stderr, "OrderedCommitter::create failed\n");
        std::abort();
    }
    OrderedCommitter committer = std::move(*comm_res);

    auto grp_res = TaskGroup::create(eng, LaneClass::fast);
    if (!grp_res) {
        std::fprintf(stderr, "TaskGroup::create failed\n");
        std::abort();
    }
    TaskGroup group = std::move(*grp_res);

    CoroCqDispatcher cq_disp;
    if (!cq_disp.init()) {
        std::fprintf(stderr, "CoroCqDispatcher::init failed\n");
        std::abort();
    }

    Pool pool;
    CancelSource root_cancel;
    PipelineArtifact artifacts[8]{};

    const Status st = coro::sync_wait(
        eng,
        pipeline_root(std::allocator_arg,
                      pool,
                      eng,
                      gate,
                      lane,
                      committer,
                      group,
                      cq_disp,
                      root_cancel.token(),
                      artifacts),
        cq_disp);

    if (!st || !sink_state.order_ok || sink_state.committed != 8u || pool.in_use() != 0u) {
        std::fprintf(stderr,
                     "example_cxx20_coro_pipeline failed: ok=%d order=%d committed=%u in_use=%zu\n",
                     st ? 1 : 0,
                     sink_state.order_ok ? 1 : 0,
                     sink_state.committed,
                     pool.in_use());
        std::abort();
    }

    if (!cq_disp.shutdown()) {
        std::fprintf(stderr, "cq_disp.shutdown failed\n");
        std::abort();
    }
    if (!committer.close()) {
        std::fprintf(stderr, "committer.close failed\n");
        std::abort();
    }

    std::printf("example_cxx20_coro_pipeline passed (8/8 ordered commits, frame pool empty)\n");
    return 0;
}
