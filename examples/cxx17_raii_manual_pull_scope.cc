#include <sluice/cxx.hpp>

#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <memory>

namespace {

using namespace sluice::cxx;

struct Frame {
    uint64_t ordinal = 0u;
    uint32_t value = 0u;
    bool owned_by_consumer = false;
};

struct PoolDeleter {
    constexpr void operator()(Frame*) const noexcept {}
};

static void check(bool ok, const char* msg) noexcept {
    if (!ok) {
        std::fprintf(stderr, "example check failed: %s\n", msg);
        std::abort();
    }
}

} // namespace

int main() {
    EngineConfig ecfg{};
    ecfg.compute_threads = 2u;
    auto eng_r = Engine::create(ecfg);
    check(eng_r.has_value(), "Engine::create");
    Engine eng = std::move(*eng_r);

    auto cq_r = CompletionQueue::create();
    check(cq_r.has_value(), "CompletionQueue::create");
    CompletionQueue cq = std::move(*cq_r);

    // ScopedCqCloser ensures deterministic close + drain + destroy on scope exit
    ScopedCqCloser cq_closer(cq, [](CqEvent&) noexcept {});

    constexpr uint64_t kFrames = 8u;
    Frame pool[kFrames]{};
    std::unique_ptr<Frame, PoolDeleter> consumer_owned[kFrames]{};
    uint64_t committed = 0u;

    auto sink = [&](uint64_t ord, ArtifactHandoff<Frame, PoolDeleter>& item) noexcept -> Status {
        check(item.has_value(), "handoff has value");
        if (ord < kFrames) {
            auto owned = item.take();
            owned->owned_by_consumer = true;
            consumer_owned[ord] = std::move(owned);
        }
        ++committed;
        return Status::ok();
    };

    ManualPullSession<Frame, PoolDeleter> session;
    ManualPullConfig mcfg{};
    mcfg.total_items = 0u; // unbounded until finish()
    mcfg.max_reorder_window = 8u;
    check(session.start(eng, cq.ref(), mcfg, sink).has_value(), "session.start");

    // Submit frames in reverse order from structured TaskGroup workers (seal_and_drain policy)
    {
        auto sg_r = ScopedTaskGroup::create(eng, LaneClass::fast, 0u,
                                            ScopedGroupExitPolicy::seal_and_drain);
        check(sg_r.has_value(), "ScopedTaskGroup::create");
        ScopedTaskGroup sg = std::move(*sg_r);

        struct SubmitCtx {
            ManualPullSession<Frame, PoolDeleter>* session;
            Frame* frame;
            uint64_t ord;
            std::atomic<uint64_t>* submitted;
        };
        SubmitCtx ctxs[kFrames]{};
        TaskNode nodes[kFrames]{};
        std::atomic<uint64_t> submitted{0u};

        for (uint64_t i = 0u; i < kFrames; ++i) {
            const uint64_t ord = (kFrames - 1u) - i; // intentionally reversed
            pool[ord].ordinal = ord;
            pool[ord].value = static_cast<uint32_t>(ord * 10u);
            ctxs[i] = SubmitCtx{&session, &pool[ord], ord, &submitted};
            check(sg->submit_node_raw(
                      nodes[i],
                      static_cast<uint32_t>(i),
                      Priority::p1_compute,
                      [](uint32_t, void*, void* raw) noexcept {
                          auto* c = static_cast<SubmitCtx*>(raw);
                          std::unique_ptr<Frame, PoolDeleter> ptr(c->frame);
                          check(c->session->try_submit(c->ord, ptr).has_value(), "try_submit");
                          c->submitted->fetch_add(1u, std::memory_order_release);
                      },
                      &ctxs[i])
                      .has_value(),
                  "submit_node_raw");
        }
        auto me_r = sg.finish();
        check(me_r.has_value() && !me_r->has_error(), "ScopedTaskGroup::finish");
        check(submitted.load(std::memory_order_acquire) == kFrames, "all submitted");
    }

    check(session.finish(kFrames).has_value(), "session.finish");

    auto dr = session.drain_ready(static_cast<uint32_t>(kFrames));
    check(dr.status.has_value() && dr.drained == kFrames, "drain_ready");
    check(committed == kFrames, "all frames committed in order");

    check(session.retire_and_drain(cq, [](CqEvent&) noexcept {}).has_value(), "retire_and_drain");
    check(session.is_retired(), "session retired");

    auto cq_res = cq_closer.close_now();
    check(cq_res.status.has_value() && cq_res.unconsumed_resource_events == 0u, "cq close_now");

    for (uint64_t i = 0u; i < kFrames; ++i) {
        check(consumer_owned[i].get() == &pool[i] && pool[i].owned_by_consumer, "handoff ownership");
        (void)consumer_owned[i].release();
    }

    check(eng.close().has_value(), "Engine::close");
    std::printf("cxx17_raii_manual_pull_scope passed (%llu frames)\n",
                static_cast<unsigned long long>(committed));
    return 0;
}
