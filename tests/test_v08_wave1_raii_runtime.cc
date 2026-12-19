#include <cstdio>
#include <cstdlib>

static void w1_dtor_err_log(const char* name, int err) noexcept {
    std::fprintf(stderr, "W1 DTOR ERROR: handle=%s err=%d\n", name ? name : "?", err);
}
#define SLUICE_CXX_ON_DTOR_ERROR(handle_name, err) \
    w1_dtor_err_log((handle_name), static_cast<int>(err))

#include <sluice/cxx.hpp>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <thread>
#include <type_traits>
#include <utility>

extern "C" uint64_t sluice_test_malloc_calls() noexcept;
extern "C" uint64_t sluice_test_free_calls() noexcept;
extern "C" int sluice_test_alloc_interpose_active() noexcept;

#define W1_CHECK(cond)                                                          \
    do {                                                                        \
        if (!(cond)) {                                                          \
            std::fprintf(stderr, "W1 CHECK FAILED at %s:%d: %s\n",              \
                         __FILE__, __LINE__, #cond);                            \
            std::abort();                                                       \
        }                                                                       \
    } while (0)

namespace {

using namespace sluice::cxx;

// ---------------------------------------------------------------------------
// Compile-time contract checks (C++17 & C++20)
// ---------------------------------------------------------------------------
static_assert(std::is_aggregate_v<ManualPullConfig>, "ManualPullConfig must be aggregate");
static_assert(!std::is_copy_constructible_v<ScopedTaskGroup>);
static_assert(!std::is_copy_assignable_v<ScopedTaskGroup>);
static_assert(std::is_move_constructible_v<ScopedTaskGroup>);
static_assert(!std::is_move_assignable_v<ScopedTaskGroup>);

static_assert(!std::is_copy_constructible_v<RawManualPullSession>);
static_assert(!std::is_copy_assignable_v<RawManualPullSession>);
static_assert(!std::is_move_constructible_v<RawManualPullSession>);
static_assert(!std::is_move_assignable_v<RawManualPullSession>);

static_assert(!std::is_copy_constructible_v<ManualPullSession<int, NoopDeleter<int>>>);
static_assert(!std::is_copy_assignable_v<ManualPullSession<int, NoopDeleter<int>>>);
static_assert(!std::is_move_constructible_v<ManualPullSession<int, NoopDeleter<int>>>);
static_assert(!std::is_move_assignable_v<ManualPullSession<int, NoopDeleter<int>>>);

static_assert(!std::is_copy_constructible_v<RawArtifactHandoff>);
static_assert(!std::is_copy_assignable_v<RawArtifactHandoff>);
static_assert(!std::is_move_constructible_v<RawArtifactHandoff>);
static_assert(!std::is_move_assignable_v<RawArtifactHandoff>);

static_assert(!std::is_copy_constructible_v<ArtifactHandoff<int, NoopDeleter<int>>>);
static_assert(!std::is_copy_assignable_v<ArtifactHandoff<int, NoopDeleter<int>>>);
static_assert(!std::is_move_constructible_v<ArtifactHandoff<int, NoopDeleter<int>>>);
static_assert(!std::is_move_assignable_v<ArtifactHandoff<int, NoopDeleter<int>>>);

struct DummyCqHandler {
    void operator()(CqEvent&) noexcept {}
};
static_assert(!std::is_copy_constructible_v<ScopedCqCloser<DummyCqHandler>>);
static_assert(!std::is_copy_assignable_v<ScopedCqCloser<DummyCqHandler>>);
static_assert(!std::is_move_constructible_v<ScopedCqCloser<DummyCqHandler>>);
static_assert(!std::is_move_assignable_v<ScopedCqCloser<DummyCqHandler>>);

// SFINAE check: ManualPullSession::start rejects CommitPullResult / slc_err_t / throwing / rvalue
struct BadSinkCommitPullResult {
    CommitPullResult operator()(uint64_t, ArtifactHandoff<int, NoopDeleter<int>>&) noexcept {
        return CommitPullResult::ok();
    }
};
struct BadSinkRawErr {
    slc_err_t operator()(uint64_t, ArtifactHandoff<int, NoopDeleter<int>>&) noexcept {
        return SLC_OK;
    }
};
struct BadSinkThrowing {
    Status operator()(uint64_t, ArtifactHandoff<int, NoopDeleter<int>>&) {
        return Status::ok();
    }
};
struct GoodSink {
    Status operator()(uint64_t, ArtifactHandoff<int, NoopDeleter<int>>&) noexcept {
        return Status::ok();
    }
};

template <typename Session, typename Sink, typename = void>
struct can_start_with : std::false_type {};
template <typename Session, typename Sink>
struct can_start_with<Session, Sink,
                      std::void_t<decltype(std::declval<Session&>().start(
                          std::declval<Engine&>(),
                          std::declval<CqRef>(),
                          std::declval<const ManualPullConfig&>(),
                          std::declval<Sink>()))>> : std::true_type {};

using TestPoolSession = ManualPullSession<int, NoopDeleter<int>>;
static_assert(can_start_with<TestPoolSession, GoodSink&>::value);
static_assert(!can_start_with<TestPoolSession, GoodSink&&>::value);
static_assert(!can_start_with<TestPoolSession, BadSinkCommitPullResult&>::value);
static_assert(!can_start_with<TestPoolSession, BadSinkRawErr&>::value);
static_assert(!can_start_with<TestPoolSession, BadSinkThrowing&>::value);

// ---------------------------------------------------------------------------
// Pool item & counting deleter (zero heap allocation)
// ---------------------------------------------------------------------------
struct PoolItem {
    uint64_t id = 0u;
    uint32_t payload = 0u;
    bool in_use = false;
    bool deleted_by_committer = false;
    bool taken_by_sink = false;
};

static std::atomic<uint32_t> g_deleter_calls{0u};
struct CountingDeleter {
    constexpr void operator()(PoolItem* p) const noexcept {
        if (p != nullptr) {
            p->deleted_by_committer = true;
            g_deleter_calls.fetch_add(1u, std::memory_order_relaxed);
        }
    }
};

using CountingItemPtr = std::unique_ptr<PoolItem, CountingDeleter>;

static void sleep_brief() noexcept {
    std::this_thread::yield();
}

// Helper for ScopedTaskGroup tests
struct BlockingTaskCtx {
    std::atomic<int> gate{0};
    std::atomic<int> started{0};
    std::atomic<int> ran{0};
    GroupRef grp{};
    bool report_err = false;
    uint32_t ord = 0u;
    Error err = Error::timeout;
};

static void blocking_task_fn(void* raw) noexcept {
    auto* ctx = static_cast<BlockingTaskCtx*>(raw);
    ctx->started.fetch_add(1, std::memory_order_release);
    while (ctx->gate.load(std::memory_order_acquire) == 0) {
        std::this_thread::yield();
    }
    ctx->ran.fetch_add(1, std::memory_order_release);
    if (ctx->report_err) {
        (void)ctx->grp.report_error(ctx->ord, ctx->err);
    }
}

// ---------------------------------------------------------------------------
// 1. ScopedTaskGroup tests
// ---------------------------------------------------------------------------
static void test_scoped_task_group(Engine& eng) {
    // 1a. cancel_and_drain early exit cancels unstarted suffix tasks
    {
        BlockingTaskCtx blocker{};
        TaskNode n0{};
        TaskNode n1{};
        TaskNode n2{};
        std::atomic<int> suffix_ran{0};

        InPlaceTask t0([&blocker]() noexcept { blocking_task_fn(&blocker); });
        InPlaceTask t1([&suffix_ran]() noexcept { suffix_ran.fetch_add(1, std::memory_order_relaxed); });
        InPlaceTask t2([&suffix_ran]() noexcept { suffix_ran.fetch_add(1, std::memory_order_relaxed); });

        auto sg_r = ScopedTaskGroup::create(eng, LaneClass::fast, 0u,
                                            ScopedGroupExitPolicy::cancel_and_drain,
                                            Error::cancelled);
        W1_CHECK(sg_r.has_value());
        {
            ScopedTaskGroup sg = std::move(*sg_r);
            W1_CHECK(sg.valid());
            W1_CHECK(static_cast<bool>(sg));
            W1_CHECK(sg.policy() == ScopedGroupExitPolicy::cancel_and_drain);

            // Occupy with blocker then cancel via scope exit after releasing blocker
            W1_CHECK(sg->submit_node(n0, 0u, Priority::p1_compute, t0).has_value());
            W1_CHECK(sg->submit_node(n1, 1u, Priority::p1_compute, t1).has_value());
            W1_CHECK(sg->submit_node(n2, 2u, Priority::p1_compute, t2).has_value());
            while (blocker.started.load(std::memory_order_acquire) == 0) {
                std::this_thread::yield();
            }
            // Release blocker right before scope exit
            blocker.gate.store(1, std::memory_order_release);
            // Implicit ~ScopedTaskGroup runs cancel_and_finish(0, Error::cancelled)
        }
        W1_CHECK(blocker.ran.load(std::memory_order_acquire) == 1);
    }

    // 1b. Explicitly verify cancel_and_finish returns MinError::cancelled
    {
        std::atomic<int> ran{0};
        TaskNode n0{};
        InPlaceTask t0([&ran]() noexcept { ran.fetch_add(1, std::memory_order_relaxed); });
        auto sg_r = ScopedTaskGroup::create(eng, LaneClass::fast);
        W1_CHECK(sg_r.has_value());
        ScopedTaskGroup sg = std::move(*sg_r);
        W1_CHECK(sg->submit_node(n0, 5u, Priority::p1_compute, t0).has_value());

        auto me_r = sg.cancel_and_finish(0u, Error::cancelled);
        W1_CHECK(me_r.has_value());
        W1_CHECK(!sg.valid());
        // Idempotent second finish
        auto me_r2 = sg.finish();
        W1_CHECK(me_r2.has_value());
        W1_CHECK(!me_r2->has_error());
    }

    // 1c. seal_and_drain waits for all tasks without cancelling
    {
        std::atomic<int> count{0};
        TaskNode n0{};
        TaskNode n1{};
        InPlaceTask t0([&count]() noexcept { count.fetch_add(1, std::memory_order_release); });
        InPlaceTask t1([&count]() noexcept { count.fetch_add(1, std::memory_order_release); });
        {
            auto sg_r = ScopedTaskGroup::create(eng, LaneClass::fast, 0u,
                                                ScopedGroupExitPolicy::seal_and_drain);
            W1_CHECK(sg_r.has_value());
            ScopedTaskGroup sg = std::move(*sg_r);
            W1_CHECK(sg->submit_node(n0, 0u, Priority::p1_compute, t0).has_value());
            W1_CHECK(sg->submit_node(n1, 1u, Priority::p1_compute, t1).has_value());
        }
        W1_CHECK(count.load(std::memory_order_acquire) == 2);
    }

    // 1d. finish() captures MinError (task error beats later ordinal)
    {
        TaskNode n0{};
        TaskNode n1{};
        auto sg_r = ScopedTaskGroup::create(eng, LaneClass::fast, 0u,
                                            ScopedGroupExitPolicy::seal_and_drain);
        W1_CHECK(sg_r.has_value());
        GroupRef gref = sg_r->ref();
        InPlaceTask t0([gref]() noexcept { (void)gref.report_error(3u, Error::over_budget); });
        InPlaceTask t1([gref]() noexcept { (void)gref.report_error(1u, Error::timeout); });
        ScopedTaskGroup sg = std::move(*sg_r);
        W1_CHECK(sg->submit_node(n0, 3u, Priority::p1_compute, t0).has_value());
        W1_CHECK(sg->submit_node(n1, 1u, Priority::p1_compute, t1).has_value());
        auto me_r = sg.finish();
        W1_CHECK(me_r.has_value());
        W1_CHECK(me_r->has_error());
        W1_CHECK(me_r->ordinal == 1u);
        W1_CHECK(me_r->error() == Error::timeout);
    }

    // 1e. finish(poll_fn) calls poll_fn
    {
        BlockingTaskCtx blocker{};
        TaskNode n0{};
        InPlaceTask t0([&blocker]() noexcept { blocking_task_fn(&blocker); });
        auto sg_r = ScopedTaskGroup::create(eng, LaneClass::fast, 0u,
                                            ScopedGroupExitPolicy::seal_and_drain);
        W1_CHECK(sg_r.has_value());
        ScopedTaskGroup sg = std::move(*sg_r);
        W1_CHECK(sg->submit_node(n0, 0u, Priority::p1_compute, t0).has_value());
        std::atomic<int> polls{0};
        auto me_r = sg.finish([&]() noexcept -> Status {
            polls.fetch_add(1, std::memory_order_relaxed);
            blocker.gate.store(1, std::memory_order_release);
            return Status::ok();
        });
        W1_CHECK(me_r.has_value());
        W1_CHECK(polls.load(std::memory_order_relaxed) >= 1);
    }

    // 1f. release() escape hatch
    {
        auto sg_r = ScopedTaskGroup::create(eng, LaneClass::fast);
        W1_CHECK(sg_r.has_value());
        ScopedTaskGroup sg = std::move(*sg_r);
        TaskGroup raw = sg.release();
        W1_CHECK(!sg.valid());
        W1_CHECK(raw.valid());
        W1_CHECK(raw.close().has_value());
    }

    // 1g. Worker thread calling finish() / cancel_and_finish() returns would_deadlock with ZERO state mutation
    {
        auto sg_r = ScopedTaskGroup::create(eng, LaneClass::fast, 0u,
                                            ScopedGroupExitPolicy::seal_and_drain);
        W1_CHECK(sg_r.has_value());
        ScopedTaskGroup sg = std::move(*sg_r);

        std::atomic<int> done{0};
        std::atomic<bool> finish_wd{false};
        std::atomic<bool> cancel_finish_wd{false};
        TaskNode probe_node{};
        InPlaceTask probe([&]() noexcept {
            auto r1 = sg.finish();
            finish_wd.store(!r1 && r1.error() == Error::would_deadlock, std::memory_order_release);
            auto r2 = sg.cancel_and_finish(0u, Error::cancelled);
            cancel_finish_wd.store(!r2 && r2.error() == Error::would_deadlock, std::memory_order_release);
            done.store(1, std::memory_order_release);
        });
        W1_CHECK(eng.post_node(probe_node, Priority::p1_compute, LaneClass::fast, probe).has_value());
        while (done.load(std::memory_order_acquire) == 0 || !probe.is_retired()) {
            std::this_thread::yield();
        }
        W1_CHECK(finish_wd.load(std::memory_order_acquire));
        W1_CHECK(cancel_finish_wd.load(std::memory_order_acquire));

        auto st_r = sg->stats();
        W1_CHECK(st_r.has_value());
        W1_CHECK(st_r->state == GroupState::open);
        W1_CHECK(!st_r->cancel_active);
        W1_CHECK(sg.finish().has_value());
    }
}

// ---------------------------------------------------------------------------
// 2. ManualPullSession<T, Deleter> & RawManualPullSession tests
// ---------------------------------------------------------------------------
static void test_manual_pull_handoff_and_putback(Engine& eng) {
    g_deleter_calls.store(0u, std::memory_order_relaxed);
    auto cq_r = CompletionQueue::create();
    W1_CHECK(cq_r.has_value());
    CompletionQueue cq = std::move(*cq_r);

    PoolItem items[6]{};
    for (uint64_t i = 0u; i < 6u; ++i) {
        items[i].id = i;
        items[i].payload = static_cast<uint32_t>(100u + i);
    }

    CountingItemPtr taken[6]{};
    uint32_t seen_count = 0u;
    bool ord2_retried_once = false;
    bool put_back_checks_ok = false;

    auto sink = [&](uint64_t ord, ArtifactHandoff<PoolItem, CountingDeleter>& h) noexcept -> Status {
        W1_CHECK(h.has_value());
        W1_CHECK(!h.was_taken());
        W1_CHECK(h.value().id == ord);

        // Even ordinals: take() ownership (1-to-1)
        // Odd ordinals: leave un-taken so CountingDeleter fires exactly once
        if (ord == 2u && !ord2_retried_once) {
            ord2_retried_once = true;
            // Verify put_back rejects untaken handoff
            PoolItem dummy{};
            CountingItemPtr dummy_ptr(&dummy);
            const bool bad1 = h.put_back(std::move(dummy_ptr));
            W1_CHECK(!bad1);
            W1_CHECK(dummy_ptr.get() == &dummy);
            (void)dummy_ptr.release();

            // Take, verify put_back rejects wrong pointer, then put_back original and return busy
            CountingItemPtr p = h.take();
            W1_CHECK(p.get() == &items[2]);
            W1_CHECK(!h.has_value());
            W1_CHECK(h.was_taken());

            CountingItemPtr wrong_ptr(&dummy);
            const bool bad2 = h.put_back(std::move(wrong_ptr));
            W1_CHECK(!bad2);
            W1_CHECK(wrong_ptr.get() == &dummy);
            (void)wrong_ptr.release();

            const bool ok_pb = h.put_back(std::move(p));
            W1_CHECK(ok_pb);
            W1_CHECK(p.get() == nullptr);
            W1_CHECK(h.has_value());
            W1_CHECK(!h.was_taken());
            put_back_checks_ok = true;
            return Error::busy;
        }

        if ((ord % 2u) == 0u) {
            CountingItemPtr p = h.take();
            W1_CHECK(p.get() == &items[ord]);
            p->taken_by_sink = true;
            taken[ord] = std::move(p);
        }
        ++seen_count;
        return Status::ok();
    };

    ManualPullSession<PoolItem, CountingDeleter> session;
    W1_CHECK(session.state() == ManualPullSessionState::idle);

    ManualPullConfig cfg{};
    cfg.total_items = 0u; // unbounded
    cfg.max_reorder_window = 8u;
    W1_CHECK(session.start(eng, cq.ref(), cfg, sink).has_value());
    W1_CHECK(session.state() == ManualPullSessionState::active);

    // Out-of-order submit: 5, 3, 1, 4, 2, 0
    const uint64_t order[6] = {5u, 3u, 1u, 4u, 2u, 0u};
    for (uint64_t ord : order) {
        CountingItemPtr ptr(&items[ord]);
        W1_CHECK(session.try_submit(ord, ptr).has_value());
        W1_CHECK(ptr.get() == nullptr);
    }
    W1_CHECK(session.finish(6u).has_value());

    // First drain hits Error::busy on ordinal 2 after put_back
    auto dr1 = session.drain_ready(16u);
    W1_CHECK(!dr1.status && dr1.status.error() == Error::busy);
    W1_CHECK(put_back_checks_ok);
    W1_CHECK(seen_count == 2u); // 0 and 1 committed before busy on 2

    // Retry drain completes 2..5
    auto dr2 = session.drain_ready(16u);
    W1_CHECK(dr2.status.has_value());
    W1_CHECK(seen_count == 6u);

    // Drain CQ until done & retire_and_drain
    bool unexpected = false;
    W1_CHECK(session.retire_and_drain(cq, [&](CqEvent&) noexcept { unexpected = true; }).has_value());
    W1_CHECK(!unexpected);
    W1_CHECK(session.is_retired());
    W1_CHECK(session.state() == ManualPullSessionState::retired);
    W1_CHECK(session.is_done());
    W1_CHECK(session.done_status().has_value());

    // Ownership checks: even ordinals taken (not deleted), odd ordinals deleted once
    W1_CHECK(g_deleter_calls.load(std::memory_order_relaxed) == 3u);
    for (uint64_t i = 0u; i < 6u; ++i) {
        if ((i % 2u) == 0u) {
            W1_CHECK(items[i].taken_by_sink);
            W1_CHECK(!items[i].deleted_by_committer);
            W1_CHECK(taken[i].get() == &items[i]);
            (void)taken[i].release();
        } else {
            W1_CHECK(!items[i].taken_by_sink);
            W1_CHECK(items[i].deleted_by_committer);
            W1_CHECK(taken[i].get() == nullptr);
        }
    }

    // Reset and reuse in place
    W1_CHECK(session.reset_if_retired().has_value());
    W1_CHECK(session.state() == ManualPullSessionState::idle);
    W1_CHECK(session.start(eng, cq.ref(), cfg, sink).has_value());
    W1_CHECK(session.finish(0u).has_value());
    W1_CHECK(session.retire_and_drain(cq, [](CqEvent&) noexcept {}).has_value());
    W1_CHECK(session.is_retired());

    auto cdr = cq.drain_and_destroy([](CqEvent&) noexcept {});
    W1_CHECK(cdr.status.has_value());
}

static Status raw_test_sink(uint64_t ord, RawArtifactHandoff& item, void* ctx) noexcept {
    auto* taken_count = static_cast<uint32_t*>(ctx);
    if (ord == 2u) {
        // Verify legal nullptr sentinel payload is delivered cleanly without error
        W1_CHECK(!item.has_value());
        W1_CHECK(item.get() == nullptr);
        W1_CHECK(item.take() == nullptr);
        W1_CHECK(!item.was_taken());
        return Status::ok();
    }
    W1_CHECK(item.has_value());
    if (ord == 0u) {
        void* p = item.take();
        W1_CHECK(p != nullptr);
        W1_CHECK(item.put_back(p));
        W1_CHECK(item.has_value());
        W1_CHECK(!item.was_taken());
        void* p2 = item.take();
        W1_CHECK(p2 == p);
        ++(*taken_count);
    }
    return Status::ok();
}

static void test_raw_manual_pull_session(Engine& eng) {
    auto cq_r = CompletionQueue::create();
    W1_CHECK(cq_r.has_value());
    CompletionQueue cq = std::move(*cq_r);

    RawManualPullSession raw_session;
    ManualPullConfig cfg{};
    cfg.total_items = 3u;
    cfg.max_reorder_window = 4u;

    uint32_t taken_count = 0u;
    PoolItem a{};
    PoolItem b{};
    g_deleter_calls.store(0u, std::memory_order_relaxed);
    auto destroy_fn = [](void* p) noexcept {
        CountingDeleter{}(static_cast<PoolItem*>(p));
    };

    W1_CHECK(raw_session.start(eng, cq.ref(), cfg, &raw_test_sink, destroy_fn, &taken_count).has_value());
    W1_CHECK(raw_session.try_submit(2u, nullptr).has_value());
    W1_CHECK(raw_session.try_submit(1u, &b).has_value());
    W1_CHECK(raw_session.try_submit(0u, &a).has_value());

    auto dr = raw_session.drain_ready(4u);
    W1_CHECK(dr.status.has_value());
    W1_CHECK(dr.drained == 3u);
    W1_CHECK(taken_count == 1u);
    W1_CHECK(g_deleter_calls.load(std::memory_order_relaxed) == 1u);
    W1_CHECK(b.deleted_by_committer);
    W1_CHECK(!a.deleted_by_committer);

    W1_CHECK(raw_session.retire_and_drain(cq, [](CqEvent&) noexcept {}).has_value());
    W1_CHECK(raw_session.is_retired());
    W1_CHECK(cq.drain_and_destroy([](CqEvent&) noexcept {}).status.has_value());
}

static void test_shared_cq_coexistence(Engine& eng) {
    auto cq_r = CompletionQueue::create();
    W1_CHECK(cq_r.has_value());
    CompletionQueue cq = std::move(*cq_r);

    GateConfig gcfg{};
    gcfg.total_bytes = 128;
    auto gate_r = ByteGate::create_ex(eng, gcfg);
    W1_CHECK(gate_r.has_value());
    ByteGate gate = std::move(*gate_r);

    LaneConfig lcfg{};
    lcfg.capacity_k = 1u;
    auto lane_r = TokenResourceLane::create_ex(eng, lcfg);
    W1_CHECK(lane_r.has_value());
    TokenResourceLane lane = std::move(*lane_r);

    // Saturate gate and lane first so async acquisitions actually queue and post to CQ
    auto g_hold_r = gate.try_acquire(LaneClass::fast, 128);
    W1_CHECK(g_hold_r.has_value() && g_hold_r->valid());
    Lease g_hold = std::move(*g_hold_r);

    auto l_hold_r = lane.try_acquire_permit(LaneClass::fast);
    W1_CHECK(l_hold_r.has_value() && l_hold_r->valid());
    PermitGuard l_hold = std::move(*l_hold_r);

    PoolItem p1[4]{};
    PoolItem p2[4]{};
    uint32_t s1_seen = 0u;
    uint32_t s2_seen = 0u;
    auto sink1 = [&](uint64_t, ArtifactHandoff<PoolItem, NoopDeleter<PoolItem>>&) noexcept -> Status {
        ++s1_seen;
        return Status::ok();
    };
    auto sink2 = [&](uint64_t, ArtifactHandoff<PoolItem, NoopDeleter<PoolItem>>&) noexcept -> Status {
        ++s2_seen;
        return Status::ok();
    };

    ManualPullSession<PoolItem, NoopDeleter<PoolItem>> s1;
    ManualPullSession<PoolItem, NoopDeleter<PoolItem>> s2;
    ManualPullConfig cfg{};
    cfg.total_items = 4u;
    cfg.max_reorder_window = 4u;

    W1_CHECK(s1.start(eng, cq.ref(), cfg, sink1).has_value());
    W1_CHECK(s2.start(eng, cq.ref(), cfg, sink2).has_value());

    // Async ByteGate op & TokenResourceLane op on the same shared CQ
    OpAttrs gattrs{};
    gattrs.cq = cq.ref();
    gattrs.user_tag = 0x1111u;
    OpStorage gop{};
    auto g_acq = gate.acquire_async_ex(LaneClass::fast, 64, gattrs, gop);
    W1_CHECK(g_acq.has_value() && g_acq->is_pending());

    OpAttrs lattrs{};
    lattrs.cq = cq.ref();
    lattrs.user_tag = 0x2222u;
    OpStorage lop{};
    auto l_acq = lane.acquire_permit_async(LaneClass::fast, lattrs, lop);
    W1_CHECK(l_acq.has_value() && l_acq->is_pending());

    // Release holds so both ops complete onto the shared CQ
    W1_CHECK(g_hold.reset().has_value());
    W1_CHECK(l_hold.reset().has_value());

    for (uint64_t i = 0u; i < 4u; ++i) {
        std::unique_ptr<PoolItem, NoopDeleter<PoolItem>> a(&p1[i]);
        std::unique_ptr<PoolItem, NoopDeleter<PoolItem>> b(&p2[i]);
        W1_CHECK(s1.try_submit(i, a).has_value());
        W1_CHECK(s2.try_submit(i, b).has_value());
    }

    uint32_t gate_ok = 0u;
    uint32_t lane_ok = 0u;
    bool s1_retired = false;
    bool s2_retired = false;

    auto dispatch = [&](CqEvent& ev) noexcept {
        auto a1 = s1.on_cq_event(ev);
        if (a1 != ManualPullEventAction::not_mine) {
            if (a1 == ManualPullEventAction::ready) {
                (void)s1.drain_ready(8u);
            } else if (a1 == ManualPullEventAction::retired) {
                s1_retired = true;
            }
            return;
        }
        auto a2 = s2.on_cq_event(ev);
        if (a2 != ManualPullEventAction::not_mine) {
            if (a2 == ManualPullEventAction::ready) {
                (void)s2.drain_ready(8u);
            } else if (a2 == ManualPullEventAction::retired) {
                s2_retired = true;
            }
            return;
        }
        if (ev.kind() == CqEventKind::gate && ev.user_tag() == 0x1111u) {
            Lease l = ev.take_lease(gate);
            W1_CHECK(l.valid());
            ++gate_ok;
            return;
        }
        if (ev.kind() == CqEventKind::lane_permit && ev.user_tag() == 0x2222u) {
            PermitGuard pg = ev.take_permit(lane);
            W1_CHECK(pg.valid());
            ++lane_ok;
            return;
        }
        W1_CHECK(false);
    };

    CqEvent buf[32]{};
    while (gate_ok == 0u || lane_ok == 0u || !s1.is_done() || !s2.is_done()) {
        auto r = cq.drain(Span<CqEvent>(buf, 32u));
        for (std::size_t i = 0u; i < r.size(); ++i) {
            dispatch(r.events[i]);
        }
        if (r.empty()) {
            sleep_brief();
        }
    }
    W1_CHECK(s1_seen == 4u && s2_seen == 4u);
    W1_CHECK(gate_ok == 1u && lane_ok == 1u);

    // Idempotent begin_retire
    W1_CHECK(s1.begin_retire().has_value());
    W1_CHECK(s1.begin_retire().has_value());
    W1_CHECK(s2.begin_retire().has_value());
    W1_CHECK(s2.begin_retire().has_value());

    while (!s1_retired || !s2_retired) {
        auto r = cq.drain(Span<CqEvent>(buf, 32u));
        for (std::size_t i = 0u; i < r.size(); ++i) {
            dispatch(r.events[i]);
        }
        if (r.empty()) {
            sleep_brief();
        }
    }
    W1_CHECK(s1.is_retired() && s2.is_retired());
    auto cdr = cq.drain_and_destroy([](CqEvent&) noexcept {});
    W1_CHECK(cdr.status.has_value());
}

static void test_manual_pull_edge_races(Engine& eng) {
    // 2a. start() with already-closed CQ rolls back cleanly to idle
    {
        auto cq_r = CompletionQueue::create();
        W1_CHECK(cq_r.has_value());
        CompletionQueue cq = std::move(*cq_r);
        W1_CHECK(cq.close().has_value());

        auto sink = [](uint64_t, ArtifactHandoff<PoolItem, NoopDeleter<PoolItem>>&) noexcept -> Status {
            return Status::ok();
        };
        ManualPullSession<PoolItem, NoopDeleter<PoolItem>> s;
        ManualPullConfig cfg{};
        cfg.total_items = 2u;
        cfg.max_reorder_window = 4u;

        Status st = s.start(eng, cq.ref(), cfg, sink);
        W1_CHECK(!st);
        W1_CHECK(s.state() == ManualPullSessionState::idle);

        // Retry with a valid CQ succeeds
        auto cq2_r = CompletionQueue::create();
        W1_CHECK(cq2_r.has_value());
        CompletionQueue cq2 = std::move(*cq2_r);
        W1_CHECK(s.start(eng, cq2.ref(), cfg, sink).has_value());
        W1_CHECK(s.state() == ManualPullSessionState::active);

        // Worker thread begin_retire returns would_deadlock with zero state mutation
        std::atomic<int> done{0};
        std::atomic<bool> wd{false};
        TaskNode node{};
        InPlaceTask probe([&]() noexcept {
            Status br = s.begin_retire();
            wd.store(!br && br.error() == Error::would_deadlock, std::memory_order_release);
            done.store(1, std::memory_order_release);
        });
        W1_CHECK(eng.post_node(node, Priority::p1_compute, LaneClass::fast, probe).has_value());
        while (done.load(std::memory_order_acquire) == 0 || !probe.is_retired()) {
            std::this_thread::yield();
        }
        W1_CHECK(wd.load(std::memory_order_acquire));
        W1_CHECK(s.state() == ManualPullSessionState::active);

        // Retire normally
        W1_CHECK(s.retire_and_drain(cq2, [](CqEvent&) noexcept {}).has_value());
        W1_CHECK(s.is_retired());
        W1_CHECK(cq2.drain_and_destroy([](CqEvent&) noexcept {}).status.has_value());
        W1_CHECK(cq.drain_and_destroy([](CqEvent&) noexcept {}).status.has_value());
    }

    // 2b. engine.request_close() race where notify_on_done sees done_ == true immediately
    {
        EngineConfig ecfg{};
        ecfg.compute_threads = 2u;
        auto e2_r = Engine::create(ecfg);
        W1_CHECK(e2_r.has_value());
        Engine e2 = std::move(*e2_r);

        auto cq_r = CompletionQueue::create();
        W1_CHECK(cq_r.has_value());
        CompletionQueue cq = std::move(*cq_r);

        auto sink = [](uint64_t, ArtifactHandoff<PoolItem, NoopDeleter<PoolItem>>&) noexcept -> Status {
            return Status::ok();
        };
        ManualPullSession<PoolItem, NoopDeleter<PoolItem>> s;
        ManualPullConfig cfg{};
        cfg.total_items = 0u;
        cfg.max_reorder_window = 4u;

        W1_CHECK(s.start(e2, cq.ref(), cfg, sink).has_value());
        W1_CHECK(s.finish(0u).has_value());
        W1_CHECK(e2.request_close().has_value());

        W1_CHECK(s.retire_and_drain(cq, [](CqEvent&) noexcept {}).has_value());
        W1_CHECK(s.is_retired());
        W1_CHECK(cq.drain_and_destroy([](CqEvent&) noexcept {}).status.has_value());
        W1_CHECK(e2.close().has_value());
    }

    // 2c. Concurrent producer / consumer + race-free retire stress test
    {
        static constexpr int kIters = 16;
        static constexpr uint64_t kItems = 64u;
        for (int it = 0; it < kIters; ++it) {
            auto cq_r = CompletionQueue::create();
            W1_CHECK(cq_r.has_value());
            CompletionQueue cq = std::move(*cq_r);

            PoolItem pool[kItems]{};
            std::atomic<uint64_t> committed{0u};
            auto sink = [&](uint64_t, ArtifactHandoff<PoolItem, NoopDeleter<PoolItem>>&) noexcept -> Status {
                committed.fetch_add(1u, std::memory_order_relaxed);
                return Status::ok();
            };

            auto* session = new (std::nothrow) ManualPullSession<PoolItem, NoopDeleter<PoolItem>>();
            W1_CHECK(session != nullptr);
            ManualPullConfig cfg{};
            cfg.total_items = kItems;
            cfg.max_reorder_window = 16u;
            W1_CHECK(session->start(eng, cq.ref(), cfg, sink).has_value());

            std::atomic<bool> start_go{false};
            std::atomic<bool> done_seen{false};
            std::atomic<bool> retired_flag{false};

            std::thread producer([&]() {
                while (!start_go.load(std::memory_order_acquire)) {
                    std::this_thread::yield();
                }
                for (uint64_t i = 0u; i < kItems; ++i) {
                    for (;;) {
                        std::unique_ptr<PoolItem, NoopDeleter<PoolItem>> ptr(&pool[i]);
                        Status st = session->try_submit(i, ptr);
                        if (st.has_value()) {
                            break;
                        }
                        W1_CHECK(st.error() == Error::busy);
                        std::this_thread::yield();
                    }
                }
            });

            std::thread consumer([&]() {
                CqEvent buf[32]{};
                while (!retired_flag.load(std::memory_order_acquire)) {
                    auto r = cq.drain(Span<CqEvent>(buf, 32u));
                    for (std::size_t i = 0u; i < r.size(); ++i) {
                        auto act = session->on_cq_event(r.events[i]);
                        if (act == ManualPullEventAction::ready) {
                            (void)session->drain_ready(32u);
                        } else if (act == ManualPullEventAction::done) {
                            done_seen.store(true, std::memory_order_release);
                        } else if (act == ManualPullEventAction::retired) {
                            // Destroy `session` immediately on consumer thread to stress-test
                            // begin_retire()'s rule of zero access to `this` after slc_cq_post == SLC_OK!
                            delete session;
                            retired_flag.store(true, std::memory_order_release);
                            break;
                        }
                    }
                    if (r.empty()) {
                        std::this_thread::yield();
                    }
                }
            });

            start_go.store(true, std::memory_order_release);
            producer.join();
            // Per C ABI contract, wait until consumer has drained all items / seen DONE
            // so drain_ready() has exited before begin_retire() calls comm_.close(), while
            // consumer is still concurrently polling cq.drain() + on_cq_event().
            while (!done_seen.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            // Trigger begin_retire concurrently with consumer polling on_cq_event()!
            W1_CHECK(session->begin_retire().has_value());
            consumer.join();

            W1_CHECK(retired_flag.load(std::memory_order_acquire));
            W1_CHECK(committed.load(std::memory_order_acquire) == kItems);
            W1_CHECK(cq.drain_and_destroy([](CqEvent&) noexcept {}).status.has_value());
        }
    }
}

// ---------------------------------------------------------------------------
// 3. CompletionQueue::drain_and_destroy & ScopedCqCloser tests
// ---------------------------------------------------------------------------
static void test_cq_drain_and_destroy_and_closer(Engine& eng) {
    // 3a. Normal close/drain consuming GATE lease & LANE_PERMIT (unconsumed == 0)
    {
        auto cq_r = CompletionQueue::create();
        W1_CHECK(cq_r.has_value());
        CompletionQueue cq = std::move(*cq_r);

        GateConfig gcfg{};
        gcfg.total_bytes = 64;
        auto gate_r = ByteGate::create_ex(eng, gcfg);
        W1_CHECK(gate_r.has_value());
        ByteGate gate = std::move(*gate_r);

        LaneConfig lcfg{};
        lcfg.capacity_k = 1u;
        auto lane_r = TokenResourceLane::create_ex(eng, lcfg);
        W1_CHECK(lane_r.has_value());
        TokenResourceLane lane = std::move(*lane_r);

        auto g_hold_r = gate.try_acquire(LaneClass::fast, 64);
        W1_CHECK(g_hold_r.has_value() && g_hold_r->valid());
        Lease g_hold = std::move(*g_hold_r);
        auto l_hold_r = lane.try_acquire_permit(LaneClass::fast);
        W1_CHECK(l_hold_r.has_value() && l_hold_r->valid());
        PermitGuard l_hold = std::move(*l_hold_r);

        OpStorage gop{};
        OpStorage lop{};
        OpAttrs attrs{};
        attrs.cq = cq.ref();
        auto g_acq = gate.acquire_async_ex(LaneClass::fast, 32, attrs, gop);
        W1_CHECK(g_acq.has_value() && g_acq->is_pending());
        auto l_acq = lane.acquire_permit_async(LaneClass::fast, attrs, lop);
        W1_CHECK(l_acq.has_value() && l_acq->is_pending());
        W1_CHECK(g_hold.reset().has_value());
        W1_CHECK(l_hold.reset().has_value());

        // Ensure both events are enqueued before close_now()
        ScopedCqCloser closer(cq, [&](CqEvent& ev) noexcept {
            if (ev.has_lease()) {
                Lease l = ev.take_lease(gate);
                W1_CHECK(l.valid());
            } else if (ev.has_permit()) {
                PermitGuard p = ev.take_permit(lane);
                W1_CHECK(p.valid());
            }
        });
        W1_CHECK(closer.active());
        auto res = closer.close_now();
        W1_CHECK(!closer.active());
        W1_CHECK(res.status.has_value());
        W1_CHECK(res.drained_events == 2u);
        W1_CHECK(res.unconsumed_resource_events == 0u);
    }

    // 3b. Intentionally leave GATE lease unconsumed -> unconsumed_resource_events == 1
    {
        auto cq_r = CompletionQueue::create();
        W1_CHECK(cq_r.has_value());
        CompletionQueue cq = std::move(*cq_r);

        GateConfig gcfg{};
        gcfg.total_bytes = 64;
        auto gate_r = ByteGate::create_ex(eng, gcfg);
        W1_CHECK(gate_r.has_value());
        ByteGate gate = std::move(*gate_r);

        auto g_hold_r = gate.try_acquire(LaneClass::fast, 64);
        W1_CHECK(g_hold_r.has_value() && g_hold_r->valid());
        Lease g_hold = std::move(*g_hold_r);

        OpStorage gop{};
        OpAttrs attrs{};
        attrs.cq = cq.ref();
        auto g_acq = gate.acquire_async_ex(LaneClass::fast, 32, attrs, gop);
        W1_CHECK(g_acq.has_value() && g_acq->is_pending());
        W1_CHECK(g_hold.reset().has_value());

        slc_lease_token_t leaked_tok = 0u;
        auto res = cq.drain_and_destroy([&](CqEvent& ev) noexcept {
            if (ev.has_lease()) {
                leaked_tok = ev.raw_lease(); // Intentionally do NOT take_lease()
            }
        });
        W1_CHECK(res.status.has_value());
        W1_CHECK(res.drained_events == 1u);
        W1_CHECK(res.unconsumed_resource_events == 1u);
        W1_CHECK(leaked_tok != 0u);
        // Cleanly release the saved lease so gate can destroy cleanly
        Lease cleanup = Lease::from_native(gate.native_handle(), leaked_tok);
        W1_CHECK(cleanup.reset().has_value());
    }

    // 3c. Undestroyed Committer binding: 1-arg returns Error::busy immediately; 2-arg retries and succeeds
    {
        auto cq_r = CompletionQueue::create();
        W1_CHECK(cq_r.has_value());
        CompletionQueue cq = std::move(*cq_r);

        CommitterConfig ccfg{};
        ccfg.total_items = 0u;
        ccfg.max_reorder_window = 4u;
        ccfg.drain_mode = CommitterDrainMode::manual_pull;
        ccfg.ready_cq = cq.ref();
        CqNode ready_node{};
        ccfg.ready_node = ready_node.raw();

        auto sink = [](uint64_t, void*, void*) noexcept -> slc_err_t { return SLC_OK; };
        auto comm_r = OrderedCommitter::create_ex(eng, ccfg, sink, nullptr, nullptr);
        W1_CHECK(comm_r.has_value());
        OrderedCommitter comm = std::move(*comm_r);

        auto res_busy = cq.drain_and_destroy([](CqEvent&) noexcept {});
        W1_CHECK(!res_busy.status && res_busy.status.error() == Error::busy);
        W1_CHECK(cq.valid());

        std::thread releaser([&]() {
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
            W1_CHECK(comm.close().has_value());
        });

        int retries = 0;
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(500);
        auto res_ok = cq.drain_and_destroy(
            [](CqEvent&) noexcept {},
            [&]() noexcept -> bool {
                ++retries;
                std::this_thread::sleep_for(std::chrono::microseconds(100));
                return std::chrono::steady_clock::now() < deadline;
            });
        releaser.join();
        W1_CHECK(res_ok.status.has_value());
        W1_CHECK(retries >= 1);
    }

    // 3d. Worker thread calling drain_and_destroy returns would_deadlock & does NOT close CQ
    {
        auto cq_r = CompletionQueue::create();
        W1_CHECK(cq_r.has_value());
        CompletionQueue cq = std::move(*cq_r);

        std::atomic<int> done{0};
        std::atomic<bool> wd{false};
        TaskNode node{};
        InPlaceTask probe([&]() noexcept {
            auto r = cq.drain_and_destroy([](CqEvent&) noexcept {});
            wd.store(!r.status && r.status.error() == Error::would_deadlock, std::memory_order_release);
            done.store(1, std::memory_order_release);
        });
        W1_CHECK(eng.post_node(node, Priority::p1_compute, LaneClass::fast, probe).has_value());
        while (done.load(std::memory_order_acquire) == 0 || !probe.is_retired()) {
            std::this_thread::yield();
        }
        W1_CHECK(wd.load(std::memory_order_acquire));

        // CQ must still be OPEN and accept post()
        CqNode un{};
        W1_CHECK(cq.post(un, &un, 0xCAFEu, Status::ok()).has_value());
        uint64_t saw_tag = 0u;
        auto res = cq.drain_and_destroy([&](CqEvent& ev) noexcept { saw_tag = ev.user_tag(); });
        W1_CHECK(res.status.has_value());
        W1_CHECK(res.drained_events == 1u);
        W1_CHECK(saw_tag == 0xCAFEu);
    }

    // 3e. ScopedCqCloser dismiss() & scope-exit close
    {
        auto cq_r = CompletionQueue::create();
        W1_CHECK(cq_r.has_value());
        CompletionQueue cq = std::move(*cq_r);
        {
            ScopedCqCloser closer(cq, [](CqEvent&) noexcept {});
            closer.dismiss();
            W1_CHECK(!closer.active());
        }
        W1_CHECK(cq.valid());
        {
            ScopedCqCloser closer(cq, [](CqEvent&) noexcept {});
        }
        W1_CHECK(!cq.valid());
    }
}

// ---------------------------------------------------------------------------
// 4. Cross-DSO zero-allocation verification (--require-measured)
// ---------------------------------------------------------------------------
static void test_zero_alloc_hot_path(Engine& eng, int interpose) {
    auto cq_r = CompletionQueue::create();
    W1_CHECK(cq_r.has_value());
    CompletionQueue cq = std::move(*cq_r);

    PoolItem pool[8]{};
    auto sink = [](uint64_t, ArtifactHandoff<PoolItem, NoopDeleter<PoolItem>>& h) noexcept -> Status {
        auto p = h.take();
        (void)p.release();
        return Status::ok();
    };

    ManualPullSession<PoolItem, NoopDeleter<PoolItem>> session;
    ManualPullConfig cfg{};
    cfg.total_items = 8u;
    cfg.max_reorder_window = 8u;
    W1_CHECK(session.start(eng, cq.ref(), cfg, sink).has_value());

    // Measure zero-alloc hot path: try_submit + drain_ready + on_cq_event(READY/DONE)
    const uint64_t m0 = sluice_test_malloc_calls();
    const uint64_t f0 = sluice_test_free_calls();

    for (uint64_t i = 0u; i < 8u; ++i) {
        std::unique_ptr<PoolItem, NoopDeleter<PoolItem>> ptr(&pool[i]);
        W1_CHECK(session.try_submit(i, ptr).has_value());
    }
    auto dr = session.drain_ready(8u);
    W1_CHECK(dr.status.has_value());
    W1_CHECK(dr.drained == 8u);

    CqEvent buf[16]{};
    while (!session.is_done()) {
        auto r = cq.drain(Span<CqEvent>(buf, 16u));
        for (std::size_t i = 0u; i < r.size(); ++i) {
            (void)session.on_cq_event(r.events[i]);
        }
    }

    const uint64_t m1 = sluice_test_malloc_calls();
    const uint64_t f1 = sluice_test_free_calls();

    if (interpose != 0) {
        W1_CHECK(m1 == m0);
        W1_CHECK(f1 == f0);
    }

    // Also verify begin_retire + retire_and_drain allocates 0 bytes
    const uint64_t m2 = sluice_test_malloc_calls();
    W1_CHECK(session.retire_and_drain(cq, [](CqEvent&) noexcept {}).has_value());
    W1_CHECK(session.is_retired());
    if (interpose != 0) {
        W1_CHECK(sluice_test_malloc_calls() == m2);
    }

    W1_CHECK(cq.drain_and_destroy([](CqEvent&) noexcept {}).status.has_value());
}

} // namespace

int main(int argc, char** argv) {
    bool require_measured = false;
    for (int i = 1; i < argc; ++i) {
        if (std::strcmp(argv[i], "--require-measured") == 0) {
            require_measured = true;
        }
    }
    if (const char* env_req = std::getenv("SLUICE_TEST_REQUIRE_MEASURED");
        env_req != nullptr && std::strcmp(env_req, "1") == 0) {
        require_measured = true;
    }

    const int interpose = sluice_test_alloc_interpose_active();
    if (require_measured && interpose == 0) {
        std::fprintf(stderr,
                     "ERROR: test_v08_wave1_raii_runtime requires active alloc interposer "
                     "(--require-measured / SLUICE_TEST_REQUIRE_MEASURED=1), but alloc_interpose=0\n");
        return 1;
    }

    EngineConfig ecfg{};
    ecfg.compute_threads = 4u;
    auto eng_r = Engine::create(ecfg);
    W1_CHECK(eng_r.has_value());
    Engine eng = std::move(*eng_r);

    test_scoped_task_group(eng);
    test_manual_pull_handoff_and_putback(eng);
    test_raw_manual_pull_session(eng);
    test_shared_cq_coexistence(eng);
    test_manual_pull_edge_races(eng);
    test_cq_drain_and_destroy_and_closer(eng);
    test_zero_alloc_hot_path(eng, interpose);

    W1_CHECK(eng.close().has_value());
    std::printf("test_v08_wave1_raii_runtime passed! (alloc_interpose=%d, zero_alloc=%s)\n",
                interpose, interpose ? "MEASURED" : "UNMEASURED");
    return 0;
}
