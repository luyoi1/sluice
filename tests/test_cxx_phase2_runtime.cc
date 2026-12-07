#include <sluice/cxx/config.hpp>
#include <sluice/cxx/engine.hpp>
#include <sluice/cxx/op.hpp>

#include <atomic>
#include <cstdint>

namespace {

struct TestGateAcquireReturnHook {
    void (*before_return)(void*) noexcept = nullptr;
    void* ctx = nullptr;
};

thread_local TestGateAcquireReturnHook g_test_gate_acquire_return_hook{};

inline slc_err_t test_slc_gate_acquire_async_adapter(
    slc_gate_t gate,
    slc_group_t grp_or_null,
    uint32_t ordinal,
    slc_lane_class_t cls,
    int64_t est_bytes,
    slc_op_storage_t* storage,
    slc_gate_complete_fn_t cb,
    void* cb_ctx,
    slc_lease_token_t* out_lease_if_ok,
    slc_op_t* out_op) noexcept {
    const slc_err_t rc = ::slc_gate_acquire_async(
        gate, grp_or_null, ordinal, cls, est_bytes, storage, cb, cb_ctx, out_lease_if_ok, out_op);
    if (g_test_gate_acquire_return_hook.before_return != nullptr) {
        auto fn = g_test_gate_acquire_return_hook.before_return;
        void* ctx = g_test_gate_acquire_return_hook.ctx;
        g_test_gate_acquire_return_hook = {};
        fn(ctx);
    }
    return rc;
}

inline slc_err_t test_slc_gate_acquire_async_ex_adapter(
    slc_gate_t gate,
    slc_group_t grp_or_null,
    uint32_t ordinal,
    slc_lane_class_t cls,
    int64_t est_bytes,
    const slc_op_attrs_t* attrs_or_null,
    slc_op_storage_t* storage,
    slc_gate_complete_fn_t cb_or_null,
    void* cb_or_cq_ctx,
    slc_lease_token_t* out_lease_if_ok,
    slc_op_t* out_op) noexcept {
    const slc_err_t rc = ::slc_gate_acquire_async_ex(
        gate,
        grp_or_null,
        ordinal,
        cls,
        est_bytes,
        attrs_or_null,
        storage,
        cb_or_null,
        cb_or_cq_ctx,
        out_lease_if_ok,
        out_op);
    if (g_test_gate_acquire_return_hook.before_return != nullptr) {
        auto fn = g_test_gate_acquire_return_hook.before_return;
        void* ctx = g_test_gate_acquire_return_hook.ctx;
        g_test_gate_acquire_return_hook = {};
        fn(ctx);
    }
    return rc;
}

} // namespace

#define slc_gate_acquire_async test_slc_gate_acquire_async_adapter
#define slc_gate_acquire_async_ex test_slc_gate_acquire_async_ex_adapter
#include <sluice/cxx/gate.hpp>
#undef slc_gate_acquire_async
#undef slc_gate_acquire_async_ex

#include <sluice/cxx.hpp>
#include <sluice/cxx/exceptions.hpp>

#include <array>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <thread>
#include <type_traits>
#include <vector>

#if !defined(__SANITIZE_ADDRESS__) && !defined(__SANITIZE_THREAD__)
#  if defined(__has_feature)
#    if !__has_feature(address_sanitizer) && !__has_feature(thread_sanitizer)
#      define SLUICE_CXX_TEST_COUNT_MALLOC 1
#    endif
#  else
#    define SLUICE_CXX_TEST_COUNT_MALLOC 1
#  endif
#endif

#if defined(SLUICE_CXX_TEST_COUNT_MALLOC) && (defined(__linux__) || defined(__APPLE__))
#  define SLUICE_CXX_HAS_INTERPOSE 1
extern "C" uint64_t sluice_test_malloc_calls() noexcept;
extern "C" uint64_t sluice_test_free_calls() noexcept;
#else
#  define SLUICE_CXX_HAS_INTERPOSE 0
#endif

#ifndef SLUICE_TEST_SHARED_BUILD
#  define SLUICE_TEST_SHARED_BUILD 0
#endif

#ifndef SLUICE_CXX_IS_RELEASE_CONFIG
#  define SLUICE_CXX_IS_RELEASE_CONFIG 0
#endif

#define RT_CHECK(cond)                                                           \
    do {                                                                         \
        if (!(cond)) {                                                           \
            std::fprintf(stderr, "P2 RUNTIME CHECK FAILED at %s:%d: %s\n",       \
                         __FILE__, __LINE__, #cond);                             \
            std::abort();                                                        \
        }                                                                        \
    } while (0)

namespace {

using namespace sluice::cxx;

// Verify B2 rejection even in an exception-enabled TU
struct ThrowingDefaultCtor {
    ThrowingDefaultCtor() noexcept(false) {}
    ~ThrowingDefaultCtor() noexcept = default;
};

Status throwing_ws_init(uint32_t, ThrowingDefaultCtor&) noexcept { return Status::ok(); }
Status throwing_ws_init_ctx(uint32_t, ThrowingDefaultCtor&, int*) noexcept { return Status::ok(); }
Status throwing_permit_init(uint32_t, ThrowingDefaultCtor&) noexcept { return Status::ok(); }
Status throwing_permit_init_ctx(uint32_t, ThrowingDefaultCtor&, int*) noexcept { return Status::ok(); }

template <typename T, auto InitFn, typename = void>
struct can_for_type_init : std::false_type {};
template <typename T, auto InitFn>
struct can_for_type_init<
    T, InitFn, std::void_t<decltype(SlotWorkspaceOps::for_type_init<T, InitFn>(1u))>>
    : std::true_type {};

template <typename T, auto InitFn, typename Ctx, typename = void>
struct can_for_type_init_ctx : std::false_type {};
template <typename T, auto InitFn, typename Ctx>
struct can_for_type_init_ctx<
    T, InitFn, Ctx,
    std::void_t<decltype(SlotWorkspaceOps::for_type_init<T, InitFn>(std::declval<Ctx*>(), 1u))>>
    : std::true_type {};

template <typename P, auto InitFn, typename = void>
struct can_for_permit_init : std::false_type {};
template <typename P, auto InitFn>
struct can_for_permit_init<
    P, InitFn, std::void_t<decltype(LaneOps::for_permit_init<P, InitFn>())>>
    : std::true_type {};

template <typename P, auto InitFn, typename Ctx, typename = void>
struct can_for_permit_init_ctx : std::false_type {};
template <typename P, auto InitFn, typename Ctx>
struct can_for_permit_init_ctx<
    P, InitFn, Ctx,
    std::void_t<decltype(LaneOps::for_permit_init<P, InitFn>(std::declval<Ctx*>()))>>
    : std::true_type {};

static_assert(!can_for_type_init<ThrowingDefaultCtor, &throwing_ws_init>::value);
static_assert(!can_for_type_init_ctx<ThrowingDefaultCtor, &throwing_ws_init_ctx, int>::value);
static_assert(!can_for_permit_init<ThrowingDefaultCtor, &throwing_permit_init>::value);
static_assert(!can_for_permit_init_ctx<ThrowingDefaultCtor, &throwing_permit_init_ctx, int>::value);

// -----------------------------------------------------------------------------
// Tracked artifact for TypedOrderedCommitter & ValueOrderedCommitter
// -----------------------------------------------------------------------------
struct ArtifactCounters {
    std::atomic<int> ctors{0};
    std::atomic<int> dtors{0};
    std::atomic<int> live{0};
};

struct TrackedArtifact {
    uint32_t id = 0u;
    ArtifactCounters* counters = nullptr;
    std::atomic<int>* sink_seq_counter = nullptr;
    int sink_order = -1;
    int destroy_order = -1;
    bool expect_sink = false;
    bool sink_after_destroy_violated = false;

    TrackedArtifact() noexcept = default;

    TrackedArtifact(uint32_t id_in,
                    ArtifactCounters* cnt_in,
                    std::atomic<int>* seq_in,
                    bool expect_sink_in) noexcept
        : id(id_in),
          counters(cnt_in),
          sink_seq_counter(seq_in),
          expect_sink(expect_sink_in) {
        if (counters != nullptr) {
            counters->ctors.fetch_add(1, std::memory_order_relaxed);
            counters->live.fetch_add(1, std::memory_order_relaxed);
        }
    }

    TrackedArtifact(const TrackedArtifact&) = delete;
    TrackedArtifact& operator=(const TrackedArtifact&) = delete;

    TrackedArtifact(TrackedArtifact&& other) noexcept
        : id(other.id),
          counters(other.counters),
          sink_seq_counter(other.sink_seq_counter),
          sink_order(other.sink_order),
          destroy_order(other.destroy_order),
          expect_sink(other.expect_sink),
          sink_after_destroy_violated(other.sink_after_destroy_violated) {
        if (counters != nullptr) {
            counters->ctors.fetch_add(1, std::memory_order_relaxed);
            counters->live.fetch_add(1, std::memory_order_relaxed);
        }
    }

    TrackedArtifact& operator=(TrackedArtifact&&) = delete;

    ~TrackedArtifact() noexcept {
        if (sink_seq_counter != nullptr) {
            destroy_order = sink_seq_counter->fetch_add(1, std::memory_order_acq_rel);
            if (expect_sink && (sink_order < 0 || sink_order >= destroy_order)) {
                sink_after_destroy_violated = true;
            }
            if (!expect_sink && sink_order >= 0) {
                sink_after_destroy_violated = true;
            }
        }
        if (counters != nullptr) {
            counters->dtors.fetch_add(1, std::memory_order_relaxed);
            counters->live.fetch_sub(1, std::memory_order_relaxed);
        }
        RT_CHECK(!sink_after_destroy_violated);
    }
};

void test_typed_ordered_committer_runtime() {
    EngineConfig ecfg{};
    ecfg.compute_threads = 2u;
    Engine eng = or_throw(Engine::create(ecfg));

    // 1. Normal path: unique_ptr&, unique_ptr&&, submit_raw, sink before destroy, exact ctors == dtors
    {
        ArtifactCounters cnt;
        std::atomic<int> seq{0};
        std::vector<uint32_t> committed;

        auto sink = [&committed](uint32_t ord, TrackedArtifact& art) noexcept -> Status {
            RT_CHECK(art.id == ord);
            art.sink_order = art.sink_seq_counter->fetch_add(1, std::memory_order_acq_rel);
            committed.push_back(ord);
            return Status::ok();
        };

        TypedOrderedCommitter<TrackedArtifact> comm =
            or_throw(TypedOrderedCommitter<TrackedArtifact>::create(eng, 4u, 4u, sink));

        auto p0 = std::make_unique<TrackedArtifact>(0u, &cnt, &seq, true);
        auto p1 = std::make_unique<TrackedArtifact>(1u, &cnt, &seq, true);
        auto p2 = std::make_unique<TrackedArtifact>(2u, &cnt, &seq, true);
        auto* p3_raw = new TrackedArtifact(3u, &cnt, &seq, true);

        // Submit out of order
        or_throw(comm.submit(2u, std::move(p2)));
        RT_CHECK(p2 == nullptr);
        or_throw(comm.submit(1u, p1));
        RT_CHECK(p1 == nullptr);
        RT_CHECK(comm.submit_raw(0u, nullptr).error() == Error::invalid_arg);
        or_throw(comm.submit_raw(3u, p3_raw));
        or_throw(comm.submit(0u, p0));
        RT_CHECK(p0 == nullptr);

        // Duplicate ordinal rejected & restores lvalue unique_ptr without leak!
        auto dup = std::make_unique<TrackedArtifact>(99u, &cnt, &seq, false);
        const Status dup_st = comm.submit(0u, dup);
        RT_CHECK(!dup_st && dup != nullptr);
        dup.reset();

        or_throw(comm.wait_all());
        or_throw(comm.close());
        RT_CHECK((committed == std::vector<uint32_t>{0u, 1u, 2u, 3u}));
        RT_CHECK(cnt.ctors.load() == cnt.dtors.load() && cnt.live.load() == 0);
    }

    // 2. Sink failure path: item 0 fails sink, buffered item 1 skips sink and is destroyed;
    //    sink failure does not undo already-succeeded submit.
    {
        ArtifactCounters cnt;
        std::atomic<int> seq{0};
        std::atomic<int> sink_calls{0};
        auto fail_sink = [&sink_calls](uint32_t ord, TrackedArtifact& art) noexcept -> Status {
            sink_calls.fetch_add(1, std::memory_order_relaxed);
            art.sink_order = art.sink_seq_counter->fetch_add(1, std::memory_order_acq_rel);
            RT_CHECK(ord == 0u);
            return Error::over_budget;
        };

        auto comm = or_throw(TypedOrderedCommitter<TrackedArtifact>::create(eng, 3u, 3u, fail_sink));
        auto p1 = std::make_unique<TrackedArtifact>(1u, &cnt, &seq, false);
        auto p0 = std::make_unique<TrackedArtifact>(0u, &cnt, &seq, true);

        or_throw(comm.submit(1u, std::move(p1)));
        or_throw(comm.submit(0u, std::move(p0)));

        auto wait_res = comm.wait_all_detailed();
        RT_CHECK(!wait_res.has_value());
        RT_CHECK(wait_res.error().error == Error::over_budget);
        RT_CHECK(wait_res.error().has_ordinal && wait_res.error().failed_ordinal == 0u);

        // Subsequent submit fails and restores unique_ptr
        auto p2 = std::make_unique<TrackedArtifact>(2u, &cnt, &seq, false);
        const Status late_st = comm.submit(2u, p2);
        RT_CHECK(!late_st && p2 != nullptr);
        p2.reset();

        or_throw(comm.close());
        RT_CHECK(sink_calls.load() == 1);
        RT_CHECK(cnt.ctors.load() == cnt.dtors.load() && cnt.live.load() == 0);
    }

    // 3. Early close() path: buffered item 1 destroyed without entering sink
    {
        ArtifactCounters cnt;
        std::atomic<int> seq{0};
        std::atomic<int> sink_calls{0};
        auto sink = [&sink_calls](uint32_t, TrackedArtifact&) noexcept -> Status {
            sink_calls.fetch_add(1, std::memory_order_relaxed);
            return Status::ok();
        };

        auto comm = or_throw(TypedOrderedCommitter<TrackedArtifact>::create(eng, 2u, 2u, sink));
        auto p1 = std::make_unique<TrackedArtifact>(1u, &cnt, &seq, false);
        or_throw(comm.submit(1u, std::move(p1)));
        or_throw(comm.close());
        RT_CHECK(sink_calls.load() == 0);
        RT_CHECK(cnt.ctors.load() == cnt.dtors.load() && cnt.live.load() == 0);
    }

    or_throw(eng.close());
}

void test_value_ordered_committer_runtime() {
    EngineConfig ecfg{};
    ecfg.compute_threads = 2u;
    Engine eng = or_throw(Engine::create(ecfg));

    // 1. Mixed submit_in_place + submit_boxed + cross-thread deterministic Error::busy contention (0 sleep_for)
    {
        ArtifactCounters cnt;
        std::atomic<int> seq{0};
        std::vector<uint32_t> committed;

        auto sink = [&committed](uint32_t ord, TrackedArtifact& art) noexcept -> Status {
            RT_CHECK(art.id == ord);
            art.sink_order = art.sink_seq_counter->fetch_add(1, std::memory_order_acq_rel);
            committed.push_back(ord);
            return Status::ok();
        };

        auto comm = or_throw(ValueOrderedCommitter<TrackedArtifact>::create(eng, 4u, 4u, sink));
        ValueSlot<TrackedArtifact> slot0;
        ValueSlot<TrackedArtifact> slot1;

        // Hold ordinal 1 in-flight via missing ordinal 0
        or_throw(comm.submit_in_place(slot1, 1u, 1u, &cnt, &seq, true));
        RT_CHECK(slot1.is_in_flight());

        // Cross-thread contention on slot1 MUST return Error::busy deterministically
        std::atomic<int> busy_hits{0};
        std::thread contender([&]() {
            const Status st = comm.submit_in_place(slot1, 2u, 2u, &cnt, &seq, false);
            if (!st && st.error() == Error::busy) {
                busy_hits.fetch_add(1, std::memory_order_relaxed);
            }
        });
        contender.join();
        RT_CHECK(busy_hits.load() == 1);

        // Mix submit_boxed (ordinals 2, 3) and submit_in_place (ordinal 0)
        or_throw(comm.submit_boxed(2u, 2u, &cnt, &seq, true));
        or_throw(comm.submit_boxed(3u, 3u, &cnt, &seq, true));
        or_throw(comm.submit_in_place(slot0, 0u, 0u, &cnt, &seq, true));

        or_throw(comm.wait_all());
        or_throw(comm.close());
        RT_CHECK(slot0.is_retired() && slot1.is_retired());
        RT_CHECK((committed == std::vector<uint32_t>{0u, 1u, 2u, 3u}));
        RT_CHECK(cnt.ctors.load() == cnt.dtors.load() && cnt.live.load() == 0);
    }

    // 2. Buffered in-place + boxed skipped sink on sink failure & early close
    {
        ArtifactCounters cnt;
        std::atomic<int> seq{0};
        auto fail_sink = [](uint32_t ord, TrackedArtifact& art) noexcept -> Status {
            art.sink_order = art.sink_seq_counter->fetch_add(1, std::memory_order_acq_rel);
            RT_CHECK(ord == 0u);
            return Error::internal;
        };
        auto comm = or_throw(ValueOrderedCommitter<TrackedArtifact>::create(eng, 3u, 3u, fail_sink));
        ValueSlot<TrackedArtifact> slot1;
        ValueSlot<TrackedArtifact> slot0;
        or_throw(comm.submit_in_place(slot1, 1u, 1u, &cnt, &seq, false));
        or_throw(comm.submit_boxed(2u, 2u, &cnt, &seq, false));
        or_throw(comm.submit_in_place(slot0, 0u, 0u, &cnt, &seq, true));
        RT_CHECK(!comm.wait_all().has_value());
        or_throw(comm.close());
        RT_CHECK(slot0.is_retired() && slot1.is_retired());
        RT_CHECK(cnt.ctors.load() == cnt.dtors.load() && cnt.live.load() == 0);
    }

    {
        ArtifactCounters cnt;
        std::atomic<int> seq{0};
        auto noop_sink = [](uint32_t, TrackedArtifact&) noexcept -> Status { return Status::ok(); };
        auto comm = or_throw(ValueOrderedCommitter<TrackedArtifact>::create(eng, 3u, 3u, noop_sink));
        ValueSlot<TrackedArtifact> slot1;
        or_throw(comm.submit_in_place(slot1, 1u, 1u, &cnt, &seq, false));
        or_throw(comm.submit_boxed(2u, 2u, &cnt, &seq, false));
        or_throw(comm.close());
        RT_CHECK(slot1.is_retired());
        RT_CHECK(cnt.ctors.load() == cnt.dtors.load() && cnt.live.load() == 0);
    }

    or_throw(eng.close());
}

// -----------------------------------------------------------------------------
// Rollback verification for for_type_init & for_permit_init (B2)
// -----------------------------------------------------------------------------
struct RollbackTracker {
    std::atomic<int> ctors{0};
    std::atomic<int> dtors{0};
    std::atomic<int> live{0};
    std::vector<uint32_t> destroy_order{};
};

static RollbackTracker* g_ws_tracker = nullptr;

struct TrackedWs {
    uint32_t id = 0u;
    RollbackTracker* tracker = nullptr;

    TrackedWs() noexcept : tracker(g_ws_tracker) {
        if (tracker != nullptr) {
            tracker->ctors.fetch_add(1, std::memory_order_relaxed);
            tracker->live.fetch_add(1, std::memory_order_relaxed);
        }
    }

    ~TrackedWs() noexcept {
        if (tracker != nullptr) {
            tracker->destroy_order.push_back(id);
            tracker->dtors.fetch_add(1, std::memory_order_relaxed);
            tracker->live.fetch_sub(1, std::memory_order_relaxed);
        }
    }
};

Status ws_init_fail_k2(uint32_t id, TrackedWs& ws) noexcept {
    ws.id = id;
    if (id == 2u) {
        return Error::over_budget;
    }
    return Status::ok();
}

Status ws_init_fail_k2_ctx(uint32_t id, TrackedWs& ws, RollbackTracker* tr) noexcept {
    ws.id = id;
    ws.tracker = tr;
    if (id == 2u) {
        return Error::cancelled;
    }
    return Status::ok();
}

struct TrackedPermit {
    uint32_t id = 0u;
    RollbackTracker* tracker = nullptr;

    TrackedPermit() noexcept : tracker(g_ws_tracker) {
        if (tracker != nullptr) {
            tracker->ctors.fetch_add(1, std::memory_order_relaxed);
            tracker->live.fetch_add(1, std::memory_order_relaxed);
        }
    }

    ~TrackedPermit() noexcept {
        if (tracker != nullptr) {
            tracker->destroy_order.push_back(id);
            tracker->dtors.fetch_add(1, std::memory_order_relaxed);
            tracker->live.fetch_sub(1, std::memory_order_relaxed);
        }
    }
};

slc_err_t permit_init_fail_k2(uint32_t id, TrackedPermit& p) noexcept {
    p.id = id;
    return (id == 2u) ? SLC_ERR_OVER_BUDGET : SLC_OK;
}

slc_err_t permit_init_fail_k2_ctx(uint32_t id, TrackedPermit& p, RollbackTracker* tr) noexcept {
    p.id = id;
    p.tracker = tr;
    return (id == 2u) ? SLC_ERR_CANCELLED : SLC_OK;
}

void test_init_failure_rollback() {
    // 1. for_type_init without Ctx* & with Ctx*
    for (int mode = 0; mode < 2; ++mode) {
        RollbackTracker tr;
        g_ws_tracker = &tr;
        EngineConfig cfg{};
        cfg.compute_threads = 4u;
        Expected<Engine, Error> er = (mode == 0)
            ? Engine::create(cfg, SlotWorkspaceOps::for_type_init<TrackedWs, &ws_init_fail_k2>(0x7777u))
            : Engine::create(cfg, SlotWorkspaceOps::for_type_init<TrackedWs, &ws_init_fail_k2_ctx>(&tr, 0x7778u));
        g_ws_tracker = nullptr;
        RT_CHECK(!er.has_value());
        RT_CHECK(er.error() == (mode == 0 ? Error::over_budget : Error::cancelled));
        RT_CHECK(tr.ctors.load() == 3 && tr.dtors.load() == 3 && tr.live.load() == 0);
        // Failed k=2 destroyed first by trampoline, then 0..1 rolled back in reverse order: 2, 1, 0
        RT_CHECK((tr.destroy_order == std::vector<uint32_t>{2u, 1u, 0u}));
    }

    // 2. for_permit_init without Ctx* & with Ctx*
    {
        EngineConfig cfg{};
        cfg.compute_threads = 1u;
        Engine eng = or_throw(Engine::create(cfg));

        for (int mode = 0; mode < 2; ++mode) {
            RollbackTracker tr;
            g_ws_tracker = &tr;
            auto lr = (mode == 0)
                ? TypedResourceLane<TrackedPermit>::create(
                      eng, 4u, 1u, LaneOps::for_permit_init<TrackedPermit, &permit_init_fail_k2>())
                : TypedResourceLane<TrackedPermit>::create(
                      eng, 4u, 1u, LaneOps::for_permit_init<TrackedPermit, &permit_init_fail_k2_ctx>(&tr));
            g_ws_tracker = nullptr;
            RT_CHECK(!lr.has_value());
            RT_CHECK(lr.error() == (mode == 0 ? Error::over_budget : Error::cancelled));
            RT_CHECK(tr.ctors.load() == 3 && tr.dtors.load() == 3 && tr.live.load() == 0);
            RT_CHECK((tr.destroy_order == std::vector<uint32_t>{2u, 1u, 0u}));
        }

        or_throw(eng.close());
    }
}

// -----------------------------------------------------------------------------
// B1 regression: GateRef embedded in request destroyed by completion callback
// before acquire_async* returns SLC_PENDING (native ByteGate kept alive)
// -----------------------------------------------------------------------------
struct EmbeddedGateReq {
    GateRef gref{};
    OpStorage storage{};
    std::atomic<bool>* cb_done = nullptr;
    std::atomic<slc_lease_token_t>* granted_tok = nullptr;
    std::atomic<slc_err_t>* cb_ec = nullptr;
};

void destroy_embedded_req_on_complete(void* ctx, slc_err_t ec, slc_lease_token_t lease) noexcept {
    auto* req = static_cast<EmbeddedGateReq*>(ctx);
    req->cb_ec->store(ec, std::memory_order_release);
    req->granted_tok->store(lease, std::memory_order_release);
    auto* done = req->cb_done;
    req->gref = GateRef::from_native(nullptr);
    delete req;
    done->store(true, std::memory_order_release);
}

struct DetGateReq {
    GateRef gref{};
    OpStorage storage{};
    CheckedOpStorage checked_storage{};
    std::atomic<bool>* cb_done = nullptr;
    std::atomic<slc_lease_token_t>* granted_tok = nullptr;
    std::atomic<slc_err_t>* cb_ec = nullptr;
};

void destroy_det_req_on_complete(void* ctx, slc_err_t ec, slc_lease_token_t lease) noexcept {
    auto* req = static_cast<DetGateReq*>(ctx);
    req->cb_ec->store(ec, std::memory_order_release);
    req->granted_tok->store(lease, std::memory_order_release);
    req->checked_storage.mark_retired();
    req->gref = GateRef::from_native(nullptr);
    auto* done = req->cb_done;
    delete req;
    done->store(true, std::memory_order_release);
}

struct DetReleaseHookCtx {
    Lease* hold = nullptr;
    CompletionQueue* cq = nullptr;
    std::atomic<bool>* cb_done = nullptr;
    std::atomic<slc_lease_token_t>* granted_tok = nullptr;
    std::atomic<slc_err_t>* cb_ec = nullptr;
    DetGateReq* expected_req = nullptr;
};

void det_release_before_c_return(void* raw_ctx) noexcept {
    auto* hctx = static_cast<DetReleaseHookCtx*>(raw_ctx);
    const Status rst = hctx->hold->reset();
    RT_CHECK(rst.has_value());
    if (hctx->cq != nullptr) {
        std::array<CqEvent, 4> events{};
        CqDrainResult dr = hctx->cq->drain(Span<CqEvent>(events.data(), events.size()));
        RT_CHECK(dr.size() == 1u);
        CqEvent& ev = dr.events[0];
        RT_CHECK(ev.kind() == CqEventKind::gate);
        RT_CHECK(ev.user_ctx() == hctx->expected_req);
        RT_CHECK(ev.ok() && ev.has_lease());
        hctx->cb_ec->store(ev.raw_op_ec(), std::memory_order_release);
        hctx->granted_tok->store(ev.raw_lease(), std::memory_order_release);
        hctx->expected_req->checked_storage.mark_retired();
        hctx->expected_req->gref = GateRef::from_native(nullptr);
        delete hctx->expected_req;
        hctx->expected_req = nullptr;
        hctx->cb_done->store(true, std::memory_order_release);
    }
    // Guarantee completion & view destruction occurred strictly BEFORE C entry returns to GateRef!
    RT_CHECK(hctx->cb_done->load(std::memory_order_acquire));
}

void test_gateref_callback_destroys_view_before_return() {
    EngineConfig ecfg{};
    ecfg.compute_threads = 1u;
    Engine eng = or_throw(Engine::create(ecfg));
    ByteGate gate = or_throw(ByteGate::create(eng, 64, 64, true));

    for (int round = 0; round < 32; ++round) {
        Lease hold = or_throw(gate.acquire_sync(LaneClass::fast, 64));

        std::atomic<bool> cb_done{false};
        std::atomic<slc_lease_token_t> granted_tok{0u};
        std::atomic<slc_err_t> cb_ec{SLC_ERR_INTERNAL};
        auto* req = new EmbeddedGateReq{gate.ref(), OpStorage{}, &cb_done, &granted_tok, &cb_ec};

        std::thread requester([req, round]() {
            Expected<GateAcquireOutcome, Error> res = Unexpected<Error>(Error::internal);
            if ((round & 1) == 0) {
                res = req->gref.acquire_async(
                    LaneClass::fast, 64, req->storage, &destroy_embedded_req_on_complete, req);
            } else {
                OpAttrs attrs{};
                res = req->gref.acquire_async_ex_cb_raw(
                    LaneClass::fast, 64, attrs, req->storage,
                    &destroy_embedded_req_on_complete, req);
            }
            RT_CHECK(res.has_value() && res->is_pending());
        });

        while (!cb_done.load(std::memory_order_acquire)) {
            auto st = gate.stats();
            if (st.has_value() && st->queued_fast > 0u) {
                break;
            }
            std::this_thread::yield();
        }
        // Unblocks queued op synchronously on this thread, firing callback & deleting req
        // while requester may still be returning through finish_acquire_outcome().
        or_throw(hold.reset());
        requester.join();

        RT_CHECK(cb_done.load(std::memory_order_acquire));
        RT_CHECK(cb_ec.load(std::memory_order_acquire) == SLC_OK);
        const slc_lease_token_t tok = granted_tok.load(std::memory_order_acquire);
        RT_CHECK(tok != 0u);
        or_throw(gate.release_raw(tok));
    }

    or_throw(gate.close());
    or_throw(eng.close());
}

void test_gateref_callback_completes_before_entry_return_deterministic() {
    EngineConfig ecfg{};
    ecfg.compute_threads = 1u;
    Engine eng = or_throw(Engine::create(ecfg));
    ByteGate gate = or_throw(ByteGate::create(eng, 64, 64, true));
    CompletionQueue cq = or_throw(CompletionQueue::create());

    for (int mode = 0; mode < 6; ++mode) {
        Lease hold = or_throw(gate.acquire_sync(LaneClass::fast, 64));

        std::atomic<bool> cb_done{false};
        std::atomic<slc_lease_token_t> granted_tok{0u};
        std::atomic<slc_err_t> cb_ec{SLC_ERR_INTERNAL};
        auto* req = new DetGateReq{};
        req->gref = gate.ref();
        req->cb_done = &cb_done;
        req->granted_tok = &granted_tok;
        req->cb_ec = &cb_ec;

        DetReleaseHookCtx hook_ctx{
            &hold,
            (mode == 2 || mode == 3) ? &cq : nullptr,
            &cb_done,
            &granted_tok,
            &cb_ec,
            req};
        g_test_gate_acquire_return_hook = {&det_release_before_c_return, &hook_ctx};

        Expected<GateAcquireOutcome, Error> res = Unexpected<Error>(Error::internal);
        if (mode == 0) {
            res = req->gref.acquire_async(
                LaneClass::fast, 64, req->storage, &destroy_det_req_on_complete, req);
        } else if (mode == 1) {
            res = req->gref.acquire_async_raw(
                LaneClass::fast, 64, req->checked_storage, &destroy_det_req_on_complete, req);
        } else if (mode == 2) {
            OpAttrs attrs{};
            attrs.cq = cq.ref();
            res = req->gref.acquire_async_ex(
                LaneClass::fast, 64, attrs, req->storage, req);
        } else if (mode == 3) {
            OpAttrs attrs{};
            attrs.cq = cq.ref();
            res = req->gref.acquire_async_ex(
                LaneClass::fast, 64, attrs, req->checked_storage, req);
        } else if (mode == 4) {
            OpAttrs attrs{};
            res = req->gref.acquire_async_ex_cb_raw(
                LaneClass::fast, 64, attrs, req->storage,
                &destroy_det_req_on_complete, req);
        } else {
            OpAttrs attrs{};
            res = req->gref.acquire_async_ex_cb_raw(
                LaneClass::fast, 64, attrs, req->checked_storage,
                &destroy_det_req_on_complete, req);
        }

        // Hook must have fired & cleared itself inside the C adapter before entry returned.
        RT_CHECK(g_test_gate_acquire_return_hook.before_return == nullptr);
        RT_CHECK(cb_done.load(std::memory_order_acquire));
        RT_CHECK(cb_ec.load(std::memory_order_acquire) == SLC_OK);
        RT_CHECK(res.has_value() && res->is_pending());
        const slc_lease_token_t tok = granted_tok.load(std::memory_order_acquire);
        RT_CHECK(tok != 0u);
        or_throw(gate.release_raw(tok));
    }

    or_throw(cq.close());
    or_throw(cq.destroy());
    or_throw(gate.close());
    or_throw(eng.close());
}

// -----------------------------------------------------------------------------
// Cross-DSO zero-alloc (within L0 prewarm capacity) & dual/triple negative controls
// -----------------------------------------------------------------------------
#if SLUICE_CXX_HAS_INTERPOSE
struct SmallVal {
    uint64_t a = 0u;
    uint64_t b = 0u;
};

struct SmallPermit {
    uint32_t id = 0u;
};

Status zero_alloc_typed_sink(uint32_t, SmallVal&) noexcept { return Status::ok(); }
Status zero_alloc_val_sink(uint32_t, SmallVal&) noexcept { return Status::ok(); }
Status zero_alloc_leaf(uint32_t, SmallPermit&) noexcept { return Status::ok(); }
void zero_alloc_gate_cb(void*, slc_err_t, slc_lease_token_t) noexcept {}
void zero_alloc_lane_done(void*, slc_err_t, slc_err_t) noexcept {}
#endif

void test_alloc_interpose_and_negatives() {
#if SLUICE_CXX_HAS_INTERPOSE
    EngineConfig ecfg{};
    ecfg.compute_threads = 1u;
    Engine eng = or_throw(Engine::create(ecfg));

    auto gate = or_throw(ByteGate::create(eng, 4096, 512, true));
    auto tlane = or_throw(TypedResourceLane<SmallPermit>::create(
        eng, 2u, 1u, LaneOps::for_permit<SmallPermit>()));
    auto typed_comm = or_throw(
        TypedOrderedCommitter<SmallVal, NoopDeleter<SmallVal>>::create<&zero_alloc_typed_sink>(
            eng, 16u, 16u));
    auto val_comm = or_throw(
        ValueOrderedCommitter<SmallVal>::create<&zero_alloc_val_sink>(eng, 16u, 16u));

    std::array<SmallVal, 16> pool{};
    std::array<ValueSlot<SmallVal>, 16> vslots;
    OpStorage g_st;
    OpStorage l_st;

    // Warmup before measurement
    {
        auto warm_l = or_throw(gate.acquire_sync(LaneClass::fast, 64));
        or_throw(warm_l.reset());
        auto warm_r = or_throw(tlane.run_sync(LaneClass::fast, [](uint32_t, SmallPermit&) noexcept -> Status {
            return Status::ok();
        }));
        RT_CHECK(warm_r.leaf_ok());
        auto warm_tc = or_throw(
            TypedOrderedCommitter<SmallVal, NoopDeleter<SmallVal>>::create<&zero_alloc_typed_sink>(
                eng, 1u, 1u));
        std::unique_ptr<SmallVal, NoopDeleter<SmallVal>> wp(&pool[0]);
        or_throw(warm_tc.submit(0u, wp));
        or_throw(warm_tc.wait_all());
        or_throw(warm_tc.close());

        auto warm_vc = or_throw(
            ValueOrderedCommitter<SmallVal>::create<&zero_alloc_val_sink>(eng, 1u, 1u));
        or_throw(warm_vc.submit_in_place(vslots[0], 0u, SmallVal{1u, 2u}));
        or_throw(warm_vc.wait_all());
        or_throw(warm_vc.close());
    }

    // Positive: 0 malloc / 0 free on hot paths WITHIN L0 prewarm capacity headroom
    // (EngineCore prewarms 16 TaskNodes per worker capped at 1024; ByteGate preallocates 64 lease slots).
    const uint64_t m0 = sluice_test_malloc_calls();
    const uint64_t f0 = sluice_test_free_calls();
    {
        GateRef gref = gate.ref();
        TypedLaneRef<SmallPermit> tlref = tlane.ref();
        LaneRef lref = tlane.untyped_ref();

        for (uint32_t i = 0u; i < 16u; ++i) {
            std::unique_ptr<SmallVal, NoopDeleter<SmallVal>> p(&pool[i]);
            RT_CHECK(typed_comm.submit(i, p).has_value());
            RT_CHECK(val_comm.submit_in_place(vslots[i], i, SmallVal{i, i * 2u}).has_value());
        }
        RT_CHECK(typed_comm.wait_all().has_value());
        RT_CHECK(val_comm.wait_all().has_value());

        for (int i = 0; i < 8; ++i) {
            auto gr = gref.acquire_async(LaneClass::fast, 32, g_st, &zero_alloc_gate_cb);
            RT_CHECK(gr.has_value() && gr->is_granted());
            Lease ls = gr->take_lease();
            RT_CHECK(gref.release_raw(ls.detach()).has_value());
            RT_CHECK(gref.stats().has_value());

            auto lr = tlref.run_async<&zero_alloc_leaf>(LaneClass::fast, l_st, &zero_alloc_lane_done);
            RT_CHECK(lr.has_value() && lr->is_completed() && lr->result().leaf_ok());
            RT_CHECK(lref.stats().has_value());
        }
    }
    const uint64_t m1 = sluice_test_malloc_calls();
    const uint64_t f1 = sluice_test_free_calls();
    const uint64_t dm_pos = m1 - m0;
    const uint64_t df_pos = f1 - f0;
    RT_CHECK(dm_pos == 0u && df_pos == 0u);
    std::printf("Phase 2 hot-path zero-alloc: delta_malloc=%llu delta_free=%llu\n",
                static_cast<unsigned long long>(dm_pos),
                static_cast<unsigned long long>(df_pos));

    // Negative control A: caller-side submit_boxed triggers malloc
    uint64_t dm_boxed = 0u;
    {
        auto box_comm = or_throw(
            ValueOrderedCommitter<SmallVal>::create<&zero_alloc_val_sink>(eng, 2u, 2u));
        const uint64_t mb = sluice_test_malloc_calls();
        or_throw(box_comm.submit_boxed(0u, SmallVal{10u, 20u}));
        or_throw(box_comm.submit_boxed(1u, SmallVal{30u, 40u}));
        const uint64_t ma = sluice_test_malloc_calls();
        dm_boxed = ma - mb;
        RT_CHECK(dm_boxed > 0u);
        or_throw(box_comm.wait_all());
        or_throw(box_comm.close());
        std::printf("Phase 2 negative control (submit_boxed): delta_malloc=%llu\n",
                    static_cast<unsigned long long>(dm_boxed));
    }

    // Negative control B: DSO-side 65th concurrent ByteGate lease triggers malloc inside DSO
    uint64_t dm_lease65 = 0u;
    {
        std::vector<Lease> leases;
        leases.reserve(65u);
        const uint64_t mb = sluice_test_malloc_calls();
        for (int i = 0; i < 65; ++i) {
            leases.push_back(or_throw(gate.acquire_sync(LaneClass::fast, 1)));
        }
        const uint64_t ma = sluice_test_malloc_calls();
        dm_lease65 = ma - mb;
        RT_CHECK(dm_lease65 > 0u);
        for (auto& l : leases) {
            or_throw(l.reset());
        }
        std::printf("Phase 2 negative control (65th lease DSO alloc): delta_malloc=%llu\n",
                    static_cast<unsigned long long>(dm_lease65));
    }

    // Negative control C (M5): DSO-side TaskNode prewarm pool exhaustion (1 worker = 16 prewarmed nodes;
    // 1 running + 15 queued + 17th ValueOrderedCommitter P0 drain post triggers new(nothrow) TaskNode inside DSO).
    uint64_t dm_node_exhaust = 0u;
    {
        constexpr uint32_t kQueuedTasks = 15u;
        EngineConfig ex_cfg{};
        ex_cfg.compute_threads = 1u;
        Engine ex_eng = or_throw(Engine::create(ex_cfg));
        std::atomic<bool> worker_entered{false};
        std::atomic<bool> release_worker{false};
        InPlaceTaskStorage<64> blocker_slot;
        std::array<InPlaceTaskStorage<64>, kQueuedTasks> queue_slots;
        InPlaceTaskStorage<64> extra_post_slot;
        ValueSlot<SmallVal> extra_vslot;
        auto exhaust_comm = or_throw(
            ValueOrderedCommitter<SmallVal>::create<&zero_alloc_val_sink>(ex_eng, 1u, 1u));

        or_throw(ex_eng.post_in_place(blocker_slot, Priority::p1_compute, LaneClass::fast,
                                      [&worker_entered, &release_worker]() noexcept {
                                          worker_entered.store(true, std::memory_order_release);
                                          while (!release_worker.load(std::memory_order_acquire)) {
                                              std::this_thread::yield();
                                          }
                                      }));
        while (!worker_entered.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }

        const uint64_t m_pre_queue = sluice_test_malloc_calls();
        for (uint32_t i = 0u; i < kQueuedTasks; ++i) {
            or_throw(ex_eng.post_in_place(queue_slots[i], Priority::p1_compute, LaneClass::fast,
                                          []() noexcept {}));
        }
        // Sample baseline after the 15 prewarmed queued tasks (16 total nodes consumed).
        const uint64_t mb = sluice_test_malloc_calls();
        RT_CHECK((mb - m_pre_queue) == 0u);
        // SLUICE_1.5 positive check: ValueOrderedCommitter::submit_in_place uses embedded
        // intrusive drain_task_node_ (zero DSO allocation even when prewarm pool is exhausted).
        or_throw(exhaust_comm.submit_in_place(extra_vslot, 0u, SmallVal{7u, 8u}));
        const uint64_t m_after_comm = sluice_test_malloc_calls();
        RT_CHECK((m_after_comm - mb) == 0u);
        // 17th Engine TaskNode via post_in_place triggers new(nothrow) TaskNode inside DSO.
        or_throw(ex_eng.post_in_place(extra_post_slot, Priority::p1_compute, LaneClass::fast,
                                      []() noexcept {}));
        const uint64_t ma = sluice_test_malloc_calls();
        dm_node_exhaust = ma - m_after_comm;
        RT_CHECK(dm_node_exhaust > 0u);

        release_worker.store(true, std::memory_order_release);
        or_throw(exhaust_comm.wait_all());
        or_throw(exhaust_comm.close());
        while (!blocker_slot.is_retired()) {
            std::this_thread::yield();
        }
        for (uint32_t i = 0u; i < kQueuedTasks; ++i) {
            while (!queue_slots[i].is_retired()) {
                std::this_thread::yield();
            }
        }
        while (!extra_post_slot.is_retired()) {
            std::this_thread::yield();
        }
        or_throw(ex_eng.close());
        std::printf("Phase 2 negative control (17th TaskNode prewarm exhaustion DSO alloc): delta_malloc=%llu\n",
                    static_cast<unsigned long long>(dm_node_exhaust));
    }

#  if SLUICE_TEST_SHARED_BUILD && SLUICE_CXX_IS_RELEASE_CONFIG
    std::printf("[PASS: cross-DSO Release zero-alloc verified]\n");
#  else
    std::printf("[INFO: interpose ok (non-Release or static build; not cross-DSO Release gate)]\n");
#  endif

    or_throw(val_comm.close());
    or_throw(typed_comm.close());
    or_throw(tlane.close());
    or_throw(gate.close());
    or_throw(eng.close());
#else
    std::printf("[SKIP: no interposer]\n");
#endif
}

} // namespace

int main() {
    test_typed_ordered_committer_runtime();
    test_value_ordered_committer_runtime();
    test_init_failure_rollback();
    test_gateref_callback_destroys_view_before_return();
    test_gateref_callback_completes_before_entry_return_deterministic();
    test_alloc_interpose_and_negatives();
    std::printf("test_cxx_phase2_runtime passed\n");
    return 0;
}
