#include <sluice/cxx.hpp>
#if defined(__cpp_impl_coroutine) && (__cpp_impl_coroutine >= 201902L)
#  include <sluice/cxx/coro.hpp>
#endif

#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <type_traits>
#include <utility>

#define V06_NOEX_CHECK(cond)                                                    \
    do {                                                                        \
        if (!(cond)) {                                                          \
            std::fprintf(stderr, "V06_NOEX CHECK FAILED at %s:%d: %s\n",        \
                         __FILE__, __LINE__, #cond);                            \
            std::abort();                                                       \
        }                                                                       \
    } while (0)

namespace {

using namespace sluice::cxx;

struct DemoItem {
    uint64_t ord = 0u;
    uint32_t tag = 0u;
};

struct DemoPermit {
    uint32_t id = 0u;
    explicit DemoPermit(uint32_t pid) noexcept : id(pid) {}
};

// Compile-time invariants (C++17 & C++20, -fno-exceptions -fno-rtti -DSLUICE_CXX_FORBID_HEAP_ALLOC=1)
static_assert(std::is_aggregate_v<CommitterConfig>,
              "CommitterConfig must be an aggregate");
static_assert(sizeof(Lease) == 16u,
              "Lease must remain 16 bytes");
static_assert(sizeof(StreamingOrderedCommitter) == sizeof(slc_committer_t),
              "StreamingOrderedCommitter must be pointer-sized");
static_assert(sizeof(TypedStreamingCommitter<DemoItem, NoopDeleter<DemoItem>>) == sizeof(slc_committer_t),
              "TypedStreamingCommitter must be pointer-sized");

static_assert(CommitPullResult::ok().is_ok(), "CommitPullResult::ok");
static_assert(!CommitPullResult::ok().is_error(), "CommitPullResult::ok not error");
static_assert(CommitPullResult::ok().raw_code() == SLC_OK, "CommitPullResult::ok raw");
static_assert(CommitPullResult::ownership_taken().is_ownership_taken(), "CommitPullResult::ownership_taken");
static_assert(!CommitPullResult::ownership_taken().is_error(), "CommitPullResult::ownership_taken not error");
static_assert(CommitPullResult::ownership_taken().raw_code() == SLC_COMMIT_OWNERSHIP_TAKEN,
              "CommitPullResult::ownership_taken raw");
static_assert(CommitPullResult::busy().is_busy(), "CommitPullResult::busy");
static_assert(!CommitPullResult::busy().is_error(), "CommitPullResult::busy not error");
static_assert(CommitPullResult::busy().raw_code() == SLC_ERR_BUSY, "CommitPullResult::busy raw");
static_assert(CommitPullResult::error(Error::internal).is_error(), "CommitPullResult::error");
// B1: Positive unknown codes (e.g., 1, 3) MUST be classified as is_error(), matching L0 fatal rule.
static_assert(CommitPullResult{slc_err_t{1}}.is_error(), "CommitPullResult(1) must be error");
static_assert(!CommitPullResult{slc_err_t{1}}.is_ok() &&
              !CommitPullResult{slc_err_t{1}}.is_ownership_taken() &&
              !CommitPullResult{slc_err_t{1}}.is_busy(),
              "CommitPullResult(1) must not match ok/ownership_taken/busy");
static_assert(CommitPullResult{slc_err_t{3}}.is_error(), "CommitPullResult(3) must be error");

static_assert(has_flag(ThreadContextFlags::in_worker | ThreadContextFlags::in_callback,
                       ThreadContextFlags::in_worker),
              "ThreadContextFlags bitwise OR/has_flag");
static_assert(!has_flag(ThreadContextFlags::in_worker, ThreadContextFlags::in_timer),
              "ThreadContextFlags negative has_flag");

struct GoodStreamSink {
    CommitPullResult operator()(uint64_t, DemoItem&) noexcept { return CommitPullResult::ok(); }
};

struct ThrowingStreamSink {
    CommitPullResult operator()(uint64_t, DemoItem&) { return CommitPullResult::ok(); }
};

struct WrongRetStreamSink {
    void operator()(uint64_t, DemoItem&) noexcept {}
};

// R2-M1: Narrowing 32-bit ordinal sinks MUST be rejected by 64-bit streaming sink traits.
struct Narrow32StreamSink {
    slc_err_t operator()(uint32_t, DemoItem&) noexcept { return SLC_OK; }
};

struct Narrow32StreamSinkPtr {
    slc_err_t operator()(uint32_t, DemoItem*) noexcept { return SLC_OK; }
};

struct StreamSinkCtx;
using Old32SinkFn = slc_err_t (*)(uint32_t, DemoItem&) noexcept;
using Old32SinkCtxFn = slc_err_t (*)(uint32_t, DemoItem&, StreamSinkCtx*) noexcept;
using Good64SinkFn = slc_err_t (*)(uint64_t, DemoItem&) noexcept;
using Good64SinkCtxFn = slc_err_t (*)(uint64_t, DemoItem&, StreamSinkCtx*) noexcept;

static_assert(is_nothrow_streaming_sink_v<GoodStreamSink, DemoItem>,
              "GoodStreamSink must satisfy is_nothrow_streaming_sink_v");
static_assert(!is_nothrow_streaming_sink_v<ThrowingStreamSink, DemoItem>,
              "Non-noexcept sink must be rejected");
static_assert(!is_nothrow_streaming_sink_v<WrongRetStreamSink, DemoItem>,
              "void-returning sink must not satisfy 64-bit streaming sink trait");
static_assert(!is_nothrow_streaming_sink_v<Narrow32StreamSink, DemoItem>,
              "R2-M1: uint32_t functor sink must not satisfy 64-bit streaming sink trait");
static_assert(!is_nothrow_streaming_sink_v<Narrow32StreamSinkPtr, DemoItem>,
              "R2-M1: uint32_t pointer-item functor sink must not satisfy 64-bit streaming sink trait");
static_assert(!is_nothrow_streaming_sink_v<Old32SinkFn, DemoItem>,
              "R2-M1: uint32_t function-pointer sink must not satisfy 64-bit streaming sink trait");
static_assert(!sluice::cxx::detail::is_nothrow_streaming_sink_ctx_v<Old32SinkCtxFn, DemoItem, StreamSinkCtx>,
              "R2-M1: uint32_t ctx function-pointer sink must not satisfy 64-bit streaming sink trait");
static_assert(is_nothrow_streaming_sink_v<Good64SinkFn, DemoItem>,
              "uint64_t function-pointer sink must satisfy 64-bit streaming sink trait");
static_assert(sluice::cxx::detail::is_nothrow_streaming_sink_ctx_v<Good64SinkCtxFn, DemoItem, StreamSinkCtx>,
              "uint64_t ctx function-pointer sink must satisfy 64-bit streaming sink trait");

// R2-m1: Function-type Ctx (e.g. void()) MUST be SFINAE-rejected by TypedStreamingCommitter::create.
using FnCtxType = void();
inline CommitPullResult fn_ctx_stream_sink(uint64_t, DemoItem&, FnCtxType*) noexcept {
    return CommitPullResult::ok();
}
template <typename Ctx, typename = void>
struct can_create_typed_streaming_with_ctx : std::false_type {};
template <typename Ctx>
struct can_create_typed_streaming_with_ctx<
    Ctx,
    std::void_t<decltype(TypedStreamingCommitter<DemoItem, NoopDeleter<DemoItem>>::template create<fn_ctx_stream_sink>(
        std::declval<Engine&>(), std::declval<const CommitterConfig&>(), std::declval<Ctx*>()))>>
    : std::true_type {};
static_assert(!can_create_typed_streaming_with_ctx<FnCtxType>::value,
              "R2-m1: TypedStreamingCommitter::create must reject function-type Ctx");

struct CountingDeleter {
    static inline std::atomic<uint32_t> deletes{0u};
    static inline std::atomic<uint32_t> ord0_deletes{0u};
    static inline std::atomic<uint32_t> ord1_deletes{0u};
    static inline const DemoItem* tracked_ord0 = nullptr;
    static inline const DemoItem* tracked_ord1 = nullptr;

    static void reset(const DemoItem* p0 = nullptr, const DemoItem* p1 = nullptr) noexcept {
        deletes.store(0u, std::memory_order_relaxed);
        ord0_deletes.store(0u, std::memory_order_relaxed);
        ord1_deletes.store(0u, std::memory_order_relaxed);
        tracked_ord0 = p0;
        tracked_ord1 = p1;
    }

    void operator()(DemoItem* p) const noexcept {
        deletes.fetch_add(1u, std::memory_order_relaxed);
        if (p != nullptr && p == tracked_ord0) {
            ord0_deletes.fetch_add(1u, std::memory_order_relaxed);
        } else if (p != nullptr && p == tracked_ord1) {
            ord1_deletes.fetch_add(1u, std::memory_order_relaxed);
        }
    }
};

struct StreamSinkCtx {
    uint64_t expected_next = 0u;
    uint32_t ok_calls = 0u;
    uint32_t taken_calls = 0u;
    bool return_busy_once = false;
    bool return_fork_poisoned = false;
    bool return_normal_fatal = false;
};

CommitPullResult nttp_stream_sink(uint64_t ord, DemoItem& item, StreamSinkCtx* ctx) noexcept {
    if (ctx->return_fork_poisoned) {
        return CommitPullResult::error(Error::fork_poisoned);
    }
    if (ctx->return_normal_fatal) {
        return CommitPullResult::error(Error::timeout);
    }
    if (ctx->return_busy_once) {
        ctx->return_busy_once = false;
        return CommitPullResult::busy();
    }
    if (ord != ctx->expected_next || item.ord != ord) {
        return CommitPullResult::error(Error::internal);
    }
    ctx->expected_next += 1u;
    if ((ord & 1u) == 1u) {
        ctx->taken_calls += 1u;
        return CommitPullResult::ownership_taken();
    }
    ctx->ok_calls += 1u;
    return CommitPullResult::ok();
}

slc_err_t raw_stream_sink(uint64_t ord, void* art, void* ctx) noexcept {
    auto* count = static_cast<std::atomic<uint64_t>*>(ctx);
    auto* item = static_cast<DemoItem*>(art);
    if (item == nullptr || item->ord != ord) {
        return SLC_ERR_INTERNAL;
    }
    count->fetch_add(1u, std::memory_order_relaxed);
    return SLC_OK;
}

slc_err_t demo_leaf(uint32_t /*pid*/, DemoPermit& /*p*/) noexcept {
    return SLC_OK;
}

#if defined(__cpp_impl_coroutine) && (__cpp_impl_coroutine >= 201902L)
namespace {

using namespace sluice::cxx::coro;

StatusTask noex_coro_ready_and_yield(
    std::allocator_arg_t,
    CoroFramePool<4096u, 8u>& /*pool*/,
    TypedStreamingCommitter<DemoItem, NoopDeleter<DemoItem>>& comm,
    CoroCqDispatcher& disp,
    CommitterReadyWaitState& wait_state,
    uint32_t& budget_yields) {
    constexpr uint32_t kBatch = 4u;
    constexpr uint32_t kYieldBudget = 2u;
    const Status yst = co_await coro::yield_on(disp);
    if (!yst) {
        co_return yst.error();
    }
    uint32_t full_batches = 0u;
    for (;;) {
        if (wait_state.is_done()) {
            co_return wait_state.done_status();
        }
        CommitterDrainResult dr = comm.drain_ready(kBatch);
        if (!dr.status) {
            co_return dr.status.error();
        }
        // M9 + R2-m3: Under single-edge READY contract, keep draining (with fairness yield budget)
        // whenever a full batch is returned; only wait on READY after a short batch.
        if (dr.drained == kBatch) {
            if (++full_batches >= kYieldBudget) {
                full_batches = 0u;
                budget_yields += 1u;
                const Status y2 = co_await coro::yield_on(disp);
                if (!y2) {
                    co_return y2.error();
                }
            }
            continue;
        }
        full_batches = 0u;
        auto wake_r = co_await coro::wait_committer_ready(disp, wait_state);
        if (!wake_r) {
            co_return wake_r.error();
        }
        if (wake_r->is_done) {
            co_return wake_r->done_status;
        }
    }
}

} // namespace
#endif

} // namespace

namespace sluice {
namespace cxx {
namespace detail {

// R2-M5: White-box access to the exact C->C++ slc_commit_sink64_fn_t trampolines registered by
// TypedStreamingCommitter::create() so we can prove (UINT64_C(1) << 32) passes through the real
// trampoline without 32-bit truncation even under SLUICE_ENABLE_TEST_HOOKS=OFF.
struct TypedStreamingCommitterTestAccess {
    template <typename T, typename Deleter, typename SinkFn>
    static slc_commit_sink64_fn_t lvalue_trampoline() noexcept {
        return &TypedStreamingCommitter<T, Deleter>::template lvalue_sink_trampoline<SinkFn>;
    }
    template <typename T, typename Deleter, auto SinkFn>
    static slc_commit_sink64_fn_t nttp_trampoline() noexcept {
        return &TypedStreamingCommitter<T, Deleter>::template nttp_sink_trampoline<SinkFn>;
    }
    template <typename T, typename Deleter, auto SinkFn, typename Ctx>
    static slc_commit_sink64_fn_t nttp_ctx_trampoline() noexcept {
        return &TypedStreamingCommitter<T, Deleter>::template nttp_ctx_sink_trampoline<SinkFn, Ctx>;
    }
};

} // namespace detail
} // namespace cxx
} // namespace sluice

namespace {

std::atomic<uint64_t> g_nttp_hi_ord_seen{0u};

CommitPullResult nttp_hi_ord_sink(uint64_t ord, DemoItem& item) noexcept {
    g_nttp_hi_ord_seen.store(ord, std::memory_order_relaxed);
    return (item.ord == ord) ? CommitPullResult::ok() : CommitPullResult::error(Error::internal);
}

struct HiOrdCtx {
    uint64_t last_ord = 0u;
};

CommitPullResult nttp_hi_ord_ctx_sink(uint64_t ord, DemoItem& item, HiOrdCtx* ctx) noexcept {
    ctx->last_ord = ord;
    return (item.ord == ord) ? CommitPullResult::ok() : CommitPullResult::error(Error::internal);
}

} // namespace

int main() {
    V06_NOEX_CHECK(abi_version() == SLC_ABI_VERSION_1_5);
    V06_NOEX_CHECK(current_thread_context() == ThreadContextFlags::none);

    EngineConfig ecfg{};
    ecfg.compute_threads = 2u;
    auto eng_r = Engine::create(ecfg);
    V06_NOEX_CHECK(eng_r.has_value());
    Engine eng = std::move(*eng_r);

    // 1. ByteGate::set_budget & Lease::try_resize (both overloads) + GateRef::try_resize_lease_raw
    {
        GateConfig gcfg{};
        gcfg.total_bytes = 1024;
        gcfg.fast_reserve_bytes = 256;
        gcfg.clamp_oversized = false;
        auto gate_r = ByteGate::create_ex(eng, gcfg);
        V06_NOEX_CHECK(gate_r.has_value());
        ByteGate gate = std::move(*gate_r);

        auto l_r = gate.try_acquire(LaneClass::slow, 256);
        V06_NOEX_CHECK(l_r.has_value());
        Lease lease = std::move(*l_r);

        V06_NOEX_CHECK(lease.try_resize(512).has_value());
        V06_NOEX_CHECK(lease.try_resize(LaneClass::fast, 384).has_value());
        V06_NOEX_CHECK(gate.try_resize_lease_raw(lease.token(), 128).has_value());
        V06_NOEX_CHECK(gate.try_resize_lease_raw(lease.token(), LaneClass::slow, 64).has_value());

        V06_NOEX_CHECK(gate.set_budget(2048, 512).has_value());
        auto st = gate.stats();
        V06_NOEX_CHECK(st.has_value());
        V06_NOEX_CHECK(st->total_bytes == 2048);
        V06_NOEX_CHECK(st->fast_reserve_bytes == 512);
        V06_NOEX_CHECK(st->used_bytes == 64);

        GateRef gref = gate.ref();
        V06_NOEX_CHECK(gref.set_budget(1024, 256).has_value());
        V06_NOEX_CHECK(lease.reset().has_value());
        V06_NOEX_CHECK(gate.close().has_value());
    }

    // 2. All 8 Lane Ref/Owner classes set_limit() + LaneStats::active_limit_k
    {
        LaneConfig lcfg{};
        lcfg.capacity_k = 4u;
        lcfg.fast_reserve_k = 1u;
        auto lane_r = ResourceLane::create_ex(eng, lcfg);
        V06_NOEX_CHECK(lane_r.has_value());
        ResourceLane lane = std::move(*lane_r);
        V06_NOEX_CHECK(lane.set_limit(3u, 1u).has_value());
        LaneRef lref = lane.ref();
        V06_NOEX_CHECK(lref.set_limit(2u, 1u).has_value());
        auto st = lane.stats();
        V06_NOEX_CHECK(st.has_value());
        V06_NOEX_CHECK(st->capacity_k == 4u && st->active_limit_k == 2u && st->fast_reserve_k == 1u);
        V06_NOEX_CHECK(lane.close().has_value());
    }
    {
        auto ops = LaneOps::for_permit_with_id<DemoPermit>(0x601u);
        LaneConfig lcfg{};
        lcfg.capacity_k = 4u;
        lcfg.fast_reserve_k = 1u;
        auto tlane_r = TypedResourceLane<DemoPermit>::create_ex(eng, lcfg, ops);
        V06_NOEX_CHECK(tlane_r.has_value());
        TypedResourceLane<DemoPermit> tlane = std::move(*tlane_r);
        V06_NOEX_CHECK(tlane.set_limit(3u, 2u).has_value());
        TypedLaneRef<DemoPermit> tref = tlane.ref();
        V06_NOEX_CHECK(tref.set_limit(2u, 1u).has_value());
        auto st = tlane.stats();
        V06_NOEX_CHECK(st.has_value() && st->active_limit_k == 2u);
        V06_NOEX_CHECK(tlane.run_sync(LaneClass::fast, demo_leaf).has_value());
        V06_NOEX_CHECK(tlane.close().has_value());
    }
    {
        LaneConfig lcfg{};
        lcfg.capacity_k = 4u;
        lcfg.fast_reserve_k = 1u;
        auto toklane_r = TokenResourceLane::create_ex(eng, lcfg);
        V06_NOEX_CHECK(toklane_r.has_value());
        TokenResourceLane toklane = std::move(*toklane_r);
        V06_NOEX_CHECK(toklane.set_limit(3u, 1u).has_value());
        TokenLaneRef tokref = toklane.ref();
        V06_NOEX_CHECK(tokref.set_limit(2u, 1u).has_value());
        auto st = toklane.stats();
        V06_NOEX_CHECK(st.has_value() && st->active_limit_k == 2u);
        V06_NOEX_CHECK(toklane.close().has_value());
    }
    {
        auto ops = LaneOps::for_permit_with_id<DemoPermit>(0x602u);
        LaneConfig lcfg{};
        lcfg.capacity_k = 4u;
        lcfg.fast_reserve_k = 1u;
        auto ttok_r = TypedTokenResourceLane<DemoPermit>::create_ex(eng, lcfg, ops);
        V06_NOEX_CHECK(ttok_r.has_value());
        TypedTokenResourceLane<DemoPermit> ttok = std::move(*ttok_r);
        V06_NOEX_CHECK(ttok.set_limit(3u, 1u).has_value());
        TypedTokenLaneRef<DemoPermit> ttokref = ttok.ref();
        V06_NOEX_CHECK(ttokref.set_limit(2u, 0u).has_value());
        auto st = ttok.stats();
        V06_NOEX_CHECK(st.has_value() && st->active_limit_k == 2u && st->fast_reserve_k == 0u);
        V06_NOEX_CHECK(ttok.close().has_value());
    }

    // 3. TaskGroup::stats() SLUICE_1.5 details
    {
        auto grp_r = TaskGroup::create(eng, LaneClass::fast);
        V06_NOEX_CHECK(grp_r.has_value());
        TaskGroup grp = std::move(*grp_r);
        V06_NOEX_CHECK(grp.report_error(3u, Error::internal).has_value());
        V06_NOEX_CHECK(grp.request_cancel(2u, Error::timeout).has_value());
        V06_NOEX_CHECK(grp.seal().has_value());
        V06_NOEX_CHECK(grp.wait_sync().has_value());
        auto st = grp.stats();
        V06_NOEX_CHECK(st.has_value());
        V06_NOEX_CHECK(st->has_v15_details);
        V06_NOEX_CHECK(st->reported_error_count == 1u);
        V06_NOEX_CHECK(!st->min_task_status && st->min_task_status.error() == Error::internal);
        V06_NOEX_CHECK(st->min_task_err_ord == 3u);
        V06_NOEX_CHECK(!st->term_status && st->term_status.error() == Error::timeout);
        V06_NOEX_CHECK(st->term_ord == 2u);
        V06_NOEX_CHECK(grp.close().has_value());
    }

    // 4. OrderedCommitter::create_ex_raw (D-B1) + StreamingOrderedCommitter + TypedStreamingCommitter
    {
        std::atomic<uint64_t> committed{0u};
        CommitterConfig ccfg{};
        ccfg.total_items = 0u;
        ccfg.max_reorder_window = 4u;
        ccfg.drain_mode = CommitterDrainMode::manual_pull;

        auto sc_r = StreamingOrderedCommitter::create_raw(eng, ccfg, &raw_stream_sink, nullptr, &committed);
        V06_NOEX_CHECK(sc_r.has_value());
        StreamingOrderedCommitter sc = std::move(*sc_r);

        DemoItem a{0u, 10u};
        DemoItem b{1u, 20u};
        V06_NOEX_CHECK(sc.try_submit(1u, &b).has_value());
        V06_NOEX_CHECK(sc.try_submit(0u, &a).has_value());
        CommitterDrainResult dr = sc.drain_ready(4u);
        V06_NOEX_CHECK(dr.status.has_value() && dr.drained == 2u);
        V06_NOEX_CHECK(committed.load(std::memory_order_relaxed) == 2u);
        V06_NOEX_CHECK(sc.finish(2u).has_value());

        auto st = sc.stats();
        V06_NOEX_CHECK(st.has_value());
        V06_NOEX_CHECK(st->abi_version == SLC_ABI_VERSION_1_5);
        V06_NOEX_CHECK(st->total_items_64 == 2u);
        V06_NOEX_CHECK(st->next_commit_ord_64 == 2u);
        V06_NOEX_CHECK(st->finished);
        V06_NOEX_CHECK(st->drain_mode == CommitterDrainMode::manual_pull);
        V06_NOEX_CHECK(st->done);
        V06_NOEX_CHECK(sc.close().has_value());
    }

    // 5. TypedStreamingCommitter with CommitPullResult::ok / ownership_taken / busy + M1 per-item delete check
    {
        DemoItem i0{0u, 1u};
        DemoItem i1{1u, 2u};
        CountingDeleter::reset(&i0, &i1);
        StreamSinkCtx sctx{};
        sctx.return_busy_once = true;

        CommitterConfig ccfg{};
        ccfg.total_items = 0u;
        ccfg.max_reorder_window = 4u;
        ccfg.drain_mode = CommitterDrainMode::manual_pull;

        auto tc_r = TypedStreamingCommitter<DemoItem, CountingDeleter>::create<nttp_stream_sink>(
            eng, ccfg, &sctx);
        V06_NOEX_CHECK(tc_r.has_value());
        auto tc = std::move(*tc_r);

        std::unique_ptr<DemoItem, CountingDeleter> p0(&i0);
        std::unique_ptr<DemoItem, CountingDeleter> p1(&i1);
        // MC-R1: 64-bit ordinal (UINT64_C(1) << 32) MUST NOT truncate to 0u; exceeds window -> Error::busy
        // and restores unique_ptr cleanly!
        {
            DemoItem hi_item{UINT64_C(1) << 32, 99u};
            std::unique_ptr<DemoItem, CountingDeleter> phi(&hi_item);
            const Status hi_st = tc.try_submit(UINT64_C(1) << 32, phi);
            V06_NOEX_CHECK(!hi_st && hi_st.error() == Error::busy);
            V06_NOEX_CHECK(phi.get() == &hi_item);
            (void)phi.release();
        }
        V06_NOEX_CHECK(tc.try_submit(0u, p0).has_value() && p0 == nullptr);
        V06_NOEX_CHECK(tc.try_submit(1u, p1).has_value() && p1 == nullptr);

        CommitterDrainResult d1 = tc.drain_ready(4u);
        V06_NOEX_CHECK(!d1.status && d1.status.error() == Error::busy && d1.drained == 0u);
        CommitterDrainResult d2 = tc.drain_ready(4u);
        V06_NOEX_CHECK(d2.status.has_value() && d2.drained == 2u);
        V06_NOEX_CHECK(sctx.ok_calls == 1u && sctx.taken_calls == 1u);
        // M1: Verify specifically that ord 0 (ok) was destroyed and ord 1 (ownership_taken) was NOT destroyed.
        V06_NOEX_CHECK(CountingDeleter::deletes.load(std::memory_order_relaxed) == 1u);
        V06_NOEX_CHECK(CountingDeleter::ord0_deletes.load(std::memory_order_relaxed) == 1u);
        V06_NOEX_CHECK(CountingDeleter::ord1_deletes.load(std::memory_order_relaxed) == 0u);
        V06_NOEX_CHECK(tc.finish(2u).has_value());
        V06_NOEX_CHECK(tc.close().has_value());
        V06_NOEX_CHECK(CountingDeleter::deletes.load(std::memory_order_relaxed) == 1u);
        V06_NOEX_CHECK(CountingDeleter::ord0_deletes.load(std::memory_order_relaxed) == 1u);
        V06_NOEX_CHECK(CountingDeleter::ord1_deletes.load(std::memory_order_relaxed) == 0u);
    }

    // MC-R1 + R2-M5: 64-bit finish(UINT64_C(1) << 32) & stats().total_items_64 + 64-bit ordinal
    // pass-through across ALL 3 real TypedStreamingCommitter C->C++ slc_commit_sink64_fn_t trampolines!
    {
        constexpr uint64_t kHiOrd = UINT64_C(1) << 32;
        struct HighOrdSink {
            uint64_t last_ord = 0u;
            CommitPullResult operator()(uint64_t ord, DemoItem& item) noexcept {
                last_ord = ord;
                return (item.ord == ord) ? CommitPullResult::ok() : CommitPullResult::error(Error::internal);
            }
        } hsink{};
        DemoItem hi{kHiOrd, 7u};

        // 1. lvalue_sink_trampoline
        slc_commit_sink64_fn_t lval_tramp =
            sluice::cxx::detail::TypedStreamingCommitterTestAccess::lvalue_trampoline<
                DemoItem, NoopDeleter<DemoItem>, HighOrdSink>();
        V06_NOEX_CHECK(lval_tramp(kHiOrd, static_cast<void*>(&hi), static_cast<void*>(&hsink)) == SLC_OK);
        V06_NOEX_CHECK(hsink.last_ord == kHiOrd);

        // 2. nttp_sink_trampoline
        g_nttp_hi_ord_seen.store(0u, std::memory_order_relaxed);
        slc_commit_sink64_fn_t nttp_tramp =
            sluice::cxx::detail::TypedStreamingCommitterTestAccess::nttp_trampoline<
                DemoItem, NoopDeleter<DemoItem>, nttp_hi_ord_sink>();
        V06_NOEX_CHECK(nttp_tramp(kHiOrd, static_cast<void*>(&hi), nullptr) == SLC_OK);
        V06_NOEX_CHECK(g_nttp_hi_ord_seen.load(std::memory_order_relaxed) == kHiOrd);

        // 3. nttp_ctx_sink_trampoline
        HiOrdCtx hctx{};
        slc_commit_sink64_fn_t nttp_ctx_tramp =
            sluice::cxx::detail::TypedStreamingCommitterTestAccess::nttp_ctx_trampoline<
                DemoItem, NoopDeleter<DemoItem>, nttp_hi_ord_ctx_sink, HiOrdCtx>();
        V06_NOEX_CHECK(nttp_ctx_tramp(kHiOrd, static_cast<void*>(&hi), static_cast<void*>(&hctx)) == SLC_OK);
        V06_NOEX_CHECK(hctx.last_ord == kHiOrd);

        // 4. F1 (R3-BLOCK): Mixed-overload functor providing BOTH narrowing (uint32_t, DemoItem&)
        // and exact 64-bit (uint64_t, DemoItem*) MUST satisfy the 64-bit trait via the pointer
        // overload AND dispatch through lvalue_sink_trampoline to the 64-bit pointer overload
        // receiving full UINT64_C(1) << 32 without 32-bit truncation.
        struct MixedOverloadSink {
            uint32_t narrow_hits = 0u;
            uint32_t wide_ptr_hits = 0u;
            uint64_t last_ord = 0u;
            slc_err_t operator()(uint32_t, DemoItem&) noexcept {
                narrow_hits += 1u;
                return SLC_OK;
            }
            CommitPullResult operator()(uint64_t ord, DemoItem* item) noexcept {
                wide_ptr_hits += 1u;
                last_ord = ord;
                return (item != nullptr && item->ord == ord)
                    ? CommitPullResult::ok()
                    : CommitPullResult::error(Error::internal);
            }
        };
        static_assert(is_nothrow_streaming_sink_v<MixedOverloadSink, DemoItem>,
                      "F1: MixedOverloadSink must satisfy 64-bit streaming sink trait via pointer overload");
        MixedOverloadSink msink{};
        slc_commit_sink64_fn_t mixed_lval_tramp =
            sluice::cxx::detail::TypedStreamingCommitterTestAccess::lvalue_trampoline<
                DemoItem, NoopDeleter<DemoItem>, MixedOverloadSink>();
        V06_NOEX_CHECK(
            mixed_lval_tramp(kHiOrd, static_cast<void*>(&hi), static_cast<void*>(&msink)) == SLC_OK);
        V06_NOEX_CHECK(msink.narrow_hits == 0u);
        V06_NOEX_CHECK(msink.wide_ptr_hits == 1u);
        V06_NOEX_CHECK(msink.last_ord == kHiOrd);

        CommitterConfig ccfg{};
        ccfg.total_items = 0u;
        ccfg.max_reorder_window = 4u;
        ccfg.drain_mode = CommitterDrainMode::manual_pull;
        auto tc_r = TypedStreamingCommitter<DemoItem, NoopDeleter<DemoItem>>::create(eng, ccfg, hsink);
        V06_NOEX_CHECK(tc_r.has_value());
        auto tc = std::move(*tc_r);
        V06_NOEX_CHECK(tc.finish(kHiOrd).has_value());
        auto st = tc.stats();
        V06_NOEX_CHECK(st.has_value() && st->total_items_64 == kHiOrd && st->finished);
        V06_NOEX_CHECK(tc.close().has_value());
    }

    // R3-B2 + m1: non-fork sink returning Error::fork_poisoned -> subsequent try_submit returns Error::internal
    // and restores ptr; normal fatal sink error (Error::timeout) is preserved as-is and restores ptr.
    {
        DemoItem i0{0u, 1u};
        DemoItem i1{1u, 2u};
        CountingDeleter::reset(&i0, &i1);
        StreamSinkCtx sctx{};
        sctx.return_fork_poisoned = true;

        CommitterConfig ccfg{};
        ccfg.total_items = 0u;
        ccfg.max_reorder_window = 4u;
        ccfg.drain_mode = CommitterDrainMode::manual_pull;

        auto tc_r = TypedStreamingCommitter<DemoItem, CountingDeleter>::create<nttp_stream_sink>(
            eng, ccfg, &sctx);
        V06_NOEX_CHECK(tc_r.has_value());
        auto tc = std::move(*tc_r);

        std::unique_ptr<DemoItem, CountingDeleter> p0(&i0);
        std::unique_ptr<DemoItem, CountingDeleter> p1(&i1);
        V06_NOEX_CHECK(tc.try_submit(0u, p0).has_value() && p0 == nullptr);
        CommitterDrainResult d1 = tc.drain_ready(4u);
        V06_NOEX_CHECK(!d1.status && d1.status.error() == Error::fork_poisoned);
        V06_NOEX_CHECK(CountingDeleter::ord0_deletes.load(std::memory_order_relaxed) == 1u);

        const Status s1 = tc.try_submit(1u, p1);
        V06_NOEX_CHECK(!s1 && s1.error() == Error::internal);
        V06_NOEX_CHECK(p1.get() == &i1); // Restored cleanly!
        (void)p1.release(); // Stack object, do not run deleter
        V06_NOEX_CHECK(tc.close().has_value());
    }
    {
        DemoItem i0{0u, 1u};
        DemoItem i1{1u, 2u};
        CountingDeleter::reset(&i0, &i1);
        StreamSinkCtx sctx{};
        sctx.return_normal_fatal = true;

        CommitterConfig ccfg{};
        ccfg.total_items = 0u;
        ccfg.max_reorder_window = 4u;
        ccfg.drain_mode = CommitterDrainMode::manual_pull;

        auto tc_r = TypedStreamingCommitter<DemoItem, CountingDeleter>::create<nttp_stream_sink>(
            eng, ccfg, &sctx);
        V06_NOEX_CHECK(tc_r.has_value());
        auto tc = std::move(*tc_r);

        std::unique_ptr<DemoItem, CountingDeleter> p0(&i0);
        std::unique_ptr<DemoItem, CountingDeleter> p1(&i1);
        V06_NOEX_CHECK(tc.try_submit(0u, p0).has_value() && p0 == nullptr);
        CommitterDrainResult d1 = tc.drain_ready(4u);
        V06_NOEX_CHECK(!d1.status && d1.status.error() == Error::timeout);
        V06_NOEX_CHECK(CountingDeleter::ord0_deletes.load(std::memory_order_relaxed) == 1u);

        const Status s1 = tc.try_submit(1u, p1);
        V06_NOEX_CHECK(!s1 && s1.error() == Error::timeout); // Preserved as-is, NOT remapped to internal
        V06_NOEX_CHECK(p1.get() == &i1);
        (void)p1.release();
        V06_NOEX_CHECK(tc.close().has_value());
    }

#if defined(__cpp_impl_coroutine) && (__cpp_impl_coroutine >= 201902L)
    // 6. C++20 noexcept + zero-heap-alloc coroutine bindings (FixedCoroArena + CommitterReadyWaitState + yield_on + sync_wait_checked)
    {
        using namespace sluice::cxx::coro;

        CoroCqDispatcher disp;
        V06_NOEX_CHECK(disp.init().has_value());

        CommitterReadyWaitState wait_state;
        // M2 + M3: Populate all 4 READY fields with non-default valid values before bind_config
        // so abort_bind_before_create proves field-by-field restoration rather than zeroing.
        auto sentinel_cq_r = CompletionQueue::create();
        V06_NOEX_CHECK(sentinel_cq_r.has_value());
        CompletionQueue sentinel_cq = std::move(*sentinel_cq_r);
        CqNode sentinel_node{};
        int sentinel_ctx_obj = 42;
        constexpr uint64_t kSentinelTag = 0x123456789ABCDEF0ULL;

        CommitterConfig ccfg{};
        ccfg.total_items = 0u;
        ccfg.max_reorder_window = 0u; // Intentional invalid config to test D-M10 abort_bind_before_create(cfg)
        ccfg.drain_mode = CommitterDrainMode::manual_pull;
        ccfg.ready_cq = sentinel_cq.ref();
        ccfg.ready_node = sentinel_node.raw();
        ccfg.ready_user_ctx = &sentinel_ctx_obj;
        ccfg.ready_user_tag = kSentinelTag;

        V06_NOEX_CHECK(wait_state.bind_config(ccfg, disp, 0x77u).has_value());
        V06_NOEX_CHECK(ccfg.ready_cq == disp.cq_ref() &&
                       ccfg.ready_node != sentinel_node.raw() &&
                       ccfg.ready_user_ctx != &sentinel_ctx_obj &&
                       ccfg.ready_user_tag == 0x77u);

        struct LocalSink {
            uint64_t count = 0u;
            CommitPullResult operator()(uint64_t ord, DemoItem& item) noexcept {
                if (item.ord != ord) {
                    return CommitPullResult::error(Error::internal);
                }
                count += 1u;
                return CommitPullResult::ok();
            }
        } sink{};

        auto bad_r = TypedStreamingCommitter<DemoItem, NoopDeleter<DemoItem>>::create(eng, ccfg, sink);
        V06_NOEX_CHECK(!bad_r && bad_r.error() == Error::invalid_arg);

        // M3 + R2-m2: Single-field mismatched cfg (ready_user_ctx, ready_cq, ready_node, ready_user_tag)
        // MUST return Error::invalid_arg WITHOUT mutating ANY of the 4 READY fields or unbinding!
        auto check_mismatch_untouched = [&](CommitterConfig bad_cfg) noexcept {
            const CqRef orig_cq = bad_cfg.ready_cq;
            slc_cq_node_t* const orig_node = bad_cfg.ready_node;
            void* const orig_ctx = bad_cfg.ready_user_ctx;
            const uint64_t orig_tag = bad_cfg.ready_user_tag;
            const Status bad_abort = wait_state.abort_bind_before_create(bad_cfg);
            V06_NOEX_CHECK(!bad_abort && bad_abort.error() == Error::invalid_arg);
            V06_NOEX_CHECK(bad_cfg.ready_cq == orig_cq);
            V06_NOEX_CHECK(bad_cfg.ready_node == orig_node);
            V06_NOEX_CHECK(bad_cfg.ready_user_ctx == orig_ctx);
            V06_NOEX_CHECK(bad_cfg.ready_user_tag == orig_tag);
        };
        {
            CommitterConfig wrong_ctx = ccfg;
            wrong_ctx.ready_user_ctx = &sentinel_ctx_obj;
            check_mismatch_untouched(wrong_ctx);

            CommitterConfig wrong_cq = ccfg;
            wrong_cq.ready_cq = sentinel_cq.ref();
            check_mismatch_untouched(wrong_cq);

            CommitterConfig wrong_node = ccfg;
            wrong_node.ready_node = sentinel_node.raw();
            check_mismatch_untouched(wrong_node);

            CommitterConfig wrong_tag = ccfg;
            wrong_tag.ready_user_tag = 0x9999u;
            check_mismatch_untouched(wrong_tag);

            // Binding is still intact, so re-binding must return Error::busy
            const Status still_bound = wait_state.bind_config(wrong_ctx, disp, 0x55u);
            V06_NOEX_CHECK(!still_bound && still_bound.error() == Error::busy);
        }

        // D-M10 + M2: Matching abort_bind_before_create restores all 4 non-default READY fields!
        V06_NOEX_CHECK(wait_state.abort_bind_before_create(ccfg).has_value());
        V06_NOEX_CHECK(ccfg.ready_cq == sentinel_cq.ref());
        V06_NOEX_CHECK(ccfg.ready_node == sentinel_node.raw());
        V06_NOEX_CHECK(ccfg.ready_user_ctx == &sentinel_ctx_obj);
        V06_NOEX_CHECK(ccfg.ready_user_tag == kSentinelTag);

        // Fix window and re-bind cleanly
        ccfg.max_reorder_window = 16u;
        V06_NOEX_CHECK(wait_state.bind_config(ccfg, disp, 0x88u).has_value());
        auto comm_r = TypedStreamingCommitter<DemoItem, NoopDeleter<DemoItem>>::create(eng, ccfg, sink);
        V06_NOEX_CHECK(comm_r.has_value());
        auto comm = std::move(*comm_r);
        V06_NOEX_CHECK(wait_state.register_done(comm.native_handle(), disp, 0x99u).has_value());

        // M9 + R2-m3: Pre-fill 10 items (>= 9 with kBatch=4, kYieldBudget=2) so 2 full batches
        // directly trigger the budget yield_on(disp) path (budget_yields >= 1) plus short-batch READY wait!
        DemoItem items[10]{
            {0u, 1u}, {1u, 2u}, {2u, 3u}, {3u, 4u}, {4u, 5u},
            {5u, 6u}, {6u, 7u}, {7u, 8u}, {8u, 9u}, {9u, 10u}};
        for (uint64_t i = 0u; i < 10u; ++i) {
            std::unique_ptr<DemoItem, NoopDeleter<DemoItem>> up(&items[i]);
            V06_NOEX_CHECK(comm.try_submit(i, up).has_value());
        }
        V06_NOEX_CHECK(comm.finish(10u).has_value());

        CoroFramePool<4096u, 8u> pool{};
        uint32_t budget_yields = 0u;
        Status pst = coro::sync_wait_checked(
            eng,
            noex_coro_ready_and_yield(std::allocator_arg, pool, comm, disp, wait_state, budget_yields),
            disp);
        V06_NOEX_CHECK(pst.has_value());
        V06_NOEX_CHECK(sink.count == 10u);
        V06_NOEX_CHECK(budget_yields >= 1u);
        V06_NOEX_CHECK(pool.in_use() == 0u);

        V06_NOEX_CHECK(comm.close().has_value());
        V06_NOEX_CHECK(wait_state.begin_retire().has_value());
        // m2: Bounded retry budget on retirement drain loop
        uint32_t retire_spins = 0u;
        while (!wait_state.is_retired()) {
            V06_NOEX_CHECK(++retire_spins < 100000u);
            (void)disp.drain_once();
        }
        V06_NOEX_CHECK(disp.shutdown().has_value());
        V06_NOEX_CHECK(sentinel_cq.close().has_value());
        V06_NOEX_CHECK(sentinel_cq.destroy().has_value());
    }
#endif

    V06_NOEX_CHECK(eng.close().has_value());
    std::printf("test_v06_cxx_noexcept passed!\n");
    return 0;
}
