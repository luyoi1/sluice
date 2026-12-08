#include <sluice/cxx/coro.hpp>
#include <sluice/cxx/coro_exceptions.hpp>

#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <thread>
#include <utility>
#include <vector>

#if !defined(_WIN32)
#  include <sys/wait.h>
#  include <unistd.h>
#endif

extern "C" uint64_t sluice_test_malloc_calls() noexcept;
extern "C" uint64_t sluice_test_free_calls() noexcept;
extern "C" int sluice_test_alloc_interpose_active() noexcept;

#define V06_RT_CHECK(cond)                                                      \
    do {                                                                        \
        if (!(cond)) {                                                          \
            std::fprintf(stderr, "V06_RT CHECK FAILED at %s:%d: %s\n",          \
                         __FILE__, __LINE__, #cond);                            \
            std::abort();                                                       \
        }                                                                       \
    } while (0)

namespace {

using namespace sluice::cxx;
using namespace sluice::cxx::coro;

struct FrameChunk {
    uint64_t seq = 0u;
    uint32_t bytes_written = 0u;
    uint32_t total_bytes = 16u;
};

// Minimal test-local manual coroutine for deterministic single-thread suspension tests (M7/M11)
struct ManualCoro {
    struct promise_type {
        ManualCoro get_return_object() noexcept {
            return ManualCoro{std::coroutine_handle<promise_type>::from_promise(*this)};
        }
        std::suspend_always initial_suspend() noexcept { return {}; }
        std::suspend_always final_suspend() noexcept { return {}; }
        void return_void() noexcept {}
        void unhandled_exception() noexcept { std::abort(); }
    };

    std::coroutine_handle<promise_type> h{};

    ManualCoro() noexcept = default;
    explicit ManualCoro(std::coroutine_handle<promise_type> handle) noexcept : h(handle) {}
    ManualCoro(const ManualCoro&) = delete;
    ManualCoro& operator=(const ManualCoro&) = delete;
    ManualCoro(ManualCoro&& other) noexcept : h(std::exchange(other.h, {})) {}
    ~ManualCoro() noexcept {
        if (h) {
            h.destroy();
        }
    }
    void resume() const noexcept { h.resume(); }
    [[nodiscard]] bool done() const noexcept { return !h || h.done(); }
};

// B4: Test-local subscribable/unsubscribable host writable notifier.
// Supports single waiter subscription with synchronous unsubscribe() that waits
// for any in-flight notify callback to exit before returning (0 UAF).
class HostWritableChannel {
public:
    using Callback = void (*)(void* ctx) noexcept;

    explicit HostWritableChannel(bool initial_writable = true) noexcept
        : writable_(initial_writable) {}

    [[nodiscard]] bool is_writable() const noexcept {
        return writable_.load(std::memory_order_acquire);
    }

    [[nodiscard]] bool try_subscribe(Callback cb, void* ctx) noexcept {
        coro::detail::SpinLockGuard lk(lock_);
        if (writable_.load(std::memory_order_acquire)) {
            return false;
        }
        cb_ = cb;
        ctx_ = ctx;
        subscribed_.store(true, std::memory_order_release);
        return true;
    }

    void unsubscribe() noexcept {
        {
            coro::detail::SpinLockGuard lk(lock_);
            cb_ = nullptr;
            ctx_ = nullptr;
            subscribed_.store(false, std::memory_order_release);
        }
        while (in_callback_.load(std::memory_order_acquire) != 0u) {
            std::this_thread::yield();
        }
    }

    void set_writable(bool val) noexcept {
        Callback cb = nullptr;
        void* ctx = nullptr;
        {
            coro::detail::SpinLockGuard lk(lock_);
            writable_.store(val, std::memory_order_release);
            if (val && cb_ != nullptr) {
                cb = cb_;
                ctx = ctx_;
                cb_ = nullptr;
                ctx_ = nullptr;
                subscribed_.store(false, std::memory_order_release);
                in_callback_.fetch_add(1u, std::memory_order_acq_rel);
            }
        }
        if (cb != nullptr) {
            cb(ctx);
            in_callback_.fetch_sub(1u, std::memory_order_acq_rel);
        }
    }

    [[nodiscard]] bool has_subscriber() const noexcept {
        return subscribed_.load(std::memory_order_acquire);
    }

private:
    mutable std::atomic_flag lock_ = ATOMIC_FLAG_INIT;
    std::atomic<bool>        writable_{true};
    std::atomic<bool>        subscribed_{false};
    std::atomic<uint32_t>    in_callback_{0u};
    Callback                 cb_ = nullptr;
    void*                    ctx_ = nullptr;
};

// B4 + M6: Host writable awaiter upholding MC-D8 (MC6) double-CancelCallbackNode contract
// plus subscribable/unsubscribable host writable notification sharing won_ + 2-ticket pending_.
class HostWritableAwaiter {
public:
    using AfterExtRegHook = void (*)(void*) noexcept;

    HostWritableAwaiter(Engine* eng,
                        HostWritableChannel* writable_ch,
                        CancelToken ext_cancel,
                        CancelToken done_token,
                        AfterExtRegHook after_ext_reg_hook = nullptr,
                        void* after_ext_reg_ctx = nullptr) noexcept
        : eng_(eng),
          writable_ch_(writable_ch),
          ext_cancel_(ext_cancel),
          done_token_(done_token),
          after_ext_reg_hook_(after_ext_reg_hook),
          after_ext_reg_ctx_(after_ext_reg_ctx) {}

    HostWritableAwaiter(const HostWritableAwaiter&) = delete;
    HostWritableAwaiter& operator=(const HostWritableAwaiter&) = delete;
    HostWritableAwaiter(HostWritableAwaiter&&) = delete;
    HostWritableAwaiter& operator=(HostWritableAwaiter&&) = delete;

    [[nodiscard]] bool await_ready() noexcept {
        if (done_token_.is_cancelled()) {
            res_ = done_token_.reason();
            return true;
        }
        if (ext_cancel_.is_cancelled()) {
            res_ = ext_cancel_.reason();
            return true;
        }
        if (writable_ch_ != nullptr && writable_ch_->is_writable()) {
            res_ = Status::ok();
            return true;
        }
        return false;
    }

    [[nodiscard]] bool await_suspend(std::coroutine_handle<> h) noexcept {
        coro_ = h;
        // Phase 1: Register cancel callbacks AND subscribe to writable_ch_ while holding
        // await_suspend's ticket (pending_ starts at 2u: 1 for await_suspend, 1 for the single winner).
        // R2-M2: Route ALL registration/subscription failures through on_winner() and skip
        // subsequent subscriptions so an earlier concurrent winner's res_ is NEVER overwritten.
        bool early_won = false;
        if (ext_cancel_.valid()) {
            if (!ext_reg_.try_register(ext_cancel_, &HostWritableAwaiter::on_ext_cancel, this)) {
                on_winner(ext_cancel_.reason());
                early_won = true;
            } else if (after_ext_reg_hook_ != nullptr) {
                after_ext_reg_hook_(after_ext_reg_ctx_);
            }
        }
        if (!early_won && done_token_.valid()) {
            if (!done_reg_.try_register(done_token_, &HostWritableAwaiter::on_done_cancel, this)) {
                on_winner(done_token_.reason());
                early_won = true;
            }
        }
        if (!early_won && writable_ch_ != nullptr) {
            if (!writable_ch_->try_subscribe(&HostWritableAwaiter::on_writable, this)) {
                on_winner(Status::ok());
            }
        }

        // Phase 2: Release await_suspend's ticket with acq_rel.
        if (pending_.fetch_sub(1u, std::memory_order_acq_rel) == 1u) {
            return false;
        }
        return true;
    }

    [[nodiscard]] Status await_resume() noexcept {
        // B4 + MC6: Always unsubscribe host writable AND unregister BOTH CancelCallbackNodes!
        if (writable_ch_ != nullptr) {
            writable_ch_->unsubscribe();
        }
        done_reg_.unregister();
        ext_reg_.unregister();
        return res_;
    }

private:
    void on_winner(Status st) noexcept {
        uint8_t expected = 0u;
        if (won_.compare_exchange_strong(expected, 1u, std::memory_order_acq_rel)) {
            res_ = st;
            if (pending_.fetch_sub(1u, std::memory_order_acq_rel) == 1u) {
                schedule_resume();
            }
        }
    }

    static void resume_work(uint32_t, void*, void* ctx) noexcept {
        auto* self = static_cast<HostWritableAwaiter*>(ctx);
        const std::coroutine_handle<> h = self->coro_;
        h.resume();
    }

    void schedule_resume() noexcept {
        // M6: Assert slc_engine_post_node succeeds; once won_ is claimed there is no second resumer.
        const slc_err_t rc = slc_engine_post_node(
            eng_->native_handle(),
            resume_node_.raw(),
            SLC_PRIO_P0_EGRESS,
            SLC_LANE_FAST,
            &HostWritableAwaiter::resume_work,
            this,
            nullptr);
        V06_RT_CHECK(rc == SLC_OK);
    }

    static void on_writable(void* ctx) noexcept {
        auto* self = static_cast<HostWritableAwaiter*>(ctx);
        self->on_winner(Status::ok());
    }

    static void on_ext_cancel(void* ctx) noexcept {
        auto* self = static_cast<HostWritableAwaiter*>(ctx);
        self->on_winner(self->ext_cancel_.reason());
    }

    static void on_done_cancel(void* ctx) noexcept {
        auto* self = static_cast<HostWritableAwaiter*>(ctx);
        self->on_winner(self->done_token_.reason());
    }

    Engine*                 eng_ = nullptr;
    HostWritableChannel*    writable_ch_ = nullptr;
    CancelToken             ext_cancel_{};
    CancelToken             done_token_{};
    AfterExtRegHook         after_ext_reg_hook_ = nullptr;
    void*                   after_ext_reg_ctx_ = nullptr;
    CancelCallbackNode      ext_reg_{};
    CancelCallbackNode      done_reg_{};
    TaskNode                resume_node_{};
    std::coroutine_handle<> coro_{};
    std::atomic<uint8_t>    won_{0u};
    std::atomic<uint8_t>    pending_{2u};
    Status                  res_ = Status::ok();
};

// D-M11: Shared 4-batch fairness budget across BOTH full-batch (r.drained == kDrainBatch)
// AND BUSY paths so `BUSY + immediately writable` cannot starve the single-consumer dispatcher!
StatusTask pump_stream_egress(Engine& eng,
                              TypedStreamingCommitter<FrameChunk>& comm,
                              CoroCqDispatcher& cq_disp,
                              CommitterReadyWaitState& wait_state,
                              HostWritableChannel& writable_ch,
                              CancelToken cancel,
                              std::atomic<uint32_t>* yield_count_out = nullptr) {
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
                    if (yield_count_out != nullptr) {
                        yield_count_out->fetch_add(1u, std::memory_order_relaxed);
                    }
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
            Status w = co_await HostWritableAwaiter(
                &eng, &writable_ch, cancel, wait_state.done_token());
            if (wait_state.is_done()) {
                co_return wait_state.done_status();
            }
            if (!w) {
                co_return w.error();
            }
            // D-M11: Do NOT clear consecutive_batches on BUSY! Share the 4-batch budget
            // so synchronous BUSY + immediately-writable loops still yield to cq_disp.
            if (++consecutive_batches >= kMaxConsecutiveBatches) {
                consecutive_batches = 0u;
                if (yield_count_out != nullptr) {
                    yield_count_out->fetch_add(1u, std::memory_order_relaxed);
                }
                const Status yst = co_await coro::yield_on(cq_disp);
                if (!yst) {
                    co_return yst.error();
                }
            }
            continue;
        }
        co_return r.status.error();
    }
}

void test_cross_dso_zero_alloc(Engine& eng, int interpose) {
    // Warm up main-thread TLS (Darwin Mach-O TLV / GCC emutls) before sampling
    (void)current_thread_context();

    GateConfig gcfg{};
    gcfg.total_bytes = 4096;
    gcfg.fast_reserve_bytes = 1024;
    gcfg.prealloc_lease_slots = 16u;
    auto gate_r = ByteGate::create_ex(eng, gcfg);
    V06_RT_CHECK(gate_r.has_value());
    ByteGate gate = std::move(*gate_r);

    auto l_r = gate.try_acquire(LaneClass::slow, 256);
    V06_RT_CHECK(l_r.has_value());
    Lease lease = std::move(*l_r);

    LaneConfig lcfg{};
    lcfg.capacity_k = 4u;
    lcfg.fast_reserve_k = 1u;
    auto lane_r = ResourceLane::create_ex(eng, lcfg);
    V06_RT_CHECK(lane_r.has_value());
    ResourceLane lane = std::move(*lane_r);

    struct ZeroAllocSink {
        uint64_t count = 0u;
        CommitPullResult operator()(uint64_t, FrameChunk&) noexcept {
            count += 1u;
            return CommitPullResult::ok();
        }
    } sink{};
    CommitterConfig ccfg{};
    ccfg.total_items = 0u;
    ccfg.max_reorder_window = 16u;
    ccfg.drain_mode = CommitterDrainMode::manual_pull;
    auto comm_r = TypedStreamingCommitter<FrameChunk, NoopDeleter<FrameChunk>>::create(eng, ccfg, sink);
    V06_RT_CHECK(comm_r.has_value());
    auto comm = std::move(*comm_r);

    FrameChunk chunks[16]{};
    for (uint64_t i = 0u; i < 16u; ++i) {
        chunks[i].seq = i;
    }

    const uint64_t m0 = sluice_test_malloc_calls();
    const uint64_t f0 = sluice_test_free_calls();

    for (int i = 0; i < 64; ++i) {
        V06_RT_CHECK(current_thread_context() == ThreadContextFlags::none);
        V06_RT_CHECK(lease.try_resize(512).has_value());
        V06_RT_CHECK(lease.try_resize(LaneClass::fast, 256).has_value());
        V06_RT_CHECK(lease.try_resize(LaneClass::slow, 256).has_value());
        V06_RT_CHECK(gate.set_budget(4096, 512).has_value());
        V06_RT_CHECK(gate.set_budget(4096, 1024).has_value());
        V06_RT_CHECK(lane.set_limit(2u, 1u).has_value());
        V06_RT_CHECK(lane.set_limit(4u, 1u).has_value());
    }
    for (uint64_t i = 0u; i < 16u; ++i) {
        std::unique_ptr<FrameChunk, NoopDeleter<FrameChunk>> p(&chunks[i]);
        V06_RT_CHECK(comm.try_submit(i, p).has_value());
    }
    CommitterDrainResult dr = comm.drain_ready(16u);
    V06_RT_CHECK(dr.status.has_value() && dr.drained == 16u);
    V06_RT_CHECK(comm.finish(16u).has_value());

    const uint64_t m1 = sluice_test_malloc_calls();
    const uint64_t f1 = sluice_test_free_calls();
    if (interpose) {
        V06_RT_CHECK(m1 == m0 && f1 == f0);
        // M11(3): Calibrate interposer using a DSO-internal cold path (CompletionQueue::create
        // allocates inside libsluice DSO) in addition to local malloc, proving cross-DSO visibility.
        const uint64_t md0 = sluice_test_malloc_calls();
        auto probe_cq_r = CompletionQueue::create();
        V06_RT_CHECK(probe_cq_r.has_value());
        const uint64_t md1 = sluice_test_malloc_calls();
        V06_RT_CHECK(probe_cq_r->close().has_value());
        V06_RT_CHECK(probe_cq_r->destroy().has_value());
        V06_RT_CHECK(md1 > md0);

        void* (*volatile malloc_fn)(std::size_t) = &std::malloc;
        void (*volatile free_fn)(void*) = &std::free;
        void* probe = malloc_fn(64u);
        V06_RT_CHECK(probe != nullptr);
        std::memset(probe, 0xA5, 64u);
        const uint64_t m2 = sluice_test_malloc_calls();
        free_fn(probe);
        V06_RT_CHECK(m2 > md1);
    } else {
        std::printf("[INFO] test_cross_dso_zero_alloc: alloc_interpose=0 (heap allocations NOT measured in this build)\n");
    }

    V06_RT_CHECK(comm.close().has_value());
    V06_RT_CHECK(lane.close().has_value());
    V06_RT_CHECK(lease.reset().has_value());
    V06_RT_CHECK(gate.close().has_value());
}

void test_65_items_empty_and_delayed_finish(Engine& eng) {
    // A. 65 items pre-filled (1 initial READY edge), batch=64 -> must drain all 65 + DONE(OK)
    {
        CoroCqDispatcher disp;
        V06_RT_CHECK(disp.init().has_value());

        CommitterReadyWaitState wait_state;
        CommitterConfig ccfg{};
        ccfg.total_items = 0u;
        ccfg.max_reorder_window = 128u;
        ccfg.drain_mode = CommitterDrainMode::manual_pull;
        V06_RT_CHECK(wait_state.bind_config(ccfg, disp).has_value());

        struct Sink65 {
            uint64_t expected = 0u;
            CommitPullResult operator()(uint64_t ord, FrameChunk& c) noexcept {
                if (ord != expected || c.seq != ord) {
                    return CommitPullResult::error(Error::internal);
                }
                expected += 1u;
                return CommitPullResult::ok();
            }
        } sink{};

        auto comm_r = TypedStreamingCommitter<FrameChunk>::create(eng, ccfg, sink);
        V06_RT_CHECK(comm_r.has_value());
        auto comm = std::move(*comm_r);
        V06_RT_CHECK(wait_state.register_done(comm.native_handle(), disp).has_value());

        for (uint64_t i = 0u; i < 65u; ++i) {
            auto ptr = std::make_unique<FrameChunk>(FrameChunk{i, 0u, 16u});
            V06_RT_CHECK(comm.try_submit(i, ptr).has_value());
        }
        V06_RT_CHECK(comm.finish(65u).has_value());

        HostWritableChannel writable{true};
        Status st = coro::sync_wait_checked(
            eng, pump_stream_egress(eng, comm, disp, wait_state, writable, CancelToken{}), disp);
        V06_RT_CHECK(st.has_value());
        V06_RT_CHECK(sink.expected == 65u);

        V06_RT_CHECK(comm.close().has_value());
        V06_RT_CHECK(wait_state.begin_retire().has_value());
        while (!wait_state.is_retired()) {
            (void)disp.drain_once();
        }
        V06_RT_CHECK(disp.shutdown().has_value());
    }

    // B. Empty stream finish(0) -> immediate DONE(OK)
    {
        CoroCqDispatcher disp;
        V06_RT_CHECK(disp.init().has_value());

        CommitterReadyWaitState wait_state;
        CommitterConfig ccfg{};
        ccfg.total_items = 0u;
        ccfg.max_reorder_window = 8u;
        ccfg.drain_mode = CommitterDrainMode::manual_pull;
        V06_RT_CHECK(wait_state.bind_config(ccfg, disp).has_value());

        struct EmptySink {
            CommitPullResult operator()(uint64_t, FrameChunk&) noexcept {
                return CommitPullResult::error(Error::internal);
            }
        } sink{};
        auto comm_r = TypedStreamingCommitter<FrameChunk>::create(eng, ccfg, sink);
        V06_RT_CHECK(comm_r.has_value());
        auto comm = std::move(*comm_r);
        V06_RT_CHECK(wait_state.register_done(comm.native_handle(), disp).has_value());
        V06_RT_CHECK(comm.finish(0u).has_value());

        HostWritableChannel writable{true};
        Status st = coro::sync_wait_checked(
            eng, pump_stream_egress(eng, comm, disp, wait_state, writable, CancelToken{}), disp);
        V06_RT_CHECK(st.has_value());

        V06_RT_CHECK(comm.close().has_value());
        V06_RT_CHECK(wait_state.begin_retire().has_value());
        while (!wait_state.is_retired()) {
            (void)disp.drain_once();
        }
        V06_RT_CHECK(disp.shutdown().has_value());
    }

    // C. M11(2): Delayed finish + 4 independent READY edges (verifying kPersistentBit deterministically!)
    //    Drives a ManualCoro on this thread so each submit happens strictly AFTER the coroutine
    //    has drained the previous item and re-suspended in wait_committer_ready, and directly counts
    //    READY wakeups (ready_wakes == 4).
    {
        CoroCqDispatcher disp;
        V06_RT_CHECK(disp.init().has_value());

        CommitterReadyWaitState wait_state;
        CommitterConfig ccfg{};
        ccfg.total_items = 0u;
        ccfg.max_reorder_window = 8u;
        ccfg.drain_mode = CommitterDrainMode::manual_pull;
        V06_RT_CHECK(wait_state.bind_config(ccfg, disp).has_value());

        struct MultiReadySink {
            uint64_t committed = 0u;
            CommitPullResult operator()(uint64_t ord, FrameChunk& c) noexcept {
                if (c.seq != ord) {
                    return CommitPullResult::error(Error::internal);
                }
                committed += 1u;
                return CommitPullResult::ok();
            }
        } sink{};
        auto comm_r = TypedStreamingCommitter<FrameChunk>::create(eng, ccfg, sink);
        V06_RT_CHECK(comm_r.has_value());
        auto comm = std::move(*comm_r);
        V06_RT_CHECK(wait_state.register_done(comm.native_handle(), disp).has_value());

        uint32_t ready_wakes = 0u;
        bool done_wake = false;
        Status pump_result = Status::ok();
        auto make_pump = [&]() -> ManualCoro {
            for (;;) {
                CommitterDrainResult dr = comm.drain_ready(64u);
                if (!dr.status) {
                    pump_result = dr.status;
                    co_return;
                }
                auto wr = co_await coro::wait_committer_ready(disp, wait_state);
                if (!wr) {
                    pump_result = wr.error();
                    co_return;
                }
                if (wr->is_done) {
                    done_wake = true;
                    pump_result = wr->done_status;
                    co_return;
                }
                ready_wakes += 1u;
            }
        };

        ManualCoro mc = make_pump();
        mc.resume(); // Drains 0 items and suspends in wait_committer_ready
        V06_RT_CHECK(!mc.done());

        for (uint64_t i = 0u; i < 4u; ++i) {
            auto ptr = std::make_unique<FrameChunk>(FrameChunk{i, 0u, 16u});
            V06_RT_CHECK(comm.try_submit(i, ptr).has_value());
            uint32_t spins = 0u;
            while (sink.committed <= i) {
                V06_RT_CHECK(++spins < 10000u);
                (void)disp.drain_once();
            }
            V06_RT_CHECK(ready_wakes == static_cast<uint32_t>(i + 1u));
            V06_RT_CHECK(!mc.done());
        }
        V06_RT_CHECK(comm.finish(4u).has_value());
        uint32_t done_spins = 0u;
        while (!mc.done()) {
            V06_RT_CHECK(++done_spins < 10000u);
            (void)disp.drain_once();
        }
        V06_RT_CHECK(done_wake);
        V06_RT_CHECK(pump_result.has_value());
        V06_RT_CHECK(ready_wakes == 4u);
        V06_RT_CHECK(sink.committed == 4u);

        V06_RT_CHECK(comm.close().has_value());
        V06_RT_CHECK(wait_state.begin_retire().has_value());
        while (!wait_state.is_retired()) {
            (void)disp.drain_once();
        }
        V06_RT_CHECK(disp.shutdown().has_value());
    }
}

void test_fairness_and_d_m11_busy_budget(Engine& eng) {
    // A. >512 continuous items: verify yield_on() fires and services a queued host event on cq_disp!
    {
        std::atomic<uint32_t> host_ev_seen{0u};
        struct HostCtx {
            std::atomic<uint32_t>* seen;
        } hctx{&host_ev_seen};

        auto cq_r = CompletionQueue::create();
        V06_RT_CHECK(cq_r.has_value());
        CompletionQueue cq = std::move(*cq_r);
        std::atomic<uint32_t> deferred_enqueued{0u};
        CoroCqDispatcher disp;
        V06_RT_CHECK(disp.bind_external(
                         cq.ref(),
                         [](void* ctx) noexcept {
                             static_cast<std::atomic<uint32_t>*>(ctx)->fetch_add(
                                 1u, std::memory_order_release);
                         },
                         &deferred_enqueued,
                         [](void* ctx, const slc_cq_event_t* ev) noexcept {
                             if (ev != nullptr && ev->kind == SLC_CQ_EVENT_USER_NODE &&
                                 ev->user_tag == 0xCAFEu) {
                                 static_cast<HostCtx*>(ctx)->seen->fetch_add(
                                     1u, std::memory_order_release);
                             }
                         },
                         &hctx)
                         .has_value());

        CommitterReadyWaitState wait_state;
        CommitterConfig ccfg{};
        ccfg.total_items = 0u;
        ccfg.max_reorder_window = 600u;
        ccfg.drain_mode = CommitterDrainMode::manual_pull;
        V06_RT_CHECK(wait_state.bind_config(ccfg, disp).has_value());

        struct Sink520 {
            uint64_t count = 0u;
            CommitPullResult operator()(uint64_t, FrameChunk&) noexcept {
                count += 1u;
                return CommitPullResult::ok();
            }
        } sink{};
        auto comm_r = TypedStreamingCommitter<FrameChunk>::create(eng, ccfg, sink);
        V06_RT_CHECK(comm_r.has_value());
        auto comm = std::move(*comm_r);
        V06_RT_CHECK(wait_state.register_done(comm.native_handle(), disp).has_value());

        for (uint64_t i = 0u; i < 520u; ++i) {
            auto ptr = std::make_unique<FrameChunk>(FrameChunk{i, 0u, 16u});
            V06_RT_CHECK(comm.try_submit(i, ptr).has_value());
        }
        V06_RT_CHECK(comm.finish(520u).has_value());

        // Post an unrelated host user event onto the shared CQ before pump starts.
        CqNode host_node{};
        V06_RT_CHECK(slc_cq_post(
                         disp.cq_ref().native_handle(), host_node.raw(), nullptr, 0xCAFEu, SLC_OK) == SLC_OK);

        HostWritableChannel writable{true};
        std::atomic<uint32_t> yields{0u};
        std::atomic<bool> stop_drain{false};
        std::atomic<int> drain_exited{0};
        // M11(1): Release drainer strictly AFTER yield_on(disp) has enqueued onto deferred_head_
        // (signaled via bind_external's optional_host_wake after deferred_head_ push).
        std::thread drainer([&disp, &deferred_enqueued, &stop_drain, &drain_exited]() {
            while (deferred_enqueued.load(std::memory_order_acquire) == 0u &&
                   !stop_drain.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            while (!stop_drain.load(std::memory_order_acquire)) {
                (void)disp.drain_once();
                std::this_thread::yield();
            }
            (void)disp.drain_once();
            drain_exited.store(1, std::memory_order_release);
        });
        Status st = coro::sync_wait_checked(
            eng, pump_stream_egress(eng, comm, disp, wait_state, writable, CancelToken{}, &yields));
        V06_RT_CHECK(st.has_value());
        V06_RT_CHECK(sink.count == 520u);
        V06_RT_CHECK(yields.load(std::memory_order_relaxed) >= 2u);
        V06_RT_CHECK(host_ev_seen.load(std::memory_order_acquire) == 1u);

        V06_RT_CHECK(comm.close().has_value());
        V06_RT_CHECK(wait_state.begin_retire().has_value());
        while (!wait_state.is_retired()) {
            std::this_thread::yield();
        }
        stop_drain.store(true, std::memory_order_release);
        drainer.join();
        V06_RT_CHECK(drain_exited.load(std::memory_order_acquire) == 1);
        V06_RT_CHECK(disp.shutdown().has_value());
        V06_RT_CHECK(cq.close().has_value());
        V06_RT_CHECK(cq.destroy().has_value());
    }

    // B. D-M11 specific regression: BUSY + immediately-writable MUST still hit the 4-batch budget
    //    and yield_on(cq_disp) so an unrelated queued host event is serviced without starvation!
    {
        std::atomic<uint32_t> host_ev_seen{0u};
        struct HostCtx {
            std::atomic<uint32_t>* seen;
        } hctx{&host_ev_seen};

        auto cq_r = CompletionQueue::create();
        V06_RT_CHECK(cq_r.has_value());
        CompletionQueue cq = std::move(*cq_r);
        std::atomic<uint32_t> deferred_enqueued{0u};
        CoroCqDispatcher disp;
        V06_RT_CHECK(disp.bind_external(
                         cq.ref(),
                         [](void* ctx) noexcept {
                             static_cast<std::atomic<uint32_t>*>(ctx)->fetch_add(
                                 1u, std::memory_order_release);
                         },
                         &deferred_enqueued,
                         [](void* ctx, const slc_cq_event_t* ev) noexcept {
                             if (ev != nullptr && ev->kind == SLC_CQ_EVENT_USER_NODE &&
                                 ev->user_tag == 0xBEEFu) {
                                 static_cast<HostCtx*>(ctx)->seen->fetch_add(
                                     1u, std::memory_order_release);
                             }
                         },
                         &hctx)
                         .has_value());

        CommitterReadyWaitState wait_state;
        CommitterConfig ccfg{};
        ccfg.total_items = 0u;
        ccfg.max_reorder_window = 8u;
        ccfg.drain_mode = CommitterDrainMode::manual_pull;
        V06_RT_CHECK(wait_state.bind_config(ccfg, disp).has_value());

        // Sink keeps returning BUSY until host_ev_seen == 1 (which can ONLY happen if pump yields!).
        struct BusyUntilHostEventSink {
            std::atomic<uint32_t>* host_seen;
            uint32_t busy_calls = 0u;
            CommitPullResult operator()(uint64_t, FrameChunk&) noexcept {
                if (host_seen->load(std::memory_order_acquire) == 0u) {
                    busy_calls += 1u;
                    return CommitPullResult::busy();
                }
                return CommitPullResult::ok();
            }
        } sink{&host_ev_seen, 0u};

        auto comm_r = TypedStreamingCommitter<FrameChunk>::create(eng, ccfg, sink);
        V06_RT_CHECK(comm_r.has_value());
        auto comm = std::move(*comm_r);
        V06_RT_CHECK(wait_state.register_done(comm.native_handle(), disp).has_value());

        auto ptr = std::make_unique<FrameChunk>(FrameChunk{0u, 0u, 16u});
        V06_RT_CHECK(comm.try_submit(0u, ptr).has_value());
        V06_RT_CHECK(comm.finish(1u).has_value());

        // Queue host event; writable_flag is TRUE so HostWritableAwaiter completes synchronously!
        CqNode host_node{};
        V06_RT_CHECK(slc_cq_post(
                         disp.cq_ref().native_handle(), host_node.raw(), nullptr, 0xBEEFu, SLC_OK) == SLC_OK);

        HostWritableChannel writable{true};
        std::atomic<uint32_t> yields{0u};
        std::atomic<bool> stop_drain{false};
        std::atomic<int> drain_exited{0};
        // M11(1): Release drainer strictly AFTER yield_on(disp) has enqueued onto deferred_head_
        // (signaled via bind_external's optional_host_wake after deferred_head_ push).
        std::thread drainer([&disp, &deferred_enqueued, &stop_drain, &drain_exited]() {
            while (deferred_enqueued.load(std::memory_order_acquire) == 0u &&
                   !stop_drain.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            while (!stop_drain.load(std::memory_order_acquire)) {
                (void)disp.drain_once();
                std::this_thread::yield();
            }
            (void)disp.drain_once();
            drain_exited.store(1, std::memory_order_release);
        });
        Status st = coro::sync_wait_checked(
            eng, pump_stream_egress(eng, comm, disp, wait_state, writable, CancelToken{}, &yields));
        V06_RT_CHECK(st.has_value());
        V06_RT_CHECK(host_ev_seen.load(std::memory_order_acquire) == 1u);
        V06_RT_CHECK(yields.load(std::memory_order_relaxed) >= 1u);
        V06_RT_CHECK(sink.busy_calls == 4u);

        V06_RT_CHECK(comm.close().has_value());
        V06_RT_CHECK(wait_state.begin_retire().has_value());
        while (!wait_state.is_retired()) {
            std::this_thread::yield();
        }
        stop_drain.store(true, std::memory_order_release);
        drainer.join();
        V06_RT_CHECK(drain_exited.load(std::memory_order_acquire) == 1);
        V06_RT_CHECK(disp.shutdown().has_value());
        V06_RT_CHECK(cq.close().has_value());
        V06_RT_CHECK(cq.destroy().has_value());
    }
}

void test_separate_done_disp_and_retire_guards(Engine& eng) {
    // A. Separate ready_disp != done_disp with dedicated done consumer thread + BUSY backpressure cancel
    {
        CoroCqDispatcher ready_disp;
        CoroCqDispatcher done_disp;
        V06_RT_CHECK(ready_disp.init().has_value());
        V06_RT_CHECK(done_disp.init().has_value());

        CommitterReadyWaitState wait_state;
        CommitterConfig ccfg{};
        ccfg.total_items = 0u;
        ccfg.max_reorder_window = 8u;
        ccfg.drain_mode = CommitterDrainMode::manual_pull;
        V06_RT_CHECK(wait_state.bind_config(ccfg, ready_disp).has_value());

        struct BusySink {
            CommitPullResult operator()(uint64_t, FrameChunk&) noexcept {
                return CommitPullResult::busy();
            }
        } sink{};
        auto comm_r = TypedStreamingCommitter<FrameChunk>::create(eng, ccfg, sink);
        V06_RT_CHECK(comm_r.has_value());
        auto comm = std::move(*comm_r);
        V06_RT_CHECK(wait_state.register_done(comm.native_handle(), done_disp).has_value());

        auto ptr = std::make_unique<FrameChunk>(FrameChunk{0u, 0u, 16u});
        V06_RT_CHECK(comm.try_submit(0u, ptr).has_value());

        std::atomic<bool> stop_done_consumer{false};
        std::atomic<int> done_consumer_exited{0};
        std::thread done_consumer([&done_disp, &stop_done_consumer, &done_consumer_exited]() {
            while (!stop_done_consumer.load(std::memory_order_acquire)) {
                (void)done_disp.drain_once();
                std::this_thread::yield();
            }
            (void)done_disp.drain_once();
            done_consumer_exited.store(1, std::memory_order_release);
        });

        CancelSource ext_cancel{};
        HostWritableChannel writable{false};
        std::atomic<int> canceller_exited{0};
        // M7: Wait deterministically until HostWritableAwaiter has subscribed (which occurs strictly
        // AFTER ext_reg_ and done_reg_ are both registered) instead of sleep_for(15ms).
        std::thread canceller([&ext_cancel, &writable, &canceller_exited]() {
            while (!writable.has_subscriber()) {
                std::this_thread::yield();
            }
            (void)ext_cancel.request_cancel(Error::cancelled);
            canceller_exited.store(1, std::memory_order_release);
        });

        Status st = coro::sync_wait_checked(
            eng, pump_stream_egress(eng, comm, ready_disp, wait_state, writable, ext_cancel.token()),
            ready_disp);
        canceller.join();
        V06_RT_CHECK(canceller_exited.load(std::memory_order_acquire) == 1);
        V06_RT_CHECK(!st && st.error() == Error::cancelled);

        // Close committer (emits COMMITTER_DONE to done_disp), then begin_retire on ready_disp.
        V06_RT_CHECK(comm.close().has_value());
        V06_RT_CHECK(wait_state.begin_retire().has_value());
        // Only drain ready_disp on this thread; done_disp is driven exclusively by done_consumer!
        while (!wait_state.is_retired()) {
            (void)ready_disp.drain_once();
            std::this_thread::yield();
        }

        stop_done_consumer.store(true, std::memory_order_release);
        done_consumer.join();
        V06_RT_CHECK(done_consumer_exited.load(std::memory_order_acquire) == 1);
        V06_RT_CHECK(ready_disp.shutdown().has_value());
        V06_RT_CHECK(done_disp.shutdown().has_value());
    }

    // B. M7: COMMITTER_DONE wins a deterministically suspended wait_committer_ready() across
    //    separate ready_disp != done_disp.
    {
        CoroCqDispatcher ready_disp;
        CoroCqDispatcher done_disp;
        V06_RT_CHECK(ready_disp.init().has_value());
        V06_RT_CHECK(done_disp.init().has_value());

        CommitterReadyWaitState wait_state;
        CommitterConfig ccfg{};
        ccfg.total_items = 0u;
        ccfg.max_reorder_window = 8u;
        ccfg.drain_mode = CommitterDrainMode::manual_pull;
        V06_RT_CHECK(wait_state.bind_config(ccfg, ready_disp).has_value());

        struct UnusedSink {
            CommitPullResult operator()(uint64_t, FrameChunk&) noexcept {
                return CommitPullResult::ok();
            }
        } sink{};
        auto comm_r = TypedStreamingCommitter<FrameChunk>::create(eng, ccfg, sink);
        V06_RT_CHECK(comm_r.has_value());
        auto comm = std::move(*comm_r);
        V06_RT_CHECK(wait_state.register_done(comm.native_handle(), done_disp).has_value());

        std::atomic<bool> stop_done_consumer{false};
        std::atomic<int> done_consumer_exited{0};
        std::thread done_consumer([&done_disp, &stop_done_consumer, &done_consumer_exited]() {
            while (!stop_done_consumer.load(std::memory_order_acquire)) {
                (void)done_disp.drain_once();
                std::this_thread::yield();
            }
            (void)done_disp.drain_once();
            done_consumer_exited.store(1, std::memory_order_release);
        });

        CancelSource ext_cancel{};
        Expected<CommitterWakeResult, Error> wake_res = Unexpected<Error>(Error::internal);
        auto make_waiter = [&]() -> ManualCoro {
            wake_res = co_await coro::wait_committer_ready(ready_disp, wait_state, ext_cancel.token());
        };
        ManualCoro mc = make_waiter();
        mc.resume(); // Deterministically suspended in wait_committer_ready!
        V06_RT_CHECK(!mc.done());

        // Trigger COMMITTER_DONE on done_disp; done_consumer dispatches on_done_dispatch -> wakes mc!
        V06_RT_CHECK(comm.finish(0u).has_value());
        uint32_t spins = 0u;
        while (!mc.done()) {
            V06_RT_CHECK(++spins < 100000u);
            (void)ready_disp.drain_once();
            std::this_thread::yield();
        }
        V06_RT_CHECK(wake_res.has_value() && wake_res->is_done && wake_res->done_status.has_value());

        V06_RT_CHECK(comm.close().has_value());
        V06_RT_CHECK(wait_state.begin_retire().has_value());
        while (!wait_state.is_retired()) {
            (void)ready_disp.drain_once();
            std::this_thread::yield();
        }

        stop_done_consumer.store(true, std::memory_order_release);
        done_consumer.join();
        V06_RT_CHECK(done_consumer_exited.load(std::memory_order_acquire) == 1);
        V06_RT_CHECK(ready_disp.shutdown().has_value());
        V06_RT_CHECK(done_disp.shutdown().has_value());
    }
}

// B4: Positive regression for HostWritableAwaiter: suspend on BUSY + !writable,
// wake solely via cross-thread writable.set_writable(true), complete stream, and retire cleanly.
void test_host_writable_async_wakeup(Engine& eng) {
    CoroCqDispatcher disp;
    V06_RT_CHECK(disp.init().has_value());

    CommitterReadyWaitState wait_state;
    CommitterConfig ccfg{};
    ccfg.total_items = 0u;
    ccfg.max_reorder_window = 8u;
    ccfg.drain_mode = CommitterDrainMode::manual_pull;
    V06_RT_CHECK(wait_state.bind_config(ccfg, disp).has_value());

    HostWritableChannel writable{false};
    struct BackpressureSink {
        HostWritableChannel* ch;
        uint32_t busy_count = 0u;
        uint32_t ok_count = 0u;
        CommitPullResult operator()(uint64_t, FrameChunk&) noexcept {
            if (!ch->is_writable()) {
                busy_count += 1u;
                return CommitPullResult::busy();
            }
            ok_count += 1u;
            return CommitPullResult::ok();
        }
    } sink{&writable, 0u, 0u};

    auto comm_r = TypedStreamingCommitter<FrameChunk>::create(eng, ccfg, sink);
    V06_RT_CHECK(comm_r.has_value());
    auto comm = std::move(*comm_r);
    V06_RT_CHECK(wait_state.register_done(comm.native_handle(), disp).has_value());

    auto ptr = std::make_unique<FrameChunk>(FrameChunk{0u, 0u, 16u});
    V06_RT_CHECK(comm.try_submit(0u, ptr).has_value());
    V06_RT_CHECK(comm.finish(1u).has_value());

    std::atomic<int> notifier_exited{0};
    std::thread notifier([&writable, &notifier_exited]() {
        while (!writable.has_subscriber()) {
            std::this_thread::yield();
        }
        writable.set_writable(true);
        notifier_exited.store(1, std::memory_order_release);
    });

    Status st = coro::sync_wait_checked(
        eng, pump_stream_egress(eng, comm, disp, wait_state, writable, CancelToken{}), disp);
    notifier.join();
    V06_RT_CHECK(notifier_exited.load(std::memory_order_acquire) == 1);
    V06_RT_CHECK(st.has_value());
    V06_RT_CHECK(sink.busy_count >= 1u && sink.ok_count == 1u);

    V06_RT_CHECK(comm.close().has_value());
    V06_RT_CHECK(wait_state.begin_retire().has_value());
    while (!wait_state.is_retired()) {
        (void)disp.drain_once();
    }
    V06_RT_CHECK(disp.shutdown().has_value());
}

// B3: Regression for shared CQ where a host USER_NODE carries the exact same user_ctx address
// as the persistent READY record (&ready_rec_). Dispatcher MUST forward the USER_NODE to
// external_event_fn_ while keeping ready_rec_ persistently registered for real COMMITTER_READY!
void test_shared_cq_user_node_colliding_with_ready_ctx(Engine& eng) {
    std::atomic<uint32_t> host_collision_seen{0u};
    auto cq_r = CompletionQueue::create();
    V06_RT_CHECK(cq_r.has_value());
    CompletionQueue cq = std::move(*cq_r);

    CoroCqDispatcher disp;
    V06_RT_CHECK(disp.bind_external(
                     cq.ref(), nullptr, nullptr,
                     [](void* ctx, const slc_cq_event_t* ev) noexcept {
                         if (ev != nullptr && ev->kind == SLC_CQ_EVENT_USER_NODE &&
                             ev->user_tag == 0x5555u) {
                             static_cast<std::atomic<uint32_t>*>(ctx)->fetch_add(
                                 1u, std::memory_order_release);
                         }
                     },
                     &host_collision_seen)
                     .has_value());

    CommitterReadyWaitState wait_state;
    CommitterConfig ccfg{};
    ccfg.total_items = 0u;
    ccfg.max_reorder_window = 8u;
    ccfg.drain_mode = CommitterDrainMode::manual_pull;
    V06_RT_CHECK(wait_state.bind_config(ccfg, disp, 0x5555u).has_value());
    void* const ready_ctx_addr = ccfg.ready_user_ctx;
    V06_RT_CHECK(ready_ctx_addr != nullptr);

    struct SimpleSink {
        uint32_t count = 0u;
        CommitPullResult operator()(uint64_t, FrameChunk&) noexcept {
            count += 1u;
            return CommitPullResult::ok();
        }
    } sink{};
    auto comm_r = TypedStreamingCommitter<FrameChunk>::create(eng, ccfg, sink);
    V06_RT_CHECK(comm_r.has_value());
    auto comm = std::move(*comm_r);
    V06_RT_CHECK(wait_state.register_done(comm.native_handle(), disp).has_value());

    // Start a suspended wait_committer_ready BEFORE posting the colliding host USER_NODE so we
    // prove BOTH: (1) external_event_fn_ receives the USER_NODE, AND (2) wait_committer_ready is
    // NOT spuriously woken by the USER_NODE, while remaining armed for real COMMITTER_READY!
    uint32_t ready_wakes = 0u;
    bool done_wake = false;
    Status pump_res = Status::ok();
    auto make_pump = [&]() -> ManualCoro {
        for (;;) {
            CommitterDrainResult dr = comm.drain_ready(8u);
            if (!dr.status) {
                pump_res = dr.status;
                co_return;
            }
            auto wr = co_await coro::wait_committer_ready(disp, wait_state);
            if (!wr) {
                pump_res = wr.error();
                co_return;
            }
            if (wr->is_done) {
                done_wake = true;
                pump_res = wr->done_status;
                co_return;
            }
            ready_wakes += 1u;
        }
    };
    ManualCoro mc = make_pump();
    mc.resume();
    V06_RT_CHECK(!mc.done());

    // Post a host USER_NODE with user_ctx == ready_ctx_addr AND user_tag == 0x5555u
    // (same ctx, same tag, wrong event kind) to independently verify kind discrimination.
    CqNode host_node{};
    V06_RT_CHECK(slc_cq_post(
                     cq.native_handle(), host_node.raw(), ready_ctx_addr, 0x5555u, SLC_OK) == SLC_OK);
    (void)disp.drain_once();
    V06_RT_CHECK(host_collision_seen.load(std::memory_order_acquire) == 1u);
    V06_RT_CHECK(ready_wakes == 0u && !mc.done());
    // R2-m4: Drain a second time with no new submissions to prove no delayed spurious wake.
    (void)disp.drain_once();
    V06_RT_CHECK(ready_wakes == 0u && !mc.done());

    // Persistent READY record MUST still be intact and wake the suspended pump!
    auto ptr = std::make_unique<FrameChunk>(FrameChunk{0u, 0u, 16u});
    V06_RT_CHECK(comm.try_submit(0u, ptr).has_value());
    uint32_t spins = 0u;
    while (sink.count == 0u) {
        V06_RT_CHECK(++spins < 10000u);
        (void)disp.drain_once();
    }
    V06_RT_CHECK(ready_wakes == 1u && !mc.done());

    V06_RT_CHECK(comm.finish(1u).has_value());
    spins = 0u;
    while (!mc.done()) {
        V06_RT_CHECK(++spins < 10000u);
        (void)disp.drain_once();
    }
    V06_RT_CHECK(done_wake && pump_res.has_value() && sink.count == 1u);

    V06_RT_CHECK(comm.close().has_value());
    V06_RT_CHECK(wait_state.begin_retire().has_value());
    while (!wait_state.is_retired()) {
        (void)disp.drain_once();
    }
    V06_RT_CHECK(disp.shutdown().has_value());
    V06_RT_CHECK(cq.close().has_value());
    V06_RT_CHECK(cq.destroy().has_value());
}

// R2-B1: On a shared CQ, if a second committer B is created from a copied CommitterConfig
// (reusing A's ready_user_ctx pointer) with its own ready_node and distinct ready_user_tag,
// B's COMMITTER_READY event MUST NOT be swallowed by A's persistent READY record; it must be
// forwarded to external_event_fn_, while A's own COMMITTER_READY still wakes A!
void test_shared_cq_copied_cfg_second_committer_ready_demux(Engine& eng) {
    auto cq_r = CompletionQueue::create();
    V06_RT_CHECK(cq_r.has_value());
    CompletionQueue cq = std::move(*cq_r);

    constexpr uint64_t kTagA = 0xAAA1u;
    constexpr uint64_t kTagB = 0xBBB2u;

    struct ExtDemuxCtx {
        void* expected_ctx = nullptr;
        uint64_t expected_tag = 0u;
        std::atomic<uint32_t> b_ready_seen{0u};
    } ext_ctx{};
    ext_ctx.expected_tag = kTagB;

    auto ext_fn = [](void* ctx, const slc_cq_event_t* ev) noexcept {
        auto* c = static_cast<ExtDemuxCtx*>(ctx);
        if (ev != nullptr &&
            ev->kind == SLC_CQ_EVENT_COMMITTER_READY &&
            ev->user_ctx == c->expected_ctx &&
            ev->user_tag == c->expected_tag) {
            c->b_ready_seen.fetch_add(1u, std::memory_order_release);
        }
    };

    CoroCqDispatcher disp;
    V06_RT_CHECK(disp.bind_external(cq.ref(), nullptr, nullptr, ext_fn, &ext_ctx).has_value());

    CommitterReadyWaitState wait_state_a;
    CommitterConfig cfg_a{};
    cfg_a.total_items = 0u;
    cfg_a.max_reorder_window = 8u;
    cfg_a.drain_mode = CommitterDrainMode::manual_pull;
    V06_RT_CHECK(wait_state_a.bind_config(cfg_a, disp, kTagA).has_value());
    ext_ctx.expected_ctx = cfg_a.ready_user_ctx;

    struct CountSink {
        uint64_t count = 0u;
        CommitPullResult operator()(uint64_t, FrameChunk&) noexcept {
            count += 1u;
            return CommitPullResult::ok();
        }
    } sink_a{}, sink_b{};

    auto comm_a_r = TypedStreamingCommitter<FrameChunk>::create(eng, cfg_a, sink_a);
    V06_RT_CHECK(comm_a_r.has_value());
    auto comm_a = std::move(*comm_a_r);
    V06_RT_CHECK(wait_state_a.register_done(comm_a.native_handle(), disp).has_value());

    // Copy cfg_a -> cfg_b (keeps ready_user_ctx == &wait_state_a.ready_rec_!), swap ready_node & tag.
    CqNode node_b{};
    CommitterConfig cfg_b = cfg_a;
    cfg_b.ready_node = node_b.raw();
    cfg_b.ready_user_tag = kTagB;
    auto comm_b_r = TypedStreamingCommitter<FrameChunk>::create(eng, cfg_b, sink_b);
    V06_RT_CHECK(comm_b_r.has_value());
    auto comm_b = std::move(*comm_b_r);

    uint32_t a_ready_wakes = 0u;
    bool a_done_wake = false;
    Status a_res = Status::ok();
    auto make_pump_a = [&]() -> ManualCoro {
        for (;;) {
            CommitterDrainResult dr = comm_a.drain_ready(8u);
            if (!dr.status) {
                a_res = dr.status;
                co_return;
            }
            auto wr = co_await coro::wait_committer_ready(disp, wait_state_a);
            if (!wr) {
                a_res = wr.error();
                co_return;
            }
            if (wr->is_done) {
                a_done_wake = true;
                a_res = wr->done_status;
                co_return;
            }
            a_ready_wakes += 1u;
        }
    };
    ManualCoro mc = make_pump_a();
    mc.resume();
    V06_RT_CHECK(!mc.done());

    // Submit item 0 to committer B ONLY; B's COMMITTER_READY must route to external_event_fn_!
    auto ptr_b = std::make_unique<FrameChunk>(FrameChunk{0u, 0u, 16u});
    V06_RT_CHECK(comm_b.try_submit(0u, ptr_b).has_value());
    (void)disp.drain_once();
    (void)disp.drain_once();
    V06_RT_CHECK(ext_ctx.b_ready_seen.load(std::memory_order_acquire) == 1u);
    V06_RT_CHECK(a_ready_wakes == 0u && !mc.done() && sink_a.count == 0u);

    // Now submit item 0 to committer A; A's own COMMITTER_READY (tag kTagA) MUST still wake A!
    auto ptr_a = std::make_unique<FrameChunk>(FrameChunk{0u, 0u, 16u});
    V06_RT_CHECK(comm_a.try_submit(0u, ptr_a).has_value());
    uint32_t spins = 0u;
    while (sink_a.count == 0u) {
        V06_RT_CHECK(++spins < 10000u);
        (void)disp.drain_once();
    }
    V06_RT_CHECK(a_ready_wakes == 1u && !mc.done());

    // Cleanly drain & close B, then finish & close A.
    CommitterDrainResult dr_b = comm_b.drain_ready(8u);
    V06_RT_CHECK(dr_b.status.has_value() && dr_b.drained == 1u && sink_b.count == 1u);
    V06_RT_CHECK(comm_b.finish(1u).has_value());
    V06_RT_CHECK(comm_b.close().has_value());

    V06_RT_CHECK(comm_a.finish(1u).has_value());
    spins = 0u;
    while (!mc.done()) {
        V06_RT_CHECK(++spins < 10000u);
        (void)disp.drain_once();
    }
    V06_RT_CHECK(a_done_wake && a_res.has_value() && sink_a.count == 1u);

    V06_RT_CHECK(comm_a.close().has_value());
    V06_RT_CHECK(wait_state_a.begin_retire().has_value());
    while (!wait_state_a.is_retired()) {
        (void)disp.drain_once();
    }
    V06_RT_CHECK(disp.shutdown().has_value());
    V06_RT_CHECK(cq.close().has_value());
    V06_RT_CHECK(cq.destroy().has_value());
}

// R2-M2: Dual-cancel competition with two distinct reasons (ext_cancel=timeout vs done_token=cancelled)
// verifying HostWritableAwaiter::await_suspend routes all registration failures through on_winner()
// without overwriting an already-claimed winner's reason.
void test_host_writable_dual_cancel_reason_race(Engine& eng) {
    for (int iter = 0; iter < 64; ++iter) {
        HostWritableChannel ch{};
        ch.set_writable(false);
        CancelSource ext_src{};
        CancelSource done_src{};
        std::atomic<bool> start_go{false};
        std::atomic<bool> thread_exited{false};

        std::thread racer([&]() {
            while (!start_go.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            if ((iter & 1) == 0) {
                (void)ext_src.request_cancel(Error::timeout);
                (void)done_src.request_cancel(Error::cancelled);
            } else {
                (void)done_src.request_cancel(Error::cancelled);
                (void)ext_src.request_cancel(Error::timeout);
            }
            thread_exited.store(true, std::memory_order_release);
        });

        auto coro_fn = [&]() -> StatusTask {
            start_go.store(true, std::memory_order_release);
            Status st = co_await HostWritableAwaiter(&eng, &ch, ext_src.token(), done_src.token());
            co_return st;
        };
        Status st = coro::sync_wait_checked(eng, coro_fn());
        while (!thread_exited.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
        racer.join();
        V06_RT_CHECK(!st && (st.error() == Error::timeout || st.error() == Error::cancelled));
    }

    // F2 (R3-MAJOR): Deterministic interleaving via after_ext_reg_hook_:
    // After ext_reg_ registers cleanly, ext_src wins with Error::timeout and done_src is
    // pre-cancelled with Error::cancelled so done_reg_.try_register() takes its failure branch.
    // The earlier winner (Error::timeout) MUST be preserved and the coroutine MUST resume once.
    {
        HostWritableChannel ch{};
        ch.set_writable(false);
        CancelSource ext_src{};
        CancelSource done_src{};
        struct HookCtx {
            CancelSource* ext_src = nullptr;
            CancelSource* done_src = nullptr;
            uint32_t hook_calls = 0u;
        } hctx{&ext_src, &done_src, 0u};

        auto hook = [](void* raw) noexcept {
            auto* c = static_cast<HookCtx*>(raw);
            c->hook_calls += 1u;
            (void)c->ext_src->request_cancel(Error::timeout);
            (void)c->done_src->request_cancel(Error::cancelled);
        };

        std::atomic<uint32_t> resume_count{0u};
        auto det_coro = [&]() -> StatusTask {
            Status st = co_await HostWritableAwaiter(
                &eng, &ch, ext_src.token(), done_src.token(), hook, &hctx);
            resume_count.fetch_add(1u, std::memory_order_acq_rel);
            co_return st;
        };
        Status det_st = coro::sync_wait_checked(eng, det_coro());
        V06_RT_CHECK(hctx.hook_calls == 1u);
        V06_RT_CHECK(resume_count.load(std::memory_order_acquire) == 1u);
        V06_RT_CHECK(!det_st && det_st.error() == Error::timeout);
    }
}

void test_retire_failed_latch_pre_engine() {
#if !defined(_WIN32)
    // Run in a clean pre-Engine child process so the intentionally unretired wait_state
    // (after premature ready_cq close) can verify kRetireFailed latching and _exit(0) cleanly.
    const pid_t pid = ::fork();
    V06_RT_CHECK(pid >= 0);
    if (pid == 0) {
        auto cq_r = CompletionQueue::create();
        if (!cq_r) {
            ::_exit(11);
        }
        CompletionQueue cq = std::move(*cq_r);
        CoroCqDispatcher disp;
        if (!disp.bind_external(cq.ref())) {
            ::_exit(12);
        }
        CommitterReadyWaitState wait_state;
        CommitterConfig ccfg{};
        ccfg.total_items = 0u;
        ccfg.max_reorder_window = 4u;
        ccfg.drain_mode = CommitterDrainMode::manual_pull;
        if (!wait_state.bind_config(ccfg, disp)) {
            ::_exit(13);
        }
        // Prematurely close ready_cq BEFORE begin_retire()!
        if (!cq.close()) {
            ::_exit(14);
        }
        const Status r1 = wait_state.begin_retire();
        if (r1.has_value()) {
            ::_exit(15);
        }
        // R3-m1 + M11(2): Repeated begin_retire() MUST re-report the latched failure, never Status::ok(),
        // and wait_committer_ready MUST immediately reject with Error::busy (proving retire_state_
        // latched in kRetireFailed rather than reverting to kRetireIdle)!
        const Status r2 = wait_state.begin_retire();
        if (r2.has_value() || r2.error() != r1.error()) {
            ::_exit(16);
        }
        if (wait_state.is_retired()) {
            ::_exit(17);
        }
        Expected<CommitterWakeResult, Error> probe_res = CommitterWakeResult{};
        auto probe_wait = [&]() -> ManualCoro {
            probe_res = co_await coro::wait_committer_ready(disp, wait_state);
        };
        ManualCoro pmc = probe_wait();
        pmc.resume();
        if (!pmc.done() || probe_res.has_value() || probe_res.error() != Error::busy) {
            ::_exit(18);
        }
        ::_exit(0);
    }
    int status = 0;
    V06_RT_CHECK(::waitpid(pid, &status, 0) == pid);
    V06_RT_CHECK(WIFEXITED(status) && WEXITSTATUS(status) == 0);
#endif
}

void test_active_awaiter_blocks_begin_retire(Engine& eng) {
    CoroCqDispatcher disp;
    V06_RT_CHECK(disp.init().has_value());

    CommitterReadyWaitState wait_state;
    CommitterConfig ccfg{};
    ccfg.total_items = 0u;
    ccfg.max_reorder_window = 4u;
    ccfg.drain_mode = CommitterDrainMode::manual_pull;
    V06_RT_CHECK(wait_state.bind_config(ccfg, disp).has_value());

    struct DummySink {
        CommitPullResult operator()(uint64_t, FrameChunk&) noexcept {
            return CommitPullResult::ok();
        }
    } sink{};
    auto comm_r = TypedStreamingCommitter<FrameChunk>::create(eng, ccfg, sink);
    V06_RT_CHECK(comm_r.has_value());
    auto comm = std::move(*comm_r);
    V06_RT_CHECK(wait_state.register_done(comm.native_handle(), disp).has_value());

    CancelSource csrc{};
    Expected<CommitterWakeResult, Error> waiter_res = CommitterWakeResult{};
    auto make_waiter = [&]() -> ManualCoro {
        waiter_res = co_await coro::wait_committer_ready(disp, wait_state, csrc.token());
    };

    // M7: Drive ManualCoro synchronously on this thread so await_suspend() has deterministically
    // pinned state_ and registered csrc before we check begin_retire() (0 sleep_for!).
    ManualCoro mc = make_waiter();
    mc.resume();
    V06_RT_CHECK(!mc.done());

    // While awaiter is suspended in wait_committer_ready, begin_retire() MUST return Error::busy!
    {
        Status br = wait_state.begin_retire();
        V06_RT_CHECK(!br && br.error() == Error::busy);
    }

    // Cancel the waiter; it is now queued in deferred_head_ of disp, NOT yet resumed!
    V06_RT_CHECK(csrc.request_cancel(Error::cancelled));
    // While queued in deferred_head_ before drain_once(), begin_retire() MUST still return Error::busy!
    {
        Status br2 = wait_state.begin_retire();
        V06_RT_CHECK(!br2 && br2.error() == Error::busy);
    }

    // Drain disp so waiter resumes, unregisters cancel, releases state_ pin, and finishes!
    uint32_t drain_spins = 0u;
    while (!mc.done()) {
        V06_RT_CHECK(++drain_spins < 10000u);
        (void)disp.drain_once();
    }
    V06_RT_CHECK(!waiter_res && waiter_res.error() == Error::cancelled);

    // Now comm.close() + begin_retire() succeeds cleanly!
    V06_RT_CHECK(comm.close().has_value());
    V06_RT_CHECK(wait_state.begin_retire().has_value());
    while (!wait_state.is_retired()) {
        (void)disp.drain_once();
    }
    V06_RT_CHECK(disp.shutdown().has_value());
}

void test_sync_wait_checked_and_throwing(Engine& eng1) {
    EngineConfig ecfg{};
    ecfg.compute_threads = 1u;
    auto eng2_r = Engine::create(ecfg);
    V06_RT_CHECK(eng2_r.has_value());
    Engine eng2 = std::move(*eng2_r);

    // 1. Main thread: both Task and ThrowingTask succeed
    auto make_ok_task = []() -> StatusTask { co_return Status::ok(); };
    auto make_ok_throwing = []() -> ThrowingTask<int> { co_return 42; };
    V06_RT_CHECK(coro::sync_wait_checked(eng1, make_ok_task()).has_value());
    V06_RT_CHECK(coro::sync_wait_checked(eng1, make_ok_throwing()) == 42);

    // 2. Foreign engine worker (eng2 worker calling sync_wait_checked(eng1, ...)):
    //    MUST be intercepted by slc_thread_context_flags() -> Error::would_deadlock!
    std::atomic<int> task_blocked{0};
    std::atomic<int> throwing_blocked{0};
    std::atomic<int> worker_exited{0};
    TaskNode tnode{};
    InPlaceTaskStorage<128u> tslot{};
    V06_RT_CHECK(eng2.post_node(
                     tnode, tslot, Priority::p1_compute, LaneClass::fast,
                     [&eng1, &task_blocked, &throwing_blocked, &worker_exited]() noexcept {
                         auto t1 = []() -> StatusTask { co_return Status::ok(); };
                         Status st = coro::sync_wait_checked(eng1, t1());
                         if (!st && st.error() == Error::would_deadlock) {
                             task_blocked.store(1, std::memory_order_release);
                         }
                         try {
                             auto t2 = []() -> ThrowingTask<int> { co_return 7; };
                             (void)coro::sync_wait_checked(eng1, t2());
                         } catch (const SluiceError& e) {
                             if (e.error() == Error::would_deadlock) {
                                 throwing_blocked.store(1, std::memory_order_release);
                             }
                         } catch (...) {
                         }
                         worker_exited.store(1, std::memory_order_release);
                     })
                     .has_value());

    while (worker_exited.load(std::memory_order_acquire) == 0) {
        std::this_thread::yield();
    }
    while (!tslot.is_retired()) {
        std::this_thread::yield();
    }
    V06_RT_CHECK(task_blocked.load(std::memory_order_acquire) == 1);
    V06_RT_CHECK(throwing_blocked.load(std::memory_order_acquire) == 1);

    V06_RT_CHECK(eng2.close().has_value());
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

    test_retire_failed_latch_pre_engine();

    const int interpose = sluice_test_alloc_interpose_active();
    if (require_measured && interpose == 0) {
        std::fprintf(stderr,
                     "ERROR: test_v06_cxx_runtime requires active alloc interposer "
                     "(--require-measured / SLUICE_TEST_REQUIRE_MEASURED=1), but alloc_interpose=0\n");
        return 1;
    }

    EngineConfig ecfg{};
    ecfg.compute_threads = 4u;
    auto eng_r = Engine::create(ecfg);
    V06_RT_CHECK(eng_r.has_value());
    Engine eng = std::move(*eng_r);

    test_cross_dso_zero_alloc(eng, interpose);
    test_65_items_empty_and_delayed_finish(eng);
    test_fairness_and_d_m11_busy_budget(eng);
    test_separate_done_disp_and_retire_guards(eng);
    test_host_writable_async_wakeup(eng);
    test_host_writable_dual_cancel_reason_race(eng);
    test_shared_cq_user_node_colliding_with_ready_ctx(eng);
    test_shared_cq_copied_cfg_second_committer_ready_demux(eng);
    test_active_awaiter_blocks_begin_retire(eng);
    test_sync_wait_checked_and_throwing(eng);

    V06_RT_CHECK(eng.close().has_value());
    std::printf("test_v06_cxx_runtime passed! (alloc_interpose=%d, zero_alloc=%s)\n",
                interpose, interpose ? "MEASURED" : "UNMEASURED");
    return 0;
}
