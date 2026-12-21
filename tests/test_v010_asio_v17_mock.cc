// v0.10.0 offline mock verification suite for sluice::asio SLUICE_1.6 / SLUICE_1.7 wrappers.
// Covers:
//   - SLUICE_1.7 cq_stats(const basic_cq_asio_bridge<Ex>&) on both op_dispatch and batch_wait bridges
//   - Proof that cq_stats() does NOT set BridgeState::kExposedBit:
//       (a) direct !test_native_cq_exposed() check when SLUICE_ENABLE_TEST_HOOKS is defined
//       (b) behavioral proof: non-finalizing async_close_and_quiesce() succeeds (does NOT return BUSY)
//           after cq_stats(), unlike native_cq()/cq_ref()
//   - SLUICE_1.7 engine_latency() (EngineRef, const cxx::Engine&, legacy sluice::Engine&, deleted rvalues, null handle)
//   - SLUICE_1.6 set_trace_mask(), get_trace_mask(), drain_trace() (cxx + legacy overloads, deleted rvalues, null handle)
//   - End-to-end TraceRing emission + drain via asio wrappers and Engine::latency() sampling

#include <sluice/asio.hpp>
#include <sluice/cxx.hpp>
#include <sluice/sluice.hpp>

#include <asio/io_context.hpp>

#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <system_error>
#include <thread>
#include <type_traits>
#include <utility>

#define V17_CHECK(cond)                                                               \
    do {                                                                              \
        if (!(cond)) {                                                                \
            std::fprintf(stderr, "test_v010_asio_v17_mock FAILED at %d: %s\n",        \
                         __LINE__, #cond);                                            \
            std::abort();                                                             \
        }                                                                             \
    } while (0)

namespace {

using namespace std::chrono_literals;
namespace sa = sluice::asio;
namespace sc = sluice::cxx;

// Helper to verify deleted rvalue overloads without triggering instantiation errors.
template <typename F, typename... Args>
struct IsInvocableTest {
    template <typename U, typename... As>
    static auto test(int) -> decltype(std::declval<U>()(std::declval<As>()...), std::true_type{});
    template <typename...>
    static std::false_type test(...);
    static constexpr bool value = decltype(test<F, Args...>(0))::value;
};

struct SetTraceMaskCxx {
    template <typename E>
    auto operator()(E&& e, sc::TraceMask m) const
        -> decltype(sa::set_trace_mask(std::forward<E>(e), m));
};
struct GetTraceMaskCxx {
    template <typename E>
    auto operator()(E&& e, sc::TraceMask& m) const
        -> decltype(sa::get_trace_mask(std::forward<E>(e), m));
};
struct DrainTraceCxx {
    template <typename E>
    auto operator()(E&& e, sc::Span<slc_trace_event_t> sp, sc::TraceDrainResult& dr) const
        -> decltype(sa::drain_trace(std::forward<E>(e), sp, dr));
};
#if defined(SLC_ABI_VERSION_1_7)
struct EngineLatencyCxx {
    template <typename E>
    auto operator()(E&& e, sc::EngineLatency& lat) const
        -> decltype(sa::engine_latency(std::forward<E>(e), lat));
};
#endif

static_assert(IsInvocableTest<SetTraceMaskCxx, sc::Engine&, sc::TraceMask>::value);
static_assert(IsInvocableTest<SetTraceMaskCxx, const sc::Engine&, sc::TraceMask>::value);
static_assert(IsInvocableTest<SetTraceMaskCxx, sc::EngineRef, sc::TraceMask>::value);
static_assert(!IsInvocableTest<SetTraceMaskCxx, sc::Engine&&, sc::TraceMask>::value);
static_assert(!IsInvocableTest<SetTraceMaskCxx, const sc::Engine&&, sc::TraceMask>::value);

static_assert(IsInvocableTest<GetTraceMaskCxx, const sc::Engine&, sc::TraceMask&>::value);
static_assert(IsInvocableTest<GetTraceMaskCxx, sc::EngineRef, sc::TraceMask&>::value);
static_assert(!IsInvocableTest<GetTraceMaskCxx, const sc::Engine&&, sc::TraceMask&>::value);

static_assert(IsInvocableTest<DrainTraceCxx, sc::Engine&, sc::Span<slc_trace_event_t>, sc::TraceDrainResult&>::value);
static_assert(IsInvocableTest<DrainTraceCxx, sc::EngineRef, sc::Span<slc_trace_event_t>, sc::TraceDrainResult&>::value);
static_assert(!IsInvocableTest<DrainTraceCxx, sc::Engine&&, sc::Span<slc_trace_event_t>, sc::TraceDrainResult&>::value);

#if defined(SLC_ABI_VERSION_1_7)
static_assert(IsInvocableTest<EngineLatencyCxx, const sc::Engine&, sc::EngineLatency&>::value);
static_assert(IsInvocableTest<EngineLatencyCxx, sc::EngineRef, sc::EngineLatency&>::value);
static_assert(!IsInvocableTest<EngineLatencyCxx, const sc::Engine&&, sc::EngineLatency&>::value);
#endif

template <typename BridgeT>
static std::error_code close_and_quiesce(BridgeT& br, ::asio::io_context& ioc) {
    std::atomic<bool> done{false};
    std::error_code ec{};
    br.async_close_and_quiesce([&](std::error_code e) {
        ec = e;
        done.store(true, std::memory_order_release);
    });
    for (int i = 0; i < 500 && !done.load(std::memory_order_acquire); ++i) {
        ioc.restart();
        ioc.poll();
        if (!done.load(std::memory_order_acquire)) {
            std::this_thread::sleep_for(1ms);
        }
    }
    V17_CHECK(done.load(std::memory_order_acquire));
    return ec;
}

template <typename BridgeT>
static void shutdown_bridge(BridgeT& br, ::asio::io_context& ioc) {
    std::atomic<bool> done{false};
    std::error_code ec{};
    br.async_shutdown([&](std::error_code e) {
        ec = e;
        done.store(true, std::memory_order_release);
    });
    for (int i = 0; i < 500 && !done.load(std::memory_order_acquire); ++i) {
        ioc.restart();
        ioc.poll();
        if (!done.load(std::memory_order_acquire)) {
            std::this_thread::sleep_for(1ms);
        }
    }
    V17_CHECK(done.load(std::memory_order_acquire));
    V17_CHECK(!ec);
}

static void test_cq_stats_non_exposing() {
    ::asio::io_context ioc;

    // 1. Moved-from / empty bridge returns invalid_arg.
    {
        sa::CqAsioBridge empty{};
        auto st = sa::cq_stats(empty);
        V17_CHECK(!st.has_value());
        V17_CHECK(st.error() == sc::Error::invalid_arg);
    }

    // 2. batch_wait bridge: cq_stats() reads live counters WITHOUT setting kExposedBit.
    {
        sa::CqBridgeConfig bcfg{};
        bcfg.mode = sa::CqBridgeMode::batch_wait;
        auto br_r = sa::make_cq_bridge(ioc, bcfg);
        V17_CHECK(br_r.has_value());
        auto& br = *br_r;

        auto st1 = sa::cq_stats(br);
        V17_CHECK(st1.has_value());
        V17_CHECK(st1->abi_version == SLC_CQ_STATS_ABI_VERSION);
        V17_CHECK(!st1->closed);
        V17_CHECK(st1->dropped_events == 0u);
#if defined(SLUICE_ENABLE_TEST_HOOKS)
        V17_CHECK(!br.test_native_cq_exposed());
#endif

        // Non-finalizing close MUST succeed when only cq_stats() was called (proves
        // kExposedBit was NOT set; native_cq()/cq_ref() would cause close-lockout BUSY).
        const std::error_code close_ec = close_and_quiesce(br, ioc);
        V17_CHECK(!close_ec);
#if defined(SLUICE_ENABLE_TEST_HOOKS)
        V17_CHECK(!br.test_native_cq_exposed());
#endif

        // Query after close (before finalize_destroy): reports closed == true.
        auto st2 = sa::cq_stats(br);
        V17_CHECK(st2.has_value());
        V17_CHECK(st2->closed);

        // Finalize destroy; cq_stats() afterward MUST reject destroyed state safely.
        V17_CHECK(br.finalize_destroy().has_value());
        auto st3 = sa::cq_stats(br);
        V17_CHECK(!st3.has_value());
        V17_CHECK(st3.error() == sc::Error::invalid_arg);
    }

    // 3. op_dispatch bridge: cq_stats() works even though native_cq() returns nullptr.
    {
        sa::CqBridgeConfig ocfg{};
        ocfg.mode = sa::CqBridgeMode::op_dispatch;
        auto br_r = sa::make_cq_bridge(ioc, ocfg);
        V17_CHECK(br_r.has_value());
        auto& br = *br_r;

        auto st = sa::cq_stats(br);
        V17_CHECK(st.has_value());
        V17_CHECK(!st->closed);
        V17_CHECK(st->dropped_events == 0u);
#if defined(SLUICE_ENABLE_TEST_HOOKS)
        V17_CHECK(!br.test_native_cq_exposed());
#endif

        // Drive an async_acquire_ex through the op_dispatch bridge to see posted/popped > 0.
        sc::EngineConfig ecfg{};
        ecfg.compute_threads = 2u;
        auto eng_r = sc::Engine::create(ecfg);
        V17_CHECK(eng_r.has_value());
        auto gate_r = sc::ByteGate::create(*eng_r, 1024, 256);
        V17_CHECK(gate_r.has_value());

        std::atomic<bool> acquired{false};
        sa::AcquireExOptions aopts{};
        sa::async_acquire_ex(
            *gate_r, br, sc::LaneClass::fast, 64, aopts,
            [&](std::error_code ec, sc::Lease lease) {
                V17_CHECK(!ec);
                V17_CHECK(lease.valid());
                (void)lease.reset();
                acquired.store(true, std::memory_order_release);
            });
        for (int i = 0; i < 500 && !acquired.load(std::memory_order_acquire); ++i) {
            ioc.restart();
            ioc.poll();
            if (!acquired.load(std::memory_order_acquire)) {
                std::this_thread::sleep_for(1ms);
            }
        }
        V17_CHECK(acquired.load(std::memory_order_acquire));

        auto st_after = sa::cq_stats(br);
        V17_CHECK(st_after.has_value());
        V17_CHECK(st_after->posted_events >= st->posted_events);
        V17_CHECK(st_after->popped_events >= st->popped_events);
        V17_CHECK(st_after->dropped_events == 0u);
#if defined(SLUICE_ENABLE_TEST_HOOKS)
        V17_CHECK(!br.test_native_cq_exposed());
#endif

        shutdown_bridge(br, ioc);
        V17_CHECK(gate_r->close().has_value());
        V17_CHECK(eng_r->close().has_value());
    }
}

static void test_engine_latency_and_trace_wrappers() {
    // 1. Null / empty handles return invalid_arg.
    {
        sc::EngineRef null_ref{};
        sc::TraceMask mask = sc::TraceMask::none;
        std::array<slc_trace_event_t, 4> ev{};
        sc::TraceDrainResult dr{};
        sc::EngineLatency lat{};

        V17_CHECK(sa::set_trace_mask(null_ref, sc::TraceMask::all) ==
                  sa::make_error_code(SLC_ERR_INVALID_ARG));
        V17_CHECK(sa::get_trace_mask(null_ref, mask) ==
                  sa::make_error_code(SLC_ERR_INVALID_ARG));
        V17_CHECK(sa::drain_trace(null_ref, sc::Span<slc_trace_event_t>(ev.data(), ev.size()), dr) ==
                  sa::make_error_code(SLC_ERR_INVALID_ARG));
        V17_CHECK(sa::engine_latency(null_ref, lat) ==
                  sa::make_error_code(SLC_ERR_INVALID_ARG));
    }

    // 2. C++17/20 Engine + EngineRef wrappers with TraceRing and latency histograms enabled.
    {
        sc::EngineConfig ecfg{};
        ecfg.compute_threads = 2u;
        ecfg.trace_ring_capacity = 1024u;
        ecfg.trace_init_mask = sc::TraceMask::none;
        ecfg.enable_latency_hist = true;
        auto eng_r = sc::Engine::create(ecfg);
        V17_CHECK(eng_r.has_value());
        sc::Engine& eng = *eng_r;

        sc::TraceMask mask = sc::TraceMask::all;
        V17_CHECK(!sa::get_trace_mask(eng, mask));
        V17_CHECK(mask == sc::TraceMask::none);

        V17_CHECK(!sa::set_trace_mask(eng, sc::TraceMask::all));
        V17_CHECK(!sa::get_trace_mask(eng.ref(), mask));
        V17_CHECK(mask == sc::TraceMask::all);

        // Execute a few tasks through the Engine so both TraceRing and latency hist populate.
        constexpr int kTasks = 8;
        std::atomic<int> done{0};
        auto ex = sa::make_intrusive_executor(eng);
        for (int i = 0; i < kTasks; ++i) {
            ex.execute([&done]() noexcept {
                done.fetch_add(1, std::memory_order_release);
            });
        }
        for (int i = 0; i < 500 && done.load(std::memory_order_acquire) < kTasks; ++i) {
            std::this_thread::sleep_for(1ms);
        }
        V17_CHECK(done.load(std::memory_order_acquire) == kTasks);

        sc::EngineLatency lat{};
        V17_CHECK(!sa::engine_latency(eng, lat));
        V17_CHECK(lat.queue_wait.total_samples() >= static_cast<uint64_t>(kTasks));
        V17_CHECK(lat.exec.total_samples() >= static_cast<uint64_t>(kTasks));

        sc::EngineLatency lat_ref{};
        V17_CHECK(!sa::engine_latency(eng.ref(), lat_ref));
        V17_CHECK(lat_ref.exec.total_samples() >= lat.exec.total_samples());

        std::array<slc_trace_event_t, 64> buf{};
        sc::TraceDrainResult dr{};
        V17_CHECK(!sa::drain_trace(eng, sc::Span<slc_trace_event_t>(buf.data(), buf.size()), dr));
        V17_CHECK(dr.count > 0u);
        V17_CHECK(dr.dropped_total == 0u);

        // Non-destructive status query via empty span.
        sc::TraceDrainResult status_dr{};
        V17_CHECK(!sa::drain_trace(eng.ref(), sc::Span<slc_trace_event_t>{}, status_dr));
        V17_CHECK(status_dr.dropped_total == 0u);

        V17_CHECK(eng.close().has_value());
    }

    // 3. Legacy sluice::Engine overloads.
    {
        sluice::EngineOptions opts;
        opts.compute_threads(2u);
        slc_engine_options_t* raw = opts.raw();
        raw->trace_ring_capacity = 512u;
        raw->trace_init_mask = SLC_TRACE_MASK_ALL;
        raw->flags = SLC_FLAG_LATENCY_HIST;

        sluice::Engine eng;
        V17_CHECK(sluice::Engine::create(opts, eng) == SLC_OK);

        uint32_t raw_mask = 0u;
        V17_CHECK(!sa::get_trace_mask(eng, raw_mask));
        V17_CHECK(raw_mask == SLC_TRACE_MASK_ALL);
        V17_CHECK(!sa::set_trace_mask(eng, 0u));
        V17_CHECK(!sa::get_trace_mask(eng, raw_mask));
        V17_CHECK(raw_mask == 0u);

        slc_latency_hist_t qhist{};
        qhist.struct_size = static_cast<uint32_t>(sizeof(qhist));
        qhist.abi_version = SLC_LATENCY_HIST_ABI_VERSION;
        slc_latency_hist_t ehist{};
        ehist.struct_size = static_cast<uint32_t>(sizeof(ehist));
        ehist.abi_version = SLC_LATENCY_HIST_ABI_VERSION;
        V17_CHECK(!sa::engine_latency(eng, &qhist, &ehist));

        std::size_t drained_cnt = 0u;
        uint64_t dropped = 99u;
        uint32_t flags = 0u;
        V17_CHECK(!sa::drain_trace(eng, nullptr, 0u, &drained_cnt, &dropped, &flags));
        V17_CHECK(dropped == 0u);

        V17_CHECK(eng.close() == SLC_OK);
    }
}

struct PreResolveProbeState {
    std::atomic<int> require_never_calls{0};
    std::atomic<int> execute_q_calls{0};
    std::thread::id last_require_tid{};
};

struct PreResolveProbeQ {
    PreResolveProbeState* st = nullptr;
    sa::executor inner{};

    template <typename F>
    void execute(F&& f) const {
        st->execute_q_calls.fetch_add(1, std::memory_order_acq_rel);
        inner.execute(std::forward<F>(f));
    }

    [[maybe_unused]] friend bool operator==(const PreResolveProbeQ& a, const PreResolveProbeQ& b) noexcept {
        return a.st == b.st && a.inner == b.inner;
    }
    [[maybe_unused]] friend bool operator!=(const PreResolveProbeQ& a, const PreResolveProbeQ& b) noexcept {
        return !(a == b);
    }
};

struct PreResolveProbeExec {
    PreResolveProbeState* st = nullptr;
    sa::executor inner{};

    slc_engine_t query(sa::engine_handle_t) const noexcept {
        return inner.engine();
    }

    ::asio::execution::outstanding_work_t query(::asio::execution::outstanding_work_t) const noexcept {
        return ::asio::query(inner, ::asio::execution::outstanding_work);
    }

    PreResolveProbeExec require(sa::detail::clone_tracked_t) const {
        return PreResolveProbeExec{st, ::asio::require(inner, sa::detail::clone_tracked)};
    }

    PreResolveProbeQ require(::asio::execution::blocking_t::never_t) const {
        st->last_require_tid = std::this_thread::get_id();
        st->require_never_calls.fetch_add(1, std::memory_order_acq_rel);
        return PreResolveProbeQ{st, ::asio::require(inner, ::asio::execution::blocking.never)};
    }

    template <typename F>
    void execute(F&& f) const {
        inner.execute(std::forward<F>(f));
    }

    [[maybe_unused]] friend bool operator==(const PreResolveProbeExec& a, const PreResolveProbeExec& b) noexcept {
        return a.st == b.st && a.inner == b.inner;
    }
    [[maybe_unused]] friend bool operator!=(const PreResolveProbeExec& a, const PreResolveProbeExec& b) noexcept {
        return !(a == b);
    }
};

static void test_batch_waiter_preresolves_blocking_never() {
    sc::EngineConfig ecfg{};
    ecfg.compute_threads = 1u;
    auto eng_r = sc::Engine::create(ecfg);
    V17_CHECK(eng_r.has_value());

    ::asio::io_context bridge_ioc;
    auto bridge_work = ::asio::make_work_guard(bridge_ioc);

    std::thread bridge_thr([&]() { bridge_ioc.run(); });

    sa::CqBridgeConfig bcfg{};
    bcfg.mode = sa::CqBridgeMode::batch_wait;
    auto br_r = sa::make_cq_bridge(bridge_ioc, bcfg);
    V17_CHECK(br_r.has_value());
    auto& br = *br_r;

    PreResolveProbeState probe{};
    PreResolveProbeExec probe_ex{&probe, sa::make_executor(*eng_r)};

    const std::thread::id init_tid = std::this_thread::get_id();

    // 1. Error-delivery path (empty buffer): require(blocking.never) runs once on initiating thread.
    {
        std::atomic<bool> done{false};
        std::error_code got_ec{};
        br.async_wait_batch(
            sc::Span<slc_cq_event_t>{},
            ::asio::bind_executor(
                probe_ex,
                [&](std::error_code ec, sc::CqRawDrainResult) {
                    got_ec = ec;
                    done.store(true, std::memory_order_release);
                }));
        V17_CHECK(probe.require_never_calls.load(std::memory_order_acquire) == 1);
        V17_CHECK(probe.last_require_tid == init_tid);

        const auto deadline = std::chrono::steady_clock::now() + 3s;
        while (!done.load(std::memory_order_acquire)) {
            V17_CHECK(std::chrono::steady_clock::now() < deadline);
            std::this_thread::sleep_for(1ms);
        }
        V17_CHECK(got_ec == sa::make_error_code(SLC_ERR_INVALID_ARG));
        V17_CHECK(probe.require_never_calls.load(std::memory_order_acquire) == 1);
        V17_CHECK(probe.execute_q_calls.load(std::memory_order_acquire) == 1);
    }

    // 2. Normal batch-delivery path: require(blocking.never) runs once on initiating thread,
    //    never on bridge_thr during deliver_batch().
    {
        std::array<slc_cq_event_t, 4> buf{};
        std::atomic<bool> done{false};
        std::atomic<std::size_t> got_count{0u};
        std::error_code got_ec{};

        br.async_wait_batch(
            sc::Span<slc_cq_event_t>(buf.data(), buf.size()),
            ::asio::bind_executor(
                probe_ex,
                [&](std::error_code ec, sc::CqRawDrainResult res) {
                    got_ec = ec;
                    got_count.store(res.events.size(), std::memory_order_release);
                    done.store(true, std::memory_order_release);
                }));
        V17_CHECK(probe.require_never_calls.load(std::memory_order_acquire) == 2);
        V17_CHECK(probe.last_require_tid == init_tid);

        slc_cq_node_t cq_node{};
        V17_CHECK(slc_cq_node_init(&cq_node, sizeof(cq_node)) == SLC_OK);
        V17_CHECK(slc_cq_post(br.native_cq(), &cq_node, nullptr, 0x74u, SLC_OK) == SLC_OK);

        const auto deadline = std::chrono::steady_clock::now() + 5s;
        while (!done.load(std::memory_order_acquire)) {
            V17_CHECK(std::chrono::steady_clock::now() < deadline);
            std::this_thread::sleep_for(1ms);
        }
        V17_CHECK(!got_ec);
        V17_CHECK(got_count.load(std::memory_order_acquire) == 1u);
        V17_CHECK(buf[0].user_tag == 0x74u);
        V17_CHECK(probe.require_never_calls.load(std::memory_order_acquire) == 2);
        V17_CHECK(probe.execute_q_calls.load(std::memory_order_acquire) == 2);

        std::atomic<bool> close_done{false};
        std::error_code close_ec{};
        br.async_shutdown(
            [&](std::error_code ec) {
                close_ec = ec;
                close_done.store(true, std::memory_order_release);
            });
        while (!close_done.load(std::memory_order_acquire)) {
            V17_CHECK(std::chrono::steady_clock::now() < deadline);
            std::this_thread::sleep_for(1ms);
        }
        V17_CHECK(!close_ec);
    }

    bridge_work.reset();
    bridge_thr.join();
    V17_CHECK(eng_r->close().has_value());
}

} // namespace

int main() {
    test_cq_stats_non_exposing();
    test_engine_latency_and_trace_wrappers();
    test_batch_waiter_preresolves_blocking_never();
    std::printf("test_v010_asio_v17_mock PASSED\n");
    return 0;
}
