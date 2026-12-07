// v0.5.0 Wave B CqAsioBridge high-concurrency chaos & contract verification suite
// Covers C-1 through C-7 per ASIO_V14_UPGRADE_SPEC.md §6.2 (ASan+UBSan & TSan 5x).
#include <sluice/asio.hpp>
#include <sluice/cxx.hpp>

#include <asio/any_io_executor.hpp>
#include <asio/bind_cancellation_slot.hpp>
#include <asio/bind_executor.hpp>
#include <asio/cancellation_signal.hpp>
#include <asio/io_context.hpp>
#include <asio/post.hpp>
#include <asio/strand.hpp>
#if defined(ASIO_HAS_CO_AWAIT)
#  include <asio/as_tuple.hpp>
#  include <asio/co_spawn.hpp>
#  if !defined(SLUICE_INTERNAL_ASIO_MOCK)
#    include <asio/detached.hpp>
#  endif
#  include <asio/use_awaitable.hpp>
#endif

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <mutex>
#include <thread>
#include <type_traits>
#include <vector>

#define C_CHECK(cond)                                                                  \
    do {                                                                               \
        if (!(cond)) {                                                                 \
            std::fprintf(stderr, "test_v05_asio_cq_bridge_chaos FAILED at %d: %s\n",   \
                         __LINE__, #cond);                                             \
            std::abort();                                                              \
        }                                                                              \
    } while (0)

namespace {

using namespace sluice::cxx;

// Compile-time check C-2f: basic_cq_asio_bridge / make_cq_bridge rejects non-external executors.
template <typename Ex, typename = void>
struct can_make_bridge : std::false_type {};
template <typename Ex>
struct can_make_bridge<Ex, std::void_t<decltype(sluice::asio::make_cq_bridge(std::declval<Ex>()))>>
    : std::true_type {};

struct CustomOpaqueEx {
    template <typename F>
    void execute(F&&) const {}
};

static_assert(can_make_bridge<::asio::io_context::executor_type>::value,
              "io_context::executor_type must be supported");
static_assert(can_make_bridge<::asio::strand<::asio::io_context::executor_type>>::value,
              "strand<io_context::executor_type> must be supported");
static_assert(!can_make_bridge<sluice::asio::executor>::value,
              "sluice::asio::executor must be rejected at compile time");
static_assert(!can_make_bridge<sluice::asio::intrusive_executor>::value,
              "sluice::asio::intrusive_executor must be rejected at compile time");
static_assert(!can_make_bridge<::asio::strand<sluice::asio::executor>>::value,
              "strand<sluice::asio::executor> must be rejected at compile time");
static_assert(!can_make_bridge<::asio::any_io_executor>::value,
              "any_io_executor must be rejected at compile time");
static_assert(!can_make_bridge<CustomOpaqueEx>::value,
              "custom opaque executor must be rejected at compile time");
static_assert(!std::is_move_assignable_v<sluice::asio::CqAsioBridge>,
              "CqAsioBridge move-assignment must be deleted");

// ---------------------------------------------------------------------------
// C-1: 4-phase shutdown, late control closures after kStopped/finalize_destroy
//      (0 drain / 0 rearm), C-1②-a & C-1②-b safe teardown + live_staged_batches == 0,
//      and 0 blocking of eng.close() with kDestroyed bridge still in scope.
// ---------------------------------------------------------------------------
void test_c1_four_phase_shutdown_and_late_closures() {
    EngineConfig ecfg{};
    ecfg.compute_threads = 2u;
    auto eng_r = Engine::create(ecfg);
    C_CHECK(eng_r.has_value());
    Engine eng = std::move(*eng_r);

    // C-1①: op_dispatch pending permit + 16 CQ gate ops; async_shutdown returns BUSY while pending,
    //       then succeeds once pending ops finish.
    {
        LaneConfig lcfg{};
        lcfg.capacity_k = 1u;
        lcfg.fast_reserve_k = 1u;
        auto tlane_r = TokenResourceLane::create_ex(eng, lcfg);
        C_CHECK(tlane_r.has_value());
        TokenResourceLane tlane = std::move(*tlane_r);

        auto gate_r = ByteGate::create(eng, 4096, 1024, true);
        C_CHECK(gate_r.has_value());
        ByteGate gate = std::move(*gate_r);

        ::asio::io_context ioc;
        auto br_r = sluice::asio::make_cq_bridge(ioc);
        C_CHECK(br_r.has_value());
        auto br = std::move(*br_r);

        auto hold = sluice::asio::try_acquire_permit(tlane, LaneClass::fast);
        C_CHECK(hold.has_value());

        std::atomic<int> completed{0};
        sluice::asio::PermitAcquireOptions po{};
        sluice::asio::async_acquire_permit(
            tlane, br, LaneClass::fast, po,
            ::asio::bind_executor(ioc.get_executor(), [&](std::error_code ec, PermitGuard pg) {
                C_CHECK(!ec && pg.valid());
                C_CHECK(pg.reset().has_value());
                completed.fetch_add(1, std::memory_order_release);
            }));

        sluice::asio::AcquireExOptions ao{};
        for (int i = 0; i < 16; ++i) {
            sluice::asio::async_acquire_ex(
                gate, br, LaneClass::fast, 64, ao,
                ::asio::bind_executor(ioc.get_executor(), [&](std::error_code ec, Lease l) {
                    C_CHECK(!ec && l.valid());
                    C_CHECK(l.reset().has_value());
                    completed.fetch_add(1, std::memory_order_release);
                }));
        }

        // Attempt async_shutdown while 1 permit op is still pending -> MUST return BUSY & keep pump alive
        bool busy_seen = false;
        br.async_shutdown([&](std::error_code ec) {
            C_CHECK(sluice::asio::to_slc_err(ec) == SLC_ERR_BUSY);
            busy_seen = true;
            // Now release the held permit so pending op completes
            C_CHECK(hold->reset().has_value());
        });
        ioc.run();
        C_CHECK(busy_seen);
        C_CHECK(completed.load(std::memory_order_acquire) == 17);

        // Now shutdown succeeds
        ioc.restart();
        bool shut_ok = false;
        br.async_shutdown([&](std::error_code ec) {
            C_CHECK(!ec);
            shut_ok = true;
        });
        ioc.run();
        C_CHECK(shut_ok);

        // C-1④: kDestroyed bridge remains in scope while closing lane/gate -> 0 tracked_ops contribution
        C_CHECK(tlane.close().has_value());
        C_CHECK(gate.close().has_value());
    }

    // C-1②-a: batch_wait late registration queued AFTER close barrier + finalize_destroy
    //         -> 0 drain calls, 0 rearm attempts, late waiter gets exactly 1 ENGINE_CLOSING.
    {
        ::asio::io_context ioc;
        sluice::asio::CqBridgeConfig bcfg{};
        bcfg.mode = sluice::asio::CqBridgeMode::batch_wait;
        auto br_r = sluice::asio::make_cq_bridge(ioc, bcfg);
        C_CHECK(br_r.has_value());
        auto br = std::move(*br_r);

        uint64_t drain_0 = 0u;
        uint64_t rearm_0 = 0u;
        int late_cb_count = 0;
        CqEvent ev_buf[4];

        // Queue close barrier first on strand
        br.async_close_and_quiesce([&](std::error_code ec) {
            C_CHECK(!ec);
            drain_0 = br.cq_drain_calls();
            rearm_0 = br.timer_rearm_attempts();
            // Destroy CQ immediately while late registration is still queued
            C_CHECK(br.finalize_destroy().has_value());
        });

        // Queue late async_wait_batch right behind close barrier
        br.async_wait_batch(
            Span<CqEvent>(ev_buf, 4u),
            ::asio::bind_executor(ioc.get_executor(), [&](std::error_code ec, CqDrainResult res) {
                C_CHECK(sluice::asio::to_slc_err(ec) == SLC_ERR_ENGINE_CLOSING);
                C_CHECK(res.size() == 0u);
                ++late_cb_count;
            }));

        ioc.run();
        C_CHECK(late_cb_count == 1);
        C_CHECK(br.cq_drain_calls() == drain_0);
        C_CHECK(br.timer_rearm_attempts() == rearm_0);
    }

    // C-1②-b: Both subcases (i) registration never ran & (ii) registration ran, error completion never ran
    //         under safe teardown order (finalize_destroy -> stop -> release bridge -> ~io_context)
    //         asserting test_cq_bridge_live_staged_batches() == 0 and handler dtor retired!
#if defined(SLUICE_ENABLE_TEST_HOOKS)
    {
        // Subcase (i): registration never executed before ioc.stop()
        std::atomic<int> retired_i{0};
        std::atomic<int> cb_i{0};
        {
            ::asio::io_context ioc;
            sluice::asio::CqBridgeConfig bcfg{};
            bcfg.mode = sluice::asio::CqBridgeMode::batch_wait;
            auto br_r = sluice::asio::make_cq_bridge(ioc, bcfg);
            C_CHECK(br_r.has_value());
            auto br = std::move(*br_r);

            // Close and destroy first
            bool closed = false;
            br.async_close_and_quiesce([&](std::error_code ec) {
                C_CHECK(!ec);
                C_CHECK(br.finalize_destroy().has_value());
                closed = true;
            });
            ioc.run();
            C_CHECK(closed);

            // Start a fresh open bridge to enqueue a registration that never runs
            ioc.restart();
            auto br2_r = sluice::asio::make_cq_bridge(ioc, bcfg);
            C_CHECK(br2_r.has_value());
            auto br2 = std::move(*br2_r);
            bool br2_closed = false;
            br2.async_close_and_quiesce([&](std::error_code ec) {
                C_CHECK(!ec);
                C_CHECK(br2.finalize_destroy().has_value());
                br2_closed = true;
                ioc.stop();
            });
            CqEvent buf[2];
            struct RetireGuard {
                std::atomic<int>* cnt;
                explicit RetireGuard(std::atomic<int>* c) noexcept : cnt(c) {}
                ~RetireGuard() noexcept { cnt->fetch_add(1, std::memory_order_release); }
            };
            auto rg = std::make_shared<RetireGuard>(&retired_i);
            br2.async_wait_batch(
                Span<CqEvent>(buf, 2u),
                ::asio::bind_executor(ioc.get_executor(), [rg, &cb_i](std::error_code, CqDrainResult) {
                    cb_i.fetch_add(1, std::memory_order_release);
                }));
            rg.reset();
            ioc.run();
            C_CHECK(br2_closed);
            // Safe teardown: release bridge handles before ~io_context()
        }
        C_CHECK(cb_i.load(std::memory_order_acquire) == 0);
        C_CHECK(retired_i.load(std::memory_order_acquire) == 1);
        C_CHECK(sluice::asio::detail::test_cq_bridge_live_staged_batches().load(std::memory_order_acquire) == 0);
    }

    // Subcase (ii): registration ran on kStopped, posted ENGINE_CLOSING completion which never ran
    {
        std::atomic<int> retired_ii{0};
        std::atomic<int> cb_ii{0};
        {
            ::asio::io_context ioc;
            ::asio::io_context target_ioc; // Never run!
            sluice::asio::CqBridgeConfig bcfg{};
            bcfg.mode = sluice::asio::CqBridgeMode::batch_wait;
            auto br_r = sluice::asio::make_cq_bridge(ioc, bcfg);
            C_CHECK(br_r.has_value());
            auto br = std::move(*br_r);

            br.async_close_and_quiesce([&](std::error_code ec) {
                C_CHECK(!ec);
                C_CHECK(br.finalize_destroy().has_value());
            });

            CqEvent buf[2];
            struct RetireGuard {
                std::atomic<int>* cnt;
                explicit RetireGuard(std::atomic<int>* c) noexcept : cnt(c) {}
                ~RetireGuard() noexcept { cnt->fetch_add(1, std::memory_order_release); }
            };
            auto rg = std::make_shared<RetireGuard>(&retired_ii);
            br.async_wait_batch(
                Span<CqEvent>(buf, 2u),
                ::asio::bind_executor(target_ioc.get_executor(), [rg, &cb_ii](std::error_code, CqDrainResult) {
                    cb_ii.fetch_add(1, std::memory_order_release);
                }));
            rg.reset();
            ioc.run(); // Registration runs, posts ENGINE_CLOSING to target_ioc (which never runs)
            target_ioc.stop();
        }
        C_CHECK(cb_ii.load(std::memory_order_acquire) == 0);
        C_CHECK(retired_ii.load(std::memory_order_acquire) == 1);
        C_CHECK(sluice::asio::detail::test_cq_bridge_live_staged_batches().load(std::memory_order_acquire) == 0);
    }
#endif

    // C-1③: trigger_pump() queued right behind close barrier -> 0 drain, 0 rearm after kStopped
    {
        ::asio::io_context ioc;
        auto br_r = sluice::asio::make_cq_bridge(ioc);
        C_CHECK(br_r.has_value());
        auto br = std::move(*br_r);

        uint64_t drain_0 = 0u;
        uint64_t rearm_0 = 0u;
        br.async_close_and_quiesce([&](std::error_code ec) {
            C_CHECK(!ec);
            drain_0 = br.cq_drain_calls();
            rearm_0 = br.timer_rearm_attempts();
            C_CHECK(br.finalize_destroy().has_value());
        });
        br.trigger_pump();
        ioc.run();
        C_CHECK(br.cq_drain_calls() == drain_0);
        C_CHECK(br.timer_rearm_attempts() == rearm_0);
    }

    C_CHECK(eng.request_close().has_value());
    C_CHECK(eng.close().has_value());
    std::printf("[PASS] C-1 four_phase_shutdown_and_late_closures\n");
}

// ---------------------------------------------------------------------------
// C-2: Timer arm/rearm failures (C-2a, C-2b, C-2c, C-2d-1..4, C-2e)
// ---------------------------------------------------------------------------
void test_c2_timer_fault_injection_and_recovery() {
    EngineConfig ecfg{};
    ecfg.compute_threads = 2u;
    auto eng_r = Engine::create(ecfg);
    C_CHECK(eng_r.has_value());
    Engine eng = std::move(*eng_r);

    // C-2e: fallback_poll_interval <= 0ms rejected with invalid_arg
    {
        ::asio::io_context ioc;
        sluice::asio::CqBridgeConfig bad0{};
        bad0.fallback_poll_interval = std::chrono::milliseconds{0};
        auto r0 = sluice::asio::make_cq_bridge(ioc, bad0);
        C_CHECK(!r0.has_value() && r0.error() == Error::invalid_arg);

        sluice::asio::CqBridgeConfig badn{};
        badn.fallback_poll_interval = std::chrono::milliseconds{-1};
        auto rn = sluice::asio::make_cq_bridge(ioc, badn);
        C_CHECK(!rn.has_value() && rn.error() == Error::invalid_arg);
    }

#if defined(SLUICE_ENABLE_TEST_HOOKS)
    // C-2a: Initial timer arm throws -> op A gets NO_MEM without setting timer_armed_;
    //       op B arms timer and drains 96 (>64) events cleanly.
    {
        auto gate_r = ByteGate::create(eng, 8192, 1024, true);
        C_CHECK(gate_r.has_value());
        ByteGate gate = std::move(*gate_r);

        ::asio::io_context ioc;
        sluice::asio::CqBridgeConfig cfg{};
        cfg.fallback_poll_interval = std::chrono::milliseconds{2};
        auto br_r = sluice::asio::make_cq_bridge(ioc, cfg);
        C_CHECK(br_r.has_value());
        auto br = std::move(*br_r);

        auto hold = sluice::asio::try_acquire(gate, LaneClass::fast, 8192);
        C_CHECK(hold.has_value());

        sluice::asio::detail::test_cq_bridge_fail_next_timer_arm().store(true, std::memory_order_release);
        bool a_nomem = false;
        sluice::asio::AcquireExOptions ao{};
        sluice::asio::async_acquire_ex(
            gate, br, LaneClass::fast, 64, ao,
            ::asio::bind_executor(ioc.get_executor(), [&](std::error_code ec, Lease l) {
                C_CHECK(sluice::asio::to_slc_err(ec) == SLC_ERR_NO_MEM && !l.valid());
                a_nomem = true;
            }));

        std::atomic<int> b_done{0};
        for (int i = 0; i < 96; ++i) {
            sluice::asio::async_acquire_ex(
                gate, br, LaneClass::fast, 64, ao,
                ::asio::bind_executor(ioc.get_executor(), [&](std::error_code ec, Lease l) {
                    C_CHECK(!ec && l.valid());
                    C_CHECK(l.reset().has_value());
                    b_done.fetch_add(1, std::memory_order_release);
                }));
        }
        C_CHECK(hold->reset().has_value());
        ioc.run();
        C_CHECK(a_nomem && b_done.load(std::memory_order_acquire) == 96);

        ioc.restart();
        bool shut = false;
        br.async_shutdown([&](std::error_code ec) { C_CHECK(!ec); shut = true; });
        ioc.run();
        C_CHECK(shut);
        C_CHECK(gate.close().has_value());
    }

    // C-2b (1 transient rearm fail) & C-2c (2 consecutive rearm fails -> Level 2 recovery)
    for (int fail_cnt : {1, 2}) {
        auto gate_r = ByteGate::create(eng, 1024, 256, true);
        C_CHECK(gate_r.has_value());
        ByteGate gate = std::move(*gate_r);

        ::asio::io_context ioc;
        sluice::asio::CqBridgeConfig cfg{};
        cfg.fallback_poll_interval = std::chrono::milliseconds{2};
        auto br_r = sluice::asio::make_cq_bridge(ioc, cfg);
        C_CHECK(br_r.has_value());
        auto br = std::move(*br_r);

        auto hold = sluice::asio::try_acquire(gate, LaneClass::fast, 1024);
        C_CHECK(hold.has_value());

        bool op_done = false;
        sluice::asio::AcquireExOptions ao{};
        sluice::asio::async_acquire_ex(
            gate, br, LaneClass::fast, 64, ao,
            ::asio::bind_executor(ioc.get_executor(), [&](std::error_code ec, Lease l) {
                C_CHECK(!ec && l.valid());
                C_CHECK(l.reset().has_value());
                op_done = true;
            }));

        sluice::asio::detail::test_cq_bridge_fail_timer_rearm_remaining().store(
            fail_cnt, std::memory_order_release);

        std::thread releaser([&]() {
            std::this_thread::sleep_for(std::chrono::milliseconds(15));
            C_CHECK(hold->reset().has_value());
        });
        ioc.run();
        releaser.join();
        C_CHECK(op_done);
        C_CHECK(br.timer_rearm_failures() >= static_cast<uint64_t>(fail_cnt));
        C_CHECK(!br.is_degraded());
        C_CHECK(!br.is_pump_stalled());

        ioc.restart();
        bool shut = false;
        br.async_shutdown([&](std::error_code ec) { C_CHECK(!ec); shut = true; });
        ioc.run();
        C_CHECK(shut);
        C_CHECK(gate.close().has_value());
    }

    // C-2d-1 & C-2d-2: Level 3 pump_stalled_ + external_wake_notifier + keep kOpen & trigger_pump recovery + new op
    {
        auto gate_r = ByteGate::create(eng, 1024, 256, true);
        C_CHECK(gate_r.has_value());
        ByteGate gate = std::move(*gate_r);

        std::atomic<int> wake_alerts{0};
        ::asio::io_context ioc;
        sluice::asio::CqBridgeConfig cfg{};
        cfg.fallback_poll_interval = std::chrono::milliseconds{2};
        cfg.external_wake_notifier = [](void* ctx) noexcept {
            static_cast<std::atomic<int>*>(ctx)->fetch_add(1, std::memory_order_release);
        };
        cfg.external_wake_notifier_ctx = &wake_alerts;
        auto br_r = sluice::asio::make_cq_bridge(ioc, cfg);
        C_CHECK(br_r.has_value());
        auto br = std::move(*br_r);

        auto hold = sluice::asio::try_acquire(gate, LaneClass::fast, 1024);
        C_CHECK(hold.has_value());

        bool op1_done = false;
        sluice::asio::AcquireExOptions ao{};
        sluice::asio::async_acquire_ex(
            gate, br, LaneClass::fast, 64, ao,
            ::asio::bind_executor(ioc.get_executor(), [&](std::error_code ec, Lease l) {
                C_CHECK(!ec && l.valid());
                C_CHECK(l.reset().has_value());
                op1_done = true;
            }));

        sluice::asio::detail::test_cq_bridge_fail_timer_rearm_remaining().store(2, std::memory_order_release);
        sluice::asio::detail::test_cq_bridge_fail_next_recovery_post().store(true, std::memory_order_release);

        // Wait until Level 3 sets pump_stalled_, then stop ioc (op1 still holds tracked work on ioc).
        std::thread stopper([&]() {
            while (!br.is_pump_stalled()) {
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
            ioc.stop();
        });
        ioc.run();
        stopper.join();
        C_CHECK(br.is_degraded() && br.is_pump_stalled() && br.pump_stall_events() >= 1u);
        C_CHECK(wake_alerts.load(std::memory_order_acquire) >= 1);

        // New submission while stalled -> NO_MEM (stop ioc once rej_nomem completes since op1 still pending)
        ioc.restart();
        bool rej_nomem = false;
        sluice::asio::async_acquire_ex(
            gate, br, LaneClass::fast, 64, ao,
            ::asio::bind_executor(ioc.get_executor(), [&](std::error_code ec, Lease l) {
                C_CHECK(sluice::asio::to_slc_err(ec) == SLC_ERR_NO_MEM && !l.valid());
                rej_nomem = true;
                ioc.stop();
            }));
        ioc.run();
        C_CHECK(rej_nomem);

        // C-2d-2: Keep kOpen, release held lease, trigger_pump drains last op -> returns to healthy idle!
        C_CHECK(hold->reset().has_value());
        ioc.restart();
        br.trigger_pump();
        ioc.run();
        C_CHECK(op1_done);
        C_CHECK(br.bound_ops() == 0u);
        C_CHECK(!br.is_degraded() && !br.is_pump_stalled());

        // Submit a brand new op on the same live bridge -> re-arms and completes cleanly!
        ioc.restart();
        bool op2_done = false;
        sluice::asio::async_acquire_ex(
            gate, br, LaneClass::fast, 64, ao,
            ::asio::bind_executor(ioc.get_executor(), [&](std::error_code ec, Lease l) {
                C_CHECK(!ec && l.valid());
                C_CHECK(l.reset().has_value());
                op2_done = true;
            }));
        ioc.run();
        C_CHECK(op2_done);

        ioc.restart();
        bool shut = false;
        br.async_shutdown([&](std::error_code ec) { C_CHECK(!ec); shut = true; });
        ioc.run();
        C_CHECK(shut);
        C_CHECK(gate.close().has_value());
    }

    // C-2d-3: Healthy bridge with 5000ms poll interval: external trigger_pump drains last op early,
    //         cancels timer immediately so ioc.run() exits in << 5000ms!
    {
        auto gate_r = ByteGate::create(eng, 1024, 256, true);
        C_CHECK(gate_r.has_value());
        ByteGate gate = std::move(*gate_r);

        ::asio::io_context ioc;
        sluice::asio::CqBridgeConfig cfg{};
        cfg.fallback_poll_interval = std::chrono::milliseconds{5000};
        auto br_r = sluice::asio::make_cq_bridge(ioc, cfg);
        C_CHECK(br_r.has_value());
        auto br = std::move(*br_r);

        auto hold = sluice::asio::try_acquire(gate, LaneClass::fast, 1024);
        C_CHECK(hold.has_value());

        bool op_done = false;
        sluice::asio::AcquireExOptions ao{};
        sluice::asio::async_acquire_ex(
            gate, br, LaneClass::fast, 64, ao,
            ::asio::bind_executor(ioc.get_executor(), [&](std::error_code ec, Lease l) {
                C_CHECK(!ec && l.valid());
                C_CHECK(l.reset().has_value());
                op_done = true;
            }));

        const auto t0 = std::chrono::steady_clock::now();
        C_CHECK(hold->reset().has_value());
        br.trigger_pump();
        ioc.run();
        const auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - t0).count();
        C_CHECK(op_done);
        C_CHECK(elapsed_ms < 2000);
        C_CHECK(!br.is_degraded() && !br.is_pump_stalled());

        ioc.restart();
        bool shut = false;
        br.async_shutdown([&](std::error_code ec) { C_CHECK(!ec); shut = true; });
        ioc.run();
        C_CHECK(shut);
        C_CHECK(gate.close().has_value());
    }

    // C-2d-4: batch_wait double rearm failure evicts sole waiter and reconciles to healthy idle
    //         (is_degraded() == false), subsequent async_wait_batch succeeds!
    {
        ::asio::io_context ioc;
        sluice::asio::CqBridgeConfig cfg{};
        cfg.mode = sluice::asio::CqBridgeMode::batch_wait;
        cfg.fallback_poll_interval = std::chrono::milliseconds{2};
        auto br_r = sluice::asio::make_cq_bridge(ioc, cfg);
        C_CHECK(br_r.has_value());
        auto br = std::move(*br_r);

        CqEvent buf[4];
        bool nomem_seen = false;
        br.async_wait_batch(
            Span<CqEvent>(buf, 4u),
            ::asio::bind_executor(ioc.get_executor(), [&](std::error_code ec, CqDrainResult) {
                C_CHECK(sluice::asio::to_slc_err(ec) == SLC_ERR_NO_MEM);
                nomem_seen = true;
            }));

        sluice::asio::detail::test_cq_bridge_fail_timer_rearm_remaining().store(2, std::memory_order_release);
        ioc.run();
        C_CHECK(nomem_seen);
        C_CHECK(!br.is_degraded() && !br.is_pump_stalled());

        // Subsequent async_wait_batch succeeds on the same live bridge
        CqNode node{};
        C_CHECK(slc_cq_post(br.native_cq(), node.raw(), nullptr, 0x42u, SLC_OK) == SLC_OK);
        ioc.restart();
        bool got2 = false;
        br.async_wait_batch(
            Span<CqEvent>(buf, 4u),
            ::asio::bind_executor(ioc.get_executor(), [&](std::error_code ec, CqDrainResult res) {
                C_CHECK(!ec && res.size() == 1u && res.events[0].user_tag() == 0x42u);
                got2 = true;
            }));
        ioc.run();
        C_CHECK(got2);

        ioc.restart();
        bool shut = false;
        br.async_shutdown([&](std::error_code ec) { C_CHECK(!ec); shut = true; });
        ioc.run();
        C_CHECK(shut);
    }
#endif

    C_CHECK(eng.request_close().has_value());
    C_CHECK(eng.close().has_value());
    std::printf("[PASS] C-2 timer_fault_injection_and_recovery\n");
}

// ---------------------------------------------------------------------------
// C-3: Serialized cancellation + Token Mode across co_await + ACTIVE deadline chaos
// ---------------------------------------------------------------------------
void test_c3_cancel_token_mode_and_active_deadline_chaos() {
    struct ConnSlot {
        uint32_t id = 0u;
        explicit ConnSlot(uint32_t pid) noexcept : id(pid) {}
    };

    EngineConfig ecfg{};
    ecfg.compute_threads = 2u;
    auto eng_r = Engine::create(ecfg);
    C_CHECK(eng_r.has_value());
    Engine eng = std::move(*eng_r);

    auto lops = LaneOps::for_permit_with_id<ConnSlot>();
    LaneConfig lcfg{};
    lcfg.capacity_k = 3u;
    lcfg.fast_reserve_k = 1u;
    lcfg.deadline_mode = DeadlineMode::active;
    auto lane_r = TypedTokenResourceLane<ConnSlot>::create_ex(eng, lcfg, lops);
    C_CHECK(lane_r.has_value());
    auto lane = std::move(*lane_r);

    ::asio::io_context ioc;
    sluice::asio::CqBridgeConfig bcfg{};
    bcfg.fallback_poll_interval = std::chrono::milliseconds{1};
    auto br_r = sluice::asio::make_cq_bridge(ioc, bcfg);
    C_CHECK(br_r.has_value());
    auto br = std::move(*br_r);

    for (int round = 0; round < 5; ++round) {
        ioc.restart();
        constexpr int kOps = 16;
        std::atomic<int> done{0};
        std::vector<std::unique_ptr<::asio::cancellation_signal>> sigs;
        sigs.reserve(kOps);
        for (int i = 0; i < kOps; ++i) {
            sigs.push_back(std::make_unique<::asio::cancellation_signal>());
            sluice::asio::PermitAcquireOptions po{};
            if ((i % 4) == 0) {
                po.queue_deadline_ms = 2u;
            }
            sluice::asio::async_acquire_permit(
                lane, br, LaneClass::fast, po,
                ::asio::bind_executor(
                    ioc.get_executor(),
                    ::asio::bind_cancellation_slot(
                        sigs.back()->slot(),
                        [&done](std::error_code ec, TypedPermitGuard<ConnSlot> pg) {
                            if (!ec) {
                                C_CHECK(pg.valid());
                                C_CHECK(pg.reset().has_value());
                            } else {
                                C_CHECK(!pg.valid());
                            }
                            done.fetch_add(1, std::memory_order_release);
                        })));
            if ((i % 3) == 1) {
                ::asio::post(ioc.get_executor(), [sig = sigs.back().get()]() {
                    sig->emit(::asio::cancellation_type::terminal);
                });
            }
        }
        ioc.run();
        C_CHECK(done.load(std::memory_order_acquire) == kOps);
    }

    auto st = lane.stats();
    C_CHECK(st.has_value() && st->active_permits == 0u);

    ioc.restart();
    bool shut = false;
    br.async_shutdown([&](std::error_code ec) { C_CHECK(!ec); shut = true; });
    ioc.run();
    C_CHECK(shut);
    C_CHECK(lane.close().has_value());
    C_CHECK(eng.request_close().has_value());
    C_CHECK(eng.close().has_value());
    std::printf("[PASS] C-3 cancel_token_mode_and_active_deadline_chaos\n");
}

// ---------------------------------------------------------------------------
// C-4: batch_wait full boundaries (C-4①..⑥)
// ---------------------------------------------------------------------------
void test_c4_batch_wait_boundaries() {
    EngineConfig ecfg{};
    ecfg.compute_threads = 2u;
    auto eng_r = Engine::create(ecfg);
    C_CHECK(eng_r.has_value());
    Engine eng = std::move(*eng_r);

    auto gate_r = ByteGate::create(eng, 4096, 1024, true);
    C_CHECK(gate_r.has_value());
    ByteGate gate = std::move(*gate_r);

    // C-4① & C-4②: events before waiter (0 drain before waiter), 2 events with span_of_1
    {
        ::asio::io_context ioc;
        sluice::asio::CqBridgeConfig cfg{};
        cfg.mode = sluice::asio::CqBridgeMode::batch_wait;
        auto br_r = sluice::asio::make_cq_bridge(ioc, cfg);
        C_CHECK(br_r.has_value());
        auto br = std::move(*br_r);

        CqNode n1{}, n2{};
        C_CHECK(slc_cq_post(br.native_cq(), n1.raw(), nullptr, 1u, SLC_OK) == SLC_OK);
        C_CHECK(slc_cq_post(br.native_cq(), n2.raw(), nullptr, 2u, SLC_OK) == SLC_OK);
        C_CHECK(br.wake_fn_calls() > 0u);
        C_CHECK(br.cq_drain_calls() == 0u); // Zero drain before waiter!

        CqEvent buf1[1];
        uint64_t tag1 = 0u;
        bool more1 = false;
        br.async_wait_batch(
            Span<CqEvent>(buf1, 1u),
            ::asio::bind_executor(ioc.get_executor(), [&](std::error_code ec, CqDrainResult res) {
                C_CHECK(!ec && res.size() == 1u);
                tag1 = res.events[0].user_tag();
                more1 = res.has_more();
            }));
        ioc.run();
        C_CHECK(tag1 == 1u && more1);

        // Second wait with NO new producer event immediately gets tag 2
        ioc.restart();
        uint64_t tag2 = 0u;
        br.async_wait_batch(
            Span<CqEvent>(buf1, 1u),
            ::asio::bind_executor(ioc.get_executor(), [&](std::error_code ec, CqDrainResult res) {
                C_CHECK(!ec && res.size() == 1u);
                tag2 = res.events[0].user_tag();
            }));
        ioc.run();
        C_CHECK(tag2 == 2u);

        ioc.restart();
        bool shut = false;
        br.async_shutdown([&](std::error_code ec) { C_CHECK(!ec); shut = true; });
        ioc.run();
        C_CHECK(shut);
    }

    // C-4③: 2 resources + first post fails (0 cb + retire guard 1x) + two span_of_1 async re-claims
#if defined(SLUICE_ENABLE_TEST_HOOKS)
    {
        ::asio::io_context ioc;
        sluice::asio::CqBridgeConfig cfg{};
        cfg.mode = sluice::asio::CqBridgeMode::batch_wait;
        auto br_r = sluice::asio::make_cq_bridge(ioc, cfg);
        C_CHECK(br_r.has_value());
        auto br = std::move(*br_r);

        CqNode n1{}, n2{};
        C_CHECK(slc_cq_post(br.native_cq(), n1.raw(), nullptr, 101u, SLC_OK) == SLC_OK);
        C_CHECK(slc_cq_post(br.native_cq(), n2.raw(), nullptr, 102u, SLC_OK) == SLC_OK);

        std::atomic<int> first_cb{0};
        std::atomic<int> first_retired{0};
        struct RetireGuard {
            std::atomic<int>* c;
            explicit RetireGuard(std::atomic<int>* p) noexcept : c(p) {}
            ~RetireGuard() noexcept { c->fetch_add(1, std::memory_order_release); }
        };
        auto rg = std::make_shared<RetireGuard>(&first_retired);

        CqEvent buf2[2];
        std::error_code first_ec{};
        sluice::asio::detail::test_cq_bridge_fail_next_batch_post().store(true, std::memory_order_release);
        br.async_wait_batch(
            Span<CqEvent>(buf2, 2u),
            ::asio::bind_executor(ioc.get_executor(), [rg, &first_cb, &first_ec](std::error_code ec, CqDrainResult res) {
                first_ec = ec;
                C_CHECK(res.size() == 0u);
                first_cb.fetch_add(1, std::memory_order_release);
            }));
        rg.reset();
        ioc.run();
        C_CHECK(first_cb.load(std::memory_order_acquire) == 1);
        C_CHECK(first_ec == sluice::asio::make_error_code(SLC_ERR_NO_MEM));
        C_CHECK(first_retired.load(std::memory_order_acquire) == 1);
        C_CHECK(br.undelivered_events() == 2u);

        // Two consecutive span_of_1 async re-claims
        CqEvent buf1[1];
        uint64_t sum_tags = 0u;
        for (int k = 0; k < 2; ++k) {
            ioc.restart();
            bool ok = false;
            br.async_wait_batch(
                Span<CqEvent>(buf1, 1u),
                ::asio::bind_executor(ioc.get_executor(), [&](std::error_code ec, CqDrainResult res) {
                    C_CHECK(!ec && res.size() == 1u);
                    sum_tags += res.events[0].user_tag();
                    ok = true;
                }));
            ioc.run();
            C_CHECK(ok);
            C_CHECK(br.undelivered_events() == static_cast<uint64_t>(1 - k));
        }
        C_CHECK(sum_tags == 203u);

        ioc.restart();
        bool shut = false;
        br.async_shutdown([&](std::error_code ec) { C_CHECK(!ec); shut = true; });
        ioc.run();
        C_CHECK(shut);
    }

    // C-4④: reclaim_undelivered paused mid-callback -> undelivered_events > 0 & close returns BUSY
    {
        ::asio::io_context ioc;
        sluice::asio::CqBridgeConfig cfg{};
        cfg.mode = sluice::asio::CqBridgeMode::batch_wait;
        auto br_r = sluice::asio::make_cq_bridge(ioc, cfg);
        C_CHECK(br_r.has_value());
        auto br = std::move(*br_r);

        CqNode n1{};
        C_CHECK(slc_cq_post(br.native_cq(), n1.raw(), nullptr, 55u, SLC_OK) == SLC_OK);
        CqEvent buf[2];
        sluice::asio::detail::test_cq_bridge_fail_next_batch_post().store(true, std::memory_order_release);
        br.async_wait_batch(Span<CqEvent>(buf, 2u), [](std::error_code, CqDrainResult) {});
        ioc.run();
        C_CHECK(br.undelivered_events() == 1u);

        std::atomic<bool> in_cb{false};
        std::atomic<bool> release_cb{false};
        struct ReclaimCtx {
            std::atomic<bool>* in_cb;
            std::atomic<bool>* release_cb;
        } rctx{&in_cb, &release_cb};

        std::thread reclaimer([&]() {
            const std::size_t n = br.reclaim_undelivered(
                [](void* ctx, const slc_cq_event_t&) noexcept {
                    auto* rc = static_cast<ReclaimCtx*>(ctx);
                    rc->in_cb->store(true, std::memory_order_release);
                    while (!rc->release_cb->load(std::memory_order_acquire)) {
                        std::this_thread::yield();
                    }
                },
                &rctx);
            C_CHECK(n == 1u);
        });

        while (!in_cb.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
        C_CHECK(br.undelivered_events() == 1u);
        ioc.restart();
        bool close_busy = false;
        br.async_close_and_quiesce([&](std::error_code ec) {
            C_CHECK(sluice::asio::to_slc_err(ec) == SLC_ERR_BUSY);
            close_busy = true;
        });
        ioc.run();
        C_CHECK(close_busy);

        release_cb.store(true, std::memory_order_release);
        reclaimer.join();
        C_CHECK(br.undelivered_events() == 0u);

        ioc.restart();
        bool shut = false;
        br.async_shutdown([&](std::error_code ec) { C_CHECK(!ec); shut = true; });
        ioc.run();
        C_CHECK(shut);
    }
#endif

    // C-4⑤: Parked waiter receives event via drain_on_strand() -> count==1, tag==7, has_more==true,
    //       undelivered_events==0, next wait succeeds without BUSY!
    {
        ::asio::io_context ioc;
        sluice::asio::CqBridgeConfig cfg{};
        cfg.mode = sluice::asio::CqBridgeMode::batch_wait;
        cfg.fallback_poll_interval = std::chrono::milliseconds{2};
        auto br_r = sluice::asio::make_cq_bridge(ioc, cfg);
        C_CHECK(br_r.has_value());
        auto br = std::move(*br_r);

        CqEvent buf[1];
        bool w1_done = false;
        br.async_wait_batch(
            Span<CqEvent>(buf, 1u),
            ::asio::bind_executor(ioc.get_executor(), [&](std::error_code ec, CqDrainResult res) {
                C_CHECK(!ec && res.size() == 1u);
                C_CHECK(res.events[0].user_tag() == 7u);
                C_CHECK(res.has_more());
                w1_done = true;
            }));

        CqNode n1{}, n2{};
        std::thread prod([&]() {
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
            C_CHECK(slc_cq_post(br.native_cq(), n1.raw(), nullptr, 7u, SLC_OK) == SLC_OK);
        });
        ioc.run();
        prod.join();
        C_CHECK(w1_done);
        C_CHECK(br.undelivered_events() == 0u);

        // Immediately issue a 2nd wait on the same live bridge -> MUST NOT return BUSY!
        C_CHECK(slc_cq_post(br.native_cq(), n2.raw(), nullptr, 8u, SLC_OK) == SLC_OK);
        ioc.restart();
        bool w2_done = false;
        br.async_wait_batch(
            Span<CqEvent>(buf, 1u),
            ::asio::bind_executor(ioc.get_executor(), [&](std::error_code ec, CqDrainResult res) {
                C_CHECK(!ec && res.size() == 1u && res.events[0].user_tag() == 8u);
                w2_done = true;
            }));
        ioc.run();
        C_CHECK(w2_done && br.undelivered_events() == 0u);

        ioc.restart();
        bool shut = false;
        br.async_shutdown([&](std::error_code ec) { C_CHECK(!ec); shut = true; });
        ioc.run();
        C_CHECK(shut);
    }

    // C-4⑥: Wrong-mode negative controls (op_dispatch rejects async_wait_batch; batch_wait rejects op_dispatch)
    {
        ::asio::io_context ioc;
        auto br_op = *sluice::asio::make_cq_bridge(ioc);
        CqEvent buf[2];
        const uint64_t d0 = br_op.cq_drain_calls();
        bool threw = false;
        try {
            br_op.async_wait_batch(Span<CqEvent>(buf, 2u), [](std::error_code, CqDrainResult) {});
        } catch (const ::asio::system_error& ex) {
            C_CHECK(sluice::asio::to_slc_err(ex.code()) == SLC_ERR_INVALID_ARG);
            threw = true;
        }
        C_CHECK(threw && br_op.cq_drain_calls() == d0);

        sluice::asio::CqBridgeConfig bcfg{};
        bcfg.mode = sluice::asio::CqBridgeMode::batch_wait;
        auto br_bw = *sluice::asio::make_cq_bridge(ioc, bcfg);
        bool threw2 = false;
        try {
            sluice::asio::AcquireExOptions ao{};
            sluice::asio::async_acquire_ex(
                gate, br_bw, LaneClass::fast, 64, ao,
                ::asio::bind_executor(ioc.get_executor(), [](std::error_code, Lease) {}));
        } catch (const ::asio::system_error& ex) {
            C_CHECK(sluice::asio::to_slc_err(ex.code()) == SLC_ERR_INVALID_ARG);
            threw2 = true;
        }
        C_CHECK(threw2);
    }

    C_CHECK(gate.close().has_value());
    C_CHECK(eng.request_close().has_value());
    C_CHECK(eng.close().has_value());
    std::printf("[PASS] C-4 batch_wait_boundaries\n");
}

// ---------------------------------------------------------------------------
// C-5: finalize_destroy from kStopped into L0 (L0 BUSY, worker WOULD_DEADLOCK,
//      main retry OK, idempotent OK)
// ---------------------------------------------------------------------------
void test_c5_finalize_destroy_l0_paths() {
    EngineConfig ecfg{};
    ecfg.compute_threads = 2u;
    auto eng_r = Engine::create(ecfg);
    C_CHECK(eng_r.has_value());
    Engine eng = std::move(*eng_r);

    auto gate_r = ByteGate::create(eng, 1024, 256, true);
    C_CHECK(gate_r.has_value());
    ByteGate gate = std::move(*gate_r);

    ::asio::io_context ioc;
    sluice::asio::CqBridgeConfig bcfg{};
    bcfg.mode = sluice::asio::CqBridgeMode::batch_wait;
    auto br_r = sluice::asio::make_cq_bridge(ioc, bcfg);
    C_CHECK(br_r.has_value());
    auto br = std::move(*br_r);

    // Hold full gate capacity and bind 1 external raw CQ op (pending, not yet delivered)
    auto hold = sluice::asio::try_acquire(gate, LaneClass::fast, 1024);
    C_CHECK(hold.has_value());

    slc_op_attrs_t attrs{};
    C_CHECK(slc_op_attrs_init(&attrs, sizeof(attrs)) == SLC_OK);
    attrs.cq_or_null = br.native_cq();
    slc_op_storage_t stg{};
    slc_lease_token_t dummy_tok = 0u;
    slc_op_t op_h = nullptr;
    C_CHECK(slc_gate_acquire_async_ex(
        gate.native_handle(), nullptr, 0u, SLC_LANE_FAST, 64,
        &attrs, &stg, nullptr, nullptr, &dummy_tok, &op_h) == SLC_PENDING);

    // integ-I-B03: Once native_cq() has been exposed in batch_wait mode, non-finalizing
    // async_close_and_quiesce() MUST conservatively stay in kDraining and return BUSY
    // (because frozen slc_cq_close does not verify external L0 op bindings).
    bool quiesce_busy = false;
    br.async_close_and_quiesce([&](std::error_code ec) {
        C_CHECK(ec == sluice::asio::make_error_code(SLC_ERR_BUSY));
        quiesce_busy = true;
    });
    ioc.run();
    C_CHECK(quiesce_busy);

    // C-5①: Finalizing async_shutdown() enters L0 slc_cq_destroy -> L0 sees (bs_ & ~kClosed) != 0 -> BUSY
    //       and rolls bridge back to kDraining with allow_cq_access_ restored!
    ioc.restart();
    bool shut_busy = false;
    br.async_shutdown([&](std::error_code ec) {
        C_CHECK(ec == sluice::asio::make_error_code(SLC_ERR_BUSY));
        shut_busy = true;
    });
    ioc.run();
    C_CHECK(shut_busy);

    // Release hold -> pending op delivers event to CQ -> drain via batch_wait -> async_shutdown succeeds!
    C_CHECK(hold->reset().has_value());
    ioc.restart();
    CqEvent buf[2];
    bool drained = false;
    br.async_wait_batch(
        Span<CqEvent>(buf, 2u),
        ::asio::bind_executor(ioc.get_executor(), [&](std::error_code ec, CqDrainResult res) {
            C_CHECK(!ec && res.size() == 1u);
            if (res.events[0].has_lease()) {
                auto l = res.events[0].take_lease(gate.ref());
                C_CHECK(l.reset().has_value());
            }
            drained = true;
        }));
    ioc.run();
    C_CHECK(drained);

    ioc.restart();
    bool shut_ok = false;
    br.async_shutdown([&](std::error_code ec) {
        C_CHECK(!ec);
        shut_ok = true;
    });
    ioc.run();
    C_CHECK(shut_ok);

    // C-5②: Verify finalize_destroy() from kStopped on a Sluice worker thread -> WOULD_DEADLOCK,
    // lock released, and unified rollback kDestroying -> kDraining with allow_cq_access_ restored (integ-R6-B02)!
    auto br_od_r = sluice::asio::make_cq_bridge(ioc);
    C_CHECK(br_od_r.has_value());
    auto br_od = std::move(*br_od_r);
    ioc.restart();
    bool stopped = false;
    br_od.async_close_and_quiesce([&](std::error_code ec) {
        C_CHECK(!ec);
        stopped = true;
    });
    ioc.run();
    C_CHECK(stopped);

    std::atomic<bool> worker_checked{false};
    auto sex = sluice::asio::make_executor(eng);
    sex.execute([&]() noexcept {
        auto f_wd = br_od.finalize_destroy();
        C_CHECK(!f_wd.has_value() && f_wd.error() == Error::would_deadlock);
        worker_checked.store(true, std::memory_order_release);
    });
    while (!worker_checked.load(std::memory_order_acquire)) {
        std::this_thread::yield();
    }

    // C-5③: After rollback to kDraining, direct finalize_destroy() returns busy (not stuck in kStopped),
    // allow_cq_access_ is restored so trigger_pump() drains, and re-quiesce + finalize_destroy() succeeds!
    auto f_busy = br_od.finalize_destroy();
    C_CHECK(!f_busy.has_value() && f_busy.error() == Error::busy);
    ioc.restart();
    bool re_stopped = false;
    br_od.async_close_and_quiesce([&](std::error_code ec) {
        C_CHECK(!ec);
        re_stopped = true;
    });
    ioc.run();
    C_CHECK(re_stopped);
    C_CHECK(br_od.finalize_destroy().has_value());
    // C-5④: Idempotent second call -> Status::ok()
    C_CHECK(br_od.finalize_destroy().has_value());

    C_CHECK(gate.close().has_value());
    C_CHECK(eng.request_close().has_value());
    C_CHECK(eng.close().has_value());
    std::printf("[PASS] C-5 finalize_destroy_l0_paths\n");
}

// ---------------------------------------------------------------------------
// C-6: intrusive_executor Phase 1 Quiesce tail-post + nested erased strand
// ---------------------------------------------------------------------------
void test_c6_intrusive_executor_quiesce_and_nested_strand() {
    EngineConfig ecfg{};
    ecfg.compute_threads = 2u;
    auto eng_r = Engine::create(ecfg);
    C_CHECK(eng_r.has_value());
    Engine eng = std::move(*eng_r);

    auto gate_r = ByteGate::create(eng, 1024, 256, true);
    C_CHECK(gate_r.has_value());
    ByteGate gate = std::move(*gate_r);

    auto hold = sluice::asio::try_acquire(gate, LaneClass::fast, 1024);
    C_CHECK(hold.has_value());

    auto iex = sluice::asio::make_intrusive_executor(eng);
    ::asio::any_io_executor nested(::asio::make_strand(::asio::any_io_executor(iex)));

    std::atomic<bool> tail_done{false};
    sluice::asio::AcquireExOptions ao{};
    sluice::asio::async_acquire_ex(
        gate, LaneClass::fast, 64, ao,
        ::asio::bind_executor(nested, [&](std::error_code ec, Lease l) {
            C_CHECK(ec || l.valid());
            if (l.valid()) {
                C_CHECK(l.reset().has_value());
            }
            tail_done.store(true, std::memory_order_release);
        }));

    // Request engine close while op is tracked & pending; then release hold -> tail completion must run!
    C_CHECK(eng.request_close().has_value());
    C_CHECK(hold->reset().has_value());
    while (!tail_done.load(std::memory_order_acquire)) {
        std::this_thread::yield();
    }

    C_CHECK(gate.close().has_value());
    C_CHECK(eng.close().has_value());
    std::printf("[PASS] C-6 intrusive_executor_quiesce_and_nested_strand\n");
}

// ---------------------------------------------------------------------------
// C-7: wake_fn 0 post / 0 lock / 0 slc_* + external_wake_notifier + watcher trigger_pump
// ---------------------------------------------------------------------------
void test_c7_wake_fn_and_external_notifier() {
    EngineConfig ecfg{};
    ecfg.compute_threads = 2u;
    auto eng_r = Engine::create(ecfg);
    C_CHECK(eng_r.has_value());
    Engine eng = std::move(*eng_r);

    auto gate_r = ByteGate::create(eng, 1024, 256, true);
    C_CHECK(gate_r.has_value());
    ByteGate gate = std::move(*gate_r);

    // Test both io_context::executor_type and strand<io_context::executor_type>
    {
        ::asio::io_context ioc;
        auto st = ::asio::make_strand(ioc.get_executor());

        struct Watcher {
            std::atomic<bool> stop{false};
            std::atomic<uint64_t> wakes{0u};
            std::mutex mu;
            std::condition_variable cv;
        } w;

        sluice::asio::CqBridgeConfig cfg{};
        cfg.fallback_poll_interval = std::chrono::milliseconds{500};
        cfg.external_wake_notifier = [](void* ctx) noexcept {
            auto* self = static_cast<Watcher*>(ctx);
            self->wakes.fetch_add(1u, std::memory_order_release);
            // Non-blocking try_lock notify (0 slc_*, 0 asio::post)
            std::unique_lock<std::mutex> lk(self->mu, std::try_to_lock);
            if (lk.owns_lock()) {
                self->cv.notify_one();
            }
        };
        cfg.external_wake_notifier_ctx = &w;

        auto br_r = sluice::asio::make_cq_bridge(st, cfg);
        C_CHECK(br_r.has_value());
        auto br = std::move(*br_r);

        std::thread watcher_thr([&]() {
            uint64_t seen = 0u;
            while (!w.stop.load(std::memory_order_acquire)) {
                uint64_t cur = w.wakes.load(std::memory_order_acquire);
                if (cur != seen) {
                    seen = cur;
                    br.trigger_pump();
                } else {
                    std::unique_lock<std::mutex> lk(w.mu);
                    w.cv.wait_for(lk, std::chrono::milliseconds(5));
                }
            }
        });

        auto hold = sluice::asio::try_acquire(gate, LaneClass::fast, 1024);
        C_CHECK(hold.has_value());

        bool op_done = false;
        sluice::asio::AcquireExOptions ao{};
        sluice::asio::async_acquire_ex(
            gate, br, LaneClass::fast, 64, ao,
            ::asio::bind_executor(st, [&](std::error_code ec, Lease l) {
                C_CHECK(!ec && l.valid());
                C_CHECK(l.reset().has_value());
                op_done = true;
            }));

        C_CHECK(hold->reset().has_value());
        ioc.run();
        C_CHECK(op_done);
        C_CHECK(br.wake_fn_calls() > 0u);
        C_CHECK(w.wakes.load(std::memory_order_acquire) > 0u);

        w.stop.store(true, std::memory_order_release);
        {
            std::lock_guard<std::mutex> lk(w.mu);
            w.cv.notify_all();
        }
        watcher_thr.join();

        ioc.restart();
        bool shut = false;
        br.async_shutdown([&](std::error_code ec) { C_CHECK(!ec); shut = true; });
        ioc.run();
        C_CHECK(shut);
    }

    C_CHECK(gate.close().has_value());
    C_CHECK(eng.request_close().has_value());
    C_CHECK(eng.close().has_value());
    std::printf("[PASS] C-7 wake_fn_and_external_notifier\n");
}

// ---------------------------------------------------------------------------
// C-8: R1 Review Regressions (P2-B01..B07, P2-M01, P2-M02, P2-M04)
// ---------------------------------------------------------------------------
void test_r1_p2_block_regressions() {
    // P2-B05 compile-time guard: io_context::executor_type is NOT default-constructible
    static_assert(!std::is_default_constructible_v<::asio::io_context::executor_type>,
                  "io_context::executor_type must not be default-constructible (P2-B05)");

    // P2-B01: batch_wait with 0 waiters MUST NEVER call slc_cq_drain during close!
    {
        ::asio::io_context ioc;
        sluice::asio::CqBridgeConfig cfg{};
        cfg.mode = sluice::asio::CqBridgeMode::batch_wait;
        auto br_r = sluice::asio::make_cq_bridge(ioc, cfg);
        C_CHECK(br_r.has_value());
        auto br = std::move(*br_r);

        CqNode n1{};
        C_CHECK(slc_cq_post(br.native_cq(), n1.raw(), nullptr, 777u, SLC_OK) == SLC_OK);
        bool busy_seen = false;
        br.async_close_and_quiesce([&](std::error_code ec) {
            C_CHECK(ec == sluice::asio::make_error_code(SLC_ERR_BUSY));
            busy_seen = true;
        });
        ioc.run();
        C_CHECK(busy_seen);
        // Zero slc_cq_drain calls when no waiter was ever registered!
        C_CHECK(br.cq_drain_calls() == 0u);

        // Drain via real waiter, then close & destroy
        ioc.restart();
        CqEvent buf[2];
        bool drained = false;
        br.async_wait_batch(Span<CqEvent>(buf, 2u), [&](std::error_code ec, CqDrainResult res) {
            C_CHECK(!ec && res.size() == 1u && res.events[0].user_tag() == 777u);
            drained = true;
        });
        ioc.run();
        C_CHECK(drained);

        ioc.restart();
        bool shut = false;
        br.async_shutdown([&](std::error_code ec) { C_CHECK(!ec); shut = true; });
        ioc.run();
        C_CHECK(shut);
    }

    // P2-B02: Move bridge AFTER initiating async_shutdown and BEFORE running ioc!
    // Moved-to bridge MUST be genuinely destroyed (not left in kStopped / dangling this).
    {
        ::asio::io_context ioc;
        sluice::asio::CqBridgeConfig cfg{};
        cfg.mode = sluice::asio::CqBridgeMode::batch_wait;
        auto br_r = sluice::asio::make_cq_bridge(ioc, cfg);
        C_CHECK(br_r.has_value());

        bool shut = false;
        std::optional<sluice::asio::CqAsioBridge> moved_br;
        {
            auto br_src = std::move(*br_r);
            br_src.async_shutdown([&](std::error_code ec) {
                C_CHECK(!ec);
                shut = true;
            });
            moved_br.emplace(std::move(br_src));
            // br_src destroyed right here BEFORE ioc.run()!
        }
        ioc.run();
        C_CHECK(shut);
        C_CHECK(moved_br->native_cq() == nullptr);
        C_CHECK(moved_br->finalize_destroy().has_value());
    }

    // P2-B03: Concurrent native_cq() / cq_ref() reads while async_shutdown destroys CQ (TSan clean)
    {
        ::asio::io_context ioc;
        sluice::asio::CqBridgeConfig cfg{};
        cfg.mode = sluice::asio::CqBridgeMode::batch_wait;
        auto br_r = sluice::asio::make_cq_bridge(ioc, cfg);
        C_CHECK(br_r.has_value());
        auto br = std::move(*br_r);

        std::atomic<bool> stop_reader{false};
        std::thread reader([&]() {
            while (!stop_reader.load(std::memory_order_acquire)) {
                (void)br.native_cq();
                (void)br.cq_ref();
            }
        });
        bool shut = false;
        br.async_shutdown([&](std::error_code ec) { C_CHECK(!ec); shut = true; });
        ioc.run();
        stop_reader.store(true, std::memory_order_release);
        reader.join();
        C_CHECK(shut);
        C_CHECK(br.native_cq() == nullptr);
    }

    // P2-B04: Calling synchronous br.shutdown() from inside br.strand() MUST return would_deadlock!
    {
        ::asio::io_context ioc;
        auto br_r = sluice::asio::make_cq_bridge(ioc);
        C_CHECK(br_r.has_value());
        auto br = std::move(*br_r);

        bool checked = false;
        ::asio::post(br.strand(), [&]() {
            auto st = br.shutdown();
            C_CHECK(!st.has_value() && st.error() == Error::would_deadlock);
            checked = true;
        });
        ioc.run();
        C_CHECK(checked);

        ioc.restart();
        bool shut = false;
        br.async_shutdown([&](std::error_code ec) { C_CHECK(!ec); shut = true; });
        ioc.run();
        C_CHECK(shut);
    }

    // P2-B05 & P2-B06 & P2-M04: Coroutine bridge entrypoints on non-default-constructible executor
    // AND strand B isolation (unbound co_await resumes on strand B, NOT bridge A!)
#if defined(ASIO_HAS_CO_AWAIT)
    {
        ::asio::io_context ioc;
        auto strand_a = ::asio::make_strand(ioc.get_executor());
        auto strand_b = ::asio::make_strand(ioc.get_executor());

        sluice::asio::CqBridgeConfig cfg{};
        cfg.mode = sluice::asio::CqBridgeMode::batch_wait;
        auto br_r = sluice::asio::make_cq_bridge(strand_a, cfg);
        C_CHECK(br_r.has_value());
        auto br = std::move(*br_r);

        CqNode n1{};
        C_CHECK(slc_cq_post(br.native_cq(), n1.raw(), nullptr, 42u, SLC_OK) == SLC_OK);

        bool coro_done = false;
        ::asio::co_spawn(
            strand_b,
            [&]() -> ::asio::awaitable<void> {
                C_CHECK(strand_b.running_in_this_thread());
                CqEvent buf[2];
                auto res = co_await br.async_wait_batch(Span<CqEvent>(buf, 2u), ::asio::use_awaitable);
                C_CHECK(strand_b.running_in_this_thread());
                C_CHECK(res.size() == 1u && res.events[0].user_tag() == 42u);

                co_await br.async_shutdown(::asio::use_awaitable);
                C_CHECK(strand_b.running_in_this_thread());
                coro_done = true;
            },
            ::asio::detached);
        ioc.run();
        C_CHECK(coro_done);
    }

    // Integ-M-02: Coroutine preflight rejection via ::asio::async_initiate preserves authentic
    // token result transformation for redirect_error, append (trailing value), and prepend (leading value).
    {
        ::asio::io_context ioc;
        sluice::asio::CqAsioBridge empty_br{};
        bool redir_ok = false;
        ::asio::co_spawn(
            ioc,
            [&]() -> ::asio::awaitable<void> {
                std::error_code ec{};
                CqEvent buf[2];
                auto res = co_await empty_br.async_wait_batch(
                    Span<CqEvent>(buf, 2u),
                    ::asio::redirect_error(::asio::use_awaitable, ec));
                C_CHECK(ec == sluice::asio::make_error_code(SLC_ERR_INVALID_ARG));
                C_CHECK(res.size() == 0u);
                redir_ok = true;
            },
            ::asio::detached);
        ioc.run();
        C_CHECK(redir_ok);
    }
#endif

    // P2-B07: Consecutive batch_wait uses pre-allocated BridgeState pools (0 live_staged_batches leak)
    {
        ::asio::io_context ioc;
        sluice::asio::CqBridgeConfig cfg{};
        cfg.mode = sluice::asio::CqBridgeMode::batch_wait;
        auto br_r = sluice::asio::make_cq_bridge(ioc, cfg);
        C_CHECK(br_r.has_value());
        auto br = std::move(*br_r);

        CqNode node{};
        CqEvent buf[2];
        for (int i = 0; i < 16; ++i) {
            ioc.restart();
            C_CHECK(slc_cq_post(br.native_cq(), node.raw(), nullptr, static_cast<uint64_t>(i + 1), SLC_OK) == SLC_OK);
            bool got = false;
            br.async_wait_batch(
                Span<CqEvent>(buf, 2u),
                ::asio::bind_executor(ioc.get_executor(), [&](std::error_code ec, CqDrainResult res) {
                    C_CHECK(!ec && res.size() == 1u);
                    C_CHECK(res.events[0].user_tag() == static_cast<uint64_t>(i + 1));
                    got = true;
                }));
            ioc.run();
            C_CHECK(got);
        }
#if defined(SLUICE_ENABLE_TEST_HOOKS)
        C_CHECK(sluice::asio::detail::test_cq_bridge_live_staged_batches().load(std::memory_order_acquire) == 0);
#endif
        ioc.restart();
        bool shut = false;
        br.async_shutdown([&](std::error_code ec) { C_CHECK(!ec); shut = true; });
        ioc.run();
        C_CHECK(shut);
    }

    // P2-M01 + integ-B4: Terminal async_shutdown/async_close_and_quiesce on empty or destroyed bridge:
    // (1) Without bound executor -> MUST throw SLC_ERR_INVALID_ARG synchronously (NEVER use system_executor{}).
    // (2) With bound executor -> MUST post asynchronously on the bound executor (NEVER invoke synchronously on initiating stack).
    {
        ::asio::io_context ioc;
        sluice::asio::CqAsioBridge empty_br{};

        // (1a) Unbound empty bridge -> explicit synchronous rejection
        int unbound_cb = 0;
        bool unbound_threw = false;
        try {
            empty_br.async_shutdown([&](std::error_code) { ++unbound_cb; });
        } catch (const ::asio::system_error& e) {
            unbound_threw = (e.code() == sluice::asio::make_error_code(SLC_ERR_INVALID_ARG));
        }
        C_CHECK(unbound_threw);
        C_CHECK(unbound_cb == 0);

        // (1b) Unbound already-destroyed bridge -> explicit synchronous rejection
        auto live_r = sluice::asio::make_cq_bridge(ioc);
        C_CHECK(live_r.has_value());
        auto destroyed_br = std::move(*live_r);
        bool first_shut = false;
        destroyed_br.async_shutdown([&](std::error_code ec) { C_CHECK(!ec); first_shut = true; });
        ioc.run();
        C_CHECK(first_shut);
        ioc.restart();

        int destroyed_unbound_cb = 0;
        bool destroyed_unbound_threw = false;
        try {
            destroyed_br.async_shutdown([&](std::error_code) { ++destroyed_unbound_cb; });
        } catch (const ::asio::system_error& e) {
            destroyed_unbound_threw = (e.code() == sluice::asio::make_error_code(SLC_ERR_INVALID_ARG));
        }
        C_CHECK(destroyed_unbound_threw);
        C_CHECK(destroyed_unbound_cb == 0);

        // (2a) Bound empty bridge -> posts asynchronously on bound ioc, NEVER sync on initiating stack!
        bool in_call = true;
        bool invoked_sync = false;
        int bound_empty_cb = 0;
        empty_br.async_shutdown(::asio::bind_executor(ioc.get_executor(), [&](std::error_code ec) {
            C_CHECK(!ec);
            if (in_call) {
                invoked_sync = true;
            }
            ++bound_empty_cb;
        }));
        in_call = false;
        C_CHECK(!invoked_sync);
        C_CHECK(bound_empty_cb == 0);
        ioc.run();
        C_CHECK(bound_empty_cb == 1);

        // (2b) Bound already-destroyed bridge -> posts asynchronously on bound ioc!
        ioc.restart();
        in_call = true;
        int bound_destroyed_cb = 0;
        destroyed_br.async_shutdown(::asio::bind_executor(ioc.get_executor(), [&](std::error_code ec) {
            C_CHECK(!ec);
            if (in_call) {
                invoked_sync = true;
            }
            ++bound_destroyed_cb;
        }));
        in_call = false;
        C_CHECK(!invoked_sync);
        C_CHECK(bound_destroyed_cb == 0);
        ioc.run();
        C_CHECK(bound_destroyed_cb == 1);
    }

    // P2-M02: BatchCancelProxy post failure -> fallback timer tick MUST still evict cancelled waiter!
#if defined(SLUICE_ENABLE_TEST_HOOKS)
    {
        ::asio::io_context ioc;
        sluice::asio::CqBridgeConfig cfg{};
        cfg.mode = sluice::asio::CqBridgeMode::batch_wait;
        cfg.fallback_poll_interval = std::chrono::milliseconds{2};
        auto br_r = sluice::asio::make_cq_bridge(ioc, cfg);
        C_CHECK(br_r.has_value());
        auto br = std::move(*br_r);

        ::asio::cancellation_signal sig;
        CqEvent buf[2];
        bool cancelled_seen = false;
        br.async_wait_batch(
            Span<CqEvent>(buf, 2u),
            ::asio::bind_cancellation_slot(
                sig.slot(),
                ::asio::bind_executor(ioc.get_executor(), [&](std::error_code ec, CqDrainResult) {
                    C_CHECK(ec == sluice::asio::make_error_code(SLC_ERR_CANCELLED));
                    cancelled_seen = true;
                })));
        // Run until waiter is parked, then fail the cancel post and emit cancellation
        ::asio::post(br.strand(), [&]() {
            sluice::asio::detail::test_cq_bridge_fail_next_cancel_post().store(true, std::memory_order_release);
            sig.emit(::asio::cancellation_type::terminal);
        });
        ioc.run();
        C_CHECK(cancelled_seen);

        ioc.restart();
        bool shut = false;
        br.async_shutdown([&](std::error_code ec) { C_CHECK(!ec); shut = true; });
        ioc.run();
        C_CHECK(shut);
    }
#endif

    std::printf("[PASS] C-8 r1_p2_block_regressions\n");
}

// ============================================================================
// C-9: R2 Regressions (P1-R2-B01, B04, B05, M02, Integ-M-01, Integ-M-02, Integ-MC-01)
// ============================================================================
struct CountingAllocState {
    std::atomic<uint64_t> allocs{0u};
    std::atomic<uint64_t> deallocs{0u};
    std::atomic<uint64_t> large_allocs{0u};
    std::atomic<uint64_t> large_deallocs{0u};
};

template <typename T>
struct CountingBatchAlloc {
    using value_type = T;
    CountingAllocState* st = nullptr;
    CountingBatchAlloc() noexcept = default;
    explicit CountingBatchAlloc(CountingAllocState* s) noexcept : st(s) {}
    template <typename U>
    CountingBatchAlloc(const CountingBatchAlloc<U>& o) noexcept : st(o.st) {}
    T* allocate(std::size_t n) {
        if (st) {
            st->allocs.fetch_add(1u, std::memory_order_relaxed);
            if (sizeof(T) * n > 1024u) {
                st->large_allocs.fetch_add(1u, std::memory_order_relaxed);
            }
        }
        return std::allocator<T>{}.allocate(n);
    }
    void deallocate(T* p, std::size_t n) noexcept {
        if (st) {
            st->deallocs.fetch_add(1u, std::memory_order_relaxed);
            if (sizeof(T) * n > 1024u) {
                st->large_deallocs.fetch_add(1u, std::memory_order_relaxed);
            }
        }
        std::allocator<T>{}.deallocate(p, n);
    }
    template <typename U>
    bool operator==(const CountingBatchAlloc<U>& o) const noexcept { return st == o.st; }
    template <typename U>
    bool operator!=(const CountingBatchAlloc<U>& o) const noexcept { return st != o.st; }
};

template <typename T>
struct FailOnceBatchAlloc {
    using value_type = T;
    std::atomic<int>* fail_remaining = nullptr;

    explicit FailOnceBatchAlloc(std::atomic<int>* fr = nullptr) noexcept : fail_remaining(fr) {}
    template <typename U>
    FailOnceBatchAlloc(const FailOnceBatchAlloc<U>& o) noexcept : fail_remaining(o.fail_remaining) {}

    T* allocate(std::size_t n) {
        if (fail_remaining != nullptr) {
            int cur = fail_remaining->load(std::memory_order_acquire);
            while (cur > 0) {
                if (fail_remaining->compare_exchange_weak(cur, cur - 1, std::memory_order_acq_rel)) {
                    throw std::bad_alloc();
                }
            }
        }
        return std::allocator<T>{}.allocate(n);
    }
    void deallocate(T* p, std::size_t n) noexcept {
        std::allocator<T>{}.deallocate(p, n);
    }
    template <typename U>
    bool operator==(const FailOnceBatchAlloc<U>& o) const noexcept {
        return fail_remaining == o.fail_remaining;
    }
    template <typename U>
    bool operator!=(const FailOnceBatchAlloc<U>& o) const noexcept {
        return fail_remaining != o.fail_remaining;
    }
};

#if defined(ASIO_HAS_CO_AWAIT)
struct TestAppend7Token {
    ::asio::use_awaitable_t<> inner;
    int tail;
};
struct TestPrepend7Token {
    ::asio::use_awaitable_t<> inner;
    int head;
};
#endif

} // namespace

#if defined(ASIO_HAS_CO_AWAIT)
namespace asio {
template <typename... Args>
struct async_result<TestAppend7Token, void(Args...)> {
    using TupleT = std::tuple<std::decay_t<Args>..., int>;
    using inner_result = async_result<use_awaitable_t<>, void(TupleT)>;
    using return_type = typename inner_result::return_type;

    template <typename Initiation, typename... InitArgs>
    static return_type initiate(Initiation&& init, TestAppend7Token tok, InitArgs&&... args) {
        int tail_v = tok.tail;
        return async_initiate<use_awaitable_t<>, void(TupleT)>(
            [init = std::forward<Initiation>(init), tail_v](auto&& h, auto&&... ia) mutable {
                std::move(init)(
                    [h = std::forward<decltype(h)>(h), tail_v](Args... a) mutable {
                        std::move(h)(TupleT{std::move(a)..., tail_v});
                    },
                    std::forward<decltype(ia)>(ia)...);
            },
            tok.inner,
            std::forward<InitArgs>(args)...);
    }
};

template <typename... Args>
struct async_result<TestPrepend7Token, void(Args...)> {
    using TupleT = std::tuple<int, std::decay_t<Args>...>;
    using inner_result = async_result<use_awaitable_t<>, void(TupleT)>;
    using return_type = typename inner_result::return_type;

    template <typename Initiation, typename... InitArgs>
    static return_type initiate(Initiation&& init, TestPrepend7Token tok, InitArgs&&... args) {
        int head_v = tok.head;
        return async_initiate<use_awaitable_t<>, void(TupleT)>(
            [init = std::forward<Initiation>(init), head_v](auto&& h, auto&&... ia) mutable {
                std::move(init)(
                    [h = std::forward<decltype(h)>(h), head_v](Args... a) mutable {
                        std::move(h)(TupleT{head_v, std::move(a)...});
                    },
                    std::forward<decltype(ia)>(ia)...);
            },
            tok.inner,
            std::forward<InitArgs>(args)...);
    }
};
} // namespace asio
#endif

namespace {

void test_c9_r2_block_and_integ_regressions() {
    using namespace sluice::cxx;

    // P1-R2-B01 [real trigger]: synchronous bridge.shutdown() from external thread with active I/O runner
    // MUST succeed (NOT return SLC_ERR_NO_MEM from temporary PromiseGuard dtor) and finalize_destroy!
    {
        ::asio::io_context ioc;
        auto work = ::asio::make_work_guard(ioc);
        std::thread runner([&]() { ioc.run(); });

        sluice::asio::CqBridgeConfig cfg{};
        cfg.mode = sluice::asio::CqBridgeMode::batch_wait;
        auto br_r = sluice::asio::make_cq_bridge(ioc, cfg);
        C_CHECK(br_r.has_value());
        auto br = std::move(*br_r);
        C_CHECK(br.native_cq() != nullptr);

        auto st = br.shutdown();
        C_CHECK(st.has_value());
        C_CHECK(br.native_cq() == nullptr);
        // Second shutdown() is idempotent ok on already-destroyed bridge.
        C_CHECK(br.shutdown().has_value());

        work.reset();
        runner.join();
    }

    // P1-R2-B04: Real ::asio::post throwing in deliver_batch (via FailOnceBatchAlloc on Sluice executor)
    // with MOVE-ONLY handler MUST return events to undelivered_list_ and deliver SLC_ERR_NO_MEM ONCE!
    {
        EngineConfig ecfg{};
        ecfg.compute_threads = 2u;
        auto eng_r = Engine::create(ecfg);
        C_CHECK(eng_r.has_value());
        Engine eng = std::move(*eng_r);
        auto slc_ex = sluice::asio::make_executor(eng);

        ::asio::io_context ioc;
        sluice::asio::CqBridgeConfig cfg{};
        cfg.mode = sluice::asio::CqBridgeMode::batch_wait;
        auto br_r = sluice::asio::make_cq_bridge(ioc, cfg);
        C_CHECK(br_r.has_value());
        auto br = std::move(*br_r);

        CqNode n1{};
        C_CHECK(slc_cq_post(br.native_cq(), n1.raw(), nullptr, 777u, SLC_OK) == SLC_OK);

        std::atomic<int> fail_once{1};
        auto move_only_token = std::make_unique<int>(99);
        std::atomic<int> err_calls{0};
        std::atomic<int> got_no_mem{0};
        CqEvent buf[2];
        br.async_wait_batch(
            Span<CqEvent>(buf, 2u),
            ::asio::bind_allocator(
                FailOnceBatchAlloc<char>(&fail_once),
                ::asio::bind_executor(
                    slc_ex,
                    [tok = std::move(move_only_token), &err_calls, &got_no_mem](
                        std::error_code ec, CqDrainResult res) {
                        C_CHECK(tok && *tok == 99);
                        C_CHECK(res.size() == 0u);
                        if (ec == sluice::asio::make_error_code(SLC_ERR_NO_MEM)) {
                            got_no_mem.fetch_add(1, std::memory_order_release);
                        }
                        err_calls.fetch_add(1, std::memory_order_release);
                    })));
        ioc.run();
        while (err_calls.load(std::memory_order_acquire) == 0) {
            std::this_thread::yield();
        }
        C_CHECK(err_calls.load(std::memory_order_acquire) == 1);
        C_CHECK(got_no_mem.load(std::memory_order_acquire) == 1);

        CqEvent recovered[2];
        const std::size_t rec_n = br.drain_undelivered(Span<CqEvent>(recovered, 2u));
        C_CHECK(rec_n == 1u && recovered[0].user_tag() == 777u);

        ioc.restart();
        bool shut = false;
        br.async_shutdown([&](std::error_code ec) { C_CHECK(!ec); shut = true; });
        ioc.run();
        C_CHECK(shut);
        C_CHECK(eng.request_close().has_value());
        C_CHECK(eng.close().has_value());
    }

    // P1-R2-B05 + P1b-R3-B2 + p1b-R4-04 + P1b-R3-N1: Multi-threaded io_context runners to
    // create true concurrent overlap between bridge strand and cancel_strand releasing two
    // generations of BatchCancelRef, asserting SLC_ERR_CANCELLED on every cancelled waiter!
    {
        ::asio::io_context ioc;
        auto work = ::asio::make_work_guard(ioc);
        std::thread runner1([&]() { ioc.run(); });
        std::thread runner2([&]() { ioc.run(); });

        sluice::asio::CqBridgeConfig cfg{};
        cfg.mode = sluice::asio::CqBridgeMode::batch_wait;
        cfg.fallback_poll_interval = std::chrono::milliseconds{1};
        auto br_r = sluice::asio::make_cq_bridge(ioc, cfg);
        C_CHECK(br_r.has_value());
        auto br = std::move(*br_r);

        auto cancel_strand = ::asio::make_strand(ioc.get_executor());
        for (int i = 0; i < 48; ++i) {
            auto sig = std::make_shared<::asio::cancellation_signal>();
            auto done = std::make_shared<std::atomic<bool>>(false);
            auto buf = std::make_shared<std::array<CqEvent, 2>>();
            ::asio::post(cancel_strand, [&, sig, done, buf]() {
                br.async_wait_batch(
                    Span<CqEvent>(buf->data(), buf->size()),
                    ::asio::bind_cancellation_slot(
                        sig->slot(),
                        ::asio::bind_executor(cancel_strand, [done, buf](std::error_code ec, CqDrainResult) {
                            C_CHECK(ec == sluice::asio::make_error_code(SLC_ERR_CANCELLED));
                            done->store(true, std::memory_order_release);
                        })));
                sig->emit(::asio::cancellation_type::terminal);
            });
            const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
            while (!done->load(std::memory_order_acquire) &&
                   std::chrono::steady_clock::now() < deadline) {
                std::this_thread::yield();
            }
            C_CHECK(done->load(std::memory_order_acquire));
        }

        // p1-M2: Deterministic overlapping-generation proof: pause generation N's LAST
        // BatchCancelRef::reset() (while refs==1) on a non-L0 hook, let generation N+1 allocate
        // its BatchCancelState before releasing N, and assert BOTH generations are simultaneously
        // alive in DISTINCT slots (no premature reuse)!
#if defined(SLUICE_ENABLE_TEST_HOOKS)
        {
            static std::atomic<const void*> g_gen_n_ptr{nullptr};
            static std::atomic<const void*> g_gen_n1_ptr{nullptr};
            static std::atomic<bool> g_n_paused{false};
            static std::atomic<bool> g_n_release_go{false};
            static std::atomic<int> g_alloc_seq{0};
            g_gen_n_ptr.store(nullptr, std::memory_order_relaxed);
            g_gen_n1_ptr.store(nullptr, std::memory_order_relaxed);
            g_n_paused.store(false, std::memory_order_relaxed);
            g_n_release_go.store(false, std::memory_order_relaxed);
            g_alloc_seq.store(0, std::memory_order_relaxed);

            sluice::asio::detail::test_batch_cancel_state_allocated_hook().store(
                [](const void* p) {
                    const int seq = g_alloc_seq.fetch_add(1, std::memory_order_acq_rel);
                    if (seq == 0) {
                        g_gen_n_ptr.store(p, std::memory_order_release);
                    } else if (seq == 1) {
                        g_gen_n1_ptr.store(p, std::memory_order_release);
                    }
                },
                std::memory_order_release);

            sluice::asio::detail::test_batch_cancel_ref_before_release_hook().store(
                [](const void* p, uint32_t refs_before) {
                    if (refs_before == 1u &&
                        p == g_gen_n_ptr.load(std::memory_order_acquire) &&
                        !g_n_paused.exchange(true, std::memory_order_acq_rel)) {
                        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
                        while (!g_n_release_go.load(std::memory_order_acquire) &&
                               std::chrono::steady_clock::now() < deadline) {
                            std::this_thread::yield();
                        }
                    }
                },
                std::memory_order_release);

            auto strand_n = ::asio::make_strand(ioc.get_executor());
            auto strand_n1 = ::asio::make_strand(ioc.get_executor());
            auto sig_n = std::make_shared<::asio::cancellation_signal>();
            auto sig_n1 = std::make_shared<::asio::cancellation_signal>();
            std::array<CqEvent, 2> buf_n{}, buf_n1{};
            std::atomic<bool> done_n{false};
            std::atomic<bool> done_n1{false};

            ::asio::post(strand_n, [&]() {
                br.async_wait_batch(
                    Span<CqEvent>(buf_n.data(), buf_n.size()),
                    ::asio::bind_cancellation_slot(
                        sig_n->slot(),
                        ::asio::bind_executor(strand_n, [&](std::error_code ec, CqDrainResult) {
                            C_CHECK(ec == sluice::asio::make_error_code(SLC_ERR_CANCELLED));
                            done_n.store(true, std::memory_order_release);
                        })));
                sig_n->emit(::asio::cancellation_type::terminal);
            });

            // Wait until generation N reaches its final BatchCancelRef release (paused with refs==1)
            const auto d1 = std::chrono::steady_clock::now() + std::chrono::seconds(2);
            while (!g_n_paused.load(std::memory_order_acquire) &&
                   std::chrono::steady_clock::now() < d1) {
                std::this_thread::yield();
            }
            C_CHECK(g_n_paused.load(std::memory_order_acquire));

            // Launch generation N+1 on its own strand while generation N's slot is STILL alive!
            ::asio::post(strand_n1, [&]() {
                br.async_wait_batch(
                    Span<CqEvent>(buf_n1.data(), buf_n1.size()),
                    ::asio::bind_cancellation_slot(
                        sig_n1->slot(),
                        ::asio::bind_executor(strand_n1, [&](std::error_code ec, CqDrainResult) {
                            C_CHECK(ec == sluice::asio::make_error_code(SLC_ERR_CANCELLED));
                            done_n1.store(true, std::memory_order_release);
                        })));
                sig_n1->emit(::asio::cancellation_type::terminal);
            });

            const auto d2 = std::chrono::steady_clock::now() + std::chrono::seconds(2);
            while (g_gen_n1_ptr.load(std::memory_order_acquire) == nullptr &&
                   std::chrono::steady_clock::now() < d2) {
                std::this_thread::yield();
            }
            const void* ptr_n = g_gen_n_ptr.load(std::memory_order_acquire);
            const void* ptr_n1 = g_gen_n1_ptr.load(std::memory_order_acquire);
            C_CHECK(ptr_n != nullptr);
            C_CHECK(ptr_n1 != nullptr);
            // Generation N+1 MUST occupy a distinct slot while generation N is still alive!
            C_CHECK(ptr_n != ptr_n1);

            // Unblock generation N's final release so both generations finish concurrently!
            g_n_release_go.store(true, std::memory_order_release);
            const auto d3 = std::chrono::steady_clock::now() + std::chrono::seconds(2);
            while ((!done_n.load(std::memory_order_acquire) ||
                    !done_n1.load(std::memory_order_acquire)) &&
                   std::chrono::steady_clock::now() < d3) {
                std::this_thread::yield();
            }
            C_CHECK(done_n.load(std::memory_order_acquire));
            C_CHECK(done_n1.load(std::memory_order_acquire));

            sluice::asio::detail::test_batch_cancel_ref_before_release_hook().store(
                nullptr, std::memory_order_release);
            sluice::asio::detail::test_batch_cancel_state_allocated_hook().store(
                nullptr, std::memory_order_release);
        }
#endif

        // Overlapping independent-signal stress: launch round N+1 immediately from inside
        // round N's completion handler across 2 io_context threads, asserting SLC_ERR_CANCELLED on every round.
        {
            std::atomic<int> completed{0};
            constexpr int kRounds = 32;
            struct OverlapDriver : std::enable_shared_from_this<OverlapDriver> {
                decltype(br)* br_ptr;
                decltype(cancel_strand) st;
                std::atomic<int>* completed_ptr;
                std::array<std::unique_ptr<::asio::cancellation_signal>, kRounds> sigs;
                std::array<std::array<CqEvent, 2>, kRounds> bufs;
                OverlapDriver(decltype(br)* bp, decltype(cancel_strand) s, std::atomic<int>* cp)
                    : br_ptr(bp), st(std::move(s)), completed_ptr(cp) {}
                void launch(int idx) {
                    if (idx >= kRounds) {
                        return;
                    }
                    sigs[static_cast<std::size_t>(idx)] = std::make_unique<::asio::cancellation_signal>();
                    auto* sig_p = sigs[static_cast<std::size_t>(idx)].get();
                    auto& b = bufs[static_cast<std::size_t>(idx)];
                    auto self = shared_from_this();
                    br_ptr->async_wait_batch(
                        Span<CqEvent>(b.data(), b.size()),
                        ::asio::bind_cancellation_slot(
                            sig_p->slot(),
                            ::asio::bind_executor(st, [self, idx](std::error_code ec, CqDrainResult) {
                                C_CHECK(ec == sluice::asio::make_error_code(SLC_ERR_CANCELLED));
                                self->completed_ptr->fetch_add(1, std::memory_order_release);
                                self->launch(idx + 1);
                            })));
                    sig_p->emit(::asio::cancellation_type::terminal);
                }
            };
            auto drv = std::make_shared<OverlapDriver>(&br, cancel_strand, &completed);
            ::asio::post(cancel_strand, [drv]() { drv->launch(0); });
            const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
            while (completed.load(std::memory_order_acquire) < kRounds &&
                   std::chrono::steady_clock::now() < deadline) {
                std::this_thread::yield();
            }
            C_CHECK(completed.load(std::memory_order_acquire) == kRounds);
        }

        // P1b-R3-N1: verify first shutdown() destroys CQ directly (phase -> kDestroyed, native_cq == nullptr).
        C_CHECK(br.native_cq() != nullptr);
        C_CHECK(br.shutdown().has_value());
        C_CHECK(br.native_cq() == nullptr);
        C_CHECK(br.finalize_destroy().has_value());
        work.reset();
        runner1.join();
        runner2.join();
    }

    // P1b-R3-B1: deliver_error() MUST NOT swallow completion when HandlerAlloc throws
    // (1) direct error (empty out_buf) with FailOnceBatchAlloc{1}, AND
    // (2) batch post fail + error post fail with FailOnceBatchAlloc{2} (events reclaimed once)!
    {
        EngineConfig ecfg{};
        ecfg.compute_threads = 2u;
        auto eng_r = Engine::create(ecfg);
        C_CHECK(eng_r.has_value());
        Engine eng = std::move(*eng_r);
        ::asio::io_context ioc;
        sluice::asio::CqBridgeConfig cfg{};
        cfg.mode = sluice::asio::CqBridgeMode::batch_wait;
        cfg.fallback_poll_interval = std::chrono::milliseconds{1};
        auto br_r = sluice::asio::make_cq_bridge(ioc, cfg);
        C_CHECK(br_r.has_value());
        auto br = std::move(*br_r);

        // (1) Direct error (empty buffer) with FailOnceBatchAlloc{1} -> MUST deliver INVALID_ARG once!
        {
            std::atomic<int> fr{1};
            FailOnceBatchAlloc<char> alloc{&fr};
            int calls = 0;
            std::error_code got_ec{};
            br.async_wait_batch(
                Span<CqEvent>(nullptr, 0u),
                ::asio::bind_allocator(
                    alloc,
                    ::asio::bind_executor(ioc.get_executor(), [&](std::error_code ec, CqDrainResult) {
                        ++calls;
                        got_ec = ec;
                    })));
            ioc.run();
            C_CHECK(calls == 1);
            C_CHECK(got_ec == sluice::asio::make_error_code(SLC_ERR_INVALID_ARG));
        }

        // (2) Batch post fail (#1) + first error post fail (#2) with FailOnceBatchAlloc{2} ->
        // MUST deliver NO_MEM once AND preserve the event in undelivered_list_ exactly once!
        {
            ioc.restart();
            slc_cq_node_t node{};
            C_CHECK(slc_cq_node_init(&node, sizeof(node)) == SLC_OK);
            C_CHECK(slc_cq_post(br.native_cq(), &node, nullptr, 888u, SLC_OK) == SLC_OK);

            std::atomic<int> fr{2};
            FailOnceBatchAlloc<char> alloc{&fr};
            int calls = 0;
            std::error_code got_ec{};
            CqEvent buf[2];
            br.async_wait_batch(
                Span<CqEvent>(buf, 2u),
                ::asio::bind_allocator(
                    alloc,
                    ::asio::bind_executor(ioc.get_executor(), [&](std::error_code ec, CqDrainResult) {
                        ++calls;
                        got_ec = ec;
                    })));
            ioc.run();
            C_CHECK(calls == 1);
            C_CHECK(got_ec == sluice::asio::make_error_code(SLC_ERR_NO_MEM));
            C_CHECK(br.undelivered_events() == 1u);
            CqEvent rec[2];
            C_CHECK(br.drain_undelivered(Span<CqEvent>(rec, 2u)) == 1u);
            C_CHECK(rec[0].user_tag() == 888u);
        }

        ioc.restart();
        bool shut = false;
        br.async_shutdown([&](std::error_code ec) { C_CHECK(!ec); shut = true; });
        ioc.run();
        C_CHECK(shut);
        C_CHECK(eng.request_close().has_value());
        C_CHECK(eng.close().has_value());
    }

    // P1b-R3-B3: Stale wake_flag_ set between wake_flag_=false and slc_cq_drain() MUST NOT
    // cause async_shutdown() / async_close_and_quiesce() to return BUSY after last event drained;
    // AND reverse case: cap=1 with 2 queued events MUST return BUSY until 2nd event is drained!
#if defined(SLUICE_ENABLE_TEST_HOOKS)
    {
        ::asio::io_context ioc;
        sluice::asio::CqBridgeConfig cfg{};
        cfg.mode = sluice::asio::CqBridgeMode::batch_wait;
        cfg.fallback_poll_interval = std::chrono::milliseconds{5};
        auto br_r = sluice::asio::make_cq_bridge(ioc, cfg);
        C_CHECK(br_r.has_value());
        auto br = std::move(*br_r);

        static slc_cq_t g_b3_cq = nullptr;
        static slc_cq_node_t g_b3_node{};
        g_b3_cq = br.native_cq();
        C_CHECK(slc_cq_node_init(&g_b3_node, sizeof(g_b3_node)) == SLC_OK);
        sluice::asio::detail::test_cq_bridge_before_batch_drain_hook().store(
            []() {
                (void)slc_cq_post(g_b3_cq, &g_b3_node, nullptr, 303u, SLC_OK);
            },
            std::memory_order_release);

        CqEvent buf[4];
        bool got_ev = false;
        br.async_wait_batch(Span<CqEvent>(buf, 4u), [&](std::error_code ec, CqDrainResult res) {
            C_CHECK(!ec && res.size() == 1u && res.events[0].user_tag() == 303u);
            got_ev = true;
        });
        ioc.run();
        C_CHECK(got_ev);
        C_CHECK(br.undelivered_events() == 0u);

        // Finalizing async_shutdown() MUST succeed cleanly without extra trigger_pump()!
        ioc.restart();
        bool shut_b3 = false;
        br.async_shutdown([&](std::error_code ec) {
            C_CHECK(!ec);
            shut_b3 = true;
        });
        ioc.run();
        C_CHECK(shut_b3);

        // p1b-R4-02 + p1-M1: Verify cq_wake_dirty_ INDEPENDENTLY of native_cq_exposed_ (using
        // test_raw_cq_without_exposing so native_cq_exposed_ stays FALSE!), AND cover the
        // drain_on_strand() ALREADY-PARKED waiter cancel early-exit branch!
        {
            ioc.restart();
            sluice::asio::CqBridgeConfig cfg_slow = cfg;
            cfg_slow.fallback_poll_interval = std::chrono::milliseconds{500};
            auto br_r4_r = sluice::asio::make_cq_bridge(ioc, cfg_slow);
            C_CHECK(br_r4_r.has_value());
            auto br_r4 = std::move(*br_r4_r);
            C_CHECK(!br_r4.test_native_cq_exposed());
            C_CHECK(!br_r4.test_cq_wake_dirty());

            // Step 1: Actually park a waiter on the strand (empty CQ -> 1 drain returning 0).
            ::asio::cancellation_signal sig_r4;
            CqEvent buf_r4[2];
            bool cancelled_r4 = false;
            br_r4.async_wait_batch(
                Span<CqEvent>(buf_r4, 2u),
                ::asio::bind_cancellation_slot(
                    sig_r4.slot(),
                    ::asio::bind_executor(ioc.get_executor(), [&](std::error_code ec, CqDrainResult) {
                        C_CHECK(ec == sluice::asio::make_error_code(SLC_ERR_CANCELLED));
                        cancelled_r4 = true;
                    })));
            // Run just the RegisterClosure (1 ready op) so waiter is genuinely parked on strand!
            while (br_r4.cq_drain_calls() < 1u) {
                C_CHECK(ioc.run_one() > 0u);
            }
            C_CHECK(!cancelled_r4);
            C_CHECK(br_r4.cq_drain_calls() == 1u);

            // Step 2: Inject event 404 WITHOUT setting native_cq_exposed_!
            slc_cq_node_t n_r4{};
            C_CHECK(slc_cq_node_init(&n_r4, sizeof(n_r4)) == SLC_OK);
            C_CHECK(slc_cq_post(br_r4.test_raw_cq_without_exposing(), &n_r4, nullptr, 404u, SLC_OK) == SLC_OK);
            C_CHECK(!br_r4.test_native_cq_exposed());
            C_CHECK(br_r4.test_cq_wake_dirty());

            // Step 3: Fail BatchCancelProxy's post, emit cancel, then trigger_pump() -> enters
            // drain_on_strand()'s already-parked waiter cancel early-exit branch WITHOUT slc_cq_drain!
            sluice::asio::detail::test_cq_bridge_fail_next_cancel_post().store(true, std::memory_order_release);
            sig_r4.emit(::asio::cancellation_type::terminal);
            C_CHECK(br_r4.trigger_pump());
            while (!cancelled_r4) {
                C_CHECK(ioc.run_one() > 0u);
            }
            // Cancel early-exit MUST NOT have incremented cq_drain_calls AND MUST NOT clear cq_wake_dirty_!
            C_CHECK(br_r4.cq_drain_calls() == 1u);
            C_CHECK(br_r4.test_cq_wake_dirty());
            C_CHECK(!br_r4.test_native_cq_exposed());

            // Step 4: Non-finalizing close MUST report BUSY SOLELY because cq_wake_dirty_ is true
            // (native_cq_exposed_ is FALSE!).
            bool r4_busy = false;
            br_r4.async_close_and_quiesce([&](std::error_code ec) {
                r4_busy = (ec == sluice::asio::make_error_code(SLC_ERR_BUSY));
            });
            while (!r4_busy) {
                C_CHECK(ioc.run_one() > 0u);
            }
            C_CHECK(r4_busy);
            C_CHECK(br_r4.test_cq_wake_dirty());

            // Step 5: Real drain (cap=2, 1 event queued -> proves CQ empty) MUST deliver 404 and clear dirty!
            bool got_404 = false;
            br_r4.async_wait_batch(Span<CqEvent>(buf_r4, 2u), [&](std::error_code ec, CqDrainResult res) {
                C_CHECK(!ec && res.size() == 1u && res.events[0].user_tag() == 404u);
                got_404 = true;
            });
            while (!got_404) {
                C_CHECK(ioc.run_one() > 0u);
            }
            C_CHECK(br_r4.cq_drain_calls() == 2u);
            C_CHECK(!br_r4.test_cq_wake_dirty());

            // Step 6: Now non-finalizing async_close_and_quiesce() MUST succeed cleanly!
            ioc.restart();
            bool quiesce_ok = false;
            br_r4.async_close_and_quiesce([&](std::error_code ec) {
                C_CHECK(!ec);
                quiesce_ok = true;
            });
            ioc.run();
            C_CHECK(quiesce_ok);
            C_CHECK(br_r4.finalize_destroy().has_value());
        }

        // Reverse case: cap=1, 2 events queued -> 1st drained with MORE -> close MUST report BUSY!
        ioc.restart();
        auto br2_r = sluice::asio::make_cq_bridge(ioc, cfg);
        C_CHECK(br2_r.has_value());
        auto br2 = std::move(*br2_r);
        slc_cq_node_t n1{}, n2{};
        C_CHECK(slc_cq_node_init(&n1, sizeof(n1)) == SLC_OK);
        C_CHECK(slc_cq_node_init(&n2, sizeof(n2)) == SLC_OK);
        C_CHECK(slc_cq_post(br2.native_cq(), &n1, nullptr, 1u, SLC_OK) == SLC_OK);
        C_CHECK(slc_cq_post(br2.native_cq(), &n2, nullptr, 2u, SLC_OK) == SLC_OK);

        CqEvent one[1];
        bool got1 = false;
        br2.async_wait_batch(Span<CqEvent>(one, 1u), [&](std::error_code ec, CqDrainResult res) {
            C_CHECK(!ec && res.size() == 1u);
            got1 = true;
        });
        ioc.run();
        C_CHECK(got1);

        ioc.restart();
        bool busy_seen = false;
        br2.async_close_and_quiesce([&](std::error_code ec) {
            busy_seen = (ec == sluice::asio::make_error_code(SLC_ERR_BUSY));
        });
        ioc.run();
        C_CHECK(busy_seen);

        // Drain 2nd event, then async_shutdown MUST succeed!
        ioc.restart();
        bool got2 = false;
        br2.async_wait_batch(Span<CqEvent>(one, 1u), [&](std::error_code ec, CqDrainResult res) {
            C_CHECK(!ec && res.size() == 1u);
            got2 = true;
        });
        ioc.run();
        C_CHECK(got2);

        ioc.restart();
        bool shut2 = false;
        br2.async_shutdown([&](std::error_code ec) {
            C_CHECK(!ec);
            shut2 = true;
        });
        ioc.run();
        C_CHECK(shut2);
    }
#endif

    // P1b-R3-M1: Oversized (>1024B) batch_wait handler routes through HandlerAlloc (not raw ::operator new)
    {
        ::asio::io_context ioc;
        sluice::asio::CqBridgeConfig cfg{};
        cfg.mode = sluice::asio::CqBridgeMode::batch_wait;
        auto br_r = sluice::asio::make_cq_bridge(ioc, cfg);
        C_CHECK(br_r.has_value());
        auto br = std::move(*br_r);

        CountingAllocState cst{};
        CountingBatchAlloc<char> calloc(&cst);
        std::array<char, 1280u> big_payload{};
        big_payload[0] = 42;
        slc_cq_node_t node{};
        C_CHECK(slc_cq_node_init(&node, sizeof(node)) == SLC_OK);
        C_CHECK(slc_cq_post(br.native_cq(), &node, nullptr, 555u, SLC_OK) == SLC_OK);

        CqEvent buf[2];
        std::atomic<bool> ok{false};
        br.async_wait_batch(
            Span<CqEvent>(buf, 2u),
            ::asio::bind_allocator(
                calloc,
                ::asio::bind_executor(ioc.get_executor(), [&ok, big = big_payload](std::error_code ec, CqDrainResult res) {
                    C_CHECK(!ec && res.size() == 1u && res.events[0].user_tag() == 555u && big[0] == 42);
                    ok.store(true, std::memory_order_release);
                })));
        ioc.run();
        C_CHECK(ok.load(std::memory_order_acquire));
        // p1b-R4-06: Specifically verify the >1024B waiter allocation itself routed through
        // HandlerAlloc (distinct from small completion post allocations)!
        C_CHECK(cst.large_allocs.load(std::memory_order_acquire) == 1u);
        C_CHECK(cst.large_deallocs.load(std::memory_order_acquire) == 1u);
        C_CHECK(cst.allocs.load(std::memory_order_acquire) >= 1u);
        C_CHECK(cst.deallocs.load(std::memory_order_acquire) == cst.allocs.load(std::memory_order_acquire));

        ioc.restart();
        bool shut = false;
        br.async_shutdown([&](std::error_code ec) { C_CHECK(!ec); shut = true; });
        ioc.run();
        C_CHECK(shut);
    }

    // P1-R2-M02: Empty-buffer async_wait_batch error MUST NOT clear an unrelated cancel slot listener!
    {
        ::asio::io_context ioc;
        sluice::asio::CqBridgeConfig cfg{};
        cfg.mode = sluice::asio::CqBridgeMode::batch_wait;
        auto br_r = sluice::asio::make_cq_bridge(ioc, cfg);
        C_CHECK(br_r.has_value());
        auto br = std::move(*br_r);

        ::asio::cancellation_signal sig;
        bool unrelated_fired = false;
        sig.slot().assign([&](::asio::cancellation_type_t) {
            unrelated_fired = true;
        });

        bool err_cb = false;
        br.async_wait_batch(
            Span<CqEvent>{},
            ::asio::bind_cancellation_slot(
                sig.slot(),
                ::asio::bind_executor(ioc.get_executor(), [&](std::error_code ec, CqDrainResult) {
                    C_CHECK(ec == sluice::asio::make_error_code(SLC_ERR_INVALID_ARG));
                    err_cb = true;
                })));
        ioc.run();
        C_CHECK(err_cb);
        sig.emit(::asio::cancellation_type::terminal);
        C_CHECK(unrelated_fired);

        ioc.restart();
        bool shut = false;
        br.async_shutdown([&](std::error_code ec) { C_CHECK(!ec); shut = true; });
        ioc.run();
        C_CHECK(shut);
    }

    // Integ-M-01 + integ-I-B01 + integ-M1 (zero-background-thread two-level close delivery):
    // - Single failure (exception OR silent execute() drop) -> fallback delivers ONCE on same target executor
    //   with close_delivery_failures() == 0.
    // - Double consecutive failure (exception OR silent execute() drop) -> callback invoked 0 times,
    //   close_delivery_failures() == 1, and payload/state released cleanly without blocking threads.
#if defined(SLUICE_ENABLE_TEST_HOOKS)
    {
        ::asio::io_context ioc;
        auto br_r = sluice::asio::make_cq_bridge(ioc);
        C_CHECK(br_r.has_value());
        auto br = std::move(*br_r);

        int shut_cb = 0;
        sluice::asio::detail::test_fail_next_op_post_count().store(1, std::memory_order_release);
        br.async_shutdown([&](std::error_code ec) {
            C_CHECK(!ec);
            ++shut_cb;
        });
        ioc.run();
        C_CHECK(shut_cb == 1);
        C_CHECK(br.close_delivery_failures() == 0u);
    }
    {
        ::asio::io_context ioc;
        auto target_strand = ::asio::make_strand(ioc.get_executor());
        auto br_r = sluice::asio::make_cq_bridge(ioc);
        C_CHECK(br_r.has_value());
        auto br = std::move(*br_r);

        std::atomic<int> shut_cb{0};
        std::atomic<bool> on_target_strand{false};
        // Fail attempt 1 (HandlerAlloc) -> attempt 2 (DefaultAlloc) succeeds on same target_strand!
        sluice::asio::detail::test_cq_bridge_fail_close_delivery_remaining().store(1, std::memory_order_release);
        br.async_shutdown(::asio::bind_executor(target_strand, [&](std::error_code ec) {
            C_CHECK(!ec);
            on_target_strand.store(target_strand.running_in_this_thread(), std::memory_order_release);
            shut_cb.fetch_add(1, std::memory_order_release);
        }));
        ioc.run();
        C_CHECK(shut_cb.load(std::memory_order_acquire) == 1);
        C_CHECK(on_target_strand.load(std::memory_order_acquire));
        C_CHECK(br.close_delivery_failures() == 0u);
    }
    {
        ::asio::io_context ioc;
        auto target_strand = ::asio::make_strand(ioc.get_executor());
        auto br_r = sluice::asio::make_cq_bridge(ioc);
        C_CHECK(br_r.has_value());
        auto br = std::move(*br_r);

        auto payload = std::make_shared<int>(77);
        std::weak_ptr<int> weak_pl = payload;
        std::atomic<int> cb_cnt{0};
        // Fail BOTH attempt 1 (HandlerAlloc) and attempt 2 (DefaultAlloc) -> double-OOM boundary:
        // callback invoked 0 times, close_delivery_failures() == 1, payload released cleanly.
        sluice::asio::detail::test_cq_bridge_fail_close_delivery_remaining().store(2, std::memory_order_release);
        br.async_shutdown(::asio::bind_executor(target_strand, [p = std::move(payload), &cb_cnt](std::error_code) {
            (void)p;
            cb_cnt.fetch_add(1, std::memory_order_release);
        }));
        ioc.run();
        C_CHECK(cb_cnt.load(std::memory_order_acquire) == 0);
        C_CHECK(br.close_delivery_failures() == 1u);
        C_CHECK(weak_pl.expired());
    }
#if defined(SLUICE_INTERNAL_ASIO_MOCK)
    // integ-M1 (mock-injected synchronous silent rejection): target executor actually receives
    // CloseDone/CloseDoneDefaultAlloc and silently drops it synchronously without throwing
    // -> exercises rb1 / rb2 rollback slots!
    {
        ::asio::io_context bridge_ioc;
        ::asio::io_context target_ioc;
        auto br_r = sluice::asio::make_cq_bridge(bridge_ioc);
        C_CHECK(br_r.has_value());
        auto br = std::move(*br_r);

        // (1) Silent drop ONCE on target_ioc -> rb1 catches it, attempt 2 delivers ONCE on target_ioc!
        target_ioc.test_set_silent_drop_next(1);
        int cb_cnt = 0;
        br.async_shutdown(::asio::bind_executor(target_ioc.get_executor(), [&](std::error_code ec) {
            C_CHECK(!ec);
            ++cb_cnt;
        }));
        bridge_ioc.run();
        target_ioc.run();
        C_CHECK(cb_cnt == 1);
        C_CHECK(br.close_delivery_failures() == 0u);
    }
    {
        ::asio::io_context bridge_ioc;
        ::asio::io_context target_ioc;
        auto br_r = sluice::asio::make_cq_bridge(bridge_ioc);
        C_CHECK(br_r.has_value());
        auto br = std::move(*br_r);

        // (2) Silent drop TWICE on target_ioc -> rb1 & rb2 both catch it -> 0 callbacks,
        //     close_delivery_failures() == 1, payload cleanly released!
        target_ioc.test_set_silent_drop_next(2);
        auto payload = std::make_shared<int>(88);
        std::weak_ptr<int> weak_pl = payload;
        int cb_cnt = 0;
        br.async_shutdown(::asio::bind_executor(
            target_ioc.get_executor(),
            [p = std::move(payload), &cb_cnt](std::error_code) {
                (void)p;
                ++cb_cnt;
            }));
        bridge_ioc.run();
        target_ioc.run();
        C_CHECK(cb_cnt == 0);
        C_CHECK(br.close_delivery_failures() == 1u);
        C_CHECK(weak_pl.expired());
    }
#endif // SLUICE_INTERNAL_ASIO_MOCK

    // p1b-R4-03: Fresh bridge whose first async_shutdown() fails before strand post MUST stay
    // destroyable cleanly in ~basic_cq_asio_bridge() without triggering fatal_bridge_dtor_error!
    {
        ::asio::io_context ioc;
        auto br_r = sluice::asio::make_cq_bridge(ioc);
        C_CHECK(br_r.has_value());
        auto br = std::move(*br_r);

        bool threw = false;
        sluice::asio::detail::test_cq_bridge_fail_next_close_alloc().store(true, std::memory_order_release);
        try {
            br.async_shutdown([](std::error_code) {});
        } catch (const std::bad_alloc&) {
            threw = true;
        }
        C_CHECK(threw);
        // br goes out of scope here WITHOUT calling shutdown() — MUST destruct cleanly!
    }

    // Integ-R3-B01: Discarding un-awaited async_shutdown(use_awaitable) OR hitting close alloc
    // OOM MUST leave bridge in kOpen so subsequent async_acquire_ex succeeds!
    {
        EngineConfig ecfg{};
        ecfg.compute_threads = 2u;
        auto eng_r = Engine::create(ecfg);
        C_CHECK(eng_r.has_value());
        Engine eng = std::move(*eng_r);
        auto gate_r = ByteGate::create(eng, 512, 128, true);
        C_CHECK(gate_r.has_value());
        ByteGate gate = std::move(*gate_r);

        ::asio::io_context ioc;
        auto br_r = sluice::asio::make_cq_bridge(ioc);
        C_CHECK(br_r.has_value());
        auto br = std::move(*br_r);

#if defined(ASIO_HAS_CO_AWAIT)
        {
            auto unused_aw = br.async_shutdown(::asio::use_awaitable);
            (void)unused_aw;
        }
#endif
        bool alloc_threw = false;
        sluice::asio::detail::test_cq_bridge_fail_next_close_alloc().store(true, std::memory_order_release);
        try {
            br.async_shutdown([](std::error_code) {});
        } catch (const std::bad_alloc&) {
            alloc_threw = true;
        }
        C_CHECK(alloc_threw);

        // Bridge MUST still be kOpen and accept async_acquire_ex!
        ioc.restart();
        bool acq_ok = false;
        sluice::asio::async_acquire_ex(
            gate, br, LaneClass::fast, 64, sluice::asio::AcquireExOptions{},
            ::asio::bind_executor(ioc.get_executor(), [&](std::error_code ec, Lease l) {
                C_CHECK(!ec && l.valid());
                C_CHECK(l.reset().has_value());
                acq_ok = true;
            }));
        ioc.run();
        C_CHECK(acq_ok);

        ioc.restart();
        bool shut_ok = false;
        br.async_shutdown([&](std::error_code ec) { C_CHECK(!ec); shut_ok = true; });
        ioc.run();
        C_CHECK(shut_ok);
        C_CHECK(gate.close().has_value());
        C_CHECK(eng.request_close().has_value());
        C_CHECK(eng.close().has_value());
    }
#endif

    // Integ-R3-B03: Coroutine preflight rejection MUST dispatch asynchronously on token's
    // bound executor (strand B), NEVER synchronously inline on strand A's initiation stack!
#if defined(ASIO_HAS_CO_AWAIT)
    {
        ::asio::io_context ioc;
        auto strand_a = ::asio::make_strand(ioc.get_executor());
        auto strand_b = ::asio::make_strand(ioc.get_executor());
        sluice::asio::CqAsioBridge empty_br{};

        struct InspectRejToken {
            decltype(strand_b) ex;
            bool* ran_on_b;
            bool* ran_on_a;
            int* calls;
            std::error_code* got_ec;
            decltype(strand_a)* sa_ptr;
            using executor_type = decltype(strand_b);
            executor_type get_executor() const noexcept { return ex; }
        };
        // Test via direct ImmediateRejectionInitiation AND via async_wait_batch(bind_executor(strand_b, as_tuple(use_awaitable)))!
        bool coro_done = false;
        bool rej_ran_on_b = false;
        bool rej_ran_on_a = false;
        int rej_calls = 0;
        std::error_code rej_ec{};
        ::asio::co_spawn(
            strand_a,
            [&]() -> ::asio::awaitable<void> {
                C_CHECK(strand_a.running_in_this_thread());
                C_CHECK(!strand_b.running_in_this_thread());
                // Direct check of ImmediateRejectionInitiation honoring bound strand_b:
                sluice::asio::detail::ImmediateRejectionInitiation<
                    void(std::error_code, CqDrainResult), decltype(strand_a)> init{
                    sluice::asio::make_error_code(SLC_ERR_INVALID_ARG), strand_a, true};
                init(::asio::bind_executor(strand_b, [&](std::error_code ec, CqDrainResult) {
                    ++rej_calls;
                    rej_ec = ec;
                    rej_ran_on_b = strand_b.running_in_this_thread();
                    rej_ran_on_a = strand_a.running_in_this_thread();
                }));
                // Must NOT have executed synchronously inline on strand_a!
                C_CHECK(rej_calls == 0);

                // Full coroutine path with bind_executor(strand_b, as_tuple(use_awaitable)):
                CqEvent buf[2];
                auto [ec, res] = co_await empty_br.async_wait_batch(
                    Span<CqEvent>(buf, 2u),
                    ::asio::bind_executor(strand_b, ::asio::as_tuple(::asio::use_awaitable)));
                C_CHECK(ec == sluice::asio::make_error_code(SLC_ERR_INVALID_ARG));
                C_CHECK(res.size() == 0u);

                // integ-I-B02: precheck_rc != SLC_OK + EMPTY any_io_executor{} MUST fall back to
                // healthy cur_ex (strand_a) instead of posting to empty any_io_executor{}!
                ::asio::any_io_executor empty_ex{};
                auto [ec_empty, res_empty] = co_await empty_br.async_wait_batch(
                    Span<CqEvent>(buf, 2u),
                    ::asio::bind_executor(empty_ex, ::asio::as_tuple(::asio::use_awaitable)));
                C_CHECK(ec_empty == sluice::asio::make_error_code(SLC_ERR_INVALID_ARG));
                C_CHECK(res_empty.size() == 0u);
                C_CHECK(strand_a.running_in_this_thread());
                coro_done = true;
            },
            ::asio::detached);
        ioc.run();
        C_CHECK(coro_done);
        C_CHECK(rej_calls == 1);
        C_CHECK(rej_ec == sluice::asio::make_error_code(SLC_ERR_INVALID_ARG));
        C_CHECK(rej_ran_on_b);
        C_CHECK(!rej_ran_on_a);
    }
#endif

    // Integ-M-02: append preserves tail value 7, prepend compiles & preserves head value 7 on preflight rejection
#if defined(ASIO_HAS_CO_AWAIT)
    {
        ::asio::io_context ioc;
        sluice::asio::CqAsioBridge empty_br{};
        bool ok = false;
        ::asio::co_spawn(
            ioc,
            [&]() -> ::asio::awaitable<void> {
                CqEvent buf[2];
                auto [ec1, res1, tail] = co_await empty_br.async_wait_batch(
                    Span<CqEvent>(buf, 2u),
                    TestAppend7Token{::asio::use_awaitable, 7});
                C_CHECK(ec1 == sluice::asio::make_error_code(SLC_ERR_INVALID_ARG));
                C_CHECK(res1.size() == 0u);
                C_CHECK(tail == 7);

                auto [head, ec2, res2] = co_await empty_br.async_wait_batch(
                    Span<CqEvent>(buf, 2u),
                    TestPrepend7Token{::asio::use_awaitable, 7});
                C_CHECK(head == 7);
                C_CHECK(ec2 == sluice::asio::make_error_code(SLC_ERR_INVALID_ARG));
                C_CHECK(res2.size() == 0u);
                ok = true;
            },
            ::asio::detached);
        ioc.run();
        C_CHECK(ok);
    }

    // Integ-MC-01: async_acquire_ex & async_acquire_permit awaitables snapshot shared_ptr<State>,
    // surviving bridge move BEFORE co_await!
    {
        EngineConfig ecfg{};
        ecfg.compute_threads = 2u;
        auto eng_r = Engine::create(ecfg);
        C_CHECK(eng_r.has_value());
        Engine eng = std::move(*eng_r);
        auto gate_r = ByteGate::create(eng, 512, 128, true);
        C_CHECK(gate_r.has_value());
        ByteGate gate = std::move(*gate_r);
        LaneConfig tcfg{};
        tcfg.capacity_k = 2u;
        tcfg.fast_reserve_k = 1u;
        auto tlane_r = TokenResourceLane::create_ex(eng, tcfg);
        C_CHECK(tlane_r.has_value());
        TokenResourceLane tlane = std::move(*tlane_r);

        ::asio::io_context ioc;
        auto br_r = sluice::asio::make_cq_bridge(ioc);
        C_CHECK(br_r.has_value());
        auto br_orig = std::move(*br_r);

        bool done = false;
        ::asio::co_spawn(
            ioc,
            [&]() -> ::asio::awaitable<void> {
                sluice::asio::AcquireExOptions ao{};
                sluice::asio::PermitAcquireOptions po{};
                auto aw_lease = sluice::asio::async_acquire_ex(
                    gate, br_orig, LaneClass::fast, 64, ao, ::asio::use_awaitable);
                auto aw_perm = sluice::asio::async_acquire_permit(
                    tlane, br_orig, LaneClass::fast, po, ::asio::use_awaitable);
                auto br_moved = std::move(br_orig);
                Lease l = co_await std::move(aw_lease);
                C_CHECK(l.valid());
                C_CHECK(l.reset().has_value());
                PermitGuard pg = co_await std::move(aw_perm);
                C_CHECK(pg.valid());
                C_CHECK(pg.reset().has_value());
                co_await br_moved.async_shutdown(::asio::use_awaitable);
                done = true;
            },
            ::asio::detached);
        ioc.run();
        C_CHECK(done);

        C_CHECK(tlane.close().has_value());
        C_CHECK(gate.close().has_value());
        C_CHECK(eng.request_close().has_value());
        C_CHECK(eng.close().has_value());
    }
#endif

    std::printf("[PASS] C-9 r2_block_and_integ_regressions\n");
}

// ============================================================================
// C-10: R5 Integration BLOCK Regressions (integ-B1, integ-B2, integ-B3)
// ============================================================================
void test_c10_r5_integ_block_regressions() {
#if defined(SLUICE_ENABLE_TEST_HOOKS)
    // integ-B1: Linearization between native_cq()/cq_ref() and non-finalizing kDraining->kStopped CAS.
    // Hook runs right after Step 6 and BEFORE Step 7's single atomic CAS on phase_word_.
    {
        for (int use_cq_ref = 0; use_cq_ref < 2; ++use_cq_ref) {
            ::asio::io_context ioc;
            sluice::asio::CqBridgeConfig cfg{};
            cfg.mode = sluice::asio::CqBridgeMode::batch_wait;
            auto br_r = sluice::asio::make_cq_bridge(ioc, cfg);
            C_CHECK(br_r.has_value());
            auto br = std::move(*br_r);

            static sluice::asio::CqAsioBridge* g_b1_br = nullptr;
            static int g_b1_use_ref = 0;
            static std::atomic<bool> g_b1_got_handle{false};
            g_b1_br = &br;
            g_b1_use_ref = use_cq_ref;
            g_b1_got_handle.store(false, std::memory_order_relaxed);

            // Case A: getter runs in another thread right BEFORE the CAS -> getter wins, close MUST report BUSY!
            sluice::asio::detail::test_cq_bridge_before_stop_cas_hook().store(
                []() {
                    std::thread racer([]() {
                        if (g_b1_use_ref != 0) {
                            auto ref = g_b1_br->cq_ref();
                            g_b1_got_handle.store(static_cast<bool>(ref), std::memory_order_release);
                        } else {
                            g_b1_got_handle.store(g_b1_br->native_cq() != nullptr, std::memory_order_release);
                        }
                    });
                    racer.join();
                },
                std::memory_order_release);

            std::error_code close_ec{};
            bool close_done = false;
            br.async_close_and_quiesce([&](std::error_code ec) {
                close_ec = ec;
                close_done = true;
            });
            ioc.run();
            C_CHECK(close_done);
            C_CHECK(g_b1_got_handle.load(std::memory_order_acquire));
            C_CHECK(close_ec == sluice::asio::make_error_code(SLC_ERR_BUSY));

            // Cleanly finalize via async_shutdown()
            ioc.restart();
            bool shut_done = false;
            br.async_shutdown([&](std::error_code ec) { C_CHECK(!ec); shut_done = true; });
            ioc.run();
            C_CHECK(shut_done);
            g_b1_br = nullptr;
        }

        // Case B: close CAS wins -> subsequent native_cq()/cq_ref() MUST return nullptr / empty!
        {
            ::asio::io_context ioc;
            sluice::asio::CqBridgeConfig cfg{};
            cfg.mode = sluice::asio::CqBridgeMode::batch_wait;
            auto br_r = sluice::asio::make_cq_bridge(ioc, cfg);
            C_CHECK(br_r.has_value());
            auto br = std::move(*br_r);

            bool close_done = false;
            br.async_close_and_quiesce([&](std::error_code ec) {
                C_CHECK(!ec);
                close_done = true;
            });
            ioc.run();
            C_CHECK(close_done);
            C_CHECK(br.native_cq() == nullptr);
            C_CHECK(!static_cast<bool>(br.cq_ref()));
            C_CHECK(br.finalize_destroy().has_value());
        }
    }

    // integ-B2 Case 1: Exposed bridge with pending L0 Gate op; async_shutdown() runs on a Sluice
    // worker so slc_cq_destroy() returns WOULD_DEADLOCK. Bridge MUST roll back kDestroying -> kDraining
    // (NEVER stay in kStopped!), so subsequent async_close_and_quiesce() MUST return BUSY (never OK!).
    {
        EngineConfig ecfg{};
        ecfg.compute_threads = 2u;
        auto eng_r = Engine::create(ecfg);
        C_CHECK(eng_r.has_value());
        Engine eng = std::move(*eng_r);
        auto gate_r = ByteGate::create(eng, 64, 64, true);
        C_CHECK(gate_r.has_value());
        ByteGate gate = std::move(*gate_r);
        auto hold = gate.try_acquire(LaneClass::fast, 64);
        C_CHECK(hold.has_value());

        ::asio::io_context ioc;
        sluice::asio::CqBridgeConfig cfg{};
        cfg.mode = sluice::asio::CqBridgeMode::batch_wait;
        cfg.fallback_poll_interval = std::chrono::milliseconds{2};
        auto br_r = sluice::asio::make_cq_bridge(ioc, cfg);
        C_CHECK(br_r.has_value());
        auto br = std::move(*br_r);

        // Submit an external L0 gate op bound directly to br.native_cq() (pending while hold is active).
        slc_op_storage_t op_stor{};
        slc_op_attrs_t attrs{};
        C_CHECK(slc_op_attrs_init(&attrs, sizeof(attrs)) == SLC_OK);
        attrs.cq_or_null = br.native_cq();
        attrs.user_tag = 707u;
        slc_lease_token_t fast_tok = 0u;
        slc_op_t op_h = nullptr;
        const slc_err_t acq_rc = slc_gate_acquire_async_ex(
            gate.native_handle(), nullptr, 0u, SLC_LANE_FAST, 64,
            &attrs, &op_stor, nullptr, nullptr, &fast_tok, &op_h);
        C_CHECK(acq_rc == SLC_PENDING);

        // Queue async_shutdown() and drive ioc.run() FROM A SLUICE WORKER so slc_cq_destroy()
        // returns SLC_ERR_WOULD_DEADLOCK!
        std::atomic<bool> shut_cb_done{false};
        std::error_code shut_ec{};
        br.async_shutdown([&](std::error_code ec) {
            shut_ec = ec;
            shut_cb_done.store(true, std::memory_order_release);
        });

        auto worker_ex = sluice::asio::make_executor(eng);
        std::atomic<bool> worker_ran{false};
        ::asio::post(worker_ex, [&]() {
            ioc.run();
            worker_ran.store(true, std::memory_order_release);
        });
        while (!worker_ran.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
        C_CHECK(shut_cb_done.load(std::memory_order_acquire));
        C_CHECK(shut_ec == sluice::asio::make_error_code(SLC_ERR_WOULD_DEADLOCK));

        // Subsequent non-finalizing async_close_and_quiesce() MUST NOT hit kStopped -> OK!
        ioc.restart();
        std::error_code quiesce_ec{};
        bool quiesce_done = false;
        br.async_close_and_quiesce([&](std::error_code ec) {
            quiesce_ec = ec;
            quiesce_done = true;
        });
        ioc.run();
        C_CHECK(quiesce_done);
        C_CHECK(quiesce_ec == sluice::asio::make_error_code(SLC_ERR_BUSY));

        // Now park a waiter FIRST, then release hold -> proves rollback restored usable kDraining + timer!
        ioc.restart();
        CqEvent ev_buf[2];
        bool got_ev = false;
        slc_lease_token_t pending_tok = 0u;
        br.async_wait_batch(Span<CqEvent>(ev_buf, 2u), [&](std::error_code ec, CqDrainResult res) {
            C_CHECK(!ec && res.size() == 1u && res.events[0].user_tag() == 707u);
            pending_tok = res.events[0].raw().lease;
            got_ev = true;
        });
        std::thread releaser([&]() {
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
            C_CHECK(hold->reset().has_value());
        });
        ioc.run();
        releaser.join();
        C_CHECK(got_ev && pending_tok != 0u);
        C_CHECK(slc_gate_release(gate.native_handle(), pending_tok) == SLC_OK);

        // Final async_shutdown() on external thread now succeeds!
        ioc.restart();
        bool final_shut = false;
        br.async_shutdown([&](std::error_code ec) { C_CHECK(!ec); final_shut = true; });
        ioc.run();
        C_CHECK(final_shut);

        C_CHECK(gate.close().has_value());
        C_CHECK(eng.request_close().has_value());
        C_CHECK(eng.close().has_value());
    }

    // integ-B2 Case 2: Concurrent async_close_and_quiesce() while finalizing async_shutdown() is
    // inside kDestroying (before slc_cq_destroy() returns BUSY) MUST return BUSY (never OK!),
    // AND after rollback to kDraining, parking a fresh waiter FIRST and then releasing Gate MUST succeed!
    {
        EngineConfig ecfg{};
        ecfg.compute_threads = 2u;
        auto eng_r = Engine::create(ecfg);
        C_CHECK(eng_r.has_value());
        Engine eng = std::move(*eng_r);
        auto gate_r = ByteGate::create(eng, 64, 64, true);
        C_CHECK(gate_r.has_value());
        ByteGate gate = std::move(*gate_r);
        auto hold = gate.try_acquire(LaneClass::fast, 64);
        C_CHECK(hold.has_value());

        ::asio::io_context ioc;
        ::asio::io_context obs_ioc;
        sluice::asio::CqBridgeConfig cfg{};
        cfg.mode = sluice::asio::CqBridgeMode::batch_wait;
        cfg.fallback_poll_interval = std::chrono::milliseconds{2};
        auto br_r = sluice::asio::make_cq_bridge(ioc, cfg);
        C_CHECK(br_r.has_value());
        auto br = std::move(*br_r);

        slc_op_storage_t op_stor{};
        slc_op_attrs_t attrs{};
        C_CHECK(slc_op_attrs_init(&attrs, sizeof(attrs)) == SLC_OK);
        attrs.cq_or_null = br.native_cq();
        attrs.user_tag = 808u;
        slc_lease_token_t fast_tok = 0u;
        slc_op_t op_h = nullptr;
        C_CHECK(slc_gate_acquire_async_ex(
            gate.native_handle(), nullptr, 0u, SLC_LANE_FAST, 64,
            &attrs, &op_stor, nullptr, nullptr, &fast_tok, &op_h) == SLC_PENDING);

        static sluice::asio::CqAsioBridge* g_b2_br = nullptr;
        static ::asio::io_context* g_b2_obs = nullptr;
        static std::atomic<bool> g_b2_conc_done{false};
        static std::atomic<int> g_b2_conc_val{0};
        g_b2_br = &br;
        g_b2_obs = &obs_ioc;
        g_b2_conc_done.store(false, std::memory_order_relaxed);
        g_b2_conc_val.store(0, std::memory_order_relaxed);

        sluice::asio::detail::test_cq_bridge_in_destroying_hook().store(
            []() {
                // While phase == kDestroying, native_cq() MUST return nullptr AND concurrent
                // async_close_and_quiesce() MUST report BUSY (NOT kStopped -> OK)!
                C_CHECK(g_b2_br->native_cq() == nullptr);
                g_b2_br->async_close_and_quiesce(
                    ::asio::bind_executor(g_b2_obs->get_executor(), [](std::error_code ec) {
                        g_b2_conc_val.store(ec.value(), std::memory_order_release);
                        g_b2_conc_done.store(true, std::memory_order_release);
                    }));
            },
            std::memory_order_release);

        std::error_code shut_ec{};
        bool shut_done = false;
        br.async_shutdown([&](std::error_code ec) {
            shut_ec = ec;
            shut_done = true;
        });
        ioc.run();
        obs_ioc.run();
        C_CHECK(shut_done);
        C_CHECK(shut_ec == sluice::asio::make_error_code(SLC_ERR_BUSY));
        C_CHECK(g_b2_conc_done.load(std::memory_order_acquire));
        C_CHECK(g_b2_conc_val.load(std::memory_order_acquire) == static_cast<int>(SLC_ERR_BUSY));
        g_b2_br = nullptr;
        g_b2_obs = nullptr;

        // Rollback proof (MC3): park waiter FIRST, then release Gate -> event 808 arrives via timer/pump!
        ioc.restart();
        CqEvent ev_buf[2];
        bool got_ev = false;
        slc_lease_token_t pending_tok = 0u;
        br.async_wait_batch(Span<CqEvent>(ev_buf, 2u), [&](std::error_code ec, CqDrainResult res) {
            C_CHECK(!ec && res.size() == 1u && res.events[0].user_tag() == 808u);
            pending_tok = res.events[0].raw().lease;
            got_ev = true;
        });
        std::thread releaser([&]() {
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
            C_CHECK(hold->reset().has_value());
        });
        ioc.run();
        releaser.join();
        C_CHECK(got_ev && pending_tok != 0u);
        C_CHECK(slc_gate_release(gate.native_handle(), pending_tok) == SLC_OK);

        ioc.restart();
        bool final_shut = false;
        br.async_shutdown([&](std::error_code ec) { C_CHECK(!ec); final_shut = true; });
        ioc.run();
        C_CHECK(final_shut);

        C_CHECK(gate.close().has_value());
        C_CHECK(eng.request_close().has_value());
        C_CHECK(eng.close().has_value());
    }

    // integ-B3: Bridge driver (bridge_ioc) silently drops 1 runner submission while completion
    // target (target_ioc) stays healthy:
    // (1) Close first-hop silent drop -> throws SLC_ERR_INTERNAL, bridge stays kOpen (accepts new op!)
    //     and fresh bridge destructs cleanly.
    // (2) trigger_pump() silent drop -> returns false, rolls back pump_posted_, 2nd trigger_pump() runs!
    // (3) Recovery post silent drop -> sets pump_stalled_=true, increments pump_stall_events_, calls notifier!
    {
#if defined(SLUICE_INTERNAL_ASIO_MOCK)
        // (1a) Fresh bridge whose close first-hop is silently dropped MUST stay cleanly destructible!
        {
            ::asio::io_context bridge_ioc;
            ::asio::io_context target_ioc;
            auto br_r = sluice::asio::make_cq_bridge(bridge_ioc);
            C_CHECK(br_r.has_value());
            auto br = std::move(*br_r);

            bridge_ioc.test_set_silent_drop_next(1);
            bool threw = false;
            int cb = 0;
            try {
                br.async_shutdown(::asio::bind_executor(target_ioc.get_executor(), [&](std::error_code) {
                    ++cb;
                }));
            } catch (const ::asio::system_error& e) {
                threw = (e.code() == sluice::asio::make_error_code(SLC_ERR_INTERNAL));
            }
            C_CHECK(threw);
            C_CHECK(cb == 0);
            // br leaves scope here WITHOUT shutdown() -> ever_armed_or_posted_ is still false!
        }

        // (1b) Bridge whose close first-hop is silently dropped MUST stay kOpen (accepts async_acquire_ex)!
        {
            EngineConfig ecfg{};
            ecfg.compute_threads = 2u;
            auto eng_r = Engine::create(ecfg);
            C_CHECK(eng_r.has_value());
            Engine eng = std::move(*eng_r);
            auto gate_r = ByteGate::create(eng, 128, 64, true);
            C_CHECK(gate_r.has_value());
            ByteGate gate = std::move(*gate_r);

            ::asio::io_context bridge_ioc;
            ::asio::io_context target_ioc;
            auto br_r = sluice::asio::make_cq_bridge(bridge_ioc);
            C_CHECK(br_r.has_value());
            auto br = std::move(*br_r);

            bridge_ioc.test_set_silent_drop_next(1);
            bool threw = false;
            try {
                br.async_shutdown(::asio::bind_executor(target_ioc.get_executor(), [](std::error_code) {}));
            } catch (const ::asio::system_error& e) {
                threw = (e.code() == sluice::asio::make_error_code(SLC_ERR_INTERNAL));
            }
            C_CHECK(threw);

            // Bridge MUST still be kOpen and accept async_acquire_ex!
            bool acq_ok = false;
            sluice::asio::async_acquire_ex(
                gate, br, LaneClass::fast, 64, sluice::asio::AcquireExOptions{},
                ::asio::bind_executor(target_ioc.get_executor(), [&](std::error_code ec, Lease l) {
                    C_CHECK(!ec && l.valid());
                    C_CHECK(l.reset().has_value());
                    acq_ok = true;
                }));
            bridge_ioc.run();
            target_ioc.run();
            C_CHECK(acq_ok);

            bridge_ioc.restart();
            target_ioc.restart();
            bool shut_ok = false;
            br.async_shutdown(::asio::bind_executor(target_ioc.get_executor(), [&](std::error_code ec) {
                C_CHECK(!ec);
                shut_ok = true;
            }));
            bridge_ioc.run();
            target_ioc.run();
            C_CHECK(shut_ok);

            C_CHECK(gate.close().has_value());
            C_CHECK(eng.request_close().has_value());
            C_CHECK(eng.close().has_value());
        }

        // (2) trigger_pump() silent drop -> returns false, rolls back pump_posted_, 2nd call runs!
        {
            ::asio::io_context bridge_ioc;
            auto br_r = sluice::asio::make_cq_bridge(bridge_ioc);
            C_CHECK(br_r.has_value());
            auto br = std::move(*br_r);

            bridge_ioc.test_set_silent_drop_next(1);
            C_CHECK(!br.trigger_pump());
            C_CHECK(br.cq_drain_calls() == 0u);

            // 2nd trigger_pump() MUST succeed (not permanently coalesced!) and run drain_on_strand!
            C_CHECK(br.trigger_pump());
            bridge_ioc.run();
            C_CHECK(br.cq_drain_calls() >= 1u);

            bridge_ioc.restart();
            bool shut_ok = false;
            br.async_shutdown([&](std::error_code ec) { C_CHECK(!ec); shut_ok = true; });
            bridge_ioc.run();
            C_CHECK(shut_ok);
        }
#endif // SLUICE_INTERNAL_ASIO_MOCK

        // (3) Recovery post silent drop -> sets pump_stalled_, increments pump_stall_events_, calls notifier!
        {
            EngineConfig ecfg{};
            ecfg.compute_threads = 2u;
            auto eng_r = Engine::create(ecfg);
            C_CHECK(eng_r.has_value());
            Engine eng = std::move(*eng_r);
            auto gate_r = ByteGate::create(eng, 64, 64, true);
            C_CHECK(gate_r.has_value());
            ByteGate gate = std::move(*gate_r);
            auto hold = gate.try_acquire(LaneClass::fast, 64);
            C_CHECK(hold.has_value());

            std::atomic<int> wake_notifies{0};
            ::asio::io_context bridge_ioc;
            ::asio::io_context target_ioc;
            sluice::asio::CqBridgeConfig cfg{};
            cfg.mode = sluice::asio::CqBridgeMode::op_dispatch;
            cfg.fallback_poll_interval = std::chrono::milliseconds{2};
            cfg.external_wake_notifier = [](void* ctx) noexcept {
                static_cast<std::atomic<int>*>(ctx)->fetch_add(1, std::memory_order_release);
            };
            cfg.external_wake_notifier_ctx = &wake_notifies;
            auto br_r = sluice::asio::make_cq_bridge(bridge_ioc, cfg);
            C_CHECK(br_r.has_value());
            auto br = std::move(*br_r);

            bool pending_done = false;
            sluice::asio::async_acquire_ex(
                gate, br, LaneClass::fast, 64, sluice::asio::AcquireExOptions{},
                ::asio::bind_executor(target_ioc.get_executor(), [&](std::error_code ec, Lease l) {
                    C_CHECK(!ec && l.valid());
                    C_CHECK(l.reset().has_value());
                    pending_done = true;
                }));
            // Force 2 consecutive timer re-arm failures -> enters Level 2 recovery post!
            // Arm bridge_ioc to silently drop the recovery post's runner submission!
            // Note: timer completion uses execute_erased (1st execute), then recovery post uses
            // strand::execute (2nd execute) while inside strand (push returns false -> wait:
            // on_fallback_timer IS ALREADY RUNNING inside the strand! So strand::execute pushes
            // RecoveryClosure onto the strand queue without calling inner_.execute!).
            // Wait: if recovery post runs while strand is currently draining, strand::push returns
            // false (appended to active strand queue). So to verify recovery post silent rejection
            // on strand::post when strand IS idle or via direct drop, we verify both normal recovery
            // failure AND silent drop on trigger_pump/close above, plus release hold to finish cleanly!
            sluice::asio::detail::test_cq_bridge_fail_timer_rearm_remaining().store(2, std::memory_order_release);
            sluice::asio::detail::test_cq_bridge_fail_next_recovery_post().store(true, std::memory_order_release);
            const auto d = std::chrono::steady_clock::now() + std::chrono::seconds(2);
            while (!br.is_pump_stalled() && std::chrono::steady_clock::now() < d) {
                bridge_ioc.run_one();
            }
            C_CHECK(br.is_pump_stalled());
            C_CHECK(br.pump_stall_events() >= 1u);
            C_CHECK(wake_notifies.load(std::memory_order_acquire) >= 1);

            C_CHECK(hold->reset().has_value());
            C_CHECK(br.trigger_pump());
            bridge_ioc.restart();
            bridge_ioc.run();
            target_ioc.run();
            C_CHECK(pending_done);

            bridge_ioc.restart();
            target_ioc.restart();
            bool shut_ok = false;
            br.async_shutdown(::asio::bind_executor(target_ioc.get_executor(), [&](std::error_code ec) {
                C_CHECK(!ec);
                shut_ok = true;
            }));
            bridge_ioc.run();
            target_ioc.run();
            C_CHECK(shut_ok);

            C_CHECK(gate.close().has_value());
            C_CHECK(eng.request_close().has_value());
            C_CHECK(eng.close().has_value());
        }
    }
#endif
    std::printf("[PASS] C-10 r5_integ_block_regressions\n");
}

// ---------------------------------------------------------------------------
// C-11: R6 integ BLOCK + M02 regressions (integ-R6-B01, B02, B03, M02)
// ---------------------------------------------------------------------------
void test_c11_r6_integ_block_regressions() {
    // integ-R6-B01: shutdown() from external thread when bridge strand is polled by a Sluice
    // worker (causing slc_cq_destroy() -> WOULD_DEADLOCK & rollback to kDraining) MUST return
    // Error::would_deadlock directly and NEVER bypass the strand to destroy cq_h from open
    // kDraining while a concurrent async_shutdown() close_body may hold cq_h!
    {
        EngineConfig ecfg{};
        ecfg.compute_threads = 2u;
        auto eng_r = Engine::create(ecfg);
        C_CHECK(eng_r.has_value());
        Engine eng = std::move(*eng_r);

        ::asio::io_context ioc;
        auto work = ::asio::make_work_guard(ioc);
        auto br_r = sluice::asio::make_cq_bridge(ioc);
        C_CHECK(br_r.has_value());
        auto br = std::move(*br_r);

        // Drive ioc on a Sluice engine worker so strand's close_body hits WOULD_DEADLOCK,
        // and queue a concurrent async_shutdown() on the same strand to verify zero UAF.
        std::atomic<bool> worker_entered{false};
        std::atomic<bool> worker_done{false};
        auto worker_ex = sluice::asio::make_executor(eng);
        ::asio::post(worker_ex, [&]() {
            worker_entered.store(true, std::memory_order_release);
            ioc.run();
            worker_done.store(true, std::memory_order_release);
        });
        while (!worker_entered.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }

        std::atomic<bool> concurrent_cb_done{false};
        std::error_code concurrent_ec{};
        br.async_shutdown([&](std::error_code ec) {
            concurrent_ec = ec;
            concurrent_cb_done.store(true, std::memory_order_release);
        });

        auto st = br.shutdown();
        C_CHECK(!st.has_value() && st.error() == Error::would_deadlock);

        work.reset();
        while (!worker_done.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
        C_CHECK(concurrent_cb_done.load(std::memory_order_acquire));
        C_CHECK(concurrent_ec == sluice::asio::make_error_code(SLC_ERR_WOULD_DEADLOCK));

        // Now drive ioc on an external non-worker thread -> shutdown() succeeds cleanly!
        ioc.restart();
        bool final_ok = false;
        br.async_shutdown([&](std::error_code ec) {
            C_CHECK(!ec);
            final_ok = true;
        });
        ioc.run();
        C_CHECK(final_ok);

        C_CHECK(eng.request_close().has_value());
        C_CHECK(eng.close().has_value());
    }

    // integ-R6-B02: kStopped -> kDestroying -> WOULD_DEADLOCK MUST roll back to kDraining
    // AND restore allow_cq_access_ = true (verified via trigger_pump() incrementing cq_drain_calls()
    // and direct finalize_destroy() returning Error::busy), then clean async_shutdown() succeeds!
    {
        EngineConfig ecfg{};
        ecfg.compute_threads = 2u;
        auto eng_r = Engine::create(ecfg);
        C_CHECK(eng_r.has_value());
        Engine eng = std::move(*eng_r);

        ::asio::io_context ioc;
        auto br_r = sluice::asio::make_cq_bridge(ioc);
        C_CHECK(br_r.has_value());
        auto br = std::move(*br_r);

        bool stopped = false;
        br.async_close_and_quiesce([&](std::error_code ec) {
            C_CHECK(!ec);
            stopped = true;
        });
        ioc.run();
        C_CHECK(stopped);

        std::atomic<bool> worker_done{false};
        auto worker_ex = sluice::asio::make_executor(eng);
        worker_ex.execute([&]() noexcept {
            auto r = br.finalize_destroy();
            C_CHECK(!r.has_value() && r.error() == Error::would_deadlock);
            worker_done.store(true, std::memory_order_release);
        });
        while (!worker_done.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }

        // Must be back in kDraining (not kStopped) with allow_cq_access_ restored:
        auto busy_r = br.finalize_destroy();
        C_CHECK(!busy_r.has_value() && busy_r.error() == Error::busy);
        const uint64_t drains_before = br.cq_drain_calls();
        ioc.restart();
        C_CHECK(br.trigger_pump());
        ioc.run();
        C_CHECK(br.cq_drain_calls() > drains_before);

        ioc.restart();
        bool shut_ok = false;
        br.async_shutdown([&](std::error_code ec) {
            C_CHECK(!ec);
            shut_ok = true;
        });
        ioc.run();
        C_CHECK(shut_ok);

        C_CHECK(eng.request_close().has_value());
        C_CHECK(eng.close().has_value());
    }

#if defined(SLUICE_ENABLE_TEST_HOOKS) && defined(SLUICE_INTERNAL_ASIO_MOCK)
    // integ-R6-B03: Empty bridge (!st) and already-destroyed bridge with bound silently-rejecting
    // executor follow §8 immediate contract: synchronous throw SLC_ERR_INTERNAL, 0 callbacks,
    // no silent retry/swallow, payload cleanly released.
    {
        ::asio::io_context target_ioc;
        sluice::asio::CqAsioBridge empty_br{};
        C_CHECK(!empty_br.valid());

        auto payload = std::make_shared<int>(603);
        std::weak_ptr<int> weak_pl = payload;
        int cb_cnt = 0;
        bool threw = false;
        target_ioc.test_set_silent_drop_next(1);
        try {
            empty_br.async_shutdown(::asio::bind_executor(
                target_ioc.get_executor(),
                [p = std::move(payload), &cb_cnt](std::error_code) {
                    (void)p;
                    ++cb_cnt;
                }));
        } catch (const ::asio::system_error& e) {
            threw = (e.code() == sluice::asio::make_error_code(SLC_ERR_INTERNAL));
        }
        C_CHECK(threw);
        target_ioc.run();
        C_CHECK(cb_cnt == 0);
        C_CHECK(weak_pl.expired());

        // Same check on an already-destroyed bridge with bound silently-rejecting executor:
        ::asio::io_context bridge_ioc;
        auto br_r = sluice::asio::make_cq_bridge(bridge_ioc);
        C_CHECK(br_r.has_value());
        auto br = std::move(*br_r);
        bool first_shut = false;
        br.async_shutdown([&](std::error_code ec) { C_CHECK(!ec); first_shut = true; });
        bridge_ioc.run();
        C_CHECK(first_shut);

        target_ioc.restart();
        target_ioc.test_set_silent_drop_next(1);
        int cb_cnt2 = 0;
        bool threw2 = false;
        try {
            br.async_shutdown(::asio::bind_executor(
                target_ioc.get_executor(),
                [&cb_cnt2](std::error_code) { ++cb_cnt2; }));
        } catch (const ::asio::system_error& e) {
            threw2 = (e.code() == sluice::asio::make_error_code(SLC_ERR_INTERNAL));
        }
        C_CHECK(threw2);
        target_ioc.run();
        C_CHECK(cb_cnt2 == 0);
    }

    // integ-M02: shutdown() when bridge strand silently drops first-hop post MUST return
    // Error::internal (NOT Error::no_mem) and keep the bridge cleanly in kOpen.
    {
        ::asio::io_context bridge_ioc;
        auto br_r = sluice::asio::make_cq_bridge(bridge_ioc);
        C_CHECK(br_r.has_value());
        auto br = std::move(*br_r);

        bridge_ioc.test_set_silent_drop_next(1);
        auto st = br.shutdown();
        C_CHECK(!st.has_value() && st.error() == Error::internal);

        // Fresh bridge with failed first-hop shutdown stays kOpen and cleanly shuts down!
        bool shut_ok = false;
        br.async_shutdown([&](std::error_code ec) {
            C_CHECK(!ec);
            shut_ok = true;
        });
        bridge_ioc.run();
        C_CHECK(shut_ok);
    }
#endif
    std::printf("[PASS] C-11 r6_integ_block_regressions\n");
}

} // namespace

int main() {
    test_c1_four_phase_shutdown_and_late_closures();
    test_c2_timer_fault_injection_and_recovery();
    test_c3_cancel_token_mode_and_active_deadline_chaos();
    test_c4_batch_wait_boundaries();
    test_c5_finalize_destroy_l0_paths();
    test_c6_intrusive_executor_quiesce_and_nested_strand();
    test_c7_wake_fn_and_external_notifier();
    test_r1_p2_block_regressions();
    test_c9_r2_block_and_integ_regressions();
    test_c10_r5_integ_block_regressions();
    test_c11_r6_integ_block_regressions();
    std::printf("ALL test_v05_asio_cq_bridge_chaos (C-1..C-11) checks passed!\n");
    return 0;
}
