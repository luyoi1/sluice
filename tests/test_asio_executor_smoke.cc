#include <sluice/asio.hpp>

#include <asio/as_tuple.hpp>
#include <asio/awaitable.hpp>
#include <asio/bind_executor.hpp>
#include <asio/cancel_after.hpp>
#include <asio/co_spawn.hpp>
#include <asio/deferred.hpp>
#include <asio/experimental/parallel_group.hpp>
#include <asio/post.hpp>
#include <asio/steady_timer.hpp>
#include <asio/strand.hpp>
#include <asio/use_awaitable.hpp>
#include <asio/use_future.hpp>

#include <atomic>
#include <barrier>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <exception>
#include <future>
#include <memory>
#include <thread>
#include <type_traits>

#if defined(__SANITIZE_ADDRESS__)
#  define SLC_ASIO_TEST_HAS_ASAN 1
#elif defined(__has_feature)
#  if __has_feature(address_sanitizer)
#    define SLC_ASIO_TEST_HAS_ASAN 1
#  endif
#endif

#if defined(SLC_ASIO_TEST_HAS_ASAN)
#  include <sanitizer/asan_interface.h>
#endif

#define SLC_CHECK(cond)                                                          \
    do {                                                                         \
        if (!(cond)) {                                                           \
            std::fprintf(stderr, "CHECK FAILED at %s:%d: %s\n", __FILE__,        \
                         __LINE__, #cond);                                       \
            std::abort();                                                        \
        }                                                                        \
    } while (0)

static_assert(asio::execution::is_executor<sluice::asio::executor>::value,
              "sluice::asio::executor must satisfy Asio execution::is_executor");
static_assert(std::is_convertible_v<sluice::asio::executor, asio::any_io_executor>,
              "sluice::asio::executor must convert to asio::any_io_executor");

namespace {

struct AsioSlotPad {
    uint64_t magic;
    uint32_t data[4];
};

constexpr uint64_t kAsioSlotTag = 0x4153494F534C4F54ULL;

slc_err_t asio_ws_init(uint32_t, void*, void** out_ws) {
    auto* p = new AsioSlotPad{kAsioSlotTag, {1, 2, 3, 4}};
    *out_ws = p;
    return SLC_OK;
}

void asio_ws_destroy(uint32_t, void*, void* ws) {
    delete static_cast<AsioSlotPad*>(ws);
}

asio::awaitable<int> smoke_coro(sluice::Engine& eng,
                                sluice::ByteGate& gate,
                                sluice::ResourceLane& lane,
                                sluice::asio::executor p1_ex,
                                sluice::asio::executor p0_ex,
                                std::atomic<int>* worker_hits) {
    SLC_CHECK(p1_ex.running_in_this_thread());
    worker_hits->fetch_add(1, std::memory_order_relaxed);

    /* Borrow WorkerSlot before co_await, capture pointer, and verify ASan catches cross-co_await escape */
    AsioSlotPad* escaped_pad = nullptr;
    SLC_CHECK(sluice::with_current_slot<AsioSlotPad>(
        eng, kAsioSlotTag, [&](uint32_t, AsioSlotPad& pad) noexcept {
            SLC_CHECK(pad.magic == kAsioSlotTag);
            escaped_pad = &pad;
        }) == SLC_OK);
    SLC_CHECK(escaped_pad != nullptr);

    /* Hop to P0_Egress executor and verify resumption stays on Sluice engine */
    co_await asio::post(p0_ex, asio::use_awaitable);
    SLC_CHECK(p0_ex.running_in_this_thread());
    worker_hits->fetch_add(1, std::memory_order_relaxed);

    /* Hop back to P1_Compute (single-worker engine guarantees same slot) */
    co_await asio::post(p1_ex, asio::use_awaitable);
    SLC_CHECK(p1_ex.running_in_this_thread());
#if defined(SLC_ASIO_TEST_HAS_ASAN)
    SLC_CHECK(__asan_address_is_poisoned(escaped_pad) != 0);
#endif
    worker_hits->fetch_add(1, std::memory_order_relaxed);

    /* Verify asio::cancel_after compiles & executes with real ByteGate and ResourceLane */
    auto [over_ec, over_lease] = co_await sluice::asio::async_acquire(
        gate, nullptr, 0, SLC_LANE_FAST, 4096,
        asio::cancel_after(std::chrono::seconds(420), asio::use_awaitable));
    SLC_CHECK(over_ec == SLC_ERR_OVER_BUDGET);
    SLC_CHECK(!over_lease);
    SLC_CHECK(p1_ex.running_in_this_thread());

    auto [acq_ec, acq_lease] = co_await sluice::asio::async_acquire(
        gate, nullptr, 0, SLC_LANE_FAST, 1024,
        asio::cancel_after(std::chrono::seconds(420), asio::use_awaitable));
    SLC_CHECK(acq_ec == SLC_OK);
    SLC_CHECK(static_cast<bool>(acq_lease));
    acq_lease.reset();
    SLC_CHECK(p1_ex.running_in_this_thread());

    auto [lane_ec, leaf_rc] = co_await sluice::asio::async_with_permit(
        lane, nullptr, 1, SLC_LANE_FAST,
        [](uint32_t, void*) noexcept -> slc_err_t { return SLC_OK; },
        asio::cancel_after(std::chrono::seconds(420), asio::use_awaitable));
    SLC_CHECK(lane_ec == SLC_OK);
    SLC_CHECK(leaf_rc == SLC_OK);
    SLC_CHECK(p1_ex.running_in_this_thread());

    /* Verify asio::deferred works on open engine */
    auto [def_ec, def_lease] = co_await sluice::asio::async_acquire(
        gate, nullptr, 2, SLC_LANE_FAST, 512, asio::deferred);
    SLC_CHECK(def_ec == SLC_OK);
    SLC_CHECK(static_cast<bool>(def_lease));
    def_lease.reset();

    auto [def_lane_ec, def_leaf_rc] = co_await sluice::asio::async_with_permit(
        lane, nullptr, 3, SLC_LANE_FAST,
        [](uint32_t, void*) noexcept -> slc_err_t { return SLC_OK; },
        asio::deferred);
    SLC_CHECK(def_lane_ec == SLC_OK);
    SLC_CHECK(def_leaf_rc == SLC_OK);

    co_return 42;
}

} // namespace

int main() {
    slc_slot_workspace_ops_t ws_ops{};
    SLC_CHECK(slc_slot_workspace_ops_init(&ws_ops, sizeof(ws_ops)) == SLC_OK);
    ws_ops.type_tag = kAsioSlotTag;
    ws_ops.workspace_bytes = sizeof(AsioSlotPad);
    ws_ops.init = asio_ws_init;
    ws_ops.destroy = asio_ws_destroy;

    sluice::EngineOptions opts;
    opts.compute_threads(1).workspace_ops(&ws_ops);
    sluice::Engine eng;
    SLC_CHECK(sluice::Engine::create(opts, eng) == SLC_OK);

    sluice::ByteGate gate;
    SLC_CHECK(sluice::ByteGate::create(eng, 2048, 256, false, gate) == SLC_OK);
    sluice::ResourceLane lane;
    SLC_CHECK(sluice::ResourceLane::create(eng, 1, 0, nullptr, lane) == SLC_OK);

    auto p1_ex = sluice::asio::make_executor(eng, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST);
    auto p0_ex = p1_ex.with(SLC_PRIO_P0_EGRESS, SLC_LANE_FAST);

    SLC_CHECK(asio::query(p1_ex, asio::execution::occupancy) == 1);
    SLC_CHECK(p1_ex != p0_ex);

    /* Verify generalized allocator_t<ProtoAllocator> and outstanding_work_t prefer/require */
    {
        std::allocator<int> custom_alloc;
        auto ex_alloc_req = asio::require(p1_ex, asio::execution::allocator(custom_alloc));
        auto ex_alloc_pref = asio::prefer(p1_ex, asio::execution::allocator(custom_alloc));
        auto ex_tracked = asio::prefer(p1_ex, asio::execution::outstanding_work.tracked);
        auto ex_untracked = asio::require(p1_ex, asio::execution::outstanding_work.untracked);
        auto wg = asio::make_work_guard(p1_ex);
        SLC_CHECK(ex_alloc_req == p1_ex);
        SLC_CHECK(ex_alloc_pref == p1_ex);
        SLC_CHECK(ex_tracked == p1_ex);
        SLC_CHECK(ex_untracked == p1_ex);
        wg.reset();
    }

    /* Verify cancel_after also works with asio::steady_timer on system executor.
     * Asio's timed_cancel_op requires handle_op & handle_timer to execute serialized;
     * bind_executor(make_strand(system_executor{}), use_future) prevents multi-thread races. */
    {
        asio::steady_timer timer(asio::system_executor{}, std::chrono::milliseconds(5));
        auto f_timer = timer.async_wait(
            asio::cancel_after(
                std::chrono::seconds(420),
                asio::bind_executor(asio::make_strand(asio::system_executor{}), asio::use_future)));
        f_timer.get();
    }

    std::atomic<int> hits{0};
    auto fut = asio::co_spawn(p1_ex, smoke_coro(eng, gate, lane, p1_ex, p0_ex, &hits), asio::use_future);
    int val = fut.get();
    SLC_CHECK(val == 42);
    SLC_CHECK(hits.load() == 3);

    SLC_CHECK(lane.close() == SLC_OK);
    SLC_CHECK(gate.close() == SLC_OK);
    SLC_CHECK(eng.close(5000) == SLC_OK);

    /* R6-02: Verify use_future & co_spawn + use_awaitable on a closed target engine:
     * - direct use_future initiation throws synchronously;
     * - inside co_spawn(..., use_future), try/catch around co_await catches SLC_ERR_ENGINE_CLOSING,
     *   rethrows it cleanly, runner_ioc.run() returns normally (does NOT escape event loop),
     *   and future.get() receives asio::system_error(SLC_ERR_ENGINE_CLOSING). */
    {
        sluice::Engine closed_eng;
        SLC_CHECK(sluice::Engine::create(opts, closed_eng) == SLC_OK);
        sluice::ByteGate closed_gate;
        SLC_CHECK(sluice::ByteGate::create(closed_eng, 1024, 128, false, closed_gate) == SLC_OK);
        sluice::ResourceLane closed_lane;
        SLC_CHECK(sluice::ResourceLane::create(closed_eng, 1, 0, nullptr, closed_lane) == SLC_OK);

        auto closed_ex = sluice::asio::make_executor(closed_eng, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST);
        SLC_CHECK(closed_eng.request_close() == SLC_OK);

        bool sync_caught = false;
        try {
            (void)sluice::asio::async_acquire(
                closed_gate, nullptr, 0, SLC_LANE_FAST, 64,
                asio::bind_executor(closed_ex, asio::use_future));
        } catch (const asio::system_error& e) {
            sync_caught = (e.code() == sluice::asio::make_error_code(SLC_ERR_ENGINE_CLOSING));
        }
        SLC_CHECK(sync_caught);

        asio::io_context runner_ioc;
        bool acq_inner_caught = false;
        auto acq_fut = asio::co_spawn(
            runner_ioc,
            [closed_ex, &closed_gate, &acq_inner_caught]() -> asio::awaitable<void> {
                try {
                    (void)co_await sluice::asio::async_acquire(
                        closed_gate, nullptr, 0, SLC_LANE_FAST, 64,
                        asio::bind_executor(closed_ex, asio::use_awaitable));
                } catch (const asio::system_error& e) {
                    acq_inner_caught =
                        (e.code() == sluice::asio::make_error_code(SLC_ERR_ENGINE_CLOSING));
                    throw;
                }
            },
            asio::use_future);

        bool lane_inner_caught = false;
        auto lane_fut = asio::co_spawn(
            runner_ioc,
            [closed_ex, &closed_lane, &lane_inner_caught]() -> asio::awaitable<void> {
                try {
                    (void)co_await sluice::asio::async_with_permit(
                        closed_lane, nullptr, 0, SLC_LANE_FAST,
                        [](uint32_t, void*) noexcept -> slc_err_t { return SLC_OK; },
                        asio::bind_executor(closed_ex, asio::use_awaitable));
                } catch (const asio::system_error& e) {
                    lane_inner_caught =
                        (e.code() == sluice::asio::make_error_code(SLC_ERR_ENGINE_CLOSING));
                    throw;
                }
            },
            asio::use_future);

        runner_ioc.run();
        SLC_CHECK(acq_inner_caught);
        SLC_CHECK(lane_inner_caught);
        SLC_CHECK(acq_fut.wait_for(std::chrono::seconds(0)) == std::future_status::ready);
        SLC_CHECK(lane_fut.wait_for(std::chrono::seconds(0)) == std::future_status::ready);

        bool acq_fut_caught = false;
        try {
            acq_fut.get();
        } catch (const asio::system_error& e) {
            acq_fut_caught = (e.code() == sluice::asio::make_error_code(SLC_ERR_ENGINE_CLOSING));
        }
        SLC_CHECK(acq_fut_caught);

        bool lane_fut_caught = false;
        try {
            lane_fut.get();
        } catch (const asio::system_error& e) {
            lane_fut_caught = (e.code() == sluice::asio::make_error_code(SLC_ERR_ENGINE_CLOSING));
        }
        SLC_CHECK(lane_fut_caught);

        /* P2-Fable-F3: asio::deferred on closed engine MUST also be catchable inside coroutine
         * without escaping runner_ioc.run() or calling std::terminate(). */
        bool def_acq_inner_caught = false;
        auto def_acq_fut = asio::co_spawn(
            runner_ioc,
            [closed_ex, &closed_gate, &def_acq_inner_caught]() -> asio::awaitable<void> {
                try {
                    (void)co_await sluice::asio::async_acquire(
                        closed_gate, nullptr, 0, SLC_LANE_FAST, 64,
                        asio::bind_executor(closed_ex, asio::deferred));
                } catch (const asio::system_error& e) {
                    def_acq_inner_caught =
                        (e.code() == sluice::asio::make_error_code(SLC_ERR_ENGINE_CLOSING));
                    throw;
                }
            },
            asio::use_future);

        bool def_lane_inner_caught = false;
        auto def_lane_fut = asio::co_spawn(
            runner_ioc,
            [closed_ex, &closed_lane, &def_lane_inner_caught]() -> asio::awaitable<void> {
                try {
                    (void)co_await sluice::asio::async_with_permit(
                        closed_lane, nullptr, 0, SLC_LANE_FAST,
                        [](uint32_t, void*) noexcept -> slc_err_t { return SLC_OK; },
                        asio::bind_executor(closed_ex, asio::deferred));
                } catch (const asio::system_error& e) {
                    def_lane_inner_caught =
                        (e.code() == sluice::asio::make_error_code(SLC_ERR_ENGINE_CLOSING));
                    throw;
                }
            },
            asio::use_future);

        runner_ioc.restart();
        runner_ioc.run();
        SLC_CHECK(def_acq_inner_caught);
        SLC_CHECK(def_lane_inner_caught);
        SLC_CHECK(def_acq_fut.wait_for(std::chrono::seconds(0)) == std::future_status::ready);
        SLC_CHECK(def_lane_fut.wait_for(std::chrono::seconds(0)) == std::future_status::ready);

        bool def_acq_fut_caught = false;
        try {
            def_acq_fut.get();
        } catch (const asio::system_error& e) {
            def_acq_fut_caught = (e.code() == sluice::asio::make_error_code(SLC_ERR_ENGINE_CLOSING));
        }
        SLC_CHECK(def_acq_fut_caught);

        bool def_lane_fut_caught = false;
        try {
            def_lane_fut.get();
        } catch (const asio::system_error& e) {
            def_lane_fut_caught = (e.code() == sluice::asio::make_error_code(SLC_ERR_ENGINE_CLOSING));
        }
        SLC_CHECK(def_lane_fut_caught);

        /* Bare asio::deferred running directly on Sluice worker_loop (noexcept) after request_close() */
        {
            sluice::Engine def_eng;
            SLC_CHECK(sluice::Engine::create(opts, def_eng) == SLC_OK);
            sluice::ByteGate def_gate;
            SLC_CHECK(sluice::ByteGate::create(def_eng, 1024, 128, false, def_gate) == SLC_OK);
            auto def_ex = sluice::asio::make_executor(def_eng, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST);

            std::atomic<bool> def_worker_caught{false};
            auto def_worker_fut = asio::co_spawn(
                def_ex,
                [&def_eng, &def_gate, &def_worker_caught]() -> asio::awaitable<void> {
                    SLC_CHECK(def_eng.request_close() == SLC_OK);
                    try {
                        (void)co_await sluice::asio::async_acquire(
                            def_gate, nullptr, 0, SLC_LANE_FAST, 64, asio::deferred);
                    } catch (const asio::system_error& e) {
                        def_worker_caught.store(
                            e.code() == sluice::asio::make_error_code(SLC_ERR_ENGINE_CLOSING),
                            std::memory_order_release);
                        throw;
                    }
                },
                asio::use_future);

            bool def_worker_fut_caught = false;
            try {
                def_worker_fut.get();
            } catch (const asio::system_error& e) {
                def_worker_fut_caught =
                    (e.code() == sluice::asio::make_error_code(SLC_ERR_ENGINE_CLOSING));
            }
            SLC_CHECK(def_worker_caught.load(std::memory_order_acquire));
            SLC_CHECK(def_worker_fut_caught);
            SLC_CHECK(def_gate.close() == SLC_OK);
            SLC_CHECK(def_eng.close(5000) == SLC_OK);
        }

        SLC_CHECK(closed_lane.close() == SLC_OK);
        SLC_CHECK(closed_gate.close() == SLC_OK);
        SLC_CHECK(closed_eng.close(0) == SLC_OK);
    }

    /* P2a R3-1 (BLOCK #1): Concurrent launch of two copies of DeferredSluiceOp MUST be race-free,
     * execute each completion once, and allow clean engine drain/close. */
    {
        sluice::Engine conc_eng;
        SLC_CHECK(sluice::Engine::create(opts, conc_eng) == SLC_OK);
        sluice::ByteGate conc_gate;
        SLC_CHECK(sluice::ByteGate::create(conc_eng, 2048, 256, false, conc_gate) == SLC_OK);
        sluice::ResourceLane conc_lane;
        SLC_CHECK(sluice::ResourceLane::create(conc_eng, 2, 0, nullptr, conc_lane) == SLC_OK);
        auto conc_ex = sluice::asio::make_executor(conc_eng, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST);

        /* 1a. Plain deferred copied & launched concurrently with executor-bound 3-arg handlers */
        {
            auto d = sluice::asio::async_acquire(
                conc_gate, nullptr, 0, SLC_LANE_FAST, 64, asio::deferred);
            std::barrier<> go{2};
            std::atomic<int> hits{0};
            auto launch = [d, conc_ex, &go, &hits]() mutable {
                auto h = asio::bind_executor(
                    conc_ex,
                    [conc_ex, &hits](auto&&... args) {
                        static_assert(sizeof...(args) == 3);
                        auto tup = std::forward_as_tuple(std::forward<decltype(args)>(args)...);
                        SLC_CHECK(!std::get<0>(tup));
                        SLC_CHECK(std::get<1>(tup) == SLC_OK);
                        SLC_CHECK(static_cast<bool>(std::get<2>(tup)));
                        SLC_CHECK(conc_ex.running_in_this_thread());
                        std::get<2>(tup).reset();
                        hits.fetch_add(1, std::memory_order_acq_rel);
                    });
                go.arrive_and_wait();
                std::move(d)(std::move(h));
            };
            std::thread t1(launch);
            std::thread t2(launch);
            t1.join();
            t2.join();
            while (hits.load(std::memory_order_acquire) < 2) {
                std::this_thread::yield();
            }
            SLC_CHECK(hits.load(std::memory_order_acquire) == 2);
        }

        /* 1b. bind_executor(conc_ex, deferred) copied & launched concurrently */
        {
            auto d_bound = sluice::asio::async_acquire(
                conc_gate, nullptr, 1, SLC_LANE_FAST, 64,
                asio::bind_executor(conc_ex, asio::deferred));
            std::barrier<> go{2};
            std::atomic<int> hits{0};
            auto launch = [d_bound, conc_ex, &go, &hits]() mutable {
                auto h = [conc_ex, &hits](std::exception_ptr eptr, slc_err_t ec, sluice::LeaseGuard lease) {
                    SLC_CHECK(!eptr && ec == SLC_OK && static_cast<bool>(lease));
                    SLC_CHECK(conc_ex.running_in_this_thread());
                    lease.reset();
                    hits.fetch_add(1, std::memory_order_acq_rel);
                };
                go.arrive_and_wait();
                std::move(d_bound)(std::move(h));
            };
            std::thread t1(launch);
            std::thread t2(launch);
            t1.join();
            t2.join();
            while (hits.load(std::memory_order_acquire) < 2) {
                std::this_thread::yield();
            }
            SLC_CHECK(hits.load(std::memory_order_acquire) == 2);
        }

        /* 1c. Concurrent 2-copy async_with_permit deferred launch */
        {
            auto d_lane = sluice::asio::async_with_permit(
                conc_lane, nullptr, 2, SLC_LANE_FAST,
                [](uint32_t, void*) noexcept -> slc_err_t { return SLC_OK; },
                asio::deferred);
            std::barrier<> go{2};
            std::atomic<int> hits{0};
            auto launch = [d_lane, conc_ex, &go, &hits]() mutable {
                auto h = asio::bind_executor(
                    conc_ex,
                    [conc_ex, &hits](std::exception_ptr eptr, slc_err_t op_ec, slc_err_t leaf_rc) {
                        SLC_CHECK(!eptr && op_ec == SLC_OK && leaf_rc == SLC_OK);
                        SLC_CHECK(conc_ex.running_in_this_thread());
                        hits.fetch_add(1, std::memory_order_acq_rel);
                    });
                go.arrive_and_wait();
                std::move(d_lane)(std::move(h));
            };
            std::thread t1(launch);
            std::thread t2(launch);
            t1.join();
            t2.join();
            while (hits.load(std::memory_order_acquire) < 2) {
                std::this_thread::yield();
            }
            SLC_CHECK(hits.load(std::memory_order_acquire) == 2);
        }

        /* P2a R3-2 (MAJOR #2): Value-category-aligned SFINAE (TokT&&) */
        {
            struct Done {
                std::atomic<int>* hits2 = nullptr;
                std::atomic<int>* hits3 = nullptr;
                void operator()(slc_err_t ec, sluice::LeaseGuard lease) const {
                    SLC_CHECK(ec == SLC_OK && static_cast<bool>(lease));
                    lease.reset();
                    hits2->fetch_add(1, std::memory_order_acq_rel);
                }
                void operator()(std::exception_ptr, slc_err_t, sluice::LeaseGuard) & {
                    hits3->fetch_add(1, std::memory_order_acq_rel);
                }
            };
            struct RvalueOnly3 {
                std::atomic<int>* hits = nullptr;
                void operator()(std::exception_ptr eptr, slc_err_t ec, sluice::LeaseGuard lease) && {
                    SLC_CHECK(!eptr && ec == SLC_OK && static_cast<bool>(lease));
                    lease.reset();
                    hits->fetch_add(1, std::memory_order_acq_rel);
                }
            };
            struct LaneDone {
                std::atomic<int>* hits2 = nullptr;
                std::atomic<int>* hits3 = nullptr;
                void operator()(slc_err_t op_ec, slc_err_t leaf_rc) const {
                    SLC_CHECK(op_ec == SLC_OK && leaf_rc == SLC_OK);
                    hits2->fetch_add(1, std::memory_order_acq_rel);
                }
                void operator()(std::exception_ptr, slc_err_t, slc_err_t) & {
                    hits3->fetch_add(1, std::memory_order_acq_rel);
                }
            };
            struct LaneRvalueOnly3 {
                std::atomic<int>* hits = nullptr;
                void operator()(std::exception_ptr eptr, slc_err_t op_ec, slc_err_t leaf_rc) && {
                    SLC_CHECK(!eptr && op_ec == SLC_OK && leaf_rc == SLC_OK);
                    hits->fetch_add(1, std::memory_order_acq_rel);
                }
            };

            std::atomic<int> d_hits2{0}, d_hits3{0}, rv_hits{0};
            auto d1 = sluice::asio::async_acquire(
                conc_gate, nullptr, 3, SLC_LANE_FAST, 64, asio::deferred);
            std::move(d1)(Done{&d_hits2, &d_hits3});
            auto d2 = sluice::asio::async_acquire(
                conc_gate, nullptr, 4, SLC_LANE_FAST, 64, asio::deferred);
            std::move(d2)(RvalueOnly3{&rv_hits});

            std::atomic<int> l_hits2{0}, l_hits3{0}, l_rv_hits{0};
            auto dl1 = sluice::asio::async_with_permit(
                conc_lane, nullptr, 5, SLC_LANE_FAST,
                [](uint32_t, void*) noexcept -> slc_err_t { return SLC_OK; },
                asio::deferred);
            std::move(dl1)(LaneDone{&l_hits2, &l_hits3});
            auto dl2 = sluice::asio::async_with_permit(
                conc_lane, nullptr, 6, SLC_LANE_FAST,
                [](uint32_t, void*) noexcept -> slc_err_t { return SLC_OK; },
                asio::deferred);
            std::move(dl2)(LaneRvalueOnly3{&l_rv_hits});

            while (d_hits2.load(std::memory_order_acquire) < 1 ||
                   rv_hits.load(std::memory_order_acquire) < 1 ||
                   l_hits2.load(std::memory_order_acquire) < 1 ||
                   l_rv_hits.load(std::memory_order_acquire) < 1) {
                std::this_thread::yield();
            }
            SLC_CHECK(d_hits2.load() == 1 && d_hits3.load() == 0 && rv_hits.load() == 1);
            SLC_CHECK(l_hits2.load() == 1 && l_hits3.load() == 0 && l_rv_hits.load() == 1);
        }

        /* parallel_group compiles and runs cleanly with DeferredSluiceOp */
        {
            auto pg_fut = asio::experimental::make_parallel_group(
                sluice::asio::async_acquire(
                    conc_gate, nullptr, 7, SLC_LANE_FAST, 64,
                    asio::bind_executor(conc_ex, asio::deferred)),
                sluice::asio::async_with_permit(
                    conc_lane, nullptr, 8, SLC_LANE_FAST,
                    [](uint32_t, void*) noexcept -> slc_err_t { return SLC_OK; },
                    asio::bind_executor(conc_ex, asio::deferred)))
                .async_wait(asio::experimental::wait_for_all(), asio::use_future);
            auto [order, e1, ec1, lg1, e2, ec2, lrc2] = pg_fut.get();
            (void)order;
            SLC_CHECK(!e1 && ec1 == SLC_OK && static_cast<bool>(lg1));
            SLC_CHECK(!e2 && ec2 == SLC_OK && lrc2 == SLC_OK);
            lg1.reset();
        }

        SLC_CHECK(conc_lane.close() == SLC_OK);
        SLC_CHECK(conc_gate.close() == SLC_OK);
        SLC_CHECK(conc_eng.close(5000) == SLC_OK);
    }

    /* P2a R3-3 (MAJOR #3): Rejected initiation on closed Sluice strand MUST throw synchronously
     * and NEVER execute the user handler off-strand on the calling thread; alive external
     * io_context strand still receives SLC_ERR_ENGINE_CLOSING via post. */
    {
        sluice::Engine rej_eng;
        SLC_CHECK(sluice::Engine::create(opts, rej_eng) == SLC_OK);
        sluice::ByteGate rej_gate;
        SLC_CHECK(sluice::ByteGate::create(rej_eng, 1024, 128, false, rej_gate) == SLC_OK);
        sluice::ResourceLane rej_lane;
        SLC_CHECK(sluice::ResourceLane::create(rej_eng, 1, 0, nullptr, rej_lane) == SLC_OK);
        auto rej_ex = sluice::asio::make_executor(rej_eng, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST);
        auto st = asio::make_strand(rej_ex);

        auto d_gate = sluice::asio::async_acquire(
            rej_gate, nullptr, 0, SLC_LANE_FAST, 64, asio::deferred);
        auto d_lane = sluice::asio::async_with_permit(
            rej_lane, nullptr, 1, SLC_LANE_FAST,
            [](uint32_t, void*) noexcept -> slc_err_t { return SLC_OK; },
            asio::deferred);
        SLC_CHECK(rej_eng.request_close() == SLC_OK);

        std::atomic<bool> gate_cb_called{false};
        bool gate_caught = false;
        try {
            std::move(d_gate)(asio::bind_executor(
                st,
                [st, &gate_cb_called](auto&&...) {
                    SLC_CHECK(st.running_in_this_thread());
                    gate_cb_called.store(true, std::memory_order_release);
                }));
        } catch (const asio::system_error& e) {
            gate_caught = (e.code() == sluice::asio::make_error_code(SLC_ERR_ENGINE_CLOSING));
        }
        SLC_CHECK(gate_caught);
        SLC_CHECK(!gate_cb_called.load(std::memory_order_acquire));

        std::atomic<bool> lane_cb_called{false};
        bool lane_caught = false;
        try {
            std::move(d_lane)(asio::bind_executor(
                st,
                [st, &lane_cb_called](auto&&...) {
                    SLC_CHECK(st.running_in_this_thread());
                    lane_cb_called.store(true, std::memory_order_release);
                }));
        } catch (const asio::system_error& e) {
            lane_caught = (e.code() == sluice::asio::make_error_code(SLC_ERR_ENGINE_CLOSING));
        }
        SLC_CHECK(lane_caught);
        SLC_CHECK(!lane_cb_called.load(std::memory_order_acquire));

        /* Alive external io_context strand receives SLC_ERR_ENGINE_CLOSING on-strand */
        asio::io_context ext_ioc;
        auto ext_st = asio::make_strand(ext_ioc.get_executor());
        std::atomic<bool> ext_cb_ran{false};
        auto d_ext = sluice::asio::async_acquire(
            rej_gate, nullptr, 2, SLC_LANE_FAST, 64, asio::deferred);
        std::move(d_ext)(asio::bind_executor(
            ext_st,
            [ext_st, &ext_cb_ran](std::exception_ptr eptr, slc_err_t ec, sluice::LeaseGuard lg) {
                SLC_CHECK(ext_st.running_in_this_thread());
                SLC_CHECK(!eptr && ec == SLC_ERR_ENGINE_CLOSING && !lg);
                ext_cb_ran.store(true, std::memory_order_release);
            }));
        SLC_CHECK(!ext_cb_ran.load(std::memory_order_acquire));
        ext_ioc.run();
        SLC_CHECK(ext_cb_ran.load(std::memory_order_acquire));

        SLC_CHECK(rej_lane.close() == SLC_OK);
        SLC_CHECK(rej_gate.close() == SLC_OK);
        SLC_CHECK(rej_eng.close(0) == SLC_OK);
    }

    std::printf("test_asio_executor_smoke passed\n");
    return 0;
}
