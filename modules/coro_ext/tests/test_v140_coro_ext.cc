// v1.4.0 modules/coro_ext test suite (`V14-T4B`):
//   - broadcast.hpp: BroadcastChannel<T, Cap> 1-to-N delivery, lag detection, async recv, close & cancel
//   - oneshot.hpp: Oneshot<T> send/recv, close -> Error::engine_closing, cancel, SelectBranchTraits
//   - scoped_ext.hpp: AsyncErrScope fail-fast cancellation + first_error, BoundedAsyncScope<MaxInflight>

#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <utility>

#include <sluice/coro_ext.hpp>

using namespace sluice::cxx;
using namespace sluice::cxx::coro;
using namespace sluice::coro_ext;

namespace {

int g_failures = 0;

#define CHECK(expr)                                                              \
    do {                                                                         \
        if (!(expr)) {                                                           \
            std::fprintf(stderr, "FAIL %s:%d: %s\n", __FILE__, __LINE__, #expr); \
            ++g_failures;                                                        \
        }                                                                        \
    } while (0)

using TestPool = CoroFramePool<65536u, 32u>;

void test_broadcast_sync_and_lag() {
    BroadcastChannel<int, 2u> ch;
    auto sub_fast = ch.subscribe();
    auto sub_slow = ch.subscribe();

    CHECK(ch.try_send(10));
    CHECK(ch.try_send(20));

    auto f1 = sub_fast.try_recv();
    auto f2 = sub_fast.try_recv();
    CHECK(f1.has_value() && f1.value == 10);
    CHECK(f2.has_value() && f2.value == 20);
    CHECK(sub_fast.try_recv().status == BroadcastStatus::empty);

    // Overwrite ring 3 more times while sub_slow is still at seq 0 (write_seq = 5, tail = 3).
    CHECK(ch.try_send(30));
    CHECK(ch.try_send(40));
    CHECK(ch.try_send(50));

    auto lag = sub_slow.try_recv();
    CHECK(lag.is_lagged());
    CHECK(lag.missed_count == 3u);
    CHECK(sub_slow.next_seq() == 3u);

    auto s1 = sub_slow.try_recv();
    auto s2 = sub_slow.try_recv();
    CHECK(s1.has_value() && s1.value == 40);
    CHECK(s2.has_value() && s2.value == 50);

    ch.close();
    CHECK(!ch.try_send(60));
    CHECK(ch.is_closed());
    CHECK(sub_slow.try_recv().is_closed());
}

void test_broadcast_async_cancel_and_close() {
    auto pool = std::make_unique<TestPool>();
    EngineConfig ecfg{};
    ecfg.compute_threads = 2u;
    auto eng_res = Engine::create(ecfg);
    CHECK(static_cast<bool>(eng_res));
    EngineScheduler sched{eng_res->native_handle()};

    auto driver = [&](std::allocator_arg_t, TestPool&) -> Task<Status> {
        BroadcastChannel<int, 4u> ch;
        auto sub1 = ch.subscribe();
        auto sub2 = ch.subscribe();
        auto sub_cancel = ch.subscribe();

        std::atomic<int> sum1{0};
        std::atomic<int> sum2{0};
        std::atomic<int> saw_closed{0};
        std::atomic<int> saw_cancelled{0};

        CancelSource cancel_src;
        AsyncScope scope(sched);

        auto reader = [](std::allocator_arg_t, TestPool&,
                         BroadcastChannel<int, 4u>::Subscriber* sub,
                         std::atomic<int>* out_sum,
                         std::atomic<int>* out_closed) noexcept -> Task<void> {
            for (;;) {
                auto r = co_await sub->recv();
                if (r.has_value()) {
                    out_sum->fetch_add(r.value, std::memory_order_acq_rel);
                } else if (r.is_closed()) {
                    out_closed->fetch_add(1, std::memory_order_acq_rel);
                    break;
                }
            }
            co_return;
        };

        auto cancel_reader = [](std::allocator_arg_t, TestPool&,
                                BroadcastChannel<int, 4u>::Subscriber* sub,
                                CancelToken tok,
                                std::atomic<int>* out_cancelled) noexcept -> Task<void> {
            auto r = co_await sub->recv(tok);
            if (r.is_cancelled()) {
                out_cancelled->fetch_add(1, std::memory_order_acq_rel);
            }
            co_return;
        };

        CHECK(static_cast<bool>(scope.spawn(reader(std::allocator_arg, *pool, &sub1, &sum1, &saw_closed))));
        CHECK(static_cast<bool>(scope.spawn(reader(std::allocator_arg, *pool, &sub2, &sum2, &saw_closed))));
        CHECK(static_cast<bool>(scope.spawn(cancel_reader(
            std::allocator_arg, *pool, &sub_cancel, cancel_src.token(), &saw_cancelled))));

        (void)cancel_src.request_cancel(Error::cancelled);
        (void)co_await sleep_for(sched, 5u);

        CHECK(ch.try_send(1));
        CHECK(ch.try_send(2));
        CHECK(ch.try_send(3));
        (void)co_await sleep_for(sched, 5u);
        ch.close();

        const Status jst = co_await scope.join();
        CHECK(static_cast<bool>(jst));
        CHECK(sum1.load(std::memory_order_acquire) == 6);
        CHECK(sum2.load(std::memory_order_acquire) == 6);
        CHECK(saw_closed.load(std::memory_order_acquire) == 2);
        CHECK(saw_cancelled.load(std::memory_order_acquire) == 1);
        co_return Status::ok();
    };

    CHECK(static_cast<bool>(sync_wait(driver(std::allocator_arg, *pool))));
}

void test_oneshot_and_select() {
    auto pool = std::make_unique<TestPool>();
    EngineConfig ecfg{};
    ecfg.compute_threads = 2u;
    auto eng_res = Engine::create(ecfg);
    CHECK(static_cast<bool>(eng_res));
    EngineScheduler sched{eng_res->native_handle()};

    auto driver = [&](std::allocator_arg_t, TestPool&) -> Task<Status> {
        // 1) Synchronous send -> recv
        {
            Oneshot<int> os;
            CHECK(os.try_send(42));
            CHECK(!os.try_send(99));
            auto r = co_await os.recv();
            CHECK(r.has_value() && *r == 42);
        }

        // 2) Close without value -> Error::engine_closing
        {
            Oneshot<int> os;
            os.close();
            CHECK(!os.try_send(1));
            auto r = co_await os.recv();
            CHECK(!r.has_value() && r.error() == Error::engine_closing);
        }

        // 3) Async suspended recv + ambient cancel
        {
            Oneshot<int> os;
            CancelSource csrc;
            AsyncScope scope(sched);
            std::atomic<int> got_cancel{0};
            auto waiter = [](std::allocator_arg_t, TestPool&, Oneshot<int>* ch,
                             CancelToken tok, std::atomic<int>* flag) noexcept -> Task<void> {
                auto r = co_await ch->recv(tok);
                if (!r.has_value() && r.error() == Error::cancelled) {
                    flag->store(1, std::memory_order_release);
                }
                co_return;
            };
            CHECK(static_cast<bool>(scope.spawn(waiter(
                std::allocator_arg, *pool, &os, csrc.token(), &got_cancel))));
            (void)csrc.request_cancel(Error::cancelled);
            CHECK(static_cast<bool>(co_await scope.join()));
            CHECK(got_cancel.load(std::memory_order_acquire) == 1);
        }

        // 4) SelectBranchTraits<OneshotRecvBranch<T>> suspended race
        {
            Oneshot<int> os0;
            Oneshot<int> os1;
            AsyncScope scope(sched);

            auto delayed_send = [](std::allocator_arg_t, TestPool&, EngineScheduler s,
                                   Oneshot<int>* target) noexcept -> Task<void> {
                (void)co_await sleep_for(s, 5u);
                (void)target->try_send(777);
                co_return;
            };
            CHECK(static_cast<bool>(scope.spawn(delayed_send(std::allocator_arg, *pool, sched, &os1))));

            auto sel = co_await select(sched, oneshot_recv(os0), oneshot_recv(os1));
            CHECK(sel.has_winner());
            CHECK(sel.index() == 1u);
            CHECK(sel.get<1>().has_value() && *sel.get<1>() == 777);

            CHECK(static_cast<bool>(co_await scope.join()));
        }

        co_return Status::ok();
    };

    CHECK(static_cast<bool>(sync_wait(driver(std::allocator_arg, *pool))));
}

void test_async_err_scope_and_bounded_scope() {
    auto pool = std::make_unique<TestPool>();
    EngineConfig ecfg{};
    ecfg.compute_threads = 4u;
    auto eng_res = Engine::create(ecfg);
    CHECK(static_cast<bool>(eng_res));
    EngineScheduler sched{eng_res->native_handle()};

    auto driver = [&](std::allocator_arg_t, TestPool&) -> Task<Status> {
        // 1) AsyncErrScope all-ok
        {
            AsyncErrScope scope(sched);
            auto ok_child = [](std::allocator_arg_t, TestPool&) noexcept -> Task<Status> {
                co_return Status::ok();
            };
            CHECK(static_cast<bool>(scope.spawn(
                std::allocator_arg, *pool, ok_child(std::allocator_arg, *pool))));
            const Status st = co_await scope.join();
            CHECK(static_cast<bool>(st));
            CHECK(static_cast<bool>(scope.first_error()));
        }

        // 2) AsyncErrScope fail-fast cancels sibling and returns first error
        {
            AsyncErrScope scope(sched);
            std::atomic<int> sibling_cancelled{0};

            auto slow_sibling = [](std::allocator_arg_t, TestPool&, EngineScheduler s,
                                   std::atomic<int>* flag) noexcept -> Task<Status> {
                const auto& env = co_await current_env();
                const Status st = co_await sleep_for(s, 5000u, env.cancel);
                if (!st) {
                    flag->store(1, std::memory_order_release);
                    co_return st;
                }
                co_return Status::ok();
            };

            auto failing_child = [](std::allocator_arg_t, TestPool&, EngineScheduler s) noexcept
                -> Task<Status> {
                (void)co_await sleep_for(s, 5u);
                co_return Error::overloaded;
            };

            CHECK(static_cast<bool>(scope.spawn(
                std::allocator_arg, *pool,
                slow_sibling(std::allocator_arg, *pool, sched, &sibling_cancelled))));
            CHECK(static_cast<bool>(scope.spawn(
                std::allocator_arg, *pool,
                failing_child(std::allocator_arg, *pool, sched))));

            const Status st = co_await scope.join();
            CHECK(!st && st.error() == Error::overloaded);
            CHECK(!scope.first_error() && scope.first_error().error() == Error::overloaded);
            CHECK(sibling_cancelled.load(std::memory_order_acquire) == 1);
        }

        // 3) BoundedAsyncScope<2>: peak inflight never exceeds 2 across 6 tasks
        {
            BoundedAsyncScope<2u> scope(sched);
            CHECK(scope.max_inflight() == 2u);
            std::atomic<int> cur{0};
            std::atomic<int> peak{0};
            std::atomic<int> done{0};

            auto work = [](std::allocator_arg_t, TestPool&, EngineScheduler s,
                           std::atomic<int>* c, std::atomic<int>* p,
                           std::atomic<int>* d) noexcept -> Task<void> {
                const int now = c->fetch_add(1, std::memory_order_acq_rel) + 1;
                int prev = p->load(std::memory_order_acquire);
                while (now > prev &&
                       !p->compare_exchange_weak(
                           prev, now, std::memory_order_acq_rel, std::memory_order_acquire)) {}
                (void)co_await sleep_for(s, 5u);
                c->fetch_sub(1, std::memory_order_acq_rel);
                d->fetch_add(1, std::memory_order_acq_rel);
                co_return;
            };

            for (int i = 0; i < 6; ++i) {
                const Status sst = co_await scope.spawn_bounded(
                    std::allocator_arg, *pool,
                    work(std::allocator_arg, *pool, sched, &cur, &peak, &done));
                CHECK(static_cast<bool>(sst));
            }
            CHECK(static_cast<bool>(co_await scope.join()));
            CHECK(done.load(std::memory_order_acquire) == 6);
            CHECK(peak.load(std::memory_order_acquire) <= 2);
            CHECK(cur.load(std::memory_order_acquire) == 0);
        }

        co_return Status::ok();
    };

    CHECK(static_cast<bool>(sync_wait(driver(std::allocator_arg, *pool))));
}

void test_wake_and_immediate_destroy_uaf_regression() {
    auto pool = std::make_unique<TestPool>();
    EngineConfig ecfg{};
    ecfg.compute_threads = 2u;
    auto eng_res = Engine::create(ecfg);
    CHECK(static_cast<bool>(eng_res));
    EngineScheduler sched{eng_res->native_handle()};

    auto driver = [&](std::allocator_arg_t, TestPool&) -> Task<Status> {
        constexpr int kIters = 32;

        // 1) BroadcastChannel: consumer suspends on Engine (sched.valid()), then producer
        //    immediately destroys BroadcastChannel (~BroadcastChannel -> close + drain).
        for (int i = 0; i < kIters; ++i) {
            auto ch = std::make_unique<BroadcastChannel<int, 2u>>();
            CancelSource csrc;
            AsyncScope scope(sched);
            std::atomic<int> done{0};

            auto waiter = [](std::allocator_arg_t, TestPool&,
                             BroadcastChannel<int, 2u>::Subscriber sub,
                             CancelToken tok,
                             std::atomic<int>* flag) noexcept -> Task<void> {
                auto r = co_await sub.recv(tok);
                if (r.is_closed() || r.is_cancelled()) {
                    flag->store(1, std::memory_order_release);
                }
                co_return;
            };

            // AsyncScope::spawn runs eagerly up to the first co_await, so waiter is
            // guaranteed parked on `ch` before spawn() returns.
            CHECK(static_cast<bool>(scope.spawn(waiter(
                std::allocator_arg, *pool, ch->subscribe(), csrc.token(), &done))));
            if ((i & 1) != 0) {
                (void)csrc.request_cancel(Error::cancelled);
            }
            ch.reset(); // Must block until await_resume() finishes unregister + try_recv.
            CHECK(static_cast<bool>(co_await scope.join()));
            CHECK(done.load(std::memory_order_acquire) == 1);
        }

        // 2) Oneshot: consumer suspends on Engine with CancelToken, then producer
        //    immediately destroys Oneshot (and races with request_cancel).
        for (int i = 0; i < kIters; ++i) {
            auto os = std::make_unique<Oneshot<int>>();
            CancelSource csrc;
            AsyncScope scope(sched);
            std::atomic<int> done{0};

            auto waiter = [](std::allocator_arg_t, TestPool&,
                             Oneshot<int>* ch,
                             CancelToken tok,
                             std::atomic<int>* flag) noexcept -> Task<void> {
                auto r = co_await ch->recv(tok);
                if (!r.has_value() &&
                    (r.error() == Error::engine_closing || r.error() == Error::cancelled)) {
                    flag->store(1, std::memory_order_release);
                }
                co_return;
            };

            CHECK(static_cast<bool>(scope.spawn(waiter(
                std::allocator_arg, *pool, os.get(), csrc.token(), &done))));
            if ((i & 1) != 0) {
                (void)csrc.request_cancel(Error::cancelled);
            }
            os.reset(); // Must block until await_resume() finishes cancel_link_.unregister().
            CHECK(static_cast<bool>(co_await scope.join()));
            CHECK(done.load(std::memory_order_acquire) == 1);
        }

        // 3) select(oneshot_recv(os0), oneshot_recv(os1)): win on os1 and immediately
        //    destroy both os0 (losing branch being cancelled) and os1.
        for (int i = 0; i < kIters; ++i) {
            auto os0 = std::make_unique<Oneshot<int>>();
            auto os1 = std::make_unique<Oneshot<int>>();
            AsyncScope scope(sched);
            std::atomic<int> got_val{0};

            auto waiter = [](std::allocator_arg_t, TestPool&, EngineScheduler s,
                             Oneshot<int>* a, Oneshot<int>* b,
                             std::atomic<int>* out) noexcept -> Task<void> {
                auto sel = co_await select(s, oneshot_recv(*a), oneshot_recv(*b));
                if (sel.has_winner() && sel.index() == 1u && sel.get<1>().has_value()) {
                    out->store(*sel.get<1>(), std::memory_order_release);
                }
                co_return;
            };

            CHECK(static_cast<bool>(scope.spawn(waiter(
                std::allocator_arg, *pool, sched, os0.get(), os1.get(), &got_val))));
            CHECK(os1->try_send(1000 + i));
            os0.reset(); // Must wait for SelectBranchTraits::retire() after try_cancel().
            os1.reset();
            CHECK(static_cast<bool>(co_await scope.join()));
            CHECK(got_val.load(std::memory_order_acquire) == 1000 + i);
        }

        co_return Status::ok();
    };

    CHECK(static_cast<bool>(sync_wait(driver(std::allocator_arg, *pool))));
}

void test_bounded_async_err_scope() {
    auto pool = std::make_unique<TestPool>();
    EngineConfig ecfg{};
    ecfg.compute_threads = 4u;
    auto eng_res = Engine::create(ecfg);
    CHECK(static_cast<bool>(eng_res));
    EngineScheduler sched{eng_res->native_handle()};

    auto driver = [&](std::allocator_arg_t, TestPool&) -> Task<Status> {
        // 1) All-OK path: peak inflight <= 2 across 6 tasks
        {
            BoundedAsyncErrScope<2u> scope(sched);
            CHECK(scope.max_inflight() == 2u);
            std::atomic<int> cur{0};
            std::atomic<int> peak{0};
            std::atomic<int> done{0};

            auto work = [](std::allocator_arg_t, TestPool&, EngineScheduler s,
                           std::atomic<int>* c, std::atomic<int>* p,
                           std::atomic<int>* d) noexcept -> Task<Status> {
                const int now = c->fetch_add(1, std::memory_order_acq_rel) + 1;
                int prev = p->load(std::memory_order_acquire);
                while (now > prev &&
                       !p->compare_exchange_weak(
                           prev, now, std::memory_order_acq_rel, std::memory_order_acquire)) {}
                (void)co_await sleep_for(s, 3u);
                c->fetch_sub(1, std::memory_order_acq_rel);
                d->fetch_add(1, std::memory_order_acq_rel);
                co_return Status::ok();
            };

            for (int i = 0; i < 6; ++i) {
                const Status sst = co_await scope.spawn_bounded(
                    std::allocator_arg, *pool,
                    work(std::allocator_arg, *pool, sched, &cur, &peak, &done));
                CHECK(static_cast<bool>(sst));
            }
            const Status jst = co_await scope.join();
            CHECK(static_cast<bool>(jst));
            CHECK(static_cast<bool>(scope.first_error()));
            CHECK(done.load(std::memory_order_acquire) == 6);
            CHECK(peak.load(std::memory_order_acquire) <= 2);
            CHECK(cur.load(std::memory_order_acquire) == 0);
        }

        // 2) Fail-fast with MaxInflight=2 & 4 tasks:
        //    Task 0 fails after 5ms, Task 1 blocks on env.cancel (5000ms),
        //    Task 2 awaits a permit in spawn_bounded() -> MUST wake immediately
        //    when Task 0 fails (via permits_.close() / scope_.token()) with zero deadlock!
        {
            BoundedAsyncErrScope<2u> scope(sched);
            std::atomic<int> sibling_cancelled{0};
            std::atomic<int> never_ran{0};

            auto failing_child = [](std::allocator_arg_t, TestPool&, EngineScheduler s) noexcept
                -> Task<Status> {
                (void)co_await sleep_for(s, 5u);
                co_return Error::overloaded;
            };

            auto slow_sibling = [](std::allocator_arg_t, TestPool&, EngineScheduler s,
                                   std::atomic<int>* flag) noexcept -> Task<Status> {
                const auto& env = co_await current_env();
                const Status st = co_await sleep_for(s, 5000u, env.cancel);
                if (!st) {
                    flag->store(1, std::memory_order_release);
                    co_return st;
                }
                co_return Status::ok();
            };

            auto blocked_child = [](std::allocator_arg_t, TestPool&,
                                    std::atomic<int>* ran) noexcept -> Task<Status> {
                ran->fetch_add(1, std::memory_order_acq_rel);
                co_return Status::ok();
            };

            // Fill both permit slots
            const Status s0 = co_await scope.spawn_bounded(
                std::allocator_arg, *pool, failing_child(std::allocator_arg, *pool, sched));
            CHECK(static_cast<bool>(s0));
            const Status s1 = co_await scope.spawn_bounded(
                std::allocator_arg, *pool,
                slow_sibling(std::allocator_arg, *pool, sched, &sibling_cancelled));
            CHECK(static_cast<bool>(s1));

            // Task 2 blocks awaiting permit while Task 0 & 1 hold both permits;
            // must wake immediately when Task 0 fails with Error::overloaded.
            const Status s2 = co_await scope.spawn_bounded(
                std::allocator_arg, *pool,
                blocked_child(std::allocator_arg, *pool, &never_ran));
            CHECK(!s2 && s2.error() == Error::overloaded);

            // Task 3 immediately observes first_error() without spawning.
            const Status s3 = co_await scope.spawn_bounded(
                std::allocator_arg, *pool,
                blocked_child(std::allocator_arg, *pool, &never_ran));
            CHECK(!s3 && s3.error() == Error::overloaded);

            const Status jst = co_await scope.join();
            CHECK(!jst && jst.error() == Error::overloaded);
            CHECK(!scope.first_error() && scope.first_error().error() == Error::overloaded);
            CHECK(sibling_cancelled.load(std::memory_order_acquire) == 1);
            CHECK(never_ran.load(std::memory_order_acquire) == 0);
        }

        // 3) spawn_bounded_on with TaskNode
        {
            BoundedAsyncErrScope<2u> scope(sched);
            TaskNode node0{};
            TaskNode node1{};
            std::atomic<int> done{0};

            auto ok_child = [](std::allocator_arg_t, TestPool&,
                               std::atomic<int>* d) noexcept -> Task<Status> {
                d->fetch_add(1, std::memory_order_acq_rel);
                co_return Status::ok();
            };

            CHECK(static_cast<bool>(co_await scope.spawn_bounded_on(
                std::allocator_arg, *pool, node0,
                ok_child(std::allocator_arg, *pool, &done))));
            CHECK(static_cast<bool>(co_await scope.spawn_bounded_on(
                std::allocator_arg, *pool, node1,
                ok_child(std::allocator_arg, *pool, &done))));
            CHECK(static_cast<bool>(co_await scope.join()));
            CHECK(done.load(std::memory_order_acquire) == 2);
        }

        co_return Status::ok();
    };

    CHECK(static_cast<bool>(sync_wait(driver(std::allocator_arg, *pool))));
}

AsyncGenerator<int> make_range_gen(
    std::allocator_arg_t, TestPool&, int start, int end) noexcept {
    for (int i = start; i < end; ++i) {
        co_yield i;
    }
}

void test_rvalue_pipe_stream_ops() {
    auto pool = std::make_unique<TestPool>();

    // 1) Lvalue root + chained rvalue filter | transform | take (0 heap allocs)
    auto driver1 = [&](std::allocator_arg_t, TestPool&) -> Task<Status> {
        auto gen = make_range_gen(std::allocator_arg, *pool, 0, 10);
        auto pipeline = gen
            | pipe::filter([](const int& v) noexcept { return (v % 2) == 0; })
            | pipe::transform([](int v) noexcept { return v * 10; })
            | pipe::take(3u);

        int out[4]{};
        int cnt = 0;
        for (;;) {
            auto r = co_await pipeline.next();
            if (!r.has_item()) {
                CHECK(r.is_end());
                break;
            }
            if (cnt < 4) {
                out[cnt] = r.value();
            }
            ++cnt;
        }
        CHECK(cnt == 3);
        CHECK(out[0] == 0 && out[1] == 20 && out[2] == 40);
        co_return Status::ok();
    };
    CHECK(static_cast<bool>(sync_wait(driver1(std::allocator_arg, *pool))));

    // 2) Rvalue AsyncGenerator root + chained rvalue filter | transform | take
    auto driver2 = [&](std::allocator_arg_t, TestPool&) -> Task<Status> {
        auto pipeline = make_range_gen(std::allocator_arg, *pool, 0, 10)
            | pipe::filter([](const int& v) noexcept { return (v % 2) != 0; })
            | pipe::transform([](int v) noexcept { return v * 10; })
            | pipe::take(4u);

        int out[4]{};
        int cnt = 0;
        for (;;) {
            auto r = co_await pipeline.next();
            if (!r.has_item()) {
                CHECK(r.is_end());
                break;
            }
            if (cnt < 4) {
                out[cnt] = r.value();
            }
            ++cnt;
        }
        CHECK(cnt == 4);
        CHECK(out[0] == 10 && out[1] == 30 && out[2] == 50 && out[3] == 70);
        co_return Status::ok();
    };
    CHECK(static_cast<bool>(sync_wait(driver2(std::allocator_arg, *pool))));

    // 3) Rvalue AsyncGenerator root + chained filter | transform | batch
    auto driver3 = [&](std::allocator_arg_t, TestPool&) -> Task<Status> {
        int batch_buf[2]{};
        auto pipeline = make_range_gen(std::allocator_arg, *pool, 0, 10)
            | pipe::filter([](const int& v) noexcept { return (v % 2) == 0; })
            | pipe::transform([](int v) noexcept { return v * 10; })
            | pipe::batch(Span<int>(batch_buf, 2u));

        int sum = 0;
        int total_items = 0;
        int batches = 0;
        for (;;) {
            auto r = co_await pipeline.next();
            if (!r.has_item()) {
                CHECK(r.is_end());
                break;
            }
            const Span<int> sp = r.value();
            for (std::size_t i = 0u; i < sp.size(); ++i) {
                sum += sp[i];
            }
            total_items += static_cast<int>(sp.size());
            ++batches;
        }
        CHECK(batches == 3);
        CHECK(total_items == 5);
        CHECK(sum == 200);
        co_return Status::ok();
    };
    CHECK(static_cast<bool>(sync_wait(driver3(std::allocator_arg, *pool))));
}

} // namespace

int main() {
    test_broadcast_sync_and_lag();
    test_broadcast_async_cancel_and_close();
    test_oneshot_and_select();
    test_async_err_scope_and_bounded_scope();
    test_wake_and_immediate_destroy_uaf_regression();
    test_bounded_async_err_scope();
    test_rvalue_pipe_stream_ops();
    if (g_failures != 0) {
        std::fprintf(stderr, "FAILED: test_v140_coro_ext (%d failures)\n", g_failures);
        return 1;
    }
    std::printf("PASS: test_v140_coro_ext\n");
    return 0;
}
