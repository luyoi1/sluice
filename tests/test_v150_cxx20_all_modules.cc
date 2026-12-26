// C++20 Named Modules full-surface consumer test:
// Zero `#include <sluice/...>` directives — pure `import` of `sluice`, `sluice.coro`,
// and all enabled opt-in layered modules (`sluice.{control,coro_ext,ipc,micro,net,telemetry}`).

#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <string>
#include <utility>

import sluice;
import sluice.coro;
#if defined(SLUICE_MOD_HAS_CONTROL)
import sluice.control;
#endif
#if defined(SLUICE_MOD_HAS_CORO_EXT)
import sluice.coro_ext;
#endif
#if defined(SLUICE_MOD_HAS_IPC)
import sluice.ipc;
#endif
#if defined(SLUICE_MOD_HAS_MICRO)
import sluice.micro;
#endif
#if defined(SLUICE_MOD_HAS_NET)
import sluice.net;
#endif
#if defined(SLUICE_MOD_HAS_TELEMETRY)
import sluice.telemetry;
#endif

#define CHECK(cond)                                                               \
    do {                                                                          \
        if (!(cond)) {                                                            \
            std::fprintf(stderr, "CHECK FAILED %s:%d: %s\n",                      \
                         __FILE__, __LINE__, #cond);                              \
            std::abort();                                                         \
        }                                                                         \
    } while (0)

int main() {
    // 0. Core `sluice` + `sluice.coro`
    {
        sluice::cxx::EngineConfig ecfg{};
        ecfg.compute_threads = 1u;
        auto eng_exp = sluice::cxx::Engine::create(ecfg);
        CHECK(eng_exp.has_value());

        sluice::cxx::coro::CancelSource cancel_src{};
        const auto tok = cancel_src.token();
        CHECK(tok.valid());
        CHECK(!tok.is_cancelled());
        CHECK(cancel_src.request_cancel(sluice::cxx::Error::cancelled));
        CHECK(tok.is_cancelled());

        CHECK(eng_exp->close().has_value());
    }

    int tested_modules = 0;

#if defined(SLUICE_MOD_HAS_CONTROL)
    // 1. `sluice.control`: CircuitBreakerConfig + CircuitBreaker + RetryBudget
    {
        sluice::control::CircuitBreakerConfig cb_cfg{};
        cb_cfg.min_requests = 4u;
        cb_cfg.failure_rate_permille = 500u;

        sluice::control::CircuitBreaker breaker{};
        CHECK(breaker.init(cb_cfg).has_value());
        CHECK(breaker.state() == sluice::control::BreakerState::closed);

        auto permit = breaker.try_enter(1'000'000ULL);
        CHECK(static_cast<bool>(permit));
        permit.record_success(1'001'000ULL);
        CHECK(breaker.state() == sluice::control::BreakerState::closed);

        sluice::control::RetryBudgetConfig rb_cfg{};
        rb_cfg.deposit_per_request = 10u;
        rb_cfg.cost_per_retry = 10u;
        rb_cfg.max_tokens = 100u;
        rb_cfg.initial_tokens = 0u;

        auto budget_exp = sluice::control::RetryBudget::create(rb_cfg);
        CHECK(budget_exp.has_value());
        budget_exp->deposit_request();
        CHECK(budget_exp->try_consume_retry(2'000'000ULL));
        const auto rb_stats = budget_exp->stats();
        CHECK(rb_stats.deposits == 1u);
        CHECK(rb_stats.retries_allowed_budget == 1u);
        ++tested_modules;
    }
#endif

#if defined(SLUICE_MOD_HAS_CORO_EXT)
    // 2. `sluice.coro_ext`: AsyncChannel + Oneshot + BroadcastChannel
    {
        sluice::coro_ext::AsyncChannel<int, 4> ch{};
        CHECK(ch.try_send(42).has_value());
        auto recv = ch.try_recv();
        CHECK(recv.has_value() && *recv == 42);

        sluice::coro_ext::Oneshot<int> os{};
        CHECK(os.try_send(99));
        int out_val = 0;
        sluice::cxx::slc_err_t out_ec = 0;
        CHECK(os.try_take(out_val, out_ec));
        CHECK(out_ec == 0 && out_val == 99);

        sluice::coro_ext::BroadcastChannel<int, 4> bcast{};
        auto sub = bcast.subscribe();
        CHECK(bcast.try_send(77));
        const auto bres = sub.try_recv();
        CHECK(bres.status == sluice::coro_ext::BroadcastStatus::ok);
        CHECK(bres.value == 77);
        ++tested_modules;
    }
#endif

#if defined(SLUICE_MOD_HAS_IPC)
    // 3. `sluice.ipc`: ShmSlabConfig + ShmBroadcastHub<2> + ShmShardedChannel<2>
    {
        sluice::ipc::ShmSlabConfig slab_cfg{};
        slab_cfg.pool_id = 7u;
        slab_cfg.slot_bytes = 256u;
        slab_cfg.slot_count = 4u;
        CHECK(slab_cfg.pool_id == 7u);
        CHECK(slab_cfg.slot_bytes == 256u);
        CHECK(slab_cfg.slot_count == 4u);

        sluice::ipc::ShmBroadcastHub<2> hub{};
        CHECK(hub.subscriber_count() == 2u);
        CHECK(hub.active_mask() == 0u);
        CHECK(hub.dead_mask() == 0u);

        sluice::ipc::ShmShardedChannel<2> sharded{};
        CHECK(sharded.shard_count() == 2u);
        CHECK(sharded.active_mask() == 0u);
        ++tested_modules;
    }
#endif

#if defined(SLUICE_MOD_HAS_MICRO)
    // 4. `sluice.micro`: MicroPoolConfig + MicroPool + MicroScheduler
    {
        sluice::micro::MicroPoolConfig mcfg{};
        mcfg.worker_count = 1u;
        auto pool_exp = sluice::micro::MicroPool::create(mcfg);
        CHECK(pool_exp.has_value());
        sluice::micro::MicroPool pool = std::move(*pool_exp);

        sluice::micro::MicroScheduler sched(pool);
        CHECK(sched.valid());

        auto pipe = sched.schedule()
            | sluice::exec::then([&pool]() noexcept -> int {
                  return pool.is_current_worker() ? 123 : -1;
              })
            | sluice::exec::as_expected();
        auto res = sluice::exec::sync_wait(std::move(pipe));
        CHECK(res.has_value() && res->has_value() && **res == 123);

        CHECK(pool.close().has_value());
        ++tested_modules;
    }
#endif

#if defined(SLUICE_MOD_HAS_NET)
    // 5. `sluice.net`: NetLoopConfig + Endpoint + DrainCoordinator
    {
        sluice::net::NetLoopConfig ncfg{};
        CHECK(ncfg.max_fds > 0u);
        CHECK(ncfg.cq_drain_batch == 64u);

        const auto ep = sluice::net::Endpoint::loopback_v4(8080u);
        CHECK(ep.family == 4u && ep.port == 8080u);

        sluice::net::DrainCoordinator drain{};
        CHECK(drain.state() == sluice::net::DrainState::running);
        {
            auto guard = drain.enter_guard();
            CHECK(static_cast<bool>(guard));
            CHECK(drain.begin_drain(0u));
            CHECK(drain.state() == sluice::net::DrainState::draining);
            CHECK(!drain.try_enter());
        }
        CHECK(drain.state() == sluice::net::DrainState::drained);
        ++tested_modules;
    }
#endif

#if defined(SLUICE_MOD_HAS_TELEMETRY)
    // 6. `sluice.telemetry`: TelemetrySnapshot + HdrHistogram + WeightedFairQuotaSnapshot
    //    + new v1.5.0 snapshots + otlp_wall_clock_offset_ns()
    {
        sluice::telemetry::HdrHistogram<3, 36> hist{};
        hist.record(100u);
        hist.record(500u);
        hist.record(1000u);
        CHECK(hist.count() == 3u);
        CHECK(hist.p50() >= 400u);

        sluice::telemetry::WeightedFairQuotaSnapshot fq_snap{};
        fq_snap.total_units_per_sec = 1000u;
        fq_snap.registered_tenants = 2u;
        fq_snap.total_acquired_units = 42u;

        sluice::telemetry::TenantConcurrencyQuotaSnapshot tc_snap{};
        tc_snap.registered = true;
        tc_snap.max_inflight = 16u;

        sluice::telemetry::PriorityLoadShedderSnapshot ps_snap{};
        ps_snap.total_accepted = 10u;

        sluice::telemetry::CommitterIngressSnapshot ci_snap{};
        ci_snap.slow_budget_scale_permille = 800u;

        sluice::telemetry::ShmSlabPoolSnapshot ss_snap{};
        ss_snap.pool_id = 1u;
        ss_snap.slot_bytes = 4096u;
        ss_snap.slot_count = 8u;

        sluice::telemetry::TelemetrySnapshot snap{};
        snap.add_weighted_fair_quota("demo_fq", fq_snap);
        snap.add_tenant_concurrency_quota("demo_tc", tc_snap);
        snap.add_priority_load_shedder("demo_ps", ps_snap);
        snap.add_committer_ingress("demo_ci", ci_snap);
        snap.add_shm_slab_pool("demo_ss", ss_snap);

        const std::string prom = sluice::telemetry::format_prometheus(snap);
        CHECK(prom.find("sluice_fair_quota_") != std::string::npos);
        CHECK(prom.find("sluice_tenant_quota_") != std::string::npos);
        CHECK(prom.find("sluice_priority_shedder_") != std::string::npos);
        CHECK(prom.find("sluice_committer_ingress_") != std::string::npos);
        CHECK(prom.find("sluice_shm_slab_") != std::string::npos);

        const int64_t wall_offset = sluice::telemetry::otlp_wall_clock_offset_ns();
        CHECK(wall_offset != 0);
        ++tested_modules;
    }
#endif

    std::printf("test_v150_cxx20_all_modules (pure import, %d optional modules): ALL PASSED\n",
                tested_modules);
    return 0;
}
