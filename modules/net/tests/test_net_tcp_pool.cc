#include "test_net_helpers.hpp"

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <thread>
#include <vector>

using namespace sluice;
using namespace sluice::net;
using namespace sluice::net::test;

namespace {

void test_keepalive_and_probe_peer_closed() {
    NetLoop loop;
    NET_TEST_CHECK(loop.init().has_value());

    auto lres = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
    NET_TEST_CHECK(lres.has_value());
    TcpListener listener = std::move(*lres);
    auto ep = listener.local_endpoint();
    NET_TEST_CHECK(ep.has_value());

    auto acc_fn = [&]() -> cxx::coro::ExpectedTask<TcpStream> {
        co_return co_await listener.async_accept();
    };
    auto con_fn = [&]() -> cxx::coro::ExpectedTask<TcpStream> {
        co_return co_await TcpStream::async_connect(loop, *ep);
    };
    TaskRunner<cxx::Expected<TcpStream, cxx::Error>> acc_r;
    TaskRunner<cxx::Expected<TcpStream, cxx::Error>> con_r;
    acc_r.start(acc_fn());
    con_r.start(con_fn());
    while (!acc_r.is_done() || !con_r.is_done()) {
        NET_TEST_CHECK(loop.poll_once(5).has_value());
    }
    auto srv = acc_r.take_result();
    auto cli = con_r.take_result();
    NET_TEST_CHECK(srv.has_value() && cli.has_value());

    // 1. Enable + disable TCP keepalive across Linux / macOS / Windows.
    TcpKeepaliveConfig ka{};
    ka.enable = true;
    ka.idle_sec = 30u;
    ka.interval_sec = 5u;
    ka.probe_count = 3u;
    NET_TEST_CHECK(cli->set_keepalive(ka).has_value());
    ka.enable = false;
    NET_TEST_CHECK(cli->set_keepalive(ka).has_value());

    // 2. Live peer -> probe_peer_closed() == false.
    auto alive = cli->probe_peer_closed();
    NET_TEST_CHECK(alive.has_value() && *alive == false);

    // 3. Peer sends data without closing -> probe_peer_closed() == false AND data remains readable (MSG_PEEK).
    const char ping[] = "PING";
    auto w = srv->try_write(cxx::Span<const std::byte>(
        reinterpret_cast<const std::byte*>(ping), 4u));
    NET_TEST_CHECK(w.has_value() && *w == 4u);
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
    auto still_alive = cli->probe_peer_closed();
    NET_TEST_CHECK(still_alive.has_value() && *still_alive == false);
    std::byte buf[8]{};
    auto r = cli->try_read(cxx::Span<std::byte>(buf, 4u));
    NET_TEST_CHECK(r.has_value() && *r == 4u && std::memcmp(buf, ping, 4u) == 0);

    // 4. Peer closes -> probe_peer_closed() == true.
    NET_TEST_CHECK(srv->close().has_value());
    bool observed_closed = false;
    for (int i = 0; i < 50; ++i) {
        auto pr = cli->probe_peer_closed();
        if (pr.has_value() && *pr) {
            observed_closed = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }
    NET_TEST_CHECK(observed_closed);

    NET_TEST_CHECK(cli->close().has_value());
    NET_TEST_CHECK(listener.close().has_value());
    NET_TEST_CHECK(loop.shutdown().has_value());
    std::printf("  [PASS] test_keepalive_and_probe_peer_closed\n");
}

void test_tcp_pool_reuse_stale_evict_gate_and_drain() {
    NetLoop loop;
    NET_TEST_CHECK(loop.init().has_value());

    auto lres = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
    NET_TEST_CHECK(lres.has_value());
    TcpListener listener = std::move(*lres);
    auto ep = listener.local_endpoint();
    NET_TEST_CHECK(ep.has_value());

    // Engine + ByteGate with room for exactly 2 connections (2 * 4096 B).
    cxx::EngineConfig ecfg{};
    ecfg.compute_threads = 1u;
    auto eng_exp = cxx::Engine::create(ecfg);
    NET_TEST_CHECK(eng_exp.has_value());

    cxx::GateConfig gcfg{};
    gcfg.total_bytes = 8192;
    gcfg.fast_reserve_bytes = 8192;
    auto gate_exp = cxx::ByteGate::create_ex(*eng_exp, gcfg);
    NET_TEST_CHECK(gate_exp.has_value());

    DrainCoordinator drain;
    TcpPoolConfig pcfg{};
    pcfg.target = *ep;
    pcfg.max_idle = 4u;
    pcfg.idle_timeout_ns = 60000000000ULL;
    pcfg.probe_on_acquire = true;
    pcfg.apply_keepalive = true;
    pcfg.drain = &drain;
    pcfg.gate = gate_exp->ref();
    pcfg.bytes_per_conn = 4096;

    TcpConnectionPool<4u> pool;
    NET_TEST_CHECK(pool.init(loop, pcfg).has_value());

    std::vector<TcpStream> accepted;
    auto start_accept_peer = [&](TaskRunner<cxx::Expected<TcpStream, cxx::Error>>& r) {
        auto acc_fn = [&]() -> cxx::coro::ExpectedTask<TcpStream> {
            co_return co_await listener.async_accept();
        };
        r.start(acc_fn());
    };

    // 1. Acquire #1 (cache miss -> connects + reserves 4096 B ByteGate lease).
    TaskRunner<cxx::Expected<TcpStream, cxx::Error>> acc1;
    start_accept_peer(acc1);
    TaskRunner<cxx::Expected<PooledTcpHandle, cxx::Error>> aq1;
    aq1.start(pool.async_acquire());
    while (!acc1.is_done() || !aq1.is_done()) {
        NET_TEST_CHECK(loop.poll_once(5).has_value());
    }
    auto s1 = acc1.take_result();
    auto h1_exp = aq1.take_result();
    NET_TEST_CHECK(s1.has_value() && h1_exp.has_value());
    accepted.push_back(std::move(*s1));
    PooledTcpHandle h1 = *h1_exp;
    NET_TEST_CHECK(pool.get(h1) != nullptr);
    NET_TEST_CHECK(drain.inflight() == 1u);
    NET_TEST_CHECK(gate_exp->stats()->used_bytes == 4096);

    // 2. Release healthy -> returns to idle (drain inflight -> 0, ByteGate lease held while idle, generation bumped).
    NET_TEST_CHECK(pool.release_healthy(h1).has_value());
    NET_TEST_CHECK(drain.inflight() == 0u);
    NET_TEST_CHECK(pool.stats().idle_count == 1u);
    NET_TEST_CHECK(pool.get(h1) == nullptr);

    // 3. Re-acquire -> cache hit (0 new accepts!) with bumped generation; stale h1 must be rejected!
    auto h1_hit = drive_task(loop, pool.async_acquire());
    NET_TEST_CHECK(h1_hit.has_value() &&
                   h1_hit->slot_idx == h1.slot_idx &&
                   h1_hit->generation != h1.generation);
    NET_TEST_CHECK(pool.stats().cache_hits == 1u);
    NET_TEST_CHECK(!pool.discard(h1).has_value() && pool.discard(h1).error() == cxx::Error::invalid_arg);
    NET_TEST_CHECK(pool.get(*h1_hit) != nullptr);
    NET_TEST_CHECK(pool.release_healthy(*h1_hit).has_value());

    // 4. Server closes accepted[0] -> next acquire detects stale peer via probe_peer_closed,
    //    evicts it (releasing old lease), and connects a fresh stream!
    NET_TEST_CHECK(accepted[0].close().has_value());
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
    TaskRunner<cxx::Expected<TcpStream, cxx::Error>> acc2;
    start_accept_peer(acc2);
    TaskRunner<cxx::Expected<PooledTcpHandle, cxx::Error>> aq2;
    aq2.start(pool.async_acquire());
    while (!acc2.is_done() || !aq2.is_done()) {
        NET_TEST_CHECK(loop.poll_once(5).has_value());
    }
    auto s2 = acc2.take_result();
    auto h2_exp = aq2.take_result();
    NET_TEST_CHECK(s2.has_value() && h2_exp.has_value());
    accepted.push_back(std::move(*s2));
    PooledTcpHandle h2 = *h2_exp;
    NET_TEST_CHECK(pool.stats().stale_evictions == 1u);
    NET_TEST_CHECK(h2.generation != h1_hit->generation);
    // Generational ABA check: old h1 and h1_hit must be rejected!
    NET_TEST_CHECK(!pool.discard(h1).has_value() && pool.discard(h1).error() == cxx::Error::invalid_arg);
    NET_TEST_CHECK(!pool.discard(*h1_hit).has_value() && pool.discard(*h1_hit).error() == cxx::Error::invalid_arg);

    // 5. Acquire #2 (fills ByteGate 8192/8192), then Acquire #3 fails with ByteGate rejection.
    TaskRunner<cxx::Expected<TcpStream, cxx::Error>> acc3;
    start_accept_peer(acc3);
    TaskRunner<cxx::Expected<PooledTcpHandle, cxx::Error>> aq3;
    aq3.start(pool.async_acquire());
    while (!acc3.is_done() || !aq3.is_done()) {
        NET_TEST_CHECK(loop.poll_once(5).has_value());
    }
    auto s3 = acc3.take_result();
    auto h3_exp = aq3.take_result();
    NET_TEST_CHECK(s3.has_value() && h3_exp.has_value());
    accepted.push_back(std::move(*s3));
    PooledTcpHandle h3 = *h3_exp;
    NET_TEST_CHECK(gate_exp->stats()->used_bytes == 8192);

    auto aq_over = drive_task(loop, pool.async_acquire());
    NET_TEST_CHECK(!aq_over.has_value());
    NET_TEST_CHECK(pool.stats().gate_rejections == 1u);

    // 6. Begin drain while h2 & h3 are checked out: new acquire rejected with engine_closing.
    NET_TEST_CHECK(drain.begin_drain());
    NET_TEST_CHECK(drain.state() == DrainState::draining);
    auto aq_drain = drive_task(loop, pool.async_acquire());
    NET_TEST_CHECK(!aq_drain.has_value() && aq_drain.error() == cxx::Error::engine_closing);
    NET_TEST_CHECK(pool.stats().drain_rejections == 1u);

    // Return h2 (closes during drain) and discard h3 -> drain reaches drained and 0 ByteGate leases leaked!
    NET_TEST_CHECK(pool.release_healthy(h2).has_value());
    NET_TEST_CHECK(drain.state() == DrainState::draining);
    NET_TEST_CHECK(pool.discard(h3).has_value());
    NET_TEST_CHECK(drain.state() == DrainState::drained);
    NET_TEST_CHECK(gate_exp->stats()->used_bytes == 0);
    NET_TEST_CHECK(gate_exp->stats()->active_leases == 0u);
    NET_TEST_CHECK(pool.stats().free_count == 4u);

    pool.close_all();
    for (auto& s : accepted) {
        if (s.valid()) {
            NET_TEST_CHECK(s.close().has_value());
        }
    }
    NET_TEST_CHECK(listener.close().has_value());
    NET_TEST_CHECK(loop.drain_until_idle(2000).has_value());
    NET_TEST_CHECK(loop.shutdown().has_value());
    std::printf("  [PASS] test_tcp_pool_reuse_stale_evict_gate_and_drain\n");
}

void test_tcp_pool_zero_alloc_arena_acquire() {
    NetLoop loop;
    NET_TEST_CHECK(loop.init().has_value());

    auto lres = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
    NET_TEST_CHECK(lres.has_value());
    TcpListener listener = std::move(*lres);
    auto ep = listener.local_endpoint();
    NET_TEST_CHECK(ep.has_value());

    DrainCoordinator drain;
    TcpPoolConfig pcfg{};
    pcfg.target = *ep;
    pcfg.max_idle = 2u;
    pcfg.drain = &drain;

    TcpConnectionPool<2u> pool;
    NET_TEST_CHECK(pool.init(loop, pcfg).has_value());

    cxx::coro::CoroFramePool<2048u, 8u> frame_pool;

    auto acc_fn = [&]() -> cxx::coro::ExpectedTask<TcpStream> {
        co_return co_await listener.async_accept();
    };
    TaskRunner<cxx::Expected<TcpStream, cxx::Error>> acc_r;
    acc_r.start(acc_fn());

    auto aq_task = pool.async_acquire(std::allocator_arg, frame_pool);
    NET_TEST_CHECK(aq_task.valid());
    TaskRunner<cxx::Expected<PooledTcpHandle, cxx::Error>> aq_r;
    aq_r.start(std::move(aq_task));
    while (!acc_r.is_done() || !aq_r.is_done()) {
        NET_TEST_CHECK(loop.poll_once(5).has_value());
    }
    auto srv_exp = acc_r.take_result();
    auto h1_exp = aq_r.take_result();
    NET_TEST_CHECK(srv_exp.has_value() && h1_exp.has_value());
    NET_TEST_CHECK(frame_pool.in_use() == 0u);

    // Return healthy -> idle, then re-acquire via arena (cache hit, 0 heap allocs).
    NET_TEST_CHECK(pool.release_healthy(*h1_exp).has_value());
    auto hit_task = pool.async_acquire(std::allocator_arg, frame_pool);
    NET_TEST_CHECK(hit_task.valid());
    auto h2_exp = drive_task(loop, std::move(hit_task));
    NET_TEST_CHECK(h2_exp.has_value() &&
                   h2_exp->slot_idx == h1_exp->slot_idx &&
                   h2_exp->generation != h1_exp->generation);
    NET_TEST_CHECK(frame_pool.in_use() == 0u);

    NET_TEST_CHECK(drain.begin_drain());
    NET_TEST_CHECK(pool.release_healthy(*h2_exp).has_value());
    NET_TEST_CHECK(drain.is_drained());
    NET_TEST_CHECK(pool.stats().free_count == 2u);

    pool.close_all();
    NET_TEST_CHECK(srv_exp->close().has_value());
    NET_TEST_CHECK(listener.close().has_value());
    NET_TEST_CHECK(loop.drain_until_idle(2000).has_value());
    NET_TEST_CHECK(loop.shutdown().has_value());
    std::printf("  [PASS] test_tcp_pool_zero_alloc_arena_acquire\n");
}

} // namespace

int main() {
    std::printf("Running test_net_tcp_pool (backend=%s)...\n", Reactor::backend_name());
    test_keepalive_and_probe_peer_closed();
    test_tcp_pool_reuse_stale_evict_gate_and_drain();
    test_tcp_pool_zero_alloc_arena_acquire();
    std::printf("PASS: test_net_tcp_pool\n");
    return 0;
}
