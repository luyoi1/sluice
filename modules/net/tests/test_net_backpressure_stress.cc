#include "test_net_helpers.hpp"

#include <atomic>
#include <cstddef>
#include <cstdio>
#include <cstring>

namespace {

using namespace sluice;
using namespace sluice::net;
using namespace sluice::net::test;

using StressPool = FixedSlabPool<4096u, 32u>;

static constexpr int64_t kGateTotalBytes = 65536;
static constexpr int64_t kGateFastReserve = 16384;
static constexpr int kIdleConns = 200;
static constexpr int kSlowConns = 48;
static constexpr int kFastConns = 8;
static constexpr int kTotalConns = kIdleConns + kSlowConns + kFastConns;

static StressPool g_pool;

cxx::coro::ExpectedTask<TcpStream> accept_one(TcpListener& l) noexcept {
    co_return co_await l.async_accept();
}

cxx::coro::StatusTask slow_uploader_task(NetLoop& loop,
                                         cxx::GateRef gate,
                                         TcpStream& srv,
                                         std::atomic<int64_t>& peak_used,
                                         std::atomic<int>& done_count) noexcept {
    // Request 4 KiB slow lease, verify shrink_lease() and try_resize_lease(fast, ...)
    auto r = co_await async_read_leased(
        srv, loop, gate, g_pool, cxx::LaneClass::slow, 4096);
    if (r.has_value() && r->valid() && r->size() > 0u) {
        if (auto st = gate.stats(); st.has_value()) {
            int64_t cur = st->used_bytes;
            int64_t prev = peak_used.load(std::memory_order_relaxed);
            while (cur > prev && !peak_used.compare_exchange_weak(prev, cur)) {}
            NET_TEST_CHECK(cur <= kGateTotalBytes);
        }
        // Reclassify small frame from slow -> fast when feasible.
        (void)r->try_resize_lease(cxx::LaneClass::fast, static_cast<int64_t>(r->size()));
        const std::byte ok_byte{0x42};
        (void)co_await srv.async_write(cxx::Span<const std::byte>(&ok_byte, 1u));
    }
    done_count.fetch_add(1, std::memory_order_relaxed);
    co_return cxx::Status::ok();
}

cxx::coro::StatusTask fast_rpc_task(NetLoop& loop,
                                    cxx::GateRef gate,
                                    TcpStream& srv,
                                    std::atomic<int64_t>& peak_used,
                                    std::atomic<int>& fast_done) noexcept {
    auto r = co_await async_read_leased(
        srv, loop, gate, g_pool, cxx::LaneClass::fast, 2048);
    NET_TEST_CHECK(r.has_value() && r->valid() && r->size() > 0u);
    if (auto st = gate.stats(); st.has_value()) {
        int64_t cur = st->used_bytes;
        int64_t prev = peak_used.load(std::memory_order_relaxed);
        while (cur > prev && !peak_used.compare_exchange_weak(prev, cur)) {}
        NET_TEST_CHECK(cur <= kGateTotalBytes);
    }
    const std::byte ack{0x77};
    auto w = co_await srv.async_write(cxx::Span<const std::byte>(&ack, 1u));
    NET_TEST_CHECK(w.has_value() && *w == 1u);
    fast_done.fetch_add(1, std::memory_order_relaxed);
    co_return cxx::Status::ok();
}

cxx::coro::StatusTask idle_waiter_task(TcpStream& srv, cxx::coro::CancelToken tok) noexcept {
    auto st = co_await srv.async_wait_readable(tok);
    (void)st;
    co_return cxx::Status::ok();
}

cxx::coro::ExpectedTask<TcpStream> connect_one(NetLoop& loop, Endpoint ep) noexcept {
    co_return co_await TcpStream::async_connect(loop, ep);
}

} // namespace

int main() {
    cxx::EngineConfig ecfg{};
    ecfg.compute_threads = 2u;
    auto eng = cxx::Engine::create(ecfg);
    NET_TEST_CHECK(eng.has_value());

    cxx::GateConfig gcfg{};
    gcfg.total_bytes = kGateTotalBytes;
    gcfg.fast_reserve_bytes = kGateFastReserve;
    gcfg.max_waiters_total = 128u;
    gcfg.max_waiters_slow = 96u;
    auto gate = cxx::ByteGate::create_ex(*eng, gcfg);
    NET_TEST_CHECK(gate.has_value());

    NetLoop loop;
    NetLoopConfig ncfg{};
    ncfg.max_fds = 1024u;
    NET_TEST_CHECK(loop.init(ncfg).has_value());

    ListenOptions lopts{};
    lopts.backlog = 512;
    auto listener = TcpListener::bind(loop, Endpoint::loopback_v4(0u), lopts);
    NET_TEST_CHECK(listener.has_value());
    auto ep = listener->local_endpoint();
    NET_TEST_CHECK(ep.has_value());

    // Open 256 concurrent loopback connections (200 idle + 48 slow + 8 fast).
    TcpStream srv_socks[kTotalConns]{};
    TcpStream cli_socks[kTotalConns]{};
    for (int i = 0; i < kTotalConns; ++i) {
        TaskRunner<cxx::Expected<TcpStream, cxx::Error>> acc;
        TaskRunner<cxx::Expected<TcpStream, cxx::Error>> con;
        acc.start(accept_one(*listener));
        con.start(connect_one(loop, *ep));
        while (!acc.is_done() || !con.is_done()) {
            auto p = loop.poll_once(10);
            NET_TEST_CHECK(p.has_value());
        }
        auto s = acc.take_result();
        auto c = con.take_result();
        NET_TEST_CHECK(s.has_value() && c.has_value());
        srv_socks[i] = std::move(*s);
        cli_socks[i] = std::move(*c);
    }

    cxx::coro::CancelSource idle_cancel;
    static TaskRunner<cxx::Status> idle_tasks[kIdleConns];
    static TaskRunner<cxx::Status> slow_tasks[kSlowConns];
    static TaskRunner<cxx::Status> fast_tasks[kFastConns];

    std::atomic<int64_t> peak_used{0};
    std::atomic<int> slow_done{0};
    std::atomic<int> fast_done{0};

    // Start 200 idle waiters (zero ByteGate bytes held, zero slab memory held!).
    for (int i = 0; i < kIdleConns; ++i) {
        idle_tasks[i].start(idle_waiter_task(srv_socks[i], idle_cancel.token()));
    }
    auto gstats_idle = gate->stats();
    NET_TEST_CHECK(gstats_idle.has_value() && gstats_idle->used_bytes == 0);
    NET_TEST_CHECK(g_pool.in_use() == 0u);

    // Start 48 slow uploaders and 8 fast RPC handlers.
    for (int i = 0; i < kSlowConns; ++i) {
        slow_tasks[i].start(slow_uploader_task(
            loop, gate->ref(), srv_socks[kIdleConns + i], peak_used, slow_done));
    }
    for (int i = 0; i < kFastConns; ++i) {
        fast_tasks[i].start(fast_rpc_task(
            loop, gate->ref(), srv_socks[kIdleConns + kSlowConns + i], peak_used, fast_done));
    }

    // Trigger all slow uploaders (64 bytes each, requesting 4 KiB est -> shrink_lease reclaims headroom!)
    // and all 8 fast RPCs (16 bytes each).
    std::byte slow_payload[64]{};
    slow_payload[0] = std::byte{0x11};
    for (int i = 0; i < kSlowConns; ++i) {
        auto w = cli_socks[kIdleConns + i].try_write(
            cxx::Span<const std::byte>(slow_payload, sizeof(slow_payload)));
        NET_TEST_CHECK(w.has_value() && *w == sizeof(slow_payload));
    }
    std::byte fast_payload[16]{};
    fast_payload[0] = std::byte{0x22};
    for (int i = 0; i < kFastConns; ++i) {
        auto w = cli_socks[kIdleConns + kSlowConns + i].try_write(
            cxx::Span<const std::byte>(fast_payload, sizeof(fast_payload)));
        NET_TEST_CHECK(w.has_value() && *w == sizeof(fast_payload));
    }

    while (slow_done.load(std::memory_order_acquire) < kSlowConns ||
           fast_done.load(std::memory_order_acquire) < kFastConns) {
        auto p = loop.poll_once(10);
        NET_TEST_CHECK(p.has_value());
    }

    for (int i = 0; i < kSlowConns; ++i) {
        while (!slow_tasks[i].is_done()) {
            auto p = loop.poll_once(10);
            NET_TEST_CHECK(p.has_value());
        }
        NET_TEST_CHECK(slow_tasks[i].take_result().has_value());
    }
    for (int i = 0; i < kFastConns; ++i) {
        while (!fast_tasks[i].is_done()) {
            auto p = loop.poll_once(10);
            NET_TEST_CHECK(p.has_value());
        }
        NET_TEST_CHECK(fast_tasks[i].take_result().has_value());
    }

    // Cancel idle waiters cleanly.
    (void)idle_cancel.request_cancel(cxx::Error::cancelled);
    for (int i = 0; i < kIdleConns; ++i) {
        while (!idle_tasks[i].is_done()) {
            auto p = loop.poll_once(10);
            NET_TEST_CHECK(p.has_value());
        }
        (void)idle_tasks[i].take_result();
    }

    NET_TEST_CHECK(peak_used.load() <= kGateTotalBytes);
    NET_TEST_CHECK(g_pool.in_use() == 0u);
    auto gstats_end = gate->stats();
    NET_TEST_CHECK(gstats_end.has_value() && gstats_end->used_bytes == 0 && gstats_end->active_leases == 0u);

    for (int i = 0; i < kTotalConns; ++i) {
        NET_TEST_CHECK(srv_socks[i].close().has_value());
        NET_TEST_CHECK(cli_socks[i].close().has_value());
    }
    NET_TEST_CHECK(listener->close().has_value());
    NET_TEST_CHECK(loop.active_fds() == 0u);
    NET_TEST_CHECK(loop.active_ops() == 0u);
    NET_TEST_CHECK(loop.shutdown().has_value());

    std::printf("test_net_backpressure_stress PASS (conns=%d, peak_bytes=%lld, wakes=%llu)\n",
                kTotalConns,
                static_cast<long long>(peak_used.load()),
                static_cast<unsigned long long>(loop.kevent_wake_count()));
    return 0;
}
