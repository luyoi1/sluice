#include "test_net_helpers.hpp"

#include <atomic>
#include <cstddef>
#include <cstdio>
#include <cstring>
#include <memory>
#include <thread>

namespace {

using namespace sluice;
using namespace sluice::net;
using namespace sluice::net::test;

constexpr std::size_t kFramePayload = 2048u;
constexpr uint32_t kNumFrames = 64u;

struct RpcFrame {
    uint32_t ordinal = 0u;
    std::byte bytes[kFramePayload]{};

    [[nodiscard]] cxx::Span<const std::byte> wire_bytes() const noexcept {
        return cxx::Span<const std::byte>(bytes, sizeof(bytes));
    }
};

static RpcFrame g_frames[kNumFrames];
static std::atomic<uint32_t> g_released_frames{0u};

struct PoolFrameDeleter {
    void operator()(RpcFrame* f) const noexcept {
        if (f != nullptr) {
            g_released_frames.fetch_add(1u, std::memory_order_release);
        }
    }
};

cxx::coro::ExpectedTask<TcpStream> accept_one(TcpListener& l) noexcept {
    co_return co_await l.async_accept();
}

cxx::coro::ExpectedTask<TcpStream> connect_one(NetLoop& loop, Endpoint ep) noexcept {
    co_return co_await TcpStream::async_connect(loop, ep);
}

cxx::coro::StatusTask client_reader(TcpStream& cli, uint32_t count) noexcept {
    std::byte rx[kFramePayload]{};
    for (uint32_t i = 0u; i < count; ++i) {
        auto r = co_await cli.async_read_exact(cxx::Span<std::byte>(rx, sizeof(rx)));
        NET_TEST_CHECK(r.has_value() && *r == sizeof(rx));
        uint32_t ord = 0u;
        std::memcpy(&ord, rx, sizeof(ord));
        NET_TEST_CHECK(ord == i);
    }
    co_return cxx::Status::ok();
}

void test_normal_ordered_egress(cxx::Engine& eng) noexcept {
    g_released_frames.store(0u, std::memory_order_relaxed);
    NetLoop loop;
    NET_TEST_CHECK(loop.init().has_value());

    auto listener = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
    NET_TEST_CHECK(listener.has_value());
    auto ep = listener->local_endpoint();
    NET_TEST_CHECK(ep.has_value());

    TaskRunner<cxx::Expected<TcpStream, cxx::Error>> acc;
    TaskRunner<cxx::Expected<TcpStream, cxx::Error>> con;
    acc.start(accept_one(*listener));
    con.start(connect_one(loop, *ep));
    while (!acc.is_done() || !con.is_done()) {
        NET_TEST_CHECK(loop.poll_once(10).has_value());
    }
    auto srv = acc.take_result();
    auto cli = con.take_result();
    NET_TEST_CHECK(srv.has_value() && cli.has_value());

    // Force tiny send/recv buffers to trigger partial writes, EAGAIN -> OWNERSHIP_TAKEN & BUSY retain.
    (void)srv->set_sndbuf(4096);
    (void)cli->set_rcvbuf(4096);

    OrderedFrameWriter<RpcFrame, PoolFrameDeleter> writer;
    cxx::ManualPullConfig mcfg{};
    mcfg.total_items = kNumFrames;
    mcfg.max_reorder_window = kNumFrames;
    NET_TEST_CHECK(writer.start(eng, loop, mcfg, 0x101u, 0x202u).has_value());

    // Submit frames strictly OUT OF ORDER (63 down to 0) from worker threads.
    std::atomic<uint32_t> submitted{0u};
    std::thread producer([&]() {
        for (uint32_t step = 0u; step < kNumFrames; ++step) {
            const uint32_t ord = kNumFrames - 1u - step;
            RpcFrame& f = g_frames[ord];
            f.ordinal = ord;
            std::memset(f.bytes, static_cast<int>(ord & 0xFF), sizeof(f.bytes));
            std::memcpy(f.bytes, &ord, sizeof(ord));
            std::unique_ptr<RpcFrame, PoolFrameDeleter> ptr(&f);
            cxx::Status st = writer.try_submit(ord, ptr);
            while (!st && st.error() == cxx::Error::busy) {
                std::this_thread::yield();
                st = writer.try_submit(ord, ptr);
            }
            NET_TEST_CHECK(st.has_value());
            submitted.fetch_add(1u, std::memory_order_release);
        }
    });

    TaskRunner<cxx::Status> egress;
    TaskRunner<cxx::Status> reader;
    egress.start(writer.run_egress_loop(*srv, loop, {}, 8u));
    reader.start(client_reader(*cli, kNumFrames));

    while (!egress.is_done() || !reader.is_done()) {
        NET_TEST_CHECK(loop.poll_once(10).has_value());
    }
    producer.join();

    NET_TEST_CHECK(egress.take_result().has_value());
    NET_TEST_CHECK(reader.take_result().has_value());
    NET_TEST_CHECK(g_released_frames.load(std::memory_order_acquire) == kNumFrames);

    NET_TEST_CHECK(writer.close_and_begin_retire().has_value());
    while (!writer.is_retired()) {
        NET_TEST_CHECK(loop.poll_once(5).has_value());
    }

    std::printf("  normal ordered egress: fast=%llu handoff=%llu busy=%llu\n",
                static_cast<unsigned long long>(writer.fast_flush_count()),
                static_cast<unsigned long long>(writer.ownership_handoff_count()),
                static_cast<unsigned long long>(writer.busy_retain_count()));

    NET_TEST_CHECK(srv->close().has_value());
    NET_TEST_CHECK(cli->close().has_value());
    NET_TEST_CHECK(listener->close().has_value());
    NET_TEST_CHECK(loop.shutdown().has_value());
}

void test_peer_close_retire(cxx::Engine& eng) noexcept {
    g_released_frames.store(0u, std::memory_order_relaxed);
    NetLoop loop;
    NET_TEST_CHECK(loop.init().has_value());

    auto listener = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
    NET_TEST_CHECK(listener.has_value());
    auto ep = listener->local_endpoint();
    NET_TEST_CHECK(ep.has_value());

    TaskRunner<cxx::Expected<TcpStream, cxx::Error>> acc;
    TaskRunner<cxx::Expected<TcpStream, cxx::Error>> con;
    acc.start(accept_one(*listener));
    con.start(connect_one(loop, *ep));
    while (!acc.is_done() || !con.is_done()) {
        NET_TEST_CHECK(loop.poll_once(10).has_value());
    }
    auto srv = acc.take_result();
    auto cli = con.take_result();
    NET_TEST_CHECK(srv.has_value() && cli.has_value());

    // Close peer immediately before egress loop runs.
    NET_TEST_CHECK(cli->close().has_value());

    OrderedFrameWriter<RpcFrame, PoolFrameDeleter> writer;
    cxx::ManualPullConfig mcfg{};
    mcfg.total_items = 8u;
    mcfg.max_reorder_window = 8u;
    NET_TEST_CHECK(writer.start(eng, loop, mcfg).has_value());
    for (uint32_t i = 0u; i < 8u; ++i) {
        g_frames[i].ordinal = i;
        std::memcpy(g_frames[i].bytes, &i, sizeof(i));
        std::unique_ptr<RpcFrame, PoolFrameDeleter> ptr(&g_frames[i]);
        NET_TEST_CHECK(writer.try_submit(i, ptr).has_value());
    }

    // Egress finishes cleanly or with peer error; all 8 frames must be released with 0 leaks.
    (void)drive_task(loop, writer.run_egress_loop(*srv, loop));
    NET_TEST_CHECK(writer.close_and_begin_retire().has_value());
    while (!writer.is_retired()) {
        NET_TEST_CHECK(loop.poll_once(5).has_value());
    }
    NET_TEST_CHECK(g_released_frames.load(std::memory_order_acquire) == 8u);

    NET_TEST_CHECK(srv->close().has_value());
    NET_TEST_CHECK(listener->close().has_value());
    NET_TEST_CHECK(loop.shutdown().has_value());
}

} // namespace

int main() {
    cxx::EngineConfig ecfg{};
    ecfg.compute_threads = 4u;
    auto eng = cxx::Engine::create(ecfg);
    NET_TEST_CHECK(eng.has_value());

    test_normal_ordered_egress(*eng);
    test_peer_close_retire(*eng);

    std::printf("test_net_ordered_egress_rpc PASS\n");
    return 0;
}
