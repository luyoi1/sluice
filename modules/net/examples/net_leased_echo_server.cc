#include <sluice/net.hpp>

#include <atomic>
#include <cstddef>
#include <cstdio>
#include <cstring>

namespace {

using namespace sluice;
using namespace sluice::net;

using EchoPool = FixedSlabPool<4096u, 32u>;

struct EchoFrame {
    LeasedBuf buf;
    [[nodiscard]] cxx::Span<const std::byte> wire_bytes() const noexcept {
        return buf.wire_bytes();
    }
};

cxx::coro::StatusTask handle_conn(NetLoop& loop,
                                  cxx::Engine& eng,
                                  cxx::GateRef gate,
                                  EchoPool& pool,
                                  TcpStream client) noexcept {
    for (;;) {
        auto read_res = co_await async_read_leased(
            client, loop, gate, pool, cxx::LaneClass::fast, 1024);
        if (!read_res) {
            break;
        }
        if (!read_res->valid() || read_res->size() == 0u) {
            break;
        }
        auto wr = co_await net::with_timeout(
            loop, eng, cxx::coro::DurationMs::from_ms(1000u),
            client.async_write(read_res->readable_span()));
        if (!wr) {
            break;
        }
    }
    (void)client.close();
    co_return cxx::Status::ok();
}

cxx::coro::StatusTask run_smoke(NetLoop& loop,
                                cxx::Engine& eng,
                                cxx::GateRef gate,
                                EchoPool& pool,
                                TcpListener& listener,
                                std::atomic<bool>& done) noexcept {
    auto ep = listener.local_endpoint();
    if (!ep) {
        done.store(true, std::memory_order_release);
        co_return ep.error();
    }
    auto conn_res = co_await TcpStream::async_connect(loop, *ep);
    if (!conn_res) {
        done.store(true, std::memory_order_release);
        co_return conn_res.error();
    }
    auto acc_res = co_await net::with_timeout(
        loop, eng, cxx::coro::DurationMs::from_ms(1000u), listener.async_accept());
    if (!acc_res) {
        done.store(true, std::memory_order_release);
        co_return acc_res.error();
    }

    const char msg[] = "sluice-net-echo";
    auto w = co_await conn_res->async_write(
        cxx::Span<const std::byte>(reinterpret_cast<const std::byte*>(msg), sizeof(msg) - 1u));
    if (!w) {
        done.store(true, std::memory_order_release);
        co_return w.error();
    }

    auto read_res = co_await async_read_leased(
        *acc_res, loop, gate, pool, cxx::LaneClass::fast, 1024);
    if (!read_res || !read_res->valid()) {
        done.store(true, std::memory_order_release);
        co_return read_res ? cxx::Error::internal : read_res.error();
    }
    auto ew = co_await acc_res->async_write(read_res->readable_span());
    if (!ew) {
        done.store(true, std::memory_order_release);
        co_return ew.error();
    }

    std::byte recv_buf[64]{};
    auto rx = co_await conn_res->async_read_exact(
        cxx::Span<std::byte>(recv_buf, sizeof(msg) - 1u));
    if (!rx || std::memcmp(recv_buf, msg, sizeof(msg) - 1u) != 0) {
        done.store(true, std::memory_order_release);
        co_return rx ? cxx::Error::internal : rx.error();
    }

    (void)acc_res->close();
    (void)conn_res->close();
    done.store(true, std::memory_order_release);
    co_return cxx::Status::ok();
}

} // namespace

int main() {
    cxx::EngineConfig ecfg{};
    ecfg.compute_threads = 2u;
    auto eng_res = cxx::Engine::create(ecfg);
    if (!eng_res) {
        std::fprintf(stderr, "Engine::create failed\n");
        return 1;
    }

    cxx::GateConfig gcfg{};
    gcfg.total_bytes = 65536;
    gcfg.fast_reserve_bytes = 16384;
    auto gate_res = cxx::ByteGate::create_ex(*eng_res, gcfg);
    if (!gate_res) {
        std::fprintf(stderr, "ByteGate::create_ex failed\n");
        return 1;
    }

    NetLoop loop;
    if (!loop.init()) {
        std::fprintf(stderr, "NetLoop::init failed\n");
        return 1;
    }

    auto listener_res = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
    if (!listener_res) {
        std::fprintf(stderr, "TcpListener::bind failed\n");
        return 1;
    }

    static EchoPool pool;
    std::atomic<bool> done{false};
    auto task = run_smoke(loop, *eng_res, gate_res->ref(), pool, *listener_res, done);
    auto h = cxx::coro::detail::TaskAccess::release_handle(task);
    cxx::coro::detail::SyncWaitSignal sig{};
    h.promise().bind_sync_wait(&sig);
    h.resume();

    while (sig.done.load(std::memory_order_acquire) == 0u ||
           sig.notifier_retired.load(std::memory_order_acquire) == 0u) {
        auto p = loop.poll_once(10);
        if (!p) {
            std::fprintf(stderr, "poll_once failed\n");
            return 1;
        }
    }
    cxx::Status st = h.promise().take_result();
    h.destroy();

    (void)listener_res->close();
    (void)loop.shutdown();
    if (!st) {
        std::fprintf(stderr, "example failed: %d\n", static_cast<int>(st.error()));
        return 1;
    }
    (void)&handle_conn;
    std::printf("net_leased_echo_server smoke OK\n");
    return 0;
}
