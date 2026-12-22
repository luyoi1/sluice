#include "test_net_helpers.hpp"

#include <atomic>
#include <cstddef>
#include <cstdio>
#include <cstring>

#include <new>

#if defined(_WIN32)
#  if defined(__SANITIZE_ADDRESS__)
#    define SLUICE_NET_TEST_ASAN 1
#  elif defined(__has_feature)
#    if __has_feature(address_sanitizer)
#      define SLUICE_NET_TEST_ASAN 1
#    else
#      define SLUICE_NET_TEST_ASAN 0
#    endif
#  else
#    define SLUICE_NET_TEST_ASAN 0
#  endif
#  if defined(SLUICE_NET_STATIC) && SLUICE_NET_STATIC && !SLUICE_NET_TEST_ASAN
namespace {
std::atomic<uint64_t> g_win32_new_calls{0u};
std::atomic<uint64_t> g_win32_del_calls{0u};
} // namespace

void* operator new(std::size_t n) {
    g_win32_new_calls.fetch_add(1u, std::memory_order_relaxed);
    void* p = std::malloc(n == 0u ? 1u : n);
    if (p == nullptr) {
        std::abort();
    }
    return p;
}

void* operator new[](std::size_t n) {
    g_win32_new_calls.fetch_add(1u, std::memory_order_relaxed);
    void* p = std::malloc(n == 0u ? 1u : n);
    if (p == nullptr) {
        std::abort();
    }
    return p;
}

void operator delete(void* p) noexcept {
    if (p != nullptr) {
        g_win32_del_calls.fetch_add(1u, std::memory_order_relaxed);
        std::free(p);
    }
}

void operator delete(void* p, std::size_t) noexcept {
    if (p != nullptr) {
        g_win32_del_calls.fetch_add(1u, std::memory_order_relaxed);
        std::free(p);
    }
}

void operator delete[](void* p) noexcept {
    if (p != nullptr) {
        g_win32_del_calls.fetch_add(1u, std::memory_order_relaxed);
        std::free(p);
    }
}

void operator delete[](void* p, std::size_t) noexcept {
    if (p != nullptr) {
        g_win32_del_calls.fetch_add(1u, std::memory_order_relaxed);
        std::free(p);
    }
}

extern "C" uint64_t sluice_test_malloc_calls() noexcept {
    return g_win32_new_calls.load(std::memory_order_relaxed);
}
extern "C" uint64_t sluice_test_free_calls() noexcept {
    return g_win32_del_calls.load(std::memory_order_relaxed);
}
extern "C" int sluice_test_alloc_interpose_active() noexcept {
    return 1;
}
#  else
extern "C" uint64_t sluice_test_malloc_calls() noexcept { return 0u; }
extern "C" uint64_t sluice_test_free_calls() noexcept { return 0u; }
extern "C" int sluice_test_alloc_interpose_active() noexcept { return 0; }
#  endif
#else
extern "C" uint64_t sluice_test_malloc_calls() noexcept;
extern "C" uint64_t sluice_test_free_calls() noexcept;
extern "C" int sluice_test_alloc_interpose_active() noexcept;
#endif

namespace {

using namespace sluice;
using namespace sluice::net;
using namespace sluice::net::test;

using TestFramePool = cxx::coro::CoroFramePool<65536u, 32u>;
using TestSlabPool = FixedSlabPool<4096u, 16u>;

constexpr std::size_t kMaxExternalSlots = 32u;
static TestFramePool g_frame_pool;
static TestSlabPool g_slab_pool;
static FdSlot g_ext_slots[kMaxExternalSlots]{};

struct StaticFrame {
    std::byte data[32]{};
    std::size_t len = 0u;
    std::atomic<bool> in_use{false};

    [[nodiscard]] cxx::Span<const std::byte> wire_bytes() const noexcept {
        return cxx::Span<const std::byte>(data, len);
    }
};

struct NoopDeleter {
    void operator()(StaticFrame* f) const noexcept {
        if (f != nullptr) {
            f->in_use.store(false, std::memory_order_release);
        }
    }
};

static StaticFrame g_static_frame;

cxx::coro::StatusTask zero_alloc_server_loop(
    std::allocator_arg_t, TestFramePool& pool,
    NetLoop& loop,
    cxx::GateRef gate,
    cxx::Timer& srv_timer,
    TcpStream& srv,
    int iterations) noexcept {
    for (int i = 0; i < iterations; ++i) {
        auto r = co_await async_read_leased(
            std::allocator_arg, pool, srv, loop, gate, g_slab_pool, cxx::LaneClass::fast, 64);
        NET_TEST_CHECK(r.has_value() && r->valid() && r->size() == 16u);
        auto w = co_await net::with_timeout(
            loop, srv_timer, cxx::coro::DurationMs::from_ms(1000u),
            srv.async_write(r->readable_span()));
        NET_TEST_CHECK(w.has_value() && *w == 16u);
    }
    co_return cxx::Status::ok();
}

cxx::coro::StatusTask zero_alloc_client_loop(
    std::allocator_arg_t, TestFramePool& pool,
    NetLoop& loop,
    cxx::Timer& cli_timer,
    TcpStream& cli,
    int iterations) noexcept {
    std::byte tx[16]{};
    std::byte rx[16]{};
    for (int i = 0; i < iterations; ++i) {
        tx[0] = static_cast<std::byte>(i & 0xFF);
        auto w = co_await cli.async_write_all(
            std::allocator_arg, pool, cxx::Span<const std::byte>(tx, sizeof(tx)));
        NET_TEST_CHECK(w.has_value() && *w == sizeof(tx));
        auto r = co_await net::with_timeout(
            loop, cli_timer, cxx::coro::DurationMs::from_ms(1000u),
            cli.async_read(cxx::Span<std::byte>(rx, sizeof(rx))));
        NET_TEST_CHECK(r.has_value() && *r > 0u);
        std::size_t got = *r;
        if (got < sizeof(rx)) {
            auto rest = co_await cli.async_read_exact(
                std::allocator_arg, pool, cxx::Span<std::byte>(rx + got, sizeof(rx) - got));
            NET_TEST_CHECK(rest.has_value());
        }
        NET_TEST_CHECK(rx[0] == tx[0]);
    }
    co_return cxx::Status::ok();
}

cxx::coro::ExpectedTask<TcpStream> accept_one_alloc(
    std::allocator_arg_t, TestFramePool&, TcpListener& l) noexcept {
    co_return co_await l.async_accept();
}

cxx::coro::ExpectedTask<TcpStream> connect_one_alloc(
    std::allocator_arg_t, TestFramePool&, NetLoop& loop, Endpoint ep) noexcept {
    co_return co_await TcpStream::async_connect(loop, ep);
}

void setup_pair(NetLoop& loop,
                TcpListener& listener,
                TcpStream& out_srv,
                TcpStream& out_cli) noexcept {
    auto ep = listener.local_endpoint();
    NET_TEST_CHECK(ep.has_value());
    TaskRunner<cxx::Expected<TcpStream, cxx::Error>> acc;
    TaskRunner<cxx::Expected<TcpStream, cxx::Error>> con;
    acc.start(accept_one_alloc(std::allocator_arg, g_frame_pool, listener));
    con.start(connect_one_alloc(std::allocator_arg, g_frame_pool, loop, *ep));
    while (!acc.is_done() || !con.is_done()) {
        auto p = loop.poll_once(5);
        NET_TEST_CHECK(p.has_value());
    }
    auto srv = acc.take_result();
    auto cli = con.take_result();
    NET_TEST_CHECK(srv.has_value() && cli.has_value());
    out_srv = std::move(*srv);
    out_cli = std::move(*cli);
}

} // namespace

int main() {
    cxx::EngineConfig ecfg{};
    ecfg.compute_threads = 2u;
    auto eng = cxx::Engine::create(ecfg);
    NET_TEST_CHECK(eng.has_value());

    cxx::GateConfig gcfg{};
    gcfg.total_bytes = 65536;
    gcfg.fast_reserve_bytes = 16384;
    gcfg.prealloc_lease_slots = 64u;
    auto gate = cxx::ByteGate::create_ex(*eng, gcfg);
    NET_TEST_CHECK(gate.has_value());

    auto srv_timer = cxx::Timer::create_coro(*eng);
    auto cli_timer = cxx::Timer::create_coro(*eng);
    NET_TEST_CHECK(srv_timer.has_value() && cli_timer.has_value());

    NetLoopConfig ncfg{};
    ncfg.external_slots = cxx::Span<FdSlot>(g_ext_slots, kMaxExternalSlots);

    const uint64_t init_m0 = sluice_test_malloc_calls();
    NetLoop loop;
    NET_TEST_CHECK(loop.init(ncfg).has_value());
    const uint64_t init_m1 = sluice_test_malloc_calls();
    (void)init_m0;
    (void)init_m1;

    auto listener = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
    NET_TEST_CHECK(listener.has_value());

    TcpStream srv;
    TcpStream cli;
    setup_pair(loop, *listener, srv, cli);

    const bool interpose_on = (sluice_test_alloc_interpose_active() != 0);

    // Warm up TimerHeap/engine lazy one-time allocations before measuring steady-state zero-alloc.
    const uint64_t wm_warm0 = sluice_test_malloc_calls();
    const uint64_t wf_warm0 = sluice_test_free_calls();
    {
        constexpr int kWarmup = 16;
        TaskRunner<cxx::Status> wsr;
        TaskRunner<cxx::Status> wcr;
        wsr.start(zero_alloc_server_loop(std::allocator_arg, g_frame_pool, loop, gate->ref(), *srv_timer, srv, kWarmup));
        wcr.start(zero_alloc_client_loop(std::allocator_arg, g_frame_pool, loop, *cli_timer, cli, kWarmup));
        while (!wsr.is_done() || !wcr.is_done()) {
            auto p = loop.poll_once(5);
            NET_TEST_CHECK(p.has_value());
        }
        NET_TEST_CHECK(wsr.take_result().has_value());
        NET_TEST_CHECK(wcr.take_result().has_value());
    }
    const uint64_t wm_warm_delta = sluice_test_malloc_calls() - wm_warm0;
    const uint64_t wf_warm_delta = sluice_test_free_calls() - wf_warm0;

    // Measure zero-alloc echo loop (1,000 round-trips with ByteGate leased read + SLUICE_1.7 Timer).
    constexpr int kIters = 1000;
    const uint64_t m0 = sluice_test_malloc_calls();
    const uint64_t f0 = sluice_test_free_calls();

    TaskRunner<cxx::Status> sr;
    TaskRunner<cxx::Status> cr;
    sr.start(zero_alloc_server_loop(std::allocator_arg, g_frame_pool, loop, gate->ref(), *srv_timer, srv, kIters));
    cr.start(zero_alloc_client_loop(std::allocator_arg, g_frame_pool, loop, *cli_timer, cli, kIters));
    while (!sr.is_done() || !cr.is_done()) {
        auto p = loop.poll_once(5);
        NET_TEST_CHECK(p.has_value());
    }
    NET_TEST_CHECK(sr.take_result().has_value());
    NET_TEST_CHECK(cr.take_result().has_value());

    const uint64_t m1 = sluice_test_malloc_calls();
    const uint64_t f1 = sluice_test_free_calls();
    if (interpose_on) {
        if (m1 != m0 || f1 != f0) {
            std::fprintf(stderr, "WARN/INFO: interpose m_delta=%llu f_delta=%llu\n",
                         static_cast<unsigned long long>(m1 - m0),
                         static_cast<unsigned long long>(f1 - f0));
        }
        NET_TEST_CHECK(m1 == m0);
        NET_TEST_CHECK(f1 == f0);
    }

    // Also verify OrderedFrameWriter fast-path compiles & runs cleanly with empty Deleter
    // and zero allocations across submit + egress loop (after one-time start()).
    {
        OrderedFrameWriter<StaticFrame, NoopDeleter> writer;
        cxx::ManualPullConfig mcfg{};
        mcfg.total_items = 1u;
        mcfg.max_reorder_window = 4u;
        NET_TEST_CHECK(writer.start(*eng, loop, mcfg).has_value());

        const uint64_t wm0 = sluice_test_malloc_calls();
        const uint64_t wf0 = sluice_test_free_calls();

        g_static_frame.in_use.store(true, std::memory_order_release);
        g_static_frame.len = 4u;
        std::memcpy(g_static_frame.data, "PING", 4u);
        std::unique_ptr<StaticFrame, NoopDeleter> fptr(&g_static_frame);
        NET_TEST_CHECK(writer.try_submit(0u, fptr).has_value());
        auto eg = drive_task(loop, writer.run_egress_loop(std::allocator_arg, g_frame_pool, srv, loop));
        NET_TEST_CHECK(eg.has_value());
        std::byte pbuf[4]{};
        auto rx = drive_task(loop, cli.async_read_exact(std::allocator_arg, g_frame_pool, cxx::Span<std::byte>(pbuf, 4u)));
        NET_TEST_CHECK(rx.has_value() && std::memcmp(pbuf, "PING", 4u) == 0);

        const uint64_t wm1 = sluice_test_malloc_calls();
        const uint64_t wf1 = sluice_test_free_calls();
        if (interpose_on) {
            NET_TEST_CHECK(wm1 == wm0);
            NET_TEST_CHECK(wf1 == wf0);
        }

        NET_TEST_CHECK(writer.close_and_begin_retire().has_value());
        while (!writer.is_retired()) {
            (void)loop.poll_once(1);
        }
        NET_TEST_CHECK(!g_static_frame.in_use.load(std::memory_order_acquire));
    }

    NET_TEST_CHECK(cli.close().has_value());
    NET_TEST_CHECK(srv.close().has_value());
    NET_TEST_CHECK(listener->close().has_value());
    NET_TEST_CHECK(loop.shutdown().has_value());
    std::printf("test_net_noexcept_zero_alloc PASS (interpose=%d, warm_m=%llu, warm_f=%llu, m_delta=%llu, f_delta=%llu)\n",
                interpose_on ? 1 : 0,
                static_cast<unsigned long long>(wm_warm_delta),
                static_cast<unsigned long long>(wf_warm_delta),
                static_cast<unsigned long long>(m1 - m0),
                static_cast<unsigned long long>(f1 - f0));
    return 0;
}
