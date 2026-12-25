#include "test_net_helpers.hpp"

#include <atomic>
#include <cstddef>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <thread>

namespace {

using namespace sluice;
using namespace sluice::net;
using namespace sluice::net::test;

struct EnvGuard {
    const char* key = nullptr;
    bool had_prev = false;
    char prev_val[64]{};

    EnvGuard(const char* k, const char* val) noexcept : key(k) {
        const char* cur = std::getenv(k);
        if (cur != nullptr) {
            had_prev = true;
            const std::size_t n = std::strlen(cur);
            const std::size_t copy_n = (n < sizeof(prev_val) - 1u) ? n : (sizeof(prev_val) - 1u);
            std::memcpy(prev_val, cur, copy_n);
            prev_val[copy_n] = '\0';
        }
        if (val != nullptr) {
            (void)::setenv(k, val, 1);
        } else {
            (void)::unsetenv(k);
        }
    }

    ~EnvGuard() noexcept {
        if (had_prev) {
            (void)::setenv(key, prev_val, 1);
        } else {
            (void)::unsetenv(key);
        }
    }
};

cxx::coro::ExpectedTask<TcpStream> accept_one(TcpListener& l) noexcept {
    co_return co_await l.async_accept();
}

cxx::coro::ExpectedTask<TcpStream> connect_one(NetLoop& loop, Endpoint ep) noexcept {
    co_return co_await TcpStream::async_connect(loop, ep);
}

cxx::coro::ExpectedTask<std::size_t> read_exact_coro(
    TcpStream& s, std::byte* buf, std::size_t len, cxx::coro::CancelToken tok = {}) noexcept {
    co_return co_await s.async_read_exact(cxx::Span<std::byte>(buf, len), tok);
}

cxx::coro::StatusTask write_all_coro(
    TcpStream& s, const std::byte* buf, std::size_t len) noexcept {
    auto r = co_await s.async_write_all(cxx::Span<const std::byte>(buf, len));
    if (!r) {
        co_return r.error();
    }
    co_return cxx::Status::ok();
}

void setup_pair(NetLoop& loop, TcpListener& listener, TcpStream& srv, TcpStream& cli) noexcept {
    auto ep = listener.local_endpoint();
    NET_TEST_CHECK(ep.has_value());
    TaskRunner<cxx::Expected<TcpStream, cxx::Error>> acc;
    TaskRunner<cxx::Expected<TcpStream, cxx::Error>> con;
    acc.start(accept_one(listener));
    con.start(connect_one(loop, *ep));
    while (!acc.is_done() || !con.is_done()) {
        NET_TEST_CHECK(loop.poll_once(10).has_value());
    }
    auto sr = acc.take_result();
    auto cr = con.take_result();
    NET_TEST_CHECK(sr.has_value() && cr.has_value());
    srv = std::move(*sr);
    cli = std::move(*cr);
}

void verify_echo_and_wake(NetLoop& loop) noexcept {
    auto listener = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
    NET_TEST_CHECK(listener.has_value());
    TcpStream srv;
    TcpStream cli;
    setup_pair(loop, *listener, srv, cli);

    constexpr std::size_t kLen = 1024u;
    std::byte tx[kLen]{};
    std::byte rx[kLen]{};
    for (std::size_t i = 0u; i < kLen; ++i) {
        tx[i] = static_cast<std::byte>((i * 29u + 7u) & 0xFFu);
    }

    TaskRunner<cxx::Status> wt;
    TaskRunner<cxx::Expected<std::size_t, cxx::Error>> rt;
    wt.start(write_all_coro(cli, tx, kLen));
    rt.start(read_exact_coro(srv, rx, kLen));
    while (!wt.is_done() || !rt.is_done()) {
        NET_TEST_CHECK(loop.poll_once(10).has_value());
    }
    NET_TEST_CHECK(wt.take_result().has_value());
    auto rr = rt.take_result();
    NET_TEST_CHECK(rr.has_value() && *rr == kLen);
    NET_TEST_CHECK(std::memcmp(tx, rx, kLen) == 0);

    // Cross-thread notify_wake must unblock poll_once(-1) cleanly.
    std::atomic<bool> wake_sent{false};
    std::thread waker([&]() {
        std::this_thread::yield();
        loop.reactor().notify_wake();
        wake_sent.store(true, std::memory_order_release);
    });
    NET_TEST_CHECK(loop.poll_once(-1).has_value());
    waker.join();
    NET_TEST_CHECK(wake_sent.load(std::memory_order_acquire));

    NET_TEST_CHECK(cli.close().has_value());
    NET_TEST_CHECK(srv.close().has_value());
    NET_TEST_CHECK(listener->close().has_value());
}

// Test 1: Cross-thread init() + deferred R_DISABLED enable on T_reactor + pre-enable & concurrent notify_wake chaos.
void test_cross_thread_deferred_enable_and_wake_chaos() noexcept {
    NetLoop loop;
    NetLoopConfig cfg{};
    cfg.max_fds = 64u;
    NET_TEST_CHECK(loop.init(cfg).has_value());

    // Trigger notify_wake() BEFORE T_reactor ever enters poll_once() (ring is still R_DISABLED).
    loop.reactor().notify_wake();

    std::atomic<bool> reactor_ready{false};
    std::atomic<bool> wakers_done{false};
    std::atomic<uint32_t> wakes_sent{0u};

    std::thread reactor_thread([&]() {
        // First poll_once(-1) MUST enable the ring on T_reactor, observe the pre-enable wake,
        // and return immediately without blocking or returning -EEXIST!
        auto first = loop.poll_once(-1);
        NET_TEST_CHECK(first.has_value());

        const UringCapabilities caps = loop.reactor().uring_capabilities();
        std::printf("  cross_thread_t_reactor: defer=%d msg_ring=%d fixed_files=%d(cap=%u)\n",
                    caps.has_single_issuer_defer ? 1 : 0,
                    caps.has_msg_ring_wake ? 1 : 0,
                    caps.has_fixed_files ? 1 : 0,
                    caps.fixed_file_capacity);

        // Run TCP echo strictly on T_reactor to verify SINGLE_ISSUER binding succeeded.
        verify_echo_and_wake(loop);

        reactor_ready.store(true, std::memory_order_release);
        while (!wakers_done.load(std::memory_order_acquire)) {
            auto r = loop.poll_once(20);
            NET_TEST_CHECK(r.has_value());
        }
        // Final non-blocking drain.
        NET_TEST_CHECK(loop.poll_once(0).has_value());
        const auto st = loop.stats();
        NET_TEST_CHECK(st.has_value());
        NET_TEST_CHECK(st->wake_triggers > 0u);
        NET_TEST_CHECK(st->wake_events_received > 0u);
        NET_TEST_CHECK(loop.shutdown().has_value());
    });

    while (!reactor_ready.load(std::memory_order_acquire)) {
        std::this_thread::yield();
    }

    // Two concurrent cross-thread wakers hammering notify_wake() while T_reactor polls.
    std::thread w1([&]() {
        for (int i = 0; i < 150; ++i) {
            loop.reactor().notify_wake();
            wakes_sent.fetch_add(1u, std::memory_order_relaxed);
            if ((i % 7) == 0) {
                std::this_thread::yield();
            }
        }
    });
    std::thread w2([&]() {
        for (int i = 0; i < 150; ++i) {
            loop.reactor().notify_wake();
            wakes_sent.fetch_add(1u, std::memory_order_relaxed);
            if ((i % 5) == 0) {
                std::this_thread::yield();
            }
        }
    });

    w1.join();
    w2.join();
    wakers_done.store(true, std::memory_order_release);
    loop.reactor().notify_wake();
    reactor_thread.join();
    NET_TEST_CHECK(wakes_sent.load(std::memory_order_relaxed) == 300u);
}

// Test 2: Env var FORCE_LEGACY and individual DISABLE_* fallback paths + programmatic tuning.
void test_env_and_config_fallbacks() noexcept {
    // 2a. FORCE_LEGACY=1 disables all three modern features.
    {
        EnvGuard g("SLUICE_NET_URING_FORCE_LEGACY", "1");
        NetLoop loop;
        NET_TEST_CHECK(loop.init().has_value());
        NET_TEST_CHECK(loop.poll_once(0).has_value());
        const UringCapabilities caps = loop.reactor().uring_capabilities();
        NET_TEST_CHECK(!caps.has_single_issuer_defer);
        NET_TEST_CHECK(!caps.has_msg_ring_wake);
        NET_TEST_CHECK(!caps.has_fixed_files);
        NET_TEST_CHECK(caps.fixed_file_capacity == 0u);
        verify_echo_and_wake(loop);
        NET_TEST_CHECK(loop.shutdown().has_value());
    }

    // 2b. DISABLE_DEFER=1 disables SINGLE_ISSUER|DEFER_TASKRUN only.
    {
        EnvGuard g("SLUICE_NET_URING_DISABLE_DEFER", "1");
        NetLoop loop;
        NET_TEST_CHECK(loop.init().has_value());
        NET_TEST_CHECK(loop.poll_once(0).has_value());
        const UringCapabilities caps = loop.reactor().uring_capabilities();
        NET_TEST_CHECK(!caps.has_single_issuer_defer);
        verify_echo_and_wake(loop);
        NET_TEST_CHECK(loop.shutdown().has_value());
    }

    // 2c. DISABLE_MSG_RING=1 forces eventfd wake fallback.
    {
        EnvGuard g("SLUICE_NET_URING_DISABLE_MSG_RING", "1");
        NetLoop loop;
        NET_TEST_CHECK(loop.init().has_value());
        NET_TEST_CHECK(loop.poll_once(0).has_value());
        const UringCapabilities caps = loop.reactor().uring_capabilities();
        NET_TEST_CHECK(!caps.has_msg_ring_wake);
        verify_echo_and_wake(loop);
        NET_TEST_CHECK(loop.shutdown().has_value());
    }

    // 2d. DISABLE_FIXED_FILES=1 forces raw fd SQEs.
    {
        EnvGuard g("SLUICE_NET_URING_DISABLE_FIXED_FILES", "1");
        NetLoop loop;
        NET_TEST_CHECK(loop.init().has_value());
        NET_TEST_CHECK(loop.poll_once(0).has_value());
        const UringCapabilities caps = loop.reactor().uring_capabilities();
        NET_TEST_CHECK(!caps.has_fixed_files);
        NET_TEST_CHECK(caps.fixed_file_capacity == 0u);
        verify_echo_and_wake(loop);
        NET_TEST_CHECK(loop.shutdown().has_value());
    }

    // 2e. Programmatic UringTuningConfig with small fixed_file_table_size (overflows to raw fd).
    {
        NetLoopConfig cfg{};
        cfg.max_fds = 32u;
        cfg.uring_tuning.fixed_file_table_size = 4u;
        NetLoop loop;
        NET_TEST_CHECK(loop.init(cfg).has_value());
        NET_TEST_CHECK(loop.poll_once(0).has_value());
        const UringCapabilities caps = loop.reactor().uring_capabilities();
        if (caps.has_fixed_files) {
            NET_TEST_CHECK(caps.fixed_file_capacity == 4u);
        }
        verify_echo_and_wake(loop);
        NET_TEST_CHECK(loop.shutdown().has_value());
    }
}

// Test 3: Fixed-file table frequent open/close/reuse stress (anti-cross-slot aliasing).
void test_fixed_file_reuse_no_cross_slot() noexcept {
    NetLoopConfig cfg{};
    cfg.max_fds = 16u;
    cfg.uring_tuning.fixed_file_table_size = 6u; // Mix fixed slots [0..5] and raw fd slots [6..15]
    NetLoop loop;
    NET_TEST_CHECK(loop.init(cfg).has_value());
    NET_TEST_CHECK(loop.poll_once(0).has_value());

    auto listener = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
    NET_TEST_CHECK(listener.has_value());

    constexpr int kRounds = 80;
    constexpr int kPairs = 4;
    constexpr std::size_t kMsgLen = 64u;

    for (int round = 0; round < kRounds; ++round) {
        TcpStream srvs[kPairs];
        TcpStream clis[kPairs];
        for (int p = 0; p < kPairs; ++p) {
            setup_pair(loop, *listener, srvs[p], clis[p]);
        }

        std::byte tx[kPairs][kMsgLen]{};
        std::byte rx[kPairs][kMsgLen]{};
        TaskRunner<cxx::Status> wt[kPairs];
        TaskRunner<cxx::Expected<std::size_t, cxx::Error>> rt[kPairs];

        for (int p = 0; p < kPairs; ++p) {
            const uint8_t tag = static_cast<uint8_t>(((round * 13 + p * 37) + 1) & 0xFF);
            for (std::size_t b = 0u; b < kMsgLen; ++b) {
                tx[p][b] = static_cast<std::byte>((tag + b) & 0xFFu);
            }
            wt[p].start(write_all_coro(clis[p], tx[p], kMsgLen));
            rt[p].start(read_exact_coro(srvs[p], rx[p], kMsgLen));
        }

        for (;;) {
            bool all_done = true;
            for (int p = 0; p < kPairs; ++p) {
                if (!wt[p].is_done() || !rt[p].is_done()) {
                    all_done = false;
                    break;
                }
            }
            if (all_done) {
                break;
            }
            NET_TEST_CHECK(loop.poll_once(10).has_value());
        }

        for (int p = 0; p < kPairs; ++p) {
            NET_TEST_CHECK(wt[p].take_result().has_value());
            auto rr = rt[p].take_result();
            NET_TEST_CHECK(rr.has_value() && *rr == kMsgLen);
            NET_TEST_CHECK(std::memcmp(tx[p], rx[p], kMsgLen) == 0);
        }

        // On even rounds, arm pending reads on two servers and close_fd() mid-flight
        // to exercise cancel_and_reap + synchronous fixed-slot clear (-1) before slot reuse!
        if ((round % 2) == 0) {
            std::byte dummy[32]{};
            TaskRunner<cxx::Expected<std::size_t, cxx::Error>> pending_r0;
            TaskRunner<cxx::Expected<std::size_t, cxx::Error>> pending_r1;
            pending_r0.start(read_exact_coro(srvs[0], dummy, sizeof(dummy)));
            pending_r1.start(read_exact_coro(srvs[1], dummy, sizeof(dummy)));
            NET_TEST_CHECK(loop.poll_once(0).has_value());
            NET_TEST_CHECK(srvs[0].close().has_value());
            NET_TEST_CHECK(srvs[1].close().has_value());
            while (!pending_r0.is_done() || !pending_r1.is_done()) {
                NET_TEST_CHECK(loop.poll_once(5).has_value());
            }
            auto r0 = pending_r0.take_result();
            auto r1 = pending_r1.take_result();
            NET_TEST_CHECK(!r0.has_value() && r0.error() == cxx::Error::cancelled);
            NET_TEST_CHECK(!r1.has_value() && r1.error() == cxx::Error::cancelled);
        }

        for (int p = 0; p < kPairs; ++p) {
            if (clis[p].valid()) {
                NET_TEST_CHECK(clis[p].close().has_value());
            }
            if (srvs[p].valid()) {
                NET_TEST_CHECK(srvs[p].close().has_value());
            }
        }
    }

    NET_TEST_CHECK(listener->close().has_value());
    NET_TEST_CHECK(loop.active_fds() == 0u);
    NET_TEST_CHECK(loop.active_ops() == 0u);
    NET_TEST_CHECK(loop.shutdown().has_value());
}

} // namespace

int main() {
    NetLoop probe_loop;
    NET_TEST_CHECK(probe_loop.init().has_value());
    NET_TEST_CHECK(probe_loop.poll_once(0).has_value());
    const UringCapabilities caps = probe_loop.reactor().uring_capabilities();
    std::printf("test_net_io_uring_modern: is_io_uring=%d defer=%d msg_ring=%d fixed_files=%d(cap=%u) pbuf=%d send_zc=%d\n",
                caps.is_io_uring ? 1 : 0,
                caps.has_single_issuer_defer ? 1 : 0,
                caps.has_msg_ring_wake ? 1 : 0,
                caps.has_fixed_files ? 1 : 0,
                caps.fixed_file_capacity,
                caps.has_pbuf_ring ? 1 : 0,
                caps.has_send_zc ? 1 : 0);

    if (!caps.is_io_uring) {
        NET_TEST_CHECK(!caps.has_single_issuer_defer);
        NET_TEST_CHECK(!caps.has_msg_ring_wake);
        NET_TEST_CHECK(!caps.has_fixed_files);
        NET_TEST_CHECK(caps.fixed_file_capacity == 0u);
        NET_TEST_CHECK(probe_loop.shutdown().has_value());
        std::printf("test_net_io_uring_modern PASS (non-io_uring backend)\n");
        return 0;
    }

    if (caps.has_fixed_files) {
        NET_TEST_CHECK(caps.fixed_file_capacity > 0u && caps.fixed_file_capacity <= kDefaultMaxFds);
    }
    verify_echo_and_wake(probe_loop);
    NET_TEST_CHECK(probe_loop.shutdown().has_value());

    test_cross_thread_deferred_enable_and_wake_chaos();
    test_env_and_config_fallbacks();
    test_fixed_file_reuse_no_cross_slot();

    std::printf("test_net_io_uring_modern PASS\n");
    return 0;
}
