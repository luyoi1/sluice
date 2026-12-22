#include "test_net_helpers.hpp"

#include <cstdint>
#include <cstdio>

#if !defined(_WIN32)
#  include <sys/wait.h>
#  include <unistd.h>
#endif

namespace {

using namespace sluice;
using namespace sluice::net;
using namespace sluice::net::test;

cxx::coro::ExpectedTask<TcpStream> accept_one(TcpListener& l) noexcept {
    co_return co_await l.async_accept();
}

cxx::coro::ExpectedTask<TcpStream> connect_one(NetLoop& loop, Endpoint ep) noexcept {
    co_return co_await TcpStream::async_connect(loop, ep);
}

} // namespace

int main() {
    NetLoop loop;
    NET_TEST_CHECK(loop.init().has_value());

    auto listener = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
    NET_TEST_CHECK(listener.has_value());
    auto ep = listener->local_endpoint();
    NET_TEST_CHECK(ep.has_value());

#if defined(_WIN32)
    // Windows has no fork(); verify ForkGuardApi stub invariants and normal TCP lifecycle.
    NET_TEST_CHECK(ForkGuardApi::ensure_registered());
    NET_TEST_CHECK(ForkGuardApi::current_pid() > 0);
    NET_TEST_CHECK(!loop.is_fork_poisoned());
#else
    const pid_t pid = ::fork();
    NET_TEST_CHECK(pid >= 0);
    if (pid == 0) {
        // Child process: every inherited operation must fail closed with Error::fork_poisoned.
        if (!loop.is_fork_poisoned()) {
            ::_exit(10);
        }
        auto pr = loop.poll_once(0);
        if (pr.has_value() || pr.error() != cxx::Error::fork_poisoned) {
            ::_exit(11);
        }
        auto br = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
        if (br.has_value() || br.error() != cxx::Error::fork_poisoned) {
            ::_exit(12);
        }
        // Must be safe no-op (never writes to inherited kq_fd).
        loop.reactor().notify_wake();

        auto sr = loop.shutdown();
        if (sr.has_value() || sr.error() != cxx::Error::fork_poisoned) {
            ::_exit(13);
        }
        // Destructors of listener and loop in child must NOT abort or close inherited fds.
        (void)listener->close();
        ::_exit(0);
    }

    int status = 0;
    const pid_t wr = ::waitpid(pid, &status, 0);
    NET_TEST_CHECK(wr == pid);
    NET_TEST_CHECK(WIFEXITED(status) && WEXITSTATUS(status) == 0);
#endif

    // Parent must remain completely unaffected and accept connections normally.
    NET_TEST_CHECK(!loop.is_fork_poisoned());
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

    NET_TEST_CHECK(srv->close().has_value());
    NET_TEST_CHECK(cli->close().has_value());
    NET_TEST_CHECK(listener->close().has_value());
    NET_TEST_CHECK(loop.shutdown().has_value());

    std::printf("test_net_fork_guard PASS\n");
    return 0;
}
