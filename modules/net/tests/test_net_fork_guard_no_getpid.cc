#if !defined(_GNU_SOURCE)
#  define _GNU_SOURCE
#endif

#include "test_net_helpers.hpp"

#include <atomic>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>

#if !defined(_WIN32)
#  include <pthread.h>
#  include <sys/wait.h>
#  include <unistd.h>
#  define SLUICE_NET_TEST_HAS_POSIX 1
#else
#  define SLUICE_NET_TEST_HAS_POSIX 0
#endif

#if defined(__SANITIZE_THREAD__)
#  define SLUICE_NET_TEST_TSAN 1
#elif defined(__has_feature)
#  if __has_feature(thread_sanitizer)
#    define SLUICE_NET_TEST_TSAN 1
#  else
#    define SLUICE_NET_TEST_TSAN 0
#  endif
#else
#  define SLUICE_NET_TEST_TSAN 0
#endif

#if defined(__linux__) && defined(__GLIBC__) && !defined(__SANITIZE_ADDRESS__) && !SLUICE_NET_TEST_TSAN
#  if defined(__has_feature)
#    if !__has_feature(address_sanitizer)
#      define SLUICE_NET_TEST_INTERPOSE 1
#    else
#      define SLUICE_NET_TEST_INTERPOSE 0
#    endif
#  else
#    define SLUICE_NET_TEST_INTERPOSE 1
#  endif
#else
#  define SLUICE_NET_TEST_INTERPOSE 0
#endif

#if SLUICE_NET_TEST_INTERPOSE
#  include <dlfcn.h>

namespace {

using GetpidFn = pid_t (*)(void);
using RegisterAtforkFn = int (*)(void (*)(void), void (*)(void), void (*)(void), void*);
using PthreadOnceFn = int (*)(pthread_once_t*, void (*)(void));

std::atomic<uint64_t> g_getpid_calls{0u};
std::atomic<pid_t> g_override_pid{0};
std::atomic<int> g_fail_pthread_atfork{0};
std::atomic<int> g_fail_pthread_once{0};

GetpidFn g_real_getpid = nullptr;
RegisterAtforkFn g_real_register_atfork = nullptr;
PthreadOnceFn g_real_pthread_once = nullptr;

template <typename Fn>
Fn resolve_next(const char* name) noexcept {
    void* sym = ::dlsym(RTLD_NEXT, name);
    if (sym == nullptr) {
        std::abort();
    }
    Fn fn = nullptr;
    static_assert(sizeof(fn) == sizeof(sym), "pointer size mismatch");
    std::memcpy(&fn, &sym, sizeof(fn));
    return fn;
}

__attribute__((constructor)) void init_interpose_syms() noexcept {
    g_real_getpid = resolve_next<GetpidFn>("getpid");
    g_real_register_atfork = resolve_next<RegisterAtforkFn>("__register_atfork");
    g_real_pthread_once = resolve_next<PthreadOnceFn>("pthread_once");
}

} // namespace

extern "C" pid_t getpid(void) noexcept {
    g_getpid_calls.fetch_add(1u, std::memory_order_relaxed);
    const pid_t fake_pid = g_override_pid.load(std::memory_order_acquire);
    if (fake_pid > 0) {
        return fake_pid;
    }
    if (g_real_getpid == nullptr) {
        g_real_getpid = resolve_next<GetpidFn>("getpid");
    }
    return g_real_getpid();
}

extern "C" int __register_atfork(
    void (*prepare)(void), void (*parent)(void), void (*child)(void), void* dso_handle) noexcept {
    if (g_fail_pthread_atfork.load(std::memory_order_acquire) != 0) {
        return ENOMEM;
    }
    if (g_real_register_atfork == nullptr) {
        g_real_register_atfork = resolve_next<RegisterAtforkFn>("__register_atfork");
    }
    return g_real_register_atfork(prepare, parent, child, dso_handle);
}

extern "C" int pthread_once(pthread_once_t* once_control, void (*init_routine)(void)) {
    if (g_fail_pthread_once.load(std::memory_order_acquire) != 0) {
        return EINVAL;
    }
    if (g_real_pthread_once == nullptr) {
        g_real_pthread_once = resolve_next<PthreadOnceFn>("pthread_once");
    }
    return g_real_pthread_once(once_control, init_routine);
}
#endif // SLUICE_NET_TEST_INTERPOSE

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

cxx::coro::StatusTask echo_n(TcpStream& s, int count) noexcept {
    std::byte buf[64]{};
    for (int i = 0; i < count; ++i) {
        auto rr = co_await s.async_read_exact(cxx::Span<std::byte>(buf, sizeof(buf)));
        if (!rr) {
            co_return rr.error();
        }
        auto wr = co_await s.async_write_all(cxx::Span<const std::byte>(buf, sizeof(buf)));
        if (!wr) {
            co_return wr.error();
        }
    }
    co_return cxx::Status::ok();
}

cxx::coro::StatusTask ping_n(TcpStream& s, int count) noexcept {
    std::byte tx[64]{};
    std::byte rx[64]{};
    for (std::size_t i = 0u; i < sizeof(tx); ++i) {
        tx[i] = static_cast<std::byte>(i);
    }
    for (int i = 0; i < count; ++i) {
        auto wr = co_await s.async_write_all(cxx::Span<const std::byte>(tx, sizeof(tx)));
        if (!wr) {
            co_return wr.error();
        }
        auto rr = co_await s.async_read_exact(cxx::Span<std::byte>(rx, sizeof(rx)));
        if (!rr) {
            co_return rr.error();
        }
    }
    co_return cxx::Status::ok();
}

#if SLUICE_NET_TEST_INTERPOSE
void test_reg_failure_latches_before_first_init() {
    // Subtest A: ::pthread_atfork failure latches kForkRegFailedBit and fails closed.
    {
        const pid_t pid = ::fork();
        NET_TEST_CHECK(pid >= 0);
        if (pid == 0) {
            g_fail_pthread_atfork.store(1, std::memory_order_release);
            const bool ok1 = ForkGuardApi::ensure_registered();
            g_fail_pthread_atfork.store(0, std::memory_order_release);
            if (ok1) {
                ::_exit(21);
            }
            // Must remain latched fail-closed.
            if (ForkGuardApi::ensure_registered()) {
                ::_exit(22);
            }
            if (!ForkGuardApi::is_poisoned(
                    ForkGuardApi::generation(), ForkGuardApi::current_pid())) {
                ::_exit(23);
            }
            NetLoop loop;
            auto st = loop.init();
            if (st.has_value() || st.error() != cxx::Error::internal) {
                ::_exit(24);
            }
            ::_exit(0);
        }
        int status = 0;
        NET_TEST_CHECK(::waitpid(pid, &status, 0) == pid);
        NET_TEST_CHECK(WIFEXITED(status) && WEXITSTATUS(status) == 0);
    }

    // Subtest B: ::pthread_once failure latches kForkRegFailedBit and fails closed.
    {
        const pid_t pid = ::fork();
        NET_TEST_CHECK(pid >= 0);
        if (pid == 0) {
            g_fail_pthread_once.store(1, std::memory_order_release);
            const bool ok1 = ForkGuardApi::ensure_registered();
            g_fail_pthread_once.store(0, std::memory_order_release);
            if (ok1) {
                ::_exit(31);
            }
            // Must remain latched fail-closed.
            if (ForkGuardApi::ensure_registered()) {
                ::_exit(32);
            }
            if (!ForkGuardApi::is_poisoned(
                    ForkGuardApi::generation(), ForkGuardApi::current_pid())) {
                ::_exit(33);
            }
            ::_exit(0);
        }
        int status = 0;
        NET_TEST_CHECK(::waitpid(pid, &status, 0) == pid);
        NET_TEST_CHECK(WIFEXITED(status) && WEXITSTATUS(status) == 0);
    }
}
#endif

void test_hot_path_zero_getpid_and_post_fork() {
#if SLUICE_NET_TEST_INTERPOSE
    const uint64_t before_init = g_getpid_calls.load(std::memory_order_relaxed);
#endif
    NetLoop loop;
    NET_TEST_CHECK(loop.init().has_value());
    const uint64_t init_gen = ForkGuardApi::generation();
    const int64_t init_pid = ForkGuardApi::current_pid();
#if SLUICE_NET_TEST_INTERPOSE
    const uint64_t after_init = g_getpid_calls.load(std::memory_order_relaxed);
    // Cold init + ForkGuardApi::current_pid() still call ::getpid().
    NET_TEST_CHECK(after_init > before_init);
#endif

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

#if SLUICE_NET_TEST_INTERPOSE
    const uint64_t hot_before = g_getpid_calls.load(std::memory_order_relaxed);
#endif

    // Direct hot-path ForkGuardApi / Reactor / NetLoop checks.
    for (int i = 0; i < 500; ++i) {
        NET_TEST_CHECK(!ForkGuardApi::is_poisoned(init_gen, init_pid));
        NET_TEST_CHECK(!loop.is_fork_poisoned());
        NET_TEST_CHECK(!loop.reactor().is_fork_poisoned_fast());
        loop.reactor().notify_wake();
        NET_TEST_CHECK(loop.poll_once(0).has_value());
    }

    // Socket async I/O hot path (ReadAwaiter / WriteAwaiter + poll_once).
    TaskRunner<cxx::Status> srv_task;
    TaskRunner<cxx::Status> cli_task;
    srv_task.start(echo_n(*srv, 64));
    cli_task.start(ping_n(*cli, 64));
    while (!srv_task.is_done() || !cli_task.is_done()) {
        NET_TEST_CHECK(loop.poll_once(10).has_value());
    }
    NET_TEST_CHECK(srv_task.take_result().has_value());
    NET_TEST_CHECK(cli_task.take_result().has_value());

#if SLUICE_NET_TEST_INTERPOSE
    const uint64_t hot_after = g_getpid_calls.load(std::memory_order_relaxed);
    NET_TEST_CHECK(hot_after == hot_before);
#endif

#if SLUICE_NET_TEST_HAS_POSIX && !SLUICE_NET_TEST_TSAN
    // Verify post-fork() child returns cxx::Error::fork_poisoned on hot & cold paths.
    {
        const pid_t pid = ::fork();
        NET_TEST_CHECK(pid >= 0);
        if (pid == 0) {
            if (!ForkGuardApi::is_poisoned(init_gen, init_pid)) {
                ::_exit(41);
            }
            if (!loop.is_fork_poisoned() || !loop.reactor().is_fork_poisoned_fast()) {
                ::_exit(42);
            }
            auto pr = loop.poll_once(0);
            if (pr.has_value() || pr.error() != cxx::Error::fork_poisoned) {
                ::_exit(43);
            }
            std::byte b[8]{};
            auto rr = srv->try_read(cxx::Span<std::byte>(b, sizeof(b)));
            if (rr.has_value() || rr.error() != cxx::Error::fork_poisoned) {
                ::_exit(44);
            }
            auto wr = cli->try_write(cxx::Span<const std::byte>(b, sizeof(b)));
            if (wr.has_value() || wr.error() != cxx::Error::fork_poisoned) {
                ::_exit(45);
            }
            auto sr = loop.shutdown();
            if (sr.has_value() || sr.error() != cxx::Error::fork_poisoned) {
                ::_exit(46);
            }
            (void)srv->close();
            (void)cli->close();
            (void)listener->close();
            ::_exit(0);
        }
        int status = 0;
        NET_TEST_CHECK(::waitpid(pid, &status, 0) == pid);
        NET_TEST_CHECK(WIFEXITED(status) && WEXITSTATUS(status) == 0);
    }
#endif

    NET_TEST_CHECK(srv->close().has_value());
    NET_TEST_CHECK(cli->close().has_value());
    NET_TEST_CHECK(listener->close().has_value());
#if SLUICE_NET_TEST_INTERPOSE
    const uint64_t before_loop_sd = g_getpid_calls.load(std::memory_order_relaxed);
#endif
    NET_TEST_CHECK(loop.shutdown().has_value());
#if SLUICE_NET_TEST_INTERPOSE
    const uint64_t after_loop_sd = g_getpid_calls.load(std::memory_order_relaxed);
    // Cold lifecycle NetLoop::shutdown() verifies PID via Reactor::is_fork_poisoned_cold().
    NET_TEST_CHECK(after_loop_sd > before_loop_sd);

    // Simulate raw SYS_fork / clone(2) PID mismatch without pthread_atfork generation bump:
    // NetLoop::shutdown() must still detect fork poisoning and fail closed without closing fds.
    {
        const pid_t pid = ::fork();
        NET_TEST_CHECK(pid >= 0);
        if (pid == 0) {
            NetLoop child_loop;
            if (!child_loop.init().has_value()) {
                ::_exit(51);
            }
            const pid_t real_pid = g_real_getpid();
            g_override_pid.store(real_pid + 1, std::memory_order_release);
            if (child_loop.is_fork_poisoned()) {
                ::_exit(52);
            }
            if (!child_loop.reactor().is_fork_poisoned_cold()) {
                ::_exit(53);
            }
            auto sd_res = child_loop.shutdown();
            g_override_pid.store(0, std::memory_order_release);
            if (sd_res.has_value() || sd_res.error() != cxx::Error::fork_poisoned) {
                ::_exit(54);
            }
            ::_exit(0);
        }
        int status = 0;
        NET_TEST_CHECK(::waitpid(pid, &status, 0) == pid);
        NET_TEST_CHECK(WIFEXITED(status) && WEXITSTATUS(status) == 0);
    }
#endif

    // Cold lifecycle Reactor::shutdown() check verifies PID via ForkGuardApi::current_pid().
#if SLUICE_NET_TEST_INTERPOSE
    {
        Reactor r;
        NET_TEST_CHECK(r.init().has_value());
        const uint64_t before_sd = g_getpid_calls.load(std::memory_order_relaxed);
        NET_TEST_CHECK(r.shutdown().has_value());
        const uint64_t after_sd = g_getpid_calls.load(std::memory_order_relaxed);
        NET_TEST_CHECK(after_sd > before_sd);
    }
#endif
}

} // namespace

int main() {
#if SLUICE_NET_TEST_INTERPOSE
    test_reg_failure_latches_before_first_init();
#endif
    test_hot_path_zero_getpid_and_post_fork();
    std::printf("test_net_fork_guard_no_getpid PASS\n");
    return 0;
}
