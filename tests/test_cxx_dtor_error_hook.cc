#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>

namespace sluice {
namespace cxx {
enum class Error : int32_t;
} // namespace cxx
} // namespace sluice

void test_custom_dtor_hook_record(const char* handle_name, ::sluice::cxx::Error err) noexcept;

#define SLUICE_CXX_ON_DTOR_ERROR(handle_name, err) \
    test_custom_dtor_hook_record((handle_name), (err))

#include <sluice/cxx.hpp>

#if !defined(_WIN32) && (defined(__unix__) || defined(__APPLE__))
#  include <csignal>
#  include <sys/resource.h>
#  include <sys/wait.h>
#  include <unistd.h>
static int g_hook_pipe_fd = -1;
#endif

void test_custom_dtor_hook_record(const char* handle_name, ::sluice::cxx::Error err) noexcept {
#if !defined(_WIN32) && (defined(__unix__) || defined(__APPLE__))
    if (g_hook_pipe_fd >= 0) {
        char buf[128];
        const int n = std::snprintf(
            buf, sizeof(buf), "HOOK:%s:%d\n",
            handle_name != nullptr ? handle_name : "(null)",
            static_cast<int>(::sluice::cxx::to_raw(err)));
        if (n > 0) {
            const ssize_t wr = ::write(g_hook_pipe_fd, buf, static_cast<std::size_t>(n));
            (void)wr;
        }
    }
#else
    (void)handle_name;
    (void)err;
#endif
    // Intentionally return to prove fatal_dtor_error STILL forces std::abort().
}

#define HOOK_CHECK(cond)                                                         \
    do {                                                                         \
        if (!(cond)) {                                                           \
            std::fprintf(stderr, "HOOK CHECK FAILED at %s:%d: %s\n", __FILE__,   \
                         __LINE__, #cond);                                       \
            std::abort();                                                        \
        }                                                                        \
    } while (0)

int main() {
#if !defined(_WIN32) && (defined(__unix__) || defined(__APPLE__))
    using namespace sluice::cxx;

    // Case 1: ByteGate::~ByteGate() while Lease is still held -> invokes hook + MUST abort
    {
        int fds[2]{-1, -1};
        HOOK_CHECK(::pipe(fds) == 0);
        const pid_t pid = ::fork();
        HOOK_CHECK(pid >= 0);
        if (pid == 0) {
            ::close(fds[0]);
            struct rlimit rl{0, 0};
            ::setrlimit(RLIMIT_CORE, &rl);
            g_hook_pipe_fd = fds[1];

            auto eng_r = Engine::create(EngineConfig{});
            if (!eng_r) _exit(2);
            auto gate_r = ByteGate::create(*eng_r, 512, 128, true);
            if (!gate_r) _exit(3);
            auto lease_r = gate_r->acquire_sync(LaneClass::fast, 64);
            if (!lease_r) _exit(4);
            {
                ByteGate dying_gate = std::move(*gate_r);
                // dying_gate destroyed while lease_r is active -> Error::busy -> hook + abort!
            }
            // Must NEVER reach here even though hook returned!
            _exit(99);
        }
        ::close(fds[1]);
        char buf[256]{};
        const ssize_t rd = ::read(fds[0], buf, sizeof(buf) - 1u);
        ::close(fds[0]);
        int st = 0;
        HOOK_CHECK(::waitpid(pid, &st, 0) == pid);
        HOOK_CHECK(rd > 0);
        buf[rd] = '\0';
        HOOK_CHECK(std::strstr(buf, "HOOK:ByteGate:-3") != nullptr);
        HOOK_CHECK(WIFSIGNALED(st) && WTERMSIG(st) == SIGABRT);
    }

    // Case 2: ByteGate::operator= while Lease is still held -> invokes hook + MUST abort
    {
        int fds[2]{-1, -1};
        HOOK_CHECK(::pipe(fds) == 0);
        const pid_t pid = ::fork();
        HOOK_CHECK(pid >= 0);
        if (pid == 0) {
            ::close(fds[0]);
            struct rlimit rl{0, 0};
            ::setrlimit(RLIMIT_CORE, &rl);
            g_hook_pipe_fd = fds[1];

            auto eng_r = Engine::create(EngineConfig{});
            if (!eng_r) _exit(2);
            auto g1_r = ByteGate::create(*eng_r, 512, 128, true);
            auto g2_r = ByteGate::create(*eng_r, 512, 128, true);
            if (!g1_r || !g2_r) _exit(3);
            auto lease_r = g1_r->acquire_sync(LaneClass::fast, 64);
            if (!lease_r) _exit(4);
            *g1_r = std::move(*g2_r);
            _exit(99);
        }
        ::close(fds[1]);
        char buf[256]{};
        const ssize_t rd = ::read(fds[0], buf, sizeof(buf) - 1u);
        ::close(fds[0]);
        int st = 0;
        HOOK_CHECK(::waitpid(pid, &st, 0) == pid);
        HOOK_CHECK(rd > 0);
        buf[rd] = '\0';
        HOOK_CHECK(std::strstr(buf, "HOOK:ByteGate::operator=:-3") != nullptr);
        HOOK_CHECK(WIFSIGNALED(st) && WTERMSIG(st) == SIGABRT);
    }

    // Case 3: ValueSlot<int>::~ValueSlot() while in-flight -> invokes hook + MUST abort
    {
        int fds[2]{-1, -1};
        HOOK_CHECK(::pipe(fds) == 0);
        const pid_t pid = ::fork();
        HOOK_CHECK(pid >= 0);
        if (pid == 0) {
            ::close(fds[0]);
            struct rlimit rl{0, 0};
            ::setrlimit(RLIMIT_CORE, &rl);
            g_hook_pipe_fd = fds[1];

            auto eng_r = Engine::create(EngineConfig{});
            if (!eng_r) _exit(2);
            auto sink_fn = [](uint32_t, int&) noexcept -> Status { return Status::ok(); };
            auto comm_r = ValueOrderedCommitter<int>::create(*eng_r, 2u, 2u, sink_fn);
            if (!comm_r) _exit(3);
            {
                ValueSlot<int> dying_slot;
                // Submit ordinal 1 without ordinal 0 so dying_slot remains kInFlight at scope exit.
                if (!comm_r->submit_in_place(dying_slot, 1u, 42).has_value()) _exit(4);
            }
            _exit(99);
        }
        ::close(fds[1]);
        char buf[256]{};
        const ssize_t rd = ::read(fds[0], buf, sizeof(buf) - 1u);
        ::close(fds[0]);
        int st = 0;
        HOOK_CHECK(::waitpid(pid, &st, 0) == pid);
        HOOK_CHECK(rd > 0);
        buf[rd] = '\0';
        HOOK_CHECK(std::strstr(buf, "HOOK:ValueSlot:-3") != nullptr);
        HOOK_CHECK(WIFSIGNALED(st) && WTERMSIG(st) == SIGABRT);
    }

    // Case 4: PermitGuard::~PermitGuard() with stale/already-released token -> invokes hook + MUST abort
    {
        int fds[2]{-1, -1};
        HOOK_CHECK(::pipe(fds) == 0);
        const pid_t pid = ::fork();
        HOOK_CHECK(pid >= 0);
        if (pid == 0) {
            ::close(fds[0]);
            struct rlimit rl{0, 0};
            ::setrlimit(RLIMIT_CORE, &rl);
            g_hook_pipe_fd = fds[1];

            auto eng_r = Engine::create(EngineConfig{});
            if (!eng_r) _exit(2);
            LaneConfig lcfg{};
            lcfg.capacity_k = 1u;
            auto lane_r = TokenResourceLane::create_ex(*eng_r, lcfg);
            if (!lane_r) _exit(3);
            auto raw_p = lane_r->try_acquire_permit_raw(LaneClass::fast);
            if (!raw_p) _exit(4);
            if (!lane_r->release_permit_raw(raw_p->token)) _exit(5);
            {
                // Adopt an already-released stale permit token; destructor release fails with INVALID_ARG (-1).
                PermitGuard stale_guard = PermitGuard::from_native(lane_r->native_handle(), *raw_p);
                (void)stale_guard;
            }
            _exit(99);
        }
        ::close(fds[1]);
        char buf[256]{};
        const ssize_t rd = ::read(fds[0], buf, sizeof(buf) - 1u);
        ::close(fds[0]);
        int st = 0;
        HOOK_CHECK(::waitpid(pid, &st, 0) == pid);
        HOOK_CHECK(rd > 0);
        buf[rd] = '\0';
        HOOK_CHECK(std::strstr(buf, "HOOK:PermitGuard:-1") != nullptr);
        HOOK_CHECK(WIFSIGNALED(st) && WTERMSIG(st) == SIGABRT);
    }
    std::printf("test_cxx_dtor_error_hook passed\n");
    return 0;
#else
    std::printf("[SKIP] test_cxx_dtor_error_hook: POSIX fork/SIGABRT death test skipped on non-POSIX host\n");
    return 0;
#endif
}
