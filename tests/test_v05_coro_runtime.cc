#if defined(SLUICE_TEST_ALIGNED_DSO_PROBE)
// Integ-F4 (I-04): Separate test-only DSO translation unit (no SLUICE_1.x ABI impact) that
// issues posix_memalign / aligned_alloc / free from inside a shared library so the main test
// executable can independently verify cross-DSO ELF PLT interposition on Linux.
#include <cstddef>
#include <cstdlib>

#if defined(_WIN32)
#  define SLUICE_TEST_DSO_EXPORT __declspec(dllexport)
#elif defined(__GNUC__) || defined(__clang__)
#  define SLUICE_TEST_DSO_EXPORT __attribute__((visibility("default")))
#else
#  define SLUICE_TEST_DSO_EXPORT
#endif

extern "C" {

SLUICE_TEST_DSO_EXPORT void* sluice_test_dso_posix_memalign(std::size_t alignment,
                                                            std::size_t size) noexcept {
#if defined(__linux__) || defined(__APPLE__) || defined(__unix__)
    void* p = nullptr;
    if (::posix_memalign(&p, alignment, size) != 0) {
        return nullptr;
    }
    return p;
#else
    (void)alignment;
    (void)size;
    return nullptr;
#endif
}

SLUICE_TEST_DSO_EXPORT void* sluice_test_dso_aligned_alloc(std::size_t alignment,
                                                           std::size_t size) noexcept {
#if defined(__linux__)
    return std::aligned_alloc(alignment, size);
#else
    (void)alignment;
    (void)size;
    return nullptr;
#endif
}

SLUICE_TEST_DSO_EXPORT void sluice_test_dso_free(void* p) noexcept {
    std::free(p);
}

} // extern "C"

#else // !SLUICE_TEST_ALIGNED_DSO_PROBE

// C++20 default-heap enabled runtime tests:
// - Default heap 64B alignment (B10-R2-01)
// - Cross-DSO zero-alloc positive + isolated slot-expansion neg + anti-HALO neg (B11-R2-01)
// - StopTokenBridge (Mock + conditional std::stop_token) (M01)
// - External standard <coroutine> promise transparency (M02)
// - POSIX posix_spawn() death test with poll/non-blocking watchdog for in-flight destruction (N01)

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <thread>

#if defined(__unix__) || defined(__APPLE__)
#  include <fcntl.h>
#  include <poll.h>
#  include <spawn.h>
#  include <sys/wait.h>
#  include <unistd.h>
extern char** environ;
#endif

static std::atomic<int> g_dtor_err_hits{0};
static std::atomic<int> g_dtor_err_code{0};

#define SLUICE_CXX_ON_DTOR_ERROR(handle_name, err)                                      \
    do {                                                                                \
        g_dtor_err_hits.fetch_add(1, std::memory_order_relaxed);                        \
        g_dtor_err_code.store(static_cast<int>(err), std::memory_order_relaxed);        \
        std::fprintf(stderr, "SLUICE_FATAL_DTOR:%s:%d\n",                               \
                     (handle_name), static_cast<int>(err));                             \
        std::fflush(stderr);                                                            \
    } while (0)

#include <sluice/cxx/coro.hpp>

#if defined(__cpp_lib_jthread) && (__cpp_lib_jthread >= 201911L)
#  include <stop_token>
#  define SLUICE_TEST_HAS_STD_STOP_TOKEN 1
#else
#  define SLUICE_TEST_HAS_STD_STOP_TOKEN 0
#endif

extern "C" {
uint64_t sluice_test_malloc_calls() noexcept;
uint64_t sluice_test_free_calls() noexcept;
uint64_t sluice_test_posix_memalign_calls() noexcept;
uint64_t sluice_test_aligned_alloc_calls() noexcept;
int sluice_test_alloc_interpose_active() noexcept;
#if defined(SLUICE_TEST_HAS_ALIGNED_DSO_PROBE) && SLUICE_TEST_HAS_ALIGNED_DSO_PROBE
void* sluice_test_dso_posix_memalign(std::size_t alignment, std::size_t size) noexcept;
void* sluice_test_dso_aligned_alloc(std::size_t alignment, std::size_t size) noexcept;
void sluice_test_dso_free(void* p) noexcept;
#endif
}

using namespace sluice::cxx;
using namespace sluice::cxx::coro;

#define CHECK(cond)                                                               \
    do {                                                                          \
        if (!(cond)) {                                                            \
            std::fprintf(stderr, "CHECK FAILED %s:%d: %s\n",                      \
                         __FILE__, __LINE__, #cond);                              \
            std::abort();                                                         \
        }                                                                         \
    } while (0)

namespace {

struct alignas(64) Align64 {
    uint64_t x = 0u;
    uint64_t y = 0u;
};

struct PermitSlot {
    uint32_t id = 0u;
    explicit PermitSlot(uint32_t pid) noexcept : id(pid) {}
};

// 1. Default heap 64B alignment positive control (B10-R2-01)
static ExpectedTask<Align64, Error> align64_heap_coro(Engine& eng, Align64 param) {
    Align64 local{param.x + 1u, param.y + 2u};
    CHECK((reinterpret_cast<std::uintptr_t>(&param) % 64u) == 0u);
    CHECK((reinterpret_cast<std::uintptr_t>(&local) % 64u) == 0u);
    Status st = co_await coro::schedule_on(eng);
    co_await coro::unwrap(std::move(st));
    CHECK((reinterpret_cast<std::uintptr_t>(&local) % 64u) == 0u);
    co_return Align64{local.x + 5u, local.y + 6u};
}

// 2. Pooled coroutine for zero-alloc measurement
using HotPool = CoroFramePool<2048u, 16u>;

static StatusTask hot_path_coro(std::allocator_arg_t,
                                HotPool&,
                                Engine& eng,
                                ByteGate& gate,
                                CoroCqDispatcher& disp,
                                CancelToken cancel,
                                GroupRef grp,
                                uint32_t ord) {
    auto l_res = co_await coro::acquire(gate, LaneClass::fast, 64, disp, OpAttrs{}, cancel, ord, grp);
    Lease l = co_await coro::unwrap(std::move(l_res));
    Status sched_st = co_await coro::schedule_on(eng, Priority::p1_compute, LaneClass::fast, cancel);
    co_await coro::unwrap(std::move(sched_st));
    Status shrink_st = l.shrink(32);
    co_await coro::unwrap(std::move(shrink_st));
    co_return Status::ok();
}

// 3. Anti-HALO default heap coroutine factory (must never be elided)
#if defined(__GNUC__) || defined(__clang__)
__attribute__((noinline))
#elif defined(_MSC_VER)
__declspec(noinline)
#endif
static ExpectedTask<int, Error> make_escaped_heap_coro(int v) {
    co_return v + 1;
}

static void* volatile g_escape_sink = nullptr;

// 4. Mock StopToken / StopCallback for StopTokenBridge (M01)
struct MockStopSource {
    void (*cb)(void*) = nullptr;
    void* ctx = nullptr;
    bool stopped = false;

    void request_stop() noexcept {
        stopped = true;
        if (cb != nullptr) {
            cb(ctx);
        }
    }
};

struct MockStopToken {
    MockStopSource* src = nullptr;
};

template <typename F>
struct MockStopCallback {
    MockStopToken tok;
    F fn;
    MockStopCallback(MockStopToken t, F f) noexcept : tok(t), fn(std::move(f)) {
        if (tok.src != nullptr) {
            if (tok.src->stopped) {
                fn();
            } else {
                tok.src->ctx = this;
                tok.src->cb = [](void* p) { static_cast<MockStopCallback*>(p)->fn(); };
            }
        }
    }
    ~MockStopCallback() noexcept {
        if (tok.src != nullptr && tok.src->ctx == this) {
            tok.src->cb = nullptr;
            tok.src->ctx = nullptr;
        }
    }
};

// 5. External non-intercepting standard C++20 coroutine promise (M02 + Integ-F2)
struct ExternalTask {
    struct promise_type {
        std::atomic<int> done{0};
        int result = 0;

        struct FinalAwaiter {
            bool await_ready() noexcept { return false; }
            void await_suspend(std::coroutine_handle<promise_type> h) noexcept {
                // Integ-F2: Coroutine is now suspended at final_suspend. Release-store done as
                // the very last access to the coroutine frame so the waiting thread cannot
                // destroy the frame before the worker finishes suspending.
                h.promise().done.store(1, std::memory_order_release);
            }
            void await_resume() noexcept {}
        };

        ExternalTask get_return_object() noexcept {
            return ExternalTask{std::coroutine_handle<promise_type>::from_promise(*this)};
        }
        std::suspend_always initial_suspend() noexcept { return {}; }
        FinalAwaiter final_suspend() noexcept { return {}; }
        void return_value(int v) noexcept { result = v; }
        void unhandled_exception() noexcept { std::abort(); }
    };

    std::coroutine_handle<promise_type> h;
    ~ExternalTask() {
        if (h) {
            h.destroy();
        }
    }
};

// Integ-F2: Short worker-thread final-resume probe (last resume happens on an Engine worker).
static ExternalTask external_coro_worker_finish(Engine& eng) {
    auto s = co_await coro::schedule_on(eng);
    CHECK(s.has_value());
    co_return 5678;
}

static ExternalTask external_coro_all_five(Engine& eng,
                                           ByteGate& gate,
                                           TypedTokenResourceLane<PermitSlot>& tlane,
                                           ResourceLane& rlane,
                                           TaskGroup& grp,
                                           OrderedCommitter& comm,
                                           CoroCqDispatcher& disp) {
    auto l = co_await coro::acquire(gate, LaneClass::fast, 64, EngineScheduler(eng));
    CHECK(l.has_value());
    auto s = co_await coro::schedule_on(eng);
    CHECK(s.has_value());
    auto p = co_await coro::acquire_permit(tlane, disp, LaneClass::fast);
    CHECK(p.has_value());
    auto r = co_await coro::run_on_lane(
        rlane,
        LaneClass::fast,
        [](uint32_t, void*) noexcept -> Status { return Status::ok(); },
        disp);
    CHECK(r.has_value() && r->leaf_ok());
    CHECK(grp.seal().has_value());
    auto gd = co_await coro::wait_drained(grp, disp);
    CHECK(gd.has_value());
    int art = 1;
    CHECK(comm.submit(0u, &art).has_value());
    auto cd = co_await coro::wait_done(comm, disp);
    CHECK(cd.has_value());
    co_return 1234;
}

#if (defined(__unix__) || defined(__APPLE__)) && !defined(__SANITIZE_THREAD__)
// Integ-F1: Non-blocking poll() + waitpid(WNOHANG) child probe helper sharing a single
// deadline established immediately after posix_spawn() so a child holding stderr open can
// never bypass the watchdog timeout.
struct ChildProbeResult {
    bool        timed_out = false;
    int         wait_status = 0;
    std::string stderr_output;
};

static ChildProbeResult run_isolated_child_probe(const char* exe_path,
                                                 const char* flag_arg,
                                                 std::chrono::milliseconds timeout) {
    int pipefd[2] = {-1, -1};
    CHECK(::pipe(pipefd) == 0);

    const int cur_fl = ::fcntl(pipefd[0], F_GETFL, 0);
    CHECK(cur_fl >= 0);
    CHECK(::fcntl(pipefd[0], F_SETFL, cur_fl | O_NONBLOCK) == 0);

    posix_spawn_file_actions_t actions;
    CHECK(::posix_spawn_file_actions_init(&actions) == 0);
    CHECK(::posix_spawn_file_actions_addclose(&actions, pipefd[0]) == 0);
    CHECK(::posix_spawn_file_actions_adddup2(&actions, pipefd[1], STDERR_FILENO) == 0);
    CHECK(::posix_spawn_file_actions_addclose(&actions, pipefd[1]) == 0);

    std::string arg_copy(flag_arg);
    std::string exe_copy(exe_path);
    char* child_argv[3] = {exe_copy.data(), arg_copy.data(), nullptr};
    pid_t pid = -1;
    const int spawn_rc = ::posix_spawn(&pid, exe_path, &actions, nullptr, child_argv, environ);
    (void)::posix_spawn_file_actions_destroy(&actions);
    (void)::close(pipefd[1]);
    CHECK(spawn_rc == 0 && pid > 0);

    const auto deadline = std::chrono::steady_clock::now() + timeout;
    ChildProbeResult out{};
    bool pipe_eof = false;
    bool child_reaped = false;

    auto drain_pipe = [&]() {
        char buf[256];
        while (!pipe_eof) {
            const ssize_t n = ::read(pipefd[0], buf, sizeof(buf));
            if (n > 0) {
                out.stderr_output.append(buf, static_cast<std::size_t>(n));
            } else if (n == 0) {
                pipe_eof = true;
            } else if (errno == EINTR) {
                continue;
            } else if (errno == EAGAIN || errno == EWOULDBLOCK) {
                break;
            } else {
                pipe_eof = true;
            }
        }
    };

    while (!(child_reaped && pipe_eof)) {
        drain_pipe();

        if (!child_reaped) {
            for (;;) {
                const pid_t wr = ::waitpid(pid, &out.wait_status, WNOHANG);
                if (wr == pid) {
                    child_reaped = true;
                    break;
                }
                if (wr == 0) {
                    break;
                }
                if (errno == EINTR) {
                    continue;
                }
                CHECK(false && "waitpid(WNOHANG) failed unexpectedly");
            }
        }

        if (child_reaped && pipe_eof) {
            break;
        }

        const auto now = std::chrono::steady_clock::now();
        if (now >= deadline) {
            out.timed_out = true;
            if (!child_reaped) {
                (void)::kill(pid, SIGKILL);
                for (;;) {
                    const pid_t wr = ::waitpid(pid, &out.wait_status, 0);
                    if (wr == pid) {
                        child_reaped = true;
                        break;
                    }
                    if (wr < 0 && errno == EINTR) {
                        continue;
                    }
                    CHECK(false && "waitpid(0) after SIGKILL failed");
                }
            }
            drain_pipe();
            break;
        }

        const auto rem_ms = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - now).count();
        const int wait_ms = static_cast<int>(std::clamp<int64_t>(rem_ms, 1, 20));
        if (!pipe_eof) {
            struct pollfd pfd{};
            pfd.fd = pipefd[0];
            pfd.events = POLLIN;
            const int prc = ::poll(&pfd, 1, wait_ms);
            (void)prc; // EINTR / timeout / POLLHUP all handled by next loop iteration
        } else {
            std::this_thread::sleep_for(std::chrono::milliseconds(std::min<int>(wait_ms, 5)));
        }
    }

    (void)::close(pipefd[0]);
    return out;
}
#endif

} // namespace

int main(int argc, char** argv) {
    // I-05: Isolated child probe modes spawned via posix_spawn (zero threads, clean exec).
    if (argc >= 2 && std::strcmp(argv[1], "--child-n01-dtor") == 0) {
        HotPool child_pool;
        auto t = [](std::allocator_arg_t, HotPool&) -> StatusTask {
            co_await std::suspend_always{};
            co_return Status::ok();
        }(std::allocator_arg, child_pool);
        {
            auto aw = std::move(t).operator co_await();
            auto h = aw.await_suspend(std::noop_coroutine());
            h.resume(); // Suspends while lifecycle == kCoroRunning -> fatal_dtor_error("TaskAwaiter", busy)
        }
        return 0;
    }
#if (defined(__unix__) || defined(__APPLE__)) && !defined(__SANITIZE_THREAD__)
    if (argc >= 2 && std::strcmp(argv[1], "--child-n01-hang-stderr") == 0) {
        // Integ-F1 watchdog negative control: write marker, keep stderr open, never exit.
        std::fprintf(stderr, "HANG_MARKER\n");
        std::fflush(stderr);
        for (;;) {
            (void)::pause();
        }
    }
#endif

    auto eng_r = Engine::create({.compute_threads = 2});
    CHECK(eng_r.has_value());
    Engine eng = std::move(*eng_r);

    auto gate_r = ByteGate::create_ex(eng, {.total_bytes = 512, .prealloc_lease_slots = 32});
    CHECK(gate_r.has_value());
    ByteGate gate = std::move(*gate_r);

    CoroCqDispatcher disp;
    CHECK(disp.init().has_value());

    // 1. Default heap 64B alignment positive control
    {
        auto r = coro::sync_wait(eng, align64_heap_coro(eng, Align64{10u, 20u}));
        CHECK(r.has_value() && r->x == 16u && r->y == 28u);
    }

    // 2. Two-tier cross-DSO zero-alloc positive + isolated negative controls (B11-R2-01)
    if (sluice_test_alloc_interpose_active()) {
        HotPool pool;
        auto grp_r = TaskGroup::create(eng, LaneClass::fast);
        CHECK(grp_r.has_value());
        TaskGroup grp = std::move(*grp_r);

        // Warmup TLS (ActiveCancelScope::tls_head()) on main thread & cancel_table_ on gate
        {
            CancelSource warm_cs;
            CancelCallbackNode warm_node;
            CHECK(warm_node.try_register(
                warm_cs.token(), [](void*) noexcept {}, nullptr));
            (void)warm_cs.request_cancel();
            warm_node.unregister();
        }
        for (int w = 0; w < 8; ++w) {
            CancelSource cs;
            CHECK(coro::sync_wait(
                      eng,
                      hot_path_coro(std::allocator_arg, pool, eng, gate, disp, cs.token(), grp.ref(), 0u),
                      disp)
                      .has_value());
        }

        // Positive control: 0 malloc / 0 free across DSO in measurement window
        const uint64_t m0 = sluice_test_malloc_calls();
        const uint64_t f0 = sluice_test_free_calls();
        for (int i = 0; i < 64; ++i) {
            CancelSource cs;
            CHECK(coro::sync_wait(
                      eng,
                      hot_path_coro(std::allocator_arg, pool, eng, gate, disp, cs.token(), grp.ref(), 0u),
                      disp)
                      .has_value());
        }
        const uint64_t dm = sluice_test_malloc_calls() - m0;
        const uint64_t df = sluice_test_free_calls() - f0;
        std::printf("[zero-alloc positive] delta_malloc=%llu delta_free=%llu\n",
                    static_cast<unsigned long long>(dm),
                    static_cast<unsigned long long>(df));
        CHECK(dm == 0u && df == 0u);
        CHECK(grp.seal().has_value());
        CHECK(grp.wait_sync().has_value());

        // Negative control A (isolated variable): ungrouped, TLS warm, full byte budget, ONLY prealloc_lease_slots=1
        {
            auto small_gate_r = ByteGate::create_ex(
                eng, {.total_bytes = 512, .prealloc_lease_slots = 1});
            CHECK(small_gate_r.has_value());
            ByteGate small_gate = std::move(*small_gate_r);

            auto l1 = small_gate.try_acquire(LaneClass::fast, 64);
            CHECK(l1.has_value());

            const uint64_t nm0 = sluice_test_malloc_calls();
            // Slow-path acquire of 2nd concurrent lease > prealloc_lease_slots(1) grows L0 lease table!
            auto slow_acq = [](std::allocator_arg_t, HotPool&, ByteGate& g, Engine& e) -> StatusTask {
                auto l2_res = co_await coro::acquire(
                    g, LaneClass::fast, 64, EngineScheduler(e), OpAttrs{}, CancelToken{}, 0u, GroupRef{}, false);
                Lease l2 = co_await coro::unwrap(std::move(l2_res));
                CHECK(l2.valid());
                co_return Status::ok();
            };
            CHECK(coro::sync_wait(eng, slow_acq(std::allocator_arg, pool, small_gate, eng)).has_value());
            const uint64_t ndm = sluice_test_malloc_calls() - nm0;
            std::printf("[neg-ctrl A slot-grow] delta_malloc=%llu\n",
                        static_cast<unsigned long long>(ndm));
            CHECK(ndm > 0u);
        }

        // Negative control B (anti-HALO default heap coroutine frame)
        {
            const uint64_t hm0 = sluice_test_malloc_calls();
            const uint64_t hf0 = sluice_test_free_calls();
            {
                auto t = make_escaped_heap_coro(41);
                g_escape_sink = &t;
                auto res = coro::sync_wait(std::move(t));
                CHECK(res.has_value() && *res == 42);
            }
            const uint64_t hdm = sluice_test_malloc_calls() - hm0;
            const uint64_t hdf = sluice_test_free_calls() - hf0;
            std::printf("[neg-ctrl B anti-HALO] delta_malloc=%llu delta_free=%llu\n",
                        static_cast<unsigned long long>(hdm),
                        static_cast<unsigned long long>(hdf));
            CHECK(hdm > 0u && hdf > 0u);
        }

        // I-04 + Integ-F4: Honestly separate exe-side aligned allocation probes from cross-DSO
        // shared-library aligned allocation probes (via test-only sluice_test_aligned_dso_probe).
        // Note: neg-ctrl A above already verifies libsluice.so's own internal malloc() is
        // intercepted across DSO; this section additionally verifies posix_memalign and
        // aligned_alloc interposition from BOTH the executable AND a separate DSO.
#if defined(__linux__)
        {
            // (a) Executable-side aligned allocation probes
            const uint64_t pm0 = sluice_test_posix_memalign_calls();
            void* p_pm = nullptr;
            CHECK(::posix_memalign(&p_pm, 64u, 128u) == 0 && p_pm != nullptr);
            const uint64_t pm1 = sluice_test_posix_memalign_calls();
            std::free(p_pm);
            CHECK(pm1 > pm0);

            const uint64_t aa0 = sluice_test_aligned_alloc_calls();
            void* volatile p_aa = std::aligned_alloc(64u, 128u);
            CHECK(p_aa != nullptr);
            const uint64_t aa1 = sluice_test_aligned_alloc_calls();
            std::free(p_aa);
            CHECK(aa1 > aa0);
        }
#  if defined(SLUICE_TEST_HAS_ALIGNED_DSO_PROBE) && SLUICE_TEST_HAS_ALIGNED_DSO_PROBE
        {
            // (b) Cross-DSO aligned allocation probes (invoked inside sluice_test_aligned_dso_probe)
            const uint64_t dso_pm0 = sluice_test_posix_memalign_calls();
            const uint64_t dso_f0 = sluice_test_free_calls();
            void* dso_p_pm = sluice_test_dso_posix_memalign(64u, 128u);
            CHECK(dso_p_pm != nullptr);
            const uint64_t dso_pm1 = sluice_test_posix_memalign_calls();
            sluice_test_dso_free(dso_p_pm);
            const uint64_t dso_f1 = sluice_test_free_calls();
            CHECK(dso_pm1 > dso_pm0 && dso_f1 > dso_f0);

            const uint64_t dso_aa0 = sluice_test_aligned_alloc_calls();
            const uint64_t dso_f2 = sluice_test_free_calls();
            void* dso_p_aa = sluice_test_dso_aligned_alloc(64u, 128u);
            CHECK(dso_p_aa != nullptr);
            const uint64_t dso_aa1 = sluice_test_aligned_alloc_calls();
            sluice_test_dso_free(dso_p_aa);
            const uint64_t dso_f3 = sluice_test_free_calls();
            CHECK(dso_aa1 > dso_aa0 && dso_f3 > dso_f2);
        }
#  endif
#elif defined(SLUICE_TEST_HAS_ALIGNED_DSO_PROBE) && SLUICE_TEST_HAS_ALIGNED_DSO_PROBE
        {
            // Non-Linux UNIX (e.g. macOS): verify cross-DSO posix_memalign + free are intercepted
            // by the malloc_zone interposer (Linux-specific aligned_alloc counter runs on Linux CI).
            const uint64_t dso_m0 = sluice_test_malloc_calls();
            const uint64_t dso_f0 = sluice_test_free_calls();
            void* dso_p = sluice_test_dso_posix_memalign(64u, 128u);
            CHECK(dso_p != nullptr);
            const uint64_t dso_m1 = sluice_test_malloc_calls();
            sluice_test_dso_free(dso_p);
            const uint64_t dso_f1 = sluice_test_free_calls();
            CHECK(dso_m1 > dso_m0 && dso_f1 > dso_f0);
        }
#endif
    } else {
        if (std::getenv("SLUICE_REQUIRE_ALLOC_INTERPOSE") != nullptr) {
            std::fprintf(stderr, "SLUICE_REQUIRE_ALLOC_INTERPOSE is set but interposer is inactive!\n");
            std::abort();
        }
        std::printf("[zero-alloc] interposer inactive (sanitizer/non-interposed build), skipping malloc deltas\n");
    }

    // 3. StopTokenBridge (Mock always-on + conditional std::stop_token)
    {
        MockStopSource ms;
        auto bridge = coro::make_stop_token_bridge<MockStopCallback>(MockStopToken{&ms}, Error::timeout);
        CHECK(!bridge.token().is_cancelled());
        ms.request_stop();
        CHECK(bridge.token().is_cancelled());
        CHECK(bridge.token().reason() == Error::timeout);
    }
#if SLUICE_TEST_HAS_STD_STOP_TOKEN
    {
        std::stop_source ss;
        auto bridge = coro::make_stop_token_bridge<std::stop_callback>(ss.get_token(), Error::cancelled);
        CHECK(!bridge.token().is_cancelled());
        (void)ss.request_stop();
        CHECK(bridge.token().is_cancelled());
        CHECK(bridge.token().reason() == Error::cancelled);
    }
#endif

    // 4. External standard <coroutine> transparency across all 5 awaiters
    {
        auto lane_ops = LaneOps::for_permit_with_id<PermitSlot>();
        LaneConfig lcfg{};
        lcfg.capacity_k = 2u;
        auto tlane_r = TypedTokenResourceLane<PermitSlot>::create_ex(eng, lcfg, lane_ops);
        CHECK(tlane_r.has_value());
        TypedTokenResourceLane<PermitSlot> tlane = std::move(*tlane_r);

        auto rlane_r = ResourceLane::create(eng, 2u, 1u);
        CHECK(rlane_r.has_value());
        ResourceLane rlane = std::move(*rlane_r);

        auto grp_r = TaskGroup::create(eng, LaneClass::fast);
        CHECK(grp_r.has_value());
        TaskGroup grp = std::move(*grp_r);

        auto comm_r = OrderedCommitter::create(
            eng,
            1u,
            1u,
            [](uint32_t, void*, void*) noexcept -> slc_err_t { return SLC_OK; },
            nullptr,
            nullptr);
        CHECK(comm_r.has_value());
        OrderedCommitter comm = std::move(*comm_r);

        ExternalTask ext = external_coro_all_five(eng, gate, tlane, rlane, grp, comm, disp);
        ext.h.resume();
        while (ext.h.promise().done.load(std::memory_order_acquire) == 0) {
            (void)disp.drain_once();
            std::this_thread::yield();
        }
        CHECK(ext.h.promise().result == 1234);
        CHECK(comm.close().has_value());

        // Integ-F2: Cross-thread final_suspend -> destroy handoff (final resume on Engine worker)
        for (int i = 0; i < 64; ++i) {
            ExternalTask wext = external_coro_worker_finish(eng);
            wext.h.resume();
            while (wext.h.promise().done.load(std::memory_order_acquire) == 0) {
                std::this_thread::yield();
            }
            CHECK(wext.h.promise().result == 5678);
        }
    }

    // 5. I-05 + Integ-F1: posix_spawn isolated child death test with shared poll/non-blocking watchdog
    // Verifies BOTH SIGABRT termination AND SLUICE_FATAL_DTOR:TaskAwaiter:<Error::busy> marker on stderr,
    // plus a negative control proving a child that holds stderr open is killed promptly at deadline.
#if (defined(__unix__) || defined(__APPLE__)) && !defined(__SANITIZE_THREAD__)
    {
        const ChildProbeResult res = run_isolated_child_probe(
            argv[0], "--child-n01-dtor", std::chrono::seconds(5));
        CHECK(!res.timed_out);
        CHECK(WIFSIGNALED(res.wait_status) && WTERMSIG(res.wait_status) == SIGABRT);
        const std::string expected_marker =
            std::string("SLUICE_FATAL_DTOR:TaskAwaiter:") + std::to_string(static_cast<int>(Error::busy));
        CHECK(res.stderr_output.find(expected_marker) != std::string::npos);

        // Watchdog negative control: child prints marker, keeps stderr open, and never exits.
        const auto t0 = std::chrono::steady_clock::now();
        const ChildProbeResult hang_res = run_isolated_child_probe(
            argv[0], "--child-n01-hang-stderr", std::chrono::milliseconds(250));
        const auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                                    std::chrono::steady_clock::now() - t0)
                                    .count();
        CHECK(hang_res.timed_out);
        CHECK(WIFSIGNALED(hang_res.wait_status) && WTERMSIG(hang_res.wait_status) == SIGKILL);
        CHECK(hang_res.stderr_output.find("HANG_MARKER") != std::string::npos);
        CHECK(elapsed_ms < 2500);
    }
#endif

    CHECK(disp.shutdown().has_value());
    std::printf("test_v05_coro_runtime passed\n");
    return 0;
}

#endif // !SLUICE_TEST_ALIGNED_DSO_PROBE
