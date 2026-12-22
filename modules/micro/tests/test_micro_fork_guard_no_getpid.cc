#if !defined(_GNU_SOURCE)
#  define _GNU_SOURCE
#endif

#include <sluice/cxx/engine.hpp>
#include <sluice/cxx/gate.hpp>
#include <sluice/micro.hpp>

#include <atomic>
#include <cerrno>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <utility>

#if defined(__unix__) || defined(__APPLE__)
#  include <pthread.h>
#  include <sys/wait.h>
#  include <unistd.h>
#  define SLUICE_MICRO_TEST_HAS_POSIX 1
#else
#  define SLUICE_MICRO_TEST_HAS_POSIX 0
#endif

#if defined(__SANITIZE_THREAD__)
#  define SLUICE_MICRO_TEST_TSAN 1
#elif defined(__has_feature)
#  if __has_feature(thread_sanitizer)
#    define SLUICE_MICRO_TEST_TSAN 1
#  else
#    define SLUICE_MICRO_TEST_TSAN 0
#  endif
#else
#  define SLUICE_MICRO_TEST_TSAN 0
#endif

#if defined(__linux__) && defined(__GLIBC__) && !defined(__SANITIZE_ADDRESS__) && !SLUICE_MICRO_TEST_TSAN
#  if defined(__has_feature)
#    if !__has_feature(address_sanitizer)
#      define SLUICE_MICRO_TEST_INTERPOSE 1
#    else
#      define SLUICE_MICRO_TEST_INTERPOSE 0
#    endif
#  else
#    define SLUICE_MICRO_TEST_INTERPOSE 1
#  endif
#else
#  define SLUICE_MICRO_TEST_INTERPOSE 0
#endif

#if SLUICE_MICRO_TEST_INTERPOSE
#  include <dlfcn.h>

namespace {

using GetpidFn = pid_t (*)(void);
using RegisterAtforkFn = int (*)(void (*)(void), void (*)(void), void (*)(void), void*);
using PthreadOnceFn = int (*)(pthread_once_t*, void (*)(void));

std::atomic<uint64_t> g_getpid_calls{0u};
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
#endif // SLUICE_MICRO_TEST_INTERPOSE

#define REQ(cond)                                                               \
    do {                                                                        \
        if (!(cond)) {                                                          \
            std::fprintf(stderr, "FAIL at %s:%d: %s\n", __FILE__, __LINE__, #cond); \
            std::abort();                                                       \
        }                                                                       \
    } while (0)

using namespace sluice;
using namespace sluice::micro;

namespace {

#if SLUICE_MICRO_TEST_INTERPOSE
void test_reg_failure_latches_before_first_init() {
    // Subtest A: ::pthread_atfork failure latches kForkRegFailedBit and fails closed.
    {
        const pid_t pid = ::fork();
        REQ(pid >= 0);
        if (pid == 0) {
            g_fail_pthread_atfork.store(1, std::memory_order_release);
            MicroPoolConfig pcfg{};
            pcfg.worker_count = 1u;
            auto p1 = MicroPool::create(pcfg);
            g_fail_pthread_atfork.store(0, std::memory_order_release);
            if (p1.has_value() || p1.error() != cxx::Error::internal) {
                ::_exit(21);
            }
            // Subsequent call must remain latched fail-closed even after fault clears.
            auto p2 = MicroPool::create(pcfg);
            if (p2.has_value() || p2.error() != cxx::Error::internal) {
                ::_exit(22);
            }
            ::_exit(0);
        }
        int status = 0;
        REQ(::waitpid(pid, &status, 0) == pid);
        REQ(WIFEXITED(status) && WEXITSTATUS(status) == 0);
    }

    // Subtest B: ::pthread_once failure latches kForkRegFailedBit and fails closed.
    {
        const pid_t pid = ::fork();
        REQ(pid >= 0);
        if (pid == 0) {
            g_fail_pthread_once.store(1, std::memory_order_release);
            MicroPoolConfig pcfg{};
            pcfg.worker_count = 1u;
            auto p1 = MicroPool::create(pcfg);
            g_fail_pthread_once.store(0, std::memory_order_release);
            if (p1.has_value() || p1.error() != cxx::Error::internal) {
                ::_exit(31);
            }
            // Subsequent call must remain latched fail-closed even after fault clears.
            auto p2 = MicroPool::create(pcfg);
            if (p2.has_value() || p2.error() != cxx::Error::internal) {
                ::_exit(32);
            }
            ::_exit(0);
        }
        int status = 0;
        REQ(::waitpid(pid, &status, 0) == pid);
        REQ(WIFEXITED(status) && WEXITSTATUS(status) == 0);
    }
}
#endif

void test_hot_path_zero_getpid_and_post_fork() {
#if SLUICE_MICRO_TEST_INTERPOSE
    const uint64_t before_create = g_getpid_calls.load(std::memory_order_relaxed);
#endif

    MicroPoolConfig pcfg{};
    pcfg.worker_count = 2u;
    auto pool_res = MicroPool::create(pcfg);
    REQ(pool_res.has_value());
    MicroPool pool = std::move(*pool_res);

    cxx::EngineConfig ecfg{};
    ecfg.compute_threads = 1u;
    auto eng_res = cxx::Engine::create(ecfg);
    REQ(eng_res.has_value());
    auto gate_res = cxx::ByteGate::create(*eng_res, 1024 * 1024, 256 * 1024, false);
    REQ(gate_res.has_value());
    auto cache_res = ShardedByteCache::create(gate_res->ref());
    REQ(cache_res.has_value());
    ShardedByteCache cache = std::move(*cache_res);

#if SLUICE_MICRO_TEST_INTERPOSE
    const uint64_t after_create = g_getpid_calls.load(std::memory_order_relaxed);
    // Cold lifecycle create() still captures PID via micro_current_pid().
    REQ(after_create > before_create);
#endif

    // Warm up the current thread's cache shard so steady-state acquires hit local fast path.
    {
        auto warm = cache.try_acquire(cxx::LaneClass::fast, 256);
        REQ(warm.has_value());
    }

#if SLUICE_MICRO_TEST_INTERPOSE
    const uint64_t hot_before = g_getpid_calls.load(std::memory_order_relaxed);
#endif

    // Exercise MicroPool and ShardedByteCache hot paths.
    auto latch_fn = [](void* raw) noexcept {
        static_cast<MicroLatch*>(raw)->count_down();
    };
    for (int i = 0; i < 200; ++i) {
        MicroLatch l1(1u);
        REQ(pool.try_post(MicroTask{latch_fn, &l1}).has_value());
        REQ(pool.wait_helping(l1).has_value());

        MicroTask batch[4]{};
        MicroLatch l2(4u);
        for (int j = 0; j < 4; ++j) {
            batch[j] = MicroTask{latch_fn, &l2};
        }
        auto posted = pool.try_post_batch(cxx::Span<const MicroTask>(batch, 4u));
        REQ(posted.has_value() && *posted == 4u);
        REQ(pool.wait_helping(l2).has_value());

        MicroTaskNode node{};
        MicroLatch l3(1u);
        node.fn = latch_fn;
        node.ctx = &l3;
        REQ(pool.post_node(node).has_value());
        REQ(pool.wait_helping(l3).has_value());

        {
            auto lease = cache.try_acquire(cxx::LaneClass::fast, 256);
            REQ(lease.has_value());
        }
    }

#if SLUICE_MICRO_TEST_INTERPOSE
    const uint64_t hot_after = g_getpid_calls.load(std::memory_order_relaxed);
    REQ(hot_after == hot_before);
#endif

#if SLUICE_MICRO_TEST_HAS_POSIX && !SLUICE_MICRO_TEST_TSAN
    // Verify post-fork() child enforces cxx::Error::fork_poisoned on all inherited handles.
    {
        auto held = cache.try_acquire(cxx::LaneClass::fast, 256);
        REQ(held.has_value());

        const pid_t pid = ::fork();
        REQ(pid >= 0);
        if (pid == 0) {
            auto pe = pool.try_post(MicroTask{[](void*) noexcept {}, nullptr});
            if (pe.has_value() || pe.error() != cxx::Error::fork_poisoned) {
                ::_exit(41);
            }
            MicroTask batch[2]{{[](void*) noexcept {}, nullptr}, {[](void*) noexcept {}, nullptr}};
            auto pb = pool.try_post_batch(cxx::Span<const MicroTask>(batch, 2u));
            if (pb.has_value() || pb.error() != cxx::Error::fork_poisoned) {
                ::_exit(42);
            }
            auto ca = cache.try_acquire(cxx::LaneClass::fast, 256);
            if (ca.has_value() || ca.error() != cxx::Error::fork_poisoned) {
                ::_exit(43);
            }
            // Destruction of inherited lease in forked child must be a safe fail-closed no-op.
            {
                MicroLease drop_in_child = std::move(*held);
                (void)drop_in_child;
            }
            auto cc = cache.close();
            if (cc.has_value() || cc.error() != cxx::Error::fork_poisoned) {
                ::_exit(44);
            }
            auto pc = pool.close();
            if (pc.has_value() || pc.error() != cxx::Error::fork_poisoned) {
                ::_exit(45);
            }
            ::_exit(0);
        }
        int status = 0;
        REQ(::waitpid(pid, &status, 0) == pid);
        REQ(WIFEXITED(status) && WEXITSTATUS(status) == 0);
    }
#endif

#if SLUICE_MICRO_TEST_INTERPOSE
    const uint64_t before_close = g_getpid_calls.load(std::memory_order_relaxed);
#endif
    REQ(cache.close().has_value());
    REQ(pool.close().has_value());
#if SLUICE_MICRO_TEST_INTERPOSE
    const uint64_t after_close = g_getpid_calls.load(std::memory_order_relaxed);
    // Cold lifecycle close() still verifies PID via micro_current_pid().
    REQ(after_close > before_close);
#endif
}

} // namespace

int main() {
#if SLUICE_MICRO_TEST_INTERPOSE
    test_reg_failure_latches_before_first_init();
#endif
    test_hot_path_zero_getpid_and_post_fork();
    std::printf("PASS: test_micro_fork_guard_no_getpid\n");
    return 0;
}
