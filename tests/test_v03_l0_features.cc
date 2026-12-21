#include <sluice/sluice.hpp>

#include "core/latency_hist.h"
#include "core/platform_thread.h"

#include <atomic>
#include <cerrno>
#include <chrono>
#include <climits>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <mutex>
#include <new>
#include <thread>
#include <vector>

#if defined(_WIN32)
#  ifndef WIN32_LEAN_AND_MEAN
#    define WIN32_LEAN_AND_MEAN
#  endif
#  ifndef NOMINMAX
#    define NOMINMAX
#  endif
#  include <windows.h>
#else
#  include <fcntl.h>
#  include <poll.h>
#  include <sys/wait.h>
#  include <unistd.h>
#endif

#if defined(_WIN32)
#  define SLUICE_TEST_HOOK_EXPORT __declspec(dllexport)
#else
#  define SLUICE_TEST_HOOK_EXPORT
#endif

#if !defined(__SANITIZE_ADDRESS__) && !defined(__SANITIZE_THREAD__)
#  if defined(__has_feature)
#    if !__has_feature(address_sanitizer) && !__has_feature(thread_sanitizer)
#      define SLUICE_TEST_COUNT_NEW 1
#    endif
#  else
#    define SLUICE_TEST_COUNT_NEW 1
#  endif
#endif

#if defined(SLUICE_TEST_COUNT_NEW)
#  if defined(__linux__) || defined(__APPLE__)
#    define SLUICE_TEST_COUNT_MALLOC 1
#  endif
#  if defined(_MSC_VER)
#    define SLUICE_TEST_NOINLINE __declspec(noinline)
#  else
#    define SLUICE_TEST_NOINLINE __attribute__((noinline))
#  endif
extern "C" uint64_t sluice_test_malloc_calls() noexcept;
extern "C" uint64_t sluice_test_free_calls() noexcept;

namespace {
std::atomic<uint64_t> g_new_calls{0};
} // namespace

SLUICE_TEST_NOINLINE void* operator new(std::size_t sz) {
    g_new_calls.fetch_add(1, std::memory_order_relaxed);
    void* p = std::malloc(sz == 0 ? 1u : sz);
    if (!p) {
        std::abort();
    }
    return p;
}

SLUICE_TEST_NOINLINE void* operator new[](std::size_t sz) {
    g_new_calls.fetch_add(1, std::memory_order_relaxed);
    void* p = std::malloc(sz == 0 ? 1u : sz);
    if (!p) {
        std::abort();
    }
    return p;
}

SLUICE_TEST_NOINLINE void* operator new(std::size_t sz, const std::nothrow_t&) noexcept {
    g_new_calls.fetch_add(1, std::memory_order_relaxed);
    return std::malloc(sz == 0 ? 1u : sz);
}

SLUICE_TEST_NOINLINE void* operator new[](std::size_t sz, const std::nothrow_t&) noexcept {
    g_new_calls.fetch_add(1, std::memory_order_relaxed);
    return std::malloc(sz == 0 ? 1u : sz);
}

SLUICE_TEST_NOINLINE void operator delete(void* p) noexcept { std::free(p); }
SLUICE_TEST_NOINLINE void operator delete[](void* p) noexcept { std::free(p); }
SLUICE_TEST_NOINLINE void operator delete(void* p, std::size_t) noexcept { std::free(p); }
SLUICE_TEST_NOINLINE void operator delete[](void* p, std::size_t) noexcept { std::free(p); }
SLUICE_TEST_NOINLINE void operator delete(void* p, const std::nothrow_t&) noexcept { std::free(p); }
SLUICE_TEST_NOINLINE void operator delete[](void* p, const std::nothrow_t&) noexcept { std::free(p); }
#endif

#define SLC_CHECK(cond)                                                          \
    do {                                                                         \
        if (!(cond)) {                                                           \
            std::fprintf(stderr, "CHECK FAILED at %s:%d: %s\n", __FILE__,        \
                         __LINE__, #cond);                                       \
            std::abort();                                                        \
        }                                                                        \
    } while (0)

#if defined(SLUICE_ENABLE_TEST_HOOKS)
namespace {
std::atomic<uint64_t> g_ms_clock_calls{0};
std::atomic<uint64_t> g_ns_clock_calls{0};
std::atomic<bool> g_use_virtual_clock{false};
std::atomic<uint64_t> g_virtual_now_ms{1000};

std::mutex g_cq_mid_mu;
std::condition_variable g_cq_mid_cv;
std::atomic<bool> g_cq_mid_arm{false};
bool g_cq_mid_entered = false;
bool g_cq_mid_release = false;

void arm_cq_push_mid_pause() {
    std::lock_guard<std::mutex> lk(g_cq_mid_mu);
    g_cq_mid_entered = false;
    g_cq_mid_release = false;
    g_cq_mid_arm.store(true, std::memory_order_release);
}

void wait_cq_push_mid_entered() {
    std::unique_lock<std::mutex> lk(g_cq_mid_mu);
    g_cq_mid_cv.wait(lk, [] { return g_cq_mid_entered; });
}

void release_cq_push_mid() {
    {
        std::lock_guard<std::mutex> lk(g_cq_mid_mu);
        g_cq_mid_release = true;
    }
    g_cq_mid_cv.notify_all();
}

std::mutex g_cq_stub_mu;
std::condition_variable g_cq_stub_cv;
std::atomic<bool> g_cq_stub_arm{false};
bool g_cq_stub_entered = false;
bool g_cq_stub_release = false;

void arm_cq_before_push_stub_pause() {
    std::lock_guard<std::mutex> lk(g_cq_stub_mu);
    g_cq_stub_entered = false;
    g_cq_stub_release = false;
    g_cq_stub_arm.store(true, std::memory_order_release);
}

void wait_cq_before_push_stub_entered() {
    std::unique_lock<std::mutex> lk(g_cq_stub_mu);
    g_cq_stub_cv.wait(lk, [] { return g_cq_stub_entered; });
}

void release_cq_before_push_stub() {
    {
        std::lock_guard<std::mutex> lk(g_cq_stub_mu);
        g_cq_stub_release = true;
    }
    g_cq_stub_cv.notify_all();
}

struct PauseGate {
    std::mutex mu;
    std::condition_variable cv;
    std::atomic<bool> armed{false};
    bool entered = false;
    bool released = false;

    void arm() {
        std::lock_guard<std::mutex> lk(mu);
        entered = false;
        released = false;
        armed.store(true, std::memory_order_release);
    }
    void disarm() {
        armed.store(false, std::memory_order_release);
        release();
    }
    void wait_entered() {
        std::unique_lock<std::mutex> lk(mu);
        cv.wait(lk, [&] { return entered; });
    }
    void release() {
        {
            std::lock_guard<std::mutex> lk(mu);
            released = true;
        }
        cv.notify_all();
    }
    void hit_once() {
        bool expected = true;
        if (armed.compare_exchange_strong(expected, false, std::memory_order_acq_rel)) {
            std::unique_lock<std::mutex> lk(mu);
            entered = true;
            cv.notify_all();
            cv.wait(lk, [&] { return released; });
        }
    }
};

PauseGate g_timer_fire_pause;
std::atomic<void*> g_timer_fire_filter{nullptr};
std::atomic<uint64_t> g_timer_upsert_calls{0};
std::atomic<void*> g_timer_upsert_gate_target{nullptr};
std::atomic<void*> g_timer_upsert_lane_target{nullptr};
std::atomic<uint64_t> g_timer_upsert_gate_calls{0};
std::atomic<uint64_t> g_timer_upsert_lane_calls{0};
uint64_t g_timer_upsert_gate_dls[128]{};
uint64_t g_timer_upsert_lane_dls[128]{};
std::atomic<bool> g_timer_cancel_sync_wait_entered{false};

PauseGate g_op_unlinked_pause;
std::atomic<uint64_t> g_op_unlinked_tag{0};

PauseGate g_committer_before_post_pause;
std::atomic<bool> g_committer_wait_entered{false};

std::atomic<bool> g_group_destroy_wait_entered{false};
std::atomic<bool> g_fail_registry_grow{false};

PauseGate g_cancel_after_pin_pause;
std::atomic<void*> g_cancel_after_pin_op{nullptr};
} // namespace

extern "C" SLUICE_TEST_HOOK_EXPORT uint64_t sluice_test_monotonic_now_ms(uint64_t real_now_ms) {
    g_ms_clock_calls.fetch_add(1, std::memory_order_relaxed);
    if (g_use_virtual_clock.load(std::memory_order_acquire)) {
        return g_virtual_now_ms.load(std::memory_order_acquire);
    }
    return real_now_ms;
}

extern "C" SLUICE_TEST_HOOK_EXPORT uint64_t sluice_test_monotonic_now_ns(uint64_t real_now_ns) {
    g_ns_clock_calls.fetch_add(1, std::memory_order_relaxed);
    if (g_use_virtual_clock.load(std::memory_order_acquire)) {
        return g_virtual_now_ms.load(std::memory_order_acquire) * UINT64_C(1000000);
    }
    return real_now_ns;
}

extern "C" SLUICE_TEST_HOOK_EXPORT void sluice_test_on_cq_push_mid(void) {
    bool expected = true;
    if (g_cq_mid_arm.compare_exchange_strong(expected, false, std::memory_order_acq_rel)) {
        std::unique_lock<std::mutex> lk(g_cq_mid_mu);
        g_cq_mid_entered = true;
        g_cq_mid_cv.notify_all();
        g_cq_mid_cv.wait(lk, [] { return g_cq_mid_release; });
    }
}

extern "C" SLUICE_TEST_HOOK_EXPORT void sluice_test_on_cq_before_push_stub(void) {
    bool expected = true;
    if (g_cq_stub_arm.compare_exchange_strong(expected, false, std::memory_order_acq_rel)) {
        std::unique_lock<std::mutex> lk(g_cq_stub_mu);
        g_cq_stub_entered = true;
        g_cq_stub_cv.notify_all();
        g_cq_stub_cv.wait(lk, [] { return g_cq_stub_release; });
    }
}

extern "C" SLUICE_TEST_HOOK_EXPORT void sluice_test_on_timer_before_target_fire(void* target) {
    void* filter = g_timer_fire_filter.load(std::memory_order_acquire);
    if (filter == nullptr || filter == target) {
        g_timer_fire_pause.hit_once();
    }
}

extern "C" SLUICE_TEST_HOOK_EXPORT void sluice_test_on_timer_cancel_sync_wait(void*) {
    g_timer_cancel_sync_wait_entered.store(true, std::memory_order_release);
}

extern "C" SLUICE_TEST_HOOK_EXPORT void sluice_test_on_timer_upsert(void* target, uint64_t deadline_abs_ms) {
    g_timer_upsert_calls.fetch_add(1, std::memory_order_relaxed);
    if (target != nullptr && target == g_timer_upsert_gate_target.load(std::memory_order_acquire)) {
        const uint64_t idx = g_timer_upsert_gate_calls.fetch_add(1, std::memory_order_relaxed);
        if (idx < 128u) {
            g_timer_upsert_gate_dls[idx] = deadline_abs_ms;
        }
    }
    if (target != nullptr && target == g_timer_upsert_lane_target.load(std::memory_order_acquire)) {
        const uint64_t idx = g_timer_upsert_lane_calls.fetch_add(1, std::memory_order_relaxed);
        if (idx < 128u) {
            g_timer_upsert_lane_dls[idx] = deadline_abs_ms;
        }
    }
}

extern "C" SLUICE_TEST_HOOK_EXPORT void sluice_test_on_op_unlinked_before_cq_enqueue(uint64_t user_tag) {
    uint64_t want = g_op_unlinked_tag.load(std::memory_order_acquire);
    if (want != 0u && want == user_tag) {
        g_op_unlinked_pause.hit_once();
    }
}

extern "C" SLUICE_TEST_HOOK_EXPORT void sluice_test_on_committer_before_post(void) {
    g_committer_before_post_pause.hit_once();
}

extern "C" SLUICE_TEST_HOOK_EXPORT void sluice_test_on_committer_wait_enter(void) {
    g_committer_wait_entered.store(true, std::memory_order_release);
}

extern "C" SLUICE_TEST_HOOK_EXPORT void sluice_test_on_group_destroy_wait_enter(void) {
    g_group_destroy_wait_entered.store(true, std::memory_order_release);
}

extern "C" SLUICE_TEST_HOOK_EXPORT bool sluice_test_should_fail_registry_grow(void) {
    return g_fail_registry_grow.load(std::memory_order_acquire);
}

extern "C" SLUICE_TEST_HOOK_EXPORT void sluice_test_on_cancel_after_pin(void* op) {
    void* want = g_cancel_after_pin_op.load(std::memory_order_acquire);
    if (want != nullptr && want == op) {
        g_cancel_after_pin_pause.hit_once();
    }
}
#endif

namespace {

slc_engine_t make_engine(uint32_t threads = 2u) {
    slc_engine_options_t opts{};
    SLC_CHECK(slc_engine_options_init(&opts, sizeof(opts)) == SLC_OK);
    opts.compute_threads = threads;
    slc_engine_t eng = nullptr;
    SLC_CHECK(slc_engine_create(&opts, &eng) == SLC_OK);
    SLC_CHECK(eng != nullptr);
    return eng;
}

slc_gate_t make_gate_ex(slc_engine_t eng, int64_t total_bytes, int64_t fast_reserve,
                        uint32_t max_waiters_total = 0u, uint32_t max_waiters_slow = 0u,
                        int64_t max_queued_bytes = 0, uint32_t deadline_mode = SLC_DEADLINE_MODE_LAZY,
                        uint32_t flags = 0u) {
    slc_gate_options_t opts{};
    SLC_CHECK(slc_gate_options_init(&opts, sizeof(opts)) == SLC_OK);
    opts.total_bytes = total_bytes;
    opts.fast_reserve_bytes = fast_reserve;
    opts.clamp_oversized = 1u;
    opts.max_waiters_total = max_waiters_total;
    opts.max_waiters_slow = max_waiters_slow;
    opts.max_queued_bytes = max_queued_bytes;
    opts.deadline_mode = deadline_mode;
    opts.flags = flags;
    slc_gate_t gate = nullptr;
    SLC_CHECK(slc_gate_create_ex(eng, &opts, &gate) == SLC_OK);
    SLC_CHECK(gate != nullptr);
    return gate;
}

slc_lane_t make_lane_ex(slc_engine_t eng, uint32_t cap_k, uint32_t fast_reserve_k = 0u,
                        uint32_t max_waiters_total = 0u, uint32_t max_waiters_slow = 0u,
                        uint32_t deadline_mode = SLC_DEADLINE_MODE_LAZY, uint32_t flags = 0u) {
    slc_lane_options_t opts{};
    SLC_CHECK(slc_lane_options_init(&opts, sizeof(opts)) == SLC_OK);
    opts.capacity_k = cap_k;
    opts.fast_reserve_k = fast_reserve_k;
    opts.max_waiters_total = max_waiters_total;
    opts.max_waiters_slow = max_waiters_slow;
    opts.deadline_mode = deadline_mode;
    opts.flags = flags;
    slc_lane_t lane = nullptr;
    SLC_CHECK(slc_lane_create_ex(eng, &opts, &lane) == SLC_OK);
    SLC_CHECK(lane != nullptr);
    return lane;
}

/* --------------------------------------------------------------------------
 * 10. M8: Standalone CQ fork poison (run FIRST before any Engine threads exist)
 * -------------------------------------------------------------------------- */
#if !defined(_WIN32)
void test_m8_standalone_cq_fork_poison() {
    slc_cq_t cq = nullptr;
    SLC_CHECK(slc_cq_create(nullptr, &cq) == SLC_OK);
    slc_cq_node_t pre_node{}, post_node{};
    SLC_CHECK(slc_cq_node_init(&pre_node, sizeof(pre_node)) == SLC_OK);
    SLC_CHECK(slc_cq_node_init(&post_node, sizeof(post_node)) == SLC_OK);
    /* Pre-post an event before fork so child drain()==0 actually proves poison check */
    SLC_CHECK(slc_cq_post(cq, &pre_node, nullptr, 41u, SLC_OK) == SLC_OK);

    pid_t pid = ::fork();
    SLC_CHECK(pid >= 0);
    if (pid == 0) {
        /* Child process: never created any Engine, only inherited standalone CQ */
        slc_cq_event_t ev{};
        uint32_t fl = 0u;
        if (slc_cq_post(cq, &post_node, nullptr, 1u, SLC_OK) != SLC_ERR_FORK_POISONED) {
            _exit(11);
        }
        if (slc_cq_drain(cq, &ev, 1u, &fl) != 0u) {
            _exit(12);
        }
        if (slc_cq_close(cq) != SLC_ERR_FORK_POISONED) {
            _exit(13);
        }
        if (slc_cq_destroy(cq) != SLC_ERR_FORK_POISONED) {
            _exit(14);
        }
        _exit(0);
    }

    int status = 0;
    SLC_CHECK(::waitpid(pid, &status, 0) == pid);
    SLC_CHECK(WIFEXITED(status) && WEXITSTATUS(status) == 0);

    /* Parent CQ remains fully functional and still holds pre_node */
    SLC_CHECK(slc_cq_post(cq, &post_node, nullptr, 42u, SLC_OK) == SLC_OK);
    slc_cq_event_t evs[4]{};
    uint32_t fl = 0u;
    SLC_CHECK(slc_cq_drain(cq, evs, 4u, &fl) == 2u);
    SLC_CHECK(evs[0].user_tag == 41u && evs[1].user_tag == 42u);
    SLC_CHECK(slc_cq_close(cq) == SLC_OK);
    SLC_CHECK(slc_cq_destroy(cq) == SLC_OK);

    /* R8-M1 + R6-M3: Explicit slc_committer_destroy() firing armed COMMITTER_DONE CQ wake_fn
     * that forks, AND Step 1 dispatch_op_batch() with two user callbacks where the first forks.
     * Run here while process is single-threaded (no Engine worker threads spawned yet? Wait:
     * make_engine spawns 1 worker, so fork in wake_fn/cb is POSIX-safe only for immediate _exit). */
    {
        struct ForkWakeCtx {
            pid_t child_pid = -1;
            bool in_child = false;
        } wctx;
        auto fork_wake = [](void* raw) noexcept {
            auto* c = static_cast<ForkWakeCtx*>(raw);
            pid_t p = ::fork();
            if (p == 0) {
                c->in_child = true;
            } else {
                c->child_pid = p;
            }
        };
        slc_engine_t eng = make_engine(1u);
        slc_cq_options_t cq_opts{};
        SLC_CHECK(slc_cq_options_init(&cq_opts, sizeof(cq_opts)) == SLC_OK);
        cq_opts.wake_fn = fork_wake;
        cq_opts.wake_ctx = &wctx;
        slc_cq_t cq2 = nullptr;
        SLC_CHECK(slc_cq_create(&cq_opts, &cq2) == SLC_OK);

        auto sink = [](uint32_t, void*, void*) noexcept -> slc_err_t { return SLC_OK; };
        slc_committer_t comm = nullptr;
        SLC_CHECK(slc_committer_create(eng, 2u, 2u, sink, nullptr, nullptr, &comm) == SLC_OK);
        slc_cq_node_t done_node{};
        SLC_CHECK(slc_cq_node_init(&done_node, sizeof(done_node)) == SLC_OK);
        SLC_CHECK(slc_committer_notify_on_done(comm, cq2, &done_node, nullptr, 8101u) == SLC_OK);

        /* Explicit committer destroy fires COMMITTER_DONE -> fork_wake -> child must unwind
         * immediately with SLC_ERR_FORK_POISONED without touching registry_mu_ or deleting comm! */
        slc_err_t drc = slc_committer_destroy(comm);
        if (wctx.in_child) {
            _exit(drc == SLC_ERR_FORK_POISONED ? 0 : 21);
        }
        SLC_CHECK(drc == SLC_OK);
        SLC_CHECK(wctx.child_pid > 0);
        int st = 0;
        SLC_CHECK(::waitpid(wctx.child_pid, &st, 0) == wctx.child_pid);
        SLC_CHECK(WIFEXITED(st) && WEXITSTATUS(st) == 0);

        slc_cq_event_t ev{};
        uint32_t ev_fl = 0u;
        SLC_CHECK(slc_cq_drain(cq2, &ev, 1u, &ev_fl) == 1u);
        SLC_CHECK(ev.kind == SLC_CQ_EVENT_COMMITTER_DONE && ev.user_tag == 8101u);
        SLC_CHECK(slc_cq_close(cq2) == SLC_OK);
        SLC_CHECK(slc_cq_destroy(cq2) == SLC_OK);
        SLC_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
    }

    {
        /* R6-M3: Two queued async callbacks in one batch; first forks -> child must unwind
         * immediately with SLC_ERR_FORK_POISONED and MUST NOT invoke second callback! */
        struct BatchForkCtx {
            pid_t child_pid = -1;
            bool in_child = false;
            int cb2_calls = 0;
        } bctx;
        slc_engine_t eng = make_engine(1u);
        slc_gate_t gate = make_gate_ex(eng, 100, 0);
        slc_lease_token_t held = 0u;
        SLC_CHECK(slc_gate_acquire_sync(gate, nullptr, 0u, SLC_LANE_FAST, 100, &held) == SLC_OK);

        slc_op_storage_t st1{}, st2{};
        slc_lease_token_t l1 = 0u, l2 = 0u;
        slc_op_t op1 = nullptr, op2 = nullptr;
        auto cb1 = [](void* raw, slc_err_t, slc_lease_token_t) noexcept {
            auto* c = static_cast<BatchForkCtx*>(raw);
            pid_t p = ::fork();
            if (p == 0) {
                c->in_child = true;
            } else {
                c->child_pid = p;
            }
        };
        auto cb2 = [](void* raw, slc_err_t, slc_lease_token_t) noexcept {
            auto* c = static_cast<BatchForkCtx*>(raw);
            c->cb2_calls += 1;
        };
        SLC_CHECK(slc_gate_acquire_async(gate, nullptr, 0u, SLC_LANE_FAST, 50,
                                         &st1, cb1, &bctx, &l1, &op1) == SLC_PENDING);
        SLC_CHECK(slc_gate_acquire_async(gate, nullptr, 1u, SLC_LANE_FAST, 50,
                                         &st2, cb2, &bctx, &l2, &op2) == SLC_PENDING);

        slc_err_t crc = slc_engine_request_close(eng);
        if (bctx.in_child) {
            _exit((crc == SLC_ERR_FORK_POISONED && bctx.cb2_calls == 0) ? 0 : 22);
        }
        SLC_CHECK(crc == SLC_OK);
        SLC_CHECK(bctx.cb2_calls == 1);
        SLC_CHECK(bctx.child_pid > 0);
        int st = 0;
        SLC_CHECK(::waitpid(bctx.child_pid, &st, 0) == bctx.child_pid);
        SLC_CHECK(WIFEXITED(st) && WEXITSTATUS(st) == 0);

        SLC_CHECK(slc_gate_release(gate, held) == SLC_OK);
        SLC_CHECK(slc_gate_destroy(gate) == SLC_OK);
        SLC_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
    }
}

void test_r10_fork_poison_regressions() {
    /* 1. BLOCK-2: Fast-path ResourceLane leaf_fn fork() -> child returns SLC_ERR_FORK_POISONED */
    {
        struct FastForkCtx {
            pid_t child_pid = -1;
            bool in_child = false;
        } ctx;
        slc_engine_t eng = make_engine(1u);
        slc_lane_t lane = make_lane_ex(eng, 1u, 0u);
        auto leaf = [](uint32_t, void*, void* raw) noexcept -> slc_err_t {
            auto* c = static_cast<FastForkCtx*>(raw);
            pid_t p = ::fork();
            if (p == 0) {
                c->in_child = true;
            } else {
                c->child_pid = p;
            }
            return SLC_OK;
        };
        slc_err_t leaf_rc = SLC_ERR_INTERNAL;
        slc_err_t rc = slc_lane_run_sync(lane, nullptr, 0u, SLC_LANE_FAST, leaf, &ctx, &leaf_rc);
        if (ctx.in_child) {
            _exit(rc == SLC_ERR_FORK_POISONED ? 0 : 31);
        }
        SLC_CHECK(rc == SLC_OK);
        SLC_CHECK(leaf_rc == SLC_OK);
        SLC_CHECK(ctx.child_pid > 0);
        int st = 0;
        SLC_CHECK(::waitpid(ctx.child_pid, &st, 0) == ctx.child_pid);
        SLC_CHECK(WIFEXITED(st) && WEXITSTATUS(st) == 0);
        SLC_CHECK(slc_lane_destroy(lane) == SLC_OK);
        SLC_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
    }

    /* 2. BLOCK-2 + R8-M1: Slow-path run_sync leaf_fn fork() */
    {
        struct SlowLeafForkCtx {
            slc_lane_t lane = nullptr;
            std::atomic<bool> holder_ready{false};
            pid_t child_pid = -1;
            bool in_child = false;
        } ctx;
        slc_engine_t eng = make_engine(1u);
        slc_lane_t lane = make_lane_ex(eng, 1u, 0u);
        ctx.lane = lane;

        auto holder_leaf = [](uint32_t, void*, void* raw) noexcept -> slc_err_t {
            auto* c = static_cast<SlowLeafForkCtx*>(raw);
            c->holder_ready.store(true, std::memory_order_release);
            for (;;) {
                slc_lane_stats_t ls{};
                ls.struct_size = static_cast<uint32_t>(sizeof(ls));
                ls.abi_version = SLC_LANE_STATS_ABI_VERSION;
                SLC_CHECK(slc_lane_get_stats(c->lane, &ls) == SLC_OK);
                if (ls.queued_fast >= 1u) {
                    break;
                }
                std::this_thread::yield();
            }
            return SLC_OK;
        };
        auto waiter_leaf = [](uint32_t, void*, void* raw) noexcept -> slc_err_t {
            auto* c = static_cast<SlowLeafForkCtx*>(raw);
            pid_t p = ::fork();
            if (p == 0) {
                c->in_child = true;
            } else {
                c->child_pid = p;
            }
            return SLC_OK;
        };

        std::thread holder([&]() {
            slc_err_t hrc = SLC_ERR_INTERNAL;
            SLC_CHECK(slc_lane_run_sync(lane, nullptr, 0u, SLC_LANE_FAST, holder_leaf, &ctx, &hrc) == SLC_OK);
            SLC_CHECK(hrc == SLC_OK);
        });
        while (!ctx.holder_ready.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
        slc_err_t wleaf_rc = SLC_ERR_INTERNAL;
        slc_err_t rc = slc_lane_run_sync(lane, nullptr, 1u, SLC_LANE_FAST, waiter_leaf, &ctx, &wleaf_rc);
        if (ctx.in_child) {
            _exit(rc == SLC_ERR_FORK_POISONED ? 0 : 32);
        }
        holder.join();
        SLC_CHECK(rc == SLC_OK);
        SLC_CHECK(wleaf_rc == SLC_OK);
        SLC_CHECK(ctx.child_pid > 0);
        int st = 0;
        SLC_CHECK(::waitpid(ctx.child_pid, &st, 0) == ctx.child_pid);
        SLC_CHECK(WIFEXITED(st) && WEXITSTATUS(st) == 0);
        SLC_CHECK(slc_lane_destroy(lane) == SLC_OK);
        SLC_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
    }

    /* 3. BLOCK-2 + R8-M1: Slow-path run_sync release_permit_and_dispatch -> CQ wake_fn fork() */
    {
        struct ReleaseWakeForkCtx {
            slc_lane_t lane = nullptr;
            slc_cq_t cq = nullptr;
            slc_op_storage_t async_st{};
            slc_op_t async_op = nullptr;
            std::atomic<bool> holder_ready{false};
            pid_t child_pid = -1;
            bool in_child = false;
        } ctx;
        slc_engine_t eng = make_engine(1u);
        slc_lane_t lane = make_lane_ex(eng, 1u, 0u);
        ctx.lane = lane;

        slc_cq_options_t cq_opts{};
        SLC_CHECK(slc_cq_options_init(&cq_opts, sizeof(cq_opts)) == SLC_OK);
        cq_opts.wake_fn = [](void* raw) noexcept {
            auto* c = static_cast<ReleaseWakeForkCtx*>(raw);
            pid_t p = ::fork();
            if (p == 0) {
                c->in_child = true;
            } else {
                c->child_pid = p;
            }
        };
        cq_opts.wake_ctx = &ctx;
        SLC_CHECK(slc_cq_create(&cq_opts, &ctx.cq) == SLC_OK);

        auto holder_leaf = [](uint32_t, void*, void* raw) noexcept -> slc_err_t {
            auto* c = static_cast<ReleaseWakeForkCtx*>(raw);
            c->holder_ready.store(true, std::memory_order_release);
            for (;;) {
                slc_lane_stats_t ls{};
                ls.struct_size = static_cast<uint32_t>(sizeof(ls));
                ls.abi_version = SLC_LANE_STATS_ABI_VERSION;
                SLC_CHECK(slc_lane_get_stats(c->lane, &ls) == SLC_OK);
                if (ls.queued_fast >= 1u) {
                    break;
                }
                std::this_thread::yield();
            }
            /* Queue an async CQ op behind the sync waiter while still holding permit 0 */
            slc_op_attrs_t attrs{};
            SLC_CHECK(slc_op_attrs_init(&attrs, sizeof(attrs)) == SLC_OK);
            attrs.cq_or_null = c->cq;
            attrs.user_tag = 8201u;
            slc_err_t async_leaf_rc = SLC_OK;
            auto noop_leaf = [](uint32_t, void*, void*) noexcept -> slc_err_t { return SLC_OK; };
            SLC_CHECK(slc_lane_run_async_ex(c->lane, nullptr, 2u, SLC_LANE_FAST, &attrs,
                                            &c->async_st, noop_leaf, nullptr, nullptr, nullptr,
                                            &async_leaf_rc, &c->async_op) == SLC_PENDING);
            return SLC_OK;
        };
        auto sync_leaf = [](uint32_t, void*, void*) noexcept -> slc_err_t { return SLC_OK; };

        std::thread holder([&]() {
            slc_err_t hrc = SLC_ERR_INTERNAL;
            SLC_CHECK(slc_lane_run_sync(lane, nullptr, 0u, SLC_LANE_FAST, holder_leaf, &ctx, &hrc) == SLC_OK);
            SLC_CHECK(hrc == SLC_OK);
        });
        while (!ctx.holder_ready.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
        slc_err_t sleaf_rc = SLC_ERR_INTERNAL;
        slc_err_t rc = slc_lane_run_sync(lane, nullptr, 1u, SLC_LANE_FAST, sync_leaf, nullptr, &sleaf_rc);
        if (ctx.in_child) {
            _exit(rc == SLC_ERR_FORK_POISONED ? 0 : 33);
        }
        holder.join();
        SLC_CHECK(rc == SLC_OK);
        SLC_CHECK(sleaf_rc == SLC_OK);
        SLC_CHECK(ctx.child_pid > 0);
        int st = 0;
        SLC_CHECK(::waitpid(ctx.child_pid, &st, 0) == ctx.child_pid);
        SLC_CHECK(WIFEXITED(st) && WEXITSTATUS(st) == 0);

        slc_cq_event_t ev{};
        uint32_t fl = 0u;
        SLC_CHECK(slc_cq_drain(ctx.cq, &ev, 1u, &fl) == 1u);
        SLC_CHECK(ev.kind == SLC_CQ_EVENT_LANE && ev.op_ec == SLC_OK && ev.user_tag == 8201u);
        SLC_CHECK(slc_cq_close(ctx.cq) == SLC_OK);
        SLC_CHECK(slc_cq_destroy(ctx.cq) == SLC_OK);
        SLC_CHECK(slc_lane_destroy(lane) == SLC_OK);
        SLC_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
    }

    /* 4. BLOCK-3: slc_op_cancel(op) in forked child returns false without acquiring mu_ */
    {
        struct CancelForkCtx {
            slc_lane_t lane = nullptr;
            slc_op_t gate_op = nullptr;
            pid_t child_pid = -1;
            bool in_child = false;
        } ctx;
        slc_engine_t eng = make_engine(1u);
        slc_gate_t gate = make_gate_ex(eng, 100, 0);
        slc_lane_t lane = make_lane_ex(eng, 1u, 0u);
        ctx.lane = lane;

        slc_lease_token_t held_lease = 0u;
        SLC_CHECK(slc_gate_acquire_sync(gate, nullptr, 0u, SLC_LANE_FAST, 100, &held_lease) == SLC_OK);
        slc_op_storage_t gate_st{};
        slc_lease_token_t gate_l2 = 0u;
        auto noop_gate_cb = [](void*, slc_err_t, slc_lease_token_t) noexcept {};
        SLC_CHECK(slc_gate_acquire_async(gate, nullptr, 1u, SLC_LANE_FAST, 50,
                                         &gate_st, noop_gate_cb, nullptr,
                                         &gate_l2, &ctx.gate_op) == SLC_PENDING);

        auto lane_leaf = [](uint32_t, void*, void* raw) noexcept -> slc_err_t {
            auto* c = static_cast<CancelForkCtx*>(raw);
            slc_op_storage_t lane_st{};
            slc_err_t lrc = SLC_OK;
            slc_op_t lane_op = nullptr;
            auto noop_leaf = [](uint32_t, void*, void*) noexcept -> slc_err_t { return SLC_OK; };
            auto noop_done = [](void*, slc_err_t, slc_err_t) noexcept {};
            SLC_CHECK(slc_lane_run_async(c->lane, nullptr, 1u, SLC_LANE_FAST, &lane_st,
                                         noop_leaf, nullptr, noop_done, nullptr,
                                         &lrc, &lane_op) == SLC_PENDING);
            pid_t p = ::fork();
            if (p == 0) {
                c->in_child = true;
                bool g_cancelled = slc_op_cancel(c->gate_op);
                bool l_cancelled = slc_op_cancel(lane_op);
                _exit((!g_cancelled && !l_cancelled) ? 0 : 34);
            }
            c->child_pid = p;
            SLC_CHECK(slc_op_cancel(lane_op));
            return SLC_OK;
        };

        slc_err_t leaf_rc = SLC_ERR_INTERNAL;
        SLC_CHECK(slc_lane_run_sync(lane, nullptr, 0u, SLC_LANE_FAST, lane_leaf, &ctx, &leaf_rc) == SLC_OK);
        SLC_CHECK(leaf_rc == SLC_OK);
        SLC_CHECK(ctx.child_pid > 0);
        int st = 0;
        SLC_CHECK(::waitpid(ctx.child_pid, &st, 0) == ctx.child_pid);
        SLC_CHECK(WIFEXITED(st) && WEXITSTATUS(st) == 0);

        SLC_CHECK(slc_op_cancel(ctx.gate_op));
        SLC_CHECK(slc_gate_release(gate, held_lease) == SLC_OK);
        SLC_CHECK(slc_lane_destroy(lane) == SLC_OK);
        SLC_CHECK(slc_gate_destroy(gate) == SLC_OK);
        SLC_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
    }

    /* 5. BLOCK-4: ResourceLane init_permit & destroy_permit fork() */
    {
        struct PermitForkCtx {
            int init_calls = 0;
            int destroy_calls = 0;
            pid_t init_child = -1;
            pid_t destroy_child = -1;
            bool in_init_child = false;
            bool in_destroy_child = false;
        } ctx;
        slc_engine_t eng = make_engine(1u);
        slc_lane_ops_t ops{};
        SLC_CHECK(slc_lane_ops_init(&ops, sizeof(ops)) == SLC_OK);
        ops.init_permit = [](uint32_t pid, void* raw, void** out_ctx) noexcept -> slc_err_t {
            auto* c = static_cast<PermitForkCtx*>(raw);
            c->init_calls += 1;
            *out_ctx = reinterpret_cast<void*>(static_cast<uintptr_t>(pid + 1u));
            if (pid == 0u) {
                pid_t p = ::fork();
                if (p == 0) {
                    c->in_init_child = true;
                } else {
                    c->init_child = p;
                }
            }
            return SLC_OK;
        };
        ops.destroy_permit = [](uint32_t pid, void* raw, void*) noexcept {
            auto* c = static_cast<PermitForkCtx*>(raw);
            c->destroy_calls += 1;
            if (pid == 1u) {
                pid_t p = ::fork();
                if (p == 0) {
                    c->in_destroy_child = true;
                } else {
                    c->destroy_child = p;
                }
            }
        };
        ops.user_ctx = &ctx;

        slc_lane_options_t lopts{};
        SLC_CHECK(slc_lane_options_init(&lopts, sizeof(lopts)) == SLC_OK);
        lopts.capacity_k = 2u;
        lopts.fast_reserve_k = 0u;
        lopts.ops = &ops;
        slc_lane_t lane = nullptr;
        slc_err_t crc = slc_lane_create_ex(eng, &lopts, &lane);
        if (ctx.in_init_child) {
            _exit((crc == SLC_ERR_FORK_POISONED && lane == nullptr && ctx.init_calls == 1) ? 0 : 35);
        }
        SLC_CHECK(crc == SLC_OK);
        SLC_CHECK(ctx.init_calls == 2);
        SLC_CHECK(ctx.init_child > 0);
        int st = 0;
        SLC_CHECK(::waitpid(ctx.init_child, &st, 0) == ctx.init_child);
        SLC_CHECK(WIFEXITED(st) && WEXITSTATUS(st) == 0);

        slc_err_t drc = slc_lane_destroy(lane);
        if (ctx.in_destroy_child) {
            _exit((drc == SLC_ERR_FORK_POISONED && ctx.destroy_calls == 1) ? 0 : 36);
        }
        SLC_CHECK(drc == SLC_OK);
        SLC_CHECK(ctx.destroy_calls == 2);
        SLC_CHECK(ctx.destroy_child > 0);
        st = 0;
        SLC_CHECK(::waitpid(ctx.destroy_child, &st, 0) == ctx.destroy_child);
        SLC_CHECK(WIFEXITED(st) && WEXITSTATUS(st) == 0);
        SLC_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
    }

    /* 6. MAJOR-2: Engine workspace_ops.init & workspace_ops.destroy fork() */
    {
        struct WsForkCtx {
            int init_calls = 0;
            int destroy_calls = 0;
            pid_t init_child = -1;
            pid_t destroy_child = -1;
            bool in_init_child = false;
            bool in_destroy_child = false;
        } ctx;
        slc_slot_workspace_ops_t ws_ops{};
        SLC_CHECK(slc_slot_workspace_ops_init(&ws_ops, sizeof(ws_ops)) == SLC_OK);
        ws_ops.init = [](uint32_t sid, void* raw, void** out_ws) noexcept -> slc_err_t {
            auto* c = static_cast<WsForkCtx*>(raw);
            c->init_calls += 1;
            *out_ws = reinterpret_cast<void*>(static_cast<uintptr_t>(sid + 1u));
            if (sid == 0u) {
                pid_t p = ::fork();
                if (p == 0) {
                    c->in_init_child = true;
                } else {
                    c->init_child = p;
                }
            }
            return SLC_OK;
        };
        ws_ops.destroy = [](uint32_t sid, void* raw, void*) noexcept {
            auto* c = static_cast<WsForkCtx*>(raw);
            c->destroy_calls += 1;
            if (sid == 1u) {
                pid_t p = ::fork();
                if (p == 0) {
                    c->in_destroy_child = true;
                } else {
                    c->destroy_child = p;
                }
            }
        };
        ws_ops.user_ctx = &ctx;

        slc_engine_options_t eopts{};
        SLC_CHECK(slc_engine_options_init(&eopts, sizeof(eopts)) == SLC_OK);
        eopts.compute_threads = 2u;
        eopts.workspace_ops = &ws_ops;

        slc_engine_t eng = nullptr;
        slc_err_t crc = slc_engine_create(&eopts, &eng);
        if (ctx.in_init_child) {
            _exit((crc == SLC_ERR_FORK_POISONED && eng == nullptr && ctx.init_calls == 1) ? 0 : 37);
        }
        SLC_CHECK(crc == SLC_OK);
        SLC_CHECK(ctx.init_calls == 2);
        SLC_CHECK(ctx.init_child > 0);
        int st = 0;
        SLC_CHECK(::waitpid(ctx.init_child, &st, 0) == ctx.init_child);
        SLC_CHECK(WIFEXITED(st) && WEXITSTATUS(st) == 0);

        slc_err_t drc = slc_engine_destroy(eng, 5000u);
        if (ctx.in_destroy_child) {
            _exit((drc == SLC_ERR_FORK_POISONED && ctx.destroy_calls == 1) ? 0 : 38);
        }
        SLC_CHECK(drc == SLC_OK);
        SLC_CHECK(ctx.destroy_calls == 2);
        SLC_CHECK(ctx.destroy_child > 0);
        st = 0;
        SLC_CHECK(::waitpid(ctx.destroy_child, &st, 0) == ctx.destroy_child);
        SLC_CHECK(WIFEXITED(st) && WEXITSTATUS(st) == 0);
    }

    /* 7. R10-M1 (ByteGate): slc_op_cancel -> CQ wake_fn fork() returns false in child */
    {
        struct GateCancelWakeForkCtx {
            pid_t child_pid = -1;
            bool in_child = false;
        } ctx;
        slc_engine_t eng = make_engine(1u);
        slc_gate_t gate = make_gate_ex(eng, 100, 0);
        slc_cq_t cq = nullptr;
        slc_cq_options_t cq_opts{};
        SLC_CHECK(slc_cq_options_init(&cq_opts, sizeof(cq_opts)) == SLC_OK);
        cq_opts.wake_fn = [](void* raw) noexcept {
            auto* c = static_cast<GateCancelWakeForkCtx*>(raw);
            pid_t p = ::fork();
            if (p == 0) {
                c->in_child = true;
            } else {
                c->child_pid = p;
            }
        };
        cq_opts.wake_ctx = &ctx;
        SLC_CHECK(slc_cq_create(&cq_opts, &cq) == SLC_OK);

        slc_lease_token_t held = 0u;
        SLC_CHECK(slc_gate_acquire_sync(gate, nullptr, 0u, SLC_LANE_FAST, 100, &held) == SLC_OK);

        slc_op_attrs_t attrs{};
        SLC_CHECK(slc_op_attrs_init(&attrs, sizeof(attrs)) == SLC_OK);
        attrs.cq_or_null = cq;
        attrs.user_tag = 8301u;
        slc_op_storage_t op_st{};
        slc_lease_token_t out_l = 0u;
        slc_op_t op = nullptr;
        SLC_CHECK(slc_gate_acquire_async_ex(gate, nullptr, 1u, SLC_LANE_FAST, 50, &attrs,
                                            &op_st, nullptr, nullptr, &out_l, &op) == SLC_PENDING);

        bool cancelled = slc_op_cancel(op);
        if (ctx.in_child) {
            _exit(!cancelled ? 0 : 39);
        }
        SLC_CHECK(cancelled);
        SLC_CHECK(ctx.child_pid > 0);
        int st = 0;
        SLC_CHECK(::waitpid(ctx.child_pid, &st, 0) == ctx.child_pid);
        SLC_CHECK(WIFEXITED(st) && WEXITSTATUS(st) == 0);

        slc_cq_event_t ev{};
        uint32_t fl = 0u;
        SLC_CHECK(slc_cq_drain(cq, &ev, 1u, &fl) == 1u);
        SLC_CHECK(ev.kind == SLC_CQ_EVENT_GATE && ev.op_ec == SLC_ERR_CANCELLED && ev.user_tag == 8301u);
        SLC_CHECK(slc_gate_release(gate, held) == SLC_OK);
        SLC_CHECK(slc_cq_close(cq) == SLC_OK);
        SLC_CHECK(slc_cq_destroy(cq) == SLC_OK);
        SLC_CHECK(slc_gate_destroy(gate) == SLC_OK);
        SLC_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
    }

    /* 8. R10-M1 (ResourceLane): slc_op_cancel -> CQ wake_fn fork() returns false in child */
    {
        struct LaneCancelWakeForkCtx {
            slc_lane_t lane = nullptr;
            slc_cq_t cq = nullptr;
            slc_op_storage_t op_st{};
            pid_t child_pid = -1;
            bool in_child = false;
        } ctx;
        slc_engine_t eng = make_engine(1u);
        slc_lane_t lane = make_lane_ex(eng, 1u, 0u);
        ctx.lane = lane;

        slc_cq_options_t cq_opts{};
        SLC_CHECK(slc_cq_options_init(&cq_opts, sizeof(cq_opts)) == SLC_OK);
        cq_opts.wake_fn = [](void* raw) noexcept {
            auto* c = static_cast<LaneCancelWakeForkCtx*>(raw);
            pid_t p = ::fork();
            if (p == 0) {
                c->in_child = true;
            } else {
                c->child_pid = p;
            }
        };
        cq_opts.wake_ctx = &ctx;
        SLC_CHECK(slc_cq_create(&cq_opts, &ctx.cq) == SLC_OK);

        auto lane_leaf = [](uint32_t, void*, void* raw) noexcept -> slc_err_t {
            auto* c = static_cast<LaneCancelWakeForkCtx*>(raw);
            slc_op_attrs_t attrs{};
            SLC_CHECK(slc_op_attrs_init(&attrs, sizeof(attrs)) == SLC_OK);
            attrs.cq_or_null = c->cq;
            attrs.user_tag = 8302u;
            slc_err_t lrc = SLC_OK;
            slc_op_t op = nullptr;
            auto noop_leaf = [](uint32_t, void*, void*) noexcept -> slc_err_t { return SLC_OK; };
            SLC_CHECK(slc_lane_run_async_ex(c->lane, nullptr, 1u, SLC_LANE_FAST, &attrs,
                                            &c->op_st, noop_leaf, nullptr, nullptr, nullptr,
                                            &lrc, &op) == SLC_PENDING);
            bool cancelled = slc_op_cancel(op);
            if (c->in_child) {
                _exit(!cancelled ? 0 : 40);
            }
            SLC_CHECK(cancelled);
            return SLC_OK;
        };

        slc_err_t leaf_rc = SLC_ERR_INTERNAL;
        SLC_CHECK(slc_lane_run_sync(lane, nullptr, 0u, SLC_LANE_FAST, lane_leaf, &ctx, &leaf_rc) == SLC_OK);
        SLC_CHECK(leaf_rc == SLC_OK);
        SLC_CHECK(ctx.child_pid > 0);
        int st = 0;
        SLC_CHECK(::waitpid(ctx.child_pid, &st, 0) == ctx.child_pid);
        SLC_CHECK(WIFEXITED(st) && WEXITSTATUS(st) == 0);

        slc_cq_event_t ev{};
        uint32_t fl = 0u;
        SLC_CHECK(slc_cq_drain(ctx.cq, &ev, 1u, &fl) == 1u);
        SLC_CHECK(ev.kind == SLC_CQ_EVENT_LANE && ev.op_ec == SLC_ERR_CANCELLED && ev.user_tag == 8302u);
        SLC_CHECK(slc_cq_close(ctx.cq) == SLC_OK);
        SLC_CHECK(slc_cq_destroy(ctx.cq) == SLC_OK);
        SLC_CHECK(slc_lane_destroy(lane) == SLC_OK);
        SLC_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
    }
}
#endif /* !defined(_WIN32) */

/* --------------------------------------------------------------------------
 * 1. B1: Dual-item same-batch callback self-destroy deadlock prevention
 * -------------------------------------------------------------------------- */
void test_b1_dual_item_batch_self_destroy() {
    /* Case 1a: Full Gate FIFO [A(cb), B(CQ)] in G -> seal(G) -> request_close()
     * -> A.cb() attempts slc_group_destroy(G) -> WOULD_DEADLOCK and slc_cq_destroy(cq) ->
     * WOULD_DEADLOCK; main thread then verifies cq_destroy -> BUSY until deferred GROUP_DRAINED
     * is drained (0 UAF). */
    {
        slc_engine_t eng = make_engine(1u);
        slc_cq_t cq = nullptr;
        SLC_CHECK(slc_cq_create(nullptr, &cq) == SLC_OK);
        slc_gate_t gate = make_gate_ex(eng, 100, 0);
        slc_group_t grp = nullptr;
        SLC_CHECK(slc_group_create(eng, SLC_LANE_FAST, 0u, &grp) == SLC_OK);

        slc_cq_node_t grp_node{};
        SLC_CHECK(slc_cq_node_init(&grp_node, sizeof(grp_node)) == SLC_OK);
        SLC_CHECK(slc_group_notify_on_drained(grp, cq, &grp_node, nullptr, 9001u) == SLC_OK);

        slc_lease_token_t held = 0u;
        SLC_CHECK(slc_gate_acquire_sync(gate, nullptr, 0u, SLC_LANE_FAST, 100, &held) == SLC_OK);

        struct CbCtx {
            slc_group_t grp;
            slc_cq_t cq;
            std::atomic<int> called{0};
            slc_err_t destroy_grp_rc{SLC_ERR_INTERNAL};
            slc_err_t close_cq_rc{SLC_ERR_INTERNAL};
            slc_err_t destroy_cq_rc{SLC_ERR_INTERNAL};
        } ctx{grp, cq};

        auto cb_a = [](void* raw, slc_err_t ec, slc_lease_token_t lease) noexcept {
            auto* c = static_cast<CbCtx*>(raw);
            SLC_CHECK(ec == SLC_ERR_ENGINE_CLOSING);
            SLC_CHECK(lease == 0u);
            /* Drain B first so ONLY the deferred Pass-3 GROUP_DRAINED binding keeps CQ busy */
            slc_cq_event_t bev[4]{};
            uint32_t bfl = 0u;
            const size_t bn = slc_cq_drain(c->cq, bev, 4u, &bfl);
            SLC_CHECK(bn == 1u);
            SLC_CHECK(bev[0].kind == SLC_CQ_EVENT_GATE &&
                      bev[0].op_ec == SLC_ERR_ENGINE_CLOSING &&
                      bev[0].user_tag == 2002u);
            c->destroy_grp_rc = slc_group_destroy(c->grp);
            c->close_cq_rc = slc_cq_close(c->cq);
            c->destroy_cq_rc = slc_cq_destroy(c->cq); /* Rejected with WOULD_DEADLOCK inside callback */
            c->called.fetch_add(1, std::memory_order_release);
        };

        slc_op_storage_t st_a{};
        slc_op_storage_t st_b{};
        slc_lease_token_t l_a = 0u, l_b = 0u;
        slc_op_t op_a = nullptr, op_b = nullptr;

        SLC_CHECK(slc_gate_acquire_async(gate, grp, 1u, SLC_LANE_FAST, 50, &st_a, cb_a, &ctx,
                                         &l_a, &op_a) == SLC_PENDING);

        slc_op_attrs_t attrs{};
        SLC_CHECK(slc_op_attrs_init(&attrs, sizeof(attrs)) == SLC_OK);
        attrs.cq_or_null = cq;
        attrs.user_tag = 2002u;
        SLC_CHECK(slc_gate_acquire_async_ex(gate, grp, 2u, SLC_LANE_FAST, 50, &attrs, &st_b,
                                            nullptr, nullptr, &l_b, &op_b) == SLC_PENDING);

        SLC_CHECK(slc_group_seal(grp) == SLC_OK);
        SLC_CHECK(slc_engine_request_close(eng) == SLC_OK);

        SLC_CHECK(ctx.called.load(std::memory_order_acquire) == 1);
        /* Under R6 Universal Non-Blocking Callback Law, destroy() inside gate_cb returns WOULD_DEADLOCK */
        SLC_CHECK(ctx.destroy_grp_rc == SLC_ERR_WOULD_DEADLOCK);
        SLC_CHECK(ctx.close_cq_rc == SLC_OK);
        SLC_CHECK(ctx.destroy_cq_rc == SLC_ERR_WOULD_DEADLOCK);

        /* Main thread verifies CQ is still BUSY until deferred GROUP_DRAINED is drained, then destroys cleanly */
        SLC_CHECK(slc_cq_destroy(cq) == SLC_ERR_BUSY);
        slc_cq_event_t evs[8]{};
        uint32_t fl = 0u;
        size_t n = slc_cq_drain(cq, evs, 8u, &fl);
        SLC_CHECK(n == 1u);
        SLC_CHECK(evs[0].kind == SLC_CQ_EVENT_GROUP_DRAINED);
        SLC_CHECK(evs[0].user_tag == 9001u);

        SLC_CHECK(slc_group_destroy(grp) == SLC_OK);
        SLC_CHECK(slc_cq_destroy(cq) == SLC_OK);
        SLC_CHECK(slc_gate_release(gate, held) == SLC_OK);
        SLC_CHECK(slc_gate_destroy(gate) == SLC_OK);
        SLC_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
    }

    /* Case 1b: ACTIVE expire batch [A(cb), B(CQ)] in G -> A.cb() calls
     * slc_engine_request_close() -> inner Committer destroy_artifact() attempts
     * slc_group_destroy(G) -> WOULD_DEADLOCK. */
    {
        slc_engine_t eng = make_engine(1u);
        slc_cq_t cq = nullptr;
        SLC_CHECK(slc_cq_create(nullptr, &cq) == SLC_OK);
        slc_gate_t gate = make_gate_ex(eng, 100, 0, 0u, 0u, 0, SLC_DEADLINE_MODE_ACTIVE, 0u);
        slc_group_t grp = nullptr;
        SLC_CHECK(slc_group_create(eng, SLC_LANE_FAST, 0u, &grp) == SLC_OK);

        struct ArtifactCtx {
            slc_group_t grp;
            std::atomic<int> destroyed{0};
            slc_err_t destroy_rc{SLC_ERR_INTERNAL};
        } art{grp};

        auto sink_fn = [](uint32_t, void*, void*) noexcept -> slc_err_t { return SLC_OK; };
        auto destroy_art = [](void* raw) noexcept {
            auto* a = static_cast<ArtifactCtx*>(raw);
            a->destroy_rc = slc_group_destroy(a->grp);
            a->destroyed.fetch_add(1, std::memory_order_release);
        };

        slc_committer_t comm = nullptr;
        SLC_CHECK(slc_committer_create(eng, 2u, 2u, sink_fn, destroy_art, nullptr, &comm) == SLC_OK);
        /* Submit ordinal 1 (out of order) so artifact stays buffered until request_close() */
        SLC_CHECK(slc_committer_submit(comm, 1u, &art) == SLC_OK);

        slc_lease_token_t held = 0u;
        SLC_CHECK(slc_gate_acquire_sync(gate, nullptr, 0u, SLC_LANE_FAST, 100, &held) == SLC_OK);

        struct ExpireCbCtx {
            slc_engine_t eng;
            slc_cq_t cq;
            std::mutex mu{};
            std::condition_variable cv{};
            bool setup_done = false;
            bool done = false;
            slc_err_t close_rc{SLC_ERR_INTERNAL};
            bool b_checked_before_close = false;
        } cb_ctx{eng, cq, {}, {}, false, false, SLC_ERR_INTERNAL, false};

        auto cb_a = [](void* raw, slc_err_t ec, slc_lease_token_t lease) noexcept {
            auto* c = static_cast<ExpireCbCtx*>(raw);
            SLC_CHECK(ec == SLC_ERR_DEADLINE_EXCEEDED);
            SLC_CHECK(lease == 0u);
            /* Synchronize with main thread setup so grp is guaranteed sealed before request_close()
             * triggers destroy_artifact -> slc_group_destroy(grp) even under Release scheduling (MAJOR-03). */
            {
                std::unique_lock<std::mutex> lk(c->mu);
                c->cv.wait(lk, [&] { return c->setup_done; });
            }
#if defined(SLUICE_ENABLE_TEST_HOOKS)
            /* Under Hooks virtual clock, A and B share the exact same deadline and were both
             * expired in a single scan: B MUST already be delivered to CQ as DEADLINE_EXCEEDED
             * in Pass 1a BEFORE cb_a invokes request_close() (MAJOR-03). */
            slc_cq_event_t pre_ev{};
            uint32_t pre_fl = 0u;
            SLC_CHECK(slc_cq_drain(c->cq, &pre_ev, 1u, &pre_fl) == 1u);
            SLC_CHECK(pre_ev.kind == SLC_CQ_EVENT_GATE);
            SLC_CHECK(pre_ev.op_ec == SLC_ERR_DEADLINE_EXCEEDED);
            SLC_CHECK(pre_ev.user_tag == 3003u);
            c->b_checked_before_close = true;
#endif
            c->close_rc = slc_engine_request_close(c->eng);
            {
                std::lock_guard<std::mutex> lk(c->mu);
                c->done = true;
            }
            c->cv.notify_all();
        };

        slc_op_storage_t st_a{};
        slc_op_storage_t st_b{};
        slc_lease_token_t l_a = 0u, l_b = 0u;
        slc_op_t op_a = nullptr, op_b = nullptr;

        slc_op_attrs_t attrs_a{};
        SLC_CHECK(slc_op_attrs_init(&attrs_a, sizeof(attrs_a)) == SLC_OK);
        attrs_a.queue_deadline_ms = 25u;

        slc_op_attrs_t attrs_b{};
        SLC_CHECK(slc_op_attrs_init(&attrs_b, sizeof(attrs_b)) == SLC_OK);
        attrs_b.queue_deadline_ms = 25u;
        attrs_b.cq_or_null = cq;
        attrs_b.user_tag = 3003u;

#if defined(SLUICE_ENABLE_TEST_HOOKS)
        /* Pin virtual clock so A and B get the exact same absolute deadline (20025), hold timer
         * thread at before_target_fire until both are enqueued and grp is sealed, then jump virtual
         * clock to 20050 so a single on_deadline_timer() scan expires both A and B (MAJOR-03). */
        g_virtual_now_ms.store(20000u, std::memory_order_release);
        g_use_virtual_clock.store(true, std::memory_order_release);
        g_timer_fire_filter.store(nullptr, std::memory_order_release);
        g_timer_fire_pause.arm();
#endif
        SLC_CHECK(slc_gate_acquire_async_ex(gate, grp, 1u, SLC_LANE_FAST, 50, &attrs_a, &st_a,
                                            cb_a, &cb_ctx, &l_a, &op_a) == SLC_PENDING);
        SLC_CHECK(slc_gate_acquire_async_ex(gate, grp, 2u, SLC_LANE_FAST, 50, &attrs_b, &st_b,
                                            nullptr, nullptr, &l_b, &op_b) == SLC_PENDING);

        SLC_CHECK(slc_group_seal(grp) == SLC_OK);
        {
            std::lock_guard<std::mutex> lk(cb_ctx.mu);
            cb_ctx.setup_done = true;
        }
        cb_ctx.cv.notify_all();
#if defined(SLUICE_ENABLE_TEST_HOOKS)
        g_virtual_now_ms.store(20050u, std::memory_order_release);
        g_timer_fire_pause.wait_entered();
        g_timer_fire_pause.release();
#endif

        {
            std::unique_lock<std::mutex> lk(cb_ctx.mu);
            SLC_CHECK(cb_ctx.cv.wait_for(lk, std::chrono::seconds(5),
                                         [&] { return cb_ctx.done; }));
        }
#if defined(SLUICE_ENABLE_TEST_HOOKS)
        g_use_virtual_clock.store(false, std::memory_order_release);
#endif
        SLC_CHECK(cb_ctx.close_rc == SLC_OK);
        SLC_CHECK(art.destroyed.load(std::memory_order_acquire) == 1);
        SLC_CHECK(art.destroy_rc == SLC_ERR_WOULD_DEADLOCK);

        slc_cq_event_t evs[4]{};
        uint32_t fl = 0u;
#if defined(SLUICE_ENABLE_TEST_HOOKS)
        SLC_CHECK(cb_ctx.b_checked_before_close);
        SLC_CHECK(slc_cq_drain(cq, evs, 4u, &fl) == 0u);
#else
        size_t n = slc_cq_drain(cq, evs, 4u, &fl);
        SLC_CHECK(n == 1u);
        SLC_CHECK(evs[0].kind == SLC_CQ_EVENT_GATE);
        SLC_CHECK(evs[0].op_ec == SLC_ERR_DEADLINE_EXCEEDED ||
                  evs[0].op_ec == SLC_ERR_ENGINE_CLOSING);
        SLC_CHECK(evs[0].user_tag == 3003u);
#endif

        SLC_CHECK(slc_group_destroy(grp) == SLC_OK);
        SLC_CHECK(slc_committer_destroy(comm) == SLC_OK);
        SLC_CHECK(slc_gate_release(gate, held) == SLC_OK);
        SLC_CHECK(slc_gate_destroy(gate) == SLC_OK);
        SLC_CHECK(slc_cq_close(cq) == SLC_OK);
        SLC_CHECK(slc_cq_destroy(cq) == SLC_OK);
        SLC_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
    }

    /* Subtest 1c (MAJOR-03): Lane permit-release multi-round mixed batch [A(cb) -> B(CQ)]
     * where A's Pass-2 callback attempts slc_group_destroy(G) -> WOULD_DEADLOCK while B was
     * granted in the next round. */
    {
        slc_engine_t eng = make_engine(1u);
        slc_cq_t cq = nullptr;
        SLC_CHECK(slc_cq_create(nullptr, &cq) == SLC_OK);
        slc_lane_t lane = make_lane_ex(eng, 1u);
        slc_group_t grp = nullptr;
        SLC_CHECK(slc_group_create(eng, SLC_LANE_FAST, 0u, &grp) == SLC_OK);

        std::mutex mu;
        std::condition_variable cv;
        bool holder_in = false, holder_go = false;
        struct HoldCtx {
            std::mutex* mu;
            std::condition_variable* cv;
            bool* in;
            bool* go;
        } hctx{&mu, &cv, &holder_in, &holder_go};

        auto hold_leaf = [](uint32_t, void*, void* raw) noexcept -> slc_err_t {
            auto* h = static_cast<HoldCtx*>(raw);
            std::unique_lock<std::mutex> lk(*h->mu);
            *h->in = true;
            h->cv->notify_all();
            h->cv->wait(lk, [&] { return *h->go; });
            return SLC_OK;
        };
        std::thread t_hold([&] {
            slc_err_t rc = SLC_OK;
            SLC_CHECK(slc_lane_run_sync(lane, nullptr, 0u, SLC_LANE_FAST,
                                        hold_leaf, &hctx, &rc) == SLC_OK);
        });
        {
            std::unique_lock<std::mutex> lk(mu);
            cv.wait(lk, [&] { return holder_in; });
        }

        std::atomic<int> leaf_a_runs{0}, leaf_b_runs{0};
        auto leaf_inc = [](uint32_t, void*, void* raw) noexcept -> slc_err_t {
            static_cast<std::atomic<int>*>(raw)->fetch_add(1, std::memory_order_relaxed);
            return SLC_OK;
        };
        struct DoneACtx {
            slc_group_t grp;
            slc_err_t destroy_rc{SLC_ERR_INTERNAL};
        } done_a_ctx{grp, SLC_ERR_INTERNAL};
        auto done_a = [](void* raw, slc_err_t ec, slc_err_t lrc) noexcept {
            auto* c = static_cast<DoneACtx*>(raw);
            SLC_CHECK(ec == SLC_OK && lrc == SLC_OK);
            c->destroy_rc = slc_group_destroy(c->grp);
        };

        slc_op_storage_t st_a{}, st_b{};
        slc_err_t lrc_a = SLC_OK, lrc_b = SLC_OK;
        slc_op_t op_a = nullptr, op_b = nullptr;
        SLC_CHECK(slc_lane_run_async(lane, grp, 1u, SLC_LANE_FAST, &st_a,
                                     leaf_inc, &leaf_a_runs, done_a, &done_a_ctx,
                                     &lrc_a, &op_a) == SLC_PENDING);
        slc_op_attrs_t attrs_b{};
        SLC_CHECK(slc_op_attrs_init(&attrs_b, sizeof(attrs_b)) == SLC_OK);
        attrs_b.cq_or_null = cq;
        attrs_b.user_tag = 3004u;
        SLC_CHECK(slc_lane_run_async_ex(lane, grp, 2u, SLC_LANE_FAST, &attrs_b, &st_b,
                                        leaf_inc, &leaf_b_runs, nullptr, nullptr,
                                        &lrc_b, &op_b) == SLC_PENDING);
        SLC_CHECK(slc_group_seal(grp) == SLC_OK);

        {
            std::lock_guard<std::mutex> lk(mu);
            holder_go = true;
        }
        cv.notify_all();
        t_hold.join();

        SLC_CHECK(leaf_a_runs.load() == 1 && leaf_b_runs.load() == 1);
        SLC_CHECK(done_a_ctx.destroy_rc == SLC_ERR_WOULD_DEADLOCK);
        slc_cq_event_t ev{};
        uint32_t fl = 0u;
        SLC_CHECK(slc_cq_drain(cq, &ev, 1u, &fl) == 1u);
        SLC_CHECK(ev.kind == SLC_CQ_EVENT_LANE && ev.op_ec == SLC_OK && ev.user_tag == 3004u);

        SLC_CHECK(slc_group_destroy(grp) == SLC_OK);
        SLC_CHECK(slc_lane_destroy(lane) == SLC_OK);
        SLC_CHECK(slc_cq_close(cq) == SLC_OK);
        SLC_CHECK(slc_cq_destroy(cq) == SLC_OK);
        SLC_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
    }
}

/* --------------------------------------------------------------------------
 * 2. RB1: Dual-dispatcher single CQ strict causal ordering (A/B before GROUP_DRAINED)
 * -------------------------------------------------------------------------- */
void test_rb1_dual_dispatcher_cq_causal_order() {
    slc_engine_t eng = make_engine(2u);
    slc_cq_t cq = nullptr;
    SLC_CHECK(slc_cq_create(nullptr, &cq) == SLC_OK);
    slc_gate_t g1 = make_gate_ex(eng, 100, 0);
    slc_gate_t g2 = make_gate_ex(eng, 100, 0);

    /* Subtest 2a: Concurrent two-gate dispatch across 32 rounds (both Release & Hooks) */
    for (int round = 0; round < 32; ++round) {
        slc_group_t grp = nullptr;
        SLC_CHECK(slc_group_create(eng, SLC_LANE_FAST, 0u, &grp) == SLC_OK);
        slc_cq_node_t gnode{};
        SLC_CHECK(slc_cq_node_init(&gnode, sizeof(gnode)) == SLC_OK);
        SLC_CHECK(slc_group_notify_on_drained(grp, cq, &gnode, nullptr, 999u) == SLC_OK);

        slc_lease_token_t h1 = 0u, h2 = 0u;
        SLC_CHECK(slc_gate_acquire_sync(g1, nullptr, 0u, SLC_LANE_FAST, 100, &h1) == SLC_OK);
        SLC_CHECK(slc_gate_acquire_sync(g2, nullptr, 0u, SLC_LANE_FAST, 100, &h2) == SLC_OK);

        slc_op_attrs_t attrs{};
        SLC_CHECK(slc_op_attrs_init(&attrs, sizeof(attrs)) == SLC_OK);
        attrs.cq_or_null = cq;

        slc_op_storage_t st1{}, st2{};
        slc_lease_token_t l1 = 0u, l2 = 0u;
        slc_op_t op1 = nullptr, op2 = nullptr;
        attrs.user_tag = 1u;
        SLC_CHECK(slc_gate_acquire_async_ex(g1, grp, 1u, SLC_LANE_FAST, 50, &attrs, &st1,
                                            nullptr, nullptr, &l1, &op1) == SLC_PENDING);
        attrs.user_tag = 2u;
        SLC_CHECK(slc_gate_acquire_async_ex(g2, grp, 2u, SLC_LANE_FAST, 50, &attrs, &st2,
                                            nullptr, nullptr, &l2, &op2) == SLC_PENDING);

        SLC_CHECK(slc_group_seal(grp) == SLC_OK);

        std::thread t1([&] { SLC_CHECK(slc_gate_release(g1, h1) == SLC_OK); });
        std::thread t2([&] { SLC_CHECK(slc_gate_release(g2, h2) == SLC_OK); });
        t1.join();
        t2.join();

        std::vector<slc_cq_event_t> collected;
        while (collected.size() < 3u) {
            slc_cq_event_t buf[8]{};
            uint32_t fl = 0u;
            size_t n = slc_cq_drain(cq, buf, 8u, &fl);
            for (size_t i = 0u; i < n; ++i) {
                collected.push_back(buf[i]);
            }
            if (collected.size() < 3u) {
                std::this_thread::yield();
            }
        }
        SLC_CHECK(collected.size() == 3u);
        SLC_CHECK(collected[0].kind == SLC_CQ_EVENT_GATE);
        SLC_CHECK(collected[1].kind == SLC_CQ_EVENT_GATE);
        SLC_CHECK(collected[2].kind == SLC_CQ_EVENT_GROUP_DRAINED);
        SLC_CHECK(collected[2].user_tag == 999u);

        for (size_t i = 0u; i < 2u; ++i) {
            SLC_CHECK(collected[i].op_ec == SLC_OK && collected[i].lease != 0u);
            slc_gate_t owner = (collected[i].user_tag == 1u) ? g1 : g2;
            SLC_CHECK(slc_gate_release(owner, collected[i].lease) == SLC_OK);
        }
        SLC_CHECK(slc_group_destroy(grp) == SLC_OK);
    }

#if defined(SLUICE_ENABLE_TEST_HOOKS)
    /* Subtest 2b (Hooks, MAJOR-04): Pause A AFTER unlink_group_op and BEFORE P1 (enqueue_link),
     * complete B entirely while A is paused, then release A; assert exact [B, A, GROUP_DRAINED]! */
    {
        slc_group_t grp = nullptr;
        SLC_CHECK(slc_group_create(eng, SLC_LANE_FAST, 0u, &grp) == SLC_OK);
        slc_cq_node_t gnode{};
        SLC_CHECK(slc_cq_node_init(&gnode, sizeof(gnode)) == SLC_OK);
        SLC_CHECK(slc_group_notify_on_drained(grp, cq, &gnode, nullptr, 888u) == SLC_OK);

        slc_lease_token_t h1 = 0u, h2 = 0u;
        SLC_CHECK(slc_gate_acquire_sync(g1, nullptr, 0u, SLC_LANE_FAST, 100, &h1) == SLC_OK);
        SLC_CHECK(slc_gate_acquire_sync(g2, nullptr, 0u, SLC_LANE_FAST, 100, &h2) == SLC_OK);

        slc_op_attrs_t attrs{};
        SLC_CHECK(slc_op_attrs_init(&attrs, sizeof(attrs)) == SLC_OK);
        attrs.cq_or_null = cq;

        slc_op_storage_t st_a{}, st_b{};
        slc_lease_token_t la = 0u, lb = 0u;
        slc_op_t opa = nullptr, opb = nullptr;
        attrs.user_tag = 777u;
        SLC_CHECK(slc_gate_acquire_async_ex(g1, grp, 1u, SLC_LANE_FAST, 50, &attrs, &st_a,
                                            nullptr, nullptr, &la, &opa) == SLC_PENDING);
        attrs.user_tag = 778u;
        SLC_CHECK(slc_gate_acquire_async_ex(g2, grp, 2u, SLC_LANE_FAST, 50, &attrs, &st_b,
                                            nullptr, nullptr, &lb, &opb) == SLC_PENDING);
        SLC_CHECK(slc_group_seal(grp) == SLC_OK);

        g_op_unlinked_tag.store(777u, std::memory_order_release);
        g_op_unlinked_pause.arm();
        std::thread t_a([&] { SLC_CHECK(slc_gate_release(g1, h1) == SLC_OK); });
        g_op_unlinked_pause.wait_entered();

        /* A is unlinked from Group, BEFORE P1 (enqueue_link) and BEFORE on_op_delivered!
         * Complete B completely on main thread: B enters CQ, but GROUP_DRAINED MUST NOT fire yet! */
        SLC_CHECK(slc_gate_release(g2, h2) == SLC_OK);

        g_op_unlinked_pause.release();
        g_op_unlinked_tag.store(0u, std::memory_order_release);
        t_a.join();

        slc_cq_event_t evs[4]{};
        uint32_t fl = 0u;
        size_t n = slc_cq_drain(cq, evs, 4u, &fl);
        SLC_CHECK(n == 3u);
        SLC_CHECK(evs[0].kind == SLC_CQ_EVENT_GATE && evs[0].user_tag == 778u);
        SLC_CHECK(evs[1].kind == SLC_CQ_EVENT_GATE && evs[1].user_tag == 777u);
        SLC_CHECK(evs[2].kind == SLC_CQ_EVENT_GROUP_DRAINED && evs[2].user_tag == 888u);
        SLC_CHECK(slc_gate_release(g2, evs[0].lease) == SLC_OK);
        SLC_CHECK(slc_gate_release(g1, evs[1].lease) == SLC_OK);
        SLC_CHECK(slc_group_destroy(grp) == SLC_OK);
    }

    /* Subtest 2c (Hooks, N4): Late first-time notify_on_drained() registered inside the
     * empty window (G already Drained, pending_list_ops_ == 0 after unlink, last op not yet
     * published/delivered). Must stay armed until op publishes, yielding exact [op, GROUP_DRAINED]. */
    {
        slc_group_t grp = nullptr;
        SLC_CHECK(slc_group_create(eng, SLC_LANE_FAST, 0u, &grp) == SLC_OK);

        slc_lease_token_t h1 = 0u;
        SLC_CHECK(slc_gate_acquire_sync(g1, nullptr, 0u, SLC_LANE_FAST, 100, &h1) == SLC_OK);

        slc_op_attrs_t attrs{};
        SLC_CHECK(slc_op_attrs_init(&attrs, sizeof(attrs)) == SLC_OK);
        attrs.cq_or_null = cq;
        attrs.user_tag = 789u;

        slc_op_storage_t st_a{};
        slc_lease_token_t la = 0u;
        slc_op_t opa = nullptr;
        SLC_CHECK(slc_gate_acquire_async_ex(g1, grp, 1u, SLC_LANE_FAST, 50, &attrs, &st_a,
                                            nullptr, nullptr, &la, &opa) == SLC_PENDING);
        SLC_CHECK(slc_group_seal(grp) == SLC_OK);

        g_op_unlinked_tag.store(789u, std::memory_order_release);
        g_op_unlinked_pause.arm();
        std::thread t_a([&] { SLC_CHECK(slc_gate_release(g1, h1) == SLC_OK); });
        g_op_unlinked_pause.wait_entered();

        /* Inside pre-P1 empty window: G is Drained, pending_list_ops_ == 0, undelivered == 1.
         * First-time notify_on_drained() MUST arm (NOT fire immediately)! */
        slc_cq_node_t late_node{};
        SLC_CHECK(slc_cq_node_init(&late_node, sizeof(late_node)) == SLC_OK);
        SLC_CHECK(slc_group_notify_on_drained(grp, cq, &late_node, nullptr, 889u) == SLC_OK);

        slc_cq_event_t evs[4]{};
        uint32_t fl = 0u;
        SLC_CHECK(slc_cq_drain(cq, evs, 4u, &fl) == 0u);

        g_op_unlinked_pause.release();
        g_op_unlinked_tag.store(0u, std::memory_order_release);
        t_a.join();

        size_t n = slc_cq_drain(cq, evs, 4u, &fl);
        SLC_CHECK(n == 2u);
        SLC_CHECK(evs[0].kind == SLC_CQ_EVENT_GATE && evs[0].user_tag == 789u &&
                  evs[0].op_ec == SLC_OK && evs[0].lease != 0u);
        SLC_CHECK(evs[1].kind == SLC_CQ_EVENT_GROUP_DRAINED && evs[1].user_tag == 889u &&
                  evs[1].op_ec == SLC_OK);
        SLC_CHECK(slc_gate_release(g1, evs[0].lease) == SLC_OK);
        SLC_CHECK(slc_group_destroy(grp) == SLC_OK);
    }
#endif

    SLC_CHECK(slc_gate_destroy(g2) == SLC_OK);
    SLC_CHECK(slc_gate_destroy(g1) == SLC_OK);
    SLC_CHECK(slc_cq_close(cq) == SLC_OK);
    SLC_CHECK(slc_cq_destroy(cq) == SLC_OK);
    SLC_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
}

/* --------------------------------------------------------------------------
 * 3. RB3/B8: Out-of-order Committer shutdown lock-free artifact destruction
 * -------------------------------------------------------------------------- */
void test_rb3_b8_committer_shutdown_destroy_artifact() {
    slc_engine_t eng = make_engine(1u);
    slc_cq_t cq = nullptr;
    SLC_CHECK(slc_cq_create(nullptr, &cq) == SLC_OK);

    slc_gate_t idle_gate = make_gate_ex(eng, 64, 0);
    slc_gate_t busy_gate = make_gate_ex(eng, 100, 0);
    slc_group_t grp = nullptr;
    SLC_CHECK(slc_group_create(eng, SLC_LANE_FAST, 0u, &grp) == SLC_OK);

    slc_lease_token_t held = 0u;
    SLC_CHECK(slc_gate_acquire_sync(busy_gate, nullptr, 0u, SLC_LANE_FAST, 100, &held) == SLC_OK);

    slc_op_attrs_t attrs{};
    SLC_CHECK(slc_op_attrs_init(&attrs, sizeof(attrs)) == SLC_OK);
    attrs.cq_or_null = cq;
    attrs.user_tag = 505u;
    slc_op_storage_t op_st{};
    slc_lease_token_t l_out = 0u;
    slc_op_t op = nullptr;
    SLC_CHECK(slc_gate_acquire_async_ex(busy_gate, grp, 1u, SLC_LANE_FAST, 50, &attrs, &op_st,
                                        nullptr, nullptr, &l_out, &op) == SLC_PENDING);
    SLC_CHECK(slc_group_seal(grp) == SLC_OK);

    struct Art1 {
        slc_gate_t gate;
        slc_err_t rc{SLC_ERR_INTERNAL};
    } art_gate{idle_gate};

    struct Art2 {
        slc_group_t grp;
        slc_err_t rc{SLC_ERR_INTERNAL};
    } art_grp{grp};

    auto sink = [](uint32_t, void*, void*) noexcept -> slc_err_t { return SLC_OK; };
    auto dtor_gate = [](void* p) noexcept {
        auto* a = static_cast<Art1*>(p);
        a->rc = slc_gate_destroy(a->gate);
    };
    auto dtor_grp = [](void* p) noexcept {
        auto* a = static_cast<Art2*>(p);
        a->rc = slc_group_destroy(a->grp);
    };

    slc_committer_t c1 = nullptr, c2 = nullptr;
    SLC_CHECK(slc_committer_create(eng, 2u, 2u, sink, dtor_gate, nullptr, &c1) == SLC_OK);
    SLC_CHECK(slc_committer_create(eng, 2u, 2u, sink, dtor_grp, nullptr, &c2) == SLC_OK);

    slc_cq_node_t n1{}, n2{};
    SLC_CHECK(slc_cq_node_init(&n1, sizeof(n1)) == SLC_OK);
    SLC_CHECK(slc_cq_node_init(&n2, sizeof(n2)) == SLC_OK);
    SLC_CHECK(slc_committer_notify_on_done(c1, cq, &n1, nullptr, 11u) == SLC_OK);
    SLC_CHECK(slc_committer_notify_on_done(c2, cq, &n2, nullptr, 22u) == SLC_OK);

    /* Submit out-of-order ordinal 1 to both committers */
    SLC_CHECK(slc_committer_submit(c1, 1u, &art_gate) == SLC_OK);
    SLC_CHECK(slc_committer_submit(c2, 1u, &art_grp) == SLC_OK);

    SLC_CHECK(slc_engine_request_close(eng) == SLC_OK);
    SLC_CHECK(art_gate.rc == SLC_ERR_WOULD_DEADLOCK);
    SLC_CHECK(art_grp.rc == SLC_ERR_WOULD_DEADLOCK);

    slc_cq_event_t evs[8]{};
    uint32_t fl = 0u;
    size_t n = slc_cq_drain(cq, evs, 8u, &fl);
    SLC_CHECK(n == 3u);
    /* Step 1 Gate op MUST precede Step 3 COMMITTER_DONE notifications */
    SLC_CHECK(evs[0].kind == SLC_CQ_EVENT_GATE &&
              evs[0].op_ec == SLC_ERR_ENGINE_CLOSING &&
              evs[0].user_tag == 505u);
    SLC_CHECK(evs[1].kind == SLC_CQ_EVENT_COMMITTER_DONE &&
              evs[1].op_ec == SLC_ERR_ENGINE_CLOSING);
    SLC_CHECK(evs[2].kind == SLC_CQ_EVENT_COMMITTER_DONE &&
              evs[2].op_ec == SLC_ERR_ENGINE_CLOSING);
    SLC_CHECK((evs[1].user_tag == 11u && evs[2].user_tag == 22u) ||
              (evs[1].user_tag == 22u && evs[2].user_tag == 11u));

    SLC_CHECK(slc_group_destroy(grp) == SLC_OK);
    SLC_CHECK(slc_gate_destroy(idle_gate) == SLC_OK);
    SLC_CHECK(slc_committer_destroy(c2) == SLC_OK);
    SLC_CHECK(slc_committer_destroy(c1) == SLC_OK);
    SLC_CHECK(slc_gate_release(busy_gate, held) == SLC_OK);
    SLC_CHECK(slc_gate_destroy(busy_gate) == SLC_OK);
    SLC_CHECK(slc_cq_close(cq) == SLC_OK);
    SLC_CHECK(slc_cq_destroy(cq) == SLC_OK);
    SLC_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
}

/* --------------------------------------------------------------------------
 * 4. RB4: Committer final drain vs engine_request_close() concurrent TSan gate
 * -------------------------------------------------------------------------- */
void test_rb4_committer_drain_vs_request_close() {
    for (int round = 0; round < 40; ++round) {
        slc_engine_t eng = make_engine(2u);
        slc_cq_t cq = nullptr;
        SLC_CHECK(slc_cq_create(nullptr, &cq) == SLC_OK);

        std::atomic<int> art_handled{0};
        auto sink = [](uint32_t, void*, void*) noexcept -> slc_err_t {
            return SLC_OK;
        };
        auto dtor = [](void* art) noexcept {
            static_cast<std::atomic<int>*>(art)->fetch_add(1, std::memory_order_acq_rel);
        };

        slc_committer_t comm = nullptr;
        SLC_CHECK(slc_committer_create(eng, 2u, 2u, sink, dtor, nullptr, &comm) == SLC_OK);
        slc_cq_node_t cnode{};
        SLC_CHECK(slc_cq_node_init(&cnode, sizeof(cnode)) == SLC_OK);
        SLC_CHECK(slc_committer_notify_on_done(comm, cq, &cnode, nullptr, 444u) == SLC_OK);

        std::atomic<int> a0{0}, a1{0};
        SLC_CHECK(slc_committer_submit(comm, 1u, &a1) == SLC_OK);

        std::thread t_submit([&] {
            slc_err_t rc = slc_committer_submit(comm, 0u, &a0);
            SLC_CHECK(rc == SLC_OK || rc == SLC_ERR_ENGINE_CLOSING);
            if (rc != SLC_OK) {
                /* Ownership not transferred; caller handles a0 */
                a0.fetch_add(1, std::memory_order_acq_rel);
            }
        });
        std::thread t_close([&] { SLC_CHECK(slc_engine_request_close(eng) == SLC_OK); });
        t_submit.join();
        t_close.join();

        slc_err_t wait_rc = slc_committer_wait_all(comm, nullptr, nullptr);
        SLC_CHECK(wait_rc == SLC_OK || wait_rc == SLC_ERR_ENGINE_CLOSING);

        /* Drain COMMITTER_DONE exactly once with monotonic clock deadline (N6) */
        slc_cq_event_t evs[4]{};
        uint32_t fl = 0u;
        size_t got = 0u;
        const auto cq_until = std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (got == 0u) {
            got = slc_cq_drain(cq, evs, 4u, &fl);
            if (got == 0u) {
                SLC_CHECK(std::chrono::steady_clock::now() < cq_until);
                std::this_thread::yield();
            }
        }
        SLC_CHECK(got == 1u);
        SLC_CHECK(evs[0].kind == SLC_CQ_EVENT_COMMITTER_DONE);
        SLC_CHECK(evs[0].op_ec == wait_rc);
        SLC_CHECK(evs[0].user_tag == 444u);
        SLC_CHECK(slc_cq_drain(cq, evs, 4u, &fl) == 0u);
        SLC_CHECK(a0.load(std::memory_order_acquire) == 1);
        SLC_CHECK(a1.load(std::memory_order_acquire) == 1);
        (void)art_handled;

        SLC_CHECK(slc_committer_destroy(comm) == SLC_OK);
        SLC_CHECK(slc_cq_close(cq) == SLC_OK);
        SLC_CHECK(slc_cq_destroy(cq) == SLC_OK);
        SLC_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
    }

#if defined(SLUICE_ENABLE_TEST_HOOKS)
    /* Subtest 4b (Hooks, MAJOR-05): Deterministic submit(0) post-failure rollback window */
    {
        slc_engine_t eng = make_engine(1u);
        slc_cq_t cq = nullptr;
        SLC_CHECK(slc_cq_create(nullptr, &cq) == SLC_OK);
        auto sink = [](uint32_t, void*, void*) noexcept -> slc_err_t { return SLC_OK; };
        auto dtor = [](void* art) noexcept {
            static_cast<std::atomic<int>*>(art)->fetch_add(1, std::memory_order_acq_rel);
        };
        slc_committer_t comm = nullptr;
        SLC_CHECK(slc_committer_create(eng, 2u, 2u, sink, dtor, nullptr, &comm) == SLC_OK);
        slc_cq_node_t cnode{};
        SLC_CHECK(slc_cq_node_init(&cnode, sizeof(cnode)) == SLC_OK);
        SLC_CHECK(slc_committer_notify_on_done(comm, cq, &cnode, nullptr, 445u) == SLC_OK);

        std::atomic<int> a0{0}, a1{0};
        SLC_CHECK(slc_committer_submit(comm, 1u, &a1) == SLC_OK);

        g_committer_before_post_pause.arm();
        slc_err_t submit0_rc = SLC_OK;
        std::thread t_submit([&] {
            submit0_rc = slc_committer_submit(comm, 0u, &a0);
        });
        g_committer_before_post_pause.wait_entered();

        /* drain_scheduled_ == true, engine_->post() not yet called: close engine now! */
        SLC_CHECK(slc_engine_request_close(eng) == SLC_OK);
        g_committer_before_post_pause.release();
        t_submit.join();

        SLC_CHECK(submit0_rc == SLC_ERR_ENGINE_CLOSING);
        SLC_CHECK(a0.load(std::memory_order_acquire) == 0); /* Rolled back to caller */
        SLC_CHECK(a1.load(std::memory_order_acquire) == 1); /* Destroyed by rollback cleanup */
        SLC_CHECK(slc_committer_wait_all(comm, nullptr, nullptr) == SLC_ERR_ENGINE_CLOSING);

        slc_cq_event_t ev{};
        uint32_t fl = 0u;
        SLC_CHECK(slc_cq_drain(cq, &ev, 1u, &fl) == 1u);
        SLC_CHECK(ev.kind == SLC_CQ_EVENT_COMMITTER_DONE &&
                  ev.op_ec == SLC_ERR_ENGINE_CLOSING && ev.user_tag == 445u);
        SLC_CHECK(slc_cq_drain(cq, &ev, 1u, &fl) == 0u);

        SLC_CHECK(slc_committer_destroy(comm) == SLC_OK);
        SLC_CHECK(slc_cq_close(cq) == SLC_OK);
        SLC_CHECK(slc_cq_destroy(cq) == SLC_OK);
        SLC_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
    }

    /* Subtest 4c (Hooks, MAJOR-05): Deterministic last-sink vs request_close() rendezvous */
    {
        slc_engine_t eng = make_engine(1u);
        slc_cq_t cq = nullptr;
        SLC_CHECK(slc_cq_create(nullptr, &cq) == SLC_OK);
        struct SinkSync {
            std::mutex mu;
            std::condition_variable cv;
            bool in_last_sink = false;
            bool close_done = false;
        } ss;
        auto sink = [](uint32_t ord, void*, void* raw) noexcept -> slc_err_t {
            if (ord == 1u) {
                auto* s = static_cast<SinkSync*>(raw);
                std::unique_lock<std::mutex> lk(s->mu);
                s->in_last_sink = true;
                s->cv.notify_all();
                s->cv.wait(lk, [&] { return s->close_done; });
            }
            return SLC_OK;
        };
        auto dtor = [](void* art) noexcept {
            static_cast<std::atomic<int>*>(art)->fetch_add(1, std::memory_order_acq_rel);
        };
        slc_committer_t comm = nullptr;
        SLC_CHECK(slc_committer_create(eng, 2u, 2u, sink, dtor, &ss, &comm) == SLC_OK);
        slc_cq_node_t cnode{};
        SLC_CHECK(slc_cq_node_init(&cnode, sizeof(cnode)) == SLC_OK);
        SLC_CHECK(slc_committer_notify_on_done(comm, cq, &cnode, nullptr, 446u) == SLC_OK);

        std::atomic<int> a0{0}, a1{0};
        SLC_CHECK(slc_committer_submit(comm, 1u, &a1) == SLC_OK);
        SLC_CHECK(slc_committer_submit(comm, 0u, &a0) == SLC_OK);

        {
            std::unique_lock<std::mutex> lk(ss.mu);
            ss.cv.wait(lk, [&] { return ss.in_last_sink; });
        }
        SLC_CHECK(slc_engine_request_close(eng) == SLC_OK);
        {
            std::lock_guard<std::mutex> lk(ss.mu);
            ss.close_done = true;
        }
        ss.cv.notify_all();

        SLC_CHECK(slc_committer_wait_all(comm, nullptr, nullptr) == SLC_OK);
        slc_cq_event_t ev{};
        uint32_t fl = 0u;
        size_t got = 0u;
        auto until = std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while ((got = slc_cq_drain(cq, &ev, 1u, &fl)) == 0u) {
            SLC_CHECK(std::chrono::steady_clock::now() < until);
            std::this_thread::yield();
        }
        SLC_CHECK(got == 1u && ev.kind == SLC_CQ_EVENT_COMMITTER_DONE &&
                  ev.op_ec == SLC_OK && ev.user_tag == 446u);
        SLC_CHECK(a0.load(std::memory_order_acquire) == 1);
        SLC_CHECK(a1.load(std::memory_order_acquire) == 1);

        SLC_CHECK(slc_committer_destroy(comm) == SLC_OK);
        SLC_CHECK(slc_cq_close(cq) == SLC_OK);
        SLC_CHECK(slc_cq_destroy(cq) == SLC_OK);
        SLC_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
    }
#endif
}

/* --------------------------------------------------------------------------
 * 5. RB5/B6: Timer thread safety (request_close -> OK, engine_destroy -> SELF_DESTROY)
 * -------------------------------------------------------------------------- */
void test_rb5_b6_timer_thread_safety() {
    /* Case 5a: ACTIVE expire callback calls slc_engine_request_close() -> SLC_OK */
    {
        slc_engine_t eng = make_engine(1u);
        slc_gate_t gate = make_gate_ex(eng, 100, 0, 0u, 0u, 0, SLC_DEADLINE_MODE_ACTIVE, 0u);
        slc_lease_token_t held = 0u;
        SLC_CHECK(slc_gate_acquire_sync(gate, nullptr, 0u, SLC_LANE_FAST, 100, &held) == SLC_OK);

        struct Ctx {
            slc_engine_t eng;
            std::mutex mu{};
            std::condition_variable cv{};
            bool done = false;
            slc_err_t rc{SLC_ERR_INTERNAL};
        } ctx{eng, {}, {}, false, SLC_ERR_INTERNAL};

        auto cb = [](void* raw, slc_err_t ec, slc_lease_token_t) noexcept {
            auto* c = static_cast<Ctx*>(raw);
            SLC_CHECK(ec == SLC_ERR_DEADLINE_EXCEEDED);
            c->rc = slc_engine_request_close(c->eng);
            {
                std::lock_guard<std::mutex> lk(c->mu);
                c->done = true;
            }
            c->cv.notify_all();
        };

        slc_op_attrs_t attrs{};
        SLC_CHECK(slc_op_attrs_init(&attrs, sizeof(attrs)) == SLC_OK);
        attrs.queue_deadline_ms = 20u;
        slc_op_storage_t st{};
        slc_lease_token_t l = 0u;
        slc_op_t op = nullptr;
        SLC_CHECK(slc_gate_acquire_async_ex(gate, nullptr, 1u, SLC_LANE_FAST, 50, &attrs, &st,
                                            cb, &ctx, &l, &op) == SLC_PENDING);

        {
            std::unique_lock<std::mutex> lk(ctx.mu);
            SLC_CHECK(ctx.cv.wait_for(lk, std::chrono::seconds(5), [&] { return ctx.done; }));
        }
        SLC_CHECK(ctx.rc == SLC_OK);
        SLC_CHECK(slc_gate_release(gate, held) == SLC_OK);
        SLC_CHECK(slc_gate_destroy(gate) == SLC_OK);
        SLC_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
    }

    /* Case 5b: ACTIVE expire callback releases lease, then attempts slc_gate_destroy()
     * (-> WOULD_DEADLOCK) and slc_engine_destroy() (-> SELF_DESTROY); main thread destroys both cleanly. */
    {
        slc_engine_t eng = make_engine(1u);
        slc_gate_t gate = make_gate_ex(eng, 100, 0, 0u, 0u, 0, SLC_DEADLINE_MODE_ACTIVE, 0u);
        slc_lease_token_t held = 0u;
        SLC_CHECK(slc_gate_acquire_sync(gate, nullptr, 0u, SLC_LANE_FAST, 100, &held) == SLC_OK);

        struct Ctx {
            slc_engine_t eng;
            slc_gate_t gate;
            slc_lease_token_t held;
            std::mutex mu{};
            std::condition_variable cv{};
            bool done = false;
            slc_err_t gate_destroy_rc{SLC_ERR_INTERNAL};
            slc_err_t eng_destroy_rc{SLC_ERR_INTERNAL};
        } ctx{eng, gate, held, {}, {}, false, SLC_ERR_INTERNAL, SLC_ERR_INTERNAL};

        auto cb = [](void* raw, slc_err_t ec, slc_lease_token_t) noexcept {
            auto* c = static_cast<Ctx*>(raw);
            SLC_CHECK(ec == SLC_ERR_DEADLINE_EXCEEDED);
            SLC_CHECK(slc_gate_release(c->gate, c->held) == SLC_OK);
            c->gate_destroy_rc = slc_gate_destroy(c->gate);
            c->eng_destroy_rc = slc_engine_destroy(c->eng, 1000u);
            {
                std::lock_guard<std::mutex> lk(c->mu);
                c->done = true;
            }
            c->cv.notify_all();
        };

        slc_op_attrs_t attrs{};
        SLC_CHECK(slc_op_attrs_init(&attrs, sizeof(attrs)) == SLC_OK);
        attrs.queue_deadline_ms = 20u;
        slc_op_storage_t st{};
        slc_lease_token_t l = 0u;
        slc_op_t op = nullptr;
        SLC_CHECK(slc_gate_acquire_async_ex(gate, nullptr, 1u, SLC_LANE_FAST, 50, &attrs, &st,
                                            cb, &ctx, &l, &op) == SLC_PENDING);

        {
            std::unique_lock<std::mutex> lk(ctx.mu);
            SLC_CHECK(ctx.cv.wait_for(lk, std::chrono::seconds(5), [&] { return ctx.done; }));
        }
        SLC_CHECK(ctx.gate_destroy_rc == SLC_ERR_WOULD_DEADLOCK);
        SLC_CHECK(ctx.eng_destroy_rc == SLC_ERR_SELF_DESTROY);
        /* Gate and Engine are still intact and destroyed cleanly on main thread */
        SLC_CHECK(slc_gate_destroy(gate) == SLC_OK);
        SLC_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
    }

#if defined(SLUICE_ENABLE_TEST_HOOKS)
    /* Case 5c (Hooks, MAJOR-06): Deterministic outer-thread cancel_target_sync() wait window */
    {
        slc_engine_t eng = make_engine(1u);
        slc_gate_t gate = make_gate_ex(eng, 100, 0, 0u, 0u, 0, SLC_DEADLINE_MODE_ACTIVE, 0u);
        slc_lease_token_t held = 0u;
        SLC_CHECK(slc_gate_acquire_sync(gate, nullptr, 0u, SLC_LANE_FAST, 100, &held) == SLC_OK);

        slc_op_attrs_t attrs{};
        SLC_CHECK(slc_op_attrs_init(&attrs, sizeof(attrs)) == SLC_OK);
        attrs.queue_deadline_ms = 20u;
        slc_op_storage_t st{};
        slc_lease_token_t l = 0u;
        slc_op_t op = nullptr;
        auto noop_cb = [](void*, slc_err_t, slc_lease_token_t) noexcept {};

        g_timer_fire_filter.store(nullptr, std::memory_order_release);
        g_timer_fire_pause.arm();
        SLC_CHECK(slc_gate_acquire_async_ex(gate, nullptr, 1u, SLC_LANE_FAST, 50, &attrs, &st,
                                            noop_cb, nullptr, &l, &op) == SLC_PENDING);
        g_timer_fire_pause.wait_entered();

        /* Timer thread is inside firing_target_ == gate, before on_deadline_timer().
         * Cancel the queued op and release held lease so gate is completely idle (0/0/0),
         * then call slc_gate_destroy(gate) on an outer thread — it MUST block in cancel_target_sync! */
        SLC_CHECK(slc_op_cancel(op));
        SLC_CHECK(slc_gate_release(gate, held) == SLC_OK);

        g_timer_cancel_sync_wait_entered.store(false, std::memory_order_release);
        std::atomic<bool> destroy_done{false};
        std::thread t_destroy([&] {
            SLC_CHECK(slc_gate_destroy(gate) == SLC_OK);
            destroy_done.store(true, std::memory_order_release);
        });
        while (!g_timer_cancel_sync_wait_entered.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
        SLC_CHECK(!destroy_done.load(std::memory_order_acquire));
        /* R6-m2: Gate is claimed (destroying_ == true) and guaranteed alive while paused in
         * cancel_target_sync; a second destroy() from another thread MUST return SLC_ERR_BUSY. */
        SLC_CHECK(slc_gate_destroy(gate) == SLC_ERR_BUSY);

        g_timer_fire_pause.release();
        t_destroy.join();
        SLC_CHECK(destroy_done.load(std::memory_order_acquire));
        SLC_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
    }

    /* Case 5d (Hooks, MAJOR-06): Same-op cancel vs ACTIVE expire race (both winners deterministically) */
    for (int cancel_wins : {1, 0}) {
        slc_engine_t eng = make_engine(1u);
        slc_cq_t cq = nullptr;
        SLC_CHECK(slc_cq_create(nullptr, &cq) == SLC_OK);
        slc_gate_t gate = make_gate_ex(eng, 100, 0, 0u, 0u, 0, SLC_DEADLINE_MODE_ACTIVE, 0u);
        slc_lease_token_t held = 0u;
        SLC_CHECK(slc_gate_acquire_sync(gate, nullptr, 0u, SLC_LANE_FAST, 100, &held) == SLC_OK);

        slc_op_attrs_t attrs{};
        SLC_CHECK(slc_op_attrs_init(&attrs, sizeof(attrs)) == SLC_OK);
        attrs.cq_or_null = cq;
        attrs.queue_deadline_ms = 20u;
        attrs.user_tag = cancel_wins ? 5501u : 5502u;
        slc_op_storage_t st{};
        slc_lease_token_t l = 0u;
        slc_op_t op = nullptr;

        g_timer_fire_filter.store(nullptr, std::memory_order_release);
        g_timer_fire_pause.arm();
        SLC_CHECK(slc_gate_acquire_async_ex(gate, nullptr, 1u, SLC_LANE_FAST, 50, &attrs, &st,
                                            nullptr, nullptr, &l, &op) == SLC_PENDING);
        if (cancel_wins) {
            g_timer_fire_pause.wait_entered();
            SLC_CHECK(slc_op_cancel(op));
            g_timer_fire_pause.release();
        } else {
            /* Deterministically pin cancel AFTER acquiring kCancelStep pin and BEFORE owner->mu_,
             * then let timer expire win Queued -> Completing while cancel holds the pin (MAJOR-06). */
            g_cancel_after_pin_op.store(op, std::memory_order_release);
            g_cancel_after_pin_pause.arm();
            std::atomic<bool> cancel_rc{true};
            std::thread t_cancel([&] {
                cancel_rc.store(slc_op_cancel(op), std::memory_order_release);
            });
            g_cancel_after_pin_pause.wait_entered();
            g_timer_fire_pause.wait_entered();
            g_timer_fire_pause.release();

            /* Wait until on_deadline_timer() has won Queued -> Completing (total_deadline_expired == 1)
             * while t_cancel is still holding its kCancelStep pin! */
            auto until = std::chrono::steady_clock::now() + std::chrono::seconds(5);
            for (;;) {
                slc_gate_stats_t gs_mid{};
                gs_mid.struct_size = static_cast<uint32_t>(sizeof(gs_mid));
                gs_mid.abi_version = SLC_GATE_STATS_ABI_VERSION;
                SLC_CHECK(slc_gate_get_stats(gate, &gs_mid) == SLC_OK);
                if (gs_mid.total_deadline_expired == 1u) {
                    break;
                }
                SLC_CHECK(std::chrono::steady_clock::now() < until);
                std::this_thread::yield();
            }

            /* Release cancel: it must see non-Queued phase, release kCancelStep pin, and return false,
             * allowing retire_op_to_done() to complete and enqueue DEADLINE_EXCEEDED! */
            g_cancel_after_pin_pause.release();
            g_cancel_after_pin_op.store(nullptr, std::memory_order_release);
            t_cancel.join();
            SLC_CHECK(!cancel_rc.load(std::memory_order_acquire));

            slc_cq_event_t ev{};
            uint32_t fl = 0u;
            until = std::chrono::steady_clock::now() + std::chrono::seconds(5);
            while (slc_cq_drain(cq, &ev, 1u, &fl) == 0u) {
                SLC_CHECK(std::chrono::steady_clock::now() < until);
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
            SLC_CHECK(ev.kind == SLC_CQ_EVENT_GATE && ev.op_ec == SLC_ERR_DEADLINE_EXCEEDED &&
                      ev.user_tag == 5502u && ev.lease == 0u);
        }

        if (cancel_wins) {
            slc_cq_event_t ev{};
            uint32_t fl = 0u;
            SLC_CHECK(slc_cq_drain(cq, &ev, 1u, &fl) == 1u);
            SLC_CHECK(ev.kind == SLC_CQ_EVENT_GATE && ev.op_ec == SLC_ERR_CANCELLED &&
                      ev.user_tag == 5501u && ev.lease == 0u);
        }

        /* Ensure no duplicate event and exact ledger accounting */
        SLC_CHECK(slc_gate_release(gate, held) == SLC_OK);
        slc_cq_event_t extra{};
        uint32_t fl = 0u;
        SLC_CHECK(slc_cq_drain(cq, &extra, 1u, &fl) == 0u);

        slc_gate_stats_t gs{};
        gs.struct_size = static_cast<uint32_t>(sizeof(gs));
        gs.abi_version = SLC_GATE_STATS_ABI_VERSION;
        SLC_CHECK(slc_gate_get_stats(gate, &gs) == SLC_OK);
        SLC_CHECK(gs.total_cancellations == (cancel_wins ? 1u : 0u));
        SLC_CHECK(gs.total_deadline_expired == (cancel_wins ? 0u : 1u));

        SLC_CHECK(slc_gate_destroy(gate) == SLC_OK);
        SLC_CHECK(slc_cq_close(cq) == SLC_OK);
        SLC_CHECK(slc_cq_destroy(cq) == SLC_OK);
        SLC_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
    }
#endif
}

/* --------------------------------------------------------------------------
 * 6. B5: ACTIVE 10->20->100 re-arming & release() never grants expired op
 * -------------------------------------------------------------------------- */
void test_b5_active_deadline_rearm_and_no_zombie() {
    /* Case 6a: Real-time ACTIVE 25 -> 60 -> 2000 (works in both Release & Hooks) */
    {
        slc_engine_t eng = make_engine(1u);
        slc_cq_t cq = nullptr;
        SLC_CHECK(slc_cq_create(nullptr, &cq) == SLC_OK);
        slc_gate_t gate = make_gate_ex(eng, 100, 0, 0u, 0u, 0, SLC_DEADLINE_MODE_ACTIVE, 0u);
        slc_lease_token_t held = 0u;
        SLC_CHECK(slc_gate_acquire_sync(gate, nullptr, 0u, SLC_LANE_FAST, 100, &held) == SLC_OK);

        slc_op_storage_t st10{}, st20{}, st100{};
        slc_lease_token_t l1 = 0u, l2 = 0u, l3 = 0u;
        slc_op_t op1 = nullptr, op2 = nullptr, op3 = nullptr;

        slc_op_attrs_t a{};
        SLC_CHECK(slc_op_attrs_init(&a, sizeof(a)) == SLC_OK);
        a.cq_or_null = cq;

#if defined(SLUICE_ENABLE_TEST_HOOKS)
        /* Fix virtual clock BEFORE submitting op10/op20 so op20 (30120) can NEVER expire
         * prematurely before op100 upsert verification (MAJOR-07). */
        g_virtual_now_ms.store(30000u, std::memory_order_release);
        g_use_virtual_clock.store(true, std::memory_order_release);
#endif
        a.queue_deadline_ms = 25u;
        a.user_tag = 10u;
        SLC_CHECK(slc_gate_acquire_async_ex(gate, nullptr, 1u, SLC_LANE_FAST, 50, &a, &st10,
                                            nullptr, nullptr, &l1, &op1) == SLC_PENDING);

        a.queue_deadline_ms = 120u;
        a.user_tag = 20u;
        SLC_CHECK(slc_gate_acquire_async_ex(gate, nullptr, 2u, SLC_LANE_FAST, 50, &a, &st20,
                                            nullptr, nullptr, &l2, &op2) == SLC_PENDING);

#if defined(SLUICE_ENABLE_TEST_HOOKS)
        /* Advance virtual clock past op10 (30025) ONLY; op20 (30120) remains strictly in future */
        g_virtual_now_ms.store(30050u, std::memory_order_release);
#endif
        /* Wait for op10 to expire (re-arming op20's 120ms deadline on the timer heap) */
        slc_cq_event_t ev{};
        uint32_t fl = 0u;
        auto deadline_wait = std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (slc_cq_drain(cq, &ev, 1u, &fl) == 0u) {
            SLC_CHECK(std::chrono::steady_clock::now() < deadline_wait);
            std::this_thread::sleep_for(std::chrono::milliseconds(2));
        }
        SLC_CHECK(ev.kind == SLC_CQ_EVENT_GATE && ev.op_ec == SLC_ERR_DEADLINE_EXCEEDED &&
                  ev.user_tag == 10u);

        /* Now enqueue op100 with much longer deadline; must NOT overwrite armed op20 deadline. */
#if defined(SLUICE_ENABLE_TEST_HOOKS)
        const uint64_t upserts_before_100 = g_timer_upsert_calls.load(std::memory_order_relaxed);
#endif
        a.queue_deadline_ms = 5000u;
        a.user_tag = 100u;
        SLC_CHECK(slc_gate_acquire_async_ex(gate, nullptr, 3u, SLC_LANE_FAST, 50, &a, &st100,
                                            nullptr, nullptr, &l3, &op3) == SLC_PENDING);
#if defined(SLUICE_ENABLE_TEST_HOOKS)
        /* Long deadline MUST NOT trigger an upsert that overwrites the armed shorter deadline */
        SLC_CHECK(g_timer_upsert_calls.load(std::memory_order_relaxed) == upserts_before_100);
        /* Advance virtual clock past op20 (30120) while op100 (35050) stays alive */
        g_virtual_now_ms.store(30200u, std::memory_order_release);
#endif

        /* op20 must expire promptly (well before 5000ms) */
        auto t_start = std::chrono::steady_clock::now();
        while (slc_cq_drain(cq, &ev, 1u, &fl) == 0u) {
            SLC_CHECK(std::chrono::steady_clock::now() - t_start < std::chrono::seconds(2));
            std::this_thread::sleep_for(std::chrono::milliseconds(2));
        }
        SLC_CHECK(ev.kind == SLC_CQ_EVENT_GATE && ev.op_ec == SLC_ERR_DEADLINE_EXCEEDED &&
                  ev.user_tag == 20u);

        /* Release held lease -> op100 gets granted SLC_OK (still before virtual deadline 35050) */
        SLC_CHECK(slc_gate_release(gate, held) == SLC_OK);
#if defined(SLUICE_ENABLE_TEST_HOOKS)
        g_use_virtual_clock.store(false, std::memory_order_release);
#endif
        SLC_CHECK(slc_cq_drain(cq, &ev, 1u, &fl) == 1u);
        SLC_CHECK(ev.kind == SLC_CQ_EVENT_GATE && ev.op_ec == SLC_OK && ev.user_tag == 100u &&
                  ev.lease != 0u);
        SLC_CHECK(slc_gate_release(gate, ev.lease) == SLC_OK);

        SLC_CHECK(slc_gate_destroy(gate) == SLC_OK);
        SLC_CHECK(slc_cq_close(cq) == SLC_OK);
        SLC_CHECK(slc_cq_destroy(cq) == SLC_OK);
        SLC_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
    }

#if defined(SLUICE_ENABLE_TEST_HOOKS)
    /* Case 6b (Hooks): Virtual clock jumps past deadline before timer fires; release()
     * in BOTH ACTIVE and LAZY modes MUST expire the stale op and grant the fresh op. */
    for (uint32_t mode : {SLC_DEADLINE_MODE_LAZY, SLC_DEADLINE_MODE_ACTIVE}) {
        g_virtual_now_ms.store(10000u, std::memory_order_release);
        g_use_virtual_clock.store(true, std::memory_order_release);

        slc_engine_t eng = make_engine(1u);
        slc_cq_t cq = nullptr;
        SLC_CHECK(slc_cq_create(nullptr, &cq) == SLC_OK);
        slc_gate_t gate = make_gate_ex(eng, 100, 0, 0u, 0u, 0, mode, 0u);
        slc_lease_token_t held = 0u;
        SLC_CHECK(slc_gate_acquire_sync(gate, nullptr, 0u, SLC_LANE_FAST, 100, &held) == SLC_OK);

        slc_op_attrs_t a{};
        SLC_CHECK(slc_op_attrs_init(&a, sizeof(a)) == SLC_OK);
        a.cq_or_null = cq;

        slc_op_storage_t st_exp{}, st_ok{};
        slc_lease_token_t l1 = 0u, l2 = 0u;
        slc_op_t op1 = nullptr, op2 = nullptr;

        /* In ACTIVE mode, arm timer barrier BEFORE jumping virtual clock so the timer thread is
         * provably held outside Gate::mu_ while release() independently expires op1 and grants op2
         * (MAJOR-07). */
        if (mode == SLC_DEADLINE_MODE_ACTIVE) {
            g_timer_fire_filter.store(nullptr, std::memory_order_release);
            g_timer_fire_pause.arm();
        }
        a.queue_deadline_ms = 10u;
        a.user_tag = 1u;
        SLC_CHECK(slc_gate_acquire_async_ex(gate, nullptr, 1u, SLC_LANE_FAST, 100, &a, &st_exp,
                                            nullptr, nullptr, &l1, &op1) == SLC_PENDING);

        a.queue_deadline_ms = 120000u;
        a.user_tag = 2u;
        SLC_CHECK(slc_gate_acquire_async_ex(gate, nullptr, 2u, SLC_LANE_FAST, 100, &a, &st_ok,
                                            nullptr, nullptr, &l2, &op2) == SLC_PENDING);

        g_virtual_now_ms.store(10000u + 65000u, std::memory_order_release);
        if (mode == SLC_DEADLINE_MODE_ACTIVE) {
            /* Wait until timer thread has woken and is parked OUTSIDE Gate::mu_! */
            g_timer_fire_pause.wait_entered();
        }
        SLC_CHECK(slc_gate_release(gate, held) == SLC_OK);

        slc_cq_event_t evs[4]{};
        uint32_t fl = 0u;
        size_t n = slc_cq_drain(cq, evs, 4u, &fl);
        SLC_CHECK(n == 2u);
        SLC_CHECK(evs[0].kind == SLC_CQ_EVENT_GATE && evs[0].user_tag == 1u &&
                  evs[0].op_ec == SLC_ERR_DEADLINE_EXCEEDED && evs[0].lease == 0u);
        SLC_CHECK(evs[1].kind == SLC_CQ_EVENT_GATE && evs[1].user_tag == 2u &&
                  evs[1].op_ec == SLC_OK && evs[1].lease != 0u);

        if (mode == SLC_DEADLINE_MODE_ACTIVE) {
            g_timer_fire_pause.release();
        }

        SLC_CHECK(slc_gate_release(gate, evs[1].lease) == SLC_OK);
        SLC_CHECK(slc_gate_destroy(gate) == SLC_OK);
        SLC_CHECK(slc_cq_close(cq) == SLC_OK);
        SLC_CHECK(slc_cq_destroy(cq) == SLC_OK);
        SLC_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);

        g_use_virtual_clock.store(false, std::memory_order_release);
    }
#endif
}

/* --------------------------------------------------------------------------
 * 7. M2: No-CQ-notify group drained_cv_ wakeup on on_op_delivered
 * -------------------------------------------------------------------------- */
void test_m2_no_cq_notify_drained_cv_wakeup() {
    slc_engine_t eng = make_engine(1u);
    slc_cq_t cq = nullptr;
    SLC_CHECK(slc_cq_create(nullptr, &cq) == SLC_OK);
    slc_gate_t gate = make_gate_ex(eng, 100, 0);
    slc_group_t grp = nullptr;
    SLC_CHECK(slc_group_create(eng, SLC_LANE_FAST, 0u, &grp) == SLC_OK);
    /* Intentionally NO slc_group_notify_on_drained registered on grp! */

    slc_lease_token_t held = 0u;
    SLC_CHECK(slc_gate_acquire_sync(gate, nullptr, 0u, SLC_LANE_FAST, 100, &held) == SLC_OK);

    slc_op_attrs_t attrs{};
    SLC_CHECK(slc_op_attrs_init(&attrs, sizeof(attrs)) == SLC_OK);
    attrs.cq_or_null = cq;
    attrs.user_tag = 42u;
    slc_op_storage_t st{};
    slc_lease_token_t l = 0u;
    slc_op_t op = nullptr;
    SLC_CHECK(slc_gate_acquire_async_ex(gate, grp, 1u, SLC_LANE_FAST, 50, &attrs, &st,
                                        nullptr, nullptr, &l, &op) == SLC_PENDING);
    SLC_CHECK(slc_group_seal(grp) == SLC_OK);

#if defined(SLUICE_ENABLE_TEST_HOOKS)
    arm_cq_push_mid_pause();
#endif
    std::thread t_rel([&] { SLC_CHECK(slc_gate_release(gate, held) == SLC_OK); });

#if defined(SLUICE_ENABLE_TEST_HOOKS)
    wait_cq_push_mid_entered();
#endif

#if defined(SLUICE_ENABLE_TEST_HOOKS)
    g_group_destroy_wait_entered.store(false, std::memory_order_release);
#endif
    std::atomic<bool> destroy_finished{false};
    std::thread t_destroy([&] {
        SLC_CHECK(slc_group_destroy(grp) == SLC_OK);
        destroy_finished.store(true, std::memory_order_release);
    });

#if defined(SLUICE_ENABLE_TEST_HOOKS)
    /* Deterministic handshake (MAJOR-08): wait until t_destroy is provably inside
     * while (undelivered_group_ops_ > 0u) right before drained_cv_.wait(mu_). */
    while (!g_group_destroy_wait_entered.load(std::memory_order_acquire)) {
        std::this_thread::yield();
    }
    SLC_CHECK(!destroy_finished.load(std::memory_order_acquire));
    release_cq_push_mid();
#endif

    t_rel.join();
    t_destroy.join();
    SLC_CHECK(destroy_finished.load(std::memory_order_acquire));

    slc_cq_event_t ev{};
    uint32_t fl = 0u;
    SLC_CHECK(slc_cq_drain(cq, &ev, 1u, &fl) == 1u);
    SLC_CHECK(ev.kind == SLC_CQ_EVENT_GATE);
#if defined(SLUICE_ENABLE_TEST_HOOKS)
    SLC_CHECK(ev.op_ec == SLC_OK && ev.lease != 0u);
    SLC_CHECK(slc_gate_release(gate, ev.lease) == SLC_OK);
#else
    SLC_CHECK(ev.op_ec == SLC_OK || ev.op_ec == SLC_ERR_CANCELLED);
    if (ev.op_ec == SLC_OK) {
        SLC_CHECK(ev.lease != 0u);
        SLC_CHECK(slc_gate_release(gate, ev.lease) == SLC_OK);
    } else {
        SLC_CHECK(ev.lease == 0u);
    }
#endif

    SLC_CHECK(slc_gate_destroy(gate) == SLC_OK);
    SLC_CHECK(slc_cq_close(cq) == SLC_OK);
    SLC_CHECK(slc_cq_destroy(cq) == SLC_OK);
    SLC_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
}

/* --------------------------------------------------------------------------
 * 8. RM1 / RN2: 0-ticket Open Group notify + admission priority (cancel vs Drained vs Sealed)
 * -------------------------------------------------------------------------- */
void test_rm1_rn2_group_lifecycle_and_admission() {
    /* RM1: 0-ticket Open Group with notify_on_drained: request_cancel + engine_request_close
     * do NOT transition Open -> Drained; explicit seal() does. */
    {
        slc_engine_t eng = make_engine(1u);
        slc_cq_t cq = nullptr;
        SLC_CHECK(slc_cq_create(nullptr, &cq) == SLC_OK);
        slc_group_t grp = nullptr;
        SLC_CHECK(slc_group_create(eng, SLC_LANE_FAST, 0u, &grp) == SLC_OK);

        slc_cq_node_t gnode{};
        SLC_CHECK(slc_cq_node_init(&gnode, sizeof(gnode)) == SLC_OK);
        SLC_CHECK(slc_group_notify_on_drained(grp, cq, &gnode, nullptr, 555u) == SLC_OK);

        SLC_CHECK(slc_group_request_cancel(grp, 0u, SLC_ERR_CANCELLED) == SLC_OK);
        SLC_CHECK(slc_engine_request_close(eng) == SLC_OK);

        slc_cq_event_t ev{};
        uint32_t fl = 0u;
        SLC_CHECK(slc_cq_drain(cq, &ev, 1u, &fl) == 0u);
        SLC_CHECK(slc_cq_destroy(cq) == SLC_ERR_BUSY);

        SLC_CHECK(slc_group_seal(grp) == SLC_OK);
        SLC_CHECK(slc_cq_drain(cq, &ev, 1u, &fl) == 1u);
        SLC_CHECK(ev.kind == SLC_CQ_EVENT_GROUP_DRAINED && ev.op_ec == SLC_ERR_CANCELLED &&
                  ev.user_tag == 555u);

        SLC_CHECK(slc_group_destroy(grp) == SLC_OK);
        SLC_CHECK(slc_cq_close(cq) == SLC_OK);
        SLC_CHECK(slc_cq_destroy(cq) == SLC_OK);
        SLC_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
    }

    /* RN2: Admission checks cancel watermark (term_reason) before Drained (BUSY),
     * and Sealed with active_tickets > 0 still admits in-flight ops. */
    {
        slc_engine_t eng = make_engine(1u);
        slc_gate_t gate = make_gate_ex(eng, 100, 0);

        /* Normal Drained -> SLC_ERR_BUSY */
        slc_group_t g_norm = nullptr;
        SLC_CHECK(slc_group_create(eng, SLC_LANE_FAST, 0u, &g_norm) == SLC_OK);
        SLC_CHECK(slc_group_seal(g_norm) == SLC_OK);
        slc_lease_token_t l = 0u;
        SLC_CHECK(slc_gate_acquire_sync(gate, g_norm, 0u, SLC_LANE_FAST, 10, &l) == SLC_ERR_BUSY);
        SLC_CHECK(slc_group_destroy(g_norm) == SLC_OK);

        /* Cancelled + Drained -> term_reason (e.g. SLC_ERR_TIMEOUT) */
        slc_group_t g_canc = nullptr;
        SLC_CHECK(slc_group_create(eng, SLC_LANE_FAST, 0u, &g_canc) == SLC_OK);
        SLC_CHECK(slc_group_request_cancel(g_canc, 0u, SLC_ERR_TIMEOUT) == SLC_OK);
        SLC_CHECK(slc_group_seal(g_canc) == SLC_OK);
        SLC_CHECK(slc_gate_acquire_sync(gate, g_canc, 0u, SLC_LANE_FAST, 10, &l) ==
                  SLC_ERR_TIMEOUT);
        SLC_CHECK(slc_group_destroy(g_canc) == SLC_OK);

        /* Sealed with active_tickets > 0 -> admits op */
        slc_group_t g_sealed = nullptr;
        SLC_CHECK(slc_group_create(eng, SLC_LANE_FAST, 0u, &g_sealed) == SLC_OK);

        struct TaskSync {
            std::mutex mu;
            std::condition_variable cv;
            bool entered = false;
            bool release = false;
        } ts;

        auto work = [](uint32_t, void*, void* raw) noexcept {
            auto* s = static_cast<TaskSync*>(raw);
            std::unique_lock<std::mutex> lk(s->mu);
            s->entered = true;
            s->cv.notify_all();
            s->cv.wait(lk, [&] { return s->release; });
        };

        SLC_CHECK(slc_group_submit(g_sealed, 0u, SLC_PRIO_P1_COMPUTE, nullptr, 0u, work, &ts,
                                   nullptr) == SLC_OK);
        {
            std::unique_lock<std::mutex> lk(ts.mu);
            ts.cv.wait(lk, [&] { return ts.entered; });
        }
        SLC_CHECK(slc_group_seal(g_sealed) == SLC_OK);

        /* Group is now Sealed (not Drained) with active_tickets == 1 -> gate acquire allowed */
        SLC_CHECK(slc_gate_acquire_sync(gate, g_sealed, 0u, SLC_LANE_FAST, 10, &l) == SLC_OK);
        SLC_CHECK(l != 0u);
        SLC_CHECK(slc_gate_release(gate, l) == SLC_OK);

        {
            std::lock_guard<std::mutex> lk(ts.mu);
            ts.release = true;
        }
        ts.cv.notify_all();
        SLC_CHECK(slc_group_wait_sync(g_sealed, nullptr, nullptr) == SLC_OK);
        SLC_CHECK(slc_group_destroy(g_sealed) == SLC_OK);

        SLC_CHECK(slc_gate_destroy(gate) == SLC_OK);
        SLC_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
    }
}

/* --------------------------------------------------------------------------
 * 9. B3: Real narrow malloc(32) / malloc(4) ASan buffer gate on all new versioned APIs
 * -------------------------------------------------------------------------- */
void test_b3_narrow_malloc_asan_gate() {
    slc_engine_t eng = make_engine(1u);
    slc_cq_t cq = nullptr;
    SLC_CHECK(slc_cq_create(nullptr, &cq) == SLC_OK);
    slc_gate_t gate = make_gate_ex(eng, 100, 0);
    slc_lane_t lane = make_lane_ex(eng, 1u);

    /* Real 32-byte malloc for slc_op_attrs_t prefix (includes cq_or_null, excludes user_tag) */
    void* narrow_32 = std::malloc(32u);
    SLC_CHECK(narrow_32 != nullptr);
    std::memset(narrow_32, 0, 32u);
    auto* attrs32 = static_cast<slc_op_attrs_t*>(narrow_32);
    SLC_CHECK(slc_op_attrs_init(attrs32, 32u) == SLC_OK);
    /* Write cq_or_null at offset 24 (within 32 bytes) */
    std::memcpy(static_cast<unsigned char*>(narrow_32) + offsetof(slc_op_attrs_t, cq_or_null),
                &cq, sizeof(cq));

    slc_lease_token_t held = 0u;
    SLC_CHECK(slc_gate_acquire_sync(gate, nullptr, 0u, SLC_LANE_FAST, 100, &held) == SLC_OK);

    slc_op_storage_t op_st{};
    slc_lease_token_t l_out = 0u;
    slc_op_t op = nullptr;
    SLC_CHECK(slc_gate_acquire_async_ex(gate, nullptr, 1u, SLC_LANE_FAST, 50, attrs32, &op_st,
                                        nullptr, (void*)(uintptr_t)0xAAu, &l_out, &op) ==
              SLC_PENDING);
    SLC_CHECK(slc_gate_release(gate, held) == SLC_OK);

    slc_cq_event_t ev{};
    uint32_t fl = 0u;
    SLC_CHECK(slc_cq_drain(cq, &ev, 1u, &fl) == 1u);
    SLC_CHECK(ev.kind == SLC_CQ_EVENT_GATE && ev.op_ec == SLC_OK &&
              ev.user_ctx == (void*)(uintptr_t)0xAAu && ev.user_tag == 0u);
    SLC_CHECK(slc_gate_release(gate, ev.lease) == SLC_OK);

    /* Also test narrow 32B attrs on slc_lane_run_async_ex on the QUEUED (SLC_PENDING) path */
    auto leaf_ok = [](uint32_t, void*, void*) noexcept -> slc_err_t { return SLC_OK; };
    slc_err_t leaf_rc = SLC_ERR_INTERNAL;
    {
        std::atomic<bool> lane_entered{false};
        std::atomic<bool> lane_release{false};
        struct HoldCtx {
            std::atomic<bool>* entered;
            std::atomic<bool>* release;
        } hctx{&lane_entered, &lane_release};
        auto hold_leaf = [](uint32_t, void*, void* raw) noexcept -> slc_err_t {
            auto* c = static_cast<HoldCtx*>(raw);
            c->entered->store(true, std::memory_order_release);
            while (!c->release->load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            return SLC_OK;
        };
        std::thread holder([&] {
            slc_err_t hrc = SLC_OK;
            SLC_CHECK(slc_lane_run_sync(lane, nullptr, 0u, SLC_LANE_FAST, hold_leaf, &hctx,
                                        &hrc) == SLC_OK);
        });
        while (!lane_entered.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
        SLC_CHECK(slc_lane_run_async_ex(lane, nullptr, 1u, SLC_LANE_FAST, attrs32, &op_st, leaf_ok,
                                        nullptr, nullptr, (void*)(uintptr_t)0xBBu, &leaf_rc,
                                        &op) == SLC_PENDING);
        lane_release.store(true, std::memory_order_release);
        holder.join();

        slc_cq_event_t lev{};
        uint32_t lfl = 0u;
        SLC_CHECK(slc_cq_drain(cq, &lev, 1u, &lfl) == 1u);
        SLC_CHECK(lev.kind == SLC_CQ_EVENT_LANE && lev.op_ec == SLC_OK &&
                  lev.leaf_rc == SLC_OK && lev.user_ctx == (void*)(uintptr_t)0xBBu &&
                  lev.user_tag == 0u);
    }
    std::free(narrow_32);

    /* Real 4-byte malloc with invalid struct_size = 4 (ASan must catch any read past byte 4) */
    uint32_t* bad4 = static_cast<uint32_t*>(std::malloc(4u));
    SLC_CHECK(bad4 != nullptr);
    *bad4 = 4u;

    SLC_CHECK(slc_cq_options_init(reinterpret_cast<slc_cq_options_t*>(bad4), 4u) ==
              SLC_ERR_ABI_MISMATCH);
    SLC_CHECK(slc_op_attrs_init(reinterpret_cast<slc_op_attrs_t*>(bad4), 4u) ==
              SLC_ERR_ABI_MISMATCH);
    SLC_CHECK(slc_gate_options_init(reinterpret_cast<slc_gate_options_t*>(bad4), 4u) ==
              SLC_ERR_ABI_MISMATCH);
    SLC_CHECK(slc_lane_options_init(reinterpret_cast<slc_lane_options_t*>(bad4), 4u) ==
              SLC_ERR_ABI_MISMATCH);

    slc_cq_t out_cq = nullptr;
    SLC_CHECK(slc_cq_create(reinterpret_cast<const slc_cq_options_t*>(bad4), &out_cq) ==
              SLC_ERR_ABI_MISMATCH);
    slc_gate_t out_gate = nullptr;
    SLC_CHECK(slc_gate_create_ex(eng, reinterpret_cast<const slc_gate_options_t*>(bad4),
                                 &out_gate) == SLC_ERR_ABI_MISMATCH);
    SLC_CHECK(slc_gate_acquire_async_ex(gate, nullptr, 1u, SLC_LANE_FAST, 10,
                                        reinterpret_cast<const slc_op_attrs_t*>(bad4), &op_st,
                                        nullptr, nullptr, &l_out, &op) == SLC_ERR_ABI_MISMATCH);
    slc_lane_t out_lane = nullptr;
    SLC_CHECK(slc_lane_create_ex(eng, reinterpret_cast<const slc_lane_options_t*>(bad4),
                                 &out_lane) == SLC_ERR_ABI_MISMATCH);
    /* Valid lane_options_t with 4-byte nested slc_lane_ops_t -> ABI_MISMATCH */
    {
        slc_lane_options_t lopts{};
        SLC_CHECK(slc_lane_options_init(&lopts, sizeof(lopts)) == SLC_OK);
        lopts.capacity_k = 1u;
        lopts.ops = reinterpret_cast<const slc_lane_ops_t*>(bad4);
        SLC_CHECK(slc_lane_create_ex(eng, &lopts, &out_lane) == SLC_ERR_ABI_MISMATCH);
    }
    SLC_CHECK(slc_lane_run_async_ex(lane, nullptr, 1u, SLC_LANE_FAST,
                                    reinterpret_cast<const slc_op_attrs_t*>(bad4), &op_st, leaf_ok,
                                    nullptr, nullptr, nullptr, &leaf_rc, &op) ==
              SLC_ERR_ABI_MISMATCH);
    SLC_CHECK(slc_gate_get_latency(gate, reinterpret_cast<slc_latency_hist_t*>(bad4)) ==
              SLC_ERR_ABI_MISMATCH);
    SLC_CHECK(slc_lane_get_latency(lane, reinterpret_cast<slc_latency_hist_t*>(bad4), nullptr) ==
              SLC_ERR_ABI_MISMATCH);
    SLC_CHECK(slc_lane_get_latency(lane, nullptr, reinterpret_cast<slc_latency_hist_t*>(bad4)) ==
              SLC_ERR_ABI_MISMATCH);
    /* Valid first hist + invalid 4B second hist must fail atomically without clobbering first */
    {
        slc_latency_hist_t valid_h{};
        std::memset(&valid_h, 0xA5, sizeof(valid_h));
        valid_h.struct_size = static_cast<uint32_t>(sizeof(valid_h));
        valid_h.abi_version = SLC_ABI_VERSION_1_3;
        slc_latency_hist_t snapshot = valid_h;
        SLC_CHECK(slc_lane_get_latency(lane, &valid_h,
                                       reinterpret_cast<slc_latency_hist_t*>(bad4)) ==
                  SLC_ERR_ABI_MISMATCH);
        SLC_CHECK(std::memcmp(&valid_h, &snapshot, sizeof(valid_h)) == 0);
    }

    /* Extra validation: opts == NULL, clamp_oversized == 2 */
    SLC_CHECK(slc_gate_create_ex(eng, nullptr, &out_gate) == SLC_ERR_INVALID_ARG);
    SLC_CHECK(slc_lane_create_ex(eng, nullptr, &out_lane) == SLC_ERR_INVALID_ARG);
    slc_gate_options_t bad_gopts{};
    SLC_CHECK(slc_gate_options_init(&bad_gopts, sizeof(bad_gopts)) == SLC_OK);
    bad_gopts.total_bytes = 100;
    bad_gopts.clamp_oversized = 2u;
    SLC_CHECK(slc_gate_create_ex(eng, &bad_gopts, &out_gate) == SLC_ERR_INVALID_ARG);

    std::free(bad4);
    SLC_CHECK(slc_lane_destroy(lane) == SLC_OK);
    SLC_CHECK(slc_gate_destroy(gate) == SLC_OK);
    SLC_CHECK(slc_cq_close(cq) == SLC_OK);
    SLC_CHECK(slc_cq_destroy(cq) == SLC_OK);
    SLC_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
}

/* --------------------------------------------------------------------------
 * 11. Overload fast-reject, Slow flood preserving Fast, U128 saturation,
 *     and request_cancel(-16) non-underflow
 * -------------------------------------------------------------------------- */
void test_overload_u128_and_cancel_dl_code() {
    slc_engine_t eng = make_engine(1u);
    slc_cq_t cq = nullptr;
    SLC_CHECK(slc_cq_create(nullptr, &cq) == SLC_OK);

    /* Case 11a: max_waiters_total=3, max_waiters_slow=1, max_queued_bytes=120 */
    {
        slc_gate_t gate = make_gate_ex(eng, 100, 0, 3u, 1u, 120, SLC_DEADLINE_MODE_LAZY, 0u);
        slc_lease_token_t held = 0u;
        SLC_CHECK(slc_gate_acquire_sync(gate, nullptr, 0u, SLC_LANE_FAST, 100, &held) == SLC_OK);

        slc_op_attrs_t a{};
        SLC_CHECK(slc_op_attrs_init(&a, sizeof(a)) == SLC_OK);
        a.cq_or_null = cq;

        slc_op_storage_t st1{}, st2{}, st3{}, st4{};
        slc_lease_token_t l = 0u;
        slc_op_t op1 = nullptr, op2 = nullptr, op3 = nullptr, op4 = nullptr;

        /* 1st Slow waiter accepted (slow_q=1, total=1, queued_bytes=40) */
        SLC_CHECK(slc_gate_acquire_async_ex(gate, nullptr, 1u, SLC_LANE_SLOW, 40, &a, &st1,
                                            nullptr, nullptr, &l, &op1) == SLC_PENDING);
        /* 2nd Slow waiter hits max_waiters_slow=1 -> OVERLOADED */
        SLC_CHECK(slc_gate_acquire_async_ex(gate, nullptr, 2u, SLC_LANE_SLOW, 40, &a, &st2,
                                            nullptr, nullptr, &l, &op2) == SLC_ERR_OVERLOADED);
        SLC_CHECK(op2 == nullptr);

        /* Fast waiter still accepted under Slow flood! (total=2, queued_bytes=80) */
        SLC_CHECK(slc_gate_acquire_async_ex(gate, nullptr, 3u, SLC_LANE_FAST, 40, &a, &st2,
                                            nullptr, nullptr, &l, &op2) == SLC_PENDING);

        /* Fast waiter with 50 bytes hits max_queued_bytes=120 (80+50 > 120) -> OVERLOADED */
        SLC_CHECK(slc_gate_acquire_async_ex(gate, nullptr, 4u, SLC_LANE_FAST, 50, &a, &st3,
                                            nullptr, nullptr, &l, &op3) == SLC_ERR_OVERLOADED);

        /* Fast waiter with 40 bytes fits (total=3, queued_bytes=120) */
        SLC_CHECK(slc_gate_acquire_async_ex(gate, nullptr, 5u, SLC_LANE_FAST, 40, &a, &st3,
                                            nullptr, nullptr, &l, &op3) == SLC_PENDING);

        /* 4th waiter hits max_waiters_total=3 -> OVERLOADED */
        SLC_CHECK(slc_gate_acquire_async_ex(gate, nullptr, 6u, SLC_LANE_FAST, 0, &a, &st4,
                                            nullptr, nullptr, &l, &op4) == SLC_ERR_OVERLOADED);

        slc_gate_stats_t gs{};
        gs.struct_size = static_cast<uint32_t>(sizeof(gs));
        gs.abi_version = SLC_GATE_STATS_ABI_VERSION;
        SLC_CHECK(slc_gate_get_stats(gate, &gs) == SLC_OK);
        SLC_CHECK(gs.total_overloaded == 3u);
        SLC_CHECK(gs.queued_fast == 2u && gs.queued_slow == 1u && gs.queued_bytes == 120);

        SLC_CHECK(slc_op_cancel(op1));
        SLC_CHECK(slc_op_cancel(op2));
        SLC_CHECK(slc_op_cancel(op3));
        slc_cq_event_t evs[4]{};
        uint32_t fl = 0u;
        SLC_CHECK(slc_cq_drain(cq, evs, 4u, &fl) == 3u);

        SLC_CHECK(slc_gate_release(gate, held) == SLC_OK);
        SLC_CHECK(slc_gate_destroy(gate) == SLC_OK);
    }

    /* Case 11b: U128 queued_bytes carry past UINT64_MAX, borrow back to exact value, and near-INT64_MAX cap */
    {
        const int64_t huge = INT64_MAX - 16;
        slc_gate_t gate = make_gate_ex(eng, huge, 0, 0u, 0u, 0, SLC_DEADLINE_MODE_LAZY, 0u);
        slc_lease_token_t held = 0u;
        SLC_CHECK(slc_gate_acquire_sync(gate, nullptr, 0u, SLC_LANE_FAST, huge, &held) == SLC_OK);

        slc_op_attrs_t a{};
        SLC_CHECK(slc_op_attrs_init(&a, sizeof(a)) == SLC_OK);
        a.cq_or_null = cq;

        slc_op_storage_t st1{}, st2{}, st3{}, st4{};
        slc_lease_token_t l = 0u;
        slc_op_t op1 = nullptr, op2 = nullptr, op3 = nullptr, op4 = nullptr;
        const int64_t half_plus = (INT64_MAX / 2) + 1000;
        /* 4 * half_plus > UINT64_MAX: forces U128.hi carry == 1 */
        SLC_CHECK(slc_gate_acquire_async_ex(gate, nullptr, 1u, SLC_LANE_FAST, half_plus, &a, &st1,
                                            nullptr, nullptr, &l, &op1) == SLC_PENDING);
        SLC_CHECK(slc_gate_acquire_async_ex(gate, nullptr, 2u, SLC_LANE_FAST, half_plus, &a, &st2,
                                            nullptr, nullptr, &l, &op2) == SLC_PENDING);
        SLC_CHECK(slc_gate_acquire_async_ex(gate, nullptr, 3u, SLC_LANE_FAST, half_plus, &a, &st3,
                                            nullptr, nullptr, &l, &op3) == SLC_PENDING);
        SLC_CHECK(slc_gate_acquire_async_ex(gate, nullptr, 4u, SLC_LANE_FAST, half_plus, &a, &st4,
                                            nullptr, nullptr, &l, &op4) == SLC_PENDING);

        slc_gate_stats_t gs{};
        gs.struct_size = static_cast<uint32_t>(sizeof(gs));
        gs.abi_version = SLC_GATE_STATS_ABI_VERSION;
        SLC_CHECK(slc_gate_get_stats(gate, &gs) == SLC_OK);
        SLC_CHECK(gs.queued_bytes == INT64_MAX);

        /* Step-by-step cancel verifies U128.hi borrow and exact recovery before reaching 0 */
        SLC_CHECK(slc_op_cancel(op1));
        SLC_CHECK(slc_gate_get_stats(gate, &gs) == SLC_OK);
        SLC_CHECK(gs.queued_bytes == INT64_MAX);
        SLC_CHECK(slc_op_cancel(op2));
        SLC_CHECK(slc_gate_get_stats(gate, &gs) == SLC_OK);
        SLC_CHECK(gs.queued_bytes == INT64_MAX);
        SLC_CHECK(slc_op_cancel(op3));
        SLC_CHECK(slc_gate_get_stats(gate, &gs) == SLC_OK);
        SLC_CHECK(gs.queued_bytes == half_plus);
        SLC_CHECK(slc_op_cancel(op4));
        slc_cq_event_t evs[4]{};
        uint32_t fl = 0u;
        SLC_CHECK(slc_cq_drain(cq, evs, 4u, &fl) == 4u);

        SLC_CHECK(slc_gate_get_stats(gate, &gs) == SLC_OK);
        SLC_CHECK(gs.queued_bytes == 0);

        SLC_CHECK(slc_gate_release(gate, held) == SLC_OK);
        SLC_CHECK(slc_gate_destroy(gate) == SLC_OK);

        /* Near-INT64_MAX positive max_queued_bytes overflow-safe fast-reject */
        slc_gate_t gcap = make_gate_ex(eng, huge, 0, 0u, 0u, INT64_MAX - 10,
                                       SLC_DEADLINE_MODE_LAZY, 0u);
        slc_lease_token_t hcap = 0u;
        SLC_CHECK(slc_gate_acquire_sync(gcap, nullptr, 0u, SLC_LANE_FAST, huge, &hcap) == SLC_OK);
        slc_op_storage_t c1{}, c2{};
        slc_op_t cop1 = nullptr, cop2 = nullptr;
        SLC_CHECK(slc_gate_acquire_async_ex(gcap, nullptr, 1u, SLC_LANE_FAST, half_plus, &a, &c1,
                                            nullptr, nullptr, &l, &cop1) == SLC_PENDING);
        SLC_CHECK(slc_gate_acquire_async_ex(gcap, nullptr, 2u, SLC_LANE_FAST, half_plus, &a, &c2,
                                            nullptr, nullptr, &l, &cop2) == SLC_ERR_OVERLOADED);
        SLC_CHECK(slc_op_cancel(cop1));
        SLC_CHECK(slc_cq_drain(cq, evs, 4u, &fl) == 1u);
        SLC_CHECK(slc_gate_release(gcap, hcap) == SLC_OK);
        SLC_CHECK(slc_gate_destroy(gcap) == SLC_OK);
    }

    /* Case 11c: request_cancel(SLC_ERR_DEADLINE_EXCEEDED) on non-deadline op must NOT
     * underflow active_deadline_ops_ and must count in total_cancellations, not expired. */
    {
        slc_gate_t gate = make_gate_ex(eng, 100, 0);
        slc_group_t grp = nullptr;
        SLC_CHECK(slc_group_create(eng, SLC_LANE_FAST, 0u, &grp) == SLC_OK);
        slc_lease_token_t held = 0u;
        SLC_CHECK(slc_gate_acquire_sync(gate, nullptr, 0u, SLC_LANE_FAST, 100, &held) == SLC_OK);

        slc_op_attrs_t a{};
        SLC_CHECK(slc_op_attrs_init(&a, sizeof(a)) == SLC_OK);
        a.cq_or_null = cq;
        slc_op_storage_t st{};
        slc_lease_token_t l = 0u;
        slc_op_t op = nullptr;
        SLC_CHECK(slc_gate_acquire_async_ex(gate, grp, 1u, SLC_LANE_FAST, 50, &a, &st,
                                            nullptr, nullptr, &l, &op) == SLC_PENDING);

        SLC_CHECK(slc_group_request_cancel(grp, 0u, SLC_ERR_DEADLINE_EXCEEDED) == SLC_OK);
        SLC_CHECK(slc_group_seal(grp) == SLC_OK);

        slc_cq_event_t ev{};
        uint32_t fl = 0u;
        SLC_CHECK(slc_cq_drain(cq, &ev, 1u, &fl) == 1u);
        SLC_CHECK(ev.op_ec == SLC_ERR_DEADLINE_EXCEEDED);

        slc_gate_stats_t gs{};
        gs.struct_size = static_cast<uint32_t>(sizeof(gs));
        gs.abi_version = SLC_GATE_STATS_ABI_VERSION;
        SLC_CHECK(slc_gate_get_stats(gate, &gs) == SLC_OK);
        SLC_CHECK(gs.total_cancellations == 1u);
        SLC_CHECK(gs.total_deadline_expired == 0u);

        SLC_CHECK(slc_group_destroy(grp) == SLC_OK);
        /* Verify active_deadline_ops_ did not underflow (MAJOR-09): enqueue a DEADLINE-bearing
         * successor, advance past its deadline, release held lease, and assert DEADLINE_EXCEEDED
         * with lease == 0 (if active_deadline_ops_ had wrapped to SIZE_MAX then 0, deadline check
         * would be skipped and successor would wrongly receive SLC_OK). */
        slc_op_attrs_t a_dl{};
        SLC_CHECK(slc_op_attrs_init(&a_dl, sizeof(a_dl)) == SLC_OK);
        a_dl.cq_or_null = cq;
        a_dl.user_tag = 1102u;
#if defined(SLUICE_ENABLE_TEST_HOOKS)
        g_virtual_now_ms.store(20000u, std::memory_order_release);
        g_use_virtual_clock.store(true, std::memory_order_release);
        a_dl.queue_deadline_ms = 50u;
#else
        a_dl.queue_deadline_ms = 15u;
#endif
        slc_op_storage_t st2{};
        slc_op_t op2 = nullptr;
        SLC_CHECK(slc_gate_acquire_async_ex(gate, nullptr, 2u, SLC_LANE_FAST, 50, &a_dl, &st2,
                                            nullptr, nullptr, &l, &op2) == SLC_PENDING);
#if defined(SLUICE_ENABLE_TEST_HOOKS)
        g_virtual_now_ms.store(20100u, std::memory_order_release);
#else
        std::this_thread::sleep_for(std::chrono::milliseconds(30));
#endif
        SLC_CHECK(slc_gate_release(gate, held) == SLC_OK);
#if defined(SLUICE_ENABLE_TEST_HOOKS)
        g_use_virtual_clock.store(false, std::memory_order_release);
#endif
        SLC_CHECK(slc_cq_drain(cq, &ev, 1u, &fl) == 1u);
        SLC_CHECK(ev.kind == SLC_CQ_EVENT_GATE && ev.user_tag == 1102u &&
                  ev.op_ec == SLC_ERR_DEADLINE_EXCEEDED && ev.lease == 0u);
        SLC_CHECK(slc_gate_get_stats(gate, &gs) == SLC_OK);
        SLC_CHECK(gs.total_deadline_expired == 1u);
        SLC_CHECK(slc_gate_destroy(gate) == SLC_OK);
    }

    /* Case 11d: Lane CQ cancel/expire per-event verification + Lane waiter overload limits */
    {
        slc_lane_t lane = make_lane_ex(eng, 1u, 0u, 2u, 1u, SLC_DEADLINE_MODE_ACTIVE, 0u);
        std::mutex mu;
        std::condition_variable cv;
        bool entered = false, release = false;
        std::atomic<int> cancelled_leaf_runs{0};

        auto blocker_leaf = [](uint32_t, void*, void* raw) noexcept -> slc_err_t {
            auto* p = static_cast<std::pair<std::mutex*, std::pair<std::condition_variable*, std::pair<bool*, bool*>>>*>(raw);
            std::unique_lock<std::mutex> lk(*p->first);
            *p->second.second.first = true;
            p->second.first->notify_all();
            p->second.first->wait(lk, [&] { return *p->second.second.second; });
            return SLC_OK;
        };
        auto bad_leaf = [](uint32_t, void*, void* raw) noexcept -> slc_err_t {
            static_cast<std::atomic<int>*>(raw)->fetch_add(1, std::memory_order_relaxed);
            return SLC_OK;
        };

        auto bundle = std::make_pair(&mu, std::make_pair(&cv, std::make_pair(&entered, &release)));
        std::thread t_hold([&] {
            slc_err_t lrc = SLC_OK;
            SLC_CHECK(slc_lane_run_sync(lane, nullptr, 0u, SLC_LANE_FAST, blocker_leaf, &bundle,
                                        &lrc) == SLC_OK);
        });
        {
            std::unique_lock<std::mutex> lk(mu);
            cv.wait(lk, [&] { return entered; });
        }

        /* Phase 1 (N7): Use persistent NO-deadline placeholders to verify BOTH OVERLOADED checks
         * deterministically across Release, Hooks, and static builds without any 25ms timer race. */
        slc_op_attrs_t a{};
        SLC_CHECK(slc_op_attrs_init(&a, sizeof(a)) == SLC_OK);
        a.cq_or_null = cq;
        a.queue_deadline_ms = 0u;
        slc_op_storage_t st_slow_hold{}, st_canc{}, st_ov{}, st_exp{};
        slc_err_t lrc = SLC_OK;
        slc_op_t op_slow_hold = nullptr, op_canc = nullptr, op_ov = nullptr, op_exp = nullptr;

        a.user_tag = 0xC1u;
        SLC_CHECK(slc_lane_run_async_ex(lane, nullptr, 1u, SLC_LANE_SLOW, &a, &st_slow_hold, bad_leaf,
                                        &cancelled_leaf_runs, nullptr, nullptr, &lrc, &op_slow_hold) ==
                  SLC_PENDING);
        /* 2nd Slow waiter exceeds max_waiters_slow=1 -> OVERLOADED */
        SLC_CHECK(slc_lane_run_async_ex(lane, nullptr, 9u, SLC_LANE_SLOW, &a, &st_ov, bad_leaf,
                                        &cancelled_leaf_runs, nullptr, nullptr, &lrc, &op_ov) ==
                  SLC_ERR_OVERLOADED);
        a.user_tag = 0xC2u;
        SLC_CHECK(slc_lane_run_async_ex(lane, nullptr, 2u, SLC_LANE_FAST, &a, &st_canc, bad_leaf,
                                        &cancelled_leaf_runs, nullptr, nullptr, &lrc, &op_canc) ==
                  SLC_PENDING);
        /* 3rd total waiter exceeds max_waiters_total=2 -> OVERLOADED */
        SLC_CHECK(slc_lane_run_async_ex(lane, nullptr, 10u, SLC_LANE_FAST, &a, &st_ov, bad_leaf,
                                        &cancelled_leaf_runs, nullptr, nullptr, &lrc, &op_ov) ==
                  SLC_ERR_OVERLOADED);
        SLC_CHECK(slc_op_cancel(op_slow_hold));
        SLC_CHECK(slc_op_cancel(op_canc));

        /* Drain the two cancelled placeholder events */
        {
            slc_cq_event_t buf[4]{};
            uint32_t fl = 0u;
            size_t n = slc_cq_drain(cq, buf, 4u, &fl);
            SLC_CHECK(n == 2u);
            bool seen_c1 = false, seen_c2 = false;
            for (size_t i = 0u; i < n; ++i) {
                SLC_CHECK(buf[i].kind == SLC_CQ_EVENT_LANE && buf[i].op_ec == SLC_ERR_CANCELLED &&
                          buf[i].leaf_rc == SLC_OK && buf[i].lease == 0u);
                if (buf[i].user_tag == 0xC1u) seen_c1 = true;
                if (buf[i].user_tag == 0xC2u) seen_c2 = true;
            }
            SLC_CHECK(seen_c1 && seen_c2);
        }

        /* Phase 2 (N7): Separate real-expiry delivery phase (25ms deadline) */
        a.queue_deadline_ms = 25u;
        a.user_tag = 0xE1u;
        SLC_CHECK(slc_lane_run_async_ex(lane, nullptr, 3u, SLC_LANE_SLOW, &a, &st_exp, bad_leaf,
                                        &cancelled_leaf_runs, nullptr, nullptr, &lrc, &op_exp) ==
                  SLC_PENDING);
        a.queue_deadline_ms = 0u;
        a.user_tag = 0xC2u;
        SLC_CHECK(slc_lane_run_async_ex(lane, nullptr, 4u, SLC_LANE_FAST, &a, &st_canc, bad_leaf,
                                        &cancelled_leaf_runs, nullptr, nullptr, &lrc, &op_canc) ==
                  SLC_PENDING);
        SLC_CHECK(slc_op_cancel(op_canc));

        /* Wait for op_exp to expire and verify each event individually */
        std::vector<slc_cq_event_t> evs;
        auto until = std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (evs.size() < 2u) {
            slc_cq_event_t buf[4]{};
            uint32_t fl = 0u;
            size_t n = slc_cq_drain(cq, buf, 4u, &fl);
            for (size_t i = 0u; i < n; ++i) evs.push_back(buf[i]);
            if (evs.size() < 2u) {
                SLC_CHECK(std::chrono::steady_clock::now() < until);
                std::this_thread::sleep_for(std::chrono::milliseconds(2));
            }
        }
        bool seen_exp = false, seen_canc = false;
        for (const auto& ev : evs) {
            SLC_CHECK(ev.kind == SLC_CQ_EVENT_LANE);
            SLC_CHECK(ev.leaf_rc == SLC_OK);
            SLC_CHECK(ev.lease == 0u);
            if (ev.user_tag == 0xE1u) {
                SLC_CHECK(ev.op_ec == SLC_ERR_DEADLINE_EXCEEDED);
                seen_exp = true;
            } else if (ev.user_tag == 0xC2u) {
                SLC_CHECK(ev.op_ec == SLC_ERR_CANCELLED);
                seen_canc = true;
            } else {
                SLC_CHECK(false && "unexpected user_tag");
            }
        }
        SLC_CHECK(seen_exp && seen_canc);
        SLC_CHECK(cancelled_leaf_runs.load(std::memory_order_relaxed) == 0);

        /* Permit must still be held by t_hold (active_permits == 1) */
        slc_lane_stats_t ls{};
        ls.struct_size = static_cast<uint32_t>(sizeof(ls));
        ls.abi_version = SLC_LANE_STATS_ABI_VERSION;
        SLC_CHECK(slc_lane_get_stats(lane, &ls) == SLC_OK);
        SLC_CHECK(ls.active_permits == 1u);
        SLC_CHECK(ls.total_cancellations == 3u); /* 2 Phase-1 placeholders + 1 Phase-2 cancel */
        SLC_CHECK(ls.total_deadline_expired == 1u);
        SLC_CHECK(ls.total_overloaded == 2u);

        {
            std::lock_guard<std::mutex> lk(mu);
            release = true;
        }
        cv.notify_all();
        t_hold.join();
        SLC_CHECK(slc_lane_destroy(lane) == SLC_OK);
    }

    SLC_CHECK(slc_cq_close(cq) == SLC_OK);
    SLC_CHECK(slc_cq_destroy(cq) == SLC_OK);
    SLC_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
}

/* --------------------------------------------------------------------------
 * 12. 24-bucket latency histogram boundaries, floor_struct_size, legacy stats
 *     tail real values + 0x55 sentinel, and 0 extra clock reads when disabled
 * -------------------------------------------------------------------------- */
void test_hist_boundaries_legacy_stats_and_zero_clock() {
    using sluice::core::LatencyHistogram;
    SLC_CHECK(LatencyHistogram::bucket_index(0u) == 0u);
    SLC_CHECK(LatencyHistogram::bucket_index(1u) == 1u);
    for (uint32_t k = 1u; k <= 22u; ++k) {
        const uint64_t lo = uint64_t{1} << (k - 1u);
        const uint64_t hi = (uint64_t{1} << k) - 1u;
        SLC_CHECK(LatencyHistogram::bucket_index(lo) == k);
        SLC_CHECK(LatencyHistogram::bucket_index(hi) == k);
    }
    SLC_CHECK(LatencyHistogram::bucket_index(uint64_t{1} << 22u) == 23u);
    SLC_CHECK(LatencyHistogram::bucket_index(UINT64_MAX) == 23u);

    slc_engine_t eng = make_engine(1u);
    slc_gate_t gate = make_gate_ex(eng, 100, 20, 0u, 0u, 0, SLC_DEADLINE_MODE_LAZY, 0u);
    slc_lane_t lane = make_lane_ex(eng, 1u, 0u, 0u, 0u, SLC_DEADLINE_MODE_LAZY, 0u);

    /* floor_struct_size {8, 16, 24, 32, 224} on get_latency (Gate + both Lane hists) */
    const uint32_t valid_sizes[] = {8u, 16u, 24u, 32u, 224u};
    for (uint32_t sz : valid_sizes) {
        auto check_hist_endpoint = [&](auto fn) {
            alignas(8) unsigned char buf[256];
            std::memset(buf, 0x55, sizeof(buf));
            auto* h = reinterpret_cast<slc_latency_hist_t*>(buf);
            h->struct_size = sz;
            h->abi_version = SLC_ABI_VERSION_1_1; /* deliberately != 1.3 to verify writeback */
            SLC_CHECK(fn(h) == SLC_OK);
            SLC_CHECK(h->struct_size == sz);
            SLC_CHECK(h->abi_version == SLC_LATENCY_HIST_ABI_VERSION);
            for (size_t i = sz; i < sizeof(buf); ++i) {
                SLC_CHECK(buf[i] == 0x55u);
            }
        };
        check_hist_endpoint([&](slc_latency_hist_t* h) { return slc_gate_get_latency(gate, h); });
        check_hist_endpoint([&](slc_latency_hist_t* h) { return slc_lane_get_latency(lane, h, nullptr); });
        check_hist_endpoint([&](slc_latency_hist_t* h) { return slc_lane_get_latency(lane, nullptr, h); });
    }
    /* Both NULL on lane_get_latency -> INVALID_ARG; 40B floors to 32B leaving [32..) untouched
     * AND populating all fields in [0..32) matching full 224B snapshot (MINOR-02); 7B -> ABI_MISMATCH. */
    SLC_CHECK(slc_lane_get_latency(lane, nullptr, nullptr) == SLC_ERR_INVALID_ARG);
    {
        slc_gate_t hgate = make_gate_ex(eng, 100, 0, 0u, 0u, 0, SLC_DEADLINE_MODE_LAZY,
                                        SLC_FLAG_LATENCY_HIST);
        slc_lane_t hlane = make_lane_ex(eng, 1u, 0u, 0u, 0u, SLC_DEADLINE_MODE_LAZY,
                                        SLC_FLAG_LATENCY_HIST);
        /* Produce real non-zero wait & exec samples on hgate and hlane */
        slc_lease_token_t hl0 = 0u, hl1 = 0u;
        slc_op_storage_t hst{};
        slc_op_t hop = nullptr;
        slc_lease_token_t hgot = 0u;
        auto hcap = [](void* raw, slc_err_t ec, slc_lease_token_t tok) noexcept {
            SLC_CHECK(ec == SLC_OK && tok != 0u);
            *static_cast<slc_lease_token_t*>(raw) = tok;
        };
        SLC_CHECK(slc_gate_acquire_sync(hgate, nullptr, 0u, SLC_LANE_FAST, 100, &hl0) == SLC_OK);
        SLC_CHECK(slc_gate_acquire_async(hgate, nullptr, 1u, SLC_LANE_FAST, 50, &hst, hcap,
                                         &hgot, &hl1, &hop) == SLC_PENDING);
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
        SLC_CHECK(slc_gate_release(hgate, hl0) == SLC_OK);
        SLC_CHECK(hgot != 0u);
        SLC_CHECK(slc_gate_release(hgate, hgot) == SLC_OK);

        auto busy_leaf = [](uint32_t, void*, void*) noexcept -> slc_err_t {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
            return SLC_OK;
        };
        slc_err_t hlrc = SLC_OK;
        SLC_CHECK(slc_lane_run_sync(hlane, nullptr, 0u, SLC_LANE_FAST, busy_leaf, nullptr, &hlrc) ==
                  SLC_OK);

        auto check_floor40 = [&](auto fn) {
            slc_latency_hist_t full{};
            full.struct_size = static_cast<uint32_t>(sizeof(full));
            full.abi_version = SLC_LATENCY_HIST_ABI_VERSION;
            SLC_CHECK(fn(&full) == SLC_OK);
            SLC_CHECK(full.total_samples >= 1u);

            alignas(8) unsigned char buf40[256];
            std::memset(buf40, 0x55, sizeof(buf40));
            auto* h40 = reinterpret_cast<slc_latency_hist_t*>(buf40);
            h40->struct_size = 40u;
            h40->abi_version = SLC_ABI_VERSION_1_1;
            SLC_CHECK(fn(h40) == SLC_OK);
            SLC_CHECK(h40->struct_size == 40u);
            SLC_CHECK(h40->abi_version == SLC_LATENCY_HIST_ABI_VERSION);
            SLC_CHECK(h40->total_samples == full.total_samples);
            SLC_CHECK(h40->sum_us == full.sum_us);
            SLC_CHECK(h40->max_us == full.max_us);
            for (size_t i = 32u; i < sizeof(buf40); ++i) {
                SLC_CHECK(buf40[i] == 0x55u);
            }
        };
        check_floor40([&](slc_latency_hist_t* h) { return slc_gate_get_latency(hgate, h); });
        check_floor40([&](slc_latency_hist_t* h) { return slc_lane_get_latency(hlane, h, nullptr); });
        check_floor40([&](slc_latency_hist_t* h) { return slc_lane_get_latency(hlane, nullptr, h); });

        SLC_CHECK(slc_lane_destroy(hlane) == SLC_OK);
        SLC_CHECK(slc_gate_destroy(hgate) == SLC_OK);

        slc_latency_hist_t h7{};
        h7.struct_size = 7u;
        h7.abi_version = SLC_ABI_VERSION_1_3;
        SLC_CHECK(slc_gate_get_latency(gate, &h7) == SLC_ERR_ABI_MISMATCH);
    }

    /* Generate non-zero fast_skips_observed on Gate and total_cancellations on Lane */
    {
        /* Gate: hold 70 bytes (30 free). Queue Slow(50) [cannot fit], then Fast(20) [skips Slow!] */
        slc_lease_token_t l_hold = 0u, l_fast = 0u;
        SLC_CHECK(slc_gate_acquire_sync(gate, nullptr, 0u, SLC_LANE_FAST, 70, &l_hold) == SLC_OK);
        slc_op_storage_t st_slow{};
        slc_lease_token_t l_s = 0u;
        slc_op_t op_s = nullptr;
        auto noop_cb = [](void*, slc_err_t, slc_lease_token_t) noexcept {};
        SLC_CHECK(slc_gate_acquire_async(gate, nullptr, 1u, SLC_LANE_SLOW, 50, &st_slow, noop_cb,
                                         nullptr, &l_s, &op_s) == SLC_PENDING);
        SLC_CHECK(slc_gate_acquire_sync(gate, nullptr, 2u, SLC_LANE_FAST, 20, &l_fast) == SLC_OK);
        SLC_CHECK(slc_op_cancel(op_s));
        SLC_CHECK(slc_gate_release(gate, l_fast) == SLC_OK);
        SLC_CHECK(slc_gate_release(gate, l_hold) == SLC_OK);

        /* Snapshot exact full-size value first so 0x55 prefill cannot falsely satisfy >= 1 */
        slc_gate_stats_t full_gs{};
        full_gs.struct_size = static_cast<uint32_t>(sizeof(full_gs));
        full_gs.abi_version = SLC_GATE_STATS_ABI_VERSION;
        SLC_CHECK(slc_gate_get_stats(gate, &full_gs) == SLC_OK);
        SLC_CHECK(full_gs.fast_skips_observed == 1u);

        /* Legacy 80B Gate stats with 0x55 sentinel bytes beyond offset 80 */
        alignas(8) unsigned char gbuf[sizeof(slc_gate_stats_t)];
        std::memset(gbuf, 0x55, sizeof(gbuf));
        auto* gs80 = reinterpret_cast<slc_gate_stats_t*>(gbuf);
        gs80->struct_size = 80u;
        gs80->abi_version = SLC_ABI_VERSION_1_1;
        SLC_CHECK(slc_gate_get_stats(gate, gs80) == SLC_OK);
        SLC_CHECK(gs80->abi_version == SLC_ABI_VERSION_1_1);
        SLC_CHECK(gs80->fast_skips_observed == full_gs.fast_skips_observed);
        for (size_t i = 80u; i < sizeof(gbuf); ++i) {
            SLC_CHECK(gbuf[i] == 0x55u);
        }
    }

    {
        /* Lane: trigger 1 cancellation, then read legacy 56B stats with 0x55 sentinel */
        std::mutex mu;
        std::condition_variable cv;
        bool entered = false, rel = false;
        auto block = [](uint32_t, void*, void* raw) noexcept -> slc_err_t {
            auto* p = static_cast<std::pair<std::mutex*, std::pair<std::condition_variable*, std::pair<bool*, bool*>>>*>(raw);
            std::unique_lock<std::mutex> lk(*p->first);
            *p->second.second.first = true;
            p->second.first->notify_all();
            p->second.first->wait(lk, [&] { return *p->second.second.second; });
            return SLC_OK;
        };
        auto bundle = std::make_pair(&mu, std::make_pair(&cv, std::make_pair(&entered, &rel)));
        std::thread th([&] {
            slc_err_t rc = SLC_OK;
            SLC_CHECK(slc_lane_run_sync(lane, nullptr, 0u, SLC_LANE_FAST, block, &bundle, &rc) ==
                      SLC_OK);
        });
        {
            std::unique_lock<std::mutex> lk(mu);
            cv.wait(lk, [&] { return entered; });
        }
        slc_op_storage_t st{};
        slc_err_t lrc = SLC_OK;
        slc_op_t op = nullptr;
        auto noop_leaf = [](uint32_t, void*, void*) noexcept -> slc_err_t { return SLC_OK; };
        auto noop_done = [](void*, slc_err_t, slc_err_t) noexcept {};
        SLC_CHECK(slc_lane_run_async(lane, nullptr, 1u, SLC_LANE_FAST, &st, noop_leaf, nullptr,
                                     noop_done, nullptr, &lrc, &op) == SLC_PENDING);
        SLC_CHECK(slc_op_cancel(op));
        {
            std::lock_guard<std::mutex> lk(mu);
            rel = true;
        }
        cv.notify_all();
        th.join();

        alignas(8) unsigned char lbuf[sizeof(slc_lane_stats_t)];
        std::memset(lbuf, 0x55, sizeof(lbuf));
        auto* ls56 = reinterpret_cast<slc_lane_stats_t*>(lbuf);
        ls56->struct_size = 56u;
        ls56->abi_version = SLC_ABI_VERSION_1_1;
        SLC_CHECK(slc_lane_get_stats(lane, ls56) == SLC_OK);
        SLC_CHECK(ls56->abi_version == SLC_ABI_VERSION_1_1);
        SLC_CHECK(ls56->total_cancellations == 1u);
        for (size_t i = 56u; i < sizeof(lbuf); ++i) {
            SLC_CHECK(lbuf[i] == 0x55u);
        }
    }

#if defined(SLUICE_ENABLE_TEST_HOOKS)
    /* Positive control: HIST-enabled queued sample MUST advance g_ns_clock_calls */
    {
        slc_gate_t hgate = make_gate_ex(eng, 100, 0, 0u, 0u, 0, SLC_DEADLINE_MODE_LAZY,
                                        SLC_FLAG_LATENCY_HIST);
        const uint64_t ns0 = g_ns_clock_calls.load(std::memory_order_relaxed);
        slc_lease_token_t l0 = 0u, l1 = 0u;
        slc_op_storage_t st{};
        slc_op_t op = nullptr;
        auto noop_cb = [](void*, slc_err_t, slc_lease_token_t) noexcept {};
        SLC_CHECK(slc_gate_acquire_sync(hgate, nullptr, 0u, SLC_LANE_FAST, 100, &l0) == SLC_OK);
        SLC_CHECK(slc_gate_acquire_async(hgate, nullptr, 1u, SLC_LANE_FAST, 50, &st, noop_cb,
                                         nullptr, &l1, &op) == SLC_PENDING);
        SLC_CHECK(slc_op_cancel(op));
        SLC_CHECK(slc_gate_release(hgate, l0) == SLC_OK);
        SLC_CHECK(g_ns_clock_calls.load(std::memory_order_relaxed) > ns0);
        SLC_CHECK(slc_gate_destroy(hgate) == SLC_OK);
    }

    /* Zero extra clock reads on BOTH fast path and queued+drain path when deadline & HIST disabled */
    {
        const uint64_t ms_before = g_ms_clock_calls.load(std::memory_order_relaxed);
        const uint64_t ns_before = g_ns_clock_calls.load(std::memory_order_relaxed);

        slc_lease_token_t l = 0u;
        for (int i = 0; i < 16; ++i) {
            SLC_CHECK(slc_gate_acquire_sync(gate, nullptr, 0u, SLC_LANE_FAST, 10, &l) == SLC_OK);
            SLC_CHECK(slc_gate_release(gate, l) == SLC_OK);
        }
        /* Queued + drained path on disabled Gate */
        slc_lease_token_t hold = 0u, l2 = 0u;
        slc_op_storage_t qst{};
        slc_op_t qop = nullptr;
        slc_lease_token_t granted = 0u;
        auto cap_cb = [](void* raw, slc_err_t ec, slc_lease_token_t tok) noexcept {
            SLC_CHECK(ec == SLC_OK && tok != 0u);
            *static_cast<slc_lease_token_t*>(raw) = tok;
        };
        SLC_CHECK(slc_gate_acquire_sync(gate, nullptr, 0u, SLC_LANE_FAST, 100, &hold) == SLC_OK);
        SLC_CHECK(slc_gate_acquire_async(gate, nullptr, 1u, SLC_LANE_FAST, 50, &qst, cap_cb,
                                         &granted, &l2, &qop) == SLC_PENDING);
        SLC_CHECK(slc_gate_release(gate, hold) == SLC_OK);
        SLC_CHECK(granted != 0u);
        SLC_CHECK(slc_gate_release(gate, granted) == SLC_OK);

        auto noop_leaf = [](uint32_t, void*, void*) noexcept -> slc_err_t { return SLC_OK; };
        slc_err_t lrc = SLC_OK;
        for (int i = 0; i < 16; ++i) {
            SLC_CHECK(slc_lane_run_sync(lane, nullptr, 0u, SLC_LANE_FAST, noop_leaf, nullptr,
                                        &lrc) == SLC_OK);
        }
        /* Queued + drained path on disabled Lane (MINOR-02) */
        {
            std::mutex lmu;
            std::condition_variable lcv;
            bool lin = false, lgo = false;
            struct LHold {
                std::mutex* mu;
                std::condition_variable* cv;
                bool* in;
                bool* go;
            } lh{&lmu, &lcv, &lin, &lgo};
            auto lhold_fn = [](uint32_t, void*, void* raw) noexcept -> slc_err_t {
                auto* h = static_cast<LHold*>(raw);
                std::unique_lock<std::mutex> lk(*h->mu);
                *h->in = true;
                h->cv->notify_all();
                h->cv->wait(lk, [&] { return *h->go; });
                return SLC_OK;
            };
            std::thread t_lhold([&] {
                slc_err_t hrc = SLC_OK;
                SLC_CHECK(slc_lane_run_sync(lane, nullptr, 0u, SLC_LANE_FAST,
                                            lhold_fn, &lh, &hrc) == SLC_OK);
            });
            {
                std::unique_lock<std::mutex> lk(lmu);
                lcv.wait(lk, [&] { return lin; });
            }
            std::atomic<int> ldone_cnt{0};
            auto ldone_cb = [](void* raw, slc_err_t ec, slc_err_t rc) noexcept {
                SLC_CHECK(ec == SLC_OK && rc == SLC_OK);
                static_cast<std::atomic<int>*>(raw)->fetch_add(1, std::memory_order_release);
            };
            slc_op_storage_t lst{};
            slc_op_t lop = nullptr;
            SLC_CHECK(slc_lane_run_async(lane, nullptr, 1u, SLC_LANE_FAST, &lst, noop_leaf,
                                         nullptr, ldone_cb, &ldone_cnt, &lrc, &lop) == SLC_PENDING);
            {
                std::lock_guard<std::mutex> lk(lmu);
                lgo = true;
            }
            lcv.notify_all();
            t_lhold.join();
            SLC_CHECK(ldone_cnt.load(std::memory_order_acquire) == 1);
        }

        const uint64_t ms_after = g_ms_clock_calls.load(std::memory_order_relaxed);
        const uint64_t ns_after = g_ns_clock_calls.load(std::memory_order_relaxed);
        SLC_CHECK(ms_after == ms_before);
        SLC_CHECK(ns_after == ns_before);
    }
#endif

    SLC_CHECK(slc_lane_destroy(lane) == SLC_OK);
    SLC_CHECK(slc_gate_destroy(gate) == SLC_OK);
    SLC_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
}

/* --------------------------------------------------------------------------
 * 13a. Cross-DSO steady-state 0 malloc (with Group, ACTIVE, HIST, CQ)
 * -------------------------------------------------------------------------- */
void test_steady_state_zero_malloc() {
    slc_engine_t eng = make_engine(1u);
    slc_cq_t cq = nullptr;
    SLC_CHECK(slc_cq_create(nullptr, &cq) == SLC_OK);
    slc_gate_t gate = make_gate_ex(eng, 100, 0, 16u, 8u, 1000, SLC_DEADLINE_MODE_ACTIVE,
                                   SLC_FLAG_LATENCY_HIST);
    slc_lane_t lane = make_lane_ex(eng, 1u, 0u, 16u, 8u, SLC_DEADLINE_MODE_ACTIVE,
                                   SLC_FLAG_LATENCY_HIST);
    slc_group_t grp = nullptr;
    SLC_CHECK(slc_group_create(eng, SLC_LANE_FAST, 0u, &grp) == SLC_OK);

    slc_cq_node_t unode{};
    SLC_CHECK(slc_cq_node_init(&unode, sizeof(unode)) == SLC_OK);
    slc_op_attrs_t attrs{};
    SLC_CHECK(slc_op_attrs_init(&attrs, sizeof(attrs)) == SLC_OK);
    attrs.cq_or_null = cq;
#if defined(SLUICE_ENABLE_TEST_HOOKS)
    g_virtual_now_ms.store(50000u, std::memory_order_release);
    g_use_virtual_clock.store(true, std::memory_order_release);
    attrs.queue_deadline_ms = 20000u; /* arms 70000; loop will strictly decrease 60000..53700 */
#else
    attrs.queue_deadline_ms = 600000u; /* generous 10m window in Release; strict decreasing proof is under Hooks */
#endif

    auto noop_leaf = [](uint32_t, void*, void*) noexcept -> slc_err_t { return SLC_OK; };

    /* Warmup: expand Gate lease slots, Group cancel table, TimerHeap slot */
    {
        slc_lease_token_t held = 0u, l = 0u;
        slc_op_storage_t st{};
        slc_op_t op = nullptr;
        SLC_CHECK(slc_gate_acquire_sync(gate, grp, 0u, SLC_LANE_FAST, 100, &held) == SLC_OK);
        SLC_CHECK(slc_gate_acquire_async_ex(gate, grp, 1u, SLC_LANE_FAST, 50, &attrs, &st,
                                            nullptr, nullptr, &l, &op) == SLC_PENDING);
        SLC_CHECK(slc_gate_release(gate, held) == SLC_OK);
        slc_cq_event_t ev{};
        uint32_t fl = 0u;
        SLC_CHECK(slc_cq_drain(cq, &ev, 1u, &fl) == 1u);
        SLC_CHECK(slc_gate_release(gate, ev.lease) == SLC_OK);
    }

#if defined(SLUICE_TEST_COUNT_MALLOC)
    /* Positive control: verify cross-DSO malloc counter observes libsluice.so allocations */
    {
        const uint64_t ctrl_malloc_before = sluice_test_malloc_calls();
        slc_lane_t tmp_lane = make_lane_ex(eng, 1u, 0u, 0u, 0u, SLC_DEADLINE_MODE_LAZY, 0u);
        SLC_CHECK(sluice_test_malloc_calls() > ctrl_malloc_before);
        SLC_CHECK(slc_lane_destroy(tmp_lane) == SLC_OK);
    }
#endif

    /* Pre-spawned Lane permit holder so steady-state loop exercises Lane SLC_PENDING + CQ + ACTIVE
     * with ZERO thread creation inside the 0-malloc measurement window. */
    struct LaneHolder {
        std::atomic<int> state{0}; /* 0=idle, 1=acquire, 2=holding, 3=release, 4=stop */
        static slc_err_t hold_leaf(uint32_t, void*, void* raw) noexcept {
            auto* h = static_cast<LaneHolder*>(raw);
            h->state.store(2, std::memory_order_release);
            while (h->state.load(std::memory_order_acquire) == 2) {
                std::this_thread::yield();
            }
            return SLC_OK;
        }
    } lh;
    std::thread lane_holder([&] {
        for (;;) {
            const int s = lh.state.load(std::memory_order_acquire);
            if (s == 4) {
                break;
            }
            if (s == 1) {
                slc_err_t hrc = SLC_OK;
                SLC_CHECK(slc_lane_run_sync(lane, nullptr, 0u, SLC_LANE_FAST,
                                            &LaneHolder::hold_leaf, &lh, &hrc) == SLC_OK);
                lh.state.store(0, std::memory_order_release);
            } else {
                std::this_thread::yield();
            }
        }
    });

    /* Warmup Lane PENDING path once before measurement window */
    {
        lh.state.store(1, std::memory_order_release);
        while (lh.state.load(std::memory_order_acquire) != 2) {
            std::this_thread::yield();
        }
        slc_op_storage_t st{};
        slc_err_t lrc = SLC_OK;
        slc_op_t op = nullptr;
        SLC_CHECK(slc_lane_run_async_ex(lane, grp, 2u, SLC_LANE_FAST, &attrs, &st, noop_leaf,
                                        nullptr, nullptr, nullptr, &lrc, &op) == SLC_PENDING);
        lh.state.store(3, std::memory_order_release);
        while (lh.state.load(std::memory_order_acquire) != 0) {
            std::this_thread::yield();
        }
        slc_cq_event_t ev{};
        uint32_t fl = 0u;
        SLC_CHECK(slc_cq_drain(cq, &ev, 1u, &fl) == 1u && ev.kind == SLC_CQ_EVENT_LANE);
    }

#if defined(SLUICE_TEST_COUNT_NEW)
    const uint64_t malloc_before = sluice_test_malloc_calls();
    const uint64_t new_before = g_new_calls.load(std::memory_order_relaxed);
#endif
#if defined(SLUICE_ENABLE_TEST_HOOKS)
    /* Virtual clock is pinned at 50000 so Gate and Lane receive strictly decreasing ABSOLUTE
     * deadlines (60000, 59900, ..., 53700) with zero jitter and zero 50ms floor ties (MAJOR-10). */
    g_timer_upsert_gate_calls.store(0u, std::memory_order_relaxed);
    g_timer_upsert_lane_calls.store(0u, std::memory_order_relaxed);
    g_timer_upsert_gate_target.store(gate, std::memory_order_release);
    g_timer_upsert_lane_target.store(lane, std::memory_order_release);
#endif

    for (int i = 0; i < 64; ++i) {
#if defined(SLUICE_ENABLE_TEST_HOOKS)
        attrs.queue_deadline_ms = 10000u - static_cast<uint64_t>(i) * 100u;
#else
        /* Release build independently validates steady-state zero-allocation across 64 rounds
         * with a long deadline covering the entire measurement window (no jitter-induced expiry);
         * deterministic 64-round strictly-decreasing absolute deadline verification is proven
         * under SLUICE_ENABLE_TEST_HOOKS virtual clock above, and real 5ms expiration is verified
         * in the dedicated subtest below (MAJOR-10). */
        attrs.queue_deadline_ms = 600000u - static_cast<uint64_t>(i) * 1000u;
#endif

        slc_lease_token_t held = 0u, l = 0u;
        slc_op_storage_t st{};
        slc_op_t op = nullptr;
        SLC_CHECK(slc_gate_acquire_sync(gate, grp, 0u, SLC_LANE_FAST, 100, &held) == SLC_OK);
        SLC_CHECK(slc_gate_acquire_async_ex(gate, grp, 1u, SLC_LANE_FAST, 50, &attrs, &st,
                                            nullptr, nullptr, &l, &op) == SLC_PENDING);
        SLC_CHECK(slc_gate_release(gate, held) == SLC_OK);

        SLC_CHECK(slc_cq_post(cq, &unode, nullptr, static_cast<uint64_t>(i), SLC_OK) == SLC_OK);

        slc_cq_event_t evs[4]{};
        uint32_t fl = 0u;
        size_t n = slc_cq_drain(cq, evs, 4u, &fl);
        SLC_CHECK(n == 2u);
        SLC_CHECK(evs[0].kind == SLC_CQ_EVENT_GATE && evs[0].lease != 0u);
        SLC_CHECK(evs[1].kind == SLC_CQ_EVENT_USER_NODE);
        SLC_CHECK(slc_gate_release(gate, evs[0].lease) == SLC_OK);

        /* Lane queued SLC_PENDING -> permit release -> ACTIVE timer -> CQ drain */
        lh.state.store(1, std::memory_order_release);
        while (lh.state.load(std::memory_order_acquire) != 2) {
            std::this_thread::yield();
        }
        slc_err_t lrc = SLC_OK;
        SLC_CHECK(slc_lane_run_async_ex(lane, grp, 2u, SLC_LANE_FAST, &attrs, &st, noop_leaf,
                                        nullptr, nullptr, nullptr, &lrc, &op) == SLC_PENDING);
        lh.state.store(3, std::memory_order_release);
        while (lh.state.load(std::memory_order_acquire) != 0) {
            std::this_thread::yield();
        }
        n = slc_cq_drain(cq, evs, 4u, &fl);
        SLC_CHECK(n == 1u && evs[0].kind == SLC_CQ_EVENT_LANE && evs[0].op_ec == SLC_OK);

        slc_latency_hist_t h{};
        h.struct_size = static_cast<uint32_t>(sizeof(h));
        h.abi_version = SLC_LATENCY_HIST_ABI_VERSION;
        SLC_CHECK(slc_gate_get_latency(gate, &h) == SLC_OK);
        SLC_CHECK(slc_lane_get_latency(lane, &h, &h) == SLC_OK);
    }

#if defined(SLUICE_ENABLE_TEST_HOOKS)
    /* Assert BOTH Gate and Lane independently executed all 64 strictly decreasing ACTIVE upserts
     * inside the 64-round loop, strictly BEFORE the extra 5ms Gate expiration subtest (MAJOR-10). */
    const uint64_t gate_ups = g_timer_upsert_gate_calls.load(std::memory_order_relaxed);
    const uint64_t lane_ups = g_timer_upsert_lane_calls.load(std::memory_order_relaxed);
    SLC_CHECK(gate_ups == 64u);
    SLC_CHECK(lane_ups == 64u);
    for (uint64_t k = 0u; k < 64u; ++k) {
        const uint64_t expected_dl = 50000u + 10000u - k * 100u;
        SLC_CHECK(g_timer_upsert_gate_dls[k] == expected_dl);
        SLC_CHECK(g_timer_upsert_lane_dls[k] == expected_dl);
    }
    g_timer_upsert_gate_target.store(nullptr, std::memory_order_release);
    g_timer_upsert_lane_target.store(nullptr, std::memory_order_release);
    g_use_virtual_clock.store(false, std::memory_order_release);
#endif

    /* Also exercise at least one real ACTIVE timer expiration inside the 0-malloc window (MAJOR-10) */
    {
        slc_lease_token_t held = 0u, l = 0u;
        slc_op_storage_t st{};
        slc_op_t op = nullptr;
        attrs.queue_deadline_ms = 5u;
        attrs.user_tag = 1301u;
        SLC_CHECK(slc_gate_acquire_sync(gate, grp, 0u, SLC_LANE_FAST, 100, &held) == SLC_OK);
        SLC_CHECK(slc_gate_acquire_async_ex(gate, grp, 1u, SLC_LANE_FAST, 50, &attrs, &st,
                                            nullptr, nullptr, &l, &op) == SLC_PENDING);
        slc_cq_event_t ev{};
        uint32_t fl = 0u;
        while (slc_cq_drain(cq, &ev, 1u, &fl) == 0u) {
            std::this_thread::yield();
        }
        SLC_CHECK(ev.kind == SLC_CQ_EVENT_GATE && ev.op_ec == SLC_ERR_DEADLINE_EXCEEDED &&
                  ev.user_tag == 1301u);
        SLC_CHECK(slc_gate_release(gate, held) == SLC_OK);
    }

#if defined(SLUICE_TEST_COUNT_NEW)
    const uint64_t malloc_after = sluice_test_malloc_calls();
    const uint64_t new_after = g_new_calls.load(std::memory_order_relaxed);
    SLC_CHECK(malloc_after == malloc_before);
    SLC_CHECK(new_after == new_before);
    std::printf("test_v03_l0_features: Gate 13a cross-DSO zero-malloc VERIFIED (0 allocs)\n");
#else
    std::printf("test_v03_l0_features: Gate 13a cross-DSO zero-malloc SKIPPED (sanitizer build)\n");
#endif

    lh.state.store(4, std::memory_order_release);
    lane_holder.join();

    SLC_CHECK(slc_group_seal(grp) == SLC_OK);
    SLC_CHECK(slc_group_destroy(grp) == SLC_OK);
    SLC_CHECK(slc_lane_destroy(lane) == SLC_OK);
    SLC_CHECK(slc_gate_destroy(gate) == SLC_OK);
    SLC_CHECK(slc_cq_close(cq) == SLC_OK);
    SLC_CHECK(slc_cq_destroy(cq) == SLC_OK);
    SLC_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
}

/* --------------------------------------------------------------------------
 * 13b. slc_cq_t W1/W2/W3 deterministic zero-lost-wakeup + 1M-event TSan stress
 * -------------------------------------------------------------------------- */
struct PipeWake {
#if defined(_WIN32)
    HANDLE ev = nullptr;
    std::atomic<uint64_t> wake_calls{0};
    std::atomic<uint64_t> write_errors{0};

    PipeWake() {
        ev = ::CreateEventW(nullptr, FALSE, FALSE, nullptr);
        SLC_CHECK(ev != nullptr);
    }
    ~PipeWake() {
        if (ev != nullptr) {
            (void)::CloseHandle(ev);
        }
    }

    static void wake_fn(void* raw) noexcept {
        auto* self = static_cast<PipeWake*>(raw);
        self->wake_calls.fetch_add(1, std::memory_order_relaxed);
        if (::SetEvent(self->ev) == 0) {
            self->write_errors.fetch_add(1, std::memory_order_relaxed);
        }
    }

    bool wait_for_wake(int timeout_ms) {
        const DWORD wait_ms = (timeout_ms > 0) ? static_cast<DWORD>(timeout_ms) : 1u;
        return ::WaitForSingleObject(ev, wait_ms) == WAIT_OBJECT_0;
    }

    void drain_pending_bytes() {
        SLC_CHECK(::ResetEvent(ev) != 0);
    }
#else
    int fds[2]{-1, -1};
    std::atomic<uint64_t> wake_calls{0};
    std::atomic<uint64_t> write_errors{0};

    PipeWake() {
        SLC_CHECK(::pipe(fds) == 0);
        for (int i = 0; i < 2; ++i) {
            const int fl = ::fcntl(fds[i], F_GETFL, 0);
            SLC_CHECK(fl >= 0 && ::fcntl(fds[i], F_SETFL, fl | O_NONBLOCK) == 0);
        }
    }
    ~PipeWake() {
        if (fds[0] >= 0) {
            ::close(fds[0]);
        }
        if (fds[1] >= 0) {
            ::close(fds[1]);
        }
    }

    /* Strictly lock-free, non-blocking, non-reentrant wake_fn (§3.3, MINOR-07) */
    static void wake_fn(void* raw) noexcept {
        auto* self = static_cast<PipeWake*>(raw);
        self->wake_calls.fetch_add(1, std::memory_order_relaxed);
        const uint8_t byte = 1u;
        for (;;) {
            const ssize_t wr = ::write(self->fds[1], &byte, 1u);
            if (wr == 1) {
                return;
            }
            if (wr < 0 && errno == EINTR) {
                continue;
            }
            if (wr < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
                /* Pipe buffer already contains unread wake bytes */
                return;
            }
            self->write_errors.fetch_add(1, std::memory_order_relaxed);
            return;
        }
    }

    bool wait_for_wake(int timeout_ms) {
        const auto deadline = std::chrono::steady_clock::now() +
                              std::chrono::milliseconds(timeout_ms);
        for (;;) {
            const auto now = std::chrono::steady_clock::now();
            if (now >= deadline) {
                return false;
            }
            const int rem_ms = static_cast<int>(
                std::chrono::duration_cast<std::chrono::milliseconds>(deadline - now).count());
            struct pollfd pfd{};
            pfd.fd = fds[0];
            pfd.events = POLLIN;
            const int rc = ::poll(&pfd, 1, rem_ms > 0 ? rem_ms : 1);
            if (rc < 0) {
                if (errno == EINTR) {
                    continue;
                }
                return false;
            }
            if (rc == 0) {
                return false;
            }
            if ((pfd.revents & POLLIN) == 0) {
                return false;
            }
            uint8_t buf[64];
            size_t total_read = 0u;
            for (;;) {
                const ssize_t rd = ::read(fds[0], buf, sizeof(buf));
                if (rd > 0) {
                    total_read += static_cast<size_t>(rd);
                    continue;
                }
                if (rd < 0 && errno == EINTR) {
                    continue;
                }
                if (rd < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
                    break;
                }
                return false;
            }
            return total_read > 0u;
        }
    }

    void drain_pending_bytes() {
        uint8_t buf[64];
        for (;;) {
            const ssize_t rd = ::read(fds[0], buf, sizeof(buf));
            if (rd > 0) {
                continue;
            }
            if (rd < 0 && errno == EINTR) {
                continue;
            }
            /* Only EAGAIN/EWOULDBLOCK is a valid drained state; EOF or unexpected error must fail (MINOR-07). */
            SLC_CHECK(rd < 0 && (errno == EAGAIN || errno == EWOULDBLOCK));
            break;
        }
    }
#endif
};

void test_cq_mpsc_wake_coalescing_and_w1_w3() {
#if defined(SLUICE_ENABLE_TEST_HOOKS)
    /* Deterministic W1 (MINOR-01): first prime CQ via a full-batch MORE drain so wp_ == true
     * AND tail == &stub, then drain pipe bytes and pin W1 (tail == &stub, stub.next == nullptr,
     * head != &stub) to prove W1 actually clears wp_ and triggers a fresh wake_fn! */
    {
        PipeWake pw;
        slc_cq_options_t opts{};
        SLC_CHECK(slc_cq_options_init(&opts, sizeof(opts)) == SLC_OK);
        opts.wake_fn = &PipeWake::wake_fn;
        opts.wake_ctx = &pw;
        slc_cq_t cq = nullptr;
        SLC_CHECK(slc_cq_create(&opts, &cq) == SLC_OK);

        slc_cq_node_t n0{}, n1{};
        SLC_CHECK(slc_cq_node_init(&n0, sizeof(n0)) == SLC_OK);
        SLC_CHECK(slc_cq_node_init(&n1, sizeof(n1)) == SLC_OK);

        /* Prime wp_ == true, then pop n0 with max_events=1 so drain returns SLC_CQ_FLAG_MORE
         * leaving tail_ == &stub_ AND wp_ == true! */
        SLC_CHECK(slc_cq_post(cq, &n0, nullptr, 100u, SLC_OK) == SLC_OK);
        slc_cq_event_t ev{};
        uint32_t fl = 0u;
        SLC_CHECK(slc_cq_drain(cq, &ev, 1u, &fl) == 1u);
        SLC_CHECK(ev.user_tag == 100u);
        SLC_CHECK((fl & SLC_CQ_FLAG_MORE) != 0u);
        pw.drain_pending_bytes();
        const uint64_t wakes_before_w1 = pw.wake_calls.load(std::memory_order_relaxed);

        arm_cq_push_mid_pause();
        std::thread prod([&] {
            SLC_CHECK(slc_cq_post(cq, &n1, nullptr, 101u, SLC_OK) == SLC_OK);
        });
        wait_cq_push_mid_entered();

        size_t n = slc_cq_drain(cq, &ev, 1u, &fl);
        SLC_CHECK(n == 0u);
        SLC_CHECK((fl & SLC_CQ_FLAG_TRANSIENT_EMPTY) != 0u);

        /* Consumer MUST rely exclusively on wake_fn (no polling); if W1 failed to clear wp_,
         * producer would NOT fire wake_fn and wait_for_wake would time out! */
        std::thread waker([&] {
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
            release_cq_push_mid();
        });
        SLC_CHECK(pw.wait_for_wake(3000));
        waker.join();
        prod.join();

        n = slc_cq_drain(cq, &ev, 1u, &fl);
        SLC_CHECK(n == 1u && ev.user_tag == 101u);
        SLC_CHECK(pw.wake_calls.load(std::memory_order_relaxed) > wakes_before_w1);
        SLC_CHECK(pw.write_errors.load(std::memory_order_relaxed) == 0u);
        SLC_CHECK(slc_cq_close(cq) == SLC_OK);
        SLC_CHECK(slc_cq_destroy(cq) == SLC_OK);
    }

    /* Deterministic W2: tail == n1 (!= &stub), n1.next == nullptr, head == n2 != n1 */
    {
        PipeWake pw;
        slc_cq_options_t opts{};
        SLC_CHECK(slc_cq_options_init(&opts, sizeof(opts)) == SLC_OK);
        opts.wake_fn = &PipeWake::wake_fn;
        opts.wake_ctx = &pw;
        slc_cq_t cq = nullptr;
        SLC_CHECK(slc_cq_create(&opts, &cq) == SLC_OK);

        slc_cq_node_t n1{}, n2{};
        SLC_CHECK(slc_cq_node_init(&n1, sizeof(n1)) == SLC_OK);
        SLC_CHECK(slc_cq_node_init(&n2, sizeof(n2)) == SLC_OK);
        SLC_CHECK(slc_cq_post(cq, &n1, nullptr, 201u, SLC_OK) == SLC_OK);
        pw.drain_pending_bytes();

        arm_cq_push_mid_pause();
        std::thread prod2([&] {
            SLC_CHECK(slc_cq_post(cq, &n2, nullptr, 202u, SLC_OK) == SLC_OK);
        });
        wait_cq_push_mid_entered();

        slc_cq_event_t evs[4]{};
        uint32_t fl = 0u;
        size_t n = slc_cq_drain(cq, evs, 4u, &fl);
        SLC_CHECK(n == 0u);
        SLC_CHECK((fl & SLC_CQ_FLAG_TRANSIENT_EMPTY) != 0u);

        std::thread waker([&] {
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
            release_cq_push_mid();
        });
        SLC_CHECK(pw.wait_for_wake(3000));
        waker.join();
        prod2.join();

        n = slc_cq_drain(cq, evs, 4u, &fl);
        SLC_CHECK(n == 2u && evs[0].user_tag == 201u && evs[1].user_tag == 202u);
        SLC_CHECK(pw.write_errors.load(std::memory_order_relaxed) == 0u);
        SLC_CHECK(slc_cq_close(cq) == SLC_OK);
        SLC_CHECK(slc_cq_destroy(cq) == SLC_OK);
    }

    /* Deterministic W3: tail == n1 == head, then producer swaps head before push_stub() */
    {
        PipeWake pw;
        slc_cq_options_t opts{};
        SLC_CHECK(slc_cq_options_init(&opts, sizeof(opts)) == SLC_OK);
        opts.wake_fn = &PipeWake::wake_fn;
        opts.wake_ctx = &pw;
        slc_cq_t cq = nullptr;
        SLC_CHECK(slc_cq_create(&opts, &cq) == SLC_OK);

        slc_cq_node_t n1{}, n2{};
        SLC_CHECK(slc_cq_node_init(&n1, sizeof(n1)) == SLC_OK);
        SLC_CHECK(slc_cq_node_init(&n2, sizeof(n2)) == SLC_OK);
        SLC_CHECK(slc_cq_post(cq, &n1, nullptr, 301u, SLC_OK) == SLC_OK);
        pw.drain_pending_bytes();

        arm_cq_before_push_stub_pause();
        slc_cq_event_t evs[4]{};
        uint32_t fl = 0u;
        size_t first_n = 99u;
        std::atomic<bool> first_drain_done{false};

        std::thread consumer([&] {
            first_n = slc_cq_drain(cq, evs, 4u, &fl);
            first_drain_done.store(true, std::memory_order_release);
            SLC_CHECK(first_n == 0u);
            SLC_CHECK((fl & SLC_CQ_FLAG_TRANSIENT_EMPTY) != 0u);
            /* Park strictly on wake_fn */
            SLC_CHECK(pw.wait_for_wake(3000));
            const size_t n2_cnt = slc_cq_drain(cq, evs, 4u, &fl);
            SLC_CHECK(n2_cnt == 2u && evs[0].user_tag == 301u && evs[1].user_tag == 302u);
        });

        wait_cq_before_push_stub_entered();
        arm_cq_push_mid_pause();
        std::thread prod2([&] {
            SLC_CHECK(slc_cq_post(cq, &n2, nullptr, 302u, SLC_OK) == SLC_OK);
        });
        wait_cq_push_mid_entered();

        /* Resume consumer so push_stub() swaps head_ to &stub_ while n1->next is still null (W3) */
        release_cq_before_push_stub();
        while (!first_drain_done.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
        /* Now let producer finish linking n1->next = n2 and firing wake_fn */
        release_cq_push_mid();

        prod2.join();
        consumer.join();
        SLC_CHECK(pw.write_errors.load(std::memory_order_relaxed) == 0u);
        SLC_CHECK(slc_cq_close(cq) == SLC_OK);
        SLC_CHECK(slc_cq_destroy(cq) == SLC_OK);
    }
#endif

    /* Controlled-backlog wake coalescing subtest (N8): post 64 events while consumer is idle
     * and assert exactly 1 wake_fn call (64x coalescing, deterministic regardless of scheduler). */
    {
        PipeWake pw_coal;
        slc_cq_options_t copts{};
        SLC_CHECK(slc_cq_options_init(&copts, sizeof(copts)) == SLC_OK);
        copts.wake_fn = &PipeWake::wake_fn;
        copts.wake_ctx = &pw_coal;
        slc_cq_t ccq = nullptr;
        SLC_CHECK(slc_cq_create(&copts, &ccq) == SLC_OK);

        slc_cq_node_t nodes[64]{};
        for (int i = 0; i < 64; ++i) {
            SLC_CHECK(slc_cq_node_init(&nodes[i], sizeof(nodes[i])) == SLC_OK);
            SLC_CHECK(slc_cq_post(ccq, &nodes[i], nullptr, static_cast<uint64_t>(i), SLC_OK) == SLC_OK);
        }
        SLC_CHECK(pw_coal.wake_calls.load(std::memory_order_relaxed) == 1u);
        SLC_CHECK(pw_coal.wait_for_wake(3000));
        slc_cq_event_t evs[64]{};
        uint32_t fl = 0u;
        SLC_CHECK(slc_cq_drain(ccq, evs, 64u, &fl) == 64u);
        SLC_CHECK(pw_coal.write_errors.load(std::memory_order_relaxed) == 0u);
        SLC_CHECK(slc_cq_close(ccq) == SLC_OK);
        SLC_CHECK(slc_cq_destroy(ccq) == SLC_OK);
    }

    /* Multi-producer wake coalescing stress: 1,000,000 unique events per run (4 x 500 x 500),
     * lock-free PipeWake, consumer strictly parks after non-MORE drain (including TRANSIENT_EMPTY). */
    PipeWake pw;
    slc_cq_options_t opts{};
    SLC_CHECK(slc_cq_options_init(&opts, sizeof(opts)) == SLC_OK);
    opts.wake_fn = &PipeWake::wake_fn;
    opts.wake_ctx = &pw;
    slc_cq_t cq = nullptr;
    SLC_CHECK(slc_cq_create(&opts, &cq) == SLC_OK);

    static constexpr int kProducers = 4;
    static constexpr int kNodesPerProducer = 500;
    static constexpr int kRounds = 500;
    static constexpr uint64_t kTotalEvents =
        static_cast<uint64_t>(kProducers) * kNodesPerProducer * kRounds; /* 1,000,000 */
    static_assert(kTotalEvents == 1000000ULL, "Must deliver >= 1,000,000 events per round");

    std::atomic<uint64_t> consumed{0};
    std::vector<std::atomic<uint64_t>> prod_done(kProducers);
    for (int p = 0; p < kProducers; ++p) {
        prod_done[p].store(0, std::memory_order_relaxed);
    }

    std::thread consumer([&] {
        uint64_t expected_seq[kProducers]{};
        slc_cq_event_t batch[128]{};
        while (consumed.load(std::memory_order_acquire) < kTotalEvents) {
            uint32_t fl = 0u;
            const size_t n = slc_cq_drain(cq, batch, 128u, &fl);
            if (n > 0u) {
                for (size_t i = 0u; i < n; ++i) {
                    SLC_CHECK(batch[i].kind == SLC_CQ_EVENT_USER_NODE);
                    const uint64_t tag = batch[i].user_tag;
                    const uint64_t p = tag >> 32u;
                    const uint64_t seq = tag & 0xFFFFFFFFULL;
                    SLC_CHECK(p < static_cast<uint64_t>(kProducers));
                    SLC_CHECK(seq == expected_seq[p]);
                    ++expected_seq[p];
                    prod_done[p].fetch_add(1, std::memory_order_release);
                }
                const uint64_t total_now = consumed.fetch_add(n, std::memory_order_release) + n;
                if (total_now >= kTotalEvents) {
                    break;
                }
                if ((fl & SLC_CQ_FLAG_MORE) != 0u) {
                    continue;
                }
            }
            /* Whether n == 0 (EMPTY or TRANSIENT_EMPTY) or n < 128 (!MORE),
             * drain() has already armed wake_fn; park strictly on poll() with timeout. */
            SLC_CHECK(pw.wait_for_wake(5000));
        }
    });

    std::vector<std::thread> producers;
    producers.reserve(kProducers);
    for (int p = 0; p < kProducers; ++p) {
        producers.emplace_back([&, p] {
            std::vector<slc_cq_node_t> nodes(kNodesPerProducer);
            for (int i = 0; i < kNodesPerProducer; ++i) {
                SLC_CHECK(slc_cq_node_init(&nodes[i], sizeof(slc_cq_node_t)) == SLC_OK);
            }
            for (int r = 0; r < kRounds; ++r) {
                const uint64_t base_seq = static_cast<uint64_t>(r) * kNodesPerProducer;
                const uint64_t target_done = base_seq + kNodesPerProducer;
                for (int i = 0; i < kNodesPerProducer; ++i) {
                    const uint64_t tag =
                        (static_cast<uint64_t>(p) << 32u) | (base_seq + static_cast<uint64_t>(i));
                    SLC_CHECK(slc_cq_post(cq, &nodes[i], nullptr, tag, SLC_OK) == SLC_OK);
                }
                while (prod_done[p].load(std::memory_order_acquire) < target_done) {
                    std::this_thread::yield();
                }
            }
        });
    }

    for (auto& t : producers) {
        t.join();
    }
    consumer.join();

    SLC_CHECK(consumed.load(std::memory_order_acquire) == kTotalEvents);
    SLC_CHECK(pw.write_errors.load(std::memory_order_relaxed) == 0u);
    const uint64_t wakes = pw.wake_calls.load(std::memory_order_relaxed);
    SLC_CHECK(wakes > 0u);
    const double ratio = static_cast<double>(kTotalEvents) / static_cast<double>(wakes);
    std::printf("test_v03_l0_features: CQ MPSC events=%llu wakes=%llu coalesce_ratio=%.1fx\n",
                static_cast<unsigned long long>(kTotalEvents),
                static_cast<unsigned long long>(wakes), ratio);

    SLC_CHECK(slc_cq_close(cq) == SLC_OK);
    SLC_CHECK(slc_cq_destroy(cq) == SLC_OK);
}

/* --------------------------------------------------------------------------
 * P1-BLOCK-1/2/3 targeted regression tests
 * -------------------------------------------------------------------------- */
void test_p1_block1_committer_cleanup_vs_group_worker() {
    slc_engine_t eng = make_engine(1u);
    slc_group_t grp = nullptr;
    SLC_CHECK(slc_group_create(eng, SLC_LANE_FAST, 0u, &grp) == SLC_OK);

    struct Ctx {
        slc_group_t grp = nullptr;
        slc_committer_t comm = nullptr;
        std::atomic<bool> worker_started{false};
        std::atomic<bool> cleanup_entered{false};
        std::atomic<slc_err_t> worker_destroy_rc{SLC_OK};
        std::atomic<slc_err_t> cleanup_grp_rc{SLC_ERR_INTERNAL};
    } ctx;
    ctx.grp = grp;

    auto sink = [](uint32_t, void*, void*) noexcept -> slc_err_t { return SLC_OK; };
    auto destroy_art = [](void* raw) noexcept {
        auto* c = static_cast<Ctx*>(raw);
        c->cleanup_entered.store(true, std::memory_order_release);
        c->cleanup_grp_rc.store(slc_group_destroy(c->grp), std::memory_order_release);
    };

    slc_committer_t comm = nullptr;
    SLC_CHECK(slc_committer_create(eng, 2u, 2u, sink, destroy_art, nullptr, &comm) == SLC_OK);
    ctx.comm = comm;

    /* Submit out-of-order ordinal 1 so drain_scheduled_ == false and artifact is buffered */
    SLC_CHECK(slc_committer_submit(comm, 1u, &ctx) == SLC_OK);

    auto worker_fn = [](uint32_t, void*, void* raw) noexcept {
        auto* c = static_cast<Ctx*>(raw);
        c->worker_started.store(true, std::memory_order_release);
        while (!c->cleanup_entered.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
        /* Must return WOULD_DEADLOCK rather than blocking on closing_cleanup_active_ */
        c->worker_destroy_rc.store(slc_committer_destroy(c->comm), std::memory_order_release);
    };
    SLC_CHECK(slc_group_submit(grp, 0u, SLC_PRIO_P1_COMPUTE,
                               nullptr, 0u, worker_fn, &ctx, nullptr) == SLC_OK);
    SLC_CHECK(slc_group_seal(grp) == SLC_OK);
    while (!ctx.worker_started.load(std::memory_order_acquire)) {
        std::this_thread::yield();
    }

    SLC_CHECK(slc_engine_request_close(eng) == SLC_OK);
    SLC_CHECK(ctx.cleanup_grp_rc.load(std::memory_order_acquire) == SLC_ERR_WOULD_DEADLOCK);
    SLC_CHECK(slc_group_destroy(grp) == SLC_OK);
    SLC_CHECK(ctx.worker_destroy_rc.load(std::memory_order_acquire) == SLC_ERR_WOULD_DEADLOCK);
    SLC_CHECK(slc_committer_destroy(comm) == SLC_OK);
    SLC_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
}

void test_p1_block2_sync_waiter_woken_before_user_callback() {
    slc_engine_t eng1 = make_engine(1u);
    slc_engine_t eng2 = make_engine(1u);
    slc_gate_t gate = make_gate_ex(eng1, 100, 0);
    slc_group_t grp = nullptr;
    SLC_CHECK(slc_group_create(eng2, SLC_LANE_FAST, 0u, &grp) == SLC_OK);

    /* Fill gate completely */
    slc_lease_token_t hold = 0;
    SLC_CHECK(slc_gate_acquire_sync(gate, nullptr, 0u, SLC_LANE_FAST, 100, &hold) == SLC_OK);

    struct Ctx {
        slc_gate_t gate = nullptr;
        slc_group_t grp = nullptr;
        std::atomic<slc_err_t> cb_destroy_rc{SLC_ERR_INTERNAL};
        std::atomic<slc_err_t> sync_rc{SLC_OK};
        std::atomic<bool> b_woken{false};
    } ctx;
    ctx.gate = gate;
    ctx.grp = grp;

    /* Enqueue A (user callback) first */
    slc_op_storage_t stA{};
    slc_lease_token_t lA = 0;
    slc_op_t opA = nullptr;
    auto cbA = [](void* raw, slc_err_t ec, slc_lease_token_t) noexcept {
        auto* c = static_cast<Ctx*>(raw);
        SLC_CHECK(ec == SLC_ERR_ENGINE_CLOSING);
        /* Under R6 Universal Non-Blocking Callback Law, group_destroy inside gate_cb returns WOULD_DEADLOCK. */
        c->cb_destroy_rc.store(slc_group_destroy(c->grp), std::memory_order_release);
        /* Prove Pass 1b already woke sync waiter B BEFORE Pass 2 cbA returned (zero deadlock). */
        while (!c->b_woken.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
    };
    SLC_CHECK(slc_gate_acquire_async(gate, nullptr, 0u, SLC_LANE_FAST, 50,
                                     &stA, cbA, &ctx, &lA, &opA) == SLC_PENDING);

    /* Enqueue B (acquire_sync) second from grp's last ticket on eng2 */
    auto taskB = [](uint32_t, void*, void* raw) noexcept {
        auto* c = static_cast<Ctx*>(raw);
        slc_lease_token_t lB = 0;
        c->sync_rc.store(
            slc_gate_acquire_sync(c->gate, nullptr, 0u, SLC_LANE_FAST, 50, &lB),
            std::memory_order_release);
        c->b_woken.store(true, std::memory_order_release);
    };
    SLC_CHECK(slc_group_submit(grp, 0u, SLC_PRIO_P1_COMPUTE,
                               nullptr, 0u, taskB, &ctx, nullptr) == SLC_OK);
    SLC_CHECK(slc_group_seal(grp) == SLC_OK);

    /* Wait until both A and B are queued on gate */
    for (;;) {
        slc_gate_stats_t gs{};
        gs.struct_size = sizeof(gs);
        gs.abi_version = SLC_ABI_VERSION_1_3;
        SLC_CHECK(slc_gate_get_stats(gate, &gs) == SLC_OK);
        if (gs.queued_fast == 2u) {
            break;
        }
        std::this_thread::yield();
    }

    /* Request close on eng1 cancels [A, B] in one batch; B must wake before A's cb runs */
    SLC_CHECK(slc_engine_request_close(eng1) == SLC_OK);
    SLC_CHECK(ctx.cb_destroy_rc.load(std::memory_order_acquire) == SLC_ERR_WOULD_DEADLOCK);
    SLC_CHECK(ctx.sync_rc.load(std::memory_order_acquire) == SLC_ERR_ENGINE_CLOSING);
    SLC_CHECK(slc_group_destroy(grp) == SLC_OK);

    SLC_CHECK(slc_gate_release(gate, hold) == SLC_OK);
    SLC_CHECK(slc_gate_destroy(gate) == SLC_OK);
    SLC_CHECK(slc_engine_destroy(eng1, 5000u) == SLC_OK);
    SLC_CHECK(slc_engine_destroy(eng2, 5000u) == SLC_OK);
}

void test_p1_block3_external_close_vs_timer_cb_wait_all() {
    slc_engine_t eng = make_engine(1u);
    slc_gate_t gate = make_gate_ex(eng, 100, 0, 0u, 0u, 0, SLC_DEADLINE_MODE_ACTIVE);

    auto sink = [](uint32_t, void*, void*) noexcept -> slc_err_t { return SLC_OK; };
    slc_committer_t comm = nullptr;
    SLC_CHECK(slc_committer_create(eng, 2u, 2u, sink, nullptr, nullptr, &comm) == SLC_OK);

    slc_lease_token_t hold = 0;
    SLC_CHECK(slc_gate_acquire_sync(gate, nullptr, 0u, SLC_LANE_FAST, 100, &hold) == SLC_OK);

    struct Ctx {
        slc_committer_t comm = nullptr;
        std::atomic<bool> timer_cb_entered{false};
        std::atomic<slc_err_t> wait_rc{SLC_OK};
        std::atomic<slc_err_t> destroy_rc{SLC_OK};
    } ctx;
    ctx.comm = comm;

    slc_op_attrs_t attrs{};
    SLC_CHECK(slc_op_attrs_init(&attrs, sizeof(attrs)) == SLC_OK);
    attrs.queue_deadline_ms = 15u;

    slc_op_storage_t st{};
    slc_lease_token_t l = 0;
    slc_op_t op = nullptr;
    auto cb = [](void* raw, slc_err_t ec, slc_lease_token_t) noexcept {
        auto* c = static_cast<Ctx*>(raw);
        SLC_CHECK(ec == SLC_ERR_DEADLINE_EXCEEDED);
        c->wait_rc.store(slc_committer_wait_all(c->comm, nullptr, nullptr),
                         std::memory_order_release);
        c->destroy_rc.store(slc_committer_destroy(c->comm),
                            std::memory_order_release);
        c->timer_cb_entered.store(true, std::memory_order_release);
    };
    /* Register an external thread in wait_all(comm) BEFORE timer fires so we prove timer thread
     * calling destroy(comm) returns WOULD_DEADLOCK immediately without mutating done_ or waiting
     * on waiters_ (BLOCK-02 residual). */
#if defined(SLUICE_ENABLE_TEST_HOOKS)
    g_committer_wait_entered.store(false, std::memory_order_release);
#endif
    std::atomic<slc_err_t> ext_wait_rc{SLC_OK};
    std::thread t_ext_wait([&] {
        ext_wait_rc.store(slc_committer_wait_all(comm, nullptr, nullptr),
                          std::memory_order_release);
    });
#if defined(SLUICE_ENABLE_TEST_HOOKS)
    while (!g_committer_wait_entered.load(std::memory_order_acquire)) {
        std::this_thread::yield();
    }
#endif
    SLC_CHECK(slc_gate_acquire_async_ex(gate, nullptr, 0u, SLC_LANE_FAST, 50,
                                        &attrs, &st, cb, &ctx, &l, &op) == SLC_PENDING);

    while (!ctx.timer_cb_entered.load(std::memory_order_acquire)) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }

    /* Timer thread calling wait_all() AND destroy() on Committer MUST immediately return
     * WOULD_DEADLOCK without mutating done_ or waiting on waiters_ (BLOCK-02). */
    SLC_CHECK(ctx.wait_rc.load(std::memory_order_acquire) == SLC_ERR_WOULD_DEADLOCK);
    SLC_CHECK(ctx.destroy_rc.load(std::memory_order_acquire) == SLC_ERR_WOULD_DEADLOCK);
    slc_committer_stats_t cs{};
    cs.struct_size = static_cast<uint32_t>(sizeof(cs));
    cs.abi_version = SLC_COMMITTER_STATS_ABI_VERSION;
    SLC_CHECK(slc_committer_get_stats(comm, &cs) == SLC_OK);
    SLC_CHECK(cs.done == 0u);

    SLC_CHECK(slc_engine_request_close(eng) == SLC_OK);
    t_ext_wait.join();
    SLC_CHECK(ext_wait_rc.load(std::memory_order_acquire) == SLC_ERR_ENGINE_CLOSING);

    SLC_CHECK(slc_gate_release(gate, hold) == SLC_OK);
    SLC_CHECK(slc_committer_destroy(comm) == SLC_OK);
    SLC_CHECK(slc_gate_destroy(gate) == SLC_OK);
    SLC_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
}

/* --------------------------------------------------------------------------
 * R2 BLOCK-01..04 & MAJOR-12 targeted regression tests
 * -------------------------------------------------------------------------- */
void test_r2_block01_cross_engine_committer_group_destroy() {
    slc_engine_t eng1 = make_engine(1u);
    slc_engine_t eng2 = make_engine(1u);
    slc_group_t grp2 = nullptr;
    SLC_CHECK(slc_group_create(eng2, SLC_LANE_FAST, 0u, &grp2) == SLC_OK);

    struct Ctx {
        slc_group_t grp2 = nullptr;
        slc_committer_t comm1 = nullptr;
        std::atomic<bool> worker_started{false};
        std::atomic<bool> cleanup_entered{false};
        std::atomic<slc_err_t> worker_destroy_rc{SLC_OK};
        std::atomic<slc_err_t> worker_wait_rc{SLC_OK};
        std::atomic<slc_err_t> cleanup_grp_rc{SLC_ERR_INTERNAL};
    } ctx;
    ctx.grp2 = grp2;

    auto sink = [](uint32_t, void*, void*) noexcept -> slc_err_t { return SLC_OK; };
    auto destroy_art = [](void* raw) noexcept {
        auto* c = static_cast<Ctx*>(raw);
        c->cleanup_entered.store(true, std::memory_order_release);
        c->cleanup_grp_rc.store(slc_group_destroy(c->grp2), std::memory_order_release);
    };

    slc_committer_t comm1 = nullptr;
    SLC_CHECK(slc_committer_create(eng1, 2u, 2u, sink, destroy_art, nullptr, &comm1) == SLC_OK);
    ctx.comm1 = comm1;
    SLC_CHECK(slc_committer_submit(comm1, 1u, &ctx) == SLC_OK);

    auto worker_fn = [](uint32_t, void*, void* raw) noexcept {
        auto* c = static_cast<Ctx*>(raw);
        c->worker_started.store(true, std::memory_order_release);
        while (!c->cleanup_entered.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
        /* Cross-engine worker on eng2 MUST get WOULD_DEADLOCK for both destroy & wait_all */
        c->worker_destroy_rc.store(slc_committer_destroy(c->comm1), std::memory_order_release);
        c->worker_wait_rc.store(slc_committer_wait_all(c->comm1, nullptr, nullptr),
                                std::memory_order_release);
    };
    SLC_CHECK(slc_group_submit(grp2, 0u, SLC_PRIO_P1_COMPUTE,
                               nullptr, 0u, worker_fn, &ctx, nullptr) == SLC_OK);
    SLC_CHECK(slc_group_seal(grp2) == SLC_OK);
    while (!ctx.worker_started.load(std::memory_order_acquire)) {
        std::this_thread::yield();
    }

    SLC_CHECK(slc_engine_request_close(eng1) == SLC_OK);
    SLC_CHECK(ctx.cleanup_grp_rc.load(std::memory_order_acquire) == SLC_ERR_WOULD_DEADLOCK);
    SLC_CHECK(slc_group_destroy(grp2) == SLC_OK);
    SLC_CHECK(ctx.worker_destroy_rc.load(std::memory_order_acquire) == SLC_ERR_WOULD_DEADLOCK);
    SLC_CHECK(ctx.worker_wait_rc.load(std::memory_order_acquire) == SLC_ERR_WOULD_DEADLOCK);
    SLC_CHECK(slc_committer_destroy(comm1) == SLC_OK);
    SLC_CHECK(slc_engine_destroy(eng1, 5000u) == SLC_OK);
    SLC_CHECK(slc_engine_destroy(eng2, 5000u) == SLC_OK);
}

void test_r2_block02_timer_cb_vs_step2_gate_destroy_and_reentrant_close() {
    /* Path A: ACTIVE Gate expire callback releases last lease and checks wait_all -> WOULD_DEADLOCK,
     * then waits on user cv while external request_close() Step 2 artifact destructor attempts
     * slc_gate_destroy(gate) -> WOULD_DEADLOCK and releases timer cb; main thread then destroys gate. */
    {
        slc_engine_t eng = make_engine(1u);
        slc_gate_t gate = make_gate_ex(eng, 100, 0, 0u, 0u, 0, SLC_DEADLINE_MODE_ACTIVE);

        struct Ctx {
            slc_gate_t gate = nullptr;
            slc_lease_token_t hold = 0u;
            slc_committer_t comm = nullptr;
            std::mutex mu;
            std::condition_variable cv;
            bool timer_cb_entered = false;
            bool allow_timer_exit = false;
            std::atomic<slc_err_t> wait_rc{SLC_OK};
            std::atomic<slc_err_t> gate_destroy_rc{SLC_ERR_INTERNAL};
        } ctx;
        ctx.gate = gate;

        auto sink = [](uint32_t, void*, void*) noexcept -> slc_err_t { return SLC_OK; };
        auto destroy_art = [](void* raw) noexcept {
            auto* c = static_cast<Ctx*>(raw);
            c->gate_destroy_rc.store(slc_gate_destroy(c->gate), std::memory_order_release);
            {
                std::lock_guard<std::mutex> lk(c->mu);
                c->allow_timer_exit = true;
            }
            c->cv.notify_all();
        };
        slc_committer_t comm = nullptr;
        SLC_CHECK(slc_committer_create(eng, 2u, 2u, sink, destroy_art, nullptr, &comm) == SLC_OK);
        ctx.comm = comm;
        SLC_CHECK(slc_committer_submit(comm, 1u, &ctx) == SLC_OK);

        SLC_CHECK(slc_gate_acquire_sync(gate, nullptr, 0u, SLC_LANE_FAST, 100, &ctx.hold) == SLC_OK);

        slc_op_attrs_t attrs{};
        SLC_CHECK(slc_op_attrs_init(&attrs, sizeof(attrs)) == SLC_OK);
        attrs.queue_deadline_ms = 15u;
        slc_op_storage_t st{};
        slc_lease_token_t l = 0u;
        slc_op_t op = nullptr;
        auto cb = [](void* raw, slc_err_t ec, slc_lease_token_t) noexcept {
            auto* c = static_cast<Ctx*>(raw);
            SLC_CHECK(ec == SLC_ERR_DEADLINE_EXCEEDED);
            SLC_CHECK(slc_gate_release(c->gate, c->hold) == SLC_OK);
            c->wait_rc.store(slc_committer_wait_all(c->comm, nullptr, nullptr),
                             std::memory_order_release);
            std::unique_lock<std::mutex> lk(c->mu);
            c->timer_cb_entered = true;
            c->cv.notify_all();
            c->cv.wait(lk, [&] { return c->allow_timer_exit; });
        };
        SLC_CHECK(slc_gate_acquire_async_ex(gate, nullptr, 0u, SLC_LANE_FAST, 50,
                                            &attrs, &st, cb, &ctx, &l, &op) == SLC_PENDING);

        {
            std::unique_lock<std::mutex> lk(ctx.mu);
            ctx.cv.wait(lk, [&] { return ctx.timer_cb_entered; });
        }

        SLC_CHECK(slc_engine_request_close(eng) == SLC_OK);
        SLC_CHECK(ctx.gate_destroy_rc.load(std::memory_order_acquire) == SLC_ERR_WOULD_DEADLOCK);
        SLC_CHECK(ctx.wait_rc.load(std::memory_order_acquire) == SLC_ERR_WOULD_DEADLOCK);
        SLC_CHECK(slc_gate_destroy(gate) == SLC_OK);
        SLC_CHECK(slc_committer_destroy(comm) == SLC_OK);
        SLC_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
    }

    /* Path B: Step 1 user callback reenters slc_engine_request_close(eng) while timer thread is
     * active; inner request_close() MUST NOT prematurely wait on timer before Step 2 releases it! */
    {
        slc_engine_t eng = make_engine(1u);
        slc_gate_t g_timer = make_gate_ex(eng, 100, 0, 0u, 0u, 0, SLC_DEADLINE_MODE_ACTIVE);
        slc_gate_t g_step1 = make_gate_ex(eng, 100, 0);

        struct Ctx {
            slc_engine_t eng = nullptr;
            std::mutex mu;
            std::condition_variable cv;
            bool timer_cb_entered = false;
            bool allow_timer_exit = false;
            std::atomic<slc_err_t> reentrant_close_rc{SLC_ERR_INTERNAL};
        } ctx;
        ctx.eng = eng;

        auto sink = [](uint32_t, void*, void*) noexcept -> slc_err_t { return SLC_OK; };
        auto destroy_art = [](void* raw) noexcept {
            auto* c = static_cast<Ctx*>(raw);
            {
                std::lock_guard<std::mutex> lk(c->mu);
                c->allow_timer_exit = true;
            }
            c->cv.notify_all();
        };
        slc_committer_t comm = nullptr;
        SLC_CHECK(slc_committer_create(eng, 2u, 2u, sink, destroy_art, nullptr, &comm) == SLC_OK);
        SLC_CHECK(slc_committer_submit(comm, 1u, &ctx) == SLC_OK);

        slc_lease_token_t h_timer = 0u, h_step1 = 0u;
        SLC_CHECK(slc_gate_acquire_sync(g_timer, nullptr, 0u, SLC_LANE_FAST, 100, &h_timer) == SLC_OK);
        SLC_CHECK(slc_gate_acquire_sync(g_step1, nullptr, 0u, SLC_LANE_FAST, 100, &h_step1) == SLC_OK);

        slc_op_attrs_t attrs{};
        SLC_CHECK(slc_op_attrs_init(&attrs, sizeof(attrs)) == SLC_OK);
        attrs.queue_deadline_ms = 15u;
        slc_op_storage_t st_timer{}, st_step1{};
        slc_lease_token_t lt = 0u, ls = 0u;
        slc_op_t opt = nullptr, ops = nullptr;

        auto timer_cb = [](void* raw, slc_err_t ec, slc_lease_token_t) noexcept {
            auto* c = static_cast<Ctx*>(raw);
            SLC_CHECK(ec == SLC_ERR_DEADLINE_EXCEEDED);
            std::unique_lock<std::mutex> lk(c->mu);
            c->timer_cb_entered = true;
            c->cv.notify_all();
            c->cv.wait(lk, [&] { return c->allow_timer_exit; });
        };
        auto step1_cb = [](void* raw, slc_err_t ec, slc_lease_token_t) noexcept {
            auto* c = static_cast<Ctx*>(raw);
            SLC_CHECK(ec == SLC_ERR_ENGINE_CLOSING);
            c->reentrant_close_rc.store(slc_engine_request_close(c->eng),
                                        std::memory_order_release);
        };
        SLC_CHECK(slc_gate_acquire_async_ex(g_timer, nullptr, 0u, SLC_LANE_FAST, 50,
                                            &attrs, &st_timer, timer_cb, &ctx, &lt, &opt) == SLC_PENDING);
        SLC_CHECK(slc_gate_acquire_async(g_step1, nullptr, 0u, SLC_LANE_FAST, 50,
                                         &st_step1, step1_cb, &ctx, &ls, &ops) == SLC_PENDING);

        {
            std::unique_lock<std::mutex> lk(ctx.mu);
            ctx.cv.wait(lk, [&] { return ctx.timer_cb_entered; });
        }

        SLC_CHECK(slc_engine_request_close(eng) == SLC_OK);
        SLC_CHECK(ctx.reentrant_close_rc.load(std::memory_order_acquire) == SLC_OK);

        SLC_CHECK(slc_gate_release(g_timer, h_timer) == SLC_OK);
        SLC_CHECK(slc_gate_release(g_step1, h_step1) == SLC_OK);
        SLC_CHECK(slc_committer_destroy(comm) == SLC_OK);
        SLC_CHECK(slc_gate_destroy(g_step1) == SLC_OK);
        SLC_CHECK(slc_gate_destroy(g_timer) == SLC_OK);
        SLC_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
    }

    /* Path C (BLOCK-02 R3 counterexample 1): Normal slc_committer_destroy(C) whose destroy_artifact
     * calls slc_engine_request_close(E) while a timer callback is waiting for destroy(C) to complete.
     * Must NOT deadlock waiting on firing_cb_active_ inside destroy_artifact! */
    {
        slc_engine_t eng = make_engine(1u);
        slc_gate_t gate = make_gate_ex(eng, 100, 0, 0u, 0u, 0, SLC_DEADLINE_MODE_ACTIVE);

        struct Ctx {
            slc_engine_t eng = nullptr;
            std::mutex mu;
            std::condition_variable cv;
            bool timer_cb_entered = false;
            bool allow_timer_exit = false;
            std::atomic<slc_err_t> close_rc{SLC_ERR_INTERNAL};
        } ctx;
        ctx.eng = eng;

        auto sink = [](uint32_t, void*, void*) noexcept -> slc_err_t { return SLC_OK; };
        auto destroy_art = [](void* raw) noexcept {
            auto* c = static_cast<Ctx*>(raw);
            c->close_rc.store(slc_engine_request_close(c->eng), std::memory_order_release);
        };
        slc_committer_t comm = nullptr;
        SLC_CHECK(slc_committer_create(eng, 2u, 2u, sink, destroy_art, nullptr, &comm) == SLC_OK);
        SLC_CHECK(slc_committer_submit(comm, 1u, &ctx) == SLC_OK);

        slc_lease_token_t hold = 0u;
        SLC_CHECK(slc_gate_acquire_sync(gate, nullptr, 0u, SLC_LANE_FAST, 100, &hold) == SLC_OK);

        slc_op_attrs_t attrs{};
        SLC_CHECK(slc_op_attrs_init(&attrs, sizeof(attrs)) == SLC_OK);
        attrs.queue_deadline_ms = 15u;
        slc_op_storage_t st{};
        slc_lease_token_t l = 0u;
        slc_op_t op = nullptr;
        auto timer_cb = [](void* raw, slc_err_t ec, slc_lease_token_t) noexcept {
            auto* c = static_cast<Ctx*>(raw);
            SLC_CHECK(ec == SLC_ERR_DEADLINE_EXCEEDED);
            std::unique_lock<std::mutex> lk(c->mu);
            c->timer_cb_entered = true;
            c->cv.notify_all();
            c->cv.wait(lk, [&] { return c->allow_timer_exit; });
        };
        SLC_CHECK(slc_gate_acquire_async_ex(gate, nullptr, 0u, SLC_LANE_FAST, 50,
                                            &attrs, &st, timer_cb, &ctx, &l, &op) == SLC_PENDING);
        {
            std::unique_lock<std::mutex> lk(ctx.mu);
            ctx.cv.wait(lk, [&] { return ctx.timer_cb_entered; });
        }

        /* Normal destroy(comm) runs destroy_art -> request_close(eng) while timer_cb is still blocked! */
        SLC_CHECK(slc_committer_destroy(comm) == SLC_OK);
        SLC_CHECK(ctx.close_rc.load(std::memory_order_acquire) == SLC_OK);

        /* Release timer_cb after destroy(comm) succeeded */
        {
            std::lock_guard<std::mutex> lk(ctx.mu);
            ctx.allow_timer_exit = true;
        }
        ctx.cv.notify_all();

        SLC_CHECK(slc_gate_release(gate, hold) == SLC_OK);
        SLC_CHECK(slc_gate_destroy(gate) == SLC_OK);
        SLC_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
    }

    /* Path D (BLOCK-02 R3 counterexample 2): Committer sink worker calls slc_engine_request_close(E)
     * while a timer callback is waiting for that sink to finish. Must NOT deadlock! */
    {
        slc_engine_t eng = make_engine(1u);
        slc_gate_t gate = make_gate_ex(eng, 100, 0, 0u, 0u, 0, SLC_DEADLINE_MODE_ACTIVE);

        struct Ctx {
            slc_engine_t eng = nullptr;
            std::mutex mu;
            std::condition_variable cv;
            bool timer_cb_entered = false;
            bool allow_timer_exit = false;
            std::atomic<slc_err_t> sink_close_rc{SLC_ERR_INTERNAL};
        } ctx;
        ctx.eng = eng;

        auto sink = [](uint32_t, void* art, void*) noexcept -> slc_err_t {
            auto* c = static_cast<Ctx*>(art);
            c->sink_close_rc.store(slc_engine_request_close(c->eng), std::memory_order_release);
            {
                std::lock_guard<std::mutex> lk(c->mu);
                c->allow_timer_exit = true;
            }
            c->cv.notify_all();
            return SLC_OK;
        };
        slc_committer_t comm = nullptr;
        SLC_CHECK(slc_committer_create(eng, 1u, 1u, sink, nullptr, nullptr, &comm) == SLC_OK);

        slc_lease_token_t hold = 0u;
        SLC_CHECK(slc_gate_acquire_sync(gate, nullptr, 0u, SLC_LANE_FAST, 100, &hold) == SLC_OK);

        slc_op_attrs_t attrs{};
        SLC_CHECK(slc_op_attrs_init(&attrs, sizeof(attrs)) == SLC_OK);
        attrs.queue_deadline_ms = 15u;
        slc_op_storage_t st{};
        slc_lease_token_t l = 0u;
        slc_op_t op = nullptr;
        auto timer_cb = [](void* raw, slc_err_t ec, slc_lease_token_t) noexcept {
            auto* c = static_cast<Ctx*>(raw);
            SLC_CHECK(ec == SLC_ERR_DEADLINE_EXCEEDED);
            std::unique_lock<std::mutex> lk(c->mu);
            c->timer_cb_entered = true;
            c->cv.notify_all();
            c->cv.wait(lk, [&] { return c->allow_timer_exit; });
        };
        SLC_CHECK(slc_gate_acquire_async_ex(gate, nullptr, 0u, SLC_LANE_FAST, 50,
                                            &attrs, &st, timer_cb, &ctx, &l, &op) == SLC_PENDING);
        {
            std::unique_lock<std::mutex> lk(ctx.mu);
            ctx.cv.wait(lk, [&] { return ctx.timer_cb_entered; });
        }

        SLC_CHECK(slc_committer_submit(comm, 0u, &ctx) == SLC_OK);
        SLC_CHECK(slc_committer_wait_all(comm, nullptr, nullptr) == SLC_OK);
        SLC_CHECK(ctx.sink_close_rc.load(std::memory_order_acquire) == SLC_OK);

        SLC_CHECK(slc_gate_release(gate, hold) == SLC_OK);
        SLC_CHECK(slc_committer_destroy(comm) == SLC_OK);
        SLC_CHECK(slc_gate_destroy(gate) == SLC_OK);
        SLC_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
    }
}

void test_r2_block03_lane_single_worker_sync_handoff_and_inline_contract() {
    slc_engine_t eng = make_engine(1u); /* Single worker! */
    slc_lane_t lane = make_lane_ex(eng, 1u); /* Capacity 1! */
    slc_group_t grp = nullptr;
    SLC_CHECK(slc_group_create(eng, SLC_LANE_FAST, 0u, &grp) == SLC_OK);

    std::mutex mu;
    std::condition_variable cv;
    bool hold_in = false, hold_go = false;
    struct Hold {
        std::mutex* mu;
        std::condition_variable* cv;
        bool* in;
        bool* go;
        std::thread::id release_tid;
    } h{&mu, &cv, &hold_in, &hold_go, {}};

    auto hold_leaf = [](uint32_t, void*, void* raw) noexcept -> slc_err_t {
        auto* p = static_cast<Hold*>(raw);
        p->release_tid = std::this_thread::get_id();
        std::unique_lock<std::mutex> lk(*p->mu);
        *p->in = true;
        p->cv->notify_all();
        p->cv->wait(lk, [&] { return *p->go; });
        return SLC_OK;
    };
    std::thread t_hold([&] {
        slc_err_t rc = SLC_OK;
        SLC_CHECK(slc_lane_run_sync(lane, nullptr, 0u, SLC_LANE_FAST, hold_leaf, &h, &rc) == SLC_OK);
    });
    {
        std::unique_lock<std::mutex> lk(mu);
        cv.wait(lk, [&] { return hold_in; });
    }

    struct Ctx {
        slc_lane_t lane = nullptr;
        slc_group_t grp = nullptr;
        std::thread::id leaf_a_tid{};
        std::thread::id leaf_b_tid{};
        std::thread::id sync_leaf_tid{};
        std::atomic<bool> worker_enqueued{false};
        std::atomic<int> done_count{0};
    } ctx;
    ctx.lane = lane;
    ctx.grp = grp;

    auto leaf_a = [](uint32_t, void*, void* raw) noexcept -> slc_err_t {
        static_cast<Ctx*>(raw)->leaf_a_tid = std::this_thread::get_id();
        return SLC_OK;
    };
    auto leaf_b = [](uint32_t, void*, void* raw) noexcept -> slc_err_t {
        auto* c = static_cast<Ctx*>(raw);
        c->leaf_b_tid = std::this_thread::get_id();
        /* While B's leaf runs (during iterative drain after A completed), Engine's ONLY worker queues run_sync! */
        auto worker_task = [](uint32_t, void*, void* wraw) noexcept {
            auto* wc = static_cast<Ctx*>(wraw);
            auto sync_leaf = [](uint32_t, void*, void* sraw) noexcept -> slc_err_t {
                static_cast<Ctx*>(sraw)->sync_leaf_tid = std::this_thread::get_id();
                return SLC_OK;
            };
            slc_err_t lrc = SLC_OK;
            SLC_CHECK(slc_lane_run_sync(wc->lane, nullptr, 0u, SLC_LANE_FAST,
                                        sync_leaf, wc, &lrc) == SLC_OK);
            SLC_CHECK(lrc == SLC_OK);
        };
        SLC_CHECK(slc_group_submit(c->grp, 0u, SLC_PRIO_P1_COMPUTE,
                                   nullptr, 0u, worker_task, c, nullptr) == SLC_OK);
        /* Wait until the sole Engine worker is actually queued on lane */
        for (;;) {
            slc_lane_stats_t ls{};
            ls.struct_size = static_cast<uint32_t>(sizeof(ls));
            ls.abi_version = SLC_LANE_STATS_ABI_VERSION;
            SLC_CHECK(slc_lane_get_stats(c->lane, &ls) == SLC_OK);
            if (ls.queued_fast == 1u) {
                break;
            }
            std::this_thread::yield();
        }
        c->worker_enqueued.store(true, std::memory_order_release);
        return SLC_OK;
    };
    auto done_cb = [](void* raw, slc_err_t ec, slc_err_t lrc) noexcept {
        SLC_CHECK(ec == SLC_OK && lrc == SLC_OK);
        static_cast<Ctx*>(raw)->done_count.fetch_add(1, std::memory_order_release);
    };

    slc_op_storage_t st_a{}, st_b{};
    slc_err_t lrc_a = SLC_OK, lrc_b = SLC_OK;
    slc_op_t op_a = nullptr, op_b = nullptr;
    SLC_CHECK(slc_lane_run_async(lane, nullptr, 1u, SLC_LANE_FAST, &st_a,
                                 leaf_a, &ctx, done_cb, &ctx, &lrc_a, &op_a) == SLC_PENDING);
    SLC_CHECK(slc_lane_run_async(lane, nullptr, 2u, SLC_LANE_FAST, &st_b,
                                 leaf_b, &ctx, done_cb, &ctx, &lrc_b, &op_b) == SLC_PENDING);

    {
        std::lock_guard<std::mutex> lk(mu);
        hold_go = true;
    }
    cv.notify_all();
    t_hold.join();

    SLC_CHECK(ctx.worker_enqueued.load(std::memory_order_acquire));
    SLC_CHECK(slc_group_seal(grp) == SLC_OK);
    SLC_CHECK(slc_group_wait_sync(grp, nullptr, nullptr) == SLC_OK);
    SLC_CHECK(ctx.done_count.load(std::memory_order_acquire) == 2);
    /* Legacy contract: async leaf_fns ran inline on the releasing thread, sync leaf on worker */
    SLC_CHECK(ctx.leaf_a_tid == h.release_tid);
    SLC_CHECK(ctx.leaf_b_tid == h.release_tid);
    SLC_CHECK(ctx.sync_leaf_tid != h.release_tid);
    SLC_CHECK(ctx.sync_leaf_tid != std::thread::id{});

    SLC_CHECK(slc_group_destroy(grp) == SLC_OK);
    SLC_CHECK(slc_lane_destroy(lane) == SLC_OK);
    SLC_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);

    /* Subtest B (BLOCK-03 / R5-M3 / R5-m2): Out-of-wave async predecessor X +
     * (1) unrelated cancel thread during Pass 2 done_cb MUST NOT hijack X's _async leaf_fn
     *     (X already drained and released permit in Pass 1 before Pass 2 done_cb entered);
     * (2) done_cb re-entering slc_lane_run_sync(lane) MUST immediately return WOULD_DEADLOCK
     *     under the Universal Non-Blocking Callback Law (preventing linear stack recursion). */
    {
        slc_engine_t eng2 = make_engine(1u);
        slc_lane_t lane2 = make_lane_ex(eng2, 1u); /* Capacity 1! */

        std::mutex mu2;
        std::condition_variable cv2;
        bool hold2_in = false, hold2_go = false;
        std::thread::id release2_tid{};
        struct Hold2 {
            std::mutex* mu;
            std::condition_variable* cv;
            bool* in;
            bool* go;
            std::thread::id* tid;
        } h2{&mu2, &cv2, &hold2_in, &hold2_go, &release2_tid};

        auto hold2_leaf = [](uint32_t, void*, void* raw) noexcept -> slc_err_t {
            auto* p = static_cast<Hold2*>(raw);
            *p->tid = std::this_thread::get_id();
            std::unique_lock<std::mutex> lk(*p->mu);
            *p->in = true;
            p->cv->notify_all();
            p->cv->wait(lk, [&] { return *p->go; });
            return SLC_OK;
        };
        std::thread t_hold2([&] {
            slc_err_t rc = SLC_OK;
            SLC_CHECK(slc_lane_run_sync(lane2, nullptr, 0u, SLC_LANE_FAST, hold2_leaf, &h2, &rc) == SLC_OK);
        });
        {
            std::unique_lock<std::mutex> lk(mu2);
            cv2.wait(lk, [&] { return hold2_in; });
        }

        struct SubCtx {
            slc_lane_t lane = nullptr;
            slc_op_storage_t st_x{};
            slc_op_storage_t st_canc{};
            slc_op_t op_x = nullptr;
            slc_op_t op_canc = nullptr;
            std::atomic<int> seq{0};
            std::atomic<int> x_order{0};
            std::atomic<int> reentrant_sync_order{0};
            std::thread::id x_tid{};
            std::thread::id cancel_tid{};
            std::thread::id reentrant_sync_tid{};
            std::atomic<bool> x_done{false};
            std::atomic<bool> canc_done{false};
        } sctx;
        sctx.lane = lane2;

        auto leaf_a2 = [](uint32_t, void*, void* raw) noexcept -> slc_err_t {
            auto* c = static_cast<SubCtx*>(raw);
            auto leaf_x = [](uint32_t, void*, void* r) noexcept -> slc_err_t {
                auto* sc = static_cast<SubCtx*>(r);
                sc->x_tid = std::this_thread::get_id();
                sc->x_order.store(sc->seq.fetch_add(1, std::memory_order_acq_rel) + 1,
                                  std::memory_order_release);
                return SLC_OK;
            };
            auto done_x = [](void* r, slc_err_t ec, slc_err_t lrc) noexcept {
                SLC_CHECK(ec == SLC_OK && lrc == SLC_OK);
                static_cast<SubCtx*>(r)->x_done.store(true, std::memory_order_release);
            };
            auto leaf_y = [](uint32_t, void*, void* r) noexcept -> slc_err_t {
                auto* sc = static_cast<SubCtx*>(r);
                sc->canc_done.store(true, std::memory_order_release);
                return SLC_OK;
            };
            auto done_y = [](void*, slc_err_t ec, slc_err_t lrc) noexcept {
                SLC_CHECK(ec == SLC_OK && lrc == SLC_OK);
            };
            /* Enqueue bounded short-leaf async ops X and Y from A's leaf_fn: under strict
             * work-conserving inline drain, both execute inline in Pass 1 before Pass 2 done_cb. */
            slc_err_t lrc = SLC_OK;
            SLC_CHECK(slc_lane_run_async(c->lane, nullptr, 10u, SLC_LANE_FAST, &c->st_x,
                                         leaf_x, c, done_x, c, &lrc, &c->op_x) == SLC_PENDING);
            SLC_CHECK(slc_lane_run_async(c->lane, nullptr, 11u, SLC_LANE_FAST, &c->st_canc,
                                         leaf_y, c, done_y, c, &lrc, &c->op_canc) == SLC_PENDING);
            return SLC_OK;
        };
        auto done_a2 = [](void* raw, slc_err_t ec, slc_err_t lrc) noexcept {
            auto* c = static_cast<SubCtx*>(raw);
            SLC_CHECK(ec == SLC_OK && lrc == SLC_OK);
            /* Under R5 strict work-conserving inline drain, X already ran inline in Pass 1 BEFORE
             * Pass 2 done_a2 was entered (zero reserved-permit window, zero cancel hijack)! */
            SLC_CHECK(c->x_order.load(std::memory_order_acquire) == 1);
            std::thread t_canc([c] {
                c->cancel_tid = std::this_thread::get_id();
                SLC_CHECK(!slc_op_cancel(c->op_canc)); /* Already drained/completed before Pass 2 */
            });
            t_canc.join();

            /* Under R6 Universal Non-Blocking Callback Law (R5-M3), re-entering slc_lane_run_sync()
             * from Pass 2 done_cb MUST immediately return WOULD_DEADLOCK without invoking leaf_fn! */
            auto reentrant_leaf = [](uint32_t, void*, void* rraw) noexcept -> slc_err_t {
                auto* rc = static_cast<SubCtx*>(rraw);
                rc->reentrant_sync_order.store(rc->seq.fetch_add(1, std::memory_order_acq_rel) + 1,
                                               std::memory_order_release);
                return SLC_OK;
            };
            slc_err_t rlrc = SLC_OK;
            SLC_CHECK(slc_lane_run_sync(c->lane, nullptr, 12u, SLC_LANE_FAST,
                                        reentrant_leaf, c, &rlrc) == SLC_ERR_WOULD_DEADLOCK);
            SLC_CHECK(rlrc == SLC_OK);
        };

        slc_op_storage_t st_a2{};
        slc_err_t lrc_a2 = SLC_OK;
        slc_op_t op_a2 = nullptr;
        SLC_CHECK(slc_lane_run_async(lane2, nullptr, 1u, SLC_LANE_FAST, &st_a2,
                                     leaf_a2, &sctx, done_a2, &sctx, &lrc_a2, &op_a2) == SLC_PENDING);

        {
            std::lock_guard<std::mutex> lk(mu2);
            hold2_go = true;
        }
        cv2.notify_all();
        t_hold2.join();

        SLC_CHECK(sctx.x_done.load(std::memory_order_acquire));
        SLC_CHECK(sctx.x_order.load(std::memory_order_acquire) == 1);
        SLC_CHECK(sctx.reentrant_sync_order.load(std::memory_order_acquire) == 0);
        SLC_CHECK(sctx.x_tid == release2_tid);
        SLC_CHECK(sctx.x_tid != sctx.cancel_tid);

        SLC_CHECK(slc_lane_destroy(lane2) == SLC_OK);
        SLC_CHECK(slc_engine_destroy(eng2, 5000u) == SLC_OK);
    }
}

void test_r2_block04_committer_destroy_done_order_and_reentrant_no_uaf() {
    slc_engine_t eng = make_engine(1u);
    slc_cq_t cq = nullptr;
    SLC_CHECK(slc_cq_create(nullptr, &cq) == SLC_OK);

    struct ArtCtx {
        slc_committer_t comm = nullptr;
        std::mutex mu;
        std::condition_variable cv;
        bool in_dtor = false;
        bool allow_dtor_exit = false;
        std::atomic<bool> dtor_finished{false};
        std::atomic<slc_err_t> reentrant_destroy_rc{SLC_OK};
        std::atomic<slc_err_t> reentrant_wait_rc{SLC_OK};
    } art;

    auto sink = [](uint32_t, void*, void*) noexcept -> slc_err_t { return SLC_OK; };
    auto dtor = [](void* raw) noexcept {
        auto* a = static_cast<ArtCtx*>(raw);
        /* Reentering destroy/wait_all during normal destroy() MUST return WOULD_DEADLOCK (no UAF!) */
        a->reentrant_destroy_rc.store(slc_committer_destroy(a->comm), std::memory_order_release);
        a->reentrant_wait_rc.store(slc_committer_wait_all(a->comm, nullptr, nullptr),
                                   std::memory_order_release);
        {
            std::unique_lock<std::mutex> lk(a->mu);
            a->in_dtor = true;
            a->cv.notify_all();
            a->cv.wait(lk, [&] { return a->allow_dtor_exit; });
        }
        a->dtor_finished.store(true, std::memory_order_release);
    };

    slc_committer_t comm = nullptr;
    SLC_CHECK(slc_committer_create(eng, 2u, 2u, sink, dtor, nullptr, &comm) == SLC_OK);
    art.comm = comm;

    slc_cq_node_t cnode{};
    SLC_CHECK(slc_cq_node_init(&cnode, sizeof(cnode)) == SLC_OK);
    SLC_CHECK(slc_committer_notify_on_done(comm, cq, &cnode, nullptr, 4040u) == SLC_OK);

    /* Submit out-of-order ordinal 1 so drain_scheduled_ == false */
    SLC_CHECK(slc_committer_submit(comm, 1u, &art) == SLC_OK);

#if defined(SLUICE_ENABLE_TEST_HOOKS)
    /* Under Hooks, deterministically verify that an already-registered wait_all() caller (proven
     * in-lock via g_committer_wait_entered) is woken ONLY after artifact cleanup completes and
     * waited for before delete this (BLOCK-04). Non-Hooks builds avoid sleep-based guessing on
     * raw handles, matching the standard C exclusive-ownership destroy contract. */
    g_committer_wait_entered.store(false, std::memory_order_release);
    std::atomic<bool> wait_returned{false};
    std::atomic<bool> wait_saw_dtor_finished{false};
    std::thread t_wait([&] {
        slc_err_t wrc = slc_committer_wait_all(comm, nullptr, nullptr);
        SLC_CHECK(wrc == SLC_ERR_ENGINE_CLOSING);
        wait_saw_dtor_finished.store(art.dtor_finished.load(std::memory_order_acquire),
                                     std::memory_order_release);
        wait_returned.store(true, std::memory_order_release);
    });
    while (!g_committer_wait_entered.load(std::memory_order_acquire)) {
        std::this_thread::yield();
    }
    SLC_CHECK(!wait_returned.load(std::memory_order_acquire));

    std::thread t_destroy([&] {
        SLC_CHECK(slc_committer_destroy(comm) == SLC_OK);
    });
    {
        std::unique_lock<std::mutex> lk(art.mu);
        art.cv.wait(lk, [&] { return art.in_dtor; });
    }
    /* While dtor is paused: wait_all MUST NOT have returned, COMMITTER_DONE NOT yet in CQ,
     * and same-thread re-entrant destroy/wait_all returned WOULD_DEADLOCK. Note: under the
     * exclusive-ownership destroy contract (BLOCK-04), main thread does NOT call get_stats(comm)
     * after slc_committer_destroy(comm) has begun. */
    SLC_CHECK(!wait_returned.load(std::memory_order_acquire));
    SLC_CHECK(art.reentrant_destroy_rc.load(std::memory_order_acquire) == SLC_ERR_WOULD_DEADLOCK);
    SLC_CHECK(art.reentrant_wait_rc.load(std::memory_order_acquire) == SLC_ERR_WOULD_DEADLOCK);

    slc_cq_event_t ev{};
    uint32_t fl = 0u;
    SLC_CHECK(slc_cq_drain(cq, &ev, 1u, &fl) == 0u);

    {
        std::lock_guard<std::mutex> lk(art.mu);
        art.allow_dtor_exit = true;
    }
    art.cv.notify_all();

    t_wait.join();
    t_destroy.join();
    SLC_CHECK(wait_returned.load(std::memory_order_acquire));
    SLC_CHECK(wait_saw_dtor_finished.load(std::memory_order_acquire));
#else
    /* Non-Hooks: single-owner destroy + same-thread re-entrant destroy/wait_all WOULD_DEADLOCK */
    art.allow_dtor_exit = true;
    SLC_CHECK(slc_committer_destroy(comm) == SLC_OK);
    SLC_CHECK(art.reentrant_destroy_rc.load(std::memory_order_acquire) == SLC_ERR_WOULD_DEADLOCK);
    SLC_CHECK(art.reentrant_wait_rc.load(std::memory_order_acquire) == SLC_ERR_WOULD_DEADLOCK);
    SLC_CHECK(art.dtor_finished.load(std::memory_order_acquire));
    slc_cq_event_t ev{};
    uint32_t fl = 0u;
#endif

    SLC_CHECK(slc_cq_drain(cq, &ev, 1u, &fl) == 1u);
    SLC_CHECK(ev.kind == SLC_CQ_EVENT_COMMITTER_DONE && ev.op_ec == SLC_ERR_ENGINE_CLOSING &&
              ev.user_tag == 4040u);
    SLC_CHECK(slc_cq_close(cq) == SLC_OK);
    SLC_CHECK(slc_cq_destroy(cq) == SLC_OK);
    SLC_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
}

void test_r2_major12_engine_close_never_grants_ungrouped_queued_op() {
    slc_engine_t eng = make_engine(1u);
    slc_cq_t cq = nullptr;
    SLC_CHECK(slc_cq_create(nullptr, &cq) == SLC_OK);
    slc_gate_t gate = make_gate_ex(eng, 100, 0);
    slc_group_t grp = nullptr;
    SLC_CHECK(slc_group_create(eng, SLC_LANE_FAST, 0u, &grp) == SLC_OK);

    /* Used = 60, free = 40. Queue [G's 50B op (blocked), ungrouped 40B op (behind head)]. */
    slc_lease_token_t held = 0u;
    SLC_CHECK(slc_gate_acquire_sync(gate, nullptr, 0u, SLC_LANE_FAST, 60, &held) == SLC_OK);

    slc_op_attrs_t a1{}, a2{};
    SLC_CHECK(slc_op_attrs_init(&a1, sizeof(a1)) == SLC_OK);
    SLC_CHECK(slc_op_attrs_init(&a2, sizeof(a2)) == SLC_OK);
    a1.cq_or_null = cq;
    a1.user_tag = 1201u;
    a2.cq_or_null = cq;
    a2.user_tag = 1202u;

    slc_op_storage_t st1{}, st2{};
    slc_lease_token_t l1 = 0u, l2 = 0u;
    slc_op_t op1 = nullptr, op2 = nullptr;
    SLC_CHECK(slc_gate_acquire_async_ex(gate, grp, 1u, SLC_LANE_FAST, 50, &a1, &st1,
                                        nullptr, nullptr, &l1, &op1) == SLC_PENDING);
    SLC_CHECK(slc_gate_acquire_async_ex(gate, nullptr, 2u, SLC_LANE_FAST, 40, &a2, &st2,
                                        nullptr, nullptr, &l2, &op2) == SLC_PENDING);

    SLC_CHECK(slc_engine_request_close(eng) == SLC_OK);

    slc_cq_event_t evs[4]{};
    uint32_t fl = 0u;
    size_t n = slc_cq_drain(cq, evs, 4u, &fl);
    SLC_CHECK(n == 2u);
    for (size_t i = 0u; i < 2u; ++i) {
        SLC_CHECK(evs[i].kind == SLC_CQ_EVENT_GATE);
        SLC_CHECK(evs[i].op_ec == SLC_ERR_ENGINE_CLOSING);
        SLC_CHECK(evs[i].lease == 0u);
    }

    SLC_CHECK(slc_gate_release(gate, held) == SLC_OK);
    SLC_CHECK(slc_group_seal(grp) == SLC_OK);
    SLC_CHECK(slc_group_destroy(grp) == SLC_OK);
    SLC_CHECK(slc_gate_destroy(gate) == SLC_OK);
    SLC_CHECK(slc_cq_close(cq) == SLC_OK);
    SLC_CHECK(slc_cq_destroy(cq) == SLC_OK);
    SLC_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
}

/* --------------------------------------------------------------------------
 * R4 targeted regressions: N1 (Lane destroy_permit reentrancy), N2 (0-ticket
 * Group seal soft timeout), N3 (Registry OOM -> NO_MEM), MAJOR-01 (>64 Lanes)
 * -------------------------------------------------------------------------- */
void test_r4_n1_lane_destroy_permit_reentrancy() {
    slc_engine_t eng = make_engine(1u);

    struct LaneCtx {
        slc_engine_t eng = nullptr;
        slc_lane_t lane = nullptr;
        std::atomic<int> destroyed[2];
        std::atomic<slc_err_t> reentrant_rc{SLC_OK};
        std::atomic<slc_err_t> concurrent_rc{SLC_OK};
        std::atomic<slc_err_t> eng_destroy_during_dtor_rc{SLC_OK};
        LaneCtx() {
            destroyed[0].store(0, std::memory_order_relaxed);
            destroyed[1].store(0, std::memory_order_relaxed);
        }
    } lctx;
    lctx.eng = eng;

    slc_lane_ops_t ops{};
    ops.struct_size = static_cast<uint32_t>(sizeof(ops));
    ops.abi_version = SLC_ABI_VERSION_1_1;
    ops.user_ctx = &lctx;
    ops.init_permit = [](uint32_t pid, void*, void** out_ctx) noexcept -> slc_err_t {
        *out_ctx = reinterpret_cast<void*>(static_cast<uintptr_t>(pid + 1u));
        return SLC_OK;
    };
    ops.destroy_permit = [](uint32_t pid, void* user_ctx, void* permit_ctx) noexcept {
        auto* c = static_cast<LaneCtx*>(user_ctx);
        SLC_CHECK(permit_ctx == reinterpret_cast<void*>(static_cast<uintptr_t>(pid + 1u)));
        c->destroyed[pid].fetch_add(1, std::memory_order_acq_rel);
        if (pid == 1u) {
            /* Same-thread re-entry MUST return WOULD_DEADLOCK without double-freeing! */
            c->reentrant_rc.store(slc_lane_destroy(c->lane), std::memory_order_release);
            /* Calling engine_destroy from inside destroy_permit callback returns WOULD_DEADLOCK;
             * outer thread checking engine_destroy(0) while destroy_permit holds child handle gets BUSY! */
            SLC_CHECK(slc_engine_destroy(c->eng, 0u) == SLC_ERR_WOULD_DEADLOCK);
            std::thread t_conc([c] {
                c->concurrent_rc.store(slc_lane_destroy(c->lane), std::memory_order_release);
                c->eng_destroy_during_dtor_rc.store(slc_engine_destroy(c->eng, 0u),
                                                    std::memory_order_release);
            });
            t_conc.join();
        }
    };

    slc_lane_t lane = nullptr;
    SLC_CHECK(slc_lane_create(eng, 2u, 0u, &ops, &lane) == SLC_OK);
    lctx.lane = lane;

    SLC_CHECK(slc_lane_destroy(lane) == SLC_OK);
    SLC_CHECK(lctx.destroyed[0].load(std::memory_order_acquire) == 1);
    SLC_CHECK(lctx.destroyed[1].load(std::memory_order_acquire) == 1);
    SLC_CHECK(lctx.reentrant_rc.load(std::memory_order_acquire) == SLC_ERR_WOULD_DEADLOCK);
    SLC_CHECK(lctx.concurrent_rc.load(std::memory_order_acquire) == SLC_ERR_BUSY);
    SLC_CHECK(lctx.eng_destroy_during_dtor_rc.load(std::memory_order_acquire) == SLC_ERR_BUSY);
    SLC_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
}

void test_r4_n2_group_zero_ticket_seal_soft_timeout() {
    slc_engine_t eng = make_engine(1u);
    slc_cq_t cq = nullptr;
    SLC_CHECK(slc_cq_create(nullptr, &cq) == SLC_OK);
    slc_gate_t gate = make_gate_ex(eng, 100, 0);
#if defined(SLUICE_ENABLE_TEST_HOOKS)
    /* Pin virtual clock BEFORE creating the 25ms soft-deadline group so scheduling preemption
     * cannot fire timeout before submit() or seal() (N2). Strict "no premature timeout before seal"
     * is proven deterministically under Hooks virtual clock; Release independently verifies eventual
     * timeout delivery with a 50ms soft deadline. */
    g_virtual_now_ms.store(40000u, std::memory_order_release);
    g_use_virtual_clock.store(true, std::memory_order_release);
    const uint64_t soft_dl_ms = 25u;
#else
    const uint64_t soft_dl_ms = 50u;
#endif
    slc_group_t grp = nullptr;
    SLC_CHECK(slc_group_create(eng, SLC_LANE_FAST, soft_dl_ms, &grp) == SLC_OK);

    slc_lease_token_t held = 0u;
    SLC_CHECK(slc_gate_acquire_sync(gate, nullptr, 0u, SLC_LANE_FAST, 100, &held) == SLC_OK);

    slc_cq_node_t gnode{};
    SLC_CHECK(slc_cq_node_init(&gnode, sizeof(gnode)) == SLC_OK);
    SLC_CHECK(slc_group_notify_on_drained(grp, cq, &gnode, nullptr, 9202u) == SLC_OK);

    /* Enqueue op on full gate with NO per-op deadline, bound to zero-ticket Group */
    slc_op_attrs_t attrs{};
    SLC_CHECK(slc_op_attrs_init(&attrs, sizeof(attrs)) == SLC_OK);
    attrs.cq_or_null = cq;
    attrs.user_tag = 9201u;
    slc_op_storage_t st{};
    slc_lease_token_t l = 0u;
    slc_op_t op = nullptr;
    const slc_err_t acq_rc = slc_gate_acquire_async_ex(gate, grp, 1u, SLC_LANE_FAST, 50, &attrs, &st,
                                                       nullptr, nullptr, &l, &op);
#if defined(SLUICE_ENABLE_TEST_HOOKS)
    SLC_CHECK(acq_rc == SLC_PENDING);
#else
    /* Under real clock, scheduling preemption before admission can legitimately expire the group
     * early (acq_rc == SLC_ERR_TIMEOUT, no Gate event); strict post-seal ordering is proven above. */
    SLC_CHECK(acq_rc == SLC_PENDING || acq_rc == SLC_ERR_TIMEOUT);
#endif

    /* Seal with 0 submitted tickets */
    SLC_CHECK(slc_group_seal(grp) == SLC_OK);
#if defined(SLUICE_ENABLE_TEST_HOOKS)
    /* Verify zero premature delivery before advancing virtual clock past 40025 */
    {
        slc_cq_event_t pre_ev{};
        uint32_t pre_fl = 0u;
        SLC_CHECK(slc_cq_drain(cq, &pre_ev, 1u, &pre_fl) == 0u);
    }
    g_virtual_now_ms.store(40050u, std::memory_order_release);
#endif

    const size_t expected_events = (acq_rc == SLC_PENDING) ? 2u : 1u;
    std::vector<slc_cq_event_t> evs;
    const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (evs.size() < expected_events) {
        slc_cq_event_t buf[4]{};
        uint32_t fl = 0u;
        size_t n = slc_cq_drain(cq, buf, 4u, &fl);
        for (size_t i = 0u; i < n; ++i) evs.push_back(buf[i]);
        if (evs.size() < expected_events) {
            SLC_CHECK(std::chrono::steady_clock::now() < until);
            std::this_thread::sleep_for(std::chrono::milliseconds(2));
        }
    }
#if defined(SLUICE_ENABLE_TEST_HOOKS)
    g_use_virtual_clock.store(false, std::memory_order_release);
#endif
    SLC_CHECK(evs.size() == expected_events);
    if (acq_rc == SLC_PENDING) {
        SLC_CHECK(evs[0].kind == SLC_CQ_EVENT_GATE && evs[0].user_tag == 9201u &&
                  evs[0].op_ec == SLC_ERR_TIMEOUT && evs[0].lease == 0u);
        SLC_CHECK(evs[1].kind == SLC_CQ_EVENT_GROUP_DRAINED && evs[1].user_tag == 9202u &&
                  evs[1].op_ec == SLC_ERR_TIMEOUT);
    } else {
        SLC_CHECK(evs[0].kind == SLC_CQ_EVENT_GROUP_DRAINED && evs[0].user_tag == 9202u &&
                  evs[0].op_ec == SLC_ERR_TIMEOUT);
    }

    /* Release held lease only AFTER soft timeout already expired the op */
    SLC_CHECK(slc_gate_release(gate, held) == SLC_OK);
    SLC_CHECK(slc_group_destroy(grp) == SLC_OK);
    SLC_CHECK(slc_gate_destroy(gate) == SLC_OK);
    /* Join Engine (including TimerHeap thread) BEFORE final empty CQ drain (N2) */
    SLC_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
    {
        slc_cq_event_t extra{};
        uint32_t extra_fl = 0xFFFFFFFFu;
        SLC_CHECK(slc_cq_drain(cq, &extra, 1u, &extra_fl) == 0u);
        SLC_CHECK(extra_fl == 0u);
    }
    SLC_CHECK(slc_cq_close(cq) == SLC_OK);
    SLC_CHECK(slc_cq_destroy(cq) == SLC_OK);
}

void test_r4_n3_registry_oom_returns_no_mem() {
#if defined(SLUICE_ENABLE_TEST_HOOKS)
    slc_engine_t eng = make_engine(1u);
    g_fail_registry_grow.store(true, std::memory_order_release);

    slc_gate_options_t gopts{};
    SLC_CHECK(slc_gate_options_init(&gopts, sizeof(gopts)) == SLC_OK);
    gopts.total_bytes = 100;
    gopts.deadline_mode = SLC_DEADLINE_MODE_ACTIVE;
    slc_gate_t gate = nullptr;
    SLC_CHECK(slc_gate_create_ex(eng, &gopts, &gate) == SLC_ERR_NO_MEM);
    SLC_CHECK(gate == nullptr);

    slc_lane_options_t lopts{};
    SLC_CHECK(slc_lane_options_init(&lopts, sizeof(lopts)) == SLC_OK);
    lopts.capacity_k = 1u;
    lopts.deadline_mode = SLC_DEADLINE_MODE_ACTIVE;
    slc_lane_t lane = nullptr;
    SLC_CHECK(slc_lane_create_ex(eng, &lopts, &lane) == SLC_ERR_NO_MEM);
    SLC_CHECK(lane == nullptr);

    slc_group_t grp = nullptr;
    SLC_CHECK(slc_group_create(eng, SLC_LANE_FAST, 0u, &grp) == SLC_ERR_NO_MEM);
    SLC_CHECK(grp == nullptr);

    auto sink = [](uint32_t, void*, void*) noexcept -> slc_err_t { return SLC_OK; };
    slc_committer_t comm = nullptr;
    SLC_CHECK(slc_committer_create(eng, 1u, 1u, sink, nullptr, nullptr, &comm) == SLC_ERR_NO_MEM);
    SLC_CHECK(comm == nullptr);

    g_fail_registry_grow.store(false, std::memory_order_release);
    /* Engine must remain healthy with 0 leaked child handles */
    SLC_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
#endif
}

void test_r5_major01_over_64_lanes_zero_alloc_work_conserving() {
    slc_engine_t eng = make_engine(1u);
    constexpr size_t kNumLanes = 70u;
    std::vector<slc_lane_t> lanes(kNumLanes, nullptr);
    /* capacity=2, fast_reserve=1: with 1 FAST permit held, SLOW cannot be granted (active=1 >= 2-1)
     * and slow_quota_saturated=false. After 4 FAST runs (fast_skip_count=4), FAST is throttled
     * behind queued SLOW op_grp[i]. Cancelling grp clears slow_q_ on ALL 70 lanes simultaneously,
     * causing drain_after_group_cancel() to grant all 70 op_next[i] in ONE dispatch_op_batch()
     * with ZERO heap allocations (MAJOR-01). */
    for (size_t i = 0u; i < kNumLanes; ++i) {
        lanes[i] = make_lane_ex(eng, 2u, 1u);
    }

    slc_group_t grp = nullptr;
    SLC_CHECK(slc_group_create(eng, SLC_LANE_FAST, 0u, &grp) == SLC_OK);

    struct HoldAll {
        std::mutex mu;
        std::condition_variable cv;
        size_t held_count = 0u;
        bool release = false;
    } rh;

    std::vector<std::thread> holders;
    holders.reserve(kNumLanes);
    for (size_t i = 0u; i < kNumLanes; ++i) {
        holders.emplace_back([&, i] {
            auto hold_leaf = [](uint32_t, void*, void* raw) noexcept -> slc_err_t {
                auto* h = static_cast<HoldAll*>(raw);
                std::unique_lock<std::mutex> lk(h->mu);
                ++h->held_count;
                h->cv.notify_all();
                h->cv.wait(lk, [&] { return h->release; });
                return SLC_OK;
            };
            slc_err_t lrc = SLC_OK;
            SLC_CHECK(slc_lane_run_sync(lanes[i], nullptr, 0u, SLC_LANE_FAST, hold_leaf, &rh, &lrc) == SLC_OK);
        });
    }
    {
        std::unique_lock<std::mutex> lk(rh.mu);
        rh.cv.wait(lk, [&] { return rh.held_count == kNumLanes; });
    }

    std::vector<slc_op_storage_t> st_grp(kNumLanes);
    std::vector<slc_op_storage_t> st_next(kNumLanes);
    std::vector<slc_op_storage_t> st_follow(kNumLanes);
    std::vector<slc_op_t> op_grp(kNumLanes, nullptr);
    std::vector<slc_op_t> op_next(kNumLanes, nullptr);
    std::vector<slc_op_t> op_follow(kNumLanes, nullptr);
    std::atomic<int> cancelled_cnt{0};
    std::atomic<int> w1_leaf_cnt{0};
    std::atomic<int> w1_done_cnt{0};
    std::atomic<int> w2_leaf_cnt{0};
    std::atomic<int> w2_done_cnt{0};

    auto noop_leaf = [](uint32_t, void*, void*) noexcept -> slc_err_t { return SLC_OK; };
    auto done_canc = [](void* raw, slc_err_t ec, slc_err_t) noexcept {
        SLC_CHECK(ec == SLC_ERR_CANCELLED);
        static_cast<std::atomic<int>*>(raw)->fetch_add(1, std::memory_order_release);
    };

    struct LaneItem {
        slc_lane_t lane;
        slc_op_storage_t* st_w2;
        slc_op_t* op_w2;
        std::atomic<int>* w1_leaf;
        std::atomic<int>* w1_done;
        std::atomic<int>* w2_leaf;
        std::atomic<int>* w2_done;
    };
    std::vector<LaneItem> items(kNumLanes);

    auto leaf_w1 = [](uint32_t, void*, void* raw) noexcept -> slc_err_t {
        auto* it = static_cast<LaneItem*>(raw);
        it->w1_leaf->fetch_add(1, std::memory_order_relaxed);
        slc_err_t lrc = SLC_OK;
        SLC_CHECK(slc_lane_run_async(it->lane, nullptr, 200u, SLC_LANE_FAST, it->st_w2,
                                     [](uint32_t, void*, void* r) noexcept -> slc_err_t {
                                         static_cast<LaneItem*>(r)->w2_leaf->fetch_add(
                                             1, std::memory_order_relaxed);
                                         return SLC_OK;
                                     },
                                     it,
                                     [](void* r, slc_err_t ec, slc_err_t lr) noexcept {
                                         SLC_CHECK(ec == SLC_OK && lr == SLC_OK);
                                         static_cast<LaneItem*>(r)->w2_done->fetch_add(
                                             1, std::memory_order_release);
                                     },
                                     it, &lrc, it->op_w2) == SLC_PENDING);
        return SLC_OK;
    };
    auto done_w1 = [](void* raw, slc_err_t ec, slc_err_t lrc) noexcept {
        SLC_CHECK(ec == SLC_OK && lrc == SLC_OK);
        static_cast<LaneItem*>(raw)->w1_done->fetch_add(1, std::memory_order_release);
    };

    for (size_t i = 0u; i < kNumLanes; ++i) {
        items[i] = LaneItem{lanes[i], &st_follow[i], &op_follow[i],
                            &w1_leaf_cnt, &w1_done_cnt, &w2_leaf_cnt, &w2_done_cnt};
        slc_err_t lrc = SLC_OK;
        SLC_CHECK(slc_lane_run_async(lanes[i], grp, static_cast<uint32_t>(i + 1u), SLC_LANE_SLOW,
                                     &st_grp[i], noop_leaf, nullptr, done_canc, &cancelled_cnt,
                                     &lrc, &op_grp[i]) == SLC_PENDING);
        for (int k = 0; k < 4; ++k) {
            SLC_CHECK(slc_lane_run_sync(lanes[i], nullptr, 0u, SLC_LANE_FAST,
                                        noop_leaf, nullptr, &lrc) == SLC_OK);
        }
        SLC_CHECK(slc_lane_run_async(lanes[i], nullptr, static_cast<uint32_t>(i + 100u), SLC_LANE_FAST,
                                     &st_next[i], leaf_w1, &items[i], done_w1, &items[i],
                                     &lrc, &op_next[i]) == SLC_PENDING);
    }

    /* Single group cancel drains all 70 lanes inline with STRICTLY ZERO heap allocations! */
#if defined(SLUICE_TEST_COUNT_NEW)
    const uint64_t m_before = sluice_test_malloc_calls();
    const uint64_t n_before = g_new_calls.load(std::memory_order_relaxed);
#endif
    SLC_CHECK(slc_group_request_cancel(grp, 0u, SLC_ERR_CANCELLED) == SLC_OK);
#if defined(SLUICE_TEST_COUNT_NEW)
    SLC_CHECK(sluice_test_malloc_calls() == m_before);
    SLC_CHECK(g_new_calls.load(std::memory_order_relaxed) == n_before);
#endif
    SLC_CHECK(cancelled_cnt.load(std::memory_order_acquire) == static_cast<int>(kNumLanes));
    SLC_CHECK(w1_leaf_cnt.load(std::memory_order_acquire) == static_cast<int>(kNumLanes));
    SLC_CHECK(w1_done_cnt.load(std::memory_order_acquire) == static_cast<int>(kNumLanes));
    SLC_CHECK(w2_leaf_cnt.load(std::memory_order_acquire) == static_cast<int>(kNumLanes));
    SLC_CHECK(w2_done_cnt.load(std::memory_order_acquire) == static_cast<int>(kNumLanes));

    {
        std::lock_guard<std::mutex> lk(rh.mu);
        rh.release = true;
    }
    rh.cv.notify_all();
    for (auto& th : holders) {
        th.join();
    }

    SLC_CHECK(slc_group_seal(grp) == SLC_OK);
    SLC_CHECK(slc_group_destroy(grp) == SLC_OK);
    for (size_t i = 0u; i < kNumLanes; ++i) {
        SLC_CHECK(slc_lane_destroy(lanes[i]) == SLC_OK);
    }
    SLC_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
}

/* R5 targeted regressions: R4-NEW-BLOCK-01, R4-NEW-BLOCK-02, MAJOR-02, R4-NEW-MAJOR-01 */
void test_r5_cross_engine_timers_request_close_no_deadlock() {
    slc_engine_t eng1 = make_engine(1u);
    slc_engine_t eng2 = make_engine(1u);
    slc_gate_t g1 = make_gate_ex(eng1, 100, 0, 0u, 0u, 0, SLC_DEADLINE_MODE_ACTIVE);
    slc_gate_t g2 = make_gate_ex(eng2, 100, 0, 0u, 0u, 0, SLC_DEADLINE_MODE_ACTIVE);

    slc_lease_token_t h1 = 0u, h2 = 0u;
    SLC_CHECK(slc_gate_acquire_sync(g1, nullptr, 0u, SLC_LANE_FAST, 100, &h1) == SLC_OK);
    SLC_CHECK(slc_gate_acquire_sync(g2, nullptr, 0u, SLC_LANE_FAST, 100, &h2) == SLC_OK);

    struct Barrier {
        std::mutex mu;
        std::condition_variable cv;
        int arrived = 0;
        slc_engine_t eng1 = nullptr;
        slc_engine_t eng2 = nullptr;
        std::atomic<slc_err_t> rc1{SLC_ERR_INTERNAL};
        std::atomic<slc_err_t> rc2{SLC_ERR_INTERNAL};
        std::atomic<int> done{0};
    } bar;
    bar.eng1 = eng1;
    bar.eng2 = eng2;

    auto cb1 = [](void* raw, slc_err_t ec, slc_lease_token_t) noexcept {
        auto* b = static_cast<Barrier*>(raw);
        SLC_CHECK(ec == SLC_ERR_DEADLINE_EXCEEDED);
        {
            std::unique_lock<std::mutex> lk(b->mu);
            ++b->arrived;
            b->cv.notify_all();
            b->cv.wait(lk, [&] { return b->arrived == 2; });
        }
        /* E1's timer calls request_close(E2) while E2's timer calls request_close(E1)! */
        b->rc1.store(slc_engine_request_close(b->eng2), std::memory_order_release);
        b->done.fetch_add(1, std::memory_order_release);
    };
    auto cb2 = [](void* raw, slc_err_t ec, slc_lease_token_t) noexcept {
        auto* b = static_cast<Barrier*>(raw);
        SLC_CHECK(ec == SLC_ERR_DEADLINE_EXCEEDED);
        {
            std::unique_lock<std::mutex> lk(b->mu);
            ++b->arrived;
            b->cv.notify_all();
            b->cv.wait(lk, [&] { return b->arrived == 2; });
        }
        b->rc2.store(slc_engine_request_close(b->eng1), std::memory_order_release);
        b->done.fetch_add(1, std::memory_order_release);
    };

    slc_op_attrs_t attrs{};
    SLC_CHECK(slc_op_attrs_init(&attrs, sizeof(attrs)) == SLC_OK);
    attrs.queue_deadline_ms = 15u;
    slc_op_storage_t st1{}, st2{};
    slc_lease_token_t l1 = 0u, l2 = 0u;
    slc_op_t op1 = nullptr, op2 = nullptr;
    SLC_CHECK(slc_gate_acquire_async_ex(g1, nullptr, 1u, SLC_LANE_FAST, 50,
                                        &attrs, &st1, cb1, &bar, &l1, &op1) == SLC_PENDING);
    SLC_CHECK(slc_gate_acquire_async_ex(g2, nullptr, 1u, SLC_LANE_FAST, 50,
                                        &attrs, &st2, cb2, &bar, &l2, &op2) == SLC_PENDING);

    const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (bar.done.load(std::memory_order_acquire) < 2) {
        SLC_CHECK(std::chrono::steady_clock::now() < until);
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }
    SLC_CHECK(bar.rc1.load(std::memory_order_acquire) == SLC_OK);
    SLC_CHECK(bar.rc2.load(std::memory_order_acquire) == SLC_OK);

    SLC_CHECK(slc_gate_release(g1, h1) == SLC_OK);
    SLC_CHECK(slc_gate_release(g2, h2) == SLC_OK);
    SLC_CHECK(slc_gate_destroy(g1) == SLC_OK);
    SLC_CHECK(slc_gate_destroy(g2) == SLC_OK);
    SLC_CHECK(slc_engine_destroy(eng1, 5000u) == SLC_OK);
    SLC_CHECK(slc_engine_destroy(eng2, 5000u) == SLC_OK);
}

void test_r5_cross_committer_dtor_wait_all_would_deadlock() {
    slc_engine_t eng1 = make_engine(1u);
    slc_engine_t eng2 = make_engine(1u);

    struct Shared {
        std::mutex mu;
        std::condition_variable cv;
        int arrived = 0;
        int checked = 0;
        slc_committer_t c1 = nullptr;
        slc_committer_t c2 = nullptr;
        std::atomic<slc_err_t> w1{SLC_OK}, d1{SLC_OK}, w2{SLC_OK}, d2{SLC_OK};
    } sh;

    auto sink = [](uint32_t, void*, void*) noexcept -> slc_err_t { return SLC_OK; };
    auto dtor1 = [](void* raw) noexcept {
        auto* s = static_cast<Shared*>(raw);
        {
            std::unique_lock<std::mutex> lk(s->mu);
            ++s->arrived;
            s->cv.notify_all();
            s->cv.wait(lk, [&] { return s->arrived == 2; });
        }
        s->w1.store(slc_committer_wait_all(s->c2, nullptr, nullptr), std::memory_order_release);
        s->d1.store(slc_committer_destroy(s->c2), std::memory_order_release);
        {
            std::unique_lock<std::mutex> lk(s->mu);
            ++s->checked;
            s->cv.notify_all();
            s->cv.wait(lk, [&] { return s->checked == 2; });
        }
    };
    auto dtor2 = [](void* raw) noexcept {
        auto* s = static_cast<Shared*>(raw);
        {
            std::unique_lock<std::mutex> lk(s->mu);
            ++s->arrived;
            s->cv.notify_all();
            s->cv.wait(lk, [&] { return s->arrived == 2; });
        }
        s->w2.store(slc_committer_wait_all(s->c1, nullptr, nullptr), std::memory_order_release);
        s->d2.store(slc_committer_destroy(s->c1), std::memory_order_release);
        {
            std::unique_lock<std::mutex> lk(s->mu);
            ++s->checked;
            s->cv.notify_all();
            s->cv.wait(lk, [&] { return s->checked == 2; });
        }
    };

    SLC_CHECK(slc_committer_create(eng1, 2u, 2u, sink, dtor1, nullptr, &sh.c1) == SLC_OK);
    SLC_CHECK(slc_committer_create(eng2, 2u, 2u, sink, dtor2, nullptr, &sh.c2) == SLC_OK);
    SLC_CHECK(slc_committer_submit(sh.c1, 1u, &sh) == SLC_OK);
    SLC_CHECK(slc_committer_submit(sh.c2, 1u, &sh) == SLC_OK);

    std::thread t1([&] { SLC_CHECK(slc_engine_request_close(eng1) == SLC_OK); });
    std::thread t2([&] { SLC_CHECK(slc_engine_request_close(eng2) == SLC_OK); });
    t1.join();
    t2.join();

    SLC_CHECK(sh.w1.load(std::memory_order_acquire) == SLC_ERR_WOULD_DEADLOCK);
    SLC_CHECK(sh.d1.load(std::memory_order_acquire) == SLC_ERR_WOULD_DEADLOCK);
    SLC_CHECK(sh.w2.load(std::memory_order_acquire) == SLC_ERR_WOULD_DEADLOCK);
    SLC_CHECK(sh.d2.load(std::memory_order_acquire) == SLC_ERR_WOULD_DEADLOCK);

    SLC_CHECK(slc_committer_destroy(sh.c1) == SLC_OK);
    SLC_CHECK(slc_committer_destroy(sh.c2) == SLC_OK);
    SLC_CHECK(slc_engine_destroy(eng1, 5000u) == SLC_OK);
    SLC_CHECK(slc_engine_destroy(eng2, 5000u) == SLC_OK);
}

void test_r5_lane_leaf_cross_group_destroy_active_ticket_would_deadlock() {
    slc_engine_t eng = make_engine(1u);
    slc_lane_t lane = make_lane_ex(eng, 1u);
    slc_group_t grp2 = nullptr;
    SLC_CHECK(slc_group_create(eng, SLC_LANE_FAST, 0u, &grp2) == SLC_OK);

    std::mutex mu;
    std::condition_variable cv;
    bool hold_in = false, hold_go = false;
    bool task_in = false, task_go = false;
    struct Hold { std::mutex* mu; std::condition_variable* cv; bool* in; bool* go; };
    Hold hh{&mu, &cv, &hold_in, &hold_go};
    Hold th{&mu, &cv, &task_in, &task_go};

    /* Submit an active ticket to grp2 so grp2 is NOT Drained (active_tickets_ == 1). */
    auto work_fn = [](uint32_t, void*, void* raw) noexcept {
        auto* p = static_cast<Hold*>(raw);
        std::unique_lock<std::mutex> lk(*p->mu);
        *p->in = true;
        p->cv->notify_all();
        p->cv->wait(lk, [&] { return *p->go; });
    };
    SLC_CHECK(slc_group_submit(grp2, 0u, SLC_PRIO_P1_COMPUTE, nullptr, 0u,
                               work_fn, &th, nullptr) == SLC_OK);
    {
        std::unique_lock<std::mutex> lk(mu);
        cv.wait(lk, [&] { return task_in; });
    }

    auto hold_leaf = [](uint32_t, void*, void* raw) noexcept -> slc_err_t {
        auto* p = static_cast<Hold*>(raw);
        std::unique_lock<std::mutex> lk(*p->mu);
        *p->in = true;
        p->cv->notify_all();
        p->cv->wait(lk, [&] { return *p->go; });
        return SLC_OK;
    };
    std::thread t_hold([&] {
        slc_err_t rc = SLC_OK;
        SLC_CHECK(slc_lane_run_sync(lane, nullptr, 0u, SLC_LANE_FAST, hold_leaf, &hh, &rc) == SLC_OK);
    });
    {
        std::unique_lock<std::mutex> lk(mu);
        cv.wait(lk, [&] { return hold_in; });
    }

    struct LeafCtx {
        slc_group_t grp2 = nullptr;
        std::atomic<slc_err_t> destroy_rc{SLC_OK};
        std::atomic<bool> done{false};
    } lctx;
    lctx.grp2 = grp2;

    auto queued_leaf = [](uint32_t, void*, void* raw) noexcept -> slc_err_t {
        auto* c = static_cast<LeafCtx*>(raw);
        /* Calling slc_group_destroy(G2) with active ticket from queued leaf MUST return
         * WOULD_DEADLOCK immediately before entering wait_sync() (MAJOR-02). */
        c->destroy_rc.store(slc_group_destroy(c->grp2), std::memory_order_release);
        return SLC_OK;
    };
    auto done_cb = [](void* raw, slc_err_t ec, slc_err_t lrc) noexcept {
        SLC_CHECK(ec == SLC_OK && lrc == SLC_OK);
        static_cast<LeafCtx*>(raw)->done.store(true, std::memory_order_release);
    };

    slc_op_storage_t st{};
    slc_err_t lrc = SLC_OK;
    slc_op_t op = nullptr;
    SLC_CHECK(slc_lane_run_async(lane, nullptr, 1u, SLC_LANE_FAST, &st,
                                 queued_leaf, &lctx, done_cb, &lctx, &lrc, &op) == SLC_PENDING);

    {
        std::lock_guard<std::mutex> lk(mu);
        hold_go = true;
    }
    cv.notify_all();
    t_hold.join();

    SLC_CHECK(lctx.done.load(std::memory_order_acquire));
    SLC_CHECK(lctx.destroy_rc.load(std::memory_order_acquire) == SLC_ERR_WOULD_DEADLOCK);

    {
        std::lock_guard<std::mutex> lk(mu);
        task_go = true;
    }
    cv.notify_all();

    SLC_CHECK(slc_group_seal(grp2) == SLC_OK);
    SLC_CHECK(slc_group_destroy(grp2) == SLC_OK);
    SLC_CHECK(slc_lane_destroy(lane) == SLC_OK);
    SLC_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
}

void test_r5_lane_create_rollback_holds_child_handle() {
    slc_engine_t eng = make_engine(1u);

    struct RollbackCtx {
        slc_engine_t eng = nullptr;
        std::atomic<slc_err_t> eng_destroy_in_init_rc{SLC_OK};
        std::atomic<slc_err_t> eng_destroy_in_dtor_rc{SLC_OK};
        std::atomic<int> dtor_calls{0};
    } rctx;
    rctx.eng = eng;

    slc_lane_ops_t ops{};
    ops.struct_size = static_cast<uint32_t>(sizeof(ops));
    ops.abi_version = SLC_ABI_VERSION_1_1;
    ops.user_ctx = &rctx;
    ops.init_permit = [](uint32_t pid, void* user_ctx, void** out_ctx) noexcept -> slc_err_t {
        auto* c = static_cast<RollbackCtx*>(user_ctx);
        if (pid == 0u) {
            SLC_CHECK(slc_engine_destroy(c->eng, 0u) == SLC_ERR_WOULD_DEADLOCK);
            std::thread t_ext([c] {
                c->eng_destroy_in_init_rc.store(slc_engine_destroy(c->eng, 0u),
                                                std::memory_order_release);
            });
            t_ext.join();
            *out_ctx = reinterpret_cast<void*>(static_cast<uintptr_t>(0x100u));
            return SLC_OK;
        }
        return SLC_ERR_NO_MEM; /* Force rollback after permit 0 initialized */
    };
    ops.destroy_permit = [](uint32_t pid, void* user_ctx, void* pctx) noexcept {
        auto* c = static_cast<RollbackCtx*>(user_ctx);
        SLC_CHECK(pid == 0u && pctx == reinterpret_cast<void*>(static_cast<uintptr_t>(0x100u)));
        c->dtor_calls.fetch_add(1, std::memory_order_acq_rel);
        /* Engine child handle MUST stay held during rollback destroy_permit (R4-NEW-MAJOR-01)! */
        SLC_CHECK(slc_engine_destroy(c->eng, 0u) == SLC_ERR_WOULD_DEADLOCK);
        std::thread t_ext([c] {
            c->eng_destroy_in_dtor_rc.store(slc_engine_destroy(c->eng, 0u),
                                            std::memory_order_release);
        });
        t_ext.join();
    };

    slc_lane_options_t lopts{};
    SLC_CHECK(slc_lane_options_init(&lopts, sizeof(lopts)) == SLC_OK);
    lopts.capacity_k = 2u;
    lopts.ops = &ops;
    lopts.deadline_mode = SLC_DEADLINE_MODE_ACTIVE;

    slc_lane_t lane = nullptr;
    SLC_CHECK(slc_lane_create_ex(eng, &lopts, &lane) == SLC_ERR_NO_MEM);
    SLC_CHECK(lane == nullptr);
    SLC_CHECK(rctx.dtor_calls.load(std::memory_order_acquire) == 1);
    SLC_CHECK(rctx.eng_destroy_in_init_rc.load(std::memory_order_acquire) == SLC_ERR_BUSY);
    SLC_CHECK(rctx.eng_destroy_in_dtor_rc.load(std::memory_order_acquire) == SLC_ERR_BUSY);
    /* After rollback finishes, child handle & timer slot are released -> Engine destroys cleanly */
    SLC_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
}

/* --------------------------------------------------------------------------
 * R6 targeted regressions: Universal Non-Blocking Callback Law (R5-B1..B4, B6,
 * R5-M2) + ByteGate destroying_ guard (R5-B5)
 * -------------------------------------------------------------------------- */
void test_r6_universal_nonblocking_callback_and_gate_guard() {
    /* 1. R5-B1: Two engines closing concurrently in Step 1 where each Gate cancel callback
     *    calls slc_committer_wait_all() on the OTHER engine's Committer -> both immediately
     *    return SLC_ERR_WOULD_DEADLOCK with zero deadlock. */
    {
        slc_engine_t e1 = make_engine(1u);
        slc_engine_t e2 = make_engine(1u);
        slc_gate_t g1 = make_gate_ex(e1, 100, 0);
        slc_gate_t g2 = make_gate_ex(e2, 100, 0);
        auto sink = [](uint32_t, void*, void*) noexcept -> slc_err_t { return SLC_OK; };
        slc_committer_t c1 = nullptr, c2 = nullptr;
        SLC_CHECK(slc_committer_create(e1, 2u, 2u, sink, nullptr, nullptr, &c1) == SLC_OK);
        SLC_CHECK(slc_committer_create(e2, 2u, 2u, sink, nullptr, nullptr, &c2) == SLC_OK);

        slc_lease_token_t h1 = 0u, h2 = 0u;
        SLC_CHECK(slc_gate_acquire_sync(g1, nullptr, 0u, SLC_LANE_FAST, 100, &h1) == SLC_OK);
        SLC_CHECK(slc_gate_acquire_sync(g2, nullptr, 0u, SLC_LANE_FAST, 100, &h2) == SLC_OK);

        struct B1Ctx {
            slc_committer_t other_comm = nullptr;
            std::atomic<int>* arrived = nullptr;
            std::atomic<slc_err_t> wait_rc{SLC_OK};
        };
        std::atomic<int> arrived{0};
        B1Ctx ctx1{c2, &arrived}, ctx2{c1, &arrived};

        auto cb = [](void* raw, slc_err_t ec, slc_lease_token_t) noexcept {
            auto* c = static_cast<B1Ctx*>(raw);
            SLC_CHECK(ec == SLC_ERR_ENGINE_CLOSING);
            c->arrived->fetch_add(1, std::memory_order_acq_rel);
            while (c->arrived->load(std::memory_order_acquire) < 2) {
                std::this_thread::yield();
            }
            c->wait_rc.store(slc_committer_wait_all(c->other_comm, nullptr, nullptr),
                             std::memory_order_release);
        };

        slc_op_storage_t st1{}, st2{};
        slc_lease_token_t l1 = 0u, l2 = 0u;
        slc_op_t op1 = nullptr, op2 = nullptr;
        SLC_CHECK(slc_gate_acquire_async(g1, nullptr, 1u, SLC_LANE_FAST, 50, &st1,
                                         cb, &ctx1, &l1, &op1) == SLC_PENDING);
        SLC_CHECK(slc_gate_acquire_async(g2, nullptr, 1u, SLC_LANE_FAST, 50, &st2,
                                         cb, &ctx2, &l2, &op2) == SLC_PENDING);

        std::thread t1([&] { SLC_CHECK(slc_engine_request_close(e1) == SLC_OK); });
        std::thread t2([&] { SLC_CHECK(slc_engine_request_close(e2) == SLC_OK); });
        t1.join();
        t2.join();

        SLC_CHECK(ctx1.wait_rc.load(std::memory_order_acquire) == SLC_ERR_WOULD_DEADLOCK);
        SLC_CHECK(ctx2.wait_rc.load(std::memory_order_acquire) == SLC_ERR_WOULD_DEADLOCK);

        SLC_CHECK(slc_gate_release(g1, h1) == SLC_OK);
        SLC_CHECK(slc_gate_release(g2, h2) == SLC_OK);
        SLC_CHECK(slc_committer_destroy(c1) == SLC_OK);
        SLC_CHECK(slc_committer_destroy(c2) == SLC_OK);
        SLC_CHECK(slc_gate_destroy(g1) == SLC_OK);
        SLC_CHECK(slc_gate_destroy(g2) == SLC_OK);
        SLC_CHECK(slc_engine_destroy(e1, 5000u) == SLC_OK);
        SLC_CHECK(slc_engine_destroy(e2, 5000u) == SLC_OK);
    }

    /* 2. R5-B2: Two single-worker engines whose last tasks mutually call slc_group_wait_sync()
     *    and slc_group_destroy() on each other's sealed groups -> all return WOULD_DEADLOCK. */
    {
        slc_engine_t e1 = make_engine(1u);
        slc_engine_t e2 = make_engine(1u);
        slc_group_t grp1 = nullptr, grp2 = nullptr;
        SLC_CHECK(slc_group_create(e1, SLC_LANE_FAST, 0u, &grp1) == SLC_OK);
        SLC_CHECK(slc_group_create(e2, SLC_LANE_FAST, 0u, &grp2) == SLC_OK);

        struct B2Ctx {
            slc_group_t other_grp = nullptr;
            std::atomic<int>* arrived = nullptr;
            std::atomic<int>* finished = nullptr;
            std::atomic<bool>* sealed = nullptr;
            std::atomic<slc_err_t> wait_rc{SLC_OK};
            std::atomic<slc_err_t> destroy_rc{SLC_OK};
        };
        std::atomic<int> arrived{0};
        std::atomic<int> finished{0};
        std::atomic<bool> sealed{false};
        B2Ctx ctx1{grp2, &arrived, &finished, &sealed}, ctx2{grp1, &arrived, &finished, &sealed};

        auto worker_fn = [](uint32_t, void*, void* raw) noexcept {
            auto* c = static_cast<B2Ctx*>(raw);
            c->arrived->fetch_add(1, std::memory_order_acq_rel);
            while (c->arrived->load(std::memory_order_acquire) < 2 ||
                   !c->sealed->load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            c->wait_rc.store(slc_group_wait_sync(c->other_grp, nullptr, nullptr),
                             std::memory_order_release);
            c->destroy_rc.store(slc_group_destroy(c->other_grp),
                                std::memory_order_release);
            /* Bilateral completion barrier so both workers still hold their respective Group's
             * last active ticket throughout both cross-group wait_sync/destroy calls (R6-m2). */
            c->finished->fetch_add(1, std::memory_order_acq_rel);
            while (c->finished->load(std::memory_order_acquire) < 2) {
                std::this_thread::yield();
            }
        };

        SLC_CHECK(slc_group_submit(grp1, 0u, SLC_PRIO_P1_COMPUTE, nullptr, 0u,
                                   worker_fn, &ctx1, nullptr) == SLC_OK);
        SLC_CHECK(slc_group_submit(grp2, 0u, SLC_PRIO_P1_COMPUTE, nullptr, 0u,
                                   worker_fn, &ctx2, nullptr) == SLC_OK);
        SLC_CHECK(slc_group_seal(grp1) == SLC_OK);
        SLC_CHECK(slc_group_seal(grp2) == SLC_OK);
        sealed.store(true, std::memory_order_release);

        SLC_CHECK(slc_group_wait_sync(grp1, nullptr, nullptr) == SLC_OK);
        SLC_CHECK(slc_group_wait_sync(grp2, nullptr, nullptr) == SLC_OK);
        SLC_CHECK(ctx1.wait_rc.load(std::memory_order_acquire) == SLC_ERR_WOULD_DEADLOCK);
        SLC_CHECK(ctx1.destroy_rc.load(std::memory_order_acquire) == SLC_ERR_WOULD_DEADLOCK);
        SLC_CHECK(ctx2.wait_rc.load(std::memory_order_acquire) == SLC_ERR_WOULD_DEADLOCK);
        SLC_CHECK(ctx2.destroy_rc.load(std::memory_order_acquire) == SLC_ERR_WOULD_DEADLOCK);

        SLC_CHECK(slc_group_destroy(grp1) == SLC_OK);
        SLC_CHECK(slc_group_destroy(grp2) == SLC_OK);
        SLC_CHECK(slc_engine_destroy(e1, 5000u) == SLC_OK);
        SLC_CHECK(slc_engine_destroy(e2, 5000u) == SLC_OK);
    }

    /* 3. R5-B3: Two window-1 Committers whose ordinal-0 sink_fn mutually submit ordinal 1 to
     *    each other -> both immediately return SLC_ERR_WOULD_DEADLOCK with zero deadlock. */
    {
        slc_engine_t e1 = make_engine(1u);
        slc_engine_t e2 = make_engine(1u);
        struct B3Ctx {
            slc_committer_t other = nullptr;
            std::atomic<int>* arrived = nullptr;
            std::atomic<slc_err_t> submit_rc{SLC_OK};
        };
        std::atomic<int> arrived{0};
        B3Ctx ctx1{nullptr, &arrived}, ctx2{nullptr, &arrived};

        auto sink = [](uint32_t ord, void*, void* raw) noexcept -> slc_err_t {
            auto* c = static_cast<B3Ctx*>(raw);
            if (ord == 0u) {
                c->arrived->fetch_add(1, std::memory_order_acq_rel);
                while (c->arrived->load(std::memory_order_acquire) < 2) {
                    std::this_thread::yield();
                }
                c->submit_rc.store(slc_committer_submit(c->other, 1u, nullptr),
                                   std::memory_order_release);
            }
            return SLC_OK;
        };

        slc_committer_t c1 = nullptr, c2 = nullptr;
        SLC_CHECK(slc_committer_create(e1, 2u, 1u, sink, nullptr, &ctx1, &c1) == SLC_OK);
        SLC_CHECK(slc_committer_create(e2, 2u, 1u, sink, nullptr, &ctx2, &c2) == SLC_OK);
        ctx1.other = c2;
        ctx2.other = c1;

        SLC_CHECK(slc_committer_submit(c1, 0u, nullptr) == SLC_OK);
        SLC_CHECK(slc_committer_submit(c2, 0u, nullptr) == SLC_OK);
        /* Wait for both ordinal-0 sinks to finish, then submit ordinal 1 from main thread */
        while (ctx1.submit_rc.load(std::memory_order_acquire) == SLC_OK ||
               ctx2.submit_rc.load(std::memory_order_acquire) == SLC_OK) {
            std::this_thread::yield();
        }
        SLC_CHECK(ctx1.submit_rc.load(std::memory_order_acquire) == SLC_ERR_WOULD_DEADLOCK);
        SLC_CHECK(ctx2.submit_rc.load(std::memory_order_acquire) == SLC_ERR_WOULD_DEADLOCK);

        SLC_CHECK(slc_committer_submit(c1, 1u, nullptr) == SLC_OK);
        SLC_CHECK(slc_committer_submit(c2, 1u, nullptr) == SLC_OK);
        SLC_CHECK(slc_committer_wait_all(c1, nullptr, nullptr) == SLC_OK);
        SLC_CHECK(slc_committer_wait_all(c2, nullptr, nullptr) == SLC_OK);
        SLC_CHECK(slc_committer_destroy(c1) == SLC_OK);
        SLC_CHECK(slc_committer_destroy(c2) == SLC_OK);
        SLC_CHECK(slc_engine_destroy(e1, 5000u) == SLC_OK);
        SLC_CHECK(slc_engine_destroy(e2, 5000u) == SLC_OK);
    }

    /* 4. R5-B4: Two foreign Engine timer callbacks mutually calling slc_engine_destroy() on each
     *    other's Engine -> both immediately return SLC_ERR_WOULD_DEADLOCK without mutating state. */
    {
        slc_engine_t e1 = make_engine(1u);
        slc_engine_t e2 = make_engine(1u);
        slc_gate_t g1 = make_gate_ex(e1, 100, 0, 0u, 0u, 0, SLC_DEADLINE_MODE_ACTIVE, 0u);
        slc_gate_t g2 = make_gate_ex(e2, 100, 0, 0u, 0u, 0, SLC_DEADLINE_MODE_ACTIVE, 0u);

        slc_lease_token_t h1 = 0u, h2 = 0u;
        SLC_CHECK(slc_gate_acquire_sync(g1, nullptr, 0u, SLC_LANE_FAST, 100, &h1) == SLC_OK);
        SLC_CHECK(slc_gate_acquire_sync(g2, nullptr, 0u, SLC_LANE_FAST, 100, &h2) == SLC_OK);

        struct B4Ctx {
            slc_engine_t self_eng = nullptr;
            slc_engine_t other_eng = nullptr;
            std::atomic<int>* arrived = nullptr;
            std::atomic<slc_err_t> self_rc{SLC_OK};
            std::atomic<slc_err_t> other_rc{SLC_OK};
            std::atomic<bool> done{false};
        };
        std::atomic<int> arrived{0};
        B4Ctx ctx1{e1, e2, &arrived}, ctx2{e2, e1, &arrived};

        auto cb = [](void* raw, slc_err_t ec, slc_lease_token_t) noexcept {
            auto* c = static_cast<B4Ctx*>(raw);
            SLC_CHECK(ec == SLC_ERR_DEADLINE_EXCEEDED);
            c->arrived->fetch_add(1, std::memory_order_acq_rel);
            while (c->arrived->load(std::memory_order_acquire) < 2) {
                std::this_thread::yield();
            }
            c->self_rc.store(slc_engine_destroy(c->self_eng, 0u), std::memory_order_release);
            c->other_rc.store(slc_engine_destroy(c->other_eng, 0u), std::memory_order_release);
            c->done.store(true, std::memory_order_release);
        };

        slc_op_attrs_t attrs{};
        SLC_CHECK(slc_op_attrs_init(&attrs, sizeof(attrs)) == SLC_OK);
        attrs.queue_deadline_ms = 15u;
        slc_op_storage_t st1{}, st2{};
        slc_lease_token_t l1 = 0u, l2 = 0u;
        slc_op_t op1 = nullptr, op2 = nullptr;
        SLC_CHECK(slc_gate_acquire_async_ex(g1, nullptr, 1u, SLC_LANE_FAST, 50, &attrs, &st1,
                                            cb, &ctx1, &l1, &op1) == SLC_PENDING);
        SLC_CHECK(slc_gate_acquire_async_ex(g2, nullptr, 1u, SLC_LANE_FAST, 50, &attrs, &st2,
                                            cb, &ctx2, &l2, &op2) == SLC_PENDING);

        while (!ctx1.done.load(std::memory_order_acquire) ||
               !ctx2.done.load(std::memory_order_acquire)) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        SLC_CHECK(ctx1.self_rc.load(std::memory_order_acquire) == SLC_ERR_SELF_DESTROY);
        SLC_CHECK(ctx2.self_rc.load(std::memory_order_acquire) == SLC_ERR_SELF_DESTROY);
        SLC_CHECK(ctx1.other_rc.load(std::memory_order_acquire) == SLC_ERR_WOULD_DEADLOCK);
        SLC_CHECK(ctx2.other_rc.load(std::memory_order_acquire) == SLC_ERR_WOULD_DEADLOCK);

        /* R6-m2: Verify rejected engine_destroy() did NOT transition e1/e2 into closing state
         * (check both atomic_closing_ via get_stats().closing == 0 and locked closing_ via post). */
        slc_engine_stats_t es1{}, es2{};
        es1.struct_size = static_cast<uint32_t>(sizeof(es1));
        es1.abi_version = SLC_ENGINE_STATS_ABI_VERSION;
        es2.struct_size = static_cast<uint32_t>(sizeof(es2));
        es2.abi_version = SLC_ENGINE_STATS_ABI_VERSION;
        SLC_CHECK(slc_engine_get_stats(e1, &es1) == SLC_OK && es1.closing == 0u);
        SLC_CHECK(slc_engine_get_stats(e2, &es2) == SLC_OK && es2.closing == 0u);

        std::atomic<int> post_ran{0};
        auto post_fn = [](uint32_t, void*, void* raw) noexcept {
            static_cast<std::atomic<int>*>(raw)->fetch_add(1, std::memory_order_acq_rel);
        };
        SLC_CHECK(slc_engine_post(e1, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST,
                                  post_fn, &post_ran, nullptr) == SLC_OK);
        SLC_CHECK(slc_engine_post(e2, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST,
                                  post_fn, &post_ran, nullptr) == SLC_OK);
        while (post_ran.load(std::memory_order_acquire) < 2) {
            std::this_thread::yield();
        }

        SLC_CHECK(slc_gate_release(g1, h1) == SLC_OK);
        SLC_CHECK(slc_gate_release(g2, h2) == SLC_OK);
        SLC_CHECK(slc_gate_destroy(g1) == SLC_OK);
        SLC_CHECK(slc_gate_destroy(g2) == SLC_OK);
        SLC_CHECK(slc_engine_destroy(e1, 5000u) == SLC_OK);
        SLC_CHECK(slc_engine_destroy(e2, 5000u) == SLC_OK);
    }

    /* 5. R5-B6: 100B Gate used 60B, FAST FIFO [A(50B), B(40B)]; cancelling A grants B 40B in
     *    the same batch; A's cancel callback calling slc_gate_acquire_sync(100B) MUST immediately
     *    return SLC_ERR_WOULD_DEADLOCK so B receives its 40B lease cleanly! */
    {
        slc_engine_t eng = make_engine(1u);
        slc_gate_t gate = make_gate_ex(eng, 100, 0);
        slc_lease_token_t held = 0u;
        SLC_CHECK(slc_gate_acquire_sync(gate, nullptr, 0u, SLC_LANE_FAST, 60, &held) == SLC_OK);

        struct B6Ctx {
            slc_gate_t gate = nullptr;
            std::atomic<slc_err_t> retry_sync_rc{SLC_OK};
            std::atomic<slc_lease_token_t> b_lease{0u};
        } ctx{gate};

        auto cb_a = [](void* raw, slc_err_t ec, slc_lease_token_t) noexcept {
            auto* c = static_cast<B6Ctx*>(raw);
            SLC_CHECK(ec == SLC_ERR_CANCELLED);
            slc_lease_token_t tmp = 0u;
            c->retry_sync_rc.store(
                slc_gate_acquire_sync(c->gate, nullptr, 10u, SLC_LANE_FAST, 100, &tmp),
                std::memory_order_release);
            SLC_CHECK(tmp == 0u);
        };
        auto cb_b = [](void* raw, slc_err_t ec, slc_lease_token_t tok) noexcept {
            auto* c = static_cast<B6Ctx*>(raw);
            SLC_CHECK(ec == SLC_OK && tok != 0u);
            c->b_lease.store(tok, std::memory_order_release);
        };

        slc_op_storage_t st_a{}, st_b{};
        slc_lease_token_t l_a = 0u, l_b = 0u;
        slc_op_t op_a = nullptr, op_b = nullptr;
        SLC_CHECK(slc_gate_acquire_async(gate, nullptr, 1u, SLC_LANE_FAST, 50, &st_a,
                                         cb_a, &ctx, &l_a, &op_a) == SLC_PENDING);
        SLC_CHECK(slc_gate_acquire_async(gate, nullptr, 2u, SLC_LANE_FAST, 40, &st_b,
                                         cb_b, &ctx, &l_b, &op_b) == SLC_PENDING);

        SLC_CHECK(slc_op_cancel(op_a));
        SLC_CHECK(ctx.retry_sync_rc.load(std::memory_order_acquire) == SLC_ERR_WOULD_DEADLOCK);
        const slc_lease_token_t b_tok = ctx.b_lease.load(std::memory_order_acquire);
        SLC_CHECK(b_tok != 0u);

        SLC_CHECK(slc_gate_release(gate, b_tok) == SLC_OK);
        SLC_CHECK(slc_gate_release(gate, held) == SLC_OK);
        SLC_CHECK(slc_gate_destroy(gate) == SLC_OK);
        SLC_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
    }

    /* 6. R5-M2: Completed Committer (both OK and failed) queried via slc_committer_wait_all()
     *    returns WOULD_DEADLOCK from worker/callback, and returns OK / err_ from normal thread. */
    {
        slc_engine_t eng = make_engine(1u);
        auto ok_sink = [](uint32_t, void*, void*) noexcept -> slc_err_t { return SLC_OK; };
        auto fail_sink = [](uint32_t, void*, void*) noexcept -> slc_err_t { return SLC_ERR_INTERNAL; };
        slc_committer_t c_ok = nullptr, c_fail = nullptr;
        SLC_CHECK(slc_committer_create(eng, 1u, 1u, ok_sink, nullptr, nullptr, &c_ok) == SLC_OK);
        SLC_CHECK(slc_committer_create(eng, 1u, 1u, fail_sink, nullptr, nullptr, &c_fail) == SLC_OK);

        SLC_CHECK(slc_committer_submit(c_ok, 0u, nullptr) == SLC_OK);
        SLC_CHECK(slc_committer_submit(c_fail, 0u, nullptr) == SLC_OK);

        /* Normal thread reads completed OK and completed failure */
        uint32_t err_ord = 99u;
        slc_err_t err_code = SLC_ERR_BUSY;
        SLC_CHECK(slc_committer_wait_all(c_ok, &err_ord, &err_code) == SLC_OK);
        SLC_CHECK(err_ord == 0u && err_code == SLC_OK);
        SLC_CHECK(slc_committer_wait_all(c_fail, &err_ord, &err_code) == SLC_ERR_INTERNAL);
        SLC_CHECK(err_ord == 0u && err_code == SLC_ERR_INTERNAL);

        /* Worker thread querying already-completed committers MUST get WOULD_DEADLOCK */
        slc_group_t grp = nullptr;
        SLC_CHECK(slc_group_create(eng, SLC_LANE_FAST, 0u, &grp) == SLC_OK);
        struct M2Ctx {
            slc_committer_t c_ok;
            slc_committer_t c_fail;
            std::atomic<slc_err_t> rc_ok{SLC_OK};
            std::atomic<slc_err_t> rc_fail{SLC_OK};
        } m2{c_ok, c_fail};
        auto wfn = [](uint32_t, void*, void* raw) noexcept {
            auto* c = static_cast<M2Ctx*>(raw);
            c->rc_ok.store(slc_committer_wait_all(c->c_ok, nullptr, nullptr),
                           std::memory_order_release);
            c->rc_fail.store(slc_committer_wait_all(c->c_fail, nullptr, nullptr),
                             std::memory_order_release);
        };
        SLC_CHECK(slc_group_submit(grp, 0u, SLC_PRIO_P1_COMPUTE, nullptr, 0u,
                                   wfn, &m2, nullptr) == SLC_OK);
        SLC_CHECK(slc_group_seal(grp) == SLC_OK);
        SLC_CHECK(slc_group_wait_sync(grp, nullptr, nullptr) == SLC_OK);
        SLC_CHECK(m2.rc_ok.load(std::memory_order_acquire) == SLC_ERR_WOULD_DEADLOCK);
        SLC_CHECK(m2.rc_fail.load(std::memory_order_acquire) == SLC_ERR_WOULD_DEADLOCK);

        SLC_CHECK(slc_group_destroy(grp) == SLC_OK);
        SLC_CHECK(slc_committer_destroy(c_ok) == SLC_OK);
        SLC_CHECK(slc_committer_destroy(c_fail) == SLC_OK);
        SLC_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
    }
}

void test_r7_blocks_and_majors() {
    /* 1. R6-B1: WorkerSlot 4 user callbacks (ops.init, ops.destroy, on_task_enter, on_task_leave)
     *    are all wrapped in TlsCallbackScope, while normal work_fn retains Class B permissions. */
    {
        slc_engine_t ext_eng = make_engine(1u);
        slc_gate_t ext_gate = make_gate_ex(ext_eng, 100, 0);
        slc_lane_t ext_lane = make_lane_ex(ext_eng, 1u, 0u);
        slc_cq_t ext_cq = nullptr;
        SLC_CHECK(slc_cq_create(nullptr, &ext_cq) == SLC_OK);
        auto noop_sink = [](uint32_t, void*, void*) noexcept -> slc_err_t { return SLC_OK; };
        slc_committer_t ext_comm = nullptr;
        SLC_CHECK(slc_committer_create(ext_eng, 1u, 1u, noop_sink, nullptr, nullptr, &ext_comm) == SLC_OK);

        struct SlotCbCtx {
            slc_gate_t gate;
            slc_lane_t lane;
            slc_cq_t cq;
            slc_committer_t comm;
            std::atomic<slc_err_t> init_wait_rc{SLC_OK};
            std::atomic<slc_err_t> init_cq_rc{SLC_OK};
            std::atomic<slc_err_t> init_gate_rc{SLC_OK};
            std::atomic<slc_err_t> enter_gate_rc{SLC_OK};
            std::atomic<slc_err_t> enter_lane_rc{SLC_OK};
            std::atomic<slc_err_t> leave_gate_rc{SLC_OK};
            std::atomic<slc_err_t> leave_lane_rc{SLC_OK};
            std::atomic<slc_err_t> dtor_wait_rc{SLC_OK};
            std::atomic<slc_err_t> dtor_cq_rc{SLC_OK};
            std::atomic<slc_err_t> dtor_gate_rc{SLC_OK};
            std::atomic<slc_err_t> work_gate_rc{SLC_ERR_INTERNAL};
        } sctx{ext_gate, ext_lane, ext_cq, ext_comm};

        auto noop_leaf = [](uint32_t, void*, void*) noexcept -> slc_err_t { return SLC_OK; };
        (void)noop_leaf;

        slc_slot_workspace_ops_t wops{};
        wops.struct_size = static_cast<uint32_t>(sizeof(wops));
        wops.abi_version = SLC_ABI_VERSION_1;
        wops.user_ctx = &sctx;
        wops.init = [](uint32_t, void* raw, void** out_ws) noexcept -> slc_err_t {
            auto* c = static_cast<SlotCbCtx*>(raw);
            *out_ws = nullptr;
            c->init_wait_rc.store(slc_committer_wait_all(c->comm, nullptr, nullptr), std::memory_order_release);
            c->init_cq_rc.store(slc_cq_destroy(c->cq), std::memory_order_release);
            slc_lease_token_t tok = 0u;
            c->init_gate_rc.store(slc_gate_acquire_sync(c->gate, nullptr, 0u, SLC_LANE_FAST, 10, &tok),
                                  std::memory_order_release);
            return SLC_OK;
        };
        wops.on_task_enter = [](uint32_t, void* raw, void*) noexcept {
            auto* c = static_cast<SlotCbCtx*>(raw);
            slc_lease_token_t tok = 0u;
            c->enter_gate_rc.store(slc_gate_acquire_sync(c->gate, nullptr, 0u, SLC_LANE_FAST, 10, &tok),
                                   std::memory_order_release);
            auto lf = [](uint32_t, void*, void*) noexcept -> slc_err_t { return SLC_OK; };
            c->enter_lane_rc.store(slc_lane_run_sync(c->lane, nullptr, 0u, SLC_LANE_FAST, lf, nullptr, nullptr),
                                   std::memory_order_release);
        };
        wops.on_task_leave = [](uint32_t, void* raw, void*) noexcept {
            auto* c = static_cast<SlotCbCtx*>(raw);
            slc_lease_token_t tok = 0u;
            c->leave_gate_rc.store(slc_gate_acquire_sync(c->gate, nullptr, 0u, SLC_LANE_FAST, 10, &tok),
                                   std::memory_order_release);
            auto lf = [](uint32_t, void*, void*) noexcept -> slc_err_t { return SLC_OK; };
            c->leave_lane_rc.store(slc_lane_run_sync(c->lane, nullptr, 0u, SLC_LANE_FAST, lf, nullptr, nullptr),
                                   std::memory_order_release);
        };
        wops.destroy = [](uint32_t, void* raw, void*) noexcept {
            auto* c = static_cast<SlotCbCtx*>(raw);
            c->dtor_wait_rc.store(slc_committer_wait_all(c->comm, nullptr, nullptr), std::memory_order_release);
            c->dtor_cq_rc.store(slc_cq_destroy(c->cq), std::memory_order_release);
            slc_lease_token_t tok = 0u;
            c->dtor_gate_rc.store(slc_gate_acquire_sync(c->gate, nullptr, 0u, SLC_LANE_FAST, 10, &tok),
                                  std::memory_order_release);
        };

        slc_engine_options_t eopts{};
        SLC_CHECK(slc_engine_options_init(&eopts, sizeof(eopts)) == SLC_OK);
        eopts.compute_threads = 1u;
        eopts.workspace_ops = &wops;
        slc_engine_t eng = nullptr;
        SLC_CHECK(slc_engine_create(&eopts, &eng) == SLC_OK);

        SLC_CHECK(sctx.init_wait_rc.load(std::memory_order_acquire) == SLC_ERR_WOULD_DEADLOCK);
        SLC_CHECK(sctx.init_cq_rc.load(std::memory_order_acquire) == SLC_ERR_WOULD_DEADLOCK);
        SLC_CHECK(sctx.init_gate_rc.load(std::memory_order_acquire) == SLC_ERR_WOULD_DEADLOCK);

        slc_group_t grp = nullptr;
        SLC_CHECK(slc_group_create(eng, SLC_LANE_FAST, 0u, &grp) == SLC_OK);
        auto work_fn = [](uint32_t, void*, void* raw) noexcept {
            auto* c = static_cast<SlotCbCtx*>(raw);
            slc_lease_token_t tok = 0u;
            slc_err_t rc = slc_gate_acquire_sync(c->gate, nullptr, 0u, SLC_LANE_FAST, 10, &tok);
            c->work_gate_rc.store(rc, std::memory_order_release);
            if (rc == SLC_OK) {
                SLC_CHECK(slc_gate_release(c->gate, tok) == SLC_OK);
            }
        };
        SLC_CHECK(slc_group_submit(grp, 0u, SLC_PRIO_P1_COMPUTE, nullptr, 0u, work_fn, &sctx, nullptr) == SLC_OK);
        SLC_CHECK(slc_group_seal(grp) == SLC_OK);
        SLC_CHECK(slc_group_wait_sync(grp, nullptr, nullptr) == SLC_OK);
        SLC_CHECK(slc_group_destroy(grp) == SLC_OK);
        SLC_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);

        SLC_CHECK(sctx.work_gate_rc.load(std::memory_order_acquire) == SLC_OK);
        SLC_CHECK(sctx.enter_gate_rc.load(std::memory_order_acquire) == SLC_ERR_WOULD_DEADLOCK);
        SLC_CHECK(sctx.enter_lane_rc.load(std::memory_order_acquire) == SLC_ERR_WOULD_DEADLOCK);
        SLC_CHECK(sctx.leave_gate_rc.load(std::memory_order_acquire) == SLC_ERR_WOULD_DEADLOCK);
        SLC_CHECK(sctx.leave_lane_rc.load(std::memory_order_acquire) == SLC_ERR_WOULD_DEADLOCK);
        SLC_CHECK(sctx.dtor_wait_rc.load(std::memory_order_acquire) == SLC_ERR_WOULD_DEADLOCK);
        SLC_CHECK(sctx.dtor_cq_rc.load(std::memory_order_acquire) == SLC_ERR_WOULD_DEADLOCK);
        SLC_CHECK(sctx.dtor_gate_rc.load(std::memory_order_acquire) == SLC_ERR_WOULD_DEADLOCK);

        /* External CQ and Committer are still alive and clean */
        SLC_CHECK(slc_committer_submit(ext_comm, 0u, nullptr) == SLC_OK);
        SLC_CHECK(slc_committer_wait_all(ext_comm, nullptr, nullptr) == SLC_OK);
        SLC_CHECK(slc_committer_destroy(ext_comm) == SLC_OK);
        SLC_CHECK(slc_cq_destroy(ext_cq) == SLC_OK);
        SLC_CHECK(slc_lane_destroy(ext_lane) == SLC_OK);
        SLC_CHECK(slc_gate_destroy(ext_gate) == SLC_OK);
        SLC_CHECK(slc_engine_destroy(ext_eng, 5000u) == SLC_OK);
    }

    /* 2. R6-B2: Task destroy_ctx (normal completion AND cancelled-skip path) calling
     *    slc_gate_acquire_sync() on its own release_gate returns WOULD_DEADLOCK instead of
     *    deadlocking before the worker auto-releases the task's lease. */
    for (int cancel_path : {0, 1}) {
        slc_engine_t eng = make_engine(1u);
        slc_gate_t gate = make_gate_ex(eng, 100, 0);
        slc_group_t grp = nullptr;
        SLC_CHECK(slc_group_create(eng, SLC_LANE_FAST, 0u, &grp) == SLC_OK);

        slc_lease_token_t lease = 0u;
        SLC_CHECK(slc_gate_acquire_sync(gate, nullptr, 0u, SLC_LANE_FAST, 100, &lease) == SLC_OK);

        struct DtorCtx {
            slc_gate_t gate;
            std::atomic<slc_err_t> acq_rc{SLC_OK};
            std::atomic<int> work_ran{0};
            std::atomic<int> dtor_ran{0};
        } dctx{gate};

        auto work_fn = [](uint32_t, void*, void* raw) noexcept {
            static_cast<DtorCtx*>(raw)->work_ran.fetch_add(1, std::memory_order_acq_rel);
        };
        auto dtor_fn = [](void* raw) noexcept {
            auto* c = static_cast<DtorCtx*>(raw);
            slc_lease_token_t tok = 0u;
            c->acq_rc.store(slc_gate_acquire_sync(c->gate, nullptr, 1u, SLC_LANE_FAST, 100, &tok),
                            std::memory_order_release);
            SLC_CHECK(tok == 0u);
            c->dtor_ran.fetch_add(1, std::memory_order_acq_rel);
        };

        std::atomic<bool> block_worker{true};
        std::atomic<bool> worker_entered{false};
        struct HoldCtx {
            std::atomic<bool>* entered;
            std::atomic<bool>* hold;
        } hctx{&worker_entered, &block_worker};

        if (cancel_path != 0) {
            /* Block the sole worker until we cancel the second task so it takes the skipped path */
            auto hold_fn = [](uint32_t, void*, void* raw) noexcept {
                auto* h = static_cast<HoldCtx*>(raw);
                h->entered->store(true, std::memory_order_release);
                while (h->hold->load(std::memory_order_acquire)) {
                    std::this_thread::yield();
                }
            };
            SLC_CHECK(slc_group_submit(grp, 0u, SLC_PRIO_P1_COMPUTE, nullptr, 0u, hold_fn, &hctx, nullptr) == SLC_OK);
            while (!worker_entered.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            SLC_CHECK(slc_group_submit(grp, 1u, SLC_PRIO_P1_COMPUTE, gate, lease, work_fn, &dctx, dtor_fn) == SLC_OK);
            SLC_CHECK(slc_group_request_cancel(grp, 1u, SLC_ERR_CANCELLED) == SLC_OK);
            block_worker.store(false, std::memory_order_release);
        } else {
            SLC_CHECK(slc_group_submit(grp, 0u, SLC_PRIO_P1_COMPUTE, gate, lease, work_fn, &dctx, dtor_fn) == SLC_OK);
        }

        SLC_CHECK(slc_group_seal(grp) == SLC_OK);
        SLC_CHECK(slc_group_wait_sync(grp, nullptr, nullptr) == SLC_OK);
        SLC_CHECK(dctx.dtor_ran.load(std::memory_order_acquire) == 1);
        SLC_CHECK(dctx.work_ran.load(std::memory_order_acquire) == (cancel_path == 0 ? 1 : 0));
        SLC_CHECK(dctx.acq_rc.load(std::memory_order_acquire) == SLC_ERR_WOULD_DEADLOCK);

        /* Verify task lease was auto-released cleanly after destroy_ctx returned */
        slc_lease_token_t check_tok = 0u;
        SLC_CHECK(slc_gate_acquire_sync(gate, nullptr, 2u, SLC_LANE_FAST, 100, &check_tok) == SLC_OK);
        SLC_CHECK(slc_gate_release(gate, check_tok) == SLC_OK);
        SLC_CHECK(slc_group_destroy(grp) == SLC_OK);
        SLC_CHECK(slc_gate_destroy(gate) == SLC_OK);
        SLC_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
    }

    /* 3. R6-B3: Unified worker-blocking accounting prevents pool exhaustion across mixed
     *    Gate + Lane + Committer waits in BOTH parking orderings while preserving 1-worker handoff. */
    {
        /* 3a. Order A: 2-worker Engine, Worker 1 parks in Gate acquire_sync, Worker 2 submits
         *     ordinal 1 to window-1 Committer -> rejected with WOULD_DEADLOCK. */
        slc_engine_t eng = make_engine(2u);
        slc_gate_t gate = make_gate_ex(eng, 100, 0);
        slc_lease_token_t held = 0u;
        SLC_CHECK(slc_gate_acquire_sync(gate, nullptr, 0u, SLC_LANE_FAST, 100, &held) == SLC_OK);
        auto ok_sink = [](uint32_t, void*, void*) noexcept -> slc_err_t { return SLC_OK; };
        slc_committer_t comm = nullptr;
        SLC_CHECK(slc_committer_create(eng, 2u, 1u, ok_sink, nullptr, nullptr, &comm) == SLC_OK);
        slc_group_t grp = nullptr;
        SLC_CHECK(slc_group_create(eng, SLC_LANE_FAST, 0u, &grp) == SLC_OK);

        struct OrderACtx {
            slc_gate_t gate;
            slc_committer_t comm;
            std::atomic<bool> w1_done{false};
            std::atomic<slc_err_t> w2_comm_rc{SLC_OK};
        } actx{gate, comm};

        auto w1_fn = [](uint32_t, void*, void* raw) noexcept {
            auto* c = static_cast<OrderACtx*>(raw);
            slc_lease_token_t tok = 0u;
            SLC_CHECK(slc_gate_acquire_sync(c->gate, nullptr, 1u, SLC_LANE_FAST, 100, &tok) == SLC_OK);
            SLC_CHECK(slc_gate_release(c->gate, tok) == SLC_OK);
            c->w1_done.store(true, std::memory_order_release);
        };
        auto w2_fn = [](uint32_t, void*, void* raw) noexcept {
            auto* c = static_cast<OrderACtx*>(raw);
            /* Wait until Worker 1 is queued in Gate */
            for (;;) {
                slc_gate_stats_t gs{};
                gs.struct_size = static_cast<uint32_t>(sizeof(gs));
                gs.abi_version = SLC_GATE_STATS_ABI_VERSION;
                SLC_CHECK(slc_gate_get_stats(c->gate, &gs) == SLC_OK);
                if (gs.queued_fast == 1u) {
                    break;
                }
                std::this_thread::yield();
            }
            c->w2_comm_rc.store(slc_committer_submit(c->comm, 1u, nullptr), std::memory_order_release);
        };
        SLC_CHECK(slc_group_submit(grp, 0u, SLC_PRIO_P1_COMPUTE, nullptr, 0u, w1_fn, &actx, nullptr) == SLC_OK);
        SLC_CHECK(slc_group_submit(grp, 1u, SLC_PRIO_P1_COMPUTE, nullptr, 0u, w2_fn, &actx, nullptr) == SLC_OK);
        SLC_CHECK(slc_group_seal(grp) == SLC_OK);

        while (actx.w2_comm_rc.load(std::memory_order_acquire) == SLC_OK) {
            std::this_thread::yield();
        }
        SLC_CHECK(actx.w2_comm_rc.load(std::memory_order_acquire) == SLC_ERR_WOULD_DEADLOCK);
        SLC_CHECK(slc_gate_release(gate, held) == SLC_OK);
        SLC_CHECK(slc_group_wait_sync(grp, nullptr, nullptr) == SLC_OK);
        SLC_CHECK(actx.w1_done.load(std::memory_order_acquire));

        SLC_CHECK(slc_committer_submit(comm, 0u, nullptr) == SLC_OK);
        SLC_CHECK(slc_committer_submit(comm, 1u, nullptr) == SLC_OK);
        SLC_CHECK(slc_committer_wait_all(comm, nullptr, nullptr) == SLC_OK);
        SLC_CHECK(slc_group_destroy(grp) == SLC_OK);
        SLC_CHECK(slc_committer_destroy(comm) == SLC_OK);
        SLC_CHECK(slc_gate_destroy(gate) == SLC_OK);
        SLC_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
    }
    {
        /* 3b. Order B: 2-worker Engine, Worker 1 parks in window-1 Committer submit(1);
         *     Worker 2 tries Gate acquire_sync (slow path) and Lane run_sync (slow path) ->
         *     BOTH return WOULD_DEADLOCK so Worker 2 stays active to run P0 drain! */
        slc_engine_t eng = make_engine(2u);
        slc_gate_t gate = make_gate_ex(eng, 100, 0);
        slc_lane_t lane = make_lane_ex(eng, 1u, 0u);
        slc_lease_token_t held = 0u;
        SLC_CHECK(slc_gate_acquire_sync(gate, nullptr, 0u, SLC_LANE_FAST, 100, &held) == SLC_OK);

        std::atomic<bool> lane_held{false};
        std::atomic<bool> release_lane{false};
        std::thread lane_holder([&] {
            struct LH {
                std::atomic<bool>* held;
                std::atomic<bool>* rel;
            } lh{&lane_held, &release_lane};
            auto hold_leaf = [](uint32_t, void*, void* raw) noexcept -> slc_err_t {
                auto* h = static_cast<LH*>(raw);
                h->held->store(true, std::memory_order_release);
                while (!h->rel->load(std::memory_order_acquire)) {
                    std::this_thread::yield();
                }
                return SLC_OK;
            };
            SLC_CHECK(slc_lane_run_sync(lane, nullptr, 0u, SLC_LANE_FAST, hold_leaf, &lh, nullptr) == SLC_OK);
        });
        while (!lane_held.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }

        auto ok_sink = [](uint32_t, void*, void*) noexcept -> slc_err_t { return SLC_OK; };
        slc_committer_t comm = nullptr;
        SLC_CHECK(slc_committer_create(eng, 2u, 1u, ok_sink, nullptr, nullptr, &comm) == SLC_OK);
        slc_group_t grp = nullptr;
        SLC_CHECK(slc_group_create(eng, SLC_LANE_FAST, 0u, &grp) == SLC_OK);

        struct OrderBCtx {
            slc_gate_t gate;
            slc_lane_t lane;
            slc_committer_t comm;
            std::atomic<bool> w1_entered{false};
            std::atomic<bool> w1_done{false};
            std::atomic<slc_err_t> w1_rc{SLC_ERR_INTERNAL};
            std::atomic<slc_err_t> w2_gate_rc{SLC_ERR_INTERNAL};
            std::atomic<slc_err_t> w2_lane_rc{SLC_ERR_INTERNAL};
            std::atomic<bool> w2_done{false};
        } bctx{gate, lane, comm};

#if defined(SLUICE_ENABLE_TEST_HOOKS)
        g_committer_wait_entered.store(false, std::memory_order_release);
#endif

        auto w1_fn = [](uint32_t, void*, void* raw) noexcept {
            auto* c = static_cast<OrderBCtx*>(raw);
            c->w1_entered.store(true, std::memory_order_release);
            c->w1_rc.store(slc_committer_submit(c->comm, 1u, nullptr), std::memory_order_release);
            c->w1_done.store(true, std::memory_order_release);
        };
        auto w2_fn = [](uint32_t, void*, void* raw) noexcept {
            auto* c = static_cast<OrderBCtx*>(raw);
#if defined(SLUICE_ENABLE_TEST_HOOKS)
            /* Deterministic handshake: wait until Worker 1 passed enter_if_needed() and ++waiters_
             * inside OrderedCommitterCore::submit() (zero sleep, R7-m1). */
            while (!g_committer_wait_entered.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
#else
            while (!c->w1_entered.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
#endif
            slc_lease_token_t tok = 0u;
            slc_err_t grc = slc_gate_acquire_sync(c->gate, nullptr, 1u, SLC_LANE_FAST, 100, &tok);
            c->w2_gate_rc.store(grc, std::memory_order_release);
            if (grc == SLC_OK) {
                SLC_CHECK(slc_gate_release(c->gate, tok) == SLC_OK);
            }
            auto lf = [](uint32_t, void*, void*) noexcept -> slc_err_t { return SLC_OK; };
            c->w2_lane_rc.store(slc_lane_run_sync(c->lane, nullptr, 1u, SLC_LANE_FAST, lf, nullptr, nullptr),
                                std::memory_order_release);
            c->w2_done.store(true, std::memory_order_release);
        };

        SLC_CHECK(slc_group_submit(grp, 0u, SLC_PRIO_P1_COMPUTE, nullptr, 0u, w1_fn, &bctx, nullptr) == SLC_OK);
        SLC_CHECK(slc_group_submit(grp, 1u, SLC_PRIO_P1_COMPUTE, nullptr, 0u, w2_fn, &bctx, nullptr) == SLC_OK);
        SLC_CHECK(slc_group_seal(grp) == SLC_OK);

#if defined(SLUICE_ENABLE_TEST_HOOKS)
        while (!bctx.w2_done.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
        SLC_CHECK(bctx.w2_gate_rc.load(std::memory_order_acquire) == SLC_ERR_WOULD_DEADLOCK);
        SLC_CHECK(bctx.w2_lane_rc.load(std::memory_order_acquire) == SLC_ERR_WOULD_DEADLOCK);

        /* Submitting ordinal 0 wakes P0 drain on Worker 2, which unblocks Worker 1! */
        SLC_CHECK(slc_committer_submit(comm, 0u, nullptr) == SLC_OK);
        SLC_CHECK(slc_group_wait_sync(grp, nullptr, nullptr) == SLC_OK);
        SLC_CHECK(bctx.w1_rc.load(std::memory_order_acquire) == SLC_OK);
        SLC_CHECK(slc_committer_wait_all(comm, nullptr, nullptr) == SLC_OK);

        release_lane.store(true, std::memory_order_release);
        lane_holder.join();
        SLC_CHECK(slc_gate_release(gate, held) == SLC_OK);
#else
        /* Non-Hooks build: both legal scheduling orders (W1 parks first OR W2 parks first)
         * MUST reject the second blocker with WOULD_DEADLOCK and release resources cleanly. */
        while (!bctx.w2_done.load(std::memory_order_acquire) &&
               !bctx.w1_done.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
        if (bctx.w1_done.load(std::memory_order_acquire)) {
            /* W2 parked first in Gate/Lane -> W1 rejected with WOULD_DEADLOCK. */
            SLC_CHECK(bctx.w1_rc.load(std::memory_order_acquire) == SLC_ERR_WOULD_DEADLOCK);
            SLC_CHECK(slc_gate_release(gate, held) == SLC_OK);
            release_lane.store(true, std::memory_order_release);
            lane_holder.join();
            SLC_CHECK(slc_group_wait_sync(grp, nullptr, nullptr) == SLC_OK);
            SLC_CHECK(bctx.w2_gate_rc.load(std::memory_order_acquire) == SLC_OK);
            SLC_CHECK(bctx.w2_lane_rc.load(std::memory_order_acquire) == SLC_OK);
            SLC_CHECK(slc_committer_submit(comm, 0u, nullptr) == SLC_OK);
            SLC_CHECK(slc_committer_submit(comm, 1u, nullptr) == SLC_OK);
            SLC_CHECK(slc_committer_wait_all(comm, nullptr, nullptr) == SLC_OK);
        } else {
            /* W1 parked first in Committer -> W2 rejected with WOULD_DEADLOCK on Gate & Lane. */
            SLC_CHECK(bctx.w2_gate_rc.load(std::memory_order_acquire) == SLC_ERR_WOULD_DEADLOCK);
            SLC_CHECK(bctx.w2_lane_rc.load(std::memory_order_acquire) == SLC_ERR_WOULD_DEADLOCK);
            SLC_CHECK(slc_committer_submit(comm, 0u, nullptr) == SLC_OK);
            SLC_CHECK(slc_group_wait_sync(grp, nullptr, nullptr) == SLC_OK);
            SLC_CHECK(bctx.w1_rc.load(std::memory_order_acquire) == SLC_OK);
            SLC_CHECK(slc_committer_wait_all(comm, nullptr, nullptr) == SLC_OK);
            release_lane.store(true, std::memory_order_release);
            lane_holder.join();
            SLC_CHECK(slc_gate_release(gate, held) == SLC_OK);
        }
#endif
        SLC_CHECK(slc_group_destroy(grp) == SLC_OK);
        SLC_CHECK(slc_committer_destroy(comm) == SLC_OK);
        SLC_CHECK(slc_lane_destroy(lane) == SLC_OK);
        SLC_CHECK(slc_gate_destroy(gate) == SLC_OK);
        SLC_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
    }
    {
        /* 3c. Single-worker Engine external handoff for Gate acquire_sync is preserved */
        slc_engine_t eng = make_engine(1u);
        slc_gate_t gate = make_gate_ex(eng, 100, 0);
        slc_lease_token_t held = 0u;
        SLC_CHECK(slc_gate_acquire_sync(gate, nullptr, 0u, SLC_LANE_FAST, 100, &held) == SLC_OK);
        slc_group_t grp = nullptr;
        SLC_CHECK(slc_group_create(eng, SLC_LANE_FAST, 0u, &grp) == SLC_OK);

        std::atomic<slc_err_t> rc{SLC_ERR_INTERNAL};
        struct HandoffCtx {
            slc_gate_t gate;
            std::atomic<slc_err_t>* rc;
        } hctx{gate, &rc};
        auto wfn = [](uint32_t, void*, void* raw) noexcept {
            auto* c = static_cast<HandoffCtx*>(raw);
            slc_lease_token_t tok = 0u;
            slc_err_t r = slc_gate_acquire_sync(c->gate, nullptr, 1u, SLC_LANE_FAST, 100, &tok);
            c->rc->store(r, std::memory_order_release);
            if (r == SLC_OK) {
                SLC_CHECK(slc_gate_release(c->gate, tok) == SLC_OK);
            }
        };
        SLC_CHECK(slc_group_submit(grp, 0u, SLC_PRIO_P1_COMPUTE, nullptr, 0u, wfn, &hctx, nullptr) == SLC_OK);
        SLC_CHECK(slc_group_seal(grp) == SLC_OK);
        for (;;) {
            slc_gate_stats_t gs{};
            gs.struct_size = static_cast<uint32_t>(sizeof(gs));
            gs.abi_version = SLC_GATE_STATS_ABI_VERSION;
            SLC_CHECK(slc_gate_get_stats(gate, &gs) == SLC_OK);
            if (gs.queued_fast == 1u) {
                break;
            }
            std::this_thread::yield();
        }
        SLC_CHECK(slc_gate_release(gate, held) == SLC_OK);
        SLC_CHECK(slc_group_wait_sync(grp, nullptr, nullptr) == SLC_OK);
        SLC_CHECK(rc.load(std::memory_order_acquire) == SLC_OK);
        SLC_CHECK(slc_group_destroy(grp) == SLC_OK);
        SLC_CHECK(slc_gate_destroy(gate) == SLC_OK);
        SLC_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
    }
    {
        /* 3d. R7-B1: Single-worker Engine with already-queued P0 Committer drain MUST reject
         *     slow-path Gate acquire_sync / Lane run_sync with WOULD_DEADLOCK instead of
         *     parking the sole worker and starving the P0 drain that releases the lease! */
        slc_engine_t eng = make_engine(1u);
        slc_gate_t gate = make_gate_ex(eng, 100, 0);
        slc_lane_t lane = make_lane_ex(eng, 1u, 0u);
        slc_lease_token_t held = 0u;
        SLC_CHECK(slc_gate_acquire_sync(gate, nullptr, 0u, SLC_LANE_FAST, 100, &held) == SLC_OK);

        std::atomic<bool> lane_held{false};
        std::atomic<bool> release_lane{false};
        std::thread lane_holder([&] {
            struct LH {
                std::atomic<bool>* held;
                std::atomic<bool>* rel;
            } lh{&lane_held, &release_lane};
            auto hold_leaf = [](uint32_t, void*, void* raw) noexcept -> slc_err_t {
                auto* h = static_cast<LH*>(raw);
                h->held->store(true, std::memory_order_release);
                while (!h->rel->load(std::memory_order_acquire)) {
                    std::this_thread::yield();
                }
                return SLC_OK;
            };
            SLC_CHECK(slc_lane_run_sync(lane, nullptr, 0u, SLC_LANE_FAST, hold_leaf, &lh, nullptr) == SLC_OK);
        });
        while (!lane_held.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }

        struct ArtLease {
            slc_gate_t gate;
            slc_lease_token_t lease;
            std::atomic<int> released{0};
        } art{gate, held};

        auto ok_sink = [](uint32_t, void*, void*) noexcept -> slc_err_t { return SLC_OK; };
        auto rel_dtor = [](void* raw) noexcept {
            auto* a = static_cast<ArtLease*>(raw);
            SLC_CHECK(slc_gate_release(a->gate, a->lease) == SLC_OK);
            a->released.fetch_add(1, std::memory_order_acq_rel);
        };
        slc_committer_t comm = nullptr;
        SLC_CHECK(slc_committer_create(eng, 1u, 1u, ok_sink, rel_dtor, nullptr, &comm) == SLC_OK);

        slc_group_t grp = nullptr;
        SLC_CHECK(slc_group_create(eng, SLC_LANE_FAST, 0u, &grp) == SLC_OK);

        struct R7B1Ctx {
            slc_committer_t comm;
            ArtLease* art;
            slc_gate_t gate;
            slc_lane_t lane;
            std::atomic<slc_err_t> submit_rc{SLC_ERR_INTERNAL};
            std::atomic<slc_err_t> gate_rc{SLC_OK};
            std::atomic<slc_err_t> lane_rc{SLC_OK};
        } rctx{comm, &art, gate, lane};

        auto wfn = [](uint32_t, void*, void* raw) noexcept {
            auto* c = static_cast<R7B1Ctx*>(raw);
            /* Submit ordinal 0 (in-window): enqueues P0 drain on this 1-worker Engine */
            c->submit_rc.store(slc_committer_submit(c->comm, 0u, c->art), std::memory_order_release);
            /* Immediately probe slow-path Gate and Lane -> BOTH MUST return WOULD_DEADLOCK! */
            slc_lease_token_t tok = 0u;
            c->gate_rc.store(slc_gate_acquire_sync(c->gate, nullptr, 1u, SLC_LANE_FAST, 100, &tok),
                             std::memory_order_release);
            auto lf = [](uint32_t, void*, void*) noexcept -> slc_err_t { return SLC_OK; };
            c->lane_rc.store(slc_lane_run_sync(c->lane, nullptr, 1u, SLC_LANE_FAST, lf, nullptr, nullptr),
                             std::memory_order_release);
        };

        SLC_CHECK(slc_group_submit(grp, 0u, SLC_PRIO_P1_COMPUTE, nullptr, 0u, wfn, &rctx, nullptr) == SLC_OK);
        SLC_CHECK(slc_group_seal(grp) == SLC_OK);
        SLC_CHECK(slc_group_wait_sync(grp, nullptr, nullptr) == SLC_OK);
        SLC_CHECK(rctx.submit_rc.load(std::memory_order_acquire) == SLC_OK);
        SLC_CHECK(rctx.gate_rc.load(std::memory_order_acquire) == SLC_ERR_WOULD_DEADLOCK);
        SLC_CHECK(rctx.lane_rc.load(std::memory_order_acquire) == SLC_ERR_WOULD_DEADLOCK);

        /* Sole worker now runs P0 drain and destroy_artifact releases the full Gate lease! */
        SLC_CHECK(slc_committer_wait_all(comm, nullptr, nullptr) == SLC_OK);
        SLC_CHECK(art.released.load(std::memory_order_acquire) == 1);

        slc_lease_token_t reacquire = 0u;
        SLC_CHECK(slc_gate_acquire_sync(gate, nullptr, 2u, SLC_LANE_FAST, 100, &reacquire) == SLC_OK);
        SLC_CHECK(slc_gate_release(gate, reacquire) == SLC_OK);

        release_lane.store(true, std::memory_order_release);
        lane_holder.join();
        SLC_CHECK(slc_group_destroy(grp) == SLC_OK);
        SLC_CHECK(slc_committer_destroy(comm) == SLC_OK);
        SLC_CHECK(slc_lane_destroy(lane) == SLC_OK);
        SLC_CHECK(slc_gate_destroy(gate) == SLC_OK);
        SLC_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
    }

    /* 4. R6-M4: Committer sink returning positive status (SLC_PENDING) is normalized to
     *    SLC_ERR_INTERNAL (< 0) so subsequent submit() never returns a positive code. */
    {
        slc_engine_t eng = make_engine(1u);
        std::atomic<int> destroyed{0};
        auto pos_sink = [](uint32_t, void*, void*) noexcept -> slc_err_t { return SLC_PENDING; };
        auto dtor = [](void* raw) noexcept {
            if (raw != nullptr) {
                static_cast<std::atomic<int>*>(raw)->fetch_add(1, std::memory_order_acq_rel);
            }
        };
        slc_committer_t comm = nullptr;
        SLC_CHECK(slc_committer_create(eng, 2u, 2u, pos_sink, dtor, nullptr, &comm) == SLC_OK);
        SLC_CHECK(slc_committer_submit(comm, 0u, &destroyed) == SLC_OK);
        uint32_t err_ord = 99u;
        slc_err_t err_code = SLC_OK;
        SLC_CHECK(slc_committer_wait_all(comm, &err_ord, &err_code) == SLC_ERR_INTERNAL);
        SLC_CHECK(err_ord == 0u && err_code == SLC_ERR_INTERNAL);
        SLC_CHECK(destroyed.load(std::memory_order_acquire) == 1);

        /* Subsequent submit returns < 0 (SLC_ERR_INTERNAL) and does NOT take ownership */
        SLC_CHECK(slc_committer_submit(comm, 1u, &destroyed) == SLC_ERR_INTERNAL);
        SLC_CHECK(destroyed.load(std::memory_order_acquire) == 1);
        SLC_CHECK(slc_committer_destroy(comm) == SLC_OK);
        SLC_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
    }
}

} // namespace

int main() {
#if !defined(_WIN32)
    test_m8_standalone_cq_fork_poison();
    test_r10_fork_poison_regressions();
#endif
    test_b1_dual_item_batch_self_destroy();
    test_rb1_dual_dispatcher_cq_causal_order();
    test_rb3_b8_committer_shutdown_destroy_artifact();
    test_rb4_committer_drain_vs_request_close();
    test_rb5_b6_timer_thread_safety();
    test_b5_active_deadline_rearm_and_no_zombie();
    test_m2_no_cq_notify_drained_cv_wakeup();
    test_rm1_rn2_group_lifecycle_and_admission();
    test_b3_narrow_malloc_asan_gate();
    test_overload_u128_and_cancel_dl_code();
    test_hist_boundaries_legacy_stats_and_zero_clock();
    test_steady_state_zero_malloc();
    test_cq_mpsc_wake_coalescing_and_w1_w3();
    test_p1_block1_committer_cleanup_vs_group_worker();
    test_p1_block2_sync_waiter_woken_before_user_callback();
    test_p1_block3_external_close_vs_timer_cb_wait_all();
    test_r2_block01_cross_engine_committer_group_destroy();
    test_r2_block02_timer_cb_vs_step2_gate_destroy_and_reentrant_close();
    test_r2_block03_lane_single_worker_sync_handoff_and_inline_contract();
    test_r2_block04_committer_destroy_done_order_and_reentrant_no_uaf();
    test_r2_major12_engine_close_never_grants_ungrouped_queued_op();
    test_r4_n1_lane_destroy_permit_reentrancy();
    test_r4_n2_group_zero_ticket_seal_soft_timeout();
    test_r4_n3_registry_oom_returns_no_mem();
    test_r5_major01_over_64_lanes_zero_alloc_work_conserving();
    test_r5_cross_engine_timers_request_close_no_deadlock();
    test_r5_cross_committer_dtor_wait_all_would_deadlock();
    test_r5_lane_leaf_cross_group_destroy_active_ticket_would_deadlock();
    test_r5_lane_create_rollback_holds_child_handle();
    test_r6_universal_nonblocking_callback_and_gate_guard();
    test_r7_blocks_and_majors();
    std::printf("test_v03_l0_features: ALL PASSED\n");
    return 0;
}
