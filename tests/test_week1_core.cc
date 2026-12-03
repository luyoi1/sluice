#include <sluice/sluice.hpp>

#include "core/cgroup_topology.h"

#include <atomic>
#include <chrono>
#include <climits>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <mutex>
#include <thread>
#include <vector>

#if defined(_WIN32)
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#else
#include <pthread.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>
#endif

#if defined(__SANITIZE_ADDRESS__)
#  define SLC_TEST_HAS_ASAN 1
#elif defined(__has_feature)
#  if __has_feature(address_sanitizer)
#    define SLC_TEST_HAS_ASAN 1
#  endif
#endif

#if defined(SLC_TEST_HAS_ASAN)
#  include <sanitizer/asan_interface.h>
#endif

#if defined(__SANITIZE_THREAD__)
#  define SLC_TEST_HAS_TSAN 1
#elif defined(__has_feature)
#  if __has_feature(thread_sanitizer)
#    define SLC_TEST_HAS_TSAN 1
#  endif
#endif

#define SLC_CHECK(cond) \
    do { \
        if (!(cond)) { \
            std::fprintf(stderr, "CHECK FAILED at %s:%d: %s\n", __FILE__, __LINE__, #cond); \
            std::abort(); \
        } \
    } while (0)

namespace {

#if defined(SLUICE_ENABLE_TEST_HOOKS)
std::atomic<int> g_inject_fail_thread_slot{-1};

struct MockClockState {
    std::atomic<bool> active{false};
    std::atomic<uint64_t> fixed_now{0};
    std::atomic<uint64_t> after_call_now{0};
    std::atomic<uint64_t> switch_on_call{0};
    std::atomic<uint64_t> calls{0};
};
MockClockState g_mock_clock;
#endif

struct ScratchPad {
    uint64_t magic;
    uint32_t counter;
    uint8_t  buf[64];
};

constexpr uint64_t kScratchTag = 0x534C435F50414431ULL;

} // namespace

#if defined(SLUICE_ENABLE_TEST_HOOKS)
#if defined(_WIN32)
#define SLUICE_TEST_HOOK_EXPORT extern "C" __declspec(dllexport)
#else
#define SLUICE_TEST_HOOK_EXPORT extern "C"
#endif

SLUICE_TEST_HOOK_EXPORT int sluice_test_should_fail_thread_start(uint32_t slot_id) {
    const int fail_slot = g_inject_fail_thread_slot.load(std::memory_order_acquire);
    return (fail_slot >= 0 && static_cast<int>(slot_id) == fail_slot) ? 1 : 0;
}

SLUICE_TEST_HOOK_EXPORT uint64_t sluice_test_monotonic_now_ms(uint64_t real_now_ms) {
    if (!g_mock_clock.active.load(std::memory_order_acquire)) {
        return real_now_ms;
    }
    const uint64_t c = g_mock_clock.calls.fetch_add(1, std::memory_order_acq_rel) + 1;
    const uint64_t sw = g_mock_clock.switch_on_call.load(std::memory_order_acquire);
    if (sw > 0 && c >= sw) {
        return g_mock_clock.after_call_now.load(std::memory_order_acquire);
    }
    return g_mock_clock.fixed_now.load(std::memory_order_acquire);
}
#endif

template <>
struct sluice::slot_type_tag<ScratchPad> {
    static constexpr uint64_t value = kScratchTag;
};

namespace {

void test_worker_counts_and_group_edges() {
    /* N=1, N=2, N=16 */
    for (uint32_t n : {1u, 2u, 16u}) {
        sluice::EngineOptions opts;
        opts.compute_threads(n);
        sluice::Engine eng;
        SLC_CHECK(sluice::Engine::create(opts, eng) == SLC_OK);
        SLC_CHECK(eng.worker_count() == n);

        /* Empty group seal */
        sluice::TaskGroup empty_grp;
        SLC_CHECK(sluice::TaskGroup::create(eng, SLC_LANE_FAST, 0, empty_grp) == SLC_OK);
        SLC_CHECK(empty_grp.seal() == SLC_OK);
        SLC_CHECK(empty_grp.wait_sync() == SLC_OK);
        SLC_CHECK(empty_grp.close() == SLC_OK);

        /* Last ticket finishes BEFORE seal */
        sluice::TaskGroup early_grp;
        SLC_CHECK(sluice::TaskGroup::create(eng, SLC_LANE_FAST, 0, early_grp) == SLC_OK);
        std::atomic<int> done{0};
        SLC_CHECK(early_grp.submit(0, SLC_PRIO_P1_COMPUTE, [&done]() {
            done.store(1, std::memory_order_release);
        }) == SLC_OK);
        while (done.load(std::memory_order_acquire) == 0) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
        SLC_CHECK(early_grp.seal() == SLC_OK);
        SLC_CHECK(early_grp.wait_sync() == SLC_OK);
        SLC_CHECK(early_grp.close() == SLC_OK);

        /* Batch of tasks */
        sluice::TaskGroup batch_grp;
        SLC_CHECK(sluice::TaskGroup::create(eng, SLC_LANE_SLOW, 0, batch_grp) == SLC_OK);
        std::atomic<uint32_t> sum{0};
        for (uint32_t i = 0; i < 64; ++i) {
            SLC_CHECK(batch_grp.submit(i, SLC_PRIO_P1_COMPUTE, [&sum, i]() {
                sum.fetch_add(i + 1, std::memory_order_relaxed);
            }) == SLC_OK);
        }
        SLC_CHECK(batch_grp.seal() == SLC_OK);
        SLC_CHECK(batch_grp.wait_sync() == SLC_OK);
        SLC_CHECK(sum.load() == (64u * 65u) / 2u);
        SLC_CHECK(batch_grp.close() == SLC_OK);

        SLC_CHECK(eng.close(5000) == SLC_OK);
    }

    /* Auto concurrency (N=0) */
    {
        sluice::Engine eng;
        SLC_CHECK(sluice::Engine::create(eng) == SLC_OK);
        SLC_CHECK(eng.worker_count() >= 1);
        SLC_CHECK(eng.close(5000) == SLC_OK);
    }
    std::printf("  [ok] test_worker_counts_and_group_edges\n");
}

void test_self_destroy_and_close_idempotency() {
    sluice::EngineOptions opts;
    opts.compute_threads(2);
    sluice::Engine eng;
    SLC_CHECK(sluice::Engine::create(opts, eng) == SLC_OK);

    /* Open child handle blocks destroy with SLC_ERR_BUSY and preserves handle WITHOUT setting closing_ (R3-05) */
    sluice::TaskGroup grp;
    SLC_CHECK(sluice::TaskGroup::create(eng, SLC_LANE_FAST, 0, grp) == SLC_OK);
    SLC_CHECK(eng.close(100) == SLC_ERR_BUSY);
    SLC_CHECK(eng.valid());

    {
        std::atomic<int> post_after_child_busy{0};
        SLC_CHECK(eng.post(SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST, [&]() {
            post_after_child_busy.store(1, std::memory_order_release);
        }) == SLC_OK);
        while (post_after_child_busy.load(std::memory_order_acquire) == 0) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
    }

    /* Engine move-assignment when destroy fails MUST preserve old handle */
    {
        sluice::Engine eng2;
        SLC_CHECK(sluice::Engine::create(opts, eng2) == SLC_OK);
        slc_engine_t orig_h1 = eng.native_handle();
        slc_engine_t orig_h2 = eng2.native_handle();
        eng = std::move(eng2);
        SLC_CHECK(eng.native_handle() == orig_h1);
        SLC_CHECK(eng2.native_handle() == orig_h2);
        SLC_CHECK(eng2.close(5000) == SLC_OK);
    }

    /* Pool thread attempting self-destroy gets SLC_ERR_SELF_DESTROY without clearing handle or setting closing_ (R3-05) */
    std::atomic<slc_err_t> self_rc{SLC_OK};
    SLC_CHECK(grp.submit(0, SLC_PRIO_P1_COMPUTE, [&]() {
        self_rc.store(eng.close(100), std::memory_order_release);
    }) == SLC_OK);
    SLC_CHECK(grp.seal() == SLC_OK);
    SLC_CHECK(grp.wait_sync() == SLC_OK);
    SLC_CHECK(self_rc.load(std::memory_order_acquire) == SLC_ERR_SELF_DESTROY);
    SLC_CHECK(eng.valid());
    SLC_CHECK(grp.close() == SLC_OK);

    {
        std::atomic<int> post_after_self_destroy{0};
        SLC_CHECK(eng.post(SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST, [&]() {
            post_after_self_destroy.store(1, std::memory_order_release);
        }) == SLC_OK);
        while (post_after_self_destroy.load(std::memory_order_acquire) == 0) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
    }

    /* Quiesce timeout SLC_ERR_BUSY (WITHOUT pre-calling request_close) MUST keep closing_ set (R3-05) */
    SLC_CHECK(slc_engine_track_op_begin(eng.native_handle()) == SLC_OK);
    SLC_CHECK(eng.close(10) == SLC_ERR_BUSY);
    SLC_CHECK(eng.valid());
    SLC_CHECK(eng.post(SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST, []() {}) == SLC_ERR_ENGINE_CLOSING);
    SLC_CHECK(slc_engine_track_op_end(eng.native_handle()) == SLC_OK);

    /* Concurrent request_close idempotency */
    std::vector<std::thread> closers;
    for (int i = 0; i < 4; ++i) {
        closers.emplace_back([&]() {
            SLC_CHECK(eng.request_close() == SLC_OK);
        });
    }
    for (auto& t : closers) {
        t.join();
    }
    SLC_CHECK(eng.close(5000) == SLC_OK);
    SLC_CHECK(!eng.valid());
    SLC_CHECK(eng.close(5000) == SLC_OK);
    std::printf("  [ok] test_self_destroy_and_close_idempotency\n");
}

void test_cross_engine_nesting() {
    sluice::EngineOptions opts_a;
    opts_a.compute_threads(1);
    sluice::Engine eng_a;
    SLC_CHECK(sluice::Engine::create(opts_a, eng_a) == SLC_OK);

    sluice::TaskGroup grp_a;
    SLC_CHECK(sluice::TaskGroup::create(eng_a, SLC_LANE_FAST, 0, grp_a) == SLC_OK);

    std::atomic<int> inner_ok{0};
    std::atomic<slc_err_t> same_engine_rc{SLC_OK};
    std::atomic<slc_err_t> cross_wait_rc{SLC_OK};
    std::atomic<slc_err_t> cross_grp_close_rc{SLC_OK};
    std::atomic<slc_err_t> cross_eng_close_rc{SLC_OK};
    std::atomic<int> b_ran{0};

    sluice::EngineOptions opts_b;
    opts_b.compute_threads(1);
    sluice::Engine eng_b;
    SLC_CHECK(sluice::Engine::create(opts_b, eng_b) == SLC_OK);

    sluice::TaskGroup grp_b;
    SLC_CHECK(sluice::TaskGroup::create(eng_b, SLC_LANE_FAST, 0, grp_b) == SLC_OK);

    SLC_CHECK(grp_a.submit(0, SLC_PRIO_P1_COMPUTE, [&]() {
        SLC_CHECK(eng_a.in_worker_thread());
        SLC_CHECK(!eng_b.in_worker_thread());

        /* Same-engine wait_sync on non-drained group MUST report SLC_ERR_WOULD_DEADLOCK;
         * TaskGroup move-assignment on failed close() MUST preserve both handles! */
        same_engine_rc.store(grp_a.wait_sync(), std::memory_order_release);
        {
            sluice::TaskGroup grp_other;
            slc_group_t orig_a = grp_a.native_handle();
            grp_a = std::move(grp_other);
            SLC_CHECK(grp_a.native_handle() == orig_a);
            SLC_CHECK(grp_other.native_handle() == nullptr);
        }

        /* Submitting work to foreign Engine B from Engine A's worker is allowed, while
         * blocking wait/destroy (grp_b.wait_sync / grp_b.close / eng_b.close) from ANY
         * Sluice worker MUST return SLC_ERR_WOULD_DEADLOCK (R5-B2 / R5-B4). */
        if (grp_b.submit(0, SLC_PRIO_P1_COMPUTE, [&]() {
                SLC_CHECK(eng_b.in_worker_thread());
                SLC_CHECK(!eng_a.in_worker_thread());
                b_ran.store(1, std::memory_order_release);
            }) != SLC_OK) {
            return;
        }
        if (grp_b.seal() != SLC_OK) {
            return;
        }
        cross_wait_rc.store(grp_b.wait_sync(), std::memory_order_release);
        cross_grp_close_rc.store(grp_b.close(), std::memory_order_release);
        cross_eng_close_rc.store(eng_b.close(5000), std::memory_order_release);
        inner_ok.store(1, std::memory_order_release);
    }) == SLC_OK);

    SLC_CHECK(grp_a.seal() == SLC_OK);
    SLC_CHECK(grp_a.wait_sync() == SLC_OK);
    SLC_CHECK(same_engine_rc.load(std::memory_order_acquire) == SLC_ERR_WOULD_DEADLOCK);
    SLC_CHECK(cross_wait_rc.load(std::memory_order_acquire) == SLC_ERR_WOULD_DEADLOCK);
    SLC_CHECK(cross_grp_close_rc.load(std::memory_order_acquire) == SLC_ERR_WOULD_DEADLOCK);
    SLC_CHECK(cross_eng_close_rc.load(std::memory_order_acquire) == SLC_ERR_WOULD_DEADLOCK);
    SLC_CHECK(inner_ok.load(std::memory_order_acquire) == 1);
    SLC_CHECK(grp_b.wait_sync() == SLC_OK);
    SLC_CHECK(b_ran.load(std::memory_order_acquire) == 1);
    SLC_CHECK(grp_b.close() == SLC_OK);
    SLC_CHECK(eng_b.close(5000) == SLC_OK);
    SLC_CHECK(grp_a.close() == SLC_OK);
    SLC_CHECK(eng_a.close(5000) == SLC_OK);
    std::printf("  [ok] test_cross_engine_nesting\n");
}

struct SlotTracker {
    std::atomic<int> init_count{0};
    std::atomic<int> enter_count{0};
    std::atomic<int> leave_count{0};
    std::vector<uint32_t> destroy_order;
    std::mutex mu;
    int fail_on_slot = -1;
};

slc_err_t ws_init(uint32_t slot_id, void* user_ctx, void** out_ws) {
    auto* tr = static_cast<SlotTracker*>(user_ctx);
    if (tr->fail_on_slot >= 0 && static_cast<int>(slot_id) == tr->fail_on_slot) {
        return SLC_ERR_NO_MEM;
    }
    auto* pad = new ScratchPad{};
    pad->magic = kScratchTag;
    pad->counter = slot_id;
    *out_ws = pad;
    tr->init_count.fetch_add(1, std::memory_order_relaxed);
    return SLC_OK;
}

void ws_destroy(uint32_t slot_id, void* user_ctx, void* ws) {
    auto* tr = static_cast<SlotTracker*>(user_ctx);
    {
        std::lock_guard<std::mutex> lk(tr->mu);
        tr->destroy_order.push_back(slot_id);
    }
    delete static_cast<ScratchPad*>(ws);
}

void ws_enter(uint32_t /*slot_id*/, void* user_ctx, void* ws) {
    auto* pad = static_cast<ScratchPad*>(ws);
    SLC_CHECK(pad->magic == kScratchTag);
    static_cast<SlotTracker*>(user_ctx)->enter_count.fetch_add(1, std::memory_order_relaxed);
}

void ws_leave(uint32_t /*slot_id*/, void* user_ctx, void* ws) {
    auto* pad = static_cast<ScratchPad*>(ws);
    SLC_CHECK(pad->magic == kScratchTag);
    static_cast<SlotTracker*>(user_ctx)->leave_count.fetch_add(1, std::memory_order_relaxed);
}

void test_worker_slot_borrow_and_rollback() {
    SlotTracker tr;
    slc_slot_workspace_ops_t ws_ops{};
    SLC_CHECK(slc_slot_workspace_ops_init(&ws_ops, sizeof(ws_ops)) == SLC_OK);
    ws_ops.type_tag = kScratchTag;
    ws_ops.workspace_bytes = sizeof(ScratchPad);
    ws_ops.user_ctx = &tr;
    ws_ops.init = ws_init;
    ws_ops.destroy = ws_destroy;
    ws_ops.on_task_enter = ws_enter;
    ws_ops.on_task_leave = ws_leave;

    /* 1. Init failure on slot 2 of 4 rolls back slots 1, 0 in reverse order */
    {
        tr.fail_on_slot = 2;
        sluice::EngineOptions fail_opts;
        fail_opts.compute_threads(4).workspace_ops(&ws_ops);
        sluice::Engine fail_eng;
        SLC_CHECK(sluice::Engine::create(fail_opts, fail_eng) == SLC_ERR_NO_MEM);
        SLC_CHECK(!fail_eng.valid());
        SLC_CHECK(tr.init_count.load() == 2);
        SLC_CHECK(tr.destroy_order.size() == 2);
        SLC_CHECK(tr.destroy_order[0] == 1 && tr.destroy_order[1] == 0);
    }

    /* 1b. Stack size overflow is rejected with SLC_ERR_INVALID_ARG */
    {
        SlotTracker tr_stack;
        slc_slot_workspace_ops_t stack_ws_ops = ws_ops;
        stack_ws_ops.user_ctx = &tr_stack;
        sluice::EngineOptions bad_stack_opts;
        bad_stack_opts.compute_threads(1)
            .worker_stack_bytes(SIZE_MAX)
            .workspace_ops(&stack_ws_ops);
        sluice::Engine fail_eng;
        SLC_CHECK(sluice::Engine::create(bad_stack_opts, fail_eng) == SLC_ERR_INVALID_ARG);
        SLC_CHECK(!fail_eng.valid());
        SLC_CHECK(tr_stack.destroy_order.size() == 1);
    }

#if defined(SLUICE_ENABLE_TEST_HOOKS)
    /* 1c. Partial thread creation failure (started = 2 of 4) joins started threads & rolls back all 4 slots */
    {
        SlotTracker tr_thread_fail;
        slc_slot_workspace_ops_t fail_ws_ops = ws_ops;
        fail_ws_ops.user_ctx = &tr_thread_fail;
        sluice::EngineOptions fail_opts;
        fail_opts.compute_threads(4).workspace_ops(&fail_ws_ops);
        g_inject_fail_thread_slot.store(2, std::memory_order_release);
        sluice::Engine fail_eng;
        slc_err_t rc = sluice::Engine::create(fail_opts, fail_eng);
        g_inject_fail_thread_slot.store(-1, std::memory_order_release);
        SLC_CHECK(rc == SLC_ERR_THREAD_CREATE);
        SLC_CHECK(!fail_eng.valid());
        SLC_CHECK(tr_thread_fail.init_count.load() == 4);
        SLC_CHECK(tr_thread_fail.destroy_order.size() == 4);
        SLC_CHECK(tr_thread_fail.destroy_order[0] == 3 &&
                  tr_thread_fail.destroy_order[1] == 2 &&
                  tr_thread_fail.destroy_order[2] == 1 &&
                  tr_thread_fail.destroy_order[3] == 0);
    }
#endif

    /* 2. Normal borrow via trait & explicit tag, type mismatch, nested borrow guard, and cross-task ASan poison */
    SlotTracker tr2;
    ws_ops.user_ctx = &tr2;
    {
        sluice::EngineOptions opts;
        opts.compute_threads(1).workspace_ops(&ws_ops);
        sluice::Engine eng;
        SLC_CHECK(sluice::Engine::create(opts, eng) == SLC_OK);
        SLC_CHECK(tr2.init_count.load() == 1);

        /* Non-worker thread cannot borrow */
        uint32_t dummy_id = 0;
        void* dummy_ws = nullptr;
        SLC_CHECK(slc_slot_borrow(eng.native_handle(), kScratchTag, &dummy_id, &dummy_ws) == SLC_ERR_INVALID_ARG);

        sluice::TaskGroup grp;
        SLC_CHECK(sluice::TaskGroup::create(eng, SLC_LANE_FAST, 0, grp) == SLC_OK);

        std::atomic<ScratchPad*> escaped_ptr{nullptr};
        std::atomic<int> checked{0};
        slc_err_t rc0 = grp.submit(0, SLC_PRIO_P1_COMPUTE, [&]() {
            /* Explicit tag == 0 MUST be rejected on typed C++ with_current_slot */
            slc_err_t zero_tag_rc = sluice::with_current_slot<ScratchPad>(
                eng, 0, [](uint32_t, ScratchPad&) noexcept {});
            SLC_CHECK(zero_tag_rc == SLC_ERR_INVALID_ARG);

            /* Type tag mismatch rejected */
            slc_err_t bad_tag_rc = sluice::with_current_slot<ScratchPad>(
                eng, 0xDEADBEEFULL, [](uint32_t, ScratchPad&) noexcept {});
            SLC_CHECK(bad_tag_rc == SLC_ERR_TYPE_MISMATCH);

            /* 2-arg overload uses sluice::slot_type_tag<ScratchPad> */
            ScratchPad* p = nullptr;
            slc_err_t ok_rc = sluice::with_current_slot<ScratchPad>(
                eng, [&](uint32_t slot_id, ScratchPad& pad) noexcept {
                    SLC_CHECK(pad.magic == kScratchTag);
                    SLC_CHECK(pad.counter == slot_id);
                    pad.buf[0] = 42;
                    p = &pad;
#if defined(SLC_TEST_HAS_ASAN)
                    SLC_CHECK(__asan_address_is_poisoned(&pad) == 0);
#endif
                    /* Nested re-borrow on same slot must be rejected */
                    slc_err_t nested_rc = sluice::with_current_slot<ScratchPad>(
                        eng, kScratchTag, [](uint32_t, ScratchPad&) noexcept {});
                    SLC_CHECK(nested_rc == SLC_ERR_BUSY);
                });
            SLC_CHECK(ok_rc == SLC_OK);
            SLC_CHECK(p != nullptr);
            escaped_ptr.store(p, std::memory_order_release);
#if defined(SLC_TEST_HAS_ASAN)
            SLC_CHECK(__asan_address_is_poisoned(p) != 0);
#endif
            checked.fetch_add(1, std::memory_order_relaxed);
        });
        SLC_CHECK(rc0 == SLC_OK);

        /* Second task on same 1-worker slot MUST still see escaped_ptr poisoned even at task entry */
        slc_err_t rc1 = grp.submit(1, SLC_PRIO_P1_COMPUTE, [&]() {
            ScratchPad* p = escaped_ptr.load(std::memory_order_acquire);
            SLC_CHECK(p != nullptr);
#if defined(SLC_TEST_HAS_ASAN)
            SLC_CHECK(__asan_address_is_poisoned(p) != 0);
#endif
            checked.fetch_add(1, std::memory_order_relaxed);
        });
        SLC_CHECK(rc1 == SLC_OK);

        SLC_CHECK(grp.seal() == SLC_OK);
        SLC_CHECK(grp.wait_sync() == SLC_OK);
        SLC_CHECK(checked.load() == 2);
        SLC_CHECK(tr2.enter_count.load() == 2);
        SLC_CHECK(tr2.leave_count.load() == 2);
        SLC_CHECK(grp.close() == SLC_OK);
        SLC_CHECK(eng.close(5000) == SLC_OK);
    }

    SLC_CHECK(tr2.destroy_order.size() == 1);
    SLC_CHECK(tr2.destroy_order[0] == 0);

    /* 3. Astra M4: nested borrow/unborrow inside on_task_enter / on_task_leave MUST NOT poison hook workspace */
    {
        struct HookBorrowCtx {
            sluice::Engine* eng = nullptr;
            std::atomic<int> enter_checked{0};
            std::atomic<int> leave_checked{0};
        } hb_ctx;

        SlotTracker hb_tr;
        struct CombinedHookCtx {
            SlotTracker* tr;
            HookBorrowCtx* hb;
        } comb{&hb_tr, &hb_ctx};
        slc_slot_workspace_ops_t hb_ops = ws_ops;
        hb_ops.user_ctx = &comb;
        hb_ops.init = [](uint32_t slot_id, void* u, void** out_ws) -> slc_err_t {
            return ws_init(slot_id, static_cast<CombinedHookCtx*>(u)->tr, out_ws);
        };
        hb_ops.destroy = [](uint32_t slot_id, void* u, void* ws) {
            ws_destroy(slot_id, static_cast<CombinedHookCtx*>(u)->tr, ws);
        };
        hb_ops.on_task_enter = [](uint32_t slot_id, void* u, void* ws) {
            auto* c = static_cast<CombinedHookCtx*>(u);
            auto* pad = static_cast<ScratchPad*>(ws);
            SLC_CHECK(pad->magic == kScratchTag);
            slc_err_t rc = sluice::with_current_slot<ScratchPad>(
                *c->hb->eng, kScratchTag, [&](uint32_t, ScratchPad& inner) noexcept {
                    SLC_CHECK(&inner == pad);
                    inner.counter += 1;
                });
            SLC_CHECK(rc == SLC_OK);
#if defined(SLC_TEST_HAS_ASAN)
            SLC_CHECK(__asan_address_is_poisoned(pad) == 0);
#endif
            SLC_CHECK(pad->magic == kScratchTag);
            c->hb->enter_checked.fetch_add(1, std::memory_order_relaxed);
            (void)slot_id;
        };
        hb_ops.on_task_leave = [](uint32_t slot_id, void* u, void* ws) {
            auto* c = static_cast<CombinedHookCtx*>(u);
            auto* pad = static_cast<ScratchPad*>(ws);
            SLC_CHECK(pad->magic == kScratchTag);
            slc_err_t rc = sluice::with_current_slot<ScratchPad>(
                *c->hb->eng, kScratchTag, [&](uint32_t, ScratchPad& inner) noexcept {
                    SLC_CHECK(&inner == pad);
                    inner.counter += 1;
                });
            SLC_CHECK(rc == SLC_OK);
#if defined(SLC_TEST_HAS_ASAN)
            SLC_CHECK(__asan_address_is_poisoned(pad) == 0);
#endif
            SLC_CHECK(pad->magic == kScratchTag);
            c->hb->leave_checked.fetch_add(1, std::memory_order_relaxed);
            (void)slot_id;
        };

        sluice::Engine hb_eng;
        hb_ctx.eng = &hb_eng;
        sluice::EngineOptions opts;
        opts.compute_threads(1).workspace_ops(&hb_ops);
        SLC_CHECK(sluice::Engine::create(opts, hb_eng) == SLC_OK);

        sluice::TaskGroup hb_grp;
        SLC_CHECK(sluice::TaskGroup::create(hb_eng, SLC_LANE_FAST, 0, hb_grp) == SLC_OK);
        SLC_CHECK(hb_grp.submit(0, SLC_PRIO_P1_COMPUTE, [&]() {
            /* Scoped task body: workspace must be poisoned outside with_current_slot */
            SLC_CHECK(sluice::with_current_slot<ScratchPad>(
                hb_eng, kScratchTag, [&](uint32_t, ScratchPad& pad) noexcept {
                    SLC_CHECK(pad.magic == kScratchTag);
                }) == SLC_OK);
        }) == SLC_OK);
        SLC_CHECK(hb_grp.seal() == SLC_OK);
        SLC_CHECK(hb_grp.wait_sync() == SLC_OK);
        SLC_CHECK(hb_ctx.enter_checked.load() == 1);
        SLC_CHECK(hb_ctx.leave_checked.load() == 1);
        SLC_CHECK(hb_grp.close() == SLC_OK);
        SLC_CHECK(hb_eng.close(5000) == SLC_OK);
    }

    std::printf("  [ok] test_worker_slot_borrow_and_rollback\n");
}

void test_priority_and_aging() {
    std::mutex ord_mu;

    /* 1. Bounded service-count aging: ratio=2, aging_threshold_seq=6 */
    {
        sluice::EngineOptions opts;
        opts.compute_threads(1).fast_slow_weight_ratio(2).aging_threshold_seq(6);
        sluice::Engine eng;
        SLC_CHECK(sluice::Engine::create(opts, eng) == SLC_OK);

        sluice::TaskGroup gate_grp;
        SLC_CHECK(sluice::TaskGroup::create(eng, SLC_LANE_FAST, 0, gate_grp) == SLC_OK);

        std::atomic<bool> release_worker{false};
        SLC_CHECK(gate_grp.submit(0, SLC_PRIO_P0_EGRESS, [&]() {
            while (!release_worker.load(std::memory_order_acquire)) {
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
        }) == SLC_OK);

        std::vector<int> order;
        auto record = [&](int id) {
            std::lock_guard<std::mutex> lk(ord_mu);
            order.push_back(id);
        };

        sluice::TaskGroup work_grp;
        SLC_CHECK(sluice::TaskGroup::create(eng, SLC_LANE_FAST, 0, work_grp) == SLC_OK);
        SLC_CHECK(work_grp.submit(0, SLC_PRIO_P2_INGRESS, [&]() { record(200); }) == SLC_OK);
        for (int i = 0; i < 10; ++i) {
            SLC_CHECK(work_grp.submit(static_cast<uint32_t>(i + 1), SLC_PRIO_P1_COMPUTE,
                                      [&, i]() { record(100 + i); }) == SLC_OK);
        }
        SLC_CHECK(work_grp.submit(11, SLC_PRIO_P0_EGRESS, [&]() { record(0); }) == SLC_OK);

        release_worker.store(true, std::memory_order_release);
        SLC_CHECK(gate_grp.seal() == SLC_OK);
        SLC_CHECK(work_grp.seal() == SLC_OK);
        SLC_CHECK(gate_grp.wait_sync() == SLC_OK);
        SLC_CHECK(work_grp.wait_sync() == SLC_OK);

        /* P0 runs first (idx 0), then 6 P1 tasks (idx 1..6), then 1 aged P2 (idx 7), then 4 remaining P1 */
        SLC_CHECK(order.size() == 12);
        SLC_CHECK(order[0] == 0);
        for (size_t i = 1; i <= 6; ++i) {
            SLC_CHECK(order[i] >= 100 && order[i] < 110);
        }
        SLC_CHECK(order[7] == 200);

        /* Fast vs Slow deficit round-robin check (ratio 2:1) */
        {
            sluice::TaskGroup hold_grp;
            SLC_CHECK(sluice::TaskGroup::create(eng, SLC_LANE_FAST, 0, hold_grp) == SLC_OK);
            std::atomic<bool> go{false};
            SLC_CHECK(hold_grp.submit(0, SLC_PRIO_P0_EGRESS, [&]() {
                while (!go.load(std::memory_order_acquire)) {
                    std::this_thread::sleep_for(std::chrono::milliseconds(1));
                }
            }) == SLC_OK);

            std::vector<int> fs_order;
            auto rec_fs = [&](int id) {
                std::lock_guard<std::mutex> lk(ord_mu);
                fs_order.push_back(id);
            };

            sluice::TaskGroup fast_grp;
            sluice::TaskGroup slow_grp;
            SLC_CHECK(sluice::TaskGroup::create(eng, SLC_LANE_FAST, 0, fast_grp) == SLC_OK);
            SLC_CHECK(sluice::TaskGroup::create(eng, SLC_LANE_SLOW, 0, slow_grp) == SLC_OK);

            for (int i = 0; i < 4; ++i) {
                SLC_CHECK(fast_grp.submit(static_cast<uint32_t>(i), SLC_PRIO_P1_COMPUTE,
                                          [&, i]() { rec_fs(10 + i); }) == SLC_OK);
            }
            for (int i = 0; i < 2; ++i) {
                SLC_CHECK(slow_grp.submit(static_cast<uint32_t>(i), SLC_PRIO_P1_COMPUTE,
                                          [&, i]() { rec_fs(20 + i); }) == SLC_OK);
            }

            go.store(true, std::memory_order_release);
            SLC_CHECK(hold_grp.seal() == SLC_OK);
            SLC_CHECK(fast_grp.seal() == SLC_OK);
            SLC_CHECK(slow_grp.seal() == SLC_OK);
            SLC_CHECK(hold_grp.wait_sync() == SLC_OK);
            SLC_CHECK(fast_grp.wait_sync() == SLC_OK);
            SLC_CHECK(slow_grp.wait_sync() == SLC_OK);
            SLC_CHECK(fs_order.size() == 6);
            SLC_CHECK(fs_order[0] == 10 && fs_order[1] == 11 && fs_order[2] == 20 &&
                      fs_order[3] == 12 && fs_order[4] == 13 && fs_order[5] == 21);

            SLC_CHECK(hold_grp.close() == SLC_OK);
            SLC_CHECK(fast_grp.close() == SLC_OK);
            SLC_CHECK(slow_grp.close() == SLC_OK);
        }

        SLC_CHECK(gate_grp.close() == SLC_OK);
        SLC_CHECK(work_grp.close() == SLC_OK);
        SLC_CHECK(eng.close(5000) == SLC_OK);
    }

    /* 2. Backlog regression tests with default ratio=3, aging=64 */
    auto run_backlog_case = [&](int num_slow, int num_fast, bool test_p2_vs_p1) {
        sluice::EngineOptions opts;
        opts.compute_threads(1); /* default fast_slow_weight_ratio=3, aging_threshold_seq=64 */
        sluice::Engine eng;
        SLC_CHECK(sluice::Engine::create(opts, eng) == SLC_OK);

        sluice::TaskGroup hold_grp;
        SLC_CHECK(sluice::TaskGroup::create(eng, SLC_LANE_FAST, 0, hold_grp) == SLC_OK);
        std::atomic<bool> go{false};
        SLC_CHECK(hold_grp.submit(0, SLC_PRIO_P0_EGRESS, [&]() {
            while (!go.load(std::memory_order_acquire)) {
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
        }) == SLC_OK);

        struct ExecEntry {
            int tag;
            uint32_t ordinal;
        };
        std::vector<ExecEntry> exec_log;
        auto rec = [&](int tag, uint32_t ord) {
            std::lock_guard<std::mutex> lk(ord_mu);
            exec_log.push_back(ExecEntry{tag, ord});
        };

        sluice::TaskGroup bg_grp;
        sluice::TaskGroup fg_grp;
        SLC_CHECK(sluice::TaskGroup::create(
            eng, test_p2_vs_p1 ? SLC_LANE_FAST : SLC_LANE_SLOW, 0, bg_grp) == SLC_OK);
        SLC_CHECK(sluice::TaskGroup::create(eng, SLC_LANE_FAST, 0, fg_grp) == SLC_OK);

        for (int i = 0; i < num_slow; ++i) {
            const uint32_t ord = static_cast<uint32_t>(i);
            SLC_CHECK(bg_grp.submit(ord,
                                    test_p2_vs_p1 ? SLC_PRIO_P2_INGRESS : SLC_PRIO_P1_COMPUTE,
                                    [&, ord]() { rec(0, ord); }) == SLC_OK);
        }
        for (int i = 0; i < num_fast; ++i) {
            const uint32_t ord = static_cast<uint32_t>(i);
            SLC_CHECK(fg_grp.submit(ord, SLC_PRIO_P1_COMPUTE,
                                    [&, ord]() { rec(1, ord); }) == SLC_OK);
        }

        go.store(true, std::memory_order_release);
        SLC_CHECK(hold_grp.seal() == SLC_OK);
        SLC_CHECK(bg_grp.seal() == SLC_OK);
        SLC_CHECK(fg_grp.seal() == SLC_OK);
        SLC_CHECK(hold_grp.wait_sync() == SLC_OK);
        SLC_CHECK(bg_grp.wait_sync() == SLC_OK);
        SLC_CHECK(fg_grp.wait_sync() == SLC_OK);

        SLC_CHECK(exec_log.size() == static_cast<size_t>(num_slow + num_fast));
        if (test_p2_vs_p1) {
            if (num_fast <= 64) {
                /* 100 P2 + 64 P1: ALL 64 P1 must execute before any P2 (no batch preemption) */
                for (int i = 0; i < num_fast; ++i) {
                    SLC_CHECK(exec_log[static_cast<size_t>(i)].tag == 1);
                }
                for (int i = num_fast; i < num_slow + num_fast; ++i) {
                    SLC_CHECK(exec_log[static_cast<size_t>(i)].tag == 0);
                }
            } else {
                /* 100 P2 + 65 P1 (S-7): 64 P1 execute, then 65th pop (idx 64) promotes exactly 1
                 * OLDEST P2 (ordinal == 0), then 65th P1 executes (idx 65), then remaining 99 P2 (1..99). */
                for (int i = 0; i < 64; ++i) {
                    SLC_CHECK(exec_log[static_cast<size_t>(i)].tag == 1);
                    SLC_CHECK(exec_log[static_cast<size_t>(i)].ordinal == static_cast<uint32_t>(i));
                }
                SLC_CHECK(exec_log[64].tag == 0);
                SLC_CHECK(exec_log[64].ordinal == 0);
                SLC_CHECK(exec_log[65].tag == 1);
                SLC_CHECK(exec_log[65].ordinal == 64);
                for (int i = 66; i < num_slow + num_fast; ++i) {
                    SLC_CHECK(exec_log[static_cast<size_t>(i)].tag == 0);
                    SLC_CHECK(exec_log[static_cast<size_t>(i)].ordinal == static_cast<uint32_t>(i - 65));
                }
            }
        } else {
            /* Fast must be served within <= ratio + 1 (= 4) pops from the start and between bursts */
            int first_fast = -1;
            int slow_streak = 0;
            int max_slow_streak_while_fast_left = 0;
            int fast_remaining = num_fast;
            for (size_t i = 0; i < exec_log.size(); ++i) {
                if (exec_log[i].tag == 1) {
                    if (first_fast < 0) {
                        first_fast = static_cast<int>(i);
                    }
                    slow_streak = 0;
                    --fast_remaining;
                } else if (fast_remaining > 0) {
                    ++slow_streak;
                    if (slow_streak > max_slow_streak_while_fast_left) {
                        max_slow_streak_while_fast_left = slow_streak;
                    }
                }
            }
            SLC_CHECK(first_fast >= 0 && first_fast <= 3);
            SLC_CHECK(max_slow_streak_while_fast_left <= 1);
        }

        SLC_CHECK(hold_grp.close() == SLC_OK);
        SLC_CHECK(bg_grp.close() == SLC_OK);
        SLC_CHECK(fg_grp.close() == SLC_OK);
        SLC_CHECK(eng.close(5000) == SLC_OK);
    };

    run_backlog_case(200, 10, false); /* 200 Slow + 10 Fast */
    run_backlog_case(100, 64, false); /* 100 Slow + 64 Fast */
    run_backlog_case(100, 64, true);  /* 100 P2 + 64 P1 */
    run_backlog_case(100, 65, true);  /* 100 P2 + 65 P1 (S-7 aging boundary) */

    std::printf("  [ok] test_priority_and_aging\n");
}

void test_min_ordinal_error_and_suffix_pruning() {
    sluice::EngineOptions opts;
    opts.compute_threads(1);
    sluice::Engine eng;
    SLC_CHECK(sluice::Engine::create(opts, eng) == SLC_OK);

    /* 1. report_error + external request_cancel isolation */
    {
        sluice::TaskGroup hold;
        SLC_CHECK(sluice::TaskGroup::create(eng, SLC_LANE_FAST, 0, hold) == SLC_OK);
        std::atomic<bool> go{false};
        SLC_CHECK(hold.submit(0, SLC_PRIO_P0_EGRESS, [&]() {
            while (!go.load(std::memory_order_acquire)) {
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
        }) == SLC_OK);

        sluice::TaskGroup grp;
        SLC_CHECK(sluice::TaskGroup::create(eng, SLC_LANE_FAST, 0, grp) == SLC_OK);

        std::atomic<int> ran_mask{0};
        SLC_CHECK(grp.submit(0, SLC_PRIO_P1_COMPUTE, [&]() {
            ran_mask.fetch_or(1 << 0, std::memory_order_relaxed);
        }) == SLC_OK);
        SLC_CHECK(grp.submit(1, SLC_PRIO_P1_COMPUTE, [&]() {
            ran_mask.fetch_or(1 << 1, std::memory_order_relaxed);
            SLC_CHECK(grp.report_error(1, SLC_ERR_TIMEOUT) == SLC_OK);
            SLC_CHECK(grp.report_error(3, SLC_ERR_OVER_BUDGET) == SLC_OK);
        }) == SLC_OK);
        SLC_CHECK(grp.submit(2, SLC_PRIO_P1_COMPUTE, [&]() {
            ran_mask.fetch_or(1 << 2, std::memory_order_relaxed);
        }) == SLC_OK);
        SLC_CHECK(grp.submit(3, SLC_PRIO_P1_COMPUTE, [&]() {
            ran_mask.fetch_or(1 << 3, std::memory_order_relaxed);
        }) == SLC_OK);

        go.store(true, std::memory_order_release);
        SLC_CHECK(hold.seal() == SLC_OK);
        SLC_CHECK(hold.wait_sync() == SLC_OK);
        SLC_CHECK(hold.close() == SLC_OK);

        /* External CANCELLED must NOT overwrite MinOrdinalError */
        SLC_CHECK(grp.seal() == SLC_OK);
        SLC_CHECK(grp.wait_sync() == SLC_OK);
        SLC_CHECK(grp.request_cancel(0, SLC_ERR_CANCELLED) == SLC_OK);

        uint32_t err_ord = 999;
        slc_err_t err_code = SLC_OK;
        SLC_CHECK(grp.min_error(&err_ord, &err_code) == SLC_OK);
        SLC_CHECK(err_ord == 1);
        SLC_CHECK(err_code == SLC_ERR_TIMEOUT);
        SLC_CHECK((ran_mask.load() & 0x3) == 0x3);
        SLC_CHECK((ran_mask.load() & (1 << 2)) == 0);
        SLC_CHECK((ran_mask.load() & (1 << 3)) == 0);
        SLC_CHECK(grp.close() == SLC_OK);
    }

    /* 2. request_cancel closed-interval pruning & term_ord min tracking (F-08) */
    {
        sluice::TaskGroup grp;
        SLC_CHECK(sluice::TaskGroup::create(eng, SLC_LANE_FAST, 0, grp) == SLC_OK);
        SLC_CHECK(grp.report_error(0, SLC_ERR_CANCELLED) == SLC_ERR_INVALID_ARG);
        SLC_CHECK(grp.request_cancel(10, SLC_ERR_CANCELLED) == SLC_OK);
        SLC_CHECK(grp.request_cancel(2, SLC_ERR_OVER_BUDGET) == SLC_OK);

        std::atomic<int> ord2_ran{0};
        SLC_CHECK(grp.submit(2, SLC_PRIO_P1_COMPUTE, [&]() { ord2_ran.store(1); }) == SLC_ERR_CANCELLED);
        SLC_CHECK(grp.seal() == SLC_OK);
        SLC_CHECK(grp.wait_sync() == SLC_OK);
        uint32_t ord = 99;
        slc_err_t err = SLC_OK;
        SLC_CHECK(grp.min_error(&ord, &err) == SLC_OK);
        SLC_CHECK(ord == 2 && err == SLC_ERR_CANCELLED);
        SLC_CHECK(ord2_ran.load() == 0);
        SLC_CHECK(grp.close() == SLC_OK);
    }

    /* 3. wait_sync poll_or_null returning < 0 prunes [0, inf) including ordinal 0 without polluting MinOrdinalError */
    {
        sluice::TaskGroup hold;
        SLC_CHECK(sluice::TaskGroup::create(eng, SLC_LANE_FAST, 0, hold) == SLC_OK);
        std::atomic<bool> go{false};
        SLC_CHECK(hold.submit(0, SLC_PRIO_P0_EGRESS, [&]() {
            while (!go.load(std::memory_order_acquire)) {
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
        }) == SLC_OK);

        sluice::TaskGroup grp;
        SLC_CHECK(sluice::TaskGroup::create(eng, SLC_LANE_FAST, 0, grp) == SLC_OK);
        std::atomic<int> ord0_ran{0};
        SLC_CHECK(grp.submit(0, SLC_PRIO_P1_COMPUTE, [&]() { ord0_ran.store(1); }) == SLC_OK);

        struct PollCtx {
            std::atomic<int> calls{0};
            std::atomic<bool>* go_flag;
        } pctx{0, &go};

        auto poll_fn = [](void* raw) -> slc_err_t {
            auto* pc = static_cast<PollCtx*>(raw);
            if (pc->calls.fetch_add(1, std::memory_order_relaxed) == 0) {
                return SLC_ERR_INTERNAL;
            }
            pc->go_flag->store(true, std::memory_order_release);
            return SLC_OK;
        };

        SLC_CHECK(grp.seal() == SLC_OK);
        SLC_CHECK(grp.wait_sync(poll_fn, &pctx) == SLC_OK);
        SLC_CHECK(ord0_ran.load() == 0);

        uint32_t ord = 99;
        slc_err_t err = SLC_OK;
        SLC_CHECK(grp.min_error(&ord, &err) == SLC_OK);
        SLC_CHECK(ord == 0 && err == SLC_ERR_INTERNAL);

        go.store(true, std::memory_order_release);
        SLC_CHECK(hold.seal() == SLC_OK);
        SLC_CHECK(hold.wait_sync() == SLC_OK);
        SLC_CHECK(hold.close() == SLC_OK);
        SLC_CHECK(grp.close() == SLC_OK);
    }

    SLC_CHECK(eng.close(5000) == SLC_OK);
    std::printf("  [ok] test_min_ordinal_error_and_suffix_pruning\n");
}

void test_soft_deadline_and_quiesce_race() {
    sluice::EngineOptions opts;
    opts.compute_threads(1);
    sluice::Engine eng;
    SLC_CHECK(sluice::Engine::create(opts, eng) == SLC_OK);

    /* 1. Normal soft deadline */
    {
        sluice::TaskGroup grp;
        SLC_CHECK(sluice::TaskGroup::create(eng, SLC_LANE_FAST, 20, grp) == SLC_OK);

        std::atomic<int> second_ran{0};
        SLC_CHECK(grp.submit(0, SLC_PRIO_P1_COMPUTE, []() {
            std::this_thread::sleep_for(std::chrono::milliseconds(45));
        }) == SLC_OK);
        SLC_CHECK(grp.submit(1, SLC_PRIO_P1_COMPUTE, [&]() {
            second_ran.store(1, std::memory_order_release);
        }) == SLC_OK);

        SLC_CHECK(grp.seal() == SLC_OK);
        SLC_CHECK(grp.wait_sync() == SLC_OK);

        uint32_t err_ord = 999;
        slc_err_t err_code = SLC_OK;
        SLC_CHECK(grp.min_error(&err_ord, &err_code) == SLC_OK);
        SLC_CHECK(err_ord == 0);
        SLC_CHECK(err_code == SLC_ERR_TIMEOUT);
        SLC_CHECK(second_ran.load(std::memory_order_acquire) == 0);
        SLC_CHECK(grp.close() == SLC_OK);
    }

    /* 1b. Submit after soft deadline expired returns SLC_ERR_TIMEOUT (F-08) */
    {
        sluice::TaskGroup grp;
        SLC_CHECK(sluice::TaskGroup::create(eng, SLC_LANE_FAST, 5, grp) == SLC_OK);
        std::this_thread::sleep_for(std::chrono::milliseconds(15));
        SLC_CHECK(grp.submit(0, SLC_PRIO_P1_COMPUTE, []() {}) == SLC_ERR_TIMEOUT);
        SLC_CHECK(grp.seal() == SLC_OK);
        SLC_CHECK(grp.wait_sync() == SLC_OK);
        SLC_CHECK(grp.close() == SLC_OK);
    }

    /* 2. Saturating soft_deadline_ms = UINT64_MAX must NOT wrap and immediately timeout */
    {
        sluice::TaskGroup grp;
        SLC_CHECK(sluice::TaskGroup::create(eng, SLC_LANE_FAST, UINT64_MAX, grp) == SLC_OK);
        std::atomic<int> ran{0};
        SLC_CHECK(grp.submit(0, SLC_PRIO_P1_COMPUTE, [&]() { ran.store(1); }) == SLC_OK);
        SLC_CHECK(grp.seal() == SLC_OK);
        SLC_CHECK(grp.wait_sync() == SLC_OK);
        SLC_CHECK(ran.load() == 1);
        uint32_t ord = 99;
        slc_err_t err = SLC_ERR_INTERNAL;
        SLC_CHECK(grp.min_error(&ord, &err) == SLC_OK);
        SLC_CHECK(err == SLC_OK);
        SLC_CHECK(grp.close() == SLC_OK);
    }

#if defined(SLUICE_ENABLE_TEST_HOOKS)
    /* 2b. R3-08 / M4: Single-task deterministic D-1 -> D transition observed via min_error() (clock-free).
     *     With only 1 task (already started before seal), only wait_sync reads the clock after cur_calls:
     *     - Fixed wait_sync reads clock once per loop: call +1 sees D-1 -> enters wait_until_ms(D) ->
     *       call +2 sees D -> records SLC_ERR_TIMEOUT -> observer sees min_error() == TIMEOUT -> releases task0.
     *     - Unfixed double-read wait_sync would read D-1 then D in iteration 1 -> skips wait_until_ms ->
     *       blocks in wait(mu_) with NO timeout recorded -> watchdog releases task0 and test FAILS. */
    {
#if defined(_WIN32)
        LARGE_INTEGER freq{};
        LARGE_INTEGER counter{};
        ::QueryPerformanceFrequency(&freq);
        ::QueryPerformanceCounter(&counter);
        const uint64_t f = (freq.QuadPart > 0) ? static_cast<uint64_t>(freq.QuadPart) : UINT64_C(1);
        const uint64_t qpc = (counter.QuadPart > 0) ? static_cast<uint64_t>(counter.QuadPart) : 0u;
        const uint64_t real_now =
            (qpc / f) * UINT64_C(1000) + ((qpc % f) * UINT64_C(1000)) / f;
#else
        struct timespec ts{};
#if defined(__APPLE__)
        ::clock_gettime(CLOCK_UPTIME_RAW, &ts);
#else
        ::clock_gettime(CLOCK_MONOTONIC, &ts);
#endif
        const uint64_t real_now = static_cast<uint64_t>(ts.tv_sec) * 1000u +
                                  static_cast<uint64_t>(ts.tv_nsec) / 1000000u;
#endif
        const uint64_t deadline = real_now + 50u;

        g_mock_clock.calls.store(0, std::memory_order_release);
        g_mock_clock.fixed_now.store(real_now, std::memory_order_release);
        g_mock_clock.after_call_now.store(deadline, std::memory_order_release);
        g_mock_clock.switch_on_call.store(0, std::memory_order_release);
        g_mock_clock.active.store(true, std::memory_order_release);

        sluice::TaskGroup grp;
        SLC_CHECK(sluice::TaskGroup::create(eng, SLC_LANE_FAST, 50u, grp) == SLC_OK);

        /* Advance mock clock to D-1 before submitting & starting the single task 0 */
        g_mock_clock.fixed_now.store(deadline - 1u, std::memory_order_release);
        std::atomic<bool> task0_started{false};
        std::atomic<bool> release_task0{false};
        SLC_CHECK(grp.submit(0, SLC_PRIO_P1_COMPUTE, [&]() {
            task0_started.store(true, std::memory_order_release);
            while (!release_task0.load(std::memory_order_acquire)) {
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
        }) == SLC_OK);

        while (!task0_started.load(std::memory_order_acquire)) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }

        const uint64_t cur_calls = g_mock_clock.calls.load(std::memory_order_acquire);
        g_mock_clock.switch_on_call.store(cur_calls + 2u, std::memory_order_release);

        SLC_CHECK(grp.seal() == SLC_OK);

        std::atomic<bool> observed_timeout_before_release{false};
        std::thread releaser([&]() {
            const auto start = std::chrono::steady_clock::now();
            while (std::chrono::steady_clock::now() - start < std::chrono::milliseconds(2000)) {
                uint32_t obs_ord = 99;
                slc_err_t obs_err = SLC_OK;
                if (grp.min_error(&obs_ord, &obs_err) == SLC_OK && obs_err == SLC_ERR_TIMEOUT) {
                    observed_timeout_before_release.store(true, std::memory_order_release);
                    break;
                }
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
            release_task0.store(true, std::memory_order_release);
        });

        SLC_CHECK(grp.wait_sync() == SLC_OK);
        releaser.join();
        g_mock_clock.active.store(false, std::memory_order_release);

        SLC_CHECK(observed_timeout_before_release.load(std::memory_order_acquire));
        uint32_t ord = 99;
        slc_err_t err = SLC_OK;
        SLC_CHECK(grp.min_error(&ord, &err) == SLC_OK);
        SLC_CHECK(err == SLC_ERR_TIMEOUT);
        SLC_CHECK(ord == 0);
        SLC_CHECK(grp.close() == SLC_OK);
    }
#endif

    SLC_CHECK(eng.close(5000) == SLC_OK);

    /* 3. wait_sync -> group_destroy -> slc_engine_destroy(eng, 0) must never spuriously return SLC_ERR_BUSY */
    for (int iter = 0; iter < 50; ++iter) {
        sluice::Engine e;
        SLC_CHECK(sluice::Engine::create(opts, e) == SLC_OK);
        sluice::TaskGroup g;
        SLC_CHECK(sluice::TaskGroup::create(e, SLC_LANE_FAST, 0, g) == SLC_OK);
        SLC_CHECK(g.submit(0, SLC_PRIO_P1_COMPUTE, []() {}) == SLC_OK);
        SLC_CHECK(g.seal() == SLC_OK);
        SLC_CHECK(g.wait_sync() == SLC_OK);
        SLC_CHECK(g.close() == SLC_OK);
        SLC_CHECK(e.close(0) == SLC_OK);
    }

    std::printf("  [ok] test_soft_deadline_and_quiesce_race\n");
}

#if !defined(_WIN32)
void write_text(const std::filesystem::path& p, const std::string& content) {
    std::filesystem::create_directories(p.parent_path());
    std::ofstream ofs(p);
    ofs << content;
}
#endif

void test_cgroup_mock_topology() {
#if defined(_WIN32)
    auto r_default = sluice::core::detect_concurrency(nullptr, nullptr, 0);
    SLC_CHECK(r_default.affinity_cpus >= 1u);
    SLC_CHECK(r_default.effective_cpus >= 1u);
    auto r_override = sluice::core::detect_concurrency(nullptr, nullptr, 4);
    SLC_CHECK(r_override.affinity_cpus == 4u);
    SLC_CHECK(r_override.effective_cpus >= 1u && r_override.effective_cpus <= 4u);
    std::printf("  [ok] win32 default & explicit override topology smoke\n");
#else
    namespace fs = std::filesystem;
    char tmpl[] = "/tmp/sluice_cg_test_XXXXXX";
    char* tmp_dir = ::mkdtemp(tmpl);
    SLC_CHECK(tmp_dir != nullptr);
    fs::path root(tmp_dir);

    /* Case 1: cgroup v2 ancestor chain min(parent=3, child=max) with affinity=16 => 3 */
    fs::path proc1 = root / "case1/proc";
    fs::path cg1 = root / "case1/cgroup";
    write_text(proc1 / "self/cgroup", "0::/kubepods/burstable/pod1/ctr1\n");
    write_text(cg1 / "cpu.max", "max 100000\n");
    write_text(cg1 / "kubepods/cpu.max", "600000 100000\n");
    write_text(cg1 / "kubepods/burstable/cpu.max", "300000 100000\n");
    write_text(cg1 / "kubepods/burstable/pod1/cpu.max", "max 100000\n");
    write_text(cg1 / "kubepods/burstable/pod1/ctr1/cpu.max", "max 100000\n");

    auto r1 = sluice::core::detect_concurrency(proc1.c_str(), cg1.c_str(), 16);
    SLC_CHECK(r1.cgroup_limited);
    SLC_CHECK(r1.cgroup_quota_cpus == 3);
    SLC_CHECK(r1.effective_cpus == 3);

    /* Case 2: affinity=2 < cgroup_quota=3 => effective=2 */
    auto r2 = sluice::core::detect_concurrency(proc1.c_str(), cg1.c_str(), 2);
    SLC_CHECK(r2.cgroup_limited);
    SLC_CHECK(r2.effective_cpus == 2);

    /* Case 3: cgroup v1 fallback + fractional ceil (150000/100000 => 2) */
    fs::path proc3 = root / "case3/proc";
    fs::path cg3 = root / "case3/cgroup";
    write_text(proc3 / "self/cgroup", "4:cpu,cpuacct:/docker/c123\n");
    write_text(cg3 / "cpu,cpuacct/docker/c123/cpu.cfs_quota_us", "150000\n");
    write_text(cg3 / "cpu,cpuacct/docker/c123/cpu.cfs_period_us", "100000\n");
    auto r3 = sluice::core::detect_concurrency(proc3.c_str(), cg3.c_str(), 32);
    SLC_CHECK(r3.cgroup_limited);
    SLC_CHECK(r3.cgroup_quota_cpus == 2);
    SLC_CHECK(r3.effective_cpus == 2);

    /* Case 4: cgroup v2 fractional ceil (150000/100000 => 2, 50000/100000 => 1) */
    fs::path proc4 = root / "case4/proc";
    fs::path cg4 = root / "case4/cgroup";
    write_text(proc4 / "self/cgroup", "0::/pod\n");
    write_text(cg4 / "pod/cpu.max", "150000 100000\n");
    auto r4 = sluice::core::detect_concurrency(proc4.c_str(), cg4.c_str(), 8);
    SLC_CHECK(r4.cgroup_limited && r4.cgroup_quota_cpus == 2 && r4.effective_cpus == 2);

    write_text(cg4 / "pod/cpu.max", "50000 100000\n");
    auto r4b = sluice::core::detect_concurrency(proc4.c_str(), cg4.c_str(), 8);
    SLC_CHECK(r4b.cgroup_limited && r4b.cgroup_quota_cpus == 1 && r4b.effective_cpus == 1);

    /* Case 5: invalid negative / trailing garbage ignored; huge quota clamped to UINT32_MAX */
    write_text(cg4 / "pod/cpu.max", "-100000 100000\n");
    auto r5a = sluice::core::detect_concurrency(proc4.c_str(), cg4.c_str(), 8);
    SLC_CHECK(!r5a.cgroup_limited && r5a.effective_cpus == 8);

    write_text(cg4 / "pod/cpu.max", "300000abc 100000\n");
    auto r5b = sluice::core::detect_concurrency(proc4.c_str(), cg4.c_str(), 8);
    SLC_CHECK(!r5b.cgroup_limited && r5b.effective_cpus == 8);

    write_text(cg4 / "pod/cpu.max", "18446744073709551615 1\n");
    auto r5c = sluice::core::detect_concurrency(proc4.c_str(), cg4.c_str(), 8);
    SLC_CHECK(r5c.cgroup_limited && r5c.cgroup_quota_cpus == UINT32_MAX && r5c.effective_cpus == 8);

    std::error_code ec;
    fs::remove_all(root, ec);
    std::printf("  [ok] test_cgroup_mock_topology\n");
#endif
}

void test_fork_generation_guard() {
#if defined(_WIN32)
    std::printf("  [skip] test_fork_generation_guard (no POSIX fork on Win32)\n");
    return;
#else
#if defined(SLC_TEST_HAS_TSAN)
    constexpr bool skip_live_fork = true;
#else
    constexpr bool skip_live_fork = false;
#endif

    if (!skip_live_fork) {
        sluice::EngineOptions opts;
        opts.compute_threads(2);
        sluice::Engine parent_eng;
        SLC_CHECK(sluice::Engine::create(opts, parent_eng) == SLC_OK);

        sluice::TaskGroup parent_grp;
        SLC_CHECK(sluice::TaskGroup::create(parent_eng, SLC_LANE_FAST, 0, parent_grp) == SLC_OK);

        pid_t pid = ::fork();
        SLC_CHECK(pid >= 0);
        if (pid == 0) {
            /* Child: inherited engine and group MUST be poisoned (never deadlock or self-destroy) */
            if (parent_eng.post(SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST, []() {}) != SLC_ERR_FORK_POISONED) {
                ::_exit(11);
            }
            if (parent_eng.request_close() != SLC_ERR_FORK_POISONED) {
                ::_exit(12);
            }
            if (parent_eng.close(100) != SLC_ERR_FORK_POISONED) {
                ::_exit(13);
            }
            uint32_t dummy_ord = 0;
            slc_err_t dummy_err = SLC_OK;
            if (parent_grp.min_error(&dummy_ord, &dummy_err) != SLC_ERR_FORK_POISONED) {
                ::_exit(17);
            }
            if (parent_grp.close() != SLC_ERR_FORK_POISONED) {
                ::_exit(18);
            }
            (void)parent_eng.release();

            /* Child: fresh Engine created AFTER fork MUST succeed */
            sluice::Engine child_eng;
            if (sluice::Engine::create(opts, child_eng) != SLC_OK) {
                ::_exit(14);
            }
            std::atomic<int> child_ran{0};
            if (child_eng.post(SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST, [&child_ran]() {
                    child_ran.store(1, std::memory_order_release);
                }) != SLC_OK) {
                ::_exit(15);
            }
            if (child_eng.close(5000) != SLC_OK || child_ran.load() != 1) {
                ::_exit(16);
            }
            ::_exit(0);
        }

        int status = 0;
        SLC_CHECK(::waitpid(pid, &status, 0) == pid);
        SLC_CHECK(WIFEXITED(status) && WEXITSTATUS(status) == 0);

        /* Parent's engine & group still work cleanly */
        SLC_CHECK(parent_grp.seal() == SLC_OK);
        SLC_CHECK(parent_grp.wait_sync() == SLC_OK);
        SLC_CHECK(parent_grp.close() == SLC_OK);
        std::atomic<int> parent_ran{0};
        SLC_CHECK(parent_eng.post(SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST, [&parent_ran]() {
            parent_ran.store(1, std::memory_order_release);
        }) == SLC_OK);
        SLC_CHECK(parent_eng.close(5000) == SLC_OK);
        SLC_CHECK(parent_ran.load() == 1);

        /* M5: fork() inside a worker callback, child returns from callback -> worker_loop exits cleanly */
        {
            sluice::Engine wfork_eng;
            SLC_CHECK(sluice::Engine::create(opts, wfork_eng) == SLC_OK);
            sluice::TaskGroup wfork_grp;
            SLC_CHECK(sluice::TaskGroup::create(wfork_eng, SLC_LANE_FAST, 0, wfork_grp) == SLC_OK);
            std::atomic<pid_t> child_pid{-1};
            std::atomic<int> second_task_ran{0};
            auto task0 = [&]() {
                pid_t p = ::fork();
                if (p == 0) {
                    /* Intentionally RETURN from worker callback in child instead of calling _exit():
                     * worker_loop must detect fork generation mismatch and exit without touching locks. */
#if defined(SLC_TEST_HAS_ASAN)
                    /* Under LSan, exiting the child's sole thread via glibc exit() checks parent's
                     * intentionally non-destroyed Engine/Group allocations as leaks. Use a TSD
                     * destructor to _exit(0) AFTER worker_loop and PlatformThread::trampoline return. */
                    pthread_key_t child_exit_key{};
                    if (::pthread_key_create(&child_exit_key, [](void*) { ::_exit(0); }) == 0) {
                        ::pthread_setspecific(child_exit_key, reinterpret_cast<void*>(1));
                    }
#endif
                    return;
                }
                child_pid.store(p, std::memory_order_release);
            };
            SLC_CHECK(wfork_grp.submit(0, SLC_PRIO_P1_COMPUTE, task0) == SLC_OK);
            SLC_CHECK(wfork_grp.submit(1, SLC_PRIO_P1_COMPUTE, [&]() {
                second_task_ran.store(1, std::memory_order_release);
            }) == SLC_OK);
            SLC_CHECK(wfork_grp.seal() == SLC_OK);
            SLC_CHECK(wfork_grp.wait_sync() == SLC_OK);
            const pid_t cpid = child_pid.load(std::memory_order_acquire);
            SLC_CHECK(cpid > 0);
            int cstatus = 0;
            SLC_CHECK(::waitpid(cpid, &cstatus, 0) == cpid);
            SLC_CHECK(WIFEXITED(cstatus) && WEXITSTATUS(cstatus) == 0);
            SLC_CHECK(second_task_ran.load(std::memory_order_acquire) == 1);
            SLC_CHECK(wfork_grp.close() == SLC_OK);
            SLC_CHECK(wfork_eng.close(5000) == SLC_OK);
        }

        /* R3-06: fork() inside on_task_leave; child returns from on_task_leave -> MUST NOT run destroy_ctx */
        {
            struct LeaveForkCtx {
                std::atomic<pid_t> child_pid{-1};
                std::atomic<int> in_forked_child{0};
                std::atomic<int> parent_destroyed{0};
            } lf_ctx;

            slc_slot_workspace_ops_t lf_ops = {};
            SLC_CHECK(slc_slot_workspace_ops_init(&lf_ops, sizeof(lf_ops)) == SLC_OK);
            lf_ops.type_tag = kScratchTag;
            lf_ops.workspace_bytes = sizeof(ScratchPad);
            lf_ops.user_ctx = &lf_ctx;
            lf_ops.init = [](uint32_t, void*, void** out_ws) -> slc_err_t {
                auto* pad = new ScratchPad{};
                pad->magic = kScratchTag;
                *out_ws = pad;
                return SLC_OK;
            };
            lf_ops.destroy = [](uint32_t, void*, void* ws) {
                delete static_cast<ScratchPad*>(ws);
            };
            lf_ops.on_task_leave = [](uint32_t, void* u, void*) {
                auto* ctx = static_cast<LeaveForkCtx*>(u);
                pid_t p = ::fork();
                if (p == 0) {
                    ctx->in_forked_child.store(1, std::memory_order_release);
                    pthread_key_t child_exit_key{};
                    if (::pthread_key_create(&child_exit_key, [](void*) { ::_exit(0); }) == 0) {
                        ::pthread_setspecific(child_exit_key, reinterpret_cast<void*>(1));
                    }
                    return;
                }
                ctx->child_pid.store(p, std::memory_order_release);
            };

            sluice::Engine lf_eng;
            sluice::EngineOptions lf_opts;
            lf_opts.compute_threads(1).workspace_ops(&lf_ops);
            SLC_CHECK(sluice::Engine::create(lf_opts, lf_eng) == SLC_OK);

            auto work_fn = [](uint32_t, void*, void*) noexcept {};
            auto destroy_fn = [](void* raw) noexcept {
                auto* ctx = static_cast<LeaveForkCtx*>(raw);
                if (ctx->in_forked_child.load(std::memory_order_acquire) != 0) {
                    ::_exit(99);
                }
                ctx->parent_destroyed.fetch_add(1, std::memory_order_release);
            };
            SLC_CHECK(lf_eng.post(SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST, work_fn, &lf_ctx, destroy_fn) == SLC_OK);
            SLC_CHECK(lf_eng.close(5000) == SLC_OK);

            const pid_t cpid = lf_ctx.child_pid.load(std::memory_order_acquire);
            SLC_CHECK(cpid > 0);
            int cstatus = 0;
            SLC_CHECK(::waitpid(cpid, &cstatus, 0) == cpid);
            SLC_CHECK(WIFEXITED(cstatus) && WEXITSTATUS(cstatus) == 0);
            SLC_CHECK(lf_ctx.parent_destroyed.load(std::memory_order_acquire) == 1);
        }
    } else {
        {
            sluice::EngineOptions opts;
            opts.compute_threads(1);
            sluice::Engine pre_eng;
            SLC_CHECK(sluice::Engine::create(opts, pre_eng) == SLC_OK);
            SLC_CHECK(pre_eng.close(5000) == SLC_OK);
        }
        pid_t pid = ::fork();
        SLC_CHECK(pid >= 0);
        if (pid == 0) {
            sluice::EngineOptions opts;
            opts.compute_threads(1);
            sluice::Engine child_eng;
            if (sluice::Engine::create(opts, child_eng) != SLC_OK) {
                ::_exit(21);
            }
            if (child_eng.close(5000) != SLC_OK) {
                ::_exit(22);
            }
            ::_exit(0);
        }
        int status = 0;
        SLC_CHECK(::waitpid(pid, &status, 0) == pid);
        SLC_CHECK(WIFEXITED(status) && WEXITSTATUS(status) == 0);
    }

    std::printf("  [ok] test_fork_generation_guard\n");
#endif
}

void test_concurrent_stress_chaos() {
    sluice::EngineOptions opts;
    opts.compute_threads(4).fast_slow_weight_ratio(3).aging_threshold_seq(16);
    sluice::Engine eng;
    SLC_CHECK(sluice::Engine::create(opts, eng) == SLC_OK);

    std::atomic<uint64_t> total_ran{0};
    std::vector<std::thread> producers;
    for (int t = 0; t < 4; ++t) {
        producers.emplace_back([&, t]() {
            for (int iter = 0; iter < 25; ++iter) {
                sluice::TaskGroup grp;
                slc_lane_class_t lane = ((iter + t) % 2 == 0) ? SLC_LANE_FAST : SLC_LANE_SLOW;
                if (sluice::TaskGroup::create(eng, lane, 0, grp) != SLC_OK) {
                    continue;
                }
                for (uint32_t ord = 0; ord < 8; ++ord) {
                    slc_priority_t prio = (ord % 3 == 0)
                        ? SLC_PRIO_P0_EGRESS
                        : ((ord % 3 == 1) ? SLC_PRIO_P1_COMPUTE : SLC_PRIO_P2_INGRESS);
                    slc_err_t rc = grp.submit(ord, prio, [&, ord]() {
                        total_ran.fetch_add(1, std::memory_order_relaxed);
                        if (ord == 4 && (iter % 5 == 0)) {
                            (void)grp.report_error(ord, SLC_ERR_OVER_BUDGET);
                        }
                    });
                    if (rc != SLC_OK) {
                        break;
                    }
                }
                if (iter % 7 == 0) {
                    (void)grp.request_cancel(6, SLC_ERR_CANCELLED);
                }
                SLC_CHECK(grp.seal() == SLC_OK);
                SLC_CHECK(grp.wait_sync() == SLC_OK);
                SLC_CHECK(grp.close() == SLC_OK);

                SLC_CHECK(eng.post(SLC_PRIO_P1_COMPUTE, lane, [&]() {
                    total_ran.fetch_add(1, std::memory_order_relaxed);
                }) == SLC_OK);
            }
        });
    }

    for (auto& th : producers) {
        th.join();
    }

    SLC_CHECK(total_ran.load() > 0);
    SLC_CHECK(eng.close(5000) == SLC_OK);
    std::printf("  [ok] test_concurrent_stress_chaos\n");
}

} // namespace

int main() {
    std::printf("Running test_week1_core...\n");
    test_worker_counts_and_group_edges();
    test_self_destroy_and_close_idempotency();
    test_cross_engine_nesting();
    test_worker_slot_borrow_and_rollback();
    test_priority_and_aging();
    test_min_ordinal_error_and_suffix_pruning();
    test_soft_deadline_and_quiesce_race();
    test_cgroup_mock_topology();
    test_fork_generation_guard();
    test_concurrent_stress_chaos();
    std::printf("test_week1_core passed\n");
    return 0;
}
