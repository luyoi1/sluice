#include <sluice/asio.hpp>

#include <asio/as_tuple.hpp>
#include <asio/awaitable.hpp>
#include <asio/bind_executor.hpp>
#include <asio/cancel_after.hpp>
#include <asio/co_spawn.hpp>
#include <asio/post.hpp>
#include <asio/steady_timer.hpp>
#include <asio/use_awaitable.hpp>
#include <asio/use_future.hpp>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <type_traits>

#if defined(__SANITIZE_ADDRESS__)
#  define SLC_ASIO_TEST_HAS_ASAN 1
#elif defined(__has_feature)
#  if __has_feature(address_sanitizer)
#    define SLC_ASIO_TEST_HAS_ASAN 1
#  endif
#endif

#if defined(SLC_ASIO_TEST_HAS_ASAN)
#  include <sanitizer/asan_interface.h>
#endif

#define SLC_CHECK(cond)                                                          \
    do {                                                                         \
        if (!(cond)) {                                                           \
            std::fprintf(stderr, "CHECK FAILED at %s:%d: %s\n", __FILE__,        \
                         __LINE__, #cond);                                       \
            std::abort();                                                        \
        }                                                                        \
    } while (0)

static_assert(asio::execution::is_executor<sluice::asio::executor>::value,
              "sluice::asio::executor must satisfy Asio execution::is_executor");
static_assert(std::is_convertible_v<sluice::asio::executor, asio::any_io_executor>,
              "sluice::asio::executor must convert to asio::any_io_executor");

/* Week 1 dummy-handle destroy stubs so -UNDEBUG RAII destructor assertions pass cleanly */
extern "C" slc_err_t slc_gate_destroy(slc_gate_t gate) {
    return gate == nullptr ? SLC_ERR_INVALID_ARG : SLC_OK;
}

extern "C" slc_err_t slc_lane_destroy(slc_lane_t lane) {
    return lane == nullptr ? SLC_ERR_INVALID_ARG : SLC_OK;
}

namespace {

struct AsioSlotPad {
    uint64_t magic;
    uint32_t data[4];
};

constexpr uint64_t kAsioSlotTag = 0x4153494F534C4F54ULL;

slc_err_t asio_ws_init(uint32_t, void*, void** out_ws) {
    auto* p = new AsioSlotPad{kAsioSlotTag, {1, 2, 3, 4}};
    *out_ws = p;
    return SLC_OK;
}

void asio_ws_destroy(uint32_t, void*, void* ws) {
    delete static_cast<AsioSlotPad*>(ws);
}

asio::awaitable<int> smoke_coro(sluice::Engine& eng,
                                sluice::asio::executor p1_ex,
                                sluice::asio::executor p0_ex,
                                std::atomic<int>* worker_hits) {
    SLC_CHECK(p1_ex.running_in_this_thread());
    worker_hits->fetch_add(1, std::memory_order_relaxed);

    /* Borrow WorkerSlot before co_await, capture pointer, and verify ASan catches cross-co_await escape */
    AsioSlotPad* escaped_pad = nullptr;
    SLC_CHECK(sluice::with_current_slot<AsioSlotPad>(
        eng, kAsioSlotTag, [&](uint32_t, AsioSlotPad& pad) noexcept {
            SLC_CHECK(pad.magic == kAsioSlotTag);
            escaped_pad = &pad;
        }) == SLC_OK);
    SLC_CHECK(escaped_pad != nullptr);

    /* Hop to P0_Egress executor and verify resumption stays on Sluice engine */
    co_await asio::post(p0_ex, asio::use_awaitable);
    SLC_CHECK(p0_ex.running_in_this_thread());
    worker_hits->fetch_add(1, std::memory_order_relaxed);

    /* Hop back to P1_Compute (single-worker engine guarantees same slot) */
    co_await asio::post(p1_ex, asio::use_awaitable);
    SLC_CHECK(p1_ex.running_in_this_thread());
#if defined(SLC_ASIO_TEST_HAS_ASAN)
    SLC_CHECK(__asan_address_is_poisoned(escaped_pad) != 0);
#endif
    worker_hits->fetch_add(1, std::memory_order_relaxed);

    /* Verify asio::cancel_after compiles & executes with async_acquire and async_with_permit */
    sluice::ByteGate dummy_gate(reinterpret_cast<slc_gate_t>(uintptr_t{0x1}));
    auto [acq_ec, acq_lease] = co_await sluice::asio::async_acquire(
        dummy_gate, nullptr, 0, SLC_LANE_FAST, 1024,
        asio::cancel_after(std::chrono::seconds(420), asio::use_awaitable));
    SLC_CHECK(acq_ec == SLC_ERR_INTERNAL);
    SLC_CHECK(!acq_lease);
    SLC_CHECK(p1_ex.running_in_this_thread());

    sluice::ResourceLane dummy_lane(reinterpret_cast<slc_lane_t>(uintptr_t{0x1}));
    auto [lane_ec, leaf_rc] = co_await sluice::asio::async_with_permit(
        dummy_lane, nullptr, 1, SLC_LANE_FAST,
        [](uint32_t, void*) noexcept -> slc_err_t { return SLC_OK; },
        asio::cancel_after(std::chrono::seconds(420), asio::use_awaitable));
    SLC_CHECK(lane_ec == SLC_ERR_INTERNAL);
    SLC_CHECK(leaf_rc == SLC_OK);
    SLC_CHECK(p1_ex.running_in_this_thread());

    co_return 42;
}

} // namespace

int main() {
    slc_slot_workspace_ops_t ws_ops{};
    SLC_CHECK(slc_slot_workspace_ops_init(&ws_ops, sizeof(ws_ops)) == SLC_OK);
    ws_ops.type_tag = kAsioSlotTag;
    ws_ops.workspace_bytes = sizeof(AsioSlotPad);
    ws_ops.init = asio_ws_init;
    ws_ops.destroy = asio_ws_destroy;

    sluice::EngineOptions opts;
    opts.compute_threads(1).workspace_ops(&ws_ops);
    sluice::Engine eng;
    SLC_CHECK(sluice::Engine::create(opts, eng) == SLC_OK);

    auto p1_ex = sluice::asio::make_executor(eng, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST);
    auto p0_ex = p1_ex.with(SLC_PRIO_P0_EGRESS, SLC_LANE_FAST);

    SLC_CHECK(asio::query(p1_ex, asio::execution::occupancy) == 1);
    SLC_CHECK(p1_ex != p0_ex);

    /* Verify generalized allocator_t<ProtoAllocator> and outstanding_work_t prefer/require */
    {
        std::allocator<int> custom_alloc;
        auto ex_alloc_req = asio::require(p1_ex, asio::execution::allocator(custom_alloc));
        auto ex_alloc_pref = asio::prefer(p1_ex, asio::execution::allocator(custom_alloc));
        auto ex_tracked = asio::prefer(p1_ex, asio::execution::outstanding_work.tracked);
        auto ex_untracked = asio::require(p1_ex, asio::execution::outstanding_work.untracked);
        auto wg = asio::make_work_guard(p1_ex);
        SLC_CHECK(ex_alloc_req == p1_ex);
        SLC_CHECK(ex_alloc_pref == p1_ex);
        SLC_CHECK(ex_tracked == p1_ex);
        SLC_CHECK(ex_untracked == p1_ex);
        wg.reset();
    }

    /* Verify cancel_after also works with asio::steady_timer on system executor */
    {
        asio::steady_timer timer(asio::system_executor{}, std::chrono::milliseconds(5));
        auto f_timer = timer.async_wait(
            asio::cancel_after(std::chrono::seconds(420), asio::use_future));
        f_timer.get();
    }

    std::atomic<int> hits{0};
    auto fut = asio::co_spawn(p1_ex, smoke_coro(eng, p1_ex, p0_ex, &hits), asio::use_future);
    int val = fut.get();
    SLC_CHECK(val == 42);
    SLC_CHECK(hits.load() == 3);

    SLC_CHECK(eng.close(5000) == SLC_OK);

    /* Verify use_future & co_spawn on a closed target engine observe asio::system_error(SLC_ERR_ENGINE_CLOSING) */
    {
        sluice::Engine closed_eng;
        SLC_CHECK(sluice::Engine::create(opts, closed_eng) == SLC_OK);
        auto closed_ex = sluice::asio::make_executor(closed_eng, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST);
        SLC_CHECK(closed_eng.request_close() == SLC_OK);

        sluice::ByteGate dummy_gate(reinterpret_cast<slc_gate_t>(uintptr_t{0x1}));
        bool sync_caught = false;
        try {
            (void)sluice::asio::async_acquire(
                dummy_gate, nullptr, 0, SLC_LANE_FAST, 64,
                asio::bind_executor(closed_ex, asio::use_future));
        } catch (const asio::system_error& e) {
            sync_caught = (e.code() == sluice::asio::make_error_code(SLC_ERR_ENGINE_CLOSING));
        }
        SLC_CHECK(sync_caught);

        asio::io_context runner_ioc;
        (void)asio::co_spawn(
            runner_ioc,
            [closed_ex]() -> asio::awaitable<void> {
                sluice::ByteGate gate_h(reinterpret_cast<slc_gate_t>(uintptr_t{0x1}));
                (void)co_await sluice::asio::async_acquire(
                    gate_h, nullptr, 0, SLC_LANE_FAST, 64,
                    asio::bind_executor(closed_ex, asio::use_awaitable));
            },
            asio::use_future);
        bool coro_caught = false;
        try {
            runner_ioc.run();
        } catch (const asio::system_error& e) {
            coro_caught = (e.code() == sluice::asio::make_error_code(SLC_ERR_ENGINE_CLOSING));
        }
        SLC_CHECK(coro_caught);
        SLC_CHECK(closed_eng.close(0) == SLC_OK);
    }

    std::printf("test_asio_executor_smoke passed\n");
    return 0;
}
