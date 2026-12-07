#include <sluice/asio.hpp>

#include <asio/as_tuple.hpp>
#include <asio/awaitable.hpp>
#include <asio/bind_executor.hpp>
#include <asio/cancel_after.hpp>
#include <asio/co_spawn.hpp>
#include <asio/strand.hpp>
#include <asio/use_awaitable.hpp>
#include <asio/use_future.hpp>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <vector>

#define SLC_CHECK(cond)                                                          \
    do {                                                                         \
        if (!(cond)) {                                                           \
            std::fprintf(stderr, "CHECK FAILED at %s:%d: %s\n", __FILE__,        \
                         __LINE__, #cond);                                       \
            std::abort();                                                        \
        }                                                                        \
    } while (0)

namespace {

struct SlotScratch {
    uint64_t magic;
    uint32_t counter;
};

constexpr uint64_t kSlotMagic = 0x534C554943454C30ULL;

slc_err_t slot_init(uint32_t, void*, void** out_ws) {
    *out_ws = new SlotScratch{kSlotMagic, 0u};
    return SLC_OK;
}

void slot_destroy(uint32_t, void*, void* ws) {
    delete static_cast<SlotScratch*>(ws);
}

struct PageArtifact {
    uint32_t ord = 0;
    uint32_t val = 0;
};

asio::awaitable<slc_err_t> process_page_coro(
    sluice::Engine& eng,
    sluice::asio::executor p1_ex,
    sluice::ResourceLane& parser_lane,
    sluice::OrderedCommitter& committer,
    uint32_t ord,
    sluice::LeaseGuard page_lease) {
    using asio::as_tuple;
    using asio::use_awaitable;

    uint32_t extracted = 0;
    auto [lane_ec, leaf_rc] = co_await sluice::asio::async_with_permit(
        parser_lane, nullptr, ord, SLC_LANE_FAST,
        [ord, &extracted](uint32_t /*permit_id*/, void* permit_ctx) noexcept -> slc_err_t {
            auto* lane_tag = static_cast<uint32_t*>(permit_ctx);
            extracted = (ord + 1u) * 10u + (*lane_tag & 0u);
            return SLC_OK;
        },
        as_tuple(use_awaitable));
    if (lane_ec != SLC_OK) {
        co_return lane_ec;
    }
    if (leaf_rc != SLC_OK) {
        co_return leaf_rc;
    }
    SLC_CHECK(p1_ex.running_in_this_thread());

    uint32_t rendered = 0;
    SLC_CHECK(sluice::with_current_slot<SlotScratch>(
        eng, kSlotMagic, [&](uint32_t, SlotScratch& scratch) noexcept {
            SLC_CHECK(scratch.magic == kSlotMagic);
            ++scratch.counter;
            rendered = extracted + 1u;
        }) == SLC_OK);

    auto* art = new PageArtifact{ord, rendered};
    slc_err_t sub_rc = committer.submit(ord, art);
    if (sub_rc != SLC_OK) {
        delete art;
    }
    page_lease.reset();
    co_return sub_rc;
}

asio::awaitable<void> run_doc_pipeline(
    sluice::Engine& eng,
    sluice::ByteGate& adm_gate,
    sluice::ByteGate& page_gate,
    sluice::ResourceLane& parser_lane,
    sluice::OrderedCommitter& committer) {
    using asio::as_tuple;
    using asio::use_awaitable;

    auto p1_ex = sluice::asio::make_executor(eng, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST);
    auto st = asio::make_strand(p1_ex);

    auto [adm_ec, adm_lease] = co_await sluice::asio::async_acquire(
        adm_gate, nullptr, 0, SLC_LANE_FAST, 128,
        asio::cancel_after(std::chrono::seconds(30), as_tuple(use_awaitable)));
    SLC_CHECK(adm_ec == SLC_OK);
    SLC_CHECK(static_cast<bool>(adm_lease));

    constexpr uint32_t kPages = 12;

    /* Spawn pages with backpressure on real ByteGate + real ResourceLane */
    std::atomic<uint32_t> remaining{kPages};
    std::atomic<bool> all_spawned_done{false};
    for (uint32_t ord = 0; ord < kPages; ++ord) {
        auto [pg_ec, pg_lease] = co_await sluice::asio::async_acquire(
            page_gate, nullptr, ord, SLC_LANE_FAST, 64,
            as_tuple(use_awaitable));
        SLC_CHECK(pg_ec == SLC_OK);
        SLC_CHECK(static_cast<bool>(pg_lease));

        asio::co_spawn(
            p1_ex,
            process_page_coro(eng, p1_ex, parser_lane, committer, ord, std::move(pg_lease)),
            [&remaining, &all_spawned_done](std::exception_ptr eptr, slc_err_t rc) {
                SLC_CHECK(!eptr);
                SLC_CHECK(rc == SLC_OK);
                if (remaining.fetch_sub(1, std::memory_order_acq_rel) == 1u) {
                    all_spawned_done.store(true, std::memory_order_release);
                }
            });
    }

    while (!all_spawned_done.load(std::memory_order_acquire)) {
        co_await asio::post(st, use_awaitable);
    }

    adm_lease.reset();
}

asio::awaitable<void> test_real_l0_cancel_after_coro(
    sluice::Engine& eng,
    sluice::ByteGate& gate,
    sluice::ResourceLane& lane) {
    using asio::as_tuple;
    using asio::use_awaitable;

    /* Hold entire gate budget so async_acquire blocks until cancel_after fires */
    slc_lease_token_t blocker = 0;
    SLC_CHECK(slc_gate_acquire_sync(gate.native_handle(), nullptr, 0, SLC_LANE_FAST, 256, &blocker) == SLC_OK);

    auto p1_ex = sluice::asio::make_executor(eng, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST);
    auto [ec, lease] = co_await sluice::asio::async_acquire(
        gate, nullptr, 1, SLC_LANE_FAST, 128,
        asio::cancel_after(std::chrono::milliseconds(15), as_tuple(use_awaitable)));
    SLC_CHECK(ec == SLC_ERR_CANCELLED);
    SLC_CHECK(!lease);
    SLC_CHECK(p1_ex.running_in_this_thread());

    SLC_CHECK(slc_gate_release(gate.native_handle(), blocker) == SLC_OK);

    /* Now acquire & run lane after gate drained */
    auto [ec2, lease2] = co_await sluice::asio::async_acquire(
        gate, nullptr, 2, SLC_LANE_FAST, 128, as_tuple(use_awaitable));
    SLC_CHECK(ec2 == SLC_OK && static_cast<bool>(lease2));
    lease2.reset();

    auto [lec, lrc] = co_await sluice::asio::async_with_permit(
        lane, nullptr, 3, SLC_LANE_FAST,
        [](uint32_t, void*) noexcept -> slc_err_t { return SLC_OK; },
        as_tuple(use_awaitable));
    SLC_CHECK(lec == SLC_OK && lrc == SLC_OK);
}

} // namespace

int main() {
    std::printf("Running test_asio_real_l0...\n");

    slc_slot_workspace_ops_t ws_ops{};
    SLC_CHECK(slc_slot_workspace_ops_init(&ws_ops, sizeof(ws_ops)) == SLC_OK);
    ws_ops.type_tag = kSlotMagic;
    ws_ops.workspace_bytes = sizeof(SlotScratch);
    ws_ops.init = slot_init;
    ws_ops.destroy = slot_destroy;

    sluice::EngineOptions opts;
    opts.compute_threads(3).workspace_ops(&ws_ops);
    sluice::Engine eng;
    SLC_CHECK(sluice::Engine::create(opts, eng) == SLC_OK);

    sluice::ByteGate adm_gate;
    SLC_CHECK(sluice::ByteGate::create(eng, 256, 64, false, adm_gate) == SLC_OK);
    sluice::ByteGate page_gate;
    SLC_CHECK(sluice::ByteGate::create(eng, 256, 64, false, page_gate) == SLC_OK);

    uint32_t lane_ctx_tag = 7;
    slc_lane_ops_t lane_ops{};
    SLC_CHECK(slc_lane_ops_init(&lane_ops, sizeof(lane_ops)) == SLC_OK);
    lane_ops.user_ctx = &lane_ctx_tag;
    lane_ops.init_permit = [](uint32_t, void* uctx, void** out) noexcept -> slc_err_t {
        *out = uctx;
        return SLC_OK;
    };

    sluice::ResourceLane parser_lane;
    SLC_CHECK(sluice::ResourceLane::create(eng, 2, 1, &lane_ops, parser_lane) == SLC_OK);

    auto p1_ex = sluice::asio::make_executor(eng, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST);

    std::vector<uint32_t> committed;
    constexpr uint32_t kPages = 12;
    auto sink = [](uint32_t ord, void* art, void* ctx) noexcept -> slc_err_t {
        auto* out = static_cast<std::vector<uint32_t>*>(ctx);
        auto* p = static_cast<PageArtifact*>(art);
        SLC_CHECK(p->ord == ord);
        SLC_CHECK(p->val == (ord + 1u) * 10u + 1u);
        out->push_back(ord);
        return SLC_OK;
    };
    auto destroy_art = [](void* art) noexcept {
        delete static_cast<PageArtifact*>(art);
    };
    sluice::OrderedCommitter committer;
    SLC_CHECK(sluice::OrderedCommitter::create(
        eng, kPages, kPages, sink, destroy_art, &committed, committer) == SLC_OK);

    /* Asio cancel_after requires a serialized executor (strand) per timed op. */
    auto f1 = asio::co_spawn(
        asio::make_strand(p1_ex),
        run_doc_pipeline(eng, adm_gate, page_gate, parser_lane, committer),
        asio::use_future);
    f1.get();
    uint32_t err_ord = 0;
    slc_err_t err = SLC_OK;
    SLC_CHECK(committer.wait_all(&err_ord, &err) == SLC_OK);
    SLC_CHECK(committer.close() == SLC_OK);
    SLC_CHECK(committed.size() == 12u);
    for (uint32_t i = 0; i < 12u; ++i) {
        SLC_CHECK(committed[i] == i);
    }

    /* Asio cancel_after requires a serialized executor (strand) per timed op. */
    auto f2 = asio::co_spawn(
        asio::make_strand(p1_ex),
        test_real_l0_cancel_after_coro(eng, page_gate, parser_lane),
        asio::use_future);
    f2.get();

    SLC_CHECK(parser_lane.close() == SLC_OK);
    SLC_CHECK(page_gate.close() == SLC_OK);
    SLC_CHECK(adm_gate.close() == SLC_OK);
    SLC_CHECK(eng.close(5000) == SLC_OK);

    std::printf("test_asio_real_l0 passed\n");
    return 0;
}
