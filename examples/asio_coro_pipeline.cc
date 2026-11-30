#include <sluice/asio.hpp>

#include <asio/as_tuple.hpp>
#include <asio/awaitable.hpp>
#include <asio/cancel_after.hpp>
#include <asio/co_spawn.hpp>
#include <asio/post.hpp>
#include <asio/strand.hpp>
#include <asio/use_awaitable.hpp>
#include <asio/use_future.hpp>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <thread>
#include <vector>

namespace {

struct ChunkArtifact {
    uint32_t ord = 0;
    uint32_t payload = 0;
};

slc_err_t chunk_sink(uint32_t ord, void* art, void* ctx) noexcept {
    auto* out = static_cast<std::vector<uint32_t>*>(ctx);
    auto* c = static_cast<ChunkArtifact*>(art);
    if (c == nullptr || c->ord != ord) {
        return SLC_ERR_INTERNAL;
    }
    out->push_back(c->payload);
    return SLC_OK;
}

void destroy_chunk(void* art) noexcept {
    delete static_cast<ChunkArtifact*>(art);
}

asio::awaitable<void> bump_strand_done_coro(uint32_t& strand_done_count) {
    strand_done_count += 1u;
    co_return;
}

asio::awaitable<void> check_strand_done_coro(
    uint32_t& strand_done_count,
    uint32_t expected,
    bool& ok) {
    ok = ok && (strand_done_count == expected);
    co_return;
}

asio::awaitable<slc_err_t> process_chunk(
    sluice::ByteGate& gate,
    sluice::ResourceLane& lane,
    sluice::OrderedCommitter& committer,
    asio::strand<sluice::asio::executor> st,
    uint32_t& strand_done_count,
    uint32_t ord) {
    using asio::as_tuple;
    using asio::use_awaitable;

    auto [gate_ec, lease] = co_await sluice::asio::async_acquire(
        gate, nullptr, ord, SLC_LANE_FAST, 128,
        asio::cancel_after(std::chrono::seconds(10), as_tuple(use_awaitable)));
    if (gate_ec != SLC_OK) {
        co_return gate_ec;
    }

    uint32_t val = 0;
    auto [lane_ec, leaf_rc] = co_await sluice::asio::async_with_permit(
        lane, nullptr, ord, SLC_LANE_FAST,
        [ord, &val](uint32_t, void*) noexcept -> slc_err_t {
            val = (ord + 1u) * 10u;
            return SLC_OK;
        },
        as_tuple(use_awaitable));
    lease.reset();

    if (lane_ec != SLC_OK || leaf_rc != SLC_OK) {
        co_return (lane_ec != SLC_OK) ? lane_ec : leaf_rc;
    }

    auto* art = new ChunkArtifact{ord, val};
    slc_err_t sub_rc = committer.submit(ord, art);
    if (sub_rc != SLC_OK) {
        delete art;
        co_return sub_rc;
    }

    co_await asio::co_spawn(st, bump_strand_done_coro(strand_done_count), use_awaitable);
    co_return SLC_OK;
}

} // namespace

int main() {
    sluice::EngineOptions opts;
    opts.compute_threads(3);
    sluice::Engine eng;
    if (sluice::Engine::create(opts, eng) != SLC_OK) {
        return 1;
    }

    sluice::ByteGate gate;
    if (sluice::ByteGate::create(eng, 1024, 256, true, gate) != SLC_OK) {
        return 1;
    }

    sluice::ResourceLane lane;
    if (sluice::ResourceLane::create(eng, 2, 1, nullptr, lane) != SLC_OK) {
        return 1;
    }

    constexpr uint32_t kChunks = 8;
    auto p1_ex = sluice::asio::make_executor(eng, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST);
    auto st = asio::make_strand(p1_ex);

    std::vector<uint32_t> committed;
    committed.reserve(kChunks);
    sluice::OrderedCommitter committer;
    if (sluice::OrderedCommitter::create(
            eng, kChunks, kChunks, chunk_sink, destroy_chunk, &committed, committer) != SLC_OK) {
        return 1;
    }

    uint32_t strand_done_count = 0;
    std::atomic<uint32_t> remaining{kChunks};
    std::atomic<bool> failed{false};

    for (uint32_t ord = 0; ord < kChunks; ++ord) {
        auto item_strand = asio::make_strand(p1_ex);
        asio::co_spawn(
            item_strand,
            process_chunk(gate, lane, committer, st, strand_done_count, ord),
            [&remaining, &failed](std::exception_ptr eptr, slc_err_t rc) {
                if (eptr || rc != SLC_OK) {
                    failed.store(true, std::memory_order_release);
                }
                remaining.fetch_sub(1u, std::memory_order_acq_rel);
            });
    }

    while (remaining.load(std::memory_order_acquire) > 0u) {
        std::this_thread::yield();
    }

    bool ok = !failed.load(std::memory_order_acquire);
    auto check_fut = asio::co_spawn(
        st,
        check_strand_done_coro(strand_done_count, kChunks, ok),
        asio::use_future);
    check_fut.get();

    if (committer.wait_all() != SLC_OK) {
        ok = false;
    }
    ok = ok && (committed.size() == kChunks);

    slc_committer_stats_t cs{};
    (void)committer.stats(cs);
    std::printf("asio_coro_pipeline: committed=%u strand_done=%u\n",
                cs.next_commit_ord, strand_done_count);

    if (committer.close() != SLC_OK || lane.close() != SLC_OK ||
        gate.close() != SLC_OK || eng.close(5000) != SLC_OK) {
        return 1;
    }
    return ok ? 0 : 1;
}
