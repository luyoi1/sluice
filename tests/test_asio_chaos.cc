#include <sluice/asio.hpp>

#include <asio/as_tuple.hpp>
#include <asio/awaitable.hpp>
#include <asio/cancel_after.hpp>
#include <asio/co_spawn.hpp>
#include <asio/strand.hpp>
#include <asio/use_awaitable.hpp>
#include <asio/use_future.hpp>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <mutex>
#include <thread>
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

struct ChaosAsioArtifact {
    uint32_t ord = 0;
    uint32_t round = 0;
    bool ok = false;
};

struct StrandCollector {
    uint32_t completed_on_strand = 0;
    uint32_t ok_count = 0;
    uint32_t cancelled_count = 0;
};

struct CommitCheckState {
    uint32_t round = 0;
    std::vector<uint32_t> ordinals;
};

slc_err_t chaos_asio_sink(uint32_t ord, void* art, void* sink_ctx) noexcept {
    auto* cs = static_cast<CommitCheckState*>(sink_ctx);
    auto* a = static_cast<ChaosAsioArtifact*>(art);
    SLC_CHECK(a != nullptr);
    SLC_CHECK(a->ord == ord);
    SLC_CHECK(a->round == cs->round);
    cs->ordinals.push_back(ord);
    return SLC_OK;
}

void destroy_chaos_asio_art(void* art) noexcept {
    delete static_cast<ChaosAsioArtifact*>(art);
}

asio::awaitable<void> record_on_strand_coro(
    sluice::Engine& eng,
    asio::strand<sluice::asio::executor> st,
    StrandCollector& strand_state,
    bool ok) {
    SLC_CHECK(st.running_in_this_thread());
    SLC_CHECK(eng.in_worker_thread());
    strand_state.completed_on_strand += 1u;
    if (ok) {
        strand_state.ok_count += 1u;
    } else {
        strand_state.cancelled_count += 1u;
    }
    co_return;
}

asio::awaitable<void> verify_strand_fence_coro(
    asio::strand<sluice::asio::executor> st,
    StrandCollector& strand_state,
    uint32_t expected_items) {
    SLC_CHECK(st.running_in_this_thread());
    SLC_CHECK(strand_state.completed_on_strand == expected_items);
    SLC_CHECK(strand_state.ok_count + strand_state.cancelled_count == expected_items);
    co_return;
}

asio::awaitable<void> run_chaos_item_coro(
    sluice::Engine& eng,
    sluice::ByteGate& gate,
    sluice::ResourceLane& lane,
    sluice::OrderedCommitter& committer,
    asio::strand<sluice::asio::executor> st,
    StrandCollector& strand_state,
    uint32_t round,
    uint32_t ord,
    slc_lane_class_t cls,
    int64_t req_bytes,
    std::chrono::milliseconds acq_timeout) {
    using asio::as_tuple;
    using asio::use_awaitable;

    auto [gate_ec, lease] = co_await sluice::asio::async_acquire(
        gate, nullptr, ord, cls, req_bytes,
        asio::cancel_after(acq_timeout, as_tuple(use_awaitable)));

    bool ok = false;
    if (gate_ec == SLC_OK) {
        SLC_CHECK(static_cast<bool>(lease));
        auto [lane_ec, leaf_rc] = co_await sluice::asio::async_with_permit(
            lane, nullptr, ord, cls,
            [](uint32_t /*permit_id*/, void* /*permit_ctx*/) noexcept -> slc_err_t {
                return SLC_OK;
            },
            asio::cancel_after(std::chrono::seconds(10), as_tuple(use_awaitable)));
        if (lane_ec == SLC_OK && leaf_rc == SLC_OK) {
            ok = true;
        }
        lease.reset();
    } else {
        SLC_CHECK(gate_ec == SLC_ERR_CANCELLED);
        SLC_CHECK(!lease);
    }

    auto* art = new ChaosAsioArtifact{ord, round, ok};
    slc_err_t sub_rc = committer.submit(ord, art);
    SLC_CHECK(sub_rc == SLC_OK);

    co_await asio::co_spawn(
        st,
        record_on_strand_coro(eng, st, strand_state, ok),
        use_awaitable);
}

void run_round(
    sluice::Engine& eng,
    sluice::ByteGate& gate,
    sluice::ResourceLane& lane,
    uint32_t round) {
    constexpr uint32_t kItems = 10;
    constexpr uint32_t kWindow = kItems;

    auto p1_ex = sluice::asio::make_executor(eng, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST);
    auto p2_ex = sluice::asio::make_executor(eng, SLC_PRIO_P2_INGRESS, SLC_LANE_SLOW);
    auto st = asio::make_strand(p1_ex);

    CommitCheckState commit_state{};
    commit_state.round = round;
    commit_state.ordinals.reserve(kItems);

    sluice::OrderedCommitter committer;
    SLC_CHECK(sluice::OrderedCommitter::create(
                  eng, kItems, kWindow, chaos_asio_sink, destroy_chaos_asio_art,
                  &commit_state, committer) == SLC_OK);

    StrandCollector strand_state{};

    /* Optionally hold a short blocker lease every 4th round so cancel_after actually trips */
    sluice::LeaseGuard temp_blocker;
    if ((round % 4u) == 2u) {
        slc_lease_token_t blocker_tok = 0;
        SLC_CHECK(slc_gate_acquire_sync(
                      gate.native_handle(), nullptr, round, SLC_LANE_FAST, 512, &blocker_tok) == SLC_OK);
        temp_blocker = sluice::LeaseGuard(gate.native_handle(), blocker_tok);
    }

    std::mutex done_mu;
    std::condition_variable done_cv;
    uint32_t remaining = kItems;

    for (uint32_t ord = 0; ord < kItems; ++ord) {
        const bool is_slow = ((ord % 3u) == 0u);
        const slc_lane_class_t cls = is_slow ? SLC_LANE_SLOW : SLC_LANE_FAST;
        const int64_t req_bytes = is_slow ? 192 : 128;
        const bool short_cancel = ((round % 4u) == 2u) && ((ord % 3u) == 1u);
        const auto timeout = short_cancel ? std::chrono::milliseconds(3)
                                          : std::chrono::seconds(10);

        /* Asio cancel_after requires a serialized executor (strand) per timed op */
        auto item_strand = asio::make_strand(is_slow ? p2_ex : p1_ex);
        asio::co_spawn(
            item_strand,
            run_chaos_item_coro(eng, gate, lane, committer, st, strand_state,
                                round, ord, cls, req_bytes, timeout),
            [&done_mu, &done_cv, &remaining](std::exception_ptr eptr) {
                SLC_CHECK(!eptr);
                std::lock_guard<std::mutex> lk(done_mu);
                SLC_CHECK(remaining > 0u);
                --remaining;
                if (remaining == 0u) {
                    done_cv.notify_all();
                }
            });
    }

    if (temp_blocker) {
        std::this_thread::sleep_for(std::chrono::milliseconds(6));
        temp_blocker.reset();
    }

    {
        std::unique_lock<std::mutex> lk(done_mu);
        done_cv.wait(lk, [&]() { return remaining == 0u; });
    }

    auto fence_fut = asio::co_spawn(
        st,
        verify_strand_fence_coro(st, strand_state, kItems),
        asio::use_future);
    fence_fut.get();

    SLC_CHECK(committer.wait_all() == SLC_OK);
    SLC_CHECK(commit_state.ordinals.size() == kItems);
    for (uint32_t i = 0; i < kItems; ++i) {
        SLC_CHECK(commit_state.ordinals[i] == i);
    }

    slc_committer_stats_t cs{};
    SLC_CHECK(committer.stats(cs) == SLC_OK);
    SLC_CHECK(cs.next_commit_ord == kItems);
    SLC_CHECK(cs.done == 1u);

    SLC_CHECK(committer.close() == SLC_OK);
}

asio::awaitable<void> hold_lane_permit_coro(
    sluice::ResourceLane& lane,
    uint32_t ord,
    std::atomic<bool>& release_permits,
    std::atomic<int>& permits_entered) {
    using asio::as_tuple;
    using asio::use_awaitable;

    auto [ec, leaf_rc] = co_await sluice::asio::async_with_permit(
        lane, nullptr, ord, SLC_LANE_FAST,
        [&release_permits, &permits_entered](uint32_t, void*) noexcept -> slc_err_t {
            permits_entered.fetch_add(1, std::memory_order_acq_rel);
            while (!release_permits.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            return SLC_OK;
        },
        as_tuple(use_awaitable));
    SLC_CHECK(ec == SLC_OK && leaf_rc == SLC_OK);
}

asio::awaitable<void> run_lane_cancel_after_coro(sluice::ResourceLane& lane) {
    using asio::as_tuple;
    using asio::use_awaitable;

    auto [cancel_ec, cancel_leaf_rc] = co_await sluice::asio::async_with_permit(
        lane, nullptr, 99u, SLC_LANE_FAST,
        [](uint32_t, void*) noexcept -> slc_err_t {
            SLC_CHECK(false && "Cancelled lane leaf_fn must not execute");
            return SLC_OK;
        },
        asio::cancel_after(std::chrono::milliseconds(10), as_tuple(use_awaitable)));
    SLC_CHECK(cancel_ec == SLC_ERR_CANCELLED);
    SLC_CHECK(cancel_leaf_rc == SLC_OK);
}

void run_lane_cancel_after_check(sluice::Engine& eng, sluice::ResourceLane& lane) {
    auto p1_ex = sluice::asio::make_executor(eng, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST);

    std::atomic<bool> release_permits{false};
    std::atomic<int> permits_entered{0};
    std::atomic<int> permits_finished{0};

    for (int i = 0; i < 2; ++i) {
        asio::co_spawn(
            p1_ex,
            hold_lane_permit_coro(lane, static_cast<uint32_t>(i), release_permits, permits_entered),
            [&permits_finished](std::exception_ptr eptr) {
                SLC_CHECK(!eptr);
                permits_finished.fetch_add(1, std::memory_order_acq_rel);
            });
    }

    while (permits_entered.load(std::memory_order_acquire) < 2) {
        std::this_thread::yield();
    }

    auto cancel_strand = asio::make_strand(p1_ex);
    auto cfut = asio::co_spawn(cancel_strand, run_lane_cancel_after_coro(lane), asio::use_future);
    cfut.get();

    release_permits.store(true, std::memory_order_release);
    while (permits_finished.load(std::memory_order_acquire) < 2) {
        std::this_thread::yield();
    }
}

} // namespace

int main() {
    sluice::EngineOptions opts;
    opts.compute_threads(3);
    sluice::Engine eng;
    SLC_CHECK(sluice::Engine::create(opts, eng) == SLC_OK);

    sluice::ByteGate gate;
    SLC_CHECK(sluice::ByteGate::create(eng, 512, 128, true, gate) == SLC_OK);

    sluice::ResourceLane lane;
    SLC_CHECK(sluice::ResourceLane::create(eng, 2, 1, nullptr, lane) == SLC_OK);

    constexpr uint32_t kRounds = 20;
    for (uint32_t r = 0; r < kRounds; ++r) {
        run_round(eng, gate, lane, r);
    }
    run_lane_cancel_after_check(eng, lane);

    slc_gate_stats_t gs{};
    SLC_CHECK(gate.stats(gs) == SLC_OK);
    SLC_CHECK(gs.used_bytes == 0);
    SLC_CHECK(gs.active_leases == 0u);

    slc_lane_stats_t ls{};
    SLC_CHECK(lane.stats(ls) == SLC_OK);
    SLC_CHECK(ls.active_permits == 0u);

    SLC_CHECK(lane.close() == SLC_OK);
    SLC_CHECK(gate.close() == SLC_OK);
    SLC_CHECK(eng.close(5000) == SLC_OK);

    std::printf("test_asio_chaos passed\n");
    return 0;
}
