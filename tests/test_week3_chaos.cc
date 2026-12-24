#include <sluice/sluice.hpp>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <mutex>
#include <random>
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

slc_err_t init_permit_check(uint32_t permit_id, void* /*user_ctx*/, void** out_permit_ctx) {
    auto* tag = new uint32_t(0xA5000000u | permit_id);
    *out_permit_ctx = tag;
    return SLC_OK;
}

void destroy_permit_check(uint32_t /*permit_id*/, void* /*user_ctx*/, void* permit_ctx) {
    delete static_cast<uint32_t*>(permit_ctx);
}

struct ChaosArtifact {
    uint32_t ord = 0;
    uint32_t round = 0;
    bool cancelled = false;
};

struct ChaosCommitSinkState {
    uint32_t round = 0;
    uint32_t expected_next = 0;
    std::atomic<uint32_t> committed_count{0};
    sluice::Engine* eng = nullptr;
    sluice::OrderedCommitter* committer = nullptr;
};

slc_err_t chaos_commit_sink(uint32_t ord, void* art, void* sink_ctx) noexcept {
    auto* st = static_cast<ChaosCommitSinkState*>(sink_ctx);
    auto* item = static_cast<ChaosArtifact*>(art);
    SLC_CHECK(item != nullptr);
    SLC_CHECK(item->ord == ord);
    SLC_CHECK(item->round == st->round);
    SLC_CHECK(ord == st->expected_next);
    st->expected_next += 1u;
    st->committed_count.fetch_add(1u, std::memory_order_relaxed);

    /* Lock-free stats must never deadlock when called inside sink callback */
    slc_committer_stats_t cs{};
    SLC_CHECK(st->committer->stats(cs) == SLC_OK);
    SLC_CHECK(cs.next_commit_ord <= cs.total_items);
    slc_engine_stats_t es{};
    SLC_CHECK(st->eng->stats(es) == SLC_OK);
    SLC_CHECK(es.worker_count == 4u);
    return SLC_OK;
}

void destroy_chaos_artifact(void* art) noexcept {
    delete static_cast<ChaosArtifact*>(art);
}

struct AsyncGateSlot {
    slc_op_storage_t storage{};
    std::atomic<slc_op_t> op{nullptr};
    std::mutex mu;
    std::condition_variable cv;
    std::atomic<int> cb_count{0};
    bool done = false;
    slc_err_t ec = SLC_ERR_INTERNAL;
    slc_lease_token_t lease = 0;
};

void async_gate_cb(void* ctx, slc_err_t ec, slc_lease_token_t lease) noexcept {
    auto* s = static_cast<AsyncGateSlot*>(ctx);
    s->cb_count.fetch_add(1, std::memory_order_acq_rel);
    std::lock_guard<std::mutex> lk(s->mu);
    s->ec = ec;
    s->lease = lease;
    s->done = true;
    s->cv.notify_all();
}

struct AsyncLaneSlot {
    slc_op_storage_t storage{};
    slc_op_t op = nullptr;
    std::mutex mu;
    std::condition_variable cv;
    std::atomic<int> cb_count{0};
    bool done = false;
    slc_err_t op_ec = SLC_ERR_INTERNAL;
    slc_err_t leaf_rc = SLC_ERR_INTERNAL;
};

void async_lane_done_cb(void* ctx, slc_err_t op_ec, slc_err_t leaf_rc) noexcept {
    auto* s = static_cast<AsyncLaneSlot*>(ctx);
    s->cb_count.fetch_add(1, std::memory_order_acq_rel);
    std::lock_guard<std::mutex> lk(s->mu);
    s->op_ec = op_ec;
    s->leaf_rc = leaf_rc;
    s->done = true;
    s->cv.notify_all();
}

void poll_invariants(sluice::Engine& eng,
                     sluice::ByteGate& gate,
                     sluice::ResourceLane& lane,
                     sluice::OrderedCommitter* committer,
                     sluice::TaskGroup* grp) {
    slc_engine_stats_t es{};
    SLC_CHECK(eng.stats(es) == SLC_OK);
    SLC_CHECK(es.worker_count == 4u);
    SLC_CHECK(es.abi_version == SLC_ABI_VERSION_1_1);

    slc_gate_stats_t gs{};
    SLC_CHECK(gate.stats(gs) == SLC_OK);
    SLC_CHECK(gs.total_bytes > 0);
    SLC_CHECK(gs.used_bytes >= 0);
    SLC_CHECK(gs.used_bytes <= gs.total_bytes);

    slc_lane_stats_t ls{};
    SLC_CHECK(lane.stats(ls) == SLC_OK);
    SLC_CHECK(ls.capacity_k == 3u);
    SLC_CHECK(ls.active_permits <= ls.capacity_k);

    if (committer != nullptr) {
        slc_committer_stats_t cs{};
        SLC_CHECK(committer->stats(cs) == SLC_OK);
        SLC_CHECK(cs.next_commit_ord <= cs.total_items);
        SLC_CHECK(cs.buffered_items <= cs.window_size);
    }

    if (grp != nullptr) {
        slc_group_stats_t grs{};
        SLC_CHECK(grp->stats(grs) == SLC_OK);
        SLC_CHECK(grs.state <= 2u);
        /* Per sluice_c.h:301-304, get_stats() is a best-effort instantaneous snapshot,
         * NOT a cross-field linearization primitive; exact completed==submitted is checked post-wait. */
    }
}

/* Scenario A: 50 rounds with Engine(4) + ByteGate + ResourceLane(3,1) + OrderedCommitter + 2 TaskGroups */
void run_scenario_a_chaos() {
    sluice::EngineOptions opts;
    opts.compute_threads(4);
    sluice::Engine eng;
    SLC_CHECK(sluice::Engine::create(opts, eng) == SLC_OK);

    sluice::ByteGate gate;
    SLC_CHECK(sluice::ByteGate::create(eng, 2048, 512, true, gate) == SLC_OK);

    slc_lane_ops_t lops{};
    SLC_CHECK(slc_lane_ops_init(&lops, sizeof(lops)) == SLC_OK);
    lops.init_permit = init_permit_check;
    lops.destroy_permit = destroy_permit_check;
    sluice::ResourceLane lane;
    SLC_CHECK(sluice::ResourceLane::create(eng, 3, 1, &lops, lane) == SLC_OK);

    std::atomic<bool> stop_observer{false};
    std::atomic<uint64_t> observer_ticks{0};
    std::thread observer([&]() {
        while (!stop_observer.load(std::memory_order_acquire)) {
            poll_invariants(eng, gate, lane, nullptr, nullptr);
            observer_ticks.fetch_add(1, std::memory_order_relaxed);
            std::this_thread::yield();
        }
    });

    constexpr uint32_t kRounds = 50;
    constexpr uint32_t kItems = 12;
    constexpr uint32_t kWindow = kItems;

    for (uint32_t r = 0; r < kRounds; ++r) {
        std::mt19937 rng(0xC0010000u + r);
        ChaosCommitSinkState sink_state{};
        sink_state.round = r;
        sink_state.eng = &eng;

        sluice::OrderedCommitter committer;
        sink_state.committer = &committer;
        SLC_CHECK(sluice::OrderedCommitter::create(
                      eng, kItems, kWindow, chaos_commit_sink, destroy_chaos_artifact,
                      &sink_state, committer) == SLC_OK);

        sluice::TaskGroup fast_grp;
        SLC_CHECK(sluice::TaskGroup::create(eng, SLC_LANE_FAST, 0, fast_grp) == SLC_OK);

        const uint64_t slow_deadline = (r % 4u == 3u) ? 2u : 0u;
        sluice::TaskGroup slow_grp;
        SLC_CHECK(sluice::TaskGroup::create(eng, SLC_LANE_SLOW, slow_deadline, slow_grp) == SLC_OK);

        std::vector<std::unique_ptr<AsyncGateSlot>> gate_ops;
        gate_ops.reserve(kItems);
        for (uint32_t i = 0; i < kItems; ++i) {
            gate_ops.push_back(std::make_unique<AsyncGateSlot>());
        }

        std::atomic<uint32_t> slow_ran_or_pruned{0};
        constexpr uint32_t kSlowTasks = 8;
        struct SlowTaskCtx {
            sluice::ByteGate* gate;
            sluice::ResourceLane* lane;
            std::atomic<uint32_t>* done_count;
            uint32_t ord;
            int64_t bytes;
        };

        auto slow_work = [](uint32_t /*slot*/, void* /*ws*/, void* raw) noexcept {
            auto* c = static_cast<SlowTaskCtx*>(raw);
            slc_lease_token_t lease = 0;
            slc_err_t grc = slc_gate_acquire_sync(
                c->gate->native_handle(), nullptr, c->ord, SLC_LANE_SLOW, c->bytes, &lease);
            if (grc == SLC_OK) {
                slc_err_t leaf_rc = SLC_OK;
                (void)slc_lane_run_sync(
                    c->lane->native_handle(), nullptr, c->ord, SLC_LANE_SLOW,
                    [](uint32_t pid, void* pctx, void* /*lctx*/) noexcept -> slc_err_t {
                        SLC_CHECK(pid < 3u);
                        SLC_CHECK(*static_cast<uint32_t*>(pctx) == (0xA5000000u | pid));
                        return SLC_OK;
                    },
                    nullptr, &leaf_rc);
                SLC_CHECK(slc_gate_release(c->gate->native_handle(), lease) == SLC_OK);
            }
        };
        auto slow_destroy = [](void* raw) noexcept {
            auto* c = static_cast<SlowTaskCtx*>(raw);
            c->done_count->fetch_add(1u, std::memory_order_acq_rel);
            delete c;
        };

        uint32_t slow_submitted = 0u;
        for (uint32_t i = 0; i < kSlowTasks; ++i) {
            const int64_t req_bytes = static_cast<int64_t>(128 + (rng() % 1800));
            auto* sctx = new SlowTaskCtx{&gate, &lane, &slow_ran_or_pruned, i, req_bytes};
            slc_err_t s_rc = slow_grp.submit(i, SLC_PRIO_P2_INGRESS, slow_work, sctx, slow_destroy);
            if (s_rc == SLC_OK || s_rc == SLC_PENDING) {
                ++slow_submitted;
            } else {
                SLC_CHECK(slow_deadline != 0u && s_rc == SLC_ERR_TIMEOUT);
                delete sctx;
            }
        }

        std::vector<bool> want_cancel(kItems, false);
        for (uint32_t ord = 0; ord < kItems; ++ord) {
            const slc_lane_class_t cls = ((rng() % 3u) == 0u) ? SLC_LANE_SLOW : SLC_LANE_FAST;
            const int64_t req_bytes = static_cast<int64_t>(128 + (rng() % 900));
            want_cancel[ord] = ((rng() % 100u) < 15u);
            AsyncGateSlot* gslot = gate_ops[ord].get();

            slc_err_t sub_rc = fast_grp.submit(
                ord, SLC_PRIO_P1_COMPUTE,
                [&, ord, r, cls, req_bytes, gslot]() noexcept {
                    slc_lease_token_t imm_lease = 0;
                    slc_op_t raw_op = nullptr;
                    slc_err_t aq_rc = slc_gate_acquire_async(
                        gate.native_handle(), nullptr, ord, cls, req_bytes,
                        &gslot->storage, async_gate_cb, gslot, &imm_lease, &raw_op);

                    slc_err_t lease_ec = SLC_OK;
                    slc_lease_token_t tok = imm_lease;
                    if (aq_rc == SLC_PENDING) {
                        gslot->op.store(raw_op, std::memory_order_release);
                        std::unique_lock<std::mutex> lk(gslot->mu);
                        gslot->cv.wait(lk, [&]() { return gslot->done; });
                        lease_ec = gslot->ec;
                        tok = gslot->lease;
                    } else {
                        SLC_CHECK(aq_rc == SLC_OK);
                    }

                    sluice::LeaseGuard lg(lease_ec == SLC_OK ? gate.native_handle() : nullptr, tok);
                    bool item_cancelled = (lease_ec != SLC_OK);
                    if (lease_ec == SLC_OK) {
                        slc_err_t leaf_rc = SLC_OK;
                        slc_err_t lrc = slc_lane_run_sync(
                            lane.native_handle(), fast_grp.native_handle(), ord, cls,
                            [](uint32_t pid, void* pctx, void* /*lctx*/) noexcept -> slc_err_t {
                                SLC_CHECK(pid < 3u);
                                SLC_CHECK(*static_cast<uint32_t*>(pctx) == (0xA5000000u | pid));
                                return SLC_OK;
                            },
                            nullptr, &leaf_rc);
                        if (lrc != SLC_OK || leaf_rc != SLC_OK) {
                            item_cancelled = true;
                        }
                    }
                    lg.reset();

                    auto* art = new ChaosArtifact{ord, r, item_cancelled};
                    SLC_CHECK(committer.submit(ord, art) == SLC_OK);
                });
            SLC_CHECK(sub_rc == SLC_OK || sub_rc == SLC_PENDING);
        }

        /* Concurrently exercise ~15% op-level and group-level cancellations */
        std::thread canceller([&]() {
            for (int pass = 0; pass < 3; ++pass) {
                for (uint32_t ord = 0; ord < kItems; ++ord) {
                    if (want_cancel[ord]) {
                        slc_op_t op = gate_ops[ord]->op.load(std::memory_order_acquire);
                        if (op != nullptr) {
                            (void)slc_op_cancel(op);
                        }
                    }
                }
                std::this_thread::yield();
            }
            if ((r % 3u) == 0u) {
                (void)slow_grp.request_cancel(2u, SLC_ERR_CANCELLED);
            }
        });

        SLC_CHECK(fast_grp.seal() == SLC_OK);
        SLC_CHECK(slow_grp.seal() == SLC_OK);
        canceller.join();

        SLC_CHECK(fast_grp.wait_sync() == SLC_OK);
        slc_err_t slow_wait_rc = slow_grp.wait_sync();
        SLC_CHECK(slow_wait_rc == SLC_OK ||
                  slow_wait_rc == SLC_ERR_CANCELLED ||
                  slow_wait_rc == SLC_ERR_TIMEOUT);
        if (slow_deadline == 0u) {
            SLC_CHECK(slow_submitted == kSlowTasks);
        }
        SLC_CHECK(slow_ran_or_pruned.load(std::memory_order_acquire) == slow_submitted);

        SLC_CHECK(committer.wait_all() == SLC_OK);
        SLC_CHECK(sink_state.committed_count.load(std::memory_order_relaxed) == kItems);

        /* Make sure every async gate op finished its callback before freeing gate_ops */
        for (const auto& gs : gate_ops) {
            if (gs->op.load(std::memory_order_acquire) != nullptr) {
                std::unique_lock<std::mutex> lk(gs->mu);
                gs->cv.wait(lk, [&]() { return gs->done; });
                SLC_CHECK(gs->cb_count.load(std::memory_order_acquire) == 1);
            } else {
                SLC_CHECK(gs->cb_count.load(std::memory_order_acquire) == 0);
            }
        }

        SLC_CHECK(slow_grp.close() == SLC_OK);
        SLC_CHECK(fast_grp.close() == SLC_OK);
        SLC_CHECK(committer.close() == SLC_OK);
    }

    stop_observer.store(true, std::memory_order_release);
    observer.join();
    SLC_CHECK(observer_ticks.load(std::memory_order_relaxed) > 0u);

    slc_gate_stats_t gs_end{};
    SLC_CHECK(gate.stats(gs_end) == SLC_OK);
    SLC_CHECK(gs_end.used_bytes == 0);
    SLC_CHECK(gs_end.active_leases == 0);

    slc_lane_stats_t ls_end{};
    SLC_CHECK(lane.stats(ls_end) == SLC_OK);
    SLC_CHECK(ls_end.active_permits == 0);

    SLC_CHECK(lane.close() == SLC_OK);
    SLC_CHECK(gate.close() == SLC_OK);
    SLC_CHECK(eng.close() == SLC_OK);
}

/* Scenario B: 20 rounds of concurrent close-race stress across Engine/ByteGate/ResourceLane */
void run_scenario_b_close_race() {
    constexpr uint32_t kRounds = 20;

    for (uint32_t r = 0; r < kRounds; ++r) {
        sluice::EngineOptions opts;
        opts.compute_threads(4);
        sluice::Engine eng;
        SLC_CHECK(sluice::Engine::create(opts, eng) == SLC_OK);

        sluice::ByteGate gate;
        SLC_CHECK(sluice::ByteGate::create(eng, 1024, 256, true, gate) == SLC_OK);

        sluice::ResourceLane lane;
        SLC_CHECK(sluice::ResourceLane::create(eng, 2, 1, nullptr, lane) == SLC_OK);

        /* Hold full gate capacity so subsequent acquire_async calls return SLC_PENDING */
        slc_lease_token_t hold_lease = 0;
        SLC_CHECK(slc_gate_acquire_sync(
                      gate.native_handle(), nullptr, 0, SLC_LANE_FAST, 1024, &hold_lease) == SLC_OK);

        /* Hold both ResourceLane permits briefly via concurrent sync holder threads */
        struct BlockerState {
            std::atomic<bool> release{false};
            std::atomic<int> entered{0};
        } blocker;

        constexpr size_t kHolders = 2;
        std::vector<std::thread> holder_threads;
        holder_threads.reserve(kHolders);
        for (size_t i = 0; i < kHolders; ++i) {
            holder_threads.emplace_back([&lane, &blocker, i]() {
                slc_err_t leaf_rc = SLC_ERR_INTERNAL;
                slc_err_t rc = slc_lane_run_sync(
                    lane.native_handle(), nullptr, static_cast<uint32_t>(i), SLC_LANE_FAST,
                    [](uint32_t, void*, void* lctx) noexcept -> slc_err_t {
                        auto* b = static_cast<BlockerState*>(lctx);
                        b->entered.fetch_add(1, std::memory_order_acq_rel);
                        while (!b->release.load(std::memory_order_acquire)) {
                            std::this_thread::yield();
                        }
                        return SLC_OK;
                    },
                    &blocker, &leaf_rc);
                SLC_CHECK(rc == SLC_OK && leaf_rc == SLC_OK);
            });
        }

        while (blocker.entered.load(std::memory_order_acquire) < static_cast<int>(kHolders)) {
            std::this_thread::yield();
        }

        constexpr size_t kQueued = 12;
        std::vector<std::unique_ptr<AsyncGateSlot>> gate_slots;
        std::vector<std::unique_ptr<AsyncLaneSlot>> lane_slots;
        gate_slots.reserve(kQueued);
        lane_slots.reserve(kQueued);

        for (size_t i = 0; i < kQueued; ++i) {
            gate_slots.push_back(std::make_unique<AsyncGateSlot>());
            auto* gs = gate_slots.back().get();
            slc_lease_token_t imm = 0;
            slc_op_t gop = nullptr;
            slc_err_t grc = slc_gate_acquire_async(
                gate.native_handle(), nullptr, static_cast<uint32_t>(i),
                (i % 2u == 0u) ? SLC_LANE_FAST : SLC_LANE_SLOW, 128,
                &gs->storage, async_gate_cb, gs, &imm, &gop);
            SLC_CHECK(grc == SLC_PENDING);
            SLC_CHECK(gop != nullptr);
            gs->op.store(gop, std::memory_order_release);

            lane_slots.push_back(std::make_unique<AsyncLaneSlot>());
            auto* ls = lane_slots.back().get();
            slc_err_t l_imm = SLC_OK;
            slc_err_t lrc = slc_lane_run_async(
                lane.native_handle(), nullptr, static_cast<uint32_t>(i),
                (i % 2u == 0u) ? SLC_LANE_FAST : SLC_LANE_SLOW, &ls->storage,
                [](uint32_t, void*, void*) noexcept -> slc_err_t { return SLC_OK; },
                nullptr, async_lane_done_cb, ls, &l_imm, &ls->op);
            SLC_CHECK(lrc == SLC_PENDING);
            SLC_CHECK(ls->op != nullptr);
        }

        /* Track 1:1 destroy_ctx symmetry on concurrent engine posts during close race */
        struct PostCounters {
            std::atomic<uint32_t> ok_posts{0};
            std::atomic<uint32_t> executed{0};
            std::atomic<uint32_t> destroyed{0};
        } post_cnt;

        struct PostItem {
            PostCounters* c;
        };

        struct LateRejectSlot {
            slc_op_storage_t storage{};
            std::atomic<int> cb_count{0};
            std::mutex mu;
            std::condition_variable cv;
            bool done = false;
            bool pending = false;
            slc_err_t ec = SLC_ERR_INTERNAL;
            slc_lease_token_t lease = 0;
        };
        std::vector<std::unique_ptr<LateRejectSlot>> late_slots;
        late_slots.reserve(4);
        for (size_t i = 0; i < 4; ++i) {
            late_slots.push_back(std::make_unique<LateRejectSlot>());
        }
        auto race_gate_cb = [](void* ctx, slc_err_t ec, slc_lease_token_t lease) noexcept {
            auto* s = static_cast<LateRejectSlot*>(ctx);
            s->cb_count.fetch_add(1, std::memory_order_acq_rel);
            std::lock_guard<std::mutex> lk(s->mu);
            s->ec = ec;
            s->lease = lease;
            s->done = true;
            s->cv.notify_all();
        };

        std::thread cancel_thread([&]() {
            for (size_t i = 0; i < kQueued; i += 2u) {
                (void)slc_op_cancel(gate_slots[i]->op.load(std::memory_order_acquire));
                (void)slc_op_cancel(lane_slots[i]->op);
            }
        });

        std::thread close_thread([&]() {
            blocker.release.store(true, std::memory_order_release);
            SLC_CHECK(slc_gate_release(gate.native_handle(), hold_lease) == SLC_OK);
            SLC_CHECK(eng.request_close() == SLC_OK);
        });

        std::thread post_thread([&]() {
            for (int i = 0; i < 16; ++i) {
                auto* pi = new PostItem{&post_cnt};
                slc_err_t prc = eng.post(
                    SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST,
                    [](uint32_t, void*, void* p) noexcept {
                        static_cast<PostItem*>(p)->c->executed.fetch_add(1u, std::memory_order_relaxed);
                    },
                    pi,
                    [](void* p) noexcept {
                        auto* item = static_cast<PostItem*>(p);
                        item->c->destroyed.fetch_add(1u, std::memory_order_relaxed);
                        delete item;
                    });
                if (prc == SLC_OK) {
                    post_cnt.ok_posts.fetch_add(1u, std::memory_order_relaxed);
                } else {
                    SLC_CHECK(prc == SLC_ERR_ENGINE_CLOSING);
                    delete pi;
                }
            }

            /* Race async acquisitions with request_close(): strict callback symmetry for both outcomes */
            for (size_t i = 0; i < late_slots.size(); ++i) {
                auto* lgs = late_slots[i].get();
                slc_lease_token_t imm = 0;
                slc_op_t op = nullptr;
                slc_err_t rc = slc_gate_acquire_async(
                    gate.native_handle(), nullptr, static_cast<uint32_t>(i),
                    SLC_LANE_FAST, 64, &lgs->storage, race_gate_cb,
                    lgs, &imm, &op);
                if (rc == SLC_OK) {
                    SLC_CHECK(op == nullptr);
                    SLC_CHECK(slc_gate_release(gate.native_handle(), imm) == SLC_OK);
                } else if (rc == SLC_PENDING) {
                    SLC_CHECK(op != nullptr);
                    lgs->pending = true;
                } else {
                    SLC_CHECK(rc == SLC_ERR_ENGINE_CLOSING);
                    SLC_CHECK(op == nullptr);
                }
            }
        });

        cancel_thread.join();
        close_thread.join();
        post_thread.join();
        for (auto& ht : holder_threads) {
            ht.join();
        }

        /* Every SLC_PENDING op MUST fire callback exactly once */
        for (const auto& lgs : late_slots) {
            if (lgs->pending) {
                std::unique_lock<std::mutex> lk(lgs->mu);
                lgs->cv.wait(lk, [&]() { return lgs->done; });
                SLC_CHECK(lgs->cb_count.load(std::memory_order_acquire) == 1);
                if (lgs->ec == SLC_OK) {
                    SLC_CHECK(slc_gate_release(gate.native_handle(), lgs->lease) == SLC_OK);
                } else {
                    SLC_CHECK(lgs->ec == SLC_ERR_ENGINE_CLOSING || lgs->ec == SLC_ERR_CANCELLED);
                }
            } else {
                SLC_CHECK(lgs->cb_count.load(std::memory_order_acquire) == 0);
            }
        }
        for (const auto& gs : gate_slots) {
            std::unique_lock<std::mutex> lk(gs->mu);
            gs->cv.wait(lk, [&]() { return gs->done; });
            SLC_CHECK(gs->cb_count.load(std::memory_order_acquire) == 1);
            if (gs->ec == SLC_OK) {
                SLC_CHECK(gs->lease != 0u);
                SLC_CHECK(slc_gate_release(gate.native_handle(), gs->lease) == SLC_OK);
            } else {
                SLC_CHECK(gs->ec == SLC_ERR_CANCELLED || gs->ec == SLC_ERR_ENGINE_CLOSING);
            }
        }
        for (const auto& ls : lane_slots) {
            std::unique_lock<std::mutex> lk(ls->mu);
            ls->cv.wait(lk, [&]() { return ls->done; });
            SLC_CHECK(ls->cb_count.load(std::memory_order_acquire) == 1);
            SLC_CHECK(ls->op_ec == SLC_OK ||
                      ls->op_ec == SLC_ERR_CANCELLED ||
                      ls->op_ec == SLC_ERR_ENGINE_CLOSING);
        }

        slc_gate_stats_t gs_end{};
        SLC_CHECK(gate.stats(gs_end) == SLC_OK);
        SLC_CHECK(gs_end.used_bytes == 0);
        SLC_CHECK(gs_end.active_leases == 0);

        slc_lane_stats_t ls_end{};
        SLC_CHECK(lane.stats(ls_end) == SLC_OK);
        SLC_CHECK(ls_end.active_permits == 0);

        SLC_CHECK(lane.close() == SLC_OK);
        SLC_CHECK(gate.close() == SLC_OK);
        SLC_CHECK(eng.close() == SLC_OK);

        SLC_CHECK(post_cnt.destroyed.load(std::memory_order_acquire) ==
                  post_cnt.ok_posts.load(std::memory_order_acquire));
        SLC_CHECK(post_cnt.executed.load(std::memory_order_acquire) <=
                  post_cnt.destroyed.load(std::memory_order_acquire));
    }
}

/* Scenario C: Dedicated high-frequency concurrent lock-free get_stats invariant observer */
void run_scenario_c_lockfree_observer() {
    sluice::EngineOptions opts;
    opts.compute_threads(4);
    sluice::Engine eng;
    SLC_CHECK(sluice::Engine::create(opts, eng) == SLC_OK);

    sluice::ByteGate gate;
    SLC_CHECK(sluice::ByteGate::create(eng, 2048, 512, true, gate) == SLC_OK);

    sluice::ResourceLane lane;
    SLC_CHECK(sluice::ResourceLane::create(eng, 3, 1, nullptr, lane) == SLC_OK);

    constexpr uint32_t kTotal = 160;
    ChaosCommitSinkState sink_state{};
    sink_state.round = 0;
    sink_state.eng = &eng;

    sluice::OrderedCommitter committer;
    sink_state.committer = &committer;
    SLC_CHECK(sluice::OrderedCommitter::create(
                  eng, kTotal, 8u, chaos_commit_sink, destroy_chaos_artifact,
                  &sink_state, committer) == SLC_OK);

    sluice::TaskGroup grp;
    SLC_CHECK(sluice::TaskGroup::create(eng, SLC_LANE_FAST, 0, grp) == SLC_OK);

    std::atomic<bool> stop_observer{false};
    std::atomic<uint64_t> poll_count{0};
    std::thread observer([&]() {
        while (!stop_observer.load(std::memory_order_acquire)) {
            poll_invariants(eng, gate, lane, &committer, &grp);
            poll_count.fetch_add(1, std::memory_order_relaxed);
            std::this_thread::yield();
        }
    });

    for (uint32_t ord = 0; ord < kTotal; ++ord) {
        /* Use SLUICE_1.1 lock-free committer stats to pace ingress strictly within kWindow=8 */
        for (;;) {
            slc_committer_stats_t p_cs{};
            SLC_CHECK(committer.stats(p_cs) == SLC_OK);
            if (ord >= p_cs.next_commit_ord && (ord - p_cs.next_commit_ord) < 8u) {
                break;
            }
            std::this_thread::yield();
        }
        const slc_lane_class_t cls = ((ord % 3u) == 0u) ? SLC_LANE_SLOW : SLC_LANE_FAST;
        slc_err_t rc = grp.submit(ord, SLC_PRIO_P1_COMPUTE, [&, ord, cls]() noexcept {
            slc_lease_token_t tok = 0;
            SLC_CHECK(slc_gate_acquire_sync(gate.native_handle(), nullptr, ord, cls, 256, &tok) == SLC_OK);
            sluice::LeaseGuard lg(gate.native_handle(), tok);

            slc_err_t leaf_rc = SLC_OK;
            SLC_CHECK(slc_lane_run_sync(
                          lane.native_handle(), nullptr, ord, cls,
                          [](uint32_t, void*, void* lctx) noexcept -> slc_err_t {
                              auto* ln = static_cast<sluice::ResourceLane*>(lctx);
                              slc_lane_stats_t ls{};
                              SLC_CHECK(ln->stats(ls) == SLC_OK);
                              SLC_CHECK(ls.active_permits >= 1u && ls.active_permits <= ls.capacity_k);
                              return SLC_OK;
                          },
                          &lane, &leaf_rc) == SLC_OK);
            SLC_CHECK(leaf_rc == SLC_OK);
            lg.reset();

            auto* art = new ChaosArtifact{ord, 0u, false};
            SLC_CHECK(committer.submit(ord, art) == SLC_OK);
        });
        SLC_CHECK(rc == SLC_OK || rc == SLC_PENDING);
    }

    SLC_CHECK(grp.seal() == SLC_OK);
    SLC_CHECK(grp.wait_sync() == SLC_OK);
    SLC_CHECK(committer.wait_all() == SLC_OK);

    stop_observer.store(true, std::memory_order_release);
    observer.join();
    SLC_CHECK(poll_count.load(std::memory_order_relaxed) > 0u);

    slc_engine_stats_t es{};
    const auto active_deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(50);
    for (;;) {
        const bool expired = (std::chrono::steady_clock::now() >= active_deadline);
        SLC_CHECK(eng.stats(es) == SLC_OK);
        if (es.active_tasks == 0u || expired) {
            break;
        }
        std::this_thread::yield();
    }
    SLC_CHECK(es.worker_count == 4u);
    SLC_CHECK(es.active_tasks == 0u);
    SLC_CHECK(es.completed_tasks >= kTotal);

    slc_gate_stats_t gs{};
    SLC_CHECK(gate.stats(gs) == SLC_OK);
    SLC_CHECK(gs.used_bytes == 0);
    SLC_CHECK(gs.active_leases == 0u);
    SLC_CHECK(gs.total_grants == kTotal);

    slc_lane_stats_t ls{};
    SLC_CHECK(lane.stats(ls) == SLC_OK);
    SLC_CHECK(ls.active_permits == 0u);
    SLC_CHECK(ls.total_runs == kTotal);

    slc_committer_stats_t cs{};
    SLC_CHECK(committer.stats(cs) == SLC_OK);
    SLC_CHECK(cs.next_commit_ord == kTotal);
    SLC_CHECK(cs.buffered_items == 0u);
    SLC_CHECK(cs.failed == 0u);
    SLC_CHECK(cs.done == 1u);

    slc_group_stats_t grs{};
    SLC_CHECK(grp.stats(grs) == SLC_OK);
    SLC_CHECK(grs.state == 2u);
    SLC_CHECK(grs.submitted_tasks == kTotal);
    SLC_CHECK(grs.completed_tasks == kTotal);
    SLC_CHECK(grs.pending_ops == 0u);

    SLC_CHECK(grp.close() == SLC_OK);
    SLC_CHECK(committer.close() == SLC_OK);
    SLC_CHECK(lane.close() == SLC_OK);
    SLC_CHECK(gate.close() == SLC_OK);
    SLC_CHECK(eng.close() == SLC_OK);
}

} // namespace

int main() {
    run_scenario_a_chaos();
    run_scenario_b_close_race();
    run_scenario_c_lockfree_observer();
    std::printf("test_week3_chaos passed\n");
    return 0;
}
