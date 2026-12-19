#include "fuzz_harness.h"

#include <sluice/sluice_c.h>

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <map>
#include <memory>
#include <mutex>
#include <thread>
#include <vector>

namespace {

using sluice_fuzz::FuzzContext;
using sluice_fuzz::FuzzCursor;

void init_gate_stats(slc_gate_stats_t& st) noexcept {
    std::memset(&st, 0, sizeof(st));
    st.struct_size = static_cast<uint32_t>(sizeof(st));
    st.abi_version = SLC_GATE_STATS_ABI_VERSION;
}

void init_lane_stats(slc_lane_stats_t& st) noexcept {
    std::memset(&st, 0, sizeof(st));
    st.struct_size = static_cast<uint32_t>(sizeof(st));
    st.abi_version = SLC_LANE_STATS_ABI_VERSION;
}

struct GateLeaseModel {
    slc_lease_token_t token = 0u;
    slc_lane_class_t cls = SLC_LANE_FAST;
    int64_t bytes = 0;
};

struct GatePendingOp {
    slc_op_storage_t storage{};
    slc_op_t handle = nullptr;
    slc_lane_class_t cls = SLC_LANE_FAST;
    int64_t eff_bytes = 0;
    bool completed = false;
    bool live = false;
    uint64_t id = 0u;
};

struct GateOracle {
    FuzzContext* ctx = nullptr;
    std::map<slc_lease_token_t, GateLeaseModel> live_leases;
    std::map<uint64_t, std::unique_ptr<GatePendingOp>> pending_ops;
    std::vector<uint64_t> completed_ids;
    uint64_t next_id = 1u;

    int64_t sum_used() const noexcept {
        int64_t s = 0;
        for (const auto& kv : live_leases) {
            s += kv.second.bytes;
        }
        return s;
    }

    int64_t sum_used_slow() const noexcept {
        int64_t s = 0;
        for (const auto& kv : live_leases) {
            if (kv.second.cls == SLC_LANE_SLOW) {
                s += kv.second.bytes;
            }
        }
        return s;
    }

    void check_matches_stats(slc_gate_t gate) const {
        slc_gate_stats_t st;
        init_gate_stats(st);
        FUZZ_CHECK(*ctx, slc_gate_get_stats(gate, &st) == SLC_OK);

        const int64_t exp_used = sum_used();
        const int64_t exp_slow = sum_used_slow();
        uint64_t exp_q_fast = 0u;
        uint64_t exp_q_slow = 0u;
        int64_t exp_q_bytes = 0;
        for (const auto& kv : pending_ops) {
            if (kv.second->live && !kv.second->completed) {
                if (kv.second->cls == SLC_LANE_FAST) {
                    ++exp_q_fast;
                } else {
                    ++exp_q_slow;
                }
                exp_q_bytes += kv.second->eff_bytes;
            }
        }

        FUZZ_CHECK_MSG(*ctx, st.fast_reserve_bytes >= 0 && st.fast_reserve_bytes <= st.total_bytes,
                       "reserve invariant violated: reserve=%lld total=%lld",
                       static_cast<long long>(st.fast_reserve_bytes),
                       static_cast<long long>(st.total_bytes));
        FUZZ_CHECK_MSG(*ctx, st.used_bytes == exp_used,
                       "used_bytes mismatch: got=%lld expected=%lld",
                       static_cast<long long>(st.used_bytes),
                       static_cast<long long>(exp_used));
        FUZZ_CHECK_MSG(*ctx, st.used_slow_bytes == exp_slow,
                       "used_slow_bytes mismatch: got=%lld expected=%lld",
                       static_cast<long long>(st.used_slow_bytes),
                       static_cast<long long>(exp_slow));
        FUZZ_CHECK_MSG(*ctx, st.used_slow_bytes >= 0 && st.used_slow_bytes <= st.used_bytes,
                       "used_slow out of range: slow=%lld used=%lld",
                       static_cast<long long>(st.used_slow_bytes),
                       static_cast<long long>(st.used_bytes));
        FUZZ_CHECK_MSG(*ctx, st.active_leases == live_leases.size(),
                       "active_leases mismatch: got=%llu expected=%zu",
                       static_cast<unsigned long long>(st.active_leases),
                       live_leases.size());
        FUZZ_CHECK_MSG(*ctx, st.queued_fast == exp_q_fast,
                       "queued_fast mismatch: got=%llu expected=%llu",
                       static_cast<unsigned long long>(st.queued_fast),
                       static_cast<unsigned long long>(exp_q_fast));
        FUZZ_CHECK_MSG(*ctx, st.queued_slow == exp_q_slow,
                       "queued_slow mismatch: got=%llu expected=%llu",
                       static_cast<unsigned long long>(st.queued_slow),
                       static_cast<unsigned long long>(exp_q_slow));
        FUZZ_CHECK_MSG(*ctx, st.queued_bytes == exp_q_bytes,
                       "queued_bytes mismatch: got=%lld expected=%lld",
                       static_cast<long long>(st.queued_bytes),
                       static_cast<long long>(exp_q_bytes));
    }

    void reap_completed() {
        for (uint64_t id : completed_ids) {
            pending_ops.erase(id);
        }
        completed_ids.clear();
    }
};

struct GateCbCtx {
    GateOracle* oracle = nullptr;
    uint64_t op_id = 0u;
    slc_lane_class_t cls = SLC_LANE_FAST;
    int64_t eff_bytes = 0;
};

void phase1_gate_cb(void* raw_ctx, slc_err_t ec, slc_lease_token_t lease) {
    GateCbCtx* c = static_cast<GateCbCtx*>(raw_ctx);
    GateOracle* o = c->oracle;
    auto it = o->pending_ops.find(c->op_id);
    FUZZ_CHECK_MSG(*o->ctx, it != o->pending_ops.end(),
                   "callback for unknown op_id=%llu",
                   static_cast<unsigned long long>(c->op_id));
    FUZZ_CHECK_MSG(*o->ctx, !it->second->completed,
                   "double callback on op_id=%llu",
                   static_cast<unsigned long long>(c->op_id));
    it->second->completed = true;
    it->second->live = false;
    o->completed_ids.push_back(c->op_id);

    if (ec == SLC_OK) {
        FUZZ_CHECK_MSG(*o->ctx, lease != 0u, "SLC_OK with zero lease");
        FUZZ_CHECK_MSG(*o->ctx, o->live_leases.count(lease) == 0u,
                       "duplicate live lease token=0x%llx",
                       static_cast<unsigned long long>(lease));
        GateLeaseModel lm;
        lm.token = lease;
        lm.cls = c->cls;
        lm.bytes = it->second->eff_bytes;
        o->live_leases[lease] = lm;
    } else {
        FUZZ_CHECK_MSG(*o->ctx, lease == 0u, "error ec=%d with non-zero lease", static_cast<int>(ec));
    }
    delete c;
}

struct LegacyLaneOp {
    slc_op_storage_t storage{};
    slc_op_t handle = nullptr;
    bool completed = false;
    bool leaf_ran = false;
    uint64_t id = 0u;
};

struct LegacyLaneOracle {
    FuzzContext* ctx = nullptr;
    std::mutex mu;
    std::map<uint64_t, std::unique_ptr<LegacyLaneOp>> ops;
    std::vector<uint64_t> done_ids;
    uint64_t next_id = 1u;

    void reap() {
        std::lock_guard<std::mutex> lk(mu);
        for (uint64_t id : done_ids) {
            ops.erase(id);
        }
        done_ids.clear();
    }
};

struct LegacyLaneCbCtx {
    LegacyLaneOracle* oracle = nullptr;
    uint64_t id = 0u;
};

slc_err_t phase1_lane_leaf(uint32_t /*pid*/, void* /*pctx*/, void* raw_ctx) {
    LegacyLaneCbCtx* c = static_cast<LegacyLaneCbCtx*>(raw_ctx);
    std::lock_guard<std::mutex> lk(c->oracle->mu);
    auto it = c->oracle->ops.find(c->id);
    if (it != c->oracle->ops.end()) {
        it->second->leaf_ran = true;
    }
    return SLC_OK;
}

void phase1_lane_done(void* raw_ctx, slc_err_t op_ec, slc_err_t leaf_rc) {
    LegacyLaneCbCtx* c = static_cast<LegacyLaneCbCtx*>(raw_ctx);
    LegacyLaneOracle* o = c->oracle;
    {
        std::lock_guard<std::mutex> lk(o->mu);
        auto it = o->ops.find(c->id);
        FUZZ_CHECK_MSG(*o->ctx, it != o->ops.end(), "lane done for unknown op");
        FUZZ_CHECK_MSG(*o->ctx, !it->second->completed, "double lane done callback");
        if (op_ec == SLC_OK) {
            FUZZ_CHECK_MSG(*o->ctx, leaf_rc == SLC_OK, "unexpected leaf_rc=%d", static_cast<int>(leaf_rc));
        }
        it->second->completed = true;
        o->done_ids.push_back(c->id);
    }
    delete c;
}

void run_phase1_exact_oracle(FuzzCursor& cursor, FuzzContext& ctx, uint64_t steps) {
    slc_engine_options_t eopts;
    FUZZ_CHECK(ctx, slc_engine_options_init(&eopts, sizeof(eopts)) == SLC_OK);
    eopts.compute_threads = 1u;
    slc_engine_t eng = nullptr;
    FUZZ_CHECK(ctx, slc_engine_create(&eopts, &eng) == SLC_OK);

    const bool clamp = cursor.next_bool();
    int64_t total_budget = cursor.range_i64(8, 32);
    int64_t reserve = cursor.range_i64(0, total_budget / 2);

    slc_gate_options_t gopts;
    FUZZ_CHECK(ctx, slc_gate_options_init(&gopts, sizeof(gopts)) == SLC_OK);
    gopts.total_bytes = total_budget;
    gopts.fast_reserve_bytes = reserve;
    gopts.clamp_oversized = clamp ? 1u : 0u;
    gopts.deadline_mode = SLC_DEADLINE_MODE_LAZY;
    gopts.prealloc_lease_slots = 64u;

    slc_gate_t gate = nullptr;
    FUZZ_CHECK(ctx, slc_gate_create_ex(eng, &gopts, &gate) == SLC_OK);

    /* Token-mode ResourceLane + CQ */
    const uint32_t cap_k = cursor.range_u32(2u, 6u);
    const uint32_t init_lim = cursor.range_u32(1u, cap_k);
    const uint32_t init_res = cursor.range_u32(0u, init_lim - 1u);

    slc_cq_options_t cqopts;
    FUZZ_CHECK(ctx, slc_cq_options_init(&cqopts, sizeof(cqopts)) == SLC_OK);
    slc_cq_t tok_cq = nullptr;
    FUZZ_CHECK(ctx, slc_cq_create(&cqopts, &tok_cq) == SLC_OK);

    slc_lane_options_t tlopts;
    FUZZ_CHECK(ctx, slc_lane_options_init(&tlopts, sizeof(tlopts)) == SLC_OK);
    tlopts.capacity_k = cap_k;
    tlopts.fast_reserve_k = init_res;
    tlopts.deadline_mode = SLC_DEADLINE_MODE_LAZY;
    tlopts.flags = SLC_LANE_FLAG_PERMIT_TOKEN;
    slc_lane_t tok_lane = nullptr;
    FUZZ_CHECK(ctx, slc_lane_create_ex(eng, &tlopts, &tok_lane) == SLC_OK);
    FUZZ_CHECK(ctx, slc_lane_set_limit(tok_lane, init_lim, init_res) == SLC_OK);

    /* Legacy ResourceLane */
    slc_lane_options_t llopts;
    FUZZ_CHECK(ctx, slc_lane_options_init(&llopts, sizeof(llopts)) == SLC_OK);
    llopts.capacity_k = cursor.range_u32(1u, 4u);
    llopts.fast_reserve_k = 0u;
    llopts.deadline_mode = SLC_DEADLINE_MODE_LAZY;
    slc_lane_t leg_lane = nullptr;
    FUZZ_CHECK(ctx, slc_lane_create_ex(eng, &llopts, &leg_lane) == SLC_OK);

    GateOracle goracle;
    goracle.ctx = &ctx;

    std::map<slc_permit_token_t, uint32_t> live_permits;
    struct PendingTokOp {
        slc_op_storage_t storage{};
        slc_op_t handle = nullptr;
    };
    std::map<uint64_t, std::unique_ptr<PendingTokOp>> pending_tok_ops;
    uint64_t next_tok_tag = 1u;

    LegacyLaneOracle loracle;
    loracle.ctx = &ctx;

    auto drain_tok_cq = [&]() {
        slc_cq_event_t evs[16];
        for (int iter = 0; iter < 64; ++iter) {
            uint32_t flags = 0u;
            const size_t n = slc_cq_drain(tok_cq, evs, 16u, &flags);
            for (size_t i = 0u; i < n; ++i) {
                FUZZ_CHECK(ctx, evs[i].kind == SLC_CQ_EVENT_LANE_PERMIT);
                pending_tok_ops.erase(evs[i].user_tag);
                if (evs[i].op_ec == SLC_OK) {
                    slc_lane_permit_t p{};
                    FUZZ_CHECK(ctx, slc_cq_event_extract_permit(&evs[i], &p) == SLC_OK);
                    FUZZ_CHECK_MSG(ctx, p.token != 0u && live_permits.count(p.token) == 0u,
                                   "duplicate/zero permit token");
                    live_permits[p.token] = p.permit_id;
                }
            }
            if (n == 0u && (flags & SLC_CQ_FLAG_MORE) == 0u) {
                break;
            }
        }
    };

    auto check_tok_lane_stats = [&]() {
        drain_tok_cq();
        slc_lane_stats_t lst;
        init_lane_stats(lst);
        FUZZ_CHECK(ctx, slc_lane_get_stats(tok_lane, &lst) == SLC_OK);
        FUZZ_CHECK_MSG(ctx, lst.fast_reserve_k <= lst.active_limit_k &&
                                lst.active_limit_k <= lst.capacity_k,
                       "lane limit invariant violated: res=%u lim=%u cap=%u",
                       lst.fast_reserve_k, lst.active_limit_k, lst.capacity_k);
        FUZZ_CHECK_MSG(ctx, lst.active_permits == live_permits.size(),
                       "active_permits mismatch: got=%u expected=%zu",
                       lst.active_permits, live_permits.size());
        FUZZ_CHECK_MSG(ctx, lst.queued_fast + lst.queued_slow == pending_tok_ops.size(),
                       "tok lane queued mismatch: %llu+%llu != %zu",
                       static_cast<unsigned long long>(lst.queued_fast),
                       static_cast<unsigned long long>(lst.queued_slow),
                       pending_tok_ops.size());
    };

    for (uint64_t step = 0u; step < steps; ++step) {
        ctx.step = step;
        const uint32_t op = cursor.range_u32(0u, 11u);

        if (op == 0u) {
            /* Gate try_acquire */
            const slc_lane_class_t cls = cursor.next_bool() ? SLC_LANE_FAST : SLC_LANE_SLOW;
            const int64_t req = cursor.range_i64(0, total_budget + 8);
            slc_lease_token_t lease = 0u;
            const slc_err_t rc = slc_gate_try_acquire(
                gate, nullptr, static_cast<uint32_t>(step), cls, req, &lease);
            ctx.trace("gate try_acq cls=%u req=%lld -> %d tok=0x%llx",
                      static_cast<unsigned>(cls), static_cast<long long>(req),
                      static_cast<int>(rc), static_cast<unsigned long long>(lease));
            if (rc == SLC_OK) {
                const int64_t eff = clamp ? std::min(req, total_budget) : req;
                FUZZ_CHECK(ctx, lease != 0u && goracle.live_leases.count(lease) == 0u);
                goracle.live_leases[lease] = GateLeaseModel{lease, cls, eff};
            } else {
                FUZZ_CHECK(ctx, lease == 0u);
            }
        } else if (op == 1u) {
            /* Gate acquire_async_ex (callback mode) */
            const slc_lane_class_t cls = cursor.next_bool() ? SLC_LANE_FAST : SLC_LANE_SLOW;
            const int64_t req = cursor.range_i64(1, total_budget + 6);
            const int64_t eff = clamp ? std::min(req, total_budget) : req;
            auto node = std::make_unique<GatePendingOp>();
            node->cls = cls;
            node->eff_bytes = eff;
            node->id = goracle.next_id++;
            GateCbCtx* cb_ctx = new GateCbCtx{&goracle, node->id, cls, eff};
            slc_op_attrs_t attrs;
            FUZZ_CHECK(ctx, slc_op_attrs_init(&attrs, sizeof(attrs)) == SLC_OK);
            attrs.priority_key = cursor.range_u64(0u, 100u);
            slc_lease_token_t lease = 0u;
            slc_op_t handle = nullptr;
            const slc_err_t rc = slc_gate_acquire_async_ex(
                gate, nullptr, static_cast<uint32_t>(step), cls, req,
                &attrs, &node->storage, phase1_gate_cb, cb_ctx, &lease, &handle);
            ctx.trace("gate acq_async cls=%u req=%lld -> %d",
                      static_cast<unsigned>(cls), static_cast<long long>(req),
                      static_cast<int>(rc));
            if (rc == SLC_OK) {
                FUZZ_CHECK(ctx, lease != 0u && goracle.live_leases.count(lease) == 0u);
                goracle.live_leases[lease] = GateLeaseModel{lease, cls, eff};
                delete cb_ctx;
            } else if (rc == SLC_PENDING) {
                node->handle = handle;
                node->live = true;
                const uint64_t id = node->id;
                goracle.pending_ops[id] = std::move(node);
            } else {
                FUZZ_CHECK(ctx, lease == 0u && handle == nullptr);
                delete cb_ctx;
            }
        } else if (op == 2u && !goracle.live_leases.empty()) {
            /* Gate release */
            auto it = goracle.live_leases.begin();
            std::advance(it, static_cast<ptrdiff_t>(
                                 cursor.range_u32(0u, static_cast<uint32_t>(goracle.live_leases.size() - 1u))));
            const slc_lease_token_t tok = it->first;
            goracle.live_leases.erase(it);
            ctx.trace("gate release tok=0x%llx", static_cast<unsigned long long>(tok));
            FUZZ_CHECK(ctx, slc_gate_release(gate, tok) == SLC_OK);
            /* Stale token release must be rejected */
            FUZZ_CHECK(ctx, slc_gate_release(gate, tok) == SLC_ERR_INVALID_ARG);
            goracle.reap_completed();
        } else if (op == 3u && !goracle.live_leases.empty()) {
            /* Gate shrink_lease */
            auto it = goracle.live_leases.begin();
            std::advance(it, static_cast<ptrdiff_t>(
                                 cursor.range_u32(0u, static_cast<uint32_t>(goracle.live_leases.size() - 1u))));
            const slc_lease_token_t tok = it->first;
            const int64_t cur_b = it->second.bytes;
            const int64_t new_b = cursor.range_i64(-2, cur_b + 4);
            const slc_err_t rc = slc_gate_shrink_lease(gate, tok, new_b);
            ctx.trace("gate shrink tok=0x%llx %lld->%lld rc=%d",
                      static_cast<unsigned long long>(tok),
                      static_cast<long long>(cur_b),
                      static_cast<long long>(new_b),
                      static_cast<int>(rc));
            if (new_b < 0 || new_b > cur_b) {
                FUZZ_CHECK(ctx, rc == SLC_ERR_INVALID_ARG);
            } else {
                FUZZ_CHECK(ctx, rc == SLC_OK);
                it->second.bytes = new_b;
            }
            goracle.reap_completed();
        } else if (op == 4u && !goracle.live_leases.empty()) {
            /* Gate try_resize_lease (FAST/SLOW/KEEP) */
            auto it = goracle.live_leases.begin();
            std::advance(it, static_cast<ptrdiff_t>(
                                 cursor.range_u32(0u, static_cast<uint32_t>(goracle.live_leases.size() - 1u))));
            const slc_lease_token_t tok = it->first;
            const uint32_t ck = cursor.range_u32(0u, 2u);
            const slc_lane_class_t new_cls =
                (ck == 0u) ? SLC_LANE_FAST : ((ck == 1u) ? SLC_LANE_SLOW : SLC_LANE_KEEP);
            const int64_t new_b = cursor.range_i64(0, total_budget + 4);
            const slc_err_t rc = slc_gate_try_resize_lease(gate, tok, new_cls, new_b);
            ctx.trace("gate resize tok=0x%llx cls=%u bytes=%lld -> %d",
                      static_cast<unsigned long long>(tok),
                      static_cast<unsigned>(new_cls),
                      static_cast<long long>(new_b),
                      static_cast<int>(rc));
            if (rc == SLC_OK) {
                it->second.bytes = new_b;
                if (new_cls != SLC_LANE_KEEP) {
                    it->second.cls = new_cls;
                }
            }
            goracle.reap_completed();
        } else if (op == 5u) {
            /* Gate set_budget (keep track of clamped pending eff_bytes) */
            const int64_t new_tot = cursor.range_i64(4, 36);
            const int64_t new_res = cursor.range_i64(0, new_tot);
            ctx.trace("gate set_budget %lld/%lld -> %lld/%lld",
                      static_cast<long long>(total_budget),
                      static_cast<long long>(reserve),
                      static_cast<long long>(new_tot),
                      static_cast<long long>(new_res));
            if (clamp && new_tot < total_budget) {
                for (auto& kv : goracle.pending_ops) {
                    if (kv.second->live && kv.second->eff_bytes > new_tot) {
                        kv.second->eff_bytes = new_tot;
                    }
                }
            }
            FUZZ_CHECK(ctx, slc_gate_set_budget(gate, new_tot, new_res) == SLC_OK);
            total_budget = new_tot;
            reserve = new_res;
            goracle.reap_completed();
        } else if (op == 6u && !goracle.pending_ops.empty()) {
            /* Gate op_cancel */
            auto it = goracle.pending_ops.begin();
            std::advance(it, static_cast<ptrdiff_t>(
                                 cursor.range_u32(0u, static_cast<uint32_t>(goracle.pending_ops.size() - 1u))));
            slc_op_t h = it->second->handle;
            ctx.trace("gate op_cancel id=%llu", static_cast<unsigned long long>(it->first));
            (void)slc_op_cancel(h);
            goracle.reap_completed();
        } else if (op == 7u) {
            /* Token-mode lane try_acquire_permit */
            const slc_lane_class_t cls = cursor.next_bool() ? SLC_LANE_FAST : SLC_LANE_SLOW;
            slc_lane_permit_t p{};
            const slc_err_t rc = slc_lane_try_acquire_permit(
                tok_lane, nullptr, static_cast<uint32_t>(step), cls, &p);
            if (rc == SLC_OK) {
                FUZZ_CHECK(ctx, p.token != 0u && live_permits.count(p.token) == 0u);
                live_permits[p.token] = p.permit_id;
            }
        } else if (op == 8u) {
            /* Token-mode lane acquire_permit_async */
            const slc_lane_class_t cls = cursor.next_bool() ? SLC_LANE_FAST : SLC_LANE_SLOW;
            const uint64_t tag = next_tok_tag++;
            auto pto = std::make_unique<PendingTokOp>();
            slc_op_attrs_t attrs;
            FUZZ_CHECK(ctx, slc_op_attrs_init(&attrs, sizeof(attrs)) == SLC_OK);
            attrs.cq_or_null = tok_cq;
            attrs.user_tag = tag;
            attrs.priority_key = cursor.range_u64(0u, 50u);
            slc_lane_permit_t p{};
            slc_op_t h = nullptr;
            const slc_err_t rc = slc_lane_acquire_permit_async(
                tok_lane, nullptr, static_cast<uint32_t>(step), cls,
                &attrs, &pto->storage, nullptr, &p, &h);
            if (rc == SLC_OK) {
                FUZZ_CHECK(ctx, p.token != 0u && live_permits.count(p.token) == 0u);
                live_permits[p.token] = p.permit_id;
            } else if (rc == SLC_PENDING) {
                pto->handle = h;
                pending_tok_ops[tag] = std::move(pto);
            }
        } else if (op == 9u && !live_permits.empty()) {
            /* Token-mode lane release_permit */
            auto it = live_permits.begin();
            std::advance(it, static_cast<ptrdiff_t>(
                                 cursor.range_u32(0u, static_cast<uint32_t>(live_permits.size() - 1u))));
            const slc_permit_token_t tok = it->first;
            live_permits.erase(it);
            FUZZ_CHECK(ctx, slc_lane_release_permit(tok_lane, tok) == SLC_OK);
            /* Duplicate release rejected */
            FUZZ_CHECK(ctx, slc_lane_release_permit(tok_lane, tok) == SLC_ERR_INVALID_ARG);
            drain_tok_cq();
        } else if (op == 10u) {
            /* Token-mode lane set_limit */
            const uint32_t new_lim = cursor.range_u32(1u, cap_k);
            const uint32_t new_res = cursor.range_u32(0u, new_lim);
            FUZZ_CHECK(ctx, slc_lane_set_limit(tok_lane, new_lim, new_res) == SLC_OK);
            drain_tok_cq();
        } else {
            /* Legacy lane async_prio: insert into loracle.ops under mutex BEFORE submit
             * so worker-thread leaf_fn / done_cb always observe the registered entry. */
            const slc_lane_class_t cls = cursor.next_bool() ? SLC_LANE_FAST : SLC_LANE_SLOW;
            auto lop = std::make_unique<LegacyLaneOp>();
            const uint64_t id = loracle.next_id++;
            lop->id = id;
            slc_op_storage_t* stor_ptr = &lop->storage;
            LegacyLaneCbCtx* cb_ctx = new LegacyLaneCbCtx{&loracle, id};
            {
                std::lock_guard<std::mutex> lk(loracle.mu);
                loracle.ops[id] = std::move(lop);
            }
            slc_err_t leaf_rc = SLC_OK;
            slc_op_t h = nullptr;
            const slc_err_t rc = slc_lane_run_async_prio(
                leg_lane, nullptr, static_cast<uint32_t>(step), cls,
                cursor.range_u64(0u, 32u),
                stor_ptr, phase1_lane_leaf, cb_ctx,
                phase1_lane_done, cb_ctx, &leaf_rc, &h);
            if (rc == SLC_PENDING) {
                std::lock_guard<std::mutex> lk(loracle.mu);
                auto it = loracle.ops.find(id);
                if (it != loracle.ops.end()) {
                    it->second->handle = h;
                }
            } else {
                {
                    std::lock_guard<std::mutex> lk(loracle.mu);
                    loracle.ops.erase(id);
                }
                delete cb_ctx;
            }
            loracle.reap();
        }

        goracle.check_matches_stats(gate);
        check_tok_lane_stats();
    }

    /* Clean drain of all remaining live leases, queued ops, and permits */
    while (!goracle.live_leases.empty()) {
        const slc_lease_token_t tok = goracle.live_leases.begin()->first;
        goracle.live_leases.erase(goracle.live_leases.begin());
        FUZZ_CHECK(ctx, slc_gate_release(gate, tok) == SLC_OK);
        goracle.reap_completed();
    }
    while (!goracle.pending_ops.empty()) {
        slc_op_t h = goracle.pending_ops.begin()->second->handle;
        (void)slc_op_cancel(h);
        goracle.reap_completed();
    }
    goracle.check_matches_stats(gate);

    while (!pending_tok_ops.empty()) {
        slc_op_t h = pending_tok_ops.begin()->second->handle;
        (void)slc_op_cancel(h);
        drain_tok_cq();
    }
    while (!live_permits.empty()) {
        const slc_permit_token_t tok = live_permits.begin()->first;
        live_permits.erase(live_permits.begin());
        FUZZ_CHECK(ctx, slc_lane_release_permit(tok_lane, tok) == SLC_OK);
        drain_tok_cq();
    }
    check_tok_lane_stats();

    for (;;) {
        slc_op_t h = nullptr;
        bool has_op = false;
        {
            std::lock_guard<std::mutex> lk(loracle.mu);
            for (uint64_t id : loracle.done_ids) {
                loracle.ops.erase(id);
            }
            loracle.done_ids.clear();
            if (loracle.ops.empty()) {
                break;
            }
            has_op = true;
            h = loracle.ops.begin()->second->handle;
        }
        if (has_op && h != nullptr) {
            if (!slc_op_cancel(h)) {
                std::this_thread::yield();
            }
        } else {
            std::this_thread::yield();
        }
    }

    FUZZ_CHECK(ctx, slc_gate_destroy(gate) == SLC_OK);
    FUZZ_CHECK(ctx, slc_lane_destroy(tok_lane) == SLC_OK);
    FUZZ_CHECK(ctx, slc_lane_destroy(leg_lane) == SLC_OK);
    FUZZ_CHECK(ctx, slc_cq_close(tok_cq) == SLC_OK);
    FUZZ_CHECK(ctx, slc_cq_destroy(tok_cq) == SLC_OK);
    FUZZ_CHECK(ctx, slc_engine_destroy(eng, 5000u) == SLC_OK);
}

struct MtGateCtx {
    std::atomic<bool> done{false};
    std::atomic<slc_err_t> ec{SLC_OK};
    std::atomic<slc_lease_token_t> lease{0u};
};

void mt_gate_cb(void* raw_ctx, slc_err_t ec, slc_lease_token_t lease) {
    MtGateCtx* c = static_cast<MtGateCtx*>(raw_ctx);
    c->ec.store(ec, std::memory_order_relaxed);
    c->lease.store(lease, std::memory_order_relaxed);
    c->done.store(true, std::memory_order_release);
}

void run_phase2_mt_soak(FuzzCursor& cursor, FuzzContext& ctx, uint64_t ops_per_thread) {
    slc_engine_options_t eopts;
    FUZZ_CHECK(ctx, slc_engine_options_init(&eopts, sizeof(eopts)) == SLC_OK);
    eopts.compute_threads = 2u;
    slc_engine_t eng = nullptr;
    FUZZ_CHECK(ctx, slc_engine_create(&eopts, &eng) == SLC_OK);

    slc_gate_options_t gopts;
    FUZZ_CHECK(ctx, slc_gate_options_init(&gopts, sizeof(gopts)) == SLC_OK);
    gopts.total_bytes = 24;
    gopts.fast_reserve_bytes = 6;
    gopts.clamp_oversized = 1u;
    gopts.deadline_mode = SLC_DEADLINE_MODE_ACTIVE;
    gopts.prealloc_lease_slots = 64u;
    slc_gate_t gate = nullptr;
    FUZZ_CHECK(ctx, slc_gate_create_ex(eng, &gopts, &gate) == SLC_OK);

    slc_lane_options_t tlopts;
    FUZZ_CHECK(ctx, slc_lane_options_init(&tlopts, sizeof(tlopts)) == SLC_OK);
    tlopts.capacity_k = 4u;
    tlopts.fast_reserve_k = 1u;
    tlopts.deadline_mode = SLC_DEADLINE_MODE_ACTIVE;
    tlopts.flags = SLC_LANE_FLAG_PERMIT_TOKEN;
    slc_lane_t tok_lane = nullptr;
    FUZZ_CHECK(ctx, slc_lane_create_ex(eng, &tlopts, &tok_lane) == SLC_OK);

    std::vector<std::thread> workers;
    workers.reserve(4u);
    for (int t = 0; t < 4; ++t) {
        const uint64_t tseed = cursor.fork_child_seed(UINT64_C(0xA000) + static_cast<uint64_t>(t));
        workers.emplace_back([&, tseed, t]() {
            FuzzCursor rng(tseed);
            for (uint64_t i = 0u; i < ops_per_thread; ++i) {
                /* Lock-free stats invariants checked continuously under contention */
                slc_gate_stats_t gst;
                init_gate_stats(gst);
                FUZZ_CHECK(ctx, slc_gate_get_stats(gate, &gst) == SLC_OK);
                FUZZ_CHECK_MSG(ctx, gst.fast_reserve_bytes >= 0 &&
                                        gst.fast_reserve_bytes <= gst.total_bytes,
                               "MT gate reserve invariant violated");
                /* Note: (total_bytes, fast_reserve_bytes) is double-buffered consistent;
                 * used_bytes and used_slow_bytes are independent relaxed point-in-time counters
                 * per sluice_c.h, so only non-negativity holds mid-flight (exact == 0 checked at quiesce). */
                FUZZ_CHECK_MSG(ctx, gst.used_bytes >= 0 && gst.used_slow_bytes >= 0,
                               "MT gate negative usage: used=%lld slow=%lld",
                               static_cast<long long>(gst.used_bytes),
                               static_cast<long long>(gst.used_slow_bytes));

                slc_lane_stats_t lst;
                init_lane_stats(lst);
                FUZZ_CHECK(ctx, slc_lane_get_stats(tok_lane, &lst) == SLC_OK);
                FUZZ_CHECK_MSG(ctx, lst.fast_reserve_k <= lst.active_limit_k &&
                                        lst.active_limit_k <= lst.capacity_k,
                               "MT lane limit invariant violated");

                const uint32_t act = rng.range_u32(0u, 5u);
                if (act <= 1u) {
                    /* Gate acquire_async_ex with short ACTIVE deadline + resize + release */
                    slc_op_storage_t stor;
                    MtGateCtx gctx;
                    slc_op_attrs_t attrs;
                    FUZZ_CHECK(ctx, slc_op_attrs_init(&attrs, sizeof(attrs)) == SLC_OK);
                    attrs.queue_deadline_ms = rng.chance_pct(40u)
                                                  ? static_cast<uint64_t>(rng.range_u32(1u, 5u))
                                                  : 0u;
                    slc_lease_token_t lease = 0u;
                    slc_op_t op = nullptr;
                    const slc_lane_class_t cls = rng.next_bool() ? SLC_LANE_FAST : SLC_LANE_SLOW;
                    const slc_err_t rc = slc_gate_acquire_async_ex(
                        gate, nullptr, static_cast<uint32_t>(i), cls,
                        rng.range_i64(1, 20), &attrs, &stor, mt_gate_cb, &gctx, &lease, &op);
                    if (rc == SLC_PENDING && op != nullptr) {
                        if (rng.chance_pct(50u)) {
                            (void)slc_op_cancel(op);
                        }
                        while (!gctx.done.load(std::memory_order_acquire)) {
                            std::this_thread::yield();
                        }
                        if (gctx.ec.load(std::memory_order_relaxed) == SLC_OK) {
                            lease = gctx.lease.load(std::memory_order_relaxed);
                        }
                    }
                    if (lease != 0u) {
                        if (rng.next_bool()) {
                            (void)slc_gate_try_resize_lease(
                                gate, lease,
                                rng.next_bool() ? SLC_LANE_FAST : SLC_LANE_SLOW,
                                rng.range_i64(0, 16));
                        }
                        if (rng.next_bool()) {
                            (void)slc_gate_shrink_lease(gate, lease, 0);
                        }
                        FUZZ_CHECK(ctx, slc_gate_release(gate, lease) == SLC_OK);
                    }
                } else if (act == 2u) {
                    /* Gate try_acquire + release */
                    slc_lease_token_t lease = 0u;
                    if (slc_gate_try_acquire(
                            gate, nullptr, static_cast<uint32_t>(i),
                            rng.next_bool() ? SLC_LANE_FAST : SLC_LANE_SLOW,
                            rng.range_i64(1, 16), &lease) == SLC_OK) {
                        FUZZ_CHECK(ctx, slc_gate_release(gate, lease) == SLC_OK);
                    }
                } else if (act == 3u && t == 0) {
                    /* Concurrent set_budget */
                    const int64_t tot = rng.range_i64(8, 32);
                    const int64_t res = rng.range_i64(0, tot);
                    FUZZ_CHECK(ctx, slc_gate_set_budget(gate, tot, res) == SLC_OK);
                } else if (act == 4u) {
                    /* Token-mode lane try_acquire_permit / release_permit */
                    slc_lane_permit_t p{};
                    if (slc_lane_try_acquire_permit(
                            tok_lane, nullptr, static_cast<uint32_t>(i),
                            rng.next_bool() ? SLC_LANE_FAST : SLC_LANE_SLOW,
                            &p) == SLC_OK) {
                        FUZZ_CHECK(ctx, slc_lane_release_permit(tok_lane, p.token) == SLC_OK);
                    }
                } else if (t == 1) {
                    /* Concurrent set_limit */
                    const uint32_t lim = rng.range_u32(1u, 4u);
                    const uint32_t res = rng.range_u32(0u, lim);
                    FUZZ_CHECK(ctx, slc_lane_set_limit(tok_lane, lim, res) == SLC_OK);
                }
            }
        });
    }

    for (std::thread& w : workers) {
        w.join();
    }

    /* Post-quiesce zero-leak verification */
    slc_gate_stats_t gst;
    init_gate_stats(gst);
    FUZZ_CHECK(ctx, slc_gate_get_stats(gate, &gst) == SLC_OK);
    FUZZ_CHECK_MSG(ctx, gst.used_bytes == 0 && gst.used_slow_bytes == 0 &&
                            gst.active_leases == 0u && gst.queued_fast == 0u &&
                            gst.queued_slow == 0u,
                   "gate leak at quiesce: used=%lld slow=%lld leases=%llu qf=%llu qs=%llu",
                   static_cast<long long>(gst.used_bytes),
                   static_cast<long long>(gst.used_slow_bytes),
                   static_cast<unsigned long long>(gst.active_leases),
                   static_cast<unsigned long long>(gst.queued_fast),
                   static_cast<unsigned long long>(gst.queued_slow));

    slc_lane_stats_t lst;
    init_lane_stats(lst);
    FUZZ_CHECK(ctx, slc_lane_get_stats(tok_lane, &lst) == SLC_OK);
    FUZZ_CHECK_MSG(ctx, lst.active_permits == 0u && lst.queued_fast == 0u && lst.queued_slow == 0u,
                   "lane leak at quiesce: permits=%u qf=%llu qs=%llu",
                   lst.active_permits,
                   static_cast<unsigned long long>(lst.queued_fast),
                   static_cast<unsigned long long>(lst.queued_slow));

    FUZZ_CHECK(ctx, slc_gate_destroy(gate) == SLC_OK);
    FUZZ_CHECK(ctx, slc_lane_destroy(tok_lane) == SLC_OK);
    FUZZ_CHECK(ctx, slc_engine_destroy(eng, 5000u) == SLC_OK);
}

void run_fuzz(FuzzCursor& cursor, FuzzContext& ctx, uint64_t steps) {
    const uint64_t p1_steps = std::max<uint64_t>(16u, (steps * 3u) / 4u);
    const uint64_t p2_ops = std::max<uint64_t>(16u, steps / 4u);
    run_phase1_exact_oracle(cursor, ctx, p1_steps);
    run_phase2_mt_soak(cursor, ctx, p2_ops);
}

} // namespace

SLUICE_FUZZ_ENTRYPOINT("gate_lane",
                       UINT64_C(0x6A7E1A4E00000001),
                       200u,
                       3u,
                       run_fuzz)
