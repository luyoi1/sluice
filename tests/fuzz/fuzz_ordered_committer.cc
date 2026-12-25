#include "fuzz_harness.h"

#include <sluice/sluice_c.h>

#include <algorithm>
#include <atomic>
#include <chrono>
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

struct Artifact {
    uint64_t ord = 0u;
    uint64_t magic = UINT64_C(0xA171FAC7C0117E21);
    std::atomic<uint32_t> lib_destroyed{0u};
    std::atomic<uint32_t> host_owned{0u};
    std::atomic<uint32_t> sink_calls{0u};
};

struct OracleState {
    FuzzContext* ctx = nullptr;
    FuzzCursor* rng = nullptr;
    uint32_t drain_mode = SLC_COMMITTER_DRAIN_MANUAL_PULL;
    bool inject_sink_faults = false;
    bool inject_busy = false;
    bool inject_invalid_pos = false;
    bool inject_fork_err_from_sink = false;

    std::mutex mu;
    uint64_t next_expected_commit = 0u;
    bool fatal_triggered = false;
    slc_err_t raw_fatal_rc = SLC_OK;
    slc_err_t expected_fatal_rc = SLC_OK;
    uint64_t fatal_ord = 0u;
    std::vector<uint64_t> committed_order;
    std::vector<Artifact*> owned_by_host;

    /* For deterministic MANUAL_PULL head-retention verification */
    bool expect_retry_head = false;
    uint64_t expected_retry_ord = 0u;
    uint32_t busy_inject_budget = 0u;
    uint32_t fault_countdown = 0u;
    bool fault_armed = false;
    slc_err_t armed_fault_rc = SLC_OK;
};

static slc_err_t fuzz_sink64(uint64_t ordinal, void* raw_art, void* raw_ctx) {
    OracleState* st = static_cast<OracleState*>(raw_ctx);
    Artifact* art = static_cast<Artifact*>(raw_art);

    /* Context flags check: sink_fn must run with IN_CALLBACK | IN_COMMITTER_CB */
    const uint32_t tflags = slc_thread_context_flags();
    FUZZ_CHECK_MSG(*st->ctx,
                   (tflags & (SLC_THREAD_CTX_IN_CALLBACK | SLC_THREAD_CTX_IN_COMMITTER_CB)) ==
                       (SLC_THREAD_CTX_IN_CALLBACK | SLC_THREAD_CTX_IN_COMMITTER_CB),
                   "unexpected thread ctx flags=0x%x in sink64", tflags);

    FUZZ_CHECK_MSG(*st->ctx, art != nullptr, "NULL artifact at ord=%llu",
                   static_cast<unsigned long long>(ordinal));
    FUZZ_CHECK_MSG(*st->ctx, art->magic == UINT64_C(0xA171FAC7C0117E21),
                   "corrupt artifact magic at ord=%llu",
                   static_cast<unsigned long long>(ordinal));
    FUZZ_CHECK_MSG(*st->ctx, art->ord == ordinal,
                   "artifact ord mismatch: art->ord=%llu sink_ord=%llu",
                   static_cast<unsigned long long>(art->ord),
                   static_cast<unsigned long long>(ordinal));
    FUZZ_CHECK_MSG(*st->ctx, art->lib_destroyed.load(std::memory_order_acquire) == 0u,
                   "artifact destroyed before sink at ord=%llu",
                   static_cast<unsigned long long>(ordinal));
    FUZZ_CHECK_MSG(*st->ctx, art->host_owned.load(std::memory_order_acquire) == 0u,
                   "artifact double-handed-off before sink at ord=%llu",
                   static_cast<unsigned long long>(ordinal));
    art->sink_calls.fetch_add(1u, std::memory_order_relaxed);

    slc_err_t decision = SLC_OK;
    {
        std::lock_guard<std::mutex> lk(st->mu);
        FUZZ_CHECK_MSG(*st->ctx, !st->fatal_triggered,
                       "sink called after fatal error at ord=%llu",
                       static_cast<unsigned long long>(ordinal));
        FUZZ_CHECK_MSG(*st->ctx, ordinal == st->next_expected_commit,
                       "out-of-order commit: got=%llu expected=%llu",
                       static_cast<unsigned long long>(ordinal),
                       static_cast<unsigned long long>(st->next_expected_commit));
        if (st->expect_retry_head) {
            FUZZ_CHECK_MSG(*st->ctx, ordinal == st->expected_retry_ord,
                           "BUSY retry head changed: got=%llu expected=%llu",
                           static_cast<unsigned long long>(ordinal),
                           static_cast<unsigned long long>(st->expected_retry_ord));
            st->expect_retry_head = false;
        }

        if (st->drain_mode == SLC_COMMITTER_DRAIN_MANUAL_PULL &&
            st->inject_busy && st->busy_inject_budget > 0u) {
            --st->busy_inject_budget;
            st->expect_retry_head = true;
            st->expected_retry_ord = ordinal;
            return SLC_ERR_BUSY;
        }

        if (st->fault_armed) {
            if (st->fault_countdown == 0u) {
                st->fault_armed = false;
                st->fatal_triggered = true;
                st->raw_fatal_rc = st->armed_fault_rc;
                st->expected_fatal_rc =
                    (st->armed_fault_rc > 0) ? SLC_ERR_INTERNAL : st->armed_fault_rc;
                st->fatal_ord = ordinal;
                return st->armed_fault_rc;
            }
            --st->fault_countdown;
        }

        if (st->drain_mode == SLC_COMMITTER_DRAIN_MANUAL_PULL &&
            ((ordinal & 3u) == 1u)) {
            const uint32_t prev_own =
                art->host_owned.fetch_add(1u, std::memory_order_release);
            FUZZ_CHECK_MSG(*st->ctx, prev_own == 0u,
                           "double ownership handoff at ord=%llu",
                           static_cast<unsigned long long>(ordinal));
            st->owned_by_host.push_back(art);
            decision = SLC_COMMIT_OWNERSHIP_TAKEN;
        }

        st->committed_order.push_back(ordinal);
        ++st->next_expected_commit;
    }

    return decision;
}

static void fuzz_destroy_artifact(void* raw_art) {
    Artifact* art = static_cast<Artifact*>(raw_art);
    if (art == nullptr) {
        return;
    }
    const uint32_t prev = art->lib_destroyed.fetch_add(1u, std::memory_order_acq_rel);
    if (prev != 0u) {
        std::fprintf(stderr, "[FUZZ_FAIL] double destroy_artifact on ord=%llu\n",
                     static_cast<unsigned long long>(art->ord));
        std::abort();
    }
    if (art->host_owned.load(std::memory_order_acquire) != 0u) {
        std::fprintf(stderr, "[FUZZ_FAIL] destroy_artifact called after ownership handoff on ord=%llu\n",
                     static_cast<unsigned long long>(art->ord));
        std::abort();
    }
}

void init_committer_stats(slc_committer_stats_t& st) noexcept {
    std::memset(&st, 0, sizeof(st));
    st.struct_size = static_cast<uint32_t>(sizeof(st));
    st.abi_version = SLC_COMMITTER_STATS_ABI_VERSION;
}

void drain_all_cq_events(slc_cq_t cq, uint64_t& ready_seen, uint64_t& done_seen,
                         uint64_t fence_tag, bool& fence_seen,
                         FuzzContext& ctx) {
    slc_cq_event_t evs[16];
    for (int iter = 0; iter < 1024; ++iter) {
        uint32_t flags = 0u;
        const size_t n = slc_cq_drain(cq, evs, 16u, &flags);
        for (size_t i = 0u; i < n; ++i) {
            if (evs[i].kind == SLC_CQ_EVENT_COMMITTER_READY) {
                ++ready_seen;
            } else if (evs[i].kind == SLC_CQ_EVENT_COMMITTER_DONE) {
                ++done_seen;
            } else if (evs[i].kind == SLC_CQ_EVENT_USER_NODE && evs[i].user_tag == fence_tag) {
                fence_seen = true;
            } else {
                FUZZ_CHECK_MSG(ctx, false, "unexpected CQ event kind=%u", evs[i].kind);
            }
        }
        if (n == 0u) {
            if ((flags & (SLC_CQ_FLAG_MORE | SLC_CQ_FLAG_TRANSIENT_EMPTY)) == 0u) {
                break;
            }
            if ((flags & SLC_CQ_FLAG_TRANSIENT_EMPTY) != 0u) {
                std::this_thread::yield();
            }
        }
    }
}

struct WatchSlotTrack {
    slc_cq_node_t node{};
    bool armed = false;
    slc_window_watch_token_t token = 0u;
};

void drain_watch_cq_events(slc_cq_t cq, std::vector<WatchSlotTrack>& slots,
                           uint64_t& window_seen, FuzzContext& ctx) {
    slc_cq_event_t evs[16];
    for (int iter = 0; iter < 1024; ++iter) {
        uint32_t flags = 0u;
        const size_t n = slc_cq_drain(cq, evs, 16u, &flags);
        for (size_t i = 0u; i < n; ++i) {
            FUZZ_CHECK_MSG(ctx, evs[i].kind == SLC_CQ_EVENT_COMMITTER_WINDOW,
                           "unexpected watch CQ event kind=%u", evs[i].kind);
            const uint64_t idx = evs[i].user_tag;
            FUZZ_CHECK_MSG(ctx, idx < slots.size(),
                           "watch event tag out of range: %llu",
                           static_cast<unsigned long long>(idx));
            FUZZ_CHECK_MSG(ctx, slots[static_cast<size_t>(idx)].armed,
                           "duplicate/unarmed watch event for slot %llu",
                           static_cast<unsigned long long>(idx));
            slots[static_cast<size_t>(idx)].armed = false;
            slots[static_cast<size_t>(idx)].token = 0u;
            ++window_seen;
        }
        if (n == 0u) {
            if ((flags & (SLC_CQ_FLAG_MORE | SLC_CQ_FLAG_TRANSIENT_EMPTY)) == 0u) {
                break;
            }
            if ((flags & SLC_CQ_FLAG_TRANSIENT_EMPTY) != 0u) {
                std::this_thread::yield();
            }
        }
    }
}

void run_single_episode(FuzzCursor& cursor, FuzzContext& ctx, uint64_t max_ops) {
    const uint32_t drain_mode = cursor.next_bool()
                                    ? SLC_COMMITTER_DRAIN_MANUAL_PULL
                                    : SLC_COMMITTER_DRAIN_ENGINE_P0;
    const bool is_bounded = cursor.next_bool();
    const uint64_t total_items = is_bounded
                                     ? static_cast<uint64_t>(cursor.range_u32(1u, 48u))
                                     : 0u;
    const uint32_t req_window = cursor.range_u32(1u, 16u);
    const uint32_t window =
        is_bounded ? static_cast<uint32_t>(std::min<uint64_t>(total_items, req_window))
                   : req_window;
    const bool use_ready_cq =
        (drain_mode == SLC_COMMITTER_DRAIN_MANUAL_PULL) && cursor.chance_pct(75u);
    const bool use_done_cq = cursor.chance_pct(75u);
    const bool use_watch_cq = cursor.chance_pct(75u);
    const uint32_t max_window_watches = cursor.chance_pct(35u)
                                            ? cursor.range_u32(17u, 48u)
                                            : cursor.range_u32(0u, 8u);
    const bool close_mid_flight = cursor.chance_pct(15u);
    const bool inject_fault = !close_mid_flight && cursor.chance_pct(25u);

    ctx.trace("episode mode=%u bounded=%d total=%llu win=%u ready_cq=%d done_cq=%d watch_cq=%d max_w=%u close=%d fault=%d",
              drain_mode, is_bounded ? 1 : 0,
              static_cast<unsigned long long>(total_items), window,
              use_ready_cq ? 1 : 0, use_done_cq ? 1 : 0, use_watch_cq ? 1 : 0,
              max_window_watches, close_mid_flight ? 1 : 0, inject_fault ? 1 : 0);

    slc_engine_options_t eopts;
    FUZZ_CHECK(ctx, slc_engine_options_init(&eopts, sizeof(eopts)) == SLC_OK);
    eopts.compute_threads = cursor.range_u32(1u, 2u);
    slc_engine_t eng = nullptr;
    FUZZ_CHECK(ctx, slc_engine_create(&eopts, &eng) == SLC_OK);

    slc_cq_t ready_cq = nullptr;
    slc_cq_node_t ready_node;
    slc_cq_t done_cq = nullptr;
    slc_cq_node_t done_node;
    slc_cq_t watch_cq = nullptr;
    std::vector<WatchSlotTrack> watch_slots;
    std::vector<slc_window_watch_token_t> stale_watch_tokens;
    uint64_t watch_events_seen = 0u;

    if (use_ready_cq) {
        slc_cq_options_t cqopts;
        FUZZ_CHECK(ctx, slc_cq_options_init(&cqopts, sizeof(cqopts)) == SLC_OK);
        FUZZ_CHECK(ctx, slc_cq_create(&cqopts, &ready_cq) == SLC_OK);
        FUZZ_CHECK(ctx, slc_cq_node_init(&ready_node, sizeof(ready_node)) == SLC_OK);
    }
    if (use_done_cq) {
        slc_cq_options_t cqopts;
        FUZZ_CHECK(ctx, slc_cq_options_init(&cqopts, sizeof(cqopts)) == SLC_OK);
        FUZZ_CHECK(ctx, slc_cq_create(&cqopts, &done_cq) == SLC_OK);
        FUZZ_CHECK(ctx, slc_cq_node_init(&done_node, sizeof(done_node)) == SLC_OK);
    }
    if (use_watch_cq) {
        slc_cq_options_t cqopts;
        FUZZ_CHECK(ctx, slc_cq_options_init(&cqopts, sizeof(cqopts)) == SLC_OK);
        FUZZ_CHECK(ctx, slc_cq_create(&cqopts, &watch_cq) == SLC_OK);
        watch_slots.resize(24u);
        for (auto& ws : watch_slots) {
            FUZZ_CHECK(ctx, slc_cq_node_init(&ws.node, sizeof(ws.node)) == SLC_OK);
        }
    }

    OracleState oracle;
    oracle.ctx = &ctx;
    oracle.rng = &cursor;
    oracle.drain_mode = drain_mode;
    oracle.inject_busy = (drain_mode == SLC_COMMITTER_DRAIN_MANUAL_PULL) && cursor.chance_pct(65u);
    if (oracle.inject_busy) {
        oracle.busy_inject_budget = cursor.range_u32(1u, 6u);
    }
    if (inject_fault) {
        oracle.fault_armed = true;
        oracle.fault_countdown = cursor.range_u32(0u, 8u);
        const uint32_t fk = cursor.range_u32(0u, 3u);
        if (fk == 0u) {
            oracle.armed_fault_rc = SLC_ERR_INTERNAL;
        } else if (fk == 1u) {
            oracle.armed_fault_rc = SLC_ERR_TIMEOUT;
        } else if (fk == 2u) {
            /* Invalid positive return != SLC_COMMIT_OWNERSHIP_TAKEN -> SLC_ERR_INTERNAL */
            oracle.armed_fault_rc = SLC_PENDING;
        } else {
            /* Simulated sink returning FORK_POISONED in a non-forked process */
            oracle.armed_fault_rc = SLC_ERR_FORK_POISONED;
        }
    }

    slc_committer_options_t copts;
    FUZZ_CHECK(ctx, slc_committer_options_init(&copts, sizeof(copts)) == SLC_OK);
    copts.total_items = total_items;
    copts.max_reorder_window = req_window;
    copts.drain_mode = drain_mode;
    copts.sink_fn = fuzz_sink64;
    copts.destroy_artifact = fuzz_destroy_artifact;
    copts.sink_ctx = &oracle;
    copts.max_window_watches = max_window_watches;
    if (use_ready_cq) {
        copts.ready_cq_or_null = ready_cq;
        copts.ready_node_or_null = &ready_node;
        copts.ready_user_tag = UINT64_C(0x11112222);
    }

    slc_committer_t comm = nullptr;
    FUZZ_CHECK(ctx, slc_committer_create_ex(eng, &copts, &comm) == SLC_OK);

    if (use_done_cq) {
        /* Same node as ready_node must be rejected if shared; here distinct done_node */
        FUZZ_CHECK(ctx, slc_committer_notify_on_done(
                            comm, done_cq, &done_node, nullptr, UINT64_C(0x99990000)) == SLC_OK);
    }
    if (use_ready_cq) {
        FUZZ_CHECK(ctx, slc_committer_notify_on_done(
                            comm, ready_cq, &ready_node, nullptr, UINT64_C(0xDEAD)) ==
                            SLC_ERR_INVALID_ARG);
        /* Persistent binding keeps ready_cq busy */
        FUZZ_CHECK(ctx, slc_cq_destroy(ready_cq) == SLC_ERR_BUSY);
    }

    std::vector<std::unique_ptr<Artifact>> pool;
    const uint64_t target_stream =
        is_bounded ? total_items : static_cast<uint64_t>(cursor.range_u32(0u, 48u));
    const size_t pool_cap = static_cast<size_t>(target_stream + 8u);
    pool.reserve(pool_cap);
    std::map<uint64_t, Artifact*> accepted_map;
    std::vector<Artifact*> rejected_arts;
    uint64_t max_accepted_ord_plus_one = 0u;
    bool finished_called = is_bounded;
    bool closing_issued = false;
    bool saw_sink_fatal = false;
    uint64_t ready_events = 0u;
    uint64_t done_events = 0u;
    bool dummy_fence = false;

    /* Invalid max_items == 0 check for MANUAL_PULL */
    if (drain_mode == SLC_COMMITTER_DRAIN_MANUAL_PULL) {
        uint32_t d = 0u;
        FUZZ_CHECK(ctx, slc_committer_drain_ready(comm, 0u, &d) == SLC_ERR_INVALID_ARG);
    } else {
        uint32_t d = 0u;
        FUZZ_CHECK(ctx, slc_committer_drain_ready(comm, 1u, &d) == SLC_ERR_INVALID_ARG);
    }

    for (uint64_t op = 0u; op < max_ops; ++op) {
        slc_committer_stats_t cst;
        init_committer_stats(cst);
        FUZZ_CHECK(ctx, slc_committer_get_stats(comm, &cst) == SLC_OK);
        FUZZ_CHECK_MSG(ctx, cst.window_size == window, "window mismatch");
        FUZZ_CHECK_MSG(ctx, cst.drain_mode == drain_mode, "drain_mode mismatch");
        FUZZ_CHECK_MSG(ctx, cst.buffered_items <= window,
                       "buffered_items=%u > window=%u", cst.buffered_items, window);

        if (cst.done != 0u) {
            break;
        }
        if (cst.failed != 0u) {
            saw_sink_fatal = true;
        }

        if (close_mid_flight && !closing_issued &&
            op >= static_cast<uint64_t>(std::max<uint64_t>(1u, max_ops / 6u))) {
            FUZZ_CHECK(ctx, slc_engine_request_close(eng) == SLC_OK);
            closing_issued = true;
            ctx.trace("request_close at op=%llu", static_cast<unsigned long long>(op));
        }

        const uint32_t action = cursor.range_u32(0u, 12u);

        if (action <= 4u) {
            /* Submit a valid next/out-of-order ordinal within [next, next + window) */
            const uint64_t base = cst.next_commit_ord_64;
            const uint64_t offset = cursor.range_u64(0u, static_cast<uint64_t>(window - 1u));
            const uint64_t ord = base + offset;
            if (accepted_map.count(ord) != 0u) {
                /* Duplicate rejection check (no ownership transfer) */
                Artifact probe;
                probe.ord = ord;
                const slc_err_t rc = slc_committer_try_submit(comm, ord, &probe);
                if (rc == SLC_OK) {
                    FUZZ_CHECK_MSG(ctx, false, "duplicate ord=%llu accepted!",
                                   static_cast<unsigned long long>(ord));
                }
                FUZZ_CHECK(ctx, probe.lib_destroyed.load() == 0u);
                continue;
            }
            if (ord >= target_stream && is_bounded) {
                Artifact probe;
                probe.ord = ord;
                const slc_err_t rc = slc_committer_try_submit(comm, ord, &probe);
                FUZZ_CHECK_MSG(ctx, rc < 0, "out-of-bounds ord=%llu accepted!",
                               static_cast<unsigned long long>(ord));
                continue;
            }
            if (ord >= target_stream && !is_bounded && !finished_called) {
                continue;
            }
            if (pool.size() >= pool_cap) {
                continue;
            }
            pool.emplace_back(std::make_unique<Artifact>());
            Artifact* art = pool.back().get();
            art->ord = ord;
            const slc_err_t rc = slc_committer_try_submit(comm, ord, art);
            ctx.trace("try_submit ord=%llu -> %d",
                      static_cast<unsigned long long>(ord), static_cast<int>(rc));
            if (rc == SLC_OK) {
                FUZZ_CHECK_MSG(ctx, !closing_issued, "accepted submit after close?");
                accepted_map[ord] = art;
                if (ord + 1u > max_accepted_ord_plus_one) {
                    max_accepted_ord_plus_one = ord + 1u;
                }
            } else {
                if (saw_sink_fatal) {
                    /* try_submit MUST map cached SLC_ERR_FORK_POISONED to SLC_ERR_INTERNAL */
                    FUZZ_CHECK_MSG(ctx, rc != SLC_ERR_FORK_POISONED,
                                   "try_submit leaked SLC_ERR_FORK_POISONED in non-forked process!");
                }
                FUZZ_CHECK(ctx, art->lib_destroyed.load() == 0u);
                rejected_arts.push_back(art);
            }
        } else if (action == 5u) {
            /* Invalid / adversarial ordinal probes (use heap-owned Artifact in case
             * ENGINE_P0 concurrently advances the window between get_stats() and try_submit()). */
            auto probe = std::make_unique<Artifact>();
            uint64_t bad_ord = UINT64_MAX;
            const uint32_t kind = cursor.range_u32(0u, 3u);
            if (kind == 1u && cst.next_commit_ord_64 > 0u) {
                bad_ord = cst.next_commit_ord_64 - 1u;
            } else if (kind == 2u) {
                bad_ord = cst.next_commit_ord_64 + static_cast<uint64_t>(window) +
                          static_cast<uint64_t>(cursor.range_u32(0u, 5u));
            } else if (kind == 3u && is_bounded) {
                bad_ord = total_items + static_cast<uint64_t>(cursor.range_u32(0u, 3u));
            }
            probe->ord = bad_ord;
            Artifact* probe_ptr = probe.get();
            const slc_err_t rc = slc_committer_try_submit(comm, bad_ord, probe_ptr);
            const bool unconditionally_bad =
                (bad_ord == UINT64_MAX) ||
                (kind == 1u) ||
                (cst.finished != 0u && bad_ord >= cst.total_items_64) ||
                (drain_mode == SLC_COMMITTER_DRAIN_MANUAL_PULL) ||
                (accepted_map.count(bad_ord) != 0u);
            if (rc == SLC_OK) {
                FUZZ_CHECK_MSG(ctx, !unconditionally_bad,
                               "bad ord=%llu unexpectedly accepted (kind=%u mode=%u)",
                               static_cast<unsigned long long>(bad_ord), kind, drain_mode);
                accepted_map[bad_ord] = probe_ptr;
                if (bad_ord + 1u > max_accepted_ord_plus_one) {
                    max_accepted_ord_plus_one = bad_ord + 1u;
                }
                pool.push_back(std::move(probe));
            } else {
                FUZZ_CHECK(ctx, probe_ptr->lib_destroyed.load() == 0u);
                if (bad_ord == UINT64_MAX && !saw_sink_fatal && !closing_issued) {
                    FUZZ_CHECK_MSG(ctx, rc == SLC_ERR_INVALID_ARG,
                                   "UINT64_MAX returned %d instead of INVALID_ARG",
                                   static_cast<int>(rc));
                }
                if (drain_mode == SLC_COMMITTER_DRAIN_MANUAL_PULL &&
                    bad_ord >= cst.next_commit_ord_64 + window &&
                    bad_ord != UINT64_MAX && (cst.finished == 0u || bad_ord < cst.total_items_64) &&
                    !saw_sink_fatal && !closing_issued) {
                    FUZZ_CHECK_MSG(ctx, rc == SLC_ERR_BUSY,
                                   "out-of-window ord=%llu returned %d instead of BUSY",
                                   static_cast<unsigned long long>(bad_ord), static_cast<int>(rc));
                }
            }
        } else if (action <= 7u && drain_mode == SLC_COMMITTER_DRAIN_MANUAL_PULL) {
            /* Pull drain with randomized max_items */
            const uint32_t max_items = cursor.range_u32(1u, 8u);
            uint32_t drained = 0u;
            const slc_err_t rc = slc_committer_drain_ready(comm, max_items, &drained);
            ctx.trace("drain_ready max=%u -> rc=%d drained=%u",
                      max_items, static_cast<int>(rc), drained);
            FUZZ_CHECK_MSG(ctx, drained <= max_items,
                           "drained=%u > max_items=%u", drained, max_items);
            if (rc == SLC_ERR_BUSY) {
                /* Head slot must remain untouched */
                std::lock_guard<std::mutex> lk(oracle.mu);
                if (!oracle.fatal_triggered && oracle.expect_retry_head) {
                    slc_committer_stats_t after;
                    init_committer_stats(after);
                    FUZZ_CHECK(ctx, slc_committer_get_stats(comm, &after) == SLC_OK);
                    FUZZ_CHECK_MSG(ctx, after.next_commit_ord_64 == oracle.expected_retry_ord,
                                   "next_commit_ord advanced on BUSY: got=%llu exp=%llu",
                                   static_cast<unsigned long long>(after.next_commit_ord_64),
                                   static_cast<unsigned long long>(oracle.expected_retry_ord));
                }
            } else if (rc < 0 && rc != SLC_ERR_ENGINE_CLOSING) {
                saw_sink_fatal = true;
            }
            if (use_ready_cq) {
                drain_all_cq_events(ready_cq, ready_events, done_events,
                                    UINT64_C(0xFEEDFACE), dummy_fence, ctx);
            }
        } else if (action == 8u && !is_bounded) {
            /* Test sealing unbounded committer */
            if (!finished_called) {
                /* If we already have all items 0..max_accepted_ord_plus_one-1, finish cleanly */
                bool all_present = true;
                for (uint64_t k = 0u; k < max_accepted_ord_plus_one; ++k) {
                    if (accepted_map.count(k) == 0u) {
                        all_present = false;
                        break;
                    }
                }
                if (all_present) {
                    const slc_err_t rc = slc_committer_finish(comm, max_accepted_ord_plus_one);
                    ctx.trace("finish(%llu) -> %d",
                              static_cast<unsigned long long>(max_accepted_ord_plus_one),
                              static_cast<int>(rc));
                    if (rc == SLC_OK) {
                        finished_called = true;
                        /* Idempotent re-finish with same count must return SLC_OK (unless failed/closing) */
                        if (!closing_issued && !saw_sink_fatal) {
                            const slc_err_t rc2 =
                                slc_committer_finish(comm, max_accepted_ord_plus_one);
                            FUZZ_CHECK_MSG(ctx, rc2 == SLC_OK || rc2 < 0,
                                           "idempotent finish returned %d", static_cast<int>(rc2));
                        }
                    }
                }
            } else if (max_accepted_ord_plus_one > 0u) {
                /* Mismatched finish must fail */
                const slc_err_t rc = slc_committer_finish(comm, max_accepted_ord_plus_one - 1u);
                FUZZ_CHECK_MSG(ctx, rc < 0, "mismatched finish succeeded");
            }
        } else if (action == 10u) {
            /* SLUICE_1.9 complete_batch with optional adversarial tail item for partial-failure ownership check */
            const size_t batch_len = static_cast<size_t>(cursor.range_u32(1u, 5u));
            std::vector<slc_committer_batch_item_t> batch;
            std::vector<Artifact*> batch_arts;
            batch.reserve(batch_len);
            batch_arts.reserve(batch_len);
            const uint64_t base = cst.next_commit_ord_64;
            for (size_t bi = 0u; bi < batch_len; ++bi) {
                uint64_t ord = base + static_cast<uint64_t>(bi % window);
                const bool make_bad = (bi + 1u == batch_len) && cursor.chance_pct(45u);
                if (make_bad) {
                    const uint32_t bk = cursor.range_u32(0u, 2u);
                    if (bk == 0u) {
                        ord = UINT64_MAX;
                    } else if (bk == 1u) {
                        ord = base + static_cast<uint64_t>(window) + 4u;
                    } else if (!accepted_map.empty()) {
                        ord = accepted_map.begin()->first;
                    }
                } else {
                    if (is_bounded && ord >= total_items) {
                        continue;
                    }
                    if (!is_bounded && !finished_called && ord >= target_stream) {
                        continue;
                    }
                    bool dup_in_batch = false;
                    for (const auto& existing : batch) {
                        if (existing.ordinal == ord) {
                            dup_in_batch = true;
                            break;
                        }
                    }
                    if (dup_in_batch || accepted_map.count(ord) != 0u) {
                        continue;
                    }
                }
                pool.emplace_back(std::make_unique<Artifact>());
                Artifact* art = pool.back().get();
                art->ord = ord;
                slc_committer_batch_item_t item{};
                item.ordinal = ord;
                item.artifact = art;
                batch.push_back(item);
                batch_arts.push_back(art);
            }
            if (!batch.empty()) {
                size_t submitted = 999u;
                const slc_err_t rc = slc_committer_complete_batch(comm, batch.data(), batch.size(), &submitted);
                ctx.trace("complete_batch n=%zu -> rc=%d sub=%zu",
                          batch.size(), static_cast<int>(rc), submitted);
                FUZZ_CHECK_MSG(ctx, submitted <= batch.size(),
                               "complete_batch submitted=%zu > count=%zu", submitted, batch.size());
                if (submitted == batch.size()) {
                    FUZZ_CHECK_MSG(ctx, rc == SLC_OK,
                                   "complete_batch full submit returned rc=%d", static_cast<int>(rc));
                } else {
                    FUZZ_CHECK_MSG(ctx, rc < 0,
                                   "complete_batch partial submit returned rc=%d", static_cast<int>(rc));
                }
                for (size_t bi = 0u; bi < submitted; ++bi) {
                    const uint64_t ord = batch[bi].ordinal;
                    FUZZ_CHECK_MSG(ctx, ord != UINT64_MAX, "complete_batch accepted UINT64_MAX!");
                    FUZZ_CHECK_MSG(ctx, accepted_map.count(ord) == 0u,
                                   "complete_batch accepted duplicate ord=%llu",
                                   static_cast<unsigned long long>(ord));
                    accepted_map[ord] = batch_arts[bi];
                    if (ord + 1u > max_accepted_ord_plus_one) {
                        max_accepted_ord_plus_one = ord + 1u;
                    }
                }
                for (size_t bi = submitted; bi < batch.size(); ++bi) {
                    FUZZ_CHECK_MSG(ctx, batch_arts[bi]->lib_destroyed.load(std::memory_order_acquire) == 0u,
                                   "complete_batch destroyed rejected suffix artifact!");
                    rejected_arts.push_back(batch_arts[bi]);
                }
            }
        } else if (action == 11u && use_watch_cq) {
            /* SLUICE_1.9 watch_window_ex (specific ordinal and SLC_COMMITTER_WATCH_NEXT_ADVANCE) */
            drain_watch_cq_events(watch_cq, watch_slots, watch_events_seen, ctx);
            size_t free_idx = watch_slots.size();
            const size_t start = static_cast<size_t>(cursor.range_u32(0u, static_cast<uint32_t>(watch_slots.size() - 1u)));
            for (size_t off = 0u; off < watch_slots.size(); ++off) {
                const size_t idx = (start + off) % watch_slots.size();
                if (!watch_slots[idx].armed) {
                    free_idx = idx;
                    break;
                }
            }
            if (free_idx < watch_slots.size()) {
                const bool next_adv = cursor.chance_pct(35u);
                const uint64_t target = next_adv
                    ? SLC_COMMITTER_WATCH_NEXT_ADVANCE
                    : (cst.next_commit_ord_64 + static_cast<uint64_t>(window) +
                       static_cast<uint64_t>(cursor.range_u32(0u, 8u)));
                slc_window_watch_token_t tok = 999u;
                const slc_err_t rc = slc_committer_watch_window_ex(
                    comm, target, watch_cq, &watch_slots[free_idx].node, nullptr,
                    static_cast<uint64_t>(free_idx), &tok);
                ctx.trace("watch_window_ex slot=%zu target=%llu -> rc=%d tok=%llu",
                          free_idx, static_cast<unsigned long long>(target),
                          static_cast<int>(rc), static_cast<unsigned long long>(tok));
                if (rc == SLC_PENDING) {
                    FUZZ_CHECK_MSG(ctx, tok != 0u, "watch_window_ex PENDING with tok==0");
                    watch_slots[free_idx].armed = true;
                    watch_slots[free_idx].token = tok;
                } else {
                    FUZZ_CHECK_MSG(ctx, tok == 0u, "watch_window_ex non-PENDING with tok!=0");
                }
            }
        } else if (action == 12u && use_watch_cq) {
            /* SLUICE_1.9 cancel_window_watch (active cancel + ABA stale-token re-cancel) */
            drain_watch_cq_events(watch_cq, watch_slots, watch_events_seen, ctx);
            if (!stale_watch_tokens.empty() && cursor.chance_pct(45u)) {
                const size_t si = static_cast<size_t>(cursor.range_u32(
                    0u, static_cast<uint32_t>(stale_watch_tokens.size() - 1u)));
                bool cancelled = true;
                const slc_err_t rc = slc_committer_cancel_window_watch(
                    comm, stale_watch_tokens[si], &cancelled);
                FUZZ_CHECK_MSG(ctx, rc == SLC_OK && !cancelled,
                               "ABA stale token cancel failed: rc=%d cancelled=%d",
                               static_cast<int>(rc), cancelled ? 1 : 0);
            } else {
                const size_t start = static_cast<size_t>(cursor.range_u32(
                    0u, static_cast<uint32_t>(watch_slots.size() - 1u)));
                for (size_t off = 0u; off < watch_slots.size(); ++off) {
                    const size_t idx = (start + off) % watch_slots.size();
                    if (watch_slots[idx].armed && watch_slots[idx].token != 0u) {
                        const slc_window_watch_token_t tok = watch_slots[idx].token;
                        bool cancelled = false;
                        const slc_err_t rc = slc_committer_cancel_window_watch(comm, tok, &cancelled);
                        FUZZ_CHECK_MSG(ctx, rc == SLC_OK,
                                       "cancel_window_watch returned rc=%d", static_cast<int>(rc));
                        if (cancelled) {
                            watch_slots[idx].armed = false;
                            watch_slots[idx].token = 0u;
                            if (stale_watch_tokens.size() < 64u) {
                                stale_watch_tokens.push_back(tok);
                            }
                        }
                        break;
                    }
                }
            }
        } else {
            /* Submit missing head ordinal to guarantee steady forward progress */
            const uint64_t head = cst.next_commit_ord_64;
            if ((!is_bounded || head < total_items) &&
                accepted_map.count(head) == 0u && pool.size() < pool_cap) {
                pool.emplace_back(std::make_unique<Artifact>());
                Artifact* art = pool.back().get();
                art->ord = head;
                const slc_err_t rc = slc_committer_try_submit(comm, head, art);
                if (rc == SLC_OK) {
                    accepted_map[head] = art;
                    if (head + 1u > max_accepted_ord_plus_one) {
                        max_accepted_ord_plus_one = head + 1u;
                    }
                } else {
                    rejected_arts.push_back(art);
                }
            } else if (drain_mode == SLC_COMMITTER_DRAIN_MANUAL_PULL) {
                uint32_t drained = 0u;
                (void)slc_committer_drain_ready(comm, UINT32_MAX, &drained);
            }
        }
    }

    /* Drive remaining accepted items to completion unless closed or fatal */
    if (!closing_issued && !saw_sink_fatal) {
        uint64_t fill_limit = is_bounded ? total_items : max_accepted_ord_plus_one;
        for (uint64_t k = 0u; k < fill_limit; ++k) {
            if (accepted_map.count(k) != 0u) {
                continue;
            }
            bool submitted_or_done = false;
            for (int retry = 0; retry < 128 && !submitted_or_done; ++retry) {
                if (drain_mode == SLC_COMMITTER_DRAIN_MANUAL_PULL) {
                    uint32_t d = 0u;
                    (void)slc_committer_drain_ready(comm, UINT32_MAX, &d);
                }
                slc_committer_stats_t cst;
                init_committer_stats(cst);
                FUZZ_CHECK(ctx, slc_committer_get_stats(comm, &cst) == SLC_OK);
                if (cst.done != 0u || cst.failed != 0u) {
                    submitted_or_done = true;
                    break;
                }
                /* Wait until k fits in window for ENGINE_P0 */
                if (drain_mode == SLC_COMMITTER_DRAIN_ENGINE_P0) {
                    const auto dl = std::chrono::steady_clock::now() + std::chrono::seconds(5);
                    while (k >= cst.next_commit_ord_64 + window && cst.done == 0u && cst.failed == 0u) {
                        if (std::chrono::steady_clock::now() > dl) {
                            FUZZ_CHECK_MSG(ctx, false,
                                           "ENGINE_P0 stalled waiting for window (k=%llu next=%llu win=%u)",
                                           static_cast<unsigned long long>(k),
                                           static_cast<unsigned long long>(cst.next_commit_ord_64),
                                           window);
                        }
                        std::this_thread::yield();
                        init_committer_stats(cst);
                        FUZZ_CHECK(ctx, slc_committer_get_stats(comm, &cst) == SLC_OK);
                    }
                }
                if (cst.done != 0u || cst.failed != 0u) {
                    submitted_or_done = true;
                    break;
                }
                if (pool.size() >= pool_cap) {
                    pool.reserve(pool.size() + 16u);
                }
                pool.emplace_back(std::make_unique<Artifact>());
                Artifact* art = pool.back().get();
                art->ord = k;
                const slc_err_t rc = slc_committer_try_submit(comm, k, art);
                if (rc == SLC_OK) {
                    accepted_map[k] = art;
                    submitted_or_done = true;
                } else {
                    rejected_arts.push_back(art);
                    if (rc != SLC_ERR_BUSY) {
                        submitted_or_done = true;
                        break;
                    }
                }
            }
            FUZZ_CHECK_MSG(ctx, submitted_or_done,
                           "failed to submit missing ord=%llu after retries",
                           static_cast<unsigned long long>(k));
            slc_committer_stats_t after_k;
            init_committer_stats(after_k);
            FUZZ_CHECK(ctx, slc_committer_get_stats(comm, &after_k) == SLC_OK);
            if (after_k.done != 0u || after_k.failed != 0u) {
                break;
            }
        }
        if (!is_bounded && !finished_called) {
            (void)slc_committer_finish(comm, fill_limit);
        }
        if (drain_mode == SLC_COMMITTER_DRAIN_MANUAL_PULL) {
            for (int iter = 0; iter < 64; ++iter) {
                uint32_t d = 0u;
                const slc_err_t rc = slc_committer_drain_ready(comm, UINT32_MAX, &d);
                if (rc == SLC_OK && d == 0u) {
                    break;
                }
                if (rc < 0 && rc != SLC_ERR_BUSY) {
                    break;
                }
                slc_committer_stats_t cst;
                init_committer_stats(cst);
                FUZZ_CHECK(ctx, slc_committer_get_stats(comm, &cst) == SLC_OK);
                if (cst.done != 0u) {
                    break;
                }
            }
        }
    }

    uint32_t err_ord = 0u;
    slc_err_t err_code = SLC_OK;
    const slc_err_t wait_rc = slc_committer_wait_all(comm, &err_ord, &err_code);
    ctx.trace("wait_all -> rc=%d err_ord=%u err_code=%d",
              static_cast<int>(wait_rc), err_ord, static_cast<int>(err_code));

    slc_committer_stats_t final_st;
    init_committer_stats(final_st);
    FUZZ_CHECK(ctx, slc_committer_get_stats(comm, &final_st) == SLC_OK);
    FUZZ_CHECK_MSG(ctx, final_st.done == 1u, "final done != 1 after wait_all");
    FUZZ_CHECK_MSG(ctx, final_st.buffered_items == 0u,
                   "final buffered_items=%u != 0", final_st.buffered_items);

    {
        std::lock_guard<std::mutex> lk(oracle.mu);
        if (oracle.fatal_triggered) {
            FUZZ_CHECK_MSG(ctx, wait_rc == oracle.expected_fatal_rc,
                           "fatal rc mismatch: got=%d expected=%d (raw=%d)",
                           static_cast<int>(wait_rc),
                           static_cast<int>(oracle.expected_fatal_rc),
                           static_cast<int>(oracle.raw_fatal_rc));
            FUZZ_CHECK_MSG(ctx, final_st.failed == 1u, "failed != 1 on fatal sink error");
            FUZZ_CHECK_MSG(ctx, final_st.next_commit_ord_64 == oracle.fatal_ord,
                           "fatal stop ord mismatch: got=%llu expected=%llu",
                           static_cast<unsigned long long>(final_st.next_commit_ord_64),
                           static_cast<unsigned long long>(oracle.fatal_ord));
        }
        for (size_t i = 0u; i < oracle.committed_order.size(); ++i) {
            FUZZ_CHECK_MSG(ctx, oracle.committed_order[i] == static_cast<uint64_t>(i),
                           "commit order broken at index %zu: got=%llu",
                           i, static_cast<unsigned long long>(oracle.committed_order[i]));
        }
    }

    FUZZ_CHECK(ctx, slc_committer_destroy(comm) == SLC_OK);

    /* Exact 1-to-1 artifact retirement verification */
    size_t lib_destroyed_total = 0u;
    size_t host_owned_total = 0u;
    for (const auto& kv : accepted_map) {
        Artifact* art = kv.second;
        const uint32_t ld = art->lib_destroyed.load(std::memory_order_acquire);
        const uint32_t ho = art->host_owned.load(std::memory_order_acquire);
        FUZZ_CHECK_MSG(ctx, ld + ho == 1u,
                       "artifact retirement violation on ord=%llu: lib_destroyed=%u host_owned=%u",
                       static_cast<unsigned long long>(kv.first), ld, ho);
        lib_destroyed_total += ld;
        host_owned_total += ho;
    }
    FUZZ_CHECK_MSG(ctx, lib_destroyed_total + host_owned_total == accepted_map.size(),
                   "total retirement mismatch: %zu + %zu != %zu",
                   lib_destroyed_total, host_owned_total, accepted_map.size());
    for (Artifact* rart : rejected_arts) {
        FUZZ_CHECK_MSG(ctx, rart->lib_destroyed.load() == 0u && rart->host_owned.load() == 0u,
                       "rejected artifact was touched on ord=%llu",
                       static_cast<unsigned long long>(rart->ord));
    }

    /* Three-Lifetime CQ Retirement Protocol */
    if (use_ready_cq) {
        slc_cq_node_t fence_node;
        FUZZ_CHECK(ctx, slc_cq_node_init(&fence_node, sizeof(fence_node)) == SLC_OK);
        const uint64_t fence_tag = UINT64_C(0xFE4CE0001);
        FUZZ_CHECK(ctx, slc_cq_post(ready_cq, &fence_node, nullptr, fence_tag, SLC_OK) == SLC_OK);
        bool fence_seen = false;
        drain_all_cq_events(ready_cq, ready_events, done_events, fence_tag, fence_seen, ctx);
        FUZZ_CHECK_MSG(ctx, fence_seen, "post-destroy READY CQ fence event not drained");
        FUZZ_CHECK(ctx, slc_cq_close(ready_cq) == SLC_OK);
        FUZZ_CHECK(ctx, slc_cq_destroy(ready_cq) == SLC_OK);
    }
    if (use_done_cq) {
        drain_all_cq_events(done_cq, ready_events, done_events,
                            UINT64_C(0xFE4CE0002), dummy_fence, ctx);
        FUZZ_CHECK_MSG(ctx, done_events == 1u,
                       "expected exactly 1 COMMITTER_DONE event, got %llu",
                       static_cast<unsigned long long>(done_events));
        FUZZ_CHECK(ctx, slc_cq_close(done_cq) == SLC_OK);
        FUZZ_CHECK(ctx, slc_cq_destroy(done_cq) == SLC_OK);
    }
    if (use_watch_cq) {
        drain_watch_cq_events(watch_cq, watch_slots, watch_events_seen, ctx);
        for (size_t wi = 0u; wi < watch_slots.size(); ++wi) {
            FUZZ_CHECK_MSG(ctx, !watch_slots[wi].armed,
                           "watch slot %zu remained armed after committer destroy!", wi);
        }
        uint64_t active_bindings = 99u;
        FUZZ_CHECK(ctx, slc_cq_close_and_quiesce(watch_cq, &active_bindings) == SLC_OK);
        FUZZ_CHECK(ctx, active_bindings == 0u);
        FUZZ_CHECK(ctx, slc_cq_destroy(watch_cq) == SLC_OK);
    }

    FUZZ_CHECK(ctx, slc_engine_destroy(eng, 5000u) == SLC_OK);
}

void run_fuzz(FuzzCursor& cursor, FuzzContext& ctx, uint64_t steps) {
    /* Distribute steps into multiple diverse episodes while staying responsive */
    uint64_t remaining = steps;
    uint64_t episode_idx = 0u;
    while (remaining > 0u) {
        const uint64_t ep_ops = std::min<uint64_t>(remaining, cursor.range_u32(16u, 64u));
        ctx.step = episode_idx;
        run_single_episode(cursor, ctx, ep_ops);
        remaining -= ep_ops;
        ++episode_idx;
    }
}

} // namespace

SLUICE_FUZZ_ENTRYPOINT("ordered_committer",
                       UINT64_C(0xC033177E00000001),
                       120u,
                       2u,
                       run_fuzz)
