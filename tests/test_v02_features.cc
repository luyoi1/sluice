#include <sluice/sluice.hpp>

#include "core/op_state.h"
#include "core/platform_thread.h"

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <new>
#include <random>
#include <set>
#include <thread>
#include <utility>
#include <vector>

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
#if defined(__linux__) || defined(__APPLE__)
#define SLUICE_TEST_COUNT_MALLOC 1
#endif
#if defined(_MSC_VER)
#define SLUICE_TEST_NOINLINE __declspec(noinline)
#else
#define SLUICE_TEST_NOINLINE __attribute__((noinline))
#endif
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
std::atomic<uint64_t> g_clock_hook_calls{0};
std::atomic<uint64_t> g_drain_op_checks{0};
uint64_t g_clock_pos_delta = 0;
uint64_t g_wait_hook_delta = 0;
} // namespace

#if defined(_WIN32)
#define SLUICE_TEST_HOOK_EXPORT extern "C" __declspec(dllexport)
#else
#define SLUICE_TEST_HOOK_EXPORT extern "C"
#endif

SLUICE_TEST_HOOK_EXPORT uint64_t sluice_test_monotonic_now_ms(uint64_t real_now_ms) {
    g_clock_hook_calls.fetch_add(1, std::memory_order_relaxed);
    return real_now_ms;
}

SLUICE_TEST_HOOK_EXPORT void sluice_test_on_drain_before_op_check(void* /*grp*/, uint32_t /*ordinal*/) {
    g_drain_op_checks.fetch_add(1, std::memory_order_relaxed);
}
#endif

namespace {

using sluice::core::IntrusiveOpRbTree;
using sluice::core::OpState;
using sluice::core::PriorityOpQueue;

/* Recursively verify all Red-Black Tree invariants, black-height, and full in-order sequence. */
int verify_rb_node(const OpState* node, const OpState* expected_parent, size_t& visited,
                   std::set<std::pair<uint64_t, uint64_t>>::const_iterator& ref_it,
                   std::set<std::pair<uint64_t, uint64_t>>::const_iterator ref_end) {
    if (node == nullptr) {
        return 1; /* Null leaf is black */
    }
    ++visited;
    SLC_CHECK(node->payload.lane.lane_rb_parent == expected_parent);
    if (IntrusiveOpRbTree::is_red(node)) {
        SLC_CHECK(!IntrusiveOpRbTree::is_red(node->payload.lane.lane_rb_left));
        SLC_CHECK(!IntrusiveOpRbTree::is_red(node->payload.lane.lane_rb_right));
    }
    if (node->payload.lane.lane_rb_left != nullptr) {
        SLC_CHECK(IntrusiveOpRbTree::less(node->payload.lane.lane_rb_left, node));
    }
    if (node->payload.lane.lane_rb_right != nullptr) {
        SLC_CHECK(IntrusiveOpRbTree::less(node, node->payload.lane.lane_rb_right));
    }
    const int lh = verify_rb_node(node->payload.lane.lane_rb_left, node, visited, ref_it, ref_end);
    /* Full in-order element-by-element comparison against independent std::set oracle */
    SLC_CHECK(ref_it != ref_end);
    SLC_CHECK(node->payload.lane.lane_prio_key == ref_it->first);
    SLC_CHECK(node->payload.lane.lane_enq_seq == ref_it->second);
    ++ref_it;
    const int rh = verify_rb_node(node->payload.lane.lane_rb_right, node, visited, ref_it, ref_end);
    SLC_CHECK(lh == rh);
    return lh + (IntrusiveOpRbTree::is_red(node) ? 0 : 1);
}

void verify_rb_tree(const IntrusiveOpRbTree& tree,
                    const std::set<std::pair<uint64_t, uint64_t>>& ref) {
    SLC_CHECK(tree.count() == ref.size());
    if (ref.empty()) {
        SLC_CHECK(tree.root_ == nullptr);
        SLC_CHECK(tree.min() == nullptr);
        return;
    }
    SLC_CHECK(tree.root_ != nullptr);
    SLC_CHECK(!IntrusiveOpRbTree::is_red(tree.root_));
    size_t visited = 0;
    auto ref_it = ref.begin();
    (void)verify_rb_node(tree.root_, nullptr, visited, ref_it, ref.end());
    SLC_CHECK(visited == ref.size());
    SLC_CHECK(ref_it == ref.end());

    OpState* leftmost = IntrusiveOpRbTree::tree_minimum(tree.root_);
    SLC_CHECK(tree.min() == leftmost);
    const auto expected_min = *ref.begin();
    SLC_CHECK(tree.min()->payload.lane.lane_prio_key == expected_min.first);
    SLC_CHECK(tree.min()->payload.lane.lane_enq_seq == expected_min.second);
}

/* ============================================================================
 * 1. IntrusiveOpRbTree & PriorityOpQueue Differential + Invariant Tests
 * ============================================================================ */
void test_rb_tree_and_priority_queue_differential() {
    std::printf("[1/5] IntrusiveOpRbTree & PriorityOpQueue differential tests...\n");
    constexpr size_t kPoolSize = 128;
    std::vector<OpState> pool(kPoolSize);
    std::vector<bool> in_tree(kPoolSize, false);
    IntrusiveOpRbTree tree;
    std::set<std::pair<uint64_t, uint64_t>> ref;

    std::mt19937_64 rng(0x5101CE02ULL);
    uint64_t next_seq = 1u;
    const uint64_t key_palette[] = {
        0ULL, 1ULL, 2ULL, 5ULL, 10ULL, SLC_LANE_PRIO_DEFAULT, UINT64_MAX - 1ULL, UINT64_MAX
    };

    for (int step = 0; step < 6000; ++step) {
        const size_t idx = static_cast<size_t>(rng() % kPoolSize);
        if (!in_tree[idx]) {
            OpState* op = &pool[idx];
            const uint64_t k = (rng() % 3 == 0) ? key_palette[rng() % 8] : (rng() % 64);
            const uint64_t s = next_seq++;
            op->payload.lane.lane_prio_key = k;
            op->payload.lane.lane_enq_seq = s;
            op->ordinal = static_cast<uint32_t>(idx);
            ref.insert({k, s});
            tree.insert(op);
            in_tree[idx] = true;
        } else {
            OpState* op = (rng() % 4 == 0 && tree.min() != nullptr) ? tree.min() : &pool[idx];
            const size_t real_idx = static_cast<size_t>(op - pool.data());
            const uint32_t saved_ord = op->ordinal;
            const auto key_pair = std::make_pair(op->payload.lane.lane_prio_key, op->payload.lane.lane_enq_seq);
            tree.erase(op);
            /* Node-splicing must never mutate erased node's payload or leave dangling links */
            SLC_CHECK(op->ordinal == saved_ord);
            SLC_CHECK(op->payload.lane.lane_rb_parent == nullptr);
            SLC_CHECK(op->payload.lane.lane_rb_left == nullptr);
            SLC_CHECK(op->payload.lane.lane_rb_right == nullptr);
            SLC_CHECK(!IntrusiveOpRbTree::is_red(op));
            SLC_CHECK(ref.erase(key_pair) == 1u);
            in_tree[real_idx] = false;
        }
        verify_rb_tree(tree, ref);
    }

    while (!tree.empty()) {
        OpState* m = tree.min();
        const auto kp = std::make_pair(m->payload.lane.lane_prio_key, m->payload.lane.lane_enq_seq);
        tree.erase(m);
        SLC_CHECK(ref.erase(kp) == 1u);
        verify_rb_tree(tree, ref);
    }

    /* PriorityOpQueue differential against independent {id, input_key, input_seq} tuple oracle */
    struct RefItem {
        OpState* op;
        uint64_t key;
        uint64_t seq;
    };
    PriorityOpQueue pq;
    std::deque<RefItem> ref_fifo;
    uint32_t ref_skip = 0;
    std::fill(in_tree.begin(), in_tree.end(), false);

    for (int step = 0; step < 5000; ++step) {
        const uint64_t action = rng() % 10;
        if (action < 5) {
            /* Push */
            const size_t idx = static_cast<size_t>(rng() % kPoolSize);
            if (!in_tree[idx]) {
                OpState* op = &pool[idx];
                const uint64_t k = (rng() % 2 == 0) ? (rng() % 5) : (rng() % 50);
                const uint64_t s = next_seq++;
                ref_fifo.push_back(RefItem{op, k, s});
                pq.push(op, k, s);
                in_tree[idx] = true;
            }
        } else if (action < 8 && !ref_fifo.empty()) {
            /* Pop next: independent tuple comparison without reading OpState or production less() */
            const RefItem ref_oldest = ref_fifo.front();
            RefItem ref_chosen = ref_oldest;
            if (ref_skip < PriorityOpQueue::kMaxIntraClassSkips) {
                for (const RefItem& cand : ref_fifo) {
                    if (std::make_pair(cand.key, cand.seq) <
                        std::make_pair(ref_chosen.key, ref_chosen.seq)) {
                        ref_chosen = cand;
                    }
                }
            }
            SLC_CHECK(pq.peek_next() == ref_chosen.op);
            OpState* actual = pq.pop_next();
            SLC_CHECK(actual == ref_chosen.op);
            SLC_CHECK(actual->prev == nullptr && actual->next == nullptr);
            SLC_CHECK(actual->payload.lane.lane_rb_parent == nullptr &&
                      actual->payload.lane.lane_rb_left == nullptr &&
                      actual->payload.lane.lane_rb_right == nullptr);

            for (auto it = ref_fifo.begin(); it != ref_fifo.end(); ++it) {
                if (it->op == ref_chosen.op) {
                    ref_fifo.erase(it);
                    break;
                }
            }
            if (ref_chosen.op == ref_oldest.op || ref_fifo.empty()) {
                ref_skip = 0;
            } else {
                ++ref_skip;
            }
            in_tree[static_cast<size_t>(actual - pool.data())] = false;
        } else if (!ref_fifo.empty()) {
            /* Random remove */
            const size_t pos = static_cast<size_t>(rng() % ref_fifo.size());
            OpState* victim = ref_fifo[pos].op;
            ref_fifo.erase(ref_fifo.begin() + static_cast<std::ptrdiff_t>(pos));
            pq.remove(victim);
            if (ref_fifo.empty()) {
                ref_skip = 0;
            }
            in_tree[static_cast<size_t>(victim - pool.data())] = false;
        }
        SLC_CHECK(pq.count() == ref_fifo.size());
        SLC_CHECK(pq.intra_skip_count() == ref_skip);
        SLC_CHECK(pq.intra_skip_count() <= PriorityOpQueue::kMaxIntraClassSkips);
    }

    while (!pq.empty()) {
        (void)pq.pop_next();
    }

    /* Exact 7/8/9 aging boundary: A(100), B(100) + 16 high-prio ops -> 8 high, A, 8 high, B */
    {
        std::vector<OpState> ops(18);
        uint64_t seq = 1;
        pq.push(&ops[0], 100u, seq++); /* A */
        pq.push(&ops[1], 100u, seq++); /* B */
        for (size_t i = 2; i < 18; ++i) {
            pq.push(&ops[i], 1u, seq++);
        }
        for (size_t i = 0; i < 8; ++i) {
            OpState* p = pq.pop_next();
            SLC_CHECK(p == &ops[2 + i]);
            SLC_CHECK(pq.intra_skip_count() == i + 1u);
        }
        /* 9th pop MUST pick FIFO head A and reset skip to 0 */
        SLC_CHECK(pq.peek_next() == &ops[0]);
        SLC_CHECK(pq.pop_next() == &ops[0]);
        SLC_CHECK(pq.intra_skip_count() == 0u);
        for (size_t i = 0; i < 8; ++i) {
            OpState* p = pq.pop_next();
            SLC_CHECK(p == &ops[10 + i]);
            SLC_CHECK(pq.intra_skip_count() == i + 1u);
        }
        /* 18th pop MUST pick B */
        SLC_CHECK(pq.pop_next() == &ops[1]);
        SLC_CHECK(pq.empty() && pq.intra_skip_count() == 0u);
    }

    /* Astra R2-B1 exact cross-empty-queue window reset counterexample */
    {
        std::vector<OpState> ops(11);
        uint64_t seq = 1;
        pq.push(&ops[0], 10u, seq++); /* A */
        for (size_t i = 1; i <= 8; ++i) {
            pq.push(&ops[i], 1u, seq++); /* H1..H8 */
        }
        for (size_t i = 1; i <= 8; ++i) {
            SLC_CHECK(pq.pop_next() == &ops[i]);
        }
        SLC_CHECK(pq.intra_skip_count() == 8u);
        /* Remove last element A -> queue empties -> intra_skip resets to 0 */
        pq.remove(&ops[0]);
        SLC_CHECK(pq.empty() && pq.intra_skip_count() == 0u);
        /* Push B(10) and J(1) -> J wins (9th pop overall, 1st in new non-empty window) */
        pq.push(&ops[9], 10u, seq++);  /* B */
        pq.push(&ops[10], 1u, seq++);  /* J */
        SLC_CHECK(pq.pop_next() == &ops[10]);
        SLC_CHECK(pq.pop_next() == &ops[9]);
        SLC_CHECK(pq.empty());
    }
}

/* ============================================================================
 * 2. ByteGate slc_gate_shrink_lease Full Boundary & Concurrency Suite
 * ============================================================================ */
struct GateCbRec {
    int calls = 0;
    slc_err_t ec = SLC_ERR_INTERNAL;
    slc_lease_token_t lease = 0;
};

void record_gate_cb(void* ctx, slc_err_t ec, slc_lease_token_t lease) noexcept {
    auto* r = static_cast<GateCbRec*>(ctx);
    r->calls += 1;
    r->ec = ec;
    r->lease = lease;
}

struct ReentrantCtx {
    slc_gate_t gate = nullptr;
    slc_op_t cancel_target = nullptr;
    int calls = 0;
    slc_err_t shrink_rc = SLC_ERR_INTERNAL;
    slc_err_t rel_rc = SLC_ERR_INTERNAL;
    bool cancel_res = false;
};

void reentrant_gate_cb(void* ctx, slc_err_t ec, slc_lease_token_t lease) noexcept {
    auto* r = static_cast<ReentrantCtx*>(ctx);
    r->calls += 1;
    SLC_CHECK(ec == SLC_OK && lease != 0);
    r->shrink_rc = slc_gate_shrink_lease(r->gate, lease, 1);
    r->cancel_res = slc_op_cancel(r->cancel_target);
    r->rel_rc = slc_gate_release(r->gate, lease);
}

void test_gate_shrink_lease() {
    std::printf("[2/5] ByteGate slc_gate_shrink_lease full boundary & concurrency tests...\n");
    sluice::EngineOptions opts;
    opts.compute_threads(2);
    sluice::Engine eng;
    SLC_CHECK(sluice::Engine::create(opts, eng) == SLC_OK);

    /* 2a. Selective 4->2 grant witness (Astra R2-B2: active 1->2), 0->0 idempotent, destroy(BUSY) */
    {
        sluice::ByteGate gate;
        SLC_CHECK(sluice::ByteGate::create(eng, 4, 1, false, gate) == SLC_OK);
        sluice::ByteGate other_gate;
        SLC_CHECK(sluice::ByteGate::create(eng, 4, 1, false, other_gate) == SLC_OK);

        slc_lease_token_t tok_a = 0;
        SLC_CHECK(slc_gate_acquire_sync(gate.native_handle(), nullptr, 0, SLC_LANE_FAST, 4, &tok_a) == SLC_OK);
        slc_lease_token_t other_tok = 0;
        SLC_CHECK(slc_gate_acquire_sync(other_gate.native_handle(), nullptr, 0, SLC_LANE_FAST, 2, &other_tok) == SLC_OK);

        /* Foreign gate, zero token, null gate, expansion & negative rejected with zero mutation */
        SLC_CHECK(slc_gate_shrink_lease(nullptr, tok_a, 2) == SLC_ERR_INVALID_ARG);
        SLC_CHECK(slc_gate_shrink_lease(gate.native_handle(), 0, 2) == SLC_ERR_INVALID_ARG);
        SLC_CHECK(slc_gate_shrink_lease(other_gate.native_handle(), tok_a, 2) == SLC_ERR_INVALID_ARG);
        SLC_CHECK(slc_gate_shrink_lease(gate.native_handle(), tok_a, 5) == SLC_ERR_INVALID_ARG);
        SLC_CHECK(slc_gate_shrink_lease(gate.native_handle(), tok_a, -1) == SLC_ERR_INVALID_ARG);

        slc_op_storage_t st_b{}, st_c{};
        GateCbRec rec_b{}, rec_c{};
        slc_lease_token_t dummy = 0;
        slc_op_t op_b = nullptr, op_c = nullptr;
        SLC_CHECK(slc_gate_acquire_async(gate.native_handle(), nullptr, 1, SLC_LANE_FAST, 2,
                                         &st_b, &record_gate_cb, &rec_b, &dummy, &op_b) == SLC_PENDING);
        SLC_CHECK(slc_gate_acquire_async(gate.native_handle(), nullptr, 2, SLC_LANE_FAST, 1,
                                         &st_c, &record_gate_cb, &rec_c, &dummy, &op_c) == SLC_PENDING);

        /* Equal-value 4 -> 4 with queued waiters B, C: MUST NOT call drain */
#if defined(SLUICE_ENABLE_TEST_HOOKS)
        const uint64_t drain_before_eq = g_drain_op_checks.load(std::memory_order_relaxed);
#endif
        SLC_CHECK(slc_gate_shrink_lease(gate.native_handle(), tok_a, 4) == SLC_OK);
#if defined(SLUICE_ENABLE_TEST_HOOKS)
        SLC_CHECK(g_drain_op_checks.load(std::memory_order_relaxed) == drain_before_eq);
#endif

        /* 4 -> 2: MUST grant B (need=2), MUST NOT grant C (need=1), active 1 -> 2 */
#if defined(SLUICE_ENABLE_TEST_HOOKS)
        const uint64_t drain_before_42 = g_drain_op_checks.load(std::memory_order_relaxed);
#endif
        SLC_CHECK(slc_gate_shrink_lease(gate.native_handle(), tok_a, 2) == SLC_OK);
#if defined(SLUICE_ENABLE_TEST_HOOKS)
        /* Positive control: drain hook IS wired and increments when drain runs */
        SLC_CHECK(g_drain_op_checks.load(std::memory_order_relaxed) > drain_before_42);
#endif
        SLC_CHECK(rec_b.calls == 1 && rec_b.ec == SLC_OK && rec_b.lease != 0);
        SLC_CHECK(rec_c.calls == 0);
        slc_gate_stats_t gs{};
        SLC_CHECK(gate.stats(gs) == SLC_OK);
        SLC_CHECK(gs.used_bytes == 4 && gs.active_leases == 2 && gs.queued_fast == 1);

        /* 2 -> 0: MUST grant C (need=1), active 2 -> 3, used == 3 */
        SLC_CHECK(slc_gate_shrink_lease(gate.native_handle(), tok_a, 0) == SLC_OK);
        SLC_CHECK(rec_c.calls == 1 && rec_c.ec == SLC_OK && rec_c.lease != 0);
        SLC_CHECK(gate.stats(gs) == SLC_OK);
        SLC_CHECK(gs.used_bytes == 3 && gs.active_leases == 3 && gs.queued_fast == 0);

        /* Same ungrantable waiter E (need=3): first shrink B (2 -> 1, avail=2 < 3) triggers real drain
         * proving g_drain_op_checks DOES increment (> 0) when E cannot be granted, then 0 -> 0 with
         * the exact same E MUST NOT enter drain (delta == 0). */
        slc_op_storage_t st_e{};
        GateCbRec rec_e{};
        slc_op_t op_e = nullptr;
        SLC_CHECK(slc_gate_acquire_async(gate.native_handle(), nullptr, 4, SLC_LANE_FAST, 3,
                                         &st_e, &record_gate_cb, &rec_e, &dummy, &op_e) == SLC_PENDING);
#if defined(SLUICE_ENABLE_TEST_HOOKS)
        const uint64_t drain_before_b21 = g_drain_op_checks.load(std::memory_order_relaxed);
#endif
        SLC_CHECK(slc_gate_shrink_lease(gate.native_handle(), rec_b.lease, 1) == SLC_OK); /* 2 -> 1 */
#if defined(SLUICE_ENABLE_TEST_HOOKS)
        SLC_CHECK(g_drain_op_checks.load(std::memory_order_relaxed) > drain_before_b21);
        const uint64_t drain_before_00 = g_drain_op_checks.load(std::memory_order_relaxed);
#endif
        SLC_CHECK(rec_e.calls == 0);
        SLC_CHECK(gate.stats(gs) == SLC_OK);
        SLC_CHECK(gs.used_bytes == 2 && gs.active_leases == 3 && gs.queued_fast == 1);

        SLC_CHECK(slc_gate_shrink_lease(gate.native_handle(), tok_a, 0) == SLC_OK); /* 0 -> 0 */
#if defined(SLUICE_ENABLE_TEST_HOOKS)
        SLC_CHECK(g_drain_op_checks.load(std::memory_order_relaxed) == drain_before_00);
#endif
        SLC_CHECK(rec_e.calls == 0);
        SLC_CHECK(gate.stats(gs) == SLC_OK);
        SLC_CHECK(gs.used_bytes == 2 && gs.active_leases == 3 && gs.queued_fast == 1);
        SLC_CHECK(slc_op_cancel(op_e));
        SLC_CHECK(rec_e.calls == 1 && rec_e.ec == SLC_ERR_CANCELLED);

        /* Release B and C; A is Held(0) -> destroy MUST return BUSY and NOT set closing_ */
        SLC_CHECK(slc_gate_release(gate.native_handle(), rec_b.lease) == SLC_OK);
        SLC_CHECK(slc_gate_release(gate.native_handle(), rec_c.lease) == SLC_OK);
        SLC_CHECK(slc_gate_destroy(gate.native_handle()) == SLC_ERR_BUSY);

        /* Deterministic stale-token test: acquire -> release -> shrink(stale) MUST return INVALID_ARG
         * with zero ledger mutation. */
        slc_lease_token_t tok_d = 0;
        SLC_CHECK(slc_gate_acquire_sync(gate.native_handle(), nullptr, 3, SLC_LANE_FAST, 1, &tok_d) == SLC_OK);
        SLC_CHECK(slc_gate_release(gate.native_handle(), tok_d) == SLC_OK);
        SLC_CHECK(gate.stats(gs) == SLC_OK);
        const int64_t used_before_stale = gs.used_bytes;
        const uint64_t active_before_stale = gs.active_leases;
        SLC_CHECK(slc_gate_shrink_lease(gate.native_handle(), tok_d, 0) == SLC_ERR_INVALID_ARG);
        SLC_CHECK(gate.stats(gs) == SLC_OK);
        SLC_CHECK(gs.used_bytes == used_before_stale && gs.active_leases == active_before_stale);

        SLC_CHECK(slc_gate_release(gate.native_handle(), tok_a) == SLC_OK);
        SLC_CHECK(slc_gate_release(other_gate.native_handle(), other_tok) == SLC_OK);
        SLC_CHECK(gate.close() == SLC_OK);
        SLC_CHECK(other_gate.close() == SLC_OK);
    }

    /* 2b. Oversized clamped lease (Fable F5) & Monster Slow shrink to 0 */
    {
        sluice::ByteGate gate;
        SLC_CHECK(sluice::ByteGate::create(eng, 1024, 256, true, gate) == SLC_OK);

        /* Request 4096 -> clamped eff_bytes = 1024 */
        slc_lease_token_t tok_m = 0;
        SLC_CHECK(slc_gate_acquire_sync(gate.native_handle(), nullptr, 0, SLC_LANE_SLOW, 4096, &tok_m) == SLC_OK);
        /* Above clamped eff_bytes (1024) but below raw request (4096) -> INVALID_ARG */
        SLC_CHECK(slc_gate_shrink_lease(gate.native_handle(), tok_m, 2048) == SLC_ERR_INVALID_ARG);
        SLC_CHECK(slc_gate_shrink_lease(gate.native_handle(), tok_m, 1024) == SLC_OK);

        /* Queue a second monster Slow(1024) */
        slc_op_storage_t st_s2{};
        GateCbRec rec_s2{};
        slc_lease_token_t dummy = 0;
        slc_op_t op_s2 = nullptr;
        SLC_CHECK(slc_gate_acquire_async(gate.native_handle(), nullptr, 1, SLC_LANE_SLOW, 1024,
                                         &st_s2, &record_gate_cb, &rec_s2, &dummy, &op_s2) == SLC_PENDING);

        /* Shrink Slow A -> 0: zeroes its used_slow_bytes contribution and immediately grants Slow B */
        SLC_CHECK(slc_gate_shrink_lease(gate.native_handle(), tok_m, 0) == SLC_OK);
        SLC_CHECK(rec_s2.calls == 1 && rec_s2.ec == SLC_OK && rec_s2.lease != 0);
        slc_gate_stats_t gs{};
        SLC_CHECK(gate.stats(gs) == SLC_OK);
        SLC_CHECK(gs.used_bytes == 1024 && gs.active_leases == 2);

        SLC_CHECK(slc_gate_release(gate.native_handle(), rec_s2.lease) == SLC_OK);
        SLC_CHECK(slc_gate_release(gate.native_handle(), tok_m) == SLC_OK);
        SLC_CHECK(gate.close() == SLC_OK);
    }

    /* 2c. Re-entrant gate_cb calling shrink + release + cancel */
    {
        sluice::ByteGate gate;
        SLC_CHECK(sluice::ByteGate::create(eng, 4, 1, false, gate) == SLC_OK);

        slc_lease_token_t tok_a = 0;
        SLC_CHECK(slc_gate_acquire_sync(gate.native_handle(), nullptr, 0, SLC_LANE_FAST, 4, &tok_a) == SLC_OK);

        slc_op_storage_t st_b{}, st_c{};
        GateCbRec rec_c{};
        ReentrantCtx rctx{};
        rctx.gate = gate.native_handle();
        slc_lease_token_t dummy = 0;
        slc_op_t op_b = nullptr, op_c = nullptr;
        SLC_CHECK(slc_gate_acquire_async(gate.native_handle(), nullptr, 1, SLC_LANE_FAST, 2,
                                         &st_b, &reentrant_gate_cb, &rctx, &dummy, &op_b) == SLC_PENDING);
        SLC_CHECK(slc_gate_acquire_async(gate.native_handle(), nullptr, 2, SLC_LANE_FAST, 2,
                                         &st_c, &record_gate_cb, &rec_c, &dummy, &op_c) == SLC_PENDING);
        rctx.cancel_target = op_c;

        SLC_CHECK(slc_gate_shrink_lease(gate.native_handle(), tok_a, 2) == SLC_OK);
        SLC_CHECK(rctx.calls == 1 && rctx.shrink_rc == SLC_OK && rctx.rel_rc == SLC_OK && rctx.cancel_res);
        SLC_CHECK(rec_c.calls == 1 && rec_c.ec == SLC_ERR_CANCELLED && rec_c.lease == 0);
        SLC_CHECK(slc_gate_release(gate.native_handle(), tok_a) == SLC_OK);
        SLC_CHECK(gate.close() == SLC_OK);
    }

    /* 2d. Concurrent shrink + release race stress (with startup barrier) */
    {
        sluice::ByteGate gate;
        SLC_CHECK(sluice::ByteGate::create(eng, 1024, 256, true, gate) == SLC_OK);
        for (int iter = 0; iter < 200; ++iter) {
            slc_lease_token_t tok = 0;
            SLC_CHECK(slc_gate_acquire_sync(gate.native_handle(), nullptr, 0, SLC_LANE_FAST, 512, &tok) == SLC_OK);
            std::atomic<int> ready{0};
            std::atomic<bool> go{false};
            slc_err_t shrink_rc = SLC_ERR_INTERNAL;
            slc_err_t rel_rc = SLC_ERR_INTERNAL;
            std::thread t1([&]() {
                ready.fetch_add(1, std::memory_order_acq_rel);
                while (!go.load(std::memory_order_acquire)) {}
                shrink_rc = slc_gate_shrink_lease(gate.native_handle(), tok, 128);
            });
            std::thread t2([&]() {
                ready.fetch_add(1, std::memory_order_acq_rel);
                while (!go.load(std::memory_order_acquire)) {}
                rel_rc = slc_gate_release(gate.native_handle(), tok);
            });
            while (ready.load(std::memory_order_acquire) < 2) {}
            go.store(true, std::memory_order_release);
            t1.join();
            t2.join();
            SLC_CHECK(rel_rc == SLC_OK);
            SLC_CHECK(shrink_rc == SLC_OK || shrink_rc == SLC_ERR_INVALID_ARG);
        }
        slc_gate_stats_t gs{};
        SLC_CHECK(gate.stats(gs) == SLC_OK);
        SLC_CHECK(gs.used_bytes == 0 && gs.active_leases == 0);
        SLC_CHECK(gate.close() == SLC_OK);
    }

    /* 2e. Shrink during engine closing with queued waiter B: B is cancelled, shrink updates ledger, 0 new grants */
    {
        sluice::ByteGate gate;
        SLC_CHECK(sluice::ByteGate::create(eng, 1024, 256, false, gate) == SLC_OK);
        slc_lease_token_t tok = 0;
        SLC_CHECK(slc_gate_acquire_sync(gate.native_handle(), nullptr, 0, SLC_LANE_FAST, 512, &tok) == SLC_OK);

        /* Queue real waiter B (need=768 -> PENDING; would be granted by shrink 512->128 if not closing) */
        slc_op_storage_t st_b{};
        GateCbRec rec_b{};
        slc_lease_token_t dummy = 0;
        slc_op_t op_b = nullptr;
        SLC_CHECK(slc_gate_acquire_async(gate.native_handle(), nullptr, 1, SLC_LANE_FAST, 768,
                                         &st_b, &record_gate_cb, &rec_b, &dummy, &op_b) == SLC_PENDING);
        slc_gate_stats_t gs{};
        SLC_CHECK(gate.stats(gs) == SLC_OK);
        SLC_CHECK(gs.queued_fast == 1 && gs.total_grants == 1);

        /* request_close() cancels queued B with ENGINE_CLOSING; subsequent shrink MUST NOT grant B */
        SLC_CHECK(eng.request_close() == SLC_OK);
        SLC_CHECK(rec_b.calls == 1 && rec_b.ec == SLC_ERR_ENGINE_CLOSING && rec_b.lease == 0);

        SLC_CHECK(slc_gate_shrink_lease(gate.native_handle(), tok, 128) == SLC_OK);
        SLC_CHECK(gate.stats(gs) == SLC_OK);
        SLC_CHECK(gs.used_bytes == 128 && gs.active_leases == 1 && gs.queued_fast == 0 && gs.total_grants == 1);
        SLC_CHECK(rec_b.calls == 1 && rec_b.lease == 0);

        SLC_CHECK(slc_gate_release(gate.native_handle(), tok) == SLC_OK);
        SLC_CHECK(gate.close() == SLC_OK);
    }

    SLC_CHECK(eng.close(5000) == SLC_OK);
}

/* ============================================================================
 * 3. ResourceLane Priority Ordering, Aging (7/8/9), Zero-Alloc & Group Cancel
 * ============================================================================ */
struct LaneOrderCtx {
    std::vector<int>* order = nullptr;
    int id = 0;
    std::atomic<int>* done_count = nullptr;
};

slc_err_t record_order_leaf(uint32_t /*pid*/, void* /*pctx*/, void* leaf_ctx) noexcept {
    auto* c = static_cast<LaneOrderCtx*>(leaf_ctx);
    c->order->push_back(c->id);
    return SLC_OK;
}

void record_order_done(void* done_ctx, slc_err_t op_ec, slc_err_t leaf_rc) noexcept {
    auto* c = static_cast<LaneOrderCtx*>(done_ctx);
    SLC_CHECK(op_ec == SLC_OK && leaf_rc == SLC_OK);
    c->done_count->fetch_add(1, std::memory_order_relaxed);
}

struct BlockingLeafCtx {
    std::atomic<bool> entered{false};
    std::atomic<bool> release{false};
};

slc_err_t blocking_leaf(uint32_t /*pid*/, void* /*pctx*/, void* leaf_ctx) noexcept {
    auto* b = static_cast<BlockingLeafCtx*>(leaf_ctx);
    b->entered.store(true, std::memory_order_release);
    while (!b->release.load(std::memory_order_acquire)) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return SLC_OK;
}

struct CancelRec {
    std::atomic<int> calls{0};
    std::atomic<slc_err_t> ec{SLC_OK};
    std::atomic<int> leaf_calls{0};
};

slc_err_t count_leaf(uint32_t /*pid*/, void* /*pctx*/, void* leaf_ctx) noexcept {
    static_cast<CancelRec*>(leaf_ctx)->leaf_calls.fetch_add(1, std::memory_order_relaxed);
    return SLC_OK;
}

void count_done(void* done_ctx, slc_err_t op_ec, slc_err_t /*leaf_rc*/) noexcept {
    auto* r = static_cast<CancelRec*>(done_ctx);
    r->ec.store(op_ec, std::memory_order_relaxed);
    r->calls.fetch_add(1, std::memory_order_relaxed);
}

void test_lane_priority_and_group_cancel() {
    std::printf("[3/5] ResourceLane priority, aging 7/8/9, zero-alloc & 4-scenario Group cancel tests...\n");
    sluice::EngineOptions opts;
    opts.compute_threads(2);
    sluice::Engine eng;
    SLC_CHECK(sluice::Engine::create(opts, eng) == SLC_OK);

    /* 3a. Full uint64_t priority ordering + equal-key FIFO + 7/8/9 aging on real lane */
    {
        sluice::ResourceLane lane;
        SLC_CHECK(sluice::ResourceLane::create(eng, 1, 0, nullptr, lane) == SLC_OK);

        BlockingLeafCtx blocker;
        std::thread holder([&]() {
            slc_err_t lrc = SLC_ERR_INTERNAL;
            SLC_CHECK(lane.run_sync_prio(nullptr, 0, SLC_LANE_FAST, 0, &blocking_leaf, &blocker, &lrc) == SLC_OK);
            SLC_CHECK(lrc == SLC_OK);
        });
        while (!blocker.entered.load(std::memory_order_acquire)) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }

        /* Queue A(UINT64_MAX), B(UINT64_MAX), then 10 high-prio ops with varied keys (0, 1, 1, ...) */
        std::vector<int> order;
        std::atomic<int> done_count{0};
        constexpr int kN = 12;
        std::vector<slc_op_storage_t> storages(kN);
        std::vector<LaneOrderCtx> ctxs(kN);
        const uint64_t keys[kN] = {
            UINT64_MAX, UINT64_MAX, /* A=0, B=1 */
            10, 5, 5, 0, 1, 2, 3, 4, 6, 7 /* 10 high-prio ops (ids 2..11) */
        };
        for (int i = 0; i < kN; ++i) {
            ctxs[i] = {&order, i, &done_count};
            slc_err_t lrc = SLC_OK;
            slc_op_t op = nullptr;
            SLC_CHECK(lane.run_async_prio(nullptr, static_cast<uint32_t>(i), SLC_LANE_FAST, keys[i],
                                          &storages[i], &record_order_leaf, &ctxs[i],
                                          &record_order_done, &ctxs[i], &lrc, &op) == SLC_PENDING);
            SLC_CHECK(op != nullptr);
        }

        blocker.release.store(true, std::memory_order_release);
        holder.join();

        SLC_CHECK(done_count.load() == kN);
        SLC_CHECK(order.size() == static_cast<size_t>(kN));
        /* First 8 must be lowest 8 keys in (key, fifo) order:
         * 0(id=5), 1(id=6), 2(id=7), 3(id=8), 4(id=9), 5(id=3), 5(id=4), 6(id=10)
         * 9th MUST be aged FIFO head A(id=0)!
         * 10th & 11th: 7(id=11), 10(id=2); 12th: B(id=1). */
        const int expected[kN] = {5, 6, 7, 8, 9, 3, 4, 10, 0, 11, 2, 1};
        for (int i = 0; i < kN; ++i) {
            SLC_CHECK(order[static_cast<size_t>(i)] == expected[i]);
        }
        /* Also verify full 64-bit priority key ordering (high 32 bits not truncated):
         * submit 0x100000005 before 5 -> 5 MUST run before 0x100000005. */
        {
            BlockingLeafCtx b64;
            std::thread h64([&]() {
                slc_err_t lrc = SLC_ERR_INTERNAL;
                SLC_CHECK(lane.run_sync_prio(nullptr, 0, SLC_LANE_FAST, 0, &blocking_leaf, &b64, &lrc) == SLC_OK);
            });
            while (!b64.entered.load(std::memory_order_acquire)) {
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
            std::vector<int> ord64;
            std::atomic<int> dc64{0};
            slc_op_storage_t st64[2]{};
            LaneOrderCtx c64[2] = {{&ord64, 0, &dc64}, {&ord64, 1, &dc64}};
            slc_err_t lrc = SLC_OK;
            slc_op_t op = nullptr;
            SLC_CHECK(lane.run_async_prio(nullptr, 0, SLC_LANE_FAST, UINT64_C(0x100000005),
                                          &st64[0], &record_order_leaf, &c64[0],
                                          &record_order_done, &c64[0], &lrc, &op) == SLC_PENDING);
            SLC_CHECK(lane.run_async_prio(nullptr, 1, SLC_LANE_FAST, UINT64_C(5),
                                          &st64[1], &record_order_leaf, &c64[1],
                                          &record_order_done, &c64[1], &lrc, &op) == SLC_PENDING);
            b64.release.store(true, std::memory_order_release);
            h64.join();
            SLC_CHECK(dc64.load() == 2 && ord64.size() == 2u && ord64[0] == 1 && ord64[1] == 0);
        }
        SLC_CHECK(lane.close() == SLC_OK);
    }

    /* 3b. Zero hot-path heap allocation check via global operator new/delete + dlsym malloc/free counters */
    {
        sluice::ResourceLane lane;
#if defined(SLUICE_TEST_COUNT_MALLOC)
        /* Cross-DSO positive control: ResourceLane::create inside libsluice.so must hit malloc counter */
        const uint64_t lib_create_malloc_before = sluice_test_malloc_calls();
#endif
        SLC_CHECK(sluice::ResourceLane::create(eng, 1, 0, nullptr, lane) == SLC_OK);
#if defined(SLUICE_TEST_COUNT_MALLOC)
        SLC_CHECK(sluice_test_malloc_calls() > lib_create_malloc_before);
#endif
        BlockingLeafCtx blocker;
        std::thread holder([&]() {
            slc_err_t lrc = SLC_OK;
            SLC_CHECK(lane.run_sync(nullptr, 0, SLC_LANE_FAST, &blocking_leaf, &blocker, &lrc) == SLC_OK);
        });
        while (!blocker.entered.load(std::memory_order_acquire)) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }

        slc_op_storage_t st[8]{};
        CancelRec rec[8]{};
        slc_op_t ops[8]{};
#if defined(SLUICE_TEST_COUNT_NEW)
        /* Positive control self-checks: prove global operator new (and malloc/free on POSIX) counters work */
        const uint64_t self_before = g_new_calls.load(std::memory_order_relaxed);
        int* volatile probe_alloc = new int(42);
        delete probe_alloc;
        SLC_CHECK(g_new_calls.load(std::memory_order_relaxed) == self_before + 1u);
#if defined(_WIN32)
        std::printf("  test_v02_features: win32_cross_dll_alloc_interpose=unmeasured (EXE-only)\n");
#endif

#if defined(SLUICE_TEST_COUNT_MALLOC)
        const uint64_t malloc_self_before = sluice_test_malloc_calls();
        const uint64_t free_self_before = sluice_test_free_calls();
        void* volatile p = std::malloc(64);
        SLC_CHECK(p != nullptr);
        std::free(p);
        SLC_CHECK(sluice_test_malloc_calls() == malloc_self_before + 1u);
        SLC_CHECK(sluice_test_free_calls() == free_self_before + 1u);
#endif

        const uint64_t enq_new_before = g_new_calls.load(std::memory_order_relaxed);
#if defined(SLUICE_TEST_COUNT_MALLOC)
        const uint64_t enq_malloc_before = sluice_test_malloc_calls();
        const uint64_t enq_free_before = sluice_test_free_calls();
#endif
#else
        std::printf("  [SKIP] global operator new and malloc/free counters disabled under Sanitizer build\n");
#endif
        for (int i = 0; i < 8; ++i) {
            slc_err_t lrc = SLC_OK;
            SLC_CHECK(lane.run_async_prio(nullptr, static_cast<uint32_t>(i), SLC_LANE_FAST,
                                          static_cast<uint64_t>(8 - i), &st[i],
                                          &count_leaf, &rec[i], &count_done, &rec[i],
                                          &lrc, &ops[i]) == SLC_PENDING);
        }
#if defined(SLUICE_TEST_COUNT_NEW)
        SLC_CHECK(g_new_calls.load(std::memory_order_relaxed) == enq_new_before);
#if defined(SLUICE_TEST_COUNT_MALLOC)
        SLC_CHECK(sluice_test_malloc_calls() == enq_malloc_before);
        SLC_CHECK(sluice_test_free_calls() == enq_free_before);
#endif
        const uint64_t can_new_before = g_new_calls.load(std::memory_order_relaxed);
#if defined(SLUICE_TEST_COUNT_MALLOC)
        const uint64_t can_malloc_before = sluice_test_malloc_calls();
        const uint64_t can_free_before = sluice_test_free_calls();
#endif
#endif
        for (int i = 0; i < 8; ++i) {
            SLC_CHECK(slc_op_cancel(ops[i]));
        }
#if defined(SLUICE_TEST_COUNT_NEW)
        SLC_CHECK(g_new_calls.load(std::memory_order_relaxed) == can_new_before);
#if defined(SLUICE_TEST_COUNT_MALLOC)
        SLC_CHECK(sluice_test_malloc_calls() == can_malloc_before);
        SLC_CHECK(sluice_test_free_calls() == can_free_before);
#endif
#endif
        blocker.release.store(true, std::memory_order_release);
        holder.join();
        for (int i = 0; i < 8; ++i) {
            SLC_CHECK(rec[i].leaf_calls.load() == 0);
            SLC_CHECK(rec[i].calls.load() == 1 && rec[i].ec.load() == SLC_ERR_CANCELLED);
        }
        SLC_CHECK(lane.close() == SLC_OK);
    }

    /* 3c. Group Cancel 4 scenarios:
     *     (1) Pre-cancelled group direct fast-path sync/async
     *     (2) Cancel tree minimum (high-prio) while queued
     *     (3) Cancel FIFO head at aging limit (intra_skip == 8)
     *     (4) Two groups with identical ordinal isolated by group pointer */
    {
        sluice::ResourceLane lane;
        SLC_CHECK(sluice::ResourceLane::create(eng, 1, 0, nullptr, lane) == SLC_OK);

        /* Scenario 1: Pre-cancelled group direct fast-path */
        {
            sluice::TaskGroup grp;
            SLC_CHECK(sluice::TaskGroup::create(eng, SLC_LANE_FAST, 0, grp) == SLC_OK);
            SLC_CHECK(grp.request_cancel(0, SLC_ERR_CANCELLED) == SLC_OK);

            CancelRec rec{};
            slc_err_t lrc = SLC_OK;
            SLC_CHECK(lane.run_sync_prio(grp.native_handle(), 0, SLC_LANE_FAST, 1,
                                         &count_leaf, &rec, &lrc) == SLC_ERR_CANCELLED);
            slc_op_storage_t st{};
            slc_op_t op = nullptr;
            SLC_CHECK(lane.run_async_prio(grp.native_handle(), 0, SLC_LANE_FAST, 1,
                                          &st, &count_leaf, &rec, &count_done, &rec,
                                          &lrc, &op) == SLC_ERR_CANCELLED);
            SLC_CHECK(op == nullptr && rec.leaf_calls.load() == 0 && rec.calls.load() == 0);
            SLC_CHECK(grp.seal() == SLC_OK);
            SLC_CHECK(grp.wait_sync() == SLC_OK);
            SLC_CHECK(grp.close() == SLC_OK);
        }

        /* Scenarios 2 & 4: Cancel tree min in grp1 while grp2 with SAME ordinal stays alive */
        {
            sluice::TaskGroup grp1, grp2;
            SLC_CHECK(sluice::TaskGroup::create(eng, SLC_LANE_FAST, 0, grp1) == SLC_OK);
            SLC_CHECK(sluice::TaskGroup::create(eng, SLC_LANE_FAST, 0, grp2) == SLC_OK);

            BlockingLeafCtx blocker;
            std::thread holder([&]() {
                slc_err_t lrc = SLC_OK;
                SLC_CHECK(lane.run_sync(nullptr, 0, SLC_LANE_FAST, &blocking_leaf, &blocker, &lrc) == SLC_OK);
            });
            while (!blocker.entered.load(std::memory_order_acquire)) {
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }

            slc_op_storage_t st1{}, st2{};
            CancelRec rec1{}, rec2{};
            slc_err_t lrc = SLC_OK;
            slc_op_t op1 = nullptr, op2 = nullptr;
            /* Enqueue grp2/key=10 FIRST so grp1/key=1 is strictly the tree minimum (NOT FIFO head) */
            SLC_CHECK(lane.run_async_prio(grp2.native_handle(), 5, SLC_LANE_FAST, 10,
                                          &st2, &count_leaf, &rec2, &count_done, &rec2, &lrc, &op2) == SLC_PENDING);
            SLC_CHECK(lane.run_async_prio(grp1.native_handle(), 5, SLC_LANE_FAST, 1,
                                          &st1, &count_leaf, &rec1, &count_done, &rec1, &lrc, &op1) == SLC_PENDING);

            /* Cancel grp1 (tree min) -> grp2 with same ordinal MUST succeed */
            SLC_CHECK(grp1.request_cancel(5, SLC_ERR_CANCELLED) == SLC_OK);
            blocker.release.store(true, std::memory_order_release);
            holder.join();

            SLC_CHECK(rec1.calls.load() == 1 && rec1.ec.load() == SLC_ERR_CANCELLED && rec1.leaf_calls.load() == 0);
            SLC_CHECK(rec2.calls.load() == 1 && rec2.ec.load() == SLC_OK && rec2.leaf_calls.load() == 1);

            SLC_CHECK(grp1.seal() == SLC_OK && grp1.wait_sync() == SLC_OK && grp1.close() == SLC_OK);
            SLC_CHECK(grp2.seal() == SLC_OK && grp2.wait_sync() == SLC_OK && grp2.close() == SLC_OK);
        }

        /* Scenario 3: Cancel FIFO head at aging limit (intra_skip == 8) */
        {
            sluice::TaskGroup grp_head;
            SLC_CHECK(sluice::TaskGroup::create(eng, SLC_LANE_FAST, 0, grp_head) == SLC_OK);

            BlockingLeafCtx blocker;
            std::thread holder([&]() {
                slc_err_t lrc = SLC_OK;
                SLC_CHECK(lane.run_sync(nullptr, 0, SLC_LANE_FAST, &blocking_leaf, &blocker, &lrc) == SLC_OK);
            });
            while (!blocker.entered.load(std::memory_order_acquire)) {
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }

            /* Enqueue FIFO head (in grp_head, key=100), second low-prio (key=90), and 9 high-prio (key=1).
             * In the 8th high-prio leaf_fn, cancel grp_head right before intra_skip reaches 8! */
            struct MidCancelCtx {
                slc_group_t grp = nullptr;
                int step = 0;
                std::vector<int>* order = nullptr;
                int id = 0;
                std::atomic<int>* done_cnt = nullptr;
            };
            auto mid_leaf = [](uint32_t, void*, void* ctx) noexcept -> slc_err_t {
                auto* m = static_cast<MidCancelCtx*>(ctx);
                m->order->push_back(m->id);
                if (m->step == 8) {
                    /* Publish cancel on grp_head while 8th high-prio holds permit */
                    SLC_CHECK(slc_group_request_cancel(m->grp, 0, SLC_ERR_CANCELLED) == SLC_OK);
                }
                return SLC_OK;
            };
            auto mid_done = [](void* ctx, slc_err_t ec, slc_err_t) noexcept {
                auto* m = static_cast<MidCancelCtx*>(ctx);
                SLC_CHECK(ec == SLC_OK);
                m->done_cnt->fetch_add(1, std::memory_order_relaxed);
            };

            slc_op_storage_t st_head{}, st_second{}, st_hi[9]{};
            CancelRec rec_head{};
            std::vector<int> order;
            std::atomic<int> done_cnt{0};
            MidCancelCtx ctx_second{grp_head.native_handle(), 0, &order, 100, &done_cnt};
            MidCancelCtx ctx_hi[9];
            slc_err_t lrc = SLC_OK;
            slc_op_t op = nullptr;

            SLC_CHECK(lane.run_async_prio(grp_head.native_handle(), 0, SLC_LANE_FAST, 100,
                                          &st_head, &count_leaf, &rec_head, &count_done, &rec_head,
                                          &lrc, &op) == SLC_PENDING);
            SLC_CHECK(lane.run_async_prio(nullptr, 1, SLC_LANE_FAST, 90,
                                          &st_second, mid_leaf, &ctx_second, mid_done, &ctx_second,
                                          &lrc, &op) == SLC_PENDING);
            for (int i = 0; i < 9; ++i) {
                ctx_hi[i] = {grp_head.native_handle(), i + 1, &order, i + 1, &done_cnt};
                SLC_CHECK(lane.run_async_prio(nullptr, static_cast<uint32_t>(i + 2), SLC_LANE_FAST, 1,
                                              &st_hi[i], mid_leaf, &ctx_hi[i], mid_done, &ctx_hi[i],
                                              &lrc, &op) == SLC_PENDING);
            }

            blocker.release.store(true, std::memory_order_release);
            holder.join();

            SLC_CHECK(rec_head.calls.load() == 1 && rec_head.ec.load() == SLC_ERR_CANCELLED);
            SLC_CHECK(rec_head.leaf_calls.load() == 0);
            SLC_CHECK(done_cnt.load() == 10);
            /* After 8 high-prio ops (1..8) run, grp_head is cancelled while intra_skip==8;
             * second low-prio (id=100) becomes new FIFO head and is immediately aged-picked as 9th! */
            SLC_CHECK(order.size() == 10u);
            for (int i = 0; i < 8; ++i) {
                SLC_CHECK(order[static_cast<size_t>(i)] == i + 1);
            }
            SLC_CHECK(order[8] == 100);
            SLC_CHECK(order[9] == 9);

            SLC_CHECK(grp_head.seal() == SLC_OK && grp_head.wait_sync() == SLC_OK && grp_head.close() == SLC_OK);
        }

        SLC_CHECK(lane.close() == SLC_OK);
    }

    SLC_CHECK(eng.close(5000) == SLC_OK);
}

/* ============================================================================
 * 4. CondVar::wait_until_ms_impl Short-Chunk Continuation & Raw Clock Tests
 * ============================================================================ */
void test_condvar_chunked_wait() {
    std::printf("[4/5] CondVar::wait_until_ms_impl short-chunk continuation tests...\n");
    sluice::core::Mutex mu;
    sluice::core::CondVar cv;

#if defined(SLUICE_ENABLE_TEST_HOOKS)
    /* Positive control: prove sluice_test_monotonic_now_ms hook is wired before snapshotting baseline */
    const uint64_t probe_before = g_clock_hook_calls.load(std::memory_order_relaxed);
    (void)sluice::core::monotonic_now_ms();
    const uint64_t probe_after = g_clock_hook_calls.load(std::memory_order_relaxed);
    g_clock_pos_delta = probe_after - probe_before;
    SLC_CHECK(g_clock_pos_delta == 1u);
    const uint64_t hooks_before = probe_after;
#endif

    /* 4a. Already expired deadline returns false immediately with 0 chunks */
    {
        sluice::core::LockGuard lk(mu);
        uint32_t chunks = 99;
        const uint64_t now = sluice::core::raw_monotonic_now_ms();
        SLC_CHECK(!cv.wait_until_ms_impl(mu, now, 5, &chunks));
        SLC_CHECK(chunks == 0u);
    }

    /* 4b-single. Deterministic single-chunk return assertion (Astra R2 B3):
     *     Single call with abs_deadline = now + 200ms, max_rel_ms = 10ms, and NO broadcast:
     *     MUST return true (yielding control back to caller's predicate loop after at most one
     *     10ms chunk) and take < 35ms (never sleeping an extra chunk or until 200ms). */
    {
        sluice::core::LockGuard lk(mu);
        uint32_t single_chunks = 0;
        const uint64_t start = sluice::core::raw_monotonic_now_ms();
        const bool cont = cv.wait_until_ms_impl(mu, start + 200u, 10u, &single_chunks);
        const uint64_t elapsed_ms = sluice::core::raw_monotonic_now_ms() - start;
        SLC_CHECK(cont);
        SLC_CHECK(single_chunks == 1u);
        SLC_CHECK(elapsed_ms < 35u);
    }

    /* 4b. No-notification multi-chunk continuation through outer predicate loop:
     *     35ms deadline with 5ms cap MUST NOT time out early and MUST take >= 2 chunks */
    {
        sluice::core::LockGuard lk(mu);
        uint32_t total_chunks = 0;
        const uint64_t start = sluice::core::raw_monotonic_now_ms();
        const uint64_t abs_deadline = start + 35u;
        bool timed_out = false;
        for (;;) {
            uint32_t c = 0;
            const bool cont = cv.wait_until_ms_impl(mu, abs_deadline, 5u, &c);
            total_chunks += c;
            if (!cont) {
                timed_out = true;
                break;
            }
        }
        const uint64_t end = sluice::core::raw_monotonic_now_ms();
        SLC_CHECK(timed_out);
        SLC_CHECK(end >= abs_deadline);
        SLC_CHECK(total_chunks >= 2u);
    }

    /* 4c. Cross-chunk-boundary broadcast regression (Astra pkt2 B1):
     *     Waiter uses cap=20ms, deadline=200ms. Producer holds mutex across the 20ms chunk boundary,
     *     sets ready=true at ~25ms and calls notify_all(). Waiter MUST wake promptly (< 80ms),
     *     never sleeping until the 200ms final deadline. */
    {
        bool ready = false;
        std::thread producer;
        uint64_t elapsed_ms = 0;
        {
            sluice::core::LockGuard lk(mu);
            const uint64_t start = sluice::core::raw_monotonic_now_ms();
            const uint64_t abs_deadline = start + 200u;
            producer = std::thread([&]() {
                std::this_thread::sleep_for(std::chrono::milliseconds(10));
                sluice::core::LockGuard plk(mu);
                /* Hold mutex across the 20ms chunk boundary so waiter's chunk 1 ETIMEDOUT
                 * blocks re-acquiring mu while producer sets ready=true and broadcasts */
                std::this_thread::sleep_for(std::chrono::milliseconds(15));
                ready = true;
                cv.notify_all();
            });
            while (!ready) {
                const bool cont = cv.wait_until_ms_impl(mu, abs_deadline, 20u, nullptr);
                if (!cont) {
                    break;
                }
            }
            elapsed_ms = sluice::core::raw_monotonic_now_ms() - start;
            SLC_CHECK(ready);
            SLC_CHECK(elapsed_ms < 80u);
        }
        producer.join();
    }

    /* 4d. Notification wakes chunked wait cleanly (including UINT64_MAX deadline) */
    {
        bool ready = false;
        std::thread notifier;
        {
            sluice::core::LockGuard lk(mu);
            notifier = std::thread([&]() {
                std::this_thread::sleep_for(std::chrono::milliseconds(15));
                sluice::core::LockGuard nlk(mu);
                ready = true;
                cv.notify_one();
            });
            while (!ready) {
                const bool woken = cv.wait_until_ms_impl(mu, UINT64_MAX, 50u, nullptr);
                SLC_CHECK(woken);
            }
        }
        notifier.join();
    }

#if defined(SLUICE_ENABLE_TEST_HOOKS)
    /* wait_until_ms_impl MUST use raw_monotonic_now_ms() and NEVER consume test hook calls */
    const uint64_t hooks_after = g_clock_hook_calls.load(std::memory_order_relaxed);
    g_wait_hook_delta = hooks_after - hooks_before;
    SLC_CHECK(g_wait_hook_delta == 0u);
#endif
}

/* ============================================================================
 * 5. Partial-occupancy ResourceLane progress (capacity_k=3, fast_reserve_k=1)
 * ============================================================================ */
void test_lane_partial_occupancy() {
    std::printf("[5/5] ResourceLane partial-occupancy priority progress test...\n");
    sluice::EngineOptions opts;
    opts.compute_threads(2);
    sluice::Engine eng;
    SLC_CHECK(sluice::Engine::create(opts, eng) == SLC_OK);

    sluice::ResourceLane lane;
    SLC_CHECK(sluice::ResourceLane::create(eng, 3, 1, nullptr, lane) == SLC_OK);

    BlockingLeafCtx b1, b2, b3;
    std::thread t1([&]() { slc_err_t r = SLC_OK; SLC_CHECK(lane.run_sync(nullptr, 0, SLC_LANE_SLOW, &blocking_leaf, &b1, &r) == SLC_OK); });
    std::thread t2([&]() { slc_err_t r = SLC_OK; SLC_CHECK(lane.run_sync(nullptr, 1, SLC_LANE_SLOW, &blocking_leaf, &b2, &r) == SLC_OK); });
    /* Slow permits require active_permits < capacity_k - fast_reserve_k (2), so let both Slow
     * holders acquire before starting the Fast holder that consumes the fast_reserve_k slot. */
    while (!b1.entered.load(std::memory_order_acquire) ||
           !b2.entered.load(std::memory_order_acquire)) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    std::thread t3([&]() { slc_err_t r = SLC_OK; SLC_CHECK(lane.run_sync(nullptr, 2, SLC_LANE_FAST, &blocking_leaf, &b3, &r) == SLC_OK); });
    while (!b3.entered.load(std::memory_order_acquire)) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }

    std::vector<int> order;
    std::atomic<int> done_cnt{0};
    slc_op_storage_t st[2]{};
    LaneOrderCtx ctx[2] = {{&order, 0, &done_cnt}, {&order, 1, &done_cnt}};
    slc_err_t lrc = SLC_OK;
    slc_op_t op = nullptr;
    SLC_CHECK(lane.run_async_prio(nullptr, 3, SLC_LANE_FAST, 100, &st[0],
                                  &record_order_leaf, &ctx[0], &record_order_done, &ctx[0], &lrc, &op) == SLC_PENDING);
    SLC_CHECK(lane.run_async_prio(nullptr, 4, SLC_LANE_FAST, 1, &st[1],
                                  &record_order_leaf, &ctx[1], &record_order_done, &ctx[1], &lrc, &op) == SLC_PENDING);

    /* Release just 1 permit (active: 3 -> 2 < 3) -> high-prio op 1 must grant immediately! */
    b3.release.store(true, std::memory_order_release);
    t3.join();
    SLC_CHECK(done_cnt.load() == 2);
    SLC_CHECK(order.size() == 2u && order[0] == 1 && order[1] == 0);

    b1.release.store(true, std::memory_order_release);
    b2.release.store(true, std::memory_order_release);
    t1.join();
    t2.join();
    SLC_CHECK(lane.close() == SLC_OK);
    SLC_CHECK(eng.close(5000) == SLC_OK);
}

} // namespace

int main() {
    test_rb_tree_and_priority_queue_differential();
    test_gate_shrink_lease();
    test_lane_priority_and_group_cancel();
    test_condvar_chunked_wait();
    test_lane_partial_occupancy();
#if defined(SLUICE_ENABLE_TEST_HOOKS)
    SLC_CHECK(g_clock_pos_delta == 1u && g_wait_hook_delta == 0u);
    std::printf("test_v02_features: hooks=1 clock_pos=+%llu wait_delta=%llu\n",
                static_cast<unsigned long long>(g_clock_pos_delta),
                static_cast<unsigned long long>(g_wait_hook_delta));
#else
    std::printf("test_v02_features: hooks=0\n");
#endif
    std::printf("test_v02_features passed\n");
    return 0;
}
