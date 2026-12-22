#include "core/op_state.h"
#include "core/timer_heap.h"

#include <sluice/sluice_c.h>

#include <atomic>
#include <chrono>
#include <cinttypes>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <mutex>
#include <random>
#include <set>
#include <thread>
#include <type_traits>
#include <vector>

extern "C" uint64_t sluice_test_malloc_calls() noexcept;

#define P1_CHECK(cond)                                                                      \
    do {                                                                                    \
        if (!(cond)) {                                                                      \
            std::fprintf(stderr, "[P1_FAIL] %s:%d: %s\n", __FILE__, __LINE__, #cond);       \
            std::fflush(stderr);                                                            \
            std::abort();                                                                   \
        }                                                                                   \
    } while (0)

#if defined(SLUICE_ENABLE_TEST_HOOKS)
namespace {
std::atomic<void*> g_hook_target{nullptr};
std::atomic<bool>  g_hook_fire_entered{false};
std::atomic<bool>  g_hook_fire_release{false};
std::atomic<bool>  g_hook_cancel_sync_entered{false};
} // namespace

#if defined(_WIN32)
#  define SLUICE_TEST_HOOK_EXPORT __declspec(dllexport)
#else
#  define SLUICE_TEST_HOOK_EXPORT
#endif

extern "C" SLUICE_TEST_HOOK_EXPORT void sluice_test_on_timer_before_target_fire(void* target) {
    if (target != nullptr && target == g_hook_target.load(std::memory_order_acquire)) {
        g_hook_fire_entered.store(true, std::memory_order_release);
        while (!g_hook_fire_release.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
    }
}

extern "C" SLUICE_TEST_HOOK_EXPORT void sluice_test_on_timer_cancel_sync_wait(void* target) {
    if (target != nullptr && target == g_hook_target.load(std::memory_order_acquire)) {
        g_hook_cancel_sync_entered.store(true, std::memory_order_release);
        g_hook_fire_release.store(true, std::memory_order_release);
    }
}
#endif

namespace {

using sluice::core::DeadlineRbTraits;
using sluice::core::DeadlineRbTree;
using sluice::core::IntrusiveOpQueue;
using sluice::core::IntrusiveOpRbTree;
using sluice::core::IntrusiveRbTree;
using sluice::core::LanePrioRbTraits;
using sluice::core::OpState;

template <typename Traits>
struct TraitsCmp {
    bool operator()(const OpState* a, const OpState* b) const noexcept {
        return Traits::less(a, b);
    }
};

template <typename Traits>
int verify_rb_subtree(const OpState* node, const OpState* expected_parent,
                      std::vector<const OpState*>& inorder) {
    if (node == nullptr) {
        return 1; /* Black leaf sentinel contributes 1 */
    }
    P1_CHECK(Traits::parent(node) == expected_parent);
    const OpState* left = Traits::left(node);
    const OpState* right = Traits::right(node);

    if (Traits::is_red(node)) {
        P1_CHECK(!Traits::is_red(left));
        P1_CHECK(!Traits::is_red(right));
    }
    if (left != nullptr) {
        P1_CHECK(Traits::less(left, node));
    }
    if (right != nullptr) {
        P1_CHECK(Traits::less(node, right));
    }

    const int bh_left = verify_rb_subtree<Traits>(left, node, inorder);
    inorder.push_back(node);
    const int bh_right = verify_rb_subtree<Traits>(right, node, inorder);
    P1_CHECK(bh_left == bh_right);
    return bh_left + (Traits::is_red(node) ? 0 : 1);
}

template <typename Traits>
void verify_rb_invariants(const IntrusiveRbTree<Traits>& tree,
                          const std::set<OpState*, TraitsCmp<Traits>>& ref) {
    P1_CHECK(tree.count() == ref.size());
    P1_CHECK(tree.empty() == ref.empty());
    if (ref.empty()) {
        P1_CHECK(tree.root_ == nullptr);
        P1_CHECK(tree.min() == nullptr);
        return;
    }
    P1_CHECK(tree.root_ != nullptr);
    P1_CHECK(!Traits::is_red(tree.root_));
    P1_CHECK(Traits::parent(tree.root_) == nullptr);

    std::vector<const OpState*> inorder;
    inorder.reserve(ref.size());
    (void)verify_rb_subtree<Traits>(tree.root_, nullptr, inorder);
    P1_CHECK(inorder.size() == ref.size());

    size_t idx = 0;
    for (const OpState* expected : ref) {
        P1_CHECK(inorder[idx] == expected);
        ++idx;
    }
    P1_CHECK(tree.min() == *ref.begin());
}

void test_op_state_layout_and_union_isolation() {
    std::printf("  [1/7] OpState layout, standard-layout, union isolation...\n");
    static_assert(sizeof(OpState) <= sizeof(slc_op_storage_t), "OpState <= 256B");
    static_assert(alignof(OpState) <= alignof(slc_op_storage_t), "OpState align <= 16B");
    static_assert(offsetof(OpState, cq_link) == 0u, "cq_link at offset 0");
    static_assert(std::is_standard_layout<OpState>::value, "standard layout");
    static_assert(std::is_trivially_destructible<OpState>::value, "trivially destructible");
    static_assert(offsetof(OpState, dl_rb_parent) >=
                      offsetof(OpState, payload) + sizeof(OpState::KindPayload),
                  "dl_rb_* disjoint from payload");
    static_assert((OpState::kFlagDlRbRed &
                   (OpState::kFlagHasDeadline | OpState::kFlagHasCq |
                    OpState::kFlagTrackLatency | OpState::kFlagSyncWaiter)) == 0u,
                  "kFlagDlRbRed must not collide with other op_flags");

    P1_CHECK(sizeof(OpState) <= 256u);
    std::printf("        sizeof(OpState) = %zu bytes (limit %zu bytes)\n",
                sizeof(OpState), sizeof(slc_op_storage_t));

    OpState op{};
    op.op_flags = OpState::kFlagHasDeadline | OpState::kFlagDlRbRed;
    op.dl_rb_parent = &op;
    op.dl_rb_left = nullptr;
    op.dl_rb_right = nullptr;

    op.payload.gate = OpState::GateFields{4096, 0x12345678ULL, nullptr, 0u, nullptr, 0};
    P1_CHECK(op.payload.gate.eff_bytes == 4096);
    P1_CHECK(op.payload.gate.lease_token == 0x12345678ULL);
    P1_CHECK(op.dl_rb_parent == &op);
    P1_CHECK((op.op_flags & OpState::kFlagDlRbRed) != 0u);

    op.payload.lane = OpState::LaneFields{};
    op.payload.lane.permit_id = 7u;
    op.payload.lane.lane_prio_key = 99u;
    op.payload.lane.lane_enq_seq = 123u;
    P1_CHECK(op.payload.lane.permit_id == 7u);
    P1_CHECK(op.dl_rb_parent == &op);
    P1_CHECK((op.op_flags & OpState::kFlagDlRbRed) != 0u);
}

template <typename Traits, typename InitKeyFn>
void run_rbtree_differential_suite(const char* name, InitKeyFn init_key) {
    std::printf("        RB-Tree differential (%s)...\n", name);

    /* A: Edge cases (single node, ascending, descending, delete root with 2 children, pop min) */
    {
        std::vector<OpState> pool(64);
        IntrusiveRbTree<Traits> tree;
        std::set<OpState*, TraitsCmp<Traits>> ref;

        /* Single node insert & erase */
        init_key(&pool[0], 100u, 1u);
        tree.insert(&pool[0]);
        ref.insert(&pool[0]);
        verify_rb_invariants(tree, ref);
        tree.erase(&pool[0]);
        ref.erase(&pool[0]);
        verify_rb_invariants(tree, ref);

        /* Ascending insert + delete root repeatedly */
        for (size_t i = 0; i < 64; ++i) {
            init_key(&pool[i], i, i + 1u);
            tree.insert(&pool[i]);
            ref.insert(&pool[i]);
            verify_rb_invariants(tree, ref);
        }
        while (!tree.empty()) {
            OpState* r = tree.root_;
            tree.erase(r);
            ref.erase(r);
            verify_rb_invariants(tree, ref);
        }

        /* Duplicate primary keys + continuous pop min */
        for (size_t i = 0; i < 64; ++i) {
            init_key(&pool[i], i % 5u, 1000u - i);
            tree.insert(&pool[i]);
            ref.insert(&pool[i]);
            verify_rb_invariants(tree, ref);
        }
        while (!tree.empty()) {
            OpState* m = tree.min();
            P1_CHECK(m == *ref.begin());
            tree.erase(m);
            ref.erase(m);
            verify_rb_invariants(tree, ref);
        }
    }

    /* B: Every-step invariant check on 256 nodes, 2000 random ops */
    {
        constexpr size_t kN = 256;
        std::vector<OpState> pool(kN);
        std::vector<bool> in_tree(kN, false);
        IntrusiveRbTree<Traits> tree;
        std::set<OpState*, TraitsCmp<Traits>> ref;
        std::mt19937_64 rng(42u);
        uint64_t seq = 1u;

        for (size_t step = 0; step < 2000; ++step) {
            const size_t idx = static_cast<size_t>(rng() % kN);
            if (!in_tree[idx]) {
                const uint64_t key = rng() % 32u; /* Heavy duplicate keys */
                init_key(&pool[idx], key, seq++);
                tree.insert(&pool[idx]);
                ref.insert(&pool[idx]);
                in_tree[idx] = true;
            } else if ((rng() & 3u) == 0u && !tree.empty()) {
                OpState* m = tree.min();
                const size_t m_idx = static_cast<size_t>(m - pool.data());
                tree.erase(m);
                ref.erase(m);
                in_tree[m_idx] = false;
            } else {
                tree.erase(&pool[idx]);
                ref.erase(&pool[idx]);
                in_tree[idx] = false;
            }
            verify_rb_invariants(tree, ref);
        }
        while (!tree.empty()) {
            OpState* m = tree.min();
            tree.erase(m);
            ref.erase(m);
            verify_rb_invariants(tree, ref);
        }
    }

    /* C: Large-scale 20,000-op randomized differential test */
    {
        constexpr size_t kN = 2048;
        std::vector<OpState> pool(kN);
        std::vector<bool> in_tree(kN, false);
        IntrusiveRbTree<Traits> tree;
        std::set<OpState*, TraitsCmp<Traits>> ref;
        std::mt19937_64 rng(0xDEADBEEFULL);
        uint64_t seq = 1u;

        for (size_t step = 0; step < 20000; ++step) {
            const size_t idx = static_cast<size_t>(rng() % kN);
            if (!in_tree[idx]) {
                init_key(&pool[idx], rng() % 128u, seq++);
                tree.insert(&pool[idx]);
                ref.insert(&pool[idx]);
                in_tree[idx] = true;
            } else {
                tree.erase(&pool[idx]);
                ref.erase(&pool[idx]);
                in_tree[idx] = false;
            }
            P1_CHECK(tree.count() == ref.size());
            if (ref.empty()) {
                P1_CHECK(tree.min() == nullptr);
            } else {
                P1_CHECK(tree.min() == *ref.begin());
            }
            if ((step % 500u) == 0u) {
                verify_rb_invariants(tree, ref);
            }
        }
        verify_rb_invariants(tree, ref);
        while (!tree.empty()) {
            OpState* m = tree.min();
            tree.erase(m);
            ref.erase(m);
        }
        verify_rb_invariants(tree, ref);
    }
}

void test_rbtree_edge_cases_and_differential() {
    std::printf("  [2/7] RB-Tree edge cases & randomized differential tests...\n");
    run_rbtree_differential_suite<LanePrioRbTraits>(
        "LanePrioRbTraits", [](OpState* op, uint64_t key, uint64_t seq) {
            op->payload.lane.lane_prio_key = key;
            op->payload.lane.lane_enq_seq = seq;
        });
    run_rbtree_differential_suite<DeadlineRbTraits>(
        "DeadlineRbTraits", [](OpState* op, uint64_t key, uint64_t /*seq*/) {
            op->deadline_abs_ms = key + 1u;
        });
}

void test_dual_rbtree_interleaved_same_ops() {
    std::printf("  [3/7] Dual RB-Tree + FIFO interleaved on same OpState instances...\n");
    constexpr size_t kN = 256;
    std::vector<OpState> pool(kN);
    std::vector<bool> in_fifo(kN, false);
    std::vector<bool> in_prio(kN, false);
    std::vector<bool> in_dl(kN, false);

    IntrusiveOpQueue fifo;
    IntrusiveOpRbTree prio_tree;
    DeadlineRbTree dl_tree;
    std::set<OpState*, TraitsCmp<LanePrioRbTraits>> prio_ref;
    std::set<OpState*, TraitsCmp<DeadlineRbTraits>> dl_ref;

    std::mt19937_64 rng(777u);
    uint64_t seq = 1u;

    for (size_t step = 0; step < 5000; ++step) {
        const size_t idx = static_cast<size_t>(rng() % kN);
        const uint32_t which = static_cast<uint32_t>(rng() % 3u);
        OpState* op = &pool[idx];

        if (which == 0u) {
            if (!in_fifo[idx]) {
                fifo.push_back(op);
                in_fifo[idx] = true;
            } else {
                fifo.remove(op);
                in_fifo[idx] = false;
            }
        } else if (which == 1u) {
            if (!in_prio[idx]) {
                op->payload.lane.lane_prio_key = rng() % 16u;
                op->payload.lane.lane_enq_seq = seq++;
                prio_tree.insert(op);
                prio_ref.insert(op);
                in_prio[idx] = true;
            } else {
                prio_tree.erase(op);
                prio_ref.erase(op);
                in_prio[idx] = false;
            }
        } else {
            if (!in_dl[idx]) {
                op->deadline_abs_ms = (rng() % 32u) + 1000u;
                op->op_flags |= OpState::kFlagHasDeadline;
                dl_tree.insert(op);
                dl_ref.insert(op);
                in_dl[idx] = true;
            } else {
                dl_tree.erase(op);
                dl_ref.erase(op);
                op->op_flags &= static_cast<uint8_t>(~OpState::kFlagHasDeadline);
                in_dl[idx] = false;
            }
        }

        if ((step % 50u) == 0u) {
            verify_rb_invariants(prio_tree, prio_ref);
            verify_rb_invariants(dl_tree, dl_ref);
            size_t fifo_seen = 0;
            for (OpState* cur = fifo.head; cur != nullptr; cur = cur->next) {
                ++fifo_seen;
            }
            P1_CHECK(fifo_seen == fifo.count);
        }
    }

    verify_rb_invariants(prio_tree, prio_ref);
    verify_rb_invariants(dl_tree, dl_ref);
}

struct GateOpBox {
    slc_op_storage_t storage{};
    slc_op_t op = nullptr;
    std::atomic<bool> done{false};
    std::atomic<int> ec{0};
    std::atomic<slc_lease_token_t> lease{0};
};

void gate_box_cb(void* ctx, slc_err_t ec, slc_lease_token_t lease) {
    auto* b = static_cast<GateOpBox*>(ctx);
    b->ec.store(static_cast<int>(ec), std::memory_order_relaxed);
    b->lease.store(lease, std::memory_order_relaxed);
    b->done.store(true, std::memory_order_release);
}

struct LaneOpBox {
    slc_op_storage_t storage{};
    slc_op_t op = nullptr;
    std::atomic<bool> done{false};
    std::atomic<int> ec{0};
    std::atomic<int> leaf_rc{0};
};

slc_err_t lane_noop_leaf(uint32_t /*permit_id*/, void* /*permit_ctx*/, void* /*leaf_ctx*/) {
    return SLC_OK;
}

void lane_box_done_cb(void* ctx, slc_err_t op_ec, slc_err_t leaf_rc) {
    auto* b = static_cast<LaneOpBox*>(ctx);
    b->ec.store(static_cast<int>(op_ec), std::memory_order_relaxed);
    b->leaf_rc.store(static_cast<int>(leaf_rc), std::memory_order_relaxed);
    b->done.store(true, std::memory_order_release);
}

bool wait_until(std::chrono::milliseconds timeout, const std::atomic<bool>& flag) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (!flag.load(std::memory_order_acquire)) {
        if (std::chrono::steady_clock::now() >= deadline) {
            return false;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return true;
}

slc_engine_t make_engine(uint32_t workers) {
    slc_engine_options_t eopts{};
    P1_CHECK(slc_engine_options_init(&eopts, sizeof(eopts)) == SLC_OK);
    eopts.compute_threads = workers;
    slc_engine_t eng = nullptr;
    P1_CHECK(slc_engine_create(&eopts, &eng) == SLC_OK);
    return eng;
}

void test_timer_heap_back_index_multi_target_and_rearm() {
    std::printf("  [4/7] TimerHeap back-index multi-target alternating expiry & firing re-arm...\n");
    slc_engine_t eng = make_engine(2);

    /* Create 4 ACTIVE ByteGates, 4 ACTIVE ResourceLanes, and 4 soft-deadline Groups */
    slc_gate_options_t gopts{};
    gopts.struct_size = sizeof(gopts);
    gopts.abi_version = SLC_ABI_VERSION_1_3;
    gopts.total_bytes = 100;
    gopts.deadline_mode = SLC_DEADLINE_MODE_ACTIVE;

    slc_lane_options_t lopts{};
    lopts.struct_size = sizeof(lopts);
    lopts.abi_version = SLC_ABI_VERSION_1_3;
    lopts.capacity_k = 1;
    lopts.deadline_mode = SLC_DEADLINE_MODE_ACTIVE;

    std::vector<slc_gate_t> gates(4, nullptr);
    std::vector<slc_lease_token_t> holds(4, 0);
    for (size_t i = 0; i < 4; ++i) {
        P1_CHECK(slc_gate_create_ex(eng, &gopts, &gates[i]) == SLC_OK);
        P1_CHECK(slc_gate_acquire_sync(gates[i], nullptr, 0, SLC_LANE_FAST, 100, &holds[i]) == SLC_OK);
    }

    /* Firing-period re-arm test on Gate[0]:
     * op1 expires at 15ms -> on_deadline_timer re-arms Gate[0] for op2 (60ms) while firing_target_ == Gate[0].
     * When firing exits, timer_heap_idx_ MUST remain valid so op2 still fires at ~60ms! */
    GateOpBox g0_op1{}, g0_op2{}, g0_op3{};
    slc_op_attrs_t a_short{};
    a_short.struct_size = sizeof(a_short);
    a_short.abi_version = SLC_ABI_VERSION_1_3;
    a_short.queue_deadline_ms = 15;

    slc_op_attrs_t a_mid{};
    a_mid.struct_size = sizeof(a_mid);
    a_mid.abi_version = SLC_ABI_VERSION_1_3;
    a_mid.queue_deadline_ms = 55;

    slc_op_attrs_t a_long{};
    a_long.struct_size = sizeof(a_long);
    a_long.abi_version = SLC_ABI_VERSION_1_3;
    a_long.queue_deadline_ms = 5000;

    /* Insert long first, then mid, then short (exercises sift_up_locked on back_idx!) */
    slc_lease_token_t tok = 0;
    P1_CHECK(slc_gate_acquire_async_ex(gates[0], nullptr, 0, SLC_LANE_FAST, 10, &a_long,
                                       &g0_op3.storage, &gate_box_cb, &g0_op3, &tok, &g0_op3.op) == SLC_PENDING);
    P1_CHECK(slc_gate_acquire_async_ex(gates[0], nullptr, 0, SLC_LANE_FAST, 10, &a_mid,
                                       &g0_op2.storage, &gate_box_cb, &g0_op2, &tok, &g0_op2.op) == SLC_PENDING);
    P1_CHECK(slc_gate_acquire_async_ex(gates[0], nullptr, 0, SLC_LANE_FAST, 10, &a_short,
                                       &g0_op1.storage, &gate_box_cb, &g0_op1, &tok, &g0_op1.op) == SLC_PENDING);

    /* Also arm gates[1..3] and 4 groups to cause heap swaps during sifts & pops */
    std::vector<GateOpBox> other_boxes(3);
    for (size_t i = 1; i < 4; ++i) {
        slc_op_attrs_t a{};
        a.struct_size = sizeof(a);
        a.abi_version = SLC_ABI_VERSION_1_3;
        a.queue_deadline_ms = 20 + static_cast<uint64_t>(i) * 10u;
        P1_CHECK(slc_gate_acquire_async_ex(gates[i], nullptr, 0, SLC_LANE_FAST, 10, &a,
                                           &other_boxes[i - 1].storage, &gate_box_cb,
                                           &other_boxes[i - 1], &tok, &other_boxes[i - 1].op) == SLC_PENDING);
    }

    std::vector<slc_group_t> groups(4, nullptr);
    for (size_t i = 0; i < 4; ++i) {
        P1_CHECK(slc_group_create(eng, SLC_LANE_FAST, 25 + static_cast<uint64_t>(i) * 500u,
                                  &groups[i]) == SLC_OK);
    }

    P1_CHECK(wait_until(std::chrono::milliseconds(1500), g0_op1.done));
    P1_CHECK(g0_op1.ec.load() == SLC_ERR_DEADLINE_EXCEEDED);
    P1_CHECK(!g0_op3.done.load());

    /* op2 MUST still fire via the re-armed timer_heap_idx_! */
    P1_CHECK(wait_until(std::chrono::milliseconds(1500), g0_op2.done));
    P1_CHECK(g0_op2.ec.load() == SLC_ERR_DEADLINE_EXCEEDED);

    for (size_t i = 0; i < 3; ++i) {
        P1_CHECK(wait_until(std::chrono::milliseconds(1500), other_boxes[i].done));
        P1_CHECK(other_boxes[i].ec.load() == SLC_ERR_DEADLINE_EXCEEDED);
    }

    /* Cancel g0_op3 and destroy all gates and groups (exercises disarm & cancel on back_idx) */
    P1_CHECK(slc_op_cancel(g0_op3.op));
    P1_CHECK(wait_until(std::chrono::milliseconds(1000), g0_op3.done));
    P1_CHECK(g0_op3.ec.load() == SLC_ERR_CANCELLED);

    for (size_t i = 0; i < 4; ++i) {
        P1_CHECK(slc_gate_release(gates[i], holds[i]) == SLC_OK);
        P1_CHECK(slc_gate_destroy(gates[i]) == SLC_OK);
    }
    for (size_t i = 0; i < 4; ++i) {
        P1_CHECK(slc_group_seal(groups[i]) == SLC_OK);
        P1_CHECK(slc_group_destroy(groups[i]) == SLC_OK);
    }

    /* Also test ResourceLane firing-period re-arm */
    slc_lane_t lane = nullptr;
    P1_CHECK(slc_lane_create_ex(eng, &lopts, &lane) == SLC_OK);

    std::atomic<bool> lane_entered{false};
    std::atomic<bool> lane_release{false};
    struct HoldCtx {
        std::atomic<bool>* entered;
        std::atomic<bool>* release;
    } hctx{&lane_entered, &lane_release};

    std::thread holder([&]() {
        slc_err_t lrc = SLC_OK;
        P1_CHECK(slc_lane_run_sync(
            lane, nullptr, 0, SLC_LANE_FAST,
            [](uint32_t, void*, void* ctx) noexcept -> slc_err_t {
                auto* h = static_cast<HoldCtx*>(ctx);
                h->entered->store(true, std::memory_order_release);
                while (!h->release->load(std::memory_order_acquire)) {
                    std::this_thread::sleep_for(std::chrono::milliseconds(1));
                }
                return SLC_OK;
            },
            &hctx, &lrc) == SLC_OK);
    });
    P1_CHECK(wait_until(std::chrono::milliseconds(1000), lane_entered));

    LaneOpBox l1{}, l2{};
    slc_err_t lrc = SLC_OK;
    P1_CHECK(slc_lane_run_async_ex(lane, nullptr, 0, SLC_LANE_FAST, &a_short, &l1.storage,
                                   &lane_noop_leaf, nullptr, &lane_box_done_cb, &l1, &lrc,
                                   &l1.op) == SLC_PENDING);
    P1_CHECK(slc_lane_run_async_ex(lane, nullptr, 0, SLC_LANE_FAST, &a_mid, &l2.storage,
                                   &lane_noop_leaf, nullptr, &lane_box_done_cb, &l2, &lrc,
                                   &l2.op) == SLC_PENDING);

    P1_CHECK(wait_until(std::chrono::milliseconds(1500), l1.done));
    P1_CHECK(l1.ec.load() == SLC_ERR_DEADLINE_EXCEEDED);
    P1_CHECK(wait_until(std::chrono::milliseconds(1500), l2.done));
    P1_CHECK(l2.ec.load() == SLC_ERR_DEADLINE_EXCEEDED);

    lane_release.store(true, std::memory_order_release);
    holder.join();
    P1_CHECK(slc_lane_destroy(lane) == SLC_OK);
    P1_CHECK(slc_engine_request_close(eng) == SLC_OK);
    P1_CHECK(slc_engine_destroy(eng, 5000) == SLC_OK);
}

void test_timer_heap_firing_and_close_races() {
    std::printf("  [5/7] TimerHeap firing/cancel_target_sync & begin_closing concurrency races...\n");

#if defined(SLUICE_ENABLE_TEST_HOOKS)
    /* Deterministic firing-period cancel_target_sync wait + second-check race */
    {
        slc_engine_t eng = make_engine(2);

        slc_gate_options_t gopts{};
        gopts.struct_size = sizeof(gopts);
        gopts.abi_version = SLC_ABI_VERSION_1_3;
        gopts.total_bytes = 100;
        gopts.deadline_mode = SLC_DEADLINE_MODE_ACTIVE;

        slc_gate_t gate = nullptr;
        P1_CHECK(slc_gate_create_ex(eng, &gopts, &gate) == SLC_OK);
        slc_lease_token_t hold = 0;
        P1_CHECK(slc_gate_acquire_sync(gate, nullptr, 0, SLC_LANE_FAST, 100, &hold) == SLC_OK);

        g_hook_fire_entered.store(false, std::memory_order_relaxed);
        g_hook_fire_release.store(false, std::memory_order_relaxed);
        g_hook_cancel_sync_entered.store(false, std::memory_order_relaxed);
        g_hook_target.store(gate, std::memory_order_release);

        GateOpBox box{};
        slc_op_attrs_t attrs{};
        attrs.struct_size = sizeof(attrs);
        attrs.abi_version = SLC_ABI_VERSION_1_3;
        attrs.queue_deadline_ms = 10;
        slc_lease_token_t tok = 0;
        P1_CHECK(slc_gate_acquire_async_ex(gate, nullptr, 0, SLC_LANE_FAST, 10, &attrs,
                                           &box.storage, &gate_box_cb, &box, &tok, &box.op) == SLC_PENDING);

        /* Wait until timer thread is paused inside firing with firing_target_ == gate */
        P1_CHECK(wait_until(std::chrono::milliseconds(1500), g_hook_fire_entered));

        /* Cancel op and release hold so gate has 0 active leases / 0 queued ops */
        P1_CHECK(slc_op_cancel(box.op));
        P1_CHECK(wait_until(std::chrono::milliseconds(1000), box.done));
        P1_CHECK(slc_gate_release(gate, hold) == SLC_OK);

        /* Call slc_gate_destroy(gate): MUST enter cancel_target_sync wait, which releases hook */
        P1_CHECK(slc_gate_destroy(gate) == SLC_OK);
        P1_CHECK(g_hook_cancel_sync_entered.load(std::memory_order_acquire));
        g_hook_target.store(nullptr, std::memory_order_release);

        P1_CHECK(slc_engine_request_close(eng) == SLC_OK);
        P1_CHECK(slc_engine_destroy(eng, 5000) == SLC_OK);
    }
#endif

    /* Multi-threaded Gate/Lane/Group create + arm + fire + cancel + destroy + begin_closing chaos */
    for (int round = 0; round < 3; ++round) {
        slc_engine_t eng = make_engine(4);

        std::atomic<bool> stop_flag{false};
        std::vector<std::thread> threads;
        for (int t = 0; t < 4; ++t) {
            threads.emplace_back([&, t]() {
                slc_gate_options_t gopts{};
                gopts.struct_size = sizeof(gopts);
                gopts.abi_version = SLC_ABI_VERSION_1_3;
                gopts.total_bytes = 64;
                gopts.deadline_mode = SLC_DEADLINE_MODE_ACTIVE;

                for (int iter = 0; iter < 15 && !stop_flag.load(std::memory_order_acquire); ++iter) {
                    slc_gate_t g = nullptr;
                    if (slc_gate_create_ex(eng, &gopts, &g) != SLC_OK) {
                        break;
                    }
                    slc_group_t grp = nullptr;
                    if (slc_group_create(eng, SLC_LANE_FAST, 5u + static_cast<uint64_t>((t + iter) % 10),
                                         &grp) != SLC_OK) {
                        (void)slc_gate_destroy(g);
                        break;
                    }
                    slc_lease_token_t hold = 0;
                    if (slc_gate_acquire_sync(g, nullptr, 0, SLC_LANE_FAST, 64, &hold) == SLC_OK) {
                        GateOpBox b1{}, b2{};
                        slc_op_attrs_t a1{}, a2{};
                        a1.struct_size = sizeof(a1);
                        a1.abi_version = SLC_ABI_VERSION_1_3;
                        a1.queue_deadline_ms = 2;
                        a2.struct_size = sizeof(a2);
                        a2.abi_version = SLC_ABI_VERSION_1_3;
                        a2.queue_deadline_ms = 50;
                        slc_lease_token_t tok = 0;
                        slc_err_t r1 = slc_gate_acquire_async_ex(
                            g, grp, 1, SLC_LANE_FAST, 16, &a1, &b1.storage, &gate_box_cb, &b1,
                            &tok, &b1.op);
                        slc_err_t r2 = slc_gate_acquire_async_ex(
                            g, grp, 2, SLC_LANE_FAST, 16, &a2, &b2.storage, &gate_box_cb, &b2,
                            &tok, &b2.op);
                        std::this_thread::sleep_for(std::chrono::milliseconds(3));
                        if (r1 == SLC_PENDING) {
                            (void)slc_op_cancel(b1.op);
                            (void)wait_until(std::chrono::milliseconds(1000), b1.done);
                            if (b1.lease.load() != 0u) {
                                (void)slc_gate_release(g, b1.lease.load());
                            }
                        } else if (r1 == SLC_OK) {
                            (void)slc_gate_release(g, tok);
                        }
                        if (r2 == SLC_PENDING) {
                            (void)slc_op_cancel(b2.op);
                            (void)wait_until(std::chrono::milliseconds(1000), b2.done);
                            if (b2.lease.load() != 0u) {
                                (void)slc_gate_release(g, b2.lease.load());
                            }
                        } else if (r2 == SLC_OK) {
                            (void)slc_gate_release(g, tok);
                        }
                        (void)slc_gate_release(g, hold);
                    }
                    (void)slc_group_seal(grp);
                    (void)slc_group_destroy(grp);
                    P1_CHECK(slc_gate_destroy(g) == SLC_OK);
                }
            });
        }

        if (round == 2) {
            /* Race slc_engine_request_close (begin_closing) with active timers & cancels */
            std::this_thread::sleep_for(std::chrono::milliseconds(15));
            stop_flag.store(true, std::memory_order_release);
            P1_CHECK(slc_engine_request_close(eng) == SLC_OK);
        }
        for (auto& th : threads) {
            th.join();
        }
        if (round != 2) {
            P1_CHECK(slc_engine_request_close(eng) == SLC_OK);
        }
        P1_CHECK(slc_engine_destroy(eng, 5000) == SLC_OK);
    }
}

void test_gate_and_lane_10k_active_deadlines() {
    std::printf("  [6/7] ByteGate & ResourceLane 10,000 ACTIVE deadlines batch expiry & cancel...\n");
    slc_engine_t eng = make_engine(2);

    /* Part A: ByteGate 10,000 ACTIVE ops */
    {
        constexpr size_t kTotal = 10000;
        constexpr size_t kShort = 2000;
        constexpr size_t kCancel = 2000;
        constexpr size_t kLong = 5000;

        slc_gate_options_t gopts{};
        gopts.struct_size = sizeof(gopts);
        gopts.abi_version = SLC_ABI_VERSION_1_3;
        gopts.total_bytes = 100000;
        gopts.deadline_mode = SLC_DEADLINE_MODE_ACTIVE;

        slc_gate_t gate = nullptr;
        P1_CHECK(slc_gate_create_ex(eng, &gopts, &gate) == SLC_OK);
        slc_lease_token_t hold = 0;
        P1_CHECK(slc_gate_acquire_sync(gate, nullptr, 0, SLC_LANE_FAST, 100000, &hold) == SLC_OK);

        std::vector<GateOpBox> boxes(kTotal);
        std::atomic<uint64_t> done_count{0};
        std::atomic<uint64_t> expired_count{0};
        std::atomic<uint64_t> cancelled_count{0};
        std::atomic<uint64_t> granted_count{0};

        struct BatchCtx {
            GateOpBox* box;
            std::atomic<uint64_t>* done;
            std::atomic<uint64_t>* expired;
            std::atomic<uint64_t>* cancelled;
            std::atomic<uint64_t>* granted;
        };
        std::vector<BatchCtx> ctxs(kTotal);

        auto batch_cb = [](void* raw, slc_err_t ec, slc_lease_token_t lease) noexcept {
            auto* c = static_cast<BatchCtx*>(raw);
            c->box->ec.store(static_cast<int>(ec), std::memory_order_relaxed);
            c->box->lease.store(lease, std::memory_order_relaxed);
            c->box->done.store(true, std::memory_order_release);
            if (ec == SLC_ERR_DEADLINE_EXCEEDED) {
                c->expired->fetch_add(1u, std::memory_order_relaxed);
            } else if (ec == SLC_ERR_CANCELLED) {
                c->cancelled->fetch_add(1u, std::memory_order_relaxed);
            } else if (ec == SLC_OK) {
                c->granted->fetch_add(1u, std::memory_order_relaxed);
            }
            c->done->fetch_add(1u, std::memory_order_release);
        };

        std::mt19937_64 rng(12345u);
        for (size_t i = 0; i < kTotal; ++i) {
            ctxs[i] = BatchCtx{&boxes[i], &done_count, &expired_count, &cancelled_count, &granted_count};
            slc_op_attrs_t attrs{};
            attrs.struct_size = sizeof(attrs);
            attrs.abi_version = SLC_ABI_VERSION_1_3;
            if (i < kShort) {
                attrs.queue_deadline_ms = 25u + (rng() % 25u);
            } else if (i < kShort + kCancel + kLong) {
                attrs.queue_deadline_ms = 60000u + (rng() % 10000u);
            } else {
                attrs.queue_deadline_ms = 0u; /* No deadline */
            }
            slc_lease_token_t tok = 0;
            const slc_lane_class_t cls = ((i & 1u) == 0u) ? SLC_LANE_FAST : SLC_LANE_SLOW;
            P1_CHECK(slc_gate_acquire_async_ex(gate, nullptr, static_cast<uint32_t>(i), cls, 1,
                                               &attrs, &boxes[i].storage, batch_cb, &ctxs[i],
                                               &tok, &boxes[i].op) == SLC_PENDING);
        }

        /* Out-of-order cancel kCancel ops from [kShort, kShort + kCancel) */
        for (size_t i = kShort + kCancel; i > kShort; --i) {
            P1_CHECK(slc_op_cancel(boxes[i - 1u].op));
        }

        /* Wait for all kShort + kCancel ops to finish */
        const auto wait_dl = std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (done_count.load(std::memory_order_acquire) < (kShort + kCancel)) {
            P1_CHECK(std::chrono::steady_clock::now() < wait_dl);
            std::this_thread::sleep_for(std::chrono::milliseconds(2));
        }
        P1_CHECK(expired_count.load(std::memory_order_acquire) == kShort);
        P1_CHECK(cancelled_count.load(std::memory_order_acquire) == kCancel);

        slc_gate_stats_t gs{};
        gs.struct_size = sizeof(gs);
        gs.abi_version = SLC_ABI_VERSION_1_3;
        P1_CHECK(slc_gate_get_stats(gate, &gs) == SLC_OK);
        P1_CHECK(gs.total_deadline_expired == kShort);

        /* Release hold -> remaining 6,000 ops (each 1 byte, total 6000 <= 100000) all get granted! */
        P1_CHECK(slc_gate_release(gate, hold) == SLC_OK);
        const auto wait_dl2 = std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (done_count.load(std::memory_order_acquire) < kTotal) {
            P1_CHECK(std::chrono::steady_clock::now() < wait_dl2);
            std::this_thread::sleep_for(std::chrono::milliseconds(2));
        }
        P1_CHECK(granted_count.load(std::memory_order_acquire) == (kTotal - kShort - kCancel));

        for (size_t i = 0; i < kTotal; ++i) {
            const slc_lease_token_t l = boxes[i].lease.load(std::memory_order_acquire);
            if (l != 0u) {
                P1_CHECK(slc_gate_release(gate, l) == SLC_OK);
            }
        }
        P1_CHECK(slc_gate_destroy(gate) == SLC_OK);
    }

    /* Part B: ResourceLane 10,000 ACTIVE ops with randomized priorities + mixed deadlines */
    {
        constexpr size_t kTotal = 10000;
        constexpr size_t kShort = 2000;
        constexpr size_t kCancel = 2000;
        constexpr size_t kLong = 5000;

        slc_lane_options_t lopts{};
        lopts.struct_size = sizeof(lopts);
        lopts.abi_version = SLC_ABI_VERSION_1_3;
        lopts.capacity_k = 1;
        lopts.deadline_mode = SLC_DEADLINE_MODE_ACTIVE;

        slc_lane_t lane = nullptr;
        P1_CHECK(slc_lane_create_ex(eng, &lopts, &lane) == SLC_OK);

        std::atomic<bool> lane_entered{false};
        std::atomic<bool> lane_release{false};
        struct HoldCtx {
            std::atomic<bool>* entered;
            std::atomic<bool>* release;
        } hctx{&lane_entered, &lane_release};

        std::thread holder([&]() {
            slc_err_t lrc = SLC_OK;
            P1_CHECK(slc_lane_run_sync(
                lane, nullptr, 0, SLC_LANE_FAST,
                [](uint32_t, void*, void* ctx) noexcept -> slc_err_t {
                    auto* h = static_cast<HoldCtx*>(ctx);
                    h->entered->store(true, std::memory_order_release);
                    while (!h->release->load(std::memory_order_acquire)) {
                        std::this_thread::sleep_for(std::chrono::milliseconds(1));
                    }
                    return SLC_OK;
                },
                &hctx, &lrc) == SLC_OK);
        });
        P1_CHECK(wait_until(std::chrono::milliseconds(1000), lane_entered));

        std::vector<LaneOpBox> boxes(kTotal);
        std::atomic<uint64_t> done_count{0};
        std::atomic<uint64_t> expired_count{0};
        std::atomic<uint64_t> cancelled_count{0};
        std::atomic<uint64_t> ok_count{0};

        struct LaneBatchCtx {
            LaneOpBox* box;
            std::atomic<uint64_t>* done;
            std::atomic<uint64_t>* expired;
            std::atomic<uint64_t>* cancelled;
            std::atomic<uint64_t>* ok;
        };
        std::vector<LaneBatchCtx> ctxs(kTotal);

        auto done_cb = [](void* raw, slc_err_t op_ec, slc_err_t leaf_rc) noexcept {
            auto* c = static_cast<LaneBatchCtx*>(raw);
            c->box->ec.store(static_cast<int>(op_ec), std::memory_order_relaxed);
            c->box->leaf_rc.store(static_cast<int>(leaf_rc), std::memory_order_relaxed);
            c->box->done.store(true, std::memory_order_release);
            if (op_ec == SLC_ERR_DEADLINE_EXCEEDED) {
                c->expired->fetch_add(1u, std::memory_order_relaxed);
            } else if (op_ec == SLC_ERR_CANCELLED) {
                c->cancelled->fetch_add(1u, std::memory_order_relaxed);
            } else if (op_ec == SLC_OK) {
                c->ok->fetch_add(1u, std::memory_order_relaxed);
            }
            c->done->fetch_add(1u, std::memory_order_release);
        };

        std::mt19937_64 rng(54321u);
        for (size_t i = 0; i < kTotal; ++i) {
            ctxs[i] = LaneBatchCtx{&boxes[i], &done_count, &expired_count, &cancelled_count, &ok_count};
            slc_op_attrs_t attrs{};
            attrs.struct_size = sizeof(attrs);
            attrs.abi_version = SLC_ABI_VERSION_1_3;
            attrs.priority_key = rng() % 100u;
            if (i < kShort) {
                attrs.queue_deadline_ms = 25u + (rng() % 25u);
            } else if (i < kShort + kCancel + kLong) {
                attrs.queue_deadline_ms = 60000u + (rng() % 10000u);
            } else {
                attrs.queue_deadline_ms = 0u;
            }
            slc_err_t lrc = SLC_OK;
            const slc_lane_class_t cls = ((i & 1u) == 0u) ? SLC_LANE_FAST : SLC_LANE_SLOW;
            P1_CHECK(slc_lane_run_async_ex(lane, nullptr, static_cast<uint32_t>(i), cls, &attrs,
                                           &boxes[i].storage, &lane_noop_leaf, nullptr, done_cb,
                                           &ctxs[i], &lrc, &boxes[i].op) == SLC_PENDING);
        }

        for (size_t i = kShort + kCancel; i > kShort; --i) {
            P1_CHECK(slc_op_cancel(boxes[i - 1u].op));
        }

        const auto wait_dl = std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (done_count.load(std::memory_order_acquire) < (kShort + kCancel)) {
            P1_CHECK(std::chrono::steady_clock::now() < wait_dl);
            std::this_thread::sleep_for(std::chrono::milliseconds(2));
        }
        P1_CHECK(expired_count.load(std::memory_order_acquire) == kShort);
        P1_CHECK(cancelled_count.load(std::memory_order_acquire) == kCancel);

        slc_lane_stats_t ls{};
        ls.struct_size = sizeof(ls);
        ls.abi_version = SLC_ABI_VERSION_1_3;
        P1_CHECK(slc_lane_get_stats(lane, &ls) == SLC_OK);
        P1_CHECK(ls.total_deadline_expired == kShort);

        lane_release.store(true, std::memory_order_release);
        holder.join();

        const auto wait_dl2 = std::chrono::steady_clock::now() + std::chrono::seconds(10);
        while (done_count.load(std::memory_order_acquire) < kTotal) {
            P1_CHECK(std::chrono::steady_clock::now() < wait_dl2);
            std::this_thread::sleep_for(std::chrono::milliseconds(2));
        }
        P1_CHECK(ok_count.load(std::memory_order_acquire) == (kTotal - kShort - kCancel));
        P1_CHECK(slc_lane_destroy(lane) == SLC_OK);
    }

    P1_CHECK(slc_engine_request_close(eng) == SLC_OK);
    P1_CHECK(slc_engine_destroy(eng, 5000) == SLC_OK);
}

void test_zero_malloc_active_deadlines() {
    std::printf("  [7/7] Zero-malloc (delta_malloc == 0) steady-state ACTIVE deadline path...\n");
    slc_engine_t eng = make_engine(2);

    slc_gate_options_t gopts{};
    gopts.struct_size = sizeof(gopts);
    gopts.abi_version = SLC_ABI_VERSION_1_3;
    gopts.total_bytes = 100;
    gopts.deadline_mode = SLC_DEADLINE_MODE_ACTIVE;

    slc_gate_t gate = nullptr;
    P1_CHECK(slc_gate_create_ex(eng, &gopts, &gate) == SLC_OK);

    slc_lease_token_t hold = 0;
    P1_CHECK(slc_gate_acquire_sync(gate, nullptr, 0, SLC_LANE_FAST, 100, &hold) == SLC_OK);

    /* Warmup: expand lease slots and TimerHeap slot */
    constexpr size_t kW = 32;
    std::vector<GateOpBox> boxes(kW);
    slc_op_attrs_t a_long{};
    a_long.struct_size = sizeof(a_long);
    a_long.abi_version = SLC_ABI_VERSION_1_3;
    a_long.queue_deadline_ms = 5000;

    for (size_t i = 0; i < kW; ++i) {
        slc_lease_token_t tok = 0;
        P1_CHECK(slc_gate_acquire_async_ex(gate, nullptr, 0, SLC_LANE_FAST, 1, &a_long,
                                           &boxes[i].storage, &gate_box_cb, &boxes[i], &tok,
                                           &boxes[i].op) == SLC_PENDING);
    }
    for (size_t i = 0; i < kW; ++i) {
        P1_CHECK(slc_op_cancel(boxes[i].op));
        P1_CHECK(wait_until(std::chrono::milliseconds(1000), boxes[i].done));
    }

    /* Steady-state measurement: enqueue 32 ACTIVE deadline ops, cancel half, let half expire */
    for (size_t i = 0; i < kW; ++i) {
        boxes[i].done.store(false, std::memory_order_relaxed);
        boxes[i].ec.store(0, std::memory_order_relaxed);
        boxes[i].lease.store(0, std::memory_order_relaxed);
        boxes[i].op = nullptr;
    }

    slc_op_attrs_t a_short{};
    a_short.struct_size = sizeof(a_short);
    a_short.abi_version = SLC_ABI_VERSION_1_3;
    a_short.queue_deadline_ms = 15;

    /* Ensure main-thread TLS (e.g. Darwin dyld lazy TLV) is instantiated before m0. */
    P1_CHECK(!slc_engine_in_worker_thread(eng));

    const uint64_t m0 = sluice_test_malloc_calls();
    for (size_t i = 0; i < kW; ++i) {
        slc_lease_token_t tok = 0;
        const slc_op_attrs_t* attrs = (i < kW / 2u) ? &a_short : &a_long;
        P1_CHECK(slc_gate_acquire_async_ex(gate, nullptr, 0, SLC_LANE_FAST, 1, attrs,
                                           &boxes[i].storage, &gate_box_cb, &boxes[i], &tok,
                                           &boxes[i].op) == SLC_PENDING);
    }
    for (size_t i = kW / 2u; i < kW; ++i) {
        P1_CHECK(slc_op_cancel(boxes[i].op));
    }
    for (size_t i = 0; i < kW; ++i) {
        P1_CHECK(wait_until(std::chrono::milliseconds(1500), boxes[i].done));
    }
    const uint64_t m1 = sluice_test_malloc_calls();
    const uint64_t delta_malloc = m1 - m0;
    std::printf("        ACTIVE deadline steady-state delta_malloc = %" PRIu64 "\n", delta_malloc);
    P1_CHECK(delta_malloc == 0u);

    P1_CHECK(slc_gate_release(gate, hold) == SLC_OK);
    P1_CHECK(slc_gate_destroy(gate) == SLC_OK);
    P1_CHECK(slc_engine_request_close(eng) == SLC_OK);
    P1_CHECK(slc_engine_destroy(eng, 5000) == SLC_OK);
}

} // namespace

int main() {
    std::printf("=== Sluice P1 DeadlineRbTree & TimerHeap Reverse-Index Test Suite ===\n");
    test_op_state_layout_and_union_isolation();
    test_rbtree_edge_cases_and_differential();
    test_dual_rbtree_interleaved_same_ops();
    test_timer_heap_back_index_multi_target_and_rearm();
    test_timer_heap_firing_and_close_races();
    test_gate_and_lane_10k_active_deadlines();
    test_zero_malloc_active_deadlines();
    std::printf("=== ALL P1 TESTS PASSED ===\n");
    return 0;
}
