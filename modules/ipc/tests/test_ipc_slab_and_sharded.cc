/*
 * Unit & Multiprocess Tests for Sluice::ipc v1.4.0 Contract A & Contract B:
 *   1. ShmSlabPool: 24B ShmBufDesc / 256B ShmSlabHeader, 16 MiB zero-copy tensor pass,
 *      multi-ref retain/release (out_freed only on 1->0), next_nonzero_gen wrap skipping 0,
 *      stale descriptor ABA rejection, real POSIX fork() + SIGKILL orphan slot reclaim.
 *   2. ShmCreditLedger: Core ByteGate lease binding, multi-ref release_leased() credit
 *      conservation (lease returned ONLY on refcount 1->0), reclaim_dead_peer() 0 quota leak.
 *   3. ShmShardedChannel<4>: fault-isolated N-shard SPSC ShmRings, round-robin fan-out/fan-in,
 *      mark_shard_dead() isolation & recover_shard() epoch reset.
 *   4. NativeWakeEvent: POSIX pipe signal/wait, INT32_MAX timeout clamp, non-blocking drain.
 *   5. ShmRingNetBridge: Contract A Dekker post-arm recheck, non-private FUTEX2_SIZE_U32 flag,
 *      -EAGAIN (Error::busy) retry loop, and transparent IpcWakeChannel fallback.
 */

#include <sluice/cxx.hpp>
#include <sluice/ipc.hpp>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <thread>
#include <utility>

#if !defined(_WIN32)
#  include <signal.h>
#  include <sys/wait.h>
#  include <unistd.h>
#endif

namespace {

using namespace sluice::cxx;
using namespace sluice::ipc;

void check(bool cond, const char* expr, int line) noexcept {
    if (!cond) {
        std::fprintf(stderr, "test_ipc_slab_and_sharded FAILED at line %d: %s\n", line, expr);
        std::fflush(stderr);
        std::abort();
    }
}

#define CHECK(expr) check((expr), #expr, __LINE__)

void test_slab_pool_16mib_and_multiref() noexcept {
    static_assert(sizeof(ShmBufDesc) == 24u && alignof(ShmBufDesc) == 4u);
    static_assert(sizeof(ShmSlabHeader) == 256u && alignof(ShmSlabHeader) == 64u);
    static_assert(next_nonzero_gen(0u) == 1u);
    static_assert(next_nonzero_gen(0xFFFFFFFEu) == 0xFFFFFFFFu);
    static_assert(next_nonzero_gen(0xFFFFFFFFu) == 1u);

    constexpr uint32_t kSlotBytes = 16u * 1024u * 1024u; // 16 MiB tensor slot
    constexpr uint32_t kSlotCount = 2u;
    const uint64_t req = ShmSlabPool::required_bytes(kSlotBytes, kSlotCount);
    CHECK(req >= 256u + static_cast<uint64_t>(kSlotBytes) * kSlotCount);

    auto reg_exp = ShmRegion::create_anonymous(static_cast<std::size_t>(req), "slc_slab_16m");
    CHECK(reg_exp.has_value());

    ShmSlabConfig cfg{};
    cfg.pool_id = 42u;
    cfg.slot_bytes = kSlotBytes;
    cfg.slot_count = kSlotCount;

    auto prod_exp = ShmSlabPool::init(*reg_exp, cfg);
    CHECK(prod_exp.has_value());
    auto cons_exp = ShmSlabPool::attach(*reg_exp);
    CHECK(cons_exp.has_value());

    Span<std::byte> slice{};
    auto d1_exp = prod_exp->try_alloc(
        PeerRole::producer, kSlotBytes, kBufDescFlagDlpackTensor, slice);
    CHECK(d1_exp.has_value());
    CHECK(slice.size() == kSlotBytes);
    slice[0] = std::byte{0xAB};
    slice[kSlotBytes - 1u] = std::byte{0xCD};

    // Resolve from peer
    auto r1 = cons_exp->resolve(*d1_exp);
    CHECK(r1.has_value());
    CHECK(r1->size() == kSlotBytes);
    CHECK((*r1)[0] == std::byte{0xAB});
    CHECK((*r1)[kSlotBytes - 1u] == std::byte{0xCD});

    // Multi-ref retain -> release (out_freed MUST be false on 2->1, true on 1->0)
    CHECK(cons_exp->retain(*d1_exp).has_value());
    bool freed = true;
    CHECK(prod_exp->release(*d1_exp, freed).has_value());
    CHECK(!freed);
    CHECK(cons_exp->resolve(*d1_exp).has_value());

    CHECK(cons_exp->release(*d1_exp, freed).has_value());
    CHECK(freed);

    // Stale descriptor must be rejected (ABA guard)
    CHECK(!cons_exp->resolve(*d1_exp).has_value());
    CHECK(!cons_exp->retain(*d1_exp).has_value());
    CHECK(!cons_exp->release(*d1_exp, freed).has_value());

    // Exhaust all slots and verify Error::busy
    Span<std::byte> sA{}, sB{}, sC{};
    auto dA = prod_exp->try_alloc(PeerRole::producer, 4096u, 0u, sA);
    auto dB = prod_exp->try_alloc(PeerRole::producer, 4096u, 0u, sB);
    CHECK(dA.has_value() && dB.has_value());
    auto dC = prod_exp->try_alloc(PeerRole::producer, 4096u, 0u, sC);
    CHECK(!dC.has_value() && dC.error() == Error::busy);

    CHECK(prod_exp->release(*dA, freed).has_value() && freed);
    CHECK(prod_exp->release(*dB, freed).has_value() && freed);

    auto st = prod_exp->stats();
    CHECK(st.has_value());
    CHECK(st->active_slots == 0u);
    CHECK(st->alloc_count == 3u);
    CHECK(st->release_count == 3u);
}

void test_credit_ledger_multiref_and_reclaim() noexcept {
    constexpr uint32_t kSlotBytes = 4096u;
    constexpr uint32_t kSlotCount = 4u;
    const uint64_t req = ShmSlabPool::required_bytes(kSlotBytes, kSlotCount);
    auto reg_exp = ShmRegion::create_anonymous(static_cast<std::size_t>(req), "slc_ledger");
    CHECK(reg_exp.has_value());

    ShmSlabConfig scfg{};
    scfg.pool_id = 9u;
    scfg.slot_bytes = kSlotBytes;
    scfg.slot_count = kSlotCount;
    auto pool_exp = ShmSlabPool::init(*reg_exp, scfg);
    CHECK(pool_exp.has_value());

    EngineConfig ecfg{};
    ecfg.compute_threads = 1u;
    auto eng_exp = Engine::create(ecfg);
    CHECK(eng_exp.has_value());

    GateConfig gcfg{};
    gcfg.total_bytes = static_cast<int64_t>(kSlotBytes) * static_cast<int64_t>(kSlotCount);
    auto gate_exp = ByteGate::create_ex(*eng_exp, gcfg);
    CHECK(gate_exp.has_value());

    ShmCreditLedger<kSlotCount> ledger;

    Span<std::byte> slice{};
    auto d1 = ledger.alloc_leased(
        *pool_exp, gate_exp->ref(), LaneClass::fast, PeerRole::consumer, 1024u, 0u, slice);
    CHECK(d1.has_value());

    auto gs1 = gate_exp->stats();
    CHECK(gs1.has_value());
    CHECK(gs1->used_bytes == static_cast<int64_t>(kSlotBytes));
    CHECK(gs1->active_leases == 1u);

    // Retain a second reference: first release_leased MUST NOT free ByteGate lease!
    CHECK(pool_exp->retain(*d1).has_value());
    CHECK(ledger.release_leased(*pool_exp, *d1).has_value());

    auto gs2 = gate_exp->stats();
    CHECK(gs2.has_value());
    CHECK(gs2->used_bytes == static_cast<int64_t>(kSlotBytes));
    CHECK(gs2->active_leases == 1u);

    // Final release_leased transitions refcount 1->0 and returns ByteGate lease!
    CHECK(ledger.release_leased(*pool_exp, *d1).has_value());
    auto gs3 = gate_exp->stats();
    CHECK(gs3.has_value());
    CHECK(gs3->used_bytes == 0);
    CHECK(gs3->active_leases == 0u);

    // Allocate 3 slots for consumer (simulating peer holding slots before SIGKILL)
    for (int i = 0; i < 3; ++i) {
        auto d = ledger.alloc_leased(
            *pool_exp, gate_exp->ref(), LaneClass::fast, PeerRole::consumer, 512u, 0u, slice);
        CHECK(d.has_value());
    }
    auto gs4 = gate_exp->stats();
    CHECK(gs4.has_value() && gs4->active_leases == 3u);

    // Reclaim dead consumer -> all 3 slots AND all 3 ByteGate leases returned!
    auto rec = ledger.reclaim_dead_peer(*pool_exp, PeerRole::consumer);
    CHECK(rec.has_value() && *rec == 3u);
    auto gs5 = gate_exp->stats();
    CHECK(gs5.has_value());
    CHECK(gs5->used_bytes == 0);
    CHECK(gs5->active_leases == 0u);

    CHECK(gate_exp->close().has_value());
    CHECK(eng_exp->close().has_value());
}

#if !defined(_WIN32)
void test_slab_sigkill_multiprocess_reclaim() noexcept {
    constexpr uint32_t kSlotBytes = 4096u;
    constexpr uint32_t kSlotCount = 4u;
    const uint64_t req = ShmSlabPool::required_bytes(kSlotBytes, kSlotCount);
    auto reg_exp = ShmRegion::create_anonymous(static_cast<std::size_t>(req), "slc_sigkill");
    CHECK(reg_exp.has_value());

    ShmSlabConfig scfg{};
    scfg.pool_id = 77u;
    scfg.slot_bytes = kSlotBytes;
    scfg.slot_count = kSlotCount;
    auto parent_pool = ShmSlabPool::init(*reg_exp, scfg);
    CHECK(parent_pool.has_value());

    int ready_pipe[2]{-1, -1};
    CHECK(::pipe(ready_pipe) == 0);

    const pid_t child = ::fork();
    CHECK(child >= 0);
    if (child == 0) {
        ::close(ready_pipe[0]);
        auto child_pool = ShmSlabPool::attach(*reg_exp);
        if (!child_pool.has_value()) {
            ::_exit(2);
        }
        Span<std::byte> s{};
        for (int i = 0; i < 2; ++i) {
            auto d = child_pool->try_alloc(PeerRole::consumer, 256u, 0u, s);
            if (!d.has_value()) {
                ::_exit(3);
            }
        }
        const char ok = '1';
        const ssize_t wr = ::write(ready_pipe[1], &ok, 1);
        (void)wr;
        ::close(ready_pipe[1]);
        for (;;) {
            ::pause();
        }
    }
    ::close(ready_pipe[1]);
    char ch = 0;
    CHECK(::read(ready_pipe[0], &ch, 1) == 1 && ch == '1');
    ::close(ready_pipe[0]);

    auto st_before = parent_pool->stats();
    CHECK(st_before.has_value() && st_before->active_slots == 2u);

    CHECK(::kill(child, SIGKILL) == 0);
    int wstatus = 0;
    CHECK(::waitpid(child, &wstatus, 0) == child);

    auto rec = parent_pool->reclaim_dead_peer_slots(PeerRole::consumer);
    CHECK(rec.has_value() && *rec == 2u);
    auto st_after = parent_pool->stats();
    CHECK(st_after.has_value() && st_after->active_slots == 0u && st_after->reclaim_count == 2u);
}
#endif

void test_sharded_channel_fault_isolation() noexcept {
    constexpr std::size_t kShards = 4u;
    const uint64_t cap = 4096u;
    const std::size_t req = static_cast<std::size_t>(ShmRing::required_bytes(cap));

    ShmRegion regs[kShards];
    ShmShardedChannel<kShards> prod_ch;
    ShmShardedChannel<kShards> cons_ch;

    IpcConfig cfg{};
    cfg.data_capacity = cap;
    cfg.enable_shared_futex = false;
    for (std::size_t i = 0u; i < kShards; ++i) {
        auto r = ShmRegion::create_anonymous(req, "slc_shard");
        CHECK(r.has_value());
        regs[i] = std::move(*r);
        auto p = ShmRing::init(regs[i], cfg);
        auto c = ShmRing::attach(regs[i]);
        CHECK(p.has_value() && c.has_value());
        CHECK(prod_ch.attach_shard(i, std::move(*p)).has_value());
        CHECK(cons_ch.attach_shard(i, std::move(*c)).has_value());
    }
    CHECK(prod_ch.active_mask() == 0xFu);
    CHECK(prod_ch.dead_mask() == 0u);

    // Isolate shard 1 as dead; remaining shards 0, 2, 3 must work seamlessly
    CHECK(prod_ch.mark_shard_dead(1u, PeerRole::consumer).has_value());
    CHECK((prod_ch.dead_mask() & (uint64_t{1u} << 1u)) != 0u);

    for (uint32_t m = 0u; m < 6u; ++m) {
        std::size_t shard_idx = 99u;
        auto res = prod_ch.try_reserve_round_robin(sizeof(uint32_t), 0u, shard_idx);
        CHECK(res.has_value());
        CHECK(shard_idx != 1u);
        std::memcpy(res->payload.data(), &m, sizeof(m));
        prod_ch.shard(shard_idx)->commit(*res);
    }

    CHECK(cons_ch.mark_shard_dead(1u, PeerRole::consumer).has_value());
    uint32_t seen_mask = 0u;
    for (uint32_t m = 0u; m < 6u; ++m) {
        std::size_t shard_idx = 99u;
        auto fv = cons_ch.try_peek_round_robin(shard_idx);
        CHECK(fv.has_value());
        CHECK(shard_idx != 1u);
        uint32_t v = 0u;
        std::memcpy(&v, fv->payload.data(), sizeof(v));
        seen_mask |= (1u << v);
        cons_ch.shard(shard_idx)->consume(*fv);
    }
    CHECK(seen_mask == 0x3Fu);

    // Recover shard 1 and verify it comes back online
    CHECK(prod_ch.recover_shard(1u).has_value());
    CHECK(cons_ch.recover_shard(1u).has_value());
    CHECK(prod_ch.dead_mask() == 0u);
    auto* s1p = prod_ch.shard(1u);
    auto* s1c = cons_ch.shard(1u);
    CHECK(s1p != nullptr && s1c != nullptr);
    auto r1 = s1p->try_reserve(4u, 0u);
    CHECK(r1.has_value());
    s1p->commit(*r1);
    auto f1 = s1c->try_peek();
    CHECK(f1.has_value());
    s1c->consume(*f1);

    // Unmarked closed shard (consumer closed without mark_shard_dead) must be skipped by round-robin
    cons_ch.shard(0u)->close_consumer();
    for (int i = 0; i < 3; ++i) {
        std::size_t s_idx = 99u;
        auto rr = prod_ch.try_reserve_round_robin(4u, 0u, s_idx);
        CHECK(rr.has_value());
        CHECK(s_idx != 0u);
        prod_ch.shard(s_idx)->commit(*rr);
    }
}

void test_native_wake_event() noexcept {
#if !defined(_WIN32)
    // On POSIX, open_named_win32 and open_ring_pair_win32 return invalid_arg
    auto win_ev = NativeWakeEvent::open_named_win32("slc_test_ev");
    CHECK(!win_ev.has_value() && win_ev.error() == Error::invalid_arg);
    NativeWakeEvent p_dummy, c_dummy;
    CHECK(NativeWakeEvent::open_ring_pair_win32("slc_test_ring", p_dummy, c_dummy).error() ==
          Error::invalid_arg);

    auto ev_exp = NativeWakeEvent::create_posix_pipe();
    CHECK(ev_exp.has_value() && ev_exp->valid());
    CHECK(ev_exp->native_handle() == nullptr);

    // Timeout when unsignaled
    CHECK(ev_exp->wait(0u).error() == Error::timeout);

    // Multiple signals must be drained in a single wait()
    ev_exp->signal();
    ev_exp->signal();
    ev_exp->signal();
    CHECK(ev_exp->wait(0u).has_value());
    CHECK(ev_exp->wait(0u).error() == Error::timeout);

    // Test UINT64_MAX timeout clamping to INT32_MAX (no overflow) with delayed wake
    std::atomic<bool> done{false};
    std::thread waker([&ev_exp, &done]() noexcept {
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
        ev_exp->signal();
        done.store(true, std::memory_order_release);
    });
    CHECK(ev_exp->wait(UINT64_MAX).has_value());
    waker.join();
    CHECK(done.load(std::memory_order_acquire));

    // On POSIX, ShmRing::set_native_wake_events accepts (nullptr, nullptr) and rejects non-null
    const std::size_t req = static_cast<std::size_t>(ShmRing::required_bytes(4096u));
    auto reg_exp = ShmRegion::create_anonymous(req, "slc_posix_nwe");
    CHECK(reg_exp.has_value());
    IpcConfig cfg{};
    cfg.data_capacity = 4096u;
    auto ring_exp = ShmRing::init(*reg_exp, cfg);
    CHECK(ring_exp.has_value());
    CHECK(ring_exp->set_native_wake_events(nullptr, nullptr).has_value());
    CHECK(ring_exp->set_native_wake_events(&(*ev_exp), nullptr).error() == Error::invalid_arg);
#else
    // Win32 invalid name rejection (Section 2.1)
    NativeWakeEvent ev_p, ev_c;
    CHECK(NativeWakeEvent::open_ring_pair_win32(nullptr, ev_p, ev_c).error() == Error::invalid_arg);
    CHECK(NativeWakeEvent::open_ring_pair_win32("", ev_p, ev_c).error() == Error::invalid_arg);
    CHECK(NativeWakeEvent::open_ring_pair_win32("/", ev_p, ev_c).error() == Error::invalid_arg);
    CHECK(NativeWakeEvent::open_ring_pair_win32("../escape", ev_p, ev_c).error() == Error::invalid_arg);
    CHECK(NativeWakeEvent::open_ring_pair_win32("a\\b", ev_p, ev_c).error() == Error::invalid_arg);
    CHECK(NativeWakeEvent::open_ring_pair_win32("a/b", ev_p, ev_c).error() == Error::invalid_arg);
    CHECK(NativeWakeEvent::open_ring_pair_win32("\x01" "ctrl", ev_p, ev_c).error() == Error::invalid_arg);
    char too_long[235]{};
    std::memset(too_long, 'a', 231u);
    CHECK(NativeWakeEvent::open_ring_pair_win32(too_long, ev_p, ev_c).error() == Error::invalid_arg);
    CHECK(NativeWakeEvent::open_named_win32("../bad_ev").error() == Error::invalid_arg);
    CHECK(NativeWakeEvent::open_named_win32("\x1f" "bad_ev").error() == Error::invalid_arg);

    // Valid Win32 ring event pair + ShmRing::set_native_wake_events
    CHECK(NativeWakeEvent::open_ring_pair_win32("/slc_unit_win_pair", ev_p, ev_c).has_value());
    CHECK(ev_p.valid() && ev_p.native_handle() != nullptr);
    CHECK(ev_c.valid() && ev_c.native_handle() != nullptr);

    const uint64_t cap = 128u;
    const std::size_t req = static_cast<std::size_t>(ShmRing::required_bytes(cap));
    auto reg_exp = ShmRegion::create_anonymous(req, "slc_win_nwe");
    CHECK(reg_exp.has_value());
    IpcConfig cfg{};
    cfg.data_capacity = cap;
    cfg.enable_shared_futex = true;
    auto prod = ShmRing::init(*reg_exp, cfg);
    auto cons = ShmRing::attach(*reg_exp);
    CHECK(prod.has_value() && cons.has_value());

    // Reject invalid (default-constructed) NativeWakeEvent
    NativeWakeEvent empty_ev;
    CHECK(prod->set_native_wake_events(&empty_ev, nullptr).error() == Error::invalid_arg);
    CHECK(prod->set_native_wake_events(nullptr, &empty_ev).error() == Error::invalid_arg);

    // Attach valid events to producer & consumer
    CHECK(prod->set_native_wake_events(&ev_p, &ev_c).has_value());
    CHECK(cons->set_native_wake_events(&ev_p, &ev_c).has_value());

    // Cross-thread wait_readable wake via Win32 named auto-reset event
    std::thread sender([&prod]() noexcept {
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
        auto r = prod->try_reserve(16u, 0u);
        CHECK(r.has_value());
        prod->commit(*r);
    });
    CHECK(cons->wait_readable(2000000000ULL).has_value());
    sender.join();
    auto fv = cons->try_peek();
    CHECK(fv.has_value());
    cons->consume(*fv);

    // Detach cleanly
    CHECK(prod->set_native_wake_events(nullptr, nullptr).has_value());
    CHECK(cons->set_native_wake_events(nullptr, nullptr).has_value());
#endif
}

struct MockUringCaps {
    bool has_futex_wait = false;
};

struct MockIoOpNode {
    uint8_t kind = 0u;
    uint16_t flags = 0u;
    void* buf_ptr = nullptr;
    std::size_t buf_len = 0u;
    Error result_err = Error::internal;
};

struct MockReactor {
    MockUringCaps caps{};
    int arm_calls = 0;
    int busy_first_n = 0;
    uint16_t last_flags = 0u;
    uint8_t last_kind = 0u;
    std::size_t last_expected = 0u;

    const MockUringCaps& uring_capabilities() const noexcept { return caps; }

    bool arm_futex_wait(MockIoOpNode* op) noexcept {
        ++arm_calls;
        last_kind = op->kind;
        last_flags = op->flags;
        last_expected = op->buf_len;
        if (arm_calls <= busy_first_n) {
            op->result_err = Error::busy;
            return false;
        }
        return true;
    }
};

struct MockNetLoop {
    MockReactor rx{};
    MockReactor& reactor() noexcept { return rx; }
    const MockReactor& reactor() const noexcept { return rx; }
};

void test_ring_net_bridge_dekker_and_fallback() noexcept {
    const uint64_t cap = 4096u;
    const std::size_t req = static_cast<std::size_t>(ShmRing::required_bytes(cap));
    auto reg_exp = ShmRegion::create_anonymous(req, "slc_bridge_test");
    CHECK(reg_exp.has_value());

    IpcConfig cfg{};
    cfg.data_capacity = cap;
    cfg.enable_shared_futex = true;
    cfg.enable_uring_futex = true;
    auto prod = ShmRing::init(*reg_exp, cfg);
    auto cons = ShmRing::attach(*reg_exp);
    CHECK(prod.has_value() && cons.has_value());
    CHECK(prod->uring_futex_enabled());
    CHECK(cons->uring_futex_enabled());
    CHECK(!cons->is_readable_or_closed());

    // 1. uring_futex path: empty ring -> armed with FUTEX2_SIZE_U32 (never FUTEX2_PRIVATE)
    MockNetLoop loop{};
    loop.rx.caps.has_futex_wait = true;
    loop.rx.busy_first_n = 1; // Exercise -EAGAIN (Error::busy) retry loop!

    MockIoOpNode op{};
    ShmRingNetBridge bridge;
    auto out = bridge.arm_readable_wait(loop, *cons, op);
    CHECK(out.has_value() && *out == ShmRingNetBridge::ArmOutcome::armed);
    CHECK(bridge.mode() == ShmRingNetBridge::WakeMode::uring_futex);
    CHECK(loop.rx.arm_calls == 2); // First returned busy (-EAGAIN), retried and armed
    CHECK(loop.rx.last_kind == 12u);
    CHECK(loop.rx.last_flags == kIpcFutex2SizeU32);
    CHECK((loop.rx.last_flags & 0x80u) == 0u); // NEVER FUTEX2_PRIVATE!
    CHECK((loop.rx.last_expected & 1u) == 1u); // Odd armed wake_seq

    // 2. Commit a frame -> Dekker recheck returns ready_now without calling arm_futex_wait
    auto res = prod->try_reserve(8u, 0u);
    CHECK(res.has_value());
    prod->commit(*res);
    CHECK(cons->is_readable_or_closed());

    const int prev_calls = loop.rx.arm_calls;
    auto out2 = bridge.arm_readable_wait(loop, *cons, op);
    CHECK(out2.has_value() && *out2 == ShmRingNetBridge::ArmOutcome::ready_now);
    CHECK(loop.rx.arm_calls == prev_calls);

    auto fv = cons->try_peek();
    CHECK(fv.has_value());
    cons->consume(*fv);

    // 3. Persistent SQ-full busy must return Error::busy after bounded retries (no livelock)
    MockNetLoop full_loop{};
    full_loop.rx.caps.has_futex_wait = true;
    full_loop.rx.busy_first_n = 100;
    auto out_full = bridge.arm_readable_wait(full_loop, *cons, op);
    CHECK(!out_full.has_value() && out_full.error() == Error::busy);
    CHECK(full_loop.rx.arm_calls == 8);

    // 4. Fallback path (has_futex_wait = false) -> binds IpcWakeChannel (POSIX)
    MockNetLoop fb_loop{};
    fb_loop.rx.caps.has_futex_wait = false;
    auto wake_ch = IpcWakeChannel::create();
#if !defined(_WIN32)
    CHECK(wake_ch.has_value());
    auto out3 = bridge.arm_readable_wait(fb_loop, *cons, op, &(*wake_ch));
    CHECK(out3.has_value() && *out3 == ShmRingNetBridge::ArmOutcome::armed);
    CHECK(bridge.mode() == ShmRingNetBridge::WakeMode::eventfd_pipe);
#else
    CHECK(!wake_ch.has_value() && wake_ch.error() == Error::invalid_arg);
    auto out3 = bridge.arm_readable_wait(fb_loop, *cons, op, nullptr);
    CHECK(!out3.has_value() && out3.error() == Error::invalid_arg);
#endif

    // 5. Bidirectional arm_writable_wait + is_writable_or_closed coverage
    const uint64_t small_cap = 64u;
    const std::size_t small_req = static_cast<std::size_t>(ShmRing::required_bytes(small_cap));
    auto small_reg = ShmRegion::create_anonymous(small_req, "slc_bridge_wr");
    CHECK(small_reg.has_value());
    IpcConfig wcfg{};
    wcfg.data_capacity = small_cap;
    wcfg.enable_shared_futex = true;
    wcfg.enable_uring_futex = true;
    auto wprod = ShmRing::init(*small_reg, wcfg);
    auto wcons = ShmRing::attach(*small_reg);
    CHECK(wprod.has_value() && wcons.has_value());

    const uint64_t frame_need = aligned_frame_total(24u); // 32 bytes == cap / 2
    CHECK(wprod->is_writable_or_closed(frame_need));
    CHECK(wprod->is_writable_or_closed(small_cap)); // oversize returns true for caller inspection

    // Fill ring completely (2 x 32B frames = 64B)
    for (int k = 0; k < 2; ++k) {
        auto wr = wprod->try_reserve(24u, 0u);
        CHECK(wr.has_value());
        wprod->commit(*wr);
    }
    CHECK(!wprod->is_writable_or_closed(frame_need));

    // Oversize min_free_bytes rejected by arm_writable_wait convenience overload
    MockNetLoop wloop{};
    wloop.rx.caps.has_futex_wait = true;
    wloop.rx.busy_first_n = 1; // Exercise -EAGAIN retry loop
    MockIoOpNode wop{};
    ShmRingNetBridge wbridge;
    auto w_bad = wbridge.arm_writable_wait(wloop, *wprod, small_cap, wop);
    CHECK(!w_bad.has_value() && w_bad.error() == Error::invalid_arg);

    auto w_arm = wbridge.arm_writable_wait(wloop, *wprod, frame_need, wop);
    CHECK(w_arm.has_value() && *w_arm == ShmRingNetBridge::ArmOutcome::armed);
    CHECK(wloop.rx.arm_calls == 2);
    CHECK(wloop.rx.last_kind == 12u);
    CHECK(wloop.rx.last_flags == kIpcFutex2SizeU32);
    CHECK((wloop.rx.last_flags & 0x80u) == 0u);
    CHECK((wloop.rx.last_expected & 1u) == 1u);

    // Consumer consumes one frame -> is_writable_or_closed becomes true -> ready_now
    auto wfv = wcons->try_peek();
    CHECK(wfv.has_value());
    wcons->consume(*wfv);
    CHECK(wprod->is_writable_or_closed(frame_need));
    const int prev_wcalls = wloop.rx.arm_calls;
    auto w_ready = wbridge.arm_writable_wait(wloop, *wprod, frame_need, wop);
    CHECK(w_ready.has_value() && *w_ready == ShmRingNetBridge::ArmOutcome::ready_now);
    CHECK(wloop.rx.arm_calls == prev_wcalls);

    // Refill and close consumer -> is_writable_or_closed returns true
    auto wr2 = wprod->try_reserve(24u, 0u);
    CHECK(wr2.has_value());
    wprod->commit(*wr2);
    CHECK(!wprod->is_writable_or_closed(frame_need));
    wcons->close_consumer();
    CHECK(wprod->is_writable_or_closed(frame_need));
}

void test_slab_multi_owner_isolation() noexcept {
    constexpr uint32_t kSlotBytes = 4096u;
    constexpr uint32_t kSlotCount = 8u;
    const uint64_t req = ShmSlabPool::required_bytes(kSlotBytes, kSlotCount);
    auto reg_exp = ShmRegion::create_anonymous(static_cast<std::size_t>(req), "slc_slab_owners");
    CHECK(reg_exp.has_value());

    ShmSlabConfig scfg{};
    scfg.pool_id = 101u;
    scfg.slot_bytes = kSlotBytes;
    scfg.slot_count = kSlotCount;
    auto pool_exp = ShmSlabPool::init(*reg_exp, scfg);
    CHECK(pool_exp.has_value());

    EngineConfig ecfg{};
    ecfg.compute_threads = 1u;
    auto eng_exp = Engine::create(ecfg);
    CHECK(eng_exp.has_value());

    GateConfig gcfg{};
    gcfg.total_bytes = static_cast<int64_t>(kSlotBytes) * static_cast<int64_t>(kSlotCount);
    auto gate_exp = ByteGate::create_ex(*eng_exp, gcfg);
    CHECK(gate_exp.has_value());

    ShmCreditLedger<kSlotCount> ledger;

    // 4 workers (owner_id = 1..4) each allocate 2 leased slots (8 total = full pool)
    ShmBufDesc descs[4][2]{};
    for (uint8_t w = 1u; w <= 4u; ++w) {
        for (int k = 0; k < 2; ++k) {
            Span<std::byte> slice{};
            auto d = ledger.alloc_leased_owned(
                *pool_exp, gate_exp->ref(), LaneClass::fast, w, 1024u, 0u, slice);
            CHECK(d.has_value());
            slice[0] = std::byte{static_cast<unsigned char>(w * 16u + k)};
            descs[w - 1u][k] = *d;
        }
    }

    auto st_full = pool_exp->stats();
    CHECK(st_full.has_value() && st_full->active_slots == 8u);
    auto gs_full = gate_exp->stats();
    CHECK(gs_full.has_value() && gs_full->active_leases == 8u);

    // Worker 2 crashes (SIGKILL): reclaim_dead_owner(2) reclaims ONLY worker 2's 2 slots & leases
    auto rec2 = ledger.reclaim_dead_owner(*pool_exp, 2u);
    CHECK(rec2.has_value() && *rec2 == 2u);

    auto st_after2 = pool_exp->stats();
    CHECK(st_after2.has_value() && st_after2->active_slots == 6u && st_after2->reclaim_count == 2u);
    auto gs_after2 = gate_exp->stats();
    CHECK(gs_after2.has_value() && gs_after2->active_leases == 6u &&
          gs_after2->used_bytes == static_cast<int64_t>(6u * kSlotBytes));

    // Worker 2's descriptors are stale (ABA rejected); workers 1, 3, 4 remain completely intact
    CHECK(!pool_exp->resolve(descs[1][0]).has_value());
    CHECK(!pool_exp->resolve(descs[1][1]).has_value());
    for (uint8_t w : {uint8_t{1u}, uint8_t{3u}, uint8_t{4u}}) {
        for (int k = 0; k < 2; ++k) {
            auto r = pool_exp->resolve(descs[w - 1u][k]);
            CHECK(r.has_value());
            CHECK((*r)[0] == std::byte{static_cast<unsigned char>(w * 16u + k)});
        }
    }

    // Reclaim non-existent owner (e.g. 255) -> 0 reclaimed, 0 disruption
    auto rec_none = pool_exp->reclaim_owner_slots(255u);
    CHECK(rec_none.has_value() && *rec_none == 0u);

    // Cleanly release remaining 3 workers via ledger
    for (uint8_t w : {uint8_t{1u}, uint8_t{3u}, uint8_t{4u}}) {
        for (int k = 0; k < 2; ++k) {
            CHECK(ledger.release_leased(*pool_exp, descs[w - 1u][k]).has_value());
        }
    }

    auto st_end = pool_exp->stats();
    CHECK(st_end.has_value() && st_end->active_slots == 0u);
    auto gs_end = gate_exp->stats();
    CHECK(gs_end.has_value() && gs_end->active_leases == 0u && gs_end->used_bytes == 0);

    CHECK(gate_exp->close().has_value());
    CHECK(eng_exp->close().has_value());
}

void test_broadcast_hub_fanout() noexcept {
    constexpr std::size_t kSubs = 4u;
    constexpr uint32_t kSlotBytes = 4096u;
    constexpr uint32_t kSlotCount = 4u;
    const uint64_t slab_req = ShmSlabPool::required_bytes(kSlotBytes, kSlotCount);
    auto slab_reg = ShmRegion::create_anonymous(static_cast<std::size_t>(slab_req), "slc_bcast_slab");
    CHECK(slab_reg.has_value());

    ShmSlabConfig scfg{};
    scfg.pool_id = 202u;
    scfg.slot_bytes = kSlotBytes;
    scfg.slot_count = kSlotCount;
    auto pool_exp = ShmSlabPool::init(*slab_reg, scfg);
    CHECK(pool_exp.has_value());

    // Small 64-byte ring capacity so a single 32-byte frame (8B hdr + 24B ShmBufDesc) fills
    // half the ring and 2 frames fill it completely -> deterministic busy test.
    const uint64_t ring_cap = 64u;
    const std::size_t ring_req = static_cast<std::size_t>(ShmRing::required_bytes(ring_cap));
    IpcConfig rcfg{};
    rcfg.data_capacity = ring_cap;
    rcfg.enable_shared_futex = false;

    ShmRegion ring_regs[kSubs];
    ShmRing cons_rings[kSubs];
    ShmBroadcastHub<kSubs> hub;
    CHECK(hub.subscriber_count() == kSubs);

    for (std::size_t i = 0u; i < kSubs; ++i) {
        auto r = ShmRegion::create_anonymous(ring_req, "slc_bcast_ring");
        CHECK(r.has_value());
        ring_regs[i] = std::move(*r);
        auto p = ShmRing::init(ring_regs[i], rcfg);
        auto c = ShmRing::attach(ring_regs[i]);
        CHECK(p.has_value() && c.has_value());
        CHECK(hub.attach_subscriber(i, std::move(*p)).has_value());
        cons_rings[i] = std::move(*c);
    }
    CHECK(hub.active_mask() == 0xFu);
    CHECK(hub.dead_mask() == 0u);

    // 1. Normal skip_busy fan-out to all 4 subscribers
    Span<std::byte> slice1{};
    auto d1 = pool_exp->try_alloc_owned(10u, 128u, kBufDescFlagReadOnly, slice1);
    CHECK(d1.has_value());
    slice1[0] = std::byte{0x55};

    auto br1 = hub.broadcast(*pool_exp, *d1, 0x10u, BroadcastPolicy::skip_busy);
    CHECK(br1.has_value());
    CHECK(br1->delivered_count == 4u);
    CHECK(br1->dropped_busy_count == 0u);
    CHECK(br1->closed_count == 0u);
    CHECK(br1->delivered_mask == 0xFu);

    // Publisher releases its initial ref; slot stays alive for the 4 subscribers
    bool freed = true;
    CHECK(pool_exp->release(*d1, freed).has_value() && !freed);

    // Subscribers 0, 1, 3 consume and release; subscriber 2 is slow (does not consume yet)
    for (std::size_t i : {std::size_t{0u}, std::size_t{1u}, std::size_t{3u}}) {
        auto fv = cons_rings[i].try_peek();
        CHECK(fv.has_value() && fv->payload_len == sizeof(ShmBufDesc) && fv->user_flags == 0x10u);
        ShmBufDesc rx{};
        std::memcpy(&rx, fv->payload.data(), sizeof(rx));
        cons_rings[i].consume(*fv);
        auto resolved = pool_exp->resolve(rx);
        CHECK(resolved.has_value() && (*resolved)[0] == std::byte{0x55});
        CHECK(pool_exp->release(rx, freed).has_value() && !freed);
    }

    // Fill subscriber 2's ring with one more frame so its ring is now full (64/64 bytes)
    auto fill_res = hub.subscriber(2u)->try_reserve(sizeof(ShmBufDesc), 0u);
    CHECK(fill_res.has_value());
    hub.subscriber(2u)->commit(*fill_res);

    // 2. all_or_nothing must fail with Error::busy and 0 side effects (0 frames, 0 refcount change)
    Span<std::byte> slice2{};
    auto d2 = pool_exp->try_alloc_owned(11u, 64u, 0u, slice2);
    CHECK(d2.has_value());
    slice2[0] = std::byte{0x77};

    auto br_aon_fail = hub.broadcast(*pool_exp, *d2, 0x20u, BroadcastPolicy::all_or_nothing);
    CHECK(!br_aon_fail.has_value() && br_aon_fail.error() == Error::busy);
    // Verify subscribers 0, 1, 3 received nothing from the failed all_or_nothing
    for (std::size_t i : {std::size_t{0u}, std::size_t{1u}, std::size_t{3u}}) {
        auto fv = cons_rings[i].try_peek();
        CHECK(!fv.has_value() && fv.error() == Error::busy);
    }

    // 3. skip_busy delivers to 0, 1, 3 and skips busy subscriber 2 with zero refcount leak
    auto br_skip = hub.broadcast(*pool_exp, *d2, 0x30u, BroadcastPolicy::skip_busy);
    CHECK(br_skip.has_value());
    CHECK(br_skip->delivered_count == 3u);
    CHECK(br_skip->dropped_busy_count == 1u);
    CHECK(br_skip->delivered_mask == ((1ULL << 0u) | (1ULL << 1u) | (1ULL << 3u)));
    CHECK(br_skip->dropped_busy_mask == (1ULL << 2u));

    // Publisher releases d2; subscribers 0, 1, 3 consume & release d2 -> d2 must free on 3rd release!
    CHECK(pool_exp->release(*d2, freed).has_value() && !freed);
    int d2_freed_count = 0;
    for (std::size_t i : {std::size_t{0u}, std::size_t{1u}, std::size_t{3u}}) {
        auto fv = cons_rings[i].try_peek();
        CHECK(fv.has_value() && fv->user_flags == 0x30u);
        ShmBufDesc rx{};
        std::memcpy(&rx, fv->payload.data(), sizeof(rx));
        cons_rings[i].consume(*fv);
        CHECK(pool_exp->release(rx, freed).has_value());
        if (freed) {
            ++d2_freed_count;
        }
    }
    CHECK(d2_freed_count == 1);

    // Drain slow subscriber 2 (its d1 frame + filler frame) -> d1 must free!
    {
        auto fv1 = cons_rings[2u].try_peek();
        CHECK(fv1.has_value() && fv1->user_flags == 0x10u);
        ShmBufDesc rx1{};
        std::memcpy(&rx1, fv1->payload.data(), sizeof(rx1));
        cons_rings[2u].consume(*fv1);
        CHECK(pool_exp->release(rx1, freed).has_value() && freed);

        auto fv_fill = cons_rings[2u].try_peek();
        CHECK(fv_fill.has_value());
        cons_rings[2u].consume(*fv_fill);
    }

    // 4. Mark subscriber 2 dead -> all_or_nothing succeeds for remaining 3 live subscribers (0, 1, 3)
    CHECK(hub.mark_subscriber_dead(2u, PeerRole::consumer).has_value());
    CHECK((hub.dead_mask() & (1ULL << 2u)) != 0u);

    Span<std::byte> slice3{};
    auto d3 = pool_exp->try_alloc_owned(12u, 64u, 0u, slice3);
    CHECK(d3.has_value());
    auto br_aon_ok = hub.broadcast(*pool_exp, *d3, 0x40u, BroadcastPolicy::all_or_nothing);
    CHECK(br_aon_ok.has_value());
    CHECK(br_aon_ok->delivered_count == 3u);
    CHECK(br_aon_ok->delivered_mask == ((1ULL << 0u) | (1ULL << 1u) | (1ULL << 3u)));

    CHECK(pool_exp->release(*d3, freed).has_value() && !freed);
    int d3_freed_count = 0;
    for (std::size_t i : {std::size_t{0u}, std::size_t{1u}, std::size_t{3u}}) {
        auto fv = cons_rings[i].try_peek();
        CHECK(fv.has_value() && fv->user_flags == 0x40u);
        ShmBufDesc rx{};
        std::memcpy(&rx, fv->payload.data(), sizeof(rx));
        cons_rings[i].consume(*fv);
        CHECK(pool_exp->release(rx, freed).has_value());
        if (freed) {
            ++d3_freed_count;
        }
    }
    CHECK(d3_freed_count == 1);

    // Recover subscriber 2 & verify detach_subscriber works cleanly
    CHECK(hub.recover_subscriber(2u).has_value());
    CHECK(hub.dead_mask() == 0u);
    CHECK(hub.detach_subscriber(2u).has_value());
    CHECK((hub.active_mask() & (1ULL << 2u)) == 0u);
    CHECK(hub.subscriber(2u) == nullptr);

    // Strict refcount conservation check: active_slots == 0
    auto st_end = pool_exp->stats();
    CHECK(st_end.has_value() && st_end->active_slots == 0u);
}

} // namespace

int main() {
    test_slab_pool_16mib_and_multiref();
    test_credit_ledger_multiref_and_reclaim();
#if !defined(_WIN32)
    test_slab_sigkill_multiprocess_reclaim();
#endif
    test_sharded_channel_fault_isolation();
    test_native_wake_event();
    test_ring_net_bridge_dekker_and_fallback();
    test_slab_multi_owner_isolation();
    test_broadcast_hub_fanout();
    std::printf("PASS: test_ipc_slab_and_sharded (ShmSlabPool 16MiB + MultiOwner + CreditLedger + ShardedChannel + BroadcastHub + NativeWakeEvent + ShmRingNetBridge)\n");
    return 0;
}
