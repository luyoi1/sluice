/*
 * Seam 1 Net x IPC 64-Ring Integration Test (Contract A):
 * Multiplexes 64 independent SPSC ShmRings on a single NetLoop thread via
 * ShmRingNetBridge::arm_readable_wait().
 *
 * - On Linux 6.7+ with io_uring IORING_OP_FUTEX_WAIT: 0 eventfds, 0 helper threads.
 * - On older kernels or epoll/kqueue: transparent fallback to IpcWakeChannel.
 *
 * Conditionally built only when TARGET sluice_net exists; Sluice::ipc itself
 * keeps ZERO link dependency on Sluice::net.
 */

#include <sluice/cxx.hpp>
#include <sluice/ipc.hpp>
#include <sluice/net.hpp>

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
#  include <fcntl.h>
#  include <unistd.h>
#endif

namespace {

#if !defined(_WIN32)
using namespace sluice::cxx;
using namespace sluice::ipc;
using namespace sluice::net;

void check(bool cond, const char* expr, int line) noexcept {
    if (!cond) {
        std::fprintf(stderr, "test_ipc_uring_futex_64ring FAILED at line %d: %s\n", line, expr);
        std::fflush(stderr);
        std::abort();
    }
}

#define CHECK(expr) check((expr), #expr, __LINE__)

constexpr std::size_t kNumRings = 64u;
constexpr uint32_t kFramesPerRing = 8u;

struct RingWaitSlot {
    IoOpNode op{};
    ShmRingNetBridge bridge{};
    std::atomic<uint32_t> wakes{0u};
    bool armed = false;

    static void on_complete(IoOpNode* /*op*/, void* ctx) noexcept {
        auto* self = static_cast<RingWaitSlot*>(ctx);
        self->armed = false;
        self->wakes.fetch_add(1u, std::memory_order_release);
    }
};

void test_64_ring_multiplex() noexcept {
    NetLoop loop;
    CHECK(loop.init().has_value());

    const bool has_futex = loop.reactor().uring_capabilities().has_futex_wait;
    const uint64_t cap = 4096u;
    const std::size_t req = static_cast<std::size_t>(ShmRing::required_bytes(cap));

    ShmRegion regs[kNumRings];
    ShmRing prods[kNumRings];
    ShmRing conss[kNumRings];
    IpcWakeChannel wakes[kNumRings];
    uint32_t wake_slots[kNumRings]{};
    uint32_t wake_gens[kNumRings]{};
    RingWaitSlot wait_slots[kNumRings];

    IpcConfig cfg{};
    cfg.data_capacity = cap;
    cfg.enable_shared_futex = true;
    cfg.enable_uring_futex = has_futex;
    cfg.enable_eventfd_wake = !has_futex;

    for (std::size_t i = 0u; i < kNumRings; ++i) {
        auto reg_exp = ShmRegion::create_anonymous(req, "slc_64ring");
        CHECK(reg_exp.has_value());
        regs[i] = std::move(*reg_exp);
        auto p_exp = ShmRing::init(regs[i], cfg);
        auto c_exp = ShmRing::attach(regs[i]);
        CHECK(p_exp.has_value() && c_exp.has_value());
        prods[i] = std::move(*p_exp);
        conss[i] = std::move(*c_exp);

        if (!has_futex) {
            auto w_exp = IpcWakeChannel::create();
            CHECK(w_exp.has_value());
            wakes[i] = std::move(*w_exp);
            CHECK(prods[i].set_wake_fds(wakes[i].write_fd(), wakes[i].read_fd()).has_value());
            const int dup_rfd = ::dup(wakes[i].read_fd());
            CHECK(dup_rfd >= 0);
            (void)::fcntl(dup_rfd, F_SETFD, FD_CLOEXEC);
            auto fd_slot = loop.reactor().register_fd(dup_rfd, false, wake_gens[i]);
            CHECK(fd_slot.has_value());
            wake_slots[i] = *fd_slot;
        }
    }

    auto arm_ring = [&](std::size_t i) noexcept {
        if (wait_slots[i].armed) {
            return;
        }
        wait_slots[i].op.reset_for_arm();
        wait_slots[i].op.complete_fn = &RingWaitSlot::on_complete;
        wait_slots[i].op.complete_ctx = &wait_slots[i];

        if (has_futex) {
            auto arm_exp = wait_slots[i].bridge.arm_readable_wait(
                loop, conss[i], wait_slots[i].op);
            CHECK(arm_exp.has_value());
            wait_slots[i].armed = (*arm_exp == ShmRingNetBridge::ArmOutcome::armed);
        } else {
            wait_slots[i].op.kind = IoOpKind::wait_readable;
            const bool armed = loop.reactor().arm_op(
                wake_slots[i], wake_gens[i], &wait_slots[i].op);
            wait_slots[i].armed = armed;
        }
    };

    // Arm all 64 rings before producer starts publishing
    for (std::size_t i = 0u; i < kNumRings; ++i) {
        arm_ring(i);
    }

    std::thread producer([&]() noexcept {
        for (uint32_t round = 0u; round < kFramesPerRing; ++round) {
            for (std::size_t i = 0u; i < kNumRings; ++i) {
                const uint64_t val = (static_cast<uint64_t>(i) << 32u) | round;
                for (;;) {
                    auto res = prods[i].try_reserve(sizeof(val), 0u);
                    if (res.has_value()) {
                        std::memcpy(res->payload.data(), &val, sizeof(val));
                        prods[i].commit(*res);
                        break;
                    }
                    std::this_thread::yield();
                }
            }
        }
        for (std::size_t i = 0u; i < kNumRings; ++i) {
            prods[i].close_producer();
        }
    });

    uint32_t received[kNumRings]{};
    uint32_t total_received = 0u;
    const uint32_t total_expected = static_cast<uint32_t>(kNumRings) * kFramesPerRing;

    while (total_received < total_expected) {
        CHECK(loop.poll_once(10).has_value());
        for (std::size_t i = 0u; i < kNumRings; ++i) {
            if (!has_futex && !wait_slots[i].armed) {
                wakes[i].drain();
            }
            for (;;) {
                auto fv = conss[i].try_peek();
                if (!fv.has_value()) {
                    break;
                }
                uint64_t val = 0u;
                CHECK(fv->payload_len == sizeof(val));
                std::memcpy(&val, fv->payload.data(), sizeof(val));
                const uint64_t expected =
                    (static_cast<uint64_t>(i) << 32u) | received[i];
                CHECK(val == expected);
                conss[i].consume(*fv);
                ++received[i];
                ++total_received;
            }
            if (received[i] < kFramesPerRing) {
                arm_ring(i);
            }
        }
    }

    producer.join();

    // Drain any still-armed SQEs (close_producer() already woke every ring).
    for (int drain_iter = 0; drain_iter < 200; ++drain_iter) {
        bool any_armed = false;
        for (std::size_t i = 0u; i < kNumRings; ++i) {
            if (wait_slots[i].armed) {
                any_armed = true;
                break;
            }
        }
        if (!any_armed) {
            break;
        }
        CHECK(loop.poll_once(10).has_value());
    }

    for (std::size_t i = 0u; i < kNumRings; ++i) {
        CHECK(received[i] == kFramesPerRing);
        if (!has_futex) {
            CHECK(loop.reactor().close_fd(wake_slots[i], wake_gens[i]).has_value());
        }
    }
    CHECK(loop.shutdown().has_value());

    std::printf(
        "PASS: test_ipc_uring_futex_64ring (%zu rings x %u frames = %u frames, mode=%s)\n",
        kNumRings,
        kFramesPerRing,
        total_received,
        has_futex ? "IORING_OP_FUTEX_WAIT" : "eventfd/pipe_fallback");
}

void test_bidirectional_arm_writable_wait() noexcept {
    NetLoop loop;
    CHECK(loop.init().has_value());

    const bool has_futex = loop.reactor().uring_capabilities().has_futex_wait;
    // Small 64B ring: 2 x 32B frames fill it completely so producer must arm_writable_wait.
    const uint64_t cap = 64u;
    const uint64_t need = aligned_frame_total(24u); // 32B
    const std::size_t req = static_cast<std::size_t>(ShmRing::required_bytes(cap));

    auto reg_exp = ShmRegion::create_anonymous(req, "slc_wr_wait");
    CHECK(reg_exp.has_value());

    IpcConfig cfg{};
    cfg.data_capacity = cap;
    cfg.enable_shared_futex = true;
    cfg.enable_uring_futex = has_futex;
    cfg.enable_eventfd_wake = !has_futex;

    auto prod_exp = ShmRing::init(*reg_exp, cfg);
    auto cons_exp = ShmRing::attach(*reg_exp);
    CHECK(prod_exp.has_value() && cons_exp.has_value());
    ShmRing prod = std::move(*prod_exp);
    ShmRing cons = std::move(*cons_exp);

    IpcWakeChannel cons_wake;
    uint32_t wake_slot = 0u;
    uint32_t wake_gen = 0u;
    if (!has_futex) {
        auto w_exp = IpcWakeChannel::create();
        CHECK(w_exp.has_value());
        cons_wake = std::move(*w_exp);
        CHECK(cons.set_wake_fds(cons_wake.write_fd(), cons_wake.read_fd()).has_value());
        const int dup_rfd = ::dup(cons_wake.read_fd());
        CHECK(dup_rfd >= 0);
        (void)::fcntl(dup_rfd, F_SETFD, FD_CLOEXEC);
        auto fd_slot = loop.reactor().register_fd(dup_rfd, false, wake_gen);
        CHECK(fd_slot.has_value());
        wake_slot = *fd_slot;
    }

    // Fill ring completely (2 frames)
    for (uint32_t i = 0u; i < 2u; ++i) {
        auto res = prod.try_reserve(24u, i << 1u);
        CHECK(res.has_value());
        prod.commit(*res);
    }
    CHECK(!prod.is_writable_or_closed(need));

    RingWaitSlot wr_slot{};
    wr_slot.op.reset_for_arm();
    wr_slot.op.complete_fn = &RingWaitSlot::on_complete;
    wr_slot.op.complete_ctx = &wr_slot;

    if (has_futex) {
        auto arm_exp = wr_slot.bridge.arm_writable_wait(loop, prod, need, wr_slot.op);
        CHECK(arm_exp.has_value());
        CHECK(*arm_exp == ShmRingNetBridge::ArmOutcome::armed);
        wr_slot.armed = true;
    } else {
        auto arm_exp = wr_slot.bridge.arm_writable_wait(loop, prod, need, wr_slot.op, &cons_wake);
        CHECK(arm_exp.has_value());
        CHECK(*arm_exp == ShmRingNetBridge::ArmOutcome::armed);
        wr_slot.op.kind = IoOpKind::wait_readable;
        wr_slot.armed = loop.reactor().arm_op(wake_slot, wake_gen, &wr_slot.op);
    }

    std::thread consumer([&cons]() noexcept {
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
        auto fv = cons.try_peek();
        CHECK(fv.has_value());
        cons.consume(*fv);
    });

    for (int iter = 0; iter < 500 && (!prod.is_writable_or_closed(need) || wr_slot.armed); ++iter) {
        CHECK(loop.poll_once(10).has_value());
    }
    consumer.join();

    CHECK(!wr_slot.armed && wr_slot.wakes.load(std::memory_order_acquire) >= 1u);
    CHECK(prod.is_writable_or_closed(need));
    auto res3 = prod.try_reserve(24u, 2u << 1u);
    CHECK(res3.has_value());
    prod.commit(*res3);

    if (!has_futex) {
        cons_wake.drain();
        CHECK(loop.reactor().close_fd(wake_slot, wake_gen).has_value());
    }
    CHECK(loop.shutdown().has_value());
}

struct MockNoFutexReactor {
    UringCapabilities caps{};
    [[nodiscard]] UringCapabilities uring_capabilities() const noexcept { return caps; }
    [[nodiscard]] bool arm_futex_wait(void*) noexcept { return false; }
};

struct MockNoFutexLoop {
    MockNoFutexReactor r{};
    [[nodiscard]] const MockNoFutexReactor& reactor() const noexcept { return r; }
    [[nodiscard]] MockNoFutexReactor& reactor() noexcept { return r; }
};

struct ShardCbCtx {
    ShmShardedNetBridge<8u>* bridge = nullptr;
    std::size_t idx = 0u;
    std::atomic<uint32_t>* wakes = nullptr;

    static void on_complete(IoOpNode* /*op*/, void* ctx) noexcept {
        auto* self = static_cast<ShardCbCtx*>(ctx);
        self->bridge->on_shard_woken(self->idx);
        self->wakes->fetch_add(1u, std::memory_order_release);
    }
};

void test_sharded_net_bridge_8shard() noexcept {
    constexpr std::size_t kShards = 8u;
    constexpr uint32_t kFramesPerShard = 8u;

    NetLoop loop;
    CHECK(loop.init().has_value());
    const bool has_futex = loop.reactor().uring_capabilities().has_futex_wait;

    const uint64_t cap = 4096u;
    const std::size_t req = static_cast<std::size_t>(ShmRing::required_bytes(cap));
    IpcConfig cfg{};
    cfg.data_capacity = cap;
    cfg.enable_shared_futex = true;
    cfg.enable_uring_futex = has_futex;
    cfg.enable_eventfd_wake = !has_futex;

    ShmRegion regs[kShards];
    ShmRing prods[kShards];
    ShmShardedChannel<kShards> cons_ch;
    IpcWakeChannel wakes[kShards];
    uint32_t wake_slots[kShards]{};
    uint32_t wake_gens[kShards]{};

    for (std::size_t i = 0u; i < kShards; ++i) {
        auto r = ShmRegion::create_anonymous(req, "slc_sharded_br");
        CHECK(r.has_value());
        regs[i] = std::move(*r);
        auto p = ShmRing::init(regs[i], cfg);
        auto c = ShmRing::attach(regs[i]);
        CHECK(p.has_value() && c.has_value());
        prods[i] = std::move(*p);
        CHECK(cons_ch.attach_shard(i, std::move(*c)).has_value());

        auto w = IpcWakeChannel::create();
        CHECK(w.has_value());
        wakes[i] = std::move(*w);
        if (!has_futex) {
            CHECK(prods[i].set_wake_fds(wakes[i].write_fd(), wakes[i].read_fd()).has_value());
            const int dup_rfd = ::dup(wakes[i].read_fd());
            CHECK(dup_rfd >= 0);
            (void)::fcntl(dup_rfd, F_SETFD, FD_CLOEXEC);
            auto fd_slot = loop.reactor().register_fd(dup_rfd, false, wake_gens[i]);
            CHECK(fd_slot.has_value());
            wake_slots[i] = *fd_slot;
        }
    }

    // Isolate shards 2 and 5 as dead BEFORE batch-arming: dead shards must be skipped cleanly.
    CHECK(cons_ch.mark_shard_dead(2u, PeerRole::producer).has_value());
    CHECK(cons_ch.mark_shard_dead(5u, PeerRole::producer).has_value());
    const uint64_t expected_dead_mask = (uint64_t{1u} << 2u) | (uint64_t{1u} << 5u);
    const uint64_t expected_live_mask = ((uint64_t{1u} << kShards) - 1u) & ~expected_dead_mask;

    ShmShardedNetBridge<kShards> bridge{};
    IoOpNode ops[kShards]{};
    std::atomic<uint32_t> wake_cnts[kShards]{};
    ShardCbCtx cb_ctxs[kShards]{};

    for (std::size_t i = 0u; i < kShards; ++i) {
        cb_ctxs[i].bridge = &bridge;
        cb_ctxs[i].idx = i;
        cb_ctxs[i].wakes = &wake_cnts[i];
        ops[i].reset_for_arm();
        ops[i].complete_fn = &ShardCbCtx::on_complete;
        ops[i].complete_ctx = &cb_ctxs[i];
    }

    auto arm_all = [&]() noexcept {
        for (std::size_t i = 0u; i < kShards; ++i) {
            if ((bridge.armed_mask() & (uint64_t{1u} << i)) == 0u) {
                ops[i].reset_for_arm();
                ops[i].complete_fn = &ShardCbCtx::on_complete;
                ops[i].complete_ctx = &cb_ctxs[i];
            }
        }
        auto res = bridge.arm_all_readable(loop, cons_ch, ops, has_futex ? nullptr : wakes);
        CHECK(res.has_value());
        CHECK(res->skipped_dead_mask == expected_dead_mask);
        if (!has_futex) {
            for (std::size_t i = 0u; i < kShards; ++i) {
                const uint64_t bit = uint64_t{1u} << i;
                if ((res->armed_mask & bit) != 0u &&
                    ops[i].state.load(std::memory_order_acquire) == static_cast<uint8_t>(IoOpState::idle)) {
                    ops[i].kind = IoOpKind::wait_readable;
                    if (!loop.reactor().arm_op(wake_slots[i], wake_gens[i], &ops[i])) {
                        bridge.on_shard_woken(i);
                    }
                }
            }
        }
        return *res;
    };

    const auto init_arm = arm_all();
    CHECK((init_arm.armed_mask & expected_dead_mask) == 0u);
    CHECK((init_arm.ready_mask | init_arm.armed_mask) == expected_live_mask);

    std::thread producer([&]() noexcept {
        for (uint32_t round = 0u; round < kFramesPerShard; ++round) {
            for (std::size_t i = 0u; i < kShards; ++i) {
                if ((expected_dead_mask & (uint64_t{1u} << i)) != 0u) {
                    continue;
                }
                const uint64_t val = (static_cast<uint64_t>(i) << 32u) | round;
                for (;;) {
                    auto res = prods[i].try_reserve(sizeof(val), 0u);
                    if (res.has_value()) {
                        std::memcpy(res->payload.data(), &val, sizeof(val));
                        prods[i].commit(*res);
                        break;
                    }
                    std::this_thread::yield();
                }
            }
        }
        for (std::size_t i = 0u; i < kShards; ++i) {
            if ((expected_dead_mask & (uint64_t{1u} << i)) == 0u) {
                prods[i].close_producer();
            }
        }
    });

    uint32_t received[kShards]{};
    uint32_t total_received = 0u;
    const uint32_t total_expected = 6u * kFramesPerShard;

    while (total_received < total_expected) {
        CHECK(loop.poll_once(10).has_value());
        for (std::size_t i = 0u; i < kShards; ++i) {
            if ((expected_dead_mask & (uint64_t{1u} << i)) != 0u) {
                continue;
            }
            if (!has_futex && (bridge.armed_mask() & (uint64_t{1u} << i)) == 0u) {
                wakes[i].drain();
            }
            ShmRing* const r = cons_ch.shard(i);
            CHECK(r != nullptr);
            for (;;) {
                auto fv = r->try_peek();
                if (!fv.has_value()) {
                    break;
                }
                uint64_t val = 0u;
                CHECK(fv->payload_len == sizeof(val));
                std::memcpy(&val, fv->payload.data(), sizeof(val));
                const uint64_t expected = (static_cast<uint64_t>(i) << 32u) | received[i];
                CHECK(val == expected);
                r->consume(*fv);
                ++received[i];
                ++total_received;
            }
        }
        if (total_received < total_expected) {
            (void)arm_all();
        }
    }

    producer.join();

    // Drain any remaining armed ops (close_producer woke all live shards).
    for (int iter = 0; iter < 200 && bridge.armed_mask() != 0u; ++iter) {
        CHECK(loop.poll_once(10).has_value());
    }
    CHECK(bridge.armed_mask() == 0u);

    for (std::size_t i = 0u; i < kShards; ++i) {
        if ((expected_dead_mask & (uint64_t{1u} << i)) != 0u) {
            CHECK(received[i] == 0u);
        } else {
            CHECK(received[i] == kFramesPerShard);
        }
        if (!has_futex) {
            CHECK(loop.reactor().close_fd(wake_slots[i], wake_gens[i]).has_value());
        }
    }

    // Explicit IpcWakeChannel fallback verification (even on Linux 6.7+ where real loop has futex_wait).
    {
        MockNoFutexLoop fake_loop{};
        ShmShardedNetBridge<kShards> fb_bridge{};
        IoOpNode fb_ops[kShards]{};
        // Passing nullptr fallback_wakes when has_futex_wait==false must fail with invalid_arg on live empty rings.
        ShmRegion fb_regs[kShards];
        ShmRing fb_prods[kShards];
        ShmShardedChannel<kShards> fb_ch;
        IpcWakeChannel fb_wakes[kShards];
        for (std::size_t i = 0u; i < kShards; ++i) {
            auto r = ShmRegion::create_anonymous(req, "slc_sharded_fb");
            CHECK(r.has_value());
            fb_regs[i] = std::move(*r);
            IpcConfig fcfg{};
            fcfg.data_capacity = cap;
            fcfg.enable_eventfd_wake = true;
            auto p = ShmRing::init(fb_regs[i], fcfg);
            auto c = ShmRing::attach(fb_regs[i]);
            CHECK(p.has_value() && c.has_value());
            fb_prods[i] = std::move(*p);
            CHECK(fb_ch.attach_shard(i, std::move(*c)).has_value());
            auto w = IpcWakeChannel::create();
            CHECK(w.has_value());
            fb_wakes[i] = std::move(*w);
        }
        CHECK(fb_ch.mark_shard_dead(3u, PeerRole::producer).has_value());
        auto bad = fb_bridge.arm_all_readable(fake_loop, fb_ch, fb_ops, nullptr);
        CHECK(!bad.has_value() && bad.error() == Error::invalid_arg);

        auto ok = fb_bridge.arm_all_readable(fake_loop, fb_ch, fb_ops, fb_wakes);
        CHECK(ok.has_value());
        CHECK(ok->mode == ShmRingNetBridge::WakeMode::eventfd_pipe);
        CHECK(ok->skipped_dead_mask == (uint64_t{1u} << 3u));
        CHECK(ok->armed_mask == (((uint64_t{1u} << kShards) - 1u) & ~(uint64_t{1u} << 3u)));
        fb_bridge.disarm_dead_shards(ok->armed_mask);
        CHECK(fb_bridge.armed_mask() == 0u);
    }

    CHECK(loop.shutdown().has_value());
    std::printf(
        "PASS: test_sharded_net_bridge_8shard (6 live + 2 dead shards x %u frames = %u frames, mode=%s + fallback)\n",
        kFramesPerShard,
        total_received,
        has_futex ? "IORING_OP_FUTEX_WAIT" : "eventfd/pipe_fallback");
}
#endif

} // namespace

int main() {
#if !defined(_WIN32)
    test_64_ring_multiplex();
    test_bidirectional_arm_writable_wait();
    test_sharded_net_bridge_8shard();
#else
    // Win32 smoke check for ShmRing::is_writable_or_closed()
    const uint64_t cap = 64u;
    const uint64_t need = sluice::ipc::aligned_frame_total(24u);
    auto reg_exp = sluice::ipc::ShmRegion::create_anonymous(
        static_cast<std::size_t>(sluice::ipc::ShmRing::required_bytes(cap)), "slc_wr_win");
    if (!reg_exp.has_value()) {
        return 1;
    }
    sluice::ipc::IpcConfig cfg{};
    cfg.data_capacity = cap;
    auto prod = sluice::ipc::ShmRing::init(*reg_exp, cfg);
    auto cons = sluice::ipc::ShmRing::attach(*reg_exp);
    if (!prod.has_value() || !cons.has_value() || !prod->is_writable_or_closed(need)) {
        return 2;
    }
    for (int i = 0; i < 2; ++i) {
        auto r = prod->try_reserve(24u, 0u);
        if (!r.has_value()) {
            return 3;
        }
        prod->commit(*r);
    }
    if (prod->is_writable_or_closed(need)) {
        return 4;
    }
    auto fv = cons->try_peek();
    if (!fv.has_value()) {
        return 5;
    }
    cons->consume(*fv);
    if (!prod->is_writable_or_closed(need)) {
        return 6;
    }
    std::printf("PASS: test_ipc_uring_futex_64ring (Win32 is_writable_or_closed verified; POSIX io_uring skipped)\n");
#endif
    return 0;
}
