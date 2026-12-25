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
#endif

} // namespace

int main() {
#if !defined(_WIN32)
    test_64_ring_multiplex();
#else
    std::printf("PASS: test_ipc_uring_futex_64ring (skipped POSIX IpcWakeChannel/futex on Win32)\n");
#endif
    return 0;
}
