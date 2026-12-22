#include "test_net_helpers.hpp"

#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <optional>
#include <sys/socket.h>
#include <unistd.h>
#include <vector>

namespace {

using namespace sluice;
using namespace sluice::net;

struct SlotEntry {
    int peer_fd = -1;
    uint32_t slot_idx = kInvalidSlot;
    uint32_t slot_gen = 0u;
    std::byte buf[64]{};
    IoOpNode op{};
    std::optional<cxx::coro::CancelSource> cancel_src{};
    bool completed = false;
};

void on_slot_complete(IoOpNode*, void* ctx) noexcept {
    auto* entry = static_cast<SlotEntry*>(ctx);
    if (entry != nullptr) {
        entry->completed = true;
    }
}

void open_pairs(Reactor& reactor, std::vector<SlotEntry>& entries) noexcept {
    for (auto& e : entries) {
        int sv[2] = {-1, -1};
        NET_TEST_CHECK(::socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0, sv) == 0);
        e.peer_fd = sv[1];
        auto reg = reactor.register_fd(sv[0], false, e.slot_gen);
        NET_TEST_CHECK(reg.has_value());
        e.slot_idx = *reg;
        e.completed = false;
    }
}

void arm_all_reads(Reactor& reactor, std::vector<SlotEntry>& entries, bool with_cancel) noexcept {
    for (auto& e : entries) {
        e.completed = false;
        e.op.reset_for_arm();
        e.op.kind = IoOpKind::read;
        e.op.buf_ptr = e.buf;
        e.op.buf_len = sizeof(e.buf);
        e.op.complete_fn = &on_slot_complete;
        e.op.complete_ctx = &e;
        if (with_cancel) {
            e.cancel_src.emplace();
            e.op.cancel_token = e.cancel_src->token();
        } else {
            e.op.cancel_token = {};
        }
        NET_TEST_CHECK(reactor.arm_op(e.slot_idx, e.slot_gen, &e.op));
    }
    auto w = reactor.wait_and_dispatch(0);
    NET_TEST_CHECK(w.has_value());
}

void close_all_entries(Reactor& reactor, std::vector<SlotEntry>& entries) noexcept {
    for (auto& e : entries) {
        if (e.slot_idx != kInvalidSlot) {
            NET_TEST_CHECK(reactor.close_fd(e.slot_idx, e.slot_gen).has_value());
            e.slot_idx = kInvalidSlot;
        }
    }
    (void)reactor.drain_local_ready_queue();
    for (auto& e : entries) {
        if (e.peer_fd >= 0) {
            (void)::close(e.peer_fd);
            e.peer_fd = -1;
        }
    }
}

void drain_all_ops(Reactor& reactor) noexcept {
    for (int iter = 0; iter < 5000 && reactor.active_ops() > 0u; ++iter) {
        (void)reactor.drain_cancel_queue();
        (void)reactor.drain_local_ready_queue();
        if (reactor.active_ops() == 0u) {
            break;
        }
        auto w = reactor.wait_and_dispatch(2);
        NET_TEST_CHECK(w.has_value());
        (void)reactor.drain_local_ready_queue();
    }
    NET_TEST_CHECK(reactor.active_ops() == 0u);
}

void test_close_burst_high_max_fds() noexcept {
    NetLoopConfig cfg{};
    cfg.max_fds = kMaxAllowedFds;
    Reactor reactor;
    NET_TEST_CHECK(reactor.init(cfg).has_value());

    constexpr std::size_t kBurst = 192u;
    std::vector<SlotEntry> entries(kBurst);
    open_pairs(reactor, entries);
    arm_all_reads(reactor, entries, /*with_cancel=*/false);
    NET_TEST_CHECK(reactor.active_ops() == kBurst);

    for (auto& e : entries) {
        NET_TEST_CHECK(reactor.close_fd(e.slot_idx, e.slot_gen).has_value());
        e.slot_idx = kInvalidSlot;
    }
    (void)reactor.drain_local_ready_queue();

    for (auto& e : entries) {
        NET_TEST_CHECK(e.completed);
        NET_TEST_CHECK(e.op.has_error);
        NET_TEST_CHECK(e.op.result_err == cxx::Error::cancelled);
        (void)::close(e.peer_fd);
        e.peer_fd = -1;
    }
    NET_TEST_CHECK(reactor.active_ops() == 0u);
    NET_TEST_CHECK(reactor.active_fds() == 0u);
    NET_TEST_CHECK(reactor.shutdown().has_value());
}

void test_cancel_storm(uint32_t max_fds, std::size_t burst_ops) noexcept {
    NetLoopConfig cfg{};
    cfg.max_fds = max_fds;
    Reactor reactor;
    NET_TEST_CHECK(reactor.init(cfg).has_value());

    std::vector<SlotEntry> entries(burst_ops);
    open_pairs(reactor, entries);
    arm_all_reads(reactor, entries, /*with_cancel=*/true);
    NET_TEST_CHECK(reactor.active_ops() == burst_ops);

    // Trigger all cancellations simultaneously before draining.
    for (auto& e : entries) {
        (void)e.cancel_src->request_cancel(cxx::Error::cancelled);
    }
    drain_all_ops(reactor);

    for (auto& e : entries) {
        NET_TEST_CHECK(e.completed);
        NET_TEST_CHECK(e.op.has_error);
        NET_TEST_CHECK(e.op.result_err == cxx::Error::cancelled);
    }

    // Re-arm and complete normally on the same slots/IoOpNodes to verify clean req_idx reuse.
    arm_all_reads(reactor, entries, /*with_cancel=*/false);
    const char ping[4] = {'O', 'K', '!', '\0'};
    for (auto& e : entries) {
        NET_TEST_CHECK(::write(e.peer_fd, ping, 4u) == 4);
    }
    drain_all_ops(reactor);
    for (auto& e : entries) {
        NET_TEST_CHECK(e.completed);
        NET_TEST_CHECK(!e.op.has_error);
        NET_TEST_CHECK(e.op.result_bytes == 4u);
        NET_TEST_CHECK(std::memcmp(e.buf, ping, 4u) == 0);
    }

    close_all_entries(reactor, entries);
    NET_TEST_CHECK(reactor.active_ops() == 0u);
    NET_TEST_CHECK(reactor.active_fds() == 0u);
    NET_TEST_CHECK(reactor.shutdown().has_value());
}

void test_suspend_resume_cycles_high_max_fds() noexcept {
    NetLoopConfig cfg{};
    cfg.max_fds = kMaxAllowedFds;
    Reactor reactor;
    NET_TEST_CHECK(reactor.init(cfg).has_value());

    constexpr std::size_t kCount = 64u;
    std::vector<SlotEntry> entries(kCount);
    open_pairs(reactor, entries);

    // Cycle 1: suspend_read -> poll (reap ECANCELED, freeing req) -> resume_read (O(1) re-arm) -> data
    arm_all_reads(reactor, entries, /*with_cancel=*/false);
    for (auto& e : entries) {
        NET_TEST_CHECK(reactor.suspend_read(e.slot_idx, e.slot_gen).has_value());
    }
    for (int i = 0; i < 8; ++i) {
        auto w = reactor.wait_and_dispatch(2);
        NET_TEST_CHECK(w.has_value());
        (void)reactor.drain_local_ready_queue();
    }
    for (auto& e : entries) {
        NET_TEST_CHECK(!e.completed);
        NET_TEST_CHECK(reactor.resume_read(e.slot_idx, e.slot_gen).has_value());
    }
    const char msg1[4] = {'C', 'Y', 'C', '1'};
    for (auto& e : entries) {
        NET_TEST_CHECK(::write(e.peer_fd, msg1, 4u) == 4);
    }
    drain_all_ops(reactor);
    for (auto& e : entries) {
        NET_TEST_CHECK(e.completed);
        NET_TEST_CHECK(!e.op.has_error);
        NET_TEST_CHECK(e.op.result_bytes == 4u);
        NET_TEST_CHECK(std::memcmp(e.buf, msg1, 4u) == 0);
    }

    // Cycle 2: suspend_read -> immediate resume_read (rearm_after_suspend_cancel path) -> data
    arm_all_reads(reactor, entries, /*with_cancel=*/false);
    for (auto& e : entries) {
        NET_TEST_CHECK(reactor.suspend_read(e.slot_idx, e.slot_gen).has_value());
        NET_TEST_CHECK(reactor.resume_read(e.slot_idx, e.slot_gen).has_value());
    }
    const char msg2[4] = {'C', 'Y', 'C', '2'};
    for (auto& e : entries) {
        NET_TEST_CHECK(::write(e.peer_fd, msg2, 4u) == 4);
    }
    drain_all_ops(reactor);
    for (auto& e : entries) {
        NET_TEST_CHECK(e.completed);
        NET_TEST_CHECK(!e.op.has_error);
        NET_TEST_CHECK(e.op.result_bytes == 4u);
        NET_TEST_CHECK(std::memcmp(e.buf, msg2, 4u) == 0);
    }

    // Cycle 3: pre-cancelled token rollback in arm_op, followed by normal arm_op
    for (auto& e : entries) {
        e.completed = false;
        e.op.reset_for_arm();
        e.op.kind = IoOpKind::read;
        e.op.buf_ptr = e.buf;
        e.op.buf_len = sizeof(e.buf);
        e.op.complete_fn = &on_slot_complete;
        e.op.complete_ctx = &e;
        e.cancel_src.emplace();
        (void)e.cancel_src->request_cancel(cxx::Error::deadline_exceeded);
        e.op.cancel_token = e.cancel_src->token();
        NET_TEST_CHECK(!reactor.arm_op(e.slot_idx, e.slot_gen, &e.op));
        NET_TEST_CHECK(e.op.has_error && e.op.result_err == cxx::Error::deadline_exceeded);
    }
    NET_TEST_CHECK(reactor.active_ops() == 0u);

    arm_all_reads(reactor, entries, /*with_cancel=*/false);
    const char msg3[4] = {'C', 'Y', 'C', '3'};
    for (auto& e : entries) {
        NET_TEST_CHECK(::write(e.peer_fd, msg3, 4u) == 4);
    }
    drain_all_ops(reactor);
    for (auto& e : entries) {
        NET_TEST_CHECK(e.completed && !e.op.has_error && e.op.result_bytes == 4u);
        NET_TEST_CHECK(std::memcmp(e.buf, msg3, 4u) == 0);
    }

    close_all_entries(reactor, entries);
    NET_TEST_CHECK(reactor.active_ops() == 0u);
    NET_TEST_CHECK(reactor.active_fds() == 0u);
    NET_TEST_CHECK(reactor.shutdown().has_value());
}

} // namespace

int main() {
    test_close_burst_high_max_fds();
    // High max_fds cancel storm
    test_cancel_storm(kMaxAllowedFds, 192u);
    // Low SQ capacity (256) with 300+ ops under SQ wraparound/pressure
    test_cancel_storm(320u, 300u);
    test_suspend_resume_cycles_high_max_fds();
    std::printf("test_net_uring_high_max_fds: PASS\n");
    return 0;
}
