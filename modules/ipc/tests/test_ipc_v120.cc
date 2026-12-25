#include <sluice/cxx.hpp>
#include <sluice/ipc.hpp>

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <utility>

#if !defined(_WIN32)
#  include <poll.h>
#  include <signal.h>
#  include <sys/socket.h>
#  include <sys/wait.h>
#  include <unistd.h>
#endif

namespace {

using namespace sluice::cxx;
using namespace sluice::ipc;

void check(bool cond, const char* expr, int line) noexcept {
    if (!cond) {
        std::fprintf(stderr, "test_ipc_v120 FAILED at line %d: %s\n", line, expr);
        std::fflush(stderr);
        std::abort();
    }
}

#define CHECK(expr) check((expr), #expr, __LINE__)

void test_header_line3_layout_and_reset_epoch() noexcept {
    const uint64_t cap = 4096u;
    const std::size_t req = static_cast<std::size_t>(ShmRing::required_bytes(cap));
    auto reg_exp = ShmRegion::create_anonymous(req, "v120_line3");
    CHECK(reg_exp.has_value());

    IpcConfig cfg{};
    cfg.data_capacity = cap;
    cfg.enable_shared_futex = true;
    cfg.enable_peer_liveness = true;
    cfg.enable_eventfd_wake = true;

    auto prod_exp = ShmRing::init(*reg_exp, cfg);
    CHECK(prod_exp.has_value());
    auto cons_exp = ShmRing::attach(*reg_exp);
    CHECK(cons_exp.has_value());

    CHECK(prod_exp->register_peer(PeerRole::producer, 1111u).has_value());
    CHECK(cons_exp->register_peer(PeerRole::consumer, 2222u).has_value());
    CHECK(prod_exp->touch_heartbeat(PeerRole::producer, 100ULL).has_value());
    CHECK(cons_exp->touch_heartbeat(PeerRole::consumer, 200ULL).has_value());

    auto st1 = prod_exp->stats();
    CHECK(st1.has_value());
    CHECK(st1->epoch == 1u);
    CHECK(st1->reset_gen == 0u);
    CHECK(st1->producer_pid == 1111u);
    CHECK(st1->consumer_pid == 2222u);
    CHECK(st1->producer_heartbeat_ns == 100ULL);
    CHECK(st1->consumer_heartbeat_ns == 200ULL);
    CHECK((st1->liveness_flags & kLivenessProducerRegistered) != 0u);
    CHECK((st1->liveness_flags & kLivenessConsumerRegistered) != 0u);

    CHECK(PeerLivenessProbe::is_heartbeat_stale(100ULL, 350ULL, 200ULL));
    CHECK(!PeerLivenessProbe::is_heartbeat_stale(100ULL, 250ULL, 200ULL));
    CHECK(!PeerLivenessProbe::is_heartbeat_stale(0ULL, 999ULL, 10ULL));

    // Mark producer dead -> consumer immediately observes EOF
    CHECK(prod_exp->mark_peer_dead(PeerRole::producer).has_value());
    auto st_dead = cons_exp->stats();
    CHECK(st_dead.has_value());
    CHECK((st_dead->liveness_flags & kLivenessProducerDead) != 0u);
    CHECK(st_dead->producer_closed);
    auto peek_dead = cons_exp->try_peek();
    CHECK(!peek_dead.has_value() && peek_dead.error() == Error::engine_closing);

    // Quiesced reset_epoch() must clear ALL Line 3 metadata + pointers and bump epoch & reset_gen
    CHECK(prod_exp->reset_epoch().has_value());
    auto st2 = prod_exp->stats();
    CHECK(st2.has_value());
    CHECK(st2->epoch == 2u);
    CHECK(st2->reset_gen == 1u);
    CHECK(st2->producer_pid == 0u);
    CHECK(st2->consumer_pid == 0u);
    CHECK(st2->producer_heartbeat_ns == 0u);
    CHECK(st2->consumer_heartbeat_ns == 0u);
    CHECK(st2->liveness_flags == 0u);
    CHECK(!st2->producer_closed);
    CHECK(!st2->consumer_closed);

    // Ring is immediately reusable after reset_epoch()
    auto res = prod_exp->try_reserve(4u, 0u);
    CHECK(res.has_value());
    const uint32_t magic = 0xDEADBEEFu;
    std::memcpy(res->payload.data(), &magic, sizeof(magic));
    prod_exp->commit(*res);
    auto fv = cons_exp->try_peek();
    CHECK(fv.has_value() && fv->payload_len == 4u);
    uint32_t got = 0u;
    std::memcpy(&got, fv->payload.data(), sizeof(got));
    CHECK(got == magic);
    cons_exp->consume(*fv);
}

void test_handshake_validation_and_posix_scm_rights() noexcept {
    // 1. Validation unit tests (cross-platform)
    ShmHandshakeMsg bad{};
    bad.flags = kShmHandshakeFlagReqShm;
    bad.fd_count = 1u;
    bad.req_region_bytes = 4096u;
    CHECK(validate_handshake_msg(bad).has_value());

    // Reject unknown high flag bit [5..31]
    ShmHandshakeMsg bad_flags = bad;
    bad_flags.flags |= (1u << 5);
    CHECK(!validate_handshake_msg(bad_flags).has_value());

    // Reject non-zero reserved
    ShmHandshakeMsg bad_res = bad;
    bad_res.reserved = 1u;
    CHECK(!validate_handshake_msg(bad_res).has_value());

    // Reject mismatched fd_count
    ShmHandshakeMsg bad_cnt = bad;
    bad_cnt.fd_count = 2u;
    CHECK(!validate_handshake_msg(bad_cnt).has_value());

    // Reject zero region size when bit0 set
    ShmHandshakeMsg bad_sz = bad;
    bad_sz.req_region_bytes = 0u;
    CHECK(!validate_handshake_msg(bad_sz).has_value());

#if !defined(_WIN32)
    // 2. Real POSIX AF_UNIX socketpair SCM_RIGHTS roundtrip + independent wake_fd
    int sv[2]{-1, -1};
    CHECK(::socketpair(AF_UNIX, SOCK_STREAM, 0, sv) == 0);

    const std::size_t req_bytes = static_cast<std::size_t>(ShmRing::required_bytes(4096u));
    auto reg_exp = ShmRegion::create_anonymous(req_bytes, "v120_hs");
    CHECK(reg_exp.has_value());
    auto wake_exp = IpcWakeChannel::create();
    CHECK(wake_exp.has_value());

    ShmHandshakeMsg msg{};
    msg.flags = kShmHandshakeFlagReqShm | kShmHandshakeFlagReqWakeFd | kShmHandshakeFlagLiveness;
    msg.fd_count = 2u;
    msg.req_region_bytes = req_bytes;
    msg.sender_pid = PeerLivenessProbe::current_pid();

    int send_fds[kShmHandshakeMaxFds]{-1, -1, -1, -1};
    auto packed = pack_handshake_fds(
        msg, reg_exp->native_fd(), -1, wake_exp->read_fd(), -1, send_fds);
    CHECK(packed.has_value() && *packed == 2u);

    CHECK(send_shm_handshake_fd(sv[0], msg, send_fds, *packed).has_value());

    auto pkt_exp = recv_shm_handshake_fd(sv[1], true);
    CHECK(pkt_exp.has_value());
    CHECK(pkt_exp->msg.sender_pid == msg.sender_pid);
    CHECK(pkt_exp->msg.req_region_bytes == req_bytes);
    CHECK(pkt_exp->fds.req_shm_fd() >= 0);
    CHECK(pkt_exp->fds.req_wake_fd() >= 0);
    CHECK(pkt_exp->fds.resp_shm_fd() == -1);
    CHECK(pkt_exp->fds.resp_wake_fd() == -1);

    // Adopt peer liveness probe from UDS fd
    auto probe_exp = PeerLivenessProbe::from_uds_fd(sv[1], pkt_exp->msg.sender_pid);
    CHECK(probe_exp.has_value());
    auto state = probe_exp->poll_alive();
    CHECK(state.has_value() && *state == PeerState::alive);

    // Verify independent wake_write_fd works even with enable_shared_futex = false!
    IpcConfig cfg{};
    cfg.data_capacity = 4096u;
    cfg.enable_shared_futex = false;
    cfg.enable_eventfd_wake = true;
    auto prod_exp = ShmRing::init(*reg_exp, cfg);
    CHECK(prod_exp.has_value());
    CHECK(prod_exp->set_wake_fds(wake_exp->write_fd(), wake_exp->read_fd()).has_value());

    auto peer_reg = ShmRegion::from_fd(
        pkt_exp->fds.release_req_shm_fd(), static_cast<std::size_t>(pkt_exp->msg.req_region_bytes), true);
    CHECK(peer_reg.has_value());
    auto cons_exp = ShmRing::attach(*peer_reg);
    CHECK(cons_exp.has_value());

    const int peer_wake_rfd = pkt_exp->fds.req_wake_fd();
    struct pollfd pfd{};
    pfd.fd = peer_wake_rfd;
    pfd.events = POLLIN;
    CHECK(::poll(&pfd, 1, 0) == 0); // Initially quiet

    auto res = prod_exp->try_reserve(8u, 0u);
    CHECK(res.has_value());
    const uint64_t val = 0x123456789ABCDEF0ULL;
    std::memcpy(res->payload.data(), &val, sizeof(val));
    prod_exp->commit(*res);

    // Must wake immediately via eventfd/pipe even though shared_futex_ == false!
    CHECK(::poll(&pfd, 1, 100) == 1);
    CHECK((pfd.revents & POLLIN) != 0);
    wake_exp->drain();

    auto fv = cons_exp->try_peek();
    CHECK(fv.has_value() && fv->payload_len == 8u);
    cons_exp->consume(*fv);

    ::close(sv[0]);
    ::close(sv[1]);
#endif
}

void test_peer_liveness_sigkill_fork() noexcept {
#if !defined(_WIN32)
    auto bad_pid = PeerLivenessProbe::from_pid(UINT32_MAX);
    CHECK(!bad_pid.has_value() && bad_pid.error() == Error::invalid_arg);

    int pipe_fds[2]{-1, -1};
    CHECK(::pipe(pipe_fds) == 0);

    const pid_t child = ::fork();
    CHECK(child >= 0);
    if (child == 0) {
        ::close(pipe_fds[1]);
        char b = 0;
        const ssize_t rr = ::read(pipe_fds[0], &b, 1);
        (void)rr;
        ::_exit(0);
    }
    ::close(pipe_fds[0]);

    auto probe_exp = PeerLivenessProbe::from_pid(static_cast<uint32_t>(child));
    CHECK(probe_exp.has_value());
    auto s_alive = probe_exp->poll_alive();
    CHECK(s_alive.has_value() && *s_alive == PeerState::alive);

    // Kill child abruptly with SIGKILL and wait for OS crash probe to detect death
    CHECK(::kill(child, SIGKILL) == 0);
    int status = 0;
    CHECK(::waitpid(child, &status, 0) == child);

    if (probe_exp->native_fd() >= 0) {
        struct pollfd pfd{};
        pfd.fd = probe_exp->native_fd();
        pfd.events = POLLIN;
        CHECK(::poll(&pfd, 1, 1000) == 1);
    }
    auto s_dead = probe_exp->poll_alive();
    CHECK(s_dead.has_value() && *s_dead == PeerState::dead);
    // Repeated poll_alive() stays latched dead (important for macOS EV_ONESHOT)
    auto s_dead2 = probe_exp->poll_alive();
    CHECK(s_dead2.has_value() && *s_dead2 == PeerState::dead);

    ::close(pipe_fds[1]);
#endif
}

static std::atomic<uint64_t> g_anti_hol_expected{0u};
static std::atomic<uint32_t> g_anti_hol_count{0u};

slc_err_t anti_hol_sink(uint64_t ord, void* artifact, void* /*ctx*/) noexcept {
    const uint64_t exp = g_anti_hol_expected.fetch_add(1u, std::memory_order_relaxed);
    if (ord != exp || reinterpret_cast<uintptr_t>(artifact) != static_cast<uintptr_t>(ord + 1u)) {
        return SLC_ERR_INTERNAL;
    }
    g_anti_hol_count.fetch_add(1u, std::memory_order_relaxed);
    return SLC_OK;
}

void test_anti_hol_committer_pump() noexcept {
    EngineConfig ecfg{};
    ecfg.compute_threads = 1u;
    auto eng_exp = Engine::create(ecfg);
    CHECK(eng_exp.has_value());
    Engine eng = std::move(*eng_exp);

    CommitterConfig ccfg{};
    ccfg.total_items = 6u;
    ccfg.max_reorder_window = 4u;
    auto com_exp = OrderedCommitter::create_ex(eng, ccfg, &anti_hol_sink, nullptr, nullptr);
    CHECK(com_exp.has_value());
    OrderedCommitter committer = std::move(*com_exp);

    const std::size_t req = static_cast<std::size_t>(ShmRing::required_bytes(4096u));
    auto reg_exp = ShmRegion::create_anonymous(req, "v120_antihol");
    CHECK(reg_exp.has_value());
    IpcConfig cfg{};
    cfg.data_capacity = 4096u;
    auto ring_exp = ShmRing::init(*reg_exp, cfg);
    CHECK(ring_exp.has_value());

    auto send_ord = [&](uint64_t ord) noexcept {
        auto r = ring_exp->try_reserve(static_cast<uint32_t>(sizeof(IpcEnvelope)), 0u);
        CHECK(r.has_value());
        IpcEnvelope env{};
        env.ordinal = ord;
        env.payload_bytes = 0u;
        std::memcpy(r->payload.data(), &env, sizeof(env));
        ring_exp->commit(*r);
    };

    g_anti_hol_expected.store(0u, std::memory_order_relaxed);
    g_anti_hol_count.store(0u, std::memory_order_relaxed);

    // First send out-of-window future ordinal 5 (window is [0..4)).
    send_ord(5u);

    IpcCommitterPump<16u> pump{};
    auto factory = [](const IpcEnvelope& env, Span<const std::byte>) noexcept
        -> Expected<void*, Error> {
        return reinterpret_cast<void*>(static_cast<uintptr_t>(env.ordinal + 1u));
    };

    auto r1 = pump.pump(*ring_exp, committer, factory);
    CHECK(r1.has_value());
    CHECK(r1->window_full);
    CHECK(pump.pending_count() == 1u);
    CHECK(pump.next_blocked_ordinal() == 5u);

    // Now enqueue earlier missing ordinals 0, 1, 2, 3, 4 BEHIND blocked ordinal 5.
    // v1.1 FIFO pump would deadlock here; v1.2 Anti-HOL pump drains them, sorts ahead of 5,
    // and commits all 0..5 cleanly!
    send_ord(4u);
    send_ord(2u);
    send_ord(0u);
    send_ord(3u);
    send_ord(1u);

    for (uint32_t round = 0u; round < 64u && pump.has_pending(); ++round) {
        auto r2 = pump.pump(*ring_exp, committer, factory);
        CHECK(r2.has_value());
        if (!pump.has_pending()) {
            break;
        }
        (void)ring_exp->wait_readable(1000000ULL);
    }
    CHECK(!pump.has_pending());
    CHECK(committer.wait_all().has_value());
    CHECK(g_anti_hol_count.load(std::memory_order_acquire) == 6u);
    CHECK(g_anti_hol_expected.load(std::memory_order_acquire) == 6u);

    CHECK(committer.close().has_value());
    CHECK(eng.close().has_value());
}

} // namespace

int main() {
    test_header_line3_layout_and_reset_epoch();
    test_handshake_validation_and_posix_scm_rights();
    test_peer_liveness_sigkill_fork();
    test_anti_hol_committer_pump();
    std::printf("PASS: test_ipc_v120 (Line3 + reset_epoch + Handshake + Liveness + Anti-HOL)\n");
    return 0;
}
