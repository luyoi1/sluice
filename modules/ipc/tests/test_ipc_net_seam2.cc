/*
 * Seam 2 Integration Test: modules/net (UdsStream SCM_RIGHTS + NetLoop) x
 * modules/ipc (ShmHandshake + ShmRing + IpcWakeChannel + PeerLivenessProbe).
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
#include <utility>

#if !defined(_WIN32)
#  include <fcntl.h>
#  include <signal.h>
#  include <sys/wait.h>
#  include <unistd.h>
#endif

namespace {

using namespace sluice::cxx;
using namespace sluice::ipc;
using namespace sluice::net;

void check(bool cond, const char* expr, int line) noexcept {
    if (!cond) {
        std::fprintf(stderr, "test_ipc_net_seam2 FAILED at line %d: %s\n", line, expr);
        std::fflush(stderr);
        std::abort();
    }
}

#define CHECK(expr) check((expr), #expr, __LINE__)

#if !defined(_WIN32)
template <typename T>
struct Seam2TaskRunner {
    using HandleT = typename coro::Task<T>::handle_type;
    HandleT handle{};
    coro::detail::SyncWaitSignal sig{};
    bool started = false;

    Seam2TaskRunner() noexcept = default;
    Seam2TaskRunner(const Seam2TaskRunner&) = delete;
    Seam2TaskRunner& operator=(const Seam2TaskRunner&) = delete;
    ~Seam2TaskRunner() noexcept {
        if (handle) {
            handle.destroy();
            handle = {};
        }
    }

    void start(coro::Task<T>&& task) noexcept {
        CHECK(task.valid());
        handle = coro::detail::TaskAccess::release_handle(task);
        sig.done.store(0u, std::memory_order_relaxed);
        sig.notifier_retired.store(0u, std::memory_order_relaxed);
        sig.wake_epoch = nullptr;
        handle.promise().bind_sync_wait(&sig);
        started = true;
        handle.resume();
    }

    [[nodiscard]] bool is_done() const noexcept {
        return started &&
               sig.done.load(std::memory_order_acquire) != 0u &&
               sig.notifier_retired.load(std::memory_order_acquire) != 0u;
    }

    T take_result() noexcept {
        CHECK(is_done());
        return handle.promise().take_result();
    }
};

struct FdWakeLatch {
    std::atomic<bool> fired{false};
    static void on_complete(IoOpNode* /*op*/, void* ctx) noexcept {
        static_cast<FdWakeLatch*>(ctx)->fired.store(true, std::memory_order_release);
    }
};

void test_seam2_uds_handshake_eventfd_and_pidfd_on_netloop() noexcept {
    CHECK(SocketApi::supports_uds_fd_passing());

    NetLoop loop;
    CHECK(loop.init().has_value());

    char sock_path[96]{};
    std::snprintf(sock_path, sizeof(sock_path), "/tmp/slc_seam2_%ld.sock",
                  static_cast<long>(::getpid()));
    (void)::unlink(sock_path);

    auto listener_exp = UdsListener::bind(loop, sock_path);
    CHECK(listener_exp.has_value());
    UdsListener listener = std::move(*listener_exp);

    Seam2TaskRunner<Expected<UdsStream, Error>> acc;
    Seam2TaskRunner<Expected<UdsStream, Error>> cli_r;
    acc.start([](UdsListener& l) noexcept -> coro::ExpectedTask<UdsStream> {
        co_return co_await l.async_accept();
    }(listener));
    cli_r.start([](NetLoop& lp, const char* p) noexcept -> coro::ExpectedTask<UdsStream> {
        co_return co_await UdsStream::async_connect(lp, p);
    }(loop, sock_path));

    while (!acc.is_done() || !cli_r.is_done()) {
        CHECK(loop.poll_once(10).has_value());
    }
    auto srv_r = acc.take_result();
    auto cli_res = cli_r.take_result();
    CHECK(srv_r.has_value() && cli_res.has_value());
    UdsStream srv = std::move(*srv_r);
    UdsStream cli = std::move(*cli_res);

    // 1. Transfer ShmRegion + IpcWakeChannel over real UdsStream via Contract 3 template adapter
    const uint64_t cap = 4096u;
    const std::size_t req_bytes = static_cast<std::size_t>(ShmRing::required_bytes(cap));
    auto reg_exp = ShmRegion::create_anonymous(req_bytes, "seam2_ring");
    CHECK(reg_exp.has_value());
    auto wake_exp = IpcWakeChannel::create();
    CHECK(wake_exp.has_value());

    IpcConfig cfg{};
    cfg.data_capacity = cap;
    cfg.enable_shared_futex = false; // Prove NetLoop wakes purely via eventfd/pipe
    cfg.enable_peer_liveness = true;
    cfg.enable_eventfd_wake = true;
    auto prod_exp = ShmRing::init(*reg_exp, cfg);
    CHECK(prod_exp.has_value());
    CHECK(prod_exp->set_wake_fds(wake_exp->write_fd(), wake_exp->read_fd()).has_value());

    ShmHandshakeMsg hs{};
    hs.flags = kShmHandshakeFlagReqShm | kShmHandshakeFlagReqWakeFd | kShmHandshakeFlagLiveness;
    hs.fd_count = 2u;
    hs.req_region_bytes = req_bytes;
    hs.sender_pid = PeerLivenessProbe::current_pid();

    CHECK(try_send_shm_handshake(cli, hs, reg_exp->native_fd(), -1, wake_exp->read_fd(), -1).has_value());

    auto pkt_exp = try_recv_shm_handshake(srv, true);
    CHECK(pkt_exp.has_value());
    CHECK(pkt_exp->msg.sender_pid == hs.sender_pid);
    CHECK(pkt_exp->fds.req_shm_fd() >= 0);
    CHECK(pkt_exp->fds.req_wake_fd() >= 0);

    auto peer_reg = ShmRegion::from_fd(
        pkt_exp->fds.release_req_shm_fd(),
        static_cast<std::size_t>(pkt_exp->msg.req_region_bytes),
        true);
    CHECK(peer_reg.has_value());
    auto cons_exp = ShmRing::attach(*peer_reg);
    CHECK(cons_exp.has_value());

    // 2. Register received wake_fd on NetLoop::reactor() via IoOpKind::wait_readable
    const int wake_dup = pkt_exp->fds.release_req_wake_fd();
    uint32_t wake_gen = 0u;
    auto wake_slot_exp = loop.reactor().register_fd(wake_dup, false, wake_gen);
    CHECK(wake_slot_exp.has_value());

    FdWakeLatch wake_latch{};
    IoOpNode wake_op{};
    wake_op.kind = IoOpKind::wait_readable;
    wake_op.complete_fn = &FdWakeLatch::on_complete;
    wake_op.complete_ctx = &wake_latch;
    const bool armed_wake = loop.reactor().arm_op(*wake_slot_exp, wake_gen, &wake_op);
    if (!armed_wake) {
        wake_latch.fired.store(true, std::memory_order_release);
    }

    // Commit a frame on ShmRing -> must wake NetLoop via eventfd/pipe!
    const char payload[] = "seam2-net-ipc-zero-copy";
    auto res_exp = prod_exp->try_reserve(static_cast<uint32_t>(sizeof(payload) - 1u), 0x42u);
    CHECK(res_exp.has_value());
    std::memcpy(res_exp->payload.data(), payload, sizeof(payload) - 1u);
    prod_exp->commit(*res_exp);

    for (int i = 0; i < 50 && !wake_latch.fired.load(std::memory_order_acquire); ++i) {
        CHECK(loop.poll_once(10).has_value());
    }
    CHECK(wake_latch.fired.load(std::memory_order_acquire));
    wake_exp->drain();

    auto fv_exp = cons_exp->try_peek();
    CHECK(fv_exp.has_value());
    CHECK(fv_exp->payload_len == sizeof(payload) - 1u);
    CHECK(fv_exp->user_flags == 0x42u);
    CHECK(std::memcmp(fv_exp->payload.data(), payload, sizeof(payload) - 1u) == 0);
    cons_exp->consume(*fv_exp);

    CHECK(loop.reactor().close_fd(*wake_slot_exp, wake_gen).has_value());

    // 3. Fork a child, register PeerLivenessProbe pidfd on NetLoop, SIGKILL child -> NetLoop wakes!
    int pfd[2]{-1, -1};
    CHECK(::pipe(pfd) == 0);
    const pid_t child = ::fork();
    CHECK(child >= 0);
    if (child == 0) {
        ::close(pfd[1]);
        char ch = 0;
        const ssize_t rr = ::read(pfd[0], &ch, 1);
        (void)rr;
        ::_exit(0);
    }
    ::close(pfd[0]);

    auto probe_exp = PeerLivenessProbe::from_pid(static_cast<uint32_t>(child));
    CHECK(probe_exp.has_value());
    if (probe_exp->native_fd() >= 0) {
        const int dup_pfd = ::dup(probe_exp->native_fd());
        CHECK(dup_pfd >= 0);
        (void)::fcntl(dup_pfd, F_SETFD, FD_CLOEXEC);

        uint32_t p_gen = 0u;
        auto p_slot_exp = loop.reactor().register_fd(dup_pfd, false, p_gen);
        CHECK(p_slot_exp.has_value());

        FdWakeLatch pid_latch{};
        IoOpNode pid_op{};
        pid_op.kind = IoOpKind::wait_readable;
        pid_op.complete_fn = &FdWakeLatch::on_complete;
        pid_op.complete_ctx = &pid_latch;
        const bool armed_pid = loop.reactor().arm_op(*p_slot_exp, p_gen, &pid_op);
        if (!armed_pid) {
            pid_latch.fired.store(true, std::memory_order_release);
        }

        CHECK(::kill(child, SIGKILL) == 0);
        int wstatus = 0;
        CHECK(::waitpid(child, &wstatus, 0) == child);

        for (int i = 0; i < 50 && !pid_latch.fired.load(std::memory_order_acquire); ++i) {
            CHECK(loop.poll_once(10).has_value());
        }
        CHECK(pid_latch.fired.load(std::memory_order_acquire));
        auto st = probe_exp->poll_alive();
        CHECK(st.has_value() && *st == PeerState::dead);
        CHECK(loop.reactor().close_fd(*p_slot_exp, p_gen).has_value());
    } else {
        CHECK(::kill(child, SIGKILL) == 0);
        int wstatus = 0;
        CHECK(::waitpid(child, &wstatus, 0) == child);
    }
    ::close(pfd[1]);

    CHECK(srv.close().has_value());
    CHECK(cli.close().has_value());
    CHECK(listener.close().has_value());
    (void)::unlink(sock_path);
    CHECK(loop.shutdown().has_value());
}
#endif

} // namespace

int main() {
#if !defined(_WIN32)
    test_seam2_uds_handshake_eventfd_and_pidfd_on_netloop();
    std::printf("PASS: test_ipc_net_seam2 (UdsStream SCM_RIGHTS + ShmHandshake + eventfd + pidfd on NetLoop)\n");
#else
    std::printf("PASS: test_ipc_net_seam2 (skipped POSIX SCM_RIGHTS on Win32)\n");
#endif
    return 0;
}
