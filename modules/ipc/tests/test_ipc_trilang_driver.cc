/*
 * Seam 3 C++ Interop Driver: cross-process zero-copy ShmRing + 48B ShmHandshake
 * server that pairs with Python (sluice.ipc) or Rust (sluice-ipc) echo peers.
 *
 * Usage:
 *   test_ipc_trilang_driver <uds_socket_path> [num_frames]
 */

#include <sluice/ipc.hpp>

#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>

#if !defined(_WIN32)
#  include <sys/socket.h>
#  include <sys/un.h>
#  include <unistd.h>
#endif

namespace {

using namespace sluice::ipc;

#if !defined(_WIN32)
void fail(const char* msg, int line) noexcept {
    std::fprintf(stderr, "test_ipc_trilang_driver FAILED at line %d: %s\n", line, msg);
    std::fflush(stderr);
    std::abort();
}

#define CHECK(expr) do { if (!(expr)) { fail(#expr, __LINE__); } } while (0)
#endif

} // namespace

int main(int argc, char** argv) {
#if defined(_WIN32)
    (void)argc;
    (void)argv;
    std::printf("SKIP: test_ipc_trilang_driver requires POSIX AF_UNIX\n");
    return 0;
#else
    if (argc < 2) {
        std::fprintf(stderr, "Usage: %s <uds_socket_path> [num_frames]\n", argv[0]);
        return 2;
    }
    const char* uds_path = argv[1];
    const uint32_t num_frames = (argc >= 3) ? static_cast<uint32_t>(std::strtoul(argv[2], nullptr, 10)) : 64u;
    CHECK(num_frames >= 1u && num_frames <= 4096u);

    const uint64_t cap = 16384u;
    const std::size_t region_bytes = static_cast<std::size_t>(ShmRing::required_bytes(cap));
    auto req_reg_exp = ShmRegion::create_anonymous(region_bytes, "trilang_req");
    auto resp_reg_exp = ShmRegion::create_anonymous(region_bytes, "trilang_resp");
    CHECK(req_reg_exp.has_value() && resp_reg_exp.has_value());

    IpcConfig cfg{};
    cfg.data_capacity = cap;
    cfg.enable_shared_futex = true;
    cfg.enable_peer_liveness = true;
    cfg.enable_eventfd_wake = true;
    auto req_ring_exp = ShmRing::init(*req_reg_exp, cfg);
    auto resp_ring_exp = ShmRing::init(*resp_reg_exp, cfg);
    CHECK(req_ring_exp.has_value() && resp_ring_exp.has_value());

    auto wake_exp = IpcWakeChannel::create();
    CHECK(wake_exp.has_value());
    CHECK(req_ring_exp->set_wake_fds(wake_exp->write_fd(), wake_exp->read_fd()).has_value());

    const uint32_t self_pid = PeerLivenessProbe::current_pid();
    CHECK(req_ring_exp->register_peer(PeerRole::producer, self_pid).has_value());
    CHECK(resp_ring_exp->register_peer(PeerRole::consumer, self_pid).has_value());

    (void)::unlink(uds_path);
    const int listen_fd = ::socket(AF_UNIX, SOCK_STREAM, 0);
    CHECK(listen_fd >= 0);

    struct sockaddr_un addr{};
    addr.sun_family = AF_UNIX;
    const std::size_t path_len = std::strlen(uds_path);
    CHECK(path_len > 0u && path_len < sizeof(addr.sun_path));
    std::memcpy(addr.sun_path, uds_path, path_len + 1u);

    CHECK(::bind(listen_fd, reinterpret_cast<struct sockaddr*>(&addr), sizeof(addr)) == 0);
    CHECK(::listen(listen_fd, 4) == 0);

    // Signal readiness to orchestrator on stdout
    std::printf("READY %s\n", uds_path);
    std::fflush(stdout);

    int conn_fd = -1;
    do {
        conn_fd = ::accept(listen_fd, nullptr, nullptr);
    } while (conn_fd < 0 && errno == EINTR);
    CHECK(conn_fd >= 0);

    ShmHandshakeMsg hs{};
    hs.flags = kShmHandshakeFlagReqShm |
               kShmHandshakeFlagRespShm |
               kShmHandshakeFlagReqWakeFd |
               kShmHandshakeFlagLiveness;
    hs.fd_count = 3u;
    hs.req_region_bytes = region_bytes;
    hs.resp_region_bytes = region_bytes;
    hs.sender_pid = self_pid;

    int send_fds[kShmHandshakeMaxFds]{-1, -1, -1, -1};
    auto packed = pack_handshake_fds(
        hs, req_reg_exp->native_fd(), resp_reg_exp->native_fd(), wake_exp->read_fd(), -1, send_fds);
    CHECK(packed.has_value() && *packed == 3u);
    CHECK(send_shm_handshake_fd(conn_fd, hs, send_fds, *packed).has_value());

    // Send frames of varying lengths (including wraparound boundaries) and verify echoes.
    for (uint32_t i = 0u; i < num_frames; ++i) {
        const uint32_t len = 16u + ((i * 73u) % 512u);
        const uint32_t uflags = (i << 1u) & 0xFFFEu; // bit 0 reserved for kFrameFlagSkipWrap

        ShmRing::Reservation res{};
        for (;;) {
            auto r = req_ring_exp->try_reserve(len, uflags);
            if (r.has_value()) {
                res = std::move(*r);
                break;
            }
            CHECK(r.error() == sluice::cxx::Error::busy);
            CHECK(req_ring_exp->wait_writable(aligned_frame_total(len), 5000000000ULL).has_value());
        }
        for (uint32_t b = 0u; b < len; ++b) {
            res.payload[b] = static_cast<std::byte>((i + b * 3u) & 0xFFu);
        }
        req_ring_exp->commit(res);

        // Wait for echoed frame on resp_ring
        ShmRing::FrameView fv{};
        for (;;) {
            auto p = resp_ring_exp->try_peek();
            if (p.has_value()) {
                fv = std::move(*p);
                break;
            }
            CHECK(p.error() == sluice::cxx::Error::busy);
            CHECK(resp_ring_exp->wait_readable(5000000000ULL).has_value());
        }
        CHECK(fv.payload_len == len);
        CHECK(fv.user_flags == uflags);
        for (uint32_t b = 0u; b < len; ++b) {
            CHECK(fv.payload[b] == static_cast<std::byte>((i + b * 3u) & 0xFFu));
        }
        resp_ring_exp->consume(fv);
    }

    req_ring_exp->close_producer();
    // Wait for peer to observe EOF and close resp_ring
    for (;;) {
        auto p = resp_ring_exp->try_peek();
        if (!p.has_value() && p.error() == sluice::cxx::Error::engine_closing) {
            break;
        }
        CHECK(!p.has_value() && p.error() == sluice::cxx::Error::busy);
        CHECK(resp_ring_exp->wait_readable(5000000000ULL).has_value());
    }

    ::close(conn_fd);
    ::close(listen_fd);
    (void)::unlink(uds_path);

    std::printf("PASS: test_ipc_trilang_driver (%u bidirectional frames verified)\n", num_frames);
    return 0;
#endif
}
