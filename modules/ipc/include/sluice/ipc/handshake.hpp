#ifndef SLUICE_IPC_HANDSHAKE_HPP
#define SLUICE_IPC_HANDSHAKE_HPP

#include <sluice/ipc/config.hpp>

#include <sluice/cxx/error.hpp>
#include <sluice/cxx/expected.hpp>
#include <sluice/cxx/span.hpp>

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <utility>

namespace sluice {
namespace ipc {

inline constexpr uint64_t kShmHandshakeMagic    = 0x534C434853484D31ULL; // "SLCHSHM1"
inline constexpr uint32_t kShmHandshakeVersion  = 1u;
inline constexpr uint32_t kShmHandshakeMsgBytes = 48u;
inline constexpr std::size_t kShmHandshakeMaxFds = 4u;

inline constexpr uint32_t kShmHandshakeFlagReqShm     = 1u << 0;
inline constexpr uint32_t kShmHandshakeFlagRespShm    = 1u << 1;
inline constexpr uint32_t kShmHandshakeFlagReqWakeFd  = 1u << 2;
inline constexpr uint32_t kShmHandshakeFlagRespWakeFd = 1u << 3;
inline constexpr uint32_t kShmHandshakeFlagLiveness   = 1u << 4;
inline constexpr uint32_t kShmHandshakeKnownFlags =
    kShmHandshakeFlagReqShm |
    kShmHandshakeFlagRespShm |
    kShmHandshakeFlagReqWakeFd |
    kShmHandshakeFlagRespWakeFd |
    kShmHandshakeFlagLiveness;

/**
 * 48-byte cross-language ShmHandshake wire header (Contract 3.2).
 * Shared byte-for-byte across C++ (Sluice::ipc), Python (sluice.ipc), and Rust (sluice-ipc).
 * Canonical SCM_RIGHTS fd order: ascending bit order of flags[0..3]:
 *   [req_shm_fd?, resp_shm_fd?, req_wake_fd?, resp_wake_fd?].
 */
struct ShmHandshakeMsg {
    uint64_t magic             = kShmHandshakeMagic;
    uint32_t version           = kShmHandshakeVersion;
    uint32_t msg_bytes         = kShmHandshakeMsgBytes;
    uint32_t flags             = 0u;
    uint32_t fd_count          = 0u;
    uint64_t req_region_bytes  = 0u;
    uint64_t resp_region_bytes = 0u;
    uint32_t sender_pid        = 0u;
    uint32_t reserved          = 0u;
};

static_assert(sizeof(ShmHandshakeMsg) == kShmHandshakeMsgBytes,
              "ShmHandshakeMsg must be exactly 48 bytes");
static_assert(offsetof(ShmHandshakeMsg, magic) == 0u, "magic offset");
static_assert(offsetof(ShmHandshakeMsg, version) == 8u, "version offset");
static_assert(offsetof(ShmHandshakeMsg, msg_bytes) == 12u, "msg_bytes offset");
static_assert(offsetof(ShmHandshakeMsg, flags) == 16u, "flags offset");
static_assert(offsetof(ShmHandshakeMsg, fd_count) == 20u, "fd_count offset");
static_assert(offsetof(ShmHandshakeMsg, req_region_bytes) == 24u, "req_region_bytes offset");
static_assert(offsetof(ShmHandshakeMsg, resp_region_bytes) == 32u, "resp_region_bytes offset");
static_assert(offsetof(ShmHandshakeMsg, sender_pid) == 40u, "sender_pid offset");
static_assert(offsetof(ShmHandshakeMsg, reserved) == 44u, "reserved offset");

[[nodiscard]] constexpr uint32_t handshake_expected_fd_count(uint32_t flags) noexcept {
    const uint32_t low4 = flags & 0xFu;
    return ((low4 >> 0u) & 1u) +
           ((low4 >> 1u) & 1u) +
           ((low4 >> 2u) & 1u) +
           ((low4 >> 3u) & 1u);
}

/// Strictly validate all invariants of a 48-byte ShmHandshakeMsg.
[[nodiscard]] constexpr cxx::Status validate_handshake_msg(const ShmHandshakeMsg& msg) noexcept {
    if (msg.magic != kShmHandshakeMagic ||
        msg.version != kShmHandshakeVersion ||
        msg.msg_bytes != kShmHandshakeMsgBytes ||
        msg.reserved != 0u) {
        return cxx::Error::invalid_arg;
    }
    if ((msg.flags & ~kShmHandshakeKnownFlags) != 0u) {
        return cxx::Error::invalid_arg;
    }
    const uint32_t expected_fds = handshake_expected_fd_count(msg.flags);
    if (expected_fds < 1u || expected_fds > kShmHandshakeMaxFds ||
        msg.fd_count != expected_fds) {
        return cxx::Error::invalid_arg;
    }
    const bool has_req = (msg.flags & kShmHandshakeFlagReqShm) != 0u;
    const bool has_resp = (msg.flags & kShmHandshakeFlagRespShm) != 0u;
    if (has_req && msg.req_region_bytes == 0u) {
        return cxx::Error::invalid_arg;
    }
    if (!has_req && msg.req_region_bytes != 0u) {
        return cxx::Error::invalid_arg;
    }
    if (has_resp && msg.resp_region_bytes == 0u) {
        return cxx::Error::invalid_arg;
    }
    if (!has_resp && msg.resp_region_bytes != 0u) {
        return cxx::Error::invalid_arg;
    }
    return cxx::Status::ok();
}

/// Encode a validated ShmHandshakeMsg into a 48-byte buffer (zero heap allocation).
[[nodiscard]] inline cxx::Status encode_handshake_msg(
    const ShmHandshakeMsg& msg, cxx::Span<std::byte> dst) noexcept {
    if (dst.size() < kShmHandshakeMsgBytes || dst.data() == nullptr) {
        return cxx::Error::invalid_arg;
    }
    const cxx::Status vst = validate_handshake_msg(msg);
    if (!vst) {
        return vst;
    }
    std::memcpy(dst.data(), &msg, kShmHandshakeMsgBytes);
    return cxx::Status::ok();
}

/// Decode and validate a 48-byte ShmHandshakeMsg from wire bytes.
[[nodiscard]] inline cxx::Expected<ShmHandshakeMsg, cxx::Error> decode_handshake_msg(
    cxx::Span<const std::byte> src) noexcept {
    if (src.size() != kShmHandshakeMsgBytes || src.data() == nullptr) {
        return cxx::Error::invalid_arg;
    }
    ShmHandshakeMsg msg{};
    std::memcpy(&msg, src.data(), kShmHandshakeMsgBytes);
    const cxx::Status vst = validate_handshake_msg(msg);
    if (!vst) {
        return vst.error();
    }
    return msg;
}

/// Move-only RAII container for received handshake descriptors (prevents fd leaks).
class ShmHandshakeFds {
public:
    ShmHandshakeFds() noexcept = default;
    ShmHandshakeFds(const ShmHandshakeFds&) = delete;
    ShmHandshakeFds& operator=(const ShmHandshakeFds&) = delete;

    ShmHandshakeFds(ShmHandshakeFds&& other) noexcept
        : req_shm_fd_(other.req_shm_fd_),
          resp_shm_fd_(other.resp_shm_fd_),
          req_wake_fd_(other.req_wake_fd_),
          resp_wake_fd_(other.resp_wake_fd_) {
        other.req_shm_fd_ = -1;
        other.resp_shm_fd_ = -1;
        other.req_wake_fd_ = -1;
        other.resp_wake_fd_ = -1;
    }

    ShmHandshakeFds& operator=(ShmHandshakeFds&& other) noexcept {
        if (this != &other) {
            close_all();
            req_shm_fd_ = other.req_shm_fd_;
            resp_shm_fd_ = other.resp_shm_fd_;
            req_wake_fd_ = other.req_wake_fd_;
            resp_wake_fd_ = other.resp_wake_fd_;
            other.req_shm_fd_ = -1;
            other.resp_shm_fd_ = -1;
            other.req_wake_fd_ = -1;
            other.resp_wake_fd_ = -1;
        }
        return *this;
    }

    ~ShmHandshakeFds() noexcept {
        close_all();
    }

    [[nodiscard]] int req_shm_fd() const noexcept { return req_shm_fd_; }
    [[nodiscard]] int resp_shm_fd() const noexcept { return resp_shm_fd_; }
    [[nodiscard]] int req_wake_fd() const noexcept { return req_wake_fd_; }
    [[nodiscard]] int resp_wake_fd() const noexcept { return resp_wake_fd_; }

    [[nodiscard]] int release_req_shm_fd() noexcept { return std::exchange(req_shm_fd_, -1); }
    [[nodiscard]] int release_resp_shm_fd() noexcept { return std::exchange(resp_shm_fd_, -1); }
    [[nodiscard]] int release_req_wake_fd() noexcept { return std::exchange(req_wake_fd_, -1); }
    [[nodiscard]] int release_resp_wake_fd() noexcept { return std::exchange(resp_wake_fd_, -1); }

    void set_req_shm_fd(int fd) noexcept { req_shm_fd_ = fd; }
    void set_resp_shm_fd(int fd) noexcept { resp_shm_fd_ = fd; }
    void set_req_wake_fd(int fd) noexcept { req_wake_fd_ = fd; }
    void set_resp_wake_fd(int fd) noexcept { resp_wake_fd_ = fd; }

    SLUICE_IPC_API void close_all() noexcept;

private:
    int req_shm_fd_ = -1;
    int resp_shm_fd_ = -1;
    int req_wake_fd_ = -1;
    int resp_wake_fd_ = -1;
};

struct ShmHandshakePacket {
    ShmHandshakeMsg msg{};
    ShmHandshakeFds fds{};
};

/// Pack optional fds into canonical ascending flag-bit order [req_shm?, resp_shm?, req_wake?, resp_wake?].
/// Returns the number of packed fds (matching msg.fd_count) or Error::invalid_arg.
[[nodiscard]] inline cxx::Expected<std::size_t, cxx::Error> pack_handshake_fds(
    const ShmHandshakeMsg& msg,
    int req_shm_fd,
    int resp_shm_fd,
    int req_wake_fd,
    int resp_wake_fd,
    int (&out_fds)[kShmHandshakeMaxFds]) noexcept {
    const cxx::Status vst = validate_handshake_msg(msg);
    if (!vst) {
        return vst.error();
    }
    std::size_t n = 0u;
    if ((msg.flags & kShmHandshakeFlagReqShm) != 0u) {
        if (req_shm_fd < 0) {
            return cxx::Error::invalid_arg;
        }
        out_fds[n++] = req_shm_fd;
    }
    if ((msg.flags & kShmHandshakeFlagRespShm) != 0u) {
        if (resp_shm_fd < 0) {
            return cxx::Error::invalid_arg;
        }
        out_fds[n++] = resp_shm_fd;
    }
    if ((msg.flags & kShmHandshakeFlagReqWakeFd) != 0u) {
        if (req_wake_fd < 0) {
            return cxx::Error::invalid_arg;
        }
        out_fds[n++] = req_wake_fd;
    }
    if ((msg.flags & kShmHandshakeFlagRespWakeFd) != 0u) {
        if (resp_wake_fd < 0) {
            return cxx::Error::invalid_arg;
        }
        out_fds[n++] = resp_wake_fd;
    }
    if (n != static_cast<std::size_t>(msg.fd_count)) {
        return cxx::Error::invalid_arg;
    }
    return n;
}

/// Unpack a raw canonical fd array into a ShmHandshakeFds container according to msg.flags.
/// Ownership of the fds in `raw_fds[0..fd_count)` transfers to `out` on success.
[[nodiscard]] inline cxx::Status unpack_handshake_fds(
    const ShmHandshakeMsg& msg,
    const int* raw_fds,
    std::size_t fd_count,
    ShmHandshakeFds& out) noexcept {
    const cxx::Status vst = validate_handshake_msg(msg);
    if (!vst) {
        return vst;
    }
    if (raw_fds == nullptr || fd_count != static_cast<std::size_t>(msg.fd_count)) {
        return cxx::Error::invalid_arg;
    }
    for (std::size_t i = 0u; i < fd_count; ++i) {
        if (raw_fds[i] < 0) {
            return cxx::Error::invalid_arg;
        }
    }
    out.close_all();
    std::size_t idx = 0u;
    if ((msg.flags & kShmHandshakeFlagReqShm) != 0u) {
        out.set_req_shm_fd(raw_fds[idx++]);
    }
    if ((msg.flags & kShmHandshakeFlagRespShm) != 0u) {
        out.set_resp_shm_fd(raw_fds[idx++]);
    }
    if ((msg.flags & kShmHandshakeFlagReqWakeFd) != 0u) {
        out.set_req_wake_fd(raw_fds[idx++]);
    }
    if ((msg.flags & kShmHandshakeFlagRespWakeFd) != 0u) {
        out.set_resp_wake_fd(raw_fds[idx++]);
    }
    return cxx::Status::ok();
}

/// Standalone POSIX helper: send a 48-byte ShmHandshakeMsg + SCM_RIGHTS fds over a connected
/// AF_UNIX socket fd without requiring Sluice::net. Returns Error::invalid_arg on Windows.
[[nodiscard]] SLUICE_IPC_API cxx::Status send_shm_handshake_fd(
    int uds_fd,
    const ShmHandshakeMsg& msg,
    const int* fds,
    std::size_t fd_count) noexcept;

/// Standalone POSIX helper: receive a 48-byte ShmHandshakeMsg + SCM_RIGHTS fds over a connected
/// AF_UNIX socket fd without requiring Sluice::net. Enforces FD_CLOEXEC, Fail-Closed MSG_CTRUNC,
/// and optional OS peer-PID cross-check. Returns Error::invalid_arg on Windows.
[[nodiscard]] SLUICE_IPC_API cxx::Expected<ShmHandshakePacket, cxx::Error> recv_shm_handshake_fd(
    int uds_fd, bool verify_peer_pid = true) noexcept;

/// Close a raw POSIX descriptor array on error (no-op on Windows).
SLUICE_IPC_API void close_raw_fds(const int* fds, std::size_t count) noexcept;

/**
 * Header-only zero-link-coupling adapter for any UdsStreamLike (e.g. sluice::net::UdsStream)
 * exposing `try_send_fds(Span<const std::byte>, Span<const int>)`.
 * Sends the 48-byte wire header and canonical fds in a single non-blocking SCM_RIGHTS message.
 */
template <typename UdsStreamLike>
[[nodiscard]] cxx::Status try_send_shm_handshake(
    UdsStreamLike& stream,
    const ShmHandshakeMsg& msg,
    int req_shm_fd,
    int resp_shm_fd = -1,
    int req_wake_fd = -1,
    int resp_wake_fd = -1) noexcept {
    std::byte wire[kShmHandshakeMsgBytes]{};
    const cxx::Status enc_st = encode_handshake_msg(
        msg, cxx::Span<std::byte>(wire, kShmHandshakeMsgBytes));
    if (!enc_st) {
        return enc_st;
    }
    int fds[kShmHandshakeMaxFds]{-1, -1, -1, -1};
    auto packed = pack_handshake_fds(
        msg, req_shm_fd, resp_shm_fd, req_wake_fd, resp_wake_fd, fds);
    if (!packed.has_value()) {
        return packed.error();
    }
    auto sent = stream.try_send_fds(
        cxx::Span<const std::byte>(wire, kShmHandshakeMsgBytes),
        cxx::Span<const int>(fds, *packed));
    if (!sent.has_value()) {
        return sent.error();
    }
    if (*sent != kShmHandshakeMsgBytes) {
        return cxx::Error::busy;
    }
    return cxx::Status::ok();
}

/**
 * Header-only zero-link-coupling adapter for any UdsStreamLike (e.g. sluice::net::UdsStream)
 * exposing `try_recv_fds(Span<std::byte>, Span<int>)` and `peer_credentials()`.
 */
template <typename UdsStreamLike>
[[nodiscard]] cxx::Expected<ShmHandshakePacket, cxx::Error> try_recv_shm_handshake(
    UdsStreamLike& stream, bool verify_peer_pid = true) noexcept {
    std::byte wire[kShmHandshakeMsgBytes]{};
    int raw_fds[kShmHandshakeMaxFds]{-1, -1, -1, -1};
    auto r = stream.try_recv_fds(
        cxx::Span<std::byte>(wire, kShmHandshakeMsgBytes),
        cxx::Span<int>(raw_fds, kShmHandshakeMaxFds));
    if (!r.has_value()) {
        return r.error();
    }
    if (r->fds_truncated) {
        close_raw_fds(raw_fds, r->fds_received);
        return cxx::Error::over_budget;
    }
    if (r->bytes_read != kShmHandshakeMsgBytes) {
        close_raw_fds(raw_fds, r->fds_received);
        return (r->bytes_read == 0u) ? cxx::Error::engine_closing : cxx::Error::invalid_arg;
    }
    auto msg_exp = decode_handshake_msg(
        cxx::Span<const std::byte>(wire, kShmHandshakeMsgBytes));
    if (!msg_exp.has_value()) {
        close_raw_fds(raw_fds, r->fds_received);
        return msg_exp.error();
    }
    if (verify_peer_pid && msg_exp->sender_pid != 0u) {
        auto creds = stream.peer_credentials();
        if (creds.has_value() && creds->pid > 0 &&
            static_cast<uint32_t>(creds->pid) != msg_exp->sender_pid) {
            close_raw_fds(raw_fds, r->fds_received);
            return cxx::Error::invalid_arg;
        }
    }
    ShmHandshakePacket pkt{};
    pkt.msg = *msg_exp;
    const cxx::Status ust = unpack_handshake_fds(pkt.msg, raw_fds, r->fds_received, pkt.fds);
    if (!ust) {
        close_raw_fds(raw_fds, r->fds_received);
        return ust.error();
    }
    return pkt;
}

} // namespace ipc
} // namespace sluice

#endif // SLUICE_IPC_HANDSHAKE_HPP
