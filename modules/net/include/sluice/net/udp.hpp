#ifndef SLUICE_NET_UDP_HPP
#define SLUICE_NET_UDP_HPP

#include <sluice/cxx/coro.hpp>
#include <sluice/cxx/expected.hpp>
#include <sluice/cxx/span.hpp>
#include <sluice/net/config.hpp>
#include <sluice/net/io_op.hpp>
#include <sluice/net/reactor.hpp>
#include <sluice/net/net_loop.hpp>

#include <cassert>
#include <coroutine>
#include <cstddef>
#include <cstdint>
#include <type_traits>
#include <utility>

namespace sluice {
namespace net {

class UdpSocket;
class UdpRecvFromAwaiter;
class UdpSendToAwaiter;
class UdpWaitReadableAwaiter;

template <> struct IsNetIoAwaiterImpl<UdpRecvFromAwaiter>     : std::true_type {};
template <> struct IsNetIoAwaiterImpl<UdpSendToAwaiter>       : std::true_type {};
template <> struct IsNetIoAwaiterImpl<UdpWaitReadableAwaiter> : std::true_type {};

class UdpSocket {
public:
    UdpSocket() noexcept = default;
    UdpSocket(const UdpSocket&) = delete;
    UdpSocket& operator=(const UdpSocket&) = delete;

    UdpSocket(UdpSocket&& other) noexcept
        : loop_(other.loop_),
          fd_(other.fd_),
          slot_idx_(other.slot_idx_),
          slot_gen_(other.slot_gen_),
          last_os_err_(other.last_os_err_) {
        other.loop_ = nullptr;
        other.fd_ = kInvalidSocket;
        other.slot_idx_ = kInvalidSlot;
        other.slot_gen_ = 0u;
        other.last_os_err_ = 0;
    }

    UdpSocket& operator=(UdpSocket&& other) noexcept {
        if (this != &other) {
            (void)close();
            loop_ = other.loop_;
            fd_ = other.fd_;
            slot_idx_ = other.slot_idx_;
            slot_gen_ = other.slot_gen_;
            last_os_err_ = other.last_os_err_;
            other.loop_ = nullptr;
            other.fd_ = kInvalidSocket;
            other.slot_idx_ = kInvalidSlot;
            other.slot_gen_ = 0u;
            other.last_os_err_ = 0;
        }
        return *this;
    }

    ~UdpSocket() noexcept {
        (void)close();
    }

    [[nodiscard]] static cxx::Expected<UdpSocket, cxx::Error> bind(
        NetLoop& loop, SocketAddr local, const UdpOptions& opts = {}) noexcept {
        if (!loop.valid() || !local.valid()) {
            return cxx::Error::invalid_arg;
        }
        if (loop.is_fork_poisoned()) {
            return cxx::Error::fork_poisoned;
        }
        const SocketResult sr = SocketApi::create_udp(local.family);
        if (sr.has_error) {
            return sr.err;
        }
        int32_t os_err = 0;
        const cxx::Status bst = SocketApi::bind_udp(sr.fd, local, opts, os_err);
        if (!bst) {
            int32_t cerr = 0;
            (void)SocketApi::close_raw(sr.fd, cerr);
            return bst.error();
        }
        uint32_t gen = 0u;
        auto reg = loop.reactor().register_fd(sr.fd, false, gen, local.family, true);
        if (!reg) {
            int32_t cerr = 0;
            (void)SocketApi::close_raw(sr.fd, cerr);
            return reg.error();
        }
        UdpSocket s{};
        s.loop_ = &loop;
        s.fd_ = sr.fd;
        s.slot_idx_ = *reg;
        s.slot_gen_ = gen;
        return s;
    }

    [[nodiscard]] cxx::Expected<UdpRecvResult, cxx::Error> try_recv_from(
        cxx::Span<std::byte> buf) noexcept {
        if (!valid() || (buf.data() == nullptr && buf.size() > 0u)) {
            return cxx::Error::invalid_arg;
        }
        if (loop_->is_fork_poisoned()) {
            return cxx::Error::fork_poisoned;
        }
        SocketAddr peer{};
        bool trunc = false;
        int32_t os_err = 0;
        auto res = SocketApi::recvfrom_nonblock(fd_, buf.data(), buf.size(), peer, trunc, os_err);
        last_os_err_ = os_err;
        if (!res) {
            return res.error();
        }
        if (*res > 0u) {
            loop_->reactor().record_bytes_read(*res);
        }
        return UdpRecvResult{*res, peer, trunc};
    }

    [[nodiscard]] cxx::Expected<std::size_t, cxx::Error> try_send_to(
        cxx::Span<const std::byte> buf, SocketAddr peer) noexcept {
        if (!valid() || !peer.valid() || (buf.data() == nullptr && buf.size() > 0u)) {
            return cxx::Error::invalid_arg;
        }
        if (loop_->is_fork_poisoned()) {
            return cxx::Error::fork_poisoned;
        }
        int32_t os_err = 0;
        auto res = SocketApi::sendto_nonblock(fd_, buf.data(), buf.size(), peer, os_err);
        last_os_err_ = os_err;
        if (res.has_value() && *res > 0u) {
            loop_->reactor().record_bytes_written(*res);
        }
        return res;
    }

    [[nodiscard]] cxx::Status connect(SocketAddr peer) noexcept {
        if (!valid() || !peer.valid()) {
            return cxx::Error::invalid_arg;
        }
        if (loop_->is_fork_poisoned()) {
            return cxx::Error::fork_poisoned;
        }
        int32_t os_err = 0;
        const cxx::Status st = SocketApi::connect_udp(fd_, peer, os_err);
        last_os_err_ = os_err;
        return st;
    }

    [[nodiscard]] cxx::Expected<std::size_t, cxx::Error> try_recv_batch(
        cxx::Span<UdpBatchPacket> pkts) noexcept {
        if (!valid()) {
            return cxx::Error::invalid_arg;
        }
        if (loop_->is_fork_poisoned()) {
            return cxx::Error::fork_poisoned;
        }
        if (pkts.empty()) {
            return std::size_t{0u};
        }
        int32_t os_err = 0;
        auto res = SocketApi::recvmmsg_nonblock(fd_, pkts.data(), pkts.size(), os_err);
        last_os_err_ = os_err;
        if (res.has_value()) {
            std::size_t total_bytes = 0u;
            for (std::size_t i = 0u; i < *res; ++i) {
                total_bytes += pkts[i].len;
            }
            if (total_bytes > 0u) {
                loop_->reactor().record_bytes_read(total_bytes);
            }
        }
        return res;
    }

    [[nodiscard]] cxx::Expected<std::size_t, cxx::Error> try_send_batch(
        cxx::Span<const UdpBatchPacket> pkts) noexcept {
        if (!valid()) {
            return cxx::Error::invalid_arg;
        }
        if (loop_->is_fork_poisoned()) {
            return cxx::Error::fork_poisoned;
        }
        if (pkts.empty()) {
            return std::size_t{0u};
        }
        int32_t os_err = 0;
        auto res = SocketApi::sendmmsg_nonblock(fd_, pkts.data(), pkts.size(), os_err);
        last_os_err_ = os_err;
        if (res.has_value()) {
            std::size_t total_bytes = 0u;
            for (std::size_t i = 0u; i < *res; ++i) {
                total_bytes += pkts[i].len;
            }
            if (total_bytes > 0u) {
                loop_->reactor().record_bytes_written(total_bytes);
            }
        }
        return res;
    }

    [[nodiscard]] static UdpGsoGroCapabilities gso_gro_capabilities() noexcept {
        return SocketApi::udp_gso_gro_capabilities();
    }

    [[nodiscard]] cxx::Status set_gso_segment_size(uint32_t seg_bytes) noexcept {
        if (!valid()) {
            return cxx::Error::invalid_arg;
        }
        if (loop_->is_fork_poisoned()) {
            return cxx::Error::fork_poisoned;
        }
        int32_t os_err = 0;
        const cxx::Status st = SocketApi::set_udp_gso_segment_size(fd_, seg_bytes, os_err);
        last_os_err_ = os_err;
        return st;
    }

    [[nodiscard]] cxx::Status set_gro_max_coalesced(uint32_t max_bytes) noexcept {
        if (!valid()) {
            return cxx::Error::invalid_arg;
        }
        if (loop_->is_fork_poisoned()) {
            return cxx::Error::fork_poisoned;
        }
        int32_t os_err = 0;
        const cxx::Status st = SocketApi::set_udp_gro_max_coalesced(fd_, max_bytes, os_err);
        last_os_err_ = os_err;
        return st;
    }

    [[nodiscard]] cxx::Expected<std::size_t, cxx::Error> try_send_gso(
        cxx::Span<const std::byte> buf, uint32_t segment_size, SocketAddr peer) noexcept {
        if (!valid() || !peer.valid() || (buf.data() == nullptr && buf.size() > 0u) ||
            segment_size == 0u) {
            return cxx::Error::invalid_arg;
        }
        if (loop_->is_fork_poisoned()) {
            return cxx::Error::fork_poisoned;
        }
        int32_t os_err = 0;
        auto res = SocketApi::send_udp_gso_nonblock(
            fd_, buf.data(), buf.size(), segment_size, peer, os_err);
        last_os_err_ = os_err;
        if (res.has_value() && *res > 0u) {
            loop_->reactor().record_bytes_written(*res);
        }
        return res;
    }

    [[nodiscard]] cxx::Expected<UdpGroRecvResult, cxx::Error> try_recv_gro(
        cxx::Span<std::byte> buf) noexcept {
        if (!valid() || (buf.data() == nullptr && buf.size() > 0u)) {
            return cxx::Error::invalid_arg;
        }
        if (loop_->is_fork_poisoned()) {
            return cxx::Error::fork_poisoned;
        }
        SocketAddr peer{};
        uint32_t seg_size = 0u;
        bool trunc = false;
        int32_t os_err = 0;
        auto res = SocketApi::recv_udp_gro_nonblock(
            fd_, buf.data(), buf.size(), peer, seg_size, trunc, os_err);
        last_os_err_ = os_err;
        if (!res) {
            return res.error();
        }
        if (*res > 0u) {
            loop_->reactor().record_bytes_read(*res);
        }
        return UdpGroRecvResult{*res, seg_size, peer, trunc};
    }

    [[nodiscard]] UdpRecvFromAwaiter async_recv_from(
        cxx::Span<std::byte> buf, cxx::coro::CancelToken cancel = {}) noexcept;

    [[nodiscard]] UdpSendToAwaiter async_send_to(
        cxx::Span<const std::byte> buf, SocketAddr peer, cxx::coro::CancelToken cancel = {}) noexcept;

    [[nodiscard]] UdpWaitReadableAwaiter async_wait_readable(
        cxx::coro::CancelToken cancel = {}) noexcept;

    [[nodiscard]] cxx::Status suspend_read() noexcept {
        if (!valid()) {
            return cxx::Error::invalid_arg;
        }
        return loop_->reactor().suspend_read(slot_idx_, slot_gen_);
    }

    [[nodiscard]] cxx::Status resume_read() noexcept {
        if (!valid()) {
            return cxx::Error::invalid_arg;
        }
        return loop_->reactor().resume_read(slot_idx_, slot_gen_);
    }

    [[nodiscard]] cxx::Expected<SocketAddr, cxx::Error> local_addr() const noexcept {
        if (!valid()) {
            return cxx::Error::invalid_arg;
        }
        if (loop_->is_fork_poisoned()) {
            return cxx::Error::fork_poisoned;
        }
        int32_t os_err = 0;
        return SocketApi::local_endpoint(fd_, os_err);
    }

    [[nodiscard]] cxx::Status set_rcvbuf(int32_t bytes) noexcept {
        if (!valid()) {
            return cxx::Error::invalid_arg;
        }
        if (loop_->is_fork_poisoned()) {
            return cxx::Error::fork_poisoned;
        }
        int32_t os_err = 0;
        const cxx::Status st = SocketApi::set_rcvbuf(fd_, bytes, os_err);
        last_os_err_ = os_err;
        return st;
    }

    [[nodiscard]] cxx::Status set_sndbuf(int32_t bytes) noexcept {
        if (!valid()) {
            return cxx::Error::invalid_arg;
        }
        if (loop_->is_fork_poisoned()) {
            return cxx::Error::fork_poisoned;
        }
        int32_t os_err = 0;
        const cxx::Status st = SocketApi::set_sndbuf(fd_, bytes, os_err);
        last_os_err_ = os_err;
        return st;
    }

    [[nodiscard]] cxx::Status close() noexcept {
        if (loop_ == nullptr || slot_idx_ == kInvalidSlot) {
            return cxx::Status::ok();
        }
        NetLoop* const loop = loop_;
        const uint32_t idx = slot_idx_;
        const uint32_t gen = slot_gen_;
        loop_ = nullptr;
        fd_ = kInvalidSocket;
        slot_idx_ = kInvalidSlot;
        slot_gen_ = 0u;
        return loop->reactor().close_fd(idx, gen);
    }

    [[nodiscard]] bool valid() const noexcept {
        return loop_ != nullptr && is_valid_socket(fd_) && slot_idx_ != kInvalidSlot;
    }

    [[nodiscard]] NativeSocket native_fd() const noexcept { return fd_; }
    [[nodiscard]] uint32_t slot_index() const noexcept { return slot_idx_; }
    [[nodiscard]] uint32_t slot_generation() const noexcept { return slot_gen_; }
    [[nodiscard]] NetLoop* loop() const noexcept { return loop_; }
    [[nodiscard]] int32_t  last_os_error() const noexcept { return last_os_err_; }

private:
    friend class UdpRecvFromAwaiter;
    friend class UdpSendToAwaiter;
    friend class UdpWaitReadableAwaiter;

    void set_last_os_error(int32_t e) noexcept { last_os_err_ = e; }

    NetLoop*     loop_ = nullptr;
    NativeSocket fd_ = kInvalidSocket;
    uint32_t slot_idx_ = kInvalidSlot;
    uint32_t slot_gen_ = 0u;
    int32_t  last_os_err_ = 0;
};

// ============================================================================
// Frame-Embedded UDP Awaiters
// ============================================================================

class [[nodiscard]] UdpRecvFromAwaiter : public cxx::coro::detail::EnvAwareTag {
public:
    using result_type = cxx::Expected<UdpRecvResult, cxx::Error>;

    UdpRecvFromAwaiter(UdpSocket& sock, cxx::Span<std::byte> buf, cxx::coro::CancelToken cancel) noexcept
        : sock_(&sock), loop_(sock.loop()), buf_(buf), cancel_(cancel) {
        op_.kind = IoOpKind::recv_from;
        op_.buf_ptr = buf.data();
        op_.buf_len = buf.size();
        op_.addr_ptr = &peer_;
    }

    UdpRecvFromAwaiter(const UdpRecvFromAwaiter&) = delete;
    UdpRecvFromAwaiter& operator=(const UdpRecvFromAwaiter&) = delete;
    UdpRecvFromAwaiter(UdpRecvFromAwaiter&& other) noexcept
        : sock_(other.sock_),
          loop_(other.loop_),
          buf_(other.buf_),
          cancel_(other.cancel_),
          peer_(other.peer_),
          op_(),
          immediate_res_(other.immediate_res_),
          immediate_err_(other.immediate_err_),
          immediate_done_(other.immediate_done_),
          immediate_ok_(other.immediate_ok_) {
        assert(other.op_.state.load(std::memory_order_relaxed) ==
               static_cast<uint8_t>(IoOpState::idle));
        op_.kind = IoOpKind::recv_from;
        op_.buf_ptr = buf_.data();
        op_.buf_len = buf_.size();
        op_.addr_ptr = &peer_;
        other.sock_ = nullptr;
        other.loop_ = nullptr;
        other.immediate_done_ = false;
        other.immediate_ok_ = false;
    }
    UdpRecvFromAwaiter& operator=(UdpRecvFromAwaiter&&) = delete;
    ~UdpRecvFromAwaiter() noexcept = default;

    void bind_parent_env(const cxx::coro::CoroEnv* env) noexcept {
        if (env != nullptr && !cancel_.valid()) {
            cancel_ = env->cancel;
        }
    }

    void set_cancel_token(cxx::coro::CancelToken tok) noexcept { cancel_ = tok; }
    [[nodiscard]] IoOpNode& op_node() noexcept { return op_; }
    [[nodiscard]] NetLoop*  loop() const noexcept { return sock_ ? sock_->loop() : loop_; }

    [[nodiscard]] bool await_ready() noexcept {
        if (sock_ == nullptr || !sock_->valid()) {
            immediate_err_ = cxx::Error::invalid_arg;
            immediate_done_ = true;
            return true;
        }
        NetLoop* const loop = sock_->loop();
        loop_ = loop;
        if (loop->is_fork_poisoned()) {
            immediate_err_ = cxx::Error::fork_poisoned;
            immediate_done_ = true;
            return true;
        }
        if (cancel_.valid() && cancel_.is_cancelled()) {
            immediate_err_ = cancel_.reason();
            immediate_done_ = true;
            return true;
        }
        FdSlot* const slot = loop->reactor().get_slot(sock_->slot_index(), sock_->slot_generation());
        if (slot == nullptr) {
            immediate_err_ = cxx::Error::invalid_arg;
            immediate_done_ = true;
            return true;
        }
        if (slot->read_op != nullptr) {
            immediate_err_ = cxx::Error::busy;
            immediate_done_ = true;
            return true;
        }
        auto r = sock_->try_recv_from(buf_);
        if (r.has_value()) {
            immediate_res_ = *r;
            immediate_ok_ = true;
            immediate_done_ = true;
            return true;
        }
        if (r.error() != cxx::Error::busy) {
            immediate_err_ = r.error();
            immediate_done_ = true;
            return true;
        }
        return false;
    }

    [[nodiscard]] bool await_suspend(std::coroutine_handle<> h) noexcept {
        NetLoop* const loop = sock_->loop();
        const uint32_t slot_idx = sock_->slot_index();
        const uint32_t slot_gen = sock_->slot_generation();
        loop_ = loop;
        sock_ = nullptr; // Decouple from wrapper lifetime before arming (Issue #72 #2)
        op_.reset_for_arm();
        op_.kind = IoOpKind::recv_from;
        op_.buf_ptr = buf_.data();
        op_.buf_len = buf_.size();
        op_.addr_ptr = &peer_;
        op_.coro = h;
        op_.cancel_token = cancel_;
        return loop->reactor().arm_op(slot_idx, slot_gen, &op_);
    }

    [[nodiscard]] result_type await_resume() noexcept {
        if (immediate_done_) {
            if (immediate_ok_) {
                return immediate_res_;
            }
            return immediate_err_;
        }
        op_.cancel_reg.unregister();
        if (op_.has_error) {
            return op_.result_err;
        }
        return UdpRecvResult{
            op_.result_bytes,
            peer_,
            (op_.result_flags & kIoResultFlagTruncated) != 0u,
        };
    }

private:
    UdpSocket*             sock_ = nullptr;
    NetLoop*               loop_ = nullptr;
    cxx::Span<std::byte>   buf_{};
    cxx::coro::CancelToken cancel_{};
    SocketAddr             peer_{};
    IoOpNode               op_{};
    UdpRecvResult          immediate_res_{};
    cxx::Error             immediate_err_ = cxx::Error::internal;
    bool                   immediate_done_ = false;
    bool                   immediate_ok_ = false;
};

class [[nodiscard]] UdpSendToAwaiter : public cxx::coro::detail::EnvAwareTag {
public:
    using result_type = cxx::Expected<std::size_t, cxx::Error>;

    UdpSendToAwaiter(UdpSocket& sock, cxx::Span<const std::byte> buf,
                     SocketAddr peer, cxx::coro::CancelToken cancel) noexcept
        : sock_(&sock), loop_(sock.loop()), buf_(buf), peer_(peer), cancel_(cancel) {
        op_.kind = IoOpKind::send_to;
        op_.buf_ptr = const_cast<std::byte*>(buf.data());
        op_.buf_len = buf.size();
        op_.addr_ptr = &peer_;
    }

    UdpSendToAwaiter(const UdpSendToAwaiter&) = delete;
    UdpSendToAwaiter& operator=(const UdpSendToAwaiter&) = delete;
    UdpSendToAwaiter(UdpSendToAwaiter&& other) noexcept
        : sock_(other.sock_),
          loop_(other.loop_),
          buf_(other.buf_),
          peer_(other.peer_),
          cancel_(other.cancel_),
          op_(),
          immediate_bytes_(other.immediate_bytes_),
          immediate_err_(other.immediate_err_),
          immediate_done_(other.immediate_done_),
          immediate_ok_(other.immediate_ok_) {
        assert(other.op_.state.load(std::memory_order_relaxed) ==
               static_cast<uint8_t>(IoOpState::idle));
        op_.kind = IoOpKind::send_to;
        op_.buf_ptr = const_cast<std::byte*>(buf_.data());
        op_.buf_len = buf_.size();
        op_.addr_ptr = &peer_;
        other.sock_ = nullptr;
        other.loop_ = nullptr;
        other.immediate_done_ = false;
        other.immediate_ok_ = false;
    }
    UdpSendToAwaiter& operator=(UdpSendToAwaiter&&) = delete;
    ~UdpSendToAwaiter() noexcept = default;

    void bind_parent_env(const cxx::coro::CoroEnv* env) noexcept {
        if (env != nullptr && !cancel_.valid()) {
            cancel_ = env->cancel;
        }
    }

    void set_cancel_token(cxx::coro::CancelToken tok) noexcept { cancel_ = tok; }
    [[nodiscard]] IoOpNode& op_node() noexcept { return op_; }
    [[nodiscard]] NetLoop*  loop() const noexcept { return sock_ ? sock_->loop() : loop_; }

    [[nodiscard]] bool await_ready() noexcept {
        if (sock_ == nullptr || !sock_->valid() || !peer_.valid()) {
            immediate_err_ = cxx::Error::invalid_arg;
            immediate_done_ = true;
            return true;
        }
        NetLoop* const loop = sock_->loop();
        loop_ = loop;
        if (loop->is_fork_poisoned()) {
            immediate_err_ = cxx::Error::fork_poisoned;
            immediate_done_ = true;
            return true;
        }
        if (cancel_.valid() && cancel_.is_cancelled()) {
            immediate_err_ = cancel_.reason();
            immediate_done_ = true;
            return true;
        }
        FdSlot* const slot = loop->reactor().get_slot(sock_->slot_index(), sock_->slot_generation());
        if (slot == nullptr) {
            immediate_err_ = cxx::Error::invalid_arg;
            immediate_done_ = true;
            return true;
        }
        if (slot->write_op != nullptr) {
            immediate_err_ = cxx::Error::busy;
            immediate_done_ = true;
            return true;
        }
        auto r = sock_->try_send_to(buf_, peer_);
        if (r.has_value()) {
            immediate_bytes_ = *r;
            immediate_ok_ = true;
            immediate_done_ = true;
            return true;
        }
        if (r.error() != cxx::Error::busy) {
            immediate_err_ = r.error();
            immediate_done_ = true;
            return true;
        }
        return false;
    }

    [[nodiscard]] bool await_suspend(std::coroutine_handle<> h) noexcept {
        NetLoop* const loop = sock_->loop();
        const uint32_t slot_idx = sock_->slot_index();
        const uint32_t slot_gen = sock_->slot_generation();
        loop_ = loop;
        sock_ = nullptr; // Decouple from wrapper lifetime before arming (Issue #72 #2)
        op_.reset_for_arm();
        op_.kind = IoOpKind::send_to;
        op_.buf_ptr = const_cast<std::byte*>(buf_.data());
        op_.buf_len = buf_.size();
        op_.addr_ptr = &peer_;
        op_.coro = h;
        op_.cancel_token = cancel_;
        return loop->reactor().arm_op(slot_idx, slot_gen, &op_);
    }

    [[nodiscard]] result_type await_resume() noexcept {
        if (immediate_done_) {
            if (immediate_ok_) {
                return immediate_bytes_;
            }
            return immediate_err_;
        }
        op_.cancel_reg.unregister();
        if (op_.has_error) {
            return op_.result_err;
        }
        return op_.result_bytes;
    }

private:
    UdpSocket*                 sock_ = nullptr;
    NetLoop*                   loop_ = nullptr;
    cxx::Span<const std::byte> buf_{};
    SocketAddr                 peer_{};
    cxx::coro::CancelToken     cancel_{};
    IoOpNode                   op_{};
    std::size_t                immediate_bytes_ = 0u;
    cxx::Error                 immediate_err_ = cxx::Error::internal;
    bool                       immediate_done_ = false;
    bool                       immediate_ok_ = false;
};

class [[nodiscard]] UdpWaitReadableAwaiter : public cxx::coro::detail::EnvAwareTag {
public:
    using result_type = cxx::Status;

    UdpWaitReadableAwaiter(UdpSocket& sock, cxx::coro::CancelToken cancel) noexcept
        : sock_(&sock), loop_(sock.loop()), cancel_(cancel) {
        op_.kind = IoOpKind::wait_readable;
    }

    UdpWaitReadableAwaiter(const UdpWaitReadableAwaiter&) = delete;
    UdpWaitReadableAwaiter& operator=(const UdpWaitReadableAwaiter&) = delete;
    UdpWaitReadableAwaiter(UdpWaitReadableAwaiter&& other) noexcept
        : sock_(other.sock_),
          loop_(other.loop_),
          cancel_(other.cancel_),
          op_(),
          immediate_err_(other.immediate_err_),
          immediate_done_(other.immediate_done_) {
        assert(other.op_.state.load(std::memory_order_relaxed) ==
               static_cast<uint8_t>(IoOpState::idle));
        op_.kind = IoOpKind::wait_readable;
        other.sock_ = nullptr;
        other.loop_ = nullptr;
        other.immediate_done_ = false;
    }
    UdpWaitReadableAwaiter& operator=(UdpWaitReadableAwaiter&&) = delete;
    ~UdpWaitReadableAwaiter() noexcept = default;

    void bind_parent_env(const cxx::coro::CoroEnv* env) noexcept {
        if (env != nullptr && !cancel_.valid()) {
            cancel_ = env->cancel;
        }
    }

    void set_cancel_token(cxx::coro::CancelToken tok) noexcept { cancel_ = tok; }
    [[nodiscard]] IoOpNode& op_node() noexcept { return op_; }
    [[nodiscard]] NetLoop*  loop() const noexcept { return sock_ ? sock_->loop() : loop_; }

    [[nodiscard]] bool await_ready() noexcept {
        if (sock_ == nullptr || !sock_->valid()) {
            immediate_err_ = cxx::Error::invalid_arg;
            immediate_done_ = true;
            return true;
        }
        NetLoop* const loop = sock_->loop();
        loop_ = loop;
        if (loop->is_fork_poisoned()) {
            immediate_err_ = cxx::Error::fork_poisoned;
            immediate_done_ = true;
            return true;
        }
        if (cancel_.valid() && cancel_.is_cancelled()) {
            immediate_err_ = cancel_.reason();
            immediate_done_ = true;
            return true;
        }
        FdSlot* const slot = loop->reactor().get_slot(sock_->slot_index(), sock_->slot_generation());
        if (slot == nullptr) {
            immediate_err_ = cxx::Error::invalid_arg;
            immediate_done_ = true;
            return true;
        }
        if (slot->read_op != nullptr) {
            immediate_err_ = cxx::Error::busy;
            immediate_done_ = true;
            return true;
        }
        return false;
    }

    [[nodiscard]] bool await_suspend(std::coroutine_handle<> h) noexcept {
        NetLoop* const loop = sock_->loop();
        const uint32_t slot_idx = sock_->slot_index();
        const uint32_t slot_gen = sock_->slot_generation();
        loop_ = loop;
        sock_ = nullptr;
        op_.reset_for_arm();
        op_.kind = IoOpKind::wait_readable;
        op_.coro = h;
        op_.cancel_token = cancel_;
        return loop->reactor().arm_op(slot_idx, slot_gen, &op_);
    }

    [[nodiscard]] result_type await_resume() noexcept {
        if (immediate_done_) {
            return immediate_err_;
        }
        op_.cancel_reg.unregister();
        if (op_.has_error) {
            return op_.result_err;
        }
        return cxx::Status::ok();
    }

private:
    UdpSocket*             sock_ = nullptr;
    NetLoop*               loop_ = nullptr;
    cxx::coro::CancelToken cancel_{};
    IoOpNode               op_{};
    cxx::Error             immediate_err_ = cxx::Error::internal;
    bool                   immediate_done_ = false;
};

[[nodiscard]] inline UdpRecvFromAwaiter UdpSocket::async_recv_from(
    cxx::Span<std::byte> buf, cxx::coro::CancelToken cancel) noexcept {
    return UdpRecvFromAwaiter(*this, buf, cancel);
}

[[nodiscard]] inline UdpSendToAwaiter UdpSocket::async_send_to(
    cxx::Span<const std::byte> buf, SocketAddr peer, cxx::coro::CancelToken cancel) noexcept {
    return UdpSendToAwaiter(*this, buf, peer, cancel);
}

[[nodiscard]] inline UdpWaitReadableAwaiter UdpSocket::async_wait_readable(
    cxx::coro::CancelToken cancel) noexcept {
    return UdpWaitReadableAwaiter(*this, cancel);
}

} // namespace net
} // namespace sluice

#endif // SLUICE_NET_UDP_HPP
