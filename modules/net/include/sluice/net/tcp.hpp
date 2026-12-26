#ifndef SLUICE_NET_TCP_HPP
#define SLUICE_NET_TCP_HPP

#include <sluice/cxx/coro.hpp>
#include <sluice/cxx/expected.hpp>
#include <sluice/cxx/span.hpp>
#include <sluice/net/config.hpp>
#include <sluice/net/io_op.hpp>
#include <sluice/net/reactor.hpp>
#include <sluice/net/net_loop.hpp>
#include <sluice/net/stream_socket.hpp>

#include <cassert>
#include <coroutine>
#include <cstddef>
#include <cstdint>
#include <type_traits>
#include <utility>

namespace sluice {
namespace net {

class TcpListener;
class TcpStream;

class AcceptAwaiter;
class ConnectAwaiter;

template <> struct IsNetIoAwaiterImpl<AcceptAwaiter>  : std::true_type {};
template <> struct IsNetIoAwaiterImpl<ConnectAwaiter> : std::true_type {};

class TcpStream : public StreamSocket {
public:
    TcpStream() noexcept = default;
    TcpStream(const TcpStream&) = delete;
    TcpStream& operator=(const TcpStream&) = delete;
    TcpStream(TcpStream&& other) noexcept = default;
    TcpStream& operator=(TcpStream&& other) noexcept = default;
    ~TcpStream() noexcept = default;

    [[nodiscard]] static ConnectAwaiter async_connect(
        NetLoop& loop, Endpoint peer, cxx::coro::CancelToken cancel = {}) noexcept;

    [[nodiscard]] cxx::Status set_nodelay(bool enable) noexcept {
        if (!valid()) {
            return cxx::Error::invalid_arg;
        }
        if (loop_->is_fork_poisoned()) {
            return cxx::Error::fork_poisoned;
        }
        int32_t os_err = 0;
        const cxx::Status st = SocketApi::set_nodelay(fd_, enable, os_err);
        last_os_err_ = os_err;
        return st;
    }

    [[nodiscard]] cxx::Status set_keepalive(const TcpKeepaliveConfig& cfg) noexcept {
        if (!valid()) {
            return cxx::Error::invalid_arg;
        }
        if (loop_->is_fork_poisoned()) {
            return cxx::Error::fork_poisoned;
        }
        int32_t os_err = 0;
        const cxx::Status st = SocketApi::set_keepalive(fd_, cfg, os_err);
        last_os_err_ = os_err;
        return st;
    }

    [[nodiscard]] cxx::Expected<bool, cxx::Error> probe_peer_closed() const noexcept {
        if (!valid()) {
            return cxx::Error::invalid_arg;
        }
        if (loop_->is_fork_poisoned()) {
            return cxx::Error::fork_poisoned;
        }
        int32_t os_err = 0;
        return SocketApi::probe_peer_closed(fd_, os_err);
    }

    [[nodiscard]] cxx::Expected<Endpoint, cxx::Error> local_endpoint() const noexcept {
        if (!valid()) {
            return cxx::Error::invalid_arg;
        }
        if (loop_->is_fork_poisoned()) {
            return cxx::Error::fork_poisoned;
        }
        int32_t os_err = 0;
        return SocketApi::local_endpoint(fd_, os_err);
    }

    [[nodiscard]] cxx::Expected<Endpoint, cxx::Error> peer_endpoint() const noexcept {
        if (!valid()) {
            return cxx::Error::invalid_arg;
        }
        if (loop_->is_fork_poisoned()) {
            return cxx::Error::fork_poisoned;
        }
        int32_t os_err = 0;
        return SocketApi::peer_endpoint(fd_, os_err);
    }

    static TcpStream adopt_registered(NetLoop& loop, NativeSocket fd,
                                      uint32_t slot_idx, uint32_t slot_gen) noexcept {
        TcpStream s{};
        s.adopt_fields(loop, fd, slot_idx, slot_gen);
        return s;
    }

private:
    friend class AcceptAwaiter;
    friend class ConnectAwaiter;
};

class TcpListener {
public:
    TcpListener() noexcept = default;
    TcpListener(const TcpListener&) = delete;
    TcpListener& operator=(const TcpListener&) = delete;

    TcpListener(TcpListener&& other) noexcept
        : loop_(other.loop_),
          fd_(other.fd_),
          slot_idx_(other.slot_idx_),
          slot_gen_(other.slot_gen_),
          addr_family_(other.addr_family_),
          tcp_nodelay_(other.tcp_nodelay_),
          last_os_err_(other.last_os_err_) {
        other.loop_ = nullptr;
        other.fd_ = kInvalidSocket;
        other.slot_idx_ = kInvalidSlot;
        other.slot_gen_ = 0u;
        other.addr_family_ = 0u;
        other.last_os_err_ = 0;
    }

    TcpListener& operator=(TcpListener&& other) noexcept {
        if (this != &other) {
            (void)close();
            loop_ = other.loop_;
            fd_ = other.fd_;
            slot_idx_ = other.slot_idx_;
            slot_gen_ = other.slot_gen_;
            addr_family_ = other.addr_family_;
            tcp_nodelay_ = other.tcp_nodelay_;
            last_os_err_ = other.last_os_err_;
            other.loop_ = nullptr;
            other.fd_ = kInvalidSocket;
            other.slot_idx_ = kInvalidSlot;
            other.slot_gen_ = 0u;
            other.addr_family_ = 0u;
            other.last_os_err_ = 0;
        }
        return *this;
    }

    ~TcpListener() noexcept {
        (void)close();
    }

    [[nodiscard]] static cxx::Expected<TcpListener, cxx::Error> bind(
        NetLoop& loop, Endpoint addr, const ListenOptions& opts = {}) noexcept {
        if (!loop.valid()) {
            return cxx::Error::invalid_arg;
        }
        if (loop.is_fork_poisoned()) {
            return cxx::Error::fork_poisoned;
        }
        if (!addr.valid()) {
            return cxx::Error::invalid_arg;
        }
        const SocketResult sr = SocketApi::create_tcp(addr.family);
        if (sr.has_error) {
            return sr.err;
        }
        int32_t os_err = 0;
        const cxx::Status bst = SocketApi::bind_and_listen(sr.fd, addr, opts, os_err);
        if (!bst) {
            int32_t close_err = 0;
            (void)SocketApi::close_raw(sr.fd, close_err);
            return bst.error();
        }
        uint32_t gen = 0u;
        auto reg = loop.reactor().register_fd(sr.fd, true, gen, addr.family, false);
        if (!reg) {
            int32_t close_err = 0;
            (void)SocketApi::close_raw(sr.fd, close_err);
            return reg.error();
        }
        if (opts.iocp_accept_depth > 1u) {
            const cxx::Status dst = loop.reactor().configure_accept_depth(*reg, gen, opts.iocp_accept_depth);
            if (!dst) {
                (void)loop.reactor().close_fd(*reg, gen);
                return dst.error();
            }
        }
        TcpListener l{};
        l.loop_ = &loop;
        l.fd_ = sr.fd;
        l.slot_idx_ = *reg;
        l.slot_gen_ = gen;
        l.addr_family_ = addr.family;
        l.tcp_nodelay_ = opts.tcp_nodelay;
        return l;
    }

    [[nodiscard]] AcceptAwaiter async_accept(cxx::coro::CancelToken cancel = {}) noexcept;

    [[nodiscard]] cxx::Expected<Endpoint, cxx::Error> local_endpoint() const noexcept {
        if (!valid()) {
            return cxx::Error::invalid_arg;
        }
        if (loop_->is_fork_poisoned()) {
            return cxx::Error::fork_poisoned;
        }
        int32_t os_err = 0;
        return SocketApi::local_endpoint(fd_, os_err);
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
        addr_family_ = 0u;
        return loop->reactor().close_fd(idx, gen);
    }

    [[nodiscard]] bool valid() const noexcept {
        return loop_ != nullptr && is_valid_socket(fd_) && slot_idx_ != kInvalidSlot;
    }

    [[nodiscard]] NativeSocket native_fd() const noexcept { return fd_; }
    [[nodiscard]] uint32_t slot_index() const noexcept { return slot_idx_; }
    [[nodiscard]] uint32_t slot_generation() const noexcept { return slot_gen_; }
    [[nodiscard]] uint8_t  addr_family() const noexcept { return addr_family_; }
    [[nodiscard]] bool     tcp_nodelay() const noexcept { return tcp_nodelay_; }
    [[nodiscard]] NetLoop* loop() const noexcept { return loop_; }
    [[nodiscard]] int32_t  last_os_error() const noexcept { return last_os_err_; }

private:
    friend class AcceptAwaiter;
    void set_last_os_error(int32_t e) noexcept { last_os_err_ = e; }

    NetLoop*     loop_ = nullptr;
    NativeSocket fd_ = kInvalidSocket;
    uint32_t     slot_idx_ = kInvalidSlot;
    uint32_t     slot_gen_ = 0u;
    uint8_t      addr_family_ = 0u;
    bool         tcp_nodelay_ = true;
    int32_t      last_os_err_ = 0;
};

// ============================================================================
// Frame-Embedded TCP Accept / Connect Awaiters
// ============================================================================

class [[nodiscard]] AcceptAwaiter : public cxx::coro::detail::EnvAwareTag {
public:
    using result_type = cxx::Expected<TcpStream, cxx::Error>;

    AcceptAwaiter(TcpListener& listener, cxx::coro::CancelToken cancel) noexcept
        : listener_(&listener),
          loop_(listener.loop()),
          addr_family_(listener.addr_family()),
          cancel_(cancel) {
        op_.kind = IoOpKind::accept;
        op_.flags = listener.tcp_nodelay() ? 1u : 0u;
        op_.buf_ptr = &peer_ep_;
    }

    AcceptAwaiter(const AcceptAwaiter&) = delete;
    AcceptAwaiter& operator=(const AcceptAwaiter&) = delete;
    AcceptAwaiter(AcceptAwaiter&& other) noexcept
        : listener_(other.listener_),
          loop_(other.loop_),
          addr_family_(other.addr_family_),
          cancel_(other.cancel_),
          peer_ep_(other.peer_ep_),
          op_(),
          immediate_stream_(std::move(other.immediate_stream_)),
          immediate_err_(other.immediate_err_),
          immediate_done_(other.immediate_done_),
          immediate_ok_(other.immediate_ok_) {
        assert(other.op_.state.load(std::memory_order_relaxed) ==
               static_cast<uint8_t>(IoOpState::idle));
        op_.kind = IoOpKind::accept;
        op_.flags = other.op_.flags;
        op_.buf_ptr = &peer_ep_;
        other.listener_ = nullptr;
        other.loop_ = nullptr;
        other.addr_family_ = 0u;
        other.immediate_done_ = false;
        other.immediate_ok_ = false;
    }
    AcceptAwaiter& operator=(AcceptAwaiter&&) = delete;
    ~AcceptAwaiter() noexcept = default;

    void bind_parent_env(const cxx::coro::CoroEnv* env) noexcept {
        if (env != nullptr && !cancel_.valid()) {
            cancel_ = env->cancel;
        }
    }

    void set_cancel_token(cxx::coro::CancelToken tok) noexcept { cancel_ = tok; }
    [[nodiscard]] IoOpNode& op_node() noexcept { return op_; }
    [[nodiscard]] NetLoop*  loop() const noexcept { return listener_ ? listener_->loop() : loop_; }

    [[nodiscard]] bool await_ready() noexcept {
        if (listener_ == nullptr || !listener_->valid()) {
            immediate_err_ = cxx::Error::invalid_arg;
            immediate_done_ = true;
            return true;
        }
        NetLoop* const loop = listener_->loop();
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
        FdSlot* const slot = loop->reactor().get_slot(listener_->slot_index(), listener_->slot_generation());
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
#if defined(__linux__)
        if ((slot->reserved[1] != 0u || slot->reserved[2] != 0u) &&
            loop->reactor().has_buffered_multishot(listener_->slot_index(), listener_->slot_generation())) {
            return false;
        }
#endif
        const SocketResult sr = SocketApi::accept_nonblock(
            listener_->native_fd(), &peer_ep_, listener_->tcp_nodelay());
        listener_->set_last_os_error(sr.os_err);
        if (!sr.has_error) {
            uint32_t gen = 0u;
            auto reg = loop->reactor().register_fd(sr.fd, false, gen, listener_->addr_family(), false);
            if (!reg) {
                int32_t cerr = 0;
                (void)SocketApi::close_raw(sr.fd, cerr);
                immediate_err_ = reg.error();
            } else {
                immediate_stream_ = TcpStream::adopt_registered(*loop, sr.fd, *reg, gen);
                immediate_ok_ = true;
            }
            immediate_done_ = true;
            return true;
        }
        if (sr.err != cxx::Error::busy) {
            immediate_err_ = sr.err;
            immediate_done_ = true;
            return true;
        }
        return false;
    }

    [[nodiscard]] bool await_suspend(std::coroutine_handle<> h) noexcept {
        NetLoop* const loop = listener_->loop();
        const uint32_t slot_idx = listener_->slot_index();
        const uint32_t slot_gen = listener_->slot_generation();
        const uint16_t nodelay_flag = listener_->tcp_nodelay() ? 1u : 0u;
        addr_family_ = listener_->addr_family();
        loop_ = loop;
        listener_ = nullptr; // Decouple from wrapper lifetime before arming (Issue #72 #2)
        op_.reset_for_arm();
        op_.kind = IoOpKind::accept;
        op_.flags = nodelay_flag;
        op_.buf_ptr = &peer_ep_;
        op_.coro = h;
        op_.cancel_token = cancel_;
        return loop->reactor().arm_op(slot_idx, slot_gen, &op_);
    }

    [[nodiscard]] result_type await_resume() noexcept {
        if (immediate_done_) {
            if (immediate_ok_) {
                return std::move(immediate_stream_);
            }
            return immediate_err_;
        }
        op_.cancel_reg.unregister();
        if (op_.has_error || !is_valid_socket(op_.accepted_fd)) {
            return op_.has_error ? op_.result_err : cxx::Error::internal;
        }
        const NativeSocket cfd = op_.accepted_fd;
        op_.accepted_fd = kInvalidSocket;
        NetLoop* const loop = loop_;
        if (loop == nullptr || !loop->valid()) {
            int32_t cerr = 0;
            (void)SocketApi::close_raw(cfd, cerr);
            return cxx::Error::cancelled;
        }
        if (loop->is_fork_poisoned()) {
            return cxx::Error::fork_poisoned;
        }
        uint32_t gen = 0u;
        auto reg = loop->reactor().register_fd(cfd, false, gen, addr_family_, false);
        if (!reg) {
            int32_t cerr = 0;
            (void)SocketApi::close_raw(cfd, cerr);
            return reg.error();
        }
        return TcpStream::adopt_registered(*loop, cfd, *reg, gen);
    }

private:
    TcpListener*           listener_ = nullptr;
    NetLoop*               loop_ = nullptr;
    uint8_t                addr_family_ = 0u;
    cxx::coro::CancelToken cancel_{};
    Endpoint               peer_ep_{};
    IoOpNode               op_{};
    TcpStream              immediate_stream_{};
    cxx::Error             immediate_err_ = cxx::Error::internal;
    bool                   immediate_done_ = false;
    bool                   immediate_ok_ = false;
};

class [[nodiscard]] ConnectAwaiter : public cxx::coro::detail::EnvAwareTag {
public:
    using result_type = cxx::Expected<TcpStream, cxx::Error>;

    ConnectAwaiter(NetLoop& loop, Endpoint peer, cxx::coro::CancelToken cancel) noexcept
        : loop_(&loop), peer_(peer), cancel_(cancel) {
        op_.kind = IoOpKind::connect;
        op_.addr_ptr = &peer_;
    }

    ConnectAwaiter(const ConnectAwaiter&) = delete;
    ConnectAwaiter& operator=(const ConnectAwaiter&) = delete;
    ConnectAwaiter(ConnectAwaiter&& other) noexcept
        : loop_(other.loop_),
          peer_(other.peer_),
          cancel_(other.cancel_),
          op_(),
          pending_fd_(other.pending_fd_),
          pending_slot_(other.pending_slot_),
          pending_gen_(other.pending_gen_),
          immediate_stream_(std::move(other.immediate_stream_)),
          immediate_err_(other.immediate_err_),
          immediate_done_(other.immediate_done_),
          immediate_ok_(other.immediate_ok_) {
        assert(other.op_.state.load(std::memory_order_relaxed) ==
               static_cast<uint8_t>(IoOpState::idle));
        op_.kind = IoOpKind::connect;
        op_.addr_ptr = &peer_;
        other.loop_ = nullptr;
        other.pending_fd_ = kInvalidSocket;
        other.pending_slot_ = kInvalidSlot;
        other.pending_gen_ = 0u;
        other.immediate_done_ = false;
        other.immediate_ok_ = false;
    }
    ConnectAwaiter& operator=(ConnectAwaiter&&) = delete;

    ~ConnectAwaiter() noexcept {
        if (pending_slot_ != kInvalidSlot && loop_ != nullptr) {
            (void)loop_->reactor().close_fd(pending_slot_, pending_gen_);
            pending_slot_ = kInvalidSlot;
            pending_fd_ = kInvalidSocket;
        }
    }

    void bind_parent_env(const cxx::coro::CoroEnv* env) noexcept {
        if (env != nullptr && !cancel_.valid()) {
            cancel_ = env->cancel;
        }
    }

    void set_cancel_token(cxx::coro::CancelToken tok) noexcept { cancel_ = tok; }
    [[nodiscard]] IoOpNode& op_node() noexcept { return op_; }
    [[nodiscard]] NetLoop*  loop() const noexcept { return loop_; }

    [[nodiscard]] bool await_ready() noexcept {
        if (loop_ == nullptr || !loop_->valid() || !peer_.valid()) {
            immediate_err_ = cxx::Error::invalid_arg;
            immediate_done_ = true;
            return true;
        }
        if (loop_->is_fork_poisoned()) {
            immediate_err_ = cxx::Error::fork_poisoned;
            immediate_done_ = true;
            return true;
        }
        if (cancel_.valid() && cancel_.is_cancelled()) {
            immediate_err_ = cancel_.reason();
            immediate_done_ = true;
            return true;
        }
        const SocketResult sr = SocketApi::create_tcp(peer_.family);
        if (sr.has_error) {
            immediate_err_ = sr.err;
            immediate_done_ = true;
            return true;
        }
        if (Reactor::uses_proactor_connect()) {
            uint32_t gen = 0u;
            auto reg = loop_->reactor().register_fd(sr.fd, false, gen, peer_.family, false);
            if (!reg) {
                int32_t cerr = 0;
                (void)SocketApi::close_raw(sr.fd, cerr);
                immediate_err_ = reg.error();
                immediate_done_ = true;
                return true;
            }
            pending_fd_ = sr.fd;
            pending_slot_ = *reg;
            pending_gen_ = gen;
            return false;
        }
        bool in_progress = false;
        int32_t os_err = 0;
        const cxx::Status cst = SocketApi::connect_nonblock(sr.fd, peer_, in_progress, os_err);
        if (!cst) {
            int32_t cerr = 0;
            (void)SocketApi::close_raw(sr.fd, cerr);
            immediate_err_ = cst.error();
            immediate_done_ = true;
            return true;
        }
        uint32_t gen = 0u;
        auto reg = loop_->reactor().register_fd(sr.fd, false, gen, peer_.family, false);
        if (!reg) {
            int32_t cerr = 0;
            (void)SocketApi::close_raw(sr.fd, cerr);
            immediate_err_ = reg.error();
            immediate_done_ = true;
            return true;
        }
        if (!in_progress) {
            immediate_stream_ = TcpStream::adopt_registered(*loop_, sr.fd, *reg, gen);
            immediate_ok_ = true;
            immediate_done_ = true;
            return true;
        }
        pending_fd_ = sr.fd;
        pending_slot_ = *reg;
        pending_gen_ = gen;
        return false;
    }

    [[nodiscard]] bool await_suspend(std::coroutine_handle<> h) noexcept {
        op_.reset_for_arm();
        op_.kind = IoOpKind::connect;
        op_.addr_ptr = &peer_;
        op_.coro = h;
        op_.cancel_token = cancel_;
        return loop_->reactor().arm_op(pending_slot_, pending_gen_, &op_);
    }

    [[nodiscard]] result_type await_resume() noexcept {
        if (immediate_done_) {
            if (immediate_ok_) {
                return std::move(immediate_stream_);
            }
            return immediate_err_;
        }
        op_.cancel_reg.unregister();
        const NativeSocket fd = pending_fd_;
        const uint32_t slot = pending_slot_;
        const uint32_t gen = pending_gen_;
        pending_fd_ = kInvalidSocket;
        pending_slot_ = kInvalidSlot;
        pending_gen_ = 0u;
        if (op_.has_error) {
            if (slot != kInvalidSlot && loop_ != nullptr) {
                (void)loop_->reactor().close_fd(slot, gen);
            }
            return op_.result_err;
        }
        TcpStream stream = TcpStream::adopt_registered(*loop_, fd, slot, gen);
        stream.set_last_os_error(op_.result_os_err);
        return stream;
    }

private:
    NetLoop*               loop_ = nullptr;
    Endpoint               peer_{};
    cxx::coro::CancelToken cancel_{};
    IoOpNode               op_{};
    NativeSocket           pending_fd_ = kInvalidSocket;
    uint32_t               pending_slot_ = kInvalidSlot;
    uint32_t               pending_gen_ = 0u;
    TcpStream              immediate_stream_{};
    cxx::Error             immediate_err_ = cxx::Error::internal;
    bool                   immediate_done_ = false;
    bool                   immediate_ok_ = false;
};

[[nodiscard]] inline ConnectAwaiter TcpStream::async_connect(
    NetLoop& loop, Endpoint peer, cxx::coro::CancelToken cancel) noexcept {
    return ConnectAwaiter(loop, peer, cancel);
}

[[nodiscard]] inline AcceptAwaiter TcpListener::async_accept(
    cxx::coro::CancelToken cancel) noexcept {
    return AcceptAwaiter(*this, cancel);
}

} // namespace net
} // namespace sluice

#endif // SLUICE_NET_TCP_HPP
