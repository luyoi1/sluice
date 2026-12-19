#ifndef SLUICE_NET_TCP_HPP
#define SLUICE_NET_TCP_HPP

#include <sluice/cxx/coro.hpp>
#include <sluice/cxx/expected.hpp>
#include <sluice/cxx/span.hpp>
#include <sluice/net/config.hpp>
#include <sluice/net/io_op.hpp>
#include <sluice/net/kqueue_reactor.hpp>
#include <sluice/net/net_loop.hpp>

#include <cassert>
#include <coroutine>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <type_traits>
#include <utility>

namespace sluice {
namespace net {

class TcpListener;
class TcpStream;

class AcceptAwaiter;
class ConnectAwaiter;
class ReadAwaiter;
class WriteAwaiter;
class WaitReadableAwaiter;
class WaitWritableAwaiter;

template <typename T>
struct IsNetIoAwaiterImpl : std::false_type {};
template <> struct IsNetIoAwaiterImpl<AcceptAwaiter>       : std::true_type {};
template <> struct IsNetIoAwaiterImpl<ConnectAwaiter>      : std::true_type {};
template <> struct IsNetIoAwaiterImpl<ReadAwaiter>         : std::true_type {};
template <> struct IsNetIoAwaiterImpl<WriteAwaiter>        : std::true_type {};
template <> struct IsNetIoAwaiterImpl<WaitReadableAwaiter> : std::true_type {};
template <> struct IsNetIoAwaiterImpl<WaitWritableAwaiter> : std::true_type {};

template <typename T>
concept IsNetIoAwaiter = IsNetIoAwaiterImpl<std::remove_cvref_t<T>>::value;

class TcpStream {
public:
    TcpStream() noexcept = default;
    TcpStream(const TcpStream&) = delete;
    TcpStream& operator=(const TcpStream&) = delete;

    TcpStream(TcpStream&& other) noexcept
        : loop_(other.loop_),
          fd_(other.fd_),
          slot_idx_(other.slot_idx_),
          slot_gen_(other.slot_gen_),
          last_os_err_(other.last_os_err_) {
        other.loop_ = nullptr;
        other.fd_ = -1;
        other.slot_idx_ = kInvalidSlot;
        other.slot_gen_ = 0u;
        other.last_os_err_ = 0;
    }

    TcpStream& operator=(TcpStream&& other) noexcept {
        if (this != &other) {
            (void)close();
            loop_ = other.loop_;
            fd_ = other.fd_;
            slot_idx_ = other.slot_idx_;
            slot_gen_ = other.slot_gen_;
            last_os_err_ = other.last_os_err_;
            other.loop_ = nullptr;
            other.fd_ = -1;
            other.slot_idx_ = kInvalidSlot;
            other.slot_gen_ = 0u;
            other.last_os_err_ = 0;
        }
        return *this;
    }

    ~TcpStream() noexcept {
        (void)close();
    }

    [[nodiscard]] static ConnectAwaiter async_connect(
        NetLoop& loop, Endpoint peer, cxx::coro::CancelToken cancel = {}) noexcept;

    [[nodiscard]] ReadAwaiter async_read(
        cxx::Span<std::byte> buf, cxx::coro::CancelToken cancel = {}) noexcept;

    [[nodiscard]] WriteAwaiter async_write(
        cxx::Span<const std::byte> buf, cxx::coro::CancelToken cancel = {}) noexcept;

    [[nodiscard]] WaitReadableAwaiter async_wait_readable(
        cxx::coro::CancelToken cancel = {}) noexcept;

    [[nodiscard]] WaitWritableAwaiter async_wait_writable(
        cxx::coro::CancelToken cancel = {}) noexcept;

    template <typename Arena>
    [[nodiscard]] cxx::coro::ExpectedTask<std::size_t> async_read_exact(
        std::allocator_arg_t, Arena& arena,
        cxx::Span<std::byte> buf, cxx::coro::CancelToken cancel = {}) noexcept;

    template <typename Arena>
    [[nodiscard]] cxx::coro::ExpectedTask<std::size_t> async_write_all(
        std::allocator_arg_t, Arena& arena,
        cxx::Span<const std::byte> buf, cxx::coro::CancelToken cancel = {}) noexcept;

#if SLUICE_CXX_CORO_DEFAULT_HEAP_ENABLED
    [[nodiscard]] inline cxx::coro::ExpectedTask<std::size_t> async_read_exact(
        cxx::Span<std::byte> buf, cxx::coro::CancelToken cancel = {}) noexcept;

    [[nodiscard]] inline cxx::coro::ExpectedTask<std::size_t> async_write_all(
        cxx::Span<const std::byte> buf, cxx::coro::CancelToken cancel = {}) noexcept;
#endif

    [[nodiscard]] cxx::Expected<std::size_t, cxx::Error> try_read(
        cxx::Span<std::byte> buf) noexcept {
        if (!valid()) {
            return cxx::Error::invalid_arg;
        }
        if (loop_->is_fork_poisoned()) {
            return cxx::Error::fork_poisoned;
        }
        if (buf.empty()) {
            return std::size_t{0u};
        }
        int32_t os_err = 0;
        auto res = SocketApi::recv_nonblock(fd_, buf.data(), buf.size(), os_err);
        last_os_err_ = os_err;
        return res;
    }

    // N-5: 0-byte writes succeed immediately without invoking ::send().
    [[nodiscard]] cxx::Expected<std::size_t, cxx::Error> try_write(
        cxx::Span<const std::byte> buf) noexcept {
        if (!valid()) {
            return cxx::Error::invalid_arg;
        }
        if (loop_->is_fork_poisoned()) {
            return cxx::Error::fork_poisoned;
        }
        if (buf.empty()) {
            return std::size_t{0u};
        }
        int32_t os_err = 0;
        auto res = SocketApi::send_nonblock(fd_, buf.data(), buf.size(), os_err);
        last_os_err_ = os_err;
        return res;
    }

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

    [[nodiscard]] cxx::Status shutdown_write() noexcept {
        if (!valid()) {
            return cxx::Error::invalid_arg;
        }
        if (loop_->is_fork_poisoned()) {
            return cxx::Error::fork_poisoned;
        }
        int32_t os_err = 0;
        const cxx::Status st = SocketApi::shutdown_write(fd_, os_err);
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
        fd_ = -1;
        slot_idx_ = kInvalidSlot;
        slot_gen_ = 0u;
        return loop->reactor().close_fd(idx, gen);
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

    [[nodiscard]] bool valid() const noexcept {
        return loop_ != nullptr && fd_ >= 0 && slot_idx_ != kInvalidSlot;
    }

    [[nodiscard]] int32_t  native_fd() const noexcept { return fd_; }
    [[nodiscard]] uint32_t slot_index() const noexcept { return slot_idx_; }
    [[nodiscard]] uint32_t slot_generation() const noexcept { return slot_gen_; }
    [[nodiscard]] NetLoop* loop() const noexcept { return loop_; }
    [[nodiscard]] int32_t  last_os_error() const noexcept { return last_os_err_; }

    static TcpStream adopt_registered(NetLoop& loop, int32_t fd,
                                      uint32_t slot_idx, uint32_t slot_gen) noexcept {
        TcpStream s{};
        s.loop_ = &loop;
        s.fd_ = fd;
        s.slot_idx_ = slot_idx;
        s.slot_gen_ = slot_gen;
        return s;
    }

private:
    friend class AcceptAwaiter;
    friend class ConnectAwaiter;
    friend class ReadAwaiter;
    friend class WriteAwaiter;
    friend class WaitReadableAwaiter;
    friend class WaitWritableAwaiter;

    void set_last_os_error(int32_t e) noexcept { last_os_err_ = e; }

    NetLoop* loop_ = nullptr;
    int32_t  fd_ = -1;
    uint32_t slot_idx_ = kInvalidSlot;
    uint32_t slot_gen_ = 0u;
    int32_t  last_os_err_ = 0;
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
          tcp_nodelay_(other.tcp_nodelay_),
          last_os_err_(other.last_os_err_) {
        other.loop_ = nullptr;
        other.fd_ = -1;
        other.slot_idx_ = kInvalidSlot;
        other.slot_gen_ = 0u;
        other.last_os_err_ = 0;
    }

    TcpListener& operator=(TcpListener&& other) noexcept {
        if (this != &other) {
            (void)close();
            loop_ = other.loop_;
            fd_ = other.fd_;
            slot_idx_ = other.slot_idx_;
            slot_gen_ = other.slot_gen_;
            tcp_nodelay_ = other.tcp_nodelay_;
            last_os_err_ = other.last_os_err_;
            other.loop_ = nullptr;
            other.fd_ = -1;
            other.slot_idx_ = kInvalidSlot;
            other.slot_gen_ = 0u;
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
        auto reg = loop.reactor().register_fd(sr.fd, true, gen);
        if (!reg) {
            int32_t close_err = 0;
            (void)SocketApi::close_raw(sr.fd, close_err);
            return reg.error();
        }
        TcpListener l{};
        l.loop_ = &loop;
        l.fd_ = sr.fd;
        l.slot_idx_ = *reg;
        l.slot_gen_ = gen;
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
        fd_ = -1;
        slot_idx_ = kInvalidSlot;
        slot_gen_ = 0u;
        return loop->reactor().close_fd(idx, gen);
    }

    [[nodiscard]] bool valid() const noexcept {
        return loop_ != nullptr && fd_ >= 0 && slot_idx_ != kInvalidSlot;
    }

    [[nodiscard]] int32_t  native_fd() const noexcept { return fd_; }
    [[nodiscard]] uint32_t slot_index() const noexcept { return slot_idx_; }
    [[nodiscard]] uint32_t slot_generation() const noexcept { return slot_gen_; }
    [[nodiscard]] bool     tcp_nodelay() const noexcept { return tcp_nodelay_; }
    [[nodiscard]] NetLoop* loop() const noexcept { return loop_; }
    [[nodiscard]] int32_t  last_os_error() const noexcept { return last_os_err_; }

private:
    friend class AcceptAwaiter;
    void set_last_os_error(int32_t e) noexcept { last_os_err_ = e; }

    NetLoop* loop_ = nullptr;
    int32_t  fd_ = -1;
    uint32_t slot_idx_ = kInvalidSlot;
    uint32_t slot_gen_ = 0u;
    bool     tcp_nodelay_ = true;
    int32_t  last_os_err_ = 0;
};

// ============================================================================
// Frame-Embedded Zero-Allocation Awaiters (all inherit EnvAwareTag)
// ============================================================================

class [[nodiscard]] AcceptAwaiter : public cxx::coro::detail::EnvAwareTag {
public:
    using result_type = cxx::Expected<TcpStream, cxx::Error>;

    AcceptAwaiter(TcpListener& listener, cxx::coro::CancelToken cancel) noexcept
        : listener_(&listener), cancel_(cancel) {
        op_.kind = IoOpKind::accept;
        op_.flags = listener.tcp_nodelay() ? 1u : 0u;
        op_.buf_ptr = &peer_ep_;
    }

    AcceptAwaiter(const AcceptAwaiter&) = delete;
    AcceptAwaiter& operator=(const AcceptAwaiter&) = delete;
    AcceptAwaiter(AcceptAwaiter&& other) noexcept
        : listener_(other.listener_),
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
    [[nodiscard]] NetLoop*  loop() const noexcept { return listener_ ? listener_->loop() : nullptr; }

    [[nodiscard]] bool await_ready() noexcept {
        if (listener_ == nullptr || !listener_->valid()) {
            immediate_err_ = cxx::Error::invalid_arg;
            immediate_done_ = true;
            return true;
        }
        NetLoop* const loop = listener_->loop();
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
        const SocketResult sr = SocketApi::accept_nonblock(
            listener_->native_fd(), &peer_ep_, listener_->tcp_nodelay());
        listener_->set_last_os_error(sr.os_err);
        if (!sr.has_error) {
            uint32_t gen = 0u;
            auto reg = loop->reactor().register_fd(sr.fd, false, gen);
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
        op_.reset_for_arm();
        op_.kind = IoOpKind::accept;
        op_.flags = listener_->tcp_nodelay() ? 1u : 0u;
        op_.buf_ptr = &peer_ep_;
        op_.coro = h;
        op_.cancel_token = cancel_;
        return listener_->loop()->reactor().arm_op(
            listener_->slot_index(), listener_->slot_generation(), &op_);
    }

    [[nodiscard]] result_type await_resume() noexcept {
        if (immediate_done_) {
            if (immediate_ok_) {
                return std::move(immediate_stream_);
            }
            return immediate_err_;
        }
        op_.cancel_reg.unregister();
        if (listener_ != nullptr) {
            listener_->set_last_os_error(op_.result_os_err);
        }
        if (op_.has_error || op_.accepted_fd < 0) {
            return op_.has_error ? op_.result_err : cxx::Error::internal;
        }
        const int32_t cfd = op_.accepted_fd;
        op_.accepted_fd = -1;
        NetLoop* const loop = listener_ ? listener_->loop() : nullptr;
        if (loop == nullptr || !loop->valid()) {
            int32_t cerr = 0;
            (void)SocketApi::close_raw(cfd, cerr);
            return cxx::Error::cancelled;
        }
        if (loop->is_fork_poisoned()) {
            return cxx::Error::fork_poisoned;
        }
        uint32_t gen = 0u;
        auto reg = loop->reactor().register_fd(cfd, false, gen);
        if (!reg) {
            int32_t cerr = 0;
            (void)SocketApi::close_raw(cfd, cerr);
            return reg.error();
        }
        return TcpStream::adopt_registered(*loop, cfd, *reg, gen);
    }

private:
    TcpListener*           listener_ = nullptr;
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
        other.loop_ = nullptr;
        other.pending_fd_ = -1;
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
            pending_fd_ = -1;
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
        auto reg = loop_->reactor().register_fd(sr.fd, false, gen);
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
        const int32_t fd = pending_fd_;
        const uint32_t slot = pending_slot_;
        const uint32_t gen = pending_gen_;
        pending_fd_ = -1;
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
    int32_t                pending_fd_ = -1;
    uint32_t               pending_slot_ = kInvalidSlot;
    uint32_t               pending_gen_ = 0u;
    TcpStream              immediate_stream_{};
    cxx::Error             immediate_err_ = cxx::Error::internal;
    bool                   immediate_done_ = false;
    bool                   immediate_ok_ = false;
};

class [[nodiscard]] ReadAwaiter : public cxx::coro::detail::EnvAwareTag {
public:
    using result_type = cxx::Expected<std::size_t, cxx::Error>;

    ReadAwaiter(TcpStream& stream, cxx::Span<std::byte> buf, cxx::coro::CancelToken cancel) noexcept
        : stream_(&stream), buf_(buf), cancel_(cancel) {
        op_.kind = IoOpKind::read;
        op_.buf_ptr = buf.data();
        op_.buf_len = buf.size();
    }

    ReadAwaiter(const ReadAwaiter&) = delete;
    ReadAwaiter& operator=(const ReadAwaiter&) = delete;
    ReadAwaiter(ReadAwaiter&& other) noexcept
        : stream_(other.stream_),
          buf_(other.buf_),
          cancel_(other.cancel_),
          op_(),
          immediate_bytes_(other.immediate_bytes_),
          immediate_err_(other.immediate_err_),
          immediate_done_(other.immediate_done_),
          immediate_ok_(other.immediate_ok_) {
        assert(other.op_.state.load(std::memory_order_relaxed) ==
               static_cast<uint8_t>(IoOpState::idle));
        op_.kind = IoOpKind::read;
        op_.buf_ptr = buf_.data();
        op_.buf_len = buf_.size();
        other.stream_ = nullptr;
        other.immediate_done_ = false;
        other.immediate_ok_ = false;
    }
    ReadAwaiter& operator=(ReadAwaiter&&) = delete;
    ~ReadAwaiter() noexcept = default;

    void bind_parent_env(const cxx::coro::CoroEnv* env) noexcept {
        if (env != nullptr && !cancel_.valid()) {
            cancel_ = env->cancel;
        }
    }

    void set_cancel_token(cxx::coro::CancelToken tok) noexcept { cancel_ = tok; }
    [[nodiscard]] IoOpNode& op_node() noexcept { return op_; }
    [[nodiscard]] NetLoop*  loop() const noexcept { return stream_ ? stream_->loop() : nullptr; }

    [[nodiscard]] bool await_ready() noexcept {
        if (stream_ == nullptr || !stream_->valid()) {
            immediate_err_ = cxx::Error::invalid_arg;
            immediate_done_ = true;
            return true;
        }
        NetLoop* const loop = stream_->loop();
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
        if (buf_.empty()) {
            immediate_bytes_ = 0u;
            immediate_ok_ = true;
            immediate_done_ = true;
            return true;
        }
        FdSlot* const slot = loop->reactor().get_slot(stream_->slot_index(), stream_->slot_generation());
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
        auto r = stream_->try_read(buf_);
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
        op_.reset_for_arm();
        op_.kind = IoOpKind::read;
        op_.buf_ptr = buf_.data();
        op_.buf_len = buf_.size();
        op_.coro = h;
        op_.cancel_token = cancel_;
        return stream_->loop()->reactor().arm_op(
            stream_->slot_index(), stream_->slot_generation(), &op_);
    }

    [[nodiscard]] result_type await_resume() noexcept {
        if (immediate_done_) {
            if (immediate_ok_) {
                return immediate_bytes_;
            }
            return immediate_err_;
        }
        op_.cancel_reg.unregister();
        if (stream_ != nullptr) {
            stream_->set_last_os_error(op_.result_os_err);
        }
        if (op_.has_error) {
            return op_.result_err;
        }
        return op_.result_bytes;
    }

private:
    TcpStream*             stream_ = nullptr;
    cxx::Span<std::byte>   buf_{};
    cxx::coro::CancelToken cancel_{};
    IoOpNode               op_{};
    std::size_t            immediate_bytes_ = 0u;
    cxx::Error             immediate_err_ = cxx::Error::internal;
    bool                   immediate_done_ = false;
    bool                   immediate_ok_ = false;
};

class [[nodiscard]] WriteAwaiter : public cxx::coro::detail::EnvAwareTag {
public:
    using result_type = cxx::Expected<std::size_t, cxx::Error>;

    WriteAwaiter(TcpStream& stream, cxx::Span<const std::byte> buf, cxx::coro::CancelToken cancel) noexcept
        : stream_(&stream), buf_(buf), cancel_(cancel) {
        op_.kind = IoOpKind::write;
        op_.buf_ptr = const_cast<std::byte*>(buf.data());
        op_.buf_len = buf.size();
    }

    WriteAwaiter(const WriteAwaiter&) = delete;
    WriteAwaiter& operator=(const WriteAwaiter&) = delete;
    WriteAwaiter(WriteAwaiter&& other) noexcept
        : stream_(other.stream_),
          buf_(other.buf_),
          cancel_(other.cancel_),
          op_(),
          immediate_bytes_(other.immediate_bytes_),
          immediate_err_(other.immediate_err_),
          immediate_done_(other.immediate_done_),
          immediate_ok_(other.immediate_ok_) {
        assert(other.op_.state.load(std::memory_order_relaxed) ==
               static_cast<uint8_t>(IoOpState::idle));
        op_.kind = IoOpKind::write;
        op_.buf_ptr = const_cast<std::byte*>(buf_.data());
        op_.buf_len = buf_.size();
        other.stream_ = nullptr;
        other.immediate_done_ = false;
        other.immediate_ok_ = false;
    }
    WriteAwaiter& operator=(WriteAwaiter&&) = delete;
    ~WriteAwaiter() noexcept = default;

    void bind_parent_env(const cxx::coro::CoroEnv* env) noexcept {
        if (env != nullptr && !cancel_.valid()) {
            cancel_ = env->cancel;
        }
    }

    void set_cancel_token(cxx::coro::CancelToken tok) noexcept { cancel_ = tok; }
    [[nodiscard]] IoOpNode& op_node() noexcept { return op_; }
    [[nodiscard]] NetLoop*  loop() const noexcept { return stream_ ? stream_->loop() : nullptr; }

    [[nodiscard]] bool await_ready() noexcept {
        if (stream_ == nullptr || !stream_->valid()) {
            immediate_err_ = cxx::Error::invalid_arg;
            immediate_done_ = true;
            return true;
        }
        NetLoop* const loop = stream_->loop();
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
        if (buf_.empty()) {
            immediate_bytes_ = 0u;
            immediate_ok_ = true;
            immediate_done_ = true;
            return true;
        }
        FdSlot* const slot = loop->reactor().get_slot(stream_->slot_index(), stream_->slot_generation());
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
        auto r = stream_->try_write(buf_);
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
        op_.reset_for_arm();
        op_.kind = IoOpKind::write;
        op_.buf_ptr = const_cast<std::byte*>(buf_.data());
        op_.buf_len = buf_.size();
        op_.coro = h;
        op_.cancel_token = cancel_;
        return stream_->loop()->reactor().arm_op(
            stream_->slot_index(), stream_->slot_generation(), &op_);
    }

    [[nodiscard]] result_type await_resume() noexcept {
        if (immediate_done_) {
            if (immediate_ok_) {
                return immediate_bytes_;
            }
            return immediate_err_;
        }
        op_.cancel_reg.unregister();
        if (stream_ != nullptr) {
            stream_->set_last_os_error(op_.result_os_err);
        }
        if (op_.has_error) {
            return op_.result_err;
        }
        return op_.result_bytes;
    }

private:
    TcpStream*                 stream_ = nullptr;
    cxx::Span<const std::byte> buf_{};
    cxx::coro::CancelToken     cancel_{};
    IoOpNode                   op_{};
    std::size_t                immediate_bytes_ = 0u;
    cxx::Error                 immediate_err_ = cxx::Error::internal;
    bool                       immediate_done_ = false;
    bool                       immediate_ok_ = false;
};

class [[nodiscard]] WaitReadableAwaiter : public cxx::coro::detail::EnvAwareTag {
public:
    using result_type = cxx::Status;

    WaitReadableAwaiter(TcpStream& stream, cxx::coro::CancelToken cancel) noexcept
        : stream_(&stream), cancel_(cancel) {
        op_.kind = IoOpKind::wait_readable;
    }

    WaitReadableAwaiter(const WaitReadableAwaiter&) = delete;
    WaitReadableAwaiter& operator=(const WaitReadableAwaiter&) = delete;
    WaitReadableAwaiter(WaitReadableAwaiter&& other) noexcept
        : stream_(other.stream_),
          cancel_(other.cancel_),
          op_(),
          immediate_err_(other.immediate_err_),
          immediate_done_(other.immediate_done_) {
        assert(other.op_.state.load(std::memory_order_relaxed) ==
               static_cast<uint8_t>(IoOpState::idle));
        op_.kind = IoOpKind::wait_readable;
        other.stream_ = nullptr;
        other.immediate_done_ = false;
    }
    WaitReadableAwaiter& operator=(WaitReadableAwaiter&&) = delete;
    ~WaitReadableAwaiter() noexcept = default;

    void bind_parent_env(const cxx::coro::CoroEnv* env) noexcept {
        if (env != nullptr && !cancel_.valid()) {
            cancel_ = env->cancel;
        }
    }

    void set_cancel_token(cxx::coro::CancelToken tok) noexcept { cancel_ = tok; }
    [[nodiscard]] IoOpNode& op_node() noexcept { return op_; }
    [[nodiscard]] NetLoop*  loop() const noexcept { return stream_ ? stream_->loop() : nullptr; }

    [[nodiscard]] bool await_ready() noexcept {
        if (stream_ == nullptr || !stream_->valid()) {
            immediate_err_ = cxx::Error::invalid_arg;
            immediate_done_ = true;
            return true;
        }
        NetLoop* const loop = stream_->loop();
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
        FdSlot* const slot = loop->reactor().get_slot(stream_->slot_index(), stream_->slot_generation());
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
        op_.reset_for_arm();
        op_.kind = IoOpKind::wait_readable;
        op_.coro = h;
        op_.cancel_token = cancel_;
        return stream_->loop()->reactor().arm_op(
            stream_->slot_index(), stream_->slot_generation(), &op_);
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
    TcpStream*             stream_ = nullptr;
    cxx::coro::CancelToken cancel_{};
    IoOpNode               op_{};
    cxx::Error             immediate_err_ = cxx::Error::internal;
    bool                   immediate_done_ = false;
};

class [[nodiscard]] WaitWritableAwaiter : public cxx::coro::detail::EnvAwareTag {
public:
    using result_type = cxx::Status;

    WaitWritableAwaiter(TcpStream& stream, cxx::coro::CancelToken cancel) noexcept
        : stream_(&stream), cancel_(cancel) {
        op_.kind = IoOpKind::wait_writable;
    }

    WaitWritableAwaiter(const WaitWritableAwaiter&) = delete;
    WaitWritableAwaiter& operator=(const WaitWritableAwaiter&) = delete;
    WaitWritableAwaiter(WaitWritableAwaiter&& other) noexcept
        : stream_(other.stream_),
          cancel_(other.cancel_),
          op_(),
          immediate_err_(other.immediate_err_),
          immediate_done_(other.immediate_done_) {
        assert(other.op_.state.load(std::memory_order_relaxed) ==
               static_cast<uint8_t>(IoOpState::idle));
        op_.kind = IoOpKind::wait_writable;
        other.stream_ = nullptr;
        other.immediate_done_ = false;
    }
    WaitWritableAwaiter& operator=(WaitWritableAwaiter&&) = delete;
    ~WaitWritableAwaiter() noexcept = default;

    void bind_parent_env(const cxx::coro::CoroEnv* env) noexcept {
        if (env != nullptr && !cancel_.valid()) {
            cancel_ = env->cancel;
        }
    }

    void set_cancel_token(cxx::coro::CancelToken tok) noexcept { cancel_ = tok; }
    [[nodiscard]] IoOpNode& op_node() noexcept { return op_; }
    [[nodiscard]] NetLoop*  loop() const noexcept { return stream_ ? stream_->loop() : nullptr; }

    [[nodiscard]] bool await_ready() noexcept {
        if (stream_ == nullptr || !stream_->valid()) {
            immediate_err_ = cxx::Error::invalid_arg;
            immediate_done_ = true;
            return true;
        }
        NetLoop* const loop = stream_->loop();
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
        FdSlot* const slot = loop->reactor().get_slot(stream_->slot_index(), stream_->slot_generation());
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
        return false;
    }

    [[nodiscard]] bool await_suspend(std::coroutine_handle<> h) noexcept {
        op_.reset_for_arm();
        op_.kind = IoOpKind::wait_writable;
        op_.coro = h;
        op_.cancel_token = cancel_;
        return stream_->loop()->reactor().arm_op(
            stream_->slot_index(), stream_->slot_generation(), &op_);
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
    TcpStream*             stream_ = nullptr;
    cxx::coro::CancelToken cancel_{};
    IoOpNode               op_{};
    cxx::Error             immediate_err_ = cxx::Error::internal;
    bool                   immediate_done_ = false;
};

// ============================================================================
// Out-of-line TcpStream / TcpListener awaiter factory definitions
// ============================================================================

[[nodiscard]] inline ConnectAwaiter TcpStream::async_connect(
    NetLoop& loop, Endpoint peer, cxx::coro::CancelToken cancel) noexcept {
    return ConnectAwaiter(loop, peer, cancel);
}

[[nodiscard]] inline ReadAwaiter TcpStream::async_read(
    cxx::Span<std::byte> buf, cxx::coro::CancelToken cancel) noexcept {
    return ReadAwaiter(*this, buf, cancel);
}

[[nodiscard]] inline WriteAwaiter TcpStream::async_write(
    cxx::Span<const std::byte> buf, cxx::coro::CancelToken cancel) noexcept {
    return WriteAwaiter(*this, buf, cancel);
}

[[nodiscard]] inline WaitReadableAwaiter TcpStream::async_wait_readable(
    cxx::coro::CancelToken cancel) noexcept {
    return WaitReadableAwaiter(*this, cancel);
}

[[nodiscard]] inline WaitWritableAwaiter TcpStream::async_wait_writable(
    cxx::coro::CancelToken cancel) noexcept {
    return WaitWritableAwaiter(*this, cancel);
}

[[nodiscard]] inline AcceptAwaiter TcpListener::async_accept(
    cxx::coro::CancelToken cancel) noexcept {
    return AcceptAwaiter(*this, cancel);
}

template <typename Arena>
[[nodiscard]] inline cxx::coro::ExpectedTask<std::size_t> TcpStream::async_read_exact(
    std::allocator_arg_t, Arena& /*arena*/,
    cxx::Span<std::byte> buf, cxx::coro::CancelToken cancel) noexcept {
    std::size_t done = 0u;
    while (done < buf.size()) {
        auto r = co_await async_read(buf.subspan(done), cancel);
        if (!r) {
            co_return r.error();
        }
        if (*r == 0u) {
            co_return cxx::Error::cancelled;
        }
        done += *r;
    }
    co_return done;
}

template <typename Arena>
[[nodiscard]] inline cxx::coro::ExpectedTask<std::size_t> TcpStream::async_write_all(
    std::allocator_arg_t, Arena& /*arena*/,
    cxx::Span<const std::byte> buf, cxx::coro::CancelToken cancel) noexcept {
    std::size_t done = 0u;
    while (done < buf.size()) {
        auto r = co_await async_write(buf.subspan(done), cancel);
        if (!r) {
            co_return r.error();
        }
        if (*r == 0u) {
            co_return cxx::Error::cancelled;
        }
        done += *r;
    }
    co_return done;
}

#if SLUICE_CXX_CORO_DEFAULT_HEAP_ENABLED
[[nodiscard]] inline cxx::coro::ExpectedTask<std::size_t> TcpStream::async_read_exact(
    cxx::Span<std::byte> buf, cxx::coro::CancelToken cancel) noexcept {
    std::size_t done = 0u;
    while (done < buf.size()) {
        auto r = co_await async_read(buf.subspan(done), cancel);
        if (!r) {
            co_return r.error();
        }
        if (*r == 0u) {
            co_return cxx::Error::cancelled;
        }
        done += *r;
    }
    co_return done;
}

[[nodiscard]] inline cxx::coro::ExpectedTask<std::size_t> TcpStream::async_write_all(
    cxx::Span<const std::byte> buf, cxx::coro::CancelToken cancel) noexcept {
    std::size_t done = 0u;
    while (done < buf.size()) {
        auto r = co_await async_write(buf.subspan(done), cancel);
        if (!r) {
            co_return r.error();
        }
        if (*r == 0u) {
            co_return cxx::Error::cancelled;
        }
        done += *r;
    }
    co_return done;
}
#endif

} // namespace net
} // namespace sluice

#endif // SLUICE_NET_TCP_HPP
