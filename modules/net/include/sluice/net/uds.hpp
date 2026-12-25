#ifndef SLUICE_NET_UDS_HPP
#define SLUICE_NET_UDS_HPP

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

class UdsListener;
class UdsStream;

class UdsAcceptAwaiter;
class UdsConnectAwaiter;

template <> struct IsNetIoAwaiterImpl<UdsAcceptAwaiter>  : std::true_type {};
template <> struct IsNetIoAwaiterImpl<UdsConnectAwaiter> : std::true_type {};

class UdsStream : public StreamSocket {
public:
    UdsStream() noexcept = default;
    UdsStream(const UdsStream&) = delete;
    UdsStream& operator=(const UdsStream&) = delete;
    UdsStream(UdsStream&& other) noexcept = default;
    UdsStream& operator=(UdsStream&& other) noexcept = default;
    ~UdsStream() noexcept = default;

    [[nodiscard]] static UdsConnectAwaiter async_connect(
        NetLoop& loop, const UnixAddress& peer, cxx::coro::CancelToken cancel = {}) noexcept;

    [[nodiscard]] static UdsConnectAwaiter async_connect(
        NetLoop& loop, const char* path, cxx::coro::CancelToken cancel = {}) noexcept;

    [[nodiscard]] cxx::Expected<UnixAddress, cxx::Error> local_address() const noexcept {
        if (!valid()) {
            return cxx::Error::invalid_arg;
        }
        if (loop_->is_fork_poisoned()) {
            return cxx::Error::fork_poisoned;
        }
        int32_t os_err = 0;
        return SocketApi::local_uds_address(fd_, os_err);
    }

    [[nodiscard]] cxx::Expected<UnixAddress, cxx::Error> peer_address() const noexcept {
        if (!valid()) {
            return cxx::Error::invalid_arg;
        }
        if (loop_->is_fork_poisoned()) {
            return cxx::Error::fork_poisoned;
        }
        int32_t os_err = 0;
        return SocketApi::peer_uds_address(fd_, os_err);
    }

    [[nodiscard]] cxx::Expected<UnixPeerCreds, cxx::Error> peer_credentials() const noexcept {
        if (!valid()) {
            return cxx::Error::invalid_arg;
        }
        if (loop_->is_fork_poisoned()) {
            return cxx::Error::fork_poisoned;
        }
        int32_t os_err = 0;
        return SocketApi::peer_uds_creds(fd_, os_err);
    }

    [[nodiscard]] cxx::Expected<std::size_t, cxx::Error> try_send_fds(
        cxx::Span<const std::byte> payload,
        cxx::Span<const int> fds) noexcept {
        if (!valid()) {
            return cxx::Error::invalid_arg;
        }
        if (loop_->is_fork_poisoned()) {
            return cxx::Error::fork_poisoned;
        }
        int32_t os_err = 0;
        auto res = SocketApi::send_uds_fds_nonblock(
            fd_, payload.data(), payload.size(), fds.data(), fds.size(), os_err);
        last_os_err_ = os_err;
        if (res.has_value() && *res > 0u) {
            loop_->reactor().record_bytes_written(*res);
        }
        return res;
    }

    [[nodiscard]] cxx::Expected<UdsFdsRecvResult, cxx::Error> try_recv_fds(
        cxx::Span<std::byte> payload,
        cxx::Span<int> out_fds) noexcept {
        if (!valid()) {
            return cxx::Error::invalid_arg;
        }
        if (loop_->is_fork_poisoned()) {
            return cxx::Error::fork_poisoned;
        }
        int32_t os_err = 0;
        auto res = SocketApi::recv_uds_fds_nonblock(
            fd_, payload.data(), payload.size(), out_fds.data(), out_fds.size(), os_err);
        last_os_err_ = os_err;
        if (res.has_value() && res->bytes_read > 0u) {
            loop_->reactor().record_bytes_read(res->bytes_read);
        }
        return res;
    }

    template <typename Arena>
    [[nodiscard]] cxx::coro::ExpectedTask<std::size_t> async_send_fds(
        std::allocator_arg_t, Arena& arena,
        cxx::Span<const std::byte> payload,
        cxx::Span<const int> fds,
        cxx::coro::CancelToken cancel = {}) noexcept {
        if (!valid() || payload.empty() || fds.size() > kMaxScmRightsFds) {
            co_return cxx::Error::invalid_arg;
        }
        if (!SocketApi::supports_uds_fd_passing()) {
            co_return cxx::Error::invalid_arg;
        }
        std::size_t sent = 0u;
        for (;;) {
            if (cancel.valid() && cancel.is_cancelled()) {
                co_return cancel.reason();
            }
            auto r = try_send_fds(payload, fds);
            if (r.has_value()) {
                sent = *r;
                if (sent == 0u) {
                    co_return cxx::Error::internal;
                }
                break;
            }
            if (r.error() != cxx::Error::busy) {
                co_return r.error();
            }
            const cxx::Status w = co_await async_wait_writable(cancel);
            if (!w) {
                co_return w.error();
            }
        }
        if (sent < payload.size()) {
            auto rest = co_await async_write_all(
                std::allocator_arg, arena,
                cxx::Span<const std::byte>(payload.data() + sent, payload.size() - sent), cancel);
            if (!rest) {
                co_return rest.error();
            }
            sent += *rest;
        }
        co_return sent;
    }

    template <typename Arena>
    [[nodiscard]] cxx::coro::ExpectedTask<UdsFdsRecvResult> async_recv_fds(
        std::allocator_arg_t, Arena& /*arena*/,
        cxx::Span<std::byte> payload,
        cxx::Span<int> out_fds,
        cxx::coro::CancelToken cancel = {}) noexcept {
        if (!valid() || payload.empty() || out_fds.size() > kMaxScmRightsFds) {
            co_return cxx::Error::invalid_arg;
        }
        if (!SocketApi::supports_uds_fd_passing()) {
            co_return cxx::Error::invalid_arg;
        }
        for (;;) {
            if (cancel.valid() && cancel.is_cancelled()) {
                co_return cancel.reason();
            }
            auto r = try_recv_fds(payload, out_fds);
            if (r.has_value()) {
                co_return *r;
            }
            if (r.error() != cxx::Error::busy) {
                co_return r.error();
            }
            const cxx::Status w = co_await async_wait_readable(cancel);
            if (!w) {
                co_return w.error();
            }
        }
    }

#if SLUICE_CXX_CORO_DEFAULT_HEAP_ENABLED
    [[nodiscard]] cxx::coro::ExpectedTask<std::size_t> async_send_fds(
        cxx::Span<const std::byte> payload,
        cxx::Span<const int> fds,
        cxx::coro::CancelToken cancel = {}) noexcept {
        if (!valid() || payload.empty() || fds.size() > kMaxScmRightsFds) {
            co_return cxx::Error::invalid_arg;
        }
        if (!SocketApi::supports_uds_fd_passing()) {
            co_return cxx::Error::invalid_arg;
        }
        std::size_t sent = 0u;
        for (;;) {
            if (cancel.valid() && cancel.is_cancelled()) {
                co_return cancel.reason();
            }
            auto r = try_send_fds(payload, fds);
            if (r.has_value()) {
                sent = *r;
                if (sent == 0u) {
                    co_return cxx::Error::internal;
                }
                break;
            }
            if (r.error() != cxx::Error::busy) {
                co_return r.error();
            }
            const cxx::Status w = co_await async_wait_writable(cancel);
            if (!w) {
                co_return w.error();
            }
        }
        if (sent < payload.size()) {
            auto rest = co_await async_write_all(
                cxx::Span<const std::byte>(payload.data() + sent, payload.size() - sent), cancel);
            if (!rest) {
                co_return rest.error();
            }
            sent += *rest;
        }
        co_return sent;
    }

    [[nodiscard]] cxx::coro::ExpectedTask<UdsFdsRecvResult> async_recv_fds(
        cxx::Span<std::byte> payload,
        cxx::Span<int> out_fds,
        cxx::coro::CancelToken cancel = {}) noexcept {
        if (!valid() || payload.empty() || out_fds.size() > kMaxScmRightsFds) {
            co_return cxx::Error::invalid_arg;
        }
        if (!SocketApi::supports_uds_fd_passing()) {
            co_return cxx::Error::invalid_arg;
        }
        for (;;) {
            if (cancel.valid() && cancel.is_cancelled()) {
                co_return cancel.reason();
            }
            auto r = try_recv_fds(payload, out_fds);
            if (r.has_value()) {
                co_return *r;
            }
            if (r.error() != cxx::Error::busy) {
                co_return r.error();
            }
            const cxx::Status w = co_await async_wait_readable(cancel);
            if (!w) {
                co_return w.error();
            }
        }
    }
#endif

    static UdsStream adopt_registered(NetLoop& loop, NativeSocket fd,
                                      uint32_t slot_idx, uint32_t slot_gen) noexcept {
        UdsStream s{};
        s.adopt_fields(loop, fd, slot_idx, slot_gen);
        return s;
    }

private:
    friend class UdsAcceptAwaiter;
    friend class UdsConnectAwaiter;
};

class UdsListener {
public:
    UdsListener() noexcept = default;
    UdsListener(const UdsListener&) = delete;
    UdsListener& operator=(const UdsListener&) = delete;

    UdsListener(UdsListener&& other) noexcept
        : loop_(other.loop_),
          fd_(other.fd_),
          slot_idx_(other.slot_idx_),
          slot_gen_(other.slot_gen_),
          last_os_err_(other.last_os_err_),
          bound_addr_(other.bound_addr_),
          bound_dev_(other.bound_dev_),
          bound_ino_(other.bound_ino_),
          has_bound_id_(other.has_bound_id_),
          unlink_on_close_(other.unlink_on_close_) {
        other.loop_ = nullptr;
        other.fd_ = kInvalidSocket;
        other.slot_idx_ = kInvalidSlot;
        other.slot_gen_ = 0u;
        other.last_os_err_ = 0;
        other.bound_addr_ = UnixAddress{};
        other.bound_dev_ = 0u;
        other.bound_ino_ = 0u;
        other.has_bound_id_ = false;
        other.unlink_on_close_ = false;
    }

    UdsListener& operator=(UdsListener&& other) noexcept {
        if (this != &other) {
            (void)close();
            loop_ = other.loop_;
            fd_ = other.fd_;
            slot_idx_ = other.slot_idx_;
            slot_gen_ = other.slot_gen_;
            last_os_err_ = other.last_os_err_;
            bound_addr_ = other.bound_addr_;
            bound_dev_ = other.bound_dev_;
            bound_ino_ = other.bound_ino_;
            has_bound_id_ = other.has_bound_id_;
            unlink_on_close_ = other.unlink_on_close_;
            other.loop_ = nullptr;
            other.fd_ = kInvalidSocket;
            other.slot_idx_ = kInvalidSlot;
            other.slot_gen_ = 0u;
            other.last_os_err_ = 0;
            other.bound_addr_ = UnixAddress{};
            other.bound_dev_ = 0u;
            other.bound_ino_ = 0u;
            other.has_bound_id_ = false;
            other.unlink_on_close_ = false;
        }
        return *this;
    }

    ~UdsListener() noexcept {
        (void)close();
    }

    [[nodiscard]] static cxx::Expected<UdsListener, cxx::Error> bind(
        NetLoop& loop, const UnixAddress& addr, const UdsListenOptions& opts = {}) noexcept {
        if (!loop.valid()) {
            return cxx::Error::invalid_arg;
        }
        if (loop.is_fork_poisoned()) {
            return cxx::Error::fork_poisoned;
        }
        if (!addr.valid()) {
            return cxx::Error::invalid_arg;
        }
        const SocketResult sr = SocketApi::create_uds_stream();
        if (sr.has_error) {
            return sr.err;
        }
        int32_t os_err = 0;
        uint64_t bound_dev = 0u;
        uint64_t bound_ino = 0u;
        bool has_bound_id = false;
        const cxx::Status bst = SocketApi::bind_and_listen_uds(
            sr.fd, addr, opts, os_err, &bound_dev, &bound_ino, &has_bound_id);
        if (!bst) {
            int32_t close_err = 0;
            (void)SocketApi::close_raw(sr.fd, close_err);
            return bst.error();
        }
        uint32_t gen = 0u;
        auto reg = loop.reactor().register_fd(sr.fd, true, gen, 1u, false);
        if (!reg) {
            int32_t close_err = 0;
            (void)SocketApi::close_raw(sr.fd, close_err);
            if (opts.unlink_on_close && has_bound_id) {
                int32_t uerr = 0;
                (void)SocketApi::unlink_uds_path_if_same_inode(addr, bound_dev, bound_ino, uerr);
            }
            return reg.error();
        }
        UdsListener l{};
        l.loop_ = &loop;
        l.fd_ = sr.fd;
        l.slot_idx_ = *reg;
        l.slot_gen_ = gen;
        l.bound_addr_ = addr;
        l.bound_dev_ = bound_dev;
        l.bound_ino_ = bound_ino;
        l.has_bound_id_ = has_bound_id;
        l.unlink_on_close_ = opts.unlink_on_close;
        return l;
    }

    [[nodiscard]] static cxx::Expected<UdsListener, cxx::Error> bind(
        NetLoop& loop, const char* path, const UdsListenOptions& opts = {}) noexcept {
        auto addr = UnixAddress::from_cstr(path);
        if (!addr) {
            return addr.error();
        }
        return bind(loop, *addr, opts);
    }

    [[nodiscard]] UdsAcceptAwaiter async_accept(cxx::coro::CancelToken cancel = {}) noexcept;

    [[nodiscard]] cxx::Expected<UnixAddress, cxx::Error> local_address() const noexcept {
        if (!valid()) {
            return cxx::Error::invalid_arg;
        }
        if (loop_->is_fork_poisoned()) {
            return cxx::Error::fork_poisoned;
        }
        return bound_addr_;
    }

    [[nodiscard]] cxx::Status close() noexcept {
        if (loop_ == nullptr || slot_idx_ == kInvalidSlot) {
            return cxx::Status::ok();
        }
        NetLoop* const loop = loop_;
        const uint32_t idx = slot_idx_;
        const uint32_t gen = slot_gen_;
        const bool do_unlink = unlink_on_close_ && bound_addr_.valid() && has_bound_id_;
        const UnixAddress addr_copy = bound_addr_;
        const uint64_t dev_copy = bound_dev_;
        const uint64_t ino_copy = bound_ino_;
        loop_ = nullptr;
        fd_ = kInvalidSocket;
        slot_idx_ = kInvalidSlot;
        slot_gen_ = 0u;
        unlink_on_close_ = false;
        bound_addr_ = UnixAddress{};
        bound_dev_ = 0u;
        bound_ino_ = 0u;
        has_bound_id_ = false;
        if (loop->is_fork_poisoned()) {
            // CRITICAL: Child process must NEVER ::close() inherited fd OR ::unlink() parent's live socket!
            return cxx::Error::fork_poisoned;
        }
        const cxx::Status cst = loop->reactor().close_fd(idx, gen);
        if (do_unlink) {
            int32_t uerr = 0;
            (void)SocketApi::unlink_uds_path_if_same_inode(addr_copy, dev_copy, ino_copy, uerr);
        }
        return cst;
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
    friend class UdsAcceptAwaiter;
    void set_last_os_error(int32_t e) noexcept { last_os_err_ = e; }

    NetLoop*     loop_ = nullptr;
    NativeSocket fd_ = kInvalidSocket;
    uint32_t    slot_idx_ = kInvalidSlot;
    uint32_t    slot_gen_ = 0u;
    int32_t     last_os_err_ = 0;
    UnixAddress bound_addr_{};
    uint64_t    bound_dev_ = 0u;
    uint64_t    bound_ino_ = 0u;
    bool        has_bound_id_ = false;
    bool        unlink_on_close_ = false;
};

// ============================================================================
// Frame-Embedded UDS Accept / Connect Awaiters
// ============================================================================

class [[nodiscard]] UdsAcceptAwaiter : public cxx::coro::detail::EnvAwareTag {
public:
    using result_type = cxx::Expected<UdsStream, cxx::Error>;

    UdsAcceptAwaiter(UdsListener& listener, cxx::coro::CancelToken cancel) noexcept
        : listener_(&listener), loop_(listener.loop()), cancel_(cancel) {
        op_.kind = IoOpKind::accept_uds;
        op_.addr_ptr = &peer_addr_;
    }

    UdsAcceptAwaiter(const UdsAcceptAwaiter&) = delete;
    UdsAcceptAwaiter& operator=(const UdsAcceptAwaiter&) = delete;
    UdsAcceptAwaiter(UdsAcceptAwaiter&& other) noexcept
        : listener_(other.listener_),
          loop_(other.loop_),
          cancel_(other.cancel_),
          peer_addr_(other.peer_addr_),
          op_(),
          immediate_stream_(std::move(other.immediate_stream_)),
          immediate_err_(other.immediate_err_),
          immediate_done_(other.immediate_done_),
          immediate_ok_(other.immediate_ok_) {
        assert(other.op_.state.load(std::memory_order_relaxed) ==
               static_cast<uint8_t>(IoOpState::idle));
        op_.kind = IoOpKind::accept_uds;
        op_.addr_ptr = &peer_addr_;
        other.listener_ = nullptr;
        other.loop_ = nullptr;
        other.immediate_done_ = false;
        other.immediate_ok_ = false;
    }
    UdsAcceptAwaiter& operator=(UdsAcceptAwaiter&&) = delete;
    ~UdsAcceptAwaiter() noexcept = default;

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
        const SocketResult sr = SocketApi::accept_uds_nonblock(listener_->native_fd(), &peer_addr_);
        listener_->set_last_os_error(sr.os_err);
        if (!sr.has_error) {
            uint32_t gen = 0u;
            auto reg = loop->reactor().register_fd(sr.fd, false, gen, 1u, false);
            if (!reg) {
                int32_t cerr = 0;
                (void)SocketApi::close_raw(sr.fd, cerr);
                immediate_err_ = reg.error();
            } else {
                immediate_stream_ = UdsStream::adopt_registered(*loop, sr.fd, *reg, gen);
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
        loop_ = loop;
        listener_ = nullptr; // Decouple from wrapper lifetime before arming (Issue #72 #2)
        op_.reset_for_arm();
        op_.kind = IoOpKind::accept_uds;
        op_.addr_ptr = &peer_addr_;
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
        auto reg = loop->reactor().register_fd(cfd, false, gen, 1u, false);
        if (!reg) {
            int32_t cerr = 0;
            (void)SocketApi::close_raw(cfd, cerr);
            return reg.error();
        }
        return UdsStream::adopt_registered(*loop, cfd, *reg, gen);
    }

private:
    UdsListener*           listener_ = nullptr;
    NetLoop*               loop_ = nullptr;
    cxx::coro::CancelToken cancel_{};
    UnixAddress            peer_addr_{};
    IoOpNode               op_{};
    UdsStream              immediate_stream_{};
    cxx::Error             immediate_err_ = cxx::Error::internal;
    bool                   immediate_done_ = false;
    bool                   immediate_ok_ = false;
};

class [[nodiscard]] UdsConnectAwaiter : public cxx::coro::detail::EnvAwareTag {
public:
    using result_type = cxx::Expected<UdsStream, cxx::Error>;

    UdsConnectAwaiter(NetLoop& loop, const UnixAddress& peer, cxx::coro::CancelToken cancel) noexcept
        : loop_(&loop), peer_(peer), cancel_(cancel) {
        op_.kind = Reactor::uses_proactor_connect() ? IoOpKind::connect_uds : IoOpKind::connect;
        op_.addr_ptr = &peer_;
    }

    UdsConnectAwaiter(const UdsConnectAwaiter&) = delete;
    UdsConnectAwaiter& operator=(const UdsConnectAwaiter&) = delete;
    UdsConnectAwaiter(UdsConnectAwaiter&& other) noexcept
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
        op_.kind = Reactor::uses_proactor_connect() ? IoOpKind::connect_uds : IoOpKind::connect;
        op_.addr_ptr = &peer_;
        other.loop_ = nullptr;
        other.pending_fd_ = kInvalidSocket;
        other.pending_slot_ = kInvalidSlot;
        other.pending_gen_ = 0u;
        other.immediate_done_ = false;
        other.immediate_ok_ = false;
    }
    UdsConnectAwaiter& operator=(UdsConnectAwaiter&&) = delete;

    ~UdsConnectAwaiter() noexcept {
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
        const SocketResult sr = SocketApi::create_uds_stream();
        if (sr.has_error) {
            immediate_err_ = sr.err;
            immediate_done_ = true;
            return true;
        }
        if (Reactor::uses_proactor_connect()) {
            uint32_t gen = 0u;
            auto reg = loop_->reactor().register_fd(sr.fd, false, gen, 1u, false);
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
        const cxx::Status cst = SocketApi::connect_uds_nonblock(sr.fd, peer_, in_progress, os_err);
        if (!cst) {
            int32_t cerr = 0;
            (void)SocketApi::close_raw(sr.fd, cerr);
            immediate_err_ = cst.error();
            immediate_done_ = true;
            return true;
        }
        uint32_t gen = 0u;
        auto reg = loop_->reactor().register_fd(sr.fd, false, gen, 1u, false);
        if (!reg) {
            int32_t cerr = 0;
            (void)SocketApi::close_raw(sr.fd, cerr);
            immediate_err_ = reg.error();
            immediate_done_ = true;
            return true;
        }
        if (!in_progress) {
            immediate_stream_ = UdsStream::adopt_registered(*loop_, sr.fd, *reg, gen);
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
        op_.kind = Reactor::uses_proactor_connect() ? IoOpKind::connect_uds : IoOpKind::connect;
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
        UdsStream stream = UdsStream::adopt_registered(*loop_, fd, slot, gen);
        stream.set_last_os_error(op_.result_os_err);
        return stream;
    }

private:
    NetLoop*               loop_ = nullptr;
    UnixAddress            peer_{};
    cxx::coro::CancelToken cancel_{};
    IoOpNode               op_{};
    NativeSocket           pending_fd_ = kInvalidSocket;
    uint32_t               pending_slot_ = kInvalidSlot;
    uint32_t               pending_gen_ = 0u;
    UdsStream              immediate_stream_{};
    cxx::Error             immediate_err_ = cxx::Error::internal;
    bool                   immediate_done_ = false;
    bool                   immediate_ok_ = false;
};

[[nodiscard]] inline UdsConnectAwaiter UdsStream::async_connect(
    NetLoop& loop, const UnixAddress& peer, cxx::coro::CancelToken cancel) noexcept {
    return UdsConnectAwaiter(loop, peer, cancel);
}

[[nodiscard]] inline UdsConnectAwaiter UdsStream::async_connect(
    NetLoop& loop, const char* path, cxx::coro::CancelToken cancel) noexcept {
    auto addr = UnixAddress::from_cstr(path);
    return UdsConnectAwaiter(loop, addr.has_value() ? *addr : UnixAddress{}, cancel);
}

[[nodiscard]] inline UdsAcceptAwaiter UdsListener::async_accept(
    cxx::coro::CancelToken cancel) noexcept {
    return UdsAcceptAwaiter(*this, cancel);
}

} // namespace net
} // namespace sluice

#endif // SLUICE_NET_UDS_HPP
