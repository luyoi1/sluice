#ifndef SLUICE_NET_STREAM_SOCKET_HPP
#define SLUICE_NET_STREAM_SOCKET_HPP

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
#include <memory>
#include <utility>

namespace sluice {
namespace net {

class ReadAwaiter;
class WriteAwaiter;
#if defined(_WIN32)
class WritevAwaiter;
#endif
class WaitReadableAwaiter;
class WaitWritableAwaiter;

/**
 * Non-virtual, non-sliceable base class shared by TcpStream and UdsStream.
 * Enables zero-overhead reuse of Reactor, async_read_leased,
 * OrderedFrameWriter, FramedStream, and net::with_timeout without RTTI or vtables.
 */
class StreamSocket {
public:
    StreamSocket(const StreamSocket&) = delete;
    StreamSocket& operator=(const StreamSocket&) = delete;

    [[nodiscard]] ReadAwaiter async_read(
        cxx::Span<std::byte> buf, cxx::coro::CancelToken cancel = {}) noexcept;

    [[nodiscard]] WriteAwaiter async_write(
        cxx::Span<const std::byte> buf, cxx::coro::CancelToken cancel = {}) noexcept;

#if defined(_WIN32)
    [[nodiscard]] WritevAwaiter async_writev(
        cxx::Span<const IoVec> iovs, cxx::coro::CancelToken cancel = {}) noexcept;
#endif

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

    template <typename Arena>
    [[nodiscard]] cxx::coro::ExpectedTask<std::size_t> async_writev_all(
        std::allocator_arg_t, Arena& arena,
        cxx::Span<const IoVec> iovs, cxx::coro::CancelToken cancel = {}) noexcept;

#if SLUICE_CXX_CORO_DEFAULT_HEAP_ENABLED
    [[nodiscard]] inline cxx::coro::ExpectedTask<std::size_t> async_read_exact(
        cxx::Span<std::byte> buf, cxx::coro::CancelToken cancel = {}) noexcept;

    [[nodiscard]] inline cxx::coro::ExpectedTask<std::size_t> async_write_all(
        cxx::Span<const std::byte> buf, cxx::coro::CancelToken cancel = {}) noexcept;

    [[nodiscard]] inline cxx::coro::ExpectedTask<std::size_t> async_writev_all(
        cxx::Span<const IoVec> iovs, cxx::coro::CancelToken cancel = {}) noexcept;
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
        if (res.has_value() && *res > 0u) {
            loop_->reactor().record_bytes_read(*res);
        }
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
        if (res.has_value() && *res > 0u) {
            loop_->reactor().record_bytes_written(*res);
        }
        return res;
    }

    [[nodiscard]] cxx::Expected<std::size_t, cxx::Error> try_writev(
        cxx::Span<const IoVec> iovs) noexcept {
        if (!valid()) {
            return cxx::Error::invalid_arg;
        }
        if (loop_->is_fork_poisoned()) {
            return cxx::Error::fork_poisoned;
        }
        if (iovs.empty()) {
            return std::size_t{0u};
        }
        int32_t os_err = 0;
        auto res = SocketApi::writev_nonblock(fd_, iovs.data(), iovs.size(), os_err);
        last_os_err_ = os_err;
        if (res.has_value() && *res > 0u) {
            loop_->reactor().record_bytes_written(*res);
        }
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

protected:
    StreamSocket() noexcept = default;

    StreamSocket(StreamSocket&& other) noexcept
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

    StreamSocket& operator=(StreamSocket&& other) noexcept {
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

    ~StreamSocket() noexcept {
        (void)close();
    }

    void adopt_fields(NetLoop& loop, NativeSocket fd, uint32_t slot_idx, uint32_t slot_gen) noexcept {
        loop_ = &loop;
        fd_ = fd;
        slot_idx_ = slot_idx;
        slot_gen_ = slot_gen;
        last_os_err_ = 0;
    }

    void set_last_os_error(int32_t e) noexcept { last_os_err_ = e; }

    NetLoop*     loop_ = nullptr;
    NativeSocket fd_ = kInvalidSocket;
    uint32_t     slot_idx_ = kInvalidSlot;
    uint32_t     slot_gen_ = 0u;
    int32_t      last_os_err_ = 0;

private:
    friend class ReadAwaiter;
    friend class WriteAwaiter;
#if defined(_WIN32)
    friend class WritevAwaiter;
#endif
    friend class WaitReadableAwaiter;
    friend class WaitWritableAwaiter;
};

// ============================================================================
// Frame-Embedded Stream Awaiters (shared by TcpStream and UdsStream)
// ============================================================================

class [[nodiscard]] ReadAwaiter : public cxx::coro::detail::EnvAwareTag {
public:
    using result_type = cxx::Expected<std::size_t, cxx::Error>;

    ReadAwaiter(StreamSocket& stream, cxx::Span<std::byte> buf, cxx::coro::CancelToken cancel) noexcept
        : stream_(&stream), loop_(stream.loop()), buf_(buf), cancel_(cancel) {
        op_.kind = IoOpKind::read;
        op_.buf_ptr = buf.data();
        op_.buf_len = buf.size();
    }

    ReadAwaiter(const ReadAwaiter&) = delete;
    ReadAwaiter& operator=(const ReadAwaiter&) = delete;
    ReadAwaiter(ReadAwaiter&& other) noexcept
        : stream_(other.stream_),
          loop_(other.loop_),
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
        other.loop_ = nullptr;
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
    [[nodiscard]] NetLoop*  loop() const noexcept { return stream_ ? stream_->loop() : loop_; }

    [[nodiscard]] bool await_ready() noexcept {
        if (stream_ == nullptr || !stream_->valid()) {
            immediate_err_ = cxx::Error::invalid_arg;
            immediate_done_ = true;
            return true;
        }
        NetLoop* const loop = stream_->loop();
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
        NetLoop* const loop = stream_->loop();
        const uint32_t slot_idx = stream_->slot_index();
        const uint32_t slot_gen = stream_->slot_generation();
        loop_ = loop;
        stream_ = nullptr; // Decouple from wrapper lifetime before arming (Issue #72 #2)
        op_.reset_for_arm();
        op_.kind = IoOpKind::read;
        op_.buf_ptr = buf_.data();
        op_.buf_len = buf_.size();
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
    StreamSocket*          stream_ = nullptr;
    NetLoop*               loop_ = nullptr;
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

    WriteAwaiter(StreamSocket& stream, cxx::Span<const std::byte> buf, cxx::coro::CancelToken cancel) noexcept
        : stream_(&stream), loop_(stream.loop()), buf_(buf), cancel_(cancel) {
        op_.kind = IoOpKind::write;
        op_.buf_ptr = const_cast<std::byte*>(buf.data());
        op_.buf_len = buf.size();
    }

    WriteAwaiter(const WriteAwaiter&) = delete;
    WriteAwaiter& operator=(const WriteAwaiter&) = delete;
    WriteAwaiter(WriteAwaiter&& other) noexcept
        : stream_(other.stream_),
          loop_(other.loop_),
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
        other.loop_ = nullptr;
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
    [[nodiscard]] NetLoop*  loop() const noexcept { return stream_ ? stream_->loop() : loop_; }

    [[nodiscard]] bool await_ready() noexcept {
        if (stream_ == nullptr || !stream_->valid()) {
            immediate_err_ = cxx::Error::invalid_arg;
            immediate_done_ = true;
            return true;
        }
        NetLoop* const loop = stream_->loop();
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
        NetLoop* const loop = stream_->loop();
        const uint32_t slot_idx = stream_->slot_index();
        const uint32_t slot_gen = stream_->slot_generation();
        loop_ = loop;
        stream_ = nullptr; // Decouple from wrapper lifetime before arming (Issue #72 #2)
        op_.reset_for_arm();
        op_.kind = IoOpKind::write;
        op_.buf_ptr = const_cast<std::byte*>(buf_.data());
        op_.buf_len = buf_.size();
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
    StreamSocket*              stream_ = nullptr;
    NetLoop*                   loop_ = nullptr;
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

    WaitReadableAwaiter(StreamSocket& stream, cxx::coro::CancelToken cancel) noexcept
        : stream_(&stream), loop_(stream.loop()), cancel_(cancel) {
        op_.kind = IoOpKind::wait_readable;
    }

    WaitReadableAwaiter(const WaitReadableAwaiter&) = delete;
    WaitReadableAwaiter& operator=(const WaitReadableAwaiter&) = delete;
    WaitReadableAwaiter(WaitReadableAwaiter&& other) noexcept
        : stream_(other.stream_),
          loop_(other.loop_),
          cancel_(other.cancel_),
          op_(),
          immediate_err_(other.immediate_err_),
          immediate_done_(other.immediate_done_) {
        assert(other.op_.state.load(std::memory_order_relaxed) ==
               static_cast<uint8_t>(IoOpState::idle));
        op_.kind = IoOpKind::wait_readable;
        other.stream_ = nullptr;
        other.loop_ = nullptr;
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
    [[nodiscard]] NetLoop*  loop() const noexcept { return stream_ ? stream_->loop() : loop_; }

    [[nodiscard]] bool await_ready() noexcept {
        if (stream_ == nullptr || !stream_->valid()) {
            immediate_err_ = cxx::Error::invalid_arg;
            immediate_done_ = true;
            return true;
        }
        NetLoop* const loop = stream_->loop();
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
        NetLoop* const loop = stream_->loop();
        const uint32_t slot_idx = stream_->slot_index();
        const uint32_t slot_gen = stream_->slot_generation();
        loop_ = loop;
        stream_ = nullptr;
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
    StreamSocket*          stream_ = nullptr;
    NetLoop*               loop_ = nullptr;
    cxx::coro::CancelToken cancel_{};
    IoOpNode               op_{};
    cxx::Error             immediate_err_ = cxx::Error::internal;
    bool                   immediate_done_ = false;
};

class [[nodiscard]] WaitWritableAwaiter : public cxx::coro::detail::EnvAwareTag {
public:
    using result_type = cxx::Status;

    WaitWritableAwaiter(StreamSocket& stream, cxx::coro::CancelToken cancel) noexcept
        : stream_(&stream), loop_(stream.loop()), cancel_(cancel) {
        op_.kind = IoOpKind::wait_writable;
    }

    WaitWritableAwaiter(const WaitWritableAwaiter&) = delete;
    WaitWritableAwaiter& operator=(const WaitWritableAwaiter&) = delete;
    WaitWritableAwaiter(WaitWritableAwaiter&& other) noexcept
        : stream_(other.stream_),
          loop_(other.loop_),
          cancel_(other.cancel_),
          op_(),
          immediate_err_(other.immediate_err_),
          immediate_done_(other.immediate_done_) {
        assert(other.op_.state.load(std::memory_order_relaxed) ==
               static_cast<uint8_t>(IoOpState::idle));
        op_.kind = IoOpKind::wait_writable;
        other.stream_ = nullptr;
        other.loop_ = nullptr;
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
    [[nodiscard]] NetLoop*  loop() const noexcept { return stream_ ? stream_->loop() : loop_; }

    [[nodiscard]] bool await_ready() noexcept {
        if (stream_ == nullptr || !stream_->valid()) {
            immediate_err_ = cxx::Error::invalid_arg;
            immediate_done_ = true;
            return true;
        }
        NetLoop* const loop = stream_->loop();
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
        NetLoop* const loop = stream_->loop();
        const uint32_t slot_idx = stream_->slot_index();
        const uint32_t slot_gen = stream_->slot_generation();
        loop_ = loop;
        stream_ = nullptr;
        op_.reset_for_arm();
        op_.kind = IoOpKind::wait_writable;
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
    StreamSocket*          stream_ = nullptr;
    NetLoop*               loop_ = nullptr;
    cxx::coro::CancelToken cancel_{};
    IoOpNode               op_{};
    cxx::Error             immediate_err_ = cxx::Error::internal;
    bool                   immediate_done_ = false;
};

#if defined(_WIN32)
class [[nodiscard]] WritevAwaiter : public cxx::coro::detail::EnvAwareTag {
public:
    using result_type = cxx::Expected<std::size_t, cxx::Error>;

    WritevAwaiter(StreamSocket& stream, cxx::Span<const IoVec> iovs, cxx::coro::CancelToken cancel) noexcept
        : stream_(&stream), loop_(stream.loop()), cancel_(cancel) {
        op_.kind = IoOpKind::writev;
        for (std::size_t i = 0u; i < iovs.size() && vec_count_ < kMaxIoVecs; ++i) {
            if (iovs[i].len > 0u) {
                vecs_[vec_count_++] = iovs[i];
            }
        }
        op_.buf_ptr = vecs_;
        op_.buf_len = vec_count_;
    }

    WritevAwaiter(const WritevAwaiter&) = delete;
    WritevAwaiter& operator=(const WritevAwaiter&) = delete;
    WritevAwaiter(WritevAwaiter&& other) noexcept
        : stream_(other.stream_),
          loop_(other.loop_),
          cancel_(other.cancel_),
          vec_count_(other.vec_count_),
          op_(),
          immediate_bytes_(other.immediate_bytes_),
          immediate_err_(other.immediate_err_),
          immediate_done_(other.immediate_done_),
          immediate_ok_(other.immediate_ok_) {
        assert(other.op_.state.load(std::memory_order_relaxed) ==
               static_cast<uint8_t>(IoOpState::idle));
        for (std::size_t i = 0u; i < vec_count_; ++i) {
            vecs_[i] = other.vecs_[i];
        }
        op_.kind = IoOpKind::writev;
        op_.buf_ptr = vecs_;
        op_.buf_len = vec_count_;
        other.stream_ = nullptr;
        other.loop_ = nullptr;
        other.vec_count_ = 0u;
        other.immediate_done_ = false;
        other.immediate_ok_ = false;
    }
    WritevAwaiter& operator=(WritevAwaiter&&) = delete;
    ~WritevAwaiter() noexcept = default;

    void bind_parent_env(const cxx::coro::CoroEnv* env) noexcept {
        if (env != nullptr && !cancel_.valid()) {
            cancel_ = env->cancel;
        }
    }

    void set_cancel_token(cxx::coro::CancelToken tok) noexcept { cancel_ = tok; }
    [[nodiscard]] IoOpNode& op_node() noexcept { return op_; }
    [[nodiscard]] NetLoop*  loop() const noexcept { return stream_ ? stream_->loop() : loop_; }

    [[nodiscard]] bool await_ready() noexcept {
        if (stream_ == nullptr || !stream_->valid()) {
            immediate_err_ = cxx::Error::invalid_arg;
            immediate_done_ = true;
            return true;
        }
        NetLoop* const loop = stream_->loop();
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
        if (vec_count_ == 0u) {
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
        auto r = stream_->try_writev(cxx::Span<const IoVec>(vecs_, vec_count_));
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
        NetLoop* const loop = stream_->loop();
        const uint32_t slot_idx = stream_->slot_index();
        const uint32_t slot_gen = stream_->slot_generation();
        loop_ = loop;
        stream_ = nullptr; // Decouple from wrapper lifetime before arming (Issue #72 #2)
        op_.reset_for_arm();
        op_.kind = IoOpKind::writev;
        op_.buf_ptr = vecs_;
        op_.buf_len = vec_count_;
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
    StreamSocket*          stream_ = nullptr;
    NetLoop*               loop_ = nullptr;
    cxx::coro::CancelToken cancel_{};
    IoVec                  vecs_[kMaxIoVecs]{};
    std::size_t            vec_count_ = 0u;
    IoOpNode               op_{};
    std::size_t            immediate_bytes_ = 0u;
    cxx::Error             immediate_err_ = cxx::Error::internal;
    bool                   immediate_done_ = false;
    bool                   immediate_ok_ = false;
};
#endif

template <> struct IsNetIoAwaiterImpl<ReadAwaiter>         : std::true_type {};
template <> struct IsNetIoAwaiterImpl<WriteAwaiter>        : std::true_type {};
#if defined(_WIN32)
template <> struct IsNetIoAwaiterImpl<WritevAwaiter>       : std::true_type {};
#endif
template <> struct IsNetIoAwaiterImpl<WaitReadableAwaiter> : std::true_type {};
template <> struct IsNetIoAwaiterImpl<WaitWritableAwaiter> : std::true_type {};

namespace detail {

[[nodiscard]] inline std::size_t advance_iovecs(
    IoVec* vecs, std::size_t& idx, std::size_t count, std::size_t written) noexcept {
    std::size_t rem = written;
    while (idx < count && rem > 0u) {
        if (rem >= vecs[idx].len) {
            rem -= vecs[idx].len;
            vecs[idx].base = nullptr;
            vecs[idx].len = 0u;
            ++idx;
        } else {
            vecs[idx].base = static_cast<const std::byte*>(vecs[idx].base) + rem;
            vecs[idx].len -= rem;
            rem = 0u;
        }
    }
    return written;
}

} // namespace detail

// ============================================================================
// Inline StreamSocket awaiter factory definitions
// ============================================================================

[[nodiscard]] inline ReadAwaiter StreamSocket::async_read(
    cxx::Span<std::byte> buf, cxx::coro::CancelToken cancel) noexcept {
    return ReadAwaiter(*this, buf, cancel);
}

[[nodiscard]] inline WriteAwaiter StreamSocket::async_write(
    cxx::Span<const std::byte> buf, cxx::coro::CancelToken cancel) noexcept {
    return WriteAwaiter(*this, buf, cancel);
}

#if defined(_WIN32)
[[nodiscard]] inline WritevAwaiter StreamSocket::async_writev(
    cxx::Span<const IoVec> iovs, cxx::coro::CancelToken cancel) noexcept {
    return WritevAwaiter(*this, iovs, cancel);
}
#endif

[[nodiscard]] inline WaitReadableAwaiter StreamSocket::async_wait_readable(
    cxx::coro::CancelToken cancel) noexcept {
    return WaitReadableAwaiter(*this, cancel);
}

[[nodiscard]] inline WaitWritableAwaiter StreamSocket::async_wait_writable(
    cxx::coro::CancelToken cancel) noexcept {
    return WaitWritableAwaiter(*this, cancel);
}

template <typename Arena>
[[nodiscard]] inline cxx::coro::ExpectedTask<std::size_t> StreamSocket::async_read_exact(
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
[[nodiscard]] inline cxx::coro::ExpectedTask<std::size_t> StreamSocket::async_write_all(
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

template <typename Arena>
[[nodiscard]] inline cxx::coro::ExpectedTask<std::size_t> StreamSocket::async_writev_all(
    std::allocator_arg_t, Arena& /*arena*/,
    cxx::Span<const IoVec> iovs, cxx::coro::CancelToken cancel) noexcept {
    std::size_t total = 0u;
    std::size_t idx = 0u;
    while (idx < iovs.size()) {
        if (cancel.valid() && cancel.is_cancelled()) {
            co_return cancel.reason();
        }
        IoVec local[kMaxIoVecs]{};
        std::size_t nlocal = 0u;
        std::size_t orig_indices[kMaxIoVecs]{};
        for (std::size_t i = idx; i < iovs.size() && nlocal < kMaxIoVecs; ++i) {
            if (iovs[i].len > 0u) {
                local[nlocal] = iovs[i];
                orig_indices[nlocal] = i;
                ++nlocal;
            }
        }
        if (nlocal == 0u) {
            break;
        }
        // Track exact byte offset inside the first active iovec across retries.
        std::size_t head_idx = 0u;
        while (head_idx < nlocal) {
            if (cancel.valid() && cancel.is_cancelled()) {
                co_return cancel.reason();
            }
#if defined(_WIN32)
            auto wr = co_await async_writev(cxx::Span<const IoVec>(local + head_idx, nlocal - head_idx), cancel);
            if (!wr) {
                co_return wr.error();
            }
            if (*wr == 0u) {
                co_return cxx::Error::cancelled;
            }
            total += detail::advance_iovecs(local, head_idx, nlocal, *wr);
#else
            auto wr = try_writev(cxx::Span<const IoVec>(local + head_idx, nlocal - head_idx));
            if (wr.has_value()) {
                if (*wr == 0u) {
                    co_return cxx::Error::cancelled;
                }
                total += detail::advance_iovecs(local, head_idx, nlocal, *wr);
                continue;
            }
            if (wr.error() != cxx::Error::busy) {
                co_return wr.error();
            }
            const cxx::Status ww = co_await async_wait_writable(cancel);
            if (!ww) {
                co_return ww.error();
            }
#endif
        }
        idx = orig_indices[nlocal - 1u] + 1u;
    }
    co_return total;
}

#if SLUICE_CXX_CORO_DEFAULT_HEAP_ENABLED
[[nodiscard]] inline cxx::coro::ExpectedTask<std::size_t> StreamSocket::async_read_exact(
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

[[nodiscard]] inline cxx::coro::ExpectedTask<std::size_t> StreamSocket::async_write_all(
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

[[nodiscard]] inline cxx::coro::ExpectedTask<std::size_t> StreamSocket::async_writev_all(
    cxx::Span<const IoVec> iovs, cxx::coro::CancelToken cancel) noexcept {
    std::size_t total = 0u;
    std::size_t idx = 0u;
    while (idx < iovs.size()) {
        if (cancel.valid() && cancel.is_cancelled()) {
            co_return cancel.reason();
        }
        IoVec local[kMaxIoVecs]{};
        std::size_t nlocal = 0u;
        std::size_t orig_indices[kMaxIoVecs]{};
        for (std::size_t i = idx; i < iovs.size() && nlocal < kMaxIoVecs; ++i) {
            if (iovs[i].len > 0u) {
                local[nlocal] = iovs[i];
                orig_indices[nlocal] = i;
                ++nlocal;
            }
        }
        if (nlocal == 0u) {
            break;
        }
        std::size_t head_idx = 0u;
        while (head_idx < nlocal) {
            if (cancel.valid() && cancel.is_cancelled()) {
                co_return cancel.reason();
            }
#if defined(_WIN32)
            auto wr = co_await async_writev(cxx::Span<const IoVec>(local + head_idx, nlocal - head_idx), cancel);
            if (!wr) {
                co_return wr.error();
            }
            if (*wr == 0u) {
                co_return cxx::Error::cancelled;
            }
            total += detail::advance_iovecs(local, head_idx, nlocal, *wr);
#else
            auto wr = try_writev(cxx::Span<const IoVec>(local + head_idx, nlocal - head_idx));
            if (wr.has_value()) {
                if (*wr == 0u) {
                    co_return cxx::Error::cancelled;
                }
                total += detail::advance_iovecs(local, head_idx, nlocal, *wr);
                continue;
            }
            if (wr.error() != cxx::Error::busy) {
                co_return wr.error();
            }
            const cxx::Status ww = co_await async_wait_writable(cancel);
            if (!ww) {
                co_return ww.error();
            }
#endif
        }
        idx = orig_indices[nlocal - 1u] + 1u;
    }
    co_return total;
}
#endif

} // namespace net
} // namespace sluice

#endif // SLUICE_NET_STREAM_SOCKET_HPP
