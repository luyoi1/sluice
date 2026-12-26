#ifndef SLUICE_NET_IO_URING_ZC_HPP
#define SLUICE_NET_IO_URING_ZC_HPP

#include <sluice/cxx/coro.hpp>
#include <sluice/cxx/expected.hpp>
#include <sluice/cxx/gate.hpp>
#include <sluice/cxx/span.hpp>
#include <sluice/net/config.hpp>
#include <sluice/net/io_op.hpp>
#include <sluice/net/leased_io.hpp>
#include <sluice/net/net_loop.hpp>
#include <sluice/net/reactor.hpp>
#include <sluice/net/stream_socket.hpp>
#include <sluice/net/udp.hpp>

#include <atomic>
#include <cassert>
#include <coroutine>
#include <cstddef>
#include <cstdint>
#include <utility>

namespace sluice {
namespace net {

/**
 * Fixed-size, cacheline-aligned slab backing array registered with io_uring's
 * IORING_REGISTER_PBUF_RING (IOSQE_BUFFER_SELECT) when supported at runtime.
 *
 * When a LeasedBuf created from this ring is destroyed, release_trampoline()
 * replenishes the buffer ID back into the kernel io_uring_buf_ring tail with
 * release ordering BEFORE releasing the associated ByteGate Lease.
 *
 * Zero OS headers, zero heap allocations, zero exceptions.
 */
template <std::size_t SlabBytes, std::size_t RingEntries>
class ProvidedBufRing {
    static_assert(SlabBytes >= 64u, "SlabBytes must be >= 64");
    static_assert((SlabBytes % 64u) == 0u, "SlabBytes must be a multiple of 64");
    static_assert(RingEntries >= 2u && RingEntries <= 32768u,
                  "RingEntries must be in [2, 32768]");
    static_assert((RingEntries & (RingEntries - 1u)) == 0u,
                  "RingEntries must be a power of 2");

public:
    ProvidedBufRing() noexcept = default;
    ProvidedBufRing(const ProvidedBufRing&) = delete;
    ProvidedBufRing& operator=(const ProvidedBufRing&) = delete;
    ProvidedBufRing(ProvidedBufRing&&) = delete;
    ProvidedBufRing& operator=(ProvidedBufRing&&) = delete;

    ~ProvidedBufRing() noexcept {
        if (in_use_.load(std::memory_order_acquire) != 0u) {
            cxx::detail::fatal_dtor_error("ProvidedBufRing", cxx::Error::busy);
        }
        unregister();
    }

    [[nodiscard]] cxx::Status register_with(Reactor& r, uint16_t bgid = 1u) noexcept {
        if (registered_) {
            return cxx::Error::busy;
        }
        const cxx::Status st = r.register_pbuf_ring(
            bgid,
            static_cast<uint16_t>(RingEntries),
            storage_,
            static_cast<uint32_t>(SlabBytes));
        if (!st) {
            return st;
        }
        reactor_ = &r;
        bgid_ = bgid;
        registered_ = true;
        return cxx::Status::ok();
    }

    void unregister() noexcept {
        if (!registered_) {
            return;
        }
        if (reactor_ != nullptr && reactor_->valid() && !reactor_->is_fork_poisoned()) {
            reactor_->unregister_pbuf_ring(bgid_);
        }
        reactor_ = nullptr;
        registered_ = false;
    }

    [[nodiscard]] bool is_registered() const noexcept { return registered_; }
    [[nodiscard]] uint16_t bgid() const noexcept { return bgid_; }
    [[nodiscard]] std::size_t in_use() const noexcept {
        return in_use_.load(std::memory_order_acquire);
    }

    [[nodiscard]] std::byte* buffer_ptr(uint16_t bid) noexcept {
        assert(static_cast<std::size_t>(bid) < RingEntries);
        return storage_ + static_cast<std::size_t>(bid) * SlabBytes;
    }

    [[nodiscard]] const std::byte* buffer_ptr(uint16_t bid) const noexcept {
        assert(static_cast<std::size_t>(bid) < RingEntries);
        return storage_ + static_cast<std::size_t>(bid) * SlabBytes;
    }

    [[nodiscard]] LeasedBuf make_leased_buf(uint16_t bid, std::size_t n, cxx::Lease&& lease) noexcept {
        assert(static_cast<std::size_t>(bid) < RingEntries);
        assert(n <= SlabBytes);
        in_use_.fetch_add(1u, std::memory_order_acq_rel);
        LeasedBuf buf(buffer_ptr(bid), SlabBytes,
                      &ProvidedBufRing::release_trampoline,
                      this,
                      std::move(lease));
        buf.set_size(n);
        return buf;
    }

    void release_raw(uint16_t bid) noexcept {
        assert(static_cast<std::size_t>(bid) < RingEntries);
        if (registered_ && reactor_ != nullptr &&
            reactor_->valid() && !reactor_->is_fork_poisoned()) {
            reactor_->replenish_pbuf(
                bgid_, bid, buffer_ptr(bid), static_cast<uint32_t>(SlabBytes));
        }
    }

    static void release_trampoline(void* ctx, std::byte* p) noexcept {
        auto* self = static_cast<ProvidedBufRing*>(ctx);
        if (self == nullptr || p == nullptr) {
            return;
        }
        const std::size_t offset = static_cast<std::size_t>(p - self->storage_);
        const uint16_t bid = static_cast<uint16_t>(offset / SlabBytes);
        self->release_raw(bid);
        self->in_use_.fetch_sub(1u, std::memory_order_acq_rel);
    }

    [[nodiscard]] static constexpr std::size_t slab_bytes() noexcept { return SlabBytes; }
    [[nodiscard]] static constexpr std::size_t capacity() noexcept { return RingEntries; }

private:
    alignas(64) std::byte    storage_[RingEntries * SlabBytes]{};
    Reactor*                 reactor_ = nullptr;
    uint16_t                 bgid_ = 1u;
    bool                     registered_ = false;
    std::atomic<std::size_t> in_use_{0u};
};

struct PbufReadResult {
    std::size_t bytes = 0u;
    uint16_t    bid = 0u;
    bool        from_pbuf_ring = false;
};

class [[nodiscard]] PbufReadAwaiter : public cxx::coro::detail::EnvAwareTag {
public:
    using result_type = cxx::Expected<PbufReadResult, cxx::Error>;

    PbufReadAwaiter(StreamSocket& s,
                    uint16_t bgid,
                    std::size_t max_bytes,
                    cxx::coro::CancelToken cancel = {}) noexcept
        : stream_(&s),
          loop_(s.loop()),
          bgid_(bgid),
          max_bytes_(max_bytes),
          cancel_(cancel) {
        op_.kind = IoOpKind::read;
        op_.flags = kIoOpFlagUsePbufRing;
        op_.pbuf_bgid = bgid_;
        op_.buf_ptr = nullptr;
        op_.buf_len = max_bytes_;
    }

    PbufReadAwaiter(const PbufReadAwaiter&) = delete;
    PbufReadAwaiter& operator=(const PbufReadAwaiter&) = delete;
    PbufReadAwaiter(PbufReadAwaiter&& other) noexcept
        : stream_(other.stream_),
          loop_(other.loop_),
          bgid_(other.bgid_),
          max_bytes_(other.max_bytes_),
          cancel_(other.cancel_),
          op_(),
          done_(other.done_),
          has_err_(other.has_err_),
          err_(other.err_),
          bytes_(other.bytes_),
          bid_(other.bid_),
          from_ring_(other.from_ring_) {
        assert(other.op_.state.load(std::memory_order_relaxed) ==
               static_cast<uint8_t>(IoOpState::idle));
        op_.kind = IoOpKind::read;
        op_.flags = kIoOpFlagUsePbufRing;
        op_.pbuf_bgid = bgid_;
        op_.buf_ptr = nullptr;
        op_.buf_len = max_bytes_;
        other.stream_ = nullptr;
        other.loop_ = nullptr;
        other.done_ = false;
        other.has_err_ = false;
    }
    PbufReadAwaiter& operator=(PbufReadAwaiter&&) = delete;
    ~PbufReadAwaiter() noexcept = default;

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
            done_ = true;
            has_err_ = true;
            err_ = cxx::Error::invalid_arg;
            return true;
        }
        NetLoop* const loop = stream_->loop();
        loop_ = loop;
        if (loop->is_fork_poisoned()) {
            done_ = true;
            has_err_ = true;
            err_ = cxx::Error::fork_poisoned;
            return true;
        }
        if (cancel_.valid() && cancel_.is_cancelled()) {
            done_ = true;
            has_err_ = true;
            err_ = cancel_.reason();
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
        op_.kind = IoOpKind::read;
        op_.flags = kIoOpFlagUsePbufRing;
        op_.pbuf_bgid = bgid_;
        op_.buf_ptr = nullptr;
        op_.buf_len = max_bytes_;
        op_.coro = h;
        op_.cancel_token = cancel_;
        if (loop->reactor().arm_op(slot_idx, slot_gen, &op_)) {
            return true;
        }
        done_ = true;
        has_err_ = op_.has_error;
        err_ = op_.result_err;
        bytes_ = op_.result_bytes;
        bid_ = op_.result_buf_id;
        from_ring_ = (op_.result_flags & kIoResultFlagBufSelected) != 0u;
        return false;
    }

    [[nodiscard]] result_type await_resume() noexcept {
        if (done_) {
            if (has_err_) {
                return err_;
            }
            return PbufReadResult{bytes_, bid_, from_ring_};
        }
        op_.cancel_reg.unregister();
        if (op_.has_error) {
            return op_.result_err;
        }
        return PbufReadResult{
            op_.result_bytes,
            op_.result_buf_id,
            (op_.result_flags & kIoResultFlagBufSelected) != 0u,
        };
    }

private:
    StreamSocket*          stream_ = nullptr;
    NetLoop*               loop_ = nullptr;
    uint16_t               bgid_ = 0u;
    std::size_t            max_bytes_ = 0u;
    cxx::coro::CancelToken cancel_{};
    IoOpNode               op_{};
    bool                   done_ = false;
    bool                   has_err_ = false;
    cxx::Error             err_ = cxx::Error::internal;
    std::size_t            bytes_ = 0u;
    uint16_t               bid_ = 0u;
    bool                   from_ring_ = false;
};

class [[nodiscard]] WriteZcAwaiter : public cxx::coro::detail::EnvAwareTag {
public:
    using result_type = cxx::Expected<std::size_t, cxx::Error>;

    WriteZcAwaiter(StreamSocket& s,
                   cxx::Span<const std::byte> buf,
                   cxx::coro::CancelToken cancel = {}) noexcept
        : stream_(&s),
          loop_(s.loop()),
          buf_(buf),
          cancel_(cancel) {
        op_.kind = IoOpKind::write;
        op_.flags = kIoOpFlagSendZc;
        op_.buf_ptr = const_cast<std::byte*>(buf_.data());
        op_.buf_len = buf_.size();
    }

    WriteZcAwaiter(StreamSocket& s,
                   cxx::Span<const std::byte> buf,
                   uint16_t fixed_buf_index,
                   cxx::coro::CancelToken cancel = {}) noexcept
        : stream_(&s),
          loop_(s.loop()),
          buf_(buf),
          fixed_buf_index_(fixed_buf_index),
          use_fixed_buf_(true),
          cancel_(cancel) {
        op_.kind = IoOpKind::write;
        op_.flags = static_cast<uint16_t>(kIoOpFlagSendZc | kIoOpFlagFixedBuf);
        op_.pbuf_bgid = fixed_buf_index_;
        op_.buf_ptr = const_cast<std::byte*>(buf_.data());
        op_.buf_len = buf_.size();
    }

    WriteZcAwaiter(const WriteZcAwaiter&) = delete;
    WriteZcAwaiter& operator=(const WriteZcAwaiter&) = delete;
    WriteZcAwaiter(WriteZcAwaiter&& other) noexcept
        : stream_(other.stream_),
          loop_(other.loop_),
          buf_(other.buf_),
          fixed_buf_index_(other.fixed_buf_index_),
          use_fixed_buf_(other.use_fixed_buf_),
          cancel_(other.cancel_),
          op_(),
          done_(other.done_),
          has_err_(other.has_err_),
          err_(other.err_),
          bytes_(other.bytes_) {
        assert(other.op_.state.load(std::memory_order_relaxed) ==
               static_cast<uint8_t>(IoOpState::idle));
        op_.kind = IoOpKind::write;
        op_.flags = use_fixed_buf_
                        ? static_cast<uint16_t>(kIoOpFlagSendZc | kIoOpFlagFixedBuf)
                        : kIoOpFlagSendZc;
        op_.pbuf_bgid = fixed_buf_index_;
        op_.buf_ptr = const_cast<std::byte*>(buf_.data());
        op_.buf_len = buf_.size();
        other.stream_ = nullptr;
        other.loop_ = nullptr;
        other.done_ = false;
        other.has_err_ = false;
    }
    WriteZcAwaiter& operator=(WriteZcAwaiter&&) = delete;
    ~WriteZcAwaiter() noexcept = default;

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
            done_ = true;
            has_err_ = true;
            err_ = cxx::Error::invalid_arg;
            return true;
        }
        NetLoop* const loop = stream_->loop();
        loop_ = loop;
        if (loop->is_fork_poisoned()) {
            done_ = true;
            has_err_ = true;
            err_ = cxx::Error::fork_poisoned;
            return true;
        }
        if (cancel_.valid() && cancel_.is_cancelled()) {
            done_ = true;
            has_err_ = true;
            err_ = cancel_.reason();
            return true;
        }
        if (buf_.empty()) {
            done_ = true;
            bytes_ = 0u;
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
        op_.kind = IoOpKind::write;
        op_.flags = use_fixed_buf_
                        ? static_cast<uint16_t>(kIoOpFlagSendZc | kIoOpFlagFixedBuf)
                        : kIoOpFlagSendZc;
        op_.pbuf_bgid = fixed_buf_index_;
        op_.buf_ptr = const_cast<std::byte*>(buf_.data());
        op_.buf_len = buf_.size();
        op_.coro = h;
        op_.cancel_token = cancel_;
        if (loop->reactor().arm_op(slot_idx, slot_gen, &op_)) {
            return true;
        }
        done_ = true;
        has_err_ = op_.has_error;
        err_ = op_.result_err;
        bytes_ = op_.result_bytes;
        return false;
    }

    [[nodiscard]] result_type await_resume() noexcept {
        if (done_) {
            if (has_err_) {
                return err_;
            }
            return bytes_;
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
    uint16_t                   fixed_buf_index_ = 0u;
    bool                       use_fixed_buf_ = false;
    cxx::coro::CancelToken     cancel_{};
    IoOpNode                   op_{};
    bool                       done_ = false;
    bool                       has_err_ = false;
    cxx::Error                 err_ = cxx::Error::internal;
    std::size_t                bytes_ = 0u;
};

class [[nodiscard]] FutexWaitAwaiter : public cxx::coro::detail::EnvAwareTag {
public:
    using result_type = cxx::Status;

    FutexWaitAwaiter(NetLoop& loop,
                     uint32_t* futex_addr,
                     uint32_t expected_val,
                     cxx::coro::CancelToken cancel = {}) noexcept
        : loop_(&loop),
          futex_addr_(futex_addr),
          expected_val_(expected_val),
          cancel_(cancel) {
        op_.kind = IoOpKind::futex_wait;
        op_.flags = static_cast<uint16_t>(kFutex2SizeU32);
        op_.buf_ptr = futex_addr_;
        op_.buf_len = static_cast<std::size_t>(expected_val_);
    }

    FutexWaitAwaiter(const FutexWaitAwaiter&) = delete;
    FutexWaitAwaiter& operator=(const FutexWaitAwaiter&) = delete;
    FutexWaitAwaiter(FutexWaitAwaiter&& other) noexcept
        : loop_(other.loop_),
          futex_addr_(other.futex_addr_),
          expected_val_(other.expected_val_),
          cancel_(other.cancel_),
          op_(),
          done_(other.done_),
          has_err_(other.has_err_),
          err_(other.err_) {
        assert(other.op_.state.load(std::memory_order_relaxed) ==
               static_cast<uint8_t>(IoOpState::idle));
        op_.kind = IoOpKind::futex_wait;
        op_.flags = static_cast<uint16_t>(kFutex2SizeU32);
        op_.buf_ptr = futex_addr_;
        op_.buf_len = static_cast<std::size_t>(expected_val_);
        other.loop_ = nullptr;
        other.futex_addr_ = nullptr;
        other.done_ = false;
        other.has_err_ = false;
    }
    FutexWaitAwaiter& operator=(FutexWaitAwaiter&&) = delete;
    ~FutexWaitAwaiter() noexcept = default;

    void bind_parent_env(const cxx::coro::CoroEnv* env) noexcept {
        if (env != nullptr && !cancel_.valid()) {
            cancel_ = env->cancel;
        }
    }

    void set_cancel_token(cxx::coro::CancelToken tok) noexcept { cancel_ = tok; }
    [[nodiscard]] IoOpNode& op_node() noexcept { return op_; }
    [[nodiscard]] NetLoop*  loop() const noexcept { return loop_; }

    [[nodiscard]] bool await_ready() noexcept {
        if (loop_ == nullptr || !loop_->valid() || futex_addr_ == nullptr) {
            done_ = true;
            has_err_ = true;
            err_ = cxx::Error::invalid_arg;
            return true;
        }
        if (loop_->is_fork_poisoned()) {
            done_ = true;
            has_err_ = true;
            err_ = cxx::Error::fork_poisoned;
            return true;
        }
        if (cancel_.valid() && cancel_.is_cancelled()) {
            done_ = true;
            has_err_ = true;
            err_ = cancel_.reason();
            return true;
        }
        return false;
    }

    [[nodiscard]] bool await_suspend(std::coroutine_handle<> h) noexcept {
        op_.reset_for_arm();
        op_.kind = IoOpKind::futex_wait;
        op_.flags = static_cast<uint16_t>(kFutex2SizeU32);
        op_.buf_ptr = futex_addr_;
        op_.buf_len = static_cast<std::size_t>(expected_val_);
        op_.coro = h;
        op_.cancel_token = cancel_;
        if (loop_->reactor().arm_futex_wait(&op_)) {
            return true;
        }
        done_ = true;
        has_err_ = op_.has_error;
        err_ = op_.result_err;
        return false;
    }

    [[nodiscard]] result_type await_resume() noexcept {
        if (done_) {
            return has_err_ ? cxx::Status(err_) : cxx::Status::ok();
        }
        op_.cancel_reg.unregister();
        if (op_.has_error) {
            return op_.result_err;
        }
        return cxx::Status::ok();
    }

private:
    NetLoop*               loop_ = nullptr;
    uint32_t*              futex_addr_ = nullptr;
    uint32_t               expected_val_ = 0u;
    cxx::coro::CancelToken cancel_{};
    IoOpNode               op_{};
    bool                   done_ = false;
    bool                   has_err_ = false;
    cxx::Error             err_ = cxx::Error::internal;
};

class [[nodiscard]] ReadFixedAwaiter : public cxx::coro::detail::EnvAwareTag {
public:
    using result_type = cxx::Expected<std::size_t, cxx::Error>;

    ReadFixedAwaiter(StreamSocket& s,
                     cxx::Span<std::byte> buf,
                     uint16_t fixed_buf_index,
                     cxx::coro::CancelToken cancel = {}) noexcept
        : stream_(&s),
          loop_(s.loop()),
          buf_(buf),
          fixed_buf_index_(fixed_buf_index),
          cancel_(cancel) {
        op_.kind = IoOpKind::read;
        op_.flags = kIoOpFlagFixedBuf;
        op_.pbuf_bgid = fixed_buf_index_;
        op_.buf_ptr = buf_.data();
        op_.buf_len = buf_.size();
    }

    ReadFixedAwaiter(const ReadFixedAwaiter&) = delete;
    ReadFixedAwaiter& operator=(const ReadFixedAwaiter&) = delete;
    ReadFixedAwaiter(ReadFixedAwaiter&& other) noexcept
        : stream_(other.stream_),
          loop_(other.loop_),
          buf_(other.buf_),
          fixed_buf_index_(other.fixed_buf_index_),
          cancel_(other.cancel_),
          op_(),
          done_(other.done_),
          has_err_(other.has_err_),
          err_(other.err_),
          bytes_(other.bytes_) {
        assert(other.op_.state.load(std::memory_order_relaxed) ==
               static_cast<uint8_t>(IoOpState::idle));
        op_.kind = IoOpKind::read;
        op_.flags = kIoOpFlagFixedBuf;
        op_.pbuf_bgid = fixed_buf_index_;
        op_.buf_ptr = buf_.data();
        op_.buf_len = buf_.size();
        other.stream_ = nullptr;
        other.loop_ = nullptr;
        other.done_ = false;
        other.has_err_ = false;
    }
    ReadFixedAwaiter& operator=(ReadFixedAwaiter&&) = delete;
    ~ReadFixedAwaiter() noexcept = default;

    void bind_parent_env(const cxx::coro::CoroEnv* env) noexcept {
        if (env != nullptr && !cancel_.valid()) {
            cancel_ = env->cancel;
        }
    }

    void set_cancel_token(cxx::coro::CancelToken tok) noexcept { cancel_ = tok; }
    [[nodiscard]] IoOpNode& op_node() noexcept { return op_; }
    [[nodiscard]] NetLoop*  loop() const noexcept { return stream_ ? stream_->loop() : loop_; }

    [[nodiscard]] bool await_ready() noexcept {
        if (stream_ == nullptr || !stream_->valid() ||
            (buf_.data() == nullptr && !buf_.empty())) {
            done_ = true;
            has_err_ = true;
            err_ = cxx::Error::invalid_arg;
            return true;
        }
        NetLoop* const loop = stream_->loop();
        loop_ = loop;
        if (loop->is_fork_poisoned()) {
            done_ = true;
            has_err_ = true;
            err_ = cxx::Error::fork_poisoned;
            return true;
        }
        if (cancel_.valid() && cancel_.is_cancelled()) {
            done_ = true;
            has_err_ = true;
            err_ = cancel_.reason();
            return true;
        }
        if (buf_.empty()) {
            done_ = true;
            bytes_ = 0u;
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
        op_.kind = IoOpKind::read;
        op_.flags = kIoOpFlagFixedBuf;
        op_.pbuf_bgid = fixed_buf_index_;
        op_.buf_ptr = buf_.data();
        op_.buf_len = buf_.size();
        op_.coro = h;
        op_.cancel_token = cancel_;
        if (loop->reactor().arm_op(slot_idx, slot_gen, &op_)) {
            return true;
        }
        done_ = true;
        has_err_ = op_.has_error;
        err_ = op_.result_err;
        bytes_ = op_.result_bytes;
        return false;
    }

    [[nodiscard]] result_type await_resume() noexcept {
        if (done_) {
            if (has_err_) {
                return err_;
            }
            return bytes_;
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
    uint16_t               fixed_buf_index_ = 0u;
    cxx::coro::CancelToken cancel_{};
    IoOpNode               op_{};
    bool                   done_ = false;
    bool                   has_err_ = false;
    cxx::Error             err_ = cxx::Error::internal;
    std::size_t            bytes_ = 0u;
};

struct UdpPbufRecvResult {
    std::size_t payload_offset = 0u;
    std::size_t payload_len = 0u;
    uint16_t    bid = 0u;
    SocketAddr  peer{};
    bool        truncated = false;
    bool        from_pbuf_ring = false;
};

class [[nodiscard]] UdpPbufRecvAwaiter : public cxx::coro::detail::EnvAwareTag {
public:
    using result_type = cxx::Expected<UdpPbufRecvResult, cxx::Error>;

    UdpPbufRecvAwaiter(UdpSocket& sock,
                       uint16_t bgid,
                       cxx::coro::CancelToken cancel = {}) noexcept
        : sock_(&sock),
          loop_(sock.loop()),
          bgid_(bgid),
          cancel_(cancel) {
        op_.kind = IoOpKind::recv_from;
        op_.flags = kIoOpFlagUsePbufRing;
        op_.pbuf_bgid = bgid_;
        op_.buf_ptr = nullptr;
        op_.buf_len = 0u;
        op_.addr_ptr = &peer_;
    }

    UdpPbufRecvAwaiter(const UdpPbufRecvAwaiter&) = delete;
    UdpPbufRecvAwaiter& operator=(const UdpPbufRecvAwaiter&) = delete;
    UdpPbufRecvAwaiter(UdpPbufRecvAwaiter&& other) noexcept
        : sock_(other.sock_),
          loop_(other.loop_),
          bgid_(other.bgid_),
          cancel_(other.cancel_),
          peer_(other.peer_),
          op_(),
          done_(other.done_),
          has_err_(other.has_err_),
          err_(other.err_),
          payload_offset_(other.payload_offset_),
          payload_len_(other.payload_len_),
          bid_(other.bid_),
          truncated_(other.truncated_),
          from_ring_(other.from_ring_) {
        assert(other.op_.state.load(std::memory_order_relaxed) ==
               static_cast<uint8_t>(IoOpState::idle));
        op_.kind = IoOpKind::recv_from;
        op_.flags = kIoOpFlagUsePbufRing;
        op_.pbuf_bgid = bgid_;
        op_.buf_ptr = nullptr;
        op_.buf_len = 0u;
        op_.addr_ptr = &peer_;
        other.sock_ = nullptr;
        other.loop_ = nullptr;
        other.done_ = false;
        other.has_err_ = false;
    }
    UdpPbufRecvAwaiter& operator=(UdpPbufRecvAwaiter&&) = delete;
    ~UdpPbufRecvAwaiter() noexcept = default;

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
            done_ = true;
            has_err_ = true;
            err_ = cxx::Error::invalid_arg;
            return true;
        }
        NetLoop* const loop = sock_->loop();
        loop_ = loop;
        if (loop->is_fork_poisoned()) {
            done_ = true;
            has_err_ = true;
            err_ = cxx::Error::fork_poisoned;
            return true;
        }
        if (cancel_.valid() && cancel_.is_cancelled()) {
            done_ = true;
            has_err_ = true;
            err_ = cancel_.reason();
            return true;
        }
        if (!loop->reactor().uring_capabilities().has_pbuf_ring) {
            done_ = true;
            has_err_ = true;
            err_ = cxx::Error::invalid_arg;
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
        op_.kind = IoOpKind::recv_from;
        op_.flags = kIoOpFlagUsePbufRing;
        op_.pbuf_bgid = bgid_;
        op_.buf_ptr = nullptr;
        op_.buf_len = 0u;
        op_.addr_ptr = &peer_;
        op_.coro = h;
        op_.cancel_token = cancel_;
        if (loop->reactor().arm_op(slot_idx, slot_gen, &op_)) {
            return true;
        }
        done_ = true;
        has_err_ = op_.has_error;
        err_ = op_.result_err;
        payload_offset_ = op_.result_payload_offset;
        payload_len_ = op_.result_bytes;
        bid_ = op_.result_buf_id;
        truncated_ = (op_.result_flags & kIoResultFlagTruncated) != 0u;
        from_ring_ = (op_.result_flags & kIoResultFlagBufSelected) != 0u;
        return false;
    }

    [[nodiscard]] result_type await_resume() noexcept {
        if (done_) {
            if (has_err_) {
                return err_;
            }
            return UdpPbufRecvResult{
                payload_offset_,
                payload_len_,
                bid_,
                peer_,
                truncated_,
                from_ring_,
            };
        }
        op_.cancel_reg.unregister();
        if (op_.has_error) {
            return op_.result_err;
        }
        return UdpPbufRecvResult{
            op_.result_payload_offset,
            op_.result_bytes,
            op_.result_buf_id,
            peer_,
            (op_.result_flags & kIoResultFlagTruncated) != 0u,
            (op_.result_flags & kIoResultFlagBufSelected) != 0u,
        };
    }

private:
    UdpSocket*             sock_ = nullptr;
    NetLoop*               loop_ = nullptr;
    uint16_t               bgid_ = 0u;
    cxx::coro::CancelToken cancel_{};
    SocketAddr             peer_{};
    IoOpNode               op_{};
    bool                   done_ = false;
    bool                   has_err_ = false;
    cxx::Error             err_ = cxx::Error::internal;
    std::size_t            payload_offset_ = 0u;
    std::size_t            payload_len_ = 0u;
    uint16_t               bid_ = 0u;
    bool                   truncated_ = false;
    bool                   from_ring_ = false;
};

template <> struct IsNetIoAwaiterImpl<PbufReadAwaiter>    : std::true_type {};
template <> struct IsNetIoAwaiterImpl<WriteZcAwaiter>     : std::true_type {};
template <> struct IsNetIoAwaiterImpl<FutexWaitAwaiter>   : std::true_type {};
template <> struct IsNetIoAwaiterImpl<ReadFixedAwaiter>   : std::true_type {};
template <> struct IsNetIoAwaiterImpl<UdpPbufRecvAwaiter> : std::true_type {};

[[nodiscard]] inline WriteZcAwaiter async_write_zc(
    StreamSocket& stream,
    cxx::Span<const std::byte> buf,
    cxx::coro::CancelToken cancel = {}) noexcept {
    return WriteZcAwaiter(stream, buf, cancel);
}

[[nodiscard]] inline WriteZcAwaiter async_write_zc_fixed(
    StreamSocket& stream,
    cxx::Span<const std::byte> buf,
    uint16_t fixed_buf_index,
    cxx::coro::CancelToken cancel = {}) noexcept {
    return WriteZcAwaiter(stream, buf, fixed_buf_index, cancel);
}

[[nodiscard]] inline ReadFixedAwaiter async_read_fixed(
    StreamSocket& stream,
    cxx::Span<std::byte> buf,
    uint16_t fixed_buf_index,
    cxx::coro::CancelToken cancel = {}) noexcept {
    return ReadFixedAwaiter(stream, buf, fixed_buf_index, cancel);
}

[[nodiscard]] inline UdpPbufRecvAwaiter async_recv_udp_pbuf(
    UdpSocket& sock,
    uint16_t bgid,
    cxx::coro::CancelToken cancel = {}) noexcept {
    return UdpPbufRecvAwaiter(sock, bgid, cancel);
}

[[nodiscard]] inline FutexWaitAwaiter async_futex_wait(
    NetLoop& loop,
    uint32_t* futex_addr,
    uint32_t expected_val,
    cxx::coro::CancelToken cancel = {}) noexcept {
    return FutexWaitAwaiter(loop, futex_addr, expected_val, cancel);
}

template <std::size_t SlabBytes, std::size_t RingEntries>
[[nodiscard]] inline cxx::coro::ExpectedTask<LeasedBuf> async_read_pbuf_leased(
    StreamSocket& stream,
    NetLoop& loop,
    cxx::GateRef gate,
    ProvidedBufRing<SlabBytes, RingEntries>& ring,
    cxx::LaneClass cls,
    int64_t est_bytes,
    cxx::OpAttrs attrs = {},
    cxx::coro::CancelToken cancel = {}) noexcept {
    if (est_bytes <= 0 || static_cast<std::size_t>(est_bytes) > SlabBytes) {
        co_return cxx::Error::invalid_arg;
    }
    if (!ring.is_registered() || !loop.reactor().uring_capabilities().has_pbuf_ring) {
        co_return cxx::Error::invalid_arg;
    }

    cxx::Lease lease{};
    auto probe = gate.try_acquire(cls, est_bytes, 0u, {});
    if (probe.has_value()) {
        lease = std::move(*probe);
    } else if (probe.error() == cxx::Error::busy) {
        (void)stream.suspend_read();
        auto acq = co_await cxx::coro::acquire(
            gate, cls, est_bytes, loop.cq_dispatcher(), attrs, cancel,
            0u, {}, /*try_fast_path=*/false);
        if (!acq) {
            if (acq.error() != cxx::Error::overloaded) {
                (void)stream.resume_read();
            }
            co_return acq.error();
        }
        lease = std::move(*acq);
    } else {
        if (probe.error() == cxx::Error::overloaded) {
            (void)stream.suspend_read();
        }
        co_return probe.error();
    }

    (void)stream.resume_read();
    auto pr = co_await PbufReadAwaiter(
        stream, ring.bgid(), static_cast<std::size_t>(est_bytes), cancel);
    if (!pr) {
        co_return pr.error();
    }
    if (pr->bytes == 0u) {
        if (pr->from_pbuf_ring) {
            ring.release_raw(pr->bid);
        }
        (void)lease.reset();
        co_return LeasedBuf{};
    }
    if (!pr->from_pbuf_ring) {
        (void)lease.reset();
        co_return cxx::Error::invalid_arg;
    }

    LeasedBuf buf = ring.make_leased_buf(pr->bid, pr->bytes, std::move(lease));
    if (static_cast<int64_t>(pr->bytes) < est_bytes) {
        (void)buf.shrink_lease(static_cast<int64_t>(pr->bytes));
    }
    co_return std::move(buf);
}

} // namespace net
} // namespace sluice

#endif // SLUICE_NET_IO_URING_ZC_HPP
