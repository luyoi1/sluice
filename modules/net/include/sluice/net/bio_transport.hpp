#ifndef SLUICE_NET_BIO_TRANSPORT_HPP
#define SLUICE_NET_BIO_TRANSPORT_HPP

#include <sluice/cxx/coro.hpp>
#include <sluice/cxx/expected.hpp>
#include <sluice/cxx/span.hpp>
#include <sluice/net/config.hpp>
#include <sluice/net/stream_socket.hpp>

#include <concepts>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <type_traits>
#include <utility>

namespace sluice {
namespace net {

/**
 * C++20 Concept satisfied by StreamSocket (TcpStream / UdsStream) and
 * BioTransportAdapter<BioCodec, UnderlyingStream>.
 * Zero virtual dispatch, zero RTTI, zero external crypto dependencies.
 */
template <typename S>
concept AsyncByteStream = requires(
    S& s,
    const S& cs,
    cxx::Span<std::byte> rbuf,
    cxx::Span<const std::byte> wbuf,
    cxx::Span<const IoVec> iovs,
    cxx::coro::CancelToken cancel) {
    { cs.valid() } noexcept -> std::convertible_to<bool>;
    { s.try_read(rbuf) } noexcept -> std::same_as<cxx::Expected<std::size_t, cxx::Error>>;
    { s.try_write(wbuf) } noexcept -> std::same_as<cxx::Expected<std::size_t, cxx::Error>>;
    { s.shutdown_write() } noexcept -> std::same_as<cxx::Status>;
    { s.async_read(rbuf, cancel) } noexcept;
    { s.async_write(wbuf, cancel) } noexcept;
    { s.async_writev(iovs, cancel) } noexcept;
};

static_assert(AsyncByteStream<StreamSocket>,
              "StreamSocket must satisfy AsyncByteStream concept");

/**
 * Memory-BIO codec contract for external TLS engines (OpenSSL BIO_pair,
 * BoringSSL, mbedTLS, rustls-ffi) without linking any crypto library into Sluice.
 */
struct BioStepResult {
    std::size_t bytes = 0u;      // Plaintext bytes encrypted/decrypted
    bool        want_read = false;  // Codec needs more peer ciphertext fed via feed_ciphertext()
    bool        want_write = false; // Codec produced ciphertext pending drain via take_pending_ciphertext()
    bool        eof = false;        // Clean close_notify / EOF observed
};

template <typename C>
concept BioCodec = requires(
    C& c,
    const C& cs,
    cxx::Span<const std::byte> in_bytes,
    cxx::Span<std::byte> out_bytes) {
    { cs.needs_handshake() } noexcept -> std::convertible_to<bool>;
    { c.handshake_step() } noexcept -> std::same_as<cxx::Expected<BioStepResult, cxx::Error>>;
    { c.encrypt_write(in_bytes) } noexcept -> std::same_as<cxx::Expected<BioStepResult, cxx::Error>>;
    { c.decrypt_read(out_bytes) } noexcept -> std::same_as<cxx::Expected<BioStepResult, cxx::Error>>;
    { c.feed_ciphertext(in_bytes) } noexcept -> std::same_as<cxx::Expected<std::size_t, cxx::Error>>;
    { c.take_pending_ciphertext(out_bytes) } noexcept -> std::same_as<std::size_t>;
    { c.shutdown_notify() } noexcept -> std::same_as<cxx::Status>;
};

/**
 * Zero-dependency Memory-BIO transport adapter over any AsyncByteStream.
 * Drives user-supplied BioCodec with member-bounded staging buffers (0 heap
 * allocations on hot path, 0 multi-KiB coroutine-frame buffers,
 * -fno-exceptions -fno-rtti clean).
 *
 * Concurrency & lifetime contract:
 * - Single-owner full-duplex: at most one in-flight async_read and one in-flight
 *   async_write* concurrently on the single reactor thread.
 * - Address stability: the BioTransportAdapter instance MUST remain at a fixed
 *   memory address while any async_* operation is suspended (tx_stage_ and
 *   rx_stage_ are member buffers referenced across suspension points).
 * - Handshake before concurrent full-duplex: callers MUST complete an explicit
 *   co_await async_handshake() before issuing concurrent async_read and
 *   async_write* operations (do not race un-handshaked concurrent read/write).
 *
 * Ciphertext zero-loss invariant:
 * Residual ciphertext in tx_stage_[tx_off_..tx_len_] from a partial write or EAGAIN
 * is ALWAYS drained before pulling fresh bytes from codec_->take_pending_ciphertext().
 */
template <BioCodec Codec, AsyncByteStream UnderlyingStream = StreamSocket, std::size_t StageBytes = 4096u>
class BioTransportAdapter {
    static_assert(StageBytes >= 256u && StageBytes <= 65536u,
                  "StageBytes must be in [256, 65536]");

public:
    BioTransportAdapter(UnderlyingStream& stream, Codec& codec) noexcept
        : stream_(&stream), codec_(&codec) {}

    BioTransportAdapter(const BioTransportAdapter&) = delete;
    BioTransportAdapter& operator=(const BioTransportAdapter&) = delete;
    BioTransportAdapter(BioTransportAdapter&&) noexcept = default;
    BioTransportAdapter& operator=(BioTransportAdapter&&) noexcept = default;
    ~BioTransportAdapter() noexcept = default;

    [[nodiscard]] bool valid() const noexcept {
        return stream_ != nullptr && codec_ != nullptr && stream_->valid();
    }

    [[nodiscard]] UnderlyingStream* underlying() noexcept { return stream_; }
    [[nodiscard]] const UnderlyingStream* underlying() const noexcept { return stream_; }
    [[nodiscard]] Codec* codec() noexcept { return codec_; }
    [[nodiscard]] std::size_t pending_tx_bytes() const noexcept { return tx_len_ - tx_off_; }

    [[nodiscard]] cxx::Status suspend_read() noexcept {
        if (!valid()) {
            return cxx::Error::invalid_arg;
        }
        if constexpr (requires(UnderlyingStream& s) { s.suspend_read(); }) {
            return stream_->suspend_read();
        } else {
            return cxx::Status::ok();
        }
    }

    [[nodiscard]] cxx::Status resume_read() noexcept {
        if (!valid()) {
            return cxx::Error::invalid_arg;
        }
        if constexpr (requires(UnderlyingStream& s) { s.resume_read(); }) {
            return stream_->resume_read();
        } else {
            return cxx::Status::ok();
        }
    }

    [[nodiscard]] cxx::Status close() noexcept {
        if (stream_ == nullptr) {
            return cxx::Status::ok();
        }
        if constexpr (requires(UnderlyingStream& s) { s.close(); }) {
            return stream_->close();
        } else {
            return cxx::Status::ok();
        }
    }

    [[nodiscard]] auto async_wait_readable(cxx::coro::CancelToken cancel = {}) noexcept
        requires requires(UnderlyingStream& s, cxx::coro::CancelToken c) { s.async_wait_readable(c); } {
        return stream_->async_wait_readable(cancel);
    }

    // Non-blocking best-effort plaintext read (returns Error::busy when more ciphertext is needed).
    [[nodiscard]] cxx::Expected<std::size_t, cxx::Error> try_read(
        cxx::Span<std::byte> dst) noexcept {
        if (!valid()) {
            return cxx::Error::invalid_arg;
        }
        if (dst.empty()) {
            return std::size_t{0u};
        }
        if (codec_->needs_handshake()) {
            return cxx::Error::busy;
        }
        auto dr = codec_->decrypt_read(dst);
        if (!dr) {
            return dr.error();
        }
        if (dr->bytes > 0u || dr->eof) {
            return dr->bytes;
        }
        return cxx::Error::busy;
    }

    // Non-blocking best-effort plaintext write + opportunistic ciphertext flush.
    [[nodiscard]] cxx::Expected<std::size_t, cxx::Error> try_write(
        cxx::Span<const std::byte> src) noexcept {
        if (!valid()) {
            return cxx::Error::invalid_arg;
        }
        if (src.empty()) {
            return std::size_t{0u};
        }
        if (codec_->needs_handshake()) {
            return cxx::Error::busy;
        }
        auto er = codec_->encrypt_write(src);
        if (!er) {
            return er.error();
        }
        (void)try_flush_pending();
        if (er->bytes == 0u) {
            return cxx::Error::busy;
        }
        return er->bytes;
    }

    [[nodiscard]] cxx::Status shutdown_write() noexcept {
        if (!valid()) {
            return cxx::Error::invalid_arg;
        }
        const cxx::Status st = codec_->shutdown_notify();
        if (!st) {
            return st;
        }
        shutdown_pending_ = true;
        return try_flush_pending();
    }

    template <typename Arena>
    [[nodiscard]] cxx::coro::ExpectedTask<void> async_flush(
        std::allocator_arg_t, Arena& arena,
        cxx::coro::CancelToken cancel = {}) noexcept {
        if (!valid()) {
            co_return cxx::Error::invalid_arg;
        }
        co_return co_await async_flush_pending(std::allocator_arg, arena, cancel);
    }

    template <typename Arena>
    [[nodiscard]] cxx::coro::ExpectedTask<void> async_handshake(
        std::allocator_arg_t, Arena& arena,
        cxx::coro::CancelToken cancel = {}) noexcept {
        if (!valid()) {
            co_return cxx::Error::invalid_arg;
        }
        while (codec_->needs_handshake()) {
            if (cancel.valid() && cancel.is_cancelled()) {
                co_return cancel.reason();
            }
            auto step = codec_->handshake_step();
            if (!step) {
                co_return step.error();
            }
            const cxx::Status fl = co_await async_flush_pending(std::allocator_arg, arena, cancel);
            if (!fl) {
                co_return fl.error();
            }
            if (!codec_->needs_handshake()) {
                break;
            }
            if (step->want_read) {
                auto rr = co_await stream_->async_read(cxx::Span<std::byte>(rx_stage_, StageBytes), cancel);
                if (!rr) {
                    co_return rr.error();
                }
                if (*rr == 0u) {
                    co_return cxx::Error::cancelled;
                }
                std::size_t fed = 0u;
                while (fed < *rr) {
                    auto fr = codec_->feed_ciphertext(
                        cxx::Span<const std::byte>(rx_stage_ + fed, *rr - fed));
                    if (!fr) {
                        co_return fr.error();
                    }
                    if (*fr == 0u) {
                        co_return cxx::Error::internal;
                    }
                    fed += *fr;
                }
            }
        }
        co_return {};
    }

    template <typename Arena>
    [[nodiscard]] cxx::coro::ExpectedTask<std::size_t> async_read(
        std::allocator_arg_t, Arena& arena,
        cxx::Span<std::byte> dst,
        cxx::coro::CancelToken cancel = {}) noexcept {
        if (!valid()) {
            co_return cxx::Error::invalid_arg;
        }
        if (dst.empty()) {
            co_return std::size_t{0u};
        }
        if (codec_->needs_handshake()) {
            auto hs = co_await async_handshake(std::allocator_arg, arena, cancel);
            if (!hs) {
                co_return hs.error();
            }
        }
        for (;;) {
            if (cancel.valid() && cancel.is_cancelled()) {
                co_return cancel.reason();
            }
            auto dr = codec_->decrypt_read(dst);
            if (!dr) {
                co_return dr.error();
            }
            if (dr->want_write) {
                const cxx::Status fl = co_await async_flush_pending(std::allocator_arg, arena, cancel);
                if (!fl) {
                    co_return fl.error();
                }
            }
            if (dr->bytes > 0u || dr->eof) {
                co_return dr->bytes;
            }
            auto rr = co_await stream_->async_read(cxx::Span<std::byte>(rx_stage_, StageBytes), cancel);
            if (!rr) {
                co_return rr.error();
            }
            if (*rr == 0u) {
                co_return std::size_t{0u};
            }
            std::size_t fed = 0u;
            while (fed < *rr) {
                auto fr = codec_->feed_ciphertext(
                    cxx::Span<const std::byte>(rx_stage_ + fed, *rr - fed));
                if (!fr) {
                    co_return fr.error();
                }
                if (*fr == 0u) {
                    co_return cxx::Error::internal;
                }
                fed += *fr;
            }
        }
    }

    template <typename Arena>
    [[nodiscard]] cxx::coro::ExpectedTask<std::size_t> async_write(
        std::allocator_arg_t, Arena& arena,
        cxx::Span<const std::byte> src,
        cxx::coro::CancelToken cancel = {}) noexcept {
        if (!valid()) {
            co_return cxx::Error::invalid_arg;
        }
        if (src.empty()) {
            co_return std::size_t{0u};
        }
        if (codec_->needs_handshake()) {
            auto hs = co_await async_handshake(std::allocator_arg, arena, cancel);
            if (!hs) {
                co_return hs.error();
            }
        }
        auto er = codec_->encrypt_write(src);
        if (!er) {
            co_return er.error();
        }
        const cxx::Status fl = co_await async_flush_pending(std::allocator_arg, arena, cancel);
        if (!fl) {
            co_return fl.error();
        }
        if (er->bytes == 0u && er->want_write) {
            er = codec_->encrypt_write(src);
            if (!er) {
                co_return er.error();
            }
            const cxx::Status fl2 = co_await async_flush_pending(std::allocator_arg, arena, cancel);
            if (!fl2) {
                co_return fl2.error();
            }
        }
        co_return er->bytes;
    }

    template <typename Arena>
    [[nodiscard]] cxx::coro::ExpectedTask<std::size_t> async_write_all(
        std::allocator_arg_t, Arena& arena,
        cxx::Span<const std::byte> src,
        cxx::coro::CancelToken cancel = {}) noexcept {
        std::size_t off = 0u;
        while (off < src.size()) {
            auto wr = co_await async_write(std::allocator_arg, arena, src.subspan(off), cancel);
            if (!wr) {
                co_return wr.error();
            }
            if (*wr == 0u) {
                co_return cxx::Error::cancelled;
            }
            off += *wr;
        }
        co_return off;
    }

    template <typename Arena>
    [[nodiscard]] cxx::coro::ExpectedTask<std::size_t> async_writev(
        std::allocator_arg_t, Arena& arena,
        cxx::Span<const IoVec> iovs,
        cxx::coro::CancelToken cancel = {}) noexcept {
        if (!valid() || !validate_iovs(iovs)) {
            co_return cxx::Error::invalid_arg;
        }
        std::size_t idx = 0u;
        std::size_t off = 0u;
        skip_empty_iovs(iovs, idx, off);
        if (idx >= iovs.size()) {
            co_return std::size_t{0u};
        }
        if (codec_->needs_handshake()) {
            auto hs = co_await async_handshake(std::allocator_arg, arena, cancel);
            if (!hs) {
                co_return hs.error();
            }
        }
        if (cancel.valid() && cancel.is_cancelled()) {
            co_return cancel.reason();
        }
        const std::size_t rem = iovs[idx].len - off;
        if (!has_multiple_nonempty_iovs(iovs, idx) || rem >= StageBytes) {
            co_return co_await async_write(
                std::allocator_arg, arena,
                cxx::Span<const std::byte>(
                    static_cast<const std::byte*>(iovs[idx].base) + off, rem),
                cancel);
        }
        const cxx::Status pre_fl = co_await async_flush_pending(std::allocator_arg, arena, cancel);
        if (!pre_fl) {
            co_return pre_fl.error();
        }
        const std::size_t coalesced = fill_coalesced_tx_stage(iovs, idx, off);
        auto er = codec_->encrypt_write(cxx::Span<const std::byte>(tx_stage_, coalesced));
        if (!er) {
            co_return er.error();
        }
        if (er->bytes == 0u && er->want_write) {
            const cxx::Status retry_fl = co_await async_flush_pending(
                std::allocator_arg, arena, cancel);
            if (!retry_fl) {
                co_return retry_fl.error();
            }
            const std::size_t refilled = fill_coalesced_tx_stage(iovs, idx, off);
            er = codec_->encrypt_write(cxx::Span<const std::byte>(tx_stage_, refilled));
            if (!er) {
                co_return er.error();
            }
        }
        const cxx::Status post_fl = co_await async_flush_pending(std::allocator_arg, arena, cancel);
        if (!post_fl) {
            co_return post_fl.error();
        }
        co_return er->bytes;
    }

    template <typename Arena>
    [[nodiscard]] cxx::coro::ExpectedTask<std::size_t> async_writev_all(
        std::allocator_arg_t, Arena& arena,
        cxx::Span<const IoVec> iovs,
        cxx::coro::CancelToken cancel = {}) noexcept {
        if (!valid() || !validate_iovs(iovs)) {
            co_return cxx::Error::invalid_arg;
        }
        std::size_t idx = 0u;
        std::size_t off = 0u;
        skip_empty_iovs(iovs, idx, off);
        if (idx >= iovs.size()) {
            co_return std::size_t{0u};
        }
        if (codec_->needs_handshake()) {
            auto hs = co_await async_handshake(std::allocator_arg, arena, cancel);
            if (!hs) {
                co_return hs.error();
            }
        }
        std::size_t total = 0u;
        while (idx < iovs.size()) {
            if (cancel.valid() && cancel.is_cancelled()) {
                co_return cancel.reason();
            }
            std::size_t written = 0u;
            const std::size_t rem = iovs[idx].len - off;
            if (!has_multiple_nonempty_iovs(iovs, idx) || rem >= StageBytes) {
                auto wr = co_await async_write(
                    std::allocator_arg, arena,
                    cxx::Span<const std::byte>(
                        static_cast<const std::byte*>(iovs[idx].base) + off, rem),
                    cancel);
                if (!wr) {
                    co_return wr.error();
                }
                written = *wr;
            } else {
                const cxx::Status pre_fl = co_await async_flush_pending(
                    std::allocator_arg, arena, cancel);
                if (!pre_fl) {
                    co_return pre_fl.error();
                }
                const std::size_t coalesced = fill_coalesced_tx_stage(iovs, idx, off);
                auto er = codec_->encrypt_write(cxx::Span<const std::byte>(tx_stage_, coalesced));
                if (!er) {
                    co_return er.error();
                }
                if (er->bytes == 0u && er->want_write) {
                    const cxx::Status retry_fl = co_await async_flush_pending(
                        std::allocator_arg, arena, cancel);
                    if (!retry_fl) {
                        co_return retry_fl.error();
                    }
                    const std::size_t refilled = fill_coalesced_tx_stage(iovs, idx, off);
                    er = codec_->encrypt_write(cxx::Span<const std::byte>(tx_stage_, refilled));
                    if (!er) {
                        co_return er.error();
                    }
                }
                const cxx::Status post_fl = co_await async_flush_pending(
                    std::allocator_arg, arena, cancel);
                if (!post_fl) {
                    co_return post_fl.error();
                }
                written = er->bytes;
            }
            if (written == 0u) {
                co_return cxx::Error::cancelled;
            }
            total += written;
            advance_iov_cursor(iovs, idx, off, written);
        }
        co_return total;
    }

#if SLUICE_CXX_CORO_DEFAULT_HEAP_ENABLED
    [[nodiscard]] cxx::coro::ExpectedTask<void> async_flush(
        cxx::coro::CancelToken cancel = {}) noexcept {
        if (!valid()) {
            co_return cxx::Error::invalid_arg;
        }
        co_return co_await async_flush_pending(cancel);
    }

    [[nodiscard]] cxx::coro::ExpectedTask<void> async_handshake(
        cxx::coro::CancelToken cancel = {}) noexcept {
        if (!valid()) {
            co_return cxx::Error::invalid_arg;
        }
        while (codec_->needs_handshake()) {
            if (cancel.valid() && cancel.is_cancelled()) {
                co_return cancel.reason();
            }
            auto step = codec_->handshake_step();
            if (!step) {
                co_return step.error();
            }
            const cxx::Status fl = co_await async_flush_pending(cancel);
            if (!fl) {
                co_return fl.error();
            }
            if (!codec_->needs_handshake()) {
                break;
            }
            if (step->want_read) {
                auto rr = co_await stream_->async_read(cxx::Span<std::byte>(rx_stage_, StageBytes), cancel);
                if (!rr) {
                    co_return rr.error();
                }
                if (*rr == 0u) {
                    co_return cxx::Error::cancelled;
                }
                std::size_t fed = 0u;
                while (fed < *rr) {
                    auto fr = codec_->feed_ciphertext(
                        cxx::Span<const std::byte>(rx_stage_ + fed, *rr - fed));
                    if (!fr) {
                        co_return fr.error();
                    }
                    if (*fr == 0u) {
                        co_return cxx::Error::internal;
                    }
                    fed += *fr;
                }
            }
        }
        co_return {};
    }

    [[nodiscard]] cxx::coro::ExpectedTask<std::size_t> async_read(
        cxx::Span<std::byte> dst,
        cxx::coro::CancelToken cancel = {}) noexcept {
        if (!valid()) {
            co_return cxx::Error::invalid_arg;
        }
        if (dst.empty()) {
            co_return std::size_t{0u};
        }
        if (codec_->needs_handshake()) {
            auto hs = co_await async_handshake(cancel);
            if (!hs) {
                co_return hs.error();
            }
        }
        for (;;) {
            if (cancel.valid() && cancel.is_cancelled()) {
                co_return cancel.reason();
            }
            auto dr = codec_->decrypt_read(dst);
            if (!dr) {
                co_return dr.error();
            }
            if (dr->want_write) {
                const cxx::Status fl = co_await async_flush_pending(cancel);
                if (!fl) {
                    co_return fl.error();
                }
            }
            if (dr->bytes > 0u || dr->eof) {
                co_return dr->bytes;
            }
            auto rr = co_await stream_->async_read(cxx::Span<std::byte>(rx_stage_, StageBytes), cancel);
            if (!rr) {
                co_return rr.error();
            }
            if (*rr == 0u) {
                co_return std::size_t{0u};
            }
            std::size_t fed = 0u;
            while (fed < *rr) {
                auto fr = codec_->feed_ciphertext(
                    cxx::Span<const std::byte>(rx_stage_ + fed, *rr - fed));
                if (!fr) {
                    co_return fr.error();
                }
                if (*fr == 0u) {
                    co_return cxx::Error::internal;
                }
                fed += *fr;
            }
        }
    }

    [[nodiscard]] cxx::coro::ExpectedTask<std::size_t> async_write(
        cxx::Span<const std::byte> src,
        cxx::coro::CancelToken cancel = {}) noexcept {
        if (!valid()) {
            co_return cxx::Error::invalid_arg;
        }
        if (src.empty()) {
            co_return std::size_t{0u};
        }
        if (codec_->needs_handshake()) {
            auto hs = co_await async_handshake(cancel);
            if (!hs) {
                co_return hs.error();
            }
        }
        auto er = codec_->encrypt_write(src);
        if (!er) {
            co_return er.error();
        }
        const cxx::Status fl = co_await async_flush_pending(cancel);
        if (!fl) {
            co_return fl.error();
        }
        if (er->bytes == 0u && er->want_write) {
            er = codec_->encrypt_write(src);
            if (!er) {
                co_return er.error();
            }
            const cxx::Status fl2 = co_await async_flush_pending(cancel);
            if (!fl2) {
                co_return fl2.error();
            }
        }
        co_return er->bytes;
    }

    [[nodiscard]] cxx::coro::ExpectedTask<std::size_t> async_write_all(
        cxx::Span<const std::byte> src,
        cxx::coro::CancelToken cancel = {}) noexcept {
        std::size_t off = 0u;
        while (off < src.size()) {
            auto wr = co_await async_write(src.subspan(off), cancel);
            if (!wr) {
                co_return wr.error();
            }
            if (*wr == 0u) {
                co_return cxx::Error::cancelled;
            }
            off += *wr;
        }
        co_return off;
    }

    [[nodiscard]] cxx::coro::ExpectedTask<std::size_t> async_writev(
        cxx::Span<const IoVec> iovs,
        cxx::coro::CancelToken cancel = {}) noexcept {
        if (!valid() || !validate_iovs(iovs)) {
            co_return cxx::Error::invalid_arg;
        }
        std::size_t idx = 0u;
        std::size_t off = 0u;
        skip_empty_iovs(iovs, idx, off);
        if (idx >= iovs.size()) {
            co_return std::size_t{0u};
        }
        if (codec_->needs_handshake()) {
            auto hs = co_await async_handshake(cancel);
            if (!hs) {
                co_return hs.error();
            }
        }
        if (cancel.valid() && cancel.is_cancelled()) {
            co_return cancel.reason();
        }
        const std::size_t rem = iovs[idx].len - off;
        if (!has_multiple_nonempty_iovs(iovs, idx) || rem >= StageBytes) {
            co_return co_await async_write(
                cxx::Span<const std::byte>(
                    static_cast<const std::byte*>(iovs[idx].base) + off, rem),
                cancel);
        }
        const cxx::Status pre_fl = co_await async_flush_pending(cancel);
        if (!pre_fl) {
            co_return pre_fl.error();
        }
        const std::size_t coalesced = fill_coalesced_tx_stage(iovs, idx, off);
        auto er = codec_->encrypt_write(cxx::Span<const std::byte>(tx_stage_, coalesced));
        if (!er) {
            co_return er.error();
        }
        if (er->bytes == 0u && er->want_write) {
            const cxx::Status retry_fl = co_await async_flush_pending(cancel);
            if (!retry_fl) {
                co_return retry_fl.error();
            }
            const std::size_t refilled = fill_coalesced_tx_stage(iovs, idx, off);
            er = codec_->encrypt_write(cxx::Span<const std::byte>(tx_stage_, refilled));
            if (!er) {
                co_return er.error();
            }
        }
        const cxx::Status post_fl = co_await async_flush_pending(cancel);
        if (!post_fl) {
            co_return post_fl.error();
        }
        co_return er->bytes;
    }

    [[nodiscard]] cxx::coro::ExpectedTask<std::size_t> async_writev_all(
        cxx::Span<const IoVec> iovs,
        cxx::coro::CancelToken cancel = {}) noexcept {
        if (!valid() || !validate_iovs(iovs)) {
            co_return cxx::Error::invalid_arg;
        }
        std::size_t idx = 0u;
        std::size_t off = 0u;
        skip_empty_iovs(iovs, idx, off);
        if (idx >= iovs.size()) {
            co_return std::size_t{0u};
        }
        if (codec_->needs_handshake()) {
            auto hs = co_await async_handshake(cancel);
            if (!hs) {
                co_return hs.error();
            }
        }
        std::size_t total = 0u;
        while (idx < iovs.size()) {
            if (cancel.valid() && cancel.is_cancelled()) {
                co_return cancel.reason();
            }
            std::size_t written = 0u;
            const std::size_t rem = iovs[idx].len - off;
            if (!has_multiple_nonempty_iovs(iovs, idx) || rem >= StageBytes) {
                auto wr = co_await async_write(
                    cxx::Span<const std::byte>(
                        static_cast<const std::byte*>(iovs[idx].base) + off, rem),
                    cancel);
                if (!wr) {
                    co_return wr.error();
                }
                written = *wr;
            } else {
                const cxx::Status pre_fl = co_await async_flush_pending(cancel);
                if (!pre_fl) {
                    co_return pre_fl.error();
                }
                const std::size_t coalesced = fill_coalesced_tx_stage(iovs, idx, off);
                auto er = codec_->encrypt_write(cxx::Span<const std::byte>(tx_stage_, coalesced));
                if (!er) {
                    co_return er.error();
                }
                if (er->bytes == 0u && er->want_write) {
                    const cxx::Status retry_fl = co_await async_flush_pending(cancel);
                    if (!retry_fl) {
                        co_return retry_fl.error();
                    }
                    const std::size_t refilled = fill_coalesced_tx_stage(iovs, idx, off);
                    er = codec_->encrypt_write(cxx::Span<const std::byte>(tx_stage_, refilled));
                    if (!er) {
                        co_return er.error();
                    }
                }
                const cxx::Status post_fl = co_await async_flush_pending(cancel);
                if (!post_fl) {
                    co_return post_fl.error();
                }
                written = er->bytes;
            }
            if (written == 0u) {
                co_return cxx::Error::cancelled;
            }
            total += written;
            advance_iov_cursor(iovs, idx, off, written);
        }
        co_return total;
    }
#endif

private:
    [[nodiscard]] static bool validate_iovs(cxx::Span<const IoVec> iovs) noexcept {
        for (std::size_t i = 0u; i < iovs.size(); ++i) {
            if (iovs[i].len > 0u && iovs[i].base == nullptr) {
                return false;
            }
        }
        return true;
    }

    static void skip_empty_iovs(
        cxx::Span<const IoVec> iovs, std::size_t& idx, std::size_t& off) noexcept {
        while (idx < iovs.size() && off >= iovs[idx].len) {
            ++idx;
            off = 0u;
        }
    }

    static void advance_iov_cursor(
        cxx::Span<const IoVec> iovs, std::size_t& idx, std::size_t& off, std::size_t n) noexcept {
        while (n > 0u && idx < iovs.size()) {
            const std::size_t rem = (off < iovs[idx].len) ? (iovs[idx].len - off) : 0u;
            if (rem == 0u) {
                ++idx;
                off = 0u;
                continue;
            }
            if (n < rem) {
                off += n;
                n = 0u;
            } else {
                n -= rem;
                ++idx;
                off = 0u;
            }
        }
        skip_empty_iovs(iovs, idx, off);
    }

    [[nodiscard]] static bool has_multiple_nonempty_iovs(
        cxx::Span<const IoVec> iovs, std::size_t idx) noexcept {
        for (std::size_t i = idx + 1u; i < iovs.size(); ++i) {
            if (iovs[i].len > 0u) {
                return true;
            }
        }
        return false;
    }

    [[nodiscard]] std::size_t fill_coalesced_tx_stage(
        cxx::Span<const IoVec> iovs, std::size_t idx, std::size_t off) noexcept {
        std::size_t coalesced = 0u;
        std::size_t cur_idx = idx;
        std::size_t cur_off = off;
        while (cur_idx < iovs.size() && coalesced < StageBytes) {
            const std::size_t len = iovs[cur_idx].len;
            if (cur_off >= len) {
                ++cur_idx;
                cur_off = 0u;
                continue;
            }
            const std::size_t rem = len - cur_off;
            const std::size_t space = StageBytes - coalesced;
            const std::size_t take = (rem < space) ? rem : space;
            if (take > 0u) {
                std::memcpy(tx_stage_ + coalesced,
                            static_cast<const std::byte*>(iovs[cur_idx].base) + cur_off,
                            take);
                coalesced += take;
            }
            cur_off += take;
            if (cur_off >= len) {
                ++cur_idx;
                cur_off = 0u;
            }
        }
        return coalesced;
    }
    cxx::Status try_flush_pending() noexcept {
        for (;;) {
            if (tx_off_ < tx_len_) {
                auto wr = stream_->try_write(
                    cxx::Span<const std::byte>(tx_stage_ + tx_off_, tx_len_ - tx_off_));
                if (!wr.has_value() || *wr == 0u) {
                    return cxx::Status::ok();
                }
                tx_off_ += *wr;
                if (tx_off_ < tx_len_) {
                    return cxx::Status::ok();
                }
                tx_off_ = 0u;
                tx_len_ = 0u;
            }
            const std::size_t n = codec_->take_pending_ciphertext(
                cxx::Span<std::byte>(tx_stage_, StageBytes));
            if (n == 0u) {
                if (shutdown_pending_) {
                    shutdown_pending_ = false;
                    return stream_->shutdown_write();
                }
                return cxx::Status::ok();
            }
            tx_off_ = 0u;
            tx_len_ = n;
        }
    }

    template <typename Arena>
    [[nodiscard]] cxx::coro::ExpectedTask<void> async_flush_pending(
        std::allocator_arg_t, Arena& /*arena*/, cxx::coro::CancelToken cancel) noexcept {
        for (;;) {
            while (tx_off_ < tx_len_) {
                auto wr = co_await stream_->async_write(
                    cxx::Span<const std::byte>(tx_stage_ + tx_off_, tx_len_ - tx_off_), cancel);
                if (!wr) {
                    co_return wr.error();
                }
                if (*wr == 0u) {
                    co_return cxx::Error::cancelled;
                }
                tx_off_ += *wr;
            }
            tx_off_ = 0u;
            tx_len_ = 0u;
            const std::size_t n = codec_->take_pending_ciphertext(
                cxx::Span<std::byte>(tx_stage_, StageBytes));
            if (n == 0u) {
                if (shutdown_pending_) {
                    shutdown_pending_ = false;
                    const cxx::Status sst = stream_->shutdown_write();
                    if (!sst) {
                        co_return sst.error();
                    }
                }
                co_return {};
            }
            tx_len_ = n;
        }
    }

#if SLUICE_CXX_CORO_DEFAULT_HEAP_ENABLED
    [[nodiscard]] cxx::coro::ExpectedTask<void> async_flush_pending(
        cxx::coro::CancelToken cancel) noexcept {
        for (;;) {
            while (tx_off_ < tx_len_) {
                auto wr = co_await stream_->async_write(
                    cxx::Span<const std::byte>(tx_stage_ + tx_off_, tx_len_ - tx_off_), cancel);
                if (!wr) {
                    co_return wr.error();
                }
                if (*wr == 0u) {
                    co_return cxx::Error::cancelled;
                }
                tx_off_ += *wr;
            }
            tx_off_ = 0u;
            tx_len_ = 0u;
            const std::size_t n = codec_->take_pending_ciphertext(
                cxx::Span<std::byte>(tx_stage_, StageBytes));
            if (n == 0u) {
                if (shutdown_pending_) {
                    shutdown_pending_ = false;
                    const cxx::Status sst = stream_->shutdown_write();
                    if (!sst) {
                        co_return sst.error();
                    }
                }
                co_return {};
            }
            tx_len_ = n;
        }
    }
#endif

    UnderlyingStream* stream_ = nullptr;
    Codec*            codec_ = nullptr;
    std::byte         tx_stage_[StageBytes]{};
    std::byte         rx_stage_[StageBytes]{};
    std::size_t       tx_off_ = 0u;
    std::size_t       tx_len_ = 0u;
    bool              shutdown_pending_ = false;
};

} // namespace net
} // namespace sluice

#endif // SLUICE_NET_BIO_TRANSPORT_HPP
