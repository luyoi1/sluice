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
 * Drives user-supplied BioCodec with stack/member-bounded staging buffers (0 heap
 * allocations on hot path, -fno-exceptions -fno-rtti clean).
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
        std::byte rx_stage[StageBytes]{};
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
                auto rr = co_await stream_->async_read(cxx::Span<std::byte>(rx_stage, StageBytes), cancel);
                if (!rr) {
                    co_return rr.error();
                }
                if (*rr == 0u) {
                    co_return cxx::Error::cancelled;
                }
                std::size_t fed = 0u;
                while (fed < *rr) {
                    auto fr = codec_->feed_ciphertext(
                        cxx::Span<const std::byte>(rx_stage + fed, *rr - fed));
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
        std::byte rx_stage[StageBytes]{};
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
            auto rr = co_await stream_->async_read(cxx::Span<std::byte>(rx_stage, StageBytes), cancel);
            if (!rr) {
                co_return rr.error();
            }
            if (*rr == 0u) {
                co_return std::size_t{0u};
            }
            std::size_t fed = 0u;
            while (fed < *rr) {
                auto fr = codec_->feed_ciphertext(
                    cxx::Span<const std::byte>(rx_stage + fed, *rr - fed));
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
        std::size_t total = 0u;
        for (std::size_t i = 0u; i < iovs.size(); ++i) {
            if (iovs[i].len == 0u) {
                continue;
            }
            auto wr = co_await async_write(
                std::allocator_arg, arena,
                cxx::Span<const std::byte>(static_cast<const std::byte*>(iovs[i].base), iovs[i].len),
                cancel);
            if (!wr) {
                co_return wr.error();
            }
            total += *wr;
            if (*wr < iovs[i].len) {
                break;
            }
        }
        co_return total;
    }

    template <typename Arena>
    [[nodiscard]] cxx::coro::ExpectedTask<std::size_t> async_writev_all(
        std::allocator_arg_t, Arena& arena,
        cxx::Span<const IoVec> iovs,
        cxx::coro::CancelToken cancel = {}) noexcept {
        std::size_t total = 0u;
        for (std::size_t i = 0u; i < iovs.size(); ++i) {
            if (iovs[i].len == 0u) {
                continue;
            }
            auto wr = co_await async_write_all(
                std::allocator_arg, arena,
                cxx::Span<const std::byte>(static_cast<const std::byte*>(iovs[i].base), iovs[i].len),
                cancel);
            if (!wr) {
                co_return wr.error();
            }
            total += *wr;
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
        std::byte rx_stage[StageBytes]{};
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
                auto rr = co_await stream_->async_read(cxx::Span<std::byte>(rx_stage, StageBytes), cancel);
                if (!rr) {
                    co_return rr.error();
                }
                if (*rr == 0u) {
                    co_return cxx::Error::cancelled;
                }
                std::size_t fed = 0u;
                while (fed < *rr) {
                    auto fr = codec_->feed_ciphertext(
                        cxx::Span<const std::byte>(rx_stage + fed, *rr - fed));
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
        std::byte rx_stage[StageBytes]{};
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
            auto rr = co_await stream_->async_read(cxx::Span<std::byte>(rx_stage, StageBytes), cancel);
            if (!rr) {
                co_return rr.error();
            }
            if (*rr == 0u) {
                co_return std::size_t{0u};
            }
            std::size_t fed = 0u;
            while (fed < *rr) {
                auto fr = codec_->feed_ciphertext(
                    cxx::Span<const std::byte>(rx_stage + fed, *rr - fed));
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
        std::size_t total = 0u;
        for (std::size_t i = 0u; i < iovs.size(); ++i) {
            if (iovs[i].len == 0u) {
                continue;
            }
            auto wr = co_await async_write(
                cxx::Span<const std::byte>(static_cast<const std::byte*>(iovs[i].base), iovs[i].len),
                cancel);
            if (!wr) {
                co_return wr.error();
            }
            total += *wr;
            if (*wr < iovs[i].len) {
                break;
            }
        }
        co_return total;
    }

    [[nodiscard]] cxx::coro::ExpectedTask<std::size_t> async_writev_all(
        cxx::Span<const IoVec> iovs,
        cxx::coro::CancelToken cancel = {}) noexcept {
        std::size_t total = 0u;
        for (std::size_t i = 0u; i < iovs.size(); ++i) {
            if (iovs[i].len == 0u) {
                continue;
            }
            auto wr = co_await async_write_all(
                cxx::Span<const std::byte>(static_cast<const std::byte*>(iovs[i].base), iovs[i].len),
                cancel);
            if (!wr) {
                co_return wr.error();
            }
            total += *wr;
        }
        co_return total;
    }
#endif

private:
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
    std::size_t       tx_off_ = 0u;
    std::size_t       tx_len_ = 0u;
    bool              shutdown_pending_ = false;
};

} // namespace net
} // namespace sluice

#endif // SLUICE_NET_BIO_TRANSPORT_HPP
