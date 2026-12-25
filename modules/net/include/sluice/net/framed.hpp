#ifndef SLUICE_NET_FRAMED_HPP
#define SLUICE_NET_FRAMED_HPP

#include <sluice/cxx/coro.hpp>
#include <sluice/cxx/expected.hpp>
#include <sluice/cxx/gate.hpp>
#include <sluice/cxx/span.hpp>
#include <sluice/net/bio_transport.hpp>
#include <sluice/net/config.hpp>
#include <sluice/net/leased_io.hpp>
#include <sluice/net/net_loop.hpp>
#include <sluice/net/stream_socket.hpp>

#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <utility>

namespace sluice {
namespace net {

template <std::size_t N>
struct CarryBuffer {
    static_assert(N >= 1u, "CarryBuffer size must be >= 1");
    alignas(8) std::byte data[N]{};

    [[nodiscard]] cxx::Span<std::byte> span() noexcept {
        return cxx::Span<std::byte>(data, N);
    }
    [[nodiscard]] cxx::Span<const std::byte> span() const noexcept {
        return cxx::Span<const std::byte>(data, N);
    }
    [[nodiscard]] static constexpr std::size_t size() noexcept { return N; }
};

enum class LengthPrefixFormat : uint8_t {
    u16_be = 0u, // 2-byte unsigned big-endian payload length
    u16_le = 1u, // 2-byte unsigned little-endian payload length
    u32_be = 2u, // 4-byte unsigned big-endian payload length (default)
    u32_le = 3u, // 4-byte unsigned little-endian payload length
};

enum class LengthPrefixedPolicy : uint8_t {
    header_first       = 0u, // Read exact 2/4B header -> validate -> lease exact payload -> read payload
    speculative_shrink = 1u, // 1-syscall fast path: lease est -> recv -> parse -> shrink_lease(payload_len)
};

struct LengthPrefixedConfig {
    LengthPrefixFormat   format = LengthPrefixFormat::u32_be;
    LengthPrefixedPolicy policy = LengthPrefixedPolicy::header_first;
    std::size_t          max_frame_bytes = 65536u;
    std::size_t          speculative_bytes = 0u;
    cxx::LaneClass       gate_lane = cxx::LaneClass::fast;
};

struct DelimitedConfig {
    char           delim[4]{'\n', '\0', '\0', '\0'};
    uint8_t        delim_len = 1u;     // 1..4 bytes (e.g. "\n" or "\r\n")
    bool           strip_delimiter = true;
    std::size_t    max_frame_bytes = 4096u;
    cxx::LaneClass gate_lane = cxx::LaneClass::fast;
};

struct FramedReadResult {
    LeasedBuf   buf{};
    bool        eof = false;       // True on clean EOF at frame boundary
    std::size_t frame_len = 0u;    // 0 for valid 0-byte frame (eof == false) or EOF (eof == true)
};

namespace framed_detail {

[[nodiscard]] constexpr std::size_t header_size(LengthPrefixFormat fmt) noexcept {
    return (fmt == LengthPrefixFormat::u16_be || fmt == LengthPrefixFormat::u16_le) ? 2u : 4u;
}

[[nodiscard]] inline std::size_t decode_length(LengthPrefixFormat fmt, const std::byte* p) noexcept {
    const auto b0 = static_cast<uint32_t>(p[0]);
    const auto b1 = static_cast<uint32_t>(p[1]);
    switch (fmt) {
    case LengthPrefixFormat::u16_be:
        return static_cast<std::size_t>((b0 << 8u) | b1);
    case LengthPrefixFormat::u16_le:
        return static_cast<std::size_t>(b0 | (b1 << 8u));
    case LengthPrefixFormat::u32_be: {
        const auto b2 = static_cast<uint32_t>(p[2]);
        const auto b3 = static_cast<uint32_t>(p[3]);
        return static_cast<std::size_t>((b0 << 24u) | (b1 << 16u) | (b2 << 8u) | b3);
    }
    case LengthPrefixFormat::u32_le: {
        const auto b2 = static_cast<uint32_t>(p[2]);
        const auto b3 = static_cast<uint32_t>(p[3]);
        return static_cast<std::size_t>(b0 | (b1 << 8u) | (b2 << 16u) | (b3 << 24u));
    }
    }
    return 0u;
}

[[nodiscard]] inline bool encode_length(LengthPrefixFormat fmt,
                                        std::size_t payload_len,
                                        std::byte out[4],
                                        std::size_t& out_hdr_len) noexcept {
    switch (fmt) {
    case LengthPrefixFormat::u16_be:
        if (payload_len > 0xFFFFu) {
            return false;
        }
        out[0] = static_cast<std::byte>((payload_len >> 8u) & 0xFFu);
        out[1] = static_cast<std::byte>(payload_len & 0xFFu);
        out_hdr_len = 2u;
        return true;
    case LengthPrefixFormat::u16_le:
        if (payload_len > 0xFFFFu) {
            return false;
        }
        out[0] = static_cast<std::byte>(payload_len & 0xFFu);
        out[1] = static_cast<std::byte>((payload_len >> 8u) & 0xFFu);
        out_hdr_len = 2u;
        return true;
    case LengthPrefixFormat::u32_be:
        if (payload_len > 0xFFFFFFFFULL) {
            return false;
        }
        out[0] = static_cast<std::byte>((payload_len >> 24u) & 0xFFu);
        out[1] = static_cast<std::byte>((payload_len >> 16u) & 0xFFu);
        out[2] = static_cast<std::byte>((payload_len >> 8u) & 0xFFu);
        out[3] = static_cast<std::byte>(payload_len & 0xFFu);
        out_hdr_len = 4u;
        return true;
    case LengthPrefixFormat::u32_le:
        if (payload_len > 0xFFFFFFFFULL) {
            return false;
        }
        out[0] = static_cast<std::byte>(payload_len & 0xFFu);
        out[1] = static_cast<std::byte>((payload_len >> 8u) & 0xFFu);
        out[2] = static_cast<std::byte>((payload_len >> 16u) & 0xFFu);
        out[3] = static_cast<std::byte>((payload_len >> 24u) & 0xFFu);
        out_hdr_len = 4u;
        return true;
    }
    return false;
}

[[nodiscard]] inline bool find_delimiter(const std::byte* data,
                                         std::size_t len,
                                         std::size_t scan_from,
                                         const char* delim,
                                         std::size_t delim_len,
                                         std::size_t& out_pos) noexcept {
    if (delim_len == 0u || len < delim_len) {
        return false;
    }
    const std::size_t limit = len - delim_len;
    for (std::size_t i = scan_from; i <= limit; ++i) {
        if (std::memcmp(data + i, delim, delim_len) == 0) {
            out_pos = i;
            return true;
        }
    }
    return false;
}

} // namespace framed_detail

/**
 * Zero-allocation framed stream wrapper over any AsyncByteStream (default StreamSocket:
 * TcpStream / UdsStream, or BioTransportAdapter<Codec, ...>).
 * Stores only a caller-owned carry span so sizeof(FramedStream<StreamSocket>) <= 48 bytes.
 */
template <AsyncByteStream Stream = StreamSocket>
class FramedStream {
public:
    FramedStream(Stream& stream, cxx::Span<std::byte> carry_storage) noexcept
        : stream_(&stream), carry_(carry_storage), carry_pos_(0u), carry_len_(0u) {}

    FramedStream(const FramedStream&) = delete;
    FramedStream& operator=(const FramedStream&) = delete;
    FramedStream(FramedStream&&) noexcept = default;
    FramedStream& operator=(FramedStream&&) noexcept = default;
    ~FramedStream() noexcept = default;

    [[nodiscard]] Stream& stream() noexcept { return *stream_; }
    [[nodiscard]] const Stream& stream() const noexcept { return *stream_; }
    [[nodiscard]] std::size_t carry_buffered() const noexcept { return carry_len_ - carry_pos_; }
    [[nodiscard]] std::size_t carry_capacity() const noexcept { return carry_.size(); }
    [[nodiscard]] bool is_desynchronized() const noexcept {
        return (state_flags_ & kFlagDesynced) != 0u;
    }
    [[nodiscard]] bool has_pending_header() const noexcept {
        return (state_flags_ & kFlagPendingHdr) != 0u;
    }

    void clear_carry() noexcept {
        carry_pos_ = 0u;
        carry_len_ = 0u;
    }

    std::size_t drain_carry(cxx::Span<std::byte> dst) noexcept {
        const std::size_t avail = carry_buffered();
        const std::size_t n = (avail < dst.size()) ? avail : dst.size();
        if (n > 0u) {
            std::memcpy(dst.data(), carry_.data() + carry_pos_, n);
            carry_pos_ += n;
            if (carry_pos_ == carry_len_) {
                carry_pos_ = 0u;
                carry_len_ = 0u;
            }
        }
        return n;
    }

    [[nodiscard]] bool stash_carry(cxx::Span<const std::byte> src) noexcept {
        if (src.size() > carry_.size()) {
            return false;
        }
        if (!src.empty()) {
            std::memmove(carry_.data(), src.data(), src.size());
        }
        carry_pos_ = 0u;
        carry_len_ = src.size();
        return true;
    }

    // ========================================================================
    // Length-Prefixed Reader (header_first & speculative_shrink)
    // ========================================================================

#define SLUICE_NET_FRAMED_LP_BODY                                                                \
    if (is_desynchronized()) {                                                                   \
        co_return cxx::Error::cancelled;                                                         \
    }                                                                                            \
    const std::size_t hdr_len = framed_detail::header_size(cfg.format);                          \
    const std::size_t max_payload =                                                              \
        (cfg.max_frame_bytes < SlabBytes) ? cfg.max_frame_bytes : SlabBytes;                     \
    if (!has_pending_header() &&                                                                 \
        cfg.policy == LengthPrefixedPolicy::speculative_shrink &&                                \
        carry_buffered() < hdr_len) {                                                            \
        const std::size_t est = cfg.speculative_bytes;                                           \
        if (est <= hdr_len || est > SlabBytes || est > carry_.size()) {                          \
            co_return cxx::Error::invalid_arg;                                                   \
        }                                                                                        \
        const cxx::Status wr = co_await stream_->async_wait_readable(cancel);                    \
        if (!wr) {                                                                               \
            co_return wr.error();                                                                \
        }                                                                                        \
        cxx::Lease lease{};                                                                      \
        auto probe = gate.try_acquire(cfg.gate_lane, static_cast<int64_t>(est), ordinal, group); \
        if (probe.has_value()) {                                                                 \
            lease = std::move(*probe);                                                           \
        } else if (probe.error() == cxx::Error::busy) {                                          \
            (void)stream_->suspend_read();                                                       \
            auto acq = co_await cxx::coro::acquire(                                              \
                gate, cfg.gate_lane, static_cast<int64_t>(est), loop.cq_dispatcher(),            \
                attrs, cancel, ordinal, group, /*try_fast_path=*/false);                         \
            if (!acq) {                                                                          \
                if (acq.error() != cxx::Error::overloaded) {                                     \
                    (void)stream_->resume_read();                                                \
                }                                                                                \
                co_return acq.error();                                                           \
            }                                                                                    \
            lease = std::move(*acq);                                                             \
        } else {                                                                                 \
            if (probe.error() == cxx::Error::overloaded) {                                       \
                (void)stream_->suspend_read();                                                   \
            }                                                                                    \
            co_return probe.error();                                                             \
        }                                                                                        \
        std::byte* const slab = pool.allocate();                                                 \
        if (slab == nullptr) {                                                                   \
            (void)stream_->suspend_read();                                                       \
            co_return cxx::Error::busy;                                                          \
        }                                                                                        \
        LeasedBuf buf(slab, est,                                                                 \
                      &FixedSlabPool<SlabBytes, SlabCount>::release_trampoline,                  \
                      &pool, std::move(lease));                                                  \
        (void)stream_->resume_read();                                                            \
        std::size_t have = drain_carry(buf.writable_span().first(est));                          \
        while (have < hdr_len) {                                                                 \
            auto dst = buf.writable_span().subspan(have, est - have);                            \
            auto tr = stream_->try_read(dst);                                                    \
            std::size_t r = 0u;                                                                  \
            if (tr.has_value()) {                                                                \
                r = *tr;                                                                         \
            } else if (tr.error() == cxx::Error::busy) {                                         \
                auto ar = co_await stream_->async_read(dst, cancel);                             \
                if (!ar) {                                                                       \
                    if (have > 0u &&                                                             \
                        !stash_carry(cxx::Span<const std::byte>(slab, have))) {                  \
                        mark_desynchronized();                                                   \
                    }                                                                            \
                    buf.reset();                                                                 \
                    co_return ar.error();                                                        \
                }                                                                                \
                r = *ar;                                                                         \
            } else {                                                                             \
                if (have > 0u &&                                                                 \
                    !stash_carry(cxx::Span<const std::byte>(slab, have))) {                      \
                    mark_desynchronized();                                                       \
                }                                                                                \
                buf.reset();                                                                     \
                co_return tr.error();                                                            \
            }                                                                                    \
            if (r == 0u) {                                                                       \
                buf.reset();                                                                     \
                if (have == 0u) {                                                                \
                    co_return FramedReadResult{LeasedBuf{}, /*eof=*/true, 0u};                   \
                }                                                                                \
                mark_desynchronized();                                                           \
                co_return cxx::Error::cancelled;                                                 \
            }                                                                                    \
            have += r;                                                                           \
        }                                                                                        \
        const std::size_t payload_len = framed_detail::decode_length(cfg.format, slab);          \
        if (payload_len > max_payload) {                                                         \
            buf.reset();                                                                         \
            mark_desynchronized();                                                               \
            co_return cxx::Error::over_budget;                                                   \
        }                                                                                        \
        const std::size_t body_have = have - hdr_len;                                            \
        if (payload_len == 0u) {                                                                 \
            if (body_have > 0u) {                                                                \
                (void)stash_carry(cxx::Span<const std::byte>(slab + hdr_len, body_have));        \
            }                                                                                    \
            buf.reset();                                                                         \
            co_return FramedReadResult{LeasedBuf{}, /*eof=*/false, 0u};                          \
        }                                                                                        \
        if (body_have >= payload_len) {                                                          \
            const std::size_t extra = body_have - payload_len;                                   \
            if (extra > 0u) {                                                                    \
                (void)stash_carry(                                                               \
                    cxx::Span<const std::byte>(slab + hdr_len + payload_len, extra));            \
            }                                                                                    \
            std::memmove(slab, slab + hdr_len, payload_len);                                     \
            buf.set_size(payload_len);                                                           \
            if (payload_len < est) {                                                             \
                (void)buf.shrink_lease(static_cast<int64_t>(payload_len));                       \
            }                                                                                    \
            co_return FramedReadResult{std::move(buf), false, payload_len};                      \
        }                                                                                        \
        if (payload_len < est) {                                                                 \
            (void)buf.shrink_lease(static_cast<int64_t>(payload_len));                           \
            std::memmove(slab, slab + hdr_len, body_have);                                       \
        } else if (payload_len > est) {                                                          \
            auto rz = buf.try_resize_lease(static_cast<int64_t>(payload_len));                   \
            if (rz.has_value()) {                                                                \
                buf.set_capacity(payload_len);                                                   \
                std::memmove(slab, slab + hdr_len, body_have);                                   \
            } else {                                                                             \
                if (body_have > 0u) {                                                            \
                    (void)stash_carry(cxx::Span<const std::byte>(slab + hdr_len, body_have));    \
                }                                                                                \
                buf.reset();                                                                     \
                set_pending_header(payload_len);                                                 \
                cxx::Lease exact_lease{};                                                        \
                auto eprobe = gate.try_acquire(                                                  \
                    cfg.gate_lane, static_cast<int64_t>(payload_len), ordinal, group);           \
                if (eprobe.has_value()) {                                                        \
                    exact_lease = std::move(*eprobe);                                            \
                } else if (eprobe.error() == cxx::Error::busy) {                                 \
                    (void)stream_->suspend_read();                                               \
                    auto acq = co_await cxx::coro::acquire(                                      \
                        gate, cfg.gate_lane, static_cast<int64_t>(payload_len),                  \
                        loop.cq_dispatcher(), attrs, cancel, ordinal, group,                     \
                        /*try_fast_path=*/false);                                                \
                    if (!acq) {                                                                  \
                        if (acq.error() != cxx::Error::overloaded) {                             \
                            (void)stream_->resume_read();                                        \
                        }                                                                        \
                        co_return acq.error();                                                   \
                    }                                                                            \
                    exact_lease = std::move(*acq);                                               \
                } else {                                                                         \
                    if (eprobe.error() == cxx::Error::overloaded) {                              \
                        (void)stream_->suspend_read();                                           \
                    }                                                                            \
                    co_return eprobe.error();                                                    \
                }                                                                                \
                std::byte* const new_slab = pool.allocate();                                     \
                if (new_slab == nullptr) {                                                       \
                    (void)stream_->suspend_read();                                               \
                    co_return cxx::Error::busy;                                                  \
                }                                                                                \
                LeasedBuf new_buf(new_slab, payload_len,                                         \
                                  &FixedSlabPool<SlabBytes, SlabCount>::release_trampoline,      \
                                  &pool, std::move(exact_lease));                                \
                (void)stream_->resume_read();                                                    \
                std::size_t got = drain_carry(new_buf.writable_span().first(payload_len));       \
                while (got < payload_len) {                                                      \
                    auto dst = new_buf.writable_span().subspan(got, payload_len - got);          \
                    auto ar = co_await stream_->async_read(dst, cancel);                         \
                    if (!ar) {                                                                   \
                        if (got > 0u &&                                                          \
                            !stash_carry(cxx::Span<const std::byte>(new_slab, got))) {           \
                            clear_pending_header();                                              \
                            mark_desynchronized();                                               \
                        }                                                                        \
                        new_buf.reset();                                                         \
                        co_return ar.error();                                                    \
                    }                                                                            \
                    if (*ar == 0u) {                                                             \
                        clear_pending_header();                                                  \
                        mark_desynchronized();                                                   \
                        new_buf.reset();                                                         \
                        co_return cxx::Error::cancelled;                                         \
                    }                                                                            \
                    got += *ar;                                                                  \
                }                                                                                \
                clear_pending_header();                                                          \
                new_buf.set_size(payload_len);                                                   \
                co_return FramedReadResult{std::move(new_buf), false, payload_len};              \
            }                                                                                    \
        } else {                                                                                 \
            std::memmove(slab, slab + hdr_len, body_have);                                       \
        }                                                                                        \
        std::size_t got = body_have;                                                             \
        while (got < payload_len) {                                                              \
            auto dst = cxx::Span<std::byte>(slab + got, payload_len - got);                      \
            auto ar = co_await stream_->async_read(dst, cancel);                                 \
            if (!ar) {                                                                           \
                if (got <= carry_.size() &&                                                      \
                    stash_carry(cxx::Span<const std::byte>(slab, got))) {                        \
                    set_pending_header(payload_len);                                             \
                } else {                                                                         \
                    mark_desynchronized();                                                       \
                }                                                                                \
                buf.reset();                                                                     \
                co_return ar.error();                                                            \
            }                                                                                    \
            if (*ar == 0u) {                                                                     \
                mark_desynchronized();                                                           \
                buf.reset();                                                                     \
                co_return cxx::Error::cancelled;                                                 \
            }                                                                                    \
            got += *ar;                                                                          \
        }                                                                                        \
        buf.set_size(payload_len);                                                               \
        co_return FramedReadResult{std::move(buf), false, payload_len};                          \
    }                                                                                            \
    std::size_t payload_len = 0u;                                                                \
    if (has_pending_header()) {                                                                  \
        payload_len = pending_payload_len_;                                                      \
        if (payload_len > max_payload) {                                                         \
            clear_pending_header();                                                              \
            mark_desynchronized();                                                               \
            co_return cxx::Error::over_budget;                                                   \
        }                                                                                        \
    } else {                                                                                     \
        if (carry_buffered() == 0u) {                                                            \
            const cxx::Status wr = co_await stream_->async_wait_readable(cancel);                \
            if (!wr) {                                                                           \
                co_return wr.error();                                                            \
            }                                                                                    \
        }                                                                                        \
        std::byte hdr[4]{};                                                                      \
        std::size_t hdr_got = drain_carry(cxx::Span<std::byte>(hdr, hdr_len));                   \
        while (hdr_got < hdr_len) {                                                              \
            auto dst = cxx::Span<std::byte>(hdr + hdr_got, hdr_len - hdr_got);                   \
            auto tr = stream_->try_read(dst);                                                    \
            std::size_t r = 0u;                                                                  \
            if (tr.has_value()) {                                                                \
                r = *tr;                                                                         \
            } else if (tr.error() == cxx::Error::busy) {                                         \
                auto ar = co_await stream_->async_read(dst, cancel);                             \
                if (!ar) {                                                                       \
                    if (hdr_got > 0u &&                                                          \
                        !stash_carry(cxx::Span<const std::byte>(hdr, hdr_got))) {                \
                        mark_desynchronized();                                                   \
                    }                                                                            \
                    co_return ar.error();                                                        \
                }                                                                                \
                r = *ar;                                                                         \
            } else {                                                                             \
                if (hdr_got > 0u &&                                                              \
                    !stash_carry(cxx::Span<const std::byte>(hdr, hdr_got))) {                    \
                    mark_desynchronized();                                                       \
                }                                                                                \
                co_return tr.error();                                                            \
            }                                                                                    \
            if (r == 0u) {                                                                       \
                if (hdr_got == 0u) {                                                             \
                    co_return FramedReadResult{LeasedBuf{}, /*eof=*/true, 0u};                   \
                }                                                                                \
                mark_desynchronized();                                                           \
                co_return cxx::Error::cancelled;                                                 \
            }                                                                                    \
            hdr_got += r;                                                                        \
        }                                                                                        \
        payload_len = framed_detail::decode_length(cfg.format, hdr);                             \
        if (payload_len > max_payload) {                                                         \
            mark_desynchronized();                                                               \
            co_return cxx::Error::over_budget;                                                   \
        }                                                                                        \
        if (payload_len == 0u) {                                                                 \
            co_return FramedReadResult{LeasedBuf{}, /*eof=*/false, 0u};                          \
        }                                                                                        \
        set_pending_header(payload_len);                                                         \
    }                                                                                            \
    cxx::Lease lease{};                                                                          \
    auto probe = gate.try_acquire(                                                               \
        cfg.gate_lane, static_cast<int64_t>(payload_len), ordinal, group);                       \
    if (probe.has_value()) {                                                                     \
        lease = std::move(*probe);                                                               \
    } else if (probe.error() == cxx::Error::busy) {                                              \
        (void)stream_->suspend_read();                                                           \
        auto acq = co_await cxx::coro::acquire(                                                  \
            gate, cfg.gate_lane, static_cast<int64_t>(payload_len), loop.cq_dispatcher(),        \
            attrs, cancel, ordinal, group, /*try_fast_path=*/false);                             \
        if (!acq) {                                                                              \
            if (acq.error() != cxx::Error::overloaded) {                                         \
                (void)stream_->resume_read();                                                    \
            }                                                                                    \
            co_return acq.error();                                                               \
        }                                                                                        \
        lease = std::move(*acq);                                                                 \
    } else {                                                                                     \
        if (probe.error() == cxx::Error::overloaded) {                                           \
            (void)stream_->suspend_read();                                                       \
        }                                                                                        \
        co_return probe.error();                                                                 \
    }                                                                                            \
    std::byte* const slab = pool.allocate();                                                     \
    if (slab == nullptr) {                                                                       \
        (void)stream_->suspend_read();                                                           \
        co_return cxx::Error::busy;                                                              \
    }                                                                                            \
    LeasedBuf buf(slab, payload_len,                                                             \
                  &FixedSlabPool<SlabBytes, SlabCount>::release_trampoline,                      \
                  &pool, std::move(lease));                                                      \
    (void)stream_->resume_read();                                                                \
    std::size_t got = drain_carry(buf.writable_span().first(payload_len));                       \
    while (got < payload_len) {                                                                  \
        auto dst = buf.writable_span().subspan(got, payload_len - got);                          \
        auto tr = stream_->try_read(dst);                                                        \
        std::size_t r = 0u;                                                                      \
        if (tr.has_value()) {                                                                    \
            r = *tr;                                                                             \
        } else if (tr.error() == cxx::Error::busy) {                                             \
            auto ar = co_await stream_->async_read(dst, cancel);                                 \
            if (!ar) {                                                                           \
                if (got > 0u &&                                                                  \
                    !stash_carry(cxx::Span<const std::byte>(slab, got))) {                       \
                    clear_pending_header();                                                      \
                    mark_desynchronized();                                                       \
                }                                                                                \
                buf.reset();                                                                     \
                co_return ar.error();                                                            \
            }                                                                                    \
            r = *ar;                                                                             \
        } else {                                                                                 \
            if (got > 0u &&                                                                      \
                !stash_carry(cxx::Span<const std::byte>(slab, got))) {                           \
                clear_pending_header();                                                          \
                mark_desynchronized();                                                           \
            }                                                                                    \
            buf.reset();                                                                         \
            co_return tr.error();                                                                \
        }                                                                                        \
        if (r == 0u) {                                                                           \
            clear_pending_header();                                                              \
            mark_desynchronized();                                                               \
            buf.reset();                                                                         \
            co_return cxx::Error::cancelled;                                                     \
        }                                                                                        \
        got += r;                                                                                \
    }                                                                                            \
    clear_pending_header();                                                                      \
    buf.set_size(payload_len);                                                                   \
    co_return FramedReadResult{std::move(buf), false, payload_len};

    template <typename Arena, std::size_t SlabBytes, std::size_t SlabCount>
    [[nodiscard]] cxx::coro::ExpectedTask<FramedReadResult> async_read_length_prefixed_leased(
        std::allocator_arg_t, Arena& /*arena*/,
        NetLoop& loop,
        cxx::GateRef gate,
        FixedSlabPool<SlabBytes, SlabCount>& pool,
        const LengthPrefixedConfig& cfg,
        cxx::OpAttrs attrs = {},
        cxx::coro::CancelToken cancel = {},
        uint32_t ordinal = 0u,
        cxx::GroupRef group = {}) noexcept {
        SLUICE_NET_FRAMED_LP_BODY
    }

#if SLUICE_CXX_CORO_DEFAULT_HEAP_ENABLED
    template <std::size_t SlabBytes, std::size_t SlabCount>
    [[nodiscard]] cxx::coro::ExpectedTask<FramedReadResult> async_read_length_prefixed_leased(
        NetLoop& loop,
        cxx::GateRef gate,
        FixedSlabPool<SlabBytes, SlabCount>& pool,
        const LengthPrefixedConfig& cfg,
        cxx::OpAttrs attrs = {},
        cxx::coro::CancelToken cancel = {},
        uint32_t ordinal = 0u,
        cxx::GroupRef group = {}) noexcept {
        SLUICE_NET_FRAMED_LP_BODY
    }
#endif

#undef SLUICE_NET_FRAMED_LP_BODY

    // ========================================================================
    // Delimited Reader (zero-overflow carry proof + split delimiter)
    // ========================================================================

#define SLUICE_NET_FRAMED_DELIM_BODY                                                             \
    if (is_desynchronized() || has_pending_header()) {                                           \
        co_return cxx::Error::cancelled;                                                         \
    }                                                                                            \
    const std::size_t dlen = cfg.delim_len;                                                      \
    if (dlen == 0u || dlen > 4u || cfg.max_frame_bytes == 0u || carry_.empty()) {                \
        co_return cxx::Error::invalid_arg;                                                       \
    }                                                                                            \
    const std::size_t budget =                                                                   \
        ((cfg.max_frame_bytes + dlen) < SlabBytes) ? (cfg.max_frame_bytes + dlen) : SlabBytes;   \
    if (budget < dlen) {                                                                         \
        co_return cxx::Error::invalid_arg;                                                       \
    }                                                                                            \
    if (carry_buffered() == 0u) {                                                                \
        const cxx::Status wr = co_await stream_->async_wait_readable(cancel);                    \
        if (!wr) {                                                                               \
            co_return wr.error();                                                                \
        }                                                                                        \
    }                                                                                            \
    cxx::Lease lease{};                                                                          \
    auto probe = gate.try_acquire(cfg.gate_lane, static_cast<int64_t>(budget), ordinal, group);  \
    if (probe.has_value()) {                                                                     \
        lease = std::move(*probe);                                                               \
    } else if (probe.error() == cxx::Error::busy) {                                              \
        (void)stream_->suspend_read();                                                           \
        auto acq = co_await cxx::coro::acquire(                                                  \
            gate, cfg.gate_lane, static_cast<int64_t>(budget), loop.cq_dispatcher(),             \
            attrs, cancel, ordinal, group, /*try_fast_path=*/false);                             \
        if (!acq) {                                                                              \
            if (acq.error() != cxx::Error::overloaded) {                                         \
                (void)stream_->resume_read();                                                    \
            }                                                                                    \
            co_return acq.error();                                                               \
        }                                                                                        \
        lease = std::move(*acq);                                                                 \
    } else {                                                                                     \
        if (probe.error() == cxx::Error::overloaded) {                                           \
            (void)stream_->suspend_read();                                                       \
        }                                                                                        \
        co_return probe.error();                                                                 \
    }                                                                                            \
    std::byte* const slab = pool.allocate();                                                     \
    if (slab == nullptr) {                                                                       \
        (void)stream_->suspend_read();                                                           \
        co_return cxx::Error::busy;                                                              \
    }                                                                                            \
    LeasedBuf buf(slab, budget,                                                                  \
                  &FixedSlabPool<SlabBytes, SlabCount>::release_trampoline,                      \
                  &pool, std::move(lease));                                                      \
    (void)stream_->resume_read();                                                                \
    std::size_t pos = 0u;                                                                        \
    if (carry_buffered() > 0u) {                                                                 \
        const std::size_t cavail = carry_buffered();                                             \
        const std::size_t take = (cavail < budget) ? cavail : budget;                            \
        std::size_t dpos = 0u;                                                                   \
        if (framed_detail::find_delimiter(                                                       \
                carry_.data() + carry_pos_, take, 0u, cfg.delim, dlen, dpos)) {                  \
            const std::size_t consumed = dpos + dlen;                                            \
            const std::size_t out_len = cfg.strip_delimiter ? dpos : consumed;                   \
            if (out_len > 0u) {                                                                  \
                std::memcpy(slab, carry_.data() + carry_pos_, out_len);                          \
            }                                                                                    \
            carry_pos_ += consumed;                                                              \
            if (carry_pos_ == carry_len_) {                                                      \
                carry_pos_ = 0u;                                                                 \
                carry_len_ = 0u;                                                                 \
            }                                                                                    \
            if (out_len == 0u) {                                                                 \
                buf.reset();                                                                     \
                co_return FramedReadResult{LeasedBuf{}, false, 0u};                              \
            }                                                                                    \
            buf.set_size(out_len);                                                               \
            if (out_len < budget) {                                                              \
                (void)buf.shrink_lease(static_cast<int64_t>(out_len));                           \
            }                                                                                    \
            co_return FramedReadResult{std::move(buf), false, out_len};                          \
        }                                                                                        \
        if (take == budget) {                                                                    \
            carry_pos_ += take;                                                                  \
            if (carry_pos_ == carry_len_) {                                                      \
                carry_pos_ = 0u;                                                                 \
                carry_len_ = 0u;                                                                 \
            }                                                                                    \
            mark_desynchronized();                                                               \
            buf.reset();                                                                         \
            co_return cxx::Error::over_budget;                                                   \
        }                                                                                        \
        pos = drain_carry(buf.writable_span().first(take));                                      \
    }                                                                                            \
    for (;;) {                                                                                   \
        const std::size_t rem = budget - pos;                                                    \
        if (rem == 0u) {                                                                         \
            mark_desynchronized();                                                               \
            buf.reset();                                                                         \
            co_return cxx::Error::over_budget;                                                   \
        }                                                                                        \
        const std::size_t chunk_cap = (rem < carry_.size()) ? rem : carry_.size();               \
        auto dst = buf.writable_span().subspan(pos, chunk_cap);                                  \
        auto tr = stream_->try_read(dst);                                                        \
        std::size_t r = 0u;                                                                      \
        if (tr.has_value()) {                                                                    \
            r = *tr;                                                                             \
        } else if (tr.error() == cxx::Error::busy) {                                             \
            auto ar = co_await stream_->async_read(dst, cancel);                                 \
            if (!ar) {                                                                           \
                if (pos > 0u &&                                                                  \
                    !stash_carry(cxx::Span<const std::byte>(slab, pos))) {                       \
                    mark_desynchronized();                                                       \
                }                                                                                \
                buf.reset();                                                                     \
                co_return ar.error();                                                            \
            }                                                                                    \
            r = *ar;                                                                             \
        } else {                                                                                 \
            if (pos > 0u &&                                                                      \
                !stash_carry(cxx::Span<const std::byte>(slab, pos))) {                           \
                mark_desynchronized();                                                           \
            }                                                                                    \
            buf.reset();                                                                         \
            co_return tr.error();                                                                \
        }                                                                                        \
        if (r == 0u) {                                                                           \
            buf.reset();                                                                         \
            if (pos == 0u) {                                                                     \
                co_return FramedReadResult{LeasedBuf{}, /*eof=*/true, 0u};                       \
            }                                                                                    \
            mark_desynchronized();                                                               \
            co_return cxx::Error::cancelled;                                                     \
        }                                                                                        \
        const std::size_t scan_from = (pos >= dlen - 1u) ? (pos - (dlen - 1u)) : 0u;             \
        pos += r;                                                                                \
        std::size_t dpos = 0u;                                                                   \
        if (framed_detail::find_delimiter(slab, pos, scan_from, cfg.delim, dlen, dpos)) {        \
            const std::size_t end_delim = dpos + dlen;                                           \
            const std::size_t extra = pos - end_delim;                                           \
            if (extra > 0u) {                                                                    \
                (void)stash_carry(cxx::Span<const std::byte>(slab + end_delim, extra));          \
            }                                                                                    \
            const std::size_t out_len = cfg.strip_delimiter ? dpos : end_delim;                  \
            if (out_len == 0u) {                                                                 \
                buf.reset();                                                                     \
                co_return FramedReadResult{LeasedBuf{}, false, 0u};                              \
            }                                                                                    \
            buf.set_size(out_len);                                                               \
            if (out_len < budget) {                                                              \
                (void)buf.shrink_lease(static_cast<int64_t>(out_len));                           \
            }                                                                                    \
            co_return FramedReadResult{std::move(buf), false, out_len};                          \
        }                                                                                        \
    }

    template <typename Arena, std::size_t SlabBytes, std::size_t SlabCount>
    [[nodiscard]] cxx::coro::ExpectedTask<FramedReadResult> async_read_delimited_leased(
        std::allocator_arg_t, Arena& /*arena*/,
        NetLoop& loop,
        cxx::GateRef gate,
        FixedSlabPool<SlabBytes, SlabCount>& pool,
        const DelimitedConfig& cfg,
        cxx::OpAttrs attrs = {},
        cxx::coro::CancelToken cancel = {},
        uint32_t ordinal = 0u,
        cxx::GroupRef group = {}) noexcept {
        SLUICE_NET_FRAMED_DELIM_BODY
    }

#if SLUICE_CXX_CORO_DEFAULT_HEAP_ENABLED
    template <std::size_t SlabBytes, std::size_t SlabCount>
    [[nodiscard]] cxx::coro::ExpectedTask<FramedReadResult> async_read_delimited_leased(
        NetLoop& loop,
        cxx::GateRef gate,
        FixedSlabPool<SlabBytes, SlabCount>& pool,
        const DelimitedConfig& cfg,
        cxx::OpAttrs attrs = {},
        cxx::coro::CancelToken cancel = {},
        uint32_t ordinal = 0u,
        cxx::GroupRef group = {}) noexcept {
        SLUICE_NET_FRAMED_DELIM_BODY
    }
#endif

#undef SLUICE_NET_FRAMED_DELIM_BODY

    // ========================================================================
    // Zero-Copy Scatter-Gather Writers (single ::writev fast path)
    // ========================================================================

    template <typename Arena>
    [[nodiscard]] cxx::coro::ExpectedTask<std::size_t> async_write_length_prefixed(
        std::allocator_arg_t, Arena& arena,
        LengthPrefixFormat fmt,
        cxx::Span<const std::byte> payload,
        cxx::coro::CancelToken cancel = {}) noexcept {
        std::byte hdr[4]{};
        std::size_t hdr_len = 0u;
        if (!framed_detail::encode_length(fmt, payload.size(), hdr, hdr_len)) {
            co_return cxx::Error::invalid_arg;
        }
        IoVec iovs[2]{
            IoVec{hdr, hdr_len},
            IoVec{payload.data(), payload.size()},
        };
        const std::size_t count = payload.empty() ? 1u : 2u;
        co_return co_await stream_->async_writev_all(
            std::allocator_arg, arena, cxx::Span<const IoVec>(iovs, count), cancel);
    }

    template <typename Arena>
    [[nodiscard]] cxx::coro::ExpectedTask<std::size_t> async_write_delimited(
        std::allocator_arg_t, Arena& arena,
        cxx::Span<const std::byte> payload,
        TextView delim,
        cxx::coro::CancelToken cancel = {}) noexcept {
        if (delim.empty()) {
            co_return cxx::Error::invalid_arg;
        }
        IoVec iovs[2]{
            IoVec{payload.data(), payload.size()},
            IoVec{delim.data, delim.size},
        };
        const std::size_t count = payload.empty() ? 1u : 2u;
        const std::size_t start = payload.empty() ? 1u : 0u;
        co_return co_await stream_->async_writev_all(
            std::allocator_arg, arena, cxx::Span<const IoVec>(iovs + start, count), cancel);
    }

#if SLUICE_CXX_CORO_DEFAULT_HEAP_ENABLED
    [[nodiscard]] cxx::coro::ExpectedTask<std::size_t> async_write_length_prefixed(
        LengthPrefixFormat fmt,
        cxx::Span<const std::byte> payload,
        cxx::coro::CancelToken cancel = {}) noexcept {
        std::byte hdr[4]{};
        std::size_t hdr_len = 0u;
        if (!framed_detail::encode_length(fmt, payload.size(), hdr, hdr_len)) {
            co_return cxx::Error::invalid_arg;
        }
        IoVec iovs[2]{
            IoVec{hdr, hdr_len},
            IoVec{payload.data(), payload.size()},
        };
        const std::size_t count = payload.empty() ? 1u : 2u;
        co_return co_await stream_->async_writev_all(
            cxx::Span<const IoVec>(iovs, count), cancel);
    }

    [[nodiscard]] cxx::coro::ExpectedTask<std::size_t> async_write_delimited(
        cxx::Span<const std::byte> payload,
        TextView delim,
        cxx::coro::CancelToken cancel = {}) noexcept {
        if (delim.empty()) {
            co_return cxx::Error::invalid_arg;
        }
        IoVec iovs[2]{
            IoVec{payload.data(), payload.size()},
            IoVec{delim.data, delim.size},
        };
        const std::size_t count = payload.empty() ? 1u : 2u;
        const std::size_t start = payload.empty() ? 1u : 0u;
        co_return co_await stream_->async_writev_all(
            cxx::Span<const IoVec>(iovs + start, count), cancel);
    }
#endif

private:
    static constexpr uint8_t kFlagPendingHdr = 1u << 0u;
    static constexpr uint8_t kFlagDesynced   = 1u << 1u;

    void set_pending_header(std::size_t payload_len) noexcept {
        pending_payload_len_ = static_cast<uint32_t>(payload_len);
        state_flags_ |= kFlagPendingHdr;
    }

    void clear_pending_header() noexcept {
        pending_payload_len_ = 0u;
        state_flags_ &= static_cast<uint8_t>(~kFlagPendingHdr);
    }

    void mark_desynchronized() noexcept {
        state_flags_ |= kFlagDesynced;
    }

    Stream*              stream_ = nullptr;
    cxx::Span<std::byte> carry_{};
    std::size_t          carry_pos_ = 0u;
    std::size_t          carry_len_ = 0u;
    uint32_t             pending_payload_len_ = 0u;
    uint8_t              state_flags_ = 0u;
};

template <AsyncByteStream S>
FramedStream(S&, cxx::Span<std::byte>) -> FramedStream<S>;

static_assert(sizeof(FramedStream<StreamSocket>) <= 48u, "FramedStream must stay compact for coroutine frames");

} // namespace net
} // namespace sluice

#endif // SLUICE_NET_FRAMED_HPP
