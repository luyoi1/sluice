#ifndef SLUICE_TELEMETRY_WIRE_HPP
#define SLUICE_TELEMETRY_WIRE_HPP

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <string>
#include <string_view>

namespace sluice {
namespace telemetry {

// Zero-dependency Protobuf wire-format encoder targeting std::string.
// Compatible with C++17, -fno-exceptions, -fno-rtti.
class WireWriter {
public:
    WireWriter() noexcept = default;
    explicit WireWriter(std::size_t reserve_bytes) {
        buf_.reserve(reserve_bytes);
    }

    void clear() noexcept { buf_.clear(); }
    std::size_t size() const noexcept { return buf_.size(); }
    bool empty() const noexcept { return buf_.empty(); }
    const std::string& data() const noexcept { return buf_; }
    std::string& mutable_data() noexcept { return buf_; }
    std::string take() noexcept {
        std::string out;
        out.swap(buf_);
        return out;
    }

    void reserve(std::size_t n) { buf_.reserve(n); }

    void write_raw(const void* ptr, std::size_t len) {
        if (len != 0u) {
            if (aliases_buf(ptr, len)) {
                std::string copy(static_cast<const char*>(ptr), len);
                buf_.append(copy.data(), copy.size());
                return;
            }
            buf_.append(static_cast<const char*>(ptr), len);
        }
    }

    void write_varint(uint64_t val) {
        char tmp[10];
        std::size_t n = 0u;
        while (val >= 0x80u) {
            tmp[n++] = static_cast<char>((val & 0x7Fu) | 0x80u);
            val >>= 7u;
        }
        tmp[n++] = static_cast<char>(val);
        buf_.append(tmp, n);
    }

    void write_tag(uint32_t field_number, uint32_t wire_type) {
        write_varint((static_cast<uint64_t>(field_number) << 3u) | (wire_type & 0x7u));
    }

    void write_uint64(uint32_t field_number, uint64_t val) {
        write_tag(field_number, 0u);
        write_varint(val);
    }

    void write_int64(uint32_t field_number, int64_t val) {
        write_tag(field_number, 0u);
        write_varint(static_cast<uint64_t>(val));
    }

    void write_uint32(uint32_t field_number, uint32_t val) {
        write_tag(field_number, 0u);
        write_varint(static_cast<uint64_t>(val));
    }

    void write_int32(uint32_t field_number, int32_t val) {
        write_tag(field_number, 0u);
        write_varint(static_cast<uint64_t>(static_cast<int64_t>(val)));
    }

    void write_sint32(uint32_t field_number, int32_t val) {
        write_tag(field_number, 0u);
        const uint32_t mask = (val < 0) ? 0xFFFFFFFFu : 0u;
        const uint32_t zz = (static_cast<uint32_t>(val) << 1u) ^ mask;
        write_varint(static_cast<uint64_t>(zz));
    }

    void write_sint64(uint32_t field_number, int64_t val) {
        write_tag(field_number, 0u);
        const uint64_t mask = (val < 0) ? 0xFFFFFFFFFFFFFFFFULL : 0u;
        const uint64_t zz = (static_cast<uint64_t>(val) << 1u) ^ mask;
        write_varint(zz);
    }

    void write_bool(uint32_t field_number, bool val) {
        write_tag(field_number, 0u);
        write_varint(val ? 1u : 0u);
    }

    void write_fixed64_le(uint64_t val) {
        char tmp[8];
        for (int i = 0; i < 8; ++i) {
            tmp[i] = static_cast<char>((val >> (i * 8)) & 0xFFu);
        }
        buf_.append(tmp, 8u);
    }

    void write_fixed64(uint32_t field_number, uint64_t val) {
        write_tag(field_number, 1u);
        write_fixed64_le(val);
    }

    void write_sfixed64(uint32_t field_number, int64_t val) {
        write_tag(field_number, 1u);
        write_fixed64_le(static_cast<uint64_t>(val));
    }

    void write_double_le(double val) {
        uint64_t bits = 0u;
        std::memcpy(&bits, &val, sizeof(bits));
        write_fixed64_le(bits);
    }

    void write_double(uint32_t field_number, double val) {
        write_tag(field_number, 1u);
        write_double_le(val);
    }

    void write_bytes(uint32_t field_number, const void* ptr, std::size_t len) {
        if (aliases_buf(ptr, len)) {
            std::string copy(static_cast<const char*>(ptr), len);
            write_tag(field_number, 2u);
            write_varint(static_cast<uint64_t>(len));
            buf_.append(copy.data(), copy.size());
            return;
        }
        write_tag(field_number, 2u);
        write_varint(static_cast<uint64_t>(len));
        write_raw(ptr, len);
    }

    void write_string(uint32_t field_number, std::string_view s) {
        write_bytes(field_number, s.data(), s.size());
    }

    void write_message(uint32_t field_number, const WireWriter& sub) {
        write_bytes(field_number, sub.buf_.data(), sub.buf_.size());
    }

    void write_message(uint32_t field_number, std::string_view serialized) {
        write_bytes(field_number, serialized.data(), serialized.size());
    }

    void write_packed_uint64(uint32_t field_number, const uint64_t* vals, std::size_t count) {
        if (count == 0u) {
            return;
        }
        WireWriter packed(count * 2u);
        for (std::size_t i = 0u; i < count; ++i) {
            packed.write_varint(vals[i]);
        }
        write_message(field_number, packed);
    }

    void write_packed_fixed64(uint32_t field_number, const uint64_t* vals, std::size_t count) {
        if (count == 0u) {
            return;
        }
        if (aliases_buf(vals, count * sizeof(uint64_t))) {
            std::string copy(reinterpret_cast<const char*>(vals), count * sizeof(uint64_t));
            write_tag(field_number, 2u);
            write_varint(static_cast<uint64_t>(count * 8u));
            for (std::size_t i = 0u; i < count; ++i) {
                uint64_t v = 0u;
                std::memcpy(&v, copy.data() + i * sizeof(uint64_t), sizeof(uint64_t));
                write_fixed64_le(v);
            }
            return;
        }
        write_tag(field_number, 2u);
        write_varint(static_cast<uint64_t>(count * 8u));
        for (std::size_t i = 0u; i < count; ++i) {
            write_fixed64_le(vals[i]);
        }
    }

    void write_packed_double(uint32_t field_number, const double* vals, std::size_t count) {
        if (count == 0u) {
            return;
        }
        if (aliases_buf(vals, count * sizeof(double))) {
            std::string copy(reinterpret_cast<const char*>(vals), count * sizeof(double));
            write_tag(field_number, 2u);
            write_varint(static_cast<uint64_t>(count * 8u));
            for (std::size_t i = 0u; i < count; ++i) {
                double v = 0.0;
                std::memcpy(&v, copy.data() + i * sizeof(double), sizeof(double));
                write_double_le(v);
            }
            return;
        }
        write_tag(field_number, 2u);
        write_varint(static_cast<uint64_t>(count * 8u));
        for (std::size_t i = 0u; i < count; ++i) {
            write_double_le(vals[i]);
        }
    }

    // Write a single Trace.packet (field 1, LEN) framing a TracePacket payload.
    void write_trace_packet(const WireWriter& packet) {
        write_message(1u, packet);
    }

private:
    bool aliases_buf(const void* ptr, std::size_t len) const noexcept {
        if (ptr == nullptr || len == 0u || buf_.empty()) {
            return false;
        }
        const char* const p = static_cast<const char*>(ptr);
        const char* const b_begin = buf_.data();
        const char* const b_end = b_begin + buf_.size();
        return std::less_equal<const char*>{}(b_begin, p) &&
               std::less<const char*>{}(p, b_end);
    }

    std::string buf_;
};

// Streaming callback sink variant (zero-allocation when caller provides buffer/sink).
template <typename SinkFn>
inline void write_varint_to(uint64_t val, SinkFn&& sink) {
    char tmp[10];
    std::size_t n = 0u;
    while (val >= 0x80u) {
        tmp[n++] = static_cast<char>((val & 0x7Fu) | 0x80u);
        val >>= 7u;
    }
    tmp[n++] = static_cast<char>(val);
    sink(tmp, n);
}

// Zero-heap Protobuf wire-format encoder writing directly into a caller-owned byte span.
class FixedSpanWireWriter {
public:
    FixedSpanWireWriter() noexcept = default;
    FixedSpanWireWriter(uint8_t* dst, std::size_t cap) noexcept
        : dst_(dst), cap_(dst != nullptr ? cap : 0u) {}
    FixedSpanWireWriter(char* dst, std::size_t cap) noexcept
        : dst_(reinterpret_cast<uint8_t*>(dst)), cap_(dst != nullptr ? cap : 0u) {}

    void reset() noexcept {
        pos_ = 0u;
        overflowed_ = false;
    }

    void reset(uint8_t* dst, std::size_t cap) noexcept {
        dst_ = dst;
        cap_ = (dst != nullptr) ? cap : 0u;
        pos_ = 0u;
        overflowed_ = false;
    }

    [[nodiscard]] const uint8_t* data() const noexcept { return dst_; }
    [[nodiscard]] std::size_t size() const noexcept { return pos_; }
    [[nodiscard]] std::size_t capacity() const noexcept { return cap_; }
    [[nodiscard]] std::size_t remaining() const noexcept { return (pos_ <= cap_) ? (cap_ - pos_) : 0u; }
    [[nodiscard]] bool overflowed() const noexcept { return overflowed_; }
    [[nodiscard]] bool ok() const noexcept { return !overflowed_; }

    void write_raw(const void* ptr, std::size_t len) noexcept {
        if (len == 0u) {
            return;
        }
        if (overflowed_ || dst_ == nullptr || ptr == nullptr || len > remaining()) {
            overflowed_ = true;
            return;
        }
        std::memcpy(dst_ + pos_, ptr, len);
        pos_ += len;
    }

    void write_varint(uint64_t val) noexcept {
        uint8_t tmp[10];
        std::size_t n = 0u;
        while (val >= 0x80u) {
            tmp[n++] = static_cast<uint8_t>((val & 0x7Fu) | 0x80u);
            val >>= 7u;
        }
        tmp[n++] = static_cast<uint8_t>(val);
        write_raw(tmp, n);
    }

    void write_tag(uint32_t field_number, uint32_t wire_type) noexcept {
        write_varint((static_cast<uint64_t>(field_number) << 3u) | (wire_type & 0x7u));
    }

    void write_uint64(uint32_t field_number, uint64_t val) noexcept {
        write_tag(field_number, 0u);
        write_varint(val);
    }

    void write_int64(uint32_t field_number, int64_t val) noexcept {
        write_tag(field_number, 0u);
        write_varint(static_cast<uint64_t>(val));
    }

    void write_uint32(uint32_t field_number, uint32_t val) noexcept {
        write_tag(field_number, 0u);
        write_varint(static_cast<uint64_t>(val));
    }

    void write_sint64(uint32_t field_number, int64_t val) noexcept {
        write_tag(field_number, 0u);
        const uint64_t mask = (val < 0) ? 0xFFFFFFFFFFFFFFFFULL : 0u;
        write_varint((static_cast<uint64_t>(val) << 1u) ^ mask);
    }

    void write_bool(uint32_t field_number, bool val) noexcept {
        write_tag(field_number, 0u);
        write_varint(val ? 1u : 0u);
    }

    void write_fixed64_le(uint64_t val) noexcept {
        uint8_t tmp[8];
        for (int i = 0; i < 8; ++i) {
            tmp[i] = static_cast<uint8_t>((val >> (i * 8)) & 0xFFu);
        }
        write_raw(tmp, 8u);
    }

    void write_fixed64(uint32_t field_number, uint64_t val) noexcept {
        write_tag(field_number, 1u);
        write_fixed64_le(val);
    }

    void write_double(uint32_t field_number, double val) noexcept {
        write_tag(field_number, 1u);
        uint64_t bits = 0u;
        std::memcpy(&bits, &val, sizeof(bits));
        write_fixed64_le(bits);
    }

    void write_bytes(uint32_t field_number, const void* ptr, std::size_t len) noexcept {
        write_tag(field_number, 2u);
        write_varint(static_cast<uint64_t>(len));
        write_raw(ptr, len);
    }

    void write_string(uint32_t field_number, std::string_view s) noexcept {
        write_bytes(field_number, s.data(), s.size());
    }

    void write_message(uint32_t field_number, const FixedSpanWireWriter& sub) noexcept {
        if (sub.overflowed()) {
            overflowed_ = true;
            return;
        }
        write_bytes(field_number, sub.data(), sub.size());
    }

    void write_trace_packet(const FixedSpanWireWriter& packet) noexcept {
        write_message(1u, packet);
    }

private:
    uint8_t*    dst_ = nullptr;
    std::size_t cap_ = 0u;
    std::size_t pos_ = 0u;
    bool        overflowed_ = false;
};

} // namespace telemetry
} // namespace sluice

#endif // SLUICE_TELEMETRY_WIRE_HPP
