#ifndef SLUICE_NET_HTTP_HPP
#define SLUICE_NET_HTTP_HPP

#include <sluice/cxx/coro.hpp>
#include <sluice/cxx/expected.hpp>
#include <sluice/cxx/gate.hpp>
#include <sluice/cxx/span.hpp>
#include <sluice/cxx/timer.hpp>
#include <sluice/net/bio_transport.hpp>
#include <sluice/net/config.hpp>
#include <sluice/net/drain.hpp>
#include <sluice/net/leased_io.hpp>
#include <sluice/net/net_loop.hpp>
#include <sluice/net/tcp.hpp>
#include <sluice/net/timeout.hpp>

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <utility>

namespace sluice {
namespace net {

enum class HttpMethod : uint8_t {
    unknown = 0u,
    get     = 1u,
    head    = 2u,
    other   = 3u, // Valid HTTP token method (PUT/DELETE/...) -> 405 Method Not Allowed
    post    = 4u,
};

enum class HttpParseStatus : uint8_t {
    ok                  = 0u,
    incomplete          = 1u, // Need more bytes before \r\n\r\n
    bad_request         = 2u, // 400 Bad Request
    headers_too_large   = 3u, // 431 Request Header Fields Too Large
    version_unsupported = 4u, // 505 HTTP Version Not Supported
    payload_too_large   = 5u, // 413 Payload Too Large
};

struct HttpRequestView {
    HttpMethod                 method = HttpMethod::unknown;
    uint8_t                    http_minor = 1u;     // 0 = HTTP/1.0, 1 = HTTP/1.1
    bool                       keep_alive = false;
    bool                       has_host = false;
    bool                       has_body_hdr = false;
    uint32_t                   conn_slot = 0u;      // 0 .. max_concurrent_conns - 1
    std::size_t                header_bytes = 0u;   // Exact offset past "\r\n\r\n"
    TextView                   raw_method{};
    TextView                   target{};
    TextView                   path{};
    TextView                   query{};
    TextView                   host{};
    bool                       has_content_length = false;
    std::size_t                content_length = 0u;
    cxx::Span<const std::byte> body{};
};

namespace http_detail {

[[nodiscard]] inline bool is_tchar(unsigned char c) noexcept {
    if ((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')) {
        return true;
    }
    switch (c) {
    case '!': case '#': case '$': case '%': case '&': case '\'':
    case '*': case '+': case '-': case '.': case '^': case '_':
    case '`': case '|': case '~':
        return true;
    default:
        return false;
    }
}

[[nodiscard]] inline unsigned char to_lower_ascii(unsigned char c) noexcept {
    return (c >= 'A' && c <= 'Z') ? static_cast<unsigned char>(c + ('a' - 'A')) : c;
}

[[nodiscard]] inline TextView trim_ows(TextView v) noexcept {
    std::size_t start = 0u;
    std::size_t end = v.size;
    while (start < end && (v.data[start] == ' ' || v.data[start] == '\t')) {
        ++start;
    }
    while (end > start && (v.data[end - 1u] == ' ' || v.data[end - 1u] == '\t')) {
        --end;
    }
    return TextView(v.data + start, end - start);
}

[[nodiscard]] inline bool parse_decimal_u64(TextView v, uint64_t& out) noexcept {
    if (v.empty()) {
        return false;
    }
    uint64_t val = 0u;
    for (std::size_t i = 0u; i < v.size; ++i) {
        const unsigned char c = static_cast<unsigned char>(v.data[i]);
        if (c < '0' || c > '9') {
            return false;
        }
        const uint64_t d = static_cast<uint64_t>(c - '0');
        if (val > (UINT64_MAX - d) / 10u) {
            return false;
        }
        val = val * 10u + d;
    }
    out = val;
    return true;
}

[[nodiscard]] inline bool is_valid_header_value(TextView v) noexcept {
    for (std::size_t i = 0u; i < v.size; ++i) {
        const unsigned char c = static_cast<unsigned char>(v.data[i]);
        if (c == '\r' || c == '\n' || c == '\0' || (c < 0x20u && c != '\t') || c == 0x7Fu) {
            return false;
        }
    }
    return true;
}

[[nodiscard]] inline bool is_reserved_response_header(TextView name) noexcept {
    return name.iequals_ascii(TextView::literal("Content-Length")) ||
           name.iequals_ascii(TextView::literal("Transfer-Encoding")) ||
           name.iequals_ascii(TextView::literal("Content-Type")) ||
           name.iequals_ascii(TextView::literal("Connection")) ||
           name.iequals_ascii(TextView::literal("Host")) ||
           name.iequals_ascii(TextView::literal("Trailer")) ||
           name.iequals_ascii(TextView::literal("Upgrade")) ||
           name.iequals_ascii(TextView::literal("Keep-Alive")) ||
           name.iequals_ascii(TextView::literal("TE"));
}

[[nodiscard]] inline bool is_valid_extra_header_line(TextView line) noexcept {
    if (line.empty() || !is_valid_header_value(line)) {
        return false;
    }
    const char* const colon = static_cast<const char*>(std::memchr(line.data, ':', line.size));
    if (colon == nullptr || colon == line.data) {
        return false;
    }
    const std::size_t name_len = static_cast<std::size_t>(colon - line.data);
    for (std::size_t i = 0u; i < name_len; ++i) {
        if (!is_tchar(static_cast<unsigned char>(line.data[i]))) {
            return false;
        }
    }
    const TextView name(line.data, name_len);
    if (is_reserved_response_header(name)) {
        return false;
    }
    return true;
}

[[nodiscard]] inline bool is_valid_port(TextView port) noexcept {
    if (port.empty() || port.size > 5u) {
        return false;
    }
    uint64_t val = 0u;
    if (!parse_decimal_u64(port, val) || val > 65535u) {
        return false;
    }
    return true;
}

[[nodiscard]] inline bool is_valid_host_authority(TextView host) noexcept {
    if (host.empty()) {
        return false;
    }
    if (host.data[0] == '[') {
        const char* const rb = static_cast<const char*>(std::memchr(host.data, ']', host.size));
        if (rb == nullptr || rb == host.data + 1) {
            return false;
        }
        const std::size_t inner_len = static_cast<std::size_t>(rb - (host.data + 1));
        for (std::size_t i = 0u; i < inner_len; ++i) {
            const unsigned char c = static_cast<unsigned char>(host.data[1u + i]);
            const bool hex = (c >= '0' && c <= '9') ||
                             (c >= 'a' && c <= 'f') ||
                             (c >= 'A' && c <= 'F');
            if (!hex && c != ':' && c != '.') {
                return false;
            }
        }
        const std::size_t after_rb = static_cast<std::size_t>((rb + 1) - host.data);
        if (after_rb == host.size) {
            return true;
        }
        if (host.data[after_rb] != ':') {
            return false;
        }
        return is_valid_port(TextView(host.data + after_rb + 1u, host.size - after_rb - 1u));
    }

    const char* const colon = static_cast<const char*>(std::memchr(host.data, ':', host.size));
    const std::size_t name_len =
        (colon != nullptr) ? static_cast<std::size_t>(colon - host.data) : host.size;
    if (name_len == 0u) {
        return false;
    }
    for (std::size_t i = 0u; i < name_len; ++i) {
        const unsigned char c = static_cast<unsigned char>(host.data[i]);
        const bool ok = (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
                        (c >= '0' && c <= '9') || c == '-' || c == '.' || c == '_';
        if (!ok) {
            return false;
        }
    }
    if (colon != nullptr) {
        const std::size_t port_off = name_len + 1u;
        return is_valid_port(TextView(host.data + port_off, host.size - port_off));
    }
    return true;
}

[[nodiscard]] inline uint64_t deadline_after_ms_ns(uint64_t now_ns, uint64_t timeout_ms) noexcept {
    constexpr uint64_t kNsPerMs = 1000000ULL;
    constexpr uint64_t kMaxU64 = ~static_cast<uint64_t>(0u);
    if (timeout_ms >= kMaxU64 / kNsPerMs) {
        return kMaxU64;
    }
    const uint64_t delta_ns = timeout_ms * kNsPerMs;
    return (now_ns > kMaxU64 - delta_ns) ? kMaxU64 : (now_ns + delta_ns);
}

[[nodiscard]] inline uint64_t remaining_ms_until(uint64_t deadline_ns) noexcept {
    const uint64_t now_ns = cxx::monotonic_now_ns();
    if (now_ns >= deadline_ns) {
        return 0u;
    }
    const uint64_t rem_ns = deadline_ns - now_ns;
    return (rem_ns + 999999ULL) / 1000000ULL;
}

[[nodiscard]] inline bool append_text(char* dst, std::size_t cap, std::size_t& pos, TextView v) noexcept {
    if (v.size > cap - pos) {
        return false;
    }
    if (v.size > 0u) {
        std::memcpy(dst + pos, v.data, v.size);
        pos += v.size;
    }
    return true;
}

[[nodiscard]] inline bool append_u64(char* dst, std::size_t cap, std::size_t& pos, uint64_t val) noexcept {
    char tmp[24]{};
    std::size_t len = 0u;
    if (val == 0u) {
        tmp[len++] = '0';
    } else {
        while (val > 0u) {
            tmp[len++] = static_cast<char>('0' + (val % 10u));
            val /= 10u;
        }
    }
    if (len > cap - pos) {
        return false;
    }
    for (std::size_t i = 0u; i < len; ++i) {
        dst[pos++] = tmp[len - 1u - i];
    }
    return true;
}

[[nodiscard]] inline TextView default_reason(uint16_t code) noexcept {
    switch (code) {
    case 200u: return TextView::literal("OK");
    case 204u: return TextView::literal("No Content");
    case 400u: return TextView::literal("Bad Request");
    case 404u: return TextView::literal("Not Found");
    case 405u: return TextView::literal("Method Not Allowed");
    case 413u: return TextView::literal("Payload Too Large");
    case 431u: return TextView::literal("Request Header Fields Too Large");
    case 500u: return TextView::literal("Internal Server Error");
    case 503u: return TextView::literal("Service Unavailable");
    case 505u: return TextView::literal("HTTP Version Not Supported");
    default:   return TextView::literal("OK");
    }
}

[[nodiscard]] inline bool find_header_end(const char* data,
                                          std::size_t len,
                                          std::size_t& out_end) noexcept {
    if (len < 4u) {
        return false;
    }
    for (std::size_t i = 0u; i + 3u < len; ++i) {
        if (data[i] == '\r' && data[i + 1u] == '\n' &&
            data[i + 2u] == '\r' && data[i + 3u] == '\n') {
            out_end = i + 4u;
            return true;
        }
    }
    return false;
}

inline void scan_connection_tokens(TextView val, bool& saw_close, bool& saw_keep_alive) noexcept {
    std::size_t i = 0u;
    while (i < val.size) {
        while (i < val.size && (val.data[i] == ' ' || val.data[i] == '\t' || val.data[i] == ',')) {
            ++i;
        }
        const std::size_t start = i;
        while (i < val.size && val.data[i] != ',') {
            ++i;
        }
        const TextView tok = trim_ows(TextView(val.data + start, i - start));
        if (tok.iequals_ascii(TextView::literal("close"))) {
            saw_close = true;
        } else if (tok.iequals_ascii(TextView::literal("keep-alive"))) {
            saw_keep_alive = true;
        }
    }
}

} // namespace http_detail

[[nodiscard]] inline HttpParseStatus parse_http1_request(
    cxx::Span<const std::byte> buf,
    std::size_t max_header_bytes,
    bool allow_keep_alive,
    HttpRequestView& out_req,
    std::size_t max_body_bytes = 0u) noexcept {
    out_req = HttpRequestView{};
    if (max_header_bytes < 16u) {
        return HttpParseStatus::bad_request;
    }

    const char* const base = reinterpret_cast<const char*>(buf.data());
    const std::size_t scan_len = (buf.size() < max_header_bytes) ? buf.size() : max_header_bytes;
    std::size_t hdr_end = 0u;
    if (!http_detail::find_header_end(base, scan_len, hdr_end)) {
        if (buf.size() >= max_header_bytes) {
            return HttpParseStatus::headers_too_large;
        }
        return HttpParseStatus::incomplete;
    }

    // Reject embedded NUL bytes anywhere in header block.
    if (std::memchr(base, '\0', hdr_end) != nullptr) {
        return HttpParseStatus::bad_request;
    }

    // Find end of request line.
    const char* const rl_end_ptr = static_cast<const char*>(std::memchr(base, '\r', hdr_end));
    if (rl_end_ptr == nullptr || rl_end_ptr + 1 >= base + hdr_end || rl_end_ptr[1] != '\n') {
        return HttpParseStatus::bad_request;
    }
    const std::size_t rl_len = static_cast<std::size_t>(rl_end_ptr - base);

    // Reject CTL / non-ASCII bytes in request line.
    for (std::size_t i = 0u; i < rl_len; ++i) {
        const unsigned char c = static_cast<unsigned char>(base[i]);
        if (c < 0x20u || c >= 0x7Fu) {
            return HttpParseStatus::bad_request;
        }
    }

    // Split "METHOD SP TARGET SP HTTP/1.x"
    const char* const sp1 = static_cast<const char*>(std::memchr(base, ' ', rl_len));
    if (sp1 == nullptr || sp1 == base) {
        return HttpParseStatus::bad_request;
    }
    const std::size_t method_len = static_cast<std::size_t>(sp1 - base);
    const char* const after_sp1 = sp1 + 1;
    const std::size_t rem1 = rl_len - method_len - 1u;
    const char* const sp2 = static_cast<const char*>(std::memchr(after_sp1, ' ', rem1));
    if (sp2 == nullptr || sp2 == after_sp1) {
        return HttpParseStatus::bad_request;
    }
    const std::size_t target_len = static_cast<std::size_t>(sp2 - after_sp1);
    const char* const ver_ptr = sp2 + 1;
    const std::size_t ver_len = rem1 - target_len - 1u;

    // Validate method token.
    for (std::size_t i = 0u; i < method_len; ++i) {
        if (!http_detail::is_tchar(static_cast<unsigned char>(base[i]))) {
            return HttpParseStatus::bad_request;
        }
    }
    out_req.raw_method = TextView(base, method_len);
    if (out_req.raw_method.equals(TextView::literal("GET"))) {
        out_req.method = HttpMethod::get;
    } else if (out_req.raw_method.equals(TextView::literal("HEAD"))) {
        out_req.method = HttpMethod::head;
    } else if (out_req.raw_method.equals(TextView::literal("POST"))) {
        out_req.method = HttpMethod::post;
    } else {
        out_req.method = HttpMethod::other;
    }

    // Validate origin-form target starting with '/'.
    if (after_sp1[0] != '/') {
        return HttpParseStatus::bad_request;
    }
    out_req.target = TextView(after_sp1, target_len);
    const char* const qmark = static_cast<const char*>(std::memchr(after_sp1, '?', target_len));
    if (qmark != nullptr) {
        const std::size_t path_len = static_cast<std::size_t>(qmark - after_sp1);
        out_req.path = TextView(after_sp1, path_len);
        out_req.query = TextView(qmark + 1, target_len - path_len - 1u);
    } else {
        out_req.path = out_req.target;
        out_req.query = TextView{};
    }

    // Validate HTTP version strictly.
    const TextView ver(ver_ptr, ver_len);
    if (ver.equals(TextView::literal("HTTP/1.1"))) {
        out_req.http_minor = 1u;
    } else if (ver.equals(TextView::literal("HTTP/1.0"))) {
        out_req.http_minor = 0u;
    } else if (ver.size >= 5u && std::memcmp(ver.data, "HTTP/", 5u) == 0) {
        return HttpParseStatus::version_unsupported;
    } else {
        return HttpParseStatus::bad_request;
    }

    // Parse headers.
    bool saw_close = false;
    bool saw_keep_alive = false;
    std::size_t pos = rl_len + 2u;
    const std::size_t headers_limit = hdr_end - 2u; // points to final "\r\n"

    while (pos < headers_limit) {
        const char* const line = base + pos;
        const std::size_t avail = headers_limit - pos;
        const char* const cr = static_cast<const char*>(std::memchr(line, '\r', avail));
        if (cr == nullptr || cr + 1 >= base + hdr_end || cr[1] != '\n') {
            return HttpParseStatus::bad_request;
        }
        const std::size_t line_len = static_cast<std::size_t>(cr - line);
        pos += line_len + 2u;

        if (line_len == 0u) {
            break;
        }
        // Reject obs-fold (leading SP/HTAB).
        if (line[0] == ' ' || line[0] == '\t') {
            return HttpParseStatus::bad_request;
        }
        const char* const colon = static_cast<const char*>(std::memchr(line, ':', line_len));
        if (colon == nullptr || colon == line) {
            return HttpParseStatus::bad_request;
        }
        const std::size_t name_len = static_cast<std::size_t>(colon - line);
        // Validate header field-name (rejects whitespace before ':').
        for (std::size_t i = 0u; i < name_len; ++i) {
            if (!http_detail::is_tchar(static_cast<unsigned char>(line[i]))) {
                return HttpParseStatus::bad_request;
            }
        }
        const TextView name(line, name_len);
        const TextView val = http_detail::trim_ows(
            TextView(colon + 1, line_len - name_len - 1u));

        // Reject bare CR/LF or CTL (except HTAB) in header values.
        for (std::size_t i = 0u; i < val.size; ++i) {
            const unsigned char c = static_cast<unsigned char>(val.data[i]);
            if ((c < 0x20u && c != '\t') || c == 0x7Fu) {
                return HttpParseStatus::bad_request;
            }
        }

        if (name.iequals_ascii(TextView::literal("Host"))) {
            if (out_req.has_host || !http_detail::is_valid_host_authority(val)) {
                return HttpParseStatus::bad_request; // Duplicate or invalid Host authority rejected
            }
            out_req.has_host = true;
            out_req.host = val;
        } else if (name.iequals_ascii(TextView::literal("Connection"))) {
            http_detail::scan_connection_tokens(val, saw_close, saw_keep_alive);
        } else if (name.iequals_ascii(TextView::literal("Transfer-Encoding"))) {
            // Anti-smuggling: reject Transfer-Encoding outright.
            out_req.has_body_hdr = true;
            return HttpParseStatus::bad_request;
        } else if (name.iequals_ascii(TextView::literal("Expect"))) {
            // Anti-smuggling / anti-half-open-deadlock: reject Expect (incl. 100-continue).
            return HttpParseStatus::bad_request;
        } else if (name.iequals_ascii(TextView::literal("Content-Length"))) {
            // Anti-smuggling: reject duplicate Content-Length (even if equal or 0).
            if (out_req.has_content_length) {
                out_req.has_body_hdr = true;
                return HttpParseStatus::bad_request;
            }
            uint64_t cl = 0u;
            if (!http_detail::parse_decimal_u64(val, cl) ||
                cl > static_cast<uint64_t>(~static_cast<std::size_t>(0u))) {
                out_req.has_body_hdr = true;
                return HttpParseStatus::bad_request;
            }
            out_req.has_content_length = true;
            out_req.content_length = static_cast<std::size_t>(cl);
            if (cl > 0u) {
                out_req.has_body_hdr = true;
            }
        }
    }

    if (out_req.http_minor == 1u && !out_req.has_host) {
        return HttpParseStatus::bad_request;
    }

    // Validate bounded body policy after all headers pass anti-smuggling checks.
    if (out_req.content_length > 0u) {
        if (out_req.method == HttpMethod::get || out_req.method == HttpMethod::head) {
            return HttpParseStatus::bad_request;
        }
        if (max_body_bytes == 0u) {
            return HttpParseStatus::bad_request;
        }
        if (out_req.content_length > max_body_bytes) {
            return HttpParseStatus::payload_too_large;
        }
    }

    out_req.header_bytes = hdr_end;
    out_req.keep_alive = allow_keep_alive && !saw_close &&
                         ((out_req.http_minor == 1u) ? true : saw_keep_alive);
    return HttpParseStatus::ok;
}

class HttpResponseWriter {
public:
    using ExternalReleaseFn = void (*)(void* ctx) noexcept;

    explicit HttpResponseWriter(
        cxx::Span<std::byte> inline_body_buf,
        std::size_t max_response_bytes = ~static_cast<std::size_t>(0u)) noexcept
        : inline_buf_(inline_body_buf.size() > max_response_bytes
                          ? inline_body_buf.first(max_response_bytes)
                          : inline_body_buf),
          max_response_bytes_(max_response_bytes) {}

    HttpResponseWriter(const HttpResponseWriter&) = delete;
    HttpResponseWriter& operator=(const HttpResponseWriter&) = delete;

    ~HttpResponseWriter() noexcept {
        release_external_if_any();
    }

    bool set_status(uint16_t code, TextView reason = {}) noexcept {
        if (code < 100u || code > 599u) {
            return false;
        }
        if (!reason.empty() && !http_detail::is_valid_header_value(reason)) {
            return false;
        }
        status_code_ = code;
        reason_ = reason.empty() ? http_detail::default_reason(code) : reason;
        return true;
    }

    bool set_content_type(TextView content_type) noexcept {
        if (!content_type.empty() && !http_detail::is_valid_header_value(content_type)) {
            return false;
        }
        content_type_ = content_type;
        return true;
    }

    bool set_extra_header(TextView header_line_without_crlf) noexcept {
        if (!header_line_without_crlf.empty() &&
            !http_detail::is_valid_extra_header_line(header_line_without_crlf)) {
            return false;
        }
        extra_header_ = header_line_without_crlf;
        return true;
    }

    bool append_body(TextView text) noexcept {
        return append_body(text.as_bytes());
    }

    bool append_body(cxx::Span<const std::byte> bytes) noexcept {
        use_external_ = false;
        if (bytes.empty()) {
            return true;
        }
        if (inline_buf_.empty() || bytes.size() > inline_buf_.size() - inline_len_) {
            overflowed_ = true;
            return false;
        }
        std::memcpy(inline_buf_.data() + inline_len_, bytes.data(), bytes.size());
        inline_len_ += bytes.size();
        return true;
    }

    bool set_external_body(cxx::Span<const std::byte> bytes,
                           ExternalReleaseFn release_fn = nullptr,
                           void* release_ctx = nullptr) noexcept {
        release_external_if_any();
        if (bytes.size() > max_response_bytes_) {
            if (release_fn != nullptr) {
                release_fn(release_ctx);
            }
            external_body_ = {};
            use_external_ = false;
            overflowed_ = true;
            return false;
        }
        external_body_ = bytes;
        external_release_fn_ = release_fn;
        external_release_ctx_ = release_ctx;
        use_external_ = true;
        return true;
    }

    void release_external_if_any() noexcept {
        if (external_release_fn_ != nullptr) {
            const ExternalReleaseFn fn = external_release_fn_;
            void* const ctx = external_release_ctx_;
            external_release_fn_ = nullptr;
            external_release_ctx_ = nullptr;
            fn(ctx);
        }
    }

    [[nodiscard]] bool overflowed() const noexcept { return overflowed_; }
    [[nodiscard]] uint16_t status_code() const noexcept { return status_code_; }
    [[nodiscard]] std::size_t max_response_bytes() const noexcept { return max_response_bytes_; }

    [[nodiscard]] cxx::Span<const std::byte> body_bytes() const noexcept {
        if (use_external_) {
            return external_body_;
        }
        return cxx::Span<const std::byte>(inline_buf_.data(), inline_len_);
    }

    [[nodiscard]] std::size_t format_header_block(
        cxx::Span<char> out_hdr_buf, bool keep_alive) const noexcept {
        char* const dst = out_hdr_buf.data();
        const std::size_t cap = out_hdr_buf.size();
        std::size_t pos = 0u;
        const TextView reason = reason_.empty() ? http_detail::default_reason(status_code_) : reason_;
        const TextView content_type = content_type_.empty()
                                          ? TextView::literal("text/plain; charset=utf-8")
                                          : content_type_;

        if (!http_detail::is_valid_header_value(reason) ||
            !http_detail::is_valid_header_value(content_type) ||
            (!extra_header_.empty() && !http_detail::is_valid_extra_header_line(extra_header_))) {
            return 0u;
        }

        bool ok = http_detail::append_text(dst, cap, pos, TextView::literal("HTTP/1.1 "));
        ok = ok && http_detail::append_u64(dst, cap, pos, status_code_);
        ok = ok && http_detail::append_text(dst, cap, pos, TextView::literal(" "));
        ok = ok && http_detail::append_text(dst, cap, pos, reason);
        ok = ok && http_detail::append_text(dst, cap, pos, TextView::literal("\r\nContent-Type: "));
        ok = ok && http_detail::append_text(dst, cap, pos, content_type);
        ok = ok && http_detail::append_text(dst, cap, pos, TextView::literal("\r\nContent-Length: "));
        ok = ok && http_detail::append_u64(dst, cap, pos, body_bytes().size());
        ok = ok && http_detail::append_text(
                       dst, cap, pos,
                       keep_alive ? TextView::literal("\r\nConnection: keep-alive\r\n")
                                  : TextView::literal("\r\nConnection: close\r\n"));
        if (!extra_header_.empty()) {
            ok = ok && http_detail::append_text(dst, cap, pos, extra_header_);
            ok = ok && http_detail::append_text(dst, cap, pos, TextView::literal("\r\n"));
        }
        ok = ok && http_detail::append_text(dst, cap, pos, TextView::literal("\r\n"));
        return ok ? pos : 0u;
    }

private:
    cxx::Span<std::byte>       inline_buf_{};
    std::size_t                inline_len_ = 0u;
    std::size_t                max_response_bytes_ = ~static_cast<std::size_t>(0u);
    cxx::Span<const std::byte> external_body_{};
    ExternalReleaseFn          external_release_fn_ = nullptr;
    void*                      external_release_ctx_ = nullptr;
    bool                       use_external_ = false;
    bool                       overflowed_ = false;
    uint16_t                   status_code_ = 200u;
    TextView                   reason_{};
    TextView                   content_type_{};
    TextView                   extra_header_{};
};

struct HttpServerConfig {
    std::size_t    max_header_bytes = 4096u;
    std::size_t    max_response_bytes = 65536u;
    uint32_t       max_concurrent_conns = 8u;
    uint32_t       max_requests_per_conn = 64u;
    uint64_t       header_timeout_ms = 5000u;
    uint64_t       write_timeout_ms = 5000u;
    uint64_t       keepalive_idle_ms = 10000u;
    bool           enable_keep_alive = true;
    cxx::LaneClass gate_lane = cxx::LaneClass::fast;
    std::size_t    max_body_bytes = 0u;     // Default 0 = fail-closed (GET/HEAD bodyless mode)
    uint64_t       body_timeout_ms = 5000u; // Total budget for reading request body (Slowloris defense)
};

using HttpHandlerFn = void (*)(const HttpRequestView& req,
                               HttpResponseWriter& res,
                               void* ctx) noexcept;

using HealthCheckFn  = bool (*)(void* ctx) noexcept;
using MetricsWriteFn = void (*)(const HttpRequestView& req,
                                HttpResponseWriter& res,
                                void* ctx) noexcept;

struct MetricsHealthRouter {
    HealthCheckFn           health_fn = nullptr;
    void*                   health_ctx = nullptr;
    MetricsWriteFn          metrics_fn = nullptr;
    void*                   metrics_ctx = nullptr;
    const DrainCoordinator* drain = nullptr;
    bool                    fail_healthz_on_drain = true;

    static void handle(const HttpRequestView& req,
                       HttpResponseWriter& res,
                       void* ctx) noexcept {
        auto* self = static_cast<MetricsHealthRouter*>(ctx);
        if (req.method != HttpMethod::get && req.method != HttpMethod::head) {
            res.set_status(405u, TextView::literal("Method Not Allowed"));
            res.set_extra_header(TextView::literal("Allow: GET, HEAD"));
            res.set_content_type(TextView::literal("text/plain; charset=utf-8"));
            (void)res.append_body(TextView::literal("method not allowed\n"));
            return;
        }
        if (req.path.equals(TextView::literal("/readyz"))) {
            const bool draining = (self != nullptr && self->drain != nullptr &&
                                   self->drain->is_draining());
            const bool healthy = !draining &&
                                 (self == nullptr || self->health_fn == nullptr ||
                                  self->health_fn(self->health_ctx));
            res.set_content_type(TextView::literal("text/plain; charset=utf-8"));
            if (healthy) {
                res.set_status(200u, TextView::literal("OK"));
                (void)res.append_body(TextView::literal("ready\n"));
            } else {
                res.set_status(503u, TextView::literal("Service Unavailable"));
                (void)res.append_body(draining ? TextView::literal("draining\n")
                                               : TextView::literal("unready\n"));
            }
            return;
        }
        if (req.path.equals(TextView::literal("/healthz"))) {
            const bool draining = (self != nullptr && self->drain != nullptr &&
                                   self->fail_healthz_on_drain && self->drain->is_draining());
            const bool healthy = !draining &&
                                 (self == nullptr || self->health_fn == nullptr ||
                                  self->health_fn(self->health_ctx));
            res.set_content_type(TextView::literal("text/plain; charset=utf-8"));
            if (healthy) {
                res.set_status(200u, TextView::literal("OK"));
                (void)res.append_body(TextView::literal("ok\n"));
            } else {
                res.set_status(503u, TextView::literal("Service Unavailable"));
                (void)res.append_body(draining ? TextView::literal("draining\n")
                                               : TextView::literal("unhealthy\n"));
            }
            return;
        }
        if (req.path.equals(TextView::literal("/metrics"))) {
            res.set_content_type(TextView::literal("text/plain; version=0.0.4; charset=utf-8"));
            res.set_extra_header(TextView::literal("Cache-Control: no-store"));
            if (self == nullptr || self->metrics_fn == nullptr) {
                res.set_status(503u, TextView::literal("Service Unavailable"));
                (void)res.append_body(TextView::literal("metrics unavailable\n"));
                return;
            }
            res.set_status(200u, TextView::literal("OK"));
            self->metrics_fn(req, res, self->metrics_ctx);
            return;
        }
        res.set_status(404u, TextView::literal("Not Found"));
        res.set_content_type(TextView::literal("text/plain; charset=utf-8"));
        (void)res.append_body(TextView::literal("not found\n"));
    }
};

namespace http_detail {

inline cxx::Span<const std::byte> static_error_response(uint16_t code) noexcept {
    switch (code) {
    case 400u:
        return TextView::literal(
                   "HTTP/1.1 400 Bad Request\r\n"
                   "Content-Type: text/plain; charset=utf-8\r\n"
                   "Content-Length: 12\r\n"
                   "Connection: close\r\n\r\n"
                   "bad request\n")
            .as_bytes();
    case 413u:
        return TextView::literal(
                   "HTTP/1.1 413 Payload Too Large\r\n"
                   "Content-Type: text/plain; charset=utf-8\r\n"
                   "Content-Length: 18\r\n"
                   "Connection: close\r\n\r\n"
                   "payload too large\n")
            .as_bytes();
    case 431u:
        return TextView::literal(
                   "HTTP/1.1 431 Request Header Fields Too Large\r\n"
                   "Content-Type: text/plain; charset=utf-8\r\n"
                   "Content-Length: 18\r\n"
                   "Connection: close\r\n\r\n"
                   "headers too large\n")
            .as_bytes();
    case 505u:
        return TextView::literal(
                   "HTTP/1.1 505 HTTP Version Not Supported\r\n"
                   "Content-Type: text/plain; charset=utf-8\r\n"
                   "Content-Length: 20\r\n"
                   "Connection: close\r\n\r\n"
                   "version unsupported\n")
            .as_bytes();
    default:
        return TextView::literal(
                   "HTTP/1.1 500 Internal Server Error\r\n"
                   "Content-Type: text/plain; charset=utf-8\r\n"
                   "Content-Length: 15\r\n"
                   "Connection: close\r\n\r\n"
                   "internal error\n")
            .as_bytes();
    }
}

struct ParsedHeaderOutcome {
    HttpParseStatus status = HttpParseStatus::bad_request;
    HttpRequestView req{};
    std::size_t     bytes_in_buf = 0u;
    bool            eof = false;
};

#if SLUICE_CXX_CORO_DEFAULT_HEAP_ENABLED
template <AsyncByteStream Stream>
[[nodiscard]] inline cxx::coro::ExpectedTask<ParsedHeaderOutcome> read_headers_into_buf(
    Stream& stream,
    std::byte* dst_base,
    std::size_t cap,
    std::size_t initial_len,
    bool allow_keep_alive,
    std::size_t max_body_bytes,
    cxx::coro::CancelToken cancel) noexcept {
    ParsedHeaderOutcome out{};
    std::size_t have = initial_len;
    for (;;) {
        if (have > 0u) {
            const HttpParseStatus ps = parse_http1_request(
                cxx::Span<const std::byte>(dst_base, have), cap, allow_keep_alive,
                out.req, max_body_bytes);
            if (ps != HttpParseStatus::incomplete) {
                out.status = ps;
                out.bytes_in_buf = have;
                co_return out;
            }
        }
        if (have >= cap) {
            out.status = HttpParseStatus::headers_too_large;
            out.bytes_in_buf = have;
            co_return out;
        }
        auto dst = cxx::Span<std::byte>(dst_base + have, cap - have);
        auto tr = stream.try_read(dst);
        std::size_t r = 0u;
        if (tr.has_value()) {
            r = *tr;
        } else if (tr.error() == cxx::Error::busy) {
            auto ar = co_await stream.async_read(dst, cancel);
            if (!ar) {
                co_return ar.error();
            }
            r = *ar;
        } else {
            co_return tr.error();
        }
        if (r == 0u) {
            out.eof = true;
            out.bytes_in_buf = have;
            co_return out;
        }
        have += r;
    }
}
#endif

template <typename Arena, AsyncByteStream Stream>
[[nodiscard]] inline cxx::coro::ExpectedTask<ParsedHeaderOutcome> read_headers_into_buf(
    std::allocator_arg_t, Arena& /*arena*/,
    Stream& stream,
    std::byte* dst_base,
    std::size_t cap,
    std::size_t initial_len,
    bool allow_keep_alive,
    std::size_t max_body_bytes,
    cxx::coro::CancelToken cancel) noexcept {
    ParsedHeaderOutcome out{};
    std::size_t have = initial_len;
    for (;;) {
        if (have > 0u) {
            const HttpParseStatus ps = parse_http1_request(
                cxx::Span<const std::byte>(dst_base, have), cap, allow_keep_alive,
                out.req, max_body_bytes);
            if (ps != HttpParseStatus::incomplete) {
                out.status = ps;
                out.bytes_in_buf = have;
                co_return out;
            }
        }
        if (have >= cap) {
            out.status = HttpParseStatus::headers_too_large;
            out.bytes_in_buf = have;
            co_return out;
        }
        auto dst = cxx::Span<std::byte>(dst_base + have, cap - have);
        auto tr = stream.try_read(dst);
        std::size_t r = 0u;
        if (tr.has_value()) {
            r = *tr;
        } else if (tr.error() == cxx::Error::busy) {
            auto ar = co_await stream.async_read(dst, cancel);
            if (!ar) {
                co_return ar.error();
            }
            r = *ar;
        } else {
            co_return tr.error();
        }
        if (r == 0u) {
            out.eof = true;
            out.bytes_in_buf = have;
            co_return out;
        }
        have += r;
    }
}

#if SLUICE_CXX_CORO_DEFAULT_HEAP_ENABLED
[[nodiscard]] inline cxx::coro::ExpectedTask<cxx::Lease> acquire_header_lease(
    cxx::GateRef gate,
    cxx::LaneClass lane,
    int64_t bytes,
    NetLoop& loop,
    cxx::OpAttrs attrs) noexcept {
    const cxx::coro::CoroEnv env = co_await cxx::coro::current_env();
    co_return co_await cxx::coro::acquire(
        gate, lane, bytes, loop.cq_dispatcher(), attrs,
        env.cancel, 0u, {}, /*try_fast_path=*/false);
}
#endif

template <typename Arena>
[[nodiscard]] inline cxx::coro::ExpectedTask<cxx::Lease> acquire_header_lease(
    std::allocator_arg_t, Arena& /*arena*/,
    cxx::GateRef gate,
    cxx::LaneClass lane,
    int64_t bytes,
    NetLoop& loop,
    cxx::OpAttrs attrs) noexcept {
    const cxx::coro::CoroEnv env = co_await cxx::coro::current_env();
    co_return co_await cxx::coro::acquire(
        gate, lane, bytes, loop.cq_dispatcher(), attrs,
        env.cancel, 0u, {}, /*try_fast_path=*/false);
}

} // namespace http_detail

/**
 * Embedded zero-dependency HTTP/1.1 /metrics & /healthz connection server.
 * Zero dependency on Sluice::telemetry, <string>, <string_view>, <cstdio>, or <functional>.
 *
 * Caller provides:
 *   - Header FixedSlabPool<HeaderSlabBytes, HeaderSlabs>
 *   - Inline response buffer (per conn_slot or shared for sequential handling)
 *   - SLUICE_1.7 TimerBackend (e.g. cxx::Timer& or cxx::EngineRef)
 */
template <AsyncByteStream Stream = StreamSocket>
class BasicHttpEndpointServer {
public:
    BasicHttpEndpointServer(const HttpServerConfig& cfg,
                            HttpHandlerFn handler,
                            void* handler_ctx,
                            DrainCoordinator* external_drain = nullptr) noexcept
        : cfg_(cfg), handler_(handler), handler_ctx_(handler_ctx), ext_drain_(external_drain) {}

    BasicHttpEndpointServer(const BasicHttpEndpointServer&) = delete;
    BasicHttpEndpointServer& operator=(const BasicHttpEndpointServer&) = delete;
    BasicHttpEndpointServer(BasicHttpEndpointServer&&) = delete;
    BasicHttpEndpointServer& operator=(BasicHttpEndpointServer&&) = delete;

    [[nodiscard]] const HttpServerConfig& config() const noexcept { return cfg_; }
    [[nodiscard]] uint32_t active_connections() const noexcept {
        return active_conns_.load(std::memory_order_acquire);
    }

    /// Transitions server into graceful-drain mode:
    ///   - New serve_connection() calls reject immediately with Error::engine_closing
    ///   - Idle keep-alive connections (served > 0) waiting for the next request close immediately
    ///     (connections still awaiting their very first request header are bounded by header_timeout_ms)
    ///   - In-flight requests finish cleanly and emit Connection: close
    /// Note: to make MetricsHealthRouter `/readyz` / `/healthz` reflect this server's drain state,
    /// pass the same DrainCoordinator* to both `HttpEndpointServer` and `MetricsHealthRouter` (or
    /// wire `router.drain = &server.drain_coordinator()`); if fresh readiness probes
    /// must receive HTTP 503 during drain, expose `/readyz` on a separately admitted management server.
    bool begin_drain(uint64_t grace_timeout_ms = 0u) noexcept {
        return active_drain().begin_drain(grace_timeout_ms);
    }

    [[nodiscard]] bool is_draining() const noexcept {
        return active_drain().is_draining();
    }

    [[nodiscard]] bool is_drained() const noexcept {
        return active_drain().is_drained();
    }

    [[nodiscard]] DrainCoordinator& drain_coordinator() noexcept {
        return active_drain();
    }

    [[nodiscard]] const DrainCoordinator& drain_coordinator() const noexcept {
        return active_drain();
    }

#define SLUICE_NET_HTTP_SERVE_BODY(WRITEV_EXPR, WRITE_ERR_EXPR, READ_HDR_EXPR, ACQ_GATE_EXPR)       \
    const std::size_t hdr_cap =                                                                     \
        (cfg_.max_header_bytes < HeaderSlabBytes) ? cfg_.max_header_bytes : HeaderSlabBytes;        \
    if (hdr_cap < 16u || handler_ == nullptr ||                                                     \
        cfg_.max_concurrent_conns == 0u || conn_slot >= cfg_.max_concurrent_conns ||                \
        (cfg_.max_body_bytes > 0u &&                                                                \
         (body_slot.data() == nullptr || body_slot.size() < cfg_.max_body_bytes))) {                \
        (void)stream.close();                                                                       \
        co_return cxx::Error::invalid_arg;                                                          \
    }                                                                                               \
    DrainCoordinator& drain_ref = active_drain();                                                   \
    DrainCoordinator::Guard drain_guard = drain_ref.enter_guard();                                  \
    if (!drain_guard) {                                                                             \
        (void)stream.close();                                                                       \
        co_return cxx::Error::engine_closing;                                                       \
    }                                                                                               \
    {                                                                                               \
        uint32_t cur = active_conns_.load(std::memory_order_acquire);                               \
        for (;;) {                                                                                  \
            if (cur >= cfg_.max_concurrent_conns) {                                                 \
                (void)stream.close();                                                               \
                co_return cxx::Error::busy;                                                         \
            }                                                                                       \
            if (active_conns_.compare_exchange_weak(                                                \
                    cur, cur + 1u, std::memory_order_acq_rel, std::memory_order_acquire)) {         \
                break;                                                                              \
            }                                                                                       \
        }                                                                                           \
    }                                                                                               \
    struct ConnSlotGuard {                                                                          \
        const BasicHttpEndpointServer* self;                                                        \
        ~ConnSlotGuard() noexcept {                                                                 \
            self->active_conns_.fetch_sub(1u, std::memory_order_release);                           \
        }                                                                                           \
    } conn_guard{this};                                                                             \
    std::byte tail_buf[256]{};                                                                      \
    std::size_t tail_len = 0u;                                                                      \
    uint32_t served = 0u;                                                                           \
    for (;;) {                                                                                      \
        if ((stop_tok.valid() && stop_tok.is_cancelled()) ||                                        \
            (served > 0u && drain_ref.is_draining())) {                                             \
            break;                                                                                  \
        }                                                                                           \
        uint64_t header_deadline_ns = 0u;                                                           \
        if (served == 0u) {                                                                         \
            header_deadline_ns = http_detail::deadline_after_ms_ns(                                 \
                cxx::monotonic_now_ns(), cfg_.header_timeout_ms);                                   \
        }                                                                                           \
        if (tail_len == 0u) {                                                                       \
            const uint64_t wait_ms = (served == 0u)                                                 \
                                         ? http_detail::remaining_ms_until(header_deadline_ns)      \
                                         : cfg_.keepalive_idle_ms;                                  \
            if (wait_ms == 0u) {                                                                    \
                break;                                                                              \
            }                                                                                       \
            cxx::coro::CancelSource idle_merge{};                                                   \
            cxx::coro::CancelCallbackNode stop_cb{};                                                \
            cxx::coro::CancelCallbackNode drain_cb{};                                               \
            cxx::coro::CancelToken eff_wait_tok = stop_tok;                                         \
            if (served > 0u) {                                                                      \
                const cxx::coro::CancelToken dtok = drain_ref.idle_cancel_token();                  \
                if (stop_tok.valid()) {                                                             \
                    auto fwd = +[](void* p) noexcept {                                              \
                        (void)static_cast<cxx::coro::CancelSource*>(p)->request_cancel(             \
                            cxx::Error::engine_closing);                                            \
                    };                                                                              \
                    if (!stop_cb.try_register(stop_tok, fwd, &idle_merge) ||                        \
                        !drain_cb.try_register(dtok, fwd, &idle_merge)) {                           \
                        (void)idle_merge.request_cancel(cxx::Error::engine_closing);                \
                    }                                                                               \
                    eff_wait_tok = idle_merge.token();                                              \
                } else {                                                                            \
                    eff_wait_tok = dtok;                                                            \
                }                                                                                   \
            }                                                                                       \
            auto wr = co_await net::with_timeout(                                                   \
                loop, timer_backend, cxx::coro::DurationMs::from_ms(wait_ms),                       \
                stream.async_wait_readable(), eff_wait_tok);                                        \
            if (!wr) {                                                                              \
                break;                                                                              \
            }                                                                                       \
        }                                                                                           \
        if (served > 0u) {                                                                          \
            header_deadline_ns = http_detail::deadline_after_ms_ns(                                 \
                cxx::monotonic_now_ns(), cfg_.header_timeout_ms);                                   \
        }                                                                                           \
        const uint64_t gate_rem_ms = http_detail::remaining_ms_until(header_deadline_ns);           \
        if (gate_rem_ms == 0u) {                                                                    \
            break;                                                                                  \
        }                                                                                           \
        cxx::Lease hdr_lease{};                                                                     \
        auto probe = gate.try_acquire(cfg_.gate_lane, static_cast<int64_t>(hdr_cap), 0u, {});       \
        if (probe.has_value()) {                                                                    \
            hdr_lease = std::move(*probe);                                                          \
        } else if (probe.error() == cxx::Error::busy) {                                             \
            (void)stream.suspend_read();                                                            \
            cxx::OpAttrs acq_attrs{};                                                               \
            acq_attrs.queue_deadline_ms = gate_rem_ms;                                              \
            auto acq = co_await net::with_timeout(                                                  \
                loop, timer_backend, cxx::coro::DurationMs::from_ms(gate_rem_ms),                   \
                ACQ_GATE_EXPR, stop_tok);                                                           \
            if (!acq) {                                                                             \
                if (acq.error() != cxx::Error::overloaded) {                                        \
                    (void)stream.resume_read();                                                     \
                }                                                                                   \
                break;                                                                              \
            }                                                                                       \
            hdr_lease = std::move(*acq);                                                            \
        } else {                                                                                    \
            if (probe.error() == cxx::Error::overloaded) {                                          \
                (void)stream.suspend_read();                                                        \
            }                                                                                       \
            break;                                                                                  \
        }                                                                                           \
        std::byte* const slab = hdr_pool.allocate();                                                \
        if (slab == nullptr) {                                                                      \
            (void)stream.suspend_read();                                                            \
            break;                                                                                  \
        }                                                                                           \
        LeasedBuf hdr_buf(slab, hdr_cap,                                                            \
                          &FixedSlabPool<HeaderSlabBytes, HeaderSlabs>::release_trampoline,         \
                          &hdr_pool, std::move(hdr_lease));                                         \
        (void)stream.resume_read();                                                                 \
        const uint64_t read_rem_ms = http_detail::remaining_ms_until(header_deadline_ns);           \
        if (read_rem_ms == 0u) {                                                                    \
            hdr_buf.reset();                                                                        \
            break;                                                                                  \
        }                                                                                           \
        if (tail_len > 0u) {                                                                        \
            std::memcpy(slab, tail_buf, tail_len);                                                  \
        }                                                                                           \
        const bool allow_ka = cfg_.enable_keep_alive && !drain_ref.is_draining() &&                 \
                              (served + 1u < cfg_.max_requests_per_conn);                           \
        auto pr_res = co_await net::with_timeout(                                                   \
            loop, timer_backend, cxx::coro::DurationMs::from_ms(read_rem_ms),                       \
            READ_HDR_EXPR, stop_tok);                                                               \
        if (!pr_res.has_value()) {                                                                  \
            hdr_buf.reset();                                                                        \
            break;                                                                                  \
        }                                                                                           \
        const http_detail::ParsedHeaderOutcome& pr = *pr_res;                                       \
        if (pr.eof) {                                                                               \
            hdr_buf.reset();                                                                        \
            break;                                                                                  \
        }                                                                                           \
        if (pr.status != HttpParseStatus::ok) {                                                     \
            hdr_buf.reset();                                                                        \
            const uint16_t err_code = (pr.status == HttpParseStatus::headers_too_large) ? 431u      \
                                    : (pr.status == HttpParseStatus::payload_too_large) ? 413u      \
                                    : (pr.status == HttpParseStatus::version_unsupported) ? 505u    \
                                                                                          : 400u;   \
            const cxx::Span<const std::byte> ebuf = http_detail::static_error_response(err_code);   \
            (void)co_await net::with_timeout(                                                       \
                loop, timer_backend, cxx::coro::DurationMs::from_ms(cfg_.write_timeout_ms),         \
                WRITE_ERR_EXPR, stop_tok);                                                          \
            break;                                                                                  \
        }                                                                                           \
        if (pr.req.header_bytes < hdr_cap) {                                                        \
            (void)hdr_buf.shrink_lease(static_cast<int64_t>(pr.req.header_bytes));                  \
        }                                                                                           \
        HttpRequestView req = pr.req;                                                               \
        req.conn_slot = conn_slot;                                                                  \
        if (req.content_length > 0u) {                                                              \
            if (req.content_length > body_slot.size() || body_slot.data() == nullptr) {             \
                hdr_buf.reset();                                                                    \
                break;                                                                              \
            }                                                                                       \
            const std::size_t avail_in_hdr =                                                        \
                (pr.bytes_in_buf > req.header_bytes) ? (pr.bytes_in_buf - req.header_bytes) : 0u;   \
            const std::size_t pre_body =                                                            \
                (avail_in_hdr < req.content_length) ? avail_in_hdr : req.content_length;            \
            if (pre_body > 0u) {                                                                    \
                std::memcpy(body_slot.data(), slab + req.header_bytes, pre_body);                   \
            }                                                                                       \
            std::size_t body_have = pre_body;                                                       \
            bool body_ok = true;                                                                    \
            if (body_have < req.content_length) {                                                   \
                const uint64_t body_deadline_ns = http_detail::deadline_after_ms_ns(                \
                    cxx::monotonic_now_ns(), cfg_.body_timeout_ms);                                 \
                while (body_have < req.content_length) {                                            \
                    if (stop_tok.valid() && stop_tok.is_cancelled()) {                              \
                        body_ok = false;                                                            \
                        break;                                                                      \
                    }                                                                               \
                    const uint64_t body_rem_ms = http_detail::remaining_ms_until(body_deadline_ns); \
                    if (body_rem_ms == 0u) {                                                        \
                        body_ok = false;                                                            \
                        break;                                                                      \
                    }                                                                               \
                    auto bdst = cxx::Span<std::byte>(                                               \
                        body_slot.data() + body_have, req.content_length - body_have);              \
                    auto btr = stream.try_read(bdst);                                               \
                    std::size_t br = 0u;                                                            \
                    if (btr.has_value()) {                                                          \
                        br = *btr;                                                                  \
                    } else if (btr.error() == cxx::Error::busy) {                                   \
                        auto bar = co_await net::with_timeout(                                      \
                            loop, timer_backend, cxx::coro::DurationMs::from_ms(body_rem_ms),       \
                            stream.async_read(bdst, cxx::coro::CancelToken{}), stop_tok);           \
                        if (!bar.has_value()) {                                                     \
                            body_ok = false;                                                        \
                            break;                                                                  \
                        }                                                                           \
                        br = *bar;                                                                  \
                    } else {                                                                        \
                        body_ok = false;                                                            \
                        break;                                                                      \
                    }                                                                               \
                    if (br == 0u) {                                                                 \
                        body_ok = false;                                                            \
                        break;                                                                      \
                    }                                                                               \
                    body_have += br;                                                                \
                }                                                                                   \
            }                                                                                       \
            if (!body_ok) {                                                                         \
                hdr_buf.reset();                                                                    \
                break;                                                                              \
            }                                                                                       \
            req.body = cxx::Span<const std::byte>(body_slot.data(), req.content_length);            \
        }                                                                                           \
        HttpResponseWriter writer(inline_response_buf, cfg_.max_response_bytes);                    \
        handler_(req, writer, handler_ctx_);                                                        \
        const std::size_t avail_after_hdr =                                                         \
            (pr.bytes_in_buf > req.header_bytes) ? (pr.bytes_in_buf - req.header_bytes) : 0u;       \
        const std::size_t extra =                                                                   \
            (avail_after_hdr > req.content_length) ? (avail_after_hdr - req.content_length) : 0u;   \
        if (extra > 0u && extra <= sizeof(tail_buf) && req.keep_alive && !drain_ref.is_draining()) {\
            std::memcpy(tail_buf, slab + req.header_bytes + req.content_length, extra);             \
            tail_len = extra;                                                                       \
        } else {                                                                                    \
            tail_len = 0u;                                                                          \
        }                                                                                           \
        const cxx::Span<const std::byte> body = writer.body_bytes();                                \
        if (writer.overflowed() || body.size() > cfg_.max_response_bytes) {                         \
            writer.release_external_if_any();                                                       \
            hdr_buf.reset();                                                                        \
            const cxx::Span<const std::byte> ebuf = http_detail::static_error_response(500u);       \
            (void)co_await net::with_timeout(                                                       \
                loop, timer_backend, cxx::coro::DurationMs::from_ms(cfg_.write_timeout_ms),         \
                WRITE_ERR_EXPR, stop_tok);                                                          \
            break;                                                                                  \
        }                                                                                           \
        /* Keep hdr_buf alive across format_header_block() and async_writev_all() so handlers */    \
        /* borrowing TextViews/spans from req into response headers/external body never UAF. */     \
        char hdr_out[512]{};                                                                        \
        const bool do_ka = req.keep_alive && !(stop_tok.valid() && stop_tok.is_cancelled()) &&      \
                           !drain_ref.is_draining() && (extra <= sizeof(tail_buf));                 \
        const std::size_t hdr_out_len =                                                             \
            writer.format_header_block(cxx::Span<char>(hdr_out, sizeof(hdr_out)), do_ka);           \
        if (hdr_out_len == 0u) {                                                                    \
            writer.release_external_if_any();                                                       \
            hdr_buf.reset();                                                                        \
            const cxx::Span<const std::byte> ebuf = http_detail::static_error_response(500u);       \
            (void)co_await net::with_timeout(                                                       \
                loop, timer_backend, cxx::coro::DurationMs::from_ms(cfg_.write_timeout_ms),         \
                WRITE_ERR_EXPR, stop_tok);                                                          \
            break;                                                                                  \
        }                                                                                           \
        IoVec iovs[2]{                                                                              \
            IoVec{hdr_out, hdr_out_len},                                                            \
            IoVec{body.data(), body.size()},                                                        \
        };                                                                                          \
        const std::size_t iov_n = (req.method == HttpMethod::head || body.empty()) ? 1u : 2u;       \
        auto wr_res = co_await net::with_timeout(                                                   \
            loop, timer_backend, cxx::coro::DurationMs::from_ms(cfg_.write_timeout_ms),             \
            WRITEV_EXPR, stop_tok);                                                                 \
        writer.release_external_if_any();                                                           \
        hdr_buf.reset();                                                                            \
        if (!wr_res.has_value()) {                                                                  \
            break;                                                                                  \
        }                                                                                           \
        ++served;                                                                                   \
        if (!do_ka) {                                                                               \
            break;                                                                                  \
        }                                                                                           \
    }                                                                                               \
    (void)stream.shutdown_write();                                                                  \
    (void)stream.close();                                                                           \
    co_return cxx::Status::ok();

    template <typename Arena, typename TimerBackendT,
              std::size_t HeaderSlabBytes, std::size_t HeaderSlabs,
              AsyncByteStream ConnStream = TcpStream>
    [[nodiscard]] cxx::coro::StatusTask serve_connection(
        std::allocator_arg_t, Arena& arena,
        ConnStream stream,
        NetLoop& loop,
        cxx::GateRef gate,
        FixedSlabPool<HeaderSlabBytes, HeaderSlabs>& hdr_pool,
        TimerBackendT& timer_backend,
        cxx::Span<std::byte> inline_response_buf,
        uint32_t conn_slot = 0u,
        cxx::coro::CancelToken stop_tok = {},
        cxx::Span<std::byte> body_slot = {}) const noexcept {
        SLUICE_NET_HTTP_SERVE_BODY(
            stream.async_writev_all(
                std::allocator_arg, arena, cxx::Span<const IoVec>(iovs, iov_n),
                cxx::coro::CancelToken{}),
            stream.async_write_all(std::allocator_arg, arena, ebuf, cxx::coro::CancelToken{}),
            http_detail::read_headers_into_buf(
                std::allocator_arg, arena, stream, slab, hdr_cap, tail_len, allow_ka,
                cfg_.max_body_bytes, cxx::coro::CancelToken{}),
            http_detail::acquire_header_lease<Arena>(
                std::allocator_arg, arena, gate, cfg_.gate_lane, static_cast<int64_t>(hdr_cap),
                loop, acq_attrs))
    }

#if SLUICE_CXX_CORO_DEFAULT_HEAP_ENABLED
    template <typename TimerBackendT,
              std::size_t HeaderSlabBytes, std::size_t HeaderSlabs,
              AsyncByteStream ConnStream = TcpStream>
    [[nodiscard]] cxx::coro::StatusTask serve_connection(
        ConnStream stream,
        NetLoop& loop,
        cxx::GateRef gate,
        FixedSlabPool<HeaderSlabBytes, HeaderSlabs>& hdr_pool,
        TimerBackendT& timer_backend,
        cxx::Span<std::byte> inline_response_buf,
        uint32_t conn_slot = 0u,
        cxx::coro::CancelToken stop_tok = {},
        cxx::Span<std::byte> body_slot = {}) const noexcept {
        SLUICE_NET_HTTP_SERVE_BODY(
            stream.async_writev_all(
                cxx::Span<const IoVec>(iovs, iov_n), cxx::coro::CancelToken{}),
            stream.async_write_all(ebuf, cxx::coro::CancelToken{}),
            http_detail::read_headers_into_buf<ConnStream>(
                stream, slab, hdr_cap, tail_len, allow_ka, cfg_.max_body_bytes,
                cxx::coro::CancelToken{}),
            http_detail::acquire_header_lease(
                gate, cfg_.gate_lane, static_cast<int64_t>(hdr_cap), loop, acq_attrs))
    }
#endif

#undef SLUICE_NET_HTTP_SERVE_BODY

private:
    [[nodiscard]] DrainCoordinator& active_drain() const noexcept {
        return (ext_drain_ != nullptr) ? *ext_drain_ : own_drain_;
    }

    HttpServerConfig              cfg_{};
    HttpHandlerFn                 handler_ = nullptr;
    void*                         handler_ctx_ = nullptr;
    DrainCoordinator*             ext_drain_ = nullptr;
    mutable DrainCoordinator      own_drain_{};
    mutable std::atomic<uint32_t> active_conns_{0u};
};

BasicHttpEndpointServer(const HttpServerConfig&, HttpHandlerFn, void*, DrainCoordinator* = nullptr)
    -> BasicHttpEndpointServer<StreamSocket>;

using HttpEndpointServer = BasicHttpEndpointServer<StreamSocket>;

} // namespace net
} // namespace sluice

#endif // SLUICE_NET_HTTP_HPP
