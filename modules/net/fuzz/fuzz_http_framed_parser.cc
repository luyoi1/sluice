#include "fuzz_harness.h"

#include <sluice/net/framed.hpp>
#include <sluice/net/http.hpp>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <string>
#include <vector>

namespace {

using sluice_fuzz::FuzzContext;
using sluice_fuzz::FuzzCursor;

void run_fuzz(FuzzCursor& cursor, FuzzContext& ctx, uint64_t /*steps*/) {
    const std::string raw = cursor.consume_string(cursor.from_libfuzzer_bytes() ? 1024u : 512u);
    const std::byte* base = reinterpret_cast<const std::byte*>(raw.data());
    const size_t total = raw.size();

    /* 1. Fuzz RFC 9112 HTTP/1.x request parser on full buffer and partial prefixes. */
    static constexpr size_t kMaxHdrs[] = {0u, 15u, 16u, 64u, 256u, 4096u};
    static constexpr size_t kMaxBodies[] = {0u, 1u, 64u, 512u, 4096u};
    const size_t max_hdr = kMaxHdrs[cursor.range_u32(0u, 5u)];
    const size_t max_body = kMaxBodies[cursor.range_u32(0u, 4u)];
    const bool allow_ka = cursor.next_bool();

    auto scan_header_invariants = [](const char* data, size_t hdr_bytes,
                                     bool& has_te, bool& has_expect, size_t& cl_count) noexcept {
        has_te = false;
        has_expect = false;
        cl_count = 0u;
        const char* p = data;
        const char* end = data + hdr_bytes;
        const char* rl_cr = static_cast<const char*>(std::memchr(p, '\r', static_cast<size_t>(end - p)));
        if (rl_cr == nullptr || rl_cr + 2 > end) {
            return;
        }
        p = rl_cr + 2;
        while (p + 2 <= end) {
            const char* cr = static_cast<const char*>(std::memchr(p, '\r', static_cast<size_t>(end - p)));
            if (cr == nullptr || cr == p) {
                break;
            }
            const size_t line_len = static_cast<size_t>(cr - p);
            const char* colon = static_cast<const char*>(std::memchr(p, ':', line_len));
            if (colon != nullptr) {
                const sluice::net::TextView name(p, static_cast<size_t>(colon - p));
                if (name.iequals_ascii(sluice::net::TextView::literal("Transfer-Encoding"))) {
                    has_te = true;
                } else if (name.iequals_ascii(sluice::net::TextView::literal("Expect"))) {
                    has_expect = true;
                } else if (name.iequals_ascii(sluice::net::TextView::literal("Content-Length"))) {
                    ++cl_count;
                }
            }
            p = cr + 2;
        }
    };

    sluice::net::HttpRequestView req{};
    const auto full_st = sluice::net::parse_http1_request(
        sluice::cxx::Span<const std::byte>(base, total), max_hdr, allow_ka, req, max_body);
    if (full_st == sluice::net::HttpParseStatus::ok) {
        FUZZ_CHECK(ctx, req.header_bytes >= 4u && req.header_bytes <= total);
        FUZZ_CHECK(ctx, req.header_bytes <= max_hdr);
        FUZZ_CHECK(ctx, req.path.size <= req.target.size);
        FUZZ_CHECK(ctx, req.content_length <= max_body);
        if (req.http_minor == 1u) {
            FUZZ_CHECK(ctx, req.has_host);
        }
        bool has_te = false;
        bool has_expect = false;
        size_t cl_count = 0u;
        scan_header_invariants(raw.data(), req.header_bytes, has_te, has_expect, cl_count);
        FUZZ_CHECK(ctx, !has_te);
        FUZZ_CHECK(ctx, !has_expect);
        FUZZ_CHECK(ctx, cl_count <= 1u);
        FUZZ_CHECK(ctx, (cl_count == 1u) == req.has_content_length);
        if (req.content_length > 0u) {
            FUZZ_CHECK(ctx, max_body > 0u);
            FUZZ_CHECK(ctx, req.has_content_length);
            FUZZ_CHECK(ctx, req.method != sluice::net::HttpMethod::get &&
                                req.method != sluice::net::HttpMethod::head);
            /* Fail-closed monotonicity: re-parsing with max_body_bytes=0 MUST reject with 400. */
            sluice::net::HttpRequestView fc_req{};
            const auto fc_st = sluice::net::parse_http1_request(
                sluice::cxx::Span<const std::byte>(base, total), max_hdr, allow_ka, fc_req);
            FUZZ_CHECK(ctx, fc_st == sluice::net::HttpParseStatus::bad_request);
            if (req.content_length > 1u) {
                sluice::net::HttpRequestView tight_req{};
                const auto tight_st = sluice::net::parse_http1_request(
                    sluice::cxx::Span<const std::byte>(base, total), max_hdr, allow_ka, tight_req,
                    req.content_length - 1u);
                FUZZ_CHECK(ctx, tight_st == sluice::net::HttpParseStatus::payload_too_large);
            }
        }
        /* Format response header across tiny, exact, and generous capacities. */
        std::byte inline_body[64]{};
        sluice::net::HttpResponseWriter writer(
            sluice::cxx::Span<std::byte>(inline_body, sizeof(inline_body)));
        writer.set_status(static_cast<uint16_t>(cursor.range_u32(200u, 505u)));
        (void)writer.append_body(sluice::net::TextView::literal("ok\n"));
        static constexpr size_t kRespCaps[] = {0u, 1u, 16u, 64u, 512u};
        for (size_t cap : kRespCaps) {
            std::vector<char> hdr_buf(cap + 16u, '\x5A');
            const size_t written = writer.format_header_block(
                sluice::cxx::Span<char>(hdr_buf.data(), cap), req.keep_alive);
            FUZZ_CHECK(ctx, written <= cap);
            for (size_t i = cap; i < hdr_buf.size(); ++i) {
                FUZZ_CHECK(ctx, hdr_buf[i] == '\x5A');
            }
        }
    }

    /* 1b. Structured bounded-POST & anti-smuggling differential invariants. */
    {
        auto parse_str = [](const std::string& s, size_t mb, sluice::net::HttpRequestView& out) noexcept {
            return sluice::net::parse_http1_request(
                sluice::cxx::Span<const std::byte>(
                    reinterpret_cast<const std::byte*>(s.data()), s.size()),
                4096u, true, out, mb);
        };
        const size_t bound = kMaxBodies[cursor.range_u32(1u, 4u)]; /* 1, 64, 512, 4096 */
        const std::string exact_post =
            "POST /v1/ingest HTTP/1.1\r\nHost: svc.local\r\nContent-Length: " +
            std::to_string(bound) + "\r\n\r\n";
        sluice::net::HttpRequestView r_exact{};
        FUZZ_CHECK(ctx, parse_str(exact_post, bound, r_exact) == sluice::net::HttpParseStatus::ok);
        FUZZ_CHECK(ctx, r_exact.method == sluice::net::HttpMethod::post);
        FUZZ_CHECK(ctx, r_exact.has_content_length && r_exact.content_length == bound);
        /* Fail-closed with max_body_bytes = 0. */
        sluice::net::HttpRequestView r_fc{};
        FUZZ_CHECK(ctx, parse_str(exact_post, 0u, r_fc) == sluice::net::HttpParseStatus::bad_request);

        /* Boundary cl == max_body_bytes + 1 MUST return payload_too_large (413). */
        const std::string over_post =
            "POST /v1/ingest HTTP/1.1\r\nHost: svc.local\r\nContent-Length: " +
            std::to_string(bound + 1u) + "\r\n\r\n";
        sluice::net::HttpRequestView r_over{};
        FUZZ_CHECK(ctx, parse_str(over_post, bound, r_over) == sluice::net::HttpParseStatus::payload_too_large);

        /* Duplicate Content-Length (including 0+0 and equal non-zero) MUST return 400. */
        const std::string dup_cl_eq =
            "POST /v1/ingest HTTP/1.1\r\nHost: svc.local\r\nContent-Length: " +
            std::to_string(bound) + "\r\nContent-Length: " + std::to_string(bound) + "\r\n\r\n";
        const std::string dup_cl_zero =
            "POST /v1/ingest HTTP/1.1\r\nHost: svc.local\r\nContent-Length: 0\r\nContent-Length: 0\r\n\r\n";
        sluice::net::HttpRequestView r_smug{};
        FUZZ_CHECK(ctx, parse_str(dup_cl_eq, bound, r_smug) == sluice::net::HttpParseStatus::bad_request);
        FUZZ_CHECK(ctx, parse_str(dup_cl_zero, bound, r_smug) == sluice::net::HttpParseStatus::bad_request);

        /* CL + TE (both orders, even with cl > bound) MUST return 400. */
        const std::string cl_te =
            "POST /v1/ingest HTTP/1.1\r\nHost: svc.local\r\nContent-Length: " +
            std::to_string(bound + 1u) + "\r\nTransfer-Encoding: chunked\r\n\r\n";
        const std::string te_cl =
            "POST /v1/ingest HTTP/1.1\r\nHost: svc.local\r\ntransfer-encoding: identity\r\nContent-Length: " +
            std::to_string(bound) + "\r\n\r\n";
        FUZZ_CHECK(ctx, parse_str(cl_te, bound, r_smug) == sluice::net::HttpParseStatus::bad_request);
        FUZZ_CHECK(ctx, parse_str(te_cl, bound, r_smug) == sluice::net::HttpParseStatus::bad_request);

        /* Expect: 100-continue MUST return 400. */
        const std::string exp_100 =
            "POST /v1/ingest HTTP/1.1\r\nHost: svc.local\r\nExpect: 100-continue\r\nContent-Length: " +
            std::to_string(bound) + "\r\n\r\n";
        FUZZ_CHECK(ctx, parse_str(exp_100, bound, r_smug) == sluice::net::HttpParseStatus::bad_request);

        /* GET / HEAD with Content-Length > 0 MUST return 400 even when max_body_bytes > 0. */
        const std::string get_body =
            "GET /v1/ingest HTTP/1.1\r\nHost: svc.local\r\nContent-Length: 1\r\n\r\n";
        const std::string head_body =
            "HEAD /v1/ingest HTTP/1.1\r\nHost: svc.local\r\nContent-Length: 1\r\n\r\n";
        FUZZ_CHECK(ctx, parse_str(get_body, bound, r_smug) == sluice::net::HttpParseStatus::bad_request);
        FUZZ_CHECK(ctx, parse_str(head_body, bound, r_smug) == sluice::net::HttpParseStatus::bad_request);
    }

    /* Partial-prefix incremental parsing sanity check. */
    const size_t prefix_step = std::max<size_t>(1u, total / 8u);
    for (size_t p = 0u; p < total; p += prefix_step) {
        sluice::net::HttpRequestView preq{};
        const auto pst = sluice::net::parse_http1_request(
            sluice::cxx::Span<const std::byte>(base, p), 4096u, allow_ka, preq, max_body);
        if (pst == sluice::net::HttpParseStatus::ok) {
            FUZZ_CHECK(ctx, preq.header_bytes <= p);
            FUZZ_CHECK(ctx, preq.content_length <= max_body);
        }
    }

    /* Exercise http_detail helpers directly. */
    uint64_t parsed_num = 0u;
    (void)sluice::net::http_detail::parse_decimal_u64(
        sluice::net::TextView(raw.data(), raw.size()), parsed_num);
    bool saw_close = false;
    bool saw_ka = false;
    sluice::net::http_detail::scan_connection_tokens(
        sluice::net::TextView(raw.data(), raw.size()), saw_close, saw_ka);

    /* 2. Fuzz framed.hpp length-prefix decode/encode roundtrip across all 4 formats. */
    static constexpr sluice::net::LengthPrefixFormat kFmts[] = {
        sluice::net::LengthPrefixFormat::u16_be,
        sluice::net::LengthPrefixFormat::u16_le,
        sluice::net::LengthPrefixFormat::u32_be,
        sluice::net::LengthPrefixFormat::u32_le,
    };
    for (const auto fmt : kFmts) {
        const size_t hlen = sluice::net::framed_detail::header_size(fmt);
        if (total >= hlen) {
            const size_t dec = sluice::net::framed_detail::decode_length(fmt, base);
            std::byte enc[4]{};
            size_t out_hlen = 0u;
            const bool ok = sluice::net::framed_detail::encode_length(fmt, dec, enc, out_hlen);
            FUZZ_CHECK(ctx, ok);
            FUZZ_CHECK(ctx, out_hlen == hlen);
            FUZZ_CHECK(ctx, std::memcmp(enc, base, hlen) == 0);
        }
    }

    /* 3. Fuzz delimited scanner with delim_len in 1..4 and arbitrary scan_from offsets. */
    const size_t delim_len = static_cast<size_t>(cursor.range_u32(1u, 4u));
    char delim[4]{'\n', '\0', '\0', '\0'};
    for (size_t i = 0u; i < delim_len; ++i) {
        delim[i] = static_cast<char>(cursor.next_u8());
    }
    const size_t scan_from = (total == 0u) ? 0u : static_cast<size_t>(cursor.range_u32(0u, static_cast<uint32_t>(total)));
    size_t dpos = 0u;
    if (sluice::net::framed_detail::find_delimiter(base, total, scan_from, delim, delim_len, dpos)) {
        FUZZ_CHECK(ctx, dpos >= scan_from);
        FUZZ_CHECK(ctx, dpos + delim_len <= total);
        FUZZ_CHECK(ctx, std::memcmp(base + dpos, delim, delim_len) == 0);
    }
}

} // namespace

SLUICE_FUZZ_ENTRYPOINT("http_framed_parser",
                       UINT64_C(0x4779F2A300000001),
                       128u,
                       32u,
                       run_fuzz)
