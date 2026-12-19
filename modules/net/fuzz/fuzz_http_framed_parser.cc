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
    const size_t max_hdr = kMaxHdrs[cursor.range_u32(0u, 5u)];
    const bool allow_ka = cursor.next_bool();

    sluice::net::HttpRequestView req{};
    const auto full_st = sluice::net::parse_http1_request(
        sluice::cxx::Span<const std::byte>(base, total), max_hdr, allow_ka, req);
    if (full_st == sluice::net::HttpParseStatus::ok) {
        FUZZ_CHECK(ctx, req.header_bytes >= 4u && req.header_bytes <= total);
        FUZZ_CHECK(ctx, req.header_bytes <= max_hdr);
        FUZZ_CHECK(ctx, req.path.size <= req.target.size);
        if (req.http_minor == 1u) {
            FUZZ_CHECK(ctx, req.has_host);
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

    /* Partial-prefix incremental parsing sanity check. */
    const size_t prefix_step = std::max<size_t>(1u, total / 8u);
    for (size_t p = 0u; p < total; p += prefix_step) {
        sluice::net::HttpRequestView preq{};
        const auto pst = sluice::net::parse_http1_request(
            sluice::cxx::Span<const std::byte>(base, p), 4096u, allow_ka, preq);
        if (pst == sluice::net::HttpParseStatus::ok) {
            FUZZ_CHECK(ctx, preq.header_bytes <= p);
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
