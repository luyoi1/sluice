#include "fuzz_harness.h"

#include <sluice/ipc.hpp>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <utility>

namespace {

using sluice_fuzz::FuzzContext;
using sluice_fuzz::FuzzCursor;
using namespace sluice::ipc;
using namespace sluice::cxx;

constexpr uint64_t kMaxFuzzCap = 512u;
constexpr std::size_t kRawBufBytes = static_cast<std::size_t>(kIpcHeaderBytes + kMaxFuzzCap);

uint64_t pick_edge_u64(FuzzCursor& cursor, uint64_t cap) noexcept {
    switch (cursor.range_u32(0u, 11u)) {
        case 0u: return 0u;
        case 1u: return 1u;
        case 2u: return 7u;
        case 3u: return 8u;
        case 4u: return cap - 8u;
        case 5u: return cap;
        case 6u: return cap + 8u;
        case 7u: return UINT64_MAX;
        case 8u: return UINT64_MAX - 7u;
        case 9u: return UINT64_MAX - cap;
        case 10u: return UINT64_MAX - cap + 8u;
        default: return cursor.next_u64();
    }
}

void tamper_header_or_body(FuzzCursor& cursor,
                           std::byte* raw,
                           uint64_t cap,
                           bool tamper_immutable_fields) noexcept {
    auto* hdr = reinterpret_cast<ShmRingHeader*>(raw);
    std::byte* data = raw + kIpcHeaderBytes;
    const uint32_t mode = cursor.range_u32(0u, 7u);

    if (mode == 0u) {
        // Corrupt write_pos / read_pos with edge values
        hdr->write_pos.store(pick_edge_u64(cursor, cap), std::memory_order_release);
        if (cursor.next_bool()) {
            hdr->read_pos.store(pick_edge_u64(cursor, cap), std::memory_order_release);
        }
    } else if (mode == 1u) {
        // Corrupt FrameHeader at current read_pos offset
        const uint64_t r = hdr->read_pos.load(std::memory_order_relaxed);
        const uint64_t off = r & (cap - 1u);
        if (off + sizeof(FrameHeader) <= cap) {
            FrameHeader fh{};
            fh.payload_len = cursor.chance_pct(40u)
                                 ? UINT32_MAX
                                 : cursor.range_u32(0u, static_cast<uint32_t>(cap * 2u));
            fh.frame_flags = cursor.chance_pct(50u) ? kFrameFlagSkipWrap : cursor.next_u32();
            std::memcpy(data + off, &fh, sizeof(fh));
        }
    } else if (mode == 2u) {
        // Inject double consecutive skip markers
        const uint64_t r = hdr->read_pos.load(std::memory_order_relaxed) & ~7ULL;
        const uint64_t off = r & (cap - 1u);
        const uint64_t tail = cap - off;
        if (tail >= kFrameHeaderBytes) {
            FrameHeader skip1{};
            skip1.payload_len = static_cast<uint32_t>(tail - kFrameHeaderBytes);
            skip1.frame_flags = kFrameFlagSkipWrap;
            std::memcpy(data + off, &skip1, sizeof(skip1));

            FrameHeader skip2{};
            skip2.payload_len = static_cast<uint32_t>(cap - kFrameHeaderBytes);
            skip2.frame_flags = kFrameFlagSkipWrap;
            std::memcpy(data, &skip2, sizeof(skip2));

            hdr->read_pos.store(r, std::memory_order_release);
            hdr->write_pos.store(r + tail + kFrameHeaderBytes, std::memory_order_release);
        }
    } else if (mode == 3u) {
        // Random byte burst into ring data body
        const std::size_t off = static_cast<std::size_t>(cursor.range_u32(0u, static_cast<uint32_t>(cap - 1u)));
        const std::size_t len = static_cast<std::size_t>(
            cursor.range_u32(1u, static_cast<uint32_t>(std::min<uint64_t>(32u, cap - off))));
        uint8_t tmp[32]{};
        const std::size_t got = cursor.consume_bytes(tmp, len);
        if (got > 0u) {
            std::memcpy(data + off, tmp, got);
        }
    } else if (mode == 4u) {
        // Toggle close flags / wake sequences
        hdr->producer_closed.store(cursor.range_u32(0u, 2u), std::memory_order_release);
        hdr->consumer_closed.store(cursor.range_u32(0u, 2u), std::memory_order_release);
        hdr->producer_wake_seq.store(cursor.next_u32(), std::memory_order_release);
        hdr->consumer_wake_seq.store(cursor.next_u32(), std::memory_order_release);
    } else if (mode == 5u && tamper_immutable_fields) {
        // Corrupt header metadata bytes directly (tests attach validation)
        const std::size_t off = static_cast<std::size_t>(cursor.range_u32(0u, kIpcHeaderBytes - 1u));
        const std::size_t len = static_cast<std::size_t>(
            cursor.range_u32(1u, static_cast<uint32_t>(std::min<std::size_t>(16u, kIpcHeaderBytes - off))));
        uint8_t tmp[16]{};
        const std::size_t got = cursor.consume_bytes(tmp, len);
        if (got > 0u) {
            std::memcpy(raw + off, tmp, got);
        }
    } else if (mode == 6u) {
        // Craft a valid-looking frame with adversarial IpcEnvelope inside
        const uint64_t r = hdr->read_pos.load(std::memory_order_relaxed) & ~7ULL;
        const uint64_t off = r & (cap - 1u);
        const uint64_t tail = cap - off;
        if (tail >= kFrameHeaderBytes + sizeof(IpcEnvelope)) {
            const uint32_t plen = cursor.range_u32(
                0u, static_cast<uint32_t>(tail - kFrameHeaderBytes));
            FrameHeader fh{};
            fh.payload_len = plen;
            fh.frame_flags = 0u;
            std::memcpy(data + off, &fh, sizeof(fh));
            if (plen >= sizeof(IpcEnvelope)) {
                IpcEnvelope env{};
                env.ordinal = cursor.next_u64();
                env.payload_bytes = cursor.chance_pct(50u) ? UINT32_MAX : cursor.next_u32();
                env.flags = cursor.next_u32();
                std::memcpy(data + off + kFrameHeaderBytes, &env, sizeof(env));
            }
            hdr->read_pos.store(r, std::memory_order_release);
            hdr->write_pos.store(r + aligned_frame_total(plen), std::memory_order_release);
        }
    } else {
        // Near-UINT64_MAX read/write pair
        const uint64_t base_pos = UINT64_MAX - cap - 15u + (cursor.range_u32(0u, 32u) & ~7u);
        hdr->read_pos.store(base_pos, std::memory_order_release);
        hdr->write_pos.store(base_pos + (cursor.range_u32(0u, 32u) & ~7u), std::memory_order_release);
    }
}

void run_fuzz(FuzzCursor& cursor, FuzzContext& ctx, uint64_t steps) {
    // 1. Raw arbitrary-byte attach fuzzing on a 64B-aligned region
    alignas(64) std::byte raw_attach[kRawBufBytes]{};
    {
        uint8_t tmp[kRawBufBytes]{};
        const std::size_t n = cursor.consume_bytes(tmp, sizeof(tmp));
        if (n > 0u) {
            std::memcpy(raw_attach, tmp, n);
        }
        const std::size_t misalign = static_cast<std::size_t>(cursor.range_u32(0u, 63u));
        const std::size_t fuzzed_len = static_cast<std::size_t>(
            cursor.range_u32(0u, static_cast<uint32_t>(kRawBufBytes - misalign)));
        auto att_exp = ShmRing::attach(raw_attach + misalign, fuzzed_len);
        if (att_exp.has_value()) {
            FUZZ_CHECK(ctx, misalign == 0u);
            FUZZ_CHECK(ctx, att_exp->valid());
            FUZZ_CHECK(ctx, is_power_of_two_u64(att_exp->capacity()));
            FUZZ_CHECK(ctx, att_exp->capacity() >= kIpcMinCapacity);
            FUZZ_CHECK(ctx, static_cast<uint64_t>(fuzzed_len) >=
                                static_cast<uint64_t>(kIpcHeaderBytes) + att_exp->capacity());
        }
    }

    // 2. Interleaved untrusted-peer fuzzing over a real ShmRegion (256B header + data ring)
    static constexpr uint64_t kCaps[] = {64u, 128u, 256u, 512u};
    const uint64_t cap = kCaps[cursor.range_u32(0u, 3u)];
    const std::size_t total_bytes = static_cast<std::size_t>(ShmRing::required_bytes(cap));

    alignas(64) std::byte fallback_buf[kRawBufBytes]{};
    auto reg_exp = ShmRegion::create_anonymous(total_bytes, "sluice_ipc_fuzz");
    std::byte* base = reg_exp.has_value() ? reg_exp->data() : fallback_buf;
    const std::size_t base_bytes = reg_exp.has_value() ? reg_exp->size() : total_bytes;

    IpcConfig cfg{};
    cfg.data_capacity = cap;
    cfg.enable_shared_futex = cursor.next_bool();
    auto ring_exp = ShmRing::init(base, base_bytes, cfg);
    FUZZ_CHECK(ctx, ring_exp.has_value());
    ShmRing ring = std::move(*ring_exp);

    const std::byte* const data_begin = base + kIpcHeaderBytes;
    const std::byte* const data_end = data_begin + cap;

    const uint64_t iter_limit =
        cursor.from_libfuzzer_bytes() ? std::min<uint64_t>(steps, 128u) : steps;

    uint8_t sink = 0u;
    for (uint64_t i = 0u; i < iter_limit; ++i) {
        ctx.step = i;
        const uint32_t op = cursor.range_u32(0u, 11u);

        if (op <= 2u) {
            // Producer try_reserve + optional write + commit
            const uint32_t len = cursor.chance_pct(20u)
                                     ? UINT32_MAX
                                     : cursor.range_u32(0u, static_cast<uint32_t>(cap));
            const uint32_t flags = cursor.chance_pct(15u) ? kFrameFlagSkipWrap : (cursor.next_u32() & ~kFrameFlagSkipWrap);
            auto res_exp = ring.try_reserve(len, flags);
            if (res_exp.has_value()) {
                ShmRing::Reservation res = std::move(*res_exp);
                FUZZ_CHECK(ctx, res.valid());
                FUZZ_CHECK(ctx, res.payload.size() == len);
                if (len > 0u) {
                    FUZZ_CHECK(ctx, res.payload.data() >= data_begin);
                    FUZZ_CHECK(ctx, res.payload.data() + len <= data_end);
                    std::memset(res.payload.data(), static_cast<int>(i & 0xFFu), len);
                    if (len >= sizeof(IpcEnvelope) && cursor.chance_pct(50u)) {
                        IpcEnvelope env{};
                        env.ordinal = i;
                        env.payload_bytes = len - static_cast<uint32_t>(sizeof(IpcEnvelope));
                        env.flags = flags;
                        std::memcpy(res.payload.data(), &env, sizeof(env));
                    }
                }
                if (cursor.chance_pct(80u)) {
                    ring.commit(res);
                    FUZZ_CHECK(ctx, !res.valid());
                }
            }
        } else if (op <= 5u) {
            // Consumer try_peek + decode_envelope + optional consume
            auto fv_exp = ring.try_peek();
            if (fv_exp.has_value()) {
                ShmRing::FrameView fv = std::move(*fv_exp);
                FUZZ_CHECK(ctx, fv.valid());
                FUZZ_CHECK(ctx, fv.payload.size() == fv.payload_len);
                if (fv.payload_len > 0u) {
                    FUZZ_CHECK(ctx, fv.payload.data() >= data_begin);
                    FUZZ_CHECK(ctx, fv.payload.data() + fv.payload_len <= data_end);
                    sink ^= static_cast<uint8_t>(fv.payload[0]);
                    sink ^= static_cast<uint8_t>(fv.payload[fv.payload_len - 1u]);
                }

                Span<const std::byte> body{};
                auto env_exp = IpcGateBridge::decode_envelope(fv, body);
                if (env_exp.has_value()) {
                    FUZZ_CHECK(ctx, body.size() == env_exp->payload_bytes);
                    FUZZ_CHECK(ctx, body.size() + sizeof(IpcEnvelope) == fv.payload.size());
                    if (!body.empty()) {
                        FUZZ_CHECK(ctx, body.data() >= data_begin);
                        FUZZ_CHECK(ctx, body.data() + body.size() <= data_end);
                        sink ^= static_cast<uint8_t>(body[0]);
                        sink ^= static_cast<uint8_t>(body[body.size() - 1u]);
                    }
                }

                if (cursor.chance_pct(85u)) {
                    ring.consume(fv);
                    FUZZ_CHECK(ctx, !fv.valid());
                }
            }
        } else if (op == 6u || op == 7u) {
            // Untrusted peer tampers with header / ring body
            tamper_header_or_body(cursor, base, cap, false);
        } else if (op == 8u) {
            // Query stats (must never crash or report used_bytes > data_capacity)
            auto st_exp = ring.stats();
            FUZZ_CHECK(ctx, st_exp.has_value());
            FUZZ_CHECK(ctx, st_exp->data_capacity == cap);
            FUZZ_CHECK(ctx, st_exp->used_bytes <= cap);
        } else if (op == 9u) {
            // Non-blocking 0-timeout wait_readable / wait_writable (must never hang)
            (void)ring.wait_readable(0u);
            const uint64_t req_free = cursor.range_u64(0u, cap);
            (void)ring.wait_writable(req_free, 0u);
        } else if (op == 10u) {
            // Tamper header copy and test ShmRing::attach() + ShmHandshakeMsg decode
            alignas(64) std::byte copy_buf[kRawBufBytes]{};
            std::memcpy(copy_buf, base, total_bytes);
            tamper_header_or_body(cursor, copy_buf, cap, true);
            const std::size_t trunc = cursor.chance_pct(30u)
                                          ? static_cast<std::size_t>(cursor.range_u32(0u, static_cast<uint32_t>(total_bytes)))
                                          : total_bytes;
            auto att_exp = ShmRing::attach(copy_buf, trunc);
            if (att_exp.has_value()) {
                FUZZ_CHECK(ctx, att_exp->valid());
                FUZZ_CHECK(ctx, static_cast<uint64_t>(trunc) >=
                                    static_cast<uint64_t>(kIpcHeaderBytes) + att_exp->capacity());
                (void)att_exp->try_peek();
                (void)att_exp->stats();
            }

            // Fuzz 48-byte ShmHandshakeMsg decoding (fail-closed invariants)
            std::byte hs_raw[kShmHandshakeMsgBytes]{};
            (void)cursor.consume_bytes(reinterpret_cast<uint8_t*>(hs_raw), kShmHandshakeMsgBytes);
            auto hs_exp = decode_handshake_msg(
                Span<const std::byte>(hs_raw, kShmHandshakeMsgBytes));
            if (hs_exp.has_value()) {
                FUZZ_CHECK(ctx, hs_exp->magic == kShmHandshakeMagic);
                FUZZ_CHECK(ctx, hs_exp->version == kShmHandshakeVersion);
                FUZZ_CHECK(ctx, hs_exp->msg_bytes == kShmHandshakeMsgBytes);
                FUZZ_CHECK(ctx, (hs_exp->flags & ~kShmHandshakeKnownFlags) == 0u);
                FUZZ_CHECK(ctx, hs_exp->reserved == 0u);
                FUZZ_CHECK(ctx, hs_exp->fd_count >= 1u && hs_exp->fd_count <= kShmHandshakeMaxFds);
            }
        } else {
            // Exercise Line 3 liveness + reset_epoch() or clean re-init
            if (cursor.next_bool()) {
                const uint32_t pid = cursor.range_u32(1u, 65535u);
                (void)ring.register_peer(PeerRole::producer, pid);
                (void)ring.touch_heartbeat(PeerRole::producer, cursor.next_u64());
                (void)ring.mark_peer_dead(PeerRole::producer);
                const auto prev_st = ring.stats();
                FUZZ_CHECK(ctx, prev_st.has_value());
                const auto rst = ring.reset_epoch();
                FUZZ_CHECK(ctx, rst.has_value());
                const auto next_st = ring.stats();
                FUZZ_CHECK(ctx, next_st.has_value());
                FUZZ_CHECK(ctx, next_st->epoch == prev_st->epoch + 1u);
                FUZZ_CHECK(ctx, next_st->reset_gen == prev_st->reset_gen + 1u);
                FUZZ_CHECK(ctx, next_st->producer_pid == 0u && next_st->liveness_flags == 0u);
            } else {
                cfg.enable_shared_futex = cursor.next_bool();
                auto re_exp = ShmRing::init(base, base_bytes, cfg);
                FUZZ_CHECK(ctx, re_exp.has_value());
                ring = std::move(*re_exp);
            }
        }
    }
    (void)sink;
}

} // namespace

SLUICE_FUZZ_ENTRYPOINT("ipc_shm_ring_untrusted", UINT64_C(0x51C1BC00DEADBEEF), 2000u, 16u, run_fuzz)
