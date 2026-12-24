#include <sluice/ipc.hpp>

#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <thread>
#include <utility>

extern "C" uint64_t sluice_test_malloc_calls();
extern "C" uint64_t sluice_test_free_calls();

namespace {

using namespace sluice::ipc;
using namespace sluice::cxx;

void check(bool cond, const char* msg) noexcept {
    if (!cond) {
        std::fprintf(stderr, "test_ipc_shm_ring FAILED: %s\n", msg);
        std::fflush(stderr);
        std::abort();
    }
}

uint64_t splitmix64(uint64_t x) noexcept {
    x += 0x9E3779B97F4A7C15ULL;
    x = (x ^ (x >> 30)) * 0xBF58476D1CE4E5B9ULL;
    x = (x ^ (x >> 27)) * 0x94D049BB133111EBULL;
    return x ^ (x >> 31);
}

void test_wraparound_and_zero_alloc() noexcept {
    constexpr uint64_t kCap = 256u; // Small ring to force frequent wraparound & skip markers
    auto reg_exp = ShmRegion::create_anonymous(static_cast<std::size_t>(ShmRing::required_bytes(kCap)));
    check(reg_exp.has_value(), "create_anonymous for wraparound test");
    ShmRegion reg = std::move(*reg_exp);

    IpcConfig cfg{};
    cfg.data_capacity = kCap;
    cfg.enable_shared_futex = true;
    auto prod_exp = ShmRing::init(reg, cfg);
    check(prod_exp.has_value(), "ShmRing::init");
    ShmRing prod = std::move(*prod_exp);

    auto cons_exp = ShmRing::attach(reg);
    check(cons_exp.has_value(), "ShmRing::attach");
    ShmRing cons = std::move(*cons_exp);

    // Invalid argument boundary checks
    check(prod.try_reserve(0u, kFrameFlagSkipWrap).error() == Error::invalid_arg,
          "user_flags with kFrameFlagSkipWrap must fail");
    check(prod.try_reserve(static_cast<uint32_t>(prod.max_payload_bytes() + 1u)).error() ==
              Error::invalid_arg,
          "oversized payload > max_payload_bytes must fail");

    // Measure zero-allocation hot path across 512 variable-length frames
    const uint64_t m_before = sluice_test_malloc_calls();
    const uint64_t f_before = sluice_test_free_calls();

    for (uint32_t i = 0u; i < 512u; ++i) {
        const uint32_t len = (i * 19u) % static_cast<uint32_t>(prod.max_payload_bytes() + 1u);
        const uint32_t flags = (i & 0x7Fu) << 1u; // avoid bit 0 (kFrameFlagSkipWrap)

        auto r_exp = prod.try_reserve(len, flags);
        check(r_exp.has_value(), "try_reserve in sequential wraparound");
        ShmRing::Reservation res = std::move(*r_exp);
        check(res.payload.size() == len, "reservation size mismatch");
        for (uint32_t b = 0u; b < len; ++b) {
            res.payload[b] = static_cast<std::byte>((i + b * 7u) & 0xFFu);
        }
        prod.commit(res);

        auto fv_exp = cons.try_peek();
        check(fv_exp.has_value(), "try_peek in sequential wraparound");
        ShmRing::FrameView fv = std::move(*fv_exp);
        check(fv.payload.size() == len, "peek size mismatch");
        check(fv.user_flags == flags, "peek user_flags mismatch");
        for (uint32_t b = 0u; b < len; ++b) {
            check(fv.payload[b] == static_cast<std::byte>((i + b * 7u) & 0xFFu),
                  "payload byte mismatch");
        }
        cons.consume(fv);
    }

    const uint64_t m_after = sluice_test_malloc_calls();
    const uint64_t f_after = sluice_test_free_calls();
    check(m_after == m_before && f_after == f_before,
          "ShmRing hot path must perform 0 malloc/free calls");

    auto st_exp = prod.stats();
    check(st_exp.has_value(), "stats()");
    check(st_exp->frames_committed == 512u && st_exp->frames_consumed == 512u,
          "stats frame counts == 512");
    check(st_exp->used_bytes == 0u, "ring empty after drain");
}

void test_corrupted_peer_defense() noexcept {
    constexpr uint64_t kCap = 256u;
    alignas(64) std::byte raw[kIpcHeaderBytes + kCap]{};

    // 1. Uninitialized region attach must fail
    check(!ShmRing::attach(raw, sizeof(raw)).has_value(), "attach uninitialized must fail");

    IpcConfig cfg{};
    cfg.data_capacity = kCap;
    auto ring_exp = ShmRing::init(raw, sizeof(raw), cfg);
    check(ring_exp.has_value(), "init aligned buffer");
    ShmRing ring = std::move(*ring_exp);
    auto* hdr = reinterpret_cast<ShmRingHeader*>(raw);

    // 2. Corrupted write_pos < read_pos -> Error::internal
    hdr->read_pos.store(64u, std::memory_order_release);
    hdr->write_pos.store(32u, std::memory_order_release);
    check(ring.try_reserve(16u).error() == Error::internal, "w < r reserve -> internal");
    check(ring.try_peek().error() == Error::internal, "w < r peek -> internal");

    // 3. Corrupted (w - r) > capacity -> Error::internal
    hdr->read_pos.store(0u, std::memory_order_release);
    hdr->write_pos.store(kCap + 16u, std::memory_order_release);
    check(ring.try_reserve(16u).error() == Error::internal, "w-r > cap reserve -> internal");
    check(ring.try_peek().error() == Error::internal, "w-r > cap peek -> internal");

    // 4. Unaligned write_pos -> Error::internal
    hdr->read_pos.store(0u, std::memory_order_release);
    hdr->write_pos.store(13u, std::memory_order_release);
    check(ring.try_peek().error() == Error::internal, "unaligned w peek -> internal");

    // 5. Corrupted frame payload_len exceeding available bytes -> Error::internal
    hdr->read_pos.store(0u, std::memory_order_release);
    hdr->write_pos.store(16u, std::memory_order_release);
    FrameHeader bad_fh{};
    bad_fh.payload_len = 500u;
    bad_fh.frame_flags = 0u;
    std::memcpy(raw + kIpcHeaderBytes, &bad_fh, sizeof(bad_fh));
    check(ring.try_peek().error() == Error::internal, "oversized frame payload_len -> internal");

    // 6. Corrupted skip marker whose length != tail -> Error::internal
    FrameHeader bad_skip{};
    bad_skip.payload_len = 8u; // total 16 != tail(256)
    bad_skip.frame_flags = kFrameFlagSkipWrap;
    std::memcpy(raw + kIpcHeaderBytes, &bad_skip, sizeof(bad_skip));
    check(ring.try_peek().error() == Error::internal, "bad skip length != tail -> internal");

    // 7. Corrupted magic on attach -> Error::internal
    hdr->magic = 0xDEADBEEFULL;
    check(ShmRing::attach(raw, sizeof(raw)).error() == Error::internal, "bad magic attach -> internal");
}

void test_multithreaded_spsc_stress() noexcept {
    constexpr uint64_t kCap = 4096u;
    constexpr uint32_t kNumFrames = 40000u;

    auto reg_exp = ShmRegion::create_anonymous(static_cast<std::size_t>(ShmRing::required_bytes(kCap)));
    check(reg_exp.has_value(), "create_anonymous for SPSC stress");
    ShmRegion reg = std::move(*reg_exp);

    IpcConfig cfg{};
    cfg.data_capacity = kCap;
    cfg.enable_shared_futex = true;
    auto prod_exp = ShmRing::init(reg, cfg);
    check(prod_exp.has_value(), "init SPSC ring");
    ShmRing prod = std::move(*prod_exp);
    auto cons_exp = ShmRing::attach(reg);
    check(cons_exp.has_value(), "attach SPSC ring");
    ShmRing cons = std::move(*cons_exp);

    std::atomic<uint32_t> received{0u};
    std::thread consumer([&]() noexcept {
        uint32_t expected_seq = 0u;
        for (;;) {
            auto fv_exp = cons.try_peek();
            if (!fv_exp.has_value()) {
                if (fv_exp.error() == Error::engine_closing) {
                    break;
                }
                check(fv_exp.error() == Error::busy, "consumer peek unexpected error");
                (void)cons.wait_readable(5000000ULL); // 5ms
                continue;
            }
            ShmRing::FrameView fv = std::move(*fv_exp);
            check(fv.payload.size() >= sizeof(uint64_t), "frame >= 8B");
            uint64_t tag = 0u;
            std::memcpy(&tag, fv.payload.data(), sizeof(tag));
            const uint64_t expect_tag = splitmix64(static_cast<uint64_t>(expected_seq));
            check(tag == expect_tag, "SPSC payload tag mismatch");
            if (fv.payload.size() > sizeof(uint64_t)) {
                const auto expect_byte = static_cast<std::byte>(expected_seq & 0xFFu);
                check(fv.payload[fv.payload.size() - 1u] == expect_byte,
                      "SPSC tail byte mismatch");
            }
            cons.consume(fv);
            ++expected_seq;
        }
        received.store(expected_seq, std::memory_order_release);
    });

    for (uint32_t seq = 0u; seq < kNumFrames; ++seq) {
        const uint32_t len = static_cast<uint32_t>(sizeof(uint64_t) + ((seq * 37u) % 240u));
        for (;;) {
            auto r_exp = prod.try_reserve(len, 0u);
            if (r_exp.has_value()) {
                ShmRing::Reservation res = std::move(*r_exp);
                const uint64_t tag = splitmix64(static_cast<uint64_t>(seq));
                std::memcpy(res.payload.data(), &tag, sizeof(tag));
                if (len > sizeof(uint64_t)) {
                    std::memset(res.payload.data() + sizeof(tag),
                                static_cast<int>(seq & 0xFFu),
                                len - sizeof(tag));
                }
                prod.commit(res);
                break;
            }
            check(r_exp.error() == Error::busy, "producer reserve unexpected error");
            (void)prod.wait_writable(aligned_frame_total(len), 5000000ULL);
        }
    }
    prod.close_producer();
    consumer.join();

    check(received.load(std::memory_order_acquire) == kNumFrames,
          "SPSC consumer received all frames before EOF");
}

void test_wait_timeout_and_close_wakeup() noexcept {
    constexpr uint64_t kCap = 256u;
    auto reg_exp = ShmRegion::create_anonymous(static_cast<std::size_t>(ShmRing::required_bytes(kCap)));
    check(reg_exp.has_value(), "create_anonymous timeout test");
    ShmRegion reg = std::move(*reg_exp);

    IpcConfig cfg{};
    cfg.data_capacity = kCap;
    cfg.enable_shared_futex = true;
    auto prod = std::move(*ShmRing::init(reg, cfg));
    auto cons = std::move(*ShmRing::attach(reg));

    // Empty ring wait_readable must time out cleanly
    const Status t_st = cons.wait_readable(2000000ULL); // 2ms
    check(!t_st && t_st.error() == Error::timeout, "wait_readable timeout on empty ring");

    // close_consumer causes try_reserve to return Error::engine_closing
    cons.close_consumer();
    check(prod.try_reserve(16u).error() == Error::engine_closing,
          "try_reserve after close_consumer -> engine_closing");
}

} // namespace

int main() {
    test_wraparound_and_zero_alloc();
    test_corrupted_peer_defense();
    test_multithreaded_spsc_stress();
    test_wait_timeout_and_close_wakeup();
    std::printf("PASS: test_ipc_shm_ring (wraparound, zero-alloc, untrusted-peer, 40k SPSC stress, futex)\n");
    return 0;
}
