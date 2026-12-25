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

// RB-1 regression: tight commit() -> close_producer() shutdown race must never drop final frame
void test_commit_close_eof_race() noexcept {
    constexpr uint64_t kCap = 256u;
    constexpr uint32_t kIters = 20000u;
    alignas(64) std::byte raw[kIpcHeaderBytes + kCap]{};

    IpcConfig cfg{};
    cfg.data_capacity = kCap;
    cfg.enable_shared_futex = false; // Spin-tight to maximize preemption window between loads

    for (uint32_t iter = 0u; iter < kIters; ++iter) {
        auto prod_exp = ShmRing::init(raw, sizeof(raw), cfg);
        check(prod_exp.has_value(), "eof race init");
        ShmRing prod = std::move(*prod_exp);
        auto cons_exp = ShmRing::attach(raw, sizeof(raw));
        check(cons_exp.has_value(), "eof race attach");
        ShmRing cons = std::move(*cons_exp);

        std::atomic<bool> go{false};
        std::atomic<uint32_t> got_frames{0u};
        std::atomic<uint64_t> got_val{0u};

        std::thread consumer([&]() noexcept {
            go.store(true, std::memory_order_release);
            uint32_t count = 0u;
            for (;;) {
                auto fv = cons.try_peek();
                if (fv.has_value()) {
                    check(fv->payload.size() == sizeof(uint64_t), "eof race payload size");
                    uint64_t v = 0u;
                    std::memcpy(&v, fv->payload.data(), sizeof(v));
                    got_val.store(v, std::memory_order_relaxed);
                    cons.consume(*fv);
                    ++count;
                    continue;
                }
                if (fv.error() == Error::engine_closing) {
                    break;
                }
                check(fv.error() == Error::busy, "eof race unexpected error");
            }
            got_frames.store(count, std::memory_order_release);
        });

        while (!go.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
        const uint64_t magic_val = 0xABCD000000000000ULL | static_cast<uint64_t>(iter);
        auto r = prod.try_reserve(sizeof(uint64_t), 0u);
        check(r.has_value(), "eof race try_reserve");
        std::memcpy(r->payload.data(), &magic_val, sizeof(magic_val));
        prod.commit(*r);
        prod.close_producer();

        consumer.join();
        check(got_frames.load(std::memory_order_acquire) == 1u,
              "RB-1 regression: final committed frame must NEVER be dropped on commit+close race");
        check(got_val.load(std::memory_order_relaxed) == magic_val,
              "RB-1 regression: final frame payload mismatch");
    }
}

// RB-2 + NB-2 + NB-3 regression: futex Dekker wake handoff, wraparound wait_writable, UINT64_MAX wrap guard
void test_futex_dekker_and_wrap_guards() noexcept {
    constexpr uint64_t kCap = 256u;
    alignas(64) std::byte raw[kIpcHeaderBytes + kCap]{};

    IpcConfig cfg{};
    cfg.data_capacity = kCap;
    cfg.enable_shared_futex = true;
    auto prod = std::move(*ShmRing::init(raw, sizeof(raw), cfg));
    auto cons = std::move(*ShmRing::attach(raw, sizeof(raw)));

    // NB-2: wait_writable must account for skip_bytes when min_free_bytes > tail
    // Advance ring so offset = 200 (tail = 56), with 120B unread in [80, 200) => free_bytes = 136.
    // Requesting min_free_bytes = 96 (> tail=56) requires tail + 96 = 152 > 136 -> must timeout!
    {
        auto* hdr = reinterpret_cast<ShmRingHeader*>(raw);
        hdr->read_pos.store(80u, std::memory_order_release);
        hdr->write_pos.store(200u, std::memory_order_release);
        const Status ww_st = prod.wait_writable(96u, 1000000ULL); // 1ms
        check(!ww_st && ww_st.error() == Error::timeout,
              "NB-2: wait_writable must require tail + min_free_bytes when wrapping");
        // NB-3: UINT64_MAX near-wrap corrupted peer defense
        hdr->read_pos.store(UINT64_MAX - 7u, std::memory_order_release);
        hdr->write_pos.store(UINT64_MAX - 7u, std::memory_order_release);
        check(prod.try_reserve(16u).error() == Error::internal,
              "NB-3: try_reserve must reject corrupted w near UINT64_MAX");
    }

    // Re-init for clean RB-2 Dekker futex handoff test (1000 ping-pong wakes)
    prod = std::move(*ShmRing::init(raw, sizeof(raw), cfg));
    cons = std::move(*ShmRing::attach(raw, sizeof(raw)));
    constexpr uint32_t kHandoffs = 1000u;

    std::atomic<uint32_t> wake_timeouts{0u};
    std::thread consumer([&]() noexcept {
        for (uint32_t i = 0u; i < kHandoffs; ++i) {
            const Status ws = cons.wait_readable(500000000ULL); // 500ms generous bound
            if (!ws) {
                wake_timeouts.fetch_add(1u, std::memory_order_relaxed);
                return;
            }
            auto fv = cons.try_peek();
            check(fv.has_value(), "RB-2 consumer peek after wait_readable");
            uint32_t v = 0u;
            std::memcpy(&v, fv->payload.data(), sizeof(v));
            check(v == i, "RB-2 handoff seq mismatch");
            cons.consume(*fv);
        }
    });

    for (uint32_t i = 0u; i < kHandoffs; ++i) {
        const Status ws = prod.wait_writable(aligned_frame_total(sizeof(uint32_t)), 500000000ULL);
        check(ws.has_value(), "RB-2 producer wait_writable");
        auto r = prod.try_reserve(sizeof(uint32_t), 0u);
        check(r.has_value(), "RB-2 producer try_reserve");
        std::memcpy(r->payload.data(), &i, sizeof(i));
        prod.commit(*r);
    }
    consumer.join();
    check(wake_timeouts.load(std::memory_order_acquire) == 0u,
          "RB-2 regression: 0 lost futex wakeups across 1000 handoffs");
}

} // namespace

int main() {
    test_wraparound_and_zero_alloc();
    test_corrupted_peer_defense();
    test_multithreaded_spsc_stress();
    test_wait_timeout_and_close_wakeup();
    test_commit_close_eof_race();
    test_futex_dekker_and_wrap_guards();
    std::printf("PASS: test_ipc_shm_ring (wraparound, zero-alloc, untrusted-peer, 40k SPSC, 20k EOF race, futex Dekker)\n");
    return 0;
}
