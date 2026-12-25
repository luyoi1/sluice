#include <sluice/ipc.hpp>
#include <sluice/sluice_c.h>

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <thread>
#include <vector>

namespace {

using namespace sluice::ipc;
using namespace sluice::cxx;

void check(bool cond, const char* msg) noexcept {
    if (!cond) {
        std::fprintf(stderr, "ipc_ring_bench FAILED: %s\n", msg);
        std::abort();
    }
}

void bench_throughput(uint32_t payload_bytes, uint32_t num_frames) noexcept {
    constexpr uint64_t kCap = 1ULL << 20; // 1 MiB ring
    auto reg = std::move(*ShmRegion::create_anonymous(
        static_cast<std::size_t>(ShmRing::required_bytes(kCap))));
    IpcConfig cfg{};
    cfg.data_capacity = kCap;
    cfg.enable_shared_futex = true;
    auto prod = std::move(*ShmRing::init(reg, cfg));
    auto cons = std::move(*ShmRing::attach(reg));

    std::atomic<bool> ready{false};
    std::atomic<uint64_t> sink{0u};

    std::thread consumer([&]() noexcept {
        ready.store(true, std::memory_order_release);
        uint64_t acc = 0u;
        uint32_t got = 0u;
        while (got < num_frames) {
            auto fv = cons.try_peek();
            if (!fv.has_value()) {
                std::this_thread::yield();
                continue;
            }
            if (fv->payload.size() >= sizeof(uint64_t)) {
                uint64_t v = 0u;
                std::memcpy(&v, fv->payload.data(), sizeof(v));
                acc ^= v;
            }
            cons.consume(*fv);
            ++got;
        }
        sink.store(acc, std::memory_order_release);
    });

    while (!ready.load(std::memory_order_acquire)) {
        std::this_thread::yield();
    }

    const uint64_t t0 = slc_monotonic_now_ns();
    for (uint32_t i = 0u; i < num_frames; ++i) {
        for (;;) {
            auto r = prod.try_reserve(payload_bytes);
            if (r.has_value()) {
                const uint64_t v = static_cast<uint64_t>(i);
                if (payload_bytes >= sizeof(v)) {
                    std::memcpy(r->payload.data(), &v, sizeof(v));
                }
                prod.commit(*r);
                break;
            }
            std::this_thread::yield();
        }
    }
    consumer.join();
    const uint64_t t1 = slc_monotonic_now_ns();
    const double secs = static_cast<double>(t1 - t0) / 1e9;
    const double mops = static_cast<double>(num_frames) / secs / 1e6;
    const double gbps = (static_cast<double>(num_frames) * static_cast<double>(payload_bytes)) /
                        secs / (1024.0 * 1024.0 * 1024.0);
    std::printf("  [throughput] payload=%6u B | frames=%7u | %7.3f Mops/s | %6.2f GiB/s (sink=%llx)\n",
                payload_bytes, num_frames, mops, gbps,
                static_cast<unsigned long long>(sink.load(std::memory_order_relaxed) & 0xFFFFu));
}

void bench_pingpong_rtt(uint32_t payload_bytes, uint32_t iters) noexcept {
    constexpr uint64_t kCap = 262144u; // 256 KiB
    const std::size_t reg_bytes = static_cast<std::size_t>(ShmRing::required_bytes(kCap));
    auto reg_ab = std::move(*ShmRegion::create_anonymous(reg_bytes));
    auto reg_ba = std::move(*ShmRegion::create_anonymous(reg_bytes));

    IpcConfig cfg{};
    cfg.data_capacity = kCap;
    cfg.enable_shared_futex = true;
    auto ab_prod = std::move(*ShmRing::init(reg_ab, cfg));
    auto ab_cons = std::move(*ShmRing::attach(reg_ab));
    auto ba_prod = std::move(*ShmRing::init(reg_ba, cfg));
    auto ba_cons = std::move(*ShmRing::attach(reg_ba));

    std::atomic<bool> ready{false};
    std::thread pong([&]() noexcept {
        ready.store(true, std::memory_order_release);
        for (uint32_t i = 0u; i < iters; ++i) {
            for (;;) {
                auto fv = ab_cons.try_peek();
                if (fv.has_value()) {
                    ab_cons.consume(*fv);
                    break;
                }
            }
            for (;;) {
                auto r = ba_prod.try_reserve(payload_bytes);
                if (r.has_value()) {
                    ba_prod.commit(*r);
                    break;
                }
            }
        }
    });

    while (!ready.load(std::memory_order_acquire)) {
        std::this_thread::yield();
    }

    std::vector<uint64_t> rtts(iters);
    for (uint32_t i = 0u; i < iters; ++i) {
        const uint64_t t0 = slc_monotonic_now_ns();
        auto r = ab_prod.try_reserve(payload_bytes);
        check(r.has_value(), "ping reserve");
        ab_prod.commit(*r);
        for (;;) {
            auto fv = ba_cons.try_peek();
            if (fv.has_value()) {
                ba_cons.consume(*fv);
                break;
            }
        }
        const uint64_t t1 = slc_monotonic_now_ns();
        rtts[i] = t1 - t0;
    }
    pong.join();

    std::sort(rtts.begin(), rtts.end());
    const uint64_t p50 = rtts[iters / 2u];
    const uint64_t p99 = rtts[(iters * 99u) / 100u];
    std::printf("  [ping-pong ] payload=%6u B | iters=%7u | RTT P50=%5llu ns | RTT P99=%6llu ns\n",
                payload_bytes, iters,
                static_cast<unsigned long long>(p50),
                static_cast<unsigned long long>(p99));
}

} // namespace

int main() {
    std::printf("===========================================================================\n");
    std::printf(" Sluice::ipc ShmRing Zero-Copy SPSC Micro-Benchmark\n");
    std::printf("===========================================================================\n");
    bench_throughput(64u, 2000000u);
    bench_throughput(4096u, 500000u);
    bench_throughput(65536u, 100000u);
    bench_pingpong_rtt(64u, 100000u);
    bench_pingpong_rtt(4096u, 50000u);
    std::printf("===========================================================================\n");
    std::fflush(stdout);
    return 0;
}
