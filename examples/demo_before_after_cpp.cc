// Offline Before/After C++17 (-fno-exceptions -fno-rtti) demo (<= 120 lines):
// Mixed Slow (64 KiB) + Fast (64 B) workload without vs. with Sluice ByteGate + Priority.
#include <sluice/cxx.hpp>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <thread>

namespace {
using namespace sluice::cxx;
constexpr int64_t kBudget = 256 * 1024, kFastRes = 64 * 1024;
constexpr int64_t kSlowB = 64 * 1024, kFastB = 64;
constexpr int kSlowN = 24, kFastN = 24;

void track_peak(std::atomic<int64_t>& cur, std::atomic<int64_t>& peak, int64_t d) noexcept {
    const int64_t now = cur.fetch_add(d, std::memory_order_relaxed) + d;
    int64_t prev = peak.load(std::memory_order_relaxed);
    while (now > prev && !peak.compare_exchange_weak(prev, now, std::memory_order_relaxed)) {}
}

struct TaskCtx {
    std::atomic<int64_t>* cur = nullptr;
    std::atomic<int>* rem = nullptr;
    int64_t bytes = 0;
    int work_ms = 0;
    uint64_t submit_ns = 0;
    int64_t* lat_us = nullptr;
    Lease lease{};
};

void run_task(uint32_t, void*, void* raw) noexcept {
    auto* c = static_cast<TaskCtx*>(raw);
    if (c->work_ms > 0) std::this_thread::sleep_for(std::chrono::milliseconds(c->work_ms));
    if (c->lat_us) *c->lat_us = static_cast<int64_t>((slc_monotonic_now_ns() - c->submit_ns) / 1000u);
    c->cur->fetch_sub(c->bytes, std::memory_order_relaxed);
    (void)c->lease.reset();
    c->rem->fetch_sub(1, std::memory_order_release);
}

struct Result { int64_t peak = 0, fast_p99_us = 0; bool ok = false; };

Result run_workload(bool use_sluice) noexcept {
    Result res{};
    EngineConfig ecfg{}; ecfg.compute_threads = 4u;
    auto eng = Engine::create(ecfg);
    if (!eng) return res;
    ByteGate gate{};
    if (use_sluice) {
        GateConfig gcfg{}; gcfg.total_bytes = kBudget; gcfg.fast_reserve_bytes = kFastRes;
        auto g = ByteGate::create_ex(*eng, gcfg);
        if (!g) return res;
        gate = std::move(*g);
    }
    std::atomic<int64_t> cur{0}, peak{0};
    std::atomic<int> rem{kSlowN + kFastN};
    TaskCtx slow_ctx[kSlowN]{}, fast_ctx[kFastN]{};
    int64_t fast_lat[kFastN]{};

    std::thread slow_feeder([&]() noexcept {
        for (int i = 0; i < kSlowN; ++i) {
            if (use_sluice) {
                auto l = gate.acquire_sync(LaneClass::slow, kSlowB);
                if (!l) return;
                slow_ctx[i].lease = std::move(*l);
            }
            track_peak(cur, peak, kSlowB);
            slow_ctx[i].cur = &cur; slow_ctx[i].rem = &rem;
            slow_ctx[i].bytes = kSlowB; slow_ctx[i].work_ms = 12;
            (void)eng->post_raw(Priority::p2_ingress, LaneClass::slow, run_task, &slow_ctx[i]);
        }
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(4));

    const Priority fp = use_sluice ? Priority::p1_compute : Priority::p2_ingress;
    const LaneClass fc = use_sluice ? LaneClass::fast : LaneClass::slow;
    for (int i = 0; i < kFastN; ++i) {
        fast_ctx[i].submit_ns = slc_monotonic_now_ns();
        if (use_sluice) {
            auto l = gate.acquire_sync(LaneClass::fast, kFastB);
            if (!l) { slow_feeder.join(); return res; }
            fast_ctx[i].lease = std::move(*l);
        }
        track_peak(cur, peak, kFastB);
        fast_ctx[i].cur = &cur; fast_ctx[i].rem = &rem;
        fast_ctx[i].bytes = kFastB; fast_ctx[i].lat_us = &fast_lat[i];
        (void)eng->post_raw(fp, fc, run_task, &fast_ctx[i]);
    }
    slow_feeder.join();
    while (rem.load(std::memory_order_acquire) > 0) std::this_thread::sleep_for(std::chrono::milliseconds(1));
    if ((use_sluice && !gate.close()) || !eng->close()) return res;

    std::sort(fast_lat, fast_lat + kFastN);
    res.peak = peak.load(std::memory_order_relaxed);
    res.fast_p99_us = fast_lat[kFastN - 1];
    res.ok = true;
    return res;
}
}  // namespace

int main() {
    const Result before = run_workload(false);
    const Result after = run_workload(true);
    std::printf("%-8s | %10s | %13s\n", "Mode", "Peak Bytes", "Fast P99 (us)");
    std::printf("%-8s | %10lld | %13lld\n", "Before",
                static_cast<long long>(before.peak), static_cast<long long>(before.fast_p99_us));
    std::printf("%-8s | %10lld | %13lld\n", "After",
                static_cast<long long>(after.peak), static_cast<long long>(after.fast_p99_us));
    if (!before.ok || !after.ok || after.peak > kBudget ||
        after.peak >= before.peak || after.fast_p99_us >= before.fast_p99_us) {
        std::fprintf(stderr, "Assertion failed in demo_before_after_cpp\n");
        return 1;
    }
    return 0;
}
