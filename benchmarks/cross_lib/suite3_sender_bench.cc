// Suite 3 Cross-Library Benchmark:
//   C++26 Sender Scheduling Overhead & Single-TU Compile Time / Binary Size
//   Controlled by -DSUITE3_MODE=0|1|2:
//     0 = Sluice <sluice/execution.hpp> (SLUICE_EXEC_STD_INTEROP=0, -fno-exceptions -fno-rtti)
//     1 = Sluice <sluice/execution.hpp> (SLUICE_EXEC_STD_INTEROP=1, NVIDIA/stdexec interop)
//     2 = NVIDIA/stdexec native (exec::static_thread_pool)

#ifndef SUITE3_MODE
#  define SUITE3_MODE 0
#endif

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>

#if SUITE3_MODE == 0 || SUITE3_MODE == 1
#  include <sluice/execution.hpp>
#elif SUITE3_MODE == 2
#  include <stdexec/execution.hpp>
#  include <exec/static_thread_pool.hpp>
#else
#  error "Unknown SUITE3_MODE"
#endif

namespace {

using Clock = std::chrono::steady_clock;

inline uint64_t now_ns() noexcept {
    return static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(
            Clock::now().time_since_epoch())
            .count());
}

inline uint64_t light_work_200ns(uint64_t seed) noexcept {
    uint64_t x = seed | 1ULL;
    for (int i = 0; i < 48; ++i) {
        x ^= x << 13u;
        x ^= x >> 7u;
        x ^= x << 17u;
    }
    return x;
}

struct SenderBenchOut {
    const char* mode_name = "";
    uint32_t threads = 4u;
    int iters = 0;
    double empty_ops_per_s = 0.0;
    double empty_ns_per_op = 0.0;
    double light_ops_per_s = 0.0;
    double light_ns_per_op = 0.0;
    bool ok = false;
};

#if SUITE3_MODE == 0
SenderBenchOut run_bench(uint32_t threads, int iters) {
    SenderBenchOut out{};
    out.mode_name = "sluice_exec_mode0";
    out.threads = threads;
    out.iters = iters;

    sluice::cxx::EngineConfig opts{};
    opts.compute_threads = threads;
    auto eng_exp = sluice::cxx::Engine::create(opts);
    if (!eng_exp.has_value()) return out;
    sluice::cxx::Engine eng = std::move(*eng_exp);

    namespace ex = sluice::execution;
    volatile uint64_t sink = 0u;

    // Warmup
    for (int i = 0; i < 32; ++i) {
        auto r = ex::sync_wait(ex::as_expected(ex::schedule(eng)));
        if (!r.has_value() || !r->has_value()) return out;
    }

    const uint64_t t0 = now_ns();
    for (int i = 0; i < iters; ++i) {
        auto r = ex::sync_wait(ex::as_expected(ex::schedule(eng)));
        if (!r.has_value() || !r->has_value()) return out;
    }
    const uint64_t t1 = now_ns();

    const uint64_t t2 = now_ns();
    for (int i = 0; i < iters; ++i) {
        auto s = ex::schedule(eng) | ex::then([i]() noexcept { return light_work_200ns(static_cast<uint64_t>(i)); });
        auto r = ex::sync_wait(ex::as_expected(std::move(s)));
        if (!r.has_value() || !r->has_value()) return out;
        sink = sink ^ **r;
    }
    const uint64_t t3 = now_ns();
    (void)sink;

    const double dt_empty = static_cast<double>(t1 - t0);
    const double dt_light = static_cast<double>(t3 - t2);
    out.empty_ns_per_op = dt_empty / static_cast<double>(iters);
    out.empty_ops_per_s = (dt_empty > 0.0) ? (static_cast<double>(iters) * 1e9 / dt_empty) : 0.0;
    out.light_ns_per_op = dt_light / static_cast<double>(iters);
    out.light_ops_per_s = (dt_light > 0.0) ? (static_cast<double>(iters) * 1e9 / dt_light) : 0.0;
    out.ok = true;
    return out;
}
#elif SUITE3_MODE == 1
SenderBenchOut run_bench(uint32_t threads, int iters) {
    SenderBenchOut out{};
    out.mode_name = "sluice_exec_mode1_stdexec";
    out.threads = threads;
    out.iters = iters;

    sluice::cxx::EngineConfig opts{};
    opts.compute_threads = threads;
    auto eng_exp = sluice::cxx::Engine::create(opts);
    if (!eng_exp.has_value()) return out;
    sluice::cxx::Engine eng = std::move(*eng_exp);

    namespace ex = sluice::execution;
    volatile uint64_t sink = 0u;

    for (int i = 0; i < 32; ++i) {
        auto r = stdexec::sync_wait(ex::as_expected(ex::schedule(eng)));
        if (!r.has_value() || !std::get<0>(*r).has_value()) return out;
    }

    const uint64_t t0 = now_ns();
    for (int i = 0; i < iters; ++i) {
        auto r = stdexec::sync_wait(ex::as_expected(ex::schedule(eng)));
        if (!r.has_value() || !std::get<0>(*r).has_value()) return out;
    }
    const uint64_t t1 = now_ns();

    const uint64_t t2 = now_ns();
    for (int i = 0; i < iters; ++i) {
        auto s = ex::as_expected(ex::schedule(eng))
               | stdexec::then([i](sluice::cxx::Status st) noexcept -> uint64_t {
                     return st.has_value() ? light_work_200ns(static_cast<uint64_t>(i)) : 0ULL;
                 });
        auto r = stdexec::sync_wait(std::move(s));
        if (!r.has_value()) return out;
        sink = sink ^ std::get<0>(*r);
    }
    const uint64_t t3 = now_ns();
    (void)sink;

    const double dt_empty = static_cast<double>(t1 - t0);
    const double dt_light = static_cast<double>(t3 - t2);
    out.empty_ns_per_op = dt_empty / static_cast<double>(iters);
    out.empty_ops_per_s = (dt_empty > 0.0) ? (static_cast<double>(iters) * 1e9 / dt_empty) : 0.0;
    out.light_ns_per_op = dt_light / static_cast<double>(iters);
    out.light_ops_per_s = (dt_light > 0.0) ? (static_cast<double>(iters) * 1e9 / dt_light) : 0.0;
    out.ok = true;
    return out;
}
#elif SUITE3_MODE == 2
SenderBenchOut run_bench(uint32_t threads, int iters) {
    SenderBenchOut out{};
    out.mode_name = "stdexec_static_thread_pool";
    out.threads = threads;
    out.iters = iters;

    exec::static_thread_pool pool(threads);
    auto sched = pool.get_scheduler();
    volatile uint64_t sink = 0u;

    for (int i = 0; i < 32; ++i) {
        auto r = stdexec::sync_wait(stdexec::schedule(sched));
        if (!r.has_value()) return out;
    }

    const uint64_t t0 = now_ns();
    for (int i = 0; i < iters; ++i) {
        auto r = stdexec::sync_wait(stdexec::schedule(sched));
        if (!r.has_value()) return out;
    }
    const uint64_t t1 = now_ns();

    const uint64_t t2 = now_ns();
    for (int i = 0; i < iters; ++i) {
        auto s = stdexec::schedule(sched)
               | stdexec::then([i]() noexcept { return light_work_200ns(static_cast<uint64_t>(i)); });
        auto r = stdexec::sync_wait(std::move(s));
        if (!r.has_value()) return out;
        sink = sink ^ std::get<0>(*r);
    }
    const uint64_t t3 = now_ns();
    (void)sink;

    const double dt_empty = static_cast<double>(t1 - t0);
    const double dt_light = static_cast<double>(t3 - t2);
    out.empty_ns_per_op = dt_empty / static_cast<double>(iters);
    out.empty_ops_per_s = (dt_empty > 0.0) ? (static_cast<double>(iters) * 1e9 / dt_empty) : 0.0;
    out.light_ns_per_op = dt_light / static_cast<double>(iters);
    out.light_ops_per_s = (dt_light > 0.0) ? (static_cast<double>(iters) * 1e9 / dt_light) : 0.0;
    out.ok = true;
    return out;
}
#endif

} // namespace

int main(int argc, char** argv) {
    uint32_t threads = 4u;
    int iters = 5000;
    for (int i = 1; i < argc; ++i) {
        if (std::strcmp(argv[i], "--smoke") == 0) {
            iters = 200;
        } else if (std::strcmp(argv[i], "--iters") == 0 && i + 1 < argc) {
            iters = std::max(10, std::atoi(argv[++i]));
        } else if (std::strcmp(argv[i], "--threads") == 0 && i + 1 < argc) {
            threads = static_cast<uint32_t>(std::max(1, std::atoi(argv[++i])));
        }
    }

    const SenderBenchOut r = run_bench(threads, iters);
    std::printf(
        "{\"mode\":\"%s\",\"threads\":%u,\"iters\":%d,"
        "\"empty_ops_per_s\":%.2f,\"empty_ns_per_op\":%.2f,"
        "\"light_ops_per_s\":%.2f,\"light_ns_per_op\":%.2f,\"ok\":%s}\n",
        r.mode_name, r.threads, r.iters,
        r.empty_ops_per_s, r.empty_ns_per_op,
        r.light_ops_per_s, r.light_ns_per_op,
        r.ok ? "true" : "false");
    return r.ok ? 0 : 1;
}
