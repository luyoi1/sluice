// Unit, state-machine, property & zero-alloc verification for CodelShedder (Sluice::control).

#include <sluice/control.hpp>
#include <sluice/control/codel.hpp>

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <limits>
#include <new>
#include <utility>

#define CHECK(cond)                                                               \
    do {                                                                          \
        if (!(cond)) {                                                            \
            std::fprintf(stderr, "CHECK FAILED %s:%d: %s\n",                      \
                         __FILE__, __LINE__, #cond);                              \
            std::abort();                                                         \
        }                                                                         \
    } while (0)

#if !defined(__SANITIZE_ADDRESS__) && !defined(__SANITIZE_THREAD__)
#  if defined(__has_feature)
#    if !__has_feature(address_sanitizer) && !__has_feature(thread_sanitizer)
#      define SLUICE_TEST_COUNT_NEW 1
#    endif
#  else
#    define SLUICE_TEST_COUNT_NEW 1
#  endif
#endif

#if defined(SLUICE_TEST_COUNT_NEW)
namespace {

std::atomic<uint64_t> g_alloc_count{0u};
std::atomic<uint8_t>  g_track_alloc{0u};

inline void* aligned_alloc_raw(std::size_t align, std::size_t sz) noexcept {
    const std::size_t actual_sz = sz ? sz : 1u;
#if defined(_WIN32)
    return _aligned_malloc(actual_sz, align);
#else
    void* p = nullptr;
    const std::size_t eff_align = (align < sizeof(void*)) ? sizeof(void*) : align;
    if (posix_memalign(&p, eff_align, actual_sz) != 0) {
        return nullptr;
    }
    return p;
#endif
}

inline void aligned_free_raw(void* p) noexcept {
#if defined(_WIN32)
    _aligned_free(p);
#else
    std::free(p);
#endif
}

} // namespace

void* operator new(std::size_t sz) {
    if (g_track_alloc.load(std::memory_order_relaxed) != 0u) {
        g_alloc_count.fetch_add(1u, std::memory_order_relaxed);
    }
    void* p = std::malloc(sz ? sz : 1u);
    if (!p) {
        std::abort();
    }
    return p;
}

void operator delete(void* p) noexcept { std::free(p); }
void operator delete(void* p, std::size_t) noexcept { std::free(p); }

#if defined(__cpp_aligned_new) && (__cpp_aligned_new >= 201606L)
void* operator new(std::size_t sz, std::align_val_t align) {
    if (g_track_alloc.load(std::memory_order_relaxed) != 0u) {
        g_alloc_count.fetch_add(1u, std::memory_order_relaxed);
    }
    void* p = aligned_alloc_raw(static_cast<std::size_t>(align), sz);
    if (!p) {
        std::abort();
    }
    return p;
}

void* operator new(std::size_t sz, std::align_val_t align, const std::nothrow_t&) noexcept {
    if (g_track_alloc.load(std::memory_order_relaxed) != 0u) {
        g_alloc_count.fetch_add(1u, std::memory_order_relaxed);
    }
    return aligned_alloc_raw(static_cast<std::size_t>(align), sz);
}

void operator delete(void* p, std::align_val_t) noexcept { aligned_free_raw(p); }
void operator delete(void* p, std::size_t, std::align_val_t) noexcept { aligned_free_raw(p); }
void operator delete(void* p, std::align_val_t, const std::nothrow_t&) noexcept {
    aligned_free_raw(p);
}
#endif
#endif

namespace {

struct AllocScope {
    AllocScope() noexcept {
#if defined(SLUICE_TEST_COUNT_NEW)
        g_alloc_count.store(0u, std::memory_order_relaxed);
        g_track_alloc.store(1u, std::memory_order_release);
#endif
    }
    ~AllocScope() noexcept {
#if defined(SLUICE_TEST_COUNT_NEW)
        g_track_alloc.store(0u, std::memory_order_release);
#endif
    }
    [[nodiscard]] uint64_t count() const noexcept {
#if defined(SLUICE_TEST_COUNT_NEW)
        return g_alloc_count.load(std::memory_order_acquire);
#else
        return 0u;
#endif
    }
};

using sluice::control::CodelConfig;
using sluice::control::CodelDecision;
using sluice::control::CodelShedder;
using sluice::control::CodelStats;
using sluice::control::ShedAction;
using sluice::control::detail::isqrt_u64;
using sluice::cxx::Error;

void test_isqrt_exactness() noexcept {
    // Small range [0, 10000]: exact floor(sqrt(n)) verification.
    for (uint64_t n = 0u; n <= 10000u; ++n) {
        const uint64_t r = isqrt_u64(n);
        CHECK(r * r <= n);
        CHECK((r + 1u) * (r + 1u) > n);
    }

    // Powers of 2 and boundary values up to UINT64_MAX.
    const uint64_t umax = (std::numeric_limits<uint64_t>::max)();
    CHECK(isqrt_u64(0u) == 0u);
    CHECK(isqrt_u64(1u) == 1u);
    CHECK(isqrt_u64(uint64_t{1u} << 32u) == (uint64_t{1u} << 16u));
    CHECK(isqrt_u64(uint64_t{4u} << 32u) == (uint64_t{2u} << 16u));
    CHECK(isqrt_u64(uint64_t{9u} << 32u) == (uint64_t{3u} << 16u));
    CHECK(isqrt_u64(uint64_t{1u} << 62u) == (uint64_t{1u} << 31u));
    CHECK(isqrt_u64(umax) == 4294967295ULL);
    CHECK(isqrt_u64(umax - 1u) == 4294967295ULL);

    // Check Q16.16 sqrt(2) accuracy: floor(sqrt(2) * 65536) == 92681.
    CHECK(isqrt_u64(uint64_t{2u} << 32u) == 92681ULL);
}

void test_validation_and_uninit() noexcept {
    CHECK(!CodelShedder::validate(CodelConfig{0u, 100'000'000ULL, true}));
    CHECK(!CodelShedder::validate(CodelConfig{5'000'000ULL, 0u, true}));
    CHECK(!CodelShedder::validate(CodelConfig{200'000'000ULL, 100'000'000ULL, true}));
    CHECK(CodelShedder::validate(CodelConfig{5'000'000ULL, 5'000'000ULL, false}));
    CHECK(CodelShedder::validate(CodelConfig{}));

    auto bad = CodelShedder::create(CodelConfig{0u, 100u, true});
    CHECK(!bad.has_value());
    CHECK(bad.error() == Error::invalid_arg);

    CodelShedder uninit;
    CHECK(!uninit.valid());
    const CodelDecision d = uninit.on_dequeue(1'000'000'000ULL, 1'000'000'000ULL);
    CHECK(d.action == ShedAction::accept);
    CHECK(!d.dropping);
    CHECK(d.drop_count == 0u);
}

void test_rfc8289_fsm_and_adaptive_lifo() noexcept {
    AllocScope alloc;

    CodelConfig cfg{};
    cfg.target_ns = 5'000'000ULL;      // 5 ms
    cfg.interval_ns = 100'000'000ULL;  // 100 ms
    cfg.enable_adaptive_lifo = true;

    auto res = CodelShedder::create(cfg);
    CHECK(res.has_value());
    CodelShedder codel = std::move(*res);

    // 1. Healthy sojourn (< target): always accept, never dropping.
    uint64_t now = 1'000'000'000ULL;
    for (int i = 0; i < 50; ++i) {
        now += 5'000'000ULL;
        const CodelDecision d = codel.on_dequeue(2'000'000ULL, now);
        CHECK(d.action == ShedAction::accept);
        CHECK(!d.dropping);
        CHECK(d.drop_count == 0u);
    }

    // 2. Transient spike above target for < interval (80 ms): prefer_lifo, no shed!
    const uint64_t spike_start = now + 10'000'000ULL;
    now = spike_start;
    for (int i = 0; i < 8; ++i) {
        const CodelDecision d = codel.on_dequeue(20'000'000ULL, now);
        CHECK(d.action == ShedAction::prefer_lifo);
        CHECK(!d.dropping);
        now += 10'000'000ULL;
    }
    // Brief dip below target resets first_above_time!
    {
        const CodelDecision d = codel.on_dequeue(1'000'000ULL, now);
        CHECK(d.action == ShedAction::accept);
        CHECK(!d.dropping);
    }

    // 3. Sustained standing queue >= target across full interval (100 ms) -> enter dropping!
    const uint64_t congest_start = now + 10'000'000ULL;
    now = congest_start;
    // At t = congest_start: first_above_time = congest_start + 100 ms.
    CHECK(codel.on_dequeue(15'000'000ULL, now).action == ShedAction::prefer_lifo);
    // At t = congest_start + 99.999 ms: still not shedding.
    CHECK(codel.on_dequeue(12'000'000ULL, congest_start + 99'999'999ULL).action == ShedAction::prefer_lifo);
    CHECK(!codel.is_dropping());

    // At t = congest_start + 100 ms: enter dropping, shed with drop_count == 1.
    const uint64_t t_drop1 = congest_start + 100'000'000ULL;
    const CodelDecision d1 = codel.on_dequeue(10'000'000ULL, t_drop1);
    CHECK(d1.action == ShedAction::shed);
    CHECK(d1.dropping);
    CHECK(d1.drop_count == 1u);
    CHECK(d1.min_sojourn_ns == 10'000'000ULL);

    // Next drop scheduled at t_drop1 + 100 ms / sqrt(1) = t_drop1 + 100 ms.
    CHECK(codel.on_dequeue(12'000'000ULL, t_drop1 + 50'000'000ULL).action == ShedAction::prefer_lifo);
    CHECK(codel.on_dequeue(12'000'000ULL, t_drop1 + 99'999'999ULL).action == ShedAction::prefer_lifo);

    // Second drop at t_drop2 = t_drop1 + 100 ms -> drop_count == 2.
    const uint64_t t_drop2 = t_drop1 + 100'000'000ULL;
    const CodelDecision d2 = codel.on_dequeue(12'000'000ULL, t_drop2);
    CHECK(d2.action == ShedAction::shed);
    CHECK(d2.dropping);
    CHECK(d2.drop_count == 2u);

    // Third drop interval is ~100 ms / sqrt(2) ~= 70.71 ms (strictly shorter than 100 ms!).
    CHECK(codel.on_dequeue(12'000'000ULL, t_drop2 + 70'000'000ULL).action == ShedAction::prefer_lifo);
    const uint64_t t_drop3 = t_drop2 + 71'000'000ULL;
    const CodelDecision d3 = codel.on_dequeue(12'000'000ULL, t_drop3);
    CHECK(d3.action == ShedAction::shed);
    CHECK(d3.drop_count == 3u);

    // Fourth drop interval is ~100 ms / sqrt(3) ~= 57.73 ms.
    CHECK(codel.on_dequeue(12'000'000ULL, t_drop3 + 57'000'000ULL).action == ShedAction::prefer_lifo);
    const uint64_t t_drop4 = t_drop3 + 58'000'000ULL;
    const CodelDecision d4 = codel.on_dequeue(12'000'000ULL, t_drop4);
    CHECK(d4.action == ShedAction::shed);
    CHECK(d4.drop_count == 4u);

    // 4. Recovery: sojourn drops below target -> exit dropping state cleanly.
    const uint64_t t_recover = t_drop4 + 10'000'000ULL;
    const CodelDecision dr = codel.on_dequeue(2'000'000ULL, t_recover);
    CHECK(dr.action == ShedAction::accept);
    CHECK(!dr.dropping);

    // 5. Recent re-entry (within 16 * interval): RFC 8289 resumes from delta = count - last_count = 4 - 1 = 3.
    const uint64_t t_reenter_start = t_recover + 20'000'000ULL;
    CHECK(codel.on_dequeue(15'000'000ULL, t_reenter_start).action == ShedAction::prefer_lifo);
    const CodelDecision d_re = codel.on_dequeue(15'000'000ULL, t_reenter_start + 100'000'000ULL);
    CHECK(d_re.action == ShedAction::shed);
    CHECK(d_re.dropping);
    CHECK(d_re.drop_count == 3u);

    // Exit dropping and wait > 16 * interval (2 s): fresh re-entry resets drop_count to 1.
    const uint64_t t_exit2 = t_reenter_start + 110'000'000ULL;
    CHECK(codel.on_dequeue(1'000'000ULL, t_exit2).action == ShedAction::accept);
    const uint64_t t_far = t_exit2 + 2'000'000'000ULL;
    CHECK(codel.on_dequeue(15'000'000ULL, t_far).action == ShedAction::prefer_lifo);
    const CodelDecision d_fresh = codel.on_dequeue(15'000'000ULL, t_far + 100'000'000ULL);
    CHECK(d_fresh.action == ShedAction::shed);
    CHECK(d_fresh.drop_count == 1u);

    const CodelStats st = codel.stats();
    CHECK(st.dropping);
    CHECK(st.drop_state_entries == 3u);
    CHECK(st.drop_state_exits == 2u);
    CHECK(st.total_dequeued == st.total_accepted + st.total_shed + st.total_prefer_lifo);
    CHECK(st.total_shed == 6u);

    // Reset clears all counters and state.
    codel.reset();
    const CodelStats st0 = codel.stats();
    CHECK(!st0.dropping);
    CHECK(st0.total_dequeued == 0u);
    CHECK(st0.drop_count == 0u);

    CHECK(alloc.count() == 0u);
}

void test_lifo_disabled_and_clock_edges() noexcept {
    AllocScope alloc;

    CodelConfig cfg{};
    cfg.target_ns = 1'000'000ULL;
    cfg.interval_ns = 10'000'000ULL;
    cfg.enable_adaptive_lifo = false;

    auto res = CodelShedder::create(cfg);
    CHECK(res.has_value());
    CodelShedder codel = std::move(*res);

    // With enable_adaptive_lifo == false, prefer_lifo must NEVER be returned.
    CHECK(codel.on_dequeue(5'000'000ULL, 0u).action == ShedAction::accept);
    CHECK(codel.on_dequeue(5'000'000ULL, 5'000'000ULL).action == ShedAction::accept);
    CHECK(codel.on_dequeue(5'000'000ULL, 10'000'000ULL).action == ShedAction::shed);
    CHECK(codel.on_dequeue(5'000'000ULL, 12'000'000ULL).action == ShedAction::accept);
    CHECK(codel.stats().total_prefer_lifo == 0u);

    // Backward clock jitter must not underflow or prematurely trigger drops.
    const CodelDecision back = codel.on_dequeue(5'000'000ULL, 1'000'000ULL);
    CHECK(back.action == ShedAction::accept);
    CHECK(back.dropping);

    // Timestamp near UINT64_MAX must saturate safely without wraparound.
    const uint64_t umax = (std::numeric_limits<uint64_t>::max)();
    const CodelDecision near_max = codel.on_dequeue(5'000'000ULL, umax - 5u);
    CHECK(near_max.action == ShedAction::shed);
    CHECK(near_max.dropping);
    const CodelDecision at_max = codel.on_dequeue(5'000'000ULL, umax);
    CHECK(at_max.action == ShedAction::shed || at_max.action == ShedAction::accept);

    CHECK(alloc.count() == 0u);
}

void test_property_fuzz_invariants() noexcept {
    AllocScope alloc;

    auto res = CodelShedder::create(CodelConfig{5'000'000ULL, 50'000'000ULL, true});
    CHECK(res.has_value());
    CodelShedder codel = std::move(*res);

    uint64_t rng = 0xC0DE1B00ULL;
    auto next_u64 = [&rng]() noexcept -> uint64_t {
        uint64_t z = (rng += 0x9E3779B97F4A7C15ULL);
        z = (z ^ (z >> 30u)) * 0xBF58476D1CE4E5B9ULL;
        z = (z ^ (z >> 27u)) * 0x94D049BB133111EBULL;
        return z ^ (z >> 31u);
    };

    uint64_t now = 1'000'000ULL;
    for (int i = 0; i < 20000; ++i) {
        const uint64_t r = next_u64();
        // Occasionally inject backward clock jitter.
        const uint64_t sample_now = ((r & 31u) == 0u) ? (now - (r % 500'000ULL)) : now;
        const uint64_t sojourn = ((r >> 8u) % 4u == 0u)
                                     ? ((r >> 16u) % 4'000'000ULL)
                                     : (6'000'000ULL + ((r >> 16u) % 30'000'000ULL));
        const CodelDecision d = codel.on_dequeue(sojourn, sample_now);
        if (sojourn < 5'000'000ULL) {
            CHECK(d.action == ShedAction::accept);
            CHECK(!d.dropping);
        }
        if (d.action == ShedAction::shed) {
            CHECK(d.dropping);
            CHECK(d.drop_count >= 1u);
        }
        now += 1'000'000ULL + (next_u64() % 10'000'000ULL);
    }

    const CodelStats st = codel.stats();
    CHECK(st.total_dequeued == 20000u);
    CHECK(st.total_dequeued == st.total_accepted + st.total_shed + st.total_prefer_lifo);
    CHECK(st.drop_state_entries >= st.drop_state_exits);
    CHECK(st.drop_state_entries <= st.drop_state_exits + 1u);
    CHECK(alloc.count() == 0u);
}

} // namespace

int main() {
    test_isqrt_exactness();
    test_validation_and_uninit();
    test_rfc8289_fsm_and_adaptive_lifo();
    test_lifo_disabled_and_clock_edges();
    test_property_fuzz_invariants();
    std::printf("PASS: test_control_codel\n");
    return 0;
}
