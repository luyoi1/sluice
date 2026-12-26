#ifndef SLUICE_CONTROL_DETAIL_HPP
#define SLUICE_CONTROL_DETAIL_HPP

#include <sluice/cxx/error.hpp>
#include <sluice/cxx/expected.hpp>
#include <sluice/sluice_c.h>

#include <cstddef>
#include <cstdint>
#include <limits>

namespace sluice {
namespace control {
namespace detail {

#if (defined(__APPLE__) && (defined(__aarch64__) || defined(__arm64__))) || \
    defined(__powerpc64__) || defined(__s390x__)
inline constexpr std::size_t kCacheLineBytes = 128u;
#else
inline constexpr std::size_t kCacheLineBytes = 64u;
#endif

static_assert((kCacheLineBytes & (kCacheLineBytes - 1u)) == 0u && kCacheLineBytes >= 64u,
              "kCacheLineBytes must be a power of two >= 64");

[[nodiscard]] inline uint64_t monotonic_now_ns() noexcept {
    return slc_monotonic_now_ns();
}

[[nodiscard]] constexpr uint64_t sat_sub_u64(uint64_t a, uint64_t b) noexcept {
    return (a >= b) ? (a - b) : 0u;
}

[[nodiscard]] constexpr uint64_t sat_add_u64(uint64_t a, uint64_t b) noexcept {
    const uint64_t max_v = (std::numeric_limits<uint64_t>::max)();
    return (b > (max_v - a)) ? max_v : (a + b);
}

[[nodiscard]] constexpr uint64_t clamp_u64(uint64_t v, uint64_t lo, uint64_t hi) noexcept {
    return (v < lo) ? lo : ((v > hi) ? hi : v);
}

[[nodiscard]] constexpr int64_t clamp_i64(int64_t v, int64_t lo, int64_t hi) noexcept {
    return (v < lo) ? lo : ((v > hi) ? hi : v);
}

[[nodiscard]] constexpr double clamp_double(double v, double lo, double hi) noexcept {
    return !(v >= lo) ? lo : ((v > hi) ? hi : v);
}

struct MulDivResult {
    bool ok = false;
    uint64_t value = 0u;
};

#if defined(__SIZEOF_INT128__)

__extension__ typedef unsigned __int128 sluice_u128_t;

[[nodiscard]] constexpr MulDivResult mul_div_u128(
    uint64_t a, uint64_t b, uint64_t d, bool ceil_round) noexcept {
    if (d == 0u) {
        return MulDivResult{false, 0u};
    }
    const sluice_u128_t prod =
        static_cast<sluice_u128_t>(a) * static_cast<sluice_u128_t>(b);
    const sluice_u128_t q = prod / static_cast<sluice_u128_t>(d);
    const sluice_u128_t rem = prod % static_cast<sluice_u128_t>(d);
    const uint64_t max_v = (std::numeric_limits<uint64_t>::max)();
    if (q > static_cast<sluice_u128_t>(max_v)) {
        return MulDivResult{false, max_v};
    }
    uint64_t out = static_cast<uint64_t>(q);
    if (ceil_round && rem != 0u) {
        if (out == max_v) {
            return MulDivResult{false, max_v};
        }
        ++out;
    }
    return MulDivResult{true, out};
}

#else

struct U128 {
    uint64_t hi = 0u;
    uint64_t lo = 0u;
};

[[nodiscard]] constexpr U128 mul_u64_u64(uint64_t a, uint64_t b) noexcept {
    const uint64_t a_lo = a & 0xFFFFFFFFULL;
    const uint64_t a_hi = a >> 32u;
    const uint64_t b_lo = b & 0xFFFFFFFFULL;
    const uint64_t b_hi = b >> 32u;

    const uint64_t p0 = a_lo * b_lo;
    const uint64_t p1 = a_lo * b_hi;
    const uint64_t p2 = a_hi * b_lo;
    const uint64_t p3 = a_hi * b_hi;

    const uint64_t mid = (p0 >> 32u) + (p1 & 0xFFFFFFFFULL) + (p2 & 0xFFFFFFFFULL);
    const uint64_t lo = (p0 & 0xFFFFFFFFULL) | (mid << 32u);
    const uint64_t hi = p3 + (p1 >> 32u) + (p2 >> 32u) + (mid >> 32u);
    return U128{hi, lo};
}

[[nodiscard]] constexpr MulDivResult mul_div_u128(
    uint64_t a, uint64_t b, uint64_t d, bool ceil_round) noexcept {
    const uint64_t max_v = (std::numeric_limits<uint64_t>::max)();
    if (d == 0u) {
        return MulDivResult{false, 0u};
    }
    const U128 prod = mul_u64_u64(a, b);
    if (prod.hi >= d) {
        return MulDivResult{false, max_v};
    }
    // Restoring 64-step binary long division; prod.hi < d guarantees quotient fits in uint64_t.
    uint64_t rem = prod.hi;
    uint64_t q = 0u;
    for (int i = 63; i >= 0; --i) {
        const uint64_t bit = (prod.lo >> static_cast<unsigned>(i)) & 1ULL;
        const bool carry = (rem >> 63u) != 0u;
        rem = (rem << 1u) | bit;
        if (carry || rem >= d) {
            rem -= d;
            q |= (uint64_t{1u} << static_cast<unsigned>(i));
        }
    }
    if (ceil_round && rem != 0u) {
        if (q == max_v) {
            return MulDivResult{false, max_v};
        }
        ++q;
    }
    return MulDivResult{true, q};
}

#endif

[[nodiscard]] constexpr MulDivResult mul_div_floor_u128(
    uint64_t a, uint64_t b, uint64_t d) noexcept {
    return mul_div_u128(a, b, d, false);
}

[[nodiscard]] constexpr MulDivResult mul_div_ceil_u128(
    uint64_t a, uint64_t b, uint64_t d) noexcept {
    return mul_div_u128(a, b, d, true);
}

[[nodiscard]] constexpr uint64_t mul_ratio_floor_sat(
    uint64_t value, uint64_t num, uint64_t den) noexcept {
    const MulDivResult r = mul_div_floor_u128(value, num, den);
    return r.ok ? r.value : (std::numeric_limits<uint64_t>::max)();
}

/// Guards Class C dynamic limit/budget actuators against illegal re-entry from
/// CompletionQueue::wake_fn or TimerHeap threads.
[[nodiscard]] inline sluice::cxx::Status check_actuator_thread_context() noexcept {
    const uint32_t flags = slc_thread_context_flags();
    constexpr uint32_t kForbidden =
        SLC_THREAD_CTX_IN_WAKE_FN | SLC_THREAD_CTX_IN_TIMER;
    if ((flags & kForbidden) != 0u) {
        return sluice::cxx::Error::would_deadlock;
    }
    return sluice::cxx::Status::ok();
}

} // namespace detail
} // namespace control
} // namespace sluice

// ============================================================================
// Self-contained opt-in USDT probes for Sluice::control (0 cross-module deps,
// 0 writable globals, 0 semaphores, include-order independent).
// ============================================================================
#if defined(SLUICE_ENABLE_USDT) && (SLUICE_ENABLE_USDT) && defined(__linux__) && defined(__has_include)
#  if __has_include(<sys/sdt.h>)
#    include <sys/sdt.h>
#    define SLUICE_CONTROL_USDT_ACTIVE 1
#  else
#    define SLUICE_CONTROL_USDT_ACTIVE 0
#  endif
#else
#  define SLUICE_CONTROL_USDT_ACTIVE 0
#endif

#if SLUICE_CONTROL_USDT_ACTIVE
#  if defined(__clang__)
#    define SLUICE_CONTROL_USDT_DIAG_PUSH                                      \
        _Pragma("clang diagnostic push")                                       \
        _Pragma("clang diagnostic ignored \"-Wc++20-extensions\"")             \
        _Pragma("clang diagnostic ignored \"-Wgnu-zero-variadic-macro-arguments\"")
#    define SLUICE_CONTROL_USDT_DIAG_POP _Pragma("clang diagnostic pop")
#  else
#    define SLUICE_CONTROL_USDT_DIAG_PUSH
#    define SLUICE_CONTROL_USDT_DIAG_POP
#  endif

#  ifndef SLUICE_CONTROL_USDT_BREAKER_TRIPPED
#    define SLUICE_CONTROL_USDT_BREAKER_TRIPPED(open_gen, reason_code, rate_permille) \
        do {                                                                          \
            SLUICE_CONTROL_USDT_DIAG_PUSH                                             \
            STAP_PROBE3(sluice_control, breaker_tripped,                              \
                (static_cast<std::uint64_t>(open_gen)),                               \
                (static_cast<std::uint32_t>(reason_code)),                            \
                (static_cast<std::uint32_t>(rate_permille)));                         \
            SLUICE_CONTROL_USDT_DIAG_POP                                              \
        } while (0)
#  endif

#  ifndef SLUICE_CONTROL_USDT_CODEL_SHED
#    define SLUICE_CONTROL_USDT_CODEL_SHED(priority_level, sojourn_ns, drop_count) \
        do {                                                                       \
            SLUICE_CONTROL_USDT_DIAG_PUSH                                          \
            STAP_PROBE3(sluice_control, codel_shed,                                \
                (static_cast<std::uint32_t>(priority_level)),                      \
                (static_cast<std::uint64_t>(sojourn_ns)),                          \
                (static_cast<std::uint32_t>(drop_count)));                         \
            SLUICE_CONTROL_USDT_DIAG_POP                                           \
        } while (0)
#  endif
#else
#  ifndef SLUICE_CONTROL_USDT_BREAKER_TRIPPED
#    define SLUICE_CONTROL_USDT_BREAKER_TRIPPED(open_gen, reason_code, rate_permille) \
        do {                                                                          \
            (void)(static_cast<std::uint64_t>(open_gen));                             \
            (void)(static_cast<std::uint32_t>(reason_code));                          \
            (void)(static_cast<std::uint32_t>(rate_permille));                        \
        } while (0)
#  endif

#  ifndef SLUICE_CONTROL_USDT_CODEL_SHED
#    define SLUICE_CONTROL_USDT_CODEL_SHED(priority_level, sojourn_ns, drop_count) \
        do {                                                                       \
            (void)(static_cast<std::uint32_t>(priority_level));                    \
            (void)(static_cast<std::uint64_t>(sojourn_ns));                        \
            (void)(static_cast<std::uint32_t>(drop_count));                        \
        } while (0)
#  endif
#endif // SLUICE_CONTROL_USDT_ACTIVE

#endif // SLUICE_CONTROL_DETAIL_HPP
