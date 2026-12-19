#ifndef SLUICE_TESTS_FUZZ_HARNESS_H
#define SLUICE_TESTS_FUZZ_HARNESS_H

#include <algorithm>
#include <array>
#include <cerrno>
#include <cinttypes>
#include <cstdarg>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <string>
#include <vector>

namespace sluice_fuzz {

struct SplitMix64 {
    uint64_t state;

    explicit constexpr SplitMix64(uint64_t seed) noexcept : state(seed) {}

    constexpr uint64_t next() noexcept {
        uint64_t z = (state += UINT64_C(0x9E3779B97F4A7C15));
        z = (z ^ (z >> 30)) * UINT64_C(0xBF58476D1CE4E5B9);
        z = (z ^ (z >> 27)) * UINT64_C(0x94D049BB133111EB);
        return z ^ (z >> 31);
    }
};

class Xoshiro256ss {
public:
    explicit constexpr Xoshiro256ss(uint64_t seed) noexcept : s_{0, 0, 0, 0} {
        SplitMix64 sm(seed);
        s_[0] = sm.next();
        s_[1] = sm.next();
        s_[2] = sm.next();
        s_[3] = sm.next();
    }

    constexpr uint64_t next() noexcept {
        const uint64_t result = rotl(s_[1] * 5u, 7) * 9u;
        const uint64_t t = s_[1] << 17;
        s_[2] ^= s_[0];
        s_[3] ^= s_[1];
        s_[1] ^= s_[2];
        s_[0] ^= s_[3];
        s_[2] ^= t;
        s_[3] = rotl(s_[3], 45);
        return result;
    }

private:
    static constexpr uint64_t rotl(uint64_t x, int k) noexcept {
        return (x << k) | (x >> (64 - k));
    }

    uint64_t s_[4];
};

inline uint64_t fnv1a_64(const uint8_t* data, size_t size) noexcept {
    uint64_t h = UINT64_C(14695981039346656037);
    for (size_t i = 0; i < size; ++i) {
        h ^= static_cast<uint64_t>(data[i]);
        h *= UINT64_C(1099511628211);
    }
    return h;
}

/*
 * Dual-mode entropy cursor:
 * - Standalone / soak mode: draws from Xoshiro256ss seeded by uint64_t seed.
 * - libFuzzer mode: draws bytes directly from (data, size); once exhausted,
 *   deterministically continues from Xoshiro256ss seeded by FNV-1a hash of the input.
 */
class FuzzCursor {
public:
    explicit FuzzCursor(uint64_t seed) noexcept
        : rng_(seed), data_(nullptr), size_(0), pos_(0), from_bytes_(false) {}

    FuzzCursor(const uint8_t* data, size_t size) noexcept
        : rng_(fnv1a_64(data, size) ^ UINT64_C(0x51C0FFEEBADC0DE1)),
          data_(data),
          size_(size),
          pos_(0),
          from_bytes_(true) {}

    size_t remaining_bytes() const noexcept {
        return (from_bytes_ && pos_ < size_) ? (size_ - pos_) : 0u;
    }

    bool from_libfuzzer_bytes() const noexcept { return from_bytes_; }

    uint8_t next_u8() noexcept {
        if (from_bytes_ && pos_ < size_) {
            return data_[pos_++];
        }
        return static_cast<uint8_t>(rng_.next() & 0xFFu);
    }

    uint32_t next_u32() noexcept {
        if (from_bytes_ && pos_ + 4u <= size_) {
            uint32_t v = 0u;
            std::memcpy(&v, data_ + pos_, sizeof(v));
            pos_ += 4u;
            return v;
        }
        return static_cast<uint32_t>(rng_.next() >> 32);
    }

    uint64_t next_u64() noexcept {
        if (from_bytes_ && pos_ + 8u <= size_) {
            uint64_t v = 0u;
            std::memcpy(&v, data_ + pos_, sizeof(v));
            pos_ += 8u;
            return v;
        }
        return rng_.next();
    }

    bool next_bool() noexcept { return (next_u8() & 1u) != 0u; }

    bool chance_pct(uint32_t pct) noexcept {
        if (pct == 0u) {
            return false;
        }
        if (pct >= 100u) {
            return true;
        }
        return (next_u32() % 100u) < pct;
    }

    uint32_t range_u32(uint32_t lo, uint32_t hi) noexcept {
        if (hi <= lo) {
            return lo;
        }
        const uint64_t span = static_cast<uint64_t>(hi) - static_cast<uint64_t>(lo) + 1u;
        return static_cast<uint32_t>(static_cast<uint64_t>(lo) + (next_u64() % span));
    }

    uint64_t range_u64(uint64_t lo, uint64_t hi) noexcept {
        if (hi <= lo) {
            return lo;
        }
        const uint64_t span = hi - lo;
        if (span == std::numeric_limits<uint64_t>::max()) {
            return next_u64();
        }
        return lo + (next_u64() % (span + 1u));
    }

    int64_t range_i64(int64_t lo, int64_t hi) noexcept {
        if (hi <= lo) {
            return lo;
        }
        const uint64_t span =
            static_cast<uint64_t>(hi) - static_cast<uint64_t>(lo);
        if (span == std::numeric_limits<uint64_t>::max()) {
            return static_cast<int64_t>(next_u64());
        }
        return static_cast<int64_t>(
            static_cast<uint64_t>(lo) + (next_u64() % (span + 1u)));
    }

    size_t consume_bytes(uint8_t* dst, size_t max_n) noexcept {
        size_t n = 0u;
        if (from_bytes_) {
            const size_t avail = remaining_bytes();
            n = (avail < max_n) ? avail : max_n;
            if (n > 0u) {
                std::memcpy(dst, data_ + pos_, n);
                pos_ += n;
            }
            return n;
        }
        for (size_t i = 0u; i < max_n; ++i) {
            dst[i] = next_u8();
        }
        return max_n;
    }

    std::string consume_string(size_t max_len) {
        if (from_bytes_) {
            const size_t avail = remaining_bytes();
            const size_t n = (avail < max_len) ? avail : max_len;
            std::string s(reinterpret_cast<const char*>(data_ + pos_), n);
            pos_ += n;
            return s;
        }
        const size_t len = static_cast<size_t>(range_u32(0u, static_cast<uint32_t>(max_len)));
        std::string s;
        s.resize(len);
        for (size_t i = 0u; i < len; ++i) {
            s[i] = static_cast<char>(next_u8());
        }
        return s;
    }

    uint64_t fork_child_seed(uint64_t salt) noexcept {
        SplitMix64 sm(next_u64() ^ salt);
        return sm.next();
    }

private:
    Xoshiro256ss rng_;
    const uint8_t* data_;
    size_t size_;
    size_t pos_;
    bool from_bytes_;
};

/*
 * Lightweight per-run diagnostic context capturing the exact seed, step,
 * binary path, and last 32 traced operations for 1-command reproduction.
 */
struct FuzzContext {
    static constexpr size_t kTraceCap = 32u;
    static constexpr size_t kTraceLineLen = 160u;

    const char* target = "unknown";
    const char* exe = "fuzz_bin";
    uint64_t seed = 0u;
    uint64_t total_steps = 0u;
    uint64_t step = 0u;
    std::array<std::array<char, kTraceLineLen>, kTraceCap> ring{};
    size_t trace_total = 0u;

    void trace(const char* fmt, ...) noexcept {
        std::array<char, kTraceLineLen>& slot = ring[trace_total % kTraceCap];
        va_list ap;
        va_start(ap, fmt);
        (void)std::vsnprintf(slot.data(), slot.size(), fmt, ap);
        va_end(ap);
        slot[kTraceLineLen - 1u] = '\0';
        ++trace_total;
    }

    [[noreturn]] void fail(const char* file, int line, const char* expr,
                           const char* fmt, ...) const noexcept {
        char msg[512];
        msg[0] = '\0';
        if (fmt != nullptr && fmt[0] != '\0') {
            va_list ap;
            va_start(ap, fmt);
            (void)std::vsnprintf(msg, sizeof(msg), fmt, ap);
            va_end(ap);
            msg[sizeof(msg) - 1u] = '\0';
        }
        std::fprintf(stderr,
                     "[FUZZ_FAIL] target=%s seed=0x%016" PRIx64 " step=%" PRIu64
                     " loc=%s:%d expr=\"%s\" msg=\"%s\" "
                     "replay=\"SLUICE_FUZZ_SEED=0x%016" PRIx64
                     " SLUICE_FUZZ_STEPS=%" PRIu64 " %s\"\n",
                     target, seed, step, file, line, expr, msg,
                     seed, total_steps, exe);
        const size_t n = (trace_total < kTraceCap) ? trace_total : kTraceCap;
        if (n > 0u) {
            std::fprintf(stderr, "  Recent ops (oldest -> newest, last %zu of %zu):\n",
                         n, trace_total);
            const size_t start = trace_total - n;
            for (size_t i = 0u; i < n; ++i) {
                std::fprintf(stderr, "    [%zu] %s\n",
                             start + i, ring[(start + i) % kTraceCap].data());
            }
        }
        std::fflush(stderr);
        std::abort();
    }
};

#define FUZZ_CHECK(ctx, cond)                                                    \
    do {                                                                         \
        if (!(cond)) {                                                           \
            (ctx).fail(__FILE__, __LINE__, #cond, "%s", "");                     \
        }                                                                        \
    } while (0)

#define FUZZ_CHECK_MSG(ctx, cond, ...)                                           \
    do {                                                                         \
        if (!(cond)) {                                                           \
            (ctx).fail(__FILE__, __LINE__, #cond, __VA_ARGS__);                  \
        }                                                                        \
    } while (0)

inline bool parse_u64_str(const char* s, uint64_t& out) noexcept {
    if (s == nullptr || s[0] == '\0' || s[0] == '-') {
        return false;
    }
    errno = 0;
    char* end = nullptr;
    unsigned long long v = std::strtoull(s, &end, 0);
    if (errno == ERANGE || end == s || *end != '\0') {
        return false;
    }
    out = static_cast<uint64_t>(v);
    return true;
}

struct FuzzConfig {
    bool explicit_seed = false;
    uint64_t seed = UINT64_C(0x51C00001DEADBEEF);
    uint64_t steps = 1000u;
    uint32_t seed_count = 16u;
    const char* exe = "fuzz_bin";
};

inline FuzzConfig parse_fuzz_config(int argc, char** argv,
                                    uint64_t default_steps,
                                    uint32_t default_seed_count,
                                    uint64_t base_seed) noexcept {
    FuzzConfig cfg;
    cfg.seed = base_seed;
    cfg.steps = default_steps;
    cfg.seed_count = default_seed_count;
    if (argc > 0 && argv != nullptr && argv[0] != nullptr) {
        cfg.exe = argv[0];
    }

    if (const char* env_seed = std::getenv("SLUICE_FUZZ_SEED")) {
        uint64_t parsed = 0u;
        if (env_seed[0] != '\0') {
            if (!parse_u64_str(env_seed, parsed)) {
                std::fprintf(stderr, "Invalid SLUICE_FUZZ_SEED: '%s'\n", env_seed);
                std::abort();
            }
            cfg.explicit_seed = true;
            cfg.seed = parsed;
            cfg.seed_count = 1u;
        }
    }
    if (const char* env_steps = std::getenv("SLUICE_FUZZ_STEPS")) {
        uint64_t parsed = 0u;
        if (env_steps[0] != '\0') {
            if (!parse_u64_str(env_steps, parsed) || parsed == 0u) {
                std::fprintf(stderr, "Invalid SLUICE_FUZZ_STEPS: '%s'\n", env_steps);
                std::abort();
            }
            cfg.steps = parsed;
        }
    }

    for (int i = 1; i < argc; ++i) {
        const char* arg = argv[i];
        if (std::strcmp(arg, "--seed") == 0 && i + 1 < argc) {
            uint64_t parsed = 0u;
            if (!parse_u64_str(argv[++i], parsed)) {
                std::fprintf(stderr, "Invalid --seed: '%s'\n", argv[i]);
                std::abort();
            }
            cfg.explicit_seed = true;
            cfg.seed = parsed;
            cfg.seed_count = 1u;
        } else if (std::strcmp(arg, "--steps") == 0 && i + 1 < argc) {
            uint64_t parsed = 0u;
            if (!parse_u64_str(argv[++i], parsed) || parsed == 0u) {
                std::fprintf(stderr, "Invalid --steps: '%s'\n", argv[i]);
                std::abort();
            }
            cfg.steps = parsed;
        } else if (std::strcmp(arg, "--seeds") == 0 && i + 1 < argc) {
            uint64_t parsed = 0u;
            if (!parse_u64_str(argv[++i], parsed) || parsed == 0u ||
                parsed > UINT32_MAX) {
                std::fprintf(stderr, "Invalid --seeds: '%s'\n", argv[i]);
                std::abort();
            }
            cfg.seed_count = static_cast<uint32_t>(parsed);
        } else if (std::strcmp(arg, "--help") == 0 || std::strcmp(arg, "-h") == 0) {
            std::printf("Usage: %s [--seed <u64>] [--steps <u64>] [--seeds <u32>]\n"
                        "Env:   SLUICE_FUZZ_SEED=<u64> SLUICE_FUZZ_STEPS=<u64>\n",
                        cfg.exe);
            std::exit(0);
        } else {
            std::fprintf(stderr, "Unknown argument: '%s'\n", arg);
            std::exit(2);
        }
    }

    return cfg;
}

template <typename RunFn>
inline int run_fuzz_standalone(const char* target_name,
                               int argc,
                               char** argv,
                               uint64_t base_seed,
                               uint64_t default_steps,
                               uint32_t default_seed_count,
                               RunFn&& run_fn) {
    const FuzzConfig cfg = parse_fuzz_config(
        argc, argv, default_steps, default_seed_count, base_seed);
    SplitMix64 seeder(cfg.seed);

    uint64_t total_steps_done = 0u;
    for (uint32_t i = 0u; i < cfg.seed_count; ++i) {
        const uint64_t run_seed = cfg.explicit_seed ? cfg.seed : seeder.next();
        FuzzCursor cursor(run_seed);
        FuzzContext ctx;
        ctx.target = target_name;
        ctx.exe = cfg.exe;
        ctx.seed = run_seed;
        ctx.total_steps = cfg.steps;
        ctx.step = 0u;
        run_fn(cursor, ctx, cfg.steps);
        total_steps_done += cfg.steps;
    }

    std::printf("[FUZZ_OK] target=%s seeds=%u steps_per_seed=%" PRIu64
                " total_steps=%" PRIu64 "\n",
                target_name, cfg.seed_count, cfg.steps, total_steps_done);
    std::fflush(stdout);
    return 0;
}

} // namespace sluice_fuzz

#if defined(SLUICE_LIBFUZZER) || defined(SLUICE_FUZZ_LIBFUZZER)
#define SLUICE_FUZZ_ENTRYPOINT(TARGET_NAME, BASE_SEED, DEF_STEPS, DEF_SEEDS, RUN_FN) \
    extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t size) {        \
        sluice_fuzz::FuzzCursor cursor(data, size);                                  \
        sluice_fuzz::FuzzContext ctx;                                                \
        ctx.target = (TARGET_NAME);                                                  \
        ctx.exe = "libfuzzer_" TARGET_NAME;                                          \
        ctx.seed = sluice_fuzz::fnv1a_64(data, size);                                \
        ctx.total_steps = (DEF_STEPS);                                               \
        ctx.step = 0u;                                                               \
        (RUN_FN)(cursor, ctx, (DEF_STEPS));                                          \
        return 0;                                                                    \
    }
#else
#define SLUICE_FUZZ_ENTRYPOINT(TARGET_NAME, BASE_SEED, DEF_STEPS, DEF_SEEDS, RUN_FN) \
    int main(int argc, char** argv) {                                                \
        return sluice_fuzz::run_fuzz_standalone(                                     \
            (TARGET_NAME), argc, argv, (BASE_SEED), (DEF_STEPS), (DEF_SEEDS),        \
            (RUN_FN));                                                               \
    }
#endif

#endif // SLUICE_TESTS_FUZZ_HARNESS_H
