// Wave 4D (v1.1.0) tests: Modern C++23/26 opt-in interop (<sluice/cxx/std_compat.hpp>)
// and full declarative operator| pipelines (<sluice/execution.hpp>).
// Verified under GCC 13.3 + Clang 18.1 with:
//   -std=c++23 -fno-exceptions -fno-rtti -DSLUICE_CXX_FORBID_HEAP_ALLOC=1 -D_GLIBCXX_ASSERTIONS
//   and exceptions-enabled mode.

#include <array>
#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <new>
#include <type_traits>
#include <utility>

#include <sluice/cxx/std_compat.hpp>
#include <sluice/execution.hpp>

using namespace sluice::cxx;
namespace ex = sluice::execution;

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

void operator delete(void* p) noexcept {
    std::free(p);
}

void operator delete(void* p, std::size_t) noexcept {
    std::free(p);
}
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

struct MoveOnlyToken {
    int value = 0;

    constexpr explicit MoveOnlyToken(int v) noexcept : value(v) {}
    MoveOnlyToken(const MoveOnlyToken&) = delete;
    MoveOnlyToken& operator=(const MoveOnlyToken&) = delete;
    constexpr MoveOnlyToken(MoveOnlyToken&& other) noexcept : value(other.value) {
        other.value = -1;
    }
    constexpr MoveOnlyToken& operator=(MoveOnlyToken&& other) noexcept {
        if (this != &other) {
            value = other.value;
            other.value = -1;
        }
        return *this;
    }
};

struct ProbeWorkerSender {
    using sender_concept = ex::sender_t;
    std::atomic<uint32_t>* out_flags = nullptr;
    int value = 0;

    [[nodiscard]] static constexpr auto get_completion_signatures() noexcept
        -> ex::completion_signatures<ex::set_value_t(int), ex::set_error_t(Error), ex::set_stopped_t()> {
        return {};
    }

    template <typename Env>
    [[nodiscard]] static constexpr auto get_completion_signatures(Env&&) noexcept
        -> ex::completion_signatures<ex::set_value_t(int), ex::set_error_t(Error), ex::set_stopped_t()> {
        return {};
    }

    template <ex::receiver R>
    struct Op {
        using operation_state_concept = ex::operation_state_t;
        std::atomic<uint32_t>* out_flags;
        int val;
        R   rcvr;

        Op(std::atomic<uint32_t>* f, int v, R&& r) noexcept
            : out_flags(f), val(v), rcvr(std::move(r)) {}
        Op(const Op&) = delete;
        Op& operator=(const Op&) = delete;
        Op(Op&&) = delete;
        Op& operator=(Op&&) = delete;

        void start() noexcept {
            if (out_flags != nullptr) {
                out_flags->store(slc_thread_context_flags(), std::memory_order_relaxed);
            }
            ex::set_value(std::move(rcvr), val);
        }
    };

    template <ex::receiver R>
    auto connect(R&& r) const noexcept -> Op<std::remove_cvref_t<R>> {
        return Op<std::remove_cvref_t<R>>(out_flags, value, std::forward<R>(r));
    }
};

enum class SmallMode : uint8_t { a = 0, b = 1 };

[[nodiscard]] constexpr int classify_mode(SmallMode m, int x) noexcept {
    SLUICE_ASSUME(x > 0);
    switch (m) {
        case SmallMode::a:
            return x + 10;
        case SmallMode::b:
            return x * 2;
    }
    SLUICE_UNREACHABLE();
}

static_assert(classify_mode(SmallMode::a, 5) == 15);
static_assert(classify_mode(SmallMode::b, 5) == 10);

#if SLUICE_CXX_HAS_STD_EXPECTED
static_assert(has_std_expected);

constexpr bool check_expected_constexpr_roundtrip() noexcept {
    Expected<int, Error> ok(in_place, 42);
    std::expected<int, Error> std_ok = to_std_expected(std::move(ok));
    if (!std_ok.has_value() || *std_ok != 42) {
        return false;
    }
    Expected<int, Error> back_ok = from_std_expected(std::move(std_ok));
    if (!back_ok.has_value() || *back_ok != 42) {
        return false;
    }

    Expected<int, Error> err(unexpect, Error::timeout);
    std::expected<int, Error> std_err = to_std_expected(err);
    if (std_err.has_value() || std_err.error() != Error::timeout) {
        return false;
    }
    Expected<int, Error> back_err = from_std_expected(std_err);
    if (back_err.has_value() || back_err.error() != Error::timeout) {
        return false;
    }

    Status st_ok = Status::ok();
    std::expected<void, Error> std_void_ok = to_std_expected(std::move(st_ok));
    if (!std_void_ok.has_value()) {
        return false;
    }
    Status back_void_ok = from_std_expected(std::move(std_void_ok));
    if (!back_void_ok.has_value()) {
        return false;
    }

    Status st_err(Error::busy);
    std::expected<void, Error> std_void_err = to_std_expected(st_err);
    if (std_void_err.has_value() || std_void_err.error() != Error::busy) {
        return false;
    }
    Status back_void_err = from_std_expected(std_void_err);
    if (back_void_err.has_value() || back_void_err.error() != Error::busy) {
        return false;
    }

    // Generic E != Error (RB-1 regression: Expected<void, int> has no ::ok())
    std::expected<void, int> std_void_int_ok{};
    Expected<void, int> back_void_int_ok_lval = from_std_expected(std_void_int_ok);
    if (!back_void_int_ok_lval.has_value()) {
        return false;
    }
    Expected<void, int> back_void_int_ok_rval = from_std_expected(std::move(std_void_int_ok));
    if (!back_void_int_ok_rval.has_value()) {
        return false;
    }
    std::expected<void, int> std_void_int_err(std::unexpect, 77);
    Expected<void, int> back_void_int_err = from_std_expected(std_void_int_err);
    if (back_void_int_err.has_value() || back_void_int_err.error() != 77) {
        return false;
    }
    std::expected<void, int> roundtrip_void_int = to_std_expected(std::move(back_void_int_err));
    if (roundtrip_void_int.has_value() || roundtrip_void_int.error() != 77) {
        return false;
    }

    Expected<MoveOnlyToken, Error> mo(in_place, 99);
    auto std_mo = to_std_expected(std::move(mo));
    auto back_mo = from_std_expected(std::move(std_mo));
    return back_mo.has_value() && back_mo->value == 99;
}

static_assert(check_expected_constexpr_roundtrip());
#endif // SLUICE_CXX_HAS_STD_EXPECTED

#if SLUICE_CXX_HAS_STD_SPAN
constexpr bool check_span_constexpr_roundtrip() noexcept {
    constexpr std::array<int, 4> arr{1, 2, 3, 4};
    Span<const int> dyn_s(arr);
    std::span<const int> std_dyn = to_std_span(dyn_s);
    Span<const int> back_dyn = from_std_span(std_dyn);
    if (back_dyn.size() != 4u || back_dyn[3] != 4) {
        return false;
    }

    Span<const int, 4> fix_s(arr);
    std::span<const int, 4> std_fix = to_std_span(fix_s);
    Span<const int, 4> back_fix = from_std_span(std_fix);
    return back_fix.size() == 4u && back_fix[0] == 1;
}

static_assert(check_span_constexpr_roundtrip());
#endif // SLUICE_CXX_HAS_STD_SPAN

#if SLUICE_CXX_HAS_STD_RANGES
static_assert(has_std_ranges);
static_assert(std::ranges::borrowed_range<Span<int>>);
static_assert(std::ranges::view<Span<int>>);
static_assert(std::ranges::contiguous_range<Span<int>>);
static_assert(std::ranges::sized_range<Span<int>>);
static_assert(std::ranges::borrowed_range<Span<const int, 6>>);
static_assert(std::ranges::view<Span<const int, 6>>);
#endif // SLUICE_CXX_HAS_STD_RANGES

// NB-2: Verify SLUICE_CXX_HAS_CPP_ASSUME strict C++23 guard across C++17 / C++20 / C++23.
#if !(__cplusplus >= 202302L || (defined(_MSVC_LANG) && _MSVC_LANG >= 202302L))
static_assert(SLUICE_CXX_HAS_CPP_ASSUME == 0);
static_assert(!has_cpp_assume);
#elif defined(__has_cpp_attribute)
#  if __has_cpp_attribute(assume) >= 202207L
static_assert(SLUICE_CXX_HAS_CPP_ASSUME == 1);
static_assert(has_cpp_assume);
#  else
static_assert(SLUICE_CXX_HAS_CPP_ASSUME == 0);
static_assert(!has_cpp_assume);
#  endif
#else
static_assert(SLUICE_CXX_HAS_CPP_ASSUME == 0);
static_assert(!has_cpp_assume);
#endif

void test_std_expected_interop(Engine& eng) {
#if SLUICE_CXX_HAS_STD_EXPECTED
    auto gate_exp = ByteGate::create(eng, 128, 0);
    CHECK(gate_exp.has_value());
    ByteGate gate = std::move(*gate_exp);

    AllocScope alloc;

    // 1. Move-only Sluice Lease through Expected <-> std::expected + monadic transform
    {
        auto lease_exp = gate.try_acquire(LaneClass::fast, 64);
        CHECK(lease_exp.has_value());

        std::expected<Lease, Error> std_lease = to_std_expected(std::move(lease_exp));
        CHECK(std_lease.has_value() && std_lease->valid());

        Expected<Lease, Error> roundtrip = from_std_expected(std::move(std_lease));
        CHECK(roundtrip.has_value() && roundtrip->valid());
        CHECK(roundtrip->reset().has_value());
    }

    // 2. Monadic chaining across Expected -> std::expected -> Expected
    {
        Expected<int, Error> start_val(in_place, 10);
        auto chained = to_std_expected(
            std::move(start_val)
                .and_then([](int v) noexcept -> Expected<int, Error> {
                    return Expected<int, Error>(in_place, v + 11);
                })
                .transform([](int v) noexcept -> int { return v * 2; }));

        auto final_std = std::move(chained)
            .and_then([](int v) noexcept -> std::expected<int, Error> {
                return std::expected<int, Error>(v + 0);
            })
            .or_else([](Error) noexcept -> std::expected<int, Error> {
                return std::expected<int, Error>(-1);
            });

        auto final_sluice = from_std_expected(std::move(final_std));
        CHECK(final_sluice.has_value() && *final_sluice == 42);
    }

    // 3. Error path monadic recovery with Status / std::expected<void, Error>
    {
        Status err_st(Error::timeout);
        auto std_st = to_std_expected(std::move(err_st));
        CHECK(!std_st.has_value() && std_st.error() == Error::timeout);
        auto recovered = std::move(std_st).or_else([](Error e) noexcept -> std::expected<void, Error> {
            CHECK(e == Error::timeout);
            return std::expected<void, Error>();
        });
        Status back = from_std_expected(std::move(recovered));
        CHECK(back.has_value());
    }

    CHECK(alloc.count() == 0u);
    CHECK(gate.close().has_value());
#else
    (void)eng;
#endif
}

void test_span_ranges_pipeline() {
    AllocScope alloc;

    std::array<int, 6> data{1, 2, 3, 4, 5, 6};
    Span<int> sp(data);

#if SLUICE_CXX_HAS_STD_SPAN
    auto std_sp = to_std_span(sp);
    CHECK(std_sp.data() == data.data() && std_sp.size() == 6u);
    auto back_sp = from_std_span(std_sp);
    CHECK(back_sp.data() == data.data() && back_sp.size() == 6u);
#endif

#if SLUICE_CXX_HAS_STD_RANGES
    // Zero-alloc ranges pipeline directly consuming sluice::cxx::Span<int> as a borrowed view
    auto view = sp
        | std::views::filter([](int v) noexcept { return (v % 2) == 0; })
        | std::views::transform([](int v) noexcept { return v * 10; })
        | std::views::take(2);

    int sum = 0;
    int count = 0;
    for (int x : view) {
        sum += x;
        ++count;
    }
    CHECK(count == 2);
    CHECK(sum == 60); // 20 + 40
#endif

    CHECK(alloc.count() == 0u);
}

void test_execution_pipe_combinators(Engine& eng) {
    // Warm up EngineCore's one-time lazy timer_heap_ slot reservation before
    // asserting strictly 0 steady-state heap allocations on the combinator pipeline.
    CHECK(ex::sync_wait(ex::schedule_after(eng, 1u)).has_value());

    AllocScope alloc;

    ex::EngineScheduler sch(eng);
    std::atomic<uint32_t> start_flags{0u};
    std::atomic<uint32_t> cont_flags{0u};

    // Full declarative operator| chain including starts_on(sch) and as_expected()
    auto pipeline =
        ProbeWorkerSender{&start_flags, 10}
        | ex::starts_on(sch)
        | ex::then([](int v) noexcept -> int { return v + 5; })
        | ex::let_value([&eng](int v) noexcept {
              return ex::schedule_after(eng, 1u)
                  | ex::then([v]() noexcept -> int { return v * 2; });
          })
        | ex::continues_on(sch)
        | ex::then([&cont_flags](int v) noexcept -> int {
              cont_flags.store(slc_thread_context_flags(), std::memory_order_relaxed);
              return v + 12;
          })
        | ex::upon_error([](Error) noexcept -> int { return -1; })
        | ex::upon_stopped([]() noexcept -> int { return -2; })
        | ex::as_expected();

    auto res = ex::sync_wait(std::move(pipeline));
    CHECK(res.has_value());
    CHECK(res->has_value());
    CHECK(**res == 42); // ((10 + 5) * 2) + 12 == 42
    CHECK((start_flags.load(std::memory_order_relaxed) & SLC_THREAD_CTX_IN_WORKER) != 0u);
    CHECK((cont_flags.load(std::memory_order_relaxed) & SLC_THREAD_CTX_IN_WORKER) != 0u);

    // Also test lvalue StartsOnAdaptor reuse
    auto start_on_eng = ex::starts_on(sch);
    std::atomic<uint32_t> start_flags2{0u};
    auto res2 = ex::sync_wait(ProbeWorkerSender{&start_flags2, 7} | start_on_eng);
    CHECK(res2.has_value() && *res2 == 7);
    CHECK((start_flags2.load(std::memory_order_relaxed) & SLC_THREAD_CTX_IN_WORKER) != 0u);

    CHECK(alloc.count() == 0u);
}

} // namespace

int main() {
    EngineConfig cfg{};
    cfg.compute_threads = 2u;
    auto eng_exp = Engine::create(cfg);
    CHECK(eng_exp.has_value());
    Engine eng = std::move(*eng_exp);

    test_std_expected_interop(eng);
    test_span_ranges_pipeline();
    test_execution_pipe_combinators(eng);

    CHECK(eng.close().has_value());
    std::printf("test_v110_cpp23_modern: ALL PASSED (std_expected=%d, std_ranges=%d, std_unreachable=%d, cpp_assume=%d)\n",
                has_std_expected ? 1 : 0,
                has_std_ranges ? 1 : 0,
                has_std_unreachable ? 1 : 0,
                has_cpp_assume ? 1 : 0);
    return 0;
}
