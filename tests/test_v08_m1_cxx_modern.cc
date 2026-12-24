/*
 * Work package M1 tests: C++17/20 Sluice::cxx modernization & Expected bugfixes.
 * Must compile cleanly with -fno-exceptions -fno-rtti -DSLUICE_CXX_FORBID_HEAP_ALLOC=1
 * under both -std=c++17 and -std=c++20 with -Wall -Wextra -Werror.
 */

#include <sluice/cxx.hpp>

extern "C" uint64_t sluice_test_malloc_calls() noexcept;
extern "C" int sluice_test_alloc_interpose_active() noexcept;

#include <array>
#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <thread>

using namespace sluice::cxx;

#define M1_CHECK(cond)                                                     \
    do {                                                                   \
        if (!(cond)) {                                                     \
            std::fprintf(stderr, "test_v08_m1_cxx_modern FAILED %s:%d: %s\n", \
                         __FILE__, __LINE__, #cond);                       \
            std::abort();                                                  \
        }                                                                  \
    } while (0)

namespace {

// --- Archetype structs for Expected<void, E> and monadic tests ---

struct CustomTrivialErr {
    int code = 0;

    constexpr bool operator==(const CustomTrivialErr& rhs) const noexcept {
        return code == rhs.code;
    }
};

struct PairVal {
    int a = 0;
    int b = 0;

    constexpr bool operator==(const PairVal& rhs) const noexcept {
        return a == rhs.a && b == rhs.b;
    }
};

struct MoveOnlyTrivialErr {
    int code = 0;
    constexpr explicit MoveOnlyTrivialErr(int c) noexcept : code(c) {}
    MoveOnlyTrivialErr(const MoveOnlyTrivialErr&) = delete;
    MoveOnlyTrivialErr& operator=(const MoveOnlyTrivialErr&) = delete;
    MoveOnlyTrivialErr(MoveOnlyTrivialErr&&) noexcept = default;
    MoveOnlyTrivialErr& operator=(MoveOnlyTrivialErr&&) noexcept = default;
};

struct MoveOnlyNonTrivialErr {
    int code = 0;
    explicit MoveOnlyNonTrivialErr(int c) noexcept : code(c) {}
    MoveOnlyNonTrivialErr(const MoveOnlyNonTrivialErr&) = delete;
    MoveOnlyNonTrivialErr& operator=(const MoveOnlyNonTrivialErr&) = delete;
    MoveOnlyNonTrivialErr(MoveOnlyNonTrivialErr&& o) noexcept : code(o.code) { o.code = -1; }
    MoveOnlyNonTrivialErr& operator=(MoveOnlyNonTrivialErr&& o) noexcept {
        code = o.code;
        o.code = -1;
        return *this;
    }
    ~MoveOnlyNonTrivialErr() noexcept {}
};

struct CopyOnlyErr {
    int code = 0;
    constexpr explicit CopyOnlyErr(int c) noexcept : code(c) {}
    CopyOnlyErr(const CopyOnlyErr&) noexcept = default;
    CopyOnlyErr& operator=(const CopyOnlyErr&) noexcept = default;
    CopyOnlyErr(CopyOnlyErr&&) = delete;
    CopyOnlyErr& operator=(CopyOnlyErr&&) = delete;
};

struct ImmovableErr {
    int code = 0;
    constexpr explicit ImmovableErr(int c) noexcept : code(c) {}
    ImmovableErr(const ImmovableErr&) = delete;
    ImmovableErr& operator=(const ImmovableErr&) = delete;
    ImmovableErr(ImmovableErr&&) = delete;
    ImmovableErr& operator=(ImmovableErr&&) = delete;
};

struct NoDefaultCtorErr {
    int code;
    constexpr explicit NoDefaultCtorErr(int c) noexcept : code(c) {}
};

struct ThrowingCopyErr {
    int code = 0;
    constexpr explicit ThrowingCopyErr(int c) noexcept : code(c) {}
    ThrowingCopyErr(const ThrowingCopyErr& o) noexcept(false) : code(o.code) {}
    ThrowingCopyErr& operator=(const ThrowingCopyErr& o) noexcept(false) {
        code = o.code;
        return *this;
    }
    ThrowingCopyErr(ThrowingCopyErr&&) noexcept = default;
    ThrowingCopyErr& operator=(ThrowingCopyErr&&) noexcept = default;
};

struct ConstNonTrivialErr {
    int code = 0;
    explicit ConstNonTrivialErr(int c) noexcept : code(c) {}
    ConstNonTrivialErr(const ConstNonTrivialErr& o) noexcept : code(o.code) {}
    ~ConstNonTrivialErr() noexcept {}
};

// Has noexcept const-copy ctor, but potentially-throwing non-const lvalue copy ctor.
struct NonConstThrowingCopy {
    int code = 0;
    constexpr explicit NonConstThrowingCopy(int c) noexcept : code(c) {}
    NonConstThrowingCopy(NonConstThrowingCopy& o) noexcept(false) : code(o.code) {}
    NonConstThrowingCopy(const NonConstThrowingCopy& o) noexcept : code(o.code) {}
    NonConstThrowingCopy(NonConstThrowingCopy&& o) noexcept : code(o.code) {}
};

struct MoveOnlyRvalueAdd {
    int delta;
    constexpr explicit MoveOnlyRvalueAdd(int d) noexcept : delta(d) {}
    MoveOnlyRvalueAdd(const MoveOnlyRvalueAdd&) = delete;
    MoveOnlyRvalueAdd& operator=(const MoveOnlyRvalueAdd&) = delete;
    MoveOnlyRvalueAdd(MoveOnlyRvalueAdd&&) noexcept = default;

    constexpr int operator()(int x) && noexcept { return x + delta; }
};

struct MoveOnlyRvalueAndThen {
    int mul;
    constexpr explicit MoveOnlyRvalueAndThen(int m) noexcept : mul(m) {}
    MoveOnlyRvalueAndThen(const MoveOnlyRvalueAndThen&) = delete;
    MoveOnlyRvalueAndThen(MoveOnlyRvalueAndThen&&) noexcept = default;

    constexpr Expected<int, CustomTrivialErr> operator()(int x) && noexcept {
        return x * mul;
    }
};

struct MoveOnlyRvalueOrElseVoid {
    int fallback;
    constexpr explicit MoveOnlyRvalueOrElseVoid(int f) noexcept : fallback(f) {}
    MoveOnlyRvalueOrElseVoid(const MoveOnlyRvalueOrElseVoid&) = delete;
    MoveOnlyRvalueOrElseVoid(MoveOnlyRvalueOrElseVoid&&) noexcept = default;

    constexpr Expected<void, CustomTrivialErr> operator()(CustomTrivialErr e) && noexcept {
        if (e.code == fallback) {
            return {};
        }
        return Unexpected<CustomTrivialErr>(CustomTrivialErr{e.code + 100});
    }
};

struct MoveOnlyRvalueTransformErr {
    int offset;
    constexpr explicit MoveOnlyRvalueTransformErr(int o) noexcept : offset(o) {}
    MoveOnlyRvalueTransformErr(const MoveOnlyRvalueTransformErr&) = delete;
    MoveOnlyRvalueTransformErr(MoveOnlyRvalueTransformErr&&) noexcept = default;

    constexpr CustomTrivialErr operator()(CustomTrivialErr e) && noexcept {
        return CustomTrivialErr{e.code + offset};
    }
};

struct LvalueOnlyFn {
    int bonus = 0;
    constexpr int operator()(int x) & noexcept { return x + bonus; }
};

struct RvalueVoidNullary {
    constexpr Expected<int, CustomTrivialErr> operator()() && noexcept { return 99; }
};

struct RvalueVoidTransform {
    constexpr int operator()() && noexcept { return 77; }
};

struct NonNoexceptFn {
    int operator()(int x) const noexcept(false) { return x + 1; }
};

struct NonNoexceptVoidFn {
    int operator()() const noexcept(false) { return 7; }
};

struct NonNoexceptErrFn {
    CustomTrivialErr operator()(CustomTrivialErr e) const noexcept(false) { return e; }
};

struct NonNoexceptOrElseVoidFn {
    Expected<void, CustomTrivialErr> operator()(CustomTrivialErr) const noexcept(false) {
        return {};
    }
};

struct NonNoexceptOrElseIntFn {
    Expected<int, CustomTrivialErr> operator()(CustomTrivialErr) const noexcept(false) {
        return 0;
    }
};

struct NonNoexceptAndThenIntFn {
    Expected<int, CustomTrivialErr> operator()(int x) const noexcept(false) { return x; }
};

struct NonNoexceptAndThenVoidFn {
    Expected<int, CustomTrivialErr> operator()() const noexcept(false) { return 1; }
};

// Minimal contiguous range for CTAD testing without <vector>.
template <typename T, std::size_t N>
struct MiniRange {
    T buf[N]{};
    constexpr T* data() noexcept { return buf; }
    constexpr const T* data() const noexcept { return buf; }
    constexpr std::size_t size() const noexcept { return N; }
};

// --- Static assertions: Expected<void, E> conditional copy/move/triviality (Bug #3) ---

static_assert(std::is_trivially_copyable_v<Expected<void, CustomTrivialErr>>);
static_assert(std::is_trivially_destructible_v<Expected<void, CustomTrivialErr>>);
static_assert(std::is_default_constructible_v<Expected<void, NoDefaultCtorErr>>);

static_assert(!std::is_copy_constructible_v<Expected<void, MoveOnlyTrivialErr>>);
static_assert(!std::is_copy_assignable_v<Expected<void, MoveOnlyTrivialErr>>);
static_assert(std::is_move_constructible_v<Expected<void, MoveOnlyTrivialErr>>);
static_assert(std::is_move_assignable_v<Expected<void, MoveOnlyTrivialErr>>);

static_assert(!std::is_copy_constructible_v<Expected<void, MoveOnlyNonTrivialErr>>);
static_assert(!std::is_copy_assignable_v<Expected<void, MoveOnlyNonTrivialErr>>);
static_assert(std::is_move_constructible_v<Expected<void, MoveOnlyNonTrivialErr>>);
static_assert(std::is_move_assignable_v<Expected<void, MoveOnlyNonTrivialErr>>);

static_assert(std::is_copy_constructible_v<Expected<void, CopyOnlyErr>>);
static_assert(std::is_copy_assignable_v<Expected<void, CopyOnlyErr>>);
static_assert(std::is_move_constructible_v<Expected<void, CopyOnlyErr>>);
static_assert(std::is_move_assignable_v<Expected<void, CopyOnlyErr>>);

static_assert(!std::is_copy_constructible_v<Expected<void, ImmovableErr>>);
static_assert(!std::is_copy_assignable_v<Expected<void, ImmovableErr>>);
static_assert(!std::is_move_constructible_v<Expected<void, ImmovableErr>>);
static_assert(!std::is_move_assignable_v<Expected<void, ImmovableErr>>);

// --- Static assertions: constexpr monadics, rvalue callables (Bug #4), value_or/error_or ---

constexpr int test_expected_constexpr_chain() noexcept {
    Expected<int, CustomTrivialErr> start(10);
    const auto r1 = std::move(start)
                        .and_then(MoveOnlyRvalueAndThen{3})
                        .transform(MoveOnlyRvalueAdd{5});
    if (!r1 || *r1 != 35) {
        return -1;
    }

    LvalueOnlyFn lfn{7};
    Expected<int, CustomTrivialErr> lv(1);
    const auto r2 = lv.transform(lfn);
    if (!r2 || *r2 != 8) {
        return -2;
    }

    // Expected<void, CustomTrivialErr> all 4 ref qualifiers
    Expected<void, CustomTrivialErr> ev_ok{};
    const Expected<void, CustomTrivialErr> cev_ok{};
    const auto v1 = ev_ok.and_then([]() noexcept { return Expected<int, CustomTrivialErr>(11); });
    const auto v2 = cev_ok.and_then([]() noexcept { return Expected<int, CustomTrivialErr>(12); });
    const auto v3 = Expected<void, CustomTrivialErr>{}.and_then(RvalueVoidNullary{});
    const auto v4 = std::move(cev_ok).and_then([]() noexcept { return Expected<int, CustomTrivialErr>(14); });
    if (*v1 != 11 || *v2 != 12 || *v3 != 99 || *v4 != 14) {
        return -3;
    }

    const auto t1 = ev_ok.transform([]() noexcept { return 21; });
    const auto t2 = cev_ok.transform([]() noexcept { return 22; });
    const auto t3 = Expected<void, CustomTrivialErr>{}.transform(RvalueVoidTransform{});
    const auto t4 = std::move(cev_ok).transform([]() noexcept { return 24; });
    if (*t1 != 21 || *t2 != 22 || *t3 != 77 || *t4 != 24) {
        return -4;
    }

    Expected<void, CustomTrivialErr> ev_err(unexpect, CustomTrivialErr{5});
    const Expected<void, CustomTrivialErr> cev_err(unexpect, CustomTrivialErr{6});
    const auto o1 = ev_err.or_else([](CustomTrivialErr e) noexcept {
        return Expected<void, CustomTrivialErr>(unexpect, CustomTrivialErr{e.code + 10});
    });
    const auto o2 = cev_err.or_else([](CustomTrivialErr e) noexcept {
        return Expected<void, CustomTrivialErr>(unexpect, CustomTrivialErr{e.code + 20});
    });
    const auto o3 = Expected<void, CustomTrivialErr>(unexpect, CustomTrivialErr{7})
                        .or_else(MoveOnlyRvalueOrElseVoid{7});
    const auto o4 = std::move(cev_err).or_else([](CustomTrivialErr e) noexcept {
        return Expected<void, CustomTrivialErr>(unexpect, CustomTrivialErr{e.code + 40});
    });
    if (o1.error().code != 15 || o2.error().code != 26 || !o3.has_value() || o4.error().code != 46) {
        return -5;
    }

    const auto te1 = ev_err.transform_error([](CustomTrivialErr e) noexcept {
        return CustomTrivialErr{e.code + 1};
    });
    const auto te2 = cev_err.transform_error([](CustomTrivialErr e) noexcept {
        return CustomTrivialErr{e.code + 2};
    });
    const auto te3 = Expected<void, CustomTrivialErr>(unexpect, CustomTrivialErr{3})
                         .transform_error(MoveOnlyRvalueTransformErr{30});
    const auto te4 = std::move(cev_err).transform_error([](CustomTrivialErr e) noexcept {
        return CustomTrivialErr{e.code + 4};
    });
    if (te1.error().code != 6 || te2.error().code != 8 || te3.error().code != 33 || te4.error().code != 10) {
        return -6;
    }

    // value_or<U = T> with brace-init list and error_or<G = E>
    Expected<PairVal, CustomTrivialErr> p_err(unexpect, CustomTrivialErr{9});
    if (!(p_err.value_or({10, 20}) == PairVal{10, 20})) {
        return -7;
    }
    Expected<PairVal, CustomTrivialErr> p_ok(in_place, PairVal{1, 2});
    if (!(p_ok.error_or({42}) == CustomTrivialErr{42})) {
        return -8;
    }
    if (!(p_err.error_or({42}) == CustomTrivialErr{9})) {
        return -9;
    }
    if (!(ev_ok.error_or({55}) == CustomTrivialErr{55})) {
        return -10;
    }
    if (!(ev_err.error_or({55}) == CustomTrivialErr{5})) {
        return -11;
    }

    // Status (Expected<void, Error>)
    const Status s_ok = Status::ok();
    const Status s_err(Error::busy);
    if (s_ok.error_or(Error::timeout) != Error::timeout) {
        return -12;
    }
    if (s_err.error_or(Error::timeout) != Error::busy) {
        return -13;
    }
    const auto st_chain = s_ok.and_then([]() noexcept { return Expected<int, Error>(42); });
    if (!st_chain || *st_chain != 42) {
        return -14;
    }
    return 0;
}

static_assert(test_expected_constexpr_chain() == 0);

// --- Static assertions: conditional noexcept on monadic combinators ---

constexpr auto kNothrowIntToExp = [](int x) noexcept {
    return Expected<int, CustomTrivialErr>(x);
};
constexpr auto kNothrowIntToInt = [](int x) noexcept { return x + 1; };
constexpr auto kNothrowVoidToExp = []() noexcept {
    return Expected<int, CustomTrivialErr>(1);
};
constexpr auto kNothrowVoidToInt = []() noexcept { return 1; };
constexpr auto kNothrowErrToVoidExp = [](CustomTrivialErr) noexcept {
    return Expected<void, CustomTrivialErr>{};
};
constexpr auto kNothrowErrToIntExp = [](CustomTrivialErr) noexcept {
    return Expected<int, CustomTrivialErr>(0);
};
constexpr auto kNothrowErrToErr = [](CustomTrivialErr e) noexcept { return e; };

static_assert(noexcept(std::declval<Expected<int, CustomTrivialErr>&>().and_then(kNothrowIntToExp)));
static_assert(!noexcept(std::declval<Expected<int, CustomTrivialErr>&>().and_then(NonNoexceptAndThenIntFn{})));
static_assert(noexcept(std::declval<Expected<int, CustomTrivialErr>&>().transform(kNothrowIntToInt)));
static_assert(!noexcept(std::declval<Expected<int, CustomTrivialErr>&>().transform(NonNoexceptFn{})));
static_assert(noexcept(std::declval<Expected<int, CustomTrivialErr>&>().or_else(kNothrowErrToIntExp)));
static_assert(!noexcept(std::declval<Expected<int, CustomTrivialErr>&>().or_else(NonNoexceptOrElseIntFn{})));
static_assert(noexcept(std::declval<Expected<int, CustomTrivialErr>&>().transform_error(kNothrowErrToErr)));
static_assert(!noexcept(std::declval<Expected<int, CustomTrivialErr>&>().transform_error(NonNoexceptErrFn{})));

static_assert(noexcept(std::declval<const Expected<void, CustomTrivialErr>&>().and_then(kNothrowVoidToExp)));
static_assert(!noexcept(std::declval<const Expected<void, CustomTrivialErr>&>().and_then(NonNoexceptAndThenVoidFn{})));
static_assert(noexcept(std::declval<const Expected<void, CustomTrivialErr>&>().transform(kNothrowVoidToInt)));
static_assert(!noexcept(std::declval<const Expected<void, CustomTrivialErr>&>().transform(NonNoexceptVoidFn{})));
static_assert(noexcept(std::declval<const Expected<void, CustomTrivialErr>&>().or_else(kNothrowErrToVoidExp)));
static_assert(!noexcept(std::declval<const Expected<void, CustomTrivialErr>&>().or_else(NonNoexceptOrElseVoidFn{})));
static_assert(noexcept(std::declval<const Expected<void, CustomTrivialErr>&>().transform_error(kNothrowErrToErr)));
static_assert(!noexcept(std::declval<const Expected<void, CustomTrivialErr>&>().transform_error(NonNoexceptErrFn{})));

static_assert(!noexcept(std::declval<const Expected<int, ThrowingCopyErr>&>().transform(kNothrowIntToInt)));
static_assert(!noexcept(std::declval<const Expected<void, ThrowingCopyErr>&>().transform(kNothrowVoidToInt)));

// Regression: &-qualified combinators must evaluate noexcept using E& / T& (not const E& / const T&)
constexpr auto kNctAndThenInt = [](NonConstThrowingCopy v) noexcept {
    return Expected<int, NonConstThrowingCopy>(v.code);
};
constexpr auto kNctTransformInt = [](NonConstThrowingCopy v) noexcept { return v.code; };
constexpr auto kNctOrElseInt = [](NonConstThrowingCopy) noexcept {
    return Expected<NonConstThrowingCopy, NonConstThrowingCopy>(in_place, 0);
};
constexpr auto kNctTransformErrInt = [](NonConstThrowingCopy e) noexcept { return e.code; };
constexpr auto kNctVoidAndThen = []() noexcept {
    return Expected<int, NonConstThrowingCopy>(1);
};
constexpr auto kNctVoidTransform = []() noexcept { return 1; };

static_assert(!noexcept(std::declval<Expected<NonConstThrowingCopy, NonConstThrowingCopy>&>().and_then(kNctAndThenInt)));
static_assert(noexcept(std::declval<const Expected<NonConstThrowingCopy, NonConstThrowingCopy>&>().and_then(kNctAndThenInt)));
static_assert(!noexcept(std::declval<Expected<NonConstThrowingCopy, NonConstThrowingCopy>&>().transform(kNctTransformInt)));
static_assert(noexcept(std::declval<const Expected<NonConstThrowingCopy, NonConstThrowingCopy>&>().transform(kNctTransformInt)));
static_assert(!noexcept(std::declval<Expected<NonConstThrowingCopy, NonConstThrowingCopy>&>().or_else(kNctOrElseInt)));
static_assert(noexcept(std::declval<const Expected<NonConstThrowingCopy, NonConstThrowingCopy>&>().or_else(kNctOrElseInt)));
static_assert(!noexcept(std::declval<Expected<NonConstThrowingCopy, NonConstThrowingCopy>&>().transform_error(kNctTransformErrInt)));
static_assert(noexcept(std::declval<const Expected<NonConstThrowingCopy, NonConstThrowingCopy>&>().transform_error(kNctTransformErrInt)));
static_assert(!noexcept(std::declval<Expected<void, NonConstThrowingCopy>&>().and_then(kNctVoidAndThen)));
static_assert(noexcept(std::declval<const Expected<void, NonConstThrowingCopy>&>().and_then(kNctVoidAndThen)));
static_assert(!noexcept(std::declval<Expected<void, NonConstThrowingCopy>&>().transform(kNctVoidTransform)));
static_assert(noexcept(std::declval<const Expected<void, NonConstThrowingCopy>&>().transform(kNctVoidTransform)));

constexpr auto kStAndThenNoexcept = []() noexcept { return Expected<int, Error>(1); };
constexpr auto kStAndThenThrow = []() noexcept(false) { return Expected<int, Error>(1); };
constexpr auto kStTransformNoexcept = []() noexcept { return 1; };
constexpr auto kStTransformThrow = []() noexcept(false) { return 1; };
constexpr auto kStOrElseNoexcept = [](Error) noexcept { return Status::ok(); };
constexpr auto kStOrElseThrow = [](Error) noexcept(false) { return Status::ok(); };
constexpr auto kStTransformErrNoexcept = [](Error e) noexcept { return e; };
constexpr auto kStTransformErrThrow = [](Error e) noexcept(false) { return e; };

static_assert(noexcept(std::declval<const Status&>().and_then(kStAndThenNoexcept)));
static_assert(!noexcept(std::declval<const Status&>().and_then(kStAndThenThrow)));
static_assert(noexcept(std::declval<const Status&>().transform(kStTransformNoexcept)));
static_assert(!noexcept(std::declval<const Status&>().transform(kStTransformThrow)));
static_assert(noexcept(std::declval<const Status&>().or_else(kStOrElseNoexcept)));
static_assert(!noexcept(std::declval<const Status&>().or_else(kStOrElseThrow)));
static_assert(noexcept(std::declval<const Status&>().transform_error(kStTransformErrNoexcept)));
static_assert(!noexcept(std::declval<const Status&>().transform_error(kStTransformErrThrow)));

// --- Static assertions: Span CTAD, const iterators, zero-UB slicing ---

constexpr int test_span_constexpr() noexcept {
    int raw[5] = {10, 20, 30, 40, 50};
    Span s_arr(raw);
    static_assert(std::is_same_v<decltype(s_arr), Span<int, 5>>);

    const int craw[3] = {1, 2, 3};
    Span s_carr(craw);
    static_assert(std::is_same_v<decltype(s_carr), Span<const int, 3>>);

    std::array<int, 4> a{1, 2, 3, 4};
    Span s_std_arr(a);
    static_assert(std::is_same_v<decltype(s_std_arr), Span<int, 4>>);

    const std::array<int, 4> ca{5, 6, 7, 8};
    Span s_cstd_arr(ca);
    static_assert(std::is_same_v<decltype(s_cstd_arr), Span<const int, 4>>);

    Span s_ptr_n(raw, std::size_t{3});
    static_assert(std::is_same_v<decltype(s_ptr_n), Span<int>>);

    Span s_ptr_pair(raw + 1, raw + 4);
    static_assert(std::is_same_v<decltype(s_ptr_pair), Span<int>>);

    MiniRange<int, 3> mr{{7, 8, 9}};
    Span s_mr(mr);
    static_assert(std::is_same_v<decltype(s_mr), Span<int>>);

    const MiniRange<int, 3> cmr{{7, 8, 9}};
    Span s_cmr(cmr);
    static_assert(std::is_same_v<decltype(s_cmr), Span<const int>>);

    auto cs = s_arr.as_const();
    static_assert(std::is_same_v<decltype(cs), Span<const int, 5>>);
    if (*cs.cbegin() != 10 || *(cs.cend() - 1) != 50) {
        return -1;
    }
    if (*cs.crbegin() != 50 || *(cs.crend() - 1) != 10) {
        return -2;
    }

    if (s_arr.try_at(2) == nullptr || *s_arr.try_at(2) != 30) {
        return -3;
    }
    if (s_arr.try_at(5) != nullptr || s_arr.try_at(999) != nullptr) {
        return -4;
    }

    if (s_arr.clamped_first(0).size() != 0u || s_arr.clamped_first(100).size() != 5u) {
        return -5;
    }
    auto cf = s_arr.clamped_first(2);
    if (cf.size() != 2u || cf[0] != 10 || cf[1] != 20) {
        return -6;
    }

    if (s_arr.clamped_last(0).size() != 0u || s_arr.clamped_last(100).size() != 5u) {
        return -7;
    }
    auto cl = s_arr.clamped_last(2);
    if (cl.size() != 2u || cl[0] != 40 || cl[1] != 50) {
        return -8;
    }

    if (!s_arr.clamped_subspan(5).empty() || !s_arr.clamped_subspan(99, 10).empty()) {
        return -9;
    }
    auto sub = s_arr.clamped_subspan(2, 10);
    if (sub.size() != 3u || sub[0] != 30 || sub[2] != 50) {
        return -10;
    }
    if (!s_arr.clamped_subspan(2, 0).empty()) {
        return -11;
    }
    Span<int> empty_sp{};
    if (!empty_sp.clamped_first(3).empty() || !empty_sp.clamped_last(3).empty() ||
        !empty_sp.clamped_subspan(0, 3).empty()) {
        return -12;
    }
    return 0;
}

static_assert(test_span_constexpr() == 0);

// --- Static assertions: TraceEventFlags, names, TraceEventView, TraceFilter ---

static_assert(std::is_aggregate_v<TraceFilter>);
static_assert(sizeof(TraceEventView) == sizeof(void*));
static_assert(std::is_trivially_copyable_v<TraceEventView>);

constexpr bool cstr_eq(const char* a, const char* b) noexcept {
    while (*a != '\0' && *b != '\0') {
        if (*a != *b) {
            return false;
        }
        ++a;
        ++b;
    }
    return *a == *b;
}

static_assert(cstr_eq(trace_event_kind_name(TraceEventKind::enqueued), "enqueued"));
static_assert(cstr_eq(trace_event_kind_name(TraceEventKind::fast_grant), "fast_grant"));
static_assert(cstr_eq(trace_event_kind_name(static_cast<TraceEventKind>(250u)), "unknown"));

static_assert(cstr_eq(trace_primitive_name(TracePrimitive::gate), "gate"));
static_assert(cstr_eq(trace_primitive_name(TracePrimitive::timer), "timer"));
static_assert(cstr_eq(trace_primitive_name(static_cast<TracePrimitive>(250u)), "unknown"));

static_assert(cstr_eq(wait_reason_name(WaitReason::none), "none"));
static_assert(cstr_eq(wait_reason_name(WaitReason::committer_reorder_gap), "committer_reorder_gap"));
static_assert(cstr_eq(wait_reason_name(static_cast<WaitReason>(250u)), "unknown"));

static_assert(cstr_eq(wake_reason_name(WakeReason::op_cancel_unblock), "op_cancel_unblock"));
static_assert(cstr_eq(wake_reason_name(static_cast<WakeReason>(250u)), "unknown"));

static_assert(cstr_eq(trace_cancel_source_name(TraceCancelSource::op_cancel_api), "op_cancel_api"));
static_assert(cstr_eq(trace_cancel_source_name(TraceCancelSource::group_destroy_cleanup),
                      "group_destroy_cleanup"));
static_assert(cstr_eq(trace_cancel_source_name(static_cast<TraceCancelSource>(250u)), "unknown"));

static_assert(has_flag(TraceEventFlags::fast_path | TraceEventFlags::token_mode,
                       TraceEventFlags::token_mode));
static_assert(!has_flag(TraceEventFlags::fast_path, TraceEventFlags::sync_waiter));

constexpr bool test_trace_view_filter_constexpr() noexcept {
    slc_trace_event_t raw{};
    raw.event_seq = 12u;
    raw.ts_ns = 345u;
    raw.ticket_id = 77u;
    raw.cause_id = 88u;
    raw.trace_id = UINT64_C(0x123456789ABCDEF0);
    raw.obj_id = 5u;
    raw.group_id = 9u;
    raw.ordinal = UINT32_MAX;
    raw.status_code = SLC_ERR_CANCELLED;
    raw.kind = SLC_TRACE_EV_CANCELLED;
    raw.primitive = SLC_TRACE_PRIM_GATE;
    raw.wait_reason = SLC_WAIT_REASON_GATE_BUDGET;
    raw.wake_reason = SLC_WAKE_REASON_OP_CANCEL_UNBLOCK;
    raw.cancel_source = SLC_CANCEL_SRC_OP_CANCEL_API;
    raw.lane_cls = SLC_LANE_SLOW;
    raw.prio = SLC_PRIO_P1_COMPUTE;
    raw.flags = SLC_TRACE_FLAG_ORD64_IN_TRACE_ID | SLC_TRACE_FLAG_SYNC_WAITER;

    const TraceEventView v(raw);
    if (!v.valid() || v.exact_ordinal64() != UINT64_C(0x123456789ABCDEF0)) {
        return false;
    }
    if (!v.has_flag(TraceEventFlags::sync_waiter) || v.has_flag(TraceEventFlags::fast_path)) {
        return false;
    }
    if (!v.has_lane_class() || v.lane_class() != LaneClass::slow) {
        return false;
    }
    if (!v.has_priority() || v.priority() != Priority::p1_compute) {
        return false;
    }
    if (v.status().error() != Error::cancelled) {
        return false;
    }
    if (!cstr_eq(v.kind_name(), "cancelled") || !cstr_eq(v.primitive_name(), "gate")) {
        return false;
    }

    TraceFilter f{};
    f.ticket_id = 77u;
    f.cause_id = 88u;
    f.obj_id = 5u;
    f.group_id = 9u;
    f.kind_mask = trace_kind_bit(TraceEventKind::cancelled);
    f.primitive_mask = trace_primitive_bit(TracePrimitive::gate);
    f.errors_only = true;
    if (!f.matches(v)) {
        return false;
    }
    f.errors_only = false;
    f.obj_id = 6u;
    if (f.matches(v)) {
        return false;
    }
    TraceEventView null_view{};
    return !null_view.valid() && !f.matches(null_view) && !null_view.has_lane_class() &&
           !null_view.has_priority();
}

static_assert(test_trace_view_filter_constexpr());

static void noop_gate_cb(void* ctx, slc_err_t ec, slc_lease_token_t) noexcept {
    auto* out = static_cast<slc_err_t*>(ctx);
    if (out != nullptr) {
        *out = ec;
    }
}

static void noop_work(uint32_t, void*, void*) noexcept {}

} // namespace

int main(int argc, char** argv) {
    bool require_measured = false;
    for (int i = 1; i < argc; ++i) {
        if (std::strcmp(argv[i], "--require-measured") == 0) {
            require_measured = true;
        }
    }

    // Verify runtime behavior of MoveOnlyNonTrivialErr Expected<void, E>
    {
        Expected<void, MoveOnlyNonTrivialErr> e1(unexpect, 42);
        M1_CHECK(!e1.has_value() && e1.error().code == 42);
        Expected<void, MoveOnlyNonTrivialErr> e2(std::move(e1));
        M1_CHECK(!e2.has_value() && e2.error().code == 42);
        Expected<void, MoveOnlyNonTrivialErr> e3{};
        e3 = std::move(e2);
        M1_CHECK(!e3.has_value() && e3.error().code == 42);
        Expected<void, MoveOnlyNonTrivialErr> ok_e{};
        e3 = std::move(ok_e);
        M1_CHECK(e3.has_value());
    }

    // Regression: Expected<void, const NonTrivialErr> copy & move construction
    {
        Expected<void, const ConstNonTrivialErr> ce1(unexpect, 77);
        Expected<void, const ConstNonTrivialErr> ce2(ce1);
        Expected<void, const ConstNonTrivialErr> ce3(std::move(ce2));
        M1_CHECK(!ce1.has_value() && ce1.error().code == 77);
        M1_CHECK(!ce3.has_value() && ce3.error().code == 77);
        Expected<void, const ConstNonTrivialErr> cok{};
        Expected<void, const ConstNonTrivialErr> cok2(cok);
        M1_CHECK(cok2.has_value());
    }

    // Verify non-constexpr as_bytes / as_writable_bytes
    {
        std::array<uint32_t, 2> words{0x11223344u, 0x55667788u};
        Span s(words);
        auto wb = as_writable_bytes(s);
        M1_CHECK(wb.size() == sizeof(words));
        auto rb = as_bytes(s.as_const());
        M1_CHECK(rb.size() == sizeof(words));
#if SLUICE_CXX_HAS_STD_SPAN
        std::span<uint32_t, 2> std_sp(words);
        Span from_std(std_sp);
        static_assert(std::is_same_v<decltype(from_std), Span<uint32_t, 2>>);
        M1_CHECK(from_std.data() == words.data());
#endif
    }

    // Verify for_each_trace_event & copy_matching_trace_events truncation
    {
        std::array<slc_trace_event_t, 3> src{};
        src[0].kind = SLC_TRACE_EV_ENQUEUED;
        src[0].trace_id = 10u;
        src[1].kind = SLC_TRACE_EV_CANCELLED;
        src[1].trace_id = 20u;
        src[1].status_code = SLC_ERR_CANCELLED;
        src[2].kind = SLC_TRACE_EV_CANCELLED;
        src[2].trace_id = 30u;
        src[2].status_code = SLC_ERR_TIMEOUT;

        TraceFilter err_filter{};
        err_filter.errors_only = true;
        std::size_t visited = 0u;
        const std::size_t cnt = for_each_trace_event(
            Span<const slc_trace_event_t>(src.data(), src.size()),
            err_filter,
            [&](TraceEventView ev) noexcept {
                ++visited;
                M1_CHECK(ev.status_code() < 0);
            });
        M1_CHECK(cnt == 2u && visited == 2u);

        std::array<slc_trace_event_t, 1> dst{};
        const std::size_t copied = copy_matching_trace_events(
            Span<const slc_trace_event_t>(src.data(), src.size()),
            Span<slc_trace_event_t>(dst.data(), dst.size()),
            err_filter);
        M1_CHECK(copied == 1u && dst[0].trace_id == 20u);
    }

    // Real Engine + TraceRing + alloc_interpose zero-allocation verification
    const bool interpose_active = sluice_test_alloc_interpose_active() != 0;
    if (require_measured) {
        M1_CHECK(interpose_active);
    }

    EngineConfig ecfg{};
    ecfg.compute_threads = 2u;
    ecfg.trace_ring_capacity = 256u;
    ecfg.trace_init_mask = TraceMask::all;
    auto eng_r = Engine::create(ecfg);
    M1_CHECK(eng_r.has_value());
    Engine eng = std::move(*eng_r);

    auto g_r = ByteGate::create(eng, 100, 0, false);
    M1_CHECK(g_r.has_value());
    ByteGate gate = std::move(*g_r);
    auto g_hold = gate.try_acquire(LaneClass::fast, 100);
    M1_CHECK(g_hold.has_value());

    std::array<slc_trace_event_t, 64> scratch{};
    TaskNode node{};

    // Warm up workers and main-thread TLS before measuring malloc count
    {
        (void)current_thread_context();
        std::atomic<int> ready{0};
        std::atomic<bool> go{false};
        struct BarrierCtx { std::atomic<int>* r; std::atomic<bool>* g; } bctx{&ready, &go};
        auto barrier_fn = [](uint32_t, void*, void* raw) noexcept {
            auto* b = static_cast<BarrierCtx*>(raw);
            b->r->fetch_add(1, std::memory_order_release);
            while (!b->g->load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
        };
        auto wg_r = TaskGroup::create(eng, LaneClass::fast, 0u);
        M1_CHECK(wg_r.has_value());
        M1_CHECK(wg_r->submit_raw(0u, Priority::p1_compute, +barrier_fn, &bctx, nullptr).has_value());
        M1_CHECK(wg_r->submit_raw(1u, Priority::p1_compute, +barrier_fn, &bctx, nullptr).has_value());
        while (ready.load(std::memory_order_acquire) < 2) {
            std::this_thread::yield();
        }
        go.store(true, std::memory_order_release);
        M1_CHECK(wg_r->seal().has_value());
        M1_CHECK(wg_r->wait_sync().has_value());
        M1_CHECK(wg_r->close().has_value());
        (void)eng.drain_trace(Span<slc_trace_event_t>(scratch.data(), scratch.size()));
    }

    const uint64_t allocs_before = sluice_test_malloc_calls();

    constexpr uint64_t kTraceId = UINT64_C(0xA5A50000DEADBEEF);
    std::atomic<bool> node_done{false};
    auto mark_node_done = [](void* raw) noexcept {
        static_cast<std::atomic<bool>*>(raw)->store(true, std::memory_order_release);
    };
    M1_CHECK(eng.post_node_raw(node, Priority::p1_compute, LaneClass::fast,
                               &noop_work, &node_done, +mark_node_done).has_value());

    OpAttrs attrs{};
    attrs.trace_id = kTraceId;
    slc_op_attrs_t raw_attrs{};
    M1_CHECK(attrs.to_raw(raw_attrs).has_value());
    slc_op_storage_t storage{};
    slc_err_t cb_ec = SLC_OK;
    slc_lease_token_t lease2 = 0u;
    slc_op_t op = nullptr;
    M1_CHECK(slc_gate_acquire_async_ex(gate.native_handle(), nullptr, 11u,
                                       SLC_LANE_FAST, 50, &raw_attrs, &storage,
                                       &noop_gate_cb, &cb_ec, &lease2, &op) == SLC_PENDING);
    M1_CHECK(slc_op_cancel(op));
    M1_CHECK(cb_ec == SLC_ERR_CANCELLED);

    // Wait for the posted TaskNode to finish (destroy_ctx runs strictly after
    // worker trace_emit) so the worker cannot create a TRANSIENT_GAP ahead of
    // the gate trace events or emit late events after draining.
    while (!node_done.load(std::memory_order_acquire)) {
        std::this_thread::yield();
    }

    // Non-destructive query must report buffered events without consuming them
    auto q0 = eng.query_trace_status();
    M1_CHECK(q0.has_value());
    M1_CHECK(q0->count == 0u);
    M1_CHECK(q0->has_more());
    M1_CHECK(q0->dropped_total == 0u);

    TraceFilter filter{};
    filter.trace_id = kTraceId;
    filter.primitive_mask = trace_primitive_bit(TracePrimitive::gate);

    std::size_t matched_cb = 0u;
    bool saw_waiting = false;
    bool saw_cancelled = false;
    auto df = eng.drain_trace_filtered(
        Span<slc_trace_event_t>(scratch.data(), scratch.size()),
        filter,
        [&](TraceEventView ev) noexcept {
            ++matched_cb;
            if (ev.kind() == TraceEventKind::waiting &&
                ev.wait_reason() == WaitReason::gate_budget &&
                std::strcmp(ev.wait_reason_name(), "gate_budget") == 0) {
                saw_waiting = true;
            }
            if (ev.kind() == TraceEventKind::cancelled &&
                ev.status().error() == Error::cancelled &&
                ev.cancel_source() == TraceCancelSource::op_cancel_api &&
                std::strcmp(ev.cancel_source_name(), "op_cancel_api") == 0) {
                saw_cancelled = true;
            }
        });
    M1_CHECK(df.has_value());
    M1_CHECK(df->count == matched_cb && matched_cb >= 2u);
    M1_CHECK(df->dropped_total == 0u);

    const uint64_t allocs_after = sluice_test_malloc_calls();
    if (interpose_active) {
        M1_CHECK(allocs_after == allocs_before);
    }

    M1_CHECK(saw_waiting);
    M1_CHECK(saw_cancelled);

    // Drain any remaining batches if ring exceeded scratch size
    while (df && df->has_more()) {
        df = eng.drain_trace(Span<slc_trace_event_t>(scratch.data(), scratch.size()));
        M1_CHECK(df.has_value());
    }
    auto q1 = eng.query_trace_status();
    M1_CHECK(q1.has_value() && !q1->has_more());

    M1_CHECK(g_hold->reset().has_value());
    M1_CHECK(gate.close().has_value());
    M1_CHECK(eng.close().has_value());

    std::printf("test_v08_m1_cxx_modern passed (alloc_interpose=%d, matched=%zu, zero_alloc=%s)\n",
                interpose_active ? 1 : 0, matched_cb,
                interpose_active ? "MEASURED" : "SKIP");
    return 0;
}
