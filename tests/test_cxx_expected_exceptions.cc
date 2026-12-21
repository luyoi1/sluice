#include <sluice/cxx/expected.hpp>

#include <cstdio>
#include <cstdlib>
#include <type_traits>
#include <utility>

#define EXC_CHECK(cond)                                                          \
    do {                                                                         \
        if (!(cond)) {                                                           \
            std::fprintf(stderr, "EXC CHECK FAILED at %s:%d: %s\n", __FILE__,    \
                         __LINE__, #cond);                                       \
            std::abort();                                                        \
        }                                                                        \
    } while (0)

namespace {

using namespace sluice::cxx;

struct TestFailure {};

struct Counters {
    int ctors = 0;
    int dtors = 0;
    int live = 0;
};

struct ThrowingValue {
    Counters* c = nullptr;
    int id = 0;
    bool throw_on_copy = false;
    bool throw_on_move = false;

    explicit ThrowingValue(Counters* counters, int v, bool tc = false, bool tm = false)
        : c(counters), id(v), throw_on_copy(tc), throw_on_move(tm) {
        if (v < 0) {
            throw TestFailure{};
        }
        c->ctors += 1;
        c->live += 1;
    }

    ThrowingValue(const ThrowingValue& other)
        : c(other.c), id(other.id), throw_on_copy(other.throw_on_copy), throw_on_move(other.throw_on_move) {
        if (other.throw_on_copy) {
            throw TestFailure{};
        }
        c->ctors += 1;
        c->live += 1;
    }

    ThrowingValue(ThrowingValue&& other)
        : c(other.c), id(other.id), throw_on_copy(other.throw_on_copy), throw_on_move(other.throw_on_move) {
        if (other.throw_on_move) {
            throw TestFailure{};
        }
        c->ctors += 1;
        c->live += 1;
    }

    ThrowingValue& operator=(const ThrowingValue&) = default;
    ThrowingValue& operator=(ThrowingValue&&) = default;

    ~ThrowingValue() {
        c->dtors += 1;
        c->live -= 1;
    }
};

struct ThrowingError {
    Counters* c = nullptr;
    int code = 0;
    bool throw_on_copy = false;
    bool throw_on_move = false;

    explicit ThrowingError(Counters* counters, int e, bool tc = false, bool tm = false)
        : c(counters), code(e), throw_on_copy(tc), throw_on_move(tm) {
        c->ctors += 1;
        c->live += 1;
    }

    ThrowingError(const ThrowingError& other)
        : c(other.c), code(other.code), throw_on_copy(other.throw_on_copy), throw_on_move(other.throw_on_move) {
        if (other.throw_on_copy) {
            throw TestFailure{};
        }
        c->ctors += 1;
        c->live += 1;
    }

    ThrowingError(ThrowingError&& other)
        : c(other.c), code(other.code), throw_on_copy(other.throw_on_copy), throw_on_move(other.throw_on_move) {
        if (other.throw_on_move) {
            throw TestFailure{};
        }
        c->ctors += 1;
        c->live += 1;
    }

    ThrowingError& operator=(const ThrowingError&) = default;
    ThrowingError& operator=(ThrowingError&&) = default;

    ~ThrowingError() {
        c->dtors += 1;
        c->live -= 1;
    }
};

struct ThrowCtorNothrowMove {
    Counters* c = nullptr;
    int id = 0;

    explicit ThrowCtorNothrowMove(Counters* counters, int v)
        : c(counters), id(v) {
        if (v < 0) {
            throw TestFailure{};
        }
        c->ctors += 1;
        c->live += 1;
    }

    ThrowCtorNothrowMove(const ThrowCtorNothrowMove& other) noexcept
        : c(other.c), id(other.id) {
        c->ctors += 1;
        c->live += 1;
    }

    ThrowCtorNothrowMove(ThrowCtorNothrowMove&& other) noexcept
        : c(other.c), id(other.id) {
        other.id = -999;
        c->ctors += 1;
        c->live += 1;
    }

    ThrowCtorNothrowMove& operator=(const ThrowCtorNothrowMove&) noexcept = default;
    ThrowCtorNothrowMove& operator=(ThrowCtorNothrowMove&&) noexcept = default;

    ~ThrowCtorNothrowMove() noexcept {
        c->dtors += 1;
        c->live -= 1;
    }
};

struct NonMovableThrowCtor {
    NonMovableThrowCtor(int v) {
        if (v < 0) {
            throw TestFailure{};
        }
    }
    NonMovableThrowCtor(NonMovableThrowCtor&&) = delete;
};

template <typename Exp, typename... Args>
struct has_emplace_with {
    template <typename E>
    static auto test(int) -> decltype(std::declval<E&>().emplace(std::declval<Args>()...), std::true_type{});
    template <typename>
    static std::false_type test(...);
    static constexpr bool value = decltype(test<Exp>(0))::value;
};

static_assert(!has_emplace_with<Expected<NonMovableThrowCtor, int>, int>::value,
              "Expected::emplace must be disabled when ctor can throw and type is not nothrow move constructible");
static_assert(!has_emplace_with<Expected<ThrowingValue, int>, Counters*, int>::value,
              "Expected::emplace must be disabled when ctor can throw and move ctor can throw");
static_assert(has_emplace_with<Expected<ThrowCtorNothrowMove, int>, Counters*, int>::value,
              "Expected::emplace is enabled when ctor can throw and move ctor is nothrow");

void test_copy_ctor_throws_no_spurious_dtor() {
    // 1. Value branch copy ctor throws -> 0 dtors of unconstructed target val_ or err_
    {
        Counters vc{};
        Counters ec{};
        {
            Expected<ThrowingValue, ThrowingError> src(in_place, &vc, 11, true, false);
            bool caught = false;
            try {
                Expected<ThrowingValue, ThrowingError> dst(src);
                (void)dst;
            } catch (const TestFailure&) {
                caught = true;
            }
            EXC_CHECK(caught);
            EXC_CHECK(vc.ctors == 1 && vc.dtors == 0 && vc.live == 1);
            EXC_CHECK(ec.ctors == 0 && ec.dtors == 0 && ec.live == 0);
        }
        EXC_CHECK(vc.ctors == 1 && vc.dtors == 1 && vc.live == 0);
        EXC_CHECK(ec.ctors == 0 && ec.dtors == 0 && ec.live == 0);
    }

    // 2. Error branch copy ctor throws -> 0 dtors of unconstructed target err_ or val_
    {
        Counters vc{};
        Counters ec{};
        {
            Expected<ThrowingValue, ThrowingError> src(unexpect, &ec, 22, true, false);
            bool caught = false;
            try {
                Expected<ThrowingValue, ThrowingError> dst(src);
                (void)dst;
            } catch (const TestFailure&) {
                caught = true;
            }
            EXC_CHECK(caught);
            EXC_CHECK(vc.ctors == 0 && vc.dtors == 0 && vc.live == 0);
            EXC_CHECK(ec.ctors == 1 && ec.dtors == 0 && ec.live == 1);
        }
        EXC_CHECK(vc.ctors == 0 && vc.dtors == 0 && vc.live == 0);
        EXC_CHECK(ec.ctors == 1 && ec.dtors == 1 && ec.live == 0);
    }
}

void test_move_ctor_throws_no_spurious_dtor() {
    // 1. Value branch move ctor throws -> 0 dtors of unconstructed target
    {
        Counters vc{};
        Counters ec{};
        {
            Expected<ThrowingValue, ThrowingError> src(in_place, &vc, 33, false, true);
            bool caught = false;
            try {
                Expected<ThrowingValue, ThrowingError> dst(std::move(src));
                (void)dst;
            } catch (const TestFailure&) {
                caught = true;
            }
            EXC_CHECK(caught);
            EXC_CHECK(vc.ctors == 1 && vc.dtors == 0 && vc.live == 1);
            EXC_CHECK(ec.ctors == 0 && ec.dtors == 0 && ec.live == 0);
        }
        EXC_CHECK(vc.ctors == 1 && vc.dtors == 1 && vc.live == 0);
    }

    // 2. Error branch move ctor throws -> 0 dtors of unconstructed target
    {
        Counters vc{};
        Counters ec{};
        {
            Expected<ThrowingValue, ThrowingError> src(unexpect, &ec, 44, false, true);
            bool caught = false;
            try {
                Expected<ThrowingValue, ThrowingError> dst(std::move(src));
                (void)dst;
            } catch (const TestFailure&) {
                caught = true;
            }
            EXC_CHECK(caught);
            EXC_CHECK(vc.ctors == 0 && vc.dtors == 0 && vc.live == 0);
            EXC_CHECK(ec.ctors == 1 && ec.dtors == 0 && ec.live == 1);
        }
        EXC_CHECK(ec.ctors == 1 && ec.dtors == 1 && ec.live == 0);
    }
}

void test_emplace_throws_preserves_previous_member() {
    // 1. Value branch already active: emplace throws -> old value stays alive and intact!
    {
        Counters vc{};
        Counters ec{};
        {
            Expected<ThrowCtorNothrowMove, ThrowingError> exp(in_place, &vc, 77);
            bool caught = false;
            try {
                exp.emplace(&vc, -1);
            } catch (const TestFailure&) {
                caught = true;
            }
            EXC_CHECK(caught);
            EXC_CHECK(exp.has_value() && exp->id == 77);
            EXC_CHECK(vc.ctors == 1 && vc.dtors == 0 && vc.live == 1);
            EXC_CHECK(ec.ctors == 0 && ec.dtors == 0 && ec.live == 0);

            // Succeeding emplace on value branch replaces 77 -> 88 cleanly
            auto& ref = exp.emplace(&vc, 88);
            EXC_CHECK(exp.has_value() && ref.id == 88 && exp->id == 88);
            EXC_CHECK(vc.live == 1);
        }
        EXC_CHECK(vc.ctors == vc.dtors && vc.live == 0);
        EXC_CHECK(ec.ctors == 0 && ec.dtors == 0 && ec.live == 0);
    }

    // 2. Error branch active: emplace throws -> old error stays alive and intact!
    {
        Counters vc{};
        Counters ec{};
        {
            Expected<ThrowCtorNothrowMove, ThrowingError> exp(unexpect, &ec, 55);
            bool caught = false;
            try {
                exp.emplace(&vc, -1);
            } catch (const TestFailure&) {
                caught = true;
            }
            EXC_CHECK(caught);
            EXC_CHECK(!exp.has_value() && exp.error().code == 55);
            EXC_CHECK(vc.ctors == 0 && vc.dtors == 0 && vc.live == 0);
            EXC_CHECK(ec.ctors == 1 && ec.dtors == 0 && ec.live == 1);

            // Succeeding emplace transitions error -> value cleanly
            auto& ref = exp.emplace(&vc, 99);
            EXC_CHECK(exp.has_value() && ref.id == 99);
            EXC_CHECK(ec.ctors == 1 && ec.dtors == 1 && ec.live == 0);
            EXC_CHECK(vc.live == 1);
        }
        EXC_CHECK(vc.ctors == vc.dtors && vc.live == 0);
        EXC_CHECK(ec.ctors == ec.dtors && ec.live == 0);
    }
}

void test_equality_conditional_noexcept_and_member_invoke() {
    struct ThrowingEq {
        int v = 0;
        bool should_throw = false;
        bool operator==(const ThrowingEq& o) const {
            if (should_throw || o.should_throw) {
                throw TestFailure{};
            }
            return v == o.v;
        }
    };
    struct NothrowEq {
        int v = 0;
        bool operator==(const NothrowEq& o) const noexcept { return v == o.v; }
    };

    static_assert(noexcept(Unexpected<NothrowEq>{NothrowEq{1}} == Unexpected<NothrowEq>{NothrowEq{1}}));
    static_assert(!noexcept(Unexpected<ThrowingEq>{ThrowingEq{1}} == Unexpected<ThrowingEq>{ThrowingEq{1}}));
    static_assert(!noexcept(Expected<ThrowingEq, NothrowEq>{in_place, ThrowingEq{1}} ==
                            Expected<ThrowingEq, NothrowEq>{in_place, ThrowingEq{1}}));
    static_assert(!noexcept(Expected<void, ThrowingEq>{} == Expected<void, ThrowingEq>{}));

    // 1. Unexpected::operator== propagates exception instead of std::terminate
    {
        Unexpected<ThrowingEq> u1(ThrowingEq{1, true});
        Unexpected<ThrowingEq> u2(ThrowingEq{1, false});
        bool caught = false;
        try {
            (void)(u1 == u2);
        } catch (const TestFailure&) {
            caught = true;
        }
        EXC_CHECK(caught);
    }

    // 2. Expected<T, E>::operator== propagates exception on value and error branches
    {
        Expected<ThrowingEq, int> e1(in_place, ThrowingEq{1, true});
        Expected<ThrowingEq, int> e2(in_place, ThrowingEq{1, false});
        bool caught_val = false;
        try {
            (void)(e1 == e2);
        } catch (const TestFailure&) {
            caught_val = true;
        }
        EXC_CHECK(caught_val);

        Expected<int, ThrowingEq> err1(unexpect, ThrowingEq{2, true});
        Expected<int, ThrowingEq> err2(unexpect, ThrowingEq{2, false});
        bool caught_err = false;
        try {
            (void)(err1 != err2);
        } catch (const TestFailure&) {
            caught_err = true;
        }
        EXC_CHECK(caught_err);
    }

    // 3. Expected<void, E>::operator== propagates exception on error branch
    {
        Expected<void, ThrowingEq> v1(unexpect, ThrowingEq{3, true});
        Expected<void, ThrowingEq> v2(unexpect, ThrowingEq{3, false});
        bool caught = false;
        try {
            (void)(v1 == v2);
        } catch (const TestFailure&) {
            caught = true;
        }
        EXC_CHECK(caught);
    }

    // 4. Member pointer monadic invoke with exceptions enabled
    {
        struct Item {
            int x = 0;
            int get_or_throw() const {
                if (x < 0) {
                    throw TestFailure{};
                }
                return x * 3;
            }
        };
        Expected<Item, int> ok(in_place, Item{7});
        auto ok_res = ok.transform(&Item::get_or_throw);
        EXC_CHECK(ok_res.has_value() && *ok_res == 21);

        Expected<Item, int> bad(in_place, Item{-1});
        bool caught = false;
        try {
            (void)bad.transform(&Item::get_or_throw);
        } catch (const TestFailure&) {
            caught = true;
        }
        EXC_CHECK(caught);
    }
}

} // namespace

int main() {
    test_copy_ctor_throws_no_spurious_dtor();
    test_move_ctor_throws_no_spurious_dtor();
    test_emplace_throws_preserves_previous_member();
    test_equality_conditional_noexcept_and_member_invoke();
    std::printf("test_cxx_expected_exceptions passed\n");
    return 0;
}
