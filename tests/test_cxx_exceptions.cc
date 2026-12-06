#include <sluice/cxx/exceptions.hpp>

#include <sluice/cxx.hpp>

#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <exception>
#include <stdexcept>
#include <string>
#include <system_error>
#include <type_traits>
#include <utility>

int sluice_test_cxx_umbrella_no_exceptions_leak_probe() noexcept;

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

template <typename AlwaysVoid, typename... Args>
struct is_or_throw_invocable_impl : std::false_type {};

template <typename... Args>
struct is_or_throw_invocable_impl<
    std::void_t<decltype(or_throw(std::declval<Args>()...))>,
    Args...> : std::true_type {};

template <typename... Args>
inline constexpr bool is_or_throw_invocable_v =
    is_or_throw_invocable_impl<void, Args...>::value;

// Verify all 4 cv/ref value categories for copyable T (int) & move-only T (Engine), 1-arg & 2-arg
static_assert(std::is_invocable_v<decltype(static_cast<int (*)(Expected<int, Error>&&)>(&or_throw)),
                                  Expected<int, Error>&&>);
static_assert(is_or_throw_invocable_v<Expected<int, Error>&&>);
static_assert(is_or_throw_invocable_v<Expected<int, Error>&>);
static_assert(is_or_throw_invocable_v<const Expected<int, Error>&>);
static_assert(!is_or_throw_invocable_v<const Expected<int, Error>&&>);

static_assert(is_or_throw_invocable_v<Expected<int, Error>&&, const char*>);
static_assert(is_or_throw_invocable_v<Expected<int, Error>&, const char*>);
static_assert(is_or_throw_invocable_v<const Expected<int, Error>&, const char*>);
static_assert(!is_or_throw_invocable_v<const Expected<int, Error>&&, const char*>);

static_assert(std::is_same_v<decltype(or_throw(std::declval<Expected<int, Error>&&>())), int>);
static_assert(std::is_same_v<decltype(or_throw(std::declval<Expected<int, Error>&>())), int&>);
static_assert(std::is_same_v<decltype(or_throw(std::declval<const Expected<int, Error>&>())), const int&>);
static_assert(std::is_same_v<decltype(or_throw(std::declval<Expected<int, Error>&&>(), "ctx")), int>);
static_assert(std::is_same_v<decltype(or_throw(std::declval<Expected<int, Error>&>(), "ctx")), int&>);
static_assert(std::is_same_v<decltype(or_throw(std::declval<const Expected<int, Error>&>(), "ctx")), const int&>);

static_assert(is_or_throw_invocable_v<Expected<Engine, Error>&&>);
static_assert(is_or_throw_invocable_v<Expected<Engine, Error>&>);
static_assert(is_or_throw_invocable_v<const Expected<Engine, Error>&>);
static_assert(!is_or_throw_invocable_v<const Expected<Engine, Error>&&>);

static_assert(is_or_throw_invocable_v<Expected<Engine, Error>&&, const char*>);
static_assert(is_or_throw_invocable_v<Expected<Engine, Error>&, const char*>);
static_assert(is_or_throw_invocable_v<const Expected<Engine, Error>&, const char*>);
static_assert(!is_or_throw_invocable_v<const Expected<Engine, Error>&&, const char*>);

static_assert(std::is_same_v<decltype(or_throw(std::declval<Expected<Engine, Error>&&>())), Engine>);
static_assert(std::is_same_v<decltype(or_throw(std::declval<Expected<Engine, Error>&>())), Engine&>);
static_assert(std::is_same_v<decltype(or_throw(std::declval<const Expected<Engine, Error>&>())), const Engine&>);
static_assert(std::is_same_v<decltype(or_throw(std::declval<Expected<Engine, Error>&&>(), "ctx")), Engine>);
static_assert(std::is_same_v<decltype(or_throw(std::declval<Expected<Engine, Error>&>(), "ctx")), Engine&>);
static_assert(std::is_same_v<decltype(or_throw(std::declval<const Expected<Engine, Error>&>(), "ctx")), const Engine&>);

// Status: all 4 cv/ref categories return void (1-arg and 2-arg)
static_assert(std::is_same_v<decltype(or_throw(std::declval<Status&&>())), void>);
static_assert(std::is_same_v<decltype(or_throw(std::declval<Status&>())), void>);
static_assert(std::is_same_v<decltype(or_throw(std::declval<const Status&>())), void>);
static_assert(std::is_same_v<decltype(or_throw(std::declval<const Status&&>())), void>);
static_assert(std::is_same_v<decltype(or_throw(std::declval<Status&&>(), "ctx")), void>);
static_assert(std::is_same_v<decltype(or_throw(std::declval<Status&>(), "ctx")), void>);
static_assert(std::is_same_v<decltype(or_throw(std::declval<const Status&>(), "ctx")), void>);
static_assert(std::is_same_v<decltype(or_throw(std::declval<const Status&&>(), "ctx")), void>);

static_assert(std::is_error_code_enum_v<Error>,
              "std::is_error_code_enum<Error> must be enabled by default");

// Static-destruction-order probe verifying immortal ErrorCategory singleton remains valid at exit.
struct StaticDestructionProbe {
    ~StaticDestructionProbe() {
        const char* nm = error_category().name();
        if (nm == nullptr || std::strcmp(nm, "sluice") != 0) {
            std::abort();
        }
        std::error_code ec = Error::busy;
        if (ec.message().empty()) {
            std::abort();
        }
    }
} g_static_destruction_probe;

} // namespace

int main() {
    EXC_CHECK(sluice_test_cxx_umbrella_no_exceptions_leak_probe() == 1);

    // 1. ErrorCategory name & message across all 16 Error enumerators + unknown negative value
    EXC_CHECK(std::strcmp(error_category().name(), "sluice") == 0);
    const Error all_errors[] = {
        Error::invalid_arg,
        Error::no_mem,
        Error::busy,
        Error::cancelled,
        Error::timeout,
        Error::over_budget,
        Error::engine_closing,
        Error::self_destroy,
        Error::fork_poisoned,
        Error::would_deadlock,
        Error::thread_create,
        Error::abi_mismatch,
        Error::type_mismatch,
        Error::internal,
        Error::overloaded,
        Error::deadline_exceeded,
    };
    for (Error e : all_errors) {
        const std::error_code ec_implicit = e;
        const std::error_code ec_explicit = make_error_code(e);
        EXC_CHECK(ec_implicit == ec_explicit);
        EXC_CHECK(ec_implicit.category() == error_category());
        EXC_CHECK(ec_implicit.value() == static_cast<int>(to_raw(e)));
        const char* expected_str = error_string(e);
        EXC_CHECK(expected_str != nullptr);
        EXC_CHECK(ec_implicit.message() == expected_str);
    }
    const Error unknown_err = static_cast<Error>(-999);
    const std::error_code ec_unknown = make_error_code(unknown_err);
    const char* raw_unknown_str = error_string(static_cast<slc_err_t>(-999));
    EXC_CHECK(ec_unknown.message() ==
              std::string(raw_unknown_str != nullptr ? raw_unknown_str : "SLC_ERR_UNKNOWN"));

    // 2. default_error_condition mapping (6 standard errc + domain errors don't match std::errc)
    EXC_CHECK(make_error_code(Error::invalid_arg) == std::errc::invalid_argument);
    EXC_CHECK(make_error_code(Error::no_mem) == std::errc::not_enough_memory);
    EXC_CHECK(make_error_code(Error::busy) == std::errc::device_or_resource_busy);
    EXC_CHECK(make_error_code(Error::cancelled) == std::errc::operation_canceled);
    EXC_CHECK(make_error_code(Error::timeout) == std::errc::timed_out);
    EXC_CHECK(make_error_code(Error::deadline_exceeded) == std::errc::timed_out);
    EXC_CHECK(make_error_code(Error::would_deadlock) == std::errc::resource_deadlock_would_occur);

    EXC_CHECK(make_error_code(Error::over_budget) != std::errc::not_enough_memory);
    EXC_CHECK(make_error_code(Error::engine_closing) != std::errc::operation_canceled);
    EXC_CHECK(make_error_code(Error::type_mismatch) != std::errc::invalid_argument);
    EXC_CHECK(make_error_code(Error::overloaded) != std::errc::device_or_resource_busy);

    // 3. SluiceError hierarchy, lossless custom negative error code, nullptr context, cross-module roundtrip
    {
        bool caught_sluice = false;
        try {
            throw SluiceError(unknown_err, static_cast<const char*>(nullptr));
        } catch (const SluiceError& ex) {
            caught_sluice = true;
            EXC_CHECK(ex.error() == unknown_err);
            EXC_CHECK(ex.raw_code() == -999);
            const std::error_code rebuilt = make_error_code(from_raw_error(ex.raw_code()));
            EXC_CHECK(rebuilt == ex.code());
        }
        EXC_CHECK(caught_sluice);

        bool caught_sys = false;
        try {
            throw SluiceError(Error::busy, "gate busy");
        } catch (const std::system_error& ex) {
            caught_sys = true;
            EXC_CHECK(ex.code() == std::errc::device_or_resource_busy);
            EXC_CHECK(std::strstr(ex.what(), "gate busy") != nullptr);
        }
        EXC_CHECK(caught_sys);

        bool caught_rt = false;
        try {
            throw SluiceError(Error::timeout, std::string("op timed out"));
        } catch (const std::runtime_error&) {
            caught_rt = true;
        }
        EXC_CHECK(caught_rt);

        bool caught_std = false;
        try {
            throw SluiceError(Error::invalid_arg);
        } catch (const std::exception&) {
            caught_std = true;
        }
        EXC_CHECK(caught_std);
    }

    // 4. or_throw runtime behavior across Expected<int>, Expected<Engine>, Status
    {
        Expected<int, Error> ok_val(42);
        int& ref_v = or_throw(ok_val);
        EXC_CHECK(ref_v == 42);
        ref_v = 77;
        const Expected<int, Error>& cref = ok_val;
        const int& cref_v = or_throw(cref, "const-ref");
        EXC_CHECK(cref_v == 77);
        int moved_v = or_throw(Expected<int, Error>(99), "rval");
        EXC_CHECK(moved_v == 99);

        Expected<int, Error> err_val(Error::over_budget);
        bool threw = false;
        try {
            (void)or_throw(err_val, "budget check");
        } catch (const SluiceError& ex) {
            threw = true;
            EXC_CHECK(ex.error() == Error::over_budget);
            EXC_CHECK(ex.raw_code() == SLC_ERR_OVER_BUDGET);
            EXC_CHECK(std::strstr(ex.what(), "budget check") != nullptr);
        }
        EXC_CHECK(threw);

        // nullptr or empty context must not crash
        bool threw_empty_ctx = false;
        try {
            (void)or_throw(Expected<int, Error>(Error::cancelled), "");
        } catch (const SluiceError& ex) {
            threw_empty_ctx = true;
            EXC_CHECK(ex.error() == Error::cancelled);
        }
        EXC_CHECK(threw_empty_ctx);

        // Move-only Engine
        EngineConfig ecfg{};
        ecfg.compute_threads = 1u;
        Engine eng = or_throw(Engine::create(ecfg), "Engine::create");
        EXC_CHECK(eng.valid());
        or_throw(eng.close(), "Engine::close");

        // Status 4 cv/ref categories
        Status st_ok = Status::ok();
        const Status& cst_ok = st_ok;
        or_throw(st_ok);
        or_throw(cst_ok, "const ok");
        or_throw(Status::ok());
        or_throw(static_cast<const Status&&>(cst_ok), "const rval ok");

        Status st_err(Error::would_deadlock);
        bool status_threw = false;
        try {
            or_throw(st_err, "status err");
        } catch (const SluiceError& ex) {
            status_threw = true;
            EXC_CHECK(ex.error() == Error::would_deadlock);
            EXC_CHECK(ex.code() == std::errc::resource_deadlock_would_occur);
        }
        EXC_CHECK(status_threw);
    }

    std::printf("test_cxx_exceptions passed\n");
    return 0;
}
