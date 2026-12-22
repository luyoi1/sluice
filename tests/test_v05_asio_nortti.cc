// -fno-rtti 3-state executor classification tests (closes B#2).
#include <sluice/asio.hpp>
#include <sluice/cxx.hpp>

#include <asio/any_io_executor.hpp>
#include <asio/bind_executor.hpp>
#include <asio/io_context.hpp>
#if defined(ASIO_HAS_CO_AWAIT)
#  include <asio/as_tuple.hpp>
#  include <asio/co_spawn.hpp>
#  if !defined(SLUICE_INTERNAL_ASIO_MOCK)
#    include <asio/detached.hpp>
#  endif
#  include <asio/redirect_error.hpp>
#  include <asio/use_awaitable.hpp>
#endif

#include <atomic>
#include <cstdio>
#include <cstdlib>

static_assert(SLUICE_ASIO_CAN_USE_TYPEID == 0,
              "test_v05_asio_nortti must be compiled with -fno-rtti / /GR-");

#define NR_CHECK(cond)                                                          \
    do {                                                                        \
        if (!(cond)) {                                                          \
            std::fprintf(stderr, "test_v05_asio_nortti FAILED at %d: %s\n",     \
                         __LINE__, #cond);                                      \
            std::abort();                                                       \
        }                                                                       \
    } while (0)

struct NonForwardingWrapper {
    ::asio::io_context::executor_type inner;
    NonForwardingWrapper require(::asio::execution::blocking_t::never_t) const noexcept {
        return {inner};
    }
    template <typename F>
    void execute(F&& f) const { ::asio::post(inner, std::forward<F>(f)); }
    friend bool operator==(const NonForwardingWrapper& a, const NonForwardingWrapper& b) noexcept {
        return a.inner == b.inner;
    }
    friend bool operator!=(const NonForwardingWrapper& a, const NonForwardingWrapper& b) noexcept {
        return !(a == b);
    }
};

int main() {
    using namespace sluice::cxx;

    EngineConfig ecfg{};
    ecfg.compute_threads = 2u;
    auto eng_r = Engine::create(ecfg);
    NR_CHECK(eng_r.has_value());
    Engine eng = std::move(*eng_r);

    auto gate_r = ByteGate::create(eng, 1024, 256, true);
    NR_CHECK(gate_r.has_value());
    ByteGate gate = std::move(*gate_r);

    ::asio::io_context ioc;

    // Group 3a: Concrete io_context::executor_type is statically proven_external -> succeeds with default opts{}.
    {
        bool ran = false;
        sluice::asio::AcquireExOptions opts{};
        sluice::asio::async_acquire_ex(
            gate, LaneClass::fast, 64, opts,
            ::asio::bind_executor(ioc.get_executor(), [&](std::error_code ec, Lease l) {
                NR_CHECK(!ec && l.valid());
                NR_CHECK(l.reset().has_value());
                ran = true;
            }));
        ioc.run();
        NR_CHECK(ran);
    }

    // Group 3b: Erased any_io_executor(ioc) under -fno-rtti -> default opts{} fails closed with INVALID_ARG;
    // explicit assume_external_executor = true succeeds.
    {
        ::asio::any_io_executor erased_ioc(ioc.get_executor());
        sluice::asio::AcquireExOptions def_opts{};
        bool threw = false;
        try {
            sluice::asio::async_acquire_ex(
                gate, LaneClass::fast, 64, def_opts,
                ::asio::bind_executor(erased_ioc, [](std::error_code, Lease) {
                    NR_CHECK(false && "must not invoke callback on rejected unknown_erased");
                }));
        } catch (const ::asio::system_error& ex) {
            NR_CHECK(sluice::asio::to_slc_err(ex.code()) == SLC_ERR_INVALID_ARG);
            threw = true;
        }
        NR_CHECK(threw);

        ioc.restart();
        bool ok = false;
        sluice::asio::AcquireExOptions ext_opts{};
        ext_opts.assume_external_executor = true;
        sluice::asio::async_acquire_ex(
            gate, LaneClass::fast, 64, ext_opts,
            ::asio::bind_executor(erased_ioc, [&](std::error_code ec, Lease l) {
                NR_CHECK(!ec && l.valid());
                NR_CHECK(l.reset().has_value());
                ok = true;
            }));
        ioc.run();
        NR_CHECK(ok);
    }

    // Group 2a: Erased live Sluice executor with explicit target_engine succeeds;
    // non-forwarding wrapper with explicit target_engine fails closed (tracked clone verification fails).
    {
        auto sex = sluice::asio::make_executor(eng);
        ::asio::any_io_executor erased_sluice(sex);

        // Default opts{} under -fno-rtti -> INVALID_ARG
        bool threw_def = false;
        try {
            sluice::asio::async_acquire_ex(
                gate, LaneClass::fast, 64, sluice::asio::AcquireExOptions{},
                ::asio::bind_executor(erased_sluice, [](std::error_code, Lease) {}));
        } catch (const ::asio::system_error& ex) {
            NR_CHECK(sluice::asio::to_slc_err(ex.code()) == SLC_ERR_INVALID_ARG);
            threw_def = true;
        }
        NR_CHECK(threw_def);

        // Explicit target_engine -> succeeds
        std::atomic<bool> done{false};
        sluice::asio::AcquireExOptions eng_opts{};
        eng_opts.target_engine = eng.native_handle();
        sluice::asio::async_acquire_ex(
            gate, LaneClass::fast, 64, eng_opts,
            ::asio::bind_executor(erased_sluice, [&](std::error_code ec, Lease l) {
                NR_CHECK(!ec && l.valid());
                NR_CHECK(l.reset().has_value());
                done.store(true, std::memory_order_release);
            }));
        while (!done.load(std::memory_order_acquire)) {
        }

        // Non-forwarding wrapper with target_engine -> verify_tracked_sluice_work fails -> ENGINE_CLOSING
        NonForwardingWrapper nfw{ioc.get_executor()};
        bool threw_nfw = false;
        try {
            sluice::asio::async_acquire_ex(
                gate, LaneClass::fast, 64, eng_opts,
                ::asio::bind_executor(nfw, [](std::error_code, Lease) {}));
        } catch (const ::asio::system_error& ex) {
            NR_CHECK(sluice::asio::to_slc_err(ex.code()) == SLC_ERR_ENGINE_CLOSING);
            threw_nfw = true;
        }
        NR_CHECK(threw_nfw);

        // Conflicting options: both target_engine and assume_external_executor -> INVALID_ARG
        sluice::asio::AcquireExOptions bad_opts{};
        bad_opts.target_engine = eng.native_handle();
        bad_opts.assume_external_executor = true;
        bool threw_conflict = false;
        try {
            sluice::asio::async_acquire_ex(
                gate, LaneClass::fast, 64, bad_opts,
                ::asio::bind_executor(erased_sluice, [](std::error_code, Lease) {}));
        } catch (const ::asio::system_error& ex) {
            NR_CHECK(sluice::asio::to_slc_err(ex.code()) == SLC_ERR_INVALID_ARG);
            threw_conflict = true;
        }
        NR_CHECK(threw_conflict);
    }

    // Group 1 & 2b: Close engine -> erased closed Sluice executor:
    // - default opts{} -> INVALID_ARG (callback & coroutine)
    // - explicit target_engine -> ENGINE_CLOSING (callback & coroutine)
    // - erased external io_context with assume_external_executor=true -> delivers ENGINE_CLOSING cleanly
    NR_CHECK(eng.request_close().has_value());
    {
        auto sex = sluice::asio::make_executor(eng);
        ::asio::any_io_executor erased_closed_sluice(sex);

        bool threw_inv = false;
        try {
            sluice::asio::async_acquire_ex(
                gate, LaneClass::fast, 64, sluice::asio::AcquireExOptions{},
                ::asio::bind_executor(erased_closed_sluice, [](std::error_code, Lease) {}));
        } catch (const ::asio::system_error& ex) {
            NR_CHECK(sluice::asio::to_slc_err(ex.code()) == SLC_ERR_INVALID_ARG);
            threw_inv = true;
        }
        NR_CHECK(threw_inv);

        sluice::asio::AcquireExOptions eng_opts{};
        eng_opts.target_engine = eng.native_handle();
        bool threw_closing = false;
        try {
            sluice::asio::async_acquire_ex(
                gate, LaneClass::fast, 64, eng_opts,
                ::asio::bind_executor(erased_closed_sluice, [](std::error_code, Lease) {}));
        } catch (const ::asio::system_error& ex) {
            NR_CHECK(sluice::asio::to_slc_err(ex.code()) == SLC_ERR_ENGINE_CLOSING);
            threw_closing = true;
        }
        NR_CHECK(threw_closing);

#if defined(ASIO_HAS_CO_AWAIT)
        ioc.restart();
        bool coro_done = false;
#if defined(__GNUC__) && !defined(__clang__) && (__GNUC__ >= 16)
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wmaybe-uninitialized"
#endif
        ::asio::co_spawn(
            ioc,
            [&]() -> ::asio::awaitable<void> {
                // Unknown erased under -fno-rtti -> INVALID_ARG via as_tuple
                auto [ec1, l1] = co_await sluice::asio::async_acquire_ex(
                    gate, LaneClass::fast, 64, sluice::asio::AcquireExOptions{},
                    ::asio::bind_executor(erased_closed_sluice, ::asio::as_tuple(::asio::use_awaitable)));
                NR_CHECK(sluice::asio::to_slc_err(ec1) == SLC_ERR_INVALID_ARG && !l1.valid());

                // Explicit target_engine on closed engine -> ENGINE_CLOSING via redirect_error
                std::error_code ec2;
                Lease l2 = co_await sluice::asio::async_acquire_ex(
                    gate, LaneClass::fast, 64, eng_opts,
                    ::asio::bind_executor(erased_closed_sluice, ::asio::redirect_error(::asio::use_awaitable, ec2)));
                NR_CHECK(sluice::asio::to_slc_err(ec2) == SLC_ERR_ENGINE_CLOSING && !l2.valid());

                // Erased external io_context with assume_external_executor=true -> normal delivery of ENGINE_CLOSING
                ::asio::any_io_executor erased_ioc(ioc.get_executor());
                sluice::asio::AcquireExOptions ext_opts{};
                ext_opts.assume_external_executor = true;
                auto [ec3, l3] = co_await sluice::asio::async_acquire_ex(
                    gate, LaneClass::fast, 64, ext_opts,
                    ::asio::bind_executor(erased_ioc, ::asio::as_tuple(::asio::use_awaitable)));
                NR_CHECK(sluice::asio::to_slc_err(ec3) == SLC_ERR_ENGINE_CLOSING && !l3.valid());

                coro_done = true;
            },
            ::asio::detached);
#if defined(__GNUC__) && !defined(__clang__) && (__GNUC__ >= 16)
#pragma GCC diagnostic pop
#endif
        ioc.run();
        NR_CHECK(coro_done);
#endif
    }

    NR_CHECK(gate.close().has_value());
    NR_CHECK(eng.close().has_value());
    std::printf("test_v05_asio_nortti passed\n");
    return 0;
}
