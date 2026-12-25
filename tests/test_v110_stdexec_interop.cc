// Wave 2A (v1.1.0) tests for <sluice/execution.hpp>:
//   Mode 0 (SLUICE_EXEC_STD_INTEROP=0, zero external dependencies):
//     - P3164 check_sender_contract<S, Env>() positive & negative compile-time checks
//     - Zero-alloc as_expected() adapter (void, single value, multi-value, error, stopped)
//     - Dual-form get_completion_signatures() / get_completion_signatures(env)
//   Mode 1 (SLUICE_EXEC_STD_INTEROP=1, real NVIDIA/stdexec or C++26 <execution>):
//     - Zero-wrapper tag/CPO/query/concept alias parity with stdexec
//     - Direct stdexec::sync_wait(as_expected(...)), stdexec::then, stdexec::let_value,
//       stdexec::when_all (ByteGate + TokenResourceLane + Timer), stdexec::continues_on
//     - stdexec::inplace_stop_source cancellation propagation to ByteGate & Timer
//     - P3149 counting_scope composed with stdexec senders
//     - as_expected (-fno-exceptions safe) & as_error_code (std::error_code / std::system_error)

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <new>
#include <thread>
#include <tuple>
#include <type_traits>
#include <utility>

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

#if !SLUICE_EXEC_STD_INTEROP && !defined(__SANITIZE_ADDRESS__) && !defined(__SANITIZE_THREAD__)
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

struct ZeroArgSender {
    using sender_concept = ex::sender_t;
    int value = 7;

    [[nodiscard]] static constexpr auto get_completion_signatures() noexcept
        -> ex::completion_signatures<ex::set_value_t(int), ex::set_error_t(Error), ex::set_stopped_t()> {
        return {};
    }

    template <ex::receiver R>
    struct Op {
        using operation_state_concept = ex::operation_state_t;
        int val;
        R   rcvr;

        Op(int v, R&& r) noexcept : val(v), rcvr(std::move(r)) {}
        Op(const Op&) = delete;
        Op& operator=(const Op&) = delete;
        Op(Op&&) = delete;
        Op& operator=(Op&&) = delete;

        void start() noexcept {
            ex::set_value(std::move(rcvr), val);
        }
    };

    template <ex::receiver R>
    auto connect(R&& r) const noexcept -> Op<std::remove_cvref_t<R>> {
        return Op<std::remove_cvref_t<R>>(value, std::forward<R>(r));
    }
};

struct FailingSender {
    using sender_concept = ex::sender_t;
    Error err = Error::timeout;
    bool  stopped = false;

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
        Error err;
        bool  stopped;
        R     rcvr;

        Op(Error e, bool st, R&& r) noexcept : err(e), stopped(st), rcvr(std::move(r)) {}
        Op(const Op&) = delete;
        Op& operator=(const Op&) = delete;
        Op(Op&&) = delete;
        Op& operator=(Op&&) = delete;

        void start() noexcept {
            if (stopped) {
                ex::set_stopped(std::move(rcvr));
            } else {
                ex::set_error(std::move(rcvr), err);
            }
        }
    };

    template <ex::receiver R>
    auto connect(R&& r) const noexcept -> Op<std::remove_cvref_t<R>> {
        return Op<std::remove_cvref_t<R>>(err, stopped, std::forward<R>(r));
    }
};

// Negative P3164 contract test types
struct MissingTagSender {
    static constexpr auto get_completion_signatures() noexcept
        -> ex::completion_signatures<ex::set_value_t()> {
        return {};
    }
};

struct MissingSigsSender {
    using sender_concept = ex::sender_t;
};

struct BadReturnSigsSender {
    using sender_concept = ex::sender_t;
    static constexpr int get_completion_signatures() noexcept { return 0; }
};

#if !SLUICE_EXEC_STD_INTEROP
struct InvalidSigEntrySender {
    using sender_concept = ex::sender_t;
    static constexpr auto get_completion_signatures() noexcept
        -> ex::completion_signatures<int()> {
        return {};
    }
};
#endif

// Compile-time P3164 contract checks (valid in BOTH mode 0 and mode 1)
static_assert(ex::check_sender_contract<ex::ScheduleSender>());
static_assert(ex::check_sender_contract<ex::ScheduleAfterSender>());
static_assert(ex::check_sender_contract<ex::GateAcquireSender>());
static_assert(ex::check_sender_contract<ex::PermitAcquireSender<PermitGuard>>());
static_assert(ex::check_sender_contract<ex::counting_scope::JoinSender>());
static_assert(ex::check_sender_contract<ZeroArgSender>());
static_assert(ex::check_sender_contract<FailingSender>());
static_assert(ex::check_sender_contract<decltype(ex::as_expected(std::declval<ex::ScheduleSender>()))>());
static_assert(ex::check_sender_contract<decltype(ex::as_expected(std::declval<ex::GateAcquireSender>()))>());
static_assert(ex::check_sender_contract<decltype(std::declval<FailingSender>() | ex::as_expected())>());

static_assert(!ex::check_sender_contract<int>());
static_assert(!ex::check_sender_contract<MissingTagSender>());
static_assert(!ex::check_sender_contract<MissingSigsSender>());
static_assert(!ex::check_sender_contract<BadReturnSigsSender>());
#if !SLUICE_EXEC_STD_INTEROP
static_assert(!ex::check_sender_contract<InvalidSigEntrySender>());
#endif

// Verify dual-form get_completion_signatures() (0-arg & 1-arg)
static_assert(std::is_same_v<
    decltype(ex::ScheduleSender::get_completion_signatures()),
    decltype(ex::ScheduleSender::get_completion_signatures(ex::empty_env{}))>);
static_assert(std::is_same_v<
    decltype(ex::GateAcquireSender::get_completion_signatures()),
    decltype(ex::GateAcquireSender::get_completion_signatures(ex::empty_env{}))>);

// Verify as_expected eliminates set_error_t(Error) from completion signatures
static_assert(std::is_same_v<
    decltype(ex::as_expected(std::declval<ex::ScheduleSender>()).get_completion_signatures()),
    ex::completion_signatures<ex::set_value_t(Status), ex::set_stopped_t()>>);
static_assert(std::is_same_v<
    decltype(ex::as_expected(std::declval<ex::GateAcquireSender>()).get_completion_signatures()),
    ex::completion_signatures<ex::set_value_t(Expected<Lease, Error>), ex::set_stopped_t()>>);
static_assert(std::is_same_v<
    decltype(ex::as_expected(std::declval<FailingSender>()).get_completion_signatures()),
    ex::completion_signatures<ex::set_value_t(Expected<int, Error>), ex::set_stopped_t()>>);

void test_common_as_expected(Engine& eng) {
    auto gate_exp = ByteGate::create(eng, 256, 0);
    CHECK(gate_exp.has_value());
    ByteGate gate = std::move(*gate_exp);

    AllocScope alloc;

    // 1. void sender -> Status::ok()
    {
        auto r = ex::sync_wait(ex::as_expected(ex::schedule(eng)));
        CHECK(r.has_value());
        CHECK(r->has_value());
    }

    // 2. value sender (move-only Lease) -> Expected<Lease, Error>
    {
        auto r = ex::sync_wait(ex::async_acquire(gate, 64) | ex::as_expected());
        CHECK(r.has_value());
        CHECK(r->has_value());
        CHECK((*r)->valid());
        CHECK((*r)->reset().has_value());
    }

    // 3. failing sender -> Expected<int, Error>(unexpect, Error::timeout) delivered on value channel
    {
        auto r = ex::sync_wait(ex::as_expected(FailingSender{Error::timeout, false}));
        CHECK(r.has_value());
        CHECK(!r->has_value());
        CHECK(r->error() == Error::timeout);
    }

    // 4. stopped sender -> still propagates set_stopped (mapped to Error::cancelled by ex::sync_wait)
    {
        auto r = ex::sync_wait(ex::as_expected(FailingSender{Error::timeout, true}));
        CHECK(!r.has_value());
        CHECK(r.error() == Error::cancelled);
    }

    // 5. multi-value sender (when_all) -> Expected<std::tuple<int, int>, Error>
    {
        auto r = ex::sync_wait(
            ex::as_expected(ex::when_all(ZeroArgSender{11}, ZeroArgSender{31})));
        CHECK(r.has_value());
        CHECK(r->has_value());
        CHECK(std::get<0>(**r) == 11);
        CHECK(std::get<1>(**r) == 31);
    }

    CHECK(alloc.count() == 0u);
    CHECK(gate.close().has_value());
}

#if SLUICE_EXEC_STD_INTEROP

namespace stdex = SLUICE_EXEC_INTEROP_NS;

// Exact tag / concept / alias parity with stdexec / std::execution
static_assert(ex::std_interop_enabled);
static_assert(std::is_same_v<ex::sender_t, stdex::sender_t>);
static_assert(std::is_same_v<ex::receiver_t, stdex::receiver_t>);
static_assert(std::is_same_v<ex::operation_state_t, stdex::operation_state_t>);
static_assert(std::is_same_v<ex::scheduler_t, stdex::scheduler_t>);
static_assert(std::is_same_v<ex::forward_progress_guarantee, stdex::forward_progress_guarantee>);

static_assert(stdex::scheduler<ex::EngineScheduler>);
static_assert(stdex::sender<ex::ScheduleSender>);
static_assert(stdex::sender_in<ex::ScheduleSender>);
static_assert(stdex::sender_in<ex::ScheduleSender, ex::empty_env>);
static_assert(stdex::sender_in<ex::ScheduleAfterSender>);
static_assert(stdex::sender_in<ex::GateAcquireSender>);
static_assert(stdex::sender_in<ex::PermitAcquireSender<PermitGuard>>);
static_assert(stdex::sender_in<ex::counting_scope::JoinSender>);

static_assert(ex::check_sender_contract<decltype(stdex::just(42))>());
static_assert(ex::check_sender_contract<decltype(
    ex::schedule(std::declval<Engine&>()) | stdex::then([]() noexcept { return 1; }))>());
static_assert(ex::check_sender_contract<decltype(ex::as_error_code(std::declval<FailingSender>()))>());

void wait_gate_waiter(ByteGate& gate) noexcept {
    for (;;) {
        const auto st = gate.stats();
        if (st.has_value() && (st->queued_fast + st->queued_slow) > 0u) {
            return;
        }
        std::this_thread::yield();
    }
}

void test_stdexec_sync_wait_then_let_value(Engine& eng) {
    ex::EngineScheduler sch{eng};

    // 1. stdexec::sync_wait(as_expected(sch.schedule()))
    {
        auto opt = stdex::sync_wait(ex::as_expected(sch.schedule()));
        CHECK(opt.has_value());
        CHECK(std::get<0>(*opt).has_value());
    }

    // 2. stdexec::then + stdexec::let_value chained directly on Sluice senders
    {
        std::atomic<uint32_t> worker_flags{0u};
        auto pipeline =
            stdex::schedule(sch)
            | stdex::then([&worker_flags]() noexcept -> int {
                  worker_flags.store(slc_thread_context_flags(), std::memory_order_relaxed);
                  return 20;
              })
            | stdex::let_value([&eng](int x) noexcept {
                  return ex::schedule_after(eng, 1u)
                      | stdex::then([x]() noexcept -> int { return x + 22; });
              });

        auto opt = stdex::sync_wait(ex::as_expected(std::move(pipeline)));
        CHECK(opt.has_value());
        const auto& exp = std::get<0>(*opt);
        CHECK(exp.has_value() && *exp == 42);
        CHECK((worker_flags.load(std::memory_order_relaxed) & SLC_THREAD_CTX_IN_WORKER) != 0u);
    }

    // 3. stdexec::continues_on onto Sluice EngineScheduler
    {
        std::atomic<uint32_t> hop_flags{0u};
        auto pipeline =
            stdex::just(123)
            | stdex::continues_on(sch)
            | stdex::then([&hop_flags](int v) noexcept -> int {
                  hop_flags.store(slc_thread_context_flags(), std::memory_order_relaxed);
                  return v * 2;
              });

        auto opt = stdex::sync_wait(ex::as_expected(std::move(pipeline)));
        CHECK(opt.has_value());
        const auto& exp = std::get<0>(*opt);
        CHECK(exp.has_value() && *exp == 246);
        CHECK((hop_flags.load(std::memory_order_relaxed) & SLC_THREAD_CTX_IN_WORKER) != 0u);
    }
}

void test_stdexec_when_all_mixed(Engine& eng) {
    auto gate_exp = ByteGate::create(eng, 256, 0);
    CHECK(gate_exp.has_value());
    ByteGate gate = std::move(*gate_exp);

    LaneConfig lcfg{};
    lcfg.capacity_k = 1u;
    auto lane_exp = TokenResourceLane::create_ex(eng, lcfg);
    CHECK(lane_exp.has_value());
    TokenResourceLane lane = std::move(*lane_exp);

    ex::ExecutionCqDispatcher cq_disp;
    CHECK(cq_disp.init().has_value());

    std::atomic<bool> stop_drainer{false};
    std::thread drainer([&]() {
        while (!stop_drainer.load(std::memory_order_acquire)) {
            (void)cq_disp.drain_once();
            std::this_thread::yield();
        }
        (void)cq_disp.drain_once();
    });

    ex::GateAcquireOpts gopts{};
    gopts.resume_engine = &eng;
    ex::PermitAcquireOpts popts{};
    popts.try_fast_path = false; // exercise real CQ path under stdexec::when_all

    auto combined = stdex::when_all(
        ex::async_acquire(gate, 64, gopts),
        ex::async_acquire_permit(lane, cq_disp, popts),
        ex::schedule_after(eng, 2u));

    auto opt = stdex::sync_wait(ex::as_expected(std::move(combined)));
    stop_drainer.store(true, std::memory_order_release);
    drainer.join();

    CHECK(opt.has_value());
    auto& exp = std::get<0>(*opt);
    CHECK(exp.has_value());
    auto& [lease, permit] = *exp;
    CHECK(lease.valid());
    CHECK(permit.valid());
    CHECK(lease.reset().has_value());
    CHECK(permit.reset().has_value());

    CHECK(cq_disp.shutdown().has_value());
    CHECK(lane.close().has_value());
    CHECK(gate.close().has_value());
}

struct StopProbeReceiver {
    using receiver_concept = stdex::receiver_t;

    stdex::inplace_stop_token tok;
    std::atomic<int>*         outcome; // 1=val, 2=err, 3=stopped

    [[nodiscard]] auto get_env() const noexcept {
        return stdex::prop{stdex::get_stop_token, tok};
    }

    template <typename... Args>
    void set_value(Args&&...) && noexcept {
        outcome->store(1, std::memory_order_release);
    }
    template <typename E>
    void set_error(E&&) && noexcept {
        outcome->store(2, std::memory_order_release);
    }
    void set_stopped() && noexcept {
        outcome->store(3, std::memory_order_release);
    }
};

void test_stdexec_stop_token_propagation(Engine& eng) {
    // 1. stdexec::inplace_stop_source cancels contended ByteGate::async_acquire
    {
        auto gate_exp = ByteGate::create(eng, 64, 0);
        CHECK(gate_exp.has_value());
        ByteGate gate = std::move(*gate_exp);

        auto held_exp = gate.try_acquire(LaneClass::fast, 64);
        CHECK(held_exp.has_value());
        Lease held = std::move(*held_exp);

        stdex::inplace_stop_source stop_src;
        std::atomic<int> outcome{0};
        ex::GateAcquireOpts opts{};
        opts.try_fast_path = false;
        opts.resume_engine = &eng;

        auto op = stdex::connect(
            ex::async_acquire(gate, 64, opts),
            StopProbeReceiver{stop_src.get_token(), &outcome});
        stdex::start(op);

        wait_gate_waiter(gate);
        CHECK(stop_src.request_stop());

        while (outcome.load(std::memory_order_acquire) == 0) {
            std::this_thread::yield();
        }
        CHECK(outcome.load(std::memory_order_acquire) == 3);
        CHECK(held.reset().has_value());
        CHECK(gate.close().has_value());
    }

    // 2. stdexec::inplace_stop_source cancels long Timer::schedule_after
    {
        stdex::inplace_stop_source stop_src;
        std::atomic<int> outcome{0};

        auto op = stdex::connect(
            ex::schedule_after(eng, 60000u),
            StopProbeReceiver{stop_src.get_token(), &outcome});
        stdex::start(op);

        std::this_thread::sleep_for(std::chrono::milliseconds(5));
        CHECK(stop_src.request_stop());

        while (outcome.load(std::memory_order_acquire) == 0) {
            std::this_thread::yield();
        }
        CHECK(outcome.load(std::memory_order_acquire) == 3);
    }
}

void test_stdexec_counting_scope(Engine& eng) {
    ex::counting_scope scope;
    ex::ScopeSlab<1024u, 8u> slab;

    std::atomic<int> sum{0};

    // Spawn a stdexec::then pipeline on Sluice Engine into P3149 counting_scope
    auto s1 = ex::schedule(eng) | stdex::then([&sum]() noexcept {
        sum.fetch_add(10, std::memory_order_relaxed);
    });
    CHECK(ex::spawn(std::move(s1), scope.get_token(), slab).has_value());

    // Nest a stdexec::just | stdexec::continues_on pipeline inside counting_scope
    auto s2 = ex::nest(
        stdex::just(32)
            | stdex::continues_on(ex::EngineScheduler{eng})
            | stdex::then([&sum](int v) noexcept -> int {
                  sum.fetch_add(v, std::memory_order_relaxed);
                  return v;
              }),
        scope.get_token());

    auto opt_s2 = stdex::sync_wait(ex::as_expected(std::move(s2)));
    CHECK(opt_s2.has_value());
    CHECK(std::get<0>(*opt_s2).has_value());
    CHECK(*std::get<0>(*opt_s2) == 32);

    scope.close();
    auto opt_join = stdex::sync_wait(ex::as_expected(scope.join()));
    CHECK(opt_join.has_value());
    CHECK(std::get<0>(*opt_join).has_value());
    CHECK(sum.load(std::memory_order_acquire) == 42);
    CHECK(slab.in_use() == 0u);
}

void test_stdexec_error_adapters() {
    // 1. as_expected: -fno-exceptions safe error delivery through stdexec::sync_wait
    {
        auto opt = stdex::sync_wait(ex::as_expected(FailingSender{Error::timeout, false}));
        CHECK(opt.has_value());
        const auto& exp = std::get<0>(*opt);
        CHECK(!exp.has_value());
        CHECK(exp.error() == Error::timeout);
    }

    // 2. as_expected: stopped -> std::nullopt from stdexec::sync_wait
    {
        auto opt = stdex::sync_wait(ex::as_expected(FailingSender{Error::timeout, true}));
        CHECK(!opt.has_value());
    }

    // 3. as_error_code: converts Error -> std::error_code (works in -fno-exceptions too)
    {
        struct EcReceiver {
            using receiver_concept = stdex::receiver_t;
            std::error_code* out_ec;

            void set_value(int) && noexcept {}
            void set_error(std::error_code ec) && noexcept { *out_ec = ec; }
            void set_stopped() && noexcept {}
        };
        std::error_code captured{};
        auto op = stdex::connect(
            FailingSender{Error::timeout, false} | ex::as_error_code(),
            EcReceiver{&captured});
        stdex::start(op);
        CHECK(captured.value() == static_cast<int>(SLC_ERR_TIMEOUT));
        CHECK(&captured.category() == &ex::sluice_error_category());
    }

    // 4. as_error_code with stdexec::sync_wait throwing std::system_error (exceptions mode)
#if defined(__cpp_exceptions) || defined(__EXCEPTIONS) || defined(_CPPUNWIND)
    {
        bool caught = false;
        try {
            (void)stdex::sync_wait(ex::as_error_code(FailingSender{Error::timeout, false}));
        } catch (const std::system_error& se) {
            caught = (se.code().value() == static_cast<int>(SLC_ERR_TIMEOUT) &&
                      &se.code().category() == &ex::sluice_error_category());
        }
        CHECK(caught);
    }
#endif

    // 5. T4 NB-3: pipe as_error_code(...) directly into sluice::execution::then /
    //    upon_stopped / let_value / when_all (arbitrary std::error_code channel)
    {
        struct EcReceiver {
            using receiver_concept = stdex::receiver_t;
            int* out_val;
            std::error_code* out_ec;

            void set_value(int v) && noexcept { *out_val = v; }
            void set_error(std::error_code ec) && noexcept { *out_ec = ec; }
            void set_stopped() && noexcept {}
        };

        // 5a. Error path through sluice::execution::then + upon_stopped
        {
            const auto mul2 = ex::then([](int v) noexcept { return v * 2; });
            const auto stop_fallback = ex::upon_stopped([]() noexcept { return -1; });
            int val = 0;
            std::error_code captured{};
            auto sndr = FailingSender{Error::busy, false}
                | ex::as_error_code()
                | mul2
                | stop_fallback;
            auto op = stdex::connect(std::move(sndr), EcReceiver{&val, &captured});
            stdex::start(op);
            CHECK(val == 0);
            CHECK(captured.value() == static_cast<int>(SLC_ERR_BUSY));
            CHECK(&captured.category() == &ex::sluice_error_category());
        }

        // 5b. Value path through as_error_code() | sluice::execution::then | let_value
        {
            const auto mul2 = ex::then([](int v) noexcept { return v * 2; });
            const auto add1 = ex::let_value([](int v) noexcept {
                return ZeroArgSender{v + 1} | ex::as_error_code();
            });
            int val = 0;
            std::error_code captured{};
            auto sndr = ZeroArgSender{20} | ex::as_error_code() | mul2 | add1;
            auto op = stdex::connect(std::move(sndr), EcReceiver{&val, &captured});
            stdex::start(op);
            CHECK(val == 41);
            CHECK(!captured);
        }

        // 5c. when_all carrying std::error_code from as_error_code()
        {
            struct PairEcReceiver {
                using receiver_concept = stdex::receiver_t;
                int* out_sum;
                std::error_code* out_ec;

                void set_value(int a, int b) && noexcept { *out_sum = a + b; }
                void set_error(std::error_code ec) && noexcept { *out_ec = ec; }
                void set_stopped() && noexcept {}
            };
            int sum = 0;
            std::error_code captured{};
            auto sndr = ex::when_all(
                FailingSender{Error::timeout, false} | ex::as_error_code(),
                ZeroArgSender{10} | ex::as_error_code());
            auto op = stdex::connect(std::move(sndr), PairEcReceiver{&sum, &captured});
            stdex::start(op);
            CHECK(sum == 0);
            CHECK(captured.value() == static_cast<int>(SLC_ERR_TIMEOUT));
            CHECK(&captured.category() == &ex::sluice_error_category());
        }
    }
}

#endif // SLUICE_EXEC_STD_INTEROP

void test_common_lvalue_adaptors_and_env(Engine& eng) {
    // 1. Lvalue const& reuse across then / upon_error / upon_stopped / let_value / continues_on
    const auto add10 = ex::then([](int v) noexcept { return v + 10; });
    auto r1 = ex::sync_wait(ZeroArgSender{5} | add10);
    auto r2 = ex::sync_wait(ZeroArgSender{32} | add10);
    CHECK(r1.has_value() && *r1 == 15);
    CHECK(r2.has_value() && *r2 == 42);

    const auto recover = ex::upon_error([](Error) noexcept -> int { return 99; });
    auto e1 = ex::sync_wait(FailingSender{Error::timeout, false} | recover);
    auto e2 = ex::sync_wait(FailingSender{Error::busy, false} | recover);
    CHECK(e1.has_value() && *e1 == 99);
    CHECK(e2.has_value() && *e2 == 99);

    const auto on_stop = ex::upon_stopped([]() noexcept -> int { return 77; });
    auto s1 = ex::sync_wait(FailingSender{Error::timeout, true} | on_stop);
    auto s2 = ex::sync_wait(FailingSender{Error::busy, true} | on_stop);
    CHECK(s1.has_value() && *s1 == 77);
    CHECK(s2.has_value() && *s2 == 77);

    const auto dbl = ex::let_value([](int v) noexcept { return ZeroArgSender{v * 2}; });
    auto l1 = ex::sync_wait(ZeroArgSender{7} | dbl);
    auto l2 = ex::sync_wait(ZeroArgSender{21} | dbl);
    CHECK(l1.has_value() && *l1 == 14);
    CHECK(l2.has_value() && *l2 == 42);

    const auto hop = ex::continues_on(ex::EngineScheduler{eng});
    auto c1 = ex::sync_wait(ZeroArgSender{3} | hop | add10);
    auto c2 = ex::sync_wait(ZeroArgSender{8} | hop | add10);
    CHECK(c1.has_value() && *c1 == 13);
    CHECK(c2.has_value() && *c2 == 18);

    // 2. AsExpectedSender::get_env() must not falsely expose prev_'s set_value completion scheduler
    auto exp_sched = ex::as_expected(ex::schedule(eng));
    auto has_val_sch = []<typename S>(const S&) constexpr {
        return requires(const S& s) {
            ex::get_completion_scheduler<ex::set_value_t>(ex::get_env(s));
        };
    };
    static_assert(!has_val_sch(exp_sched));
    auto res = ex::sync_wait(std::move(exp_sched));
    CHECK(res.has_value() && res->has_value());
}

} // namespace

int main() {
    EngineConfig cfg{};
    cfg.compute_threads = 2u;
    auto eng_exp = Engine::create(cfg);
    CHECK(eng_exp.has_value());
    Engine eng = std::move(*eng_exp);

    test_common_as_expected(eng);
    test_common_lvalue_adaptors_and_env(eng);

#if SLUICE_EXEC_STD_INTEROP
    test_stdexec_sync_wait_then_let_value(eng);
    test_stdexec_when_all_mixed(eng);
    test_stdexec_stop_token_propagation(eng);
    test_stdexec_counting_scope(eng);
    test_stdexec_error_adapters();
    std::printf("test_v110_stdexec_interop (SLUICE_EXEC_STD_INTEROP=1): ALL PASSED\n");
#else
    std::printf("test_v110_execution_contract (SLUICE_EXEC_STD_INTEROP=0): ALL PASSED\n");
#endif

    CHECK(eng.close().has_value());
    return 0;
}
