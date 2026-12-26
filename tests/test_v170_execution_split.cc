// v1.7.0 W1-EXEC-SPLIT test:
//   - Independent 6-subheader DAG inclusion (core, cq_dispatcher, senders, combinators, scope, algorithms)
//   - execution_coro.hpp minimal dependency on execution/core.hpp
//   - read_env(query) with built-in (get_stop_token) & custom env-dependent queries
//   - sender_adaptor_closure CRTP operator| piping
//   - Public sluice::execution::StopCallbackSlot alias
//   - Full umbrella <sluice/execution.hpp> compatibility under -fno-exceptions -fno-rtti

#include <sluice/execution/core.hpp>
#include <sluice/execution/cq_dispatcher.hpp>
#include <sluice/execution/senders.hpp>
#include <sluice/execution/combinators.hpp>
#include <sluice/execution/scope.hpp>
#include <sluice/execution/algorithms.hpp>
#include <sluice/execution_coro.hpp>
#include <sluice/execution.hpp>

#include <atomic>
#include <cstdlib>
#include <cstdint>
#include <cstdio>
#include <type_traits>
#include <utility>

namespace ex = sluice::execution;
using sluice::cxx::Engine;
using sluice::cxx::EngineConfig;
using sluice::cxx::Error;
using sluice::cxx::Expected;
using sluice::cxx::Status;

#define CHECK(cond)                                                               \
    do {                                                                          \
        if (!(cond)) {                                                            \
            std::fprintf(stderr, "CHECK FAILED %s:%d: %s\n",                      \
                         __FILE__, __LINE__, #cond);                              \
            std::abort();                                                         \
        }                                                                         \
    } while (0)

namespace {

// Custom query for env-dependent read_env(query) testing
struct GetAnswerQuery {
    template <typename Env>
        requires requires(const Env& e, GetAnswerQuery q) { e.query(q); }
    [[nodiscard]] constexpr auto operator()(const Env& e) const noexcept {
        return e.query(*this);
    }
};

inline constexpr GetAnswerQuery get_answer{};

using AnswerEnv = ex::prop<GetAnswerQuery, int>;

// Compile-time checks for ReadEnvSender
static_assert(ex::sender<ex::ReadEnvSender<ex::get_stop_token_t>>);
static_assert(ex::sender_in<ex::ReadEnvSender<ex::get_stop_token_t>, ex::empty_env>);
static_assert(ex::check_sender_contract<ex::ReadEnvSender<ex::get_stop_token_t>>());

static_assert(ex::sender<ex::ReadEnvSender<GetAnswerQuery>>);
static_assert(!ex::sender_in<ex::ReadEnvSender<GetAnswerQuery>, ex::empty_env>);
static_assert(ex::sender_in<ex::ReadEnvSender<GetAnswerQuery>, AnswerEnv>);
static_assert(ex::check_sender_contract<ex::ReadEnvSender<GetAnswerQuery>, AnswerEnv>());

// Custom sender_adaptor_closure using the lightweight core.hpp base
struct ScaleClosure : ex::sender_adaptor_closure<ScaleClosure> {
    int factor;

    template <ex::sender S>
    [[nodiscard]] auto operator()(S&& s) const noexcept {
        const int f = factor;
        return ex::then(std::forward<S>(s), [f](int v) noexcept { return v * f; });
    }
};

// Minimal receiver with custom environment for testing env-dependent read_env
template <typename EnvT, typename ValT>
struct EnvCaptureReceiver {
    using receiver_concept = ex::receiver_t;

    EnvT env;
    ValT* out_val = nullptr;
    bool* done = nullptr;
    bool* stopped = nullptr;
    Error* err = nullptr;

    [[nodiscard]] constexpr EnvT get_env() const noexcept { return env; }

    void set_value(ValT v) && noexcept {
        if (out_val != nullptr) {
            *out_val = std::move(v);
        }
        if (done != nullptr) {
            *done = true;
        }
    }

    void set_error(Error e) && noexcept {
        if (err != nullptr) {
            *err = e;
        }
        if (done != nullptr) {
            *done = true;
        }
    }

    void set_stopped() && noexcept {
        if (stopped != nullptr) {
            *stopped = true;
        }
        if (done != nullptr) {
            *done = true;
        }
    }
};

void test_read_env_builtin_and_custom() {
    // 1. read_env(get_stop_token) via sync_wait (empty_env -> never_stop_token)
    auto st_res = ex::sync_wait(
        ex::read_env(ex::get_stop_token) |
        ex::then([](ex::never_stop_token tok) noexcept -> int {
            return tok.stop_possible() ? -1 : 7;
        }));
    CHECK(st_res.has_value() && *st_res == 7);

    // 2. read_env(get_stop_token) with live inplace_stop_source env
    ex::inplace_stop_source src;
    bool observed_before = true;
    bool done = false;
    {
        auto sndr = ex::read_env(ex::get_stop_token) |
                    ex::then([](ex::inplace_stop_token tok) noexcept -> bool {
                        return tok.stop_requested();
                    });
        using EnvT = ex::prop<ex::get_stop_token_t, ex::inplace_stop_token>;
        auto op = ex::connect(
            std::move(sndr),
            EnvCaptureReceiver<EnvT, bool>{
                EnvT{ex::get_stop_token, src.get_token()}, &observed_before, &done, nullptr, nullptr});
        ex::start(op);
        CHECK(done && !observed_before);
    }
    (void)src.request_stop();
    bool observed_after = false;
    done = false;
    {
        auto sndr = ex::read_env(ex::get_stop_token) |
                    ex::then([](ex::inplace_stop_token tok) noexcept -> bool {
                        return tok.stop_requested();
                    });
        using EnvT = ex::prop<ex::get_stop_token_t, ex::inplace_stop_token>;
        auto op = ex::connect(
            std::move(sndr),
            EnvCaptureReceiver<EnvT, bool>{
                EnvT{ex::get_stop_token, src.get_token()}, &observed_after, &done, nullptr, nullptr});
        ex::start(op);
        CHECK(done && observed_after);
    }

    // 3. read_env(get_answer) with custom env + piped then
    int captured = 0;
    done = false;
    {
        auto sndr = ex::read_env(get_answer) |
                    ex::then([](int v) noexcept { return v + 100; });
        auto op = ex::connect(
            std::move(sndr),
            EnvCaptureReceiver<AnswerEnv, int>{
                AnswerEnv{get_answer, 42}, &captured, &done, nullptr, nullptr});
        ex::start(op);
        CHECK(done && captured == 142);
    }

    // 4. read_env(get_stop_token) composed with let_value + stopped_as_expected
    auto composed = ex::sync_wait(
        ex::read_env(ex::get_stop_token) |
        ex::let_value([](ex::never_stop_token) noexcept {
            return ex::just(99);
        }) |
        ex::stopped_as_expected());
    CHECK(composed.has_value());
    CHECK(composed->has_value() && **composed == 99);
}

void test_sender_adaptor_closure() {
    // Rvalue closure
    auto r1 = ex::sync_wait(ex::just(21) | ScaleClosure{{}, 2});
    CHECK(r1.has_value() && *r1 == 42);

    // Lvalue const closure
    const ScaleClosure times3{{}, 3};
    auto r2 = ex::sync_wait(ex::just(10) | times3 | ScaleClosure{{}, 4});
    CHECK(r2.has_value() && *r2 == 120);
}

void test_public_stop_callback_slot() {
    // Unstoppable token specialization is empty / zero overhead
    struct DummyCb {
        void operator()() const noexcept {}
    };
    using UnstopSlot = ex::StopCallbackSlot<ex::never_stop_token, DummyCb>;
    static_assert(!UnstopSlot::is_stoppable);
    UnstopSlot us{};
    us.emplace(ex::never_stop_token{}, DummyCb{});
    us.reset();

    // Stoppable token specialization fires callback on request_stop
    int hits = 0;
    struct HitCb {
        int* p;
        void operator()() const noexcept { ++(*p); }
    };
    ex::inplace_stop_source src;
    {
        ex::StopCallbackSlot<ex::inplace_stop_token, HitCb> slot{};
        static_assert(decltype(slot)::is_stoppable);
        slot.emplace(src.get_token(), HitCb{&hits});
        CHECK(hits == 0);
        (void)src.request_stop();
        CHECK(hits == 1);
        slot.reset();
    }
    CHECK(hits == 1);
}

void test_full_execution_pipeline_and_scope() {
    EngineConfig cfg{};
    cfg.compute_threads = 2u;
    auto eng_exp = Engine::create(cfg);
    CHECK(eng_exp.has_value());
    Engine eng = std::move(*eng_exp);

    ex::EngineScheduler sch(eng);
    auto r = ex::sync_wait(
        sch.schedule() |
        ex::then([]() noexcept { return 11; }) |
        ScaleClosure{{}, 3});
    CHECK(r.has_value() && *r == 33);

    // P3149 counting_scope sanity across split headers
    ex::counting_scope scope;
    std::atomic<int> counter{0};
    ex::ScopeSlab<512u, 4u> slab;
    for (int i = 0; i < 4; ++i) {
        auto s = ex::spawn(
            sch.schedule() | ex::then([&counter]() noexcept {
                counter.fetch_add(1, std::memory_order_relaxed);
            }),
            scope.get_token(),
            slab);
        CHECK(s.has_value());
    }
    auto j = ex::sync_wait(scope.join());
    CHECK(j.has_value());
    CHECK(counter.load(std::memory_order_relaxed) == 4);
}

} // namespace

int main() {
    test_read_env_builtin_and_custom();
    test_sender_adaptor_closure();
    test_public_stop_callback_slot();
    test_full_execution_pipeline_and_scope();
    std::puts("PASS: test_v170_execution_split");
    return 0;
}
