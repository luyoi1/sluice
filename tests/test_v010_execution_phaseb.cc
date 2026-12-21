// v0.10.0 Phase B tests for Sluice::execution (<sluice/execution.hpp>):
//   1. Queryable environments (empty_env, prop, env, get_stop_token, get_scheduler,
//      get_completion_scheduler, get_forward_progress_guarantee, forwarding_query)
//   2. Zero-alloc inplace_stop_source / inplace_stop_token / inplace_stop_callback
//      (pre-stopped inline invoke, FIFO multi-cb, pending unregister, same-thread
//      re-entrant self-destroy, cross-thread dtor sync, multi-thread stress)
//   3. 3-clause-safe cancellation bridge on schedule, schedule_after (engine-hop &
//      direct cb), async_acquire (cb, engine-hop, CQ), async_acquire_permit (CQ)
//   4. Zero-alloc combinators: upon_stopped, let_value (lvalue-ref & move-only Lease),
//      when_all (value tuple, sibling cancel on error/stopped, Lease cleanup, parent stop),
//      starts_on, continues_on
//   5. P3149 counting_scope (nest, spawn_in, ScopeSlab + spawn, join, close,
//      request_stop, ScopedTaskGroup adapter)
//   6. C++26 <execution> / stdexec interop detection macros
//
// Verified in BOTH:
//   -std=c++20 -fno-exceptions -fno-rtti -DSLUICE_CXX_FORBID_HEAP_ALLOC=1 -Wall -Wextra -Wpedantic -Werror
//   and exceptions-enabled mode, plus ASan/UBSan and TSan.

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

#if !defined(__SANITIZE_ADDRESS__) && !defined(__SANITIZE_THREAD__)
#  if defined(__has_feature)
#    if !__has_feature(address_sanitizer) && !__has_feature(thread_sanitizer)
#      define SLUICE_TEST_COUNT_NEW 1
#    endif
#  else
#    define SLUICE_TEST_COUNT_NEW 1
#  endif
#endif

// Global operator new interposer to assert strictly 0 heap allocations on hot paths.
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

struct PauseAllocScope {
#if defined(SLUICE_TEST_COUNT_NEW)
    uint8_t prev = 0u;
    PauseAllocScope() noexcept : prev(g_track_alloc.exchange(0u, std::memory_order_acq_rel)) {}
    ~PauseAllocScope() noexcept { g_track_alloc.store(prev, std::memory_order_release); }
#else
    PauseAllocScope() noexcept {}
    ~PauseAllocScope() noexcept {}
#endif
};

void wait_gate_waiter(ByteGate& gate, const std::atomic<bool>& op_done) noexcept {
    while (!op_done.load(std::memory_order_acquire)) {
        const auto st = gate.stats();
        if (st.has_value() && (st->queued_fast + st->queued_slow) > 0u) {
            return;
        }
        std::this_thread::yield();
    }
}

void wait_lane_waiter(TokenResourceLane& lane, const std::atomic<bool>& op_done) noexcept {
    while (!op_done.load(std::memory_order_acquire)) {
        const auto st = lane.stats();
        if (st.has_value() && (st->queued_fast + st->queued_slow) > 0u) {
            return;
        }
        std::this_thread::yield();
    }
}

// Compile-time checks for Phase B types, concepts & macros
static_assert(ex::stoppable_token<ex::never_stop_token>);
static_assert(ex::unstoppable_token<ex::never_stop_token>);
static_assert(ex::stoppable_token<ex::inplace_stop_token>);
static_assert(!ex::unstoppable_token<ex::inplace_stop_token>);
static_assert(sizeof(ex::inplace_stop_token) == sizeof(void*));
static_assert(std::is_trivially_copyable_v<ex::inplace_stop_token>);
static_assert(sizeof(ex::inplace_stop_source) <= 64u);
static_assert(ex::forwarding_query(ex::get_stop_token));
static_assert(ex::forwarding_query(ex::get_scheduler));
static_assert(ex::forwarding_query(ex::get_completion_scheduler<ex::set_value_t>));
static_assert(!ex::forwarding_query(ex::get_forward_progress_guarantee));
static_assert(ex::get_forward_progress_guarantee(ex::EngineScheduler{}) ==
              ex::forward_progress_guarantee::parallel);
static_assert(std::is_same_v<decltype(ex::has_std_execution), const bool>);
static_assert(std::is_same_v<decltype(ex::std_interop_enabled), const bool>);
static_assert(ex::scheduler<ex::EngineScheduler>);
static_assert(ex::sender<ex::ScheduleSender>);
static_assert(ex::sender<ex::ScheduleAfterSender>);
static_assert(ex::sender<ex::GateAcquireSender>);
static_assert(ex::sender<ex::PermitAcquireSender<PermitGuard>>);
static_assert(ex::sender<ex::counting_scope::JoinSender>);

// Custom forwarding and non-forwarding queries for environment tests
struct custom_fwd_query_t {
    [[nodiscard]] constexpr bool query(ex::forwarding_query_t) const noexcept { return true; }
    template <typename Env>
    [[nodiscard]] constexpr auto operator()(const Env& e) const noexcept {
        if constexpr (requires { e.query(*this); }) {
            return e.query(*this);
        } else {
            return -1;
        }
    }
};
struct custom_local_query_t {
    template <typename Env>
    [[nodiscard]] constexpr auto operator()(const Env& e) const noexcept {
        if constexpr (requires { e.query(*this); }) {
            return e.query(*this);
        } else {
            return -1;
        }
    }
};
inline constexpr custom_fwd_query_t   custom_fwd_query{};
inline constexpr custom_local_query_t custom_local_query{};
static_assert(ex::forwarding_query(custom_fwd_query));
static_assert(!ex::forwarding_query(custom_local_query));

// Synthetic value/error/stopped senders for testing combinators & envs
template <typename T>
struct JustSender {
    using sender_concept = ex::sender_t;
    T value;

    template <typename Env>
    static constexpr auto get_completion_signatures(Env&&) noexcept
        -> ex::completion_signatures<ex::set_value_t(T), ex::set_error_t(Error), ex::set_stopped_t()> {
        return {};
    }

    template <ex::receiver R>
    struct Op {
        using operation_state_concept = ex::operation_state_t;
        T val;
        R rcvr;
        Op(T&& v, R&& r) noexcept : val(std::move(v)), rcvr(std::move(r)) {}
        Op(const Op&) = delete;
        Op& operator=(const Op&) = delete;
        Op(Op&&) = delete;
        Op& operator=(Op&&) = delete;
        void start() noexcept {
            ex::set_value(std::move(rcvr), std::move(val));
        }
    };

    template <ex::receiver R>
    auto connect(R&& r) && noexcept -> Op<std::remove_cvref_t<R>> {
        return Op<std::remove_cvref_t<R>>(std::move(value), std::forward<R>(r));
    }
};

struct FailingSender {
    using sender_concept = ex::sender_t;
    Error err = Error::invalid_arg;
    bool  stopped = false;

    template <typename Env>
    static constexpr auto get_completion_signatures(Env&&) noexcept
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

struct EnvProbeSender {
    using sender_concept = ex::sender_t;
    int*  out_fwd = nullptr;
    int*  out_local = nullptr;
    bool* out_stop_possible = nullptr;
    bool* out_stop_requested = nullptr;
    bool* out_same_tok = nullptr;
    ex::inplace_stop_token expected_parent_tok{};

    template <typename Env>
    static constexpr auto get_completion_signatures(Env&&) noexcept
        -> ex::completion_signatures<ex::set_value_t(), ex::set_error_t(Error), ex::set_stopped_t()> {
        return {};
    }

    template <ex::receiver R>
    struct Op {
        using operation_state_concept = ex::operation_state_t;
        int*  out_fwd = nullptr;
        int*  out_local = nullptr;
        bool* out_stop_possible = nullptr;
        bool* out_stop_requested = nullptr;
        bool* out_same_tok = nullptr;
        ex::inplace_stop_token expected_parent_tok{};
        R rcvr;
        Op(int* f,
           int* l,
           bool* sp,
           bool* sr,
           bool* st_same,
           ex::inplace_stop_token exp_tok,
           R&& r) noexcept
            : out_fwd(f),
              out_local(l),
              out_stop_possible(sp),
              out_stop_requested(sr),
              out_same_tok(st_same),
              expected_parent_tok(exp_tok),
              rcvr(std::move(r)) {}
        Op(const Op&) = delete;
        Op& operator=(const Op&) = delete;
        Op(Op&&) = delete;
        Op& operator=(Op&&) = delete;
        void start() noexcept {
            const auto e = ex::get_env(rcvr);
            if (out_fwd != nullptr) {
                *out_fwd = custom_fwd_query(e);
            }
            if (out_local != nullptr) {
                *out_local = custom_local_query(e);
            }
            const auto st = ex::get_stop_token(e);
            if (out_stop_possible != nullptr) {
                *out_stop_possible = st.stop_possible();
            }
            if (out_stop_requested != nullptr) {
                *out_stop_requested = st.stop_requested();
            }
            if (out_same_tok != nullptr) {
                if constexpr (std::is_same_v<std::remove_cvref_t<decltype(st)>, ex::inplace_stop_token>) {
                    *out_same_tok = (st == expected_parent_tok);
                } else {
                    *out_same_tok = false;
                }
            }
            ex::set_value(std::move(rcvr));
        }
    };

    template <ex::receiver R>
    auto connect(R&& r) const noexcept -> Op<std::remove_cvref_t<R>> {
        return Op<std::remove_cvref_t<R>>(
            out_fwd,
            out_local,
            out_stop_possible,
            out_stop_requested,
            out_same_tok,
            expected_parent_tok,
            std::forward<R>(r));
    }
};

// Local sync_wait with caller-provided environment (supports inplace_stop_token).
template <typename ResultT, typename Env>
struct EnvSyncWaitReceiver {
    using receiver_concept = ex::receiver_t;
    ex::detail::SyncWaitState<ResultT>* state = nullptr;
    Env env_val{};

    [[nodiscard]] constexpr Env get_env() const noexcept { return env_val; }

    void set_value() && noexcept {
        if constexpr (std::is_same_v<ResultT, Status>) {
            state->result.emplace(Status::ok());
        } else {
            state->result.emplace(ResultT{});
        }
        state->finish();
    }
    template <typename T>
    void set_value(T&& v) && noexcept {
        state->result.emplace(in_place, std::forward<T>(v));
        state->finish();
    }
    template <typename T0, typename T1, typename... Rest>
    void set_value(T0&& v0, T1&& v1, Rest&&... rest) && noexcept {
        state->result.emplace(
            in_place,
            std::make_tuple(
                std::forward<T0>(v0),
                std::forward<T1>(v1),
                std::forward<Rest>(rest)...));
        state->finish();
    }
    void set_error(Error e) && noexcept {
        if constexpr (std::is_same_v<ResultT, Status>) {
            state->result.emplace(Status(e));
        } else {
            state->result.emplace(unexpect, e);
        }
        state->finish();
    }
    void set_stopped() && noexcept {
        if constexpr (std::is_same_v<ResultT, Status>) {
            state->result.emplace(Status(Error::cancelled));
        } else {
            state->result.emplace(unexpect, Error::cancelled);
        }
        state->finish();
    }
};

template <ex::sender S, typename Env>
auto sync_wait_env(S&& sndr, Env env_val) noexcept
    -> ex::detail::SyncWaitResultOf<std::remove_cvref_t<S>, Env> {
    using ResultT = ex::detail::SyncWaitResultOf<std::remove_cvref_t<S>, Env>;
    ex::detail::SyncWaitState<ResultT> state{};
    auto op = ex::connect(
        std::forward<S>(sndr), EnvSyncWaitReceiver<ResultT, Env>{&state, std::move(env_val)});
    ex::start(op);
    while (state.done.load(std::memory_order_acquire) == 0u) {
        ex::detail::wait_u32_eq(state.done, 0u);
    }
    state.wait_retired();
    return state.result.take();
}

template <ex::sender S, typename Env>
auto sync_wait_env(S&& sndr, ex::ExecutionCqDispatcher& cq_disp, Env env_val) noexcept
    -> ex::detail::SyncWaitResultOf<std::remove_cvref_t<S>, Env> {
    using ResultT = ex::detail::SyncWaitResultOf<std::remove_cvref_t<S>, Env>;
    ex::detail::SyncWaitState<ResultT> state{};
    state.wake_epoch = &cq_disp.wake_epoch();
    auto op = ex::connect(
        std::forward<S>(sndr), EnvSyncWaitReceiver<ResultT, Env>{&state, std::move(env_val)});
    ex::start(op);
    while (state.done.load(std::memory_order_acquire) == 0u) {
        (void)cq_disp.drain_once();
        if (state.done.load(std::memory_order_acquire) == 0u) {
            ex::detail::cpu_relax();
        }
    }
    state.wait_retired();
    return state.result.take();
}

// ============================================================================
// 1. Queryable Environments
// ============================================================================
void test_environments(Engine& eng) {
    AllocScope alloc;

    // empty_env defaults
    {
        ex::empty_env e{};
        auto st = ex::get_stop_token(e);
        static_assert(std::is_same_v<decltype(st), ex::never_stop_token>);
        CHECK(!st.stop_possible() && !st.stop_requested());
    }

    // prop & env first-match shadowing
    {
        ex::inplace_stop_source s1;
        ex::inplace_stop_source s2;
        ex::EngineScheduler sch(eng, ex::ScheduleOpts{Priority::p0_egress});

        auto base = ex::env{
            ex::prop{ex::get_stop_token, s1.get_token()},
            ex::prop{ex::get_scheduler, sch},
            ex::prop{custom_fwd_query, 10},
            ex::prop{custom_local_query, 20}};
        auto overlay = ex::env{
            ex::prop{ex::get_stop_token, s2.get_token()},
            base};

        CHECK(ex::get_stop_token(overlay) == s2.get_token());
        CHECK(!(ex::get_stop_token(overlay) == s1.get_token()));
        CHECK(ex::get_scheduler(overlay) == sch);
        CHECK(custom_fwd_query(overlay) == 10);
        CHECK(custom_local_query(overlay) == 20);
        CHECK(ex::get_forward_progress_guarantee(sch) == ex::forward_progress_guarantee::parallel);
    }

    // Sender get_env() completion scheduler queries
    {
        auto s_sched = ex::schedule(eng, ex::ScheduleOpts{Priority::p2_ingress});
        auto cs = ex::get_completion_scheduler<ex::set_value_t>(ex::get_env(s_sched));
        CHECK(cs.valid() && cs.native_handle() == eng.native_handle());
        CHECK(cs.opts().priority == Priority::p2_ingress);

        auto s_after_on = ex::schedule_after(eng, 10u);
        CHECK(ex::get_completion_scheduler<ex::set_value_t>(ex::get_env(s_after_on)).valid());

        ex::TimerScheduleOpts topts{};
        topts.resume_on_engine = false;
        auto s_after_off = ex::schedule_after(eng, 10u, topts);
        CHECK(!ex::get_completion_scheduler<ex::set_value_t>(ex::get_env(s_after_off)).valid());

        ByteGate gate{};
        {
            PauseAllocScope pause;
            auto gate_exp = ByteGate::create(eng, 128, 0);
            CHECK(gate_exp.has_value());
            gate = std::move(*gate_exp);
        }
        ex::GateAcquireOpts gopts{};
        gopts.resume_engine = &eng;
        auto s_gate_on = ex::async_acquire(gate, 32, gopts);
        CHECK(ex::get_completion_scheduler<ex::set_value_t>(ex::get_env(s_gate_on)).valid());
        auto s_gate_off = ex::async_acquire(gate, 32);
        CHECK(!ex::get_completion_scheduler<ex::set_value_t>(ex::get_env(s_gate_off)).valid());
        {
            PauseAllocScope pause;
            CHECK(gate.close().has_value());
        }
    }

    // Receiver env propagation through then/upon_error/upon_stopped/let_value/when_all
    {
        ex::inplace_stop_source src;
        auto my_env = ex::env{
            ex::prop{ex::get_stop_token, src.get_token()},
            ex::prop{custom_fwd_query, 77},
            ex::prop{custom_local_query, 88}};

        int fwd_val = 0;
        int local_val = 0;
        bool stop_pos = false;
        bool stop_req = true;
        bool same_tok = false;

        auto probe = EnvProbeSender{&fwd_val, &local_val, &stop_pos, &stop_req, &same_tok, src.get_token()}
            | ex::then([]() noexcept {})
            | ex::upon_error([](Error) noexcept {})
            | ex::upon_stopped([]() noexcept {})
            | ex::let_value([]() noexcept { return JustSender<int>{1}; });
        auto r1 = sync_wait_env(std::move(probe), my_env);
        CHECK(r1.has_value() && *r1 == 1);
        CHECK(fwd_val == 77 && local_val == 88 && stop_pos && !stop_req && same_tok);

        // when_all overrides get_stop_token and forwards ONLY forwarding queries
        fwd_val = 0;
        local_val = 0;
        stop_pos = false;
        same_tok = true;
        auto wa_probe = ex::when_all(
            EnvProbeSender{&fwd_val, &local_val, &stop_pos, &stop_req, &same_tok, src.get_token()},
            JustSender<int>{9});
        auto r2 = sync_wait_env(std::move(wa_probe), my_env);
        CHECK(r2.has_value() && *r2 == 9);
        CHECK(fwd_val == 77);
        CHECK(local_val == -1); // non-forwarding query must NOT propagate into when_all child
        CHECK(stop_pos && !stop_req && !same_tok);
    }

    CHECK(alloc.count() == 0u);
    std::printf("  [PASS] test_environments\n");
}

// ============================================================================
// 2. inplace_stop_source / inplace_stop_token / inplace_stop_callback
// ============================================================================
void test_inplace_stop_token() {
    AllocScope alloc;

    // 1. Default empty token
    {
        ex::inplace_stop_token empty_tok{};
        CHECK(!empty_tok.stop_possible() && !empty_tok.stop_requested());
        int hit = 0;
        ex::inplace_stop_callback cb(empty_tok, [&hit]() noexcept { ++hit; });
        CHECK(hit == 0);
    }

    // 2. Multi-callback FIFO order + idempotent request_stop
    {
        ex::inplace_stop_source src;
        int order[3] = {0, 0, 0};
        int seq = 0;
        ex::inplace_stop_callback cb1(src.get_token(), [&]() noexcept { order[0] = ++seq; });
        ex::inplace_stop_callback cb2(src.get_token(), [&]() noexcept { order[1] = ++seq; });
        ex::inplace_stop_callback cb3(src.get_token(), [&]() noexcept { order[2] = ++seq; });
        CHECK(src.request_stop());
        CHECK(!src.request_stop());
        CHECK(src.stop_requested());
        CHECK(order[0] == 1 && order[1] == 2 && order[2] == 3);
    }

    // 3. Inline immediate execution on already-stopped source
    {
        ex::inplace_stop_source src;
        CHECK(src.request_stop());
        int inline_hit = 0;
        ex::inplace_stop_callback cb(src.get_token(), [&]() noexcept { ++inline_hit; });
        CHECK(inline_hit == 1);
    }

    // 4. Unregister pending callback before request_stop
    {
        ex::inplace_stop_source src;
        int a = 0, b = 0, c = 0;
        ex::inplace_stop_callback cb1(src.get_token(), [&]() noexcept { ++a; });
        {
            ex::inplace_stop_callback cb2(src.get_token(), [&]() noexcept { ++b; });
        }
        ex::inplace_stop_callback cb3(src.get_token(), [&]() noexcept { ++c; });
        CHECK(src.request_stop());
        CHECK(a == 1 && b == 0 && c == 1);
    }

    // 5. Same-thread re-entrant self-destroying callback
    {
        ex::inplace_stop_source src;
        struct SelfDestroy {
            struct Cb {
                SelfDestroy* self;
                void operator()() const noexcept {
                    self->ran = true;
                    self->cb_slot.reset(); // destroys itself re-entrantly!
                }
            };
            bool ran = false;
            ex::detail::SlotStorage<ex::inplace_stop_callback<Cb>> cb_slot{};
        } holder;
        holder.cb_slot.emplace_with([&]() noexcept {
            return ex::inplace_stop_callback<SelfDestroy::Cb>(
                src.get_token(), SelfDestroy::Cb{&holder});
        });
        CHECK(src.request_stop());
        CHECK(holder.ran);
        CHECK(!holder.cb_slot.constructed());
    }

    // 6. Callback 1 destroys pending Callback 2 on same thread
    {
        ex::inplace_stop_source src;
        int cb2_hit = 0;
        struct Fn2 {
            int* hit;
            void operator()() const noexcept { ++(*hit); }
        };
        ex::detail::SlotStorage<ex::inplace_stop_callback<Fn2>> cb2_slot;
        ex::inplace_stop_callback cb1(src.get_token(), [&]() noexcept {
            cb2_slot.reset();
        });
        cb2_slot.emplace_with([&]() noexcept {
            return ex::inplace_stop_callback<Fn2>(src.get_token(), Fn2{&cb2_hit});
        });
        CHECK(src.request_stop());
        CHECK(cb2_hit == 0);
    }

    CHECK(alloc.count() == 0u);

    // 7. Cross-thread callback destruction synchronization (no UAF!)
    for (int iter = 0; iter < 50; ++iter) {
        ex::inplace_stop_source src;
        std::atomic<bool> entered{false};
        std::atomic<bool> finished{false};
        int payload = 42;
        struct SlowCb {
            std::atomic<bool>* entered;
            std::atomic<bool>* finished;
            int* payload;
            void operator()() const noexcept {
                entered->store(true, std::memory_order_release);
                std::this_thread::sleep_for(std::chrono::microseconds(200));
                CHECK(*payload == 42);
                finished->store(true, std::memory_order_release);
            }
        };
        ex::detail::SlotStorage<ex::inplace_stop_callback<SlowCb>> cb_slot;
        cb_slot.emplace_with([&]() noexcept {
            return ex::inplace_stop_callback<SlowCb>(
                src.get_token(), SlowCb{&entered, &finished, &payload});
        });

        std::thread stopper([&]() { (void)src.request_stop(); });
        while (!entered.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
        // Must block until SlowCb returns!
        cb_slot.reset();
        CHECK(finished.load(std::memory_order_acquire));
        payload = 0; // poison after dtor returns
        stopper.join();
    }

    // 8. Multi-thread concurrent register / destroy / request_stop stress
    for (int iter = 0; iter < 300; ++iter) {
        ex::inplace_stop_source src;
        std::atomic<int> hits{0};
        std::thread t1([&]() {
            ex::inplace_stop_callback cb(src.get_token(), [&]() noexcept {
                hits.fetch_add(1, std::memory_order_relaxed);
            });
            std::this_thread::yield();
        });
        std::thread t2([&]() {
            ex::inplace_stop_callback cb(src.get_token(), [&]() noexcept {
                hits.fetch_add(1, std::memory_order_relaxed);
            });
            std::this_thread::yield();
        });
        std::thread t3([&]() { (void)src.request_stop(); });
        t1.join();
        t2.join();
        t3.join();
        CHECK(hits.load(std::memory_order_acquire) <= 2);
    }

    std::printf("  [PASS] test_inplace_stop_token\n");
}

// ============================================================================
// 3. 3-Clause-Safe Cancellation Bridge (schedule, schedule_after, gate, permit)
// ============================================================================
void test_cancellation_bridge(Engine& eng, ex::ExecutionCqDispatcher& cq_disp) {
    // 3a. Pre-stopped token (T0) across all senders, strictly 0 alloc
    {
        ex::inplace_stop_source src;
        CHECK(src.request_stop());
        auto stop_env = ex::prop{ex::get_stop_token, src.get_token()};

        auto gate_exp = ByteGate::create(eng, 128, 0);
        CHECK(gate_exp.has_value());
        ByteGate gate = std::move(*gate_exp);

        LaneConfig lcfg{};
        lcfg.capacity_k = 1u;
        auto lane_exp = TokenResourceLane::create_ex(eng, lcfg);
        CHECK(lane_exp.has_value());
        TokenResourceLane lane = std::move(*lane_exp);

        AllocScope alloc;

        const Status rs = sync_wait_env(ex::schedule(eng), stop_env);
        CHECK(!rs.has_value() && rs.error() == Error::cancelled);

        const Status rt1 = sync_wait_env(ex::schedule_after(eng, 5000u), stop_env);
        CHECK(!rt1.has_value() && rt1.error() == Error::cancelled);

        ex::TimerScheduleOpts topts{};
        topts.resume_on_engine = false;
        const Status rt2 = sync_wait_env(ex::schedule_after(eng, 5000u, topts), stop_env);
        CHECK(!rt2.has_value() && rt2.error() == Error::cancelled);

        const auto rg1 = sync_wait_env(ex::async_acquire(gate, 64), stop_env);
        CHECK(!rg1.has_value() && rg1.error() == Error::cancelled);

        const auto rg2 = sync_wait_env(ex::async_acquire(gate, 64, cq_disp), cq_disp, stop_env);
        CHECK(!rg2.has_value() && rg2.error() == Error::cancelled);

        const auto rp = sync_wait_env(ex::async_acquire_permit(lane, cq_disp), cq_disp, stop_env);
        CHECK(!rp.has_value() && rp.error() == Error::cancelled);

        CHECK(alloc.count() == 0u);
        CHECK(lane.close().has_value());
        CHECK(gate.close().has_value());
    }

    // 3b. Active cancellation of schedule_after (both engine-hop & direct cb)
    for (int mode = 0; mode < 2; ++mode) {
        ex::TimerScheduleOpts opts{};
        opts.resume_on_engine = (mode == 0);
        ex::inplace_stop_source src;
        auto stop_env = ex::prop{ex::get_stop_token, src.get_token()};

        std::thread canceller([&]() {
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
            (void)src.request_stop();
        });
        const auto t0 = std::chrono::steady_clock::now();
        const Status st = sync_wait_env(ex::schedule_after(eng, 5000u, opts), stop_env);
        const auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - t0).count();
        canceller.join();
        CHECK(!st.has_value() && st.error() == Error::cancelled);
        CHECK(ms < 1000);
    }

    // 3c. Race stress: schedule_after cancel vs short timer firing (engine-hop & direct cb)
    for (int mode = 0; mode < 2; ++mode) {
        ex::TimerScheduleOpts opts{};
        opts.resume_on_engine = (mode == 0);
        for (int iter = 0; iter < 200; ++iter) {
            ex::inplace_stop_source src;
            auto stop_env = ex::prop{ex::get_stop_token, src.get_token()};
            std::thread canceller([&]() {
                if ((iter & 1) == 0) {
                    std::this_thread::yield();
                }
                (void)src.request_stop();
            });
            const Status st = sync_wait_env(ex::schedule_after(eng, 0u, opts), stop_env);
            canceller.join();
            CHECK(st.has_value() || st.error() == Error::cancelled);
        }
    }

    // 3d. Race stress: ByteGate async_acquire (direct cb, engine-hop, CQ mode)
    {
        auto gate_exp = ByteGate::create(eng, 64, 0);
        CHECK(gate_exp.has_value());
        ByteGate gate = std::move(*gate_exp);

        for (int mode = 0; mode < 3; ++mode) {
            for (int iter = 0; iter < 200; ++iter) {
                auto held_exp = gate.try_acquire(LaneClass::fast, 64);
                CHECK(held_exp.has_value());
                Lease held = std::move(*held_exp);

                ex::inplace_stop_source src;
                auto stop_env = ex::prop{ex::get_stop_token, src.get_token()};
                ex::GateAcquireOpts opts{};
                opts.try_fast_path = false;
                if (mode == 1) {
                    opts.resume_engine = &eng;
                }

                std::atomic<bool> op_done{false};
                std::thread releaser([&]() {
                    wait_gate_waiter(gate, op_done);
                    CHECK(held.reset().has_value());
                });
                std::thread canceller([&]() {
                    if ((iter & 1) == 0) {
                        wait_gate_waiter(gate, op_done);
                    }
                    (void)src.request_stop();
                });

                Expected<Lease, Error> res = (mode == 2)
                    ? sync_wait_env(ex::async_acquire(gate, 64, cq_disp, opts), cq_disp, stop_env)
                    : sync_wait_env(ex::async_acquire(gate, 64, opts), stop_env);
                op_done.store(true, std::memory_order_release);
                releaser.join();
                canceller.join();

                if (res.has_value()) {
                    CHECK(res->valid());
                    CHECK(res->reset().has_value());
                } else {
                    CHECK(res.error() == Error::cancelled);
                }
            }
        }
        // Verify zero leaked bytes
        const auto gst = gate.stats();
        CHECK(gst.has_value() && gst->used_bytes == 0);
        CHECK(gate.close().has_value());
    }

    // 3e. Race stress: TokenResourceLane async_acquire_permit (CQ mode)
    {
        LaneConfig lcfg{};
        lcfg.capacity_k = 1u;
        auto lane_exp = TokenResourceLane::create_ex(eng, lcfg);
        CHECK(lane_exp.has_value());
        TokenResourceLane lane = std::move(*lane_exp);

        for (int iter = 0; iter < 200; ++iter) {
            auto held_exp = lane.try_acquire_permit(LaneClass::fast);
            CHECK(held_exp.has_value());
            PermitGuard held = std::move(*held_exp);

            ex::inplace_stop_source src;
            auto stop_env = ex::prop{ex::get_stop_token, src.get_token()};
            ex::PermitAcquireOpts opts{};
            opts.try_fast_path = false;

            std::atomic<bool> op_done{false};
            std::thread releaser([&]() {
                wait_lane_waiter(lane, op_done);
                CHECK(held.reset().has_value());
            });
            std::thread canceller([&]() {
                if ((iter & 1) == 0) {
                    wait_lane_waiter(lane, op_done);
                }
                (void)src.request_stop();
            });

            auto res = sync_wait_env(
                ex::async_acquire_permit(lane, cq_disp, opts), cq_disp, stop_env);
            op_done.store(true, std::memory_order_release);
            releaser.join();
            canceller.join();

            if (res.has_value()) {
                CHECK(res->valid());
                CHECK(res->reset().has_value());
            } else {
                CHECK(res.error() == Error::cancelled);
            }
        }
        const auto lst = lane.stats();
        CHECK(lst.has_value() && lst->active_permits == 0u);
        CHECK(lane.close().has_value());
    }

    std::printf("  [PASS] test_cancellation_bridge\n");
}

// ============================================================================
// 4. Zero-Alloc Combinators: upon_stopped, let_value, when_all, starts_on, continues_on
// ============================================================================
void test_combinators(Engine& eng) {
    auto gate_exp = ByteGate::create(eng, 128, 0);
    CHECK(gate_exp.has_value());
    ByteGate gate = std::move(*gate_exp);

    AllocScope alloc;

    // 4a. upon_stopped recovery + value/error pass-through
    {
        auto r1 = ex::sync_wait(
            FailingSender{Error::timeout, true} | ex::upon_stopped([]() noexcept -> int { return 77; }));
        CHECK(r1.has_value() && *r1 == 77);

        auto r2 = ex::sync_wait(
            FailingSender{Error::timeout, false} | ex::upon_stopped([]() noexcept -> int { return 77; }));
        CHECK(!r2.has_value() && r2.error() == Error::timeout);

        auto r3 = ex::sync_wait(
            JustSender<int>{5} | ex::upon_stopped([]() noexcept -> int { return 77; }));
        CHECK(r3.has_value() && *r3 == 5);
    }

    // 4b. let_value: P2300 lvalue-ref lifetime rule across async Engine hop
    {
        auto s = JustSender<int>{21}
            | ex::let_value([&eng](int& x) noexcept {
                  return ex::schedule(eng) | ex::then([&x]() noexcept -> int { return x * 2; });
              });
        auto r = ex::sync_wait(std::move(s));
        CHECK(r.has_value() && *r == 42);
    }

    // 4c. let_value: move-only Lease lambda
    {
        auto s = ex::async_acquire(gate, 64)
            | ex::let_value([&eng](Lease l) noexcept {
                  return ex::schedule(eng) | ex::then([lease = std::move(l)]() mutable noexcept -> bool {
                      const bool ok = lease.valid();
                      (void)lease.reset();
                      return ok;
                  });
              });
        auto r = ex::sync_wait(std::move(s));
        CHECK(r.has_value() && *r);
    }

    // 4d. when_all value tuples (N=1, void+void, int+void, int+int+Lease)
    {
        auto r1 = ex::sync_wait(ex::when_all(JustSender<int>{11}));
        CHECK(r1.has_value() && *r1 == 11);

        const Status r2 = ex::sync_wait(ex::when_all(ex::schedule(eng), ex::schedule(eng)));
        CHECK(r2.has_value());

        auto r3 = ex::sync_wait(ex::when_all(
            ex::schedule(eng) | ex::then([]() noexcept -> int { return 10; }),
            ex::schedule(eng)));
        CHECK(r3.has_value() && *r3 == 10);

        auto r4 = ex::sync_wait(ex::when_all(
            ex::schedule(eng) | ex::then([]() noexcept -> int { return 3; }),
            JustSender<int>{4},
            ex::async_acquire(gate, 64)));
        CHECK(r4.has_value());
        CHECK(std::get<0>(*r4) == 3);
        CHECK(std::get<1>(*r4) == 4);
        CHECK(std::get<2>(*r4).valid());
        CHECK(std::get<2>(*r4).reset().has_value());
    }

    // 4e. when_all sibling cancellation on error / stopped + Lease cleanup
    {
        const auto t0 = std::chrono::steady_clock::now();
        auto r_err = ex::sync_wait(ex::when_all(
            ex::schedule_after(eng, 5000u),
            FailingSender{Error::timeout, false}));
        const auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - t0).count();
        CHECK(!r_err.has_value() && r_err.error() == Error::timeout);
        CHECK(ms < 1000);

        auto r_stop = ex::sync_wait(ex::when_all(
            ex::schedule_after(eng, 5000u),
            FailingSender{Error::invalid_arg, true}));
        CHECK(!r_stop.has_value() && r_stop.error() == Error::cancelled);

        // Partial success: Lease acquired by child 0 must be deterministically released when child 1 fails.
        auto r_leak = ex::sync_wait(ex::when_all(
            ex::async_acquire(gate, 64),
            FailingSender{Error::busy, false}));
        CHECK(!r_leak.has_value() && r_leak.error() == Error::busy);
        const auto gst = gate.stats();
        CHECK(gst.has_value() && gst->used_bytes == 0);
    }

    // 4f. starts_on & continues_on
    {
        ex::EngineScheduler sched(eng, ex::ScheduleOpts{Priority::p0_egress});
        std::atomic<uint32_t> flags_start{0u};
        auto r_so = ex::sync_wait(
            ex::starts_on(sched, EnvProbeSender{} | ex::then([&flags_start]() noexcept -> int {
                flags_start.store(slc_thread_context_flags(), std::memory_order_relaxed);
                return 55;
            })));
        CHECK(r_so.has_value() && *r_so == 55);
        CHECK((flags_start.load(std::memory_order_relaxed) & SLC_THREAD_CTX_IN_WORKER) != 0u);

        std::atomic<uint32_t> flags_cont{0u};
        auto r_co = ex::sync_wait(
            JustSender<int>{66}
            | ex::continues_on(sched)
            | ex::then([&flags_cont](int v) noexcept -> int {
                  flags_cont.store(slc_thread_context_flags(), std::memory_order_relaxed);
                  return v + 1;
              }));
        CHECK(r_co.has_value() && *r_co == 67);
        CHECK((flags_cont.load(std::memory_order_relaxed) & SLC_THREAD_CTX_IN_WORKER) != 0u);

        auto r_co_err = ex::sync_wait(
            FailingSender{Error::over_budget, false} | ex::continues_on(sched));
        CHECK(!r_co_err.has_value() && r_co_err.error() == Error::over_budget);
    }

    CHECK(alloc.count() == 0u);
    CHECK(gate.close().has_value());
    std::printf("  [PASS] test_combinators\n");
}

// ============================================================================
// 5. P3149 counting_scope (nest, spawn_in, ScopeSlab + spawn, close, join, ScopedTaskGroup)
// ============================================================================
void test_counting_scope(Engine& eng) {
    AllocScope alloc;

    // 5a. Unused scope join completes immediately
    {
        ex::counting_scope scope;
        const Status js = ex::sync_wait(scope.join());
        CHECK(js.has_value());
        CHECK(scope.is_closed());
        CHECK(!scope.try_associate());
    }

    // 5b. nest() lazy association, stop injection, and post-close rejection
    {
        ex::counting_scope scope;
        auto s = ex::nest(
            ex::schedule(eng) | ex::then([]() noexcept -> int { return 123; }),
            scope.get_token());
        auto r = ex::sync_wait(std::move(s));
        CHECK(r.has_value() && *r == 123);
        CHECK(scope.count() == 0u);

        scope.close();
        CHECK(scope.is_closed());
        auto r_closed = ex::sync_wait(ex::nest(JustSender<int>{1}, scope.get_token()));
        CHECK(!r_closed.has_value() && r_closed.error() == Error::cancelled);
        CHECK(ex::sync_wait(scope.join()).has_value());
    }

    // 5c. spawn_in() stack single-slot + busy rejection + idle upon join()
    {
        ex::counting_scope scope;
        std::atomic<int> done{0};
        auto make_work = [&]() noexcept {
            return ex::schedule(eng) | ex::then([&done]() noexcept {
                done.fetch_add(1, std::memory_order_release);
            });
        };
        using WorkSndr = decltype(make_work());
        ex::SpawnSlot<WorkSndr> slot;
        CHECK(slot.is_idle());
        CHECK(ex::spawn_in(slot, make_work(), scope.get_token()).has_value());
        CHECK(ex::sync_wait(scope.join()).has_value());
        CHECK(slot.is_idle());
        CHECK(done.load(std::memory_order_acquire) == 1);

        // Post-join spawn_in rejected cleanly
        const Status post_st = ex::spawn_in(slot, make_work(), scope.get_token());
        CHECK(!post_st.has_value() && post_st.error() == Error::busy);
        CHECK(slot.is_idle());
    }

    // 5d. ScopeSlab + spawn(): fan-out, exhaustion -> no_mem, in_use()==0 on join()
    {
        ex::counting_scope scope;
        ex::ScopeSlab<1024u, 4u> slab;
        std::atomic<int> counter{0};

        auto make_work = [&]() noexcept {
            return ex::schedule_after(eng, 50u) | ex::then([&counter]() noexcept {
                counter.fetch_add(1, std::memory_order_release);
            });
        };

        for (int i = 0; i < 4; ++i) {
            const Status st = ex::spawn(make_work(), scope.get_token(), slab);
            CHECK(st.has_value());
        }
        // 5th spawn must fail with no_mem without leaking count!
        const Status full_st = ex::spawn(make_work(), scope.get_token(), slab);
        CHECK(!full_st.has_value() && full_st.error() == Error::no_mem);
        CHECK(scope.count() <= 4u);

        scope.close();
        CHECK(ex::spawn(make_work(), scope.get_token(), slab).error() == Error::busy);
        CHECK(ex::sync_wait(scope.join()).has_value());
        CHECK(slab.in_use() == 0u);
        CHECK(counter.load(std::memory_order_acquire) == 4);
    }

    // 5e. request_stop() cancels spawned long timers immediately
    {
        ex::counting_scope scope;
        ex::ScopeSlab<1024u, 4u> slab;
        for (int i = 0; i < 4; ++i) {
            CHECK(ex::spawn(ex::schedule_after(eng, 5000u), scope.get_token(), slab).has_value());
        }
        const auto t0 = std::chrono::steady_clock::now();
        CHECK(scope.request_stop());
        scope.close();
        CHECK(ex::sync_wait(scope.join()).has_value());
        const auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - t0).count();
        CHECK(slab.in_use() == 0u);
        CHECK(ms < 1000);
    }

    CHECK(alloc.count() == 0u);

    // 5f. ScopedTaskGroup adapter integration
    {
        auto sg_exp = ScopedTaskGroup::create(eng, LaneClass::fast);
        CHECK(sg_exp.has_value());
        ScopedTaskGroup sg = std::move(*sg_exp);
        CHECK(sg.valid());
        ex::counting_scope scope(sg);
        CHECK(scope.group().native_handle() == sg.ref().native_handle());
        CHECK(scope.get_token().group().native_handle() == sg.ref().native_handle());
        CHECK(scope.request_stop());
        CHECK(scope.stop_token().stop_requested());
        scope.close();
        CHECK(ex::sync_wait(scope.join()).has_value());
    }

#if !SLUICE_CXX_HEAP_ALLOC_FORBIDDEN
    // 5g. Heap spawn() overload with over-aligned (alignas(64)) captured payload
    {
        struct alignas(64) OverAlignedPayload {
            uint64_t magic = 0x51A1C0FFEEULL;
        };
        ex::counting_scope scope;
        std::atomic<bool> ok{false};
        OverAlignedPayload payload{};
        auto work = ex::schedule(eng) | ex::then([p = payload, &ok]() noexcept {
            const bool aligned = (reinterpret_cast<std::uintptr_t>(&p) % 64u) == 0u;
            ok.store(aligned && p.magic == 0x51A1C0FFEEULL, std::memory_order_release);
        });
        const Status st = ex::spawn(std::move(work), scope.get_token());
        CHECK(st.has_value());
        scope.close();
        CHECK(ex::sync_wait(scope.join()).has_value());
        CHECK(ok.load(std::memory_order_acquire));
    }
#endif

    std::printf("  [PASS] test_counting_scope\n");
}

// ============================================================================
// 6. Issue #74 Regressions: upon_error / upon_stopped signatures, Error&&-only
//    callable, copyable lvalue combinator arguments, and Clang 18 get_env
// ============================================================================
struct ErrorOnlySender {
    using sender_concept = ex::sender_t;
    Error err = Error::timeout;

    template <typename Env>
    static constexpr auto get_completion_signatures(Env&&) noexcept
        -> ex::completion_signatures<ex::set_error_t(Error)> {
        return {};
    }

    template <ex::receiver R>
    struct Op {
        using operation_state_concept = ex::operation_state_t;
        Error err;
        R rcvr;
        Op(Error e, R&& r) noexcept : err(e), rcvr(std::move(r)) {}
        Op(const Op&) = delete;
        Op& operator=(const Op&) = delete;
        Op(Op&&) = delete;
        Op& operator=(Op&&) = delete;
        void start() noexcept { ex::set_error(std::move(rcvr), err); }
    };

    template <ex::receiver R>
    auto connect(R&& r) const noexcept -> Op<std::remove_cvref_t<R>> {
        return Op<std::remove_cvref_t<R>>(err, std::forward<R>(r));
    }
};

struct VoidOrFailSender {
    using sender_concept = ex::sender_t;
    bool stopped = false;

    template <typename Env>
    static constexpr auto get_completion_signatures(Env&&) noexcept
        -> ex::completion_signatures<ex::set_value_t(), ex::set_error_t(Error), ex::set_stopped_t()> {
        return {};
    }

    template <ex::receiver R>
    struct Op {
        using operation_state_concept = ex::operation_state_t;
        bool stopped;
        R rcvr;
        Op(bool st, R&& r) noexcept : stopped(st), rcvr(std::move(r)) {}
        Op(const Op&) = delete;
        Op& operator=(const Op&) = delete;
        Op(Op&&) = delete;
        Op& operator=(Op&&) = delete;
        void start() noexcept {
            if (stopped) {
                ex::set_stopped(std::move(rcvr));
            } else {
                ex::set_value(std::move(rcvr));
            }
        }
    };

    template <ex::receiver R>
    auto connect(R&& r) const noexcept -> Op<std::remove_cvref_t<R>> {
        return Op<std::remove_cvref_t<R>>(stopped, std::forward<R>(r));
    }
};

struct StoppedOnlySender {
    using sender_concept = ex::sender_t;

    template <typename Env>
    static constexpr auto get_completion_signatures(Env&&) noexcept
        -> ex::completion_signatures<ex::set_stopped_t()> {
        return {};
    }

    template <ex::receiver R>
    struct Op {
        using operation_state_concept = ex::operation_state_t;
        R rcvr;
        explicit Op(R&& r) noexcept : rcvr(std::move(r)) {}
        Op(const Op&) = delete;
        Op& operator=(const Op&) = delete;
        Op(Op&&) = delete;
        Op& operator=(Op&&) = delete;
        void start() noexcept { ex::set_stopped(std::move(rcvr)); }
    };

    template <ex::receiver R>
    auto connect(R&& r) const noexcept -> Op<std::remove_cvref_t<R>> {
        return Op<std::remove_cvref_t<R>>(std::forward<R>(r));
    }
};

struct RvalueErrorOnlyIntFn {
    int operator()(Error&& e) && noexcept {
        return (e == Error::timeout) ? 42 : -1;
    }
    int operator()(Error&) = delete;
    int operator()(const Error&) = delete;
};

struct RvalueErrorOnlyVoidFn {
    int* out = nullptr;
    void operator()(Error&& e) && noexcept {
        if (out != nullptr) {
            *out = (e == Error::busy) ? 1 : 0;
        }
    }
    void operator()(Error&) = delete;
    void operator()(const Error&) = delete;
};

void test_issue74_regressions(Engine& eng) {
    AllocScope alloc;

    // 6a. upon_error completion signatures include recovery value type & remove set_error_t(Error)
    {
        auto s_err_only = ErrorOnlySender{Error::timeout}
            | ex::upon_error([](Error) noexcept -> int { return 42; });
        using Sigs = ex::detail::CompletionSigsOf<decltype(s_err_only)>;
        static_assert(std::is_same_v<Sigs, ex::completion_signatures<ex::set_value_t(int)>>);
        auto r = ex::sync_wait(std::move(s_err_only));
        CHECK(r.has_value() && *r == 42);

        auto s_void_plus_int = VoidOrFailSender{false}
            | ex::upon_error([](Error) noexcept -> int { return 99; });
        using Sigs2 = ex::detail::CompletionSigsOf<decltype(s_void_plus_int)>;
        static_assert(std::is_same_v<
            Sigs2,
            ex::completion_signatures<ex::set_value_t(), ex::set_stopped_t(), ex::set_value_t(int)>>);

        auto s_dedup = FailingSender{Error::timeout, false}
            | ex::upon_error([](Error) noexcept -> int { return 55; });
        using Sigs3 = ex::detail::CompletionSigsOf<decltype(s_dedup)>;
        static_assert(std::is_same_v<
            Sigs3,
            ex::completion_signatures<ex::set_value_t(int), ex::set_stopped_t()>>);
        auto r3 = ex::sync_wait(std::move(s_dedup));
        CHECK(r3.has_value() && *r3 == 55);
    }

    // 6b. upon_stopped preserves upstream set_value_t() while merging set_value_t(Ret) (deduped)
    {
        auto s_void_stopped = VoidOrFailSender{false}
            | ex::upon_stopped([]() noexcept -> int { return 77; });
        using Sigs = ex::detail::CompletionSigsOf<decltype(s_void_stopped)>;
        static_assert(std::is_same_v<
            Sigs,
            ex::completion_signatures<ex::set_value_t(), ex::set_error_t(Error), ex::set_value_t(int)>>);

        auto s_dedup = FailingSender{Error::timeout, true}
            | ex::upon_stopped([]() noexcept -> int { return 77; });
        using Sigs2 = ex::detail::CompletionSigsOf<decltype(s_dedup)>;
        static_assert(std::is_same_v<
            Sigs2,
            ex::completion_signatures<ex::set_value_t(int), ex::set_error_t(Error)>>);

        auto s_stopped_only = StoppedOnlySender{}
            | ex::upon_stopped([]() noexcept -> int { return 88; });
        using Sigs3 = ex::detail::CompletionSigsOf<decltype(s_stopped_only)>;
        static_assert(std::is_same_v<Sigs3, ex::completion_signatures<ex::set_value_t(int)>>);
        auto r3 = ex::sync_wait(std::move(s_stopped_only));
        CHECK(r3.has_value() && *r3 == 88);
    }

    // 6c. upon_error supports Error&&-only callables (non-void and void)
    {
        auto r1 = ex::sync_wait(ErrorOnlySender{Error::timeout} | ex::upon_error(RvalueErrorOnlyIntFn{}));
        CHECK(r1.has_value() && *r1 == 42);

        int observed = 0;
        auto r2 = ex::sync_wait(ErrorOnlySender{Error::busy} | ex::upon_error(RvalueErrorOnlyVoidFn{&observed}));
        CHECK(r2.has_value() && observed == 1);
    }

    // 6d. Combinators accept copyable lvalue callables and lvalue senders
    {
        auto fn_then = [](int v) noexcept -> int { return v + 10; };
        auto fn_err  = [](Error) noexcept -> int { return -7; };
        auto fn_stop = []() noexcept -> int { return -9; };
        auto fn_let  = [](int& v) noexcept { return JustSender<int>{v * 3}; };

        JustSender<int> lval_sndr{5};
        auto r1 = ex::sync_wait(ex::then(lval_sndr, fn_then));
        CHECK(r1.has_value() && *r1 == 15);

        FailingSender lval_fail{Error::timeout, false};
        auto r2 = ex::sync_wait(ex::upon_error(lval_fail, fn_err));
        CHECK(r2.has_value() && *r2 == -7);

        FailingSender lval_stop{Error::timeout, true};
        auto r3 = ex::sync_wait(ex::upon_stopped(lval_stop, fn_stop));
        CHECK(r3.has_value() && *r3 == -9);

        auto r4 = ex::sync_wait(ex::let_value(lval_sndr, fn_let));
        CHECK(r4.has_value() && *r4 == 15);

        auto r5 = ex::sync_wait(lval_sndr | ex::then(fn_then) | ex::upon_error(fn_err) | ex::upon_stopped(fn_stop));
        CHECK(r5.has_value() && *r5 == 15);

        JustSender<int> s_a{2};
        JustSender<int> s_b{3};
        auto r6 = ex::sync_wait(ex::when_all(s_a, s_b));
        CHECK(r6.has_value() && std::get<0>(*r6) == 2 && std::get<1>(*r6) == 3);

        auto sch = ex::EngineScheduler{eng.native_handle(), ex::ScheduleOpts{}};
        auto r7 = ex::sync_wait(ex::continues_on(lval_sndr, sch));
        CHECK(r7.has_value() && *r7 == 5);

        ex::counting_scope scope;
        auto r8 = ex::sync_wait(ex::nest(lval_sndr, scope.get_token()));
        CHECK(r8.has_value() && *r8 == 5);
        scope.close();
        CHECK(ex::sync_wait(scope.join()).has_value());
    }

    CHECK(alloc.count() == 0u);
    std::printf("  [PASS] test_issue74_regressions\n");
}

} // namespace

int main() {
    EngineConfig cfg{};
    cfg.compute_threads = 2u;
    auto eng_exp = Engine::create(cfg);
    CHECK(eng_exp.has_value());
    Engine eng = std::move(*eng_exp);

    ex::ExecutionCqDispatcher cq_disp;
    CHECK(cq_disp.init().has_value());

    test_environments(eng);
    test_inplace_stop_token();
    test_cancellation_bridge(eng, cq_disp);
    test_combinators(eng);
    test_counting_scope(eng);
    test_issue74_regressions(eng);

    CHECK(cq_disp.shutdown().has_value());
    CHECK(eng.close().has_value());

    std::printf("test_v010_execution_phaseb: ALL PASSED\n");
    return 0;
}
