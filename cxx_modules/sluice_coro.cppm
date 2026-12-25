// Sluice C++20 Named Module interface for coroutines (`export module sluice.coro;`, v1.3.0).

module;

#include <sluice/cxx/coro.hpp>
#include <sluice/execution_coro.hpp>

export module sluice.coro;

export import sluice;

export namespace sluice {

namespace cxx {
namespace coro {

using ::sluice::cxx::coro::CancelToken;
using ::sluice::cxx::coro::CancelSource;
using ::sluice::cxx::coro::CancelCallbackNode;
using ::sluice::cxx::coro::CoroEnv;
using ::sluice::cxx::coro::current_env;
using ::sluice::cxx::coro::CoroFramePool;
using ::sluice::cxx::coro::Task;
using ::sluice::cxx::coro::EngineScheduler;
using ::sluice::cxx::coro::CoroCqDispatcher;
using ::sluice::cxx::coro::sync_wait;
using ::sluice::cxx::coro::sync_wait_checked;
using ::sluice::cxx::coro::schedule_on;
using ::sluice::cxx::coro::yield_on;
using ::sluice::cxx::coro::acquire;
using ::sluice::cxx::coro::acquire_permit;
using ::sluice::cxx::coro::run_on_lane;
using ::sluice::cxx::coro::wait_done;
using ::sluice::cxx::coro::GroupPolicy;
using ::sluice::cxx::coro::when_all;
using ::sluice::cxx::coro::CoroScope;
using ::sluice::cxx::coro::CancelScope;
using ::sluice::cxx::coro::with_cancel;
using ::sluice::cxx::coro::with_group;
using ::sluice::cxx::coro::DurationMs;
using ::sluice::cxx::coro::sleep_for;
using ::sluice::cxx::coro::with_timeout;

} // namespace coro
} // namespace cxx

namespace execution {

using ::sluice::execution::as_awaitable;
using ::sluice::execution::from_task;

} // namespace execution

} // namespace sluice
