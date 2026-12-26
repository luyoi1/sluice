#ifndef SLUICE_EXECUTION_HPP
#define SLUICE_EXECUTION_HPP

// Umbrella header for Sluice::execution (P2300 Sender/Receiver + P3149 counting_scope).
// Preserves 100% source compatibility with pre-v1.7.0 <sluice/execution.hpp> consumers.
//
// Consumers needing minimal compile-time overhead may include sub-headers directly:
//   - <sluice/execution/core.hpp>          : Stop tokens, tags, env, CPOs, concepts, read_env
//   - <sluice/execution/cq_dispatcher.hpp> : Standalone ExecutionCqDispatcher (zero <coroutine>)
//   - <sluice/execution/senders.hpp>       : EngineScheduler, schedule*, async_acquire*
//   - <sluice/execution/combinators.hpp>   : Factories & combinators (then, when_all, bulk, ...)
//   - <sluice/execution/scope.hpp>         : P3149 counting_scope, ScopeSlab, spawn*
//   - <sluice/execution/algorithms.hpp>    : sync_wait (Non-Blocking Callback Law Guard)

#include <sluice/cxx.hpp>
#include <sluice/execution/core.hpp>
#include <sluice/execution/cq_dispatcher.hpp>
#include <sluice/execution/senders.hpp>
#include <sluice/execution/combinators.hpp>
#include <sluice/execution/scope.hpp>
#include <sluice/execution/algorithms.hpp>

#endif // SLUICE_EXECUTION_HPP
