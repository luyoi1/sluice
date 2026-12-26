// Sluice C++20 Named Module interface for modules/coro_ext (`export module sluice.coro_ext;`, v1.3.0).

module;

#include <sluice/coro_ext/batch.hpp>
#include <sluice/coro_ext/broadcast.hpp>
#include <sluice/coro_ext/channel.hpp>
#include <sluice/coro_ext/combinators.hpp>
#include <sluice/coro_ext/generator.hpp>
#include <sluice/coro_ext/oneshot.hpp>
#include <sluice/coro_ext/resilience.hpp>
#include <sluice/coro_ext/scope.hpp>
#include <sluice/coro_ext/scoped_ext.hpp>
#include <sluice/coro_ext/select.hpp>
#include <sluice/coro_ext/stream_ops.hpp>
#include <sluice/coro_ext/watch.hpp>

export module sluice.coro_ext;

export import sluice.coro;

export namespace sluice {
namespace coro_ext {

// Channels, broadcast, oneshot & watch
using ::sluice::coro_ext::AsyncChannel;
using ::sluice::coro_ext::BroadcastStatus;
using ::sluice::coro_ext::BroadcastRecvResult;
using ::sluice::coro_ext::BroadcastChannel;
using ::sluice::coro_ext::Oneshot;
using ::sluice::coro_ext::OneshotRecvBranch;
using ::sluice::coro_ext::Watch;
using ::sluice::coro_ext::WatchReceiver;
using ::sluice::coro_ext::WatchReadGuard;

// Batching & async generator
using ::sluice::coro_ext::BatchStopReason;
using ::sluice::coro_ext::BatchResult;
using ::sluice::coro_ext::InlineBatch;
using ::sluice::coro_ext::PullKind;
using ::sluice::coro_ext::PullResult;
using ::sluice::coro_ext::AsyncGenerator;

// Structured concurrency scopes
using ::sluice::coro_ext::AsyncScope;
using ::sluice::coro_ext::AsyncErrScope;
using ::sluice::coro_ext::BoundedAsyncScope;
using ::sluice::coro_ext::BoundedAsyncErrScope;

// Select & combinators
using ::sluice::coro_ext::SelectPolicy;
using ::sluice::coro_ext::SelectCursor;
using ::sluice::coro_ext::SelectContext;
using ::sluice::coro_ext::select;
#if SLUICE_CXX_HAS_V17_TIMER
using ::sluice::coro_ext::with_timeout;
#endif
using ::sluice::coro_ext::when_any;

// Resilience helpers
using ::sluice::coro_ext::with_circuit_breaker;
using ::sluice::coro_ext::retry_with_backoff;
using ::sluice::coro_ext::hedged;

// Stream operators & pipe syntax
using ::sluice::coro_ext::take;
using ::sluice::coro_ext::filter;
using ::sluice::coro_ext::transform;
using ::sluice::coro_ext::batch;
using ::sluice::coro_ext::batch_with_timeout;
using ::sluice::coro_ext::timeout_each;
using ::sluice::coro_ext::buffered_ordered;
using ::sluice::coro_ext::buffer_unordered;
using ::sluice::coro_ext::merge;
using ::sluice::coro_ext::operator|;

namespace pipe {

using ::sluice::coro_ext::pipe::take;
using ::sluice::coro_ext::pipe::filter;
using ::sluice::coro_ext::pipe::transform;
using ::sluice::coro_ext::pipe::batch;
using ::sluice::coro_ext::pipe::buffered_ordered;
using ::sluice::coro_ext::pipe::buffer_unordered;

} // namespace pipe

} // namespace coro_ext
} // namespace sluice
