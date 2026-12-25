// Sluice C++20 Named Module interface for modules/coro_ext (`export module sluice.coro_ext;`, v1.3.0).

module;

#include <sluice/coro_ext/batch.hpp>
#include <sluice/coro_ext/channel.hpp>
#include <sluice/coro_ext/combinators.hpp>
#include <sluice/coro_ext/generator.hpp>
#include <sluice/coro_ext/scope.hpp>
#include <sluice/coro_ext/select.hpp>
#include <sluice/coro_ext/stream_ops.hpp>
#include <sluice/coro_ext/watch.hpp>

export module sluice.coro_ext;

export import sluice.coro;

export namespace sluice {
namespace coro_ext {

using ::sluice::coro_ext::AsyncChannel;
using ::sluice::coro_ext::AsyncGenerator;
using ::sluice::coro_ext::PullResult;
using ::sluice::coro_ext::Watch;
using ::sluice::coro_ext::AsyncScope;
using ::sluice::coro_ext::take;
using ::sluice::coro_ext::filter;
using ::sluice::coro_ext::transform;
using ::sluice::coro_ext::batch;
using ::sluice::coro_ext::select;
using ::sluice::coro_ext::when_any;

} // namespace coro_ext
} // namespace sluice
