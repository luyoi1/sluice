// Sluice C++20 Named Module interface for modules/micro (`export module sluice.micro;`, v1.3.0).

module;

#include <sluice/micro/bridge.hpp>
#include <sluice/micro/micro_pool.hpp>
#include <sluice/micro/sharded_byte_cache.hpp>
#include <sluice/micro/spsc_queue.hpp>

export module sluice.micro;

export import sluice;

export namespace sluice {
namespace micro {

using ::sluice::micro::MicroPoolConfig;
using ::sluice::micro::MicroPoolStats;
using ::sluice::micro::MicroPool;
using ::sluice::micro::ShardedByteCacheConfig;
using ::sluice::micro::ShardedByteCacheStats;
using ::sluice::micro::ShardedByteCache;
using ::sluice::micro::BoundedSpscQueue;

} // namespace micro
} // namespace sluice
