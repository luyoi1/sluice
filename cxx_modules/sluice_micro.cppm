// Sluice C++20 Named Module interface for modules/micro (`export module sluice.micro;`, v1.3.0).

module;

#include <sluice/micro/bridge.hpp>
#include <sluice/micro/config.hpp>
#include <sluice/micro/coro_offload.hpp>
#include <sluice/micro/execution_scheduler.hpp>
#include <sluice/micro/micro_pool.hpp>
#include <sluice/micro/sharded_byte_cache.hpp>
#include <sluice/micro/spsc_queue.hpp>
#include <sluice/micro/task.hpp>
#include <sluice/micro/telemetry_adapter.hpp>

export module sluice.micro;

export import sluice;

export namespace sluice {
namespace micro {

// Task descriptors & work-stealing pool
using ::sluice::micro::MicroTaskFn;
using ::sluice::micro::MicroTask;
using ::sluice::micro::MicroTaskNode;
using ::sluice::micro::MicroPoolConfig;
using ::sluice::micro::MicroPoolStats;
using ::sluice::micro::MicroPool;
using ::sluice::micro::MicroPoolRef;

// Bridges & telemetry adapter
using ::sluice::micro::MicroCqBridge;
using ::sluice::micro::MicroGroupFanout;
using ::sluice::micro::MicroLatencyHist;
using ::sluice::micro::MicroLatencySnapshot;

// P2300 execution scheduler & coroutine offload
using ::sluice::micro::MicroScheduler;
using ::sluice::micro::MicroScheduleSender;
using ::sluice::micro::MicroScheduleAfterSender;
using ::sluice::micro::MicroBulkSender;
using ::sluice::micro::MicroBulkPipeSender;
using ::sluice::micro::MicroBulkPipeAdaptor;
using ::sluice::micro::micro_bulk;
using ::sluice::micro::MicroBatchOffloadAwaiter;
using ::sluice::micro::offload_batch_to_micro;

// Sharded byte cache & bounded SPSC queue
using ::sluice::micro::ShardedByteCacheConfig;
using ::sluice::micro::ShardedByteCacheStats;
using ::sluice::micro::ShardedByteCache;
using ::sluice::micro::BoundedSpscQueue;

} // namespace micro
} // namespace sluice
