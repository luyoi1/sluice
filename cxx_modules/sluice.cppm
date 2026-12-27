// Sluice C++20 Named Module interface (`export module sluice;`, v1.3.0).
//
// Design: Global Module Fragment + `export using` re-exports of the existing
// header-only C++ wrappers (`<sluice/cxx.hpp>`, `<sluice/cxx/std_compat.hpp>`,
// and `<sluice/execution.hpp>`). Zero <coroutine> dependency.
// - Full ODR compatibility: consumers may freely mix `import sluice;` and
//   `#include <sluice/cxx.hpp>` / `#include <sluice/execution.hpp>` in the
//   same translation unit or program.

module;

#include <sluice/cxx.hpp>
#include <sluice/cxx/std_compat.hpp>
#include <sluice/execution.hpp>

export module sluice;

export namespace sluice {

namespace cxx {

// Core error / status / expected / span / primitives
using ::sluice::cxx::Error;
using ::sluice::cxx::Expected;
using ::sluice::cxx::Status;
using ::sluice::cxx::Unexpected;
using ::sluice::cxx::in_place_t;
using ::sluice::cxx::in_place;
using ::sluice::cxx::unexpect_t;
using ::sluice::cxx::unexpect;
using ::sluice::cxx::unexpected;
using ::sluice::cxx::Span;
using ::sluice::cxx::ByteSpan;
using ::sluice::cxx::ConstByteSpan;
using ::sluice::cxx::as_bytes;
using ::sluice::cxx::as_writable_bytes;
using ::sluice::cxx::dynamic_extent;
using ::sluice::cxx::from_raw_error;
using ::sluice::cxx::status_from_raw;
using ::sluice::cxx::to_raw;
using ::sluice::cxx::to_raw_priority;
using ::sluice::cxx::Priority;
using ::sluice::cxx::PriorityFlags;
using ::sluice::cxx::LaneClass;
using ::sluice::cxx::CqEventKind;
using ::sluice::cxx::OpStorage;
using ::sluice::cxx::TaskNode;
using ::sluice::cxx::CqRef;
using ::sluice::cxx::GroupRef;

// std_compat feature indicators & interop helpers (NB-11)
using ::sluice::cxx::has_std_expected;
using ::sluice::cxx::has_std_ranges;
using ::sluice::cxx::has_std_unreachable;
using ::sluice::cxx::has_cpp_assume;
#if SLUICE_CXX_HAS_STD_EXPECTED
using ::sluice::cxx::to_std_expected;
using ::sluice::cxx::from_std_expected;
#endif
#if SLUICE_CXX_HAS_STD_SPAN
using ::sluice::cxx::to_std_span;
using ::sluice::cxx::from_std_span;
#endif

// Configurations & stats
using ::sluice::cxx::EngineConfig;
using ::sluice::cxx::EngineStats;
using ::sluice::cxx::EngineLatency;
using ::sluice::cxx::GateConfig;
using ::sluice::cxx::GateStats;
using ::sluice::cxx::LaneConfig;
using ::sluice::cxx::LaneStats;
using ::sluice::cxx::LaneLatency;
using ::sluice::cxx::LaneOps;
using ::sluice::cxx::TypedLaneOps;
using ::sluice::cxx::SlotWorkspaceOps;
using ::sluice::cxx::TypedSlotWorkspaceOps;
using ::sluice::cxx::CqConfig;
using ::sluice::cxx::OpAttrs;
using ::sluice::cxx::CommitterConfig;
using ::sluice::cxx::CommitterDrainMode;
using ::sluice::cxx::CommitterStats;
using ::sluice::cxx::CommitterDrainResult;
using ::sluice::cxx::WindowWatchToken;
using ::sluice::cxx::WindowWatchResult;
using ::sluice::cxx::kCommitterWatchNextAdvance;
using ::sluice::cxx::CqDrainFlags;
using ::sluice::cxx::TraceMask;
using ::sluice::cxx::TraceDrainFlags;
using ::sluice::cxx::TraceDrainResult;
using ::sluice::cxx::GroupStats;
using ::sluice::cxx::TimerConfig;
using ::sluice::cxx::TimerMode;
using ::sluice::cxx::LatencyHist;

// Engine, Gate, Lane, CQ, Committer, Group, Timer
using ::sluice::cxx::Engine;
using ::sluice::cxx::EngineRef;
using ::sluice::cxx::TrackedOpGuard;
using ::sluice::cxx::ByteGate;
using ::sluice::cxx::GateRef;
using ::sluice::cxx::Lease;
using ::sluice::cxx::GateAcquireOutcome;
using ::sluice::cxx::ResourceLane;
using ::sluice::cxx::LaneRef;
using ::sluice::cxx::TypedResourceLane;
using ::sluice::cxx::TypedLaneRef;
using ::sluice::cxx::LaneSyncResult;
using ::sluice::cxx::LaneRunOutcome;
using ::sluice::cxx::TokenResourceLane;
using ::sluice::cxx::TokenLaneRef;
using ::sluice::cxx::TypedTokenResourceLane;
using ::sluice::cxx::TypedTokenLaneRef;
using ::sluice::cxx::PermitGuard;
using ::sluice::cxx::TypedPermitGuard;
using ::sluice::cxx::PermitAcquireOutcome;
using ::sluice::cxx::TypedPermitAcquireOutcome;
using ::sluice::cxx::CompletionQueue;
using ::sluice::cxx::CqNode;
using ::sluice::cxx::CheckedCqNode;
using ::sluice::cxx::CqEvent;
using ::sluice::cxx::CqDrainResult;
using ::sluice::cxx::CqRawDrainResult;
using ::sluice::cxx::ScopedCqCloser;
using ::sluice::cxx::OrderedCommitter;
using ::sluice::cxx::TypedOrderedCommitter;
using ::sluice::cxx::ValueOrderedCommitter;
using ::sluice::cxx::StreamingOrderedCommitter;
using ::sluice::cxx::TypedStreamingCommitter;
using ::sluice::cxx::TaskGroup;
using ::sluice::cxx::ScopedTaskGroup;
using ::sluice::cxx::ScopedGroupExitPolicy;
using ::sluice::cxx::Timer;
using ::sluice::cxx::TimerRef;

// C ABI batch descriptors & thread-context query for pure-module consumers
using ::slc_engine_batch_item_t;
using ::slc_committer_batch_item_t;
using ::slc_cq_event_t;
using ::slc_err_t;
using ::slc_priority_t;
using ::slc_lane_class_t;
using ::slc_lease_token_t;
using ::slc_permit_token_t;
using ::slc_thread_context_flags;

inline constexpr uint32_t kThreadCtxInWorker   = SLC_THREAD_CTX_IN_WORKER;
inline constexpr uint32_t kThreadCtxInCallback = SLC_THREAD_CTX_IN_CALLBACK;
inline constexpr uint32_t kThreadCtxInTimer    = SLC_THREAD_CTX_IN_TIMER;

} // namespace cxx

namespace execution {

using ::sluice::execution::has_std_execution;
using ::sluice::execution::std_interop_enabled;
using ::sluice::execution::std_interop_is_stdexec;

using ::sluice::execution::never_stop_token;
using ::sluice::execution::stoppable_token;
using ::sluice::execution::unstoppable_token;
using ::sluice::execution::stop_callback_for_t;
using ::sluice::execution::inplace_stop_source;
using ::sluice::execution::inplace_stop_token;
using ::sluice::execution::inplace_stop_callback;

using ::sluice::execution::sender_t;
using ::sluice::execution::receiver_t;
using ::sluice::execution::operation_state_t;
using ::sluice::execution::scheduler_t;
using ::sluice::execution::empty_env;
using ::sluice::execution::forward_progress_guarantee;
using ::sluice::execution::completion_signatures;
using ::sluice::execution::prop;
using ::sluice::execution::env;
using ::sluice::execution::env_of_t;
using ::sluice::execution::stop_token_of_t;

using ::sluice::execution::forwarding_query_t;
using ::sluice::execution::forwarding_query;
using ::sluice::execution::get_stop_token_t;
using ::sluice::execution::get_stop_token;
using ::sluice::execution::get_scheduler_t;
using ::sluice::execution::get_scheduler;
using ::sluice::execution::get_completion_scheduler_t;
using ::sluice::execution::get_completion_scheduler;
using ::sluice::execution::get_forward_progress_guarantee_t;
using ::sluice::execution::get_forward_progress_guarantee;
using ::sluice::execution::get_env_t;
using ::sluice::execution::get_env;
using ::sluice::execution::get_completion_signatures_t;
using ::sluice::execution::get_completion_signatures;
using ::sluice::execution::set_value_t;
using ::sluice::execution::set_value;
using ::sluice::execution::set_error_t;
using ::sluice::execution::set_error;
using ::sluice::execution::set_stopped_t;
using ::sluice::execution::set_stopped;
using ::sluice::execution::start_t;
using ::sluice::execution::start;
using ::sluice::execution::connect_t;
using ::sluice::execution::connect;
using ::sluice::execution::schedule_t;
using ::sluice::execution::schedule_cpo;

using ::sluice::execution::receiver;
using ::sluice::execution::operation_state;
using ::sluice::execution::sender;
using ::sluice::execution::sender_in;
using ::sluice::execution::sender_to;
using ::sluice::execution::scheduler;
using ::sluice::execution::check_sender_contract;
using ::sluice::execution::StopCallbackSlot;
using ::sluice::execution::sender_adaptor_closure;
using ::sluice::execution::operator|;
using ::sluice::execution::ReadEnvSender;
using ::sluice::execution::read_env;

using ::sluice::execution::ExecutionCqDispatcher;
using ::sluice::execution::ScheduleOpts;
using ::sluice::execution::EngineScheduler;
using ::sluice::execution::ScheduleSender;
using ::sluice::execution::schedule;
using ::sluice::execution::TimerScheduleOpts;
using ::sluice::execution::ScheduleAfterSender;
using ::sluice::execution::schedule_after;
using ::sluice::execution::schedule_at;
using ::sluice::execution::GateAcquireOpts;
using ::sluice::execution::GateAcquireSender;
using ::sluice::execution::async_acquire;
using ::sluice::execution::PermitAcquireOpts;
using ::sluice::execution::PermitAcquireSender;
using ::sluice::execution::async_acquire_permit;

using ::sluice::execution::just;
using ::sluice::execution::just_error;
using ::sluice::execution::just_stopped;
using ::sluice::execution::then;
using ::sluice::execution::upon_error;
using ::sluice::execution::upon_stopped;
using ::sluice::execution::let_value;
using ::sluice::execution::let_error;
using ::sluice::execution::let_stopped;
using ::sluice::execution::when_all;
using ::sluice::execution::when_any;
using ::sluice::execution::bulk;
using ::sluice::execution::bulk_chunked;
#if defined(SLC_ABI_VERSION_1_7)
using ::sluice::execution::with_timeout;
#endif
using ::sluice::execution::starts_on;
using ::sluice::execution::continues_on;
using ::sluice::execution::as_expected;
using ::sluice::execution::stopped_as_expected;
#if SLUICE_EXEC_STD_INTEROP
using ::sluice::execution::sluice_error_category;
using ::sluice::execution::make_error_code;
using ::sluice::execution::as_error_code;
#endif
using ::sluice::execution::ScopeSlab;
using ::sluice::execution::counting_scope;
using ::sluice::execution::nest;
using ::sluice::execution::associate;
using ::sluice::execution::SpawnSlot;
using ::sluice::execution::spawn_in;
using ::sluice::execution::spawn;
using ::sluice::execution::sync_wait;

} // namespace execution

namespace exec {
using namespace ::sluice::execution;
} // namespace exec

} // namespace sluice
