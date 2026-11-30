#ifndef SLUICE_ASIO_HPP
#define SLUICE_ASIO_HPP

#include <sluice/sluice.hpp>

#include <asio/any_io_executor.hpp>
#include <asio/associated_cancellation_slot.hpp>
#include <asio/associated_executor.hpp>
#include <asio/async_result.hpp>
#include <asio/cancellation_signal.hpp>
#include <asio/execution.hpp>
#include <asio/execution_context.hpp>
#include <asio/executor_work_guard.hpp>
#include <asio/post.hpp>
#include <asio/prefer.hpp>
#include <asio/query.hpp>
#include <asio/require.hpp>
#include <asio/strand.hpp>
#include <asio/system_error.hpp>
#include <asio/system_executor.hpp>
#include <asio/version.hpp>

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <system_error>
#include <type_traits>
#include <utility>

namespace sluice {
namespace asio {

class error_category_impl final : public std::error_category {
public:
    const char* name() const noexcept override {
        return "sluice";
    }

    std::string message(int ev) const override {
        const char* s = slc_err_str(static_cast<slc_err_t>(ev));
        return s != nullptr ? std::string(s) : std::string("unknown sluice error");
    }
};

inline const std::error_category& error_category() noexcept {
    static const error_category_impl instance;
    return instance;
}

inline std::error_code make_error_code(slc_err_t rc) noexcept {
    return std::error_code(static_cast<int>(rc), error_category());
}

struct engine_handle_t {
    template <typename T>
    static constexpr bool is_applicable_property_v = true;

    static constexpr bool is_requirable = false;
    static constexpr bool is_preferable = false;
    using polymorphic_query_result_type = slc_engine_t;
};

inline constexpr engine_handle_t engine_handle{};

template <typename Allocator = std::allocator<void>>
class basic_executor {
public:
    static constexpr uint32_t flag_blocking_never = 1u << 0;
    static constexpr uint32_t flag_relationship_continuation = 1u << 1;
    static constexpr uint32_t flag_tracked = 1u << 2;

    basic_executor() noexcept = default;

    explicit basic_executor(slc_engine_t engine,
                            slc_priority_t prio = SLC_PRIO_P1_COMPUTE,
                            slc_lane_class_t lane = SLC_LANE_FAST,
                            ::asio::execution_context* ctx = nullptr,
                            uint32_t flags = 0,
                            const Allocator& alloc = Allocator{}) noexcept
        : engine_(engine),
          ctx_(ctx),
          prio_(prio),
          lane_(lane),
          flags_(flags),
          alloc_(alloc) {
        if ((flags_ & flag_tracked) != 0 && engine_ != nullptr) {
            if (slc_engine_track_op_begin(engine_) == SLC_OK) {
                tracked_held_ = true;
            } else {
                flags_ &= ~flag_tracked;
            }
        }
    }

    explicit basic_executor(Engine& engine,
                            slc_priority_t prio = SLC_PRIO_P1_COMPUTE,
                            slc_lane_class_t lane = SLC_LANE_FAST,
                            ::asio::execution_context* ctx = nullptr,
                            uint32_t flags = 0,
                            const Allocator& alloc = Allocator{}) noexcept
        : basic_executor(engine.native_handle(), prio, lane, ctx, flags, alloc) {}

    basic_executor(const basic_executor& other) noexcept
        : engine_(other.engine_),
          ctx_(other.ctx_),
          prio_(other.prio_),
          lane_(other.lane_),
          flags_(other.flags_),
          alloc_(other.alloc_) {
        if (other.tracked_held_ && engine_ != nullptr) {
            if (slc_engine_track_op_clone(engine_) == SLC_OK) {
                tracked_held_ = true;
            } else {
                flags_ &= ~flag_tracked;
            }
        } else {
            flags_ &= ~flag_tracked;
        }
    }

    basic_executor(basic_executor&& other) noexcept
        : engine_(other.engine_),
          ctx_(other.ctx_),
          prio_(other.prio_),
          lane_(other.lane_),
          flags_(other.flags_),
          tracked_held_(other.tracked_held_),
          alloc_(std::move(other.alloc_)) {
        other.tracked_held_ = false;
        other.flags_ &= ~flag_tracked;
    }

    basic_executor& operator=(const basic_executor& other) noexcept {
        if (this != &other) {
            release_tracked();
            engine_ = other.engine_;
            ctx_ = other.ctx_;
            prio_ = other.prio_;
            lane_ = other.lane_;
            flags_ = other.flags_;
            alloc_ = other.alloc_;
            if (other.tracked_held_ && engine_ != nullptr) {
                if (slc_engine_track_op_clone(engine_) == SLC_OK) {
                    tracked_held_ = true;
                } else {
                    flags_ &= ~flag_tracked;
                }
            } else {
                flags_ &= ~flag_tracked;
            }
        }
        return *this;
    }

    basic_executor& operator=(basic_executor&& other) noexcept {
        if (this != &other) {
            release_tracked();
            engine_ = other.engine_;
            ctx_ = other.ctx_;
            prio_ = other.prio_;
            lane_ = other.lane_;
            flags_ = other.flags_;
            tracked_held_ = other.tracked_held_;
            alloc_ = std::move(other.alloc_);
            other.tracked_held_ = false;
            other.flags_ &= ~flag_tracked;
        }
        return *this;
    }

    ~basic_executor() noexcept {
        release_tracked();
    }

    basic_executor with(slc_priority_t prio, slc_lane_class_t lane) const noexcept {
        return make_transformed(prio, lane, flags_, alloc_);
    }

    slc_engine_t engine() const noexcept { return engine_; }
    slc_priority_t priority() const noexcept { return prio_; }
    slc_lane_class_t lane_class() const noexcept { return lane_; }
    bool is_tracked() const noexcept { return tracked_held_; }

    bool running_in_this_thread() const noexcept {
        return engine_ != nullptr && slc_engine_in_worker_thread(engine_);
    }

    ::asio::execution_context& context() const noexcept {
        return query(::asio::execution::context);
    }

    // --- Standalone Asio Executor properties ---

    ::asio::execution_context& query(::asio::execution::context_t) const noexcept {
        if (ctx_ != nullptr) {
            return *ctx_;
        }
        return ::asio::query(::asio::system_executor{}, ::asio::execution::context);
    }

    static constexpr ::asio::execution::mapping_t query(::asio::execution::mapping_t) noexcept {
        return ::asio::execution::mapping.thread;
    }

#if defined(ASIO_VERSION) && ASIO_VERSION >= 103700
    static constexpr ::asio::execution::inline_exception_handling_t query(
        ::asio::execution::inline_exception_handling_t) noexcept {
        return ::asio::execution::inline_exception_handling.terminate;
    }
#endif

    constexpr ::asio::execution::blocking_t query(::asio::execution::blocking_t) const noexcept {
        return (flags_ & flag_blocking_never) != 0
            ? ::asio::execution::blocking_t(::asio::execution::blocking.never)
            : ::asio::execution::blocking_t(::asio::execution::blocking.possibly);
    }

    constexpr ::asio::execution::relationship_t query(::asio::execution::relationship_t) const noexcept {
        return (flags_ & flag_relationship_continuation) != 0
            ? ::asio::execution::relationship_t(::asio::execution::relationship.continuation)
            : ::asio::execution::relationship_t(::asio::execution::relationship.fork);
    }

    ::asio::execution::outstanding_work_t query(
        ::asio::execution::outstanding_work_t) const noexcept {
        return tracked_held_
            ? ::asio::execution::outstanding_work_t(::asio::execution::outstanding_work.tracked)
            : ::asio::execution::outstanding_work_t(::asio::execution::outstanding_work.untracked);
    }

    Allocator query(::asio::execution::allocator_t<void>) const noexcept {
        return alloc_;
    }

    template <typename OtherAllocator>
    Allocator query(const ::asio::execution::allocator_t<OtherAllocator>&) const noexcept {
        return alloc_;
    }

    std::size_t query(::asio::execution::occupancy_t) const noexcept {
        return engine_ != nullptr ? static_cast<std::size_t>(slc_engine_worker_count(engine_)) : 0;
    }

    slc_engine_t query(engine_handle_t) const noexcept {
        return engine_;
    }

    basic_executor require(::asio::execution::blocking_t::never_t) const noexcept {
        return make_transformed(prio_, lane_, flags_ | flag_blocking_never, alloc_);
    }

    basic_executor require(::asio::execution::blocking_t::possibly_t) const noexcept {
        return make_transformed(prio_, lane_, flags_ & ~flag_blocking_never, alloc_);
    }

    basic_executor require(::asio::execution::relationship_t::fork_t) const noexcept {
        return make_transformed(prio_, lane_, flags_ & ~flag_relationship_continuation, alloc_);
    }

    basic_executor require(::asio::execution::relationship_t::continuation_t) const noexcept {
        return make_transformed(prio_, lane_, flags_ | flag_relationship_continuation, alloc_);
    }

    basic_executor require(::asio::execution::outstanding_work_t::tracked_t) const noexcept {
        if (tracked_held_) {
            return basic_executor(CloneTag{}, engine_, prio_, lane_, ctx_, flags_ | flag_tracked, alloc_);
        }
        return basic_executor(engine_, prio_, lane_, ctx_, flags_ | flag_tracked, alloc_);
    }

    basic_executor require(::asio::execution::outstanding_work_t::untracked_t) const noexcept {
        return basic_executor(engine_, prio_, lane_, ctx_, flags_ & ~flag_tracked, alloc_);
    }

    basic_executor prefer(::asio::execution::outstanding_work_t::tracked_t) const noexcept {
        return require(::asio::execution::outstanding_work.tracked);
    }

    basic_executor prefer(::asio::execution::outstanding_work_t::untracked_t) const noexcept {
        return require(::asio::execution::outstanding_work.untracked);
    }

    template <typename ProtoAllocator>
    basic_executor<ProtoAllocator> require(
        const ::asio::execution::allocator_t<ProtoAllocator>& a) const noexcept {
        return make_transformed<ProtoAllocator>(prio_, lane_, flags_, a.value());
    }

    basic_executor<std::allocator<void>> require(
        ::asio::execution::allocator_t<void>) const noexcept {
        return make_transformed<std::allocator<void>>(prio_, lane_, flags_, std::allocator<void>());
    }

    template <typename ProtoAllocator>
    basic_executor<ProtoAllocator> prefer(
        const ::asio::execution::allocator_t<ProtoAllocator>& a) const noexcept {
        return require(a);
    }

    basic_executor<std::allocator<void>> prefer(
        ::asio::execution::allocator_t<void> a) const noexcept {
        return require(a);
    }

    /*
     * Submit a nullary callable to the underlying Sluice Engine.
     * Ownership and exception exits:
     * 1. Empty handle (engine_ == nullptr): returns immediately without consuming a named f.
     * 2. Allocation/construction failure (Traits::allocate or Traits::construct throws, e.g.
     *    std::bad_alloc): any allocation is rolled back and the exception propagates to the caller
     *    (if Traits::allocate throws, f is not consumed).
     * 3. TaskBox constructed, then L0 slc_engine_post rejects (e.g. SLC_ERR_ENGINE_CLOSING when
     *    closing_ && tracked_ops_ == 0, SLC_ERR_FORK_POISONED, or SLC_ERR_NO_MEM): synchronously
     *    destroys TaskBox (and f) via the rebound allocator and drops it without execution.
     *
     * Note: execute() always passes SLC_PRIO_FLAG_COMPLETION_DRAIN to slc_engine_post.
     * During Phase 1 Quiesce (closing_ == true && tracked_ops_ > 0), any task posted via
     * basic_executor is accepted (not restricted to a specific strand) so asio::strand
     * continuations never deadlock; once tracked_ops_ == 0, all new posts and new
     * track_op_begin registrations are rejected with SLC_ERR_ENGINE_CLOSING.
     */
    template <typename Function>
    void execute(Function&& f) const {
        using DecayFn = typename std::decay<Function>::type;
        if (engine_ == nullptr) {
            return;
        }
        struct TaskBox;
        using ReboundAlloc = typename std::allocator_traits<Allocator>::template rebind_alloc<TaskBox>;
        using Traits = std::allocator_traits<ReboundAlloc>;
        struct TaskBox {
            DecayFn fn;
            ReboundAlloc alloc;

            TaskBox(Function&& f_in, const ReboundAlloc& a_in)
                : fn(std::forward<Function>(f_in)), alloc(a_in) {}
        };

        ReboundAlloc rebound(alloc_);
        TaskBox* box = Traits::allocate(rebound, 1);
        try {
            Traits::construct(rebound, box, std::forward<Function>(f), rebound);
        } catch (...) {
            Traits::deallocate(rebound, box, 1);
            throw;
        }

        auto invoke = [](uint32_t /*slot_id*/, void* /*slot_ws*/, void* ctx) noexcept {
            auto* b = static_cast<TaskBox*>(ctx);
            b->fn();
        };
        auto destroy = [](void* ctx) noexcept {
            auto* b = static_cast<TaskBox*>(ctx);
            ReboundAlloc a = std::move(b->alloc);
            Traits::destroy(a, b);
            Traits::deallocate(a, b, 1);
        };
        const slc_priority_t prio_flags = static_cast<slc_priority_t>(
            prio_ | SLC_PRIO_FLAG_SCOPED_SLOT | SLC_PRIO_FLAG_COMPLETION_DRAIN);
        slc_err_t rc = slc_engine_post(engine_, prio_flags, lane_, invoke, box, destroy);
        if (rc != SLC_OK) {
            destroy(box);
        }
    }

    template <typename OtherAllocator>
    bool equals(const basic_executor<OtherAllocator>& b) const noexcept {
        constexpr uint32_t kCmpMask = ~flag_tracked;
        using RebindCharA = typename std::allocator_traits<Allocator>::template rebind_alloc<char>;
        using RebindCharB = typename std::allocator_traits<OtherAllocator>::template rebind_alloc<char>;
        bool alloc_eq = false;
        if constexpr (std::is_same<RebindCharA, RebindCharB>::value) {
            alloc_eq = (RebindCharA(alloc_) == RebindCharB(b.alloc_));
        }
        return engine_ == b.engine_ &&
               ctx_ == b.ctx_ &&
               prio_ == b.prio_ &&
               lane_ == b.lane_ &&
               (flags_ & kCmpMask) == (b.flags_ & kCmpMask) &&
               alloc_eq;
    }

private:
    template <typename>
    friend class basic_executor;

    struct CloneTag {};

    basic_executor(CloneTag,
                   slc_engine_t engine,
                   slc_priority_t prio,
                   slc_lane_class_t lane,
                   ::asio::execution_context* ctx,
                   uint32_t flags,
                   const Allocator& alloc) noexcept
        : engine_(engine),
          ctx_(ctx),
          prio_(prio),
          lane_(lane),
          flags_(flags),
          alloc_(alloc) {
        if ((flags_ & flag_tracked) != 0 && engine_ != nullptr) {
            if (slc_engine_track_op_clone(engine_) == SLC_OK) {
                tracked_held_ = true;
            } else {
                flags_ &= ~flag_tracked;
            }
        }
    }

    template <typename TargetAlloc = Allocator>
    basic_executor<TargetAlloc> make_transformed(slc_priority_t prio,
                                                 slc_lane_class_t lane,
                                                 uint32_t flags,
                                                 const TargetAlloc& alloc) const noexcept {
        if (tracked_held_) {
            return basic_executor<TargetAlloc>(
                typename basic_executor<TargetAlloc>::CloneTag{},
                engine_, prio, lane, ctx_, flags, alloc);
        }
        return basic_executor<TargetAlloc>(
            engine_, prio, lane, ctx_, flags & ~flag_tracked, alloc);
    }

    void release_tracked() noexcept {
        if (tracked_held_ && engine_ != nullptr) {
            (void)slc_engine_track_op_end(engine_);
            tracked_held_ = false;
        }
    }

    slc_engine_t engine_ = nullptr;
    ::asio::execution_context* ctx_ = nullptr;
    slc_priority_t prio_ = SLC_PRIO_P1_COMPUTE;
    slc_lane_class_t lane_ = SLC_LANE_FAST;
    uint32_t flags_ = 0;
    bool tracked_held_ = false;
    Allocator alloc_{};
};

template <typename AllocA, typename AllocB>
inline bool operator==(const basic_executor<AllocA>& a,
                       const basic_executor<AllocB>& b) noexcept {
    return a.equals(b);
}

template <typename AllocA, typename AllocB>
inline bool operator!=(const basic_executor<AllocA>& a,
                       const basic_executor<AllocB>& b) noexcept {
    return !(a == b);
}

using executor = basic_executor<std::allocator<void>>;

inline executor make_executor(Engine& eng,
                              slc_priority_t prio = SLC_PRIO_P1_COMPUTE,
                              slc_lane_class_t lane = SLC_LANE_FAST,
                              ::asio::execution_context* ctx = nullptr) noexcept {
    return executor(eng, prio, lane, ctx);
}

inline executor make_executor(slc_engine_t eng,
                              slc_priority_t prio = SLC_PRIO_P1_COMPUTE,
                              slc_lane_class_t lane = SLC_LANE_FAST,
                              ::asio::execution_context* ctx = nullptr) noexcept {
    return executor(eng, prio, lane, ctx);
}

namespace detail {

enum OpState : uint8_t {
    kStateInit = 0,
    kStateArmed = 1,
    kStateCancelRequested = 2,
    kStateCancelled = 3,
    kStateDone = 4,
};

template <typename T>
struct is_sluice_executor : std::false_type {};

template <typename Allocator>
struct is_sluice_executor<basic_executor<Allocator>> : std::true_type {};

template <typename T>
struct is_asio_strand : std::false_type {};

template <typename InnerEx>
struct is_asio_strand<::asio::strand<InnerEx>> : std::true_type {};

template <typename T>
struct is_erased_asio_executor : std::false_type {};

template <>
struct is_erased_asio_executor<::asio::any_io_executor> : std::true_type {};

template <typename... Props>
struct is_erased_asio_executor<::asio::execution::any_executor<Props...>> : std::true_type {};

template <typename Target, typename ErasedEx>
inline const Target* safe_erased_target(const ErasedEx& ex) noexcept {
#if !defined(ASIO_NO_TYPEID)
    if (ex.target_type() == typeid(Target)) {
        return ex.template target<Target>();
    }
    return nullptr;
#else
    (void)ex;
    return nullptr;
#endif
}

template <typename Ex>
inline slc_engine_t query_sluice_engine(const Ex& ex) noexcept {
    if constexpr (::asio::can_query_v<Ex, engine_handle_t>) {
        return ::asio::query(ex, engine_handle);
    } else if constexpr (is_asio_strand<Ex>::value) {
        return query_sluice_engine(ex.get_inner_executor());
    } else if constexpr (is_erased_asio_executor<Ex>::value) {
        if (!ex) {
            return nullptr;
        }
        if (const auto* s = safe_erased_target<::sluice::asio::executor>(ex)) {
            return s->engine();
        }
        if (const auto* st = safe_erased_target<::asio::strand<::sluice::asio::executor>>(ex)) {
            return query_sluice_engine(st->get_inner_executor());
        }
        if (const auto* st_any = safe_erased_target<::asio::strand<::asio::any_io_executor>>(ex)) {
            return query_sluice_engine(st_any->get_inner_executor());
        }
        if constexpr (!std::is_same<Ex, ::asio::any_io_executor>::value) {
            if (const auto* any_io = safe_erased_target<::asio::any_io_executor>(ex)) {
                return query_sluice_engine(*any_io);
            }
            if (const auto* st_ex = safe_erased_target<::asio::strand<Ex>>(ex)) {
                return query_sluice_engine(st_ex->get_inner_executor());
            }
        }
        return nullptr;
    } else {
        return nullptr;
    }
}

struct TrackedOpGuard {
    slc_engine_t engine = nullptr;

    TrackedOpGuard() noexcept = default;
    explicit TrackedOpGuard(slc_engine_t eng) noexcept : engine(eng) {}

    TrackedOpGuard(const TrackedOpGuard&) = delete;
    TrackedOpGuard& operator=(const TrackedOpGuard&) = delete;

    TrackedOpGuard(TrackedOpGuard&& other) noexcept : engine(other.engine) {
        other.engine = nullptr;
    }

    TrackedOpGuard& operator=(TrackedOpGuard&& other) noexcept {
        if (this != &other) {
            reset();
            engine = other.engine;
            other.engine = nullptr;
        }
        return *this;
    }

    ~TrackedOpGuard() noexcept {
        reset();
    }

    void reset() noexcept {
        if (engine != nullptr) {
            (void)slc_engine_track_op_end(engine);
            engine = nullptr;
        }
    }
};

template <typename Derived, typename HandlerT, typename TrackedEx>
struct AsyncOpBase {
    struct Payload {
        TrackedEx tracked_ex;
        TrackedOpGuard op_guard;
        HandlerT handler;

        template <typename H>
        Payload(TrackedEx tex, TrackedOpGuard guard, H&& h)
            : tracked_ex(std::move(tex)),
              op_guard(std::move(guard)),
              handler(std::forward<H>(h)) {}
    };

    using CancSlot = ::asio::associated_cancellation_slot_t<HandlerT>;

    slc_op_storage_t storage{};
    std::unique_ptr<Payload> payload;
    CancSlot slot;
    std::atomic<uint32_t> refs{1}; // Starts with initiator ref only; L0 callback ref added right before L0 call
    std::atomic<slc_op_t> op_handle{nullptr};
    std::atomic<uint8_t> state{kStateInit};

    template <typename H>
    AsyncOpBase(H&& h, TrackedEx tex, TrackedOpGuard guard, CancSlot s)
        : payload(std::make_unique<Payload>(std::move(tex), std::move(guard), std::forward<H>(h))),
          slot(std::move(s)) {}

    void add_ref() noexcept {
        refs.fetch_add(1, std::memory_order_relaxed);
    }

    void release() noexcept {
        if (refs.fetch_sub(1, std::memory_order_acq_rel) == 1) {
            delete static_cast<Derived*>(this);
        }
    }
};

template <typename Op>
struct OpRef {
    Op* ptr = nullptr;

    explicit OpRef(Op* p = nullptr, bool adopt = false) noexcept : ptr(p) {
        if (ptr != nullptr && !adopt) {
            ptr->add_ref();
        }
    }

    OpRef(const OpRef& other) noexcept : ptr(other.ptr) {
        if (ptr != nullptr) {
            ptr->add_ref();
        }
    }

    OpRef(OpRef&& other) noexcept : ptr(other.ptr) {
        other.ptr = nullptr;
    }

    OpRef& operator=(const OpRef&) = delete;
    OpRef& operator=(OpRef&&) = delete;

    ~OpRef() {
        reset();
    }

    Op* release_ptr() noexcept {
        Op* p = ptr;
        ptr = nullptr;
        return p;
    }

    void reset() noexcept {
        if (ptr != nullptr) {
            Op* p = ptr;
            ptr = nullptr;
            p->release();
        }
    }
};

template <typename Op>
struct CancelProxy {
    OpRef<Op> op;

    explicit CancelProxy(Op* p) noexcept : op(p) {}

    void operator()(::asio::cancellation_type_t type) const noexcept {
        if (type == ::asio::cancellation_type::none || op.ptr == nullptr) {
            return;
        }
        /* Pin OpBox (and inline slc_op_storage_t) across the entire slc_op_cancel call,
         * even if a concurrent completion clears the slot while slc_op_cancel is running. */
        OpRef<Op> keep_alive(op);
        uint8_t cur = op.ptr->state.load(std::memory_order_seq_cst);
        for (;;) {
            if (cur == kStateInit) {
                if (op.ptr->state.compare_exchange_weak(
                        cur, kStateCancelRequested, std::memory_order_seq_cst)) {
                    return;
                }
            } else if (cur == kStateArmed) {
                if (op.ptr->state.compare_exchange_weak(
                        cur, kStateCancelled, std::memory_order_seq_cst)) {
                    slc_op_t h = op.ptr->op_handle.load(std::memory_order_seq_cst);
                    if (h != nullptr) {
                        (void)slc_op_cancel(h);
                    }
                    return;
                }
            } else {
                return;
            }
        }
    }
};

/*
 * Register CancelProxy on the handler's cancellation slot.
 * Concurrency contract: OpRef keeps OpBox (and inline slc_op_storage_t) alive across concurrent
 * slc_op_cancel(), while Asio requires assign(), emit(), and clear() on the same cancellation_signal
 * to be serialized by the caller's associated executor (e.g., an asio::strand or single-threaded
 * io_context). A single cancellation_slot MUST NOT be reused for another operation before the
 * prior operation's completion handler has entered, as assign() overwrites the slot and completion
 * unconditionally calls slot.clear().
 */
template <typename Op>
void arm_cancel_slot(Op* op_box) {
    if (op_box->slot.is_connected()) {
        op_box->slot.assign(CancelProxy<Op>(op_box));
    }
}

template <typename Op, typename DispatchFn>
void post_completion(OpRef<Op> ref, DispatchFn&& dispatch_fn) noexcept {
    Op* op = ref.ptr;
    op->state.store(kStateDone, std::memory_order_seq_cst);

    /* Detach Payload via noexcept unique_ptr move BEFORE try/post so even if moving HandlerT
     * or tracked_ex throws later, nothing remains pinned by cancellation_slot and no exception
     * can escape this noexcept function. */
    auto payload = std::move(op->payload);
    if (!payload) {
        return;
    }

    try {
        auto ex = payload->tracked_ex;
        ::asio::post(std::move(ex),
                     [ref = std::move(ref),
                      payload = std::move(payload),
                      fn = std::forward<DispatchFn>(dispatch_fn)]() mutable {
            /* Clear cancellation slot ONLY inside the serialized completion closure on assoc_ex. */
            if (ref.ptr->slot.is_connected()) {
                ref.ptr->slot.clear();
            }
            auto local_payload = std::move(payload);
            ref.reset();
            fn(std::move(local_payload->handler));
        });
    } catch (...) {
        /* Never unwind across noexcept boundaries; payload, ref, and DispatchFn
         * unwind and destroy automatically. Cancellation slot is intentionally NOT cleared
         * here so L0 threads never touch slot. */
    }
}

template <typename Op, typename CompleteFn>
void finish_async_init(Op* op_box, OpRef<Op>& init_ref, OpRef<Op>& cb_ref,
                       slc_err_t rc, slc_op_t op_handle, CompleteFn&& complete_fn) noexcept {
    if (rc == SLC_PENDING) {
        (void)cb_ref.release_ptr();
        op_box->op_handle.store(op_handle, std::memory_order_seq_cst);
        uint8_t expected = kStateInit;
        if (!op_box->state.compare_exchange_strong(
                expected, kStateArmed, std::memory_order_seq_cst)) {
            if (expected == kStateCancelRequested &&
                op_box->state.compare_exchange_strong(
                    expected, kStateCancelled, std::memory_order_seq_cst) &&
                op_handle != nullptr) {
                (void)slc_op_cancel(op_handle);
            }
        }
        init_ref.reset();
        return;
    }

    cb_ref.reset();
    post_completion(std::move(init_ref), std::forward<CompleteFn>(complete_fn));
}

template <typename Op, typename DispatchFn>
void dispatch_on_done(void* ctx, DispatchFn&& dispatch_fn) noexcept {
    OpRef<Op> cb_ref(static_cast<Op*>(ctx), /*adopt=*/true);
    post_completion(std::move(cb_ref), std::forward<DispatchFn>(dispatch_fn));
}

struct AcquireInitiation {
    using executor_type = ::asio::system_executor;

    executor_type get_executor() const noexcept {
        return ::asio::system_executor{};
    }

    template <typename Handler>
    void operator()(Handler&& handler, slc_gate_t g, slc_group_t grp, uint32_t ord,
                    slc_lane_class_t c, int64_t bytes) const {
        using HandlerT = typename std::decay<Handler>::type;
        using AssocEx = ::asio::associated_executor_t<HandlerT, ::asio::system_executor>;
        using TrackedEx = typename std::decay<decltype(
            ::asio::prefer(std::declval<const AssocEx&>(),
                           ::asio::execution::outstanding_work.tracked))>::type;

        auto assoc_ex = ::asio::get_associated_executor(handler, ::asio::system_executor{});
        slc_engine_t target_eng = query_sluice_engine(assoc_ex);
        TrackedOpGuard op_guard;
        if (target_eng != nullptr) {
            const slc_err_t track_rc = slc_engine_track_op_begin(target_eng);
            if (track_rc != SLC_OK) {
                throw ::asio::system_error(
                    ::sluice::asio::make_error_code(track_rc),
                    "sluice::asio target engine rejected initiation");
            }
            op_guard = TrackedOpGuard(target_eng);
        }
        auto tracked_ex = ::asio::prefer(std::move(assoc_ex), ::asio::execution::outstanding_work.tracked);

        struct AsyncAcquireOp : AsyncOpBase<AsyncAcquireOp, HandlerT, TrackedEx> {
            slc_gate_t gate = nullptr;

            AsyncAcquireOp(Handler&& h, TrackedEx tex, TrackedOpGuard guard,
                           ::asio::associated_cancellation_slot_t<HandlerT> s, slc_gate_t gt)
                : AsyncOpBase<AsyncAcquireOp, HandlerT, TrackedEx>(
                      std::forward<Handler>(h), std::move(tex), std::move(guard), std::move(s)),
                  gate(gt) {}
        };

        auto slot = ::asio::get_associated_cancellation_slot(handler);
        auto* op_box = new AsyncAcquireOp(
            std::forward<Handler>(handler), std::move(tracked_ex), std::move(op_guard),
            std::move(slot), g);
        OpRef<AsyncAcquireOp> init_ref(op_box, /*adopt=*/true);
        arm_cancel_slot(op_box);

        auto on_done = [](void* ctx, slc_err_t ec, slc_lease_token_t tok) noexcept {
            auto* op = static_cast<AsyncAcquireOp*>(ctx);
            LeaseGuard lease((ec == SLC_OK && tok != 0) ? op->gate : nullptr,
                             (ec == SLC_OK) ? tok : 0);
            dispatch_on_done<AsyncAcquireOp>(
                ctx,
                [ec, lease = std::move(lease)](HandlerT&& h) mutable {
                    std::move(h)(ec, std::move(lease));
                });
        };

        OpRef<AsyncAcquireOp> cb_ref(op_box);
        slc_lease_token_t lease_if_ok = 0;
        slc_op_t op_handle = nullptr;
        slc_err_t rc = slc_gate_acquire_async(g, grp, ord, c, bytes,
                                              &op_box->storage, on_done, op_box,
                                              &lease_if_ok, &op_handle);
        LeaseGuard fast_lease(
            (rc == SLC_OK && lease_if_ok != 0) ? g : nullptr,
            (rc == SLC_OK) ? lease_if_ok : 0);
        finish_async_init(op_box, init_ref, cb_ref, rc, op_handle,
                          [rc, lease = std::move(fast_lease)](HandlerT&& h) mutable {
                              std::move(h)(rc, std::move(lease));
                          });
    }
};

template <typename DecayFn>
struct LaneInitiation {
    using executor_type = ::asio::system_executor;

    executor_type get_executor() const noexcept {
        return ::asio::system_executor{};
    }

    template <typename Handler>
    void operator()(Handler&& handler, slc_lane_t l, slc_group_t grp, uint32_t ord,
                    slc_lane_class_t c, DecayFn fn) const {
        using HandlerT = typename std::decay<Handler>::type;
        using AssocEx = ::asio::associated_executor_t<HandlerT, ::asio::system_executor>;
        using TrackedEx = typename std::decay<decltype(
            ::asio::prefer(std::declval<const AssocEx&>(),
                           ::asio::execution::outstanding_work.tracked))>::type;

        auto assoc_ex = ::asio::get_associated_executor(handler, ::asio::system_executor{});
        slc_engine_t target_eng = query_sluice_engine(assoc_ex);
        TrackedOpGuard op_guard;
        if (target_eng != nullptr) {
            const slc_err_t track_rc = slc_engine_track_op_begin(target_eng);
            if (track_rc != SLC_OK) {
                throw ::asio::system_error(
                    ::sluice::asio::make_error_code(track_rc),
                    "sluice::asio target engine rejected initiation");
            }
            op_guard = TrackedOpGuard(target_eng);
        }
        auto tracked_ex = ::asio::prefer(std::move(assoc_ex), ::asio::execution::outstanding_work.tracked);

        struct AsyncLaneOp : AsyncOpBase<AsyncLaneOp, HandlerT, TrackedEx> {
            std::optional<DecayFn> leaf;

            AsyncLaneOp(Handler&& h, TrackedEx tex, TrackedOpGuard guard,
                        ::asio::associated_cancellation_slot_t<HandlerT> s, DecayFn&& lf)
                : AsyncOpBase<AsyncLaneOp, HandlerT, TrackedEx>(
                      std::forward<Handler>(h), std::move(tex), std::move(guard), std::move(s)),
                  leaf(std::in_place, std::move(lf)) {}
        };

        auto slot = ::asio::get_associated_cancellation_slot(handler);
        auto* op_box = new AsyncLaneOp(
            std::forward<Handler>(handler), std::move(tracked_ex), std::move(op_guard),
            std::move(slot), std::move(fn));
        OpRef<AsyncLaneOp> init_ref(op_box, /*adopt=*/true);
        arm_cancel_slot(op_box);

        auto leaf_trampoline = [](uint32_t permit_id, void* permit_ctx, void* ctx) noexcept -> slc_err_t {
            auto* b = static_cast<AsyncLaneOp*>(ctx);
            if constexpr (std::is_void<typename std::invoke_result<DecayFn&, uint32_t, void*>::type>::value) {
                (*b->leaf)(permit_id, permit_ctx);
                return SLC_OK;
            } else {
                return (*b->leaf)(permit_id, permit_ctx);
            }
        };

        auto on_done = [](void* ctx, slc_err_t op_ec, slc_err_t leaf_rc) noexcept {
            static_cast<AsyncLaneOp*>(ctx)->leaf.reset();
            dispatch_on_done<AsyncLaneOp>(ctx, [op_ec, leaf_rc](HandlerT&& h) mutable {
                std::move(h)(op_ec, leaf_rc);
            });
        };

        OpRef<AsyncLaneOp> cb_ref(op_box);
        slc_err_t leaf_rc_if_ok = SLC_OK;
        slc_op_t op_handle = nullptr;
        slc_err_t rc = slc_lane_run_async(l, grp, ord, c, &op_box->storage,
                                          leaf_trampoline, op_box, on_done, op_box,
                                          &leaf_rc_if_ok, &op_handle);
        if (rc != SLC_PENDING) {
            op_box->leaf.reset();
        }
        const slc_err_t fast_leaf_rc = (rc == SLC_OK) ? leaf_rc_if_ok : SLC_OK;
        finish_async_init(op_box, init_ref, cb_ref, rc, op_handle,
                          [rc, fast_leaf_rc](HandlerT&& h) mutable {
                              std::move(h)(rc, fast_leaf_rc);
                          });
    }
};

} // namespace detail

/*
 * Reserved L2 async initiation hooks aligned with L0 signatures (completed in Week 2/3
 * when ByteGate, ResourceLane, and OrderedCommitter implementations land).
 */
template <typename CompletionToken>
auto async_acquire(ByteGate& gate, TaskGroup* grp_or_null, uint32_t ordinal,
                   slc_lane_class_t cls, int64_t est_bytes, CompletionToken&& token) {
    return ::asio::async_initiate<CompletionToken, void(slc_err_t, LeaseGuard)>(
        detail::AcquireInitiation{},
        token,
        gate.native_handle(),
        grp_or_null != nullptr ? grp_or_null->native_handle() : nullptr,
        ordinal, cls, est_bytes);
}

template <typename SyncLeafFn, typename CompletionToken>
auto async_with_permit(ResourceLane& lane, TaskGroup* grp_or_null, uint32_t ordinal,
                       slc_lane_class_t cls, SyncLeafFn&& leaf_fn, CompletionToken&& token) {
    using DecayFn = typename std::decay<SyncLeafFn>::type;
    static_assert(std::is_nothrow_invocable<DecayFn&, uint32_t, void*>::value,
                  "SyncLeafFn must be nothrow invocable with (uint32_t permit_id, void* permit_ctx)");
    using LeafRet = typename std::invoke_result<DecayFn&, uint32_t, void*>::type;
    static_assert(std::is_void<LeafRet>::value || std::is_same<LeafRet, slc_err_t>::value,
                  "SyncLeafFn must return void or slc_err_t (sync leaf closure only)");
    return ::asio::async_initiate<CompletionToken, void(slc_err_t, slc_err_t)>(
        detail::LaneInitiation<DecayFn>{},
        token,
        lane.native_handle(),
        grp_or_null != nullptr ? grp_or_null->native_handle() : nullptr,
        ordinal, cls, std::forward<SyncLeafFn>(leaf_fn));
}

} // namespace asio
} // namespace sluice

#endif // SLUICE_ASIO_HPP
