#ifndef SLUICE_ASIO_HPP
#define SLUICE_ASIO_HPP

#include <sluice/sluice.hpp>
#include <sluice/cxx.hpp>

#if !defined(ASIO_NO_TYPEID)
#  if defined(__clang__) && defined(__has_feature)
#    if !__has_feature(cxx_rtti)
#      define ASIO_NO_TYPEID 1
#    endif
#  elif (defined(__GNUC__) && !defined(__GXX_RTTI)) || (defined(_MSC_VER) && !defined(_CPPRTTI)) || (!defined(__cpp_rtti) && !defined(__GXX_RTTI) && !defined(_CPPRTTI))
#    define ASIO_NO_TYPEID 1
#  endif
#endif

#include <asio/version.hpp>
#if !defined(ASIO_VERSION) || ASIO_VERSION < 103802
#  error "sluice/asio.hpp (v0.5) requires Standalone Asio >= 1.38.2 (ASIO_VERSION >= 103802)"
#endif

#include <asio/any_io_executor.hpp>
#include <asio/associated_allocator.hpp>
#include <asio/associated_cancellation_slot.hpp>
#include <asio/associated_executor.hpp>
#include <asio/async_result.hpp>
#include <asio/bind_allocator.hpp>
#include <asio/bind_cancellation_slot.hpp>
#include <asio/bind_executor.hpp>
#include <asio/cancellation_signal.hpp>
#include <asio/deferred.hpp>
#include <asio/execution.hpp>
#include <asio/execution_context.hpp>
#include <asio/executor_work_guard.hpp>
#include <asio/io_context.hpp>
#include <asio/post.hpp>
#include <asio/prefer.hpp>
#include <asio/query.hpp>
#include <asio/require.hpp>
#include <asio/steady_timer.hpp>
#include <asio/strand.hpp>
#include <asio/system_error.hpp>
#include <asio/system_executor.hpp>
#if defined(ASIO_HAS_CO_AWAIT)
#  include <asio/as_tuple.hpp>
#  include <asio/awaitable.hpp>
#  include <asio/redirect_error.hpp>
#  include <asio/this_coro.hpp>
#endif

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <exception>
#include <future>
#include <memory>
#if defined(__has_include)
#  if __has_include(<memory_resource>)
#    include <memory_resource>
#  endif
#endif
#include <mutex>
#include <new>
#include <optional>
#include <string>
#include <system_error>
#include <tuple>
#include <type_traits>
#include <utility>

#if !defined(ASIO_NO_TYPEID) && \
    (defined(__cpp_rtti) || defined(__GXX_RTTI) || defined(_CPPRTTI))
#  define SLUICE_ASIO_CAN_USE_TYPEID 1
#else
#  define SLUICE_ASIO_CAN_USE_TYPEID 0
#endif

#if defined(ASIO_HAS_CO_AWAIT) && \
    (!defined(SLUICE_ASIO_DISABLE_LEGACY_DEFERRED_ADAPTER) || \
     !SLUICE_ASIO_DISABLE_LEGACY_DEFERRED_ADAPTER)
#  define SLUICE_ASIO_HAS_LEGACY_DEFERRED_ADAPTER 1
#else
#  define SLUICE_ASIO_HAS_LEGACY_DEFERRED_ADAPTER 0
#endif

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

    std::error_condition default_error_condition(int ev) const noexcept override {
        switch (static_cast<slc_err_t>(ev)) {
            case SLC_ERR_INVALID_ARG:
                return std::make_error_condition(std::errc::invalid_argument);
            case SLC_ERR_NO_MEM:
                return std::make_error_condition(std::errc::not_enough_memory);
            case SLC_ERR_BUSY:
                return std::make_error_condition(std::errc::device_or_resource_busy);
            case SLC_ERR_CANCELLED:
                return std::make_error_condition(std::errc::operation_canceled);
            case SLC_ERR_TIMEOUT:
            case SLC_ERR_DEADLINE_EXCEEDED:
                return std::make_error_condition(std::errc::timed_out);
            case SLC_ERR_WOULD_DEADLOCK:
                return std::make_error_condition(std::errc::resource_deadlock_would_occur);
            default:
                return std::error_condition(ev, *this);
        }
    }
};

inline const std::error_category& error_category() noexcept {
    static const error_category_impl instance;
    return instance;
}

inline std::error_code make_error_code(slc_err_t rc) noexcept {
    return std::error_code(static_cast<int>(rc), error_category());
}

inline std::error_code make_error_code(::sluice::cxx::Error e) noexcept {
    return make_error_code(::sluice::cxx::to_raw(e));
}

inline slc_err_t to_slc_err(const std::error_code& ec) noexcept {
    if (!ec) {
        return SLC_OK;
    }
    if (ec.category() == error_category()) {
        return static_cast<slc_err_t>(ec.value());
    }
    return SLC_ERR_INTERNAL;
}

struct engine_handle_t {
    template <typename T>
    static constexpr bool is_applicable_property_v = true;

    static constexpr bool is_requirable = false;
    static constexpr bool is_preferable = false;
    using polymorphic_query_result_type = slc_engine_t;
};

inline constexpr engine_handle_t engine_handle{};

/*
 * Explicit long-lived, thread-safe control-block allocator (opt-in for 1.3/1.4 *_ex & permit APIs).
 * Preconditions:
 * 1. Lifetime: must outlive all async operations allocated from it AND all cancellation_signals
 *    ever connected to those operations (while a signal still holds CancelProxy, OpControl lives).
 * 2. Thread safety: allocate and deallocate may be invoked concurrently across initiating, L0,
 *    CqAsioBridge strand, assoc_ex, and signal-destruction threads.
 */
struct OpControlAllocator {
    void* (*allocate)(void* ctx, std::size_t size, std::size_t align) noexcept = nullptr;
    void  (*deallocate)(void* ctx, void* ptr, std::size_t size, std::size_t align) noexcept = nullptr;
    void* ctx = nullptr;

    constexpr bool is_custom() const noexcept {
        return allocate != nullptr && deallocate != nullptr;
    }
    constexpr bool is_default() const noexcept {
        return allocate == nullptr && deallocate == nullptr;
    }
    constexpr bool is_valid() const noexcept {
        return is_custom() || is_default();
    }
    explicit constexpr operator bool() const noexcept {
        return is_custom();
    }
};

namespace detail {

struct clone_tracked_t {
    template <typename T>
    static constexpr bool is_applicable_property_v = true;

    static constexpr bool is_requirable = true;
    static constexpr bool is_preferable = true;
};

inline constexpr clone_tracked_t clone_tracked{};

struct ActiveCloneScopeState {
    slc_engine_t engine;
    bool*        cloned_flag;
};

inline ActiveCloneScopeState& active_clone_scope_tls() noexcept {
    thread_local ActiveCloneScopeState tls{nullptr, nullptr};
    return tls;
}

struct ScopedActiveClone {
    ActiveCloneScopeState prev;
    bool cloned = false;

    explicit ScopedActiveClone(slc_engine_t eng) noexcept
        : prev(active_clone_scope_tls()) {
        auto& cur = active_clone_scope_tls();
        cur.engine = eng;
        cur.cloned_flag = &cloned;
    }

    ~ScopedActiveClone() noexcept {
        active_clone_scope_tls() = prev;
    }

    ScopedActiveClone(const ScopedActiveClone&) = delete;
    ScopedActiveClone& operator=(const ScopedActiveClone&) = delete;
};

#if defined(SLUICE_ENABLE_TEST_HOOKS)
inline std::atomic<void (*)()>& test_before_clone_hook() noexcept {
    static std::atomic<void (*)()> hook{nullptr};
    return hook;
}
inline std::atomic<bool>& test_cq_bridge_fail_next_timer_arm() noexcept {
    static std::atomic<bool> flag{false};
    return flag;
}
inline std::atomic<int>& test_cq_bridge_fail_timer_rearm_remaining() noexcept {
    static std::atomic<int> count{0};
    return count;
}
inline std::atomic<bool>& test_cq_bridge_fail_next_recovery_post() noexcept {
    static std::atomic<bool> flag{false};
    return flag;
}
inline std::atomic<bool>& test_cq_bridge_fail_next_batch_post() noexcept {
    static std::atomic<bool> flag{false};
    return flag;
}
inline std::atomic<int64_t>& test_cq_bridge_live_staged_batches() noexcept {
    static std::atomic<int64_t> count{0};
    return count;
}
inline std::atomic<int>& test_fail_next_op_post_count() noexcept {
    static std::atomic<int> count{0};
    return count;
}
inline std::atomic<bool>& test_cq_bridge_fail_next_cancel_post() noexcept {
    static std::atomic<bool> flag{false};
    return flag;
}
inline std::atomic<bool>& test_cq_bridge_fail_next_close_alloc() noexcept {
    static std::atomic<bool> flag{false};
    return flag;
}
inline std::atomic<int>& test_cq_bridge_fail_close_delivery_remaining() noexcept {
    static std::atomic<int> count{0};
    return count;
}
inline bool consume_test_fail_close_delivery() noexcept {
    int cur = test_cq_bridge_fail_close_delivery_remaining().load(std::memory_order_acquire);
    while (cur > 0) {
        if (test_cq_bridge_fail_close_delivery_remaining().compare_exchange_weak(
                cur, cur - 1, std::memory_order_acq_rel)) {
            return true;
        }
    }
    return false;
}
inline std::atomic<void (*)()>& test_cq_bridge_before_batch_drain_hook() noexcept {
    static std::atomic<void (*)()> hook{nullptr};
    return hook;
}
inline std::atomic<void (*)()>& test_cq_bridge_before_stop_cas_hook() noexcept {
    static std::atomic<void (*)()> hook{nullptr};
    return hook;
}
inline std::atomic<void (*)()>& test_cq_bridge_in_destroying_hook() noexcept {
    static std::atomic<void (*)()> hook{nullptr};
    return hook;
}
inline std::atomic<void (*)(const void*, uint32_t)>& test_batch_cancel_ref_before_release_hook() noexcept {
    static std::atomic<void (*)(const void*, uint32_t)> hook{nullptr};
    return hook;
}
inline std::atomic<void (*)(const void*)>& test_batch_cancel_state_allocated_hook() noexcept {
    static std::atomic<void (*)(const void*)> hook{nullptr};
    return hook;
}
inline bool& test_in_l0_done_cb_tls() noexcept {
    thread_local bool in_cb = false;
    return in_cb;
}
struct ScopedTestL0DoneCb {
    bool prev;
    ScopedTestL0DoneCb() noexcept : prev(test_in_l0_done_cb_tls()) {
        test_in_l0_done_cb_tls() = true;
    }
    ~ScopedTestL0DoneCb() noexcept {
        test_in_l0_done_cb_tls() = prev;
    }
};
inline bool consume_test_fail_next_op_post() noexcept {
    int cur = test_fail_next_op_post_count().load(std::memory_order_acquire);
    while (cur > 0) {
        if (test_fail_next_op_post_count().compare_exchange_weak(
                cur, cur - 1, std::memory_order_acq_rel)) {
            return true;
        }
    }
    return false;
}
#endif

template <typename Ptr, typename = void>
struct has_pointer_traits_to_address : std::false_type {};

template <typename Ptr>
struct has_pointer_traits_to_address<
    Ptr,
    std::void_t<decltype(std::pointer_traits<Ptr>::to_address(std::declval<const Ptr&>()))>>
    : std::true_type {};

template <typename T>
constexpr T* to_raw_address(T* p) noexcept {
    static_assert(!std::is_function_v<T>, "to_raw_address cannot be called on function pointers");
    return p;
}

template <typename Ptr>
constexpr auto to_raw_address(const Ptr& p) noexcept {
#if defined(__cpp_lib_to_address) && __cpp_lib_to_address >= 201711L
    return std::to_address(p);
#else
    if constexpr (has_pointer_traits_to_address<Ptr>::value) {
        return std::pointer_traits<Ptr>::to_address(p);
    } else {
        return to_raw_address(p.operator->());
    }
#endif
}

// Shared CRTP base for basic_executor (@SLUICE_1.0) and basic_intrusive_executor (@SLUICE_1.4).
// Strictly binds ONLY @SLUICE_1.0 symbols.
template <template <typename> class DerivedTemplate, typename Allocator>
class basic_executor_base {
public:
    using derived_type = DerivedTemplate<Allocator>;

    static constexpr uint32_t flag_blocking_never = 1u << 0;
    static constexpr uint32_t flag_relationship_continuation = 1u << 1;
    static constexpr uint32_t flag_tracked = 1u << 2;

    basic_executor_base() noexcept = default;

    explicit basic_executor_base(slc_engine_t engine,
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
            auto& clone_scope = active_clone_scope_tls();
            if (clone_scope.engine == engine_) {
                if (slc_engine_track_op_clone(engine_) == SLC_OK) {
                    tracked_held_ = true;
                    if (clone_scope.cloned_flag != nullptr) {
                        *(clone_scope.cloned_flag) = true;
                    }
                } else {
                    flags_ &= ~flag_tracked;
                }
            } else {
                if (slc_engine_track_op_begin(engine_) == SLC_OK) {
                    tracked_held_ = true;
                } else {
                    flags_ &= ~flag_tracked;
                }
            }
        }
    }

    basic_executor_base(const basic_executor_base& other) noexcept
        : engine_(other.engine_),
          ctx_(other.ctx_),
          prio_(other.prio_),
          lane_(other.lane_),
          flags_(other.flags_),
          alloc_(other.alloc_) {
        if (other.tracked_held_ && engine_ != nullptr) {
            if (slc_engine_track_op_clone(engine_) == SLC_OK) {
                tracked_held_ = true;
                auto& clone_scope = active_clone_scope_tls();
                if (clone_scope.engine == engine_ && clone_scope.cloned_flag != nullptr) {
                    *(clone_scope.cloned_flag) = true;
                }
            } else {
                flags_ &= ~flag_tracked;
            }
        } else {
            flags_ &= ~flag_tracked;
        }
    }

    basic_executor_base(basic_executor_base&& other) noexcept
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

    basic_executor_base& operator=(const basic_executor_base& other) noexcept {
        if (this != &other) {
            release_tracked();
            engine_ = other.engine_;
            ctx_ = other.ctx_;
            prio_ = other.prio_;
            lane_ = other.lane_;
            flags_ = other.flags_;
            using AllocTraits = std::allocator_traits<Allocator>;
            if constexpr (std::is_copy_assignable_v<Allocator> &&
                          AllocTraits::propagate_on_container_copy_assignment::value) {
                alloc_ = other.alloc_;
            } else if constexpr (std::is_nothrow_copy_constructible_v<Allocator> &&
                                 std::is_nothrow_destructible_v<Allocator>) {
                alloc_.~Allocator();
                ::new (static_cast<void*>(std::addressof(alloc_))) Allocator(other.alloc_);
            } else {
                static_assert(std::is_copy_assignable_v<Allocator>,
                              "sluice::asio: non-assignable allocator must be nothrow copy-constructible and destructible");
                alloc_ = other.alloc_;
            }
            if (other.tracked_held_ && engine_ != nullptr) {
                if (slc_engine_track_op_clone(engine_) == SLC_OK) {
                    tracked_held_ = true;
                    auto& clone_scope = active_clone_scope_tls();
                    if (clone_scope.engine == engine_ && clone_scope.cloned_flag != nullptr) {
                        *(clone_scope.cloned_flag) = true;
                    }
                } else {
                    flags_ &= ~flag_tracked;
                }
            } else {
                flags_ &= ~flag_tracked;
            }
        }
        return *this;
    }

    basic_executor_base& operator=(basic_executor_base&& other) noexcept {
        if (this != &other) {
            release_tracked();
            engine_ = other.engine_;
            ctx_ = other.ctx_;
            prio_ = other.prio_;
            lane_ = other.lane_;
            flags_ = other.flags_;
            tracked_held_ = other.tracked_held_;
            using AllocTraits = std::allocator_traits<Allocator>;
            if constexpr (std::is_move_assignable_v<Allocator> &&
                          AllocTraits::propagate_on_container_move_assignment::value) {
                alloc_ = std::move(other.alloc_);
            } else if constexpr (std::is_nothrow_move_constructible_v<Allocator> &&
                                 std::is_nothrow_destructible_v<Allocator>) {
                alloc_.~Allocator();
                ::new (static_cast<void*>(std::addressof(alloc_))) Allocator(std::move(other.alloc_));
            } else if constexpr (std::is_nothrow_copy_constructible_v<Allocator> &&
                                 std::is_nothrow_destructible_v<Allocator>) {
                alloc_.~Allocator();
                ::new (static_cast<void*>(std::addressof(alloc_))) Allocator(other.alloc_);
            } else {
                static_assert(std::is_move_assignable_v<Allocator>,
                              "sluice::asio: non-assignable allocator must be nothrow constructible and destructible");
                alloc_ = std::move(other.alloc_);
            }
            other.tracked_held_ = false;
            other.flags_ &= ~flag_tracked;
        }
        return *this;
    }

    ~basic_executor_base() noexcept {
        release_tracked();
    }

    derived_type with(slc_priority_t prio, slc_lane_class_t lane) const noexcept {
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
        return engine_ != nullptr ? static_cast<std::size_t>(slc_engine_worker_count(engine_)) : 0u;
    }

    slc_engine_t query(engine_handle_t) const noexcept {
        return engine_;
    }

    Allocator copy_alloc_safe() const noexcept {
        if constexpr (std::is_empty_v<Allocator> && std::is_default_constructible_v<Allocator>) {
            return Allocator{};
        } else {
            return alloc_;
        }
    }

    derived_type require(::asio::execution::blocking_t::never_t) const noexcept {
        return make_transformed(prio_, lane_, flags_ | flag_blocking_never, copy_alloc_safe());
    }

    derived_type require(::asio::execution::blocking_t::possibly_t) const noexcept {
        return make_transformed(prio_, lane_, flags_ & ~flag_blocking_never, copy_alloc_safe());
    }

    derived_type require(::asio::execution::relationship_t::fork_t) const noexcept {
        return make_transformed(prio_, lane_, flags_ & ~flag_relationship_continuation, copy_alloc_safe());
    }

    derived_type require(::asio::execution::relationship_t::continuation_t) const noexcept {
        return make_transformed(prio_, lane_, flags_ | flag_relationship_continuation, copy_alloc_safe());
    }

    derived_type require(::asio::execution::outstanding_work_t::tracked_t) const noexcept {
        if (tracked_held_) {
            return derived_type(CloneTag{}, engine_, prio_, lane_, ctx_, flags_ | flag_tracked, copy_alloc_safe());
        }
        return derived_type(engine_, prio_, lane_, ctx_, flags_ | flag_tracked, copy_alloc_safe());
    }

    derived_type require(::asio::execution::outstanding_work_t::untracked_t) const noexcept {
        return derived_type(engine_, prio_, lane_, ctx_, flags_ & ~flag_tracked, copy_alloc_safe());
    }

    derived_type prefer(::asio::execution::outstanding_work_t::tracked_t) const noexcept {
        return require(::asio::execution::outstanding_work.tracked);
    }

    derived_type prefer(::asio::execution::outstanding_work_t::untracked_t) const noexcept {
        return require(::asio::execution::outstanding_work.untracked);
    }

    derived_type require(clone_tracked_t) const noexcept {
        return derived_type(CloneTag{}, engine_, prio_, lane_, ctx_, flags_ | flag_tracked, alloc_);
    }

    derived_type prefer(clone_tracked_t p) const noexcept {
        return require(p);
    }

    template <typename ProtoAllocator>
    DerivedTemplate<ProtoAllocator> require(
        const ::asio::execution::allocator_t<ProtoAllocator>& a) const noexcept {
        return make_transformed<ProtoAllocator>(prio_, lane_, flags_, a.value());
    }

    DerivedTemplate<std::allocator<void>> require(
        ::asio::execution::allocator_t<void>) const noexcept {
        return make_transformed<std::allocator<void>>(prio_, lane_, flags_, std::allocator<void>());
    }

    template <typename ProtoAllocator>
    DerivedTemplate<ProtoAllocator> prefer(
        const ::asio::execution::allocator_t<ProtoAllocator>& a) const noexcept {
        return require(a);
    }

    DerivedTemplate<std::allocator<void>> prefer(
        ::asio::execution::allocator_t<void> a) const noexcept {
        return require(a);
    }

    template <typename OtherAllocator>
    bool equals(const DerivedTemplate<OtherAllocator>& b) const noexcept {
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

protected:
    template <template <typename> class, typename>
    friend class basic_executor_base;

    struct CloneTag {};

    basic_executor_base(CloneTag,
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
                auto& clone_scope = active_clone_scope_tls();
                if (clone_scope.engine == engine_ && clone_scope.cloned_flag != nullptr) {
                    *(clone_scope.cloned_flag) = true;
                }
            } else {
                flags_ &= ~flag_tracked;
            }
        }
    }

    template <typename TargetAlloc = Allocator>
    DerivedTemplate<TargetAlloc> make_transformed(slc_priority_t prio,
                                                  slc_lane_class_t lane,
                                                  uint32_t flags,
                                                  const TargetAlloc& alloc) const noexcept {
        if (tracked_held_) {
            return DerivedTemplate<TargetAlloc>(
                typename basic_executor_base<DerivedTemplate, TargetAlloc>::CloneTag{},
                engine_, prio, lane, ctx_, flags, alloc);
        }
        return DerivedTemplate<TargetAlloc>(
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

} // namespace detail

template <typename Allocator = std::allocator<void>>
class basic_executor : public detail::basic_executor_base<basic_executor, Allocator> {
    using Base = detail::basic_executor_base<basic_executor, Allocator>;
    template <template <typename> class, typename>
    friend class detail::basic_executor_base;
    template <typename>
    friend class basic_executor;

public:
    using Base::flag_blocking_never;
    using Base::flag_relationship_continuation;
    using Base::flag_tracked;
    using Base::Base;

    basic_executor() noexcept = default;

    explicit basic_executor(Engine& engine,
                            slc_priority_t prio = SLC_PRIO_P1_COMPUTE,
                            slc_lane_class_t lane = SLC_LANE_FAST,
                            ::asio::execution_context* ctx = nullptr,
                            uint32_t flags = 0,
                            const Allocator& alloc = Allocator{}) noexcept
        : Base(engine.native_handle(), prio, lane, ctx, flags, alloc) {}

    explicit basic_executor(::sluice::cxx::Engine& engine,
                            slc_priority_t prio = SLC_PRIO_P1_COMPUTE,
                            slc_lane_class_t lane = SLC_LANE_FAST,
                            ::asio::execution_context* ctx = nullptr,
                            uint32_t flags = 0,
                            const Allocator& alloc = Allocator{}) noexcept
        : Base(engine.native_handle(), prio, lane, ctx, flags, alloc) {}

    template <typename Function>
    void execute(Function&& f) const {
        using DecayFn = typename std::decay<Function>::type;
        if (this->engine_ == nullptr) {
            return;
        }
        const slc_priority_t prio_flags = static_cast<slc_priority_t>(
            this->prio_ | SLC_PRIO_FLAG_SCOPED_SLOT | SLC_PRIO_FLAG_COMPLETION_DRAIN);

        if constexpr (std::is_nothrow_move_constructible_v<DecayFn>) {
            struct TaskBox;
            using ReboundAlloc =
                typename std::allocator_traits<Allocator>::template rebind_alloc<TaskBox>;
            using Traits = std::allocator_traits<ReboundAlloc>;
            using BoxPtr = typename Traits::pointer;
            struct TaskBox {
                DecayFn fn;
                ReboundAlloc alloc;
                BoxPtr self_ptr;

                TaskBox(Function&& f_in, const ReboundAlloc& a_in, BoxPtr sp_in)
                    : fn(std::forward<Function>(f_in)), alloc(a_in), self_ptr(std::move(sp_in)) {}
            };

            ReboundAlloc rebound(this->alloc_);
            BoxPtr box_ptr = Traits::allocate(rebound, 1u);
            TaskBox* raw_box = detail::to_raw_address(box_ptr);
            try {
                Traits::construct(rebound, raw_box, std::forward<Function>(f), rebound, box_ptr);
            } catch (...) {
                Traits::deallocate(rebound, box_ptr, 1u);
                throw;
            }

            auto destroy_safely = [](void* ctx) noexcept {
                auto* b = static_cast<TaskBox*>(ctx);
                DecayFn local_fn(std::move(b->fn));
                {
                    ReboundAlloc a = std::move(b->alloc);
                    BoxPtr sp = std::move(b->self_ptr);
                    Traits::destroy(a, b);
                    Traits::deallocate(a, sp, 1u);
                }
                (void)local_fn;
            };

            auto invoke = [](uint32_t /*slot_id*/, void* /*slot_ws*/, void* ctx) noexcept {
                auto* b = static_cast<TaskBox*>(ctx);
                DecayFn local_fn(std::move(b->fn));
                {
                    ReboundAlloc a = std::move(b->alloc);
                    BoxPtr sp = std::move(b->self_ptr);
                    Traits::destroy(a, b);
                    Traits::deallocate(a, sp, 1u);
                }
                local_fn();
            };

            const slc_err_t rc = slc_engine_post(
                this->engine_, prio_flags, this->lane_, invoke, raw_box, nullptr);
            if (rc != SLC_OK) {
                destroy_safely(raw_box);
            }
        } else {
            struct IndirectTaskBox;
            using ReboundAlloc =
                typename std::allocator_traits<Allocator>::template rebind_alloc<IndirectTaskBox>;
            using Traits = std::allocator_traits<ReboundAlloc>;
            using BoxPtr = typename Traits::pointer;
            struct IndirectTaskBox {
                std::unique_ptr<DecayFn> fn_ptr;
                ReboundAlloc alloc;
                BoxPtr self_ptr;

                IndirectTaskBox(std::unique_ptr<DecayFn> p, const ReboundAlloc& a_in, BoxPtr sp_in)
                    : fn_ptr(std::move(p)), alloc(a_in), self_ptr(std::move(sp_in)) {}
            };

            // P1-B01: construct DecayFn BEFORE allocating box so throwing move never
            // triggers Traits::deallocate() after a session-owned resource was destroyed.
            auto fn_holder = std::make_unique<DecayFn>(std::forward<Function>(f));
            ReboundAlloc rebound(this->alloc_);
            BoxPtr box_ptr = Traits::allocate(rebound, 1u);
            IndirectTaskBox* raw_box = detail::to_raw_address(box_ptr);
            try {
                Traits::construct(rebound, raw_box, std::unique_ptr<DecayFn>{}, rebound, box_ptr);
            } catch (...) {
                Traits::deallocate(rebound, box_ptr, 1u);
                throw;
            }
            raw_box->fn_ptr = std::move(fn_holder); // noexcept transfer

            auto destroy_safely = [](void* ctx) noexcept {
                auto* b = static_cast<IndirectTaskBox*>(ctx);
                std::unique_ptr<DecayFn> local_fn = std::move(b->fn_ptr);
                {
                    ReboundAlloc a = std::move(b->alloc);
                    BoxPtr sp = std::move(b->self_ptr);
                    Traits::destroy(a, b);
                    Traits::deallocate(a, sp, 1u);
                }
                (void)local_fn;
            };

            auto invoke = [](uint32_t /*slot_id*/, void* /*slot_ws*/, void* ctx) noexcept {
                auto* b = static_cast<IndirectTaskBox*>(ctx);
                std::unique_ptr<DecayFn> local_fn = std::move(b->fn_ptr);
                {
                    ReboundAlloc a = std::move(b->alloc);
                    BoxPtr sp = std::move(b->self_ptr);
                    Traits::destroy(a, b);
                    Traits::deallocate(a, sp, 1u);
                }
                (*local_fn)();
            };

            const slc_err_t rc = slc_engine_post(
                this->engine_, prio_flags, this->lane_, invoke, raw_box, nullptr);
            if (rc != SLC_OK) {
                destroy_safely(raw_box);
            }
        }
    }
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

inline executor make_executor(::sluice::cxx::Engine& eng,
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

// SLUICE_1.4 intrusive-node executor: only execute() instantiates @SLUICE_1.4 symbols
// (slc_task_node_init / slc_engine_post_node). All non-template members remain @SLUICE_1.0.
template <typename Allocator = std::allocator<void>>
class basic_intrusive_executor
    : public detail::basic_executor_base<basic_intrusive_executor, Allocator> {
    using Base = detail::basic_executor_base<basic_intrusive_executor, Allocator>;
    template <template <typename> class, typename>
    friend class detail::basic_executor_base;
    template <typename>
    friend class basic_intrusive_executor;

public:
    using Base::flag_blocking_never;
    using Base::flag_relationship_continuation;
    using Base::flag_tracked;
    using Base::Base;

    basic_intrusive_executor() noexcept = default;

    explicit basic_intrusive_executor(Engine& engine,
                                      slc_priority_t prio = SLC_PRIO_P1_COMPUTE,
                                      slc_lane_class_t lane = SLC_LANE_FAST,
                                      ::asio::execution_context* ctx = nullptr,
                                      uint32_t flags = 0,
                                      const Allocator& alloc = Allocator{}) noexcept
        : Base(engine.native_handle(), prio, lane, ctx, flags, alloc) {}

    explicit basic_intrusive_executor(::sluice::cxx::Engine& engine,
                                      slc_priority_t prio = SLC_PRIO_P1_COMPUTE,
                                      slc_lane_class_t lane = SLC_LANE_FAST,
                                      ::asio::execution_context* ctx = nullptr,
                                      uint32_t flags = 0,
                                      const Allocator& alloc = Allocator{}) noexcept
        : Base(engine.native_handle(), prio, lane, ctx, flags, alloc) {}

    template <typename Function>
    void execute(Function&& f) const {
        using DecayFn = typename std::decay<Function>::type;
        if (this->engine_ == nullptr) {
            return;
        }
        const slc_priority_t prio_flags = static_cast<slc_priority_t>(
            this->prio_ | SLC_PRIO_FLAG_SCOPED_SLOT | SLC_PRIO_FLAG_COMPLETION_DRAIN);

        if constexpr (std::is_nothrow_move_constructible_v<DecayFn>) {
            struct IntrusiveTaskBox;
            using ReboundAlloc = typename std::allocator_traits<Allocator>::template rebind_alloc<
                IntrusiveTaskBox>;
            using Traits = std::allocator_traits<ReboundAlloc>;
            using BoxPtr = typename Traits::pointer;
            struct IntrusiveTaskBox {
                slc_task_node_t node{};
                DecayFn fn;
                ReboundAlloc alloc;
                BoxPtr self_ptr;

                IntrusiveTaskBox(Function&& f_in, const ReboundAlloc& a_in, BoxPtr sp_in)
                    : fn(std::forward<Function>(f_in)), alloc(a_in), self_ptr(std::move(sp_in)) {}
            };

            ReboundAlloc rebound(this->alloc_);
            BoxPtr box_ptr = Traits::allocate(rebound, 1u);
            IntrusiveTaskBox* raw_box = detail::to_raw_address(box_ptr);
            try {
                Traits::construct(rebound, raw_box, std::forward<Function>(f), rebound, box_ptr);
            } catch (...) {
                Traits::deallocate(rebound, box_ptr, 1u);
                throw;
            }

            auto destroy_safely = [](void* ctx) noexcept {
                auto* b = static_cast<IntrusiveTaskBox*>(ctx);
                DecayFn local_fn(std::move(b->fn));
                {
                    ReboundAlloc a = std::move(b->alloc);
                    BoxPtr sp = std::move(b->self_ptr);
                    Traits::destroy(a, b);
                    Traits::deallocate(a, sp, 1u);
                }
                (void)local_fn;
            };

            if (slc_task_node_init(&raw_box->node, sizeof(raw_box->node)) != SLC_OK) {
                destroy_safely(raw_box);
                return;
            }

            auto invoke = [](uint32_t /*slot_id*/, void* /*slot_ws*/, void* ctx) noexcept {
                auto* b = static_cast<IntrusiveTaskBox*>(ctx);
                DecayFn local_fn(std::move(b->fn));
                {
                    ReboundAlloc a = std::move(b->alloc);
                    BoxPtr sp = std::move(b->self_ptr);
                    Traits::destroy(a, b);
                    Traits::deallocate(a, sp, 1u);
                }
                local_fn();
            };

            const slc_err_t rc = slc_engine_post_node(
                this->engine_, &raw_box->node, prio_flags, this->lane_, invoke, raw_box, nullptr);
            if (rc != SLC_OK) {
                destroy_safely(raw_box);
            }
        } else {
            struct IndirectIntrusiveTaskBox;
            using ReboundAlloc = typename std::allocator_traits<Allocator>::template rebind_alloc<
                IndirectIntrusiveTaskBox>;
            using Traits = std::allocator_traits<ReboundAlloc>;
            using BoxPtr = typename Traits::pointer;
            struct IndirectIntrusiveTaskBox {
                slc_task_node_t node{};
                std::unique_ptr<DecayFn> fn_ptr;
                ReboundAlloc alloc;
                BoxPtr self_ptr;

                IndirectIntrusiveTaskBox(std::unique_ptr<DecayFn> p,
                                         const ReboundAlloc& a_in,
                                         BoxPtr sp_in)
                    : fn_ptr(std::move(p)), alloc(a_in), self_ptr(std::move(sp_in)) {}
            };

            // P1-B01: construct DecayFn BEFORE allocating box.
            auto fn_holder = std::make_unique<DecayFn>(std::forward<Function>(f));
            ReboundAlloc rebound(this->alloc_);
            BoxPtr box_ptr = Traits::allocate(rebound, 1u);
            IndirectIntrusiveTaskBox* raw_box = detail::to_raw_address(box_ptr);
            try {
                Traits::construct(rebound, raw_box, std::unique_ptr<DecayFn>{}, rebound, box_ptr);
            } catch (...) {
                Traits::deallocate(rebound, box_ptr, 1u);
                throw;
            }
            raw_box->fn_ptr = std::move(fn_holder); // noexcept transfer

            auto destroy_safely = [](void* ctx) noexcept {
                auto* b = static_cast<IndirectIntrusiveTaskBox*>(ctx);
                std::unique_ptr<DecayFn> local_fn = std::move(b->fn_ptr);
                {
                    ReboundAlloc a = std::move(b->alloc);
                    BoxPtr sp = std::move(b->self_ptr);
                    Traits::destroy(a, b);
                    Traits::deallocate(a, sp, 1u);
                }
                (void)local_fn;
            };

            if (slc_task_node_init(&raw_box->node, sizeof(raw_box->node)) != SLC_OK) {
                destroy_safely(raw_box);
                return;
            }

            auto invoke = [](uint32_t /*slot_id*/, void* /*slot_ws*/, void* ctx) noexcept {
                auto* b = static_cast<IndirectIntrusiveTaskBox*>(ctx);
                std::unique_ptr<DecayFn> local_fn = std::move(b->fn_ptr);
                {
                    ReboundAlloc a = std::move(b->alloc);
                    BoxPtr sp = std::move(b->self_ptr);
                    Traits::destroy(a, b);
                    Traits::deallocate(a, sp, 1u);
                }
                (*local_fn)();
            };

            const slc_err_t rc = slc_engine_post_node(
                this->engine_, &raw_box->node, prio_flags, this->lane_, invoke, raw_box, nullptr);
            if (rc != SLC_OK) {
                destroy_safely(raw_box);
            }
        }
    }
};

template <typename AllocA, typename AllocB>
inline bool operator==(const basic_intrusive_executor<AllocA>& a,
                       const basic_intrusive_executor<AllocB>& b) noexcept {
    return a.equals(b);
}

template <typename AllocA, typename AllocB>
inline bool operator!=(const basic_intrusive_executor<AllocA>& a,
                       const basic_intrusive_executor<AllocB>& b) noexcept {
    return !(a == b);
}

using intrusive_executor = basic_intrusive_executor<std::allocator<void>>;

inline intrusive_executor make_intrusive_executor(Engine& eng,
                                                  slc_priority_t prio = SLC_PRIO_P1_COMPUTE,
                                                  slc_lane_class_t lane = SLC_LANE_FAST,
                                                  ::asio::execution_context* ctx = nullptr) noexcept {
    return intrusive_executor(eng, prio, lane, ctx);
}

inline intrusive_executor make_intrusive_executor(::sluice::cxx::Engine& eng,
                                                  slc_priority_t prio = SLC_PRIO_P1_COMPUTE,
                                                  slc_lane_class_t lane = SLC_LANE_FAST,
                                                  ::asio::execution_context* ctx = nullptr) noexcept {
    return intrusive_executor(eng, prio, lane, ctx);
}

inline intrusive_executor make_intrusive_executor(slc_engine_t eng,
                                                  slc_priority_t prio = SLC_PRIO_P1_COMPUTE,
                                                  slc_lane_class_t lane = SLC_LANE_FAST,
                                                  ::asio::execution_context* ctx = nullptr) noexcept {
    return intrusive_executor(eng, prio, lane, ctx);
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

template <typename Allocator>
struct is_sluice_executor<basic_intrusive_executor<Allocator>> : std::true_type {};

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

template <typename Ex>
struct is_external_io_context_basic_executor : std::false_type {};

template <>
struct is_external_io_context_basic_executor<::asio::io_context::executor_type> : std::true_type {};

template <typename Alloc, auto Bits>
struct is_external_io_context_basic_executor<
    ::asio::io_context::basic_executor_type<Alloc, Bits>> : std::true_type {};

template <typename Ex>
struct is_external_system_executor : std::false_type {};

template <typename B, typename R, typename A>
struct is_external_system_executor<::asio::basic_system_executor<B, R, A>> : std::true_type {};

template <typename Ex>
struct is_static_proven_external_executor
    : std::bool_constant<is_external_io_context_basic_executor<Ex>::value ||
                         is_external_system_executor<Ex>::value> {};

template <typename InnerEx>
struct is_static_proven_external_executor<::asio::strand<InnerEx>>
    : is_static_proven_external_executor<InnerEx> {};

template <typename Ex>
struct is_supported_bridge_executor : is_external_io_context_basic_executor<Ex> {};

template <typename InnerEx>
struct is_supported_bridge_executor<::asio::strand<InnerEx>>
    : is_external_io_context_basic_executor<InnerEx> {};

template <typename Ex>
struct bridge_strand_type {
    using type = ::asio::strand<Ex>;
};

template <typename InnerEx>
struct bridge_strand_type<::asio::strand<InnerEx>> {
    using type = ::asio::strand<InnerEx>;
};

template <typename Target, typename ErasedEx>
inline const Target* safe_erased_target(const ErasedEx& ex) noexcept {
#if SLUICE_ASIO_CAN_USE_TYPEID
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
        if (const auto* is = safe_erased_target<::sluice::asio::intrusive_executor>(ex)) {
            return is->engine();
        }
        if (const auto* st = safe_erased_target<::asio::strand<::sluice::asio::executor>>(ex)) {
            return query_sluice_engine(st->get_inner_executor());
        }
        if (const auto* ist = safe_erased_target<::asio::strand<::sluice::asio::intrusive_executor>>(ex)) {
            return query_sluice_engine(ist->get_inner_executor());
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
        // P1-M04: normalize non-default allocator specializations (e.g. basic_executor<Alloc>
        // or strand<basic_executor<Alloc>>) back to std::allocator<void> via prefer(allocator).
        if constexpr (::asio::can_prefer_v<const Ex&, ::asio::execution::allocator_t<void>>) {
            try {
                auto norm = ::asio::prefer(ex, ::asio::execution::allocator);
                if (norm) {
                    if (const auto* s = safe_erased_target<::sluice::asio::executor>(norm)) {
                        return s->engine();
                    }
                    if (const auto* is = safe_erased_target<::sluice::asio::intrusive_executor>(norm)) {
                        return is->engine();
                    }
                    if (const auto* st = safe_erased_target<::asio::strand<::sluice::asio::executor>>(norm)) {
                        return query_sluice_engine(st->get_inner_executor());
                    }
                    if (const auto* ist = safe_erased_target<::asio::strand<::sluice::asio::intrusive_executor>>(norm)) {
                        return query_sluice_engine(ist->get_inner_executor());
                    }
                }
            } catch (...) {
            }
        }
        return nullptr;
    } else {
        return nullptr;
    }
}

enum class ExecutorDomainKind : uint8_t {
    proven_external = 0u,
    known_sluice    = 1u,
    unknown_erased  = 2u,
    invalid_empty   = 3u,
};

struct ExecutorProbeResult {
    ExecutorDomainKind kind = ExecutorDomainKind::unknown_erased;
    slc_engine_t engine = nullptr;
};

template <typename Ex>
inline ExecutorProbeResult probe_executor_domain(const Ex& ex) noexcept {
    if constexpr (is_sluice_executor<Ex>::value) {
        slc_engine_t eng = ex.engine();
        if (eng == nullptr) {
            return {ExecutorDomainKind::invalid_empty, nullptr};
        }
        return {ExecutorDomainKind::known_sluice, eng};
    } else if constexpr (::asio::can_query_v<Ex, engine_handle_t>) {
        slc_engine_t eng = ::asio::query(ex, engine_handle);
        if (eng == nullptr) {
            return {ExecutorDomainKind::invalid_empty, nullptr};
        }
        return {ExecutorDomainKind::known_sluice, eng};
    } else if constexpr (is_asio_strand<Ex>::value) {
        return probe_executor_domain(ex.get_inner_executor());
    } else if constexpr (is_static_proven_external_executor<Ex>::value) {
        return {ExecutorDomainKind::proven_external, nullptr};
    } else if constexpr (is_erased_asio_executor<Ex>::value) {
        if (!ex) {
            return {ExecutorDomainKind::invalid_empty, nullptr};
        }
        if (const auto* s = safe_erased_target<::sluice::asio::executor>(ex)) {
            return probe_executor_domain(*s);
        }
        if (const auto* is = safe_erased_target<::sluice::asio::intrusive_executor>(ex)) {
            return probe_executor_domain(*is);
        }
        if (const auto* st = safe_erased_target<::asio::strand<::sluice::asio::executor>>(ex)) {
            return probe_executor_domain(*st);
        }
        if (const auto* ist = safe_erased_target<::asio::strand<::sluice::asio::intrusive_executor>>(ex)) {
            return probe_executor_domain(*ist);
        }
        if (const auto* ioc_ex = safe_erased_target<::asio::io_context::executor_type>(ex)) {
            (void)ioc_ex;
            return {ExecutorDomainKind::proven_external, nullptr};
        }
        if (const auto* ioc_st = safe_erased_target<::asio::strand<::asio::io_context::executor_type>>(ex)) {
            (void)ioc_st;
            return {ExecutorDomainKind::proven_external, nullptr};
        }
        if (const auto* sys_ex = safe_erased_target<::asio::system_executor>(ex)) {
            (void)sys_ex;
            return {ExecutorDomainKind::proven_external, nullptr};
        }
        if (const auto* sys_st = safe_erased_target<::asio::strand<::asio::system_executor>>(ex)) {
            (void)sys_st;
            return {ExecutorDomainKind::proven_external, nullptr};
        }
        if (const auto* st_any = safe_erased_target<::asio::strand<::asio::any_io_executor>>(ex)) {
            return probe_executor_domain(st_any->get_inner_executor());
        }
        if constexpr (!std::is_same<Ex, ::asio::any_io_executor>::value) {
            if (const auto* any_io = safe_erased_target<::asio::any_io_executor>(ex)) {
                return probe_executor_domain(*any_io);
            }
            if (const auto* st_ex = safe_erased_target<::asio::strand<Ex>>(ex)) {
                return probe_executor_domain(st_ex->get_inner_executor());
            }
        }
        // P1-M04: normalize non-default allocator specializations via prefer(execution::allocator).
        if constexpr (::asio::can_prefer_v<const Ex&, ::asio::execution::allocator_t<void>>) {
            try {
                auto norm = ::asio::prefer(ex, ::asio::execution::allocator);
                if (norm) {
                    if (const auto* s = safe_erased_target<::sluice::asio::executor>(norm)) {
                        return probe_executor_domain(*s);
                    }
                    if (const auto* is = safe_erased_target<::sluice::asio::intrusive_executor>(norm)) {
                        return probe_executor_domain(*is);
                    }
                    if (const auto* st = safe_erased_target<::asio::strand<::sluice::asio::executor>>(norm)) {
                        return probe_executor_domain(*st);
                    }
                    if (const auto* ist = safe_erased_target<::asio::strand<::sluice::asio::intrusive_executor>>(norm)) {
                        return probe_executor_domain(*ist);
                    }
                    if (const auto* ioc_ex = safe_erased_target<::asio::io_context::executor_type>(norm)) {
                        (void)ioc_ex;
                        return {ExecutorDomainKind::proven_external, nullptr};
                    }
                    if (const auto* ioc_st = safe_erased_target<::asio::strand<::asio::io_context::executor_type>>(norm)) {
                        (void)ioc_st;
                        return {ExecutorDomainKind::proven_external, nullptr};
                    }
                }
            } catch (...) {
            }
        }
        return {ExecutorDomainKind::unknown_erased, nullptr};
    } else {
        return {ExecutorDomainKind::unknown_erased, nullptr};
    }
}

struct ClassifiedDomain {
    slc_err_t rc = SLC_OK;
    bool is_sluice = false;
    slc_engine_t engine = nullptr;
};

template <typename Ex>
inline ClassifiedDomain classify_executor_domain(
    const Ex& ex, slc_engine_t explicit_engine, bool assume_external) noexcept {
    if (explicit_engine != nullptr && assume_external) {
        return {SLC_ERR_INVALID_ARG, false, nullptr};
    }
    const ExecutorProbeResult pr = probe_executor_domain(ex);
    switch (pr.kind) {
        case ExecutorDomainKind::invalid_empty:
            return {SLC_ERR_INVALID_ARG, false, nullptr};
        case ExecutorDomainKind::known_sluice:
            if (assume_external) {
                return {SLC_ERR_INVALID_ARG, false, nullptr};
            }
            if (explicit_engine != nullptr && explicit_engine != pr.engine) {
                return {SLC_ERR_INVALID_ARG, false, nullptr};
            }
            return {SLC_OK, true, pr.engine};
        case ExecutorDomainKind::proven_external:
            if (explicit_engine != nullptr) {
                return {SLC_ERR_INVALID_ARG, false, nullptr};
            }
            return {SLC_OK, false, nullptr};
        case ExecutorDomainKind::unknown_erased:
            if (explicit_engine != nullptr) {
                return {SLC_OK, true, explicit_engine};
            }
            if (assume_external) {
                return {SLC_OK, false, nullptr};
            }
            return {SLC_ERR_INVALID_ARG, false, nullptr};
    }
    return {SLC_ERR_INVALID_ARG, false, nullptr};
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

    ~OpRef() noexcept {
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

template <typename Derived, typename... Args>
OpRef<Derived> create_control(OpControlAllocator pa, Args&&... args) {
    if (!pa.is_valid()) {
        throw ::asio::system_error(
            ::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG),
            "sluice::asio: OpControlAllocator requires both allocate and deallocate or neither");
    }
    void* raw = nullptr;
    const bool from_pool = pa.is_custom();
    if (from_pool) {
        raw = pa.allocate(pa.ctx, sizeof(Derived), alignof(Derived));
        if (raw == nullptr) {
            return OpRef<Derived>{};
        }
        if ((reinterpret_cast<std::uintptr_t>(raw) % alignof(Derived)) != 0u) {
            pa.deallocate(pa.ctx, raw, sizeof(Derived), alignof(Derived));
            throw ::asio::system_error(
                ::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG),
                "sluice::asio: OpControlAllocator returned misaligned storage");
        }
    } else {
        raw = ::operator new(sizeof(Derived), std::align_val_t{alignof(Derived)});
    }
    try {
        Derived* obj = ::new (raw) Derived(std::forward<Args>(args)...);
        return OpRef<Derived>(obj, /*adopt=*/true);
    } catch (...) {
        if (from_pool) {
            pa.deallocate(pa.ctx, raw, sizeof(Derived), alignof(Derived));
        } else {
            ::operator delete(raw, std::align_val_t{alignof(Derived)});
        }
        throw;
    }
}

template <typename A>
struct is_std_nothrow_alloc : std::false_type {};
template <typename T>
struct is_std_nothrow_alloc<std::allocator<T>> : std::true_type {};
#if defined(__has_include)
#  if __has_include(<memory_resource>)
template <typename T>
struct is_std_nothrow_alloc<std::pmr::polymorphic_allocator<T>> : std::true_type {};
#  endif
#endif

template <typename A, typename T, typename = void>
struct has_member_destroy : std::false_type {};
template <typename A, typename T>
struct has_member_destroy<
    A, T, std::void_t<decltype(std::declval<A&>().destroy(std::declval<T*>()))>>
    : std::true_type {};

template <typename Ptr, typename T, typename = void>
struct has_member_pointer_to : std::false_type {};
template <typename Ptr, typename T>
struct has_member_pointer_to<
    Ptr, T, std::void_t<decltype(Ptr::pointer_to(std::declval<T&>()))>>
    : std::true_type {};

template <typename A, typename T>
constexpr bool is_alloc_destroy_nothrow() noexcept {
    if constexpr (is_std_nothrow_alloc<A>::value) {
        return std::is_nothrow_destructible_v<T>;
    } else if constexpr (has_member_destroy<A, T>::value) {
        return noexcept(std::declval<A&>().destroy(std::declval<T*>()));
    } else {
        return std::is_nothrow_destructible_v<T>;
    }
}

template <typename A, typename T>
constexpr bool is_alloc_deallocate_nothrow() noexcept {
    using Ptr = typename std::allocator_traits<A>::pointer;
    if constexpr (is_std_nothrow_alloc<A>::value) {
        return true;
    } else {
        return noexcept(std::declval<A&>().deallocate(std::declval<Ptr&>(), std::size_t{1u}));
    }
}

template <typename T>
struct is_effectively_nothrow_move_constructible
    : std::bool_constant<std::is_nothrow_move_constructible_v<T>> {};

template <typename T, typename Executor>
struct is_effectively_nothrow_move_constructible<::asio::executor_binder<T, Executor>>
    : std::bool_constant<
          std::is_nothrow_move_constructible_v<Executor> &&
#if !defined(SLUICE_INTERNAL_ASIO_MOCK)
          (::asio::uses_executor<T, Executor>::value
               ? std::is_nothrow_constructible_v<T, ::asio::executor_arg_t, Executor&, T&&>
               : is_effectively_nothrow_move_constructible<T>::value)
#else
          is_effectively_nothrow_move_constructible<T>::value
#endif
      > {};

template <typename T, typename Allocator>
struct is_effectively_nothrow_move_constructible<::asio::allocator_binder<T, Allocator>>
    : std::bool_constant<std::is_nothrow_move_constructible_v<Allocator> &&
                         is_effectively_nothrow_move_constructible<T>::value> {};

template <typename T, typename CancellationSlot>
struct is_effectively_nothrow_move_constructible<::asio::cancellation_slot_binder<T, CancellationSlot>>
    : std::bool_constant<std::is_nothrow_move_constructible_v<CancellationSlot> &&
                         is_effectively_nothrow_move_constructible<T>::value> {};

template <typename Ex, typename Fn, typename = void>
struct can_legacy_ts_post : std::false_type {};

template <typename Ex, typename Fn>
struct can_legacy_ts_post<
    Ex, Fn,
    std::enable_if_t<
        ::asio::is_executor<std::decay_t<Ex>>::value &&
        !::asio::can_require_v<const std::decay_t<Ex>&, ::asio::execution::blocking_t::never_t>,
        std::void_t<decltype(std::declval<Ex>().post(
            std::declval<Fn>(),
            ::asio::get_associated_allocator(std::declval<const std::decay_t<Fn>&>())))>>>
    : std::true_type {};

template <typename Ex, typename Fn = void (*)()>
struct is_non_inline_postable_executor
    : std::bool_constant<
          ::asio::can_require_v<const std::decay_t<Ex>&, ::asio::execution::blocking_t::never_t> ||
          can_legacy_ts_post<Ex, Fn>::value> {};

template <typename Ex, typename Fn = void (*)()>
inline constexpr bool is_non_inline_postable_executor_v =
    is_non_inline_postable_executor<Ex, Fn>::value;

// Zero-overhead tag distinguishing an executor already resolved to blocking.never (or legacy TS)
// by pre_resolve_post_ex(E) -> ResolvedPostEx<Q, IsP0443>, avoiding a redundant second
// require(blocking.never) on Q when E::require(blocking.never) returns a distinct type Q (R2 P1-F3).
template <typename Ex, bool IsP0443>
struct ResolvedPostEx {
    static constexpr bool kIsP0443 = IsP0443;
    Ex ex;

    explicit ResolvedPostEx(Ex e) noexcept(std::is_nothrow_move_constructible_v<Ex>)
        : ex(std::move(e)) {}
    ResolvedPostEx(ResolvedPostEx&&) noexcept(std::is_nothrow_move_constructible_v<Ex>) = default;
    ResolvedPostEx(const ResolvedPostEx&) noexcept(std::is_nothrow_copy_constructible_v<Ex>) = default;
    ResolvedPostEx& operator=(ResolvedPostEx&&) noexcept(std::is_nothrow_move_assignable_v<Ex>) = default;
    ResolvedPostEx& operator=(const ResolvedPostEx&) noexcept(std::is_nothrow_copy_assignable_v<Ex>) = default;
};

template <typename Ex, typename Fn>
void execute_resolved_non_inline(Ex&& nb_ex, Fn&& fn, std::true_type /*is_p0443_blocking_never*/) {
    auto alloc = ::asio::get_associated_allocator(fn);
    if constexpr (::asio::can_prefer_v<decltype(nb_ex)&, ::asio::execution::relationship_t::fork_t>) {
        auto fork_ex = ::asio::prefer(std::forward<Ex>(nb_ex), ::asio::execution::relationship.fork);
        if constexpr (::asio::can_prefer_v<decltype(fork_ex)&, ::asio::execution::allocator_t<decltype(alloc)>>) {
            ::asio::prefer(std::move(fork_ex), ::asio::execution::allocator(alloc)).execute(std::forward<Fn>(fn));
        } else {
            fork_ex.execute(std::forward<Fn>(fn));
        }
    } else if constexpr (::asio::can_prefer_v<decltype(nb_ex)&, ::asio::execution::allocator_t<decltype(alloc)>>) {
        ::asio::prefer(std::forward<Ex>(nb_ex), ::asio::execution::allocator(alloc)).execute(std::forward<Fn>(fn));
    } else {
        std::forward<Ex>(nb_ex).execute(std::forward<Fn>(fn));
    }
}

template <typename Ex, typename Fn>
void execute_resolved_non_inline(Ex&& ex, Fn&& fn, std::false_type /*is_legacy_ts*/) {
    auto alloc = ::asio::get_associated_allocator(fn);
    std::forward<Ex>(ex).post(std::forward<Fn>(fn), alloc);
}

template <typename Ex, bool IsP0443, typename Fn>
void post_resolved_ex(ResolvedPostEx<Ex, IsP0443>&& rex, Fn&& fn) {
    execute_resolved_non_inline(std::move(rex.ex), std::forward<Fn>(fn), std::bool_constant<IsP0443>{});
}

template <typename Ex, bool IsP0443, typename Fn>
void post_resolved_ex(const ResolvedPostEx<Ex, IsP0443>& rex, Fn&& fn) {
    execute_resolved_non_inline(rex.ex, std::forward<Fn>(fn), std::bool_constant<IsP0443>{});
}

// Strong non-inline post contract (v0.5.1 R1 B4 + R2 P1-F2/P1-F3):
// Never falls back to ignorable `asio::prefer(ex, blocking.never).execute(...)`.
// Only accepts executors that satisfy `asio::require(ex, blocking.never)` (P0443 hard
// non-inline guarantee) or genuine Networking TS `asio::is_executor<Ex>` with `.post(fn, alloc)`.
template <typename Ex, typename Fn,
          std::enable_if_t<is_non_inline_postable_executor_v<Ex, Fn>, int> = 0>
void post_or_execute(Ex&& ex, Fn&& fn) {
    using ExD = std::decay_t<Ex>;
    if constexpr (::asio::can_require_v<const ExD&, ::asio::execution::blocking_t::never_t>) {
        auto nb_ex = ::asio::require(std::forward<Ex>(ex), ::asio::execution::blocking.never);
        execute_resolved_non_inline(std::move(nb_ex), std::forward<Fn>(fn), std::true_type{});
    } else {
        execute_resolved_non_inline(std::forward<Ex>(ex), std::forward<Fn>(fn), std::false_type{});
    }
}

template <typename AllocT>
using is_raw_pointer_allocator = std::is_pointer<
    typename std::allocator_traits<AllocT>::pointer>;

template <typename AllocT>
using asio_post_alloc_t = std::conditional_t<
    is_raw_pointer_allocator<AllocT>::value,
    AllocT,
    std::allocator<void>>;

template <typename AllocT>
asio_post_alloc_t<AllocT> to_asio_post_alloc(const AllocT& a) noexcept {
    if constexpr (is_raw_pointer_allocator<AllocT>::value) {
        return a;
    } else {
        (void)a;
        return std::allocator<void>{};
    }
}

template <typename HandlerT, typename TrackedEx, typename HandlerAlloc>
class PayloadOwner {
public:
    static_assert(std::is_nothrow_move_constructible_v<TrackedOpGuard> &&
                      std::is_nothrow_destructible_v<TrackedOpGuard>,
                  "TrackedOpGuard must be nothrow movable and destructible");

    using CharAlloc = typename std::allocator_traits<HandlerAlloc>::template rebind_alloc<char>;

    struct AssocPayloadLayout {
        HandlerAlloc alloc;
        TrackedEx tracked_ex;
        TrackedOpGuard op_guard;
        HandlerT handler;

        template <typename H>
        AssocPayloadLayout(const HandlerAlloc& a, TrackedEx tex, TrackedOpGuard guard, H&& h)
            : alloc(a),
              tracked_ex(std::move(tex)),
              op_guard(std::move(guard)),
              handler(std::forward<H>(h)) {}
    };

    struct GlobalPayloadLayout {
        TrackedEx tracked_ex;
        TrackedOpGuard op_guard;
        HandlerT handler;

        template <typename H>
        GlobalPayloadLayout(TrackedEx tex, TrackedOpGuard guard, H&& h)
            : tracked_ex(std::move(tex)),
              op_guard(std::move(guard)),
              handler(std::forward<H>(h)) {}
    };

    using AssocReboundAlloc =
        typename std::allocator_traits<HandlerAlloc>::template rebind_alloc<AssocPayloadLayout>;
    using AssocAllocTraits = std::allocator_traits<AssocReboundAlloc>;

    static constexpr bool compute_use_assoc_alloc() noexcept {
        using AssocPtr = typename AssocAllocTraits::pointer;
        return std::is_nothrow_default_constructible_v<AssocPtr> &&
               std::is_nothrow_move_constructible_v<AssocPtr> &&
               std::is_nothrow_move_assignable_v<AssocPtr> &&
               std::is_nothrow_destructible_v<AssocPtr> &&
               std::is_constructible_v<bool, const AssocPtr&> &&
               noexcept(static_cast<bool>(std::declval<const AssocPtr&>())) &&
               noexcept(to_raw_address(std::declval<const AssocPtr&>())) &&
               is_effectively_nothrow_move_constructible<HandlerT>::value &&
               std::is_nothrow_destructible_v<HandlerT> &&
               std::is_nothrow_move_constructible_v<TrackedEx> &&
               std::is_nothrow_destructible_v<TrackedEx> &&
               std::is_nothrow_move_constructible_v<HandlerAlloc> &&
               std::is_nothrow_copy_constructible_v<HandlerAlloc> &&
               std::is_nothrow_destructible_v<HandlerAlloc> &&
               std::is_nothrow_move_constructible_v<CharAlloc> &&
               std::is_nothrow_constructible_v<CharAlloc, const HandlerAlloc&> &&
               std::is_nothrow_destructible_v<CharAlloc> &&
               std::is_nothrow_constructible_v<AssocReboundAlloc, const HandlerAlloc&> &&
               std::is_nothrow_move_constructible_v<AssocReboundAlloc> &&
               std::is_nothrow_destructible_v<AssocReboundAlloc> &&
               is_alloc_destroy_nothrow<AssocReboundAlloc, AssocPayloadLayout>() &&
               is_alloc_deallocate_nothrow<AssocReboundAlloc, AssocPayloadLayout>();
    }

    static constexpr bool kUseAssocAlloc = compute_use_assoc_alloc();

    using Payload = typename std::conditional<
        kUseAssocAlloc, AssocPayloadLayout, GlobalPayloadLayout>::type;
    using ReboundAlloc = AssocReboundAlloc;
    using AllocTraits  = AssocAllocTraits;
    using StoredPtr = typename std::conditional<
        kUseAssocAlloc, typename AssocAllocTraits::pointer, GlobalPayloadLayout*>::type;

    struct ExtractedPayload {
        HandlerAlloc alloc;
        TrackedEx tracked_ex;
        TrackedOpGuard op_guard;
        HandlerT handler;
    };

    PayloadOwner() noexcept = default;
    PayloadOwner(const PayloadOwner&) = delete;
    PayloadOwner& operator=(const PayloadOwner&) = delete;

    PayloadOwner(PayloadOwner&& other) noexcept : ptr_(std::move(other.ptr_)) {
        other.ptr_ = StoredPtr{};
    }

    PayloadOwner& operator=(PayloadOwner&& other) noexcept {
        if (this != &other) {
            reset();
            ptr_ = std::move(other.ptr_);
            other.ptr_ = StoredPtr{};
        }
        return *this;
    }

    ~PayloadOwner() noexcept {
        reset();
    }

    template <typename H>
    static PayloadOwner create(H&& h, TrackedEx tex, TrackedOpGuard guard,
                               const HandlerAlloc& h_alloc) {
        if constexpr (kUseAssocAlloc) {
            ReboundAlloc rebound(h_alloc);
            typename AllocTraits::pointer p = AllocTraits::allocate(rebound, 1u);
            try {
                AllocTraits::construct(rebound, to_raw_address(p), h_alloc, std::move(tex),
                                       std::move(guard), std::forward<H>(h));
            } catch (...) {
                AllocTraits::deallocate(rebound, p, 1u);
                throw;
            }
            return PayloadOwner(std::move(p));
        } else {
            (void)h_alloc;
            return PayloadOwner(new Payload(
                std::move(tex), std::move(guard), std::forward<H>(h)));
        }
    }

    explicit operator bool() const noexcept { return static_cast<bool>(ptr_); }
    Payload* get() const noexcept { return ptr_ ? to_raw_address(ptr_) : nullptr; }

    ExtractedPayload release_into_stack() noexcept {
        static_assert(kUseAssocAlloc, "release_into_stack requires kUseAssocAlloc");
        StoredPtr p = std::move(ptr_);
        ptr_ = StoredPtr{};
        Payload* raw = to_raw_address(p);
        HandlerAlloc local_h_alloc = std::move(raw->alloc);
        TrackedEx local_tex = std::move(raw->tracked_ex);
        TrackedOpGuard local_guard = std::move(raw->op_guard);
        HandlerT local_h = std::move(raw->handler);
        {
            ReboundAlloc rebound(std::as_const(local_h_alloc));
            if constexpr (is_std_nothrow_alloc<ReboundAlloc>::value) {
                raw->~Payload();
            } else {
                AllocTraits::destroy(rebound, raw);
            }
            AllocTraits::deallocate(rebound, p, 1u);
        }
        return ExtractedPayload{
            std::move(local_h_alloc),
            std::move(local_tex),
            std::move(local_guard),
            std::move(local_h)};
    }

    void reset() noexcept {
        StoredPtr p = std::move(ptr_);
        if (!p) {
            return;
        }
        ptr_ = StoredPtr{};
        if constexpr (kUseAssocAlloc) {
            Payload* raw = to_raw_address(p);
            HandlerAlloc local_h_alloc = std::move(raw->alloc);
            TrackedEx local_tex = std::move(raw->tracked_ex);
            TrackedOpGuard local_guard = std::move(raw->op_guard);
            HandlerT local_h = std::move(raw->handler);
            {
                ReboundAlloc rebound(std::as_const(local_h_alloc));
                if constexpr (is_std_nothrow_alloc<ReboundAlloc>::value) {
                    raw->~Payload();
                } else {
                    AllocTraits::destroy(rebound, raw);
                }
                AllocTraits::deallocate(rebound, p, 1u);
            }
            (void)local_tex;
            (void)local_guard;
            (void)local_h;
        } else {
            delete p;
        }
    }

    template <typename DispatchFn>
    void invoke_pinned_and_destroy(DispatchFn&& fn) {
        static_assert(!kUseAssocAlloc,
                      "invoke_pinned_and_destroy is only valid for global-storage (!kUseAssocAlloc) payloads");
        Payload* p = ptr_;
        ptr_ = nullptr;
        if (p == nullptr) {
            return;
        }
        struct GlobalGuard {
            Payload* raw;
            ~GlobalGuard() noexcept { delete raw; }
        } g{p};
        std::forward<DispatchFn>(fn)(std::move(p->handler));
    }

private:
    explicit PayloadOwner(StoredPtr p) noexcept : ptr_(std::move(p)) {}
    StoredPtr ptr_{};
};

inline void cpu_relax() noexcept {
#if (defined(__x86_64__) || defined(__i386__)) && (defined(__GNUC__) || defined(__clang__))
    __asm__ __volatile__("pause" ::: "memory");
#elif defined(__aarch64__) && (defined(__GNUC__) || defined(__clang__))
    __asm__ __volatile__("yield" ::: "memory");
#else
    std::atomic_signal_fence(std::memory_order_seq_cst);
#endif
}

template <typename Ex>
inline auto pre_resolve_post_ex(const Ex& ex) {
    static_assert(
        is_non_inline_postable_executor_v<Ex>,
        "sluice::asio requires a non-inline postable executor "
        "(supporting asio::require(ex, asio::execution::blocking.never) or legacy Networking TS asio::is_executor<Ex>::post)");
    if constexpr (::asio::can_require_v<const Ex&, ::asio::execution::blocking_t::never_t>) {
        auto nb_ex = ::asio::require(ex, ::asio::execution::blocking.never);
        using Q = std::decay_t<decltype(nb_ex)>;
        return ResolvedPostEx<Q, true>(std::move(nb_ex));
    } else {
        return ResolvedPostEx<Ex, false>(ex);
    }
}

inline void*& tls_post_active_op() noexcept {
    thread_local void* active_op = nullptr;
    return active_op;
}

inline void**& tls_post_rollback_slot() noexcept {
    thread_local void** rollback_slot = nullptr;
    return rollback_slot;
}

struct ScopedPostRollback {
    void* prev_op = nullptr;
    void** prev_slot = nullptr;
    ScopedPostRollback(void* op, void** out_raw_ptr) noexcept
        : prev_op(tls_post_active_op()),
          prev_slot(tls_post_rollback_slot()) {
        *out_raw_ptr = nullptr;
        tls_post_active_op() = op;
        tls_post_rollback_slot() = out_raw_ptr;
    }
    ~ScopedPostRollback() noexcept {
        tls_post_active_op() = prev_op;
        tls_post_rollback_slot() = prev_slot;
    }
};

template <typename Derived, typename HandlerT, typename TrackedEx, typename HandlerAlloc>
struct OpControlBase {
    using CancSlot = ::asio::associated_cancellation_slot_t<HandlerT>;
    using PayloadHandle = PayloadOwner<HandlerT, TrackedEx, HandlerAlloc>;
    using HandlerAllocType = HandlerAlloc;
    using TrackedExType = TrackedEx;
    using PostExType = std::decay_t<decltype(pre_resolve_post_ex(std::declval<const TrackedEx&>()))>;
    using HandlerType = HandlerT;

    static constexpr uint32_t kHandoffReady      = 1u;
    static constexpr uint32_t kHandoffHolderUnit = 2u;
    static constexpr uint32_t kHandoffPublished  = 1u << 31;

    slc_op_storage_t storage{};
    PayloadHandle payload;
    // Pre-resolved blocking.never executor on initiating thread so L0 done_cb NEVER
    // repeats prefer(blocking.never) or slc_engine_track_op_clone.
    std::optional<PostExType> post_ex;
    CancSlot slot;
    OpControlAllocator pool_alloc{};
    std::atomic<uint32_t> refs{1u};
    std::atomic<slc_op_t> op_handle{nullptr};
    std::atomic<uint8_t> state{kStateInit};
    std::atomic<uint32_t> handoff{kHandoffHolderUnit};
    bool slot_armed = false;
    std::atomic<bool> slot_installed{false};

    OpControlBase(PayloadHandle pl, PostExType pex, CancSlot s, OpControlAllocator pa)
        noexcept(std::is_nothrow_move_constructible_v<PostExType>)
        : payload(std::move(pl)),
          post_ex(std::in_place, std::move(pex)),
          slot(std::move(s)),
          pool_alloc(pa) {}

    void reset_leaf() noexcept {}
    void discard_handoff_result() noexcept {}

    void add_ref() noexcept {
        refs.fetch_add(1u, std::memory_order_relaxed);
    }

    void release() noexcept {
        if (refs.fetch_sub(1u, std::memory_order_acq_rel) == 1u) {
            auto* self = static_cast<Derived*>(this);
            const OpControlAllocator pa = self->pool_alloc;
            self->~Derived();
            if (pa.is_custom()) {
                pa.deallocate(pa.ctx, self, sizeof(Derived), alignof(Derived));
            } else {
                ::operator delete(self, std::align_val_t{alignof(Derived)});
            }
        }
    }

    bool try_acquire_handoff_holder() noexcept {
        uint32_t h = handoff.load(std::memory_order_acquire);
        for (;;) {
            if ((h & kHandoffPublished) != 0u) {
                return false;
            }
            if (handoff.compare_exchange_weak(
                    h, h + kHandoffHolderUnit,
                    std::memory_order_acq_rel, std::memory_order_acquire)) {
                return true;
            }
        }
    }

    bool mark_l0_ready_and_maybe_publish() noexcept {
        uint32_t h = handoff.load(std::memory_order_acquire);
        for (;;) {
            const uint32_t holders = h & ~(kHandoffReady | kHandoffPublished);
            const uint32_t next = (holders == 0u)
                ? (h | kHandoffReady | kHandoffPublished)
                : (h | kHandoffReady);
            if (handoff.compare_exchange_weak(
                    h, next,
                    std::memory_order_acq_rel, std::memory_order_acquire)) {
                return (holders == 0u);
            }
        }
    }

    bool release_handoff_holder() noexcept {
        uint32_t h = handoff.load(std::memory_order_acquire);
        for (;;) {
            const uint32_t next_holders =
                (h & ~(kHandoffReady | kHandoffPublished)) - kHandoffHolderUnit;
            const bool publish = (next_holders == 0u) && ((h & kHandoffReady) != 0u);
            const uint32_t next =
                next_holders | (h & kHandoffReady) | (publish ? kHandoffPublished : 0u);
            if (handoff.compare_exchange_weak(
                    h, next,
                    std::memory_order_acq_rel, std::memory_order_acquire)) {
                return publish;
            }
        }
    }
};

template <typename Op>
inline void publish_op_completion(Op* op, bool /*from_l0*/ = false) noexcept {
    op->state.store(kStateDone, std::memory_order_release);
    op->deliver_from_handoff();
}

template <typename Op>
struct CancelProxy {
    OpRef<Op> op;
    bool is_slot_owner = false;

    explicit CancelProxy(Op* p) noexcept : op(p), is_slot_owner(p != nullptr) {
        if (op.ptr != nullptr) {
            op.ptr->slot_installed.store(true, std::memory_order_release);
        }
    }

    // Snapshot copies (e.g. ThreadSafeSlot::emit) do NOT own the slot installation (P1-R3-M02).
    CancelProxy(const CancelProxy& other) noexcept : op(other.op), is_slot_owner(false) {}

    // Move transfers slot ownership into the cancellation slot.
    CancelProxy(CancelProxy&& other) noexcept
        : op(std::move(other.op)),
          is_slot_owner(std::exchange(other.is_slot_owner, false)) {}

    CancelProxy& operator=(const CancelProxy&) = delete;
    CancelProxy& operator=(CancelProxy&&) = delete;

    ~CancelProxy() noexcept {
        if (is_slot_owner && op.ptr != nullptr) {
            op.ptr->slot_installed.store(false, std::memory_order_release);
        }
    }

    void operator()(::asio::cancellation_type_t type) const noexcept {
        if (type == ::asio::cancellation_type::none || op.ptr == nullptr) {
            return;
        }
        OpRef<Op> keep_alive(op);
        Op* raw = keep_alive.ptr;
        // P1-B04: acquire handoff holder before dropping keep_alive so op cannot
        // be published or recycled until slc_op_cancel returns and we exit.
        if (!raw->try_acquire_handoff_holder()) {
            return;
        }
        keep_alive.reset();

        uint8_t cur = raw->state.load(std::memory_order_seq_cst);
        for (;;) {
            if (cur == kStateInit) {
                if (raw->state.compare_exchange_weak(
                        cur, kStateCancelRequested, std::memory_order_seq_cst)) {
                    break;
                }
            } else if (cur == kStateArmed) {
                if (raw->state.compare_exchange_weak(
                        cur, kStateCancelled, std::memory_order_seq_cst)) {
                    slc_op_t h = raw->op_handle.load(std::memory_order_seq_cst);
                    if (h != nullptr) {
                        (void)slc_op_cancel(h);
                    }
                    break;
                }
            } else {
                break;
            }
        }
        if (raw->release_handoff_holder()) {
            publish_op_completion(raw, /*from_l0=*/true);
        }
    }
};

template <typename Op>
void arm_cancel_slot(Op* op_box) {
    if (op_box->slot.is_connected()) {
        op_box->slot_armed = true;
        op_box->slot.assign(CancelProxy<Op>(op_box));
    }
}

template <typename Op>
inline void clear_owned_cancel_slot(Op* op) noexcept {
    if (op != nullptr &&
        op->slot_armed &&
        op->slot_installed.exchange(false, std::memory_order_acq_rel) &&
        op->slot.is_connected()) {
        op->slot.clear();
    }
}

template <typename Op, typename DispatchFn>
struct InlineCompletionDispatch {
    using allocator_type = asio_post_alloc_t<typename Op::HandlerAllocType>;

    allocator_type alloc;
    OpRef<Op> ctrl_ref;
    typename Op::TrackedExType tracked_ex;
    TrackedOpGuard op_guard;
    DispatchFn fn;
    typename Op::HandlerType handler;

    InlineCompletionDispatch(const typename Op::HandlerAllocType& a, OpRef<Op> r, typename Op::TrackedExType tex,
                             TrackedOpGuard g, DispatchFn f, typename Op::HandlerType h) noexcept
        : alloc(to_asio_post_alloc(a)),
          ctrl_ref(std::move(r)),
          tracked_ex(std::move(tex)),
          op_guard(std::move(g)),
          fn(std::move(f)),
          handler(std::move(h)) {}

    InlineCompletionDispatch(InlineCompletionDispatch&& other) noexcept
        : alloc(std::move(other.alloc)),
          ctrl_ref(std::move(other.ctrl_ref)),
          tracked_ex(std::move(other.tracked_ex)),
          op_guard(std::move(other.op_guard)),
          fn(std::move(other.fn)),
          handler(std::move(other.handler)) {}
    InlineCompletionDispatch(const InlineCompletionDispatch&) = delete;
    InlineCompletionDispatch& operator=(const InlineCompletionDispatch&) = delete;
    InlineCompletionDispatch& operator=(InlineCompletionDispatch&&) = delete;

    ~InlineCompletionDispatch() noexcept {
        if (ctrl_ref.ptr != nullptr) {
            if (tls_post_active_op() == static_cast<void*>(ctrl_ref.ptr) &&
                tls_post_rollback_slot() != nullptr) {
                *(tls_post_rollback_slot()) = static_cast<void*>(ctrl_ref.release_ptr());
                return;
            }
            // Dropped on abandoned queue outside target execution domain: release kernel/control
            // resources safely WITHOUT calling foreign-domain slot.clear() (p1a-B05).
            ctrl_ref.ptr->reset_leaf();
            ctrl_ref.reset();
        }
    }

    allocator_type get_allocator() const noexcept { return alloc; }

    void operator()() {
        typename Op::TrackedExType local_tex = std::move(tracked_ex);
        TrackedOpGuard local_guard = std::move(op_guard);
        OpRef<Op> local_ref = std::move(ctrl_ref);
        DispatchFn local_fn = std::move(fn);
        typename Op::HandlerType local_h = std::move(handler);
        if (local_ref.ptr != nullptr) {
            local_ref.ptr->reset_leaf();
        }
        clear_owned_cancel_slot(local_ref.ptr);
        local_ref.reset();
        std::move(local_fn)(std::move(local_h));
        (void)local_tex;
        (void)local_guard;
    }
};

// Immediate completion dispatch for !kUseAssocAlloc payloads (runs outside L0).
template <typename Op, typename DispatchFn>
struct ImmediatePayloadDispatch {
    using allocator_type = std::allocator<void>;

    OpRef<Op> ctrl_ref;
    typename Op::PayloadHandle payload;
    DispatchFn fn;

    ImmediatePayloadDispatch(OpRef<Op> r, typename Op::PayloadHandle pl, DispatchFn f) noexcept
        : ctrl_ref(std::move(r)), payload(std::move(pl)), fn(std::move(f)) {}

    ImmediatePayloadDispatch(ImmediatePayloadDispatch&&) noexcept = default;
    ImmediatePayloadDispatch(const ImmediatePayloadDispatch&) = delete;
    ImmediatePayloadDispatch& operator=(const ImmediatePayloadDispatch&) = delete;
    ImmediatePayloadDispatch& operator=(ImmediatePayloadDispatch&&) = delete;

    ~ImmediatePayloadDispatch() noexcept {
        if (ctrl_ref.ptr != nullptr) {
            if (tls_post_active_op() == static_cast<void*>(ctrl_ref.ptr) &&
                tls_post_rollback_slot() != nullptr) {
                *(tls_post_rollback_slot()) = static_cast<void*>(ctrl_ref.release_ptr());
                return;
            }
            // Dropped on abandoned queue outside target execution domain: do NOT cross-thread
            // clear foreign cancel slot (p1a-B05).
            ctrl_ref.ptr->reset_leaf();
            ctrl_ref.reset();
        }
    }

    allocator_type get_allocator() const noexcept { return {}; }

    void operator()() {
        OpRef<Op> local_ref = std::move(ctrl_ref);
        auto local_payload = std::move(payload);
        auto local_fn = std::move(fn);
        if (local_ref.ptr != nullptr) {
            local_ref.ptr->reset_leaf();
        }
        clear_owned_cancel_slot(local_ref.ptr);
        local_ref.reset();
        local_payload.invoke_pinned_and_destroy(std::move(local_fn));
    }
};

// Pending completion dispatch (primary attempt using handler/default allocator).
// - On ::asio::post exception or silent execute() rejection, rolls ctrl_ref back to
//   post_completion_from_handoff via ScopedPostRollback (p1a-B01).
// - If dropped unexecuted on a torn-down/abandoned queue, NEVER calls slot.clear() across
//   execution domains (p1a-B05); slot.clear() runs ONLY inside operator() on the target domain.
template <typename Op, typename AllocT = std::allocator<void>>
struct DeferredHandoffDispatch {
    using allocator_type = asio_post_alloc_t<AllocT>;

    OpRef<Op> ctrl_ref;
    allocator_type alloc;

    explicit DeferredHandoffDispatch(OpRef<Op> r, const AllocT& a = AllocT{}) noexcept
        : ctrl_ref(std::move(r)), alloc(to_asio_post_alloc(a)) {}
    DeferredHandoffDispatch(DeferredHandoffDispatch&&) noexcept = default;
    DeferredHandoffDispatch(const DeferredHandoffDispatch&) = delete;
    DeferredHandoffDispatch& operator=(const DeferredHandoffDispatch&) = delete;
    DeferredHandoffDispatch& operator=(DeferredHandoffDispatch&&) = delete;

    ~DeferredHandoffDispatch() noexcept {
        if (ctrl_ref.ptr != nullptr) {
            if (tls_post_active_op() == static_cast<void*>(ctrl_ref.ptr) &&
                tls_post_rollback_slot() != nullptr) {
                *(tls_post_rollback_slot()) = static_cast<void*>(ctrl_ref.release_ptr());
                return;
            }
            // Dropped on abandoned queue outside target domain: reclaim kernel result/leaf/payload
            // WITHOUT calling foreign-domain slot.clear() (p1a-B05).
            ctrl_ref.ptr->discard_handoff_result();
            ctrl_ref.ptr->reset_leaf();
            ctrl_ref.ptr->payload.reset();
            ctrl_ref.reset();
        }
    }

    allocator_type get_allocator() const noexcept { return alloc; }

    void operator()() {
        OpRef<Op> local_ref = std::move(ctrl_ref);
        auto local_fn = local_ref.ptr->make_handoff_dispatch();
        auto local_payload = std::move(local_ref.ptr->payload);
        local_ref.ptr->reset_leaf();
        clear_owned_cancel_slot(local_ref.ptr);
        local_ref.reset();
        if constexpr (Op::PayloadHandle::kUseAssocAlloc) {
            auto extracted = local_payload.release_into_stack();
            std::move(local_fn)(std::move(extracted.handler));
        } else {
            local_payload.invoke_pinned_and_destroy(std::move(local_fn));
        }
    }
};

// Immediate completion posting on the initiating thread (OUTSIDE L0).
// Propagates ::asio::post exceptions (P1-B03 / P1-R2-B03) after cleaning up owned cancel slot & control block.
template <typename Op, typename DispatchFn>
void post_completion_immediate(OpRef<Op> ref, DispatchFn&& dispatch_fn) {
    Op* op = ref.ptr;
    op->state.store(kStateDone, std::memory_order_seq_cst);
    op->reset_leaf();
    if (!op->payload || !op->post_ex.has_value()) {
        op->post_ex.reset();
        clear_owned_cancel_slot(op);
        return;
    }
    auto ex = std::move(*op->post_ex);
    op->post_ex.reset();
    using DecayFn = std::decay_t<DispatchFn>;
    void* rolled_back = nullptr;
    try {
        ScopedPostRollback rb_scope(static_cast<void*>(op), &rolled_back);
#if defined(SLUICE_ENABLE_TEST_HOOKS)
        if (consume_test_fail_next_op_post()) {
            throw std::bad_alloc();
        }
#endif
        auto payload = std::move(op->payload);
        if constexpr (Op::PayloadHandle::kUseAssocAlloc) {
            static_assert(std::is_nothrow_move_constructible_v<DecayFn> &&
                              std::is_nothrow_destructible_v<DecayFn>,
                          "sluice::asio internal invariant: DispatchFn must be nothrow movable and destructible "
                          "when PayloadOwner::kUseAssocAlloc is true");
            auto extracted = payload.release_into_stack();
            ::sluice::asio::detail::post_resolved_ex(
                std::move(ex),
                InlineCompletionDispatch<Op, DecayFn>(
                    std::move(extracted.alloc),
                    std::move(ref),
                    std::move(extracted.tracked_ex),
                    std::move(extracted.op_guard),
                    std::forward<DispatchFn>(dispatch_fn),
                    std::move(extracted.handler)));
        } else {
            ::sluice::asio::detail::post_resolved_ex(
                std::move(ex),
                ImmediatePayloadDispatch<Op, DecayFn>(
                    std::move(ref),
                    std::move(payload),
                    std::forward<DispatchFn>(dispatch_fn)));
        }
    } catch (...) {
        OpRef<Op> failed_ref = ref.ptr
            ? std::move(ref)
            : OpRef<Op>(static_cast<Op*>(rolled_back), /*adopt=*/true);
        if (failed_ref.ptr != nullptr) {
            clear_owned_cancel_slot(failed_ref.ptr);
        }
        throw;
    }
    if (rolled_back != nullptr || ref.ptr != nullptr) {
        // p1-B1: Silent rejection by executor::execute() on immediate path MUST NOT silently
        // return success. Reclaim control block, release acquired lease/permit (already dropped
        // with the rejected dispatch), clear owned cancel slot on initiating thread, and throw
        // an explicit synchronous submission error.
        OpRef<Op> rejected_ref = ref.ptr
            ? std::move(ref)
            : OpRef<Op>(static_cast<Op*>(rolled_back), /*adopt=*/true);
        rejected_ref.ptr->reset_leaf();
        clear_owned_cancel_slot(rejected_ref.ptr);
        rejected_ref.reset();
        throw ::asio::system_error(
            ::sluice::asio::make_error_code(SLC_ERR_INTERNAL),
            "sluice::asio: target executor silently rejected immediate completion post");
    }
}

// Pending completion posting for 1.0/1.3 Direct Callback ops (zero background threads, zero global stacks).
// - Uses pre-resolved blocking.never executor `post_ex`.
// - Attempt 1: post with handler's associated allocator (if kUseAssocAlloc) or default allocator.
// - Checks BOTH no-exception AND rollback-slot-empty (p1a-B01: handles silent execute() rejection).
// - Attempt 2 (fallback on same target executor): strip custom allocator and retry once with
//   std::allocator<void>.
// - If both attempts fail (double OOM or permanently rejecting executor): safely release kernel
//   lease/permit and payload WITHOUT calling cross-thread slot.clear() (see KNOWN_LIMITATIONS.md).
template <typename Op>
void post_completion_from_handoff(Op* op) noexcept {
    OpRef<Op> ref(op, /*adopt=*/true);
    if (!op->payload || !op->post_ex.has_value()) {
        op->post_ex.reset();
        op->discard_handoff_result();
        op->reset_leaf();
        op->payload.reset();
        return;
    }
    auto ex = std::move(*op->post_ex);
    op->post_ex.reset();

    void* rolled_back = nullptr;
    bool posted = false;
    {
        ScopedPostRollback rb_scope(static_cast<void*>(op), &rolled_back);
        try {
#if defined(SLUICE_ENABLE_TEST_HOOKS)
            if (consume_test_fail_next_op_post()) {
                throw std::bad_alloc();
            }
#endif
            if constexpr (Op::PayloadHandle::kUseAssocAlloc) {
                auto h_alloc = op->payload.get()->alloc;
                ::sluice::asio::detail::post_resolved_ex(
                    ex,
                    DeferredHandoffDispatch<Op, typename Op::HandlerAllocType>(
                        std::move(ref), std::move(h_alloc)));
            } else {
                ::sluice::asio::detail::post_resolved_ex(
                    ex,
                    DeferredHandoffDispatch<Op, std::allocator<void>>(std::move(ref)));
            }
            posted = true;
        } catch (...) {
            posted = false;
        }
    }
    if (posted && rolled_back == nullptr && ref.ptr == nullptr) {
        return;
    }

    OpRef<Op> failed_ref = ref.ptr
        ? std::move(ref)
        : OpRef<Op>(static_cast<Op*>(rolled_back), /*adopt=*/true);
    if (!failed_ref.ptr) {
        return;
    }

    void* retry_rolled_back = nullptr;
    bool retry_posted = false;
    {
        ScopedPostRollback rb_scope2(static_cast<void*>(failed_ref.ptr), &retry_rolled_back);
        try {
            if constexpr (::asio::can_prefer_v<const decltype(ex.ex)&, ::asio::execution::allocator_t<void>>) {
                auto ex_default = ::asio::prefer(ex.ex, ::asio::execution::allocator);
                ::sluice::asio::detail::execute_resolved_non_inline(
                    std::move(ex_default),
                    DeferredHandoffDispatch<Op, std::allocator<void>>(std::move(failed_ref)),
                    std::bool_constant<decltype(ex)::kIsP0443>{});
            } else {
                ::sluice::asio::detail::post_resolved_ex(
                    std::move(ex),
                    DeferredHandoffDispatch<Op, std::allocator<void>>(std::move(failed_ref)));
            }
            retry_posted = true;
        } catch (...) {
            retry_posted = false;
        }
    }
    if (retry_posted && retry_rolled_back == nullptr && failed_ref.ptr == nullptr) {
        return;
    }

    OpRef<Op> final_ref = failed_ref.ptr
        ? std::move(failed_ref)
        : OpRef<Op>(static_cast<Op*>(retry_rolled_back), /*adopt=*/true);
    if (final_ref.ptr != nullptr) {
        // Double failure (custom + default allocator) or permanently rejecting executor:
        // safely reclaim kernel lease/permit/leaf/payload without cross-thread slot.clear().
        final_ref.ptr->discard_handoff_result();
        final_ref.ptr->reset_leaf();
        final_ref.ptr->payload.reset();
        final_ref.reset();
    }
}

template <typename Op, typename CompleteFn>
void finish_async_init(Op* op_box, OpRef<Op>& init_ref,
                       slc_err_t rc, slc_op_t op_handle, CompleteFn&& complete_fn) {
    if (rc == SLC_PENDING) {
        // Ownership transfers to the wait-free handoff machine (P1-B04).
        (void)init_ref.release_ptr();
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
        if (op_box->release_handoff_holder()) {
            publish_op_completion(op_box);
        }
        return;
    }

    // P1-R2-M01: On immediate completion, publish kStateDone and wait for any concurrent
    // CancelProxy handoff holder to exit before post_completion_immediate can destroy op_box.
    op_box->state.store(kStateDone, std::memory_order_seq_cst);
    for (;;) {
        uint32_t expected = Op::kHandoffHolderUnit;
        if (op_box->handoff.compare_exchange_weak(
                expected, Op::kHandoffPublished,
                std::memory_order_acq_rel, std::memory_order_acquire)) {
            break;
        }
        cpu_relax();
    }
    post_completion_immediate(std::move(init_ref), std::forward<CompleteFn>(complete_fn));
}

template <typename Op>
inline void complete_from_l0(Op* op) noexcept {
    if (op->mark_l0_ready_and_maybe_publish()) {
        publish_op_completion(op, /*from_l0=*/true);
    }
}

template <typename Ex>
inline bool is_tracked_sluice_executor(const Ex& ex) noexcept {
    if constexpr (is_sluice_executor<Ex>::value) {
        return ex.is_tracked();
    } else if constexpr (is_asio_strand<Ex>::value) {
        return is_tracked_sluice_executor(ex.get_inner_executor());
    } else {
        if constexpr (::asio::can_query_v<const Ex&, ::asio::execution::outstanding_work_t>) {
            if constexpr (is_erased_asio_executor<Ex>::value) {
                if (!ex) {
                    return false;
                }
            }
            if (::asio::query(ex, ::asio::execution::outstanding_work) ==
                ::asio::execution::outstanding_work.tracked) {
                return true;
            }
        }
        // In real Standalone Asio, P0443 outstanding_work_t::static_query provides a default
        // `untracked` fallback for all valid standard executors (even erased wrappers that do not
        // forward query(outstanding_work_t)), so inspect erased targets whenever query != tracked.
        if constexpr (is_erased_asio_executor<Ex>::value) {
        if (!ex) {
            return false;
        }
        if (const auto* s = safe_erased_target<::sluice::asio::executor>(ex)) {
            return s->is_tracked();
        }
        if (const auto* is = safe_erased_target<::sluice::asio::intrusive_executor>(ex)) {
            return is->is_tracked();
        }
        if (const auto* st = safe_erased_target<::asio::strand<::sluice::asio::executor>>(ex)) {
            return is_tracked_sluice_executor(st->get_inner_executor());
        }
        if (const auto* ist = safe_erased_target<::asio::strand<::sluice::asio::intrusive_executor>>(ex)) {
            return is_tracked_sluice_executor(ist->get_inner_executor());
        }
        if (const auto* st_any = safe_erased_target<::asio::strand<::asio::any_io_executor>>(ex)) {
            return is_tracked_sluice_executor(st_any->get_inner_executor());
        }
        if constexpr (!std::is_same<Ex, ::asio::any_io_executor>::value) {
            if (const auto* any_io = safe_erased_target<::asio::any_io_executor>(ex)) {
                return is_tracked_sluice_executor(*any_io);
            }
            if (const auto* st_ex = safe_erased_target<::asio::strand<Ex>>(ex)) {
                return is_tracked_sluice_executor(st_ex->get_inner_executor());
            }
        }
        // P1-R2-M03: also normalize non-default allocator specializations in erased fallback.
        if constexpr (::asio::can_prefer_v<const Ex&, ::asio::execution::allocator_t<void>>) {
            try {
                auto norm = ::asio::prefer(ex, ::asio::execution::allocator);
                if (norm) {
                    if (const auto* s = safe_erased_target<::sluice::asio::executor>(norm)) {
                        return s->is_tracked();
                    }
                    if (const auto* is = safe_erased_target<::sluice::asio::intrusive_executor>(norm)) {
                        return is->is_tracked();
                    }
                    if (const auto* st = safe_erased_target<::asio::strand<::sluice::asio::executor>>(norm)) {
                        return is_tracked_sluice_executor(st->get_inner_executor());
                    }
                    if (const auto* ist = safe_erased_target<::asio::strand<::sluice::asio::intrusive_executor>>(norm)) {
                        return is_tracked_sluice_executor(ist->get_inner_executor());
                    }
                }
            } catch (...) {
            }
        }
            return false;
        }
        return false;
    }
}

template <typename Ex>
auto prefer_tracked_or_identity(Ex&& ex) {
    if constexpr (::asio::can_prefer_v<Ex, ::asio::execution::outstanding_work_t::tracked_t>) {
        return ::asio::prefer(std::forward<Ex>(ex), ::asio::execution::outstanding_work.tracked);
    } else {
        return typename std::decay<Ex>::type(std::forward<Ex>(ex));
    }
}

template <typename AssocEx>
auto make_tracked_ex(AssocEx&& assoc_ex, slc_engine_t target_eng, bool* out_cloned = nullptr) {
    using ExT = typename std::decay<AssocEx>::type;
    if (out_cloned != nullptr) {
        *out_cloned = false;
    }
    if (target_eng != nullptr) {
        ScopedActiveClone clone_scope(target_eng);
        if constexpr (::asio::can_require_v<const ExT&, clone_tracked_t>) {
            auto res = ::asio::require(std::forward<AssocEx>(assoc_ex), clone_tracked);
            if (out_cloned != nullptr) {
                *out_cloned = clone_scope.cloned;
            }
            return res;
        } else if constexpr (is_erased_asio_executor<ExT>::value) {
            if (assoc_ex) {
                if (const auto* s = safe_erased_target<::sluice::asio::executor>(assoc_ex)) {
                    auto res = ExT(::asio::require(*s, clone_tracked));
                    if (out_cloned != nullptr) {
                        *out_cloned = clone_scope.cloned;
                    }
                    return res;
                }
                if (const auto* st = safe_erased_target<::asio::strand<::sluice::asio::executor>>(assoc_ex)) {
                    auto res = ExT(::asio::require(*st, clone_tracked));
                    if (out_cloned != nullptr) {
                        *out_cloned = clone_scope.cloned;
                    }
                    return res;
                }
                // Note: intentionally do NOT construct ExT(intrusive_executor) here so 1.0 TUs
                // never instantiate intrusive_executor::execute() (@SLUICE_1.4); erased
                // intrusive_executor goes through ScopedActiveClone + asio::prefer below.
            }
            auto res = ::sluice::asio::detail::prefer_tracked_or_identity(std::forward<AssocEx>(assoc_ex));
            if (out_cloned != nullptr) {
                *out_cloned = clone_scope.cloned;
            }
            return res;
        } else {
            auto res = ::sluice::asio::detail::prefer_tracked_or_identity(std::forward<AssocEx>(assoc_ex));
            if (out_cloned != nullptr) {
                *out_cloned = clone_scope.cloned;
            }
            return res;
        }
    }
    return ::sluice::asio::detail::prefer_tracked_or_identity(std::forward<AssocEx>(assoc_ex));
}

template <typename TrackedEx>
inline bool verify_tracked_sluice_work(const TrackedEx& tracked_ex,
                                       slc_engine_t target_eng,
                                       bool cloned = true) noexcept {
    if (target_eng == nullptr) {
        return true;
    }
    if (!cloned) {
        return false;
    }
    if constexpr (is_sluice_executor<TrackedEx>::value ||
                  is_asio_strand<TrackedEx>::value ||
                  is_erased_asio_executor<TrackedEx>::value) {
        return is_tracked_sluice_executor(tracked_ex);
    } else if constexpr (::asio::can_query_v<const TrackedEx&, ::asio::execution::outstanding_work_t>) {
        return ::asio::query(tracked_ex, ::asio::execution::outstanding_work) ==
               ::asio::execution::outstanding_work.tracked;
    } else {
        (void)tracked_ex;
        return true;
    }
}

// Concept-compliant sentinel executor for detecting whether a token has an explicitly bound executor.
struct NoBoundExecutorTag {
    template <typename F>
    void execute(F&&) const noexcept {}
    friend bool operator==(const NoBoundExecutorTag&, const NoBoundExecutorTag&) noexcept { return true; }
    friend bool operator!=(const NoBoundExecutorTag&, const NoBoundExecutorTag&) noexcept { return false; }
};

template <typename T, typename = void>
struct has_get_executor_member : std::false_type {};
template <typename T>
struct has_get_executor_member<T, std::void_t<decltype(std::declval<const T&>().get_executor())>>
    : std::true_type {};

template <typename T, typename = void>
struct has_token_member : std::false_type {};
template <typename T>
struct has_token_member<T, std::void_t<decltype(std::declval<const T&>().token_)>>
    : std::true_type {};

template <typename T, typename = void>
struct has_get_member : std::false_type {};
template <typename T>
struct has_get_member<T, std::void_t<decltype(std::declval<const T&>().get())>>
    : std::true_type {};

template <typename Token>
inline std::pair<bool, slc_engine_t> extract_token_sluice_engine(const Token& tok) noexcept {
    using BoundEx = ::asio::associated_executor_t<Token, NoBoundExecutorTag>;
    if constexpr (!std::is_same<BoundEx, NoBoundExecutorTag>::value) {
        return {true, query_sluice_engine(::asio::get_associated_executor(tok, NoBoundExecutorTag{}))};
    } else if constexpr (has_get_executor_member<Token>::value) {
        return {true, query_sluice_engine(tok.get_executor())};
    } else if constexpr (has_token_member<Token>::value) {
        return extract_token_sluice_engine(tok.token_);
    } else if constexpr (has_get_member<Token>::value) {
        return extract_token_sluice_engine(tok.get());
    } else {
        return {false, nullptr};
    }
}

// Helper for delivering a direct error without entering L0 (e.g. bounded op_pool exhausted).
template <typename HandlerT, typename TrackedEx, typename HandlerAlloc, typename DispatchFn>
void post_direct_error(HandlerT&& handler, TrackedEx&& tracked_ex, TrackedOpGuard&& op_guard,
                       const HandlerAlloc& h_alloc, DispatchFn&& dispatch_fn) {
    struct DirectOp : OpControlBase<DirectOp, HandlerT, TrackedEx, HandlerAlloc> {
        using Base [[maybe_unused]] = OpControlBase<DirectOp, HandlerT, TrackedEx, HandlerAlloc>;
        DirectOp(typename Base::PayloadHandle pl, typename Base::PostExType pex, typename Base::CancSlot s)
            noexcept(std::is_nothrow_move_constructible_v<typename Base::PostExType>)
            : Base(std::move(pl), std::move(pex), std::move(s), OpControlAllocator{}) {}
    };
    auto post_ex = pre_resolve_post_ex(tracked_ex);
    auto slot = ::asio::get_associated_cancellation_slot(handler);
    auto pl = PayloadOwner<HandlerT, TrackedEx, HandlerAlloc>::create(
        std::forward<HandlerT>(handler), std::move(tracked_ex), std::move(op_guard), h_alloc);
    auto ref = create_control<DirectOp>(
        OpControlAllocator{}, std::move(pl), std::move(post_ex), std::move(slot));
    post_completion_immediate(std::move(ref), std::forward<DispatchFn>(dispatch_fn));
}

// ============================================================================
// SLUICE_1.0 legacy async_acquire & async_with_permit initiations
// ============================================================================

template <typename Handler, typename TrackedEx>
void run_acquire_1_0(Handler&& handler, TrackedEx tracked_ex, TrackedOpGuard op_guard,
                     slc_gate_t g, slc_group_t grp, uint32_t ord,
                     slc_lane_class_t c, int64_t bytes) {
    using HandlerT = typename std::decay<Handler>::type;
    using HandlerAlloc = ::asio::associated_allocator_t<HandlerT>;

    struct AsyncAcquireOp : OpControlBase<AsyncAcquireOp, HandlerT, TrackedEx, HandlerAlloc> {
        using Base [[maybe_unused]] = OpControlBase<AsyncAcquireOp, HandlerT, TrackedEx, HandlerAlloc>;
        slc_gate_t gate = nullptr;
        slc_err_t res_ec = SLC_OK;
        slc_lease_token_t res_tok = 0u;

        AsyncAcquireOp(typename Base::PayloadHandle pl, typename Base::PostExType pex,
                       typename Base::CancSlot s, slc_gate_t gt)
            noexcept(std::is_nothrow_move_constructible_v<typename Base::PostExType>)
            : Base(std::move(pl), std::move(pex), std::move(s), OpControlAllocator{}), gate(gt) {}

        auto make_handoff_dispatch() noexcept {
            const slc_err_t ec = res_ec;
            const slc_lease_token_t tok = res_tok;
            res_tok = 0u;
            LeaseGuard lease((ec == SLC_OK && tok != 0u) ? gate : nullptr,
                             (ec == SLC_OK) ? tok : 0u);
            return [ec, lease = std::move(lease)](HandlerT&& h) mutable {
                std::move(h)(ec, std::move(lease));
            };
        }

        void discard_handoff_result() noexcept {
            if (res_ec == SLC_OK && res_tok != 0u && gate != nullptr) {
                (void)slc_gate_release(gate, res_tok);
                res_tok = 0u;
            }
        }

        void deliver_from_handoff() noexcept {
            post_completion_from_handoff(this);
        }
    };

    auto post_ex = pre_resolve_post_ex(tracked_ex);
    auto slot = ::asio::get_associated_cancellation_slot(handler);
    auto h_alloc = ::asio::get_associated_allocator(handler);
    auto pl = PayloadOwner<HandlerT, TrackedEx, HandlerAlloc>::create(
        std::forward<Handler>(handler), std::move(tracked_ex), std::move(op_guard), h_alloc);
    auto init_ref = create_control<AsyncAcquireOp>(
        OpControlAllocator{}, std::move(pl), std::move(post_ex), std::move(slot), g);
    AsyncAcquireOp* op_box = init_ref.ptr;
    arm_cancel_slot(op_box);

    auto on_done = [](void* ctx, slc_err_t ec, slc_lease_token_t tok) noexcept {
#if defined(SLUICE_ENABLE_TEST_HOOKS)
        ScopedTestL0DoneCb l0_scope{};
#endif
        auto* op = static_cast<AsyncAcquireOp*>(ctx);
        op->res_ec = ec;
        op->res_tok = tok;
        complete_from_l0(op);
    };

    slc_lease_token_t lease_if_ok = 0;
    slc_op_t op_handle = nullptr;
    slc_err_t rc = slc_gate_acquire_async(g, grp, ord, c, bytes,
                                          &op_box->storage, on_done, op_box,
                                          &lease_if_ok, &op_handle);
    LeaseGuard fast_lease(
        (rc == SLC_OK && lease_if_ok != 0) ? g : nullptr,
        (rc == SLC_OK) ? lease_if_ok : 0);
    finish_async_init(op_box, init_ref, rc, op_handle,
                      [rc, lease = std::move(fast_lease)](HandlerT&& h) mutable {
                          std::move(h)(rc, std::move(lease));
                      });
}

struct AcquireInitiation {
    using executor_type = ::asio::system_executor;

    executor_type get_executor() const noexcept {
        return ::asio::system_executor{};
    }

    template <typename Handler>
    void operator()(Handler&& handler, slc_gate_t g, slc_group_t grp, uint32_t ord,
                    slc_lane_class_t c, int64_t bytes) const {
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
#if defined(SLUICE_ENABLE_TEST_HOOKS)
        if (target_eng != nullptr) {
            if (auto hook = test_before_clone_hook().load(std::memory_order_acquire)) {
                hook();
            }
        }
#endif
        bool cloned = false;
        auto tracked_ex = make_tracked_ex(std::move(assoc_ex), target_eng, &cloned);
        if (!verify_tracked_sluice_work(tracked_ex, target_eng, cloned)) {
            op_guard.reset();
            throw ::asio::system_error(
                ::sluice::asio::make_error_code(SLC_ERR_ENGINE_CLOSING),
                "sluice::asio target engine rejected tracked work clone");
        }
        run_acquire_1_0(std::forward<Handler>(handler), std::move(tracked_ex),
                        std::move(op_guard), g, grp, ord, c, bytes);
    }
};

// Move-only one-shot initiation for 1.0 awaitable_acquire_coro (0 make_shared, conditional noexcept).
struct OneShotAcquireInitiation {
    using executor_type = ::asio::system_executor;

    TrackedOpGuard pre_guard;

    explicit OneShotAcquireInitiation(TrackedOpGuard g) noexcept : pre_guard(std::move(g)) {}
    OneShotAcquireInitiation(const OneShotAcquireInitiation&) = delete;
    OneShotAcquireInitiation& operator=(const OneShotAcquireInitiation&) = delete;
    OneShotAcquireInitiation(OneShotAcquireInitiation&&) = default;
    OneShotAcquireInitiation& operator=(OneShotAcquireInitiation&&) = default;

    executor_type get_executor() const noexcept {
        return ::asio::system_executor{};
    }

    template <typename Handler>
    void operator()(Handler&& handler, slc_gate_t g, slc_group_t grp, uint32_t ord,
                    slc_lane_class_t c, int64_t bytes) && {
        auto assoc_ex = ::asio::get_associated_executor(handler, ::asio::system_executor{});
        slc_engine_t target_eng = query_sluice_engine(assoc_ex);
        TrackedOpGuard op_guard = std::move(pre_guard);
        if (op_guard.engine == nullptr && target_eng != nullptr) {
            const slc_err_t track_rc = slc_engine_track_op_begin(target_eng);
            if (track_rc != SLC_OK) {
                throw ::asio::system_error(
                    ::sluice::asio::make_error_code(track_rc),
                    "sluice::asio target engine rejected initiation");
            }
            op_guard = TrackedOpGuard(target_eng);
        }
#if defined(SLUICE_ENABLE_TEST_HOOKS)
        if (target_eng != nullptr) {
            if (auto hook = test_before_clone_hook().load(std::memory_order_acquire)) {
                hook();
            }
        }
#endif
        bool cloned = false;
        auto tracked_ex = make_tracked_ex(std::move(assoc_ex), target_eng, &cloned);
        if (!verify_tracked_sluice_work(tracked_ex, target_eng, cloned)) {
            op_guard.reset();
            throw ::asio::system_error(
                ::sluice::asio::make_error_code(SLC_ERR_ENGINE_CLOSING),
                "sluice::asio target engine rejected tracked work clone");
        }
        run_acquire_1_0(std::forward<Handler>(handler), std::move(tracked_ex),
                        std::move(op_guard), g, grp, ord, c, bytes);
    }
};

template <typename DecayFn, typename Handler, typename TrackedEx>
void run_lane_1_0(Handler&& handler, TrackedEx tracked_ex, TrackedOpGuard op_guard,
                  slc_lane_t l, slc_group_t grp, uint32_t ord,
                  slc_lane_class_t c, DecayFn fn) {
    using HandlerT = typename std::decay<Handler>::type;
    using HandlerAlloc = ::asio::associated_allocator_t<HandlerT>;

    struct AsyncLaneOp : OpControlBase<AsyncLaneOp, HandlerT, TrackedEx, HandlerAlloc> {
        using Base [[maybe_unused]] = OpControlBase<AsyncLaneOp, HandlerT, TrackedEx, HandlerAlloc>;
        std::optional<DecayFn> leaf;
        slc_err_t res_op_ec = SLC_OK;
        slc_err_t res_leaf_rc = SLC_OK;

        AsyncLaneOp(typename Base::PayloadHandle pl, typename Base::PostExType pex,
                    typename Base::CancSlot s, DecayFn&& lf)
            : Base(std::move(pl), std::move(pex), std::move(s), OpControlAllocator{}),
              leaf(std::in_place, std::move(lf)) {}

        void reset_leaf() noexcept {
            leaf.reset();
        }

        auto make_handoff_dispatch() noexcept {
            const slc_err_t op_ec = res_op_ec;
            const slc_err_t leaf_rc = res_leaf_rc;
            return [op_ec, leaf_rc](HandlerT&& h) mutable {
                std::move(h)(op_ec, leaf_rc);
            };
        }

        void deliver_from_handoff() noexcept {
            post_completion_from_handoff(this);
        }
    };

    auto post_ex = pre_resolve_post_ex(tracked_ex);
    auto slot = ::asio::get_associated_cancellation_slot(handler);
    auto h_alloc = ::asio::get_associated_allocator(handler);
    auto pl = PayloadOwner<HandlerT, TrackedEx, HandlerAlloc>::create(
        std::forward<Handler>(handler), std::move(tracked_ex), std::move(op_guard), h_alloc);
    auto init_ref = create_control<AsyncLaneOp>(
        OpControlAllocator{}, std::move(pl), std::move(post_ex), std::move(slot), std::move(fn));
    AsyncLaneOp* op_box = init_ref.ptr;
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

    // P1-B02: NEVER call leaf.reset() or user allocator inside L0 done_cb; defer to completion handler.
    auto on_done = [](void* ctx, slc_err_t op_ec, slc_err_t leaf_rc) noexcept {
#if defined(SLUICE_ENABLE_TEST_HOOKS)
        ScopedTestL0DoneCb l0_scope{};
#endif
        auto* op = static_cast<AsyncLaneOp*>(ctx);
        op->res_op_ec = op_ec;
        op->res_leaf_rc = leaf_rc;
        complete_from_l0(op);
    };

    slc_err_t leaf_rc_if_ok = SLC_OK;
    slc_op_t op_handle = nullptr;
    slc_err_t rc = slc_lane_run_async(l, grp, ord, c, &op_box->storage,
                                      leaf_trampoline, op_box, on_done, op_box,
                                      &leaf_rc_if_ok, &op_handle);
    const slc_err_t fast_leaf_rc = (rc == SLC_OK) ? leaf_rc_if_ok : SLC_OK;
    finish_async_init(op_box, init_ref, rc, op_handle,
                      [rc, fast_leaf_rc](HandlerT&& h) mutable {
                          std::move(h)(rc, fast_leaf_rc);
                      });
}

template <typename DecayFn>
struct LaneInitiation {
    using executor_type = ::asio::system_executor;

    executor_type get_executor() const noexcept {
        return ::asio::system_executor{};
    }

    template <typename Handler>
    void operator()(Handler&& handler, slc_lane_t l, slc_group_t grp, uint32_t ord,
                    slc_lane_class_t c, DecayFn fn) const {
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
#if defined(SLUICE_ENABLE_TEST_HOOKS)
        if (target_eng != nullptr) {
            if (auto hook = test_before_clone_hook().load(std::memory_order_acquire)) {
                hook();
            }
        }
#endif
        bool cloned = false;
        auto tracked_ex = make_tracked_ex(std::move(assoc_ex), target_eng, &cloned);
        if (!verify_tracked_sluice_work(tracked_ex, target_eng, cloned)) {
            op_guard.reset();
            throw ::asio::system_error(
                ::sluice::asio::make_error_code(SLC_ERR_ENGINE_CLOSING),
                "sluice::asio target engine rejected tracked work clone");
        }
        run_lane_1_0<DecayFn>(std::forward<Handler>(handler), std::move(tracked_ex),
                              std::move(op_guard), l, grp, ord, c, std::move(fn));
    }
};

template <typename DecayFn>
struct OneShotLaneInitiation {
    using executor_type = ::asio::system_executor;

    TrackedOpGuard pre_guard;

    explicit OneShotLaneInitiation(TrackedOpGuard g) noexcept : pre_guard(std::move(g)) {}
    OneShotLaneInitiation(const OneShotLaneInitiation&) = delete;
    OneShotLaneInitiation& operator=(const OneShotLaneInitiation&) = delete;
    OneShotLaneInitiation(OneShotLaneInitiation&&) = default;
    OneShotLaneInitiation& operator=(OneShotLaneInitiation&&) = default;

    executor_type get_executor() const noexcept {
        return ::asio::system_executor{};
    }

    template <typename Handler>
    void operator()(Handler&& handler, slc_lane_t l, slc_group_t grp, uint32_t ord,
                    slc_lane_class_t c, DecayFn fn) && {
        auto assoc_ex = ::asio::get_associated_executor(handler, ::asio::system_executor{});
        slc_engine_t target_eng = query_sluice_engine(assoc_ex);
        TrackedOpGuard op_guard = std::move(pre_guard);
        if (op_guard.engine == nullptr && target_eng != nullptr) {
            const slc_err_t track_rc = slc_engine_track_op_begin(target_eng);
            if (track_rc != SLC_OK) {
                throw ::asio::system_error(
                    ::sluice::asio::make_error_code(track_rc),
                    "sluice::asio target engine rejected initiation");
            }
            op_guard = TrackedOpGuard(target_eng);
        }
#if defined(SLUICE_ENABLE_TEST_HOOKS)
        if (target_eng != nullptr) {
            if (auto hook = test_before_clone_hook().load(std::memory_order_acquire)) {
                hook();
            }
        }
#endif
        bool cloned = false;
        auto tracked_ex = make_tracked_ex(std::move(assoc_ex), target_eng, &cloned);
        if (!verify_tracked_sluice_work(tracked_ex, target_eng, cloned)) {
            op_guard.reset();
            throw ::asio::system_error(
                ::sluice::asio::make_error_code(SLC_ERR_ENGINE_CLOSING),
                "sluice::asio target engine rejected tracked work clone");
        }
        run_lane_1_0<DecayFn>(std::forward<Handler>(handler), std::move(tracked_ex),
                              std::move(op_guard), l, grp, ord, c, std::move(fn));
    }
};

#if defined(ASIO_HAS_CO_AWAIT)
template <typename T>
struct is_asio_awaitable : std::false_type {};

template <typename T, typename Ex>
struct is_asio_awaitable<::asio::awaitable<T, Ex>> : std::true_type {};

template <typename T>
struct awaitable_traits;

template <typename T, typename Ex>
struct awaitable_traits<::asio::awaitable<T, Ex>> {
    using value_type = T;
    using executor_type = Ex;
};

template <typename T, typename ExpectedSig, typename = void>
struct is_deferred_with_sig : std::false_type {};

template <typename T, typename ExpectedSig>
struct is_deferred_with_sig<
    T, ExpectedSig,
    typename std::enable_if<::asio::is_deferred<T>::value>::type>
    : std::is_same<::asio::completion_signature_of_t<T>, ExpectedSig> {};

#if SLUICE_ASIO_HAS_LEGACY_DEFERRED_ADAPTER
template <typename T>
struct is_awaitable_handler : std::false_type {};

template <typename Sig, typename Ex, typename Enable>
struct is_awaitable_handler<::asio::detail::awaitable_async_op_handler<Sig, Ex, Enable>>
    : std::true_type {};

template <typename Handler3>
struct DeferredExceptAdapter {
    std::shared_ptr<std::optional<Handler3>> shared_h;

    using executor_type = ::asio::associated_executor_t<Handler3, ::asio::system_executor>;
    using allocator_type = ::asio::associated_allocator_t<Handler3>;
    using cancellation_slot_type = ::asio::associated_cancellation_slot_t<Handler3>;

    executor_type get_executor() const noexcept {
        return ::asio::get_associated_executor(**shared_h, ::asio::system_executor{});
    }

    allocator_type get_allocator() const noexcept {
        return ::asio::get_associated_allocator(**shared_h);
    }

    cancellation_slot_type get_cancellation_slot() const noexcept {
        return ::asio::get_associated_cancellation_slot(**shared_h);
    }

    template <typename... Args>
    void operator()(Args&&... args) {
        struct ResetGuard {
            std::shared_ptr<std::optional<Handler3>> ptr;
            ~ResetGuard() noexcept {
                if (ptr) {
                    ptr->reset();
                }
            }
        } guard{std::move(shared_h)};
        std::move(**guard.ptr)(std::exception_ptr{}, std::forward<Args>(args)...);
    }
};

template <typename InnerDeferred, typename Arg0, typename Arg1>
class DeferredSluiceOp {
public:
    explicit DeferredSluiceOp(InnerDeferred inner)
        : inner_(std::move(inner)) {}

    ::asio::detail::async_operation_probe_result
    operator()(::asio::detail::async_operation_probe) const noexcept {
        return {};
    }

    ::asio::detail::completion_signature_probe_result<void(std::exception_ptr, Arg0, Arg1)>
    operator()(::asio::detail::completion_signature_probe) const noexcept {
        return {};
    }

    template <typename CompletionToken,
              typename TokT = typename std::decay<CompletionToken>::type,
              typename = typename std::enable_if<
                  !std::is_same<TokT, ::asio::detail::async_operation_probe>::value &&
                  !std::is_same<TokT, ::asio::detail::completion_signature_probe>::value &&
                  !::asio::is_deferred<TokT>::value &&
                  std::is_invocable<TokT&&, std::exception_ptr, Arg0, Arg1>::value>::type>
    void operator()(CompletionToken&& tok) && {
        invoke_with_except_adapter(
            [this](auto adapter) {
                std::move(inner_)(std::move(adapter));
            },
            std::forward<CompletionToken>(tok));
    }

    template <typename CompletionToken,
              typename TokT = typename std::decay<CompletionToken>::type,
              typename = typename std::enable_if<
                  !std::is_same<TokT, ::asio::detail::async_operation_probe>::value &&
                  !std::is_same<TokT, ::asio::detail::completion_signature_probe>::value &&
                  (::asio::is_deferred<TokT>::value ||
                   !std::is_invocable<TokT&&, std::exception_ptr, Arg0, Arg1>::value)>::type>
    auto operator()(CompletionToken&& tok) &&
        -> decltype(std::declval<InnerDeferred&&>()(std::forward<CompletionToken>(tok))) {
        return std::move(inner_)(std::forward<CompletionToken>(tok));
    }

    template <typename CompletionToken,
              typename Dummy = InnerDeferred,
              typename TokT = typename std::decay<CompletionToken>::type,
              typename = typename std::enable_if<
                  std::is_copy_constructible<Dummy>::value &&
                  !std::is_same<TokT, ::asio::detail::async_operation_probe>::value &&
                  !std::is_same<TokT, ::asio::detail::completion_signature_probe>::value &&
                  !::asio::is_deferred<TokT>::value &&
                  std::is_invocable<TokT&&, std::exception_ptr, Arg0, Arg1>::value>::type>
    void operator()(CompletionToken&& tok) const & {
        invoke_with_except_adapter(
            [this](auto adapter) {
                inner_(std::move(adapter));
            },
            std::forward<CompletionToken>(tok));
    }

    template <typename CompletionToken,
              typename Dummy = InnerDeferred,
              typename TokT = typename std::decay<CompletionToken>::type,
              typename = typename std::enable_if<
                  std::is_copy_constructible<Dummy>::value &&
                  !std::is_same<TokT, ::asio::detail::async_operation_probe>::value &&
                  !std::is_same<TokT, ::asio::detail::completion_signature_probe>::value &&
                  (::asio::is_deferred<TokT>::value ||
                   !std::is_invocable<TokT&&, std::exception_ptr, Arg0, Arg1>::value)>::type>
    auto operator()(CompletionToken&& tok) const &
        -> decltype(std::declval<const Dummy&>()(std::forward<CompletionToken>(tok))) {
        return inner_(std::forward<CompletionToken>(tok));
    }

private:
    template <typename CallInnerFn, typename CompletionToken>
    static void invoke_with_except_adapter(CallInnerFn&& call_inner,
                                           CompletionToken&& tok) {
        using TokT = typename std::decay<CompletionToken>::type;
        if constexpr (is_awaitable_handler<TokT>::value) {
            // P1-M05: allocate adapter shell inside try BEFORE moving tok so bad_alloc
            // is routed through the awaitable handler's exception_ptr channel.
            std::shared_ptr<std::optional<TokT>> shared_h;
            try {
                shared_h = std::make_shared<std::optional<TokT>>();
            } catch (...) {
                std::forward<CompletionToken>(tok)(std::current_exception(), Arg0{}, Arg1{});
                return;
            }
            shared_h->emplace(std::forward<CompletionToken>(tok));
            try {
                std::forward<CallInnerFn>(call_inner)(
                    DeferredExceptAdapter<TokT>{shared_h});
            } catch (...) {
                if (*shared_h) {
                    struct ResetGuard {
                        std::shared_ptr<std::optional<TokT>> ptr;
                        ~ResetGuard() noexcept {
                            if (ptr) {
                                ptr->reset();
                            }
                        }
                    } guard{std::move(shared_h)};
                    std::move(**guard.ptr)(std::current_exception(), Arg0{}, Arg1{});
                }
            }
        } else {
            auto shared_h = std::make_shared<std::optional<TokT>>();
            shared_h->emplace(std::forward<CompletionToken>(tok));
            std::forward<CallInnerFn>(call_inner)(
                DeferredExceptAdapter<TokT>{shared_h});
        }
    }

    InnerDeferred inner_;
};
#endif // SLUICE_ASIO_HAS_LEGACY_DEFERRED_ADAPTER

// GCC 12.2 P0 fix: construct awaitable in a non-coroutine IIFE BEFORE co_await so no
// non-trivially-destructible temporary (e.g. OneShot*Initiation) lives across a co_await full-expression.
template <typename InitRet, typename Token>
InitRet awaitable_acquire_coro(slc_gate_t g, slc_group_t grp, uint32_t ord,
                               slc_lane_class_t c, int64_t bytes, Token tok) {
    auto [has_bound, target_eng] = extract_token_sluice_engine(tok);
    if (!has_bound) {
        auto cur_ex = co_await ::asio::this_coro::executor;
        target_eng = query_sluice_engine(cur_ex);
    }
    TrackedOpGuard pre_guard;
    if (target_eng != nullptr) {
        const slc_err_t track_rc = slc_engine_track_op_begin(target_eng);
        if (track_rc != SLC_OK) {
            throw ::asio::system_error(
                ::sluice::asio::make_error_code(track_rc),
                "sluice::asio target engine rejected initiation");
        }
        pre_guard = TrackedOpGuard(target_eng);
    }
    auto aw = [&]() {
        return ::asio::async_initiate<Token, void(slc_err_t, LeaseGuard)>(
            OneShotAcquireInitiation{std::move(pre_guard)}, tok, g, grp, ord, c, bytes);
    }();
    if constexpr (std::is_void<typename awaitable_traits<InitRet>::value_type>::value) {
        co_await std::move(aw);
        co_return;
    } else {
        auto res = co_await std::move(aw);
        co_return std::move(res);
    }
}

template <typename InitRet, typename DecayFn, typename Token>
InitRet awaitable_lane_coro(slc_lane_t l, slc_group_t grp, uint32_t ord,
                            slc_lane_class_t c, DecayFn fn, Token tok) {
    auto [has_bound, target_eng] = extract_token_sluice_engine(tok);
    if (!has_bound) {
        auto cur_ex = co_await ::asio::this_coro::executor;
        target_eng = query_sluice_engine(cur_ex);
    }
    TrackedOpGuard pre_guard;
    if (target_eng != nullptr) {
        const slc_err_t track_rc = slc_engine_track_op_begin(target_eng);
        if (track_rc != SLC_OK) {
            throw ::asio::system_error(
                ::sluice::asio::make_error_code(track_rc),
                "sluice::asio target engine rejected initiation");
        }
        pre_guard = TrackedOpGuard(target_eng);
    }
    auto aw = [&]() {
        return ::asio::async_initiate<Token, void(slc_err_t, slc_err_t)>(
            OneShotLaneInitiation<DecayFn>{std::move(pre_guard)}, tok, l, grp, ord, c, std::move(fn));
    }();
    if constexpr (std::is_void<typename awaitable_traits<InitRet>::value_type>::value) {
        co_await std::move(aw);
        co_return;
    } else {
        auto res = co_await std::move(aw);
        co_return std::move(res);
    }
}
#endif // ASIO_HAS_CO_AWAIT

} // namespace detail

/*
 * Legacy SLUICE_1.0 async initiation hooks (100% source & binary compatible).
 */
template <typename CompletionToken>
auto async_acquire(ByteGate& gate, TaskGroup* grp_or_null, uint32_t ordinal,
                   slc_lane_class_t cls, int64_t est_bytes, CompletionToken&& token) {
    slc_group_t grp_h = grp_or_null != nullptr ? grp_or_null->native_handle() : nullptr;
#if defined(ASIO_HAS_CO_AWAIT)
    using TokenT = typename std::decay<CompletionToken>::type;
    using InitRet = decltype(::asio::async_initiate<CompletionToken, void(slc_err_t, LeaseGuard)>(
        std::declval<detail::AcquireInitiation>(), token,
        gate.native_handle(), grp_h, ordinal, cls, est_bytes));
    if constexpr (detail::is_asio_awaitable<InitRet>::value) {
        return detail::awaitable_acquire_coro<InitRet, TokenT>(
            gate.native_handle(), grp_h, ordinal, cls, est_bytes,
            std::forward<CompletionToken>(token));
#if SLUICE_ASIO_HAS_LEGACY_DEFERRED_ADAPTER
    } else if constexpr (detail::is_deferred_with_sig<InitRet, void(slc_err_t, LeaseGuard)>::value) {
        auto inner = ::asio::async_initiate<CompletionToken, void(slc_err_t, LeaseGuard)>(
            detail::AcquireInitiation{},
            token,
            gate.native_handle(), grp_h, ordinal, cls, est_bytes);
        return detail::DeferredSluiceOp<decltype(inner), slc_err_t, LeaseGuard>(
            std::move(inner));
#endif
    } else {
        return ::asio::async_initiate<CompletionToken, void(slc_err_t, LeaseGuard)>(
            detail::AcquireInitiation{},
            token,
            gate.native_handle(), grp_h, ordinal, cls, est_bytes);
    }
#else
    return ::asio::async_initiate<CompletionToken, void(slc_err_t, LeaseGuard)>(
        detail::AcquireInitiation{},
        token,
        gate.native_handle(), grp_h, ordinal, cls, est_bytes);
#endif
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
    slc_group_t grp_h = grp_or_null != nullptr ? grp_or_null->native_handle() : nullptr;
#if defined(ASIO_HAS_CO_AWAIT)
    using TokenT = typename std::decay<CompletionToken>::type;
    using InitRet = decltype(::asio::async_initiate<CompletionToken, void(slc_err_t, slc_err_t)>(
        std::declval<detail::LaneInitiation<DecayFn>>(), token,
        lane.native_handle(), grp_h, ordinal, cls, std::forward<SyncLeafFn>(leaf_fn)));
    if constexpr (detail::is_asio_awaitable<InitRet>::value) {
        return detail::awaitable_lane_coro<InitRet, DecayFn, TokenT>(
            lane.native_handle(), grp_h, ordinal, cls,
            std::forward<SyncLeafFn>(leaf_fn), std::forward<CompletionToken>(token));
#if SLUICE_ASIO_HAS_LEGACY_DEFERRED_ADAPTER
    } else if constexpr (detail::is_deferred_with_sig<InitRet, void(slc_err_t, slc_err_t)>::value) {
        auto inner = ::asio::async_initiate<CompletionToken, void(slc_err_t, slc_err_t)>(
            detail::LaneInitiation<DecayFn>{},
            token,
            lane.native_handle(), grp_h, ordinal, cls, std::forward<SyncLeafFn>(leaf_fn));
        return detail::DeferredSluiceOp<decltype(inner), slc_err_t, slc_err_t>(
            std::move(inner));
#endif
    } else {
        return ::asio::async_initiate<CompletionToken, void(slc_err_t, slc_err_t)>(
            detail::LaneInitiation<DecayFn>{},
            token,
            lane.native_handle(), grp_h, ordinal, cls, std::forward<SyncLeafFn>(leaf_fn));
    }
#else
    return ::asio::async_initiate<CompletionToken, void(slc_err_t, slc_err_t)>(
        detail::LaneInitiation<DecayFn>{},
        token,
        lane.native_handle(), grp_h, ordinal, cls, std::forward<SyncLeafFn>(leaf_fn));
#endif
}

// ============================================================================
// SLUICE_1.3 / 1.4 coroutine preflight & rejection delivery helpers (0 ::asio::detail::)
// ============================================================================

namespace detail {

#if defined(ASIO_HAS_CO_AWAIT)
template <typename T>
struct is_as_tuple_token : std::false_type {};
template <typename Inner>
struct is_as_tuple_token<::asio::as_tuple_t<Inner>> : std::true_type {};

template <typename T>
struct is_redirect_error_token : std::false_type {};
template <typename Inner>
struct is_redirect_error_token<::asio::redirect_error_t<Inner>> : std::true_type {};

template <typename Token, typename = void>
struct token_rejection_traits {
    static constexpr bool is_as_tuple = false;
    static constexpr bool is_redirect_error = false;
    static void set_ec(Token&, const std::error_code&) noexcept {}
};

template <typename Inner>
struct token_rejection_traits<::asio::as_tuple_t<Inner>> {
    static constexpr bool is_as_tuple = true;
    static constexpr bool is_redirect_error = false;
    static void set_ec(::asio::as_tuple_t<Inner>&, const std::error_code&) noexcept {}
};

template <typename Inner>
struct token_rejection_traits<::asio::redirect_error_t<Inner>> {
    static constexpr bool is_as_tuple = false;
    static constexpr bool is_redirect_error = true;
    static void set_ec(::asio::redirect_error_t<Inner>& t, const std::error_code& ec) noexcept {
        t.ec_ = ec;
    }
};

template <typename Inner, typename Ex>
struct token_rejection_traits<::asio::executor_binder<Inner, Ex>> {
    static constexpr bool is_as_tuple = token_rejection_traits<Inner>::is_as_tuple;
    static constexpr bool is_redirect_error = token_rejection_traits<Inner>::is_redirect_error;
    static void set_ec(::asio::executor_binder<Inner, Ex>& t, const std::error_code& ec) noexcept {
        token_rejection_traits<Inner>::set_ec(t.get(), ec);
    }
};

// Integ-M-02 + Integ-R3-B03: Construct coroutine preflight rejections from the raw completion
// signature via ::asio::async_initiate so ALL Asio token adapters (as_tuple, redirect_error,
// append, prepend, consign, cancel_after, etc.) apply their authentic result transformation,
// AND ALWAYS dispatch asynchronously onto the handler's associated executor (when valid) or
// the healthy fallback executor (never synchronously on the initiation stack!).
template <typename Signature, typename FallbackEx>
struct ImmediateRejectionInitiation;

template <typename FallbackEx, typename... ExtraArgs>
struct ImmediateRejectionInitiation<void(std::error_code, ExtraArgs...), FallbackEx> {
    std::error_code ec;
    FallbackEx fallback_ex;
    bool use_bound_ex = true;

    template <typename Handler>
    void operator()(Handler&& handler) const {
        using HandlerT = std::decay_t<Handler>;
        auto alloc = to_asio_post_alloc(::asio::get_associated_allocator(handler));
        struct RejClosure {
            using allocator_type = decltype(alloc);
            std::error_code ec;
            HandlerT h;
            allocator_type a;
            allocator_type get_allocator() const noexcept { return a; }
            void operator()() {
                std::move(h)(ec, ExtraArgs{}...);
            }
        };
        if (use_bound_ex) {
            using BoundEx = ::asio::associated_executor_t<HandlerT, NoBoundExecutorTag>;
            if constexpr (!std::is_same_v<BoundEx, NoBoundExecutorTag> &&
                          is_non_inline_postable_executor_v<BoundEx, RejClosure>) {
                auto bound_ex = ::asio::get_associated_executor(handler, NoBoundExecutorTag{});
                bool bound_valid = true;
                if constexpr (std::is_constructible_v<bool, const BoundEx&>) {
                    bound_valid = static_cast<bool>(bound_ex);
                }
                if (bound_valid) {
                    const ClassifiedDomain dom = classify_executor_domain(bound_ex, nullptr, false);
                    bound_valid = (dom.rc == SLC_OK);
                }
                if (bound_valid) {
                    ::sluice::asio::detail::post_or_execute(
                        std::move(bound_ex),
                        RejClosure{ec, std::forward<Handler>(handler), std::move(alloc)});
                    return;
                }
            }
        }
        ::sluice::asio::detail::post_or_execute(
            fallback_ex,
            RejClosure{ec, std::forward<Handler>(handler), std::move(alloc)});
    }
};

template <typename InitRet, typename Signature, typename Token, typename FallbackEx>
InitRet make_coro_rejection_result(Token& tok, slc_err_t rc,
                                   FallbackEx fallback_ex,
                                   bool use_bound_ex = true) {
    const std::error_code ec = ::sluice::asio::make_error_code(rc);
    return ::asio::async_initiate<Token, Signature>(
        ImmediateRejectionInitiation<Signature, std::decay_t<FallbackEx>>{
            ec, std::move(fallback_ex), use_bound_ex},
        tok);
}

// Generic coroutine preflight driver for all SLUICE_1.3/1.4 async operations.
// - Resolves final executor (bound executor on token, or current coroutine executor).
// - Runs 3-state executor classification & nothrow-movable VerifiedEx gate BEFORE track_op_begin.
// - Performs track_op_begin + make_tracked_ex + verify_tracked_sluice_work BEFORE suspending.
// - Constructs awaitable in a non-coroutine IIFE BEFORE co_await (GCC 12.2 P0 fix).
template <typename InitRet, typename Signature, typename MakeOneShotFn, typename Token, typename FallbackEx>
InitRet awaitable_ex_coro(slc_err_t precheck_rc,
                          slc_engine_t explicit_engine,
                          bool assume_external,
                          FallbackEx fallback_ex,
                          MakeOneShotFn make_one_shot,
                          Token tok) {
    using RetVal = typename awaitable_traits<InitRet>::value_type;

    if (precheck_rc != SLC_OK) {
        auto cur_ex = co_await ::asio::this_coro::executor;
        auto rej_aw = make_coro_rejection_result<InitRet, Signature>(
            tok, precheck_rc, std::move(cur_ex), /*use_bound_ex=*/true);
        if constexpr (std::is_void_v<RetVal>) {
            co_await std::move(rej_aw);
            co_return;
        } else {
            auto r = co_await std::move(rej_aw);
            co_return std::move(r);
        }
    }

    auto reject_invalid_ex = [&](slc_err_t rc, auto safe_ex) -> InitRet {
        return make_coro_rejection_result<InitRet, Signature>(
            tok, rc, std::move(safe_ex), /*use_bound_ex=*/false);
    };

    using BoundEx = ::asio::associated_executor_t<Token, NoBoundExecutorTag>;
    auto run_with_ex = [&](auto final_ex, auto safe_rej_ex) -> InitRet {
        using FinalEx = std::decay_t<decltype(final_ex)>;
        const ClassifiedDomain dom =
            classify_executor_domain(final_ex, explicit_engine, assume_external);
        if (dom.rc != SLC_OK) {
            auto rej_aw = reject_invalid_ex(dom.rc, std::move(safe_rej_ex));
            if constexpr (std::is_void_v<RetVal>) {
                co_await std::move(rej_aw);
                co_return;
            } else {
                auto r = co_await std::move(rej_aw);
                co_return std::move(r);
            }
        }

        if (dom.is_sluice) {
            using VerifiedEx = std::decay_t<decltype(make_tracked_ex(
                std::move(final_ex), std::declval<slc_engine_t>(), std::declval<bool*>()))>;
            if constexpr (!std::is_nothrow_move_constructible_v<FinalEx> ||
                          !std::is_nothrow_move_constructible_v<VerifiedEx>) {
                auto rej_aw = reject_invalid_ex(SLC_ERR_INVALID_ARG, std::move(safe_rej_ex));
                if constexpr (std::is_void_v<RetVal>) {
                    co_await std::move(rej_aw);
                    co_return;
                } else {
                    auto r = co_await std::move(rej_aw);
                    co_return std::move(r);
                }
            } else {
                const slc_err_t trc = slc_engine_track_op_begin(dom.engine);
                if (trc != SLC_OK) {
                    auto rej_aw = reject_invalid_ex(trc, std::move(safe_rej_ex));
                    if constexpr (std::is_void_v<RetVal>) {
                        co_await std::move(rej_aw);
                        co_return;
                    } else {
                        auto r = co_await std::move(rej_aw);
                        co_return std::move(r);
                    }
                }
                TrackedOpGuard pre_guard(dom.engine);
#if defined(SLUICE_ENABLE_TEST_HOOKS)
                if (auto hook = test_before_clone_hook().load(std::memory_order_acquire)) {
                    hook();
                }
#endif
                bool cloned = false;
                VerifiedEx verified_tracked_ex =
                    make_tracked_ex(std::move(final_ex), dom.engine, &cloned);
                if (!verify_tracked_sluice_work(verified_tracked_ex, dom.engine, cloned)) {
                    pre_guard.reset();
                    auto rej_aw = reject_invalid_ex(SLC_ERR_ENGINE_CLOSING, std::move(safe_rej_ex));
                    if constexpr (std::is_void_v<RetVal>) {
                        co_await std::move(rej_aw);
                        co_return;
                    } else {
                        auto r = co_await std::move(rej_aw);
                        co_return std::move(r);
                    }
                }
                auto aw = [&]() {
                    return ::asio::async_initiate<Token, Signature>(
                        make_one_shot(std::move(pre_guard), std::move(verified_tracked_ex)), tok);
                }();
                if constexpr (std::is_void_v<RetVal>) {
                    co_await std::move(aw);
                    co_return;
                } else {
                    auto res = co_await std::move(aw);
                    co_return std::move(res);
                }
            }
        } else {
            using VerifiedEx = std::decay_t<decltype(::sluice::asio::detail::prefer_tracked_or_identity(std::move(final_ex)))>;
            if constexpr (!std::is_nothrow_move_constructible_v<FinalEx> ||
                          !std::is_nothrow_move_constructible_v<VerifiedEx>) {
                auto rej_aw = reject_invalid_ex(SLC_ERR_INVALID_ARG, std::move(safe_rej_ex));
                if constexpr (std::is_void_v<RetVal>) {
                    co_await std::move(rej_aw);
                    co_return;
                } else {
                    auto r = co_await std::move(rej_aw);
                    co_return std::move(r);
                }
            } else {
                TrackedOpGuard pre_guard{};
                VerifiedEx verified_tracked_ex = ::sluice::asio::detail::prefer_tracked_or_identity(std::move(final_ex));
                auto aw = [&]() {
                    return ::asio::async_initiate<Token, Signature>(
                        make_one_shot(std::move(pre_guard), std::move(verified_tracked_ex)), tok);
                }();
                if constexpr (std::is_void_v<RetVal>) {
                    co_await std::move(aw);
                    co_return;
                } else {
                    auto res = co_await std::move(aw);
                    co_return std::move(res);
                }
            }
        }
    };

    if constexpr (!std::is_same_v<BoundEx, NoBoundExecutorTag>) {
        auto bound_ex = ::asio::get_associated_executor(tok, NoBoundExecutorTag{});
        auto cur_ex = co_await ::asio::this_coro::executor;
        auto inner_aw = run_with_ex(std::move(bound_ex), std::move(cur_ex));
        if constexpr (std::is_void_v<RetVal>) {
            co_await std::move(inner_aw);
            co_return;
        } else {
            auto r = co_await std::move(inner_aw);
            co_return std::move(r);
        }
    } else if constexpr (!std::is_same_v<FallbackEx, NoBoundExecutorTag>) {
        auto cur_ex = co_await ::asio::this_coro::executor;
        auto inner_aw = run_with_ex(std::move(fallback_ex), std::move(cur_ex));
        if constexpr (std::is_void_v<RetVal>) {
            co_await std::move(inner_aw);
            co_return;
        } else {
            auto r = co_await std::move(inner_aw);
            co_return std::move(r);
        }
    } else {
        auto cur_ex = co_await ::asio::this_coro::executor;
        auto cur_ex_copy = cur_ex;
        auto inner_aw = run_with_ex(std::move(cur_ex), std::move(cur_ex_copy));
        if constexpr (std::is_void_v<RetVal>) {
            co_await std::move(inner_aw);
            co_return;
        } else {
            auto r = co_await std::move(inner_aw);
            co_return std::move(r);
        }
    }
}
#endif // ASIO_HAS_CO_AWAIT

// Type-erased CQ completion header shared by op_dispatch operations (strictly @SLUICE_1.3 clean:
// CqAsioBridge never mentions PermitGuard or @SLUICE_1.4 symbols).
struct CqOpHeader {
    void (*complete_fn)(CqOpHeader* self, const slc_cq_event_t& ev) noexcept = nullptr;
};

// Fixed 2-slot inline allocator pool for steady_timer arm/re-arm & Level-2 recovery tasks.
template <std::size_t NumSlots, std::size_t SlotBytes>
struct TimerSlotPool {
    struct alignas(std::max_align_t) Slot {
        unsigned char storage[SlotBytes];
        std::atomic<bool> in_use{false};
    };

    std::array<Slot, NumSlots> slots{};

    void* try_allocate(std::size_t preferred_slot, std::size_t bytes, std::size_t align) noexcept {
        if (bytes <= SlotBytes && align <= alignof(std::max_align_t)) {
            if (preferred_slot < NumSlots) {
                bool expected = false;
                if (slots[preferred_slot].in_use.compare_exchange_strong(
                        expected, true, std::memory_order_acq_rel)) {
                    return slots[preferred_slot].storage;
                }
            }
            for (std::size_t i = 0u; i < NumSlots; ++i) {
                bool expected = false;
                if (slots[i].in_use.compare_exchange_strong(
                        expected, true, std::memory_order_acq_rel)) {
                    return slots[i].storage;
                }
            }
        }
        return nullptr;
    }

    void* allocate(std::size_t preferred_slot, std::size_t bytes, std::size_t align) {
        if (void* p = try_allocate(preferred_slot, bytes, align)) {
            return p;
        }
        return ::operator new(bytes, std::align_val_t{align});
    }

    void deallocate(void* p, std::size_t /*bytes*/, std::size_t align) noexcept {
        for (std::size_t i = 0u; i < NumSlots; ++i) {
            if (p == static_cast<void*>(slots[i].storage)) {
                slots[i].in_use.store(false, std::memory_order_release);
                return;
            }
        }
        ::operator delete(p, std::align_val_t{align});
    }
};

template <typename T, std::size_t NumSlots = 2u, std::size_t SlotBytes = 512u>
class TimerSlotAlloc {
public:
    using value_type = T;

    template <typename U>
    struct rebind {
        using other = TimerSlotAlloc<U, NumSlots, SlotBytes>;
    };

    TimerSlotPool<NumSlots, SlotBytes>* pool = nullptr;
    std::size_t preferred_slot = 0u;

    TimerSlotAlloc() noexcept = default;
    TimerSlotAlloc(TimerSlotPool<NumSlots, SlotBytes>* p, std::size_t slot) noexcept
        : pool(p), preferred_slot(slot) {}

    template <typename U>
    TimerSlotAlloc(const TimerSlotAlloc<U, NumSlots, SlotBytes>& other) noexcept
        : pool(other.pool), preferred_slot(other.preferred_slot) {}

    T* allocate(std::size_t n) {
        if (pool == nullptr) {
            return static_cast<T*>(::operator new(n * sizeof(T), std::align_val_t{alignof(T)}));
        }
        return static_cast<T*>(pool->allocate(preferred_slot, n * sizeof(T), alignof(T)));
    }

    void deallocate(T* p, std::size_t n) noexcept {
        if (pool == nullptr) {
            ::operator delete(p, std::align_val_t{alignof(T)});
            return;
        }
        pool->deallocate(p, n * sizeof(T), alignof(T));
    }

    template <typename U>
    bool operator==(const TimerSlotAlloc<U, NumSlots, SlotBytes>& other) const noexcept {
        return pool == other.pool;
    }

    template <typename U>
    bool operator!=(const TimerSlotAlloc<U, NumSlots, SlotBytes>& other) const noexcept {
        return pool != other.pool;
    }
};

static constexpr std::size_t kMaxDispatchBatch = 256u;

struct StagedBatch {
    StagedBatch* next = nullptr;
    std::size_t  cursor = 0u;
    std::size_t  count = 0u;
    std::size_t  cap = 0u;
    uint32_t     drain_flags = 0u;
    std::array<slc_cq_event_t, kMaxDispatchBatch> events{};

    StagedBatch() noexcept {
#if defined(SLUICE_ENABLE_TEST_HOOKS)
        test_cq_bridge_live_staged_batches().fetch_add(1, std::memory_order_relaxed);
#endif
    }

    ~StagedBatch() noexcept {
#if defined(SLUICE_ENABLE_TEST_HOOKS)
        test_cq_bridge_live_staged_batches().fetch_sub(1, std::memory_order_relaxed);
#endif
    }

    StagedBatch(const StagedBatch&) = delete;
    StagedBatch& operator=(const StagedBatch&) = delete;
};

[[noreturn]] inline void fatal_bridge_dtor_error(const char* msg) noexcept {
    std::fprintf(stderr, "sluice::asio::basic_cq_asio_bridge fatal destructor error: %s\n", msg);
    std::fflush(stderr);
    std::abort();
}

template <typename BridgeEx>
struct CqBridgeAccess;

} // namespace detail

// ============================================================================
// basic_cq_asio_bridge<Executor> / CqAsioBridge (@SLUICE_1.3, 0 @SLUICE_1.4)
// ============================================================================

enum class CqBridgeMode : uint8_t {
    op_dispatch = 0u,
    batch_wait  = 1u,
};

using CqEventReclaimFn = void (*)(void* ctx, const slc_cq_event_t& ev) noexcept;
using CqWakeNotifierFn = void (*)(void* ctx) noexcept;

struct CqBridgeConfig {
    CqBridgeMode mode = CqBridgeMode::op_dispatch;
    std::chrono::milliseconds fallback_poll_interval{5};
    std::size_t dispatch_batch_size = 64u;
    CqEventReclaimFn undelivered_reclaim_fn = nullptr;
    void* undelivered_reclaim_ctx = nullptr;
    CqWakeNotifierFn external_wake_notifier = nullptr;
    void* external_wake_notifier_ctx = nullptr;
};
static_assert(std::is_aggregate_v<CqBridgeConfig>, "CqBridgeConfig must remain an aggregate");

namespace detail {
struct CqStatsAccess;
} // namespace detail

template <typename Executor = ::asio::io_context::executor_type>
class basic_cq_asio_bridge {
    friend struct detail::CqStatsAccess;
    static_assert(detail::is_supported_bridge_executor<Executor>::value,
                  "basic_cq_asio_bridge only binds an external asio::io_context executor or its asio::strand; "
                  "Sluice executors and type-erased any_io_executor are rejected at compile time. "
                  "For pure Sluice-worker CQ consumption, use <sluice/cxx/coro.hpp> CoroCqDispatcher.");

public:
    using executor_type = Executor;
    using strand_type   = typename detail::bridge_strand_type<Executor>::type;

    enum class BridgePhase : uint8_t {
        kOpen       = 0u,
        kDraining   = 1u,
        kStopped    = 2u,
        kDestroying = 3u,
        kDestroyed  = 4u,
    };

    enum class PumpCaller : uint8_t {
        timer_cb = 0u,
        external_pump = 1u,
        recovery_task = 2u,
    };

private:
    struct BridgeState;
    struct BatchWaitPools;

    struct BatchCancelState {
        std::atomic<bool> cancelled{false};
        std::atomic<uint32_t> refs{0u};
        std::atomic<bool> slot_installed{false};
        bool from_pool = false;
    };

    struct BatchCancelRef {
        BatchCancelState* ptr = nullptr;

        BatchCancelRef() noexcept = default;
        explicit BatchCancelRef(BatchCancelState* p, bool adopt = false) noexcept : ptr(p) {
            if (ptr != nullptr && !adopt) {
                ptr->refs.fetch_add(1u, std::memory_order_relaxed);
            }
        }
        BatchCancelRef(const BatchCancelRef& o) noexcept : ptr(o.ptr) {
            if (ptr != nullptr) {
                ptr->refs.fetch_add(1u, std::memory_order_relaxed);
            }
        }
        BatchCancelRef(BatchCancelRef&& o) noexcept : ptr(o.ptr) { o.ptr = nullptr; }
        BatchCancelRef& operator=(const BatchCancelRef& o) noexcept {
            if (this != &o) {
                reset();
                ptr = o.ptr;
                if (ptr != nullptr) {
                    ptr->refs.fetch_add(1u, std::memory_order_relaxed);
                }
            }
            return *this;
        }
        BatchCancelRef& operator=(BatchCancelRef&& o) noexcept {
            if (this != &o) {
                reset();
                ptr = o.ptr;
                o.ptr = nullptr;
            }
            return *this;
        }
        ~BatchCancelRef() noexcept { reset(); }

        explicit operator bool() const noexcept { return ptr != nullptr; }
        BatchCancelState* operator->() const noexcept { return ptr; }

        void reset() noexcept {
            if (ptr != nullptr) {
                BatchCancelState* p = ptr;
                ptr = nullptr;
#if defined(SLUICE_ENABLE_TEST_HOOKS)
                const uint32_t refs_before = p->refs.load(std::memory_order_acquire);
                if (refs_before == 1u) {
                    if (auto hook = detail::test_batch_cancel_ref_before_release_hook().load(
                            std::memory_order_acquire)) {
                        hook(static_cast<const void*>(p), refs_before);
                    }
                }
#endif
                // P1-R2-B05: read immutable from_pool BEFORE releasing refs to 0
                // so no concurrent alloc_cancel_state() CAS can race with this load.
                const bool is_from_pool = p->from_pool;
                if (p->refs.fetch_sub(1u, std::memory_order_acq_rel) == 1u) {
                    if (!is_from_pool) {
                        delete p;
                    }
                }
            }
        }
    };

    struct StagedBatchDeleter {
        std::shared_ptr<BatchWaitPools> pools{};
        void operator()(detail::StagedBatch* p) const noexcept;
    };
    using StagedBatchPtr = std::unique_ptr<detail::StagedBatch, StagedBatchDeleter>;

    struct PendingBatchWaiterBase;
    struct WaiterDeleter {
        std::shared_ptr<BatchWaitPools> pools{};
        std::size_t bytes = 0u;
        std::size_t align = alignof(std::max_align_t);
        void (*custom_destroy_fn)(PendingBatchWaiterBase*) noexcept = nullptr;
        void operator()(PendingBatchWaiterBase* p) const noexcept;
    };
    using WaiterPtr = std::unique_ptr<PendingBatchWaiterBase, WaiterDeleter>;

    // P2-B07: pre-allocated reusable pools for consecutive zero-allocation batch_wait.
    struct BatchWaitPools : std::enable_shared_from_this<BatchWaitPools> {
        struct StagedSlot {
            alignas(detail::StagedBatch) unsigned char storage[sizeof(detail::StagedBatch)];
            std::atomic<bool> in_use{false};
        };
        std::array<StagedSlot, 2u> staged_slots{};
        std::array<BatchCancelState, 2u> cancel_slots{};
        detail::TimerSlotPool<2u, 1024u> waiter_pool{};
        detail::TimerSlotPool<2u, 512u> register_post_pool{};

        BatchWaitPools() noexcept {
            // P1-R2-B05: initialize immutable from_pool once before publishing pool slots.
            for (auto& cs : cancel_slots) {
                cs.from_pool = true;
            }
        }

        StagedBatchPtr alloc_staged_batch() {
            for (std::size_t i = 0u; i < staged_slots.size(); ++i) {
                bool expected = false;
                if (staged_slots[i].in_use.compare_exchange_strong(
                        expected, true, std::memory_order_acq_rel)) {
                    auto* p = ::new (static_cast<void*>(staged_slots[i].storage)) detail::StagedBatch();
                    return StagedBatchPtr(p, StagedBatchDeleter{this->shared_from_this()});
                }
            }
            return StagedBatchPtr(new detail::StagedBatch(), StagedBatchDeleter{nullptr});
        }

        void free_staged_batch(detail::StagedBatch* p) noexcept {
            if (p == nullptr) {
                return;
            }
            for (std::size_t i = 0u; i < staged_slots.size(); ++i) {
                if (static_cast<void*>(p) == static_cast<void*>(staged_slots[i].storage)) {
                    p->~StagedBatch();
                    staged_slots[i].in_use.store(false, std::memory_order_release);
                    return;
                }
            }
            delete p;
        }

        BatchCancelRef alloc_cancel_state() {
            for (std::size_t i = 0u; i < cancel_slots.size(); ++i) {
                uint32_t expected = 0u;
                if (cancel_slots[i].refs.compare_exchange_strong(
                        expected, 1u, std::memory_order_acq_rel)) {
                    cancel_slots[i].cancelled.store(false, std::memory_order_relaxed);
                    cancel_slots[i].slot_installed.store(false, std::memory_order_relaxed);
                    // from_pool is initialized once to true in BatchWaitPools() and never written again.
#if defined(SLUICE_ENABLE_TEST_HOOKS)
                    if (auto hook = detail::test_batch_cancel_state_allocated_hook().load(
                            std::memory_order_acquire)) {
                        hook(static_cast<const void*>(&cancel_slots[i]));
                    }
#endif
                    return BatchCancelRef(&cancel_slots[i], /*adopt=*/true);
                }
            }
            auto* cs = new BatchCancelState();
            cs->refs.store(1u, std::memory_order_relaxed);
            cs->slot_installed.store(false, std::memory_order_relaxed);
            cs->from_pool = false;
#if defined(SLUICE_ENABLE_TEST_HOOKS)
            if (auto hook = detail::test_batch_cancel_state_allocated_hook().load(
                    std::memory_order_acquire)) {
                hook(static_cast<const void*>(cs));
            }
#endif
            return BatchCancelRef(cs, /*adopt=*/true);
        }

        // P1b-R3-M1: Inline 1024B pool slots for zero-alloc hot path; oversized (>1024B)
        // or overflow waiters route through the handler's associated allocator (HandlerAlloc)
        // instead of bypassing it via raw ::operator new.
        template <typename Impl, typename HandlerAlloc, typename... Args>
        WaiterPtr alloc_waiter(const HandlerAlloc& h_alloc, Args&&... args) {
            void* raw = waiter_pool.try_allocate(0u, sizeof(Impl), alignof(Impl));
            if (raw != nullptr) {
                try {
                    Impl* obj = ::new (raw) Impl(std::forward<Args>(args)...);
                    return WaiterPtr(obj, WaiterDeleter{this->shared_from_this(), sizeof(Impl), alignof(Impl), nullptr});
                } catch (...) {
                    waiter_pool.deallocate(raw, sizeof(Impl), alignof(Impl));
                    throw;
                }
            }
            if constexpr (Impl::use_assoc_alloc()) {
                using Rebound = typename std::allocator_traits<HandlerAlloc>::template rebind_alloc<Impl>;
                using Traits = std::allocator_traits<Rebound>;
                Rebound rebound(h_alloc);
                typename Traits::pointer p = Traits::allocate(rebound, 1u);
                Impl* raw_impl = detail::to_raw_address(p);
                try {
                    Traits::construct(rebound, raw_impl, std::forward<Args>(args)...);
                } catch (...) {
                    Traits::deallocate(rebound, p, 1u);
                    throw;
                }
                // Keep BatchWaitPools alive until after custom_destroy_fn runs so pooled
                // BatchCancelState slots referenced by BatchCancelRef cannot UAF.
                return WaiterPtr(raw_impl, WaiterDeleter{this->shared_from_this(), sizeof(Impl), alignof(Impl),
                                                         &Impl::destroy_via_handler_alloc});
            } else {
                Impl* raw_impl = new Impl(std::forward<Args>(args)...);
                return WaiterPtr(raw_impl, WaiterDeleter{this->shared_from_this(), sizeof(Impl), alignof(Impl),
                                                         &Impl::destroy_via_global_new});
            }
        }
    };

    struct PendingBatchWaiterBase {
        std::size_t out_cap = 0u;
        uint64_t waiter_gen = 0u;
        bool slot_armed = false;
        BatchCancelRef cancel_state;
        StagedBatchPtr pre_batch;

        virtual ~PendingBatchWaiterBase() = default;
        virtual void deliver_batch(WaiterPtr self,
                                   std::shared_ptr<BridgeState> st,
                                   StagedBatchPtr batch) noexcept = 0;
        virtual void deliver_error(WaiterPtr self,
                                   const std::error_code& ec) noexcept = 0;

        static void dispatch_batch(WaiterPtr self,
                                   std::shared_ptr<BridgeState> st,
                                   StagedBatchPtr batch) noexcept {
            if (!self) {
                return;
            }
            PendingBatchWaiterBase* raw = self.get();
            raw->deliver_batch(std::move(self), std::move(st), std::move(batch));
        }

        static void dispatch_error(WaiterPtr self,
                                   const std::error_code& ec) noexcept {
            if (!self) {
                return;
            }
            PendingBatchWaiterBase* raw = self.get();
            raw->deliver_error(std::move(self), ec);
        }
    };

    static PendingBatchWaiterBase*& tls_batch_post_active_waiter() noexcept {
        thread_local PendingBatchWaiterBase* active = nullptr;
        return active;
    }

    static WaiterPtr*& tls_batch_post_rollback_slot() noexcept {
        thread_local WaiterPtr* slot = nullptr;
        return slot;
    }

    struct ScopedBatchPostRollback {
        PendingBatchWaiterBase* prev_active = nullptr;
        WaiterPtr* prev_slot = nullptr;

        ScopedBatchPostRollback(PendingBatchWaiterBase* cur, WaiterPtr* out_slot) noexcept
            : prev_active(tls_batch_post_active_waiter()),
              prev_slot(tls_batch_post_rollback_slot()) {
            tls_batch_post_active_waiter() = cur;
            tls_batch_post_rollback_slot() = out_slot;
        }
        ~ScopedBatchPostRollback() noexcept {
            tls_batch_post_active_waiter() = prev_active;
            tls_batch_post_rollback_slot() = prev_slot;
        }
    };

    struct BridgeState : std::enable_shared_from_this<BridgeState> {
        std::atomic<slc_cq_t> cq_{nullptr};
        CqBridgeMode mode_ = CqBridgeMode::op_dispatch;
        std::chrono::milliseconds fallback_interval_{5};
        std::size_t dispatch_batch_size_ = 64u;
        CqEventReclaimFn undelivered_reclaim_fn_ = nullptr;
        void* undelivered_reclaim_ctx_ = nullptr;
        CqWakeNotifierFn external_wake_notifier_ = nullptr;
        void* external_wake_notifier_ctx_ = nullptr;

        // P2-B07: declared BEFORE undelivered_list_ / pending_batch_waiter_ so pools outlive them.
        std::shared_ptr<BatchWaitPools> batch_pools_;

        // Leaf lock protecting optional ex_ and strand_ (never nested with timer_mu_).
        mutable std::mutex io_mu_;
        std::optional<executor_type> ex_;
        std::optional<strand_type> strand_;

        // integ-B1 + integ-B2: single atomic state word packing BridgePhase (low 3 bits) and
        // native_cq_exposed bit (bit 7) so batch_wait first native_cq()/cq_ref() exposure and
        // non-finalizing kDraining -> kStopped commit linearize on a single atomic CAS.
        static constexpr uint8_t kPhaseMask  = 0x07u;
        static constexpr uint8_t kExposedBit = 0x80u;

        static constexpr BridgePhase phase_of(uint8_t w) noexcept {
            return static_cast<BridgePhase>(w & kPhaseMask);
        }
        static constexpr bool exposed_of(uint8_t w) noexcept {
            return (w & kExposedBit) != 0u;
        }
        static constexpr uint8_t pack_phase(BridgePhase ph, bool exposed) noexcept {
            return static_cast<uint8_t>(static_cast<uint8_t>(ph) | (exposed ? kExposedBit : 0u));
        }

        std::atomic<uint8_t> phase_word_{pack_phase(BridgePhase::kOpen, false)};
        std::atomic<bool> allow_cq_access_{true};
        std::atomic<bool> ever_armed_or_posted_{false};
        std::atomic<bool> wake_flag_{false};
        // p1b-R4-02: authoritative "L0 wake occurred since last slc_cq_drain proved empty" flag.
        // NEVER pre-cleared before calling slc_cq_drain(); only cleared after slc_cq_drain proves empty.
        std::atomic<bool> cq_wake_dirty_{false};

        BridgePhase load_phase(std::memory_order mo = std::memory_order_seq_cst) const noexcept {
            return phase_of(phase_word_.load(mo));
        }
        bool is_native_cq_exposed(std::memory_order mo = std::memory_order_seq_cst) const noexcept {
            return exposed_of(phase_word_.load(mo));
        }
        bool transition_open_to_draining() noexcept {
            uint8_t cur = phase_word_.load(std::memory_order_seq_cst);
            while (phase_of(cur) == BridgePhase::kOpen) {
                const uint8_t next = pack_phase(BridgePhase::kDraining, exposed_of(cur));
                if (phase_word_.compare_exchange_weak(cur, next, std::memory_order_seq_cst)) {
                    return true;
                }
            }
            return false;
        }
        void store_phase_preserve_exposed(BridgePhase target) noexcept {
            uint8_t cur = phase_word_.load(std::memory_order_seq_cst);
            for (;;) {
                const uint8_t next = pack_phase(target, exposed_of(cur));
                if (phase_word_.compare_exchange_weak(cur, next, std::memory_order_seq_cst)) {
                    return;
                }
            }
        }
        std::atomic<uint64_t> wake_seq_{0u};
        std::atomic<bool> pump_posted_{false};
        std::atomic<bool> destroy_in_progress_{false};

        std::atomic<uint64_t> admitting_calls_{0u};
        std::atomic<uint64_t> bound_ops_{0u};
        std::atomic<uint64_t> undelivered_count_{0u};
        std::atomic<bool> pending_batch_waiter_active_{false};

        std::atomic<bool> heartbeat_degraded_{false};
        std::atomic<bool> pump_stalled_{false};

        std::atomic<uint64_t> wake_fn_calls_{0u};
        std::atomic<uint64_t> cq_drain_calls_{0u};
        std::atomic<uint64_t> timer_rearm_attempts_{0u};
        std::atomic<uint64_t> timer_rearm_failures_{0u};
        std::atomic<uint64_t> pump_stall_events_{0u};
        std::atomic<uint64_t> close_delivery_failures_{0u};

        std::mutex timer_mu_;
#if defined(SLUICE_INTERNAL_ASIO_MOCK)
        using fallback_timer_type = ::asio::steady_timer;
#else
        using fallback_timer_type = ::asio::basic_waitable_timer<
            std::chrono::steady_clock,
            ::asio::wait_traits<std::chrono::steady_clock>,
            strand_type>;
#endif
        std::optional<fallback_timer_type> fallback_timer_;
        bool timer_armed_ = false;
        uint64_t timer_gen_ = 0u;
        detail::TimerSlotPool<4u, 512u> timer_pool_{};

        // Strand-only state for batch_wait mode.
        std::optional<WaiterPtr> pending_batch_waiter_;
        bool pending_more_ = false;
        std::atomic<uint64_t> next_waiter_gen_{1u};

        // Protected by undelivered_mu_.
        std::mutex undelivered_mu_;
        detail::StagedBatch* undelivered_list_ = nullptr;

        BridgeState(executor_type ex, CqBridgeConfig cfg)
            : mode_(cfg.mode),
              fallback_interval_(cfg.fallback_poll_interval),
              dispatch_batch_size_(std::clamp<std::size_t>(cfg.dispatch_batch_size, 1u, detail::kMaxDispatchBatch)),
              undelivered_reclaim_fn_(cfg.undelivered_reclaim_fn),
              undelivered_reclaim_ctx_(cfg.undelivered_reclaim_ctx),
              external_wake_notifier_(cfg.external_wake_notifier),
              external_wake_notifier_ctx_(cfg.external_wake_notifier_ctx),
              batch_pools_(cfg.mode == CqBridgeMode::batch_wait
                               ? std::make_shared<BatchWaitPools>()
                               : nullptr),
              ex_(std::in_place, ex),
              strand_(std::in_place, make_strand_from_ex(ex)) {}

        ~BridgeState() noexcept {
            pending_batch_waiter_.reset();
            detail::StagedBatch* node = nullptr;
            {
                std::lock_guard<std::mutex> lk(undelivered_mu_);
                node = undelivered_list_;
                undelivered_list_ = nullptr;
            }
            while (node != nullptr) {
                detail::StagedBatch* nxt = node->next;
                node->next = nullptr;
                release_staged_node(node);
                node = nxt;
            }
        }

        void release_staged_node(detail::StagedBatch* p) noexcept {
            if (batch_pools_) {
                batch_pools_->free_staged_batch(p);
            } else {
                delete p;
            }
        }

        StagedBatchPtr alloc_staged_batch() {
            if (batch_pools_) {
                return batch_pools_->alloc_staged_batch();
            }
            return StagedBatchPtr(new detail::StagedBatch(), StagedBatchDeleter{nullptr});
        }

        StagedBatchPtr adopt_staged_node(detail::StagedBatch* p) noexcept {
            return StagedBatchPtr(p, StagedBatchDeleter{batch_pools_});
        }

        static strand_type make_strand_from_ex(const executor_type& ex) {
            if constexpr (detail::is_asio_strand<executor_type>::value) {
                return ex;
            } else {
                return strand_type(ex);
            }
        }

        std::optional<executor_type> copy_ex() const noexcept {
            std::lock_guard<std::mutex> lk(io_mu_);
            return ex_;
        }

        std::optional<strand_type> copy_strand() const noexcept {
            std::lock_guard<std::mutex> lk(io_mu_);
            return strand_;
        }

        static void cq_wake_trampoline(void* raw_ctx) noexcept {
            auto* st = static_cast<BridgeState*>(raw_ctx);
            st->wake_fn_calls_.fetch_add(1u, std::memory_order_relaxed);
            if (!st->allow_cq_access_.load(std::memory_order_acquire)) {
                return;
            }
            st->wake_seq_.fetch_add(1u, std::memory_order_seq_cst);
            st->wake_flag_.store(true, std::memory_order_seq_cst);
            st->cq_wake_dirty_.store(true, std::memory_order_seq_cst);
            if (st->external_wake_notifier_ != nullptr) {
                st->external_wake_notifier_(st->external_wake_notifier_ctx_);
            }
        }

        void commit_fresh_l0_batch(detail::StagedBatch& batch, std::size_t n, uint32_t fl) noexcept {
            batch.cursor = 0u;
            batch.count = n;
            batch.drain_flags = fl;
            undelivered_count_.fetch_add(n, std::memory_order_seq_cst);
        }

        void push_undelivered_front(StagedBatchPtr batch) noexcept {
            if (!batch) {
                return;
            }
            std::lock_guard<std::mutex> lk(undelivered_mu_);
            detail::StagedBatch* raw = batch.release();
            raw->next = undelivered_list_;
            undelivered_list_ = raw;
        }

        void disarm_to_healthy_idle_locked() noexcept {
            if (timer_armed_ && fallback_timer_.has_value()) {
                fallback_timer_->cancel();
            }
            ++timer_gen_;
            timer_armed_ = false;
            heartbeat_degraded_.store(false, std::memory_order_seq_cst);
            pump_stalled_.store(false, std::memory_order_seq_cst);
        }

        void arm_timer_once_locked(const strand_type& strand_copy, bool is_initial_arm) {
            if (!fallback_timer_.has_value()) {
                fallback_timer_.emplace(strand_copy);
            }
            timer_rearm_attempts_.fetch_add(1u, std::memory_order_relaxed);
#if defined(SLUICE_ENABLE_TEST_HOOKS)
            if (is_initial_arm) {
                if (detail::test_cq_bridge_fail_next_timer_arm().exchange(false, std::memory_order_acq_rel)) {
                    throw std::bad_alloc();
                }
            } else {
                int cur = detail::test_cq_bridge_fail_timer_rearm_remaining().load(std::memory_order_acquire);
                while (cur > 0) {
                    if (detail::test_cq_bridge_fail_timer_rearm_remaining().compare_exchange_weak(
                            cur, cur - 1, std::memory_order_acq_rel)) {
                        throw std::bad_alloc();
                    }
                }
            }
#else
            (void)is_initial_arm;
#endif
            const uint64_t gen = ++timer_gen_;
            fallback_timer_->expires_after(fallback_interval_);
            auto self = this->shared_from_this();
            fallback_timer_->async_wait(
                ::asio::bind_allocator(
                    detail::TimerSlotAlloc<char, 4u, 512u>(&timer_pool_, 0u),
                    [self = std::move(self), gen](const std::error_code& ec) {
                        self->ever_armed_or_posted_.store(true, std::memory_order_seq_cst);
                        self->on_fallback_timer(ec, gen);
                    }));
            ever_armed_or_posted_.store(true, std::memory_order_seq_cst);
            timer_armed_ = true;
        }

        void on_fallback_timer(const std::error_code& /*ec*/, uint64_t gen) {
            {
                std::lock_guard<std::mutex> lk(timer_mu_);
                if (gen != timer_gen_) {
                    return;
                }
            }
            const BridgePhase ph = load_phase(std::memory_order_seq_cst);
            if (!allow_cq_access_.load(std::memory_order_acquire) ||
                ph == BridgePhase::kStopped || ph == BridgePhase::kDestroying ||
                ph == BridgePhase::kDestroyed) {
                std::lock_guard<std::mutex> lk(timer_mu_);
                if (gen == timer_gen_) {
                    timer_armed_ = false;
                }
                return;
            }
            wake_flag_.store(false, std::memory_order_seq_cst);
            drain_on_strand();
            reconcile_pump_after_drain_on_strand(PumpCaller::timer_cb, gen);
        }

        void on_external_pump_on_strand() {
            const BridgePhase ph = load_phase(std::memory_order_seq_cst);
            if (!allow_cq_access_.load(std::memory_order_acquire) ||
                ph == BridgePhase::kStopped || ph == BridgePhase::kDestroying ||
                ph == BridgePhase::kDestroyed) {
                return;
            }
            wake_flag_.store(false, std::memory_order_seq_cst);
            drain_on_strand();
            reconcile_pump_after_drain_on_strand(PumpCaller::external_pump, 0u);
        }

        void on_recovery_task_on_strand() {
            const BridgePhase ph = load_phase(std::memory_order_seq_cst);
            if (!allow_cq_access_.load(std::memory_order_acquire) ||
                ph == BridgePhase::kStopped || ph == BridgePhase::kDestroying ||
                ph == BridgePhase::kDestroyed) {
                return;
            }
            wake_flag_.store(false, std::memory_order_seq_cst);
            drain_on_strand();
            reconcile_pump_after_drain_on_strand(PumpCaller::recovery_task, 0u);
        }

        void drain_on_strand() {
            slc_cq_t cq_h = cq_.load(std::memory_order_acquire);
            if (!allow_cq_access_.load(std::memory_order_acquire) || cq_h == nullptr) {
                return;
            }
            if (mode_ == CqBridgeMode::op_dispatch) {
                std::array<slc_cq_event_t, detail::kMaxDispatchBatch> evs{};
                for (;;) {
                    uint32_t fl = 0u;
                    cq_drain_calls_.fetch_add(1u, std::memory_order_relaxed);
                    const std::size_t n = slc_cq_drain(cq_h, evs.data(), dispatch_batch_size_, &fl);
                    for (std::size_t i = 0u; i < n; ++i) {
                        auto* hdr = static_cast<detail::CqOpHeader*>(evs[i].user_ctx);
                        if (hdr != nullptr && hdr->complete_fn != nullptr) {
                            hdr->complete_fn(hdr, evs[i]);
                        }
                    }
                    if ((fl & SLC_CQ_FLAG_MORE) == 0u) {
                        break;
                    }
                }
                return;
            }

            // batch_wait mode: NEVER drain if no pending waiter! (P2-B01)
            if (!pending_batch_waiter_.has_value()) {
                return;
            }

            WaiterPtr& w_ref = *pending_batch_waiter_;

            // P2-M02: always check cancel_state even if BatchCancelProxy's post failed!
            if (w_ref->cancel_state && w_ref->cancel_state->cancelled.load(std::memory_order_acquire)) {
                auto waiter = std::move(*pending_batch_waiter_);
                pending_batch_waiter_.reset();
                pending_batch_waiter_active_.store(false, std::memory_order_seq_cst);
                PendingBatchWaiterBase::dispatch_error(
                    std::move(waiter), ::sluice::asio::make_error_code(SLC_ERR_CANCELLED));
                return;
            }

            StagedBatchPtr delivery_batch{nullptr, StagedBatchDeleter{batch_pools_}};

            // 1. Check undelivered_list_ first (0 change to undelivered_count_).
            {
                std::lock_guard<std::mutex> lk(undelivered_mu_);
                if (detail::StagedBatch* node_raw = undelivered_list_) {
                    const std::size_t rem = node_raw->count - node_raw->cursor;
                    if (rem <= w_ref->pre_batch->cap) {
                        undelivered_list_ = node_raw->next;
                        StagedBatchPtr node = adopt_staged_node(node_raw);
                        node->next = nullptr;
                        const bool has_more = (undelivered_list_ != nullptr) || pending_more_;
                        if (has_more) {
                            node->drain_flags |= SLC_CQ_FLAG_MORE;
                        }
                        delivery_batch = std::move(node);
                    } else {
                        const std::size_t k = w_ref->pre_batch->cap;
                        for (std::size_t i = 0u; i < k; ++i) {
                            w_ref->pre_batch->events[i] = node_raw->events[node_raw->cursor + i];
                        }
                        w_ref->pre_batch->cursor = 0u;
                        w_ref->pre_batch->count = k;
                        w_ref->pre_batch->drain_flags = SLC_CQ_FLAG_MORE;
                        node_raw->cursor += k;
                        delivery_batch = std::move(w_ref->pre_batch);
                    }
                }
            }

            // 2. If undelivered_list_ was empty, perform single bounded slc_cq_drain.
            if (!delivery_batch) {
#if defined(SLUICE_ENABLE_TEST_HOOKS)
                if (auto hook = detail::test_cq_bridge_before_batch_drain_hook().exchange(
                        nullptr, std::memory_order_acq_rel)) {
                    hook();
                }
#endif
                const uint64_t seq_before = wake_seq_.load(std::memory_order_seq_cst);
                uint32_t fl = 0u;
                cq_drain_calls_.fetch_add(1u, std::memory_order_relaxed);
                const std::size_t n = slc_cq_drain(
                    cq_h, w_ref->pre_batch->events.data(), w_ref->pre_batch->cap, &fl);
                pending_more_ = ((fl & (SLC_CQ_FLAG_MORE | SLC_CQ_FLAG_TRANSIENT_EMPTY)) != 0u);
                // P1b-R3-B3 + p1b-R4-02: only after slc_cq_drain() actually runs and proves the CQ
                // empty (neither MORE nor TRANSIENT_EMPTY, and n < cap) with unchanged wake_seq_,
                // clear wake_flag_ and cq_wake_dirty_ (with Dekker re-check).
                if (!pending_more_ && n < w_ref->pre_batch->cap &&
                    wake_seq_.load(std::memory_order_seq_cst) == seq_before) {
                    wake_flag_.store(false, std::memory_order_seq_cst);
                    cq_wake_dirty_.store(false, std::memory_order_seq_cst);
                    if (wake_seq_.load(std::memory_order_seq_cst) != seq_before) {
                        wake_flag_.store(true, std::memory_order_seq_cst);
                        cq_wake_dirty_.store(true, std::memory_order_seq_cst);
                    }
                }
                if (n == 0u) {
                    return; // Keep waiter armed.
                }
                commit_fresh_l0_batch(*w_ref->pre_batch, n, fl);
                delivery_batch = std::move(w_ref->pre_batch);
            }

            // 3. Clear waiter slot BEFORE posting completion closure!
            auto waiter = std::move(*pending_batch_waiter_);
            pending_batch_waiter_.reset();
            pending_batch_waiter_active_.store(false, std::memory_order_seq_cst);

            PendingBatchWaiterBase::dispatch_batch(
                std::move(waiter), this->shared_from_this(), std::move(delivery_batch));
        }

        void reconcile_pump_after_drain_on_strand(PumpCaller caller, uint64_t gen) {
            auto strand_opt = copy_strand();
            bool notify_external = false;
            WaiterPtr evicted_waiter{nullptr, WaiterDeleter{}};
            bool need_batch_idle_reconcile = false;

            {
                std::lock_guard<std::mutex> lk(timer_mu_);
                if (caller == PumpCaller::timer_cb && gen != timer_gen_) {
                    return;
                }
                const BridgePhase ph2 = load_phase(std::memory_order_seq_cst);
                if (!allow_cq_access_.load(std::memory_order_seq_cst) ||
                    ph2 == BridgePhase::kStopped || ph2 == BridgePhase::kDestroying ||
                    ph2 == BridgePhase::kDestroyed || !strand_opt.has_value()) {
                    if (caller == PumpCaller::timer_cb) {
                        timer_armed_ = false;
                    }
                    return;
                }

                // Single authoritative active-work predicate (Dekker order: admitting_calls_ before bound_ops_).
                const bool has_work =
                    (admitting_calls_.load(std::memory_order_seq_cst) > 0u) ||
                    (bound_ops_.load(std::memory_order_seq_cst) > 0u) ||
                    pending_batch_waiter_active_.load(std::memory_order_seq_cst) ||
                    (mode_ == CqBridgeMode::op_dispatch && wake_flag_.load(std::memory_order_seq_cst));

                if (!has_work) {
                    disarm_to_healthy_idle_locked();
                    return;
                }

                if (caller != PumpCaller::timer_cb && timer_armed_) {
                    heartbeat_degraded_.store(false, std::memory_order_seq_cst);
                    pump_stalled_.store(false, std::memory_order_seq_cst);
                    return;
                }

                // Attempt to re-arm timer.
                try {
                    arm_timer_once_locked(*strand_opt, /*is_initial_arm=*/false);
                    heartbeat_degraded_.store(false, std::memory_order_seq_cst);
                    pump_stalled_.store(false, std::memory_order_seq_cst);
                    return;
                } catch (...) {
                    timer_armed_ = false;
                    timer_rearm_failures_.fetch_add(1u, std::memory_order_relaxed);
                }

                if (caller == PumpCaller::timer_cb) {
                    // Level 1: synchronous immediate retry once.
                    try {
                        arm_timer_once_locked(*strand_opt, /*is_initial_arm=*/false);
                        heartbeat_degraded_.store(false, std::memory_order_seq_cst);
                        pump_stalled_.store(false, std::memory_order_seq_cst);
                        return;
                    } catch (...) {
                        timer_armed_ = false;
                        timer_rearm_failures_.fetch_add(1u, std::memory_order_relaxed);
                    }

                    // Level 2: consecutive re-arm failures -> degraded.
                    heartbeat_degraded_.store(true, std::memory_order_seq_cst);
                    if (mode_ == CqBridgeMode::batch_wait) {
                        if (pending_batch_waiter_.has_value()) {
                            evicted_waiter = std::move(*pending_batch_waiter_);
                            pending_batch_waiter_.reset();
                            pending_batch_waiter_active_.store(false, std::memory_order_seq_cst);
                        }
                        need_batch_idle_reconcile = true;
                    } else {
                        // op_dispatch: post recovery_task via slot 1 (integ-B3: detect silent rejection).
                        struct RecoveryClosure {
                            using allocator_type = detail::TimerSlotAlloc<char, 4u, 512u>;
                            std::shared_ptr<BridgeState> st;
                            allocator_type alloc;
                            bool armed = true;

                            RecoveryClosure(std::shared_ptr<BridgeState> s, allocator_type a) noexcept
                                : st(std::move(s)), alloc(a), armed(true) {}
                            RecoveryClosure(RecoveryClosure&& o) noexcept
                                : st(std::move(o.st)), alloc(o.alloc), armed(std::exchange(o.armed, false)) {}
                            RecoveryClosure(const RecoveryClosure&) = delete;
                            RecoveryClosure& operator=(const RecoveryClosure&) = delete;
                            RecoveryClosure& operator=(RecoveryClosure&&) = delete;
                            ~RecoveryClosure() noexcept {
                                if (armed && st &&
                                    detail::tls_post_active_op() == static_cast<void*>(st.get()) &&
                                    detail::tls_post_rollback_slot() != nullptr) {
                                    *(detail::tls_post_rollback_slot()) = static_cast<void*>(st.get());
                                }
                            }
                            allocator_type get_allocator() const noexcept { return alloc; }
                            void operator()() {
                                armed = false;
                                auto local_st = std::move(st);
                                local_st->ever_armed_or_posted_.store(true, std::memory_order_seq_cst);
                                local_st->on_recovery_task_on_strand();
                            }
                        };
                        void* rec_rb = nullptr;
                        bool recovery_posted = false;
                        {
                            detail::ScopedPostRollback rb_scope(static_cast<void*>(this), &rec_rb);
                            try {
#if defined(SLUICE_ENABLE_TEST_HOOKS)
                                if (detail::test_cq_bridge_fail_next_recovery_post().exchange(
                                        false, std::memory_order_acq_rel)) {
                                    throw std::bad_alloc();
                                }
#endif
                                ::sluice::asio::detail::post_or_execute(
                                    *strand_opt,
                                    RecoveryClosure(
                                        this->shared_from_this(),
                                        detail::TimerSlotAlloc<char, 4u, 512u>(&timer_pool_, 1u)));
                                recovery_posted = (rec_rb == nullptr);
                            } catch (...) {
                                recovery_posted = false;
                            }
                        }
                        if (recovery_posted) {
                            ever_armed_or_posted_.store(true, std::memory_order_seq_cst);
                        } else {
                            pump_stalled_.store(true, std::memory_order_seq_cst);
                            pump_stall_events_.fetch_add(1u, std::memory_order_relaxed);
                            notify_external = (external_wake_notifier_ != nullptr);
                        }
                    }
                } else if (caller == PumpCaller::recovery_task) {
                    // Level 3: explicit pump_stalled_.
                    heartbeat_degraded_.store(true, std::memory_order_seq_cst);
                    pump_stalled_.store(true, std::memory_order_seq_cst);
                    pump_stall_events_.fetch_add(1u, std::memory_order_relaxed);
                    notify_external = (external_wake_notifier_ != nullptr);
                } else {
                    // external_pump with remaining work and failed re-arm.
                    heartbeat_degraded_.store(true, std::memory_order_seq_cst);
                    const bool was_stalled = pump_stalled_.exchange(true, std::memory_order_seq_cst);
                    if (!was_stalled) {
                        pump_stall_events_.fetch_add(1u, std::memory_order_relaxed);
                        notify_external = (external_wake_notifier_ != nullptr);
                    }
                }
            } // unlock timer_mu_

            if (need_batch_idle_reconcile) {
                reconcile_pump_after_drain_on_strand(PumpCaller::recovery_task, 0u);
            }
            if (evicted_waiter) {
                PendingBatchWaiterBase::dispatch_error(
                    std::move(evicted_waiter), ::sluice::asio::make_error_code(SLC_ERR_NO_MEM));
            }
            if (notify_external && external_wake_notifier_ != nullptr) {
                external_wake_notifier_(external_wake_notifier_ctx_);
            }
        }
    };

    struct BatchDeliveryGuard {
        std::shared_ptr<BridgeState> st;
        StagedBatchPtr batch;
        bool committed = false;

        BatchDeliveryGuard(std::shared_ptr<BridgeState> s,
                           StagedBatchPtr b) noexcept
            : st(std::move(s)), batch(std::move(b)), committed(false) {}

        BatchDeliveryGuard(const BatchDeliveryGuard&) = delete;
        BatchDeliveryGuard& operator=(const BatchDeliveryGuard&) = delete;

        BatchDeliveryGuard(BatchDeliveryGuard&& other) noexcept
            : st(std::move(other.st)),
              batch(std::move(other.batch)),
              committed(other.committed) {
            other.committed = true;
        }

        BatchDeliveryGuard& operator=(BatchDeliveryGuard&&) = delete;

        ~BatchDeliveryGuard() noexcept {
            if (batch && !committed && st) {
                const std::size_t rem = batch->count - batch->cursor;
                if (st->undelivered_reclaim_fn_ != nullptr) {
                    for (std::size_t i = batch->cursor; i < batch->count; ++i) {
                        st->undelivered_reclaim_fn_(st->undelivered_reclaim_ctx_, batch->events[i]);
                    }
                    st->undelivered_count_.fetch_sub(rem, std::memory_order_acq_rel);
                    batch.reset();
                } else {
                    st->push_undelivered_front(std::move(batch));
                }
            }
        }
    };

    template <typename OutElem, typename ResultT, typename HandlerT, typename TrackedEx>
    struct PendingBatchWaiterImpl final : PendingBatchWaiterBase {
        using CancSlot = ::asio::associated_cancellation_slot_t<HandlerT>;
        using HandlerAlloc = ::asio::associated_allocator_t<HandlerT>;
        using PostEx = std::decay_t<decltype(
            ::sluice::asio::detail::pre_resolve_post_ex(std::declval<const TrackedEx&>()))>;

        ::sluice::cxx::Span<OutElem> out_buf;
        TrackedEx tracked_ex;
        std::optional<PostEx> post_ex;
        detail::TrackedOpGuard op_guard;
        CancSlot slot;
        HandlerAlloc h_alloc;
        HandlerT handler;

        PendingBatchWaiterImpl(::sluice::cxx::Span<OutElem> buf,
                               uint64_t gen,
                               bool armed,
                               BatchCancelRef cs,
                               StagedBatchPtr pb,
                               TrackedEx tex,
                               PostEx pex,
                               detail::TrackedOpGuard guard,
                               CancSlot s,
                               HandlerAlloc ha,
                               HandlerT h)
            : out_buf(buf),
              tracked_ex(std::move(tex)),
              post_ex(std::move(pex)),
              op_guard(std::move(guard)),
              slot(std::move(s)),
              h_alloc(std::move(ha)),
              handler(std::move(h)) {
            this->out_cap = buf.size();
            this->waiter_gen = gen;
            this->slot_armed = armed;
            this->cancel_state = std::move(cs);
            this->pre_batch = std::move(pb);
        }

        static constexpr bool ptr_to_nothrow() noexcept {
            using Rebound = typename std::allocator_traits<HandlerAlloc>::template rebind_alloc<PendingBatchWaiterImpl>;
            using Ptr = typename std::allocator_traits<Rebound>::pointer;
            if constexpr (std::is_same_v<Ptr, PendingBatchWaiterImpl*>) {
                return true;
            } else if constexpr (detail::has_member_pointer_to<Ptr, PendingBatchWaiterImpl>::value) {
                // libc++'s std::pointer_traits<Ptr>::pointer_to wrapper lacks noexcept in C++17/20,
                // so inspect Ptr::pointer_to directly.
                return noexcept(Ptr::pointer_to(std::declval<PendingBatchWaiterImpl&>()));
            } else {
                return noexcept(std::pointer_traits<Ptr>::pointer_to(
                    std::declval<PendingBatchWaiterImpl&>()));
            }
        }

        static constexpr bool use_assoc_alloc() noexcept {
            using Rebound = typename std::allocator_traits<HandlerAlloc>::template rebind_alloc<PendingBatchWaiterImpl>;
            using Traits = std::allocator_traits<Rebound>;
            using Ptr = typename Traits::pointer;
            return std::is_nothrow_copy_constructible_v<HandlerAlloc> &&
                   std::is_nothrow_move_constructible_v<HandlerAlloc> &&
                   std::is_nothrow_destructible_v<HandlerAlloc> &&
                   std::is_nothrow_constructible_v<Rebound, const HandlerAlloc&> &&
                   std::is_nothrow_move_constructible_v<Rebound> &&
                   std::is_nothrow_destructible_v<Rebound> &&
                   std::is_nothrow_destructible_v<PendingBatchWaiterImpl> &&
                   detail::is_alloc_destroy_nothrow<Rebound, PendingBatchWaiterImpl>() &&
                   detail::is_alloc_deallocate_nothrow<Rebound, PendingBatchWaiterImpl>() &&
                   (std::is_same_v<Ptr, PendingBatchWaiterImpl*> ||
                    (std::is_nothrow_copy_constructible_v<Ptr> &&
                     std::is_nothrow_move_constructible_v<Ptr> &&
                     std::is_nothrow_destructible_v<Ptr> &&
                     noexcept(detail::to_raw_address(std::declval<const Ptr&>())) &&
                     ptr_to_nothrow()));
        }

        static void destroy_via_handler_alloc(PendingBatchWaiterBase* base) noexcept {
            auto* impl = static_cast<PendingBatchWaiterImpl*>(base);
            using Rebound = typename std::allocator_traits<HandlerAlloc>::template rebind_alloc<PendingBatchWaiterImpl>;
            using Traits = std::allocator_traits<Rebound>;
            // Rebind from impl->h_alloc and obtain any fancy pointer BEFORE Traits::destroy
            // ends *impl's lifetime (avoids use-after-destroy UB under [basic.life]).
            Rebound rebound(static_cast<const HandlerAlloc&>(impl->h_alloc));
            if constexpr (std::is_same_v<typename Traits::pointer, PendingBatchWaiterImpl*>) {
                Traits::destroy(rebound, impl);
                Traits::deallocate(rebound, impl, 1u);
            } else {
                typename Traits::pointer ptr =
                    std::pointer_traits<typename Traits::pointer>::pointer_to(*impl);
                Traits::destroy(rebound, impl);
                Traits::deallocate(rebound, ptr, 1u);
            }
        }

        static void destroy_via_global_new(PendingBatchWaiterBase* base) noexcept {
            delete static_cast<PendingBatchWaiterImpl*>(base);
        }

        void clear_owned_slot() noexcept {
            if (this->slot_armed &&
                this->cancel_state &&
                this->cancel_state->slot_installed.exchange(false, std::memory_order_acq_rel) &&
                slot.is_connected()) {
                slot.clear();
            }
        }

        // p1a-B05 / p1b-R4-01: NEVER call clear_owned_slot() in destructor (which may run on
        // the bridge strand or a torn-down io_context thread outside the completion domain).
        // Slot cleanup runs strictly inside DeliveryClosure/ErrClosure operator() on the target
        // completion domain, or via initiating-thread rollback guard if submission fails.
        ~PendingBatchWaiterImpl() noexcept override = default;

        void deliver_batch(WaiterPtr self,
                           std::shared_ptr<BridgeState> st,
                           StagedBatchPtr batch) noexcept override {
            struct DeliveryClosure {
                using allocator_type = detail::asio_post_alloc_t<HandlerAlloc>;

                BatchDeliveryGuard guard;
                WaiterPtr waiter;
                allocator_type alloc;

                DeliveryClosure(BatchDeliveryGuard g, WaiterPtr w, const HandlerAlloc& a) noexcept
                    : guard(std::move(g)), waiter(std::move(w)), alloc(detail::to_asio_post_alloc(a)) {}
                DeliveryClosure(DeliveryClosure&&) noexcept = default;
                DeliveryClosure(const DeliveryClosure&) = delete;
                DeliveryClosure& operator=(const DeliveryClosure&) = delete;
                DeliveryClosure& operator=(DeliveryClosure&&) = delete;

                ~DeliveryClosure() noexcept {
                    // P1-R2-B04: if ::asio::post threw, recover intact waiter (with unmoved
                    // handler/tracked_ex/op_guard/slot) before guard returns batch to undelivered_list_.
                    if (waiter &&
                        tls_batch_post_active_waiter() == waiter.get() &&
                        tls_batch_post_rollback_slot() != nullptr) {
                        *(tls_batch_post_rollback_slot()) = std::move(waiter);
                    }
                }

                allocator_type get_allocator() const noexcept { return alloc; }

                void operator()() {
                    WaiterPtr local_w = std::move(waiter);
                    auto* impl = static_cast<PendingBatchWaiterImpl*>(local_w.get());
                    auto local_tex = std::move(impl->tracked_ex);
                    auto local_guard_op = std::move(impl->op_guard);
                    auto local_h = std::move(impl->handler);
                    auto local_buf = impl->out_buf;
                    impl->clear_owned_slot();
                    // Free waiter_pool slot BEFORE invoking user handler so re-entrant
                    // async_wait_batch() gets 0 heap allocations.
                    local_w.reset();

                    const std::size_t cursor = guard.batch->cursor;
                    const std::size_t count = guard.batch->count;
                    const std::size_t k = count - cursor;
                    const uint32_t fl = guard.batch->drain_flags;
                    for (std::size_t i = 0u; i < k; ++i) {
                        if constexpr (std::is_same_v<OutElem, ::sluice::cxx::CqEvent>) {
                            local_buf[i] = ::sluice::cxx::CqEvent::adopt_raw(guard.batch->events[cursor + i]);
                        } else {
                            local_buf[i] = guard.batch->events[cursor + i];
                        }
                    }
                    guard.committed = true;
                    guard.st->undelivered_count_.fetch_sub(k, std::memory_order_acq_rel);
                    guard.batch.reset();
                    ResultT res{local_buf.subspan(0u, k), static_cast<::sluice::cxx::CqDrainFlags>(fl)};
                    std::move(local_h)(std::error_code{}, std::move(res));
                    (void)local_tex;
                    (void)local_guard_op;
                }
            };
            bool post_failed = false;
            PendingBatchWaiterBase* raw_w = self.get();
            WaiterPtr recovered{nullptr, self.get_deleter()};
            if (!post_ex.has_value()) {
                return;
            }
            auto ex = std::move(*post_ex);
            post_ex.reset();
            {
                BatchDeliveryGuard guard(st, std::move(batch));
                ScopedBatchPostRollback rb_scope(raw_w, &recovered);
                try {
#if defined(SLUICE_ENABLE_TEST_HOOKS)
                    if (detail::test_cq_bridge_fail_next_batch_post().exchange(
                            false, std::memory_order_acq_rel)) {
                        throw std::bad_alloc();
                    }
#endif
                    auto alloc_copy = h_alloc;
                    ::sluice::asio::detail::post_resolved_ex(
                        ex,
                        DeliveryClosure(
                            std::move(guard),
                            std::move(self),
                            std::move(alloc_copy)));
                } catch (...) {
                    post_failed = true;
                }
                // guard destructor here reclaims or pushes batch back to undelivered_list_
                // BEFORE delivering SLC_ERR_NO_MEM (P2-M03 / P1-R2-B04).
            }
            if (post_failed || recovered || self) {
                WaiterPtr retry_w = self ? std::move(self) : std::move(recovered);
                if (retry_w) {
                    static_cast<PendingBatchWaiterImpl*>(retry_w.get())->post_ex.emplace(std::move(ex));
                    PendingBatchWaiterBase::dispatch_error(
                        std::move(retry_w), ::sluice::asio::make_error_code(SLC_ERR_NO_MEM));
                }
            }
        }

        void deliver_error(WaiterPtr self, const std::error_code& ec) noexcept override {
            struct ErrClosure {
                using allocator_type = detail::asio_post_alloc_t<HandlerAlloc>;

                std::error_code ec;
                WaiterPtr waiter;
                allocator_type alloc;

                ErrClosure(std::error_code e, WaiterPtr w, const HandlerAlloc& a) noexcept
                    : ec(e), waiter(std::move(w)), alloc(detail::to_asio_post_alloc(a)) {}
                ErrClosure(ErrClosure&&) noexcept = default;
                ErrClosure(const ErrClosure&) = delete;
                ErrClosure& operator=(const ErrClosure&) = delete;
                ErrClosure& operator=(ErrClosure&&) = delete;

                ~ErrClosure() noexcept {
                    if (waiter &&
                        tls_batch_post_active_waiter() == waiter.get() &&
                        tls_batch_post_rollback_slot() != nullptr) {
                        *(tls_batch_post_rollback_slot()) = std::move(waiter);
                    }
                }

                allocator_type get_allocator() const noexcept { return alloc; }

                void operator()() {
                    WaiterPtr local_w = std::move(waiter);
                    auto* impl = static_cast<PendingBatchWaiterImpl*>(local_w.get());
                    auto local_tex = std::move(impl->tracked_ex);
                    auto local_guard_op = std::move(impl->op_guard);
                    auto local_h = std::move(impl->handler);
                    impl->clear_owned_slot();
                    local_w.reset();
                    std::move(local_h)(ec, ResultT{});
                    (void)local_tex;
                    (void)local_guard_op;
                }
            };
            struct ErrClosureDefaultAlloc {
                using allocator_type = std::allocator<void>;

                std::error_code ec;
                WaiterPtr waiter;

                ErrClosureDefaultAlloc(std::error_code e, WaiterPtr w) noexcept
                    : ec(e), waiter(std::move(w)) {}
                ErrClosureDefaultAlloc(ErrClosureDefaultAlloc&&) noexcept = default;
                ErrClosureDefaultAlloc(const ErrClosureDefaultAlloc&) = delete;
                ErrClosureDefaultAlloc& operator=(const ErrClosureDefaultAlloc&) = delete;
                ErrClosureDefaultAlloc& operator=(ErrClosureDefaultAlloc&&) = delete;

                ~ErrClosureDefaultAlloc() noexcept {
                    if (waiter &&
                        tls_batch_post_active_waiter() == waiter.get() &&
                        tls_batch_post_rollback_slot() != nullptr) {
                        *(tls_batch_post_rollback_slot()) = std::move(waiter);
                    }
                }

                allocator_type get_allocator() const noexcept { return {}; }

                void operator()() {
                    WaiterPtr local_w = std::move(waiter);
                    auto* impl = static_cast<PendingBatchWaiterImpl*>(local_w.get());
                    auto local_tex = std::move(impl->tracked_ex);
                    auto local_guard_op = std::move(impl->op_guard);
                    auto local_h = std::move(impl->handler);
                    impl->clear_owned_slot();
                    local_w.reset();
                    std::move(local_h)(ec, ResultT{});
                    (void)local_tex;
                    (void)local_guard_op;
                }
            };

            PendingBatchWaiterBase* raw_w = self.get();
            WaiterPtr recovered{nullptr, self.get_deleter()};
            if (!post_ex.has_value()) {
                self.reset();
                return;
            }
            auto ex = std::move(*post_ex);
            post_ex.reset();
            bool posted = false;
            {
                ScopedBatchPostRollback rb_scope(raw_w, &recovered);
                try {
                    auto alloc_copy = h_alloc;
                    ::sluice::asio::detail::post_resolved_ex(
                        ex,
                        ErrClosure(ec, std::move(self), std::move(alloc_copy)));
                    posted = true;
                } catch (...) {
                    posted = false;
                }
            }
            if (posted && !recovered && !self) {
                return;
            }
            // P1b-R3-B1 + p1b-R4-01: HandlerAlloc post threw or was silently rejected; retry ONCE
            // on the SAME target executor with std::allocator<void> (stripping custom allocator),
            // guarded by ScopedBatchPostRollback. On double failure (custom + default allocator OOM
            // or permanent rejection), release waiter/op_guard/pre_batch safely WITHOUT cross-strand
            // slot.clear() (see KNOWN_LIMITATIONS.md).
            WaiterPtr retry_w = self ? std::move(self) : std::move(recovered);
            if (!retry_w) {
                return;
            }
            PendingBatchWaiterBase* retry_raw = retry_w.get();
            WaiterPtr retry_recovered{nullptr, retry_w.get_deleter()};
            bool retry_posted = false;
            {
                ScopedBatchPostRollback rb_scope2(retry_raw, &retry_recovered);
                try {
                    if constexpr (::asio::can_prefer_v<const decltype(ex.ex)&, ::asio::execution::allocator_t<void>>) {
                        auto ex_default = ::asio::prefer(ex.ex, ::asio::execution::allocator);
                        ::sluice::asio::detail::execute_resolved_non_inline(
                            std::move(ex_default),
                            ErrClosureDefaultAlloc(ec, std::move(retry_w)),
                            std::bool_constant<PostEx::kIsP0443>{});
                    } else {
                        ::sluice::asio::detail::post_resolved_ex(
                            std::move(ex),
                            ErrClosureDefaultAlloc(ec, std::move(retry_w)));
                    }
                    retry_posted = true;
                } catch (...) {
                    retry_posted = false;
                }
            }
            if (retry_posted && !retry_recovered && !retry_w) {
                return;
            }
            WaiterPtr final_w = retry_w ? std::move(retry_w) : std::move(retry_recovered);
            final_w.reset();
        }
    };

    explicit basic_cq_asio_bridge(std::shared_ptr<BridgeState> st) noexcept
        : state_(std::move(st)) {}

    std::shared_ptr<BridgeState> state_;

    // Internal hooks for op_dispatch async_acquire_ex / async_acquire_permit.
    template <typename>
    friend struct detail::CqBridgeAccess;

public:
    basic_cq_asio_bridge() noexcept = default;
    basic_cq_asio_bridge(const basic_cq_asio_bridge&) = delete;
    basic_cq_asio_bridge& operator=(const basic_cq_asio_bridge&) = delete;
    basic_cq_asio_bridge(basic_cq_asio_bridge&&) noexcept = default;
    basic_cq_asio_bridge& operator=(basic_cq_asio_bridge&&) = delete;

    ~basic_cq_asio_bridge() noexcept {
        if (!state_) {
            return;
        }
        const BridgePhase ph = state_->load_phase(std::memory_order_seq_cst);
        if (ph == BridgePhase::kDestroyed) {
            return;
        }
        if (ph == BridgePhase::kStopped) {
            auto st = finalize_destroy();
            if (!st.has_value()) {
                detail::fatal_bridge_dtor_error("finalize_destroy() failed from kStopped in destructor");
            }
            return;
        }
        if (ph == BridgePhase::kDestroying) {
            detail::fatal_bridge_dtor_error("bridge destroyed while finalize_destroy is in progress");
        }
        // kOpen or kDraining: fast path ONLY if never armed/posted and all counters are 0.
        const bool never_used =
            !state_->ever_armed_or_posted_.load(std::memory_order_seq_cst) &&
            state_->admitting_calls_.load(std::memory_order_seq_cst) == 0u &&
            state_->bound_ops_.load(std::memory_order_seq_cst) == 0u &&
            state_->undelivered_count_.load(std::memory_order_seq_cst) == 0u &&
            !state_->pending_batch_waiter_active_.load(std::memory_order_seq_cst);
        if (!never_used) {
            detail::fatal_bridge_dtor_error(
                "bridge destroyed while active or after closures were posted; call async_close_and_quiesce()/finalize_destroy() or shutdown() first");
        }
        state_->allow_cq_access_.store(false, std::memory_order_seq_cst);
        slc_cq_t cq_h = state_->cq_.load(std::memory_order_acquire);
        if (cq_h != nullptr) {
            (void)slc_cq_close(cq_h);
            const slc_err_t rc = slc_cq_destroy(cq_h);
            if (rc != SLC_OK) {
                detail::fatal_bridge_dtor_error("slc_cq_destroy() failed on unused bridge in destructor");
            }
            state_->cq_.store(nullptr, std::memory_order_release);
        }
        state_->store_phase_preserve_exposed(BridgePhase::kDestroyed);
    }

    [[nodiscard]] static ::sluice::cxx::Expected<basic_cq_asio_bridge, ::sluice::cxx::Error>
    create(Executor ex, CqBridgeConfig cfg = {}) {
        if (cfg.fallback_poll_interval < std::chrono::milliseconds{1}) {
            return ::sluice::cxx::Unexpected<::sluice::cxx::Error>{::sluice::cxx::Error::invalid_arg};
        }
        std::shared_ptr<BridgeState> st;
        try {
            st = std::make_shared<BridgeState>(ex, cfg);
        } catch (...) {
            return ::sluice::cxx::Unexpected<::sluice::cxx::Error>{::sluice::cxx::Error::no_mem};
        }
        slc_cq_options_t cq_opts{};
        const slc_err_t init_rc = slc_cq_options_init(&cq_opts, sizeof(cq_opts));
        if (init_rc != SLC_OK) {
            return ::sluice::cxx::Unexpected<::sluice::cxx::Error>{::sluice::cxx::from_raw_error(init_rc)};
        }
        cq_opts.wake_fn = &BridgeState::cq_wake_trampoline;
        cq_opts.wake_ctx = st.get();
        slc_cq_t raw_cq = nullptr;
        const slc_err_t crc = slc_cq_create(&cq_opts, &raw_cq);
        if (crc != SLC_OK) {
            return ::sluice::cxx::Unexpected<::sluice::cxx::Error>{::sluice::cxx::from_raw_error(crc)};
        }
        st->cq_.store(raw_cq, std::memory_order_release);
        return basic_cq_asio_bridge(std::move(st));
    }

    [[nodiscard]] bool valid() const noexcept { return static_cast<bool>(state_); }
    [[nodiscard]] explicit operator bool() const noexcept { return valid(); }
    [[nodiscard]] CqBridgeMode mode() const noexcept {
        return state_ ? state_->mode_ : CqBridgeMode::op_dispatch;
    }

    [[nodiscard]] executor_type get_executor() const {
        if (!state_) {
            throw ::asio::system_error(::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG),
                                       "sluice::asio::basic_cq_asio_bridge: empty bridge");
        }
        auto ex_opt = state_->copy_ex();
        if (!ex_opt.has_value()) {
            throw ::asio::system_error(::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG),
                                       "sluice::asio::basic_cq_asio_bridge: bridge already destroyed");
        }
        return *ex_opt;
    }

    [[nodiscard]] strand_type strand() const {
        if (!state_) {
            throw ::asio::system_error(::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG),
                                       "sluice::asio::basic_cq_asio_bridge: empty bridge");
        }
        auto st_opt = state_->copy_strand();
        if (!st_opt.has_value()) {
            throw ::asio::system_error(::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG),
                                       "sluice::asio::basic_cq_asio_bridge: bridge already destroyed");
        }
        return *st_opt;
    }

    [[nodiscard]] uint64_t admitting_calls() const noexcept {
        return state_ ? state_->admitting_calls_.load(std::memory_order_acquire) : 0u;
    }
    [[nodiscard]] uint64_t bound_ops() const noexcept {
        return state_ ? state_->bound_ops_.load(std::memory_order_acquire) : 0u;
    }
    [[nodiscard]] uint64_t in_flight_ops() const noexcept {
        return admitting_calls() + bound_ops();
    }
    [[nodiscard]] uint64_t undelivered_events() const noexcept {
        return state_ ? state_->undelivered_count_.load(std::memory_order_acquire) : 0u;
    }
    [[nodiscard]] bool is_degraded() const noexcept {
        return state_ ? state_->heartbeat_degraded_.load(std::memory_order_acquire) : false;
    }
    [[nodiscard]] bool is_pump_stalled() const noexcept {
        return state_ ? state_->pump_stalled_.load(std::memory_order_acquire) : false;
    }

    // integ-M01: Per sluice_c.h slc_cq_destroy() contract, callers MUST stop issuing and drain
    // any direct or indirect external raw CQ calls (slc_cq_drain / slc_cq_close / new *_async_ex
    // submissions referencing this handle) before finalizing bridge destruction.
    [[nodiscard]] ::sluice::cxx::CqRef cq_ref() const noexcept {
        slc_cq_t h = native_cq();
        return h != nullptr ? ::sluice::cxx::CqRef::from_native(h) : ::sluice::cxx::CqRef{};
    }

    [[nodiscard]] slc_cq_t native_cq() const noexcept {
        if (!state_ || state_->mode_ != CqBridgeMode::batch_wait) {
            return nullptr;
        }
        // integ-B1: single atomic CAS on phase_word_ linearizes first external exposure
        // against non-finalizing kDraining -> kStopped commit AND blocks kDestroying/kDestroyed.
        uint8_t cur = state_->phase_word_.load(std::memory_order_seq_cst);
        for (;;) {
            const BridgePhase ph = BridgeState::phase_of(cur);
            if (ph == BridgePhase::kStopped ||
                ph == BridgePhase::kDestroying ||
                ph == BridgePhase::kDestroyed) {
                return nullptr;
            }
            if (BridgeState::exposed_of(cur)) {
                break;
            }
            const uint8_t next = static_cast<uint8_t>(cur | BridgeState::kExposedBit);
            if (state_->phase_word_.compare_exchange_weak(cur, next, std::memory_order_seq_cst)) {
                break;
            }
        }
        return state_->cq_.load(std::memory_order_acquire);
    }

#if defined(SLUICE_ENABLE_TEST_HOOKS)
    [[nodiscard]] slc_cq_t test_raw_cq_without_exposing() const noexcept {
        return state_ ? state_->cq_.load(std::memory_order_acquire) : nullptr;
    }
    [[nodiscard]] bool test_cq_wake_dirty() const noexcept {
        return state_ ? state_->cq_wake_dirty_.load(std::memory_order_seq_cst) : false;
    }
    [[nodiscard]] bool test_native_cq_exposed() const noexcept {
        return state_ ? state_->is_native_cq_exposed(std::memory_order_seq_cst) : false;
    }
#endif

    // Returns true if a pump was posted (or coalesced/not needed), false if posting failed
    // or was silently rejected by the bridge strand/executor (integ-I-M01 + integ-B3).
    bool trigger_pump() noexcept {
        if (!state_) {
            return true;
        }
        auto st = state_;
        if (!st->allow_cq_access_.load(std::memory_order_acquire)) {
            return true;
        }
        const BridgePhase ph = st->load_phase(std::memory_order_seq_cst);
        if (ph == BridgePhase::kStopped || ph == BridgePhase::kDestroying ||
            ph == BridgePhase::kDestroyed) {
            return true;
        }
        if (st->pump_posted_.exchange(true, std::memory_order_seq_cst)) {
            return true;
        }
        auto strand_opt = st->copy_strand();
        if (!strand_opt.has_value()) {
            st->pump_posted_.store(false, std::memory_order_seq_cst);
            return false;
        }
        struct PumpClosure {
            using allocator_type = detail::TimerSlotAlloc<char, 4u, 512u>;
            std::shared_ptr<BridgeState> st;
            allocator_type alloc;
            bool armed = true;

            PumpClosure(std::shared_ptr<BridgeState> s, allocator_type a) noexcept
                : st(std::move(s)), alloc(a), armed(true) {}
            PumpClosure(PumpClosure&& o) noexcept
                : st(std::move(o.st)), alloc(o.alloc), armed(std::exchange(o.armed, false)) {}
            PumpClosure(const PumpClosure&) = delete;
            PumpClosure& operator=(const PumpClosure&) = delete;
            PumpClosure& operator=(PumpClosure&&) = delete;
            ~PumpClosure() noexcept {
                if (armed && st &&
                    detail::tls_post_active_op() == static_cast<void*>(st.get()) &&
                    detail::tls_post_rollback_slot() != nullptr) {
                    *(detail::tls_post_rollback_slot()) = static_cast<void*>(st.get());
                }
            }
            allocator_type get_allocator() const noexcept { return alloc; }
            void operator()() {
                armed = false;
                auto local_st = std::move(st);
                local_st->ever_armed_or_posted_.store(true, std::memory_order_seq_cst);
                local_st->pump_posted_.store(false, std::memory_order_seq_cst);
                local_st->on_external_pump_on_strand();
            }
        };
        void* pump_rb = nullptr;
        try {
            detail::ScopedPostRollback rb_scope(static_cast<void*>(st.get()), &pump_rb);
            ::sluice::asio::detail::post_or_execute(
                *strand_opt,
                PumpClosure(st, detail::TimerSlotAlloc<char, 4u, 512u>(&st->timer_pool_, 2u)));
        } catch (...) {
            st->pump_posted_.store(false, std::memory_order_seq_cst);
            return false;
        }
        if (pump_rb != nullptr) {
            st->pump_posted_.store(false, std::memory_order_seq_cst);
            return false;
        }
        st->ever_armed_or_posted_.store(true, std::memory_order_seq_cst);
        return true;
    }

    [[nodiscard]] std::size_t drain_undelivered(::sluice::cxx::Span<::sluice::cxx::CqEvent> out_buf) noexcept {
        return drain_undelivered_impl<::sluice::cxx::CqEvent>(out_buf);
    }

    [[nodiscard]] std::size_t drain_undelivered(::sluice::cxx::Span<slc_cq_event_t> out_buf) noexcept {
        return drain_undelivered_impl<slc_cq_event_t>(out_buf);
    }

    [[nodiscard]] std::size_t reclaim_undelivered(CqEventReclaimFn fn, void* ctx = nullptr) noexcept {
        if (!state_ || state_->mode_ != CqBridgeMode::batch_wait || fn == nullptr) {
            return 0u;
        }
        auto st = state_;
        struct ReclaimGuard {
            std::shared_ptr<BridgeState> st;
            detail::StagedBatch* head = nullptr;
            std::size_t remaining_count = 0u;

            ~ReclaimGuard() noexcept {
                while (head != nullptr) {
                    detail::StagedBatch* cur = head;
                    head = cur->next;
                    cur->next = nullptr;
                    st->release_staged_node(cur);
                }
            }
        } rg{st, nullptr, 0u};

        {
            std::lock_guard<std::mutex> lk(st->undelivered_mu_);
            rg.head = st->undelivered_list_;
            st->undelivered_list_ = nullptr;
            for (detail::StagedBatch* p = rg.head; p != nullptr; p = p->next) {
                rg.remaining_count += (p->count - p->cursor);
            }
        }

        std::size_t reclaimed = 0u;
        while (rg.head != nullptr) {
            StagedBatchPtr node = st->adopt_staged_node(rg.head);
            rg.head = node->next;
            node->next = nullptr;
            for (std::size_t i = node->cursor; i < node->count; ++i) {
                fn(ctx, node->events[i]);
                --rg.remaining_count;
                st->undelivered_count_.fetch_sub(1u, std::memory_order_acq_rel);
                ++reclaimed;
            }
        }
        return reclaimed;
    }

    template <typename CompletionToken>
    auto async_wait_batch(::sluice::cxx::Span<::sluice::cxx::CqEvent> out_buf,
                          CompletionToken&& token) {
        return async_wait_batch_impl<::sluice::cxx::CqEvent, ::sluice::cxx::CqDrainResult>(
            out_buf, std::forward<CompletionToken>(token));
    }

    template <typename CompletionToken>
    auto async_wait_batch(::sluice::cxx::Span<slc_cq_event_t> out_buf,
                          CompletionToken&& token) {
        return async_wait_batch_impl<slc_cq_event_t, ::sluice::cxx::CqRawDrainResult>(
            out_buf, std::forward<CompletionToken>(token));
    }

    void stop_accepting() noexcept {
        if (!state_) {
            return;
        }
        (void)state_->transition_open_to_draining();
    }

    template <typename CompletionToken>
    auto async_close_and_quiesce(CompletionToken&& token) {
        // Integ-R3-B01: Do NOT call stop_accepting() before initiation actually starts
        // and pre-allocates CloseCompletionState (discarding an un-awaited awaitable or
        // hitting an initiation OOM must leave phase_ == kOpen).
        return async_close_and_quiesce_impl<false>(std::forward<CompletionToken>(token));
    }

    static ::sluice::cxx::Status finalize_destroy_state(const std::shared_ptr<BridgeState>& keep,
                                                        bool allow_from_draining = false) noexcept {
        if (!keep) {
            return ::sluice::cxx::Status::ok();
        }
        if (keep->destroy_in_progress_.exchange(true, std::memory_order_acq_rel)) {
            return ::sluice::cxx::Status{::sluice::cxx::Error::busy};
        }
        struct DestroyLockGuard {
            std::atomic<bool>& flag;
            ~DestroyLockGuard() noexcept {
                flag.store(false, std::memory_order_release);
            }
        } lock_guard{keep->destroy_in_progress_};

        // integ-B2: Atomically enter kDestroying BEFORE invoking slc_cq_destroy(), NEVER
        // publishing kStopped prior to authoritative L0 confirmation.
        BridgePhase prev_phase = BridgePhase::kStopped;
        uint8_t cur = keep->phase_word_.load(std::memory_order_seq_cst);
        for (;;) {
            const BridgePhase ph = BridgeState::phase_of(cur);
            if (ph == BridgePhase::kDestroyed) {
                return ::sluice::cxx::Status::ok();
            }
            if (ph == BridgePhase::kDestroying) {
                return ::sluice::cxx::Status{::sluice::cxx::Error::busy};
            }
            const bool can_enter =
                (ph == BridgePhase::kStopped) ||
                (allow_from_draining && ph == BridgePhase::kDraining);
            if (!can_enter) {
                return ::sluice::cxx::Status{::sluice::cxx::Error::busy};
            }
            const uint8_t next = BridgeState::pack_phase(
                BridgePhase::kDestroying, BridgeState::exposed_of(cur));
            if (keep->phase_word_.compare_exchange_weak(cur, next, std::memory_order_seq_cst)) {
                prev_phase = ph;
                break;
            }
        }

        if (prev_phase == BridgePhase::kDraining) {
            if (keep->admitting_calls_.load(std::memory_order_seq_cst) > 0u ||
                keep->bound_ops_.load(std::memory_order_seq_cst) > 0u ||
                keep->undelivered_count_.load(std::memory_order_seq_cst) > 0u ||
                keep->pending_batch_waiter_active_.load(std::memory_order_seq_cst)) {
                keep->store_phase_preserve_exposed(BridgePhase::kDraining);
                return ::sluice::cxx::Status{::sluice::cxx::Error::busy};
            }
            {
                std::lock_guard<std::mutex> tlk(keep->timer_mu_);
                keep->disarm_to_healthy_idle_locked();
            }
            keep->allow_cq_access_.store(false, std::memory_order_seq_cst);
        }

#if defined(SLUICE_ENABLE_TEST_HOOKS)
        if (auto hook = detail::test_cq_bridge_in_destroying_hook().exchange(
                nullptr, std::memory_order_acq_rel)) {
            hook();
        }
#endif

        slc_cq_t cq_h = keep->cq_.load(std::memory_order_acquire);
        const slc_err_t rc = slc_cq_destroy(cq_h);
        if (rc == SLC_OK) {
            keep->cq_.store(nullptr, std::memory_order_release);
            {
                std::lock_guard<std::mutex> tlk(keep->timer_mu_);
                keep->fallback_timer_.reset();
            }
            {
                std::lock_guard<std::mutex> ilk(keep->io_mu_);
                keep->strand_.reset();
                keep->ex_.reset();
            }
            // integ-M04: publish kDestroyed ONLY AFTER timer/strand/ex are cleared so
            // concurrent unbound close/shutdown cannot see kDestroyed with a still-live ex_.
            keep->store_phase_preserve_exposed(BridgePhase::kDestroyed);
            return ::sluice::cxx::Status::ok();
        }
        // integ-B2 + integ-R6-B02: On ANY non-SLC_OK (including SLC_ERR_BUSY and
        // SLC_ERR_WOULD_DEADLOCK), unconditionally roll back kDestroying -> kDraining
        // and restore allow_cq_access_ = true regardless of prev_phase (kDraining or kStopped),
        // so callers can drain/retry and no kStopped inconsistency can persist.
        (void)prev_phase;
        keep->allow_cq_access_.store(true, std::memory_order_seq_cst);
        keep->store_phase_preserve_exposed(BridgePhase::kDraining);
        return ::sluice::cxx::status_from_raw(rc);
    }

    [[nodiscard]] ::sluice::cxx::Status finalize_destroy() noexcept {
        return finalize_destroy_state(state_);
    }

    template <typename CompletionToken>
    auto async_shutdown(CompletionToken&& token) {
        // Integ-R3-B01: phase transition kOpen -> kDraining happens inside run_close_and_quiesce
        // only after CloseCompletionState allocation & strand post succeed.
        return async_close_and_quiesce_impl<true>(std::forward<CompletionToken>(token));
    }

    [[nodiscard]] ::sluice::cxx::Status shutdown() noexcept {
        if (!state_) {
            return ::sluice::cxx::Status::ok();
        }
        // P2-B04: detect same-strand re-entry BEFORE blocking on fut.get()!
        auto strand_opt = state_->copy_strand();
        if (strand_opt.has_value() && strand_opt->running_in_this_thread()) {
            return ::sluice::cxx::Status{::sluice::cxx::Error::would_deadlock};
        }
        const BridgePhase ph0 = state_->load_phase(std::memory_order_seq_cst);
        if (ph0 == BridgePhase::kDestroyed) {
            return ::sluice::cxx::Status::ok();
        }
        if (ph0 == BridgePhase::kDestroying) {
            return ::sluice::cxx::Status{::sluice::cxx::Error::busy};
        }
        if (ph0 != BridgePhase::kStopped) {
            try {
                auto prom = std::make_shared<std::promise<std::error_code>>();
                auto fut = prom->get_future();
                // P1-R2-B01: non-copyable PromiseGuard constructed directly in-place via
                // make_shared<PromiseGuard>(prom) so no temporary destructs and sets NO_MEM.
                struct PromiseGuard {
                    std::shared_ptr<std::promise<std::error_code>> p;
                    std::atomic<bool> done{false};
                    explicit PromiseGuard(std::shared_ptr<std::promise<std::error_code>> pr) noexcept
                        : p(std::move(pr)) {}
                    PromiseGuard(const PromiseGuard&) = delete;
                    PromiseGuard& operator=(const PromiseGuard&) = delete;
                    PromiseGuard(PromiseGuard&&) = delete;
                    PromiseGuard& operator=(PromiseGuard&&) = delete;
                    void fulfill(std::error_code ec) noexcept {
                        if (!done.exchange(true, std::memory_order_acq_rel) && p) {
                            try {
                                p->set_value(ec);
                            } catch (...) {
                            }
                        }
                    }
                    ~PromiseGuard() noexcept {
                        if (!done.exchange(true, std::memory_order_acq_rel) && p) {
                            try {
                                p->set_value(::sluice::asio::make_error_code(SLC_ERR_NO_MEM));
                            } catch (...) {
                            }
                        }
                    }
                };
                auto pg = std::make_shared<PromiseGuard>(prom);
                async_close_and_quiesce_impl<true>(
                    [pg = std::move(pg)](std::error_code ec) mutable {
                        pg->fulfill(ec);
                    });
                const std::error_code ec = fut.get();
                if (!ec) {
                    return ::sluice::cxx::Status::ok();
                }
                // integ-R6-B01: NEVER call finalize_destroy_state(state_, true) from an
                // external thread while phase is open kDraining (could race with a concurrent
                // async_shutdown() close_body holding cq_h on the strand). Return the exact
                // error (including SLC_ERR_WOULD_DEADLOCK) directly.
                return ::sluice::cxx::status_from_raw(to_slc_err(ec));
            } catch (const ::asio::system_error& e) {
                // integ-M02: preserve first-hop silent-drop SLC_ERR_INTERNAL (do not report NO_MEM);
                // if bridge concurrently reached kDestroyed before initiation read ex_, return OK.
                if (state_->load_phase(std::memory_order_seq_cst) == BridgePhase::kDestroyed) {
                    return ::sluice::cxx::Status::ok();
                }
                const slc_err_t rc = to_slc_err(e.code());
                return ::sluice::cxx::status_from_raw(rc != SLC_OK ? rc : SLC_ERR_INTERNAL);
            } catch (const std::bad_alloc&) {
                return ::sluice::cxx::Status{::sluice::cxx::Error::no_mem};
            } catch (...) {
                return ::sluice::cxx::Status{::sluice::cxx::Error::internal};
            }
        }
        return finalize_destroy_state(state_);
    }

    [[nodiscard]] uint64_t wake_fn_calls() const noexcept {
        return state_ ? state_->wake_fn_calls_.load(std::memory_order_relaxed) : 0u;
    }
    [[nodiscard]] uint64_t cq_drain_calls() const noexcept {
        return state_ ? state_->cq_drain_calls_.load(std::memory_order_relaxed) : 0u;
    }
    [[nodiscard]] uint64_t timer_rearm_attempts() const noexcept {
        return state_ ? state_->timer_rearm_attempts_.load(std::memory_order_relaxed) : 0u;
    }
    [[nodiscard]] uint64_t timer_rearm_failures() const noexcept {
        return state_ ? state_->timer_rearm_failures_.load(std::memory_order_relaxed) : 0u;
    }
    [[nodiscard]] uint64_t pump_stall_events() const noexcept {
        return state_ ? state_->pump_stall_events_.load(std::memory_order_relaxed) : 0u;
    }
    [[nodiscard]] uint64_t close_delivery_failures() const noexcept {
        return state_ ? state_->close_delivery_failures_.load(std::memory_order_relaxed) : 0u;
    }

private:
    template <typename OutElem>
    std::size_t drain_undelivered_impl(::sluice::cxx::Span<OutElem> out_buf) noexcept {
        if (!state_ || state_->mode_ != CqBridgeMode::batch_wait || out_buf.empty()) {
            return 0u;
        }
        auto st = state_;
        std::size_t copied = 0u;
        std::lock_guard<std::mutex> lk(st->undelivered_mu_);
        while (copied < out_buf.size() && st->undelivered_list_ != nullptr) {
            detail::StagedBatch* node = st->undelivered_list_;
            while (copied < out_buf.size() && node->cursor < node->count) {
                if constexpr (std::is_same_v<OutElem, ::sluice::cxx::CqEvent>) {
                    out_buf[copied++] = ::sluice::cxx::CqEvent::adopt_raw(node->events[node->cursor++]);
                } else {
                    out_buf[copied++] = node->events[node->cursor++];
                }
            }
            if (node->cursor == node->count) {
                st->undelivered_list_ = node->next;
                node->next = nullptr;
                st->release_staged_node(node);
            }
        }
        if (copied > 0u) {
            st->undelivered_count_.fetch_sub(copied, std::memory_order_acq_rel);
        }
        return copied;
    }

    template <typename OutElem, typename ResultT, typename Handler, typename TrackedEx>
    static void run_wait_batch(std::shared_ptr<BridgeState> st,
                               ::sluice::cxx::Span<OutElem> out_buf,
                               Handler&& handler,
                               TrackedEx tracked_ex,
                               detail::TrackedOpGuard op_guard) {
        using HandlerT = std::decay_t<Handler>;
        using WaiterImpl = PendingBatchWaiterImpl<OutElem, ResultT, HandlerT, TrackedEx>;
        auto post_ex = ::sluice::asio::detail::pre_resolve_post_ex(tracked_ex);
        auto slot = ::asio::get_associated_cancellation_slot(handler);
        auto h_alloc = ::asio::get_associated_allocator(handler);

        if (out_buf.empty()) {
            auto w = st->batch_pools_->template alloc_waiter<WaiterImpl>(
                h_alloc,
                out_buf, 0u, /*armed=*/false, BatchCancelRef{},
                StagedBatchPtr{nullptr, StagedBatchDeleter{st->batch_pools_}},
                std::move(tracked_ex), std::move(post_ex), std::move(op_guard),
                std::move(slot), h_alloc, std::forward<Handler>(handler));
            PendingBatchWaiterBase::dispatch_error(
                std::move(w), ::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG));
            return;
        }

        // P2-B07: allocate StagedBatch, BatchCancelState, and PendingBatchWaiterImpl from
        // pre-allocated BridgeState pools (0 heap allocs in steady-state consecutive batch_wait
        // for waiters <= 1024 bytes; oversized waiters route through HandlerAlloc).
        StagedBatchPtr pre_batch = st->alloc_staged_batch();
        pre_batch->cap = std::min<std::size_t>(st->dispatch_batch_size_, out_buf.size());

        const uint64_t wgen = st->next_waiter_gen_.fetch_add(1u, std::memory_order_relaxed);
        BatchCancelRef cancel_state{};
        bool slot_armed = false;

        // P1-R2-M02: rollback guard ensures that if alloc_waiter or ::asio::post throws,
        // our newly installed BatchCancelProxy is removed so BridgeState/pool slot is never pinned.
        struct BatchSlotRollbackGuard {
            decltype(slot)* slot_ptr = nullptr;
            BatchCancelRef* cs_ptr = nullptr;
            bool active = false;
            ~BatchSlotRollbackGuard() noexcept {
                if (active && slot_ptr != nullptr && cs_ptr != nullptr && *cs_ptr &&
                    (*cs_ptr)->slot_installed.load(std::memory_order_acquire) &&
                    slot_ptr->is_connected()) {
                    slot_ptr->clear();
                }
            }
        } slot_rb{&slot, &cancel_state, false};

        if (slot.is_connected()) {
            cancel_state = st->batch_pools_->alloc_cancel_state();
            struct BatchCancelProxy {
                std::shared_ptr<BridgeState> st;
                BatchCancelRef cs;
                uint64_t wgen;
                bool is_slot_owner = false;

                BatchCancelProxy(std::shared_ptr<BridgeState> s, BatchCancelRef c, uint64_t g) noexcept
                    : st(std::move(s)), cs(std::move(c)), wgen(g), is_slot_owner(static_cast<bool>(cs)) {
                    if (cs) {
                        cs->slot_installed.store(true, std::memory_order_release);
                    }
                }
                BatchCancelProxy(const BatchCancelProxy& o) noexcept
                    : st(o.st), cs(o.cs), wgen(o.wgen), is_slot_owner(false) {}
                BatchCancelProxy(BatchCancelProxy&& o) noexcept
                    : st(std::move(o.st)), cs(std::move(o.cs)), wgen(o.wgen),
                      is_slot_owner(std::exchange(o.is_slot_owner, false)) {}
                BatchCancelProxy& operator=(const BatchCancelProxy&) = delete;
                BatchCancelProxy& operator=(BatchCancelProxy&&) = delete;
                ~BatchCancelProxy() noexcept {
                    if (is_slot_owner && cs) {
                        cs->slot_installed.store(false, std::memory_order_release);
                    }
                }

                void operator()(::asio::cancellation_type_t type) const noexcept {
                    if (type == ::asio::cancellation_type::none || !cs) {
                        return;
                    }
                    // P1b-R3-B2: snapshot members into locals BEFORE publishing cancelled=true
                    // so `this` is never read after another thread can observe cancellation.
                    auto local_st = st;
                    auto local_cs = cs;
                    const uint64_t local_wgen = wgen;
                    local_cs->cancelled.store(true, std::memory_order_release);
                    auto strand_opt = local_st->copy_strand();
                    if (!strand_opt.has_value()) {
                        return;
                    }
                    try {
#if defined(SLUICE_ENABLE_TEST_HOOKS)
                        if (detail::test_cq_bridge_fail_next_cancel_post().exchange(
                                false, std::memory_order_acq_rel)) {
                            throw std::bad_alloc();
                        }
#endif
                        auto st_for_flag = local_st;
                        ::sluice::asio::detail::post_or_execute(*strand_opt, [st = std::move(local_st), wgen = local_wgen]() {
                            st->ever_armed_or_posted_.store(true, std::memory_order_seq_cst);
                            if (st->pending_batch_waiter_.has_value() &&
                                (*st->pending_batch_waiter_)->waiter_gen == wgen) {
                                auto waiter = std::move(*st->pending_batch_waiter_);
                                st->pending_batch_waiter_.reset();
                                st->pending_batch_waiter_active_.store(false, std::memory_order_seq_cst);
                                st->reconcile_pump_after_drain_on_strand(PumpCaller::external_pump, 0u);
                                PendingBatchWaiterBase::dispatch_error(
                                    std::move(waiter), ::sluice::asio::make_error_code(SLC_ERR_CANCELLED));
                            }
                        });
                        st_for_flag->ever_armed_or_posted_.store(true, std::memory_order_seq_cst);
                    } catch (...) {
                        // P2-M02: drain_on_strand() checks cancel_state->cancelled on next
                        // timer tick or trigger_pump() so the waiter is never stranded.
                    }
                }
            };
            slot.assign(BatchCancelProxy{st, cancel_state, wgen});
            slot_armed = true;
            slot_rb.active = true;
        }

        WaiterPtr waiter_ptr = st->batch_pools_->template alloc_waiter<WaiterImpl>(
            h_alloc,
            out_buf, wgen, slot_armed, cancel_state, std::move(pre_batch),
            std::move(tracked_ex), std::move(post_ex), std::move(op_guard),
            slot, h_alloc, std::forward<Handler>(handler));

        auto strand_opt = st->copy_strand();
        if (!strand_opt.has_value()) {
            slot_rb.active = false;
            PendingBatchWaiterBase::dispatch_error(
                std::move(waiter_ptr), ::sluice::asio::make_error_code(SLC_ERR_ENGINE_CLOSING));
            return;
        }

        struct RegisterClosure {
            using allocator_type = detail::TimerSlotAlloc<char, 2u, 512u>;

            std::shared_ptr<BridgeState> st;
            WaiterPtr waiter;
            allocator_type alloc;

            RegisterClosure(std::shared_ptr<BridgeState> s, WaiterPtr w, allocator_type a) noexcept
                : st(std::move(s)), waiter(std::move(w)), alloc(a) {}
            RegisterClosure(RegisterClosure&&) noexcept = default;
            RegisterClosure(const RegisterClosure&) = delete;
            RegisterClosure& operator=(const RegisterClosure&) = delete;
            RegisterClosure& operator=(RegisterClosure&&) = delete;

            ~RegisterClosure() noexcept {
                if (waiter && st &&
                    detail::tls_post_active_op() == static_cast<void*>(st.get()) &&
                    detail::tls_post_rollback_slot() != nullptr) {
                    *(detail::tls_post_rollback_slot()) = static_cast<void*>(st.get());
                }
            }

            allocator_type get_allocator() const noexcept { return alloc; }

            void operator()() {
                st->ever_armed_or_posted_.store(true, std::memory_order_seq_cst);
                // Step 1: check closing/stopped BEFORE touching CQ, undelivered_list_, drain, or timer!
                const BridgePhase ph = st->load_phase(std::memory_order_seq_cst);
                if (!st->allow_cq_access_.load(std::memory_order_acquire) ||
                    ph == BridgePhase::kStopped || ph == BridgePhase::kDestroying ||
                    ph == BridgePhase::kDestroyed) {
                    PendingBatchWaiterBase::dispatch_error(
                        std::move(waiter), ::sluice::asio::make_error_code(SLC_ERR_ENGINE_CLOSING));
                    return;
                }
                if (waiter->cancel_state && waiter->cancel_state->cancelled.load(std::memory_order_acquire)) {
                    PendingBatchWaiterBase::dispatch_error(
                        std::move(waiter), ::sluice::asio::make_error_code(SLC_ERR_CANCELLED));
                    return;
                }
                if (st->pending_batch_waiter_.has_value()) {
                    PendingBatchWaiterBase::dispatch_error(
                        std::move(waiter), ::sluice::asio::make_error_code(SLC_ERR_BUSY));
                    return;
                }

                // Step 2: check undelivered_list_ first (no L0 slc_cq_drain).
                StagedBatchPtr delivery_batch{nullptr, StagedBatchDeleter{st->batch_pools_}};
                {
                    std::lock_guard<std::mutex> lk(st->undelivered_mu_);
                    if (detail::StagedBatch* node_raw = st->undelivered_list_) {
                        const std::size_t rem = node_raw->count - node_raw->cursor;
                        if (rem <= waiter->pre_batch->cap) {
                            st->undelivered_list_ = node_raw->next;
                            StagedBatchPtr node = st->adopt_staged_node(node_raw);
                            node->next = nullptr;
                            const bool has_more = (st->undelivered_list_ != nullptr) || st->pending_more_;
                            if (has_more) {
                                node->drain_flags |= SLC_CQ_FLAG_MORE;
                            }
                            delivery_batch = std::move(node);
                        } else {
                            const std::size_t k = waiter->pre_batch->cap;
                            for (std::size_t i = 0u; i < k; ++i) {
                                waiter->pre_batch->events[i] = node_raw->events[node_raw->cursor + i];
                            }
                            waiter->pre_batch->cursor = 0u;
                            waiter->pre_batch->count = k;
                            waiter->pre_batch->drain_flags = SLC_CQ_FLAG_MORE;
                            node_raw->cursor += k;
                            delivery_batch = std::move(waiter->pre_batch);
                        }
                    }
                }
                if (delivery_batch) {
                    PendingBatchWaiterBase::dispatch_batch(
                        std::move(waiter), st, std::move(delivery_batch));
                    return;
                }

                // Step 3 (P2-B01): park waiter FIRST so slc_cq_drain NEVER runs without an active waiter!
                st->pending_batch_waiter_.emplace(std::move(waiter));
                st->pending_batch_waiter_active_.store(true, std::memory_order_seq_cst);
                st->wake_flag_.store(false, std::memory_order_seq_cst);
                st->drain_on_strand();
                if (!st->pending_batch_waiter_.has_value()) {
                    return; // Immediately satisfied and delivered!
                }

                // Step 4: still parked -> arm fallback_timer_ synchronously.
                auto strand_opt2 = st->copy_strand();
                if (!strand_opt2.has_value()) {
                    auto w = std::move(*st->pending_batch_waiter_);
                    st->pending_batch_waiter_.reset();
                    st->pending_batch_waiter_active_.store(false, std::memory_order_seq_cst);
                    PendingBatchWaiterBase::dispatch_error(
                        std::move(w), ::sluice::asio::make_error_code(SLC_ERR_ENGINE_CLOSING));
                    return;
                }
                WaiterPtr arm_fail_waiter{nullptr, WaiterDeleter{}};
                {
                    std::lock_guard<std::mutex> lk(st->timer_mu_);
                    if (!st->timer_armed_) {
                        try {
                            st->arm_timer_once_locked(*strand_opt2, /*is_initial_arm=*/true);
                        } catch (...) {
                            arm_fail_waiter = std::move(*st->pending_batch_waiter_);
                            st->pending_batch_waiter_.reset();
                            st->pending_batch_waiter_active_.store(false, std::memory_order_seq_cst);
                        }
                    }
                }
                if (arm_fail_waiter) {
                    // P1-R2-N01: deliver outside timer_mu_.
                    PendingBatchWaiterBase::dispatch_error(
                        std::move(arm_fail_waiter), ::sluice::asio::make_error_code(SLC_ERR_NO_MEM));
                    return;
                }
                if (st->wake_flag_.load(std::memory_order_seq_cst)) {
                    st->drain_on_strand();
                }
            }
        };

        auto reg_alloc = detail::TimerSlotAlloc<char, 2u, 512u>(&st->batch_pools_->register_post_pool, 0u);
        void* reg_rb = nullptr;
        {
            detail::ScopedPostRollback rb_scope(static_cast<void*>(st.get()), &reg_rb);
            ::sluice::asio::detail::post_or_execute(*strand_opt, RegisterClosure(st, std::move(waiter_ptr), reg_alloc));
        }
        if (reg_rb != nullptr) {
            throw ::asio::system_error(
                ::sluice::asio::make_error_code(SLC_ERR_INTERNAL),
                "sluice::asio::basic_cq_asio_bridge: bridge strand silently rejected batch wait post");
        }
        slot_rb.active = false;
        st->ever_armed_or_posted_.store(true, std::memory_order_seq_cst);
    }

    template <typename OutElem, typename ResultT>
    struct WaitBatchInitiation {
        std::shared_ptr<BridgeState> st;
        ::sluice::cxx::Span<OutElem> out_buf;

        template <typename Handler>
        void operator()(Handler&& handler) const {
            if (!st || st->mode_ != CqBridgeMode::batch_wait) {
                throw ::asio::system_error(::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG),
                                           "sluice::asio::basic_cq_asio_bridge: async_wait_batch requires valid batch_wait bridge");
            }
            using BoundEx = ::asio::associated_executor_t<std::decay_t<Handler>, detail::NoBoundExecutorTag>;
            if constexpr (!std::is_same_v<BoundEx, detail::NoBoundExecutorTag>) {
                auto assoc_ex = ::asio::get_associated_executor(handler, detail::NoBoundExecutorTag{});
                const auto dom = detail::classify_executor_domain(assoc_ex, nullptr, false);
                if (dom.rc != SLC_OK) {
                    throw ::asio::system_error(::sluice::asio::make_error_code(dom.rc),
                                               "sluice::asio::basic_cq_asio_bridge: invalid bound executor");
                }
                if (dom.is_sluice) {
                    using VerifiedEx = std::decay_t<decltype(detail::make_tracked_ex(
                        std::move(assoc_ex), std::declval<slc_engine_t>(), std::declval<bool*>()))>;
                    using PostEx = std::decay_t<decltype(
                        ::sluice::asio::detail::pre_resolve_post_ex(std::declval<const VerifiedEx&>()))>;
                    if constexpr (!std::is_nothrow_move_constructible_v<BoundEx> ||
                                  !std::is_nothrow_move_constructible_v<VerifiedEx> ||
                                  !std::is_nothrow_move_constructible_v<PostEx>) {
                        throw ::asio::system_error(::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG),
                                                   "sluice::asio: executor must be nothrow movable");
                    } else {
                        const slc_err_t trc = slc_engine_track_op_begin(dom.engine);
                        if (trc != SLC_OK) {
                            throw ::asio::system_error(::sluice::asio::make_error_code(trc),
                                                       "sluice::asio: target engine closing");
                        }
                        detail::TrackedOpGuard guard(dom.engine);
                        bool cloned = false;
                        VerifiedEx tex = detail::make_tracked_ex(std::move(assoc_ex), dom.engine, &cloned);
                        if (!detail::verify_tracked_sluice_work(tex, dom.engine, cloned)) {
                            guard.reset();
                            throw ::asio::system_error(::sluice::asio::make_error_code(SLC_ERR_ENGINE_CLOSING),
                                                       "sluice::asio: tracked work clone failed");
                        }
                        run_wait_batch<OutElem, ResultT>(
                            st, out_buf, std::forward<Handler>(handler), std::move(tex), std::move(guard));
                    }
                } else {
                    using VerifiedEx = std::decay_t<decltype(::sluice::asio::detail::prefer_tracked_or_identity(std::move(assoc_ex)))>;
                    using PostEx = std::decay_t<decltype(
                        ::sluice::asio::detail::pre_resolve_post_ex(std::declval<const VerifiedEx&>()))>;
                    if constexpr (!std::is_nothrow_move_constructible_v<BoundEx> ||
                                  !std::is_nothrow_move_constructible_v<VerifiedEx> ||
                                  !std::is_nothrow_move_constructible_v<PostEx>) {
                        throw ::asio::system_error(::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG),
                                                   "sluice::asio: executor must be nothrow movable");
                    } else {
                        VerifiedEx tex = ::sluice::asio::detail::prefer_tracked_or_identity(std::move(assoc_ex));
                        run_wait_batch<OutElem, ResultT>(
                            st, out_buf, std::forward<Handler>(handler), std::move(tex), detail::TrackedOpGuard{});
                    }
                }
            } else {
                auto ex_opt = st->copy_ex();
                if (!ex_opt.has_value()) {
                    throw ::asio::system_error(::sluice::asio::make_error_code(SLC_ERR_ENGINE_CLOSING),
                                               "sluice::asio::basic_cq_asio_bridge: bridge destroyed");
                }
                auto tex = ::sluice::asio::detail::prefer_tracked_or_identity(std::move(*ex_opt));
                run_wait_batch<OutElem, ResultT>(
                    st, out_buf, std::forward<Handler>(handler), std::move(tex), detail::TrackedOpGuard{});
            }
        }
    };

    template <typename OutElem, typename ResultT, typename VerifiedEx>
    struct OneShotBridgeBatchInitiation {
        std::shared_ptr<BridgeState> st;
        ::sluice::cxx::Span<OutElem> out_buf;
        detail::TrackedOpGuard pre_guard;
        VerifiedEx pre_tracked_ex;

        OneShotBridgeBatchInitiation(std::shared_ptr<BridgeState> s,
                                     ::sluice::cxx::Span<OutElem> buf,
                                     detail::TrackedOpGuard g,
                                     VerifiedEx tex)
            : st(std::move(s)),
              out_buf(buf),
              pre_guard(std::move(g)),
              pre_tracked_ex(std::move(tex)) {}

        OneShotBridgeBatchInitiation(const OneShotBridgeBatchInitiation&) = delete;
        OneShotBridgeBatchInitiation& operator=(const OneShotBridgeBatchInitiation&) = delete;
        OneShotBridgeBatchInitiation(OneShotBridgeBatchInitiation&&) = default;
        OneShotBridgeBatchInitiation& operator=(OneShotBridgeBatchInitiation&&) = default;

        template <typename Handler>
        void operator()(Handler&& handler) && {
            run_wait_batch<OutElem, ResultT>(
                std::move(st), out_buf, std::forward<Handler>(handler),
                std::move(pre_tracked_ex), std::move(pre_guard));
        }
    };

    template <typename OutElem, typename ResultT, typename CompletionToken>
    auto async_wait_batch_impl(::sluice::cxx::Span<OutElem> out_buf, CompletionToken&& token) {
        using Sig = void(std::error_code, ResultT);
#if defined(ASIO_HAS_CO_AWAIT)
        using InitRet = decltype(::asio::async_initiate<CompletionToken, Sig>(
            std::declval<WaitBatchInitiation<OutElem, ResultT>>(), token));
        if constexpr (detail::is_asio_awaitable<InitRet>::value) {
            slc_err_t pre_rc = SLC_OK;
            if (!state_ || state_->mode_ != CqBridgeMode::batch_wait) {
                pre_rc = SLC_ERR_INVALID_ARG;
            } else if (!state_->copy_ex().has_value()) {
                pre_rc = SLC_ERR_ENGINE_CLOSING;
            }
            auto st = state_;
            auto make_os = [st = std::move(st), out_buf](detail::TrackedOpGuard g, auto tex) {
                using VEx = std::decay_t<decltype(tex)>;
                return OneShotBridgeBatchInitiation<OutElem, ResultT, VEx>(
                    st, out_buf, std::move(g), std::move(tex));
            };
            // P2-B05 & P2-B06: pass NoBoundExecutorTag (no default-constructed executor_type,
            // and unbound coroutines resume on this_coro::executor).
            return detail::awaitable_ex_coro<InitRet, Sig>(
                pre_rc, nullptr, false, detail::NoBoundExecutorTag{},
                std::move(make_os), std::forward<CompletionToken>(token));
        } else {
            return ::asio::async_initiate<CompletionToken, Sig>(
                WaitBatchInitiation<OutElem, ResultT>{state_, out_buf}, token);
        }
#else
        return ::asio::async_initiate<CompletionToken, Sig>(
            WaitBatchInitiation<OutElem, ResultT>{state_, out_buf}, token);
#endif
    }

    template <bool DoFinalize, typename Handler, typename TrackedEx>
    static void run_close_and_quiesce(std::shared_ptr<BridgeState> st,
                                      Handler&& handler,
                                      TrackedEx tracked_ex,
                                      detail::TrackedOpGuard op_guard) {
        constexpr bool do_finalize = DoFinalize;
        using HandlerT = std::decay_t<Handler>;
        using HandlerAlloc = ::asio::associated_allocator_t<HandlerT>;
        auto h_alloc = ::asio::get_associated_allocator(handler);

        // Integ-M-01 + Integ-R3-B01 + integ-I-B01:
        // Pre-allocate close completion state BEFORE transitioning phase_ kOpen -> kDraining.
        // If allocation or strand post throws, phase_ stays kOpen and ever_armed_or_posted_ is
        // NOT set (p1b-R4-03). Once accepted, deliver_err uses two-level delivery on the SAME
        // target executor (HandlerAlloc -> std::allocator<void> fallback), both guarded against
        // silent execute() rejection; if both fail (double OOM / permanently rejecting executor),
        // records close_delivery_failures_ and safely releases resources without blocking threads
        // (see KNOWN_LIMITATIONS.md).
#if defined(SLUICE_ENABLE_TEST_HOOKS)
        if (detail::test_cq_bridge_fail_next_close_alloc().exchange(false, std::memory_order_acq_rel)) {
            throw std::bad_alloc();
        }
#endif
        struct CloseCompletionState {
            TrackedEx tex;
            detail::TrackedOpGuard guard;
            HandlerAlloc alloc;
            HandlerT h;
            CloseCompletionState(TrackedEx t, detail::TrackedOpGuard g,
                                 HandlerAlloc a, HandlerT fn)
                : tex(std::move(t)), guard(std::move(g)),
                  alloc(std::move(a)), h(std::move(fn)) {}
        };
        auto cstate = std::make_shared<CloseCompletionState>(
            std::move(tracked_ex), std::move(op_guard),
            std::move(h_alloc), std::forward<Handler>(handler));

        struct CloseDone {
            using allocator_type = detail::asio_post_alloc_t<HandlerAlloc>;
            std::shared_ptr<CloseCompletionState> cs;
            std::error_code ec;
            CloseDone(std::shared_ptr<CloseCompletionState> c, std::error_code e) noexcept
                : cs(std::move(c)), ec(e) {}
            CloseDone(CloseDone&&) noexcept = default;
            CloseDone(const CloseDone&) = delete;
            CloseDone& operator=(const CloseDone&) = delete;
            CloseDone& operator=(CloseDone&&) = delete;
            ~CloseDone() noexcept {
                if (cs &&
                    detail::tls_post_active_op() == static_cast<void*>(cs.get()) &&
                    detail::tls_post_rollback_slot() != nullptr) {
                    *(detail::tls_post_rollback_slot()) = static_cast<void*>(cs.get());
                }
            }
            allocator_type get_allocator() const noexcept { return detail::to_asio_post_alloc(cs->alloc); }
            void operator()() {
                auto local_cs = std::move(cs);
                auto ltex = std::move(local_cs->tex);
                auto lguard = std::move(local_cs->guard);
                auto lh = std::move(local_cs->h);
                local_cs.reset();
                std::move(lh)(ec);
                (void)ltex;
                (void)lguard;
            }
        };

        // integ-R6-B03: Immediate completions with no strand first-hop (!st, kDestroyed,
        // kDestroying, kStopped, !strand_opt) follow §8 immediate contract: propagate any
        // first-attempt post exception or synchronous silent rejection (SLC_ERR_INTERNAL)
        // directly to the caller without retrying or swallowing via noexcept pending delivery.
        auto deliver_immediate = [&](const std::error_code& ec) {
            void* rb = nullptr;
            {
                detail::ScopedPostRollback rb_scope(static_cast<void*>(cstate.get()), &rb);
#if defined(SLUICE_ENABLE_TEST_HOOKS)
                if (detail::consume_test_fail_next_op_post() ||
                    detail::consume_test_fail_close_delivery()) {
                    throw std::bad_alloc();
                }
#endif
                auto ex = cstate->tex;
                ::sluice::asio::detail::post_or_execute(std::move(ex), CloseDone{cstate, ec});
            }
            if (rb != nullptr) {
                throw ::asio::system_error(
                    ::sluice::asio::make_error_code(SLC_ERR_INTERNAL),
                    "sluice::asio::basic_cq_asio_bridge: target executor silently rejected immediate close post");
            }
            cstate.reset();
        };

        if (!st) {
            deliver_immediate(std::error_code{});
            return;
        }
        const BridgePhase ph0 = st->load_phase(std::memory_order_seq_cst);
        if (ph0 == BridgePhase::kDestroyed) {
            deliver_immediate(std::error_code{});
            return;
        }
        if (ph0 == BridgePhase::kDestroying) {
            deliver_immediate(::sluice::asio::make_error_code(SLC_ERR_BUSY));
            return;
        }
        if (ph0 == BridgePhase::kStopped) {
            if (do_finalize) {
                auto fst = finalize_destroy_state(st);
                deliver_immediate(fst.has_value() ? std::error_code{}
                                                  : ::sluice::asio::make_error_code(fst.error()));
            } else {
                deliver_immediate(std::error_code{});
            }
            return;
        }

        auto strand_opt = st->copy_strand();
        if (!strand_opt.has_value()) {
            deliver_immediate(std::error_code{});
            return;
        }

        auto deliver_err = [st, cstate = std::move(cstate)](const std::error_code& ec) mutable noexcept {
            if (!cstate) {
                return;
            }
            struct CloseDoneDefaultAlloc {
                using allocator_type = std::allocator<void>;
                std::shared_ptr<CloseCompletionState> cs;
                std::error_code ec;
                CloseDoneDefaultAlloc(std::shared_ptr<CloseCompletionState> c, std::error_code e) noexcept
                    : cs(std::move(c)), ec(e) {}
                CloseDoneDefaultAlloc(CloseDoneDefaultAlloc&&) noexcept = default;
                CloseDoneDefaultAlloc(const CloseDoneDefaultAlloc&) = delete;
                CloseDoneDefaultAlloc& operator=(const CloseDoneDefaultAlloc&) = delete;
                CloseDoneDefaultAlloc& operator=(CloseDoneDefaultAlloc&&) = delete;
                ~CloseDoneDefaultAlloc() noexcept {
                    if (cs &&
                        detail::tls_post_active_op() == static_cast<void*>(cs.get()) &&
                        detail::tls_post_rollback_slot() != nullptr) {
                        *(detail::tls_post_rollback_slot()) = static_cast<void*>(cs.get());
                    }
                }
                allocator_type get_allocator() const noexcept { return {}; }
                void operator()() {
                    auto local_cs = std::move(cs);
                    auto ltex = std::move(local_cs->tex);
                    auto lguard = std::move(local_cs->guard);
                    auto lh = std::move(local_cs->h);
                    local_cs.reset();
                    std::move(lh)(ec);
                    (void)ltex;
                    (void)lguard;
                }
            };

            void* rb1 = nullptr;
            bool posted = false;
            {
                detail::ScopedPostRollback rb_scope(static_cast<void*>(cstate.get()), &rb1);
                try {
#if defined(SLUICE_ENABLE_TEST_HOOKS)
                    if (detail::consume_test_fail_next_op_post() ||
                        detail::consume_test_fail_close_delivery()) {
                        throw std::bad_alloc();
                    }
#endif
                    auto ex = cstate->tex;
                    ::sluice::asio::detail::post_or_execute(std::move(ex), CloseDone{cstate, ec});
                    posted = true;
                } catch (...) {
                    posted = false;
                }
            }
            if (posted && rb1 == nullptr) {
                cstate.reset();
                return;
            }

            void* rb2 = nullptr;
            bool retry_posted = false;
            {
                detail::ScopedPostRollback rb_scope2(static_cast<void*>(cstate.get()), &rb2);
                try {
#if defined(SLUICE_ENABLE_TEST_HOOKS)
                    if (detail::consume_test_fail_close_delivery()) {
                        throw std::bad_alloc();
                    }
#endif
                    if constexpr (::asio::can_prefer_v<const TrackedEx&, ::asio::execution::allocator_t<void>>) {
                        auto ex_def = ::asio::prefer(cstate->tex, ::asio::execution::allocator);
                        ::sluice::asio::detail::post_or_execute(std::move(ex_def), CloseDoneDefaultAlloc{cstate, ec});
                    } else {
                        auto ex2 = cstate->tex;
                        ::sluice::asio::detail::post_or_execute(std::move(ex2), CloseDoneDefaultAlloc{cstate, ec});
                    }
                    retry_posted = true;
                } catch (...) {
                    retry_posted = false;
                }
            }
            if (!retry_posted || rb2 != nullptr) {
                if (st) {
                    st->close_delivery_failures_.fetch_add(1u, std::memory_order_relaxed);
                }
            }
            cstate.reset();
        };

        // P2-B02 + integ-B3: capture std::shared_ptr<BridgeState> st by value, NEVER raw `this`,
        // and guard first-hop strand post against silent execute() rejection.
        auto close_body = [st, deliver = std::move(deliver_err)]() mutable {
            st->ever_armed_or_posted_.store(true, std::memory_order_seq_cst);
            // Integ-R3-B01: commit kOpen -> kDraining once close is actually accepted on strand.
            (void)st->transition_open_to_draining();

            const BridgePhase ph = st->load_phase(std::memory_order_seq_cst);
            if (ph == BridgePhase::kDestroyed) {
                deliver(std::error_code{});
                return;
            }
            if (ph == BridgePhase::kDestroying) {
                deliver(::sluice::asio::make_error_code(SLC_ERR_BUSY));
                return;
            }
            if (ph == BridgePhase::kStopped) {
                if (do_finalize) {
                    auto fst = finalize_destroy_state(st);
                    deliver(fst.has_value() ? std::error_code{}
                                            : ::sluice::asio::make_error_code(fst.error()));
                } else {
                    deliver(std::error_code{});
                }
                return;
            }

            // Step 1: drain op_dispatch or check batch_wait active waiter / undelivered / pending_more_.
            if (st->mode_ == CqBridgeMode::op_dispatch) {
                st->drain_on_strand();
                st->reconcile_pump_after_drain_on_strand(PumpCaller::external_pump, 0u);
            } else {
                if (st->pending_batch_waiter_.has_value()) {
                    st->drain_on_strand();
                }
                // p1b-R4-02 + SLUICE_1.9 exact quiesce:
                // - Always honor undelivered_count_.
                // - For non-finalizing quiesce (!do_finalize), check pending_more_ and cq_wake_dirty_
                //   (never pre-cleared before slc_cq_drain). External L0 bindings attached via native_cq()
                //   are verified exactly by slc_cq_close_and_quiesce() in Step 5.
                if (st->undelivered_count_.load(std::memory_order_seq_cst) > 0u ||
                    (!do_finalize && (st->pending_more_ ||
                                      st->cq_wake_dirty_.load(std::memory_order_seq_cst)))) {
                    deliver(::sluice::asio::make_error_code(SLC_ERR_BUSY));
                    return;
                }
            }

            // Step 2: check all counters == 0.
            if (st->admitting_calls_.load(std::memory_order_seq_cst) > 0u ||
                st->bound_ops_.load(std::memory_order_seq_cst) > 0u ||
                st->undelivered_count_.load(std::memory_order_seq_cst) > 0u) {
                deliver(::sluice::asio::make_error_code(SLC_ERR_BUSY));
                return;
            }

            slc_cq_t cq_h = st->cq_.load(std::memory_order_acquire);

            // Step 3: pre-close drain probe (op_dispatch only; batch_wait NEVER drains without waiter: P2-B01).
            auto probe_op_dispatch = [&]() -> slc_err_t {
                std::array<slc_cq_event_t, detail::kMaxDispatchBatch> evs{};
                uint32_t fl = 0u;
                st->cq_drain_calls_.fetch_add(1u, std::memory_order_relaxed);
                const std::size_t n = slc_cq_drain(cq_h, evs.data(), st->dispatch_batch_size_, &fl);
                for (std::size_t i = 0u; i < n; ++i) {
                    auto* hdr = static_cast<detail::CqOpHeader*>(evs[i].user_ctx);
                    if (hdr != nullptr && hdr->complete_fn != nullptr) {
                        hdr->complete_fn(hdr, evs[i]);
                    }
                }
                if (n > 0u || (fl & (SLC_CQ_FLAG_MORE | SLC_CQ_FLAG_TRANSIENT_EMPTY)) != 0u) {
                    return SLC_ERR_BUSY;
                }
                return SLC_OK;
            };

            if (st->mode_ == CqBridgeMode::op_dispatch) {
                const slc_err_t pre_probe_rc = probe_op_dispatch();
                if (pre_probe_rc != SLC_OK) {
                    deliver(::sluice::asio::make_error_code(pre_probe_rc));
                    return;
                }
            } else {
                // Step 4: complete any pending batch waiter on empty queue with ENGINE_CLOSING.
                if (st->pending_batch_waiter_.has_value()) {
                    auto waiter = std::move(*st->pending_batch_waiter_);
                    st->pending_batch_waiter_.reset();
                    st->pending_batch_waiter_active_.store(false, std::memory_order_seq_cst);
                    PendingBatchWaiterBase::dispatch_error(
                        std::move(waiter), ::sluice::asio::make_error_code(SLC_ERR_ENGINE_CLOSING));
                }
            }

            // Step 5: slc_cq_close (or SLUICE_1.9 exact slc_cq_close_and_quiesce when native_cq exposed).
            const bool native_exposed = st->is_native_cq_exposed(std::memory_order_seq_cst);
            slc_err_t close_rc = SLC_OK;
            if constexpr (!DoFinalize) {
#if defined(SLC_ABI_VERSION_1_9)
                close_rc = native_exposed
                    ? slc_cq_close_and_quiesce(cq_h, nullptr)
                    : slc_cq_close(cq_h);
#else
                close_rc = native_exposed
                    ? SLC_ERR_BUSY
                    : slc_cq_close(cq_h);
#endif
            } else {
                close_rc = slc_cq_close(cq_h);
            }
            if (close_rc != SLC_OK) {
                deliver(::sluice::asio::make_error_code(close_rc));
                return;
            }

            // Step 6: post-close verification.
            if (st->mode_ == CqBridgeMode::op_dispatch) {
                const slc_err_t post_probe_rc = probe_op_dispatch();
                if (post_probe_rc != SLC_OK) {
                    deliver(::sluice::asio::make_error_code(post_probe_rc));
                    return;
                }
            } else if (!do_finalize && (st->pending_more_ ||
                                        st->cq_wake_dirty_.load(std::memory_order_seq_cst))) {
                deliver(::sluice::asio::make_error_code(SLC_ERR_BUSY));
                return;
            }

            // Step 7:
            // - Finalizing close (do_finalize): NEVER publish kStopped before slc_cq_destroy()
            //   succeeds (integ-B2). Transition kDraining -> kDestroying -> (kDestroyed | kDraining).
            // - Non-finalizing close (!do_finalize): linearize kDraining -> kStopped in a SINGLE
            //   atomic CAS on phase_word_ (preserving kExposedBit if exact quiesce succeeded above).
            if (do_finalize) {
                auto fst = finalize_destroy_state(st, /*allow_from_draining=*/true);
                deliver(fst.has_value() ? std::error_code{}
                                        : ::sluice::asio::make_error_code(fst.error()));
                return;
            }

#if defined(SLUICE_ENABLE_TEST_HOOKS)
            if (auto hook = detail::test_cq_bridge_before_stop_cas_hook().exchange(
                    nullptr, std::memory_order_acq_rel)) {
                hook();
            }
#endif
            uint8_t exp_stop = BridgeState::pack_phase(BridgePhase::kDraining, native_exposed);
            const uint8_t dst_stop = BridgeState::pack_phase(BridgePhase::kStopped, native_exposed);
            if (!st->phase_word_.compare_exchange_strong(
                    exp_stop, dst_stop, std::memory_order_seq_cst)) {
                const BridgePhase actual = BridgeState::phase_of(exp_stop);
                if (actual == BridgePhase::kStopped || actual == BridgePhase::kDestroyed) {
                    deliver(std::error_code{});
                } else {
                    // Concurrent native_cq()/cq_ref() won the CAS (set kExposedBit), or
                    // another destroy is active: stay kDraining and report BUSY.
                    deliver(::sluice::asio::make_error_code(SLC_ERR_BUSY));
                }
                return;
            }

            {
                std::lock_guard<std::mutex> lk(st->timer_mu_);
                st->disarm_to_healthy_idle_locked();
                st->fallback_timer_.reset();
            }
            st->allow_cq_access_.store(false, std::memory_order_seq_cst);
            deliver(std::error_code{});
        };

        using BodyT = decltype(close_body);
        struct CloseHopClosure {
            void* tag = nullptr;
            BodyT body;
            bool armed = true;

            CloseHopClosure(void* t, BodyT b) noexcept
                : tag(t), body(std::move(b)), armed(true) {}
            CloseHopClosure(CloseHopClosure&& o) noexcept
                : tag(o.tag), body(std::move(o.body)), armed(std::exchange(o.armed, false)) {}
            CloseHopClosure(const CloseHopClosure&) = delete;
            CloseHopClosure& operator=(const CloseHopClosure&) = delete;
            CloseHopClosure& operator=(CloseHopClosure&&) = delete;
            ~CloseHopClosure() noexcept {
                if (armed && tag != nullptr &&
                    detail::tls_post_active_op() == tag &&
                    detail::tls_post_rollback_slot() != nullptr) {
                    *(detail::tls_post_rollback_slot()) = tag;
                }
            }
            void operator()() {
                armed = false;
                body();
            }
        };

        void* hop_rb = nullptr;
        {
            detail::ScopedPostRollback hop_scope(static_cast<void*>(st.get()), &hop_rb);
            ::sluice::asio::detail::post_or_execute(*strand_opt, CloseHopClosure(static_cast<void*>(st.get()), std::move(close_body)));
        }
        if (hop_rb != nullptr) {
            // integ-B3: bridge strand silently rejected close first-hop post -> do NOT mark
            // ever_armed_or_posted_ or transition kOpen -> kDraining.
            throw ::asio::system_error(
                ::sluice::asio::make_error_code(SLC_ERR_INTERNAL),
                "sluice::asio::basic_cq_asio_bridge: bridge strand silently rejected close post");
        }
        // p1b-R4-03 + Integ-R3-B01: set ever_armed_or_posted_ and kOpen -> kDraining ONLY AFTER
        // strand post succeeds and is accepted.
        st->ever_armed_or_posted_.store(true, std::memory_order_seq_cst);
        (void)st->transition_open_to_draining();
    }

    template <bool DoFinalize>
    struct CloseQuiesceInitiation {
        std::shared_ptr<BridgeState> st;

        template <typename Handler>
        void operator()(Handler&& handler) const {
            using BoundEx = ::asio::associated_executor_t<std::decay_t<Handler>, detail::NoBoundExecutorTag>;
            if constexpr (!std::is_same_v<BoundEx, detail::NoBoundExecutorTag>) {
                auto assoc_ex = ::asio::get_associated_executor(handler, detail::NoBoundExecutorTag{});
                const auto dom = detail::classify_executor_domain(assoc_ex, nullptr, false);
                if (dom.rc != SLC_OK) {
                    throw ::asio::system_error(::sluice::asio::make_error_code(dom.rc),
                                               "sluice::asio::basic_cq_asio_bridge: invalid bound executor");
                }
                if (dom.is_sluice) {
                    using VerifiedEx = std::decay_t<decltype(detail::make_tracked_ex(
                        std::move(assoc_ex), std::declval<slc_engine_t>(), std::declval<bool*>()))>;
                    if constexpr (!std::is_nothrow_move_constructible_v<BoundEx> ||
                                  !std::is_nothrow_move_constructible_v<VerifiedEx>) {
                        throw ::asio::system_error(::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG),
                                                   "sluice::asio: executor must be nothrow movable");
                    } else {
                        const slc_err_t trc = slc_engine_track_op_begin(dom.engine);
                        if (trc != SLC_OK) {
                            throw ::asio::system_error(::sluice::asio::make_error_code(trc),
                                                       "sluice::asio: target engine closing");
                        }
                        detail::TrackedOpGuard guard(dom.engine);
                        bool cloned = false;
                        VerifiedEx tex = detail::make_tracked_ex(std::move(assoc_ex), dom.engine, &cloned);
                        if (!detail::verify_tracked_sluice_work(tex, dom.engine, cloned)) {
                            guard.reset();
                            throw ::asio::system_error(::sluice::asio::make_error_code(SLC_ERR_ENGINE_CLOSING),
                                                       "sluice::asio: tracked work clone failed");
                        }
                        run_close_and_quiesce<DoFinalize>(
                            st, std::forward<Handler>(handler), std::move(tex), std::move(guard));
                    }
                } else {
                    using VerifiedEx = std::decay_t<decltype(::sluice::asio::detail::prefer_tracked_or_identity(std::move(assoc_ex)))>;
                    if constexpr (!std::is_nothrow_move_constructible_v<BoundEx> ||
                                  !std::is_nothrow_move_constructible_v<VerifiedEx>) {
                        throw ::asio::system_error(::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG),
                                                   "sluice::asio: executor must be nothrow movable");
                    } else {
                        VerifiedEx tex = ::sluice::asio::detail::prefer_tracked_or_identity(std::move(assoc_ex));
                        run_close_and_quiesce<DoFinalize>(
                            st, std::forward<Handler>(handler), std::move(tex), detail::TrackedOpGuard{});
                    }
                }
            } else {
                // integ-B4: NEVER implicitly fall back to Asio's system thread-pool executor.
                // If neither a live bridge executor nor a bound caller executor is available,
                // fail explicitly at initiation.
                if (!st) {
                    throw ::asio::system_error(
                        ::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG),
                        "sluice::asio::basic_cq_asio_bridge: async_close_and_quiesce/async_shutdown on empty bridge requires a bound executor");
                }
                auto ex_opt = st->copy_ex();
                if (!ex_opt.has_value()) {
                    throw ::asio::system_error(
                        ::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG),
                        "sluice::asio::basic_cq_asio_bridge: async_close_and_quiesce/async_shutdown on destroyed bridge requires a bound executor");
                }
                auto tex = ::sluice::asio::detail::prefer_tracked_or_identity(std::move(*ex_opt));
                run_close_and_quiesce<DoFinalize>(
                    st, std::forward<Handler>(handler), std::move(tex), detail::TrackedOpGuard{});
            }
        }
    };

    template <bool DoFinalize, typename VerifiedEx>
    struct OneShotBridgeCloseInitiation {
        std::shared_ptr<BridgeState> st;
        detail::TrackedOpGuard pre_guard;
        VerifiedEx pre_tracked_ex;

        OneShotBridgeCloseInitiation(std::shared_ptr<BridgeState> s,
                                     detail::TrackedOpGuard g,
                                     VerifiedEx tex)
            : st(std::move(s)),
              pre_guard(std::move(g)),
              pre_tracked_ex(std::move(tex)) {}

        OneShotBridgeCloseInitiation(const OneShotBridgeCloseInitiation&) = delete;
        OneShotBridgeCloseInitiation& operator=(const OneShotBridgeCloseInitiation&) = delete;
        OneShotBridgeCloseInitiation(OneShotBridgeCloseInitiation&&) = default;
        OneShotBridgeCloseInitiation& operator=(OneShotBridgeCloseInitiation&&) = default;

        template <typename Handler>
        void operator()(Handler&& handler) && {
            run_close_and_quiesce<DoFinalize>(
                std::move(st), std::forward<Handler>(handler),
                std::move(pre_tracked_ex), std::move(pre_guard));
        }
    };

    template <bool DoFinalize, typename CompletionToken>
    auto async_close_and_quiesce_impl(CompletionToken&& token) {
        using Sig = void(std::error_code);
#if defined(ASIO_HAS_CO_AWAIT)
        using InitRet = decltype(::asio::async_initiate<CompletionToken, Sig>(
            std::declval<CloseQuiesceInitiation<DoFinalize>>(), token));
        if constexpr (detail::is_asio_awaitable<InitRet>::value) {
            auto st = state_;
            auto make_os = [st = std::move(st)](detail::TrackedOpGuard g, auto tex) {
                using VEx = std::decay_t<decltype(tex)>;
                return OneShotBridgeCloseInitiation<DoFinalize, VEx>(
                    st, std::move(g), std::move(tex));
            };
            // P2-B02, P2-B05, P2-B06: pass shared_ptr<BridgeState> + NoBoundExecutorTag.
            return detail::awaitable_ex_coro<InitRet, Sig>(
                SLC_OK, nullptr, false, detail::NoBoundExecutorTag{},
                std::move(make_os), std::forward<CompletionToken>(token));
        } else {
            return ::asio::async_initiate<CompletionToken, Sig>(
                CloseQuiesceInitiation<DoFinalize>{state_}, token);
        }
#else
        return ::asio::async_initiate<CompletionToken, Sig>(
            CloseQuiesceInitiation<DoFinalize>{state_}, token);
#endif
    }
};

template <typename Executor>
inline void basic_cq_asio_bridge<Executor>::StagedBatchDeleter::operator()(
    detail::StagedBatch* p) const noexcept {
    if (p == nullptr) {
        return;
    }
    if (pools != nullptr) {
        pools->free_staged_batch(p);
    } else {
        delete p;
    }
}

template <typename Executor>
inline void basic_cq_asio_bridge<Executor>::WaiterDeleter::operator()(
    PendingBatchWaiterBase* p) const noexcept {
    if (p == nullptr) {
        return;
    }
    if (custom_destroy_fn != nullptr) {
        custom_destroy_fn(p);
        return;
    }
    p->~PendingBatchWaiterBase();
    if (pools != nullptr) {
        pools->waiter_pool.deallocate(p, bytes, align);
    } else {
        ::operator delete(p, std::align_val_t{align});
    }
}

using CqAsioBridge = basic_cq_asio_bridge<::asio::io_context::executor_type>;

[[nodiscard]] inline ::sluice::cxx::Expected<CqAsioBridge, ::sluice::cxx::Error>
make_cq_bridge(::asio::io_context& ioc, CqBridgeConfig cfg = {}) {
    return CqAsioBridge::create(ioc.get_executor(), cfg);
}

template <typename Executor,
          typename = typename std::enable_if<detail::is_supported_bridge_executor<Executor>::value>::type>
[[nodiscard]] inline ::sluice::cxx::Expected<basic_cq_asio_bridge<Executor>, ::sluice::cxx::Error>
make_cq_bridge(Executor ex, CqBridgeConfig cfg = {}) {
    return basic_cq_asio_bridge<Executor>::create(std::move(ex), cfg);
}

// ============================================================================
// SLUICE_1.3 / 1.4 Options & Public Operations
// ============================================================================

struct AcquireExOptions {
    ::sluice::cxx::GroupRef group{};
    uint32_t ordinal = 0u;
    uint64_t queue_deadline_ms = 0u;
    uint64_t user_tag = 0u;
    slc_engine_t target_engine = nullptr;
    bool assume_external_executor = false;
    OpControlAllocator op_pool{};
};
static_assert(std::is_aggregate_v<AcquireExOptions>, "AcquireExOptions must remain an aggregate");

struct LaneExOptions {
    ::sluice::cxx::GroupRef group{};
    uint32_t ordinal = 0u;
    uint64_t priority_key = SLC_LANE_PRIO_DEFAULT;
    uint64_t queue_deadline_ms = 0u;
    uint64_t user_tag = 0u;
    slc_engine_t target_engine = nullptr;
    bool assume_external_executor = false;
    OpControlAllocator op_pool{};
};
static_assert(std::is_aggregate_v<LaneExOptions>, "LaneExOptions must remain an aggregate");

struct PermitAcquireOptions {
    ::sluice::cxx::GroupRef group{};
    uint32_t ordinal = 0u;
    uint64_t priority_key = SLC_LANE_PRIO_DEFAULT;
    uint64_t queue_deadline_ms = 0u;
    uint64_t user_tag = 0u;
    slc_engine_t target_engine = nullptr;
    bool assume_external_executor = false;
    OpControlAllocator op_pool{};
};
static_assert(std::is_aggregate_v<PermitAcquireOptions>, "PermitAcquireOptions must remain an aggregate");

namespace detail {

template <typename BridgeEx>
struct CqBridgeAccess {
    using Bridge = basic_cq_asio_bridge<BridgeEx>;
    using State = typename Bridge::BridgeState;
    using Phase = typename Bridge::BridgePhase;

    struct AdmitGuard {
        std::shared_ptr<State> st;
        bool active = false;

        AdmitGuard() noexcept = default;
        explicit AdmitGuard(std::shared_ptr<State> s) noexcept : st(std::move(s)), active(true) {}
        AdmitGuard(const AdmitGuard&) = delete;
        AdmitGuard& operator=(const AdmitGuard&) = delete;
        AdmitGuard(AdmitGuard&& o) noexcept : st(std::move(o.st)), active(o.active) { o.active = false; }
        AdmitGuard& operator=(AdmitGuard&& o) noexcept {
            if (this != &o) {
                if (active && st) {
                    st->admitting_calls_.fetch_sub(1u, std::memory_order_seq_cst);
                }
                st = std::move(o.st);
                active = o.active;
                o.active = false;
            }
            return *this;
        }
        ~AdmitGuard() noexcept {
            if (active && st) {
                st->admitting_calls_.fetch_sub(1u, std::memory_order_seq_cst);
            }
        }
    };

    static slc_err_t validate_op_dispatch_bridge(const Bridge& bridge) noexcept {
        return validate_op_dispatch_state(bridge.state_);
    }

    static slc_err_t validate_op_dispatch_state(const std::shared_ptr<State>& st) noexcept {
        if (!st || st->mode_ != CqBridgeMode::op_dispatch) {
            return SLC_ERR_INVALID_ARG;
        }
        return SLC_OK;
    }

    static std::shared_ptr<State> get_state(Bridge& bridge) noexcept {
        return bridge.state_;
    }

    // Steps 0..4 of op_dispatch admission: checks mode, degraded/stalled, phase==kOpen, arms timer synchronously.
    static slc_err_t begin_admit_and_arm(std::shared_ptr<State>& st, AdmitGuard& out_guard, slc_cq_t& out_cq) noexcept {
        if (!st || st->mode_ != CqBridgeMode::op_dispatch) {
            return SLC_ERR_INVALID_ARG;
        }
        if (st->heartbeat_degraded_.load(std::memory_order_acquire) ||
            st->pump_stalled_.load(std::memory_order_acquire)) {
            return SLC_ERR_NO_MEM;
        }
        st->admitting_calls_.fetch_add(1u, std::memory_order_seq_cst);
        out_guard = AdmitGuard(st);
        if (st->load_phase(std::memory_order_seq_cst) != Phase::kOpen) {
            return SLC_ERR_ENGINE_CLOSING;
        }
        auto strand_opt = st->copy_strand();
        if (!strand_opt.has_value()) {
            return SLC_ERR_ENGINE_CLOSING;
        }
        {
            std::lock_guard<std::mutex> lk(st->timer_mu_);
            if (!st->timer_armed_) {
                try {
                    st->arm_timer_once_locked(*strand_opt, /*is_initial_arm=*/true);
                } catch (...) {
                    return SLC_ERR_NO_MEM;
                }
            }
        }
        out_cq = st->cq_.load(std::memory_order_acquire);
        return SLC_OK;
    }

    static void inc_bound(const std::shared_ptr<State>& st) noexcept {
        if (st) {
            st->bound_ops_.fetch_add(1u, std::memory_order_seq_cst);
        }
    }

    static void dec_bound(const std::shared_ptr<State>& st) noexcept {
        if (st) {
            st->bound_ops_.fetch_sub(1u, std::memory_order_seq_cst);
        }
    }
};

// Shared executor preflight for non-coroutine 1.3/1.4 initiations.
template <typename Handler, typename RunFn>
void preflight_ex_and_run(Handler&& handler,
                          slc_engine_t explicit_engine,
                          bool assume_external,
                          RunFn&& run_fn) {
    auto assoc_ex = ::asio::get_associated_executor(handler, ::asio::system_executor{});
    using FinalEx = std::decay_t<decltype(assoc_ex)>;
    const ClassifiedDomain dom =
        classify_executor_domain(assoc_ex, explicit_engine, assume_external);
    if (dom.rc != SLC_OK) {
        throw ::asio::system_error(
            ::sluice::asio::make_error_code(dom.rc),
            "sluice::asio: executor domain rejected");
    }
    if (dom.is_sluice) {
        using VerifiedEx = std::decay_t<decltype(make_tracked_ex(
            std::move(assoc_ex), std::declval<slc_engine_t>(), std::declval<bool*>()))>;
        if constexpr (!std::is_nothrow_move_constructible_v<FinalEx> ||
                      !std::is_nothrow_move_constructible_v<VerifiedEx>) {
            throw ::asio::system_error(
                ::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG),
                "sluice::asio: executor must be nothrow movable");
        } else {
            const slc_err_t trc = slc_engine_track_op_begin(dom.engine);
            if (trc != SLC_OK) {
                throw ::asio::system_error(
                    ::sluice::asio::make_error_code(trc),
                    "sluice::asio: target engine rejected initiation");
            }
            TrackedOpGuard guard(dom.engine);
#if defined(SLUICE_ENABLE_TEST_HOOKS)
            if (auto hook = test_before_clone_hook().load(std::memory_order_acquire)) {
                hook();
            }
#endif
            bool cloned = false;
            VerifiedEx tex = make_tracked_ex(std::move(assoc_ex), dom.engine, &cloned);
            if (!verify_tracked_sluice_work(tex, dom.engine, cloned)) {
                guard.reset();
                throw ::asio::system_error(
                    ::sluice::asio::make_error_code(SLC_ERR_ENGINE_CLOSING),
                    "sluice::asio: target engine rejected tracked work clone");
            }
            std::forward<RunFn>(run_fn)(
                std::forward<Handler>(handler), std::move(tex), std::move(guard));
        }
    } else {
        using VerifiedEx = std::decay_t<decltype(::sluice::asio::detail::prefer_tracked_or_identity(std::move(assoc_ex)))>;
        if constexpr (!std::is_nothrow_move_constructible_v<FinalEx> ||
                      !std::is_nothrow_move_constructible_v<VerifiedEx>) {
            throw ::asio::system_error(
                ::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG),
                "sluice::asio: executor must be nothrow movable");
        } else {
            VerifiedEx tex = ::sluice::asio::detail::prefer_tracked_or_identity(std::move(assoc_ex));
            std::forward<RunFn>(run_fn)(
                std::forward<Handler>(handler), std::move(tex), TrackedOpGuard{});
        }
    }
}

// --- async_acquire_ex (callback path, @SLUICE_1.3) ---
template <typename LeaseT, typename Handler, typename TrackedEx>
void run_acquire_ex_cb(Handler&& handler,
                       TrackedEx tracked_ex,
                       TrackedOpGuard op_guard,
                       slc_gate_t g,
                       slc_lane_class_t cls,
                       int64_t est_bytes,
                       AcquireExOptions opts) {
    using HandlerT = std::decay_t<Handler>;
    using HandlerAlloc = ::asio::associated_allocator_t<HandlerT>;

    struct AsyncAcquireExOp : OpControlBase<AsyncAcquireExOp, HandlerT, TrackedEx, HandlerAlloc> {
        using Base [[maybe_unused]] = OpControlBase<AsyncAcquireExOp, HandlerT, TrackedEx, HandlerAlloc>;
        slc_gate_t gate = nullptr;
        slc_err_t res_ec = SLC_OK;
        slc_lease_token_t res_tok = 0u;

        AsyncAcquireExOp(typename Base::PayloadHandle pl, typename Base::PostExType pex,
                         typename Base::CancSlot s, OpControlAllocator pa, slc_gate_t gt)
            noexcept(std::is_nothrow_move_constructible_v<typename Base::PostExType>)
            : Base(std::move(pl), std::move(pex), std::move(s), pa), gate(gt) {}

        auto make_handoff_dispatch() noexcept {
            const slc_err_t ec = res_ec;
            const slc_lease_token_t tok = res_tok;
            res_tok = 0u;
            LeaseT lease{};
            if constexpr (std::is_same_v<LeaseT, ::sluice::cxx::Lease>) {
                if (ec == SLC_OK && tok != 0u) {
                    lease = ::sluice::cxx::Lease::from_native(gate, tok);
                }
            } else {
                lease = LeaseGuard((ec == SLC_OK && tok != 0u) ? gate : nullptr,
                                   (ec == SLC_OK) ? tok : 0u);
            }
            const std::error_code std_ec =
                (ec == SLC_OK) ? std::error_code{} : ::sluice::asio::make_error_code(ec);
            return [std_ec, lease = std::move(lease)](HandlerT&& h) mutable {
                std::move(h)(std_ec, std::move(lease));
            };
        }

        void discard_handoff_result() noexcept {
            if (res_ec == SLC_OK && res_tok != 0u && gate != nullptr) {
                (void)slc_gate_release(gate, res_tok);
                res_tok = 0u;
            }
        }

        void deliver_from_handoff() noexcept {
            post_completion_from_handoff(this);
        }
    };

    auto post_ex = pre_resolve_post_ex(tracked_ex);
    auto slot = ::asio::get_associated_cancellation_slot(handler);
    auto h_alloc = ::asio::get_associated_allocator(handler);
    auto pl = PayloadOwner<HandlerT, TrackedEx, HandlerAlloc>::create(
        std::forward<Handler>(handler), std::move(tracked_ex), std::move(op_guard), h_alloc);
    auto init_ref = create_control<AsyncAcquireExOp>(
        opts.op_pool, std::move(pl), std::move(post_ex), std::move(slot), opts.op_pool, g);
    if (!init_ref.ptr) {
        auto direct_ref = create_control<AsyncAcquireExOp>(
            OpControlAllocator{}, std::move(pl), std::move(post_ex), std::move(slot), OpControlAllocator{}, g);
        post_completion_immediate(std::move(direct_ref),
                                  [](HandlerT&& h) mutable {
                                      std::move(h)(::sluice::asio::make_error_code(SLC_ERR_NO_MEM), LeaseT{});
                                  });
        return;
    }
    AsyncAcquireExOp* op_box = init_ref.ptr;
    arm_cancel_slot(op_box);

    auto make_lease = [](slc_gate_t gt, slc_err_t ec, slc_lease_token_t tok) noexcept -> LeaseT {
        if constexpr (std::is_same_v<LeaseT, ::sluice::cxx::Lease>) {
            return (ec == SLC_OK && tok != 0u)
                ? ::sluice::cxx::Lease::from_native(gt, tok)
                : ::sluice::cxx::Lease{};
        } else {
            return LeaseGuard((ec == SLC_OK && tok != 0u) ? gt : nullptr,
                              (ec == SLC_OK) ? tok : 0u);
        }
    };

    auto on_done = [](void* ctx, slc_err_t ec, slc_lease_token_t tok) noexcept {
#if defined(SLUICE_ENABLE_TEST_HOOKS)
        ScopedTestL0DoneCb l0_scope{};
#endif
        auto* op = static_cast<AsyncAcquireExOp*>(ctx);
        op->res_ec = ec;
        op->res_tok = tok;
        complete_from_l0(op);
    };

    slc_op_attrs_t raw_attrs{};
    (void)slc_op_attrs_init(&raw_attrs, sizeof(raw_attrs));
    raw_attrs.queue_deadline_ms = opts.queue_deadline_ms;
    raw_attrs.user_tag = opts.user_tag;
    raw_attrs.cq_or_null = nullptr;

    slc_lease_token_t lease_if_ok = 0u;
    slc_op_t op_handle = nullptr;
    const slc_err_t rc = slc_gate_acquire_async_ex(
        g, opts.group.native_handle(), opts.ordinal, cls, est_bytes,
        &raw_attrs, &op_box->storage, on_done, op_box,
        &lease_if_ok, &op_handle);
    LeaseT fast_lease = make_lease(g, rc, lease_if_ok);
    const std::error_code fast_ec =
        (rc == SLC_OK) ? std::error_code{} : ::sluice::asio::make_error_code(rc);
    finish_async_init(op_box, init_ref, rc, op_handle,
                      [fast_ec, lease = std::move(fast_lease)](HandlerT&& h) mutable {
                          std::move(h)(fast_ec, std::move(lease));
                      });
}

template <typename LeaseT>
struct AcquireExInitiation {
    slc_gate_t g;
    slc_lane_class_t cls;
    int64_t est_bytes;
    AcquireExOptions opts;

    template <typename Handler>
    void operator()(Handler&& handler) const & {
        if (!opts.op_pool.is_valid()) {
            throw ::asio::system_error(
                ::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG),
                "sluice::asio: invalid OpControlAllocator");
        }
        preflight_ex_and_run(
            std::forward<Handler>(handler),
            opts.target_engine,
            opts.assume_external_executor,
            [this](auto&& h, auto&& tex, TrackedOpGuard guard) {
                run_acquire_ex_cb<LeaseT>(
                    std::forward<decltype(h)>(h), std::move(tex), std::move(guard),
                    g, cls, est_bytes, opts);
            });
    }
};

template <typename VerifiedEx, typename LeaseT = ::sluice::cxx::Lease>
struct OneShotAcquireExInitiation {
    slc_gate_t g;
    slc_lane_class_t cls;
    int64_t est_bytes;
    AcquireExOptions opts;
    TrackedOpGuard pre_guard;
    VerifiedEx pre_tracked_ex;

    OneShotAcquireExInitiation(slc_gate_t gt, slc_lane_class_t c, int64_t bytes,
                               AcquireExOptions o, TrackedOpGuard guard, VerifiedEx tex)
        : g(gt), cls(c), est_bytes(bytes), opts(o),
          pre_guard(std::move(guard)), pre_tracked_ex(std::move(tex)) {}

    OneShotAcquireExInitiation(const OneShotAcquireExInitiation&) = delete;
    OneShotAcquireExInitiation& operator=(const OneShotAcquireExInitiation&) = delete;
    OneShotAcquireExInitiation(OneShotAcquireExInitiation&&) = default;
    OneShotAcquireExInitiation& operator=(OneShotAcquireExInitiation&&) = default;

    template <typename Handler>
    void operator()(Handler&& handler) && {
        run_acquire_ex_cb<LeaseT>(
            std::forward<Handler>(handler), std::move(pre_tracked_ex), std::move(pre_guard),
            g, cls, est_bytes, opts);
    }
};

// --- async_acquire_ex (CQ bridge path, @SLUICE_1.3, 0 @SLUICE_1.4) ---
template <typename BridgeEx, typename Handler, typename TrackedEx>
void run_acquire_ex_cq(Handler&& handler,
                       TrackedEx tracked_ex,
                       TrackedOpGuard op_guard,
                       slc_gate_t g,
                       std::shared_ptr<typename CqBridgeAccess<BridgeEx>::State> bst,
                       slc_lane_class_t cls,
                       int64_t est_bytes,
                       AcquireExOptions opts) {
    using HandlerT = std::decay_t<Handler>;
    using HandlerAlloc = ::asio::associated_allocator_t<HandlerT>;
    using Access = CqBridgeAccess<BridgeEx>;
    using BridgeState = typename Access::State;

    struct AsyncAcquireCqOp : CqOpHeader,
                              OpControlBase<AsyncAcquireCqOp, HandlerT, TrackedEx, HandlerAlloc> {
        using Base [[maybe_unused]] = OpControlBase<AsyncAcquireCqOp, HandlerT, TrackedEx, HandlerAlloc>;
        slc_gate_t gate = nullptr;
        std::shared_ptr<BridgeState> bridge_st;
        slc_err_t res_ec = SLC_OK;
        slc_lease_token_t res_tok = 0u;

        AsyncAcquireCqOp(typename Base::PayloadHandle pl, typename Base::PostExType pex,
                         typename Base::CancSlot s, OpControlAllocator pa, slc_gate_t gt,
                         std::shared_ptr<BridgeState> bst)
            noexcept(std::is_nothrow_move_constructible_v<typename Base::PostExType>)
            : Base(std::move(pl), std::move(pex), std::move(s), pa), gate(gt), bridge_st(std::move(bst)) {
            this->complete_fn = &AsyncAcquireCqOp::on_cq_event;
        }

        auto make_handoff_dispatch() noexcept {
            const slc_err_t ec = res_ec;
            const slc_lease_token_t tok = res_tok;
            res_tok = 0u;
            ::sluice::cxx::Lease lease{};
            if (ec == SLC_OK && tok != 0u) {
                lease = ::sluice::cxx::Lease::from_native(gate, tok);
            }
            const std::error_code std_ec =
                (ec == SLC_OK) ? std::error_code{} : ::sluice::asio::make_error_code(ec);
            return [std_ec, lease = std::move(lease)](HandlerT&& h) mutable {
                std::move(h)(std_ec, std::move(lease));
            };
        }

        void discard_handoff_result() noexcept {
            if (res_ec == SLC_OK && res_tok != 0u && gate != nullptr) {
                (void)slc_gate_release(gate, res_tok);
                res_tok = 0u;
            }
        }

        void deliver_from_handoff() noexcept {
            post_completion_from_handoff(this);
        }

        static void on_cq_event(CqOpHeader* hdr, const slc_cq_event_t& ev) noexcept {
            auto* op = static_cast<AsyncAcquireCqOp*>(hdr);
            Access::dec_bound(op->bridge_st);
            op->res_ec = ev.op_ec;
            op->res_tok = ev.lease;
            complete_from_l0(op);
        }
    };

    auto post_ex = pre_resolve_post_ex(tracked_ex);
    auto slot = ::asio::get_associated_cancellation_slot(handler);
    auto h_alloc = ::asio::get_associated_allocator(handler);
    auto pl = PayloadOwner<HandlerT, TrackedEx, HandlerAlloc>::create(
        std::forward<Handler>(handler), std::move(tracked_ex), std::move(op_guard), h_alloc);

    auto deliver_early_err = [&](slc_err_t rc) {
        auto direct_ref = create_control<AsyncAcquireCqOp>(
            OpControlAllocator{}, std::move(pl), std::move(post_ex), std::move(slot), OpControlAllocator{}, g, nullptr);
        const std::error_code ec = ::sluice::asio::make_error_code(rc);
        post_completion_immediate(std::move(direct_ref),
                                  [ec](HandlerT&& h) mutable {
                                      std::move(h)(ec, ::sluice::cxx::Lease{});
                                  });
    };

    auto init_ref = create_control<AsyncAcquireCqOp>(
        opts.op_pool, std::move(pl), std::move(post_ex), std::move(slot), opts.op_pool, g, bst);
    if (!init_ref.ptr) {
        deliver_early_err(SLC_ERR_NO_MEM);
        return;
    }

    typename Access::AdmitGuard admit_guard;
    slc_cq_t cq_h = nullptr;
    const slc_err_t admit_rc = Access::begin_admit_and_arm(bst, admit_guard, cq_h);
    if (admit_rc != SLC_OK) {
        const std::error_code ec = ::sluice::asio::make_error_code(admit_rc);
        post_completion_immediate(std::move(init_ref),
                                  [ec](HandlerT&& h) mutable {
                                      std::move(h)(ec, ::sluice::cxx::Lease{});
                                  });
        return;
    }

    AsyncAcquireCqOp* op_box = init_ref.ptr;
    arm_cancel_slot(op_box);

    slc_op_attrs_t raw_attrs{};
    (void)slc_op_attrs_init(&raw_attrs, sizeof(raw_attrs));
    raw_attrs.queue_deadline_ms = opts.queue_deadline_ms;
    raw_attrs.user_tag = opts.user_tag;
    raw_attrs.cq_or_null = cq_h;

    Access::inc_bound(bst);
    slc_lease_token_t lease_if_ok = 0u;
    slc_op_t op_handle = nullptr;
    const slc_err_t rc = slc_gate_acquire_async_ex(
        g, opts.group.native_handle(), opts.ordinal, cls, est_bytes,
        &raw_attrs, &op_box->storage, nullptr, static_cast<CqOpHeader*>(op_box),
        &lease_if_ok, &op_handle);
    if (rc != SLC_PENDING) {
        Access::dec_bound(bst);
    }
    ::sluice::cxx::Lease fast_lease{};
    if (rc == SLC_OK && lease_if_ok != 0u) {
        fast_lease = ::sluice::cxx::Lease::from_native(g, lease_if_ok);
    }
    const std::error_code fast_ec =
        (rc == SLC_OK) ? std::error_code{} : ::sluice::asio::make_error_code(rc);
    finish_async_init(op_box, init_ref, rc, op_handle,
                      [fast_ec, lease = std::move(fast_lease)](HandlerT&& h) mutable {
                          std::move(h)(fast_ec, std::move(lease));
                      });
}

template <typename BridgeEx>
struct AcquireExCqInitiation {
    using StatePtr = std::shared_ptr<typename CqBridgeAccess<BridgeEx>::State>;
    slc_gate_t g;
    StatePtr bridge_st;
    slc_lane_class_t cls;
    int64_t est_bytes;
    AcquireExOptions opts;

    template <typename Handler>
    void operator()(Handler&& handler) const & {
        if (!opts.op_pool.is_valid() ||
            CqBridgeAccess<BridgeEx>::validate_op_dispatch_state(bridge_st) != SLC_OK) {
            throw ::asio::system_error(
                ::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG),
                "sluice::asio: invalid OpControlAllocator or bridge mode");
        }
        preflight_ex_and_run(
            std::forward<Handler>(handler),
            opts.target_engine,
            opts.assume_external_executor,
            [this](auto&& h, auto&& tex, TrackedOpGuard guard) {
                run_acquire_ex_cq<BridgeEx>(
                    std::forward<decltype(h)>(h), std::move(tex), std::move(guard),
                    g, bridge_st, cls, est_bytes, opts);
            });
    }
};

template <typename BridgeEx, typename VerifiedEx>
struct OneShotAcquireExCqInitiation {
    using StatePtr = std::shared_ptr<typename CqBridgeAccess<BridgeEx>::State>;
    slc_gate_t g;
    StatePtr bridge_st;
    slc_lane_class_t cls;
    int64_t est_bytes;
    AcquireExOptions opts;
    TrackedOpGuard pre_guard;
    VerifiedEx pre_tracked_ex;

    OneShotAcquireExCqInitiation(slc_gate_t gt, StatePtr bst,
                                 slc_lane_class_t c, int64_t bytes, AcquireExOptions o,
                                 TrackedOpGuard guard, VerifiedEx tex)
        : g(gt), bridge_st(std::move(bst)), cls(c), est_bytes(bytes), opts(o),
          pre_guard(std::move(guard)), pre_tracked_ex(std::move(tex)) {}

    OneShotAcquireExCqInitiation(const OneShotAcquireExCqInitiation&) = delete;
    OneShotAcquireExCqInitiation& operator=(const OneShotAcquireExCqInitiation&) = delete;
    OneShotAcquireExCqInitiation(OneShotAcquireExCqInitiation&&) = default;
    OneShotAcquireExCqInitiation& operator=(OneShotAcquireExCqInitiation&&) = default;

    template <typename Handler>
    void operator()(Handler&& handler) && {
        run_acquire_ex_cq<BridgeEx>(
            std::forward<Handler>(handler), std::move(pre_tracked_ex), std::move(pre_guard),
            g, std::move(bridge_st), cls, est_bytes, opts);
    }
};

// --- async_with_permit_ex (@SLUICE_1.3, 0 @SLUICE_1.4) ---
template <typename DecayFn, typename Handler, typename TrackedEx>
void run_lane_ex(Handler&& handler,
                 TrackedEx tracked_ex,
                 TrackedOpGuard op_guard,
                 slc_lane_t l,
                 slc_lane_class_t cls,
                 LaneExOptions opts,
                 DecayFn fn) {
    using HandlerT = std::decay_t<Handler>;
    using HandlerAlloc = ::asio::associated_allocator_t<HandlerT>;

    struct AsyncLaneExOp : OpControlBase<AsyncLaneExOp, HandlerT, TrackedEx, HandlerAlloc> {
        using Base [[maybe_unused]] = OpControlBase<AsyncLaneExOp, HandlerT, TrackedEx, HandlerAlloc>;
        std::optional<DecayFn> leaf;
        slc_err_t res_op_ec = SLC_OK;
        slc_err_t res_leaf_rc = SLC_OK;

        AsyncLaneExOp(typename Base::PayloadHandle pl, typename Base::PostExType pex,
                      typename Base::CancSlot s, OpControlAllocator pa, DecayFn&& lf)
            : Base(std::move(pl), std::move(pex), std::move(s), pa),
              leaf(std::in_place, std::move(lf)) {}

        void reset_leaf() noexcept {
            leaf.reset();
        }

        auto make_handoff_dispatch() noexcept {
            const slc_err_t op_ec = res_op_ec;
            const slc_err_t leaf_rc = res_leaf_rc;
            const std::error_code std_ec =
                (op_ec == SLC_OK) ? std::error_code{} : ::sluice::asio::make_error_code(op_ec);
            return [std_ec, leaf_rc](HandlerT&& h) mutable {
                std::move(h)(std_ec, leaf_rc);
            };
        }

        void deliver_from_handoff() noexcept {
            post_completion_from_handoff(this);
        }
    };

    auto post_ex = pre_resolve_post_ex(tracked_ex);
    auto slot = ::asio::get_associated_cancellation_slot(handler);
    auto h_alloc = ::asio::get_associated_allocator(handler);
    auto pl = PayloadOwner<HandlerT, TrackedEx, HandlerAlloc>::create(
        std::forward<Handler>(handler), std::move(tracked_ex), std::move(op_guard), h_alloc);
    auto init_ref = create_control<AsyncLaneExOp>(
        opts.op_pool, std::move(pl), std::move(post_ex), std::move(slot), opts.op_pool, std::move(fn));
    if (!init_ref.ptr) {
        auto direct_ref = create_control<AsyncLaneExOp>(
            OpControlAllocator{}, std::move(pl), std::move(post_ex), std::move(slot), OpControlAllocator{}, std::move(fn));
        direct_ref.ptr->leaf.reset();
        post_completion_immediate(std::move(direct_ref),
                                  [](HandlerT&& h) mutable {
                                      std::move(h)(::sluice::asio::make_error_code(SLC_ERR_NO_MEM), SLC_OK);
                                  });
        return;
    }
    AsyncLaneExOp* op_box = init_ref.ptr;
    arm_cancel_slot(op_box);

    auto leaf_trampoline = [](uint32_t permit_id, void* permit_ctx, void* ctx) noexcept -> slc_err_t {
        auto* b = static_cast<AsyncLaneExOp*>(ctx);
        using LeafRet = typename std::invoke_result<DecayFn&, uint32_t, void*>::type;
        if constexpr (std::is_void_v<LeafRet>) {
            (*b->leaf)(permit_id, permit_ctx);
            return SLC_OK;
        } else if constexpr (std::is_same_v<LeafRet, ::sluice::cxx::Status>) {
            ::sluice::cxx::Status st = (*b->leaf)(permit_id, permit_ctx);
            return st.has_value() ? SLC_OK : ::sluice::cxx::to_raw(st.error());
        } else {
            return (*b->leaf)(permit_id, permit_ctx);
        }
    };

    // Integ-B01: NEVER call leaf.reset() inside L0 done_cb; defer to completion handler.
    auto on_done = [](void* ctx, slc_err_t op_ec, slc_err_t leaf_rc) noexcept {
#if defined(SLUICE_ENABLE_TEST_HOOKS)
        ScopedTestL0DoneCb l0_scope{};
#endif
        auto* op = static_cast<AsyncLaneExOp*>(ctx);
        op->res_op_ec = op_ec;
        op->res_leaf_rc = leaf_rc;
        complete_from_l0(op);
    };

    slc_op_attrs_t raw_attrs{};
    (void)slc_op_attrs_init(&raw_attrs, sizeof(raw_attrs));
    raw_attrs.priority_key = opts.priority_key;
    raw_attrs.queue_deadline_ms = opts.queue_deadline_ms;
    raw_attrs.user_tag = opts.user_tag;
    raw_attrs.cq_or_null = nullptr;

    slc_err_t leaf_rc_if_ok = SLC_OK;
    slc_op_t op_handle = nullptr;
    const slc_err_t rc = slc_lane_run_async_ex(
        l, opts.group.native_handle(), opts.ordinal, cls,
        &raw_attrs, &op_box->storage, leaf_trampoline, op_box, on_done, op_box,
        &leaf_rc_if_ok, &op_handle);
    const slc_err_t fast_leaf_rc = (rc == SLC_OK) ? leaf_rc_if_ok : SLC_OK;
    const std::error_code fast_ec =
        (rc == SLC_OK) ? std::error_code{} : ::sluice::asio::make_error_code(rc);
    finish_async_init(op_box, init_ref, rc, op_handle,
                      [fast_ec, fast_leaf_rc](HandlerT&& h) mutable {
                          std::move(h)(fast_ec, fast_leaf_rc);
                      });
}

template <typename DecayFn>
struct LaneExInitiation {
    slc_lane_t l;
    slc_lane_class_t cls;
    LaneExOptions opts;
    DecayFn fn;

    template <typename Handler>
    void operator()(Handler&& handler) const & {
        if (!opts.op_pool.is_valid()) {
            throw ::asio::system_error(
                ::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG),
                "sluice::asio: invalid OpControlAllocator");
        }
        preflight_ex_and_run(
            std::forward<Handler>(handler),
            opts.target_engine,
            opts.assume_external_executor,
            [this](auto&& h, auto&& tex, TrackedOpGuard guard) {
                run_lane_ex<DecayFn>(
                    std::forward<decltype(h)>(h), std::move(tex), std::move(guard),
                    l, cls, opts, DecayFn(fn));
            });
    }

    template <typename Handler>
    void operator()(Handler&& handler) && {
        if (!opts.op_pool.is_valid()) {
            throw ::asio::system_error(
                ::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG),
                "sluice::asio: invalid OpControlAllocator");
        }
        preflight_ex_and_run(
            std::forward<Handler>(handler),
            opts.target_engine,
            opts.assume_external_executor,
            [this](auto&& h, auto&& tex, TrackedOpGuard guard) {
                run_lane_ex<DecayFn>(
                    std::forward<decltype(h)>(h), std::move(tex), std::move(guard),
                    l, cls, opts, std::move(fn));
            });
    }
};

template <typename DecayFn, typename VerifiedEx>
struct OneShotLaneExInitiation {
    slc_lane_t l;
    slc_lane_class_t cls;
    LaneExOptions opts;
    DecayFn fn;
    TrackedOpGuard pre_guard;
    VerifiedEx pre_tracked_ex;

    OneShotLaneExInitiation(slc_lane_t ln, slc_lane_class_t c, LaneExOptions o,
                            DecayFn f, TrackedOpGuard guard, VerifiedEx tex)
        : l(ln), cls(c), opts(o), fn(std::move(f)),
          pre_guard(std::move(guard)), pre_tracked_ex(std::move(tex)) {}

    OneShotLaneExInitiation(const OneShotLaneExInitiation&) = delete;
    OneShotLaneExInitiation& operator=(const OneShotLaneExInitiation&) = delete;
    OneShotLaneExInitiation(OneShotLaneExInitiation&&) = default;
    OneShotLaneExInitiation& operator=(OneShotLaneExInitiation&&) = default;

    template <typename Handler>
    void operator()(Handler&& handler) && {
        run_lane_ex<DecayFn>(
            std::forward<Handler>(handler), std::move(pre_tracked_ex), std::move(pre_guard),
            l, cls, opts, std::move(fn));
    }
};

// --- async_acquire_permit (@SLUICE_1.4, CQ-only, untyped & typed with TYPE_MISMATCH leak guard) ---
template <typename GuardT>
struct PermitGuardTraits {
    static std::pair<std::error_code, GuardT> adopt(slc_lane_t lane_h, slc_err_t op_ec,
                                                    const slc_lane_permit_t& raw_p) noexcept {
        if (op_ec != SLC_OK) {
            return {::sluice::asio::make_error_code(op_ec), GuardT{}};
        }
        if (raw_p.token == 0u) {
            return {::sluice::asio::make_error_code(SLC_ERR_INTERNAL), GuardT{}};
        }
        if constexpr (std::is_same_v<GuardT, ::sluice::cxx::PermitGuard>) {
            return {std::error_code{}, ::sluice::cxx::PermitGuard::from_native(lane_h, raw_p)};
        } else {
            GuardT guard = GuardT::adopt_native_unchecked(lane_h, raw_p);
            if (!guard.valid()) {
                (void)slc_lane_release_permit(lane_h, raw_p.token);
                return {::sluice::asio::make_error_code(SLC_ERR_TYPE_MISMATCH), GuardT{}};
            }
            return {std::error_code{}, std::move(guard)};
        }
    }
};

template <typename GuardT, typename BridgeEx, typename Handler, typename TrackedEx>
void run_acquire_permit(Handler&& handler,
                        TrackedEx tracked_ex,
                        TrackedOpGuard op_guard,
                        slc_lane_t lane_h,
                        std::shared_ptr<typename CqBridgeAccess<BridgeEx>::State> bst,
                        slc_lane_class_t cls,
                        PermitAcquireOptions opts) {
    using HandlerT = std::decay_t<Handler>;
    using HandlerAlloc = ::asio::associated_allocator_t<HandlerT>;
    using Access = CqBridgeAccess<BridgeEx>;
    using BridgeState = typename Access::State;

    struct AsyncPermitOp : CqOpHeader,
                           OpControlBase<AsyncPermitOp, HandlerT, TrackedEx, HandlerAlloc> {
        using Base [[maybe_unused]] = OpControlBase<AsyncPermitOp, HandlerT, TrackedEx, HandlerAlloc>;
        slc_lane_t lane = nullptr;
        std::shared_ptr<BridgeState> bridge_st;
        slc_err_t res_ec = SLC_OK;
        slc_lane_permit_t res_permit{};

        AsyncPermitOp(typename Base::PayloadHandle pl, typename Base::PostExType pex,
                      typename Base::CancSlot s, OpControlAllocator pa, slc_lane_t ln,
                      std::shared_ptr<BridgeState> bst)
            noexcept(std::is_nothrow_move_constructible_v<typename Base::PostExType>)
            : Base(std::move(pl), std::move(pex), std::move(s), pa), lane(ln), bridge_st(std::move(bst)) {
            this->complete_fn = &AsyncPermitOp::on_cq_event;
        }

        auto make_handoff_dispatch() noexcept {
            const slc_err_t ec = res_ec;
            const slc_lane_permit_t raw_p = res_permit;
            res_permit.token = 0u;
            auto adopted = PermitGuardTraits<GuardT>::adopt(lane, ec, raw_p);
            return [std_ec = adopted.first, guard = std::move(adopted.second)](HandlerT&& h) mutable {
                std::move(h)(std_ec, std::move(guard));
            };
        }

        void discard_handoff_result() noexcept {
            if (res_ec == SLC_OK && res_permit.token != 0u && lane != nullptr) {
                (void)slc_lane_release_permit(lane, res_permit.token);
                res_permit.token = 0u;
            }
        }

        void deliver_from_handoff() noexcept {
            post_completion_from_handoff(this);
        }

        static void on_cq_event(CqOpHeader* hdr, const slc_cq_event_t& ev) noexcept {
            auto* op = static_cast<AsyncPermitOp*>(hdr);
            Access::dec_bound(op->bridge_st);
            slc_lane_permit_t raw_p{};
            slc_err_t eff_ec = ev.op_ec;
            if (eff_ec == SLC_OK) {
                const slc_err_t ext_rc = slc_cq_event_extract_permit(&ev, &raw_p);
                if (ext_rc != SLC_OK) {
                    eff_ec = ext_rc;
                }
            }
            op->res_ec = eff_ec;
            op->res_permit = raw_p;
            complete_from_l0(op);
        }
    };

    auto post_ex = pre_resolve_post_ex(tracked_ex);
    auto slot = ::asio::get_associated_cancellation_slot(handler);
    auto h_alloc = ::asio::get_associated_allocator(handler);
    auto pl = PayloadOwner<HandlerT, TrackedEx, HandlerAlloc>::create(
        std::forward<Handler>(handler), std::move(tracked_ex), std::move(op_guard), h_alloc);

    auto init_ref = create_control<AsyncPermitOp>(
        opts.op_pool, std::move(pl), std::move(post_ex), std::move(slot), opts.op_pool, lane_h, bst);
    if (!init_ref.ptr) {
        auto direct_ref = create_control<AsyncPermitOp>(
            OpControlAllocator{}, std::move(pl), std::move(post_ex), std::move(slot), OpControlAllocator{}, lane_h, nullptr);
        post_completion_immediate(std::move(direct_ref),
                                  [](HandlerT&& h) mutable {
                                      std::move(h)(::sluice::asio::make_error_code(SLC_ERR_NO_MEM), GuardT{});
                                  });
        return;
    }

    typename Access::AdmitGuard admit_guard;
    slc_cq_t cq_h = nullptr;
    const slc_err_t admit_rc = Access::begin_admit_and_arm(bst, admit_guard, cq_h);
    if (admit_rc != SLC_OK) {
        const std::error_code ec = ::sluice::asio::make_error_code(admit_rc);
        post_completion_immediate(std::move(init_ref),
                                  [ec](HandlerT&& h) mutable {
                                      std::move(h)(ec, GuardT{});
                                  });
        return;
    }

    AsyncPermitOp* op_box = init_ref.ptr;
    arm_cancel_slot(op_box);

    slc_op_attrs_t raw_attrs{};
    (void)slc_op_attrs_init(&raw_attrs, sizeof(raw_attrs));
    raw_attrs.priority_key = opts.priority_key;
    raw_attrs.queue_deadline_ms = opts.queue_deadline_ms;
    raw_attrs.user_tag = opts.user_tag;
    raw_attrs.cq_or_null = cq_h;

    Access::inc_bound(bst);
    slc_lane_permit_t permit_if_ok{};
    slc_op_t op_handle = nullptr;
    const slc_err_t rc = slc_lane_acquire_permit_async(
        lane_h, opts.group.native_handle(), opts.ordinal, cls,
        &raw_attrs, &op_box->storage, static_cast<CqOpHeader*>(op_box),
        &permit_if_ok, &op_handle);
    if (rc != SLC_PENDING) {
        Access::dec_bound(bst);
    }
    auto fast_adopted = (rc == SLC_PENDING)
        ? std::pair<std::error_code, GuardT>{std::error_code{}, GuardT{}}
        : PermitGuardTraits<GuardT>::adopt(lane_h, rc, permit_if_ok);
    finish_async_init(op_box, init_ref, rc, op_handle,
                      [fast_ec = fast_adopted.first, guard = std::move(fast_adopted.second)](HandlerT&& h) mutable {
                          std::move(h)(fast_ec, std::move(guard));
                      });
}

template <typename GuardT, typename BridgeEx>
struct PermitInitiation {
    using StatePtr = std::shared_ptr<typename CqBridgeAccess<BridgeEx>::State>;
    slc_lane_t lane_h;
    StatePtr bridge_st;
    slc_lane_class_t cls;
    PermitAcquireOptions opts;

    template <typename Handler>
    void operator()(Handler&& handler) const & {
        if (!opts.op_pool.is_valid() ||
            CqBridgeAccess<BridgeEx>::validate_op_dispatch_state(bridge_st) != SLC_OK) {
            throw ::asio::system_error(
                ::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG),
                "sluice::asio: invalid OpControlAllocator or bridge mode");
        }
        preflight_ex_and_run(
            std::forward<Handler>(handler),
            opts.target_engine,
            opts.assume_external_executor,
            [this](auto&& h, auto&& tex, TrackedOpGuard guard) {
                run_acquire_permit<GuardT, BridgeEx>(
                    std::forward<decltype(h)>(h), std::move(tex), std::move(guard),
                    lane_h, bridge_st, cls, opts);
            });
    }
};

template <typename GuardT, typename BridgeEx, typename VerifiedEx>
struct OneShotPermitInitiation {
    using StatePtr = std::shared_ptr<typename CqBridgeAccess<BridgeEx>::State>;
    slc_lane_t lane_h;
    StatePtr bridge_st;
    slc_lane_class_t cls;
    PermitAcquireOptions opts;
    TrackedOpGuard pre_guard;
    VerifiedEx pre_tracked_ex;

    OneShotPermitInitiation(slc_lane_t ln, StatePtr bst,
                            slc_lane_class_t c, PermitAcquireOptions o,
                            TrackedOpGuard guard, VerifiedEx tex)
        : lane_h(ln), bridge_st(std::move(bst)), cls(c), opts(o),
          pre_guard(std::move(guard)), pre_tracked_ex(std::move(tex)) {}

    OneShotPermitInitiation(const OneShotPermitInitiation&) = delete;
    OneShotPermitInitiation& operator=(const OneShotPermitInitiation&) = delete;
    OneShotPermitInitiation(OneShotPermitInitiation&&) = default;
    OneShotPermitInitiation& operator=(OneShotPermitInitiation&&) = default;

    template <typename Handler>
    void operator()(Handler&& handler) && {
        run_acquire_permit<GuardT, BridgeEx>(
            std::forward<Handler>(handler), std::move(pre_tracked_ex), std::move(pre_guard),
            lane_h, std::move(bridge_st), cls, opts);
    }
};

} // namespace detail

// --- 1. try_acquire (@SLUICE_1.4) ---
[[nodiscard]] inline ::sluice::cxx::Expected<::sluice::cxx::Lease, ::sluice::cxx::Error>
try_acquire(::sluice::cxx::GateRef gate,
            ::sluice::cxx::LaneClass cls,
            int64_t est_bytes,
            uint32_t ordinal = 0u,
            ::sluice::cxx::GroupRef group = {}) noexcept {
    return gate.try_acquire(cls, est_bytes, ordinal, group);
}

[[nodiscard]] inline ::sluice::cxx::Expected<::sluice::cxx::Lease, ::sluice::cxx::Error>
try_acquire(const ::sluice::cxx::ByteGate& gate,
            ::sluice::cxx::LaneClass cls,
            int64_t est_bytes,
            uint32_t ordinal = 0u,
            ::sluice::cxx::GroupRef group = {}) noexcept {
    return gate.try_acquire(cls, est_bytes, ordinal, group);
}

::sluice::cxx::Expected<::sluice::cxx::Lease, ::sluice::cxx::Error>
try_acquire(const ::sluice::cxx::ByteGate&&,
            ::sluice::cxx::LaneClass,
            int64_t,
            uint32_t = 0u,
            ::sluice::cxx::GroupRef = {}) = delete;

[[nodiscard]] inline slc_err_t try_acquire(::sluice::ByteGate& gate,
                                           ::sluice::TaskGroup* grp_or_null,
                                           uint32_t ordinal,
                                           slc_lane_class_t cls,
                                           int64_t est_bytes,
                                           ::sluice::LeaseGuard& out_lease) noexcept {
    // Integ-B-01: Strictly zero-wait probe. Never release an existing lease inside try_acquire;
    // reject non-empty out_lease immediately with SLC_ERR_INVALID_ARG without side effects.
    if (out_lease) {
        return SLC_ERR_INVALID_ARG;
    }
    slc_lease_token_t tok = 0u;
    const slc_err_t rc = slc_gate_try_acquire(
        gate.native_handle(),
        grp_or_null != nullptr ? grp_or_null->native_handle() : nullptr,
        ordinal, cls, est_bytes, &tok);
    if (rc == SLC_OK && tok != 0u) {
        out_lease = ::sluice::LeaseGuard(gate.native_handle(), tok);
    }
    return rc;
}

// --- 2. async_acquire_ex (callback path, @SLUICE_1.3) ---
template <typename CompletionToken>
auto async_acquire_ex(::sluice::cxx::GateRef gate,
                      ::sluice::cxx::LaneClass cls,
                      int64_t est_bytes,
                      const AcquireExOptions& opts,
                      CompletionToken&& token) {
    using Sig = void(std::error_code, ::sluice::cxx::Lease);
    const slc_lane_class_t raw_cls = static_cast<slc_lane_class_t>(cls);
#if defined(ASIO_HAS_CO_AWAIT)
    using InitRet = decltype(::asio::async_initiate<CompletionToken, Sig>(
        std::declval<detail::AcquireExInitiation<::sluice::cxx::Lease>>(), token));
    if constexpr (detail::is_asio_awaitable<InitRet>::value) {
        const slc_err_t pre_rc = opts.op_pool.is_valid() ? SLC_OK : SLC_ERR_INVALID_ARG;
        const slc_gate_t gh = gate.native_handle();
        auto make_os = [gh, raw_cls, est_bytes, opts](detail::TrackedOpGuard g, auto tex) {
            using VEx = std::decay_t<decltype(tex)>;
            return detail::OneShotAcquireExInitiation<VEx, ::sluice::cxx::Lease>(
                gh, raw_cls, est_bytes, opts, std::move(g), std::move(tex));
        };
        return detail::awaitable_ex_coro<InitRet, Sig>(
            pre_rc, opts.target_engine, opts.assume_external_executor,
            detail::NoBoundExecutorTag{}, std::move(make_os),
            std::forward<CompletionToken>(token));
    } else {
        return ::asio::async_initiate<CompletionToken, Sig>(
            detail::AcquireExInitiation<::sluice::cxx::Lease>{
                gate.native_handle(), raw_cls, est_bytes, opts},
            token);
    }
#else
    return ::asio::async_initiate<CompletionToken, Sig>(
        detail::AcquireExInitiation<::sluice::cxx::Lease>{
            gate.native_handle(), raw_cls, est_bytes, opts},
        token);
#endif
}

template <typename CompletionToken>
auto async_acquire_ex(const ::sluice::cxx::ByteGate& gate,
                      ::sluice::cxx::LaneClass cls,
                      int64_t est_bytes,
                      const AcquireExOptions& opts,
                      CompletionToken&& token) {
    return async_acquire_ex(gate.ref(), cls, est_bytes, opts, std::forward<CompletionToken>(token));
}

template <typename CompletionToken>
auto async_acquire_ex(const ::sluice::cxx::ByteGate&&,
                      ::sluice::cxx::LaneClass,
                      int64_t,
                      const AcquireExOptions&,
                      CompletionToken&&) = delete;

// --- 3. async_acquire_ex (CQ bridge path, @SLUICE_1.3, 0 @SLUICE_1.4) ---
template <typename BridgeEx, typename CompletionToken>
auto async_acquire_ex(::sluice::cxx::GateRef gate,
                      basic_cq_asio_bridge<BridgeEx>& bridge,
                      ::sluice::cxx::LaneClass cls,
                      int64_t est_bytes,
                      const AcquireExOptions& opts,
                      CompletionToken&& token) {
    using Sig = void(std::error_code, ::sluice::cxx::Lease);
    const slc_lane_class_t raw_cls = static_cast<slc_lane_class_t>(cls);
    auto bst = detail::CqBridgeAccess<BridgeEx>::get_state(bridge);
#if defined(ASIO_HAS_CO_AWAIT)
    using InitRet = decltype(::asio::async_initiate<CompletionToken, Sig>(
        std::declval<detail::AcquireExCqInitiation<BridgeEx>>(), token));
    if constexpr (detail::is_asio_awaitable<InitRet>::value) {
        slc_err_t pre_rc = opts.op_pool.is_valid() ? SLC_OK : SLC_ERR_INVALID_ARG;
        if (pre_rc == SLC_OK) {
            pre_rc = detail::CqBridgeAccess<BridgeEx>::validate_op_dispatch_state(bst);
        }
        const slc_gate_t gh = gate.native_handle();
        auto make_os = [gh, bst = std::move(bst), raw_cls, est_bytes, opts](
                           detail::TrackedOpGuard g, auto tex) mutable {
            using VEx = std::decay_t<decltype(tex)>;
            return detail::OneShotAcquireExCqInitiation<BridgeEx, VEx>(
                gh, std::move(bst), raw_cls, est_bytes, opts, std::move(g), std::move(tex));
        };
        return detail::awaitable_ex_coro<InitRet, Sig>(
            pre_rc, opts.target_engine, opts.assume_external_executor,
            detail::NoBoundExecutorTag{}, std::move(make_os),
            std::forward<CompletionToken>(token));
    } else {
        return ::asio::async_initiate<CompletionToken, Sig>(
            detail::AcquireExCqInitiation<BridgeEx>{
                gate.native_handle(), std::move(bst), raw_cls, est_bytes, opts},
            token);
    }
#else
    return ::asio::async_initiate<CompletionToken, Sig>(
        detail::AcquireExCqInitiation<BridgeEx>{
            gate.native_handle(), std::move(bst), raw_cls, est_bytes, opts},
        token);
#endif
}

template <typename BridgeEx, typename CompletionToken>
auto async_acquire_ex(const ::sluice::cxx::ByteGate& gate,
                      basic_cq_asio_bridge<BridgeEx>& bridge,
                      ::sluice::cxx::LaneClass cls,
                      int64_t est_bytes,
                      const AcquireExOptions& opts,
                      CompletionToken&& token) {
    return async_acquire_ex(
        gate.ref(), bridge, cls, est_bytes, opts, std::forward<CompletionToken>(token));
}

template <typename BridgeEx, typename CompletionToken>
auto async_acquire_ex(const ::sluice::cxx::ByteGate&&,
                      basic_cq_asio_bridge<BridgeEx>&,
                      ::sluice::cxx::LaneClass,
                      int64_t,
                      const AcquireExOptions&,
                      CompletionToken&&) = delete;

// --- 4. async_acquire_ex (legacy sluice::ByteGate&, @SLUICE_1.3) ---
template <typename CompletionToken>
auto async_acquire_ex(::sluice::ByteGate& gate,
                      slc_lane_class_t cls,
                      int64_t est_bytes,
                      const AcquireExOptions& opts,
                      CompletionToken&& token) {
    using Sig = void(std::error_code, ::sluice::LeaseGuard);
#if defined(ASIO_HAS_CO_AWAIT)
    using InitRet = decltype(::asio::async_initiate<CompletionToken, Sig>(
        std::declval<detail::AcquireExInitiation<::sluice::LeaseGuard>>(), token));
    if constexpr (detail::is_asio_awaitable<InitRet>::value) {
        const slc_err_t pre_rc = opts.op_pool.is_valid() ? SLC_OK : SLC_ERR_INVALID_ARG;
        const slc_gate_t gh = gate.native_handle();
        auto make_os = [gh, cls, est_bytes, opts](detail::TrackedOpGuard g, auto tex) {
            using VEx = std::decay_t<decltype(tex)>;
            return detail::OneShotAcquireExInitiation<VEx, ::sluice::LeaseGuard>(
                gh, cls, est_bytes, opts, std::move(g), std::move(tex));
        };
        return detail::awaitable_ex_coro<InitRet, Sig>(
            pre_rc, opts.target_engine, opts.assume_external_executor,
            detail::NoBoundExecutorTag{}, std::move(make_os),
            std::forward<CompletionToken>(token));
    } else {
        return ::asio::async_initiate<CompletionToken, Sig>(
            detail::AcquireExInitiation<::sluice::LeaseGuard>{
                gate.native_handle(), cls, est_bytes, opts},
            token);
    }
#else
    return ::asio::async_initiate<CompletionToken, Sig>(
        detail::AcquireExInitiation<::sluice::LeaseGuard>{
            gate.native_handle(), cls, est_bytes, opts},
        token);
#endif
}

// --- 5. async_with_permit_ex (@SLUICE_1.3, 0 @SLUICE_1.4) ---
template <typename SyncLeafFn, typename CompletionToken>
auto async_with_permit_ex(::sluice::cxx::LaneRef lane,
                          ::sluice::cxx::LaneClass cls,
                          const LaneExOptions& opts,
                          SyncLeafFn&& leaf_fn,
                          CompletionToken&& token) {
    using DecayFn = std::decay_t<SyncLeafFn>;
    static_assert(std::is_nothrow_invocable_v<DecayFn&, uint32_t, void*>,
                  "SyncLeafFn must be nothrow invocable with (uint32_t permit_id, void* permit_ctx)");
    using LeafRet = typename std::invoke_result<DecayFn&, uint32_t, void*>::type;
    static_assert(std::is_void_v<LeafRet> ||
                      std::is_same_v<LeafRet, slc_err_t> ||
                      std::is_same_v<LeafRet, ::sluice::cxx::Status>,
                  "SyncLeafFn must return void, slc_err_t, or sluice::cxx::Status");
    using Sig = void(std::error_code, slc_err_t);
    const slc_lane_class_t raw_cls = static_cast<slc_lane_class_t>(cls);
#if defined(ASIO_HAS_CO_AWAIT)
    using InitRet = decltype(::asio::async_initiate<CompletionToken, Sig>(
        std::declval<detail::LaneExInitiation<DecayFn>>(), token));
    if constexpr (detail::is_asio_awaitable<InitRet>::value) {
        const slc_err_t pre_rc = opts.op_pool.is_valid() ? SLC_OK : SLC_ERR_INVALID_ARG;
        const slc_lane_t lh = lane.native_handle();
        auto make_os = [lh, raw_cls, opts, fn = DecayFn(std::forward<SyncLeafFn>(leaf_fn))](
                           detail::TrackedOpGuard g, auto tex) mutable {
            using VEx = std::decay_t<decltype(tex)>;
            return detail::OneShotLaneExInitiation<DecayFn, VEx>(
                lh, raw_cls, opts, std::move(fn), std::move(g), std::move(tex));
        };
        return detail::awaitable_ex_coro<InitRet, Sig>(
            pre_rc, opts.target_engine, opts.assume_external_executor,
            detail::NoBoundExecutorTag{}, std::move(make_os),
            std::forward<CompletionToken>(token));
    } else {
        return ::asio::async_initiate<CompletionToken, Sig>(
            detail::LaneExInitiation<DecayFn>{
                lane.native_handle(), raw_cls, opts, std::forward<SyncLeafFn>(leaf_fn)},
            token);
    }
#else
    return ::asio::async_initiate<CompletionToken, Sig>(
        detail::LaneExInitiation<DecayFn>{
            lane.native_handle(), raw_cls, opts, std::forward<SyncLeafFn>(leaf_fn)},
        token);
#endif
}

template <typename SyncLeafFn, typename CompletionToken>
auto async_with_permit_ex(const ::sluice::cxx::ResourceLane& lane,
                          ::sluice::cxx::LaneClass cls,
                          const LaneExOptions& opts,
                          SyncLeafFn&& leaf_fn,
                          CompletionToken&& token) {
    return async_with_permit_ex(
        lane.ref(), cls, opts, std::forward<SyncLeafFn>(leaf_fn),
        std::forward<CompletionToken>(token));
}

template <typename SyncLeafFn, typename CompletionToken>
auto async_with_permit_ex(const ::sluice::cxx::ResourceLane&&,
                          ::sluice::cxx::LaneClass,
                          const LaneExOptions&,
                          SyncLeafFn&&,
                          CompletionToken&&) = delete;

template <typename SyncLeafFn, typename CompletionToken>
auto async_with_permit_ex(::sluice::ResourceLane& lane,
                          slc_lane_class_t cls,
                          const LaneExOptions& opts,
                          SyncLeafFn&& leaf_fn,
                          CompletionToken&& token) {
    return async_with_permit_ex(
        ::sluice::cxx::LaneRef::from_native(lane.native_handle()),
        static_cast<::sluice::cxx::LaneClass>(cls),
        opts,
        std::forward<SyncLeafFn>(leaf_fn),
        std::forward<CompletionToken>(token));
}

// --- 6. try_acquire_permit & async_acquire_permit (@SLUICE_1.4) ---
[[nodiscard]] inline ::sluice::cxx::Expected<::sluice::cxx::PermitGuard, ::sluice::cxx::Error>
try_acquire_permit(::sluice::cxx::TokenLaneRef lane,
                   ::sluice::cxx::LaneClass cls,
                   uint32_t ordinal = 0u,
                   ::sluice::cxx::GroupRef group = {}) noexcept {
    return lane.try_acquire_permit(cls, ordinal, group);
}

[[nodiscard]] inline ::sluice::cxx::Expected<::sluice::cxx::PermitGuard, ::sluice::cxx::Error>
try_acquire_permit(const ::sluice::cxx::TokenResourceLane& lane,
                   ::sluice::cxx::LaneClass cls,
                   uint32_t ordinal = 0u,
                   ::sluice::cxx::GroupRef group = {}) noexcept {
    return lane.try_acquire_permit(cls, ordinal, group);
}

::sluice::cxx::Expected<::sluice::cxx::PermitGuard, ::sluice::cxx::Error>
try_acquire_permit(const ::sluice::cxx::TokenResourceLane&&,
                   ::sluice::cxx::LaneClass,
                   uint32_t = 0u,
                   ::sluice::cxx::GroupRef = {}) = delete;

template <typename PermitT>
[[nodiscard]] inline ::sluice::cxx::Expected<::sluice::cxx::TypedPermitGuard<PermitT>, ::sluice::cxx::Error>
try_acquire_permit(::sluice::cxx::TypedTokenLaneRef<PermitT> lane,
                   ::sluice::cxx::LaneClass cls,
                   uint32_t ordinal = 0u,
                   ::sluice::cxx::GroupRef group = {}) noexcept {
    return lane.try_acquire_permit(cls, ordinal, group);
}

template <typename PermitT>
[[nodiscard]] inline ::sluice::cxx::Expected<::sluice::cxx::TypedPermitGuard<PermitT>, ::sluice::cxx::Error>
try_acquire_permit(const ::sluice::cxx::TypedTokenResourceLane<PermitT>& lane,
                   ::sluice::cxx::LaneClass cls,
                   uint32_t ordinal = 0u,
                   ::sluice::cxx::GroupRef group = {}) noexcept {
    return lane.try_acquire_permit(cls, ordinal, group);
}

template <typename PermitT>
auto try_acquire_permit(const ::sluice::cxx::TypedTokenResourceLane<PermitT>&&,
                        ::sluice::cxx::LaneClass,
                        uint32_t = 0u,
                        ::sluice::cxx::GroupRef = {}) = delete;

template <typename BridgeEx, typename CompletionToken>
auto async_acquire_permit(::sluice::cxx::TokenLaneRef lane,
                          basic_cq_asio_bridge<BridgeEx>& bridge,
                          ::sluice::cxx::LaneClass cls,
                          const PermitAcquireOptions& opts,
                          CompletionToken&& token) {
    using GuardT = ::sluice::cxx::PermitGuard;
    using Sig = void(std::error_code, GuardT);
    const slc_lane_class_t raw_cls = static_cast<slc_lane_class_t>(cls);
    auto bst = detail::CqBridgeAccess<BridgeEx>::get_state(bridge);
#if defined(ASIO_HAS_CO_AWAIT)
    using InitRet = decltype(::asio::async_initiate<CompletionToken, Sig>(
        std::declval<detail::PermitInitiation<GuardT, BridgeEx>>(), token));
    if constexpr (detail::is_asio_awaitable<InitRet>::value) {
        slc_err_t pre_rc = opts.op_pool.is_valid() ? SLC_OK : SLC_ERR_INVALID_ARG;
        if (pre_rc == SLC_OK) {
            pre_rc = detail::CqBridgeAccess<BridgeEx>::validate_op_dispatch_state(bst);
        }
        const slc_lane_t lh = lane.native_handle();
        auto make_os = [lh, bst = std::move(bst), raw_cls, opts](
                           detail::TrackedOpGuard g, auto tex) mutable {
            using VEx = std::decay_t<decltype(tex)>;
            return detail::OneShotPermitInitiation<GuardT, BridgeEx, VEx>(
                lh, std::move(bst), raw_cls, opts, std::move(g), std::move(tex));
        };
        return detail::awaitable_ex_coro<InitRet, Sig>(
            pre_rc, opts.target_engine, opts.assume_external_executor,
            detail::NoBoundExecutorTag{}, std::move(make_os),
            std::forward<CompletionToken>(token));
    } else {
        return ::asio::async_initiate<CompletionToken, Sig>(
            detail::PermitInitiation<GuardT, BridgeEx>{
                lane.native_handle(), std::move(bst), raw_cls, opts},
            token);
    }
#else
    return ::asio::async_initiate<CompletionToken, Sig>(
        detail::PermitInitiation<GuardT, BridgeEx>{
            lane.native_handle(), std::move(bst), raw_cls, opts},
        token);
#endif
}

template <typename BridgeEx, typename CompletionToken>
auto async_acquire_permit(const ::sluice::cxx::TokenResourceLane& lane,
                          basic_cq_asio_bridge<BridgeEx>& bridge,
                          ::sluice::cxx::LaneClass cls,
                          const PermitAcquireOptions& opts,
                          CompletionToken&& token) {
    return async_acquire_permit(
        lane.ref(), bridge, cls, opts, std::forward<CompletionToken>(token));
}

template <typename BridgeEx, typename CompletionToken>
auto async_acquire_permit(const ::sluice::cxx::TokenResourceLane&&,
                          basic_cq_asio_bridge<BridgeEx>&,
                          ::sluice::cxx::LaneClass,
                          const PermitAcquireOptions&,
                          CompletionToken&&) = delete;

template <typename PermitT, typename BridgeEx, typename CompletionToken>
auto async_acquire_permit(::sluice::cxx::TypedTokenLaneRef<PermitT> lane,
                          basic_cq_asio_bridge<BridgeEx>& bridge,
                          ::sluice::cxx::LaneClass cls,
                          const PermitAcquireOptions& opts,
                          CompletionToken&& token) {
    using GuardT = ::sluice::cxx::TypedPermitGuard<PermitT>;
    using Sig = void(std::error_code, GuardT);
    const slc_lane_class_t raw_cls = static_cast<slc_lane_class_t>(cls);
    auto bst = detail::CqBridgeAccess<BridgeEx>::get_state(bridge);
#if defined(ASIO_HAS_CO_AWAIT)
    using InitRet = decltype(::asio::async_initiate<CompletionToken, Sig>(
        std::declval<detail::PermitInitiation<GuardT, BridgeEx>>(), token));
    if constexpr (detail::is_asio_awaitable<InitRet>::value) {
        slc_err_t pre_rc = opts.op_pool.is_valid() ? SLC_OK : SLC_ERR_INVALID_ARG;
        if (pre_rc == SLC_OK) {
            pre_rc = detail::CqBridgeAccess<BridgeEx>::validate_op_dispatch_state(bst);
        }
        const slc_lane_t lh = lane.native_handle();
        auto make_os = [lh, bst = std::move(bst), raw_cls, opts](
                           detail::TrackedOpGuard g, auto tex) mutable {
            using VEx = std::decay_t<decltype(tex)>;
            return detail::OneShotPermitInitiation<GuardT, BridgeEx, VEx>(
                lh, std::move(bst), raw_cls, opts, std::move(g), std::move(tex));
        };
        return detail::awaitable_ex_coro<InitRet, Sig>(
            pre_rc, opts.target_engine, opts.assume_external_executor,
            detail::NoBoundExecutorTag{}, std::move(make_os),
            std::forward<CompletionToken>(token));
    } else {
        return ::asio::async_initiate<CompletionToken, Sig>(
            detail::PermitInitiation<GuardT, BridgeEx>{
                lane.native_handle(), std::move(bst), raw_cls, opts},
            token);
    }
#else
    return ::asio::async_initiate<CompletionToken, Sig>(
        detail::PermitInitiation<GuardT, BridgeEx>{
            lane.native_handle(), std::move(bst), raw_cls, opts},
        token);
#endif
}

template <typename PermitT, typename BridgeEx, typename CompletionToken>
auto async_acquire_permit(const ::sluice::cxx::TypedTokenResourceLane<PermitT>& lane,
                          basic_cq_asio_bridge<BridgeEx>& bridge,
                          ::sluice::cxx::LaneClass cls,
                          const PermitAcquireOptions& opts,
                          CompletionToken&& token) {
    return async_acquire_permit(
        lane.ref(), bridge, cls, opts, std::forward<CompletionToken>(token));
}

template <typename PermitT, typename BridgeEx, typename CompletionToken>
auto async_acquire_permit(const ::sluice::cxx::TypedTokenResourceLane<PermitT>&&,
                          basic_cq_asio_bridge<BridgeEx>&,
                          ::sluice::cxx::LaneClass,
                          const PermitAcquireOptions&,
                          CompletionToken&&) = delete;

// ============================================================================
// SLUICE_1.5 Parity Wrappers (0-ABI, inline/template only, 0 SLUICE_1.0 drift)
// ============================================================================

namespace detail {

[[nodiscard]] inline std::error_code status_to_ec(const ::sluice::cxx::Status& st) noexcept {
    return st.has_value() ? std::error_code{} : ::sluice::asio::make_error_code(st.error());
}

[[nodiscard]] inline std::error_code rc_to_ec(slc_err_t rc) noexcept {
    return rc == SLC_OK ? std::error_code{} : ::sluice::asio::make_error_code(rc);
}

template <typename HandlerT,
          bool HasBoundEx = !std::is_same_v<
              ::asio::associated_executor_t<HandlerT, detail::NoBoundExecutorTag>,
              detail::NoBoundExecutorTag>>
struct ManualPullStepHandlerExBase {
    HandlerT handler;

    explicit ManualPullStepHandlerExBase(HandlerT&& h) noexcept(
        std::is_nothrow_move_constructible_v<HandlerT>)
        : handler(std::move(h)) {}
    explicit ManualPullStepHandlerExBase(const HandlerT& h) noexcept(
        std::is_nothrow_copy_constructible_v<HandlerT>)
        : handler(h) {}
};

template <typename HandlerT>
struct ManualPullStepHandlerExBase<HandlerT, true> {
    HandlerT handler;

    using executor_type = ::asio::associated_executor_t<HandlerT, detail::NoBoundExecutorTag>;

    explicit ManualPullStepHandlerExBase(HandlerT&& h) noexcept(
        std::is_nothrow_move_constructible_v<HandlerT>)
        : handler(std::move(h)) {}
    explicit ManualPullStepHandlerExBase(const HandlerT& h) noexcept(
        std::is_nothrow_copy_constructible_v<HandlerT>)
        : handler(h) {}

    executor_type get_executor() const noexcept {
        return ::asio::get_associated_executor(handler, detail::NoBoundExecutorTag{});
    }
};

template <typename CommitterT, typename HandlerT>
struct ManualPullStepHandler : ManualPullStepHandlerExBase<HandlerT> {
    using Base = ManualPullStepHandlerExBase<HandlerT>;
    using allocator_type = ::asio::associated_allocator_t<HandlerT>;
    using cancellation_slot_type = ::asio::associated_cancellation_slot_t<HandlerT>;

    CommitterT* self;

    template <typename H>
    ManualPullStepHandler(CommitterT* s, H&& h) noexcept(
        std::is_nothrow_constructible_v<Base, H&&>)
        : Base(std::forward<H>(h)), self(s) {}

    allocator_type get_allocator() const noexcept {
        return ::asio::get_associated_allocator(this->handler);
    }

    cancellation_slot_type get_cancellation_slot() const noexcept {
        return ::asio::get_associated_cancellation_slot(this->handler);
    }

    template <typename SummaryT = typename CommitterT::summary_type>
    void operator()(std::error_code ec, ::sluice::cxx::CqDrainResult res) {
        SummaryT summary{};
        if (!ec) {
            summary = self->on_cq_batch(res.events);
        }
        std::move(this->handler)(ec, std::move(summary));
    }
};

template <typename CommitterT, typename BridgeT>
struct ManualPullWaitStepInitiation {
    CommitterT* self;
    BridgeT* bridge;
    ::sluice::cxx::Span<::sluice::cxx::CqEvent> scratch;

    template <typename Handler>
    void operator()(Handler&& handler) const {
        using HandlerT = std::decay_t<Handler>;
        bridge->async_wait_batch(
            scratch,
            ManualPullStepHandler<CommitterT, HandlerT>(self, std::forward<Handler>(handler)));
    }
};

} // namespace detail

// --- 1. Read-only thread context query (@SLUICE_1.5) ---

[[nodiscard]] inline ::sluice::cxx::ThreadContextFlags thread_context_flags() noexcept {
    return ::sluice::cxx::current_thread_context();
}

[[nodiscard]] inline bool in_worker_context() noexcept {
    return ::sluice::cxx::has_flag(
        thread_context_flags(), ::sluice::cxx::ThreadContextFlags::in_worker);
}

[[nodiscard]] inline bool in_callback_context() noexcept {
    return ::sluice::cxx::has_flag(
        thread_context_flags(), ::sluice::cxx::ThreadContextFlags::in_callback);
}

[[nodiscard]] inline bool in_wake_fn_context() noexcept {
    return ::sluice::cxx::has_flag(
        thread_context_flags(), ::sluice::cxx::ThreadContextFlags::in_wake_fn);
}

[[nodiscard]] inline bool in_committer_callback_context() noexcept {
    return ::sluice::cxx::has_flag(
        thread_context_flags(), ::sluice::cxx::ThreadContextFlags::in_committer_cb);
}

// --- 2. ByteGate dynamic budget reconfiguration (@SLUICE_1.5) ---

[[nodiscard]] inline std::error_code set_budget(
    ::sluice::cxx::GateRef gate,
    int64_t new_total_bytes,
    int64_t new_fast_reserve_bytes = 0) noexcept {
    return detail::status_to_ec(gate.set_budget(new_total_bytes, new_fast_reserve_bytes));
}

[[nodiscard]] inline std::error_code set_budget(
    const ::sluice::cxx::ByteGate& gate,
    int64_t new_total_bytes,
    int64_t new_fast_reserve_bytes = 0) noexcept {
    return set_budget(gate.ref(), new_total_bytes, new_fast_reserve_bytes);
}

std::error_code set_budget(
    const ::sluice::cxx::ByteGate&&, int64_t, int64_t = 0) = delete;

[[nodiscard]] inline std::error_code set_budget(
    ::sluice::ByteGate& gate,
    int64_t new_total_bytes,
    int64_t new_fast_reserve_bytes = 0) noexcept {
    if (gate.native_handle() == nullptr) {
        return ::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG);
    }
    return detail::rc_to_ec(
        slc_gate_set_budget(gate.native_handle(), new_total_bytes, new_fast_reserve_bytes));
}

std::error_code set_budget(
    ::sluice::ByteGate&&, int64_t, int64_t = 0) = delete;

// --- 3. Atomic in-place lease resize (@SLUICE_1.5) ---

[[nodiscard]] inline std::error_code try_resize_lease(
    ::sluice::cxx::Lease& lease,
    int64_t new_bytes) noexcept {
    return detail::status_to_ec(lease.try_resize(new_bytes));
}

[[nodiscard]] inline std::error_code try_resize_lease(
    ::sluice::cxx::Lease& lease,
    ::sluice::cxx::LaneClass new_cls,
    int64_t new_bytes) noexcept {
    return detail::status_to_ec(lease.try_resize(new_cls, new_bytes));
}

[[nodiscard]] inline std::error_code try_resize_lease(
    ::sluice::LeaseGuard& lease,
    int64_t new_bytes) noexcept {
    if (lease.gate() == nullptr || lease.token() == 0u) {
        return ::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG);
    }
    return detail::rc_to_ec(
        slc_gate_try_resize_lease(lease.gate(), lease.token(), SLC_LANE_KEEP, new_bytes));
}

[[nodiscard]] inline std::error_code try_resize_lease(
    ::sluice::LeaseGuard& lease,
    slc_lane_class_t new_cls,
    int64_t new_bytes) noexcept {
    if (lease.gate() == nullptr || lease.token() == 0u) {
        return ::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG);
    }
    return detail::rc_to_ec(
        slc_gate_try_resize_lease(lease.gate(), lease.token(), new_cls, new_bytes));
}

// --- 4. ResourceLane dynamic concurrency limit (@SLUICE_1.5) ---

[[nodiscard]] inline std::error_code set_limit(
    ::sluice::cxx::LaneRef lane,
    uint32_t new_active_limit,
    uint32_t new_fast_reserve_k = 0u) noexcept {
    return detail::status_to_ec(lane.set_limit(new_active_limit, new_fast_reserve_k));
}

[[nodiscard]] inline std::error_code set_limit(
    ::sluice::cxx::TokenLaneRef lane,
    uint32_t new_active_limit,
    uint32_t new_fast_reserve_k = 0u) noexcept {
    return detail::status_to_ec(lane.set_limit(new_active_limit, new_fast_reserve_k));
}

template <typename PermitT>
[[nodiscard]] inline std::error_code set_limit(
    ::sluice::cxx::TypedTokenLaneRef<PermitT> lane,
    uint32_t new_active_limit,
    uint32_t new_fast_reserve_k = 0u) noexcept {
    return detail::status_to_ec(lane.set_limit(new_active_limit, new_fast_reserve_k));
}

[[nodiscard]] inline std::error_code set_limit(
    const ::sluice::cxx::ResourceLane& lane,
    uint32_t new_active_limit,
    uint32_t new_fast_reserve_k = 0u) noexcept {
    return set_limit(lane.ref(), new_active_limit, new_fast_reserve_k);
}

std::error_code set_limit(
    const ::sluice::cxx::ResourceLane&&, uint32_t, uint32_t = 0u) = delete;

[[nodiscard]] inline std::error_code set_limit(
    const ::sluice::cxx::TokenResourceLane& lane,
    uint32_t new_active_limit,
    uint32_t new_fast_reserve_k = 0u) noexcept {
    return set_limit(lane.ref(), new_active_limit, new_fast_reserve_k);
}

std::error_code set_limit(
    const ::sluice::cxx::TokenResourceLane&&, uint32_t, uint32_t = 0u) = delete;

template <typename PermitT>
[[nodiscard]] inline std::error_code set_limit(
    const ::sluice::cxx::TypedTokenResourceLane<PermitT>& lane,
    uint32_t new_active_limit,
    uint32_t new_fast_reserve_k = 0u) noexcept {
    return set_limit(lane.ref(), new_active_limit, new_fast_reserve_k);
}

template <typename PermitT>
std::error_code set_limit(
    const ::sluice::cxx::TypedTokenResourceLane<PermitT>&&, uint32_t, uint32_t = 0u) = delete;

[[nodiscard]] inline std::error_code set_limit(
    ::sluice::ResourceLane& lane,
    uint32_t new_active_limit,
    uint32_t new_fast_reserve_k = 0u) noexcept {
    if (lane.native_handle() == nullptr) {
        return ::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG);
    }
    return detail::rc_to_ec(
        slc_lane_set_limit(lane.native_handle(), new_active_limit, new_fast_reserve_k));
}

std::error_code set_limit(
    ::sluice::ResourceLane&&, uint32_t, uint32_t = 0u) = delete;

// --- 5. Streaming MANUAL_PULL OrderedCommitter adapter (@SLUICE_1.5) ---

struct ManualPullBatchSummary {
    bool ready_seen = false;
    bool done_seen = false;
    bool retired = false;
    std::error_code done_ec{};
    std::size_t foreign_events = 0u;
};

template <typename T, typename Deleter = std::default_delete<T>>
class basic_manual_pull_committer {
public:
    using session_type = ::sluice::cxx::ManualPullSession<T, Deleter>;
    using summary_type = ManualPullBatchSummary;
    using element_type = T;
    using deleter_type = Deleter;
    using pointer_type = typename session_type::pointer_type;
    using handoff_type = typename session_type::handoff_type;

    basic_manual_pull_committer() noexcept = default;
    basic_manual_pull_committer(const basic_manual_pull_committer&) = delete;
    basic_manual_pull_committer& operator=(const basic_manual_pull_committer&) = delete;
    basic_manual_pull_committer(basic_manual_pull_committer&&) = delete;
    basic_manual_pull_committer& operator=(basic_manual_pull_committer&&) = delete;
    ~basic_manual_pull_committer() noexcept = default;

    // 1. Non-null function-pointer NTTP start
    template <auto SinkFn,
              typename BridgeEx,
              typename = decltype(std::declval<session_type&>().template start<SinkFn>(
                  std::declval<::sluice::cxx::Engine&>(),
                  std::declval<::sluice::cxx::CqRef>(),
                  std::declval<const ::sluice::cxx::ManualPullConfig&>()))>
    [[nodiscard]] std::error_code start(
        ::sluice::cxx::Engine& eng,
        basic_cq_asio_bridge<BridgeEx>& bridge,
        const ::sluice::cxx::ManualPullConfig& cfg) noexcept {
        if (bridge.mode() != CqBridgeMode::batch_wait) {
            return ::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG);
        }
        const ::sluice::cxx::CqRef cq = bridge.cq_ref();
        if (!cq.valid()) {
            return ::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG);
        }
        return detail::status_to_ec(session_.template start<SinkFn>(eng, cq, cfg));
    }

    // 2. Non-null function-pointer NTTP start with typed Ctx*
    template <auto SinkFn,
              typename Ctx,
              typename BridgeEx,
              typename = decltype(std::declval<session_type&>().template start<SinkFn, Ctx>(
                  std::declval<::sluice::cxx::Engine&>(),
                  std::declval<::sluice::cxx::CqRef>(),
                  std::declval<const ::sluice::cxx::ManualPullConfig&>(),
                  std::declval<Ctx*>()))>
    [[nodiscard]] std::error_code start(
        ::sluice::cxx::Engine& eng,
        basic_cq_asio_bridge<BridgeEx>& bridge,
        const ::sluice::cxx::ManualPullConfig& cfg,
        Ctx* sink_ctx) noexcept {
        if (bridge.mode() != CqBridgeMode::batch_wait) {
            return ::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG);
        }
        const ::sluice::cxx::CqRef cq = bridge.cq_ref();
        if (!cq.valid()) {
            return ::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG);
        }
        return detail::status_to_ec(session_.template start<SinkFn, Ctx>(eng, cq, cfg, sink_ctx));
    }

    // 3. Caller-owned class-type lvalue callable start
    template <typename SinkFn,
              typename BridgeEx,
              typename = decltype(std::declval<session_type&>().start(
                  std::declval<::sluice::cxx::Engine&>(),
                  std::declval<::sluice::cxx::CqRef>(),
                  std::declval<const ::sluice::cxx::ManualPullConfig&>(),
                  std::declval<SinkFn&>()))>
    [[nodiscard]] std::error_code start(
        ::sluice::cxx::Engine& eng,
        basic_cq_asio_bridge<BridgeEx>& bridge,
        const ::sluice::cxx::ManualPullConfig& cfg,
        SinkFn& sink) noexcept {
        if (bridge.mode() != CqBridgeMode::batch_wait) {
            return ::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG);
        }
        const ::sluice::cxx::CqRef cq = bridge.cq_ref();
        if (!cq.valid()) {
            return ::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG);
        }
        return detail::status_to_ec(session_.start(eng, cq, cfg, sink));
    }

    template <typename SinkFn,
              typename BridgeEx,
              std::enable_if_t<!std::is_lvalue_reference_v<SinkFn>, int> = 0>
    std::error_code start(
        ::sluice::cxx::Engine&,
        basic_cq_asio_bridge<BridgeEx>&,
        const ::sluice::cxx::ManualPullConfig&,
        SinkFn&&) = delete;

    [[nodiscard]] std::error_code try_submit(uint64_t ordinal, pointer_type& artifact) noexcept {
        return detail::status_to_ec(session_.try_submit(ordinal, artifact));
    }

    [[nodiscard]] std::error_code try_submit(uint64_t ordinal, pointer_type&& artifact) noexcept {
        return detail::status_to_ec(session_.try_submit(ordinal, std::move(artifact)));
    }

    template <typename U, typename D2,
              std::enable_if_t<!std::is_same_v<std::unique_ptr<U, D2>, pointer_type>, int> = 0>
    std::error_code try_submit(uint64_t, std::unique_ptr<U, D2>&&) = delete;

    template <typename U, typename D2,
              std::enable_if_t<!std::is_same_v<std::unique_ptr<U, D2>, pointer_type>, int> = 0>
    std::error_code try_submit(uint64_t, std::unique_ptr<U, D2>&) = delete;

    template <typename U, typename D2,
              std::enable_if_t<!std::is_same_v<std::unique_ptr<U, D2>, pointer_type>, int> = 0>
    std::error_code try_submit(uint64_t, const std::unique_ptr<U, D2>&) = delete;

    std::error_code try_submit(uint64_t, std::nullptr_t) = delete;

    [[nodiscard]] std::error_code try_submit_raw(uint64_t ordinal, T* artifact) noexcept {
        return detail::status_to_ec(session_.try_submit_raw(ordinal, artifact));
    }

    [[nodiscard]] std::error_code finish(uint64_t final_total_items) noexcept {
        return detail::status_to_ec(session_.finish(final_total_items));
    }

    [[nodiscard]] ::sluice::cxx::CommitterDrainResult drain_ready(uint32_t max_items) noexcept {
        return session_.drain_ready(max_items);
    }

    [[nodiscard]] ::sluice::cxx::Expected<::sluice::cxx::CommitterStats, ::sluice::cxx::Error>
    stats() const noexcept {
        return session_.stats();
    }

    [[nodiscard]] bool is_done() const noexcept { return session_.is_done(); }

    [[nodiscard]] std::error_code done_error() const noexcept {
        return detail::status_to_ec(session_.done_status());
    }

    [[nodiscard]] bool has_ready_pending() const noexcept { return session_.has_ready_pending(); }

    [[nodiscard]] bool is_retired() const noexcept { return session_.is_retired(); }

    [[nodiscard]] ::sluice::cxx::ManualPullSessionState state() const noexcept {
        return session_.state();
    }

    [[nodiscard]] slc_committer_t native_handle() const noexcept {
        return session_.native_handle();
    }

    [[nodiscard]] ::sluice::cxx::ManualPullEventAction on_cq_event(
        const ::sluice::cxx::CqEvent& ev) noexcept {
        return session_.on_cq_event(ev);
    }

    [[nodiscard]] ManualPullBatchSummary on_cq_batch(
        ::sluice::cxx::Span<const ::sluice::cxx::CqEvent> events) noexcept {
        ManualPullBatchSummary summary{};
        for (std::size_t i = 0u; i < events.size(); ++i) {
            const auto action = session_.on_cq_event(events[i]);
            switch (action) {
                case ::sluice::cxx::ManualPullEventAction::ready:
                    summary.ready_seen = true;
                    break;
                case ::sluice::cxx::ManualPullEventAction::done:
                    summary.done_seen = true;
                    summary.done_ec = detail::status_to_ec(session_.done_status());
                    break;
                case ::sluice::cxx::ManualPullEventAction::retired:
                    summary.retired = true;
                    if (session_.is_done()) {
                        summary.done_seen = true;
                        summary.done_ec = detail::status_to_ec(session_.done_status());
                    }
                    break;
                case ::sluice::cxx::ManualPullEventAction::not_mine:
                    ++summary.foreign_events;
                    break;
                case ::sluice::cxx::ManualPullEventAction::stale_consumed:
                    break;
            }
        }
        if (session_.is_retired()) {
            summary.retired = true;
        }
        return summary;
    }

    [[nodiscard]] std::error_code begin_retire() noexcept {
        return detail::status_to_ec(session_.begin_retire());
    }

    [[nodiscard]] std::error_code mark_dedicated_cq_destroyed() noexcept {
        return detail::status_to_ec(session_.mark_dedicated_cq_destroyed());
    }

    [[nodiscard]] std::error_code reset_if_retired() noexcept {
        return detail::status_to_ec(session_.reset_if_retired());
    }

    template <typename BridgeEx, typename CompletionToken>
    auto async_wait_step(basic_cq_asio_bridge<BridgeEx>& bridge,
                         ::sluice::cxx::Span<::sluice::cxx::CqEvent> scratch,
                         CompletionToken&& token) {
        using Sig = void(std::error_code, ManualPullBatchSummary);
        using Init = detail::ManualPullWaitStepInitiation<
            basic_manual_pull_committer, basic_cq_asio_bridge<BridgeEx>>;
        return ::asio::async_initiate<CompletionToken, Sig>(
            Init{this, &bridge, scratch}, token);
    }

    [[nodiscard]] session_type& session() noexcept { return session_; }
    [[nodiscard]] const session_type& session() const noexcept { return session_; }

private:
    session_type session_{};
};

// --- 6. SLUICE_1.6 TraceRing control & drain wrappers (@SLUICE_1.6) ---

[[nodiscard]] inline std::error_code set_trace_mask(
    ::sluice::cxx::EngineRef eng,
    ::sluice::cxx::TraceMask mask) noexcept {
    if (!eng.valid()) {
        return ::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG);
    }
    return detail::rc_to_ec(
        slc_engine_set_trace_mask(eng.native_handle(), static_cast<uint32_t>(mask)));
}

[[nodiscard]] inline std::error_code set_trace_mask(
    const ::sluice::cxx::Engine& eng,
    ::sluice::cxx::TraceMask mask) noexcept {
    return set_trace_mask(eng.ref(), mask);
}

std::error_code set_trace_mask(
    const ::sluice::cxx::Engine&&, ::sluice::cxx::TraceMask) = delete;

[[nodiscard]] inline std::error_code set_trace_mask(
    ::sluice::Engine& eng,
    uint32_t mask) noexcept {
    if (eng.native_handle() == nullptr) {
        return ::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG);
    }
    return detail::rc_to_ec(slc_engine_set_trace_mask(eng.native_handle(), mask));
}

std::error_code set_trace_mask(
    ::sluice::Engine&&, uint32_t) = delete;

[[nodiscard]] inline std::error_code get_trace_mask(
    ::sluice::cxx::EngineRef eng,
    ::sluice::cxx::TraceMask& out_mask) noexcept {
    if (!eng.valid()) {
        return ::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG);
    }
    uint32_t raw_mask = 0u;
    const slc_err_t rc = slc_engine_get_trace_mask(eng.native_handle(), &raw_mask);
    if (rc == SLC_OK) {
        out_mask = static_cast<::sluice::cxx::TraceMask>(raw_mask);
    }
    return detail::rc_to_ec(rc);
}

[[nodiscard]] inline std::error_code get_trace_mask(
    const ::sluice::cxx::Engine& eng,
    ::sluice::cxx::TraceMask& out_mask) noexcept {
    return get_trace_mask(eng.ref(), out_mask);
}

std::error_code get_trace_mask(
    const ::sluice::cxx::Engine&&, ::sluice::cxx::TraceMask&) = delete;

[[nodiscard]] inline std::error_code get_trace_mask(
    const ::sluice::Engine& eng,
    uint32_t& out_mask) noexcept {
    if (eng.native_handle() == nullptr) {
        return ::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG);
    }
    return detail::rc_to_ec(slc_engine_get_trace_mask(eng.native_handle(), &out_mask));
}

std::error_code get_trace_mask(
    const ::sluice::Engine&&, uint32_t&) = delete;

[[nodiscard]] inline std::error_code drain_trace(
    ::sluice::cxx::EngineRef eng,
    ::sluice::cxx::Span<slc_trace_event_t> out,
    ::sluice::cxx::TraceDrainResult& out_result) noexcept {
    if (!eng.valid()) {
        return ::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG);
    }
    ::sluice::cxx::TraceDrainResult res{};
    uint32_t raw_flags = 0u;
    const slc_err_t rc = slc_engine_drain_trace(
        eng.native_handle(),
        out.empty() ? nullptr : out.data(),
        out.size(),
        &res.count,
        &res.dropped_total,
        &raw_flags);
    if (rc == SLC_OK) {
        res.flags = static_cast<::sluice::cxx::TraceDrainFlags>(raw_flags);
        out_result = res;
    }
    return detail::rc_to_ec(rc);
}

[[nodiscard]] inline std::error_code drain_trace(
    const ::sluice::cxx::Engine& eng,
    ::sluice::cxx::Span<slc_trace_event_t> out,
    ::sluice::cxx::TraceDrainResult& out_result) noexcept {
    return drain_trace(eng.ref(), out, out_result);
}

std::error_code drain_trace(
    const ::sluice::cxx::Engine&&,
    ::sluice::cxx::Span<slc_trace_event_t>,
    ::sluice::cxx::TraceDrainResult&) = delete;

[[nodiscard]] inline std::error_code drain_trace(
    ::sluice::Engine& eng,
    slc_trace_event_t* out_events,
    std::size_t max_events,
    std::size_t* out_count,
    uint64_t* out_dropped_total = nullptr,
    uint32_t* out_flags = nullptr) noexcept {
    if (eng.native_handle() == nullptr) {
        return ::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG);
    }
    return detail::rc_to_ec(slc_engine_drain_trace(
        eng.native_handle(), out_events, max_events, out_count, out_dropped_total, out_flags));
}

std::error_code drain_trace(
    ::sluice::Engine&&,
    slc_trace_event_t*,
    std::size_t,
    std::size_t*,
    uint64_t* = nullptr,
    uint32_t* = nullptr) = delete;

// --- 7. SLUICE_1.7 Non-exposing CQ stats & Engine latency wrappers (@SLUICE_1.7) ---

#if defined(SLC_ABI_VERSION_1_7)

namespace detail {

struct CqStatsAccess {
    template <typename Ex>
    [[nodiscard]] static ::sluice::cxx::Expected<::sluice::cxx::CqStats, ::sluice::cxx::Error>
    read(const basic_cq_asio_bridge<Ex>& bridge) noexcept {
        if (!bridge.state_) {
            return ::sluice::cxx::Error::invalid_arg;
        }
        const auto ph = bridge.state_->load_phase(std::memory_order_seq_cst);
        if (ph == basic_cq_asio_bridge<Ex>::BridgePhase::kDestroying ||
            ph == basic_cq_asio_bridge<Ex>::BridgePhase::kDestroyed) {
            return ::sluice::cxx::Error::invalid_arg;
        }
        slc_cq_t cq_h = bridge.state_->cq_.load(std::memory_order_acquire);
        if (cq_h == nullptr) {
            return ::sluice::cxx::Error::invalid_arg;
        }
        slc_cq_stats_t raw{};
        raw.struct_size = static_cast<uint32_t>(sizeof(raw));
        raw.abi_version = SLC_CQ_STATS_ABI_VERSION;
        const slc_err_t rc = slc_cq_get_stats(cq_h, &raw);
        if (rc != SLC_OK) {
            return ::sluice::cxx::from_raw_error(rc);
        }
        ::sluice::cxx::CqStats out{};
        out.abi_version = raw.abi_version;
        out.closed = raw.closed != 0u;
        out.active_bindings = raw.active_bindings;
        out.pending_events = raw.pending_events;
        out.posted_events = raw.posted_events;
        out.popped_events = raw.popped_events;
        out.dropped_events = raw.dropped_events;
        out.wake_count = raw.wake_count;
        out.transient_empty_count = raw.transient_empty_count;
        return out;
    }
};

} // namespace detail

// Reads state_->cq_ directly WITHOUT setting BridgeState::kExposedBit, avoiding
// native_cq()/cq_ref()'s batch_wait close-lockout side effect. Works for both
// op_dispatch and batch_wait bridges. Caller must stop calling before bridge destroy.
template <typename Ex>
[[nodiscard]] inline ::sluice::cxx::Expected<::sluice::cxx::CqStats, ::sluice::cxx::Error>
cq_stats(const basic_cq_asio_bridge<Ex>& bridge) noexcept {
    return detail::CqStatsAccess::read(bridge);
}

[[nodiscard]] inline std::error_code engine_latency(
    ::sluice::cxx::EngineRef eng,
    ::sluice::cxx::EngineLatency& out) noexcept {
    if (!eng.valid()) {
        return ::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG);
    }
    return detail::rc_to_ec(
        slc_engine_get_latency(eng.native_handle(), out.queue_wait.raw(), out.exec.raw()));
}

[[nodiscard]] inline std::error_code engine_latency(
    const ::sluice::cxx::Engine& eng,
    ::sluice::cxx::EngineLatency& out) noexcept {
    return engine_latency(eng.ref(), out);
}

std::error_code engine_latency(
    const ::sluice::cxx::Engine&&, ::sluice::cxx::EngineLatency&) = delete;

[[nodiscard]] inline std::error_code engine_latency(
    const ::sluice::Engine& eng,
    slc_latency_hist_t* out_queue_wait,
    slc_latency_hist_t* out_exec) noexcept {
    if (eng.native_handle() == nullptr) {
        return ::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG);
    }
    return detail::rc_to_ec(
        slc_engine_get_latency(eng.native_handle(), out_queue_wait, out_exec));
}

std::error_code engine_latency(
    const ::sluice::Engine&&, slc_latency_hist_t*, slc_latency_hist_t*) = delete;

#endif // SLC_ABI_VERSION_1_7

} // namespace asio
} // namespace sluice

#endif // SLUICE_ASIO_HPP
