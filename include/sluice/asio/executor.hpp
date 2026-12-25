#ifndef SLUICE_ASIO_EXECUTOR_HPP
#define SLUICE_ASIO_EXECUTOR_HPP

#include <sluice/sluice.hpp>
#include <sluice/cxx/engine.hpp>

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


} // namespace detail
} // namespace asio
} // namespace sluice

#endif // SLUICE_ASIO_EXECUTOR_HPP
