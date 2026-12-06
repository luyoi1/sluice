#ifndef SLUICE_CXX_TYPES_HPP
#define SLUICE_CXX_TYPES_HPP

#include <sluice/cxx/error.hpp>
#include <sluice/cxx/expected.hpp>
#include <sluice/cxx/span.hpp>

#include <cstddef>
#include <cstdint>
#include <type_traits>

namespace sluice {
namespace cxx {

[[nodiscard]] inline uint32_t abi_version() noexcept {
    return slc_abi_version();
}

[[nodiscard]] constexpr uint32_t abi_major(uint32_t ver) noexcept {
    return SLC_ABI_MAJOR(ver);
}

enum class Priority : slc_priority_t {
    p0_egress  = SLC_PRIO_P0_EGRESS,
    p1_compute = SLC_PRIO_P1_COMPUTE,
    p2_ingress = SLC_PRIO_P2_INGRESS,
};

enum class PriorityFlags : slc_priority_t {
    none             = 0u,
    scoped_slot      = SLC_PRIO_FLAG_SCOPED_SLOT,
    completion_drain = SLC_PRIO_FLAG_COMPLETION_DRAIN,
};

[[nodiscard]] constexpr PriorityFlags operator|(PriorityFlags lhs, PriorityFlags rhs) noexcept {
    return static_cast<PriorityFlags>(
        static_cast<slc_priority_t>(lhs) | static_cast<slc_priority_t>(rhs));
}

[[nodiscard]] constexpr PriorityFlags operator&(PriorityFlags lhs, PriorityFlags rhs) noexcept {
    return static_cast<PriorityFlags>(
        static_cast<slc_priority_t>(lhs) & static_cast<slc_priority_t>(rhs));
}

constexpr PriorityFlags& operator|=(PriorityFlags& lhs, PriorityFlags rhs) noexcept {
    lhs = lhs | rhs;
    return lhs;
}

[[nodiscard]] constexpr slc_priority_t to_raw_priority(
    Priority p, PriorityFlags flags = PriorityFlags::none) noexcept {
    return static_cast<slc_priority_t>(
        static_cast<slc_priority_t>(p) | static_cast<slc_priority_t>(flags));
}

enum class LaneClass : slc_lane_class_t {
    fast = SLC_LANE_FAST,
    slow = SLC_LANE_SLOW,
};

enum class DeadlineMode : uint32_t {
    lazy   = SLC_DEADLINE_MODE_LAZY,
    active = SLC_DEADLINE_MODE_ACTIVE,
};

enum class GroupState : uint32_t {
    open    = SLC_GROUP_STATE_OPEN,
    sealed  = SLC_GROUP_STATE_SEALED,
    drained = SLC_GROUP_STATE_DRAINED,
};

enum class CqEventKind : uint32_t {
    gate           = SLC_CQ_EVENT_GATE,
    lane           = SLC_CQ_EVENT_LANE,
    user_node      = SLC_CQ_EVENT_USER_NODE,
    group_drained  = SLC_CQ_EVENT_GROUP_DRAINED,
    committer_done = SLC_CQ_EVENT_COMMITTER_DONE,
};

enum class CqDrainFlags : uint32_t {
    none            = 0u,
    more            = SLC_CQ_FLAG_MORE,
    transient_empty = SLC_CQ_FLAG_TRANSIENT_EMPTY,
};

[[nodiscard]] constexpr CqDrainFlags operator|(CqDrainFlags lhs, CqDrainFlags rhs) noexcept {
    return static_cast<CqDrainFlags>(static_cast<uint32_t>(lhs) | static_cast<uint32_t>(rhs));
}

[[nodiscard]] constexpr CqDrainFlags operator&(CqDrainFlags lhs, CqDrainFlags rhs) noexcept {
    return static_cast<CqDrainFlags>(static_cast<uint32_t>(lhs) & static_cast<uint32_t>(rhs));
}

constexpr CqDrainFlags& operator|=(CqDrainFlags& lhs, CqDrainFlags rhs) noexcept {
    lhs = lhs | rhs;
    return lhs;
}

[[nodiscard]] constexpr bool has_flag(CqDrainFlags value, CqDrainFlags flag) noexcept {
    return (static_cast<uint32_t>(value) & static_cast<uint32_t>(flag)) != 0u;
}

inline constexpr uint64_t kDefaultLanePriority = SLC_LANE_PRIO_DEFAULT;
inline constexpr std::size_t kLatencyBuckets = SLC_LATENCY_BUCKETS;

struct MinError {
    uint32_t ordinal = 0u;
    Status status = Status::ok();

    [[nodiscard]] constexpr bool has_error() const noexcept { return !status.has_value(); }
    [[nodiscard]] constexpr Error error() const noexcept { return status.error(); }
};

/**
 * 8-byte trivially copyable non-owning view of slc_cq_t.
 */
class CqRef {
public:
    constexpr CqRef() noexcept = default;
    constexpr CqRef(std::nullptr_t) noexcept {}

    [[nodiscard]] static constexpr CqRef from_native(slc_cq_t h) noexcept {
        return CqRef(h);
    }

    [[nodiscard]] constexpr slc_cq_t native_handle() const noexcept { return handle_; }
    [[nodiscard]] constexpr bool valid() const noexcept { return handle_ != nullptr; }
    [[nodiscard]] constexpr explicit operator bool() const noexcept { return handle_ != nullptr; }

private:
    constexpr explicit CqRef(slc_cq_t h) noexcept : handle_(h) {}

    slc_cq_t handle_ = nullptr;
};

[[nodiscard]] constexpr bool operator==(CqRef lhs, CqRef rhs) noexcept {
    return lhs.native_handle() == rhs.native_handle();
}

[[nodiscard]] constexpr bool operator!=(CqRef lhs, CqRef rhs) noexcept {
    return !(lhs == rhs);
}

static_assert(sizeof(CqRef) == sizeof(slc_cq_t), "CqRef must be pointer-sized");
static_assert(std::is_trivially_copyable_v<CqRef>, "CqRef must be trivially copyable");

/**
 * 8-byte trivially copyable non-owning view of slc_group_t exposing only callback-safe SLUICE_1.0 ops.
 * Note: "callback-safe" excludes CompletionQueue wake_fn, which MUST NOT re-enter ANY Sluice API.
 */
class GroupRef {
public:
    constexpr GroupRef() noexcept = default;
    constexpr GroupRef(std::nullptr_t) noexcept {}

    [[nodiscard]] static constexpr GroupRef from_native(slc_group_t h) noexcept {
        return GroupRef(h);
    }

    [[nodiscard]] constexpr slc_group_t native_handle() const noexcept { return handle_; }
    [[nodiscard]] constexpr bool valid() const noexcept { return handle_ != nullptr; }
    [[nodiscard]] constexpr explicit operator bool() const noexcept { return handle_ != nullptr; }

    [[nodiscard]] Status seal() const noexcept {
        return status_from_raw(slc_group_seal(handle_));
    }

    [[nodiscard]] Status request_cancel(uint32_t from_ordinal,
                                        Error reason = Error::cancelled) const noexcept {
        return status_from_raw(slc_group_request_cancel(handle_, from_ordinal, to_raw(reason)));
    }

    [[nodiscard]] Status report_error(uint32_t failing_ordinal, Error err) const noexcept {
        return status_from_raw(slc_group_report_error(handle_, failing_ordinal, to_raw(err)));
    }

    [[nodiscard]] Expected<MinError, Error> min_error() const noexcept {
        uint32_t ord = 0u;
        slc_err_t err = SLC_OK;
        const slc_err_t rc = slc_group_min_error(handle_, &ord, &err);
        if (rc != SLC_OK) {
            return from_raw_error(rc);
        }
        return MinError{ord, status_from_raw(err)};
    }

private:
    constexpr explicit GroupRef(slc_group_t h) noexcept : handle_(h) {}

    slc_group_t handle_ = nullptr;
};

[[nodiscard]] constexpr bool operator==(GroupRef lhs, GroupRef rhs) noexcept {
    return lhs.native_handle() == rhs.native_handle();
}

[[nodiscard]] constexpr bool operator!=(GroupRef lhs, GroupRef rhs) noexcept {
    return !(lhs == rhs);
}

static_assert(sizeof(GroupRef) == sizeof(slc_group_t), "GroupRef must be pointer-sized");
static_assert(std::is_trivially_copyable_v<GroupRef>, "GroupRef must be trivially copyable");

namespace detail {

template <typename Ret, typename Fn, typename... Args>
struct is_nothrow_invocable_exact_impl {
    template <typename F>
    static auto test(int) -> std::bool_constant<
        std::is_nothrow_invocable_v<F, Args...> &&
        std::is_same_v<std::invoke_result_t<F, Args...>, Ret>>;

    template <typename>
    static std::false_type test(...);

    static constexpr bool value = decltype(test<Fn>(0))::value;
};

template <typename Ret, typename Fn, typename... Args>
inline constexpr bool is_nothrow_invocable_exact_v =
    is_nothrow_invocable_exact_impl<Ret, Fn, Args...>::value;

} // namespace detail

template <typename Fn>
inline constexpr bool is_nothrow_nullary_work_v =
    detail::is_nothrow_invocable_exact_v<void, std::decay_t<Fn>&>;

template <typename Fn>
inline constexpr bool is_nothrow_slot_work_v =
    detail::is_nothrow_invocable_exact_v<void, std::decay_t<Fn>&, uint32_t, void*>;

template <typename Fn>
inline constexpr bool is_nothrow_work_callable_v =
    std::is_nothrow_destructible_v<std::decay_t<Fn>> &&
    (is_nothrow_nullary_work_v<Fn> || is_nothrow_slot_work_v<Fn>);

template <typename Fn>
inline constexpr bool is_nothrow_leaf_callable_v =
    detail::is_nothrow_invocable_exact_v<Status, Fn&, uint32_t, void*> ||
    detail::is_nothrow_invocable_exact_v<slc_err_t, Fn&, uint32_t, void*>;

template <typename Fn>
inline constexpr bool is_nothrow_poll_callable_v =
    detail::is_nothrow_invocable_exact_v<Status, Fn&> ||
    detail::is_nothrow_invocable_exact_v<slc_err_t, Fn&>;

template <typename Fn, typename T>
inline constexpr bool is_nothrow_slot_callable_v =
    detail::is_nothrow_invocable_exact_v<void, Fn&, uint32_t, T&> ||
    detail::is_nothrow_invocable_exact_v<Status, Fn&, uint32_t, T&>;

#if SLUICE_CXX_HAS_CONCEPTS
template <typename Fn>
concept NothrowWorkCallable = is_nothrow_work_callable_v<Fn>;

template <typename Fn>
concept NothrowLeafCallable = is_nothrow_leaf_callable_v<Fn>;

template <typename Fn>
concept NothrowPollCallable = is_nothrow_poll_callable_v<Fn>;

template <typename Fn, typename T>
concept NothrowSlotCallable = is_nothrow_slot_callable_v<Fn, T>;
#endif

} // namespace cxx
} // namespace sluice

#endif // SLUICE_CXX_TYPES_HPP
