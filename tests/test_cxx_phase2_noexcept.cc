#include <sluice/cxx.hpp>

#include <array>
#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <type_traits>
#include <utility>

#define P2_CHECK(cond)                                                           \
    do {                                                                         \
        if (!(cond)) {                                                           \
            std::fprintf(stderr, "P2 NOEXCEPT CHECK FAILED at %s:%d: %s\n",      \
                         __FILE__, __LINE__, #cond);                             \
            std::abort();                                                        \
        }                                                                        \
    } while (0)

namespace {

using namespace sluice::cxx;

// -----------------------------------------------------------------------------
// Types & tags
// -----------------------------------------------------------------------------
struct WsA {
    uint64_t magic = 0x11112222ULL;
    uint32_t enters = 0u;
    uint32_t leaves = 0u;
};

struct WsB {
    uint64_t other = 0x33334444ULL;
    uint32_t pad0 = 0u;
    uint32_t pad1 = 0u;
};
static_assert(sizeof(WsA) == sizeof(WsB) && alignof(WsA) == alignof(WsB),
              "WsA and WsB must have identical size/alignment for B1 tag mismatch test");

struct PermitA {
    uint32_t id = 0u;
    uint32_t calls = 0u;
    PermitA() noexcept = default;
    explicit PermitA(uint32_t pid) noexcept : id(pid) {}
    PermitA(uint32_t pid, int* ctx) noexcept : id(pid), calls(ctx != nullptr ? static_cast<uint32_t>(*ctx) : 0u) {}
};

// M3: Value-category overload discrimination (uint32_t&& noexcept vs const uint32_t& deleted/throwing)
struct RvalueIdPermit {
    uint32_t id = 0u;
    explicit RvalueIdPermit(uint32_t&& pid) noexcept : id(pid) {}
    explicit RvalueIdPermit(const uint32_t&) = delete;
};

struct RvalueThrowingLvaluePermit {
    uint32_t id = 0u;
    explicit RvalueThrowingLvaluePermit(uint32_t&& pid) noexcept : id(pid) {}
    explicit RvalueThrowingLvaluePermit(const uint32_t&) noexcept(false) {}
};

struct RvalueCtorPermit {
    uint32_t id = 0u;
    int tag = 0;
    RvalueCtorPermit(uint32_t&& pid, int*&& ctx) noexcept
        : id(pid), tag(ctx != nullptr ? *ctx : 0) {}
    RvalueCtorPermit(const uint32_t&, int* const&) = delete;
};

struct RvalueIdLeaf {
    uint32_t* seen = nullptr;
    Status operator()(uint32_t&& pid, PermitA& p) const noexcept {
        p.calls += 1u;
        if (seen != nullptr) {
            *seen += pid + 1u;
        }
        return Status::ok();
    }
    Status operator()(const uint32_t&, PermitA&) const = delete;
};

struct RvalueThrowingLeaf {
    Status operator()(uint32_t&&, PermitA& p) const noexcept {
        p.calls += 1u;
        return Status::ok();
    }
    Status operator()(const uint32_t&, PermitA&) const noexcept(false) {
        return Error::internal;
    }
};

struct PermitB {
    uint32_t id = 0u;
    uint32_t dummy = 0u;
};
static_assert(sizeof(PermitA) == sizeof(PermitB) && alignof(PermitA) == alignof(PermitB));

struct alignas(64) Aligned64Ws {
    uint64_t v = 64u;
};

struct alignas(64) Aligned64Permit {
    uint64_t v = 64u;
};

struct alignas(detail::kDefaultNewAlignment) DefaultAlignedType {
    uint64_t v = 1u;
};

struct alignas(detail::kDefaultNewAlignment * 2u) OverAlignedType {
    uint64_t v = 2u;
};

struct ThrowingDefaultCtor {
    ThrowingDefaultCtor() noexcept(false) {}
    ~ThrowingDefaultCtor() noexcept = default;
};

struct BaseItem {
    int x = 0;
};

struct RvalueIdSink {
    uint32_t* sum = nullptr;
    Status operator()(uint32_t&& ord, BaseItem& item) const noexcept {
        if (sum != nullptr) {
            *sum += ord + static_cast<uint32_t>(item.x);
        }
        return Status::ok();
    }
    Status operator()(const uint32_t&, BaseItem&) const = delete;
};

struct RvalueThrowingSink {
    uint32_t* sum = nullptr;
    Status operator()(uint32_t&& ord, BaseItem& item) const noexcept {
        if (sum != nullptr) {
            *sum += ord + static_cast<uint32_t>(item.x);
        }
        return Status::ok();
    }
    Status operator()(const uint32_t&, BaseItem&) const noexcept(false) {
        return Error::internal;
    }
};

// M4: Generic lvalue sink with body-deduced return type
struct GenericSaveItem {
    uint32_t val = 0u;
    Status save() const noexcept { return Status::ok(); }
};

struct DerivedItem : BaseItem {
    int y = 1;
};

struct PoolDeleter {
    static inline int deletions = 0;
    void operator()(BaseItem* p) & noexcept {
        if (p != nullptr) {
            ++deletions;
            p->x = -1;
        }
    }
};

struct RvalueOnlyDeleter {
    void operator()(BaseItem*) && noexcept {}
};

struct ThrowingDeleter {
    void operator()(BaseItem*) & {}
};

struct OtherPoolDeleter {
    void operator()(BaseItem*) const noexcept {}
};

} // namespace

namespace sluice {
namespace cxx {

template <>
struct slot_type_tag<WsA> {
    static constexpr uint64_t value = 0xAA010001ULL;
};

template <>
struct slot_type_tag<WsB> {
    static constexpr uint64_t value = 0xBB020002ULL;
};

template <>
struct slot_type_tag<Aligned64Ws> {
    static constexpr uint64_t value = 0xAA640064ULL;
};

template <>
struct slot_type_tag<DefaultAlignedType> {
    [[maybe_unused]] static constexpr uint64_t value = 0xAA080008ULL;
};

template <>
struct slot_type_tag<OverAlignedType> {
    [[maybe_unused]] static constexpr uint64_t value = 0xAA160016ULL;
};

template <>
struct slot_type_tag<ThrowingDefaultCtor> {
    static constexpr uint64_t value = 0xAA990099ULL;
};

template <>
struct permit_type_tag<PermitA> {
    static constexpr uint64_t value = 0xCC010001ULL;
};

template <>
struct permit_type_tag<PermitB> {
    [[maybe_unused]] static constexpr uint64_t value = 0xDD020002ULL;
};

} // namespace cxx
} // namespace sluice

namespace {

// -----------------------------------------------------------------------------
// NTTP test functions
// -----------------------------------------------------------------------------
static int g_dummy_obj = 7;

Status sink_base_ref(uint32_t, BaseItem&) noexcept { return Status::ok(); }
slc_err_t sink_base_ptr_ctx(uint32_t, const BaseItem*, int*) noexcept { return SLC_OK; }
Status sink_base_void_ctx(uint32_t, BaseItem&, void*) noexcept { return Status::ok(); }
Status sink_val_ref(uint32_t, Aligned64Ws&) noexcept { return Status::ok(); }
slc_err_t sink_val_ref_ctx(uint32_t, Aligned64Ws& ws, std::atomic<int>* acc) noexcept {
    if (acc != nullptr) {
        acc->fetch_add(static_cast<int>(ws.v), std::memory_order_relaxed);
    }
    return SLC_OK;
}

void bad_sink_void(uint32_t, BaseItem&) noexcept {}
bool bad_sink_bool(uint32_t, BaseItem&) noexcept { return true; }
int64_t bad_sink_i64(uint32_t, BaseItem&) noexcept { return 0; }
Error bad_sink_err(uint32_t, BaseItem&) noexcept { return Error::busy; }
Status bad_sink_throwing(uint32_t, BaseItem&) { return Status::ok(); }

void ws_a_enter(uint32_t, WsA& ws) noexcept { ws.enters += 1u; }
void ws_a_leave(uint32_t, WsA& ws) noexcept { ws.leaves += 1u; }
void ws_a_enter_ctx(uint32_t, WsA& ws, std::atomic<int>* ctx) noexcept {
    ws.enters += 1u;
    if (ctx != nullptr) {
        ctx->fetch_add(1, std::memory_order_relaxed);
    }
}
void ws_b_enter(uint32_t, WsB& ws) noexcept { ws.pad0 += 1u; }

Status ws_a_init_2arg(uint32_t id, WsA& ws) noexcept {
    ws.magic = 0x55000000ULL + id;
    return Status::ok();
}
slc_err_t ws_a_init_3arg(uint32_t id, WsA& ws, std::atomic<int>* ctx) noexcept {
    ws.magic = 0x66000000ULL + id;
    if (ctx != nullptr) {
        ctx->fetch_add(1, std::memory_order_relaxed);
    }
    return SLC_OK;
}
Status throwing_ws_init(uint32_t, ThrowingDefaultCtor&) noexcept { return Status::ok(); }
Status throwing_ws_init_ctx(uint32_t, ThrowingDefaultCtor&, int*) noexcept { return Status::ok(); }

Status permit_a_init_2arg(uint32_t id, PermitA& p) noexcept {
    p.id = id + 100u;
    return Status::ok();
}
slc_err_t permit_a_init_3arg(uint32_t id, PermitA& p, int* ctx) noexcept {
    p.id = id + 200u;
    p.calls = ctx != nullptr ? static_cast<uint32_t>(*ctx) : 0u;
    return SLC_OK;
}
Status throwing_permit_init(uint32_t, ThrowingDefaultCtor&) noexcept { return Status::ok(); }
Status throwing_permit_init_ctx(uint32_t, ThrowingDefaultCtor&, int*) noexcept { return Status::ok(); }

Status leaf_permit_a(uint32_t, PermitA& p) noexcept {
    p.calls += 1u;
    return Status::ok();
}
slc_err_t leaf_permit_a_ctx(uint32_t, PermitA& p, std::atomic<int>* cnt) noexcept {
    p.calls += 1u;
    if (cnt != nullptr) {
        cnt->fetch_add(1, std::memory_order_relaxed);
    }
    return SLC_OK;
}
Status leaf_permit_b(uint32_t, PermitB&) noexcept { return Status::ok(); }

void done_noop(void*, slc_err_t, slc_err_t) noexcept {}

// -----------------------------------------------------------------------------
// Static assertions: detail::is_nonnull_fn_nttp_v (GCC 14 + UBSan compatible)
// -----------------------------------------------------------------------------
using SinkFnPtr = Status (*)(uint32_t, BaseItem&) noexcept;
constexpr SinkFnPtr kNullSinkPtr = nullptr;

static_assert(detail::is_nonnull_fn_nttp_v<&sink_base_ref>);
static_assert(detail::is_nonnull_fn_nttp_v<sink_base_ref>);
static_assert(detail::is_nonnull_fn_nttp_v<&sink_base_ptr_ctx>);
static_assert(detail::is_nonnull_fn_nttp_v<&ws_a_enter>);
static_assert(detail::is_nonnull_fn_nttp_v<&ws_a_init_2arg>);
static_assert(detail::is_nonnull_fn_nttp_v<&leaf_permit_a>);
static_assert(!detail::is_nonnull_fn_nttp_v<kNullSinkPtr>);
static_assert(!detail::is_nonnull_fn_nttp_v<nullptr>);
static_assert(!detail::is_nonnull_fn_nttp_v<42>);
static_assert(!detail::is_nonnull_fn_nttp_v<&g_dummy_obj>);

// Static assertions: TypedOrderedCommitter constraints & SFINAE
static_assert(sizeof(TypedOrderedCommitter<BaseItem>) == sizeof(void*));
static_assert(sizeof(TypedOrderedCommitter<BaseItem, NoopDeleter<BaseItem>>) == sizeof(void*));
static_assert(sizeof(TypedOrderedCommitter<BaseItem, PoolDeleter>) == sizeof(void*));
static_assert(sizeof(ValueOrderedCommitter<Aligned64Ws>) == sizeof(void*));

// Check submit_boxed is = delete under SLUICE_CXX_FORBID_HEAP_ALLOC=1
template <typename Comm, typename = void>
struct has_submit_boxed : std::false_type {};
template <typename Comm>
struct has_submit_boxed<Comm, std::void_t<decltype(std::declval<Comm&>().submit_boxed(0u))>>
    : std::true_type {};
static_assert(!has_submit_boxed<ValueOrderedCommitter<int>>::value,
              "submit_boxed must be deleted when SLUICE_CXX_FORBID_HEAP_ALLOC=1");

// SFINAE helper for TypedOrderedCommitter<BaseItem, PoolDeleter>::create<SinkFn>(eng, ...)
template <auto Fn, typename = void>
struct can_create_nttp_committer : std::false_type {};
template <auto Fn>
struct can_create_nttp_committer<
    Fn,
    std::void_t<decltype(TypedOrderedCommitter<BaseItem, PoolDeleter>::template create<Fn>(
        std::declval<Engine&>(), 1u, 1u))>> : std::true_type {};

static_assert(can_create_nttp_committer<&sink_base_ref>::value);
static_assert(can_create_nttp_committer<&sink_base_void_ctx>::value);
static_assert(!can_create_nttp_committer<kNullSinkPtr>::value);
static_assert(!can_create_nttp_committer<nullptr>::value);
static_assert(!can_create_nttp_committer<42>::value);
static_assert(!can_create_nttp_committer<&bad_sink_void>::value);
static_assert(!can_create_nttp_committer<&bad_sink_bool>::value);
static_assert(!can_create_nttp_committer<&bad_sink_i64>::value);
static_assert(!can_create_nttp_committer<&bad_sink_err>::value);
static_assert(!can_create_nttp_committer<&bad_sink_throwing>::value);
static_assert(!can_create_nttp_committer<&sink_base_ptr_ctx>::value,
              "2-arg NTTP factory must reject 3-arg typed Ctx* sink");

template <typename SinkArg, typename = void>
struct can_create_arg_committer : std::false_type {};
template <typename SinkArg>
struct can_create_arg_committer<
    SinkArg,
    std::void_t<decltype(TypedOrderedCommitter<BaseItem, NoopDeleter<BaseItem>>::create(
        std::declval<Engine&>(), 1u, 1u, std::declval<SinkArg>()))>> : std::true_type {};

struct ClassSink {
    Status operator()(uint32_t, BaseItem&) const noexcept { return Status::ok(); }
};
static_assert(can_create_arg_committer<ClassSink&>::value);
static_assert(can_create_arg_committer<const ClassSink&>::value);
static_assert(!can_create_arg_committer<ClassSink&&>::value);
static_assert(!can_create_arg_committer<const ClassSink&&>::value);
static_assert(!can_create_arg_committer<SinkFnPtr&>::value,
              "Local function pointer variable must not match lvalue class sink factory");
static_assert(!can_create_arg_committer<decltype(sink_base_ref)>::value);

// SFINAE helper for TypedOrderedCommitter::submit
template <typename Comm, typename Arg, typename = void>
struct can_committer_submit : std::false_type {};
template <typename Comm, typename Arg>
struct can_committer_submit<
    Comm, Arg,
    std::void_t<decltype(std::declval<Comm&>().submit(0u, std::declval<Arg>()))>>
    : std::true_type {};

using BaseComm = TypedOrderedCommitter<BaseItem>;
static_assert(can_committer_submit<BaseComm, std::unique_ptr<BaseItem>&>::value);
static_assert(can_committer_submit<BaseComm, std::unique_ptr<BaseItem>&&>::value);
static_assert(!can_committer_submit<BaseComm, std::nullptr_t>::value);
static_assert(!can_committer_submit<BaseComm, std::unique_ptr<DerivedItem>&>::value);
static_assert(!can_committer_submit<BaseComm, std::unique_ptr<DerivedItem>&&>::value);
static_assert(!can_committer_submit<BaseComm, const std::unique_ptr<DerivedItem>&>::value);
static_assert(!can_committer_submit<BaseComm, std::unique_ptr<BaseItem, OtherPoolDeleter>&>::value);
static_assert(!can_committer_submit<BaseComm, std::unique_ptr<BaseItem, OtherPoolDeleter>&&>::value);
static_assert(!can_committer_submit<BaseComm, const std::unique_ptr<BaseItem>&>::value);

// Verify throwing/rvalue deleters and cv-qualified T are rejected via trait check
static_assert(!detail::is_valid_typed_object_v<const BaseItem>);
static_assert(!detail::is_valid_typed_object_v<volatile BaseItem>);
static_assert(!detail::is_valid_committer_deleter_v<BaseItem, RvalueOnlyDeleter>);
static_assert(!detail::is_valid_committer_deleter_v<BaseItem, ThrowingDeleter>);
static_assert(detail::is_valid_committer_deleter_v<BaseItem, PoolDeleter>);

// SFINAE checks for B1 (type-bound hooks/lanes) & B2 (nothrow default ctor) & m2 (alignment)
template <typename Ws, auto HookFn, typename = void>
struct can_ws_enter : std::false_type {};
template <typename Ws, auto HookFn>
struct can_ws_enter<
    Ws, HookFn,
    std::void_t<decltype(std::declval<TypedSlotWorkspaceOps<Ws>&>().template on_task_enter<HookFn>())>>
    : std::true_type {};

static_assert(can_ws_enter<WsA, &ws_a_enter>::value);
static_assert(!can_ws_enter<WsA, &ws_b_enter>::value,
              "TypedSlotWorkspaceOps<WsA> must reject WsB hook");
static_assert(!can_ws_enter<WsA, static_cast<void (*)(uint32_t, WsA&) noexcept>(nullptr)>::value);

// Verify on_task_enter() && / on_task_leave() && return BY VALUE (not rvalue reference!)
static_assert(std::is_same_v<
    decltype(SlotWorkspaceOps::for_type<WsA>().on_task_enter<&ws_a_enter>()),
    TypedSlotWorkspaceOps<WsA>>);
static_assert(std::is_same_v<
    decltype(SlotWorkspaceOps::for_type<WsA>().on_task_leave<&ws_a_leave>()),
    TypedSlotWorkspaceOps<WsA>>);

template <typename T, typename = void>
struct can_for_type : std::false_type {};
template <typename T>
struct can_for_type<T, std::void_t<decltype(SlotWorkspaceOps::for_type<T>())>> : std::true_type {};

template <typename T, auto InitFn, typename = void>
struct can_for_type_init : std::false_type {};
template <typename T, auto InitFn>
struct can_for_type_init<
    T, InitFn,
    std::void_t<decltype(SlotWorkspaceOps::for_type_init<T, InitFn>())>> : std::true_type {};

template <typename T, auto InitFn, typename Ctx, typename = void>
struct can_for_type_init_ctx : std::false_type {};
template <typename T, auto InitFn, typename Ctx>
struct can_for_type_init_ctx<
    T, InitFn, Ctx,
    std::void_t<decltype(SlotWorkspaceOps::for_type_init<T, InitFn>(std::declval<Ctx*>()))>>
    : std::true_type {};

template <typename PermitT, typename = void>
struct can_for_permit : std::false_type {};
template <typename PermitT>
struct can_for_permit<PermitT, std::void_t<decltype(LaneOps::for_permit<PermitT>())>> : std::true_type {};

template <typename PermitT, typename = void>
struct can_for_permit_with_id : std::false_type {};
template <typename PermitT>
struct can_for_permit_with_id<
    PermitT, std::void_t<decltype(LaneOps::for_permit_with_id<PermitT>())>> : std::true_type {};

template <typename PermitT, typename Ctx, typename = void>
struct can_for_permit_ctor : std::false_type {};
template <typename PermitT, typename Ctx>
struct can_for_permit_ctor<
    PermitT, Ctx, std::void_t<decltype(LaneOps::for_permit_ctor<PermitT>(std::declval<Ctx*>()))>>
    : std::true_type {};

template <typename PermitT, auto InitFn, typename = void>
struct can_for_permit_init : std::false_type {};
template <typename PermitT, auto InitFn>
struct can_for_permit_init<
    PermitT, InitFn,
    std::void_t<decltype(LaneOps::for_permit_init<PermitT, InitFn>())>> : std::true_type {};

template <typename PermitT, auto InitFn, typename Ctx, typename = void>
struct can_for_permit_init_ctx : std::false_type {};
template <typename PermitT, auto InitFn, typename Ctx>
struct can_for_permit_init_ctx<
    PermitT, InitFn, Ctx,
    std::void_t<decltype(LaneOps::for_permit_init<PermitT, InitFn>(std::declval<Ctx*>()))>>
    : std::true_type {};

// B2: ThrowingDefaultCtor rejected across for_type, for_type_init (with/without Ctx*), for_permit, for_permit_init
static_assert(!can_for_type<ThrowingDefaultCtor>::value);
static_assert(!can_for_type_init<ThrowingDefaultCtor, &throwing_ws_init>::value);
static_assert(!can_for_type_init_ctx<ThrowingDefaultCtor, &throwing_ws_init_ctx, int>::value);
static_assert(!can_for_permit<ThrowingDefaultCtor>::value);
static_assert(!can_for_permit_init<ThrowingDefaultCtor, &throwing_permit_init>::value);
static_assert(!can_for_permit_init_ctx<ThrowingDefaultCtor, &throwing_permit_init_ctx, int>::value);
static_assert(!can_for_type_init<WsA, static_cast<Status(*)(uint32_t, WsA&) noexcept>(nullptr)>::value);
static_assert(!can_for_permit_init<PermitA, static_cast<Status(*)(uint32_t, PermitA&) noexcept>(nullptr)>::value);

// m2: void / reference / array must yield false cleanly without alignof(void) hard error;
//     const T and bounded C array borrowing via is_nothrow_slot_callable_v must stay allowed.
using RawBuf = unsigned char[256];
static_assert(!can_for_type<void>::value);
static_assert(!can_for_type<int&>::value);
static_assert(!can_for_type<RawBuf>::value);
static_assert(!can_for_type_init<void, &ws_a_init_2arg>::value);
static_assert(!can_for_permit<void>::value);
static_assert(!can_for_permit<int[]>::value);
static_assert(!can_for_permit<RawBuf>::value);
static_assert(!can_for_permit_with_id<void>::value);
static_assert(!can_for_permit_ctor<void, int>::value);
static_assert(!can_for_permit_init<void, &permit_a_init_2arg>::value);
using ConstWsVoidFn = void (*)(uint32_t, const WsA&) noexcept;
using ConstWsStatusFn = Status (*)(uint32_t, const WsA&) noexcept;
using RawBufVoidFn = void (*)(uint32_t, RawBuf&) noexcept;
using ConstRawBufStatusFn = Status (*)(uint32_t, const RawBuf&) noexcept;
using VoidSlotFn = void (*)(uint32_t) noexcept;
static_assert(is_nothrow_slot_callable_v<ConstWsVoidFn, const WsA>);
static_assert(is_nothrow_slot_callable_v<ConstWsStatusFn, const WsA>);
static_assert(is_nothrow_slot_callable_v<RawBufVoidFn, RawBuf>);
static_assert(is_nothrow_slot_callable_v<ConstRawBufStatusFn, const RawBuf>);
static_assert(!is_nothrow_slot_callable_v<VoidSlotFn, void>);
static_assert(!is_nothrow_slot_callable_v<ConstWsVoidFn, int&>);
static_assert(!is_nothrow_slot_callable_v<ConstWsVoidFn, int[]>);
static_assert(!is_nothrow_slot_callable_v<ConstWsVoidFn, void()>);

// M3 & M4 static checks
static_assert(can_for_permit_with_id<RvalueIdPermit>::value);
static_assert(can_for_permit_with_id<RvalueThrowingLvaluePermit>::value);
static_assert(can_for_permit_ctor<RvalueCtorPermit, int>::value);
static_assert(is_nothrow_typed_leaf_callable_v<RvalueIdLeaf, PermitA>);
static_assert(is_nothrow_typed_leaf_callable_v<RvalueThrowingLeaf, PermitA>);
static_assert(is_nothrow_typed_sink_v<RvalueIdSink, BaseItem>);
static_assert(is_nothrow_typed_sink_v<RvalueThrowingSink, BaseItem>);
static_assert(is_nothrow_typed_sink_ref_v<RvalueIdSink, BaseItem>);
static_assert(is_nothrow_typed_sink_ref_v<RvalueThrowingSink, BaseItem>);

// m2: Alignment checks
#if defined(__cpp_aligned_new)
static_assert(can_for_type<Aligned64Ws>::value);
static_assert(can_for_permit<Aligned64Permit>::value);
#else
static_assert(can_for_type<DefaultAlignedType>::value);
static_assert(!can_for_type<OverAlignedType>::value);
static_assert(can_for_permit<DefaultAlignedType>::value);
static_assert(!can_for_permit<OverAlignedType>::value);
#endif

// TypedResourceLane cross-type rejection
template <typename LanePermit, typename OpsPermit, typename = void>
struct can_create_typed_lane : std::false_type {};
template <typename LanePermit, typename OpsPermit>
struct can_create_typed_lane<
    LanePermit, OpsPermit,
    std::void_t<decltype(TypedResourceLane<LanePermit>::create(
        std::declval<Engine&>(), 1u, 1u, std::declval<const TypedLaneOps<OpsPermit>&>()))>>
    : std::true_type {};

static_assert(can_create_typed_lane<PermitA, PermitA>::value);
static_assert(!can_create_typed_lane<PermitB, PermitA>::value);

template <typename LanePermit, typename Fn, typename = void>
struct can_typed_lane_run_sync : std::false_type {};
template <typename LanePermit, typename Fn>
struct can_typed_lane_run_sync<
    LanePermit, Fn,
    std::void_t<decltype(std::declval<TypedResourceLane<LanePermit>&>().run_sync(
        LaneClass::fast, std::declval<Fn>()))>> : std::true_type {};

static_assert(can_typed_lane_run_sync<PermitA, decltype(&leaf_permit_a)>::value);
static_assert(!can_typed_lane_run_sync<PermitA, decltype(&leaf_permit_b)>::value);

template <typename LanePermit, auto Fn, typename = void>
struct can_typed_lane_run_async : std::false_type {};
template <typename LanePermit, auto Fn>
struct can_typed_lane_run_async<
    LanePermit, Fn,
    std::void_t<decltype(std::declval<TypedLaneRef<LanePermit>&>().template run_async<Fn>(
        LaneClass::fast, std::declval<OpStorage&>(), &done_noop))>> : std::true_type {};

static_assert(can_typed_lane_run_async<PermitA, &leaf_permit_a>::value);
static_assert(!can_typed_lane_run_async<PermitA, &leaf_permit_b>::value);
static_assert(!can_typed_lane_run_async<PermitA, static_cast<Status(*)(uint32_t, PermitA&) noexcept>(nullptr)>::value);

// Callback-safe views: size, trivial copyability, blocked Class A/B methods, rvalue owner guards
static_assert(sizeof(GateRef) == sizeof(slc_gate_t) && std::is_trivially_copyable_v<GateRef>);
static_assert(sizeof(LaneRef) == sizeof(slc_lane_t) && std::is_trivially_copyable_v<LaneRef>);
static_assert(sizeof(TypedLaneRef<PermitA>) == sizeof(slc_lane_t) &&
              std::is_trivially_copyable_v<TypedLaneRef<PermitA>>);

template <typename T, typename = void>
struct has_acquire_sync : std::false_type {};
template <typename T>
struct has_acquire_sync<T, std::void_t<decltype(std::declval<T&>().acquire_sync(LaneClass::fast, 1))>>
    : std::true_type {};

template <typename T, typename = void>
struct has_run_sync : std::false_type {};
template <typename T>
struct has_run_sync<T, std::void_t<decltype(std::declval<T&>().run_sync(
    LaneClass::fast, std::declval<Status(*)(uint32_t, void*) noexcept>()))>> : std::true_type {};

template <typename T, typename = void>
struct has_run_sync_typed : std::false_type {};
template <typename T>
struct has_run_sync_typed<T, std::void_t<decltype(std::declval<T&>().run_sync(
    LaneClass::fast, &leaf_permit_a))>> : std::true_type {};

template <typename T, typename = void>
struct has_close : std::false_type {};
template <typename T>
struct has_close<T, std::void_t<decltype(std::declval<T&>().close())>> : std::true_type {};

template <typename T, typename = void>
struct has_release : std::false_type {};
template <typename T>
struct has_release<T, std::void_t<decltype(std::declval<T&>().release())>> : std::true_type {};

template <typename T, typename = void>
struct has_replace : std::false_type {};
template <typename T>
struct has_replace<T, std::void_t<decltype(std::declval<T&>().replace(std::declval<T&&>()))>> : std::true_type {};

static_assert(!has_acquire_sync<GateRef>::value);
static_assert(!has_close<GateRef>::value);
static_assert(!has_release<GateRef>::value);
static_assert(!has_replace<GateRef>::value);

static_assert(!has_run_sync<LaneRef>::value);
static_assert(!has_close<LaneRef>::value);
static_assert(!has_release<LaneRef>::value);
static_assert(!has_replace<LaneRef>::value);

static_assert(!has_run_sync_typed<TypedLaneRef<PermitA>>::value);
static_assert(!has_close<TypedLaneRef<PermitA>>::value);
static_assert(!has_release<TypedLaneRef<PermitA>>::value);
static_assert(!has_replace<TypedLaneRef<PermitA>>::value);

// Dangling-borrow guards on rvalue owners & ops
template <typename Owner, typename = void>
struct can_call_ref : std::false_type {};
template <typename Owner>
struct can_call_ref<Owner, std::void_t<decltype(std::declval<Owner>().ref())>> : std::true_type {};

template <typename Owner, typename = void>
struct can_call_untyped_ref : std::false_type {};
template <typename Owner>
struct can_call_untyped_ref<Owner, std::void_t<decltype(std::declval<Owner>().untyped_ref())>>
    : std::true_type {};

template <typename Ops, typename = void>
struct can_call_raw : std::false_type {};
template <typename Ops>
struct can_call_raw<Ops, std::void_t<decltype(std::declval<Ops>().raw())>> : std::true_type {};

template <typename Ops, typename = void>
struct can_call_ops : std::false_type {};
template <typename Ops>
struct can_call_ops<Ops, std::void_t<decltype(std::declval<Ops>().ops())>> : std::true_type {};

template <typename GateArg, typename = void>
struct can_take_lease : std::false_type {};
template <typename GateArg>
struct can_take_lease<GateArg, std::void_t<decltype(std::declval<CqEvent&>().take_lease(std::declval<GateArg>()))>>
    : std::true_type {};

static_assert(can_call_ref<ByteGate&>::value);
static_assert(can_call_ref<const ByteGate&>::value);
static_assert(!can_call_ref<ByteGate&&>::value);
static_assert(!can_call_ref<const ByteGate&&>::value);
static_assert(std::is_convertible_v<ByteGate&, GateRef>);
static_assert(std::is_convertible_v<const ByteGate&, GateRef>);
static_assert(!std::is_convertible_v<ByteGate&&, GateRef>);
static_assert(!std::is_convertible_v<const ByteGate&&, GateRef>);

static_assert(can_call_ref<ResourceLane&>::value);
static_assert(can_call_ref<const ResourceLane&>::value);
static_assert(!can_call_ref<ResourceLane&&>::value);
static_assert(!can_call_ref<const ResourceLane&&>::value);
static_assert(!std::is_convertible_v<ResourceLane&&, LaneRef>);

static_assert(can_call_ref<TypedResourceLane<PermitA>&>::value);
static_assert(can_call_ref<const TypedResourceLane<PermitA>&>::value);
static_assert(!can_call_ref<TypedResourceLane<PermitA>&&>::value);
static_assert(!can_call_ref<const TypedResourceLane<PermitA>&&>::value);
static_assert(can_call_untyped_ref<TypedResourceLane<PermitA>&>::value);
static_assert(!can_call_untyped_ref<TypedResourceLane<PermitA>&&>::value);
static_assert(!std::is_convertible_v<TypedResourceLane<PermitA>&&, TypedLaneRef<PermitA>>);

static_assert(can_call_raw<TypedSlotWorkspaceOps<WsA>&>::value);
static_assert(!can_call_raw<TypedSlotWorkspaceOps<WsA>&&>::value);
static_assert(can_call_ops<TypedSlotWorkspaceOps<WsA>&>::value);
static_assert(!can_call_ops<TypedSlotWorkspaceOps<WsA>&&>::value);
static_assert(!can_call_raw<decltype(SlotWorkspaceOps::for_type<WsA>().on_task_enter<&ws_a_enter>())>::value);
static_assert(can_call_raw<TypedLaneOps<PermitA>&>::value);
static_assert(!can_call_raw<TypedLaneOps<PermitA>&&>::value);
static_assert(can_call_ops<TypedLaneOps<PermitA>&>::value);
static_assert(!can_call_ops<TypedLaneOps<PermitA>&&>::value);

static_assert(can_take_lease<std::nullptr_t>::value);
static_assert(can_take_lease<slc_gate_t>::value);
static_assert(can_take_lease<ByteGate&>::value);
static_assert(can_take_lease<const ByteGate&>::value);
static_assert(can_take_lease<GateRef>::value);
static_assert(!can_take_lease<ByteGate&&>::value);

#if SLUICE_CXX_HAS_CONCEPTS
static_assert(NothrowTypedSink<decltype(&sink_base_ref), BaseItem>);
static_assert(!NothrowTypedSink<decltype(&bad_sink_void), BaseItem>);
static_assert(NothrowValueSink<decltype(&sink_val_ref), Aligned64Ws>);
static_assert(!NothrowValueSink<decltype(&sink_base_ptr_ctx), BaseItem>);
static_assert(NothrowTypedLeafCallable<decltype(&leaf_permit_a), PermitA>);
static_assert(!NothrowTypedLeafCallable<decltype(&leaf_permit_b), PermitA>);
#endif

// -----------------------------------------------------------------------------
// Runtime tests (no exceptions, no RTTI, no heap allocs)
// -----------------------------------------------------------------------------
void test_typed_committer_noalloc() noexcept {
    EngineConfig ecfg{};
    ecfg.compute_threads = 1u;
    auto eng_r = Engine::create(ecfg);
    P2_CHECK(eng_r.has_value());
    Engine eng = std::move(*eng_r);

    // 1. NoopDeleter<BaseItem> with external array + lvalue class functor
    std::array<BaseItem, 4> pool{};
    for (uint32_t i = 0; i < 4u; ++i) {
        pool[i].x = static_cast<int>(i * 10u);
    }

    uint32_t seen_sum = 0u;
    auto lval_sink = [&seen_sum](uint32_t ord, BaseItem& item) noexcept -> Status {
        P2_CHECK(item.x == static_cast<int>(ord * 10u));
        seen_sum += ord + 1u;
        return Status::ok();
    };
    {
        auto comm_r = TypedOrderedCommitter<BaseItem, NoopDeleter<BaseItem>>::create(
            eng, 4u, 4u, lval_sink);
        P2_CHECK(comm_r.has_value());
        auto comm = std::move(*comm_r);

        for (uint32_t i = 4u; i > 0u; --i) {
            const uint32_t idx = i - 1u;
            std::unique_ptr<BaseItem, NoopDeleter<BaseItem>> p(&pool[idx]);
            P2_CHECK(comm.submit(idx, p).has_value());
            P2_CHECK(p == nullptr);
        }
        P2_CHECK(comm.wait_all().has_value());
        P2_CHECK(comm.close().has_value());
        P2_CHECK(seen_sum == 10u);
    }

    // 2. Custom lvalue-qualified PoolDeleter with NTTP sink
    PoolDeleter::deletions = 0;
    {
        auto comm_r = TypedOrderedCommitter<BaseItem, PoolDeleter>::create<&sink_base_ref>(
            eng, 2u, 2u);
        P2_CHECK(comm_r.has_value());
        auto comm = std::move(*comm_r);
        std::unique_ptr<BaseItem, PoolDeleter> p0(&pool[0]);
        std::unique_ptr<BaseItem, PoolDeleter> p1(&pool[1]);
        P2_CHECK(comm.submit(1u, std::move(p1)).has_value());
        P2_CHECK(comm.submit(0u, p0).has_value());
        P2_CHECK(comm.wait_all().has_value());
        P2_CHECK(comm.close().has_value());
        P2_CHECK(PoolDeleter::deletions == 2);
        P2_CHECK(pool[0].x == -1 && pool[1].x == -1);
    }

    // 3. M3: Rvalue-ID sink discrimination (TypedOrderedCommitter + ValueOrderedCommitter)
    {
        uint32_t rval_sum = 0u;
        RvalueIdSink rval_sink{&rval_sum};
        auto tc_r = TypedOrderedCommitter<BaseItem, NoopDeleter<BaseItem>>::create(
            eng, 2u, 2u, rval_sink);
        P2_CHECK(tc_r.has_value());
        BaseItem b0{10}, b1{20};
        std::unique_ptr<BaseItem, NoopDeleter<BaseItem>> p0(&b0), p1(&b1);
        P2_CHECK(tc_r->submit(1u, p1).has_value());
        P2_CHECK(tc_r->submit(0u, p0).has_value());
        P2_CHECK(tc_r->wait_all().has_value());
        P2_CHECK(tc_r->close().has_value());
        P2_CHECK(rval_sum == 31u);

        uint32_t throw_lval_sum = 0u;
        RvalueThrowingSink throw_sink{&throw_lval_sum};
        ValueSlot<BaseItem> vslot;
        auto vc_r = ValueOrderedCommitter<BaseItem>::create(eng, 1u, 1u, throw_sink);
        P2_CHECK(vc_r.has_value());
        P2_CHECK(vc_r->submit_in_place(vslot, 0u, BaseItem{42}).has_value());
        P2_CHECK(vc_r->wait_all().has_value());
        P2_CHECK(vc_r->close().has_value());
        P2_CHECK(throw_lval_sum == 42u);
    }

    // 4. M4: Named generic lvalue lambda sink with body-deduced return type
    {
        uint32_t saved_sum = 0u;
        auto generic_sink = [&saved_sum](uint32_t ord, const auto& item) noexcept {
            saved_sum += ord + item.val;
            return item.save();
        };
        static_assert(is_nothrow_typed_sink_v<decltype(generic_sink), GenericSaveItem>);
        static_assert(is_nothrow_typed_sink_ref_v<decltype(generic_sink), GenericSaveItem>);

        auto gc_r = TypedOrderedCommitter<GenericSaveItem, NoopDeleter<GenericSaveItem>>::create(
            eng, 2u, 2u, generic_sink);
        P2_CHECK(gc_r.has_value());
        GenericSaveItem g0{100u}, g1{200u};
        std::unique_ptr<GenericSaveItem, NoopDeleter<GenericSaveItem>> gp0(&g0), gp1(&g1);
        P2_CHECK(gc_r->submit(1u, gp1).has_value());
        P2_CHECK(gc_r->submit(0u, gp0).has_value());
        P2_CHECK(gc_r->wait_all().has_value());
        P2_CHECK(gc_r->close().has_value());
        P2_CHECK(saved_sum == 301u);

        ValueSlot<GenericSaveItem> gvslot;
        auto gvc_r = ValueOrderedCommitter<GenericSaveItem>::create(eng, 1u, 1u, generic_sink);
        P2_CHECK(gvc_r.has_value());
        P2_CHECK(gvc_r->submit_in_place(gvslot, 0u, GenericSaveItem{50u}).has_value());
        P2_CHECK(gvc_r->wait_all().has_value());
        P2_CHECK(gvc_r->close().has_value());
        P2_CHECK(saved_sum == 351u);
    }

    P2_CHECK(eng.close().has_value());
}

void test_value_slot_and_committer_noalloc() noexcept {
    EngineConfig ecfg{};
    ecfg.compute_threads = 1u;
    auto eng_r = Engine::create(ecfg);
    P2_CHECK(eng_r.has_value());
    Engine eng = std::move(*eng_r);

    // Inline alignas(64) ValueSlot positive test + deterministic in-flight Error::busy
    std::array<ValueSlot<Aligned64Ws>, 2> slots;
    P2_CHECK(slots[0].is_retired() && !slots[0].is_in_flight());

    std::atomic<int> sum{0};
    {
        auto comm_r = ValueOrderedCommitter<Aligned64Ws>::create<&sink_val_ref_ctx>(
            eng, 2u, 2u, &sum);
        P2_CHECK(comm_r.has_value());
        auto comm = std::move(*comm_r);

        // Submit ordinal 1 BEFORE ordinal 0 so ordinal 1 stays buffered/in-flight deterministically!
        P2_CHECK(comm.submit_in_place(slots[1], 1u, Aligned64Ws{20u}).has_value());
        P2_CHECK(slots[1].is_in_flight());
        // Reusing slots[1] while in-flight MUST return Error::busy deterministically
        const Status dup_st = comm.submit_in_place(slots[1], 0u, Aligned64Ws{30u});
        P2_CHECK(!dup_st && dup_st.error() == Error::busy);

        // Submit ordinal 0 and wait_all
        P2_CHECK(comm.submit_in_place(slots[0], 0u, Aligned64Ws{10u}).has_value());
        P2_CHECK(comm.wait_all().has_value());
        P2_CHECK(sum.load(std::memory_order_relaxed) == 30);
        P2_CHECK(comm.close().has_value());
        P2_CHECK(slots[0].is_retired() && slots[1].is_retired());
    }

    // Clean 3-item pass verifying exact sum & slot reuse
    sum.store(0, std::memory_order_relaxed);
    auto sink_sum = [](uint32_t, Aligned64Ws& v, std::atomic<int>* acc) noexcept -> slc_err_t {
        acc->fetch_add(static_cast<int>(v.v), std::memory_order_relaxed);
        return SLC_OK;
    };
    (void)sink_sum;
    auto sink_lambda = [&sum](uint32_t, Aligned64Ws& v) noexcept -> Status {
        sum.fetch_add(static_cast<int>(v.v), std::memory_order_relaxed);
        return Status::ok();
    };
    {
        auto comm_r = ValueOrderedCommitter<Aligned64Ws>::create(eng, 2u, 2u, sink_lambda);
        P2_CHECK(comm_r.has_value());
        auto comm = std::move(*comm_r);
        P2_CHECK(comm.submit_in_place(slots[1], 1u, Aligned64Ws{7u}).has_value());
        P2_CHECK(comm.submit_in_place(slots[0], 0u, Aligned64Ws{5u}).has_value());
        P2_CHECK(comm.wait_all().has_value());
        P2_CHECK(sum.load(std::memory_order_relaxed) == 12);
        P2_CHECK(comm.close().has_value());
        // Reuse slots[0] again after wait_all + close
        auto comm2_r = ValueOrderedCommitter<Aligned64Ws>::create<&sink_val_ref>(eng, 1u, 1u);
        P2_CHECK(comm2_r.has_value());
        auto comm2 = std::move(*comm2_r);
        P2_CHECK(comm2.submit_in_place(slots[0], 0u, Aligned64Ws{99u}).has_value());
        P2_CHECK(comm2.wait_all().has_value());
        P2_CHECK(comm2.close().has_value());
    }
    P2_CHECK(slots[0].is_retired() && slots[1].is_retired());
    P2_CHECK(eng.close().has_value());
}

void test_typed_ws_lane_and_views() noexcept {
    // 1. Chained rvalue const auto& ops lifetime safety (R3-r2 MAJOR #1)
    std::atomic<int> init_ctx_calls{0};
    {
        const auto& ops = SlotWorkspaceOps::for_type_init<WsA, &ws_a_init_3arg>(&init_ctx_calls)
                              .on_task_enter<&ws_a_enter_ctx>()
                              .on_task_leave<&ws_a_leave>();
        EngineConfig cfg{};
        cfg.compute_threads = 1u;

        // Conflicting cfg.workspace_ops MUST return Error::invalid_arg
        EngineConfig bad_cfg = cfg;
        bad_cfg.workspace_ops = ops.raw();
        auto bad_eng = Engine::create(bad_cfg, ops);
        P2_CHECK(!bad_eng.has_value() && bad_eng.error() == Error::invalid_arg);

        auto eng_r = Engine::create(cfg, ops);
        P2_CHECK(eng_r.has_value());
        Engine eng = std::move(*eng_r);
        P2_CHECK(init_ctx_calls.load(std::memory_order_relaxed) == 1);

        // B1: same-size/align WsB with_current_slot returns Error::type_mismatch and 0 enters callback
        std::atomic<int> checked{0};
        InPlaceTaskStorage<64> task;
        P2_CHECK(eng.post_in_place(task, Priority::p1_compute, LaneClass::fast,
                                   [&eng, &checked]() noexcept {
            bool entered_wrong = false;
            const Status bad_st = with_current_slot<WsB>(eng, [&entered_wrong](uint32_t, WsB&) noexcept {
                entered_wrong = true;
            });
            P2_CHECK(!bad_st && bad_st.error() == Error::type_mismatch && !entered_wrong);

            const Status ok_st = with_current_slot<WsA>(eng, [](uint32_t id, WsA& ws) noexcept {
                P2_CHECK(ws.magic == 0x66000000ULL + id);
                P2_CHECK(ws.enters >= 1u);
            });
            P2_CHECK(ok_st.has_value());

            const Status const_ok_st = with_current_slot<const WsA>(
                eng, slot_type_tag<WsA>::value, [](uint32_t id, const WsA& ws) noexcept {
                    P2_CHECK(ws.magic == 0x66000000ULL + id);
                    P2_CHECK(ws.enters >= 1u);
                });
            P2_CHECK(const_ok_st.has_value());

            const Status const_ret_st = with_current_slot<const WsA>(
                eng, slot_type_tag<WsA>::value, [](uint32_t id, const WsA& ws) noexcept -> Status {
                    P2_CHECK(ws.magic == 0x66000000ULL + id);
                    return Status::ok();
                });
            P2_CHECK(const_ret_st.has_value());
            checked.fetch_add(1, std::memory_order_release);
        }).has_value());
        while (checked.load(std::memory_order_acquire) == 0) {}

        P2_CHECK(eng.close().has_value());
    }

    // 1b. Misaligned raw slot pointer defense in with_current_slot<WsA>
    {
        auto raw_init_misaligned = [](uint32_t, void*, void** out_ws) noexcept -> slc_err_t {
            alignas(16) static unsigned char raw_buf[sizeof(WsA) + 16u]{};
            *out_ws = raw_buf + 1;
            return SLC_OK;
        };
        auto raw_destroy_noop = [](uint32_t, void*, void*) noexcept {};
        SlotWorkspaceOps raw_ops;
        raw_ops.type_tag(0xDEAD1111ULL)
               .workspace_bytes(sizeof(WsA))
               .init(raw_init_misaligned)
               .destroy(raw_destroy_noop);
        EngineConfig rcfg{};
        rcfg.compute_threads = 1u;
        auto reng_r = Engine::create(rcfg, raw_ops);
        P2_CHECK(reng_r.has_value());
        Engine reng = std::move(*reng_r);
        std::atomic<int> done{0};
        InPlaceTaskStorage<64> rtask;
        P2_CHECK(reng.post_in_place(rtask, Priority::p1_compute, LaneClass::fast,
                                    [&reng, &done]() noexcept {
            bool entered = false;
            const Status st = with_current_slot<WsA>(reng, 0xDEAD1111ULL,
                                                     [&entered](uint32_t, WsA&) noexcept {
                entered = true;
            });
            P2_CHECK(!st && st.error() == Error::type_mismatch && !entered);
            done.fetch_add(1, std::memory_order_release);
        }).has_value());
        while (done.load(std::memory_order_acquire) == 0) {}
        P2_CHECK(reng.close().has_value());
    }

    // 1c. Bounded C array workspace borrowing via with_current_slot<RawBuf> / <const RawBuf>
    {
        static constexpr uint64_t kArrTag = 0xDEAD2222ULL;
        auto raw_arr_init = [](uint32_t, void*, void** out_ws) noexcept -> slc_err_t {
            static RawBuf raw_arr{};
            raw_arr[0] = 77u;
            raw_arr[255] = 77u;
            *out_ws = &raw_arr;
            return SLC_OK;
        };
        auto raw_arr_destroy = [](uint32_t, void*, void*) noexcept {};
        SlotWorkspaceOps arr_ops;
        arr_ops.type_tag(kArrTag)
               .workspace_bytes(sizeof(RawBuf))
               .init(raw_arr_init)
               .destroy(raw_arr_destroy);
        EngineConfig acfg{};
        acfg.compute_threads = 1u;
        auto aeng_r = Engine::create(acfg, arr_ops);
        P2_CHECK(aeng_r.has_value());
        Engine aeng = std::move(*aeng_r);
        std::atomic<int> arr_done{0};
        InPlaceTaskStorage<64> atask;
        P2_CHECK(aeng.post_in_place(atask, Priority::p1_compute, LaneClass::fast,
                                    [&aeng, &arr_done]() noexcept {
            const Status st = with_current_slot<RawBuf>(
                aeng, kArrTag, [](uint32_t, RawBuf& buf) noexcept {
                    P2_CHECK(buf[0] == 77u && buf[255] == 77u);
                    buf[1] = 88u;
                });
            P2_CHECK(st.has_value());
            const Status cst = with_current_slot<const RawBuf>(
                aeng, kArrTag, [](uint32_t, const RawBuf& buf) noexcept -> Status {
                    P2_CHECK(buf[0] == 77u && buf[1] == 88u && buf[255] == 77u);
                    return Status::ok();
                });
            P2_CHECK(cst.has_value());
            arr_done.fetch_add(1, std::memory_order_release);
        }).has_value());
        while (arr_done.load(std::memory_order_acquire) == 0) {}
        P2_CHECK(aeng.close().has_value());
    }

    // 2. TypedResourceLane, defensive error channel, GateRef, LaneRef, TypedLaneRef, CqEvent::take_lease
    {
        EngineConfig ecfg{};
        ecfg.compute_threads = 2u;
        auto eng_r = Engine::create(
            ecfg, SlotWorkspaceOps::for_type<WsA>().on_task_enter<&ws_a_enter>().on_task_leave<&ws_a_leave>());
        P2_CHECK(eng_r.has_value());
        Engine eng = std::move(*eng_r);

        // Conflicting cfg.ops on TypedResourceLane::create_ex & ResourceLane::create_ex
        int ctor_seed = 42;
        auto lops = LaneOps::for_permit_ctor<PermitA>(&ctor_seed);
        LaneConfig bad_lcfg{};
        bad_lcfg.capacity_k = 2u;
        bad_lcfg.fast_reserve_k = 1u;
        bad_lcfg.ops = lops.raw();
        auto bad_tl = TypedResourceLane<PermitA>::create_ex(eng, bad_lcfg, lops);
        P2_CHECK(!bad_tl.has_value() && bad_tl.error() == Error::invalid_arg);

        LaneConfig lcfg{};
        lcfg.capacity_k = 2u;
        lcfg.fast_reserve_k = 1u;
        lcfg.enable_latency_hist = true;
        auto tlane_r = TypedResourceLane<PermitA>::create_ex(eng, lcfg, lops);
        P2_CHECK(tlane_r.has_value());
        TypedResourceLane<PermitA> tlane = std::move(*tlane_r);

        // run_sync & run_sync_prio without repeating <PermitA>
        auto sr1 = tlane.run_sync(LaneClass::fast, [](uint32_t pid, PermitA& p) noexcept -> Status {
            P2_CHECK(p.id == pid && p.calls == 42u);
            p.calls += 1u;
            return Status::ok();
        });
        P2_CHECK(sr1.has_value() && sr1->leaf_ok());

        auto sr2 = tlane.run_sync_prio(LaneClass::fast, 10u, [](uint32_t, PermitA& p) noexcept -> slc_err_t {
            p.calls += 1u;
            return SLC_OK;
        });
        P2_CHECK(sr2.has_value() && sr2->leaf_ok());

        // Defensive error channel test (R3-r2 m1): bare ResourceLane::run_sync_raw + shared production trampoline
        {
            auto init_null_permit = [](uint32_t, void*, void** out) noexcept -> slc_err_t {
                *out = nullptr;
                return SLC_OK;
            };
            auto init_misaligned_permit = [](uint32_t, void*, void** out) noexcept -> slc_err_t {
                alignas(8) static unsigned char buf[32]{};
                *out = buf + 1; // intentionally misaligned for PermitA (alignof >= 4)
                return SLC_OK;
            };
            auto destroy_noop = [](uint32_t, void*, void*) noexcept {};

            for (int mode = 0; mode < 2; ++mode) {
                LaneOps raw_ops;
                raw_ops.init_permit(mode == 0 ? +init_null_permit : +init_misaligned_permit)
                       .destroy_permit(destroy_noop);
                auto raw_lane_r = ResourceLane::create(eng, 1u, 0u, raw_ops);
                P2_CHECK(raw_lane_r.has_value());
                ResourceLane raw_lane = std::move(*raw_lane_r);

                bool entered_leaf = false;
                auto check_leaf = [&entered_leaf](uint32_t, PermitA&) noexcept -> Status {
                    entered_leaf = true;
                    return Status::ok();
                };
                detail::TypedLeafBridge<PermitA, decltype(check_leaf)> bridge{check_leaf};
                auto def_res = raw_lane.run_sync_raw(
                    LaneClass::fast,
                    &detail::typed_lane_leaf_trampoline<PermitA, decltype(check_leaf)>,
                    &bridge);
                P2_CHECK(def_res.has_value());
                P2_CHECK(!def_res->leaf_ok());
                P2_CHECK(def_res->leaf_status() == Status(Error::type_mismatch));
                P2_CHECK(def_res->leaf_error() == Error::type_mismatch);
                P2_CHECK(!entered_leaf);
                P2_CHECK(raw_lane.close().has_value());
            }
        }

        // GateRef + LaneRef + TypedLaneRef inside real Sluice worker task callback
        GateConfig gcfg{};
        gcfg.total_bytes = 512;
        gcfg.fast_reserve_bytes = 128;
        gcfg.enable_latency_hist = true;
        auto gate_r = ByteGate::create_ex(eng, gcfg);
        P2_CHECK(gate_r.has_value());
        ByteGate gate = std::move(*gate_r);

        auto cq_r = CompletionQueue::create();
        P2_CHECK(cq_r.has_value());
        CompletionQueue cq = std::move(*cq_r);

        std::atomic<int> cb_ok{0};
        InPlaceTaskStorage<128> cb_slot;
        OpStorage g_st;
        OpStorage l_st;
        OpAttrs g_attrs{};
        g_attrs.cq = cq.ref();
        g_attrs.user_tag = 0x101u;
        OpAttrs l_attrs{};
        l_attrs.cq = cq.ref();
        l_attrs.user_tag = 0x202u;

        std::atomic<int> leaf_ctx_cnt{0};
        P2_CHECK(eng.post_in_place(
            cb_slot, Priority::p1_compute, LaneClass::fast,
            [g = gate.ref(), tl = tlane.ref(), l = tlane.untyped_ref(),
             &g_st, &l_st, &g_attrs, &l_attrs, &leaf_ctx_cnt, &cb_ok]() noexcept {
                // Non-blocking GateRef ops inside task callback (0 would_deadlock)
                auto gs = g.stats();
                P2_CHECK(gs.has_value() && gs->total_bytes == 512);
                auto ga = g.acquire_async_ex(LaneClass::fast, 64, g_attrs, g_st);
                P2_CHECK(ga.has_value() && ga->is_granted());
                Lease ls = ga->take_lease();
                P2_CHECK(g.shrink_lease_raw(ls.token(), 32).has_value());
                const slc_lease_token_t tok = ls.detach();
                P2_CHECK(g.release_raw(tok).has_value());

                // TypedLaneRef + LaneRef non-blocking ops
                auto ts = tl.stats();
                auto us = l.stats();
                P2_CHECK(ts.has_value() && us.has_value() && ts->capacity_k == 2u);
                auto la = tl.run_async_ex<&leaf_permit_a_ctx>(
                    LaneClass::fast, l_attrs, l_st, &leaf_ctx_cnt);
                P2_CHECK(la.has_value() && la->is_completed() && la->result().leaf_ok());
                P2_CHECK(leaf_ctx_cnt.load(std::memory_order_relaxed) == 1);
                cb_ok.fetch_add(1, std::memory_order_release);
            }).has_value());
        while (cb_ok.load(std::memory_order_acquire) == 0) {}

        // CqEvent::take_lease overload checks + empty GateRef leaves raw_.lease untouched
        auto hold_r = gate.acquire_sync(LaneClass::fast, 512);
        P2_CHECK(hold_r.has_value());
        Lease hold = std::move(*hold_r);

        OpStorage qg_st;
        OpAttrs qg_attrs{};
        qg_attrs.cq = cq.ref();
        qg_attrs.user_tag = 0x303u;
        auto pend_r = gate.acquire_async_ex(LaneClass::fast, 128, qg_attrs, qg_st);
        P2_CHECK(pend_r.has_value() && pend_r->is_pending());
        P2_CHECK(hold.reset().has_value());

        std::array<CqEvent, 4> evs{};
        CqDrainResult dr{};
        for (;;) {
            dr = cq.drain(Span<CqEvent>(evs));
            if (dr.size() > 0u) {
                break;
            }
        }
        P2_CHECK(dr.size() == 1u && dr.events[0].has_lease());
        // Empty GateRef must NOT clear raw_.lease
        P2_CHECK(!dr.events[0].take_lease(GateRef{}).valid());
        P2_CHECK(dr.events[0].has_lease());
        // const ByteGate& selects take_lease(GateRef)
        const ByteGate& cgate = gate;
        Lease drained_lease = dr.events[0].take_lease(cgate);
        P2_CHECK(drained_lease.valid() && !dr.events[0].has_lease());
        P2_CHECK(drained_lease.reset().has_value());

        // Also test LaneOps::for_permit_with_id and for_permit_init
        auto lid_lane_r = TypedResourceLane<PermitA>::create(
            eng, 2u, 1u, LaneOps::for_permit_with_id<PermitA>());
        P2_CHECK(lid_lane_r.has_value());
        P2_CHECK(lid_lane_r->run_sync(LaneClass::fast, [](uint32_t pid, PermitA& p) noexcept -> Status {
            P2_CHECK(p.id == pid);
            return Status::ok();
        })->leaf_ok());
        P2_CHECK(lid_lane_r->close().has_value());

        auto linit_lane_r = TypedResourceLane<PermitA>::create(
            eng, 2u, 1u, LaneOps::for_permit_init<PermitA, &permit_a_init_2arg>());
        P2_CHECK(linit_lane_r.has_value());
        P2_CHECK(linit_lane_r->run_sync(LaneClass::fast, [](uint32_t pid, PermitA& p) noexcept -> Status {
            P2_CHECK(p.id == pid + 100u);
            return Status::ok();
        })->leaf_ok());
        P2_CHECK(linit_lane_r->close().has_value());

        auto linit3_lane_r = TypedResourceLane<PermitA>::create(
            eng, 2u, 1u, LaneOps::for_permit_init<PermitA, &permit_a_init_3arg>(&ctor_seed));
        P2_CHECK(linit3_lane_r.has_value());
        P2_CHECK(linit3_lane_r->run_sync(LaneClass::fast, [](uint32_t pid, PermitA& p) noexcept -> Status {
            P2_CHECK(p.id == pid + 200u && p.calls == 42u);
            return Status::ok();
        })->leaf_ok());
        OpStorage async_st;
        auto async_r = linit3_lane_r->run_async<&leaf_permit_a>(
            LaneClass::fast, async_st, &done_noop);
        P2_CHECK(async_r.has_value() && async_r->is_completed() && async_r->result().leaf_ok());
        P2_CHECK(linit3_lane_r->close().has_value());

        // M3: Runtime rvalue-ID permit & leaf discrimination
        {
            auto rvid_lane_r = TypedResourceLane<RvalueIdPermit>::create(
                eng, 2u, 1u, LaneOps::for_permit_with_id<RvalueIdPermit>());
            P2_CHECK(rvid_lane_r.has_value());
            P2_CHECK(rvid_lane_r->run_sync(LaneClass::fast, [](uint32_t pid, RvalueIdPermit& p) noexcept -> Status {
                P2_CHECK(p.id == pid);
                return Status::ok();
            })->leaf_ok());
            P2_CHECK(rvid_lane_r->close().has_value());

            auto rvthrow_lane_r = TypedResourceLane<RvalueThrowingLvaluePermit>::create(
                eng, 2u, 1u, LaneOps::for_permit_with_id<RvalueThrowingLvaluePermit>());
            P2_CHECK(rvthrow_lane_r.has_value());
            P2_CHECK(rvthrow_lane_r->run_sync(
                LaneClass::fast, [](uint32_t pid, RvalueThrowingLvaluePermit& p) noexcept -> Status {
                    P2_CHECK(p.id == pid);
                    return Status::ok();
                })->leaf_ok());
            P2_CHECK(rvthrow_lane_r->close().has_value());

            int ctor_tag = 77;
            auto rvctor_lane_r = TypedResourceLane<RvalueCtorPermit>::create(
                eng, 2u, 1u, LaneOps::for_permit_ctor<RvalueCtorPermit>(&ctor_tag));
            P2_CHECK(rvctor_lane_r.has_value());
            P2_CHECK(rvctor_lane_r->run_sync(LaneClass::fast, [](uint32_t pid, RvalueCtorPermit& p) noexcept -> Status {
                P2_CHECK(p.id == pid && p.tag == 77);
                return Status::ok();
            })->leaf_ok());
            P2_CHECK(rvctor_lane_r->close().has_value());

            uint32_t leaf_seen = 0u;
            RvalueIdLeaf rv_leaf{&leaf_seen};
            auto lres1 = tlane.run_sync(LaneClass::fast, rv_leaf);
            P2_CHECK(lres1.has_value() && lres1->leaf_ok() && leaf_seen >= 1u);
            auto lres2 = tlane.run_sync_prio(LaneClass::fast, 5u, RvalueThrowingLeaf{});
            P2_CHECK(lres2.has_value() && lres2->leaf_ok());
        }

        P2_CHECK(cq.close().has_value());
        P2_CHECK(cq.destroy().has_value());
        P2_CHECK(tlane.close().has_value());
        P2_CHECK(gate.close().has_value());
        P2_CHECK(eng.close().has_value());
    }

#if defined(__cplusplus) && (__cplusplus >= 202002L || (defined(_MSVC_LANG) && _MSVC_LANG >= 202002L))
    // C++20 Designated Initializers + Engine::create(cfg, ops) + TypedResourceLane::create_ex
    {
        auto ws_ops = SlotWorkspaceOps::for_type<WsA>()
                          .on_task_enter<&ws_a_enter>()
                          .on_task_leave<&ws_a_leave>();
        EngineConfig ecfg{
            .compute_threads = 1u,
            .fast_slow_weight_ratio = 3u,
        };
        auto eng_r = Engine::create(ecfg, ws_ops);
        P2_CHECK(eng_r.has_value());
        Engine eng = std::move(*eng_r);

        int seed = 7;
        auto lane_ops = LaneOps::for_permit_init<PermitA, &permit_a_init_3arg>(&seed);
        LaneConfig lcfg{
            .capacity_k = 2u,
            .fast_reserve_k = 1u,
            .enable_latency_hist = true,
        };
        auto lane_r = TypedResourceLane<PermitA>::create_ex(eng, lcfg, lane_ops);
        P2_CHECK(lane_r.has_value());
        auto sr = lane_r->run_sync(LaneClass::fast, [](uint32_t pid, PermitA& p) noexcept -> Status {
            P2_CHECK(p.id == pid + 200u && p.calls == 7u);
            return Status::ok();
        });
        P2_CHECK(sr.has_value() && sr->leaf_ok());
        P2_CHECK(lane_r->close().has_value());
        P2_CHECK(eng.close().has_value());
    }
#endif
}

} // namespace

int main() {
    test_typed_committer_noalloc();
    test_value_slot_and_committer_noalloc();
    test_typed_ws_lane_and_views();
#if defined(_MSVC_LANG)
    std::printf("test_cxx_phase2_noexcept passed (C++=%ld _MSVC_LANG=%ld)\n",
                static_cast<long>(__cplusplus), static_cast<long>(_MSVC_LANG));
#else
    std::printf("test_cxx_phase2_noexcept passed (C++=%ld)\n", static_cast<long>(__cplusplus));
#endif
    return 0;
}
